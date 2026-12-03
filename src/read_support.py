"""Evidence linking ebook candidates to completed reads; never changes scores."""
from collections import Counter, defaultdict
import math
import re
from src.models import Author, AuthorCatalogBook, Book, Recommendation, LibraryActivity
from src.library_activity import work_key
from src.curated_series import load_profiles, series_metadata_preferences
from src.arrival_content_rules import local_preferences
from src.arrival_preferences import clean, features

class Identities:
    def __init__(self): self.parents = {}
    def find(self, key):
        self.parents.setdefault(key, key)
        if self.parents[key] != key: self.parents[key] = self.find(self.parents[key])
        return self.parents[key]
    def union(self, a, b):
        a, b = self.find(a), self.find(b)
        if a != b: self.parents[max(a,b)] = min(a,b)

def credible_support(n):
    # Three pseudo-observations of no transferable evidence regularize sparse reads.
    return n / (n + 3)

def possible_package(title):
    return bool(re.search(r'\b(?:collection|trilogy|bundle|boxed? set|keepsake)\b|\b2-in-1\b',title or '',re.I))

def series_key(value):
    value = str(value or '').strip().casefold()
    return '' if value in ('2-in-', 'series', 'books') else value

def year(value):
    match = re.search(r'\b(?:18|19|20)\d{2}\b', str(value or ''))
    return int(match[0]) if match else None

def build_data(session):
    authors = {a.id:a for a in session.query(Author)}
    catalogs = list(session.query(AuthorCatalogBook))
    books = list(session.query(Book)); recs = list(session.query(Recommendation))
    names = {}
    for a in authors.values():
        for name in (a.name,a.normalized_name): names[work_key('',name)[1]] = a.name
    def rawkey(title, author): return work_key(title, names.get(work_key('',author)[1], author))
    ids = Identities(); linked = {b.id:b for b in books}
    workids = {}
    for row in catalogs:
        key = rawkey(row.title, authors[row.author_id].name); ids.find(key)
        if row.matched_book_id in linked:
            b = linked[row.matched_book_id]
            # A fuzzy history match must not turn a collection into its component.
            if possible_package(row.title) == possible_package(b.title):
                ids.union(key, rawkey(b.title,b.author))
        if row.open_library_key and '/works/' in row.open_library_key:
            external = (key[1],row.open_library_key)
            if external in workids: ids.union(key,workids[external])
            workids[external] = key
    for author, entries in load_profiles(session).items():
        for entry in entries:
            root = rawkey(entry['display_title'],author)
            for title in entry['titles']: ids.union(root,rawkey(title,author))
    from src.deduplication.aliases import load_aliases
    for entry in load_aliases(session):
        if entry['author_id'] in authors:
            name = authors[entry['author_id']].name
            for title in entry['titles']:
                ids.union(rawkey(entry['title'], name), rawkey(title, name))
    def identity(title, author): return ids.find(rawkey(title,author))
    metadata = {}
    ignored = set(series_metadata_preferences(session).get('ignore_for_read_support', []))
    stopwords = frozenset(local_preferences(session).get('ranking_stopwords', []))
    for row in catalogs:
        key = identity(row.title,authors[row.author_id].name)
        item = metadata.setdefault(key, dict(title=row.title,author=authors[row.author_id].name,
                    description='',categories=[],series=set(),years=set(),catalog_ids=[]))
        if len(row.description or '') > len(item['description']): item['description'] = clean(row.description)
        item['categories'] = list(set(item['categories']) | {x.strip() for x in (row.categories or '').split(',') if x.strip()})
        series = series_key(row.series_name)
        if series and series not in ignored:
            item['series'].add(series)
        if year(row.publication_date): item['years'].add(year(row.publication_date))
        item['catalog_ids'].append(row.id)
    read = {identity(b.title,b.author) for b in books}
    imported = set(read)
    read.update(identity(r.title,authors[r.author_id].name) for r in catalogs if r.is_read)
    read.update(identity(r.title,r.author) for r in recs if r.already_read)
    for row in books + recs:
        metadata.setdefault(identity(row.title,row.author),dict(title=row.title,author=names.get(work_key('',row.author)[1],row.author),description='',categories=[],series=set(),years=set(),catalog_ids=[]))
    for key, item in metadata.items():
        item['stopwords'] = stopwords
        item['tokens'],item['usable'] = features({**item,'title':''}, stopwords)
        item['possible_package'] = possible_package(item['title'])
        # Conflicting series assignments stay unknown rather than choosing one.
        item['series_name'] = next(iter(item['series'])) if len(item['series']) == 1 else ''
    return ids, identity, metadata, read, imported, catalogs, books, recs, authors

def assess(item, read_items):
    tokens = item['tokens']
    valid = [r for r in read_items if r['usable']]
    df = Counter(t for r in valid for t in r['tokens'])
    weight = lambda t: math.log((1+len(valid))/(1+df[t]))+1
    def similarity(r):
        shared=tokens & r['tokens']
        if len(shared)<3: return 0.0
        num=sum(weight(t)**2 for t in shared)
        den=math.sqrt(sum(weight(t)**2 for t in tokens)*sum(weight(t)**2 for t in r['tokens']))
        return num/den if den else 0
    # A long title alone must never masquerade as a synopsis. Both sides need
    # descriptive metadata before content similarity can become evidence.
    matches=sorted(((similarity(r),r) for r in valid if item['usable']),
                   key=lambda p:(-p[0],p[1]['title'].casefold()))
    matches=[p for p in matches if p[0]>=0.10][:3]
    nseries=sum(bool(item['series_name']) and item['series_name']==r['series_name'] for r in read_items)
    content=sum(s for s,r in matches)/max(1,len(matches))
    score=100*(0.7*content*credible_support(len(matches))+0.3*credible_support(nseries))
    return dict(score=round(score,3),same_series_reads=nseries,
                content_matches=[dict(title=r['title'],similarity=round(s,3),
                    shared_terms=sorted(tokens & r['tokens'],key=lambda t:(-weight(t),t))[:6])
                    for s,r in matches],usable=item['usable'])


def attach_synopsis_recommendations(session, books, *, evidence_data=None):
    """Explain accepted research using actual completed reads and saved choices.

    Provider prose can improve the evidence for a queued book without writing
    it into the catalog or changing scores. Series support comes only from
    unambiguous catalog metadata; provider-inferred groups are not established
    memberships. The caller remains responsible for accepting provider sources.
    """
    data = evidence_data if evidence_data is not None else build_data(session)
    _, identity, metadata, reads, _, catalogs, _, recs, authors = data
    catalog_identity = {row.id:(row.title,authors[row.author_id].name)
                        for row in catalogs if row.author_id in authors}
    activities = {(identity(row.title_key,row.author_key),row.format):row
                  for row in session.query(LibraryActivity)}
    def independently_selected(row):
        activity = activities.get((identity(row.title,row.author),row.format))
        # A requested library handoff automatically sets thumbs_up. It is not
        # a completed selection unless it was already saved or is confirmed.
        return not activity or activity.status == 'confirmed' or activity.previously_saved
    rejected = {identity(row.title,row.author) for row in recs
                if row.thumbs_down or row.non_english or row.duplicate}
    saved = {identity(row.title,row.author) for row in recs if row.thumbs_up and
             not row.already_read and independently_selected(row)} - reads - rejected
    read_by_author, saved_by_author = defaultdict(list), defaultdict(list)
    for keys, target in ((reads,read_by_author),(saved,saved_by_author)):
        for key in sorted(keys):
            if key in metadata:
                target[key[1]].append((key,metadata[key]))

    for book in books:
        support = dict(supported=False,reason='',read_matches=[],saved_matches=[],
                       same_series_reads=[],usable=False)
        book['recommendation'] = support
        current = catalog_identity.get(book.get('catalog_id'))
        if (not current or current[0] != book.get('title') or
                current[1].casefold().strip() != str(book.get('author') or '').casefold().strip()):
            support['reason'] = 'This research no longer matches the current catalog entry.'
            continue
        key = identity(*current)
        if key in reads:
            support['reason'] = 'Already recorded as read.'
            continue
        base = metadata.get(key)
        if base is None:
            support['reason'] = 'No catalog metadata is available for comparison.'
            continue
        accepted = book.get('status') in ('synopsis','brief','reviewed')
        description = clean(book.get('description') or book.get('story') or '') if accepted else ''
        # Recompute a copy so cached evidence and subsequent books are unchanged.
        item = {**base,'description':description}
        item['tokens'], item['usable'] = features({**item,'title':''}, item['stopwords'])
        item['usable'] = bool(description) and item['usable']
        read_examples = [value for _,value in read_by_author[key[1]]]
        saved_examples = [value for saved_key,value in saved_by_author[key[1]] if saved_key != key]
        read_evidence = assess(item,read_examples)
        saved_evidence = assess(item,saved_examples)
        series_reads = sorted(r['title'] for r in read_examples
                              if item['series_name'] and item['series_name']==r['series_name'])
        reasons = []
        if series_reads:
            reasons.append('Same catalog series as completed read ' + ', '.join(series_reads[:2]))
        if read_evidence['content_matches']:
            reasons.append('Similar content to completed read ' +
                           ', '.join(m['title'] for m in read_evidence['content_matches'][:2]))
        if saved_evidence['content_matches']:
            reasons.append('Similar content to saved choice ' +
                           ', '.join(m['title'] for m in saved_evidence['content_matches'][:2]))
        if not reasons:
            if not description:
                reasons.append('No verified synopsis is available to compare with your reading history.')
            elif not item['usable']:
                reasons.append('The synopsis is too brief to establish a content match.')
            elif not read_examples and not saved_examples:
                reasons.append('No completed reads or saved choices by this author are available for comparison.')
            elif not any(r['usable'] for r in read_examples + saved_examples):
                reasons.append('Completed reads and saved choices need more descriptive metadata for comparison.')
            else:
                reasons.append('No clear content overlap with completed reads or saved choices by this author.')
        support.update(supported=bool(series_reads or read_evidence['content_matches'] or saved_evidence['content_matches']),
                       reason='; '.join(reasons),read_matches=read_evidence['content_matches'],
                       saved_matches=saved_evidence['content_matches'],same_series_reads=series_reads,
                       usable=item['usable'])
    return books


def attach_read_support(session, recommendations, *, evidence_data=None):
    """Attach same-author read evidence using full metadata and grouped editions."""
    _, identity, metadata, reads, *_ = evidence_data if evidence_data is not None else build_data(session)
    by_author = defaultdict(list)
    for key in reads:
        if key in metadata:
            by_author[key[1]].append(metadata[key])
    for rec in recommendations:
        key = identity(rec['title'], rec['author'])
        item = metadata.get(key)
        support = {'supported': False, 'reason': ''}
        if item is not None and key not in reads:
            evidence = assess(item, by_author[key[1]])
            same_series = [r['title'] for r in by_author[key[1]]
                           if item['series_name'] and r['series_name'] == item['series_name']]
            reasons = []
            if same_series:
                reasons.append('Same catalog series as ' + ', '.join(sorted(same_series)[:2]))
            if evidence['content_matches']:
                reasons.append('Similar content to ' + ', '.join(m['title'] for m in evidence['content_matches'][:2]))
            support = {'supported': bool(reasons), 'reason': '; '.join(reasons)}
        rec['read_support'] = support
    return recommendations
