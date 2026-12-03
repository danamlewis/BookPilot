"""Conservative local feedback for arrivals; learned evidence never excludes a book."""
from collections import Counter
from contextvars import ContextVar
from dataclasses import dataclass
from html import unescape
import json
import hashlib
import math
import re
from sqlalchemy import select

from .library_activity import author_key, work_key
from .models import Author, AuthorCatalogBook, Book, Recommendation, ArrivalItem, LibraryActivity
from .preference_scoring import tokenize, classify_catalog_item

EXTRA_STOPWORDS = {'new', 'york', 'times', 'bestselling', 'bestseller', 'author', 'authors', 'readers',
                   'story', 'stories', 'book', 'books', 'novel', 'novels', 'one', 'two', 'her', 'his',
                   'she', 'he', 'they', 'but', 'has', 'have', 'had', 'will', 'who', 'when', 'which',
                   'was', 'were', 'are', 'not', 'its', 'all', 'can', 'more', 'than', 'been', 'now',
                   'fiction', 'audiobook', 'ebook', 'publisher', 'publishing',
                   'edition', 'copyright', 'review', 'reviews', 'praise', 'acclaimed', 'award', 'winning'}


local_stopwords = ContextVar('arrival_ranking_stopwords', default=frozenset())


def content_tokens(text):
    return tokenize(text) - EXTRA_STOPWORDS - local_stopwords.get()


def clean(text):
    return unescape(re.sub(r'<[^>]*>', ' ', str(text or '')))


def features(item, stopwords=frozenset()):
    categories = item.get('categories') or item.get('subjects') or []
    if isinstance(categories, str):
        categories = [categories]
    descriptive = content_tokens(clean(item.get('description', '')) + ' ' + ' '.join(categories))
    descriptive -= stopwords
    tokens = (descriptive | content_tokens(item.get('title', ''))) - stopwords
    return tokens - content_tokens(item.get('author', '')), len(descriptive) >= 8


@dataclass
class Example:
    key: tuple
    title: str
    author: str
    tokens: set
    label: str
    series: str = ''
    description: str = ''
    categories: tuple = ()


class ArrivalPreferenceProfile:
    def __init__(self, examples, author_counts, eligible_read_keys, summary, stopwords=frozenset()):
        self.stopwords = stopwords
        self.examples = examples
        self.author_counts = author_counts
        self.eligible_read_keys = eligible_read_keys
        self.summary = summary
        df = Counter(t for ex in examples.values() for t in ex.tokens)
        self.weights = {t: math.log((1 + len(examples)) / (1 + n)) + 1 for t, n in df.items()}
        self.norms = {key:self.norm(ex.tokens) for key,ex in examples.items()}
        self.examples_by_token = {}
        for key, ex in examples.items():
            for token in ex.tokens:
                self.examples_by_token.setdefault(token, set()).add(key)

    def without(self, keys):
        return ArrivalPreferenceProfile({k:v for k,v in self.examples.items() if k not in keys},
                                        self.author_counts, self.eligible_read_keys - keys, self.summary, self.stopwords)

    def without_authors(self, author_keys):
        """Withhold all evidence, including familiarity, for canonical authors."""
        author_keys = set(author_keys)
        examples = {k:v for k,v in self.examples.items() if k[1] not in author_keys}
        summary = {**self.summary,
                   'read_examples':sum(ex.label == 'read' for ex in examples.values()),
                   'selected_examples':sum(ex.label in ('saved', 'hold', 'borrow') for ex in examples.values()),
                   'pass_examples':sum(ex.label == 'pass' for ex in examples.values())}
        return ArrivalPreferenceProfile(
            examples, Counter({k:v for k,v in self.author_counts.items() if k not in author_keys}),
            {k for k in self.eligible_read_keys if k[1] not in author_keys}, summary, self.stopwords)

    def norm(self, terms):
        return math.sqrt(sum(self.weights.get(t, 1) ** 2 for t in terms))

    def similarity(self, a, b, norm_a=None, norm_b=None):
        shared = a & b
        if len(shared) < 3:
            return 0.0
        denominator = (norm_a if norm_a is not None else self.norm(a)) * (norm_b if norm_b is not None else self.norm(b))
        return sum(self.weights.get(t,1)**2 for t in shared) / denominator if denominator else 0.0

    def assess(self, item, baseline_score, baseline_topic=0.0, familiar=False):
        tokens, usable = features(item, self.stopwords)
        identity = work_key(item['title'], item['author'])
        matched = []
        if usable:
            norm = self.norm(tokens)
            # Similarity is zero with fewer than three shared tokens. Avoid
            # examining examples that cannot satisfy that existing rule.
            overlaps = Counter(key for token in tokens for key in self.examples_by_token.get(token, ()))
            for key, count in overlaps.items():
                if count < 3:
                    continue
                ex = self.examples[key]
                if key == identity:
                    continue  # Never reward/penalize a book by matching its own decision.
                similarity = self.similarity(tokens, ex.tokens, norm, self.norms[key])
                if similarity >= 0.10:
                    matched.append((similarity, ex))
        matched.sort(key=lambda pair: (-pair[0], pair[1].key))
        read = [(s, ex) for s, ex in matched if ex.label == 'read'][:3]
        selected = [(s, ex) for s, ex in matched if ex.label in ('saved', 'hold', 'borrow')][:3]
        passed = [(s, ex) for s, ex in matched if ex.label == 'pass'][:3]
        strength = lambda pairs: sum(s for s, _ in pairs) / 3
        read_fit, selected_fit, pass_fit = strength(read), strength(selected), strength(passed)
        # Class sizes do not multiply the penalty. Require independent repeat evidence
        # and discount it when positive examples are at least as similar.
        negative = 0.0
        if len(passed) >= 2:
            negative = 18 * max(0.0, pass_fit - max(read_fit, selected_fit)) * min(1.0, (len(passed)-1)/2)
        read_bonus = 12 * (read_fit if familiar else max(0.0, read_fit-baseline_topic))
        selection_bonus = 24 * selected_fit
        series = author_key(item.get('series', ''))
        series_match = bool(series and any(ex.label != 'pass' and ex.key != identity
                            and author_key(ex.author) == author_key(item['author'])
                            and author_key(ex.series) == series for ex in self.examples.values()))
        series_bonus = 5.0 if series_match else 0.0
        score = round(max(0.0, min(100.0, baseline_score + read_bonus + selection_bonus + series_bonus - negative)), 2)
        evidence = lambda pairs: [{'title':ex.title, 'author':ex.author, 'signal':ex.label,
                                  'similarity':round(s, 3)} for s, ex in pairs]
        return {'score':score, 'adjustment':round(score-baseline_score, 2),
                'read_bonus':round(read_bonus, 2), 'selection_bonus':round(selection_bonus, 2),
                'pass_penalty':round(negative, 2), 'series_bonus':series_bonus,
                'positive_matches':evidence(selected), 'read_matches':evidence(read),
                'pass_matches':evidence(passed) if negative else [], 'series_match':series_match,
                'has_positive_match':bool(read or selected or series_match)}


def build_arrival_preferences(session):
    from .arrival_content_rules import local_preferences
    stopwords = frozenset(local_preferences(session).get('ranking_stopwords', []))
    books = list(session.scalars(select(Book)))
    recs = list(session.scalars(select(Recommendation)))
    activities = list(session.scalars(select(LibraryActivity)))
    activity_by_format = {(row.title_key, row.author_key, row.format):row for row in activities}
    authors = {a.id:a for a in session.scalars(select(Author))}
    hidden = {author_key(name) for a in authors.values() if a.hidden for name in (a.name, a.normalized_name)}
    loans = {work_key(b.title,b.author) for b in books}
    read_keys = (loans | {work_key(r.title,r.author) for r in recs if r.already_read}
                 | {(row.title_key, row.author_key) for row in activities if row.status == 'read'})
    technical = {work_key(r.title,r.author) for r in recs if r.non_english or r.duplicate}

    def independently_saved(rec):
        activity = activity_by_format.get((*work_key(rec.title, rec.author), rec.format))
        # A handoff automatically sets thumbs_up and feedback_date, even before
        # the library confirms success. Its timestamp cannot distinguish that
        # automatic write from a manual save. An earlier save or an independent
        # format's save remains evidence of a selection.
        return not activity or activity.status == 'confirmed' or activity.previously_saved

    saved = {work_key(r.title,r.author) for r in recs if r.thumbs_up
             and not(r.thumbs_down or r.non_english or r.duplicate) and independently_saved(r)} - read_keys
    passed = {work_key(r.title,r.author) for r in recs if r.thumbs_down} - read_keys - technical
    conflicts = saved & passed
    saved -= conflicts; passed -= conflicts
    labels = {key:'read' for key in read_keys}
    labels.update({key:'pass' for key in passed})
    labels.update({key:'saved' for key in saved})
    metadata = {}

    def merge(item, key=None):
        key = key or work_key(item['title'],item['author'])
        if key not in labels or key[1] in hidden:
            return
        old = metadata.setdefault(key, {'title':item['title'], 'author':item['author'], 'description':'', 'categories':[], 'series':''})
        description = clean(item.get('description', ''))
        if len(description) > len(old['description']):
            old['description'] = description
        categories = item.get('categories') or item.get('subjects') or []
        if isinstance(categories,str): categories = [categories]
        old['categories'] = list(dict.fromkeys([*old['categories'], *categories]))
        old['series'] = old['series'] or item.get('series', '')

    for row in books + recs:
        merge({'title':row.title,'author':row.author,'categories':getattr(row,'category','') or ''})
    books_by_id = {b.id:b for b in books}
    for row in session.scalars(select(AuthorCatalogBook)):
        author = authors.get(row.author_id)
        if not author: continue
        item = {'title':row.title, 'author':author.name, 'description':row.description,
                'categories':row.categories or '', 'series':row.series_name or ''}
        merge(item)
        merge({**item,'author':author.normalized_name})
        if row.is_read and row.matched_book_id in books_by_id:
            b = books_by_id[row.matched_book_id]
            merge({**item,'title':b.title,'author':b.author})
    for row in session.scalars(select(ArrivalItem)):
        merge(json.loads(row.payload))
    for row in activities:
        item = json.loads(row.payload)
        key = work_key(item['title'],item['author'])
        if row.status == 'confirmed' and key not in read_keys | passed | technical | conflicts:
            labels[key] = row.action
        merge(item)
    examples = {}
    product_skips = 0
    for key, item in metadata.items():
        # A product rejection is not evidence that its author's themes are disliked.
        kind = classify_catalog_item(item['title'],' '.join(item['categories']),item['description'])
        if kind['content_type'] != 'trade_book':
            product_skips += 1; continue
        tokens, usable = features(item, stopwords)
        if usable:
            examples[key] = Example(key,item['title'],item['author'],tokens,labels[key],item['series'],item['description'],tuple(item['categories']))
    summary = {'read_examples':sum(ex.label=='read' for ex in examples.values()),
               'selected_examples':sum(ex.label in ('saved','hold','borrow') for ex in examples.values()),
               'pass_examples':sum(ex.label=='pass' for ex in examples.values()),
               'technical_exclusions_ignored':len(technical), 'conflicting_decisions_ignored':len(conflicts),
               'product_examples_ignored':product_skips, 'learning':'local', 'automatic_exclusions':False}
    # One work counts once, even if its loan/feedback exists in both formats.
    counts = Counter(key[1] for key in loans)
    return ArrivalPreferenceProfile(examples, counts, read_keys, summary, stopwords)


class LegacyArrivalProfile:
    """The previous arrivals score, retained for honest before/after comparisons."""
    def __init__(self, session):
        books = list(session.scalars(select(Book)))
        self.counts = Counter(author_key(b.author) for b in books)
        linked = {b.id:b for b in books}
        self.docs = {work_key(b.title,b.author):{'title':b.title,'author':b.author,'tokens':content_tokens(b.title)} for b in books}
        for row in session.scalars(select(AuthorCatalogBook).where(AuthorCatalogBook.is_read.is_(True))):
            b = linked.get(row.matched_book_id)
            if b:
                self.docs[work_key(b.title,b.author)]['tokens'].update(
                    content_tokens(clean((row.categories or '')+' '+(row.description or ''))) - content_tokens(b.author))
        self._index()

    @classmethod
    def from_examples(cls, examples, author_counts=None):
        """Build the comparison baseline from only the allowed training set."""
        profile = cls.__new__(cls)
        examples = examples.values() if hasattr(examples, 'values') else examples
        profile.docs = {ex.key:{'title':ex.title, 'author':ex.author, 'tokens':set(ex.tokens)}
                        for ex in examples if ex.label == 'read'}
        profile.counts = (Counter(author_counts) if author_counts is not None
                          else Counter(key[1] for key in profile.docs))
        profile._index()
        return profile

    def _index(self):
        df = Counter(t for doc in self.docs.values() for t in doc['tokens'])
        self.weights = {t:math.log((1+len(self.docs))/(1+n))+1 for t,n in df.items()}
        self.norms = {k:self.norm(doc['tokens']) for k,doc in self.docs.items()}

    def norm(self, terms):
        return math.sqrt(sum(self.weights.get(t,1)**2 for t in terms))

    def assess(self, item):
        categories = item.get('categories') or []
        if isinstance(categories,str): categories = [categories]
        tokens = content_tokens(' '.join([item['title'],item.get('description',''),*categories])) - content_tokens(item['author'])
        norm = self.norm(tokens)
        matches = []
        for key, doc in self.docs.items():
            shared = tokens & doc['tokens']
            if len(doc['tokens']) < 8 or len(shared) < 3: continue
            denominator = norm * self.norms[key]
            score = sum(self.weights.get(t,1)**2 for t in shared) / denominator if denominator else 0.0
            matches.append((score,doc))
        matches.sort(key=lambda pair:pair[0],reverse=True)
        matches = matches[:3]
        similar = [{'title':doc['title'],'author':doc['author'],'similarity':round(s,3)} for s,doc in matches if s>=0.08]
        strength = sum(s for s,_ in matches)/3
        count = self.counts[author_key(item['author'])]
        score = round(min(100,(80+min(12,count*2)) if count else 25+65*strength),2)
        return score, strength, similar, count


def evaluate_arrival_preferences(session):
    """Five-fold, work-grouped saved-vs-passed ranking; never changes decisions."""
    profile = build_arrival_preferences(session)
    baseline = LegacyArrivalProfile(session)
    positive = [ex for ex in profile.examples.values() if ex.label in ('saved','hold','borrow') and ex.key not in profile.eligible_read_keys]
    negative = [ex for ex in profile.examples.values() if ex.label == 'pass']
    result = {'positive_titles':len(positive),'passed_titles':len(negative),'folds':5,
              'method':'Work-grouped held-out saved-versus-passed ordering',
              'note':'Retrospective diagnostic using cached descriptions, not a prediction guarantee.'}
    if len(positive)<5 or len(negative)<5:
        return {**result,'available':False,'reason':'At least five selected and five passed titles with useful metadata are needed.'}
    folds = [[] for _ in range(5)]
    for group in (positive,negative):
        ordered = sorted(group,key=lambda ex:hashlib.sha256(repr(ex.key).encode()).hexdigest())
        for i,ex in enumerate(ordered):folds[i%5].append(ex)
    correct_before = correct_after = pairs = 0
    for heldout in folds:
        trained = profile.without({ex.key for ex in heldout})
        predictions = {'positive':[],'negative':[]}
        for ex in heldout:
            item = {'title':ex.title,'author':ex.author,'description':ex.description,'categories':list(ex.categories),'series':ex.series}
            old, topic, _, count = baseline.assess(item)
            new = trained.assess(item,old,topic,familiar=bool(count))['score']
            predictions['negative' if ex.label=='pass' else 'positive'].append((old,new))
        for before_pos,after_pos in predictions['positive']:
            for before_neg,after_neg in predictions['negative']:
                pairs += 1
                correct_before += 1 if before_pos>before_neg else 0.5 if before_pos==before_neg else 0
                correct_after += 1 if after_pos>after_neg else 0.5 if after_pos==after_neg else 0
    before, after = correct_before/pairs, correct_after/pairs
    return {**result,'available':True,'comparisons':pairs,'previous_ordering_accuracy':round(before,4),
            'feedback_ordering_accuracy':round(after,4),'change_percentage_points':round(100*(after-before),2)}
