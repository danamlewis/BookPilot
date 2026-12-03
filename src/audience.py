"""Conservative audience detection from existing catalog evidence.

No author-wide inference: an author may write for several audiences. Generic
fiction, child characters, school settings and missing metadata are not evidence.
"""
from collections import defaultdict
from html import unescape
import re
import unicodedata

# The public distribution includes no reader-specific series references.
SERIES_REFERENCES = ()


def normalized(value):
    value = unicodedata.normalize('NFKC', value or '').casefold()
    return ' '.join(re.findall(r'\w+', value))


def reference_for(book, references=None):
    author = normalized(book.get('author'))
    title = normalized(re.split(r'[([]', book.get('title') or '')[0])
    text = normalized(' '.join((book.get('series_name') or '', book.get('title') or '')))
    for ref in (SERIES_REFERENCES if references is None else references):
        if author != normalized(ref['author']):
            continue
        if title in {normalized(t) for t in ref['titles']} or any(
            normalized(book.get('series_name')) == normalized(alias)
            or (len(normalized(alias).split()) > 1 and
                re.search(r'\b' + re.escape(normalized(alias)) + r'\b', text))
            for alias in ref['aliases']
        ):
            return ref
    return None


def series_identity(book, references=None):
    ref = reference_for(book, references)
    if ref:
        return ref['series'], 'verified_reference'
    if book.get('series_name'):
        return book['series_name'].strip(), 'catalog'
    # Only infer parenthetical series names with an explicit volume marker.
    for annotation in re.findall(r'\(([^()]*)\)', book.get('title') or ''):
        match = re.match(r'(.+?)\s*[,;:]?\s+(?:book\s*#?\s*|#)(\d+(?:\.\d+)?)\s*$', annotation, re.I)
        if match:
            return match[1].strip(' ,;:'), 'title_annotation'
    return None, None


def detect_book_audience(book, references=None):
    """Return audience, confidence and field-level reasons, without mutation."""
    evidence = []
    ref = reference_for(book, references)
    if ref:
        return dict(audience=ref['audience'], confidence='high', evidence=[dict(
            field='series_reference', audience=ref['audience'],
            reason=f"Verified audience for {ref['series']}", source=ref['source'])])

    def add(field, audience, reason):
        evidence.append(dict(field=field, audience=audience, reason=reason))

    category = normalized(book.get('categories'))
    category_rules = (
        ('young_adult', r'\b(?:young adult|teen fiction|teen literature)\b'),
        ('juvenile', r'\b(?:juvenile|children s (?:fiction|literature|stories|books)|childrens (?:fiction|literature|stories|books)|middle grade|picture books?|early readers?|chapter books?)\b'),
        ('adult', r'\b(?:adult fiction|adult nonfiction|adult literature)\b'),
    )
    for audience, pattern in category_rules:
        match = re.search(pattern, category)
        # "young adult fiction" must not produce an adult label as well.
        if match and not (audience == 'adult' and 'young adult' in category):
            add('categories', audience, f'Explicit audience category: {match[0]}')

    title = unescape(book.get('title') or '').casefold()
    description = ' '.join(re.sub(r'<[^>]*>', ' ', unescape(book.get('description') or '')).casefold().split())
    # Audience phrases must describe a book/reader, not a character or author
    # bio ("author of young adult novels"), or a comparison to another book.
    for field, text in (('title', title), ('description', description)):
        patterns = (
            ('juvenile', r'\b(?:a |an |this |the )?(?:middle[- ]grade|children[’\']s) (?:book|novel|story|series)|\b(?:early[- ]reader|picture|chapter) book\b'),
            ('juvenile', r'\b(?:for|aimed at|written for|intended for|recommended for) (?:children|kids|middle[- ]grade readers|young readers)\b'),
            ('young_adult', r'\b(?:for|aimed at|written for|intended for|recommended for) (?:teens|teenagers|young adults|teen readers)\b'),
        )
        for audience, pattern in patterns:
            match = re.search(pattern, text)
            if match:
                if field == 'title' and match[0] in ('for kids', 'for children') and not re.search(r'\b(?:books?|novels?|stories|fiction|readers?)\b', text):
                    continue
                sentence = re.split(r'[.!?\n]', text[:match.start()])[-1]
                if re.search(r'\b(?:author of|fans of|readers of|history of|study of|biography of|unlike|not|isn[’\']t)\b', sentence):
                    continue
                if re.search(r'\b(?:her|his|their)\s*$', sentence):
                    continue
                add(field, audience, f'Explicit audience phrase: {match[0]}')
        if field == 'title':
            match = re.search(r'\b(?:young[- ]adult|ya) (?:fiction|novel|book|series)\b', text)
            if match:
                add(field, 'young_adult', f'Explicit audience in title: {match[0]}')
        # Bounded marketing age ranges; never character ages or "grade 3".
        for match in re.finditer(r'\b(?:for |recommended for |suitable for )?ages?\s+(\d{1,2})\s*(?:[-–—]|to)\s*(\d{1,2})\b', text):
            low, high = map(int, match.groups())
            if 0 <= low <= high <= 18:
                audience = 'juvenile' if high <= 12 else 'young_adult' if low >= 12 else 'mixed'
                add(field, audience, f'Reader age range: {match[0]}')

    audiences = {e['audience'] for e in evidence}
    audience = next(iter(audiences)) if len(audiences) == 1 else 'mixed' if audiences else 'unknown'
    confidence = 'high' if audience not in ('mixed', 'unknown') else 'review' if evidence else 'unknown'
    return dict(audience=audience, confidence=confidence, evidence=evidence)


def detect_catalog_audiences(books, references=None):
    """Group within author; infer only from two distinct, consistent works.

    One labeled volume is enough to flag a series for review, not to label its
    siblings. Conflicting/YA metadata blocks juvenile propagation.
    """
    rows, groups = [], defaultdict(list)
    for book in books:
        row = dict(book)
        row.update(detect_book_audience(book, references))
        row['series'], row['series_source'] = series_identity(book, references)
        rows.append(row)
        if row['series']:
            groups[(book.get('author_id', normalized(book.get('author'))), normalized(row['series']))].append(row)
    series_results = []
    for members in groups.values():
        direct = [r for r in members if r['audience'] != 'unknown']
        labels = {r['audience'] for r in direct}
        audience = next(iter(labels)) if len(labels) == 1 else 'mixed' if labels else 'unknown'
        support = {normalized(re.split(r'[([]', r.get('title') or '')[0]) for r in direct if r['confidence'] == 'high'}
        consistent = audience not in ('unknown', 'mixed') and len(support) >= 2
        if consistent:
            for row in members:
                if row['audience'] == 'unknown':
                    row.update(audience=audience, confidence='medium', evidence=[dict(
                        field='series_consensus', audience=audience,
                        reason=f'{len(support)} distinct books in this author’s series have consistent audience evidence',
                        supporting_book_ids=[r['id'] for r in direct])])
        series_results.append(dict(author=members[0]['author'], series=members[0]['series'],
            audience=audience, confidence='medium' if consistent else 'review' if direct else 'unknown',
            book_ids=[r['id'] for r in members], evidence_book_ids=[r['id'] for r in direct],
            unknown_books=sum(r['audience'] == 'unknown' for r in members)))
    return rows, series_results
