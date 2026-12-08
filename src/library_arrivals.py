"""Collect public OverDrive HTML and rank arrivals using local BookPilot history."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta
from html import unescape
from html.parser import HTMLParser
import json
import logging
import re
import time
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

import requests
from sqlalchemy import select

from .models import ArrivalItem, ArrivalSource, Author, AuthorCatalogBook, Book, Recommendation
from .content_exclusions import series_key
from .library_tag_rules import excluded_tags, tag_key
from .library_activity import author_key, work_key, active_library_activity, serialize_activity
from .arrival_content_rules import assess_content, local_preferences
from .preference_scoring import classify_catalog_item
from .arrival_preferences import local_stopwords, build_arrival_preferences, LegacyArrivalProfile
from .arrival_ranker import DEFAULT_CONFIG, DEFAULT_BLEND, LearnedArrivalRanker, hybrid_score
from .series import load_ignored_progress_series
from .series_reconciliation import load_ignored_series

# These IDs are exposed by the public OverDrive subject filters.
GENRES = {
    'Historical Fiction': '115', 'Fiction': '26', 'Literature': '49',
    'Mystery': '57', 'Romance': '77', 'Thriller': '100', 'Fantasy': '24',
    'Christian Fiction': '97', 'Western': '95',
}
MAX_PAGES = 100
MAX_HTML_BYTES = 6_000_000
DESCRIPTION_FORMAT_VERSION = 1
logger = logging.getLogger(__name__)


class TextOnly(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []
    def handle_data(self, data):
        self.parts.append(data)
    def handle_starttag(self, tag, attrs):
        if tag in ('p', 'br', 'div', 'li'):
            self.parts.append(' ')


def plain_text(value):
    parser = TextOnly()
    parser.feed(str(value or ''))
    return ' '.join(unescape(' '.join(parser.parts)).split())


class PublicBookDataError(ValueError):
    """An incomplete or unsupported public page, rather than an HTTP failure."""


class PageText(TextOnly):
    """Read empty-result evidence from the page, excluding script templates."""
    def __init__(self):
        super().__init__()
        self.hidden_tag = None

    def handle_starttag(self, tag, attrs):
        if tag in ('script', 'style'):
            self.hidden_tag = tag
        elif not self.hidden_tag:
            super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if tag == self.hidden_tag:
            self.hidden_tag = None

    def handle_data(self, data):
        if not self.hidden_tag:
            super().handle_data(data)


class DescriptionText(PageText):
    blocks = {'p', 'div', 'li', 'blockquote'}

    def handle_starttag(self, tag, attrs):
        super().handle_starttag(tag, attrs)
        if not self.hidden_tag:
            if tag in self.blocks:
                self.parts.append('\n\n')
            elif tag == 'br':
                self.parts.append('\n')

    def handle_endtag(self, tag):
        if not self.hidden_tag and tag in self.blocks:
            self.parts.append('\n\n')
        super().handle_endtag(tag)


# Strip only standalone opening quotes with a short, explicit attribution.
ENDORSEMENT = re.compile(
    r'''(?:“[^”]+”|"[^"]+"|‘.+?’|'.+?')\s*[—–]\s*[A-Z][^\W\d_]*(?:[’'-][^\W\d_]+)*'''
    r'''(?:\s+(?:\+\s+)?[A-Z][^\W\d_]*(?:[’'-][^\W\d_]+)*){0,7}'''
    r'''(?:,\s+author of\s+[A-Z][^.!?]*)?'''
)


def library_description(value):
    parser = DescriptionText()
    parser.feed(str(value or ''))
    parser.close()
    lines = [' '.join(line.split()) for line in ''.join(parser.parts).splitlines()]
    description = re.sub(r'\n{3,}', '\n\n', '\n'.join(lines)).strip()
    return strip_opening_endorsements(description)


def strip_opening_endorsements(description):
    remaining = description
    while remaining:
        line, _, rest = remaining.partition('\n')
        if not ENDORSEMENT.fullmatch(line):
            break
        remaining = rest.lstrip('\n')
    return remaining or description


def validate_url(value):
    """Only anonymous public library URLs, with no embedded credentials."""
    value = str(value or '').strip()
    if value and '://' not in value:
        value = 'https://' + value
    parts = urlsplit(value)
    host = (parts.hostname or '').lower()
    if (parts.scheme != 'https' or not re.fullmatch(r'[a-z0-9-]+\.overdrive\.com', host)
            or host in {'api.overdrive.com', 'developer.overdrive.com', 'www.overdrive.com'}
            or parts.username or parts.password or parts.port not in (None, 443)):
        raise ValueError('Use a public library URL such as https://examplelibrary.overdrive.com, without a card number or sign-in link.')
    if parts.path.rstrip('/') not in ('', '/search'):
        raise ValueError('Paste the library homepage or its /search URL, rather than a sign-in or book page.')
    allowed = {'subject', 'mediaTypes', 'format', 'language', 'maturityLevel', 'query', 'sortBy', 'page', 'addedDate'}
    if any(k not in allowed for k, _ in parse_qsl(parts.query)):
        raise ValueError('This URL contains unsupported parameters. Use the library homepage or a public subject-search URL.')
    return urlunsplit(('https', host, '/search', parts.query, ''))


def configure_url(value, genre):
    parts = urlsplit(validate_url(value))
    # Search ownership is explicit: the collector supplies date, sort and pagination.
    params = [(k, v) for k, v in parse_qsl(parts.query) if k in {'subject', 'query', 'maturityLevel'}]
    if genre != 'From URL':
        if genre not in GENRES:
            raise ValueError('Choose a genre, or use the subject filters in your URL.')
        params = [(k, v) for k, v in params if k not in {'subject', 'query'}]
        params.append(('subject', GENRES[genre]))
    elif not any(k in {'subject', 'query'} and v for k, v in params):
        raise ValueError('To use filters from a URL, paste an OverDrive search URL with a subject or search query.')
    return urlunsplit((parts.scheme, parts.netloc, '/search', urlencode(params), ''))


def search_url(source, days, page):
    parts = urlsplit(source.url)
    params = parse_qsl(parts.query) + [
        ('sortBy', 'newlyadded'), ('addedDate', f'days-0-{days}'),
        ('mediaTypes', source.format), ('page', str(page)),
    ]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(params), ''))


def fetch_html(url):
    """Fetch without cookies or private browser sessions; validate every redirect."""
    origin = urlsplit(url).netloc
    with requests.Session() as client:
        for _ in range(4):
            response = client.get(url, timeout=(10, 35), allow_redirects=False, stream=True,
                                  headers={'User-Agent': 'BookPilot/0.3 (personal library arrivals)'})
            with response:
                if response.is_redirect:
                    url = urljoin(url, response.headers.get('Location', ''))
                    target = urlsplit(url)
                    if target.scheme != 'https' or target.netloc != origin:
                        raise ValueError('The library redirected outside its public OverDrive site.')
                    continue
                response.raise_for_status()
                chunks, size = [], 0
                for chunk in response.iter_content(65536):
                    size += len(chunk)
                    if size > MAX_HTML_BYTES:
                        raise ValueError('The library response was unexpectedly large.')
                    chunks.append(chunk)
                return b''.join(chunks).decode('utf-8')
    raise ValueError('The library redirected too many times.')


def parse_page(html):
    marker = re.search(r'window\.OverDrive\.mediaItems\s*=\s*', html)
    if not marker:
        raise PublicBookDataError('The page did not contain public book data. The library may be unavailable or require sign-in.')
    try:
        data, _ = json.JSONDecoder().raw_decode(html[marker.end():])
    except json.JSONDecodeError as exc:
        raise PublicBookDataError('The public book data was incomplete or invalid JSON.') from exc
    if isinstance(data, dict):
        records = list(data.values())
    elif isinstance(data, list):
        records = data
    else:
        shape = 'null' if data is None else type(data).__name__
        raise PublicBookDataError(f'Unexpected public book data: mediaItems was {shape}; expected an object or array of books.')
    if any(not isinstance(record, dict) or not re.fullmatch(r'\d+', str(record.get('id') or ''))
           for record in records):
        raise PublicBookDataError('Unexpected public book data: mediaItems contained entries without valid book IDs.')
    parser = PageText()
    parser.feed(html)
    text = ' '.join(unescape(' '.join(parser.parts)).split())
    # Real pagination links, rather than guessing based on the number of records.
    pages = [int(n) for n in re.findall(r'href=["\'][^"\']*\bpage=(\d+)', html)]
    count = re.search(r'Showing\s+[\d,]+\s*-\s*[\d,]+\s+of\s+([\d,]+)(\+?)\s+results', text)
    last_page = max(pages, default=1)
    total = int(count.group(1).replace(',', '')) if count else None
    if not records and (last_page > 1 or (total is not None and total > 0)
                        or not re.search(r'no results|0 results|no titles|couldn.t find|no matches', text, re.I)):
        shape = 'array' if isinstance(data, list) else 'object'
        raise PublicBookDataError(f'Empty public book data ({shape}) without a consistent empty-results message.')
    return records, last_page, total


def normalize_item(item, host):
    media_id = str(item.get('id') or '')
    title = plain_text(item.get('title'))
    author = plain_text(item.get('firstCreatorName'))
    if not author:
        author = next((plain_text(c.get('name')) for c in item.get('creators', []) if c.get('role') == 'Author'), '')
    kind = (item.get('type') or {}).get('id')
    if not re.fullmatch(r'\d+', media_id) or not title or not author or kind not in ('ebook', 'audiobook'):
        return None
    covers = item.get('covers') or {}
    cover = (covers.get('cover300Wide') or covers.get('cover150Wide') or {}).get('href', '')
    cp = urlsplit(cover)
    if cp.scheme != 'https' or not (cp.hostname or '').endswith('.od-cdn.com'):
        cover = ''
    holds_count = item.get('holdsCount')
    if isinstance(holds_count, str) and holds_count.isdigit():
        holds_count = int(holds_count)
    if type(holds_count) is not int or holds_count < 0:
        holds_count = None
    detailed_series = item.get('detailedSeries') or {}
    position = str(detailed_series.get('readingOrder') or '').strip()
    if not re.fullmatch(r'\d+(?:\.\d+)?', position):
        position = ''
    return {
        'media_id': media_id, 'title': title, 'author': author, 'format': kind,
        'description': library_description(item.get('description')), 'full_description': False,
        'description_format_version': DESCRIPTION_FORMAT_VERSION,
        'cover_url': cover, 'url': f'https://{host}/media/{media_id}',
        'subjects': [s.get('name', '') for s in item.get('subjects', [])],
        'subject_ids': [str(s.get('id')) for s in item.get('subjects', [])],
        'categories': [s.get('description', '') for s in item.get('bisac', [])],
        'languages': [s.get('id') for s in item.get('languages', [])],
        'series': plain_text(item.get('series') or detailed_series.get('seriesName')),
        'series_position': position,
        'available': bool(item.get('isAvailable')), 'holdable': bool(item.get('isHoldable')),
        'holds_count': holds_count,
        'isbn': next((f.get('isbn') for f in item.get('formats', []) if f.get('isbn')), None),
    }


def lookback_days(last_checked, now):
    if not last_checked:
        return 14
    needed = max(14, (now - last_checked).days + 8)
    return next((window for window in (14, 30, 90, 180) if window >= needed), 180)


def source_is_due(source, now=None):
    now = now or datetime.utcnow()
    return bool(source.weekly
                and (not source.last_checked or now - source.last_checked >= timedelta(days=7))
                and (not source.last_attempt or now - source.last_attempt >= timedelta(hours=1)))


def library_action_url(item):
    """OverDrive's own forwarded-action fragment, executed by the signed-in browser."""
    parts = urlsplit(item['url'])
    media_id = str(item['media_id'])
    if (parts.scheme != 'https'
            or not re.fullmatch(r'[a-z0-9-]+\.overdrive\.com', parts.netloc)
            or parts.path != f'/media/{media_id}'
            or not re.fullmatch(r'\d+', media_id)):
        raise ValueError('Invalid library title URL.')
    action = 'borrow' if item['available'] else 'hold' if item['holdable'] else None
    return urlunsplit((parts.scheme, parts.netloc, parts.path, '', f'action={action}~{media_id}')) if action else None


def collect_source(session, source, progress=lambda **kw: None, fetch=fetch_html, pause=time.sleep):
    """Commit a source only after every page succeeds. Failed scans never move its cursor."""
    now = datetime.utcnow()
    days = lookback_days(source.last_checked, now)
    source.last_attempt = now
    session.commit()
    host = urlsplit(source.url).hostname
    gathered, seen_ids, page, last_page = {}, set(), 1, 1
    page_retries = 0
    long_gap = bool(source.last_checked and (now - source.last_checked).days > 180)
    while page <= last_page:
        progress(message=f'{source.name}: checking page {page} of {last_page}…')
        url = search_url(source, days, page)
        try:
            records, discovered_last, count = parse_page(fetch(url))
        except PublicBookDataError as exc:
            logger.warning('%s search page %s: %s', source.name, page, exc)
            # One extra request per source at most. HTTP errors (including 403
            # and 429) bypass this retry and preserve the successful cursor.
            if page_retries:
                raise PublicBookDataError(f'Search page {page}: {exc}') from exc
            page_retries += 1
            progress(message=f'{source.name}: incomplete public page; retrying once after a short pause…')
            pause(3)
            try:
                records, discovered_last, count = parse_page(fetch(url))
            except PublicBookDataError as retry_exc:
                raise PublicBookDataError(f'Search page {page}, after one retry: {retry_exc}') from retry_exc
        last_page = max(last_page, discovered_last)
        if last_page > MAX_PAGES or (count is not None and count > MAX_PAGES * 24):
            raise ValueError('This search has too many arrivals for one scan. Choose a narrower genre or search URL.')
        if page > 1 and records and all(str(r.get('id')) in seen_ids for r in records):
            raise ValueError('The library repeated a page. This scan was stopped without marking it complete.')
        for record in records:
            seen_ids.add(str(record.get('id')))
            item = normalize_item(record, host)
            if not item or item['format'] != source.format:
                continue
            if source.english_only and 'en' not in item['languages']:
                continue
            # Verify the requested subject even if the site ignores a parameter.
            subject_ids = [v for k, v in parse_qsl(urlsplit(source.url).query) if k == 'subject']
            if subject_ids and not all(v in item['subject_ids'] for v in subject_ids):
                continue
            gathered[item['media_id']] = item
        page += 1
        if page <= last_page:
            pause(0.25)
    # Full descriptions make similarity more useful. Cache them across checks.
    existing = {x.media_id: x for x in session.scalars(select(ArrivalItem).where(ArrivalItem.source_id == source.id))}
    new_count, detail_errors = 0, 0
    for index, (media_id, item) in enumerate(gathered.items(), 1):
        row = existing.get(media_id)
        old = json.loads(row.payload) if row else {}
        if old.get('full_description'):
            item['description'] = old['description']
            item['full_description'] = True
            item['description_format_version'] = old.get('description_format_version')
        if not item['full_description'] or item['description_format_version'] != DESCRIPTION_FORMAT_VERSION:
            progress(message=f'{source.name}: reading descriptions {index}/{len(gathered)}…')
            try:
                details, _, _ = parse_page(fetch(item['url']))
                match = next((r for r in details if str(r.get('id')) == media_id), None)
                if match:
                    normalized_detail = normalize_item(match, urlsplit(item['url']).hostname)
                    if normalized_detail:
                        for field in ('series', 'series_position'):
                            item[field] = normalized_detail[field] or item.get(field, '')
                description = library_description(match.get('description')) if match else ''
                if description:
                    item['description'] = description
                    item['full_description'] = True
                    item['description_format_version'] = DESCRIPTION_FORMAT_VERSION
                else:
                    detail_errors += 1
            except (requests.RequestException, ValueError, json.JSONDecodeError):
                detail_errors += 1
            pause(0.15)
        if row:
            row.payload = json.dumps(item)
            row.last_seen = now
        else:
            session.add(ArrivalItem(source_id=source.id, media_id=media_id, payload=json.dumps(item), first_seen=now, last_seen=now))
            new_count += 1
    from .library_availability import best_match, identity, match_status, record_availability
    session.flush()
    observations = {}
    for row in session.scalars(select(ArrivalItem).where(ArrivalItem.source_id == source.id,
                                                        ArrivalItem.last_seen == now)):
        item = json.loads(row.payload)
        observations.setdefault(identity(item), []).append({**item, 'item_id': row.id})
    host = urlsplit(source.url).hostname
    for key, matches in observations.items():
        match = best_match(matches)
        record_availability(session, key, host, match_status(match), now, match)
    source.last_checked = now
    source.last_error = None
    session.commit()
    return {'source_id': source.id, 'name': source.name, 'new': new_count, 'scanned': len(gathered),
            'days': days, 'description_errors': detail_errors, 'page_retries': page_retries,
            'gap_warning': 'This check covers the last 180 days; earlier arrivals during the gap may be missing.' if long_gap else None}


def arrival_series_by_work(session, arrivals, passed):
    """Resolve series membership across library editions and the local catalog."""
    series_by_work = {identity: set() for identity in passed}
    for item in arrivals:
        identity = work_key(item['title'], item['author'])
        series = series_key(item.get('series'))
        names = series_by_work.setdefault(identity, set())
        if series:
            names.add(series)
    catalog = select(AuthorCatalogBook.title, Author.name, AuthorCatalogBook.series_name).join(Author)
    for title, author, name in session.execute(catalog.where(AuthorCatalogBook.series_name.is_not(None))):
        identity = work_key(title, author)
        series = series_key(name)
        if identity in series_by_work and series:
            series_by_work[identity].add(series)
    return {identity: next(iter(series)) for identity, series in series_by_work.items()
            if len(series) == 1}


def ranked_arrivals(session, diagnostics=None, *, personal_filters=False):
    """Rank arrivals with optional personal series filters."""
    preferences = local_preferences(session)
    token = local_stopwords.set(frozenset(preferences.get('ranking_stopwords', [])))
    try:
        return _ranked_arrivals(session, diagnostics, personal_filters, preferences)
    finally:
        local_stopwords.reset(token)


def _ranked_arrivals(session, diagnostics, personal_filters, preferences):
    blocked_tags = {tag_key(tag): tag for tag in excluded_tags(session)}
    profile = build_arrival_preferences(session)
    config = dict(DEFAULT_CONFIG)
    if 'regularization' in preferences:
        config['regularization'] = preferences['regularization']
    ranker = LearnedArrivalRanker(profile.examples.values(), **config)
    enough_feedback = (ranker.training_summary['selected_examples'] >= 5
                       and ranker.training_summary['pass_examples'] >= 5)
    if diagnostics is not None:
        diagnostics.update(profile.summary)
        diagnostics['discovery_ranking'] = dict(model='residual_content_v1', experimental=True,
            available=ranker.available and enough_feedback, blend=DEFAULT_BLEND, **ranker.training_summary)
    sources = {s.id: s for s in session.scalars(select(ArrivalSource))}
    activities = active_library_activity(session)
    books = list(session.scalars(select(Book)))
    recs = list(session.scalars(select(Recommendation)))
    read = {work_key(b.title, b.author) for b in books}
    read.update(work_key(r.title, r.author) for r in recs if r.already_read)
    familiar_authors = {key[1] for key in read} | {key[1] for key in profile.eligible_read_keys}
    for a in session.scalars(select(Author)):
        aliases = {author_key(a.name), author_key(a.normalized_name)}
        if aliases & familiar_authors:
            familiar_authors.update(aliases)
    hidden = {author_key(a.name) for a in session.scalars(select(Author).where(Author.hidden.is_(True)))}
    hidden.update(author_key(a.normalized_name) for a in session.scalars(select(Author).where(Author.hidden.is_(True))))
    passed = {work_key(r.title, r.author) for r in recs if r.thumbs_down}
    excluded = {work_key(r.title, r.author) for r in recs if r.non_english or r.duplicate}
    saved = {(*work_key(r.title, r.author), r.format) for r in recs if r.thumbs_up and not r.thumbs_down}
    feedback_by_work = {}
    for rec in recs:
        feedback_by_work.setdefault(work_key(rec.title, rec.author), []).append(rec)
    legacy = LegacyArrivalProfile(session)
    grouped = {}
    arrival_metadata = []
    for row in session.scalars(select(ArrivalItem)):
        source = sources.get(row.source_id)
        if not source:
            continue
        item = json.loads(row.payload)
        if personal_filters:
            arrival_metadata.append(item)
        if item.get('lookup_only'):
            continue
        key = (*work_key(item['title'], item['author']), item['format'])
        option = {'source_id': source.id, 'item_id': row.id, 'library': source.name, 'genre': source.genre,
                  'url': item['url'], 'available': item['available'], 'holdable': item['holdable'],
                  'holds_count': item.get('holds_count'), 'checked_at': row.last_seen.isoformat() + 'Z',
                  'first_seen': row.first_seen.isoformat() + 'Z'}
        if key in grouped:
            grouped[key]['libraries'].append(option)
            grouped[key]['subjects'] = list(dict.fromkeys([*grouped[key].get('subjects', []), *item.get('subjects', [])]))
            grouped[key]['first_seen'] = max(grouped[key]['first_seen'], row.first_seen.isoformat() + 'Z')
            # A complete description from another library is preferable.
            if item.get('full_description') and not grouped[key].get('full_description'):
                grouped[key]['description'] = item['description']
                grouped[key]['full_description'] = True
            continue
        grouped[key] = {**item, 'id': row.id, 'libraries': [option], 'first_seen': row.first_seen.isoformat() + 'Z'}
    selected_works = {key[:2] for key in saved} | {key[:2] for key in activities}
    ignored_series, series_by_work, series_passes = set(), {}, Counter()
    if personal_filters:
        ignored_series = {(author_key(row.get('author')), series_key(row.get('name')))
                          for row in load_ignored_series(session) + load_ignored_progress_series(session)}
        series_pass_works = passed - read - excluded - selected_works
        series_by_work = arrival_series_by_work(session, arrival_metadata, series_pass_works)
        series_passes.update((identity[1], series_by_work[identity]) for identity in series_pass_works
                             if identity in series_by_work)
    # Keep a saved library handoff visible even if its search is later removed.
    for key, activity in activities.items():
        if key not in grouped:
            item = json.loads(activity.payload)
            grouped[key] = {**item, 'id': -activity.id, 'first_seen': activity.requested_at.isoformat() + 'Z',
                            'libraries': [{'source_id': activity.source_id, 'item_id': None,
                                           'library': activity.library_name, 'genre': '', 'url': item['url'],
                                           'available': item['available'], 'holdable': item['holdable'],
                                           'holds_count': item.get('holds_count'),
                                           'checked_at': activity.requested_at.isoformat() + 'Z'}]}
    results = []
    for key, item in grouped.items():
        item['libraries'].sort(key=lambda library: (
            not library['available'],
            library['holds_count'] if type(library['holds_count']) is int else float('inf'),
            library['library'].casefold(),
        ))
        base_key = key[:2]
        familiar_author = base_key[1] in familiar_authors
        series_identity = (base_key[1], series_by_work.get(base_key))
        explicitly_ignored = series_identity in ignored_series
        series_pass_count = series_passes[series_identity]
        screened_series = (explicitly_ignored or series_pass_count > 3) and base_key not in selected_works
        reason = None
        if base_key in read:
            reason = 'Already in your reading history or marked read'
        elif author_key(item['author']) in hidden:
            reason = 'Author hidden in BookPilot'
        elif base_key in passed:
            reason = 'Previously passed in BookPilot'
        elif base_key in excluded:
            reason = 'Language or duplicate exclusion in BookPilot'
        if preferences.get('exclude_course_material'):
            kind = classify_catalog_item(item['title'], ' '.join(item['categories']), item['description'])
            if kind['content_type'] == 'course_material':
                reason = 'Looks like course material'
        score, topic_strength, similar, author_count = legacy.assess(item)
        bucket = 'familiar' if author_count else ('review' if similar else 'other')
        baseline_score, baseline_bucket = score, bucket
        preference = profile.assess(item, score, topic_strength, familiar=bool(author_count))
        score = preference['score']
        if bucket == 'other' and preference['has_positive_match']:
            bucket = 'review'
        previous_score, previous_bucket = score, bucket
        experimental_score, experimental_bucket = score, bucket
        learned = None
        if not familiar_author and enough_feedback:
            prediction = ranker.predict(item)
            if prediction['available']:
                candidate_score = hybrid_score(ranker, item, score)
                if candidate_score != score:
                    experimental_score = candidate_score
                    learned = dict(model='residual_content_v1', score=round(candidate_score, 4),
                                   evidence=prediction['evidence'])
                    if bucket == 'other' and candidate_score >= 50:
                        experimental_bucket = 'review'
        explanation = (f'{author_count} loan record{"s" if author_count != 1 else ""} by this author' if author_count
                       else 'Description/topic overlap with your reading history' if similar
                       else 'Similar to your selected books or reading history' if preference['has_positive_match']
                       else 'Limited evidence from your reading history; available for browsing')
        if key in saved:
            bucket, baseline_bucket, explanation = 'saved', 'saved', 'Saved to BookPilot To Read'
            previous_bucket = bucket
            experimental_bucket = bucket
        activity = activities.get(key)
        item['library_activity'] = serialize_activity(activity) if activity else None
        if activity:
            bucket, baseline_bucket, explanation = 'library', 'library', f'{item["library_activity"]["label"]} at {activity.library_name}'
            previous_bucket = bucket
            experimental_bucket = bucket
        elif any(k[:2] == base_key for k in activities):
            reason = 'A library action is already tracked for another format of this book'
        blocked_tag = next((blocked_tags[tag_key(str(tag))] for tag in item.get('subjects', [])
                            if tag_key(str(tag)) in blocked_tags), None)
        story_reason = None
        if preferences:
            story_reason, item['content_filter'] = assess_content(
                item, preferences, familiar=familiar_author, selected=key in saved or activity is not None)
        if not activity and blocked_tag and tag_key(blocked_tag) not in preferences.get('conditional_tags', []):
            reason = f'{blocked_tag} tag excluded by your browsing preference'
        elif not reason and story_reason:
            reason = story_reason
        if screened_series and base_key not in read | passed | excluded:
            reason = ('Series explicitly ignored in BookPilot' if explicitly_ignored else
                      f'Series excluded after {series_pass_count} passed titles')
        if reason:
            bucket, baseline_bucket, explanation = 'excluded', 'excluded', reason
            previous_bucket = bucket
            experimental_bucket = bucket
        feedback = feedback_by_work.get(base_key, [])
        decision = 'read' if base_key in read else 'pass' if base_key in passed else 'save' if key in saved else None
        relevant = [rec for rec in feedback if rec.feedback_date and (
            (decision == 'read' and rec.already_read) or (decision == 'pass' and rec.thumbs_down)
            or (decision == 'save' and rec.thumbs_up and not rec.thumbs_down and rec.format == item['format']))]
        item['review_decision'] = decision
        item['reviewed_at'] = max((rec.feedback_date for rec in relevant), default=None)
        if item['reviewed_at']:
            item['reviewed_at'] = item['reviewed_at'].isoformat() + 'Z'
        item['awaiting_review'] = (base_key not in read and base_key not in passed
                                   and not screened_series
                                   and base_key not in excluded and key not in saved
                                   and author_key(item['author']) not in hidden
                                   and not any(k[:2] == base_key for k in activities))
        item.update(bucket=bucket, baseline_bucket=baseline_bucket, score=score, baseline_score=baseline_score,
                    previous_score=previous_score, previous_bucket=previous_bucket, learned_ranking=learned,
                    experimental_score=experimental_score, experimental_bucket=experimental_bucket,
                    preference=preference, reason=explanation, similar_books=similar, author_count=author_count)
        results.append(item)
    results.sort(key=lambda x: (x['score'], x['first_seen']), reverse=True)
    return results
