"""A bounded, non-LLM synopsis pilot for an existing ebook recommendation queue."""
from collections import defaultdict
from datetime import datetime, timezone
from hashlib import sha256
from html import unescape
from html.parser import HTMLParser
from pathlib import Path
import json
import re
import time
import unicodedata
from urllib.parse import quote
import requests
from .history_crosscheck import normalize_work_title


def title_key(title):
    title = str(title or '').replace('’', "'").replace('‘', "'")
    return normalize_work_title(title)


def display_title(title):
    return re.sub(r'\s*\([^)]*(?:book\s*#?\s*\d+|#\s*\d+)[^)]*\)\s*$', '', title, flags=re.I).strip()


def author_matches(names, author):
    """Match complete names, allowing punctuation and a missing middle name."""
    def key(value):
        if not isinstance(value, str): return []
        value = ''.join(c for c in unicodedata.normalize('NFKD', value.casefold())
                        if not unicodedata.combining(c))
        return re.findall(r'\w+', value)
    target = key(author)
    if not target or not isinstance(names, (list, tuple)): return False
    for name in names:
        candidate = key(name)
        if candidate == target: return True
        if len(candidate) >= 2 and len(target) >= 2 and candidate[0] == target[0] and candidate[-1] == target[-1]:
            if sorted((len(candidate), len(target))) == [2, 3]: return True
            if len(candidate) == len(target) == 3 and (len(candidate[1]) == 1 or len(target[1]) == 1):
                if candidate[1][0] == target[1][0]: return True
    return False


def plain_description(value):
    """Extract readable text, preserving word boundaries and omitting hidden HTML."""
    if not isinstance(value, str): return ''
    class TextParser(HTMLParser):
        def __init__(self):
            super().__init__(convert_charrefs=True)
            self.parts = []; self.hidden = 0
        def handle_starttag(self, tag, attrs):
            if tag in ('script', 'style'): self.hidden += 1
            if tag in ('p', 'div', 'br', 'li', 'h1', 'h2', 'h3'): self.parts.append(' ')
        def handle_endtag(self, tag):
            if tag in ('script', 'style') and self.hidden: self.hidden -= 1
            if tag in ('p', 'div', 'li', 'h1', 'h2', 'h3'): self.parts.append(' ')
        def handle_data(self, data):
            if not self.hidden: self.parts.append(data)
    parser = TextParser(); parser.feed(value); parser.close()
    return ' '.join(unescape(''.join(parser.parts)).split())


def excerpt(text, max_words=140):
    words = text.split()
    if len(words) <= max_words:
        return text
    short = ' '.join(words[:max_words])
    # Prefer a complete final sentence, without reducing a long first sentence to nothing.
    stop = max(short.rfind('. '), short.rfind('! '), short.rfind('? '))
    return short[:stop+1] if stop > len(short)//2 else short + '…'


def series_hint(volume):
    info = volume.get('volumeInfo', {})
    for value in [info.get('title', ''), info.get('subtitle', '')]:
        if not isinstance(value, str): continue
        match = re.search(r'\(([^()]+?)\s+(?:Book\s*)?#\s*(\d+)\)', value, flags=re.I)
        if not match:
            match = re.search(r'\(([^()]+?)\s+Book\s+(\d+)\)', value, flags=re.I)
        if match:
            name = re.sub(r'^the\s+', '', match[1].strip(), flags=re.I)
            return name, int(match[2])
    return None, None


def select_volume(candidates, title, author):
    matches = [v for v in candidates if isinstance(v, dict) and isinstance(v.get('volumeInfo'), dict) and
               isinstance(v['volumeInfo'].get('authors'), list) and all(isinstance(a,str) for a in v['volumeInfo']['authors']) and
               isinstance(v['volumeInfo'].get('title'), str) and bool(title_key(title)) and
               title_key(v.get('volumeInfo', {}).get('title')) == title_key(title) and
               author_matches(v.get('volumeInfo', {}).get('authors', []), author) and
               str(v.get('volumeInfo', {}).get('language') or 'en').casefold().split('-')[0] == 'en']
    if not matches:
        return None, None, None
    best = max(matches, key=lambda v: len(plain_description(v['volumeInfo'].get('description'))))
    hints = {series_hint(v) for v in matches if series_hint(v)[0]}
    # Conflicting memberships stay unresolved instead of guessing.
    name, position = next(iter(hints)) if len(hints) == 1 else (None, None)
    return best, name, position


class GoogleSynopsisLookup:
    """Verify identity before accepting cached search, ISBN, or volume descriptions.

    All search and detail requests share one budget. Successful responses remain
    reusable offline; empty or inadequate responses expire quickly for live runs.
    """
    endpoint = 'https://www.googleapis.com/books/v1/volumes'
    provider = 'Google Books'

    def __init__(self, cache_dir, *, legacy_cache=None, author='', offline=False,
                 max_calls=10, delay=2.0, api_key=None, request=None,
                 max_calls_per_title=6, cache_ttl=30 * 86400, negative_ttl=6 * 3600):
        self.cache_dir = Path(cache_dir); self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.offline, self.max_calls, self.delay, self.api_key = offline, max(0, max_calls), max(0, delay), api_key
        self.max_calls_per_title = max(0, max_calls_per_title)
        self.cache_ttl, self.negative_ttl = cache_ttl, negative_ttl
        self.request = request or requests.get
        self.calls = 0; self.cache_hits = 0; self.stop_reason = None
        self.legacy = defaultdict(list); self.books = {}; self._responses = {}; self._failures = {}
        self._last_request = None
        if legacy_cache:
            for path in Path(legacy_cache).glob('*.json'):
                try:
                    data = json.loads(path.read_text())
                    for volume in self._items(data):
                        info = volume.get('volumeInfo', {})
                        if isinstance(info, dict) and author_matches(info.get('authors', []), author):
                            self.legacy[title_key(info.get('title'))].append(volume)
                except (OSError, ValueError, TypeError, AttributeError):
                    continue

    @staticmethod
    def _items(data):
        if not isinstance(data, dict): return []
        if isinstance(data.get('volumeInfo'), dict): return [data]
        items = data.get('items', [])
        return [item for item in items if isinstance(item, dict)] if isinstance(items, list) else []

    @staticmethod
    def _isbn(value):
        """Normalize ISBN-10/13 to the same identifier; reject malformed input."""
        value = re.sub(r'[-\s]', '', str(value or '')).upper()
        if re.fullmatch(r'\d{9}[\dX]', value):
            if sum((10-i) * (10 if c == 'X' else int(c)) for i, c in enumerate(value)) % 11:
                return None
            prefix = '978' + value[:9]
            return prefix + str((-sum(int(c) * (1 if i % 2 == 0 else 3) for i, c in enumerate(prefix))) % 10)
        if re.fullmatch(r'97[89]\d{10}', value):
            if sum(int(c) * (1 if i % 2 == 0 else 3) for i, c in enumerate(value)) % 10 == 0:
                return value
        return None

    def set_books(self, books):
        """Seed known identifiers without performing requests or expanding the queue."""
        for book in books:
            if not isinstance(book, dict) or not book.get('title'): continue
            key = (title_key(book['title']), str(book.get('author') or '').casefold().strip())
            entry = self.books.setdefault(key, {'isbns': [], 'volume_ids': []})
            identifiers = [book.get('isbn'), book.get('isbn13'), book.get('isbn10')]
            if isinstance(book.get('isbns'), list): identifiers.extend(book['isbns'])
            for value in identifiers:
                isbn = self._isbn(value)
                if isbn and isbn not in entry['isbns']: entry['isbns'].append(isbn)
            volume_id = book.get('google_books_id') or book.get('volume_id')
            if isinstance(volume_id, str) and volume_id and volume_id not in entry['volume_ids']:
                entry['volume_ids'].append(volume_id)

    def _path(self, key):
        # Keep the original query hash compatible with existing synopsis caches.
        return self.cache_dir / (sha256(key.encode()).hexdigest() + '.json')

    def _fetch(self, key, params, title, author, *, volume_id=None, live=False, remaining=0):
        if key in self._responses: return self._responses[key], 'cached'
        path = self._path(key)
        try:
            data = json.loads(path.read_text())
            valid = isinstance(data, dict) and ('error' not in data) and (
                isinstance(data.get('volumeInfo'), dict) if volume_id else isinstance(data.get('items', []), list))
            if valid:
                best, _, _ = select_volume(self._items(data), title, author)
                useful = best and len(plain_description(best['volumeInfo'].get('description')).split()) >= 50
                ttl = self.cache_ttl if useful else self.negative_ttl
                fresh = time.time() - path.stat().st_mtime <= ttl
                if self.offline or fresh:
                    # Offline replay must not pin an expired miss for a later live pass.
                    if fresh: self._responses[key] = data
                    return data, 'cached'
        except (OSError, ValueError, TypeError):
            pass
        if not live or self.offline or self.stop_reason or self.calls >= self.max_calls or remaining <= 0:
            return None, None
        if key in self._failures: return None, None
        if self._last_request is not None:
            wait = self.delay - (time.monotonic() - self._last_request)
            if wait > 0: time.sleep(wait)
        self.calls += 1; self._last_request = time.monotonic()
        request_params = dict(params)
        if self.api_key: request_params['key'] = self.api_key
        url = self.endpoint + ('/' + quote(volume_id, safe='') if volume_id else '')
        try:
            response = self.request(url, params=request_params, timeout=15)
            if response.status_code in (429, 401, 403):
                self.stop_reason = f'Google Books returned HTTP {response.status_code}; live lookups stopped.'
                self._failures[key] = self.stop_reason
                return None, None
            if response.status_code != 200:
                self._failures[key] = f'Google Books returned HTTP {response.status_code}.'
                return None, None
            data = response.json()
            if not isinstance(data, dict) or 'error' in data or (not isinstance(data.get('volumeInfo'), dict) if volume_id
                    else not isinstance(data.get('items', []), list)):
                self._failures[key] = 'Google Books returned unexpected data.'
                return None, None
        except (requests.RequestException, ValueError):
            # Request exceptions can include the API key in their URL.
            self._failures[key] = 'Google Books lookup failed; no synopsis accepted.'
            return None, None
        self._responses[key] = data
        try:
            path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n')
        except OSError:
            pass  # A cache write failure must not discard a verified live response.
        return data, 'fresh'

    def lookup(self, title, author, isbn=None):
        search_title = display_title(title).replace('"', ' ').strip()
        search_author = str(author or '').replace('"', ' ').strip()
        query = f'intitle:"{search_title}" inauthor:"{search_author}"'
        identifiers = self.books.get((title_key(title), str(author or '').casefold().strip()), {})
        isbns = list(identifiers.get('isbns', []))
        explicit_isbn = self._isbn(isbn)
        if explicit_isbn and explicit_isbn not in isbns: isbns.insert(0, explicit_isbn)
        candidates = list(self.legacy.get(title_key(title), [])); provenance = {}
        start_calls = self.calls; attempted_details = set(); last_note = None

        def add(data, origin, expected_isbn=None):
            for item in self._items(data):
                if expected_isbn:
                    info = item.get('volumeInfo', {})
                    values = info.get('industryIdentifiers', []) if isinstance(info, dict) else []
                    if not isinstance(values, list) or not any(isinstance(v, dict) and self._isbn(v.get('identifier')) == expected_isbn for v in values):
                        continue
                candidates.append(item); provenance[id(item)] = origin

        def best_result():
            best, series, position = select_volume(candidates, title, author)
            if not best: return None
            return self.result(best, series, position, provenance.get(id(best), 'cached'), query)

        def fetch(key, params, *, volume_id=None, live=False):
            return self._fetch(key, params, title, author, volume_id=volume_id, live=live,
                               remaining=self.max_calls_per_title - (self.calls - start_calls))

        # Load every known query/detail cache before spending a fresh request.
        queries = [(f'isbn:{value}', value) for value in isbns[:2]]
        queries += [(query, None), (f'"{search_title}" "{search_author}"', None)]
        if title_key(title) != search_title.casefold():
            fallback = f'intitle:"{title_key(title)}" inauthor:"{search_author}"'
            if fallback != query: queries.append((fallback, None))
        for search, expected_isbn in queries:
            data, origin = fetch(search, {}, live=False)
            add(data, origin, expected_isbn)
        known_ids = list(identifiers.get('volume_ids', []))
        known_ids += [v.get('id') for v in candidates if select_volume([v], title, author)[0] is not None]
        for volume_id in dict.fromkeys(v for v in known_ids if isinstance(v, str) and v):
            data, origin = fetch('volume:' + volume_id, {}, volume_id=volume_id)
            if isinstance(data, dict) and data.get('id') == volume_id: add(data, origin)
        result = best_result()
        if result and (result['status'] == 'synopsis' or self.offline):
            if result['provenance'] == 'cached': self.cache_hits += 1
            return result

        def get_details():
            # Only retrieve known identifiers or title-and-author verified matches.
            ids = list(identifiers.get('volume_ids', []))
            matches = [v for v in candidates if select_volume([v], title, author)[0] is not None]
            matches.sort(key=lambda v: len(plain_description(v['volumeInfo'].get('description'))), reverse=True)
            ids += [v.get('id') for v in matches]
            for volume_id in dict.fromkeys(v for v in ids if isinstance(v, str) and v):
                if volume_id in attempted_details or len(attempted_details) >= 2: continue
                attempted_details.add(volume_id)
                data, origin = fetch('volume:' + volume_id, {'projection': 'full'}, volume_id=volume_id, live=True)
                # A detail endpoint must return the volume that was requested.
                if isinstance(data, dict) and data.get('id') == volume_id: add(data, origin)
                found = best_result()
                if found and found['status'] == 'synopsis': return found
            return None

        detailed = get_details()
        if detailed: result = detailed
        else:
            for search, expected_isbn in queries:
                data, origin = fetch(search, {'q': search, 'maxResults': 10, 'printType': 'books',
                                            'langRestrict': 'en', 'projection': 'full'}, live=True)
                add(data, origin, expected_isbn)
                result = best_result()
                if result and result['status'] == 'synopsis': break
                detailed = get_details()
                if detailed:
                    result = detailed; break
                if search in self._failures:
                    last_note = self._failures[search]
                    break
        result = best_result()
        if result and result['description']:
            if result['provenance'] == 'cached': self.cache_hits += 1
            return result
        note = self.stop_reason or last_note
        if not note:
            if self.offline: note = 'No cached synopsis; live requests disabled.'
            elif self.calls >= self.max_calls or self.calls - start_calls >= self.max_calls_per_title:
                note = 'Fresh lookup limit reached; resume later.'
            else: note = 'No matching English title-and-author synopsis was returned.'
        return {'status': 'unresolved', 'query': query, 'note': note}

    @staticmethod
    def result(volume, series, position, provenance, query):
        info = volume['volumeInfo']; text = plain_description(info.get('description'))
        volume_id = volume.get('id') if isinstance(volume.get('id'), str) else None
        return {'status':'synopsis' if len(text.split()) >= 50 else 'brief' if text else 'unresolved',
                'query':query,'volume_id':volume_id,'matched_title':info.get('title'),
                'matched_authors':info.get('authors'), 'description':text,
                'story':excerpt(text), 'series_name':series,'series_position':position,
                'provenance':provenance,'provider':'Google Books',
                'source':'https://books.google.com/books?id='+quote(volume_id, safe='') if volume_id else None,
                'note':'Only a short description was returned.' if text and len(text.split()) < 50 else
                       'No synopsis was returned.' if not text else ''}


def build_review(queue, author, lookup):
    provider = getattr(lookup, 'provider', 'Google Books')
    selected = [b for b in queue if b.get('author','').casefold().strip() == author.casefold().strip()
                and b.get('format','ebook') == 'ebook']
    by_work = defaultdict(list)
    for book in selected:
        by_work[title_key(book['title'])].append(book)
    if hasattr(lookup, 'prepare'):
        lookup.prepare([copies[0]['title'] for copies in by_work.values()], author)
    books = []; buckets = defaultdict(list); audit = []
    for copies in by_work.values():
        # Prefer the existing record with explicit series metadata for feedback identity.
        book = max(copies, key=lambda b:(bool(b.get('series_name')), b.get('match_score',0)))
        result = lookup.lookup(book['title'], author)
        name = book.get('series_name') or result.get('series_name')
        name = re.sub(r'^the\s+', '', name.strip(), flags=re.I) if name else None
        position = book.get('series_position') if book.get('series_position') is not None else result.get('series_position')
        if name: name = re.sub(r'\s+Book$', '', name, flags=re.I).strip()
        group_id = ('series:'+title_key(name)) if name else 'work:'+str(book['catalog_book_id'])
        title = display_title(result.get('matched_title') or book['title'])
        row = dict(catalog_id=book['catalog_book_id'],title=book['title'],display_title=title,
                   aliases=[b['title'] for b in copies if b['catalog_book_id'] != book['catalog_book_id']],
                   story=result.get('story') or f'No verified {provider} synopsis available.',
                   source=result.get('source'), source_label=f"{result.get('provider',provider)} · {result.get('provenance','unresolved')}",
                   research_note=result.get('note',''),research_status=result['status'],
                   group_id=group_id,position=position,queue_score=book.get('match_score',0))
        books.append(row);buckets[group_id].append(row)
        audit.append({'catalog_id':row['catalog_id'],'catalog_title':row['title'],**result,
                      'group_name':name,'position':position,'group_evidence':'Existing ebook queue' if book.get('series_name') else
                      getattr(lookup, 'series_evidence', 'Google Books title/subtitle') if result.get('series_name') else 'Not identified'})
    # Only provider-confirmed identical work IDs can merge differently labeled editions.
    by_provider_id = {}
    for row, evidence in zip(list(books), audit):
        provider_id = evidence.get('hardcover_book_id')
        if provider_id is None: continue
        if provider_id not in by_provider_id:
            by_provider_id[provider_id] = row
            continue
        canonical = by_provider_id[provider_id]
        canonical['aliases'].extend([row['title'], *row['aliases']])
        books.remove(row)
        buckets[row['group_id']].remove(row)
        evidence['merged_into_catalog_id'] = canonical['catalog_id']
    buckets = {gid:members for gid,members in buckets.items() if members}
    groups = []
    for rank,(gid,members) in enumerate(sorted(buckets.items(),key=lambda item:(-max(b['queue_score'] for b in item[1]),item[0])),1):
        is_series=gid.startswith('series:')
        evidence = next(a for a in audit if a['catalog_id']==members[0]['catalog_id'])
        members.sort(key=lambda b:(b['position'] if isinstance(b['position'],int) else 999,b['display_title']))
        for b in members:b['rank']=rank
        # This is an extractive overview, not an invented series-level narrative.
        premises = [f"{b['display_title']}: {excerpt(b['story'],35)}" for b in members if b['research_status']!='unresolved']
        story = ' '.join(premises) if is_series and premises else (
            members[0]['story'] if not is_series else 'No verified synopses available for these queued titles.')
        series_description = next((a.get('series_description') for a in audit if a['catalog_id'] in {b['catalog_id'] for b in members} and
                                  a.get('series_name') and title_key(a['series_name']) == title_key(evidence['group_name']) and a.get('series_description')), None) if is_series else None
        if series_description: story = excerpt(series_description, 200)
        groups.append(dict(id=gid,rank=rank,title=evidence['group_name'] if is_series else members[0]['display_title'],
                           story=story,kind='candidate_series' if is_series else 'unidentified_work',
                           note=(f'{provider} series description. Full series membership has not been checked.' if series_description else
                                 f'Overview extracted from the queued books’ {provider} descriptions. Full series membership has not been checked.') if is_series else
                                f'Series membership was not identified from the queue or these {provider} results.'))
    books.sort(key=lambda b:(b['rank'],b['position'] if isinstance(b['position'],int) else 999,b['display_title']))
    counts = {status:sum(b['research_status']==status for b in books) for status in ('synopsis','brief','unresolved')}
    review = dict(author=author,format='ebook',books=books,groups=groups,
        review_note=f"{provider} pilot: {len(selected)} queued entries consolidated into {len(books)} works. {counts['synopsis']} substantial synopses, {counts['brief']} brief, {counts['unresolved']} unresolved. Order uses existing ebook scores; series overviews use excerpts, with no LLM synthesis or bibliography checks. {lookup.calls} live calls; {lookup.cache_hits} cache matches.",
        research_date=datetime.now(timezone.utc).date().isoformat(),
        basis='Existing ebook recommendation score; not an LLM or synopsis-based reranking.',
        research={'input_entries':len(selected),'unique_works':len(books),'counts':counts,
                  'live_calls':lookup.calls,'cache_matches':lookup.cache_hits,'stop_reason':lookup.stop_reason,
                  'offline':lookup.offline,'books':audit})
    return review


class CombinedSynopsisLookup:
    """Reuse Google descriptions; get Hardcover plots and series in bounded batches."""
    provider = 'Google Books / Hardcover'
    series_evidence = 'Matched Google Books / Hardcover metadata'

    def __init__(self, google, hardcover):
        self.google, self.hardcover = google, hardcover
        self.google_results = {}; self.cache_hits = 0; self.offline = hardcover.offline

    @property
    def calls(self): return self.hardcover.calls

    @property
    def stop_reason(self): return self.hardcover.stop_reason

    def prepare(self, titles, author):
        self.google_results = {title_key(t): self.google.lookup(t, author) for t in titles}
        self.hardcover.prepare(titles, author)

    def lookup(self, title, author):
        google = self.google_results[title_key(title)]
        hardcover = self.hardcover.lookup(title, author)
        if google['status'] == 'synopsis':
            result = {**google, 'provider':'Google Books'}
        else:
            best = max([google, hardcover], key=lambda r:len(r.get('description', '')))
            result = {**best, 'provider':'Hardcover' if best is hardcover else 'Google Books'}
        if hardcover.get('hardcover_book_id'):
            result['hardcover_book_id'] = hardcover['hardcover_book_id']
            if hardcover.get('series_name'):
                for field in ['series_name','series_position','series_description','series_source']:
                    result[field] = hardcover.get(field)
        if result.get('provenance') == 'cached': self.cache_hits += 1
        return result
