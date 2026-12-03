"""Bounded, cache-first Open Library synopses with verified book identities.

Open Library separates works, editions and author records. A work without a
description is therefore not a final miss: an English edition may have one.
See https://openlibrary.org/dev/docs/api/books and /dev/docs/api/search.
"""
from collections import defaultdict
from hashlib import sha256
from pathlib import Path
import json
import math
import os
import re
import tempfile
import time
from urllib.parse import urljoin, urlsplit

import requests

from .api.openlibrary import sanitize_filename
from .author_research import author_matches, display_title, excerpt, plain_description, title_key


def record_key(value, kind=None):
    """Accept only Open Library record identifiers, never arbitrary URLs."""
    if not isinstance(value, str):
        return None
    if re.fullmatch(r'OL\d+[WMA]', value):
        value = {'W': '/works/', 'M': '/books/', 'A': '/authors/'}[value[-1]] + value
    match = re.fullmatch(r'/(works/OL\d+W|books/OL\d+M|authors/OL\d+A)', value)
    return value if match and (kind is None or value.startswith('/' + kind + '/')) else None


def isbn_key(value):
    if not isinstance(value, str):
        return None
    value = re.sub(r'[-\s]', '', value).upper()
    return '/isbn/' + value if re.fullmatch(r'(?:\d{9}[\dX]|\d{13})', value) else None


def languages(data):
    values = data.get('languages')
    return {row['key'] for row in values if isinstance(row, dict) and isinstance(row.get('key'), str)} if isinstance(values, list) else set()


def description(data):
    value = data.get('description')
    if isinstance(value, dict):
        value = value.get('value')
    return plain_description(value) if isinstance(value, str) else ''


def foreign_description(text):
    # Work records commonly omit language metadata. Catch strong text evidence
    # as well, without making a language guess from a few names or short phrases.
    words = set(re.findall(r'\b[^\W\d_]+\b', text.casefold()))
    english = words & {'the', 'and', 'her', 'his', 'with', 'from', 'she', 'he', 'their'}
    dutch = words & {'een', 'het', 'haar', 'zijn', 'heeft', 'wordt', 'binnen', 'jonge', 'gemeenschap', 'verlangen', 'vrouw'}
    if len(dutch) >= 3 and len(english) < 2:
        return True
    if len(text.split()) >= 15:
        try:
            from .title_language_detector import title_language_prediction
            return title_language_prediction(text)[0] == 'foreign'
        except ImportError:
            pass
    return False


class OpenLibrarySynopsisLookup:
    """Use existing IDs first, then a small title-and-author discovery search.

    Every HTTP request, including author verification and edition fallbacks,
    counts against one budget. Cached evidence remains usable after that budget
    or a rate limit is reached. Legacy cache files are read without cleanup.
    """
    provider = 'Open Library'
    endpoint = 'https://openlibrary.org'
    positive_ttl = 30 * 24 * 60 * 60
    missing_ttl = 24 * 60 * 60
    edition_limit = 20
    candidate_limit = 5

    def __init__(self, cache_dir, *, legacy_cache=None, offline=False,
                 max_calls=8, delay=1.1, request=None):
        self.cache_dir = Path(cache_dir)
        self.legacy_cache = Path(legacy_cache) if legacy_cache is not None else None
        self.offline = offline
        self.max_calls = max(0, int(max_calls))
        self.delay = max(0, float(delay))
        self.request = request or requests.get
        self.calls = 0
        self.cache_hits = 0
        self.stop_reason = None
        self.books = defaultdict(list)
        self._responses = {}
        self._results = {}

    @staticmethod
    def _identity(title, author):
        return title_key(title), str(author or '').strip().casefold()

    def set_books(self, books):
        self.books.clear()
        self._results.clear()
        for book in books:
            if isinstance(book, dict) and book.get('title') and book.get('author'):
                self.books[self._identity(book['title'], book['author'])].append(book)

    def prepare(self, titles, author):
        # Lookup is lazy. In particular, the orchestrator can run a cache-only
        # pass and subsequently enable live requests on this same instance.
        self._results.clear()

    def path(self, endpoint, params=None):
        # Version new envelopes separately from the pilot's raw response files.
        # Reading the old files is compatible; overwriting them would break the
        # still-supported standalone pilot.
        key = 'openlibrary-synopsis-v1:' + json.dumps([endpoint, params], sort_keys=True)
        return self.cache_dir / (sha256(key.encode()).hexdigest() + '.json')

    def _pilot_paths(self, endpoint, params):
        if params or endpoint == '/search.json' or endpoint.endswith('/editions.json'):
            return []
        key = endpoint.removesuffix('.json')
        return [self.cache_dir / (sha256(key.encode()).hexdigest() + '.json')]

    def _legacy_paths(self, endpoint, params):
        if self.legacy_cache is None:
            return []
        options = [params]
        if endpoint.endswith('/editions.json'):
            options += [{'limit': 100}, None]  # Existing catalog client and older caches.
        return [self.legacy_cache / (sanitize_filename(f"{endpoint}_{option or ''}") + '.json') for option in options]

    def _ttl(self, data, endpoint):
        if not data or ('docs' in data and not data['docs']) or ('entries' in data and not data['entries']):
            return self.missing_ttl
        if endpoint == '/search.json':
            # Discovery hits may be the wrong edition or have no description.
            # Successful book records have their own longer-lived cache.
            return self.missing_ttl
        if endpoint.endswith('/editions.json'):
            entries = data.get('entries', [])
            usable = any(isinstance(row, dict) and description(row) and '/languages/eng' in languages(row)
                         for row in entries)
            return self.positive_ttl if usable else self.missing_ttl
        if endpoint.startswith(('/works/', '/books/', '/isbn/')) and not endpoint.endswith('/editions.json') and not description(data):
            return self.missing_ttl
        return self.positive_ttl

    @staticmethod
    def _valid_response(data, endpoint):
        if not isinstance(data, dict):
            return False
        if not data:  # A cached HTTP 404.
            return True
        if endpoint == '/search.json':
            return isinstance(data.get('docs'), list)
        if endpoint.endswith('/editions.json'):
            return isinstance(data.get('entries'), list)
        if endpoint.startswith('/authors/'):
            return isinstance(data.get('name'), str) and bool(data['name'].strip())
        return isinstance(data.get('title'), str) and bool(data['title'].strip())

    def _save(self, path, data):
        temporary = None
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent, suffix='.tmp', delete=False) as handle:
                temporary = Path(handle.name)
                json.dump({'_bookpilot_cache': 1, 'fetched_at': time.time(), 'data': data}, handle, ensure_ascii=False)
            os.replace(temporary, path)
        except (OSError, TypeError, ValueError):
            if temporary is not None:
                try:
                    temporary.unlink(missing_ok=True)
                except OSError:
                    pass

    def _get(self, endpoint, params=None, _redirects=()):
        if not (endpoint == '/search.json' or re.fullmatch(
                r'/(?:works/OL\d+W(?:/editions)?|books/OL\d+M|authors/OL\d+A|isbn/(?:\d{9}[\dX]|\d{13}))\.json', endpoint)):
            return None, 'unresolved', False
        identity = json.dumps([endpoint, params], sort_keys=True)
        can_request = not self.offline and not self.stop_reason and self.calls < self.max_calls
        previous = self._responses.get(identity)
        if previous is not None and (not previous[2] or not can_request):
            return previous
        path = self.path(endpoint, params)
        stale = None
        for candidate in [path, *self._pilot_paths(endpoint, params), *self._legacy_paths(endpoint, params)]:
            try:
                payload = json.loads(candidate.read_text())
                fetched_at = candidate.stat().st_mtime
                if isinstance(payload, dict) and payload.get('_bookpilot_cache') == 1:
                    fetched_at = float(payload['fetched_at'])
                    payload = payload['data']
                if not self._valid_response(payload, endpoint):
                    continue
                age = time.time() - fetched_at
                if not math.isfinite(age) or age < -300:
                    continue
                result = (payload, 'cached', age > self._ttl(payload, endpoint))
                if not result[2]:
                    self.cache_hits += 1
                    self._responses[identity] = result
                    return result
                if payload:
                    stale = result
            except (OSError, ValueError, TypeError, KeyError, OverflowError):
                continue
        if not can_request:
            if stale:
                self.cache_hits += 1
                self._responses[identity] = stale
                return stale
            # Never memoize an offline miss: a later pass may enable requests.
            return None, 'unresolved', False
        if self.calls:
            time.sleep(self.delay)
        self.calls += 1
        try:
            response = self.request(self.endpoint + endpoint, params=params,
                                    headers={'User-Agent': 'BookPilot/1.0 (personal synopsis lookup)'},
                                    timeout=15, allow_redirects=False)
            if response.status_code in (301, 302, 303, 307, 308):
                location = response.headers.get('Location')
                target = urlsplit(urljoin(self.endpoint + endpoint, location)) if isinstance(location, str) else None
                redirected = target.path.removesuffix('.json') if target else None
                if (not target or target.scheme != 'https' or target.netloc != 'openlibrary.org' or
                        target.query or target.fragment or not record_key(redirected) or
                        redirected + '.json' in (*_redirects, endpoint) or len(_redirects) >= 3):
                    self.stop_reason = 'Open Library returned an invalid redirect; live lookups stopped.'
                    return stale or (None, 'unresolved', False)
                result = self._get(redirected + '.json', _redirects=(*_redirects, endpoint))
                if result[0] is not None:
                    if not result[2]:
                        self._save(path, result[0])
                    self._responses[identity] = result
                return result
            if response.status_code == 404:
                data = {}
            elif response.status_code != 200:
                self.stop_reason = f'Open Library returned HTTP {response.status_code}; live lookups stopped.'
                return stale or (None, 'unresolved', False)
            else:
                data = response.json()
                if not self._valid_response(data, endpoint):
                    self.stop_reason = 'Open Library returned unexpected data; live lookups stopped.'
                    return stale or (None, 'unresolved', False)
            self._save(path, data)
            result = (data, 'fresh', False)
            self._responses[identity] = result
            return result
        except (requests.RequestException, ValueError, TypeError, AttributeError, OSError):
            self.stop_reason = 'Open Library lookup failed; live lookups stopped.'
            return stale or (None, 'unresolved', False)

    def _author_names(self, data, author, inherited=None):
        refs = data.get('authors')
        if refs is None or refs == []:
            return inherited or []
        if not isinstance(refs, list):
            return []
        names = []
        for ref in refs[:self.candidate_limit]:
            if not isinstance(ref, dict):
                continue
            ref = ref.get('author', ref)
            key = record_key(ref.get('key'), 'authors') if isinstance(ref, dict) else None
            if not key:
                continue
            person, _, _ = self._get(key + '.json')
            if person and isinstance(person.get('name'), str):
                names.append(person['name'])
                aliases = person.get('alternate_names')
                if isinstance(aliases, list):
                    names.extend(name for name in aliases if isinstance(name, str))
            if author_matches(names, author):
                break
        return names

    def _verified(self, data, title, author, inherited=None):
        if not isinstance(data, dict) or not isinstance(data.get('title'), str) or title_key(data['title']) != title_key(title):
            return []
        names = self._author_names(data, author, inherited)
        return names if author_matches(names, author) else []

    def _result(self, data, names, key, provenance, stale):
        if not names or not key:
            return None
        known_languages = languages(data)
        if known_languages and '/languages/eng' not in known_languages:
            return None
        text = description(data)
        if not text or foreign_description(text):
            return None
        status = 'synopsis' if len(text.split()) >= 50 else 'brief'
        return {'status': status, 'provider': self.provider, 'matched_title': data['title'],
                'matched_authors': names, 'description': text, 'story': excerpt(text),
                'source': self.endpoint + key, 'open_library_key': key,
                'provenance': provenance, 'cache_stale': stale,
                'language_status': 'english' if known_languages else 'unknown',
                'note': 'Only a short description was returned.' if status == 'brief' else ''}

    @staticmethod
    def _work_refs(data):
        refs = data.get('works')
        return [key for row in refs if isinstance(row, dict) and (key := record_key(row.get('key'), 'works'))] if isinstance(refs, list) else []

    def lookup(self, title, author):
        identity = self._identity(title, author)
        memo_key = (*identity, self.offline, self.max_calls)
        if memo_key in self._results:
            return self._results[memo_key]
        if not identity[0] or not identity[1]:
            return {'status': 'unresolved', 'provider': self.provider, 'note': 'A title and author are required.'}
        found = []
        works = {}
        tried_works = set()
        tried_editions = set()
        listed = set()

        def work(key):
            if key in tried_works:
                return
            tried_works.add(key)
            data, provenance, stale = self._get(key + '.json')
            names = self._verified(data, title, author)
            if names:
                canonical = record_key(data.get('key'), 'works') or key
                works[key] = works[canonical] = names
                # The citation is the endpoint actually requested. A canonical
                # key in the payload may differ after an Open Library merge.
                result = self._result(data, names, key, provenance, stale)
                if result:
                    found.append(result)

        def edition(key, data=None, provenance=None, stale=False, parent=None):
            if key in tried_editions:
                return
            tried_editions.add(key)
            if data is None:
                data, provenance, stale = self._get(key + '.json')
            if not data or title_key(data.get('title')) != title_key(title):
                return
            refs = self._work_refs(data)
            # Only a verified relationship can supply missing edition authors.
            inherited = works.get(parent) if parent and (not refs or parent in refs) else None
            if not data.get('authors') and not inherited:
                for related in refs[:2]:
                    work(related)
                    inherited = works.get(related)
                    if inherited:
                        break
            names = self._verified(data, title, author, inherited)
            result = self._result(data, names, key, provenance, stale)
            if result:
                found.append(result)

        def substantial():
            return any(result['status'] == 'synopsis' for result in found)

        def editions():
            for key in list(works):
                if key in listed or substantial():
                    continue
                listed.add(key)
                payload, provenance, stale = self._get(key + '/editions.json', {'limit': self.edition_limit})
                entries = payload.get('entries', []) if payload else []
                matching = [row for row in entries[:100] if isinstance(row, dict)
                            and title_key(row.get('title')) == title_key(title)
                            and '/languages/eng' in languages(row)]
                matching.sort(key=lambda row: len(description(row)), reverse=True)
                for row in matching[:self.candidate_limit]:
                    candidate = record_key(row.get('key'), 'books')
                    if candidate:
                        edition(candidate, row, provenance, stale, parent=key)
                    if substantial():
                        break

        books = self.books.get(identity, [])
        keys = list(dict.fromkeys(key for book in books if (key := record_key(book.get('open_library_key')))))
        for key in keys:
            if key.startswith('/works/'):
                work(key)
            elif key.startswith('/books/'):
                edition(key)
            if substantial():
                break
        if not substantial():
            for key in dict.fromkeys(key for book in books if (key := isbn_key(book.get('isbn')))):
                edition(key)
                if substantial():
                    break
        if not substantial():
            editions()
        if not substantial():
            params = {'title': display_title(title), 'author': author, 'lang': 'en', 'limit': self.candidate_limit,
                      'fields': 'key,title,author_name,editions,editions.key,editions.title,editions.language'}
            payload, _, _ = self._get('/search.json', params)
            for row in (payload.get('docs', []) if payload else [])[:self.candidate_limit]:
                if not isinstance(row, dict) or not isinstance(row.get('author_name'), list):
                    continue
                names = [name for name in row['author_name'] if isinstance(name, str)]
                if not author_matches(names, author):
                    continue
                nested = row.get('editions')
                selected = nested.get('docs', []) if isinstance(nested, dict) and isinstance(nested.get('docs'), list) else []
                matched_title = title_key(row.get('title')) == title_key(title)
                selected = [item for item in selected[:self.candidate_limit] if isinstance(item, dict)
                            and title_key(item.get('title')) == title_key(title)
                            and (item.get('language') is None or
                                 isinstance(item.get('language'), list) and
                                 (not item['language'] or 'eng' in item['language']))]
                key = record_key(row.get('key'), 'works')
                if key and matched_title:
                    work(key)
                for item in selected:
                    if substantial():
                        break
                    candidate = record_key(item.get('key'), 'books')
                    if candidate:
                        edition(candidate, parent=key)
                if substantial():
                    break
                editions()
                if substantial():
                    break
        result = max(found, key=lambda row: len(row['description'].split())) if found else {
            'status': 'unresolved', 'provider': self.provider, 'note': self.stop_reason or
            ('No matching cached synopsis; live lookups disabled.' if self.offline else
             'Fresh lookup limit reached; resume later.' if self.calls >= self.max_calls else
             'No matching English title-and-author description was available.')}
        self._results[memo_key] = result
        return result
