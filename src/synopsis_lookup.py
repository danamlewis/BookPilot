"""Cache-first synopsis fallback across independent, bounded book providers."""
from urllib.parse import urlsplit

from .author_research import author_matches, plain_description, title_key


def matched_identity(result, title, author):
    """A search hit is evidence only after its book identity and source match."""
    if not isinstance(result, dict):
        return False
    try:
        source = urlsplit(result.get('source') or '')
        return bool(title_key(title) and title_key(result.get('matched_title')) == title_key(title) and
                    author_matches(result.get('matched_authors') or [], author) and
                    source.scheme == 'https' and source.hostname and
                    not source.username and not source.password)
    except (ValueError, TypeError, AttributeError):
        return False


def accepted(result, title, author):
    return bool(matched_identity(result, title, author) and
                result.get('status') in ('synopsis', 'brief') and
                plain_description(result.get('description') or result.get('story')))


def quality(result):
    return len(plain_description(result.get('description') or result.get('story')).split())


class SynopsisLookup:
    """Read every cache first; use batch Hardcover then public fallbacks for gaps."""
    provider = 'Open Library / Google Books / Hardcover'

    def __init__(self, google, hardcover, openlibrary, *, offline=False):
        self.providers = [('Hardcover', hardcover), ('Open Library', openlibrary), ('Google Books', google)]
        self.offline = offline
        self.results = {}
        self.series = {}
        self.cache_hits = 0

    @property
    def calls(self):
        return sum(client.calls for _, client in self.providers)

    @property
    def stop_reason(self):
        reasons = [client.stop_reason for _, client in self.providers if client.stop_reason and
                   'not configured' not in client.stop_reason]
        return ' '.join(reasons) or None

    @property
    def diagnostics(self):
        return {name: dict(calls=client.calls, cache_hits=client.cache_hits,
                           stop_reason=client.stop_reason)
                for name, client in self.providers}

    def set_books(self, books):
        for _, client in self.providers:
            if hasattr(client, 'set_books'):
                client.set_books(books)

    def _collect(self, client, name, titles, author):
        if hasattr(client, 'prepare'):
            client.prepare(titles, author)
        for title in titles:
            result = client.lookup(title, author)
            key = title_key(title)
            old = self.results.get(key, {})
            if (name == 'Hardcover' and matched_identity(result, title, author) and
                    result.get('series_name') and not result.get('compilation')):
                self.series[key] = {field: result.get(field) for field in
                                    ('series_name', 'series_position', 'series_source', 'series_description')}
            if accepted(result, title, author):
                if quality(result) > quality(old):
                    self.results[key] = {**result, 'provider': name}
            elif not old:
                self.results[key] = {'status': 'unresolved', 'note': result.get('note') or
                                     'No matching title-and-author synopsis accepted.'}
            if key in self.series:
                self.results[key].update(self.series[key])

    def prepare(self, titles, author):
        titles = list(dict.fromkeys(titles))
        self.results = {}
        self.series = {}
        # Cached descriptions from any provider must prevent unnecessary live calls.
        for name, client in self.providers:
            was_offline = client.offline
            client.offline = True
            try:
                self._collect(client, name, titles, author)
            finally:
                client.offline = was_offline
        if not self.offline:
            for name, client in self.providers:
                missing = [t for t in titles if quality(self.results.get(title_key(t), {})) < 50]
                if missing:
                    self._collect(client, name, missing, author)
        self.cache_hits = sum('cached' in str(r.get('provenance', '')) for r in self.results.values())

    def lookup(self, title, author):
        return self.results.get(title_key(title), {'status': 'unresolved',
                                'note': 'No matching synopsis accepted.'})
