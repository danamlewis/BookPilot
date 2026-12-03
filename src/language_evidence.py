"""Edition-specific language evidence, with a read-only cached audit path."""
from .api.openlibrary import OpenLibraryClient
from .personal_language_review import normalize_language_title


def language_codes(record):
    values = record.get('languages') or []
    return {str(v.get('key', '') if isinstance(v, dict) else v).rsplit('/', 1)[-1].lower()
            for v in values} - {''}


def matching_language_codes(title, isbn=None, work=None, editions=()):
    # Never infer a title's language from an unrelated edition of the work.
    codes = set()
    key = normalize_language_title(title)
    for edition in editions:
        isbns = (edition.get('isbn_13') or []) + (edition.get('isbn_10') or [])
        if (isbn and isbn in isbns) or (key and normalize_language_title(edition.get('title', '')) == key):
            codes.update(language_codes(edition))
    if not codes and work and normalize_language_title(work.get('title', '')) == key:
        codes.update(language_codes(work))
    return codes


class CachedLanguageEvidence:
    """No network requests, writes, expiry cleanup, or assumptions about absent data."""
    def __init__(self):
        self.client = OpenLibraryClient(cache_ttl_seconds=None, cleanup_stale_cache=False)

    def codes(self, title, isbn=None, work_key=None):
        if not work_key:
            return set()
        work = self.client._get_cached(f'{work_key}.json_') or {}
        editions = self.client._get_cached(f"{work_key}/editions.json_{{'limit': 100}}") or {}
        return matching_language_codes(title, isbn, work, editions.get('entries', []))
