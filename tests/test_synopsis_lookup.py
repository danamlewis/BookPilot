import unittest

from src.synopsis_lookup import SynopsisLookup


AUTHOR = 'Mira Vale'


def synopsis(title='Harbor', words=60, **kwargs):
    return dict(status='synopsis' if words >= 50 else 'brief', matched_title=title,
                matched_authors=[AUTHOR], description='coastal ' * words,
                source='https://example.org/book', **kwargs)


class Provider:
    def __init__(self, cached=None, live=None, stop_reason=None):
        self.cached = cached or {}
        self.live = live or {}
        self.offline = False
        self.calls = 0
        self.cache_hits = 0
        self.stop_reason = stop_reason
        self.live_titles = []

    def prepare(self, titles, author):
        pass

    def lookup(self, title, author):
        if title in self.cached:
            self.cache_hits += 1
            return {**self.cached[title], 'provenance': 'cached'}
        if not self.offline and not self.stop_reason:
            self.calls += 1
            self.live_titles.append(title)
            return self.live.get(title, {'status': 'unresolved'})
        return {'status': 'unresolved'}


class SynopsisLookupTests(unittest.TestCase):
    def test_any_provider_cache_prevents_live_requests(self):
        google = Provider(cached={'Harbor': synopsis()})
        hardcover, library = Provider(), Provider()
        client = SynopsisLookup(google, hardcover, library)
        client.prepare(['Harbor'], AUTHOR)
        self.assertEqual(client.calls, 0)
        self.assertEqual(client.lookup('Harbor', AUTHOR)['provider'], 'Google Books')

    def test_provider_failure_does_not_disable_other_sources(self):
        hardcover = Provider(stop_reason='Hardcover returned HTTP 429.')
        library = Provider(live={'Harbor': synopsis()})
        google = Provider()
        client = SynopsisLookup(google, hardcover, library)
        client.prepare(['Harbor'], AUTHOR)
        self.assertEqual(client.lookup('Harbor', AUTHOR)['provider'], 'Open Library')
        self.assertEqual(google.calls, 0)
        self.assertIn('429', client.stop_reason)

    def test_no_token_still_allows_public_lookup_and_is_not_failure(self):
        client = SynopsisLookup(Provider(), Provider(stop_reason='Hardcover token is not configured; live lookups skipped.'),
                                Provider(live={'Harbor': synopsis()}))
        client.prepare(['Harbor'], AUTHOR)
        self.assertIsNone(client.stop_reason)
        self.assertEqual(client.lookup('Harbor', AUTHOR)['status'], 'synopsis')

    def test_better_fallback_replaces_brief_but_rejects_wrong_identity(self):
        google = Provider(live={'Harbor': synopsis()})
        hardcover = Provider(cached={'Harbor': synopsis(words=5)})
        library = Provider(cached={'Harbor': synopsis('Wrong book', words=100)})
        client = SynopsisLookup(google, hardcover, library)
        client.prepare(['Harbor'], AUTHOR)
        self.assertEqual(client.lookup('Harbor', AUTHOR)['provider'], 'Google Books')
        self.assertEqual(client.lookup('Harbor', AUTHOR)['matched_title'], 'Harbor')

    def test_offline_never_spends_a_request(self):
        client = SynopsisLookup(Provider(), Provider(), Provider(), offline=True)
        client.prepare(['Harbor'], AUTHOR)
        self.assertEqual(client.calls, 0)
        self.assertEqual(client.lookup('Harbor', AUTHOR)['status'], 'unresolved')

    def test_only_missing_titles_are_sent_to_fallback(self):
        hardcover = Provider(cached={'Harbor': synopsis()})
        library = Provider(live={'Valley': synopsis('Valley')})
        google = Provider()
        client = SynopsisLookup(google, hardcover, library)
        client.prepare(['Harbor', 'Valley'], AUTHOR)
        self.assertEqual(hardcover.live_titles, ['Valley'])
        self.assertEqual(library.live_titles, ['Valley'])
        self.assertEqual(google.calls, 0)

    def test_hardcover_series_survives_a_better_plot_from_another_provider(self):
        for words in (0, 5):
            metadata=synopsis(words=words,series_name='Harbor Cycle',series_position=2)
            if not words:metadata['status']='unresolved'
            client=SynopsisLookup(Provider(),Provider(cached={'Harbor':metadata}),
                                  Provider(cached={'Harbor':synopsis()}))
            client.prepare(['Harbor'],AUTHOR)
            result=client.lookup('Harbor',AUTHOR)
            self.assertEqual(result['provider'],'Open Library')
            self.assertEqual(result['series_name'],'Harbor Cycle')
            self.assertEqual(result['series_position'],2)


if __name__ == '__main__':
    unittest.main()
