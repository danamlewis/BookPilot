"""Google Books fallback, identity, caching, and request-budget regressions."""
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import requests

from src.author_research import GoogleSynopsisLookup, author_matches, plain_description, select_volume

AUTHOR = 'Mira M. Vale'
TITLE = 'The Lantern Harbor'
ISBN = '9781234567897'
PLOT = ('A mapmaker returns to her island home and discovers letters hidden inside the old lighthouse. '
        'She joins a local carpenter to trace their origin while rebuilding her relationship with her family. '
        'When the harbor faces closure, the letters reveal a promise that could save the town and change their future.')


def volume(description=PLOT, *, title=TITLE, author=AUTHOR, volume_id='lantern-volume', isbn=ISBN):
    return {'id': volume_id, 'volumeInfo': {'title': title, 'authors': [author], 'language': 'en',
            'description': description, 'industryIdentifiers': [{'type': 'ISBN_13', 'identifier': isbn}]}}


def response(data, status=200):
    return Mock(status_code=status, json=Mock(return_value=data))


class GoogleSynopsisRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def client(self, **kwargs):
        return GoogleSynopsisLookup(self.root, author=AUTHOR, delay=0, **kwargs)

    def test_detail_request_recovers_description_missing_from_search(self):
        request = Mock(side_effect=[response({'items': [volume('')]}), response(volume())])
        client = self.client(request=request)
        found = client.lookup(TITLE, AUTHOR)
        self.assertEqual(found['status'], 'synopsis')
        self.assertEqual(found['description'], PLOT)
        self.assertEqual(client.calls, 2)
        self.assertTrue(request.call_args_list[1].args[0].endswith('/lantern-volume'))
        self.assertEqual(request.call_args_list[1].kwargs['params']['projection'], 'full')
        self.assertEqual(client.lookup(TITLE, AUTHOR)['provenance'], 'cached')
        self.assertEqual(client.calls, 2)

    def test_phrase_fallback_recovers_exact_work_without_relaxing_identity(self):
        request = Mock(side_effect=[response({'items': [volume(author='Rina Vale')]}),
                                    response({'items': [volume()]})])
        found = self.client(request=request).lookup(TITLE, AUTHOR)
        self.assertEqual(found['description'], PLOT)
        self.assertEqual(request.call_count, 2)
        self.assertEqual(request.call_args.kwargs['params']['q'], f'"{TITLE}" "{AUTHOR}"')

    def test_direct_known_volume_avoids_search_and_rejects_wrong_identity(self):
        request = Mock(return_value=response(volume()))
        client = self.client(request=request)
        client.set_books([{'title': TITLE, 'author': AUTHOR, 'google_books_id': 'lantern-volume'}])
        self.assertEqual(client.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(client.calls, 1)
        self.assertNotIn('q', request.call_args.kwargs['params'])

        other = self.client(request=Mock(return_value=response(volume(author='Rina Vale'))), max_calls=1)
        other.set_books([{'title': TITLE, 'author': AUTHOR, 'google_books_id': 'different-volume'}])
        # Remove the earlier success so this specifically exercises the mismatching detail.
        for path in self.root.glob('*.json'): path.unlink()
        self.assertEqual(other.lookup(TITLE, AUTHOR)['status'], 'unresolved')

    def test_isbn_normalization_recovers_book_and_requires_returned_identifier(self):
        request = Mock(return_value=response({'items': [volume()]}))
        client = self.client(request=request)
        client.set_books([{'title': TITLE, 'author': AUTHOR, 'isbn': '1-234567-89-X'}])
        self.assertEqual(client.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(request.call_args.kwargs['params']['q'], 'isbn:' + ISBN)
        self.assertEqual(client.calls, 1)

    def test_wrong_isbn_cannot_supply_synopsis_even_when_title_and_author_match(self):
        request = Mock(return_value=response({'items': [volume(isbn='9781234567880')]}))
        client = self.client(request=request, max_calls=1)
        found = client.lookup(TITLE, AUTHOR, isbn=ISBN)
        self.assertEqual(found['status'], 'unresolved')

    def test_expired_offline_misses_do_not_block_live_pass_on_same_client(self):
        for description in ('', 'A mapmaker returns home.'):
            with self.subTest(description=description):
                for path in self.root.glob('*.json'): path.unlink()
                request = Mock(return_value=response({'items': [volume()]}))
                client = self.client(request=request, offline=True, negative_ttl=10)
                query = f'intitle:"{TITLE}" inauthor:"{AUTHOR}"'
                path = client._path(query)
                path.write_text(json.dumps({'items': [volume(description)]}))
                os.utime(path, (time.time() - 100, time.time() - 100))
                self.assertNotEqual(client.lookup(TITLE, AUTHOR)['status'], 'synopsis')
                self.assertEqual(client.calls, 0)
                client.offline = False
                found = client.lookup(TITLE, AUTHOR)
                self.assertEqual(found['status'], 'synopsis')
                self.assertEqual(found['provenance'], 'fresh')
                self.assertEqual(client.calls, 1)

    def test_recent_negative_searches_are_reused_across_clients(self):
        request = Mock(return_value=response({'totalItems': 0}))
        client = self.client(request=request)
        self.assertEqual(client.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        first_calls = client.calls
        self.assertGreater(first_calls, 0)
        client.lookup(TITLE, AUTHOR)
        self.assertEqual(client.calls, first_calls)
        replay = self.client(request=Mock(side_effect=AssertionError('Negative cache should prevent repeat requests')))
        self.assertEqual(replay.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.assertEqual(replay.calls, 0)

    def test_offline_no_cache_can_retry_live_without_new_instance(self):
        request = Mock(return_value=response({'items': [volume()]}))
        client = self.client(request=request, offline=True)
        self.assertEqual(client.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        client.offline = False
        self.assertEqual(client.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(client.calls, 1)

    def test_quota_failure_stops_details_and_other_titles_without_caching_error(self):
        request = Mock(side_effect=[response({'items': [volume('')]}), response({}, status=429)])
        client = self.client(request=request)
        self.assertEqual(client.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        client.lookup('Another Harbor', AUTHOR)
        self.assertEqual(client.calls, 2)
        self.assertIn('HTTP 429', client.stop_reason)
        self.assertFalse(client._path('volume:lantern-volume').exists())

    def test_per_title_and_global_budget_count_detail_requests(self):
        request = Mock(return_value=response({'items': [volume('')]}))
        client = self.client(request=request, max_calls=3, max_calls_per_title=2)
        client.lookup(TITLE, AUTHOR)
        self.assertEqual(client.calls, 2)
        client.lookup('Another Harbor', AUTHOR)
        self.assertEqual(client.calls, 3)

    def test_network_failure_is_not_persisted_or_repeated_in_same_run(self):
        request = Mock(side_effect=requests.RequestException('https://example.test/?key=PRIVATE'))
        client = self.client(request=request, api_key='PRIVATE')
        first = client.lookup(TITLE, AUTHOR)
        client.lookup(TITLE, AUTHOR)
        self.assertEqual(client.calls, 1)
        self.assertNotIn('PRIVATE', json.dumps(first))
        self.assertEqual(list(self.root.glob('*.json')), [])
        retry = self.client(request=Mock(return_value=response({'items': [volume()]})))
        self.assertEqual(retry.lookup(TITLE, AUTHOR)['status'], 'synopsis')

    def test_success_survives_cache_write_failure(self):
        client = self.client(request=Mock(return_value=response({'items': [volume()]})))
        with patch.object(Path, 'write_text', side_effect=OSError('Read only')):
            found = client.lookup(TITLE, AUTHOR)
        self.assertEqual(found['status'], 'synopsis')
        self.assertEqual(found['provenance'], 'fresh')

    def test_malformed_fields_and_html_remain_safe(self):
        bad = volume(); bad['volumeInfo']['title'] = []
        good = volume(); good['volumeInfo']['subtitle'] = ['Unexpected']
        self.assertEqual(select_volume([bad, good], TITLE, AUTHOR)[0], good)
        self.assertEqual(plain_description('<p>A mapmaker.</p><p>New home &amp; hope.</p><script>hidden()</script>'),
                         'A mapmaker. New home & hope.')
        self.assertEqual(plain_description({'unexpected': 'not a description'}), '')
        self.assertTrue(author_matches(['Mira Vale'], AUTHOR))
        self.assertTrue(author_matches(['Mira Melora Vale'], AUTHOR))
        self.assertFalse(author_matches(['Rina M. Vale'], AUTHOR))
        self.assertFalse(author_matches('Mira M. Vale', AUTHOR))
        self.assertFalse(author_matches([''], ''))


if __name__ == '__main__':
    unittest.main()
