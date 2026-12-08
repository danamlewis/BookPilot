import json
import os
from hashlib import sha256
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock

import requests

from src.api.openlibrary import sanitize_filename
from src.openlibrary_research import OpenLibrarySynopsisLookup


AUTHOR = 'Maren Quill'
TITLE = 'The Lantern House'
STORY = ('A young woman returns to her seaside hometown after her grandmother disappears. '
         'She discovers a map hidden inside the old lighthouse and asks her childhood friend '
         'to help uncover the family secret. As they follow the clues through forgotten streets, '
         'she must decide whether to trust the people she once loved or leave her home behind forever.')


def response(data=None, status=200):
    return Mock(status_code=status, json=Mock(return_value=data))


def work(**changes):
    return {'key': '/works/OL11W', 'title': TITLE, 'authors': [{'author': {'key': '/authors/OL21A'}}],
            'description': {'value': '<p>' + STORY + '</p>'}, **changes}


class OpenLibraryLookupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.cache = Path(self.temp.name) / 'synopses'
        self.legacy = Path(self.temp.name) / 'legacy'
        self.request = Mock(side_effect=AssertionError('Unexpected network request'))

    def lookup(self, **options):
        lookup = OpenLibrarySynopsisLookup(self.cache, legacy_cache=self.legacy,
                                          request=self.request, delay=0, **options)
        lookup.set_books([{'title': TITLE, 'author': AUTHOR, 'open_library_key': '/works/OL11W'}])
        return lookup

    def cache_record(self, lookup, endpoint, data, *, legacy=False, params=None, age=0):
        path = (self.legacy / (sanitize_filename(f"{endpoint}_{params or ''}") + '.json')
                if legacy else lookup.path(endpoint, params))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data))
        os.utime(path, (time.time() - age, time.time() - age))
        return path

    def cache_author(self, lookup, **options):
        return self.cache_record(lookup, '/authors/OL21A.json', {'name': AUTHOR}, **options)

    def test_work_and_verified_author_are_enough_for_a_synopsis(self):
        self.request.side_effect = [response(work()), response({'name': AUTHOR})]
        lookup = self.lookup()
        result = lookup.lookup(TITLE, AUTHOR)
        self.assertEqual(result['status'], 'synopsis')
        self.assertEqual(result['description'], STORY)
        self.assertEqual(result['source'], 'https://openlibrary.org/works/OL11W')
        self.assertEqual(result['matched_authors'], [AUTHOR])
        self.assertEqual(lookup.calls, 2)
        self.assertEqual(result['provenance'], 'fresh')
        lookup.lookup(TITLE, AUTHOR)
        self.assertEqual(lookup.calls, 2)

    def test_missing_work_description_falls_back_to_linked_isbn_edition(self):
        self.request.side_effect = [response(work(description=None)), response({'name': AUTHOR}), response({
            'title': TITLE, 'key': '/books/OL31M', 'works': [{'key': '/works/OL11W'}],
            'description': STORY, 'languages': [{'key': '/languages/eng'}]})]
        lookup = self.lookup()
        lookup.set_books([{'title': TITLE, 'author': AUTHOR, 'open_library_key': '/works/OL11W',
                           'isbn': '978-1234567890'}])
        result = lookup.lookup(TITLE, AUTHOR)
        self.assertEqual(result['source'], 'https://openlibrary.org/isbn/9781234567890')
        self.assertEqual(result['status'], 'synopsis')
        self.assertEqual(lookup.calls, 3)
        self.assertTrue(self.request.call_args_list[-1].args[0].endswith('/isbn/9781234567890.json'))

    def test_english_work_editions_recover_description_and_inherit_verified_author(self):
        lookup = self.lookup()
        self.cache_record(lookup, '/works/OL11W.json', work(description=None))
        self.cache_author(lookup)
        self.request.side_effect = [response({'entries': [None,
            {'key': '/books/OL30M', 'title': TITLE, 'languages': [{'key': '/languages/dut'}], 'description': STORY},
            {'key': '/books/OL31M', 'title': TITLE, 'languages': [{'key': '/languages/eng'}], 'description': STORY},
            {'key': '/books/OL32M', 'title': 'An Unrelated Book', 'languages': [{'key': '/languages/eng'}], 'description': STORY}
        ]})]
        result = lookup.lookup(TITLE, AUTHOR)
        self.assertEqual(result['source'], 'https://openlibrary.org/books/OL31M')
        self.assertEqual(result['matched_authors'], [AUTHOR])
        self.assertEqual(lookup.calls, 1)
        self.assertEqual(self.request.call_args.kwargs['params'], {'limit': 20})

    def test_title_and_author_search_discovers_work_without_catalog_id(self):
        self.request.side_effect = [response({'docs': [
            {'key': '/works/OL99W', 'title': TITLE, 'author_name': ['Ivo Vale']},
            {'key': 'OL11W', 'title': TITLE, 'author_name': [AUTHOR]},
        ]}), response(work()), response({'name': AUTHOR})]
        lookup = self.lookup()
        lookup.set_books([])
        result = lookup.lookup(TITLE, AUTHOR)
        self.assertEqual(result['status'], 'synopsis')
        self.assertEqual(lookup.calls, 3)
        params = self.request.call_args_list[0].kwargs['params']
        self.assertEqual(params['title'], TITLE)
        self.assertEqual(params['author'], AUTHOR)
        self.assertEqual(params['limit'], 5)

    def test_selected_english_edition_can_match_a_differently_titled_work(self):
        self.request.side_effect = [response({'docs': [{
            'key': '/works/OL11W', 'title': 'La maison du phare', 'author_name': [AUTHOR],
            'editions': {'docs': [{'key': '/books/OL31M', 'title': TITLE, 'language': ['eng']}]}
        }]}), response({'key': '/books/OL31M', 'title': TITLE, 'authors': [{'key': '/authors/OL21A'}],
                       'languages': [{'key': '/languages/eng'}], 'description': STORY}), response({'name': AUTHOR})]
        lookup = self.lookup()
        lookup.set_books([])
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['source'], 'https://openlibrary.org/books/OL31M')
        self.assertEqual(lookup.calls, 3)

    def test_cache_only_reads_old_legacy_records_without_deleting_or_refetching(self):
        lookup = self.lookup(offline=True, max_calls=0)
        old = 100 * 24 * 60 * 60
        path = self.cache_record(lookup, '/works/OL11W.json', work(), legacy=True, age=old)
        author_path = self.cache_author(lookup, legacy=True, age=old)
        before = {p: p.read_bytes() for p in [path, author_path]}
        result = lookup.lookup(TITLE, AUTHOR)
        self.assertEqual(result['status'], 'synopsis')
        self.assertEqual(result['provenance'], 'cached')
        self.assertTrue(result['cache_stale'])
        self.assertEqual(lookup.calls, 0)
        self.assertEqual(lookup.cache_hits, 2)
        self.assertEqual({p: p.read_bytes() for p in before}, before)
        self.request.assert_not_called()

    def test_zero_budget_still_reads_cached_editions_from_legacy_catalog_limit(self):
        lookup = self.lookup(max_calls=0)
        self.cache_record(lookup, '/works/OL11W.json', work(description=None), legacy=True)
        self.cache_author(lookup, legacy=True)
        self.cache_record(lookup, '/works/OL11W/editions.json', {'entries': [
            {'key': '/books/OL31M', 'title': TITLE, 'description': STORY, 'languages': [{'key': '/languages/eng'}]}
        ]}, legacy=True, params={'limit': 100})
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['source'], 'https://openlibrary.org/books/OL31M')
        self.assertEqual(lookup.calls, 0)

    def test_pilot_raw_cache_is_read_without_overwriting_its_format(self):
        lookup = self.lookup(offline=True)
        path = self.cache / (sha256(b'/works/OL11W').hexdigest() + '.json')
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(work()))
        before = path.read_bytes()
        self.cache_author(lookup)
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(path.read_bytes(), before)
        self.assertNotEqual(path, lookup.path('/works/OL11W.json'))

    def test_offline_miss_does_not_prevent_live_second_pass(self):
        lookup = self.lookup(offline=True)
        lookup.prepare([TITLE], AUTHOR)
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.request.side_effect = [response(work()), response({'name': AUTHOR})]
        lookup.offline = False
        lookup.prepare([TITLE], AUTHOR)
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(lookup.calls, 2)

    def test_404_is_negative_cached_but_refreshed_after_one_day(self):
        self.request.side_effect = [response(status=404)]
        lookup = self.lookup()
        lookup.set_books([])
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.assertEqual(lookup.calls, 1)
        second = self.lookup()
        second.set_books([])
        self.assertEqual(second.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.assertEqual(second.calls, 0)
        path = next(self.cache.glob('*.json'))
        payload = json.loads(path.read_text())
        payload['fetched_at'] -= 2 * 24 * 60 * 60
        path.write_text(json.dumps(payload))
        self.request.side_effect = [response({'docs': []})]
        third = self.lookup()
        third.set_books([])
        self.assertEqual(third.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.assertEqual(third.calls, 1)

    def test_stale_missing_description_refreshes_in_live_pass(self):
        lookup = self.lookup()
        self.cache_record(lookup, '/works/OL11W.json', work(description=None), age=2 * 24 * 60 * 60)
        self.cache_author(lookup)
        self.request.side_effect = [response(work())]
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(lookup.calls, 1)

    def test_nonempty_edition_list_without_english_description_expires_as_a_miss(self):
        lookup = self.lookup()
        old = 2 * 24 * 60 * 60
        self.cache_record(lookup, '/works/OL11W.json', work(description=None), age=old)
        self.cache_author(lookup)
        self.cache_record(lookup, '/works/OL11W/editions.json', {'entries': [
            {'key': '/books/OL31M', 'title': TITLE, 'languages': [{'key': '/languages/eng'}]},
            {'key': '/books/OL32M', 'title': TITLE, 'languages': [{'key': '/languages/dut'}], 'description': STORY}
        ]}, params={'limit': 20}, age=old)
        self.request.side_effect = [response(work(description=None)), response({'entries': [
            {'key': '/books/OL31M', 'title': TITLE, 'description': STORY, 'languages': [{'key': '/languages/eng'}]}
        ]})]
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(lookup.calls, 2)
        self.assertTrue(self.request.call_args.args[0].endswith('/works/OL11W/editions.json'))

    def test_nonempty_discovery_results_have_short_ttl_independent_of_identity(self):
        lookup = self.lookup()
        lookup.set_books([])
        self.request.side_effect = [response({'docs': [{'title': 'Unrelated Story', 'author_name': ['Ivo Vale']}]})]
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        path = next(self.cache.glob('*.json'))
        payload = json.loads(path.read_text())
        payload['fetched_at'] -= 2 * 24 * 60 * 60
        path.write_text(json.dumps(payload))
        second = self.lookup()
        second.set_books([])
        self.cache_author(second)
        self.request.side_effect = [response({'docs': [{'key': '/works/OL11W', 'title': TITLE, 'author_name': [AUTHOR]}]}),
                                    response(work())]
        self.assertEqual(second.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(second.calls, 2)

    def test_request_budget_includes_author_verification_and_preserves_cached_later_books(self):
        lookup = self.lookup(max_calls=1)
        self.request.side_effect = [response(work())]
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.assertEqual(lookup.calls, 1)
        self.cache_author(lookup)
        lookup.prepare([TITLE], AUTHOR)
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(lookup.calls, 1)

    def test_rate_limit_stops_live_calls_but_still_uses_cached_edition_fallback(self):
        lookup = self.lookup()
        lookup.set_books([{'title': TITLE, 'author': AUTHOR, 'open_library_key': '/works/OL11W', 'isbn': '123456789X'}])
        self.cache_record(lookup, '/isbn/123456789X.json', {
            'key': '/books/OL31M', 'title': TITLE, 'authors': [{'key': '/authors/OL21A'}], 'description': STORY})
        self.cache_author(lookup)
        self.request.side_effect = [response(status=429)]
        result = lookup.lookup(TITLE, AUTHOR)
        self.assertEqual(result['status'], 'synopsis')
        self.assertIn('429', lookup.stop_reason)
        self.assertEqual(lookup.calls, 1)

    def test_isbn_redirects_count_toward_the_same_total_request_budget(self):
        lookup = self.lookup(max_calls=1)
        lookup.set_books([{'title': TITLE, 'author': AUTHOR, 'isbn': '123456789X'}])
        redirect = response(status=302)
        redirect.headers = {'Location': '/books/OL31M.json'}
        self.request.side_effect = [redirect]
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.assertEqual(lookup.calls, 1)
        self.assertFalse(self.request.call_args.kwargs['allow_redirects'])

    def test_isbn_redirect_uses_cached_target_even_when_budget_is_spent(self):
        lookup = self.lookup(max_calls=1)
        lookup.set_books([{'title': TITLE, 'author': AUTHOR, 'isbn': '123456789X'}])
        self.cache_record(lookup, '/books/OL31M.json', {'key': '/books/OL31M', 'title': TITLE,
            'authors': [{'key': '/authors/OL21A'}], 'description': STORY})
        self.cache_author(lookup)
        redirect = response(status=302)
        redirect.headers = {'Location': '/books/OL31M.json'}
        self.request.side_effect = [redirect]
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'synopsis')
        self.assertEqual(lookup.calls, 1)

    def test_external_redirect_is_not_followed(self):
        lookup = self.lookup()
        redirect = response(status=302)
        redirect.headers = {'Location': 'https://elsewhere.invalid/books/OL31M.json'}
        self.request.side_effect = [redirect]
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.assertEqual(lookup.calls, 1)
        self.assertIn('redirect', lookup.stop_reason)

    def test_wrong_title_author_language_and_unverified_author_names_are_rejected(self):
        for record in [work(title='A Different Story'), work(authors=[{'key': '/authors/OL22A'}]),
                       work(languages=[{'key': '/languages/spa'}]), work(authors=[{'name': AUTHOR}]),
                       work(description={'value': 'Een jonge Amishvrouw zoekt haar moeder die het gezin heeft verlaten.'}),
                       work(authors='not a reference list'), work(description={'value': 17})]:
            with self.subTest(record=record):
                lookup = self.lookup(offline=True)
                self.cache_record(lookup, '/works/OL11W.json', record)
                self.cache_author(lookup)
                self.cache_record(lookup, '/authors/OL22A.json', {'name': 'Ivo Vale'})
                self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')

    def test_unrelated_isbn_cannot_inherit_author_from_catalog_work(self):
        lookup = self.lookup(offline=True)
        lookup.set_books([{'title': TITLE, 'author': AUTHOR, 'open_library_key': '/works/OL11W', 'isbn': '123456789X'}])
        self.cache_record(lookup, '/works/OL11W.json', work(description=None))
        self.cache_author(lookup)
        self.cache_record(lookup, '/isbn/123456789X.json', {'key': '/books/OL31M', 'title': TITLE, 'description': STORY,
                                                         'works': [{'key': '/works/OL99W'}]})
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')

    def test_arbitrary_source_urls_are_not_used_or_requested(self):
        lookup = self.lookup(offline=True)
        self.cache_record(lookup, '/works/OL11W.json', work(key='https://elsewhere.invalid/track'))
        self.cache_author(lookup)
        result = lookup.lookup(TITLE, AUTHOR)
        self.assertEqual(result['source'], 'https://openlibrary.org/works/OL11W')
        lookup.set_books([{'title': TITLE, 'author': AUTHOR, 'open_library_key': 'https://elsewhere.invalid/book'}])
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.request.assert_not_called()

    def test_response_cannot_change_citation_to_unrequested_record(self):
        lookup = self.lookup(offline=True)
        self.cache_record(lookup, '/works/OL11W.json', work(key='/works/OL99W'))
        self.cache_author(lookup)
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['source'], 'https://openlibrary.org/works/OL11W')

    def test_malformed_search_rows_are_ignored_and_network_errors_stop_provider(self):
        lookup = self.lookup()
        lookup.set_books([])
        self.request.side_effect = [response({'docs': [None, 13, {'author_name': [None]},
            {'title': TITLE, 'author_name': [AUTHOR], 'editions': {'docs': [{'title': TITLE, 'language': 13}]}}]})]
        self.assertEqual(lookup.lookup(TITLE, AUTHOR)['status'], 'unresolved')
        self.assertEqual(lookup.calls, 1)
        for failure in [response([]), response({'docs': 'broken'}), requests.Timeout('timeout')]:
            with self.subTest(failure=failure):
                other = OpenLibrarySynopsisLookup(Path(self.temp.name) / str(id(failure)), request=Mock(side_effect=[failure]), delay=0)
                self.assertEqual(other.lookup(TITLE, AUTHOR)['status'], 'unresolved')
                self.assertIsNotNone(other.stop_reason)
                self.assertEqual(other.calls, 1)


if __name__ == '__main__':
    unittest.main()
