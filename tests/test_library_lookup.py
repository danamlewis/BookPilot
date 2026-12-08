import unittest
from urllib.parse import parse_qs, urlsplit
from tests.test_library_arrivals import ArrivalsTests, ArrivalsApiTests, media, page
from src.library_lookup import lookup_saved_book
from src.models import ArrivalSource, ArrivalItem
from sqlalchemy import select


class LibraryLookupTests(unittest.TestCase):
    setUp = ArrivalsTests.setUp
    tearDown = ArrivalsTests.tearDown

    def test_full_catalog_deduplicates_libraries_and_verifies_matches(self):
        self.session.add(ArrivalSource(name='Example Library other search', url=self.source.url,
            genre='Fiction', format='ebook', english_only=True, weekly=False))
        self.session.commit()
        calls = []
        def fetch(url):
            calls.append(url)
            return page([media(), media('2', author='Wrong Author'), media('3', kind='ebook')])
        result = lookup_saved_book(self.session, 'The New Novel', 'Jane Writer', 'audiobook', fetch)
        self.assertEqual(len(calls), 1)
        self.assertEqual(parse_qs(urlsplit(calls[0]).query), {'query': ['The New Novel Jane Writer'], 'mediaTypes': ['audiobook']})
        self.assertEqual(len(result[0]['matches']), 1)
        self.assertIsNone(self.source.last_checked)
        lookup_saved_book(self.session, 'The New Novel', 'Jane Writer', 'audiobook', fetch)
        self.assertEqual(len(list(self.session.scalars(select(ArrivalItem)))), 1)

    def test_selected_library_only_fetches_its_catalog(self):
        self.session.add(ArrivalSource(name='Other Library', url='https://other.overdrive.com/search?subject=115',
            genre='Fiction', format='ebook', english_only=True, weekly=False))
        self.session.commit()
        calls = []
        def fetch(url):
            calls.append(url)
            return page([])
        result = lookup_saved_book(self.session, 'Harbor Lantern', 'Mira Calder', 'ebook', fetch,
                                   library_host='other.overdrive.com')
        self.assertEqual(len(calls), 1)
        self.assertEqual(urlsplit(calls[0]).hostname, 'other.overdrive.com')
        self.assertEqual(len(result), 1)
        with self.assertRaises(ValueError):
            lookup_saved_book(self.session, 'Harbor Lantern', 'Mira Calder', 'ebook', fetch,
                              library_host='unknown.overdrive.com')
        self.assertEqual(len(calls), 1)

    def test_failed_library_does_not_hide_successful_library(self):
        self.session.add(ArrivalSource(name='Other', url='https://other.overdrive.com/search?subject=115',
            genre='Historical Fiction', format='ebook', english_only=True, weekly=False))
        self.session.commit()
        def fetch(url):
            if 'other.overdrive.com' in url:
                raise ValueError('unavailable')
            return page([media(isAvailable=False, holdsCount=7)])
        result = lookup_saved_book(self.session, 'The New Novel', 'Jane Writer', 'audiobook', fetch)
        self.assertEqual({r['status'] for r in result}, {'matched', 'error'})
        self.assertEqual(next(r for r in result if r['status'] == 'matched')['matches'][0]['holds_count'], 7)


class SavedBookLookupApiTests(unittest.TestCase):
    setUp = ArrivalsApiTests.setUp
    tearDown = ArrivalsApiTests.tearDown
    add_arrival = ArrivalsApiTests.add_arrival
    save_source = ArrivalsApiTests.save_source

    def test_only_saved_books_can_be_looked_up(self):
        from unittest.mock import patch
        row_id = self.add_arrival()
        body = {'title': 'The New Novel', 'author': 'Jane Writer', 'format': 'audiobook'}
        self.assertEqual(self.client.post('/api/books-to-read/library-lookup', json=body).status_code, 404)
        self.client.post(f'/api/arrivals/items/{row_id}/decision', json={'action': 'save'})
        with patch('src.library_lookup.fetch_html', return_value=page([media()])):
            result = self.client.post('/api/books-to-read/library-lookup', json=body)
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.get_json()['libraries'][0]['matches'][0]['item_id'], row_id)

    def test_import_preserves_negative_lookup_and_newer_recheck(self):
        from unittest.mock import patch

        row_id = self.add_arrival(title='The Salt Atlas', author='Mira Fenwick')
        self.client.post(f'/api/arrivals/items/{row_id}/decision', json={'action': 'save'})
        book = {'title': 'The Salt Atlas', 'author': 'Mira Fenwick', 'format': 'audiobook'}
        cached = {'library': 'examplelibrary.overdrive.com', 'rows': [{'book': book, 'result': {'status': 'not_found'}}]}
        headers = {'Origin': 'http://localhost'}
        url = '/api/books-to-read/import-library-results'

        def observation():
            data = self.client.get('/api/books-to-read').get_json()
            return data['books']['Mira Fenwick'][0]['library_availability']['examplelibrary.overdrive.com']

        with patch('src.library_lookup.fetch_html') as fetch:
            response = self.client.post(url, json=cached, headers=headers)
            self.assertEqual(response.get_json()['imported'], 1)
            fetch.assert_not_called()
        self.assertEqual(observation()['status'], 'not_found')
        self.assertIsNone(observation()['checked_at'])

        with patch('src.library_lookup.fetch_html', return_value=page([
            media(title='The Salt Atlas', author='Mira Fenwick', isAvailable=False, isHoldable=True, holdsCount=3)
        ])):
            response = self.client.post('/api/books-to-read/library-lookup',
                                        json={**book, 'library_host': 'examplelibrary.overdrive.com'})
            self.assertEqual(response.status_code, 200)
        current = observation()
        self.assertEqual((current['status'], current['holds_count']), ('hold', 3))
        self.assertIsNotNone(current['checked_at'])
        self.client.post(url, json=cached, headers=headers)
        self.assertEqual(observation(), current)

    def test_saved_arrival_displays_every_library_with_its_own_status(self):
        import json
        from src.library_arrivals import normalize_item
        from src.models import init_db, get_session
        from web import app as web_app

        name = {'title': 'The Salt Atlas', 'author': 'Mira Fenwick'}
        first = self.add_arrival(**name)
        source = self.save_source(name='Westbridge Library', url='https://westbridge.overdrive.com').get_json()['source']
        engine = init_db(str(web_app.DB_PATH))
        with get_session(engine) as session:
            match = normalize_item(media('2', **name, isAvailable=False, isHoldable=True, holdsCount=7),
                                   'westbridge.overdrive.com')
            session.add(ArrivalItem(source_id=source['id'], media_id='2', payload=json.dumps(match)))
            session.commit()
        engine.dispose()

        self.client.post(f'/api/arrivals/items/{first}/decision', json={'action': 'save'})
        response = self.client.get('/api/books-to-read').get_json()
        availability = response['books']['Mira Fenwick'][0]['library_availability']
        self.assertEqual(availability['examplelibrary.overdrive.com']['status'], 'borrow')
        self.assertEqual((availability['westbridge.overdrive.com']['status'],
                          availability['westbridge.overdrive.com']['holds_count']), ('hold', 7))
