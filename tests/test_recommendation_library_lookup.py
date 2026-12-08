import json
import unittest
from unittest.mock import patch

from sqlalchemy import select
from tests import test_library_arrivals as fixtures
from src.library_arrivals import ranked_arrivals
from src.models import ArrivalItem, Recommendation, init_db, get_session


class RecommendationLibraryLookupTests(unittest.TestCase):
    setUp = fixtures.ArrivalsApiTests.setUp
    tearDown = fixtures.ArrivalsApiTests.tearDown
    save_source = fixtures.ArrivalsApiTests.save_source

    def test_unsaved_ebook_lookup_does_not_save_or_create_arrival_recommendation(self):
        self.save_source()
        body = {'title': 'The New Novel', 'author': 'Jane Writer', 'format': 'ebook'}
        with patch('src.library_lookup.fetch_html', return_value=fixtures.page([
                fixtures.media(kind='ebook', isAvailable=False, holdsCount=3),
                fixtures.media('2', kind='audiobook'),
                fixtures.media('3', kind='ebook', author='Other Author')])):
            response = self.client.post('/api/recommendations/library-lookup', json=body)
        self.assertEqual(response.status_code, 200)
        matches = response.get_json()['libraries'][0]['matches']
        self.assertEqual(len(matches), 1)
        self.assertEqual(matches[0]['holds_count'], 3)
        engine = init_db(str(fixtures.web_app.DB_PATH))
        session = get_session(engine)
        try:
            row = session.get(ArrivalItem, matches[0]['item_id'])
            self.assertTrue(json.loads(row.payload)['lookup_only'])
            self.assertEqual(list(session.scalars(select(Recommendation))), [])
            self.assertFalse(ranked_arrivals(session))
        finally:
            session.close()
            engine.dispose()
        self.assertEqual(self.client.post('/api/books-to-read/library-lookup', json=body).status_code, 404)

    def test_invalid_requests_and_no_configured_libraries(self):
        body = {'title': 'Novel', 'author': 'Writer', 'format': 'ebook'}
        self.assertEqual(self.client.post('/api/recommendations/library-lookup', json=body).get_json(), {'libraries': []})
        for invalid in ({}, ['invalid'], {**body, 'format': 'audiobook'}, {**body, 'title': ' '},
                        {**body, 'author': 42}, {**body, 'title': 'x' * 501}):
            self.assertEqual(self.client.post('/api/recommendations/library-lookup', json=invalid).status_code, 400)

    def test_existing_arrival_remains_in_discovery_after_lookup(self):
        row_id = fixtures.ArrivalsApiTests.add_arrival(self, kind='ebook')
        with patch('src.library_lookup.fetch_html', return_value=fixtures.page([fixtures.media(kind='ebook')])):
            response = self.client.post('/api/recommendations/library-lookup', json={
                'title': 'The New Novel', 'author': 'Jane Writer', 'format': 'ebook'})
        self.assertEqual(response.get_json()['libraries'][0]['matches'][0]['item_id'], row_id)
        engine = init_db(str(fixtures.web_app.DB_PATH))
        session = get_session(engine)
        try:
            self.assertNotIn('lookup_only', json.loads(session.get(ArrivalItem, row_id).payload))
        finally:
            session.close()
            engine.dispose()

    def test_lookup_matches_support_inline_hold_and_failed_action_stays_unsaved(self):
        self.save_source()
        record = fixtures.media(kind='ebook', isAvailable=False)
        with patch('src.library_lookup.fetch_html', return_value=fixtures.page([record])):
            response = self.client.post('/api/recommendations/library-lookup', json={
                'title': 'The New Novel', 'author': 'Jane Writer', 'format': 'ebook'})
        item_id = response.get_json()['libraries'][0]['matches'][0]['item_id']
        for outcome in ('failed', 'success'):
            with patch('web.library_bridge.fetch_html', return_value=fixtures.page([record])):
                prepared = self.client.post('/api/library-actions/prepare',
                    json={'item_id': item_id, 'action': 'hold'}, headers={'Origin': 'http://localhost'})
            self.assertEqual(prepared.status_code, 200)
            token = prepared.get_json()['token']
            self.assertEqual(self.client.post(f'/api/library-actions/{token}/claim').status_code, 200)
            self.assertEqual(self.client.post(f'/api/library-actions/{token}/complete',
                json={'outcome': outcome}).status_code, 200)
            saved = self.client.get('/api/books-to-read').get_json()
            self.assertEqual(saved['total'], int(outcome == 'success'))
            if outcome == 'failed':
                engine = init_db(str(fixtures.web_app.DB_PATH))
                session = get_session(engine)
                try:
                    self.assertTrue(json.loads(session.get(ArrivalItem, item_id).payload)['lookup_only'])
                finally:
                    session.close()
                    engine.dispose()

    def test_missing_book_check_survives_reload_without_saving_book(self):
        self.save_source()
        body={'title':'Missing Novel','author':'Jane Writer','format':'ebook'}
        with patch('src.library_lookup.fetch_html',return_value=fixtures.page([])):
            result=self.client.post('/api/recommendations/library-lookup',json=body).get_json()
        self.assertEqual(result['library_lookup']['status'],'not_found')
        self.assertTrue(result['library_lookup']['current_libraries'])
        self.assertTrue(result['library_lookup']['checked_at'])
        with patch('web.app.recommend_new_books',return_value=[{'title':body['title'],'author':body['author']} ]):
            loaded=self.client.get('/api/recommendations/ebook').get_json()
        self.assertEqual(loaded['recommendations'][0]['library_lookup'],result['library_lookup'])
        engine=init_db(str(fixtures.web_app.DB_PATH))
        session=get_session(engine)
        try:
            self.assertEqual(list(session.scalars(select(Recommendation))),[])
        finally:
            session.close();engine.dispose()

    def test_errors_are_incomplete_and_successful_recheck_replaces_negative_tag(self):
        self.save_source()
        body={'title':'The New Novel','author':'Jane Writer','format':'ebook'}
        with patch('src.library_lookup.fetch_html',side_effect=RuntimeError('offline')):
            result=self.client.post('/api/recommendations/library-lookup',json=body).get_json()
        self.assertEqual(result['library_lookup']['status'],'incomplete')
        with patch('src.library_lookup.fetch_html',return_value=fixtures.page([])):
            self.assertEqual(self.client.post('/api/recommendations/library-lookup',json=body).get_json()['library_lookup']['status'],'not_found')
        with patch('src.library_lookup.fetch_html',return_value=fixtures.page([fixtures.media(kind='ebook')])):
            self.assertEqual(self.client.post('/api/recommendations/library-lookup',json=body).get_json()['library_lookup']['status'],'found')

    def test_changed_library_set_and_paginated_search_do_not_claim_absence(self):
        self.save_source()
        body={'title':'Missing Novel','author':'Jane Writer','format':'ebook'}
        with patch('src.library_lookup.fetch_html',return_value=fixtures.page([fixtures.media()],last_page=2)):
            self.assertEqual(self.client.post('/api/recommendations/library-lookup',json=body).get_json()['library_lookup']['status'],'incomplete')
        with patch('src.library_lookup.fetch_html',return_value=fixtures.page([])):
            self.client.post('/api/recommendations/library-lookup',json=body)
        self.client.post('/api/arrivals/sources',json={'name':'Other','url':'https://secondlibrary.overdrive.com','genre':'Fiction','format':'ebook'})
        with patch('web.app.recommend_new_books',return_value=[{'title':body['title'],'author':body['author']}]):
            loaded=self.client.get('/api/recommendations/ebook').get_json()
        self.assertFalse(loaded['recommendations'][0]['library_lookup']['current_libraries'])

    def test_series_books_share_ebook_lookup_date_and_normalized_identity(self):
        self.save_source()
        body={'title':'Missing Novel','author':'Jane Writer','format':'ebook'}
        with patch('src.library_lookup.fetch_html',return_value=fixtures.page([])):
            check=self.client.post('/api/recommendations/library-lookup',json=body).get_json()['library_lookup']
        payload={'in_progress':[{'author':'JANE WRITER','unread_books':[{'title':'Missing Novel'}]}]}
        with patch('web.app.analyze_all_series',return_value=payload):
            result=self.client.get('/api/series').get_json()
        self.assertEqual(result['in_progress'][0]['unread_books'][0]['library_lookup'],check)
        from src.library_lookup import attach_library_checks
        engine=init_db(str(fixtures.web_app.DB_PATH));session=get_session(engine)
        try:
            official={'authors':[{'author':'Jane Writer','series':[{'books':[{'book':'Different display name','local_title':'Missing Novel'},{'book':'Unrelated'}]}]}]}
            attach_library_checks(session,official)
            books=official['authors'][0]['series'][0]['books']
            self.assertEqual(books[0]['library_lookup'],check)
            self.assertNotIn('library_lookup',books[1])
        finally:
            session.close();engine.dispose()
