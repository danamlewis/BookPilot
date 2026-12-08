import json
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch
from tests import test_library_arrivals as fixtures
from tests.test_library_arrivals import media, page
from src.library_arrivals import normalize_item
from src.models import ArrivalItem, LibraryActionIntent, Recommendation, get_session, init_db
import web.app as web_app


class LibraryBridgeTests(unittest.TestCase):
    setUp = fixtures.ArrivalsApiTests.setUp
    tearDown = fixtures.ArrivalsApiTests.tearDown
    save_source = fixtures.ArrivalsApiTests.save_source
    add_arrival = fixtures.ArrivalsApiTests.add_arrival

    def prepare(self, row, action='hold'):
        with patch('web.library_bridge.fetch_html', return_value=page([media(isAvailable=action == 'borrow')])):
            return self.client.post('/api/library-actions/prepare', json={'item_id': row, 'action': action}, headers={'Origin': 'http://localhost'})

    def test_extension_setup_and_privacy_are_available(self):
        page = self.client.get('/library-arrivals/extension')
        self.assertEqual(page.status_code, 200)
        self.assertIn('https://addons.mozilla.org/firefox/addon/bookpilot-library-actions/', page.get_data(as_text=True))
        self.assertNotIn('upload-package', page.get_data(as_text=True))
        privacy = self.client.get('/library-arrivals/extension/privacy')
        self.assertEqual(privacy.status_code, 200)
        self.assertIn('Privacy and data use', privacy.get_data(as_text=True))

    def test_record_hold_at_another_library_preserves_confirmation_after_late_failure(self):
        first = self.add_arrival(isAvailable=False)
        self.client.post(f'/api/arrivals/items/{first}/decision', json={'action':'save'})
        token = self.prepare(first).get_json()['token']
        self.assertEqual(self.client.post(f'/api/library-actions/{token}/claim').status_code, 200)
        source = self.save_source(name='Harbor County', url='https://harbor.overdrive.com').get_json()['source']
        engine = init_db(str(web_app.DB_PATH))
        with get_session(engine) as session:
            item = normalize_item(media(isAvailable=False), 'harbor.overdrive.com')
            row = ArrivalItem(source_id=source['id'], media_id=item['media_id'], payload=json.dumps(item))
            session.add(row)
            session.add(Recommendation(title=item['title'], author=item['author'], format='ebook', thumbs_down=True))
            session.commit()
            second = row.id
        engine.dispose()
        endpoint = f'/api/arrivals/items/{second}/on-hold'
        self.assertEqual(self.client.post(endpoint).status_code, 403)
        with patch('web.library_bridge.fetch_html', side_effect=AssertionError('No catalog request')):
            response = self.client.post(endpoint, headers={'Origin':'http://localhost'})
        self.assertEqual(response.status_code, 200)
        activity = response.get_json()['activity']
        self.assertEqual((activity['label'], activity['library']), ('On hold', 'Harbor County'))
        self.assertEqual(self.client.post(endpoint, headers={'Origin':'http://localhost'}).get_json()['activity'], activity)
        late = self.client.post(f'/api/library-actions/{token}/complete', json={'outcome':'failed'})
        self.assertEqual(late.get_json()['outcome'], 'superseded')
        self.assertIn('On hold at Harbor County', self.prepare(first).get_json()['error'])
        listed = self.client.get('/api/arrivals').get_json()['items'][0]['library_activity']
        self.assertEqual(listed, activity)
        saved = self.client.get('/api/books-to-read').get_json()['books']
        self.assertTrue(any(b['library_activity']==activity for books in saved.values() for b in books))

    def test_signed_out_failure_never_saves_or_hides_book(self):
        row = self.add_arrival(isAvailable=False)
        token = self.prepare(row).get_json()['token']
        claimed = self.client.post(f'/api/library-actions/{token}/claim')
        self.assertEqual(claimed.status_code, 200)
        self.assertEqual(claimed.get_json()['url'], 'https://examplelibrary.overdrive.com/media/1')
        pending = self.client.get('/api/arrivals').get_json()['items'][0]['library_activity']
        self.assertEqual(pending['label'], 'Hold requested')
        self.assertEqual(self.client.post(f"/api/arrivals/library-activity/{pending['id']}", json={'action':'reset'}).status_code, 409)
        self.assertEqual(self.client.post(f'/api/library-actions/{token}/claim').status_code, 409)
        self.assertEqual(self.client.post(f'/api/library-actions/{token}/complete', json={'outcome':'failed'}).status_code, 200)
        self.assertEqual(self.client.get('/api/books-to-read').get_json()['total'], 0)
        self.assertIsNone(self.client.get('/api/arrivals').get_json()['items'][0]['library_activity'])
        self.assertEqual(self.prepare(row).status_code, 200)

    def test_explicit_library_rejection_restores_a_misclassified_uncertain_hold(self):
        row = self.add_arrival(isAvailable=False)
        token = self.prepare(row).get_json()['token']
        self.client.post(f'/api/library-actions/{token}/claim')
        endpoint = f'/api/library-actions/{token}/complete'
        self.client.post(endpoint, json={'outcome':'uncertain'})
        # An ordinary late failure cannot erase a genuinely uncertain result.
        result = self.client.post(endpoint, json={'outcome':'failed'})
        self.assertEqual(result.get_json()['outcome'], 'uncertain')
        result = self.client.post(endpoint, json={'outcome':'failed', 'reason':'NotificationEmailRequired',
                                                 'explicit_rejection':True})
        self.assertEqual(result.get_json()['outcome'], 'failed')
        item = self.client.get('/api/arrivals').get_json()['items'][0]
        self.assertIsNone(item['library_activity'])
        self.assertNotIn(item['bucket'], ('saved', 'library'))
        self.assertEqual(self.prepare(row).status_code, 200)

    def test_hold_limit_automatically_saves_for_later(self):
        row = self.add_arrival(isAvailable=False)
        token = self.prepare(row).get_json()['token']
        self.client.post(f'/api/library-actions/{token}/claim')
        endpoint = f'/api/library-actions/{token}/complete'
        result = self.client.post(endpoint, json={'outcome':'failed', 'reason':'PatronExceededHoldLimit'})
        self.assertTrue(result.get_json()['saved_for_later'])
        self.assertTrue(self.client.post(endpoint, json={'outcome':'failed'}).get_json()['saved_for_later'])
        self.assertEqual(self.client.get('/api/books-to-read').get_json()['total'], 1)
        item = self.client.get('/api/arrivals').get_json()['items'][0]
        self.assertEqual(item['bucket'], 'saved')
        self.assertIsNone(item['library_activity'])
        self.assertEqual(self.prepare(row).status_code, 200)

    def test_failed_request_preserves_an_existing_manual_save(self):
        row = self.add_arrival(isAvailable=False)
        self.client.post(f'/api/arrivals/items/{row}/decision', json={'action':'save'})
        token = self.prepare(row).get_json()['token']
        self.client.post(f'/api/library-actions/{token}/claim')
        self.client.post(f'/api/library-actions/{token}/complete', json={'outcome':'failed'})
        self.assertEqual(self.client.get('/api/books-to-read').get_json()['total'], 1)
        item = self.client.get('/api/arrivals').get_json()['items'][0]
        self.assertEqual(item['bucket'], 'saved')
        self.assertIsNone(item['library_activity'])

    def test_confirmed_hold_saved_and_completion_is_idempotent(self):
        row = self.add_arrival(isAvailable=False)
        token = self.prepare(row).get_json()['token']
        self.assertEqual(self.prepare(row).status_code, 409)
        self.client.post(f'/api/library-actions/{token}/claim')
        endpoint = f'/api/library-actions/{token}/complete'
        self.assertTrue(self.client.post(endpoint, json={'outcome':'success'}).get_json()['success'])
        self.assertTrue(self.client.post(endpoint, json={'outcome':'failed'}).get_json()['success'])
        saved = self.client.get('/api/books-to-read').get_json()
        self.assertEqual(saved['total'], 1)
        item = self.client.get('/api/arrivals').get_json()['items'][0]
        self.assertEqual(item['bucket'], 'library')
        self.assertEqual(item['library_activity']['label'], 'On hold')
        self.assertEqual(self.prepare(row).status_code, 409)

    def test_uncertain_transaction_is_tracked_and_cannot_auto_retry(self):
        row = self.add_arrival()
        token = self.prepare(row, 'borrow').get_json()['token']
        self.client.post(f'/api/library-actions/{token}/claim')
        self.client.post(f'/api/library-actions/{token}/complete', json={'outcome':'uncertain'})
        item = self.client.get('/api/arrivals').get_json()['items'][0]
        self.assertEqual(item['library_activity']['label'], 'Borrow requested')
        self.assertEqual(self.client.get('/api/books-to-read').get_json()['total'], 1)
        self.assertEqual(self.prepare(row, 'borrow').status_code, 409)
        activity = item['library_activity']['id']
        self.assertEqual(self.client.post(f'/api/arrivals/library-activity/{activity}', json={'action':'reset'}).status_code, 200)
        self.assertEqual(self.prepare(row, 'borrow').status_code, 200)

    def test_unclaimed_expired_intent_cannot_be_claimed(self):
        row = self.add_arrival(isAvailable=False)
        token = self.prepare(row).get_json()['token']
        engine = init_db(str(web_app.DB_PATH))
        session = get_session(engine)
        session.get(LibraryActionIntent, token).created_at = datetime.utcnow() - timedelta(minutes=11)
        session.commit(); session.close(); engine.dispose()
        self.assertEqual(self.client.post(f'/api/library-actions/{token}/claim').status_code, 409)
        self.assertEqual(self.prepare(row).status_code, 200)

    def test_origin_availability_and_result_validation(self):
        row = self.add_arrival()
        self.assertEqual(self.client.post('/api/library-actions/prepare', json={'item_id':row,'action':'hold'}, headers={'Origin':'https://evil.com'}).status_code, 403)
        with patch('web.library_bridge.fetch_html', return_value=page([media()])):
            self.assertEqual(self.client.post('/api/library-actions/prepare', json={'item_id':row,'action':'hold'}, headers={'Origin':'http://localhost'}).status_code, 409)
        self.assertEqual(self.client.post('/api/library-actions/missing/claim').status_code, 409)
        self.assertEqual(self.client.post('/api/library-actions/missing/complete', json={'outcome':'success'}).status_code, 404)
        self.assertEqual(self.client.post('/api/library-actions/missing/complete', json={'outcome':'bad'}).status_code, 400)
        self.assertEqual(self.client.get('/api/books-to-read').get_json()['total'], 0)
