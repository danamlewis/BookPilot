import json
from pathlib import Path
import unittest
from tests import test_library_arrivals as fixtures
import web.app as web_app


class ArrivalReplayAPITests(unittest.TestCase):
    setUp = fixtures.ArrivalsApiTests.setUp
    tearDown = fixtures.ArrivalsApiTests.tearDown
    save_source = fixtures.ArrivalsApiTests.save_source
    add_arrival = fixtures.ArrivalsApiTests.add_arrival

    def test_review_metadata_and_listing_history_survive_a_pass(self):
        row = self.add_arrival()
        before = self.client.get('/api/arrivals').get_json()
        self.assertIn('first_seen', before['items'][0]['libraries'][0])
        self.assertIsNone(before['items'][0]['review_decision'])
        self.client.post(f'/api/arrivals/items/{row}/decision', json={'action':'pass'})
        after = self.client.get('/api/arrivals').get_json()
        self.assertEqual(after['items'][0]['review_decision'], 'pass')
        self.assertTrue(after['items'][0]['reviewed_at'])
        self.assertNotEqual(before['listing_revision'], after['listing_revision'])
        history = Path(web_app.DB_PATH).parent/'arrival-debug'/f'{Path(web_app.DB_PATH).stem}-listings.jsonl'
        records = [json.loads(line) for line in history.read_text().splitlines()]
        self.assertEqual(records[-1]['items'][0]['review_decision'], 'pass')
        self.assertGreaterEqual(len(records), 2)
        result = self.client.post('/api/arrivals/display-event', json={
            'view':'today','listing_revision':after['listing_revision'],'visible_ids':[row],'matching_ids':[row]})
        self.assertEqual(result.status_code, 200)
        self.assertEqual(self.client.post('/api/arrivals/display-event', json={'visible_ids':'bad'}).status_code, 400)
