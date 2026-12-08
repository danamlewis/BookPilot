import json
from pathlib import Path
import tempfile
import unittest
from src.arrival_audit import record_listing, record_display


class ArrivalAuditTests(unittest.TestCase):
    def test_changed_listings_keep_before_and_after_membership(self):
        with tempfile.TemporaryDirectory() as tmp:
            database = Path(tmp) / 'test.db'
            items = [dict(id=1,title='Ember Orchard Lane',author='Mira Calder',bucket='review')]
            first = record_listing(database, items)
            self.assertEqual(record_listing(database, items), first)
            items[0]['bucket'] = 'library'
            second = record_listing(database, items)
            records = [json.loads(line) for line in (Path(tmp)/'arrival-debug/test-listings.jsonl').read_text().splitlines()]
            self.assertNotEqual(first, second)
            self.assertEqual([r['items'][0]['bucket'] for r in records], ['review','library'])

    def test_browser_display_logs_filters_and_visible_ids_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            database = Path(tmp)/'test.db'
            record_display(database, {'view':'shortlist','visible_ids':[1,2],'matching_ids':[1,2,3],
                                      'unexpected_private_field':'must not be logged'})
            record = json.loads((Path(tmp)/'arrival-debug/test-display.jsonl').read_text())
            self.assertEqual(record['visible_ids'], [1,2])
            self.assertNotIn('unexpected_private_field', record)
            for invalid in ({}, {'visible_ids':['1'],'matching_ids':[]}, None):
                with self.assertRaises(ValueError):
                    record_display(database, invalid)
