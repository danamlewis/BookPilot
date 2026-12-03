import unittest
from unittest.mock import Mock
from src.author_research import CombinedSynopsisLookup

class CombinedResearchTests(unittest.TestCase):
    def client(self,google_result,hardcover_result):
        google=Mock();google.lookup.return_value=google_result
        hardcover=Mock(offline=False,calls=2,stop_reason=None);hardcover.lookup.return_value=hardcover_result
        combined=CombinedSynopsisLookup(google,hardcover);combined.prepare(['First'],'Example Author')
        return combined,google,hardcover
    def test_google_cached_plot_gets_verified_hardcover_series_and_source_stays_google(self):
        client,google,hardcover=self.client(
            {'status':'synopsis','story':'Google plot','description':'Google plot','source':'https://books.google.com/first','provenance':'cached'},
            {'status':'brief','description':'Short','hardcover_book_id':3,'series_name':'Harbor','series_position':1})
        result=client.lookup('First','Example Author')
        self.assertEqual(result['provider'],'Google Books');self.assertEqual(result['series_name'],'Harbor')
        self.assertEqual(result['source'],'https://books.google.com/first');self.assertEqual(client.cache_hits,1)
        hardcover.prepare.assert_called_once_with(['First'],'Example Author')
    def test_hardcover_fills_missing_google_description_and_tracks_live_calls(self):
        client,_,_=self.client({'status':'unresolved'},{'status':'synopsis','description':'A plot','provenance':'fresh','hardcover_book_id':5})
        self.assertEqual(client.lookup('First','Example Author')['provider'],'Hardcover')
        self.assertEqual(client.calls,2);self.assertEqual(client.cache_hits,0)

if __name__=='__main__':unittest.main()
