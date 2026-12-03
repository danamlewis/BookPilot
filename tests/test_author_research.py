import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
import requests
from src.author_research import GoogleSynopsisLookup, build_review, select_volume

AUTHOR='Example M. Writer'
def volume(title='First (Harbor Book #1)', author=AUTHOR, description=None):
    return {'id':'test-id','volumeInfo':{'title':title,'authors':[author],'language':'en',
        'description':description if description is not None else 'A woman runs a coastal hotel with her family. ' * 8}}

class AuthorResearchTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
    def tearDown(self):self.tmp.cleanup()
    def lookup(self,**kwargs):return GoogleSynopsisLookup(self.root/'cache',author=AUTHOR,delay=0,**kwargs)
    def test_match_requires_title_author_and_english_and_combines_same_work_series_evidence(self):
        bad=[volume(author='Other Writer'),volume(title='Different'),{'id':'bad','volumeInfo':[]},volume()]
        bad[-1]['volumeInfo']['language']='fr'
        accepted=volume(title='The First',description='Useful plot ' * 60)
        book,series,position=select_volume([*bad,accepted,volume()], 'First',AUTHOR)
        self.assertEqual(book,accepted);self.assertEqual((series,position),('Harbor',1))
    def test_wrong_author_does_not_supply_a_synopsis(self):
        request=Mock(return_value=Mock(status_code=200,json=lambda:{'items':[volume(author='Someone Else')]}))
        result=self.lookup(request=request).lookup('First',AUTHOR)
        self.assertEqual(result['status'],'unresolved');self.assertNotIn('description',result)
    def test_quota_error_stops_remaining_uncached_calls(self):
        request=Mock(return_value=Mock(status_code=429))
        client=self.lookup(request=request)
        for title in ['First','Second','Third']:
            self.assertEqual(client.lookup(title,AUTHOR)['status'],'unresolved')
        self.assertEqual(request.call_count,1);self.assertEqual(client.calls,1)
        self.assertIn('HTTP 429',client.stop_reason)
    def test_success_is_cached_and_budget_limits_other_titles(self):
        request=Mock(return_value=Mock(status_code=200,json=lambda:{'items':[volume()]}))
        client=self.lookup(request=request,max_calls=1)
        first=client.lookup('First',AUTHOR);again=client.lookup('First',AUTHOR)
        self.assertEqual(first['provenance'],'fresh');self.assertEqual(again['provenance'],'cached')
        self.assertEqual(client.lookup('Second',AUTHOR)['status'],'unresolved')
        self.assertEqual(request.call_count,1)
    def test_offline_review_uses_only_queued_titles_deduplicates_and_does_not_expand_bibliography(self):
        legacy=self.root/'legacy';legacy.mkdir()
        (legacy/'api.json').write_text(json.dumps({'items':[volume(),volume(title='Never Queued (Harbor Book #2)')]}))
        client=self.lookup(legacy_cache=legacy,offline=True)
        queue=[{'catalog_book_id':1,'title':'First (Harbor Book #1)','author':AUTHOR,'format':'ebook','match_score':70},
               {'catalog_book_id':2,'title':'The First','author':AUTHOR,'format':'ebook','match_score':60},
               {'catalog_book_id':3,'title':'Never Queued','author':AUTHOR,'format':'audiobook'},
               {'catalog_book_id':4,'title':'Other','author':'Other Author','format':'ebook'}]
        result=build_review(queue,AUTHOR,client)
        self.assertEqual(len(result['books']),1)
        self.assertEqual(result['books'][0]['catalog_id'],1)
        self.assertEqual(result['books'][0]['aliases'],['The First'])
        self.assertEqual(result['groups'][0]['title'],'Harbor')
        self.assertEqual(result['research']['live_calls'],0)
        self.assertEqual(result['research']['input_entries'],2)
        self.assertEqual(result['research']['unique_works'],1)
    def test_short_description_is_explicit_and_conflicting_series_are_not_invented(self):
        one=volume(description='A widow begins again.');two=volume(title='First (Another Series Book #2)')
        best,series,position=select_volume([one,two],'First',AUTHOR)
        self.assertIsNone(series);self.assertIsNone(position)
        result=GoogleSynopsisLookup.result(one,None,None,'cached','query')
        self.assertEqual(result['status'],'brief');self.assertIn('short',result['note'])
    def test_review_books_follow_series_position_not_queue_score_order(self):
        legacy=self.root/'legacy';legacy.mkdir()
        (legacy/'api.json').write_text(json.dumps({'items':[volume(),volume(title='Second (Harbor Book #2)')]}))
        client=self.lookup(legacy_cache=legacy,offline=True)
        queue=[{'catalog_book_id':2,'title':'Second','author':AUTHOR,'match_score':80},
               {'catalog_book_id':1,'title':'First','author':AUTHOR,'match_score':60}]
        review=build_review(queue,AUTHOR,client)
        self.assertEqual([b['catalog_id'] for b in review['books']],[1,2])
        self.assertEqual(len(review['groups']),1)
    def test_bad_api_shape_and_network_failure_are_reported_without_exposing_credentials(self):
        for request in [Mock(return_value=Mock(status_code=200,json=lambda:{'items':'bad'})),
                        Mock(side_effect=requests.RequestException('https://example?key=SECRET'))]:
            result=self.lookup(request=request).lookup('First',AUTHOR)
            self.assertEqual(result['status'],'unresolved');self.assertNotIn('SECRET',json.dumps(result))

if __name__=='__main__':unittest.main()
