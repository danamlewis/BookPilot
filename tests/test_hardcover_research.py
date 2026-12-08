import json
import os
import time
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
from src.author_research import build_review
from src.hardcover_research import HardcoverSynopsisLookup, select_book

AUTHOR='Example Writer'
def book(title='First',**changes):
    return {'id':1,'title':title,'slug':'first','canonical_id':None,'compilation':False,
            'description':'A woman returns to her hometown and discovers a family secret. '*8,
            'users_count':10,'english_editions':[{'id':1}],
            'contributions':[{'author':{'name':AUTHOR}}],
            'book_series':[{'position':1.0,'featured':True,'compilation':False,
                'series':{'id':3,'name':'Harbor','slug':'harbor','description':'Three sisters rebuild their family home.'}}],**changes}

class HardcoverResearchTests(unittest.TestCase):
    def setUp(self):self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
    def tearDown(self):self.tmp.cleanup()
    def client(self,**kwargs):return HardcoverSynopsisLookup(self.root,token='PRIVATE_TOKEN',delay=0,**kwargs)
    def test_match_requires_author_english_title_and_canonical_record(self):
        bad=[book(contributions=[{'author':{'name':'Other Writer'}}]),book(english_editions=[],known_language_editions=[{'language_id':2}]),
             book(title='Wrong'),book(canonical_id=4)]
        self.assertIsNone(select_book(bad,'First',AUTHOR))
        self.assertEqual(select_book([*bad,book()],'The First',AUTHOR)['id'],1)
    def test_small_batches_only_queue_titles_and_cache_resume(self):
        request=Mock(return_value=Mock(status_code=200,json=lambda:{'data':{'books':[book()]}}))
        client=self.client(request=request,max_calls=1)
        client.prepare(['First','Second','Third','Fourth','Fifth','Sixth'],AUTHOR)
        self.assertEqual(request.call_count,1)
        variables=request.call_args.kwargs['json']['variables']
        self.assertNotIn('Sixth',json.dumps(variables));self.assertNotIn('PRIVATE_TOKEN',json.dumps(variables))
        self.assertEqual(client.lookup('First',AUTHOR)['provenance'],'fresh')
        resumed=self.client(offline=True,request=request);resumed.prepare(['First'],AUTHOR)
        self.assertEqual(resumed.lookup('First',AUTHOR)['provenance'],'cached')
        self.assertEqual(request.call_count,1)
    def test_quota_auth_and_graphql_failures_stop_without_retries(self):
        for status,payload in [(429,{}),(401,{}),(200,{'errors':[{'message':'PRIVATE_TOKEN'}]})]:
            request=Mock(return_value=Mock(status_code=status,json=lambda:payload))
            client=self.client(request=request);client.prepare([str(n) for n in range(8)],AUTHOR)
            self.assertEqual(request.call_count,1);self.assertIsNotNone(client.stop_reason)
            self.assertNotIn('PRIVATE_TOKEN',client.stop_reason)
    def test_group_uses_provider_series_synopsis_and_preserves_source(self):
        request=Mock(return_value=Mock(status_code=200,json=lambda:{'data':{'books':[book()]}}))
        client=self.client(request=request)
        review=build_review([{'catalog_book_id':2,'title':'First','author':AUTHOR,'match_score':80}],AUTHOR,client)
        self.assertEqual(review['groups'][0]['story'],'Three sisters rebuild their family home.')
        self.assertEqual(review['books'][0]['position'],1)
        self.assertIn('Hardcover',review['review_note']);self.assertNotIn('Google',json.dumps(review))
    def test_collections_and_conflicting_series_do_not_get_invented_membership(self):
        for raw in [book(compilation=True),book(book_series=[
            {'position':1,'series':{'id':3,'name':'One'}},{'position':2,'series':{'id':4,'name':'Two'}}])]:
            client=self.client();client.results['first']=([raw],'fresh')
            self.assertIsNone(client.lookup('First',AUTHOR)['series_name'])
    def test_unknown_language_metadata_is_not_misread_as_non_english(self):
        raw=book(english_editions=[])
        self.assertIsNotNone(select_book([raw],'First',AUTHOR))
        self.assertIsNone(select_book([book(contributions=None)],'First',AUTHOR))
    def test_confirmed_duplicate_series_labeled_edition_merges(self):
        request=Mock(return_value=Mock(status_code=200,json=lambda:{'data':{'books':[book()]}}))
        queue=[{'catalog_book_id':i,'title':t,'author':AUTHOR,'match_score':70}
               for i,t in [(1,'First (Harbor)'),(2,'First')]]
        review=build_review(queue,AUTHOR,self.client(request=request))
        self.assertEqual(len(review['books']),1)
        self.assertEqual(review['books'][0]['aliases'],['First'])
        self.assertEqual(review['research']['books'][1]['merged_into_catalog_id'],1)
    def test_unmatched_result_is_honest_and_contains_no_credentials(self):
        client=self.client(offline=True);client.prepare(['Missing'],AUTHOR)
        result=client.lookup('Missing',AUTHOR)
        self.assertEqual(result['status'],'unresolved');self.assertNotIn('PRIVATE_TOKEN',json.dumps(result))

    def test_expired_negative_cache_is_retried_after_offline_replay(self):
        request=Mock(return_value=Mock(status_code=200,json=lambda:{'data':{'books':[book()]}}))
        client=self.client(request=request,offline=True,negative_ttl=60)
        path=client.path('First',AUTHOR);path.write_text('[]')
        os.utime(path,(time.time()-120,time.time()-120))
        client.prepare(['First'],AUTHOR)
        self.assertEqual(client.lookup('First',AUTHOR)['status'],'unresolved')
        self.assertEqual(request.call_count,0)
        client.offline=False
        client.prepare(['First'],AUTHOR)
        self.assertEqual(client.lookup('First',AUTHOR)['status'],'synopsis')
        self.assertEqual(request.call_count,1)

    def test_malformed_cached_titles_do_not_block_valid_results(self):
        client=self.client(offline=True)
        client.path('First',AUTHOR).write_text(json.dumps([book(title=None),book(title=13),book()]))
        client.prepare(['First'],AUTHOR)
        self.assertEqual(client.lookup('First',AUTHOR)['status'],'synopsis')

if __name__=='__main__':unittest.main()
