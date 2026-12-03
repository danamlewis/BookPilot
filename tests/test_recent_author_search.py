import unittest
from datetime import datetime,timedelta
from unittest.mock import patch
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.api.openlibrary import OpenLibraryClient,OpenLibraryAPIError
from src.catalog import fetch_author_catalog,fetch_all_author_catalogs
from src.models import Base,Author,Book,AuthorCatalogBook


class RecentAuthorSearchTests(unittest.TestCase):
    def doc(self,n,year=2026):
        result={'key':f'/works/OL{n}W','title':f'Novel {n}','author_key':['OL123A']}
        if year is not None:result['first_publish_year']=year
        return result
    def test_paginates_recent_and_undated_and_deduplicates(self):
        client=OpenLibraryClient(cache_enabled=False)
        replies=[{'numFound':3,'docs':[self.doc(1),self.doc(2)]},
                 {'numFound':3,'docs':[self.doc(3)]},
                 {'numFound':2,'docs':[self.doc(3,None),self.doc(4,None)]}]
        with patch.object(client,'_request',side_effect=replies) as request:
            works=client.get_recent_author_works('/authors/OL123A',2025,page_size=2)
        self.assertEqual(len(works),4)
        self.assertIn('NOT first_publish_year',request.call_args_list[2].args[1]['q'])
        self.assertEqual(request.call_args_list[1].args[1]['offset'],2)
        self.assertTrue(all(call.kwargs['fresh'] for call in request.call_args_list))
        self.assertNotIn('language:',request.call_args_list[0].args[1]['q'])
    def test_empty_complete_search_is_valid(self):
        client=OpenLibraryClient(cache_enabled=False)
        with patch.object(client,'_request',return_value={'num_found':0,'docs':[]}):
            self.assertEqual(client.get_recent_author_works('OL123A',2025),[])
    def test_incomplete_and_wrong_author_results_raise_instead_of_losing_books(self):
        for reply in ({},{'numFound':2,'docs':[]},{'numFound':1,'docs':[{'key':'/works/OL1W','author_key':['OL999A']}]},
                      {'numFound':1,'numFoundExact':False,'docs':[self.doc(1)]}):
            with self.subTest(reply=reply):
                client=OpenLibraryClient(cache_enabled=False)
                with patch.object(client,'_request',return_value=reply),self.assertRaises(OpenLibraryAPIError):
                    client.get_recent_author_works('OL123A',2025)
    def test_repeating_page_fails_closed(self):
        client=OpenLibraryClient(cache_enabled=False)
        with patch.object(client,'_request',return_value={'numFound':3,'docs':[self.doc(1)]}),self.assertRaises(OpenLibraryAPIError):
            client.get_recent_author_works('OL123A',2025)
    def test_overlapping_pages_cannot_silently_omit_a_work(self):
        client=OpenLibraryClient(cache_enabled=False)
        replies=[{'numFound':4,'docs':[self.doc(1),self.doc(2)]},
                 {'numFound':4,'docs':[self.doc(2),self.doc(3)]}]
        with patch.object(client,'_request',side_effect=replies),self.assertRaises(OpenLibraryAPIError):
            client.get_recent_author_works('OL123A',2025,page_size=2)

    def test_author_id_is_required_instead_of_ambiguous_name(self):
        with self.assertRaises(ValueError):OpenLibraryClient(cache_enabled=False).get_recent_author_works('Jane Writer',2025)


class ExperimentalDiscoveryPipelineTests(unittest.TestCase):
    def setUp(self):
        self.engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(self.engine);self.s=Session(self.engine)
        self.a=Author(name='Writer',normalized_name='Writer',open_library_id='/authors/OL123A',last_catalog_check=datetime.utcnow()-timedelta(days=8))
        self.s.add(self.a);self.s.flush();self.s.add(Book(title='Read Novel',author='Writer',format='ebook'))
        self.s.add(AuthorCatalogBook(title='Known Novel',author_id=self.a.id,open_library_key='/works/OL1W'));self.s.commit()
    def tearDown(self):self.s.close();self.engine.dispose()
    def client(self):
        client=OpenLibraryClient(cache_enabled=False)
        def request(endpoint,params=None,fresh=False):
            if endpoint=='/search.json':
                return {'numFound':1,'docs':[{'key':'/works/OL2W','title':'Undated Novel','author_key':['OL123A']}]} if 'NOT ' in params['q'] else {'numFound':0,'docs':[]}
            if endpoint.endswith('/works.json'):return {'size':1,'entries':[{'key':'/works/OL2W','title':'Undated Novel'}]}
            if endpoint.endswith('/editions.json'):return {'entries':[]}
            return {'title':'Undated Novel','languages':['/languages/eng']}
        return client,request
    def test_experimental_search_preserves_undated_book_discovery(self):
        client,request=self.client()
        with patch.object(client,'_request',side_effect=request):
            result=fetch_author_catalog(self.a,self.s,only_recent=True,recent_years=1,ol_client=client,discovery_mode='search')
        self.assertEqual(result['books_added'],1);self.assertEqual(result['discovery_used'],'search')
    def test_bad_search_falls_back_to_complete_listing(self):
        client,request=self.client()
        def broken(endpoint,params=None,fresh=False):return {} if endpoint=='/search.json' else request(endpoint,params,fresh)
        with patch.object(client,'_request',side_effect=broken):
            result=fetch_author_catalog(self.a,self.s,only_recent=True,ol_client=client,discovery_mode='search')
        self.assertEqual(result['books_added'],1);self.assertEqual(result['discovery_used'],'full_fallback')
        self.assertTrue(result['discovery_error'])
    def test_full_refresh_uses_full_but_first_recent_catalog_uses_search(self):
        client,request=self.client()
        with patch.object(client,'get_recent_author_works') as search,patch.object(client,'_request',side_effect=request):
            fetch_author_catalog(self.a,self.s,only_recent=True,force_refresh=True,ol_client=client,discovery_mode='search')
            search.assert_not_called()
        self.s.query(AuthorCatalogBook).delete();self.a.last_catalog_check=None;self.s.commit()
        with patch.object(client,'get_recent_author_works',wraps=client.get_recent_author_works) as search,patch.object(client,'_request',side_effect=request):
            result=fetch_author_catalog(self.a,self.s,only_recent=True,ol_client=client,discovery_mode='search')
            search.assert_called_once()
            self.assertEqual(result['discovery_used'],'search')
            self.assertEqual(result['books_added'],1)

    def test_fast_batch_checks_recent_authors_and_does_not_clean_unchanged_catalog(self):
        self.a.last_catalog_check=datetime.utcnow();self.s.commit()
        with patch('src.catalog.auto_split_author_group',return_value=False),patch('src.catalog.fetch_author_catalog',return_value={'books_added':0,'books_updated':0,'discovery_used':'search'}) as fetch,patch('src.catalog.cleanup_non_english_books') as cleanup:
            result=fetch_all_author_catalogs(self.s,only_recent=True,discovery_mode='search',ignore_recent_check=True,auto_cleanup=True)
        self.assertEqual(fetch.call_count,1)
        self.assertEqual(fetch.call_args.kwargs['discovery_mode'],'search')
        self.assertTrue(fetch.call_args.kwargs['ignore_recent_check'])
        self.assertEqual(result['search_authors'],1)
        cleanup.assert_not_called()


class DiscoveryBenchmarkSummaryTests(unittest.TestCase):
    def test_summary_keeps_first_check_and_warmed_decisions_separate(self):
        from scripts.benchmark_catalog_discovery import summarize_report
        def metrics(requests,seconds):return dict(http_requests=requests,seconds=seconds,books_added=0)
        r={'authors':[{'full':{'first':metrics(100,100),'warm':metrics(1,1)},
                       'search':{'first':metrics(2,2),'warm':metrics(2,2)},'missed_new_titles':[]}]}
        result=summarize_report(r)
        self.assertEqual(result['first']['http_requests_reduction_percent'],98)
        self.assertEqual(result['warm']['http_requests_reduction_percent'],-100)
