import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Base, Author, AuthorCatalogBook, Book, Recommendation
from src.integrated_research import research_author, store_path, attach_saved_research, cached_queue_research
import web.app as web_app

class Lookup:
    calls=0;stop_reason=None
    def __init__(self, results):self.results=results;self.titles=[]
    def prepare(self,titles,author):self.titles=list(titles)
    def lookup(self,title,author):return self.results.get(title,{'status':'unresolved','note':'No matching record.'})

class IntegratedResearchTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
        self.engine=create_engine('sqlite:///'+str(self.root/'test.db'));Base.metadata.create_all(self.engine)
        self.s=Session(self.engine);a=Author(name='Writer',normalized_name='Writer');self.s.add(a);self.s.flush()
        self.s.add(Book(title='Enjoyed',author='Writer',format='ebook'))
        self.rows=[AuthorCatalogBook(author_id=a.id,title=t) for t in ('First','Second','Collection')]
        self.s.add_all(self.rows);self.s.flush()
        self.s.add(Recommendation(title='Saved',author='Writer',format='ebook',thumbs_up=True));self.s.commit()
        self.queue=[dict(catalog_book_id=r.id,title=r.title,author='Writer',format='ebook',match_score=45) for r in self.rows]
    def tearDown(self):self.s.close();self.engine.dispose();self.tmp.cleanup()
    def result(self,title='First',author='Writer'):
        return dict(status='synopsis',matched_title=title,matched_authors=[author],description='A family rebuilds a village after war. '*10,
            source='https://hardcover.app/books/first',provider='Hardcover',series_name='Harbor',series_position=1)
    def factory(self,results):
        self.lookups=[]
        def factory(*args):
            item=Lookup(results);self.lookups.append(item);return item
        return factory
    def test_persists_across_refresh_without_researching_accepted_titles_or_changing_decisions(self):
        factory=self.factory({'First':self.result()})
        before=[(r.title,r.thumbs_up,r.thumbs_down,r.already_read) for r in self.s.query(Recommendation)]
        first=research_author(self.s,self.queue,'Writer',self.root,factory=factory)
        self.assertTrue(store_path(self.root,'Writer').exists())
        again=research_author(self.s,self.queue,'Writer',self.root,factory=factory)
        self.assertNotIn('First',self.lookups[-1].titles)
        self.assertEqual(first['books'],again['books']);self.assertEqual(again['live_calls'],0)
        self.assertEqual(again['context']['completed'],['Enjoyed']);self.assertEqual(again['context']['saved'],['Saved'])
        self.assertEqual(before,[(r.title,r.thumbs_up,r.thumbs_down,r.already_read) for r in self.s.query(Recommendation)])
        self.assertIsNone(self.s.get(AuthorCatalogBook,self.rows[0].id).series_name)
    def test_queue_restores_disk_cache_without_provider_calls_or_writes(self):
        research_author(self.s,self.queue,'Writer',self.root,factory=self.factory({'First':self.result()}))
        path=store_path(self.root,'Writer');before=path.read_bytes()
        with patch('src.integrated_research.lookup_factory',side_effect=AssertionError('No provider lookup')):
            data=cached_queue_research(self.s,self.queue[:1],self.root)
        self.assertEqual(data['Writer']['books'][0]['title'],'First')
        self.assertTrue(data['Writer']['books'][0]['story'])
        self.assertEqual(len(data['Writer']['books']),1)
        self.assertEqual(path.read_bytes(),before)
        self.assertEqual(cached_queue_research(self.s,[{**self.queue[0],'title':'Changed'}],self.root),{})
        self.assertEqual(cached_queue_research(self.s,[],self.root),{})

    def test_research_follows_saved_book_after_it_leaves_queue(self):
        factory=self.factory({'First':self.result()})
        research_author(self.s,self.queue,'Writer',self.root,factory=factory)
        research_author(self.s,self.queue[1:],'Writer',self.root,factory=factory)
        saved={'Writer':[{'title':'First'}]}
        attach_saved_research(self.s,saved,self.root)
        self.assertTrue(saved['Writer'][0]['research']['story'])
    def test_author_scoped_queue_matches_full_queue_for_same_author(self):
        from src.recommend import recommend_new_books
        from unittest.mock import patch
        with patch('src.deduplication.language_detection.is_english_title',return_value=True):
            full=[r for group in recommend_new_books(self.s).values() for r in group]
            scoped=[r for group in recommend_new_books(self.s,author='Writer').values() for r in group]
            empty=recommend_new_books(self.s,author='Other')
        self.assertEqual(full,scoped);self.assertEqual(empty,{})
    def test_wrong_title_author_and_unsafe_source_never_accepted(self):
        for result in [self.result('Other'),self.result(author='Other'),{**self.result(),'source':'javascript:alert(1)'}]:
            research_author(self.s,self.queue,'Writer',self.root,factory=self.factory({'First':result}))
            current=json.loads(store_path(self.root,'Writer').read_text())['books'][0]
            self.assertFalse(current['story']);self.assertEqual(current['status'],'unresolved')
    def test_scope_excludes_unknown_author_changed_identity_and_unqueued_titles(self):
        with self.assertRaises(ValueError):research_author(self.s,self.queue,'Other',self.root,factory=self.factory({}))
        changed=[{**self.queue[0],'title':'Renamed'}]
        data=research_author(self.s,changed,'Writer',self.root,factory=self.factory({}))
        self.assertEqual(data['books'],[]);self.assertEqual(data['identity_errors'],[self.rows[0].id])
    def test_fresh_failure_keeps_previous_success_and_records_stop(self):
        factory=self.factory({'First':self.result()});research_author(self.s,self.queue,'Writer',self.root,factory=factory)
        def failure(root,author,live,token):
            item=Lookup({});item.calls=1 if live else 0;item.stop_reason='Hardcover returned HTTP 429; live lookups stopped.' if live else None;return item
        data=research_author(self.s,self.queue,'Writer',self.root,live=True,factory=failure)
        self.assertTrue(data['books'][0]['story']);self.assertEqual(data['live_calls'],1);self.assertIn('429',data['stop_reason'])
    def test_old_review_with_changed_title_is_not_imported_and_collection_not_inferred_as_series(self):
        p=self.root/'author-review/reviews';p.mkdir(parents=True)
        (p/'writer.json').write_text(json.dumps(dict(author='Writer',books=[dict(catalog_id=self.rows[0].id,title='Wrong',story='Wrong plot',source='https://example.org')],groups=[])))
        data=research_author(self.s,self.queue,'Writer',self.root,factory=self.factory({'Collection':{**self.result('Collection'),'compilation':True}}))
        self.assertFalse(data['books'][0]['story']);self.assertTrue(data['books'][2]['collection']);self.assertIsNone(data['books'][2]['group'])
    def test_http_routes_use_current_queue_and_bound_live_lookup(self):
        response=web_app.app.response_class(json.dumps({'recommendations':self.queue}),mimetype='application/json')
        with patch('web.app._request_database',return_value=self.s),patch('web.app.api_recommendations_ebook',return_value=response),patch('web.app.PROJECT_ROOT',self.root),patch('src.integrated_research.lookup_factory') as unused:
            # Patch service factory default explicitly: HTTP scope is checked before provider activity.
            client=web_app.app.test_client()
            self.assertEqual(client.get('/api/ebook-research?author=Other').status_code,404)
            self.assertEqual(client.post('/api/ebook-research?author=Writer',json={'max_calls':100}).status_code,400)
            self.assertEqual(client.get('/api/ebook-research').status_code,400)
    def test_audiobook_endpoint_does_not_use_ebook_research_cache(self):
        with patch('web.app._request_database',return_value=self.s), \
             patch('web.app.recommend_audiobooks',return_value=[dict(title='Harbor Promise',author='Writer',format='audiobook')]), \
             patch('src.integrated_research.cached_queue_research',side_effect=AssertionError('Ebook cache must not run')):
            response=web_app.app.test_client().get('/api/recommendations/audiobook')
        self.assertEqual(response.status_code,200,response.get_data(as_text=True))
        self.assertEqual(response.get_json()['recommendations'][0]['title'],'Harbor Promise')
        self.assertNotIn('cached_research',response.get_json())

    def test_research_is_enabled_on_main_page_and_saved_api(self):
        from unittest.mock import patch
        research_author(self.s,self.queue,'Writer',self.root,factory=self.factory({'First':self.result()}))
        self.s.add(Recommendation(title='First',author='Writer',format='ebook',thumbs_up=True));self.s.commit()
        with patch('web.app._request_database',return_value=self.s),patch('web.app.PROJECT_ROOT',self.root):
            client=web_app.app.test_client()
            html=client.get('/').get_data(as_text=True)
            self.assertIn('window.bookpilotResearchEnabled = true;',html)
            self.assertIn('/static/ebook-research.js',html)
            redirect=client.get('/research-prototype')
            self.assertEqual(redirect.status_code,302);self.assertEqual(redirect.headers['Location'],'/#ebook')
            books=client.get('/api/books-to-read').get_json()['books']['Writer']
            self.assertTrue(next(b for b in books if b['title']=='First')['research']['story'])

    def test_catalog_descriptions_are_reused_without_provider_requests(self):
        row=self.rows[0]
        row.description='<p>A family rebuilds the coastal village after a storm. </p>'*15
        row.open_library_key='/works/OL123W'
        self.s.commit()
        factory=self.factory({})
        data=research_author(self.s,self.queue,'Writer',self.root,factory=factory)
        book=data['books'][0]
        self.assertEqual(book['provenance'],'catalog')
        self.assertEqual(book['source'],'https://openlibrary.org/works/OL123W')
        self.assertNotIn('<p>',book['story'])
        self.assertNotIn('First',self.lookups[-1].titles)
        self.assertLessEqual(len(book['story'].split()),90)
        self.assertGreater(len(book['description']),len(book['story']))

    def test_brief_result_can_be_upgraded_without_losing_full_description(self):
        brief={**self.result(),'description':'A family reunites.','status':'brief'}
        research_author(self.s,self.queue,'Writer',self.root,factory=self.factory({'First':brief}))
        data=research_author(self.s,self.queue,'Writer',self.root,live=True,
                             factory=self.factory({'First':self.result()}))
        self.assertEqual(data['books'][0]['status'],'synopsis')
        self.assertEqual(data['books'][0]['description'],self.result()['description'].strip())

    def test_live_click_caps_titles_and_rotates_unresolved_attempts(self):
        author_id=self.rows[0].author_id
        extra=[AuthorCatalogBook(author_id=author_id,title='Extra '+str(i)) for i in range(5)]
        self.s.add_all(extra);self.s.commit()
        queue=self.queue+[dict(catalog_book_id=r.id,title=r.title,author='Writer',format='ebook') for r in extra]
        factory=self.factory({})
        first=research_author(self.s,queue,'Writer',self.root,live=True,factory=factory)
        self.assertEqual(len(self.lookups[-1].titles),5)
        first_titles=set(self.lookups[-1].titles)
        second=research_author(self.s,queue,'Writer',self.root,live=True,factory=factory)
        self.assertEqual(len(self.lookups[-1].titles),5)
        self.assertTrue(set(self.lookups[-1].titles)-first_titles)
        self.assertEqual(first['remaining'],8)
        self.assertEqual(second['lookup_limits'],{'titles':5,'requests':15})

if __name__=='__main__':unittest.main()
