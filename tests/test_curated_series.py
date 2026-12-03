import unittest
from datetime import datetime, timezone
from unittest.mock import patch
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
import json
from src.models import SystemMetadata, Base, Author, AuthorCatalogBook, Recommendation
from src.curated_series import import_author_review, attach_saved_series, attach_series_summaries
from src.series import analyze_author_series
from src.series_enrichment import apply_enrichment, CACHE_SCHEMA_VERSION
import web.app as web_app


class CuratedSeriesTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine)
        self.session = Session(self.engine)
        self.author = Author(name='Test Author', normalized_name='Test Author')
        self.session.add(self.author); self.session.flush()
        self.first = AuthorCatalogBook(author_id=self.author.id, title='First (Harbor Book #1)', series_name='the Harbor', series_position=1)
        self.copy = AuthorCatalogBook(author_id=self.author.id, title='First')
        self.second = AuthorCatalogBook(author_id=self.author.id, title='Second')
        self.standalone = AuthorCatalogBook(author_id=self.author.id, title='A Standalone', series_name='Example Collection', series_position=3)
        self.session.add_all([self.first,self.copy,self.second,self.standalone]);self.session.flush()
        self.review = dict(author='Test Author', groups=[
            dict(id='harbor',series_name='Harbor',rank=1,story='Women run a harbor hotel.'),
            dict(id='single',rank=2,story='Standalone summary.')], books=[
            dict(catalog_id=self.first.id,title=self.first.title,display_title='First',aliases=['First'],group_id='harbor',position=1,story='First plot.'),
            dict(catalog_id=self.second.id,title=self.second.title,group_id='harbor',position=2,story='Second plot.'),
            dict(catalog_id=self.standalone.id,title=self.standalone.title,group_id='single',position='—',story='Single plot.')])

    def tearDown(self):
        self.session.close();self.engine.dispose()

    def test_import_updates_series_and_counts_unique_works_without_changing_feedback(self):
        self.session.add(SystemMetadata(key='series_metadata_preferences', value=json.dumps({'clear_when_reviewed_standalone': ['Example Collection']})))
        self.session.add(Recommendation(title='First',author=self.author.name,format='ebook',thumbs_up=True))
        self.copy.is_read=True
        import_author_review(self.session,self.review);self.session.commit()
        self.assertEqual((self.second.series_name,self.second.series_position),('Harbor',2))
        self.assertIsNone(self.standalone.series_name)
        series=analyze_author_series(self.author,self.session)
        self.assertEqual(len(series),1);self.assertEqual(series[0]['total_books'],2)
        self.assertEqual(series[0]['books_read'],1)
        self.assertEqual(series[0]['unread_books'][0]['position'],2)
        self.assertTrue(self.session.query(Recommendation).one().thumbs_up)
        result={'series':series};attach_series_summaries(self.session,result)
        self.assertEqual(result['series'][0]['story_summary'],'Women run a harbor hotel.')
        self.assertTrue(result['series'][0]['curated_order'])
        # A reviewed local list must survive an older, incomplete provider list.
        enriched=apply_enrichment(result['series'], {'test author': {
            'schema_version': CACHE_SCHEMA_VERSION, 'fetched_at': datetime.now(timezone.utc).isoformat(),
            'series': [{'name':'Harbor','hardcover_series_id':1,'books':[
                {'title':'First','position':1,'hardcover_book_id':1}]}]}})
        self.assertEqual(enriched[0]['total_books'],2)
        self.assertEqual(enriched[0]['books_read'],1)

    def test_import_preserves_unconfigured_series_names(self):
        import_author_review(self.session, self.review)
        self.assertEqual(self.standalone.series_name, 'Example Collection')
        self.assertEqual(self.standalone.series_position, 3)

    def test_saved_books_endpoint_enriches_aliases_and_retains_format_and_identity(self):
        import_author_review(self.session,self.review)
        self.session.add_all([Recommendation(title='First',author=self.author.name,format='ebook',thumbs_up=True),
                              Recommendation(title='Second',author=self.author.name,format='audiobook',thumbs_up=True),
                              Recommendation(title='A Standalone',author=self.author.name,format='ebook',thumbs_up=True)])
        self.session.commit()
        with patch.object(web_app,'_request_database',return_value=self.session):
            response=web_app.app.test_client().get('/api/books-to-read')
        self.assertEqual(response.status_code,200)
        rows={b['title']:b for b in response.get_json()['books']['Test Author']}
        self.assertEqual(rows['First']['series_name'],'Harbor')
        self.assertEqual(rows['First']['series_summary'],'Women run a harbor hotel.')
        self.assertEqual(rows['Second']['series_position'],2)
        self.assertEqual(rows['Second']['format'],'audiobook')
        self.assertEqual(rows['A Standalone']['story'],'Single plot.')
        self.assertIsNone(rows['A Standalone']['series_name'])
        self.assertNotIn('fit',rows['First'])

    def test_ebook_queue_excludes_saved_passed_aliases_but_preserves_other_formats_and_authors(self):
        import_author_review(self.session,self.review)
        self.session.add_all([
            Recommendation(title='First',author=self.author.name,format='ebook',thumbs_up=True),
            Recommendation(title='Second',author=self.author.name,format='ebook',thumbs_down=True),
            Recommendation(title='A Standalone',author=self.author.name,format='audiobook',thumbs_up=True)])
        self.session.commit()
        candidates=[{'title':self.first.title,'author':self.author.name,'catalog_book_id':self.first.id},
                    {'title':'Second','author':self.author.name,'catalog_book_id':self.second.id},
                    {'title':'A Standalone','author':self.author.name,'catalog_book_id':self.standalone.id},
                    {'title':'First','author':'Someone Else','catalog_book_id':999}]
        with patch.object(web_app,'_request_database',return_value=self.session), \
             patch.object(web_app,'recommend_new_books',return_value=candidates):
            response=web_app.app.test_client().get('/api/recommendations/ebook')
        self.assertEqual(response.status_code,200)
        titles=[(r['title'],r['author']) for r in response.get_json()['recommendations']]
        self.assertEqual(titles,[('A Standalone',self.author.name),('First','Someone Else')])
        self.assertEqual(response.get_json()['total'],2)

    def test_ebook_decisions_suppress_audio_aliases_without_changing_audio_saves(self):
        import_author_review(self.session,self.review)
        self.session.add_all([
            Recommendation(title='First',author=self.author.name,format='ebook',thumbs_up=True),
            Recommendation(title='Second',author=self.author.name,format='ebook',thumbs_down=True),
            Recommendation(title='Read novel',author=self.author.name,format='ebook',already_read=True),
            Recommendation(title='Audio saved',author=self.author.name,format='audiobook',thumbs_up=True)])
        self.session.commit()
        candidates=[{'title':title,'author':author,'format':'audiobook'} for title,author in [
            (self.first.title,self.author.name),('Second',self.author.name),('Read novel',self.author.name),
            ('Audio saved',self.author.name),('New novel',self.author.name),('First','Someone Else')]]
        with patch.object(web_app,'_request_database',return_value=self.session), \
             patch.object(web_app,'recommend_audiobooks',return_value=candidates):
            response=web_app.app.test_client().get('/api/recommendations/audiobook')
        self.assertEqual(response.status_code,200)
        data=response.get_json()
        self.assertEqual([(r['title'],r['author']) for r in data['recommendations']],
                         [('Audio saved',self.author.name),('New novel',self.author.name),('First','Someone Else')])
        self.assertTrue(data['recommendations'][0]['thumbs_up'])
        self.assertEqual(data['total'],3)

    def test_hidden_audio_author_drawer_also_excludes_ebook_decisions(self):
        self.author.hidden=True
        self.session.add(Recommendation(title='First',author=self.author.name,format='ebook',thumbs_down=True))
        self.session.commit()
        candidates=[{'title':t,'author':self.author.name} for t in ['First','Second']]
        with patch.object(web_app,'_request_database',return_value=self.session), \
             patch.object(web_app,'recommend_audiobooks',return_value=candidates):
            data=web_app.app.test_client().get('/api/recommendations/audiobook').get_json()
        self.assertEqual(data['recommendations'],[])
        self.assertEqual(data['hidden_authors'][0]['book_count'],1)
        self.assertEqual(data['hidden_authors'][0]['recommendations'][0]['title'],'Second')

    def test_unknown_author_falls_back_to_catalog_membership(self):
        rows={'Test Author':[{'title':self.first.title,'format':'ebook'}], 'Another Author':[{'title':'First','format':'ebook'}]}
        attach_saved_series(self.session,rows)
        self.assertEqual(rows['Test Author'][0]['series_position'],1)
        self.assertNotIn('series_name',rows['Another Author'][0])

    def test_changed_identity_is_rejected_and_collection_is_not_given_series_membership(self):
        self.review['books'][0]['title']='Stale title'
        with self.assertRaises(ValueError):import_author_review(self.session,self.review)
        self.assertIsNone(self.second.series_name)

    def test_plain_series_suffix_and_trailing_article_do_not_inflate_progress(self):
        self.first.title='First (Harbor)'
        self.first.series_name='Harbor'
        self.copy.title='First'
        self.copy.series_name='Harbor';self.copy.series_position=1
        self.session.add_all([
            AuthorCatalogBook(author_id=self.author.id,title='A Promise',series_name='Harbor',series_position=2),
            AuthorCatalogBook(author_id=self.author.id,title='Promise, A',series_name='Harbor',series_position=2),
            Recommendation(author=self.author.name,title='First (Harbor)',format='ebook',already_read=True)])
        self.session.commit()
        result=next(s for s in analyze_author_series(self.author,self.session) if s['series_name']=='Harbor')
        self.assertEqual(result['total_books'],2)
        self.assertEqual(result['books_read'],1)

if __name__=='__main__':unittest.main()
