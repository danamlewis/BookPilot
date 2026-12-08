import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from sqlalchemy import text
from src.models import Author, AuthorCatalogBook, Book, Recommendation, get_session, init_db
from src.catalog import fetch_all_author_catalogs, fetch_author_catalog
import web.app as web_app


class AuthorCatalogSettingsTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.db=Path(self.tmp.name)/'settings.db'
        self.engine=init_db(str(self.db)); self.session=get_session(self.engine)
        self.old_db=web_app.DB_PATH; self.old_testing=web_app.app.config.get('TESTING')
        web_app.DB_PATH=self.db; web_app.app.config['TESTING']=True
        self.client=web_app.app.test_client()

    def tearDown(self):
        web_app.DB_PATH=self.old_db; web_app.app.config['TESTING']=self.old_testing
        web_app._INITIALIZED_DATABASES.discard(str(self.db.resolve()))
        self.session.close(); self.engine.dispose(); self.tmp.cleanup()

    def author(self,name,**flags):
        a=Author(name=name,normalized_name=name,**flags)
        self.session.add(a); self.session.add(Book(title='Read '+name,author=name,format='ebook'))
        self.session.commit();return a

    def test_toggle_is_persistent_and_preserves_history_and_catalog(self):
        a=self.author('A Writer')
        self.session.add(AuthorCatalogBook(author_id=a.id,title='An Older Book'))
        self.session.add(Recommendation(title='An Older Book',author=a.name,format='ebook',thumbs_up=True))
        self.session.commit()
        r=self.client.post(f'/api/settings/authors/{a.id}',json={'skip_catalog':True})
        self.assertEqual(r.status_code,200)
        self.session.expire_all();self.assertTrue(self.session.get(Author,a.id).skip_catalog)
        self.assertFalse(self.session.get(Author,a.id).hidden)
        self.assertEqual(self.session.query(Book).count(),1)
        self.assertEqual(self.session.query(AuthorCatalogBook).count(),1)
        self.assertTrue(self.session.query(Recommendation).one().thumbs_up)
        self.client.post(f'/api/settings/authors/{a.id}',json={'skip_catalog':False})
        self.session.expire_all();self.assertFalse(self.session.get(Author,a.id).skip_catalog)

    def test_listing_groups_editions_and_rejects_invalid_updates(self):
        a=self.author('A Writer')
        for title in ('The Novel','The Novel','Another Book'):
            self.session.add(AuthorCatalogBook(author_id=a.id,title=title))
        self.session.commit()
        row=self.client.get('/api/settings/authors').get_json()['authors'][0]
        self.assertEqual((row['works'],row['entries']),(2,3))
        for value in ('true',1,None):
            self.assertEqual(self.client.post(f'/api/settings/authors/{a.id}',json={'skip_catalog':value}).status_code,400)
        self.assertEqual(self.client.post('/api/settings/authors/99999',json={'skip_catalog':True}).status_code,404)
        self.assertEqual(self.client.get('/settings').status_code,200)

    def test_opt_out_and_hidden_authors_skip_even_forced_direct_fetch(self):
        for flags in ({'skip_catalog':True},{'hidden':True}):
            a=self.author(str(flags),**flags)
            with patch('src.catalog.OpenLibraryClient') as client:
                result=fetch_author_catalog(a,self.session,force_refresh=True)
                self.assertTrue(result['skipped']);client.assert_not_called()

    def test_batch_skips_opt_out_but_checks_prolific_enabled_author(self):
        self.author('Opted Out',skip_catalog=True);self.author('Hidden',hidden=True)
        a=self.author('Prolific Writer')
        for n in range(200):self.session.add(AuthorCatalogBook(author_id=a.id,title=f'Novel {n}'))
        self.session.commit()
        with patch('src.catalog.auto_split_author_group',return_value=False),patch('src.catalog.fetch_author_catalog',return_value={'books_added':0,'books_updated':0}) as fetch:
            r=fetch_all_author_catalogs(self.session,force_refresh=True,only_recent=True,recent_years=1)
        self.assertEqual(fetch.call_count,1)
        self.assertEqual(fetch.call_args.args[0].id,a.id)
        self.assertEqual(r['opted_out_authors_skipped'],2)

    def test_pending_authors_recheck_setting_during_batch(self):
        first=self.author('First');second=self.author('Second')
        def fetch(author,*args,**kwargs):
            self.session.query(Author).filter_by(id=second.id).update({'skip_catalog':True})
            self.session.commit()
            return {'books_added':0,'books_updated':0}
        with patch('src.catalog.auto_split_author_group',return_value=False),patch('src.catalog.fetch_author_catalog',side_effect=fetch) as mock:
            result=fetch_all_author_catalogs(self.session,force_refresh=True)
        self.assertEqual(mock.call_count,1)
        self.assertEqual(result['catalogs_skipped'],1)

    def test_upgrade_defaults_existing_authors_to_enabled(self):
        a=self.author('Existing Writer');aid=a.id
        self.session.close()
        with self.engine.begin() as conn:conn.execute(text('ALTER TABLE authors DROP COLUMN skip_catalog'))
        migrated=init_db(str(self.db))
        with get_session(migrated) as session:
            self.assertFalse(session.get(Author,aid).skip_catalog)
            self.assertEqual(session.query(Book).count(),1)
        migrated.dispose()
