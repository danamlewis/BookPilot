import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from src.recommendation_cache import RecommendationResponseCache, ebook_revision


class RecommendationCacheTests(unittest.TestCase):
    def test_database_commits_and_research_changes_invalidate(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);db=root/'books.db';connection=sqlite3.connect(db)
            connection.execute('PRAGMA journal_mode=WAL')
            connection.execute('CREATE TABLE decisions (value TEXT)');connection.commit()
            cache=RecommendationResponseCache();calls=[]
            def compute():
                calls.append(1);return len(calls),True
            revision=lambda:ebook_revision(db,root)
            self.assertEqual(cache.get_or_compute(None,revision,compute),(1,False))
            self.assertEqual(cache.get_or_compute(None,revision,compute),(1,True))
            connection.execute("INSERT INTO decisions VALUES ('saved')");connection.commit()
            self.assertEqual(cache.get_or_compute(None,revision,compute),(2,False))
            research=root/'outputs/integrated-research';research.mkdir(parents=True)
            (research/'fixture.json').write_text(json.dumps({'author':'Example Writer'}))
            self.assertEqual(cache.get_or_compute(None,revision,compute),(3,False))
            self.assertEqual(cache.get_or_compute('Example Writer',revision,compute),(4,False))
            connection.close()

    def test_concurrent_requests_compute_once(self):
        cache=RecommendationResponseCache();calls=[];results=[];entered=threading.Event();release=threading.Event()
        def compute():
            calls.append(1);entered.set();release.wait(5);return b'queue',True
        def run():results.append(cache.get_or_compute(None,lambda:1,compute))
        first=threading.Thread(target=run);second=threading.Thread(target=run)
        first.start();self.assertTrue(entered.wait(5));second.start();release.set()
        first.join(5);second.join(5)
        self.assertEqual(len(calls),1);self.assertCountEqual(results,[(b'queue',False),(b'queue',True)])

    def test_changes_during_compute_and_failures_are_not_cached(self):
        cache=RecommendationResponseCache(limit=2);version=[1]
        def changed():version[0]+=1;return 'old',True
        cache.get_or_compute(None,lambda:version[0],changed)
        self.assertFalse(cache.values)
        for _ in range(2):self.assertEqual(cache.get_or_compute(None,lambda:1,lambda:('error',False)),('error',False))
        for key in range(3):cache.get_or_compute(key,lambda:1,lambda:('ok',True))
        self.assertEqual(len(cache.values),2)


class EbookResponseCacheTests(unittest.TestCase):
    def test_http_cache_keeps_payload_and_invalidates_after_commit(self):
        from unittest.mock import patch
        import web.app as web_app
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);database=root/'books.db'
            connection=sqlite3.connect(database)
            connection.execute('CREATE TABLE decisions (value TEXT)');connection.commit()
            client=web_app.app.test_client()
            payload={'recommendations':[{'title':'Harbor Promise','author':'Example Writer'}], 'total':1}
            with patch('web.app.DB_PATH',database),patch('web.app.PROJECT_ROOT',root), \
                 patch('web.app._request_database'),patch('web.app._EBOOK_RESPONSE_CACHE',RecommendationResponseCache()), \
                 patch('web.app._compute_ebook_recommendations',side_effect=lambda author: web_app.jsonify(payload)) as compute:
                first=client.get('/api/recommendations/ebook');second=client.get('/api/recommendations/ebook')
                self.assertEqual(first.get_json(),second.get_json())
                self.assertEqual(second.headers['X-BookPilot-Queue-Cache'],'hit')
                self.assertEqual(second.headers['Cache-Control'],'no-store')
                self.assertEqual(compute.call_count,1)
                connection.execute("INSERT INTO decisions VALUES ('saved')");connection.commit()
                payload['recommendations']=[];payload['total']=0
                third=client.get('/api/recommendations/ebook')
                self.assertEqual(third.get_json()['total'],0)
                self.assertEqual(third.headers['X-BookPilot-Queue-Cache'],'miss')
                self.assertEqual(compute.call_count,2)
            connection.close()
