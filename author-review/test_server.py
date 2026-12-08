import importlib.util
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import Request,urlopen

spec=importlib.util.spec_from_file_location('author_review_server',Path(__file__).with_name('serve.py'))
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)

class ServerTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name);self.db=self.root/'test.db'
        with closing(sqlite3.connect(self.db)) as c, c:
            c.executescript("CREATE TABLE authors(id INTEGER PRIMARY KEY,name TEXT);CREATE TABLE author_catalog_books(id INTEGER PRIMARY KEY,title TEXT,author_id INTEGER);CREATE TABLE recommendations(title TEXT,author TEXT,format TEXT,thumbs_up INTEGER,thumbs_down INTEGER,already_read INTEGER,duplicate INTEGER,non_english INTEGER);INSERT INTO authors VALUES(1,'Test Writer');INSERT INTO author_catalog_books VALUES(1,'Book One',1),(2,'Book Two',1);INSERT INTO recommendations VALUES('Book Two','Test Writer','ebook',0,0,1,0,0);")
        self.review=self.root/'review.json';self.review.write_text(json.dumps(dict(author='Test Writer',format='ebook',books=[dict(catalog_id=1,title='Book One',rank=1,story='Story'),dict(catalog_id=2,title='Book Two',rank=2,story='Story')])))
        (self.root/'second.json').write_text(json.dumps(dict(author='Other Writer',format='ebook',
            groups=[dict(id='series',rank=1,title='A series',story='Group plot',fit='Story fit')],
            books=[dict(catalog_id=3,title='Other Book',rank=1,group_id='series',story='Other plot')])) )
        with closing(sqlite3.connect(self.db)) as c, c:
            c.executescript("INSERT INTO authors VALUES(2,'Other Writer');INSERT INTO author_catalog_books VALUES(3,'Other Book',2);")
        owner=self
        class FakeBookPilot(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_POST(self):
                owner.calls.append((self.path,json.loads(self.rfile.read(int(self.headers['Content-Length'])))))
                data=owner.calls[-1][1]
                if owner.reject:
                    self.send_response(500);self.end_headers();return
                with closing(sqlite3.connect(owner.db)) as c, c:
                    c.execute('delete from recommendations where title=? and author=? and format=\'ebook\'',(data['title'],data['author']))
                    c.execute('insert into recommendations values(?,?,\'ebook\',?,?,?,0,0)',(data['title'],data['author'],int(data.get('thumbs_up',False)),int(data.get('thumbs_down',False)),int(self.path.endswith('/flag-already-read'))))
                self.send_response(200);self.send_header('Content-Type','application/json');self.end_headers();self.wfile.write(b'{"success":true}')
        self.calls=[];self.reject=False
        self.fake=ThreadingHTTPServer(('127.0.0.1',0),FakeBookPilot)
        self.server=module.ReviewServer(('127.0.0.1',0),self.review,self.db,f'http://127.0.0.1:{self.fake.server_port}')
        self.server.RequestHandlerClass.log_message=lambda *args:None
        self.threads=[]
        for server in (self.fake,self.server):
            t=threading.Thread(target=server.serve_forever,daemon=True);t.start();self.threads.append(t)
        self.url=f'http://127.0.0.1:{self.server.server_port}'
    def tearDown(self):
        for server in (self.fake,self.server):server.shutdown();server.server_close()
        for thread in self.threads:thread.join()
        self.tmp.cleanup()
    def state(self):
        with urlopen(self.url+'/api/review') as response:return json.load(response)
    def post(self,data,**overrides):
        headers={'Origin':self.url,'Content-Type':'application/json','X-Review-Token':self.server.token};headers.update(overrides)
        with urlopen(Request(self.url+'/api/decision',data=json.dumps(data).encode(),headers=headers)) as response:return json.load(response)
    def test_save_pass_and_refresh_persist_through_existing_endpoint(self):
        self.assertIsNone(self.state()['books'][0]['decision'])
        self.post(dict(catalog_id=1,action='save',title='Injected title',author='Other author'))
        self.assertEqual(self.calls[0][0],'/api/recommendations/ebook/feedback')
        self.assertEqual(self.calls[0][1]['title'],'Book One');self.assertEqual(self.calls[0][1]['author'],'Test Writer')
        self.assertEqual(self.state()['books'][0]['decision'],'save')
        self.post(dict(catalog_id=1,action='pass'))
        self.assertEqual(self.state()['books'][0]['decision'],'pass')
    def test_unknown_stale_and_excluded_books_cannot_change_feedback(self):
        self.assertFalse(self.state()['books'][1]['actionable'])
        for data,status in [(dict(catalog_id=999,action='save'),400),(dict(catalog_id=2,action='save'),409)]:
            with self.assertRaises(HTTPError) as error:self.post(data)
            self.assertEqual(error.exception.code,status)
        with closing(sqlite3.connect(self.db)) as c, c:c.execute("update author_catalog_books set title='Changed' where id=1")
        with self.assertRaises(HTTPError) as error:self.post(dict(catalog_id=1,action='save'))
        self.assertEqual(error.exception.code,409);self.assertFalse(self.calls)
    def test_external_origins_and_missing_token_are_rejected(self):
        for headers in [{'Origin':'https://example.com'},{'X-Review-Token':''}]:
            with self.assertRaises(HTTPError) as error:self.post(dict(catalog_id=1,action='save'),**headers)
            self.assertEqual(error.exception.code,403)
        self.assertFalse(self.calls)
    def test_bookpilot_failure_does_not_report_or_persist_success(self):
        self.reject=True
        with self.assertRaises(HTTPError) as error:self.post(dict(catalog_id=1,action='save'))
        self.assertEqual(error.exception.code,502);self.assertIsNone(self.state()['books'][0]['decision'])
    def test_already_read_uses_existing_endpoint_and_refresh_blocks_resaving(self):
        self.post(dict(catalog_id=1,action='read'))
        self.assertEqual(self.calls[0],('/api/recommendations/ebook/flag-already-read',
            {'title':'Book One','author':'Test Writer'}))
        book=self.state()['books'][0]
        self.assertEqual(book['decision'],'read');self.assertFalse(book['actionable'])
        with self.assertRaises(HTTPError) as error:self.post(dict(catalog_id=1,action='save'))
        self.assertEqual(error.exception.code,409)
    def test_author_selection_preserves_group_and_routes_correct_author(self):
        with urlopen(self.url+'/api/review?review=second') as response:state=json.load(response)
        self.assertEqual(state['groups'][0]['id'],'series');self.assertEqual(state['review_id'],'second')
        self.post(dict(catalog_id=3,action='save',review_id='second'))
        self.assertEqual(self.calls[0][1]['author'],'Other Writer')
        self.assertIsNone(self.state()['books'][0]['decision'])
        for review_id,id in [('second',1),('unknown',3),('../second',3)]:
            with self.assertRaises(HTTPError) as error:self.post(dict(catalog_id=id,action='save',review_id=review_id))
            self.assertEqual(error.exception.code,400)
    def test_alias_saved_state_and_read_feedback_across_formats(self):
        self.server.review['books'][0]['aliases']=['A Book One']
        with closing(sqlite3.connect(self.db)) as c,c:
            c.execute("insert into recommendations values('A Book One','Test Writer','ebook',1,0,0,0,0)")
        self.assertEqual(self.state()['books'][0]['decision'],'save')
        with closing(sqlite3.connect(self.db)) as c,c:
            c.execute("insert into recommendations values('Book One','Test Writer','audiobook',0,0,1,0,0)")
        self.assertEqual(self.state()['books'][0]['decision'],'read')
        self.assertFalse(self.state()['books'][0]['actionable'])

if __name__=='__main__':unittest.main()
