import json
import tempfile
import unittest
from pathlib import Path
from flask import Flask
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Base, Author, AuthorCatalogBook, Book, Recommendation
from web.language_review import register_language_review
import hashlib

class LanguageReviewActionsTests(unittest.TestCase):
    def test_scope_keep_remove_and_replay_protection(self):
        engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(engine)
        with Session(engine) as session, tempfile.TemporaryDirectory() as directory:
            author=Author(name='Author',normalized_name='Author');session.add(author);session.flush()
            books=[AuthorCatalogBook(author_id=author.id,title=t) for t in ['Keep','Remove','Unknown']]
            session.add_all(books);session.add(Book(title='History',author='Author'));session.commit()
            report={'flagged':[{'catalog_book_id':b.id,'title':b.title,'author':'Author','status':status,'reasons':[]} for b,status in zip(books,['uncertain','likely_non_english','unverified'])]}
            path=Path(directory)/'audit.json';path.write_text(json.dumps(report));version=hashlib.sha256(path.read_bytes()).hexdigest()
            app=Flask(__name__);register_language_review(app,lambda:session,path)
            client=app.test_client();data={'version':version,'keep':[books[0].id]}
            self.assertEqual(client.post('/api/language-review/apply',json=data).status_code,403)
            headers={'Origin':'http://localhost'}
            self.assertEqual(client.post('/api/language-review/apply',json={**data,'version':'stale'},headers=headers).status_code,409)
            result=client.post('/api/language-review/apply',json=data,headers=headers)
            self.assertEqual(result.json,{'kept':1,'removed':1})
            self.assertEqual({b.title for b in session.query(AuthorCatalogBook)}, {'Keep','Unknown'})
            self.assertEqual(session.query(Book).count(),1)
            self.assertEqual(session.query(Recommendation).filter_by(title='Keep').one().language_flag_source,'review_english')
            self.assertTrue(session.query(Recommendation).filter_by(title='Remove').one().non_english)
            self.assertEqual(client.post('/api/language-review/apply',json=data,headers=headers).status_code,409)
        engine.dispose()
