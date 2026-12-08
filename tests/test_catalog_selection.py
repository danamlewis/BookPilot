import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from flask import Flask
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Base,Author,AuthorCatalogBook,Recommendation,Book
from web.catalog_selection import register_catalog_selection, create_catalog_selection

class CatalogSelectionTests(unittest.TestCase):
    def test_apply_exact_batch_and_preserve_history(self):
        engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(engine)
        with Session(engine) as session,tempfile.TemporaryDirectory() as directory:
            author=Author(name='Writer',normalized_name='Writer');session.add(author);session.flush()
            rows=[AuthorCatalogBook(author_id=author.id,title=t) for t in ['Keep','Toss','Other']]
            session.add_all(rows);session.add(Book(title='Toss',author='Writer'));session.commit()
            ids=[r.id for r in rows]
            manifest={'job_id':'test','items':[{'title':b.title,'author':'Writer','catalog_book_id':b.id,'group':'added_books','checked':True} for b in rows[:2]]}
            path=Path(directory)/'review.json';path.write_text(json.dumps(manifest));version=hashlib.sha256(path.read_bytes()).hexdigest()
            app=Flask(__name__,template_folder=str(Path('web/templates').resolve()));register_catalog_selection(app,lambda:session,path,None)
            client=app.test_client();headers={'Origin':'http://localhost'}
            self.assertEqual(client.get('/catalog-selection-review').status_code,200)
            dynamic = create_catalog_selection(session, {
                'added_books': [{'title':'Keep','author':'Writer'}],
                'language_uncertain_books': [{'title':'Toss','author':'Writer'}],
            }, path.parent / 'catalog-reviews')
            self.assertEqual([r['checked'] for r in dynamic['items']], [True,False])
            version = dynamic['version']
            dynamic_job = json.loads((path.parent / 'catalog-reviews' / (version + '.json')).read_text())['job_id']
            data={'version':version,'keep':[ids[0]]}
            self.assertEqual(client.post('/api/catalog-selection-review/apply',json=data).status_code,403)
            self.assertEqual(client.post('/api/catalog-selection-review/apply',json={**data,'keep':[ids[2]]},headers=headers).status_code,400)
            response=client.post('/api/catalog-selection-review/apply',json=data,headers=headers)
            self.assertEqual(response.json,{'kept':1,'removed':1,'job_id':dynamic_job})
            self.assertEqual({b.title for b in session.query(AuthorCatalogBook)}, {'Keep','Other'})
            self.assertEqual(session.query(Book).count(),1)
            tossed=session.query(Recommendation).filter_by(title='Toss').all()
            self.assertEqual(len(tossed),2)
            self.assertTrue(all(r.thumbs_down and not r.non_english for r in tossed))
            self.assertEqual(session.query(Recommendation).filter_by(title='Keep').one().language_flag_source,'review_english')
            self.assertEqual(client.post('/api/catalog-selection-review/apply',json=data,headers=headers).json,response.json)
        engine.dispose()
