"""Tests for experiment safeguards, using no personal database or network."""
import unittest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Base, Author, AuthorCatalogBook, Book
from scripts.analyze_ebook_triage import Identities, build_data, assess, credible_support

class TriageSafeguards(unittest.TestCase):
    def test_transitive_aliases_are_one_work(self):
        ids=Identities(); ids.union(('a','writer'),('b','writer')); ids.union(('b','writer'),('c','writer'))
        self.assertEqual(ids.find(('a','writer')),ids.find(('c','writer')))
        self.assertNotEqual(ids.find(('a','writer')),ids.find(('a','another writer')))

    def test_catalog_reads_count_and_editions_merge_but_collection_stays_separate(self):
        engine=create_engine('sqlite:///:memory:'); Base.metadata.create_all(engine)
        with Session(engine) as s:
            a=Author(name='Writer',normalized_name='Writer');s.add(a);s.flush()
            b=Book(title='First',author='Writer',format='ebook');s.add(b);s.flush()
            s.add_all([
                AuthorCatalogBook(author_id=a.id,title='First',open_library_key='/works/W1',is_read=True,matched_book_id=b.id),
                AuthorCatalogBook(author_id=a.id,title='First special edition',open_library_key='/works/W1'),
                AuthorCatalogBook(author_id=a.id,title='Second',open_library_key='/works/W2',is_read=True),
                AuthorCatalogBook(author_id=a.id,title='First and Second Collection',open_library_key='/works/W3',matched_book_id=b.id)]);s.flush()
            ids,identity,meta,read,*_=build_data(s)
            self.assertEqual(len(read),2)
            self.assertEqual(identity('First','Writer'),identity('First special edition','Writer'))
            self.assertNotIn(identity('First and Second Collection','Writer'),read)
        engine.dispose()

    def test_missing_metadata_does_not_invent_similarity(self):
        item=dict(title='Anything',tokens=set(),usable=False,series_name='')
        history=[dict(title='Read',tokens={'war','family','letters'},usable=True,series_name='')]
        result=assess(item,history)
        self.assertFalse(result['usable']);self.assertEqual(result['content_matches'],[])
        self.assertEqual(result['same_series_reads'],0)

    def test_series_support_survives_missing_description_and_is_regularized(self):
        item=dict(title='Next',tokens=set(),usable=False,series_name='known series')
        anchor=dict(title='Read',tokens=set(),usable=False,series_name='known series')
        one=assess(item,[anchor]);three=assess(item,[anchor,anchor,anchor])
        self.assertEqual(one['same_series_reads'],1)
        self.assertGreater(three['score'],one['score']);self.assertLess(one['score'],30)
        self.assertEqual(credible_support(0),0)

if __name__=='__main__':unittest.main()
