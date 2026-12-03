import unittest
from datetime import datetime
from tests import test_catalog_inspections as fixtures
from src.models import AuthorCatalogBook


class EnglishCatalogTitleTests(unittest.TestCase):
    setUp = fixtures.CatalogInspectionTests.setUp
    tearDown = fixtures.CatalogInspectionTests.tearDown
    run_check = fixtures.CatalogInspectionTests.run_check

    def test_verified_english_edition_replaces_foreign_work_title(self):
        details={'/works/OLD':{'title':'Les secrets de Paris','languages':['/languages/fre']}}
        editions={'/works/OLD':[
            {'title':'Les secrets de Paris'},
            {'title':'Secrets of Paris','languages':['/languages/eng'],'publish_date':str(datetime.utcnow().year),'isbn_13':['9781234567890']}]}
        result=self.run_check(fixtures.FakeClient([self.work],details,editions),only_recent=False)
        self.assertEqual(result['books_added'],1)
        row=self.s.query(AuthorCatalogBook).filter_by(open_library_key='/works/OLD').one()
        self.assertEqual(row.title,'Secrets of Paris')
        self.assertEqual(row.publication_date,str(datetime.utcnow().year))

    def test_untitled_english_edition_does_not_keep_foreign_work_title(self):
        details={'/works/OLD':{'title':'Les secrets de Paris','languages':['/languages/fre']}}
        editions={'/works/OLD':[{'languages':['/languages/eng'],'publish_date':str(datetime.utcnow().year)}]}
        result=self.run_check(fixtures.FakeClient([self.work],details,editions),only_recent=False)
        self.assertEqual(result['books_added'],0)

    def test_english_work_title_is_retained_when_english_edition_has_no_title(self):
        details={'/works/OLD':{'title':'Secrets of Paris','languages':['/languages/eng']}}
        editions={'/works/OLD':[{'languages':['/languages/eng'],'publish_date':str(datetime.utcnow().year)}]}
        result=self.run_check(fixtures.FakeClient([self.work],details,editions),only_recent=False)
        self.assertEqual(result['books_added'],1)
        self.assertEqual(self.s.query(AuthorCatalogBook).filter_by(open_library_key='/works/OLD').one().title,'Secrets of Paris')
