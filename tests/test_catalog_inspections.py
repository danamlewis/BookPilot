import unittest
from datetime import datetime,timedelta
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.catalog import fetch_author_catalog
from src.models import Base,Author,AuthorCatalogBook,Book,CatalogWorkInspection


class FakeClient:
    def __init__(self,works,details,editions=None):
        self.works=works;self.details=details;self.editions=editions or {}
        self.calls=[]
    def get_author_works(self,key,**kwargs):
        self.calls.append(('listing',key,kwargs));return self.works
    def get_work_details(self,key,**kwargs):
        self.calls.append(('details',key,kwargs));return self.details.get(key,{})
    def get_editions(self,key,**kwargs):
        self.calls.append(('editions',key,kwargs));return self.editions.get(key,[])


class CatalogInspectionTests(unittest.TestCase):
    def setUp(self):
        self.engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(self.engine)
        self.s=Session(self.engine)
        self.a=Author(name='Modern Prolific Writer',normalized_name='Modern Prolific Writer',open_library_id='/authors/EXAMPLE')
        self.s.add(self.a);self.s.flush()
        self.s.add_all([Book(title='Loan',author=self.a.name,format='ebook'),AuthorCatalogBook(author_id=self.a.id,title='Existing',open_library_key='/works/EXISTING')]);self.s.commit()
        self.work={'key':'/works/OLD','title':'Old Book','revision':1}
        self.details={'/works/OLD':{'title':'Old Book','first_publish_year':2001,'languages':['/languages/eng']}}
    def tearDown(self):
        self.s.close();self.engine.dispose()
    def run_check(self,client,**kwargs):
        self.a.last_catalog_check=datetime.utcnow()-timedelta(days=8);self.s.commit()
        return fetch_author_catalog(self.a,self.s,only_recent=kwargs.pop('only_recent',True),recent_years=kwargs.pop('recent_years',1),ol_client=client,**kwargs)
    def test_repeat_skip_survives_new_session_and_new_work_is_discovered(self):
        self.run_check(FakeClient([self.work],self.details))
        aid=self.a.id;self.s.close();self.s=Session(self.engine);self.a=self.s.get(Author,aid)
        new={'key':'/works/NEW','title':'Latest Book','revision':1}
        client=FakeClient([self.work,new],{**self.details,'/works/NEW':{'title':'Latest Book','first_publish_year':datetime.utcnow().year,'languages':['/languages/eng']}})
        result=self.run_check(client)
        self.assertEqual(result['work_inspections_reused'],1)
        self.assertEqual(result['books_added'],1)
        self.assertFalse(any(kind=='details' and key=='/works/OLD' for kind,key,kw in client.calls))
        self.assertEqual(client.calls[0][2],{'limit':None,'fresh':True})
    def test_metadata_changes_do_not_reset_rejection(self):
        self.run_check(FakeClient([self.work],self.details))
        client=FakeClient([{**self.work,'revision':2}],{'/works/OLD':{'title':'Corrected New Book','first_publish_year':datetime.utcnow().year,'languages':['/languages/eng']}})
        result=self.run_check(client)
        self.assertEqual(result['books_added'],0)
        self.assertEqual(result['work_inspections_reused'],1)
        self.assertEqual([kind for kind,key,kw in client.calls],['listing'])

    def test_legacy_expiry_full_refresh_and_wider_window_never_reset_rejection(self):
        self.run_check(FakeClient([self.work],self.details))
        row=self.s.query(CatalogWorkInspection).one();row.retry_at=datetime.utcnow()-timedelta(days=1000);self.s.commit()
        for options in ({},{'force_refresh':True,'only_recent':False},{'recent_years':100}):
            client=FakeClient([self.work],self.details)
            result=self.run_check(client,**options)
            self.assertEqual(result['books_added'],0)
            self.assertEqual(result['work_inspections_reused'],1)
            self.assertEqual([kind for kind,key,kw in client.calls],['listing'])
        self.assertEqual(self.s.query(CatalogWorkInspection).count(),1)

    def test_unknown_dates_and_failed_responses_never_cached(self):
        client=FakeClient([self.work],{'/works/OLD':{'title':'Undated Book','languages':['/languages/eng']}})
        self.assertEqual(self.run_check(client)['books_added'],1)
        self.assertEqual(self.s.query(CatalogWorkInspection).count(),0)
        failed={'key':'/works/FAILED'}
        self.run_check(FakeClient([failed],{}))
        self.assertEqual(self.s.query(CatalogWorkInspection).count(),0)
        self.run_check(FakeClient([failed],{'/works/FAILED':{'title':'Foreign','languages':['/languages/fre']}}))
        self.assertEqual(self.s.query(CatalogWorkInspection).count(),0)
    def test_language_rejection_is_permanent_even_when_english_edition_appears(self):
        details={'/works/OLD':{'title':'Foreign','languages':['/languages/fre']}}
        french={'languages':['/languages/fre'],'publish_date':str(datetime.utcnow().year)}
        self.run_check(FakeClient([self.work],details,{'/works/OLD':[french]}))
        row=self.s.query(CatalogWorkInspection).one()
        self.assertEqual(row.reason,'non_english')
        self.assertEqual(row.retry_at,datetime.max)
        repeated=FakeClient([self.work],details,{'/works/OLD':[french]})
        self.assertEqual(self.run_check(repeated)['work_inspections_reused'],1)
        row.retry_at=datetime.utcnow()-timedelta(seconds=1);self.s.commit()
        editions=[french]*12+[{'languages':['/languages/eng'],'publish_date':str(datetime.utcnow().year)}]
        client=FakeClient([{**self.work,'revision':2}],details,{'/works/OLD':editions})
        self.assertEqual(self.run_check(client,force_refresh=True)['books_added'],0)
        self.assertEqual([kind for kind,key,kw in client.calls],['listing'])
        self.assertEqual(self.s.query(CatalogWorkInspection).count(),1)
    def test_truncated_language_results_are_not_remembered(self):
        details={'/works/OLD':{'title':'Foreign','languages':['/languages/fre']}}
        self.run_check(FakeClient([self.work],details,{'/works/OLD':[{'languages':['/languages/fre']}]*100}))
        self.assertEqual(self.s.query(CatalogWorkInspection).count(),0)

    def test_new_release_after_three_hundred_old_works_is_still_discovered(self):
        works=[{'key':f'/works/OLD{n}','revision':1} for n in range(300)]
        details={work['key']:{'title':f'Older Novel {n}','first_publish_year':2001} for n,work in enumerate(works)}
        self.run_check(FakeClient(works,details))
        new={'key':'/works/LATEST'}
        client=FakeClient([*works,new],{**details,new['key']:{'title':'Latest Release','first_publish_year':datetime.utcnow().year}})
        result=self.run_check(client)
        self.assertEqual(result['books_added'],1)
        self.assertEqual(result['work_inspections_reused'],300)
        self.assertEqual([key for kind,key,kw in client.calls if kind=='details'],['/works/LATEST'])

    def test_edition_date_fallback_is_also_permanent(self):
        details={'/works/OLD':{'title':'Old Edition','languages':['/languages/eng']}}
        editions={'/works/OLD':[{'publish_date':'2001','languages':['/languages/eng']}]}
        self.run_check(FakeClient([self.work],details,editions))
        row=self.s.query(CatalogWorkInspection).one()
        self.assertEqual(row.reason,'old_edition')
        self.assertEqual(row.retry_at,datetime.max)
