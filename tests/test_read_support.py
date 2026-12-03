import unittest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Base, Author, AuthorCatalogBook, Book, Recommendation, LibraryActivity
from src.library_activity import work_key
from src.read_support import attach_read_support, attach_synopsis_recommendations, assess, build_data

class ReadSupportTests(unittest.TestCase):
    def test_support_is_specific_to_reads_and_preserves_scores(self):
        engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(engine)
        with Session(engine) as s:
            a=Author(name='Writer',normalized_name='Writer');other=Author(name='Other',normalized_name='Other');s.add_all([a,other]);s.flush()
            s.add(Book(title='Anchor',author='Writer',format='audiobook'))
            desc='Botanists restore rare orchids under a glass dome beside a disused tram station.'
            s.add_all([
                AuthorCatalogBook(author_id=a.id,title='Anchor',series_name='Known',description=desc),
                AuthorCatalogBook(author_id=a.id,title='Next',series_name='Known'),
                AuthorCatalogBook(author_id=a.id,title='Similar',description=desc),
                AuthorCatalogBook(author_id=a.id,title='Unfamiliar',series_name='New'),
                AuthorCatalogBook(author_id=a.id,title='No metadata'),
                AuthorCatalogBook(author_id=other.id,title='Other similar',description=desc),
                AuthorCatalogBook(author_id=a.id,title='Saved only',series_name='Saved series'),
                AuthorCatalogBook(author_id=a.id,title='Saved sequel',series_name='Saved series')])
            s.add(Recommendation(title='Saved only',author='Writer',format='ebook',thumbs_up=True));s.flush()
            recs=[dict(title=t,author='Other' if t=='Other similar' else 'Writer',match_score=41) for t in ['Anchor','Next','Similar','Unfamiliar','No metadata','Other similar','Saved sequel']]
            attach_read_support(s,recs)
            self.assertEqual([r['read_support']['supported'] for r in recs],[False,True,True,False,False,False,False])
            self.assertIn('Anchor',recs[1]['read_support']['reason']);self.assertIn('Anchor',recs[2]['read_support']['reason'])
            self.assertTrue(all(r['match_score']==41 for r in recs))
        engine.dispose()


class SynopsisRecommendationTests(unittest.TestCase):
    description = 'Botanists restore rare orchids under a glass dome beside a disused tram station.'

    def setUp(self):
        self.engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine)
        self.session = Session(self.engine)
        self.author = Author(name='Mara Vale',normalized_name='Mara Vale')
        self.session.add(self.author)
        self.session.flush()
        self.anchor = AuthorCatalogBook(author_id=self.author.id,title='Across the Valley',description=self.description)
        self.saved = AuthorCatalogBook(author_id=self.author.id,title='The Rescue Route',description=self.description)
        self.candidate = AuthorCatalogBook(author_id=self.author.id,title='At First Light')
        self.session.add_all([self.anchor,self.saved,self.candidate,
            Book(title=self.anchor.title,author=self.author.name,format='ebook'),
            Recommendation(title=self.saved.title,author=self.author.name,format='ebook',thumbs_up=True)])
        self.session.commit()

    def tearDown(self):
        self.session.close()
        self.engine.dispose()

    def research(self, **changes):
        return {**dict(catalog_id=self.candidate.id,title=self.candidate.title,author=self.author.name,
                       status='synopsis',description=self.description,story='An orchid conservatory.'),**changes}

    def evidence(self, book=None, **kwargs):
        books = [book or self.research()]
        attach_synopsis_recommendations(self.session,books,**kwargs)
        return books[0]['recommendation']

    def test_accepted_full_synopsis_connects_to_reads_and_saves_without_writes(self):
        data = build_data(self.session)
        _,identity,metadata,*_ = data
        before = dict(metadata[identity(self.candidate.title,self.author.name)])
        result = self.evidence(evidence_data=data)
        self.assertTrue(result['supported'])
        self.assertEqual(result['read_matches'][0]['title'],self.anchor.title)
        self.assertEqual(result['saved_matches'][0]['title'],self.saved.title)
        self.assertIn('completed read',result['reason'])
        self.assertIn('saved choice',result['reason'])
        self.assertIn('orchids',result['read_matches'][0]['shared_terms'])
        self.assertEqual(metadata[identity(self.candidate.title,self.author.name)],before)
        self.assertIsNone(self.candidate.description)
        self.assertFalse(self.session.dirty)

    def test_unresolved_and_short_descriptions_do_not_invent_content_support(self):
        unresolved = self.research()
        unresolved.update(status='unresolved')
        result = self.evidence(unresolved)
        self.assertFalse(result['supported'])
        self.assertIn('No verified synopsis',result['reason'])
        short = self.research()
        short.update(description='A pilot rescues families.',story='A pilot rescues families.')
        result = self.evidence(short)
        self.assertFalse(result['supported'])
        self.assertIn('too brief',result['reason'])

    def test_saved_choices_cannot_match_themselves_or_technical_exclusions(self):
        self.session.query(Recommendation).update({Recommendation.non_english:True})
        self.session.add(Recommendation(title=self.candidate.title,author=self.author.name,format='ebook',thumbs_up=True))
        self.candidate.description = self.description
        self.session.commit()
        result = self.evidence()
        self.assertEqual(result['saved_matches'],[])
        self.assertTrue(result['read_matches'])

    def test_pending_handoffs_and_conflicting_feedback_are_not_saved_evidence(self):
        key = work_key(self.saved.title,self.author.name)
        activity = LibraryActivity(title_key=key[0],author_key=key[1],format='ebook',
                                   action='hold',status='requested',library_name='Example Library',payload='{}')
        self.session.add(activity)
        self.session.commit()
        self.assertEqual(self.evidence()['saved_matches'],[])
        activity.previously_saved = True
        self.session.commit()
        self.assertTrue(self.evidence()['saved_matches'])
        activity.previously_saved = False
        activity.status = 'confirmed'
        self.session.commit()
        self.assertTrue(self.evidence()['saved_matches'])
        self.session.add(Recommendation(title=self.saved.title,author=self.author.name,format='audiobook',thumbs_down=True))
        self.session.commit()
        self.assertEqual(self.evidence()['saved_matches'],[])

    def test_other_authors_and_changed_catalog_identity_cannot_support_candidate(self):
        self.anchor.description = ''
        self.saved.description = ''
        other = Author(name='Nell Rowan',normalized_name='Nell Rowan')
        self.session.add(other)
        self.session.flush()
        self.session.add_all([Book(title='Another Rescue',author=other.name,format='ebook'),
            AuthorCatalogBook(author_id=other.id,title='Another Rescue',description=self.description)])
        self.session.commit()
        result = self.evidence()
        self.assertFalse(result['supported'])
        self.assertIn('need more descriptive metadata',result['reason'])
        changed = self.research()
        changed['title'] = 'Outdated Catalog Title'
        result = self.evidence(changed)
        self.assertFalse(result['supported'])
        self.assertIn('no longer matches',result['reason'])

    def test_catalog_series_can_support_sparse_candidate_but_provider_group_cannot(self):
        self.anchor.series_name = 'Valley Rescues'
        self.candidate.series_name = 'Valley Rescues'
        self.session.commit()
        row = self.research()
        row.update(status='unresolved',description='',story='')
        result = self.evidence(row)
        self.assertTrue(result['supported'])
        self.assertEqual(result['same_series_reads'],[self.anchor.title])
        self.assertFalse(result['usable'])
        self.candidate.series_name = None
        self.session.commit()
        row['group'] = 'Valley Rescues'
        result = self.evidence(row)
        self.assertFalse(result['supported'])

    def test_title_words_cannot_create_a_content_match(self):
        item = dict(title='Pilots Rescue Stranded Families',tokens={'pilots','rescue','stranded','families'},usable=False,series_name='')
        history = [dict(title='An Earlier Rescue',tokens=item['tokens'],usable=True,series_name='')]
        self.assertEqual(assess(item,history)['content_matches'],[])
        self.candidate.title = 'Pilots Rescue Stranded Families'
        self.candidate.description = 'Sailing ocean captains navigate islands during storms aboard vessels on distant seas.'
        self.session.commit()
        recs = [dict(title=self.candidate.title,author=self.author.name)]
        attach_read_support(self.session,recs)
        self.assertFalse(recs[0]['read_support']['supported'])

if __name__=='__main__':unittest.main()
