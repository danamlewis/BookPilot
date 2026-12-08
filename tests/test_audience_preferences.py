import unittest
from unittest.mock import patch
from datetime import datetime, timedelta
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from src.audience_preferences import apply_report_exclusions, book_is_excluded, excluded_catalog_ids, load_policy
from src.catalog import fetch_author_catalog, finalize_catalog_additions
from src.models import Base, Author, AuthorCatalogBook, Book, Recommendation
from src.recommend import recommend_audiobooks, recommend_new_books


class AudiencePreferenceTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine)
        self.session = Session(self.engine)
        self.author = Author(name='Writer', normalized_name='Writer', open_library_id='/authors/OL123A', last_catalog_check=datetime.utcnow()-timedelta(days=8))
        self.session.add(self.author)
        self.session.flush()
        self.session.add_all([Book(title='Earlier Book', author='Writer', format='ebook'), Book(title='Earlier Audio', author='Writer', format='audiobook')])
        self.session.commit()

    def tearDown(self):
        self.session.close()
        self.engine.dispose()

    def approve(self):
        return apply_report_exclusions(self.session, {
            'books': [{'author':'Writer', 'title':'Reviewed Conflict', 'audience':'mixed'}],
            'series': []}, audiences=['juvenile', 'young_adult'])

    def test_approval_preserves_history_and_passes_both_formats(self):
        self.session.add_all([Recommendation(author='Writer',title='Reviewed Conflict',format=f,thumbs_up=True) for f in ('ebook','audiobook')])
        self.session.commit()
        receipt = self.approve()
        self.session.commit()
        self.assertEqual(receipt['feedback_rows_changed'], 2)
        self.assertEqual(self.session.query(Book).count(), 2)
        self.assertTrue(all(r.thumbs_down and not r.thumbs_up and not r.already_read for r in self.session.query(Recommendation)))
        self.assertEqual(self.approve()['feedback_rows_changed'], 0)

    def test_future_both_formats_exclude_audiences_and_explicit_conflict(self):
        titles = [('Junior', 'Juvenile Fiction'), ('Teen', 'Young Adult Fiction'),
                  ('Reviewed Conflict', None), ('New Conflict', 'Juvenile Fiction, Young Adult Fiction'), ('Adult', 'Adult Fiction'), ('Unknown', None)]
        self.session.add_all([AuthorCatalogBook(author_id=self.author.id, title=t, categories=c, is_read=False) for t,c in titles])
        self.session.commit()
        self.approve()
        self.session.commit()
        expected = {'New Conflict', 'Adult', 'Unknown'}
        self.assertEqual({r['title'] for r in recommend_audiobooks(self.session)}, expected)
        self.assertEqual({r['title'] for group in recommend_new_books(self.session).values() for r in group}, expected)
        self.assertEqual(self.session.query(AuthorCatalogBook).count(), 6)

    def test_no_policy_leaves_catalog_unchanged(self):
        row = AuthorCatalogBook(author_id=self.author.id,title='Junior',categories='Juvenile Fiction',is_read=False)
        self.session.add(row); self.session.commit()
        self.assertEqual(excluded_catalog_ids(self.session), set())
        self.assertIn('Junior', {r['title'] for group in recommend_new_books(self.session).values() for r in group})

    def test_ignored_series_is_author_scoped_and_blocks_metadata_poor_new_volume(self):
        apply_report_exclusions(self.session, {'books': [], 'series': [dict(author='Writer', series='Junior Club', audience='juvenile')]}, audiences=['juvenile'])
        self.session.commit()
        policy = load_policy(self.session)
        candidate = dict(author='Writer', title='New Volume', series_name='Junior Club')
        self.assertTrue(book_is_excluded(candidate, policy))
        self.assertFalse(book_is_excluded({**candidate, 'author':'Another Writer'}, policy))

    def test_future_catalog_check_rejects_juvenile_discovery(self):
        from tests.test_recent_author_search import ExperimentalDiscoveryPipelineTests
        fixture = ExperimentalDiscoveryPipelineTests()
        client, request = fixture.client()
        def responses(endpoint, params=None, fresh=False):
            result = request(endpoint, params, fresh)
            if endpoint == '/works/OL2W.json':
                result['subjects'] = ['Juvenile Fiction']
            return result
        self.approve(); self.session.commit()
        with patch.object(client, '_request', side_effect=responses):
            result = fetch_author_catalog(self.author, self.session, only_recent=True, discovery_mode='search', ol_client=client)
        self.assertEqual(result['books_added'], 0)
        self.assertEqual(self.session.query(AuthorCatalogBook).count(), 0)

    def test_final_update_summary_omits_audience_exclusions(self):
        row = AuthorCatalogBook(author_id=self.author.id,title='Junior',categories='Juvenile Fiction',is_read=False)
        self.session.add(row); self.session.commit()
        self.approve(); self.session.commit()
        results = {'total_books_added': 1}
        with patch('src.language_evidence.CachedLanguageEvidence.codes', return_value={'eng'}):
            finalize_catalog_additions(self.session, results, [row.id])
        self.assertEqual(results['added_books'], [])
        self.assertEqual(results['total_books_added'], 0)


if __name__ == '__main__':
    unittest.main()
