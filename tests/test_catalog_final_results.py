import unittest
from unittest.mock import patch
from datetime import datetime, timedelta
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Base, Author, AuthorCatalogBook, Book, Recommendation
from src.catalog import fetch_all_author_catalogs


class FinalCatalogResultsTests(unittest.TestCase):
    def test_fast_pass_reports_only_surviving_unread_new_books(self):
        engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(engine)
        with Session(engine) as session:
            author = Author(name='Writer', normalized_name='Writer',
                            last_catalog_check=datetime.utcnow()-timedelta(days=8))
            session.add(author)
            session.flush()
            session.add(Book(title='Read Book', author='Writer'))
            existing = AuthorCatalogBook(title='Existing', author_id=author.id)
            session.add(existing)
            session.add(Recommendation(title='Excluded', author='Writer', thumbs_down=True))
            session.commit()

            def fetch(*args, **kwargs):
                entries = [AuthorCatalogBook(title=t, author_id=author.id)
                           for t in ['New Book', 'Read Book', 'Foreign Book', 'Duplicate Book', 'Excluded']]
                session.add_all(entries)
                session.commit()
                kwargs['collect_new_or_updated_ids'].extend([b.id for b in entries] + [existing.id])
                return {'books_added': 5, 'books_updated': 1, 'added_books': [
                    {'title': b.title, 'author': 'Writer'} for b in entries]}

            def remove(title):
                session.query(AuthorCatalogBook).filter_by(title=title).delete()
                session.commit()

            with patch('src.language_evidence.CachedLanguageEvidence.codes', return_value={'eng'}), \
                 patch('src.catalog.fetch_author_catalog', side_effect=fetch), \
                 patch('src.catalog.remove_duplicate_titles', side_effect=lambda *a, **k: remove('Duplicate Book')), \
                 patch('src.catalog.cleanup_non_english_books'), \
                 patch('src.collection_cleanup.cleanup_collection_titles', return_value={'catalog_removed': 0, 'recommendations_removed': 0}), \
                 patch('src.personal_language_cleanup.run_personalized_language_cleanup', side_effect=lambda *a, **k: (remove('Foreign Book') or {'catalog_rows_deleted': 1, 'medium_count': 0, 'report_path': None})):
                result = fetch_all_author_catalogs(session, discovery_mode='search', only_recent=True)
            self.assertEqual(result['raw_books_added'], 5)
            self.assertEqual(result['total_books_added'], 1)
            self.assertEqual(result['filtered_books_added'], 4)
            self.assertEqual(result['added_books'], [{'title': 'New Book', 'author': 'Writer'}])
        engine.dispose()
