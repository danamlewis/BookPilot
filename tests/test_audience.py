import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from src.audience import detect_book_audience, detect_catalog_audiences, series_identity
from scripts.audit_catalog_audiences import audit, render_report


def book(id=1, author='Example Author', title='Example', **fields):
    return dict(id=id, author=author, title=title, **fields)


class AudienceTests(unittest.TestCase):
    def test_explicit_categories_separate_ya_from_juvenile(self):
        for category, expected in [('Juvenile Fiction', 'juvenile'),
                                   ("Children's stories, American", 'juvenile'),
                                   ('Young Adult Fiction', 'young_adult'),
                                   ('Adult Fiction', 'adult'),
                                   ('Fiction, Blind children', 'unknown')]:
            with self.subTest(category=category):
                self.assertEqual(detect_book_audience(book(categories=category))['audience'], expected)

    def test_conflicting_categories_require_review(self):
        result = detect_book_audience(book(categories='Juvenile Fiction, Young Adult Fiction'))
        self.assertEqual((result['audience'], result['confidence']), ('mixed', 'review'))

    def test_characters_settings_author_bios_are_not_audience(self):
        for description in ['A mother searches for her missing children.',
                            'A grade 3 teacher investigates a murder.',
                            'The picture story of an adult career.',
                            'A fourteen-year-old heroine faces danger.',
                            "From an author of children's books comes a thriller.",
                            "For fans of children's novels, this adult mystery is surprising."]:
            with self.subTest(description=description):
                self.assertEqual(detect_book_audience(book(description=description))['audience'], 'unknown')
        self.assertEqual(detect_book_audience(book(title="Lantern Lore: Mira Fenwick and Her Children's Books"))['audience'], 'unknown')
        self.assertEqual(detect_book_audience(book(title='The Kids Next Door'))['audience'], 'unknown')
        self.assertEqual(detect_book_audience(book(title='Patchwork Mittens for Kids'))['audience'], 'unknown')

    def test_bounded_reader_age_ranges(self):
        for text, expected in [('For ages 6-9', 'juvenile'), ('Children ages 4 to 8', 'juvenile'),
                               ('Recommended for ages 13–18', 'young_adult'),
                               ('For ages 8-16', 'mixed'), ('For ages 18-99', 'unknown')]:
            with self.subTest(text=text):
                self.assertEqual(detect_book_audience(book(description=text))['audience'], expected)

    def test_explicit_audience_and_html(self):
        self.assertEqual(detect_book_audience(book(description='An illustrated picture book for children.'))['audience'], 'juvenile')
        self.assertEqual(detect_book_audience(book(description='<p>Written for <b>teenagers</b>.</p>'))['audience'], 'young_adult')

    @patch('src.audience.SERIES_REFERENCES', (
        dict(author='Example Childrens Writer',series='Garden Club Kids',audience='juvenile',
             aliases=('Garden Club Kids',),titles=('Missing Mailbox','Garden Song'),source='https://example.org/garden'),
        dict(author='Example Food Writer',series='Sweet Summer',audience='juvenile',
             aliases=('Sweet Summer',),titles=('Cupcake Summer',),source='https://example.org/summer'),
        dict(author='Example Teen Writer',series='Skyward Trail',audience='young_adult',
             aliases=('Skyward Trail','Skyward Trail Series'),titles=('Skyward Hero',),source='https://example.org/skyward'),
    ))
    def test_verified_series_author_scoped_and_ya_override(self):
        row = book(author='Example Childrens Writer', title='Missing Mailbox (Garden Club Kids)')
        self.assertEqual(detect_book_audience(row)['audience'], 'juvenile')
        self.assertEqual(series_identity(row)[0], 'Garden Club Kids')
        self.assertEqual(detect_book_audience(book(author='Example Childrens Writer', title='Garden Song'))['audience'], 'juvenile')
        self.assertEqual(detect_book_audience(book(author='Example Food Writer', title='Cupcake Summer'))['audience'], 'juvenile')
        row = book(author='Example Teen Writer', title='Skyward Hero (Skyward Trail Series Book 3)', categories='Juvenile Fiction')
        self.assertEqual(detect_book_audience(row)['audience'], 'young_adult')
        self.assertEqual(detect_book_audience(book(title='Skyward Hero', author='Another Author'))['audience'], 'unknown')
        self.assertEqual(detect_book_audience(book(author='Example Childrens Writer', description='Readers of Garden Club Kids will enjoy this romance.'))['audience'], 'unknown')

    def test_series_inference_does_not_modify_input(self):
        source = [book(1, title='First', series_name='My Series', categories='Juvenile Fiction'),
                  book(2, title='Second', series_name='My Series', categories='Middle Grade'),
                  book(3, title='Third', series_name='My Series')]
        rows, series = detect_catalog_audiences(source)
        self.assertEqual((rows[2]['audience'], rows[2]['confidence']), ('juvenile', 'medium'))
        self.assertNotIn('audience', source[2])
        self.assertEqual(series[0]['evidence_book_ids'], [1, 2])

    def test_single_labeled_volume_does_not_label_siblings(self):
        rows, series = detect_catalog_audiences([
            book(1, title='First', series_name='My Series', categories='Juvenile Fiction'),
            book(2, title='Second', series_name='My Series')])
        self.assertEqual(rows[1]['audience'], 'unknown')
        self.assertEqual(series[0]['confidence'], 'review')

    def test_duplicate_editions_do_not_create_consensus(self):
        rows, _ = detect_catalog_audiences([
            book(1, title='First!', series_name='My Series', categories='Juvenile Fiction'),
            book(2, title='FIRST', series_name='My Series', categories='Juvenile Fiction'),
            book(3, title='Second', series_name='My Series')])
        self.assertEqual(rows[2]['audience'], 'unknown')

    def test_mixed_series_and_other_authors_block_inference(self):
        rows, series = detect_catalog_audiences([
            book(1, title='First', series_name='Same', categories='Juvenile Fiction'),
            book(2, title='Second', series_name='Same', categories='Young Adult Fiction'),
            book(3, title='Third', series_name='Same'),
            book(4, title='Fourth', series_name='Same', author='Other Author')])
        self.assertEqual(rows[2]['audience'], 'unknown')
        self.assertEqual(rows[3]['audience'], 'unknown')
        self.assertEqual(series[0]['audience'], 'mixed')

    def test_legacy_author_scan_uses_shared_detector_and_read_siblings(self):
        from sqlalchemy import create_engine
        from sqlalchemy.orm import Session
        from src.models import Base, Author, AuthorCatalogBook
        from scripts.detect_childrens_books import analyze_author_childrens_books
        engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(engine)
        with Session(engine) as session:
            author = Author(name='Example Author', normalized_name='example author')
            session.add(author)
            session.flush()
            session.add_all([
                AuthorCatalogBook(author_id=author.id, title='One', series_name='Series', categories='Juvenile Fiction', is_read=True),
                AuthorCatalogBook(author_id=author.id, title='Two', series_name='Series', categories='Juvenile Fiction', is_read=True),
                AuthorCatalogBook(author_id=author.id, title='Three', series_name='Series', is_read=False),
                AuthorCatalogBook(author_id=author.id, title='Teen Novel', categories='Young Adult Fiction', is_read=False)])
            session.commit()
            result = analyze_author_childrens_books(author, session)
            self.assertEqual([r['catalog_book'].title for r in result['childrens_books']], ['Three'])
            self.assertFalse(session.dirty)
            self.assertFalse(session.deleted)
        engine.dispose()

    def test_title_annotation_requires_position(self):
        self.assertEqual(series_identity(book(title='Title (My Series Book #2)')), ('My Series', 'title_annotation'))
        self.assertEqual(series_identity(book(title='Title (A Novel)')), (None, None))

    def test_audit_is_read_only_and_html_escaped(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'catalog.db'
            from contextlib import closing
            with closing(sqlite3.connect(path)) as db:
                db.executescript('''CREATE TABLE authors(id INTEGER, name TEXT);
                CREATE TABLE author_catalog_books(id INTEGER, author_id INTEGER, title TEXT,
                series_name TEXT, categories TEXT, description TEXT, publication_date TEXT, is_read INTEGER);
                INSERT INTO authors VALUES(1, 'Author');
                INSERT INTO author_catalog_books VALUES(1,1,'<script>oops</script>',NULL,'Juvenile Fiction',NULL,NULL,0);''')
            before = path.read_bytes()
            report = audit(path)
            self.assertEqual(path.read_bytes(), before)
            self.assertEqual(report['summary']['audience_counts'], {'juvenile': 1})
            html = render_report(report)
            self.assertIn('&lt;script&gt;', html)
            self.assertNotIn('<script>', html)


if __name__ == '__main__':
    unittest.main()
