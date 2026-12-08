import unittest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Base, Author, AuthorCatalogBook, Book
from src.catalog import match_catalog_to_history

class CatalogHistoryMatchingTests(unittest.TestCase):
    def test_punctuation_and_article_variants_match_history(self):
        engine = create_engine("sqlite:///:memory:")
        Base.metadata.create_all(engine)
        with Session(engine) as session:
            author = Author(name="Example Writer", normalized_name="Example Writer")
            read = Book(title="The Traveler's Mission", author=author.name, format="ebook")
            session.add_all([author, read])
            session.flush()
            catalog = AuthorCatalogBook(author_id=author.id, title="Travelers Mission")
            session.add(catalog)
            match_catalog_to_history(author, session, books_to_match=[catalog])
            self.assertTrue(catalog.is_read)
            self.assertEqual(catalog.matched_book_id, read.id)
