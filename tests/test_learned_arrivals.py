"""Production integration for learned new-author arrival ordering."""
import json
import unittest

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from src.arrival_preferences import LegacyArrivalProfile, build_arrival_preferences
from src.library_arrivals import normalize_item, ranked_arrivals
from src.models import Base, Author, AuthorCatalogBook, ArrivalItem, ArrivalSource, Book, Recommendation
from tests.test_library_arrivals import media


GARDEN = 'garden flowers planting soil seeds greenhouse orchard cultivation seasonal vegetables'
SPACE = 'space planets rockets astronaut galaxy orbit spacecraft alien stars mission'


class LearnedArrivalIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.media_id = 0
        self.engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine)
        self.session = Session(self.engine)
        self.source = ArrivalSource(name='Test Library', url='https://examplelibrary.overdrive.com/search',
                                    genre='Fiction', format='ebook')
        self.session.add(self.source)
        self.session.flush()

    def tearDown(self):
        self.session.close()
        self.engine.dispose()

    def train(self, count=5):
        for n in range(count):
            for label, text in (('saved', GARDEN), ('pass', SPACE)):
                author = f'Fictional {label} Writer {n}'
                title = f'{label} title {n}'
                a = Author(name=author, normalized_name=author)
                self.session.add(a)
                self.session.flush()
                self.session.add(AuthorCatalogBook(author_id=a.id, title=title, description=text))
                self.session.add(Recommendation(title=title, author=author, format='ebook',
                    thumbs_up=label=='saved', thumbs_down=label=='pass'))

    def arrival(self, title, description, author='Mira Calder'):
        self.media_id += 1
        item = normalize_item(media(str(self.media_id), title=title, author=author, kind='ebook',
                                    description=description), 'examplelibrary.overdrive.com')
        self.session.add(ArrivalItem(source_id=self.source.id, media_id=title, payload=json.dumps(item)))
        return item

    def test_new_author_uses_learned_score_and_preserves_full_previous_ranking(self):
        self.train()
        garden = self.arrival('An orchard discovery', GARDEN)
        self.arrival('A distant galaxy', SPACE, author='Orin Vale')
        self.session.commit()
        diagnostics = {}
        result = {item['title']:item for item in ranked_arrivals(self.session, diagnostics)}
        selected = result[garden['title']]
        passed = result['A distant galaxy']
        self.assertIsNotNone(selected['learned_ranking'])
        self.assertGreater(selected['experimental_score'], passed['experimental_score'])
        self.assertGreater(selected['experimental_score'], selected['score'])
        self.assertLess(passed['experimental_score'], passed['score'])
        self.assertEqual(selected['bucket'], 'review')
        profile = build_arrival_preferences(self.session)
        old, topic, _, count = LegacyArrivalProfile(self.session).assess(garden)
        previous = profile.assess(garden, old, topic, familiar=bool(count))['score']
        self.assertEqual(selected['previous_score'], previous)
        self.assertTrue(diagnostics['discovery_ranking']['available'])
        self.assertFalse(self.session.dirty)

    def test_known_authors_and_sparse_metadata_keep_existing_ranking(self):
        self.train()
        self.session.add(Book(title='Earlier voyage', author='Celia Moss', format='ebook'))
        self.arrival('A familiar discovery', GARDEN, author='Celia Moss')
        self.arrival('A sparse discovery', 'Brief preview')
        self.session.commit()
        for item in ranked_arrivals(self.session):
            self.assertIsNone(item['learned_ranking'])
            self.assertEqual(item['score'], item['previous_score'])
            self.assertEqual(item['experimental_score'], item['score'])

    def test_insufficient_explicit_feedback_keeps_conservative_fallback(self):
        self.train(count=1)
        self.arrival('An orchard discovery', GARDEN)
        self.session.commit()
        diagnostics = {}
        item = ranked_arrivals(self.session, diagnostics)[0]
        self.assertEqual(item['score'], item['previous_score'])
        self.assertEqual(item['experimental_score'], item['score'])
        self.assertIsNone(item['learned_ranking'])
        self.assertFalse(diagnostics['discovery_ranking']['available'])
