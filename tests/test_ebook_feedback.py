import json
import unittest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from src.models import Base, Author, AuthorCatalogBook, Book, Recommendation, LibraryActivity
from src.library_activity import work_key
from src.ebook_feedback import build_ebook_feedback, apply_ebook_feedback
from src.preference_scoring import build_preference_profile, score_catalog_item
from src.recommend import recommend_new_books, recommend_audiobooks

GARDEN = 'Gardeners restore glasshouses growing orchids seedlings moss ferns beneath a copper dome'
SEA = 'Sailing ocean sailors captain ship storms navigation island voyage harbor fishing adventures'


class EbookFeedbackTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine)
        self.session = Session(self.engine)

    def tearDown(self):
        self.session.close()
        self.engine.dispose()

    def example(self, title, author, description, label='pass', **flags):
        a = Author(name=author, normalized_name=author)
        self.session.add(a)
        self.session.flush()
        self.session.add(AuthorCatalogBook(author_id=a.id, title=title, description=description))
        self.session.add(Recommendation(title=title, author=author, format='ebook',
                                       thumbs_up=label == 'saved', thumbs_down=label == 'pass', **flags))
        self.session.commit()

    def score(self, title='Fresh story', description=GARDEN, author='New Writer', series='', baseline=None):
        item = AuthorCatalogBook(title=title, description=description, series_name=series)
        baseline = baseline or score_catalog_item(build_preference_profile(self.session), item, 1)
        return apply_ebook_feedback(build_ebook_feedback(self.session), {
            'title': title, 'author': author, 'description': description, 'series': series,
        }, baseline)

    def test_repeated_passes_demote_similar_content_without_punishing_other_topics(self):
        self.example('Voyage one', 'A', SEA)
        before = self.score(description=SEA)
        self.assertEqual(before['feedback']['pass_penalty'], 0)
        self.example('Voyage two', 'B', SEA)
        after = self.score(description=SEA)
        unrelated = self.score(description=GARDEN)
        self.assertLess(after['match_score'], after['baseline_match_score'])
        self.assertEqual(unrelated['match_score'], unrelated['baseline_match_score'])
        self.assertIn('Voyage one', after['score_reason'])
        self.assertNotEqual(after['interest_tier'], 'batch')

    def test_positive_choices_counter_similar_passes_and_cannot_match_themselves(self):
        for n in range(3):
            self.example(f'Passed {n}', f'Negative {n}', GARDEN)
        negative_only = self.score()
        for n in range(3):
            self.example(f'Saved {n}', f'Positive {n}', GARDEN, label='saved')
        balanced = self.score()
        self.assertGreater(balanced['match_score'], negative_only['match_score'])
        self.assertLessEqual(balanced['feedback']['adjustment'], 8)
        self.assertNotIn('Saved 0', [m['title'] for m in self.score(title='Saved 0', author='Positive 0')['feedback']['positive_matches']])

    def test_confirmed_holds_help_but_pending_requests_do_not(self):
        key = work_key('Chosen book', 'Selected Writer')
        payload = json.dumps(dict(title='Chosen book', author='Selected Writer', description=GARDEN))
        row = LibraryActivity(title_key=key[0], author_key=key[1], format='ebook',
                              action='hold', status='requested', library_name='Library', payload=payload)
        self.session.add(row)
        self.session.commit()
        self.assertEqual(self.score()['feedback']['selection_bonus'], 0)
        row.status = 'confirmed'
        self.session.commit()
        self.assertGreater(self.score()['feedback']['selection_bonus'], 0)

    def test_sparse_metadata_and_technical_passes_do_not_demote(self):
        self.example('Foreign', 'A', GARDEN, non_english=True)
        self.example('Duplicate', 'B', GARDEN, duplicate=True)
        self.example('Read before', 'C', GARDEN, already_read=True)
        self.assertEqual(self.score()['feedback']['pass_penalty'], 0)
        self.example('Passed one', 'D', GARDEN)
        self.example('Passed two', 'E', GARDEN)
        sparse = self.score(title=GARDEN, description='')
        self.assertEqual(sparse['feedback']['pass_penalty'], 0)
        self.assertEqual(sparse['match_score'], sparse['baseline_match_score'])
        product = self.score(title='Greenhouse repair workbook')
        self.assertEqual(product['interest_tier'], 'batch')
        self.assertNotIn('feedback', product)

    def test_recommendations_use_full_descriptions_and_leave_audiobooks_unchanged(self):
        self.example('Passed one', 'A', SEA)
        self.example('Passed two', 'B', SEA)
        author = Author(name='Known Writer', normalized_name='Known Writer')
        self.session.add(author)
        self.session.flush()
        self.session.add(Book(title='Earlier story', author=author.name, format='audiobook'))
        candidate = AuthorCatalogBook(author_id=author.id, title='Ocean story',
                                      description=' '.join(['the'] * 150) + ' ' + SEA,
                                      format_available='both')
        self.session.add(candidate)
        self.session.commit()
        ebooks = [r for group in recommend_new_books(self.session).values() for r in group]
        result = next(r for r in ebooks if r['title'] == candidate.title)
        self.assertLess(result['match_score'], result['baseline_match_score'])
        self.assertIn('resembles several', result['reason'])
        audio = next(r for r in recommend_audiobooks(self.session) if r['title'] == candidate.title)
        self.assertNotIn('feedback', audio)
        self.assertFalse(self.session.dirty)

    def test_held_out_save_is_removed_from_baseline_as_well_as_feedback(self):
        self.example('Sailing ocean captain', 'A', SEA, label='saved')
        key = work_key('Sailing ocean captain', 'A')
        withheld = build_preference_profile(self.session, exclude_saved_keys={key})
        self.assertFalse(withheld.saved_title_tokens)
        self.assertNotIn(key, build_ebook_feedback(self.session).without({key}).examples)

    def test_reading_history_is_not_rewarded_twice(self):
        author = Author(name='Known Writer', normalized_name='Known Writer')
        self.session.add(author)
        self.session.flush()
        book = Book(title='Earlier story', author=author.name, format='ebook')
        self.session.add(book)
        self.session.flush()
        self.session.add(AuthorCatalogBook(author_id=author.id, title=book.title,
                                          description=GARDEN, is_read=True, matched_book_id=book.id))
        self.session.commit()
        result = self.score()
        self.assertEqual(result['match_score'], result['baseline_match_score'])

    def test_evaluation_withholds_choices_and_does_not_change_feedback(self):
        from scripts.evaluate_ebook_feedback import evaluate
        for n in range(5):
            self.example(f'Choice {n}', f'Positive {n}', GARDEN, label='saved')
            self.example(f'Pass {n}', f'Negative {n}', SEA)
        before = [(r.title, r.thumbs_up, r.thumbs_down) for r in self.session.query(Recommendation)]
        result = evaluate(self.session)
        self.assertTrue(result['available'])
        self.assertEqual(result['positive_titles'], 5)
        self.assertEqual(result['passed_titles'], 5)
        self.assertEqual(result['comparisons'], 5)
        self.assertEqual(before, [(r.title, r.thumbs_up, r.thumbs_down) for r in self.session.query(Recommendation)])
        self.assertFalse(self.session.dirty)
