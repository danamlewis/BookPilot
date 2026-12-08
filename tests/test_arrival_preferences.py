"""Behavior checks for conservative, local arrival feedback."""
import json
import tempfile
import unittest
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from src.arrival_preferences import LegacyArrivalProfile, build_arrival_preferences, evaluate_arrival_preferences
from src.library_activity import author_key, work_key
from src.library_arrivals import normalize_item, ranked_arrivals
from tests.test_library_arrivals import media
from src.models import Author, AuthorCatalogBook, ArrivalItem, ArrivalSource, LibraryActivity, Book, Recommendation, get_session, init_db

GARDEN = 'Gardeners restore glasshouses growing orchids seedlings moss ferns beneath a copper dome'
SEA = 'Sailing ocean sailors captain ship storms navigation island voyage harbor fishing adventures'


class ArrivalPreferenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = init_db(str(Path(self.tmp.name)/'test.db'))
        self.session = get_session(self.engine)

    def tearDown(self):
        self.session.close()
        self.engine.dispose()
        self.tmp.cleanup()

    def example(self, title, author, description=GARDEN, label='saved', **flags):
        a = self.session.query(Author).filter_by(name=author).first()
        if not a:
            a = Author(name=author, normalized_name=author)
            self.session.add(a)
            self.session.flush()
        book = None
        if label == 'read':
            book = Book(title=title, author=author, format='ebook')
            self.session.add(book)
            self.session.flush()
        else:
            self.session.add(Recommendation(title=title, author=author, format='ebook',
                                           thumbs_up=label=='saved', thumbs_down=label=='pass', **flags))
        self.session.add(AuthorCatalogBook(author_id=a.id, title=title, description=description,
                                          is_read=label=='read', matched_book_id=book.id if book else None))
        self.session.commit()

    def candidate(self, description=GARDEN, title='Fresh discovery', author='New Writer'):
        return dict(title=title, author=author, description=description, categories=['Historical Fiction'])

    def test_indexed_matching_equals_exhaustive_matching(self):
        self.example('A choice', 'Selected Writer')
        self.example('A voyage', 'Sailing Writer', SEA, label='pass')
        self.example('Another choice', 'Second Writer', label='pass')
        profile = build_arrival_preferences(self.session)
        for description in (GARDEN, SEA, GARDEN + ' ' + SEA, 'A short description'):
            item = self.candidate(description)
            indexed = profile.assess(item, 25)
            index = profile.examples_by_token
            from src.arrival_preferences import features
            tokens, _ = features(item)
            # Force all examples into the candidate set, reproducing the old scan.
            profile.examples_by_token = {token:set(profile.examples) for token in tokens}
            exhaustive = profile.assess(item, 25)
            profile.examples_by_token = index
            self.assertEqual(indexed, exhaustive)

    def test_saved_metadata_without_catalog_foreign_key_boosts_other_authors(self):
        self.example('A choice', 'Selected Writer')
        profile = build_arrival_preferences(self.session)
        result = profile.assess(self.candidate(), 25)
        self.assertGreater(result['score'], 25)
        self.assertTrue(result['has_positive_match'])
        self.assertEqual(result['positive_matches'][0]['title'], 'A choice')
        self.assertEqual(profile.assess(self.candidate(SEA),25)['score'],25)

    def test_read_descriptions_break_familiar_author_ties(self):
        self.example('Earlier book', 'Known Writer', label='read')
        profile = build_arrival_preferences(self.session)
        aligned = profile.assess(self.candidate(author='Known Writer'),82,familiar=True)
        different = profile.assess(self.candidate(SEA,author='Known Writer'),82,familiar=True)
        self.assertGreater(aligned['score'],different['score'])

    def test_requires_distinct_repeated_passes_and_never_self_matches(self):
        self.example('Pass one', 'Writer A', label='pass')
        self.session.add(Recommendation(title='Pass one', author='Writer A', format='audiobook', thumbs_down=True))
        self.session.commit()
        profile = build_arrival_preferences(self.session)
        self.assertEqual(profile.summary['pass_examples'],1)
        self.assertEqual(profile.assess(self.candidate(),40)['pass_penalty'],0)
        self.example('Pass two', 'Writer B', label='pass')
        profile = build_arrival_preferences(self.session)
        self.assertLess(profile.assess(self.candidate(),40)['score'],40)
        self.assertEqual(profile.assess(self.candidate(title='Pass one',author='Writer A'),40)['pass_penalty'],0)

    def test_language_duplicate_read_and_products_are_not_dislikes(self):
        for title, flags in [('Foreign',dict(non_english=True)),('Edition',dict(duplicate=True)),('Read before',dict(already_read=True))]:
            self.example(title,title+' Writer',label='pass',**flags)
        self.example('History textbook', 'Lecturer', label='pass', description='A course of twenty lectures teaching history and civilization through classroom lessons.')
        profile = build_arrival_preferences(self.session)
        self.assertEqual(profile.summary['pass_examples'],0)
        self.assertEqual(profile.assess(self.candidate(),40)['pass_penalty'],0)
        self.assertFalse(profile.summary['automatic_exclusions'])

    def test_confirmed_choices_train_but_pending_requests_do_not(self):
        for n, status in enumerate(('requested','confirmed')):
            item=self.candidate(title=f'Library choice {n}')
            key=work_key(item['title'],item['author'])
            self.session.add(LibraryActivity(title_key=key[0],author_key=key[1],format='ebook',
                                            action='hold',status=status,library_name='Library',payload=json.dumps(item)))
        self.session.commit()
        profile=build_arrival_preferences(self.session)
        self.assertEqual(profile.summary['selected_examples'],1)
        self.assertEqual(profile.assess(self.candidate(),25)['positive_matches'][0]['signal'],'hold')

    def add_handoff(self, title, status='requested', previously_saved=False, author='Mira Vale'):
        item = self.candidate(title=title, author=author)
        key = work_key(title, author)
        now = datetime(2026, 9, 1, 12)
        # The real handoff writes a saved recommendation in the same operation,
        # with feedback_date a few milliseconds after requested_at.
        self.session.add(Recommendation(title=title, author=author, format='ebook', thumbs_up=True,
                                        feedback_date=now + timedelta(milliseconds=5)))
        self.session.add(LibraryActivity(title_key=key[0], author_key=key[1], format='ebook',
                                        action='hold', status=status, library_name='Library',
                                        payload=json.dumps(item), previously_saved=previously_saved,
                                        requested_at=now))
        self.session.commit()
        return key

    def test_unconfirmed_handoff_auto_saves_are_not_selections(self):
        keys = [self.add_handoff(f'Unfinished request {status}', status=status)
                for status in ('requested', 'uncertain', 'failed', 'needs_lookup')]
        profile = build_arrival_preferences(self.session)
        self.assertEqual(profile.summary['selected_examples'], 0)
        for key in keys:
            self.assertNotIn(key, profile.examples)
        self.assertEqual(profile.assess(self.candidate(), 25)['score'], 25)

    def test_handoff_preserves_a_prior_manual_save_or_independent_format_save(self):
        prior_key = self.add_handoff('Prior selection', previously_saved=True)
        independent_key = self.add_handoff('Independent selection')
        self.session.add(Recommendation(title='Independent selection', author='Mira Vale',
                                        format='audiobook', thumbs_up=True))
        confirmed_key = self.add_handoff('Confirmed selection', status='confirmed')
        profile = build_arrival_preferences(self.session)
        self.assertEqual(profile.examples[prior_key].label, 'saved')
        self.assertEqual(profile.examples[independent_key].label, 'saved')
        self.assertEqual(profile.examples[confirmed_key].label, 'hold')

    def test_read_evidence_is_not_overwritten_by_save_or_activity(self):
        self.example('Finished selection', 'Mira Vale', label='read')
        confirmed_key = self.add_handoff('Finished selection', status='confirmed')
        status_read_key = self.add_handoff('Marked finished', status='read')
        self.example('Feedback finished', 'Elias Thorn', already_read=True)
        profile = build_arrival_preferences(self.session)
        for key in (confirmed_key, status_read_key, work_key('Feedback finished', 'Elias Thorn')):
            self.assertEqual(profile.examples[key].label, 'read')
            self.assertIn(key, profile.eligible_read_keys)
        self.assertEqual(profile.summary['selected_examples'], 0)

    def test_without_authors_removes_all_labels_and_familiarity(self):
        for title, label in (('First memory', 'read'), ('Second memory', 'saved'), ('Third memory', 'pass')):
            self.example(title, 'Mira Vale', label=label)
        self.example('Kept memory', 'Elias Thorn', label='read')
        self.example('Title only memory', 'Nora Fen', description='', label='read')
        profile = build_arrival_preferences(self.session)
        held_authors = {author_key('Mira Vale'), author_key('Nora Fen')}
        trained = profile.without_authors(held_authors)
        self.assertTrue(all(key[1] not in held_authors for key in trained.examples))
        self.assertTrue(all(key[1] not in held_authors for key in trained.eligible_read_keys))
        self.assertFalse(held_authors & set(trained.author_counts))
        self.assertEqual(trained.author_counts, Counter({author_key('Elias Thorn'):1}))
        self.assertEqual(trained.summary['read_examples'], 1)
        self.assertEqual(trained.summary['selected_examples'], 0)
        self.assertEqual(trained.summary['pass_examples'], 0)
        self.assertEqual(profile.author_counts[author_key('Mira Vale')], 1)
        self.assertEqual(profile.summary['selected_examples'], 1)

    def test_legacy_baseline_uses_only_allowed_read_examples(self):
        self.example('Kept memory', 'Mira Vale', label='read')
        self.example('Held out memory', 'Elias Thorn', label='read')
        self.example('Saved memory', 'Nora Fen')
        self.example('Passed memory', 'Owen Reed', label='pass')
        profile = build_arrival_preferences(self.session).without_authors({author_key('Elias Thorn')})
        examples = list(profile.examples.values())
        baseline = LegacyArrivalProfile.from_examples(examples + examples)
        key = work_key('Kept memory', 'Mira Vale')
        self.assertEqual(set(baseline.docs), {key})
        self.assertEqual(baseline.docs[key]['tokens'], profile.examples[key].tokens)
        self.assertIsNot(baseline.docs[key]['tokens'], profile.examples[key].tokens)
        self.assertEqual(baseline.counts, Counter({author_key('Mira Vale'):1}))
        self.assertEqual(baseline.assess(self.candidate(author='Elias Thorn'))[3], 0)
        explicit = LegacyArrivalProfile.from_examples(profile.examples, {author_key('Mira Vale'):4})
        self.assertEqual(explicit.assess(self.candidate(author='Mira Vale'))[3], 4)

    def test_feedback_promotes_choices_and_only_lowers_similar_passes(self):
        self.example('Selected garden story','Reader choice')
        self.example('Passed voyage one','Other A',description=SEA,label='pass')
        self.example('Passed voyage two','Other B',description=SEA,label='pass')
        source=ArrivalSource(name='Library',url='https://examplelibrary.overdrive.com/search',genre='Fiction',format='ebook')
        self.session.add(source);self.session.flush()
        for n, description in enumerate((GARDEN,SEA)):
            item=normalize_item(media(str(n),title=f'Discovery {n}',author='New Writer',kind='ebook',description=description),'examplelibrary.overdrive.com')
            self.session.add(ArrivalItem(source_id=source.id,media_id=str(n),payload=json.dumps(item)))
        self.session.commit()
        ranked={item['title']:item for item in ranked_arrivals(self.session)}
        self.assertEqual(ranked['Discovery 0']['bucket'],'review')
        self.assertEqual(ranked['Discovery 0']['baseline_bucket'],'other')
        self.assertEqual(ranked['Discovery 1']['bucket'],'other')
        self.assertLess(ranked['Discovery 1']['score'],ranked['Discovery 1']['baseline_score'])

    def test_titles_only_and_conflicting_decisions_do_not_train(self):
        self.example('Gardeners restore glasshouses growing orchids', 'One',description='')
        self.example('Conflict','Two')
        self.session.add(Recommendation(title='Conflict', author='Two',format='audiobook',thumbs_down=True))
        self.session.commit()
        profile=build_arrival_preferences(self.session)
        self.assertEqual(profile.summary['selected_examples'],0)
        self.assertEqual(profile.summary['conflicting_decisions_ignored'],1)
        self.assertEqual(profile.assess(self.candidate(),25)['score'],25)

    def test_evaluation_withholds_whole_works_and_is_read_only(self):
        for n in range(5):
            self.example(f'Selected {n}',f'Positive {n}',label='saved')
            self.example(f'Passed {n}',f'Negative {n}',description=SEA,label='pass')
        self.session.add(Recommendation(title='Selected 0',author='Positive 0',format='audiobook',thumbs_up=True))
        self.session.commit()
        profile=build_arrival_preferences(self.session)
        self.assertNotIn(work_key('Selected 0','Positive 0'),profile.without({work_key('Selected 0','Positive 0')}).examples)
        result=evaluate_arrival_preferences(self.session)
        self.assertEqual(result['positive_titles'],5)
        self.assertEqual(result['comparisons'],5)
        self.assertGreater(result['feedback_ordering_accuracy'],result['previous_ordering_accuracy'])
        self.assertFalse(self.session.dirty)
        self.assertEqual(self.session.query(Recommendation).count(),11)
