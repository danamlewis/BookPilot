"""Leakage and label-integrity checks for the unseen-author arrival holdout."""
from collections import Counter
from datetime import datetime, timedelta
import json
import unittest

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from src.arrival_evaluation import group_folds, load_evaluation_dataset
from src.arrival_preferences import Example, features
from src.library_activity import work_key
from src.models import (Base, Author, AuthorCatalogBook, ArrivalItem, ArrivalSource,
                        Book, LibraryActivity, Recommendation)


DESCRIPTION = 'Coastal village families rebuild harbor boats after storms with courage friendship and secrets'


class ArrivalEvaluationTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine)
        self.session = Session(self.engine)
        self.cutoff = datetime(2026, 10, 10, 12)
        self.before = self.cutoff - timedelta(days=2)
        self.after = self.cutoff + timedelta(days=2)
        self.sources = []
        for index in range(2):
            row = ArrivalSource(name=f'Library {index}', url=f'https://library{index}.overdrive.com/search',
                                genre='Fiction', format='ebook')
            self.session.add(row)
            self.sources.append(row)
        self.session.flush()
        self.serial = 0

    def tearDown(self):
        self.session.close()
        self.engine.dispose()

    def catalog(self, title, author, *, fetched=None, book=None):
        writer = self.session.query(Author).filter_by(name=author).first()
        if writer is None:
            writer = Author(name=author, normalized_name=author)
            self.session.add(writer)
            self.session.flush()
        row = AuthorCatalogBook(author_id=writer.id, title=title, description=DESCRIPTION,
                                fetched_at=fetched or self.before, is_read=bool(book),
                                matched_book_id=book.id if book else None)
        self.session.add(row)
        return row

    def decision(self, title, author, label='saved', *, stamp=None, **flags):
        row = Recommendation(title=title, author=author, format=flags.pop('format', 'ebook'),
                             thumbs_up=label == 'saved', thumbs_down=label == 'pass',
                             created_at=self.before, feedback_date=stamp or self.after, **flags)
        self.session.add(row)
        return row

    def arrival(self, title, author, *, first_seen=None, lookup=False, source=0, format='ebook'):
        self.serial += 1
        item = dict(title=title, author=author, description=DESCRIPTION,
                    categories=['Fiction'], format=format, lookup_only=lookup)
        row = ArrivalItem(source_id=self.sources[source].id, media_id=str(self.serial),
                          payload=json.dumps(item), first_seen=first_seen or self.cutoff,
                          last_seen=self.after)
        self.session.add(row)
        return item

    def activity(self, item, *, status='requested', previous=False, requested=None, confirmed=None):
        key = work_key(item['title'], item['author'])
        row = LibraryActivity(title_key=key[0], author_key=key[1], format=item['format'],
                              action='hold', status=status, library_name='Library 0',
                              payload=json.dumps(item), previously_saved=previous,
                              requested_at=requested or self.cutoff + timedelta(hours=1),
                              confirmed_at=confirmed)
        self.session.add(row)
        return row

    def read_book(self, title, author, *, created=None, borrowed=None):
        row = Book(title=title, author=author, format='ebook',
                   created_at=created or self.before, borrowed_date=borrowed or self.before)
        self.session.add(row)
        self.session.flush()
        return row

    def dataset(self):
        self.session.commit()
        result = load_evaluation_dataset(self.session)
        self.assertFalse(self.session.dirty)
        self.assertFalse(self.session.new)
        return result

    def test_reserves_whole_unseen_authors_and_deduplicates_library_formats(self):
        self.arrival('Harbor Light', 'Ada Finch')
        self.arrival('Harbor Light', 'Ada Finch', source=1, format='audiobook')
        self.decision('Harbor Light', 'Ada Finch', 'pass')
        self.arrival('Unreviewed Discovery', 'Mara Vale')
        self.catalog('Earlier Choice', 'Mara Vale')
        self.decision('Earlier Choice', 'Mara Vale', stamp=self.before)
        self.arrival('Lookup Choice', 'Elin Brook', first_seen=self.before, lookup=True)
        self.catalog('Local Choice', 'Elin Brook')
        self.decision('Local Choice', 'Elin Brook', stamp=self.before)
        self.read_book('History Added Later', 'Nora Elm', created=self.after)
        self.arrival('Known Author Discovery', 'Nora Elm')
        self.decision('Known Author Discovery', 'Nora Elm')
        data = self.dataset()
        self.assertEqual(data.cutoff, self.cutoff)
        self.assertEqual(len(data.arrival_items), 2)
        self.assertEqual(len(data.holdout), 1)
        self.assertEqual(data.reserved_authors, {'ada finch', 'mara vale'})
        self.assertNotIn(work_key('Earlier Choice', 'Mara Vale'), data.development_profile.examples)
        self.assertIn(work_key('Local Choice', 'Elin Brook'), data.development_profile.examples)
        self.assertFalse(data.reserved_authors & set(data.development_profile.author_counts))
        self.assertTrue(all(key[1] not in data.reserved_authors for key in data.development_profile.eligible_read_keys))
        self.assertEqual(data.summary['lookup_only_rows_ignored'], 1)

    def test_pending_auto_saves_require_independent_dated_manual_save(self):
        pending = self.arrival('Pending Choice', 'Ada Finch')
        self.decision(pending['title'], pending['author'])
        self.activity(pending)
        prior = self.arrival('Previously Saved', 'Mara Vale')
        self.decision(prior['title'], prior['author'], stamp=self.before)
        self.activity(prior, previous=True)
        unknown = self.arrival('Undated Prior Save', 'Elin Brook')
        self.decision(unknown['title'], unknown['author'])
        self.activity(unknown, previous=True)
        confirmed = self.arrival('Confirmed Choice', 'Nora Elm')
        self.decision(confirmed['title'], confirmed['author'])
        self.activity(confirmed, status='confirmed', confirmed=self.after)
        data = self.dataset()
        self.assertEqual({ex.title: ex.label for ex in data.holdout},
                         {'Previously Saved': 'saved', 'Confirmed Choice': 'hold'})
        self.assertEqual(data.summary['pending_auto_saves_ignored'], 2)

    def test_technical_conflicting_hidden_and_product_outcomes_are_excluded(self):
        for title, author in [('Technical Choice', 'Ada Finch'), ('Conflicted Choice', 'Mara Vale'),
                              ('Hidden Choice', 'Elin Brook'), ('History textbook', 'Nora Elm')]:
            self.arrival(title, author)
            self.decision(title, author, 'pass')
        self.decision('Technical Choice', 'Ada Finch', 'pass', format='audiobook', non_english=True)
        self.decision('Conflicted Choice', 'Mara Vale', 'saved', format='audiobook')
        self.session.add(Author(name='Elin Brook', normalized_name='Elin Brook', hidden=True))
        data = self.dataset()
        self.assertEqual(data.holdout, [])
        self.assertEqual(data.development, [])

    def test_temporal_training_rejects_future_labels_imports_and_metadata(self):
        self.arrival('New Discovery', 'Ada Finch')
        for title, author, stamp, fetched in [
                ('Earlier Choice', 'Mara Vale', self.before, self.before),
                ('Later Choice', 'Elin Brook', self.after, self.before),
                ('Later Description', 'Nora Elm', self.before, self.after)]:
            self.catalog(title, author, fetched=fetched)
            self.decision(title, author, stamp=stamp)
        existing = self.read_book('Earlier History', 'Corin Wren')
        self.catalog(existing.title, existing.author, book=existing)
        imported = self.read_book('Imported History', 'Lena Stone', created=self.after)
        self.catalog(imported.title, imported.author, book=imported)
        recent = self.read_book('Later Loan', 'Etta Reed', borrowed=self.after)
        self.catalog(recent.title, recent.author, book=recent)
        data = self.dataset()
        self.assertEqual({ex.title for ex in data.temporal}, {'Earlier Choice', 'Earlier History'})
        self.assertEqual(data.temporal_read_keys, {work_key(existing.title, existing.author)})
        self.assertEqual(data.temporal_profile.author_counts, Counter({'corin wren': 1}))
        self.assertEqual(data.summary['temporal_labeled_works_before_metadata_filter'], 3)
        self.assertIn('mutable rows', data.summary['metadata_note'])

    def test_recorded_author_aliases_are_conservatively_familiar(self):
        self.read_book('Earlier History', 'M. Vale')
        self.session.add(Author(name='Mara Vale', normalized_name='M. Vale'))
        self.arrival('Alias Discovery', 'Mara Vale')
        self.decision('Alias Discovery', 'Mara Vale')
        data = self.dataset()
        self.assertEqual(data.arrival_items, {})
        self.assertEqual(data.holdout, [])

    def test_development_folds_block_transitive_recorded_author_aliases(self):
        self.arrival('New Discovery', 'Ada Finch')
        self.session.add(Author(name='Mara Vale', normalized_name='M. Vale'))
        self.session.add(Author(name='M. Vale', normalized_name='Mara V.'))
        for title, author in [('Earlier Choice', 'Mara Vale'), ('Other Choice', 'Mara V.')]:
            self.catalog(title, author)
            self.decision(title, author, stamp=self.before)
        data = self.dataset()
        aliases = {'mara vale', 'm vale', 'mara v'}
        self.assertEqual(data.author_aliases({'mara vale'}), aliases)
        self.assertEqual(len({data.author_groups[name] for name in aliases}), 1)
        folds = group_folds(data.development, author_groups=data.author_groups)
        self.assertEqual(sorted(len(fold) for fold in folds), [0, 0, 0, 0, 2])

    def test_author_grouped_folds_are_repeatable_and_preserve_every_work(self):
        examples = []
        for n in range(15):
            author = f'Fictional Writer {n}'
            for label in ('saved', 'pass'):
                title = f'{label} work {n}'
                key = work_key(title, author)
                tokens, _ = features(dict(title=title, author=author, description=DESCRIPTION))
                examples.append(Example(key, title, author, tokens, label))
        first = group_folds(examples, folds=5, seed=3)
        second = group_folds(list(reversed(examples)), folds=5, seed=3)
        self.assertEqual([[ex.key for ex in fold] for fold in first], [[ex.key for ex in fold] for fold in second])
        self.assertEqual(Counter(ex.key for fold in first for ex in fold), Counter(ex.key for ex in examples))
        locations = {}
        for index, fold in enumerate(first):
            self.assertEqual(Counter(ex.label for ex in fold), Counter(saved=3, **{'pass': 3}))
            for ex in fold:
                self.assertEqual(locations.setdefault(ex.key[1], index), index)
        self.assertNotEqual([[ex.key for ex in fold] for fold in first],
                            [[ex.key for ex in fold] for fold in group_folds(examples, seed=4)])
        with self.assertRaises(ValueError):
            group_folds(examples + [examples[0]])
        with self.assertRaises(ValueError):
            group_folds(examples, folds=1)


if __name__ == '__main__':
    unittest.main()
