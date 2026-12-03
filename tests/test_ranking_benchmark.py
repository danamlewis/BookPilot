"""Meaningful checks for isolated ranking experiments and their statistics."""
from collections import Counter
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from src.arrival_preferences import ArrivalPreferenceProfile, Example, LegacyArrivalProfile
from src.arrival_ranker import LearnedArrivalRanker
from src.library_activity import author_key, work_key
from src import ranking_benchmark as benchmark


GARDEN = 'garden flowers planting soil seeds greenhouse orchard cultivation seasonal vegetables'
SPACE = 'space planets rockets astronaut galaxy orbit spacecraft alien stars mission'


def example(title, author, label, description=GARDEN):
    return Example(work_key(title, author), title, author, set(description.split()), label,
                   description=description, categories=())


def profile(rows):
    return ArrivalPreferenceProfile({ex.key: ex for ex in rows},
                                    Counter(ex.key[1] for ex in rows if ex.label == 'read'),
                                    {ex.key for ex in rows if ex.label == 'read'}, {})


def dataset():
    rows = []
    for number in range(10):
        author = f'Fictional Writer {number}'
        description = GARDEN if number < 5 else SPACE
        rows.append(example(f'Choice {number}', author, 'saved' if number < 5 else 'pass', description))
        rows.append(example(f'Earlier {number}', author, 'read', description + f' uniqueword{number}'))
    reserved = [example('Held back choice', 'Mira Calder', 'saved'),
                example('Held back pass', 'Orin Vale', 'pass', SPACE),
                example('Unlabeled author history', 'Celia Moss', 'read')]
    # A read under an established alias must leave every fold alongside that
    # author's explicit choice under the primary name.
    rows[1] = example('Earlier 0', 'Fictional Pen Name', 'read', GARDEN)
    all_rows = rows + reserved
    groups = {ex.key[1]: ex.key[1] for ex in all_rows}
    groups['fictional pen name'] = 'fictional writer 0'
    return SimpleNamespace(development=rows, profile=profile(all_rows),
                           reserved_authors={ex.key[1] for ex in reserved},
                           holdout=reserved[:2], summary={}, author_groups=groups)


class RankingBenchmarkMetricTests(unittest.TestCase):
    def test_auc_treats_ties_as_half_and_is_order_independent(self):
        result = benchmark.metrics([1, 0, 1, 0], [.8, .8, .2, .2])
        permuted = benchmark.metrics([0, 1, 0, 1], [.2, .8, .8, .2])
        self.assertEqual(result['auc'], .5)
        self.assertEqual(result['auc'], permuted['auc'])

    def test_metrics_match_known_ranked_example(self):
        result = benchmark.metrics([1, 0, 1, 0], [.9, .8, .7, .6])
        self.assertEqual(result['auc'], .75)
        self.assertEqual(result['average_precision'], .833333)
        self.assertEqual(result['top_10_selected'], 2)
        self.assertEqual(result['precision_at_10'], .5)
        self.assertAlmostEqual(result['ndcg_at_10'], .919721, places=6)

    def test_one_class_and_empty_samples_do_not_claim_auc(self):
        for labels, scores in (([], []), ([1, 1], [.2, .8]), ([0], [.9])):
            result = benchmark.metrics(labels, scores)
            self.assertFalse(result['available'])
            self.assertNotIn('auc', result)
            self.assertEqual(result['selected'] + result['passed'], len(labels))

    def test_invalid_labels_or_nonfinite_scores_cannot_produce_metrics(self):
        for labels, scores in (([1, 2], [.2, .8]), ([1, 0], [.2]),
                               ([1, 0], [float('nan'), .8]),
                               ([1, 0], [.2, float('inf')])):
            with self.subTest(labels=labels, scores=scores), self.assertRaises(ValueError):
                benchmark.metrics(labels, scores)

    def test_unreviewed_and_read_examples_are_not_binary_outcomes(self):
        for label in ('read', 'requested', 'unlabeled', 'non_english', 'duplicate'):
            self.assertFalse(benchmark.labeled(example('Any story', 'Mira Calder', label)))
        for label in ('saved', 'hold', 'borrow', 'pass'):
            self.assertTrue(benchmark.labeled(example('Any story', 'Mira Calder', label)))

    def test_sparse_prediction_uses_identical_evidence_guard_and_fallback_scale(self):
        model = unittest.mock.Mock()
        model.predict.return_value = dict(available=True, score=80, probability=.53)
        self.assertEqual(benchmark.learned_score(model, dict(description=GARDEN), 27), 80)
        self.assertEqual(benchmark.learned_score(model, dict(description='Sparse text'), 27), 27)
        model.predict.return_value = dict(available=False, score=None, probability=.2)
        self.assertEqual(benchmark.learned_score(model, dict(description=GARDEN), 27), 27)

    def test_bootstrap_keeps_authors_together_and_is_reproducible(self):
        # Each author contributes one positive and one negative. Every author
        # resample therefore retains both classes and the exact paired change.
        rows = [example(f'Work {n}', 'Mira Calder' if n < 2 else 'Orin Vale',
                        'saved' if n % 2 == 0 else 'pass') for n in range(4)]
        args = (rows, [1, 0, 1, 0], [0, 1, 0, 1], [1, 0, 1, 0])
        first = benchmark.paired_author_bootstrap(*args, repeats=100)
        second = benchmark.paired_author_bootstrap(*args, repeats=100)
        self.assertEqual(first, second)
        self.assertEqual(first['repeats'], 100)
        self.assertEqual(first['unit'], 'author')
        self.assertEqual(first['auc_change_95_percent_interval'], [1.0, 1.0])

    def test_bootstrap_degenerate_samples_return_unavailable(self):
        rows = [example('Only a choice', 'Mira Calder', 'saved')]
        for args in ((rows, [1], [.1], [.9]), ([], [], [], [])):
            self.assertFalse(benchmark.paired_author_bootstrap(*args, repeats=10)['available'])


class RankingBenchmarkIsolationTests(unittest.TestCase):
    def test_nested_validation_excludes_outer_authors_during_inner_selection(self):
        rows = [example(f'Library choice {n}',f'Fictional Library Writer {n}',
                        'saved' if n<10 else 'pass',GARDEN if n<10 else SPACE) for n in range(20)]
        frozen = SimpleNamespace(profile=profile(rows),holdout=rows,summary={},development=[],
            arrival_items={ex.key:benchmark.item_for(ex) for ex in rows},reserved_authors=set(),
            author_groups={ex.key[1]:ex.key[1] for ex in rows},author_aliases=lambda names:set(names))
        test_case = self

        class ObservedRanker(LearnedArrivalRanker):
            def __init__(self, examples, **kwargs):
                examples=list(examples)
                self.fit_authors={ex.key[1] for ex in examples}
                super().__init__(examples,**kwargs)

            def predict(self,item):
                test_case.assertNotIn(author_key(item['author']),self.fit_authors)
                return super().predict(item)

        class EmptyLegacy(LegacyArrivalProfile):
            def __init__(self,session):
                self.docs,self.counts={},Counter()

        with patch.object(benchmark,'load_evaluation_dataset',return_value=frozen), \
                patch.object(benchmark,'LegacyArrivalProfile',EmptyLegacy), \
                patch.object(benchmark,'LearnedArrivalRanker',ObservedRanker), \
                patch.object(benchmark,'previous_score',return_value=25):
            result=benchmark.nested_arrival_validation(None,seeds=(0,),
                configurations=[dict(regularization=1,read_weight=0,min_df=2,blend=.5)],bootstrap_repeats=20)
        self.assertEqual(result['previous']['auc'],.5)
        self.assertEqual(result['hybrid']['auc'],1)
        self.assertEqual(len(result['predictions']),20)
        self.assertIsNotNone(result['selected_config'])
        self.assertIn('not a fresh independent holdout',result['note'])

    def test_hybrid_selection_keeps_baseline_when_inner_candidates_do_not_improve(self):
        frozen=dataset()
        frozen.arrival_items={ex.key:benchmark.item_for(ex) for ex in frozen.development}
        frozen.author_aliases=lambda names:set(names)
        outcomes=[ex for ex in frozen.development if benchmark.labeled(ex)]
        baseline=LegacyArrivalProfile.from_examples([])
        with patch.object(benchmark,'previous_score',side_effect=lambda p,b,i:100 if i['description']==GARDEN else 0):
            selected,diagnostics=benchmark._choose_hybrid(frozen,baseline,outcomes,set(),
                [dict(regularization=1,read_weight=0,min_df=2,blend=.5)],seed=0,folds=3)
        self.assertIsNone(selected)
        self.assertEqual(diagnostics['baseline_auc'],1)

    def test_fingerprint_ignores_test_outcomes_but_detects_training_content(self):
        original = dataset()
        changed = deepcopy(original)
        changed.holdout = [replace(ex, label='pass', description='different holdout metadata')
                           for ex in changed.holdout]
        self.assertEqual(benchmark.dataset_fingerprint(original), benchmark.dataset_fingerprint(changed))
        changed.development[0] = replace(changed.development[0], description='new training information')
        self.assertNotEqual(benchmark.dataset_fingerprint(original), benchmark.dataset_fingerprint(changed))

    def test_fingerprint_is_order_independent_and_reservation_sensitive(self):
        original = dataset()
        changed = deepcopy(original)
        changed.development.reverse()
        self.assertEqual(benchmark.dataset_fingerprint(original), benchmark.dataset_fingerprint(changed))
        changed.reserved_authors.add('another fictional author')
        self.assertNotEqual(benchmark.dataset_fingerprint(original), benchmark.dataset_fingerprint(changed))

    def test_fingerprint_detects_changed_author_alias_groups(self):
        original = dataset()
        changed = deepcopy(original)
        changed.author_groups['fictional pen name'] = 'fictional writer 1'
        self.assertNotEqual(benchmark.dataset_fingerprint(original), benchmark.dataset_fingerprint(changed))

    def test_fingerprint_includes_every_feature_source_in_development(self):
        original = dataset()
        for field, value in (('title', 'A changed display title'),
                             ('author', 'Another name representation'),
                             ('tokens', {'changed', 'baseline', 'tokens'}),
                             ('categories', ('Gardening',)), ('series', 'Garden series')):
            changed = deepcopy(original)
            changed.development[0] = replace(changed.development[0], **{field: value})
            with self.subTest(field=field):
                self.assertNotEqual(benchmark.dataset_fingerprint(original), benchmark.dataset_fingerprint(changed))

    def test_fingerprint_includes_legacy_sparse_history_and_author_counts(self):
        frozen = dataset()
        baseline = LegacyArrivalProfile.__new__(LegacyArrivalProfile)
        baseline.docs = {('short', 'fictional writer 0'): dict(title='Short', author='Fictional Writer 0', tokens={'garden'})}
        baseline.counts = Counter({'fictional writer 0': 1})
        original = benchmark.dataset_fingerprint(frozen, baseline=baseline)
        baseline.docs[('short', 'fictional writer 0')]['tokens'].add('soil')
        self.assertNotEqual(original, benchmark.dataset_fingerprint(frozen, baseline=baseline))
        original = benchmark.dataset_fingerprint(frozen, baseline=baseline)
        baseline.counts['fictional writer 0'] += 1
        self.assertNotEqual(original, benchmark.dataset_fingerprint(frozen, baseline=baseline))

    def test_holdout_rejects_a_changed_training_snapshot_before_fitting(self):
        frozen = dataset()
        selection = dict(fingerprint=benchmark.dataset_fingerprint(frozen), selected_config={})
        frozen.development[0] = replace(frozen.development[0], label='pass')
        baseline = LegacyArrivalProfile.__new__(LegacyArrivalProfile)
        baseline.docs, baseline.counts = {}, Counter()
        with patch.object(benchmark, 'load_evaluation_dataset', return_value=frozen), \
                patch.object(benchmark, 'LegacyArrivalProfile', return_value=baseline), \
                patch.object(benchmark, 'LearnedArrivalRanker') as model:
            with self.assertRaisesRegex(ValueError, 'Development data changed'):
                benchmark.test_holdout(None, selection)
        model.assert_not_called()

    def test_holdout_rejects_unreviewed_outcomes_before_fitting(self):
        frozen = dataset()
        frozen.holdout.append(example('Unreviewed arrival', 'Celia Moss', 'unlabeled'))
        baseline = LegacyArrivalProfile.__new__(LegacyArrivalProfile)
        baseline.docs, baseline.counts = {}, Counter()
        selection = dict(fingerprint=benchmark.dataset_fingerprint(frozen, baseline), selected_config={})
        with patch.object(benchmark, 'load_evaluation_dataset', return_value=frozen), \
                patch.object(benchmark, 'LegacyArrivalProfile', return_value=baseline), \
                patch.object(benchmark, 'LearnedArrivalRanker') as model:
            with self.assertRaisesRegex(ValueError, 'explicit selections or passes'):
                benchmark.test_holdout(None, selection)
        model.assert_not_called()

    def test_legacy_subset_rebuilds_idf_and_removes_counts_and_sparse_reads(self):
        baseline = LegacyArrivalProfile.__new__(LegacyArrivalProfile)
        baseline.docs = {
            ('short', 'mira calder'): dict(title='Short', author='Mira Calder', tokens={'secret'}),
            ('other', 'orin vale'): dict(title='Other', author='Orin Vale', tokens={'garden', 'soil'}),
        }
        baseline.counts = Counter({'mira calder': 7, 'orin vale': 1})
        subset = benchmark.subset_legacy(baseline, {'mira calder'})
        self.assertEqual(set(subset.docs), {('other', 'orin vale')})
        self.assertNotIn('mira calder', subset.counts)
        self.assertNotIn('secret', subset.weights)
        self.assertEqual(subset.weights, {'garden': 1.0, 'soil': 1.0})
        self.assertEqual(baseline.counts['mira calder'], 7)

    def test_tuning_excludes_whole_authors_reads_and_reserved_unlabeled_authors(self):
        frozen = dataset()
        test_case = self
        fits = []

        class ObservedRanker(LearnedArrivalRanker):
            def __init__(self, examples, **kwargs):
                examples = list(examples)
                self.fit_authors = {frozen.author_groups.get(ex.key[1], ex.key[1]) for ex in examples}
                fits.append({ex.key for ex in examples})
                test_case.assertFalse(self.fit_authors & frozen.reserved_authors)
                super().__init__(examples, **kwargs)

            def predict(self, item):
                identity = author_key(item['author'])
                test_case.assertNotIn(frozen.author_groups.get(identity, identity), self.fit_authors)
                return super().predict(item)

        class ObservedLegacy(LegacyArrivalProfile):
            def __init__(self, session):
                reads = [ex for ex in frozen.profile.examples.values() if ex.label == 'read']
                self.docs = {ex.key: dict(title=ex.title, author=ex.author, tokens=ex.tokens) for ex in reads}
                self.counts = Counter(ex.key[1] for ex in reads)

            def assess(self, item):
                identity = author_key(item['author'])
                group = frozen.author_groups.get(identity, identity)
                test_case.assertNotIn(group, {frozen.author_groups.get(name, name) for name in self.counts})
                test_case.assertFalse(any(frozen.author_groups.get(key[1], key[1]) == group for key in self.docs))
                return super().assess(item)

        kwargs = dict(seeds=(0, 1), configurations=[dict(regularization=.1, read_weight=.25, min_df=2)])
        with patch.object(benchmark, 'load_evaluation_dataset', return_value=frozen), \
                patch.object(benchmark, 'LearnedArrivalRanker', ObservedRanker), \
                patch.object(benchmark, 'LegacyArrivalProfile', ObservedLegacy):
            first = benchmark.tune(None, **kwargs)
            second = benchmark.tune(None, **kwargs)
        self.assertTrue(first['available'])
        self.assertFalse(first['holdout_used_for_selection'])
        self.assertEqual(first, second)
        self.assertTrue(fits)


if __name__ == '__main__':
    unittest.main()
