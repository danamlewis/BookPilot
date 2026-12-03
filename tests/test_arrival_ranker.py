import unittest

import numpy as np

from src.arrival_preferences import Example
from src.arrival_ranker import LearnedArrivalRanker, NeighborArrivalRanker, _features, _item
from src.library_activity import work_key


GARDEN = 'garden flowers planting soil seeds greenhouse orchard cultivation seasonal vegetables'
SPACE = 'space planets rockets astronaut galaxy orbit spacecraft alien stars mission'


def example(number, label, description, author=None):
    author = author or f'Fictional Writer {number}'
    title = f'Test volume {number}'
    return Example(work_key(title, author), title, author, set(), label,
                   description=description, categories=())


class ArrivalRankerTests(unittest.TestCase):
    def examples(self):
        return [example(n, 'saved' if n < 4 else 'pass', GARDEN if n < 4 else SPACE)
                for n in range(8)]

    def test_learns_selected_topics_and_explains_them(self):
        ranker = LearnedArrivalRanker(self.examples(), regularization=.01)
        garden = ranker.predict(dict(description=GARDEN))
        space = ranker.predict(dict(description=SPACE))
        self.assertTrue(ranker.available)
        self.assertGreater(garden['probability'], .5)
        self.assertLess(space['probability'], .5)
        self.assertTrue(garden['evidence']['positive_terms'])
        self.assertTrue(space['evidence']['negative_terms'])

    def test_author_identity_is_neither_a_feature_nor_a_familiarity_bonus(self):
        rows = [example(n, 'saved' if n < 4 else 'pass',
                        ('Mira Calder ' + GARDEN) if n < 4 else ('Orin Vale ' + SPACE),
                        'Mira Calder' if n < 4 else 'Orin Vale') for n in range(8)]
        ranker = LearnedArrivalRanker(rows)
        self.assertFalse({'mira', 'calder', 'orin', 'vale'} & ranker.vocabulary.keys())
        a = ranker.predict(dict(author='Mira Calder', description=GARDEN))
        b = ranker.predict(dict(author='Orin Vale', description=GARDEN))
        self.assertEqual(a, b)

    def test_empty_and_unseen_content_use_explicit_choice_prior(self):
        ranker = LearnedArrivalRanker(self.examples())
        for item in ({}, dict(description='zxzzzy qqqwwee')):
            result = ranker.predict(item)
            self.assertFalse(result['available'])
            self.assertEqual(result['probability'], .5)

    def test_no_data_or_one_class_cannot_claim_a_learned_probability(self):
        for rows in ([], [example(1, 'saved', GARDEN)],
                     [example(1, 'read', GARDEN), example(2, 'pass', SPACE)]):
            ranker = LearnedArrivalRanker(rows)
            self.assertFalse(ranker.available)
            self.assertFalse(ranker.predict(dict(description=GARDEN))['available'])

    def test_training_order_and_duplicate_work_do_not_change_predictions(self):
        rows = self.examples()
        first = LearnedArrivalRanker(rows, regularization=.01)
        second = LearnedArrivalRanker(list(reversed(rows)) + [rows[0]], regularization=.01)
        item = dict(description=GARDEN + ' ' + SPACE)
        self.assertEqual(first.training_summary, second.training_summary)
        self.assertEqual(first.predict(item), second.predict(item))

    def test_technical_and_unrecognized_labels_do_not_train(self):
        rows = self.examples()
        extra = [example(10 + n, label, 'unique technical text')
                 for n, label in enumerate(('duplicate', 'non_english', 'requested', 'unlabeled'))]
        expected = LearnedArrivalRanker(rows)
        actual = LearnedArrivalRanker(rows + extra)
        self.assertEqual(expected.training_summary, actual.training_summary)
        self.assertEqual(expected.predict(dict(description=GARDEN)), actual.predict(dict(description=GARDEN)))

    def test_read_weight_zero_removes_read_documents_from_vocabulary(self):
        ranker = LearnedArrivalRanker(self.examples() + [example(20, 'read', 'volcano magma basalt')],
                                      read_weight=0, min_df=1)
        self.assertNotIn('volcano', ranker.vocabulary)
        self.assertEqual(ranker.training_summary['read_examples'], 0)

    def test_hold_and_borrow_are_explicit_positive_choices(self):
        rows = [example(1, 'hold', GARDEN), example(2, 'borrow', GARDEN),
                example(3, 'pass', SPACE), example(4, 'pass', SPACE)]
        ranker = LearnedArrivalRanker(rows)
        self.assertTrue(ranker.available)
        self.assertEqual(ranker.training_summary['selected_examples'], 2)

    def test_prediction_does_not_expand_training_vocabulary(self):
        ranker = LearnedArrivalRanker(self.examples())
        before = ranker.vocabulary.copy()
        ranker.predict(dict(description=GARDEN + ' volcanologyx'))
        self.assertEqual(before, ranker.vocabulary)

    def test_content_score_is_bounded_and_monotonic_with_probability(self):
        ranker = LearnedArrivalRanker(self.examples(), regularization=1)
        items = [dict(description=SPACE), dict(description=GARDEN + ' ' + SPACE),
                 dict(description=GARDEN)]
        predictions = [ranker.predict(item) for item in items]
        self.assertEqual(sorted(p['probability'] for p in predictions), [p['probability'] for p in predictions])
        scores = [p['score'] for p in predictions]
        self.assertEqual(sorted(scores), scores)
        self.assertTrue(all(0 <= score <= 100 for score in scores))
        self.assertLess(scores[0], 50)
        self.assertGreater(scores[-1], 50)
        self.assertIsNone(ranker.predict({})['score'])
        self.assertIsNone(LearnedArrivalRanker([]).predict(items[0])['score'])

    def test_invalid_configuration_is_rejected(self):
        for kwargs in (dict(regularization=0), dict(read_weight=-1), dict(min_df=0)):
            with self.assertRaises(ValueError):
                LearnedArrivalRanker([], **kwargs)

    def test_optimizer_reaches_stationary_weighted_logistic_solution(self):
        rows = self.examples() + [example(20 + n, 'read', GARDEN) for n in range(12)]
        for regularization in (.01, .1, 1):
            ranker = LearnedArrivalRanker(rows, regularization=regularization, read_weight=.25)
            gradient = np.zeros(len(ranker.terms))
            intercept_gradient = total_weight = 0
            for row in rows:
                columns, values = ranker._vector(_features(_item(row)))
                sample_weight = .25 if row.label == 'read' else 1
                logit = ranker.intercept + np.dot(values, ranker.coefficients[columns])
                residual = sample_weight * (1 / (1 + np.exp(-logit)) - (row.label != 'pass'))
                gradient[columns] += residual * values
                intercept_gradient += residual
                total_weight += sample_weight
            gradient = gradient / total_weight + regularization * ranker.coefficients
            self.assertLess(float(np.max(np.abs(gradient))), 1e-5)
            self.assertLess(abs(intercept_gradient / total_weight), 1e-5)


class NeighborArrivalRankerTests(unittest.TestCase):
    def examples(self):
        return [example(n,'saved' if n<4 else 'pass',GARDEN if n<4 else SPACE) for n in range(8)]

    def test_local_selected_topics_outrank_passed_topics(self):
        model=NeighborArrivalRanker(self.examples())
        selected=model.predict(dict(description=GARDEN))
        passed=model.predict(dict(description=SPACE))
        self.assertGreater(selected['score'],50)
        self.assertLess(passed['score'],50)
        self.assertTrue(selected['evidence']['selected'])

    def test_one_author_cannot_fill_the_pass_neighborhood(self):
        rows=self.examples()[:4]+[example(20+n,'pass',SPACE,author='Mira Calder') for n in range(10)]
        result=NeighborArrivalRanker(rows,neighbors=3).predict(dict(description=SPACE))
        self.assertEqual(len(result['evidence']['pass']),1)

    def test_never_uses_a_books_own_decision_as_its_neighbor(self):
        rows=self.examples()
        result=NeighborArrivalRanker(rows).predict(_item(rows[0]))
        self.assertNotIn(rows[0].title,[m['title'] for m in result['evidence']['selected']])

    def test_reads_are_optional_support_and_technical_labels_are_ignored(self):
        rows=[example(1,'read',GARDEN),example(2,'pass',SPACE),
              example(3,'requested',SPACE),example(4,'non_english',SPACE)]
        supported=NeighborArrivalRanker(rows,min_df=1,read_weight=.5)
        unsupported=NeighborArrivalRanker(rows,min_df=1,read_weight=0)
        self.assertTrue(supported.available)
        self.assertFalse(unsupported.available)
        self.assertEqual(supported.training_summary['pass_examples'],1)

    def test_no_data_and_unknown_content_request_fallback(self):
        for model in (NeighborArrivalRanker([]),NeighborArrivalRanker(self.examples())):
            self.assertFalse(model.predict({})['available'])
            self.assertIsNone(model.predict(dict(description='zxzzzy qqqwwee'))['score'])

    def test_training_order_and_duplicate_work_do_not_multiply_evidence(self):
        rows=self.examples()
        first=NeighborArrivalRanker(rows).predict(dict(description=GARDEN))
        second=NeighborArrivalRanker(list(reversed(rows))+rows).predict(dict(description=GARDEN))
        self.assertEqual(first,second)


if __name__ == '__main__':
    unittest.main()
