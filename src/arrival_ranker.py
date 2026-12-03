"""Deterministic local model of selection versus an explicit pass.

Scores describe recorded choice behavior, not enjoyment or reading completion.
The model knows no author identities. Vocabulary, document frequencies and
coefficients are fitted only from the examples supplied by its caller.
"""
from collections import Counter
import math
import re

import numpy as np

from .arrival_preferences import clean, content_tokens, features


POSITIVE_LABELS = frozenset(('saved', 'hold', 'borrow'))

# Model coefficients are learned from each local database.
DEFAULT_CONFIG = dict(regularization=0.1, read_weight=0.25, min_df=2)
DEFAULT_BLEND = 1.0


def learned_score(model, item, fallback):
    """Share the production evidence guard and fallback with evaluation."""
    result = model.predict(item)
    return result['score'] if result['available'] and features(item)[1] else fallback


def hybrid_score(model, item, baseline, blend=DEFAULT_BLEND):
    """Add centered content evidence; missing evidence has zero adjustment."""
    return max(0.,min(100.,baseline+blend*(learned_score(model,item,50.)-50.)))


def _features(item):
    """Combine fields before TF-IDF so the same topic transfers across fields."""
    author_terms = content_tokens(item.get('author', ''))
    categories = item.get('categories') or item.get('subjects') or ()
    if isinstance(categories, str):
        categories = [categories]
    result = Counter()
    for text, weight in ((item.get('title', ''), 1.5),
                         (' '.join(str(value) for value in categories), 2.0),
                         (item.get('description', ''), 1.0)):
        text = clean(text)
        terms = content_tokens(text) - author_terms
        # Binary presence within each field prevents repeated promotional prose
        # or an accidentally repeated description from multiplying a signal.
        result.update({term: weight for term in terms})
        words = [word.strip("'-") for word in re.findall(r"[a-z][a-z'-]{2,}", text.lower())]
        phrases = {f'{left} {right}' for left, right in zip(words, words[1:])
                   if left in terms and right in terms}
        result.update({phrase: .5 * weight for phrase in phrases})
    return result


def _item(example):
    return dict(title=example.title, author=example.author,
                description=example.description, categories=example.categories)


class LearnedArrivalRanker:
    """L2 logistic regression with sparse NumPy operations and fixed ordering.

    Minimize sum_i(s_i * logistic_loss_i) / sum_i(s_i)
             + regularization * sum_j(coef_j ** 2) / 2.
    Explicit choices and passes have sample weight 1; reads have read_weight.
    The intercept is unpenalized. Features combine title (1.5), category (2),
    and description (1) presence, plus adjacent bigrams at half field weight.
    Training-only IDF is log((1+n)/(1+df))+1; each document is L2 normalized.
    Thus regularization is independent of the number of training examples.

    Both explicit selected and passed works are required. Missing/unknown
    content uses the smoothed explicit-choice prior, with available=False on
    that prediction. No unlabeled arrival is treated as a pass.
    """

    def __init__(self, examples, *, regularization=.1, read_weight=.25, min_df=2):
        if not math.isfinite(regularization) or regularization <= 0:
            raise ValueError('regularization must be positive and finite')
        if not math.isfinite(read_weight) or read_weight < 0:
            raise ValueError('read_weight must be nonnegative and finite')
        if not isinstance(min_df, int) or isinstance(min_df, bool) or min_df < 1:
            raise ValueError('min_df must be a positive integer')
        self.regularization = regularization
        self.read_weight = read_weight
        self.min_df = min_df
        self.available = False
        self.vocabulary = {}
        self.terms = []
        self.idf = np.empty(0)
        self.coefficients = np.empty(0)
        # Exact work duplicates never receive extra weight. Callers still own
        # cross-format decision resolution and time/author holdout isolation.
        ordered = sorted(examples, key=lambda ex: (repr(ex.key), ex.label,
                                                   ex.description, repr(ex.categories)))
        unique = {}
        for example in ordered:
            if example.label in POSITIVE_LABELS or example.label == 'pass' or (
                    example.label == 'read' and read_weight > 0):
                unique.setdefault(example.key, example)
        rows = list(unique.values())
        selected = sum(ex.label in POSITIVE_LABELS for ex in rows)
        passed = sum(ex.label == 'pass' for ex in rows)
        reads = sum(ex.label == 'read' for ex in rows)
        self.prior = (selected + 1) / (selected + passed + 2)
        self.intercept = math.log(self.prior / (1 - self.prior))
        self.training_summary = dict(selected_examples=selected, pass_examples=passed,
                                     read_examples=reads, vocabulary_size=0,
                                     regularization=regularization, read_weight=read_weight,
                                     min_df=min_df, iterations=0,
                                     score_meaning='0–100 normalized learned content alignment; not a probability.')
        if not selected or not passed:
            self.training_summary['fallback_reason'] = 'Both selected and passed examples are needed.'
            return
        documents = [_features(_item(ex)) for ex in rows]
        frequencies = Counter(term for document in documents for term in document)
        self.terms = sorted(term for term, count in frequencies.items() if count >= min_df)
        self.vocabulary = {term: index for index, term in enumerate(self.terms)}
        self.training_summary['vocabulary_size'] = len(self.terms)
        if not self.terms:
            self.training_summary['fallback_reason'] = 'No repeated content features are available.'
            return
        self.idf = np.array([math.log((1 + len(rows)) / (1 + frequencies[term])) + 1
                             for term in self.terms])
        row_indices, col_indices, values = [], [], []
        for row, document in enumerate(documents):
            columns, weights = self._vector(document)
            row_indices.extend([row] * len(columns))
            col_indices.extend(columns)
            values.extend(weights)
        row_indices = np.asarray(row_indices, dtype=np.intp)
        col_indices = np.asarray(col_indices, dtype=np.intp)
        values = np.asarray(values, dtype=float)
        labels = np.asarray([ex.label != 'pass' for ex in rows], dtype=float)
        sample_weights = np.asarray([read_weight if ex.label == 'read' else 1.0 for ex in rows])
        sample_weights /= sample_weights.sum()
        weighted_prior = float(np.dot(sample_weights, labels))
        self.intercept = math.log(weighted_prior / (1 - weighted_prior))
        params = np.zeros(len(self.terms) + 1)
        params[-1] = self.intercept
        accelerated = params.copy()
        momentum = 1.0
        # ||[x_i,1]||² <= 2 gives a logistic Hessian bound of .5.
        step = 1.0 / (.5 + regularization)
        for iteration in range(600):
            logits = np.bincount(row_indices, weights=values * accelerated[col_indices],
                                 minlength=len(rows)) + accelerated[-1]
            probabilities = 1.0 / (1.0 + np.exp(-np.clip(logits, -40, 40)))
            residual = sample_weights * (probabilities - labels)
            gradient = np.empty_like(params)
            gradient[:-1] = np.bincount(col_indices, weights=values * residual[row_indices],
                                        minlength=len(self.terms)) + regularization * accelerated[:-1]
            gradient[-1] = residual.sum()
            if float(np.max(np.abs(gradient))) < 1e-7:
                params = accelerated
                break
            updated = accelerated - step * gradient
            next_momentum = (1 + math.sqrt(1 + 4 * momentum ** 2)) / 2
            accelerated = updated + ((momentum - 1) / next_momentum) * (updated - params)
            params, momentum = updated, next_momentum
        self.coefficients = params[:-1]
        self.intercept = float(params[-1])
        self.available = True
        self.training_summary['iterations'] = iteration + 1

    def _vector(self, document):
        columns = sorted(self.vocabulary[term] for term in document if term in self.vocabulary)
        weights = np.asarray([document[self.terms[column]] * self.idf[column] for column in columns])
        norm = float(np.linalg.norm(weights))
        return np.asarray(columns, dtype=np.intp), weights / norm if norm else weights

    def predict(self, item):
        """Return a choice probability estimate and signed learned term evidence."""
        document = _features(item)
        columns, values = self._vector(document)
        usable = bool(len(columns))
        result = dict(probability=self.prior, score=None, available=False, metadata_usable=usable,
                      evidence={'positive_terms': [], 'negative_terms': []})
        if not self.available or not usable:
            return result
        contributions = values * self.coefficients[columns]
        content_alignment = float(contributions.sum())
        logit = self.intercept + content_alignment
        probability = 1 / (1 + math.exp(-max(-40, min(40, logit))))
        coefficient_norm = float(np.linalg.norm(self.coefficients))
        score = max(0.0, min(100.0, 50.0 + 50.0 * content_alignment / max(coefficient_norm, 1e-15)))
        terms = [(self.terms[column], float(value)) for column, value in zip(columns, contributions)]
        positive = sorted((pair for pair in terms if pair[1] > 0), key=lambda pair: (-pair[1], pair[0]))[:5]
        negative = sorted((pair for pair in terms if pair[1] < 0), key=lambda pair: (pair[1], pair[0]))[:5]
        evidence = lambda pairs: [dict(term=term, contribution=round(value, 6)) for term, value in pairs]
        result.update(probability=probability, score=score, available=True,
                      evidence=dict(positive_terms=evidence(positive), negative_terms=evidence(negative)))
        return result


class NeighborArrivalRanker:
    """Compare nearby selections, reads and passes with equal class capacity.

    Each author contributes at most one neighbor to each signal. This avoids a
    prolific author's catalog acting as many independent preference decisions.
    Scores use class-normalized cosine evidence and are not probabilities.
    """
    def __init__(self, examples, *, neighbors=3, read_weight=.5, pass_weight=1.0, min_df=2):
        if neighbors < 1 or min_df < 1 or read_weight < 0 or pass_weight < 0:
            raise ValueError('Neighbor parameters must be positive (weights may be zero).')
        self.neighbors,self.read_weight,self.pass_weight = neighbors,read_weight,pass_weight
        self.examples=sorted({ex.key:ex for ex in examples
                              if ex.label in POSITIVE_LABELS|{'read','pass'}}.values(),key=lambda ex:ex.key)
        self.training_summary=dict(selected_examples=sum(ex.label in POSITIVE_LABELS for ex in self.examples),
            pass_examples=sum(ex.label=='pass' for ex in self.examples),
            read_examples=sum(ex.label=='read' for ex in self.examples),neighbors=neighbors,
            read_weight=read_weight,pass_weight=pass_weight)
        self.available=bool(self.training_summary['pass_examples'] and
                            (self.training_summary['selected_examples'] or
                             read_weight and self.training_summary['read_examples']))
        documents=[_features(_item(ex)) for ex in self.examples]
        df=Counter(term for document in documents for term in document)
        self.idf={term:math.log((1+len(documents))/(1+n))+1 for term,n in df.items() if n>=min_df}
        self.index={}
        for i,document in enumerate(documents):
            vector={term:weight*self.idf[term] for term,weight in document.items() if term in self.idf}
            norm=math.sqrt(sum(weight*weight for weight in vector.values()))
            if norm:
                for term,weight in vector.items():
                    self.index.setdefault(term,[]).append((i,weight/norm))
        self.training_summary['vocabulary_size']=len(self.idf)

    def predict(self,item):
        document=_features(item)
        vector={term:weight*self.idf[term] for term,weight in document.items() if term in self.idf}
        norm=math.sqrt(sum(weight*weight for weight in vector.values()))
        if not self.available or not norm:
            return dict(available=False,metadata_usable=False,score=None,evidence={})
        similarities=Counter()
        from .library_activity import work_key
        identity=work_key(item.get('title',''),item.get('author',''))
        for term,weight in vector.items():
            for i,value in self.index.get(term,()):
                if self.examples[i].key != identity:
                    similarities[i] += value*weight/norm
        groups={'selected':[],'read':[],'pass':[]}
        used={label:set() for label in groups}
        for i,similarity in sorted(similarities.items(),key=lambda pair:(-pair[1],self.examples[pair[0]].key)):
            ex=self.examples[i]
            label='selected' if ex.label in POSITIVE_LABELS else ex.label
            author=ex.key[1]
            if author not in used[label] and len(groups[label])<self.neighbors:
                groups[label].append((similarity,ex))
                used[label].add(author)
        strength={label:sum(s for s,_ in matches)/self.neighbors for label,matches in groups.items()}
        positive=max(strength['selected'],self.read_weight*strength['read'])
        score=max(0.,min(100.,50+50*(positive-self.pass_weight*strength['pass'])))
        evidence={label:[dict(title=ex.title,author=ex.author,similarity=round(s,4)) for s,ex in matches]
                  for label,matches in groups.items()}
        return dict(available=True,metadata_usable=True,score=score,evidence=evidence)
