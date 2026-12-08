"""Author-isolated model selection and a separately opened arrivals holdout.

Unreviewed arrivals are never negative labels. Metrics measure selection versus
explicit Pass, not enjoyment, completion, or the probability of any future loan.
"""
from collections import Counter
import hashlib
import json
import math
from datetime import datetime, timezone

import numpy as np

from .arrival_preferences import Example, LegacyArrivalProfile
from .arrival_evaluation import group_folds, load_evaluation_dataset
from .arrival_ranker import LearnedArrivalRanker, NeighborArrivalRanker, learned_score, hybrid_score


CONFIGURATIONS = [dict(regularization=r, read_weight=w, min_df=2)
                  for r in (0.01, 0.1, 1.0) for w in (0.0, 0.25)]


def item_for(ex):
    return dict(title=ex.title, author=ex.author, description=ex.description,
                categories=list(ex.categories), series=ex.series)


def labeled(ex):
    return ex.label in ('saved', 'hold', 'borrow', 'pass')


def metrics(labels, scores):
    """Tie-aware AUC and shortlist metrics with deterministic input ordering."""
    labels, scores = np.asarray(labels), np.asarray(scores, dtype=float)
    if labels.ndim != 1 or scores.ndim != 1 or len(labels) != len(scores):
        raise ValueError('Labels and scores must be equally sized one-dimensional sequences.')
    if not np.all(np.isin(labels, (0,1))) or not np.all(np.isfinite(scores)):
        raise ValueError('Labels must be binary and scores finite.')
    labels = labels.astype(int)
    positive, negative = scores[labels == 1], scores[labels == 0]
    if not len(positive) or not len(negative):
        return {'available': False, 'selected': int(sum(labels)), 'passed': int(sum(1-labels))}
    pairs = positive[:, None] - negative
    auc = float(np.mean((pairs > 0) + 0.5 * (pairs == 0)))
    order = np.argsort(-scores, kind='stable')
    ordered = labels[order]
    precision = np.cumsum(ordered) / np.arange(1, len(ordered)+1)
    k = min(10, len(labels))
    discounts = 1 / np.log2(np.arange(2, k+2))
    ideal = sum(discounts[:min(k, int(sum(labels)))])
    return dict(available=True, selected=int(sum(labels)), passed=int(sum(1-labels)),
                auc=round(auc, 6), average_precision=round(float(sum(precision*ordered)/sum(labels)), 6),
                top_10_selected=int(sum(ordered[:k])),
                precision_at_10=round(float(sum(ordered[:k])/k), 6),
                ndcg_at_10=round(float(sum(ordered[:k]*discounts)/ideal), 6))


def subset_legacy(baseline, excluded_authors):
    """Rebuild baseline IDF using only allowed training authors, including sparse reads."""
    result = LegacyArrivalProfile.__new__(LegacyArrivalProfile)
    result.docs = {k: v for k, v in baseline.docs.items() if k[1] not in excluded_authors}
    result.counts = Counter({k:v for k,v in baseline.counts.items() if k not in excluded_authors})
    df = Counter(t for doc in result.docs.values() for t in doc['tokens'])
    result.weights = {t:math.log((1+len(result.docs))/(1+n))+1 for t,n in df.items()}
    result.norms = {k:result.norm(doc['tokens']) for k,doc in result.docs.items()}
    return result


def previous_score(profile, baseline, item):
    score, topic, _, count = baseline.assess(item)
    return profile.assess(item, score, topic, familiar=bool(count))['score']


def dataset_fingerprint(dataset, baseline=None):
    # Includes training labels/content and reservation identities, but no test outcomes.
    rows = [(ex.key, ex.title, ex.author, ex.label, ex.description, ex.categories, ex.series, sorted(ex.tokens))
            for ex in sorted(dataset.development, key=lambda ex:ex.key)]
    legacy = None if baseline is None else [
        [(k, doc['title'],doc['author'],sorted(doc['tokens'])) for k,doc in sorted(baseline.docs.items())
         if k[1] not in dataset.reserved_authors],
        sorted((k,v) for k,v in baseline.counts.items() if k not in dataset.reserved_authors)]
    raw = json.dumps([rows, sorted(dataset.reserved_authors),
                      getattr(dataset,'author_groups',{}),legacy], sort_keys=True).encode()
    return hashlib.sha256(raw).hexdigest()


def tune(session, seeds=(0, 1, 2), configurations=None):
    dataset = load_evaluation_dataset(session)
    choices = configurations or CONFIGURATIONS
    outcomes = [ex for ex in dataset.development if labeled(ex)]
    summary = dict(dataset.summary)
    if sum(ex.label != 'pass' for ex in outcomes) < 5 or sum(ex.label == 'pass' for ex in outcomes) < 5:
        return dict(available=False, reason='Need five selected and five passed development works.', dataset=summary)
    baseline = LegacyArrivalProfile(session)
    runs = []
    for seed in seeds:
        groups = getattr(dataset,'author_groups',{})
        folds = group_folds(outcomes, folds=5, seed=seed, author_groups=groups)
        for fold_number, heldout in enumerate(folds):
            if not heldout:
                continue
            heldout_authors = {ex.key[1] for ex in heldout}
            heldout_groups = {groups.get(a,a) for a in heldout_authors}
            excluded = (dataset.reserved_authors | heldout_authors |
                        {a for a,g in groups.items() if g in heldout_groups})
            profile = dataset.profile.without_authors(excluded)
            legacy = subset_legacy(baseline, excluded)
            labels = [int(ex.label != 'pass') for ex in heldout]
            old = [previous_score(profile, legacy, item_for(ex)) for ex in heldout]
            before = metrics(labels, old)
            if not before['available']:
                continue
            results = []
            for config in choices:
                model = LearnedArrivalRanker(profile.examples.values(), **config)
                scores = [learned_score(model,item_for(ex),old[i]) for i,ex in enumerate(heldout)]
                results.append(metrics(labels, scores))
            runs.append(dict(seed=seed, fold=fold_number, baseline=before, candidates=results))
    if not runs:
        return dict(available=False, reason='Author folds have no comparable outcomes.', dataset=summary)
    candidates = []
    for i, config in enumerate(choices):
        aucs = [r['candidates'][i]['auc'] for r in runs]
        candidates.append(dict(config=config, mean_auc=round(float(np.mean(aucs)),6),
                               auc_std=round(float(np.std(aucs)),6),
                               mean_average_precision=round(float(np.mean([r['candidates'][i]['average_precision'] for r in runs])),6),
                               wins=sum(r['candidates'][i]['auc'] > r['baseline']['auc'] for r in runs)))
    winner = max(candidates, key=lambda c:(c['mean_auc'], c['mean_average_precision'], c['config']['regularization']))
    baseline_auc = float(np.mean([r['baseline']['auc'] for r in runs]))
    return dict(available=True, stage='development_only', dataset=summary,
                fingerprint=dataset_fingerprint(dataset,baseline), seeds=list(seeds), folds=5,
                primary_metric='Mean within-fold author-isolated AUC; each fold removes all of its authors, including reads.',
                baseline_mean_auc=round(baseline_auc,6), candidates=candidates,
                selected_config=winner['config'],
                development_improved=winner['mean_auc'] > baseline_auc,
                holdout_used_for_selection=False, runs=runs)


def paired_author_bootstrap(examples, labels, before, after, repeats=2000, author_groups=None):
    """Resample authors, not positive/negative pairs (those pairs are dependent)."""
    groups = author_groups or {}
    identities = [groups.get(ex.key[1],ex.key[1]) for ex in examples]
    authors = sorted(set(identities))
    by_author = {a:[i for i,identity in enumerate(identities) if identity == a] for a in authors}
    rng = np.random.default_rng(20261015)
    differences = []
    for _ in range(repeats):
        indices = [i for a in rng.choice(authors, size=len(authors), replace=True) for i in by_author[a]]
        y = [labels[i] for i in indices]
        old = metrics(y, [before[i] for i in indices])
        if old['available']:
            new = metrics(y, [after[i] for i in indices])
            differences.append(new['auc']-old['auc'])
    if not differences:
        return {'available': False}
    lo, hi = np.quantile(differences, [0.025,0.975])
    return dict(available=True, repeats=len(differences), unit='author',
                auc_change_95_percent_interval=[round(float(lo),6), round(float(hi),6)],
                resampled_fraction_improved=round(float(np.mean(np.asarray(differences)>0)),6))


def test_holdout(session, selection, bootstrap_repeats=2000):
    dataset = load_evaluation_dataset(session)
    raw_baseline = LegacyArrivalProfile(session)
    if selection.get('fingerprint') != dataset_fingerprint(dataset,raw_baseline):
        raise ValueError('Development data changed after selection. Re-run tuning on the same database snapshot.')
    config = selection['selected_config']
    examples = sorted(dataset.holdout, key=lambda ex:ex.key)
    if any(not labeled(ex) for ex in examples):
        raise ValueError('Holdout outcomes must be explicit selections or passes.')
    labels = [int(ex.label != 'pass') for ex in examples]
    profile = dataset.profile.without_authors(dataset.reserved_authors)
    baseline = subset_legacy(raw_baseline, dataset.reserved_authors)
    model = LearnedArrivalRanker(profile.examples.values(), **config)
    items = [dataset.arrival_items[ex.key] for ex in examples]
    old = [previous_score(profile, baseline, item) for item in items]
    predictions = [model.predict(item) for item in items]
    new = [learned_score(model,item,old[i]) for i,item in enumerate(items)]
    before, after = metrics(labels,old), metrics(labels,new)
    temporal_profile = dataset.temporal_profile
    temporal_baseline = LegacyArrivalProfile.from_examples(dataset.temporal, temporal_profile.author_counts)
    temporal_model = LearnedArrivalRanker(dataset.temporal, **config)
    temporal_old = [previous_score(temporal_profile, temporal_baseline, item) for item in items]
    temporal_new = [learned_score(temporal_model,item,temporal_old[i]) for i,item in enumerate(items)]
    pool = sorted(dataset.arrival_items.items())
    pool_old = {key:previous_score(profile, baseline, item) for key,item in pool}
    pool_new = {key:learned_score(model,item,pool_old[key]) for key,item in pool}
    rows = []
    for i,ex in enumerate(examples):
        rows.append(dict(title=ex.title, author=ex.author, outcome=ex.label,
                         previous_score=round(old[i],4), learned_score=round(new[i],4),
                         previous_pool_percentile=round(100*sum(s<pool_old[ex.key] for s in pool_old.values())/max(1,len(pool)),2),
                         learned_pool_percentile=round(100*sum(s<pool_new[ex.key] for s in pool_new.values())/max(1,len(pool)),2),
                         evidence=predictions[i].get('evidence',{})))
    return dict(available=before['available'], stage='frozen_new_author_holdout', dataset=dataset.summary,
                fingerprint=selection['fingerprint'], selected_config=config,
                baseline='Full shipped feedback ranking, with all reserved authors removed from every profile.',
                previous=before, learned=after,
                uncertainty=paired_author_bootstrap(examples,labels,old,new,bootstrap_repeats,
                                                    author_groups=dataset.author_groups),
                temporal_sensitivity=dict(previous=metrics(labels,temporal_old), learned=metrics(labels,temporal_new),
                    available=temporal_model.available,
                    training=dict(Counter(ex.label for ex in dataset.temporal)),
                    note='Training labels/metadata precede first arrival. Hyperparameters selected on later non-holdout authors; not a fully prospective historical test.'),
                limitations=[
                    'Outcomes are Save, confirmed Hold/Borrow, or explicit Pass; they do not measure enjoyment or completion.',
                    'Primary test is author-isolated retrospective transfer using current non-holdout decisions and cached metadata, not a historical replay.',
                    'Scores are ranking signals, not calibrated probabilities of selecting or enjoying a book.',
                    'Only reviewed arrivals have outcome labels; discovery-pool percentiles include unlabeled arrivals without treating them as passes.',
                    'A small, exposure-biased cohort cannot establish general future improvement; retain fresh future arrivals for another test.'
                ], predictions=rows)


HYBRID_CONFIGURATIONS = (
    [dict(family='logistic',regularization=1.0,read_weight=w,min_df=2,blend=blend)
     for w in (0.0,0.25) for blend in (0.25,0.5,1.0)] +
    [dict(family='neighbors',neighbors=k,read_weight=.5,pass_weight=1.0,min_df=2,blend=blend)
     for k in (1,3) for blend in (0.5,1.0,2.0)])


def _excluded(dataset, examples):
    identities = {ex.key[1] for ex in examples}
    return dataset.author_aliases(identities)


def _hybrid_predictions(dataset, raw_baseline, training_exclusions, heldout, configs):
    profile = dataset.profile.without_authors(training_exclusions)
    baseline = subset_legacy(raw_baseline,training_exclusions)
    items = [dataset.arrival_items[ex.key] for ex in heldout]
    old = [previous_score(profile,baseline,item) for item in items]
    predictions = []
    cache = {}
    for config in configs:
        params = {k:v for k,v in config.items() if k not in ('blend','family')}
        signature = (config.get('family','logistic'),tuple(sorted(params.items())))
        if signature not in cache:
            model_type = NeighborArrivalRanker if config.get('family')=='neighbors' else LearnedArrivalRanker
            model = model_type(profile.examples.values(),**params)
            cache[signature] = model
        blend = config['blend']
        predictions.append([hybrid_score(cache[signature],item,old[i],blend) for i,item in enumerate(items)])
    return old,predictions


def _choose_hybrid(dataset, baseline, outcomes, excluded, configs, seed, folds):
    comparisons, baseline_correct = 0,0.0
    correct = [0.0]*len(configs)
    for heldout in group_folds(outcomes,folds=folds,seed=seed,author_groups=dataset.author_groups):
        labels = [int(ex.label != 'pass') for ex in heldout]
        old,predictions = _hybrid_predictions(dataset,baseline,excluded|_excluded(dataset,heldout),heldout,configs)
        before = metrics(labels,old)
        if not before['available']:
            continue
        weight = before['selected']*before['passed']
        comparisons += weight
        baseline_correct += weight*before['auc']
        for i,scores in enumerate(predictions):
            correct[i] += weight*metrics(labels,scores)['auc']
    if not comparisons:
        return None,{'reason':'No comparable inner folds.'}
    average = [n/comparisons for n in correct]
    baseline_auc = baseline_correct/comparisons
    winner = max(range(len(configs)),key=lambda i:(average[i],-configs[i]['blend'],-configs[i]['read_weight']))
    # Retain the shipped ranker if none of the inner candidates beats it.
    selected = configs[winner] if average[winner] > baseline_auc else None
    return selected,dict(baseline_auc=round(baseline_auc,6),
                         candidates=[dict(config=c,auc=round(a,6)) for c,a in zip(configs,average)],
                         comparisons=comparisons)


def nested_arrival_validation(session, seeds=(0,1,2), configurations=None, bootstrap_repeats=2000):
    """Retest adaptation to library choices, selecting weights inside each split.

    The first independent holdout rejected a pure content model. This second
    experiment reuses that cohort transparently as nested validation. Each
    outer author receives predictions from a model whose fitting AND inner
    hyperparameter selection excluded all of that author's works/aliases.
    """
    dataset = load_evaluation_dataset(session)
    baseline = LegacyArrivalProfile(session)
    configs = configurations or HYBRID_CONFIGURATIONS
    outcomes = sorted(dataset.holdout,key=lambda ex:ex.key)
    if sum(ex.label != 'pass' for ex in outcomes)<10 or sum(ex.label=='pass' for ex in outcomes)<10:
        return dict(available=False,reason='Need ten selected and ten passed arrivals for nested validation.')
    before_by_key,after_by_key = {},{}
    runs = []
    for seed in seeds:
        seed_old,seed_new = {},{}
        for fold,heldout in enumerate(group_folds(outcomes,folds=5,seed=seed,
                                                  author_groups=dataset.author_groups)):
            exclusions = _excluded(dataset,heldout)
            training_outcomes = [ex for ex in outcomes if ex.key[1] not in exclusions]
            selected,inner = _choose_hybrid(dataset,baseline,training_outcomes,exclusions,configs,seed+17,3)
            old,predicted = _hybrid_predictions(dataset,baseline,exclusions,heldout,[selected] if selected else [])
            new = predicted[0] if selected else old
            labels = [int(ex.label != 'pass') for ex in heldout]
            runs.append(dict(seed=seed,fold=fold,selected_config=selected,inner=inner,
                             previous=metrics(labels,old),hybrid=metrics(labels,new)))
            for ex,a,b in zip(heldout,old,new):
                seed_old[ex.key],seed_new[ex.key] = a,b
                before_by_key.setdefault(ex.key,[]).append(a)
                after_by_key.setdefault(ex.key,[]).append(b)
        # Every work appears exactly once in each outer pass.
        if len(seed_old) != len(outcomes):
            raise ValueError('Outer validation did not predict each outcome exactly once.')
    labels = [int(ex.label != 'pass') for ex in outcomes]
    old = [float(np.mean(before_by_key[ex.key])) for ex in outcomes]
    new = [float(np.mean(after_by_key[ex.key])) for ex in outcomes]
    selected,final_inner = _choose_hybrid(dataset,baseline,outcomes,set(),configs,20261015,5)
    weights=[run['previous']['selected']*run['previous']['passed'] for run in runs]
    weight_sum=sum(weights)
    within_fold={name:round(sum(weight*run[name]['auc'] for weight,run in zip(weights,runs))/weight_sum,6)
                 for name in ('previous','hybrid')}
    return dict(available=True,stage='nested_author_validation_after_failed_holdout',
                dataset=dataset.summary,seeds=list(seeds),outer_folds=5,inner_folds=3,
                previous=metrics(labels,old),hybrid=metrics(labels,new),
                within_fold_auc=within_fold,
                uncertainty=paired_author_bootstrap(outcomes,labels,old,new,bootstrap_repeats,
                                                    author_groups=dataset.author_groups),
                selected_config=selected,final_selection=final_inner,
                fingerprint=dataset_fingerprint(dataset,baseline),
                method='Residual hybrid: old score + blend*(content score-50). Each outer author excluded from fitting and inner selection; three out-of-fold scores per work.',
                note='Retest on the reused arrivals cohort, not a fresh independent holdout. Training uses other authors\' arrival choices available today. Requires future-arrival confirmation.',
                runs=runs,
                predictions=[dict(title=ex.title,author=ex.author,outcome=ex.label,
                                  previous_score=round(a,4),hybrid_score=round(b,4))
                             for ex,a,b in zip(outcomes,old,new)])


def prospective_predictions(session, selection):
    """Record predictions for undecided discoveries before their outcomes exist."""
    from .library_activity import work_key
    from .models import Recommendation, LibraryActivity
    from .arrival_preferences import build_arrival_preferences
    dataset=load_evaluation_dataset(session)
    # Historical evaluation conservatively omits ambiguous/undated labels.
    # A forward forecast must instead reproduce the actual production profile.
    dataset.profile=build_arrival_preferences(session)
    dataset.development=list(dataset.profile.examples.values())
    dataset.reserved_authors=set()
    baseline=LegacyArrivalProfile(session)
    decided={work_key(r.title,r.author) for r in session.query(Recommendation)
             if r.thumbs_up or r.thumbs_down or r.already_read or r.non_english or r.duplicate}
    decided.update((r.title_key,r.author_key) for r in session.query(LibraryActivity))
    keys=sorted(set(dataset.arrival_items)-decided-dataset.profile.eligible_read_keys)
    config=selection.get('selected_config')
    examples=[Example(key,dataset.arrival_items[key]['title'],dataset.arrival_items[key]['author'],set(),'unlabeled')
              for key in keys]
    old,new=_hybrid_predictions(dataset,baseline,set(),examples,[config] if config else [])
    scores=new[0] if config else old
    return dict(stage='prospective_predictions',recorded_at=datetime.now(timezone.utc).isoformat(),
                selected_config=config,training_fingerprint=dataset_fingerprint(dataset,baseline),
                training_mode='production_profile',
                note='Unreviewed works only. Preserve this file; evaluate later without recomputing these scores.',
                predictions=[dict(work_key=list(ex.key),title=ex.title,author=ex.author,
                                  previous_score=a,hybrid_score=b,payload=dataset.arrival_items[ex.key])
                             for ex,a,b in zip(examples,old,scores)])


def evaluate_prospective(session, recorded):
    """Score a preserved forecast against subsequent explicit decisions only."""
    from .library_activity import work_key
    from .models import Book, Recommendation, LibraryActivity
    from collections import defaultdict
    if recorded.get('stage') != 'prospective_predictions':
        raise ValueError('Expected a preserved prospective prediction file.')
    cutoff=datetime.fromisoformat(recorded['recorded_at']).astimezone(timezone.utc).replace(tzinfo=None)
    recs,activities=defaultdict(list),defaultdict(list)
    for row in session.query(Recommendation):
        recs[work_key(row.title,row.author)].append(row)
    for row in session.query(LibraryActivity):
        activities[(row.title_key,row.author_key)].append(row)
    loans={work_key(row.title,row.author) for row in session.query(Book)
           if row.created_at and row.created_at>cutoff and row.borrowed_date and row.borrowed_date>cutoff}
    labels,old,new,examples,rows=[],[],[],[],[]
    for prediction in recorded['predictions']:
        key=tuple(prediction['work_key'])
        decisions=recs[key]
        handoffs=activities[key]
        if any(r.non_english or r.duplicate or r.already_read for r in decisions):
            continue
        passed=any(r.thumbs_down and r.feedback_date and r.feedback_date>cutoff for r in decisions)
        confirmed=any(r.status in ('confirmed','read') and r.confirmed_at and r.confirmed_at>cutoff for r in handoffs)
        saved=any(r.thumbs_up and not r.thumbs_down and r.feedback_date and r.feedback_date>cutoff
                  and not any(h.format==r.format and h.status!='confirmed' and not h.previously_saved
                              for h in handoffs) for r in decisions)
        selected=confirmed or saved or key in loans
        if selected==passed:
            continue
        labels.append(int(selected)); old.append(prediction['previous_score']); new.append(prediction['hybrid_score'])
        examples.append(Example(key,prediction['title'],prediction['author'],set(),'saved' if selected else 'pass'))
        rows.append(dict(title=prediction['title'],author=prediction['author'],outcome='selected' if selected else 'pass',
                         previous_score=old[-1],hybrid_score=new[-1]))
    return dict(stage='prospective_evaluation',recorded_at=recorded['recorded_at'],
                evaluated_at=datetime.now(timezone.utc).isoformat(),selected_config=recorded['selected_config'],
                forecast_works=len(recorded['predictions']),labeled_works=len(labels),
                previous=metrics(labels,old),hybrid=metrics(labels,new),
                uncertainty=paired_author_bootstrap(examples,labels,old,new,
                    author_groups=load_evaluation_dataset(session).author_groups),
                note='Uses stored predictions without refitting; only later explicit selections/passes are labeled.',
                predictions=rows)
