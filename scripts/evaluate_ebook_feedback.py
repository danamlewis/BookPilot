#!/usr/bin/env python3
"""Read-only, work-grouped evaluation of ebook feedback ranking."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Recommendation, LibraryActivity, AuthorCatalogBook, Author, Book
from src.library_activity import work_key
from src.ebook_feedback import build_ebook_feedback, apply_ebook_feedback
from src.preference_scoring import build_preference_profile, score_catalog_item


def evaluate(session):
    profile = build_ebook_feedback(session)
    ebook_keys = {work_key(r.title, r.author) for r in session.query(Recommendation).filter_by(format='ebook')}
    ebook_keys.update((r.title_key, r.author_key) for r in session.query(LibraryActivity).filter_by(format='ebook', status='confirmed'))
    positive = [ex for key, ex in profile.examples.items() if key in ebook_keys
                and ex.label in ('saved', 'hold', 'borrow') and key not in profile.eligible_read_keys]
    negative = [ex for key, ex in profile.examples.items() if key in ebook_keys and ex.label == 'pass']
    result = dict(positive_titles=len(positive), passed_titles=len(negative), folds=5,
                  profile=profile.summary,
                  method='Five-fold work-grouped saved/confirmed-library-choice versus passed ebook ordering',
                  note='Retrospective diagnostic; held-out works are removed from both feedback and baseline save tokens. Uses cached metadata only.')
    if len(positive) < 5 or len(negative) < 5:
        return dict(result, available=False, reason='At least five usable selected and passed ebooks are needed.')
    catalogs = {}
    for row, author in session.query(AuthorCatalogBook, Author).join(Author):
        for name in (author.name, author.normalized_name):
            key = work_key(row.title, name)
            if key not in catalogs or len(row.description or '') > len(catalogs[key].description or ''):
                catalogs[key] = row
    counts = Counter(work_key(b.title, b.author)[1] for b in session.query(Book))
    counts.update(work_key(r.title, r.author)[1] for r in session.query(Recommendation).filter_by(already_read=True))
    folds = [[] for _ in range(5)]
    for group in (positive, negative):
        ordered = sorted(group, key=lambda ex: hashlib.sha256(repr(ex.key).encode()).hexdigest())
        for index, ex in enumerate(ordered):
            folds[index % 5].append(ex)
    pairs = before_correct = after_correct = 0
    adjustments = []
    for heldout in folds:
        keys = {ex.key for ex in heldout}
        trained = profile.without(keys)
        baseline_profile = build_preference_profile(session, exclude_saved_keys=keys)
        predictions = {'positive': [], 'negative': []}
        for ex in heldout:
            catalog = catalogs.get(ex.key) or AuthorCatalogBook(
                title=ex.title, description=ex.description,
                categories=', '.join(ex.categories), series_name=ex.series)
            baseline = score_catalog_item(baseline_profile, catalog, counts[ex.key[1]])
            item = dict(title=ex.title, author=ex.author, description=catalog.description or '',
                        categories=catalog.categories or '', series=catalog.series_name or '')
            adjusted = apply_ebook_feedback(trained, item, baseline)
            label = 'negative' if ex.label == 'pass' else 'positive'
            predictions[label].append((baseline['match_score'], adjusted['match_score']))
            adjustments.append(dict(title=ex.title, author=ex.author, signal=ex.label,
                                    baseline=baseline['match_score'], score=adjusted['match_score'],
                                    adjustment=adjusted['match_score'] - baseline['match_score']))
        for old_pos, new_pos in predictions['positive']:
            for old_neg, new_neg in predictions['negative']:
                pairs += 1
                before_correct += 1 if old_pos > old_neg else 0.5 if old_pos == old_neg else 0
                after_correct += 1 if new_pos > new_neg else 0.5 if new_pos == new_neg else 0
    before, after = before_correct / pairs, after_correct / pairs
    return dict(result, available=True, comparisons=pairs,
                baseline_ordering_accuracy=round(before, 4), feedback_ordering_accuracy=round(after, 4),
                change_percentage_points=round(100 * (after - before), 2),
                largest_demotions=sorted(adjustments, key=lambda r: r['adjustment'])[:10],
                largest_promotions=sorted(adjustments, key=lambda r: -r['adjustment'])[:10])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default='data/bookpilot.db')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    uri = Path(args.db).resolve().as_uri().replace('file://', 'file:')
    engine = create_engine('sqlite:///' + uri + '?mode=ro&uri=true')
    with Session(engine) as session:
        result = evaluate(session)
    engine.dispose()
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps({k: v for k, v in result.items() if not k.startswith('largest_')}, indent=2))


if __name__ == '__main__':
    main()
