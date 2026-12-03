"""Read-only, author-isolated datasets for arrival ranking evaluation.

Labels record selections and passes, not whether a reader enjoyed a book.
The temporal dataset uses only labels and metadata rows timestamped before
the first discovery. These timestamps cannot reconstruct historical edits to
mutable descriptions, so it remains a retrospective cached-metadata test.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import datetime
import hashlib
import json
from typing import Iterable

from sqlalchemy import select

from .arrival_preferences import (
    ArrivalPreferenceProfile, Example, build_arrival_preferences, clean, features,
)
from .library_activity import author_key, work_key
from .models import Author, AuthorCatalogBook, ArrivalItem, Book, LibraryActivity, Recommendation


SELECTED_LABELS = frozenset({'saved', 'hold', 'borrow'})


def _profile(examples, source, *, excluded_authors=(), read_keys=None, counts=None):
    excluded_authors = set(excluded_authors)
    examples = {ex.key: ex for ex in examples if ex.key[1] not in excluded_authors}
    eligible = source.eligible_read_keys if read_keys is None else read_keys
    eligible = {key for key in eligible if key[1] not in excluded_authors}
    author_counts = source.author_counts if counts is None else counts
    author_counts = Counter({key: value for key, value in author_counts.items() if key not in excluded_authors})
    summary = dict(source.summary)
    summary.update(read_examples=sum(ex.label == 'read' for ex in examples.values()),
                   selected_examples=sum(ex.label in SELECTED_LABELS for ex in examples.values()),
                   pass_examples=sum(ex.label == 'pass' for ex in examples.values()))
    return ArrivalPreferenceProfile(examples, author_counts, eligible, summary)


@dataclass
class EvaluationDataset:
    profile: ArrivalPreferenceProfile
    arrival_items: dict
    holdout: list[Example]
    reserved_authors: set[str]
    development: list[Example]
    temporal: list[Example]
    cutoff: datetime | None
    summary: dict
    temporal_read_keys: set[tuple]
    temporal_author_counts: Counter
    author_groups: dict[str, str]

    @property
    def new_author_arrivals(self):
        return self.arrival_items

    @property
    def development_profile(self):
        return _profile(self.development, self.profile, excluded_authors=self.reserved_authors)

    @property
    def temporal_profile(self):
        return _profile(self.temporal, self.profile, excluded_authors=self.reserved_authors,
                        read_keys=self.temporal_read_keys, counts=self.temporal_author_counts)

    def author_aliases(self, authors):
        """Expand held-out author keys to every recorded spelling of them."""
        authors = set(authors)
        groups = {self.author_groups.get(name, name) for name in authors}
        return authors | {name for name, group in self.author_groups.items() if group in groups}


def _payload(row):
    try:
        item = json.loads(row.payload)
    except (TypeError, ValueError):
        return None
    if not isinstance(item, dict) or not item.get('title') or not item.get('author'):
        return None
    return item


def _manual_save_dates(key, recs, activities):
    """Pending handoffs auto-save; they do not establish a positive label."""
    dates = []
    for rec in recs.get(key, ()):
        if not rec.thumbs_up or rec.thumbs_down or not rec.feedback_date:
            continue
        handoffs = [row for row in activities.get(key, ()) if row.format == rec.format]
        # A saved flag alongside a handoff is only independently established
        # when the original save predates it and the handoff says it existed.
        if handoffs and not all(row.previously_saved and row.requested_at
                                and rec.feedback_date < row.requested_at for row in handoffs):
            continue
        dates.append(rec.feedback_date)
    return dates


def load_evaluation_dataset(session) -> EvaluationDataset:
    """Freeze all unseen discovery authors before any fitting or scoring.

    All formats and library copies share a work identity. Lookup-only rows
    cannot set the discovery cutoff or enter the holdout. Unlabeled discovery
    authors are also reserved, preventing later labels from leaking into
    development. This function never writes or creates database tables.
    """
    source_profile = build_arrival_preferences(session)
    books = list(session.scalars(select(Book)))
    rec_rows = list(session.scalars(select(Recommendation)))
    activity_rows = list(session.scalars(select(LibraryActivity)))
    catalog_rows = list(session.scalars(select(AuthorCatalogBook)))
    authors = {row.id: row for row in session.scalars(select(Author))}
    recs, activities = defaultdict(list), defaultdict(list)
    for row in rec_rows:
        recs[work_key(row.title, row.author)].append(row)
    for row in activity_rows:
        item = _payload(row)
        if item:
            activities[work_key(item['title'], item['author'])].append(row)

    technical = {work_key(r.title, r.author) for r in rec_rows if r.non_english or r.duplicate}
    saved = {work_key(r.title, r.author) for r in rec_rows if r.thumbs_up}
    passed = {work_key(r.title, r.author) for r in rec_rows if r.thumbs_down}
    conflicts = (saved & passed) - source_profile.eligible_read_keys
    current = []
    dropped_pending = len({key for key in saved - technical - conflicts - source_profile.eligible_read_keys
                           if activities.get(key) and not _manual_save_dates(key, recs, activities)
                           and not any(row.status == 'confirmed' and row.action in {'hold', 'borrow'}
                                       and row.confirmed_at for row in activities[key])})
    for key, ex in sorted(source_profile.examples.items()):
        if key in technical or key in conflicts:
            continue
        if key in source_profile.eligible_read_keys:
            current.append(replace(ex, label='read'))
        elif ex.label == 'pass':
            current.append(ex)
        else:
            confirmed = [row for row in activities.get(key, ())
                         if row.status == 'confirmed' and row.action in {'hold', 'borrow'}
                         and row.confirmed_at]
            if confirmed:
                action = min(confirmed, key=lambda row: (row.confirmed_at, row.id)).action
                current.append(replace(ex, label=action))
            elif _manual_save_dates(key, recs, activities):
                current.append(replace(ex, label='saved'))
    profile = _profile(current, source_profile)

    # Normalize aliases already recorded on author rows before declaring an
    # author unseen. Current reading flags deliberately make this conservative.
    familiar = {author_key(row.author) for row in books}
    familiar.update(author_key(row.author) for row in rec_rows if row.already_read)
    aliases = [{author_key(row.name), author_key(row.normalized_name)} for row in authors.values()]
    author_groups = {}

    def representative(name):
        author_groups.setdefault(name, name)
        if author_groups[name] != name:
            author_groups[name] = representative(author_groups[name])
        return author_groups[name]

    for group in aliases:
        roots = {representative(name) for name in group}
        root = min(roots)
        for name in roots:
            author_groups[name] = root
    for name in list(author_groups):
        author_groups[name] = representative(name)
    for _ in range(len(aliases) + 1):
        expanded = familiar | {name for group in aliases if group & familiar for name in group}
        if expanded == familiar:
            break
        familiar = expanded
    arrivals, arrival_rows = {}, []
    lookup_count = 0
    for row in session.scalars(select(ArrivalItem)):
        item = _payload(row)
        if not item:
            continue
        if item.get('lookup_only'):
            lookup_count += 1
            continue
        arrival_rows.append((row, item))
        key = work_key(item['title'], item['author'])
        # Use a deterministic best available cached description. No outcome,
        # availability, or displayed ranking participates in this choice.
        old = arrivals.get(key)
        if old is None or len(clean(item.get('description'))) > len(clean(old.get('description'))):
            arrivals[key] = item
    cutoff = min((row.first_seen for row, _ in arrival_rows if row.first_seen), default=None)
    new_arrivals = {key: item for key, item in arrivals.items() if key[1] not in familiar}
    reserved = {key[1] for key in new_arrivals}
    for _ in range(len(aliases) + 1):
        expanded = reserved | {name for group in aliases if group & reserved for name in group}
        if expanded == reserved:
            break
        reserved = expanded
    holdout = [ex for ex in current if ex.key in new_arrivals
               and ex.label in SELECTED_LABELS | {'pass'}
               and ex.key not in profile.eligible_read_keys]
    development = [ex for ex in current if ex.key[1] not in reserved]

    def before(stamp):
        return cutoff is not None and stamp is not None and stamp < cutoff

    historical_books = [row for row in books if before(row.created_at) and before(row.borrowed_date)]
    historical_book_ids = {row.id: row for row in historical_books}
    read_keys = {work_key(row.title, row.author) for row in historical_books}
    read_keys.update(work_key(row.title, row.author) for row in rec_rows
                     if row.already_read and before(row.feedback_date))
    read_keys = {key for key in read_keys if key[1] not in reserved}
    temporal_counts = Counter(key[1] for key in {work_key(row.title, row.author) for row in historical_books}
                              if key[1] not in reserved)
    labels = {}
    for ex in development:
        key = ex.key
        if key in read_keys:
            labels[key] = 'read'
        else:
            events = [(r.feedback_date, 'pass') for r in recs[key] if r.thumbs_down and before(r.feedback_date)]
            events.extend((stamp, 'saved') for stamp in _manual_save_dates(key, recs, activities) if before(stamp))
            events.extend((r.confirmed_at, r.action) for r in activities[key]
                          if r.status == 'confirmed' and r.action in {'hold', 'borrow'} and before(r.confirmed_at))
            if events:
                labels[key] = min(events, key=lambda event: event[0])[1]

    metadata = {}

    def merge(item, key=None):
        key = key or work_key(item['title'], item['author'])
        if key not in labels:
            return
        old = metadata.setdefault(key, {'title': item['title'], 'author': item['author'],
                                       'description': '', 'categories': [], 'series': ''})
        description = clean(item.get('description', ''))
        if len(description) > len(old['description']):
            old['description'] = description
        categories = item.get('categories') or item.get('subjects') or []
        if isinstance(categories, str):
            categories = [categories]
        old['categories'] = list(dict.fromkeys([*old['categories'], *categories]))
        old['series'] = old['series'] or item.get('series', '')

    for row in historical_books:
        merge({'title': row.title, 'author': row.author})
    for row in rec_rows:
        if before(row.created_at) and before(row.feedback_date):
            merge({'title': row.title, 'author': row.author, 'categories': row.category or ''})
    for row in catalog_rows:
        author = authors.get(row.author_id)
        if not author or not before(row.fetched_at):
            continue
        item = {'title': row.title, 'author': author.name, 'description': row.description,
                'categories': row.categories or '', 'series': row.series_name or ''}
        merge(item)
        merge({**item, 'author': author.normalized_name})
        if row.is_read and row.matched_book_id in historical_book_ids:
            book = historical_book_ids[row.matched_book_id]
            merge({**item, 'title': book.title, 'author': book.author})
    for row, item in arrival_rows:
        # first_seen alone does not date the current payload after a refresh.
        if before(row.last_seen):
            merge(item)
    for row in activity_rows:
        if before(row.requested_at) and (row.confirmed_at is None or before(row.confirmed_at)):
            item = _payload(row)
            if item:
                merge(item)
    temporal = []
    for key, item in sorted(metadata.items()):
        tokens, usable = features(item)
        if usable:
            temporal.append(Example(key, item['title'], item['author'], tokens, labels[key],
                                    item['series'], item['description'], tuple(item['categories'])))

    summary = {
        'cutoff': cutoff.isoformat() + 'Z' if cutoff else None,
        'arrival_works': len(arrivals), 'new_author_arrival_works': len(new_arrivals),
        'reserved_authors': len(reserved), 'holdout_works': len(holdout),
        'holdout_selected': sum(ex.label in SELECTED_LABELS for ex in holdout),
        'holdout_passed': sum(ex.label == 'pass' for ex in holdout),
        'development_labels': dict(Counter(ex.label for ex in development)),
        'temporal_labels': dict(Counter(ex.label for ex in temporal)),
        'temporal_labeled_works_before_metadata_filter': len(labels),
        'temporal_works_with_usable_timestamped_metadata': len(temporal),
        'temporal_read_keys': len(read_keys), 'lookup_only_rows_ignored': lookup_count,
        'pending_auto_saves_ignored': dropped_pending,
        'metadata_note': ('Retrospective cached metadata: catalog fetched_at and current arrival last_seen '
                          'restrict temporal metadata availability, but mutable rows do not preserve exact '
                          'historical descriptions. Current read/exclusion flags are conservative eligibility '
                          'filters; labels measure selection versus passing, not enjoyment.'),
    }
    return EvaluationDataset(profile, new_arrivals, holdout, reserved, development, temporal,
                             cutoff, summary, read_keys, temporal_counts, author_groups)


def group_folds(examples: Iterable[Example], folds: int = 5, seed: int = 0,
                author_groups=None) -> list[list[Example]]:
    """Partition whole authors deterministically, balancing labels and sizes."""
    if folds < 2:
        raise ValueError('At least two folds are required.')
    if isinstance(examples, dict):
        examples = examples.values()
    authors = defaultdict(list)
    author_groups = author_groups or {}
    seen = set()
    for ex in examples:
        if ex.key in seen:
            raise ValueError('Examples must contain each work only once.')
        seen.add(ex.key)
        authors[author_groups.get(ex.key[1], ex.key[1])].append(ex)
    result = [[] for _ in range(folds)]
    counts = [Counter() for _ in range(folds)]
    totals = Counter(ex.label for group in authors.values() for ex in group)
    digest = lambda value: hashlib.sha256(f'{seed}:{value}'.encode()).hexdigest()
    ordered = sorted(authors.items(), key=lambda pair: (-len(pair[1]), digest(pair[0])))
    for author, group in ordered:
        group_counts = Counter(ex.label for ex in group)
        # The incremental squared imbalance discourages placing same-label
        # groups together, without splitting an author or consulting scores.
        def cost(index):
            change = sum(((counts[index][label] + amount) ** 2 - counts[index][label] ** 2)
                         / max(totals[label], 1) for label, amount in group_counts.items())
            return change, len(result[index]), digest(f'{author}:{index}')
        index = min(range(folds), key=cost)
        result[index].extend(sorted(group, key=lambda ex: ex.key))
        counts[index].update(group_counts)
    return result
