"""Persistent, format-independent audience exclusions; preserves catalog/history."""
import json
from datetime import datetime, timezone

from .audience import detect_book_audience, detect_catalog_audiences, normalized, series_identity
from .history_crosscheck import normalize_work_title
from .ingest import normalize_author_name
from .models import Author, AuthorCatalogBook, Recommendation, SystemMetadata

POLICY_KEY = 'recommendation_audience_exclusions'


def work_key(author, title):
    return (normalize_author_name(author or '').casefold().strip(), normalize_work_title(title))


def load_policy(session):
    row = session.query(SystemMetadata).filter_by(key=POLICY_KEY).first()
    return json.loads(row.value) if row and row.value else {}


def book_is_excluded(book, policy):
    if not policy:
        return False
    if list(work_key(book.get('author'), book.get('title'))) in policy.get('works', []):
        return True
    series, _ = series_identity(book, policy.get('references'))
    if series and [work_key(book.get('author'), '')[0], normalized(series)] in policy.get('series', []):
        return True
    result = detect_book_audience(book, policy.get('references'))
    return result['audience'] in policy.get('audiences', []) and result['confidence'] == 'high'


def excluded_catalog_ids(session):
    policy = load_policy(session)
    if not policy:
        return set()
    books = [dict(id=b.id, author_id=b.author_id, author=a.name, title=b.title,
                  series_name=b.series_name, categories=b.categories, description=b.description)
             for b, a in session.query(AuthorCatalogBook, Author).join(Author).all()]
    detected, _ = detect_catalog_audiences(books, policy.get('references'))
    return {b['id'] for b in detected if book_is_excluded(b, policy) or
            (b['audience'] in policy.get('audiences', []) and b['confidence'] == 'medium')}


def apply_report_exclusions(session, report, *, audiences):
    """Explicit approval of all flagged report rows, including mixed/review.

    Future detection uses the audience labels chosen by the reader.
    Caller commits the policy and passes atomically.
    """
    if not set(audiences) <= {'adult', 'juvenile', 'young_adult'}:
        raise ValueError('Unknown audience label.')
    flagged = [b for b in report['books'] if b['audience'] in audiences or b['audience'] == 'mixed']
    policy = load_policy(session)
    works = {tuple(key) for key in policy.get('works', [])}
    works.update(work_key(b['author'], b['title']) for b in flagged)
    series = {tuple(key) for key in policy.get('series', [])}
    series.update((work_key(g['author'], '')[0], normalized(g['series']))
                  for g in report['series'] if g['audience'] in audiences)
    policy.update(audiences=sorted(set(audiences)), works=sorted(works),
                  series=sorted(series), updated_at=datetime.now(timezone.utc).isoformat())
    row = session.query(SystemMetadata).filter_by(key=POLICY_KEY).first()
    if row is None:
        row = SystemMetadata(key=POLICY_KEY)
        session.add(row)
    row.value = json.dumps(policy, ensure_ascii=False)
    target_keys = {work_key(b['author'], b['title']) for b in flagged}
    changed = 0
    format_counts = {'ebook': 0, 'audiobook': 0}
    for rec in session.query(Recommendation).all():
        if rec.format in format_counts and work_key(rec.author, rec.title) in target_keys:
            if not rec.thumbs_down or rec.thumbs_up:
                changed += 1
                format_counts[rec.format] += 1
            rec.thumbs_down = True
            rec.thumbs_up = False
            rec.feedback_date = datetime.now(timezone.utc).replace(tzinfo=None)
    return dict(flagged_catalog_entries=len(flagged), distinct_works=len(target_keys),
                feedback_rows_changed=changed, formats=format_counts,
                future_excluded_audiences=policy['audiences'])
