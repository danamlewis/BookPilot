"""Persistent, author-scoped identities of confirmed duplicate editions."""
import json
from ..models import SystemMetadata

KEY = 'catalog_work_aliases'


def load_aliases(session):
    row = session.query(SystemMetadata).filter_by(key=KEY).first()
    return json.loads(row.value) if row and row.value else []


def remember(session, keeper, editions):
    """Retain every source identity; the caller owns the transaction."""
    entries = load_aliases(session)
    ids = {b.id for b in editions if b.id is not None} | {keeper.id}
    previous = [e for e in entries if e['author_id'] == keeper.author_id and e['catalog_id'] in ids]
    entry = dict(author_id=keeper.author_id, catalog_id=keeper.id, title=keeper.title)
    for field, attribute in [('titles', 'title'), ('isbns', 'isbn'), ('work_keys', 'open_library_key'), ('google_books_ids', 'google_books_id')]:
        entry[field] = sorted({getattr(b, attribute, None) for b in editions if getattr(b, attribute, None)} |
                              {v for e in previous for v in e.get(field, [])} | {getattr(keeper, attribute, None)} - {None, ''})
    entries = [e for e in entries if e not in previous] + [entry]
    row = session.query(SystemMetadata).filter_by(key=KEY).first()
    if row is None:
        row = SystemMetadata(key=KEY)
        session.add(row)
    row.value = json.dumps(entries, ensure_ascii=False)


def alias_match(entries, author_id, title, isbn, work_key):
    matches = {e['catalog_id'] for e in entries if e['author_id'] == author_id and
               (title in e['titles'] or bool(isbn and isbn in e['isbns']) or
                bool(work_key and work_key in e['work_keys']))}
    return next(iter(matches)) if len(matches) == 1 else None
