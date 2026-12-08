"""Verified story summaries and series membership imported from author research."""
import json
from datetime import datetime
from sqlalchemy import func
from .history_crosscheck import normalize_work_title
from .models import Author, AuthorCatalogBook, SystemMetadata
from .library_activity import work_key

KEY = 'curated_author_stories'


def exclude_decided_works(session, recommendations, decisions):
    """Keep decided works and their known edition aliases out of discovery."""
    aliases = {}
    for author, entries in load_profiles(session).items():
        for entry in entries:
            canonical = work_key(entry['display_title'], author)
            for title in entry['titles']:
                aliases[work_key(title, author)] = canonical
    from .deduplication.aliases import load_aliases
    authors = {a.id: a.name for a in session.query(Author)}
    for entry in load_aliases(session):
        name = authors.get(entry['author_id'])
        if name:
            for title in entry['titles']:
                aliases[work_key(title, name)] = work_key(entry['title'], name)
    def identity(title, author):
        key = work_key(title, author)
        return aliases.get(key, key)
    decided = {identity(row.title, row.author) for row in decisions}
    return [row for row in recommendations if identity(row.get('title'), row.get('author')) not in decided]


def load_profiles(session):
    row = session.query(SystemMetadata).filter_by(key=KEY).first()
    if not row or not row.value:
        return {}
    try:
        data = json.loads(row.value)
        return data if isinstance(data, dict) else {}
    except (TypeError, ValueError):
        return {}


def series_metadata_preferences(session):
    row = session.query(SystemMetadata).filter_by(key='series_metadata_preferences').first()
    return json.loads(row.value) if row and row.value else {}


def import_author_review(session, review):
    """Stage explicit memberships and summaries; caller owns the transaction."""
    author_name = review['author'].strip()
    author = session.query(Author).filter(func.lower(func.trim(Author.name)) == author_name.casefold()).one()
    catalog = session.query(AuthorCatalogBook).filter_by(author_id=author.id).all()
    by_id = {b.id: b for b in catalog}
    groups = {g['id']: g for g in review['groups']}
    profiles = load_profiles(session)
    entries = []
    changes = []
    clear_on_review = series_metadata_preferences(session).get('clear_when_reviewed_standalone', [])
    for book in review['books']:
        record = by_id.get(book['catalog_id'])
        if not record or record.title != book['title']:
            raise ValueError(f"Catalog identity changed: {book['title']}")
        group = groups[book['group_id']]
        series_name = group.get('series_name')
        position = book.get('position')
        if series_name and (type(position) is not int or position < 1):
            raise ValueError(f"A true series needs an explicit book position: {book['title']}")
        titles = [book['title'], book.get('display_title') or book['title'], *book.get('aliases', [])]
        keys = {normalize_work_title(t) for t in titles}
        if series_name:
            for candidate in catalog:
                if normalize_work_title(candidate.title) not in keys:
                    continue
                if (candidate.series_name, candidate.series_position) != (series_name, position):
                    changes.append({'id': candidate.id, 'title': candidate.title,
                                    'before': [candidate.series_name, candidate.series_position],
                                    'after': [series_name, position]})
                    candidate.series_name, candidate.series_position = series_name, position
        elif record.series_name in clear_on_review:
            changes.append({'id': record.id, 'title': record.title,
                            'before': [record.series_name, record.series_position], 'after': [None, None]})
            record.series_name, record.series_position = None, None
        entries.append({'titles': titles, 'display_title': book.get('display_title') or book['title'],
                        'story': book['story'], 'source': book.get('source'),
                        'series_name': series_name, 'series_position': position if series_name else None,
                        'series_summary': group['story'] if series_name else None,
                        'series_note': group.get('note') if series_name else None,
                        'series_rank': group['rank'] if series_name else None})
    # Some verified members are already read and absent from the review queue.
    for group in groups.values():
        if not group.get('series_name'):
            continue
        for member in group.get('members', []):
            position = member['position']
            if type(position) is not int or position < 1:
                raise ValueError('Verified series members need a positive position.')
            for candidate in catalog:
                if normalize_work_title(candidate.title) != normalize_work_title(member['title']):
                    continue
                after = (group['series_name'], position)
                if (candidate.series_name, candidate.series_position) != after:
                    changes.append({'id': candidate.id, 'title': candidate.title,
                                    'before': [candidate.series_name, candidate.series_position], 'after': list(after)})
                    candidate.series_name, candidate.series_position = after
    profiles[author_name.casefold()] = entries
    row = session.query(SystemMetadata).filter_by(key=KEY).first()
    if row is None:
        row = SystemMetadata(key=KEY)
        session.add(row)
    row.value = json.dumps(profiles, ensure_ascii=False)
    row.updated_at = datetime.utcnow()
    return changes


def attach_saved_series(session, by_author):
    """Enrich saved rows in one batch, preserving title/format feedback identity."""
    profiles = load_profiles(session)
    lookup = {}
    for author, entries in profiles.items():
        for entry in entries:
            for title in entry['titles']:
                lookup[(author, normalize_work_title(title))] = entry
    catalog_lookup = {}
    for book, name in session.query(AuthorCatalogBook, Author.name).join(Author).filter(
            AuthorCatalogBook.series_name.isnot(None)).all():
        catalog_lookup.setdefault((name.strip().casefold(), normalize_work_title(book.title)), book)
    for author, books in by_author.items():
        for book in books:
            key = (author.strip().casefold(), normalize_work_title(book['title']))
            entry = lookup.get(key)
            if entry:
                book.update({k: v for k, v in entry.items() if k != 'titles'})
            else:
                catalog = catalog_lookup.get(key)
                if catalog:
                    book.update(series_name=catalog.series_name, series_position=catalog.series_position)


def attach_series_summaries(session, result):
    summaries = {(author, entry['series_name']): entry
                 for author, entries in load_profiles(session).items()
                 for entry in entries if entry.get('series_name')}
    for series in result['series']:
        entry = summaries.get((series['author'].strip().casefold(), series['series_name']))
        if entry:
            series.update(story_summary=entry['series_summary'], story_note=entry.get('series_note'),
                          curated_order=True)
