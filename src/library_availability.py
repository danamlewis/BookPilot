"""Shared availability observations from catalog lookups and arrivals."""
import json
from urllib.parse import urlsplit

from sqlalchemy import select
from sqlalchemy.dialects.sqlite import insert

from .library_activity import work_key
from .models import ArrivalItem, ArrivalSource, LibraryAvailability


def identity(book):
    return (*work_key(book['title'], book['author']), book['format'])


def match_status(match):
    if match.get('available'):
        return 'borrow'
    return 'hold' if match.get('holdable') else 'unavailable'


def best_match(matches):
    return min(matches, default=None, key=lambda item: (
        {'borrow': 0, 'hold': 1, 'unavailable': 2}[match_status(item)],
        item['holds_count'] if item.get('holds_count') is not None else float('inf')
    ))


def record_availability(session, key, host, status, checked_at=None, match=None):
    table = LibraryAvailability.__table__
    match = match or {}
    statement = insert(table).values(
        title_key=key[0], author_key=key[1], format=key[2], host=host,
        status=status, checked_at=checked_at, holds_count=match.get('holds_count'),
        item_id=match.get('item_id')
    )
    columns = ('title_key', 'author_key', 'format', 'host')
    if checked_at is None:
        statement = statement.on_conflict_do_nothing(index_elements=columns)
    else:
        statement = statement.on_conflict_do_update(
            index_elements=columns,
            set_={field: getattr(statement.excluded, field)
                  for field in ('status', 'checked_at', 'holds_count', 'item_id')},
            where=(table.c.checked_at.is_(None) | (table.c.checked_at <= checked_at))
        )
    session.execute(statement)


def saved_availability(session, books):
    wanted = {}
    for book in books:
        wanted.setdefault(identity(book), []).append(book)
    if not wanted:
        return
    names = {}
    for source in session.scalars(select(ArrivalSource).order_by(ArrivalSource.id)):
        names.setdefault(urlsplit(source.url).hostname, source.name)
    result = {key: {} for key in wanted}
    for row in session.scalars(select(LibraryAvailability)):
        key = (row.title_key, row.author_key, row.format)
        if key in wanted and row.host in names:
            result[key][row.host] = (row.checked_at, row.status, row.holds_count, row.item_id)
    # Older arrivals already have durable per-edition observations. Group all
    # libraries once, retaining the newest record of each edition.
    arrivals = {}
    for row, source_url in session.execute(select(ArrivalItem, ArrivalSource.url).join(ArrivalSource)):
        item = json.loads(row.payload)
        key = identity(item)
        if key not in wanted or item.get('lookup_only'):
            continue
        host = urlsplit(source_url).hostname
        editions = arrivals.setdefault((key, host), {})
        existing = editions.get(row.media_id)
        if existing is None or existing['seen'] < row.last_seen:
            editions[row.media_id] = {**item, 'item_id': row.id, 'seen': row.last_seen}
    for (key, host), editions in arrivals.items():
        previous = result[key].get(host)
        if previous:
            if previous[0] is None:
                continue
            eligible = [item for item in editions.values() if item['seen'] > previous[0]]
        else:
            eligible = editions.values()
        match = best_match(eligible)
        if match:
            result[key][host] = (match['seen'], match_status(match), match.get('holds_count'), match['item_id'])
    for key, matches in wanted.items():
        observations = {
            host: {'checked_at': when.isoformat() + 'Z' if when else None, 'library': names[host],
                   'status': status, 'holds_count': holds, 'item_id': item_id}
            for host, (when, status, holds, item_id) in result[key].items()
        }
        for book in matches:
            book['library_availability'] = observations
