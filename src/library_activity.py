"""Local lifecycle labels shared by arrivals and BookPilot's To Read views."""
import json
import re
from sqlalchemy import select
from .history_crosscheck import normalize_work_title
from .models import LibraryActivity


def author_key(name):
    return ' '.join(re.findall(r'\w+', str(name or '').casefold()))


def work_key(title, author):
    return (normalize_work_title(title), author_key(author))


def active_library_activity(session):
    return {(row.title_key, row.author_key, row.format): row for row in
            session.scalars(select(LibraryActivity).where(LibraryActivity.status.in_(['requested', 'confirmed'])))}


def serialize_activity(row):
    label = ('On hold' if row.action == 'hold' else 'Borrowed') if row.status == 'confirmed' else (
        'Hold requested' if row.action == 'hold' else 'Borrow requested')
    return {'id': row.id, 'action': row.action, 'status': row.status, 'label': label,
            'library': row.library_name, 'source_id': row.source_id, 'url': json.loads(row.payload)['url'],
            'requested_at': row.requested_at.isoformat() + 'Z',
            'confirmed_at': row.confirmed_at.isoformat() + 'Z' if row.confirmed_at else None}
