"""Local arrival listing history for tracing books moving between review views."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import threading

_lock = threading.Lock()
_last_digest = {}


def record_listing(database, items):
    """Record changed server listings without credentials or library intents."""
    entries = [{key: item.get(key) for key in (
        'id', 'title', 'author', 'format', 'bucket', 'baseline_bucket', 'experimental_bucket',
        'reason', 'review_decision', 'reviewed_at', 'first_seen', 'awaiting_review')}
        for item in items]
    # Ranking order can change without any book moving between views.
    entries.sort(key=lambda item: item['id'])
    encoded = json.dumps(entries, sort_keys=True, ensure_ascii=False)
    digest = hashlib.sha256(encoded.encode()).hexdigest()
    directory = Path(database).parent / 'arrival-debug'
    path = directory / f'{Path(database).stem}-listings.jsonl'
    with _lock:
        if _last_digest.get(str(path)) == digest:
            return digest
        directory.mkdir(parents=True, exist_ok=True)
        event = {'recorded_at': datetime.now(timezone.utc).isoformat(),
                 'event': 'server_listing', 'digest': digest, 'items': entries}
        with path.open('a', encoding='utf-8') as handle:
            handle.write(json.dumps(event, ensure_ascii=False) + '\n')
        _last_digest[str(path)] = digest

    return digest


def record_display(database, body):
    """Record the actual browser view and matching IDs, without arbitrary text."""
    if not isinstance(body, dict):
        raise ValueError('Invalid display event.')
    event = {'event':'browser_display', 'recorded_at':datetime.now(timezone.utc).isoformat()}
    for key in ('session', 'view', 'sort', 'library', 'format', 'date', 'status', 'listing_revision'):
        value = body.get(key, '')
        if value is None:
            value = ''
        if not isinstance(value, str) or len(value) > 100:
            raise ValueError('Invalid display context.')
        event[key] = value
    sequence = body.get('sequence', 0)
    if type(sequence) is not int or sequence < 0:
        raise ValueError('Invalid display sequence.')
    event['sequence'] = sequence
    for key in ('visible_ids', 'matching_ids'):
        ids = body.get(key)
        if not isinstance(ids, list) or len(ids) > 10000 or any(type(i) is not int for i in ids):
            raise ValueError('Invalid arrival IDs.')
        event[key] = ids
    directory = Path(database).parent / 'arrival-debug'
    with _lock:
        directory.mkdir(parents=True, exist_ok=True)
        with (directory / f'{Path(database).stem}-display.jsonl').open('a', encoding='utf-8') as handle:
            handle.write(json.dumps(event) + '\n')
