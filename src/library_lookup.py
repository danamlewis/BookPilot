"""Look up saved books in the full catalogs of configured libraries."""
import json
from datetime import datetime
from urllib.parse import urlencode, urlsplit
from sqlalchemy import select
from .models import ArrivalSource, ArrivalItem, LibraryLookupCheck
from .library_activity import work_key
from .library_availability import best_match, match_status, record_availability
from .library_arrivals import configure_url, fetch_html, parse_page, normalize_item


def lookup_saved_book(session, title, author, kind, fetch=None, lookup_only=False, library_host=None):
    fetch = fetch or fetch_html
    libraries = {}
    for source in session.scalars(select(ArrivalSource).order_by(ArrivalSource.id)):
        host = urlsplit(configure_url(source.url, 'From URL')).hostname
        libraries.setdefault(host, source)
    if library_host is not None:
        if not isinstance(library_host, str) or library_host not in libraries:
            raise ValueError('Choose a configured library.')
        libraries = {library_host: libraries[library_host]}
    results = []
    for host, source in libraries.items():
        url = f'https://{host}/search?' + urlencode({'query': title + ' ' + author, 'mediaTypes': kind})
        result = {'library': source.name, 'search_url': url, 'matches': []}
        try:
            records, pages, _ = parse_page(fetch(url))
            for record in records:
                item = normalize_item(record, host)
                if not item or item['format'] != kind or work_key(item['title'], item['author']) != work_key(title, author):
                    continue
                row = session.scalar(select(ArrivalItem).where(ArrivalItem.source_id == source.id, ArrivalItem.media_id == item['media_id']))
                if row is None:
                    if lookup_only:
                        item['lookup_only'] = True
                    row = ArrivalItem(source_id=source.id, media_id=item['media_id'], payload=json.dumps(item))
                    session.add(row)
                else:
                    old = json.loads(row.payload)
                    if old.get('lookup_only'):
                        item['lookup_only'] = True
                    if old.get('full_description'):
                        item['description'] = old['description']
                        item['full_description'] = True
                        item['description_format_version'] = old.get('description_format_version')
                    row.payload = json.dumps(item)
                row.last_seen = datetime.utcnow()
                session.flush()
                result['matches'].append({**item, 'item_id': row.id, 'source_id': source.id})
            result['status'] = 'matched' if result['matches'] else 'unconfirmed' if pages > 1 else 'not_found'
            match = best_match(result['matches'])
            record_availability(session, (*work_key(title, author), kind), host,
                                match_status(match) if match else result['status'], datetime.utcnow(), match)
            session.commit()
        except Exception:
            session.rollback()
            result['matches'] = []
            result['status'] = 'error'
            try:
                record_availability(session, (*work_key(title, author), kind), host, 'error', datetime.utcnow())
                session.commit()
            except Exception:
                session.rollback()
        results.append(result)
    results.sort(key=lambda r: (not any(m['available'] for m in r['matches']), min((m['holds_count'] if m['holds_count'] is not None else float('inf') for m in r['matches']), default=float('inf'))))
    return results


def configured_library_options(session):
    libraries = {}
    for source in session.scalars(select(ArrivalSource).order_by(ArrivalSource.id)):
        host = urlsplit(configure_url(source.url, 'From URL')).hostname
        libraries.setdefault(host, {'host': host, 'name': source.name})
    return list(libraries.values())


def configured_library_hosts(session):
    return sorted({urlsplit(configure_url(s.url, 'From URL')).hostname
                   for s in session.scalars(select(ArrivalSource))})


def record_library_check(session, title, author, kind, results):
    if not results:
        return None
    key = work_key(title, author)
    row = session.scalar(select(LibraryLookupCheck).where(
        LibraryLookupCheck.title_key == key[0], LibraryLookupCheck.author_key == key[1],
        LibraryLookupCheck.format == kind))
    if row is None:
        row = LibraryLookupCheck(title_key=key[0], author_key=key[1], format=kind)
        session.add(row)
    row.status = ('found' if any(r['matches'] for r in results) else
                  'not_found' if all(r['status'] == 'not_found' for r in results) else 'incomplete')
    row.library_hosts = json.dumps(sorted({urlsplit(r['search_url']).hostname for r in results}))
    row.checked_at = datetime.utcnow()
    session.commit()
    return serialize_library_check(row, configured_library_hosts(session))


def serialize_library_check(row, hosts):
    return {'status':row.status, 'checked_at':row.checked_at.isoformat()+'Z',
            'current_libraries':json.loads(row.library_hosts) == hosts}


def library_check_map(session, kind):
    hosts = configured_library_hosts(session)
    return {(row.title_key,row.author_key):serialize_library_check(row,hosts)
            for row in session.scalars(select(LibraryLookupCheck).where(LibraryLookupCheck.format == kind))}


def attach_library_checks(session, payload, kind='ebook'):
    """Attach saved lookup evidence to local and reconciled series book rows."""
    checks = library_check_map(session, kind)
    candidates = []

    def visit(value, author=''):
        if isinstance(value, list):
            for item in value:
                visit(item, author)
        elif isinstance(value, dict):
            current_author = value.get('author') if isinstance(value.get('author'), str) else author
            title = value.get('local_title') or value.get('title') or value.get('book')
            if isinstance(title, str) and current_author:
                check = checks.get(work_key(title, current_author))
                if check:
                    value['library_lookup'] = check
            for key, child in list(value.items()):
                if key != 'library_lookup':
                    visit(child, current_author)
    visit(payload)
    from .library_availability import saved_availability
    saved_availability(session, [book for _, book in candidates])
    for value, book in candidates:
        if book['library_availability']:
            value['library_availability'] = book['library_availability']
    return payload
