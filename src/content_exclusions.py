"""Explicit content exclusions, independent of format and reading taste feedback."""
import json
import re
from .library_activity import work_key
from .models import SystemMetadata

KEY = 'recommendation_content_exclusions'


def series_key(value):
    return re.sub(r'[^a-z0-9]', '', str(value or '').casefold())


def exclude_content(session, recommendations):
    row = session.query(SystemMetadata).filter_by(key=KEY).first()
    if not row or not row.value:
        return recommendations
    profiles = json.loads(row.value)
    blocked = set()
    series = set()
    for profile in profiles:
        author = profile['author']
        author_id = work_key('', author)[1]
        for book in profile.get('books', []):
            for title in [book['title'], book.get('display_title'), *book.get('aliases', [])]:
                if title: blocked.add(work_key(title, author))
        for name in profile.get('series', []):
            series.add((series_key(name), author_id))
    return [book for book in recommendations if
            work_key(book.get('title'), book.get('author')) not in blocked and
            (series_key(book.get('series_name')), work_key('', book.get('author'))[1]) not in series]
