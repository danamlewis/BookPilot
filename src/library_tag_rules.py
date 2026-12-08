"""Explicit Library subject exclusions, kept separate from learned taste feedback."""
import json
import re
from .models import SystemMetadata

KEY = 'library_excluded_subjects'

def tag_key(value):
    return re.sub(r'\s+', ' ', value.strip()).casefold()


def normalize_tags(tags):
    if not isinstance(tags, list) or len(tags) > 100:
        raise ValueError('Enter up to 100 tags, one per line.')
    result, seen = [], set()
    for tag in tags:
        if not isinstance(tag, str) or not tag.strip() or len(tag.strip()) > 150:
            raise ValueError('Each tag must contain 1–150 characters.')
        tag = re.sub(r'\s+', ' ', tag.strip())
        key = tag_key(tag)
        if key not in seen:
            result.append(tag)
            seen.add(key)
    return result


def excluded_tags(session):
    row = session.query(SystemMetadata).filter_by(key=KEY).first()
    return [] if row is None else json.loads(row.value)
