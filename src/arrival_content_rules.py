"""Evaluate the reader's local arrival rules. Empty settings match nothing."""
from html import unescape
import json
import re

from .models import SystemMetadata


def local_preferences(session):
    row = session.query(SystemMetadata).filter_by(key='library_arrival_preferences').first()
    return json.loads(row.value) if row and row.value else {}


def matched_labels(rules, text, tags):
    labels = []
    for rule in rules:
        pattern = rule.get('pattern')
        subjects = rule.get('tags')
        if not pattern and not subjects:
            continue
        if subjects and tags.isdisjoint(subjects):
            continue
        if pattern and not re.search(pattern, text):
            continue
        if rule['label'] not in labels:
            labels.append(rule['label'])
    return labels


def assess_content(item, preferences, *, familiar, selected):
    categories = item.get('categories') or []
    if isinstance(categories, str):
        categories = [categories]
    tags = {str(t).strip().casefold() for t in [*item.get('subjects', []), *categories]}
    description = unescape(re.sub(r'<[^>]+>', ' ', item.get('description') or ''))
    description = re.split(r'\b(?:praise for|about the author)\b', description,
                           maxsplit=1, flags=re.I)[0]
    text = (item['title'] + ' ' + description).lower()
    themes = matched_labels(preferences.get('themes', []), text, tags)
    exceptions = matched_labels(preferences.get('exceptions', []), text, tags)
    if familiar:
        exceptions.append('author already read')
    if selected:
        exceptions.append('already selected')
    reason = None
    if not familiar and not selected and not tags.isdisjoint(preferences.get('unfamiliar_tags', [])):
        reason = preferences.get('unfamiliar_reason', 'Tag excluded for unfamiliar authors')
    elif themes and not exceptions:
        reason = 'Story preference: ' + ', '.join(themes) + preferences.get('reason_suffix', '')
    return reason, dict(themes=themes, exceptions=exceptions, hidden=bool(reason))
