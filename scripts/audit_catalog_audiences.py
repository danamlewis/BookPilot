#!/usr/bin/env python3
"""Read-only audience/series audit of existing local catalog; no network calls."""
import argparse
from contextlib import closing
from collections import Counter, defaultdict
from datetime import datetime, timezone
from html import escape
import json
from pathlib import Path
import sqlite3
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.audience import detect_catalog_audiences


def audit(database):
    # SQLite read-only mode avoids migrations, catalog changes and review actions.
    with closing(sqlite3.connect(database.resolve().as_uri() + '?mode=ro', uri=True)) as connection:
        connection.row_factory = sqlite3.Row
        books = [dict(r) for r in connection.execute('''
            SELECT b.id, b.author_id, a.name AS author, b.title, b.series_name,
                   b.categories, b.description, b.publication_date, b.is_read
            FROM author_catalog_books b JOIN authors a ON a.id = b.author_id
            ORDER BY a.name, b.title, b.id
        ''')]
        references = []
        if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='system_metadata'").fetchone():
            entry = connection.execute("SELECT value FROM system_metadata WHERE key=?", ('recommendation_audience_exclusions',)).fetchone()
            if entry:
                references = json.loads(entry['value']).get('references', [])
    rows, series = detect_catalog_audiences(books, references)
    counts = dict(Counter(r['audience'] for r in rows))
    return dict(generated_at=datetime.now(timezone.utc).isoformat(),
                summary=dict(total_books=len(rows), audience_counts=counts,
                    series_groups=len(series),
                    books_with_categories=sum(bool(r['categories']) for r in rows),
                    books_with_descriptions=sum(bool(r['description']) for r in rows)),
                series=series, books=rows)


def render_report(report):
    authors = defaultdict(list)
    for row in report['books']:
        if row['audience'] != 'unknown':
            authors[row['author']].append(row)
    parts = ['<!doctype html><html lang="en"><meta charset="utf-8"><title>Catalog audience review</title>',
        '<style>body{font:16px system-ui;max-width:1100px;margin:40px auto;padding:0 20px;color:#282139}summary{cursor:pointer;padding:12px;background:#f0eafa;border-radius:8px}details{margin:14px 0}article{padding:14px;border-bottom:1px solid #ddd}small{color:#64596e}h2{margin-top:30px}.tag{background:#eee4fa;padding:3px 8px;border-radius:8px}p{line-height:1.5}</style>',
        '<h1>Catalog audience review</h1><p>Read-only review of your existing books. YA is separate from juvenile. Unknown means insufficient evidence; it does not mean adult. No books were hidden, removed or marked read.</p>',
        '<p>Catalog read markers reflect imported/matched history, not your complete reading history. This audit includes catalog entries that may already be read, passed, hidden, or unavailable as ebooks.</p>',
        '<p>' + escape(json.dumps(report['summary'], ensure_ascii=False)) + '</p>',
        '<p>Authors are ordered by number of juvenile matches. Expand an author and series to inspect evidence. Series inference has medium confidence; conflicting evidence requires review.</p>']
    for author, rows in sorted(authors.items(), key=lambda pair: (-sum(r['audience'] == 'juvenile' for r in pair[1]), -len(pair[1]), pair[0])):
        counts = Counter(r['audience'] for r in rows)
        parts.append(f'<details><summary>{escape(author)} — {escape(str(dict(counts)))}</summary>')
        groups = defaultdict(list)
        for row in rows:
            groups[row['series'] or 'No identified series'].append(row)
        for name, members in sorted(groups.items()):
            parts.append(f'<details><summary>{escape(name)} — {len(members)} labeled catalog entries</summary>')
            for row in members:
                parts.append(f'<article><b>{escape(row["title"])}</b> <span class="tag">{escape(row["audience"])} · {escape(row["confidence"])}</span> <small>Catalog #{row["id"]} · {"read in local history" if row["is_read"] else "not matched to local history"}</small>')
                for evidence in row['evidence']:
                    parts.append(f'<p><small>{escape(evidence["field"])}: {escape(evidence["reason"])}')
                    if evidence.get('source'):
                        parts.append(f' <a href="{escape(evidence["source"], quote=True)}">Reference</a>')
                    parts.append('</small></p>')
                if row['categories']:
                    parts.append(f'<p>Categories: {escape(row["categories"])}</p>')
                if row['description']:
                    parts.append(f'<details><summary>Description</summary><p>{escape(row["description"])}</p></details>')
                parts.append('</article>')
            parts.append('</details>')
        parts.append('</details>')
    return ''.join(parts) + '</html>'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', type=Path, default=ROOT / 'data/bookpilot.db')
    parser.add_argument('--output', type=Path, default=ROOT / 'outputs/catalog-audience-audit.json')
    args = parser.parse_args()
    report = audit(args.database)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + '\n')
    html_path = args.output.with_suffix('.html')
    html_path.write_text(render_report(report))
    print(json.dumps(report['summary'], indent=2))
    print(f'Review: {html_path}')


if __name__ == '__main__':
    main()
