#!/usr/bin/env python3
"""Import explicitly verified series memberships and plots from a local review."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys
from datetime import datetime
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.curated_series import import_author_review
from src.models import get_session, init_db


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('review', type=Path)
    parser.add_argument('--db', type=Path, default=Path('data/bookpilot.db'))
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    review = json.loads(args.review.read_text())
    if args.apply:
        backup = Path('outputs') / ('before-series-review-' + datetime.now().strftime('%Y%m%d-%H%M%S') + '.db')
        backup.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(args.db) as source, sqlite3.connect(backup) as dest:
            source.backup(dest)
        print('Backup:', backup)
    engine = init_db(str(args.db)); session = get_session(engine)
    try:
        changes = import_author_review(session, review)
        if args.apply: session.commit()
        else: session.rollback()
        print(json.dumps({'applied': args.apply, 'author': review['author'], 'changes': changes}, indent=2))
    finally:
        session.close(); engine.dispose()


if __name__ == '__main__': main()
