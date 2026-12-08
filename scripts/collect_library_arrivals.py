#!/usr/bin/env python3
"""Collect saved BookPilot searches without the web UI (optional scheduler entry point)."""
import argparse
from datetime import datetime
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sqlalchemy import select
from src.models import ArrivalSource, get_session, init_db
from src.library_arrivals import collect_source, source_is_due


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default=str(Path(__file__).resolve().parents[1] / 'data/bookpilot.db'))
    parser.add_argument('--due', action='store_true', help='Only check searches enabled for weekly checks and due now')
    args = parser.parse_args()
    engine = init_db(args.db)
    session = get_session(engine)
    failures = 0
    try:
        for source in session.scalars(select(ArrivalSource)).all():
            if args.due and not source_is_due(source):
                continue
            try:
                result = collect_source(session, source, lambda **kw: print(kw.get('message', '')))
                print(f'{source.name}: {result["new"]} new arrivals ({result["scanned"]} scanned)')
            except Exception as exc:
                session.rollback()
                source.last_error = str(exc)
                source.last_attempt = datetime.utcnow()
                session.commit()
                failures += 1
                print(f'{source.name}: {exc}', file=sys.stderr)
    finally:
        session.close()
        engine.dispose()
    return 1 if failures else 0


if __name__ == '__main__':
    raise SystemExit(main())
