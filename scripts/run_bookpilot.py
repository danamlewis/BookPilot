#!/usr/bin/env python3
"""Run local BookPilot with a persistent WSGI server (no debug reloader)."""
import argparse
import logging
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=5000)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error('Port must be between 1 and 65535.')
    from waitress import serve
    from web.app import app, DB_PATH
    from src.models import init_db
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    engine = init_db(str(DB_PATH))
    engine.dispose()
    app.config.update(DEBUG=False, TEMPLATES_AUTO_RELOAD=True)
    logging.basicConfig(level=logging.INFO)
    print(f'BookPilot: http://127.0.0.1:{args.port}/library-arrivals', flush=True)
    serve(app, host='127.0.0.1', port=args.port, threads=8)


if __name__ == '__main__':
    main()
