#!/usr/bin/env python3
"""Standalone local author review; BookPilot remains the owner of feedback."""
import argparse
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import secrets
import sqlite3
import sys
import urllib.error
import urllib.request
from urllib.parse import parse_qs, urlsplit
import webbrowser

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
from src.history_crosscheck import normalize_work_title


class ReviewServer(ThreadingHTTPServer):
    def __init__(self, address, review_path, database, bookpilot='http://127.0.0.1:5000'):
        self.default_review = Path(review_path).stem
        self.reviews = {}
        for path in Path(review_path).parent.glob('*.json'):
            review = json.loads(path.read_text())
            if not review.get('author') or review.get('format') != 'ebook':
                raise ValueError('The review must specify an author and ebook format.')
            if len({b['catalog_id'] for b in review['books']}) != len(review['books']):
                raise ValueError('Duplicate catalog IDs in review.')
            self.reviews[path.stem] = review
        self.review = self.reviews[self.default_review]
        self.database = Path(database).resolve()
        self.bookpilot = bookpilot
        self.token = secrets.token_urlsafe(32)
        super().__init__(address, ReviewHandler)

    def state(self, review_id=None):
        review_id = review_id or self.default_review
        if review_id not in self.reviews:
            raise ValueError('Choose an author from this review.')
        review = self.reviews[review_id]
        with closing(sqlite3.connect(self.database.as_uri() + '?mode=ro', uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            feedback = {r['title'].strip().casefold(): r for r in connection.execute(
                'SELECT title,thumbs_up,thumbs_down,already_read,duplicate,non_english FROM recommendations '
                'WHERE lower(trim(author))=lower(trim(?)) AND format=\'ebook\'', (review['author'],))}
            catalog = {r['id']: r for r in connection.execute(
                'SELECT b.id,b.title,a.name AS author FROM author_catalog_books b JOIN authors a ON a.id=b.author_id')}
            read_titles = {normalize_work_title(r[0]) for r in connection.execute(
                'SELECT title FROM recommendations WHERE lower(trim(author))=lower(trim(?)) AND already_read=1',
                (review['author'],))}
            if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='books'").fetchone():
                read_titles.update(normalize_work_title(r[0]) for r in connection.execute(
                    'SELECT title FROM books WHERE lower(trim(author))=lower(trim(?))', (review['author'],)))
        books = []
        for book in review['books']:
            record = catalog.get(book['catalog_id'])
            valid = bool(record and record['title'] == book['title'] and
                         record['author'].casefold() == review['author'].casefold())
            rows = [feedback[t.strip().casefold()] for t in [book['title'], *book.get('aliases', [])]
                    if t.strip().casefold() in feedback]
            read = bool(book.get('known_read') or any(r['already_read'] for r in rows) or
                        any(normalize_work_title(t) in read_titles for t in [book['title'], *book.get('aliases', [])]))
            row = feedback.get(book['title'].strip().casefold()) or next(iter(rows), None)
            blocked = read or bool(row and any(row[k] for k in ('duplicate', 'non_english')))
            decision = 'read' if read else ('pass' if row['thumbs_down'] else 'save' if row['thumbs_up'] else None) if row else None
            books.append({**book, 'decision': decision, 'actionable': valid and not blocked,
                          'notice': 'Already read in BookPilot' if read else 'Excluded in BookPilot' if blocked else
                          'Catalog changed; review needs updating' if not valid else ''})
        return {**review, 'books': books, 'token': self.token, 'review_id': review_id,
                'reviews': [{'id': key, 'author': value['author']} for key, value in self.reviews.items()]}


class ReviewHandler(BaseHTTPRequestHandler):
    def send_json(self, status, value):
        self.respond(status, json.dumps(value).encode(), 'application/json; charset=utf-8')

    def respond(self, status, body, content_type):
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.end_headers()
        self.wfile.write(body)

    def local_host(self):
        return self.headers.get('Host') in {f'127.0.0.1:{self.server.server_port}',
                                           f'localhost:{self.server.server_port}'}

    def do_GET(self):
        if not self.local_host():
            return self.send_json(403, {'error': 'Use the local review URL.'})
        url = urlsplit(self.path)
        if url.path == '/':
            return self.respond(200, (HERE / 'index.html').read_bytes(), 'text/html; charset=utf-8')
        if self.path == '/app.js':
            return self.respond(200, (HERE / 'app.js').read_bytes(), 'text/javascript; charset=utf-8')
        if url.path == '/api/review':
            try:
                return self.send_json(200, self.server.state(parse_qs(url.query).get('review', [None])[0]))
            except (sqlite3.Error, ValueError) as exc:
                return self.send_json(503, {'error': f'Cannot read BookPilot feedback: {exc}'})
        return self.send_json(404, {'error': 'Not found'})

    def do_POST(self):
        origins = {f'http://127.0.0.1:{self.server.server_port}', f'http://localhost:{self.server.server_port}'}
        if (not self.local_host() or self.headers.get('Origin') not in origins or
                not secrets.compare_digest(self.headers.get('X-Review-Token', ''), self.server.token)):
            return self.send_json(403, {'error': 'Refresh the local review page before making a decision.'})
        if self.path != '/api/decision':
            return self.send_json(404, {'error': 'Not found'})
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 4096:
                raise ValueError('Invalid request size.')
            data = json.loads(self.rfile.read(length))
            if not isinstance(data, dict) or data.get('action') not in ('save', 'pass', 'read'):
                raise ValueError('Choose Save, Pass, or Already read.')
            if type(data.get('catalog_id')) is not int:
                raise ValueError('Choose a book from this review.')
            state = self.server.state(data.get('review_id'))
            book = next((b for b in state['books'] if b['catalog_id'] == data['catalog_id']), None)
            if not book:
                raise ValueError('Choose a book from this review.')
            if not book['actionable']:
                return self.send_json(409, {'error': book['notice']})
            payload = {'title': book['title'], 'author': state['author']}
            endpoint = 'flag-already-read' if data['action'] == 'read' else 'feedback'
            if data['action'] != 'read':
                payload.update(thumbs_up=data['action'] == 'save', thumbs_down=data['action'] == 'pass')
            request = urllib.request.Request(self.server.bookpilot + '/api/recommendations/ebook/' + endpoint,
                                             data=json.dumps(payload).encode(), headers={'Content-Type': 'application/json'})
            with urllib.request.urlopen(request, timeout=15) as response:
                result = json.load(response)
            if result.get('success') is not True:
                raise ValueError(result.get('error') or 'BookPilot did not confirm the decision.')
            return self.send_json(200, {'success': True, 'decision': data['action']})
        except urllib.error.HTTPError as exc:
            return self.send_json(502, {'error': f'BookPilot rejected the decision (HTTP {exc.code}). Please try again.'})
        except (urllib.error.URLError, TimeoutError):
            return self.send_json(503, {'error': 'BookPilot is unavailable or timed out. Refresh to check the saved state before retrying.'})
        except (ValueError, KeyError, sqlite3.Error) as exc:
            return self.send_json(400, {'error': str(exc)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--review', type=Path, help='Review JSON to open (defaults to the first review by filename)')
    parser.add_argument('--database', type=Path, default=ROOT / 'data/bookpilot.db')
    parser.add_argument('--port', type=int, default=5011)
    parser.add_argument('--open', action='store_true')
    args = parser.parse_args()
    if args.review is None:
        reviews = sorted((HERE / 'reviews').glob('*.json'))
        preferred = None
        if args.database.is_file():
            with closing(sqlite3.connect(args.database.resolve().as_uri() + '?mode=ro', uri=True)) as db:
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='system_metadata'").fetchone():
                    preferred = db.execute("SELECT value FROM system_metadata WHERE key='author_review_start_file'").fetchone()
        args.review = next((path for path in reviews if preferred and path.name == preferred[0]), None)
        if args.review is None and reviews:
            args.review = reviews[0]
        if args.review is None:
            parser.error('Create an author review first or pass --review PATH.')
    server = ReviewServer(('127.0.0.1', args.port), args.review, args.database)
    url = f'http://127.0.0.1:{server.server_port}/'
    print(f'Author review: {url}', flush=True)
    if args.open:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == '__main__':
    main()
