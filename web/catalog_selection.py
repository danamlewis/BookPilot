"""Prototype review of a fixed, completed catalog-check batch."""
import hashlib
import json
import sqlite3
import re
import uuid
from datetime import datetime
from flask import abort, jsonify, render_template, request
from src.models import Author, AuthorCatalogBook, Recommendation, SystemMetadata


def create_catalog_selection(session, result, directory):
    items = []
    for group in ('added_books', 'language_uncertain_books'):
        for entry in result.get(group, []):
            book = session.query(AuthorCatalogBook).join(Author).filter(
                AuthorCatalogBook.title == entry['title'], Author.name == entry['author']).one_or_none()
            if book:
                items.append(dict(entry, catalog_book_id=book.id, group=group, checked=group == 'added_books'))
    if not items:
        return None
    manifest = {'job_id': str(uuid.uuid4()), 'items': items}
    raw = json.dumps(manifest, ensure_ascii=False).encode()
    version = hashlib.sha256(raw).hexdigest()
    directory.mkdir(parents=True, exist_ok=True)
    (directory / (version + '.json')).write_bytes(raw)
    return {'version': version, 'items': items}


def register_catalog_selection(app, get_session, manifest_path, database_path):
    def load(version=None):
        path = manifest_path
        if version and re.fullmatch(r'[a-f0-9]{64}', version):
            candidate = manifest_path.parent / 'catalog-reviews' / (version + '.json')
            if candidate.exists():
                path = candidate
        if not path.exists():
            abort(404)
        raw = path.read_bytes()
        return json.loads(raw), hashlib.sha256(raw).hexdigest()

    @app.get('/catalog-selection-review')
    def catalog_selection_review():
        manifest, version = load()
        receipt = get_session().query(SystemMetadata).filter_by(key='catalog_selection:' + version).first()
        return render_template('catalog_selection.html', manifest=manifest, version=version,
                               receipt=json.loads(receipt.value) if receipt else None)

    @app.post('/api/catalog-selection-review/apply')
    def apply_catalog_selection():
        if request.headers.get('Origin') != request.host_url.rstrip('/'):
            abort(403)
        data = request.get_json() or {}
        manifest, version = load(data.get("version"))
        if data.get('version') != version:
            return jsonify(error='This batch changed. Reload before applying.'), 409
        keep = data.get('keep')
        by_id = {r['catalog_book_id']: r for r in manifest['items']}
        if not isinstance(keep, list) or any(type(i) is not int for i in keep) or not set(keep) <= by_id.keys():
            return jsonify(error='Invalid selection'), 400
        keep = set(keep)
        session = get_session()
        key = 'catalog_selection:' + version
        previous = session.query(SystemMetadata).filter_by(key=key).first()
        if previous:
            return jsonify(json.loads(previous.value))
        books = {}
        for bid, row in by_id.items():
            pair = session.query(AuthorCatalogBook, Author).join(Author).filter(AuthorCatalogBook.id == bid).first()
            if not pair or pair[0].title != row['title'] or pair[1].name != row['author']:
                return jsonify(error='A title in this batch changed. Refresh the batch before applying.'), 409
            books[bid] = pair[0]
        # Preserve a recovery snapshot of user data before the first application.
        if database_path is not None:
            backup = database_path.parent / 'backups' / ('catalog-selection-' + version[:16] + '.db')
            backup.parent.mkdir(parents=True, exist_ok=True)
            with sqlite3.connect(database_path) as source, sqlite3.connect(backup) as target:
                source.backup(target)
        for bid, row in by_id.items():
            recs = session.query(Recommendation).filter_by(title=row['title'], author=row['author']).all()
            if bid in keep:
                if not recs:
                    rec = Recommendation(title=row['title'], author=row['author'], format='catalog', recommendation_type='catalog_review')
                    session.add(rec); recs = [rec]
                for rec in recs:
                    rec.non_english = False
                    rec.language_flag_source = 'review_english'
            else:
                # Rejecting a suggestion does not necessarily mean its title is foreign.
                # Save a Pass for both formats, without teaching an incorrect language label.
                for fmt in ('ebook', 'audiobook'):
                    if not any(r.format == fmt for r in recs):
                        rec = Recommendation(title=row['title'], author=row['author'], format=fmt, recommendation_type='catalog_review')
                        session.add(rec); recs.append(rec)
                for rec in recs:
                    rec.thumbs_down = True
                    rec.thumbs_up = False
                    rec.catalog_book_id = None
                    rec.feedback_date = datetime.utcnow()
                for rec in session.query(Recommendation).filter_by(catalog_book_id=bid):
                    rec.catalog_book_id = None
                session.delete(books[bid])
        receipt = {'kept': len(keep), 'removed': len(by_id) - len(keep), 'job_id': manifest['job_id']}
        session.add(SystemMetadata(key=key, value=json.dumps(receipt)))
        session.commit()
        return jsonify(receipt)
