"""Review an immutable language audit before saving English/non-English decisions."""
import hashlib
import json
from datetime import datetime
from flask import jsonify, request, render_template, abort
from src.models import Recommendation, AuthorCatalogBook, Author, SystemMetadata
from src.personal_language_review import normalize_language_title


def register_language_review(app, get_session, report_path):
    def load():
        raw = report_path.read_bytes()
        return json.loads(raw), hashlib.sha256(raw).hexdigest()

    @app.get('/language-review')
    def language_review():
        report, version = load()
        return render_template('language_review.html', report=report, version=version)

    @app.post('/api/language-review/apply')
    def apply_language_review():
        # This endpoint is intentionally same-origin; file:// reports link here.
        if request.headers.get('Origin') != request.host_url.rstrip('/'):
            abort(403)
        data = request.get_json() or {}
        report, version = load()
        if data.get('version') != version:
            return jsonify(error='The report changed. Reload it before applying.'), 409
        if not isinstance(data.get('keep'), list) or any(type(x) is not int for x in data['keep']):
            return jsonify(error='Invalid selection'), 400
        include_unknown = data.get('include_unverified') is True
        rows = [r for r in report['flagged'] if include_unknown or r['status'] != 'unverified']
        by_id = {r['catalog_book_id']: r for r in rows}
        keep = set(data['keep'])
        if not keep <= by_id.keys():
            return jsonify(error='Selection is outside this report'), 400
        session = get_session()
        receipt_key = 'language_review_applied:' + version
        if session.query(SystemMetadata).filter_by(key=receipt_key).first():
            return jsonify(error='This report has already been applied. Generate a new audit to review again.'), 409
        # Validate every row before changing anything. Stale IDs cannot remove other books.
        books = {}
        for bid, row in by_id.items():
            pair = session.query(AuthorCatalogBook, Author).join(Author).filter(AuthorCatalogBook.id == bid).first()
            if pair is None or pair[0].title != row['title'] or pair[1].name != row['author']:
                return jsonify(error='A report entry changed. Generate a new audit before applying.'), 409
            books[bid] = pair[0]
        for bid, row in by_id.items():
            matches = session.query(Recommendation).filter_by(title=row['title'], author=row['author']).all()
            if not matches:
                rec = Recommendation(title=row['title'], author=row['author'], format='catalog',
                                     recommendation_type='language_review')
                session.add(rec)
                matches = [rec]
            for rec in matches:
                rec.non_english = bid not in keep
                rec.language_flag_source = 'review_english' if bid in keep else 'review_approved'
                rec.feedback_date = datetime.utcnow()
                if bid not in keep:
                    rec.catalog_book_id = None
            if bid not in keep:
                session.delete(books[bid])
        receipt = {'kept': len(keep), 'removed': len(by_id) - len(keep)}
        session.add(SystemMetadata(key=receipt_key, value=json.dumps(receipt)))
        session.commit()
        return jsonify(receipt)
