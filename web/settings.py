"""Local author controls for catalog discovery."""
from collections import defaultdict
import json
import re
from flask import Blueprint, jsonify, render_template, request
from sqlalchemy import select
from src.models import Author, AuthorCatalogBook, SystemMetadata
from src.library_tag_rules import KEY, excluded_tags, normalize_tags
from src.library_activity import work_key
from src.audience_preferences import POLICY_KEY, load_policy


def register_settings(app, request_database):
    bp = Blueprint('settings', __name__)

    @bp.get('/settings')
    def page():
        return render_template('settings.html')

    @bp.route('/api/settings/hold-email', methods=['GET', 'POST'])
    def hold_email():
        session = request_database()
        key = 'hold_notification_email'
        row = session.query(SystemMetadata).filter_by(key=key).first()
        if request.method == 'POST':
            body = request.get_json(silent=True) or {}
            email = body.get('email') if isinstance(body, dict) else None
            if not isinstance(email, str):
                return jsonify(error='Enter an email address, or leave it blank to remove it.'), 400
            email = email.strip()
            if len(email) > 254 or (email and not re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+', email)):
                return jsonify(error='Enter a valid email address.'), 400
            if row is None:
                row = SystemMetadata(key=key)
                session.add(row)
            row.value = email
            session.commit()
        response = jsonify(email=row.value if row else '')
        response.headers['Cache-Control'] = 'no-store'
        return response

    @bp.route('/api/settings/library-tags', methods=['GET', 'POST'])
    def library_tags():
        session = request_database()
        if request.method == 'GET':
            return jsonify(tags=excluded_tags(session))
        body = request.get_json(silent=True)
        try:
            tags = normalize_tags(body.get('tags') if isinstance(body, dict) else None)
        except ValueError as error:
            return jsonify(error=str(error)), 400
        row = session.query(SystemMetadata).filter_by(key=KEY).first()
        if row is None:
            row = SystemMetadata(key=KEY)
            session.add(row)
        row.value = json.dumps(tags)
        session.commit()
        return jsonify(tags=tags)

    @bp.route('/api/settings/audiences', methods=['GET', 'POST'])
    def audiences():
        session = request_database()
        policy = load_policy(session)
        if request.method == 'POST':
            body = request.get_json(silent=True)
            labels = body.get('audiences') if isinstance(body, dict) else None
            if not isinstance(labels, list) or any(label not in ('adult', 'juvenile', 'young_adult') for label in labels):
                return jsonify(error='Choose valid audience labels.'), 400
            policy['audiences'] = sorted(set(labels))
            row = session.query(SystemMetadata).filter_by(key=POLICY_KEY).first()
            if row is None:
                row = SystemMetadata(key=POLICY_KEY)
                session.add(row)
            row.value = json.dumps(policy)
            session.commit()
        return jsonify(audiences=policy.get('audiences', []))

    @bp.get('/api/settings/authors')
    def authors():
        session = request_database()
        works = defaultdict(set)
        entries = defaultdict(int)
        for author_id, title in session.execute(select(AuthorCatalogBook.author_id, AuthorCatalogBook.title)):
            works[author_id].add(work_key(title, '')[0])
            entries[author_id] += 1
        return jsonify(authors=[{'id':a.id, 'name':a.name, 'works':len(works[a.id]),
                                 'entries':entries[a.id], 'skip_catalog':bool(a.skip_catalog),
                                 'hidden':bool(a.hidden),
                                 'last_checked':a.last_catalog_check.isoformat() + 'Z' if a.last_catalog_check else None}
                                for a in session.scalars(select(Author).order_by(Author.name))])

    @bp.post('/api/settings/authors/<int:author_id>')
    def update(author_id):
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or type(body.get('skip_catalog')) is not bool:
            return jsonify(error='Choose whether to skip catalog checks.'), 400
        session = request_database()
        author = session.get(Author, author_id)
        if author is None:
            return jsonify(error='Author not found.'), 404
        author.skip_catalog = body['skip_catalog']
        session.commit()
        return jsonify(id=author.id, skip_catalog=author.skip_catalog)

    app.register_blueprint(bp)
