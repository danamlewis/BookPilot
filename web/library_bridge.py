"""One-use intents for browser-local library transactions; no library cookies reach Python."""
from datetime import datetime, timedelta
import json
import secrets
from pathlib import Path
import re
from urllib.parse import urlsplit

from flask import jsonify, request, render_template, send_file
from sqlalchemy import select, text, update
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from src.library_arrivals import fetch_html, library_action_url, normalize_item, parse_page
from src.library_activity import active_library_activity, serialize_activity, work_key
from src.models import ArrivalItem, ArrivalSource, LibraryActivity, LibraryActionIntent, Recommendation


def register_library_bridge(bp, app, request_database, upsert_recommendation):
    @bp.get('/library-arrivals/extension')
    def extension_setup():
        return render_template('extension_setup.html')

    @bp.get('/library-arrivals/extension/privacy')
    def extension_privacy():
        root = Path(app.root_path).parent
        return send_file(root / 'browser-extension/privacy.html')

    def record_activity(session, intent, outcome):
        item = json.loads(intent.payload)
        identity = (*work_key(item['title'], item['author']), item['format'])
        existing_activity = active_library_activity(session).get(identity)
        saved_before = existing_activity.previously_saved if existing_activity else any(r.thumbs_up for r in session.scalars(select(Recommendation))
                           if (*work_key(r.title, r.author), r.format) == identity)
        now = datetime.utcnow()
        values = dict(title_key=identity[0], author_key=identity[1], format=item['format'], action=intent.action,
                      status='confirmed' if outcome == 'success' else 'requested', library_name=intent.library_name,
                      source_id=intent.source_id, payload=intent.payload, previously_saved=saved_before,
                      requested_at=now, confirmed_at=now if outcome == 'success' else None)
        activity = sqlite_insert(LibraryActivity).values(**values)
        activity = activity.on_conflict_do_update(index_elements=['title_key', 'author_key', 'format'], set_=values)
        finish = update(LibraryActionIntent).where(LibraryActionIntent.token == intent.token).values(status='running' if outcome == 'started' else outcome)
        try:
            upsert_recommendation(session, title=item['title'], author=item['author'], format_type=item['format'],
                                  insert_values={'thumbs_up': True, 'thumbs_down': False, 'isbn': item.get('isbn'),
                                                 'recommendation_type': 'library_arrival'},
                                  update_values={'thumbs_up': True, 'thumbs_down': False},
                                  additional_statements=[activity, finish])
        except Exception:
            session.rollback()
            raise

    @bp.post('/api/arrivals/items/<int:item_id>/on-hold')
    def record_external_hold(item_id):
        if request.headers.get('Origin') != request.host_url.rstrip('/'):
            return jsonify(error='Use the library button in BookPilot.'), 403
        session = request_database()
        try:
            # Serialize this confirmation with extension completions.
            session.execute(text('BEGIN IMMEDIATE'))
            row = session.get(ArrivalItem, item_id)
            source = session.get(ArrivalSource, row.source_id) if row else None
            if not source:
                return jsonify(error='This library match was removed. Check your libraries again.'), 404
            item = json.loads(row.payload)
            key = (*work_key(item['title'], item['author']), item['format'])
            activity = active_library_activity(session).get(key)
            if activity and activity.status == 'confirmed':
                if activity.action == 'hold' and activity.source_id == source.id:
                    return jsonify(activity=serialize_activity(activity))
                return jsonify(error=f'This edition is already marked {serialize_activity(activity)["label"].lower()} at {activity.library_name}. Review Library activity first.'), 409
            saved_before = activity.previously_saved if activity else any(
                rec.thumbs_up and not rec.thumbs_down for rec in session.scalars(select(Recommendation))
                if (*work_key(rec.title, rec.author), rec.format) == key)
            now = datetime.utcnow()
            values = dict(title_key=key[0], author_key=key[1], format=key[2], action='hold',
                          status='confirmed', library_name=source.name, source_id=source.id,
                          payload=row.payload, previously_saved=saved_before,
                          requested_at=now, confirmed_at=now)
            hold = sqlite_insert(LibraryActivity).values(**values)
            hold = hold.on_conflict_do_update(index_elements=['title_key', 'author_key', 'format'], set_=values)
            supersede = update(LibraryActionIntent).where(
                LibraryActionIntent.work_key == '|'.join(key),
                LibraryActionIntent.status.in_(['prepared', 'running', 'uncertain'])
            ).values(status='superseded')
            passed_editions = [(rec.id, {'thumbs_down': False}) for rec in session.scalars(select(Recommendation))
                               if rec.thumbs_down and work_key(rec.title, rec.author) == key[:2]]
            upsert_recommendation(session, title=item['title'], author=item['author'], format_type=key[2],
                                  insert_values={'thumbs_up': True, 'thumbs_down': False, 'isbn': item.get('isbn'),
                                                 'recommendation_type': 'library_arrival'},
                                  update_values={'thumbs_up': True, 'thumbs_down': False},
                                  related_updates=passed_editions,
                                  additional_statements=[hold, supersede])
            return jsonify(activity=serialize_activity(active_library_activity(session)[key]))
        except Exception:
            session.rollback()
            app.logger.exception('Could not record externally placed hold')
            return jsonify(error='BookPilot could not mark this book on hold. Try again.'), 503

    @bp.post('/api/library-actions/prepare')
    def prepare():
        if request.headers.get('Origin') != request.host_url.rstrip('/'):
            return jsonify(error='Use the library button in BookPilot.'), 403
        body = request.get_json(silent=True) or {}
        if body.get('action') not in ('hold', 'borrow') or type(body.get('item_id')) is not int:
            return jsonify(error='Choose a library action on a book.'), 400
        session = request_database()
        row = session.get(ArrivalItem, body['item_id'])
        source = session.get(ArrivalSource, row.source_id) if row else None
        if not source:
            return jsonify(error='This library search was removed. Refresh BookPilot.'), 404
        item = json.loads(row.payload)
        identity = (*work_key(item['title'], item['author']), item['format'])
        activity = active_library_activity(session).get(identity)
        if activity:
            label = serialize_activity(activity)['label']
            return jsonify(error=f'{label} at {activity.library_name}. Check Library activity before trying again.'), 409
        try:
            library_action_url(item)
            records, _, _ = parse_page(fetch_html(item['url']))
            raw = next((r for r in records if str(r.get('id')) == item['media_id']), None)
            fresh = normalize_item(raw, urlsplit(source.url).hostname) if raw else None
            if not fresh or (*work_key(fresh['title'], fresh['author']), fresh['format']) != (*work_key(item['title'], item['author']), item['format']):
                raise ValueError('Unexpected library title.')
            fresh['description'] = fresh['description'] or item.get('description', '')
            fresh['full_description'] = bool(fresh['description'])
            if item.get('lookup_only'):
                fresh['lookup_only'] = True
        except Exception:
            app.logger.exception('Could not prepare inline library action')
            return jsonify(error='Library availability could not be checked. Try again.'), 502
        actual = 'borrow' if fresh['available'] else 'hold' if fresh['holdable'] else None
        if actual != body['action']:
            row.payload = json.dumps(fresh)
            row.last_seen = datetime.utcnow()
            session.commit()
            return jsonify(error='Availability changed. Refresh the card and choose its updated button.'), 409
        if identity in active_library_activity(session):
            return jsonify(error='This book is already in Library activity.'), 409
        now = datetime.utcnow()
        # Expired unclaimed intents cannot have submitted a transaction.
        session.execute(update(LibraryActionIntent).where(
            LibraryActionIntent.status == 'prepared', LibraryActionIntent.created_at < now - timedelta(minutes=10)
        ).values(status='failed'))
        key = '|'.join(identity)
        pending = session.scalar(select(LibraryActionIntent).where(
            LibraryActionIntent.work_key == key, LibraryActionIntent.status.in_(['prepared', 'running', 'uncertain'])))
        if pending:
            return jsonify(error='A library request for this book is pending. Check Library activity or your library account before retrying.'), 409
        row.payload = json.dumps(fresh)
        row.last_seen = now
        intent = LibraryActionIntent(token=secrets.token_urlsafe(32), work_key=key, item_id=row.id,
                                     source_id=source.id, library_name=source.name, action=actual,
                                     payload=json.dumps(fresh), status='prepared', created_at=now)
        session.add(intent)
        session.commit()
        return jsonify(token=intent.token)

    @bp.post('/api/library-actions/<token>/claim')
    def claim(token):
        session = request_database()
        result = session.execute(update(LibraryActionIntent).where(
            LibraryActionIntent.token == token, LibraryActionIntent.status == 'prepared',
            LibraryActionIntent.created_at >= datetime.utcnow() - timedelta(minutes=10)
        ).values(status='running', created_at=datetime.utcnow()))
        if result.rowcount != 1:
            session.rollback()
            return jsonify(error='This library request expired or was already used.'), 409
        intent = session.get(LibraryActionIntent, token)
        item = json.loads(intent.payload)
        identity = (*work_key(item['title'], item['author']), item['format'])
        activity = active_library_activity(session).get(identity)
        if activity and activity.status == 'confirmed':
            session.rollback()
            return jsonify(error='This book is already confirmed in Library activity. No new request was sent.'), 409
        try:
            record_activity(session, intent, 'started')
        except Exception:
            session.rollback()
            return jsonify(error='BookPilot could not save this request. No library transaction was sent.'), 503
        return jsonify(action=intent.action, url=item['url'], media_id=item['media_id'],
                       title=item['title'], author=item['author'], format=item['format'], library=intent.library_name)

    @bp.post('/api/library-actions/<token>/complete')
    def complete(token):
        body = request.get_json(silent=True) or {}
        outcome = body.get('outcome')
        if outcome not in ('success', 'failed', 'uncertain'):
            return jsonify(error='Invalid library result.'), 400
        session = request_database()
        session.execute(text('BEGIN IMMEDIATE'))
        intent = session.get(LibraryActionIntent, token)
        if not intent or intent.status not in ('running', 'success', 'failed', 'uncertain', 'saved', 'superseded'):
            return jsonify(error='Library request not found.'), 404
        explicit_rejection = (intent.status == 'uncertain' and outcome == 'failed'
                              and body.get('explicit_rejection') is True
                              and isinstance(body.get('reason'), str)
                              and re.fullmatch(r'[A-Za-z0-9_-]{1,100}', body['reason']))
        if intent.status != 'running' and not explicit_rejection:
            # Completing again after a lost local response never resubmits remotely.
            return jsonify(success=intent.status == 'success', outcome=intent.status, saved_for_later=intent.status == 'saved')
        if outcome == 'failed':
            item = json.loads(intent.payload)
            identity = (*work_key(item['title'], item['author']), item['format'])
            activity = active_library_activity(session).get(identity)
            save_for_later = intent.action == 'hold' and body.get('reason') == 'PatronExceededHoldLimit'
            changes = {'thumbs_up': save_for_later or (bool(activity.previously_saved) if activity else False), 'thumbs_down': False}
            statements = [update(LibraryActionIntent).where(LibraryActionIntent.token == token).values(status='saved' if save_for_later else 'failed')]
            if activity:
                statements.append(update(LibraryActivity).where(LibraryActivity.id == activity.id).values(status='needs_lookup', confirmed_at=None))
            related = [(r.id, changes) for r in session.scalars(select(Recommendation))
                       if (*work_key(r.title, r.author), r.format) == identity]
            upsert_recommendation(session, title=item['title'], author=item['author'], format_type=item['format'],
                                  insert_values=changes, update_values=changes, related_updates=related,
                                  additional_statements=statements)
            return jsonify(success=False, outcome='failed', saved_for_later=save_for_later)
        try:
            record_activity(session, intent, outcome)
        except Exception:
            app.logger.exception('Library action finished but local save failed')
            return jsonify(error='The library request finished, but BookPilot could not save the result. Check your library account before retrying.'), 503
        return jsonify(success=outcome == 'success', outcome=outcome)
