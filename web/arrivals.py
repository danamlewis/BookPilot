"""Library arrivals UI, configuration, background scans, and weekly checks."""
from datetime import datetime, timedelta
from src.arrival_audit import record_listing, record_display
import json
import threading

from flask import Blueprint, jsonify, render_template, request, redirect
from urllib.parse import urlsplit
from sqlalchemy import delete, select, update
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from src.arrival_content_rules import local_preferences
from src.library_arrivals import (GENRES, configure_url, collect_source, ranked_arrivals, work_key,
                                 source_is_due, fetch_html, parse_page, normalize_item, library_action_url)
from src.models import ArrivalItem, ArrivalSource, Recommendation, LibraryActivity, LibraryActionIntent, get_session, init_db
from src.library_activity import active_library_activity, serialize_activity
from src.recommendation_cache import RecommendationResponseCache, file_revision
from web.jobs import JobAlreadyRunning, JobManager


def register_arrivals(app, get_db_path, request_database, upsert_recommendation):
    bp = Blueprint('arrivals', __name__)
    from web.library_bridge import register_library_bridge
    register_library_bridge(bp, app, request_database, upsert_recommendation)
    manager = JobManager()
    listing_cache = RecommendationResponseCache(limit=2)
    control_lock = threading.Lock()
    scheduler_started = False

    def serialize(source):
        return {key: (getattr(source, key).isoformat() + 'Z' if getattr(source, key) else None)
                if key in ('last_checked', 'last_attempt') else getattr(source, key)
                for key in ('id', 'name', 'url', 'genre', 'format', 'english_only', 'weekly',
                            'last_checked', 'last_attempt', 'last_error')}

    def run_scan(progress, source_ids=None, due_only=False):
        engine = init_db(str(get_db_path()))
        session = get_session(engine)
        results, errors = [], []
        try:
            sources = list(session.scalars(select(ArrivalSource).order_by(ArrivalSource.id)))
            now = datetime.utcnow()
            if source_ids is not None:
                sources = [s for s in sources if s.id in source_ids]
            if due_only:
                sources = [s for s in sources if source_is_due(s, now)]
            for index, source in enumerate(sources):
                progress(current=index, total=len(sources))
                try:
                    results.append(collect_source(session, source, progress))
                except Exception as exc:
                    session.rollback()
                    source.last_error = str(exc)
                    source.last_attempt = datetime.utcnow()
                    session.commit()
                    errors.append({'source_id': source.id, 'name': source.name, 'error': str(exc)})
            added = sum(r['new'] for r in results)
            message = f'{added} new arrival{"s" if added != 1 else ""} from {len(results)} search{"es" if len(results) != 1 else ""}.'
            if errors:
                message += f' {len(errors)} search(es) failed; their last successful check was preserved.'
            progress(current=len(sources), total=len(sources))
            if errors and not results:
                raise RuntimeError('; '.join(f'{e["name"]}: {e["error"]}' for e in errors))
            return {'message': message, 'sources': results, 'errors': errors, 'new': added}
        finally:
            session.close()
            engine.dispose()

    def weekly_loop():
        # A local app worker: no scheduler, credentials, or external account is required.
        while True:
            threading.Event().wait(60)
            try:
                with control_lock:
                    if manager.is_active():
                        continue
                    engine = init_db(str(get_db_path()))
                    session = get_session(engine)
                    try:
                        now = datetime.utcnow()
                        due = any(source_is_due(s, now) for s in session.scalars(select(ArrivalSource)))
                    finally:
                        session.close()
                        engine.dispose()
                    if due:
                        manager.start('arrivals-weekly', 'Weekly library arrivals', lambda progress: run_scan(progress, due_only=True))
            except Exception:
                app.logger.exception('Weekly arrivals check could not start')

    @app.before_request
    def start_weekly_worker():
        nonlocal scheduler_started
        if app.config.get('TESTING'):
            return
        with control_lock:
            if not scheduler_started:
                scheduler_started = True
                threading.Thread(target=weekly_loop, name='bookpilot-weekly-arrivals', daemon=True).start()

    @bp.get('/library-arrivals')
    def page():
        return render_template('arrivals.html', genres=GENRES,
                               defaults=local_preferences(request_database()).get('search_defaults', {}))

    @bp.get('/api/arrivals')
    def listing():
        # Cache only data derived from the database. Job progress remains live.
        def revision():
            database = get_db_path()
            return (str(database), file_revision(database), file_revision(str(database) + '-wal'),
                    app.config.get('PERSONAL_ARRIVAL_FILTERS', False))

        def compute():
            session = request_database()
            preferences = {}
            items = ranked_arrivals(session, diagnostics=preferences,
                                    personal_filters=app.config.get('PERSONAL_ARRIVAL_FILTERS', False))
            listing_revision = None
            try:
                listing_revision = record_listing(get_db_path(), items)
            except OSError:
                app.logger.exception('Could not record arrival listing diagnostics')
            payload = dict(preferences=preferences, listing_revision=listing_revision,
                           sources=[serialize(s) for s in session.scalars(select(ArrivalSource).order_by(ArrivalSource.id))],
                           items=items,
                           counts={key: sum(i['bucket'] == key for i in items)
                                   for key in ('familiar', 'review', 'other', 'saved', 'library', 'excluded')})
            return payload, True

        # Initialize migrations before checking a database revision.
        request_database()
        payload, hit = listing_cache.get_or_compute(None, revision, compute)
        response = jsonify(**payload, job=manager.snapshot())
        response.headers['Cache-Control'] = 'no-store'
        response.headers['X-BookPilot-Arrivals-Cache'] = 'hit' if hit else 'miss'
        return response

    @bp.post('/api/arrivals/display-event')
    def display_event():
        try:
            record_display(get_db_path(), request.get_json(silent=True))
        except ValueError as exc:
            return jsonify(error=str(exc)), 400
        except OSError:
            app.logger.exception('Could not record arrival display diagnostics')
            return jsonify(error='Could not record diagnostics.'), 503
        return jsonify(success=True)

    @bp.get('/api/arrivals/ranking-evaluation')
    def ranking_evaluation():
        from src.arrival_preferences import evaluate_arrival_preferences
        return jsonify(evaluate_arrival_preferences(request_database()))

    @bp.post('/api/arrivals/sources')
    def save_source():
        body = request.get_json(silent=True) or {}
        try:
            name = str(body.get('name') or '').strip()
            if not name or len(name) > 100:
                raise ValueError('Enter a library name of at most 100 characters.')
            session = request_database()
            defaults = local_preferences(session).get('search_defaults', {})
            genre = str(body.get('genre', defaults.get('genre', '')))
            url = configure_url(body.get('url'), genre)
            kind = body.get('format')
            if kind not in ('ebook', 'audiobook'):
                raise ValueError('Choose ebooks only or audiobooks only.')
            for key in ('english_only', 'weekly'):
                if key in body and not isinstance(body[key], bool):
                    raise ValueError(f'{key} must be true or false.')
            with control_lock:
                if manager.is_active():
                    return jsonify(error='Wait for the current arrivals check to finish before changing searches.'), 409
                source = session.get(ArrivalSource, int(body['id'])) if body.get('id') else None
                if body.get('id') and source is None:
                    return jsonify(error='Search not found.'), 404
                english = body.get('english_only', defaults.get('english_only', False))
                duplicate = next((s for s in session.scalars(select(ArrivalSource)) if s.id != (source.id if source else None)
                                  and s.url == url and s.format == kind and s.english_only == english), None)
                if duplicate:
                    raise ValueError('This library, search, and format are already saved.')
                if source is None:
                    source = ArrivalSource()
                    session.add(source)
                elif (source.url, source.format, source.english_only) != (url, kind, english):
                    session.execute(delete(ArrivalItem).where(ArrivalItem.source_id == source.id))
                    source.last_checked = source.last_attempt = source.last_error = None
                source.name, source.url, source.genre, source.format = name, url, genre, kind
                source.english_only, source.weekly = english, body.get('weekly', False)
                session.commit()
                return jsonify(source=serialize(source))
        except (ValueError, TypeError) as exc:
            return jsonify(error=str(exc)), 400

    @bp.delete('/api/arrivals/sources/<int:source_id>')
    def remove_source(source_id):
        with control_lock:
            if manager.is_active():
                return jsonify(error='Wait for the arrivals check to finish before removing a search.'), 409
            session = request_database()
            source = session.get(ArrivalSource, source_id)
            if source is None:
                return jsonify(error='Search not found.'), 404
            session.execute(delete(ArrivalItem).where(ArrivalItem.source_id == source_id))
            session.delete(source)
            session.commit()
            return jsonify(success=True)

    @bp.post('/api/arrivals/check')
    def check():
        body = request.get_json(silent=True) or {}
        ids = body.get('source_ids')
        if ids is not None and (not isinstance(ids, list) or not ids or any(type(x) is not int for x in ids)):
            return jsonify(error='source_ids must be a nonempty list of search IDs.'), 400
        with control_lock:
            session = request_database()
            existing = {s.id for s in session.scalars(select(ArrivalSource))}
            if not existing:
                return jsonify(error='Add a library search first.'), 400
            if ids is not None and not set(ids).issubset(existing):
                return jsonify(error='A selected search no longer exists.'), 404
            try:
                job = manager.start('arrivals', 'Check library arrivals', lambda progress: run_scan(progress, ids))
                return jsonify(job=job), 202
            except JobAlreadyRunning as exc:
                return jsonify(error='An arrivals check is already running.', job=exc.job), 409

    @bp.post('/api/recommendations/library-lookup')
    def recommendation_library_lookup():
        from src.library_lookup import lookup_saved_book
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return jsonify(error='Choose an ebook title and author.'), 400
        title, author, kind = body.get('title'), body.get('author'), body.get('format')
        if (kind != 'ebook' or any(not isinstance(value, str) or not value.strip()
                                  or len(value) > 500 for value in (title, author))):
            return jsonify(error='Choose an ebook title and author.'), 400
        from src.library_lookup import record_library_check
        session = request_database()
        libraries = lookup_saved_book(session, title.strip(), author.strip(), kind, lookup_only=True)
        check = record_library_check(session, title.strip(), author.strip(), kind, libraries)
        activity = active_library_activity(session).get((*work_key(title, author), kind))
        return jsonify(libraries=libraries, **({'library_activity':serialize_activity(activity)} if activity else {}),
                       **({'library_lookup':check} if check else {}))

    @bp.post('/api/books-to-read/library-lookup')
    def saved_book_library_lookup():
        from src.library_lookup import lookup_saved_book
        body = request.get_json(silent=True) or {}
        title, author, kind = body.get('title'), body.get('author'), body.get('format')
        if not isinstance(title, str) or not isinstance(author, str) or kind not in ('ebook', 'audiobook'):
            return jsonify(error='Choose a saved ebook or audiobook.'), 400
        session = request_database()
        if not any(r.thumbs_up and not r.thumbs_down and not r.already_read
                   and (*work_key(r.title, r.author), r.format) == (*work_key(title, author), kind)
                   for r in session.scalars(select(Recommendation))):
            return jsonify(error='This book is no longer saved to To Read.'), 404
        try:
            libraries = lookup_saved_book(session, title, author, kind, library_host=body.get('library_host'))
        except ValueError as exc:
            return jsonify(error=str(exc)), 400
        activity = active_library_activity(session).get((*work_key(title, author), kind))
        return jsonify(libraries=libraries, **({'library_activity':serialize_activity(activity)} if activity else {}))

    @bp.post('/api/books-to-read/import-library-results')
    def import_library_results():
        from src.library_availability import identity, match_status, record_availability
        from src.library_lookup import configured_library_hosts
        if request.headers.get('Origin') != request.host_url.rstrip('/'):
            return jsonify(error='Open Books to Read in this browser to import results.'), 403
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or not isinstance(body.get('rows'), list) or len(body['rows']) > 10000:
            return jsonify(error='Invalid batch results.'), 400
        session = request_database()
        host = body.get('library')
        if host not in configured_library_hosts(session):
            return jsonify(error='Choose a configured library.'), 400
        saved = {(*work_key(row.title, row.author), row.format)
                 for row in session.scalars(select(Recommendation))
                 if row.thumbs_up and not row.thumbs_down and not row.already_read}
        imported = {}
        for row in body['rows']:
            book = row.get('book') if isinstance(row, dict) else None
            if not isinstance(book, dict) or not all(isinstance(book.get(k), str) for k in ('title', 'author', 'format')):
                continue
            key = identity(book)
            if key not in saved or key[2] not in ('ebook', 'audiobook'):
                continue
            status, match = 'error', None
            cached = row.get('match')
            if isinstance(cached, dict) and type(cached.get('item_id')) is int:
                item = session.get(ArrivalItem, cached['item_id'])
                source = session.get(ArrivalSource, item.source_id) if item else None
                if not source or urlsplit(source.url).hostname != host or identity(json.loads(item.payload)) != key:
                    continue
                holds = cached.get('holds_count')
                match = {'item_id': item.id, 'holds_count': holds if type(holds) is int and holds >= 0 else None,
                         'available': cached.get('available') is True, 'holdable': True}
                status = match_status(match)
            elif isinstance(row.get('result'), dict):
                cached_status = row['result'].get('status')
                if cached_status == 'matched':
                    status = 'unavailable'
                elif cached_status in ('not_found', 'unconfirmed', 'error'):
                    status = cached_status
            record_availability(session, key, host, status, match=match)
            imported[key] = status
        session.commit()
        counts = {status: list(imported.values()).count(status) for status in set(imported.values())}
        return jsonify(imported=len(imported), counts=counts)

    @bp.get('/api/arrivals/job')
    def job_status():
        return jsonify(job=manager.snapshot())

    @bp.post('/library-arrivals/items/<int:item_id>/library-action')
    def library_action(item_id):
        # Only an explicit submission from this BookPilot origin can launch a
        # library action; external forms must not use the user's library session.
        if request.headers.get('Origin') != request.host_url.rstrip('/'):
            return render_template('arrival_action.html', error='Open BookPilot in this browser and try the library button again.'), 403
        requested = request.form.get('action')
        if requested not in ('borrow', 'hold'):
            return render_template('arrival_action.html', error='Choose Borrow or Place a hold from a book card.'), 400
        session = request_database()
        row = session.get(ArrivalItem, item_id)
        if row is None:
            return render_template('arrival_action.html', error='This library arrival no longer exists. Refresh your shortlist.'), 404
        source = session.get(ArrivalSource, row.source_id)
        if source is None:
            return render_template('arrival_action.html', error='This library search was removed. Refresh your shortlist.'), 404
        item = json.loads(row.payload)
        # Validate cached URLs before making any request or creating a redirect.
        try:
            library_action_url(item)
        except (ValueError, KeyError):
            return render_template('arrival_action.html', error='The stored library link is invalid. Check this library search again.'), 400
        try:
            records, _, _ = parse_page(fetch_html(item['url']))
            record = next((r for r in records if str(r.get('id')) == item['media_id']), None)
            fresh = normalize_item(record, urlsplit(source.url).hostname) if record else None
            if not fresh or work_key(fresh['title'], fresh['author']) != work_key(item['title'], item['author']) or fresh['format'] != item['format']:
                raise ValueError('The library did not return the expected book and format.')
            fresh['full_description'] = bool(fresh['description'])
            if not fresh['description']:
                fresh['description'] = item['description']
                fresh['full_description'] = item.get('full_description', False)
                fresh['description_format_version'] = item.get('description_format_version')
            row.payload = json.dumps(fresh)
            row.last_seen = datetime.utcnow()
            session.commit()
        except Exception:
            session.rollback()
            app.logger.exception('Could not refresh library availability')
            # Never launch a transaction using an unverified stale action.
            return render_template('arrival_action.html', item=item, library=source.name,
                                   error='The library’s availability could not be checked. Try again, or open the library page.'), 502
        action = 'borrow' if fresh['available'] else 'hold' if fresh['holdable'] else None
        if action != requested:
            # A Hold click must never silently become a Borrow click (or vice versa).
            return render_template('arrival_action.html', item=fresh, library=source.name,
                                   item_id=row.id, action=action, availability_changed=True)
        identity = (*work_key(fresh['title'], fresh['author']), fresh['format'])
        activity = active_library_activity(session).get(identity)
        if activity:
            return render_template('arrival_action.html', item=fresh, library=source.name,
                                   error='This book is already in Library activity. Open the library page, or return it to discoveries before trying again.')
        saved_before = any(r.thumbs_up for r in session.scalars(select(Recommendation))
                           if (*work_key(r.title, r.author), r.format) == identity)
        now = datetime.utcnow()
        activity_values = dict(title_key=identity[0], author_key=identity[1], format=fresh['format'],
                               action=action, status='requested', library_name=source.name,
                               source_id=source.id, payload=json.dumps(fresh), previously_saved=saved_before,
                               requested_at=now, confirmed_at=None)
        statement = sqlite_insert(LibraryActivity).values(**activity_values)
        statement = statement.on_conflict_do_update(index_elements=['title_key', 'author_key', 'format'],
                                                    set_=activity_values)
        try:
            upsert_recommendation(session, title=fresh['title'], author=fresh['author'], format_type=fresh['format'],
                                  insert_values={'thumbs_up': True, 'thumbs_down': False, 'isbn': fresh.get('isbn'),
                                                 'recommendation_type': 'library_arrival', 'category': ', '.join(fresh['subjects']),
                                                 'reason': 'Discovered in your library’s recent arrivals'},
                                  update_values={'thumbs_up': True, 'thumbs_down': False},
                                  additional_statements=[statement])
        except Exception:
            session.rollback()
            app.logger.exception('Could not save the library handoff')
            return render_template('arrival_action.html', item=fresh, library=source.name,
                                   error='Your BookPilot save could not be recorded. Try again before launching the library action.'), 503
        # The handoff is saved, but only the library can confirm actual success.
        return redirect(library_action_url(fresh), code=303)

    @bp.post('/api/arrivals/library-activity/<int:activity_id>')
    def update_library_activity(activity_id):
        action = (request.get_json(silent=True) or {}).get('action')
        if action not in ('confirm', 'reset', 'read'):
            return jsonify(error='Unknown library activity action.'), 400
        session = request_database()
        activity = session.get(LibraryActivity, activity_id)
        if not activity or activity.status not in ('requested', 'confirmed'):
            return jsonify(error='Library activity not found.'), 404
        request_key = '|'.join((activity.title_key, activity.author_key, activity.format))
        running = session.scalar(select(LibraryActionIntent).where(
            LibraryActionIntent.work_key == request_key, LibraryActionIntent.status == 'running',
            LibraryActionIntent.created_at > datetime.utcnow() - timedelta(minutes=5)))
        if running and action != 'confirm':
            return jsonify(error='The library request is still running. Wait for its result before changing this book.'), 409
        if action == 'confirm':
            activity.status = 'confirmed'
            activity.confirmed_at = datetime.utcnow()
            session.execute(update(LibraryActionIntent).where(
                LibraryActionIntent.work_key == request_key, LibraryActionIntent.status.in_(['running', 'uncertain'])
            ).values(status='success'))
            session.commit()
        else:
            item = json.loads(activity.payload)
            values = {'thumbs_up': bool(activity.previously_saved) if action == 'reset' else False,
                      'thumbs_down': False}
            if action == 'read':
                values['already_read'] = True
            statement = LibraryActivity.__table__.update().where(LibraryActivity.id == activity.id).values(
                status='needs_lookup' if action == 'reset' else 'read', confirmed_at=None,
            )
            related = [(r.id, values) for r in session.scalars(select(Recommendation))
                       if (*work_key(r.title, r.author), r.format) == (activity.title_key, activity.author_key, activity.format)]
            upsert_recommendation(session, title=item['title'], author=item['author'], format_type=item['format'],
                                  insert_values=values, update_values=values, related_updates=related,
                                  additional_statements=[statement, update(LibraryActionIntent).where(
                                      LibraryActionIntent.work_key == request_key,
                                      LibraryActionIntent.status.in_(['running', 'uncertain'])
                                  ).values(status='failed')])
        return jsonify(success=True)

    @bp.post('/api/arrivals/items/<int:item_id>/decision')
    def decision(item_id):
        body = request.get_json(silent=True) or {}
        action = body.get('action')
        if action not in ('save', 'pass', 'read', 'undo'):
            return jsonify(error='Unknown review action.'), 400
        session = request_database()
        row = session.get(ArrivalItem, item_id)
        if row is None:
            return jsonify(error='Arrival not found.'), 404
        item = json.loads(row.payload)
        values = {'thumbs_up': action == 'save', 'thumbs_down': action == 'pass'}
        if action == 'read':
            values['already_read'] = True
        try:
            # A pass/read hides the work across formats, so its reversal must also
            # clear a pass recorded on the other format or an alternate title.
            identity = work_key(item['title'], item['author'])
            related_updates = []
            for rec in session.scalars(select(Recommendation)):
                if work_key(rec.title, rec.author) != identity:
                    continue
                changes = {'thumbs_down': action == 'pass'}
                if action in ('pass', 'read') or rec.format == item['format']:
                    changes['thumbs_up'] = action == 'save'
                if action == 'read':
                    changes['already_read'] = True
                related_updates.append((rec.id, changes))
            upsert_recommendation(session, title=item['title'], author=item['author'], format_type=item['format'],
                                 insert_values={**values, 'isbn': item.get('isbn'),
                                                'recommendation_type': 'library_arrival',
                                                'category': ', '.join(item['subjects']),
                                                'reason': 'Discovered in your library’s recent arrivals'},
                                 update_values=values, related_updates=related_updates)
            return jsonify(success=True)
        except Exception:
            session.rollback()
            app.logger.exception('Could not save an arrival review decision')
            return jsonify(error='Could not save your decision. Please try again.'), 503

    app.register_blueprint(bp)
    # Exposed for integration tests and orderly test teardown.
    app.extensions['arrivals_jobs'] = manager
