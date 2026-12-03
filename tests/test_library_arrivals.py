import json
from datetime import datetime, timedelta
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import requests
from sqlalchemy import select
from src.library_arrivals import (collect_source, configure_url, lookback_days, normalize_item,
                                  library_description, parse_page, ranked_arrivals, search_url,
                                  validate_url, source_is_due, library_action_url)
from src.models import ArrivalItem, ArrivalSource, Author, AuthorCatalogBook, Book, Recommendation, get_session, init_db
from src.series import ignore_progress_series
import web.app as web_app


def media(media_id='1', title='The New Novel', author='Jane Writer', kind='audiobook', **extra):
    return {'id': media_id, 'title': title, 'firstCreatorName': author,
            'type': {'id': kind}, 'languages': [{'id': 'en'}],
            'subjects': [{'id': '115', 'name': 'Historical Fiction'}],
            'description': '<p>Gardeners restore an abandoned conservatory.</p>',
            'isAvailable': True, 'isHoldable': True, **extra}


def page(records, last_page=1, total=None):
    value = 'window.OverDrive.mediaItems = ' + json.dumps({r['id']: r for r in records}) + ';'
    if total:
        value += f'<h1>Showing 1-24 of {total} results</h1>'
    if last_page > 1:
        value += f'<a href="search?page={last_page}&amp;addedDate=days-0-14">Next</a>'
    if not records:
        value += '<p>No results</p>'
    return value


class ArrivalsTests(unittest.TestCase):
    def test_library_description_preserves_breaks_and_strips_attributed_opening_praise(self):
        synopsis = '<p>In <em>Bellwick</em>, a letter arrives.<br>It changes everything.</p><p>Years later…</p>'
        expected = 'In Bellwick, a letter arrives.\nIt changes everything.\n\nYears later…'
        praise = '<p>&ldquo;Wonderful.&rdquo; — Mira Calder<br>"Unforgettable." — Finn Vale</p>'
        self.assertEqual(library_description(praise + synopsis), expected)
        single_quoted_praise = (
            "<p>'A story you won't forget.' – Mira Calder, author of The Last Letter</p>"
            "<p>‘Deftly plotted’ – Books + Stories<br></p>"
        )
        self.assertEqual(library_description(single_quoted_praise + synopsis), expected)
        self.assertEqual(library_description(praise), '“Wonderful.” — Mira Calder\n"Unforgettable." — Finn Vale')
        self.assertEqual(library_description('“Come back,” she said.\n\n' + synopsis),
                         '“Come back,” she said.\n\n' + expected)
        self.assertEqual(library_description('“Wonderful.” — Mira Calder. ' + expected),
                         '“Wonderful.” — Mira Calder. ' + expected)

    def test_scan_refreshes_flattened_descriptions_and_retains_them_on_failure(self):
        detail = '<p>“Wonderful.” — Mira Calder</p><p>A letter arrives.</p><p>Years later…</p>'
        collect_source(self.session, self.source, fetch=lambda _:page([media()]), pause=lambda _:None)
        row = self.session.scalar(select(ArrivalItem))
        old = json.loads(row.payload)
        old.pop('description_format_version')
        old['description'] = '“Wonderful.” — Mira Calder A letter arrives. Years later…'
        row.payload = json.dumps(old)
        self.session.commit()

        def fetch(url):
            if '/media/' in url:
                raise requests.ConnectionError('Unavailable')
            return page([media()])

        collect_source(self.session, self.source, fetch=fetch, pause=lambda _:None)
        self.assertEqual(json.loads(row.payload)['description'], old['description'])

        collect_source(self.session, self.source, fetch=lambda _:page([media(description=detail)]),
                       pause=lambda _:None)
        self.assertEqual(json.loads(row.payload)['description'], 'A letter arrives.\n\nYears later…')

        collect_source(self.session, self.source, fetch=fetch, pause=lambda _:None)
        self.assertEqual(json.loads(row.payload)['description'], 'A letter arrives.\n\nYears later…')

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / 'test.db'
        self.engine = init_db(str(self.db))
        self.session = get_session(self.engine)
        self.source = ArrivalSource(name='Example Library', url='https://examplelibrary.overdrive.com/search?subject=115',
                                    genre='Historical Fiction', format='audiobook', english_only=True, weekly=True)
        self.session.add(self.source)
        self.session.commit()

    def tearDown(self):
        self.session.close()
        self.engine.dispose()
        self.tmp.cleanup()

    def test_series_number_uses_reading_order_not_rank(self):
        result = normalize_item(media(series='A Series', detailedSeries={'readingOrder': '3', 'rank': 4}), 'examplelibrary.overdrive.com')
        self.assertEqual(result['series_position'], '3')
        result = normalize_item(media(detailedSeries={'seriesName': 'A Series', 'rank': 9}), 'examplelibrary.overdrive.com')
        self.assertEqual(result['series'], 'A Series')
        self.assertEqual(result['series_position'], '')

    def test_url_validation_and_search_filters(self):
        for value in ('https://evil.com/search', 'https://examplelibrary.overdrive.com.evil.com/search',
                      'https://user:secret@examplelibrary.overdrive.com', 'http://examplelibrary.overdrive.com',
                      'https://examplelibrary.overdrive.com/account/sign-in', 'https://examplelibrary.overdrive.com/?card=123',
                      'https://examplelibrary.overdrive.com:8443'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate_url(value)
        configured = configure_url('https://examplelibrary.overdrive.com/search?subject=26&subject=115&addedDate=days-0-7&page=99', 'From URL')
        self.assertIn('subject=26&subject=115', configured)
        self.assertNotIn('addedDate', configured)
        self.assertIn('addedDate=days-0-14', search_url(self.source, 14, 1))
        self.assertIn('mediaTypes=audiobook', search_url(self.source, 14, 1))
        with self.assertRaises(ValueError):
            configure_url('https://examplelibrary.overdrive.com', 'From URL')

    def test_weekly_checks_resume_after_gaps_and_throttle_failed_attempts(self):
        now = datetime(2026, 10, 13, 3)
        self.assertTrue(source_is_due(self.source, now))
        self.source.last_checked = now - timedelta(days=6)
        self.assertFalse(source_is_due(self.source, now))
        self.source.last_checked = now - timedelta(days=8)
        self.source.last_attempt = now - timedelta(minutes=30)
        self.assertFalse(source_is_due(self.source, now))
        self.source.last_attempt = now - timedelta(hours=1)
        self.assertTrue(source_is_due(self.source, now))
        self.source.weekly = False
        self.assertFalse(source_is_due(self.source, now))

    def test_native_library_action_links_use_the_correct_title(self):
        item = normalize_item(media('123'), 'examplelibrary.overdrive.com')
        self.assertEqual(library_action_url(item), 'https://examplelibrary.overdrive.com/media/123#action=borrow~123')
        item['available'] = False
        self.assertEqual(library_action_url(item), 'https://examplelibrary.overdrive.com/media/123#action=hold~123')
        item['holdable'] = False
        self.assertIsNone(library_action_url(item))
        item['url'] = 'https://evil.com/media/123'
        with self.assertRaises(ValueError):
            library_action_url(item)

    def test_parser_does_not_execute_javascript_and_strips_html(self):
        records, last, _ = parse_page(page([media()], 3))
        self.assertEqual(last, 3)
        self.assertEqual(normalize_item(records[0], 'examplelibrary.overdrive.com')['description'], 'Gardeners restore an abandoned conservatory.')
        with self.assertRaises(ValueError):
            parse_page('<html>Sign in</html>')
        with self.assertRaises(ValueError):
            parse_page('window.OverDrive.mediaItems = {};')
        self.assertEqual(parse_page(page([]))[0], [])

    def test_parser_accepts_book_arrays_and_confirmed_empty_arrays(self):
        html = '<script>window.OverDrive.mediaItems = ' + json.dumps([media()]) + ';</script>'
        self.assertEqual(parse_page(html)[0], [media()])
        self.assertEqual(parse_page('<script>window.OverDrive.mediaItems = [];</script><p>We couldn’t find any matches.</p>')[0], [])

    def test_parser_reports_shapes_and_rejects_false_empty_results(self):
        for value, reason in (('null', 'was null'), ('42', 'was int'),
                              ('[null]', 'valid book IDs'), ('{"message":"unavailable"}', 'valid book IDs'),
                              ('{"1":', 'invalid JSON')):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, reason):
                parse_page('<script>window.OverDrive.mediaItems = ' + value + ';</script>')
        for suffix in ('', '<script>const template = "No results";</script>',
                       '<p>No results</p><h1>Showing 1-24 of 48 results</h1>',
                       '<p>No results</p><a href="/search?page=2">Next</a>'):
            with self.subTest(suffix=suffix), self.assertRaisesRegex(ValueError, 'consistent empty-results'):
                parse_page('<script>window.OverDrive.mediaItems = [];</script>' + suffix)

    def test_scan_retries_incomplete_public_data_once_and_recovers(self):
        calls, pauses = [], []
        def fetch(url):
            calls.append(url)
            return 'window.OverDrive.mediaItems = null;' if len(calls) == 1 else page([])
        result = collect_source(self.session, self.source, fetch=fetch, pause=pauses.append)
        self.assertEqual(calls, [calls[0], calls[0]])
        self.assertEqual(pauses, [3])
        self.assertEqual(result['page_retries'], 1)
        self.assertIsNotNone(self.source.last_checked)

    def test_scan_bounds_parse_retries_and_preserves_previous_cursor(self):
        stamp = datetime.utcnow() - timedelta(days=8)
        self.source.last_checked = stamp
        self.session.commit()
        for fail_later in (False, True):
            calls = []
            def fetch(url):
                calls.append(url)
                if fail_later and len(calls) == 2:
                    return page([media()], 2)
                return 'window.OverDrive.mediaItems = null;'
            with self.subTest(fail_later=fail_later), self.assertRaisesRegex(ValueError, 'was null'):
                collect_source(self.session, self.source, fetch=fetch, pause=lambda _: None)
            self.session.rollback()
            self.assertEqual(len(calls), 3 if fail_later else 2)
            self.assertEqual(self.source.last_checked, stamp)
            self.assertEqual(list(self.session.scalars(select(ArrivalItem))), [])

    def test_scan_does_not_retry_http_blocks(self):
        for status in (403, 429):
            response = requests.Response()
            response.status_code = status
            with patch('src.library_arrivals.time.sleep') as pause:
                fetch = unittest.mock.Mock(side_effect=requests.HTTPError(response=response))
                with self.subTest(status=status), self.assertRaises(requests.HTTPError):
                    collect_source(self.session, self.source, fetch=fetch, pause=pause)
                self.session.rollback()
                fetch.assert_called_once()
                pause.assert_not_called()

    def test_overlapping_scans_paginate_dedupe_and_filter_formats_languages(self):
        def fetch(url):
            if '/media/' in url:
                return page([media(url.rsplit('/', 1)[1])])
            if 'page=2' in url:
                return page([media('4')], 2)
            return page([media('1'), media('2', kind='ebook'),
                         media('3', languages=[{'id':'fr'}])], 2)
        first = collect_source(self.session, self.source, fetch=fetch, pause=lambda _:None)
        rows = list(self.session.scalars(select(ArrivalItem)))
        self.assertEqual(first['new'], 2)
        self.assertEqual({r.media_id for r in rows}, {'1', '4'})
        stamp = rows[0].first_seen
        with patch('src.library_arrivals.datetime') as clock:
            clock.utcnow.return_value = datetime.utcnow() + timedelta(days=8)
            second = collect_source(self.session, self.source, fetch=fetch, pause=lambda _:None)
        self.assertEqual(second['new'], 0)
        self.assertEqual(rows[0].first_seen, stamp)
        self.assertEqual(lookback_days(datetime.utcnow()-timedelta(days=25), datetime.utcnow()), 90)

    def test_failed_page_preserves_cursor_and_commits_no_partial_arrivals(self):
        stamp = datetime.utcnow()-timedelta(days=8)
        self.source.last_checked = stamp
        self.session.commit()
        def fetch(url):
            if 'page=2' in url:
                raise ValueError('Network unavailable')
            return page([media()], 2)
        with self.assertRaises(ValueError):
            collect_source(self.session, self.source, fetch=fetch, pause=lambda _:None)
        self.session.rollback()
        self.assertEqual(self.source.last_checked, stamp)
        self.assertEqual(list(self.session.scalars(select(ArrivalItem))), [])

    def test_repeated_or_truncated_pages_fail_instead_of_advancing_cursor(self):
        for html in (page([media()], 2), page([media()], 100, 2401)):
            with self.assertRaises(ValueError):
                collect_source(self.session, self.source, fetch=lambda _:html, pause=lambda _:None)
            self.session.rollback()
            self.assertIsNone(self.source.last_checked)

    def test_detail_failure_keeps_preview_and_is_reported(self):
        def fetch(url):
            if '/media/' in url:
                raise ValueError('Detail unavailable')
            return page([media()])
        result = collect_source(self.session, self.source, fetch=fetch, pause=lambda _:None)
        self.assertEqual(result['description_errors'], 1)
        item = self.session.scalars(select(ArrivalItem)).one()
        self.assertFalse(json.loads(item.payload)['full_description'])
        self.assertIsNotNone(self.source.last_checked)

    def test_history_matching_across_formats_and_multiple_library_options(self):
        other = ArrivalSource(name='Other card', url='https://other.overdrive.com/search?subject=115',
                              genre='Historical Fiction', format='audiobook', english_only=True)
        self.session.add(other)
        self.session.add(Book(title='The Old Novel', author='Jane Writer', format='ebook'))
        self.session.add(Author(name='Hidden Writer', normalized_name='Hidden Writer', hidden=True))
        self.session.add(Recommendation(title='Passed Novel', author='New Writer', format='ebook', thumbs_down=True))
        self.session.commit()
        for source in (self.source, other):
            for raw in (media('1'),media('2',title='Old Novel (Unabridged Edition)'),
                        media('3',title='Passed Novel',author='New Writer'),
                        media('4',title='Hidden Novel',author='Hidden Writer')):
                item=normalize_item(raw, source.url.split('/')[2])
                self.session.add(ArrivalItem(source_id=source.id, media_id=item['media_id'], payload=json.dumps(item)))
        self.session.commit()
        ranked=ranked_arrivals(self.session)
        self.assertEqual(len(ranked),4)
        self.assertEqual(len(ranked[0]['libraries']),2)
        self.assertEqual(next(r for r in ranked if r['title']=='The New Novel')['bucket'], 'familiar')
        self.assertTrue(all(r['bucket']=='excluded' for r in ranked if r['title']!='The New Novel'))

    def test_series_screen_requires_four_distinct_passes_and_reverses_on_undo(self):
        def arrival(media_id, title, author='Jane Writer', kind='audiobook', series='Hollow Lane'):
            raw = media(media_id, title, author, kind)
            item = normalize_item(raw, 'example.overdrive.com')
            item['series'] = series
            self.session.add(ArrivalItem(source_id=self.source.id, media_id=media_id, payload=json.dumps(item)))

        decisions = []
        for index, title in enumerate(('First Tale', 'Second Tale', 'Third Tale', 'Fourth Tale')):
            arrival(str(index), title, series='Hollow Lane' if index < 3 else '')
            decision = Recommendation(title=title, author='Jane Writer', format='audiobook', thumbs_down=index < 3)
            decisions.append(decision)
            self.session.add(decision)
        catalog_author = Author(name='Jane Writer', normalized_name='Jane Writer')
        self.session.add(catalog_author)
        self.session.flush()
        self.session.add(AuthorCatalogBook(author_id=catalog_author.id, title='Fourth Tale', series_name='Hollow Lane'))
        self.session.add(Recommendation(title='First Tale', author='Jane Writer', format='ebook', thumbs_down=True))
        arrival('10', 'Next Tale')
        arrival('11', 'Next Tale', kind='ebook', series='')
        arrival('12', 'Unrelated Tale', author='New Writer')
        arrival('13', 'Saved Tale')
        self.session.add(Recommendation(title='Saved Tale', author='Jane Writer', format='audiobook', thumbs_up=True))
        self.session.add(Book(title='A Prior Story', author='Jane Writer', format='ebook'))
        self.session.commit()

        self.assertTrue(all(row['awaiting_review'] for row in ranked_arrivals(self.session, personal_filters=True) if row['title'] == 'Next Tale'))
        decisions[-1].thumbs_down = True
        self.session.commit()
        standard = ranked_arrivals(self.session)
        self.assertTrue(all(row['awaiting_review'] for row in standard if row['title'] == 'Next Tale'))
        ranked = ranked_arrivals(self.session, personal_filters=True)
        next_editions = [row for row in ranked if row['title'] == 'Next Tale']
        self.assertEqual(len(next_editions), 2)
        for row in next_editions:
            self.assertEqual(row['bucket'], 'excluded')
            self.assertEqual(row['reason'], 'Series excluded after 4 passed titles')
            self.assertFalse(row['awaiting_review'])
            self.assertIsNone(row['review_decision'])
        self.assertEqual(next(row['bucket'] for row in ranked if row['title'] == 'Saved Tale'), 'saved')
        self.assertTrue(next(row['awaiting_review'] for row in ranked if row['title'] == 'Unrelated Tale'))

        decisions[-1].thumbs_down = False
        self.session.commit()
        self.assertTrue(all(row['awaiting_review'] for row in ranked_arrivals(self.session, personal_filters=True) if row['title'] == 'Next Tale'))

    def test_explicit_series_exclusion_respects_author_and_local_opt_in(self):
        for media_id, title, author, series in (
            ('1', 'Familiar Tale', 'Jane Writer', ''),
            ('2', 'Unfamiliar Tale', 'New Writer', 'Harbor Road'),
            ('3', 'Ignored Tale', 'Jane Writer', 'Harbor Road'),
        ):
            item = normalize_item(media(media_id, title, author), 'example.overdrive.com')
            item['series'] = series
            self.session.add(ArrivalItem(source_id=self.source.id, media_id=media_id, payload=json.dumps(item)))
        self.session.add(Recommendation(title='A Prior Story', author='Jane Writer', format='ebook', already_read=True))
        ignore_progress_series(self.session, author='Jane Writer', name='Harbor Road')

        standard = {row['title']: row for row in ranked_arrivals(self.session)}
        self.assertTrue(standard['Ignored Tale']['awaiting_review'])
        adjusted = {row['title']: row for row in ranked_arrivals(self.session, personal_filters=True)}
        self.assertTrue(adjusted['Familiar Tale']['awaiting_review'])
        self.assertTrue(adjusted['Unfamiliar Tale']['awaiting_review'])
        self.assertEqual(adjusted['Ignored Tale']['bucket'], 'excluded')
        self.assertFalse(adjusted['Ignored Tale']['awaiting_review'])
        self.assertEqual(adjusted['Ignored Tale']['reason'], 'Series explicitly ignored in BookPilot')

    def test_fantasy_tag_preserves_familiar_authors_and_combined_library_cards(self):
        self.session.add(Book(title='An Earlier Book', author='Jane Writer', format='ebook'))
        other = ArrivalSource(name='Other library', url='https://other.overdrive.com/search?subject=115',
                              genre='Historical Fiction', format='audiobook', english_only=True)
        self.session.add(other)
        self.session.flush()
        for source, tags in ((self.source, ['Historical Fiction']), (other, ['Historical Fiction', ' Fantasy '])):
            raw = media(subjects=[{'name': tag} for tag in tags])
            self.session.add(ArrivalItem(source_id=source.id, media_id='1',
                                        payload=json.dumps(normalize_item(raw, source.url.split('/')[2]))))
        raw = media('2', title='Fantasy mentioned in the description', description='A fantasy of moving to France.')
        self.session.add(ArrivalItem(source_id=self.source.id, media_id='2',
                                    payload=json.dumps(normalize_item(raw, 'examplelibrary.overdrive.com'))))
        self.session.commit()
        results = {row['media_id']: row for row in ranked_arrivals(self.session)}
        self.assertEqual(results['1']['bucket'], 'familiar')
        self.assertEqual(results['2']['bucket'], 'familiar')

    def test_unknown_authors_remain_browsable_with_sparse_history(self):
        raw = media('1', author='Unfamiliar Writer')
        self.session.add(ArrivalItem(source_id=self.source.id, media_id='1', payload=json.dumps(normalize_item(raw,'examplelibrary.overdrive.com'))))
        self.session.commit()
        item=ranked_arrivals(self.session)[0]
        self.assertEqual(item['bucket'], 'other')
        self.assertEqual(item['author_count'], 0)
        self.assertEqual(item['similar_books'], [])

    def test_similarity_uses_read_descriptions_without_familiar_author_bonus(self):
        book = Book(title='The Copper Conservatory', author='Known Writer', format='ebook')
        self.session.add(book)
        self.session.flush()
        author = Author(name='Known Writer', normalized_name='Known Writer')
        self.session.add(author)
        self.session.flush()
        self.session.add(AuthorCatalogBook(author_id=author.id, title=book.title,
            is_read=True, matched_book_id=book.id,
            description='Gardeners restore an abandoned conservatory, planting local herbs and repairing the glass dome with volunteers.'))
        raw = media('1', author='Unfamiliar Writer',
                    description='Gardeners restore an abandoned conservatory, planting local herbs and repairing the glass dome with volunteers.')
        self.session.add(ArrivalItem(source_id=self.source.id, media_id='1',
            payload=json.dumps(normalize_item(raw, 'examplelibrary.overdrive.com'))))
        self.session.commit()
        item = ranked_arrivals(self.session)[0]
        self.assertEqual(item['bucket'], 'review')
        self.assertEqual(item['author_count'], 0)
        self.assertEqual(item['similar_books'][0]['title'], book.title)

    def test_exact_subject_filters_are_verified_locally(self):
        result = collect_source(self.session, self.source,
            fetch=lambda _:page([media(subjects=[{'id': '77', 'name': 'Romance'}])]),
            pause=lambda _:None)
        self.assertEqual(result['new'], 0)
        self.assertEqual(list(self.session.scalars(select(ArrivalItem))), [])

    def test_queue_counts_are_validated_and_library_options_sorted(self):
        libraries = [('Long queue', False, 15), ('Short queue', False, 5),
                     ('Unknown queue', False, None), ('Available library', True, 0)]
        for index, (name, available, holds) in enumerate(libraries):
            source = ArrivalSource(name=name, url=f'https://library{index}.overdrive.com/search?subject=115',
                                   genre='Historical Fiction', format='audiobook', english_only=True)
            self.session.add(source)
            self.session.flush()
            raw = media(holdsCount=holds, isAvailable=available)
            item = normalize_item(raw, f'library{index}.overdrive.com')
            self.session.add(ArrivalItem(source_id=source.id, media_id='1', payload=json.dumps(item)))
        self.session.commit()
        options = ranked_arrivals(self.session)[0]['libraries']
        self.assertEqual([o['library'] for o in options],
                         ['Available library', 'Short queue', 'Long queue', 'Unknown queue'])
        self.assertEqual([o['holds_count'] for o in options], [0, 5, 15, None])
        for value in (-1, True, 'unknown', None):
            self.assertIsNone(normalize_item(media(holdsCount=value), 'examplelibrary.overdrive.com')['holds_count'])
        self.assertEqual(normalize_item(media(holdsCount='5'), 'examplelibrary.overdrive.com')['holds_count'], 5)


class ArrivalsApiTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.old_path=web_app.DB_PATH
        web_app.DB_PATH=Path(self.tmp.name)/'web.db'
        web_app.app.config['TESTING']=True
        self.client=web_app.app.test_client()
        self.jobs=web_app.app.extensions['arrivals_jobs']
        # Job state persists across API tests, but no worker is running.
        with self.jobs._lock:
            self.jobs._job=None

    def tearDown(self):
        self.jobs.wait(5)
        web_app.DB_PATH=self.old_path
        self.tmp.cleanup()

    def test_listing_reuses_rankings_until_database_changes(self):
        with patch('web.arrivals.ranked_arrivals', return_value=[]) as rank:
            first = self.client.get('/api/arrivals')
            second = self.client.get('/api/arrivals')
            self.assertEqual(first.status_code, 200)
            self.assertEqual(first.headers['X-BookPilot-Arrivals-Cache'], 'miss')
            self.assertEqual(second.headers['X-BookPilot-Arrivals-Cache'], 'hit')
            self.assertEqual(second.headers['Cache-Control'], 'no-store')
            self.assertEqual(rank.call_count, 1)
            self.save_source()
            third = self.client.get('/api/arrivals')
            self.assertEqual(third.headers['X-BookPilot-Arrivals-Cache'], 'miss')
            self.assertEqual(rank.call_count, 2)

    def test_cached_listing_keeps_job_status_live(self):
        with patch('web.arrivals.ranked_arrivals', return_value=[]):
            self.client.get('/api/arrivals')
            with patch.object(self.jobs, 'snapshot', return_value={'id':'fresh-job', 'state':'running'}):
                response = self.client.get('/api/arrivals')
            self.assertEqual(response.headers['X-BookPilot-Arrivals-Cache'], 'hit')
            self.assertEqual(response.get_json()['job']['id'], 'fresh-job')

    def save_source(self, **changes):
        return self.client.post('/api/arrivals/sources',json={
            'name':'Example Library','url':'https://examplelibrary.overdrive.com','genre':'Historical Fiction',
            'format':'audiobook','weekly':False, **changes})

    def add_arrival(self, **changes):
        source = self.save_source().get_json()['source']
        engine = init_db(str(web_app.DB_PATH))
        session = get_session(engine)
        item = normalize_item(media(**changes), 'examplelibrary.overdrive.com')
        row = ArrivalItem(source_id=source['id'], media_id=item['media_id'], payload=json.dumps(item))
        session.add(row)
        session.commit()
        row_id = row.id
        session.close()
        engine.dispose()
        return row_id

    def submit_library_action(self, row_id, action, origin='http://localhost'):
        return self.client.post(f'/library-arrivals/items/{row_id}/library-action',
                                data={'action': action}, headers={'Origin': origin})

    def test_borrow_and_hold_redirect_into_native_browser_flows(self):
        row_id = self.add_arrival()
        with patch('web.arrivals.fetch_html', return_value=page([media()])):
            response = self.submit_library_action(row_id, 'borrow')
        self.assertEqual(response.status_code, 303)
        self.assertEqual(response.headers['Location'], 'https://examplelibrary.overdrive.com/media/1#action=borrow~1')
        listed = self.client.get('/api/arrivals').get_json()['items'][0]
        self.assertEqual(listed['bucket'], 'library')
        activity = listed['library_activity']
        self.assertEqual(activity['status'], 'requested')
        self.assertEqual(self.client.get('/api/books-to-read').get_json()['total'], 1)
        self.assertEqual(self.client.post(f"/api/arrivals/library-activity/{activity['id']}", json={'action': 'confirm'}).status_code, 200)
        self.assertEqual(self.client.get('/api/arrivals').get_json()['items'][0]['library_activity']['label'], 'Borrowed')
        self.assertEqual(self.client.post(f"/api/arrivals/library-activity/{activity['id']}", json={'action': 'reset'}).status_code, 200)
        self.assertEqual(self.client.get('/api/books-to-read').get_json()['total'], 0)
        with patch('web.arrivals.fetch_html', return_value=page([media(isAvailable=False)])):
            response = self.submit_library_action(row_id, 'hold')
        self.assertEqual(response.status_code, 303)
        self.assertEqual(response.headers['Location'], 'https://examplelibrary.overdrive.com/media/1#action=hold~1')
        # Launching saves the book; confirmation remains a separate user decision.
        self.assertEqual(self.client.get('/api/books-to-read').get_json()['total'], 1)
        self.assertIsNone(self.client.get('/api/arrivals').get_json()['sources'][0]['last_checked'])
        source_id = self.client.get('/api/arrivals').get_json()['sources'][0]['id']
        self.assertEqual(self.client.delete(f'/api/arrivals/sources/{source_id}').status_code, 200)
        retained = self.client.get('/api/arrivals').get_json()['items'][0]
        self.assertEqual(retained['bucket'], 'library')
        self.assertEqual(retained['library_activity']['label'], 'Hold requested')

    def test_changed_availability_never_silently_switches_actions(self):
        row_id = self.add_arrival(isAvailable=False)
        with patch('web.arrivals.fetch_html', return_value=page([media()])):
            response = self.submit_library_action(row_id, 'hold')
        self.assertEqual(response.status_code, 200)
        self.assertNotIn('Location', response.headers)
        self.assertIn('now available', response.get_data(as_text=True))
        self.assertIn('value="borrow"', response.get_data(as_text=True))
        with patch('web.arrivals.fetch_html', return_value=page([media(isAvailable=False)])):
            response = self.submit_library_action(row_id, 'borrow')
        self.assertEqual(response.status_code, 200)
        self.assertIn('value="hold"', response.get_data(as_text=True))

    def test_failed_refresh_and_cross_site_forms_do_not_launch_actions(self):
        row_id = self.add_arrival()
        with patch('web.arrivals.fetch_html') as fetch:
            response = self.submit_library_action(row_id, 'borrow', 'https://evil.com')
            self.assertEqual(response.status_code, 403)
            fetch.assert_not_called()
        with patch('web.arrivals.fetch_html', side_effect=ValueError('Unavailable')):
            response = self.submit_library_action(row_id, 'borrow')
        self.assertEqual(response.status_code, 502)
        self.assertNotIn('Location', response.headers)
        self.assertIn('Open the library page', response.get_data(as_text=True))
        self.assertEqual(self.client.get('/api/books-to-read').get_json()['total'], 0)
        self.assertIsNone(self.client.get('/api/arrivals').get_json()['items'][0]['library_activity'])

    def test_unavailable_unholdable_title_offers_only_the_library_page(self):
        row_id = self.add_arrival()
        with patch('web.arrivals.fetch_html', return_value=page([media(isAvailable=False, isHoldable=False)])):
            response = self.submit_library_action(row_id, 'borrow')
        self.assertEqual(response.status_code, 200)
        self.assertNotIn('<form', response.get_data(as_text=True))

    def test_source_configuration_and_edit_reset(self):
        self.assertEqual(self.client.get('/library-arrivals').status_code,200)
        response=self.save_source()
        self.assertEqual(response.status_code,200)
        source=response.get_json()['source']
        self.assertEqual(self.save_source().status_code,400)
        self.assertEqual(self.save_source(format='both').status_code,400)
        self.assertEqual(self.save_source(url='https://evil.com').status_code,400)
        updated=self.save_source(id=source['id'],format='ebook')
        self.assertEqual(updated.status_code,200)
        self.assertIsNone(updated.get_json()['source']['last_checked'])
        self.assertEqual(self.client.delete('/api/arrivals/sources/'+str(source['id'])).status_code,200)
        self.assertEqual(self.client.get('/api/arrivals').get_json()['sources'],[])

    def test_background_scan_review_and_to_read_integration(self):
        source=self.save_source().get_json()['source']
        with patch('src.library_arrivals.fetch_html',return_value=page([media()])):
            # Default function arguments bind at import; replace the web-level collector fetch explicitly.
            original=collect_source
            with patch('web.arrivals.collect_source',side_effect=lambda session,source,progress:original(session,source,progress,fetch=lambda _:page([media()]),pause=lambda _:None)):
                response=self.client.post('/api/arrivals/check',json={'source_ids':[source['id']]})
                self.assertEqual(response.status_code,202)
                self.jobs.wait(5)
        self.assertEqual(self.jobs.snapshot()['state'],'succeeded',self.jobs.snapshot())
        item=self.client.get('/api/arrivals').get_json()['items'][0]
        endpoint=f'/api/arrivals/items/{item["id"]}/decision'
        self.assertEqual(self.client.post(endpoint,json={'action':'save'}).status_code,200)
        to_read=self.client.get('/api/books-to-read').get_json()
        self.assertEqual(to_read['total'],1,to_read)
        self.assertEqual(self.client.get('/api/arrivals').get_json()['items'][0]['bucket'],'saved')
        self.client.post(endpoint,json={'action':'pass'})
        self.assertEqual(self.client.get('/api/arrivals').get_json()['items'][0]['bucket'],'excluded')
        # Undoing an audio arrival's pass must also clear the same work's ebook pass.
        engine = init_db(str(web_app.DB_PATH))
        session = get_session(engine)
        session.add(Recommendation(title='New Novel', author='Jane Writer', format='ebook', thumbs_down=True))
        session.commit()
        session.close()
        engine.dispose()
        self.client.post(endpoint,json={'action':'undo'})
        self.assertNotEqual(self.client.get('/api/arrivals').get_json()['items'][0]['bucket'],'excluded')
        self.client.post(endpoint,json={'action':'read'})
        self.assertEqual(self.client.get('/api/arrivals').get_json()['items'][0]['bucket'],'excluded')


if __name__=='__main__':
    unittest.main()
