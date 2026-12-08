import json
from pathlib import Path
import tempfile
import unittest
from flask import Flask
from src.models import ArrivalItem, ArrivalSource, Recommendation, SystemMetadata, init_db, get_session
from src.library_tag_rules import KEY, excluded_tags
from src.library_arrivals import ranked_arrivals
from web.settings import register_settings


class LibraryTagRuleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = init_db(str(Path(self.tmp.name) / 'rules.db'))
        self.session = get_session(self.engine)
        app = Flask(__name__)
        register_settings(app, lambda: self.session)
        self.client = app.test_client()

    def tearDown(self):
        self.session.close()
        self.engine.dispose()
        self.tmp.cleanup()

    def test_audience_choices_start_empty_and_preserve_work_decisions(self):
        from src.audience_preferences import POLICY_KEY, load_policy
        url = '/api/settings/audiences'
        self.assertEqual(self.client.get(url).json['audiences'], [])
        works = [['writer', 'example']]
        self.session.add(SystemMetadata(key=POLICY_KEY, value=json.dumps({'works': works})))
        self.session.commit()
        for labels in (['adult'], ['young_adult'], []):
            self.assertEqual(self.client.post(url, json={'audiences': labels}).json['audiences'], labels)
            self.assertEqual(self.client.get(url).json['audiences'], labels)
            self.assertEqual(load_policy(self.session)['works'], works)
        self.assertEqual(self.client.post(url, json={'audiences': ['unknown']}).status_code, 400)

    def test_edit_validate_and_clear_rules(self):
        self.assertEqual(self.client.get('/api/settings/library-tags').get_json()['tags'], [])
        response = self.client.post('/api/settings/library-tags', json={'tags':['  Short   Stories ', 'short stories']})
        self.assertEqual(response.get_json()['tags'], ['Short Stories'])
        self.session.expire_all()
        self.assertEqual(excluded_tags(self.session), ['Short Stories'])
        for invalid in (None, 'Comics', [42], [''], ['x'*151], ['Comics']*101):
            self.assertEqual(self.client.post('/api/settings/library-tags', json={'tags':invalid}).status_code, 400)
        self.client.post('/api/settings/library-tags', json={'tags':[]})
        self.assertEqual(excluded_tags(self.session), [])

    def test_only_explicit_subject_tags_exclude_and_removal_restores(self):
        source = ArrivalSource(name='Example Library', url='https://example.overdrive.com',
                               genre='Fiction', format='ebook', english_only=True, weekly=False)
        self.session.add(source)
        self.session.flush()
        for index, tags in enumerate((['  comic AND graphic books  '], ['Graphic Novels'], ['Fiction']), 1):
            payload = dict(title=f'Discovery {index}', author='Mira Calder', format='ebook',
                           description='Comic and Graphic Books', categories=tags, subjects=tags,
                           available=True, holdable=True, url=f'https://example.overdrive.com/media/{index}')
            self.session.add(ArrivalItem(source_id=source.id, media_id=str(index), payload=json.dumps(payload)))
        self.session.commit()
        self.assertTrue(all(item['bucket'] != 'excluded' for item in ranked_arrivals(self.session)))
        self.client.post('/api/settings/library-tags', json={'tags':['Comic and Graphic Books', 'Graphic Novels']})
        results = {item['title']:item for item in ranked_arrivals(self.session)}
        self.assertEqual(results['Discovery 1']['bucket'], 'excluded')
        self.assertEqual(results['Discovery 2']['bucket'], 'excluded')
        self.assertNotEqual(results['Discovery 3']['bucket'], 'excluded')
        self.assertIn('tag excluded', results['Discovery 1']['reason'])
        self.assertTrue(results['Discovery 1']['awaiting_review'])
        self.assertEqual(self.session.query(Recommendation).count(), 0)
        self.client.post('/api/settings/library-tags', json={'tags':[]})
        self.assertTrue(all(item['bucket'] != 'excluded' for item in ranked_arrivals(self.session)))

    def test_automatic_filter_does_not_make_a_pass_unreviewed_again(self):
        self.test_only_explicit_subject_tags_exclude_and_removal_restores()
        self.session.add(Recommendation(title='Discovery 1', author='Mira Calder', format='ebook', thumbs_down=True))
        self.session.commit()
        self.client.post('/api/settings/library-tags', json={'tags':['Comic and Graphic Books']})
        result = next(item for item in ranked_arrivals(self.session) if item['title'] == 'Discovery 1')
        self.assertFalse(result['awaiting_review'])
