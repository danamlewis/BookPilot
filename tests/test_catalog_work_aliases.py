import unittest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session
from src.models import Base, Author, AuthorCatalogBook, Recommendation
from src.deduplication.catalog_cleanup import cleanup_within_author_catalog
from src.deduplication.aliases import load_aliases, alias_match
from src.curated_series import exclude_decided_works
from tests import test_catalog_inspections as fixtures


class WorkAliasTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine)
        self.s = Session(self.engine)
        self.author = Author(name='Mira Vale', normalized_name='Mira Vale')
        self.s.add(self.author)
        self.s.flush()

    def tearDown(self):
        self.s.close()
        self.engine.dispose()

    def book(self, title, **kwargs):
        b = AuthorCatalogBook(author_id=self.author.id, title=title, **kwargs)
        self.s.add(b)
        self.s.flush()
        return b

    def test_feedback_identities_and_all_provider_identifiers_survive_merge(self):
        a = self.book('Harbor Lantern', isbn='111', open_library_key='/works/A')
        b = self.book('Harbor Lantern (Coastal Chronicles Book #2)', isbn='222', open_library_key='/works/B')
        self.s.execute(text('CREATE UNIQUE INDEX feedback_identity ON recommendations(title,author,format)'))
        first = Recommendation(title=a.title, author=self.author.name, format='ebook', thumbs_up=True, catalog_book_id=a.id)
        second = Recommendation(title=b.title, author=self.author.name, format='ebook', thumbs_down=True, catalog_book_id=b.id)
        self.s.add_all([first, second]);self.s.flush()
        titles = [first.title, second.title]
        result = cleanup_within_author_catalog(self.s, [a,b], dry_run=False)
        self.s.commit();self.s.expire_all()
        self.assertEqual(result['rows_removed'], 1)
        self.assertEqual([first.title, second.title], titles)
        self.assertTrue(first.thumbs_up);self.assertTrue(second.thumbs_down)
        survivor = self.s.query(AuthorCatalogBook).one()
        self.assertEqual(first.catalog_book_id, survivor.id)
        self.assertEqual(second.catalog_book_id, survivor.id)
        aliases = load_aliases(self.s)
        self.assertEqual(aliases[0]['work_keys'], ['/works/A','/works/B'])
        self.assertEqual(alias_match(aliases, self.author.id, 'Renamed', '222', None), survivor.id)
        self.assertEqual(alias_match(aliases, self.author.id+1, titles[1], '222', '/works/B'), None)
        self.assertEqual(exclude_decided_works(self.s, [dict(title=survivor.title,author=self.author.name)], [second]), [])
        self.assertEqual(cleanup_within_author_catalog(self.s, [survivor], dry_run=False)['rows_removed'],0)

    def test_numbered_series_conflicts_and_packages_remain_separate(self):
        for titles in [('Harbor Lantern (Coastal Chronicles Book #1)', 'Harbor Lantern (Coastal Chronicles Book #2)'),
                       ('Harbor Lantern', 'Harbor Lantern (FREE PREVIEW)'),
                       ('Harbor Lantern', 'Harbor Lantern Collection'),
                       ('Harbor Lantern', 'Harbor Lantern (Two stories)'),
                       ('Harbor Lantern: A New Beginning', 'Harbor Lantern')]:
            with self.subTest(titles=titles):
                a,b = [self.book(t) for t in titles]
                self.assertEqual(cleanup_within_author_catalog(self.s,[a,b],dry_run=False)['rows_removed'],0)

    def test_conflicting_stored_positions_remain_separate(self):
        a=self.book('Harbor Lantern',series_name='Coastal Chronicles',series_position=1)
        b=self.book('Harbor Lantern (Coastal Chronicles)',series_name='Coastal Chronicles',series_position=2)
        self.assertEqual(cleanup_within_author_catalog(self.s,[a,b],dry_run=False)['rows_removed'],0)

    def test_known_series_label_matches(self):
        a=self.book('Harbor Lantern',series_name='Coastal Chronicles',series_position=1)
        b=self.book('Harbor Lantern (Coastal Chronicles)')
        self.assertEqual(cleanup_within_author_catalog(self.s,[a,b],dry_run=False)['rows_removed'],1)


class ImportAliasTests(unittest.TestCase):
    setUp = fixtures.CatalogInspectionTests.setUp
    tearDown = fixtures.CatalogInspectionTests.tearDown
    run_check = fixtures.CatalogInspectionTests.run_check

    def test_repeat_import_retains_both_source_work_ids_without_new_row(self):
        for key,title in [('/works/FIRST','Harbor Lantern'),('/works/SECOND','Harbor Lantern (Coastal Chronicles Book #1)')]:
            work=dict(key=key,title=title)
            client=fixtures.FakeClient([work],{key:dict(title=title,languages=['/languages/eng'])})
            result=self.run_check(client,only_recent=False)
            self.assertEqual(result['books_added'], 1 if key=='/works/FIRST' else 0)
        self.s.commit()
        entry=next(e for e in load_aliases(self.s) if 'Harbor Lantern' in e['titles'])
        self.assertEqual(entry['work_keys'], ['/works/FIRST','/works/SECOND'])
        client=fixtures.FakeClient([dict(key='/works/SECOND',title='Harbor Lantern (Coastal Chronicles Book #1)')],
                                  {'/works/SECOND':dict(title='Harbor Lantern (Coastal Chronicles Book #1)',languages=['/languages/eng'])})
        result=self.run_check(client,only_recent=False)
        self.assertEqual(result['books_added'],0)
        self.assertEqual(self.s.query(AuthorCatalogBook).filter_by(title='Harbor Lantern').count(),1)

    def test_forced_refresh_does_not_replace_a_listed_primary_or_promote_an_alias(self):
        title = 'Harbor Lantern'
        primary = {'key': '/works/PRIMARY', 'title': title}
        alternate = {'key': '/works/ALTERNATE', 'title': title}
        details = {work['key']: {'title': title, 'languages': ['/languages/eng']}
                   for work in (primary, alternate)}
        self.run_check(fixtures.FakeClient([primary], details), only_recent=False)

        for works in ([alternate, primary], [alternate]):
            self.run_check(fixtures.FakeClient(works, details), only_recent=False, force_refresh=True)
            book = self.s.query(AuthorCatalogBook).filter_by(title=title).one()
            self.assertEqual(book.open_library_key, primary['key'])
            self.assertEqual(alias_match(load_aliases(self.s), self.a.id, None, None, alternate['key']), book.id)
