import unittest
from scripts.test_openlibrary_synopses import Lookup

class OpenLibrarySynopsisTests(unittest.TestCase):
    def setUp(self):
        self.lookup=Lookup.__new__(Lookup)
        self.lookup.get=lambda key:{'name':'Example Writer'} if key=='/authors/OL1A' else {'name':'Someone Else'}
        self.record={'key':'/works/OL1W','title':'The First','authors':[{'author':{'key':'/authors/OL1A'}}],
                     'description':{'value':'<p>A woman discovers a family secret.</p>'}}
    def test_work_description_value_and_author_reference_are_parsed(self):
        result,note=self.lookup.accept(self.record,'First','Example Writer')
        self.assertIsNone(note);self.assertEqual(result['story'],'A woman discovers a family secret.')
        self.assertEqual(result['source'],'https://openlibrary.org/works/OL1W')
    def test_wrong_title_wrong_author_and_non_english_are_rejected(self):
        for data in [dict(self.record,title='Different'),dict(self.record,authors=[{'key':'/authors/OL2A'}]),
                     dict(self.record,languages=[{'key':'/languages/dut'}])]:
            result,note=self.lookup.accept(data,'First','Example Writer')
            self.assertIsNone(result);self.assertTrue(note)
    def test_dutch_description_without_language_metadata_is_rejected(self):
        data=dict(self.record,description={'value':'Een jonge Amishvrouw zoekt haar moeder die het gezin heeft verlaten.'})
        result,note=self.lookup.accept(data,'First','Example Writer')
        self.assertIsNone(result);self.assertIn('Dutch',note)
    def test_missing_description_does_not_become_synopsis_and_edition_author_can_be_inherited(self):
        data=dict(self.record,description=None)
        self.assertIsNone(self.lookup.accept(data,'First','Example Writer')[0])
        data=dict(self.record);data.pop('authors')
        self.assertIsNotNone(self.lookup.accept(data,'First','Example Writer',self.record['authors'])[0])

if __name__=='__main__':unittest.main()
