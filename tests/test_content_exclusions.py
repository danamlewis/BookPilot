import json
import unittest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from src.models import Base, SystemMetadata, Recommendation
from src.content_exclusions import KEY, exclude_content

class ContentExclusionTests(unittest.TestCase):
    def setUp(self):
        self.engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(self.engine)
        self.session=sessionmaker(bind=self.engine)()
    def tearDown(self):self.session.close();self.engine.dispose()
    def test_both_formats_and_edition_aliases_excluded_without_negative_feedback(self):
        profile={'author':'Example Writer','books':[{'title':'First Novel (Harbor)','aliases':['First novel']}], 'series':['Harbor']}
        self.session.add(SystemMetadata(key=KEY,value=json.dumps([profile])));self.session.commit()
        books=[{'title':'First novel','author':'Example Writer','format':f} for f in ['ebook','audiobook']]
        books += [{'title':'New juvenile title','author':'Example Writer','series_name':'Harbor'}]
        keep=[{'title':'First novel','author':'Other Author'}, {'title':'Another Novel','author':'Example Writer'}]
        self.assertEqual(exclude_content(self.session,books+keep),keep)
        self.assertEqual(self.session.query(Recommendation).count(),0)
    def test_missing_policy_leaves_recommendations_unchanged(self):
        books=[{'title':'Another Novel','author':'Example Writer'}]
        self.assertEqual(exclude_content(self.session,books),books)

if __name__=='__main__':unittest.main()
