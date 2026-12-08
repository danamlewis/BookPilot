import json
from datetime import datetime
import unittest

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from src.library_activity import work_key
from src.models import Base, LibraryActivity, Recommendation
from src.ranking_benchmark import evaluate_prospective


class ProspectiveRankingTests(unittest.TestCase):
    def setUp(self):
        self.engine=create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine)
        self.session=Session(self.engine)
        self.rows=[dict(title=f'Future discovery {n}',author=name,previous_score=30+n*10,
                       hybrid_score=60-n*10,work_key=list(work_key(f'Future discovery {n}',name)))
                   for n,name in enumerate(('Mira Calder','Orin Vale','Celia Moss','Juniper Lark'))]
        self.recorded=dict(stage='prospective_predictions',recorded_at='2026-10-01T12:00:00+00:00',
                           selected_config={'blend':1},predictions=self.rows)

    def tearDown(self):
        self.session.close()
        self.engine.dispose()

    def decision(self,index,label,when=datetime(2026,10,2)):
        row=self.rows[index]
        rec=Recommendation(title=row['title'],author=row['author'],format='ebook',
                           thumbs_up=label=='saved',thumbs_down=label=='pass',feedback_date=when)
        self.session.add(rec)
        return rec

    def test_unreviewed_and_earlier_decisions_remain_unlabeled(self):
        self.decision(0,'saved',datetime(2026,9,30))
        self.session.commit()
        result=evaluate_prospective(self.session,self.recorded)
        self.assertEqual(result['forecast_works'],4)
        self.assertEqual(result['labeled_works'],0)
        self.assertFalse(result['hybrid']['available'])

    def test_later_outcomes_use_original_predictions_without_fitting(self):
        self.decision(0,'saved'); self.decision(1,'pass')
        self.session.commit()
        result=evaluate_prospective(self.session,self.recorded)
        self.assertEqual(result['labeled_works'],2)
        self.assertEqual(result['previous']['auc'],0)
        self.assertEqual(result['hybrid']['auc'],1)
        self.assertEqual(result['predictions'][0]['hybrid_score'],self.rows[0]['hybrid_score'])
        self.assertFalse(self.session.dirty)

    def test_pending_automatic_save_is_not_a_future_selection(self):
        self.decision(0,'saved')
        row=self.rows[0]; key=row['work_key']
        self.session.add(LibraryActivity(title_key=key[0],author_key=key[1],format='ebook',
            action='hold',status='requested',library_name='Test Library',payload=json.dumps(row),
            requested_at=datetime(2026,10,2),previously_saved=False))
        self.session.commit()
        self.assertEqual(evaluate_prospective(self.session,self.recorded)['labeled_works'],0)

    def test_technical_rejections_are_excluded_and_confirmation_is_a_selection(self):
        rec=self.decision(0,'pass'); rec.non_english=True
        row=self.rows[1]; key=row['work_key']
        self.session.add(LibraryActivity(title_key=key[0],author_key=key[1],format='ebook',
            action='hold',status='confirmed',library_name='Test Library',payload=json.dumps(row),
            requested_at=datetime(2026,10,2),confirmed_at=datetime(2026,10,2)))
        self.session.commit()
        result=evaluate_prospective(self.session,self.recorded)
        self.assertEqual(result['labeled_works'],1)
        self.assertEqual(result['previous']['selected'],1)
