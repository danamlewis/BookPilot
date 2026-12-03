import unittest
from src.language_evidence import matching_language_codes
from src.personal_language_review import PersonalLanguageModel
from src.title_language_detector import title_language_prediction


class LanguageEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.model = PersonalLanguageModel([], [])

    def test_another_english_edition_does_not_certify_foreign_title(self):
        codes = matching_language_codes('Les secrets de Paris', editions=[
            {'title': 'Secrets of Paris', 'languages': [{'key': '/languages/eng'}]}])
        self.assertEqual(codes, set())

    def test_matching_english_edition_overrides_manual_title_flag(self):
        model = PersonalLanguageModel([('Author', 'To Die For')], [])
        self.assertEqual(model.assess('To Die For', edition_languages={'eng'}).confidence, 'none')

    def test_conflicting_metadata_requires_review(self):
        self.assertEqual(self.model.assess('The Secret Garden', edition_languages={'eng', 'fre'}).confidence, 'medium')
        self.assertEqual(self.model.assess('A Secret Love', edition_languages={'spa'}).confidence, 'medium')

    def test_english_subtitle_does_not_bypass_foreign_title(self):
        self.assertEqual(self.model.assess('Nos vies sous le même ciel / Our Lives Together').confidence, 'medium')

    def test_missing_metadata_is_not_foreign_evidence(self):
        self.assertNotEqual(self.model.assess('Emily', metadata_checked=True).confidence, 'high')

    def test_statistical_detector_recognizes_unlisted_foreign_words(self):
        for title in ['Không khoan nhượng', 'De verdwenen dochter']:
            self.assertEqual(title_language_prediction(title)[0], 'foreign', title)

    def test_english_title_without_metadata_can_pass(self):
        self.assertEqual(self.model.assess('The Relentless Moon', metadata_checked=True).confidence, 'none')

    def test_review_calibrated_threshold_catches_foreign_phrases(self):
        for title in ['La maison des souvenirs', 'De nieuwkomer', 'Kalbimin Gercegi', 'Niebezpieczny mezczyzna']:
            self.assertEqual(title_language_prediction(title)[0], 'foreign', title)
            self.assertEqual(self.model.assess(title).confidence, 'high', title)

    def test_english_metadata_cannot_silence_foreign_title_suspicion(self):
        self.assertEqual(self.model.assess('La maison des souvenirs', edition_languages={'eng'}).confidence, 'medium')
