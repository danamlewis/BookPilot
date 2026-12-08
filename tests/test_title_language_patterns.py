import unittest
from src.personal_language_review import PersonalLanguageModel

class TitleLanguagePatternTests(unittest.TestCase):
 def test_recognizes_foreign_phrases_without_manual_training(self):
  model=PersonalLanguageModel([],[])
  for title in ['Un dia mas', 'Desafío Final / Mercy', 'Profesor Dumbledore', 'Nos vies sous le même ciel','Viver depois de ti','Amanecer de la Verdad / Daylight','El imperio de la IA','Les fiancées Windham, Tome 3','Der lange Weg','Le cinque persone che incontri in cielo','Piec osób które spotykamy w niebie','Vlam van hoop','Ba-derekh el ha-osher','Tahpukhot ha-lev','un alt început','La fille de Portofino','Dame et le Feu de la Montagne']:
   self.assertEqual(model.assess(title).confidence,'high',title)
 def test_english_framing_names_and_ambiguous_words_are_preserved(self):
  model=PersonalLanguageModel([],[])
  for title in ['When Examples Die','The Art of La Dolce Vita','The Parisian Ledger','A Dame in Paris','Small Great Things','Keeper of Secret Maps','The Cornish Girls','Café on the Corner','The French Wife','Love in Ember Quay','Luma Fernwell']:
   self.assertNotEqual(model.assess(title).confidence,'high',title)
