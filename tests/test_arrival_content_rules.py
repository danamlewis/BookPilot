import unittest
from src.arrival_content_rules import assess_content


class LocalStoryRuleTests(unittest.TestCase):
    def test_rules_come_from_local_configuration(self):
        item = dict(title='Glasshouse', description='An orchid opens.', subjects=['Garden'])
        rule = dict(label='Plants', pattern='orchid', tags=['garden'])
        settings = dict(themes=[rule])
        def evaluate(config, familiar=False, selected=False):
            return assess_content(item, config, familiar=familiar, selected=selected)[0]
        self.assertIsNone(evaluate({}))
        self.assertIn('Plants', evaluate(settings))
        self.assertIsNone(evaluate(settings, familiar=True))
        self.assertIsNone(evaluate(settings, selected=True))
        self.assertIsNone(evaluate(dict(settings, exceptions=[dict(label='Glass', pattern='glasshouse')])))
        self.assertIsNotNone(evaluate(dict(unfamiliar_tags=['garden'])))
