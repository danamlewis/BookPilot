import unittest
from tests import test_library_arrivals as fixtures


class HoldEmailSettingsTests(unittest.TestCase):
    setUp = fixtures.ArrivalsApiTests.setUp
    tearDown = fixtures.ArrivalsApiTests.tearDown

    def test_local_email_round_trip_and_removal(self):
        endpoint = '/api/settings/hold-email'
        self.assertEqual(self.client.get(endpoint).get_json(), {'email': ''})
        response = self.client.post(endpoint, json={'email': ' reader@example.com '})
        self.assertEqual(response.get_json(), {'email': 'reader@example.com'})
        self.assertEqual(response.headers['Cache-Control'], 'no-store')
        self.assertEqual(self.client.get(endpoint).get_json(), response.get_json())
        self.assertEqual(self.client.post(endpoint, json={'email': ''}).get_json(), {'email': ''})

    def test_invalid_input_does_not_replace_setting(self):
        endpoint = '/api/settings/hold-email'
        self.client.post(endpoint, json={'email': 'reader@example.com'})
        for email in ('invalid', 'two@example.com\nother@example.com', None, 'x' * 255 + '@example.com'):
            self.assertEqual(self.client.post(endpoint, json={'email': email}).status_code, 400)
        self.assertEqual(self.client.get(endpoint).get_json()['email'], 'reader@example.com')
