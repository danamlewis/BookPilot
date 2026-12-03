import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile
from unittest.mock import patch

from scripts import build_library_extension as release
from scripts.bookpilot_autostart_macos import configuration


class ExtensionReleaseTests(unittest.TestCase):
    def test_reproducible_runtime_only_package(self):
        with tempfile.TemporaryDirectory() as directory:
            artifact = release.build(Path(directory))
            first = artifact.read_bytes()
            artifact = release.build(Path(directory))
            self.assertEqual(first, artifact.read_bytes())
            with zipfile.ZipFile(artifact) as archive:
                self.assertEqual(set(archive.namelist()), set(release.FILES))
                manifest = json.loads(archive.read('manifest.json'))
                self.assertEqual(manifest['browser_specific_settings']['gecko']['id'], 'library-actions@bookpilot.local')
                self.assertTrue(manifest['browser_specific_settings']['gecko']['data_collection_permissions']['required'])
                self.assertNotIn('tabs', manifest['permissions'])
                self.assertIn('privacy.html', archive.namelist())
            self.assertTrue(artifact.with_suffix('.zip.sha256').read_text().startswith(hashlib.sha256(first).hexdigest()))

    def test_unexpected_stage_file_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            artifact = release.build(Path(directory))
            version = json.loads((release.SOURCE / 'manifest.json').read_text())['version']
            (Path(directory) / f'bookpilot-library-actions-{version}' / 'private.db').write_text('must not ship')
            with self.assertRaisesRegex(ValueError, 'Unexpected files'):
                release.build(Path(directory))

    def test_macos_startup_uses_this_checkout_and_existing_data(self):
        root = Path('/tmp/A BookPilot Checkout')
        config = configuration(root)
        self.assertEqual(config['ProgramArguments'], [str(root / '.venv/bin/python'), str(root / 'scripts/run_bookpilot.py')])
        self.assertEqual(config['WorkingDirectory'], str(root))
        self.assertTrue(config['RunAtLoad'])
        self.assertTrue(config['KeepAlive'])
        self.assertNotIn('HOME', config['EnvironmentVariables'])
        self.assertEqual(config['StandardErrorPath'], str(root / 'data/logs/server.stderr.log'))


if __name__ == '__main__':
    unittest.main()
