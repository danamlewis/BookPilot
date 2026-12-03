#!/usr/bin/env python3
"""Build an allowlisted, reproducible Mozilla upload ZIP with no personal data."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import zipfile

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / 'browser-extension'
FILES = ('manifest.json', 'background.js', 'content.js', 'overdrive.js', 'popup.html',
         'popup.js', 'privacy.html', 'icons/bookpilot.svg', 'LICENSE')


def build(output_dir, lint=False):
    manifest = json.loads((SOURCE / 'manifest.json').read_text())
    version = manifest['version']
    if not re.fullmatch(r'\d+\.\d+\.\d+', version):
        raise ValueError('Use a three-part numeric extension version.')
    if manifest['browser_specific_settings']['gecko']['id'] != 'library-actions@bookpilot.local':
        raise ValueError('Keep the existing extension ID so upgrades preserve permissions.')
    if not manifest['browser_specific_settings']['gecko'].get('data_collection_permissions'):
        raise ValueError('Mozilla data disclosure is required.')
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    stage = output_dir / f'bookpilot-library-actions-{version}'
    stage.mkdir(exist_ok=True)
    # Reject an unexpectedly populated staging directory instead of packaging it.
    extra = {str(p.relative_to(stage)) for p in stage.rglob('*') if p.is_file()} - set(FILES)
    if extra:
        raise ValueError(f'Unexpected files in staging directory: {sorted(extra)}')
    for name in FILES:
        target = stage / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(SOURCE / name, target)
    if lint:
        validator = SOURCE / 'node_modules' / 'web-ext' / 'bin' / 'web-ext.js'
        if not validator.is_file():
            raise RuntimeError('Run npm ci --prefix browser-extension before --lint.')
        result = subprocess.run(
            ['node', str(validator), 'lint', '--source-dir', str(stage), '--output', 'json'],
            capture_output=True, text=True, check=True,
            env={**os.environ, 'NO_UPDATE_NOTIFIER': '1'})
        report = json.loads(result.stdout)
        # Mozilla's linter checks Android even for a desktop-only AMO release.
        unexpected = [warning for warning in report['warnings'] if not (
            warning['code'] == 'KEY_FIREFOX_ANDROID_UNSUPPORTED_BY_MIN_VERSION'
            and warning['file'] == 'manifest.json'
            and 'data_collection_permissions' in warning['description']
            and 'gecko_android' not in manifest['browser_specific_settings'])]
        if report['errors'] or unexpected:
            raise ValueError(f"Extension validation failed: {report['errors'] + unexpected}")
        print('Extension validation:', report['summary'])
    artifact = output_dir / f'bookpilot-library-actions-{version}-unsigned.zip'
    with zipfile.ZipFile(artifact, 'w') as archive:
        for name in FILES:
            info = zipfile.ZipInfo(name, date_time=(2025, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o100644 << 16
            archive.writestr(info, (stage / name).read_bytes())
    digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
    artifact.with_suffix('.zip.sha256').write_text(f'{digest}  {artifact.name}\n')
    print(f'Mozilla upload package: {artifact}')
    print(f'SHA-256: {digest}')
    print('This ZIP is unsigned. Upload it for Mozilla signing; install the returned signed .xpi.')
    return artifact


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, default=ROOT / 'outputs' / 'releases')
    parser.add_argument('--lint', action='store_true', help='Validate exact packaged files with Mozilla web-ext')
    args = parser.parse_args()
    build(args.output_dir, args.lint)
