#!/usr/bin/env python3
"""Install/remove a per-user macOS LaunchAgent for the existing BookPilot database."""
import argparse
import os
from pathlib import Path
import plistlib
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
LABEL = 'org.bookpilot.server'


def configuration(root=ROOT):
    logs = root / 'data' / 'logs'
    return {'Label': LABEL, 'ProgramArguments': [str(root / '.venv/bin/python'), str(root / 'scripts/run_bookpilot.py')],
            'WorkingDirectory': str(root), 'RunAtLoad': True, 'KeepAlive': True,
            'ThrottleInterval': 10, 'EnvironmentVariables': {'PYTHONUNBUFFERED': '1'},
            'StandardOutPath': str(logs / 'server.stdout.log'), 'StandardErrorPath': str(logs / 'server.stderr.log')}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--render', type=Path, help='Write the reviewable plist without installing')
    mode.add_argument('--install', action='store_true')
    mode.add_argument('--uninstall', action='store_true')
    mode.add_argument('--status', action='store_true')
    args = parser.parse_args()
    config = configuration()
    if args.render:
        args.render.parent.mkdir(parents=True, exist_ok=True)
        args.render.write_bytes(plistlib.dumps(config))
        print(args.render)
        return
    if sys.platform != 'darwin':
        parser.error('This startup helper is for macOS. Use run_bookpilot.py on other platforms.')
    domain = f'gui/{os.getuid()}'
    target = f'{domain}/{LABEL}'
    path = Path.home() / 'Library' / 'LaunchAgents' / f'{LABEL}.plist'
    if args.status:
        return subprocess.run(['launchctl', 'print', target]).returncode
    if args.uninstall:
        subprocess.run(['launchctl', 'bootout', target], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        path.unlink(missing_ok=True)
        print('BookPilot automatic startup removed. Your database and logs were preserved.')
        return
    if not (ROOT / '.venv/bin/python').is_file():
        parser.error('Create .venv and install requirements.txt first.')
    probe = subprocess.run([str(ROOT / '.venv/bin/python'), '-c', 'import waitress, flask, sqlalchemy'], capture_output=True)
    if probe.returncode:
        parser.error('Install requirements.txt into .venv before configuring startup.')
    # Stop only this managed service during an update; never stop another application.
    subprocess.run(['launchctl', 'bootout', target], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    path.parent.mkdir(parents=True, exist_ok=True)
    (ROOT / 'data/logs').mkdir(parents=True, exist_ok=True)
    path.write_bytes(plistlib.dumps(config))
    path.chmod(0o600)
    subprocess.run(['launchctl', 'bootstrap', domain, str(path)], check=True)
    print(f'BookPilot will start at login and restart after an unexpected exit.\nLaunchAgent: {path}\nURL: http://127.0.0.1:5000/library-arrivals')


if __name__ == '__main__':
    sys.exit(main())
