"""Archive stem and installation directory of the RJAI release."""

import argparse
from pathlib import Path

VERSION = (Path(__file__).resolve().parents[1] / 'VERSION').read_text().strip()
RELEASE = f'rjai-{VERSION}'
ARCHIVE = f'{RELEASE}.tar.xz'
DESKTOP_ARCHIVES = {
    'windows-arm64': f'{RELEASE}-windows-arm64.zip',
    'windows-x64': f'{RELEASE}-windows-x64.zip',
    'macos-x64': f'{RELEASE}-macos-x64.tar.xz',
    'macos-arm64': f'{RELEASE}-macos-arm64.tar.xz',
}

ARCHIVES = {
    'linux-x64': ARCHIVE,
    'linux-arm64': f'{RELEASE}-linux-arm64.tar.xz',
    **DESKTOP_ARCHIVES,
}

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--archive', action='store_true', help='print the archive filename'
    )
    parser.add_argument('--host', choices=ARCHIVES, default='linux-x64')
    args = parser.parse_args()
    print(ARCHIVES[args.host] if args.archive else RELEASE)
