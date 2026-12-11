"""Bind rendered distribution metadata to the producing checkout and ref."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
from pathlib import Path

RECEIPT = 'metadata-receipt.json'


def _identity(package: Path) -> dict[str, str]:
    return {
        'commit': subprocess.check_output(
            ['git', 'rev-parse', '--verify', 'HEAD'], cwd=package, text=True
        ).strip(),
        'ref': os.environ['GITHUB_REF_NAME'],
        'package': package.name,
    }


def _files(directory: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes()
        for path in [directory / 'README.md', *sorted(directory.glob('LICENSE*.md'))]
    }


def _digests(files: dict[str, bytes]) -> dict[str, str]:
    return {
        name: hashlib.sha256(payload).hexdigest() for name, payload in files.items()
    }


def write_receipt(package: Path) -> None:
    receipt = {**_identity(package), 'sha256': _digests(_files(package))}
    (package / RECEIPT).write_text(
        json.dumps(receipt, indent=2) + '\n', encoding='utf-8'
    )


def read_verified_metadata(package: Path, directory: Path) -> dict[str, bytes]:
    receipt = json.loads((directory / RECEIPT).read_text(encoding='utf-8'))
    identity = _identity(package)
    if any(receipt.get(key) != value for key, value in identity.items()):
        raise ValueError(
            f'{package}: distribution metadata does not match producer {identity}'
        )
    files = _files(directory)
    if receipt.get('sha256') != _digests(files):
        raise ValueError(
            f'{package}: distribution metadata hashes do not match receipt'
        )
    return files


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('package', type=Path)
    parser.add_argument('--apply', type=Path, metavar='METADATA_DIR')
    args = parser.parse_args()
    if args.apply is None:
        write_receipt(args.package)
    else:
        for name, payload in read_verified_metadata(args.package, args.apply).items():
            (args.package / name).write_bytes(payload)


if __name__ == '__main__':
    main()
