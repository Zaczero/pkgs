"""Hand off the exact tested Jammy candidate, without private build reports."""

import json
import os
import platform
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from release_cargo import sha256
from release_name import ARCHIVES, RELEASE, VERSION


def export(work, destination):
    archive = work / ARCHIVES['linux-' + os.environ['ARCH']]
    compiler = json.loads((work / 'cargo-inputs.json').read_bytes())['products'][
        'compiler'
    ]
    triple = platform.machine() + '-unknown-linux-gnu'
    if compiler['target'] != triple or compiler['rustc']['host'] != triple:
        raise ValueError(f'expected native compiler and Rust host: {triple}')
    digest, name = (work / 'SHA256SUMS').read_text().splitlines()[0].split()
    if name != archive.name:
        raise ValueError(f'wrong archive for {triple}: {name}')
    prefix = work / 'qualification/unpack' / RELEASE
    if not (prefix / 'bin/jai').is_file():
        raise ValueError('missing qualified installation')
    # Anonymous temporary build names are OK, not the runner's home or checkout.
    roots = (
        os.fsencode(Path.home()) + b'/',
        os.fsencode(os.environ['GITHUB_WORKSPACE']) + b'/',
    )
    for path in prefix.rglob('*'):
        if path.is_file():
            data = path.read_bytes()
            if any(root in data for root in roots):
                raise ValueError(f'embedded local path in {path.relative_to(prefix)}')
    record = {
        'archive': name,
        'version': VERSION,
        'target': triple,
        'rustc': {
            field: compiler['rustc'][field]
            for field in ('host', 'version', 'commit_hash')
        },
        'bytes': archive.stat().st_size,
        'sha256': digest,
        'commit': os.environ['SOURCE_SHA'],
        'workflow_commit': os.environ['GITHUB_SHA'],
        'run_id': os.environ['GITHUB_RUN_ID'],
        'attempt': os.environ['GITHUB_RUN_ATTEMPT'],
        'llvm_archive_sha256': (work / 'llvm-inputs.sha256').read_text().split()[0],
        'evidence_sha256': {
            key: sha256(work / key)
            for key in (
                'compiler.map',
                'cargo-inputs.json',
                'native-inputs.json',
                'llvm-inputs.sha256',
            )
        },
    }
    destination.mkdir()
    output = destination / name
    shutil.move(archive, output)
    if sha256(output) != digest:
        raise ValueError('archive changed after qualification')
    (destination / 'SHA256SUMS').write_text(f'{digest}  {name}\n')
    (destination / 'metadata.json').write_text(json.dumps(record, indent=2) + '\n')


if __name__ == '__main__':
    export(*map(Path, sys.argv[1:]))
