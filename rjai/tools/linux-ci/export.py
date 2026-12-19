"""Hand off the exact tested Jammy candidate, without private build reports."""

import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from release_cargo import sha256
from release_name import ARCHIVES, RELEASE, VERSION
from stage_dist import (
    BINDING_PARSER_INSTALLED_LIBRARY,
    BINDING_PARSER_LIBRARY,
    llvm_digests,
)


def stock_llvm_match(member, installed, llvm):
    """Reproduce the exact release transformation on an authenticated input."""
    sources = {
        Path('bin/lld-linux'): 'bin/lld',
        Path('bin/llvm-ar'): 'bin/llvm-ar',
        BINDING_PARSER_INSTALLED_LIBRARY: BINDING_PARSER_LIBRARY,
    }
    if member not in sources:
        return False
    tools, parser = llvm_digests(llvm)
    expected = (
        parser if member == BINDING_PARSER_INSTALLED_LIBRARY else tools[member.name]
    )
    original = llvm / sources[member]
    if sha256(original) != expected:
        return False
    with tempfile.TemporaryDirectory(dir=llvm.parent) as temp:
        stripped = Path(temp) / 'stripped'
        subprocess.run(
            [llvm / 'bin/llvm-objcopy', '--strip-all', original, stripped],
            check=True,
            timeout=60,
            stdin=subprocess.DEVNULL,
            env={'LC_ALL': 'C'},
        )
        return sha256(installed) == sha256(stripped)


def check_local_paths(prefix, llvm, home, workspace):
    """Reject runner paths; LLVM's own runner may have the same home name."""
    home = os.fsencode(home) + b'/'
    workspace = os.fsencode(workspace) + b'/'
    for path in prefix.rglob('*'):
        if not path.is_file():
            continue
        data = path.read_bytes()
        member = path.relative_to(prefix)
        # A match for our checkout is always a failure. For a home match,
        # confirm that the exact shipped bytes were derived from stock LLVM
        # before attributing the match to LLVM's upstream release machines.
        if workspace in data or (
            home in data and not stock_llvm_match(member, path, llvm)
        ):
            raise ValueError(f'embedded local path in {member}')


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
    check_local_paths(
        prefix, work / 'llvm', Path.home(), os.environ['GITHUB_WORKSPACE']
    )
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
