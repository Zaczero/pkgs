"""Verify native CI candidate identity and hand off only the tested archive and metadata."""

import argparse
import json
import os
import shutil
from pathlib import Path

import stage_dist as stage
from release_cargo import sha256
from release_name import DESKTOP_ARCHIVES, VERSION
from setup_source import DESKTOP


def verify(prefix, archive, triple):
    abi, target, _, _ = DESKTOP[triple]
    if archive.name != DESKTOP_ARCHIVES[target]:
        raise ValueError(f'wrong archive for {target}: {archive.name}')
    # Rust env! and Darwin debug maps can retain our anonymous /private/tmp
    # prefix. Neither runner home nor the checkout belongs in any payload file.
    roots = ('/Users/', '/var/folders/', '/Volumes/', '/home/', ':\\Users\\')
    patterns = [
        root.encode(enc).lower() for root in roots for enc in ('utf-8', 'utf-16le')
    ]
    nonempty = set()
    for path in prefix.rglob('*'):
        if path.is_file():
            data = path.read_bytes().lower()
            if data:
                nonempty.add(path.relative_to(prefix).as_posix())
            if any(pattern in data for pattern in patterns):
                raise ValueError(f'embedded local path in {path.relative_to(prefix)}')
    builds = stage.verify_module_notices(prefix / stage.PROVIDER_INVENTORY, nonempty)
    if {b['abi'] for b in builds} != {abi, 'Wasm64'} or {
        b['provider'] for b in builds if b['abi'] == abi
    } != {b['provider'] for b in builds if b['abi'] == 'Wasm64'}:
        raise ValueError('expected matching native and wasm64 providers')
    notices = prefix / 'lib/jai/licenses'
    rustc = json.loads((notices / 'inventory.json').read_bytes())['rustc']
    if rustc['host'] != triple:
        raise ValueError(f'unexpected Rust host: {rustc}')
    layout = stage.development_layout()
    products = {layout.compiler, 'lib/jai/' + layout.archives[0]}
    files, _ = stage.tree_inputs(notices, 'lib/jai/licenses')
    files.extend(stage.capture(prefix / name, name) for name in products)
    stage.verify_notices(
        {str(f.destination): f for f in files}, desktop_products=products
    )
    return {field: rustc[field] for field in ('host', 'version', 'commit_hash')}


def export(prefix, archive, triple, destination, metal):
    if triple.endswith('-apple-darwin') != (metal is not None):
        raise ValueError('supply the Metal probe result only on macOS')
    rustc = verify(prefix, archive, triple)
    target = destination / archive.name
    shutil.move(archive, target)
    record = {
        'archive': target.name,
        'version': VERSION,
        'target': triple,
        'rustc': rustc,
        'bytes': target.stat().st_size,
        'sha256': sha256(target),
        'commit': os.environ['SOURCE_SHA'],
        'workflow_commit': os.environ['GITHUB_SHA'],
        'run_id': os.environ['GITHUB_RUN_ID'],
        'attempt': os.environ['GITHUB_RUN_ATTEMPT'],
    }
    if metal is not None:
        record['metal'] = 'passed' if metal == 0 else 'unavailable'
    text = json.dumps(record, indent=2)
    print(text)
    target.with_name('metadata.json').write_text(text + '\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('prefix', type=Path)
    parser.add_argument('archive', type=Path)
    parser.add_argument('triple', choices=DESKTOP)
    parser.add_argument('destination', type=Path)
    parser.add_argument('--metal', type=int, choices=(0, 77))
    export(**vars(parser.parse_args()))
