#!/usr/bin/env python3
"""Stage receipted native Cargo outputs and root their immutable Nix catalog."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Generator
    from typing import BinaryIO

ROLES = frozenset(('sqlite', 'tiff', 'proj'))
OWNER_PACKAGES = {
    'sqlite': ('libsqlite3-sys', 'libsqlite3-sys'),
    'tiff': ('gometry-libtiff-sys', 'libtiff-sys'),
    'proj': ('proj-sys', 'proj-sys'),
}
WITNESS = 'GOMETRY_NATIVE_PRODUCER_RECEIPT'
RECEIPT = 'gometry-native-identity'
DIGEST = re.compile(r'[0-9a-f]{64}')
PACKAGE_VERSION = re.compile(r'[0-9]+\.[0-9]+\.[0-9]+(?:[-+].*)?')
STORE = re.compile(r'/nix/store/[0-9abcdfghijklmnpqrsvwxyz]{32}-[\w.+?-]+', re.ASCII)
ARCHIVES = {'sqlite': 'libsqlite3.a', 'tiff': 'libtiff.a', 'proj': 'libproj.a'}
ARCHIVE_MAGIC = b'!<arch>\n'
# Independent completeness checks, including when qualifying an unpinned receipt.
# Keep these public install contracts aligned with the respective Cargo owners.
HEADERS = {
    'sqlite': ('sqlite3.h', 'sqlite3ext.h'),
    'tiff': ('tiffio.h', 'tiff.h', 'tiffconf.h', 'tiffvers.h'),
    'proj': (
        'geodesic.h',
        'proj.h',
        'proj_experimental.h',
        'proj_constants.h',
        'proj_symbol_rename.h',
        'projapps_lib.h',
        'proj/util.hpp',
        'proj/metadata.hpp',
        'proj/common.hpp',
        'proj/coordinates.hpp',
        'proj/crs.hpp',
        'proj/datum.hpp',
        'proj/coordinatesystem.hpp',
        'proj/coordinateoperation.hpp',
        'proj/io.hpp',
        'proj/nn.hpp',
    ),
}
NOTICES = {
    'sqlite': ('LICENSE.libsqlite3-sys', 'LICENSE'),
    'tiff': ('LICENSE.libtiff', 'LICENSE.md'),
    'proj': ('COPYING', 'COPYING'),
}


class CatalogError(Exception):
    """An input cannot produce the requested catalog."""


def fields(value: object, required: set[str], optional: tuple[str, ...] = ()) -> dict:
    """Read a plan record, rejecting missing or unrecognized fields."""
    if not isinstance(value, dict) or not required <= value.keys() <= required.union(
        optional
    ):
        raise CatalogError(
            f'expected fields {sorted(required)} (optional: {", ".join(optional)})'
        )
    return value


def json_object(pairs: list[tuple[str, object]]) -> dict:
    """Reject duplicate object fields rather than silently changing the selection."""
    result = dict(pairs)
    if len(result) != len(pairs):
        raise CatalogError('duplicate catalog plan or record field')
    return result


def absolute(value: object) -> Path:
    """Admit only normalized absolute paths, without resolving producer links."""
    if not isinstance(value, str) or '\x00' in value:
        raise CatalogError(f'invalid absolute path: {value!r}')
    path = Path(value)
    if (
        not path.is_absolute()
        or path.anchor != '/'
        or '..' in path.parts
        or path == Path('/')
    ):
        raise CatalogError(f'invalid absolute path: {value!r}')
    return path


@contextmanager
def read_regular(path: Path) -> Generator[BinaryIO, None, None]:
    """Open one regular file with no symlinks in the selected source path."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    directory = os.open(path.anchor, flags)
    try:
        for part in path.parts[1:-1]:
            child = os.open(part, flags, dir_fd=directory)
            os.close(directory)
            directory = child
        fd = os.open(
            path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
        )
        with os.fdopen(fd, 'rb') as stream:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise CatalogError(f'not a regular file: {path}')
            yield stream
    finally:
        os.close(directory)


def read_bytes(path: Path) -> bytes:
    with read_regular(path) as stream:
        return stream.read()


def read_receipt(out: Path, pin: object) -> tuple[str, dict[str, str], str]:
    """Read the owner's ordered wire record and optionally match its trusted digest."""
    raw = read_bytes(out / RECEIPT)
    checksum = hashlib.sha256(raw).hexdigest()
    if pin is not None and pin != checksum:
        raise CatalogError(f'receipt digest mismatch: {out / RECEIPT}')
    header, _, body = raw.partition(b'\n')
    identity, _, rows = body.decode('ascii').partition('\n')
    if (
        header != b'gometry-native-receipt-v1'
        or not DIGEST.fullmatch(identity)
        or not rows.endswith('\n')
    ):
        raise CatalogError(f'invalid native receipt: {out / RECEIPT}')
    entries = {}
    for line in rows[:-1].split('\n'):
        name, _, digest = line.partition('\t')
        if name in entries or not DIGEST.fullmatch(digest):
            raise CatalogError(
                f'invalid or duplicate receipt entry {name!r}: {out / RECEIPT}'
            )
        entries[name] = digest
    return identity, entries, checksum


def install_paths(install: Path, role: str) -> tuple[Path, Path]:
    """Find the only installed archive and its coinstalled include directory."""
    manifest = install / 'build/install_manifest.txt'
    paths = [
        absolute(line) for line in read_bytes(manifest).decode('utf-8').splitlines()
    ]
    if len(set(paths)) != len(paths) or not all(
        path.is_relative_to(install) for path in paths
    ):
        raise CatalogError(f'duplicate or out-of-prefix path: {manifest}')
    name = ARCHIVES[role]
    archives = [path for path in paths if path.name == name]
    include = install / 'include'
    if role == 'tiff':
        headers = [path for path in paths if path.name == HEADERS[role][0]]
        if len(headers) != 1:
            raise CatalogError(
                f'TIFF include directory is missing or ambiguous: {manifest}'
            )
        include = headers[0].parent
    paths = set(paths)
    if len(archives) != 1 or not all(
        include / header in paths for header in HEADERS[role]
    ):
        raise CatalogError(
            f'installed archive or required header is missing or ambiguous: {manifest}'
        )
    return archives[0], include


def copy_receipted(source: Path, target: Path, digest: str) -> None:
    """Hash exactly the bytes transferred to the isolated staging directory."""
    target.parent.mkdir(parents=True, exist_ok=True)
    checksum = hashlib.sha256()
    with read_regular(source) as stream, target.open('xb') as writer:
        chunk = stream.read(1024 * 1024)
        # A nonempty regular ar archive starts with magic and a 60-byte member header.
        if not chunk or (
            target.suffix == '.a'
            and (not chunk.startswith(ARCHIVE_MAGIC) or chunk[66:68] != b'`\n')
        ):
            raise CatalogError(f'empty output or invalid static archive: {source}')
        while chunk:
            checksum.update(chunk)
            writer.write(chunk)
            chunk = stream.read(1024 * 1024)
    if checksum.hexdigest() != digest:
        raise CatalogError(f'output digest mismatch: {source}')


def cargo_records(path: Path) -> list[dict]:
    """Read a managed caller's Cargo messages, skipping frontend status text."""
    with read_regular(path) as stream:
        records = [
            json.loads(line, object_pairs_hook=json_object)
            for line in stream
            if line.startswith(b'{')
        ]
    if any(not isinstance(row, dict) for row in records):
        raise CatalogError('malformed Cargo action record')
    finished = [row for row in records if row.get('reason') == 'build-finished']
    if (
        len(finished) != 1
        or finished[0] is not records[-1]
        or finished[0].get('success') is not True
    ):
        raise CatalogError(
            'expected one successful terminal Cargo build-finished record'
        )
    return records


def capture_action(output: Path, command: list[str]) -> None:
    """Retain a producer action only after the real caller and its export exit successfully."""
    if os.path.lexists(output) or not command:
        raise CatalogError(
            'capture requires a new result file and a managed Cargo command'
        )
    with tempfile.TemporaryDirectory(
        prefix='.native-capture-', dir=output.parent
    ) as scratch:
        log = Path(scratch) / 'cargo.jsonl'
        with log.open('wb') as stream:
            subprocess.run(command, stdout=stream, check=True)
        cargo_records(log)
        os.link(log, output)


def producer_row(records: list[dict], role: str, out: Path, checksum: str) -> dict:
    """Require the selected owner to witness the returned receipt in this action."""
    package, directory = OWNER_PACKAGES[role]

    def matches(row: dict) -> bool:
        path, _, fragment = row.get('package_id', '').partition('#')
        if not path.startswith('path+file://') or not path.endswith('/' + directory):
            return False
        named, separator, version = fragment.partition('@')
        if separator:
            return named == package and PACKAGE_VERSION.fullmatch(version) is not None
        # Cargo omits the name only when it is the package directory basename.
        return package == directory and PACKAGE_VERSION.fullmatch(fragment) is not None

    selected = [
        row
        for row in records
        if row.get('reason') == 'build-script-executed' and matches(row)
    ]
    if len(selected) != 1 or selected[0].get('out_dir') != str(out):
        raise CatalogError(f'missing, ambiguous, or wrong Cargo producer owner: {role}')
    row = selected[0]
    if [pair for pair in row.get('env', []) if pair and pair[0] == WITNESS] != [
        [WITNESS, checksum]
    ]:
        raise CatalogError(f'Cargo action has no matching producer disposition: {role}')
    return row


def stage_component(
    stage: Path, role: str, spec: object, upstream: dict, action: list[dict]
) -> dict:
    """Stage only the complete receipt-matched install for an explicit owner."""
    optional = (
        ('receipt_sha256',) if role == 'sqlite' else ('receipt_sha256', 'install')
    )
    spec = fields(spec, {'out', 'source'}, optional)
    out = absolute(spec['out'])
    pin = spec.get('receipt_sha256')
    identity, entries, checksum = read_receipt(out, pin)
    row = producer_row(action, role, out, checksum)
    install = (
        absolute(spec['install'])
        if 'install' in spec
        else out / 'gometry-native-source'
    )
    source = absolute(spec['source'])
    if role == 'sqlite':
        archive, include = out / 'libsqlite3.a', source / 'sqlite3'
    else:
        archive, include = install_paths(install, role)
    notice, filename = NOTICES[role]
    files = {f'lib/{ARCHIVES[role]}': archive, notice: source / filename}
    files.update((f'include/{header}', include / header) for header in HEADERS[role])
    if entries.keys() != files.keys():
        raise CatalogError(
            f'{role} receipt does not name exactly the required outputs: {out / RECEIPT}'
        )

    if role == 'proj':
        verify_proj_inputs(install, upstream)
    links = row.get('linked_paths', [])
    for name, source in files.items():
        if name.endswith('.a') and f'native={source.parent}' not in links:
            raise CatalogError(
                f'Cargo producer did not link the staged archive root: {source.parent}'
            )
        copy_receipted(source, stage / name, entries[name])
    (stage / 'identity').write_text(identity + '\n', encoding='ascii')
    return {'identity': identity, 'receipt_sha256': checksum, 'pinned': pin is not None}


def verify_proj_inputs(install: Path, upstream: dict) -> None:
    """Tie PROJ's actual configured dependencies to the selected bootstrap roots."""
    cache = install / 'build/CMakeCache.txt'
    expected = {}
    for role, prefix in (('sqlite', 'SQLite3'), ('tiff', 'TIFF')):
        if role not in upstream:
            raise CatalogError(
                'PROJ requires SQLite and TIFF from an immutable bootstrap catalog'
            )
        root = upstream[role]['root']
        expected[f'{prefix}_INCLUDE_DIR'] = f'{root}/include'
        expected[f'{prefix}_LIBRARY'] = f'{root}/lib/{ARCHIVES[role]}'
    actual = {}
    for line in read_bytes(cache).decode('utf-8').splitlines():
        label, _, value = line.partition('=')
        key, _, _ = label.partition(':')
        if key in expected:
            if key in actual or value != expected[key]:
                raise CatalogError(
                    f'PROJ {key} does not match the immutable bootstrap root: {cache}'
                )
            actual[key] = value
    if actual != expected:
        raise CatalogError(f'PROJ cache is missing bootstrap dependencies: {cache}')


def nix(*args: str | Path) -> str:
    """Run the local Nix CLI, leaving diagnostics on stderr."""
    return subprocess.check_output(args, text=True, encoding='utf-8').strip()


def closure(path: Path, relation: str) -> set[str]:
    return set(nix('nix-store', '-q', relation, path).splitlines())


def catalog_record(path: Path, matrix: dict[str, str]) -> dict:
    """Read verified component references from a project-produced store catalog."""
    root = path.resolve(strict=True)
    if not STORE.fullmatch(str(root)):
        raise CatalogError(f'catalog is not a canonical Nix store root: {root}')
    record = fields(
        json.loads(read_bytes(root / 'catalog.json'), object_pairs_hook=json_object),
        {'matrix', 'complete', 'components'},
    )
    if record['matrix'] != matrix:
        raise CatalogError(
            f'catalog was produced for a different native matrix: {root}'
        )
    references = closure(root, '--references')
    components = record['components']
    if (
        not isinstance(components, dict)
        or not components
        or not components.keys() <= ROLES
    ):
        raise CatalogError(f'invalid component set: {root}')
    for role, meta in components.items():
        meta = fields(meta, {'root', 'identity', 'receipt_sha256', 'pinned'})
        target = meta['root']
        if (
            not isinstance(target, str)
            or not STORE.fullmatch(target)
            or not target.endswith(f'-gometry-native-{matrix["compiler"]}-{role}')
            or not isinstance(meta['identity'], str)
            or not DIGEST.fullmatch(meta['identity'])
            or not isinstance(meta['receipt_sha256'], str)
            or not DIGEST.fullmatch(meta['receipt_sha256'])
            or not isinstance(meta['pinned'], bool)
            or target not in references
            or not (root / role).is_symlink()
            or str((root / role).resolve(strict=True)) != target
            or read_bytes(Path(target) / 'identity')
            != (meta['identity'] + '\n').encode('ascii')
        ):
            raise CatalogError(f'invalid registered {role} component reference: {root}')
    return components


def assemble(plan: Path, output: Path, *, complete: bool) -> Path:
    """Build one private aggregate. A successful result retains the entire closure."""
    if os.path.lexists(output):
        raise CatalogError(f'output already exists: {output}')
    data = fields(
        json.loads(read_bytes(plan), object_pairs_hook=json_object),
        {'compiler', 'configuration', 'components'},
        ('bootstrap', 'bootstrap_receipts', 'cargo_action'),
    )
    matrix = {field: data[field] for field in ('compiler', 'configuration')}
    if (
        matrix['compiler'] not in ('gcc', 'clang')
        or not isinstance(matrix['configuration'], str)
        or not matrix['configuration']
    ):
        raise CatalogError('specify gcc or clang and an explicit native configuration')
    specs = data['components']
    if not isinstance(specs, dict) or not specs.keys() <= ROLES:
        raise CatalogError('select only SQLite, TIFF or PROJ owners')
    upstream = (
        catalog_record(absolute(data['bootstrap']), matrix)
        if 'bootstrap' in data
        else {}
    )
    pins = data.get('bootstrap_receipts', {})
    if not isinstance(pins, dict) or not pins.keys() <= upstream.keys():
        raise CatalogError(
            'bootstrap receipt digests must name selected bootstrap components'
        )
    for role, pin in pins.items():
        if upstream[role]['receipt_sha256'] != pin:
            raise CatalogError(f'bootstrap receipt digest mismatch: {role}')
        upstream[role]['pinned'] = True
    if 'proj' in upstream or specs.keys() & upstream.keys():
        raise CatalogError(
            'reuse a bootstrap without PROJ; do not replace its components'
        )
    selected = specs.keys() | upstream.keys()
    if not selected or (complete and selected != ROLES):
        raise CatalogError(
            'a complete catalog needs SQLite, TIFF and PROJ; a candidate needs at least one owner'
        )

    if specs and 'cargo_action' not in data:
        raise CatalogError(
            'new components require the successful managed caller capture'
        )
    action = cargo_records(absolute(data['cargo_action'])) if specs else []

    with tempfile.TemporaryDirectory(prefix='gometry-native-catalog-') as temp:
        scratch = Path(temp)
        components = dict(upstream)
        for role, spec in sorted(specs.items()):
            name = f'gometry-native-{matrix["compiler"]}-{role}'
            stage = scratch / name
            stage.mkdir()
            components[role] = stage_component(stage, role, spec, upstream, action) | {
                'stage': str(stage)
            }
        if complete and any(not meta['pinned'] for meta in components.values()):
            raise CatalogError(
                'a complete catalog requires a trusted receipt digest for each producer'
            )
        request = scratch / 'request.json'
        request.write_text(
            json.dumps({
                'matrix': matrix,
                'complete': complete,
                'components': components,
            }),
            encoding='utf-8',
        )

        output.mkdir(mode=0o700)
        try:
            result = output / 'catalog'
            root = Path(
                nix(
                    'nix-build',
                    Path(__file__).with_name('native_catalog.nix'),
                    '--argstr',
                    'request',
                    request,
                    '--out-link',
                    result,
                    '--option',
                    'builders',
                    '',
                    '--option',
                    'substitute',
                    'false',
                )
            )
            installed = catalog_record(result, matrix)
            if installed.keys() != components.keys() or not {
                meta['root'] for meta in installed.values()
            } <= closure(root, '--requisites'):
                raise CatalogError(
                    f'Nix output is missing a component requisite: {root}'
                )
        except BaseException:
            shutil.rmtree(output)
            raise
    return root


def main() -> int:
    """Read the maintainer's plan and print the immutable catalog path."""
    if sys.argv[1:2] == ['capture']:
        if len(sys.argv) < 5 or sys.argv[3] != '--':
            print(
                'usage: native_catalog.py capture NEW_ACTION.jsonl -- MANAGED_CARGO_COMMAND',
                file=sys.stderr,
            )
            return 2
        try:
            capture_action(Path(sys.argv[2]).absolute(), sys.argv[4:])
        except (
            CatalogError,
            OSError,
            ValueError,
            subprocess.CalledProcessError,
        ) as error:
            print(f'native catalog: {error}', file=sys.stderr)
            return 1
        return 0
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        'plan',
        type=Path,
        help='Read the explicit compiler and owner selection from this JSON file',
    )
    parser.add_argument(
        'output',
        type=Path,
        help='Create this new directory with a local Nix catalog out-link',
    )
    parser.add_argument(
        '--complete',
        action='store_true',
        help='Require all three producers and a trusted receipt digest for each',
    )
    args = parser.parse_args()
    try:
        print(
            assemble(
                Path(os.path.abspath(args.plan)),
                Path(os.path.abspath(args.output)),
                complete=args.complete,
            ),
            flush=True,
        )
    except (CatalogError, OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f'native catalog: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
