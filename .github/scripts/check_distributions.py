#!/usr/bin/env python3
"""Check built package contents and the defaults delivered to source installers."""

from __future__ import annotations

import argparse
import os
import sys
import tarfile
import tomllib
import zipfile
from email import message_from_bytes
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'tools'))

from ci_lib import package_source_roots
from wheels import native_inputs

ROOT = Path(__file__).resolve().parents[2]


def check_licenses(metadata: bytes, prefix: str, files: set[str]) -> list[str]:
    licenses = message_from_bytes(metadata).get_all('License-File', [])
    if not licenses:
        raise ValueError('metadata declares no license files')
    for name in licenses:
        path = PurePosixPath(name)
        if not name or path.is_absolute() or '..' in path.parts:
            raise ValueError(f'invalid License-File path: {name!r}')
        if f'{prefix}/{name}' not in files:
            raise ValueError(f'missing declared license file: {name}')
    return licenses


def check_no_bytecode(files: set[str]) -> None:
    bad = sorted(
        name
        for name in files
        if '__pycache__' in PurePosixPath(name).parts or name.endswith(('.pyc', '.pyo'))
    )
    if bad:
        sample = ', '.join(bad[:5])
        raise ValueError(f'distribution contains Python bytecode: {sample}')


def _resolve_package_dir(metadata: bytes, explicit_package: Path | None) -> Path | None:
    if explicit_package is not None:
        return explicit_package.resolve()
    env_package = os.environ.get('PACKAGE')
    if env_package:
        candidate = ROOT / env_package
        if (candidate / 'pyproject.toml').is_file():
            return candidate
    name = message_from_bytes(metadata).get('Name')
    if name:
        for variant in (name, name.replace('_', '-')):
            candidate = ROOT / variant
            if (candidate / 'pyproject.toml').is_file():
                return candidate
    return None


def _expected_source_typing_files(package_dir: Path) -> tuple[set[str], set[str]]:
    py_typed: set[str] = set()
    stubs: set[str] = set()
    for root in package_source_roots(package_dir):
        base = root.parent
        for path in sorted(root.rglob('*')):
            if not path.is_file() or '__pycache__' in path.parts:
                continue
            rel = path.relative_to(base).as_posix()
            if path.name == 'py.typed':
                py_typed.add(rel)
            elif path.suffix == '.pyi':
                stubs.add(rel)
    return py_typed, stubs


def check_wheel_typing(
    metadata: bytes,
    files: set[str],
    *,
    package_dir: Path | None,
    require_py_typed: bool,
) -> None:
    resolved_dir = _resolve_package_dir(metadata, package_dir)
    if resolved_dir is not None:
        expected_markers, expected_stubs = _expected_source_typing_files(resolved_dir)
        missing_markers = sorted(expected_markers - files)
        if missing_markers:
            raise ValueError(
                f'wheel missing py.typed marker(s): {", ".join(missing_markers)}'
            )
        missing_stubs = sorted(expected_stubs - files)
        if missing_stubs:
            raise ValueError(
                f'wheel missing expected .pyi stub(s): {", ".join(missing_stubs)}'
            )
    if require_py_typed and not any(
        PurePosixPath(name).name == 'py.typed' for name in files
    ):
        raise ValueError('wheel missing py.typed marker')


_NATIVE_INPUTS = {
    'Cargo.toml',
    'Cargo.lock',
    '.cargo/config.toml',
    'rust-toolchain.toml',
}


def _source_files(archive: tarfile.TarFile) -> tuple[str, set[str], dict[str, bytes]]:
    """Check the tree pip will unpack and read build metadata in one gzip pass."""
    files: set[str] = set()
    roots: set[str] = set()
    inputs: dict[str, bytes] = {}
    for member in archive:
        path = PurePosixPath(member.name)
        if (
            not path.parts
            or path.is_absolute()
            or '..' in path.parts
            or '\\' in member.name
        ):
            raise ValueError(f'invalid source path: {member.name!r}')
        roots.add(path.parts[0])
        if member.isdir():
            continue
        if not member.isfile():
            raise ValueError(f'source archive requires regular files: {member.name!r}')
        if member.name in files:
            raise ValueError(f'duplicate source file: {member.name!r}')
        files.add(member.name)
        relative = member.name.partition('/')[2]
        if relative in ('PKG-INFO', 'pyproject.toml') or relative in _NATIVE_INPUTS:
            stream = archive.extractfile(member)
            assert stream is not None
            inputs[relative] = stream.read()
    if len(roots) != 1:
        raise ValueError('expected one top-level source directory')
    root = roots.pop()
    for required in ('PKG-INFO', 'pyproject.toml'):
        if f'{root}/{required}' not in files:
            raise ValueError(f'source archive missing top-level {required}')
    return root, files, inputs


def _check_native_source(inputs: dict[str, bytes], package: Path) -> None:
    if missing := _NATIVE_INPUTS - inputs.keys():
        raise ValueError(f'native source archive missing top-level {sorted(missing)}')
    # CI selects Rust explicitly. A stock install relies on the extracted root.
    if inputs['rust-toolchain.toml'] != (package / 'rust-toolchain.toml').read_bytes():
        raise ValueError('source archive Rust toolchain differs from package')
    if inputs['.cargo/config.toml'] != (ROOT / '.cargo/config.toml').read_bytes():
        raise ValueError('source archive Cargo configuration differs from workspace')

    # Plain pip builds use release, not the distribution or test overrides.
    crate = tomllib.loads((package / 'Cargo.toml').read_text(encoding='utf-8'))[
        'package'
    ]['name']
    manifest = tomllib.loads(inputs['Cargo.toml'].decode())
    config = tomllib.loads(inputs['.cargo/config.toml'].decode())
    for name, settings in (('Cargo.toml', manifest), ('.cargo/config.toml', config)):
        release = settings.get('profile', {}).get('release', {})
        override = release.get('package', {}).get(crate, {})
        if any(
            table.get('debug', False) not in (False, 0, 'none')
            for table in (release, override)
        ):
            raise ValueError(
                f'{name}: profile.release enables debug data for {crate} source installs; '
                'use the profiling profile instead'
            )

    # Even unused Git patches can force a network fetch during metadata lookup.
    lock = tomllib.loads(inputs['Cargo.lock'].decode())
    for patch in lock.get('patch', {}).get('unused', ()):
        if patch.get('source', '').startswith('git+'):
            raise ValueError(
                f'unused Git patch in standalone Cargo.lock: {patch["name"]}'
            )

    # Maturin reduced the workspace to this wheel's dependencies, including
    # indirect helpers. Compare paths without hashing the entire vendor tree.
    project = tomllib.loads(inputs['pyproject.toml'].decode())
    if 'pgo' not in project.get('tool', {}).get('ci', {}):
        return
    covered = native_inputs(ROOT, project)
    for member in manifest['workspace']['members']:
        if member == package.name:
            continue
        helper = ROOT / member
        sources = {
            helper / 'Cargo.toml',
            *helper.glob('*.rs'),
            *(helper / 'src').rglob('*.rs'),
        }
        if missing := sources - covered:
            paths = sorted(path.relative_to(ROOT).as_posix() for path in missing)
            raise ValueError(f'{package.name}: PGO native-inputs omit {paths}')


def check_distribution(
    path: Path,
    *,
    package_dir: Path | None = None,
    require_licenses: bool = True,
) -> None:
    if path.suffix == '.whl':
        with zipfile.ZipFile(path) as archive:
            files = {info.filename for info in archive.infolist() if not info.is_dir()}
            metadata_paths = [
                name
                for name in files
                if name.endswith('.dist-info/METADATA') and name.count('/') == 1
            ]
            if len(metadata_paths) != 1:
                raise ValueError('expected one wheel METADATA file')
            metadata = archive.read(metadata_paths[0])
            if require_licenses:
                licenses = check_licenses(
                    metadata,
                    f'{metadata_paths[0].rsplit("/", 1)[0]}/licenses',
                    files,
                )
                # Top-level copies install into a shared site-packages directory.
                for name in licenses:
                    if '/' not in name and name in files:
                        raise ValueError(f'declared license also in wheel root: {name}')
            check_no_bytecode(files)
            check_wheel_typing(
                metadata,
                files,
                package_dir=package_dir,
                require_py_typed=require_licenses,
            )
    else:
        with tarfile.open(path, 'r|gz') as archive:
            root, files, inputs = _source_files(archive)
        metadata = inputs['PKG-INFO']
        if require_licenses:
            check_licenses(metadata, root, files)
        package = _resolve_package_dir(metadata, package_dir)
        if package is not None and (package / 'Cargo.toml').is_file():
            _check_native_source(inputs, package)
        check_no_bytecode(files)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument(
        '--package',
        type=Path,
        default=None,
        help='Source package directory for expected .pyi / py.typed verification',
    )
    parser.add_argument(
        '--no-licenses',
        action='store_true',
        help='Skip license-file checks (for non-publishable internal tooling)',
    )
    args = parser.parse_args()
    paths = sorted(args.directory.glob('*.whl')) + sorted(
        args.directory.glob('*.tar.gz')
    )
    if not paths:
        parser.error(f'no distributions found under {args.directory}')
    failed = False
    for path in paths:
        try:
            check_distribution(
                path,
                package_dir=args.package,
                require_licenses=not args.no_licenses,
            )
        except (OSError, ValueError, tarfile.TarError, zipfile.BadZipFile) as error:
            print(f'{path.name}: {error}', file=sys.stderr, flush=True)
            failed = True
        else:
            print(f'{path.name}: distribution contents verified', flush=True)
    return int(failed)


if __name__ == '__main__':
    raise SystemExit(main())
