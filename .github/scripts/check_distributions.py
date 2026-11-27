#!/usr/bin/env python3
"""Verify that built distributions ship required licenses, typing files, and no bytecode."""

from __future__ import annotations

import argparse
import os
import sys
import tarfile
import tomllib
import zipfile
from email import message_from_bytes
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[2]


def check_licenses(metadata: bytes, prefix: str, files: set[str]) -> None:
    licenses = message_from_bytes(metadata).get_all('License-File', [])
    if not licenses:
        raise ValueError('metadata declares no license files')
    for name in licenses:
        path = PurePosixPath(name)
        if not name or path.is_absolute() or '..' in path.parts:
            raise ValueError(f'invalid License-File path: {name!r}')
        if f'{prefix}/{name}' not in files:
            raise ValueError(f'missing declared license file: {name}')


def check_no_bytecode(files: set[str]) -> None:
    bad = sorted(
        name
        for name in files
        if '__pycache__' in PurePosixPath(name).parts or name.endswith(('.pyc', '.pyo'))
    )
    if bad:
        sample = ', '.join(bad[:5])
        raise ValueError(f'distribution contains Python bytecode: {sample}')


def _package_source_roots(package_dir: Path) -> list[Path]:
    pyproject_path = package_dir / 'pyproject.toml'
    if not pyproject_path.is_file():
        return []
    pyproject = tomllib.loads(pyproject_path.read_text(encoding='utf-8'))
    project = pyproject.get('project', {})
    maturin = pyproject.get('tool', {}).get('maturin', {})
    if 'module-name' in maturin:
        source_root = package_dir / maturin.get('python-source', '.')
        import_name = str(maturin['module-name']).split('.', maxsplit=1)[0]
        candidate = source_root / import_name
        return [candidate] if candidate.is_dir() else []

    hatch_packages = (
        pyproject
        .get('tool', {})
        .get('hatch', {})
        .get('build', {})
        .get('targets', {})
        .get('wheel', {})
        .get('packages')
    )
    if isinstance(hatch_packages, list) and hatch_packages:
        return [
            package_dir / item
            for item in hatch_packages
            if isinstance(item, str) and (package_dir / item).is_dir()
        ]

    name = str(project.get('name', package_dir.name)).replace('-', '_')
    candidate = package_dir / name
    return [candidate] if candidate.is_dir() else []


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
    for root in _package_source_roots(package_dir):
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
                check_licenses(
                    metadata,
                    f'{metadata_paths[0].rsplit("/", 1)[0]}/licenses',
                    files,
                )
            check_no_bytecode(files)
            check_wheel_typing(
                metadata,
                files,
                package_dir=package_dir,
                require_py_typed=require_licenses,
            )
    else:
        with tarfile.open(path, 'r:gz') as archive:
            files = {info.name for info in archive.getmembers() if info.isfile()}
            metadata_paths = [
                name
                for name in files
                if name.endswith('/PKG-INFO') and name.count('/') == 1
            ]
            if len(metadata_paths) != 1:
                raise ValueError('expected one top-level PKG-INFO file')
            stream = archive.extractfile(metadata_paths[0])
            assert stream is not None
            if require_licenses:
                check_licenses(
                    stream.read(), metadata_paths[0].rsplit('/', 1)[0], files
                )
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
