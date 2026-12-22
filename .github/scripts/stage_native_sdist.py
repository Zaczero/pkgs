"""Finalize a Maturin workspace sdist with its standalone lock and compiler policy."""

import argparse
import gzip
import hashlib
import io
import json
import os
import runpy
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from pathlib import Path

from ci_lib import package_info, write_outputs
from distribution_metadata import read_verified_metadata
from standalone_cargo import without_unused_workspace_patch

ROOT = Path(__file__).resolve().parents[2]


def identities(lock: bytes) -> set[tuple[str, str, str | None, str | None]]:
    """Preserve pinned sources/checksums as well as versions when Cargo removes siblings."""
    return {
        (p['name'], p['version'], p.get('source'), p.get('checksum'))
        for p in tomllib.loads(lock.decode())['package']
    }


def finalize(archive: Path) -> None:
    """Replace the producer archive only after checking the extracted dependency graph."""
    config = (ROOT / '.cargo/config.toml').read_bytes()
    with tempfile.TemporaryDirectory(dir=archive.parent) as scratch:
        dest = Path(scratch)
        with tarfile.open(archive, 'r:gz') as source:
            source.extractall(dest, filter='data')
            (root,) = dest.iterdir()
            lock = root / 'Cargo.lock'
            original = lock.read_bytes()
            # Maturin ships the workspace lock, or since 1.17 only this package's part.
            if identities(original) - identities((ROOT / 'Cargo.lock').read_bytes()):
                raise ValueError(
                    'source archive locks a dependency that the workspace does not'
                )
            config_path = root / '.cargo/config.toml'
            if config_path.exists() and config_path.read_bytes() != config:
                raise ValueError('archive contains a different Cargo configuration')
            config_path.parent.mkdir(exist_ok=True)
            config_path.write_bytes(config)
            command = ['cargo', 'metadata', '--format-version', '1']
            subprocess.run(command, cwd=root, stdout=subprocess.DEVNULL, check=True)
            normalized = lock.read_bytes()
            if identities(normalized) - identities(original):
                raise ValueError(
                    'normalizing the standalone lock changed a dependency identity'
                )
            # Cargo fetches Git patches even when the standalone package does
            # not use them. Let Cargo prove non-use, then recheck the full graph.
            manifest = root / 'Cargo.toml'
            standalone = without_unused_workspace_patch(
                manifest.read_bytes(), normalized
            )
            if standalone is not None:
                manifest.write_bytes(standalone)
                lock.write_bytes(original)
                subprocess.run(command, cwd=root, stdout=subprocess.DEVNULL, check=True)
                updated = lock.read_bytes()
                before = tomllib.loads(normalized.decode())
                after = tomllib.loads(updated.decode())
                before.pop('patch', None)
                after.pop('patch', None)
                if before != after:
                    raise ValueError(
                        'removing an unused patch changed the standalone graph'
                    )
                normalized = updated
            subprocess.run(
                [*command, '--locked'], cwd=root, stdout=subprocess.DEVNULL, check=True
            )
            patched = {
                f'{root.name}/Cargo.lock': normalized,
                f'{root.name}/.cargo/config.toml': config,
            }
            if standalone is not None:
                patched[f'{root.name}/Cargo.toml'] = standalone
            output = dest / archive.name
            with (
                output.open('wb') as raw,
                gzip.GzipFile(filename='', fileobj=raw, mode='wb', mtime=0) as gz,
                tarfile.open(fileobj=gz, mode='w') as target,
            ):
                # Maturin bundles the vendored crate's artwork in every sdist.
                # Keep the guide and examples: PyO3 uses include_str! on them.
                artwork = f'{root.name}/vendor/pyo3/pyo3/branding/'
                for member in source.getmembers():
                    if member.name in patched or member.name.startswith(artwork):
                        continue
                    target.addfile(
                        member, source.extractfile(member) if member.isfile() else None
                    )
                for name, payload in patched.items():
                    entry = tarfile.TarInfo(name)
                    entry.mtime = source.getmember(f'{root.name}/Cargo.lock').mtime
                    entry.size = len(payload)
                    target.addfile(entry, io.BytesIO(payload))
        output.chmod(archive.stat().st_mode & 0o777)
        os.replace(output, archive)


def stage_package_sdist(
    package: str, out_dir: Path, metadata_dir: Path | None = None
) -> None:
    """Build and verify a native package's source distribution."""
    out_dir.mkdir(parents=True, exist_ok=True)
    if package_info(package)['sdist-staging']:
        tools = ROOT / package / 'tools'
        requirement = runpy.run_path(str(tools / '_artifact_common.py'))[
            'MATURIN_REQUIREMENT'
        ]
        manifest_dir = Path(os.environ.get('RUNNER_TEMP', str(out_dir)))
        with tempfile.TemporaryDirectory(
            prefix='native-sdist-', dir=manifest_dir
        ) as scratch:
            staging = Path(scratch)
            subprocess.run(
                [
                    'uv',
                    'run',
                    '--no-project',
                    '--with',
                    requirement,
                    'python',
                    __file__,
                    '--run-stager',
                    str(tools),
                    str(staging),
                    *([str(metadata_dir)] if metadata_dir is not None else []),
                ],
                check=True,
            )
            commit = subprocess.check_output(
                ['git', 'rev-parse', '--verify', 'HEAD'], text=True
            ).strip()
            (manifest_path,) = staging.glob('*-source-manifest.json')
            manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
            if manifest['commit'] != commit:
                raise SystemExit(
                    f'expected producer {commit}, got {manifest["commit"]}'
                )
            (archive,) = staging.glob('*.tar.gz')
            with archive.open('rb') as source:
                digest = hashlib.file_digest(source, 'sha256').hexdigest()
            sdist = manifest['sdist']
            if (archive.name, digest) != (sdist['filename'], sdist['sha256']):
                raise SystemExit(
                    f'{archive.name} sha256={digest} does not match the source manifest'
                )
            ref_name = os.environ.get('GITHUB_REF_NAME', 'HEAD')
            print(f'{ref_name} {commit}: {archive.name} sha256={digest}')
            shutil.copy2(archive, out_dir / archive.name)
            manifest_destination = Path(
                shutil.copy2(manifest_path, manifest_dir / manifest_path.name)
            )
            write_outputs({'manifest': str(manifest_destination)})
        return

    if metadata_dir is not None:
        raise SystemExit(f'{package}: --metadata-dir requires sdist-staging capability')
    subprocess.run(
        ['uv', 'build', '--project', package, '--sdist', '--out-dir', str(out_dir)],
        check=True,
    )
    (archive,) = out_dir.glob('*.tar.gz')
    finalize(archive.resolve())


def _run_stager(tools: Path, out_dir: Path, metadata: Path | None) -> None:
    # The producer's package-local source tooling is also shipped in its sdist.
    stager = runpy.run_path(str(tools / 'source_artifact.py'))
    prepared = read_verified_metadata(tools.parent, metadata) if metadata else None
    stager['stage_sdist'](out_dir, prepared_metadata=prepared)


def main() -> None:
    if sys.argv[1:2] == ['--run-stager']:
        tools, output, *metadata = map(Path, sys.argv[2:])
        sys.path.insert(0, str(tools))
        _run_stager(tools, output, metadata[0] if metadata else None)
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path, nargs='?')
    parser.add_argument('--package', default=None)
    parser.add_argument('--out-dir', type=Path, default=None)
    parser.add_argument('--metadata-dir', type=Path)
    parsed = parser.parse_args()
    if parsed.package is not None:
        if parsed.out_dir is None:
            parser.error('--package requires --out-dir')
        stage_package_sdist(
            parsed.package, parsed.out_dir.resolve(), parsed.metadata_dir
        )
    elif parsed.archive is not None:
        finalize(parsed.archive.resolve())
    else:
        parser.error('specify either an archive path or --package/--out-dir')


if __name__ == '__main__':
    main()
