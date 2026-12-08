"""Finalize a Maturin workspace sdist with its standalone lock and compiler policy."""

import argparse
import gzip
import hashlib
import io
import json
import os
import shutil
import subprocess
import tarfile
import tempfile
import tomllib
from pathlib import Path

from ci_lib import write_outputs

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
            if original != (ROOT / 'Cargo.lock').read_bytes():
                raise ValueError('source archive does not carry the workspace lockfile')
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
            subprocess.run(
                [*command, '--locked'], cwd=root, stdout=subprocess.DEVNULL, check=True
            )
            patched = {
                f'{root.name}/Cargo.lock': normalized,
                f'{root.name}/.cargo/config.toml': config,
            }
            output = dest / archive.name
            with (
                output.open('wb') as raw,
                gzip.GzipFile(filename='', fileobj=raw, mode='wb', mtime=0) as gz,
                tarfile.open(fileobj=gz, mode='w') as target,
            ):
                for member in source.getmembers():
                    if member.name in patched:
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


def stage_package_sdist(package: str, out_dir: Path) -> None:
    """Build and verify a native package's source distribution."""
    out_dir.mkdir(parents=True, exist_ok=True)
    wheel_smoke = ROOT / package / 'tools' / 'wheel_smoke.py'
    if wheel_smoke.is_file():
        staging = Path(os.environ['RUNNER_TEMP']) / 'sdist'
        # Wheels used the rendered README. The source stager binds the
        # tracked inputs first, then renders its own README for this ref.
        subprocess.run(
            [
                'git',
                'restore',
                '--source=HEAD',
                '--worktree',
                '--',
                f'{package}/README.md',
            ],
            check=True,
        )
        subprocess.run(
            [
                'uv',
                'run',
                '--project',
                package,
                '--no-sync',
                '--with',
                'maturin==1.15.0',
                'python',
                str(wheel_smoke),
                '--stage-sdist',
                str(staging),
            ],
            check=True,
        )
        commit = subprocess.check_output(
            ['git', 'rev-parse', '--verify', 'HEAD'], text=True
        ).strip()
        (manifest_path,) = staging.glob('*-source-manifest.json')
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        if manifest['commit'] != commit:
            raise SystemExit(f'expected producer {commit}, got {manifest["commit"]}')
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
        write_outputs({'manifest': str(manifest_path)})
        return

    subprocess.run(
        ['uv', 'build', '--project', package, '--sdist', '--out-dir', str(out_dir)],
        check=True,
    )
    (archive,) = out_dir.glob('*.tar.gz')
    finalize(archive.resolve())


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path, nargs='?')
    parser.add_argument('--package', default=None)
    parser.add_argument('--out-dir', type=Path, default=None)
    parsed = parser.parse_args()
    if parsed.package is not None:
        if parsed.out_dir is None:
            parser.error('--package requires --out-dir')
        stage_package_sdist(parsed.package, parsed.out_dir.resolve())
    elif parsed.archive is not None:
        finalize(parsed.archive.resolve())
    else:
        parser.error('specify either an archive path or --package/--out-dir')
