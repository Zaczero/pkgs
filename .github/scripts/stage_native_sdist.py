"""Finalize a Maturin workspace sdist with its standalone lock and compiler policy."""

import argparse
import gzip
import io
import os
import subprocess
import tarfile
import tempfile
import tomllib
from pathlib import Path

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


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path)
    finalize(parser.parse_args().archive.resolve())
