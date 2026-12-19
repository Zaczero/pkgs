"""Build and install an extra hosted runtime from matching compiler sources.

Requires Cargo with target std, a configured target C toolchain and SDK
(clang-cl for MSVC). Does not install a linker or C sysroot.
Destination filesystem must support hard links. Use setup-aarch64 instead for the managed Linux ARM64 SDK.
"""

import argparse
import hashlib
import os
import runpy
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from cargo_artifacts import capture

ROOT = Path(__file__).resolve().parents[1]
SDK = runpy.run_path(str(ROOT / 'tools/setup-aarch64.py'))
TARGETS = (
    'x86_64-unknown-linux-gnu',
    'x86_64-pc-windows-msvc',
    'aarch64-pc-windows-msvc',
    'x86_64-apple-darwin',
    'aarch64-apple-darwin',
)


def source_hash():
    # Detect edits during installation only. The compiler checks the archive
    # marker at link time, not this transient checksum.
    return hashlib.sha256(SDK['runtime_source_payload'](ROOT)).digest()


def publish(stage, destination, names):
    # Cargo owns other entries here. Hard links publish complete files without
    # replacing anything, even when two installers race. Receipt commits last.
    receipt = SDK['runtime_receipt_path'](destination)
    staged_receipt = SDK['runtime_receipt_path'](stage)
    installed = []
    try:
        for name in names:
            path = destination / name
            os.link(stage / name, path)
            installed.append(path)
        os.link(staged_receipt, receipt)
    except BaseException:
        # An interrupt can land after the final link has committed.
        if receipt.exists() and receipt.samefile(staged_receipt):
            raise
        for path in installed:
            if path.samefile(stage / path.name):
                path.unlink()
        raise


def install(triple, prefix=None):
    if triple not in TARGETS:
        raise ValueError(f'unsupported runtime target: {triple}')
    parent = ROOT / 'target' if prefix is None else prefix / 'lib/jai'
    destination = parent / triple
    names = SDK['RUNTIME_ARCHIVE_NAMES']
    if triple.endswith('-msvc'):
        names = {key: f'jai_{key}.lib' for key in names}
    if parent.is_symlink() or destination.is_symlink():
        raise ValueError(f'refusing to install through symlink: {destination}')
    destination.mkdir(parents=True, exist_ok=True)
    for name in (*names.values(), 'runtime.receipt'):
        if os.path.lexists(destination / name):
            raise FileExistsError(f'refusing to replace {destination / name}')
    with tempfile.TemporaryDirectory(dir=destination) as tmp:
        stage = Path(tmp)

        before = source_hash()
        log = stage / 'cargo.jsonl'
        with log.open('wb') as stream:
            subprocess.run(
                [
                    'cargo',
                    'build',
                    '--locked',
                    '--release',
                    '--target',
                    triple,
                    '-p',
                    'jai_runtime_staticlib',
                    '--message-format=json-render-diagnostics',
                ],
                cwd=ROOT,
                stdout=stream,
                check=True,
            )
        archives, identity, source_identity = SDK['runtime_artifacts'](
            capture(log), triple
        )
        for key, name in names.items():
            shutil.copyfile(archives[key], stage / name)
        if source_hash() != before:
            raise ValueError('runtime sources changed during build; retry installation')
        SDK['write_runtime_receipt'](
            stage, triple, None, identity, source_identity, names
        )
        publish(stage, destination, names.values())
    return destination


def main():
    if not sys.stdout.isatty():
        # A Windows pipe may default to an ANSI code page that cannot
        # represent the destination, even after successful publication.
        sys.stdout.reconfigure(encoding='utf-8', errors='surrogateescape')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('triple', choices=TARGETS)
    parser.add_argument(
        '--prefix',
        type=Path,
        help='install under PREFIX/lib/jai/TRIPLE instead of checkout target/TRIPLE; existing runtime files are never replaced',
    )
    args = parser.parse_args()
    try:
        print(install(args.triple, args.prefix))
    except (
        OSError,
        ValueError,
        SDK['SetupError'],
        subprocess.CalledProcessError,
    ) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
