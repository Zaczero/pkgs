"""Build from an x64_arm64 developer shell after building the x64 compiler
and installing the matching aarch64-pc-windows-msvc runtime. Transfer only
the three executables; supply their printed SHA-256 values to run on ARM64 Windows.
"""

import argparse
import hashlib
import platform
import shutil
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROGRAMS = {
    'debug': ('probe.jai',),
    'release': ('probe.jai', '--release'),
    'freetype': (HERE.parents[1] / 'modules/freetype/tests/accept.jai',),
}


def identity(path):
    data = path.read_bytes()
    pe = struct.unpack_from('<I', data, 0x3C)[0]
    if data[:2] != b'MZ' or data[pe : pe + 6] != b'PE\0\0\x64\xaa':
        raise SystemExit(f'{path}: expected an ARM64 PE (AA64)')
    digest = hashlib.sha256(data).hexdigest()
    print(f'{path.name}: ARM64 SHA256 {digest}', flush=True)
    return digest


def check_symbols(image):
    # LLD writes the PDB basename after the RSDS signature, GUID and age.
    pdb = image.with_suffix('.pdb')
    data = image.read_bytes()
    record = data.index(pdb.name.encode() + b'\0') - 24
    symbols = pdb.read_bytes()
    if (
        data[record : record + 4] != b'RSDS'
        or data[record + 4 : record + 20] not in symbols
        or b'probe.jai' not in symbols
    ):
        raise SystemExit(f'{image}: expected matching CodeView PDB with Jai source')


def build(args):
    compiler = args.compiler.resolve(strict=True)
    args.directory.mkdir()
    cc = ['clang-cl', '--target=aarch64-pc-windows-msvc'] if args.clang else ['cl']
    librarian = 'llvm-lib' if args.clang else 'lib'
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        shutil.copy(HERE / 'probe.jai', work)
        subprocess.run(
            [*cc, '/nologo', '/MD', '/c', HERE / 'peer.c'], cwd=work, check=True
        )
        subprocess.run(
            [librarian, '/nologo', '/out:peer.lib', 'peer.obj'], cwd=work, check=True
        )
        for mode, (source, *flags) in PROGRAMS.items():
            image = work / f'{mode}.exe'
            subprocess.run(
                [
                    compiler,
                    'build',
                    source,
                    '-target',
                    'windows-arm64',
                    *flags,
                    '-o',
                    image,
                ],
                cwd=work,
                check=True,
            )
            if mode == 'debug':
                check_symbols(image)
            digest = identity(image)
            shutil.copyfile(image, args.directory / image.name)
            if args.github_output:
                with args.github_output.open('a', encoding='utf-8') as output:
                    print(f'{mode}={digest}', file=output)


def run(args):
    if sys.platform != 'win32' or platform.machine().lower() != 'arm64':
        raise SystemExit('run requires ARM64 Windows')
    images = [args.directory.resolve() / f'{mode}.exe' for mode in PROGRAMS]
    if [identity(path) for path in images] != args.sha256:
        raise SystemExit('SHA-256 mismatch; refusing to run')
    name = '試験 🙂.bin'
    payload = 'é\0中\n'.encode()
    for image in images:
        with tempfile.TemporaryDirectory() as tmp:
            if image.stem == 'freetype':
                subprocess.run([image], cwd=tmp, check=True, timeout=30)
                print(f'{image.name}: passed')
                continue
            result = subprocess.run(
                [image, name], cwd=tmp, capture_output=True, check=False, timeout=30
            )
            if (
                result.returncode != 0
                or result.stdout != payload
                or result.stderr != name.encode()
                or (Path(tmp) / name).read_bytes() != payload
            ):
                raise SystemExit(f'{image.name}: {result!r}')
            print(f'{image.name}: passed')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    cross = commands.add_parser('build')
    cross.add_argument(
        'directory', type=Path, help='new directory for test executables'
    )
    cross.add_argument(
        '--compiler', type=Path, default=HERE.parents[1] / 'target/debug/jai.exe'
    )
    cross.add_argument(
        '--clang',
        action='store_true',
        help='use clang-cl and llvm-lib instead of MSVC for local smoke tests',
    )
    cross.add_argument('--github-output', type=Path)
    cross.set_defaults(action=build)
    native = commands.add_parser('run')
    native.add_argument('directory', type=Path)
    native.add_argument(
        'sha256', nargs=len(PROGRAMS), metavar=tuple(k.upper() for k in PROGRAMS)
    )
    native.set_defaults(action=run)
    options = parser.parse_args()
    options.action(options)
