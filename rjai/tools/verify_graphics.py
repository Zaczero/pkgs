"""Compare installed Jai graphics bindings with native Windows SDK clients.

From an x64 MSVC developer shell with the Windows SDK, clang-cl and lld-link:
  python tools/verify_graphics.py path/to/jai.exe
  python tools/verify_graphics.py path/to/jai.exe --dxc path/to/bin/x64 --dxc-include path/to/inc

For ARM64 programs run on ARM64 Windows with the x64 compiler, an x64_arm64
MSVC developer shell, --target windows-arm64 and matching ARM64 DXC DLLs.
Both runs require WARP (D3D11 and D3D12). The debug interface is queried, not
activated. --dxc requires trusted dxcompiler.dll and dxil.dll in that directory;
they are copied next to both shader executables for the test only. Supply the
matching dxcapi.h via INCLUDE or --dxc-include. No DXC check without --dxc.
"""

import argparse
import difflib
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

FIXTURES = Path(__file__).resolve().with_suffix('')


def run(root, *command):
    print('>', subprocess.list2cmdline(command), flush=True)
    proc = subprocess.run(
        command, cwd=root, stdout=subprocess.PIPE, timeout=60, check=False
    )
    if proc.returncode:
        sys.stdout.buffer.write(proc.stdout)
        raise SystemExit(f'{command[0]} exited with {proc.returncode}')
    return proc.stdout.decode('ascii', errors='backslashreplace').splitlines()


def compare(case, expected, actual):
    if not expected or expected != actual:
        print(
            '\n'.join(difflib.unified_diff(expected, actual, 'SDK', 'Jai', lineterm=''))
        )
        raise SystemExit(f'{case}: empty or unequal transcripts')
    if case == 'device':
        if expected[-1] != 'complete':
            raise SystemExit('WARP check incomplete')
        debug = next(line for line in expected if line.startswith('debug '))
        if debug == 'debug -2005270483':  # DXGI_ERROR_SDK_COMPONENT_MISSING
            print('D3D12 debug layer unavailable:', debug)
        elif debug != 'debug 0':
            raise SystemExit(f'Unexpected D3D12 debug interface result: {debug}')
        else:
            print('D3D12 debug interface available')
    print(f'{case}: {len(expected)} matching lines')


TARGETS = {
    'windows-x64': ('x86_64-pc-windows-msvc', 'x64'),
    'windows-arm64': ('aarch64-pc-windows-msvc', 'arm64'),
}


def verify(case, compiler, target, dxc=None, include=None):
    triple, machine = TARGETS[target]
    with tempfile.TemporaryDirectory(prefix='jai graphics ') as folder:
        root = Path(folder).resolve()
        flags = ['/std:c11'] if case == 'layout' else ['/std:c++17', '/EHsc']
        source = case + ('.c' if case == 'layout' else '.cpp')
        libs = (
            ['dxgi.lib', 'd3d11.lib', 'd3d12.lib', 'd3dcompiler.lib']
            if case == 'device'
            else []
        )
        if include:
            flags.append(f'/I{include}')
        shutil.copyfile(FIXTURES / source, root / source)
        shutil.copyfile(FIXTURES / f'{case}.jai', root / f'{case}.jai')
        run(
            root,
            'clang-cl',
            f'--target={triple}',
            '/nologo',
            '/c',
            '/MD',
            *flags,
            source,
        )
        run(
            root,
            'lld-link',
            f'/machine:{machine}',
            '/subsystem:console',
            '/out:sdk.exe',
            f'{case}.obj',
            'kernel32.lib',
            *libs,
        )
        run(
            root,
            compiler,
            'build',
            root / f'{case}.jai',
            '-target',
            target,
            '-no_cwd',
            '-o',
            root / 'client.exe',
        )
        if dxc:
            for name in ('dxcompiler.dll', 'dxil.dll'):
                shutil.copyfile(dxc / name, root / name)
        compare(case, run(root, root / 'sdk.exe'), run(root, root / 'client.exe'))


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument('compiler', type=Path)
    parser.add_argument('--target', choices=TARGETS, default='windows-x64')
    parser.add_argument('--dxc', type=Path)
    parser.add_argument('--dxc-include', type=Path)
    args = parser.parse_args()
    if args.dxc_include and not args.dxc:
        parser.error('--dxc-include requires --dxc')
    if sys.platform != 'win32':
        parser.error('run on Windows')
    compiler = args.compiler.resolve(strict=True)
    verify('layout', compiler, args.target)
    verify('device', compiler, args.target)
    if args.dxc:
        verify(
            'shader',
            compiler,
            args.target,
            args.dxc,
            args.dxc_include.resolve(strict=True) if args.dxc_include else None,
        )
    else:
        print('DXC not tested (use --dxc)')


if __name__ == '__main__':
    main()
