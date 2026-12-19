"""Check native defaults, compile-time and native callbacks, and wasm64 output.

Use a native developer shell (cc on Unix, MSVC targeting the selected host
on Windows). No cross-platform SDK or wasm runtime is needed.
"""

import argparse
import tempfile
from pathlib import Path

from qualify_platform import HOST, qualify_native, run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('compiler', type=Path, help='path to installed jai')
    parser.add_argument(
        '--host',
        required=True,
        choices=[f'{HOST.lower()}-{cpu}' for cpu in ('x64', 'arm64')],
    )
    args = parser.parse_args()
    compiler = args.compiler.resolve(strict=True)
    cpu = args.host.split('-')[1].upper()
    with tempfile.TemporaryDirectory(prefix='jai 雪 ') as folder:
        root = Path(folder).resolve()
        qualify_native(root, compiler, cpu)

        source = f"""
Platform :: #import "Platform";
#assert Platform.HOST_OS == .{HOST} && Platform.HOST_CPU == .{cpu};
#assert OS == .WASM && CPU == .CUSTOM && Platform.IS_CROSS;
main :: () -> s32 {{ return 0; }}
"""
        (root / 'cross.jai').write_text(source, encoding='utf-8')
        run(root, compiler, 'build', 'cross.jai', '--target', 'wasm64', '-j', '1')
        with (root / 'cross.wasm').open('rb') as module:
            if module.read(8) != b'\0asm\x01\0\0\0' or not module.read(1):
                raise ValueError('expected nonempty WebAssembly module')
    print(f'{args.host} host checks passed')


if __name__ == '__main__':
    main()
