"""Windows x64: python test.py path/to/jai.exe [--msvc]

Use LLVM tools on PATH or pass --msvc in an x64 Developer Command Prompt.
The installed Bindings_Generator needs libclang on either path.
"""

import argparse
import shutil
import subprocess
import tempfile
from pathlib import Path


def check(root, jai, msvc):
    cc, lib, link = (
        ('cl', 'lib', 'link') if msvc else ('clang-cl', 'llvm-lib', 'lld-link')
    )

    def run(*args, capture=False):
        return subprocess.run(
            args,
            cwd=root,
            check=True,
            stdout=subprocess.PIPE if capture else None,
            timeout=120,
        ).stdout

    def build(stem):
        exe = root / (stem + '.exe')
        run(jai, 'build', stem + '.jai', '-no_cwd', '-j', '1', '-q', '-o', exe)
        return exe

    (root / 'lib').mkdir()
    runtime = root / 'runtime'
    runtime.mkdir()
    run(cc, '/nologo', '/c', '/Zl', 'peer.c', 'direct.c')
    run(cc, '/nologo', '/c', '/Zl', '/DSTATIC_PEER', '/Fostatic.obj', 'peer.c')
    # No CRT or SDK imports. Keep the image outside the library search directory.
    run(
        link,
        '/nologo',
        '/dll',
        '/noentry',
        '/nodefaultlib',
        '/out:runtime/peer.dll',
        '/implib:peer.dll.lib',
        'peer.obj',
    )
    run(lib, '/nologo', '/out:peer.lib', 'static.obj')
    run(lib, '/nologo', '/out:lib/mixed.lib', 'direct.obj', 'peer.dll.lib')
    run(build('generate'))

    for stem in ('static_client', 'dll_client', 'mixed_client'):
        if stem == 'mixed_client':
            # The only link input left must provide both kinds of storage.
            (root / 'peer.dll.lib').unlink()
            (root / 'peer.lib').unlink()
        exe = build(stem)
        if msvc:
            imports = run('dumpbin', '/nologo', '/imports', exe, capture=True)
        else:
            imports = run('llvm-readobj', '--coff-imports', exe, capture=True)
        tokens = imports.lower().split()
        expected = stem != 'static_client'
        for name in (b'peer.dll', b'counter', b'read_counter', b'set_counter'):
            if (name in tokens) != expected:
                raise AssertionError((stem, name, imports))
        run(shutil.copyfile(exe, runtime / exe.name))
        print('PASS', stem, flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jai', type=Path)
    parser.add_argument('--msvc', action='store_true')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as work:
        for source in Path(__file__).parent.iterdir():
            if source.suffix in ('.jai', '.c', '.h'):
                shutil.copyfile(source, Path(work) / source.name)
        check(Path(work).resolve(), args.jai.resolve(strict=True), args.msvc)
