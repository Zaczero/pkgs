"""Windows x64: python check.py path/to/jai.exe [--llvm]"""

import argparse
import ctypes as c
import shutil
import struct
import subprocess
import tempfile
from pathlib import Path


def resources(path):
    kernel = c.WinDLL('kernel32', use_last_error=True)
    ptr = c.c_void_p
    word = c.c_uint32

    def api(name, result, *args):
        fn = getattr(kernel, name)
        fn.argtypes = args
        fn.restype = result
        return fn

    def checked(value):
        if not value:
            raise c.WinError(c.get_last_error())
        return value

    load = api('LoadLibraryExW', ptr, c.c_wchar_p, ptr, word)
    free = api('FreeLibrary', c.c_int, ptr)
    find = api('FindResourceW', ptr, ptr, ptr, ptr)
    size = api('SizeofResource', word, ptr, ptr)
    get = api('LoadResource', ptr, ptr, ptr)
    lock = api('LockResource', ptr, ptr)
    module = checked(load(str(path), None, 2))

    def read(entry):
        return c.string_at(
            checked(lock(checked(get(module, entry)))), checked(size(module, entry))
        )

    try:
        group = find(module, 1, 14)
        if not group and c.get_last_error() in (1812, 1813, 1814):
            return None
        data = read(checked(group))
        image_id = struct.unpack_from('<H', data, 18)[0]
        return data, read(checked(find(module, image_id, 3)))
    finally:
        checked(free(module))


def exercise(root, compiler, llvm):
    def run(*args, failure=None):
        result = subprocess.run(
            args, check=False, cwd=root, capture_output=True, timeout=120
        )
        log = result.stdout + result.stderr
        if failure is None:
            if result.returncode == 0:
                return
        elif result.returncode != 0 and failure in log:
            return
        raise RuntimeError(f'{args}: {result.returncode} {log!r}')

    image = struct.pack(
        '<IiiHHIIiiII', 40, 1, 2, 1, 32, 0, 4, 0, 0, 0, 0
    ) + bytes.fromhex('1a 72 fe ff 00 00 00 00')
    ico = (
        struct.pack('<HHHBBBBHHII', 0, 1, 1, 1, 1, 0, 0, 1, 32, len(image), 22) + image
    )
    icon = root / 'brand 試.ico'
    icon.write_bytes(ico)
    # Build a resource-only DLL independently of Jai; no headers, CRT or SDK libs.
    (root / 'ref.ico').write_bytes(ico)
    (root / 'ref.rc').write_text('1 ICON "ref.ico"\n', encoding='ascii')
    rc = shutil.which('rc.exe') if not llvm else None
    link = shutil.which('link.exe') if not llvm else None
    if not (rc and link):
        rc = shutil.which('llvm-rc.exe')
        link = shutil.which('lld-link.exe')
        if not (rc and link):
            raise RuntimeError(
                'Need llvm-rc.exe and lld-link.exe on PATH for the reference DLL'
                if llvm
                else 'Use an x64 MSVC developer prompt with Windows SDK '
                'or put llvm-rc.exe and lld-link.exe on PATH'
            )
        # The input is literal RC. Avoid implicit clang and include discovery.
        rc_option = '/no-preprocess'
    else:
        rc_option = '/nologo'
    print(f'Reference DLL: {rc}, {link}')
    run(rc, rc_option, '/fo', 'ref.res', 'ref.rc')
    run(
        link,
        '/nologo',
        '/dll',
        '/noentry',
        '/nodefaultlib',
        '/machine:x64',
        '/out:ref.dll',
        'ref.res',
    )
    expected = resources(root / 'ref.dll')
    if not expected or expected[1] != image:
        raise ValueError('bad reference DLL icon')

    def check(path, wanted):
        actual = resources(path)
        if actual != wanted:
            raise ValueError(f'icon in {path}: expected {wanted!r}, got {actual!r}')
        run(path)

    app = root / 'app.jai'
    app.write_text('main :: () {}\n', encoding='ascii')
    shutil.copyfile(Path(__file__).with_name('build.jai'), root / 'build.jai')
    target = root / 'nested/app/sample.exe'
    other = root / 'nested/plain/sample.exe'
    for path in (target, other):
        path.parent.mkdir(parents=True)
    run(compiler, 'meta', 'build.jai')
    check(target, expected)
    check(other, None)

    cli = root / 'nested/cli 試.exe'
    build = (compiler, 'build', 'app.jai', '-o', cli, '+Icon')
    run(*build)
    check(cli, None)
    run(*build, icon.name)
    check(cli, expected)
    icon.write_bytes(b'not an ICO')
    run(*build, icon.name, failure=b'Icon: cannot install')
    check(cli, None)

    # The same path still contains a valid PE. Failed links must not edit it.
    stale = cli.read_bytes()
    icon.write_bytes(ico)
    app.write_text(
        'kernel :: #system_library "kernel32";\n'
        'missing_icon_symbol :: () -> s32 #foreign kernel;\n'
        'main :: () -> s32 { return missing_icon_symbol(); }\n',
        encoding='ascii',
    )
    run(*build, icon.name, failure=b'missing_icon_symbol')
    if cli.read_bytes() != stale:
        raise ValueError('failed link changed previous executable')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('compiler', type=Path)
    parser.add_argument(
        '--llvm', action='store_true', help='force LLVM reference tools'
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='Icon test ') as directory:
        exercise(
            Path(directory).resolve(), args.compiler.resolve(strict=True), args.llvm
        )
