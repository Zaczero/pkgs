"""Windows: python round_trip.py path/to/jai.exe [--sdk]. No prebuilt inputs."""

import argparse
import ctypes as c
import struct
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path


def verify(path, images):
    pe = path.read_bytes()
    offset = struct.unpack_from('<I', pe, 60)[0]
    subsystem = struct.unpack_from('<H', pe, offset + 24 + 68)[0]
    if pe[offset : offset + 4] != b'PE\0\0' or subsystem != 2:
        raise ValueError('not a Windows GUI application')
    kernel = c.WinDLL('kernel32', use_last_error=True)
    ptr = c.c_void_p
    dword = c.c_uint32

    def api(name, result, *params):
        fn = getattr(kernel, name)
        fn.argtypes = params
        fn.restype = result
        return fn

    def checked(value):
        if not value:
            raise c.WinError(c.get_last_error())
        return value

    load = api('LoadLibraryExW', ptr, c.c_wchar_p, ptr, dword)
    free = api('FreeLibrary', c.c_int, ptr)
    find = api('FindResourceW', ptr, ptr, ptr, ptr)
    size = api('SizeofResource', dword, ptr, ptr)
    get = api('LoadResource', ptr, ptr, ptr)
    lock = api('LockResource', ptr, ptr)
    module = checked(load(str(path), None, 2))  # LOAD_LIBRARY_AS_DATAFILE

    def resource(kind, name):
        entry = checked(find(module, name, kind))
        data = checked(lock(checked(get(module, entry))))
        return c.string_at(data, checked(size(module, entry)))

    try:
        xml = ET.fromstring(resource(24, 1))  # ruff: ignore[suspicious-xml-element-tree-usage] - resources.jai embeds the stock manifest in a private test executable
        level = xml.find('.//{urn:schemas-microsoft-com:asm.v3}requestedExecutionLevel')
        if level is None or level.get('level') != 'asInvoker':
            raise ValueError('missing manifest execution level')
        group = resource(14, 1)
        if struct.unpack_from('<HHH', group) != (0, 1, len(images)):
            raise ValueError('bad icon group header')
        for i, image in enumerate(images):
            entry = struct.unpack_from('<BBBBHHIH', group, 6 + i * 14)
            if entry[:-1] != (i + 1, i + 1, 0, 0, 1, 32, len(image)):
                raise ValueError('bad icon metadata')
            if resource(3, entry[-1]) != image:
                raise ValueError('wrong icon bytes')
    finally:
        checked(free(module))


def exercise(directory, compiler, sdk):
    def run(*args, expected=0):
        result = subprocess.run(args, check=False, cwd=directory, timeout=90)
        if result.returncode != expected:
            raise RuntimeError(f'{args}: exit {result.returncode}, expected {expected}')

    def build(source, output):
        run(compiler, Path(__file__).resolve().with_name(source), '-o', output)

    exe = directory / 'sample 試.exe'
    build('application.jai', exe)
    second = directory / 'second.exe'
    second.write_bytes(exe.read_bytes())
    run(exe, expected=37)
    entries = bytearray(struct.pack('<HHH', 0, 1, 2))
    images = []
    offset = 6 + 16 * 2
    for n in (1, 2):
        pixels = bytes((0, 127, 255, 255)) * n**2
        header = struct.pack(
            '<IiiHHIIiiII', 40, n, 2 * n, 1, 32, 0, len(pixels), 0, 0, 0, 0
        )
        image = header + pixels + bytes(4 * n)
        images.append(image)
        entries.extend(struct.pack('<BBBBHHII', n, n, 0, 0, 1, 32, len(image), offset))
        offset += len(image)
    (directory / 'input 試.ico').write_bytes(entries + b''.join(images))
    tool = directory / 'resources.exe'
    build('resources.jai', tool)
    run(tool)
    if list(directory.glob('~jai-*.tmp')):
        raise RuntimeError('unreleased staging file')
    verify(exe, images)
    verify(second, images)
    run(second, expected=37)
    run(exe, expected=37)
    if sdk:
        probe = directory / 'discovery.exe'
        build('discovery.jai', probe)
        run(probe)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('compiler', type=Path)
    parser.add_argument('--sdk', action='store_true')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='jai resources ') as scratch:
        exercise(Path(scratch).resolve(), args.compiler.resolve(strict=True), args.sdk)
