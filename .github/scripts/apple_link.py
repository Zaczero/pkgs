"""Prove participation of the producer's Rust object and track its image through repair."""

import re
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID
from zipfile import ZipFile


def _read(tool: str, option: str, path: Path) -> str:
    return subprocess.check_output([tool, option, path], text=True)


def _exports(path: Path) -> set[str]:
    return set(_read('nm', '-gjU', path).splitlines())


def _roots(exports: set[str]) -> set[str]:
    roots = {s for s in exports if s.startswith(('_PyInit_', '_PyModExport_'))}
    if not roots:
        raise ValueError('No exported Python entry points')
    return roots


def _inspect(image: Path, arch: str) -> str:
    actual = _read('lipo', '-archs', image).strip()
    if arch not in {'arm64', 'x86_64'} or actual != arch:
        raise ValueError(f'{image}: expected architecture {arch}, found {actual}')

    commands = _read('otool', '-l', image)
    if re.findall(r'\bplatform\s+(\S+)', commands.lower()) not in (
        ['1'],
        ['macos'],
    ) or re.findall(r'\bminos\s+(\S+)', commands) not in (['11.0'], ['11.0.0']):
        raise ValueError(f'{image}: expected macOS deployment target 11.0')
    # Keep the extension's own LC_ID_DYLIB separate from imported libraries.
    for block in commands.split('Load command '):
        if re.search(
            r'\bcmd LC_(?:LOAD|LOAD_WEAK|REEXPORT|LOAD_UPWARD)_DYLIB\b', block
        ) and not re.search(r'\bname (?:/usr/lib/|/System/Library/)', block):
            raise ValueError(f'{image}: non-system library dependency')
    if re.search(r'\bname .*sqlite.*\.dylib', commands, re.IGNORECASE):
        raise ValueError(f'{image}: dynamic SQLite dependency')
    if arch == 'arm64' or 'LC_CODE_SIGNATURE' in commands:
        _read('codesign', '--verify', image)

    imports = _read('nm', '-mu', image)
    dynamic = re.findall(r'(\S+) \(dynamically looked up\)', imports)
    bad = [name for name in dynamic if not name.startswith(('_Py', '__Py'))]
    if not dynamic or bad:
        raise ValueError(f'{image}: {len(dynamic)} dynamic lookups, non-Python: {bad}')
    (uuid,) = re.findall(r'\buuid\s+(\S+)', commands)
    return str(UUID(uuid))


def verify_link(image: Path, rust_object: Path, link_map: Path) -> str:
    """Verify a fresh ld map and linked image against the incoming object; return LC_UUID."""
    exports = _exports(image)
    provided = _exports(rust_object)
    # Keep intentional C callbacks, not Rust internals or symbols from
    # lazily linked C archives. rustc owns the export list for this crate.
    if not exports <= provided or any(
        name.startswith(('_rust_eh_personality', '__R')) for name in exports
    ):
        raise ValueError(f'{image}: unexpected native exports')
    roots = _roots(provided)
    if _roots(exports) != roots:
        raise ValueError(f'{image}: Python exports differ from {rust_object}')

    # Map file indexes, not basenames, identify which object supplied each root.
    rust_object = rust_object.resolve()
    objects: dict[str, Path] = {}
    live: set[str] = set()
    section = ''
    with link_map.open(errors='surrogateescape') as lines:
        for line in lines:
            if line.startswith('# ') and line.rstrip().endswith(':'):
                section = line.rstrip()
            elif section == '# Object files:':
                if match := re.fullmatch(r'\[\s*(\d+)\]\s+(.+)', line.rstrip()):
                    index, name = match.groups()
                    if index in objects:
                        raise ValueError(f'{link_map}: repeated object index {index}')
                    objects[index] = Path(name).resolve()
                    # Rustc may still pull archive members from compiler_builtins.
                    if name.endswith('.rcgu.o') and objects[index] != rust_object:
                        raise ValueError(f'{link_map}: local Rust codegen unit {name}')
            elif section == '# Symbols:':
                match = re.match(
                    r'0x[\da-fA-F]+\s+0x[\da-fA-F]+\s+\[\s*(\d+)\]\s+(\S+)', line
                )
                if match and match[2] in roots:
                    index, symbol = match.groups()
                    if objects.get(index) != rust_object or symbol in live:
                        raise ValueError(
                            f'{link_map}: unexpected provider for {symbol}'
                        )
                    live.add(symbol)
    if roots != live:
        raise ValueError(f'{link_map}: missing live roots: {sorted(roots - live)}')
    return _inspect(image, _read('lipo', '-archs', rust_object).strip())


def verify_wheels(directory: Path, expected: dict[str, str]) -> None:
    """Match one cell's repaired wheels bijectively to cibuildwheel identifier → link UUID."""
    if not expected or len(set(expected.values())) != len(expected):
        raise ValueError('Expected distinct link UUIDs for a nonempty build cell')
    missing = expected.copy()
    for wheel in directory.glob('*.whl'):
        _, python, abi, platform = wheel.stem.rsplit('-', 3)
        arch = platform.removeprefix('macosx_11_0_')
        stable = abi in {'abi3.abi3t', 'abi3t.abi3'}
        if (
            not re.fullmatch(r'cp3\d+', python)
            or (not stable and abi not in {python, python + 't'})
            or platform == arch
        ):
            raise ValueError(f'{wheel}: unexpected Apple wheel tags')
        # The stable wheel is also built on a free-threaded interpreter.
        identifier = f'{python + "t" if stable else abi}-macosx_{arch}'
        if identifier not in missing:
            raise ValueError(f'{wheel}: unexpected or repeated build {identifier}')

        with ZipFile(wheel) as archive, TemporaryDirectory() as tmp:
            if any(name.endswith('.dylib') for name in archive.namelist()):
                raise ValueError(f'{wheel}: unexpected bundled dylib')
            (member,) = [name for name in archive.namelist() if name.endswith('.so')]
            module = Path(member).name.split('.')[0]
            image = Path(tmp) / 'extension.so'
            image.write_bytes(archive.read(member))
            if _inspect(image, arch) != missing.pop(identifier):
                raise ValueError(f'{wheel}: UUID differs from {identifier} link')
            roots = set()
            if not stable:
                roots.add(f'_PyInit_{module}')
            if int(python[3:]) >= 15:
                roots.add(f'_PyModExport_{module}')
            if _roots(_exports(image)) != roots:
                raise ValueError(
                    f'{wheel}: expected Python entry points {sorted(roots)}'
                )
    if missing:
        raise ValueError(f'Missing repaired wheels for {sorted(missing)}')
