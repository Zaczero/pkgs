"""Exercise the Apple handoff contract without Xcode or a built extension."""

from pathlib import Path
from zipfile import ZipFile

import apple_link
import pytest

UUID = 'd2283249-7b69-352b-82d0-e4cdd0c39b04'
ROOTS = '_PyInit__native\n_PyModExport__native\n'
MAP = """# Object files:
[  0] linker synthesized
[  1] {producer}
[  2] /other/rust.o
[  3] /sys/libcompiler_builtins.rlib(builtins.rcgu.o)
# Sections:
# Symbols:
# Address Size File Name
0x1234 0x20 [  1] _PyInit__native
0x1254 0x08 [  1] _PyModExport__native
# Dead Stripped Symbols:
<<dead>> 0x10 [  2] _other
"""


@pytest.fixture
def tools(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    outputs = {
        '-gjU': ROOTS + '_other\n',
        '-archs': 'arm64\n',
        '-l': f'cmd LC_UUID\nuuid {UUID.upper()}\ncmd LC_BUILD_VERSION\n platform 1\n sdk 26.5\n minos 11.0\n',
        '-mu': '(undefined) external __Py_NoneStruct (dynamically looked up)\n',
        '--verify': '',
    }

    def read(tool: str, option: str, path: Path) -> str:
        if option == '--verify':
            outputs['verified'] = path.name
        if option == '-gjU' and path.suffix == '.o':
            return ROOTS + '_other\n_rust_eh_personality\n'
        return outputs[option]

    monkeypatch.setattr(apple_link, '_read', read)
    return outputs


def _link(directory: Path, text: str) -> str:
    producer = directory / 'incoming objects' / 'rust.o'
    link_map = directory / 'link.map'
    link_map.write_text(text.format(producer=producer))
    return apple_link.verify_link(directory / 'libcrate.dylib', producer, link_map)


def test_link_requires_live_python_roots(tmp_path: Path, tools: dict[str, str]) -> None:
    assert _link(tmp_path, MAP) == UUID
    assert tools['verified'] == 'libcrate.dylib'
    tools['-gjU'] = '_PyInit__native\n'
    with pytest.raises(ValueError, match='exports'):
        _link(tmp_path, MAP)


@pytest.mark.usefixtures('tools')
@pytest.mark.parametrize(
    'before, after, error',
    [
        ('{producer}', '/local/rust.o', 'provider'),
        ('[  1] _PyInit', '[  2] _PyInit', 'provider'),
        ('0x1254', '# Dead Stripped Symbols:\n0x1254', 'missing live roots'),
        ('/other/rust.o', '/other/local.rcgu.o', 'local Rust'),
    ],
)
def test_link_map_failure(tmp_path: Path, before: str, after: str, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        _link(tmp_path, MAP.replace(before, after))


def _wheel(directory: Path, abi: str = 'cp315t', arch: str = 'arm64') -> None:
    with ZipFile(
        directory / f'sample-1-cp315-{abi}-macosx_11_0_{arch}.whl', 'w'
    ) as archive:
        archive.writestr('sample/_native.so', b'image')


@pytest.mark.parametrize('abi', ['abi3.abi3t', 'abi3t.abi3'])
def test_stable_wheel(tmp_path: Path, tools: dict[str, str], abi: str) -> None:
    _wheel(tmp_path, abi, 'x86_64')
    tools['-archs'] = 'x86_64'
    expected = {'cp315t-macosx_x86_64': UUID}
    with pytest.raises(ValueError, match='entry points'):
        apple_link.verify_wheels(tmp_path, expected)
    tools['-gjU'] = '_PyModExport__native\n'
    apple_link.verify_wheels(tmp_path, expected)
    assert 'verified' not in tools
    tools['-l'] += 'cmd LC_CODE_SIGNATURE\n'
    apple_link.verify_wheels(tmp_path, expected)
    assert 'verified' in tools


@pytest.mark.usefixtures('tools')
def test_receipt_correspondence(tmp_path: Path) -> None:
    expected = {'cp315t-macosx_arm64': UUID}
    with pytest.raises(ValueError, match='Missing repaired'):
        apple_link.verify_wheels(tmp_path, expected)
    _wheel(tmp_path)
    apple_link.verify_wheels(tmp_path, expected)
    with pytest.raises(ValueError, match='UUID differs'):
        apple_link.verify_wheels(tmp_path, {'cp315t-macosx_arm64': 'stale'})
    original = next(tmp_path.glob('*.whl'))
    original.rename(tmp_path / original.name.replace('sample', 'other'))
    _wheel(tmp_path)
    with pytest.raises(ValueError, match='repeated'):
        apple_link.verify_wheels(tmp_path, expected)


@pytest.mark.parametrize(
    'option, output, error',
    [
        ('-archs', 'arm64 x86_64', 'architecture'),
        ('-l', 'platform 1\n minos 11.0.1\n', 'deployment'),
        ('-l', 'platform 1\n minos 11.0\n name /usr/lib/libsqlite3.dylib', 'SQLite'),
        (
            '-l',
            'platform 1\n minos 11.0\nLoad command 3\n cmd LC_LOAD_DYLIB\n name @rpath/libextra.dylib',
            'non-system',
        ),
        (
            '-mu',
            '_Py_Foo (dynamically looked up)\n_native (dynamically looked up)',
            'non-Python',
        ),
    ],
)
def test_bad_payload(
    tmp_path: Path, tools: dict[str, str], option: str, output: str, error: str
) -> None:
    _wheel(tmp_path)
    tools[option] = output
    with pytest.raises(ValueError, match=error):
        apple_link.verify_wheels(tmp_path, {'cp315t-macosx_arm64': UUID})


def test_link_rejects_leaked_exports(tmp_path: Path, tools: dict[str, str]) -> None:
    tools['-gjU'] += '_rust_eh_personality\n'
    with pytest.raises(ValueError, match='native exports'):
        _link(tmp_path, MAP)


@pytest.mark.usefixtures('tools')
def test_repair_cannot_add_a_native_provider(tmp_path: Path) -> None:
    _wheel(tmp_path)
    with ZipFile(next(tmp_path.glob('*.whl')), 'a') as z:
        z.writestr('sample/.dylibs/libextra.dylib', b'library')
    with pytest.raises(ValueError, match='bundled dylib'):
        apple_link.verify_wheels(tmp_path, {'cp315t-macosx_arm64': UUID})
