"""Exercise first publication, resumption and independent PyPI verification."""

import hashlib
import json
import sys
from email.message import Message
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock
from urllib.error import HTTPError

import pytest
import release_pypi
from release_pypi import prepare, verify

_WHEEL = 'my_pkg-1.0-py3-none-any.whl'
_SOURCE = 'my_pkg-1.0.tar.gz'


def _response(*names: str, **last: object) -> BytesIO:
    info = {'name': 'My_Pkg', 'version': '1.0', 'yanked': False}
    urls: list[dict[str, object]] = [
        {
            'filename': name,
            'size': len(name),
            'digests': {'sha256': hashlib.sha256(name.encode()).hexdigest()},
            'yanked': False,
        }
        for name in names
    ]
    urls[-1].update(last)
    return BytesIO(json.dumps({'info': info, 'urls': urls}).encode())


def _error(code: int) -> HTTPError:
    return HTTPError('https://pypi.org', code, 'error', Message(), None)


@pytest.fixture
def pypi(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Mock:
    for name in (_WHEEL, _SOURCE):
        (tmp_path / name).write_bytes(name.encode())
    request = Mock()
    monkeypatch.setattr(release_pypi, 'urlopen', request)
    monkeypatch.setattr(release_pypi.time, 'sleep', Mock())
    return request


def test_prepare(tmp_path: Path, pypi: Mock) -> None:
    pypi.side_effect = [_error(404), _response(_SOURCE)]
    assert prepare('my-pkg', '1.0', tmp_path)
    assert len(list(tmp_path.iterdir())) == 2
    assert prepare('my-pkg', '1.0', tmp_path)
    assert list(tmp_path.iterdir()) == [tmp_path / _WHEEL]


def test_complete(tmp_path: Path, pypi: Mock) -> None:
    pypi.return_value = _response(_WHEEL, _SOURCE)
    assert not prepare('my-pkg', '1.0', tmp_path)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    'conflict',
    [
        {'size': 0},
        {'digests': {'sha256': '0' * 64}},
        {'filename': 'extra'},
        {'filename': _SOURCE},
        {'yanked': True},
    ],
)
def test_reject_before_removing_matches(
    tmp_path: Path, pypi: Mock, conflict: dict[str, object]
) -> None:
    pypi.return_value = _response(_SOURCE, _WHEEL, **conflict)
    with pytest.raises(ValueError, match='PyPI'):
        prepare('my-pkg', '1.0', tmp_path)
    assert len(list(tmp_path.iterdir())) == 2


def test_propagation(tmp_path: Path, pypi: Mock) -> None:
    pypi.side_effect = [
        _error(503),
        _error(404),
        _response(_SOURCE),
        _response(_SOURCE, _WHEEL),
    ]
    verify('my-pkg', '1.0', tmp_path)
    assert pypi.call_count == 4
    assert len(list(tmp_path.iterdir())) == 2


def test_incomplete(tmp_path: Path, pypi: Mock) -> None:
    pypi.side_effect = lambda *_args, **_kwargs: _response(_SOURCE)
    with pytest.raises(TimeoutError, match=_WHEEL):
        verify('my-pkg', '1.0', tmp_path)


@pytest.mark.parametrize('archived', [False, True])
def test_missing_on_pypi_after_archive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, archived: bool
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, 'argv', ['release_pypi.py', 'prepare'])
    monkeypatch.setenv('GITHUB_OUTPUT', 'out')
    monkeypatch.setenv('GITHUB_REPOSITORY', 'owner/repo')
    monkeypatch.setenv('GITHUB_SHA', 'a' * 40)
    monkeypatch.setenv('GITHUB_REF', 'refs/tags/my-pkg/1.0.0')
    monkeypatch.setenv('PACKAGE', 'my-pkg')
    monkeypatch.setenv(
        'BUILDS',
        json.dumps([
            {
                'abi': 'optimized',
                'wheel-abis': ['py3'],
                'runner': 'ubuntu-26.04',
                'sdist': False,
            }
        ]),
    )
    monkeypatch.setattr(
        release_pypi.Release, 'lookup', lambda _: 123 if archived else None
    )
    monkeypatch.setattr(release_pypi.Release, 'check_tag', lambda _: None)
    monkeypatch.setattr(release_pypi, 'urlopen', Mock(side_effect=_error(404)))
    Path('producers').mkdir()
    for suffix in ('.tar.gz', '-py3-none-any.whl'):
        Path('producers', 'my_pkg-1.0.0' + suffix).write_bytes(b'file')
    if archived:
        with pytest.raises(ValueError, match='GitHub release exists'):
            release_pypi.main()
        assert not Path('out').exists()
    else:
        release_pypi.main()
        assert Path('out').read_text() == 'upload=true\n'
