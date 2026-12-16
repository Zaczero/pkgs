"""Exercise the tagged plan against distribution filenames, without building wheels."""

from pathlib import Path
from typing import Any

import plan
import pytest
from release_inventory import stage
from test_ci_scripts import FAKE_UV_CATALOG


def _builds(package: str) -> list[dict[str, Any]]:
    return plan.resolve_matrix(package, catalog=FAKE_UV_CATALOG, apple_rust=True)[
        'builds'
    ]


@pytest.fixture(autouse=True)
def offline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(plan, 'resolve_rust_channel', lambda channel: channel)


def test_pure_build_includes_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / 'input'
    root.mkdir()
    files = {'httpx_secure-2.0.3.tar.gz', 'httpx_secure-2.0.3-py3-none-any.whl'}
    for name in files:
        (root / name).touch()
    dest = tmp_path / 'dist'
    builds = _builds('httpx-secure')
    monkeypatch.chdir(tmp_path)  # Publication need not check out the package.
    stage('httpx-secure', '2.0.3', builds, root, dest)
    assert {file.name for file in dest.iterdir()} == files
    assert not list(root.iterdir())


@pytest.mark.parametrize('package', ['gres', 'gometry'])
def test_native_release(tmp_path: Path, package: str) -> None:
    builds = _builds(package)
    root = tmp_path / 'input'
    dest = tmp_path / 'dist'
    # Same published inventory, grouped by interpreter only for Gometry.
    platforms = {
        'ubuntu-26.04': ('manylinux_2_28_x86_64', 'musllinux_1_2_x86_64'),
        'ubuntu-26.04-arm': ('manylinux_2_28_aarch64', 'musllinux_1_2_aarch64'),
        'macos-26-intel': ('macosx_11_0_x86_64',),
        'macos-26': ('macosx_11_0_arm64',),
        'windows-2025': ('win_amd64',),
        'windows-11-vs2026-arm': ('win_arm64',),
    }
    prefix = f'{package}-3.0.0'
    for runner, targets in platforms.items():
        for tags in (
            'cp311-cp311',
            'cp312-cp312',
            'cp313-cp313',
            'cp314-cp314',
            'cp314-cp314t',
            'cp315-cp315',
            'cp315-cp315t',
            'cp315-abi3.abi3t',
        ):
            abi = tags.split('-')[1] if package == 'gometry' else 'optimized'
            if tags.endswith('abi3t'):
                abi = 'abi3t'
            producer = root / f'dist-{package}-{runner}-{abi}'
            producer.mkdir(parents=True, exist_ok=True)
            for target in targets:
                (producer / f'{prefix}-{tags}-{target}.whl').touch()
            if runner == 'ubuntu-26.04' and tags == 'cp315-cp315':
                (producer / f'{prefix}.tar.gz').touch()

    musl = next(root.glob(f'*/{prefix}-cp314-cp314t-musllinux_1_2_x86_64.whl'))
    musl.unlink()
    with pytest.raises(ValueError, match=r'missing .*musllinux'):
        stage(package, '3.0.0', builds, root, dest)
    assert not dest.exists()
    musl.touch()
    duplicate = root / f'dist-{package}-ubuntu-26.04-abi3t' / musl.name
    duplicate.touch()
    with pytest.raises(ValueError, match=r'unexpected .*musllinux'):
        stage(package, '3.0.0', builds, root, dest)
    duplicate.unlink()
    stage(package, '3.0.0', builds, root, dest)
    assert len(list(dest.iterdir())) == 65


@pytest.mark.parametrize(
    'bad', ['producer', 'source', 'extra', 'version', 'package', 'link', 'directory']
)
def test_refuse_incomplete_or_unsafe_download(tmp_path: Path, bad: str) -> None:
    root = tmp_path / 'input'
    dest = tmp_path / 'dist'
    root.mkdir()
    wheel = root / 'githead-2.0.3-py3-none-any.whl'
    wheel.touch()
    source = root / 'githead-2.0.3.tar.gz'
    source.touch()
    if bad == 'producer':
        root.rename(tmp_path / 'other')
    elif bad == 'source':
        source.unlink()
    elif bad == 'extra':
        (root / '.hidden').touch()
    elif bad == 'version':
        wheel.rename(root / 'githead-2.0.30-py3-none-any.whl')
    elif bad == 'package':
        source.rename(root / 'githead_extra-2.0.3.tar.gz')
    elif bad == 'link':
        source.unlink()
        source.symlink_to(wheel)
    else:
        wheel.unlink()
        wheel.mkdir()
    with pytest.raises(ValueError, match='input'):
        stage('githead', '2.0.3', _builds('githead'), root, dest)
    assert not dest.exists()
