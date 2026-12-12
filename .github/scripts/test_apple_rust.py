"""Check that wheel selection, compiler evidence and the linked object agree."""

import json
from pathlib import Path

import apple_rust
import pytest
from apple_rust import Cell


@pytest.fixture
def stable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Cell:
    monkeypatch.setenv('APPLE_DIR', str(tmp_path))
    monkeypatch.setenv('APPLE_ABIS', '["cp315t"]')
    monkeypatch.setenv('APPLE_TARGET', 'aarch64-apple-darwin')
    monkeypatch.setenv('PACKAGE', 'sample')
    monkeypatch.setenv(
        'MATURIN_PEP517_ARGS',
        '--profile release-dist --locked --features pyo3/abi3t-py315',
    )
    monkeypatch.setenv('CIBUILDWHEEL_BUILD_IDENTIFIER', 'cp315t-macosx_arm64')
    monkeypatch.setenv('RUNNER_OS', 'macOS')
    monkeypatch.setattr(
        Cell, 'identity', lambda self: {'features': list(self.features)}
    )
    cell = Cell.from_env()
    obj = tmp_path / 'cp315t.o'
    obj.write_bytes(b'producer')
    config = ['Py_3_15', 'Py_GIL_DISABLED', 'Py_LIMITED_API']
    manifest = tmp_path / 'manifest.json'
    manifest.write_text(
        json.dumps({
            'cell': cell.identity(),
            'objects': {'cp315t': {'sha256': apple_rust.digest(obj), 'cfg': config}},
        })
    )
    monkeypatch.setenv('APPLE_MANIFEST_SHA256', apple_rust.digest(manifest))
    return cell


def test_exact_interpreter_cannot_consume_stable_object(
    stable: Cell, monkeypatch: pytest.MonkeyPatch
) -> None:
    stable.manifest()
    monkeypatch.setenv('MATURIN_PEP517_ARGS', '--profile release-dist --locked')
    with pytest.raises(ValueError, match='plans differ'):
        Cell.from_env().manifest()
    monkeypatch.setenv('MATURIN_PEP517_ARGS', '--profile release --locked')
    with pytest.raises(ValueError, match='release-dist'):
        Cell.from_env()
    monkeypatch.setenv('APPLE_MANIFEST_SHA256', 'wrong')
    with pytest.raises(ValueError, match='digest mismatch'):
        stable.manifest()


def test_interpreter_evidence_is_required(
    stable: Cell, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('CARGO_CRATE_NAME', 'pyo3_ffi')
    args = ['rustc', '--cfg', 'Py_3_15', '--cfg', 'Py_GIL_DISABLED']
    with pytest.raises(ValueError, match='wrong PyO3'):
        apple_rust.rustc(stable, args)
    with pytest.raises(ValueError, match='flags differ'):
        apple_rust.rustc(stable, [*args, '--cfg', 'Py_LIMITED_API', '--cfg', 'other'])
    monkeypatch.setenv('CIBUILDWHEEL_BUILD_IDENTIFIER', 'cp315t-macosx_x86_64')
    with pytest.raises(ValueError, match='Unplanned'):
        apple_rust.rustc(stable, args)


def test_link_requires_actual_object_and_configuration(
    stable: Cell, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('CARGO_CRATE_NAME', '_lib')
    args = [
        'rustc',
        '--crate-type',
        'cdylib',
        '-C',
        'lto=fat',
        '-C',
        'codegen-units=1',
        '-C',
        'opt-level=3',
    ]
    with pytest.raises(ValueError, match='missing or mismatched'):
        apple_rust.rustc(stable, args)
    (stable.directory / 'target').mkdir()
    (stable.directory / 'target/cp315t.cfg').touch()
    (stable.directory / 'cp315t.o').write_bytes(b'changed')
    with pytest.raises(ValueError, match='missing or mismatched'):
        apple_rust.rustc(stable, args)


def test_apple_native_configuration_follows_only_target_builds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = 'aarch64-apple-darwin'
    manifest = tmp_path / 'Cargo.toml'
    manifest.write_text('[package]\nname="aws-lc-sys"\nlinks="aws_lc_0_47_0"\n')
    unit = {
        'mode': 'run-custom-build',
        'platform': target,
        'target': {'src_path': str(tmp_path / 'builder/main.rs')},
        'pkg_id': 'example',
        'features': ['prebuilt-nasm'],
        'dependencies': [],
    }
    graph = {'version': 1, 'units': [unit, dict(unit, platform=None, features=['ssl'])]}
    monkeypatch.setattr(
        apple_rust.subprocess, 'check_output', lambda _cmd: json.dumps(graph)
    )
    cfg = apple_rust.native_overrides(['cargo', 'rustc'], target, tmp_path)
    assert 'rustc-cfg = ["universal"]' in cfg.read_text()
    unit['features'] = ['ssl']
    with pytest.raises(ValueError, match='Unreviewed Apple native build'):
        apple_rust.native_overrides(['cargo', 'rustc'], target, tmp_path)
    manifest.write_text('[package]\nname="new-sys"\nlinks="extra"\n')
    with pytest.raises(ValueError, match='Unreviewed Apple native build'):
        apple_rust.native_overrides(['cargo', 'rustc'], target, tmp_path)


@pytest.mark.parametrize(
    ('link', 'name', 'features'),
    [
        ('z', 'libz-sys', ['static', 'stock-zlib']),
        ('mimalloc', 'mimalloc-sys', ['default', 'local_dynamic_tls']),
    ],
)
def test_link_only_overrides_require_reviewed_package_and_features(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    link: str,
    name: str,
    features: list[str],
) -> None:
    target = 'aarch64-apple-darwin'
    manifest = tmp_path / 'Cargo.toml'
    unit = {
        'mode': 'run-custom-build',
        'platform': target,
        'target': {'src_path': str(tmp_path / 'build.rs')},
        'pkg_id': 'example',
        'features': features,
        'dependencies': [],
    }
    graph = {'version': 1, 'units': [unit]}
    monkeypatch.setattr(
        apple_rust.subprocess, 'check_output', lambda _cmd: json.dumps(graph)
    )
    manifest.write_text(f'[package]\nname="{name}"\nlinks="{link}"\n')
    cfg = apple_rust.native_overrides(['cargo', 'rustc'], target, tmp_path)
    assert 'rustc-link-lib = []' in cfg.read_text()
    unit['features'] = [*features, 'extra']
    with pytest.raises(ValueError, match='Unreviewed Apple native build'):
        apple_rust.native_overrides(['cargo', 'rustc'], target, tmp_path)
    unit['features'] = features
    manifest.write_text(f'[package]\nname="replacement"\nlinks="{link}"\n')
    with pytest.raises(ValueError, match='Unreviewed Apple native build'):
        apple_rust.native_overrides(['cargo', 'rustc'], target, tmp_path)


def test_script_helper_not_metadata_is_native_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = 'aarch64-apple-darwin'
    (tmp_path / 'Cargo.toml').write_text('[package]\nname="consumer"\n')
    unit = {
        'mode': 'run-custom-build',
        'platform': target,
        'target': {'src_path': str(tmp_path / 'build.rs')},
        'pkg_id': 'example',
        'features': [],
        'dependencies': [{'index': 1}],
    }
    script = {
        'mode': 'build',
        'platform': None,
        'target': {'name': 'build-script-build'},
        'dependencies': [{'index': 2, 'extern_crate_name': 'helper'}],
    }
    helper = dict(script, target={'name': 'helper'}, dependencies=[{'index': 3}])
    tool = dict(script, target={'name': 'cc'}, dependencies=[])
    graph = {'version': 1, 'units': [unit, script, helper, tool]}
    monkeypatch.setattr(
        apple_rust.subprocess, 'check_output', lambda _cmd: json.dumps(graph)
    )
    with pytest.raises(ValueError, match='Unreviewed Apple native build'):
        apple_rust.native_overrides(['cargo', 'rustc'], target, tmp_path)
    script['mode'] = 'run-custom-build'
    apple_rust.native_overrides(['cargo', 'rustc'], target, tmp_path)
