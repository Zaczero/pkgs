"""Offline unit and contract tests for .github/scripts CI planning and routing."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))

import ci_lib  # ruff: ignore[module-import-not-at-top-of-file]
import plan  # ruff: ignore[module-import-not-at-top-of-file]

FAKE_UV_CATALOG: list[dict[str, Any]] = [
    *[
        {
            'implementation': 'cpython',
            'version': f'3.{minor}.1',
            'os': os_name,
            'variant': 'default',
        }
        for minor in (10, 11, 12, 13, 14, 15)
        for os_name in ('linux', 'macos', 'windows')
    ],
    *[
        {
            'implementation': 'cpython',
            'version': f'3.{minor}.1',
            'os': os_name,
            'variant': 'freethreaded',
        }
        for minor in (14, 15)
        for os_name in ('linux', 'macos', 'windows')
    ],
]


@pytest.fixture(autouse=True)
def _repo_cwd_and_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(REPO_ROOT)
    plan.resolve_rust_channel.cache_clear()
    ci_lib.submodule_consumers.cache_clear()
    monkeypatch.setattr(
        plan,
        'resolve_rust_channel',
        lambda channel: 'nightly-2026-12-08' if channel == 'nightly' else channel,
    )


def test_catalog_separates_python_standalone_rust_and_indirect_native() -> None:
    python_pkgs = set(ci_lib.list_packages('python'))
    rust_pkgs = set(ci_lib.list_packages('rust'))
    test_pkgs = set(ci_lib.list_packages('test'))
    release_pkgs = set(ci_lib.list_packages('release'))

    assert {'fast', 'wkb', 'pyo3-extra'} <= rust_pkgs
    assert all('/' not in pkg for pkg in rust_pkgs)
    assert all('/' not in pkg for pkg in test_pkgs)
    assert test_pkgs == python_pkgs | rust_pkgs
    assert release_pkgs <= python_pkgs
    assert not (python_pkgs & rust_pkgs)


def test_pyo3_extra_marks_needs_python_while_fast_and_wkb_do_not() -> None:
    assert ci_lib.package_info('pyo3-extra')['needs-python'] is True
    assert ci_lib.package_info('fast')['needs-python'] is False
    assert ci_lib.package_info('wkb')['needs-python'] is False


def test_pure_rust_routing_and_indirect_native_propagation() -> None:
    assert ci_lib.route_paths(['fast/src/main.rs']) == ['fast']

    wkb_routed = ci_lib.route_paths(['wkb/src/lib.rs'])
    assert 'wkb' in wkb_routed
    assert 'gometry' in wkb_routed
    assert 'gres' in wkb_routed

    native_routed = ci_lib.route_paths(['native/spherical-sys/src/lib.rs'])
    assert 'native/spherical-sys' not in native_routed
    assert 'gometry' in native_routed
    assert 'gres' in native_routed


def test_path_classification_and_codeql_languages_stay_in_sync() -> None:
    assert ci_lib.classify_paths(['pyproject.toml'])['python'] is True
    assert ci_lib.classify_paths(['vendor/pyo3/src/lib.rs'])['rust'] is True
    assert ci_lib.classify_paths(['gometry/docs/index.md']) == {
        'python': False,
        'rust': False,
        'tooling': True,
    }

    assert ci_lib.codeql_languages_for_paths(['pyproject.toml']) == ['python']
    assert ci_lib.codeql_languages_for_paths(['vendor/pyo3/src/lib.rs']) == ['rust']
    assert ci_lib.codeql_languages_for_paths(['.github/codeql.yaml']) == list(
        ci_lib.CODEQL_LANGUAGES
    )
    assert ci_lib.codeql_languages_for_paths(['gometry/docs/index.md']) == []


def test_plan_ci_handles_pure_rust_crate_without_dropping_it() -> None:
    outputs = plan.plan_ci(
        selected_packages=['fast'],
        ref='refs/heads/main',
        full_wheel_matrix=False,
        lint_python=False,
        lint_rust=True,
        check_tooling=False,
        catalog=FAKE_UV_CATALOG,
    )
    assert json.loads(outputs['packages']) == ['fast']
    assert json.loads(outputs['rust-checks']) == [{'package': 'fast', 'crate': 'fast'}]
    plans = json.loads(outputs['plans'])
    assert plans['fast']['meta']['type'] == 'rust'
    assert plans['fast']['meta']['needs-python'] is False
    assert plans['fast']['rust-test-runners'] == ['ubuntu-26.04', 'ubuntu-26.04-arm']


def test_plan_ci_emits_lean_flat_build_and_batch_lists() -> None:
    outputs = plan.plan_ci(
        selected_packages=['gometry'],
        ref='refs/tags/gometry/2.1.1',
        full_wheel_matrix=True,
        lint_python=True,
        lint_rust=True,
        check_tooling=True,
        release_package='gometry',
        catalog=FAKE_UV_CATALOG,
    )
    plans = json.loads(outputs['plans'])
    gometry = plans['gometry']
    assert set(gometry) == {'meta', 'builds'}
    assert 'builds' not in gometry['meta']
    assert 'tests' not in gometry['meta']
    assert len(json.dumps(gometry['meta'])) < len(json.dumps(gometry)) // 4
    assert isinstance(gometry['builds'], list) and gometry['builds']
    for build in gometry['builds']:
        assert isinstance(build['name'], str) and build['name']
        assert isinstance(build['tests'], list)
        for batch in build['tests']:
            assert isinstance(batch['name'], str) and batch['name']


def test_plan_ci_docs_only_skips_uv_and_rust_queries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _unexpected(*_args: object, **_kwargs: object) -> Any:
        raise AssertionError('should not query external catalogs on empty selection')

    monkeypatch.setattr(plan, 'load_uv_catalog', _unexpected)
    monkeypatch.setattr(plan, 'rust_toolchain_channel', _unexpected)

    outputs = plan.plan_ci(
        selected_packages=[],
        ref='refs/heads/main',
        full_wheel_matrix=False,
        lint_python=False,
        lint_rust=False,
        check_tooling=True,
    )
    assert json.loads(outputs['packages']) == []
    assert not outputs['primary-python']
    assert not outputs['rust-toolchain']


def test_plan_nightly_change_gating_and_daily_audit() -> None:
    # Unchanged HEAD == last green scheduled nightly -> audit only.
    unchanged = plan.plan_nightly(changed_paths=[], catalog=FAKE_UV_CATALOG)
    assert json.loads(unchanged['codeql-languages']) == []
    assert json.loads(unchanged['asan-packages']) == []
    assert json.loads(unchanged['kani-checks']) == []
    assert json.loads(unchanged['typing-packages']) == []
    assert json.loads(unchanged['audit-python-packages']) == ci_lib.list_packages(
        'python'
    )

    # CodeQL-only change -> only CodeQL(rust) + audit.
    codeql_only = plan.plan_nightly(
        changed_paths=['.github/codeql/rust/PendingPythonError.ql'],
        catalog=FAKE_UV_CATALOG,
    )
    assert json.loads(codeql_only['codeql-languages']) == ['rust']
    assert json.loads(codeql_only['asan-packages']) == []
    assert json.loads(codeql_only['kani-checks']) == []
    assert json.loads(codeql_only['typing-packages']) == []

    # Single crate change -> scoped packages only (plus consumers).
    gometry_only = plan.plan_nightly(
        changed_paths=['gometry/src/lib.rs'], catalog=FAKE_UV_CATALOG
    )
    assert json.loads(gometry_only['codeql-languages']) == ['rust']
    asan_pkgs = {item['package'] for item in json.loads(gometry_only['asan-packages'])}
    assert asan_pkgs == {'gometry', 'gres'}

    # pyo3-extra ASan carries needs-python=True so libpython & detect_leaks=0 engage.
    extra_only = plan.plan_nightly(
        changed_paths=['pyo3-extra/src/lib.rs'], catalog=FAKE_UV_CATALOG
    )
    asan_by_pkg = {
        item['package']: item for item in json.loads(extra_only['asan-packages'])
    }
    assert asan_by_pkg['pyo3-extra']['needs-python'] is True


def test_release_workflow_choices_match_release_packages() -> None:
    release_yaml = yaml.safe_load(
        (REPO_ROOT / '.github/workflows/release.yaml').read_text(encoding='utf-8')
    )
    triggers = release_yaml.get('on', release_yaml.get(True))
    options = triggers['workflow_dispatch']['inputs']['package']['options']
    assert options == ci_lib.list_packages('release')
