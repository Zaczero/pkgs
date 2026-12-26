"""Offline unit and contract tests for .github/scripts CI planning and routing."""

from __future__ import annotations

import io
import json
import os
import runpy
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path
from typing import Any

import pytest
import yaml
from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_distributions
import ci_lib
import distribution_metadata
import package_version
import plan
import standalone_cargo
import test_python
import test_python_batch

REPO_ROOT = Path(__file__).resolve().parents[2]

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


def test_release_changelog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    path = Path('CHANGELOG.md')
    with pytest.raises(SystemExit, match=r'CHANGELOG\.md'):
        package_version.changelog_releases()
    path.write_text(
        '# Changelog\n\n[githead](#githead) ·\n[retired-package](#retired-package)\n\n'
        '## retired-package\n\n### retired-package 1.0.0\n\n* Added `--version`.\n'
        '## githead\n\n### githead 2.0.10\n \n  - Fixed a pip error when\n'
        '    unpacking an archive. Wheel installs were unaffected.  \n\t\n'
        '### githead 2.0.9\n\nDraft-07 schemas are accepted.\n\n'
        '```md\n### githead 1.0.0\n- [TODO]\n```\n\n    ## example\n',
        encoding='utf-8',
    )
    assert package_version.changelog_releases() == {
        'githead 2.0.10': '  - Fixed a pip error when\n'
        '    unpacking an archive. Wheel installs were unaffected.  ',
        'githead 2.0.9': 'Draft-07 schemas are accepted.\n\n'
        '```md\n### githead 1.0.0\n- [TODO]\n```\n\n    ## example',
        'retired-package 1.0.0': '* Added `--version`.',
    }
    with pytest.raises(SystemExit, match=r'add ### githead 1\.0\.0'):
        package_version.require_changelog_entry('githead', '1.0.0')


def test_release_body_from_repository_changelog() -> None:
    assert package_version.require_changelog_entry('githead', '2.0.3') == (
        '- Fixed a `pip` error when unpacking source distributions. '
        'Wheel installs were unaffected.'
    )
    body = package_version.release_notes('gometry', '2.3.1', 'owner/pkgs', 'abc123')
    assert (
        '[MLT cache upgrade guide](https://github.com/owner/pkgs/blob/abc123/'
        'gometry/docs/ecosystem/vector-tiles.md#upgrading-an-mlt-cache)' in body
    )


def test_release_notes_pin_only_repository_links(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    unchanged = (
        '[site](https://example.org) [email](mailto:a@example.org) [cdn](//example.org)\n'
        '`[code](example.md)` and ``[code `x`](example.md)`` and \\[escaped](example.md)\n'
        '\n    [indented](example.md)\n\n~~~md\n[fenced](example.md)\n~~~'
    )
    Path('CHANGELOG.md').write_text(
        '# Changelog\n\n[pkg](#pkg)\n\n## pkg\n\n### pkg 1.0.0\n\n'
        '- [Guide](./docs/start.md#install) and [history](#pkg).  \n'
        f'{unchanged}\n',
        encoding='utf-8',
    )
    base = 'https://github.com/owner/repo/blob/abc123'
    assert package_version.release_notes('pkg', '1.0.0', 'owner/repo', 'abc123') == (
        f'- [Guide]({base}/docs/start.md#install) and [history]({base}/CHANGELOG.md#pkg).  \n'
        f'{unchanged}'
    )


@pytest.mark.parametrize(
    ('body', 'message'),
    [
        ('', 'missing releases'),
        ('## Unreleased\n- Pending changes.', 'expected ## package'),
        (
            '## unreleased\n### unreleased 1.0.0\n- Pending changes.',
            'expected ## package',
        ),
        (
            '## sizestr\n### sizestr 2.0.3 (draft)\n- Pending changes.',
            'without dates or drafts',
        ),
        (
            '## sizestr\n### sizestr 2.0.3 - 2026-01-03\n- Corrected rounding.',
            'without dates or drafts',
        ),
        (
            '## sizestr\n### sizestr 2.0.3, githead 2.0.3\n- Fixed source installs.',
            'without dates or drafts',
        ),
        (
            '## sizestr\n```md\n### sizestr 2.0.3\n- Not a release.\n```',
            'missing releases for sizestr',
        ),
        (
            '## sizestr\n### githead 2.0.3\n- Fixed source installs.',
            'does not match package sizestr',
        ),
        ('## sizestr\n### sizestr 2.0.3\n- <!-- write me -->', 'user-facing change'),
        ('## sizestr\n### sizestr 2.0.3\n- **TODO**', 'user-facing change'),
        ('## sizestr\n### sizestr 2.0.3\n- [TODO]', 'user-facing change'),
        (
            '## sizestr\n### sizestr 2.0.3\n* Draft: pending more work.',
            'user-facing change',
        ),
        (
            '## sizestr\n### sizestr 2.0.3\n- Fixed imports.\n- [ ] Write notes.',
            'user-facing change',
        ),
        (
            '## sizestr\n### sizestr 2.0.3\n- Fixed imports.\n~~~md\n## sizestr',
            'unclosed code fence',
        ),
        ('## sizestr\n### sizestr 2.0.3\n- ...', 'user-facing change'),
        (
            '## sizestr\n### sizestr 2.0.3\n\n### sizestr 2.0.2\n- Fixed rounding.',
            'missing release notes for sizestr 2.0.3',
        ),
        ('## sizestr\n### sizestr 2.0.3', 'missing release notes for sizestr 2.0.3'),
        ('## sizestr\n- Fixed rounding.', 'expected a release heading'),
        ('## sizestr', 'missing releases for sizestr'),
        (
            '## sizestr\n### sizestr 2.0.3\n- Fixed imports.\n### sizestr 2.0.3\n- Fixed installs.',
            'duplicate release sizestr 2.0.3',
        ),
        (
            '## sizestr\n### sizestr 2.0.9\n- Fixed imports.\n### sizestr 2.0.10\n- Fixed installs.',
            'newest first',
        ),
        (
            '## sizestr\n### sizestr 2.0.3\n- Fixed imports.\n## sizestr\n### sizestr 2.0.2\n- Fixed installs.',
            'duplicate package sizestr',
        ),
    ],
)
def test_invalid_changelog(
    body: str, message: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path('CHANGELOG.md').write_text(
        f'# Changelog\n\n[sizestr](#sizestr)\n\n{body}\n', encoding='utf-8'
    )
    with pytest.raises(SystemExit, match=rf'CHANGELOG\.md:\d+: .*{message}'):
        package_version.changelog_releases()


@pytest.mark.parametrize(
    'index',
    [
        '',
        '[githead](#githead)',
        '[githead](#githead) · [sizestr](#sizestr) · [sizestr](#sizestr)',
        '[githead](#githead) · [sizestr](#other)',
        '[sizestr](#githead) · [githead](#sizestr)',
    ],
)
def test_invalid_changelog_index(
    index: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path('CHANGELOG.md').write_text(
        f'# Changelog\n\n{index}\n\n'
        '## githead\n### githead 2.0.3\n- Fixed source installs.\n\n'
        '## sizestr\n### sizestr 2.0.3\n- Fixed rounding.\n',
        encoding='utf-8',
    )
    with pytest.raises(SystemExit, match=r'CHANGELOG\.md:\d+: .*package index'):
        package_version.changelog_releases()


def test_changelog_checks_release_prep_and_tag_ci(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = 'sizestr'
    version = ci_lib.package_info(package)['version']
    (tmp_path / package / package).mkdir(parents=True)
    (tmp_path / package / 'pyproject.toml').write_bytes(
        Path(f'{package}/pyproject.toml').read_bytes()
    )
    (tmp_path / package / package / '__init__.py').write_text(
        f'__version__ = "{version}"\n'
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv('GITHUB_REF', f'refs/tags/{package}/{version}')
    monkeypatch.setenv('EVENT_NAME', 'workflow_dispatch')
    script = REPO_ROOT / '.github/scripts/package_version.py'
    check = [sys.executable, str(script), 'check-changelog', package, version]
    path = Path('CHANGELOG.md')
    # Release prep runs before the bump. Neither another package's exact version
    # nor a longer version starting with these digits covers the tagged release.
    next_version = f'{version}0'
    path.write_text(
        f'# Changelog\n\n[githead](#githead) · [{package}](#{package})\n\n'
        f'## githead\n\n### githead {version}\n\n- Fixed source installs.\n\n'
        f'## {package}\n\n### {package} {next_version}\n\n- Fixed source installs.\n',
        encoding='utf-8',
    )
    subprocess.run([*check[:-1], next_version], check=True)
    result = subprocess.run(check, capture_output=True, text=True, check=False)
    assert result.returncode and f'### {package} {version}' in result.stderr
    with pytest.raises(SystemExit, match=f'### {package} {version}'):
        plan._resolve_ci_selection()
    path.write_text(
        f'# Changelog\n\n[{package}](#{package})\n\n'
        f'## {package}\n\n### {package} {version}\n\n- Fixed source installs.\n',
        encoding='utf-8',
    )
    subprocess.run(check, check=True)
    assert plan._resolve_ci_selection().release_package == package


def test_changelog_only_push_checks_structure_without_builds(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv('GITHUB_REF', 'refs/heads/main')
    monkeypatch.setenv('EVENT_NAME', 'push')
    monkeypatch.setattr(plan, '_ensure_commit', lambda _sha: True)
    monkeypatch.setattr(plan, '_git_changed_paths', lambda *_args: ['CHANGELOG.md'])
    assert plan._resolve_ci_selection() == plan.CiSelection(
        [], lint_python=False, lint_rust=False, check_tooling=False
    )
    monkeypatch.setattr(plan, 'list_packages', lambda _kind: [])
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit, match=r'CHANGELOG\.md is missing'):
        plan._resolve_ci_selection()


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


def test_rjai_services_are_checked_locally() -> None:
    paths = ['rjai/web/bun.lock', 'rjai/playground/tsconfig.json', 'rjai/web/test.py']
    assert not any(ci_lib.classify_paths(paths).values())
    assert ci_lib.route_paths(paths) == []
    assert plan.select_nightly_targets(ci_lib.list_packages('test'), paths) == (
        [],
        set(),
        set(),
        set(),
    )


def test_rjai_checks_do_not_schedule_unrelated_crates_or_wheels() -> None:
    paths = ['rjai/crates/jai_driver/src/lib.rs', 'rjai/web/page.ts']
    assert ci_lib.route_paths(paths) == []
    assert ci_lib.classify_paths(paths) == {
        'rjai': True,
        'python': False,
        'rust': False,
        'tooling': False,
    }
    assert ci_lib.route_paths([*paths, 'fast/src/main.rs']) == ['fast']
    assert ci_lib.classify_paths([*paths, 'fast/src/main.rs'])['rust']
    assert ci_lib.classify_paths(['rjai/tools/stage_dist.py'])['python']
    assert ci_lib.classify_paths(['rustfmt.toml'])['rjai']
    assert ci_lib.classify_paths(['.cargo/config.toml'])['rjai']
    assert ci_lib.classify_paths(['.github/workflows/ci.yaml'])['rjai']
    for workflow in (
        '.github/workflows/rjai.yaml',
        '.github/workflows/rjai-candidates.yaml',
    ):
        flags = ci_lib.classify_paths([workflow])
        assert flags['tooling'] and flags['rjai'] and not flags['rust']
        assert ci_lib.route_paths([workflow]) == []
        assert ci_lib.route_paths([workflow, 'githead/src/lib.py']) == ['githead']
    assert plan.select_nightly_targets(ci_lib.list_packages('test'), paths) == (
        ['rust'],
        set(),
        set(),
        set(),
    )


@pytest.mark.parametrize(
    ('path', 'language'),
    [
        ('rjai/Cargo.lock', 'rust'),
        ('rjai/rust-toolchain.toml', 'rust'),
        ('rjai/.cargo/config.toml', 'rust'),
        ('rjai/clippy.toml', 'rust'),
        ('rjai/crates/jai_driver/Cargo.toml', 'rust'),
        (
            'rjai/crates/jai_driver_test_support/src/native/wasm_browser.html',
            'javascript-typescript',
        ),
        ('rjai/modules/GL/generate.py', 'python'),
        ('.github/workflows/rjai.yaml', 'actions'),
    ],
)
def test_rjai_codeql_inputs_do_not_schedule_package_checks(
    path: str, language: str
) -> None:
    assert plan.select_nightly_targets(ci_lib.list_packages('test'), [path]) == (
        [language],
        set(),
        set(),
        set(),
    )


def test_rjai_unicode_path_in_pr(monkeypatch: pytest.MonkeyPatch) -> None:
    def diff(args: list[str]) -> bytes:
        assert '-z' in args
        return 'rjai/modules/d3d_compiler/tests/色 🟢.hlsl\0'.encode()

    monkeypatch.setenv('GITHUB_REF', 'refs/pull/42/merge')
    monkeypatch.setenv('EVENT_NAME', 'pull_request')
    monkeypatch.setattr(plan, '_git_commit_exists', lambda _rev: True)
    monkeypatch.setattr(subprocess, 'check_output', diff)
    assert plan._resolve_ci_selection() == plan.CiSelection(
        [], lint_python=False, lint_rust=False, check_tooling=False, check_rjai=True
    )


def test_rjai_dispatch_only_runs_its_checks(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv('EVENT_NAME', 'workflow_dispatch')
    monkeypatch.setenv('GITHUB_REF', 'refs/heads/main')
    monkeypatch.setenv('DISPATCH_PACKAGE', 'rjai')
    monkeypatch.delenv('GITHUB_OUTPUT', raising=False)
    plan.run_ci()
    outputs = dict(line.split('=', 1) for line in capsys.readouterr().out.splitlines())
    assert outputs['check-rjai'] == 'true'
    assert outputs['lint-python'] == 'true'
    assert outputs['packages'] == outputs['rust-checks'] == '[]'
    assert not outputs['release-package']


def test_rjai_is_not_a_wheel_or_a_python_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert 'rjai' not in ci_lib.list_packages('test')
    monkeypatch.setenv('EVENT_NAME', 'workflow_dispatch')
    monkeypatch.setenv('GITHUB_REF', 'refs/heads/main')
    monkeypatch.setenv('DISPATCH_PACKAGE', '')
    assert plan._resolve_ci_selection().check_rjai
    monkeypatch.setenv('DISPATCH_PACKAGE', 'fast')
    assert not plan._resolve_ci_selection().check_rjai
    monkeypatch.setenv('GITHUB_REF', 'refs/tags/rjai/1.0.0')
    with pytest.raises(SystemExit, match='not a release package'):
        plan._resolve_ci_selection()


def test_route_vendored_markdown_compiled_by_rust() -> None:
    # Both files are read with include_str! even though their suffix is .md.
    for crate, name in [
        ('vendor/pyo3/pyo3', 'guide/pyclass-parameters.md'),
        ('vendor/rust-numpy', 'README.md'),
    ]:
        affected = ci_lib.route_paths([f'{crate}/{name}'])
        assert 'gometry' in affected
        assert affected == ci_lib.route_paths([f'{crate}/src/lib.rs'])
    assert ci_lib.route_paths(['h2corn/docs/configuration.md']) == []


def test_path_classification_and_codeql_languages_stay_in_sync() -> None:
    assert ci_lib.classify_paths(['pyproject.toml'])['python'] is True
    assert ci_lib.classify_paths(['gres/pyproject.toml'])['tooling'] is True
    assert ci_lib.classify_paths(['vendor/pyo3/src/lib.rs'])['rust'] is True
    assert ci_lib.classify_paths(['gometry/docs/index.md']) == {
        'rjai': False,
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


def test_plan_ci_routes_batch_names_to_tests() -> None:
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
        assert build['batch-names'] == list(build['tests'])
        for name in build['batch-names']:
            assert name and build['tests'][name]['name'] == name


def test_python_batch_name_omits_the_build_platform() -> None:
    info = ci_lib.package_info('githead')
    package_plan = plan.resolve_matrix('githead', catalog=FAKE_UV_CATALOG)
    (build,) = package_plan['builds']
    batches = {batch['os']: batch for batch in build['tests']}
    linux = batches[plan.LINUX_TEST_RUNNER]
    assert linux['name'] == ', '.join(t['python-version'] for t in linux['runtimes'])

    windows = batches[plan.WINDOWS_TEST_RUNNER]
    assert windows['name'] == f'{package_plan["meta"]["primary-python"]}, windows-x64'

    (validation_build,) = plan.validation_builds(info, package_plan, {})
    (validation_batch,) = validation_build['tests']
    assert len(validation_batch['runtimes']) < len(linux['runtimes'])
    assert validation_batch['name'] == ', '.join(
        t['python-version'] for t in validation_batch['runtimes']
    )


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


def test_private_projects_are_testable_but_not_releasable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path('example').mkdir()
    Path('example/pyproject.toml').write_text(
        '[project]\nname="example"\ndynamic=["version"]\n'
        'classifiers=["Private :: Do Not Upload"]\n'
        '[tool.hatch.version]\npath="example/__init__.py"\n'
    )
    Path('example/example').mkdir()
    Path('example/example/__init__.py').write_text('__version__ = "1.0.0"\n')
    assert ci_lib.list_packages('python') == ['example']
    assert not ci_lib.package_info('example')['publishable']
    with pytest.raises(SystemExit, match='not a release package'):
        package_version.require_release_package('example')


def test_release_workflow_choices_match_release_packages() -> None:
    release_yaml = yaml.safe_load(
        (REPO_ROOT / '.github/workflows/release.yaml').read_text(encoding='utf-8')
    )
    triggers = release_yaml.get('on', release_yaml.get(True))
    options = triggers['workflow_dispatch']['inputs']['package']['options']
    assert options == ci_lib.list_packages('release')


def test_published_requirements_leave_newer_versions_eligible() -> None:
    # Only exempt a specific upper bound with a regression for the known break.
    caps = []
    for package in ci_lib.list_packages('release'):
        project = ci_lib.load_toml(Path(package) / 'pyproject.toml')['project']
        requirements = [('Python', SpecifierSet(project.get('requires-python', '')))]
        extras = project.get('optional-dependencies', {})
        for deps in (project.get('dependencies', []), *extras.values()):
            requirements.extend(
                (req.name, req.specifier) for req in map(Requirement, deps)
            )
        for name, specifiers in requirements:
            caps.extend(
                f'{package}: {name}{spec}'
                for spec in specifiers
                if spec.operator not in {'>=', '>', '!='}
            )
    assert not caps, f'Published requirements block newer releases: {caps}'


def test_gres_cargo_and_wheel_paths_omit_libtiff_but_source_uv_keeps_it() -> None:
    plan_data = plan.plan_ci(
        selected_packages=['gres'],
        ref='refs/heads/main',
        full_wheel_matrix=False,
        lint_python=True,
        lint_rust=True,
        check_tooling=False,
        catalog=FAKE_UV_CATALOG,
    )
    assert json.loads(plan_data['rust-checks']) == [
        {'package': 'gres', 'crate': 'gres'}
    ]
    assert plan_data['rust-cargo-submodules'] == 'false'
    assert json.loads(plan_data['providers']) == ['gometry']
    plans = json.loads(plan_data['plans'])
    gometry = plans['gometry']['meta']
    gres = plans['gres']['meta']
    assert gometry['cargo-submodules'] is True
    assert gometry['wheel-test-submodules'] is True
    assert gres['cargo-submodules'] is False
    assert gres['wheel-test-submodules'] is False
    assert gres['wheel-provider'] == 'gometry'
    assert gres['source-uv-submodules'] is True

    nightly = plan.plan_nightly(
        changed_paths=None, package_filter='gres', catalog=FAKE_UV_CATALOG
    )
    (asan,) = json.loads(nightly['asan-packages'])
    assert asan['package'] == 'gres'
    assert asan['submodules'] is True


@pytest.mark.parametrize('package', ['gres', 'gometry'])
def test_apple_rust_matches_release_wheel_cells(package: str) -> None:
    def builds(ref: str) -> dict[str, Any]:
        outputs = plan.plan_ci(
            selected_packages=[package],
            ref=ref,
            full_wheel_matrix=True,
            lint_python=True,
            lint_rust=True,
            check_tooling=True,
            release_package=package if ref.startswith('refs/tags/') else '',
            catalog=FAKE_UV_CATALOG,
        )
        return json.loads(outputs['plans'])

    tag = f'refs/tags/{package}/2.0.0'
    native = builds('refs/heads/main')
    for package_plan in native.values():
        for cell in package_plan['builds']:
            assert 'apple-target' not in cell

    interpreters = ['cp311', 'cp312', 'cp313', 'cp314', 'cp315', 'cp314t', 'cp315t']
    groups = (
        {abi: [abi] for abi in interpreters}
        if package == 'gometry'
        else {'optimized': interpreters}
    )
    groups['abi3t'] = ['cp315t']
    targets = {
        'macos-26-intel': 'x86_64-apple-darwin',
        'macos-26': 'aarch64-apple-darwin',
    }
    offloaded = builds(tag)
    expected = {(runner, abi) for runner in targets for abi in groups}
    for cell in offloaded[package]['builds']:
        runner, abi = cell['runner'], cell['abi']
        assert cell['wheel-abis'] == groups[abi]
        assert cell['cibw-build'].split() == [f'{tag}-*' for tag in groups[abi]]
        if runner in targets:
            expected.remove((runner, abi))
            assert cell.pop('apple-target') == targets[runner]
    assert not expected
    assert offloaded == native


def test_provider_only_builds_target_consumer_hosts_not_every_linux_libc() -> None:
    outputs = plan.plan_ci(
        selected_packages=['gres'],
        ref='refs/tags/gres/2.0.0',
        full_wheel_matrix=False,
        lint_python=True,
        lint_rust=True,
        check_tooling=True,
        release_package='gres',
        catalog=FAKE_UV_CATALOG,
    )
    plans = json.loads(outputs['plans'])
    provider = plans['gometry']
    assert provider['meta']['provider-only']
    expected = {
        (batch['os'], plan.cpython_abi(runtime['python-version']))
        for build in plans['gres']['builds']
        for batch in build['tests'].values()
        for runtime in batch['runtimes']
    }
    assert {(b['runner'], b['abi']) for b in provider['builds']} == expected
    assert {os for os, _ in expected} >= {
        plan.LINUX_TEST_RUNNER,
        'ubuntu-26.04-arm',
        plan.MACOS_TEST_RUNNER,
        plan.WINDOWS_TEST_RUNNER,
    }
    for build in provider['builds']:
        assert build['batch-names'] == []
        platform = 'manylinux_*' if build['runner'].startswith('ubuntu-') else '*'
        assert build['cibw-build'] == f'{build["abi"]}-{platform}'
    # The package under test still qualifies both glibc and musl distributions.
    assert all(
        b['cibw-build'].split() == [f'{abi}-*' for abi in b['wheel-abis']]
        for b in plans['gres']['builds']
        if b['runner'].startswith('ubuntu-')
    )


def test_typecheck_and_package_suites_have_one_linux_wheel_lane() -> None:
    assert ci_lib.route_paths(['gometry/tests/tooling/test_wheel_smoke.py']) == [
        'gometry',
        'gres',
    ]
    assert ci_lib.route_paths(['h2corn/tests/test_public_docs.py']) == ['h2corn']
    assert (
        ci_lib.route_paths(['h2corn/docs/configuration.md', 'gometry/README.md']) == []
    )

    for package, python, suite in (
        ('gometry', '3.14', 'tests/tooling'),
        ('h2corn', '3.15', 'tests/test_public_docs.py'),
    ):
        package_plan = plan.resolve_matrix(package, catalog=FAKE_UV_CATALOG)
        assert package_plan['meta']['test-once'] == [suite]
        (runtime,) = [
            runtime
            for build in package_plan['builds']
            for batch in build['tests']
            for runtime in batch['runtimes']
            if runtime['typecheck']
        ]
        assert runtime['os'] == plan.LINUX_TEST_RUNNER
        assert runtime['python-version'] == python
        assert runtime['freethreaded'] is False
    assert package_plan['meta']['typecheck-check'] == []
    assert ci_lib.package_info('gometry')['typecheck-check'] == [
        'python',
        'tools/check.py',
        '--ci-types',
    ]


def test_abi3t_producer_feature_and_smoke_share_the_floor() -> None:
    package_plan = plan.resolve_matrix('gometry', catalog=FAKE_UV_CATALOG)
    assert package_plan['meta']['sdist-staging'] is True
    (sdist,) = [build for build in package_plan['builds'] if build['sdist']]
    assert sdist['abi'] != 'abi3t'
    for build in package_plan['builds']:
        if build['abi'] == 'abi3t':
            major, minor = build['smoke-python'].split('.')
            assert build['cibw-build'] == f'cp{major}{minor}t-*'
            assert (
                build['maturin-features'] == f'--features pyo3/abi3t-py{major}{minor}'
            )
        else:
            assert not build['smoke-python']


def test_metadata_receipt_rejects_another_ref_and_changed_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    subprocess.run(['git', 'init', '--quiet'], cwd=tmp_path, check=True)
    subprocess.run(
        [
            'git',
            '-c',
            'user.name=CI fixture',
            '-c',
            'user.email=fixture@example.invalid',
            'commit',
            '--quiet',
            '--no-gpg-sign',
            '--allow-empty',
            '-m',
            'fixture',
        ],
        cwd=tmp_path,
        check=True,
    )
    package = tmp_path / 'gometry'
    package.mkdir()
    readme = package / 'README.md'
    readme.write_bytes(b'rendered\n')
    (package / 'LICENSE-MIT.md').write_bytes(b'license\n')
    monkeypatch.setenv('GITHUB_REF_NAME', 'gometry/1.0.0')
    distribution_metadata.write_receipt(package)
    assert distribution_metadata.read_verified_metadata(package, package) == {
        'README.md': b'rendered\n',
        'LICENSE-MIT.md': b'license\n',
    }

    monkeypatch.setenv('GITHUB_REF_NAME', 'gometry/other')
    with pytest.raises(ValueError, match='does not match producer'):
        distribution_metadata.read_verified_metadata(package, package)
    monkeypatch.setenv('GITHUB_REF_NAME', 'gometry/1.0.0')
    readme.write_bytes(b'changed\n')
    with pytest.raises(ValueError, match='hashes do not match'):
        distribution_metadata.read_verified_metadata(package, package)


def test_exact_maturin_pin_is_shared_and_rejects_group_drift(tmp_path: Path) -> None:
    tools = REPO_ROOT / 'gometry' / 'tools'
    common = runpy.run_path(str(tools / '_artifact_common.py'))
    project = ci_lib.load_toml(tools.parent / 'pyproject.toml')
    assert common['MATURIN_REQUIREMENT'] in project['build-system']['requires']
    assert common['MATURIN_REQUIREMENT'].endswith(f'=={common["MATURIN_VERSION"]}')
    (tmp_path / 'pyproject.toml').write_text(
        '[build-system]\nrequires = ["maturin==1.2.3"]\n'
        '[dependency-groups]\nfreethreaded = ["maturin==1.2.4"]\n'
    )
    with pytest.raises(AssertionError, match=r'freethreaded must use maturin==1\.2\.3'):
        common['_maturin_requirement'](tmp_path)


def test_wheel_pytest_selection_only_deselects_source_pyright(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv('TEST_ONCE', '["tests/tooling"]')
    monkeypatch.delenv('CI_PACKAGE_TYPECHECK', raising=False)
    monkeypatch.delenv('CI_TEST_ONCE', raising=False)
    assert test_python.pytest_selection() == ['--ignore=tests/tooling']
    monkeypatch.setenv('CI_PACKAGE_TYPECHECK', 'true')
    monkeypatch.setenv('CI_TEST_ONCE', 'true')
    assert test_python.pytest_selection() == [
        '--deselect=tests/test_stubs.py::test_pyo3stubs_gate[pyright]'
    ]


def test_typecheck_runs_the_package_contract_and_propagates_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    commands: list[list[str]] = []

    def run(command: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        commands.append(command)
        status = 1 if '--ci-types' in command else 0
        return subprocess.CompletedProcess(command, status)

    monkeypatch.setattr(
        subprocess, 'check_output', lambda *_args, **_kwargs: sys.executable
    )
    monkeypatch.setattr(subprocess, 'run', run)
    check = ci_lib.package_info('gometry')['typecheck-check']
    assert test_python_batch.check_installed_types('gometry', 'gometry', {}, check) == 1
    assert commands[-1] == [
        'uv',
        'run',
        '--no-sync',
        '--with',
        f'pyright=={ci_lib.PYRIGHT_VERSION}',
        *check,
    ]


@pytest.mark.parametrize('phase', ['pass', 'collection', 'test'])
def test_no_gil_guard_runs_inside_pytest(
    phase: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Use pytest's own installed wheel as the import witness; no Rust build is
    # needed to prove that a later import can change the observed GIL state.
    (tmp_path / 'pyproject.toml').write_text('[project]\nname = "pytest"\n')
    (tmp_path / 'conftest.py').write_text(
        'import sys\nsys._is_gil_enabled = lambda: False\n'
    )
    test = tmp_path / 'test_example.py'
    body = (
        '    sys._is_gil_enabled = lambda: True\n' if phase == 'test' else '    pass\n'
    )
    module = 'sys._is_gil_enabled = lambda: True\n' if phase == 'collection' else ''
    test.write_text(f'import sys\n{module}\ndef test_example():\n{body}')
    monkeypatch.setenv('IMPORT_NAME', 'pytest')
    monkeypatch.delenv('WHEEL_PROVIDER', raising=False)
    result = subprocess.run(
        [
            sys.executable,
            str(Path(test_python.__file__).resolve()),
            '--run-pytest',
            '-c',
            '/dev/null',
            '-p',
            'ci_pytest',
            '-p',
            'no:cacheprovider',
            str(test),
        ],
        cwd=tmp_path,
        env={**os.environ, 'PYTHONSAFEPATH': '1'},
        capture_output=True,
        text=True,
        check=False,
    )
    log = result.stdout + result.stderr
    if phase == 'pass':
        assert result.returncode == 0, log
    else:
        assert result.returncode != 0, log
        assert 'native free-threaded suite enabled the GIL' in log


@pytest.mark.parametrize('link', [None, tarfile.SYMTYPE, tarfile.LNKTYPE])
def test_source_archive_stands_alone(tmp_path: Path, link: bytes | None) -> None:
    path = tmp_path / 'example-1.tar.gz'
    with tarfile.open(path, 'w:gz') as archive:
        for name in ('PKG-INFO', 'pyproject.toml', 'src/example/__init__.py'):
            archive.addfile(tarfile.TarInfo(f'example-1/{name}'), io.BytesIO())
        if link is not None:
            config = tarfile.TarInfo('example-1/pytest.toml')
            config.type = link
            config.linkname = '../pytest.toml'
            archive.addfile(config)
    if link is None:
        check_distributions.check_distribution(
            path, package_dir=tmp_path, require_licenses=False
        )
    else:
        with pytest.raises(ValueError, match=r'pytest\.toml'):
            check_distributions.check_distribution(
                path, package_dir=tmp_path, require_licenses=False
            )


def _native_source(
    tmp_path: Path,
    *,
    selector: bytes | None = b'nightly',
    config: bytes | None = None,
    manifest: bytes = b'',
    lock: bytes = b'',
    project: bytes = b'',
) -> Path:
    (tmp_path / 'Cargo.toml').write_text('[package]\nname = "native_lib"\n')
    (tmp_path / 'rust-toolchain.toml').write_bytes(b'nightly')
    path = tmp_path / 'native-1.tar.gz'
    members = {
        'PKG-INFO': b'',
        'pyproject.toml': project,
        'Cargo.toml': manifest,
        'Cargo.lock': lock,
        '.cargo/config.toml': (REPO_ROOT / '.cargo/config.toml').read_bytes()
        if config is None
        else config,
        'native/rust-toolchain.toml': b'nightly',
    }
    if selector is not None:
        members['rust-toolchain.toml'] = selector
    with tarfile.open(path, 'w:gz') as archive:
        for name, data in members.items():
            member = tarfile.TarInfo(f'native-1/{name}')
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    return path


@pytest.mark.parametrize('selector', [None, b'stable', b'nightly'])
def test_native_sdist_selects_toolchain_at_root(
    tmp_path: Path, selector: bytes | None
) -> None:
    path = _native_source(tmp_path, selector=selector)
    if selector == b'nightly':
        check_distributions.check_distribution(
            path, package_dir=tmp_path, require_licenses=False
        )
    else:
        with pytest.raises(ValueError, match='toolchain'):
            check_distributions.check_distribution(
                path, package_dir=tmp_path, require_licenses=False
            )


@pytest.mark.parametrize(
    'debug', ['false', '0', '"none"', '"line-tables-only"', '1', 'true']
)
def test_native_sdist_checks_default_install_not_profiling(
    tmp_path: Path, debug: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('CARGO_PROFILE_RELEASE_DEBUG', 'false')
    path = _native_source(
        tmp_path,
        manifest=(
            f'[profile.release]\ndebug = {debug}\n'
            '[profile.release-dist]\ninherits = "release"\ndebug = false\n'
            '[profile.release.package.unrelated]\ndebug = true\n'
            '[profile.profiling]\ninherits = "release"\ndebug = "full"\n'
        ).encode(),
    )
    if debug in {'false', '0', '"none"'}:
        check_distributions.check_distribution(
            path, package_dir=tmp_path, require_licenses=False
        )
    else:
        with pytest.raises(ValueError, match=r'profile.release.*debug'):
            check_distributions.check_distribution(
                path, package_dir=tmp_path, require_licenses=False
            )


@pytest.mark.parametrize('pattern', [None, 'helper/README.md', 'helper/src/**/*.rs'])
def test_pgo_covers_helper_sources_in_standalone_workspace(
    tmp_path: Path, pattern: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The standalone workspace includes indirect path dependencies too.
    root = tmp_path / 'workspace'
    helper = root / 'helper'
    (helper / 'src').mkdir(parents=True)
    (helper / 'Cargo.toml').touch()
    (helper / 'src/lib.rs').touch()
    (root / '.cargo').mkdir()
    (root / '.cargo/config.toml').write_bytes(
        (REPO_ROOT / '.cargo/config.toml').read_bytes()
    )
    monkeypatch.setattr(check_distributions, 'ROOT', root)
    package = root / 'native'
    package.mkdir()
    project = '[tool.ci.pgo]\n'
    if pattern:
        project += f'native-inputs = ["helper/Cargo.toml", "{pattern}"]\n'
    (helper / 'README.md').touch()
    path = _native_source(
        package,
        manifest=b'[workspace]\nmembers = ["native", "helper"]\n',
        project=project.encode(),
    )
    if pattern == 'helper/src/**/*.rs':
        check_distributions.check_distribution(
            path, package_dir=package, require_licenses=False
        )
    else:
        with pytest.raises(ValueError, match=r'helper/src/lib\.rs'):
            check_distributions.check_distribution(
                path, package_dir=package, require_licenses=False
            )


def test_native_sdist_preserves_compiler_policy(tmp_path: Path) -> None:
    path = _native_source(tmp_path, config=b'[build]\n')
    with pytest.raises(ValueError, match='Cargo configuration differs'):
        check_distributions.check_distribution(
            path, package_dir=tmp_path, require_licenses=False
        )


def test_native_sdist_checks_extension_debug_override(tmp_path: Path) -> None:
    path = _native_source(
        tmp_path, manifest=b'[profile.release.package.native_lib]\ndebug = true\n'
    )
    with pytest.raises(ValueError, match='native_lib'):
        check_distributions.check_distribution(
            path, package_dir=tmp_path, require_licenses=False
        )


@pytest.mark.parametrize('entry', ['package', 'patch.unused'])
def test_native_sdist_only_rejects_unused_git_patches(
    tmp_path: Path, entry: str
) -> None:
    path = _native_source(
        tmp_path,
        lock=(
            f'[[{entry}]]\nname = "parking_lot_core"\nsource = "git+https://example.invalid/repo"\n'
        ).encode(),
    )
    if entry == 'package':
        check_distributions.check_distribution(
            path, package_dir=tmp_path, require_licenses=False
        )
    else:
        with pytest.raises(ValueError, match=r'unused Git patch.*parking_lot_core'):
            check_distributions.check_distribution(
                path, package_dir=tmp_path, require_licenses=False
            )


@pytest.mark.parametrize('extra', ['example/LICENSE.md', 'LICENSE.md'])
def test_wheel_keeps_declared_notices_out_of_site_packages_root(
    tmp_path: Path, extra: str
) -> None:
    wheel = tmp_path / 'example-1-py3-none-any.whl'
    with zipfile.ZipFile(wheel, 'w') as archive:
        archive.writestr(
            'example-1.dist-info/METADATA', 'Name: example\nLicense-File: LICENSE.md\n'
        )
        archive.writestr('example-1.dist-info/licenses/LICENSE.md', 'notice')
        archive.writestr('example/py.typed', '')
        archive.writestr(extra, 'notice')
    if extra == 'LICENSE.md':
        with pytest.raises(ValueError, match=r'wheel root.*LICENSE.md'):
            check_distributions.check_distribution(wheel, package_dir=tmp_path)
    else:
        check_distributions.check_distribution(wheel, package_dir=tmp_path)


def test_standalone_manifest_drops_only_the_resolved_unused_patch() -> None:
    revision = 'a' * 40
    url = 'https://example.invalid/parking_lot'
    header = b'[workspace]\nmembers = ["gometry"]\n\n[patch.crates-io]\n'
    unrelated = f'parking_lot_core = {{ git = "{url}", rev = "{revision}" }}\n'.encode()
    required = b'other = { path = "vendor/other" }\n'
    payload = header + unrelated + required
    lock_entry = (
        f'name = "parking_lot_core"\nversion = "0.9.12"\n'
        f'source = "git+{url}?rev={revision}#{revision}"\n'
    ).encode()
    unused = b'version = 4\n\n[[patch.unused]]\n' + lock_entry
    active = b'version = 4\n\n[[package]]\n' + lock_entry

    assert standalone_cargo.without_unused_workspace_patch(payload, active) is None
    assert (
        standalone_cargo.without_unused_workspace_patch(
            payload, unused.replace(revision.encode(), b'b' * 40)
        )
        is None
    )
    standalone = standalone_cargo.without_unused_workspace_patch(payload, unused)
    assert standalone == header + required
    assert (
        standalone_cargo.without_unused_workspace_patch(header + unrelated, unused)
        == header.split(b'[patch.crates-io]')[0]
    )
