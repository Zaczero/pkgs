#!/usr/bin/env python3
"""Unified CI and nightly planning CLI for the monorepo.

Subcommands:
    python3 .github/scripts/plan.py ci
    python3 .github/scripts/plan.py nightly [--changed-paths FILE]

Resolves git diffs, validates release tags, routes impacted packages,
lazily queries the uv Python catalog and Rust nightly channel, and emits
lean per-leg workflow matrices in a single GITHUB_OUTPUT write.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import tomllib
import urllib.request
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Sequence

from ci_lib import (
    CODEQL_LANGUAGES,
    PYRIGHT_VERSION,
    ci_package_sort_key,
    classify_paths,
    codeql_languages_for_paths,
    fail,
    list_packages,
    package_info,
    package_path,
    reverse_uv_consumers,
    route_paths,
    rust_packages,
    submodule_consumers,
    write_outputs,
)
from package_version import (
    changelog_releases,
    require_changelog_entry,
    require_release_package,
)

VERSION_RE = re.compile(
    r"""
    ^
    (?P<major>\d+)\.(?P<minor>\d+)
    (?:
        \.(?P<micro>\d+)
        (?P<pre>[a-zA-Z]+\d*)?
    )?
    $
    """,
    re.VERBOSE,
)

LINUX_TEST_RUNNER = 'ubuntu-26.04'
MACOS_TEST_RUNNER = 'macos-26'
WINDOWS_TEST_RUNNER = 'windows-2025'
OTHER_TEST_RUNNERS = {'macos': MACOS_TEST_RUNNER, 'windows': WINDOWS_TEST_RUNNER}

# Free-threaded wheels in cibuildwheel 4 start at CPython 3.14 (3.13t removed).
MIN_FREETHREADED_MINOR = (3, 14)

NATIVE_BUILD_RUNNERS = {
    LINUX_TEST_RUNNER: 'linux-x64',
    'ubuntu-26.04-arm': 'linux-arm64',
    WINDOWS_TEST_RUNNER: 'windows-x64',
    'windows-11-vs2026-arm': 'windows-arm64',
    'macos-26-intel': 'macos-x64',
    MACOS_TEST_RUNNER: 'macos-arm64',
}
APPLE_TARGETS = {
    'macos-x64': 'x86_64-apple-darwin',
    'macos-arm64': 'aarch64-apple-darwin',
}
PURE_BUILD_RUNNERS = [LINUX_TEST_RUNNER]

_NIGHTLY_SUITE_SCRIPTS = {
    '.github/scripts/test_asan.sh': 'asan',
    '.github/scripts/sweep_types.py': 'typing',
    '.github/scripts/check_rust.py': 'kani',
}
_NON_NIGHTLY_WORKFLOWS = frozenset({
    '.github/workflows/ci.yaml',
    '.github/workflows/release.yaml',
    '.github/workflows/_distribution.yaml',
    '.github/workflows/_test.yaml',
})


@dataclass(frozen=True, slots=True, order=True)
class Minor:
    major: int
    minor: int

    def __str__(self) -> str:
        return f'{self.major}.{self.minor}'

    @property
    def freethreaded_selector(self) -> str:
        return f'{self.major}.{self.minor}t'

    @property
    def as_tuple(self) -> tuple[int, int]:
        return (self.major, self.minor)


# The abi3t build interpreter, PyO3 feature, and standard Python smoke share a floor.
ABI3T_FLOOR = Minor(3, 15)


@dataclass(frozen=True, slots=True, order=True)
class ParsedVersion:
    major: int
    minor: int
    micro: int
    pre: str | None

    @property
    def as_minor(self) -> Minor:
        return Minor(self.major, self.minor)

    @property
    def is_prerelease(self) -> bool:
        return self.pre is not None


def parse_version(text: str) -> ParsedVersion | None:
    match = VERSION_RE.fullmatch(text.strip())
    if match is None:
        return None
    return ParsedVersion(
        major=int(match.group('major')),
        minor=int(match.group('minor')),
        micro=int(match.group('micro') or 0),
        pre=match.group('pre'),
    )


def parse_minor(text: str) -> Minor | None:
    parsed = parse_version(text)
    return None if parsed is None else parsed.as_minor


def read_declared_minors(path: Path) -> list[Minor]:
    minors: list[Minor] = []
    for raw in path.read_text(encoding='utf-8').splitlines():
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        minor = parse_minor(line)
        if minor is None:
            fail(f'invalid Python version {line!r} in {path}')
        minors.append(minor)
    if not minors:
        fail(f'no Python versions declared in {path}')
    return minors


_SPECIFIER_CLAUSE_RE = re.compile(
    r'^(?P<op>===|==|!=|<=|>=|~=|<|>)\s*'
    r'(?P<major>\d+)(?:\.(?P<minor>\d+))?(?:\.(?P<micro>\d+))?(?P<wild>\.\*)?$'
)


def _matches_python_clause(clause: str, minor: Minor) -> bool:
    match = _SPECIFIER_CLAUSE_RE.fullmatch(clause)
    if match is None:
        fail(f'unsupported requires-python specifier clause: {clause!r}')
    op = match.group('op')
    major = int(match.group('major'))
    spec_minor = int(match.group('minor')) if match.group('minor') is not None else None
    spec_micro = int(match.group('micro')) if match.group('micro') is not None else None
    is_wild = match.group('wild') is not None
    target = Minor(major, 0 if spec_minor is None else spec_minor)

    if op == '>=':
        return minor >= target
    if op == '<=':
        return minor <= target
    if op == '>':
        if spec_micro is not None:
            return minor >= target
        return minor > target
    if op == '<':
        if spec_micro is not None and spec_micro > 0:
            return minor <= target
        return minor < target
    if op in ('==', '==='):
        if spec_minor is None and is_wild:
            return minor.major == major
        return minor == target
    if op == '!=':
        if spec_minor is None and is_wild:
            return minor.major != major
        return minor != target
    if op == '~=':
        if spec_minor is None:
            fail(f'invalid compatible-release specifier: {clause!r}')
        if spec_micro is not None:
            return minor == target
        return minor >= target and minor.major == major
    fail(f'unsupported requires-python operator {op!r} in {clause!r}')


def satisfies_requires_python(requires_python: str, minor: Minor) -> bool:
    clauses = [part.strip() for part in requires_python.split(',') if part.strip()]
    if not clauses:
        return True
    return all(_matches_python_clause(clause, minor) for clause in clauses)


def load_uv_catalog() -> list[dict[str, Any]]:
    result = subprocess.run(
        [
            'uv',
            'python',
            'list',
            '--all-platforms',
            '--only-downloads',
            '--output-format',
            'json',
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        fail(f'uv python list failed:\n{result.stderr.strip()}')
    return json.loads(result.stdout)


def cpython_entries(catalog: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        entry
        for entry in catalog
        if entry.get('implementation') == 'cpython'
        and isinstance(entry.get('version'), str)
        and isinstance(entry.get('os'), str)
    ]


def available_stable_cpython_minors(
    catalog: Sequence[dict[str, Any]],
    *,
    freethreaded: bool,
    os_name: str | None = None,
) -> set[Minor]:
    minors: set[Minor] = set()
    for entry in cpython_entries(catalog):
        is_ft = entry.get('variant') == 'freethreaded'
        if freethreaded != is_ft:
            continue
        if not freethreaded and entry.get('variant') not in (None, '', 'default'):
            continue
        if os_name is not None and entry.get('os') != os_name:
            continue
        parsed = parse_version(str(entry['version']))
        if parsed is None or parsed.is_prerelease:
            continue
        minors.add(parsed.as_minor)
    return minors


def versions_file_for(package: str) -> Path:
    package_file = Path(package) / '.python-versions'
    if package_file.is_file():
        return package_file
    root_file = Path('.python-versions')
    if root_file.is_file():
        return root_file
    fail(f'no .python-versions found for package {package!r}')


@cache
def resolve_rust_channel(channel: str) -> str:
    if channel != 'nightly':
        return channel
    with urllib.request.urlopen(
        'https://static.rust-lang.org/dist/channel-rust-nightly.toml', timeout=30
    ) as response:
        manifest = tomllib.loads(response.read().decode())
    return f'nightly-{manifest["date"]}'


def rust_toolchain_channel(package: str) -> str:
    package_file = Path(package) / 'rust-toolchain.toml'
    path = package_file if package_file.is_file() else Path('rust-toolchain.toml')
    channel = tomllib.loads(path.read_text(encoding='utf-8'))['toolchain']['channel']
    return resolve_rust_channel(channel)


def build_test_matrix(
    *,
    stable_minors: Sequence[Minor],
    primary: Minor,
    has_rust: bool,
    freethreaded_linux: Sequence[Minor],
    freethreaded_group: str,
) -> list[dict[str, str | bool]]:
    matrix: list[dict[str, str | bool]] = [
        {
            'os': LINUX_TEST_RUNNER,
            'python-version': str(minor),
            'freethreaded': False,
            'primary': minor == primary,
            'dependency-group': 'dev',
        }
        for minor in stable_minors
    ]
    matrix.extend(
        {
            'os': runner,
            'python-version': str(primary),
            'freethreaded': False,
            'primary': False,
            'dependency-group': 'dev',
        }
        for runner in (
            *OTHER_TEST_RUNNERS.values(),
            *(['ubuntu-26.04-arm'] if has_rust else []),
        )
    )
    matrix.extend(
        {
            'os': LINUX_TEST_RUNNER,
            'python-version': minor.freethreaded_selector,
            'freethreaded': True,
            'primary': False,
            'dependency-group': freethreaded_group,
        }
        for minor in freethreaded_linux
        if minor.as_tuple >= MIN_FREETHREADED_MINOR
    )
    if has_rust and primary in freethreaded_linux:
        matrix.extend(
            {
                'os': runner,
                'python-version': primary.freethreaded_selector,
                'freethreaded': True,
                'primary': False,
                'dependency-group': freethreaded_group,
            }
            for runner in OTHER_TEST_RUNNERS.values()
        )
    return matrix


def optimized_abi(info: dict[str, Any], runtime: str) -> str:
    # Large native packages can opt into per-interpreter ABI sharding via
    # [tool.ci].split-wheel-abis to stay inside hosted runner job limits.
    return cpython_abi(runtime) if info['split-wheel-abis'] else 'optimized'


def cpython_abi(runtime: str) -> str:
    return 'cp' + runtime.replace('.', '')


def _python_batch_name(
    runtimes: Sequence[dict[str, str | bool]], runner: str, build_runner: str
) -> str:
    versions = ', '.join(str(test['python-version']) for test in runtimes)
    if runner == build_runner:
        return versions
    return f'{versions}, {NATIVE_BUILD_RUNNERS[runner]}'


def resolve_matrix(
    package: str,
    *,
    apple_rust: bool = False,
    catalog: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    info = package_info(package)
    if info['type'] == 'rust':
        primary_python = ''
        if info['needs-python']:
            catalog_entries = (
                list(catalog) if catalog is not None else load_uv_catalog()
            )
            primary_python = str(
                max(
                    available_stable_cpython_minors(catalog_entries, freethreaded=False)
                )
            )
        return {
            'meta': {
                'type': 'rust',
                'import-name': '',
                'publishable': False,
                'crate': info['crate'],
                'cargo-submodules': package in submodule_consumers(),
                'needs-python': info['needs-python'],
                'primary-python': primary_python,
                'provider-only': False,
                'rust-toolchain': rust_toolchain_channel(package),
                'wheel-test-command': '',
                'test-tools': [],
                'docs-check': [],
                'wheel-provider': '',
            },
            'rust-test-runners': [LINUX_TEST_RUNNER, 'ubuntu-26.04-arm'],
            'builds': [],
        }

    catalog_entries = list(catalog) if catalog is not None else load_uv_catalog()
    declared = read_declared_minors(versions_file_for(package))
    requires_python = info.get('requires-python', '')

    stable_available = available_stable_cpython_minors(
        catalog_entries, freethreaded=False
    )
    missing = [
        minor
        for minor in declared
        if satisfies_requires_python(requires_python, minor)
        and minor not in stable_available
    ]
    if missing:
        fail(
            f'uv does not offer declared CPython versions '
            f'{", ".join(map(str, missing))}; update uv'
        )
    stable_minors = [
        minor
        for minor in declared
        if satisfies_requires_python(requires_python, minor)
        and minor in stable_available
    ]
    if not stable_minors:
        fail(
            f'no supported stable CPython minors for {package!r} '
            f'(requires-python={requires_python!r})'
        )
    primary = max(stable_minors)

    has_rust = bool(info.get('crate'))
    freethreaded_exclusion = info.get('freethreaded-test-exclusion')

    ft_linux = available_stable_cpython_minors(
        catalog_entries, freethreaded=True, os_name='linux'
    )
    if has_rust:
        freethreaded_linux = [
            minor for minor in stable_minors if minor.as_tuple >= MIN_FREETHREADED_MINOR
        ]
    elif freethreaded_exclusion is not None:
        freethreaded_linux = []
    else:
        freethreaded_linux = (
            [primary] if primary.as_tuple >= MIN_FREETHREADED_MINOR else []
        )
    missing_ft = [minor for minor in freethreaded_linux if minor not in ft_linux]
    if missing_ft:
        fail(
            f'uv does not offer declared free-threaded CPython versions '
            f'{", ".join(minor.freethreaded_selector for minor in missing_ft)}; update uv'
        )
    if has_rust and primary in freethreaded_linux:
        for os_name in OTHER_TEST_RUNNERS:
            if primary not in available_stable_cpython_minors(
                catalog_entries, freethreaded=True, os_name=os_name
            ):
                fail(
                    f'uv does not offer declared free-threaded CPython '
                    f'{primary.freethreaded_selector} on {os_name}; update uv'
                )

    test_matrix = build_test_matrix(
        stable_minors=stable_minors,
        primary=primary,
        has_rust=has_rust,
        freethreaded_linux=freethreaded_linux,
        freethreaded_group=info['freethreaded-group'],
    )
    typecheck_python = info['typecheck-python'] or str(primary)
    for test in test_matrix:
        test['typecheck'] = (
            test['os'] == LINUX_TEST_RUNNER
            and test['python-version'] == typecheck_python
            and not test['freethreaded']
        )
    if not any(test['typecheck'] for test in test_matrix):
        fail(
            f'{package}: typecheck-python must select a supported standard Linux runtime'
        )

    # Build inputs cover every wheel, not just the runtimes tested on this OS.
    wheel_abis: dict[str, list[str]] = {}
    for version in (
        *(str(minor) for minor in stable_minors),
        *(minor.freethreaded_selector for minor in freethreaded_linux),
    ):
        wheel_abis.setdefault(optimized_abi(info, version), []).append(
            cpython_abi(version)
        )
    if has_rust:
        wheel_abis['abi3t'] = [cpython_abi(ABI3T_FLOOR.freethreaded_selector)]
    sdist_abi = optimized_abi(info, str(primary))
    builds: list[dict[str, Any]] = []
    for runner in NATIVE_BUILD_RUNNERS if has_rust else PURE_BUILD_RUNNERS:
        platform_name = NATIVE_BUILD_RUNNERS[runner]
        for abi, interpreters in wheel_abis.items():
            build: dict[str, Any] = {
                'name': f'{platform_name}, {abi}',
                'runner': runner,
                'abi': abi,
                'wheel-abis': interpreters if has_rust else ['py3'],
                'cibw-build': ' '.join(f'{tag}-*' for tag in interpreters),
                'maturin-features': (
                    f'--features pyo3/abi3t-py{ABI3T_FLOOR.major}{ABI3T_FLOOR.minor}'
                    if abi == 'abi3t'
                    else ''
                ),
                'smoke-python': str(ABI3T_FLOOR) if abi == 'abi3t' else '',
                'sdist': has_rust and runner == LINUX_TEST_RUNNER and abi == sdist_abi,
                'pgo-build': '',
                'release-swap-mib': info['release-swap-mib'].get(runner, 0),
                'tests': [],
            }
            if apple_rust and platform_name in APPLE_TARGETS:
                build['apple-target'] = APPLE_TARGETS[platform_name]
            builds.append(build)

    if pgo := info.get('pgo'):
        pgo_builds = pgo['builds'] if 'builds' in pgo else [pgo['build']]
        for pgo_build in pgo_builds:
            interpreter, platform = pgo_build.split('-', maxsplit=1)
            pgo_runner = {
                'manylinux_x86_64': LINUX_TEST_RUNNER,
                'manylinux_aarch64': 'ubuntu-26.04-arm',
            }.get(platform)
            if pgo_runner is None:
                fail(f'{package}: PGO wheel platform is not qualified: {platform}')
            (owner,) = (
                cell
                for cell in builds
                if cell['runner'] == pgo_runner
                and cell['abi'] != 'abi3t'
                and interpreter in cell['wheel-abis']
            )
            if owner['pgo-build']:
                fail(f'{package}: two PGO wheels assigned to the same build')
            owner['pgo-build'] = pgo_build

    for cell in builds:
        tests = [
            test
            for test in test_matrix
            if cell['abi'] == optimized_abi(info, str(test['python-version']))
            and (not has_rust or test['os'] == cell['runner'])
        ]
        batches: list[dict[str, Any]] = []
        for runner in dict.fromkeys(test['os'] for test in tests):
            runtimes = [test for test in tests if test['os'] == runner]
            batch_size = info['test-batch-size'] or len(runtimes)
            for start in range(0, len(runtimes), batch_size):
                batch = runtimes[start : start + batch_size]
                batches.append({
                    'name': _python_batch_name(batch, runner, cell['runner']),
                    'os': runner,
                    'runtimes': batch,
                    'primary': next((test for test in batch if test['primary']), None),
                    'typecheck': next(
                        (test for test in batch if test['typecheck']), None
                    ),
                })
        cell['tests'] = batches

    meta: dict[str, Any] = {
        'type': info['type'],
        'import-name': info['import-name'],
        'publishable': info['publishable'],
        'crate': info.get('crate', ''),
        'cargo-submodules': package in submodule_consumers(),
        'source-uv-submodules': package in submodule_consumers(source_uv=True),
        'wheel-test-submodules': info['wheel-test-submodules'],
        'sdist-staging': info['sdist-staging'],
        'needs-python': True,
        'primary-python': str(primary),
        'provider-only': False,
        'rust-toolchain': (
            rust_toolchain_channel(package)
            if has_rust or 'rust' in info['test-tools'] + info['typecheck-test-tools']
            else ''
        ),
        'wheel-test-command': info.get('wheel-test-command', ''),
        'test-tools': info['test-tools'],
        'docs-check': info['docs-check'],
        'test-once': info['test-once'],
        'typecheck-check': info['typecheck-check'],
        'typecheck-test-tools': info['typecheck-test-tools'],
        'wheel-provider': '',
    }
    if freethreaded_exclusion is not None:
        meta['freethreaded-test-exclusion'] = freethreaded_exclusion
    return {'meta': meta, 'builds': builds}


def validation_builds(
    info: dict[str, Any],
    plan: dict[str, Any],
    required_by_target: dict[str, list[str]],
) -> list[dict[str, Any]]:
    """Keep fast Linux x64 validation wheels/tests plus any consumer-required wheels."""
    has_rust = bool(info.get('crate'))
    primary = plan['meta']['primary-python']
    allowed: set[str] = {primary, f'{primary}t'}
    if info['typecheck-python']:
        allowed.add(info['typecheck-python'])
    builds: list[dict[str, Any]] = []
    for cell in plan['builds']:
        name, runner, abi = cell['name'], cell['runner'], cell['abi']
        extra_runtimes = required_by_target.get(name, [])
        if abi == 'abi3t' and not extra_runtimes:
            continue
        if runner != LINUX_TEST_RUNNER and not extra_runtimes:
            continue
        filtered_batches: list[dict[str, Any]] = []
        kept_runtimes: dict[str, None] = {}
        if runner == LINUX_TEST_RUNNER:
            for batch in cell['tests']:
                if batch['os'] != LINUX_TEST_RUNNER:
                    continue
                runtimes = [
                    test
                    for test in batch['runtimes']
                    if test['python-version'] in allowed
                ]
                if not runtimes:
                    continue
                filtered_batches.append({
                    **batch,
                    'name': _python_batch_name(runtimes, batch['os'], runner),
                    'runtimes': runtimes,
                    'primary': next((t for t in runtimes if t['primary']), None),
                    'typecheck': next((t for t in runtimes if t['typecheck']), None),
                })
                for test in runtimes:
                    kept_runtimes[str(test['python-version'])] = None
        for runtime in extra_runtimes:
            kept_runtimes[runtime] = None
        if not kept_runtimes:
            continue
        updated = {**cell, 'tests': filtered_batches}
        if has_rust:
            updated['wheel-abis'] = [cpython_abi(v) for v in kept_runtimes]
            updated['cibw-build'] = ' '.join(
                f'{abi}-*' for abi in updated['wheel-abis']
            )
        builds.append(updated)
    return builds


def provider_builds(
    plan: dict[str, Any], required_by_target: dict[str, list[str]]
) -> list[dict[str, Any]]:
    """Build only the wheels an unchanged provider must supply to downstream consumers."""
    builds: list[dict[str, Any]] = []
    for cell in plan['builds']:
        req_runtimes = required_by_target.get(cell['name'], [])
        if not req_runtimes:
            continue
        # These are test dependencies, not release artifacts. Ubuntu consumers
        # install manylinux; a second musllinux build cannot be selected there.
        platform = 'manylinux_*' if cell['runner'].startswith('ubuntu-') else '*'
        abis = [cpython_abi(v) for v in req_runtimes]
        builds.append({
            **cell,
            'wheel-abis': abis,
            'cibw-build': ' '.join(f'{abi}-{platform}' for abi in abis),
            'sdist': False,
            'tests': [],
        })
    return builds


def has_kani_proofs(package: str) -> bool:
    src_dir = Path(package) / 'src'
    if not src_dir.is_dir():
        return False
    return any(
        re.search(r'#\s*\[\s*kani\s*::\s*proof\b', source.read_text(encoding='utf-8'))
        for source in src_dir.rglob('*.rs')
    )


def _git_commit_exists(rev: str) -> bool:
    return (
        subprocess.run(
            ['git', 'cat-file', '-e', f'{rev}^{{commit}}'],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ).returncode
        == 0
    )


def _ensure_commit(sha: str) -> bool:
    if not sha or re.fullmatch(r'0+', sha):
        return False
    if _git_commit_exists(sha):
        return True
    fetch = subprocess.run(
        ['git', 'fetch', '--no-tags', '--depth=1', 'origin', sha],
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return fetch.returncode == 0 and _git_commit_exists(sha)


def _git_changed_paths(base: str, head: str = 'HEAD') -> list[str]:
    # Without -z, Git quotes non-ASCII names, hiding even the package prefix.
    names = subprocess.check_output(
        ['git', 'diff', '--name-only', '--no-renames', '-z', base, head],
    )
    return [os.fsdecode(name) for name in names.split(b'\0') if name]


def _append_summary(line: str) -> None:
    summary_path = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary_path:
        with Path(summary_path).open('a', encoding='utf-8') as stream:
            stream.write(f'{line}\n')


def plan_ci(
    *,
    selected_packages: Sequence[str],
    ref: str,
    full_wheel_matrix: bool,
    lint_python: bool,
    lint_rust: bool,
    check_tooling: bool,
    check_rjai: bool = False,
    release_package: str = '',
    catalog: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build the full CI workflow plan for a resolved set of packages."""
    test_packages = set(list_packages('test'))
    crates = rust_packages()
    selected = {pkg for pkg in selected_packages if pkg in test_packages}

    # Local Python tooling can still be installed from source. Native sibling
    # wheels must come from the same run as the consumer, including on tags.
    siblings: dict[str, str] = {}
    for dependency, consumers in reverse_uv_consumers(sorted(selected)).items():
        if dependency not in crates:
            continue
        for consumer in consumers:
            if consumer in siblings:
                fail(
                    f'{consumer}: wheel test workflow needs multiple sibling artifacts'
                )
            siblings[consumer] = dependency
    providers = set(siblings.values())
    if providers & siblings.keys():
        fail('nested native wheel providers require another artifact dependency stage')

    all_targets = sorted(selected | providers)
    infos = {p: package_info(p) for p in all_targets}
    checks = [
        {'package': p, 'crate': crates[p]}
        for p in sorted(selected, key=ci_package_sort_key)
        if p in crates
    ]
    needs_python = bool(checks) or any(infos[p]['needs-python'] for p in all_targets)
    catalog_entries = (
        list(catalog)
        if catalog is not None
        else (load_uv_catalog() if needs_python else [])
    )
    plans = {
        p: resolve_matrix(
            p,
            catalog=catalog_entries,
            # Only the tagged package has the single-unit release-dist profile.
            apple_rust=p == release_package,
        )
        for p in all_targets
    }

    # Filter non-provider selected packages first so providers only build wheels
    # actually consumed by the kept consumer test batches.
    for package in sorted(selected - providers):
        plan = plans[package]
        if (
            plan['meta']['type'] != 'rust'
            and not full_wheel_matrix
            and not ref.startswith(f'refs/tags/{package}/')
        ):
            plan['builds'] = validation_builds(infos[package], plan, {})

    required_by_provider: dict[str, dict[str, list[str]]] = {
        provider: {} for provider in providers
    }
    for consumer, provider in siblings.items():
        plans[consumer]['meta']['wheel-provider'] = provider
        provider_info = infos[provider]
        provider_targets = {cell['name'] for cell in plans[provider]['builds']}
        for build in plans[consumer]['builds']:
            for batch in build['tests']:
                abis = list(
                    dict.fromkeys(
                        optimized_abi(provider_info, test['python-version'])
                        for test in batch['runtimes']
                    )
                )
                for test in batch['runtimes']:
                    version = str(test['python-version'])
                    abi = optimized_abi(provider_info, version)
                    target = f'{NATIVE_BUILD_RUNNERS[batch["os"]]}, {abi}'
                    if target not in provider_targets:
                        fail(f'{consumer}: no {provider} wheel producer for {target}')
                    target_runtimes = required_by_provider[provider].setdefault(
                        target, []
                    )
                    if version not in target_runtimes:
                        target_runtimes.append(version)
                # download-artifact accepts minimatch brace patterns. Do not mix in
                # stable-ABI wheels: they are also compatible on the newest CPythons.
                batch['provider-abis'] = (
                    abis[0] if len(abis) == 1 else '{' + ','.join(abis) + '}'
                )

    for package in sorted(providers):
        plan = plans[package]
        if package not in selected:
            plan['meta']['provider-only'] = True
            plan['builds'] = provider_builds(plan, required_by_provider[package])
        elif (
            plan['meta']['type'] != 'rust'
            and not full_wheel_matrix
            and not ref.startswith(f'refs/tags/{package}/')
        ):
            plan['builds'] = validation_builds(
                infos[package], plan, required_by_provider[package]
            )

    # Keep only readable labels on the Actions matrix axis. Index final batches
    # after validation filtering and provider selection have changed the list.
    for package, plan in plans.items():
        for build in plan.get('builds', []):
            batches = build['tests']
            by_name = {batch['name']: batch for batch in batches}
            if len(by_name) != len(batches):
                fail(f'{package}: duplicate test batch name for {build["name"]}')
            build['batch-names'] = list(by_name)
            build['tests'] = by_name

    primary = (
        str(max(available_stable_cpython_minors(catalog_entries, freethreaded=False)))
        if catalog_entries
        else ''
    )
    rust_toolchain = rust_toolchain_channel('.') if checks or lint_rust else ''
    return {
        'release-package': release_package,
        'plans': json.dumps(plans, separators=(',', ':')),
        'packages': json.dumps(
            sorted(selected - providers - siblings.keys(), key=ci_package_sort_key)
        ),
        'providers': json.dumps(sorted(providers)),
        'consumers': json.dumps(sorted(siblings)),
        'rust-checks': json.dumps(checks, separators=(',', ':')),
        'rust-cargo-submodules': json.dumps(
            any(item['package'] in submodule_consumers() for item in checks)
        ),
        'primary-python': primary,
        'rust-toolchain': rust_toolchain,
        'pyright-version': PYRIGHT_VERSION,
        'lint-python': lint_python,
        'lint-rust': lint_rust,
        'check-tooling': check_tooling,
        'check-rjai': check_rjai,
    }


@dataclass(frozen=True, slots=True)
class CiSelection:
    packages: list[str]
    lint_python: bool = True
    lint_rust: bool = True
    check_tooling: bool = True
    check_rjai: bool = False
    release_package: str = ''


def _resolve_ci_selection() -> CiSelection:
    ref = os.environ.get('GITHUB_REF', '')
    event_name = os.environ.get('EVENT_NAME', '')

    if ref.startswith('refs/tags/'):
        tag = ref.removeprefix('refs/tags/')
        if '/' not in tag:
            fail(f'expected <package>/<version> tag, got {tag!r}')
        package, version = tag.split('/', maxsplit=1)
        require_release_package(package)
        info = package_info(package)
        if info['version'] != version:
            fail(
                f'version mismatch for {package}: '
                f'expected {version}, got {info["version"]}'
            )
        require_changelog_entry(package, version)
        lint_rust = (Path(package) / 'Cargo.toml').is_file()
        return CiSelection([package], lint_rust=lint_rust, release_package=package)

    if event_name == 'workflow_dispatch':
        dispatch_pkg = os.environ.get('DISPATCH_PACKAGE', '').strip()
        if dispatch_pkg:
            if dispatch_pkg == 'rjai':
                return CiSelection(
                    [], lint_rust=False, check_tooling=False, check_rjai=True
                )
            package_path(dispatch_pkg)
            lint_rust = (Path(dispatch_pkg) / 'Cargo.toml').is_file()
            return CiSelection([dispatch_pkg], lint_rust=lint_rust)
        return CiSelection(list_packages('test'), check_rjai=True)

    changed: list[str] | None = None
    if event_name == 'pull_request':
        if _git_commit_exists('HEAD^2') and _git_commit_exists('HEAD^1'):
            changed = _git_changed_paths('HEAD^1', 'HEAD')
        else:
            base = os.environ.get('BASE_SHA', '').strip()
            if _ensure_commit(base):
                changed = _git_changed_paths(base, 'HEAD')
    else:
        base = os.environ.get('PUSH_BEFORE_SHA', '').strip()
        if _ensure_commit(base):
            changed = _git_changed_paths(base, 'HEAD')

    if changed is None:
        return CiSelection(list_packages('test'), check_rjai=True)

    if 'CHANGELOG.md' in changed:
        changelog_releases()
    flags = classify_paths(changed)
    return CiSelection(
        route_paths(changed),
        lint_python=flags['python'],
        lint_rust=flags['rust'],
        check_tooling=flags['tooling'],
        check_rjai=flags['rjai'],
    )


def run_ci() -> None:
    selection = _resolve_ci_selection()
    outputs = plan_ci(
        selected_packages=selection.packages,
        ref=os.environ.get('GITHUB_REF', ''),
        full_wheel_matrix=os.environ.get('FULL_WHEEL_MATRIX') == 'true',
        lint_python=selection.lint_python,
        lint_rust=selection.lint_rust,
        check_tooling=selection.check_tooling,
        check_rjai=selection.check_rjai,
        release_package=selection.release_package,
    )
    write_outputs(outputs)


def select_nightly_targets(
    all_packages: Sequence[str],
    changed_paths: Sequence[str] | None,
) -> tuple[list[str], set[str], set[str], set[str]]:
    """Return (codeql_languages, asan_pkgs, kani_pkgs, typing_pkgs) for nightly."""
    all_set = set(all_packages)
    if changed_paths is None:
        return list(CODEQL_LANGUAGES), all_set, all_set, all_set

    normalized = [raw.strip() for raw in changed_paths if raw.strip()]
    if not normalized:
        return [], set(), set(), set()

    codeql_languages = codeql_languages_for_paths(normalized)
    asan_selected: set[str] = set()
    kani_selected: set[str] = set()
    typing_selected: set[str] = set()
    general_paths: list[str] = []

    for path in normalized:
        if path == '.github/codeql.yaml' or path.startswith('.github/codeql/'):
            continue
        if path in _NON_NIGHTLY_WORKFLOWS:
            continue
        suite = _NIGHTLY_SUITE_SCRIPTS.get(path)
        if suite == 'asan':
            asan_selected.update(all_set)
            continue
        if suite == 'kani':
            kani_selected.update(all_set)
            continue
        if suite == 'typing':
            typing_selected.update(all_set)
            continue
        general_paths.append(path)

    if general_paths:
        routed = set(route_paths(general_paths, test_packages=all_set))
        asan_selected.update(routed)
        kani_selected.update(routed)
        typing_selected.update(routed)

    return codeql_languages, asan_selected, kani_selected, typing_selected


def _resolve_nightly_changed_paths(explicit_file: Path | None) -> list[str] | None:
    if explicit_file is not None:
        return explicit_file.read_text(encoding='utf-8').splitlines()
    if os.environ.get('EVENT_NAME') != 'schedule':
        return None
    repo = os.environ.get('GITHUB_REPOSITORY', '')
    head_sha = os.environ.get('GITHUB_SHA', '')
    if not repo or not head_sha:
        return None
    query = subprocess.run(
        [
            'gh',
            'api',
            f'repos/{repo}/actions/workflows/nightly.yaml/runs'
            '?event=schedule&branch=main&status=success&per_page=1',
            '--jq',
            '.workflow_runs[0].head_sha // ""',
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    last_sha = query.stdout.strip() if query.returncode == 0 else ''
    if not last_sha:
        _append_summary(
            'No prior green scheduled nightly run found; running full monorepo.'
        )
        return None
    if last_sha == head_sha:
        _append_summary(
            f'No commits on main since last green scheduled nightly ({last_sha}); running audit only.'
        )
        return []
    if _ensure_commit(last_sha):
        paths = _git_changed_paths(last_sha, 'HEAD')
        _append_summary(
            f'Scoped nightly to {len(paths)} changed paths since {last_sha}.'
        )
        return paths
    _append_summary(
        f'Could not fetch previous green nightly commit {last_sha}; running full monorepo.'
    )
    return None


def plan_nightly(
    *,
    changed_paths: Sequence[str] | None,
    package_filter: str = '',
    catalog: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    python_all = set(list_packages('python'))
    crates = {pkg: crate for pkg, crate in rust_packages().items() if '/' not in pkg}
    all_packages = sorted(python_all | crates.keys(), key=ci_package_sort_key)
    if package_filter:
        if package_filter not in all_packages:
            fail(f'unknown package {package_filter!r}')
        all_packages = [package_filter]

    codeql_languages, asan_selected, kani_selected, typing_selected = (
        select_nightly_targets(all_packages, changed_paths)
    )
    audit_python_packages = [p for p in all_packages if p in python_all]
    typing_packages = [
        p for p in all_packages if p in python_all and p in typing_selected
    ]

    needs_rust_or_python = bool(
        codeql_languages or asan_selected or kani_selected or typing_packages
    )
    catalog_entries = (
        list(catalog)
        if catalog is not None
        else (load_uv_catalog() if needs_rust_or_python else [])
    )
    primary = (
        str(max(available_stable_cpython_minors(catalog_entries, freethreaded=False)))
        if catalog_entries
        else ''
    )
    asan_packages = []
    kani_checks = []
    for package in all_packages:
        if package not in crates:
            continue
        if package in asan_selected:
            info = package_info(package)
            asan = info['asan']
            asan_packages.append({
                'package': package,
                'crate': crates[package],
                'type': info['type'],
                'needs-python': info['needs-python'],
                'import-name': info['import-name'],
                'submodules': package in submodule_consumers(source_uv=True),
                'test-once': info.get('test-once', []),
                'primary-python': primary,
                'rust-toolchain': rust_toolchain_channel(package),
                'asan-jobs': '' if asan['jobs'] is None else str(asan['jobs']),
                'asan-swap-mib': asan['swap-mib'],
            })
        if package in kani_selected and has_kani_proofs(package):
            kani_checks.append({'package': package, 'crate': crates[package]})

    rust_toolchain = (
        rust_toolchain_channel('.')
        if ('rust' in codeql_languages or asan_packages or kani_checks)
        else ''
    )
    return {
        'codeql-languages': json.dumps(codeql_languages, separators=(',', ':')),
        'asan-packages': json.dumps(asan_packages, separators=(',', ':')),
        'kani-checks': json.dumps(kani_checks, separators=(',', ':')),
        'kani-submodules': json.dumps(
            any(item['package'] in submodule_consumers() for item in kani_checks)
        ),
        'typing-packages': json.dumps(typing_packages, separators=(',', ':')),
        'audit-python-packages': json.dumps(
            audit_python_packages, separators=(',', ':')
        ),
        'primary-python': primary,
        'rust-toolchain': rust_toolchain,
    }


def run_nightly(changed_paths_file: Path | None) -> None:
    changed_paths = _resolve_nightly_changed_paths(changed_paths_file)
    outputs = plan_nightly(
        changed_paths=changed_paths,
        package_filter=os.environ.get('PACKAGE_FILTER', '').strip(),
    )
    write_outputs(outputs)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest='command', required=True)

    subparsers.add_parser('ci', help='Emit push/PR/tag/dispatch CI workflow plan.')

    nightly_parser = subparsers.add_parser(
        'nightly', help='Emit nightly assurance workflow plan.'
    )
    nightly_parser.add_argument(
        '--changed-paths',
        type=Path,
        default=None,
        help='Optional newline-separated changed paths file to scope nightly runs.',
    )

    args = parser.parse_args()
    if args.command == 'ci':
        run_ci()
    else:
        run_nightly(args.changed_paths)


if __name__ == '__main__':
    main()
