#!/usr/bin/env python3
"""Resolve monorepo CI test/build matrix from package metadata and uv.

Policy (internal monorepo defaults — keep cost proportional to risk):

* Linux tests every supported stable CPython minor (GIL).
* macOS and Windows test the newest supported stable minor only (GIL).
* Free-threaded pytest: the newest supported minor on Linux for every Python
  package; native packages test every shippable ABI on Linux and the newest
  supported minor on macOS and Windows.
* Build runners: pure Python → ubuntu only; native → multi-arch including
  Windows ARM.
* Non-tag push/PR runs use fast Linux x64 validation builds (primary, primary
  free-threaded, and typecheck runtime when distinct) plus any wheels required
  by selected sibling consumers. A package tag or ``FULL_WHEEL_MATRIX=true``
  builds and tests the full multi-OS/multi-ABI release matrix.
* Development dependencies are installed for every cell. Packages whose native
  tooling lacks free-threaded builds supply a compatible ``freethreaded`` group.

Usage (from repo root):

    python3 .github/scripts/route_packages.py < changed-paths.txt |
        python3 .github/scripts/matrix.py
    python3 .github/scripts/matrix.py --nightly
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tomllib
import urllib.request
from dataclasses import dataclass
from fnmatch import fnmatchcase
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Sequence

from package_version import (
    ci_package_sort_key,
    list_packages,
    package_info,
    write_outputs,
)
from route_packages import (
    ROOT_RUST_PATHS,
    reverse_uv_consumers,
    route_paths,
    rust_packages,
    submodule_consumers,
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
PURE_BUILD_RUNNERS = [LINUX_TEST_RUNNER]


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


def fail(message: str) -> None:
    raise SystemExit(message)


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
    if parsed is None:
        return None
    return parsed.as_minor


def read_declared_minors(path: Path) -> list[Minor]:
    minors: list[Minor] = []
    for raw in path.read_text().splitlines():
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


def requires_python_floor(requires_python: str) -> Minor | None:
    match = re.fullmatch(r'>=\s*(\d+)\.(\d+)', requires_python.strip())
    if match is None:
        return None
    return Minor(int(match.group(1)), int(match.group(2)))


def satisfies_requires_python(requires_python: str, minor: Minor) -> bool:
    floor = requires_python_floor(requires_python)
    if floor is None:
        return True
    return minor >= floor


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


def entry_version(entry: dict[str, Any]) -> ParsedVersion | None:
    return parse_version(str(entry['version']))


def is_freethreaded(entry: dict[str, Any]) -> bool:
    return entry.get('variant') == 'freethreaded'


def is_default_variant(entry: dict[str, Any]) -> bool:
    variant = entry.get('variant')
    return variant in (None, '', 'default')


def available_stable_cpython_minors(
    catalog: Sequence[dict[str, Any]],
    *,
    freethreaded: bool,
    os_name: str | None = None,
) -> set[Minor]:
    minors: set[Minor] = set()
    for entry in cpython_entries(catalog):
        if freethreaded != is_freethreaded(entry):
            continue
        if not freethreaded and not is_default_variant(entry):
            continue
        if os_name is not None and entry.get('os') != os_name:
            continue
        parsed = entry_version(entry)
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
    channel = tomllib.loads(path.read_text())['toolchain']['channel']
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


def resolve_matrix(
    package: str,
    *,
    catalog: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    info = package_info(package)
    if info['type'] == 'rust':
        return {
            'type': 'rust',
            'crate': info['crate'],
            'submodules': package in submodule_consumers(),
            'rust-test-runners': [LINUX_TEST_RUNNER, 'ubuntu-26.04-arm'],
            'rust-toolchain': rust_toolchain_channel(package),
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
    optimized = list(
        dict.fromkeys(
            optimized_abi(info, version)
            for version in (
                *(str(minor) for minor in stable_minors),
                *(minor.freethreaded_selector for minor in freethreaded_linux),
            )
        )
    )
    sdist_abi = optimized_abi(info, str(primary))
    builds: dict[str, dict[str, Any]] = {}
    for runner in NATIVE_BUILD_RUNNERS if has_rust else PURE_BUILD_RUNNERS:
        for abi in [*optimized, 'abi3t'] if has_rust else optimized:
            selector = {'optimized': '*', 'abi3t': 'cp315t-*'}.get(abi, f'{abi}-*')
            builds[f'{NATIVE_BUILD_RUNNERS[runner]}, {abi}'] = {
                'runner': runner,
                'abi': abi,
                'cibw-build': selector,
                'sdist': has_rust and runner == LINUX_TEST_RUNNER and abi == sdist_abi,
                'pgo-build': '',
                'release-swap-mib': info['release-swap-mib'].get(runner, 0),
            }
    if pgo := info.get('pgo'):
        pgo_builds = pgo['builds'] if 'builds' in pgo else [pgo['build']]
        for pgo_build in pgo_builds:
            platform = pgo_build.split('-', maxsplit=1)[1]
            pgo_runner = {
                'manylinux_x86_64': LINUX_TEST_RUNNER,
                'manylinux_aarch64': 'ubuntu-26.04-arm',
            }.get(platform)
            if pgo_runner is None:
                fail(f'{package}: PGO wheel platform is not qualified: {platform}')
            (owner,) = (
                cell
                for cell in builds.values()
                if cell['runner'] == pgo_runner
                and cell['abi'] != 'abi3t'
                and fnmatchcase(pgo_build, cell['cibw-build'])
            )
            if owner['pgo-build']:
                fail(f'{package}: two PGO wheels assigned to the same build')
            owner['pgo-build'] = pgo_build

    for cell in builds.values():
        tests = [
            test
            for test in test_matrix
            if cell['abi'] == optimized_abi(info, str(test['python-version']))
            and (not has_rust or test['os'] == cell['runner'])
        ]
        batches = {}
        for runner in dict.fromkeys(test['os'] for test in tests):
            runtimes = [test for test in tests if test['os'] == runner]
            batch_size = info['test-batch-size'] or len(runtimes)
            for start in range(0, len(runtimes), batch_size):
                batch = runtimes[start : start + batch_size]
                versions = ', '.join(str(test['python-version']) for test in batch)
                batches[f'{versions}, {NATIVE_BUILD_RUNNERS[runner]}'] = {
                    'os': runner,
                    'runtimes': batch,
                    'primary': next((test for test in batch if test['primary']), None),
                    'typecheck': next(
                        (test for test in batch if test['typecheck']), None
                    ),
                }
        cell['tests'] = batches
        cell['test-batches'] = list(batches)

    plan = {
        'type': info['type'],
        'import-name': info['import-name'],
        'publishable': info['publishable'],
        'crate': info.get('crate', ''),
        'submodules': package in submodule_consumers(),
        'primary-python': str(primary),
        'provider-only': False,
        'builds': builds,
        'build-targets': list(builds),
        'rust-toolchain': (
            rust_toolchain_channel(package)
            if has_rust or 'rust' in info['test-tools']
            else ''
        ),
        'wheel-test-command': info.get('wheel-test-command', ''),
        'test-tools': info['test-tools'],
        'docs-check': info['docs-check'],
    }
    if freethreaded_exclusion is not None:
        plan['freethreaded-test-exclusion'] = freethreaded_exclusion
    return plan


def validation_builds(
    info: dict[str, Any],
    plan: dict[str, Any],
    required_by_target: dict[str, list[str]],
) -> dict[str, dict[str, Any]]:
    """Keep fast Linux x64 validation wheels/tests plus any consumer-required wheels."""
    has_rust = bool(info.get('crate'))
    primary = plan['primary-python']
    allowed: set[str] = {primary, f'{primary}t'}
    if info['typecheck-python']:
        allowed.add(info['typecheck-python'])
    builds = {}
    for name, cell in plan['builds'].items():
        runner, abi = cell['runner'], cell['abi']
        extra_runtimes = required_by_target.get(name, [])
        if abi == 'abi3t' and not extra_runtimes:
            continue
        if runner != LINUX_TEST_RUNNER and not extra_runtimes:
            continue
        filtered_batches: dict[str, Any] = {}
        kept_runtimes: dict[str, None] = {}
        if runner == LINUX_TEST_RUNNER:
            for batch in cell['tests'].values():
                if batch['os'] != LINUX_TEST_RUNNER:
                    continue
                runtimes = [
                    test
                    for test in batch['runtimes']
                    if test['python-version'] in allowed
                ]
                if not runtimes:
                    continue
                versions = ', '.join(str(test['python-version']) for test in runtimes)
                key = f'{versions}, {NATIVE_BUILD_RUNNERS[runner]}'
                filtered_batches[key] = {
                    **batch,
                    'runtimes': runtimes,
                    'primary': next((t for t in runtimes if t['primary']), None),
                    'typecheck': next((t for t in runtimes if t['typecheck']), None),
                }
                for test in runtimes:
                    kept_runtimes[str(test['python-version'])] = None
        for runtime in extra_runtimes:
            kept_runtimes[runtime] = None
        if not kept_runtimes:
            continue
        updated = {
            **cell,
            'tests': filtered_batches,
            'test-batches': list(filtered_batches),
        }
        if has_rust:
            updated['cibw-build'] = ' '.join(
                f'{cpython_abi(v)}-*' for v in kept_runtimes
            )
        builds[name] = updated
    return builds


def provider_builds(
    plan: dict[str, Any], required_by_target: dict[str, list[str]]
) -> dict[str, dict[str, Any]]:
    """Build only the wheels an unchanged provider must supply to downstream consumers."""
    builds = {}
    for name, cell in plan['builds'].items():
        req_runtimes = required_by_target.get(name, [])
        if not req_runtimes:
            continue
        builds[name] = {
            **cell,
            'cibw-build': ' '.join(f'{cpython_abi(v)}-*' for v in req_runtimes),
            'sdist': False,
            'tests': {},
            'test-batches': [],
        }
    return builds


def has_kani_proofs(package: str) -> bool:
    src_dir = Path(package) / 'src'
    if not src_dir.is_dir():
        return False
    return any(
        re.search(r'#\s*\[\s*kani\s*::\s*proof\b', source.read_text())
        for source in src_dir.rglob('*.rs')
    )


CODEQL_LANGUAGES = ('actions', 'javascript-typescript', 'python', 'rust')
_JS_TS_SUFFIXES = ('.js', '.jsx', '.ts', '.tsx', '.mjs', '.cjs', '.mts', '.cts')
_JS_TS_NAMES = frozenset({'package.json', 'bun.lock', 'tsconfig.json'})
_CODEQL_GLOBAL_PATHS = frozenset({
    '.github/codeql.yaml',
    '.github/workflows/nightly.yaml',
})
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


def codeql_languages_for_paths(paths: Sequence[str]) -> list[str]:
    """Select CodeQL languages impacted by changed repository paths."""
    selected: set[str] = set()
    for raw in paths:
        path = raw.strip()
        if not path:
            continue
        if path in _CODEQL_GLOBAL_PATHS:
            return list(CODEQL_LANGUAGES)
        if path.startswith(('.github/workflows/', '.github/actions/')):
            selected.add('actions')
        if path.endswith(_JS_TS_SUFFIXES) or Path(path).name in _JS_TS_NAMES:
            selected.add('javascript-typescript')
        if (
            path.endswith(('.py', '.pyi', '/pyproject.toml'))
            or path == 'pyproject.toml'
            or path.startswith('.github/codeql/python/')
        ):
            selected.add('python')
        if (
            path.endswith(('.rs', '/Cargo.toml'))
            or path in ROOT_RUST_PATHS | {'clippy.toml'}
            or path.startswith(('.cargo/', '.github/codeql/rust/', 'vendor/'))
        ):
            selected.add('rust')
    return [lang for lang in CODEQL_LANGUAGES if lang in selected]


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


def run_nightly(changed_paths_file: Path | None = None) -> None:
    catalog = load_uv_catalog()
    test_packages = list_packages('test')
    crates = {pkg: crate for pkg, crate in rust_packages().items() if '/' not in pkg}
    all_packages = sorted(set(test_packages) | crates.keys(), key=ci_package_sort_key)
    package_filter = os.environ.get('PACKAGE_FILTER', '').strip()
    if package_filter:
        if package_filter not in all_packages:
            fail(f'unknown package {package_filter!r}')
        all_packages = [package_filter]
    changed_paths = (
        changed_paths_file.read_text().splitlines()
        if changed_paths_file is not None
        else None
    )
    codeql_languages, asan_selected, kani_selected, typing_selected = (
        select_nightly_targets(all_packages, changed_paths)
    )
    primary = max(available_stable_cpython_minors(catalog, freethreaded=False))
    submodules = submodule_consumers()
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
                'import-name': info['import-name'],
                'submodules': package in submodules,
                'primary-python': str(primary),
                'rust-toolchain': rust_toolchain_channel(package),
                'asan-jobs': '' if asan['jobs'] is None else str(asan['jobs']),
                'asan-swap-mib': asan['swap-mib'],
            })
        if package in kani_selected and has_kani_proofs(package):
            kani_checks.append({'package': package, 'crate': crates[package]})
    typing_packages = [
        p for p in all_packages if p in test_packages and p in typing_selected
    ]
    audit_python_packages = [p for p in all_packages if p in test_packages]
    write_outputs({
        'codeql-languages': json.dumps(codeql_languages, separators=(',', ':')),
        'asan-packages': json.dumps(asan_packages, separators=(',', ':')),
        'kani-checks': json.dumps(kani_checks, separators=(',', ':')),
        'kani-submodules': json.dumps(
            any(item['package'] in submodules for item in kani_checks)
        ),
        'typing-packages': json.dumps(typing_packages, separators=(',', ':')),
        'audit-python-packages': json.dumps(
            audit_python_packages, separators=(',', ':')
        ),
        'primary-python': str(primary),
        'rust-toolchain': rust_toolchain_channel('.'),
    })


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--nightly',
        action='store_true',
        help='Emit full-monorepo plan for the nightly assurance workflow.',
    )
    parser.add_argument(
        '--changed-paths',
        type=Path,
        default=None,
        help='Optional newline-separated changed paths file to scope --nightly runs.',
    )
    args = parser.parse_args()
    if args.nightly:
        run_nightly(args.changed_paths)
        return
    selection = json.load(sys.stdin)
    catalog = load_uv_catalog()
    test_packages = set(list_packages('test'))
    crates = rust_packages()
    selected = {
        item['package'] for item in selection if item['package'] in test_packages
    }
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
    infos = {p: package_info(p) for p in sorted(selected | providers)}
    plans = {
        p: resolve_matrix(p, catalog=catalog) for p in sorted(selected | providers)
    }
    ref = os.environ.get('GITHUB_REF', '')
    full_wheel_matrix = os.environ.get('FULL_WHEEL_MATRIX') == 'true'
    # Filter non-provider selected packages first so providers only build wheels
    # actually consumed by the kept consumer test batches.
    for package in sorted(selected - providers):
        plan = plans[package]
        if (
            plan['type'] != 'rust'
            and not full_wheel_matrix
            and not ref.startswith(f'refs/tags/{package}/')
        ):
            plan['builds'] = validation_builds(infos[package], plan, {})
            plan['build-targets'] = list(plan['builds'])
    required_by_provider: dict[str, dict[str, list[str]]] = {
        provider: {} for provider in providers
    }
    for consumer, provider in siblings.items():
        plans[consumer]['wheel-provider'] = provider
        provider_info = infos[provider]
        for build in plans[consumer]['builds'].values():
            for batch in build['tests'].values():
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
                    if target not in plans[provider]['builds']:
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
            plan['provider-only'] = True
            plan['builds'] = provider_builds(plan, required_by_provider[package])
            plan['build-targets'] = list(plan['builds'])
        elif (
            plan['type'] != 'rust'
            and not full_wheel_matrix
            and not ref.startswith(f'refs/tags/{package}/')
        ):
            plan['builds'] = validation_builds(
                infos[package], plan, required_by_provider[package]
            )
            plan['build-targets'] = list(plan['builds'])
    checks = [
        {'package': item['package'], 'crate': crates[item['package']]}
        for item in selection
        if item['package'] in crates and item['package'] in test_packages
    ]
    primary = max(available_stable_cpython_minors(catalog, freethreaded=False))
    write_outputs({
        'plans': json.dumps(plans, separators=(',', ':')),
        'packages': json.dumps(
            sorted(selected - providers - siblings.keys(), key=ci_package_sort_key)
        ),
        'providers': json.dumps(sorted(providers)),
        'consumers': json.dumps(sorted(siblings)),
        'rust-checks': json.dumps(checks, separators=(',', ':')),
        'rust-submodules': json.dumps(
            any(item['package'] in submodule_consumers() for item in checks)
        ),
        'primary-python': str(primary),
        'rust-toolchain': rust_toolchain_channel('.'),
    })


if __name__ == '__main__':
    main()
