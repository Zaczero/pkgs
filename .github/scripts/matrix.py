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
* Gometry and h2corn validation build all Linux x64 ABIs. Other runners build
  the ABIs used by installed tests or needed by sibling consumers, with a
  newest-runtime smoke wheel on otherwise untested hosts. A package tag or
  ``FULL_WHEEL_MATRIX=true`` restores every ABI for the selected package.
* Development dependencies are installed for every cell. Packages whose native
  tooling lacks free-threaded builds supply a compatible ``freethreaded`` group.

Usage (from repo root):

    python3 .github/scripts/route_packages.py < changed-paths.txt |
        python3 .github/scripts/matrix.py
"""

from __future__ import annotations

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
from route_packages import reverse_uv_consumers, rust_packages, submodule_consumers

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
VALIDATION_WHEEL_PACKAGES = {'gometry', 'h2corn'}
SMOKE_ONLY_RUNNERS = {'macos-26-intel': '', 'windows-11-vs2026-arm': 't'}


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


def optimized_abi(package: str, runtime: str) -> str:
    # Seven consecutive Gometry release-dist builds exceed the hosted job limit.
    # Keep both Linux libcs on the same runner, but never combine interpreters.
    return cpython_abi(runtime) if package == 'gometry' else 'optimized'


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
            optimized_abi(package, version)
            for version in (
                *(str(minor) for minor in stable_minors),
                *(minor.freethreaded_selector for minor in freethreaded_linux),
            )
        )
    )
    builds: dict[str, dict[str, Any]] = {}
    for runner in NATIVE_BUILD_RUNNERS if has_rust else PURE_BUILD_RUNNERS:
        for abi in [*optimized, 'abi3t'] if has_rust else optimized:
            selector = {'optimized': '*', 'abi3t': 'cp315t-*'}.get(abi, f'{abi}-*')
            builds[f'{NATIVE_BUILD_RUNNERS[runner]}, {abi}'] = {
                'runner': runner,
                'abi': abi,
                'cibw-build': selector,
                'sdist': has_rust
                and runner == LINUX_TEST_RUNNER
                and abi == optimized[0],
                'pgo-build': '',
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
            if cell['abi'] == optimized_abi(package, str(test['python-version']))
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
        'builds': builds,
        'build-targets': list(builds),
        'rust-toolchain': (
            rust_toolchain_channel(package)
            if has_rust or 'rust' in info['test-tools']
            else ''
        ),
        'wheel-test-command': info.get('wheel-test-command', ''),
        'test-tools': info['test-tools'],
    }
    if freethreaded_exclusion is not None:
        plan['freethreaded-test-exclusion'] = freethreaded_exclusion
    return plan


def validation_builds(
    package: str, plan: dict[str, Any], required: set[str]
) -> dict[str, dict[str, Any]]:
    """Keep every assigned test batch and consumer wheel, plus a native smoke path."""
    builds = {}
    for name, cell in plan['builds'].items():
        runner, abi = cell['runner'], cell['abi']
        if runner == LINUX_TEST_RUNNER or name in required:
            builds[name] = cell
            continue
        if abi == 'abi3t':
            continue
        runtimes = dict.fromkeys(
            test['python-version']
            for batch in cell['tests'].values()
            for test in batch['runtimes']
        )
        if runner in SMOKE_ONLY_RUNNERS:
            runtime = plan['primary-python'] + SMOKE_ONLY_RUNNERS[runner]
            if abi == optimized_abi(package, runtime):
                runtimes[runtime] = None
        if runtimes:
            builds[name] = {
                **cell,
                'cibw-build': ' '.join(f'{cpython_abi(v)}-*' for v in runtimes),
            }
    return builds


def main() -> None:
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
    plans = {
        p: resolve_matrix(p, catalog=catalog) for p in sorted(selected | providers)
    }
    required: dict[str, set[str]] = {provider: set() for provider in providers}
    for consumer, provider in siblings.items():
        plans[consumer]['wheel-provider'] = provider
        for build in plans[consumer]['builds'].values():
            for batch in build['tests'].values():
                abis = list(
                    dict.fromkeys(
                        optimized_abi(provider, test['python-version'])
                        for test in batch['runtimes']
                    )
                )
                for abi in abis:
                    target = f'{NATIVE_BUILD_RUNNERS[batch["os"]]}, {abi}'
                    if target not in plans[provider]['builds']:
                        fail(f'{consumer}: no {provider} wheel producer for {target}')
                    required[provider].add(target)
                # download-artifact accepts minimatch brace patterns. Do not mix in
                # stable-ABI wheels: they are also compatible on the newest CPythons.
                batch['provider-abis'] = (
                    abis[0] if len(abis) == 1 else '{' + ','.join(abis) + '}'
                )
    ref = os.environ.get('GITHUB_REF', '')
    full_wheel_matrix = os.environ.get('FULL_WHEEL_MATRIX') == 'true'
    for package, plan in plans.items():
        if package not in selected:
            plan['builds'] = {
                name: cell
                for name, cell in plan['builds'].items()
                if name in required[package]
            }
        elif (
            package in VALIDATION_WHEEL_PACKAGES
            and not full_wheel_matrix
            and not ref.startswith(f'refs/tags/{package}/')
        ):
            plan['builds'] = validation_builds(
                package, plan, required.get(package, set())
            )
        else:
            continue
        plan['build-targets'] = list(plan['builds'])
    checks = [
        {'package': item['package'], 'crate': crates[item['package']]}
        for item in selection
        if item['package'] in crates and item['package'] in test_packages
    ]
    kani_checks = [
        item
        for item in checks
        if any(
            re.search(r'#\s*\[\s*kani\s*::\s*proof\b', source.read_text())
            for source in (Path(item['package']) / 'src').rglob('*.rs')
        )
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
        'kani-checks': json.dumps(kani_checks, separators=(',', ':')),
        'rust-submodules': json.dumps(
            any(item['package'] in submodule_consumers() for item in checks)
        ),
        'kani-submodules': json.dumps(
            any(item['package'] in submodule_consumers() for item in kani_checks)
        ),
        'primary-python': str(primary),
        'rust-toolchain': rust_toolchain_channel('.'),
    })


if __name__ == '__main__':
    main()
