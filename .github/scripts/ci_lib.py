"""Shared package catalog, dependency graph, path routing, and tool pins for CI."""

from __future__ import annotations

import os
import re
import tomllib
from collections import defaultdict
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Never, assert_never

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

# Single source of truth for pinned CI checker versions.
PYRIGHT_VERSION = '1.1.414'
TY_VERSION = '1.3.0'
PYREFLY_VERSION = '1.5.2'

CODEQL_LANGUAGES = ('actions', 'javascript-typescript', 'python', 'rust')
ROOT_RUST_PATHS = frozenset({'Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml'})
JS_TS_SUFFIXES = ('.js', '.jsx', '.ts', '.tsx', '.mjs', '.cjs', '.mts', '.cts', '.html')
JS_TS_NAMES = frozenset({'package.json', 'bun.lock', 'tsconfig.json'})

IGNORED_PATHS = re.compile(
    r'\.md$'
    r'|^(?:[^/]+/)?(?:docs|overrides)/'
    r'|^tools/docs/'
    r'|^[^/]+/properdocs\.yml$'
    r'|^(?:[^/]+/)?(?:bench|benches|benchmarks)/'
    r'|^(?:[^/]+/)?benchmark\.py$'
    r'|^tools/benchmark\.py$'
    r'|^[^/]+/tools/(?:benchmark_report\.py|wasm\.ts)$'
    r'|^(?:ruff\.toml|rustfmt\.toml|shell\.nix|package\.json|bun\.lock|tsconfig\.json|pyproject\.toml)$'
)
TOOLING_PATHS = re.compile(
    r'^(?:\.github/|tools/|package\.json$|bun\.lock$|tsconfig\.json$|pyproject\.toml$|ruff\.toml$|shell\.nix$)'
    r'|^[^/]+/pyproject\.toml$'
    r'|^(?:[^/]+/)?(?:docs|overrides)/'
    r'|^(?:[^/]+/)?tools/docs/'
    r'|^[^/]+/properdocs\.yml$'
    r'|^[^/]+/tests/(?:test_public_docs\.py|tooling/)'
    r'|\.ts$'
)

VALID_CI_KEYS = frozenset({
    'asan',
    'docs-check',
    'freethreaded-test-exclusion',
    'pgo',
    'release-swap-mib',
    'sdist-staging',
    'split-wheel-abis',
    'test-batch-size',
    'test-once',
    'test-tools',
    'typecheck-check',
    'typecheck-test-tools',
    'typecheck-python',
    'wheel-test-submodules',
})

_PYO3_CRATE_NAMES = frozenset({'pyo3', 'pyo3-build-config', 'pyo3-ffi'})


def fail(message: str) -> Never:
    raise SystemExit(message)


def load_toml(path: Path) -> dict[str, Any]:
    with path.open('rb') as file:
        return tomllib.load(file)


def write_outputs(outputs: Mapping[str, object]) -> None:
    normalized = {
        key: str(value).lower() if isinstance(value, bool) else value
        for key, value in outputs.items()
    }
    for key, value in normalized.items():
        print(f'{key}={value}')

    output_path = os.environ.get('GITHUB_OUTPUT')
    if output_path is not None:
        with Path(output_path).open('a', encoding='utf-8') as file:
            for key, value in normalized.items():
                text = str(value)
                if '\n' in text:
                    delimiter = 'PKGS_OUTPUT'
                    while delimiter in text.splitlines():
                        delimiter += '_'
                    file.write(f'{key}<<{delimiter}\n{text}\n{delimiter}\n')
                else:
                    file.write(f'{key}={text}\n')


def ci_package_sort_key(package: str) -> tuple[bool, str]:
    """Put native builds ahead of pure-Python matrix entries."""
    return (not (Path(package) / 'Cargo.toml').is_file(), package)


def rust_packages() -> dict[str, str]:
    """Map all Cargo workspace member paths (including nested native/*) to crate names."""
    workspace = load_toml(Path('Cargo.toml'))['workspace']
    excluded = set(workspace.get('exclude', []))
    return {
        member: load_toml(Path(member) / 'Cargo.toml')['package']['name']
        for pattern in workspace['members']
        for path in sorted(Path('.').glob(pattern))
        if (member := path.as_posix()) not in excluded
    }


def standalone_rust_packages() -> dict[str, str]:
    """Map top-level pure-Rust workspace members (without pyproject.toml) to crate names."""
    return {
        member: crate
        for member, crate in rust_packages().items()
        if '/' not in member and not (Path(member) / 'pyproject.toml').is_file()
    }


def list_packages(
    kind: Literal['release', 'python', 'rust', 'test'] = 'release',
) -> list[str]:
    """List monorepo packages by capability set.

    - ``release``: dynamic-version Python packages eligible for release tags.
    - ``python``: all testable Python packages (including static-version tooling).
    - ``rust``: standalone top-level pure-Rust crates (excludes indirect ``native/*``).
    - ``test``: union of ``python`` and ``rust`` in CI scheduling order.
    """
    if kind == 'release':
        packages = []
        for pyproject in sorted(Path('.').glob('*/pyproject.toml')):
            project = load_toml(pyproject).get('project', {})
            if 'version' in project.get('dynamic', []) and not any(
                classifier.startswith('Private ::')
                for classifier in project.get('classifiers', [])
            ):
                packages.append(pyproject.parent.name)
        return packages

    if kind == 'python':
        packages = []
        for pyproject in sorted(Path('.').glob('*/pyproject.toml')):
            project = load_toml(pyproject).get('project', {})
            if 'version' in project.get('dynamic', []) or 'version' in project:
                packages.append(pyproject.parent.name)
        return sorted(packages, key=ci_package_sort_key)

    if kind == 'rust':
        return sorted(standalone_rust_packages())

    if kind == 'test':
        combined = set(list_packages('python')) | set(standalone_rust_packages())
        return sorted(combined, key=ci_package_sort_key)

    assert_never(kind)


def package_path(package: str) -> Path:
    path = Path(package)
    if path.name != package or not any(
        (path / manifest).is_file() for manifest in ('pyproject.toml', 'Cargo.toml')
    ):
        valid = ', '.join(
            sorted({
                item.parent.name
                for pattern in ('*/pyproject.toml', '*/Cargo.toml')
                for item in Path('.').glob(pattern)
            })
        )
        fail(f'unknown package {package!r}; valid packages: {valid}')
    return path


def read_python_version(path: Path) -> str:
    match = re.search(
        r"""(?m)^__version__\s*=\s*(['"])([^'"]+)\1[ \t]*$""",
        path.read_text(encoding='utf-8'),
    )
    if match is None:
        fail(f'could not find __version__ in {path}')
    return match.group(2)


def _crate_uses_pyo3(manifest: Mapping[str, Any]) -> bool:
    tables = [manifest, *manifest.get('target', {}).values()]
    for table in tables:
        if not isinstance(table, dict):
            continue
        for kind in ('dependencies', 'build-dependencies', 'dev-dependencies'):
            deps = table.get(kind, {})
            if isinstance(deps, dict) and (_PYO3_CRATE_NAMES & deps.keys()):
                return True
    return False


def _parse_asan_config(package: str, raw: Any) -> dict[str, int | None]:
    if raw is None:
        return {'jobs': None, 'swap-mib': 0}
    if not isinstance(raw, dict):
        fail(f'{package}: ci.asan must be a table')
    unknown = set(raw) - {'jobs', 'swap-mib'}
    if unknown:
        fail(f'{package}: unknown ci.asan keys: {", ".join(sorted(unknown))}')
    jobs = raw.get('jobs')
    if jobs is not None and (type(jobs) is not int or jobs < 1):
        fail(f'{package}: ci.asan.jobs must be a positive integer')
    swap_mib = raw.get('swap-mib', 0)
    if type(swap_mib) is not int or swap_mib < 0:
        fail(f'{package}: ci.asan.swap-mib must be a non-negative integer')
    return {'jobs': jobs, 'swap-mib': swap_mib}


def _string_list(package: str, ci: dict[str, Any], key: str) -> list[str]:
    value = ci.get(key, [])
    if not isinstance(value, list) or any(
        not isinstance(part, str) or not part.strip() for part in value
    ):
        fail(f'{package}: {key} must be a list of non-empty strings')
    return value


def package_info(package: str) -> dict[str, Any]:
    path = package_path(package)
    if not (path / 'pyproject.toml').is_file():
        manifest = load_toml(path / 'Cargo.toml')
        cargo = manifest['package']
        ci = cargo.get('metadata', {}).get('ci', {})
        asan = _parse_asan_config(package, ci.get('asan'))
        return {
            'import-name': '',
            'publishable': False,
            'package': package,
            'freethreaded-group': 'dev',
            'requires-python': '',
            'type': 'rust',
            'needs-python': _crate_uses_pyo3(manifest),
            'version': cargo['version'],
            'version-path': (path / 'Cargo.toml').as_posix(),
            'crate': cargo['name'],
            'split-wheel-abis': False,
            'asan': asan,
            'release-swap-mib': {},
            'docs-check': [],
        }

    pyproject = load_toml(path / 'pyproject.toml')
    project = pyproject['project']
    dependency_groups = pyproject.get('dependency-groups', {})
    freethreaded_group = (
        'freethreaded' if 'freethreaded' in dependency_groups else 'dev'
    )
    requires_python = project.get('requires-python', '')
    publishable = package in list_packages('release')
    cargo_toml = path / 'Cargo.toml'
    ci = pyproject.get('tool', {}).get('ci', {})
    unknown_ci = set(ci) - VALID_CI_KEYS
    if unknown_ci:
        fail(f'{package}: unknown [tool.ci] keys: {", ".join(sorted(unknown_ci))}')
    test_tools = ci.get('test-tools', [])
    if not isinstance(test_tools, list) or any(tool != 'rust' for tool in test_tools):
        fail(f'{package}: test-tools must be a list of supported tools: rust')
    test_batch_size = ci.get('test-batch-size')
    if test_batch_size is not None and (
        type(test_batch_size) is not int or test_batch_size < 1
    ):
        fail(f'{package}: test-batch-size must be a positive integer')
    typecheck_python = ci.get('typecheck-python')
    if typecheck_python is not None and (
        not isinstance(typecheck_python, str) or not typecheck_python.strip()
    ):
        fail(f'{package}: typecheck-python must name a Python minor version')
    split_wheel_abis = ci.get('split-wheel-abis', False)
    if type(split_wheel_abis) is not bool:
        fail(f'{package}: split-wheel-abis must be a boolean')
    asan = _parse_asan_config(package, ci.get('asan'))
    release_swap_mib = ci.get('release-swap-mib', {})
    if not isinstance(release_swap_mib, dict) or any(
        not isinstance(runner, str)
        or not runner.strip()
        or type(mib) is not int
        or mib < 0
        for runner, mib in release_swap_mib.items()
    ):
        fail(
            f'{package}: release-swap-mib must map runner labels to '
            f'non-negative MiB integers'
        )
    test_once = _string_list(package, ci, 'test-once')
    for test in test_once:
        suite = Path(test)
        if (
            not suite.is_relative_to('tests')
            or '..' in suite.parts
            or not (path / suite).exists()
        ):
            fail(
                f'{package}: test-once must name an existing suite under tests/: {test}'
            )
    typecheck_test_tools = _string_list(package, ci, 'typecheck-test-tools')
    if any(tool != 'rust' for tool in typecheck_test_tools):
        fail(f'{package}: typecheck-test-tools supports only rust')
    for key in ('sdist-staging', 'wheel-test-submodules'):
        if type(ci.get(key, False)) is not bool:
            fail(f'{package}: {key} must be a boolean')
    common: dict[str, Any] = {
        'publishable': publishable,
        'package': package,
        'needs-python': True,
        'freethreaded-group': freethreaded_group,
        'requires-python': requires_python,
        'test-tools': test_tools,
        'test-batch-size': test_batch_size,
        'typecheck-python': typecheck_python,
        'split-wheel-abis': split_wheel_abis,
        'asan': asan,
        'release-swap-mib': release_swap_mib,
        'docs-check': _string_list(package, ci, 'docs-check'),
        'test-once': test_once,
        'typecheck-check': _string_list(package, ci, 'typecheck-check'),
        'typecheck-test-tools': typecheck_test_tools,
        'sdist-staging': ci.get('sdist-staging', False),
        'wheel-test-submodules': ci.get('wheel-test-submodules', False),
    }
    exclusion = ci.get('freethreaded-test-exclusion')
    if exclusion is not None:
        if not isinstance(exclusion, str) or not exclusion.strip():
            fail(f'{package}: freethreaded-test-exclusion must explain the blocker')
        common['freethreaded-test-exclusion'] = exclusion

    if cargo_toml.is_file():
        cargo = load_toml(cargo_toml)['package']
        module_name = pyproject['tool']['maturin']['module-name']
        import_name = module_name.split('.', maxsplit=1)[0]
        wheel_test = (
            pyproject
            .get('tool', {})
            .get('cibuildwheel', {})
            .get('test-command', f'python -c "import {import_name}"')
        )
        if isinstance(wheel_test, list):
            wheel_test = ' && '.join(wheel_test)
        result: dict[str, Any] = {
            **common,
            'import-name': import_name,
            'type': 'python-rust',
            'version': cargo['version'],
            'version-path': cargo_toml.as_posix(),
            'crate': cargo['name'],
            'wheel-test-command': wheel_test.strip(),
        }
        if 'pgo' in ci:
            result['pgo'] = ci['pgo']
        return result

    if 'version' not in project.get('dynamic', []):
        packages = (
            pyproject
            .get('tool', {})
            .get('hatch', {})
            .get('build', {})
            .get('targets', {})
            .get('wheel', {})
            .get('packages')
        )
        if packages is None:
            import_name = project['name'].replace('-', '_')
        elif (
            not isinstance(packages, list)
            or len(packages) != 1
            or not isinstance(packages[0], str)
            or not packages[0]
        ):
            fail(f'{package}: expected exactly one Hatch wheel package')
        else:
            import_name = Path(packages[0]).name
        return {
            **common,
            'import-name': import_name,
            'type': 'python',
            'version': str(project['version']),
        }

    version_path = path / pyproject['tool']['hatch']['version']['path']
    return {
        **common,
        'import-name': version_path.relative_to(path).parts[0],
        'type': 'python',
        'version': read_python_version(version_path),
        'version-path': version_path.as_posix(),
    }


def python_source_root(package: str | Path) -> Path:
    """Return the importable Python source root directory for a package."""
    path = Path(package)
    pyproject = load_toml(path / 'pyproject.toml')
    maturin_src = pyproject.get('tool', {}).get('maturin', {}).get('python-source')
    if isinstance(maturin_src, str) and maturin_src:
        return path / maturin_src
    if (path / 'python').is_dir():
        return path / 'python'
    return path


def package_source_roots(package_dir: Path) -> list[Path]:
    """Return concrete package directories shipped in a Python wheel."""
    pyproject_path = package_dir / 'pyproject.toml'
    if not pyproject_path.is_file():
        return []
    pyproject = load_toml(pyproject_path)
    project = pyproject.get('project', {})
    maturin = pyproject.get('tool', {}).get('maturin', {})
    if 'module-name' in maturin:
        source_root = package_dir / maturin.get('python-source', '.')
        import_name = str(maturin['module-name']).split('.', maxsplit=1)[0]
        candidate = source_root / import_name
        return [candidate] if candidate.is_dir() else []

    hatch_packages = (
        pyproject
        .get('tool', {})
        .get('hatch', {})
        .get('build', {})
        .get('targets', {})
        .get('wheel', {})
        .get('packages')
    )
    if isinstance(hatch_packages, list) and hatch_packages:
        return [
            package_dir / item
            for item in hatch_packages
            if isinstance(item, str) and (package_dir / item).is_dir()
        ]

    name = str(project.get('name', package_dir.name)).replace('-', '_')
    candidate = package_dir / name
    return [candidate] if candidate.is_dir() else []


def local_uv_dependencies(package: str) -> list[tuple[str, str, Path]]:
    """Return (uv_name, dep_dir, python_source_root) for local sibling [tool.uv.sources]."""
    repo = Path.cwd().resolve()
    pyproject = load_toml(Path(package) / 'pyproject.toml')
    sources = pyproject.get('tool', {}).get('uv', {}).get('sources', {})
    if not isinstance(sources, dict):
        return []
    deps: list[tuple[str, str, Path]] = []
    for uv_name, source in sources.items():
        if not isinstance(source, dict):
            continue
        raw_path = source.get('path')
        if not isinstance(raw_path, str) or not raw_path:
            continue
        resolved = (Path(package) / raw_path).resolve()
        try:
            rel = resolved.relative_to(repo)
        except ValueError:
            continue
        if rel.parts and (repo / rel.parts[0] / 'pyproject.toml').is_file():
            dep = rel.parts[0]
            deps.append((uv_name, dep, python_source_root(dep)))
    return deps


def reverse_uv_consumers(python_packages: Sequence[str]) -> dict[str, set[str]]:
    """Map dependency package -> set of consumers that pin it via tool.uv.sources."""
    consumers: dict[str, set[str]] = defaultdict(set)
    pending = list(python_packages)
    visited: set[str] = set()
    while pending:
        consumer = pending.pop()
        if consumer in visited:
            continue
        visited.add(consumer)
        if not (Path(consumer) / 'pyproject.toml').is_file():
            continue
        for _, dep, _ in local_uv_dependencies(consumer):
            consumers[dep].add(consumer)
            pending.append(dep)
    return dict(consumers)


def reverse_rust_consumers() -> dict[str, set[str]]:
    """Follow local Cargo dependencies, including inherited and target-specific ones."""
    repo = Path.cwd().resolve()
    workspace = load_toml(Path('Cargo.toml'))['workspace']
    consumers: dict[str, set[str]] = defaultdict(set)
    pending = list(rust_packages())
    visited: set[str] = set()
    while pending:
        member = pending.pop()
        if member in visited:
            continue
        visited.add(member)
        manifest = load_toml(Path(member) / 'Cargo.toml')
        for table in (manifest, *manifest.get('target', {}).values()):
            if not isinstance(table, dict):
                continue
            for kind in ('dependencies', 'build-dependencies', 'dev-dependencies'):
                for name, dependency in table.get(kind, {}).items():
                    if not isinstance(dependency, dict):
                        continue
                    base = repo / member
                    if dependency.get('workspace'):
                        dependency = workspace['dependencies'][name]
                        base = repo
                    if isinstance(dependency, dict) and 'path' in dependency:
                        path = (base / dependency['path']).resolve()
                        if path.is_relative_to(repo):
                            dependency_path = path.relative_to(repo).as_posix()
                            consumers[dependency_path].add(member)
                            pending.append(dependency_path)
    return dict(consumers)


@cache
def submodule_consumers(*, source_uv: bool = False) -> set[str]:
    """Follow Cargo source inputs, plus uv sources only when uv will build them."""
    consumers = reverse_rust_consumers()
    packages = set(rust_packages()) | consumers.keys()
    required = {
        package
        for package in packages
        if load_toml(Path(package) / 'Cargo.toml')
        .get('package', {})
        .get('metadata', {})
        .get('ci', {})
        .get('submodules', False)
    }
    if source_uv:
        for dependency, uv_consumers in reverse_uv_consumers(
            list_packages('python')
        ).items():
            consumers.setdefault(dependency, set()).update(uv_consumers)
    pending = list(required)
    while pending:
        for consumer in consumers.get(pending.pop(), ()):
            if consumer not in required:
                required.add(consumer)
                pending.append(consumer)
    return required


# These services are tested and deployed locally, not by hosted runners.
RJAI_SERVICES = (
    'rjai/web/',
    'rjai/playground/',
    'rjai/tools/linux-ci/setup-playground.sh',
)


def _rjai_path(path: str) -> bool:
    # Separate workspace, not a root crate or a wheel provider.
    return path.startswith('rjai/') or bool(
        re.fullmatch(r'\.github/workflows/rjai(?:-[^/]+)?\.yaml', path)
    )


def filter_changed_paths(paths: Iterable[str]) -> list[str]:
    """Normalize paths for the package matrix, excluding separately checked inputs."""
    filtered: list[str] = []
    for raw in paths:
        path = raw.strip()
        if _rjai_path(path):
            continue
        # Vendored crates use include_str! on Markdown, including their README.
        if path and (path.startswith('vendor/') or not IGNORED_PATHS.search(path)):
            filtered.append(path)
    return filtered


def _is_python_path(path: str) -> bool:
    return path.endswith(('.py', '.pyi', '/pyproject.toml')) or path in {
        'pyproject.toml',
        'ruff.toml',
    }


def _is_rust_path(path: str) -> bool:
    return (
        path.endswith(('.rs', '/Cargo.toml'))
        or path in ROOT_RUST_PATHS | {'clippy.toml'}
        or path.startswith(('.cargo/', 'vendor/'))
    )


def classify_paths(paths: Sequence[str]) -> dict[str, bool]:
    """Classify changed paths into push/PR lint & tooling triggers."""
    normalized = [
        path
        for path in map(str.strip, paths)
        if path and not path.startswith(RJAI_SERVICES)
    ]
    return {
        'rjai': any(
            _rjai_path(path)
            or path
            in {'rustfmt.toml', '.cargo/config.toml', '.github/workflows/ci.yaml'}
            for path in normalized
        ),
        'python': any(
            _is_python_path(path)
            or path == 'rjai/ruff.toml'
            or path.startswith('.github/workflows/')
            for path in normalized
        ),
        'rust': any(
            _is_rust_path(path) or path.startswith('.github/workflows/')
            for path in normalized
            if not _rjai_path(path)
        ),
        'tooling': any(
            TOOLING_PATHS.search(path)
            for path in normalized
            if not path.startswith('rjai/')
        ),
    }


def codeql_languages_for_paths(paths: Sequence[str]) -> list[str]:
    """Select CodeQL languages impacted by changed repository paths."""
    selected: set[str] = set()
    for raw in paths:
        path = raw.strip()
        if not path or path.startswith(RJAI_SERVICES):
            continue
        if path in {'.github/codeql.yaml', '.github/workflows/nightly.yaml'}:
            return list(CODEQL_LANGUAGES)
        if path.startswith(('.github/workflows/', '.github/actions/')):
            selected.add('actions')
        source = Path(path)
        if path.endswith(JS_TS_SUFFIXES) or source.name in JS_TS_NAMES:
            selected.add('javascript-typescript')
        if (_is_python_path(path) and path != 'ruff.toml') or path.startswith(
            '.github/codeql/python/'
        ):
            selected.add('python')
        # CodeQL spans independent Cargo workspaces, unlike the root package matrix.
        if (
            _is_rust_path(path)
            or source.name in ROOT_RUST_PATHS | {'clippy.toml'}
            or '.cargo' in source.parts
            or path.startswith('.github/codeql/rust/')
        ):
            selected.add('rust')
    return [lang for lang in CODEQL_LANGUAGES if lang in selected]


def route_paths(
    paths: Sequence[str],
    *,
    test_packages: set[str] | None = None,
    native_packages: set[str] | None = None,
    reverse_consumers: Mapping[str, set[str]] | None = None,
) -> list[str]:
    """Select testable packages (Python + standalone Rust) impacted by changed paths.

    - Root Cargo.toml / Cargo.lock / rust-toolchain.toml / clippy.toml / .cargo/** -> all native
    - Root .python-versions -> all Python packages
    - <pkg>/... (including nested native/*) -> owner + transitive local Python/Rust consumers
    - Anything else (shared dirs, unknown root files, .github/**) -> all test packages
    - Documentation and locally validated tooling are skipped via IGNORED_PATHS.
    """
    packages = (
        set(list_packages('test')) if test_packages is None else set(test_packages)
    )
    python_pkgs = set(list_packages('python')) & packages
    native = set(rust_packages()) if native_packages is None else set(native_packages)

    if reverse_consumers is None:
        reverse = reverse_uv_consumers(sorted(python_pkgs))
        for dependency, consumers in reverse_rust_consumers().items():
            reverse.setdefault(dependency, set()).update(consumers)
    else:
        reverse = {key: set(value) for key, value in reverse_consumers.items()}

    selected: set[str] = set()
    owners = sorted(packages | native | reverse.keys(), key=len, reverse=True)
    for path in filter_changed_paths(paths):
        if (
            path in ROOT_RUST_PATHS | {'clippy.toml'}
            or path == '.cargo'
            or path.startswith('.cargo/')
        ):
            selected.update(native)
        elif path == '.python-versions':
            selected.update(python_pkgs or packages)
        else:
            owner = next(
                (
                    name
                    for name in owners
                    if path == name or path.startswith(name + '/')
                ),
                None,
            )
            if owner is not None:
                selected.add(owner)
            else:
                selected.update(packages | native)

    pending = list(selected)
    while pending:
        for consumer in reverse.get(pending.pop(), ()):
            if consumer not in selected:
                selected.add(consumer)
                pending.append(consumer)
    return sorted(selected & packages, key=ci_package_sort_key)


def consumer_probe_source(import_name: str) -> str:
    """Return a minimal consumer script exercising public star-import & module typing."""
    return f'from {import_name} import *\nimport {import_name} as _pkg\n_ = _pkg\n'
