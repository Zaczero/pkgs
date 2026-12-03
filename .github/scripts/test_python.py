#!/usr/bin/env python3
"""Run the installed package's Python suite in the selected interpreter."""

import importlib
import json
import os
import platform
import subprocess
import sys
import sysconfig
import tomllib
from importlib.metadata import distribution
from pathlib import Path


def installed_package(
    package: Path, import_name: str | None = None
) -> dict[str, str | dict[str, str]]:
    project = tomllib.loads((package / 'pyproject.toml').read_text(encoding='utf-8'))
    native = project.get('tool', {}).get('maturin', {}).get('module-name')
    if import_name is None:
        if native is None:
            raise SystemExit(f'{package}: expected a native wheel provider')
        import_name = native.partition('.')[0]
    names = [import_name]
    if native and native not in names:
        names.append(native)

    dist = distribution(project['project']['name'])
    root = Path(dist.locate_file('')).resolve()
    if dist.read_text('WHEEL') is None:
        raise SystemExit(f'{dist.name} at {root} has no installed wheel metadata')
    members = {Path(file) for file in dist.files or ()}
    modules = {}
    for name in names:
        module = importlib.import_module(name)
        origin = Path(module.__file__).resolve()
        if not origin.is_relative_to(root) or origin.relative_to(root) not in members:
            raise SystemExit(
                f'{name} loaded from {origin}, not from {dist.name} at {root}'
            )
        modules[name] = str(origin)
    return {'version': dist.version, 'root': str(root), 'modules': modules}


def run_tests() -> int:
    workspace = Path(os.environ['GITHUB_WORKSPACE'])
    free_threaded = bool(sysconfig.get_config_var('Py_GIL_DISABLED'))
    runtime = f'python-{sys.version_info.major}.{sys.version_info.minor}'
    if free_threaded:
        runtime += 't'
    results = workspace / 'test-results' / runtime
    temporary = Path(os.environ['RUNNER_TEMP']) / 'pytest' / runtime
    results.mkdir(parents=True, exist_ok=True)
    temporary.parent.mkdir(parents=True, exist_ok=True)
    package = os.environ['PACKAGE']
    identity = {
        'python': sys.version,
        'executable': sys.executable,
        'platform': platform.platform(),
        'package': package,
        'revision': os.environ['GITHUB_SHA'],
        'free_threaded': free_threaded,
    }
    installed = {}
    identity['installed'] = installed
    try:
        installed[package] = installed_package(Path.cwd(), os.environ['IMPORT_NAME'])
        if provider := os.environ.get('WHEEL_PROVIDER'):
            installed[provider] = installed_package(workspace / provider)
    finally:
        (results / 'runtime.json').write_text(
            json.dumps(identity, indent=2), encoding='utf-8'
        )
        print(json.dumps(identity), flush=True)

    if free_threaded:
        state = 'enabled' if sys._is_gil_enabled() else 'disabled'
        print(f'CPython free-threaded runtime GIL after import: {state}', flush=True)
        if os.environ['PACKAGE_TYPE'] == 'python-rust':
            assert not sys._is_gil_enabled()

    arguments = [
        '--verbose',
        '--showlocals',
        f'--junitxml={results / "junit.xml"}',
        f'--basetemp={temporary}',
        '-o',
        f'junit_suite_name={runtime}',
        '-o',
        'tmp_path_retention_policy=failed',
        '-o',
        'junit_logging=all',
        '-o',
        'junit_log_passing_tests=false',
        '--timeout=0',
        '-o',
        'faulthandler_exit_on_timeout=false',
        # Load the selected suite by file, even if a dependency also ships tests/.
        '--import-mode=importlib',
        '-o',
        'pythonpath=',
        'tests',
        '--ignore=tests/tooling',
        '--ignore=tests/test_public_docs.py',
    ]
    if os.environ.get('FREETHREADED') == 'true':
        arguments.extend(['-n', '2'])
    # Import validation may load pytest plugins (e.g. anyio through Starlette).
    # Start pytest fresh so it can still install assertion rewriting for them.
    return subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), '--run-pytest', *arguments],
        check=False,
    ).returncode


def main() -> int:
    if sys.argv[1:] == ['--run-installed']:
        return run_tests()
    if sys.argv[1:2] == ['--run-pytest']:
        import pytest

        # Unpackaged tests can also import checkout-only helpers. Give pytest
        # and its workers that lookup path without overriding installed wheels
        # or making the checkout a startup path for ordinary subprocesses.
        sys.path.append(str(Path.cwd()))
        return pytest.main(sys.argv[2:])
    # Keep the fixture cwd without adding it to Python's startup search path.
    # Environment settings apply to xdist workers and test subprocesses too.
    environment = {**os.environ, 'PYTHONSAFEPATH': '1', 'PYTHONNOUSERSITE': '1'}
    environment.pop('PYTHONPATH', None)
    environment.pop('PYTHONHOME', None)
    return subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), '--run-installed'],
        cwd=os.environ['PACKAGE'],
        env=environment,
        check=False,
    ).returncode


if __name__ == '__main__':
    raise SystemExit(main())
