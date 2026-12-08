#!/usr/bin/env python3
"""Exercise admitted wheels in isolated interpreter environments on one runner."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import tempfile
from pathlib import Path
from typing import Any

PYRIGHT_VERSION = '1.1.414'
TY_VERSION = '1.3.0'


def runtime_environment(runtime: dict[str, Any]) -> dict[str, str]:
    environment = (
        Path(os.environ['RUNNER_TEMP'])
        / 'python-tests'
        / os.environ['PACKAGE']
        / runtime['python-version']
    )
    return {
        **os.environ,
        'UV_PROJECT_ENVIRONMENT': str(environment.resolve()),
        'UV_PYTHON': runtime['python-version'],
        'FREETHREADED': str(runtime['freethreaded']).lower(),
    }


def check_installed_types(
    package: str, import_name: str, environment: dict[str, str]
) -> int:
    python = subprocess.check_output(
        [
            'uv',
            'run',
            '--project',
            package,
            '--no-sync',
            'python',
            '-c',
            'import sys; print(sys.executable)',
        ],
        env=environment,
        text=True,
    ).strip()
    pyright = subprocess.run(
        [
            'uv',
            'tool',
            'run',
            f'pyright=={PYRIGHT_VERSION}',
            '--project',
            'pyproject.toml',
            '--pythonpath',
            python,
        ],
        cwd=package,
        env=environment,
        check=False,
    ).returncode
    if pyright != 0:
        return pyright
    with tempfile.TemporaryDirectory(prefix='ty-consumer-') as scratch:
        probe = Path(scratch) / 'consumer.py'
        probe.write_text(
            f'from {import_name} import *\nimport {import_name} as _pkg\n_ = _pkg\n'
        )
        return subprocess.run(
            [
                'uv',
                'tool',
                'run',
                f'ty=={TY_VERSION}',
                'check',
                '--python',
                python,
                str(probe),
            ],
            env=environment,
            check=False,
        ).returncode


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('check', choices=['test', 'types', 'docs', 'audit'])
    args = parser.parse_args()
    batch = json.loads(os.environ['TEST_BATCH'])
    package = os.environ['PACKAGE']
    if args.check != 'test':
        runtime = batch['primary'] if args.check == 'audit' else batch['typecheck']
        environment = runtime_environment(runtime)
        if args.check == 'types':
            return check_installed_types(
                package, os.environ['IMPORT_NAME'], environment
            )
        if args.check == 'audit':
            command = ['uv', 'audit', '--project', package, '--locked']
        else:
            docs_cmd = json.loads(os.environ['DOCS_CHECK_COMMAND'])
            if not isinstance(docs_cmd, list) or not docs_cmd:
                raise SystemExit(f'{package}: empty DOCS_CHECK_COMMAND')
            command = ['uv', 'run', '--no-sync', *map(str, docs_cmd)]
        return subprocess.run(
            command,
            cwd=package if args.check != 'audit' else None,
            env=environment,
            check=False,
        ).returncode

    failed = False
    for runtime in batch['runtimes']:
        version = runtime['python-version']
        print(f'::group::CPython {version}', flush=True)
        environment = runtime_environment(runtime)
        provider = os.environ.get('WHEEL_PROVIDER')
        run_python = ['uv', 'run', '--project', package, '--no-sync', 'python']
        wheels = [(provider, 'provider-dist')] if provider else []
        wheels.append((package, 'dist'))
        commands = [
            [
                'uv',
                'sync',
                '--project',
                package,
                '--no-default-groups',
                '--group',
                runtime['dependency-group'],
                '--no-install-project',
                *(['--no-install-package', provider] if provider else []),
            ],
            *(
                [*run_python, '.github/scripts/install_wheel.py', name, directory]
                for name, directory in wheels
            ),
            [*run_python, '.github/scripts/test_python.py'],
        ]
        try:
            for command in commands:
                subprocess.run(command, env=environment, check=True)
        except subprocess.CalledProcessError as error:
            print(
                f'::error::CPython {version} failed with exit code {error.returncode}',
                flush=True,
            )
            failed = True
        finally:
            print('::endgroup::', flush=True)
    return int(failed)


if __name__ == '__main__':
    raise SystemExit(main())
