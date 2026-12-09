#!/usr/bin/env python3
"""Run ty and pyrefly across monorepo Python packages for nightly feedback.

Hard-fails on checker crashes (exit code outside 0/1) or consumer-surface errors
when importing any package's public symbols. Reports internal package diagnostic
counts as a Markdown summary table to GITHUB_STEP_SUMMARY.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from ci_lib import (
    PYREFLY_VERSION,
    TY_VERSION,
    consumer_probe_source,
    list_packages,
    local_uv_dependencies,
    package_info,
    python_source_root,
)


def check_targets(package: str, root: Path, import_name: str) -> list[str]:
    targets = (
        [str(root / import_name)] if (root / import_name).exists() else [str(root)]
    )
    typing_dir = Path(package) / 'tests' / 'typing'
    if typing_dir.is_dir():
        targets.extend(
            str(path)
            for path in sorted(typing_dir.rglob('*.py'))
            if path.name != 'negatives.py'
        )
    return targets


def count_ty_diagnostics(output: str) -> int:
    return sum(
        1 for line in output.splitlines() if ': error[' in line or ': warning[' in line
    )


def count_pyrefly_errors(output: str) -> int:
    return sum(1 for line in output.splitlines() if line.startswith('ERROR '))


def run_checker(command: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(command, capture_output=True, text=True, check=False)


def main() -> int:
    raw = os.environ.get('PYTHON_PACKAGES')
    packages = json.loads(raw) if raw else list_packages('python')
    summary_rows: list[str] = [
        '## Nightly Typing Sweep',
        '',
        f'Checkers: `ty=={TY_VERSION}`, `pyrefly=={PYREFLY_VERSION}`',
        '',
        '| Package | ty smoke | pyrefly smoke | ty source | pyrefly source |',
        '| --- | --- | --- | ---: | ---: |',
    ]
    hard_failures: list[str] = []

    with tempfile.TemporaryDirectory(prefix='nightly-typing-') as scratch_dir:
        scratch = Path(scratch_dir)
        for package in packages:
            info = package_info(package)
            import_name = str(info['import-name'])
            root = python_source_root(package)
            targets = check_targets(package, root, import_name)
            local_deps = local_uv_dependencies(package)
            search_roots = [root, *(dep_root for _, _, dep_root in local_deps)]

            venv_dir = scratch / f'venv-{package}'
            env = {**os.environ, 'UV_PROJECT_ENVIRONMENT': str(venv_dir)}
            sync_cmd = [
                'uv',
                'sync',
                '--project',
                package,
                '--no-default-groups',
                '--group',
                'dev',
                '--no-install-project',
                '--quiet',
            ]
            if typecheck_py := info.get('typecheck-python'):
                sync_cmd.extend(['--python', str(typecheck_py)])
            for dep_name, _, _ in local_deps:
                sync_cmd.extend(['--no-install-package', dep_name])
            sync = subprocess.run(
                sync_cmd,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            python_exe = venv_dir / 'bin' / 'python'
            has_venv = sync.returncode == 0 and python_exe.is_file()
            if not has_venv:
                hard_failures.append(
                    f'{package}: dependency sync failed (rc={sync.returncode})'
                )
                summary_rows.append(
                    f'| `{package}` | ENV FAILED | ENV FAILED | ENV FAILED | ENV FAILED |'
                )
                print(
                    f'::group::{package} (ENV FAILED, rc={sync.returncode})',
                    flush=True,
                )
                print(
                    '--- uv sync ---\n'
                    + (sync.stdout or '')
                    + (sync.stderr or ''),
                    flush=True,
                )
                print('::endgroup::', flush=True)
                continue

            probe = scratch / f'consumer_{import_name}.py'
            probe.write_text(consumer_probe_source(import_name), encoding='utf-8')

            ty_base = [
                'uv',
                'tool',
                'run',
                f'ty=={TY_VERSION}',
                'check',
                *[arg for r in search_roots for arg in ('--extra-search-path', str(r))],
                '--output-format',
                'concise',
                '--python',
                str(python_exe),
            ]
            pf_base = [
                'uv',
                'tool',
                'run',
                f'pyrefly=={PYREFLY_VERSION}',
                'check',
                *[arg for r in search_roots for arg in ('--search-path', str(r))],
                '--output-format',
                'min-text',
                '--python-interpreter-path',
                str(python_exe),
            ]

            ty_smoke = run_checker([*ty_base, str(probe)])
            pf_smoke = run_checker([*pf_base, str(probe)])
            ty_src = run_checker([*ty_base, *targets])
            pf_src = run_checker([*pf_base, *targets])

            ty_src_out = ty_src.stdout + '\n' + ty_src.stderr
            pf_src_out = pf_src.stdout + '\n' + pf_src.stderr
            ty_count = count_ty_diagnostics(ty_src_out)
            pf_count = count_pyrefly_errors(pf_src_out)

            ty_crashed = ty_src.returncode not in (0, 1)
            pf_crashed = pf_src.returncode not in (0, 1)

            if ty_smoke.returncode != 0:
                hard_failures.append(
                    f'{package}: ty consumer smoke failed (rc={ty_smoke.returncode})'
                )
            if pf_smoke.returncode != 0:
                hard_failures.append(
                    f'{package}: pyrefly consumer smoke failed (rc={pf_smoke.returncode})'
                )
            if ty_crashed:
                hard_failures.append(f'{package}: ty crashed (rc={ty_src.returncode})')
            if pf_crashed:
                hard_failures.append(
                    f'{package}: pyrefly crashed (rc={pf_src.returncode})'
                )

            ty_smoke_cell = (
                'pass' if ty_smoke.returncode == 0 else f'FAIL ({ty_smoke.returncode})'
            )
            pf_smoke_cell = (
                'pass' if pf_smoke.returncode == 0 else f'FAIL ({pf_smoke.returncode})'
            )
            ty_src_cell = (
                f'CRASH ({ty_src.returncode})' if ty_crashed else str(ty_count)
            )
            pf_src_cell = (
                f'CRASH ({pf_src.returncode})' if pf_crashed else str(pf_count)
            )
            summary_rows.append(
                f'| `{package}` | {ty_smoke_cell} | {pf_smoke_cell} | {ty_src_cell} | {pf_src_cell} |'
            )

            print(
                f'::group::{package} (ty={ty_src_cell}, pyrefly={pf_src_cell})',
                flush=True,
            )
            if ty_smoke.returncode != 0:
                print(
                    '--- ty consumer smoke ---\n' + ty_smoke.stdout + ty_smoke.stderr,
                    flush=True,
                )
            if pf_smoke.returncode != 0:
                print(
                    '--- pyrefly consumer smoke ---\n'
                    + pf_smoke.stdout
                    + pf_smoke.stderr,
                    flush=True,
                )
            if ty_count or ty_crashed:
                ty_diags = [
                    line
                    for line in ty_src_out.splitlines()
                    if ': error[' in line or ': warning[' in line or ty_crashed
                ]
                print('--- ty source ---\n' + '\n'.join(ty_diags[:40]), flush=True)
            if pf_count or pf_crashed:
                pf_diags = [
                    line
                    for line in pf_src_out.splitlines()
                    if line.startswith('ERROR ') or pf_crashed
                ]
                print('--- pyrefly source ---\n' + '\n'.join(pf_diags[:40]), flush=True)
            print('::endgroup::', flush=True)

    summary = '\n'.join(summary_rows) + '\n'
    if summary_path := os.environ.get('GITHUB_STEP_SUMMARY'):
        with Path(summary_path).open('a', encoding='utf-8') as stream:
            stream.write(summary)
    else:
        print('\n' + summary)

    if hard_failures:
        for failure in hard_failures:
            print(f'::error::{failure}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
