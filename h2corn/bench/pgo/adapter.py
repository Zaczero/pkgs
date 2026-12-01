"""h2corn lifecycle and workload policy for the monorepo PGO builder."""

from __future__ import annotations

import re
import subprocess
import sys
import sysconfig
from pathlib import Path

from bench.pgo.build import generator_overlay

GENERATE_FLAGS = ('--cfg=h2corn_pgo_collect',)
ATOMIC_COUNTERS = True
PACKAGE = Path(__file__).resolve().parents[2]


def stage_generator():
    return generator_overlay(PACKAGE)


def verify_runtime(*, generator: bool) -> None:
    from h2corn import _lib

    if sys.implementation.name != 'cpython' or sysconfig.get_config_var(
        'Py_GIL_DISABLED'
    ):
        raise RuntimeError('h2corn PGO requires a GIL-build CPython interpreter')
    if not getattr(sys, '_is_gil_enabled', lambda: False)():
        raise RuntimeError('h2corn PGO requires the runtime GIL')
    if (
        hasattr(_lib, '_pgo_begin') != generator
        or hasattr(_lib, '_pgo_finish') != generator
    ):
        raise RuntimeError('wheel has the wrong collection interface')
    if Path(_lib.__file__).with_name('_pgo_collect.py').exists() != generator:
        raise RuntimeError('wheel has the wrong supervisor overlay')


def collect(root: Path) -> Path:
    from bench.pgo.corpus import collect

    return collect(root)


def known_profile_diagnostic(line: str) -> bool:
    # Collection-only registrations change the initializer and its inlined wrapper.
    return (
        'function control flow change detected (hash mismatch)' in line
        and '_4__lib' in line
        and re.search(
            r'15init_lib_module(?:10ModuleExec18___pyo3_module_exec)? '
            r'Hash = [0-9]+ up to 0 count discarded$',
            line,
        )
        is not None
    )


def test(output: Path) -> None:
    subprocess.run(
        [sys.executable, str(PACKAGE / 'examples/embedded.py')], check=True, timeout=120
    )
    command = [
        sys.executable,
        '-m',
        'pytest',
        str(PACKAGE / 'tests'),
        '--ignore=' + str(PACKAGE / 'tests/test_public_docs.py'),
        '--ignore=' + str(PACKAGE / 'tests/test_stubs.py'),
        '--ignore=' + str(PACKAGE / 'tests/test_benchmark.py'),
        '--ignore=' + str(PACKAGE / 'tests/test_benchmark_sampling.py'),
        '--junitxml=' + str(output / 'pytest.xml'),
    ]
    with (output / 'pytest.log').open('w') as log:
        subprocess.run(
            command,
            cwd=PACKAGE,
            check=True,
            timeout=600,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
