"""pyo3stubs gates for gometry (one test per gate)."""

import importlib.metadata
import importlib.util
import sysconfig

import pytest


def _pyo3stubs_installed() -> bool:
    try:
        importlib.metadata.distribution('pyo3stubs')
    except importlib.metadata.PackageNotFoundError:
        return False
    return True


if sysconfig.get_config_var('Py_GIL_DISABLED') or not _pyo3stubs_installed():

    @pytest.mark.skip(
        reason=(
            'pyo3stubs gates require pyo3stubs (unavailable on free-threaded '
            'CPython and minimal wheel-test environments)'
        )
    )
    def test_pyo3stubs_gate() -> None:
        pass

else:
    from pyo3stubs.testing import gate_test

    _run_gate = gate_test('tools/stubs/stubconfig.py')

    def test_pyo3stubs_gate(name: str) -> None:
        if (
            name in {'validity', 'pyright', 'stubtest'}
            and importlib.util.find_spec('lonboard') is None
        ):
            pytest.skip(
                'lonboard is unavailable on this Python version; typecheck runs on 3.14'
            )
        _run_gate(name)

    test_pyo3stubs_gate.pytestmark = _run_gate.pytestmark  # type: ignore[attr-defined]
