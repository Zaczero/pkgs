"""pyo3stubs gates for osm_shortlink (one test per gate)."""

import importlib.util
import sysconfig

import pytest

if (
    sysconfig.get_config_var('Py_GIL_DISABLED')
    or importlib.util.find_spec('pyo3stubs') is None
):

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

    test_pyo3stubs_gate = gate_test('tools/stubconfig.py')
