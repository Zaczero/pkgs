"""pyo3stubs gates for gometry (one test per gate)."""

import sysconfig

import pytest

if sysconfig.get_config_var('Py_GIL_DISABLED'):

    @pytest.mark.skip(
        reason=(
            'pyo3stubs gates require the tree-sitter native parser, which has '
            'no free-threaded CPython build'
        )
    )
    def test_pyo3stubs_gate() -> None:
        pass

else:
    import importlib.util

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
