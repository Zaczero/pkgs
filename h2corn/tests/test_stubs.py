"""pyo3stubs gates for h2corn (one test per gate)."""

import h2corn
import h2corn._lib as native_lib
import pytest

gate_test = pytest.importorskip('pyo3stubs.testing').gate_test

test_pyo3stubs_gate = gate_test()


def test_native_exceptions_are_reexported_at_top_level() -> None:
    """Every public exception on `_lib` must be re-exported by `h2corn`."""
    native_exceptions = [
        name
        for name in dir(native_lib)
        if not name.startswith('_')
        and isinstance(getattr(native_lib, name), type)
        and issubclass(getattr(native_lib, name), BaseException)
    ]
    assert native_exceptions, 'expected at least one public exception on h2corn._lib'
    for name in native_exceptions:
        assert name in h2corn.__all__, f'{name} is missing from h2corn.__all__'
        assert getattr(h2corn, name) is getattr(native_lib, name)
