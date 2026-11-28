import ast
import importlib.util
import re
import sysconfig
from pathlib import Path

import h2corn
import h2corn._lib as native_lib
import pytest

ROOT = Path(__file__).resolve().parents[1]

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


_CREATE_EXCEPTION = re.compile(
    r'create_exception!\s*\(\s*[^,]+,\s*([A-Za-z_][A-Za-z0-9_]*)\s*,',
    re.MULTILINE,
)


def test_native_exceptions_are_registered_exported_and_stubbed() -> None:
    """Every `create_exception!` in `src/` must be registered on `_lib`, exported, and stubbed."""
    declared: set[str] = set()
    for rust_file in sorted((ROOT / 'src').rglob('*.rs')):
        declared.update(
            _CREATE_EXCEPTION.findall(rust_file.read_text(encoding='utf-8'))
        )

    assert declared, 'expected at least one create_exception! declaration in src/'

    stub_tree = ast.parse(
        (ROOT / 'python' / 'h2corn' / '_lib.pyi').read_text(encoding='utf-8')
    )
    stub_classes = {
        node.name for node in stub_tree.body if isinstance(node, ast.ClassDef)
    }
    stub_all: set[str] = set()
    for node in stub_tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == '__all__'
            and isinstance(node.value, ast.List | ast.Tuple)
        ):
            stub_all = {
                elt.value
                for elt in node.value.elts
                if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
            }

    for name in sorted(declared):
        assert hasattr(native_lib, name), f'{name} is not registered on h2corn._lib'
        exc_type = getattr(native_lib, name)
        assert isinstance(exc_type, type) and issubclass(exc_type, BaseException)
        assert name in h2corn.__all__, f'{name} is missing from h2corn.__all__'
        assert getattr(h2corn, name) is exc_type
        assert name in stub_classes, f'{name} is missing a class stub in _lib.pyi'
        assert name in stub_all, f'{name} is missing from _lib.pyi __all__'
