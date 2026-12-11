"""End-to-end witnesses for facade inventory, signature coverage and snapshot reuse."""

import ast
import sys
from collections import Counter
from dataclasses import replace
from pathlib import Path

import pytest

from pyo3stubs import doc_contract, doc_structure, rust_scan
from pyo3stubs.ast_util import CallableDef, class_prohibits_construction, parameters
from pyo3stubs.context import CheckContext
from pyo3stubs.gates import GATES, Status, gate, run_all
from tests._support import make_config


def test_async_leak_in_both_scopes(tmp_path):
    cfg = make_config(
        tmp_path,
        leak_allowlist={},
        stub_text="""
async def fetch() -> Orphan: ...
class Pool:
    async def put(self, value: Orphan) -> None: ...
    async def unrelated(self, value: int) -> None: ...
""",
    )
    errors = gate('leaked-types').run(cfg).errors
    assert {e.split(': ')[1] for e in errors if 'annotation references' in e} == {
        'fetch',
        'Pool.put',
    }


def test_normalized_parameters_bind_position_not_spelling():
    cls = ast.parse("""
class C:
    async def f(owner, self=7, /, cls=True, *items, mode, **kwargs): ...
    @staticmethod
    def g(cls, /, *, self=1): ...
    def __new__(owner, *, cls: Never): ...
""").body[0]
    assert isinstance(cls, ast.ClassDef)
    assert class_prohibits_construction(cls)
    f, g, _ = cls.body
    assert isinstance(f, CallableDef) and isinstance(g, CallableDef)
    assert [
        (p.arg.arg, p.kind.name, ast.unparse(p.default) if p.default else None)
        for p in parameters(f, method=True)
    ] == [
        ('self', 'POSITIONAL_ONLY', '7'),
        ('cls', 'POSITIONAL_OR_KEYWORD', 'True'),
        ('items', 'VAR_POSITIONAL', None),
        ('mode', 'KEYWORD_ONLY', None),
        ('kwargs', 'VAR_KEYWORD', None),
    ]
    assert [p.name for p in doc_structure._stub_parameters(g)] == ['cls', 'self']

    def free(self, *, cls): ...

    params = doc_structure._parameters(free)
    assert params is not None and [p.name for p in params] == ['self', 'cls']


def test_outer_option_and_export_metadata(tmp_path):
    src = """
#[pyclass(get_all)] struct Shape { x: ::core::option::Option<i32>, nested: Vec<Option<i32>>, other: custom::Option<i32> }
#[pymethods] impl Shape {
    #[getter(width)] fn get_w(&self) -> std::option::Option<i32> { todo!() }
    #[pyo3(name = "lookup")] fn lookup_impl(&self) -> ::pyo3::PyResult<std :: option :: Option<i32>> { todo!() }
    fn list(&self) -> PyResult<Vec<Option<i32>>> { todo!() }
    fn __next__(&mut self) -> Option<i32> { todo!() }
    fn narrow(&self) -> Option<i32> { todo!() }
}
impl Shape { fn hidden(&self) -> Option<i32> { todo!() } }
#[pyfunction(name = "public")] fn inner() -> Option<i32> { todo!() }
fn internal() -> Option<i32> { todo!() }
"""
    stub = """
class Shape:
    x: int
    nested: list[int | None]
    other: int
    @property
    def width(self) -> int: ...
    async def lookup(self) -> int: ...
    def list(self) -> list[int | None]: ...
    def __next__(self) -> int: ...
    def hidden(self) -> int: ...
    @overload
    def narrow(self, a: int) -> int: ...
    @overload
    def narrow(self, a: str) -> None: ...
def public() -> int: ...
def internal() -> int: ...
"""
    result = gate('rust-nullability').run(
        make_config(tmp_path, src_text=src, stub_text=stub)
    )
    assert result.examined == 5
    assert {e.split(': ')[1] for e in result.errors} == {
        'Shape.x',
        'Shape.width',
        'Shape.lookup',
        'public',
    }


@pytest.fixture
def facade_package(tmp_path, monkeypatch):
    package = tmp_path / 'drawpkg'
    package.mkdir()
    (package / '__init__.py').write_text(
        "from ._lib import PgPoint\nfrom ._facade import Surface, left, right as _right\n__all__ = ['PgPoint', 'Surface', 'left', '_right']\n"
    )
    (package / '_lib.py').write_text('''
class PgPoint:
    """Point."""
    @property
    def x(self): pass
class SessionHandle: pass
''')
    (package / '_facade.py').write_text('''
class Surface:
    """Visible Python class."""
    size: int
    """Size in pixels."""
    async def draw(owner, *, self):
        """Draw one point."""
async def left(cls):
    """Return the left point."""
def right(self):
    """Return the right point."""
''')
    stub = package / '_lib.pyi'
    stub.write_text('''
class PgPoint:
    @property
    def x(self) -> float:
        """Stale stub copy is not native documentation."""
    @property
    def override(self) -> int:
        """A stub-authored override."""
class SessionHandle: ...
''')
    monkeypatch.syspath_prepend(str(tmp_path))
    yield make_config(
        tmp_path,
        module='drawpkg._lib',
        stub_path=stub,
        src_text='#[pyclass]\nstruct PgPoint;',
        public_doc_module='drawpkg',
    )
    for module in ('drawpkg._lib', 'drawpkg._facade', 'drawpkg'):
        sys.modules.pop(module, None)


def test_facade_selects_public_classes_and_real_prose_owner(facade_package):
    cfg = facade_package
    subjects = {
        s.qualname: s for s in doc_structure.iter_doc_subjects(CheckContext(cfg))
    }
    assert 'SessionHandle' not in subjects
    assert subjects['PgPoint.x'].prose is None
    assert subjects['PgPoint.override'].prose_owner == 'stub'
    assert subjects['PgPoint.override'].prose == 'A stub-authored override.'
    assert subjects['Surface.size'].prose == 'Size in pixels.'
    assert subjects['Surface.draw'].source.path.endswith('_facade.py')
    assert subjects['Surface.draw'].prose_owner == 'Python'
    assert gate('doc-contract').run(cfg).errors == [
        f'{cfg.stub_path}:5: PgPoint.x: runtime docstring missing or empty'
    ]
    errors = gate('doc-structure').run(cfg).errors
    for name, argument in [
        ('Surface.draw', 'self'),
        ('left', 'cls'),
        ('_right', 'self'),
    ]:
        assert any(
            f'{name}: parameter {argument!r} is not documented' in e for e in errors
        ), errors
    assert gate('surface').run(cfg).status == Status.INACTIVE


def test_combined_snapshot_matches_standalone_reading_each_input_once(
    facade_package, monkeypatch
):
    cfg = replace(
        facade_package, disabled_gates=frozenset({'validity', 'stubtest', 'pyright'})
    )

    def outcome(result):
        return result.gate.name, result.status, tuple(result.errors), result.examined

    expected = [outcome(g.run(cfg)) for g in GATES]
    reads = Counter()
    parses = Counter()
    walks = Counter()
    prose = Counter()
    read, parse, rglob, parse_doc = (
        Path.read_text,
        ast.parse,
        Path.rglob,
        doc_structure.parse_doc,
    )

    def count_read(path, *args, **kwargs):
        reads[path] += 1
        return read(path, *args, **kwargs)

    def count_parse(source, filename='<unknown>', **kwargs):
        parses[str(filename)] += 1
        return parse(source, filename, **kwargs)

    def count_glob(path, pattern, **kwargs):
        walks[path, pattern] += 1
        return rglob(path, pattern, **kwargs)

    def count_doc(text):
        prose[text] += 1
        return parse_doc(text)

    monkeypatch.setattr(Path, 'read_text', count_read)
    monkeypatch.setattr(Path, 'rglob', count_glob)
    monkeypatch.setattr(ast, 'parse', count_parse)
    monkeypatch.setattr(doc_structure, 'parse_doc', count_doc)
    doc_inventory = doc_contract.doc_subjects
    contract_passes = []

    def counted_inventory(ctx):
        contract_passes.append(ctx)
        return doc_inventory(ctx)

    monkeypatch.setattr(doc_contract, 'doc_subjects', counted_inventory)
    results = run_all(cfg)
    assert len(contract_passes) == 1
    assert [outcome(r) for r in results] == expected
    assert not any('gate could not run' in e for r in results for e in r.errors)
    for path in (cfg.stub_path, cfg.stub_path.with_name('_facade.py')):
        assert reads[path] == parses[str(path)] == 1
    assert walks[cfg.src_root, '*.rs'] == 1
    assert prose['Draw one point.'] == 1
    ctx = CheckContext(cfg)
    before = rust_scan.pyclass_exports(ctx)
    (cfg.src_root / 'lib.rs').write_text('#[pyclass]\nstruct Changed;')
    assert rust_scan.pyclass_exports(ctx) is before
    assert rust_scan.pyclass_exports(cfg)[0].rust == 'Changed'


def test_duality_checks_async_method_pairs(tmp_path):
    from pyo3stubs import DualityConfig

    cfg = make_config(
        tmp_path,
        duality=DualityConfig(pairs=(('Leaf', 'Batch'),)),
        stub_text="""
class Leaf:
    async def hull(self) -> Wide: ...
class Batch:
    async def hull(self) -> Batch[Leaf]: ...
""",
    )
    result = gate('duality').run(cfg)
    assert result.examined == 1
    assert any('Batch.hull' in e and 'Batch[Wide]' in e for e in result.errors)
