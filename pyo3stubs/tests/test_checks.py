"""Per-gate fixture suite: every gate proven clean AND proven to fire.

The fake runtime (``fixtures/fakepkg``) and fixture Rust source stand in for a
PyO3 package; mutated copies land in ``tmp_path`` so the pristine fixtures are
never written.

:data:`CASES` is the load-bearing structure. A gate cannot be registered without
a clean case and a seeded case, and the clean case asserts the gate reached
``OK`` — not merely "no violations" — so a gate that has quietly become
inactive or permanently red fails here rather than reading as a pass.
Two gates were red against this very fixture with nothing noticing.
"""

from __future__ import annotations

import importlib
import inspect
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

import pytest

from pyo3stubs.config import (
    DualityConfig,
    MacroExport,
    StubConfig,
    SurfaceConfig,
    TextSignatureDefault,
)
from pyo3stubs.context import CheckContext
from pyo3stubs.doc_contract import collect_errors as doc_contract
from pyo3stubs.doc_structure import (
    collect_errors as doc_structure,
)
from pyo3stubs.doc_structure import (
    iter_doc_subjects,
)
from pyo3stubs.gates import GATES, Status, gate, gate_names, run_all
from pyo3stubs.leaked_types import collect_errors as leaked_types
from pyo3stubs.rust_nullability import collect_errors as rust_nullability
from pyo3stubs.rust_scan import iter_sources, pyclass_names, rust_class_map
from pyo3stubs.structural import collect_errors as structural
from pyo3stubs.text_signature import collect_errors as text_signature
from tests._support import make_config, seeded

if TYPE_CHECKING:
    from pathlib import Path

#: ``(tmp_path, pristine stub, pristine Rust) -> StubConfig``.
Build = Callable[['Path', str, str], StubConfig]


@pytest.fixture
def render_stub_with_docs(rust_parser, libcst_provider):
    from pyo3stubs.gen import render_stub_with_docs

    return render_stub_with_docs


_DUALITY_STUB = '''\
from typing import Self, final

@final
class Leaf:
    def move(self) -> Self:
        """Kind-preserving."""
    def hull(self) -> Wide:
        """Kind-changing."""
    def pieces(self) -> LeafArray[Wide]:
        """Expansion: scalar returns an array."""

@final
class Wide: ...

@final
class LeafArray:
    def move(self) -> Self:
        """Kind-preserving twin."""
    def hull(self) -> LeafArray[Wide]:
        """Kind-changing twin."""
    def pieces(self) -> LeafArray[Wide]:
        """Expansion twin (flattened)."""
'''

_DOCUMENTED = "def documented(a: int, b: str = 'x') -> str:"
#: Unique to `Sealed` -- `method` now lives on both fixture classes, so it is no
#: longer an anchor that identifies one of them.
_SEALED = "    __match_args__: Final = ('x', 'y')"


@dataclass(frozen=True, slots=True)
class Case:
    """Both directions for one gate, and what its violation must say."""

    clean: Build
    seeded: Build
    expect: str


def _default(tmp_path: Path, stub: str, src: str) -> StubConfig:
    return make_config(tmp_path)


def _write_config_shim(tmp_path: Path, cfg: StubConfig) -> Path:
    path = tmp_path / 'tools' / 'stubconfig.py'
    path.parent.mkdir()
    path.write_text(
        'from pathlib import Path\n'
        'from pyo3stubs import StubConfig\n\n'
        'CONFIG = StubConfig(\n'
        f'    module={cfg.module!r},\n'
        f'    stub_path=Path({str(cfg.stub_path)!r}),\n'
        f'    src_root=Path({str(cfg.src_root)!r}),\n'
        "    uninspectable_allowlist={'hidden_callable': 'fixture: opaque signature'},\n"
        ')\n'
    )
    return path


def _stub(anchor: str, replacement: str, *, count: int = 1) -> Build:
    """A config whose stub carries one seeded mutation."""

    def build(tmp_path: Path, stub: str, src: str) -> StubConfig:
        return make_config(
            tmp_path, stub_text=seeded(stub, anchor, replacement, count=count)
        )

    return build


def _src(anchor: str, replacement: str) -> Build:
    """A config whose Rust source carries one seeded mutation."""

    def build(tmp_path: Path, stub: str, src: str) -> StubConfig:
        return make_config(tmp_path, src_text=seeded(src, anchor, replacement))

    return build


def _duality(**overrides: object) -> Build:
    stub_text = overrides.pop('stub_text', _DUALITY_STUB)
    duality_options = dict(overrides)

    def build(tmp_path: Path, stub: str, src: str) -> StubConfig:
        return make_config(
            tmp_path,
            stub_text=stub_text,
            duality=DualityConfig(
                pairs=(('Leaf', 'LeafArray'),),
                **duality_options,  # type: ignore[arg-type]
            ),
        )

    return build


def _surface_clean(tmp_path: Path, stub: str, src: str) -> StubConfig:
    lib = importlib.import_module('fakepkg._lib')

    return make_config(
        tmp_path,
        surface=SurfaceConfig(targets=(('Sealed', lib.Sealed), ('Open', lib.Open))),
    )


def _surface_seeded(tmp_path: Path, stub: str, src: str) -> StubConfig:
    class Left:
        def method(self, value: int, flag: bool = True) -> None: ...

    class Right:
        def method(self, value: int, flag: bool = False) -> None: ...

    return make_config(
        tmp_path,
        surface=SurfaceConfig(targets=(('Left', Left), ('Right', Right))),
    )


def _leaked_seeded(tmp_path: Path, stub: str, src: str) -> StubConfig:
    return make_config(tmp_path, leak_allowlist={})


def _doc_structure_seeded(tmp_path: Path, stub: str, src: str) -> StubConfig:
    return make_config(
        tmp_path, doc_structure_allowlist={'absent': 'stale: no such callable'}
    )


#: One clean case and one seeded case per registered gate.
CASES: dict[str, Case] = {
    'validity': Case(
        clean=_default,
        seeded=_stub(_DOCUMENTED, 'def documented(a: Undeclared) -> str:'),
        expect='Undeclared',
    ),
    'pyright': Case(
        clean=_default,
        seeded=_stub(
            "__all__ = ['Open', 'Sealed', 'documented', 'overloaded']",
            "__all__ = ['Open', 'Sealed', 'documented', 'overloaded', 'gone']",
        ),
        expect='is not present in module',
    ),
    'structural': Case(
        clean=_default,
        seeded=_stub(
            '@overload\ndef overloaded(value: str) -> str:',
            'def overloaded(value: str) -> str:',
        ),
        expect='without @overload',
    ),
    'text-signature': Case(
        clean=_default,
        seeded=_src('b = "x"', 'b = "y"'),
        expect='text_signature default',
    ),
    'surface': Case(
        clean=_surface_clean,
        seeded=_surface_seeded,
        expect='option parameters diverge',
    ),
    'duality': Case(
        clean=_duality(),
        seeded=_duality(
            stub_text=_DUALITY_STUB.replace(
                'def hull(self) -> LeafArray[Wide]:', 'def hull(self) -> Self:'
            )
        ),
        expect='breaks scalar<->array duality',
    ),
    'token-vocabulary': Case(
        clean=_default,
        seeded=_src('enum Mode(', 'enum Renamed('),
        expect='has no token_enum!',
    ),
    'leaked-types': Case(
        clean=_default,
        seeded=_leaked_seeded,
        expect="pyclass 'Orphan' is not registered",
    ),
    'rust-nullability': Case(
        clean=_default,
        seeded=_stub('maybe: int | None', 'maybe: int'),
        expect='does not admit None',
    ),
    'doc-contract': Case(
        clean=_default,
        seeded=_stub(_SEALED, f'{_SEALED}\n    def narrowed(self) -> int: ...'),
        expect='stub docstring missing or empty',
    ),
    'doc-structure': Case(
        clean=_default,
        # The gate reads the runtime `__doc__`, which a stub mutation cannot
        # reach; its allowlist-rot rule is seedable from config alone. The
        # prose rules themselves are covered directly in `test_doc_structure`.
        seeded=_doc_structure_seeded,
        expect="'absent' is unused",
    ),
    'gen-docs-sync': Case(
        clean=_default,
        seeded=_stub('"""A documented function.', '"""Stale prose.'),
        expect='stub docstrings are stale',
    ),
    'stubtest': Case(
        clean=_default,
        seeded=_stub(_DOCUMENTED, "def documented(a: int, b: str = 'y') -> str:"),
        expect='documented',
    ),
}


def test_every_gate_has_both_directions():
    """A gate with no case is a gate nothing proves anything about."""
    assert sorted(CASES) == sorted(gate_names())


@pytest.mark.parametrize('name', gate_names())
def test_gate_is_clean(name, tmp_path, pristine_stub, pristine_src):
    """The pristine fixture satisfies every gate, and every gate runs.

    `Status.OK` rather than "no violations": a gate that is inactive or
    disabled reports no violations too, and reading that as a pass is how
    `duality` could print success on a project that never configured it.
    """
    cfg = CASES[name].clean(tmp_path, pristine_stub, pristine_src)
    result = gate(name).run(cfg)
    assert result.status is Status.OK, result.errors


@pytest.mark.parametrize('name', gate_names())
def test_gate_fires(name, tmp_path, pristine_stub, pristine_src):
    """Each gate reports the violation its own seeded mutation introduces."""
    case = CASES[name]
    cfg = case.seeded(tmp_path, pristine_stub, pristine_src)
    result = gate(name).run(cfg)
    assert result.status is Status.VIOLATIONS, result
    assert any(case.expect in error for error in result.errors), result.errors


def test_every_gate_record_is_populated():
    """No gate ships with a blank help line, success line, or remedy."""
    for entry in GATES:
        for field in ('name', 'summary', 'success', 'remedy'):
            assert getattr(entry, field), f'{entry.name}: empty {field}'
        assert entry.name == entry.name.lower().replace('_', '-')


def test_a_crashing_gate_is_a_violation_not_an_abort(tmp_path):
    """One broken gate must not take the other eleven down with it.

    A unit struct as the last `#[pyclass]` in a file used to raise `ValueError`
    out of a collector, and a `(` inside a Rust default an `IndexError` with no
    file or line -- both aborting `check-all` partway through.
    """

    def explode(cfg: CheckContext) -> list[str]:
        raise IndexError('string index out of range')

    broken = replace(gate('structural'), collect=explode)
    result = broken.run(make_config(tmp_path))

    assert result.status is Status.VIOLATIONS
    assert 'gate could not run: IndexError' in result.errors[0]
    assert 'test_checks.py:' in result.errors[0], 'the raising frame is the point'


def test_disabled_gates_are_reported_not_silently_passed(tmp_path):
    cfg = make_config(tmp_path, disabled_gates=frozenset({'stubtest'}))
    results = {result.gate.name: result for result in run_all(cfg)}

    assert results['stubtest'].status is Status.DISABLED
    assert 'disabled' in results['stubtest'].line
    assert results['structural'].status is Status.OK


def test_an_unconfigured_gate_reports_itself_inactive(tmp_path):
    cfg = make_config(tmp_path)
    assert gate('duality').run(cfg).status is Status.INACTIVE
    assert 'StubConfig.duality' in gate('duality').run(cfg).line


def test_cli_structural_check_accepts_a_clean_stub_and_rejects_a_real_mismatch(
    tmp_path, pristine_stub, capsys
):
    """A consumer can run one gate from its config shim and get both outcomes."""
    from pyo3stubs.cli import main

    cfg = make_config(tmp_path, stub_text=pristine_stub)
    shim = _write_config_shim(tmp_path, cfg)

    assert main(['structural', '--config', str(shim)]) == 0
    assert 'structural checks OK' in capsys.readouterr().out

    cfg.stub_path.write_text(
        seeded(pristine_stub, 'class Open:', '@final\nclass Open:')
    )
    assert main(['structural', '--config', str(shim)]) == 1
    report = capsys.readouterr().err
    assert 'Open' in report
    assert 'drop @final' in report


@pytest.mark.usefixtures('libcst_provider')
def test_cli_reference_matches_the_published_configuration_and_gate_reference(
    capsys,
):
    from pathlib import Path

    from pyo3stubs.cli import main

    reference = Path(__file__).resolve().parents[1] / 'REFERENCE.md'
    assert main(['reference']) == 0
    assert capsys.readouterr().out == reference.read_text()


def test_cli_reference_explains_its_libcst_requirement(monkeypatch, capsys):
    from pyo3stubs.cli import main

    monkeypatch.setattr('pyo3stubs.cli.importlib.util.find_spec', lambda _name: None)

    with pytest.raises(SystemExit) as exit_info:
        main(['reference'])

    assert exit_info.value.code == 2
    assert 'reference requires LibCST' in capsys.readouterr().err


@pytest.mark.usefixtures('rust_parser', 'libcst_provider')
def test_gen_docs_writes_the_stub_even_when_its_contract_fails(
    tmp_path, pristine_stub, capsys
):
    """The repair output remains available while the command reports violations."""
    from pyo3stubs.cli import main

    stub = seeded(
        pristine_stub,
        '"""A documented function.',
        '"""Stale prose.',
    )
    stub = seeded(
        stub,
        'class Open:\n    """A subclassable class (``#[pyclass(subclass)]`` analogue)."""',
        'class Open:\n'
        '    """A subclassable class (``#[pyclass(subclass)]`` analogue)."""\n\n'
        '    def narrowed(self) -> int: ...',
    )
    cfg = make_config(tmp_path, stub_text=stub)
    shim = _write_config_shim(tmp_path, cfg)

    assert main(['gen-docs', '--config', str(shim)]) == 1
    report = capsys.readouterr()
    assert 'wrote ' in report.out
    assert 'stub docstring missing or empty' in report.err
    rendered = cfg.stub_path.read_text()
    assert 'Stale prose.' not in rendered
    assert '    def narrowed(self) -> int: ...' in rendered


@pytest.mark.usefixtures('rust_parser', 'libcst_provider')
def test_gen_docs_reports_incomplete_generated_prose(
    tmp_path, pristine_stub, monkeypatch, capsys
):
    from pyo3stubs.cli import main

    runtime = importlib.import_module('fakepkg._lib')
    monkeypatch.setattr(
        runtime.documented, '__doc__', 'Repeat text without documenting its arguments.'
    )
    cfg = make_config(tmp_path, stub_text=pristine_stub)
    shim = _write_config_shim(tmp_path, cfg)

    assert main(['gen-docs', '--config', str(shim)]) == 1
    report = capsys.readouterr()
    assert "parameter 'a' is not documented" in report.err
    assert 'no Returns section' in report.err
    assert 'Repeat text without documenting its arguments.' in cfg.stub_path.read_text()


@pytest.mark.usefixtures('rust_parser', 'libcst_provider')
def test_gen_docs_validates_the_repaired_document_not_the_stale_input(
    tmp_path, pristine_stub, capsys
):
    from pyo3stubs.cli import main

    cfg = make_config(
        tmp_path,
        stub_text=seeded(pristine_stub, 'a : int', 'removed_parameter : int'),
    )
    shim = _write_config_shim(tmp_path, cfg)

    assert main(['gen-docs', '--config', str(shim)]) == 0
    assert 'doc-structure' in capsys.readouterr().out
    assert 'removed_parameter : int' not in cfg.stub_path.read_text()


def test_an_empty_optional_config_deactivates_its_gate(tmp_path):
    """A config that checks nothing must not report that its rule held.

    `DualityConfig(pairs=())` and `SurfaceConfig(targets=())` compare no
    classes at all; the collectors return no violations, so the gate printed
    success -- the same lie as an unconfigured gate passing.
    """
    empty = make_config(
        tmp_path,
        duality=DualityConfig(pairs=()),
        surface=SurfaceConfig(targets=()),
    )
    assert gate('duality').run(empty).status is Status.INACTIVE
    assert gate('surface').run(empty).status is Status.INACTIVE


def test_config_rejects_paths_that_would_silently_pass(tmp_path):
    """A missing `src_root` must raise, not make every Rust gate return clean.

    `Path.rglob` on a nonexistent directory yields nothing, so before this the
    four source-scanning gates reported no violations and the run went green
    having read no files. Measured then: `text-signature` found one violation
    against the real fixture root and none against a typo.
    """
    real = make_config(tmp_path)

    with pytest.raises(ValueError, match='src_root'):
        replace(real, src_root=tmp_path / 'no-such-src')

    with pytest.raises(ValueError, match='stub_path'):
        replace(real, stub_path=tmp_path / 'no-such-stub.pyi')


def test_config_rejects_an_unknown_disabled_gate(tmp_path):
    with pytest.raises(ValueError, match='no such gate'):
        make_config(tmp_path, disabled_gates=frozenset({'structual'}))


def test_signature_coverage_requires_allowlist(tmp_path):
    errors = structural(make_config(tmp_path, uninspectable_allowlist={}))
    assert any('hidden_callable' in e and 'inspect.signature' in e for e in errors)


def test_signature_coverage_flags_stale_allowlist(tmp_path):
    cfg = make_config(
        tmp_path,
        uninspectable_allowlist={
            'hidden_callable': 'fixture: __signature__ raises',
            'documented': 'stale: perfectly inspectable',
        },
    )
    assert any('documented' in e and 'inspectable again' in e for e in structural(cfg))


def _class_signature_fixture(tmp_path, pristine_stub, monkeypatch, allowlist):
    lib = importlib.import_module('fakepkg._lib')

    class UninspectableClassSignature(type):
        @property
        def __signature__(cls) -> inspect.Signature:
            raise ValueError('class binding signature is opaque')

    class SignatureBlind(metaclass=UninspectableClassSignature):
        """A public class with an opaque binding signature."""

    class NeverConstructor(metaclass=UninspectableClassSignature):
        """A class whose stub explicitly prohibits construction."""

        def __new__(cls, _value: object):
            raise TypeError('not constructible')

    class NoReturnConstructor(metaclass=UninspectableClassSignature):
        """A class whose stub constructor never returns."""

        def __new__(cls):
            raise TypeError('not constructible')

    for name, cls in (
        ('SignatureBlind', SignatureBlind),
        ('NeverConstructor', NeverConstructor),
        ('NoReturnConstructor', NoReturnConstructor),
    ):
        monkeypatch.setattr(lib, name, cls, raising=False)
    monkeypatch.setattr(
        lib,
        '__all__',
        [*lib.__all__, 'SignatureBlind', 'NeverConstructor', 'NoReturnConstructor'],
    )

    stub = seeded(
        pristine_stub,
        'from typing import Final, final, overload',
        'from typing import Final, Never, NoReturn, final, overload',
    )
    stub = seeded(
        stub,
        "__all__ = ['Open', 'Sealed', 'documented', 'overloaded']",
        "__all__ = ['Open', 'Sealed', 'documented', 'overloaded', "
        "'SignatureBlind', 'NeverConstructor', 'NoReturnConstructor']",
    )
    stub += '''\

class SignatureBlind:
    """A public class with an opaque binding signature."""

class NeverConstructor:
    """A class whose stub explicitly prohibits construction."""
    def __new__(cls, value: Never, /) -> NeverConstructor: ...

class NoReturnConstructor:
    """A class whose stub constructor never returns."""
    def __new__(cls) -> NoReturn: ...
'''
    return (
        make_config(
            tmp_path,
            stub_text=stub,
            uninspectable_allowlist=allowlist,
        ),
        lib,
    )


def test_signature_coverage_reports_uninspectable_class_bindings(
    tmp_path, pristine_stub, monkeypatch
):
    cfg, _lib = _class_signature_fixture(
        tmp_path,
        pristine_stub,
        monkeypatch,
        {'hidden_callable': 'fixture: __signature__ raises'},
    )

    errors = structural(cfg)

    assert any(
        'SignatureBlind: inspect.signature fails' in error for error in errors
    ), errors
    assert not any(
        name in error
        for error in errors
        for name in ('NeverConstructor', 'NoReturnConstructor')
    ), errors


def test_signature_coverage_allows_a_reasoned_class_binding_blind_spot(
    tmp_path, pristine_stub, monkeypatch
):
    cfg, _lib = _class_signature_fixture(
        tmp_path,
        pristine_stub,
        monkeypatch,
        {
            'hidden_callable': 'fixture: __signature__ raises',
            'SignatureBlind': 'fixture metaclass makes class signature unreadable',
        },
    )

    assert not any(
        'SignatureBlind: inspect.signature fails' in error for error in structural(cfg)
    )


def test_signature_coverage_rejects_empty_and_stale_class_allowlist_entries(
    tmp_path, pristine_stub, monkeypatch
):
    cfg, lib = _class_signature_fixture(
        tmp_path,
        pristine_stub,
        monkeypatch,
        {
            'hidden_callable': 'fixture: __signature__ raises',
            'SignatureBlind': '',
        },
    )
    errors = structural(cfg)
    assert any(
        "uninspectable allowlist entry 'SignatureBlind' needs a non-empty reason"
        in error
        for error in errors
    ), errors

    monkeypatch.setattr(
        lib,
        'SignatureBlind',
        type('SignatureBlind', (), {'__doc__': 'A public class.'}),
    )
    stale = make_config(
        tmp_path,
        stub_text=cfg.stub_path.read_text(),
        uninspectable_allowlist={
            'hidden_callable': 'fixture: __signature__ raises',
            'SignatureBlind': 'fixture metaclass makes class signature unreadable',
        },
    )
    assert any(
        "uninspectable allowlist entry 'SignatureBlind' is inspectable again" in error
        for error in structural(stale)
    )


@pytest.mark.usefixtures('rust_parser')
def test_leak_allowlist_rot_is_reported(tmp_path):
    """An allowlist nobody prunes is how a real violation goes quiet."""
    cfg = make_config(
        tmp_path,
        leak_allowlist={
            'Orphan': 'fixture: deliberately unregistered',
            'Ghost': 'stale: no such pyclass',
        },
    )
    assert any("leak allowlist entry 'Ghost' is unused" in e for e in leaked_types(cfg))


def test_single_overload_flagged(tmp_path, pristine_stub):
    mutated = seeded(
        pristine_stub, '@overload\ndef overloaded(value: int) -> int: ...\n', ''
    )
    assert any(
        'single @overload' in e
        for e in structural(make_config(tmp_path, stub_text=mutated))
    )


def test_overload_hygiene_ignores_bound_receiver_kind_but_checks_operands(
    tmp_path, pristine_stub
):
    stub = (
        pristine_stub
        + """\

class ReceiverKinds:
    @overload
    def receiver(self, /, value: int) -> int: ...
    @overload
    def receiver(self, value: str) -> str: ...

    @overload
    def operand(self, value: int, /) -> int: ...
    @overload
    def operand(self, value: str) -> str: ...
"""
    )

    errors = structural(make_config(tmp_path, stub_text=stub))

    assert not any('ReceiverKinds.receiver.self' in error for error in errors), errors
    assert any(
        'ReceiverKinds.operand.value' in error
        and 'POSITIONAL_ONLY != canonical POSITIONAL_OR_KEYWORD' in error
        for error in errors
    ), errors


def test_finality_flags_missing_final(tmp_path, pristine_stub):
    mutated = seeded(pristine_stub, '@final\nclass Sealed:', 'class Sealed:')
    errors = structural(make_config(tmp_path, stub_text=mutated))
    assert any('Sealed' in e and '@final' in e for e in errors)


def test_finality_flags_spurious_final(tmp_path, pristine_stub):
    mutated = seeded(pristine_stub, 'class Open:', '@final\nclass Open:')
    errors = structural(make_config(tmp_path, stub_text=mutated))
    assert any('Open' in e and 'subclassable' in e for e in errors)


def test_match_args_value_drift(tmp_path, pristine_stub):
    mutated = seeded(pristine_stub, "('x', 'y')", "('y', 'x')")
    assert any(
        '__match_args__' in e
        for e in structural(make_config(tmp_path, stub_text=mutated))
    )


@pytest.mark.usefixtures('rust_parser')
def test_doc_contract_flags_missing_runtime_doc(tmp_path, monkeypatch):
    lib = importlib.import_module('fakepkg._lib')

    monkeypatch.setattr(lib.Sealed.method, '__doc__', None, raising=False)
    assert any('Sealed.method' in e for e in doc_contract(make_config(tmp_path)))


@pytest.mark.usefixtures('rust_parser')
def test_doc_contract_flags_missing_annotated_descriptor_doc(
    tmp_path, monkeypatch, pristine_stub
):
    from inspect import getattr_static

    lib = importlib.import_module('fakepkg._lib')

    descriptor = getattr_static(lib.Sealed, 'maybe')
    monkeypatch.setattr(type(descriptor), '__doc__', None)
    errors = doc_contract(make_config(tmp_path, stub_text=pristine_stub))
    assert any('Sealed.maybe: runtime docstring missing or empty' in e for e in errors)


@pytest.mark.parametrize('suffix', ['.py', '.pyi'])
@pytest.mark.usefixtures('rust_parser')
def test_doc_structure_checks_package_source_style(tmp_path, pristine_stub, suffix):
    cfg = make_config(tmp_path, stub_text=pristine_stub, docstring_style='numpy')
    source = cfg.stub_path.parent / f'facade{suffix}'
    source.write_text('''\
def helper(value):
    """Consume a value.

    Args:
        value: Input value.
    """
''')
    assert any(
        str(source) in error and 'expected numpy-style' in error
        for error in doc_structure(cfg)
    )
    assert not any(
        'expected numpy-style' in error
        for error in doc_structure(replace(cfg, docstring_style=None))
    )


@pytest.mark.usefixtures('rust_parser')
def test_doc_structure_checks_runtime_style_before_exemptions(
    tmp_path, monkeypatch, pristine_stub
):
    lib = importlib.import_module('fakepkg._lib')

    cfg = make_config(
        tmp_path,
        stub_text=pristine_stub,
        docstring_style='numpy',
        doc_structure_allowlist={'Sealed.method': 'Signature prose is exempt.'},
    )
    monkeypatch.setattr(
        lib.Sealed.method, '__doc__', 'Return a value.\n\nReturns:\n    int: Value.'
    )
    assert any(
        'Sealed.method: Returns: expected numpy-style' in error
        for error in doc_structure(cfg)
    )


@pytest.mark.usefixtures('rust_parser')
def test_doc_structure_allows_concise_descriptor_without_returns(
    tmp_path, monkeypatch, pristine_stub
):
    from inspect import getattr_static

    lib = importlib.import_module('fakepkg._lib')

    descriptor = getattr_static(lib.Sealed, 'maybe')
    monkeypatch.setattr(type(descriptor), '__doc__', 'Optional payload.')
    errors = doc_structure(make_config(tmp_path, stub_text=pristine_stub))
    assert not any('Sealed.maybe: no Returns section' in e for e in errors)


@pytest.mark.usefixtures('rust_parser')
def test_doc_structure_keeps_a_property_only_module_in_its_subjects(tmp_path):
    from pyo3stubs.doc_structure import collect_errors

    stub = '''\
class Shape:
    """A shape."""

    @property
    def area(self) -> float:
        """Area."""
'''
    cfg = make_config(
        tmp_path,
        stub_text=stub,
        module='fakepkg.property_only',
    )

    assert doc_contract(cfg) == []
    findings = collect_errors(cfg)
    assert findings.examined == 2
    assert list(findings) == []


@pytest.mark.usefixtures('rust_parser')
def test_doc_contract_requires_constructor_prose_not_just_class_prose(tmp_path):
    stub = '''\
class Widget:
    """A widget."""

    def __new__(cls, size: int = 3) -> Widget: ...
'''
    cfg = make_config(
        tmp_path,
        stub_text=stub,
        module='fakepkg.constructor_only',
    )

    assert any(
        'Widget.__new__: stub docstring missing or empty' in error
        for error in doc_contract(cfg)
    )


@pytest.mark.usefixtures('rust_parser')
def test_doc_structure_uses_the_binding_signature_for_constructor_parameters(
    tmp_path,
):
    stub = '''\
class Widget:
    """A widget."""

    def __new__(cls, size: int = 3) -> Widget:
        """Build a widget.

        Returns
        -------
        Widget
        """
'''
    cfg = make_config(
        tmp_path,
        stub_text=stub,
        module='fakepkg.constructor_only',
    )

    assert any(
        "Widget.__new__: parameter 'size' is not documented" in error
        for error in doc_structure(cfg)
    )


@pytest.mark.usefixtures('rust_parser')
def test_doc_structure_rejects_constructor_default_drift(tmp_path):
    stub = '''\
class Widget:
    """A widget."""

    def __new__(cls, size: int = 3) -> Widget:
        """Build a widget.

        Parameters
        ----------
        size : int, default 4
            Requested size.

        Returns
        -------
        Widget
        """
'''
    cfg = make_config(
        tmp_path,
        stub_text=stub,
        module='fakepkg.constructor_only',
    )

    assert any(
        'Widget.__new__.size: documented default 4 != runtime 3' in error
        for error in doc_structure(cfg)
    )


@pytest.mark.parametrize(
    'signature',
    [
        pytest.param('a: Orphan, /', id='positional-only'),
        pytest.param('*rest: Orphan', id='vararg'),
        pytest.param('**kw: Orphan', id='kwarg'),
        pytest.param('a: Orphan', id='positional-or-keyword'),
        pytest.param('*, a: Orphan', id='keyword-only'),
    ],
)
@pytest.mark.usefixtures('rust_parser')
def test_leak_scan_sees_every_parameter_kind(tmp_path, pristine_stub, signature):
    """A leaked pyclass hides just as well behind `/` or `**` as anywhere else.

    Only `args` and `kwonlyargs` were walked, so `posonlyargs`, `*args` and
    `**kwargs` annotations were invisible -- and gometry's stub alone carries
    136 `, /` markers. Each kind is seeded alone: a signature leaking through
    several at once passes on the strength of whichever is already covered.
    """
    mutated = seeded(pristine_stub, _DOCUMENTED, f'def documented({signature}) -> str:')
    errors = leaked_types(make_config(tmp_path, stub_text=mutated, leak_allowlist={}))
    # Not `any('Orphan' in e)`: the fixture's unregistered-pyclass error also
    # names Orphan, so the loose form passed for every kind even when the
    # parameter itself was never walked.
    assert any(
        'documented: annotation references leaked pyclass' in e for e in errors
    ), errors


@pytest.mark.parametrize(
    ('exports', 'expect'),
    [
        (
            "['Open', 'Sealed', 'documented', 'overloaded', 'removed']",
            "'removed' is exported but the stub never defines it",
        ),
        (
            "['Open', 'Sealed', 'documented', 'overloaded', 'Open']",
            "'Open' listed twice",
        ),
    ],
    ids=['undefined', 'duplicate'],
)
def test_structural_rejects_export_rot(tmp_path, pristine_stub, exports, expect):
    mutated = seeded(
        pristine_stub,
        "__all__ = ['Open', 'Sealed', 'documented', 'overloaded']",
        f'__all__ = {exports}',
    )
    errors = structural(make_config(tmp_path, stub_text=mutated))
    assert any(expect in e for e in errors), errors


def test_structural_accepts_exports_defined_in_every_try_branch(tmp_path):
    stub = """\
__all__ = [
    'from_try',
    'from_handler',
    'from_else',
    'from_finally',
    'from_star_handler',
]

try:
    def from_try() -> None: ...
except ImportError:
    def from_handler() -> None: ...
else:
    def from_else() -> None: ...
finally:
    def from_finally() -> None: ...

try:
    pass
except* ValueError:
    def from_star_handler() -> None: ...
"""

    errors = structural(make_config(tmp_path, stub_text=stub))

    assert not any(
        'is exported but the stub never defines it' in error for error in errors
    ), errors


@pytest.mark.usefixtures('mypy_provider')
def test_validity_rejects_a_shadowed_overload_whatever_the_config(
    tmp_path, pristine_stub
):
    """An overload an earlier one fully covers is dead, even where a project
    disables mypy's overlap codes for deliberate scalar-or-batch overlap.
    """
    from pyo3stubs.oracle import collect_validity_errors

    shadowed = seeded(
        pristine_stub,
        '@overload\ndef overloaded(value: int) -> int: ...',
        '@overload\ndef overloaded(value: object) -> object: ...\n'
        '@overload\ndef overloaded(value: int) -> int: ...',
    )
    config = tmp_path / 'mypy.ini'
    config.write_text(
        '[mypy]\ndisable_error_code = overload-overlap, overload-cannot-match\n'
    )
    errors = collect_validity_errors(
        make_config(tmp_path, stub_text=shadowed, mypy_config=config)
    )
    assert any('will never be matched' in e for e in errors), errors


@pytest.mark.usefixtures('mypy_provider')
def test_validity_checks_only_targets_not_enclosing_package_siblings(tmp_path):
    """Resolving ``pkg._lib.pyi`` via ``MYPYPATH`` loads ``pkg/__init__.py``,
    which must not leak diagnostics from sibling ``.py`` modules unless those
    modules are explicitly listed in ``typecheck_targets``.
    """
    from pyo3stubs.oracle import collect_validity_errors

    package = tmp_path / 'pkg'
    package.mkdir()
    (package / '__init__.py').write_text('from pkg._helper import broken as broken\n')
    (package / '_helper.py').write_text(
        'def broken() -> int:\n    return "not-an-int"\n'
    )
    stub = package / '_lib.pyi'
    stub.write_text('def ok(value: int) -> int: ...\n')

    base = make_config(tmp_path, module='pkg._lib', stub_path=stub)
    assert collect_validity_errors(base) == []

    # Opting the whole package into typecheck_targets still checks the siblings.
    package_wide = make_config(
        tmp_path, module='pkg._lib', stub_path=stub, typecheck_targets=(package,)
    )
    assert any('_helper.py' in e for e in collect_validity_errors(package_wide))

    # Errors in the stub itself are still reported under --follow-imports=silent.
    stub.write_text('def bad() -> MissingType: ...\n')
    stub_errors = collect_validity_errors(base)
    assert any('_lib.pyi' in e and 'MissingType' in e for e in stub_errors), stub_errors


@pytest.mark.usefixtures('rust_parser')
def test_doc_contract_rejects_an_ellipsis_body_as_prose(tmp_path, pristine_stub):
    """A stub body containing `...` does not provide author prose.

    The runtime fixture has no corresponding ``narrowed`` member, so the shared
    subject inventory must report the missing documentation until the stub
    override carries a non-empty docstring.
    """
    # `narrowed` exists only in the stub, so it takes the stub-override branch.
    mutated = seeded(
        pristine_stub, _SEALED, f'{_SEALED}\n    def narrowed(self) -> int: ...'
    )
    assert any(
        'Sealed.narrowed: stub docstring missing or empty' in e
        for e in doc_contract(make_config(tmp_path, stub_text=mutated))
    )

    documented = seeded(
        mutated,
        '    def narrowed(self) -> int: ...',
        '    def narrowed(self) -> int:\n        """Narrows the inherited return."""',
    )
    assert doc_contract(make_config(tmp_path, stub_text=documented)) == []


@pytest.mark.usefixtures('rust_parser')
def test_doc_contract_accepts_an_override_documented_by_inheritance(
    tmp_path, pristine_stub, monkeypatch
):
    """A stub override that narrows an inherited method needs no prose.

    At runtime the name resolves through the class hierarchy to the base
    method and its docstring, which type checkers show for an override that
    has none of its own. A def with no runtime counterpart still fires.
    """
    lib = importlib.import_module('fakepkg._lib')

    class Base:
        def narrowed(self, value: int, flag: bool = True) -> int:
            """Narrow an inherited operation.

            Parameters
            ----------
            value : int
                The value.
            flag : bool, default True
                Whether to keep the sign.

            Returns
            -------
            int
                The result.
            """
            return value if flag else -value

    monkeypatch.setattr(
        lib, 'Open', type('Open', (Base,), {'__doc__': lib.Open.__doc__})
    )
    anchor = '    """A subclassable class (``#[pyclass(subclass)]`` analogue)."""'
    mutated = seeded(
        pristine_stub,
        anchor,
        f'{anchor}\n    def narrowed(self, value: int, flag: bool = True) -> int: ...',
    )
    cfg = make_config(tmp_path, stub_text=mutated)
    assert doc_contract(cfg) == []
    subject = next(
        subject
        for subject in iter_doc_subjects(CheckContext(cfg))
        if subject.qualname == 'Open.narrowed'
    )
    assert subject.qualname == 'Open.narrowed'
    assert inspect.cleandoc(subject.prose or '') == inspect.cleandoc(
        Base.narrowed.__doc__ or ''
    )
    parameters = subject.parameters
    assert parameters is not None
    assert tuple(parameter.name for parameter in parameters) == (
        'value',
        'flag',
    )
    assert parameters[1].default is True
    assert doc_structure(cfg) == []

    changed_default = seeded(
        mutated,
        'def narrowed(self, value: int, flag: bool = True) -> int: ...',
        'def narrowed(self, value: int, flag: bool = False) -> int: ...',
    )
    changed_cfg = make_config(tmp_path, stub_text=changed_default)
    errors = doc_structure(changed_cfg)
    assert any(
        'Open.narrowed.flag: documented default True != runtime False' in error
        for error in errors
    ), errors

    monkeypatch.undo()
    assert any(
        'Open.narrowed: stub docstring missing or empty' in error
        for error in doc_contract(changed_cfg)
    )


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_flags_param_drift(tmp_path, pristine_src):
    mutated = seeded(
        pristine_src,
        'text_signature = "(a, b=\'x\')"',
        'text_signature = "(a, c=\'x\')"',
    )
    errors = text_signature(make_config(tmp_path, src_text=mutated))
    assert any('text_signature params' in e for e in errors), errors


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_matches_keyword_only_args_after_module_receiver(
    tmp_path,
    pristine_src,
):
    source = seeded(
        seeded(
            pristine_src,
            'signature = (a, b = "x"),',
            'signature = (*, a, b = "x"),',
        ),
        'text_signature = "(a, b=\'x\')"',
        'text_signature = "($module, /, *, a, b=\'x\')"',
    )
    assert text_signature(make_config(tmp_path, src_text=source)) == []

    positional_source = seeded(
        source,
        'signature = (*, a, b = "x"),',
        'signature = (a, b = "x"),',
    )
    positional_root = tmp_path / 'positional'
    positional_root.mkdir()
    errors = text_signature(make_config(positional_root, src_text=positional_source))
    assert len(errors) == 1, errors
    assert 'text_signature params' in errors[0]


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_flags_literal_default_drift(tmp_path, pristine_src):
    mutated = seeded(pristine_src, 'b = "x"', 'b = "y"')
    errors = text_signature(make_config(tmp_path, src_text=mutated))
    # Not `any('default' in e)`: both text_signature messages contain that word,
    # so the loose form passed while the gate was emitting the wrong one.
    assert len(errors) == 1, errors
    assert 'text_signature default \'x\' != signature default "y"' in errors[0]


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_rejects_none_against_a_different_exposed_default(
    tmp_path,
    pristine_src,
):
    mutated = seeded(pristine_src, 'b = "x"', 'b = None')
    errors = text_signature(make_config(tmp_path, src_text=mutated))

    assert len(errors) == 1, errors
    assert 'text_signature default' in errors[0]


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_rejects_an_unresolved_rust_default_comparison(
    tmp_path,
    pristine_src,
):
    mutated = seeded(pristine_src, 'b = "x"', 'b = DEFAULT_VALUE')
    errors = text_signature(make_config(tmp_path, src_text=mutated))

    assert len(errors) == 1, errors
    assert 'cannot verify' in errors[0]


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_requires_exact_source_owned_default_presentations(
    tmp_path,
    pristine_src,
):
    source = seeded(pristine_src, 'b = "x"', 'b = EffectiveDefault::Canonical')
    aliases = {
        'EffectiveDefault::Canonical': TextSignatureDefault(
            value='x',
            reason='the Rust wrapper resolves to its declared effective default',
        ),
    }
    cfg = make_config(
        tmp_path,
        src_text=source,
        text_signature_default_aliases=aliases,
    )
    assert text_signature(cfg) == []

    drifted = seeded(
        source,
        'text_signature = "(a, b=\'x\')"',
        'text_signature = "(a, b=\'y\')"',
    )
    drifted_root = tmp_path / 'drifted'
    drifted_root.mkdir()
    errors = text_signature(
        make_config(
            drifted_root,
            src_text=drifted,
            text_signature_default_aliases=aliases,
        )
    )
    assert len(errors) == 1, errors
    assert "source-owned public default 'x'" in errors[0]
    assert 'effective default' in errors[0]


@pytest.mark.usefixtures('rust_parser')
@pytest.mark.parametrize(
    'value', ['auto', Ellipsis], ids=['public-token', 'ellipsis-sentinel']
)
def test_text_signature_requires_declared_default_without_an_override(
    tmp_path, pristine_src, value
):
    source = seeded(
        pristine_src, 'signature = (a, b = "x")', 'signature = (a, b = Mode::Auto)'
    )
    source = seeded(source, ', text_signature = "(a, b=\'x\')"', '')
    cfg = make_config(
        tmp_path,
        src_text=source,
        text_signature_default_aliases={
            'Mode::Auto': TextSignatureDefault(
                value=value, reason='The explicit public presentation of Mode'
            ),
        },
    )
    errors = text_signature(cfg)
    if value is Ellipsis:
        assert errors == []
        return
    assert len(errors) == 1
    assert 'no text_signature exposes it' in errors[0]
    assert "'auto'" in errors[0]


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_rejects_unused_default_presentations(tmp_path, pristine_src):
    cfg = make_config(
        tmp_path,
        src_text=pristine_src,
        text_signature_default_aliases={
            'Unused::DEFAULT': TextSignatureDefault(
                value=1,
                reason='a deliberately translated source default',
            ),
        },
    )

    assert text_signature(cfg) == [
        "text_signature_default_aliases: unused Rust default expression 'Unused::DEFAULT'"
    ]


def test_text_signature_default_presentations_require_a_reason():
    with pytest.raises(ValueError, match='reason must not be empty'):
        TextSignatureDefault(value='x', reason='')


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_validates_syntax_with_a_rust_kwargs_binding(
    tmp_path,
    pristine_src,
):
    mutated = seeded(
        seeded(
            pristine_src,
            'signature = (a, b = "x"),',
            'signature = (a, **kwargs),',
        ),
        'text_signature = "(a, b=\'x\')"',
        'text_signature = "(a, b=)"',
    )
    errors = text_signature(make_config(tmp_path, src_text=mutated))

    assert len(errors) == 1, errors
    assert 'not a valid Python signature' in errors[0]


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_ignores_spelling_of_the_same_value(tmp_path, pristine_src):
    """`1_000` and `1000` are one value; only a different value is drift."""
    same = seeded(seeded(pristine_src, 'b = "x"', 'b = 1_000'), "b='x'", 'b=1000')
    assert text_signature(make_config(tmp_path, src_text=same)) == []

    drifted = seeded(seeded(pristine_src, 'b = "x"', 'b = 1_000'), "b='x'", 'b=999')
    assert len(text_signature(make_config(tmp_path, src_text=drifted))) == 1


@pytest.mark.parametrize('literal', [',', '(', ')('])
@pytest.mark.usefixtures('rust_parser')
def test_text_signature_survives_a_delimiter_inside_a_default(
    tmp_path, pristine_src, literal
):
    """A separator inside a Rust string default is not a separator.

    Splitting raw text on commas turned `b = ","` into two parameters, and
    counting parentheses over an unbalanced `"("` ran the scan off the end of
    the attribute and raised `IndexError` with no file or line. The grammar
    knows all three are one string literal.
    """
    src = seeded(
        seeded(pristine_src, 'b = "x"', f'b = "{literal}"'),
        "b='x'",
        f"b='{literal}'",
    )
    assert text_signature(make_config(tmp_path, src_text=src)) == []


@pytest.mark.usefixtures('rust_parser')
def test_text_signature_rejects_a_body_that_is_not_python(tmp_path, pristine_src):
    """CPython's `inspect` parses `__text_signature__` as Python; so do we."""
    src = seeded(
        pristine_src, 'text_signature = "(a, b=\'x\')"', 'text_signature = "(a, b=)"'
    )
    errors = text_signature(make_config(tmp_path, src_text=src))
    assert any('not a valid Python signature' in e for e in errors), errors


@pytest.mark.parametrize(
    'invocation',
    [
        pytest.param('geometry_leaf!(PyPoint, "Point", "doc");', id='bare'),
        pytest.param(
            'crate::leaves::geometry_leaf!(PyPoint, "Point", "doc");', id='scoped'
        ),
        pytest.param(
            'geometry_leaf!(\n    PyPoint,\n    "Point",\n    "doc, with a comma",\n);',
            id='multiline-with-a-comma-in-a-literal',
        ),
    ],
)
@pytest.mark.usefixtures('rust_parser')
def test_a_macro_declared_pyclass_is_found_by_argument_position(tmp_path, invocation):
    """Positions read off the parsed token tree, not a regex over raw text.

    The regex form this replaced decided its semantics by capture-group
    *count*, needed a `(?P<py>...)` convention to be remembered, and matched
    text rather than syntax -- so a comma inside a doc-comment argument could
    shift what it captured.
    """
    cfg = make_config(
        tmp_path,
        src_text=invocation + '\n',
        macro_exports=(MacroExport(macro='geometry_leaf', rust=0, python=1),),
    )
    assert rust_class_map(cfg)['PyPoint'] == 'Point'
    assert pyclass_names(cfg)['Point'].endswith('lib.rs')


@pytest.mark.usefixtures('rust_parser')
def test_a_single_name_macro_export_defaults_rust_to_the_python_name(tmp_path):
    cfg = make_config(
        tmp_path,
        src_text='simple_leaf!("Widget");\n',
        macro_exports=(MacroExport(macro='simple_leaf', python=0),),
    )
    assert rust_class_map(cfg) == {'Widget': 'Widget'}


@pytest.mark.usefixtures('rust_parser')
def test_rust_scan_skips_cfg_test_modules(tmp_path):
    """A pyclass inside a ``#[cfg(test)]`` module never ships; the scan skips it."""
    src = (
        '#[pyclass]\n'
        'struct Shipped;\n'
        '\n'
        '#[cfg(test)]\n'
        'mod tests {\n'
        '    // a "{" inside comments or strings must not break brace matching\n'
        '    const BRACE: &str = "{";\n'
        '\n'
        '    #[pyclass(frozen)]\n'
        '    struct TestOnlyBenchmark;\n'
        '}\n'
    )
    cfg = make_config(tmp_path, src_text=src)
    assert set(rust_class_map(cfg)) == {'Shipped'}
    assert pyclass_names(cfg)['Shipped'].endswith('lib.rs')


@pytest.mark.usefixtures('rust_parser')
def test_rust_scan_scope_drops_only_proven_test_cfg_items(tmp_path):
    src = """\
#[pyclass]
struct Shipped;
#[cfg(test)]
#[pyclass]
struct TestOnly;
#[cfg(not(test))]
#[pyclass]
struct NotTest;
#[cfg(any(test, feature = "mixed"))]
#[pyclass]
struct Mixed;
#[cfg(all(test, feature = "mixed"))]
#[pyclass]
struct DefinitelyTest;
#[cfg_attr(test, cfg(test))]
#[pyclass]
struct CfgAttr;
#[cfg(not(test))]
#[cfg(target_os = "linux")]
#[pyclass]
struct MultipleCfg;
#[cfg(test)]
mod tests {
    #[pyclass]
    struct NestedTest;
}
"""
    cfg = make_config(tmp_path, src_text=src)
    export = {
        item.name
        for source in iter_sources(cfg)
        for item in source.walk()
        if item.attr('pyclass') is not None
    }
    raw = {
        item.name
        for source in iter_sources(cfg, scope='all')
        for item in source.walk()
        if item.attr('pyclass') is not None
    }

    assert export == {'Shipped', 'NotTest', 'Mixed', 'CfgAttr', 'MultipleCfg'}
    assert raw == {
        'Shipped',
        'TestOnly',
        'NotTest',
        'Mixed',
        'DefinitelyTest',
        'CfgAttr',
        'MultipleCfg',
        'NestedTest',
    }


@pytest.mark.usefixtures('rust_parser')
def test_rust_scan_retains_nodes_and_recovers_macro_items_with_source_lines(
    tmp_path,
):
    src = r"""
const TEXT: &str = r####"#[pyfunction] fn fake() -> PyGeometry { "}" }"####;
macro_rules! wrapper {
    () => {
        #[pyo3::pyfunction]
        fn definition_only<'a>(value: &'a PyGeometry) -> PyGeometry { todo!() }
    };
}
#[pyo3::pyfunction]
fn live<'a>(
    value: &'a crate::PyGeometry,
) -> ::pyo3::PyResult<Option<crate::PyGeometry>> {
    /* outer comment { /* nested comment } */ */
    let _brace = "{ #[pyfunction] fn fake() -> PyGeometry {} }";
    let _ = value;
    Ok(None)
}
frozen_pymethods! {
    impl PyGeometry {
        fn wrapped<'a>(&'a self) -> crate::PyResult<crate::PyGeometry> { todo!() }
    }
}
"""
    cfg = make_config(tmp_path, src_text=src)
    source = iter_sources(cfg, scope='all')[0]
    functions = {
        item.name: item for item in source.walk() if item.kind == 'function_item'
    }

    assert set(functions) == {'live', 'wrapped'}
    assert functions['live'].type_node is not None
    text = functions['live'].type_node.text
    assert text is not None
    assert text.decode() == functions['live'].ty
    assert functions['live'].ty.replace(' ', '').replace('\n', '') == (
        '::pyo3::PyResult<Option<crate::PyGeometry>>'
    )
    live_line = next(
        line
        for line, content in enumerate(src.splitlines(), 1)
        if content.startswith('fn live')
    )
    wrapped_line = next(
        line
        for line, content in enumerate(src.splitlines(), 1)
        if content.strip().startswith('fn wrapped')
    )
    assert functions['live'].line == live_line
    assert functions['wrapped'].line == wrapped_line
    macro = next(item for item in source.walk() if item.kind == 'macro_invocation')
    assert macro.name == 'frozen_pymethods'
    assert macro.text.startswith('frozen_pymethods!')


@pytest.mark.usefixtures('rust_parser')
def test_rust_scan_attribute_arguments_preserve_nested_tokens_and_unicode(tmp_path):
    src = """
// A multibyte prefix: ö
#[pyo3(name = "é,()", signature = (x = "a,b", y = call(1, 2)), frozen)]
struct Example;
"""
    source = iter_sources(make_config(tmp_path, src_text=src), scope='all')[0]
    item = next(item for item in source.walk() if item.name == 'Example')
    attr = item.attr('pyo3')
    assert attr is not None
    assert attr.params == (
        ('name', '"é,()"'),
        ('signature', '(x = "a,b", y = call(1, 2))'),
        ('frozen', ''),
    )


@pytest.mark.usefixtures('rust_parser')
def test_rust_scan_ignores_pyclasses_that_are_not_code(tmp_path):
    """A `#[pyclass]` in a comment, a string, or a macro *definition* is not one.

    Regex scanning over raw text saw all three as declarations. The grammar
    classifies them as `line_comment`, `block_comment`, `string_literal` and
    `macro_definition` respectively, so the phantom-export class is gone by
    construction rather than by another exclusion pattern. Measured against this
    exact source, the regex reported all five names; the grammar reports one.
    """
    src = (
        '// #[pyclass] pub struct Commented;\n'
        '/* #[pyclass] pub struct Blocked; */\n'
        'const DOC: &str = "#[pyclass] pub struct Quoted;";\n'
        'macro_rules! leaf {\n'
        '    ($name:ident) => {\n'
        '        #[pyclass]\n'
        '        pub struct Templated;\n'
        '    };\n'
        '}\n'
        '#[pyclass]\n'
        'pub struct Real;\n'
    )
    cfg = make_config(tmp_path, src_text=src)
    assert set(rust_class_map(cfg)) == {'Real'}


@pytest.mark.usefixtures('rust_parser')
def test_rust_scan_does_not_leak_fields_across_a_unit_struct(tmp_path):
    """A unit struct has no body, so it cannot own the next struct's fields.

    Brace scanning started at the unit struct's `;` and found the *following*
    struct's `{`, so `Marker` inherited `Holder`'s `#[pyo3(get)]` field and the
    nullability gate demanded `Marker.value: | None`.
    """
    src = (
        '#[pyclass]\n'
        'pub struct Marker;\n'
        '\n'
        '#[pyclass]\n'
        'pub struct Holder {\n'
        '    #[pyo3(get)]\n'
        '    value: Option<i64>,\n'
        '}\n'
    )
    # Both stub classes declare `value: int`, so the gate has something to
    # report for either one -- an absent member would make the Marker half of
    # this assertion pass whatever the scan attributed to it.
    stub = 'class Marker:\n    value: int\n\nclass Holder:\n    value: int\n'
    errors = rust_nullability(make_config(tmp_path, src_text=src, stub_text=stub))
    assert any('Holder.value' in e for e in errors), errors
    assert [e for e in errors if 'Marker' in e] == []


@pytest.mark.usefixtures('rust_parser')
@pytest.mark.parametrize('annotation', ['Any', 'typing.Any', 'object', 'list[Any]'])
def test_rust_nullability_accepts_any_and_object(tmp_path, annotation):
    # The fixture's Sealed.maybe getter returns Option<i64>.
    stub = f'import typing\nfrom typing import Any\nclass Sealed:\n    maybe: {annotation}\n'
    errors = rust_nullability(make_config(tmp_path, stub_text=stub))
    if annotation == 'list[Any]':
        (error,) = errors
        assert '`list[Any]` does not admit None' in error
    else:
        assert errors == []


def test_token_scan_is_bounded_by_its_own_macro(tmp_path, pristine_src):
    """The enum a token macro declares is the one inside its token tree.

    An unbounded forward search adopted the next `enum` anywhere later in the
    file, so an empty macro silently borrowed an unrelated name.
    """
    src = pristine_src + '\ntoken_enum! {}\n\npub enum Unrelated { A }\n'
    errors = gate('token-vocabulary').run(make_config(tmp_path, src_text=src)).errors
    assert errors == []


@pytest.mark.parametrize(
    ('descriptor', 'injected'),
    [
        pytest.param(vars(object)['__lt__'], False, id='wrapper_descriptor'),
        pytest.param(str.join, True, id='method_descriptor'),
        pytest.param(int.__dict__['real'], True, id='getset_descriptor'),
        pytest.param(dict.__dict__['fromkeys'], True, id='classmethod_descriptor'),
    ],
)
def test_only_cpython_slot_wrappers_keep_their_own_docs(descriptor, injected):
    """The descriptor kind decides, and all four kinds are real C-level ones.

    PyO3 emits methods as `method_descriptor`, getters as `getset_descriptor`
    and class constructors as `classmethod_descriptor` -- those carry the Rust
    `///` prose and must be injected. Only CPython's synthesised protocol slots
    are `wrapper_descriptor`, and their docstrings belong to CPython.

    The fake runtime is pure Python, where every member is a plain function, so
    no fixture member can tell the kinds apart. The stdlib supplies genuine
    instances of each, which is what makes this a test of the rule rather than
    of the fixture.
    """
    from pyo3stubs.ast_util import runtime_doc_for_stub

    assert (runtime_doc_for_stub('member', descriptor) is not None) is injected


def test_gen_docs_leaves_cpython_slot_wrappers_alone(
    tmp_path, pristine_stub, monkeypatch, render_stub_with_docs
):
    """A slot's doc belongs to CPython, not to the class that registered it.

    PyO3 exposes protocol methods as type slots; CPython synthesises the wrapper
    and supplies its own docstring, so ``__len__`` reads "Return len(self)."
    whatever the Rust ``///`` said. Injecting that overwrites the stub's own
    prose with boilerplate.

    ``list.__len__`` stands in for the PyO3 slot: a pure-Python ``def __len__``
    is a plain function, and only a C-level slot reproduces the descriptor kind
    that tells the two apart.
    """
    lib = importlib.import_module('fakepkg._lib')

    monkeypatch.setattr(lib.Sealed, '__len__', list.__len__, raising=False)
    assert lib.Sealed.__len__.__doc__ == 'Return len(self).'

    mutated = seeded(
        pristine_stub,
        _SEALED,
        f'{_SEALED}\n'
        '    def __len__(self) -> int:\n'
        '        """Number of things, as the stub author described it."""',
    )
    rendered = render_stub_with_docs(make_config(tmp_path, stub_text=mutated))

    assert 'Number of things, as the stub author described it.' in rendered
    assert 'Return len(self).' not in rendered


def test_signature_scan_and_doc_generation_never_execute_other_descriptors(
    tmp_path,
    pristine_stub,
    monkeypatch,
    render_stub_with_docs,
):
    lib = importlib.import_module('fakepkg._lib')

    class DescriptorAccessError(Exception):
        pass

    class RaisingDescriptor:
        def __get__(self, instance, owner=None):
            raise DescriptorAccessError('descriptor lookup executed')

    monkeypatch.setattr(lib.Sealed, 'danger', RaisingDescriptor(), raising=False)
    stub = seeded(
        pristine_stub,
        _SEALED,
        f'{_SEALED}\n    def danger(self) -> int: ...',
    )
    cfg = make_config(tmp_path, stub_text=stub)
    failures = []
    for consumer, operation in (
        ('structural', lambda: structural(cfg)),
        ('doc-structure', lambda: doc_structure(cfg)),
        ('gen-docs', lambda: render_stub_with_docs(cfg)),
    ):
        try:
            operation()
        except DescriptorAccessError:
            failures.append(consumer)

    assert failures == []


def test_gen_docs_places_docstring_on_last_overload(
    tmp_path, pristine_stub, render_stub_with_docs
):
    # Move the docstring onto the FIRST variant; the renderer must put it back
    # on the last (the canonical carrier) and strip earlier variants.
    mutated = seeded(
        seeded(
            pristine_stub,
            'def overloaded(value: int) -> int: ...',
            'def overloaded(value: int) -> int:\n    """Misplaced docstring."""',
        ),
        '    """Scalar-or-batch fixture for overload checks.',
        '    """Prose the renderer must replace.',
    )
    rendered = render_stub_with_docs(make_config(tmp_path, stub_text=mutated))
    assert 'Misplaced docstring' not in rendered, 'stripped from the first variant'
    assert 'Prose the renderer must replace.' not in rendered
    assert (
        'def overloaded(value: str) -> str:\n'
        '    """Scalar-or-batch fixture for overload checks.'
    ) in rendered


def test_gen_docs_is_idempotent(tmp_path, render_stub_with_docs):
    """Rendering an already-rendered stub must be a fixed point."""
    once = render_stub_with_docs(make_config(tmp_path))
    twice = render_stub_with_docs(make_config(tmp_path, stub_text=once))
    assert once == twice


def test_return_parity_exempt_silences(tmp_path, pristine_stub, pristine_src):
    build = _duality(
        stub_text=_DUALITY_STUB.replace(
            'def hull(self) -> LeafArray[Wide]:', 'def hull(self) -> Self:'
        ),
        exempt={'hull': 'fixture: deliberate divergence'},
    )
    assert (
        gate('duality').run(build(tmp_path, pristine_stub, pristine_src)).errors == []
    )


def test_return_parity_flags_non_self_on_kind_preserving(
    tmp_path, pristine_stub, pristine_src
):
    build = _duality(
        stub_text=seeded(
            _DUALITY_STUB,
            '    def move(self) -> Self:\n        """Kind-preserving twin."""',
            '    def move(self) -> LeafArray[Wide]:\n        """Kind-preserving twin."""',
        )
    )
    errors = gate('duality').run(build(tmp_path, pristine_stub, pristine_src)).errors
    assert len(errors) == 1
    assert 'LeafArray.move' in errors[0]
    assert 'must return `Self`' in errors[0]


def test_duality_none_in_array_element_is_nullability(
    tmp_path, pristine_stub, pristine_src
):
    """``None`` on an array element is missing-row nullability, not a leaf kind."""
    build = _duality(
        stub_text=_DUALITY_STUB.replace(
            '    def hull(self) -> LeafArray[Wide]:\n        """Kind-changing twin."""',
            '    def hull(self) -> LeafArray[Wide | None]:\n        """Kind-changing twin."""',
        )
    )
    assert (
        gate('duality').run(build(tmp_path, pristine_stub, pristine_src)).errors == []
    )


def test_duality_none_ignore_still_rejects_wrong_kind(
    tmp_path, pristine_stub, pristine_src
):
    """Discarding ``None`` must not hide a mismatched geometry leaf."""
    build = _duality(
        stub_text=_DUALITY_STUB.replace(
            '    def hull(self) -> LeafArray[Wide]:\n        """Kind-changing twin."""',
            '    def hull(self) -> LeafArray[Leaf | None]:\n        """Kind-changing twin."""',
        )
    )
    errors = gate('duality').run(build(tmp_path, pristine_stub, pristine_src)).errors
    assert len(errors) == 1
    assert 'LeafArray.hull' in errors[0]
    assert 'LeafArray[Wide]' in errors[0]
    assert 'LeafArray[Leaf | None]' in errors[0]


def _narrowed_hull(narrow: str) -> str:
    """The duality stub with a kind-narrowing array overload before the catch-all."""
    return (
        _DUALITY_STUB
        .replace(
            'from typing import Self, final',
            'from typing import Self, final, overload',
        )
        .replace(
            'class Wide: ...',
            'class Wide: ...\n\n@final\nclass Narrow(Wide): ...',
        )
        .replace(
            '    def hull(self) -> LeafArray[Wide]:\n        """Kind-changing twin."""',
            '    @overload\n'
            f'    def hull(self: LeafArray[Leaf]) -> LeafArray[{narrow}]: ...\n'
            '    @overload\n'
            '    def hull(self) -> LeafArray[Wide]:\n        """Kind-changing twin."""',
        )
    )


def test_duality_admits_an_overload_narrowing_by_element_kind(
    tmp_path, pristine_stub, pristine_src
):
    """An earlier overload may return a subclass of the scalar union."""
    build = _duality(stub_text=_narrowed_hull('Narrow'))
    assert (
        gate('duality').run(build(tmp_path, pristine_stub, pristine_src)).errors == []
    )


def test_duality_rejects_a_narrowing_overload_outside_the_union(
    tmp_path, pristine_stub, pristine_src
):
    """Narrowing is by subclass: an unrelated element still fires."""
    build = _duality(stub_text=_narrowed_hull('Leaf'))
    errors = gate('duality').run(build(tmp_path, pristine_stub, pristine_src)).errors
    assert len(errors) == 1
    assert 'LeafArray[Leaf]' in errors[0]


_KIND_STUB = '''\
from typing import Generic, Literal, Self, TypeVar, final, overload

_T_co = TypeVar('_T_co', covariant=True)
_KindT = TypeVar('_KindT', bound=Base)

class Base:
    def hull(self) -> Base:
        """Kind-changing."""
    @overload
    def snap(self, *, repair: Literal[False] = False) -> Self: ...
    @overload
    def snap(self, *, repair: bool = False) -> Base:
        """Kind-keeping unless repaired."""

@final
class Dot(Base):
    def hull(self) -> Disc: ...
    @overload
    def snap(self, *, repair: Literal[False] = False) -> Dot: ...
    @overload
    def snap(self, *, repair: bool = False) -> Dot | Disc: ...

@final
class Disc(Base): ...

class BaseArray(Generic[_T_co]):
    @overload
    def hull(self: BaseArray[Dot]) -> BaseArray[Disc]: ...
    @overload
    def hull(self: BaseArray[Dot | None]) -> BaseArray[Disc | None]: ...
    @overload
    def hull(self) -> BaseArray[Base]:
        """Kind-changing twin."""
    @overload
    def snap(
        self: BaseArray[_KindT], *, repair: Literal[False] = False
    ) -> BaseArray[_KindT]: ...
    @overload
    def snap(
        self: BaseArray[_KindT | None], *, repair: Literal[False] = False
    ) -> BaseArray[_KindT | None]: ...
    @overload
    def snap(self: BaseArray[Dot], *, repair: bool = False) -> BaseArray[Dot | Disc]: ...
    @overload
    def snap(
        self: BaseArray[Dot | None], *, repair: bool = False
    ) -> BaseArray[Dot | Disc | None]: ...
    @overload
    def snap(self, *, repair: bool = False) -> BaseArray[Base]:
        """Kind-keeping twin."""
'''


def _kind_errors(tmp_path: Path, stub_text: str) -> list[str]:
    cfg = make_config(
        tmp_path,
        stub_text=stub_text,
        duality=DualityConfig(pairs=(('Base', 'BaseArray'),)),
    )
    return list(gate('duality').run(cfg).errors)


def test_duality_accepts_leaf_overrides_and_their_array_kinds(tmp_path):
    assert _kind_errors(tmp_path, _KIND_STUB) == []


@pytest.mark.parametrize(
    ('mutation', 'expect'),
    [
        (
            (
                'def hull(self: BaseArray[Dot]) -> BaseArray[Disc]: ...',
                'def hull(self: BaseArray[Dot]) -> BaseArray[Base]: ...',
            ),
            'BaseArray[Dot] returns `Base` but the scalar kinds return `Disc`',
        ),
        (
            (
                '    @overload\n    def hull(self: BaseArray[Dot | None]) '
                '-> BaseArray[Disc | None]: ...\n',
                '',
            ),
            'Dot.hull narrows its return but BaseArray.hull has no overload for '
            'BaseArray[Dot | None]',
        ),
        (
            (
                '-> BaseArray[Dot | Disc]: ...',
                '-> BaseArray[Dot]: ...',
            ),
            'BaseArray[Dot] returns `Dot` but the scalar kinds return `Disc | Dot`',
        ),
        (
            (
                'def snap(self, *, repair: Literal[False] = False) -> Dot: ...',
                'def snap(self, *, repair: Literal[True] = True) -> Dot: ...',
            ),
            'Dot.snap narrows its return but BaseArray.snap has no overload for '
            'BaseArray[Dot]',
        ),
    ],
    ids=[
        'wrong-kind',
        'missing-nullable-twin',
        'overloaded-leaf-variant',
        'uncovered-variant',
    ],
)
def test_duality_rejects_kind_drift(tmp_path, mutation, expect):
    old, new = mutation
    assert _KIND_STUB.count(old) == 1
    errors = _kind_errors(tmp_path, _KIND_STUB.replace(old, new))
    assert any(expect in e for e in errors), errors


def test_duality_exempt_rot_is_reported(tmp_path, pristine_stub, pristine_src):
    build = _duality(exempt={'absent': 'stale: no such method'})
    errors = gate('duality').run(build(tmp_path, pristine_stub, pristine_src)).errors
    assert any("'absent' is unused" in e for e in errors), errors


def test_gate_test_shape(tmp_path):
    """`gate_test` yields one parametrized test per gate, addressable by name."""
    from pyo3stubs.testing import gate_test

    marks = list(getattr(gate_test(make_config(tmp_path)), 'pytestmark', []))
    assert marks and marks[0].name == 'parametrize'
    assert [param.id for param in marks[0].args[1]] == list(gate_names())


def test_config_path_resolves_from_the_caller_not_the_cwd(tmp_path, monkeypatch):
    """`gate_test('tools/shim.py')` must find the shim from a nested test file.

    The path used to resolve against the working directory, so the same suite
    passed from the repository root and failed from inside `tests/`.
    """
    from pathlib import Path

    from pyo3stubs.testing import _find_upward

    shim = tmp_path / 'tools' / 'shim.py'
    shim.parent.mkdir()
    shim.write_text('')
    deep = tmp_path / 'tests' / 'contracts'
    deep.mkdir(parents=True)
    monkeypatch.chdir(tmp_path.parent)

    assert _find_upward(Path('tools/shim.py'), deep) == shim
    with pytest.raises(FileNotFoundError, match='no such config shim'):
        _find_upward(Path('tools/absent.py'), deep)


@pytest.mark.usefixtures('rust_parser')
def test_a_gate_that_examines_nothing_says_so(tmp_path):
    """Finding no violations and looking at nothing are different outcomes.

    Measured on the real consumers: `text-signature` compares 0 attributes on
    h2corn and lrucache-rs, `leaked-types` sees 0 public pyclasses on h2corn,
    and `rust-nullability` finds 0 Option surfaces on both -- while all three
    printed the same confident success a project with 99 attributes and 32
    surfaces gets. The pytest adapter must report the real zero-subject result
    as a skip too.
    """
    cfg = make_config(tmp_path, src_text='#[pyclass]\nstruct Shipped;\n')

    result = gate('text-signature').run(cfg)
    assert result.status is Status.NOTHING_TO_CHECK
    assert 'no text_signature attributes' in result.line

    from pyo3stubs.testing import gate_test

    test = gate_test(cfg)
    with pytest.raises(pytest.skip.Exception, match='nothing to check'):
        test('text-signature')

    # ...and a gate that did examine something reports how much.
    populated = gate('text-signature').run(make_config(tmp_path))
    assert populated.status is Status.OK
    assert populated.examined == 1
    assert '(1 text_signature attribute)' in populated.line


def test_every_countable_gate_names_its_subject():
    """A count with no noun is not a report."""
    named = {entry.name for entry in GATES if entry.subject}
    assert named == {
        'doc-structure',
        'pyright',
        'structural',
        'text-signature',
        'surface',
        'duality',
        'token-vocabulary',
        'leaked-types',
        'rust-nullability',
        'doc-contract',
    }


def test_duality_fixture_builder_reuses_the_same_inputs(
    tmp_path, pristine_stub, pristine_src
):
    override = seeded(
        _DUALITY_STUB,
        '"""Kind-preserving."""',
        '"""Builder-specific prose."""',
    )
    build = _duality(
        stub_text=override,
        exempt={'pieces': 'fixture: deliberately different expansion'},
    )
    first_root = tmp_path / 'first'
    second_root = tmp_path / 'second'
    first_root.mkdir()
    second_root.mkdir()

    first = build(first_root, pristine_stub, pristine_src)
    second = build(second_root, pristine_stub, pristine_src)

    assert first.stub_path.read_text() == override
    assert second.stub_path.read_text() == override
    assert first.duality == second.duality


def test_structural_catches_async_def_overload_violations(tmp_path):
    cfg = make_config(
        tmp_path,
        stub_text=(
            'async def demo(x: int) -> int: ...\n'
            'async def demo(x: bytes) -> bytes: ...\n'
        ),
    )
    result = gate('structural').run(cfg)
    assert result.status is Status.VIOLATIONS
    assert any('demo' in err for err in result.errors)


def test_text_signature_validates_fixed_params_before_kwargs_and_preserves_literals(
    tmp_path,
):
    bad_dir = tmp_path / 'bad'
    bad_dir.mkdir()
    bad_cfg = make_config(
        bad_dir,
        src_text=(
            '#[pyfunction]\n'
            '#[pyo3(signature = (a, /, **kwargs), text_signature = "(a, *, b=\'$self\')")]\n'
            'fn bad(a: i64, kwargs: Option<&Bound<PyDict>>) {}\n'
        ),
    )
    bad_result = gate('text-signature').run(bad_cfg)
    assert bad_result.examined == 1
    assert bad_result.status is Status.VIOLATIONS

    good_dir = tmp_path / 'good'
    good_dir.mkdir()
    good_cfg = make_config(
        good_dir,
        src_text=(
            '#[pyfunction]\n'
            '#[pyo3(signature = (a, /, **kwargs), text_signature = "(a, /, *, b=\'$self\')")]\n'
            'fn good(a: i64, kwargs: Option<&Bound<PyDict>>) {}\n'
        ),
    )
    good_result = gate('text-signature').run(good_cfg)
    assert good_result.examined == 1
    assert good_result.status is Status.OK

    variadic_dir = tmp_path / 'variadic'
    variadic_dir.mkdir()
    variadic_cfg = make_config(
        variadic_dir,
        src_text=(
            '#[pyfunction]\n'
            '#[pyo3(signature = (*args, **kwargs), text_signature = "(coordinates=None, /, *, x=...)")]\n'
            'fn variadic(args: &Bound<PyTuple>, kwargs: Option<&Bound<PyDict>>) {}\n'
        ),
    )
    variadic_result = gate('text-signature').run(variadic_cfg)
    assert variadic_result.examined == 1
    assert variadic_result.status is Status.OK
