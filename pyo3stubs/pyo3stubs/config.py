"""Configuration for PyO3 stub/runtime parity gates.

Always-on gates need only ``module`` / ``stub_path`` / ``src_root``. Every
other gate is activated by one optional nested config and is a reported no-op
until it is set — see :mod:`pyo3stubs.gates`, which names the activating field
for each gate.
"""

from __future__ import annotations

import ast
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, cast

#: Supported keys inside ``[tool.pyo3stubs]`` in ``pyproject.toml``.
VALID_PYPROJECT_KEYS: frozenset[str] = frozenset({
    'constructor-doc-macros',
    'disabled-gates',
    'doc-structure-allowlist',
    'docstring-style',
    'extra-ignored-type-names',
    'leak-allowlist',
    'module',
    'mypy-args',
    'mypy-config',
    'public-doc-module',
    'src-root',
    'stub-path',
    'stubtest-allowlist',
    'text-signature-default-aliases',
    'typecheck-targets',
    'uninspectable-allowlist',
})


#: Name -> why it is exempt. Every allowlist and every registered divergence
#: carries a reason, so a stale entry can be read and dropped rather than
#: guessed at.
Reasons = dict[str, str]

#: Annotation names that are never PyO3 classes. Projects extend this through
#: ``StubConfig.extra_ignored_type_names``.
DEFAULT_IGNORED_TYPE_NAMES: frozenset[str] = frozenset({
    'Any',
    'BaseException',
    'BufferError',
    'Buffer',
    'Callable',
    'ClassVar',
    'Exception',
    'Final',
    'Generic',
    'IndexError',
    'Iterable',
    'Iterator',
    'Literal',
    'Mapping',
    'MutableMapping',
    'NDArray',
    'Protocol',
    'RuntimeError',
    'Self',
    'Sequence',
    'StopIteration',
    'TypeError',
    'TypedDict',
    'TypeVar',
    'Union',
    'ValueError',
    'bool',
    'bytes',
    'dict',
    'float',
    'frozenset',
    'int',
    'list',
    'np',
    'npt',
    'numpy',
    'object',
    'override',
    'set',
    'str',
    'tuple',
    'type',
})


@dataclass(frozen=True, slots=True, kw_only=True)
class MacroExport:
    """A project macro that declares a ``#[pyclass]`` the attribute scan cannot see.

    Arguments are indexed by position in the parsed token tree (for example,
    ``rust=0, python=1`` for ``my_macro!(PyPoint, "Point", "docstring")``).

    Parameters
    ----------
    macro:
        Macro name without the ``!``; a scoped invocation
        (``crate::x::geometry_leaf!``) matches on the bare name.
    python:
        Zero-based argument position holding the Python export name.
    rust:
        Position holding the Rust identifier; defaults to the Python one for a
        macro that takes a single name.
    """

    macro: str
    python: int
    rust: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class SurfaceConfig:
    """Cross-surface option-block parity (``surface`` gate).

    Parameters
    ----------
    targets:
        ``(label, owner)`` pairs — a class or module whose public callables
        spell the same operations.
    known_divergences:
        Operations whose option blocks deliberately differ (reason per name).
    """

    targets: tuple[tuple[str, object], ...]
    known_divergences: Reasons = field(default_factory=dict[str, str])

    def __bool__(self) -> bool:
        """Whether this config gives its gate anything to check.

        An empty one deactivates the gate rather than passing it: `surface=
        SurfaceConfig(targets=())` compares nothing, and reporting that as
        parity held is the same lie as an unconfigured gate printing success.
        """
        return bool(self.targets)


@dataclass(frozen=True, slots=True, kw_only=True)
class DualityConfig:
    """Scalar↔array return duality (``duality`` gate).

    Parameters
    ----------
    pairs:
        ``(scalar_class, array_class)`` stub-class pairs whose same-name
        methods form a scalar↔array duality.
    exempt:
        Method names exempt from the duality return rule (reason per name).
    self_atoms:
        Scalar return atoms treated as kind-preserving besides ``Self``
        (e.g. an element TypeVar free functions thread through).
    """

    pairs: tuple[tuple[str, str], ...]
    exempt: Reasons = field(default_factory=dict[str, str])
    self_atoms: frozenset[str] = frozenset()

    def __bool__(self) -> bool:
        """A pairless config activates nothing — see `SurfaceConfig.__bool__`."""
        return bool(self.pairs)


@dataclass(frozen=True, slots=True, kw_only=True)
class TokenConfig:
    """``Literal`` token aliases vs runtime ``token_enum!`` (``token-vocabulary``).

    Parameters
    ----------
    types_module:
        Module carrying ``Literal`` token aliases (e.g. ``"gometry._types"``).
    vocabulary_export:
        Callable on the runtime module returning token vocabulary tuples.
    enum_macro:
        Rust macro declaring token enums, written without the ``!``.
    extra_vocabulary:
        Additional runtime vocabulary names owned outside the configured macro.
    """

    types_module: str
    vocabulary_export: str
    enum_macro: str = 'token_enum'
    extra_vocabulary: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True, kw_only=True)
class TextSignatureDefault:
    """One nonliteral Rust default's explicit public text-signature value.

    Use this only where an exposed effective default or sentinel deliberately
    differs from the Rust expression; the expression itself is never evaluated.
    Uses of a declared expression must provide a ``text_signature`` exposing
    this value, unless the intended presentation is already ``...``.

    Parameters
    ----------
    value:
        Effective Python value shown by the binding's ``text_signature``.
    reason:
        Why that public value differs from the nonliteral Rust expression.
    """

    value: object
    reason: str

    def __post_init__(self) -> None:
        if not self.reason.strip():
            raise ValueError('TextSignatureDefault.reason must not be empty')


@dataclass(frozen=True, slots=True, kw_only=True)
class StubConfig:
    """Everything a PyO3 project must supply to run the gates.

    Parameters
    ----------
    module:
        Import path of the compiled extension (e.g. ``"gometry._lib"``).
    stub_path:
        Path to the hand-authored ``.pyi`` stub.
    src_root:
        Rust ``src/`` directory scanned for ``#[pyclass]`` and macro exports.
    leak_allowlist:
        Public ``pyclass`` names exempt from registration (reason per name).
    stubtest_allowlist:
        Optional ``mypy.stubtest`` allowlist file; unused entries fail the run.
    mypy_config:
        Optional mypy config file applied to validity and stubtest.
    mypy_args:
        Extra mypy flags for the stub validity gate.
    typecheck_targets:
        Explicit paths checked by validity and pyright. Defaults to the stub.
    uninspectable_allowlist:
        Public runtime callables or constructible class bindings where
        ``inspect.signature`` legitimately fails (reason per name).
    doc_structure_allowlist:
        Public callables exempt from the ``doc-structure`` prose rules
        (reason per qualified name). Unused entries fail the run.
    public_doc_module:
        Optional facade module whose explicit ``__all__`` owns the documentation
        inventory instead of the native module and cross-surface targets. Native
        bindings use runtime/Rust prose, stub-only overrides use their carrier,
        and package-owned Python declarations supply facade signatures and prose.
    docstring_style:
        Required NumPy or Google section style, or ``None`` to accept either.
        Checked on runtime documentation and Python source and stub docstrings
        beneath ``stub_path.parent``, including short docstrings with sections.
    extra_ignored_type_names:
        Annotation names skipped by the leaked-types scan, *in addition to*
        :data:`~pyo3stubs.config.DEFAULT_IGNORED_TYPE_NAMES`.
    macro_exports:
        Project macros that declare ``#[pyclass]`` types, by argument position.
    constructor_doc_macros:
        Macros that carry a constructor's Rust doc comment on the class ``impl``
        passed to the invocation rather than on a visible ``#[new]`` item.
    text_signature_default_aliases:
        Exact nonliteral Rust default expressions and their deliberate public
        text-signature values, with a reason for each presentation. Unused
        entries fail the text-signature gate.
    disabled_gates:
        Gate names to skip entirely. Reported as disabled, never as passing.
    surface:
        Optional cross-surface parity config (activates ``surface``).
    duality:
        Optional scalar↔array duality config (activates ``duality``).
    tokens:
        Optional token-vocabulary config (activates ``token-vocabulary``).
    """

    module: str
    stub_path: Path
    src_root: Path
    leak_allowlist: Reasons = field(default_factory=dict[str, str])
    stubtest_allowlist: Path | None = None
    mypy_config: Path | None = None
    mypy_args: tuple[str, ...] = ()
    typecheck_targets: tuple[Path, ...] = ()
    uninspectable_allowlist: Reasons = field(default_factory=dict[str, str])
    doc_structure_allowlist: Reasons = field(default_factory=dict[str, str])
    public_doc_module: str | None = None
    docstring_style: Literal['numpy', 'google'] | None = None
    extra_ignored_type_names: frozenset[str] = frozenset()
    macro_exports: tuple[MacroExport, ...] = ()
    constructor_doc_macros: frozenset[str] = frozenset()
    text_signature_default_aliases: dict[str, TextSignatureDefault] = field(
        default_factory=dict[str, TextSignatureDefault]
    )
    disabled_gates: frozenset[str] = frozenset()
    surface: SurfaceConfig | None = None
    duality: DualityConfig | None = None
    tokens: TokenConfig | None = None

    def __post_init__(self) -> None:
        """Reject a config that would make gates pass by finding nothing.

        A `src_root` that does not exist is the dangerous one: `Path.rglob`
        yields nothing for a missing directory, so every Rust-scanning gate
        returns no violations and the run goes green having read no files. A
        typo in a config should not be indistinguishable from a clean tree.
        """
        from pyo3stubs.gates import gate_names

        problems = [
            f'{name}={value}: {expected}'
            for name, value, ok, expected in (
                ('stub_path', self.stub_path, self.stub_path.is_file(), 'not a file'),
                ('src_root', self.src_root, self.src_root.is_dir(), 'not a directory'),
            )
            if not ok
        ]
        unknown = sorted(self.disabled_gates - set(gate_names()))
        if unknown:
            problems.append(f'disabled_gates: no such gate(s): {", ".join(unknown)}')
        if problems:
            raise ValueError('StubConfig: ' + '; '.join(problems))

    @classmethod
    def from_pyproject(cls, path: Path) -> StubConfig:
        """Build a :class:`StubConfig` from a package's ``pyproject.toml``.

        Derives ``module``, ``stub_path``, and ``src_root`` from
        ``[tool.maturin]`` and ``docstring_style`` from
        ``[tool.ruff.lint.pydocstyle]``, applying any static overrides declared
        under ``[tool.pyo3stubs]``.
        """
        pyproject_path = path / 'pyproject.toml' if path.is_dir() else path
        if not pyproject_path.is_file():
            raise ValueError(f'{pyproject_path}: pyproject.toml not found')
        root = pyproject_path.parent.resolve()
        data = tomllib.loads(pyproject_path.read_text(encoding='utf-8'))
        tool = data.get('tool', {})
        raw_table = tool.get('pyo3stubs', {})
        if not isinstance(raw_table, dict):
            raise TypeError(f'{pyproject_path}: [tool.pyo3stubs] must be a table')
        raw = cast('dict[str, object]', raw_table)
        unknown = sorted(key for key in raw if key not in VALID_PYPROJECT_KEYS)
        if unknown:
            raise ValueError(
                f'{pyproject_path}: unknown [tool.pyo3stubs] keys: {", ".join(unknown)}'
            )

        maturin_table = tool.get('maturin', {})
        maturin = (
            cast('dict[str, object]', maturin_table)
            if isinstance(maturin_table, dict)
            else {}
        )
        module: object = raw.get('module') or maturin.get('module-name')
        if not isinstance(module, str) or not module.strip():
            raise ValueError(
                f'{pyproject_path}: expected [tool.pyo3stubs].module or '
                '[tool.maturin].module-name'
            )

        if 'stub-path' in raw:
            stub_path = root / _require_str(
                pyproject_path, 'stub-path', raw['stub-path']
            )
        else:
            python_source = maturin.get('python-source', '.')
            if not isinstance(python_source, str) or not python_source.strip():
                raise ValueError(
                    f'{pyproject_path}: invalid [tool.maturin].python-source'
                )
            stub_path = (
                root / python_source / Path(*module.split('.')).with_suffix('.pyi')
            )

        src_root = (
            root / _require_str(pyproject_path, 'src-root', raw['src-root'])
            if 'src-root' in raw
            else root / 'src'
        )

        docstring_style: Literal['numpy', 'google'] | None
        if 'docstring-style' in raw:
            style = _require_str(
                pyproject_path, 'docstring-style', raw['docstring-style']
            )
            if style == 'numpy':
                docstring_style = 'numpy'
            elif style == 'google':
                docstring_style = 'google'
            else:
                raise ValueError(
                    f'{pyproject_path}: docstring-style must be "numpy" or "google"'
                )
        else:
            convention = (
                tool
                .get('ruff', {})
                .get('lint', {})
                .get('pydocstyle', {})
                .get('convention')
            )
            if convention == 'numpy':
                docstring_style = 'numpy'
            elif convention == 'google':
                docstring_style = 'google'
            else:
                docstring_style = None

        aliases: dict[str, TextSignatureDefault] = {}
        if 'text-signature-default-aliases' in raw:
            raw_aliases_obj = raw['text-signature-default-aliases']
            if not isinstance(raw_aliases_obj, dict):
                raise TypeError(
                    f'{pyproject_path}: text-signature-default-aliases must be a table'
                )
            raw_aliases = cast('dict[object, object]', raw_aliases_obj)
            for expr, entry in raw_aliases.items():
                entry_dict = (
                    cast('dict[object, object]', entry)
                    if isinstance(entry, dict)
                    else None
                )
                entry_keys: set[object] = (
                    set(entry_dict) if entry_dict is not None else set()
                )
                if (
                    not isinstance(expr, str)
                    or entry_dict is None
                    or entry_keys not in ({'value', 'reason'}, {'literal', 'reason'})
                    or not isinstance(entry_dict['reason'], str)
                ):
                    raise ValueError(
                        f'{pyproject_path}: text-signature-default-aliases.{expr!r} '
                        'must define string "reason" and exactly one of "value" or "literal"'
                    )
                if 'literal' in entry_dict:
                    raw_literal = entry_dict['literal']
                    if not isinstance(raw_literal, str) or not raw_literal.strip():
                        raise ValueError(
                            f'{pyproject_path}: text-signature-default-aliases.{expr!r}.literal '
                            'must be a non-empty Python literal string'
                        )
                    try:
                        alias_value: object = ast.literal_eval(raw_literal)
                    except (SyntaxError, ValueError) as exc:
                        raise ValueError(
                            f'{pyproject_path}: invalid literal {raw_literal!r} for '
                            f'text-signature-default-aliases.{expr!r}'
                        ) from exc
                else:
                    alias_value = entry_dict['value']
                aliases[expr] = TextSignatureDefault(
                    value=alias_value, reason=entry_dict['reason']
                )

        return cls(
            module=module,
            public_doc_module=_require_str(
                pyproject_path, 'public-doc-module', raw['public-doc-module']
            )
            if 'public-doc-module' in raw
            else None,
            stub_path=stub_path,
            src_root=src_root,
            leak_allowlist=_require_reasons(pyproject_path, 'leak-allowlist', raw),
            stubtest_allowlist=(
                root
                / _require_str(
                    pyproject_path, 'stubtest-allowlist', raw['stubtest-allowlist']
                )
                if 'stubtest-allowlist' in raw
                else None
            ),
            mypy_config=(
                root / _require_str(pyproject_path, 'mypy-config', raw['mypy-config'])
                if 'mypy-config' in raw
                else None
            ),
            mypy_args=tuple(_require_str_list(pyproject_path, 'mypy-args', raw)),
            typecheck_targets=tuple(
                root / item
                for item in _require_str_list(pyproject_path, 'typecheck-targets', raw)
            ),
            uninspectable_allowlist=_require_reasons(
                pyproject_path, 'uninspectable-allowlist', raw
            ),
            doc_structure_allowlist=_require_reasons(
                pyproject_path, 'doc-structure-allowlist', raw
            ),
            docstring_style=docstring_style,
            extra_ignored_type_names=frozenset(
                _require_str_list(pyproject_path, 'extra-ignored-type-names', raw)
            ),
            constructor_doc_macros=frozenset(
                _require_str_list(pyproject_path, 'constructor-doc-macros', raw)
            ),
            text_signature_default_aliases=aliases,
            disabled_gates=frozenset(
                _require_str_list(pyproject_path, 'disabled-gates', raw)
            ),
        )


def _require_str(source: Path, key: str, value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{source}: [tool.pyo3stubs].{key} must be a non-empty string')
    return value


def _require_str_list(source: Path, key: str, raw: dict[str, object]) -> list[str]:
    value = raw.get(key, [])
    if not isinstance(value, list):
        raise TypeError(f'{source}: [tool.pyo3stubs].{key} must be a list of strings')
    items: list[str] = []
    for item in cast('list[object]', value):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(
                f'{source}: [tool.pyo3stubs].{key} must be a list of strings'
            )
        items.append(item)
    return items


def _require_reasons(source: Path, key: str, raw: dict[str, object]) -> Reasons:
    value = raw.get(key, {})
    if not isinstance(value, dict):
        raise TypeError(
            f'{source}: [tool.pyo3stubs].{key} must map names to non-empty reason strings'
        )
    reasons: Reasons = {}
    for k, v in cast('dict[object, object]', value).items():
        if not isinstance(k, str) or not isinstance(v, str) or not v.strip():
            raise ValueError(
                f'{source}: [tool.pyo3stubs].{key} must map names to non-empty reason strings'
            )
        reasons[k] = v
    return reasons
