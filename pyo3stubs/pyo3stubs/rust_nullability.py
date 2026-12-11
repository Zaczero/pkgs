"""Rust-source nullability oracle: ``Option<T>`` surfaces must be ``| None``.

Neither runtime introspection nor stubtest can see this class of stub lie:
PyO3 emits no return annotations, so a ``#[getter] fn crs(&self) ->
Option<Crs>`` whose stub says ``crs: CRS`` type-checks everywhere while
returning ``None`` at runtime. The Rust signature is the single source of
truth, and it is cheap to read.

Recognizes an outer ``Option<T>`` (unqualified or ``std/core::option``),
optionally wrapped on return in ``PyResult`` (bare or from ``pyo3``).
Checks named ``#[pyo3(get)]`` / ``#[pyclass(get_all)]`` fields, getters,
ordinary ``#[pymethods]`` methods, and free ``#[pyfunction]`` functions.
For overloads at least one return must admit None: Rust alone cannot reveal
which inputs yield it. Protocol slots, type aliases, custom conversions and
methods introduced only by macro expansion are not inferred.
"""

from __future__ import annotations

import ast
from typing import TYPE_CHECKING

from pyo3stubs.ast_util import decorator_names
from pyo3stubs.context import CheckContext
from pyo3stubs.report import Findings, loc
from pyo3stubs.rust_scan import (
    export_items,
    pyclass_exports,
    rust_class_map,
    unquote,
)

if TYPE_CHECKING:
    from tree_sitter import Node

    from pyo3stubs.config import StubConfig
    from pyo3stubs.rust_scan import Attr, Item


def _path(node: Node | None) -> tuple[str, ...]:
    if node is None:
        return ()
    if node.type in {'type_identifier', 'identifier'}:
        return ((node.text or b'').decode(),)
    if node.type in {'scoped_type_identifier', 'scoped_identifier'}:
        return (
            *_path(node.child_by_field_name('path')),
            *_path(node.child_by_field_name('name')),
        )
    return ('?',)


def _type_argument(node: Node | None, paths: set[tuple[str, ...]]) -> Node | None:
    if (
        node is None
        or node.type != 'generic_type'
        or _path(node.child_by_field_name('type')) not in paths
    ):
        return None
    args = node.child_by_field_name('type_arguments')
    children = (
        [child for child in args.named_children if not child.is_extra] if args else []
    )
    return children[0] if len(children) == 1 else None


_OPTION = {('Option',), ('std', 'option', 'Option'), ('core', 'option', 'Option')}
_PYRESULT = {
    ('PyResult',),
    ('pyo3', 'PyResult'),
    ('pyo3', 'prelude', 'PyResult'),
    ('pyo3', 'err', 'PyResult'),
}


def _returns_option(item: Item) -> bool:
    inner = _type_argument(item.type_node, _PYRESULT)
    return _type_argument(inner or item.type_node, _OPTION) is not None


def _name(item: Item) -> str:
    for attr in item.attrs:
        if attr.name in {'pyo3', 'pyfunction'} and (value := attr.value('name')):
            return unquote(value)
    return item.name.removeprefix('r#')


def _getter_name(attr: Attr, item: Item) -> str:
    if attr.params:
        return unquote(attr.params[0][0])
    return _name(item).removeprefix('get_')


def _optional_attrs(ctx: CheckContext) -> dict[tuple[str, str], str]:
    classes = rust_class_map(ctx)
    found: dict[tuple[str, str], str] = {}
    for source, item in export_items(ctx):
        if (
            item.kind == 'function_item'
            and item.attr('pyfunction')
            and _returns_option(item)
        ):
            found.setdefault(('', _name(item)), source.rel)
        if item.kind != 'impl_item' or (owner := classes.get(item.name)) is None:
            continue
        for child in item.children:
            if child.kind != 'function_item' or not _returns_option(child):
                continue
            if getter := child.attr('getter'):
                # Explicit getter metadata is authoritative even in a macro impl.
                name = _getter_name(getter, child)
            elif item.attr('pymethods') and not any(
                child.attr(a) for a in ('setter', 'new', 'classattr')
            ):
                name = _name(child)
                if name.startswith('__') and name.endswith('__'):
                    continue
            else:
                continue
            found.setdefault((owner, name), source.rel)
    for export in pyclass_exports(ctx):
        attr = export.item.attr('pyclass')
        get_all = attr is not None and attr.has('get_all')
        for field in export.item.children:
            if (
                get_all or any(a.name == 'pyo3' and a.has('get') for a in field.attrs)
            ) and _type_argument(field.type_node, _OPTION) is not None:
                found.setdefault((export.python, _name(field)), export.source.rel)
    return found


def _admits_none(annotation: ast.expr) -> bool:
    """Whether the annotation admits `None` *itself*.

    Three things this deliberately does not do. It does not look for the text
    `None` inside a forward reference -- `"NoneCheck"` is a class name, so the
    reference is parsed and re-examined. It does not treat a container of
    optionals as optional: `list[int | None]` never is `None`. And it matches
    `Optional`/`Union` as resolved names, so `typing.Optional[int]` counts.
    """
    if isinstance(annotation, ast.Constant):
        if annotation.value is None:
            return True
        if isinstance(annotation.value, str):
            try:
                inner = ast.parse(annotation.value, mode='eval').body
            except SyntaxError:
                return False
            return _admits_none(inner)
        return False
    if isinstance(annotation, ast.BinOp) and isinstance(annotation.op, ast.BitOr):
        return _admits_none(annotation.left) or _admits_none(annotation.right)
    if isinstance(annotation, ast.Subscript):
        head = _qualified_name(annotation.value)
        if head in ('Optional', 'typing.Optional'):
            return True
        if head in ('Union', 'typing.Union'):
            elts = (
                annotation.slice.elts
                if isinstance(annotation.slice, ast.Tuple)
                else [annotation.slice]
            )
            return any(_admits_none(elt) for elt in elts)
        # Any other subscript is a container; its parameters are not the
        # annotation's own nullability.
        return False
    return _qualified_name(annotation) in (
        'None',
        'Any',
        'typing.Any',
        'object',
        'builtins.object',
    )


def _qualified_name(node: ast.expr) -> str | None:
    """Dotted name of a `Name`/`Attribute` chain, or None."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        base = _qualified_name(node.value)
        return f'{base}.{node.attr}' if base else None
    return None


def _annotations(
    ctx: CheckContext, scope: ast.ClassDef | ast.Module, name: str
) -> list[ast.expr]:
    functions = ctx.functions(scope).get(name, ())
    if functions:
        return [
            f.returns
            for f in functions
            if f.returns is not None and 'setter' not in decorator_names(f)
        ]
    return [
        s.annotation
        for s in scope.body
        if isinstance(s, ast.AnnAssign)
        and isinstance(s.target, ast.Name)
        and s.target.id == name
    ]


def collect_errors(cfg: StubConfig | CheckContext) -> Findings:
    """Stub annotations that deny ``None`` for Option-typed Rust surfaces."""
    ctx = CheckContext.for_input(cfg)
    cfg = ctx.cfg
    optional = _optional_attrs(ctx)
    if not optional:
        return Findings(examined=0)
    errors: list[str] = []
    for (py_class, attr), rel in sorted(optional.items()):
        node = ctx.stub_classes.get(py_class) if py_class else ctx.stub_ast
        if node is None:
            continue  # leak gate owns missing classes
        annotations = _annotations(ctx, node, attr)
        if not annotations or any(
            _admits_none(annotation) for annotation in annotations
        ):
            continue
        annotation = annotations[0]
        qualname = f'{py_class}.{attr}' if py_class else attr
        errors.append(
            f'{loc(cfg.stub_path, annotation)}: {qualname}: Rust surface '
            f'is Option<..> ({cfg.src_root.name}/{rel}) but the stub type '
            f'`{ast.unparse(annotation)}` does not admit None'
        )
    return Findings(errors, examined=len(optional))
