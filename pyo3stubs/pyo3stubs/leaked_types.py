"""Leak gate: reachable PyO3 types must be registered and stubbed.

Two ways a ``#[pyclass]`` leaks. It is declared but never registered on the
module, so it exists at runtime and cannot be named or imported; or a public
signature mentions it while the stub has no public class of that name, so the
type a caller receives has no reachable spelling.
"""

from __future__ import annotations

import ast
from typing import TYPE_CHECKING

from pyo3stubs.config import DEFAULT_IGNORED_TYPE_NAMES
from pyo3stubs.context import CheckContext
from pyo3stubs.report import Findings, loc, unused_allowlist_errors
from pyo3stubs.rust_scan import exception_names, pyclass_names

if TYPE_CHECKING:
    from pyo3stubs.config import StubConfig


def _all_args(args: ast.arguments) -> list[ast.arg]:
    """Return all five parameter kinds (posonly, regular, kwonly, vararg, kwarg)."""
    optional = [args.vararg, args.kwarg]
    return [
        *args.posonlyargs,
        *args.args,
        *args.kwonlyargs,
        *[arg for arg in optional if arg is not None],
    ]


def _annotation_type_names(node: ast.expr | None) -> set[str]:
    if node is None:
        return set()
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        # Quoted forward reference: parse and recurse.
        try:
            return _annotation_type_names(ast.parse(node.value, mode='eval').body)
        except SyntaxError:
            return set()
    if isinstance(node, ast.Name):
        return {node.id}
    if isinstance(node, ast.Attribute):
        if isinstance(node.value, ast.Name):
            return {node.attr}
        return _annotation_type_names(node.value)
    if isinstance(node, ast.Subscript):
        names = _annotation_type_names(node.value)
        if isinstance(node.slice, ast.Tuple):
            for elt in node.slice.elts:
                names |= _annotation_type_names(elt)
        else:
            names |= _annotation_type_names(node.slice)
        return names
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
        return _annotation_type_names(node.left) | _annotation_type_names(node.right)
    if isinstance(node, ast.Tuple):
        names = set[str]()
        for elt in node.elts:
            names |= _annotation_type_names(elt)
        return names
    return set()


def _signature_type_names(node: ast.FunctionDef) -> set[str]:
    names = _annotation_type_names(node.returns)
    for arg in _all_args(node.args):
        names |= _annotation_type_names(arg.annotation)
    return names


def _stub_all(stub_ast: ast.Module) -> set[str] | None:
    for node in stub_ast.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == '__all__'
            and isinstance(node.value, ast.List | ast.Tuple)
        ):
            return {
                elt.value
                for elt in node.value.elts
                if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
            }
    return None


def collect_errors(cfg: StubConfig) -> Findings:
    """Flag registration leaks, stub reachability leaks, and allowlist rot."""
    ctx = CheckContext(cfg)
    declared = pyclass_names(cfg)
    exceptions = exception_names(cfg)
    runtime = ctx.runtime_module
    registered = {
        name for name in dir(runtime) if isinstance(getattr(runtime, name, None), type)
    }
    public_stub_classes = {
        name for name in ctx.stub_classes if not name.startswith('_')
    }
    stub_all = _stub_all(ctx.stub_ast)
    ignored = DEFAULT_IGNORED_TYPE_NAMES | cfg.extra_ignored_type_names
    used_allowlist: set[str] = set()
    errors: list[str] = []

    for name, rel in sorted(declared.items()):
        if name.startswith('_') or name in registered:
            continue
        if name in cfg.leak_allowlist:
            used_allowlist.add(name)
            continue
        errors.append(
            f'{cfg.src_root.name}/{rel}: pyclass {name!r} is not registered on '
            f'{cfg.module}'
        )

    for name, rel in sorted(exceptions.items()):
        if name.startswith('_'):
            continue
        if name in cfg.leak_allowlist:
            used_allowlist.add(name)
            continue
        runtime_obj = getattr(runtime, name, None)
        if not (
            isinstance(runtime_obj, type) and issubclass(runtime_obj, BaseException)
        ):
            errors.append(
                f'{cfg.src_root.name}/{rel}: create_exception! {name!r} is not '
                f'registered as a BaseException subclass on {cfg.module}'
            )
        if name not in public_stub_classes:
            errors.append(
                f'{cfg.src_root.name}/{rel}: create_exception! {name!r} is missing '
                f'a public class stub in {cfg.stub_path.name}'
            )
        elif stub_all is not None and name not in stub_all:
            errors.append(
                f'{cfg.src_root.name}/{rel}: create_exception! {name!r} is missing '
                f'from {cfg.stub_path.name} __all__'
            )

    def check(symbol: str, node: ast.stmt, refs: set[str]) -> None:
        for ref in sorted(refs):
            if ref.startswith('_') or ref in ignored or ref not in declared:
                continue
            if ref in cfg.leak_allowlist:
                used_allowlist.add(ref)
                continue
            if ref in public_stub_classes:
                continue
            errors.append(
                f'{loc(cfg.stub_path, node)}: {symbol}: annotation references '
                f'leaked pyclass {ref!r} — add a public stub class or register '
                f'the type'
            )

    for node in ctx.stub_ast.body:
        if isinstance(node, ast.ClassDef):
            if node.name.startswith('_'):
                continue
            for base in node.bases:
                check(f'class {node.name}', node, _annotation_type_names(base))
            for child in node.body:
                if isinstance(child, ast.FunctionDef) and not child.name.startswith(
                    '_'
                ):
                    check(
                        f'{node.name}.{child.name}',
                        child,
                        _signature_type_names(child),
                    )
                elif isinstance(child, ast.AnnAssign) and isinstance(
                    child.target, ast.Name
                ):
                    check(
                        f'{node.name}.{child.target.id}',
                        child,
                        _annotation_type_names(child.annotation),
                    )
        elif isinstance(node, ast.FunctionDef) and not node.name.startswith('_'):
            check(node.name, node, _signature_type_names(node))
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            check(node.target.id, node, _annotation_type_names(node.annotation))

    errors += unused_allowlist_errors('leak', cfg.leak_allowlist, used_allowlist)
    public_count = sum(1 for name in declared if not name.startswith('_')) + sum(
        1 for name in exceptions if not name.startswith('_')
    )
    return Findings(errors, examined=public_count)
