"""Read-only source inputs and indexes, shared for one gate invocation."""

from __future__ import annotations

import ast
import importlib
from dataclasses import dataclass, field
from functools import wraps
from threading import RLock
from types import MappingProxyType
from typing import TYPE_CHECKING, TypeVar, cast

from pyo3stubs.ast_util import CallableDef

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from pathlib import Path
    from types import ModuleType

    from pyo3stubs.config import StubConfig

_T = TypeVar('_T')
_K = TypeVar('_K')


def shared(
    load: Callable[[CheckContext], _T],
) -> Callable[[StubConfig | CheckContext], _T]:
    """Compute an artifact once per snapshot, or independently for a standalone config."""

    @wraps(load)
    def read(cfg: StubConfig | CheckContext) -> _T:
        ctx = CheckContext.for_input(cfg)
        return ctx.cached(load, ctx)

    return read


@dataclass(frozen=True, eq=False)
class CheckContext:
    """Lazy snapshot. Gates only read its artifacts; edits require a fresh invocation."""

    cfg: StubConfig
    _runtime_module: ModuleType | None = field(default=None, repr=False)
    _cache: dict[tuple[object, object], object] = field(
        default_factory=dict[tuple[object, object], object], init=False, repr=False
    )
    _lock: RLock = field(default_factory=RLock, init=False, repr=False)

    @staticmethod
    def for_input(cfg: StubConfig | CheckContext) -> CheckContext:
        return cfg if isinstance(cfg, CheckContext) else CheckContext(cfg)

    def cached(self, loader: Callable[[_K], _T], key: _K) -> _T:
        """Read the same (loader, key) once, including concurrent first use."""
        # A snapshot must not keep itself alive after its invocation.
        slot = (loader, None if key is self else key)
        with self._lock:
            if slot not in self._cache:
                self._cache[slot] = loader(key)
            return cast('_T', self._cache[slot])

    @property
    def runtime_module(self) -> ModuleType:
        return self._runtime_module or self.cached(
            importlib.import_module, self.cfg.module
        )

    @property
    def stub_text(self) -> str:
        return self.cached(_source, self.cfg.stub_path)

    def python_ast(self, path: Path) -> ast.Module:
        return (
            self.stub_ast
            if path == self.cfg.stub_path
            else self.cached(_file_ast, path)
        )

    @property
    @shared
    def stub_ast(self) -> ast.Module:
        return ast.parse(self.stub_text, filename=str(self.cfg.stub_path))

    def functions(
        self, scope: ast.Module | ast.ClassDef | None
    ) -> Mapping[str, tuple[CallableDef, ...]]:
        return self.cached(_functions, scope)

    @property
    def stub_classes(self) -> Mapping[str, ast.ClassDef]:
        return self.classes(self.stub_ast)

    def classes(self, module: ast.Module) -> Mapping[str, ast.ClassDef]:
        return self.cached(_classes, module)


def _functions(
    scope: ast.Module | ast.ClassDef | None,
) -> Mapping[str, tuple[CallableDef, ...]]:
    groups: dict[str, list[CallableDef]] = {}
    for node in scope.body if scope is not None else ():
        if isinstance(node, CallableDef):
            groups.setdefault(node.name, []).append(node)
    return MappingProxyType({name: tuple(defs) for name, defs in groups.items()})


def _classes(module: ast.Module) -> Mapping[str, ast.ClassDef]:
    return MappingProxyType({
        node.name: node for node in module.body if isinstance(node, ast.ClassDef)
    })


def _source(path: Path) -> str:
    return path.read_text(encoding='utf-8')


def _file_ast(path: Path) -> ast.Module:
    return ast.parse(_source(path), filename=str(path))
