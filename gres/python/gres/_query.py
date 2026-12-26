"""Immutable SQL fragments with local bindings. Ordinary strings in a binding remain data."""

from __future__ import annotations

import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from keyword import iskeyword
from types import MappingProxyType
from typing import TYPE_CHECKING, LiteralString, Self, TypeAlias, cast, overload

from gres import errors
from gres._composite import Records
from gres._identifier import Identifier
from gres._sync_bridge import as_backend, run_sync

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from gres._adapters import BindingsByType, Transform
    from gres._lib import BatchSlots, Deferred, LiteralChecks, Origins, SessionHandle
    from gres._telemetry import Observation

if sys.version_info >= (3, 14):
    from string.templatelib import Template

    SQLSource: TypeAlias = LiteralString | Template
    _template_type = Template
else:
    SQLSource: TypeAlias = LiteralString
    _template_type = None

QueryParams: TypeAlias = Mapping[str, object] | Sequence[object]
"""A mapping for named placeholders or a sequence for numbered ones. Use `(value,)` for one value."""


def named_items(params: Mapping[str, object]) -> Iterable[tuple[str, object]]:
    # dict(subclass) and inherited dict.items() can both bypass __getitem__.
    if type(params) is dict:
        return cast('dict[str, object]', params).items()
    return ((name, params[name]) for name in params)


def _snapshot(params: QueryParams) -> Mapping[str, object] | tuple[object, ...]:
    """Freeze bindings without changing which value each placeholder selects."""
    if type(params) is tuple or type(params) is list:
        return tuple(cast('Sequence[object]', params))
    if type(params) is dict:
        return MappingProxyType(cast('dict[str, object]', params).copy())
    if isinstance(params, Mapping):
        return MappingProxyType(dict(named_items(params)))
    if isinstance(params, Sequence):  # pyright: ignore[reportUnnecessaryIsInstance] - also accept untyped callers.
        # Match direct queries and COPY even when __iter__ reorders the items.
        return tuple(params[i] for i in range(len(params)))
    raise TypeError(
        'query parameters must be a mapping or a sequence of values; '
        'write (value,) for a single parameter'
    )


# False marks text, True a synthetic fragment or empty template. A nonempty
# template carries only the names safe to retain in native state and pickles.
_Capture: TypeAlias = bool | tuple[str, ...]


def _expression_label(text: str) -> str:
    # Interpolations can contain arbitrary source, including literal values.
    if (
        type(text) is str
        and len(text) <= 80
        and text.isascii()
        and all(part.isidentifier() and not iskeyword(part) for part in text.split('.'))
    ):
        return text
    return ''


@dataclass(frozen=True, slots=True, eq=False, repr=False)
class LiteralAtom:
    """Value for the native SQL literal encoder; never run it during query construction."""

    value: object
    destination: Query | None


@dataclass(frozen=True, slots=True, eq=False, repr=False, init=False, match_args=False)
class Query:
    """SQL with its own named or positional parameters.

    A template (Python 3.14+) captures its values; omit `params` or pass `None`.
    """

    _type_only = False
    _text: str
    _params: Mapping[str, object] | tuple[object, ...]
    _captured: _Capture
    _runtime_sql: bool

    if sys.version_info >= (3, 14):

        @overload
        def __init__(
            self, sql: LiteralString, params: QueryParams | None = None
        ) -> None: ...
        @overload
        def __init__(self, sql: Template, params: None = None) -> None: ...
        @overload
        def __init__(self, sql: SQLSource, params: None = None) -> None: ...

    def __init__(self, sql: SQLSource, params: QueryParams | None = None) -> None:
        object.__setattr__(self, '_runtime_sql', False)
        if sys.version_info >= (3, 14) and isinstance(sql, Template):
            if params is not None:
                raise TypeError(
                    'a template query binds its interpolated values; pass no separate params'
                )
            if any('\0' in part for part in sql.strings):
                raise ValueError('SQL contains NUL')
            interpolations = sql.interpolations
            if any(i.conversion is not None or i.format_spec for i in interpolations):
                raise ValueError(
                    'SQL templates do not accept conversions or format specifications'
                )
            object.__setattr__(self, '_text', '\0'.join(sql.strings))
            object.__setattr__(self, '_params', sql.values)
            labels = tuple(_expression_label(i.expression) for i in interpolations)
            object.__setattr__(self, '_captured', labels or True)

            return
        if not isinstance(sql, str):  # pyright: ignore[reportUnnecessaryIsInstance] - public runtime input.
            raise TypeError('expected SQL text or a native template')
        object.__setattr__(self, '_captured', False)
        object.__setattr__(self, '_text', str.__str__(sql))
        object.__setattr__(self, '_params', () if params is None else _snapshot(params))

    def bind(self, params: QueryParams) -> Query:
        """Override local names or replace the positional sequence; leave this query unchanged.

        Templates and composed fragments such as `insert(...)` capture their
        values and reject rebinding with `TypeError`.
        """
        if self._captured:
            raise TypeError(
                'a template or composed query already has its values; pass no separate params'
            )
        if params is None:  # pyright: ignore[reportUnnecessaryComparison] - bind() requires an explicit parameter set.
            raise TypeError('bind() requires a mapping or a sequence of values')
        if isinstance(params, Mapping):
            if isinstance(self._params, Mapping):
                merged = dict(self._params)
                merged.update(named_items(params))
                params = merged
            elif self._params:
                raise TypeError('cannot merge named bindings with positional bindings')
        return self._with_source(self._text, params, self._runtime_sql)

    @staticmethod
    def _with_source(text: str, params: QueryParams | None, runtime: bool) -> Query:
        query = Query(cast('LiteralString', text), params)
        # The public dataclass is frozen; initialize provenance before publication.
        object.__setattr__(query, '_runtime_sql', runtime)  # ruff: ignore[unnecessary-dunder-call]
        return query

    def __bool__(self) -> bool:
        raise TypeError('SQL fragments have no Python truth value')

    def __copy__(self) -> Self:
        return self

    def __repr__(self) -> str:
        source = '<composed>' if self._captured else repr(self._text)
        return f'Query({source}, bindings={len(self._params)})'

    def __getstate__(self) -> tuple[str, QueryParams, _Capture, bool]:
        # Keep native template identity during ordinary execution. At serialization the
        # target interpreter may predate templates, so normalize only structural values.
        memo: dict[int, Query] = {}

        def portable(value: object) -> object:
            if sys.version_info >= (3, 14) and isinstance(value, Template):
                key = id(value)
                if key not in memo:
                    child = Query(value)
                    memo[key] = child
                    child.__setstate__((
                        child._text,
                        tuple(portable(v) for v in value.values),
                        child._captured,
                        False,
                    ))
                return memo[key]
            return value

        params = (
            {k: portable(v) for k, v in self._params.items()}
            if isinstance(self._params, Mapping)
            else tuple(portable(v) for v in self._params)
        )
        return self._text, params, self._captured, self._runtime_sql

    def __setstate__(self, state: tuple[str, QueryParams, _Capture, bool]) -> None:
        text, params, captured, runtime = state
        if isinstance(captured, tuple):
            captured = tuple(_expression_label(label) for label in captured)
        object.__setattr__(self, '_runtime_sql', runtime)
        object.__setattr__(self, '_captured', captured)
        object.__setattr__(self, '_text', text)
        object.__setattr__(self, '_params', _snapshot(params))


def captured_fragment(text: str, args: tuple[object, ...]) -> Query:
    fragment = object.__new__(Query)
    fragment.__setstate__((text, args, True, False))
    return fragment


def raw_sql(text: str, params: QueryParams | None = None) -> Query:
    """Compose trusted runtime SQL. Bind values separately, exactly as for literal query text."""
    return Query._with_source(text, params, True)


def source_shape(sql: SQLSource | Query, limit: int) -> tuple[str, bool]:
    """Read only source text; telemetry never visits parameters or composed values."""
    if isinstance(sql, Query):
        return sql._text, sql._runtime_sql
    if sys.version_info >= (3, 14) and isinstance(sql, Template):
        # Do not join the whole template, including potentially large static parts.
        parts: list[str] = []
        remaining = limit
        for part in sql.strings:
            parts.append(part[:remaining])
            remaining -= len(part) + 1
            if remaining <= 0:
                break
        return '\0'.join(parts), False
    return str.__str__(sql), False  # ruff: ignore[unnecessary-dunder-call] - do not invoke a str subclass hook.


def bind_query(
    backend: SessionHandle,
    sql: SQLSource | Query,
    params: QueryParams | None,
    adapters: BindingsByType,
    observation: Observation | None = None,
) -> tuple[str | Deferred, list[object], Origins | None]:
    """Bind SQL text synchronously; returns a `Deferred` only when typed literals need catalog lookup."""
    # Plain SQL does not need to be unpacked as a fragment or native template.
    source, bindings, captured = (
        (sql, params, False) if type(sql) is str else _parts(sql, params)
    )
    text, values, origins = backend.bind_text(
        source,
        bindings,
        Query,
        Identifier,
        LiteralAtom,
        _template_type,
        captured,
        bool(adapters.by_name),
    )
    if observation is not None and values:
        observation.parameterized()
    return text, values, origins


async def compile_query(
    backend: SessionHandle,
    sql: SQLSource | Query,
    params: QueryParams | None,
    adapters: BindingsByType,
    observation: Observation | None = None,
) -> tuple[str, list[object], LiteralChecks | None, Origins | None]:
    text, values, origins = bind_query(backend, sql, params, adapters, observation)
    if isinstance(text, str):
        return text, values, None, origins
    rendered, checks = await _render(backend, text, adapters)
    return rendered, values, checks, origins


def compile_query_sync(
    backend: SessionHandle,
    sql: SQLSource | Query,
    params: QueryParams | None,
    adapters: BindingsByType,
    observation: Observation | None = None,
    *,
    expires: float | None = None,
) -> tuple[str, list[object], LiteralChecks | None, Origins | None]:
    text, values, origins = bind_query(backend, sql, params, adapters, observation)
    if isinstance(text, str):
        return text, values, None, origins
    rendered, checks = run_sync(_render(as_backend(backend, expires), text, adapters))
    return rendered, values, checks, origins


async def compile_copy(
    backend: SessionHandle,
    sql: SQLSource | Query,
    params: QueryParams | None,
    adapters: BindingsByType,
) -> tuple[str, LiteralChecks | None]:
    """Resolve structural substitutions; never turn a COPY parameter into an inline literal."""
    text, values, _ = bind_query(backend, sql, params, adapters)
    if values:
        error = errors.QueryShapeError(
            'COPY cannot bind parameters; use an explicit Literal where SQL permits a constant'
        )
        error._dispatch_state = 'not_sent'
        error._connection_invalidated = False
        raise error
    return await _render(backend, text, adapters)


def compile_copy_sync(
    backend: SessionHandle,
    sql: SQLSource | Query,
    params: QueryParams | None,
    adapters: BindingsByType,
    *,
    expires: float | None = None,
) -> tuple[str, LiteralChecks | None]:
    """Resolve structural substitutions synchronously; never turn a COPY parameter into an inline literal."""
    return run_sync(compile_copy(as_backend(backend, expires), sql, params, adapters))


async def compile_batch(
    backend: SessionHandle,
    sql: SQLSource | Query,
    adapters: BindingsByType,
    observation: Observation | None = None,
) -> tuple[str, BatchSlots, LiteralChecks | None, Origins | None]:
    source, bindings, captured = _parts(sql, None)
    text, slots, origins = backend.batch_text(
        source,
        bindings,
        Query,
        Identifier,
        LiteralAtom,
        _template_type,
        captured,
        bool(adapters.by_name),
    )
    if observation is not None and slots.parameterized:
        observation.parameterized()
    rendered, checks = await _render(backend, text, adapters)
    return rendered, slots, checks, origins


def compile_batch_sync(
    backend: SessionHandle,
    sql: SQLSource | Query,
    adapters: BindingsByType,
    observation: Observation | None = None,
    *,
    expires: float | None = None,
) -> tuple[str, BatchSlots, LiteralChecks | None, Origins | None]:
    return run_sync(
        compile_batch(as_backend(backend, expires), sql, adapters, observation)
    )


def _parts(
    sql: SQLSource | Query, params: QueryParams | None
) -> tuple[str, QueryParams | None, _Capture]:
    if sys.version_info >= (3, 14) and isinstance(sql, Template):
        sql = Query(sql)
    if isinstance(sql, Query):
        if params is not None:
            if type(sql) is Query and not sql._captured and not sql._params:
                # The native binder already handles these containers as for text.
                # Other containers still go through bind() to preserve its normalization.
                kind = type(params)
                if kind is tuple or kind is list or kind is dict:
                    return sql._text, params, False
            sql = sql.bind(params)
        return sql._text, sql._params, sql._captured
    return sql, params, False


async def _render(
    backend: SessionHandle, text: str | Deferred, adapters: BindingsByType
) -> tuple[str, LiteralChecks | None]:
    if isinstance(text, str):
        return text, None
    targets = await backend.literal_types(text)
    transforms: dict[int, Transform] = {}
    encoders: dict[int, Callable[[object], tuple[str, bool]]] = {}
    entries = {entry.oid: entry for entry in text.inputs(targets)}
    roots: set[int] = set()
    for oid, entry in entries.items():
        if (
            adapters.by_name
            and (field := adapters.field(entry, output=False)) is not None
        ):
            if (transform := field.input(entry)) is not None:
                transforms[oid] = transform
            if wire := field.wire:
                encoders[oid] = wire.literal_encoder()
                continue
        if entry.container_oid is not None:
            roots.add(oid)
    if roots:
        records = await Records.discover(backend, entries, adapters, inputs=roots)
        encoders.update((oid, records.literal(entries[oid], adapters)) for oid in roots)
    sql_text, checks = text.render(targets, encoders, transforms)
    return sql_text, checks
