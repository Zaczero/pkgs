"""Immutable SQL fragments with local bindings. Ordinary strings in a binding remain data."""

from __future__ import annotations

import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, LiteralString, Self, TypeAlias, cast, overload

from gres import errors
from gres._composite import Records
from gres._identifier import Identifier

if TYPE_CHECKING:
    from collections.abc import Callable

    from gres._adapters import BindingsByType, Transform
    from gres._lib import BatchSlots, Deferred, LiteralChecks, Origins, SessionHandle
    from gres._telemetry import Observation

if sys.version_info >= (3, 14):
    from string.templatelib import Template

    Source: TypeAlias = LiteralString | Template
    _template_type = Template
else:
    Source: TypeAlias = LiteralString
    _template_type = None

# A list or tuple, not any Sequence: `str` and `bytes` are sequences too, and a missing
# comma in `('value')` must fail type checking rather than bind the first character.
Bindings: TypeAlias = Mapping[str, object] | tuple[object, ...] | list[Any]


@dataclass(frozen=True, slots=True, eq=False, repr=False)
class LiteralAtom:
    """Value for the native SQL literal encoder; never run it during query construction."""

    value: object
    destination: Query | None


@dataclass(frozen=True, slots=True, eq=False, repr=False, init=False, match_args=False)
class Query:
    """SQL with its own mapping or positional arguments. Reuse by identity, not by value equality."""

    _type_only = False
    _text: str
    _params: Bindings
    _captured: bool
    _runtime_sql: bool

    if sys.version_info >= (3, 14):
        @overload
        def __init__(self, sql: LiteralString, params: Bindings | None = None) -> None: ...
        @overload
        def __init__(self, sql: Template, params: None = None) -> None: ...
        @overload
        def __init__(self, sql: Source, params: None = None) -> None: ...

    def __init__(self, sql: Source, params: Bindings | None = None) -> None:
        object.__setattr__(self, '_runtime_sql', False)
        if sys.version_info >= (3, 14) and isinstance(sql, Template):
            if params is not None:
                raise TypeError(
                    'a template query binds its interpolated values; pass no separate params'
                )
            if any('\0' in part for part in sql.strings):
                raise ValueError('SQL contains NUL')
            if any(
                i.conversion is not None or i.format_spec for i in sql.interpolations
            ):
                raise ValueError(
                    'SQL templates do not accept conversions or format specifications'
                )
            object.__setattr__(self, '_text', '\0'.join(sql.strings))
            object.__setattr__(self, '_params', sql.values)
            object.__setattr__(self, '_captured', True)

            return
        if not isinstance(sql, str):  # pyright: ignore[reportUnnecessaryIsInstance] - public runtime input.
            raise TypeError('expected SQL text or a native template')
        object.__setattr__(self, '_captured', False)
        object.__setattr__(self, '_text', str.__str__(sql))
        if params is not None:
            _check_container(params)
        object.__setattr__(
            self,
            '_params',
            MappingProxyType(dict(params))
            if isinstance(params, Mapping)
            else tuple(() if params is None else params),
        )

    def bind(self, params: Bindings) -> Query:
        """Override local names or replace the positional sequence; leave this query unchanged.

        A template query carries its own values, so binding it raises `TypeError`.
        """
        if self._captured:
            raise TypeError(
                'a template query binds its interpolated values; pass no separate params'
            )
        _check_container(params)
        if isinstance(params, Mapping):
            if self._params and not isinstance(self._params, Mapping):
                raise TypeError('cannot merge named bindings with positional bindings')
            if isinstance(self._params, Mapping):
                params = dict(self._params) | dict(params)
        return self._with_source(self._text, params, self._runtime_sql)

    @staticmethod
    def _with_source(text: str, params: Bindings | None, runtime: bool) -> Query:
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

    def __getstate__(self) -> tuple[str, Bindings, bool, bool]:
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
                        True,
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

    def __setstate__(self, state: tuple[str, Bindings, bool, bool]) -> None:
        text, params, captured, runtime = state
        object.__setattr__(self, '_runtime_sql', runtime)
        object.__setattr__(self, '_captured', captured)
        object.__setattr__(self, '_text', text)
        object.__setattr__(
            self,
            '_params',
            MappingProxyType(dict(params))
            if isinstance(params, Mapping)
            else tuple(params),
        )


def captured_fragment(text: str, args: tuple[object, ...]) -> Query:
    fragment = object.__new__(Query)
    fragment.__setstate__((text, args, True, False))
    return fragment


def _check_container(params: object) -> None:
    """Reject containers whose items are not separate values, such as a missing tuple comma."""
    if isinstance(params, (str, bytes, bytearray, memoryview)) or not isinstance(
        params, (Mapping, Sequence)
    ):
        raise TypeError(
            'query parameters must be a mapping or a sequence of values; '
            'write (value,) for a single parameter'
        )


def raw_sql(text: str, params: Bindings | None = None) -> Query:
    """Compose trusted runtime SQL. Bind values separately, exactly as for literal query text."""
    return Query._with_source(text, params, True)


def source_shape(sql: Source | Query, limit: int) -> tuple[str, bool]:
    """Read only source text; telemetry never visits parameters or composed values."""
    if isinstance(sql, Query):
        return sql._text, sql._runtime_sql
    if sys.version_info >= (3, 14) and isinstance(sql, Template):
        # Do not join the whole template, including potentially large static parts.
        parts = []
        remaining = limit
        for part in sql.strings:
            parts.append(part[:remaining])
            remaining -= len(part) + 1
            if remaining <= 0:
                break
        return '\0'.join(parts), False
    return str.__str__(sql), False  # ruff: ignore[unnecessary-dunder-call] - do not invoke a str subclass hook.


async def compile_query(
    backend: SessionHandle,
    sql: Source | Query,
    params: Bindings | None,
    adapters: BindingsByType,
    observation: Observation | None = None,
) -> tuple[str, list[object], LiteralChecks | None, Origins | None]:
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
    if isinstance(text, str):
        return text, values, None, origins
    rendered, checks = await _render(backend, text, adapters)
    return rendered, values, checks, origins


async def compile_copy(
    backend: SessionHandle,
    sql: Source | Query,
    params: Bindings | None,
    adapters: BindingsByType,
) -> tuple[str, LiteralChecks | None]:
    """Resolve structural substitutions; never turn a COPY parameter into an inline literal."""
    source, bindings, captured = _parts(sql, params)
    text, values, _ = backend.bind_text(
        source,
        bindings,
        Query,
        Identifier,
        LiteralAtom,
        _template_type,
        captured,
        bool(adapters.by_name),
    )
    if values:
        error = errors.QueryShapeError(
            'COPY cannot bind parameters; use an explicit Literal where SQL permits a constant'
        )
        error._dispatch_state = 'not_sent'
        error._connection_invalidated = False
        raise error
    return await _render(backend, text, adapters)


async def compile_batch(
    backend: SessionHandle,
    sql: Source | Query,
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


def _parts(
    sql: Source | Query, params: Bindings | None
) -> tuple[str, Bindings | None, bool]:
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
