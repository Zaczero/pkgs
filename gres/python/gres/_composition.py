"""SQL fragments for projections, predicates and finite writes. Values use the ordinary binding path."""

from __future__ import annotations

import sys
import typing
from collections.abc import Iterable, Mapping, Sequence
from itertools import chain
from typing import LiteralString, TypeAlias

from gres._identifier import Identifier
from gres._pgvalue import PgValue
from gres._query import LiteralAtom, Query, Source, captured_fragment

if sys.version_info >= (3, 14):
    from string.templatelib import Template

    Predicate: TypeAlias = Query | Template | Mapping[str, object] | None
else:
    Predicate: TypeAlias = Query | Mapping[str, object] | None


def join(items: Iterable[object], sep: LiteralString = ', ') -> Query:
    """Separate typed bindings with trusted SQL. Ordinary strings are values, never column names."""
    if '\0' in sep:
        raise ValueError('SQL contains NUL')
    args = tuple(items)
    return captured_fragment(sep.join('\0' for _ in args), args)


def assignments(changes: Mapping[str, object]) -> Query:
    """Build a `SET` list from single-component column names and bound values or expressions."""
    if not changes:
        raise ValueError('SET requires at least one assignment')
    return join(
        captured_fragment('\0 = \0', (Identifier(name), value))
        for name, value in changes.items()
    )


def _predicate(
    parts: Iterable[object], operator: LiteralString, identity: LiteralString
) -> Query:
    operands: list[Query] = []
    for part in parts:
        if part is None:
            continue
        if isinstance(part, Mapping):
            mapping = typing.cast('Mapping[str, object]', part)
            for name, value in mapping.items():
                col = Identifier(name)
                operands.append(
                    captured_fragment('(\0 IS NULL)', (col,))
                    if value is None
                    else captured_fragment('(\0 = \0)', (col, value))
                )
        elif isinstance(part, Query) or (
            sys.version_info >= (3, 14) and isinstance(part, Template)
        ):
            operands.append(captured_fragment('(\0)', (part,)))
        else:
            raise TypeError(
                'expected a SQL fragment, template, predicate mapping or None'
            )
    return (
        captured_fragment('(\0)', (join(operands, operator),))
        if operands
        else Query(identity)
    )


def and_(*parts: Predicate) -> Query:
    """Group predicates with `AND`. `None` operands are omitted; mapping values of `None` become `IS NULL`; an empty conjunction is `TRUE`."""
    return _predicate(parts, ' AND ', 'TRUE')


def or_(*parts: Predicate) -> Query:
    """Group predicates with `OR`. `None` operands are omitted; mapping values of `None` become `IS NULL`; an empty disjunction is `FALSE`."""
    return _predicate(parts, ' OR ', 'FALSE')


class _TypeExpression(Query):
    """A type name can contain structural bindings but must introduce no wire parameters."""

    __slots__ = ()
    _type_only = True


def _type_expression(value: Source | Identifier | Query) -> Query:
    if isinstance(value, str):
        return _TypeExpression(value)
    expression = object.__new__(_TypeExpression)
    expression.__setstate__(('\0', (value,), True, False))
    return expression


def cast(value: object, type: Source | Identifier | Query) -> Query:
    """Cast a bound value or SQL expression. Use an `Identifier` for a dynamic type name."""
    return captured_fragment('CAST(\0 AS \0)', (value, _type_expression(type)))


class Literal(Query):
    """Inline a scalar SQL constant rather than a server parameter. Its contents can appear in query logs."""

    __slots__ = ()

    def __init__(
        self, value: object, *, type: Source | Identifier | Query | None = None
    ) -> None:
        if type is None and isinstance(value, PgValue):
            type = value.type
        atom = LiteralAtom(value, None if type is None else _type_expression(type))
        self.__setstate__(('\0', (atom,), True, False))


def insert(
    table: str | Identifier,
    records: Mapping[str, object] | Iterable[Mapping[str, object]],
    *,
    columns: Sequence[str] | None = None,
) -> Query:
    """Insert finite records in the selected column order. Without `columns`, require the first record's keys in every row."""
    source = (
        iter((typing.cast('Mapping[str, object]', records),))
        if isinstance(records, Mapping)
        else iter(records)
    )
    first = next(source, None)
    if first is None:
        raise ValueError('INSERT needs at least one record')
    names = tuple(first if columns is None else columns)
    expected = set(names)
    if len(names) != len(expected):
        raise ValueError('INSERT columns must be unique')
    target = table if isinstance(table, Identifier) else Identifier(table)
    if not names:
        if next(source, None) is not None:
            raise ValueError('multiple DEFAULT VALUES rows require repeated execution')
        return captured_fragment('INSERT INTO \0 DEFAULT VALUES', (target,))
    data: list[object] = [target]
    data.extend(Identifier(name) for name in names)
    row = '(' + ', '.join('\0' for _ in names) + ')'
    count = 0
    for record in chain((first,), source):
        if columns is None and (
            len(record) != len(names) or not expected.issuperset(record)
        ):
            raise ValueError('INSERT records must have the same columns')
        data.extend(record[name] for name in names)
        count += 1
    return captured_fragment(
        'INSERT INTO \0 ' + row + ' VALUES ' + ', '.join([row] * count), tuple(data)
    )


def values(
    records: Mapping[str, object] | Iterable[Mapping[str, object] | Sequence[object]],
    *,
    columns: Mapping[str, Source | Identifier | Query],
    alias: str | Identifier,
) -> Query:
    """Build an aliased, explicitly typed `VALUES` relation. Empty input yields an empty relation of those types."""
    if not columns:
        raise ValueError('VALUES needs at least one typed column')
    names = tuple(columns)
    types = tuple(_type_expression(columns[name]) for name in names)
    data: list[object] = []
    count = 0
    for record in (
        (typing.cast('Mapping[str, object]', records),)
        if isinstance(records, Mapping)
        else records
    ):
        cells = (
            (record[name] for name in names)
            if isinstance(record, Mapping)
            else iter(record)
        )
        for cell, typ in zip(cells, types, strict=True):
            data.extend((cell, typ))
        count += 1
    if count:
        row = '(' + ', '.join('(\0)::\0' for _ in names) + ')'
        text = '(VALUES ' + ', '.join([row] * count)
    else:
        data.extend(types)
        text = '(SELECT ' + ', '.join('NULL::\0' for _ in names) + ' WHERE FALSE'
    data.append(alias if isinstance(alias, Identifier) else Identifier(alias))
    data.extend(Identifier(name) for name in names)
    return captured_fragment(
        text + ') AS \0 (' + ', '.join('\0' for _ in names) + ')', tuple(data)
    )
