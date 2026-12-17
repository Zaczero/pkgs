"""Column conversions stop at decoded collections, not SQL record attributes."""

from __future__ import annotations

import asyncio
import sys
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    LiteralString,
    NamedTuple,
    NotRequired,
    Required,
    TypedDict,
    TypeVar,
)

import pytest
from gres import (
    Adapter,
    Array,
    Decoding,
    Identifier,
    MultiRange,
    Range,
    errors,
    scalar,
)

if sys.version_info >= (3, 12):
    from typing import TypeAliasType
else:
    from typing_extensions import TypeAliasType

if TYPE_CHECKING:
    from conftest import Postgres


_T = TypeVar('_T')


@dataclass
class Samples(Generic[_T]):
    values: list[_T]


class Line(TypedDict, Generic[_T], total=False):
    quantity: Required[_T]
    sizes: NotRequired[list[int | None]]


@dataclass
class Amount(Generic[_T]):
    quantity: _T


@dataclass
class Package:
    item: Amount[int]


@dataclass
class Count(Amount[int]):
    pass


@dataclass
class ExplicitCount(Amount[Any]):
    quantity: int


class CountLine(Line[int]):
    pass


class Single(NamedTuple, Generic[_T]):
    quantity: _T


class SingleCount(Single[int]):
    pass


@dataclass
class Labelled(Amount[_T], Generic[_T]):
    label: str


class LabelledCount(Labelled[int]):
    pass


class LabelledLine(Line[int], Generic[_T]):
    label: _T


@dataclass(init=False)
class HexCount(Amount[int]):
    def __init__(self, *, quantity: str) -> None:
        self.quantity = int(quantity, 16)


def test_inherited_result_types(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            sql: LiteralString = "SELECT '12' AS quantity"
            assert await db.fetch_one(sql, row=Count) == Count(12)
            assert await db.fetch_one(sql, row=ExplicitCount) == ExplicitCount(12)
            assert await db.fetch_one(sql, row=CountLine) == {'quantity': 12}
            assert await db.fetch_one(sql, row=SingleCount) == SingleCount(12)
            assert (await db.fetch_one(sql, row=HexCount)).quantity == 18
            assert await db.fetch_one(
                "SELECT 'tea' AS label, '2' AS quantity", row=LabelledCount
            ) == LabelledCount(2, 'tea')
            # The same TypeVar means int on Line and bool on LabelledLine.
            labelled = await db.fetch_one(
                "SELECT '2' AS quantity, 'off' AS label",
                row=LabelledLine[bool],
            )
            assert labelled['quantity'] == 2 and labelled['label'] is True

            flag: LiteralString = 'SELECT true AS quantity'
            count = await db.fetch_one(flag, row=Count)
            line = await db.fetch_one(flag, row=CountLine)
            single = await db.fetch_one(flag, row=SingleCount)
            for value in (count.quantity, line['quantity'], single.quantity):
                assert type(value) is int and value == 1

    asyncio.run(run())


class Node(TypedDict):
    children: list[Node]


Tree = TypeAliasType('Tree', int | list['Tree'])


def test_typed_dictionary_as_row_and_json_column(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one(
                "SELECT '2' AS quantity, ARRAY['3'] AS sizes", row=Line[int]
            ) == {'quantity': 2, 'sizes': ['3']}
            sql: LiteralString = 'SELECT $1::jsonb'
            assert await db.fetch_one(
                sql, ('{"1":"2","01":"3"}',), row=scalar(dict[int, int])
            ) == {'1': '2', '01': '3'}
            assert await db.fetch_one(
                sql, ('{"quantity":"2"}',), row=scalar(Line[int])
            ) == {'quantity': '2'}
            assert await db.fetch_one(
                sql, ('[{"quantity":"2"},{"extra":true}]',), row=tuple[list[Line[int]]]
            ) == ([{'quantity': '2'}, {'extra': True}],)
            assert await db.fetch_one(sql, ('{}',), row=scalar(Line[int])) == {}
            assert await db.fetch_one(
                sql, ('[["quantity","2"]]',), row=scalar(Line[int])
            ) == {'quantity': '2'}

    asyncio.run(run())


def test_recursive_json_annotations_stop_at_the_container(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one(
                """SELECT '{"children":[{}]}'::json""", row=scalar(Node)
            ) == {'children': [{}]}
            assert await db.fetch_one(
                """SELECT '[1,["2"]]'::json""", row=scalar(Tree)
            ) == [1, ['2']]

    asyncio.run(run())


def test_array_targets_check_only_the_column(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            sql: LiteralString = "SELECT ARRAY[['2',NULL]] AS values"
            assert await db.fetch_one(sql, row=Samples[int]) == Samples([['2', None]])
            assert await db.fetch_one(sql, row=scalar(list)) == [['2', None]]
            assert await db.fetch_one(sql, row=scalar(Array)) == Array([['2', None]])
            assert await db.fetch_one(
                "SELECT '[0:1]={2,NULL}'::text[]",
                row=scalar(Array[int]),
                decoding=Decoding(arrays='exact'),
            ) == Array(('2', None), lower_bounds=(0,))
            with pytest.raises(errors.DecodingError, match='values') as failed:
                await db.fetch_one('SELECT 1 AS values', row=Samples[int])
            assert failed.value.dispatch_state == 'possibly_sent'
            assert isinstance(failed.value.__cause__, TypeError)

    asyncio.run(run())


def test_adapted_collections_are_not_traversed(postgres: Postgres) -> None:
    class Payload(list[str]):
        def __iter__(self):
            raise AssertionError('must not inspect elements')

    async def run() -> None:
        original = Payload(['2'])
        binding = Adapter(
            Identifier('pg_catalog', 'int4'), Payload, decode=lambda _: original
        )
        async with postgres.connect(adapters=[binding]) as db:
            assert await db.fetch_one('SELECT 1', row=scalar(list[int])) is original
            assert await db.fetch_one('SELECT 1', row=scalar(list)) is original
            assert original == ['2']

    asyncio.run(run())


def test_adapter_subclass_matches_other_base(postgres: Postgres) -> None:
    class A:
        pass

    class B:
        def __init__(self, value: object) -> None:
            raise AssertionError('must reuse the adapted value')

    class C:
        def __init__(self, value: object) -> None:
            raise AssertionError('must not try a different constructor')

    class AB(A, B):
        def __init__(self) -> None:
            pass

    async def run() -> None:
        original = AB()
        adapter = Adapter(
            Identifier('pg_catalog', 'int4'), A, decode=lambda _: original
        )
        async with postgres.connect(adapters=[adapter]) as db:
            assert await db.fetch_one('SELECT 1', row=scalar(B)) is original
            assert await db.fetch_one('SELECT 1', row=scalar(B | C)) is original

    asyncio.run(run())


@dataclass
class Batch:
    quantity: int
    sizes: list[int]


def test_named_composite_array_converts_attributes_not_contents(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE batch (sizes text[], quantity text)')
            sql: LiteralString = (
                "SELECT ARRAY[ROW(ARRAY['2'], $1::text)::pg_temp.batch]"
            )
            (batch,) = await db.fetch_one(sql, ('7',), row=scalar(list[Batch]))
            assert type(batch) is Batch
            assert batch.quantity == 7 and batch.sizes == ['2']
            with pytest.raises(errors.DecodingError, match='quantity'):
                await db.fetch_one(sql, ('x',), row=scalar(list[Batch]))
            assert await db.fetch_one(
                """SELECT '[{"quantity":"7","sizes":["2"]}]'::jsonb""",
                row=scalar(list[Batch]),
            ) == [{'quantity': '7', 'sizes': ['2']}]

    asyncio.run(run())


def test_generic_record_attributes_follow_sql_types(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TYPE pg_temp.amount AS (quantity text); '
                'CREATE TYPE pg_temp.package AS (item pg_temp.amount); '
                'CREATE TEMP TABLE flags (quantity boolean)'
            )
            sql: LiteralString = "SELECT ROW('7')::pg_temp.amount"
            assert await db.fetch_one(sql, row=scalar(Amount[int])) == Amount(7)
            assert await db.fetch_one(sql, row=tuple[Amount[str]]) == (Amount('7'),)
            assert await db.fetch_one(
                "SELECT ROW(ROW('7')::pg_temp.amount)::pg_temp.package",
                row=scalar(Package),
            ) == Package(Amount(7))
            assert await db.fetch_one(
                "SELECT ARRAY[[ROW('7')::pg_temp.amount]]",
                row=scalar(list[list[Amount[int]]]),
            ) == [[Amount(7)]]
            with pytest.raises(errors.DecodingError, match='ambiguous') as ambiguous:
                await db.fetch_one(sql, row=scalar(Amount[int] | Amount[str]))
            assert ambiguous.value.dispatch_state == 'not_sent'
            amount = await db.fetch_one(
                'INSERT INTO flags VALUES (true) RETURNING flags',
                row=scalar(Amount[int]),
            )
            assert type(amount) is Amount
            assert type(amount.quantity) is int and amount.quantity == 1

    asyncio.run(run())


def test_range_endpoints_follow_the_codec_not_type_arguments(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            sql: LiteralString = (
                "SELECT '[1,2)'::int4range, '{(,2),[3,)}'::int4multirange"
            )
            assert await db.fetch_one(sql, row=tuple[Range[str], MultiRange[str]]) == (
                Range(1, 2),
                MultiRange([Range(None, 2), Range(3, None)]),
            )
            adapter = Adapter(Identifier('pg_catalog', 'int4'), str, decode=str)
            assert await db.fetch_one(
                sql, row=tuple[Range[int], MultiRange[int]], adapters=[adapter]
            ) == (Range('1', '2'), MultiRange([Range(None, '2'), Range('3', None)]))

    asyncio.run(run())
