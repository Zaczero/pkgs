"""One named composite column can round-trip typed values without registered bindings."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING

import pytest
from gres import (
    Adapter,
    Array,
    Codec,
    CompositeBinding,
    Decoding,
    Identifier,
    errors,
    scalar,
)

if TYPE_CHECKING:
    from conftest import Postgres


_CREATE_TYPES = (
    'CREATE TYPE pg_temp.line_data AS (label text, units integer); '
    'CREATE TYPE pg_temp.sale_data AS (line pg_temp.line_data, reference text)'
)
_SELECT_SALE = 'SELECT $1::pg_temp.sale_data AS sale'


@dataclass(frozen=True, slots=True, kw_only=True)
class Line:
    units: int | None
    label: str | None


@dataclass(frozen=True, slots=True, kw_only=True)
class Sale:
    reference: str | None
    line: Line | None


@dataclass(frozen=True)
class SaleRow:
    sale: Sale


@dataclass(frozen=True)
class SaleBatch:
    sales: list[Sale | None]


@dataclass(frozen=True)
class Manifest:
    sales: Array[Sale | None]


def test_named_composite_target_round_trip(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(_CREATE_TYPES)
            sale = Sale(reference='draft', line=Line(label='tea', units=5))
            args = (sale,)
            target = scalar(Sale)
            assert await db.fetch_one(_SELECT_SALE, args, row=target) == sale
            assert await db.fetch_optional(_SELECT_SALE, args, row=target) == sale
            assert await db.fetch_all(_SELECT_SALE, args, row=tuple[Sale]) == [(sale,)]
            assert await db.fetch_one(_SELECT_SALE, args, row=SaleRow) == SaleRow(sale)
            assert (
                await db.fetch_one('SELECT ($1::pg_temp.sale_data).*', args, row=Sale)
                == sale
            )
            with pytest.raises(errors.QueryShapeError, match="column 'sale'"):
                await db.fetch_one(_SELECT_SALE, args, row=Sale)
            async with db.prepare(_SELECT_SALE, row=target) as stmt:
                assert await stmt.fetch_one(args) == sale
                other = Sale(reference='final', line=None)
                assert await stmt.fetch_one((other,)) == other
            async with db.stream(_SELECT_SALE, args, row=target) as rows:
                assert [value async for value in rows] == [sale]

            # A row selection must not leak its target to other uses of the statement.
            unpacked = {'line': {'label': 'tea', 'units': 5}, 'reference': 'draft'}
            assert await db.fetch_one(_SELECT_SALE, args, row=scalar()) == unpacked
            assert (
                await db.fetch_one(_SELECT_SALE, args, row=scalar(Sale | dict))
                == unpacked
            )
            assert await db.fetch_one(_SELECT_SALE, args, row=target) == sale

            await db.execute('CREATE TEMP TABLE copied (v pg_temp.sale_data)')
            await db.copy_from_rows('copied', [args], columns=['v'])
            assert await db.fetch_one('SELECT v FROM copied', row=target) == sale

    asyncio.run(run())


def test_named_composite_nulls_and_array_bounds(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(_CREATE_TYPES)
            all_null = Sale(reference=None, line=None)
            null_line = Sale(reference=None, line=Line(label=None, units=None))
            assert await db.fetch_one(
                'SELECT NULL::pg_temp.sale_data, $1::pg_temp.sale_data, $2::pg_temp.sale_data',
                (all_null, null_line),
                row=tuple[Sale | None, Sale, Sale],
            ) == (None, all_null, null_line)
            with pytest.raises(errors.DecodingError, match='nonnullable') as err:
                await db.fetch_one(_SELECT_SALE, (None,), row=scalar(Sale))
            assert err.value.phase == 'decode'

            sql = 'SELECT $1::pg_temp.sale_data[] AS sales'
            assert await db.fetch_one(
                sql, ([null_line, None],), row=SaleBatch
            ) == SaleBatch([null_line, None])
            source = Array(
                (
                    null_line,
                    None,
                    all_null,
                    Sale(reference='draft', line=Line(label='tea', units=5)),
                ),
                dimensions=(2, 2),
                lower_bounds=(-2, 4),
            )
            exact = Decoding(arrays='exact')
            assert (
                await db.fetch_one(
                    sql,
                    (source,),
                    row=scalar(Array[Sale | None]),
                    decoding=exact,
                )
                == source
            )
            with pytest.raises(errors.DecodingError, match='nonnullable element'):
                await db.fetch_one(
                    sql, (source,), row=scalar(Array[Sale]), decoding=exact
                )

            await db.execute(
                'CREATE DOMAIN pg_temp.sale_domain AS pg_temp.sale_data; '
                'CREATE TYPE pg_temp.manifest AS (sales pg_temp.sale_domain[])'
            )
            manifest = 'SELECT $1::pg_temp.manifest'
            assert await db.fetch_one(
                manifest, (Manifest(source),), row=scalar(Manifest), decoding=exact
            ) == Manifest(source)

            # A text codec on a leaf selects the text representation for its containers.
            text = Codec(
                Identifier('pg_catalog', 'int4'),
                int,
                format='text',
                decode=lambda raw: int(raw.tobytes()) + 10,
            )
            returned = await db.fetch_one(
                manifest,
                (Manifest(source),),
                row=scalar(Manifest),
                decoding=exact,
                adapters=[text],
            )
            assert returned.sales == Array(
                (
                    *source.values[:3],
                    Sale(reference='draft', line=Line(label='tea', units=15)),
                ),
                dimensions=source.dimensions,
                lower_bounds=source.lower_bounds,
            )

    asyncio.run(run())


@dataclass(frozen=True)
class PricedLine:
    label: str
    units: float


@dataclass(frozen=True)
class PricedSale:
    reference: str
    line: PricedLine


@dataclass(frozen=True)
class TextLine:
    units: str
    label: str


@dataclass(frozen=True)
class UnmatchedLine:
    label: str
    count: int


def test_named_composite_child_admission(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(_CREATE_TYPES)
            row = Sale(reference='draft', line=Line(label='tea', units=5))
            converted = await db.fetch_one(_SELECT_SALE, (row,), row=scalar(PricedSale))
            assert converted == PricedSale(
                reference='draft', line=PricedLine(label='tea', units=5.0)
            )
            assert type(converted.line.units) is float
            with pytest.raises(errors.DecodingError, match='nonnullable') as err:
                await db.fetch_one(
                    _SELECT_SALE,
                    (Sale(reference='draft', line=None),),
                    row=scalar(PricedSale),
                )
            assert err.value.phase == 'decode'

            await db.execute('CREATE TEMP TABLE writes (v pg_temp.line_data)')
            sql = "INSERT INTO writes VALUES (ROW('tea',5)::pg_temp.line_data) RETURNING v"
            with pytest.raises(errors.QueryShapeError, match='UnmatchedLine') as err:
                await db.fetch_one(sql, row=scalar(UnmatchedLine))
            assert err.value.dispatch_state == 'not_sent'
            assert (
                await db.fetch_one('SELECT count(*) FROM writes', row=scalar(int)) == 0
            )
            line = await db.fetch_one(sql, row=scalar(TextLine))
            assert line == TextLine(units='5', label='tea')
            assert await db.fetch_one('SELECT (v).units FROM writes', row=scalar()) == 5

    asyncio.run(run())


def test_column_constructor_errors_include_named_records(postgres: Postgres) -> None:
    @dataclass
    class Limit:
        amount: int

        def __post_init__(self) -> None:
            if self.amount > 10:
                raise OverflowError('over limit')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TYPE pg_temp.cost AS (amount int)')
            for sql in ('SELECT 11 AS cost', 'SELECT ROW(11)::pg_temp.cost AS cost'):
                with pytest.raises(errors.DecodingError) as failed:
                    await db.fetch_one(sql, row=scalar(Limit))
                error = failed.value
                assert isinstance(error.__cause__, OverflowError)
                assert (error.column_name, error.phase, error.dispatch_state) == (
                    'cost',
                    'decode',
                    'possibly_sent',
                )
            # An explicitly supplied factory owns its exceptions.
            with pytest.raises(OverflowError, match='over limit'):
                await db.fetch_one('SELECT 11 AS amount', row=Limit)
            binding = CompositeBinding(Identifier('pg_temp', 'cost'), Limit)
            with pytest.raises(OverflowError, match='over limit'):
                await db.fetch_one(
                    'SELECT ROW(11)::pg_temp.cost',
                    row=scalar(Limit),
                    adapters=[binding],
                )

    asyncio.run(run())


@dataclass(frozen=True)
class AliasedLine:
    title: str
    units: int


@dataclass(frozen=True)
class SaleWithAlias:
    reference: str
    line: AliasedLine


@dataclass(frozen=True)
class Payload:
    label: object


class Wrapped:  # ruff: ignore[class-as-data-structure] - exercise ordinary, non-dataclass constructor dispatch.
    def __init__(self, value: object, /) -> None:
        self.value = value


def test_named_composite_explicit_bindings_and_positional_constructor(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(_CREATE_TYPES)
            detail = Identifier('pg_temp', 'line_data')
            alias = CompositeBinding(
                detail,
                AliasedLine,
                fields={'label': 'title'},
                encode=lambda value: {
                    'label': value.title.lower(),
                    'units': value.units,
                },
            )
            assert await db.fetch_one(
                _SELECT_SALE,
                (SaleWithAlias('draft', AliasedLine('TEA', 5)),),
                row=scalar(SaleWithAlias),
                adapters=[alias],
            ) == SaleWithAlias('draft', AliasedLine('tea', 5))
            original = Sale(reference='draft', line=Line(label='tea', units=5))
            explicit = Sale(reference='from binding', line=None)
            sale_binding = CompositeBinding(
                Identifier('pg_temp', 'sale_data'), lambda **_: explicit
            )
            assert (
                await db.fetch_one(
                    _SELECT_SALE, (original,), row=scalar(Sale), adapters=[sale_binding]
                )
                is explicit
            )

            # An adapter owns the result even if it happens to return a mapping.
            adapter = Adapter(
                Identifier('pg_temp', 'payload'),
                dict,
                decode=lambda _: {'label': 'adapted'},
            )
            await db.execute('CREATE TYPE pg_temp.payload AS (label text)')
            sql = "SELECT ROW('tea')::pg_temp.payload AS sample"
            assert await db.fetch_one(sql, row=scalar(Payload)) == Payload('tea')
            assert await db.fetch_one(
                sql, row=scalar(Payload), adapters=[adapter]
            ) == Payload({'label': 'adapted'})
            assert await db.fetch_one(
                sql, row=scalar(Payload), column_adapters={'sample': adapter}
            ) == Payload({'label': 'adapted'})
            assert (await db.fetch_one(sql, row=scalar(Wrapped))).value == {
                'label': 'tea'
            }
            jsonb = 'SELECT \'{"label":"tea"}\'::jsonb'
            assert await db.fetch_one(jsonb, row=scalar(Payload)) == Payload({
                'label': 'tea'
            })
            assert (await db.fetch_one(jsonb, row=scalar(Wrapped))).value == {
                'label': 'tea'
            }

    asyncio.run(run())
