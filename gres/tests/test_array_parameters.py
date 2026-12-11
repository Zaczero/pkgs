"""Arrays in bound queries, SQL literals, and binary COPY."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest
from gres import Array, Decoding, Literal, errors, scalar

if TYPE_CHECKING:
    from typing import Literal as LiteralType

    from conftest import Postgres, RecordedMetrics


def test_null_array_parameters_need_no_catalog_plan(
    postgres: Postgres, recorded_metrics: RecordedMetrics
) -> None:
    async def run() -> None:
        async with postgres.pool(
            max_size=1, meter_provider=recorded_metrics.provider
        ) as pool:
            query = (
                'SELECT $1::integer + coalesce(cardinality($2::bigint[]), 0) '
                '+ coalesce(cardinality($3::text[]), 0) '
                '+ coalesce(cardinality($4::double precision[]), 0)'
            )
            target = scalar(int)
            for i in range(3):
                async with pool.connection() as conn:
                    assert (
                        await conn.fetch_one(query, (i, None, None, None), row=target)
                        == i
                    )
            assert not recorded_metrics.counts(
                'gres.type_cache.lookups', 'gres.cache.result'
            )
            async with pool.connection() as conn:
                assert (
                    await conn.fetch_one(query, (1, [1, None], [''], [1.5]), row=target)
                    == 5
                )
            assert (
                recorded_metrics.counts('gres.type_cache.lookups', 'gres.cache.result')[
                    'miss'
                ]
                == 3
            )

    asyncio.run(run())


def test_builtin_array_bindings_reuse_declarations_across_leases(
    postgres: Postgres, recorded_metrics: RecordedMetrics
) -> None:
    async def run() -> None:
        sql = 'SELECT ($1::bigint[])[1], ($2::text[])[1], ($3::float8[])[1]'

        def lookups() -> dict[str, int | float]:
            return recorded_metrics.counts(
                'gres.type_cache.lookups', 'gres.cache.result'
            )

        async with postgres.pool(
            max_size=1, meter_provider=recorded_metrics.provider
        ) as pool:
            for _ in range(3):
                async with pool.connection() as conn:
                    assert await conn.fetch_one(
                        sql, ([7], ['é'], [1.5]), row=tuple
                    ) == (7, 'é', 1.5)
            warmed = lookups()
            assert warmed.get('miss') == 3

            async with pool.connection() as conn:
                # Reuse declaration metadata, not the previous Bind's values or formats.
                assert await conn.fetch_one(
                    sql, (['8'], ['NULL'], ['2.5']), row=tuple
                ) == (8, 'NULL', 2.5)
                assert await conn.fetch_one(sql, ([None], [], [4.5]), row=tuple) == (
                    None,
                    None,
                    4.5,
                )
            assert lookups() == warmed

    asyncio.run(run())


@pytest.mark.parametrize(
    ('value', 'expected'),
    [
        pytest.param(((1, 2), (3, 4)), [[1, 2], [3, 4]], id='tuples'),
        pytest.param([(1, 2), [3, 4]], [[1, 2], [3, 4]], id='mixed'),
        pytest.param(((1, None), (None, 4)), [[1, None], [None, 4]], id='null'),
        pytest.param(([], ()), [], id='empty-at-depth'),
        pytest.param([[], []], [], id='all-empty-lists'),
        pytest.param([None], [None], id='null-control'),
        pytest.param([1, None, 4], [1, None, 4], id='flat-null'),
    ],
)
def test_bind_array_axes(postgres: Postgres, value: object, expected: object) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one('SELECT $1::int4[]', (value,), row=tuple) == (
                expected,
            )
            if expected == []:
                assert await db.fetch_one(
                    'SELECT $1::int4[]',
                    (value,),
                    row=tuple,
                    decoding=Decoding(arrays='exact'),
                ) == (Array([]),)

    asyncio.run(run())


@pytest.mark.parametrize(
    ('value', 'message'),
    [
        ([[1], (2, 3)], r'\$grid: .*rectangular.*dimension 2'),
        (((1, 2), None), r'\$grid: .*rectangular.*dimension 2'),
        ([1, (2,)], r'\$grid: .*rectangular.*dimension 2'),
        ([1, 2**31], r'\$grid: array element\[2\]: .*int4.*range'),
        (
            [[1, 2], [3, b'4']],
            r'\$grid: array element\[2\]\[2\]: .*requires int or str',
        ),
    ],
)
def test_bind_array_reports_bad_axis_or_element(
    postgres: Postgres, value: object, message: str
) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            with pytest.raises(errors.EncodingError, match=message):
                await db.execute('SELECT $grid::int4[]', {'grid': value})

    asyncio.run(run())


@pytest.mark.parametrize('operation', ['literal', 'batch', 'copy'])
def test_other_writers_use_parameter_array_axes(
    postgres: Postgres, operation: str
) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            value = ((1, None), [3, 4])
            expected = [[1, None], [3, 4]]
            if operation == 'literal':
                assert await db.fetch_one(
                    'SELECT $grid', {'grid': Literal(value, type='int4[]')}, row=tuple
                ) == (expected,)
                return
            await db.execute('CREATE TEMP TABLE array_axes (v int4[])')
            if operation == 'batch':
                await db.execute_many('INSERT INTO array_axes VALUES ($1)', [(value,)])
            else:
                await db.copy_from_rows('array_axes', [(value,)], columns=['v'])
            assert await db.fetch_one('SELECT v FROM array_axes', row=tuple) == (
                expected,
            )

    asyncio.run(run())


def test_array_provider_conversion_does_not_make_other_sequences_axes(
    postgres: Postgres,
) -> None:
    from array import array

    async def run() -> None:
        async with postgres.connect() as db:
            wire = array('i', [1, 2])
            assert await db.fetch_one(
                'SELECT $1::int4[], $2::int4[], $3::bytea[]',
                (wire, memoryview(wire), (b'12', memoryview(b'34'))),
                row=tuple,
            ) == ([1, 2], [1, 2], [b'12', b'34'])
            with pytest.raises(errors.EncodingError, match='array input requires'):
                await db.execute('SELECT $1::int4[]', (range(2),))

    asyncio.run(run())


def test_array_preserves_sequence_elements(postgres: Postgres) -> None:
    from typing import NamedTuple

    from gres import PgPath, PgPoint, PgPolygon

    class Pair(NamedTuple):
        a: int
        b: str

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TYPE array_axes_pair AS (a int4, b text); '
                'CREATE DOMAIN array_axes_pair_domain AS array_axes_pair'
            )
            path = PgPath([PgPoint(0, 0), PgPoint(1, 0)], closed=False)
            polygon = PgPolygon([PgPoint(0, 0), PgPoint(1, 0), PgPoint(0, 1)])
            assert await db.fetch_one(
                'SELECT $1::array_axes_pair[], $2::jsonb[], $3::tid[], $4::path, $5::polygon, '
                '$6::path[], $7::array_axes_pair_domain[]',
                (
                    [Pair(1, 'a'), Pair(2, 'b')],
                    [(1, 2)],
                    [(0, 1)],
                    path,
                    polygon,
                    ((path,),),
                    [[Pair(3, 'c')]],
                ),
                row=tuple,
            ) == (
                [{'a': 1, 'b': 'a'}, {'a': 2, 'b': 'b'}],
                [[1, 2]],
                [(0, 1)],
                path,
                polygon,
                [[path]],
                [[{'a': 3, 'b': 'c'}]],
            )

    asyncio.run(run())


def test_array_leaf_adapter_keeps_tuple_cells_in_parameters_and_literals(
    postgres: Postgres,
) -> None:
    from gres import Adapter, Identifier

    def encode(pair: tuple[int, ...]) -> int:
        return sum(pair)

    adapter = Adapter(Identifier('pg_catalog', 'int4'), tuple, encode=encode)

    async def run() -> None:
        async with postgres.connect(adapters=(adapter,)) as db:
            pairs = [(1, 2), (3, 4)]
            assert await db.fetch_one('SELECT $1::int4[]', (pairs,), row=tuple) == (
                [3, 7],
            )
            assert await db.fetch_one(
                'SELECT $grid', {'grid': Literal(pairs, type='int4[]')}, row=tuple
            ) == ([3, 7],)

    asyncio.run(run())


@pytest.mark.parametrize('format', ['text', 'binary'])
def test_tuple_wire_codec_supplies_array_element_shape(
    postgres: Postgres, format: LiteralType['text', 'binary']
) -> None:
    from gres import Codec, Identifier

    def encode(pair: tuple[int, ...]) -> bytes:
        total = sum(pair)
        return (
            str(total).encode()
            if format == 'text'
            else total.to_bytes(4, 'big', signed=True)
        )

    adapter = Codec(
        Identifier('pg_catalog', 'int4'), tuple, format=format, encode=encode
    )

    async def run() -> None:
        async with postgres.connect(adapters=(adapter,)) as db:
            pairs = [(1, 2), (3, 4)]
            assert await db.fetch_one('SELECT $1::int4[]', (pairs,), row=tuple) == (
                [3, 7],
            )
            if format == 'text':
                assert await db.fetch_one(
                    'SELECT $grid', {'grid': Literal(pairs, type='int4[]')}, row=tuple
                ) == ([3, 7],)
                await db.execute('CREATE TYPE array_axes_record AS (cells int4[])')
                assert await db.fetch_one(
                    'SELECT $1::array_axes_record', ({'cells': pairs},), row=tuple
                ) == ({'cells': [3, 7]},)
            else:
                await db.execute('CREATE TEMP TABLE array_axes_codec (cells int4[])')
                await db.copy_from_rows(
                    'array_axes_codec', [(pairs,)], columns=['cells']
                )
                assert await db.fetch_one(
                    'SELECT cells FROM array_axes_codec', row=tuple
                ) == ([3, 7],)

    asyncio.run(run())


def test_text_fallback_is_not_charged_for_binary_array_framing(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        async with postgres.connect(max_value_bytes=24) as db:
            # The array text is 17 bytes; its binary header and lengths would already
            # require 36 bytes, before encoding any leaves.
            assert await db.fetch_one(
                'SELECT array_dims($1::int4[])', (('1', '2', '3', '4'),), row=tuple
            ) == ('[1:4]',)
            from gres import Adapter, Identifier

            seen: list[int] = []

            def encode(v: int) -> int | str:
                seen.append(v)
                return str(v) if v == 4 else v

            adapter = Adapter(Identifier('pg_catalog', 'int4'), int, encode=encode)
            # The binary prefix exceeds the limit before the last leaf requests
            # text. Switching formats must not repeat even one application callback.
            assert await db.fetch_one(
                'SELECT array_to_string($1::int4[], $$,$$)',
                ([1, 2, 3, 4],),
                adapters=[adapter],
                row=tuple,
            ) == ('1,2,3,4',)
            assert seen == [1, 2, 3, 4]
            with pytest.raises(errors.EncodingError, match='max_value_bytes'):
                await db.execute('SELECT $1::int4[]', ((1, 2, 3, 4),))

    asyncio.run(run())
