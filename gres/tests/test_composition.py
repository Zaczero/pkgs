"""Finite writes preserve column identity, parameter scope and SQL predicate grouping."""

from __future__ import annotations

import asyncio
import math
from typing import TYPE_CHECKING, LiteralString, NamedTuple

import pytest
from gres import (
    BitString,
    Identifier,
    Literal,
    Query,
    and_,
    assignments,
    errors,
    insert,
    join,
    or_,
    values,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from conftest import Postgres


def test_composition_requires_explicit_column_names_and_record_shapes() -> None:
    for columns in (iter(['id']), {'id': None}.keys(), 'id'):
        with pytest.raises(TypeError, match='columns must be a list or tuple'):
            insert('letters', {'i': 1, 'd': 2, 'id': 12}, columns=columns)  # pyright: ignore[reportArgumentType]
    with pytest.raises(TypeError, match='records'):
        insert('letters', [''])  # pyright: ignore[reportArgumentType] - not a DEFAULT VALUES row.
    with pytest.raises(TypeError, match='row'):
        values([iter(['US'])], columns={'code': 'text'}, alias='v')  # pyright: ignore[reportArgumentType] - an iterator is not a sequence.


def test_composition_iterates_values_in_collection_slots(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            codes = values('US', columns={'code': 'text'}, alias='v')
            assert await db.fetch_all(
                'SELECT code FROM $codes ORDER BY code', {'codes': codes}, row=tuple
            ) == [('S',), ('U',)]

            cases: tuple[
                tuple[Sequence[object], LiteralString, tuple[object, ...]], ...
            ] = (
                ('US', 'text', ('U', 'S')),
                (b'US', 'int', (85, 83)),
                (bytearray(b'US'), 'int', (85, 83)),
                (memoryview(b'US'), 'int', (85, 83)),
                (BitString('01'), 'boolean', (False, True)),
            )
            for record, sql_type, expected in cases:
                rows = values(
                    [record], columns={'a': sql_type, 'b': sql_type}, alias='v'
                )
                assert (
                    await db.fetch_one('SELECT * FROM $rows', {'rows': rows}, row=tuple)
                    == expected
                )
            assert await db.fetch_one(
                'SELECT $items', {'items': join('US')}, row=tuple
            ) == ('U', 'S')

            await db.execute('CREATE TEMP TABLE letters(i int, d int, id int)')
            await db.execute(
                insert('letters', {'i': 1, 'd': 2, 'id': 12}, columns=('id',))
            )
            assert await db.fetch_one('SELECT * FROM letters', row=tuple) == (
                None,
                None,
                12,
            )

    asyncio.run(run())


def test_composed_insert_cannot_be_rebound() -> None:
    statement = insert('station', {'name': 'Harbour'})
    with pytest.raises(TypeError, match='composed'):
        statement.bind({'name': 'Airport'})


def test_values_record_shapes(postgres: Postgres) -> None:
    class Rename(NamedTuple):
        new: str
        old: str

    class ReverseIteration(Rename):
        def __iter__(self) -> Iterator[str]:
            return reversed(self)

    async def run() -> None:
        async with postgres.connect() as db:
            rename = Rename('Airport', 'Harbour')
            changes = values(
                iter([rename, tuple(rename), {'new': 'Station', 'old': 'Pier'}]),
                columns={'old': 'text', 'new': 'text'},
                alias='v',
            )
            assert await db.fetch_all(
                'SELECT * FROM $changes ORDER BY old', {'changes': changes}, row=tuple
            ) == [('Airport', 'Harbour'), ('Harbour', 'Airport'), ('Pier', 'Station')]
            with pytest.raises(KeyError, match='missing'):
                values([rename], columns={'missing': 'text', 'new': 'text'}, alias='v')
            reversed_row = values(
                [ReverseIteration('Airport', 'Harbour')],
                columns={'old': 'text', 'new': 'text'},
                alias='v',
            )
            assert await db.fetch_one(
                'SELECT * FROM $v', {'v': reversed_row}, row=tuple
            ) == ('Harbour', 'Airport')
            codes = values([('US',)], columns={'code': 'text'}, alias='v')
            assert await db.fetch_one(
                'SELECT code, $items::bytea FROM $codes',
                {'codes': codes, 'items': join(iter([b'US']))},
                row=tuple,
            ) == ('US', b'US')

    asyncio.run(run())


def test_mapping_bindings_read_values_by_key(postgres: Postgres) -> None:
    class Quantities(dict[str, int]):
        def __getitem__(self, key: str) -> int:
            return super().__getitem__(key) // 100

    async def run() -> None:
        params = Quantities(a=100, b=200)
        sql: LiteralString = 'SELECT $a::int, $b::int'
        captured = Query(sql, params)
        merged = Query(sql, {'a': 9, 'b': 9}).bind(params)
        async with postgres.connect() as db:
            assert await db.fetch_one(sql, params, row=tuple) == (1, 2)
            await db.execute('CREATE TEMP TABLE stock(a int, b int)')
            await db.execute('INSERT INTO stock DEFAULT VALUES')
            await db.execute('UPDATE stock SET $cols', {'cols': assignments(params)})
            predicate = and_(params)
            params.clear()
            for query in (captured, merged):
                assert await db.fetch_one(query, row=tuple) == (1, 2)
            assert await db.fetch_one(
                'SELECT * FROM stock WHERE $p', {'p': predicate}, row=tuple
            ) == (1, 2)

    asyncio.run(run())


def test_custom_literal_uses_type_input_not_sql(postgres: Postgres) -> None:
    from gres import Codec

    calls = []

    def encode(value: str) -> bytes:
        calls.append(value)
        return (value + "'\\q").encode()

    write = Codec(Identifier('pg_catalog', 'text'), str, format='text', encode=encode)
    binary = Codec(
        Identifier('pg_catalog', 'text'), str, format='binary', encode=encode
    )

    async def run() -> None:
        async with postgres.connect() as conn:
            q = 'SELECT $v AS a,$w AS b'
            values = {
                'v': Literal('hello', type='text'),
                'w': Literal(['NULL', None, 'b,c'], type='text[]'),
            }
            assert await conn.fetch_one(q, values, row=tuple, adapters=(write,)) == (
                "hello'\\q",
                ["NULL'\\q", None, "b,c'\\q"],
            )
            assert calls == ['hello', 'NULL', 'b,c']
            with pytest.raises(errors.EncodingError, match='text encoder'):
                await conn.fetch_one(q, values, adapters=(binary,))
            assert calls == ['hello', 'NULL', 'b,c']
            assert await conn.fetch_one(
                'SELECT $v',
                {'v': Literal(None, type='text')},
                row=tuple,
                adapters=(binary,),
            ) == (None,)

    asyncio.run(run())


def test_finite_writes(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE notes(id int PRIMARY KEY, label text, visible bool)'
            )
            writes = insert(
                'notes',
                (
                    record
                    for record in [
                        {'id': 1, 'label': 'original', 'visible': True},
                        {'visible': False, 'id': 2, 'label': 'original'},
                        {'label': None, 'id': 3, 'visible': True},
                    ]
                ),
            )
            assert (await db.execute(writes)).row_count == 3
            restriction = and_(
                or_({'label': 'original'}, {'label': None}), {'visible': True}
            )
            assert (
                await db.execute(
                    'UPDATE notes SET $set WHERE $predicate',
                    {
                        'set': assignments({'label': 'selected'}),
                        'predicate': restriction,
                    },
                )
            ).row_count == 2
            update = Query(
                'UPDATE notes SET label=v.label FROM $input WHERE notes.id=v.id'
            )
            assert (
                await db.execute(
                    update,
                    {
                        'input': values(
                            [(1, 'updated')],
                            columns={'id': 'integer', 'label': 'text'},
                            alias='v',
                        )
                    },
                )
            ).row_count == 1
            assert (
                await db.execute(
                    update,
                    {
                        'input': values(
                            [], columns={'id': 'integer', 'label': 'text'}, alias='v'
                        )
                    },
                )
            ).row_count == 0
            assert await db.fetch_all(
                'SELECT $cols FROM notes ORDER BY id',
                {'cols': join([Identifier('id'), Identifier('label')])},
                row=tuple,
            ) == [(1, 'updated'), (2, 'original'), (3, 'selected')]
            with pytest.raises(errors.QueryShapeError) as bad:
                await db.execute(
                    update,
                    {
                        'input': values(
                            [(2, 'wrong')],
                            columns={
                                'id': Query('$t', {'t': 'integer'}),
                                'label': 'text',
                            },
                            alias='v',
                        )
                    },
                )
            assert bad.value.dispatch_state == 'not_sent'

    asyncio.run(run())


def test_literal_domain_admission(postgres: Postgres) -> None:
    from decimal import Decimal

    from gres import PgValue, scalar

    async def run() -> None:
        async with postgres.connect() as db, db.transaction() as tx:
            await tx.execute(
                "CREATE DOMAIN pg_temp.doc AS jsonb CHECK (jsonb_typeof(VALUE)='object'); CREATE DOMAIN pg_temp.payload AS bytea; CREATE TEMP TABLE docs(j pg_temp.doc, b pg_temp.payload, n numeric(4,2))"
            )
            await tx.execute(
                "CREATE DOMAIN public.literal_label AS text CHECK (VALUE <> '')"
            )
            label = Identifier('public', 'literal_label')
            message = "owner's \\source; -- still text"
            opaque = PgValue(message, type=label)
            assert await tx.fetch_one(
                'SELECT $a, $b',
                {
                    'a': Literal(opaque),
                    'b': Literal(opaque, type='public.literal_label'),
                },
                row=tuple,
            ) == (message, message)
            for invalid in (
                Literal(opaque, type='text'),
                Literal(PgValue(b'raw', type=label)),
            ):
                with pytest.raises(errors.EncodingError) as rejected:
                    await tx.execute(
                        'INSERT INTO docs DEFAULT VALUES RETURNING $invalid',
                        {'invalid': invalid},
                    )
                assert rejected.value.dispatch_state == 'not_sent'
            value = {"quote's key": ['\\', None, 12]}
            insert_one = Query(
                'INSERT INTO docs VALUES ($j, $b, $n)',
                {
                    'j': Literal(value, type=Identifier('pg_temp', 'doc')),
                    'b': Literal(memoryview(b'abcdef')[::-2], type='pg_temp.payload'),
                    'n': Literal(Decimal('1.257'), type='numeric(4,2)'),
                },
            )
            assert (await tx.execute(insert_one)).row_count == 1
            assert await tx.fetch_one('SELECT j,b,n FROM docs', row=tuple) == (
                value,
                b'fdb',
                Decimal('1.26'),
            )
            with pytest.raises(errors.EncodingError) as wrong:
                await tx.execute(
                    'INSERT INTO docs(b) VALUES ($b)',
                    {'b': Literal(b'abc', type='integer')},
                )
            assert wrong.value.dispatch_state == 'not_sent'
            assert await tx.fetch_one('SELECT count(*) FROM docs', row=scalar(int)) == 1
            async with tx.stream(
                'SELECT $j::jsonb AS doc FROM generate_series(1,$count)',
                {
                    'j': Literal(value, type='pg_temp.doc -- keep original type'),
                    'count': 2,
                },
                row=tuple,
            ) as stream:
                assert [r async for r in stream] == [(value,), (value,)]

    asyncio.run(run())


def test_array_literals_preserve_bounds_and_null_meaning(postgres: Postgres) -> None:
    from gres import Array, Decoding

    async def run() -> None:
        async with postgres.connect() as db, db.transaction() as tx:
            await tx.execute(
                'CREATE DOMAIN pg_temp.grid AS text[] CHECK (array_lower(VALUE,1)=0)'
            )
            (version,) = await tx.fetch_one('SHOW server_version_num', row=tuple[str])
            if int(version) < 190000:
                await tx.execute('SET LOCAL standard_conforming_strings=off')
            grid = Array(
                ['NULL', None, 'a"b', r"c'\d"],
                dimensions=(2, 2),
                lower_bounds=(0, -3),
            )
            await tx.execute(
                'CREATE TEMP TABLE grids(a pg_temp.grid DEFAULT $v)',
                {'v': Literal(grid, type='pg_temp.grid')},
            )
            await tx.execute('INSERT INTO grids DEFAULT VALUES')
            assert await tx.fetch_one(
                'SELECT a FROM grids', row=tuple, decoding=Decoding(arrays='exact')
            ) == (grid,)
            assert await tx.fetch_one(
                'SELECT cardinality($v)',
                {'v': Literal(['(2,2),(1,1)', '(4,4),(3,3)'], type='box[]')},
                row=tuple,
            ) == (2,)
            assert await tx.fetch_one(
                'SELECT $v',
                {'v': Literal([[b'\x00\xff', None], [b'', b'x']], type='bytea[]')},
                row=tuple,
            ) == ([[b'\x00\xff', None], [b'', b'x']],)
            if await tx.fetch_one(
                "SELECT current_setting('array_nulls',true) IS NOT NULL", row=tuple
            ) == (True,):
                await tx.execute('SET LOCAL array_nulls=off')
                with pytest.raises(
                    errors.EncodingError, match='array_nulls'
                ) as failure:
                    await tx.execute(
                        'INSERT INTO grids VALUES ($v)',
                        {'v': Literal(grid, type='pg_temp.grid')},
                    )
                assert failure.value.dispatch_state == 'not_sent'
                assert await tx.fetch_one(
                    'SELECT $v, $b::text[]',
                    {'v': Literal(['NULL'], type='text[]'), 'b': [None]},
                    row=tuple,
                ) == (['NULL'], [None])
                assert await tx.fetch_one('SELECT count(*) FROM grids', row=tuple) == (
                    1,
                )

        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE received(a int[]); CREATE PROCEDURE pg_temp.save_array(int[]) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO received VALUES ($1); COMMIT; END $$'
            )
            assert (
                await db.execute(
                    'CALL pg_temp.save_array($v)',
                    {'v': Literal([42, None], type='int[]')},
                )
            ).tag == 'CALL'
            assert await db.fetch_one('SELECT a FROM received', row=tuple) == (
                [42, None],
            )

    asyncio.run(run())


def test_descriptor_dependent_command_has_one_execution_namespace(
    postgres: Postgres,
) -> None:
    from gres import PgValue

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA literal_a; CREATE SCHEMA literal_b; CREATE DOMAIN literal_a.label AS text; CREATE DOMAIN literal_b.label AS text; SET search_path=literal_a; CREATE TEMP TABLE audit(t regtype)'
            )
            labelled = Literal(
                PgValue('hello', type=Identifier('literal_a', 'label')), type='label'
            )
            with pytest.raises(errors.ServerError) as rejected:
                await db.execute(
                    'SET search_path=literal_b; INSERT INTO audit SELECT pg_typeof($v)',
                    {'v': labelled},
                )
            assert (
                rejected.value.sqlstate == '42601'
                and rejected.value.dispatch_state == 'not_sent'
            )
            assert await db.fetch_one(
                'SELECT current_schema(), count(*) FROM audit', row=tuple
            ) == ('literal_a', 0)
            await db.execute(
                'CREATE PROCEDURE literal_a.record(label) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit SELECT pg_typeof($1); COMMIT; END $$'
            )
            assert (
                await db.execute('CALL literal_a.record($v)', {'v': labelled})
            ).tag == 'CALL'
            assert await db.fetch_one(
                "SELECT t='literal_a.label'::regtype FROM audit", row=tuple
            ) == (True,)

    asyncio.run(run())


def test_literal_admission(postgres: Postgres) -> None:
    class NeverFormat:
        def __str__(self) -> str:
            raise AssertionError('arbitrary objects must not format SQL')

    class Integer(int):
        def __repr__(self) -> str:
            raise AssertionError('a numeric subclass must not supply SQL')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'SET statement_timeout = $ms', {'ms': Literal(Integer(1250))}
            )
            assert await db.fetch_one(
                "SELECT current_setting('statement_timeout')", row=tuple
            ) == ('1250ms',)
            text = "café's path\\folder; $n -- ordinary data"
            (version,) = await db.fetch_one('SHOW server_version_num', row=tuple[str])
            for mode in ('on', 'off') if int(version) < 190000 else ('on',):
                await db.execute(
                    'SET standard_conforming_strings = $setting',
                    {'setting': Literal(mode)},
                )
                row = await db.fetch_one(
                    'SELECT $text::text, $f, $b, $id, $absent, $positive, $nan',
                    {
                        'text': Literal(text),
                        'f': Literal(-0.0),
                        'b': Literal(b'\x00\xff'),
                        'id': Literal('42', type=Identifier('pg_catalog', 'int4')),
                        'absent': Literal(None, type='text'),
                        'positive': Literal(float('inf')),
                        'nan': Literal(float('nan')),
                    },
                    row=tuple[str, float, bytes, int, None, float, float],
                )
                assert row[0] == text and math.copysign(1, row[1]) == -1 and row[1] == 0
                assert row[2:6] == (b'\x00\xff', 42, None, float('inf')) and math.isnan(
                    row[6]
                )
            data = bytearray(b'abcde')
            with memoryview(data)[::-2] as view:
                literal = Literal(view)
                data[-1] = 0xFF
                assert await db.fetch_one(
                    'SELECT $a, $b::bytea', {'a': literal, 'b': view}, row=tuple
                ) == (b'\xffca', b'\xffca')
            await db.execute('CREATE TEMP TABLE literal_writes(n text)')
            for value in (NeverFormat(), 'bad\0text', memoryview(b'1234').cast('I')):
                with pytest.raises(errors.EncodingError) as refused:
                    await db.execute(
                        'INSERT INTO literal_writes VALUES ($value)',
                        {'value': Literal(value)},
                    )
                assert refused.value.dispatch_state == 'not_sent'
            assert await db.fetch_one(
                'SELECT count(*) FROM literal_writes', row=tuple
            ) == (0,)

    asyncio.run(run())


def test_large_text_and_bytea_literals(postgres: Postgres) -> None:
    text = "café's path\\folder 🚲" * 16_384
    payload = bytes(range(256)) * 2048

    async def run() -> None:
        async with postgres.connect() as db:
            with memoryview(payload)[::-1] as view:
                assert await db.fetch_one(
                    'SELECT $text, $raw, $view',
                    {
                        'text': Literal(text),
                        'raw': Literal(payload),
                        'view': Literal(view),
                    },
                    row=tuple[str, bytes, bytes],
                ) == (text, payload, payload[::-1])
            with pytest.raises(errors.EncodingError, match='cannot contain NUL'):
                await db.fetch_one('SELECT $text', {'text': Literal(text + '\0')})

    asyncio.run(run())
