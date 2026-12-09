"""Parameter binding, captured queries and typed row projection."""

from __future__ import annotations

import asyncio
import json
import math
import re
from dataclasses import InitVar
from decimal import Decimal, InvalidOperation, localcontext
from typing import (
    TYPE_CHECKING,
    Annotated,
    Literal,
    LiteralString,
    NewType,
    assert_type,
)

import pytest
from gres import INHERIT, Decoding, Executor, errors, raw_sql, scalar

if TYPE_CHECKING:
    from conftest import Postgres


def test_text_bindings(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one(
                "SELECT $n::int + $n, '$n'::text, $tag$$n$tag$::text /* outer /* $ */ $1 */",
                {'n': 21, 'unused': object()},
                row=tuple,
            ) == (42, '$n', '$n')
            async with db.stream(
                'SELECT $2::text, $1::int, $2', (7, 'east'), row=tuple
            ) as rows:
                assert [row async for row in rows] == [('east', 7, 'east')]
            # A supplied value that no placeholder reads is almost always a mistake.
            with pytest.raises(errors.EncodingError) as unread:
                await db.fetch_one('SELECT $3::text, $1::int', (7, object(), 'east'))
            assert str(unread.value) == '$2: supplied but the SQL does not reference it'
            assert unread.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.EncodingError, match='bare'):
                await db.fetch_one('SELECT $::int', (1,))
            async with db.stream_arrow(
                'SELECT $1::int + $2::int AS total', (8, 13)
            ) as stream:
                assert (await anext(stream)).column(0).to_pylist() == [21]
            # PostgreSQL 19 removed non-standard string literals. Explicit E-strings
            # still admit escaped quotes in either server mode.
            assert await db.fetch_one(
                r"SELECT E'it\'s $quoted'::text, $n::int", {'n': 9}, row=tuple
            ) == ("it's $quoted", 9)
            if await db.fetch_one('SHOW server_version_num', row=scalar(int)) < 190000:
                async with db.transaction() as tx:
                    await tx.execute('SET LOCAL standard_conforming_strings=off')
                    assert await tx.fetch_one(
                        r"SELECT 'it\'s $quoted'::text, $n::int", {'n': 9}, row=tuple
                    ) == ("it's $quoted", 9)
                    await tx.rollback()
            assert await db.fetch_one(
                r"SELECT 'directory\'::text, $n::int", {'n': 10}, row=tuple
            ) == ('directory\\', 10)
            await db.execute('CREATE TEMP TABLE binds(n int)')
            await db.execute('INSERT INTO binds VALUES ($n)', {'n': 1})
            with pytest.raises(errors.EncodingError) as missing:
                await db.execute(
                    'INSERT INTO binds VALUES ($missing)', {'unused': 'private-canary'}
                )
            assert missing.value.phase == 'bind'
            assert missing.value.parameter_name == 'missing'
            assert missing.value.dispatch_state == 'not_sent'
            assert 'private-canary' not in str(missing.value)
            with pytest.raises(errors.EncodingError) as absent:
                await db.execute('INSERT INTO binds VALUES ($3)', (42,))
            assert absent.value.parameter_position == 3
            assert absent.value.parameter_name is None
            with pytest.raises(errors.EncodingError) as bad:
                await db.execute(
                    'INSERT INTO binds SELECT $3 WHERE $1::int < $2::int',
                    (10, 20, object()),
                )
            assert bad.value.phase == 'encode'
            assert bad.value.parameter_position == 3
            assert bad.value.python_type is object
            async with db.transaction() as tx:
                with pytest.raises(errors.EncodingError) as batch:
                    await tx.execute_many(
                        'INSERT INTO binds VALUES ($account)', [{'account': object()}]
                    )
            assert batch.value.parameter_name == 'account'
            assert batch.value.dispatch_state == 'not_sent'
            assert await db.fetch_all('SELECT n FROM binds', row=scalar(int)) == [1]

    asyncio.run(run())


def test_unbound_raw_sql_reuses_call_time_bindings(postgres: Postgres) -> None:
    read = raw_sql('SELECT $1::int AS value')
    named = raw_sql('SELECT $value::int AS value')
    insert = raw_sql('INSERT INTO raw_sql_bindings VALUES ($1)')

    class Default(dict[str, int]):
        def __missing__(self, _name: str) -> int:
            return 99

    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one(read, (7,), row=scalar(int)) == 7
            assert await db.fetch_one(read, [8], row=scalar(int)) == 8
            assert await db.fetch_one(named, {'value': 9}, row=scalar(int)) == 9
            async with db.stream(read, (10,), row=scalar(int)) as rows:
                assert [value async for value in rows] == [10]
            async with db.stream_arrow(named, {'value': 11}) as arrow:
                assert (await anext(arrow)).column(0).to_pylist() == [11]
            async with db.prepare(read, row=scalar(int)) as prepared:
                assert await prepared.fetch_one((12,)) == 12
            await db.execute('CREATE TEMP TABLE raw_sql_bindings (value int)')
            await db.execute(insert, (13,))
            await db.execute_many(insert, [(14,), (15,)])
            assert await db.fetch_all(
                'SELECT value FROM raw_sql_bindings ORDER BY value', row=scalar(int)
            ) == [13, 14, 15]

            with pytest.raises(errors.EncodingError, match='does not reference'):
                await db.fetch_one(read, (7, 8))
            # Query binding normalizes custom mappings before consulting SQL slots.
            with pytest.raises(errors.EncodingError) as missing:
                await db.fetch_one(named, Default(other=1))
            assert missing.value.parameter_name == 'value'
            with pytest.raises(errors.EncodingError):
                await db.fetch_one(read)

    asyncio.run(run())


def test_query_binding_scopes(postgres: Postgres) -> None:
    from gres import Identifier, Query

    async def run() -> None:
        first = Query('$id::int', {'id': 7})
        second = first.bind({'id': 9})
        select = Query(
            'SELECT $a AS $label, $b AS b, $a AS c',
            {
                'a': first,
                'b': second,
                'label': Identifier('left.value'),
            },
        )
        async with postgres.connect() as db:
            assert await db.fetch_one(select) == {'left.value': 7, 'b': 9, 'c': 7}
            assert await db.fetch_one(select, {'a': second}, row=tuple) == (9, 9, 9)
            assert await db.fetch_one(select, row=tuple) == (7, 9, 7)

    asyncio.run(run())


def test_positional_projection_errors_use_sql_column_labels(postgres: Postgres) -> None:
    from gres import Codec, Identifier

    marker = errors.DecodingError('application decoder error')

    def reject(_: memoryview) -> str:
        raise marker

    codec = Codec(Identifier('pg_catalog', 'int4'), str, format='binary', decode=reject)

    async def run() -> None:
        async with postgres.connect() as db:
            sql = 'SELECT 1 AS "xé", 2 AS "xé"'
            with pytest.raises(errors.DecodingError) as caught:
                await db.fetch_one(sql, row=tuple, column_adapters={1: codec})
            assert caught.value is marker
            assert (marker.phase, marker.column_index, marker.column_name) == (
                'decode',
                1,
                'xé',
            )

            async with db.stream(
                'SELECT n AS "ñ" FROM generate_series(1, 257) AS n', row=scalar(str)
            ) as rows:
                with pytest.raises(errors.DecodingError) as wrong_type:
                    await anext(rows)
                assert (
                    wrong_type.value.phase,
                    wrong_type.value.column_index,
                    wrong_type.value.column_name,
                ) == ('decode', 0, 'ñ')
                # The caller can continue after a factory/converter rejects one row.
                with pytest.raises(errors.DecodingError) as next_error:
                    await anext(rows)
                assert next_error.value.column_name == 'ñ'

            with pytest.raises(errors.DecodingError) as scalar_error:
                await db.fetch_one('SELECT NULL::int AS "ø"', row=scalar(int))
            assert (
                scalar_error.value.column_index,
                scalar_error.value.column_name,
            ) == (0, 'ø')

    asyncio.run(run())


def test_captured_queries(postgres: Postgres) -> None:
    templates = pytest.importorskip(
        'string.templatelib', reason='native templates require CPython 3.14+'
    )
    Template, Interpolation = templates.Template, templates.Interpolation

    from gres import Query

    async def run() -> None:
        captured = Template(
            '(', Interpolation(20, 'n'), '::int + ', Interpolation(1, 'm'), '::int)'
        )
        combined = Query(
            Template(
                'SELECT ',
                Interpolation(captured, 'expr'),
                ' + ',
                Interpolation(captured, 'expr'),
            )
        )
        with pytest.raises(TypeError, match='template'):
            combined.bind({'expr': 0})
        async with postgres.connect() as db:
            with pytest.raises(TypeError, match='template'):
                await db.fetch_one(combined, (0,))
            assert await db.fetch_one(combined, row=scalar(int)) == 42
            assert (
                await db.fetch_one(
                    Template(
                        'SELECT ',
                        Interpolation('an ordinary string', 'label'),
                        '::text',
                    ),
                    row=scalar(str),
                )
                == 'an ordinary string'
            )
            for bad in (
                Template("SELECT '", Interpolation(1, 'v'), "'"),
                Template('SELECT 1 -- ', Interpolation(2, 'v')),
                Template('SELECT ', Interpolation(2, 'v'), '0'),
            ):
                with pytest.raises(errors.EncodingError):
                    await db.fetch_one(bad)

    asyncio.run(run())


def test_parameter_type_after_column_widening(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db, postgres.connect() as migrator:
            await migrator.execute('CREATE TABLE widened_input(v integer)')
            try:
                sql = 'INSERT INTO widened_input VALUES ($1) RETURNING 1 AS inserted'
                assert await db.fetch_one(sql, (1,)) == {'inserted': 1}
                await migrator.execute('ALTER TABLE widened_input ALTER v TYPE bigint')
                assert await db.fetch_one(sql, (2**40,)) == {'inserted': 1}
                assert await db.fetch_all(
                    'SELECT v FROM widened_input ORDER BY v', row=tuple
                ) == [(1,), (2**40,)]
            finally:
                await migrator.execute('DROP TABLE widened_input')

    asyncio.run(run())


def test_parameterized_rows(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            text = "Joe's $3; --"
            blob = b'\x00\xff'
            assert await db.fetch_one(
                'SELECT $1::text AS name, $2::bytea AS payload, $3::int2 AS count, $4::boolean AS active, $5::int8 AS absent',
                (text, blob, 31, False, None),
            ) == {
                'name': text,
                'payload': blob,
                'count': 31,
                'active': False,
                'absent': None,
            }
            assert await db.fetch_all(
                'SELECT n,n FROM generate_series(1,3) AS n ORDER BY n', row=tuple
            ) == [(1, 1), (2, 2), (3, 3)]
            assert await db.fetch_optional('SELECT 1 WHERE false') is None
            with pytest.raises(errors.CardinalityError):
                await db.fetch_one('SELECT 1 WHERE false')
            with pytest.raises(errors.CardinalityError):
                await db.fetch_optional('SELECT n FROM generate_series(1,8) AS n')
            await db.execute('CREATE TEMP TABLE attempts(n int2)')
            with pytest.raises(errors.QueryShapeError):
                await db.fetch_one(
                    'INSERT INTO attempts VALUES (0) RETURNING n,n', row=scalar()
                )
            with pytest.raises(errors.DecodingError):
                await db.fetch_one('SELECT NULL::int', row=scalar(int))
            assert (
                await db.fetch_one('SELECT NULL::int', row=scalar(int | None)) is None
            )
            # Conversions are lossless: a boolean is not silently read as 1.
            with pytest.raises(errors.DecodingError):
                await db.fetch_one('SELECT true', row=scalar(int))

            def should_not_run(value: object) -> object:
                raise AssertionError(value)

            with pytest.raises(errors.CardinalityError):
                await db.fetch_one(
                    'SELECT n FROM generate_series(1,2) AS n',
                    row=scalar(should_not_run),
                )
            marker = ValueError('application factory error')

            def fail(value: object) -> object:
                assert value == 1
                raise marker

            with pytest.raises(ValueError, match='application factory error') as caught:
                await db.fetch_one('SELECT 1', row=scalar(fail))
            assert caught.value is marker
            with pytest.raises(errors.EncodingError) as too_big:
                await db.fetch_one(
                    'INSERT INTO attempts VALUES ($1) RETURNING n', (40000,)
                )
            assert too_big.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.EncodingError) as beyond_bigint:
                await db.fetch_one('SELECT $1::int8', (2**63,))
            assert beyond_bigint.value.parameter_position == 1
            assert beyond_bigint.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.EncodingError) as surrogate:
                await db.fetch_one('SELECT $1::text', ('\ud800',))
            assert surrogate.value.parameter_position == 1
            assert surrogate.value.dispatch_state == 'not_sent'
            assert await db.fetch_one('SELECT $1::float8 AS v', (3,)) == {'v': 3.0}
            state = scalar(Literal['open', 'closed'] | None)
            assert await db.fetch_one("SELECT 'open'", row=state) == 'open'
            assert await db.fetch_one('SELECT NULL::text', row=state) is None
            with pytest.raises(errors.DecodingError, match='Literal scalar target'):
                await db.fetch_one("SELECT 'lost'", row=state)
            # Membership applies to the converted value too, not only matching wire types.
            only_one = scalar(Literal[1])
            assert await db.fetch_one("SELECT '1'::text", row=only_one) == 1
            with pytest.raises(errors.DecodingError, match='Literal scalar target'):
                await db.fetch_one("SELECT '2'::text", row=only_one)
            assert await db.fetch_one('SELECT 1', timeout=INHERIT) == {'?column?': 1}
            with pytest.raises(
                errors.EncodingError,
                match=r'^\$1: integer is not exactly representable',
            ):
                await db.fetch_one('SELECT $1::float8', (2**53 + 1,))
            with pytest.raises(
                errors.EncodingError,
                match=r'^\$n: integer parameter requires a whole number$',
            ):
                await db.fetch_one('SELECT $n::int4', {'n': 3.5})
            # Codec-checked values carry the same placeholder lead as wire mismatches.
            with pytest.raises(
                errors.EncodingError,
                match=r'^\$2: uuid parameter requires uuid\.UUID, str or 16 bytes$',
            ) as mismatch:
                await db.fetch_one('SELECT $1::int4, $2::uuid', (1, [1]))
            assert mismatch.value.parameter_position == 2
            assert mismatch.value.python_type is list
            with pytest.raises(errors.UnsupportedTypeError) as unsupported:
                await db.fetch_one(
                    'INSERT INTO attempts VALUES (1) RETURNING n::numeric::money',
                    decoding=Decoding(unknown='error'),
                )
            assert unsupported.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.QueryShapeError):
                await db.fetch_one('INSERT INTO attempts VALUES (1) RETURNING n,n')
            assert await db.fetch_one('SELECT count(*) AS count FROM attempts') == {
                'count': 0
            }
            assert (
                await db.execute(
                    'INSERT INTO attempts VALUES ($1) RETURNING n::numeric::money', (5,)
                )
            ).tag == 'INSERT 0 1'

            with pytest.raises(errors.ServerError):
                await db.fetch_all('SELECT 1; SELECT 2')
            assert await db.fetch_one(
                'INSERT INTO attempts VALUES ($1) RETURNING n', (-128,)
            ) == {'n': -128}

    asyncio.run(run())


def test_typed_projection(postgres: Postgres) -> None:
    async def answer(executor: Executor) -> int:
        return await executor.fetch_one('SELECT 42', row=scalar(int))

    async def run() -> None:
        async with postgres.connect() as db:
            assert await answer(db) == 42
            async with db.transaction() as tx, tx.transaction() as savepoint:
                assert await answer(savepoint) == 42
            pair = await db.fetch_one(
                "SELECT 42, 'Ada'::text", None, row=tuple[int, str]
            )
            assert_type(pair, tuple[int, str])
            assert pair == (42, 'Ada')

    asyncio.run(run())


UserId = NewType('UserId', int)


def test_eager_rows_preserve_mixed_payloads(postgres: Postgres) -> None:
    async def run() -> None:
        document = b'x' * (2 * 1024 * 1024)
        async with postgres.connect() as db:
            rows = await db.fetch_all(
                'SELECT i, CASE WHEN i=3900 THEN $1::bytea WHEN i%7<>0 THEN int4send(i) END, '
                'ARRAY[i,NULL,-i] FROM generate_series(1,10000)i ORDER BY i',
                (document,),
                row=tuple,
            )
            assert len(rows) == 10000
            for i, row in enumerate(rows, 1):
                payload = (
                    document if i == 3900 else i.to_bytes(4, 'big') if i % 7 else None
                )
                assert row == (i, payload, [i, None, -i])

    asyncio.run(run())


def test_eager_projection_yields_to_caller_loop(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            loop = asyncio.get_running_loop()
            other_task_ran = asyncio.Event()

            def construct(n: int) -> int:
                if n == 1:
                    loop.call_soon(other_task_ran.set)
                if n == 10000:
                    assert other_task_ran.is_set()
                return n

            result = await db.fetch_all(
                'SELECT n FROM generate_series(1,10000) n', row=construct
            )
            assert result == list(range(1, 10001))

    asyncio.run(run())


@pytest.mark.parametrize(
    ('expression', 'source_type'),
    [
        ('9007199254740993::int8', int),
        ('1e500::numeric', Decimal),
        ('1e-500::numeric', Decimal),
        ('0.123456789012345678901234567890::numeric', Decimal),
        ('1.0000000000000001::numeric', Decimal),
        ("'9007199254740993'::text", str),
        ('1.23456789012345e-310::numeric', Decimal),
        ("'0.123456789012345678901234567890'::text", str),
    ],
)
def test_scalar_float_rejects_loss(
    postgres: Postgres, expression: str, source_type: type[object]
) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            with pytest.raises(errors.DecodingError, match='without loss') as caught:
                await db.fetch_one(
                    raw_sql(f'SELECT {expression} AS reading'), row=scalar(float)
                )
            error = caught.value
            assert (error.column_index, error.column_name) == (0, 'reading')
            assert error.phase == 'decode'
            assert error.python_type is source_type
            assert error.dispatch_state == 'possibly_sent'

    asyncio.run(run())


def test_scalar_numeric_round_trips(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            assert (
                await db.fetch_one('SELECT 9007199254740994::int8', row=scalar(float))
                == 9007199254740994.0
            )
            assert (
                await db.fetch_one('SELECT 0.1000::numeric', row=scalar(float)) == 0.1
            )
            assert await db.fetch_one("SELECT '0.1000'::text", row=scalar(float)) == 0.1
            assert (
                await db.fetch_one(
                    'SELECT 1.23456789012345::numeric', row=scalar(float)
                )
                == 1.23456789012345
            )
            assert (
                await db.fetch_one(
                    'SELECT 1.234567890123456::numeric', row=scalar(float)
                )
                == 1.234567890123456
            )
            assert (
                await db.fetch_one(
                    'SELECT 1.0000000000000002::numeric', row=scalar(float)
                )
                == 1.0000000000000002
            )
            assert (
                await db.fetch_one(
                    "SELECT '1.23456789012345e-20'::text", row=scalar(float)
                )
                == 1.23456789012345e-20
            )
            assert await db.fetch_one(
                'SELECT 0.1::float8', row=scalar(Decimal)
            ) == Decimal('0.1')
            assert await db.fetch_one(
                'SELECT 9007199254740993::int8', row=scalar(Decimal)
            ) == Decimal(9007199254740993)
            assert await db.fetch_one('SELECT 42.00::numeric', row=scalar(int)) == 42
            with pytest.raises(errors.DecodingError, match='without loss'):
                await db.fetch_one('SELECT 42.50::numeric', row=scalar(int))
            assert (
                await db.fetch_one("SELECT '-Infinity'::numeric", row=scalar(float))
                == -math.inf
            )
            assert await db.fetch_one(
                "SELECT 'Infinity'::float8", row=scalar(Decimal)
            ) == Decimal('Infinity')
            assert math.isnan(
                await db.fetch_one("SELECT 'NaN'::numeric", row=scalar(float))
            )
            assert (
                await db.fetch_one("SELECT 'NaN'::float8", row=scalar(Decimal))
            ).is_nan()
            with pytest.raises(errors.DecodingError, match='without loss'):
                await db.fetch_one("SELECT 'NaN'::numeric", row=scalar(int))

    asyncio.run(run())


def test_scalar_text_uses_client_spelling(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            assert (
                await db.fetch_one("SELECT ' \u0661_\u0662 '::text", row=scalar(int))
                == 12
            )
            with pytest.raises(errors.DecodingError) as caught:
                await db.fetch_one("SELECT '0x10'::text", row=scalar(int))
            assert caught.value.python_type is str
            assert await db.fetch_one("SELECT ' OFF '::text", row=scalar(bool)) is False
            with pytest.raises(errors.DecodingError, match='without loss'):
                await db.fetch_one("SELECT '2'::text", row=scalar(bool))
            assert await db.fetch_one(
                "SELECT '0.1000'::text", row=scalar(Decimal)
            ) == Decimal('0.1')
            with localcontext() as context:
                context.traps[InvalidOperation] = False
                with pytest.raises(errors.DecodingError):
                    await db.fetch_one(
                        "SELECT 'not a number'::text", row=scalar(Decimal)
                    )

    asyncio.run(run())


def test_scalar_error_names_decoded_json_null(postgres: Postgres) -> None:
    from gres import JsonDocument

    async def run() -> None:
        async with postgres.connect() as db:
            assert (
                await db.fetch_one("SELECT 'null'::jsonb IS NULL", row=scalar(bool))
                is False
            )
            with pytest.raises(errors.DecodingError, match='decoded None') as caught:
                await db.fetch_one("SELECT 'null'::jsonb AS payload", row=scalar(int))
            error = caught.value
            assert 'SQL NULL' not in str(error)
            assert (error.column_index, error.column_name) == (0, 'payload')
            assert error.phase == 'decode'
            assert error.python_type is type(None)
            assert error.dispatch_state == 'possibly_sent'
            document = await db.fetch_one(
                "SELECT 'null'::jsonb",
                row=scalar(JsonDocument),
                decoding=Decoding(json='document'),
            )
            assert document.text == 'null'

    asyncio.run(run())


def test_nominal_scalar(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            uid = await db.fetch_one("SELECT '42'::text", row=scalar(UserId))
            assert_type(uid, UserId)
            assert type(uid) is int and uid == 42
            with pytest.raises(errors.DecodingError, match='decoded None'):
                await db.fetch_one('SELECT NULL::int', row=scalar(UserId))
            nullable = await db.fetch_one(
                'SELECT NULL::int', row=scalar(Annotated[UserId | None, 'database id'])
            )
            assert_type(nullable, UserId | None)
            assert nullable is None

    asyncio.run(run())


def test_typed_rows_are_checked_against_the_result(postgres: Postgres) -> None:
    from dataclasses import dataclass
    from typing import NamedTuple, TypedDict

    class Station(TypedDict):
        id: int
        name: str

    class Pair(NamedTuple):
        id: int
        name: str = ''

    @dataclass
    class Record:
        id: int

    async def run() -> None:
        async with postgres.connect() as db:
            good: LiteralString = "SELECT 1 AS id, 'Harbour' AS name"
            assert await db.fetch_one(good, row=Station) == {'id': 1, 'name': 'Harbour'}
            assert await db.fetch_one(good, row=tuple[float, str | None]) == (
                1,
                'Harbour',
            )
            assert await db.fetch_one('SELECT 1 AS id', row=Pair) == Pair(1)
            cases: tuple[tuple[LiteralString, object, type[errors.Error], str], ...] = (
                (
                    good,
                    tuple[int],
                    errors.QueryShapeError,
                    '1 fields, but the query returns 2 columns',
                ),
                (
                    'SELECT 1 AS id',
                    Station,
                    errors.QueryShapeError,
                    'does not return: name',
                ),
                (
                    good,
                    Record,
                    errors.QueryShapeError,
                    "column 'name' is not a field of Record",
                ),
                (
                    "SELECT 'x' AS id",
                    Record,
                    errors.DecodingError,
                    "column 1 ('id') decodes to str",
                ),
                (
                    'SELECT true AS id',
                    Pair,
                    errors.DecodingError,
                    'decodes to bool, but the row type expects int',
                ),
                (
                    good,
                    dict[str, int],
                    errors.DecodingError,
                    "column 2 ('name') decodes to str",
                ),
            )
            for sql, row, error, message in cases:
                with pytest.raises(error, match=re.escape(message)) as failed:
                    await db.fetch_all(sql, row=row)
                # The result shape is known before execution, so nothing ran.
                assert failed.value.dispatch_state == 'not_sent'
            # A known-bad shape must not cost a committed write, whichever
            # method fetches it.
            await db.execute('CREATE TEMP TABLE written (id text)')
            inserting: LiteralString = "INSERT INTO written VALUES ('x') RETURNING id"
            for fetch in (db.fetch_one, db.fetch_optional, db.fetch_all):
                with pytest.raises(errors.DecodingError) as refused:
                    await fetch(inserting, row=Record)
                assert refused.value.dispatch_state == 'not_sent'
                assert refused.value.phase == 'describe'
                assert refused.value.column_name == 'id'
                assert refused.value.python_type is str
            assert (
                await db.fetch_one('SELECT count(*) FROM written', row=scalar(int)) == 0
            )
            # A warm statement whose result changes underneath it is checked again
            # before it runs, not executed on its new description.
            await db.execute('CREATE TEMP TABLE drift (id int)')
            drifting: LiteralString = "INSERT INTO drift VALUES ('1') RETURNING id"
            for _ in range(2):
                assert await db.fetch_one(drifting, row=Record) == Record(1)
            await db.execute('ALTER TABLE drift ALTER COLUMN id TYPE text')
            with pytest.raises(errors.DecodingError) as drifted:
                await db.fetch_one(drifting, row=Record)
            assert drifted.value.dispatch_state == 'not_sent'
            assert (
                await db.fetch_one('SELECT count(*) FROM drift', row=scalar(int)) == 2
            )
            # The check runs before a prepared statement is ever executed.
            with pytest.raises(errors.QueryShapeError):
                async with db.prepare(good, row=tuple[int]):
                    pass
            # A validated, cached statement is checked again once its result changes.
            await db.execute('CREATE TEMP TABLE harbour (id int, name text)')
            await db.execute("INSERT INTO harbour VALUES (1, 'Harbour')")
            cached: LiteralString = 'SELECT * FROM harbour'
            for _ in range(2):
                assert await db.fetch_one(cached, row=Station) == {
                    'id': 1,
                    'name': 'Harbour',
                }
            await db.execute('ALTER TABLE harbour RENAME COLUMN name TO label')
            with pytest.raises(errors.QueryShapeError, match="column 'label'"):
                await db.fetch_one(cached, row=Station)

    asyncio.run(run())


def test_cached_statements_bind_like_new_ones(postgres: Postgres) -> None:
    import datetime as dt
    from decimal import Decimal
    from uuid import UUID

    from gres import Identifier, PgValue

    key = UUID(int=7)
    # The naive value a timestamptz parameter rejects.
    naive = dt.datetime(2026, 1, 2, 3)  # ruff: ignore[call-datetime-without-tzinfo]
    cases: tuple[tuple[LiteralString, tuple[object, ...]], ...] = (
        ('SELECT $1::uuid = $2::uuid', (key, '00000000-0000-0000-0000-000000000007')),
        ('SELECT $1::uuid::text', (key.bytes,)),
        ('SELECT $1::timestamptz', (dt.datetime(2026, 1, 2, 3, tzinfo=dt.UTC),)),
        ('SELECT $1::date + 1', (dt.date(2026, 1, 2),)),
        ('SELECT $1::numeric * 2', (Decimal('1.25'),)),
        ('SELECT $1::jsonb', ({'a': [1, None]},)),
        ('SELECT $1::text[]', (('x', 'y'),)),
        (
            'SELECT $1::uuid',
            (PgValue(str(key), type=Identifier('pg_catalog', 'uuid')),),
        ),
        ('SELECT $1::timestamptz', (naive,)),
        ('SELECT $1::int', (True,)),
    )

    async def outcome(db: Executor, sql: LiteralString, params: tuple[object, ...]):
        try:
            return await db.fetch_one(sql, params, row=tuple)
        except errors.EncodingError as error:
            return type(error), str(error), error.dispatch_state

    async def run() -> None:
        async with postgres.connect() as db:
            # The second call reuses the cached statement and converts its values natively.
            for sql, params in cases:
                first = await outcome(db, sql, params)
                assert await outcome(db, sql, params) == first, sql

    asyncio.run(run())


def test_postgresql_19_types_and_statements(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            if await db.fetch_one('SHOW server_version_num', row=scalar(int)) < 190000:
                pytest.skip('requires PostgreSQL 19')
            database = await db.fetch_one(
                'SELECT oid FROM pg_database WHERE datname = current_database()',
                row=scalar(int),
            )
            # regdatabase is a registered-object type: a numeric OID in binary rows, a
            # symbolic name inside text-format containers.
            assert await db.fetch_one(
                'SELECT current_database()::regdatabase AS db,'
                ' ARRAY[current_database()::regdatabase] AS dbs,'
                " '18446744073709551615'::oid8 AS big, $1::oid8 AS bound",
                (2**63,),
            ) == {'db': database, 'dbs': [database], 'big': 2**64 - 1, 'bound': 2**63}
            async with db.copy_out(
                "COPY (SELECT 1 AS id, 'a' AS v) TO STDOUT (FORMAT json, FORCE_ARRAY)"
            ) as chunks:
                document = b''.join([chunk async for chunk in chunks])
            assert json.loads(document) == [{'id': 1, 'v': 'a'}]
            async with db.transaction():
                await db.execute(
                    'CREATE TEMP TABLE stations (id int PRIMARY KEY, name text)'
                    ' ON COMMIT DROP'
                )
                # An oid8 column admits the full unsigned 64-bit range from a Python int.
                await db.execute('CREATE TEMP TABLE handles (h oid8) ON COMMIT DROP')
                assert (
                    await db.fetch_one(
                        'INSERT INTO handles VALUES ($1) RETURNING h',
                        (2**64 - 1,),
                        row=scalar(int),
                    )
                    == 2**64 - 1
                )
                await db.execute("INSERT INTO stations VALUES (1, 'north')")
                # ON CONFLICT DO SELECT returns the existing row instead of nothing.
                assert await db.fetch_one(
                    'INSERT INTO stations VALUES ($1, $2)'
                    ' ON CONFLICT (id) DO SELECT RETURNING id, name',
                    (1, 'south'),
                ) == {'id': 1, 'name': 'north'}

    asyncio.run(run())


def test_typed_row_nulls_in_fetch_stream_and_prepared(postgres: Postgres) -> None:
    from dataclasses import dataclass
    from typing import NamedTuple, TypedDict

    @dataclass
    class RequiredField:
        id: int

    class Pair(NamedTuple):
        id: int

    class Mapping(TypedDict):
        id: int

    class OptionalField(TypedDict, total=False):
        id: int | None

    async def run() -> None:
        async with postgres.connect() as db:
            sql: LiteralString = 'SELECT NULL::int AS id'
            for row in (RequiredField, Pair, Mapping, tuple[int], dict[str, int]):
                with pytest.raises(errors.DecodingError, match='nonnullable') as err:
                    await db.fetch_one(sql, row=row)
                assert (
                    err.value.phase,
                    err.value.column_index,
                    err.value.column_name,
                ) == (
                    'decode',
                    0,
                    'id',
                )
            assert await db.fetch_one(sql, row=OptionalField) == {'id': None}
            assert (
                await db.fetch_optional('SELECT 1 AS id WHERE false', row=RequiredField)
                is None
            )
            assert await db.fetch_one(sql, row=tuple[None]) == (None,)
            assert await db.fetch_one('SELECT 1', row=scalar(lambda x: x)) == 1
            assert await db.fetch_one(sql, row=scalar(lambda x: x)) is None
            async with db.prepare(sql, row=RequiredField) as stmt:
                with pytest.raises(errors.DecodingError, match='nonnullable'):
                    await stmt.fetch_optional()
            async with db.stream(
                'SELECT CASE WHEN x = 2 THEN NULL ELSE x END AS id FROM generate_series(1,3) x',
                row=tuple[int],
            ) as rows:
                assert await anext(rows) == (1,)
                with pytest.raises(errors.DecodingError, match='nonnullable'):
                    await anext(rows)
                assert await anext(rows) == (3,)
            # The last row is in a compact eager page rather than the dense prefix.
            with pytest.raises(errors.DecodingError, match='nonnullable'):
                await db.fetch_all(
                    'SELECT CASE WHEN x = 257 THEN NULL ELSE x END AS id FROM generate_series(1,257) x',
                    row=dict[str, int],
                )
            assert await db.fetch_one(sql, row=tuple) == (None,)

    asyncio.run(run())


def test_typed_rows_use_the_selected_column_codec(postgres: Postgres) -> None:
    from datetime import date

    from gres import Adapter, Identifier, Infinity, JsonDocument, PgDate

    def as_text(value: int) -> str:
        return str(value)

    adapter = Adapter(Identifier('pg_catalog', 'int4'), str, decode=as_text)

    async def run() -> None:
        sql: LiteralString = "SELECT 1 AS id, TIMESTAMP '2024-01-01' AS a"
        async with postgres.connect(adapters=[adapter]) as db:
            with pytest.raises(
                errors.DecodingError, match='decodes to datetime'
            ) as err:
                await db.fetch_one(sql, row=tuple[str, int])
            assert err.value.dispatch_state == 'not_sent'
            assert err.value.column_name == 'a'
            assert await db.fetch_one('SELECT 1', row=tuple[str]) == ('1',)
            with pytest.raises(
                errors.DecodingError, match='does not match the row field type'
            ):
                await db.fetch_one('SELECT 1', row=tuple[int])
            with pytest.raises(errors.DecodingError, match='nonnullable'):
                async with db.prepare('SELECT NULL::int', row=tuple[str]) as stmt:
                    await stmt.fetch_one()
            assert await db.fetch_one("SELECT DATE '2024-01-01'", row=tuple[date]) == (
                date(2024, 1, 1),
            )
            exact = Decoding(temporal='exact')
            assert await db.fetch_one(
                "SELECT DATE 'infinity'",
                row=tuple[PgDate | Infinity],
                decoding=exact,
            ) == (Infinity.POSITIVE,)
            with pytest.raises(
                errors.DecodingError, match='does not match the row field type'
            ):
                await db.fetch_one(
                    "SELECT DATE 'infinity'", row=tuple[PgDate], decoding=exact
                )
            assert await db.fetch_one(
                "SELECT 'null'::jsonb", row=tuple[dict[str, object] | None]
            ) == (None,)
            with pytest.raises(errors.DecodingError, match='nonnullable'):
                await db.fetch_one("SELECT 'null'::jsonb", row=tuple[dict[str, object]])
            json: LiteralString = "SELECT '[]'::jsonb AS v"
            assert await db.fetch_one(json, row=tuple[list[object]]) == ([],)
            with pytest.raises(
                errors.DecodingError, match='does not match the row field type'
            ):
                await db.fetch_one(json, row=tuple[dict[str, object]])
            assert await db.fetch_one(
                json, row=tuple[JsonDocument], decoding=Decoding(json='document')
            ) == (JsonDocument('[]'),)

    asyncio.run(run())


def test_dataclass_projection_uses_keyword_constructor(postgres: Postgres) -> None:
    from dataclasses import dataclass, field

    @dataclass(kw_only=True)
    class Record:
        id: int
        start: InitVar[int]
        label: InitVar[str] = 'default'
        tags: list[str] = field(default_factory=list)
        context: tuple[int, str] = field(init=False)

        def __post_init__(self, start: int, label: str) -> None:
            self.context = (start, label)

    async def run() -> None:
        async with postgres.connect() as db:
            good = await db.fetch_one('SELECT 1 AS id, 2 AS start', row=Record)
            assert good.context == (2, 'default') and good.tags == []
            with pytest.raises(errors.QueryShapeError, match='does not return: start'):
                await db.fetch_one('SELECT 1 AS id', row=Record)
            with pytest.raises(errors.DecodingError, match='nonnullable'):
                await db.fetch_one('SELECT 1 AS id, NULL::int AS start', row=Record)

    asyncio.run(run())


def test_named_projection_preserves_constructor_keywords(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    from typing import NamedTuple

    class Location(NamedTuple):
        id: int
        label: str = 'default'

    calls: list[tuple[str, ...]] = []
    original = Location.__new__

    def override(cls: type[Location], **columns: object) -> Location:
        calls.append(tuple(columns))
        value, label = columns['id'], columns['label']
        assert isinstance(value, int) and isinstance(label, str)
        return original(cls, value + 100, label)

    class Custom:
        def __new__(cls, **columns: object) -> dict[str, object]:
            calls.append(tuple(columns))
            return columns

    def replace_after_first(cls: type[Location], **columns: object) -> Location:
        value, label = columns['id'], columns['label']
        assert isinstance(value, int) and isinstance(label, str)
        monkeypatch.setattr(Location, '__new__', staticmethod(override))
        return original(cls, value, label)

    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one('SELECT 7 AS id', row=Location) == Location(7)
            sql: LiteralString = "SELECT 'east' AS label, 7 AS id"
            assert await db.fetch_one(sql, row=Location) == Location(7, 'east')
            assert await db.fetch_one(sql, row=Custom) == {'label': 'east', 'id': 7}
            monkeypatch.setattr(Location, '__new__', staticmethod(override))
            assert await db.fetch_all(sql, row=Location) == [(107, 'east')]
            monkeypatch.setattr(Location, '__new__', staticmethod(replace_after_first))
            assert await db.fetch_all(
                "SELECT n AS id, 'north' AS label FROM generate_series(1,2) AS n ORDER BY n",
                row=Location,
            ) == [(1, 'north'), (102, 'north')]
        assert calls == [('label', 'id'), ('label', 'id'), ('id', 'label')]

    asyncio.run(run())


def test_query_rejects_template_with_explicit_params() -> None:
    import sys

    if sys.version_info >= (3, 14):
        from string.templatelib import Interpolation, Template

        from gres import Query

        tpl = Template('SELECT ', Interpolation(1, 'x'))
        with pytest.raises(TypeError, match='pass no separate params'):
            Query(tpl, (2,))  # type: ignore[call-overload]
    else:
        pytest.skip('PEP 750 templates require Python 3.14+')
