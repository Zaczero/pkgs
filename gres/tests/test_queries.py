"""Parameter binding, captured queries and typed row projection."""

from __future__ import annotations

import asyncio
import json
import re
from typing import (
    TYPE_CHECKING,
    Annotated,
    Literal,
    LiteralString,
    NewType,
    assert_type,
)

import pytest
from gres import INHERIT, Decoding, Executor, errors, scalar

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


def test_nominal_scalar(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            uid = await db.fetch_one("SELECT '42'::text", row=scalar(UserId))
            assert_type(uid, UserId)
            assert type(uid) is int and uid == 42
            with pytest.raises(errors.DecodingError, match='NULL'):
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
                assert failed.value.dispatch_state is not None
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
