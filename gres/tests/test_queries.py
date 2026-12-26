"""Parameter binding, captured queries and typed row projection."""

from __future__ import annotations

import asyncio
import json
import math
import re
import sys
from dataclasses import InitVar, dataclass
from datetime import time
from decimal import Decimal, FloatOperation, InvalidOperation, localcontext
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Generic,
    Literal,
    LiteralString,
    NewType,
    TypeVar,
    assert_type,
    get_overloads,
)

import pytest
from gres import INHERIT, Array, Connection, Decoding, Executor, errors, raw_sql, scalar

if sys.version_info >= (3, 12):
    from typing import TypeAliasType
else:
    from typing_extensions import TypeAliasType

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


def test_each_query_uses_all_its_positional_bindings(postgres: Postgres) -> None:
    from gres import Query

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE codes (code text)')
            sql: LiteralString = 'INSERT INTO codes VALUES ($1)'
            extra = Query('$1', ('U', 'S'))
            with pytest.raises(errors.EncodingError, match=r'\$2: supplied') as nested:
                await db.execute(sql, (extra,))
            assert nested.value.dispatch_state == 'not_sent'
            invalid = Query(sql, (Query("'US'"), 'unused'))
            with pytest.raises(errors.EncodingError, match=r'\$2: supplied'):
                async with db.prepare(invalid):
                    pytest.fail('prepared a query with an unused argument')
            with pytest.raises(errors.EncodingError, match=r'\$2: supplied'):
                await db.execute_many(invalid, [()])
            assert await db.fetch_all('SELECT * FROM codes') == []

            part = Query('$2::text || $1::text', ('S', 'U'))
            assert await db.fetch_one(
                'SELECT $1, $1, $2::int', (part, 42), row=tuple
            ) == ('US', 'US', 42)

    asyncio.run(run())


def test_repeated_placeholders_read_sql_structure_once(postgres: Postgres) -> None:
    from gres import Identifier, Query

    class Fragment(dict[str, object]):
        def __getitem__(self, key: str) -> object:
            return self.pop(key)

    async def run() -> None:
        async with postgres.connect() as db:
            args = Fragment(col=Identifier('a'), extra=Query('$1::int', (20,)))
            assert await db.fetch_one(
                'SELECT $col + $extra, $extra + $col FROM (VALUES (1)) t(a)',
                args,
                row=tuple,
            ) == (21, 21)

    asyncio.run(run())


def test_prepared_sql_structure_is_not_a_data_parameter(postgres: Postgres) -> None:
    from collections import defaultdict

    from gres import Identifier, Query

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE first_target(n int); CREATE TEMP TABLE second_target(n int)'
            )
            table = Identifier('first_target')
            other = Identifier('second_target')
            plan = Query('INSERT INTO $table VALUES ($n)', {'table': table, 'n': 1})
            async with db.prepare(plan) as write:
                await write.execute({'extra': 123})
                # Membership, not lookup: missing names don't invoke __missing__.
                args = defaultdict(int, n=2)
                await write.execute(args)
                assert 'table' not in args
                with pytest.raises(errors.EncodingError, match=r'\$table:') as fixed:
                    await write.execute({'table': other, 'n': 3})
                assert fixed.value.phase == 'bind'
                assert fixed.value.parameter_name == 'table'
                assert fixed.value.dispatch_state == 'not_sent'
            async with db.prepare(
                Query('INSERT INTO $t VALUES (4)', {'t': table})
            ) as literal:
                with pytest.raises(errors.EncodingError, match=r'\$t:'):
                    await literal.execute({'t': None})
            rows = [{'n': 5}, {'n': 6, 'table': other}]
            for batch in (rows, iter(rows)):
                with pytest.raises(errors.EncodingError, match=r'\$table:') as conflict:
                    await db.execute_many(plan, batch)
                assert conflict.value.batch_index == 1
            await db.execute(plan.bind({'table': other, 'n': 7}))
            assert await db.fetch_all(
                'SELECT n FROM first_target ORDER BY n', row=tuple
            ) == [(1,), (2,)]
            assert await db.fetch_all('SELECT n FROM second_target', row=tuple) == [
                (7,)
            ]

    asyncio.run(run())


def test_prepared_defaults_only_replace_missing_keys(postgres: Postgres) -> None:
    from gres import Query

    class FirstValue(dict[str, str]):
        def __getitem__(self, key: str) -> str:
            return super().__getitem__(key).split()[0]

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE stock(code text)')
            plan = Query('INSERT INTO stock VALUES ($code)', {'code': 'AA'})
            async with db.prepare(plan) as write:
                await write.execute(FirstValue())
                await write.execute(FirstValue(code='BB CC'))
                with pytest.raises(IndexError):
                    await write.execute(FirstValue(code=''))
            with pytest.raises(IndexError):
                await db.execute_many(plan, [FirstValue(code='')])
            assert await db.fetch_all(
                'SELECT code FROM stock ORDER BY code', row=tuple
            ) == [('AA',), ('BB',)]

    asyncio.run(run())


def test_prepared_positional_defaults_and_replacement(postgres: Postgres) -> None:
    from gres import Query

    async def run() -> None:
        async with postgres.connect() as db:
            sql: LiteralString = 'SELECT $2::int, $1::int, $2::int'
            async with db.prepare(Query(sql, (1, None)), row=tuple) as stmt:
                assert await stmt.fetch_one() == (None, 1, None)
                assert await stmt.fetch_one((3, 4)) == (4, 3, 4)
                with pytest.raises(errors.EncodingError, match=r'\$2: the SQL'):
                    await stmt.fetch_one((5,))
                assert await stmt.fetch_one(None) == (None, 1, None)
            async with db.prepare(Query(sql, (1,)), row=tuple) as partial:
                with pytest.raises(errors.EncodingError, match=r'\$2: the SQL'):
                    await partial.fetch_one()
                assert await partial.fetch_one([6, 7]) == (7, 6, 7)

            # SQL structure and the fragment's own parameters stay fixed. Only
            # the outer values are supplied, in $n order rather than wire order.
            await db.execute('CREATE TEMP TABLE triples (a int, b int, c int)')
            insert = Query(
                'INSERT INTO triples VALUES ($3, $1, $2)',
                (Query('$1::int', (10,)), 20, 30),
            )
            async with db.prepare(insert) as write:
                await write.execute()
                await write.execute((21, 31))
                with pytest.raises(errors.EncodingError, match='2 positional values'):
                    await write.execute((0, 21, 31))
            await db.execute_many(insert, [(22, 32), (23, 33)])
            assert await db.fetch_all(
                'SELECT * FROM triples ORDER BY c', row=tuple
            ) == [(30, 10, 20), (31, 10, 21), (32, 10, 22), (33, 10, 23)]
            with pytest.raises(errors.EncodingError, match=r'\$1:'):
                await db.execute_many('SELECT $2::int', [(1, 2)])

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
                'SELECT \'bad\' AS "ñ" FROM generate_series(1, 257)', row=scalar(int)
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
            await db.execute('CREATE TEMP TABLE captured_values (n int)')
            insert = Template(
                'INSERT INTO captured_values VALUES (',
                Interpolation(7, 'n'),
                ') RETURNING n',
            )
            with pytest.raises(TypeError, match='pass no separate params'):
                await db.fetch_one(insert, params=(), row=scalar(int))
            with pytest.raises(TypeError, match='pass no separate params'):
                await db.execute(insert, (9,))
            with pytest.raises(TypeError, match='pass no separate params'):
                await db.fetch_arrow(insert, (9,))
            with pytest.raises(TypeError, match='pass no separate params'):
                async with db.copy_out(Template('COPY captured_values TO STDOUT'), ()):
                    pytest.fail('unexpected COPY dispatch')
            assert await db.fetch_one(insert, params=None, row=scalar(int)) == 7
            # A prepared call or batch item can repeat the captured values,
            # but a non-empty set must never silently override or discard them.
            async with db.prepare(insert, row=scalar(int)) as statement:
                assert await statement.fetch_one(()) == 7
                with pytest.raises(errors.EncodingError) as failed:
                    await statement.fetch_one((8,))
                assert failed.value.dispatch_state == 'not_sent'
            assert (await db.execute_many(insert, [(), ()])).commands == 2
            with pytest.raises(errors.EncodingError) as failed:
                await db.execute_many(insert, [(9,)])
            assert failed.value.dispatch_state == 'not_sent'
            assert (
                await db.fetch_all('SELECT n FROM captured_values', row=scalar(int))
                == [7] * 4
            )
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


def test_template_parameter_diagnostics(postgres: Postgres) -> None:
    templates = pytest.importorskip(
        'string.templatelib', reason='native templates require CPython 3.14+'
    )
    Template, Interpolation = templates.Template, templates.Interpolation

    from pickle import dumps, loads

    from gres import Query, and_

    def check(error: errors.EncodingError, prefix: str) -> None:
        assert str(error).startswith(prefix)
        assert error.parameter_name is None
        assert error.parameter_position == 1
        assert error.phase == 'encode'

    async def run() -> None:
        station_id = object()
        fragment = Template('42 = ', Interpolation(station_id, 'station.id'), '::int')
        sql = Query(
            'SELECT $first::int WHERE $predicate',
            {
                'first': 7,
                'predicate': and_(fragment),
            },
        )
        async with postgres.connect() as db:
            with pytest.raises(errors.EncodingError) as direct:
                await db.fetch_one(
                    Template(
                        'SELECT ', Interpolation(station_id, 'station_id'), '::int'
                    )
                )
            check(direct.value, '$1 {station_id}: ')  # ruff: ignore[possibly-missing-f-string-prefix] - literal braces in the message.

            with pytest.raises(errors.EncodingError) as composed:
                await db.fetch_one(loads(dumps(sql)))  # ruff: ignore[suspicious-pickle-usage] - in-process round trip.
            # $2 on the wire, but the first interpolation of the nested template.
            check(composed.value, '$1 {station.id}: ')

            async with db.prepare(sql) as prepared:
                with pytest.raises(errors.EncodingError) as prepared_error:
                    await prepared.fetch_one()
                check(prepared_error.value, '$1 {station.id}: ')

            await db.execute('CREATE TEMP TABLE template_diagnostics (v int)')
            insert = Query(
                'INSERT INTO template_diagnostics SELECT $v WHERE $predicate',
                {
                    'predicate': fragment,
                },
            )
            with pytest.raises(errors.EncodingError) as batch:
                await db.execute_many(insert, [{'v': 1}])
            check(batch.value, 'parameter_sets[0]: $1 {station.id}: ')
            assert batch.value.batch_index == 0

            n = '20000101'
            repeated = Template(
                'SELECT ',
                Interpolation(n, 'n'),
                '::int, (',
                Interpolation(n, 'n'),
                '::date)::text',
            )
            assert await db.fetch_one(repeated, row=tuple) == (20000101, '2000-01-01')

    asyncio.run(run())


def test_template_parameter_diagnostics_omit_values(postgres: Postgres) -> None:
    templates = pytest.importorskip(
        'string.templatelib', reason='native templates require CPython 3.14+'
    )
    Template, Interpolation = templates.Template, templates.Interpolation
    marker = 'private-bind-canary'

    def lookup(_key: str) -> str:
        return marker

    # Compile real t-strings without requiring Python 3.14 syntax at test import time.
    literal = eval('t"SELECT {\'private-bind-canary\'}::text"')  # ruff: ignore[eval] - fixed test source.
    call = eval(  # ruff: ignore[eval] - fixed test source.
        't"SELECT {lookup(\'private-lookup-key\')}::text"', {'lookup': lookup}
    )

    async def run() -> None:
        async with postgres.connect(max_value_bytes=8) as db:
            for sql in (
                literal,
                call,
                Template('SELECT ', Interpolation(marker, ''), '::text'),
                Template('SELECT ', Interpolation(marker, 'station\n.id'), '::text'),
                Template('SELECT ', Interpolation(marker, 'a' * 81), '::text'),
                Template('SELECT ', Interpolation(marker, '\ud800'), '::text'),
            ):
                with pytest.raises(errors.EncodingError) as caught:
                    await db.fetch_one(sql)
                error = caught.value
                assert str(error).startswith('$1: ')
                assert error.parameter_position == 1
                diagnostic = repr((
                    error,
                    vars(error),
                    error.__cause__,
                    error.__context__,
                ))
                assert marker not in diagnostic
                assert 'private-lookup-key' not in diagnostic

            # Wire-encoding errors also use the diagnostic, not just Python-side extraction.
            named = Template('SELECT ', Interpolation(marker, 'station_id'), '::text')
            with pytest.raises(errors.EncodingError) as safe:
                await db.fetch_one(named)
            assert str(safe.value).startswith('$1 {station_id}: ')
            assert marker not in repr((safe.value, vars(safe.value)))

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
            number = await db.fetch_one('SELECT true', row=scalar(int))
            assert type(number) is int and number == int(True)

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
            with pytest.raises(errors.DecodingError, match='member of the Literal'):
                await db.fetch_one("SELECT 'lost'", row=state)
            # Membership applies to the converted value too, not only matching wire types.
            only_one = scalar(Literal[1])
            assert await db.fetch_one("SELECT '1'::text", row=only_one) == 1
            with pytest.raises(errors.DecodingError, match='member of the Literal'):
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


def test_column_number_conversions(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            float_cases: tuple[tuple[LiteralString, float], ...] = (
                ('SELECT avg(n) FROM (VALUES (1),(2),(4)) AS v(n)', 7 / 3),
                ('SELECT 1.0/3', 1 / 3),
                ('SELECT 9007199254740993::int8', float(2**53 + 1)),
                ("SELECT '1.23456789012345e-310'", 1.23456789012345e-310),
                ("SELECT '-Infinity'::numeric", -math.inf),
                ('SELECT 1e500::numeric', float(Decimal('1e500'))),
                ('SELECT 1e-500::numeric', float(Decimal('1e-500'))),
                ("SELECT '1e500'", float('1e500')),
                ("SELECT '1e-500'", float('1e-500')),
            )
            for sql, expected in float_cases:
                assert await db.fetch_one(sql, row=scalar(float)) == expected
                assert await db.fetch_one(sql, row=tuple[float]) == (expected,)
            assert math.isnan(
                await db.fetch_one("SELECT 'NaN'::numeric", row=scalar(float))
            )
            int_cases: tuple[tuple[LiteralString, int], ...] = (
                ('SELECT sum(n::bigint) FROM generate_series(1,4) n', 10),
                ('SELECT 2.5::numeric', 2),
                ('SELECT -2.9::numeric', -2),
                ('SELECT 2.9::float8', 2),
                ('SELECT -2.9::float8', -2),
                ('SELECT 18446744073709551617.99', 2**64 + 1),
            )
            for sql, expected in int_cases:
                assert await db.fetch_one(sql, row=scalar(int)) == expected
                assert await db.fetch_one(sql, row=tuple[int]) == (expected,)
            tenth = 0.1
            assert await db.fetch_one(
                'SELECT $1::float8, 9007199254740993::bigint',
                (tenth,),
                row=tuple[Decimal, Decimal],
            ) == (Decimal(tenth), Decimal(2**53 + 1))
            with localcontext() as context:
                context.traps[FloatOperation] = True
                with pytest.raises(errors.DecodingError) as trapped:
                    await db.fetch_one('SELECT 0.1::float8', row=scalar(Decimal))
                assert isinstance(trapped.value.__cause__, FloatOperation)
            invalid: tuple[tuple[LiteralString, type], ...] = (
                ("SELECT 'NaN'::numeric AS n", int),
                ("SELECT '-Infinity'::float8 AS n", int),
                ("SELECT '2.9'::text AS n", int),
            )
            for sql, target in invalid:
                with pytest.raises(errors.DecodingError) as err:
                    await db.fetch_one(sql, row=scalar(target))
                assert (
                    err.value.column_name,
                    err.value.phase,
                    err.value.dispatch_state,
                ) == ('n', 'decode', 'possibly_sent')
            rows = await db.fetch_all(
                'SELECT n FROM generate_series(1,300) AS n', row=tuple[float]
            )
            assert all(type(n) is float for (n,) in rows) and rows[-1] == (300.0,)
            for expression in ('SELECT 2', 'SELECT 2.5::float8'):
                value = await db.fetch_one(expression, row=scalar(complex))
                (field,) = await db.fetch_one(expression, row=tuple[complex])
                assert type(value) is type(field) is complex
                assert value == field == (2 if expression == 'SELECT 2' else 2.5)
            assert (
                type(await db.fetch_one('SELECT 2', row=scalar(complex | int))) is int
            )
            (converted,) = await db.fetch_one('SELECT true', row=tuple[complex])
            assert type(converted) is complex and converted == complex(True)
            assert type(await db.fetch_one('SELECT 1', row=scalar(float | int))) is int
            with pytest.raises(errors.DecodingError, match='ambiguous') as err:
                async with db.prepare("SELECT '1'", row=scalar(int | float)):
                    pass
            assert err.value.dispatch_state == 'not_sent'

    asyncio.run(run())


def test_scalar_text_uses_python_constructors(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            assert (
                await db.fetch_one("SELECT ' \u0661_\u0662 '::text", row=scalar(int))
                == 12
            )
            with pytest.raises(errors.DecodingError) as caught:
                await db.fetch_one("SELECT '0x10'::text", row=scalar(int))
            assert caught.value.python_type is str
            for text in ('off', '2', ''):
                assert await db.fetch_one(
                    'SELECT $1::text', (text,), row=scalar(bool)
                ) is bool(text)
            assert await db.fetch_one(
                "SELECT '0.1000'::text", row=scalar(Decimal)
            ) == Decimal('0.1')
            with localcontext() as context:
                sql = "SELECT 'not a number'::text"
                context.traps[InvalidOperation] = True
                with pytest.raises(errors.DecodingError) as invalid:
                    await db.fetch_one(sql, row=scalar(Decimal))
                assert isinstance(invalid.value.__cause__, InvalidOperation)
                context.traps[InvalidOperation] = False
                assert (await db.fetch_one(sql, row=scalar(Decimal))).is_nan()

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


_Item = TypeVar('_Item')
_Label = TypeVar('_Label')
Identity = TypeAliasType('Identity', _Item, type_params=(_Item,))
Items = TypeAliasType('Items', list[_Item], type_params=(_Item,))
Labelled = TypeAliasType(
    'Labelled', tuple[_Label, Items[_Item]], type_params=(_Item, _Label)
)


@dataclass(frozen=True, slots=True)
class Batch(Generic[_Item]):
    first: _Item
    rest: Items[_Item]


def test_specialized_result_declarations(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            assert (
                await db.fetch_one("SELECT '42'", row=scalar(Identity[Identity[int]]))
                == 42
            )
            sql: LiteralString = "SELECT ARRAY['2']"
            assert await db.fetch_one(sql, row=scalar(Items[int])) == ['2']
            assert await db.fetch_one(sql, row=scalar(Items[str])) == ['2']
            assert await db.fetch_one(sql, row=tuple[Items[int]]) == (['2'],)
            assert await db.fetch_one(
                "SELECT ARRAY[['2']]", row=scalar(Items[Items[int]])
            ) == [['2']]
            pair: LiteralString = "SELECT '1' AS first, ARRAY['2'] AS rest"
            assert await db.fetch_one(pair, row=Labelled[int, str]) == ('1', ['2'])
            batch = await db.fetch_one(pair, row=Batch[int])
            assert batch.first == 1 and batch.rest == ['2']
            assert await db.fetch_one(pair, row=Batch[str]) == Batch('1', ['2'])
            with pytest.raises(errors.QueryShapeError):
                await db.fetch_one(pair, row=tuple[()])
            assert await db.fetch_one('SELECT ARRAY[true]', row=tuple[Items[int]]) == (
                [True],
            )

    asyncio.run(run())


def test_row_overloads_agree_across_query_methods() -> None:
    # Order matters: a broad constructor can shadow a more specific row form.
    selectors = [
        [variant.__annotations__.get('row') for variant in get_overloads(method)]
        for method in (
            Executor.fetch_one,
            Executor.fetch_optional,
            Executor.fetch_all,
            Executor.stream,
            Connection.prepare,
        )
    ]
    assert selectors[0]
    assert all(variants == selectors[0] for variants in selectors)


def test_declared_fields_checked_before_returning_can_write(postgres: Postgres) -> None:
    @dataclass
    class Price:
        amount: int

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE payments (amount int)')
            sql: LiteralString = (
                'INSERT INTO payments VALUES ($1) RETURNING amount AS cost'
            )
            assert await db.fetch_one(sql, (1,), row=scalar(int), prepare=True) == 1
            for model in (Price, Array[int]):
                with pytest.raises(
                    errors.QueryShapeError, match="column 'cost'"
                ) as invalid:
                    await db.fetch_one(sql, (2,), row=model)
                assert invalid.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.QueryShapeError, match="column 'cost'"):
                async with db.prepare(sql, row=Price):
                    pytest.fail('prepared a row with the wrong field name')
            for noncallable in (None, Price | None):
                with pytest.raises(TypeError, match='row=scalar'):
                    await db.fetch_optional(sql, (3,), row=noncallable)  # pyright: ignore[reportArgumentType, reportCallIssue] - not a row factory.
            assert await db.fetch_all(sql, (4,), row=scalar(Price | None)) == [Price(4)]
            assert await db.fetch_all(
                'SELECT amount FROM payments ORDER BY amount', row=scalar(int)
            ) == [1, 4]

    asyncio.run(run())


def test_keyword_factories_run_only_on_returned_rows(postgres: Postgres) -> None:
    class Id(int): ...

    async def run() -> None:
        async with postgres.connect() as db:
            empty: LiteralString = 'SELECT 1 AS n WHERE false'
            factories: tuple[Any, ...] = (
                int,
                Id,
                Annotated[int, 'id'],
                Items[int],
                UserId,
            )
            for factory in factories:
                assert await db.fetch_all(empty, row=factory) == []
                assert await db.fetch_optional(empty, row=factory) is None
                with pytest.raises(TypeError, match='keyword'):
                    await db.fetch_one('SELECT 1 AS n', row=factory)
            # A row without columns is still a call, with no arguments.
            assert await db.fetch_all(
                'SELECT FROM generate_series(1,1)', row=type(None)
            ) == [None]
            async with db.stream('SELECT 1 AS n', row=int) as rows:
                with pytest.raises(TypeError, match='keyword'):
                    await anext(rows)

            await db.execute('CREATE TEMP TABLE payments (n int)')
            sql: LiteralString = 'INSERT INTO payments VALUES ($1) RETURNING n'
            with pytest.raises(TypeError, match='keyword'):
                await db.fetch_one(sql, (1,), row=int, prepare=False)
            async with db.prepare(sql, row=int) as stmt:
                with pytest.raises(TypeError, match='keyword'):
                    await stmt.fetch_one((2,))
            assert await db.fetch_all(
                'SELECT n FROM payments ORDER BY n', row=scalar(int)
            ) == [1, 2]

    asyncio.run(run())


def test_scalar_checks_returning_before_execution(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE counts (n int)')
            sql: LiteralString = 'INSERT INTO counts VALUES ($1) RETURNING n'
            assert await db.fetch_one(sql, (1,), row=scalar(int), prepare=True) == 1
            assert await db.fetch_one(sql, (2,), row=scalar(int), prepare=True) == 2
            # Reuse an accepted signature with a different projection.
            assert await db.fetch_one(sql, (3,)) == {'n': 3}
            assert await db.fetch_one('SELECT 3 AS n', row=dict[Literal['n'], int]) == {
                'n': 3
            }
            with pytest.raises(errors.DecodingError, match='ambiguous') as incompatible:
                await db.fetch_optional(sql, (4,), row=scalar(bytes | str))
            assert incompatible.value.dispatch_state == 'not_sent'
            # SQL names are always strings; only V in dict[K, V] selects a column conversion.
            assert await db.fetch_one("SELECT '3' AS n", row=dict[int, int]) == {'n': 3}

            wide: LiteralString = (
                'INSERT INTO counts VALUES (5) RETURNING n, n + 1 AS next'
            )
            with pytest.raises(errors.QueryShapeError) as shape:
                await db.fetch_all(wide, row=scalar(int))
            assert shape.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.QueryShapeError):
                async with db.prepare(wide, row=scalar(int)):
                    pytest.fail('prepared a multi-column scalar')
            with pytest.raises(errors.QueryShapeError):
                async with db.stream(wide, row=scalar(int)):
                    pytest.fail('opened a multi-column scalar stream')
            assert await db.fetch_all('SELECT n FROM counts ORDER BY n') == [
                {'n': 1},
                {'n': 2},
                {'n': 3},
            ]

    asyncio.run(run())


def test_scalar_and_named_row_constructors(postgres: Postgres) -> None:
    from datetime import date
    from enum import Enum
    from uuid import UUID

    from gres import PgPoint, Range

    class State(Enum):
        OPEN = 'open'

    @dataclass
    class Price:
        amount: Decimal

    class Model:
        def __init__(self, *, amount: Decimal):
            self.value = amount

        def display(self) -> str:
            return f'${self.value}'

    async def run() -> None:
        async with postgres.connect() as db:
            sql: LiteralString = 'SELECT 2.75 AS amount'
            assert await db.fetch_one(sql, row=scalar(int)) == 2
            assert (await db.fetch_one(sql, row=Model)).display() == '$2.75'
            assert await db.fetch_one(sql, row=Price) == Price(Decimal('2.75'))
            assert await db.fetch_one('SELECT 2.75', row=scalar(Price)) == Price(
                Decimal('2.75')
            )
            assert await db.fetch_one(sql, row=lambda amount: f'${amount}') == '$2.75'
            assert await db.fetch_all("SELECT 'open'", row=scalar(State)) == [
                State.OPEN
            ]
            assert (
                await db.fetch_one('SELECT NULL::int', row=scalar(int | None)) is None
            )
            assert await db.fetch_one('SELECT 42', row=scalar(Literal[42])) == 42
            assert await db.fetch_one(
                'SELECT 42', row=Annotated[tuple[int], 'by position']
            ) == (42,)
            assert await db.fetch_one("SELECT '0.5'", row=scalar(Decimal)) == Decimal(
                '0.5'
            )
            assert await db.fetch_one('SELECT 3', row=scalar(complex)) == complex(3)
            assert await db.fetch_one(
                "SELECT DATE '2024-01-02'", row=scalar(date)
            ) == date(2024, 1, 2)
            parts: LiteralString = 'SELECT 2024 AS year, 1 AS month, 2 AS day'
            assert await db.fetch_one(parts, row=date) == date(2024, 1, 2)
            assert await db.fetch_one('SELECT 42 AS object', row=str) == '42'
            assert await db.fetch_one("SELECT 'open' AS value", row=State) is State.OPEN
            async with db.prepare('SELECT 1 AS x, 2 AS y', row=PgPoint) as stmt:
                assert await stmt.fetch_one() == PgPoint(1, 2)
            async with db.stream('SELECT ARRAY[1,2] AS values', row=Array[int]) as rows:
                assert await anext(rows) == Array([1, 2])
            assert await db.fetch_one('SELECT FROM generate_series(1,1)', row=int) == 0
            assert await db.fetch_one(
                "SELECT '00000000-0000-0000-0000-000000000001'", row=scalar(UUID)
            ) == UUID(int=1)
            async with db.stream('SELECT ARRAY[2]', row=scalar(list)) as rows:
                assert await anext(rows) == [2]
            async with db.prepare('SELECT ARRAY[2]', row=scalar(list[int])) as stmt:
                assert await stmt.fetch_one() == [2]
            bounds: LiteralString = "SELECT '[0:1]={1,2}'::int[]"
            with pytest.raises(errors.DecodingError, match='lower bounds') as lossy:
                await db.fetch_one(bounds, row=scalar(Array[int]))
            assert lossy.value.phase == 'decode'
            assert lossy.value.dispatch_state == 'possibly_sent'
            exact = Decoding(arrays='exact')
            assert await db.fetch_one(
                bounds, row=scalar(Array[int]), decoding=exact
            ) == Array((1, 2), lower_bounds=(0,))
            assert await db.fetch_one('SELECT ARRAY[2]', row=scalar(set[int])) == {2}
            assert await db.fetch_one(
                'SELECT int4range(1,2)', row=scalar(Range[str])
            ) == Range(1, 2)
            assert await db.fetch_one('SELECT 1', row=scalar(Range[int])) == Range(1)

    asyncio.run(run())


def test_standard_column_constructors(postgres: Postgres) -> None:
    from datetime import timedelta
    from ipaddress import IPv4Address, IPv6Interface

    from gres import PgTime, Vector

    @dataclass
    class Alarm:
        start: time

    async def run() -> None:
        async with postgres.connect() as db:
            for sql in ('SELECT 4 AS start', "SELECT TIME '04:00' AS start"):
                assert await db.fetch_one(sql, row=scalar(time)) == time(4)
                assert await db.fetch_one(sql, row=tuple[time]) == (time(4),)
                assert await db.fetch_one(sql, row=Alarm) == Alarm(time(4))
            assert await db.fetch_one(
                'SELECT 4, 4, 4, 4, 4, 4',
                row=tuple[str, bytes, PgTime, timedelta, IPv4Address, IPv6Interface],
            ) == (
                str(4),
                bytes(4),
                PgTime(4),
                timedelta(4),
                IPv4Address(4),
                IPv6Interface(4),
            )
            assert await db.fetch_one(
                "SELECT '192.0.2.1'", row=scalar(IPv4Address)
            ) == IPv4Address('192.0.2.1')
            assert await db.fetch_one(
                'SELECT ARRAY[1, 2]', row=scalar(Vector)
            ) == Vector([1, 2])

    asyncio.run(run())


def test_nominal_scalar(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            uid = await db.fetch_one("SELECT '42'::text", row=scalar(UserId))
            assert_type(uid, UserId)
            assert type(uid) is int and uid == 42
            with pytest.raises(errors.DecodingError, match='nonnullable'):
                await db.fetch_one('SELECT NULL::int', row=scalar(UserId))
            nullable = await db.fetch_one(
                'SELECT NULL::int', row=scalar(Annotated[UserId | None, 'database id'])
            )
            assert_type(nullable, UserId | None)
            assert nullable is None

    asyncio.run(run())


def test_typed_rows_are_checked_against_the_result(postgres: Postgres) -> None:
    from typing import NamedTuple, TypedDict

    class Station(TypedDict):
        id: int
        name: str

    class Pair(NamedTuple):
        id: int
        name: str = ''

    @dataclass
    class Record:
        id: int | str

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
            )
            pair = await db.fetch_one('SELECT true AS id', row=Pair)
            assert type(pair.id) is int and pair.id == 1
            fields = await db.fetch_one(
                'SELECT 1 AS id, true AS name', row=dict[str, int]
            )
            assert type(fields['name']) is int and fields['name'] == 1
            for sql, row, error, message in cases:
                with pytest.raises(error, match=re.escape(message)) as failed:
                    await db.fetch_all(sql, row=row)
                # The result shape is known before execution, so nothing ran.
                assert failed.value.dispatch_state == 'not_sent'
            # A known-ambiguous union must not cost a committed write, whichever
            # method fetches it.
            await db.execute('CREATE TEMP TABLE written (id boolean)')
            inserting: LiteralString = 'INSERT INTO written VALUES (true) RETURNING id'
            for fetch in (db.fetch_one, db.fetch_optional, db.fetch_all):
                with pytest.raises(errors.DecodingError, match='ambiguous') as refused:
                    await fetch(inserting, row=Record)
                assert refused.value.dispatch_state == 'not_sent'
                assert refused.value.phase == 'describe'
                assert refused.value.column_name == 'id'
                assert refused.value.python_type is bool
            assert (
                await db.fetch_one('SELECT count(*) FROM written', row=scalar(int)) == 0
            )
            # A warm statement whose result changes underneath it is checked again
            # before it runs, not executed on its new description.
            await db.execute('CREATE TEMP TABLE drift (id int)')
            drifting: LiteralString = "INSERT INTO drift VALUES ('1') RETURNING id"
            for _ in range(2):
                assert await db.fetch_one(drifting, row=Record) == Record(1)
            await db.execute(
                'ALTER TABLE drift ALTER COLUMN id TYPE boolean USING id <> 0'
            )
            with pytest.raises(errors.DecodingError, match='ambiguous') as drifted:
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
            assert await db.fetch_one(sql, row=scalar(lambda x: x is None)) is True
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


def test_catalog_rows_use_the_selected_representation(postgres: Postgres) -> None:
    exact = Decoding(arrays='exact')

    class Policy(Decoding):
        def __bool__(self) -> bool:
            return False

        # Application equality is not a description of the result codecs.
        def __eq__(self, other: object) -> bool:
            return isinstance(other, Policy) or exact == other

        def __hash__(self) -> int:
            return hash(exact)

    async def run() -> None:
        sql: LiteralString = 'SELECT ARRAY[7,8]'
        row = tuple[list[int] | str]
        async with postgres.connect(decoding=Policy(arrays='list')) as db:
            for _ in range(10):
                assert await db.fetch_one(sql, row=row) == ([7, 8],)
            with pytest.raises(errors.DecodingError, match='ambiguous') as failed:
                await db.fetch_one(sql, row=row, decoding=exact)
            assert failed.value.dispatch_state == 'not_sent'
            assert await db.fetch_one(sql, row=row) == ([7, 8],)
        async with postgres.connect(decoding=Policy(arrays='exact')) as db:
            with pytest.raises(errors.DecodingError, match='ambiguous'):
                await db.fetch_one(sql, row=row)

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
            with pytest.raises(errors.DecodingError) as err:
                await db.fetch_one(sql, row=tuple[str, date])
            assert err.value.dispatch_state == 'possibly_sent'
            assert err.value.column_name == 'a'
            assert isinstance(err.value.__cause__, TypeError)
            assert await db.fetch_one('SELECT 1', row=tuple[str]) == ('1',)
            assert await db.fetch_one('SELECT 1', row=tuple[int]) == (1,)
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
            with pytest.raises(errors.DecodingError) as invalid_date:
                await db.fetch_one(
                    "SELECT DATE 'infinity'", row=tuple[PgDate], decoding=exact
                )
            assert isinstance(invalid_date.value.__cause__, TypeError)
            assert await db.fetch_one(
                "SELECT 'null'::jsonb", row=tuple[dict[str, object] | None]
            ) == (None,)
            with pytest.raises(errors.DecodingError, match='nonnullable'):
                await db.fetch_one("SELECT 'null'::jsonb", row=tuple[dict[str, object]])
            json: LiteralString = "SELECT '[]'::jsonb AS v"
            assert await db.fetch_one(json, row=tuple[list[object]]) == ([],)
            assert await db.fetch_one(json, row=tuple[dict[str, object]]) == ({},)
            with pytest.raises(errors.DecodingError) as invalid_mapping:
                await db.fetch_one("SELECT '[1]'::jsonb", row=tuple[dict[str, object]])
            assert isinstance(invalid_mapping.value.__cause__, TypeError)
            assert await db.fetch_one(
                json, row=tuple[JsonDocument], decoding=Decoding(json='document')
            ) == (JsonDocument('[]'),)

    asyncio.run(run())


def test_dataclass_projection_uses_keyword_constructor(postgres: Postgres) -> None:
    from dataclasses import field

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
