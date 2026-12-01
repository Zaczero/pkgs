"""Raw input admission, arbitrary transport splits, and server-side completion."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest
from gres import errors, scalar

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from conftest import Postgres


def test_raw_copy_composition(postgres: Postgres) -> None:
    from gres import Identifier, Literal, Query

    def unread() -> Iterator[bytes]:
        pytest.fail('COPY consumed input for a rejected parameter')
        yield b''

    async def run() -> None:
        async with postgres.connect() as db:
            name = Identifier('quoted.sink')
            await db.execute('CREATE TEMP TABLE $table(n int)', {'table': name})
            await db.copy_in(
                'COPY $table FROM STDIN', [b'2\n3\n'], params={'table': name}
            )
            query = Query(
                'SELECT n FROM $table WHERE n >= $lo ORDER BY n',
                {'table': name, 'lo': Literal(3, type='int4')},
            )
            async with db.copy_out(
                'COPY ($query) TO STDOUT', {'query': query}
            ) as stream:
                assert b''.join([part async for part in stream]) == b'3\n'
            with pytest.raises(
                errors.QueryShapeError, match='explicit Literal'
            ) as failure:
                await db.copy_in(
                    'COPY $name FROM STDIN', unread(), params={'name': 'quoted.sink'}
                )
            assert failure.value.dispatch_state == 'not_sent'

    asyncio.run(run())


def test_standalone_copy_overrides_default_through_commit(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect(operation_timeout=0) as db:
            await db.execute('CREATE TEMP TABLE budget(n int)', timeout=None)
            result = await db.copy_from_rows(
                'budget', [(7,)], columns=('n',), timeout=None
            )
            assert result.row_count == 1
            assert (
                await db.fetch_one(
                    'SELECT n FROM budget', row=scalar(int), timeout=None
                )
                == 7
            )

    asyncio.run(run())


def test_typed_row_copy(postgres: Postgres) -> None:
    from dataclasses import dataclass
    from decimal import Decimal
    from uuid import UUID

    from gres import Identifier, Json, PgValue

    identity = UUID('00112233-4455-6677-8899-aabbccddeeff')
    columns = ['v', 'data', 'j', 'u']

    @dataclass
    class Event:
        data: bytes
        j: object
        v: Decimal
        u: UUID

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE row_events(id bigint GENERATED ALWAYS AS IDENTITY,v numeric,data bytea,j jsonb,u uuid,total numeric GENERATED ALWAYS AS (v+1) STORED)'
            )
            caller = asyncio.current_task()

            def records():
                assert asyncio.current_task() is caller
                values: dict[str, object] = {
                    'v': Decimal('1234567890123456789.1234'),
                    'j': Json(None),
                    'u': identity,
                    'data': bytearray(b'one'),
                    'unselected': object(),
                }
                yield values
                values['data'] = b'two'
                yield values
                yield Event(b'three', {'ok': True}, Decimal('-0.125'), identity)
                yield (None, None, None, None)

            assert (
                await db.copy_from_rows('row_events', records(), columns=columns)
            ).row_count == 4
            assert await db.fetch_all(
                'SELECT data,total,j::text,u FROM row_events ORDER BY id', row=tuple
            ) == [
                (b'one', Decimal('1234567890123456790.1234'), 'null', identity),
                (b'two', Decimal('1234567890123456790.1234'), 'null', identity),
                (b'three', Decimal('0.875'), '{"ok": true}', identity),
                (None, None, None, None),
            ]

            async def late_failure():
                assert asyncio.current_task() is caller
                yield (b'x' * 300_000,)
                yield (PgValue('bad', type=Identifier('pg_catalog', 'bytea')),)

            with pytest.raises(errors.EncodingError) as wrong:
                await db.copy_from_rows('row_events', late_failure(), columns=['data'])
            assert wrong.value.dispatch_state == 'possibly_sent'
            assert await db.fetch_one('SELECT count(*) FROM row_events', row=tuple) == (
                4,
            )

            def untouched():
                pytest.fail('row producer called for a generated column')
                yield (7,)

            with pytest.raises(errors.ServerError):
                await db.copy_from_rows('row_events', untouched(), columns=['total'])
            async with db.transaction() as tx:
                await tx.copy_from_rows('row_events', [(90,)], columns=['id'])
                assert await tx.fetch_one(
                    'SELECT id FROM row_events WHERE id=90', row=tuple
                ) == (90,)
                await tx.rollback()
            assert await db.fetch_one('SELECT count(*) FROM row_events', row=tuple) == (
                4,
            )

    asyncio.run(run())


def test_native_scalar_copy_sources(postgres: Postgres) -> None:
    from decimal import Decimal

    from gres import Json, JsonDocument

    text = 'Café 🚲 日本語'
    source = f' {{"label":"{text}"}} '
    mutable = bytearray(source.encode())
    binary = bytearray(b'abc\x00\xff')
    changed = '{"label":"changed"}'
    wide = 10**80

    def rows():
        yield (1, text, mutable, memoryview(binary)[::-2], -(1 << 63))
        mutable[:] = changed.encode()
        binary[:] = b'reuse'
        yield (2, '', JsonDocument(source), memoryview(binary), (1 << 63) - 1)
        yield (3, text, source.encode(), b'\x00\xff', wide)
        yield (4, text, Json(None), b'', 0)
        yield (5, None, None, None, None)

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE codec_sources(i int, t text, j json, b bytea, n numeric)'
            )
            result = await db.copy_from_rows(
                'codec_sources', rows(), columns=('i', 't', 'j', 'b', 'n')
            )
            assert result.row_count == 5
            assert await db.fetch_all(
                'SELECT t,j::text,b,n FROM codec_sources ORDER BY i', row=tuple
            ) == [
                (text, source, b'\xffca', Decimal(-(1 << 63))),
                ('', source, b'reuse', Decimal((1 << 63) - 1)),
                (text, source, b'\x00\xff', Decimal(wide)),
                (text, 'null', b'', Decimal(0)),
                (None, None, None, None),
            ]
            with pytest.raises(errors.EncodingError, match='JSON bytes must be UTF-8'):
                await db.copy_from_rows('codec_sources', [(b'"\xff"',)], columns=('j',))
            with pytest.raises(errors.EncodingError, match='unpaired surrogate'):
                await db.copy_from_rows('codec_sources', [('\ud800',)], columns=('t',))
            assert await db.fetch_one(
                'SELECT count(*) FROM codec_sources', row=tuple
            ) == (5,)

    asyncio.run(run())


def test_typed_copy_field_limit(postgres: Postgres) -> None:
    async def run() -> None:
        # A one-element int4 array has 20 header bytes and one 8-byte framed value.
        async with (
            postgres.connect() as source,
            postgres.connect(max_value_bytes=28) as db,
        ):
            await db.execute('CREATE TEMP TABLE bounded(v int[])')
            async with source.stream_arrow(
                'SELECT ARRAY[7] AS v UNION ALL SELECT ARRAY[1,2]'
            ) as stream:
                batch = await anext(stream)
            await db.copy_from_arrow('bounded', batch.slice(0, 1), columns=['v'])

            async def batches():
                yield batch.slice(0, 1)
                yield batch.slice(1)

            with pytest.raises(errors.EncodingError, match='max_value_bytes'):
                await db.copy_from_arrow('bounded', batches(), columns=['v'])
            with pytest.raises(errors.EncodingError, match='max_value_bytes'):
                await db.copy_from_rows('bounded', [([7],), ([1, 2],)], columns=['v'])
            assert await db.fetch_all('SELECT v FROM bounded', row=tuple) == [([7],)]
            await db.copy_in('COPY bounded FROM STDIN', [b'{' + b'1,' * 40 + b'1}\n'])
            assert await db.fetch_one(
                'SELECT max(cardinality(v)) FROM bounded', row=tuple
            ) == (41,)

    asyncio.run(run())


def test_cancel_row_copy_after_a_sent_prefix(postgres: Postgres) -> None:
    async def run() -> None:
        waiting = asyncio.Event()

        async def records() -> AsyncIterator[tuple[bytes]]:
            yield (b'a' * 300_000,)
            waiting.set()
            await asyncio.Future[None]()
            pytest.fail('cancelled row producer resumed')

        async with postgres.connect() as writer, postgres.connect() as observer:
            await observer.execute('CREATE TABLE cancelled_row_copy(payload bytea)')
            task = asyncio.create_task(
                writer.copy_from_rows(
                    'cancelled_row_copy', records(), columns=['payload']
                )
            )
            await waiting.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await writer.aclose()
            assert await observer.fetch_one(
                'SELECT count(*) FROM cancelled_row_copy', row=tuple
            ) == (0,)

    asyncio.run(run())


def test_copy_input(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE input(n int, label text)')
            sql = 'COPY input FROM STDIN (FORMAT csv)'
            assert (await db.copy_in(sql, [])).row_count == 0

            async def source() -> AsyncIterator[bytes | memoryview]:
                yield b'1,"two\n'
                yield memoryview(bytearray(b'lines"\n2,'))
                yield b'\xc3'
                yield b'\xa9\n'

            async with db.transaction() as tx:
                assert (await tx.copy_in(sql, source())).tag == 'COPY 2'
                assert await tx.fetch_all(
                    'SELECT label FROM input ORDER BY n', row=scalar(str)
                ) == ['two\nlines', 'é']
                await tx.rollback()
            another = RuntimeError('source stopped')

            def broken() -> Iterator[bytes]:
                yield b'3,prefix\n'
                raise another

            with pytest.raises(RuntimeError) as primary:
                await db.copy_in(sql, broken())
            assert primary.value is another
            assert (
                await db.fetch_one('SELECT count(*) FROM input', row=scalar(int)) == 0
            )
            with pytest.raises(errors.ServerError) as bad:
                await db.copy_in(sql, [b'invalid,text\n'])
            assert bad.value.sqlstate == '22P02'
            assert (await db.copy_in(sql, [b'4,ok\n'])).row_count == 1

    asyncio.run(run())


def test_copy_admission(postgres: Postgres) -> None:
    def forbidden() -> Iterator[bytes]:
        pytest.fail('producer pulled before COPY input request')
        yield b''

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE sink(n int)')
            with pytest.raises(errors.QueryShapeError) as before:
                await db.copy_in('INSERT INTO sink VALUES(1) RETURNING n', forbidden())
            assert before.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.ServerError):
                await db.copy_in(
                    'INSERT INTO sink VALUES(2); COPY sink FROM STDIN', forbidden()
                )
            with pytest.raises(errors.QueryShapeError) as after:
                await db.copy_in('INSERT INTO sink VALUES(3)', forbidden())
            assert after.value.dispatch_state == 'possibly_sent'
            assert await db.fetch_all('SELECT n FROM sink', row=scalar(int)) == [3]
            with pytest.raises(errors.QueryShapeError) as direction:
                await db.copy_in('COPY sink TO STDOUT', forbidden())
            assert direction.value.connection_invalidated

    asyncio.run(run())


def test_binary_copy_between_sessions(postgres: Postgres) -> None:
    async def run() -> None:
        async with (
            postgres.connect(operation_timeout=0.25) as reader,
            postgres.connect() as writer,
        ):
            await writer.execute('CREATE TEMP TABLE imported(n int,s text)')
            async with reader.copy_out(
                "COPY (SELECT i,repeat('é',70000) FROM generate_series(1,3)i) TO STDOUT (FORMAT binary)"
            ) as source:
                # A stream does not inherit a whole-context deadline from a query budget.
                await asyncio.sleep(0.35)
                with pytest.raises(errors.InterfaceError):
                    await reader.execute('SELECT 1')
                assert (
                    await writer.copy_in(
                        'COPY imported FROM STDIN (FORMAT binary)', source
                    )
                ).row_count == 3
            assert await writer.fetch_all(
                'SELECT n,octet_length(s) FROM imported ORDER BY n', row=tuple
            ) == [(1, 140000), (2, 140000), (3, 140000)]
            async with reader.transaction() as tx:
                async with tx.copy_out(
                    'COPY (SELECT i FROM generate_series(1,20000)i) TO STDOUT'
                ) as chunks:
                    first = await anext(chunks)
                    assert type(first) is bytes and first.startswith(b'1\n2\n')
                assert (await tx.execute('SELECT 1')).row_count == 1
            assert tx.outcome == 'committed' and first.startswith(b'1\n')
            with pytest.raises(errors.InterfaceError):
                await anext(chunks)
            with pytest.raises(errors.QueryShapeError):
                async with writer.copy_out('COPY imported FROM STDIN'):
                    pytest.fail('wrong direction should not deliver a stream')
            assert (await writer.execute('SELECT 1')).row_count == 1

    asyncio.run(run())


def test_copy_output_deadline_is_observed_at_boundary(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as reader:
            alive = asyncio.Event()

            async def pause() -> None:
                async with reader.copy_out('COPY (SELECT 42) TO STDOUT', timeout=0.1):
                    await asyncio.sleep(0.2)
                    alive.set()

            with pytest.raises(errors.TimeoutError):
                await pause()
            assert alive.is_set()

    asyncio.run(run())


def test_copy_records_match_columns_by_name(postgres: Postgres) -> None:
    from types import SimpleNamespace
    from typing import NamedTuple

    class Station(NamedTuple):
        id: int
        name: str

    class Slotted:  # ruff: ignore[class-as-data-structure] - stands in for attribute-only records such as pydantic models.
        __slots__ = ('id', 'name')

        def __init__(self, id: int, name: str) -> None:
            self.id = id
            self.name = name

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE named_rows(name text, id int)')
            # Field order differs from the column order; names decide the mapping.
            rows = [Station(1, 'Harbour'), SimpleNamespace(id=2, name='Airport')]
            await db.copy_from_rows('named_rows', rows, columns=['name', 'id'])
            await db.copy_from_rows(
                'named_rows', [Slotted(3, 'Depot')], columns=['name', 'id']
            )
            await db.copy_from_rows('named_rows', [('Pier', 4)], columns=['name', 'id'])
            assert await db.fetch_all(
                'SELECT id, name FROM named_rows ORDER BY id', row=tuple
            ) == [(1, 'Harbour'), (2, 'Airport'), (3, 'Depot'), (4, 'Pier')]
            with pytest.raises(errors.EncodingError, match="no field 'name'"):
                await db.copy_from_rows(
                    'named_rows', [SimpleNamespace(id=5)], columns=['name', 'id']
                )

    asyncio.run(run())
