"""Explicit statement lifetime, fixed signature and exactly-once dispatch on a real session."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest
from gres import Decoding, JsonDocument, Query, errors, raw_sql, scalar

if TYPE_CHECKING:
    from conftest import Postgres, RecordedMetrics


def test_automatic_reuse_after_string_mode_change(postgres: Postgres) -> None:
    """New executions must parse literals under the current server setting."""

    async def run() -> None:
        async with postgres.connect() as db:
            if await db.fetch_one('SHOW server_version_num', row=scalar(int)) >= 190000:
                pytest.skip(
                    'PostgreSQL 19 no longer supports nonstandard string literals'
                )
            sql = r"SELECT 'one\ttwo'::text, $n::int"
            for n in range(3):
                assert await db.fetch_one(sql, {'n': n}, row=tuple) == (r'one\ttwo', n)
            await db.execute(
                "SELECT set_config('standard_conforming_strings', 'off', false)"
            )
            assert await db.fetch_one(sql, {'n': 3}, row=tuple) == ('one\ttwo', 3)

    asyncio.run(run())


def test_ordinary_preparation_and_migration(postgres: Postgres) -> None:
    frames = bytearray()

    async def observe(tag: bytes, _body: bytes) -> tuple[bool, bool]:
        frames.extend(tag)
        return True, True

    async def run() -> None:
        async with postgres.intercept(observe) as db, postgres.connect() as migration:
            await migration.execute('CREATE TABLE typed_counter(n integer)')
            try:
                write = 'INSERT INTO typed_counter VALUES ($1) RETURNING 1 AS ack'
                for i in range(8):
                    frames.clear()
                    assert await db.fetch_one(write, (i,), row=tuple) == (1,)
                    if bytes(frames) == b'2DCZ':
                        break
                else:
                    pytest.fail(
                        'repeated built-in query never used a single bind/execute exchange'
                    )
                await migration.execute(
                    'ALTER TABLE typed_counter ALTER COLUMN n TYPE bigint'
                )
                frames.clear()
                with pytest.raises(errors.EncodingError):
                    await db.fetch_one(write, (2**40,), row=tuple)
                assert not frames, (
                    'a cache hit rejected before Bind needs no synchronization'
                )
                frames.clear()
                assert await db.fetch_one(
                    write, (2**40,), row=tuple, prepare=False
                ) == (1,)
                assert b'1' in frames and b't' in frames
                db.invalidate_types()
                assert await db.fetch_one(write, (2**40 + 1,), row=tuple) == (1,)
                assert await migration.fetch_all(
                    'SELECT n FROM typed_counter ORDER BY n', row=scalar(int)
                ) == [*range(i + 1), 2**40, 2**40 + 1]
            finally:
                await migration.execute('DROP TABLE typed_counter')
        async with postgres.intercept(observe, auto_prepare=False) as fresh:
            for _ in range(4):
                frames.clear()
                assert await fresh.fetch_one('SELECT $1::int', (1,), row=tuple) == (1,)
                assert b'1' in frames and b't' in frames

    asyncio.run(run())


def test_cache_eviction_shares_the_replacement_flight(postgres: Postgres) -> None:
    frames = bytearray()

    async def observe(tag: bytes, _body: bytes) -> tuple[bool, bool]:
        frames.extend(tag)
        return True, True

    async def run() -> None:
        async with postgres.intercept(observe) as db:
            keys = [raw_sql(f'SELECT $1::int + {i}') for i in range(64)]
            # Two full rotations must prepare every key, not just those with
            # unique bucket indices. Verify each descriptor with a fresh value.
            for n in (1, 2, 3):
                for i, sql in enumerate(keys):
                    frames.clear()
                    assert await db.fetch_one(sql, (n,), row=tuple) == (n + i,)
                    if n == 3:
                        assert bytes(frames) == b'2DCZ'
                    else:
                        assert b'3' not in frames

            # Touch the oldest, then admit one more key. A first sighting
            # must not evict, and Close must share the replacement flight.
            assert await db.fetch_one(keys[0], (7,), row=tuple) == (7,)
            extra = 'SELECT $1::int - 1'
            frames.clear()
            assert await db.fetch_one(extra, (8,), row=tuple) == (7,)
            assert b'3' not in frames
            frames.clear()
            assert await db.fetch_one(extra, (9,), row=tuple) == (8,)
            assert bytes(frames) == b'31tT2DCZ'
            frames.clear()
            assert await db.fetch_one(keys[0], (10,), row=tuple) == (10,)
            assert bytes(frames) == b'2DCZ'
            frames.clear()
            assert await db.fetch_one(keys[1], (10,), row=tuple) == (11,)
            assert b'1' in frames
            assert (
                await db.fetch_one(
                    "SELECT count(*) FROM pg_prepared_statements WHERE name LIKE '__gres_%'",
                    row=scalar(int),
                    prepare=False,
                )
                == 64
            )

    asyncio.run(run())


def test_uuid_conversion_during_invalidation_is_not_replayed(
    postgres: Postgres,
) -> None:
    from uuid import UUID

    async def run() -> None:
        owner = asyncio.current_task()
        calls = []
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE uuid_writes(id uuid)')
            write = 'INSERT INTO uuid_writes VALUES ($1) RETURNING id'
            for i in range(3):
                value = UUID(int=i)
                assert await db.fetch_one(write, (value,), row=tuple) == (value,)

            class ObservedUUID(UUID):
                def __getattribute__(self, name: str) -> object:
                    if name == 'int':
                        assert asyncio.current_task() is owner
                        calls.append(name)
                        db.invalidate_types()
                    return super().__getattribute__(name)

            assert await db.fetch_one(write, (ObservedUUID(int=3),), row=tuple) == (
                UUID(int=3),
            )
            assert calls == ['int']
            assert await db.fetch_all(
                'SELECT id FROM uuid_writes ORDER BY id', row=tuple
            ) == [(UUID(int=i),) for i in range(4)]

    asyncio.run(run())


def test_invalidation_during_conversion_rejects_changed_returning_type(
    postgres: Postgres,
) -> None:
    from uuid import UUID

    async def run() -> None:
        async with postgres.connect() as db, postgres.connect() as migration:
            await migration.execute(
                'CREATE TABLE uuid_migration(id uuid, n integer DEFAULT 1)'
            )
            try:
                write = 'INSERT INTO uuid_migration(id) VALUES ($1) RETURNING n'
                for i in range(3):
                    assert await db.fetch_one(write, (UUID(int=i),), row=tuple) == (1,)
                await migration.execute(
                    'ALTER TABLE uuid_migration ALTER COLUMN n TYPE bigint'
                )
                calls = []

                class InvalidatingUUID(UUID):
                    def __getattribute__(self, name: str) -> object:
                        if name == 'int':
                            calls.append(name)
                            db.invalidate_types()
                        return super().__getattribute__(name)

                with pytest.raises(errors.QueryShapeError) as rejected:
                    await db.fetch_one(write, (InvalidatingUUID(int=3),), row=tuple)
                assert rejected.value.dispatch_state == 'not_sent'
                assert rejected.value.connection_invalidated is False
                assert calls == ['int']
                assert await db.fetch_all(
                    'SELECT id FROM uuid_migration ORDER BY id', row=tuple
                ) == [(UUID(int=i),) for i in range(3)]
            finally:
                await migration.execute('DROP TABLE uuid_migration')

    asyncio.run(run())


def test_composite_changes_during_conversion_do_not_dispatch(
    postgres: Postgres,
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from uuid import UUID

    async def migrate() -> None:
        async with postgres.connect() as other:
            await other.execute('ALTER TYPE uuid_pair ADD ATTRIBUTE label text')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TYPE uuid_pair AS (id uuid)')
            try:
                await db.execute('CREATE TEMP TABLE uuid_log(id uuid)')
                write = 'INSERT INTO uuid_log VALUES ($1) RETURNING NULL::uuid_pair'
                for i in range(3):
                    assert await db.fetch_one(write, (UUID(int=i),), row=tuple) == (
                        None,
                    )

                calls = []
                with ThreadPoolExecutor(max_workers=1) as worker:

                    class MigratingUUID(UUID):
                        def __getattribute__(self, name: str) -> object:
                            if name == 'int':
                                calls.append(name)
                                worker.submit(asyncio.run, migrate()).result(timeout=10)
                                db.invalidate_types()
                            return super().__getattribute__(name)

                    with pytest.raises(errors.QueryShapeError) as rejected:
                        await db.fetch_one(write, (MigratingUUID(int=3),), row=tuple)
                assert rejected.value.dispatch_state == 'not_sent'
                assert calls == ['int']
                assert await db.fetch_all(
                    'SELECT id FROM uuid_log ORDER BY id', row=tuple
                ) == [(UUID(int=i),) for i in range(3)]
            finally:
                await db.execute('DROP TYPE uuid_pair')

    asyncio.run(run())


def test_transaction_local_signature_does_not_escape(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE scoped_target(n bigint); CREATE TABLE public.scoped_target(n integer)'
            )
            write = 'INSERT INTO scoped_target VALUES ($1) RETURNING 1'
            try:
                async with db.transaction() as tx:
                    async with tx.transaction() as sp:
                        await sp.execute('SET LOCAL search_path = public, pg_temp')
                        for _ in range(4):
                            assert await sp.fetch_one(write, (1,), row=tuple) == (1,)
                        await sp.rollback()
                    assert await tx.fetch_one(write, (2**40,), row=tuple) == (1,)
                assert await db.fetch_all(
                    'SELECT n FROM pg_temp.scoped_target', row=scalar(int)
                ) == [2**40]
                assert not await db.fetch_all('SELECT n FROM public.scoped_target')
            finally:
                await db.execute('DROP TABLE public.scoped_target')

    asyncio.run(run())


def test_session_ddl_and_wide_signatures(postgres: Postgres) -> None:
    frames = bytearray()

    async def observe(tag: bytes, _body: bytes) -> tuple[bool, bool]:
        frames.extend(tag)
        return True, True

    async def run() -> None:
        async with postgres.intercept(observe) as db:
            await db.execute(
                'CREATE TEMP TABLE station(old_name integer); INSERT INTO station VALUES (7)'
            )
            read = 'SELECT * FROM pg_temp.station'
            for _ in range(4):
                assert await db.fetch_one(read) == {'old_name': 7}
            await db.execute('ALTER TABLE station RENAME COLUMN old_name TO new_name')
            assert await db.fetch_one(read) == {'new_name': 7}
            await db.execute('ALTER TABLE station ALTER new_name TYPE text')
            assert await db.fetch_one(read) == {'new_name': '7'}
            hit = False
            for _ in range(4):
                async with db.transaction() as tx:
                    frames.clear()
                    assert await tx.fetch_one(read) == {'new_name': '7'}
                    hit = bytes(frames) == b'2DCZ'
            assert hit, 'ordinary commits must not prevent automatic preparation'

            columns = ','.join(
                f'{i} AS station_measurement_component_{i}' for i in range(1200)
            )
            await db.execute(
                raw_sql('CREATE TEMP VIEW wide_station AS SELECT ' + columns)
            )
            expected = tuple(range(1200))
            for _ in range(5):
                frames.clear()
                assert (
                    await db.fetch_one('SELECT * FROM wide_station', row=tuple)
                    == expected
                )
            assert b'3' not in frames, (
                'serving one wide result must not require repeated eviction'
            )

    asyncio.run(run())


def test_reuse_and_invalidation(postgres: Postgres) -> None:
    frames = bytearray()

    async def observe(tag: bytes, _body: bytes) -> tuple[bool, bool]:
        frames.extend(tag)
        return True, True

    async def run() -> None:
        async with postgres.intercept(observe) as db:
            query = Query('SELECT $n::integer', {'n': 23})
            async with db.prepare(query, row=scalar(int)) as lookup:
                assert await lookup.fetch_one() == await lookup.fetch_one(None) == 23
                assert await lookup.fetch_one({'n': 41}) == 41
                assert await lookup.fetch_one() == 23
            await db.execute('CREATE TEMP TABLE events(n integer)')
            async with db.prepare(
                'INSERT INTO events VALUES ($number) RETURNING n', row=scalar(int)
            ) as insert:
                frames.clear()
                assert await insert.fetch_one({'number': 7}) == 7
                assert frames == b'2DCZ'
                assert (await insert.execute({'number': 8})).row_count == 1
                await db.execute('ALTER TABLE events ALTER n TYPE bigint')
                with pytest.raises(errors.ServerError) as stale:
                    await insert.fetch_one({'number': 9})
                assert stale.value.sqlstate == '0A000'
            with pytest.raises(errors.InterfaceError):
                await insert.execute({'number': 10})
            assert await db.fetch_all(
                'SELECT n FROM events ORDER BY n', row=scalar(int)
            ) == [7, 8]
            async with db.prepare(
                'SELECT $1::int WHERE $1 > 0', row=scalar(int)
            ) as read:
                assert await read.fetch_optional((0,)) is None
                await db.execute('DEALLOCATE ALL')
                with pytest.raises(errors.ServerError) as absent:
                    await read.fetch_one((1,))
                assert absent.value.sqlstate == '26000'
            async with db.prepare(
                "SELECT 'null'::jsonb", row=scalar(), decoding=Decoding(json='document')
            ) as doc:
                assert isinstance(await doc.fetch_one(), JsonDocument)
            async with db.transaction() as tx:
                with pytest.raises(errors.ServerError):
                    async with tx.prepare('SELECT 1/$1::int', row=scalar(int)) as ratio:
                        await ratio.fetch_one((0,))
                await tx.rollback()
            assert (
                await db.fetch_one(
                    "SELECT count(*) FROM pg_prepared_statements WHERE name LIKE '__gres_q_%'",
                    row=scalar(int),
                )
                == 0
            )

    asyncio.run(run())


def test_prepared_rejects_gaps_before_binding(postgres: Postgres) -> None:
    columns = ', '.join(f'${i}::int' for i in (100_000, 65, *range(63, 0, -1)))

    async def run() -> None:
        async with postgres.connect() as db:
            with pytest.raises(errors.EncodingError, match='skip a position') as gap:
                async with db.prepare(raw_sql(f'SELECT {columns}'), row=tuple):
                    pytest.fail('prepared a non-contiguous parameter list')
            assert gap.value.parameter_position == 64
            assert gap.value.phase == 'bind'
            assert gap.value.dispatch_state == 'not_sent'

    asyncio.run(run())


def test_prepared_reports_first_unreferenced_position(postgres: Postgres) -> None:
    columns = ', '.join(f'${i}::int' for i in range(64, 0, -1))

    async def run() -> None:
        async with (
            postgres.connect() as db,
            db.prepare(raw_sql(f'SELECT {columns}'), row=tuple) as stmt,
        ):
            with pytest.raises(
                errors.EncodingError, match='the SQL does not reference it'
            ) as extra:
                await stmt.fetch_one([1] * 1_000_000)
            assert extra.value.parameter_position == 65
            assert extra.value.phase == 'bind'
            assert extra.value.dispatch_state == 'not_sent'

    asyncio.run(run())


def test_handle_cannot_follow_a_pool_lease(postgres: Postgres) -> None:
    async def run() -> None:
        async with (
            postgres.pool(
                max_size=1,
            ) as pool,
            pool.connection() as lease,
            lease.prepare('SELECT $1::int', row=scalar(int)) as statement,
        ):
            assert await statement.fetch_one((3,)) == 3
            async with lease.transaction():
                # The statement belongs to the session, so it runs in its transaction.
                assert await statement.fetch_one((4,)) == 4
            await lease.aclose()
            async with pool.connection() as other:
                with pytest.raises(errors.InterfaceError):
                    await statement.fetch_one((5,))
                assert await other.fetch_one('SELECT 6', row=scalar(int)) == 6

    asyncio.run(run())


def test_scalar_shape_rejects_write_before_execution(postgres: Postgres) -> None:
    from gres import Codec, Identifier

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE shape_writes(n integer)')
            sql = 'INSERT INTO shape_writes VALUES (1) RETURNING n,n+1'
            text = Codec(
                Identifier('pg_catalog', 'text'), str, format='text', encode=str.encode
            )
            for adapters in (None, (text,)):
                with pytest.raises(errors.QueryShapeError) as rejected:
                    await db.fetch_one(sql, row=scalar(int), adapters=adapters)
                assert rejected.value.dispatch_state == 'not_sent'
                assert rejected.value.connection_invalidated is False
            with pytest.raises(errors.QueryShapeError) as rejected:
                async with db.prepare(sql, row=scalar(int)):
                    pytest.fail('prepared handle admitted an invalid scalar shape')
            assert rejected.value.dispatch_state == 'not_sent'
            assert rejected.value.connection_invalidated is False
            assert (
                await db.fetch_one('SELECT count(*) FROM shape_writes', row=scalar(int))
                == 0
            )

    asyncio.run(run())


def test_prepared_factory_and_deferred_admission(postgres: Postgres) -> None:
    async def run() -> None:
        owner = asyncio.current_task()
        failure = ValueError('factory failed')
        calls: list[int] = []

        def project(n: int) -> None:
            assert asyncio.current_task() is owner
            calls.append(n)
            if n < 0:
                raise failure

        async with postgres.connect() as db:
            async with db.prepare(
                'SELECT i AS n FROM generate_series(1, $1::int) i', row=project
            ) as stmt:
                assert await stmt.fetch_one((1,)) is None
                assert await stmt.fetch_optional((0,)) is None
                with pytest.raises(errors.CardinalityError):
                    await stmt.fetch_one((0,))
                with pytest.raises(errors.CardinalityError):
                    await stmt.fetch_optional((2,))
                assert calls == [1]
                delayed = stmt.fetch_one((1,))
            with pytest.raises(errors.InterfaceError):
                await delayed
            async with db.prepare('SELECT $1::int AS n', row=project) as stmt:
                with pytest.raises(ValueError, match='factory failed') as caught:
                    await stmt.fetch_one((-1,))
                assert caught.value is failure
                assert await stmt.fetch_all((2,)) == [None]

    asyncio.run(run())


def test_prepared_factory_failure_preserves_completed_write(
    postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    async def run() -> None:
        failures = [asyncio.CancelledError(), errors.DecodingError('bad row')]

        def project(n: int) -> int:
            if failures:
                raise failures.pop(0)
            return n

        async with postgres.connect() as db:
            await db.execute('CREATE TEMP SEQUENCE receipt')
            await db.execute(
                'CREATE FUNCTION pg_temp.record() RETURNS int LANGUAGE plpgsql AS $$ '
                "BEGIN RAISE NOTICE 'receipt'; RETURN nextval('pg_temp.receipt')::int; END $$"
            )
            with caplog.at_level(logging.INFO, logger='gres.notice'):
                async with db.prepare(
                    'SELECT pg_temp.record() AS n', row=project
                ) as stmt:
                    with pytest.raises(asyncio.CancelledError):
                        await stmt.fetch_one()
                    with pytest.raises(errors.DecodingError) as rejected:
                        await stmt.fetch_optional()
                    assert rejected.value.dispatch_state == 'possibly_sent'
                    assert rejected.value.connection_invalidated is False
                    assert await stmt.fetch_one() == 3
                    assert [
                        r.getMessage()
                        for r in caplog.records
                        if r.name == 'gres.notice'
                    ] == ['receipt'] * 3

    asyncio.run(run())


def test_prepared_exit_preserves_admitted_write(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db, postgres.connect() as monitor:
            await db.execute('CREATE TEMP SEQUENCE dispatch_receipt')
            pid = await db.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            async with asyncio.TaskGroup() as tasks, monitor.transaction() as guard:
                key = await guard.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
                await guard.execute('SELECT pg_advisory_xact_lock($1::bigint)', (key,))
                entered = asyncio.Event()
                close_now = asyncio.Event()

                async def owner() -> None:
                    async with db.prepare(
                        "SELECT nextval('pg_temp.dispatch_receipt') FROM pg_advisory_xact_lock($1::bigint)",
                        row=scalar(int),
                    ) as statement:

                        async def fetch() -> int:
                            return await statement.fetch_one((key,))

                        pending = tasks.create_task(fetch())
                        entered.set()
                        await close_now.wait()
                    assert await pending == 1

                closing = tasks.create_task(owner())
                await entered.wait()
                async with asyncio.timeout(4):
                    while not await guard.fetch_one(
                        'SELECT $2::int = ANY(pg_blocking_pids($1))',
                        (pid, key),
                        row=scalar(bool),
                    ):
                        pass
                close_now.set()
                await asyncio.sleep(0)
                assert not closing.done()
            assert await db.fetch_one(
                'SELECT last_value,is_called FROM pg_temp.dispatch_receipt', row=tuple
            ) == (1, True)

    asyncio.run(run())


@pytest.mark.parametrize(
    'close_connection', [False, True], ids=['cancel-task', 'close-connection']
)
def test_interrupt_dispatched_prepared_write(
    postgres: Postgres, close_connection: bool
) -> None:
    async def run() -> None:
        async with postgres.connect() as monitor, postgres.connect() as writer:
            await monitor.execute('CREATE TABLE prepared_receipts(value bigint)')
            try:
                pid = await writer.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
                async with (
                    monitor.transaction() as holder,
                    writer.prepare(
                        'INSERT INTO prepared_receipts SELECT $1::bigint FROM pg_advisory_xact_lock($1::bigint) RETURNING value',
                        row=scalar(int),
                    ) as statement,
                ):
                    await holder.execute(
                        'SELECT pg_advisory_xact_lock($1::bigint)', (pid,)
                    )

                    async def insert() -> int:
                        return await statement.fetch_one((pid,))

                    pending = asyncio.create_task(insert())
                    try:
                        async with asyncio.timeout(10):
                            while not await holder.fetch_one(
                                'SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))',
                                (pid,),
                                row=scalar(bool),
                            ):
                                pass
                            if close_connection:
                                await writer.aclose()
                                with pytest.raises(errors.Error) as closed:
                                    await pending
                                assert closed.value.connection_invalidated
                            else:
                                pending.cancel()
                                with pytest.raises(asyncio.CancelledError):
                                    await pending
                                await writer.aclose()
                            while await holder.fetch_one(
                                'SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid=$1)',
                                (pid,),
                                row=scalar(bool),
                            ):
                                # pg_stat_activity can cache one transaction's observation.
                                await holder.execute('SELECT pg_stat_clear_snapshot()')
                    finally:
                        if not pending.done():
                            pending.cancel()
                            await asyncio.gather(pending, return_exceptions=True)
                assert (
                    await monitor.fetch_all('SELECT value FROM prepared_receipts') == []
                )
            finally:
                await monitor.execute('DROP TABLE prepared_receipts')

    asyncio.run(run())


def test_execute_discards_unknown_returning_without_discovery(
    postgres: Postgres, recorded_metrics: RecordedMetrics
) -> None:
    async def run() -> None:
        async with postgres.connect(
            decoding=Decoding(unknown='error'), meter_provider=recorded_metrics.provider
        ) as db:
            await db.execute('CREATE TEMP TABLE saved(n int)')
            sql = 'INSERT INTO saved VALUES ($1) RETURNING n::numeric::money'
            async with db.prepare(sql) as stmt:
                assert (await stmt.execute((17,))).row_count == 1
                assert not recorded_metrics.counts(
                    'gres.type_cache.lookups', 'gres.cache.result'
                )
                with pytest.raises(errors.UnsupportedTypeError) as err:
                    await stmt.fetch_one((18,))
                assert err.value.dispatch_state == 'not_sent'
            assert await db.fetch_all('SELECT n FROM saved', row=scalar(int)) == [17]

    asyncio.run(run())


def test_prepared_output_codec_survives_input_format_changes(
    postgres: Postgres,
) -> None:
    from gres import Codec, Identifier

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute("CREATE TYPE pg_temp.phase AS ENUM ('ready')")
            column = Codec(
                Identifier('pg_temp', 'phase'),
                str,
                format='text',
                decode=lambda b: bytes(b).decode().upper(),
            )
            async with db.prepare(
                "SELECT ($1::int4[])[1]::text AS n, 'ready'::pg_temp.phase AS p",
                row=tuple[int, str],
                column_adapters={'p': column},
            ) as stmt:
                assert await stmt.fetch_one(([1],)) == (1, 'READY')
                assert await stmt.fetch_one((['2'],)) == (2, 'READY')
                db.invalidate_types()
                assert await stmt.fetch_one(([3],)) == (3, 'READY')

    asyncio.run(run())
