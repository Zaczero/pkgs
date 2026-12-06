"""Scope ownership, durable server effects, and lost commit acknowledgments."""

from __future__ import annotations

import asyncio
from contextvars import ContextVar
from typing import TYPE_CHECKING, Literal, LiteralString

import pytest
from gres import (
    Adapter,
    BatchResult,
    Connection,
    Executor,
    Identifier,
    Json,
    PgValue,
    Query,
    Transaction,
    errors,
    scalar,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    from conftest import Postgres, RecordedMetrics


def test_scope_ownership(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE seen(n int PRIMARY KEY)')
            async with db.transaction(isolation='serializable') as tx:
                # Any handle of the session runs in its innermost open transaction.
                await db.execute('INSERT INTO seen VALUES ($1)', (1,))
                nested = tx.transaction()

                async def fail_nested() -> None:
                    async with nested:
                        await tx.execute('INSERT INTO seen VALUES (2)')
                        with pytest.raises(
                            errors.InterfaceError, match='inner transaction'
                        ):
                            await tx.rollback()
                        await nested.execute('SELECT 1/0')

                with pytest.raises(errors.ServerError):
                    await fail_nested()
                assert nested.outcome == 'rolled_back'
                assert await tx.fetch_all('SELECT n FROM seen', row=scalar(int)) == [1]
                async with tx.transaction() as accepted:
                    await accepted.execute('INSERT INTO seen VALUES (3)')
                assert accepted.outcome == 'released'
            assert tx.outcome == 'committed'
            assert await db.fetch_all(
                'SELECT n FROM seen ORDER BY n', row=scalar(int)
            ) == [1, 3]
            aborted = db.transaction()

            async def exit_aborted() -> None:
                async with aborted:
                    await aborted.execute('DELETE FROM seen')
                    with pytest.raises(errors.ServerError):
                        await aborted.execute('SELECT 1/0')

            with pytest.raises(errors.TransactionLostError, match='rolled back'):
                await exit_aborted()
            assert aborted.outcome == 'rolled_back'
            async with db.transaction() as explicit:
                await explicit.execute('DELETE FROM seen')
                await explicit.rollback()
                await explicit.rollback()
            assert explicit.outcome == 'rolled_back'
            with pytest.raises(errors.InterfaceError, match='already ended'):
                await tx.rollback()
            assert await db.fetch_one('SELECT count(*) FROM seen', row=scalar(int)) == 2
            await db.execute('BEGIN')
            with pytest.raises(errors.InterfaceError, match='raw transaction'):
                async with db.transaction():
                    pytest.fail('must not enter over raw BEGIN')
            await db.execute('ROLLBACK')
            broken = db.transaction()
            with pytest.raises(errors.InterfaceError, match='raw SQL'):
                async with broken:
                    await broken.execute('COMMIT; BEGIN')
            assert broken.outcome == 'committed'

    asyncio.run(run())


def test_repeated_commands(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE seen(n int PRIMARY KEY)')
            async with db.transaction() as tx:
                assert await tx.execute_many('not valid SQL', []) == BatchResult(0, 0)
                assert await tx.execute_many('', [(), ()]) == BatchResult(2, None)
                stmt = Query(
                    'INSERT INTO $target VALUES ($n + $offset) RETURNING n',
                    {
                        'target': Identifier('seen'),
                        'offset': Query('$n::int', {'n': 10}),
                    },
                )
                assert await tx.execute_many(stmt, [{'n': 1}, {'n': 2}]) == BatchResult(
                    2, 2
                )
                with pytest.raises(errors.EncodingError) as missing:
                    await tx.execute_many(stmt, [{}])
                assert missing.value.parameter_name == 'n'
                assert missing.value.phase == 'bind'
                assert str(missing.value) == (
                    'parameter_sets[0]: $n: the SQL references it but no value was supplied'
                )
                assert missing.value.dispatch_state == 'not_sent'
                nested = tx.transaction()

                async def fail_after_insert():
                    yield {'n': 3}
                    with pytest.raises(errors.InterfaceError):
                        await nested.execute('COMMIT')
                    raise ValueError('producer failed')

                async def exit_incomplete() -> None:
                    async with nested:
                        with pytest.raises(ValueError, match='producer failed'):
                            await nested.execute_many(stmt, fail_after_insert())
                        with pytest.raises(
                            errors.InterfaceError, match='requires rollback'
                        ):
                            await nested.execute('COMMIT')

                with pytest.raises(errors.TransactionLostError, match='rolled back'):
                    await exit_incomplete()
                assert nested.outcome == 'rolled_back'
                assert await tx.execute_many(
                    'DELETE FROM seen WHERE n = $1', [(12,), (99,)]
                ) == BatchResult(2, 1)
            assert await db.fetch_all('SELECT n FROM seen', row=scalar(int)) == [11]

    asyncio.run(run())


def test_named_server_conditions(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db, postgres.connect() as other:
            assert repr(db) == '<gres.Connection open>'
            await db.execute(
                'CREATE TEMP TABLE slot(id int PRIMARY KEY, label text NOT NULL, '
                'span int4range, CHECK (id > 0), EXCLUDE USING gist (span WITH &&))'
            )
            await db.execute("INSERT INTO slot VALUES (1, 'a', '[1,5)')")
            with pytest.raises(errors.NotNullViolation) as null:
                await db.execute('INSERT INTO slot VALUES (2, NULL)')
            assert null.value.sqlstate == '23502'
            assert null.value.table_name == 'slot'
            with pytest.raises(errors.CheckViolation) as check:
                await db.execute("INSERT INTO slot VALUES (0, 'b')")
            assert check.value.constraint_name == 'slot_id_check'
            with pytest.raises(errors.ExclusionViolation):
                await db.execute("INSERT INTO slot VALUES (3, 'c', '[4,9)')")
            await db.execute("SET statement_timeout = '20ms'")
            with pytest.raises(errors.QueryCanceled):
                await db.execute('SELECT pg_sleep(5)')
            await db.execute('RESET statement_timeout')
            await other.execute('CREATE TABLE contended(id int)')
            try:
                # PostgreSQL permits temporary-table writes in a read-only transaction.
                with pytest.raises(errors.ReadOnlySqlTransaction):
                    async with db.transaction(read_only=True) as tx:
                        await tx.execute('INSERT INTO contended VALUES (4)')
                async with other.transaction() as holder:
                    assert repr(other) == '<gres.Connection in transaction>'
                    await holder.execute('LOCK TABLE contended')
                    with pytest.raises(errors.LockNotAvailable):
                        async with db.transaction() as tx:
                            await tx.execute('LOCK TABLE contended NOWAIT')
            finally:
                await other.execute('DROP TABLE contended')
        assert repr(db) == '<gres.Connection closed>'

    asyncio.run(run())


def test_batch_executes_the_first_binding_once(postgres: Postgres) -> None:
    async def run() -> None:
        rows: list[dict[str, int]] = []
        calls: list[str] = []

        class First(dict[str, int]):
            def __getitem__(self, key: str) -> int:
                calls.append(key)
                rows[0] = {'id': 99}
                return super().__getitem__(key)

        rows.extend([First(id=1), {'id': 2}])
        async with postgres.connect() as db, db.transaction() as tx:
            await tx.execute('CREATE TEMP TABLE received(id int PRIMARY KEY)')
            assert await tx.execute_many(
                'INSERT INTO received VALUES ($id)', rows
            ) == BatchResult(2, 2)
            assert calls == ['id']
            assert await tx.fetch_all(
                'SELECT id FROM received ORDER BY id', row=scalar(int)
            ) == [1, 2]

    asyncio.run(run())


def test_materialized_batch_order_counts_and_failure_boundary(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        async with postgres.connect(max_value_bytes=4096) as db:
            await db.execute(
                "CREATE TEMP SEQUENCE effects; CREATE TEMP TABLE writes(n int PRIMARY KEY, label text, effect bigint DEFAULT nextval('effects'))"
            )
            async with db.transaction() as tx:
                statement = 'INSERT INTO writes(n,label) VALUES ($n,$label) ON CONFLICT DO NOTHING'
                rows = [{'n': i, 'label': 'a' * 1024} for i in range(150)]
                assert await tx.execute_many(
                    statement, [*rows, rows[-1]]
                ) == BatchResult(151, 150)
                assert await tx.fetch_one(
                    'SELECT count(*), min(effect), max(effect) FROM writes', row=tuple
                ) == (150, 1, 150)
                # The duplicate reaches the server before the oversized field. Later sets
                # must not consume sequence values, which rollback would not restore.
                with pytest.raises(errors.UniqueViolation):
                    async with tx.transaction() as sp:
                        await sp.execute_many(
                            'INSERT INTO writes(n,label) VALUES ($1,$2)',
                            [
                                (200, 'ok'),
                                (201, 'ok'),
                                (149, 'duplicate'),
                                (202, 'x' * 4097),
                                (203, 'not reached'),
                            ],
                        )
                assert await tx.fetch_one(
                    'SELECT last_value FROM effects', row=tuple
                ) == (154,)
                assert await tx.fetch_one(
                    'SELECT count(*) FROM writes WHERE n>=200', row=tuple
                ) == (0,)
                with pytest.raises(
                    errors.EncodingError, match='max_value_bytes'
                ) as failed:
                    async with tx.transaction() as sp:
                        await sp.execute_many(
                            statement,
                            [
                                {'n': 201, 'label': 'ok'},
                                {'n': 202, 'label': 'x' * 4097},
                            ],
                        )
                assert failed.value.parameter_name == 'label'
                assert failed.value.phase == 'encode'
                assert failed.value.dispatch_state == 'possibly_sent'
                assert await tx.fetch_one(
                    'SELECT last_value FROM effects', row=tuple
                ) == (155,)

    asyncio.run(run())


@pytest.mark.parametrize('lead', ['', 'WITH witness AS (SELECT 1) '])
@pytest.mark.parametrize('prepare', [False, True])
def test_materialized_json_batch_uses_bounded_syncs(
    postgres: Postgres, lead: LiteralString, prepare: bool
) -> None:
    async def run() -> None:
        ready = 0

        async def count_ready(tag: bytes, _: bytes) -> tuple[bool, bool]:
            nonlocal ready
            ready += tag == b'Z'
            return True, True

        async with postgres.intercept(count_ready) as db, db.transaction() as tx:
            await tx.execute(
                'CREATE TEMP TABLE documents (id int, doc jsonb, source json,'
                ' path jsonpath, day date)'
            )
            insert = f'{lead}INSERT INTO documents VALUES ($1, $2, $3, $4, $5)'
            before = ready
            assert await tx.execute_many(
                insert,
                [
                    (i, {'key': [i, None, 'é']}, b'{"key":true}', '$.key', '2026-03-01')
                    if i % 2
                    else (i, None, None, None, None)
                    for i in range(1_000)
                ],
                prepare=prepare,
            ) == BatchResult(1_000, 1_000)
            # Count protocol boundaries, not timing or how TCP happens to split a write.
            assert ready - before <= 4
            assert await tx.fetch_one(
                'SELECT count(*), count(doc), count(source), count(path), count(day)'
                ' FROM documents',
                row=tuple,
            ) == (1_000, 500, 500, 500, 500)
            assert await tx.fetch_one(
                'SELECT doc, source, path::text, day::text FROM documents WHERE id = 5',
                row=tuple,
            ) == ({'key': [5, None, 'é']}, {'key': True}, '$."key"', '2026-03-01')

    asyncio.run(run())


def test_materialized_json_batch_reports_first_failure(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE documents (id int PRIMARY KEY, doc jsonb)'
            )
            insert = 'INSERT INTO documents VALUES ($id, $doc)'
            rows = [{'id': i, 'doc': {'n': i}} for i in range(10)]
            malformed = {'id': 12, 'doc': {'n': float('nan')}}
            with pytest.raises(errors.UniqueViolation) as duplicate:
                await db.execute_many(insert, [*rows, rows[3], malformed])
            assert duplicate.value.batch_index == 10
            assert duplicate.value.transaction_outcome == 'rolled_back'
            with pytest.raises(
                errors.EncodingError,
                match=r'parameter_sets\[10\]: \$doc: .*must be finite',
            ) as invalid:
                await db.execute_many(insert, [*rows, malformed, rows[3]])
            assert invalid.value.batch_index == 10
            assert invalid.value.parameter_name == 'doc'
            assert invalid.value.python_type is dict
            assert invalid.value.phase == 'encode'
            assert invalid.value.dispatch_state == 'possibly_sent'
            assert invalid.value.transaction_outcome == 'rolled_back'
            # Carrier admission inspects the whole row before JSON is extracted.
            carrier = PgValue('null', type=Identifier('pg_catalog', 'jsonb'))
            with pytest.raises(errors.EncodingError, match='parameter requires') as raw:
                await db.execute_many(
                    'INSERT INTO documents(doc, id) VALUES ($1, $2)',
                    [({'n': 1}, 1), (malformed['doc'], carrier)],
                )
            assert raw.value.batch_index == 1
            assert raw.value.parameter_position == 2
            assert await db.fetch_all('SELECT * FROM documents') == []

    asyncio.run(run())


@pytest.mark.parametrize('adapter', [False, True])
def test_materialized_json_batch_keeps_callbacks_on_caller_after_receipt(
    postgres: Postgres, adapter: bool
) -> None:
    calls: list[int] = []
    marker = ContextVar('batch_marker', default=False)

    async def run() -> None:
        caller = asyncio.current_task()
        marker.set(True)

        def observe(value: int) -> dict[str, int]:
            assert asyncio.current_task() is caller
            assert marker.get()
            calls.append(value)
            return {'n': value}

        class Document(Json[int]):
            def __getattribute__(self, name: str) -> object:
                if name == 'value':
                    return observe(self.number())
                return super().__getattribute__(name)

            def number(self) -> int:
                return super().value

        adapters = (
            [Adapter(Identifier('pg_catalog', 'jsonb'), int, encode=observe)]
            if adapter
            else None
        )
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE documents (id int PRIMARY KEY, doc jsonb)'
            )
            insert = 'INSERT INTO documents VALUES ($1, $2)'
            first = (1, 1 if adapter else {'n': 1})
            unseen = (2, 2 if adapter else Document(2))
            with pytest.raises(errors.UniqueViolation) as duplicate:
                await db.execute_many(
                    insert, [first, (1, None), unseen], adapters=adapters
                )
            assert duplicate.value.batch_index == 1
            assert calls == ([1] if adapter else [])
            calls.clear()
            assert await db.execute_many(
                insert, [first, unseen, (3, None)], adapters=adapters
            ) == BatchResult(3, 3)
            assert calls == ([1, 2] if adapter else [2])
            assert await db.fetch_all(
                'SELECT doc FROM documents ORDER BY id', row=tuple
            ) == [({'n': 1},), ({'n': 2},), (None,)]

    asyncio.run(run())


def test_cancel_dispatched_batch_does_not_replay_its_prefix(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as writer, postgres.connect() as monitor:
            await monitor.execute(
                'CREATE TABLE batch_receipt(id int, effect bigserial)'
            )
            pid = await writer.fetch_one('SELECT pg_backend_pid()', row=scalar(int))

            async def insert() -> None:
                async with writer.transaction() as tx:
                    await tx.execute_many(
                        'INSERT INTO batch_receipt(id) SELECT $1::int FROM '
                        'pg_advisory_xact_lock(CASE WHEN $1=701 THEN $2::bigint ELSE -$2 END)',
                        [(i, pid) for i in range(1, 4097)],
                    )

            try:
                async with monitor.transaction() as holder:
                    await holder.execute(
                        'SELECT pg_advisory_xact_lock($1::bigint)', (pid,)
                    )
                    task = asyncio.create_task(insert())
                    try:
                        async with asyncio.timeout(10):
                            while not await holder.fetch_one(
                                'SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))',
                                (pid,),
                                row=scalar(bool),
                            ):
                                pass
                            task.cancel()
                            with pytest.raises(asyncio.CancelledError):
                                await task
                            await writer.aclose()
                            while await holder.fetch_one(
                                'SELECT cardinality(pg_blocking_pids($1)) <> 0',
                                (pid,),
                                row=scalar(bool),
                            ):
                                pass
                    finally:
                        if not task.done():
                            task.cancel()
                            await asyncio.gather(task, return_exceptions=True)
                assert (
                    await monitor.fetch_one(
                        'SELECT count(*) FROM batch_receipt', row=scalar(int)
                    )
                    == 0
                )
                # Sequence increments survive rollback and identify the exact executed prefix.
                assert (
                    await monitor.fetch_one(
                        'SELECT last_value FROM batch_receipt_effect_seq',
                        row=scalar(int),
                    )
                    == 700
                )
            finally:
                await monitor.execute('DROP TABLE batch_receipt')

    asyncio.run(run())


def test_batch_cancellation_and_raw_commit(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE seen(n int)')
            async with db.transaction() as tx:
                async with tx.transaction() as sp:
                    parked = asyncio.Event()

                    async def paused():
                        yield (7,)
                        parked.set()
                        await asyncio.Future[None]()

                    task = asyncio.create_task(
                        sp.execute_many('INSERT INTO seen VALUES ($1)', paused())
                    )
                    await parked.wait()
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                    await sp.rollback()
                assert (
                    await tx.fetch_one('SELECT count(*) FROM seen', row=scalar(int))
                    == 0
                )
            scope = db.transaction()

            def once():
                yield ()
                pytest.fail('pulled again after raw COMMIT')

            async def commit_outside_scope() -> None:
                async with scope:
                    await scope.execute_many('COMMIT', once())

            with pytest.raises(errors.InterfaceError, match='raw SQL'):
                await commit_outside_scope()
            assert scope.outcome == 'committed'

    asyncio.run(run())


@pytest.mark.parametrize(
    'cut', ['before_tag', 'after_tag', 'cancel_then_tag', 'timeout_then_tag']
)
def test_lost_commit_sync(
    postgres: Postgres,
    recorded_metrics: RecordedMetrics,
    cut: Literal['before_tag', 'after_tag', 'cancel_then_tag', 'timeout_then_tag'],
) -> None:
    async def run() -> None:
        table = 'gres_commit_' + cut
        confirmed = asyncio.Event()
        deliver = asyncio.Event()
        late = cut.endswith('then_tag')

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            if tag != b'C' or body != b'COMMIT\0':
                return True, True
            if late:
                confirmed.set()
                await deliver.wait()
            return cut != 'before_tag', False

        async with postgres.connect() as observer:
            await observer.execute(f'CREATE TABLE {table}(n int)')
            async with postgres.intercept(
                forward, meter_provider=recorded_metrics.provider
            ) as db:
                tx = db.transaction(timeout=0.5 if cut == 'timeout_then_tag' else None)

                async def insert() -> None:
                    async with tx:
                        await tx.execute(f'INSERT INTO {table} VALUES (1)')

                task = asyncio.create_task(insert())
                if late:
                    await asyncio.wait_for(confirmed.wait(), 5)
                    if cut == 'cancel_then_tag':
                        task.cancel()
                    try:
                        with pytest.raises(
                            asyncio.CancelledError
                            if cut == 'cancel_then_tag'
                            else errors.TimeoutError
                        ):
                            await task
                        assert tx.outcome == 'unknown'
                    finally:
                        deliver.set()
                    await db.aclose()
                else:
                    with pytest.raises(
                        errors.ConnectionError
                        if cut == 'after_tag'
                        else errors.CommitOutcomeUnknownError
                    ):
                        await task
                assert tx.outcome == ('unknown' if cut == 'before_tag' else 'committed')
            assert (
                await observer.fetch_one(
                    f'SELECT count(*) FROM {table}', row=scalar(int)
                )
                == 1
            )

    asyncio.run(run())
    assert recorded_metrics.counts(
        'gres.transaction.completions', 'gres.transaction.outcome'
    ) == {('unknown' if cut == 'before_tag' else 'committed'): 1}


def test_deferred_failure(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE seen(n int UNIQUE DEFERRABLE INITIALLY DEFERRED)'
            )
            tx = db.transaction()
            with pytest.raises(errors.ServerError) as error:
                async with tx:
                    await tx.execute('INSERT INTO seen VALUES (1),(1)')
            assert error.value.sqlstate == '23505' and tx.outcome == 'rolled_back'
            assert await db.fetch_one('SELECT count(*) FROM seen', row=scalar(int)) == 0

    asyncio.run(run())


@pytest.mark.parametrize('idle', [True, False])
def test_scope_expiry(postgres: Postgres, idle: bool) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            tx = db.transaction(timeout=0.1)

            async def expire() -> None:
                async with tx, tx.transaction() as child:
                    if idle:
                        await asyncio.sleep(0.15)
                    with pytest.raises(errors.TimeoutError):
                        await child.execute('SELECT pg_sleep(10)', timeout=None)

            with pytest.raises(errors.TimeoutError):
                await expire()
            assert tx.outcome == ('rolled_back' if idle else 'unknown')

    asyncio.run(run())


def test_no_commit_before_dispatch(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as other, postgres.connect() as db:
            await other.execute('CREATE TABLE closing(n int)')
            tx = db.transaction()

            async def lose_session() -> None:
                async with tx:
                    async with tx.transaction() as saved:
                        await saved.execute('INSERT INTO closing VALUES (1)')
                    assert saved.outcome == 'released'
                    await db.aclose()

            with pytest.raises(errors.TransactionLostError, match='before completion'):
                await lose_session()
            assert tx.outcome == 'rolled_back'
            assert (
                await other.fetch_one('SELECT count(*) FROM closing', row=scalar(int))
                == 0
            )

    asyncio.run(run())


def test_unclosed_child_invalidates_parent(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            tx = db.transaction()

            async def orphan_child() -> None:
                async with tx:
                    child = tx.transaction()
                    await child.__aenter__()

            with pytest.raises(errors.InterfaceError):
                await orphan_child()
            assert tx.outcome == 'unknown'
            with pytest.raises(errors.InterfaceError):
                await db.execute('SELECT 1')

    asyncio.run(run())


def test_ambiguous_raw_rollback(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            tx = db.transaction()
            with pytest.raises(errors.InterfaceError, match='raw SQL'):
                async with tx:
                    await tx.execute('SAVEPOINT local; ROLLBACK TO local; COMMIT')
            assert tx.outcome == 'unknown'

    asyncio.run(run())


def test_operation_timeout_is_not_transaction_lifetime(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect(operation_timeout=0.2) as db:
            async with db.transaction() as tx:
                await asyncio.sleep(0.3)
                async with tx.transaction() as part:
                    assert await part.fetch_one('SELECT 42', row=scalar(int)) == 42
            assert tx.outcome == 'committed'
            async with db.transaction(timeout=None) as bounded_query:
                with pytest.raises(errors.TimeoutError):
                    await bounded_query.execute('SELECT pg_sleep(2)')

    # The timed-out child operation retired its physical session before COMMIT.
    with pytest.raises(errors.TransactionLostError):
        asyncio.run(run())


@pytest.mark.parametrize('copy_failure', [True, False])
def test_primary_error_survives_scope_expiry_during_cleanup(
    postgres: Postgres, copy_failure: bool
) -> None:
    async def run() -> None:
        delayed = asyncio.Event()

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            if (copy_failure and tag == b'E' and b'57014' in body) or (
                not copy_failure and tag == b'C' and body == b'ROLLBACK\0'
            ):
                delayed.set()
                # Keep only cleanup's response on the wire past the work deadline.
                await asyncio.sleep(0.4)
            return True, True

        async with postgres.intercept(forward) as db:
            await db.execute('CREATE TEMP TABLE observations(n int)')
            marker = RuntimeError('application failed')
            tx = db.transaction(timeout=0.25)

            async def fail() -> None:
                async with tx:
                    if copy_failure:

                        def chunks() -> Iterator[bytes]:
                            yield b'1\n'
                            raise marker

                        await tx.copy_in(
                            'COPY observations FROM STDIN', chunks(), timeout=0.2
                        )
                    else:
                        raise marker

            with pytest.raises(RuntimeError) as caught:
                await fail()
            assert caught.value is marker and delayed.is_set()
            assert tx.outcome == ('unknown' if copy_failure else 'rolled_back')

    asyncio.run(run())


def test_timeout_before_execute_is_not_sent(postgres: Postgres) -> None:
    async def run() -> None:
        describe = asyncio.Event()
        release = asyncio.Event()

        async def forward(tag: bytes, _body: bytes) -> tuple[bool, bool]:
            if tag == b't':
                describe.set()
                await release.wait()
            return True, True

        async with postgres.connect() as observer:
            await observer.execute('CREATE TABLE dispatch_cut(n int)')
            async with postgres.intercept(forward) as db:
                try:
                    with pytest.raises(errors.TimeoutError) as failure:
                        await db.fetch_one(
                            'INSERT INTO dispatch_cut VALUES ($1) RETURNING n',
                            (7,),
                            timeout=0.25,
                        )
                    assert describe.is_set()
                    assert (
                        failure.value.dispatch_state == 'not_sent'
                        and failure.value.connection_invalidated
                    )
                finally:
                    release.set()
            assert await observer.fetch_all('SELECT n FROM dispatch_cut') == []

    asyncio.run(run())


def test_nested_transactions_compose(postgres: Postgres) -> None:
    async def record(db: Executor, n: int, *, fail: bool = False) -> None:
        async with db.transaction():
            await db.execute('INSERT INTO seen VALUES ($1)', (n,))
            if fail:
                raise ValueError('rejected')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE seen(n int PRIMARY KEY)')
            # A helper's transaction commits on its own outside a transaction...
            await record(db, 1)
            async with db.transaction() as tx:
                # ...and is a savepoint inside one, whichever handle it receives.
                await record(db, 2)
                with pytest.raises(ValueError, match='rejected'):
                    await record(tx, 3, fail=True)
                async with db.transaction() as inner:
                    await record(inner, 4)
                    await inner.rollback()
                assert inner.outcome == 'rolled_back'
                with pytest.raises(errors.ConfigurationError, match='savepoint'):
                    async with db.transaction(isolation='serializable'):
                        pass
                assert await db.fetch_all(
                    'SELECT n FROM seen ORDER BY n', row=scalar(int)
                ) == [1, 2]
                await tx.rollback()
            assert await db.fetch_all('SELECT n FROM seen', row=scalar(int)) == [1]

    asyncio.run(run())


def test_execute_many_is_atomic_on_every_handle(postgres: Postgres) -> None:
    insert = 'INSERT INTO batch VALUES ($1)'

    async def run() -> None:
        async with postgres.pool(max_size=1) as pool:
            await pool.execute('CREATE TABLE batch(n int PRIMARY KEY)')
            try:
                assert await pool.execute_many(insert, [(1,), (2,)]) == BatchResult(
                    2, 2
                )
                with pytest.raises(errors.UniqueViolation):
                    await pool.execute_many(insert, [(3,), (1,)])
                async with pool.connection() as db:
                    with pytest.raises(errors.UniqueViolation):
                        await db.execute_many(insert, [(4,), (2,)])
                    # The failed batches rolled back as a unit; the session is reusable.
                    assert await db.fetch_all(
                        'SELECT n FROM batch ORDER BY n', row=scalar(int)
                    ) == [1, 2]
                    async with db.transaction():
                        assert await db.execute_many(insert, [(5,)]) == BatchResult(
                            1, 1
                        )
                assert await pool.fetch_all(
                    'SELECT n FROM batch ORDER BY n', row=scalar(int)
                ) == [1, 2, 5]
            finally:
                await pool.execute('DROP TABLE batch')

    asyncio.run(run())


@pytest.mark.parametrize('nested', [False, True])
def test_local_partial_batch_outcome(postgres: Postgres, nested: bool) -> None:
    def inputs() -> Iterator[tuple[object, ...]]:
        yield (1,)
        yield (1.5,)

    async def reject(tx: Transaction) -> None:
        async def batch() -> None:
            async with tx:
                with pytest.raises(errors.EncodingError) as failed:
                    await tx.execute_many(
                        'INSERT INTO outcome_batch VALUES ($1)', inputs()
                    )
                assert failed.value.dispatch_state == 'possibly_sent'
                assert failed.value.connection_invalidated is False
                assert failed.value.transaction_outcome is None

        with pytest.raises(errors.TransactionLostError) as lost:
            await batch()
        assert tx.outcome == 'rolled_back'
        assert lost.value.transaction_outcome == 'rolled_back'
        assert lost.value.dispatch_state == 'possibly_sent'
        assert lost.value.connection_invalidated is False
        assert isinstance(lost.value.__cause__, errors.EncodingError)
        assert lost.value.batch_index == 1

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE outcome_batch(n int)')
            outer = db.transaction()
            if nested:
                async with outer:
                    await outer.execute('INSERT INTO outcome_batch VALUES (10)')
                    await reject(outer.transaction())
                assert outer.outcome == 'committed'
            else:
                await reject(outer)
            assert await db.fetch_all(
                'SELECT n FROM outcome_batch', row=scalar(int)
            ) == ([10] if nested else [])

    asyncio.run(run())


@pytest.mark.parametrize('local', [False, True])
def test_group_failure_index_and_implicit_rollback(
    postgres: Postgres, local: bool
) -> None:
    async def run() -> None:
        async with postgres.pool(max_size=1) as pool:
            async with pool.connection() as db:
                await db.execute('CREATE TEMP TABLE grouped_outcome(n int PRIMARY KEY)')
                pid = await db.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
                inputs = [(1,), (2,), (1.5 if local else 1,), (3,)]
                error = errors.EncodingError if local else errors.UniqueViolation
                with pytest.raises(error) as failed:
                    await db.execute_many(
                        'INSERT INTO grouped_outcome VALUES ($1)', inputs
                    )
                assert failed.value.dispatch_state == 'possibly_sent'
                assert failed.value.connection_invalidated is False
                assert failed.value.transaction_outcome == 'rolled_back'
                assert failed.value.batch_index == 2
                assert await db.fetch_all('SELECT n FROM grouped_outcome') == []
            assert (
                await pool.fetch_one('SELECT pg_backend_pid()', row=scalar(int)) == pid
            )

    asyncio.run(run())


def test_idle_scope_deadline_before_dispatch(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            tx = db.transaction(timeout=0.15)

            async def expire() -> None:
                async with tx:
                    await asyncio.sleep(0.25)

            with pytest.raises(errors.TimeoutError) as failure:
                await expire()
            assert tx.outcome == 'rolled_back'
            assert failure.value.transaction_outcome == 'rolled_back'
            assert failure.value.dispatch_state == 'not_sent'
            assert failure.value.connection_invalidated is True
            with pytest.raises(errors.InterfaceError, match='closed'):
                await db.execute('SELECT 1')

    asyncio.run(run())


@pytest.mark.parametrize('managed', [False, True])
def test_server_idle_termination(postgres: Postgres, managed: bool) -> None:
    async def run() -> None:
        async with postgres.connect() as monitor, postgres.connect() as db:
            pid = await db.fetch_one('SELECT pg_backend_pid()', row=scalar(int))

            async def terminated() -> None:
                async with asyncio.timeout(5):
                    while await monitor.fetch_one(  # ruff: ignore[async-busy-wait] - PostgreSQL exposes no backend-exit event.
                        'SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid = $1)',
                        (pid,),
                        row=scalar(bool),
                    ):
                        await asyncio.sleep(0.02)

            tx = db.transaction()

            async def idle() -> None:
                if managed:
                    async with tx:
                        await tx.execute(
                            "SET LOCAL idle_in_transaction_session_timeout = '75ms'"
                        )
                        await terminated()
                else:
                    await db.execute("SET idle_session_timeout = '75ms'")
                    await terminated()
                    await db.execute('SELECT 1')

            with pytest.raises(errors.ServerError) as failure:
                await idle()
            assert failure.value.sqlstate == ('25P03' if managed else '57P05')
            assert failure.value.dispatch_state == 'not_sent'
            assert failure.value.connection_invalidated is True
            assert failure.value.transaction_outcome == (
                'rolled_back' if managed else None
            )
            assert tx.outcome == ('rolled_back' if managed else None)
            with pytest.raises(errors.InterfaceError, match='closed'):
                await db.execute('SELECT 1')

    asyncio.run(run())


def test_copy_server_error_and_scope_disposition(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE copy_outcome(n int PRIMARY KEY)')
            tx = db.transaction()

            async def fail() -> None:
                async with tx:
                    await tx.copy_in('COPY copy_outcome FROM STDIN', [b'1\n1\n'])

            with pytest.raises(errors.UniqueViolation) as failure:
                await fail()
            assert failure.value.sqlstate == '23505'
            assert failure.value.dispatch_state == 'possibly_sent'
            assert failure.value.connection_invalidated is False
            assert failure.value.transaction_outcome == 'rolled_back'
            assert failure.value.transaction_aborted is True
            assert tx.outcome == 'rolled_back'
            assert await db.fetch_all('SELECT n FROM copy_outcome') == []

    asyncio.run(run())


def test_idle_fatal_arrives_during_commit(postgres: Postgres) -> None:
    async def run() -> None:
        fatal = asyncio.Event()
        commit = asyncio.Event()

        def requests(_size: int) -> None:
            if fatal.is_set():
                commit.set()

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            if tag == b'E' and b'C25P03\0' in body:
                fatal.set()
                await asyncio.wait_for(commit.wait(), 5)
                return True, False
            return True, True

        async with (
            postgres.intercept_port(forward, count_request_bytes=requests) as port,
            Connection(
                host='127.0.0.1',
                port=port,
                sslmode='disable',
                user='gres_test',
                dbname='postgres',
                password=postgres.password,
            ) as db,
        ):
            tx = db.transaction()

            async def fail() -> None:
                async with tx:
                    await tx.execute(
                        "SET LOCAL idle_in_transaction_session_timeout = '75ms'"
                    )
                    await asyncio.wait_for(fatal.wait(), 5)

            with pytest.raises(errors.ServerError) as failure:
                await fail()
            assert commit.is_set()
            assert failure.value.sqlstate == '25P03'
            assert failure.value.dispatch_state == 'not_sent'
            assert failure.value.connection_invalidated is True
            assert failure.value.transaction_outcome == 'rolled_back'
            assert tx.outcome == 'rolled_back'

    asyncio.run(run())


def test_caught_savepoint_error_rolls_back_without_discarding_parent(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            async with db.transaction() as parent:
                nested = parent.transaction()

                async def failed() -> None:
                    async with nested:
                        with pytest.raises(errors.DataError) as statement:
                            await nested.execute('SELECT 1/0')
                        assert statement.value.sqlstate == '22012'
                        assert statement.value.transaction_aborted is True
                        assert statement.value.transaction_outcome is None

                with pytest.raises(errors.TransactionLostError) as lost:
                    await failed()
                assert lost.value.connection_invalidated is False
                assert lost.value.transaction_outcome == 'rolled_back'
                assert nested.outcome == 'rolled_back'
                assert await parent.fetch_one('SELECT 1', row=scalar(int)) == 1
            assert parent.outcome == 'committed'

    asyncio.run(run())
