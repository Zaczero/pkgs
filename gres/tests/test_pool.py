"""Real backend reuse, invalidated leases and cancellation at a saturated pool."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager, nullcontext
from typing import TYPE_CHECKING, Any, Never
from typing import Literal as TypingLiteral

import pytest
from gres import (
    Connection,
    Executor,
    Identifier,
    Literal,
    PgValue,
    Pool,
    Query,
    errors,
    raw_sql,
    scalar,
)

if TYPE_CHECKING:
    from collections.abc import Coroutine, Generator

    from conftest import Postgres, RecordedMetrics
    from gres import PasswordRequest


@contextmanager
def _refuse_tasks() -> Generator[None, None, None]:
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()

    def reject(
        _loop: asyncio.AbstractEventLoop,
        coro: Coroutine[Any, Any, Any] | Generator[Any, None, Any],
        **_kwargs: Any,
    ) -> Never:
        coro.close()
        raise RuntimeError('application task factory refused task')

    loop.set_task_factory(reject)
    try:
        yield
    finally:
        loop.set_task_factory(previous)


@pytest.mark.parametrize('raw_transaction', [False, True], ids=['clean', 'raw'])
def test_release_with_refusing_task_factory(
    postgres: Postgres, raw_transaction: bool
) -> None:
    async def run() -> None:
        async with (
            postgres.connect() as observer,
            postgres.pool(max_size=1, cleanup_timeout=2) as pool,
        ):
            expected = (
                pytest.raises(errors.InterfaceError, match='unfinished raw transaction')
                if raw_transaction
                else nullcontext()
            )
            with _refuse_tasks(), expected as failure:
                async with pool.connection() as conn:
                    pid = await conn.fetch_one(
                        'SELECT pg_backend_pid()', row=scalar(int)
                    )
                    await conn.execute('CREATE TEMP TABLE leased(n int)')
                    if raw_transaction:
                        await conn.execute('BEGIN')
                        assert (
                            await observer.fetch_one(
                                'SELECT state FROM pg_stat_activity WHERE pid=$1',
                                (pid,),
                                row=scalar(str),
                            )
                            == 'idle in transaction'
                        )
            if failure is not None:
                assert failure.value.transaction_outcome == 'rolled_back'
                assert (
                    await observer.fetch_one(
                        'SELECT state FROM pg_stat_activity WHERE pid=$1',
                        (pid,),
                        row=scalar(str),
                    )
                    == 'idle'
                )
            async with pool.connection(timeout=2) as conn:
                assert await conn.fetch_one(
                    "SELECT pg_backend_pid(), to_regclass('pg_temp.leased') IS NULL",
                    row=tuple,
                ) == (pid, True)

    asyncio.run(run())


@pytest.mark.parametrize('kind', ['pool', 'connection'])
def test_close_with_refusing_task_factory(
    postgres: Postgres, kind: TypingLiteral['pool', 'connection']
) -> None:
    async def run() -> None:
        async with postgres.connect() as observer:
            if kind == 'pool':
                resource = postgres.pool(min_size=1, max_size=1)
            else:
                resource = postgres.connect()
            async with resource:
                pid = await resource.fetch_one(
                    'SELECT pg_backend_pid()', row=scalar(int)
                )
                with _refuse_tasks():
                    await resource.aclose()
                if isinstance(resource, Pool):
                    assert resource.stats.idle == resource.stats.pending_cleanup == 0
            # Client retirement can complete just before PostgreSQL reaps its backend.
            async with asyncio.timeout(2):
                while await observer.fetch_one(  # ruff: ignore[async-busy-wait] - PostgreSQL exposes no backend-exit event.
                    'SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid=$1)',
                    (pid,),
                    row=scalar(bool),
                ):
                    await asyncio.sleep(0.01)

    asyncio.run(run())


def test_operation_telemetry(postgres: Postgres) -> None:
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import Histogram, InMemoryMetricReader
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    exporter = InMemorySpanExporter()
    traces = TracerProvider()
    traces.add_span_processor(SimpleSpanProcessor(exporter))
    reader = InMemoryMetricReader()
    metrics = MeterProvider(metric_readers=[reader])
    parent_tracer = traces.get_tracer('application')

    async def run() -> None:
        async with Pool(
            host=postgres.host,
            port=postgres.port,
            dbname='postgres',
            user='gres_test',
            password=postgres.password,
            sslrootcert=postgres.cert,
            max_size=1,
            tracer_provider=traces,
            meter_provider=metrics,
        ) as pool:
            with parent_tracer.start_as_current_span('application-request') as parent:
                parent_id = parent.get_span_context().span_id
                async with pool.stream(
                    'SELECT $1::text AS private_column FROM generate_series(1,2)',
                    ('private-argument',),
                    row=tuple,
                ) as rows:
                    assert await anext(rows) == ('private-argument',)
                    assert await anext(rows) == ('private-argument',)
                    assert not exporter.get_finished_spans()
                    waiting = asyncio.create_task(pool.fetch_one('SELECT 42'))
                    await asyncio.sleep(0)
                    assert pool.stats.waiters == 1
                    waiting.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await waiting
                with pytest.raises(errors.ServerError):
                    await pool.execute('SELECT $1::integer', ('private-error',))
                async with pool.stream_arrow('SELECT 1 WHERE false') as empty:
                    assert await anext(empty, None) is None
                async with pool.stream_arrow('SELECT 1') as batches:
                    assert (await anext(batches)).num_rows == 1
                async with postgres.connect() as plain:
                    await plain.execute('SELECT 1')
        spans = [
            s
            for s in exporter.get_finished_spans()
            if s.instrumentation_scope and s.instrumentation_scope.name == 'gres'
        ]
        assert [
            (s.name, (s.attributes or {})['gres.operation.outcome']) for s in spans
        ] == [
            ('SELECT', 'cancelled'),
            ('SELECT', 'success'),
            ('SELECT', 'error'),
            ('SELECT', 'success'),
            ('SELECT', 'success'),
        ]
        assert (spans[1].attributes or {})[
            'db.query.text'
        ] == 'SELECT $1::text AS private_column FROM generate_series(1,2)'
        assert (spans[1].attributes or {})['gres.operation.name'] == 'stream'
        assert (spans[1].attributes or {})['db.operation.name'] == 'SELECT'
        assert (spans[1].attributes or {})['db.query.summary'] == 'SELECT'
        assert [[e.name for e in s.events] for s in spans] == [
            [],
            ['gres.stream.first_result'],
            [],
            [],
            ['gres.stream.first_result'],
        ]
        failed = spans[2].attributes or {}
        assert {
            key: failed[key]
            for key in (
                'db.system.name',
                'db.namespace',
                'server.address',
                'server.port',
            )
        } == {
            'db.system.name': 'postgresql',
            'db.namespace': 'postgres',
            'server.address': postgres.host,
            'server.port': postgres.port,
        }
        assert failed['error.type'] == 'gres.errors.DataError'
        assert failed['db.response.status_code'] == '22P02'
        assert 'error.type' not in (spans[0].attributes or {})
        assert all(s.parent and s.parent.span_id == parent_id for s in spans)
        assert (
            spans[1].start_time is not None
            and spans[0].start_time is not None
            and spans[1].start_time <= spans[0].start_time
        )
        data = reader.get_metrics_data()
        assert data is not None
        reports = [
            m
            for resource in data.resource_metrics
            for scope in resource.scope_metrics
            for m in scope.metrics
            if m.name == 'db.client.operation.duration'
        ]
        assert len(reports) == 1
        assert isinstance(reports[0].data, Histogram)
        assert list(reports[0].data.data_points[0].explicit_bounds) == [
            0.001,
            0.005,
            0.01,
            0.05,
            0.1,
            0.5,
            1.0,
            5.0,
            10.0,
        ]
        assert [
            p.attributes.get('db.response.status_code')
            for p in reports[0].data.data_points
            if p.attributes and p.attributes['gres.operation.outcome'] == 'error'
        ] == ['22P02']
        (first,) = (
            m
            for r in data.resource_metrics
            for scope in r.scope_metrics
            for m in scope.metrics
            if m.name == 'gres.stream.first_result.duration'
        )
        assert isinstance(first.data, Histogram)
        assert {
            p.attributes['gres.operation.name']: p.count
            for p in first.data.data_points
            if p.attributes
        } == {'stream': 1, 'stream_arrow': 1}
        (phase_report,) = (
            metric
            for resource in data.resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
            if metric.name == 'gres.pool.phase.duration'
        )
        assert isinstance(phase_report.data, Histogram)
        phases = {}
        for point in phase_report.data.data_points:
            assert point.attributes is not None
            phases[
                point.attributes['gres.pool.phase'],
                point.attributes['gres.operation.outcome'],
            ] = point.count
        assert phases['create', 'success'] == 1
        assert phases['wait', 'success'] == phases['reset', 'success'] == 4
        assert phases['wait', 'cancelled'] == 1
        assert all('private-' not in s.to_json() for s in spans)
        assert 'db.query.text' not in data.to_json()
        assert 'private_column' not in data.to_json()
        with parent_tracer.start_as_current_span('still-owned-by-application'):
            pass
        assert exporter.get_finished_spans()[-1].name == 'still-owned-by-application'

    try:
        asyncio.run(run())
    finally:
        metrics.shutdown()
        traces.shutdown()


def test_query_span_source_boundaries(postgres: Postgres) -> None:
    import pickle

    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    exporter = InMemorySpanExporter()
    traces = TracerProvider()
    traces.add_span_processor(SimpleSpanProcessor(exporter))
    try:

        async def run() -> None:
            async with (
                postgres.connect(tracer_provider=traces) as db,
                db.transaction() as tx,
            ):
                await tx.execute('CREATE TEMP TABLE visible(n int)')
                await tx.execute_many('INSERT INTO visible VALUES ($1)', [(1,), (2,)])
                query = Query('/* leading */ SELECT count(*) FROM visible')
                assert await tx.fetch_one(query, row=scalar(int)) == 2
                async with tx.prepare(
                    'SELECT n FROM visible WHERE n = $1', row=scalar(int)
                ) as prepared:
                    assert await prepared.fetch_one((1,)) == 1
                trusted = raw_sql("SELECT 'hidden-runtime'").bind(())
                await tx.execute(pickle.loads(pickle.dumps(trusted)))  # ruff: ignore[suspicious-pickle-usage] - locally serialized fixture.
                await tx.execute(raw_sql('SELECT $1::text', ('hidden-bind',)))
                await tx.execute(
                    Query('SELECT $1::text, $2, $3 FROM $4').bind((
                        'hidden-bind',
                        Literal('hidden-inline'),
                        Query("'hidden-fragment'"),
                        Identifier('visible'),
                    ))
                )
                await tx.execute('WITH witness AS (SELECT 1) UPDATE visible SET n = n')
            async with postgres.connect(
                tracer_provider=traces, trace_query_text=False
            ) as quiet:
                await quiet.fetch_one('SELECT $1::int', (1,))

        asyncio.run(run())
    finally:
        traces.shutdown()
    spans = exporter.get_finished_spans()
    assert [s.name for s in spans] == [
        'CREATE',
        'BATCH INSERT visible',
        'SELECT visible',
        'SELECT visible',
        'SELECT',
        'SELECT',
        'SELECT',
        'UPDATE',
        'SELECT',
    ]
    assert [(s.attributes or {}).get('db.query.text') for s in spans] == [
        'CREATE TEMP TABLE visible(n int)',
        'INSERT INTO visible VALUES ($1)',
        '/* leading */ SELECT count(*) FROM visible',
        'SELECT n FROM visible WHERE n = $1',
        None,
        'SELECT $1::text',
        'SELECT $1::text, $2, $3 FROM $4',
        'WITH witness AS (SELECT 1) UPDATE visible SET n = n',
        None,
    ]
    assert all('hidden-' not in s.to_json() for s in spans)


def test_template_query_span_keeps_only_static_parts(postgres: Postgres) -> None:
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    templates = pytest.importorskip(
        'string.templatelib', reason='native templates require CPython 3.14+'
    )
    Template, Interpolation = templates.Template, templates.Interpolation

    exporter = InMemorySpanExporter()
    traces = TracerProvider()
    traces.add_span_processor(SimpleSpanProcessor(exporter))

    async def run() -> None:
        async with postgres.connect(tracer_provider=traces) as db:
            await db.execute(
                Template(
                    'SELECT ',
                    Interpolation('secret-bind', 'v'),
                    '::text, ',
                    Interpolation(Literal('secret-inline'), 'v'),
                )
            )

    try:
        asyncio.run(run())
    finally:
        traces.shutdown()
    (span,) = exporter.get_finished_spans()
    assert (span.attributes or {})['db.query.text'] == 'SELECT ?::text, ?'
    assert 'secret-' not in span.to_json()


def test_unsampled_operation_emits_no_query_details(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gres import _telemetry
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.sampling import ALWAYS_OFF

    calls: list[str] = []

    def recorded(_sql: str, _static: bool) -> tuple[None, None]:
        calls.append(_sql)
        return None, None

    monkeypatch.setattr(_telemetry, 'sql_summary', recorded)
    traces = TracerProvider(sampler=ALWAYS_OFF)
    try:

        async def run() -> None:
            async with postgres.connect(tracer_provider=traces) as db:
                assert await db.fetch_one('SELECT $1::int', (1,), row=scalar(int)) == 1

        asyncio.run(run())
    finally:
        traces.shutdown()
    assert calls == []


def test_session_traffic_metrics(
    postgres: Postgres, recorded_metrics: RecordedMetrics
) -> None:
    sent = received = 0

    def request(size: int) -> None:
        nonlocal sent
        sent += size

    async def response(tag: bytes, body: bytes) -> tuple[bool, bool]:
        nonlocal received
        received += 5 + len(body)
        return True, True

    async def run() -> None:
        async with (
            postgres.intercept_port(response, count_request_bytes=request) as port,
            Connection(
                host='127.0.0.1',
                port=port,
                sslmode='disable',
                user='gres_test',
                dbname='postgres',
                password=postgres.password,
                meter_provider=recorded_metrics.provider,
            ) as db,
        ):
            await db.execute('CREATE TEMP TABLE traffic(n int)')
            await db.copy_in('COPY traffic FROM STDIN', [b'1\n' * 12000])
            async with db.transaction() as tx:
                async with tx.transaction() as savepoint:
                    await savepoint.rollback()
                await tx.execute_many('INSERT INTO traffic VALUES ($1)', [(2,), (3,)])
            assert await db.fetch_all(
                'SELECT DISTINCT n FROM traffic ORDER BY n', row=tuple
            ) == [(1,), (2,), (3,)]
            await db.execute('SELECT n FROM traffic WHERE n > 1')

    asyncio.run(run())
    assert recorded_metrics.counts('gres.wire.bytes', 'network.io.direction') == {
        'receive': received,
        'transmit': sent,
    }
    assert recorded_metrics.counts('gres.wire.rows') == {'': 5}
    assert recorded_metrics.counts(
        'gres.transaction.completions', 'gres.transaction.outcome'
    ) == {'committed': 1}


def test_pool_type_invalidation_during_discovery(
    postgres: Postgres, recorded_metrics: RecordedMetrics
) -> None:
    async def run() -> None:
        reads = 0
        held = asyncio.Event()
        resume = asyncio.Event()
        pause = False

        async def observe(tag: bytes, body: bytes) -> tuple[bool, bool]:
            nonlocal reads, pause
            if (
                tag == b'D'
                and b'public' in body
                and any(
                    name in body
                    for name in (
                        b'cache_state',
                        b'renamed_state',
                        b'transient_state',
                        b'final_state',
                    )
                )
            ):
                reads += 1
                if pause:
                    pause = False
                    held.set()
                    await resume.wait()
            return True, True

        async def read(db: Executor) -> PgValue:
            return await db.fetch_one(
                'SELECT state FROM cache_items', row=scalar(PgValue)
            )

        before = Identifier('public', 'cache_state')
        after = Identifier('public', 'renamed_state')
        async with (
            postgres.connect() as admin,
            postgres.intercept_port(observe) as port,
            Pool(
                host='127.0.0.1',
                port=port,
                sslmode='disable',
                user='gres_test',
                dbname='postgres',
                password=postgres.password,
                max_size=2,
                meter_provider=recorded_metrics.provider,
            ) as pool,
            pool.connection() as lease,
        ):
            await postgres.create_opaque_text_type(before)
            await admin.execute(
                "CREATE TABLE cache_items(state cache_state); INSERT INTO cache_items VALUES ('ok')"
            )
            async with pool.connection() as second:
                assert (await read(second)).type == before
            async with pool.connection() as again:
                assert (await read(again)).type == before and reads == 1
            original = await read(lease)
            assert (await read(lease)) == original and reads == 2
            lease.invalidate_types()
            pause = True
            pending = asyncio.create_task(read(lease))
            try:
                await held.wait()
                await admin.execute('ALTER TYPE cache_state RENAME TO renamed_state')
                pool.invalidate_types()
            finally:
                resume.set()
            assert (await pending).type == before
            assert (await read(lease)).type == after
            assert (await read(lease)).type == after and reads == 4
            async with pool.connection() as second:
                assert (await read(second)).type == after and reads == 5
            cache = recorded_metrics.counts(
                'gres.type_cache.lookups', 'gres.cache.result'
            )
            assert cache['hit'] >= 2 and cache['miss'] >= 5
            assert original.type == before

            async with lease.transaction() as tx:
                async with tx.transaction() as sp:
                    await sp.execute(
                        'ALTER TYPE renamed_state RENAME TO transient_state'
                    )
                    sp.invalidate_types()
                    transient = await read(sp)
                    assert transient.type == Identifier('public', 'transient_state')
                    await sp.rollback()
                assert (await read(tx)).type == after
                with pytest.raises(errors.InterfaceError):
                    sp.invalidate_types()
            assert (await read(lease)).type == after

            async with lease.transaction(isolation='repeatable_read') as snapshot:
                assert (await read(snapshot)).type == after
                await admin.execute('ALTER TYPE renamed_state RENAME TO final_state')
                pool.invalidate_types()
                # Refresh metadata under the *old* MVCC snapshot; never publish it on COMMIT.
                assert (await read(snapshot)).type == after
            assert (await read(lease)).type == Identifier('public', 'final_state')

    asyncio.run(run())


def test_type_cache_spans_transactions_and_follows_session_ddl(
    postgres: Postgres, recorded_metrics: RecordedMetrics
) -> None:
    span = Identifier('public', 'span_state')
    renamed = Identifier('public', 'span_renamed')

    async def run() -> None:
        await postgres.create_opaque_text_type(span)
        async with postgres.connect(meter_provider=recorded_metrics.provider) as db:
            await db.execute(
                "CREATE TABLE span_items(state span_state); INSERT INTO span_items VALUES ('ok')"
            )

            async def read(executor: Executor) -> Identifier:
                value = await executor.fetch_one(
                    'SELECT state FROM span_items', row=scalar(PgValue)
                )
                return value.type

            def misses() -> float:
                counts = recorded_metrics.counts(
                    'gres.type_cache.lookups', 'gres.cache.result'
                )
                return counts.get('miss', 0)

            # A transaction per request reads each type once per session.
            async with db.transaction() as tx:
                assert await read(tx) == span
            warm = misses()
            for _ in range(3):
                async with db.transaction() as tx:
                    assert await read(tx) == span
            assert await read(db) == span
            async with db.transaction() as tx:
                await tx.execute('CREATE TEMP TABLE scratch(n int) ON COMMIT DROP')
                assert await read(tx) == span
            assert misses() == warm

            # This session's own DDL needs no explicit invalidation, even rolled back.
            await db.execute('ALTER TYPE span_state RENAME TO span_renamed')
            assert await read(db) == renamed
            async with db.transaction() as tx:
                await tx.execute('ALTER TYPE span_renamed RENAME TO span_transient')
                assert await read(tx) == Identifier('public', 'span_transient')
                await tx.rollback()
            assert await read(db) == renamed
            async with db.transaction() as tx:
                async with tx.transaction() as savepoint:
                    await savepoint.execute(
                        'ALTER TYPE span_renamed RENAME TO span_transient'
                    )
                    assert await read(savepoint) == Identifier(
                        'public', 'span_transient'
                    )
                    await savepoint.rollback()
                assert await read(tx) == renamed
            assert await read(db) == renamed

            # Temporary types are read once, until DISCARD TEMP drops them.
            await db.execute("CREATE TYPE pg_temp.mood AS ENUM ('ok', 'sad')")
            temporary = misses()
            for _ in range(3):
                assert (
                    await db.fetch_one("SELECT 'sad'::pg_temp.mood", row=scalar(str))
                    == 'sad'
                )
            assert misses() == temporary + 1
            await db.execute("DISCARD TEMP; CREATE TYPE pg_temp.mood AS ENUM ('calm')")
            assert (
                await db.fetch_one("SELECT 'calm'::pg_temp.mood", row=scalar(str))
                == 'calm'
            )

    asyncio.run(run())


def test_one_slot_reset_and_admission(postgres: Postgres) -> None:
    async def run() -> None:
        async with Pool(
            host=postgres.host,
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
            max_size=1,
            max_waiters=1,
        ) as pool:
            entered = asyncio.Event()

            async def wait_for_lease() -> None:
                entered.set()
                async with pool.connection():
                    pytest.fail('waiter acquired an occupied slot')

            async with pool.connection() as first:
                pid = await first.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
                await first.execute(
                    'CREATE TEMP TABLE prior(n int); LISTEN old_channel; BEGIN'
                )
                with pytest.raises(errors.ServerError):
                    await first.execute('SELECT 1/0')
                waiter = asyncio.create_task(wait_for_lease())
                await entered.wait()
                with pytest.raises(errors.PoolBusyError):
                    async with pool.connection():
                        pass
                waiter.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await waiter
                await first.execute('ROLLBACK')
            with pytest.raises(
                errors.InterfaceError, match='unfinished raw transaction'
            ) as failure:
                await pool.execute('BEGIN')
            assert failure.value.transaction_outcome == 'rolled_back'
            async with pool.connection() as second:
                with pytest.raises(errors.InterfaceError):
                    await first.fetch_one('SELECT 1')
                with pytest.raises(errors.InterfaceError):
                    await first.open()
                assert await second.fetch_one(
                    "SELECT pg_backend_pid(),to_regclass('pg_temp.prior') IS NULL,NOT EXISTS (SELECT FROM pg_listening_channels())",
                    row=tuple,
                ) == (pid, True, True)
                await second.aclose()
                async with pool.connection() as third:
                    assert (
                        await third.fetch_one(
                            'SELECT pg_backend_pid()', row=scalar(int)
                        )
                        == pid
                    )
        with pytest.raises(errors.InterfaceError):
            async with pool.connection():
                pass

    asyncio.run(run())


def test_failed_explicit_lease_reset_replaces_session(
    postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    async def run() -> None:
        paused = asyncio.Event()
        disconnect = asyncio.Event()

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            if tag == b'C' and body == b'DISCARD SEQUENCES\0' and not paused.is_set():
                paused.set()
                await disconnect.wait()
                return False, False
            return True, True

        async with (
            postgres.intercept_port(forward) as port,
            Pool(
                host='127.0.0.1',
                port=port,
                sslmode='disable',
                user='gres_test',
                dbname='postgres',
                password=postgres.password,
                max_size=1,
                max_waiters=1,
            ) as pool,
        ):
            try:
                async with pool.connection() as conn:
                    old = await conn.fetch_one(
                        'SELECT pg_backend_pid()', row=scalar(int)
                    )
                await asyncio.wait_for(paused.wait(), 2)
                scrubbing = pool.stats
                assert (scrubbing.idle, scrubbing.in_use, scrubbing.resetting) == (
                    0,
                    0,
                    1,
                )
                with pytest.raises(errors.TimeoutError, match='checkout deadline'):
                    async with pool.connection(timeout=0.01):
                        pytest.fail('a scrubbed session was not available')
                disconnect.set()
                async with pool.connection(timeout=2) as conn:
                    assert (
                        await conn.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
                        != old
                    )
            finally:
                disconnect.set()
        assert pool.stats.pending_cleanup == 0

    asyncio.run(run())
    assert [r.getMessage() for r in caplog.records if r.name == 'gres.pool'] == [
        'Retiring connection after pool reset failed (ConnectionError)'
    ]


def test_lost_worker_reset_before_next_query(postgres: Postgres) -> None:
    """A queued operation must not inherit the previous operation's dispatch state."""

    async def run() -> None:
        paused = asyncio.Event()
        disconnect = asyncio.Event()

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            if tag == b'C' and body == b'DISCARD SEQUENCES\0' and not paused.is_set():
                paused.set()
                await disconnect.wait()
                return False, False
            return True, True

        async with (
            postgres.intercept_port(forward) as port,
            Pool(
                host='127.0.0.1',
                port=port,
                sslmode='disable',
                user='gres_test',
                password=postgres.password,
                dbname='postgres',
                max_size=1,
            ) as pool,
        ):
            try:
                assert await pool.fetch_one('SELECT 1', row=scalar(int)) == 1
                await asyncio.wait_for(paused.wait(), 3)
                between = pool.stats
                async with pool.connection() as lease:
                    # Resume the proxy only once this task yields in its first query.
                    asyncio.get_running_loop().call_soon(disconnect.set)
                    with pytest.raises(errors.ConnectionError) as lost:
                        await lease.execute('SELECT 2')
                assert lost.value.dispatch_state == 'not_sent'
                assert lost.value.connection_invalidated
                assert (between.idle, between.resetting, between.pending_cleanup) == (
                    0,
                    1,
                    1,
                )
                assert await pool.fetch_one('SELECT 3', row=scalar(int)) == 3
            finally:
                disconnect.set()

    asyncio.run(run())


def test_reset_restores_string_binding_mode(postgres: Postgres) -> None:
    """A one-shot borrow must restore the SQL lexer's mode before the next bind."""

    async def run() -> None:
        async with Pool(
            host=postgres.host,
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
            max_size=1,
        ) as pool:
            if (
                await pool.fetch_one('SHOW server_version_num', row=scalar(int))
                >= 190000
            ):
                pytest.skip(
                    'PostgreSQL 19 no longer supports nonstandard string literals'
                )
            await pool.execute(
                "SELECT set_config('standard_conforming_strings', 'off', false)"
            )
            assert await pool.fetch_one(
                r"SELECT 'directory\'::text, $n::int", {'n': 7}, row=tuple
            ) == ('directory\\', 7)

    asyncio.run(run())


def test_reset_keeps_only_automatic_statements(postgres: Postgres) -> None:
    """Session state never reaches the next borrower; Gres's own statements may."""
    survivor = 'SELECT $1::integer AS survivor'
    state = (
        "SELECT current_setting('application_name'),"
        ' NOT EXISTS (SELECT FROM pg_listening_channels()),'
        " NOT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory'"
        '   AND pid = pg_backend_pid()),'
        ' count(*) FILTER (WHERE from_sql OR name LIKE %s),'
        ' count(*) FILTER (WHERE statement = %s)'
        ' FROM pg_prepared_statements'
    )

    async def run() -> None:
        async with Pool(
            host=postgres.host,
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
            max_size=1,
        ) as pool:
            check = state % ("'\\_\\_gres\\_q\\_%'", f"'{survivor}'")

            # Inspect without entering the bounded cache: the observer itself could evict
            # the survivor on its second sighting and make a successful reset look like a loss.
            async def borrowed_state(sightings: int = 1) -> tuple[object, ...]:
                for key in range(sightings):
                    assert (
                        await pool.fetch_one(survivor, (key,), row=scalar(int)) == key
                    )
                return await pool.fetch_one(check, row=tuple, prepare=False)

            # The second sighting prepares the statement; a reset that dropped it
            # would leave one later sighting unprepared.
            clean = await borrowed_state(2)
            assert clean[1:] == (True, True, 0, 1)
            async with pool.connection() as lease:
                await lease.execute(
                    "SELECT pg_advisory_lock(7), set_config('application_name', 'leaked', false)"
                )
                await lease.execute('LISTEN leaked')
            # Server state is cleared; the automatic statement is still prepared.
            assert await borrowed_state() == clean
            # A one-operation lease hands its reset to the session worker; the next borrower
            # queues behind that reset and still finds a clean session.
            await pool.execute(
                "SELECT pg_advisory_lock(7), set_config('application_name', 'leaked', false)"
            )
            await pool.execute('LISTEN leaked')
            assert await borrowed_state() == clean

            # Statements outside the automatic cache force a complete DISCARD ALL.
            async with pool.connection() as lease:
                await lease.execute('PREPARE leaked AS SELECT 1')
            assert await pool.fetch_one(check, row=tuple, prepare=False) == (
                *clean[:4],
                0,
            )

            async with pool.connection() as lease:
                held = lease.prepare('SELECT 2', row=scalar(int))
                assert await (await held.__aenter__()).fetch_one() == 2
            assert await pool.fetch_one(check, row=tuple, prepare=False) == (
                *clean[:4],
                0,
            )
            await held.__aexit__(None, None, None)

    asyncio.run(run())


def test_reset_preserves_automatic_statements_across_transactions(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        statement = 'SELECT $1::integer AS value'
        integer = scalar(int)
        prepared = 'SELECT count(*) FROM pg_prepared_statements WHERE statement = $1'
        async with postgres.pool(max_size=1) as pool:
            for value in range(3):
                async with pool.transaction() as tx:
                    assert await tx.fetch_one(statement, (value,), row=integer) == value

            # Inspect after the final transaction has returned its session. The repeated
            # statement must not require another Parse/Describe on the next checkout.
            async def retained() -> int:
                return await pool.fetch_one(
                    prepared, (statement,), row=integer, prepare=False
                )

            assert await retained() == 1

            async with pool.transaction() as tx:
                await tx.execute('SET LOCAL search_path TO pg_catalog')
                assert await tx.fetch_one(statement, (7,), row=integer) == 7
            # A transaction-local setting really invalidates the kept signatures.
            assert await retained() == 0

    asyncio.run(run())


@pytest.mark.parametrize(
    'factory',
    [
        'default',
        pytest.param(
            'eager',
            marks=pytest.mark.skipif(
                not hasattr(asyncio, 'eager_task_factory'),
                reason='eager tasks need CPython 3.12+',
            ),
        ),
        'refusing',
    ],
)
def test_retiring_producer_holds_pool_slot(
    postgres: Postgres,
    factory: TypingLiteral['default', 'eager', 'refusing'],
    recorded_metrics: RecordedMetrics,
) -> None:
    from threading import Event

    from arro3.core import Schema

    async def run() -> None:
        loop = asyncio.get_running_loop()
        if factory == 'eager':
            eager_factory = getattr(asyncio, 'eager_task_factory', None)
            assert eager_factory is not None
            loop.set_task_factory(eager_factory)
        entered = asyncio.Event()
        unblock = Event()

        class Source:
            def __arrow_c_stream__(self, requested_schema: object = None) -> object:
                loop.call_soon_threadsafe(entered.set)
                if not unblock.wait(5):
                    raise AssertionError('producer not released')
                return Schema([]).empty_table().__arrow_c_stream__(requested_schema)

        async with (
            Pool(
                host=postgres.host,
                port=postgres.port,
                dbname='postgres',
                user='gres_test',
                password=postgres.password,
                sslrootcert=postgres.cert,
                max_size=1,
                max_waiters=0,
                cleanup_timeout=0.1,
                meter_provider=recorded_metrics.provider,
            ) as pool,
            pool.connection() as lease,
        ):
            await lease.execute('CREATE TEMP TABLE importing(n int)')
            transfer = asyncio.create_task(
                lease.copy_from_arrow('importing', Source(), columns=['n'])
            )
            try:
                await asyncio.wait_for(entered.wait(), 2)
                transfer.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await transfer
                with _refuse_tasks() if factory == 'refusing' else nullcontext():
                    with pytest.raises(
                        errors.TimeoutError, match='pool connection cleanup'
                    ):
                        await lease.aclose()
                    task = asyncio.current_task()
                    assert task is not None
                    loop.call_soon(task.cancel)
                    with pytest.raises(asyncio.CancelledError):
                        await lease.aclose()
                    held = pool.stats
                    assert (held.in_use, held.closing, held.pending_cleanup) == (
                        0,
                        1,
                        1,
                    )
                    with pytest.raises(errors.PoolBusyError):
                        async with pool.connection():
                            pass
                    with pytest.raises(errors.TimeoutError, match='pool cleanup'):
                        await pool.aclose()
            finally:
                unblock.set()
                await asyncio.gather(transfer, return_exceptions=True)
            await lease.aclose()
            await pool.aclose()
            assert pool.stats.closing == pool.stats.pending_cleanup == 0
            assert held.closing == 1

    asyncio.run(run())
    assert recorded_metrics.counts(
        'gres.cleanup.wait_timeouts', 'gres.cleanup.action'
    ) == {'pool_connection': 1, 'pool': 1}


def test_cancelled_password_provider_holds_capacity(postgres: Postgres) -> None:
    from contextvars import ContextVar

    async def run() -> None:
        context = ContextVar[str]('caller')
        context.set('pool opening')
        entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        calls: list[str] = []

        async def provider(_: PasswordRequest) -> str:
            calls.append(context.get())
            if len(calls) == 2:
                entered.set()
                try:
                    await asyncio.Future[None]()
                except asyncio.CancelledError:
                    cancelled.set()
                    await release.wait()
            return postgres.password

        async with (
            Pool(
                host='localhost',
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                password=provider,
                sslrootcert=postgres.cert,
                max_size=2,
                cleanup_timeout=0.1,
            ) as pool,
            pool.connection() as first,
        ):
            context.set('borrower')
            query = asyncio.create_task(pool.execute('SELECT 1'))
            try:
                await entered.wait()
                query.cancel()
                await cancelled.wait()
                with pytest.raises(asyncio.CancelledError):
                    await query
                assert (pool.stats.in_use, pool.stats.closing) == (1, 1)
                with pytest.raises(errors.TimeoutError):
                    await pool.execute('SELECT 1', timeout=0.05)
                assert calls == ['pool opening'] * 2
            finally:
                release.set()
                await asyncio.gather(query, return_exceptions=True)
            assert await pool.fetch_one('SELECT 2', row=scalar(int)) == 2
            assert calls == ['pool opening'] * 3
            assert await first.fetch_one('SELECT 3', row=scalar(int)) == 3

    asyncio.run(run())


@pytest.mark.parametrize('minimum', [0, 2])
def test_idle_expiry_and_maintained_floor(postgres: Postgres, minimum: int) -> None:
    async def run() -> None:
        app = f'gres-floor-{minimum}'
        async with (
            postgres.connect() as monitor,
            Pool(
                host=postgres.host,
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                password=postgres.password,
                sslrootcert=postgres.cert,
                application_name=app,
                min_size=minimum,
                max_size=3,
                max_idle=0.08,
                max_waiters=0,
            ) as pool,
        ):
            assert pool.stats.idle == max(1, minimum)
            async with (
                pool.connection() as one,
                pool.connection() as two,
                pool.connection() as three,
            ):
                before = {
                    await lease.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
                    for lease in (one, two, three)
                }
                assert len(before) == 3 and pool.stats.in_use == 3

            async def inventory(*, excluded: int | None = None) -> set[int]:
                # Observe the server, not a checkout: borrowing here could itself create the replacement.
                async with asyncio.timeout(4):
                    while True:
                        seen = set(
                            await monitor.fetch_all(
                                'SELECT pid FROM pg_stat_activity WHERE application_name=$1',
                                (app,),
                                row=scalar(int),
                            )
                        )
                        if (
                            len(seen) == minimum
                            and excluded not in seen
                            and pool.stats.idle == minimum
                        ):
                            return seen
                        await asyncio.sleep(0.015)

            retained = await inventory()
            assert retained <= before
            if retained:
                victim = next(iter(retained))
                assert await monitor.fetch_one(
                    'SELECT pg_terminate_backend($1, 5000)', (victim,), row=scalar(bool)
                )
                replaced = await inventory(excluded=victim)
                assert replaced & retained == retained - {victim}
                async with pool.connection() as borrowed:
                    assert (
                        await borrowed.fetch_one(
                            'SELECT pg_backend_pid()', row=scalar(int)
                        )
                        in replaced
                    )

    asyncio.run(run())


def test_shutdown_during_floor_replacement(postgres: Postgres) -> None:
    async def run() -> None:
        authenticating = asyncio.Event()
        release = asyncio.Event()
        hold = False

        async def forward(tag: bytes, _body: bytes) -> tuple[bool, bool]:
            if hold and tag == b'R':
                authenticating.set()
                await release.wait()
            return True, True

        async with (
            postgres.intercept_port(forward) as port,
            postgres.connect() as observer,
        ):
            pool = Pool(
                host='127.0.0.1',
                port=port,
                sslmode='disable',
                user='gres_test',
                dbname='postgres',
                password=postgres.password,
                min_size=1,
                max_size=1,
            )
            try:
                await pool.open()
                async with pool.connection() as lease:
                    pid = await lease.fetch_one(
                        'SELECT pg_backend_pid()', row=scalar(int)
                    )
                hold = True
                assert await observer.fetch_one(
                    'SELECT pg_terminate_backend($1,5000)', (pid,), row=scalar(bool)
                )
                await asyncio.wait_for(authenticating.wait(), 3)
                assert pool.stats.connecting == 1 and pool.stats.idle == 0
                await asyncio.wait_for(pool.aclose(), 2)
                assert (
                    pool.stats.connecting
                    == pool.stats.closing
                    == pool.stats.pending_cleanup
                    == 0
                )
                with pytest.raises(errors.InterfaceError):
                    async with pool.connection():
                        pass
            finally:
                release.set()
                await pool.aclose()

    asyncio.run(run())


def test_pool_executes_in_the_borrowed_scope(postgres: Postgres) -> None:
    from typing import assert_type

    async def ids(executor: Executor) -> list[int]:
        return assert_type(
            await executor.fetch_all(
                'SELECT n FROM pooled_events ORDER BY n', row=scalar(int)
            ),
            list[int],
        )

    async def run() -> None:
        async with Pool(
            host=postgres.host,
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
            max_size=1,
        ) as pool:
            await pool.execute('CREATE TABLE pooled_events(n int PRIMARY KEY)')
            async with pool.transaction() as tx:
                await tx.execute('INSERT INTO pooled_events VALUES ($1)', (11,))
                async with tx.transaction() as part:
                    await part.execute('INSERT INTO pooled_events VALUES (12)')
                    await part.rollback()
                assert await ids(tx) == [11]
                waiting = pool.transaction(timeout=0.04)
                with pytest.raises(errors.TimeoutError) as queue:
                    async with waiting:
                        pytest.fail('second transaction obtained the same slot')
                assert (
                    queue.value.dispatch_state == 'not_sent' and waiting.outcome is None
                )
            assert tx.outcome == 'committed' and await ids(pool) == [11]
            aborted = pool.transaction()
            marker = LookupError('rollback this transaction')

            async def fail_after_insert() -> None:
                async with aborted:
                    await aborted.execute('INSERT INTO pooled_events VALUES (13)')
                    raise marker

            with pytest.raises(LookupError) as caught:
                await fail_after_insert()
            assert caught.value is marker
            assert aborted.outcome == 'rolled_back'
            await pool.copy_in('COPY pooled_events(n) FROM STDIN', [b'14\n'])
            async with pool.stream_arrow(
                'SELECT n FROM pooled_events ORDER BY n'
            ) as stream:
                batch = await anext(stream)
                assert pool.stats.in_use == 1
            assert pool.stats.in_use == 0 and batch.column(0).to_pylist() == [11, 14]
            async with pool.copy_out(
                'COPY (SELECT n FROM pooled_events ORDER BY n) TO STDOUT'
            ) as output:
                assert b''.join([chunk async for chunk in output]) == b'11\n14\n'
            assert await ids(pool) == [11, 14]

    asyncio.run(run())


def test_pool_reuses_backend_with_field_limit(postgres: Postgres) -> None:
    async def run() -> None:
        async with Pool(
            host=postgres.host,
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
            max_size=1,
            max_value_bytes=4,
        ) as pool:
            pid = await pool.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            with pytest.raises(errors.DecodingError, match='max_value_bytes'):
                await pool.fetch_one("SELECT 'abcde'::text", row=scalar(str))
            assert (
                await pool.fetch_one('SELECT pg_backend_pid()', row=scalar(int)) == pid
            )
            with pytest.raises(
                errors.EncodingError, match='max_value_bytes'
            ) as rejected:
                await pool.execute('SELECT $1::text', ('abcde',))
            assert rejected.value.dispatch_state == 'not_sent'
            assert (
                await pool.fetch_one('SELECT $1::text', ('abcd',), row=scalar(str))
                == 'abcd'
            )

    asyncio.run(run())


def test_query_spends_one_deadline_across_checkout(postgres: Postgres) -> None:
    async def run() -> None:
        async with Pool(
            host=postgres.host,
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
            max_size=1,
        ) as pool:
            entered = asyncio.Event()

            async def delayed_query() -> None:
                entered.set()
                await pool.execute('SELECT pg_sleep(0.4)', timeout=0.6)

            async with pool.connection():
                task = asyncio.create_task(delayed_query())
                await entered.wait()
                await asyncio.sleep(0.35)
            with pytest.raises(errors.TimeoutError) as expired:
                await task
            # The statement was cancelled on the server and the session kept.
            assert expired.value.phase is None
            assert expired.value.dispatch_state == 'possibly_sent'
            assert not expired.value.connection_invalidated
            assert await pool.fetch_one('SELECT 7 AS n') == {'n': 7}

    asyncio.run(run())


def test_failed_pool_open_can_retry(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run() -> None:
        # Only the second connection fails, after the first has entered idle inventory.
        authenticated = 0

        async def forward(tag: bytes, _body: bytes) -> tuple[bool, bool]:
            nonlocal authenticated
            if tag == b'Z':
                authenticated += 1
                return authenticated == 1, authenticated == 1
            return True, True

        async with postgres.intercept_port(forward) as port:
            monkeypatch.setenv('PGPORT', str(port))
            pool = Pool(
                host='127.0.0.1',
                user='gres_test',
                dbname='postgres',
                sslmode='disable',
                password=postgres.password,
                min_size=2,
                max_size=2,
            )
            with pytest.raises(errors.ConnectionError):
                await pool.open()
            assert authenticated == 2
            assert (
                pool.stats.idle
                == pool.stats.connecting
                == pool.stats.pending_cleanup
                == 0
            )
            monkeypatch.setenv('PGPORT', str(postgres.port))
            async with pool:
                assert pool.stats.idle == 2
                assert await pool.fetch_one('SELECT 42', row=scalar(int)) == 42
            with pytest.raises(errors.InterfaceError):
                await pool.open()

    asyncio.run(run())


def test_pool_checkout_deadline_explains_nested_pool_operations(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        async with postgres.pool(max_size=1) as pool, pool.connection() as conn:
            with pytest.raises(
                errors.TimeoutError,
                match=r'pool checkout deadline expired.*checked-out connection',
            ) as expired:
                await pool.fetch_one('SELECT 1', timeout=0.05)
            assert expired.value.dispatch_state == 'not_sent'
            assert expired.value.phase == 'pool_wait'
            assert await conn.fetch_one('SELECT 1', row=scalar(int)) == 1

    asyncio.run(run())


def test_pool_connect_timeout_is_not_queue_exhaustion(postgres: Postgres) -> None:
    async def run() -> None:
        opening = True

        async def password(_: PasswordRequest) -> str:
            if not opening:
                await asyncio.Future[None]()
            return postgres.password

        async with (
            Pool(
                host='localhost',
                hostaddr='127.0.0.1',
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                sslrootcert=postgres.cert,
                password=password,
                max_size=2,
            ) as pool,
            pool.connection(),
        ):
            # The second physical open may expire before its callback runs.
            opening = False
            with pytest.raises(
                errors.TimeoutError, match='opening a physical connection'
            ) as expired:
                await pool.execute('SELECT 1', timeout=0.15)
            assert isinstance(expired.value, TimeoutError)
            assert (expired.value.phase, expired.value.dispatch_state) == (
                'connect',
                'not_sent',
            )
            assert 'checked-out connection' not in str(expired.value)

    asyncio.run(run())


@pytest.mark.parametrize('pooled', [False, True])
def test_resource_exit_preserves_body_failure(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch, pooled: bool
) -> None:
    async def run() -> None:
        resource = postgres.pool() if pooled else postgres.connect()
        close = resource.aclose

        async def fail() -> None:
            await close()
            raise errors.InterfaceError('cleanup failed')

        monkeypatch.setattr(resource, 'aclose', fail)
        primary = asyncio.CancelledError('body cancelled')
        with pytest.raises(asyncio.CancelledError) as raised:
            async with resource:
                raise primary
        assert raised.value is primary
        assert any('cleanup failed' in note for note in primary.__notes__)
        with pytest.raises(errors.InterfaceError, match='cleanup failed'):
            await resource.__aexit__(None, None, None)

        async def cancel() -> None:
            raise asyncio.CancelledError('fresh cancellation')

        monkeypatch.setattr(resource, 'aclose', cancel)
        with pytest.raises(asyncio.CancelledError, match='fresh cancellation'):
            await resource.__aexit__(ValueError, ValueError('body'), None)

    asyncio.run(run())
