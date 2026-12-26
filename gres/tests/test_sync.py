"""Live PostgreSQL tests for synchronous Gres connections, queries, transactions, streams, COPY, and signals."""

from __future__ import annotations

import logging
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, NamedTuple, TypedDict

import pytest
from gres import (
    Adapter,
    Codec,
    CompositeBinding,
    Decoding,
    EnumBinding,
    EwkbGeometry,
    Identifier,
    Literal,
    PasswordRequest,
    PgValue,
    Query,
    SyncConnection,
    errors,
    scalar,
)

if TYPE_CHECKING:
    from conftest import Postgres, RecordedMetrics


@dataclass
class Item:
    id: int
    label: str


class ItemTuple(NamedTuple):
    id: int
    label: str


class ItemDict(TypedDict):
    id: int
    label: str


class Status(Enum):
    OPEN = 'open'
    CLOSED = 'closed'


def test_sync_connection_lifecycle_and_queries(postgres: Postgres) -> None:
    db = postgres.sync_connect()
    assert 'unopened' in repr(db)
    db.open()
    db.open()  # idempotent
    assert 'open' in repr(db)
    try:
        assert db.fetch_one('SELECT 1 AS a, $1::text AS b', ('ok',)) == {
            'a': 1,
            'b': 'ok',
        }
        assert db.fetch_one('SELECT 1, $1::text', ('ok',), row=tuple) == (1, 'ok')
        assert db.fetch_one('SELECT 1, $1::text', ('ok',), row=tuple[int, str]) == (
            1,
            'ok',
        )
        assert db.fetch_one(
            'SELECT 7 AS id, $1::text AS label', ('alpha',), row=Item
        ) == Item(7, 'alpha')
        assert db.fetch_one(
            'SELECT 7 AS id, $1::text AS label', ('alpha',), row=ItemTuple
        ) == ItemTuple(7, 'alpha')
        assert db.fetch_one(
            'SELECT 7 AS id, $1::text AS label', ('alpha',), row=ItemDict
        ) == {'id': 7, 'label': 'alpha'}
        assert db.fetch_one('SELECT $1::int', (42,), row=scalar(int)) == 42
        assert db.fetch_optional('SELECT 1 WHERE false', row=scalar(int)) is None
        assert db.fetch_one('SELECT NULL::int', row=scalar(int | None)) is None
        rows = db.fetch_all(
            'SELECT g AS id, $1::text || g::text AS label FROM generate_series(1, 3) AS g',
            ('r',),
            row=Item,
        )
        assert rows == [Item(1, 'r1'), Item(2, 'r2'), Item(3, 'r3')]
        cmd = db.execute('SELECT 1')
        assert cmd.row_count == 1
        with pytest.raises(errors.CardinalityError):
            db.fetch_one('SELECT 1 WHERE false')
        with pytest.raises(errors.CardinalityError):
            db.fetch_optional('SELECT generate_series(1, 2)')
    finally:
        db.close()
    assert 'closed' in repr(db)
    with pytest.raises(errors.InterfaceError):
        db.fetch_one('SELECT 1')


def test_sync_template_and_composition(postgres: Postgres) -> None:
    with postgres.sync_connect() as db:
        table = Identifier('sync_comp')
        db.execute('CREATE TEMP TABLE $t (id int, name text)', {'t': table})
        val = 'hello'
        if sys.version_info >= (3, 14):
            from string.templatelib import Interpolation, Template

            tmpl = Template(
                'INSERT INTO ',
                Interpolation(table, 'table'),
                ' VALUES (1, ',
                Interpolation(val, 'val'),
                '), (2, ',
                Interpolation(Literal('world'), 'lit'),
                ')',
            )
            with pytest.raises(TypeError, match='pass no separate params'):
                db.execute(tmpl, (9,))
            with pytest.raises(TypeError, match='pass no separate params'):
                db.fetch_arrow(tmpl, ())
            with (
                pytest.raises(TypeError, match='pass no separate params'),
                db.copy_out(Template('COPY sync_comp TO STDOUT'), ()),
            ):
                pytest.fail('unexpected COPY dispatch')
            db.execute(tmpl)
        else:
            db.execute(
                'INSERT INTO $t VALUES (1, $v), (2, $lit)',
                {'t': table, 'v': val, 'lit': Literal('world')},
            )
        q = Query('SELECT name FROM $t WHERE id = $id', {'t': table, 'id': 2})
        assert db.fetch_one(q, row=scalar(str)) == 'world'


def test_sync_transactions_and_savepoints(postgres: Postgres) -> None:
    with postgres.sync_connect() as db:
        db.execute('CREATE TEMP TABLE sync_tx (n int)')
        with db.transaction(isolation='serializable') as tx:
            assert 'active' in repr(tx)
            assert tx.outcome is None
            tx.execute('INSERT INTO sync_tx VALUES (1)')
            with tx.savepoint() as sp:
                sp.execute('INSERT INTO sync_tx VALUES (2)')
                sp.rollback()
            assert sp.outcome == 'rolled_back'
            with tx.savepoint() as sp2:
                sp2.execute('INSERT INTO sync_tx VALUES (3)')
            assert sp2.outcome == 'released'
        assert tx.outcome == 'committed'
        assert db.fetch_all('SELECT n FROM sync_tx ORDER BY n', row=scalar(int)) == [
            1,
            3,
        ]

        tx2 = db.transaction()

        def fail_tx() -> None:
            with tx2:
                tx2.execute('INSERT INTO sync_tx VALUES (4)')
                raise RuntimeError('boom')

        with pytest.raises(RuntimeError, match='boom'):
            fail_tx()
        assert tx2.outcome == 'rolled_back'
        assert db.fetch_all('SELECT n FROM sync_tx ORDER BY n', row=scalar(int)) == [
            1,
            3,
        ]


def test_sync_transaction_idle_deadline_expires(postgres: Postgres) -> None:
    with postgres.sync_connect() as db:

        def expire_tx() -> None:
            with db.transaction(timeout=0.1) as tx:
                tx.execute('SELECT 1')
                time.sleep(0.25)
                tx.execute('SELECT 2')

        with pytest.raises(errors.TimeoutError):
            expire_tx()


def test_sync_prepared_statement_fast_and_cold_paths(
    postgres: Postgres,
    caplog: pytest.LogCaptureFixture,
) -> None:
    with postgres.sync_connect() as db:
        db.execute('CREATE TEMP TABLE sync_prep (id int, label text)')
        db.execute("INSERT INTO sync_prep VALUES (1, 'one'), (2, 'two')")
        # Fast path (standalone, no telemetry, builtin types)
        with db.prepare(
            'SELECT id, label FROM sync_prep WHERE id = $1', row=Item
        ) as stmt:
            assert stmt.fetch_one((1,)) == Item(1, 'one')
            assert stmt.fetch_optional((99,)) is None
            assert stmt.fetch_all((2,)) == [Item(2, 'two')]
            assert stmt.execute((1,)).row_count == 1
        with pytest.raises(errors.InterfaceError):
            stmt.fetch_one((1,))

        # Notices delivered on fast path
        with (
            caplog.at_level(logging.INFO, logger='gres.notice'),
            db.prepare(
                "DO $$ BEGIN RAISE NOTICE 'fast-path-notice'; END $$"
            ) as notice_stmt,
        ):
            notice_stmt.execute()
        assert any('fast-path-notice' in r.message for r in caplog.records)

        # Cold path: PgValue / custom codec + inside transaction
        db.execute("CREATE TYPE sync_status AS ENUM ('open', 'closed')")
        try:
            binding = EnumBinding(
                Identifier('public', 'sync_status'), Status, labels='value'
            )
            with (
                db.transaction() as tx,
                tx.prepare(
                    'SELECT $1::sync_status',
                    row=scalar(Status),
                    adapters=(binding,),
                ) as enum_stmt,
            ):
                assert enum_stmt.fetch_one((Status.OPEN,)) is Status.OPEN
                assert (
                    enum_stmt.fetch_one((
                        PgValue(
                            'closed',
                            type=Identifier('public', 'sync_status'),
                        ),
                    ))
                    is Status.CLOSED
                )
        finally:
            db.execute('DROP TYPE IF EXISTS sync_status')


def test_sync_streaming_rows_and_early_close(postgres: Postgres) -> None:
    with postgres.sync_connect() as db:
        with db.stream(
            'SELECT g FROM generate_series(1, 50) AS g',
            row=scalar(int),
            fetch_size=7,
        ) as rows:
            first_five = [next(rows) for _ in range(5)]
        assert first_five == [1, 2, 3, 4, 5]
        # Session remains reusable after early portal close
        assert db.fetch_one('SELECT 99', row=scalar(int)) == 99
        with pytest.raises(errors.InterfaceError):
            next(rows)


def test_sync_arrow_fetch_stream_and_c_stream(postgres: Postgres) -> None:
    from arro3.core import RecordBatchReader, Table

    with postgres.sync_connect() as db:
        table = db.fetch_arrow(
            'SELECT g AS id, g::text AS label FROM generate_series(1, 25) AS g'
        )
        assert table.num_rows == 25
        assert table.column_names == ['id', 'label']

        # Iterate SyncArrowStream directly
        with db.stream_arrow(
            'SELECT g AS id FROM generate_series(1, 15) AS g', fetch_size=4
        ) as stream:
            batches = list(stream)
            assert len(batches) == 4
            assert sum(b.num_rows for b in batches) == 15

        # Zero-copy native Rust FFI_ArrowArrayStream via __arrow_c_stream__
        with db.stream_arrow(
            'SELECT g AS id, (g * 10) AS val FROM generate_series(1, 20) AS g',
            fetch_size=6,
        ) as stream:
            zero_copy = Table.from_arrow(stream)
            assert zero_copy.num_rows == 20
            assert zero_copy.column('val').to_pylist() == [i * 10 for i in range(1, 21)]
        # Connection remains usable after native capsule drain
        assert db.fetch_one('SELECT 7', row=scalar(int)) == 7

        # Early exit & post-exit capsule safety
        escaped_reader = None
        with db.stream_arrow(
            'SELECT g AS id FROM generate_series(1, 100) AS g', fetch_size=5
        ) as stream:
            escaped_reader = RecordBatchReader.from_arrow(stream)
            first_batch = escaped_reader.read_next_batch()
            assert first_batch.num_rows == 5
        # After exiting context, reading from escaped reader must fail cleanly
        with pytest.raises(Exception, match='result stream is closed'):
            escaped_reader.read_next_batch()
        # Connection stays healthy after early portal close
        assert db.fetch_one('SELECT 8', row=scalar(int)) == 8


def test_sync_execute_many_and_copy(postgres: Postgres) -> None:
    from arro3.core import Array as ArrowArray
    from arro3.core import DataType, Table

    with postgres.sync_connect() as db:
        db.execute('CREATE TEMP TABLE sync_bulk (id int, label text)')
        res = db.execute_many(
            'INSERT INTO sync_bulk VALUES ($1, $2)',
            [(1, 'a'), (2, 'b'), (3, 'c')],
        )
        assert res.commands == 3
        assert res.row_count == 3

        # Lazy generator producer
        gen_res = db.execute_many(
            'INSERT INTO sync_bulk VALUES ($1, $2)',
            ((i, f'g{i}') for i in range(4, 7)),
        )
        assert gen_res.commands == 3
        assert gen_res.row_count == 3

        # copy_from_rows
        cmd = db.copy_from_rows(
            'sync_bulk',
            [Item(7, 'seven'), {'id': 8, 'label': 'eight'}, (9, 'nine')],
            columns=('id', 'label'),
        )
        assert cmd.row_count == 3

        # copy_from_arrow
        arrow_src = Table.from_pydict({
            'id': ArrowArray([10, 11], DataType.int32()),
            'label': ArrowArray(['ten', 'eleven'], DataType.utf8()),
        })
        cmd2 = db.copy_from_arrow('sync_bulk', arrow_src)
        assert cmd2.row_count == 2

        # copy_in & copy_out
        cmd3 = db.copy_in(
            'COPY sync_bulk FROM STDIN',
            [b'12\ttwelve\n', b'13\tthirteen\n'],
        )
        assert cmd3.row_count == 2
        with db.copy_out(
            'COPY (SELECT id, label FROM sync_bulk ORDER BY id) TO STDOUT'
        ) as out:
            raw = b''.join(out).decode()
        lines = raw.strip().splitlines()
        assert len(lines) == 13
        assert lines[0] == '1\ta'
        assert lines[-1] == '13\tthirteen'


def test_sync_custom_adapters_composites_and_pool_mode(postgres: Postgres) -> None:
    @dataclass
    class Pair:
        x: int
        y: int

    with postgres.sync_connect() as db:
        db.execute('DROP TYPE IF EXISTS sync_pair CASCADE')
        db.execute('CREATE TYPE sync_pair AS (x int, y int)')
        try:
            comp = CompositeBinding(Identifier('public', 'sync_pair'), Pair)
            adapter = Adapter(
                Identifier('pg_catalog', 'text'),
                str,
                encode=lambda s: f'in:{s}',
                decode=lambda s: f'out:{s}',
            )
            codec = Codec(
                Identifier('pg_catalog', 'int4'),
                int,
                format='text',
                encode=lambda n: str(n).encode(),
                decode=lambda raw: int(raw.tobytes()) * 10,
            )
            got = db.fetch_one(
                'SELECT $1::sync_pair',
                (Pair(3, 4),),
                row=scalar(Pair),
                adapters=(comp,),
            )
            assert got == Pair(3, 4)
            # A row selection can construct a named composite without a binding.
            # Switching targets must not reuse the previous constructor.
            sql = 'SELECT $1::sync_pair'
            with db.prepare(sql, row=scalar(Pair)) as stmt:
                assert stmt.fetch_one((Pair(5, 6),)) == Pair(5, 6)
                assert stmt.fetch_one((Pair(7, 8),)) == Pair(7, 8)
            assert db.fetch_one(sql, (Pair(1, 2),), row=scalar()) == {'x': 1, 'y': 2}
            with db.stream(sql, (Pair(9, 10),), row=tuple[Pair]) as rows:
                assert list(rows) == [(Pair(9, 10),)]
            assert (
                db.fetch_one(
                    'SELECT $1::text',
                    ('hi',),
                    row=scalar(str),
                    adapters=(adapter,),
                )
                == 'out:in:hi'
            )
            assert (
                db.fetch_one(
                    'SELECT 5::int4 AS v',
                    row=scalar(int),
                    column_adapters={'v': codec},
                )
                == 50
            )
            db.invalidate_types()
        finally:
            db.execute('DROP TYPE IF EXISTS sync_pair CASCADE')

    # pool_mode='transaction' works and rejects prepare()
    with postgres.sync_connect(pool_mode='transaction') as tx_db:
        assert tx_db.fetch_one('SELECT $1::int', (5,), row=scalar(int)) == 5
        with pytest.raises(errors.InterfaceError), tx_db.prepare('SELECT 1'):
            pass


def test_sync_listen_notify(postgres: Postgres) -> None:
    with postgres.sync_connect() as listener, postgres.sync_connect() as sender:
        with listener.listen('sync_events', timeout=5.0) as notes:
            sender.execute("SELECT pg_notify('sync_events', 'ping')")
            note = next(notes)
            assert note.channel == 'sync_events'
            assert note.payload == 'ping'
        assert listener.fetch_one('SELECT 1', row=scalar(int)) == 1


def test_sync_credential_provider_and_telemetry(
    postgres: Postgres, recorded_metrics: RecordedMetrics
) -> None:
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    seen: list[PasswordRequest] = []

    def get_password(req: PasswordRequest) -> str:
        seen.append(req)
        return postgres.password

    exporter = InMemorySpanExporter()
    traces = TracerProvider()
    traces.add_span_processor(SimpleSpanProcessor(exporter))
    try:
        with SyncConnection(
            host='localhost',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            sslrootcert=postgres.cert,
            password=get_password,
            tracer_provider=traces,
            meter_provider=recorded_metrics.provider,
        ) as db:
            assert db.fetch_one('SELECT $1::int', (123,), row=scalar(int)) == 123
            with db.prepare('SELECT $1::int', row=scalar(int)) as stmt:
                assert stmt.fetch_one((456,)) == 456
    finally:
        traces.shutdown()
    assert len(seen) == 1
    assert seen[0].target.user == 'gres_test'
    spans = exporter.get_finished_spans()
    assert len(spans) >= 2


def test_sync_timeout_settles_and_reuses_connection(postgres: Postgres) -> None:
    with postgres.sync_connect() as db:
        with pytest.raises(errors.TimeoutError) as info:
            db.fetch_one('SELECT pg_sleep(5)', timeout=0.1)
        assert info.value.dispatch_state == 'possibly_sent'
        assert info.value.connection_invalidated is False
        # Session settled cleanly and is immediately reusable
        assert db.fetch_one('SELECT 42', row=scalar(int)) == 42

        # Same on SyncPreparedStatement fast path
        with db.prepare('SELECT pg_sleep($1)', row=scalar(object)) as stmt:
            with pytest.raises(errors.TimeoutError) as info2:
                stmt.fetch_one((5.0,), timeout=0.1)
            assert info2.value.dispatch_state == 'possibly_sent'
            assert info2.value.connection_invalidated is False
        assert db.fetch_one('SELECT 43', row=scalar(int)) == 43


def test_sync_concurrent_use_rejected(postgres: Postgres) -> None:
    with postgres.sync_connect() as db:
        with (
            postgres.blocked_query(db) as query,
            pytest.raises(
                errors.InterfaceError, match='another operation is in progress'
            ),
        ):
            db.execute('SELECT 1')
        query.result()
        assert db.fetch_one('SELECT 1', row=scalar(int)) == 1


@pytest.mark.skipif(os.name == 'nt', reason='POSIX SIGINT test')
def test_sync_sigint_interrupts_and_settles(postgres: Postgres) -> None:
    script = """
import os, signal, threading, time
from gres import SyncConnection, scalar

db = SyncConnection(
    host=os.environ['PG_H'],
    port=int(os.environ['PG_P']),
    user='gres_test',
    dbname='postgres',
    password=os.environ['PG_PW'],
    sslrootcert=os.environ['PG_CERT'],
)
with db:
    def fire():
        time.sleep(0.15)
        os.kill(os.getpid(), signal.SIGINT)
    t = threading.Thread(target=fire, daemon=True)
    t.start()
    started = time.monotonic()
    try:
        db.fetch_one('SELECT pg_sleep(10)')
        raise SystemExit('expected KeyboardInterrupt')
    except KeyboardInterrupt:
        elapsed = time.monotonic() - started
        assert elapsed < 2.0, f'took too long: {elapsed}'
    # After SIGINT + settle, the same connection must still work
    assert db.fetch_one('SELECT 777', row=scalar(int)) == 777
print('SIGINT_OK')
"""
    env = {
        **os.environ,
        'PG_H': postgres.host,
        'PG_P': str(postgres.port),
        'PG_PW': postgres.password,
        'PG_CERT': str(postgres.cert),
    }
    proc = subprocess.run(
        [sys.executable, '-c', script],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert 'SIGINT_OK' in proc.stdout


def test_sync_postgis_exact_and_geoarrow(postgres: Postgres) -> None:
    with postgres.sync_connect() as db:
        available = db.fetch_one(
            "SELECT EXISTS (SELECT FROM pg_available_extensions WHERE name='postgis')",
            row=scalar(bool),
        )
        if not available:
            pytest.skip('requires PostGIS')
        db.execute(
            'CREATE SCHEMA IF NOT EXISTS spatial; '
            'CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; '
            'SET search_path = pg_catalog, spatial'
        )
        exact = db.fetch_one(
            'SELECT ST_SetSRID(ST_MakePoint(1.0, 2.0), 4326)',
            row=scalar(EwkbGeometry),
            decoding=Decoding(geometry='exact'),
        )
        assert exact.srid == 4326
        assert exact.geometry_type == 'Point'
        if pytest.importorskip('gometry', reason='requires gometry'):
            from arro3.core import Table

            with db.stream_arrow(
                'SELECT ST_SetSRID(ST_MakePoint(1.0, 2.0), 4326) AS g'
            ) as stream:
                tbl = Table.from_arrow(stream)
                assert tbl.num_rows == 1


def test_sync_async_interoperability(postgres: Postgres) -> None:
    """Sync and async handles share queries, result values, providers, and Arrow/row streams."""
    import asyncio

    from gres import Connection

    calls: list[str] = []

    def shared_password(req: PasswordRequest) -> str:
        calls.append(req.target.user)
        return postgres.password

    shared_query = Query('SELECT $1::int AS id, $2::text AS label', (7, 'shared'))

    async def run() -> None:
        with (
            SyncConnection(
                host='localhost',
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                sslrootcert=postgres.cert,
                password=shared_password,
            ) as sync_db,
        ):
            async with Connection(
                host='localhost',
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                sslrootcert=postgres.cert,
                password=shared_password,
            ) as async_db:
                # Shared Query + intercomparable results & Command
                sync_row = sync_db.fetch_one(shared_query, row=Item)
                async_row = await async_db.fetch_one(shared_query, row=Item)
                assert sync_row == async_row == Item(7, 'shared')
                assert sync_db.execute('SELECT 1') == await async_db.execute('SELECT 1')

                # Stream Arrow zero-copy from SyncConnection straight into async Connection.copy_from_arrow
                await async_db.execute(
                    'CREATE TEMP TABLE interop_arrow (id int, label text)'
                )
                with sync_db.stream_arrow(
                    "SELECT g AS id, 'row-' || g AS label FROM generate_series(1, 10) AS g",
                    fetch_size=4,
                ) as arrow_stream:
                    copied = await async_db.copy_from_arrow(
                        'interop_arrow', arrow_stream
                    )
                assert copied.row_count == 10

                # Stream Python rows from SyncConnection straight into async Connection.copy_from_rows
                await async_db.execute(
                    'CREATE TEMP TABLE interop_rows (id int, label text)'
                )
                with sync_db.stream(
                    "SELECT g AS id, 'r-' || g AS label FROM generate_series(1, 5) AS g",
                    row=Item,
                    fetch_size=2,
                ) as row_stream:
                    copied_rows = await async_db.copy_from_rows(
                        'interop_rows', row_stream, columns=('id', 'label')
                    )
                assert copied_rows.row_count == 5

                # Async Transaction.savepoint() matches SyncTransaction.savepoint()
                async with async_db.transaction() as tx:
                    async with tx.savepoint() as sp:
                        await sp.execute('SELECT 1')
                    assert sp.outcome == 'released'
                assert tx.outcome == 'committed'

    asyncio.run(run())
    assert calls == ['gres_test', 'gres_test']


def test_sync_arrow_stream_mid_stream_error_leaves_connection_healthy(
    postgres: Postgres,
) -> None:
    from arro3.core import Table

    with postgres.sync_connect() as db:
        with (
            pytest.raises(Exception, match='division by zero'),
            db.stream_arrow(
                'SELECT 1 / (5000 - x) AS v FROM generate_series(1, 10000) AS x',
                fetch_size=100,
            ) as stream,
        ):
            Table.from_arrow(stream)
        assert db.is_open is True
        assert db.fetch_one('SELECT 42', row=scalar(int)) == 42


def test_sync_arrow_stream_otel_native_zero_copy_and_first_result(
    postgres: Postgres,
) -> None:
    from arro3.core import RecordBatchReader
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    exporter = InMemorySpanExporter()
    traces = TracerProvider()
    traces.add_span_processor(SimpleSpanProcessor(exporter))
    try:
        with (
            SyncConnection(
                host='localhost',
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                sslrootcert=postgres.cert,
                password=postgres.password,
                tracer_provider=traces,
            ) as db,
            db.stream_arrow(
                'SELECT g::int AS n FROM generate_series(1, 20) AS g', fetch_size=5
            ) as stream,
        ):
            reader = RecordBatchReader.from_arrow(stream)
            assert stream._reader is not None  # pyright: ignore[reportPrivateUsage] - verifies native zero-copy export path.
            assert stream._reader.exported is True  # pyright: ignore[reportPrivateUsage] - verifies native zero-copy export path.
            table = reader.read_all()
            assert table.num_rows == 20
    finally:
        traces.shutdown()
    spans = exporter.get_finished_spans()
    assert any(e.name == 'gres.stream.first_result' for s in spans for e in s.events)


def test_sync_copy_in_timeout_invalidates_connection(postgres: Postgres) -> None:
    setup_sql = """
        CREATE TEMP TABLE slow_copy_in (x int);
        CREATE OR REPLACE FUNCTION pg_temp.slow_copy_trigger() RETURNS trigger AS $$
        BEGIN
            PERFORM pg_sleep(2);
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER slow_copy_trg BEFORE INSERT ON slow_copy_in
        FOR EACH ROW EXECUTE FUNCTION pg_temp.slow_copy_trigger();
    """
    with postgres.sync_connect() as db:
        db.execute(setup_sql)
        with pytest.raises(errors.TimeoutError) as exc_info:
            db.copy_in('COPY slow_copy_in FROM STDIN', [b'1\n'], timeout=0.15)
        assert exc_info.value.connection_invalidated is True
        assert db.closed is True
        assert db.is_open is False

    with postgres.sync_pool(min_size=1, max_size=1) as pool:
        with pool.connection() as conn:
            conn.execute(setup_sql)
            with pytest.raises(errors.TimeoutError) as exc_info, conn.transaction():
                conn.copy_in('COPY slow_copy_in FROM STDIN', [b'1\n'], timeout=0.15)
            assert exc_info.value.connection_invalidated is True
        # Pool retires the invalidated session and serves the next checkout cleanly.
        assert pool.fetch_one('SELECT 99', row=scalar(int)) == 99


def test_sync_prepared_drains_notices_on_row_conversion_error(
    postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    with postgres.sync_connect() as db:
        db.execute(
            """
            CREATE OR REPLACE FUNCTION pg_temp.emit_notice_two_rows()
            RETURNS SETOF int AS $$
            BEGIN
                RAISE NOTICE 'prepared-fast-path-notice';
                RETURN NEXT 1;
                RETURN NEXT 2;
            END;
            $$ LANGUAGE plpgsql
            """
        )
        with (
            caplog.at_level(logging.INFO, logger='gres.notice'),
            db.prepare(
                'SELECT pg_temp.emit_notice_two_rows()', row=scalar(int)
            ) as stmt,
            pytest.raises(errors.CardinalityError),
        ):
            stmt.fetch_one()
        assert any(
            'prepared-fast-path-notice' in r.getMessage() for r in caplog.records
        )
