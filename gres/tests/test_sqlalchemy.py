"""Exercise the installed postgresql+gres dialect through SQLAlchemy's asyncio API."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from conftest import Postgres
    from sqlalchemy import Connection as SAConnection
    from sqlalchemy.ext.asyncio import AsyncEngine


def engine_for(
    postgres: Postgres, *, connect_args: dict[str, Any] | None = None, **options: Any
) -> AsyncEngine:
    pytest.importorskip('sqlalchemy')
    from sqlalchemy.ext.asyncio import create_async_engine

    return create_async_engine(
        'postgresql+gres://',
        pool_size=1,
        max_overflow=0,
        connect_args={
            'host': postgres.host,
            'port': postgres.port,
            'user': 'gres_test',
            'dbname': 'postgres',
            'password': postgres.password,
            'sslrootcert': postgres.cert,
            **(connect_args or {}),
        },
        **options,
    )


def test_query_spans_for_sqlalchemy_cursors(postgres: Postgres) -> None:
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )
    from sqlalchemy import text

    exporter = InMemorySpanExporter()
    traces = TracerProvider()
    traces.add_span_processor(SimpleSpanProcessor(exporter))

    async def run() -> None:
        engine = engine_for(postgres, connect_args={'tracer_provider': traces})
        try:
            async with engine.begin() as db:
                await db.exec_driver_sql('CREATE TEMP TABLE visible_sa(n int)')
                exporter.clear()
                insert = text('INSERT INTO visible_sa VALUES (:n)')
                await db.execute(insert, [{'n': 1}, {'n': 2}])
                select = text('SELECT n FROM visible_sa WHERE n = :n')
                assert (await db.execute(select, {'n': 1})).scalar_one() == 1
                async with db.stream(select, {'n': 2}) as rows:
                    assert (await rows.all())[0][0] == 2
        finally:
            await engine.dispose()

    try:
        asyncio.run(run())
    finally:
        traces.shutdown()
    spans = exporter.get_finished_spans()
    assert [s.name for s in spans] == ['BATCH INSERT', 'SELECT', 'SELECT']
    assert [(s.attributes or {})['gres.operation.name'] for s in spans] == [
        'execute_many',
        'execute',
        'stream',
    ]
    assert all('$1' in str((s.attributes or {})['db.query.text']) for s in spans)


def test_buffered_results_and_pool_return(postgres: Postgres) -> None:
    async def run() -> None:
        engine = engine_for(postgres)
        from sqlalchemy import text

        try:
            async with engine.begin() as db:
                pid = await db.scalar(text('SELECT pg_backend_pid()'))
                command = await db.exec_driver_sql(
                    'CREATE TEMP TABLE borrower_state(n int)'
                )
                assert not command.returns_rows
                await db.exec_driver_sql('CREATE TABLE sa_receipts(n int)')
                insert = await db.execute(
                    text('INSERT INTO sa_receipts VALUES (:n) RETURNING n'), {'n': 13}
                )
                assert insert.scalar_one() == 13
                empty = await db.execute(
                    text('SELECT n AS number FROM sa_receipts WHERE false')
                )
                assert list(empty.keys()) == ['number'] and not empty.all()
            async with engine.connect() as db:
                assert await db.scalar(text('SELECT pg_backend_pid()')) == pid
                assert await db.scalar(
                    text("SELECT to_regclass('pg_temp.borrower_state') IS NULL")
                )
                await db.execute(text('INSERT INTO sa_receipts VALUES (14)'))
                await db.rollback()
                assert (
                    await db.execute(text('SELECT n FROM sa_receipts'))
                ).scalars().all() == [13]
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_stream_early_close_keeps_transaction(postgres: Postgres) -> None:
    async def run() -> None:
        engine = engine_for(postgres)
        from sqlalchemy import text

        try:
            async with engine.begin() as db:
                txid = await db.scalar(text('SELECT pg_current_xact_id()::text'))
                stmt = text(
                    'SELECT n FROM generate_series(1, 10000) AS n'
                ).execution_options(yield_per=3)
                async with db.stream(stmt) as result:
                    assert list(result.keys()) == ['n']
                    assert list(await anext(result.scalars().partitions())) == [1, 2, 3]
                assert (
                    await db.scalar(text('SELECT pg_current_xact_id()::text')) == txid
                )
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_connection_close_releases_open_portal(postgres: Postgres) -> None:
    async def run() -> None:
        engine = engine_for(postgres)
        from sqlalchemy import text

        try:
            async with engine.connect() as db:
                pid = await db.scalar(text('SELECT pg_backend_pid()'))
                result = await db.stream(
                    text('SELECT i FROM generate_series(1,1000) i').execution_options(
                        yield_per=2
                    )
                )
                assert [tuple(row) for row in await result.fetchmany(2)] == [(1,), (2,)]
            async with engine.connect() as next_db:
                assert await next_db.scalar(text('SELECT pg_backend_pid()')) == pid
                await result.close()
                assert await next_db.scalar(text('SELECT 42')) == 42
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_migrate_and_map(postgres: Postgres, tmp_path: Path) -> None:
    from decimal import Decimal
    from uuid import UUID, uuid4

    pytest.importorskip('alembic')
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import MetaData, Table, inspect, text
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import registry

    cfg = Config()
    cfg.set_main_option('script_location', str(tmp_path))
    (tmp_path / 'env.py').write_text(
        "from alembic import context\ncontext.configure(connection=context.config.attributes['connection'])\nwith context.begin_transaction():\n    context.run_migrations()\n"
    )
    versions = tmp_path / 'versions'
    versions.mkdir()
    (versions / '001.py').write_text("""from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
revision = '001'
down_revision = None
def upgrade():
    op.create_table('sa_measurements',sa.Column('id',sa.Uuid(),primary_key=True),sa.Column('amount',sa.Numeric(20,4)),sa.Column('payload',JSONB()))
def downgrade():
    op.drop_table('sa_measurements')
""")

    def migrate(
        connection: SAConnection, action: Callable[[Config, str], None], target: str
    ) -> None:
        cfg.attributes['connection'] = connection
        action(cfg, target)

    async def run() -> None:
        engine = engine_for(postgres)
        mapping = registry()

        class Measurement:
            id: UUID
            amount: Decimal
            payload: dict[str, object]

        try:
            async with engine.begin() as db:
                await db.run_sync(migrate, command.upgrade, 'head')
                assert (
                    await db.scalar(text('SELECT version_num FROM alembic_version'))
                    == '001'
                )
                table = await db.run_sync(
                    lambda c: Table('sa_measurements', MetaData(), autoload_with=c)
                )
            mapping.map_imperatively(Measurement, table)
            key = uuid4()
            record = Measurement()
            record.id = key
            record.amount = Decimal('123456789.1200')
            record.payload = {'readings': [1, None]}
            async with AsyncSession(engine) as session:
                session.add(record)
                await session.commit()
            async with AsyncSession(engine) as session:
                assert (
                    await session.scalar(
                        text('SELECT jsonb_typeof(payload) FROM sa_measurements')
                    )
                    == 'object'
                )
                value = await session.get(Measurement, key)
                assert value is not None
                assert (
                    value.id == key
                    and value.amount.as_tuple() == Decimal('123456789.1200').as_tuple()
                    and value.payload == {'readings': [1, None]}
                )
            async with engine.begin() as db:
                await db.run_sync(migrate, command.downgrade, 'base')
                assert not await db.run_sync(
                    lambda c: inspect(c).has_table('sa_measurements')
                )
        finally:
            mapping.dispose()
            await engine.dispose()

    asyncio.run(run())


@pytest.mark.parametrize('custom', [False, True])
def test_json_types_and_nulls(postgres: Postgres, custom: bool) -> None:
    import json

    writes: list[object] = []
    reads: list[str] = []

    def encode(value: object) -> str:
        writes.append(value)
        return json.dumps(value)

    def decode(document: str) -> object:
        reads.append(document)
        return json.loads(document)

    async def run() -> None:
        engine = (
            engine_for(postgres, json_serializer=encode, json_deserializer=decode)
            if custom
            else engine_for(postgres)
        )
        from sqlalchemy import JSON, bindparam, text
        from sqlalchemy.dialects.postgresql import JSONB

        try:
            async with engine.begin() as db:
                for typ in (JSON, JSONB):
                    sql = text(
                        'SELECT v, jsonb_typeof(v::jsonb), v IS NULL FROM (SELECT :p AS v) AS input'
                    ).bindparams(bindparam('p', type_=typ(none_as_null=True)))
                    for value, storage, expected in (
                        ({'a': 1}, 'object', {'a': 1}),
                        ('null', 'string', 'null'),
                        (JSON.NULL, 'null', None),
                        (None, None, None),
                    ):
                        writes.clear()
                        reads.clear()
                        row = (await db.execute(sql, {'p': value})).one()
                        assert tuple(row) == (expected, storage, storage is None)
                        if custom:
                            assert len(writes) == len(reads) == int(storage is not None)
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_executemany_savepoint_recovery(postgres: Postgres) -> None:
    async def run() -> None:
        engine = engine_for(postgres)
        from gres.errors import UniqueViolation
        from sqlalchemy import text
        from sqlalchemy.exc import IntegrityError

        try:
            async with engine.begin() as db:
                await db.exec_driver_sql(
                    'CREATE TEMP TABLE batch_items(n int PRIMARY KEY)'
                )
                insert = text('INSERT INTO batch_items VALUES (:n)')
                result = await db.execute(insert, [{'n': 1}, {'n': 2}])
                assert result.rowcount == 2
                with pytest.raises(IntegrityError) as duplicate:
                    async with db.begin_nested():
                        await db.execute(insert, [{'n': 3}, {'n': 1}])
                err = duplicate.value.orig
                assert isinstance(err, UniqueViolation)
                assert (
                    err.sqlstate,
                    err.constraint_name,
                    err.table_name,
                    err.severity,
                ) == ('23505', 'batch_items_pkey', 'batch_items', 'ERROR')
                assert err.message and err.detail and err.position is None
                await db.execute(insert, {'n': 4})
                assert (
                    await db.execute(text('SELECT n FROM batch_items ORDER BY n'))
                ).scalars().all() == [1, 2, 4]
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_isolation_and_autocommit(postgres: Postgres) -> None:
    def transaction_flags(conn: SAConnection) -> tuple[bool, bool]:
        # Inside a transaction the dialect reads live settings, not the
        # configured values cached on the pooled connection.
        dialect: Any = conn.dialect
        return (
            dialect.get_readonly(conn.connection),
            dialect.get_deferrable(conn.connection),
        )

    async def run() -> None:
        engine = engine_for(postgres)
        from sqlalchemy import text

        try:
            async with postgres.connect() as observer:
                await observer.execute('CREATE TABLE sa_autocommit (n int)')
                async with engine.connect() as db:
                    await db.execution_options(isolation_level='AUTOCOMMIT')
                    await db.execute(text('INSERT INTO sa_autocommit VALUES (1)'))
                    assert await observer.fetch_all(
                        'SELECT n FROM sa_autocommit', row=tuple
                    ) == [(1,)]
                    await db.rollback()
                    await db.execution_options(
                        isolation_level='SERIALIZABLE',
                        postgresql_readonly=True,
                        postgresql_deferrable=True,
                    )
                    async with db.begin():
                        assert (
                            await db.execute(
                                text(
                                    "SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only'),current_setting('transaction_deferrable')"
                                )
                            )
                        ).one() == ('serializable', 'on', 'on')
                        assert await db.run_sync(transaction_flags) == (True, True)
                async with engine.connect() as db:
                    assert (
                        await db.execute(
                            text(
                                "SELECT current_setting('transaction_isolation') = current_setting('default_transaction_isolation'),current_setting('transaction_read_only'),current_setting('transaction_deferrable')"
                            )
                        )
                    ).one() == (True, 'off', 'off')
                    assert await db.run_sync(transaction_flags) == (False, False)
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_pool_restores_server_transaction_defaults(postgres: Postgres) -> None:
    async def run() -> None:
        engine = engine_for(
            postgres,
            connect_args={
                'server_settings': {
                    'default_transaction_read_only': 'on',
                    'default_transaction_deferrable': 'on',
                }
            },
        )
        sql = "SELECT pg_backend_pid(), current_setting('transaction_read_only')::bool, current_setting('transaction_deferrable')::bool"
        try:
            async with engine.connect() as db:
                await db.execution_options(
                    postgresql_readonly=False, postgresql_deferrable=False
                )
                pid, readonly, deferrable = tuple((await db.exec_driver_sql(sql)).one())
                assert (readonly, deferrable) == (False, False)
            async with engine.connect() as db:
                assert (await db.exec_driver_sql(sql)).one() == (pid, True, True)
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_cancel_retires_session_and_preserves_cancellation(postgres: Postgres) -> None:
    async def run() -> None:
        held, release = asyncio.Event(), asyncio.Event()
        armed = False

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            if armed and tag == b'D':
                held.set()
                await release.wait()
            return True, True

        async with postgres.intercept_port(forward) as port:
            engine = engine_for(
                postgres,
                connect_args={'host': '127.0.0.1', 'port': port, 'sslmode': 'disable'},
            )
            try:
                async with engine.connect() as db:
                    first = (
                        await db.exec_driver_sql('SELECT pg_backend_pid()')
                    ).scalar_one()
                    await db.exec_driver_sql('CREATE TABLE sa_cancelled_write(n int)')
                    await db.commit()
                    await db.exec_driver_sql(
                        'INSERT INTO sa_cancelled_write VALUES (1)'
                    )
                    armed = True
                    task = asyncio.create_task(db.exec_driver_sql('SELECT 1'))
                    try:
                        await asyncio.wait_for(held.wait(), 5)
                        task.cancel()
                        release.set()
                        with pytest.raises(asyncio.CancelledError):
                            await task
                        assert db.invalidated
                    finally:
                        release.set()
                        await asyncio.gather(task, return_exceptions=True)
                async with engine.connect() as fresh:
                    pid, count = tuple(
                        (
                            await fresh.exec_driver_sql(
                                'SELECT pg_backend_pid(), count(*) FROM sa_cancelled_write'
                            )
                        ).one()
                    )
                    assert pid != first and count == 0
            finally:
                await engine.dispose()

    asyncio.run(run())


def test_aborted_commit_reports_rollback_and_keeps_session(postgres: Postgres) -> None:
    async def run() -> None:
        engine = engine_for(postgres)
        from gres.errors import TransactionLostError
        from sqlalchemy.exc import DataError, OperationalError

        try:
            async with engine.connect() as db:
                await db.exec_driver_sql('CREATE TEMP TABLE pending(n int)')
                await db.commit()
                await db.exec_driver_sql('INSERT INTO pending VALUES (1)')
                with pytest.raises(DataError):
                    await db.exec_driver_sql('SELECT 1/0')
                # PostgreSQL acknowledges this COMMIT with ROLLBACK instead.
                with pytest.raises(OperationalError) as failed:
                    await db.commit()
                cause = failed.value.orig
                assert isinstance(cause, TransactionLostError)
                assert cause.transaction_outcome == 'rolled_back'
                assert cause.transaction_aborted is True
                assert cause.connection_invalidated is False
                await db.rollback()
                assert (
                    await db.exec_driver_sql('SELECT count(*) FROM pending')
                ).scalar_one() == 0
        finally:
            await engine.dispose()

    asyncio.run(run())


@pytest.mark.parametrize('acknowledged', [False, True])
def test_commit_connection_loss(postgres: Postgres, acknowledged: bool) -> None:
    pytest.importorskip('sqlalchemy')
    from gres import errors
    from sqlalchemy import text
    from sqlalchemy.exc import OperationalError

    async def run() -> None:
        armed = False

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            nonlocal armed
            if armed and tag == b'C' and body == b'COMMIT\0':
                armed = False
                return acknowledged, False
            return True, True

        async with (
            postgres.connect() as observer,
            postgres.intercept_port(forward) as port,
        ):
            await observer.execute(
                'CREATE TABLE IF NOT EXISTS sa_commit_loss(ack boolean PRIMARY KEY)'
            )
            engine = engine_for(
                postgres,
                connect_args={'host': '127.0.0.1', 'port': port, 'sslmode': 'disable'},
            )
            try:
                async with engine.connect() as db:
                    await db.execute(
                        text('INSERT INTO sa_commit_loss VALUES (:ack)'),
                        {'ack': acknowledged},
                    )
                    armed = True
                    with pytest.raises(OperationalError) as failed:
                        await db.commit()
                    assert failed.value.connection_invalidated
                    cause = failed.value.orig
                    assert isinstance(cause, errors.ConnectionError)
                    assert (
                        isinstance(cause, errors.CommitOutcomeUnknownError)
                        is not acknowledged
                    )
                    assert cause.transaction_outcome == (
                        'committed' if acknowledged else 'unknown'
                    )
                assert await observer.fetch_one(
                    'SELECT count(*) FROM sa_commit_loss WHERE ack=$1',
                    (acknowledged,),
                    row=tuple,
                ) == (1,)
            finally:
                await engine.dispose()

    asyncio.run(run())


def test_orm_column_types_and_url_options(postgres: Postgres) -> None:
    async def run() -> None:
        import datetime as dt
        import decimal
        import enum
        import uuid

        import sqlalchemy as sa
        from sqlalchemy.dialects import postgresql as pg
        from sqlalchemy.ext.asyncio import create_async_engine

        class Phase(enum.Enum):
            new = 'new'
            done = 'done'

        item = sa.Table(
            'sa_item',
            sa.MetaData(),
            sa.Column('id', sa.Uuid, primary_key=True, default=uuid.uuid4),
            sa.Column('external', pg.UUID(as_uuid=False)),
            sa.Column('price', sa.Numeric(12, 2)),
            sa.Column('tags', pg.ARRAY(sa.Text)),
            sa.Column('phase', sa.Enum(Phase, name='sa_phase')),
            sa.Column('ttl', sa.Interval),
            sa.Column('blob', sa.LargeBinary),
            sa.Column('labels', pg.HSTORE),
            sa.Column('span', pg.INT4RANGE),
            sa.Column('spans', pg.INT4MULTIRANGE),
        )
        stored = {
            'external': str(uuid.uuid4()),
            'price': decimal.Decimal('9.99'),
            'tags': ['a', 'b'],
            'phase': Phase.done,
            'ttl': dt.timedelta(days=2, seconds=3),
            'blob': b'\x00\x01',
            'labels': {'a': '1', 'b': None},
            'span': pg.Range(1, 5),
            'spans': [pg.Range(1, 3), pg.Range(7, 9)],
        }
        engine = engine_for(postgres)
        try:
            async with engine.begin() as db:
                await db.exec_driver_sql('CREATE EXTENSION IF NOT EXISTS hstore')
                await db.run_sync(item.metadata.create_all)
                await db.execute(sa.insert(item), stored)
            async with engine.connect() as db:
                row = dict(
                    (
                        await db.execute(
                            sa.select(item).where(item.c.external == stored['external'])
                        )
                    )
                    .mappings()
                    .one()
                )
                assert isinstance(row.pop('id'), uuid.UUID)
                assert {**row, 'spans': list(row['spans'])} == stored
                assert await db.scalar(
                    sa.select(sa.cast(sa.literal('1 mon 2 days'), pg.INTERVAL))
                ) == dt.timedelta(days=32)
                emptied: Any = await db.scalar(
                    sa.select(sa.cast(sa.literal('empty'), pg.INT4RANGE))
                )
                assert emptied is not None and emptied.empty
        finally:
            async with engine.begin() as db:
                await db.run_sync(item.metadata.drop_all)
            await engine.dispose()

        url = sa.URL.create(
            'postgresql+gres',
            username='gres_test',
            password=postgres.password,
            host=postgres.host,
            port=postgres.port,
            database='postgres',
            query={
                'sslrootcert': str(postgres.cert),
                'auto_prepare': 'false',
                'operation_timeout': '5',
                'max_value_bytes': '1048576',
            },
        )
        configured = create_async_engine(url)
        try:
            async with configured.connect() as db:
                driver = (await db.get_raw_connection()).driver_connection
                assert driver is not None
                assert (
                    driver._auto_prepare,
                    driver._operation_timeout,
                    driver._max_value_bytes,
                ) == (False, 5.0, 1048576)
        finally:
            await configured.dispose()

    try:
        asyncio.run(run())
    finally:
        asyncio.run(postgres.drop_hstore())
