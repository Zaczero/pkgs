"""Tests for ConnectionConfig, status properties, Pool configure= hook, Transaction parity, and 0A000 notes."""

from __future__ import annotations

import asyncio
import dataclasses
from contextlib import AsyncExitStack, ExitStack, suppress
from typing import TYPE_CHECKING

import pytest
from gres import (
    Connection,
    ConnectionConfig,
    Pool,
    SyncConnection,
    SyncPool,
    errors,
    scalar,
)

if TYPE_CHECKING:
    from conftest import Postgres


def test_connection_config_frozen_secret_repr_and_replace() -> None:
    secret_pw = 'super-secret-password'
    secret_tok = 'super-secret-token'
    secret_key = 'super-secret-key-pass'
    cfg = ConnectionConfig(
        dsn='postgresql://user:dsn-secret@localhost/db',
        password=secret_pw,
        oauth_token=secret_tok,
        sslpassword=secret_key,
        operation_timeout=5.0,
        auto_prepare=True,
        application_name='base-app',
    )
    rendered = repr(cfg)
    assert 'dsn-secret' not in rendered
    assert 'super-secret-password' not in rendered
    assert 'super-secret-token' not in rendered
    assert 'super-secret-key-pass' not in rendered
    assert 'base-app' in rendered

    with pytest.raises(dataclasses.FrozenInstanceError):
        cfg.application_name = 'mutated'  # type: ignore[misc]

    derived = cfg.replace(operation_timeout=None, auto_prepare=False)
    assert cfg.operation_timeout == 5.0
    assert cfg.auto_prepare is True
    assert derived.operation_timeout is None
    assert derived.auto_prepare is False
    assert derived.password == 'super-secret-password'

    # Explicit None and False kwargs override ConnectionConfig fields.
    conn = Connection(cfg, operation_timeout=None, auto_prepare=False)
    assert conn._operation_timeout is None  # pyright: ignore[reportPrivateUsage] - whitebox override check.
    assert conn._auto_prepare is False  # pyright: ignore[reportPrivateUsage] - whitebox override check.

    sconn = SyncConnection(cfg, operation_timeout=None, auto_prepare=False)
    assert sconn._operation_timeout is None  # pyright: ignore[reportPrivateUsage] - whitebox override check.
    assert sconn._auto_prepare is False  # pyright: ignore[reportPrivateUsage] - whitebox override check.

    # Async credential providers are rejected eagerly on sync handles.
    async def async_pw(_req: object) -> str:
        return 'pw'

    async def async_oauth(_req: object) -> str | None:
        return 'tok'

    for field_name, provider in (
        ('password', async_pw),
        ('sslpassword', async_pw),
        ('oauth_token', async_oauth),
    ):
        bad_cfg = ConnectionConfig(**{field_name: provider})  # type: ignore[arg-type]
        with pytest.raises(TypeError, match='synchronous'):
            SyncConnection(bad_cfg)
        with pytest.raises(TypeError, match='synchronous'):
            SyncPool(bad_cfg)

    # sequential=True is rejected on Pool, SyncPool, and SyncConnection.
    seq_cfg = ConnectionConfig(sequential=True)
    with pytest.raises(errors.ConfigurationError, match='sequential'):
        Pool(seq_cfg)
    with pytest.raises(errors.ConfigurationError, match='sequential'):
        SyncPool(seq_cfg)
    with pytest.raises(errors.ConfigurationError, match='sequential'):
        SyncConnection(seq_cfg)


def test_connection_config_shared_across_async_and_sync_pools(
    postgres: Postgres,
) -> None:
    cfg = ConnectionConfig(
        host='localhost',
        port=postgres.port,
        user='gres_test',
        dbname='postgres',
        password=postgres.password,
        sslrootcert=postgres.cert,
        application_name='shared-cfg',
    )

    async def run() -> None:
        async with Connection(cfg) as conn:
            assert conn.parameter_status('application_name') == 'shared-cfg'
            assert await conn.fetch_one('SELECT 1', row=scalar(int)) == 1
        async with (
            Pool(
                cfg, min_size=1, max_size=2, application_name='async-override'
            ) as pool,
            pool.connection() as conn,
        ):
            assert conn.parameter_status('application_name') == 'async-override'

    asyncio.run(run())

    with SyncConnection(cfg) as sconn:
        assert sconn.parameter_status('application_name') == 'shared-cfg'
        assert sconn.fetch_one('SELECT 2', row=scalar(int)) == 2

    with (
        SyncPool(
            cfg, min_size=1, max_size=2, application_name='sync-override'
        ) as spool,
        spool.connection() as sconn,
    ):
        assert sconn.parameter_status('application_name') == 'sync-override'


def test_status_properties_connection_and_pool(postgres: Postgres) -> None:
    cfg = ConnectionConfig(
        host='localhost',
        port=postgres.port,
        user='gres_test',
        dbname='postgres',
        password=postgres.password,
        sslrootcert=postgres.cert,
    )

    async def run() -> None:
        conn = Connection(cfg)
        assert conn.is_open is False
        assert conn.closed is False
        assert conn.in_transaction is False
        assert conn.backend_pid is None
        assert conn.server_version is None
        assert conn.parameter_status('TimeZone') is None

        await conn.open()
        assert conn.is_open is True
        assert conn.closed is False
        assert conn.in_transaction is False
        pid = await conn.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
        assert conn.backend_pid == pid
        assert conn.server_version is not None
        assert conn.server_version[0] >= 18
        assert conn.parameter_status('TimeZone') is not None

        async with conn.transaction():
            assert conn.in_transaction is True
        assert conn.in_transaction is False

        await conn.aclose()
        assert conn.is_open is False
        assert conn.closed is True
        assert conn.in_transaction is False
        assert conn.backend_pid is None
        assert conn.server_version is None
        assert conn.parameter_status('TimeZone') is None

        pool = Pool(cfg, min_size=1, max_size=3)
        assert pool.is_open is False
        assert pool.closed is False
        assert pool.min_size == 1
        assert pool.max_size == 3
        await pool.open()
        assert pool.is_open is True
        assert pool.closed is False
        await pool.aclose()
        assert pool.is_open is False
        assert pool.closed is True

    asyncio.run(run())

    sconn = SyncConnection(cfg)
    assert sconn.is_open is False
    assert sconn.closed is False
    assert sconn.in_transaction is False
    assert sconn.backend_pid is None
    assert sconn.server_version is None
    assert sconn.parameter_status('TimeZone') is None

    sconn.open()
    assert sconn.is_open is True
    assert sconn.closed is False
    assert sconn.in_transaction is False
    spid = sconn.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
    assert sconn.backend_pid == spid
    assert sconn.server_version is not None
    assert sconn.server_version[0] >= 18
    assert sconn.parameter_status('TimeZone') is not None

    with sconn.transaction():
        assert sconn.in_transaction is True
    assert sconn.in_transaction is False

    sconn.close()
    assert sconn.is_open is False
    assert sconn.closed is True
    assert sconn.in_transaction is False
    assert sconn.backend_pid is None
    assert sconn.server_version is None
    assert sconn.parameter_status('TimeZone') is None

    spool = SyncPool(cfg, min_size=1, max_size=3)
    assert spool.is_open is False
    assert spool.closed is False
    assert spool.min_size == 1
    assert spool.max_size == 3
    spool.open()
    assert spool.is_open is True
    assert spool.closed is False
    spool.close()
    assert spool.is_open is False
    assert spool.closed is True


def test_pool_configure_hook_async(postgres: Postgres) -> None:
    cfg = ConnectionConfig(
        host='localhost',
        port=postgres.port,
        user='gres_test',
        dbname='postgres',
        password=postgres.password,
        sslrootcert=postgres.cert,
    )

    async def setup(conn: Connection) -> None:
        calls.append(conn.backend_pid or 0)
        await conn.execute("SET application_name = 'configured'")
        await conn.execute("SELECT set_config('app.configured', 'yes', false)")

    calls: list[int] = []

    with pytest.raises(errors.ConfigurationError, match='transaction'):
        Pool(cfg, pool_mode='transaction', configure=setup)
    with pytest.raises(errors.ConfigurationError, match='transaction'):
        Pool(cfg.replace(pool_mode='transaction'), configure=setup)

    async def run() -> None:
        async with Pool(cfg, min_size=1, max_size=1, configure=setup) as pool:
            # Warmed once during open(); first checkout reuses without re-running.
            assert len(calls) == 1
            async with pool.connection() as conn:
                assert len(calls) == 1
                assert conn.parameter_status('application_name') == 'configured'
                val = await conn.fetch_one(
                    "SELECT current_setting('app.configured', true)", row=scalar(str)
                )
                assert val == 'yes'
                # Dirty session with SET + temp table + manual PREPARE (forces DISCARD ALL).
                await conn.execute("SET application_name = 'dirty'")
                await conn.execute('CREATE TEMP TABLE cfg_tmp (x int)')
                await conn.execute('PREPARE cfg_manual_p AS SELECT 1')

            # After DISCARD ALL reset, configure automatically re-runs before next borrower.
            async with pool.connection() as conn:
                assert conn.parameter_status('application_name') == 'configured'
                val = await conn.fetch_one(
                    "SELECT current_setting('app.configured', true)", row=scalar(str)
                )
                assert val == 'yes'
                exists = await conn.fetch_one(
                    "SELECT to_regclass('pg_temp.cfg_tmp') IS NOT NULL",
                    row=scalar(bool),
                )
                assert exists is False

            # One-shot pool operations also see configured session.
            one_shot = await pool.fetch_one(
                "SELECT current_setting('app.configured', true)", row=scalar(str)
            )
            assert one_shot == 'yes'

        # Leaving an open transaction inside configure fails cleanly and retires the session.
        async def bad_tx(conn: Connection) -> None:
            await conn.execute('BEGIN')

        with pytest.raises(errors.InterfaceError, match='open transaction'):
            async with Pool(cfg, min_size=1, max_size=1, configure=bad_tx):
                pass

    asyncio.run(run())


def test_pool_configure_hook_sync(postgres: Postgres) -> None:
    cfg = ConnectionConfig(
        host='localhost',
        port=postgres.port,
        user='gres_test',
        dbname='postgres',
        password=postgres.password,
        sslrootcert=postgres.cert,
    )

    calls: list[int] = []

    def setup(conn: SyncConnection) -> None:
        calls.append(conn.backend_pid or 0)
        conn.execute("SET application_name = 'configured-sync'")
        conn.execute("SELECT set_config('app.configured', 'yes', false)")

    with pytest.raises(errors.ConfigurationError, match='transaction'):
        SyncPool(cfg, pool_mode='transaction', configure=setup)
    with pytest.raises(errors.ConfigurationError, match='transaction'):
        SyncPool(cfg.replace(pool_mode='transaction'), configure=setup)

    with SyncPool(cfg, min_size=1, max_size=1, configure=setup) as pool:
        with pool.connection() as conn:
            assert conn.parameter_status('application_name') == 'configured-sync'
            val = conn.fetch_one(
                "SELECT current_setting('app.configured', true)", row=scalar(str)
            )
            assert val == 'yes'
            conn.execute("SET application_name = 'dirty'")
            conn.execute('CREATE TEMP TABLE cfg_sync_tmp (x int)')
            conn.execute('PREPARE cfg_sync_manual_p AS SELECT 1')

        with pool.connection() as conn:
            assert conn.parameter_status('application_name') == 'configured-sync'
            val = conn.fetch_one(
                "SELECT current_setting('app.configured', true)", row=scalar(str)
            )
            assert val == 'yes'
            exists = conn.fetch_one(
                "SELECT to_regclass('pg_temp.cfg_sync_tmp') IS NOT NULL",
                row=scalar(bool),
            )
            assert exists is False

        one_shot = pool.fetch_one(
            "SELECT current_setting('app.configured', true)", row=scalar(str)
        )
        assert one_shot == 'yes'
        assert len(calls) >= 2

    leave_open = False

    def bad_tx(conn: SyncConnection) -> None:
        if leave_open:
            conn.execute('BEGIN')

    with SyncPool(cfg, min_size=1, max_size=1, configure=bad_tx) as pool:
        leave_open = True
        with (
            pytest.raises(errors.InterfaceError, match='open transaction'),
            pool.connection(),
        ):
            pass
        assert pool.stats.in_use == 0


def test_configure_cannot_publish_an_active_stream(postgres: Postgres) -> None:
    # A stream holds the session even when the server isn't inside BEGIN.
    async def run() -> None:
        stack = AsyncExitStack()

        async def hold(conn: Connection) -> None:
            await stack.enter_async_context(conn.stream('SELECT 1'))

        pool = postgres.pool(configure=hold, cleanup_timeout=0.25)
        try:
            with pytest.raises(errors.InterfaceError, match='unfinished operation'):
                await pool.open()
            assert not pool.is_open
        finally:
            with suppress(errors.Error):  # The failed opening retired this stream.
                await stack.aclose()
            await pool.aclose()

    asyncio.run(run())
    stack = ExitStack()

    def hold_sync(conn: SyncConnection) -> None:
        stack.enter_context(conn.stream('SELECT 1'))

    pool = postgres.sync_pool(configure=hold_sync, cleanup_timeout=0.25)
    try:
        with pytest.raises(errors.InterfaceError, match='unfinished operation'):
            pool.open()
        assert not pool.is_open
    finally:
        with suppress(errors.Error):  # The failed opening retired this stream.
            stack.close()
        pool.close()


@pytest.mark.parametrize('min_size', [0, 2])
@pytest.mark.parametrize('failure', ['raises', 'open transaction'])
def test_pool_open_fails_fast_on_bad_configure(
    postgres: Postgres, failure: str, min_size: int
) -> None:
    cfg = ConnectionConfig(
        host='localhost',
        port=postgres.port,
        user='gres_test',
        dbname='postgres',
        password=postgres.password,
        sslrootcert=postgres.cert,
        application_name=f'bad-configure-{min_size}-{failure}',
    )
    expected: type[Exception] = (
        LookupError if failure == 'raises' else errors.InterfaceError
    )
    broken = True

    async def setup(conn: Connection) -> None:
        if not broken:
            return
        if failure == 'raises':
            raise LookupError(failure)
        await conn.execute('BEGIN')

    def setup_sync(conn: SyncConnection) -> None:
        if not broken:
            return
        if failure == 'raises':
            raise LookupError(failure)
        conn.execute('BEGIN')

    async def wait_for_no_sessions() -> None:
        async with postgres.connect() as admin, asyncio.timeout(10):
            # A closed backend leaves pg_stat_activity shortly after its socket.
            for _ in range(1000):
                if not await admin.fetch_one(
                    'SELECT count(*) FROM pg_stat_activity WHERE application_name = $1',
                    (cfg.application_name,),
                    row=scalar(int),
                ):
                    return
                await asyncio.sleep(0.01)
        pytest.fail('a failed open left a session behind')

    async def run_async() -> None:
        nonlocal broken
        pool = Pool(cfg, min_size=min_size, max_size=2, configure=setup)
        with pytest.raises(expected, match=failure):
            await pool.open()
        assert not pool.is_open
        assert not pool.closed
        await wait_for_no_sessions()
        broken = False
        async with pool, pool.connection() as conn:
            assert await conn.fetch_one('SELECT 1', row=scalar(int)) == 1

    asyncio.run(run_async())
    asyncio.run(wait_for_no_sessions())

    broken = True
    pool = SyncPool(cfg, min_size=min_size, max_size=2, configure=setup_sync)
    with pytest.raises(expected, match=failure):
        pool.open()
    assert not pool.is_open
    assert not pool.closed
    asyncio.run(wait_for_no_sessions())
    broken = False
    with pool, pool.connection() as conn:
        assert conn.fetch_one('SELECT 1', row=scalar(int)) == 1


def test_transaction_repr_and_sync_rollback_idempotent(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            tx = db.transaction()
            assert repr(tx) == '<gres.Transaction transaction unentered>'
            async with tx:
                assert repr(tx) == '<gres.Transaction transaction active>'
                sp = tx.savepoint()
                assert repr(sp) == '<gres.Transaction transaction unentered>'
                async with sp:
                    assert repr(sp) == '<gres.Transaction savepoint active>'
                assert repr(sp) == '<gres.Transaction savepoint released>'
            assert repr(tx) == '<gres.Transaction transaction committed>'

            tx2 = db.transaction()
            async with tx2:
                await tx2.rollback()
                assert repr(tx2) == '<gres.Transaction transaction rolled_back>'

    asyncio.run(run())

    with postgres.sync_connect() as sdb:
        sdb.execute('CREATE TEMP TABLE rb_test (id int PRIMARY KEY)')
        with sdb.transaction() as stx:
            with pytest.raises(errors.IntegrityError):
                stx.execute_many('INSERT INTO rb_test VALUES ($1)', [(1,), (1,)])
            stx.rollback()
            # Idempotent second rollback and cleared _batch_failure.
            stx.rollback()
            assert stx.outcome == 'rolled_back'


def test_cached_plan_0a000_note_async_and_sync(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db, postgres.connect() as ddl_db:
            await ddl_db.execute('DROP TABLE IF EXISTS plan_ddl_async')
            await ddl_db.execute('CREATE TABLE plan_ddl_async (id int, val int)')
            await ddl_db.execute('INSERT INTO plan_ddl_async VALUES (1, 10)')
            try:
                # Run twice to trigger auto_prepare caching on db.
                await db.fetch_one('SELECT * FROM plan_ddl_async WHERE id = $1', (1,))
                await db.fetch_one('SELECT * FROM plan_ddl_async WHERE id = $1', (1,))
                # Alter table from a second session so db's cached plan becomes stale.
                await ddl_db.execute(
                    'ALTER TABLE plan_ddl_async ALTER COLUMN val TYPE text'
                )
                with pytest.raises(errors.NotSupportedError) as exc_info:
                    await db.fetch_one(
                        'SELECT * FROM plan_ddl_async WHERE id = $1', (1,)
                    )
                assert exc_info.value.sqlstate == '0A000'
                notes = getattr(exc_info.value, '__notes__', [])
                assert any('auto_prepare cached this statement' in n for n in notes)
            finally:
                await ddl_db.execute('DROP TABLE IF EXISTS plan_ddl_async')

    asyncio.run(run())

    with postgres.sync_connect() as sdb, postgres.sync_connect() as sddl:
        sddl.execute('DROP TABLE IF EXISTS plan_ddl_sync')
        sddl.execute('CREATE TABLE plan_ddl_sync (id int, val int)')
        sddl.execute('INSERT INTO plan_ddl_sync VALUES (1, 10)')
        try:
            sdb.fetch_one('SELECT * FROM plan_ddl_sync WHERE id = $1', (1,))
            sdb.fetch_one('SELECT * FROM plan_ddl_sync WHERE id = $1', (1,))
            sddl.execute('ALTER TABLE plan_ddl_sync ALTER COLUMN val TYPE text')
            with pytest.raises(errors.NotSupportedError) as exc_info:
                sdb.fetch_one('SELECT * FROM plan_ddl_sync WHERE id = $1', (1,))
            assert exc_info.value.sqlstate == '0A000'
            notes = getattr(exc_info.value, '__notes__', [])
            assert any('auto_prepare cached this statement' in n for n in notes)
        finally:
            sddl.execute('DROP TABLE IF EXISTS plan_ddl_sync')
