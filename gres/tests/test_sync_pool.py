"""Live PostgreSQL tests for thread-safe SyncPool backed by Rust SyncPoolCore."""

from __future__ import annotations

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from typing import TYPE_CHECKING

import pytest
from gres import errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres, RecordedMetrics


def test_sync_pool_lifecycle_stats_and_reset(postgres: Postgres) -> None:
    pool = postgres.sync_pool(min_size=2, max_size=4)
    assert 'unopened' in repr(pool)
    with pool:
        assert 'open' in repr(pool)
        st = pool.stats
        assert st.idle == 2
        assert st.in_use == 0
        assert st.waiters == 0

        # Direct pool query uses background deferred reset
        assert pool.fetch_one('SELECT $1::int', (11,), row=scalar(int)) == 11

        # Checked-out connection isolates temp state and resets on return
        with pool.connection() as conn:
            assert pool.stats.in_use == 1
            pid = conn.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            conn.execute('CREATE TEMP TABLE pool_temp (n int)')
        with pool.connection() as conn2:
            assert (
                conn2.fetch_one(
                    "SELECT to_regclass('pg_temp.pool_temp') IS NULL",
                    row=scalar(bool),
                )
                is True
            )
            assert pid > 0

        # Returning a connection with an open raw transaction rolls it back and raises InterfaceError
        def leak_tx() -> None:
            with pool.connection() as conn:
                conn.execute('BEGIN')

        with pytest.raises(errors.InterfaceError) as failure:
            leak_tx()
        assert failure.value.transaction_outcome == 'rolled_back'
        assert failure.value.dispatch_state == 'possibly_sent'
        assert failure.value.connection_invalidated is False

        pool.invalidate_types()
    assert 'closed' in repr(pool)
    with pytest.raises(errors.InterfaceError):
        pool.fetch_one('SELECT 1')


def test_sync_pool_close_revokes_checked_out_connection(postgres: Postgres) -> None:
    with postgres.sync_pool(cleanup_timeout=1) as pool:
        with (
            pool.connection() as conn,
            conn.prepare('SELECT 1', row=scalar(int)) as stmt,
        ):
            assert stmt.fetch_one() == 1
            pool.close()
            assert conn.closed and not conn.is_open
            assert pool.stats.in_use == pool.stats.pending_cleanup == 0
            with pytest.raises(errors.InterfaceError):
                conn.execute('SELECT 1')
            with pytest.raises(errors.InterfaceError):
                stmt.fetch_one()
        assert pool.stats.in_use == pool.stats.pending_cleanup == 0


def test_sync_pool_close_wakes_blocked_query(postgres: Postgres) -> None:
    with (
        postgres.sync_pool(max_size=1, cleanup_timeout=1) as pool,
        pool.connection() as conn,
        postgres.blocked_query(conn) as query,
    ):
        pool.close()
        with pytest.raises(errors.Error):
            query.result(timeout=2)


@pytest.mark.skipif(os.name == 'nt', reason='Unix direct transport')
def test_sync_pool_waits_for_paused_listener_to_release_socket(
    postgres: Postgres,
) -> None:
    with postgres.sync_pool(cleanup_timeout=0.1) as pool:
        # A paused iterator owns the direct socket until its context exits.
        with ExitStack() as listener:
            listener.enter_context(pool.listen('paused_pool_listener'))
            for _ in range(2):
                with pytest.raises(errors.TimeoutError):
                    pool.close()
                assert pool.stats.closing == 1
            with pytest.raises(errors.InterfaceError):
                listener.close()
        pool.close()
        assert pool.stats.pending_cleanup == 0


def test_sync_pool_multithreaded_stress(postgres: Postgres) -> None:
    with postgres.sync_pool(min_size=2, max_size=4, max_waiters=64) as pool:
        pool.execute('DROP TABLE IF EXISTS sync_pool_stress')
        pool.execute('CREATE TABLE sync_pool_stress (tid int, seq int)')
        try:

            def worker(tid: int) -> int:
                total = 0
                for seq in range(15):
                    total += pool.fetch_one(
                        'SELECT $1::int + $2::int', (tid, seq), row=scalar(int)
                    )
                    if seq % 5 == 0:
                        with pool.transaction() as tx:
                            tx.execute(
                                'INSERT INTO sync_pool_stress VALUES ($1, $2)',
                                (tid, seq),
                            )
                    if seq % 7 == 0:
                        with (
                            pool.connection() as conn,
                            conn.prepare('SELECT $1::int * 2', row=scalar(int)) as stmt,
                        ):
                            assert stmt.fetch_one((seq,)) == seq * 2
                return total

            with ThreadPoolExecutor(max_workers=12) as ex:
                results = list(ex.map(worker, range(12)))
            assert len(results) == 12
            rows = pool.fetch_one(
                'SELECT count(*) FROM sync_pool_stress', row=scalar(int)
            )
            assert rows == 12 * 3
            # Give background deferred resets a brief moment to settle
            deadline = time.monotonic() + 2.0
            while pool.stats.pending_cleanup and time.monotonic() < deadline:
                time.sleep(0.01)
            st = pool.stats
            assert st.in_use == 0
            assert st.waiters == 0
            assert st.idle >= 2
        finally:
            pool.execute('DROP TABLE IF EXISTS sync_pool_stress')


def test_sync_pool_busy_and_checkout_timeout(postgres: Postgres) -> None:
    with (
        postgres.sync_pool(min_size=1, max_size=1, max_waiters=0) as pool,
        pool.connection(),
        pytest.raises(errors.PoolBusyError),
    ):
        pool.fetch_one('SELECT 1')

    with (
        postgres.sync_pool(min_size=1, max_size=1, max_waiters=4) as pool,
        pool.connection(),
    ):
        with pytest.raises(errors.TimeoutError) as info:
            pool.fetch_one('SELECT 1', timeout=0.05)
        assert info.value.phase == 'pool_wait'


def test_sync_pool_max_idle_expiry(postgres: Postgres) -> None:
    with postgres.sync_pool(min_size=1, max_size=3, max_idle=0.15) as pool:
        barrier = threading.Barrier(3)

        def hold() -> None:
            with pool.connection() as conn:
                conn.execute('SELECT 1')
                barrier.wait(timeout=5.0)

        threads = [threading.Thread(target=hold) for _ in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        # Wait for surplus idle connections (> min_size=1) to expire
        deadline = time.monotonic() + 3.0
        while (
            pool.stats.idle != 1 or pool.stats.pending_cleanup > 0
        ) and time.monotonic() < deadline:
            time.sleep(0.05)
        assert pool.stats.idle == 1


def test_sync_pool_listen_and_metrics(
    postgres: Postgres, recorded_metrics: RecordedMetrics
) -> None:
    with postgres.sync_pool(
        min_size=1, max_size=3, meter_provider=recorded_metrics.provider
    ) as pool:
        with pool.listen('pool_events', timeout=5.0) as notes:
            pool.execute("SELECT pg_notify('pool_events', 'hello')")
            note = next(notes)
            assert note.channel == 'pool_events'
            assert note.payload == 'hello'
        assert pool.fetch_one('SELECT 1', row=scalar(int)) == 1


def test_sync_pool_min_size_zero_authenticates_on_open(postgres: Postgres) -> None:
    from gres import SyncPool

    bad_pool = SyncPool(
        host='localhost',
        port=postgres.port,
        dbname='postgres',
        user='gres_test',
        sslmode='verify-full',
        sslrootcert=postgres.cert,
        password=f'{postgres.password}-wrong',
        min_size=0,
        max_size=2,
    )
    with pytest.raises(errors.ServerError) as exc_info:
        bad_pool.open()
    assert exc_info.value.sqlstate == '28P01'
    assert not bad_pool.is_open

    # Also verify DirectTls works end-to-end over TCP+TLS with valid credentials.
    with SyncPool(
        host='localhost',
        port=postgres.port,
        dbname='postgres',
        user='gres_test',
        sslmode='verify-full',
        sslrootcert=postgres.cert,
        password=postgres.password,
        min_size=0,
        max_size=2,
    ) as tls_pool:
        assert tls_pool.fetch_one('SELECT $1::int + 1', (41,), row=scalar(int)) == 42
