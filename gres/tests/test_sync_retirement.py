"""Physical session retirement while a sync caller is paused or blocked on the socket."""

from __future__ import annotations

import asyncio
import gc
import threading
import time
import weakref
from typing import TYPE_CHECKING

import pytest
from gres import SyncPool, errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres
    from gres import PasswordRequest, SyncConnection


def _wait_for_disconnect(observer: SyncConnection, pid: int) -> None:
    end = time.monotonic() + 3
    while observer.fetch_one(
        'SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid = $1)',
        (pid,),
        row=scalar(bool),
    ):
        if time.monotonic() >= end:
            pytest.fail('retired backend still connected')
        time.sleep(0.02)


def test_abandoned_pool_retires_sessions_with_provider_cycle(
    postgres: Postgres,
) -> None:
    def abandon() -> tuple[int, weakref.ReferenceType[SyncPool]]:
        def password(_: PasswordRequest) -> str:
            # Keep a back edge from the native session template to its pool.
            assert not pool.closed
            return postgres.password

        pool = SyncPool(
            host=postgres.host,
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            sslrootcert=postgres.cert,
            password=password,
            min_size=1,
            max_size=1,
        )
        pool.open()
        return pool.fetch_one('SELECT pg_backend_pid()', row=scalar(int)), weakref.ref(
            pool
        )

    with postgres.sync_connect() as observer:
        pid, ref = abandon()
        gc.collect()
        assert ref() is None
        _wait_for_disconnect(observer, pid)


def test_idle_transaction_deadline_releases_lock(postgres: Postgres) -> None:
    with postgres.sync_connect() as db, postgres.sync_connect() as observer:
        pid = db.backend_pid
        assert pid is not None
        tx = db.transaction(timeout=0.25)

        def hold_lock() -> None:
            with tx:
                tx.execute('SELECT pg_advisory_xact_lock($1::bigint)', (pid,))
                # Ending a savepoint must restore the enclosing idle deadline.
                with tx.savepoint() as child:
                    child.rollback()
                acquire = 'SELECT pg_try_advisory_xact_lock($1::bigint)'
                assert not observer.fetch_one(acquire, (pid,), row=scalar(bool))
                _wait_for_disconnect(observer, pid)
                assert observer.fetch_one(acquire, (pid,), row=scalar(bool))

        with pytest.raises(errors.TimeoutError):
            hold_lock()
        assert tx.outcome == 'rolled_back'
        assert db.closed


def test_paused_listener_deadline_releases_session(postgres: Postgres) -> None:
    with (
        postgres.sync_connect(cleanup_timeout=1) as db,
        postgres.sync_connect() as observer,
    ):
        pid = db.backend_pid
        assert pid is not None
        with (
            pytest.raises(errors.TimeoutError),
            db.listen('paused_listener', timeout=0.25) as notes,
        ):
            _wait_for_disconnect(observer, pid)
        # Keeping the iterator must not prevent connection cleanup.
        db.close()
        with pytest.raises(errors.InterfaceError):
            next(notes)


def test_close_wakes_worker_waiting_for_notification(postgres: Postgres) -> None:
    with (
        postgres.sync_connect(cleanup_timeout=1) as db,
        postgres.sync_connect() as observer,
    ):
        started = threading.Event()
        failed: list[errors.Error] = []

        def listen() -> None:
            try:
                with db.listen('close_worker') as notes:
                    started.set()
                    next(notes)
            except errors.Error as exc:
                failed.append(exc)

        worker = threading.Thread(target=listen, daemon=True)
        worker.start()
        try:
            assert started.wait(3)
            # Give the worker time to enter its indefinite socket wait.
            time.sleep(0.05)
            db.close()
            worker.join(1)
            assert not worker.is_alive()
            assert len(failed) == 1
        finally:
            if worker.is_alive():
                observer.execute('NOTIFY close_worker')
                worker.join(2)


def test_oversized_timeout_fails_before_dispatch(postgres: Postgres) -> None:
    with postgres.sync_connect() as db:
        with pytest.raises(errors.ConfigurationError) as rejected:
            db.execute('SELECT 1', timeout=1e30)
        assert rejected.value.dispatch_state == 'not_sent'
        assert db.fetch_one('SELECT 2', row=scalar(int)) == 2


def test_close_interrupts_background_refill(postgres: Postgres) -> None:
    stalled = threading.Event()

    def run(port: int) -> None:
        with SyncPool(
            host='127.0.0.1',
            port=port,
            sslmode='disable',
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            min_size=1,
            open_timeout=None,
            cleanup_timeout=1,
        ) as pool:
            pid = pool.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            with postgres.sync_connect() as observer:
                observer.execute('SELECT pg_terminate_backend($1)', (pid,))
            assert stalled.wait(5)
            # Context exit must drain the refill without a server response.

    async def proxy() -> None:
        ready = False

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            nonlocal ready
            if tag == b'Z':
                ready = True
            if ready and tag == b'R':
                stalled.set()
            return not stalled.is_set(), True

        async with postgres.intercept_port(forward) as port:
            await asyncio.to_thread(run, port)

    asyncio.run(proxy())
