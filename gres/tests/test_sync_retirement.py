"""Physical session retirement while a sync caller is paused or blocked on the socket."""

from __future__ import annotations

import threading
import time
from typing import TYPE_CHECKING

import pytest
from gres import errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres
    from gres import SyncConnection


def _wait_for_disconnect(observer: SyncConnection, pid: int) -> None:
    end = time.monotonic() + 3
    while observer.fetch_one(
        'SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid = $1)',
        (pid,),
        row=scalar(bool),
    ):
        if time.monotonic() >= end:
            pytest.fail('expired backend still connected while the caller is paused')
        time.sleep(0.02)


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
