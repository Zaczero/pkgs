"""Transaction cleanup and commit receipts can outlive the caller's deadline."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest
from gres import SyncConnection, errors, scalar

if TYPE_CHECKING:
    from collections.abc import Callable

    from conftest import Postgres
    from gres import SyncTransaction


def _delay_reply(
    postgres: Postgres,
    tag: bytes,
    message: bytes,
    operation: Callable[[SyncConnection], None],
    *,
    drop: bool = False,
) -> None:
    def run(port: int) -> None:
        with SyncConnection(
            host='127.0.0.1',
            port=port,
            sslmode='disable',
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            cleanup_timeout=2,
        ) as db:
            operation(db)

    async def proxy() -> None:
        delayed = False

        async def forward(kind: bytes, body: bytes) -> tuple[bool, bool]:
            nonlocal delayed
            if kind == tag and message in body:
                delayed = True
                # Only this reply crosses the work deadline, not the cleanup deadline.
                await asyncio.sleep(0.45)
                if drop:
                    return False, False
            return True, True

        async with postgres.intercept_port(forward) as port:
            await asyncio.to_thread(run, port)
        assert delayed

    asyncio.run(proxy())


@pytest.mark.parametrize('drop', [False, True])
def test_sync_commit_receipt_after_timeout(postgres: Postgres, drop: bool) -> None:
    def run(db: SyncConnection) -> None:
        tx = db.transaction(timeout=0.25)
        with pytest.raises(errors.TimeoutError) as timeout, tx:
            tx.execute('SELECT 1')
        expected = 'unknown' if drop else 'committed'
        assert tx.outcome == timeout.value.transaction_outcome == expected
        assert db.closed

    _delay_reply(postgres, b'C', b'COMMIT\0', run, drop=drop)


@pytest.mark.parametrize('command', ['ROLLBACK', 'ROLLBACK TO'])
def test_sync_delayed_completion(postgres: Postgres, command: str) -> None:
    def run(db: SyncConnection) -> None:
        if command == 'ROLLBACK TO':
            with db.transaction() as parent:
                with parent.savepoint(timeout=0.25) as child:
                    child.rollback()
                assert child.outcome == 'rolled_back'
                assert parent.fetch_one('SELECT 1', row=scalar(int)) == 1
            assert parent.outcome == 'committed'
        else:
            with db.transaction(timeout=0.25) as tx:
                tx.rollback()
            assert tx.outcome == 'rolled_back'
        assert db.fetch_one('SELECT 1', row=scalar(int)) == 1

    _delay_reply(postgres, b'C', b'ROLLBACK\0', run)


def _expire_during_cleanup(
    postgres: Postgres,
    tag: bytes,
    message: bytes,
    operation: Callable[[SyncTransaction], None],
) -> None:
    def run(db: SyncConnection) -> None:
        tx = db.transaction(timeout=0.25)

        def finish() -> None:
            with tx:
                operation(tx)
                assert db.closed

        with pytest.raises(errors.TimeoutError) as timeout:
            finish()
        # Cleanup completed. Only the subsequent COMMIT was refused.
        assert timeout.value.dispatch_state == 'not_sent'
        assert tx.outcome == 'unknown'

    _delay_reply(postgres, tag, message, run)


def test_parent_expiry_during_savepoint_rollback(postgres: Postgres) -> None:
    def rollback(parent: SyncTransaction) -> None:
        with parent.savepoint() as child:
            child.rollback()
        assert child.outcome == 'rolled_back'

    _expire_during_cleanup(postgres, b'C', b'ROLLBACK\0', rollback)


def test_transaction_expiry_during_copy_abort(postgres: Postgres) -> None:
    def abort(tx: SyncTransaction) -> None:
        tx.execute('CREATE TEMP TABLE observations(n int)')
        invalid = memoryview(b'2\n')
        invalid.release()
        with pytest.raises(errors.EncodingError) as primary:
            tx.copy_in('COPY observations FROM STDIN', [b'1\n', invalid])
        assert primary.value.connection_invalidated
        assert primary.value.dispatch_state == 'possibly_sent'
        assert not getattr(primary.value, '__notes__', ())

    _expire_during_cleanup(postgres, b'E', b'57014', abort)


def test_transaction_expiry_during_unread_stream_cleanup(postgres: Postgres) -> None:
    def drain(tx: SyncTransaction) -> None:
        with tx.copy_out('COPY (SELECT 1) TO STDOUT'):
            pass

    _expire_during_cleanup(postgres, b'C', b'COPY 1\0', drain)
