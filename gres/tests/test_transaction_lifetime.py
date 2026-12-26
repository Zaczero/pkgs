"""A transaction handle cannot dispatch a write after its scope ends."""

from __future__ import annotations

import asyncio
from contextlib import ExitStack
from typing import TYPE_CHECKING

import pytest
from gres import errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres


def test_rollback_ends_transaction_and_prepared_handles(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as observer:
            await observer.execute('CREATE TABLE async_scope(n int)')
            try:
                async with postgres.connect() as db, db.transaction() as tx:
                    async with tx.prepare(
                        'INSERT INTO async_scope VALUES (1) RETURNING n',
                        row=scalar(int),
                    ) as stmt:
                        assert await stmt.fetch_one() == 1
                        await tx.rollback()
                        with pytest.raises(errors.InterfaceError):
                            await tx.execute('INSERT INTO async_scope VALUES (2)')
                        with pytest.raises(errors.InterfaceError) as rejected:
                            await stmt.fetch_one()
                        assert rejected.value.dispatch_state == 'not_sent'
                    await db.execute('INSERT INTO async_scope VALUES (3)')
                assert tx.outcome == 'rolled_back'
                assert await observer.fetch_all(
                    'SELECT n FROM async_scope', row=scalar(int)
                ) == [3]
            finally:
                await observer.execute('DROP TABLE async_scope')

    asyncio.run(run())


def test_sync_rollback_ends_transaction_and_prepared_handles(
    postgres: Postgres,
) -> None:
    with postgres.sync_connect() as observer:
        observer.execute('CREATE TABLE sync_scope(n int)')
        try:
            with postgres.sync_connect() as db, ExitStack() as stack:
                with db.transaction() as tx:
                    stmt = stack.enter_context(
                        tx.prepare(
                            'INSERT INTO sync_scope VALUES (1) RETURNING n',
                            row=scalar(int),
                        )
                    )
                    assert stmt.fetch_one() == 1
                    tx.rollback()
                    with pytest.raises(errors.InterfaceError):
                        tx.execute('INSERT INTO sync_scope VALUES (2)')
                    with pytest.raises(errors.InterfaceError):
                        stmt.fetch_one()
                assert tx.outcome == 'rolled_back'
                with pytest.raises(errors.InterfaceError) as rejected:
                    stmt.fetch_one()
                assert rejected.value.dispatch_state == 'not_sent'
                db.execute('INSERT INTO sync_scope VALUES (3)')
            assert observer.fetch_all('SELECT n FROM sync_scope', row=scalar(int)) == [
                3
            ]
        finally:
            observer.execute('DROP TABLE sync_scope')


def test_sync_orphaned_savepoint_retires_session(postgres: Postgres) -> None:
    with postgres.sync_connect() as db, ExitStack() as inner, ExitStack() as outer:
        tx = outer.enter_context(db.transaction())
        child = inner.enter_context(tx.savepoint())
        with pytest.raises(errors.InterfaceError, match='inner transaction'):
            outer.close()
        assert db.closed
        assert tx.outcome == child.outcome == 'unknown'


def test_sync_nested_session_loss(postgres: Postgres) -> None:
    with postgres.sync_connect() as db:
        with (
            pytest.raises(errors.TransactionLostError),
            db.transaction() as tx,
            tx.savepoint() as sp,
        ):
            db.close()
        assert tx.outcome == sp.outcome == 'rolled_back'

    with postgres.sync_connect() as db:
        with (
            pytest.raises(errors.InterfaceError, match='raw SQL') as raw,
            db.transaction() as tx,
            tx.savepoint() as sp,
        ):
            sp.execute('COMMIT')
        assert raw.value.connection_invalidated is True
        assert raw.value.dispatch_state == 'possibly_sent'
        assert tx.outcome == 'committed'
        assert sp.outcome == 'unknown'


def test_sync_savepoint_ownership(postgres: Postgres) -> None:
    with postgres.sync_connect() as db, db.transaction() as tx:
        # A caught statement error aborts only the child. The native control must
        # restore and release that savepoint, not commit or strand the parent.
        child = tx.savepoint()

        with (
            pytest.raises(errors.TransactionLostError, match='rolled back'),
            child,
            pytest.raises(errors.ServerError),
        ):
            tx.execute('SELECT 1 / 0')
        assert child.outcome == 'rolled_back'
        assert tx.fetch_one('SELECT 1', row=scalar(int)) == 1
    assert tx.outcome == 'committed'

    with postgres.sync_connect() as db:
        with (
            pytest.raises(errors.InterfaceError, match='raw SQL'),
            db.transaction() as tx,
            tx.savepoint(),
        ):
            tx.execute('SAVEPOINT __gres_scope')
        assert db.closed
        assert tx.outcome == 'unknown'


def test_sync_binding_cannot_follow_a_returned_lease(postgres: Postgres) -> None:
    with (
        postgres.sync_pool(min_size=1, max_size=1) as pool,
        pool.connection() as old,
        old.prepare('SELECT $n::int', row=scalar(int)) as stmt,
        ExitStack() as stack,
    ):

        class Params(dict[str, int]):
            def __getitem__(self, key: str) -> int:
                old.close()
                new = stack.enter_context(pool.connection())
                stack.enter_context(new.transaction())
                return super().__getitem__(key)

        with pytest.raises(errors.InterfaceError) as rejected:
            stmt.fetch_one(Params(n=7))
        assert rejected.value.dispatch_state == 'not_sent'
        # The next borrower's transaction must still commit on context exit.
