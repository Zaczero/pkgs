"""PostgreSQL notification registration, commit visibility, bounded retention and lease release."""

from __future__ import annotations

import asyncio
import copy
import pickle
import sys
from typing import TYPE_CHECKING, cast

import pytest
from gres import Notification, errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres


def test_listener_registration(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db, postgres.connect() as writer:
            await db.execute('LISTEN prior; LISTEN unrelated')
            name = 'Jobs."更新"'
            pid = await writer.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            async with db.listen(name, 'prior', name) as events:
                with pytest.raises(errors.InterfaceError):
                    await db.execute('SELECT 1')
                async with writer.transaction() as tx:
                    await tx.execute("NOTIFY prior, 'invisible'")
                    await tx.rollback()
                await writer.execute("NOTIFY unrelated, 'ignored'")
                async with writer.transaction() as tx:
                    await tx.execute('SELECT pg_notify($1,$2)', (name, 'ready'))
                    await tx.execute("NOTIFY prior, 'second'")
                first = await anext(events)
                second = await anext(events)
            assert copy.copy(first) is copy.deepcopy(first) is first
            assert pickle.loads(pickle.dumps(first)) == first  # ruff: ignore[suspicious-pickle-usage] - round-trip our own notification.
            assert sys.getsizeof(first) > sys.getsizeof(Notification('', '', pid))
            match first:
                case Notification(channel=channel, payload='ready', pid=sender):
                    assert (channel, sender) == (name, pid)
                case _:
                    pytest.fail('unexpected notification')
            assert (second.channel, second.payload) == ('prior', 'second')
            assert set(
                await db.fetch_all('SELECT pg_listening_channels()', row=scalar(str))
            ) == {'prior', 'unrelated'}
            with pytest.raises(ValueError, match='UTF-8 bytes'):
                async with db.listen('é' * 64):
                    pytest.fail('server-truncated channel admitted')
            await db.execute('BEGIN')
            with pytest.raises(errors.InterfaceError, match='transaction'):
                async with db.listen(name):
                    pytest.fail(
                        'LISTEN registration cannot commit in a raw transaction'
                    )
            await db.execute('ROLLBACK')

    asyncio.run(run())


@pytest.mark.parametrize('budget', [True, 0, -1, 1.5])
def test_listener_requires_positive_integer_budget(
    postgres: Postgres, budget: object
) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            with pytest.raises(ValueError, match='buffer_bytes'):
                async with db.listen('jobs', buffer_bytes=cast('int', budget)):
                    pytest.fail('invalid notification budget accepted')

    asyncio.run(run())


def test_listener_gap_and_pool_reuse(postgres: Postgres) -> None:
    async def run() -> None:
        async with (
            postgres.pool(
                max_size=1,
            ) as pool,
            postgres.connect() as writer,
        ):
            async with pool.listen('jobs', buffer_bytes=128) as events:
                assert pool.stats.in_use == 1 and pool.stats.idle == 0
                await writer.execute("SELECT pg_notify('jobs',repeat('x',256))")
                with pytest.raises(errors.NotificationOverflowError) as gap:
                    await anext(events)
                assert gap.value.connection_invalidated
            assert (
                await pool.fetch_one(
                    'SELECT count(*) FROM pg_listening_channels()', row=scalar(int)
                )
                == 0
            )
            async with pool.listen('idle') as events:
                reading = asyncio.ensure_future(anext(events))
                await asyncio.sleep(0)
                reading.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await reading
            assert await pool.fetch_one('SELECT 1', row=scalar(int)) == 1

    asyncio.run(run())


def test_listener_deadlines_and_failure(postgres: Postgres) -> None:
    async def run() -> None:
        async with (
            postgres.connect(operation_timeout=0.2) as db,
            postgres.connect() as writer,
        ):
            pid = await db.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            async with db.listen('delayed') as events:
                reading = asyncio.ensure_future(anext(events))
                # The sender deliberately commits later than the ordinary statement budget.
                await writer.execute('SELECT pg_sleep(0.35); NOTIFY delayed')
                assert (await reading).payload == ''
                await writer.execute('SELECT pg_terminate_backend($1)', (pid,))
                with pytest.raises(errors.ServerError) as ended:
                    await anext(events)
                assert (
                    ended.value.sqlstate == '57P01'
                    and ended.value.connection_invalidated
                )
        async with postgres.connect() as db:

            async def expire() -> None:
                async with db.listen('idle', timeout=0.2) as events:
                    await anext(events)

            with pytest.raises(errors.TimeoutError) as expired:
                await expire()
            assert expired.value.connection_invalidated
        for auto_prepare in (False, True):
            async with postgres.connect(
                pool_mode='transaction', auto_prepare=auto_prepare
            ) as db:
                with pytest.raises(
                    errors.ConfigurationError, match="pool_mode='session'"
                ):
                    async with db.listen('bad'):
                        pytest.fail('registered on transaction-pooled backend')
                assert not await db.fetch_all(
                    'SELECT pg_listening_channels()', row=tuple
                )

    asyncio.run(run())


def test_listener_survives_abandoned_wait(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db, postgres.connect() as writer:
            pid = await db.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            async with db.listen('beat') as events:
                for payload in ('first', 'second'):
                    with pytest.raises(TimeoutError):
                        await asyncio.wait_for(anext(events), 0.05)
                    await writer.execute('SELECT pg_notify($1, $2)', ('beat', payload))
                    assert (await anext(events)).payload == payload
                # Cancellation racing delivery neither loses nor reorders a notification.
                received: list[str] = []
                for n in range(100):
                    reading = asyncio.ensure_future(anext(events))
                    await writer.execute('SELECT pg_notify($1, $2)', ('beat', str(n)))
                    reading.cancel()
                    try:
                        received.append((await reading).payload)
                    except asyncio.CancelledError:
                        pass
                while len(received) < 100:
                    received.append((await anext(events)).payload)
                assert received == [str(n) for n in range(100)]
            assert pid == await db.fetch_one('SELECT pg_backend_pid()', row=scalar(int))

    asyncio.run(run())


def test_listener_wait_deadline_reported_once(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.pool(max_size=1) as pool:
            async with pool.listen('idle', timeout=0.1) as events:
                hint = r'listener wait deadline expired.*listen\(.*timeout='
                with pytest.raises(errors.TimeoutError, match=hint) as expired:
                    await anext(events)
                assert expired.value.connection_invalidated
            assert await pool.fetch_one('SELECT 1', row=scalar(int)) == 1

    asyncio.run(run())
