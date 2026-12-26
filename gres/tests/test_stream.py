"""Observe portal effects and ownership through public row streams on a real backend."""

from __future__ import annotations

import asyncio
import time
from contextvars import ContextVar
from typing import TYPE_CHECKING, assert_type

import pytest
from gres import INHERIT, errors, scalar

if TYPE_CHECKING:
    from arro3.core.types import ArrowArrayExportable
    from conftest import Postgres
    from gres import Executor


@pytest.mark.parametrize('fetch_size', [None, 1, 5])
def test_stream_rows(postgres: Postgres, fetch_size: int | None) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            async with db.stream(
                'SELECT n, n + 1 FROM generate_series(1,$1::int) n',
                (13,),
                row=tuple[int, int],
                fetch_size=fetch_size,
            ) as rows:
                result = [row async for row in rows]
                assert_type(result, list[tuple[int, int]])
                assert result == [(n, n + 1) for n in range(1, 14)]
            async with db.stream(
                'SELECT 1 WHERE false', fetch_size=fetch_size
            ) as empty:
                assert [item async for item in empty] == []

    asyncio.run(run())


@pytest.mark.parametrize('budget', ['stream', 'transaction', 'refill', 'idle'])
def test_stream_deadline(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch, budget: str
) -> None:
    async def run() -> None:
        loop = asyncio.get_running_loop()
        now = loop.time
        calls: list[int] = []

        def model(n: int) -> int:
            calls.append(n)
            if n == 1 and budget != 'idle':
                # Synchronous projection can overrun the budget before a timer runs.
                monkeypatch.setattr(loop, 'time', lambda: now() + 60)
            return n

        async def consume(source: Executor) -> None:
            async with source.stream(
                'SELECT n FROM generate_series(1,10) n',
                row=model,
                timeout=30 if budget in ('stream', 'idle') else INHERIT,
            ) as rows:
                if budget == 'refill':
                    assert await anext(rows) == 1
                    assert await anext(rows) == 2
                    return
                if budget == 'idle':
                    assert await anext(rows) == 1
                    monkeypatch.setattr(loop, 'time', lambda: now() + 60)
                with pytest.raises(errors.TimeoutError) as expired:
                    await anext(rows)
                assert expired.value.connection_invalidated
                assert expired.value.dispatch_state == 'possibly_sent'
                with pytest.raises(StopAsyncIteration):
                    await anext(rows)
                assert calls == [1]

        async with postgres.connect(operation_timeout=30) as db:
            if budget == 'transaction':
                # Catching expiry inside the stream cannot make the transaction commit.
                with pytest.raises(errors.TimeoutError, match='transaction deadline'):
                    async with db.transaction(timeout=30) as tx:
                        await consume(tx)
            else:
                await consume(db)

    asyncio.run(run())


def test_sync_stream_stops_at_conversion_deadline(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = time.monotonic
    calls: list[int] = []

    def model(n: int) -> int:
        calls.append(n)
        monkeypatch.setattr(time, 'monotonic', lambda: now() + 60)
        return n

    with (
        postgres.sync_connect() as db,
        db.stream(
            'SELECT n FROM generate_series(1,10) n', row=model, timeout=30
        ) as rows,
    ):
        with pytest.raises(errors.TimeoutError) as expired:
            next(rows)
        assert expired.value.connection_invalidated is True
        with pytest.raises(StopIteration):
            next(rows)
        assert calls == [1]


def test_arrow_deadline_during_import(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    from arro3.core import RecordBatch

    async def run() -> None:
        loop = asyncio.get_running_loop()
        now = loop.time

        def delayed_import(batch: ArrowArrayExportable) -> RecordBatch:
            result = RecordBatch.from_arrow(batch)
            monkeypatch.setattr(loop, 'time', lambda: now() + 60)
            return result

        async with (
            postgres.connect() as db,
            db.stream_arrow('SELECT generate_series(1,10)', timeout=30) as batches,
        ):
            monkeypatch.setattr(batches, '_import', delayed_import)
            with pytest.raises(errors.TimeoutError):
                await anext(batches)
            with pytest.raises(StopAsyncIteration):
                await anext(batches)

    asyncio.run(run())


@pytest.mark.parametrize('arrow', [False, True])
def test_close_checks_unread_fields_and_resynchronizes(
    postgres: Postgres, arrow: bool
) -> None:
    async def run() -> None:
        async with postgres.connect(max_value_bytes=0) as db:
            assert await db.fetch_one(
                'SELECT $1::text, $2::text', ('', None), row=tuple
            ) == ('', None)
            query = "SELECT 'x'::text AS oversized"
            with pytest.raises(
                errors.DecodingError, match='max_value_bytes'
            ) as failure:
                async with db.stream_arrow(query) if arrow else db.stream(query):
                    pass
            assert not failure.value.connection_invalidated
            assert await db.fetch_one("SELECT ''::text", row=scalar(str)) == ''

    asyncio.run(run())


def test_close_returning(postgres: Postgres) -> None:
    async def run() -> None:
        calls = []

        owner = asyncio.current_task()
        context = ContextVar('reader')
        context.set('consumer')

        def model(n: int) -> int:
            assert asyncio.current_task() is owner and context.get() == 'consumer'
            calls.append(n)
            return n

        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE changes(n int)')
            async with db.transaction() as tx:
                async with (
                    tx.transaction() as part,
                    part.stream(
                        'INSERT INTO changes SELECT generate_series(1,1000) RETURNING n',
                        row=model,
                        fetch_size=3,
                    ) as rows,
                ):
                    first = await anext(rows)
                    with pytest.raises(errors.InterfaceError):
                        await part.fetch_one('SELECT 1')
                assert calls == [first]
                assert (
                    await tx.fetch_one('SELECT count(*) FROM changes', row=scalar(int))
                    == 1000
                )
            with pytest.raises(errors.InterfaceError):
                await anext(rows)
            assert tx.outcome == 'committed'
            with pytest.raises(ZeroDivisionError):
                async with db.stream(
                    'SELECT n FROM changes', row=lambda n: 1 // (n - n), fetch_size=1
                ) as rows:
                    await anext(rows)
            assert (
                await db.fetch_one('SELECT count(*) FROM changes', row=scalar(int))
                == 1000
            )

    asyncio.run(run())


def test_large_continuous_close_reports_lost_transaction(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            with pytest.raises(errors.TransactionLostError):
                async with (
                    db.transaction() as tx,
                    tx.stream(
                        "SELECT repeat('a',4096) FROM generate_series(1,10000)",
                        row=scalar(str),
                    ) as rows,
                ):
                    assert len(await anext(rows)) == 4096
            with pytest.raises(errors.InterfaceError):
                await db.fetch_one('SELECT 1')

    asyncio.run(run())


def test_closed_stream_releases_factory(postgres: Postgres) -> None:
    from weakref import ref

    class Factory:
        def __call__(self, n: int) -> int:
            return n

    async def run() -> None:
        async with postgres.connect() as db:
            factory = Factory()
            reference = ref(factory)
            async with db.stream(
                'SELECT n FROM generate_series(1,1000) n', row=factory
            ) as rows:
                del factory
                assert await anext(rows) == 1
            assert reference() is None
            with pytest.raises(errors.InterfaceError):
                await anext(rows)

    asyncio.run(run())
