"""Stream projection must consume exactly one complete row per pull."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest
from gres import Adapter, Identifier, scalar

if TYPE_CHECKING:
    from conftest import Postgres


def _adapter() -> Adapter[int, int]:
    def decode(value: int) -> int:
        if value == 1:
            raise ValueError('rejected first column')
        return value

    return Adapter(Identifier('pg_catalog', 'int4'), int, decode=decode)


def test_stream_continues_at_next_row_after_adapter_error(postgres: Postgres) -> None:
    async def run() -> None:
        async with (
            postgres.connect() as db,
            db.stream(
                'VALUES (1, 10), (2, 20)', row=tuple, column_adapters={0: _adapter()}
            ) as rows,
        ):
            with pytest.raises(ValueError, match='rejected first column'):
                await anext(rows)
            assert await anext(rows) == (2, 20)

    asyncio.run(run())


def test_sync_stream_continues_at_next_row_after_adapter_error(
    postgres: Postgres,
) -> None:
    with (
        postgres.sync_connect() as db,
        db.stream(
            'VALUES (1, 10), (2, 20)', row=tuple, column_adapters={0: _adapter()}
        ) as rows,
    ):
        with pytest.raises(ValueError, match='rejected first column'):
            next(rows)
        assert next(rows) == (2, 20)


def test_stream_converter_cannot_end_iteration(postgres: Postgres) -> None:
    class End(StopAsyncIteration):
        pass

    def convert(value: int) -> int:
        if value == 2:
            raise End('rejected second row')
        return value

    async def run() -> None:
        async with (
            postgres.connect() as db,
            db.stream('VALUES (1), (2), (3)', row=scalar(convert)) as rows,
        ):
            assert await anext(rows) == 1
            with pytest.raises(RuntimeError, match='StopAsyncIteration') as exc:
                _ = [row async for row in rows]
            assert isinstance(exc.value.__cause__, End)
            assert [row async for row in rows] == [3]

    asyncio.run(run())


def test_sync_stream_converter_cannot_end_iteration(postgres: Postgres) -> None:
    class End(StopIteration):
        pass

    def convert(value: int) -> int:
        if value == 2:
            raise End('rejected second row')
        return value

    with (
        postgres.sync_connect() as db,
        db.stream('VALUES (1), (2), (3)', row=scalar(convert)) as rows,
    ):
        assert next(rows) == 1
        with pytest.raises(RuntimeError, match='StopIteration') as exc:
            list(rows)
        assert isinstance(exc.value.__cause__, End)
        assert list(rows) == [3]
