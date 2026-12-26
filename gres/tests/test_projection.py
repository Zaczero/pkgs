"""Stream projection must consume exactly one complete row per pull."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest
from gres import Adapter, Identifier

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
