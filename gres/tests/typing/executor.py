"""Static consumer checks: resource choice must not erase result types."""

from dataclasses import dataclass
from enum import Enum
from typing import assert_type

from gres import (
    BatchResult,
    Codec,
    Connection,
    EnumBinding,
    Executor,
    Identifier,
    Notification,
    PgCircle,
    PgPoint,
    Pool,
    Transaction,
    scalar,
)


@dataclass
class Ticket:
    number: int


async def read_ticket(db: Executor) -> Ticket:
    assert_type(
        await db.fetch_optional('SELECT $1::int', (1,), row=scalar(int)), int | None
    )
    assert_type(await db.fetch_one('SELECT 1', row=tuple), tuple[object, ...])
    assert_type(await db.fetch_one('SELECT 1 AS n', row=dict), dict[str, object])
    async with db.stream('SELECT 1 AS number', row=Ticket) as rows:
        assert_type(await anext(rows), Ticket)
    return assert_type(await db.fetch_one('SELECT 1 AS number', row=Ticket), Ticket)


async def resource_types(
    pool: Pool, conn: Connection, tx: Transaction, sp: Transaction
) -> None:
    assert_type(await tx.execute_many('SELECT $1::int', [(1,), (2,)]), BatchResult)
    async with pool.listen('jobs') as notifications:
        assert_type(await anext(notifications), Notification)
    async with conn.prepare('SELECT $1::int AS number', row=Ticket) as statement:
        assert_type(await statement.fetch_one((73,)), Ticket)
        assert_type(await statement.fetch_optional((73,)), Ticket | None)
    await read_ticket(pool)
    await read_ticket(conn)
    await read_ticket(tx)
    await read_ticket(sp)


class Phase(Enum):
    QUEUED = 'pending'


async def bound_values(db: Executor) -> None:
    phase = EnumBinding(Identifier('app', 'phase'), Phase, labels='value')
    assert_type(phase, EnumBinding[Phase])
    codec = Codec(
        Identifier('app', 'quantity'),
        str,
        format='text',
        decode=lambda raw: raw.tobytes().decode(),
    )
    assert_type(codec, Codec[str])
    assert_type(
        await db.fetch_one(
            'SELECT $1::app.phase',
            (Phase.QUEUED,),
            row=scalar(Phase),
            adapters=(phase,),
        ),
        Phase,
    )
    assert_type(
        await db.fetch_one(
            'SELECT 7 AS n', row=scalar(str), column_adapters={'n': codec}
        ),
        str,
    )


def match_circle(value: object) -> tuple[float, float, float] | None:
    match value:
        case PgCircle(PgPoint(x, y), radius):
            return assert_type((x, y, radius), tuple[float, float, float])
        case _:
            return None
