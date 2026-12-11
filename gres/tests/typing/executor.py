"""Static consumer checks: resource choice must not erase result types."""

from collections import UserList
from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any, NamedTuple, assert_type, reveal_type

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


class NamedResult(NamedTuple):
    n: int


async def collection_results(db: Connection) -> None:
    json_object = await db.fetch_one(
        "SELECT jsonb_build_object('n', 1)", row=scalar(dict)
    )
    reveal_type(json_object)
    assert_type(json_object, dict[str, Any])
    assert_type(
        await db.fetch_one(
            "SELECT json_build_object('n', 1)", row=scalar(dict[str, int])
        ),
        dict[str, int],
    )
    array = await db.fetch_optional('SELECT ARRAY[1]', row=scalar(list))
    reveal_type(array)
    assert_type(array, list[Any] | None)
    assert_type(
        await db.fetch_optional('SELECT ARRAY[1]', row=scalar(list[int])),
        list[int] | None,
    )
    # An adapter for this column supplies a Python tuple.
    tuples = await db.fetch_all('SELECT pair FROM readings', row=scalar(tuple))
    reveal_type(tuples)
    assert_type(tuples, list[tuple[object, ...]])
    assert_type(
        await db.fetch_all('SELECT pair FROM readings', row=scalar(tuple[int, str])),
        list[tuple[int, str]],
    )
    assert_type(
        await db.fetch_one('SELECT NULL::int', row=scalar(int | None)), int | None
    )
    assert_type(await db.fetch_one('SELECT 1', row=scalar(NamedResult)), NamedResult)
    assert_type(await db.fetch_one('SELECT 1', row=tuple[float]), tuple[float])
    assert_type(await db.fetch_one("SELECT 'pending'", row=tuple[Phase]), tuple[Phase])

    async with db.stream('SELECT ARRAY[1]', row=scalar(list)) as rows:
        assert_type(await anext(rows), list[Any])
    async with db.prepare(
        "SELECT jsonb_build_object('n', 1)", row=scalar(dict)
    ) as prepared:
        assert_type(await prepared.fetch_one(), dict[str, Any])
    async with db.prepare('SELECT ARRAY[1]', row=scalar(list[int])) as prepared:
        assert_type(await prepared.fetch_one(), list[int])
        assert_type(await prepared.fetch_optional(), list[int] | None)
        assert_type(await prepared.fetch_all(), list[list[int]])


async def collection_rows(db: Connection) -> None:
    assert_type(await db.fetch_all('SELECT 1 AS n', row=dict), list[dict[str, object]])
    assert_type(
        await db.fetch_optional('SELECT 1', row=tuple), tuple[object, ...] | None
    )
    assert_type(
        await db.fetch_optional('SELECT 1', row=tuple[int | None]),
        tuple[int | None] | None,
    )
    async with db.stream('SELECT 1 AS n', row=dict) as rows:
        assert_type(await anext(rows), dict[str, object])
    async with db.stream('SELECT 1', row=tuple) as rows:
        assert_type(await anext(rows), tuple[object, ...])
    async with db.prepare('SELECT 1 AS n', row=dict) as prepared:
        assert_type(await prepared.fetch_one(), dict[str, object])
    async with db.prepare('SELECT 1', row=tuple) as prepared:
        assert_type(await prepared.fetch_one(), tuple[object, ...])


async def positional_bindings(
    db: Executor, values: Sequence[int], wrapped: UserList[int]
) -> None:
    await db.execute('SELECT $1::int', tuple(values))
    await db.execute('SELECT $1::int', tuple(wrapped))
    await db.execute('SELECT $1::int', 'text')  # pyright: ignore[reportArgumentType] - Text is a value, not a parameter bundle.
