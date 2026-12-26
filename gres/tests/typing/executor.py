"""Static consumer checks: resource choice must not erase result types."""

import sys
from collections import UserList
from collections.abc import AsyncIterable, Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from enum import Enum
from typing import (
    Annotated,
    Literal,
    NamedTuple,
    NewType,
    Self,
    TypedDict,
    TypeVar,
    assert_never,
    assert_type,
    reveal_type,
)

from gres import (
    Array,
    BatchResult,
    BitString,
    Codec,
    ColumnAdapters,
    Command,
    Connection,
    ConnectionConfig,
    ConnectionSettings,
    Decoding,
    DispatchState,
    EnumBinding,
    Error,
    ErrorPhase,
    Executor,
    Identifier,
    IsolationLevel,
    MultiRange,
    Notification,
    PgCircle,
    PgPoint,
    Pool,
    Predicate,
    Query,
    QueryParams,
    Range,
    SQLSource,
    SSLMode,
    SyncConnection,
    SyncExecutor,
    SyncPool,
    Transaction,
    TransactionOutcome,
    TypeBinding,
    and_,
    scalar,
)

if sys.version_info >= (3, 12):
    from collections.abc import Buffer
    from typing import TypeAliasType
else:
    from typing_extensions import Buffer, TypeAliasType

if sys.version_info >= (3, 15):
    from typing import TypeForm
else:
    from typing_extensions import TypeForm


def resources(
    mode: SSLMode, isolation: IsolationLevel
) -> tuple[Connection, Transaction]:
    settings: ConnectionSettings = {'sslmode': mode, 'target_session_attrs': 'primary'}
    return Connection(**settings), Pool(**settings).transaction(isolation=isolation)


def scope_result(tx: Transaction, error: Error) -> None:
    assert_type(error.phase, ErrorPhase | None)
    assert_type(error.dispatch_state, DispatchState | None)
    assert_type(error.transaction_outcome, TransactionOutcome | None)
    result = assert_type(tx.outcome, TransactionOutcome | None)
    match result:
        case None | 'committed' | 'rolled_back' | 'released' | 'unknown':
            return
        case _:
            assert_never(result)


async def copy_buffers(
    db: Executor, chunks: Iterable[Buffer] | AsyncIterable[Buffer]
) -> None:
    await db.copy_in('COPY tickets FROM STDIN', chunks)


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


TicketId = NewType('TicketId', int)
TicketRow = TypeAliasType('TicketRow', Ticket)


class TicketFields(TypedDict):
    number: int


class OrderId(int):
    def __new__(cls, value: str, /) -> Self:
        return super().__new__(cls, value.removeprefix('ord:'))


@dataclass
class Order:
    id: OrderId


class TicketFactory:
    def __new__(cls, *, number: int) -> Ticket:
        return Ticket(number)


async def row_selectors(db: Connection) -> None:
    def label(*, number: int) -> str:
        return f'#{number}'

    assert_type(await db.fetch_one('SELECT 1 AS number', row=label), str)
    assert_type(
        await db.fetch_one('SELECT 2024 AS year, 1 AS month, 2 AS day', row=date), date
    )
    assert_type(await db.fetch_one('SELECT current_date', row=scalar(date)), date)
    assert_type(await db.fetch_one('SELECT 1 AS x, 2 AS y', row=PgPoint), PgPoint)
    assert_type(await db.fetch_one('SELECT 1', row=scalar(int)), int)
    assert_type(await db.fetch_all('SELECT 1', row=scalar(int)), list[int])
    assert_type(await db.fetch_optional('SELECT 1', row=scalar(int)), int | None)
    assert_type(await db.fetch_one('SELECT 1', row=scalar(TicketId)), TicketId)
    sql = "SELECT 'ord:42' AS id"
    assert_type(await db.fetch_one(sql, row=scalar(OrderId)), OrderId)
    assert_type(await db.fetch_one(sql, row=tuple[OrderId]), tuple[OrderId])
    assert_type((await db.fetch_one(sql, row=Order)).id, OrderId)
    assert_type(await db.fetch_one('SELECT 1', row=scalar(Literal[1])), Literal[1])
    assert_type(await db.fetch_one('SELECT 1', row=scalar(Ticket)), Ticket)
    assert_type(await db.fetch_one('SELECT 1 AS number', row=TicketRow), Ticket)
    assert_type(
        await db.fetch_one('SELECT 1', row=Annotated[tuple[int], 'by position']),
        tuple[int],
    )
    assert_type(await db.fetch_one('SELECT 1 AS number', row=TicketFactory), Ticket)
    assert_type(
        await db.fetch_one('SELECT 1 AS number', row=TicketFields), TicketFields
    )
    assert_type(
        await db.fetch_all('SELECT 1 AS number', row=TicketFields), list[TicketFields]
    )
    assert_type(await db.fetch_one('SELECT ARRAY[1]', row=scalar(list)), list[object])
    assert_type(
        await db.fetch_all('SELECT ARRAY[1]', row=scalar(list[int])), list[list[int]]
    )
    assert_type(
        await db.fetch_one(
            'SELECT ARRAY[1]', row=scalar(Array[int]), decoding=Decoding(arrays='exact')
        ),
        Array[int],
    )
    assert_type(
        await db.fetch_optional("SELECT 'pending'", row=scalar(Phase)), Phase | None
    )
    async with db.stream('SELECT 1', row=scalar(int)) as rows:
        assert_type(await anext(rows), int)
    async with db.prepare('SELECT NULL::int', row=scalar(int | None)) as statement:
        assert_type(await statement.fetch_one(), int | None)
        assert_type(await statement.fetch_all(), list[int | None])


async def forward_query(
    db: Executor,
    sql: SQLSource | Query,
    params: QueryParams | None,
    batches: Iterable[QueryParams],
    filters: list[Predicate],
    sync: SyncExecutor,
) -> None:
    assert_type(await db.execute(sql, params), Command)
    assert_type(await db.fetch_all(sql, params, row=scalar(int)), list[int])
    await db.fetch_arrow(sql, params)
    db.stream_arrow(sql, params)
    db.copy_out(sql, params)
    assert_type(sync.execute(sql, params), Command)
    assert_type(sync.fetch_all(sql, params, row=scalar(int)), list[int])
    sync.fetch_arrow(sql, params)
    sync.stream_arrow(sql, params)
    sync.copy_out(sql, params)
    assert_type(await db.execute_many(sql, batches), BatchResult)
    assert_type(and_(*filters, {'active': True}, None), Query)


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
    adapters: tuple[TypeBinding, ...] = (phase, codec)
    columns: ColumnAdapters = {'n': codec}
    assert_type(
        await db.fetch_one(
            'SELECT $1::app.phase',
            (Phase.QUEUED,),
            row=scalar(Phase),
            adapters=adapters,
        ),
        Phase,
    )
    assert_type(
        await db.fetch_one(
            'SELECT 7::app.quantity AS n', row=scalar(str), column_adapters=columns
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
    n: object


_Item = TypeVar('_Item')
Items = TypeAliasType('Items', list[_Item], type_params=(_Item,))


async def one_column(db: Executor, target: TypeForm[_Item]) -> list[_Item]:
    return assert_type(
        await db.fetch_all('SELECT n FROM readings', row=scalar(target)), list[_Item]
    )


def nested_array_items(array: Array[int]) -> None:
    first = array.to_list()[0]
    if isinstance(first, list):
        second = first[0]
        if not isinstance(second, list):
            assert_type(second, int)
    else:
        assert_type(first, int)


async def collection_results(db: Connection) -> None:
    json_object = await db.fetch_one(
        "SELECT jsonb_build_object('n', 1)", row=scalar(dict)
    )
    reveal_type(json_object)
    assert_type(json_object, dict[object, object])
    assert_type(
        await db.fetch_one(
            "SELECT json_build_object('n', 1)", row=scalar(dict[str, int])
        ),
        dict[str, int],
    )
    array = await db.fetch_optional('SELECT ARRAY[1]', row=scalar(list))
    reveal_type(array)
    assert_type(array, list[object] | None)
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
    assert_type(await db.fetch_one('SELECT 1 AS n', row=NamedResult), NamedResult)
    assert_type(await db.fetch_one('SELECT 1', row=tuple[object]), tuple[object])
    assert_type(await db.fetch_one('SELECT', row=tuple[()]), tuple[()])
    assert_type(await db.fetch_all('SELECT 1', row=tuple[int]), list[tuple[int]])
    assert_type(
        await db.fetch_one("SELECT 1, 'ok'", row=tuple[int, str]), tuple[int, str]
    )
    assert_type(
        await db.fetch_optional('SELECT 1, 2', row=tuple[int, ...]),
        tuple[int, ...] | None,
    )
    assert_type(await db.fetch_one('SELECT 1', row=tuple[float]), tuple[float])
    assert_type(await db.fetch_one("SELECT 'pending'", row=tuple[Phase]), tuple[Phase])

    async with db.stream('SELECT ARRAY[1]', row=scalar(list)) as rows:
        assert_type(await anext(rows), list[object])
    async with db.prepare(
        "SELECT jsonb_build_object('n', 1)", row=scalar(dict)
    ) as prepared:
        assert_type(await prepared.fetch_one(), dict[object, object])
    async with db.prepare('SELECT ARRAY[1]', row=scalar(list[int])) as prepared:
        assert_type(await prepared.fetch_one(), list[int])
        assert_type(await prepared.fetch_optional(), list[int] | None)
        assert_type(await prepared.fetch_all(), list[list[int]])


async def generic_results(db: Connection) -> None:
    assert_type(
        await db.fetch_one('SELECT ARRAY[1]', row=tuple[Items[int]]), tuple[list[int]]
    )
    assert_type(
        await db.fetch_one('SELECT ARRAY[1]', row=scalar(Items[int])), list[int]
    )
    assert_type(
        await db.fetch_one(
            'SELECT ARRAY[1]', row=scalar(Array), decoding=Decoding(arrays='exact')
        ),
        Array[object],
    )
    assert_type(
        await db.fetch_one('SELECT int4range(1,2)', row=scalar(Range)), Range[object]
    )
    assert_type(
        await db.fetch_one('SELECT int4multirange()', row=scalar(MultiRange)),
        MultiRange[object],
    )
    assert_type(
        await db.fetch_one('SELECT int4range(1,2)', row=scalar(Range[int])), Range[int]
    )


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
    db: Connection, values: Sequence[int], wrapped: UserList[int]
) -> None:
    await db.execute('SELECT $1::int', values)
    await db.execute('SELECT $1::int', wrapped)
    await db.execute('SELECT $1::text, $2::text', 'US')
    await db.execute_many('SELECT $1::bool', [BitString('1')])
    async with db.prepare('SELECT $1::int, $2::int', row=tuple[int, int]) as stmt:
        assert_type(await stmt.fetch_one(memoryview(b'AB')), tuple[int, int])
    await db.execute('SELECT $1::int', {1, 2})  # pyright: ignore[reportArgumentType] - unordered sets are not positional rows.


class SubDict(dict[str, int]):
    pass


async def dict_subclass_and_status(
    conn: Connection,
    pool: Pool,
    sconn: SyncConnection,
    spool: SyncPool,
) -> None:
    assert_type(await conn.fetch_one('SELECT 1 AS a', row=SubDict), SubDict)
    assert_type(await conn.fetch_all('SELECT 1 AS a', row=SubDict), list[SubDict])
    assert_type(await conn.fetch_optional('SELECT 1 AS a', row=SubDict), SubDict | None)
    async with conn.stream('SELECT 1 AS a', row=SubDict) as rows:
        assert_type(await anext(rows), SubDict)
    async with conn.prepare('SELECT 1 AS a', row=SubDict) as prepared:
        assert_type(await prepared.fetch_one(), SubDict)

    assert_type(sconn.fetch_one('SELECT 1 AS a', row=SubDict), SubDict)
    assert_type(sconn.fetch_all('SELECT 1 AS a', row=SubDict), list[SubDict])
    assert_type(sconn.fetch_optional('SELECT 1 AS a', row=SubDict), SubDict | None)
    with sconn.stream('SELECT 1 AS a', row=SubDict) as srows:
        assert_type(next(srows), SubDict)
    with sconn.prepare('SELECT 1 AS a', row=SubDict) as sprepared:
        assert_type(sprepared.fetch_one(), SubDict)

    assert_type(conn.is_open, bool)
    assert_type(conn.closed, bool)
    assert_type(conn.in_transaction, bool)
    assert_type(conn.backend_pid, int | None)
    assert_type(conn.server_version, tuple[int, ...] | None)
    assert_type(conn.parameter_status('TimeZone'), str | None)
    assert_type(pool.is_open, bool)
    assert_type(pool.closed, bool)
    assert_type(pool.min_size, int)
    assert_type(pool.max_size, int)

    assert_type(sconn.is_open, bool)
    assert_type(sconn.closed, bool)
    assert_type(sconn.in_transaction, bool)
    assert_type(sconn.backend_pid, int | None)
    assert_type(sconn.server_version, tuple[int, ...] | None)
    assert_type(sconn.parameter_status('TimeZone'), str | None)
    assert_type(spool.is_open, bool)
    assert_type(spool.closed, bool)
    assert_type(spool.min_size, int)
    assert_type(spool.max_size, int)


def config_and_settings(secret: str) -> None:
    settings: ConnectionSettings = {'application_name': 'app', 'auto_prepare': True}
    cfg = ConnectionConfig(dsn='postgresql://localhost/db', password=secret)
    cfg2 = cfg.replace(operation_timeout=None, auto_prepare=False)
    assert_type(cfg2, ConnectionConfig)
    Connection(cfg2, **settings)
    SyncConnection(cfg2, operation_timeout=5.0)
    Pool(cfg2, **settings)
    SyncPool(cfg2, operation_timeout=5.0)
