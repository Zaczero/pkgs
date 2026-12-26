"""Static consumer checks for SyncExecutor, SyncConnection, SyncPool, SyncTransaction, SyncPreparedStatement, and SyncArrowStream."""

# An expected rejection that stops being reported fails the check.
# pyright: reportUnnecessaryTypeIgnoreComment=true

from dataclasses import dataclass
from enum import Enum
from typing import NamedTuple, TypedDict, assert_type

from gres import (
    BatchResult,
    Codec,
    Command,
    Connection,
    ConnectionConfig,
    EnumBinding,
    Identifier,
    KeyPasswordProvider,
    Notification,
    OAuthProvider,
    PasswordProvider,
    PasswordRequest,
    Pool,
    SyncArrowStream,
    SyncConnection,
    SyncExecutor,
    SyncPool,
    SyncTransaction,
    scalar,
)


@dataclass
class SyncTicket:
    number: int


class SyncNamed(NamedTuple):
    n: int


class SyncFields(TypedDict):
    number: int


class SyncPhase(Enum):
    QUEUED = 'pending'


def read_sync_ticket(db: SyncExecutor) -> SyncTicket:
    assert_type(db.fetch_optional('SELECT $1::int', (1,), row=scalar(int)), int | None)
    assert_type(db.fetch_one('SELECT 1', row=tuple), tuple[object, ...])
    assert_type(db.fetch_one('SELECT 1 AS n', row=dict), dict[str, object])
    assert_type(db.fetch_one('SELECT 1', row=SyncNamed), SyncNamed)
    assert_type(db.fetch_one('SELECT 1', row=tuple[int]), tuple[int])
    assert_type(db.fetch_all('SELECT 1 AS n', row=dict[str, int]), list[dict[str, int]])
    assert_type(db.fetch_one('SELECT 1 AS number', row=SyncFields), SyncFields)
    with db.stream('SELECT 1 AS number', row=SyncTicket) as rows:
        assert_type(next(rows), SyncTicket)
    with db.stream_arrow('SELECT 1 AS n') as stream:
        assert_type(stream, SyncArrowStream)
        stream.__arrow_c_stream__()
    return assert_type(db.fetch_one('SELECT 1 AS number', row=SyncTicket), SyncTicket)


def sync_resource_types(
    pool: SyncPool, conn: SyncConnection, tx: SyncTransaction, sp: SyncTransaction
) -> None:
    assert_type(tx.execute_many('SELECT $1::int', [(1,), (2,)]), BatchResult)
    with pool.listen('jobs') as notifications:
        assert_type(next(notifications), Notification)
    with conn.prepare('SELECT $1::int AS number', row=SyncTicket) as statement:
        assert_type(statement.fetch_one((73,)), SyncTicket)
        assert_type(statement.fetch_optional((73,)), SyncTicket | None)
        assert_type(statement.fetch_all((73,)), list[SyncTicket])
        assert_type(statement.execute((73,)), Command)
    with conn.prepare('SELECT $1::int, $2::int', row=tuple[int, int]) as stmt:
        assert_type(stmt.fetch_one(memoryview(b'AB')), tuple[int, int])
    with conn.prepare('SELECT ARRAY[1]', row=scalar(list[int])) as prepared:
        assert_type(prepared.fetch_one(), list[int])
    read_sync_ticket(pool)
    read_sync_ticket(conn)
    read_sync_ticket(tx)
    read_sync_ticket(sp)


def sync_providers() -> SyncConnection:
    pw: PasswordProvider[str] = lambda _req: 'secret'
    kpw: KeyPasswordProvider[str | bytes] = lambda _req: b'passphrase'
    oauth: OAuthProvider[str | None] = lambda _req: None
    return SyncConnection(password=pw, sslpassword=kpw, oauth_token=oauth)


def blocking_password(_request: PasswordRequest) -> str:
    return 'secret'


async def awaited_password(_request: PasswordRequest) -> str:
    return 'secret'


def provider_colors(config: ConnectionConfig) -> None:
    Connection(password=blocking_password)
    Connection(password=awaited_password)
    Pool(password=blocking_password)
    Pool(password=awaited_password)
    SyncConnection(password=blocking_password)
    SyncPool(password=blocking_password)
    SyncConnection(config, password=blocking_password)
    SyncPool(config, password=blocking_password)
    SyncConnection(password=awaited_password)  # pyright: ignore[reportArgumentType] - synchronous handles cannot await.
    SyncPool(password=awaited_password)  # pyright: ignore[reportArgumentType] - synchronous handles cannot await.
    SyncConnection(config, password=awaited_password)  # pyright: ignore[reportArgumentType] - synchronous handles cannot await.
    SyncPool(config, password=awaited_password)  # pyright: ignore[reportArgumentType] - synchronous handles cannot await.
    blocking: PasswordProvider[str] = blocking_password
    awaited: PasswordProvider[str] = awaited_password  # pyright: ignore[reportAssignmentType] - `str` excludes coroutines.
    either: PasswordProvider = awaited_password
    _ = (blocking, awaited, either)


def sync_bound_values(db: SyncExecutor) -> None:
    phase = EnumBinding(Identifier('app', 'phase'), SyncPhase, labels='value')
    codec = Codec(
        Identifier('app', 'quantity'),
        str,
        format='text',
        decode=lambda raw: raw.tobytes().decode(),
    )
    assert_type(
        db.fetch_one(
            'SELECT $1::app.phase',
            (SyncPhase.QUEUED,),
            row=scalar(SyncPhase),
            adapters=(phase,),
        ),
        SyncPhase,
    )
    assert_type(
        db.fetch_one('SELECT 7 AS n', row=scalar(str), column_adapters={'n': codec}),
        str,
    )
    assert_type(
        db.fetch_one("SELECT jsonb_build_object('n', 1)", row=scalar(dict)),
        dict[object, object],
    )
