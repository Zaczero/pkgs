"""Scalar selectors and typed fields share one described column conversion."""

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum, Flag, auto
from typing import TYPE_CHECKING, Literal, LiteralString, NamedTuple, TypedDict

import pytest
from gres import Adapter, Identifier, errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres

    UnavailableAtRuntime = object


class Money:
    def __init__(self, value: Decimal, /) -> None:
        assert type(value) is Decimal
        self.amount = value


class Status(Enum):
    OPEN = 'open'

    @classmethod
    def _missing_(cls, value: object):
        return cls.OPEN if value == 'OPEN' else None


@dataclass
class Sale:
    price: Money
    status: Status
    currency: Literal['EUR']


def test_domain_constructor_and_membership(postgres: 'Postgres') -> None:
    class Permission(Flag):
        READ = auto()
        WRITE = auto()

    async def run() -> None:
        async with postgres.connect() as db:
            price = await db.fetch_one('SELECT 1.25', row=scalar(Money))
            assert price.amount == Decimal('1.25')
            assert (
                await db.fetch_one("SELECT 'OPEN'", row=scalar(Status)) is Status.OPEN
            )
            assert (
                await db.fetch_one('SELECT 3', row=scalar(Permission))
                is Permission.READ | Permission.WRITE
            )
            sql = "SELECT 1.25 AS price, 'OPEN' AS status, 'EUR' AS currency"
            sale = await db.fetch_one(sql, row=Sale)
            assert (
                sale.status is Status.OPEN
                and sale.price.amount == price.amount
                and sale.currency == 'EUR'
            )
            assert await db.fetch_one(
                "SELECT 'OPEN', '1'", row=tuple[Status, Literal[1]]
            ) == (Status.OPEN, 1)
            with pytest.raises(errors.DecodingError, match='Literal') as err:
                await db.fetch_one(
                    "SELECT 1.25 AS price, 'open' AS status, 'USD' AS currency",
                    row=Sale,
                )
            assert (err.value.column_name, err.value.dispatch_state) == (
                'currency',
                'possibly_sent',
            )
            with pytest.raises(errors.DecodingError, match='Literal'):
                await db.fetch_one('SELECT true', row=tuple[Literal[1]])
            reuse = Adapter(
                Identifier('pg_catalog', 'numeric'), Money, decode=lambda _: price
            )
            assert (
                await db.fetch_one('SELECT 1.25', row=scalar(Money), adapters=[reuse])
                is price
            )
            assert (await db.fetch_one(sql, row=Sale, adapters=[reuse])).price is price

    asyncio.run(run())


def test_returning_conversion_boundary(postgres: 'Postgres') -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE written (n int)')
            cases: tuple[tuple[LiteralString, object], ...] = (
                (
                    "INSERT INTO written VALUES (1) RETURNING '{}'::jsonb AS v",
                    tuple[bytes],
                ),
                (
                    "INSERT INTO written VALUES (1) RETURNING '127.0.0.1'::inet AS v",
                    tuple[int],
                ),
                (
                    "INSERT INTO written VALUES (1) RETURNING 'x'::bytea AS v",
                    scalar(int),
                ),
                (
                    'INSERT INTO written VALUES (1) RETURNING NULL::bytea AS v',
                    scalar(int | None),
                ),
            )
            for sql, row in cases:
                for fetch in (db.fetch_one, db.fetch_optional, db.fetch_all):
                    with pytest.raises(
                        errors.DecodingError, match='cast in SQL'
                    ) as err:
                        await fetch(sql, row=row)
                    assert (
                        err.value.phase,
                        err.value.dispatch_state,
                        err.value.column_name,
                    ) == ('describe', 'not_sent', 'v')
                with pytest.raises(errors.DecodingError, match='cast in SQL'):
                    async with db.stream(sql, row=row):
                        pass
                with pytest.raises(errors.DecodingError, match='cast in SQL'):
                    async with db.prepare(sql, row=row):
                        pass
            assert (
                await db.fetch_one('SELECT count(*) FROM written', row=scalar(int)) == 0
            )
            sql = "INSERT INTO written VALUES (1) RETURNING 'not a number' AS v"
            for target in (scalar(int), tuple[int]):
                with pytest.raises(errors.DecodingError) as err:
                    await db.fetch_one(sql, row=target)
                assert (
                    err.value.phase,
                    err.value.dispatch_state,
                    err.value.python_type,
                ) == ('decode', 'possibly_sent', str)
            assert (
                await db.fetch_one('SELECT count(*) FROM written', row=scalar(int)) == 2
            )

    asyncio.run(run())


def test_union_decision_uses_the_actual_json_class(postgres: 'Postgres') -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            selector = scalar(int | float)
            assert type(await db.fetch_one("SELECT '1'::jsonb", row=selector)) is int
            with pytest.raises(errors.DecodingError, match='ambiguous') as failed:
                await db.fetch_one('SELECT \'"1"\'::jsonb', row=selector)
            assert failed.value.dispatch_state == 'possibly_sent'

    asyncio.run(run())


def test_virtual_column_instance_is_not_reconstructed(postgres: 'Postgres') -> None:
    class RecognizesString(type):
        def __instancecheck__(cls, instance: object) -> bool:
            return instance is representative

    class Virtual(metaclass=RecognizesString):
        def __init__(self, value: str, /) -> None:
            raise AssertionError(value)

    representative = 'keep identity'

    async def run() -> None:
        reuse = Adapter(
            Identifier('pg_catalog', 'text'), str, decode=lambda _: representative
        )
        async with postgres.connect(adapters=[reuse]) as db:
            assert (
                await db.fetch_one("SELECT 'read'", row=scalar(Virtual))
                is representative
            )
            assert (await db.fetch_one("SELECT 'read'", row=tuple[Virtual]))[
                0
            ] is representative

    asyncio.run(run())


def test_active_fetch_keeps_the_plan_across_cache_eviction(
    postgres: 'Postgres', monkeypatch: pytest.MonkeyPatch
) -> None:
    from gres._rows import RowCheck

    class EvictOnPublication(dict[int, object]):
        def __setitem__(self, key: int, value: object) -> None:
            super().__setitem__(key, value)
            # Deterministic interleaving: another caller evicts this entry as
            # soon as it is visible, before the compiling caller returns.
            self.clear()

    plans = EvictOnPublication()
    monkeypatch.setattr(RowCheck, 'native', lambda *_: plans)

    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one("SELECT '42'", row=scalar(int)) == 42

    asyncio.run(run())


def test_missing_field_hint_does_not_erase_sibling_conversions(
    postgres: 'Postgres',
) -> None:
    class Named(NamedTuple):
        n: int
        meta: 'UnavailableAtRuntime'

    class MappingRow(TypedDict):
        n: int
        meta: 'UnavailableAtRuntime'

    @dataclass
    class Data:
        n: int
        meta: 'UnavailableAtRuntime'

    async def run() -> None:
        sql = "SELECT '17'::text AS n, 'meta'::text AS meta"
        async with postgres.connect() as db:
            assert await db.fetch_one(sql, row=Named) == Named(17, 'meta')
            assert await db.fetch_one(sql, row=MappingRow) == {'n': 17, 'meta': 'meta'}
            assert await db.fetch_one(sql, row=Data) == Data(17, 'meta')
            await db.execute('CREATE TYPE pg_temp.hinted AS (n text, meta text)')
            assert await db.fetch_one(
                "SELECT ROW('17','meta')::pg_temp.hinted", row=scalar(Data)
            ) == Data(17, 'meta')

    asyncio.run(run())
