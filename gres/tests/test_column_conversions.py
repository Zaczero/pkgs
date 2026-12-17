"""Scalar selectors and typed fields share one described column conversion."""

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum, Flag, auto
from typing import (
    TYPE_CHECKING,
    Literal,
    NamedTuple,
    NewType,
    Self,
    TypedDict,
)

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
            (one,) = await db.fetch_one('SELECT true', row=tuple[Literal[1]])
            assert type(one) is int and one == 1
            assert (
                await db.fetch_one('SELECT true', row=scalar(Literal[1, True])) is True
            )
            reuse = Adapter(
                Identifier('pg_catalog', 'numeric'), Money, decode=lambda _: price
            )
            assert (
                await db.fetch_one('SELECT 1.25', row=scalar(Money), adapters=[reuse])
                is price
            )
            assert (await db.fetch_one(sql, row=Sale, adapters=[reuse])).price is price

    asyncio.run(run())


def test_int_subclass_constructor_receives_original_column(
    postgres: 'Postgres',
) -> None:
    calls: list[object] = []

    class OrderId(int):
        def __new__(cls, value: str, /) -> Self:
            calls.append(value)
            if not value.startswith('ord:'):
                raise ValueError('missing order prefix')
            return super().__new__(cls, value[4:])

    @dataclass
    class Order:
        id: OrderId

    async def run() -> None:
        async with postgres.connect() as db:
            sql = "SELECT 'ord:42'::text AS id"
            first = await db.fetch_one(sql, row=scalar(OrderId))
            (second,) = await db.fetch_one(sql, row=tuple[OrderId])
            order = await db.fetch_one(sql, row=Order)
            for value in (first, second, order.id):
                assert type(value) is OrderId and value == 42
            assert calls == ['ord:42'] * 3

            reuse = Adapter(
                Identifier('pg_catalog', 'text'), int, decode=lambda _: first
            )
            assert (await db.fetch_one(sql, row=Order, adapters=[reuse])).id is first
            assert (
                await db.fetch_one(sql, row=scalar(int | float), adapters=[reuse])
                is first
            )
            with pytest.raises(errors.DecodingError, match='ambiguous'):
                await db.fetch_one(sql, row=scalar(str | float), adapters=[reuse])
            with pytest.raises(errors.DecodingError, match='ambiguous'):
                await db.fetch_one(
                    "SELECT to_jsonb('ord:42'::text)", row=scalar(OrderId | int)
                )
            assert calls == ['ord:42'] * 3

            with pytest.raises(errors.DecodingError) as invalid:
                await db.fetch_one("SELECT '42' AS id", row=Order)
            assert isinstance(invalid.value.__cause__, ValueError)
            with pytest.raises(AttributeError, match='startswith'):
                await db.fetch_one('SELECT 42', row=scalar(OrderId))
            assert calls == ['ord:42'] * 3 + ['42', 42]

    asyncio.run(run())


def test_eager_constructors_across_pages(postgres: 'Postgres') -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            rows = await db.fetch_all(
                "SELECT n % 2 = 1, CASE WHEN n = 257 THEN 'off' ELSE '' END "
                'FROM generate_series(1,257) AS n ORDER BY n',
                row=tuple[int, bool],
            )
            assert len(rows) == 257
            assert rows[:2] == [(1, False), (0, False)]
            assert rows[-1] == (1, True)
            assert all(type(n) is int and type(flag) is bool for n, flag in rows)

            # Repeat ties on both sides of zero in ordinary and compact rows.
            samples = [0, 2**53 + 1, 2**53 + 3, -(2**53 + 1), -(2**53 + 3)] * 54
            rounded = await db.fetch_all(
                'SELECT n, n, CASE WHEN n > 0 THEN n END, n::float8 '
                'FROM unnest($1::bigint[]) WITH ORDINALITY AS ids(n, i) ORDER BY i',
                (samples,),
                row=tuple[float, str, str | float | None, bool],
            )
            for value, (number, label, positive, flag) in zip(
                samples, rounded, strict=True
            ):
                assert type(number) is float and number == float(value)
                assert label == str(value)
                assert positive == (float(value) if value > 0 else None)
                assert positive is None or type(positive) is float
                assert flag is bool(value)

    asyncio.run(run())


def test_returning_conversion_boundary(postgres: 'Postgres') -> None:
    UserId = NewType('UserId', int)

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE written (n int)')
            sql = 'INSERT INTO written VALUES (1) RETURNING n::float8 AS v'
            for row in (scalar(int | str), tuple[int | str]):
                for fetch in (db.fetch_one, db.fetch_optional, db.fetch_all):
                    with pytest.raises(errors.DecodingError, match='ambiguous') as err:
                        await fetch(sql, row=row)
                    assert (
                        err.value.phase,
                        err.value.dispatch_state,
                        err.value.column_name,
                    ) == ('describe', 'not_sent', 'v')
                with pytest.raises(errors.DecodingError, match='ambiguous'):
                    async with db.stream(sql, row=row):
                        pytest.fail('opened an ambiguous stream')
                with pytest.raises(errors.DecodingError, match='ambiguous'):
                    async with db.prepare(sql, row=row):
                        pytest.fail('prepared an ambiguous projection')
            assert await db.fetch_all('SELECT n FROM written') == []

            invalid = "INSERT INTO written VALUES ($1) RETURNING 'x'::bytea AS v"
            async with db.prepare(invalid, row=scalar(int)) as stmt:
                with pytest.raises(errors.DecodingError) as failed:
                    await stmt.fetch_one((2,))
            assert (
                failed.value.phase,
                failed.value.dispatch_state,
                failed.value.column_name,
                failed.value.python_type,
            ) == ('decode', 'possibly_sent', 'v', bytes)
            assert isinstance(failed.value.__cause__, ValueError)
            with pytest.raises(errors.DecodingError) as rolled_back:
                async with db.transaction() as tx:
                    await tx.fetch_one(invalid, (3,), row=tuple[UserId])
            assert isinstance(rolled_back.value.__cause__, ValueError)
            assert await db.fetch_all('SELECT n FROM written') == [{'n': 2}]

            assert await db.fetch_one("SELECT '42'::bytea", row=tuple[UserId]) == (42,)
            assert (
                await db.fetch_one('SELECT NULL::bytea', row=scalar(int | None)) is None
            )

    asyncio.run(run())


def test_union_keeps_matches_then_widens_numbers(postgres: 'Postgres') -> None:
    class Measurement(float):
        pass

    @dataclass
    class Reading:
        value: str | float

    async def run() -> None:
        async with postgres.connect() as db:
            sql = 'SELECT 4 AS value'
            for row in (scalar(float | complex), scalar(complex | float)):
                async with db.prepare(sql, row=row) as stmt:
                    result = await stmt.fetch_one()
                    assert type(result) is float and result == 4.0
            reading = await db.fetch_one(sql, row=Reading)
            assert type(reading.value) is float and reading.value == 4.0
            await db.execute('CREATE TEMP TABLE readings (value int)')
            record = await db.fetch_one(
                'INSERT INTO readings VALUES (4) RETURNING readings',
                row=scalar(Reading),
            )
            assert type(record.value) is float and record == reading
            pair = await db.fetch_one(
                'SELECT 4, 4.5::float8', row=tuple[complex | str, str | complex]
            )
            assert tuple(map(type, pair)) == (complex, complex)
            assert pair == (4 + 0j, 4.5 + 0j)
            for query in ('SELECT true', 'SELECT 4.5::numeric'):
                with pytest.raises(errors.DecodingError, match='ambiguous') as failed:
                    await db.fetch_one(query, row=scalar(float | str))
                assert failed.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.DecodingError, match='ambiguous') as failed:
                await db.fetch_one(sql, row=scalar(Measurement | str))
            assert failed.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.DecodingError, match='Literal'):
                await db.fetch_one(sql, row=scalar(Literal[1] | float))

    asyncio.run(run())


def test_union_decision_uses_the_actual_json_class(postgres: 'Postgres') -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            sql = """SELECT v FROM jsonb_array_elements('[4, 4.5, "004"]'::jsonb)
                     WITH ORDINALITY AS t(v, i) ORDER BY i"""
            for row in (scalar(float | str), scalar(str | float)):
                values = await db.fetch_all(sql, row=row)
                assert values == [4.0, 4.5, '004']
                assert list(map(type, values)) == [float, float, str]
            # Neither type is a JSON carrier, but both JSON number types can widen.
            value = await db.fetch_one("SELECT '4'::jsonb", row=scalar(complex | bytes))
            assert type(value) is complex and value == 4 + 0j
            selector = scalar(int | float)
            assert type(await db.fetch_one("SELECT '1'::jsonb", row=selector)) is int
            with pytest.raises(errors.DecodingError, match='Literal'):
                await db.fetch_one("SELECT '4'::jsonb", row=scalar(Literal[1] | float))
            with pytest.raises(errors.DecodingError, match='ambiguous') as failed:
                await db.fetch_one('SELECT \'"1"\'::jsonb', row=selector)
            assert failed.value.dispatch_state == 'possibly_sent'

    asyncio.run(run())


def test_bytea_constructor_preserves_python_bytes(postgres: 'Postgres') -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            data = [b' -007 ', b'4_2', b'9223372036854775808', b'0'] * 66
            sql = 'SELECT n, n FROM unnest($1::bytea[]) WITH ORDINALITY AS t(n, i) ORDER BY i'
            rows = await db.fetch_all(sql, (data,), row=tuple[int, bool])
            assert rows == [(int(n), bool(n)) for n in data]
            assert all(type(n) is int and flag is True for n, flag in rows)
            assert await db.fetch_one(
                'SELECT $1::bytea, $2::bytea, $2::bytea',
                (b'', b'\xff'),
                row=tuple[bool, bool, str],
            ) == (False, True, str(b'\xff'))
            # Unicode digits work as text, but int(bytes) does not decode UTF-8.
            assert await db.fetch_one('SELECT $1::text', ('٤',), row=scalar(int)) == 4
            for value in ('٤'.encode(), b'4\x00'):
                with pytest.raises(errors.DecodingError) as failed:
                    await db.fetch_all(sql, ([*data, value],), row=tuple[int, bool])
                assert failed.value.python_type is bytes
                assert isinstance(failed.value.__cause__, ValueError)

    asyncio.run(run())


def test_text_conversion_preserves_python_spellings_and_overrides(
    postgres: 'Postgres',
) -> None:
    class Count(str):
        __slots__ = ()

        def __int__(self) -> int:
            return 42

    async def run() -> None:
        async with postgres.connect() as db:
            sql = 'SELECT $1::text'
            # Python's int() rejects these separators even though strip() removes them.
            with pytest.raises(errors.DecodingError) as invalid:
                await db.fetch_one(sql, ('\x1c1_2\x1f',), row=scalar(int))
            assert isinstance(invalid.value.__cause__, ValueError)
            assert await db.fetch_one(sql, ('5e-324',), row=scalar(float)) == float(
                '5e-324'
            )
            # The exponent can't be truncated before adjusting for the leading zeros.
            huge = '0.' + '0' * 65535 + '1e655360'
            assert await db.fetch_one(sql, (huge,), row=scalar(float)) == float(huge)
            with pytest.raises(errors.DecodingError, match='float range'):
                await db.fetch_one('SELECT $1::json', (huge,), row=scalar(float))
            with pytest.raises(errors.DecodingError, match='Literal'):
                await db.fetch_one(sql, ('2',), row=scalar(Literal[1]))
            original = Count('0')
            adapter = Adapter(
                Identifier('pg_catalog', 'text'), str, decode=lambda _: original
            )
            assert (
                await db.fetch_one(sql, ('0',), row=scalar(str), adapters=[adapter])
                is original
            )
            assert (
                await db.fetch_one(sql, ('0',), row=scalar(int), adapters=[adapter])
                == 42
            )
            assert (
                await db.fetch_one(
                    sql, ('0',), row=scalar(Literal[42]), adapters=[adapter]
                )
                == 42
            )
            with pytest.raises(errors.DecodingError, match='not a member'):
                await db.fetch_one(
                    sql, ('0',), row=scalar(Literal[0]), adapters=[adapter]
                )
            with pytest.raises(errors.DecodingError, match='not a member'):
                await db.fetch_one(
                    sql, ('0',), row=scalar(Literal['0']), adapters=[adapter]
                )

    asyncio.run(run())


def test_decimal_uses_float_value_not_display_text(postgres: 'Postgres') -> None:
    class Score(float):
        def __repr__(self) -> str:
            return f'{self:.1f}'

    @dataclass
    class Result:
        score: Decimal

    async def run() -> None:
        value = Score(1.49)
        binding = Adapter(
            Identifier('pg_catalog', 'float8'), float, decode=lambda _: value
        )
        async with postgres.connect(adapters=[binding]) as db:
            sql = 'SELECT 1.49::float8 AS score'
            expected = Decimal(value)
            assert await db.fetch_one(sql, row=scalar(Decimal)) == expected
            assert await db.fetch_one(sql, row=Result) == Result(expected)
            assert await db.fetch_one(
                'SELECT $1::numeric', (value,), row=scalar()
            ) == Decimal('1.49')

    asyncio.run(run())


def test_per_call_adapters_follow_the_current_selection(postgres: 'Postgres') -> None:
    name = Identifier('pg_catalog', 'int4')
    first: Adapter[int, int] = Adapter(name, int, decode=lambda n: n + 1)
    second: Adapter[int, int] = Adapter(name, int, decode=lambda n: n + 2)

    class Dynamic(Adapter[int, int]):
        def __getattribute__(self, attr: str) -> object:
            if attr == 'decode':
                return selected.decode
            return super().__getattribute__(attr)

    async def run() -> None:
        nonlocal selected
        async with postgres.connect(adapters=[first]) as db:
            bindings = [first]

            async def read() -> int:
                return await db.fetch_one(
                    'SELECT 7', adapters=bindings, row=scalar(int)
                )

            for _ in range(10):
                assert await read() == 8
            bindings[0] = second
            assert await read() == 9
            bindings.clear()
            assert await read() == 7
            assert await db.fetch_one('SELECT 7', row=scalar(int)) == 8
            bindings.append(Dynamic(name, int, decode=int))
            assert await read() == 8
            selected = second
            assert await read() == 9

    selected = first
    asyncio.run(run())


def test_column_adapters_do_not_require_truthiness(postgres: 'Postgres') -> None:
    class Override(Adapter[int, int]):
        def __bool__(self) -> bool:
            return False

    class Columns(dict[int | str, Override]):
        def __bool__(self) -> bool:
            return False

    async def run() -> None:
        name = Identifier('pg_catalog', 'int4')
        default = Adapter(name, int, decode=int)
        columns = Columns({0: Override(name, int, decode=lambda n: n + 1)})
        async with postgres.connect(adapters=[default]) as db:
            assert await db.fetch_one(
                'SELECT 7, 7', row=tuple, column_adapters=columns
            ) == (8, 7)
        async with (
            postgres.connect() as db,
            db.prepare('SELECT 7', row=scalar(int), column_adapters=columns) as stmt,
        ):
            assert await stmt.fetch_one() == 8

    asyncio.run(run())


def test_virtual_column_instance_is_not_reconstructed(postgres: 'Postgres') -> None:
    class RecognizesString(type):
        def __instancecheck__(cls, instance: object) -> bool:
            if type(instance) is int:
                raise AssertionError('exact match must precede virtual checks')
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
            assert (
                await db.fetch_one(
                    "SELECT '1'::jsonb", row=scalar(Virtual | Literal[1])
                )
                == 1
            )

    asyncio.run(run())


def test_virtual_match_precedes_numeric_widening(postgres: 'Postgres') -> None:
    class RecognizesZero(type):
        def __instancecheck__(cls, instance: object) -> bool:
            return instance == 0

    class Zero(metaclass=RecognizesZero):
        def __init__(self, value: object, /) -> None:
            raise AssertionError(value)

    async def run() -> None:
        async with postgres.connect() as db:
            row = await db.fetch_one(
                'SELECT 0 AS a, 1 AS b', row=dict[str, Zero | float]
            )
            assert list(map(type, row.values())) == [int, float]
            async with db.prepare(
                "SELECT '0'::jsonb", row=scalar(Zero | float)
            ) as stmt:
                assert type(await stmt.fetch_one()) is int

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
    monkeypatch.setattr(RowCheck, 'native', lambda *_: (plans, ()))

    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one("SELECT '42'", row=scalar(int)) == 42

    asyncio.run(run())


def test_fresh_results_recheck_column_names_and_conversions(
    postgres: 'Postgres',
) -> None:
    class Count(TypedDict):
        n: int

    async def run() -> None:
        async with postgres.connect(auto_prepare=False) as db:
            await db.execute('CREATE TEMP TABLE counts(n integer)')
            # The same row declaration needs different conversions for each OID.
            for n in (1, 2):
                assert await db.fetch_one('SELECT $1::int AS n', (n,), row=Count) == {
                    'n': n
                }
                assert await db.fetch_one(
                    'SELECT $1::text AS n', (str(n),), row=Count
                ) == {'n': n}

            assert await db.fetch_one("SELECT '42'::bytea AS n", row=Count) == {'n': 42}
            with pytest.raises(errors.QueryShapeError) as renamed:
                await db.fetch_one(
                    'INSERT INTO counts VALUES ($1) RETURNING n AS m', (4,), row=Count
                )
            assert renamed.value.dispatch_state == 'not_sent'
            assert await db.fetch_all('SELECT n FROM counts', row=scalar(int)) == []

            with pytest.raises(errors.DecodingError) as null:
                await db.fetch_one('SELECT NULL::int AS n', row=Count)
            assert null.value.column_name == 'n'
            assert null.value.phase == 'decode'

    asyncio.run(run())


def test_in_flight_fetch_keeps_its_conversion_after_eviction(
    postgres: 'Postgres',
) -> None:
    from gres import Decoding, raw_sql
    from gres._rows import row_target

    async def run() -> None:
        class Count(NamedTuple):
            n: int

        check = row_target(Count).check
        assert check is not None
        policy = Decoding()
        sql = "SELECT '17' AS n"
        evicted = False
        async with postgres.connect(auto_prepare=False) as other:
            assert await other.fetch_one(sql, row=Count) == Count(17)
            entries, earlier = check.native(policy)
            assert earlier

            async def evict(tag: bytes, _body: bytes) -> tuple[bool, bool]:
                nonlocal evicted
                if tag == b'T' and not evicted:
                    # The first fetch is waiting for its result description.
                    # Rotate through different type modifiers on another session.
                    for width in range(2, 8):
                        query = raw_sql(f"SELECT '18'::varchar({width}) AS n")
                        assert await other.fetch_one(query, row=Count) == Count(18)
                    entries.clear()
                    evicted = True
                return True, True

            async with postgres.intercept(evict, auto_prepare=False) as db:
                assert await db.fetch_one(sql, row=Count) == Count(17)
                assert evicted and not entries
                assert earlier[0] not in check.native(policy)[1]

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
