"""PostgreSQL value types through parameters and rows: arrays, records, adapters, ranges and temporal domains."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest
from gres import Decoding, errors, scalar

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from conftest import Postgres


def test_array_shape_and_lower_bounds(postgres: Postgres) -> None:
    from gres import Array, Json, JsonDocument

    async def run() -> None:
        async with postgres.connect() as db, db.transaction() as tx:
            exact = Decoding(arrays='exact')
            source = Array([11, None, 37, 42], dimensions=(2, 2), lower_bounds=(0, -3))
            assert source.to_list() == [[11, None], [37, 42]]
            await tx.execute('CREATE TEMP TABLE grids(a integer[])')
            await tx.execute('INSERT INTO grids VALUES ($1)', (source,))
            assert await tx.fetch_one(
                'SELECT array_dims(a),a[0][-3],a[1][-2] FROM grids', row=tuple
            ) == ('[0:1][-3:-2]', 11, 42)
            with pytest.raises(errors.DecodingError, match='lower bounds'):
                await tx.fetch_one('SELECT a FROM grids', row=tuple)
            assert await tx.fetch_one(
                'SELECT a FROM grids', row=tuple, decoding=exact
            ) == (source,)
            await tx.copy_from_rows(
                'grids', [(None,), ([],), ([None],), ([[1, 2], [3, 4]],)], columns=['a']
            )
            assert await tx.fetch_all(
                'SELECT a FROM grids WHERE a IS NULL OR array_lower(a,1) IS DISTINCT FROM 0 ORDER BY cardinality(a) NULLS FIRST',
                row=tuple,
            ) == [(None,), ([],), ([None],), ([[1, 2], [3, 4]],)]
            assert await tx.fetch_one(
                'SELECT $1::integer[]', ([],), row=tuple, decoding=exact
            ) == (Array([]),)
            empty = Array[int]([], dimensions=(2, 0), lower_bounds=(-5, 8))
            assert (
                empty == Array[int]([]) and empty.dimensions == empty.lower_bounds == ()
            )
            assert empty.to_list() == []
            with pytest.raises(errors.EncodingError, match='rectangular'):
                await tx.execute('INSERT INTO grids VALUES ($1)', ([[1], [2, 3]],))
            docs = Array([Json([1, 2]), None, Json(None)])
            assert await tx.fetch_one(
                'SELECT $1::jsonb[]',
                (docs,),
                row=tuple,
                decoding=Decoding(arrays='exact', json='document'),
            ) == (Array([JsonDocument('[1, 2]'), None, JsonDocument('null')]),)

    asyncio.run(run())


def test_named_record_round_trip(postgres: Postgres) -> None:
    from dataclasses import dataclass
    from decimal import Decimal

    from gres import CompositeBinding, Identifier

    @dataclass(frozen=True, kw_only=True)
    class Item:
        price: Decimal | None
        title: str | None

    aliases = {'label': 'title'}
    binding = CompositeBinding(Identifier('public', 'line_item'), Item, fields=aliases)
    aliases.clear()

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TYPE line_item AS (label text,unused date,price numeric); ALTER TYPE line_item DROP ATTRIBUTE unused; CREATE TYPE item_pair AS (first line_item,second line_item)'
            )
            item = {'price': Decimal('12.3500'), 'label': ''}
            empty = {'label': None, 'price': None}
            assert await db.fetch_one(
                "SELECT record_send($1::line_item)=record_send(ROW('',12.3500)::line_item)",
                (item,),
                row=tuple,
            ) == (True,)
            assert await db.fetch_one(
                "SELECT ROW(ROW('',12.3500)::line_item,ROW(NULL,NULL)::line_item)::item_pair,NULL::line_item",
                row=tuple,
            ) == ({'first': item, 'second': empty}, None)
            (pair,) = await db.fetch_one(
                'SELECT $1::item_pair',
                ({'second': None, 'first': item},),
                row=tuple[dict[str, Any]],
            )
            assert (
                pair == {'first': item, 'second': None}
                and pair['first']['price'].as_tuple().exponent == -4
            )

            expected = Item(price=Decimal('12.3500'), title='')
            await db.execute('CREATE TEMP TABLE inventory(v item_pair)')
            await db.copy_from_rows(
                'inventory',
                [({'first': expected, 'second': None},)],
                columns=['v'],
                adapters=(binding,),
            )
            assert await db.fetch_one(
                'SELECT (v).first,(v).second FROM inventory', row=tuple
            ) == (item, None)
            assert await db.fetch_one(
                'SELECT v FROM inventory', row=tuple, adapters=(binding,)
            ) == ({'first': expected, 'second': None},)
            assert await db.fetch_one(
                'SELECT $1::line_item', (expected,), row=tuple, adapters=(binding,)
            ) == (expected,)

            from gres import Array

            await db.execute('CREATE TEMP TABLE bins(contents line_item[])')
            contents = Array(
                [expected, None, Item(price=None, title=None)], lower_bounds=(-1,)
            )
            await db.copy_from_rows(
                'bins', [(contents,)], columns=['contents'], adapters=(binding,)
            )
            assert await db.fetch_one(
                'SELECT array_lower(contents,1), (contents[-1]).price,record_send(contents[0]),record_send(contents[1]) IS NOT NULL FROM bins',
                row=tuple,
            ) == (-1, Decimal('12.3500'), None, True)
            (returned,) = await db.fetch_one(
                'SELECT $1::line_item[]',
                (contents,),
                row=tuple,
                adapters=(binding,),
                decoding=Decoding(arrays='exact'),
            )
            assert returned == contents
            await db.execute(
                'ALTER TYPE line_item RENAME ATTRIBUTE label TO description'
            )
            db.invalidate_types()
            with pytest.raises(errors.QueryShapeError, match='field mapping'):
                await db.fetch_one(
                    'INSERT INTO bins VALUES (NULL) RETURNING NULL::line_item',
                    row=tuple,
                    adapters=(binding,),
                )
            assert await db.fetch_one('SELECT count(*) FROM bins', row=tuple) == (1,)
            assert await db.fetch_one('SELECT (v).first FROM inventory', row=tuple) == (
                {'description': '', 'price': Decimal('12.3500')},
            )
            assert pair['first'] == item and returned == contents

            from gres import PgValue

            await db.execute('CREATE TYPE schedule_slot AS (starts date)')
            slot = Identifier('public', 'schedule_slot')
            binary = await db.fetch_one(
                "SELECT record_send(ROW(DATE '2030-01-01')::schedule_slot)",
                row=scalar(bytes),
            )
            assert await db.fetch_one(
                'SELECT ($1::schedule_slot).starts::text,($2::schedule_slot).starts::text',
                (PgValue('(2029-12-31)', type=slot), PgValue(binary, type=slot)),
                row=tuple,
            ) == ('2029-12-31', '2030-01-01')

    asyncio.run(run())


def test_composite_domain_layout_and_invalidation(postgres: Postgres) -> None:
    from gres import Array

    async def run() -> None:
        reads = 0

        async def observe(tag: bytes, body: bytes) -> tuple[bool, bool]:
            nonlocal reads
            if tag == b'D' and (
                b'quantity_before_change' in body or b'quantity_after_change' in body
            ):
                reads += 1
            return True, True

        async with postgres.connect() as admin, postgres.intercept(observe) as db:
            await admin.execute(
                'CREATE TYPE counted_unit AS (quantity_before_change int); CREATE DOMAIN valid_unit AS counted_unit CHECK ((VALUE).quantity_before_change>0); CREATE TYPE counted_box AS (unit valid_unit, units valid_unit[]); CREATE TABLE counted_boxes(v counted_box)'
            )
            from gres import Codec, Identifier

            await admin.execute('CREATE TYPE wire_box AS (unit counted_unit)')
            wire = Codec(
                Identifier('public', 'counted_unit'),
                bytes,
                format='binary',
                decode=bytes,
            )
            (wire_box,) = await db.fetch_one(
                'SELECT ROW(ROW(7)::counted_unit)::wire_box',
                row=tuple[dict[str, bytes]],
                adapters=(wire,),
            )
            assert wire_box['unit'] == await admin.fetch_one(
                'SELECT record_send(ROW(7)::counted_unit)', row=scalar(bytes)
            )
            assert reads == 0
            unit = {'quantity_before_change': 7}
            box = {'unit': unit, 'units': Array([unit, None], lower_bounds=(0,))}
            await db.execute('INSERT INTO counted_boxes VALUES ($1)', (box,))
            policy = Decoding(arrays='exact')
            for _ in range(2):
                assert await db.fetch_one(
                    'SELECT v FROM counted_boxes', row=tuple, decoding=policy
                ) == (box,)
            assert reads == 1
            with pytest.raises(errors.ServerError) as invalid:
                await db.execute(
                    'INSERT INTO counted_boxes VALUES ($1)',
                    ({'unit': None, 'units': [{'quantity_before_change': -1}]},),
                )
            assert invalid.value.sqlstate == '23514'
            await admin.execute(
                'ALTER TYPE counted_unit RENAME ATTRIBUTE quantity_before_change TO quantity_after_change'
            )
            db.invalidate_types()
            (updated,) = await db.fetch_one(
                'SELECT v FROM counted_boxes',
                row=tuple[dict[str, Any]],
                decoding=policy,
            )
            assert updated['unit'] == {'quantity_after_change': 7} and reads == 2
            assert updated['units'].values[0] == updated['unit'] and updated[
                'units'
            ].lower_bounds == (0,)

    asyncio.run(run())


def test_native_scalars_in_text_record(postgres: Postgres) -> None:
    from decimal import Decimal

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TYPE pg_temp.checkpoint AS ('
                'doc tsvector, pos pg_lsn, tx xid8, hardware macaddr8, amount numeric)'
            )
            # tsvector forces the record to travel as text, even though its siblings
            # normally use binary output. pg_lsn and xid8 share unsigned-64 storage.
            (record,) = await db.fetch_one(
                "SELECT ROW('resume'::tsvector, '80000000/1'::pg_lsn, "
                "'18446744073709551615'::xid8, '08:00:2b:01:02:03'::macaddr8, "
                '12.3400::numeric)::pg_temp.checkpoint',
                row=tuple,
            )
            assert isinstance(record, dict)
            assert record == {
                'doc': "'resume'",
                'pos': (1 << 63) + 1,
                'tx': (1 << 64) - 1,
                'hardware': bytes.fromhex('08002bfffe010203'),
                'amount': Decimal('12.3400'),
            }
            assert str(record['amount']) == '12.3400'

    asyncio.run(run())


def test_text_record_with_opaque_attribute(postgres: Postgres) -> None:
    from gres import Identifier, PgValue

    async def run() -> None:
        name = Identifier('public', 'record_text_cell')
        await postgres.create_opaque_text_type(name, binary_input=False)
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TYPE text_item AS (tag record_text_cell, n int4, label text); CREATE TEMP TABLE txt_items(v text_item)'
            )
            from datetime import timedelta

            from gres import PgDate, PgTime, PgTimestamp

            await db.execute(
                "SET TIME ZONE 'America/New_York'; CREATE TYPE historical_event AS (tag record_text_cell, occurred timestamptz)"
            )
            first = PgTimestamp(PgDate(-4713, 11, 24), PgTime(utc_offset=timedelta()))
            # The text-only sibling forces PostgreSQL to render the timestamp in the session zone.
            # Verify the local day actually crossed the finite UTC boundary in this fixture.
            assert (
                await db.fetch_one(
                    "SELECT (timestamptz '4714-11-24 00:00+00 BC')::text",
                    row=tuple[str],
                )
            )[0].startswith('4714-11-23 ')
            assert await db.fetch_one(
                "SELECT ROW(NULL,timestamptz '4714-11-24 00:00+00 BC')::historical_event",
                row=tuple,
                decoding=Decoding(temporal='exact'),
            ) == ({'tag': None, 'occurred': first},)
            tag = PgValue('a,"b\\c()', type=name)
            value = {'tag': tag, 'n': -31, 'label': ''}
            await db.execute('INSERT INTO txt_items VALUES ($1)', (value,))
            assert await db.fetch_one(
                'SELECT (v).tag::text,(v).n,(v).label FROM txt_items', row=tuple
            ) == (tag.data, -31, '')
            assert await db.fetch_one(
                'SELECT v,ROW(NULL,0,NULL)::text_item FROM txt_items', row=tuple
            ) == (value, {'tag': None, 'n': 0, 'label': None})

            from gres import Array

            items = Array(
                [value, None, {'tag': None, 'n': None, 'label': None}],
                lower_bounds=(-1,),
            )
            (decoded,) = await db.fetch_one(
                'SELECT $1::text_item[]',
                (items,),
                row=tuple,
                decoding=Decoding(arrays='exact'),
            )
            assert decoded == items
            await db.execute(
                'CREATE TYPE packed_items AS (items text_item[], tags record_text_cell[], counts int4[]); CREATE TEMP TABLE packed_receipts(v packed_items)'
            )
            packed = {
                'items': items,
                'tags': Array([tag, None]),
                'counts': Array([31, None], lower_bounds=(-2,)),
            }
            await db.execute('INSERT INTO packed_receipts VALUES ($1)', (packed,))
            assert await db.fetch_one(
                'SELECT (v).counts[-2], (v).counts[-1] IS NULL, ((v).items[-1]).tag::text FROM packed_receipts',
                row=tuple,
            ) == (31, True, tag.data)
            assert await db.fetch_one(
                'SELECT v FROM packed_receipts',
                row=tuple,
                decoding=Decoding(arrays='exact'),
            ) == (packed,)
            async with db.stream_arrow('SELECT v FROM packed_receipts') as stream:
                packed_batch = await anext(stream)
            (cell,) = packed_batch.column(0).to_pylist()
            assert cell['counts'] == {
                'values': [31, None],
                'dimensions': [2],
                'lower_bounds': [-2],
            }
            assert cell['items']['values'][0] == {
                'tag': tag.data,
                'n': -31,
                'label': '',
            }
            assert cell['tags']['values'] == [tag.data, None]
            with pytest.raises(errors.EncodingError, match='binary'):
                await db.copy_from_arrow('packed_receipts', packed_batch, columns=['v'])

            from gres import Literal

            literal = Literal(packed, type=Identifier('public', 'packed_items'))
            await db.execute(
                'CREATE TEMP TABLE saved_receipt(v packed_items DEFAULT $literal)',
                {'literal': literal},
            )
            await db.execute('INSERT INTO saved_receipt DEFAULT VALUES')
            assert await db.fetch_one(
                'SELECT v FROM saved_receipt',
                row=tuple,
                decoding=Decoding(arrays='exact'),
            ) == (packed,)
            if await db.fetch_one(
                "SELECT current_setting('array_nulls',true) IS NOT NULL",
                row=scalar(bool),
            ):
                async with db.transaction() as tx:
                    await tx.execute('SET LOCAL array_nulls=off')
                    with pytest.raises(errors.EncodingError, match='array_nulls'):
                        await tx.fetch_one(
                            'SELECT $1::text_item[]', (items,), row=tuple
                        )
                    with pytest.raises(errors.EncodingError, match='array_nulls'):
                        await tx.execute(
                            'INSERT INTO packed_receipts VALUES ($1)', (packed,)
                        )
                    with pytest.raises(errors.EncodingError, match='array_nulls'):
                        await tx.execute(
                            'INSERT INTO packed_receipts VALUES ($1)', (literal,)
                        )
                    assert (
                        await tx.fetch_one(
                            'SELECT count(*) FROM packed_receipts', row=scalar(int)
                        )
                        == 1
                    )
                    assert await tx.fetch_one('SELECT 42', row=tuple) == (42,)

            def rows():
                pytest.fail('pulled before checking binary record capability')
                yield (value,)

            with pytest.raises(errors.EncodingError, match='binary'):
                await db.copy_from_rows('txt_items', rows(), columns=['v'])

    asyncio.run(run())


def test_native_adapter_delegates_to_json_and_row_copy(postgres: Postgres) -> None:
    from dataclasses import dataclass

    from gres import Adapter, Identifier, Literal

    @dataclass(frozen=True)
    class Ticket:
        id: int

    def encode(t: Ticket) -> dict[str, int]:
        return {'id': t.id}

    def decode(obj: dict[str, int]) -> Ticket:
        return Ticket(obj['id'])

    binding = Adapter(
        Identifier('pg_catalog', 'jsonb'), Ticket, encode=encode, decode=decode
    )

    async def run() -> None:
        async with postgres.connect(adapters=(binding,)) as db:
            await db.execute(
                'CREATE TEMP TABLE native_tickets(ticket jsonb, history jsonb[])'
            )
            t = Ticket(17)
            await db.copy_from_rows(
                'native_tickets', [(t, [None, t])], columns=['ticket', 'history']
            )
            assert await db.fetch_one(
                'SELECT ticket,history FROM native_tickets', row=tuple
            ) == (t, [None, t])
            assert await db.fetch_one(
                'SELECT $1::jsonb,$2::jsonb[]', (t, [t, None]), row=tuple
            ) == (t, [t, None])
            assert await db.fetch_one(
                'SELECT $1,$2',
                (Literal(t, type='jsonb'), Literal([None, t], type='jsonb[]')),
                row=tuple,
            ) == (t, [None, t])
            assert await db.fetch_one(
                'SELECT ticket,history FROM native_tickets', row=tuple, adapters=()
            ) == ({'id': 17}, [None, {'id': 17}])

    asyncio.run(run())


@pytest.mark.parametrize('operation', ['execute', 'prepared', 'copy'])
def test_false_valued_adapter_callbacks(postgres: Postgres, operation: str) -> None:
    from gres import Adapter, Identifier

    class Offset:
        def __init__(self) -> None:
            self.values: list[int] = []
            self.truth_tests = 0

        def __bool__(self) -> bool:
            self.truth_tests += 1
            return False

        def __call__(self, value: int) -> int:
            self.values.append(value)
            return value + 100

    encode, decode = Offset(), Offset()
    binding = Adapter(
        Identifier('pg_catalog', 'int4'), int, encode=encode, decode=decode
    )

    async def run() -> None:
        async with postgres.connect(adapters=(binding,)) as db:
            await db.execute('CREATE TEMP TABLE adapter_offsets (n int4, ns int4[])')
            sql = 'INSERT INTO adapter_offsets VALUES ($1, $2)'
            rows = [(1, [2, None]), (None, None)]
            if operation == 'prepared':
                async with db.prepare(sql) as stmt:
                    for row in rows:
                        await stmt.execute(row)
            elif operation == 'copy':
                await db.copy_from_rows('adapter_offsets', rows, columns=['n', 'ns'])
            else:
                for row in rows:
                    await db.execute(sql, row)

            select = 'SELECT n, ns FROM adapter_offsets ORDER BY n NULLS LAST'
            assert await db.fetch_all(select, row=tuple, adapters=()) == [
                (101, [102, None]),
                (None, None),
            ]
            assert await db.fetch_all(select, row=tuple) == [
                (201, [202, None]),
                (None, None),
            ]
            assert encode.values == [1, 2]
            assert decode.values == [101, 102]
            assert (encode.truth_tests, decode.truth_tests) == (0, 0)

    asyncio.run(run())


def test_false_valued_composite_encoder_uses_sql_field_names(
    postgres: Postgres,
) -> None:
    from dataclasses import dataclass

    from gres import CompositeBinding, Identifier

    @dataclass(frozen=True)
    class Item:
        title: str

    class EncodeItem:
        def __init__(self) -> None:
            self.truth_tests = 0

        def __bool__(self) -> bool:
            self.truth_tests += 1
            return False

        def __call__(self, item: Item) -> dict[str, object]:
            return {'label': item.title.lower()}

    class Binding(CompositeBinding[Item]):
        def __bool__(self) -> bool:
            return False

    encode = EncodeItem()
    binding = Binding(
        Identifier('pg_temp', 'aliased_item'),
        Item,
        fields={'label': 'title'},
        encode=encode,
    )

    async def run() -> None:
        async with postgres.connect(adapters=(binding,)) as db:
            await db.execute(
                'CREATE TYPE pg_temp.aliased_item AS (label text); '
                'CREATE TEMP TABLE aliased_items (v pg_temp.aliased_item)'
            )
            item = Item('TEA')
            assert await db.fetch_one(
                'SELECT $1::pg_temp.aliased_item', (item,), row=tuple
            ) == (Item('tea'),)
            await db.copy_from_rows('aliased_items', [(item,)], columns=['v'])
            assert await db.fetch_one('SELECT v FROM aliased_items', row=tuple) == (
                Item('tea'),
            )
            assert encode.truth_tests == 0

    asyncio.run(run())


@pytest.mark.parametrize('prepared', [False, True])
def test_reused_adapter_declarations_encode_each_value(
    postgres: Postgres, prepared: bool
) -> None:
    from dataclasses import dataclass

    from gres import Adapter, Identifier, PgValue

    @dataclass(frozen=True)
    class Key:
        value: int | PgValue | None

    target = Identifier('pg_catalog', 'int4')
    seen: list[Key] = []

    def encode(key: Key) -> int | PgValue | None:
        seen.append(key)
        if key.value == -1:
            raise errors.EncodingError('negative key')
        return key.value

    binding = Adapter(target, Key, encode=encode)
    sql = 'SELECT $key::int4'

    async def check(fetch: Any) -> None:
        for i in range(3):
            assert await fetch({'key': Key(i)}) == (i,)
        # A cached declaration cannot fix the wire format or retain a previous value.
        text = PgValue('07', type=target)
        assert await fetch({'key': Key(text)}) == (7,)
        assert await fetch({'key': text}) == (7,)
        assert await fetch({'key': Key(None)}) == (None,)
        with pytest.raises(errors.EncodingError, match='negative key') as exc:
            await fetch({'key': Key(-1)})
        assert exc.value.parameter_name == 'key'
        assert exc.value.dispatch_state == 'not_sent'
        assert await fetch({'key': Key(8)}) == (8,)
        assert seen == [Key(0), Key(1), Key(2), Key(text), Key(None), Key(-1), Key(8)]

    async def run() -> None:
        async with postgres.connect(adapters=(binding,)) as db:
            if prepared:
                async with db.prepare(sql, row=tuple) as stmt:
                    await check(stmt.fetch_one)
            else:

                async def fetch(values: dict[str, Key | PgValue]) -> tuple[Any, ...]:
                    return await db.fetch_one(sql, values, row=tuple)

                await check(fetch)

    asyncio.run(run())


def test_projected_domain_codec_is_column_local(postgres: Postgres) -> None:
    from gres import Codec, Identifier

    called = []

    def number(b: memoryview) -> str:
        called.append(b.tobytes())
        return 'quantity:' + str(int.from_bytes(b, 'big', signed=True))

    domain = Codec(
        Identifier('public', 'positive_qty'), str, format='binary', decode=number
    )
    native = Codec(
        Identifier('pg_catalog', 'int4'),
        str,
        format='text',
        decode=lambda b: b.tobytes().decode(),
    )

    async def run() -> None:
        async with postgres.connect() as conn:
            await conn.execute(
                'CREATE DOMAIN positive_qty AS integer CHECK (VALUE>0); CREATE DOMAIN stock_code AS text; CREATE TABLE qty_written(n integer)'
            )
            async with conn.stream(
                'SELECT -7 AS qty, 8 AS qty',
                row=tuple,
                adapters=(native,),
                column_adapters={1: domain},
            ) as rows:
                assert await anext(rows) == ('-7', 'quantity:8')
            assert called == [bytes.fromhex('00000008')]
            stock = Codec(
                Identifier('public', 'stock_code'),
                str,
                format='text',
                decode=lambda b: 'sku:' + b.tobytes().decode(),
            )
            assert await conn.fetch_one(
                "SELECT 2 AS n,'abc'::text AS code",
                row=tuple,
                column_adapters={'n': domain, 'code': stock},
            ) == ('quantity:2', 'sku:abc')
            sql = 'INSERT INTO qty_written VALUES (3) RETURNING n AS qty,n AS qty'
            for key in ('qty', True, -1, 2, 'missing'):
                with pytest.raises(errors.QueryShapeError):
                    await conn.fetch_one(sql, row=tuple, column_adapters={key: domain})
            with pytest.raises(errors.QueryShapeError):
                await conn.fetch_one(
                    'INSERT INTO qty_written VALUES (3) RETURNING n',
                    column_adapters={0: domain, 'n': domain},
                )
            with pytest.raises(errors.UnsupportedTypeError, match='incompatible'):
                await conn.fetch_one(
                    'INSERT INTO qty_written VALUES (3) RETURNING n::bigint',
                    row=tuple,
                    column_adapters={0: domain},
                )
            assert await conn.fetch_one(
                'SELECT count(*) FROM qty_written', row=tuple
            ) == (0,)
            assert called == [bytes.fromhex('00000008'), bytes.fromhex('00000002')]

    asyncio.run(run())


def test_wire_codec_directions_and_lifetime(postgres: Postgres) -> None:
    from gres import Codec, Identifier

    async def run() -> None:
        owner = asyncio.current_task()
        calls = []

        def keep(payload: memoryview) -> memoryview:
            assert asyncio.current_task() is owner and payload.readonly
            calls.append(payload)
            return payload

        name = Identifier('pg_catalog', 'int4')
        read = Codec(name, memoryview, format='binary', decode=keep)
        write = Codec(
            name, str, format='text', encode=lambda value: bytearray(value.encode())
        )
        async with postgres.connect() as conn:
            assert await conn.fetch_one(
                'SELECT $1::int4', ('-19',), row=tuple, adapters=(write,)
            ) == (-19,)
            saved, missing = await conn.fetch_one(
                'SELECT $1::int4,NULL::int4',
                (42,),
                row=tuple[memoryview, None],
                adapters=(read,),
            )
            assert missing is None and calls == [saved]
            with pytest.raises(errors.CardinalityError):
                await conn.fetch_one(
                    'SELECT i FROM generate_series(1,2) i', row=tuple, adapters=(read,)
                )
            assert calls == [saved]
            async with conn.stream_arrow(
                'SELECT 3::int4 AS n', adapters=(read,)
            ) as stream:
                assert (await anext(stream)).column(0).to_pylist() == [3]
            assert calls == [saved]
            await conn.execute('CREATE TEMP TABLE codec_input(n int4)')
            consumed = []

            def rows():
                consumed.append(True)
                yield (31,)

            with pytest.raises(errors.EncodingError, match='binary encoder'):
                await conn.copy_from_rows(
                    'codec_input', rows(), columns=['n'], adapters=(write,)
                )
            assert not consumed
            await conn.copy_from_rows(
                'codec_input', rows(), columns=['n'], adapters=(read,)
            )
            send = Codec(
                name,
                str,
                format='binary',
                encode=lambda s: int(s).to_bytes(4, 'big', signed=True),
            )
            await conn.copy_from_rows(
                'codec_input', [('-7',)], columns=['n'], adapters=(send,)
            )
            assert await conn.fetch_all(
                'SELECT n FROM codec_input ORDER BY n', row=tuple
            ) == [(-7,), (31,)]
        assert saved.tobytes() == bytes.fromhex('0000002a')

    asyncio.run(run())


@pytest.mark.parametrize('binary', [True, False], ids=['binary', 'text'])
def test_nested_wire_codec(postgres: Postgres, binary: bool) -> None:
    from gres import Array, Codec, Decoding, Identifier

    seen = []

    def read(payload: memoryview) -> str:
        assert payload.readonly
        seen.append(payload)
        return (
            str(int.from_bytes(payload, 'big', signed=True))
            if binary
            else payload.tobytes().decode()
        )

    leaf = Codec(
        Identifier('pg_catalog', 'int4'),
        str,
        format='binary' if binary else 'text',
        decode=read,
        encode=lambda s: (
            int(s).to_bytes(4, 'big', signed=True) if binary else s.encode()
        ),
    )

    async def run() -> None:
        async with postgres.connect() as conn:
            value = Array(['-4', None, '258'], dimensions=(3,), lower_bounds=(-2,))
            (result,) = await conn.fetch_one(
                'SELECT $1::int4[]',
                (value,),
                row=tuple[Array[str | None]],
                decoding=Decoding(arrays='exact'),
                adapters=[leaf],
            )
            assert result.values == ('-4', None, '258') and result.lower_bounds == (-2,)
            assert len(seen) == 2
            await conn.execute('CREATE TEMP TABLE array_wire(n int4[])')
            if binary:
                await conn.copy_from_rows(
                    'array_wire', [(value,)], columns=['n'], adapters=[leaf]
                )
                assert await conn.fetch_one(
                    'SELECT n[-2],n[-1],n[0] FROM array_wire', row=tuple
                ) == (-4, None, 258)
            else:
                await conn.execute('SET array_nulls=off')
                with pytest.raises(errors.EncodingError, match='NULL'):
                    await conn.execute(
                        'INSERT INTO array_wire VALUES ($1)', (value,), adapters=[leaf]
                    )
                assert await conn.fetch_one(
                    'SELECT count(*) FROM array_wire', row=tuple
                ) == (0,)

    asyncio.run(run())


def test_enum_binding_scope_and_members(postgres: Postgres) -> None:
    from enum import Enum

    from gres import EnumBinding, Identifier, cast

    class Phase(Enum):
        QUEUED = 1
        DONE = 2

    mapping = {Phase.QUEUED: 'pending', Phase.DONE: 'complete'}
    binding = EnumBinding(Identifier('public', 'binding_phase'), Phase, labels=mapping)
    mapping.clear()

    async def run() -> None:
        async with postgres.connect() as native:
            await native.execute(
                "CREATE TYPE binding_phase AS ENUM ('pending','complete','later'); CREATE TABLE binding_jobs(p binding_phase, history binding_phase[])"
            )
            async with postgres.pool(
                adapters=(binding,),
            ) as pool:
                await pool.execute(
                    'INSERT INTO binding_jobs VALUES ($1,$2)',
                    (Phase.QUEUED, [Phase.DONE, None]),
                )
                sql = 'SELECT p,history FROM binding_jobs'
                async with pool.connection() as conn:
                    async with conn.transaction() as tx:
                        typed = cast(Phase.DONE, binding.type)
                        assert await tx.fetch_one(
                            'SELECT pg_typeof($v)::text,$v,pg_typeof($n)::text,$n IS NULL',
                            {'v': typed, 'n': cast(None, binding.type)},
                            row=tuple,
                        ) == ('binding_phase', Phase.DONE, 'binding_phase', True)
                        assert await tx.fetch_one(
                            'SELECT $1', ('hello',), row=tuple
                        ) == ('hello',)
                        with pytest.raises(errors.ServerError) as unresolved:
                            async with tx.transaction() as sp:
                                await sp.fetch_one(
                                    'SELECT pg_typeof($1)', (Phase.DONE,)
                                )
                        assert unresolved.value.sqlstate == '42P18'
                    p, history = await conn.fetch_one(
                        sql, row=tuple[Phase, list[Phase | None]]
                    )
                    assert (
                        p is Phase.QUEUED
                        and history[0] is Phase.DONE
                        and history[1] is None
                    )
                    assert await conn.fetch_one(sql, row=tuple, adapters=()) == (
                        'pending',
                        ['complete', None],
                    )
                assert await native.fetch_one(sql, row=tuple) == (
                    'pending',
                    ['complete', None],
                )
                assert await pool.fetch_one(sql, row=tuple) == (
                    Phase.QUEUED,
                    [Phase.DONE, None],
                )
                cmd = await pool.copy_from_rows(
                    'binding_jobs',
                    [(Phase.DONE, [None, Phase.QUEUED])],
                    columns=['p', 'history'],
                )
                assert cmd.row_count == 1
                await pool.copy_from_rows(
                    'binding_jobs',
                    [('later', [])],
                    columns=['p', 'history'],
                    adapters=(),
                )
                assert await native.fetch_all(
                    'SELECT p,history FROM binding_jobs ORDER BY p', row=tuple
                ) == [
                    ('pending', ['complete', None]),
                    ('complete', [None, 'pending']),
                    ('later', []),
                ]
                unmapped = "SELECT 'later'::binding_phase"
                async with pool.connection() as conn:
                    with pytest.raises(
                        errors.DecodingError, match='unmapped'
                    ) as direct:
                        await conn.fetch_one(unmapped, row=tuple)
                    async with conn.prepare(unmapped, row=tuple) as stmt:
                        with pytest.raises(
                            errors.DecodingError, match='unmapped'
                        ) as prepared:
                            await stmt.fetch_one()
                    async with conn.stream(unmapped, row=tuple) as rows:
                        with pytest.raises(
                            errors.DecodingError, match='unmapped'
                        ) as streamed:
                            await anext(rows)
                    for failure in (direct, prepared, streamed):
                        assert failure.value.dispatch_state == 'possibly_sent'
                async with pool.stream_arrow(
                    'SELECT $1::binding_phase AS p', (Phase.DONE,)
                ) as stream:
                    assert (await anext(stream)).column(0).to_pylist() == ['complete']

    asyncio.run(run())


def test_temporary_enum_binding(postgres: Postgres) -> None:
    from enum import Enum

    from gres import EnumBinding, Identifier, Literal

    class Mood(Enum):
        BUSY = 42

    name = Identifier('pg_temp', 'Mood.With"Quote')
    binding = EnumBinding(name, Mood, labels={Mood.BUSY: 'short'})
    target = 'pg_temp."Mood.With""Quote"'

    async def run() -> None:
        async with postgres.connect(adapters=(binding,)) as db:
            # Fill the session catalog before the temporary namespace even exists.
            assert await db.fetch_one('SELECT 1', row=tuple) == (1,)
            await db.execute(f"CREATE TYPE {target} AS ENUM ('short')")
            assert await db.fetch_one(
                f"SELECT 'short'::{target}, ARRAY['short'::{target}, NULL]", row=tuple
            ) == (Mood.BUSY, [Mood.BUSY, None])
            async with db.prepare(f'SELECT $1::{target}', row=scalar(Mood)) as query:
                assert await query.fetch_one((Mood.BUSY,)) is Mood.BUSY
            assert (
                await db.fetch_one(
                    'SELECT $m', {'m': Literal(Mood.BUSY, type=name)}, row=scalar(Mood)
                )
                is Mood.BUSY
            )
            await db.execute(f'CREATE TEMP TABLE temp_enum_copy (m {target}[])')
            await db.copy_from_rows('temp_enum_copy', [([Mood.BUSY],)], columns=['m'])
            assert await db.fetch_one('SELECT m FROM temp_enum_copy', row=tuple) == (
                [Mood.BUSY],
            )

    asyncio.run(run())


def test_temporary_composite_binding(postgres: Postgres) -> None:
    from dataclasses import dataclass

    from gres import CompositeBinding, Identifier

    @dataclass(frozen=True)
    class Item:
        title: str

    binding = CompositeBinding(
        Identifier('pg_temp', 'temp_binding_item'), Item, fields={'label': 'title'}
    )

    async def run() -> None:
        async with postgres.connect(adapters=(binding,)) as db:
            await db.execute(
                'CREATE TYPE pg_temp.temp_binding_item AS (label text); '
                'CREATE DOMAIN pg_temp.temp_binding_item_domain AS pg_temp.temp_binding_item'
            )
            expected = Item('draft')
            assert await db.fetch_one(
                "SELECT ROW('draft')::pg_temp.temp_binding_item", row=tuple
            ) == (expected,)
            assert await db.fetch_one(
                'SELECT ARRAY[$1::pg_temp.temp_binding_item_domain]',
                (expected,),
                row=tuple,
            ) == ([expected],)

    asyncio.run(run())


def test_temporary_column_binding(postgres: Postgres) -> None:
    from gres import Adapter, Identifier

    binding = Adapter(
        Identifier('pg_temp', 'Temp Qty'), str, decode=lambda value: f'qty:{value}'
    )

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE DOMAIN pg_temp."Temp Qty" AS integer; '
                'CREATE TEMP TABLE temp_binding_quantities (n pg_temp."Temp Qty")'
            )
            await db.execute('INSERT INTO temp_binding_quantities VALUES (8)')
            assert await db.fetch_one(
                'SELECT n FROM temp_binding_quantities',
                row=tuple,
                column_adapters={0: binding},
            ) == ('qty:8',)
            assert await db.fetch_one(
                'SELECT 9 AS n', row=tuple, column_adapters={'n': binding}
            ) == ('qty:9',)

    asyncio.run(run())


def test_temporary_binding_pool_lease(postgres: Postgres) -> None:
    from enum import Enum

    from gres import EnumBinding, Identifier, Query

    class Mood(Enum):
        BUSY = 42
        DONE = 43

    binding = EnumBinding(
        Identifier('pg_temp', 'lease_mood'),
        Mood,
        labels={Mood.BUSY: 'short', Mood.DONE: 'done'},
    )
    sql = 'SELECT $1::pg_temp.lease_mood'

    async def run() -> None:
        async with postgres.pool(max_size=2, adapters=(binding,)) as pool:
            async with pool.connection() as first, pool.connection() as second:
                await first.execute("CREATE TYPE pg_temp.lease_mood AS ENUM ('short')")
                await second.execute("CREATE TYPE pg_temp.lease_mood AS ENUM ('done')")
                assert await first.fetch_one(sql, (Mood.BUSY,), row=tuple) == (
                    Mood.BUSY,
                )
                assert await second.fetch_one(sql, (Mood.DONE,), row=tuple) == (
                    Mood.DONE,
                )
                other_schema = await second.fetch_one(
                    'SELECT nspname::text FROM pg_catalog.pg_namespace WHERE oid = pg_catalog.pg_my_temp_schema()',
                    row=scalar(str),
                )
                assert await first.fetch_one(
                    Query(
                        "SELECT 'done'::$foreign",
                        {'foreign': Identifier(other_schema, 'lease_mood')},
                    ),
                    row=tuple,
                ) == ('done',)
                await first.execute('DISCARD TEMP')
                assert (
                    await first.fetch_one(
                        "SELECT pg_catalog.to_regtype('pg_temp.lease_mood') IS NULL",
                        row=scalar(bool),
                    )
                    is True
                )
                await first.execute("CREATE TYPE pg_temp.lease_mood AS ENUM ('done')")
                assert await first.fetch_one(sql, (Mood.DONE,), row=tuple) == (
                    Mood.DONE,
                )
            async with pool.connection() as reused:
                assert (
                    await reused.fetch_one(
                        "SELECT pg_catalog.to_regtype('pg_temp.lease_mood') IS NULL",
                        row=scalar(bool),
                    )
                    is True
                )
                await reused.execute("CREATE TYPE pg_temp.lease_mood AS ENUM ('short')")
                assert await reused.fetch_one(sql, (Mood.BUSY,), row=tuple) == (
                    Mood.BUSY,
                )

    asyncio.run(run())


def test_text_only_array_admission(postgres: Postgres) -> None:
    from gres import Identifier, PgValue

    async def run() -> None:
        name = Identifier('public', 'text_only_cell')
        await postgres.create_opaque_text_type(name, binary_input=False)
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE text_grid(a text_only_cell[])')
            assert await db.fetch_one(
                'SELECT $1::text_only_cell[], $2::text_only_cell[]',
                ([], [None]),
                row=tuple,
            ) == ([], [None])
            with pytest.raises(errors.UnsupportedTypeError) as wrong_format:
                await db.execute(
                    'INSERT INTO text_grid VALUES ($1)', ([PgValue(b'x', type=name)],)
                )
            assert wrong_format.value.dispatch_state == 'not_sent'

            def rows() -> Iterator[tuple[object, ...]]:
                pytest.fail(
                    'COPY pulled rows before checking element receive capability'
                )
                yield ()

            with pytest.raises(errors.EncodingError, match='binary'):
                await db.copy_from_rows('text_grid', rows(), columns=['a'])
            await db.execute(
                'CREATE DOMAIN text_cell_domain AS text_only_cell; CREATE TEMP TABLE domain_grid(s text_cell_domain, a text_cell_domain[])'
            )
            row_value = PgValue(
                'domain text', type=Identifier('public', 'text_only_cell')
            )
            wrapped = PgValue(
                'domain text', type=Identifier('public', 'text_cell_domain')
            )
            assert await db.fetch_one(
                'SELECT $1::text_cell_domain, $2::text_cell_domain[]',
                (wrapped, [None, wrapped]),
                row=tuple,
            ) == (row_value, [None, wrapped])
            for column in ('s', 'a'):
                with pytest.raises(errors.EncodingError, match='binary'):
                    await db.copy_from_rows('domain_grid', rows(), columns=[column])
            if await db.fetch_one(
                "SELECT current_setting('array_nulls',true) IS NOT NULL",
                row=scalar(bool),
            ):
                async with db.transaction() as tx:
                    await tx.execute('SET LOCAL array_nulls=off')
                    with pytest.raises(errors.EncodingError, match='array_nulls'):
                        await tx.execute('INSERT INTO text_grid VALUES ($1)', ([None],))
                    assert await tx.fetch_one(
                        'SELECT $1::text_only_cell[]', ([],), row=tuple
                    ) == ([],)
            assert (
                await db.fetch_one('SELECT count(*) FROM text_grid', row=scalar(int))
                == 0
            )

    asyncio.run(run())


def test_qualified_opaque_type_transport(postgres: Postgres) -> None:
    import pickle

    from gres import Array, Identifier, Literal, PgValue

    name = Identifier('opaque.types', 'state')
    original = bytearray(b'waiting')
    binary = PgValue(original, type=name)
    original[:] = b'changed'
    text = PgValue('waiting', type=name)
    assert binary.format == 'binary' and binary.data == b'waiting'
    assert pickle.loads(pickle.dumps(binary)) == binary  # ruff: ignore[suspicious-pickle-usage] - locally serialized fixture.

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE SCHEMA "opaque.types"')
            await postgres.create_opaque_text_type(name)
            await db.execute('CREATE TEMP TABLE opaque_queue(s "opaque.types".state)')
            assert await db.fetch_one(
                'SELECT $1::int, $2::"opaque.types".state, $3::"opaque.types".state, $4::"opaque.types".state',
                (17, text, binary, None),
                row=tuple,
            ) == (17, text, text, None)
            async with db.stream_arrow(
                'SELECT $1::"opaque.types".state AS s, 9 AS n', (binary,)
            ) as stream:
                field = stream.schema.field(0)
                assert (
                    field.metadata[b'gres.postgres.schema'] == b'opaque.types'
                    and field.metadata[b'gres.postgres.type'] == b'state'
                )
                batch = await anext(stream)
                assert batch.column(0).to_pylist() == ['waiting'] and batch.column(
                    1
                ).to_pylist() == [9]
            with pytest.raises(errors.EncodingError) as wrong:
                await db.execute(
                    'INSERT INTO opaque_queue VALUES ($state)',
                    {
                        'state': PgValue(
                            'waiting', type=Identifier('pg_catalog', 'text')
                        )
                    },
                )
            assert wrong.value.parameter_name == 'state'
            assert wrong.value.postgres_type == '"opaque.types"."state"'
            assert wrong.value.python_type is PgValue and wrong.value.phase == 'encode'
            with pytest.raises(errors.UnsupportedTypeError) as unsupported:
                await db.fetch_one(
                    'INSERT INTO opaque_queue VALUES ($1) RETURNING s',
                    (text,),
                    decoding=Decoding(unknown='error'),
                )
            assert unsupported.value.postgres_type == wrong.value.postgres_type
            assert (unsupported.value.column_index, unsupported.value.column_name) == (
                0,
                's',
            )
            assert unsupported.value.dispatch_state == 'not_sent'
            assert (
                await db.fetch_one('SELECT count(*) FROM opaque_queue', row=scalar(int))
                == 0
            )
            await db.execute('CREATE TEMP TABLE grids(a "opaque.types".state[])')
            exact = Decoding(arrays='exact')
            spelling = r'quote",;{}\é'
            cells = Array(
                [
                    None,
                    PgValue('NULL', type=name),
                    PgValue(spelling, type=name),
                    PgValue('', type=name),
                ],
                dimensions=(2, 2),
                lower_bounds=(0, -3),
            )
            raw = Array(
                [
                    None,
                    PgValue(b'NULL', type=name),
                    PgValue(spelling.encode(), type=name),
                    PgValue(b'', type=name),
                ],
                dimensions=(2, 2),
                lower_bounds=(0, -3),
            )
            assert await db.fetch_one(
                'SELECT $t::"opaque.types".state[], $b::"opaque.types".state[], $v',
                {
                    't': cells,
                    'b': raw,
                    'v': Literal(cells, type='"opaque.types".state[]'),
                },
                row=tuple,
                decoding=exact,
            ) == (cells, cells, cells)
            await db.copy_from_rows('grids', [(raw,)], columns=['a'])
            async with db.stream_arrow('SELECT a FROM grids') as stream:
                grid_batch = await anext(stream)
            entry = grid_batch.column(0).to_pylist()[0]
            assert entry == {
                'values': [None, 'NULL', spelling, ''],
                'dimensions': [2, 2],
                'lower_bounds': [0, -3],
            }
            with pytest.raises(errors.EncodingError):
                await db.copy_from_arrow('grids', grid_batch, columns=['a'])
            with pytest.raises(errors.EncodingError) as late:
                await db.copy_from_rows('grids', [(raw,), (cells,)], columns=['a'])
            assert late.value.dispatch_state == 'possibly_sent'
            for invalid in (
                [text, binary],
                ['waiting'],
                [PgValue('waiting', type=Identifier('other', 'state'))],
            ):
                with pytest.raises(errors.EncodingError) as rejected:
                    await db.execute('INSERT INTO grids VALUES ($1)', (invalid,))
                assert rejected.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.UnsupportedTypeError):
                await db.fetch_one(
                    'INSERT INTO grids VALUES ($1) RETURNING a',
                    (raw,),
                    decoding=Decoding(unknown='error'),
                )
            if await db.fetch_one(
                "SELECT current_setting('array_nulls',true) IS NOT NULL",
                row=scalar(bool),
            ):
                await db.execute('SET array_nulls=off')
                with pytest.raises(
                    errors.EncodingError, match='array_nulls'
                ) as disabled:
                    await db.execute('INSERT INTO grids VALUES ($1)', (cells,))
                assert disabled.value.dispatch_state == 'not_sent'
                assert await db.fetch_one(
                    'SELECT a, $1::"opaque.types".state[] FROM grids',
                    (raw,),
                    row=tuple,
                    decoding=exact,
                ) == (cells, cells)
            assert (
                await db.fetch_one('SELECT count(*) FROM grids', row=scalar(int)) == 1
            )
            # An anonymous record has server text output, not a bindable tuple descriptor.
            assert await db.fetch_one(
                "SELECT ROW(7,'queued')", row=scalar(PgValue)
            ) == PgValue('(7,queued)', type=Identifier('pg_catalog', 'record'))
            with pytest.raises(errors.UnsupportedTypeError) as pseudo:
                await db.fetch_one('SELECT $1::record', (None,))
            assert pseudo.value.dispatch_state == 'not_sent'
            async with (
                postgres.connect(decoding=Decoding(unknown='error')) as strict,
                strict.stream_arrow(
                    'SELECT $1::"opaque.types".state AS s', (text,)
                ) as stream,
            ):
                assert (await anext(stream)).column(0).to_pylist() == ['waiting']
            # A native destination can also accept its explicitly labelled wire representation.
            assert (
                await db.fetch_one(
                    'SELECT $1::bigint',
                    (
                        PgValue(
                            (420).to_bytes(8, 'big'),
                            type=Identifier('pg_catalog', 'int8'),
                        ),
                    ),
                    row=scalar(int),
                )
                == 420
            )

    asyncio.run(run())


def test_range_parameters_and_results(postgres: Postgres) -> None:
    from gres import MultiRange, Range

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE DOMAIN fare_cent AS bigint CHECK (VALUE >= 0); CREATE TYPE fare_band AS RANGE (subtype=fare_cent, multirange_type_name=fare_bands)'
            )
            band = Range(10, 20, bounds='(]')
            assert await db.fetch_one(
                'SELECT $1::fare_band, lower($1)::bigint, upper_inc($1)',
                (band,),
                row=tuple,
            ) == (band, 10, True)
            assert await db.fetch_one(
                "SELECT $1::int4range, 'empty'::int4range, '(,)'::int4range, NULL::int4range",
                (Range(1, 3, bounds='[]'),),
                row=tuple,
            ) == (Range(1, 4), Range.empty(), Range(), None)
            spans = MultiRange([Range(3, 5), Range.empty(), Range(1, 3)])
            assert await db.fetch_one(
                'SELECT $1::int4multirange', (spans,), row=tuple
            ) == (MultiRange([Range(1, 5)]),)
            assert await db.fetch_one(
                'SELECT $1::fare_bands', (MultiRange([band]),), row=tuple
            ) == (MultiRange([band]),)
            await db.execute(
                'CREATE TEMP TABLE range_copy(id integer, r fare_band, m fare_bands)'
            )
            async with db.stream_arrow(
                "SELECT * FROM (VALUES (1,NULL::fare_band,NULL::fare_bands),(2,'empty'::fare_band,'{}'::fare_bands),(3,'(,)'::fare_band,'{(,)}'::fare_bands),(4,$1::fare_band,$2::fare_bands)) AS x(id,r,m) ORDER BY id",
                (band, MultiRange([band])),
            ) as stream:
                batch = await anext(stream)
            bounds = batch.column(1).to_pylist()
            assert bounds[0] is None
            assert bounds[1]['empty'] is True and bounds[2]['empty'] is False
            assert bounds[1]['lower'] is None and bounds[2]['lower'] is None
            assert bounds[3] == {
                'empty': False,
                'lower': 10,
                'upper': 20,
                'lower_inclusive': False,
                'upper_inclusive': True,
            }
            await db.copy_from_arrow('range_copy', batch, columns=['id', 'r', 'm'])
            assert await db.fetch_all(
                'SELECT r,m FROM range_copy ORDER BY id', row=tuple
            ) == [
                (None, None),
                (Range.empty(), MultiRange()),
                (Range(), MultiRange([Range()])),
                (band, MultiRange([band])),
            ]
            with pytest.raises(errors.ServerError) as rejected:
                await db.execute('SELECT $1::fare_band', (Range(-1, 10),))
            assert rejected.value.sqlstate == '23514'

    asyncio.run(run())


def test_range_text_and_typed_literals(postgres: Postgres) -> None:
    from gres import Identifier, Literal, MultiRange, Range

    async def run() -> None:
        await postgres.create_opaque_text_type(
            Identifier('public', 'range_text_marker'), binary_input=False
        )
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TYPE words AS RANGE (subtype=text, collation="C", multirange_type_name=word_sets); CREATE TYPE envelope AS (marker range_text_marker, r words, m word_sets)'
            )
            edge = 'b,]"\\)'
            pair = Range('', edge, bounds='[]')
            spans = MultiRange([pair, Range('z', None)])
            value = {'marker': None, 'r': pair, 'm': spans}
            assert await db.fetch_one(
                'SELECT lower((v).r),upper((v).r),upper_inf((v).m),v FROM (SELECT $1::envelope AS v) s',
                (value,),
                row=tuple,
            ) == ('', edge, True, value)
            assert await db.fetch_one(
                'SELECT $a,$b',
                {
                    'a': Literal(pair, type='words'),
                    'b': Literal(spans, type='word_sets'),
                },
                row=tuple,
            ) == (pair, spans)
            async with db.stream_arrow(
                "SELECT ROW(NULL,words('', $1,'[]'),word_sets(words('z',NULL)))::envelope",
                (edge,),
            ) as stream:
                cell = (await anext(stream)).column(0).to_pylist()[0]
            assert cell['r'] == {
                'empty': False,
                'lower': '',
                'upper': edge,
                'lower_inclusive': True,
                'upper_inclusive': True,
            }
            assert cell['m'] == [
                {
                    'empty': False,
                    'lower': 'z',
                    'upper': None,
                    'lower_inclusive': True,
                    'upper_inclusive': False,
                }
            ]

    asyncio.run(run())


def test_range_copy_rejects_inconsistent_bounds_atomically(postgres: Postgres) -> None:
    pa = pytest.importorskip('pyarrow')
    dtype = pa.struct([
        ('empty', pa.bool_()),
        ('lower', pa.int32()),
        ('upper', pa.int32()),
        ('lower_inclusive', pa.bool_()),
        ('upper_inclusive', pa.bool_()),
    ])
    valid: dict[str, object] = {
        'empty': False,
        'lower': 1,
        'upper': 4,
        'lower_inclusive': True,
        'upper_inclusive': False,
    }

    def batch(row: dict[str, object]):
        return pa.record_batch({'r': pa.array([row], type=dtype)})

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE bounds_copy(r int4range)')

            async def batches() -> AsyncIterator[Any]:
                yield batch(valid)
                yield batch(valid | {'empty': True})

            with pytest.raises(errors.EncodingError, match='inconsistent empty range'):
                await db.copy_from_arrow('bounds_copy', batches(), columns=['r'])
            assert await db.fetch_one(
                'SELECT count(*) FROM bounds_copy', row=tuple
            ) == (0,)
            await db.copy_from_arrow('bounds_copy', batch(valid), columns=['r'])
            assert await db.fetch_one(
                'SELECT lower(r),upper(r) FROM bounds_copy', row=tuple
            ) == (1, 4)

    asyncio.run(run())


def test_bit_strings(postgres: Postgres) -> None:
    from collections.abc import Sequence

    from gres import BitString, Literal

    short = BitString('101')
    full = BitString(b'\xa0')
    empty = BitString('')
    assert bytes(short) == bytes(full) == b'\xa0' and short != full
    assert BitString(b'\xbf', bit_length=3) == short
    assert issubclass(type(short), Sequence)
    assert short.count(True) == 2 and short.count(False) == 1
    assert short.index(True, -2) == 2
    with pytest.raises(ValueError, match='not in BitString'):
        short.index(False, 2)
    assert list(short) == [True, False, True]
    assert full[-1] is False and full[2::-2] == BitString('11')
    with pytest.raises(ValueError, match='digits'):
        BitString('102')
    with pytest.raises(IndexError):
        _ = empty[0]

    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one(
                "SELECT varbit_send($1::varbit), B'101'::bit(3), $1::bit(8)",
                (short,),
                row=tuple,
            ) == (b'\0\0\0\3\xa0', short, full)
            assert await db.fetch_one(
                'SELECT $literal', {'literal': Literal(short)}, row=tuple
            ) == (short,)
            await db.execute('CREATE TEMP TABLE flags(v varbit)')
            async with db.stream_arrow(
                'SELECT unnest($1::varbit[]) AS v', ([short, full, empty, None],)
            ) as stream:
                batch = await anext(stream)
            assert batch.column(0).to_pylist() == [
                {'data': b'\xa0', 'bit_length': 3},
                {'data': b'\xa0', 'bit_length': 8},
                {'data': b'', 'bit_length': 0},
                None,
            ]
            await db.copy_from_arrow('flags', batch, columns=['v'])
            assert await db.fetch_all(
                'SELECT v FROM flags ORDER BY bit_length(v)', row=tuple
            ) == [(empty,), (short,), (full,), (None,)]

    asyncio.run(run())


def test_network_values(postgres: Postgres) -> None:
    from ipaddress import (
        IPv4Address,
        IPv4Interface,
        IPv6Address,
        IPv6Interface,
        IPv6Network,
    )

    from gres import Literal

    host = IPv4Interface('192.0.2.7/24')
    route = IPv6Network('2001:db8::/48')

    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one(
                "SELECT inet_send($1::inet), cidr_send($2::cidr), inet '192.0.2.7/24', cidr '2001:db8::/48'",
                (host, route),
                row=tuple,
            ) == (
                bytes([2, 24, 0, 4]) + host.packed,
                bytes([3, 48, 1, 16]) + route.network_address.packed,
                host,
                route,
            )
            assert await db.fetch_one(
                'SELECT $1::inet, $2::inet',
                (IPv4Address(0), IPv6Address('::1')),
                row=tuple,
            ) == (IPv4Interface('0.0.0.0/32'), IPv6Interface('::1/128'))
            assert await db.fetch_one(
                'SELECT $net', {'net': Literal(route)}, row=tuple
            ) == (route,)
            with pytest.raises(errors.EncodingError, match='host bits'):
                await db.execute('SELECT $1::cidr', (host,))
            with pytest.raises(errors.EncodingError, match='scope'):
                await db.execute('SELECT $1::inet', (IPv6Interface('fe80::1%eth0/64'),))
            await db.execute('CREATE TEMP TABLE routes(host inet, route cidr)')
            async with db.stream_arrow(
                'SELECT $1::inet AS host, $2::cidr AS route UNION ALL SELECT NULL,NULL',
                (host, route),
            ) as stream:
                batch = await anext(stream)
            assert batch.column(0).to_pylist() == [
                {'address': host.packed, 'prefix': 24},
                None,
            ]
            assert batch.column(1).to_pylist() == [
                {'address': route.network_address.packed, 'prefix': 48},
                None,
            ]
            await db.copy_from_arrow('routes', batch, columns=['host', 'route'])
            assert await db.fetch_all(
                'SELECT host,route FROM routes ORDER BY host', row=tuple
            ) == [(host, route), (None, None)]

    asyncio.run(run())


def test_text_and_bytes_forms_bind_to_any_type(postgres: Postgres) -> None:
    """A str is a type's PostgreSQL text form; bytes are JSON text or UUID bytes."""
    import uuid
    from datetime import UTC, date, datetime, timedelta
    from decimal import Decimal
    from ipaddress import IPv4Interface

    from gres import Interval

    key = uuid.UUID('6ba7b810-9dad-11d1-80b4-00c04fd430c8')

    async def run() -> None:
        async with postgres.connect() as db:
            # The server's input function parses top-level text, in every form it accepts.
            assert await db.fetch_one(
                'SELECT $1::uuid, $2::uuid, $3::interval, $4::inet, $5::date,'
                ' $6::timestamptz, $7::int, $8::boolean, $9::int[]',
                (
                    str(key),
                    key.bytes,
                    '7 days',
                    '192.0.2.7/24',
                    '2026-01-31',
                    '2026-01-31T12:00:00Z',
                    '42',
                    'yes',
                    '{1,2,3}',
                ),
                row=tuple,
            ) == (
                key,
                key,
                Interval(months=0, days=7, microseconds=0),
                IPv4Interface('192.0.2.7/24'),
                date(2026, 1, 31),
                datetime(2026, 1, 31, 12, tzinfo=UTC),
                42,
                True,
                [1, 2, 3],
            )
            # A float takes its shortest decimal spelling, as PostgreSQL's own cast does.
            assert await db.fetch_one(
                'SELECT $1::numeric, $2::numeric', (0.1, '1.50'), row=tuple
            ) == (Decimal('0.1'), Decimal('1.50'))
            # Bytes are UTF-8 JSON source, as orjson.dumps returns it.
            assert await db.fetch_one(
                'SELECT $1::jsonb', (b'{"a": [1, 2]}',), row=scalar()
            ) == {'a': [1, 2]}
            # Lists may mix Python values with text elements of any element type.
            assert await db.fetch_one(
                'SELECT $1::uuid[], $2::int[], $3::interval[]',
                ([key, str(key), None], [1, '2'], ['1 hour', timedelta(minutes=5)]),
                row=tuple,
            ) == (
                [key, key, None],
                [1, 2],
                [
                    Interval(months=0, days=0, microseconds=3_600_000_000),
                    Interval(months=0, days=0, microseconds=300_000_000),
                ],
            )
            await db.execute('CREATE TEMP TABLE pairs(a int, b text)')
            await db.execute('CREATE TEMP TABLE holders(p pairs)')
            await db.execute('INSERT INTO holders VALUES ($1)', ('(7,seven)',))
            assert await db.fetch_one('SELECT (p).a FROM holders', row=scalar()) == 7
            # Invalid text is rejected by PostgreSQL itself, before any row changes.
            with pytest.raises(errors.DataError, match='uuid'):
                await db.execute('SELECT $1::uuid', ('not-a-uuid',))
            with pytest.raises(
                errors.EncodingError, match=r'^\$1: bytea parameter requires'
            ):
                await db.execute('SELECT $1::bytea', ('text is not binary data',))
            with pytest.raises(
                errors.EncodingError, match=r'^\$2: uuid parameter requires'
            ) as mismatch:
                await db.execute('SELECT $1::int, $2::uuid', (1, 3.5))
            assert mismatch.value.python_type is float
            # Binary COPY parses PostgreSQL text forms and ISO 8601 timestamps itself.
            await db.execute(
                'CREATE TEMP TABLE events(id uuid, at timestamptz, n int, amount numeric,'
                ' tags text[])'
            )
            await db.copy_from_rows(
                'events',
                [(str(key), '2026-01-31T12:00:00Z', '5', '2.50', ['a', 'b'])],
                columns=['id', 'at', 'n', 'amount', 'tags'],
            )
            assert await db.fetch_one('SELECT * FROM events', row=tuple) == (
                key,
                datetime(2026, 1, 31, 12, tzinfo=UTC),
                5,
                Decimal('2.50'),
                ['a', 'b'],
            )
            with pytest.raises(errors.EncodingError, match='str is not a UUID'):
                await db.copy_from_rows(
                    'events',
                    [('nope', None, None, None, None)],
                    columns=['id', 'at', 'n', 'amount', 'tags'],
                )

    asyncio.run(run())


def test_data_library_values_and_sequences_bind(postgres: Postgres) -> None:
    """NumPy values bind as their Python equivalents; tuples and sets are arrays."""
    from decimal import Decimal

    np = pytest.importorskip('numpy')

    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one(
                'SELECT $1::int, $2::float4, $3::boolean, $4::numeric, $5::int[],'
                ' $6::float8[], $7::int, $8::int = ANY($9), $10::text[]',
                (
                    np.int64(5),
                    np.float32(1.5),
                    np.bool_(True),
                    np.float64(0.1),
                    np.array([[1, 2], [3, 4]]),
                    np.array([1.5, 2.0]),
                    3.0,
                    2,
                    (1, 2, 3),
                    {'a'},
                ),
                row=tuple,
            ) == (
                5,
                1.5,
                True,
                Decimal('0.1'),
                [[1, 2], [3, 4]],
                [1.5, 2.0],
                3,
                True,
                ['a'],
            )
            # A float with a fraction is never rounded into an integer column.
            with pytest.raises(errors.EncodingError, match='whole number'):
                await db.execute('SELECT $1::int', (np.float64(2.5),))

    asyncio.run(run())


def test_geometric_pickle_preserves_order_and_closure() -> None:
    import pickle

    from gres import PgPath, PgPolygon

    points = [(1.0, -2.0), (3.0, 4.0), (0.0, 5.0)]
    for value in (PgPath(points), PgPath(points, closed=True), PgPolygon(points)):
        restored = pickle.loads(pickle.dumps(value))  # ruff: ignore[suspicious-pickle-usage] - locally serialized fixture.
        assert type(restored) is type(value)
        assert restored == value


def test_value_types_share_one_protocol() -> None:
    """Immutable values hash consistently with ==, match positionally and replace through their
    constructor; same-typed fixed fields unpack and point sequences behave as sequences.
    """
    from collections.abc import Sequence
    from datetime import timedelta
    from typing import cast

    from gres import (
        HalfVector,
        Interval,
        MultiRange,
        PgBox,
        PgCircle,
        PgLine,
        PgLineSegment,
        PgPath,
        PgPoint,
        PgPolygon,
        Range,
        SparseVector,
        Vector,
    )

    def replace(value: Any, /, **changes: Any) -> Any:
        # The protocol copy.replace() (3.13+) calls; exercised the same way on every supported Python.
        return value.__replace__(**changes)

    # Hashing agrees with float equality, where 0.0 == -0.0.
    for a, b in [
        (PgPoint(0.0, 1), PgPoint(-0.0, 1)),
        (PgLine(1, -0.0, 0), PgLine(1, 0.0, 0)),
        (PgCircle((0.0, 0), 1), PgCircle((-0.0, 0), 1)),
        (PgBox((0, 0), (1, 1)), PgBox((1, 1), (0, 0))),
        (PgPath([(0.0, 0)], closed=True), PgPath([(-0.0, 0)], closed=True)),
        (PgPolygon([(0, 0), (1, 0)]), PgPolygon([(0, 0), (1, 0)])),
        (Vector([0.0, 1]), Vector([-0.0, 1])),
        (HalfVector([0.0]), HalfVector([-0.0])),
        (
            SparseVector({1: 2.0}, dimensions=3),
            SparseVector({1: 2.0, 0: 0.0}, dimensions=3),
        ),
    ]:
        assert a == b
        assert hash(a) == hash(b)
        assert len({a, b}) == 1
    assert PgPath([(0, 0)]) != PgPath([(0, 0)], closed=True)
    assert Vector([1.0]) != Vector([1.0, 0.0])

    # Fixed fields of one type unpack in __match_args__ order; a circle mixes types and matches.
    x, y = PgPoint(1, 2.5)
    assert (x, y) == (1.0, 2.5)
    assert tuple(PgLine(1, 2, 3)) == (1.0, 2.0, 3.0)
    start, end = PgLineSegment((0, 1), (2, 3))
    assert (start, end) == (PgPoint(0, 1), PgPoint(2, 3))
    (x0, y0), (x1, y1) = PgBox((2, 0), (0, 3))
    assert (x0, y0, x1, y1) == (0.0, 0.0, 2.0, 3.0)
    with pytest.raises(TypeError):
        iter(cast('Any', PgCircle((0, 0), 1)))  # A circle does not unpack.
    assert not isinstance(PgPoint(0, 0), tuple)

    match PgCircle((1, 2), 3):
        case PgCircle(PgPoint(1.0, cy), radius):
            assert (cy, radius) == (2.0, 3.0)
        case _:
            pytest.fail('circle did not match positionally')
    match PgPath([(0, 0), (1, 1)], closed=True):
        case PgPath(points, True):
            assert points == (PgPoint(0, 0), PgPoint(1, 1))
        case _:
            pytest.fail('path did not match positionally')
    match Interval(months=1, days=2, microseconds=3):
        case Interval(months, days, microseconds):
            assert (months, days, microseconds) == (1, 2, 3)
    match Range(1, 5):
        case Range(lower, upper):
            assert (lower, upper) == (1, 5)

    # Paths and polygons are sequences of PgPoint; slices are plain tuples of points.
    path = PgPath([(0, 0), (1, 1), (2, 0), (1, 1)], closed=True)
    polygon = PgPolygon(path)
    for shape in (path, polygon):
        assert isinstance(shape, Sequence)
        assert len(shape) == 4
        assert shape[0] == PgPoint(0, 0)
        assert shape[-1] == PgPoint(1, 1)
        assert shape[1:3] == (PgPoint(1, 1), PgPoint(2, 0))
        assert shape[::-2] == (PgPoint(1, 1), PgPoint(1, 1))
        assert next(reversed(shape)) == PgPoint(1, 1)
        assert PgPoint(2, 0) in shape
        assert (2, 0) not in shape  # pyright: ignore[reportOperatorIssue] - only a PgPoint equals a vertex.
        assert shape.count(PgPoint(1, 1)) == 2
        assert shape.index(PgPoint(1, 1), 2) == 3
        with pytest.raises(ValueError, match='point is not in'):
            shape.index(PgPoint(9, 9))
        with pytest.raises(IndexError, match='index out of range'):
            shape[4]
        with pytest.raises(IndexError, match='index out of range'):
            shape[-5]

    # copy.replace runs the constructor's rules again and names an unknown keyword.
    assert replace(PgPoint(1, 2), y=5) == PgPoint(1, 5)
    assert replace(PgBox((0, 0), (2, 2)), lower=(3, 3)) == PgBox((2, 2), (3, 3))
    assert replace(PgLineSegment((0, 0), (1, 1)), end=PgPoint(2, 2)).end == PgPoint(
        2, 2
    )
    assert replace(path, closed=False).closed is False
    assert replace(polygon, points=[(5, 5)]) == PgPolygon([(5, 5)])
    with pytest.raises(ValueError, match='within 1e-6 of zero'):
        replace(PgLine(1, 0, 0), a=0)
    with pytest.raises(ValueError, match='negative'):
        replace(PgCircle((0, 0), 1), radius=-1)
    with pytest.raises(ValueError, match='at least one point'):
        replace(path, points=[])
    with pytest.raises(
        TypeError,
        match=r"^PgPath\.__replace__\(\) got an unexpected keyword argument 'is_closed'$",
    ):
        replace(path, is_closed=True)  # asyncpg's spelling is rejected by name.
    with pytest.raises(
        TypeError,
        match=r"^Interval\.__replace__\(\) got an unexpected keyword argument 'weeks'$",
    ):
        replace(Interval(days=1), weeks=1)  # Unknown fields are rejected by name.
    assert replace(Range(1, 5), upper=6) == Range(1, 6)
    assert replace(Range(1, None, bounds='[]'), upper=3) == Range(1, 3, bounds='[)')
    empty = Range.empty()
    assert replace(empty) is empty
    with pytest.raises(ValueError, match='empty range'):
        replace(empty, lower=1)
    assert replace(MultiRange([Range(1, 2)]), ranges=[Range(3, 4)]) == MultiRange([
        Range(3, 4)
    ])

    # A timedelta is elapsed time: from_timedelta and to_timedelta are inverses.
    elapsed = timedelta(days=1, seconds=5, microseconds=7)
    assert Interval.from_timedelta(elapsed) == Interval(microseconds=86_405_000_007)
    assert Interval.from_timedelta(elapsed).to_timedelta() == elapsed
    with pytest.raises(OverflowError):
        Interval.from_timedelta(timedelta.max)


def test_sequences_bind_by_position_and_elements_bind_as_values(
    postgres: Postgres,
) -> None:
    from datetime import timedelta

    from gres import (
        BitString,
        Interval,
        MultiRange,
        PgPath,
        PgPoint,
        PgPolygon,
        Query,
        Range,
        Vector,
        raw_sql,
    )

    async def run() -> None:
        async with postgres.connect() as db:
            path = PgPath([(0, 0), (1, 1)], closed=True)
            polygon = PgPolygon([(0, 0), (1, 0), (0, 1)])
            assert await db.fetch_one(
                'SELECT $1::path, $2::polygon, $3::interval',
                (path, polygon, timedelta(days=1, microseconds=1)),
                row=tuple,
            ) == (
                path,
                polygon,
                Interval.from_timedelta(timedelta(days=1, microseconds=1)),
            )
            assert await db.fetch_one(
                'SELECT $1::point, $2::point', path, row=tuple
            ) == tuple(path)
            assert await db.fetch_one(
                Query('SELECT $1::float8, $2::float8', Vector([2.5, 3])), row=tuple
            ) == (2.5, 3.0)
            bits = BitString('10')
            assert await db.fetch_one(
                Query('SELECT $1::bool, $2::bool').bind(bits), row=tuple
            ) == (True, False)
            assert await db.fetch_one(
                raw_sql('SELECT $1::varbit', (bits,)), row=tuple
            ) == (bits,)
            ranges = MultiRange([Range(1, 3)])
            assert await db.fetch_one('SELECT $1::int4range', ranges, row=tuple) == (
                Range(1, 3),
            )
            assert await db.fetch_one(
                Query('SELECT $1::int4multirange', (ranges,)), row=tuple
            ) == (ranges,)
            await db.execute('CREATE TEMP TABLE shapes (a point, b point, p path)')
            await db.copy_from_rows('shapes', [path], columns=['a', 'b'])
            await db.copy_from_rows('shapes', [(path,)], columns=['p'])
            assert await db.fetch_all(
                'SELECT * FROM shapes ORDER BY p IS NULL', row=tuple
            ) == [(None, None, path), (PgPoint(0, 0), PgPoint(1, 1), None)]

    asyncio.run(run())


def test_text_and_binary_positional_rows(postgres: Postgres) -> None:
    from gres import Query

    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one('SELECT $1::text, $2::text', 'US', row=tuple) == (
                'U',
                'S',
            )
            assert await db.fetch_one('SELECT $1::text', ('US',), row=tuple) == ('US',)
            with pytest.raises(errors.EncodingError, match=r'\$2: supplied'):
                await db.fetch_one('SELECT $1::text', 'US')
            view = memoryview(b'AB')
            sql = 'SELECT $1::int, $2::int'
            async with db.prepare(sql, row=tuple) as lookup:
                for params in (b'AB', bytearray(b'AB'), view, range(65, 67)):
                    assert await db.fetch_one(sql, params, row=tuple) == (65, 66)
                    assert await db.fetch_one(Query(sql, params), row=tuple) == (65, 66)
                    assert await lookup.fetch_one(params) == (65, 66)
            await db.execute('CREATE TEMP TABLE octets (a int, b int, payload bytea)')
            await db.execute_many(
                'INSERT INTO octets(a, b) VALUES ($1, $2)', [view, b'CD']
            )
            await db.copy_from_rows('octets', [view[::-1]], columns=['a', 'b'])
            await db.copy_from_rows('octets', [(view,)], columns=['payload'])
            assert await db.fetch_all('SELECT * FROM octets ORDER BY a', row=tuple) == [
                (65, 66, None),
                (66, 65, None),
                (67, 68, None),
                (None, None, b'AB'),
            ]

    asyncio.run(run())


def test_positional_rows_use_index_order(postgres: Postgres) -> None:
    from gres import Query, values

    class ReverseIteration(list[int]):
        def __iter__(self) -> Iterator[int]:
            return reversed(self)

    async def run() -> None:
        async with postgres.connect() as db:
            row = ReverseIteration([1, 2])
            query = Query('SELECT $1::int, $2::int', row)
            relation = values([row], columns={'a': 'int', 'b': 'int'}, alias='v')
            assert await db.fetch_one('SELECT $1::int, $2::int', row, row=tuple) == (
                1,
                2,
            )
            async with db.prepare('SELECT $1::int, $2::int', row=tuple) as lookup:
                assert await lookup.fetch_one(row) == (1, 2)
            await db.execute('CREATE TEMP TABLE pairs(a int, b int)')
            await db.execute_many('INSERT INTO pairs VALUES ($1, $2)', [row])
            await db.copy_from_rows('pairs', [row], columns=['a', 'b'])
            row.clear()
            assert await db.fetch_one(query, row=tuple) == (1, 2)
            assert await db.fetch_one(
                'SELECT * FROM $v', {'v': relation}, row=tuple
            ) == (1, 2)
            assert await db.fetch_all('SELECT * FROM pairs', row=tuple) == [
                (1, 2),
                (1, 2),
            ]

    asyncio.run(run())


def test_frozen_value_slices_match_tuple_indexing() -> None:
    from gres import HalfVector, PgPath, PgPoint, PgPolygon, Vector

    numbers = (0, 1, 2, 3, 4)
    points = tuple(PgPoint(i, -i) for i in numbers)
    for value, expected, slice_type in (
        (Vector(numbers), numbers, Vector),
        (HalfVector(numbers), numbers, HalfVector),
        (PgPath(points), points, tuple),
        (PgPolygon(points), points, tuple),
    ):
        for key in (
            slice(1, 4),
            slice(-4, None, 2),
            slice(None, None, -2),
            slice(-2, None, -(10**100)),
            slice(4, 1),
            slice(-10, -20, -1),
        ):
            result = value[key]
            assert type(result) is slice_type
            assert tuple(result) == expected[key]


def test_frozen_values_use_iterable_length_only_for_capacity() -> None:
    from gres import HalfVector, PgPath, PgPolygon, Vector

    calls: list[str] = []

    class SizedTuple(tuple[Any, ...]):
        __slots__ = ()

        def __iter__(self) -> Iterator[Any]:
            calls.append('iter')
            return super().__iter__()

        def __len__(self) -> int:
            calls.append('len')
            return 1

    for dense in (Vector, HalfVector):
        assert dense(SizedTuple((2, 4))) == dense((2, 4))
    for shape in (PgPath, PgPolygon):
        assert shape(SizedTuple(((1, 2), (3, 4)))) == shape(((1, 2), (3, 4)))
    assert calls == ['iter', 'len'] * 4


def test_value_reprs_and_patterns() -> None:
    from collections.abc import Sequence
    from datetime import timedelta

    from gres import (
        Interval,
        Notification,
        PgBox,
        PgCircle,
        PgPath,
        PgPoint,
        PgPolygon,
        PgTime,
        SparseVector,
        Vector,
    )

    assert repr(PgPoint(1, 2.5)) == 'PgPoint(1.0, 2.5)'
    assert repr(PgBox(PgPoint(0, 0), PgPoint(1, 1))) == (
        'PgBox(PgPoint(0.0, 0.0), PgPoint(1.0, 1.0))'
    )
    assert repr(PgCircle(PgPoint(0, 0), 2)) == 'PgCircle(PgPoint(0.0, 0.0), 2.0)'
    assert repr(PgPath([PgPoint(0, 0), PgPoint(1, 1)], closed=True)) == (
        'PgPath([PgPoint(0.0, 0.0), PgPoint(1.0, 1.0)], closed=True)'
    )
    assert repr(PgPolygon([PgPoint(float(i), 0) for i in range(8)])) == (
        'PgPolygon([PgPoint(0.0, 0.0), PgPoint(1.0, 0.0), PgPoint(2.0, 0.0), ..., '
        'PgPoint(5.0, 0.0), PgPoint(6.0, 0.0), PgPoint(7.0, 0.0)])'
    )
    assert repr(Vector([1, 2, 3])) == 'Vector([1.0, 2.0, 3.0])'
    assert repr(SparseVector({0: 1.5}, dimensions=4)) == (
        'SparseVector({0: 1.5}, dimensions=4)'
    )
    assert repr(PgTime(1, 2, 3, 4)) == 'PgTime(1, 2, 3, 4)'
    vector = Vector([1, 2, 2, 3])
    assert (vector.count(2), vector.count('2'), vector.index(2, 2)) == (2, 0, 2)
    with pytest.raises(ValueError, match='not in vector'):
        vector.index(3, 0, -1)
    assert isinstance(vector, Sequence)
    assert Interval(days=2, microseconds=-5).to_timedelta() == timedelta(
        days=2, microseconds=-5
    )
    with pytest.raises(ValueError, match='no fixed duration'):
        Interval(months=1).to_timedelta()
    event = Notification('jobs', "it's", 7)
    assert repr(event) == "Notification(channel='jobs', payload=\"it's\", pid=7)"
    match event:
        case Notification(channel, payload, pid):
            assert (channel, payload, pid) == ('jobs', "it's", 7)


def test_timestamp_components() -> None:
    from datetime import UTC, datetime, timedelta, timezone
    from zoneinfo import ZoneInfo

    from gres import PgDate, PgTime, PgTimestamp

    local = datetime(2026, 11, 1, 1, 30, tzinfo=ZoneInfo('America/New_York'))
    for fold in (0, 1):
        dt = local.replace(fold=fold)
        assert PgTimestamp.from_datetime(dt).to_datetime() == dt.astimezone(UTC)
    assert PgTimestamp.from_datetime(local) != PgTimestamp.from_datetime(
        local.replace(fold=1)
    )
    outside = PgTimestamp.from_datetime(
        datetime(1, 1, 1, tzinfo=timezone(timedelta(microseconds=1)))
    )
    assert outside.date == PgDate(0, 12, 31)
    assert outside.time == PgTime(23, 59, 59, 999999, utc_offset=timedelta())
    with pytest.raises(OverflowError, match='datetime'):
        outside.to_datetime()
    last = PgTimestamp(PgDate(294276, 12, 31), PgTime(23, 59, 59, 999999))
    assert last.__replace__(
        time=PgTime(24, utc_offset=timedelta(seconds=1))
    ).time == PgTime(23, 59, 59, utc_offset=timedelta())
    with pytest.raises(OverflowError, match='PostgreSQL range'):
        last.__replace__(time=PgTime(24))
    with pytest.raises(OverflowError, match='PostgreSQL range'):
        PgTimestamp(PgDate(-4713, 11, 24), PgTime(utc_offset=timedelta(seconds=1)))


def test_postgres_timestamp_domain(postgres: Postgres) -> None:
    import struct
    from datetime import UTC, datetime, timedelta, timezone

    from gres import Infinity, Literal, PgDate, PgTime, PgTimestamp

    async def run() -> None:
        exact = Decoding(temporal='exact')
        first = PgTimestamp(PgDate(-4713, 11, 24), PgTime())
        last = PgTimestamp(PgDate(294276, 12, 31), PgTime(23, 59, 59, 999999))
        async with postgres.connect(
            server_settings={'TimeZone': 'America/New_York'}
        ) as db:
            assert await db.fetch_one(
                "SELECT timestamp_send($1::timestamp), timestamp_send($2::timestamp), timestamp '4714-11-24 BC', timestamp '294276-12-31 23:59:59.999999'",
                (first, last),
                row=tuple,
                decoding=exact,
            ) == (
                struct.pack('!q', -211813488000000000),
                struct.pack('!q', 9223371331199999999),
                first,
                last,
            )
            assert await db.fetch_one(
                'SELECT $v', {'v': Literal(first)}, row=tuple, decoding=exact
            ) == (first,)
            py_stamp = datetime(2000, 1, 1, 1, tzinfo=timezone(timedelta(hours=1)))
            assert await db.fetch_one(
                'SELECT timestamptz_send($1::timestamptz), $1', (py_stamp,), row=tuple
            ) == (bytes(8), datetime(2000, 1, 1, tzinfo=UTC))
            with pytest.raises(errors.DecodingError, match='exact'):
                await db.fetch_one('SELECT $1::timestamp', (last,), row=tuple)
            with pytest.raises(errors.DecodingError, match='Arrow microsecond range'):
                async with db.stream_arrow('SELECT $1::timestamp', (last,)) as stream:
                    await anext(stream)
            await db.execute('CREATE TEMP TABLE stamps(v timestamp)')
            values = [first, last, Infinity.POSITIVE, Infinity.NEGATIVE, None]
            async with db.stream_arrow(
                'SELECT unnest($1::timestamp[]) AS v', (values,), temporal='exact'
            ) as stream:
                batch = await anext(stream)
            await db.copy_from_arrow('stamps', batch, columns=['v'])
            assert await db.fetch_all(
                'SELECT v FROM stamps ORDER BY v', row=tuple, decoding=exact
            ) == [
                (Infinity.NEGATIVE,),
                (first,),
                (last,),
                (Infinity.POSITIVE,),
                (None,),
            ]

    asyncio.run(run())


def test_arrow_timestamp_copy(postgres: Postgres) -> None:
    from datetime import UTC, datetime

    async def run() -> None:
        stamp = datetime.fromisoformat('1999-12-31T23:59:59.123456+05:30')
        wall = stamp.replace(tzinfo=None)
        async with postgres.connect(
            server_settings={'TimeZone': 'America/New_York'}
        ) as db:
            await db.execute(
                'CREATE TEMP TABLE stamps(wall timestamp, instant timestamptz)'
            )
            async with db.stream_arrow(
                'SELECT $1::timestamp AS wall, NULL::timestamptz AS instant '
                'UNION ALL SELECT NULL, $2::timestamptz',
                (wall, stamp),
            ) as stream:
                batch = await anext(stream)
            await db.copy_from_arrow('stamps', batch)
            assert await db.fetch_all(
                'SELECT wall, instant FROM stamps ORDER BY wall', row=tuple
            ) == [(wall, None), (None, stamp.astimezone(UTC))]

            await db.execute(
                'CREATE TEMP TABLE swapped(wall timestamptz, instant timestamp)'
            )
            for name in ('wall', 'instant'):
                with pytest.raises(
                    errors.EncodingError,
                    match='incompatible PostgreSQL timestamp storage',
                ):
                    await db.copy_from_arrow('swapped', batch, columns=[name])

    asyncio.run(run())


def test_postgres_clock_values(postgres: Postgres) -> None:
    import pickle
    import struct
    from datetime import time, timedelta, timezone
    from zoneinfo import ZoneInfo

    from gres import Literal, PgTime

    east = timedelta(seconds=57599)
    boundary = PgTime(24, utc_offset=east)
    ordinary = time(1, 2, 3, 456789, tzinfo=timezone(-east))
    assert PgTime.from_time(ordinary).to_time().isoformat() == ordinary.isoformat()
    assert pickle.loads(pickle.dumps(boundary)) == boundary  # ruff: ignore[suspicious-pickle-usage] - bytes produced by this test.
    assert boundary.__replace__(utc_offset=None) == PgTime(24)
    assert PgTime(utc_offset=timedelta()) != PgTime()
    with pytest.raises(OverflowError, match='24:00'):
        boundary.to_time()
    with pytest.raises(ValueError, match='24:00'):
        PgTime(24, microsecond=1)
    with pytest.raises(ValueError, match='whole seconds'):
        PgTime(utc_offset=timedelta(microseconds=1))
    with pytest.raises(ValueError, match='without a date'):
        PgTime.from_time(time(tzinfo=ZoneInfo('America/New_York')))

    async def run() -> None:
        exact = Decoding(temporal='exact')
        async with postgres.connect() as db:
            assert await db.fetch_one(
                "SELECT timetz_send($1::timetz), timetz '24:00:00+15:59:59', time '24:00:00'",
                (boundary,),
                row=tuple,
                decoding=exact,
            ) == (struct.pack('!qi', 86400000000, -57599), boundary, PgTime(24))
            assert await db.fetch_one(
                'SELECT $v', {'v': Literal(ordinary)}, row=tuple, decoding=exact
            ) == (PgTime.from_time(ordinary),)
            assert await db.fetch_one(
                'SELECT $1::time, $2::timetz', (time(12), ordinary), row=tuple
            ) == (time(12), ordinary)
            with pytest.raises(errors.DecodingError, match='24:00'):
                await db.fetch_one("SELECT time '24:00'", row=tuple)
            with pytest.raises(errors.EncodingError, match='offset'):
                await db.execute('SELECT $1::time', (ordinary,))
            with pytest.raises(errors.EncodingError, match='offset'):
                await db.execute('SELECT $1::timetz', (time(12),))
            await db.execute('CREATE TEMP TABLE clocks(t time, z timetz)')
            async with db.stream_arrow(
                "SELECT time '24:00' AS t, timetz '24:00+15:59:59' AS z UNION ALL SELECT NULL,NULL",
                temporal='exact',
            ) as stream:
                batch = await anext(stream)
            await db.copy_from_arrow('clocks', batch, columns=['t', 'z'])
            assert await db.fetch_all(
                'SELECT t,z FROM clocks ORDER BY t', row=tuple, decoding=exact
            ) == [(PgTime(24), boundary), (None, None)]

    asyncio.run(run())


def test_interval_components(postgres: Postgres) -> None:
    import struct
    from datetime import timedelta

    from gres import Infinity, Interval, Literal

    async def run() -> None:
        exact = Decoding(temporal='exact')
        async with postgres.connect(
            server_settings={'TimeZone': 'America/New_York'}
        ) as db:
            stamp = "timestamptz '2026-03-07 12:00:00-05'"
            assert await db.fetch_one(
                f'SELECT ({stamp} + $1::interval)::text, ({stamp} + $2::interval)::text',
                (Interval(days=1), timedelta(days=1)),
                row=tuple,
            ) == ('2026-03-08 12:00:00-04', '2026-03-08 13:00:00-04')
            mixed = Interval(months=-13, days=2, microseconds=-1)
            assert await db.fetch_one(
                'SELECT interval_send($1::interval), $1', (mixed,), row=tuple
            ) == (struct.pack('!qii', -1, 2, -13), mixed)
            for us in (-(1 << 63), (1 << 63) - 1):
                value = Interval(microseconds=us)
                assert await db.fetch_one(
                    'SELECT $1::interval', (timedelta(microseconds=us),), row=tuple
                ) == (value,)
                assert await db.fetch_one(
                    'SELECT $v', {'v': Literal(value)}, row=tuple
                ) == (value,)
            with pytest.raises(OverflowError, match='microsecond'):
                await db.execute(
                    'SELECT $1::interval', (timedelta(microseconds=1 << 63),)
                )
            with pytest.raises(ValueError, match='reserved'):
                Interval(months=-(1 << 31), days=-(1 << 31), microseconds=-(1 << 63))
            await db.execute('CREATE TEMP TABLE periods(v interval)')
            from arro3.core import DataType

            nanos = {'v': DataType.month_day_nano_interval()}
            async with db.stream_arrow(
                'SELECT $1::interval AS v', (mixed,), schema=nanos
            ) as stream:
                native_batch = await anext(stream)
            await db.copy_from_arrow('periods', native_batch, columns=['v'])
            assert await db.fetch_one('SELECT v FROM periods', row=tuple) == (mixed,)
            with pytest.raises(errors.DecodingError, match='nanosecond'):
                async with db.stream_arrow(
                    'SELECT $1::interval AS v',
                    (Interval(microseconds=1 << 60),),
                    schema=nanos,
                ) as stream:
                    await anext(stream)
            await db.execute('TRUNCATE periods')
            async with db.stream_arrow(
                'SELECT unnest($1::interval[]) AS v',
                ([mixed, None, Infinity.POSITIVE, Infinity.NEGATIVE],),
                temporal='exact',
            ) as stream:
                batch = await anext(stream)
            await db.copy_from_arrow('periods', batch, columns=['v'])
            assert await db.fetch_all(
                'SELECT v FROM periods ORDER BY v', row=tuple, decoding=exact
            ) == [(Infinity.NEGATIVE,), (mixed,), (Infinity.POSITIVE,), (None,)]

    asyncio.run(run())


def test_arrow_interval_interchange(postgres: Postgres) -> None:
    from arro3.core import DataType
    from gres import Interval

    pa = pytest.importorskip('pyarrow')
    dtype = pa.month_day_nano_interval()

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE periods(v interval)')
            async with db.stream_arrow(
                'SELECT unnest($1::interval[]) AS v',
                ([Interval(months=2, days=-3, microseconds=5), None],),
                schema={'v': DataType.month_day_nano_interval()},
            ) as stream:
                column = pa.array((await anext(stream)).column(0))
            assert column.type == dtype
            assert column.to_pylist() == [(2, -3, 5000), None]
            valid = pa.record_batch({'v': pa.array([(1, -2, -1000), None], type=dtype)})
            invalid = pa.record_batch({'v': pa.array([(1, -2, -1001)], type=dtype)})

            async def batches() -> AsyncIterator[Any]:
                yield valid
                yield invalid

            with pytest.raises(
                errors.EncodingError, match='whole number of microseconds'
            ):
                await db.copy_from_arrow('periods', batches(), columns=['v'])
            assert await db.fetch_one('SELECT count(*) FROM periods', row=tuple) == (0,)
            await db.copy_from_arrow('periods', valid, columns=['v'])
            assert await db.fetch_all(
                'SELECT v FROM periods ORDER BY v', row=tuple
            ) == [
                (Interval(months=1, days=-2, microseconds=-1),),
                (None,),
            ]

    asyncio.run(run())


def test_postgresql_date_domain(postgres: Postgres) -> None:
    from datetime import UTC, date, datetime

    from gres import Infinity, Literal, PgDate

    async def run() -> None:
        exact = Decoding(temporal='exact')
        first = PgDate(-4713, 11, 24)
        last = PgDate(5874897, 12, 31)
        leap = date(2000, 2, 29)
        async with postgres.connect() as db:
            assert await db.fetch_one(
                "SELECT date '4714-11-24 BC', date '5874897-12-31', date '0001-02-29 BC', date '-infinity', date 'infinity', NULL::date",
                row=tuple,
                decoding=exact,
            ) == (
                first,
                last,
                PgDate(0, 2, 29),
                Infinity.NEGATIVE,
                Infinity.POSITIVE,
                None,
            )
            assert await db.fetch_one(
                "SELECT $1::date - date '2000-01-01', $2::date - date '2000-01-01', $3::date",
                (first, last, leap),
                row=tuple,
            ) == (-2451545, 2145031948, leap)
            assert await db.fetch_one(
                'SELECT $value', {'value': Literal(first)}, row=tuple, decoding=exact
            ) == (first,)
            for value, shape in ((last, tuple), (Infinity.POSITIVE, dict)):
                with pytest.raises(errors.DecodingError, match='exact') as failed:
                    await db.fetch_one(
                        'SELECT 1 AS id, $1::date AS valid_until', (value,), row=shape
                    )
                assert failed.value.phase == 'decode'
                assert (failed.value.column_index, failed.value.column_name) == (
                    1,
                    'valid_until',
                )
            with pytest.raises(errors.EncodingError):
                await db.execute(
                    'SELECT $1::date', (datetime(2000, 2, 29, 12, tzinfo=UTC),)
                )
            await db.execute(
                'CREATE TYPE calendar_sample AS (dates date[], since date)'
            )
            assert await db.fetch_one(
                'SELECT ROW($1::date[],$2::date)::calendar_sample',
                ([first, None, Infinity.NEGATIVE], last),
                row=tuple,
                decoding=exact,
            ) == ({'dates': [first, None, Infinity.NEGATIVE], 'since': last},)
            await db.execute('CREATE TEMP TABLE calendar_dates(day date)')
            async with db.stream_arrow(
                "SELECT day FROM (VALUES (date '1970-01-01'),(date '2000-02-29'),(NULL::date)) v(day)"
            ) as stream:
                batch = await anext(stream)
            await db.copy_from_arrow('calendar_dates', batch, columns=['day'])
            assert await db.fetch_all(
                'SELECT day FROM calendar_dates ORDER BY day', row=tuple
            ) == [(date(1970, 1, 1),), (leap,), (None,)]
            await db.execute('TRUNCATE calendar_dates')
            async with db.stream_arrow(
                "SELECT day FROM (VALUES (date '0001-02-29 BC'),(date 'infinity'),(date '-infinity'),(NULL::date)) v(day)",
                temporal='exact',
            ) as stream:
                batch = await anext(stream)
            assert (
                batch.schema.field(0).metadata[b'gres.temporal.type']
                == b'pg_catalog.date'
            )
            await db.copy_from_arrow('calendar_dates', batch, columns=['day'])
            assert await db.fetch_all(
                'SELECT day FROM calendar_dates ORDER BY day', row=tuple, decoding=exact
            ) == [
                (Infinity.NEGATIVE,),
                (PgDate(0, 2, 29),),
                (Infinity.POSITIVE,),
                (None,),
            ]
            from arro3.core import Schema

            wrong = batch.schema.field(0).with_metadata({
                'gres.temporal': 'exact-v1',
                'gres.temporal.type': 'pg_catalog.timestamp',
            })
            with pytest.raises(errors.EncodingError, match='temporal'):
                await db.copy_from_arrow(
                    'calendar_dates',
                    batch.with_schema(Schema([wrong])),
                    columns=['day'],
                )
        assert PgDate.from_date(leap).to_date() == leap
        with pytest.raises(OverflowError):
            first.to_date()
        with pytest.raises(ValueError, match='PostgreSQL date'):
            PgDate(1900, 2, 29)
        with pytest.raises(ValueError, match='PostgreSQL date'):
            last.__replace__(year=5874898)

    asyncio.run(run())


@pytest.mark.parametrize('half', [True, False])
def test_pgvector_python_migration_hint(postgres: Postgres, half: bool) -> None:
    pgvector = pytest.importorskip('pgvector')
    from gres import HalfVector, SparseVector

    async def run() -> None:
        async with postgres.connect() as db:
            await postgres.install_pgvector(db)
            if half:
                value = pgvector.HalfVector([1, 2])
                fixed = HalfVector(value.to_numpy())
                sql = 'SELECT $embedding::embedding.halfvec'
                hint = r'gres\.HalfVector\(v\.to_numpy\(\)\)'
            else:
                value = pgvector.SparseVector({1: 2}, 3)
                fixed = SparseVector(
                    value.indices(), value.values(), dimensions=value.dimensions()
                )
                sql = 'SELECT $embedding::embedding.sparsevec'
                hint = r'gres\.SparseVector\(v\.indices\(\), v\.values\(\), dimensions=v\.dimensions\(\)\)'
            with pytest.raises(errors.EncodingError, match=hint) as rejected:
                await db.fetch_one(sql, {'embedding': value})
            assert rejected.value.parameter_name == 'embedding'
            assert await db.fetch_one(sql, {'embedding': fixed}, row=scalar()) == fixed

    asyncio.run(run())
