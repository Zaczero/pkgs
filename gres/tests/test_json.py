"""JSON parameter encoding and parsed result conversion."""

from __future__ import annotations

import asyncio
import math
from decimal import Decimal, InvalidOperation, localcontext
from typing import TYPE_CHECKING

import pytest
from gres import Adapter, Identifier, JsonDocument, errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres


def test_unsupported_json_value_names_leaf_without_formatting_it(
    postgres: Postgres,
) -> None:
    class Jsonb:
        def __repr__(self) -> str:
            raise AssertionError('must not format the rejected value')

    async def run() -> None:
        async with postgres.connect() as db:
            wrapper = Jsonb()
            for doc in (wrapper, {'private-key': [wrapper]}):
                with pytest.raises(errors.EncodingError) as caught:
                    await db.execute('SELECT $doc::jsonb', {'doc': doc})
                error = caught.value
                assert str(error) == '$doc: Jsonb: unsupported JSON value'
                assert error.python_type is type(doc)
                assert error.parameter_name == 'doc'
                assert error.phase == 'encode'
                assert error.dispatch_state == 'not_sent'

            await db.execute('CREATE TEMP TABLE documents(doc jsonb)')
            with pytest.raises(errors.EncodingError) as caught:
                await db.copy_from_rows('documents', [(wrapper,)], columns=['doc'])
            assert str(caught.value) == (
                "COPY row 1: column 'doc': Jsonb: unsupported JSON value"
            )
            assert await db.fetch_all('SELECT * FROM documents') == []

    asyncio.run(run())


def test_json_documents_preserve_token_boundaries_and_signed_zero() -> None:
    values = JsonDocument('[-0,-0.00e-400,5e-324]').decode()
    assert isinstance(values, list)
    assert type(values[0]) is int and values[0] == 0
    assert type(values[1]) is float and math.copysign(1, values[1]) == -1
    assert values[2] == 5e-324
    text = 'abcdefghijklmno'
    assert JsonDocument(f'"{text}🪴\\n"').decode() == text + '🪴\n'
    for invalid in ('00', '0e', '1.', '[1,]', f'"{text}\x1f"', f'"{text}\\q"'):
        with pytest.raises(errors.DecodingError):
            JsonDocument(invalid).decode()


def test_json_zero_with_extreme_exponent_respects_decimal_range() -> None:
    # Gres distinguishes zero from underflow with Decimal. Only the C
    # implementation rejects this exponent even for a zero coefficient.
    doc = JsonDocument('-0e999999999999999999999999')
    with localcontext() as context:
        context.traps[InvalidOperation] = True
        try:
            Decimal(doc.text)
        except InvalidOperation:
            with pytest.raises(errors.DecodingError) as caught:
                doc.decode()
            assert isinstance(caught.value.__cause__, InvalidOperation)
        else:
            zero = doc.decode()
            assert type(zero) is float and zero.hex() == (-0.0).hex()


def test_json_integer_beyond_the_default_digit_limit(postgres: Postgres) -> None:
    doc = JsonDocument('-1' + '0' * 4999 + '7')

    async def run() -> None:
        async with postgres.connect() as db:
            sql = 'SELECT $1::jsonb AS amount'
            # Pure Python Decimal can hit the same digit limit as int(str).
            try:
                int(Decimal(doc.text))
            except ValueError:
                with pytest.raises(errors.DecodingError) as caught:
                    await db.fetch_one(sql, (doc,), row=scalar())
                assert caught.value.column_name == 'amount'
                assert isinstance(caught.value.__cause__, ValueError)
                with pytest.raises(errors.DecodingError) as caught:
                    doc.decode(numbers='decimal')
                assert isinstance(caught.value.__cause__, ValueError)
            else:
                parsed = await db.fetch_one(sql, (doc,), row=scalar())
                exact = doc.decode(numbers='decimal')
                assert type(parsed) is type(exact) is int
                assert parsed == exact == -(10**5000 + 7)

    asyncio.run(run())


def test_parsed_json_keys_and_number_tokens(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            # Exercise the integer fallback even at Python's minimum digit limit.
            doc, numbers = await db.fetch_one(
                r"""SELECT '{"a":0,"b":2,"\u0061":1e0}'::json,
                          ('[1.0,1' || repeat('0', 599) || ']')::jsonb""",
                row=tuple,
            )
            assert isinstance(doc, dict) and isinstance(numbers, list)
            assert list(doc.items()) == [('a', 1.0), ('b', 2)]
            assert type(doc['a']) is float
            assert type(numbers[0]) is float and numbers[0] == 1.0
            assert type(numbers[1]) is int and numbers[1] == 10**599
            assert (
                await db.fetch_one('SELECT \'" +1_2 "\'::json', row=scalar(int)) == 12
            )
            ids = await db.fetch_one(
                "SELECT '[18446744073709551615,2.4e23]'::jsonb", row=scalar(list[int])
            )
            assert ids == [2**64 - 1, 24 * 10**22]
            assert all(type(i) is int for i in ids)
            assert await db.fetch_one(
                "SELECT '[1.75,-1.75,1.2e30]'::json", row=scalar(list[int])
            ) == [1.75, -1.75, 1.2e30]
            assert (
                await db.fetch_one("""SELECT '" Tr "'::json""", row=scalar(bool))
                is True
            )

    asyncio.run(run())


def test_large_json_arrays_keep_nested_items_and_order() -> None:
    prefix = '1,' * 4095
    inner = '2,' * 8192
    data = f'[{prefix}[[3,4],5],[{inner}6],[],7]'
    assert JsonDocument(data).decode() == [1] * 4095 + [
        [[3, 4], 5],
        [2] * 8192 + [6],
        [],
        7,
    ]


def test_json_parse_failure_precedes_column_construction(postgres: Postgres) -> None:
    seen: list[object] = []

    class Reading:
        def __init__(self, value: object) -> None:
            seen.append(value)

    async def run() -> None:
        async with postgres.connect() as db:
            with pytest.raises(errors.DecodingError, match='float range') as caught:
                await db.fetch_one(
                    'SELECT \'[1,{"x":1e-400,"x":2}]\'::json AS payload',
                    row=scalar(Reading),
                )
            assert caught.value.column_name == 'payload'
            assert not seen

            await db.fetch_one(
                r"""SELECT '{"site-b":0,"site-a":1,"site-\u0062":2}'::json""",
                row=scalar(Reading),
            )
            assert seen == [{'site-b': 2, 'site-a': 1}]

    asyncio.run(run())


def test_json_adapter_result_keeps_identity_and_contents(postgres: Postgres) -> None:
    retained: list[list[str]] = []

    def decode(value: list[str]) -> list[str]:
        retained.append(value)
        return value

    async def run() -> None:
        binding = Adapter(Identifier('pg_catalog', 'json'), list, decode=decode)
        async with postgres.connect(adapters=[binding]) as db:
            result = await db.fetch_one(
                r"""SELECT '["3", "\ud800"]'::json""", row=scalar(list[int])
            )
            assert retained == [['3', '\ud800']]
            assert result is retained[0]

    asyncio.run(run())
