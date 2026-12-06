"""Locate rejected inputs without including their contents in Gres diagnostics."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, cast

import pytest
from gres import Codec, CompositeBinding, Identifier, Literal, errors

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from conftest import Postgres


def test_copy_reports_row_and_column(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE diagnostic_rows (n int)')
            sync_rows = [(1,), (1.5,)]

            async def async_rows() -> AsyncIterator[tuple[int] | tuple[float]]:
                for row in sync_rows:
                    yield row

            for rows in (sync_rows, async_rows()):
                with pytest.raises(
                    errors.EncodingError,
                    match=r"COPY row 2: column 'n': .*whole number",
                ) as caught:
                    await db.copy_from_rows('diagnostic_rows', rows, columns=['n'])
                assert caught.value.column_name == 'n'
                assert caught.value.column_index == 0
                assert caught.value.dispatch_state == 'possibly_sent'
            with pytest.raises(
                errors.EncodingError, match=r'COPY row 1.*expected 1 values'
            ):
                await db.copy_from_rows('diagnostic_rows', [(1, 2)], columns=['n'])
            with pytest.raises(
                errors.EncodingError, match=r"COPY row 1: column 'n'.*mapping key"
            ):
                await db.copy_from_rows('diagnostic_rows', [{}], columns=['n'])
            assert await db.fetch_all('SELECT n FROM diagnostic_rows') == []

    asyncio.run(run())


def test_copy_rejects_single_buffer_before_dispatch(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            for buffer in (b'1\n', bytearray(b'1\n'), memoryview(b'1\n')):
                with pytest.raises(
                    errors.EncodingError, match='wrap a single buffer'
                ) as caught:
                    await db.copy_in('COPY nonexistent FROM STDIN', cast('Any', buffer))
                assert caught.value.dispatch_state == 'not_sent'
            await db.execute('CREATE TEMP TABLE diagnostic_chunks (n int)')
            with pytest.raises(
                errors.EncodingError, match=r'chunks\[1\].*bytes-like'
            ) as caught:
                await db.copy_in(
                    'COPY diagnostic_chunks FROM STDIN', cast('Any', [b'1\n', 42])
                )
            assert caught.value.dispatch_state == 'possibly_sent'
            assert await db.fetch_all('SELECT n FROM diagnostic_chunks') == []

    asyncio.run(run())


def test_server_error_context_and_positions(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                "CREATE TEMP TABLE diagnostic_secret (note text CHECK (note = 'accepted'))"
            )
            with pytest.raises(errors.CheckViolation) as copied:
                await db.copy_in(
                    'COPY diagnostic_secret FROM STDIN', [b'sensitive-field\n']
                )
            assert 'line 1' in (copied.value.context or '')
            assert 'sensitive-field' in (copied.value.detail or '')
            assert copied.value.internal_query is None
            assert 'sensitive-field' not in str(copied.value)
            with pytest.raises(errors.ProgrammingError) as direct:
                await db.execute("SELECT 'é', unknown_symbol")
            assert direct.value.position == 13
            assert direct.value.internal_position is None
            with pytest.raises(errors.ProgrammingError) as nested:
                await db.execute('DO $$ BEGIN PERFORM unknown_symbol; END $$')
            assert nested.value.internal_query == 'SELECT unknown_symbol'
            assert nested.value.internal_position == 8
            assert 'inline_code_block' in (nested.value.context or '')

    asyncio.run(run())


def test_nested_parameter_errors_and_cardinality(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TYPE diagnostic_record AS (n int)')
            identity = Identifier('public', 'diagnostic_record')
            binding = CompositeBinding(identity, dict)
            wire = Codec(
                identity, int, format='binary', encode=lambda _: cast('Any', 5)
            )
            with pytest.raises(
                errors.EncodingError, match=r'\$value: .*one-byte buffer'
            ):
                await db.execute(
                    'SELECT $value::diagnostic_record', {'value': 1}, adapters=[wire]
                )
            for record in ((4,), {}):
                with pytest.raises(
                    errors.EncodingError,
                    match=r"\$value: composite field 'n': expected",
                ) as caught:
                    await db.execute(
                        'SELECT $value::diagnostic_record',
                        {'value': record},
                        adapters=[binding],
                    )
                assert caught.value.dispatch_state == 'not_sent'
            with pytest.raises(
                errors.EncodingError,
                match=r'\$value: array element\[2\]\[1\].*whole number',
            ):
                await db.execute('SELECT $value::integer[]', {'value': [[1], [1.5]]})
            with pytest.raises(errors.EncodingError, match=r'Literal\.value: .*NUL'):
                await db.execute('SELECT $value', {'value': Literal('bad\0text')})
            with pytest.raises(
                errors.CardinalityError,
                match='expected exactly one row; received at least 2',
            ):
                await db.fetch_one('SELECT generate_series(1, 2)')

    asyncio.run(run())


def test_batch_prepared_and_listener_error_locations(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE diagnostic_batch (n int)')
            with pytest.raises(
                errors.EncodingError, match=r'parameter_sets\[1\]: \$1: .*whole number'
            ) as batch:
                await db.execute_many(
                    'INSERT INTO diagnostic_batch VALUES ($1)', [(1,), (1.5,)]
                )
            assert batch.value.batch_index == 1
            assert await db.fetch_all('SELECT n FROM diagnostic_batch') == []
            async with db.prepare('SELECT $value::integer') as prepared:
                with pytest.raises(
                    errors.EncodingError, match=r'\$value: .*no value'
                ) as missing:
                    await prepared.fetch_one({})
                assert missing.value.dispatch_state == 'not_sent'
                with pytest.raises(
                    errors.EncodingError, match='params must be a mapping'
                ) as style:
                    await prepared.fetch_one((1,))
                assert style.value.phase == 'bind'
                assert style.value.dispatch_state == 'not_sent'
                assert style.value.connection_invalidated is False
            with pytest.raises(ValueError, match=r'channels\[0\].*nonempty UTF-8'):
                async with db.listen('valid', ''):
                    pytest.fail('invalid channel was admitted')

    asyncio.run(run())


def test_row_annotations_do_not_hide_provider_failure(postgres: Postgres) -> None:
    from dataclasses import dataclass

    @dataclass
    class Broken:
        value: int + str  # pyright: ignore[reportInvalidTypeForm, reportOperatorIssue]

    async def run() -> None:
        async with postgres.connect() as db:
            with pytest.raises(TypeError, match='unsupported operand type'):
                await db.fetch_one('SELECT 1 AS value', row=Broken)

    asyncio.run(run())


def test_arrow_error_uses_record_batch_index(postgres: Postgres) -> None:
    from arro3.core import Array, DataType, RecordBatch

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE diagnostic_arrow (n int)')
            batch = RecordBatch.from_arrays(
                [Array([1] * 8192 + [1 << 40], type=DataType.int64())], names=['n']
            )
            with pytest.raises(
                errors.EncodingError, match=r'column "n".*batch index 8192'
            ) as caught:
                await db.copy_from_arrow('diagnostic_arrow', batch)
            assert caught.value.column_name == 'n'
            assert caught.value.dispatch_state == 'possibly_sent'
            assert await db.fetch_all('SELECT n FROM diagnostic_arrow') == []

    asyncio.run(run())
