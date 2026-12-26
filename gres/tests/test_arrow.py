"""Arrow batches retain the PostgreSQL projection and own their data after the session closes."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest
from arro3.core import DataType, RecordBatch, Table
from gres import EwkbGeometry

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from conftest import Postgres


def test_native_arrow_columns(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            async with db.stream_arrow(
                "SELECT i::int2 AS x, i::float4 AS x, CASE WHEN i=3 THEN NULL ELSE 'é'::text END AS name FROM generate_series(1,$1::int)i",
                (5,),
                fetch_size=2,
            ) as stream:
                assert stream.schema.names == ['x', 'x', 'name']
                assert (
                    stream.schema.field(0).type == DataType.int16()
                    and stream.schema.field(1).type == DataType.float32()
                )
                batches = [batch async for batch in stream]
            async with db.stream_arrow('SELECT FROM generate_series(1,4)') as zero:
                assert sum([batch.num_rows async for batch in zero]) == 4
            async with db.stream_arrow('SELECT true AS flag WHERE false') as empty:
                assert (
                    empty.schema.field(0).type == DataType.bool()
                    and [b async for b in empty] == []
                )
        assert all(isinstance(b, RecordBatch) for b in batches)
        assert [n for b in batches for n in b.column(0).to_pylist()] == [1, 2, 3, 4, 5]
        assert [v for b in batches for v in b.column(2).to_pylist()] == [
            'é',
            'é',
            None,
            'é',
            'é',
        ]

    asyncio.run(run())


def test_fetch_arrow_across_executors(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.pool(max_size=1) as pool:
            empty = await pool.fetch_arrow('SELECT true AS flag WHERE false')
            assert empty.num_rows == 0
            assert empty.schema.field(0).type == DataType.bool()
            async with pool.connection() as db:
                zero = await db.fetch_arrow('SELECT FROM generate_series(1,4)')
                assert zero.num_columns == 0
                assert zero.num_rows == 4
                async with db.transaction() as tx:
                    await tx.execute('CREATE TEMP TABLE fetched_arrow (value bigint)')
                    await tx.execute('INSERT INTO fetched_arrow VALUES (42), (NULL)')
                    nullable = await tx.fetch_arrow('SELECT value FROM fetched_arrow')
                    many = await tx.fetch_arrow(
                        'SELECT i::int AS i FROM generate_series(1,$1::int) i', (5000,)
                    )
            assert await pool.fetch_one('SELECT 1', row=tuple) == (1,)
        assert isinstance(many, Table)
        assert many.column('i').num_chunks > 1
        assert many.column('i').to_pylist() == list(range(1, 5001))
        assert nullable.column('value').to_pylist() == [42, None]

    asyncio.run(run())


def test_unrestricted_arrow_drains_multiple_batches_without_another_request(
    postgres: Postgres,
) -> None:
    from gres import Connection

    async def run() -> None:
        sent = 0

        def count(bytes_: int) -> None:
            nonlocal sent
            sent += bytes_

        async def forward(_tag: bytes, _body: bytes) -> tuple[bool, bool]:
            return True, True

        async with (
            postgres.intercept_port(forward, count_request_bytes=count) as port,
            Connection(
                host='127.0.0.1',
                port=port,
                sslmode='disable',
                user='gres_test',
                dbname='postgres',
                password=postgres.password,
            ) as db,
        ):
            async with db.stream_arrow(
                'SELECT i FROM generate_series(1,5000) i'
            ) as stream:
                # The server acknowledged Bind: all frontend bytes in that
                # request have reached it. Further pull reads must only drain.
                admitted = sent
                batches = [b async for b in stream]
            assert sent == admitted
            assert len(batches) > 1
            assert [v for b in batches for v in b.column(0).to_pylist()] == list(
                range(1, 5001)
            )
            assert await db.fetch_one('SELECT 1', row=tuple) == (1,)

    asyncio.run(run())


def test_copy_from_arrow_accepts_batch_iterables(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE copied(i int, s text)')
            async with db.stream_arrow(
                'SELECT g AS i, g::text AS s FROM generate_series(1, 5) g', fetch_size=2
            ) as stream:
                batches = [batch async for batch in stream]
            assert len(batches) > 1
            # A collected list and a lazy generator both stream batch by batch.
            await db.copy_from_arrow('copied', batches, columns=['i', 's'])
            await db.copy_from_arrow('copied', (b for b in batches), columns=['i', 's'])
            await db.copy_from_arrow('copied', [], columns=['i', 's'])
            assert await db.fetch_all(
                'SELECT i, count(*)::int FROM copied GROUP BY i ORDER BY i', row=tuple
            ) == [(i, 2) for i in range(1, 6)]
            with pytest.raises(TypeError, match='iterable or async iterable'):
                # A str is iterable but never a batch source; the call must fail at run time.
                await db.copy_from_arrow('copied', 'batches', columns=['i'])  # pyright: ignore[reportArgumentType]
            with pytest.raises(TypeError, match='iterable or async iterable'):
                await db.copy_from_arrow('copied', 'batches')  # pyright: ignore[reportArgumentType]

    asyncio.run(run())


def test_copy_from_arrow_writes_every_source_field_by_default(
    postgres: Postgres,
) -> None:
    from arro3.core import Table

    async def run() -> None:
        async with postgres.connect() as db, postgres.connect() as other:
            await db.execute('CREATE TEMP TABLE named(i int, s text, d int DEFAULT 7)')
            # Fields match table columns by name, so their order does not matter.
            async with other.stream_arrow(
                'SELECT g::text AS s, g AS i FROM generate_series(1, 4) g', fetch_size=2
            ) as stream:
                first = await anext(stream)
                assert (await db.copy_from_arrow('named', stream)).row_count == 2
            rest = [first]

            async def unadvertised() -> AsyncIterator[RecordBatch]:
                for batch in rest:
                    yield batch

            async def nothing() -> AsyncIterator[RecordBatch]:
                for batch in ():
                    yield batch

            # A batch, a C stream, lists and generators; the last three advertise no schema.
            for source in (
                first,
                Table.from_batches(rest),
                rest,
                (b for b in rest),
                unadvertised(),
            ):
                assert (await db.copy_from_arrow('named', source)).row_count == 2
            # An empty source without a schema names no columns and writes nothing.
            for empty in (list[RecordBatch](), iter(()), nothing()):
                assert (await db.copy_from_arrow('named', empty)).tag == 'COPY 0'
            assert await db.fetch_all(
                'SELECT i, count(*)::int, min(d) FROM named GROUP BY i ORDER BY i',
                row=tuple,
            ) == [(1, 5, 7), (2, 5, 7), (3, 1, 7), (4, 1, 7)]

    asyncio.run(run())


def test_arrow_inference_does_not_restart_the_async_source(postgres: Postgres) -> None:
    from arro3.core import Array

    class Batches:
        def __aiter__(self) -> AsyncIterator[RecordBatch]:
            self.index = 0
            return self

        async def __anext__(self) -> RecordBatch:
            if self.index == 2:
                raise StopAsyncIteration
            self.index += 1
            return RecordBatch.from_pydict({
                'n': Array([self.index], type=DataType.int32())
            })

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE inferred_batches(n int)')
            result = await db.copy_from_arrow('inferred_batches', Batches())
            assert await db.fetch_all(
                'SELECT n FROM inferred_batches ORDER BY n', row=tuple
            ) == [(1,), (2,)]
            assert result.row_count == 2

    asyncio.run(run())


def test_arrow_inference_does_not_restart_the_sync_source(postgres: Postgres) -> None:
    from arro3.core import Array

    class Batches:
        def __iter__(self) -> Iterator[RecordBatch]:
            self.index = 0
            return self

        def __next__(self) -> RecordBatch:
            if self.index == 2:
                raise StopIteration
            self.index += 1
            return RecordBatch.from_pydict({
                'n': Array([self.index], type=DataType.int32())
            })

    with postgres.sync_connect() as db:
        db.execute('CREATE TEMP TABLE inferred_batches(n int)')
        result = db.copy_from_arrow('inferred_batches', Batches())
        assert db.fetch_all('SELECT n FROM inferred_batches ORDER BY n', row=tuple) == [
            (1,),
            (2,),
        ]
        assert result.row_count == 2


def test_copy_from_arrow_rejects_zero_field_schema(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db, postgres.connect() as other:
            await db.execute('CREATE TEMP TABLE defaults(i int DEFAULT 7)')
            sql = 'SELECT FROM generate_series(1, 2)'
            table = await db.fetch_arrow(sql)
            assert table.num_rows == 2 and table.num_columns == 0
            batches = table.to_batches()

            async def unadvertised() -> AsyncIterator[RecordBatch]:
                for batch in batches:
                    yield batch

            async with other.stream_arrow(sql) as stream:
                for source in (table, batches[0], batches, unadvertised(), stream):
                    with pytest.raises(ValueError, match='at least one column'):
                        await db.copy_from_arrow('defaults', source)
                assert (await anext(stream)).num_rows == 2
            with pytest.raises(ValueError, match='at least one column'):
                await db.copy_from_arrow('defaults', table, columns=[])
            with pytest.raises(TypeError, match='missing Arrow column'):
                await db.copy_from_arrow('defaults', table, columns=['i'])
            assert await db.fetch_all('SELECT * FROM defaults') == []

    asyncio.run(run())


def test_sync_arrow_discovery_reserves_the_session(postgres: Postgres) -> None:
    import time

    from gres import errors

    with postgres.sync_connect() as db, db.transaction() as tx:
        tx.execute('CREATE TEMP TABLE inferred(i int DEFAULT 7)')
        empty_schema = tx.fetch_arrow('SELECT FROM generate_series(1, 2)')
        assert empty_schema.num_rows == 2 and empty_schema.num_columns == 0
        for source in (empty_schema, empty_schema.to_batches()):
            with pytest.raises(ValueError, match='at least one column'):
                tx.copy_from_arrow('inferred', source)

        class Empty:
            def __iter__(self) -> Iterator[RecordBatch]:
                time.sleep(0.05)
                return iter(())

        with pytest.raises(errors.TimeoutError) as timeout:
            tx.copy_from_arrow('inferred', Empty(), timeout=0.02)
        assert timeout.value.dispatch_state == 'not_sent'
        assert timeout.value.transaction_aborted is False

        class Reentrant:
            def __iter__(self) -> Iterator[RecordBatch]:
                tx.rollback()
                return iter(())

        with pytest.raises(errors.InterfaceError, match='in progress'):
            tx.copy_from_arrow('inferred', Reentrant())
        assert tx.copy_from_arrow('inferred', []).row_count == 0
        assert tx.fetch_all('SELECT * FROM inferred') == []


def test_copy_arrow_requires_explicit_column_names(postgres: Postgres) -> None:
    def unread() -> Iterator[RecordBatch]:
        pytest.fail('COPY consumed batches with rejected columns')
        yield from ()

    async def run() -> None:
        async with postgres.connect() as db:
            for columns in (iter(['id']), {'id': None}.keys(), 'id'):
                with pytest.raises(TypeError, match='columns must be a list or tuple'):
                    await db.copy_from_arrow('missing_table', unread(), columns=columns)  # pyright: ignore[reportArgumentType]

    asyncio.run(run())


@pytest.mark.parametrize(
    'stop', ['yield', 'return', 'raise', 'deadline', 'transaction']
)
def test_arrow_inference_cancellation_before_dispatch(
    postgres: Postgres, stop: str
) -> None:
    from arro3.core import Array
    from gres import errors

    async def run() -> None:
        waiting = asyncio.Event()
        batch = RecordBatch.from_arrays(
            [Array([1], type=DataType.int32())], names=['i']
        )

        async def batches() -> AsyncIterator[RecordBatch]:
            waiting.set()
            try:
                await asyncio.Future[None]()
            except asyncio.CancelledError:
                if stop == 'return':
                    return
                if stop == 'raise':
                    raise ValueError('producer cleanup failed') from None
                yield batch

        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE inferred(i int)')
            if stop == 'transaction':
                tx = db.transaction(timeout=0.2)
                async with asyncio.timeout(2):
                    with pytest.raises(errors.TimeoutError) as caught:
                        async with tx:
                            await tx.copy_from_arrow(
                                'inferred', batches(), timeout=None
                            )
                assert waiting.is_set()
                assert caught.value.dispatch_state == 'not_sent'
                assert caught.value.connection_invalidated is True
                assert tx.outcome == 'rolled_back'
                return
            if stop == 'deadline':
                async with asyncio.timeout(2):
                    with pytest.raises(errors.TimeoutError) as caught:
                        await db.copy_from_arrow('inferred', batches(), timeout=0.1)
                assert waiting.is_set()
                assert caught.value.dispatch_state == 'not_sent'
                assert caught.value.connection_invalidated is False
            else:
                task = asyncio.create_task(db.copy_from_arrow('inferred', batches()))
                await asyncio.wait_for(waiting.wait(), 2)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            assert await db.fetch_all('SELECT i FROM inferred') == []

    asyncio.run(run())


def test_arrow_discovery_reserves_the_destination_session(postgres: Postgres) -> None:
    from arro3.core import Array
    from gres import errors, scalar

    async def run() -> None:
        batch = RecordBatch.from_arrays(
            [Array([1], type=DataType.int32())], names=['i']
        )
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE inferred(i int)')
            async with db.transaction() as outer:
                async with outer.transaction() as inner:

                    async def rollback_savepoint() -> AsyncIterator[RecordBatch]:
                        await inner.rollback()
                        yield batch

                    with pytest.raises(errors.InterfaceError, match='in progress'):
                        await outer.copy_from_arrow('inferred', rollback_savepoint())
                    await inner.rollback()
                await outer.execute('INSERT INTO inferred VALUES (2)')

            async def rollback_session() -> AsyncIterator[RecordBatch]:
                await db.execute('ROLLBACK')
                yield batch

            await db.execute('BEGIN')
            with pytest.raises(errors.InterfaceError, match='in progress'):
                await db.copy_from_arrow('inferred', rollback_session())
            await db.execute('ROLLBACK')
            assert await db.fetch_all('SELECT i FROM inferred', row=scalar(int)) == [2]

            pulled = False

            async def source() -> AsyncIterator[RecordBatch]:
                nonlocal pulled
                pulled = True
                yield batch

            first = source()
            async with db.stream('SELECT 1'):
                with pytest.raises(errors.InterfaceError, match='in progress'):
                    await db.copy_from_arrow('inferred', first)
            assert not pulled
            assert (await db.copy_from_arrow('inferred', first)).row_count == 1

            tx = db.transaction()

            async def close_root() -> AsyncIterator[RecordBatch]:
                await tx.rollback()
                yield batch

            async def early_rollback() -> None:
                async with tx:
                    with pytest.raises(
                        errors.InterfaceError, match='in progress'
                    ) as caught:
                        await tx.copy_from_arrow('inferred', close_root())
                    assert caught.value.transaction_outcome is None
                    await tx.copy_from_arrow('inferred', close_root())

            with pytest.raises(errors.InterfaceError, match='in progress') as escaped:
                await early_rollback()
            assert escaped.value.transaction_outcome == tx.outcome == 'rolled_back'

    asyncio.run(run())


def test_arrow_discovery_timeout_belongs_to_the_current_operation(
    postgres: Postgres,
) -> None:
    from gres import errors

    async def batches() -> AsyncIterator[RecordBatch]:
        yield await asyncio.Future[RecordBatch]()

    async def run() -> None:
        async with postgres.connect() as db, db.transaction() as tx:
            await tx.execute('CREATE TEMP TABLE inferred(i int)')
            for timeout in (0, 0.05):
                with pytest.raises(errors.TimeoutError) as caught:
                    await tx.copy_from_arrow('inferred', batches(), timeout=timeout)
                assert caught.value.dispatch_state == 'not_sent'
                assert caught.value.transaction_aborted is False
                assert caught.value.transaction_outcome is None
            assert await tx.fetch_all('SELECT i FROM inferred') == []

    asyncio.run(run())


def test_arrow_inference_imports_each_foreign_batch_once(postgres: Postgres) -> None:
    from contextvars import ContextVar
    from threading import get_ident

    from arro3.core import Array, RecordBatchReader

    data = RecordBatch.from_arrays(
        [
            Array([99, 1, None, 2], type=DataType.int32()),
            Array(['skip', 'é', '', None], type=DataType.utf8()),
        ],
        names=['i', 's'],
    ).slice(1)
    context = ContextVar('infer_owner', default='caller')

    class SingleExport:
        exported = False

        def __arrow_c_array__(
            self, requested_schema: object = None
        ) -> tuple[object, object]:
            assert not self.exported, 'producer was exported twice'
            self.exported = True
            return data.__arrow_c_array__(requested_schema)

    async def cooperative() -> AsyncIterator[SingleExport]:
        yield SingleExport()

    def native() -> Iterator[SingleExport]:
        thread = get_ident()
        for _ in range(2):
            assert get_ident() == thread, 'schema inference changed producer threads'
            yield SingleExport()

    class AffineStream:
        def __arrow_c_stream__(self, requested_schema: object = None) -> object:
            thread = get_ident()
            context.set('opened')

            def batches() -> Iterator[RecordBatch]:
                assert get_ident() == thread and context.get() == 'opened'
                yield data

            return RecordBatchReader.from_batches(
                data.schema, batches()
            ).__arrow_c_stream__(requested_schema)

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE inferred(i int, s text)')
            for source, repeats in (
                (cooperative(), 1),
                (SingleExport(), 1),
                (native(), 2),
                (AffineStream(), 1),
            ):
                assert (
                    await db.copy_from_arrow('inferred', source)
                ).row_count == 3 * repeats
            assert await db.fetch_all(
                'SELECT i, s, count(*) FROM inferred GROUP BY i, s ORDER BY i',
                row=tuple,
            ) == [(1, 'é', 5), (2, None, 5), (None, '', 5)]

    asyncio.run(run())


def test_copy_fixed_width_columns(postgres: Postgres) -> None:
    from gres import errors

    pa = pytest.importorskip('pyarrow')

    async def run() -> None:
        # Sliced arrays keep their offsets and validity; text and widened storage share the row.
        batch = pa.record_batch({
            's': pa.array([9, -2, None, 32767], type=pa.int16()),
            'i': pa.array([9, None, -(2**31), 7], type=pa.int32()),
            'b': pa.array([9, 2**62, -1, None], type=pa.int64()),
            'r': pa.array([9, 1.5, None, -0.0], type=pa.float32()),
            'd': pa.array([9, None, 1e300, float('inf')], type=pa.float64()),
            't': pa.array(['x', 'é', None, ''], type=pa.string()),
            'w': pa.array([9, 5, None, -6], type=pa.int32()),
        }).slice(1)
        columns = ['s', 'i', 'b', 'r', 'd', 't', 'w']
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE fixed(s int2, i int4, b int8, r float4, d float8, t text, w int8)'
            )
            await db.copy_from_arrow('fixed', batch, columns=columns)
            assert await db.fetch_all(
                'SELECT * FROM fixed ORDER BY ctid', row=tuple
            ) == [
                (-2, None, 2**62, 1.5, None, 'é', 5),
                (None, -(2**31), -1, None, 1e300, None, None),
                (32767, 7, None, -0.0, float('inf'), '', -6),
            ]
        async with postgres.connect(max_value_bytes=4) as limited:
            await limited.execute('CREATE TEMP TABLE narrow(i int4, b int8)')
            await limited.copy_from_arrow('narrow', batch.select(['i']), columns=['i'])
            with pytest.raises(errors.EncodingError, match='max_value_bytes'):
                await limited.copy_from_arrow(
                    'narrow', batch.select(['b']), columns=['b']
                )
            assert await limited.fetch_one(
                'SELECT count(*)::int4, count(b)::int4 FROM narrow', row=tuple
            ) == (3, 0)

    asyncio.run(run())


@pytest.mark.parametrize('consumer', ['pyarrow', 'polars', 'pandas', 'duckdb'])
def test_dataframe_copy_after_disconnect(postgres: Postgres, consumer: str) -> None:
    from decimal import Decimal

    from arro3.core import Table

    lib = pytest.importorskip(consumer)

    async def run() -> None:
        async with (
            postgres.connect() as source,
            source.stream_arrow(
                'SELECT * FROM (VALUES (0, 0::bigint, 0.00::numeric(12,2)), (1, NULL, 0.01), (2, 9007199254740993, NULL)) AS t(id, n, amount) ORDER BY id'
            ) as stream,
        ):
            batch = (await anext(stream)).slice(1, 2)
        async with postgres.connect() as dest:
            await dest.execute(
                'CREATE TEMP TABLE imported(id integer, n bigint, amount numeric(12,2))'
            )

            async def restore(data: Any) -> None:
                result = await dest.copy_from_arrow(
                    'imported', data, columns=['id', 'n', 'amount']
                )
                assert result.row_count == 2

            if consumer == 'polars':
                await restore(lib.DataFrame(batch))
            elif consumer == 'duckdb':
                with lib.connect(config={'threads': 1}) as db:
                    db.register('incoming', Table.from_batches([batch]))
                    await restore(db.sql('SELECT * FROM incoming ORDER BY id'))
            elif consumer == 'pandas':
                pa = pytest.importorskip('pyarrow')
                frame = pa.record_batch(batch).to_pandas(types_mapper=lib.ArrowDtype)
                await restore(pa.Table.from_pandas(frame, preserve_index=False))
            else:
                await restore(lib.record_batch(batch))
            assert await dest.fetch_all(
                'SELECT id,n,amount FROM imported ORDER BY id', row=tuple
            ) == [(1, None, Decimal('0.01')), (2, 9007199254740993, None)]

    asyncio.run(run())


def test_array_slice_preserves_postgres_subscripts(postgres: Postgres) -> None:
    from arro3.core import struct_array, struct_field
    from gres import errors, scalar

    async def run() -> None:
        async with (
            postgres.connect() as source,
            source.stream_arrow(
                "SELECT id, a FROM (VALUES (0, ARRAY[99]), (1, NULL), (2, '{}'::int[]), "
                "(3, ARRAY[NULL::int]), (4, '[0:1][-3:-2]={{11,NULL},{37,42}}'::int[])) t(id,a) ORDER BY id"
            ) as stream,
        ):
            batch = await anext(stream)
        selected = batch.slice(1, 4)
        assert selected.column(1).to_pylist() == [
            None,
            {'values': [], 'dimensions': [], 'lower_bounds': []},
            {'values': [None], 'dimensions': [1], 'lower_bounds': [1]},
            {
                'values': [11, None, 37, 42],
                'dimensions': [2, 2],
                'lower_bounds': [0, -3],
            },
        ]
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE restored(id int PRIMARY KEY, a int[])')
            assert (
                await db.copy_from_arrow('restored', selected, columns=['id', 'a'])
            ).row_count == 4
            assert await db.fetch_all(
                'SELECT a::text FROM restored ORDER BY id', row=tuple
            ) == [
                (None,),
                ('{}',),
                ('{NULL}',),
                ('[0:1][-3:-2]={{11,NULL},{37,42}}',),
            ]
            assert (
                await db.fetch_one(
                    'SELECT a[1][-2] FROM restored WHERE id=4', row=scalar(int)
                )
                == 42
            )

            await db.execute('TRUNCATE restored')
            # A later batch uses the grid shape (four cells) for a single-element value.
            column = selected.column(1)
            children = [
                struct_field(column, axis).slice(row, 1)
                for axis, row in ((0, 2), (1, 3), (2, 3))
            ]
            broken = RecordBatch.from_arrays(
                [
                    selected.column(0).slice(0, 1),
                    struct_array(children, fields=column.type.fields or []),
                ],
                names=['id', 'a'],
            )

            async def batches() -> AsyncIterator[RecordBatch]:
                yield selected
                yield broken

            with pytest.raises(errors.EncodingError, match='dimensions do not match'):
                await db.copy_from_arrow('restored', batches(), columns=['id', 'a'])
            assert (
                await db.fetch_one('SELECT count(*) FROM restored', row=scalar(int))
                == 0
            )

    asyncio.run(run())


def test_requested_arrow_list_rank_and_bounds(postgres: Postgres) -> None:
    from gres import errors, scalar

    async def run() -> None:
        matrix = DataType.large_list(DataType.list(DataType.int32()))
        async with postgres.connect() as db, db.transaction() as tx:
            async with tx.stream_arrow(
                "SELECT g FROM (VALUES(1, ARRAY[[1,NULL],[3,4]]), (2, '{}'::int[]), (3, NULL)) t(i,g) ORDER BY i",
                schema={'g': matrix},
            ) as stream:
                batch = await anext(stream)
                assert batch.field(0).type == matrix and batch.column(
                    0
                ).to_pylist() == [[[1, None], [3, 4]], [], None]
            for array, message in (
                ('[0:1][1:2]={{1,2},{3,4}}', 'lower bounds'),
                ('{1,2}', 'rank'),
            ):
                async with tx.stream_arrow(
                    'SELECT $1::text::int[] AS g', (array,), schema={'g': matrix}
                ) as stream:
                    with pytest.raises(errors.DecodingError, match=message):
                        await anext(stream)
            assert await tx.fetch_one('SELECT 42', row=scalar(int)) == 42

    asyncio.run(run())


def test_copy_rectangular_list_arrays(postgres: Postgres) -> None:
    from gres import errors

    pa = pytest.importorskip('pyarrow')

    async def run() -> None:
        dtype = pa.large_list(pa.list_(pa.int32()))
        values = pa.array([[[99]], [[1, None], [3, 4]], [], None], type=dtype)
        good = pa.record_batch({'v': values.slice(1)})
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE list_input(v int[])')
            await db.copy_from_arrow('list_input', good, columns=['v'])
            assert await db.fetch_all(
                'SELECT array_dims(v), v FROM list_input ORDER BY ctid', row=tuple
            ) == [('[1:2][1:2]', [[1, None], [3, 4]]), (None, []), (None, None)]

            async def batches(bad: object) -> AsyncIterator[Any]:
                yield good
                yield pa.record_batch({'v': pa.array([bad], type=dtype)})

            for bad in ([[1], [2, 3]], [None, [2]]):
                with pytest.raises(errors.EncodingError, match='sublist'):
                    await db.copy_from_arrow('list_input', batches(bad), columns=['v'])
                assert await db.fetch_one(
                    'SELECT count(*) FROM list_input', row=tuple
                ) == (3,)

    asyncio.run(run())


def test_numeric_precision_through_rows_arrow_and_copy(postgres: Postgres) -> None:
    from decimal import Decimal, localcontext

    from gres import Literal, errors, scalar

    big = Decimal('9007199254740993123456789.1200')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE decimal_source(a numeric(30,4), b numeric(2,-2), c numeric(2,4), d numeric)'
            )
            await db.execute(
                'INSERT INTO decimal_source VALUES ($1, 1234, 0.0012, $2)',
                (big, 10**55 + 1),
            )
            await db.execute('INSERT INTO decimal_source VALUES (NULL,NULL,NULL,NULL)')
            with localcontext() as context:
                context.prec = 3
                value = await db.fetch_one(
                    'SELECT $1::numeric', (big,), row=scalar(Decimal)
                )
                assert value.as_tuple() == big.as_tuple()
                assert (
                    await db.fetch_one(
                        'SELECT $v', {'v': Literal(big)}, row=scalar(Decimal)
                    )
                    == big
                )
            sql = 'SELECT a,b,c,d FROM decimal_source ORDER BY a NULLS LAST'
            async with db.stream_arrow(sql) as stream:
                assert [stream.schema.field(i).type for i in range(4)] == [
                    DataType.decimal128(30, 4),
                    DataType.decimal128(4, 0),
                    DataType.decimal128(4, 4),
                    DataType.large_string(),
                ]
                batch = await anext(stream)
            await db.execute('CREATE TEMP TABLE decimal_copy (LIKE decimal_source)')
            assert (
                await db.copy_from_arrow(
                    'decimal_copy', batch, columns=batch.schema.names
                )
            ).row_count == 2
            rows = await db.fetch_all(
                'SELECT a,b,c,d FROM decimal_copy ORDER BY a NULLS LAST',
                row=tuple[Decimal | None, ...],
            )
            assert rows == [
                (big, Decimal(1200), Decimal('0.0012'), Decimal(10**55 + 1)),
                (None, None, None, None),
            ]
            assert rows[0][0] is not None
            assert rows[0][0].as_tuple() == big.as_tuple()
            async with db.stream_arrow(
                sql, schema={'d': DataType.decimal256(60, 0)}
            ) as stream:
                wide = await anext(stream)
            await db.copy_from_arrow('decimal_copy', wide, columns=wide.schema.names)
            assert await db.fetch_one(
                'SELECT max(d) FROM decimal_copy', row=scalar(Decimal)
            ) == Decimal(10**55 + 1)
            await db.execute("INSERT INTO decimal_source(a) VALUES ('NaN')")
            async with db.stream_arrow(
                'SELECT a FROM decimal_source', schema={'a': DataType.large_string()}
            ) as stream:
                assert 'NaN' in (await anext(stream)).column(0).to_pylist()
            async with db.transaction() as tx:
                async with tx.stream_arrow(
                    "SELECT 'NaN'::numeric(8,2) AS n", fetch_size=1
                ) as stream:
                    with pytest.raises(errors.DecodingError):
                        await anext(stream)
                assert (
                    await tx.fetch_one(
                        'SELECT count(*) FROM decimal_copy', row=scalar(int)
                    )
                    == 4
                )

    asyncio.run(run())


def test_numeric_arrays_keep_scale_through_binary_fields(postgres: Postgres) -> None:
    from decimal import Decimal

    from gres import Array, Decoding

    spellings = [
        '-9007199254740993.1200',
        '0.00000000012300',
        '100000000',
        '0.000',
        'Infinity',
        '-Infinity',
        'NaN',
    ]
    source = Array([*(Decimal(text) for text in spellings), None], lower_bounds=(-2,))

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE ledger(a numeric[], fixed numeric(12,4)[])'
            )
            await db.execute(
                'INSERT INTO ledger VALUES ($1, ARRAY[12.3400,NULL])', (source,)
            )
            async with db.stream_arrow('SELECT * FROM ledger') as stream:
                batch = await anext(stream)
            assert batch.column(0).to_pylist()[0]['values'] == [*spellings, None]
            assert batch.column(1).to_pylist()[0]['values'] == [
                Decimal('12.3400'),
                None,
            ]
            await db.execute('TRUNCATE ledger')
            await db.copy_from_arrow('ledger', batch, columns=['a', 'fixed'])
            a, fixed = await db.fetch_one(
                'SELECT * FROM ledger',
                row=tuple[Array[Decimal | None], Array[Decimal | None]],
                decoding=Decoding(arrays='exact'),
            )
            assert a.lower_bounds == (-2,) and a.values[-1] is None
            assert [v.as_tuple() if v is not None else None for v in a.values[:-1]] == [
                Decimal(s).as_tuple() for s in spellings
            ]
            assert fixed.values[0] is not None
            assert fixed.values[0].as_tuple() == Decimal('12.3400').as_tuple()

    asyncio.run(run())


def test_domain_array_elements_keep_identity_and_constraints(
    postgres: Postgres,
) -> None:
    from decimal import Decimal

    from gres import Array, Decoding, Literal, errors

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE DOMAIN pg_temp.amount AS numeric(5,2) CHECK (VALUE>=0); CREATE DOMAIN pg_temp.price AS pg_temp.amount; CREATE DOMAIN pg_temp.prices AS pg_temp.price[] CHECK (array_lower(VALUE,1)=0); CREATE TEMP TABLE accounts(q pg_temp.prices)'
            )
            a = Array([Decimal('1.23'), None], lower_bounds=(0,))
            await db.execute('INSERT INTO accounts VALUES ($1)', (a,))
            assert await db.fetch_one(
                'SELECT $v',
                {'v': Literal(a, type='pg_temp.prices')},
                row=tuple,
                decoding=Decoding(arrays='exact'),
            ) == (a,)
            async with db.stream_arrow('SELECT q FROM accounts') as stream:
                batch = await anext(stream)
            fields = batch.field(0).type.fields
            assert fields is not None
            item = fields[0].type.value_field
            assert item is not None and item.type == DataType.decimal128(5, 2)
            assert item.metadata[b'gres.domain.name'] == b'price' and item.metadata[
                b'gres.domain.schema'
            ].startswith(b'pg_temp_')
            # Identical physical decimal storage is not permission to relabel a domain.
            fake = item.with_metadata(
                dict(item.metadata) | {b'gres.domain.name': b'other'}
            )
            relabelled = DataType.struct([
                fields[0].with_type(DataType.large_list(fake)),
                *fields[1:],
            ])
            with pytest.raises(errors.QueryShapeError, match='metadata'):
                async with db.stream_arrow(
                    'INSERT INTO accounts SELECT q FROM accounts RETURNING q',
                    schema={'q': relabelled},
                ):
                    pytest.fail('relabelled domain admitted')
            assert await db.fetch_one('SELECT count(*) FROM accounts', row=tuple) == (
                1,
            )
            await db.execute('TRUNCATE accounts')
            await db.copy_from_arrow('accounts', batch, columns=['q'])
            await db.copy_from_rows('accounts', [(a,)], columns=['q'])
            assert await db.fetch_all(
                'SELECT q FROM accounts', row=tuple, decoding=Decoding(arrays='exact')
            ) == [(a,), (a,)]
            for invalid in (Array([-2], lower_bounds=(0,)), Array([2])):
                with pytest.raises(errors.ServerError) as violation:
                    await db.execute('INSERT INTO accounts VALUES ($1)', (invalid,))
                assert violation.value.sqlstate == '23514'
            assert await db.fetch_one('SELECT count(*) FROM accounts', row=tuple) == (
                2,
            )

    asyncio.run(run())


def test_enum_and_domain_values_share_native_storage(postgres: Postgres) -> None:
    from decimal import Decimal

    from gres import Decoding, errors

    async def run() -> None:
        async with postgres.connect(decoding=Decoding(unknown='error')) as db:
            await db.execute(
                "CREATE TYPE pg_temp.status AS ENUM ('open','done'); CREATE DOMAIN pg_temp.charge AS numeric(7,2) CHECK (VALUE>=0); CREATE DOMAIN pg_temp.pending AS pg_temp.status CHECK (VALUE<>'done'); CREATE TEMP TABLE jobs(s pg_temp.pending, states pg_temp.status[], fee pg_temp.charge)"
            )
            expected = ('open', ['open', None, 'done'], Decimal('123.40'))
            await db.execute('INSERT INTO jobs VALUES ($1,$2,$3)', expected)
            async with db.stream_arrow('SELECT * FROM jobs') as stream:
                batch = await anext(stream)
                assert batch.field(0).type == DataType.large_string()
            await db.execute('TRUNCATE jobs')
            await db.copy_from_arrow('jobs', batch, columns=batch.schema.names)
            await db.copy_from_rows('jobs', [expected], columns=batch.schema.names)
            assert await db.fetch_all('SELECT * FROM jobs', row=tuple) == [
                expected,
                expected,
            ]
            await db.execute("ALTER TYPE pg_temp.status ADD VALUE 'ready'")
            assert await db.fetch_one(
                'SELECT $1::pg_temp.status', ('ready',), row=tuple
            ) == ('ready',)
            with pytest.raises(errors.ServerError) as constraint:
                await db.execute('INSERT INTO jobs(s) VALUES ($1)', ('done',))
            assert constraint.value.sqlstate == '23514'

    asyncio.run(run())


def test_dense_vector_storage_owns_its_values() -> None:
    import struct
    from array import array

    from gres import HalfVector, Vector

    source = array('d', [1.25, 2.0, -3.0, 4.0])
    vec = Vector(memoryview(source)[::-2])
    source[3] = 22
    assert list(vec) == [4.0, 2.0]
    half = HalfVector(v for v in [1.0003, 2.0, -3.0])
    assert list(half[::-1]) == [-3.0, 2.0, 1.0]
    view = memoryview(half[::-1])
    del half
    assert (view.readonly, view.format, view.shape, view.strides) == (
        True,
        'e',
        (3,),
        (2,),
    )
    assert struct.unpack('=3e', view.tobytes()) == (-3.0, 2.0, 1.0)
    assert len(vec[:0]) == 0 and vec[-1] == 2.0
    with pytest.raises(ValueError, match='finite'):
        HalfVector([65536.0])
    with pytest.raises(TypeError, match='raw bytes'):
        Vector(b'ab')


def test_builtin_geometric_values(postgres: Postgres) -> None:
    import math

    from gres import (
        Literal,
        PgBox,
        PgCircle,
        PgLine,
        PgLineSegment,
        PgPath,
        PgPoint,
        PgPolygon,
    )

    with pytest.raises(ValueError, match='line coefficients'):
        PgLine(-1e-6, 1e-6, 42.0)
    borderline = PgLine(math.nextafter(1e-6, math.inf), 0.0, 42.0)
    a, b = PgPoint(1, 4), PgPoint(-2, 3)
    values = (
        a,
        PgLine(1, -2, 3),
        PgLineSegment(b, a),
        PgBox((1, 3), (-2, 4)),
        PgPath([b, a, b]),
        PgPolygon([b]),
        PgCircle(a, 2.5),
    )
    names = ['p', 'ln', 's', 'b', 'path', 'poly', 'c']

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE shapes(p point,ln line,s lseg,b box,path path,poly polygon,c circle)'
            )
            await db.copy_from_rows(
                'shapes', [values, (None,) * len(values)], columns=names
            )
            assert await db.fetch_one(
                'SELECT $1::pg_catalog.line', (borderline,), row=tuple
            ) == (borderline,)
            server = await db.fetch_one(
                "SELECT '(1,4)'::point,'{1,-2,3}'::line,'[(-2,3),(1,4)]'::lseg,'(1,4),(-2,3)'::box,'[(-2,3),(1,4),(-2,3)]'::path,'((-2,3))'::polygon,'<(1,4),2.5>'::circle",
                row=tuple,
            )
            assert server == values
            assert (
                await db.fetch_one(
                    'SELECT $1,$2,$3,$4,$5,$6,$7',
                    tuple(Literal(v) for v in values),
                    row=tuple,
                )
                == values
            )
            async with db.stream_arrow('SELECT * FROM shapes ORDER BY ctid') as stream:
                batch = await anext(stream)
            assert batch.column(3).to_pylist() == [
                {'lower': {'x': -2.0, 'y': 3.0}, 'upper': {'x': 1.0, 'y': 4.0}},
                None,
            ]
            assert batch.column(4).to_pylist()[0] == {
                'points': [
                    {'x': -2.0, 'y': 3.0},
                    {'x': 1.0, 'y': 4.0},
                    {'x': -2.0, 'y': 3.0},
                ],
                'closed': False,
            }
            assert batch.field(6).metadata[b'gres.geometric.type'] == b'circle'
            await db.copy_from_arrow('shapes', batch, columns=names)
            assert await db.fetch_all(
                'SELECT * FROM shapes ORDER BY ctid OFFSET 2', row=tuple
            ) == [values, (None,) * len(values)]
            await db.execute(
                'CREATE TYPE pg_temp.hitshape AS (query tsquery, stored shapes)'
            )
            (hit,) = await db.fetch_one(
                "SELECT ROW('x'::tsquery,shapes)::pg_temp.hitshape FROM shapes ORDER BY ctid LIMIT 1",
                row=tuple[dict[str, Any]],
            )
            assert tuple(hit['stored'].values()) == values
            assert await db.fetch_one(
                'SELECT $1::path[], $2::polygon',
                ([PgPath([a], closed=True), None], values[5]),
                row=tuple,
            ) == ([PgPath([a], closed=True), None], values[5])

    asyncio.run(run())


def test_pgvector_dense_rows_and_arrow(postgres: Postgres) -> None:
    import struct

    from gres import HalfVector, Literal, Vector

    async def run() -> None:
        async with postgres.connect() as db:
            await postgres.install_pgvector(db)
            await db.execute(
                'CREATE TEMP TABLE vectors(f embedding.vector(3), h embedding.halfvec)'
            )
            v = Vector([1, 2, -3])
            h = HalfVector([4.5, -1])
            assert await db.fetch_one(
                'SELECT embedding.vector_send($v), embedding.halfvec_send($h), $lit, $inferred, $half',
                {
                    'v': v,
                    'h': h,
                    'lit': Literal(v, type='embedding.vector'),
                    'inferred': Literal(v),
                    'half': Literal(h),
                },
                row=tuple,
            ) == (
                struct.pack('!hh3f', 3, 0, 1, 2, -3),
                struct.pack('!hh2e', 2, 0, 4.5, -1),
                v,
                v,
                h,
            )
            await db.copy_from_rows(
                'vectors',
                [(Vector([9, 9, 9]), None), (v, h), (None, None)],
                columns=['f', 'h'],
            )
            async with db.stream_arrow(
                'SELECT f,h FROM vectors ORDER BY ctid'
            ) as stream:
                batch = await anext(stream)
            assert (
                batch.field(0).type.list_size == 3
                and batch.field(0).type.value_type == DataType.float32()
            )
            assert batch.field(1).type.value_type == DataType.float16()
            wide = DataType.large_list(DataType.float32())
            async with db.stream_arrow(
                'SELECT h FROM vectors ORDER BY ctid', schema={'h': wide}
            ) as stream:
                widened = await anext(stream)
            assert widened.field(0).type == wide and widened.column(0).to_pylist() == [
                None,
                [4.5, -1.0],
                None,
            ]
            await db.copy_from_arrow('vectors', batch.slice(1), columns=['f', 'h'])
            assert await db.fetch_all(
                'SELECT f,h FROM vectors ORDER BY ctid OFFSET 3', row=tuple
            ) == [(v, h), (None, None)]
        assert list(v[::-1]) == [-3, 2, 1]

    asyncio.run(run())


def test_sparse_vector_round_trip(postgres: Postgres) -> None:
    from gres import Literal, SparseVector

    dimensions = 1_000_000
    sparse = SparseVector(
        [dimensions - 1, 0, 5], [-2.5, 1.0, 0.0], dimensions=dimensions
    )
    zero = SparseVector({}, dimensions=dimensions)
    assert sparse.indices.tolist() == [
        0,
        dimensions - 1,
    ] and sparse.values.tolist() == [1.0, -2.5]
    assert sparse.indices.readonly and sparse.values.readonly
    with pytest.raises(ValueError, match='duplicate'):
        SparseVector([7, 7], [0.0, 1.0], dimensions=dimensions)

    async def run() -> None:
        async with postgres.connect() as db:
            await postgres.install_pgvector(db)
            await db.execute('CREATE TEMP TABLE sparse_points(v embedding.sparsevec)')
            assert await db.fetch_one(
                'SELECT $v::embedding.sparsevec::text, $z::embedding.sparsevec::text, $lit',
                {
                    'v': sparse,
                    'z': zero,
                    'lit': Literal(sparse),
                },
                row=tuple,
            ) == ('{1:1,1000000:-2.5}/1000000', '{}/1000000', sparse)
            await db.copy_from_rows(
                'sparse_points', [(None,), (sparse,), (zero,), (None,)], columns=['v']
            )
            async with db.stream_arrow(
                'SELECT v FROM sparse_points ORDER BY ctid'
            ) as stream:
                batch = await anext(stream)
            assert batch.column(0).to_pylist() == [
                None,
                {
                    'dimensions': dimensions,
                    'indices': [0, dimensions - 1],
                    'values': [1.0, -2.5],
                },
                {'dimensions': dimensions, 'indices': [], 'values': []},
                None,
            ]
            await db.copy_from_arrow('sparse_points', batch.slice(1), columns=['v'])
            assert await db.fetch_all(
                'SELECT v FROM sparse_points ORDER BY ctid OFFSET 4', row=tuple
            ) == [(sparse,), (zero,), (None,)]

    asyncio.run(run())


def test_pgvector_independent_arrow_import(postgres: Postgres) -> None:
    from gres import HalfVector, SparseVector, errors

    pa = pytest.importorskip('pyarrow')

    # Different offset widths and origins; hidden entries are not part of this vector.
    def batch(last: int):
        indices = pa.array([[7], [6], [1, last]], type=pa.list_(pa.int32())).slice(2)
        values = pa.array(
            [[9, 8, 7], [0.5, -3.5]], type=pa.large_list(pa.float32())
        ).slice(1)
        sparse = pa.StructArray.from_arrays(
            [pa.array([10], type=pa.int32()), indices, values],
            names=['dimensions', 'indices', 'values'],
        )
        dense = pa.array([[5, 3], [1.5, -2]], type=pa.list_(pa.float32(), 2)).slice(1)
        return pa.record_batch([sparse, dense], names=['s', 'h'])

    async def run() -> None:
        async with postgres.connect() as db:
            await postgres.install_pgvector(db)
            await db.execute(
                'CREATE TEMP TABLE embeddings(s embedding.sparsevec); CREATE DOMAIN pg_temp.pair AS embedding.halfvec(2); ALTER TABLE embeddings ADD COLUMN h pg_temp.pair'
            )
            await db.copy_from_arrow('embeddings', batch(0), columns=['s', 'h'])
            assert await db.fetch_one('SELECT s,h FROM embeddings', row=tuple) == (
                SparseVector({0: -3.5, 1: 0.5}, dimensions=10),
                HalfVector([1.5, -2]),
            )
            async with db.stream_arrow('SELECT h FROM embeddings') as stream:
                dense = (await anext(stream)).field(0)
                assert (
                    dense.type.list_size == 2
                    and dense.type.value_type == DataType.float16()
                )

            async def batches():
                yield batch(2)
                yield batch(1)

            with pytest.raises(
                errors.EncodingError, match='duplicate sparse vector index'
            ):
                await db.copy_from_arrow('embeddings', batches(), columns=['s', 'h'])
            assert await db.fetch_one('SELECT count(*) FROM embeddings', row=tuple) == (
                1,
            )

    asyncio.run(run())


def test_relocated_hstore_and_arrow_maps(postgres: Postgres) -> None:
    from gres import Array, Decoding, Identifier, Literal, PgValue

    async def run() -> None:
        await postgres.create_opaque_text_type(
            Identifier('public', 'hstore'), binary_input=False
        )
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS tags_ext; CREATE EXTENSION IF NOT EXISTS hstore SCHEMA tags_ext; CREATE DOMAIN tags AS tags_ext.hstore; CREATE TYPE pg_temp.labels AS (marker public.hstore,sets tags[]); CREATE TEMP TABLE tag_sets(v tags)'
            )
            label = {'é,"\\': '', 'unset': None, 'literal': 'NULL'}
            assert await db.fetch_one(
                "SELECT tags_ext.defined($v::tags,'unset'),tags_ext.exist($v,'unset'),tags_ext.fetchval($v,'literal'), $v, $h, $shadow::public.hstore",
                {
                    'v': label,
                    'h': Literal(label, type='tags_ext.hstore'),
                    'shadow': PgValue('ordinary', type=Identifier('public', 'hstore')),
                },
                row=tuple,
            ) == (
                False,
                True,
                'NULL',
                label,
                label,
                PgValue('ordinary', type=Identifier('public', 'hstore')),
            )
            sets = Array([None, {}, label], lower_bounds=(-1,))
            nested = {'marker': None, 'sets': sets}
            assert await db.fetch_one(
                'SELECT $1::pg_temp.labels',
                (nested,),
                row=tuple,
                decoding=Decoding(arrays='exact'),
            ) == (nested,)
            await db.copy_from_rows(
                'tag_sets', [(None,), ({},), (label,)], columns=['v']
            )
            async with db.stream_arrow(
                'SELECT v FROM tag_sets ORDER BY ctid'
            ) as stream:
                batch = await anext(stream)
            await db.copy_from_arrow('tag_sets', batch, columns=['v'])
            assert (
                await db.fetch_all('SELECT v FROM tag_sets ORDER BY ctid', row=tuple)
                == [(None,), ({},), (label,)] * 2
            )

    try:
        asyncio.run(run())
    finally:
        asyncio.run(postgres.drop_hstore())


def test_hstore_import_slices_and_duplicate_keys(postgres: Postgres) -> None:
    from gres import errors

    pa = pytest.importorskip('pyarrow')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS tags_ext; CREATE EXTENSION IF NOT EXISTS hstore SCHEMA tags_ext; CREATE TEMP TABLE imports(v tags_ext.hstore)'
            )
            dtype = pa.map_(pa.large_string(), pa.string())
            large = 'é' * 160000
            data = pa.record_batch(
                [
                    pa.array(
                        [
                            [('hidden', 'ignore')],
                            [('large', large), ('null', None)],
                            [],
                            None,
                        ],
                        type=dtype,
                    )
                ],
                names=['v'],
            ).slice(1)
            await db.copy_from_arrow('imports', data, columns=['v'])
            assert await db.fetch_all(
                "SELECT octet_length(tags_ext.fetchval(v,'large')),tags_ext.exist(v,'null'),v IS NULL FROM imports ORDER BY ctid",
                row=tuple,
            ) == [(320000, True, False), (None, False, False), (None, None, True)]
            bad = pa.record_batch(
                [pa.array([[('a', 'one'), ('a', 'two')]], type=dtype)], names=['v']
            )

            async def batches():
                yield data
                yield bad

            with pytest.raises(errors.EncodingError, match='duplicate hstore key'):
                await db.copy_from_arrow('imports', batches(), columns=['v'])
            assert await db.fetch_one('SELECT count(*) FROM imports', row=tuple) == (3,)

    try:
        asyncio.run(run())
    finally:
        asyncio.run(postgres.drop_hstore())


def test_postgres_catalog_vectors(postgres: Postgres) -> None:
    from gres import Literal

    async def run() -> None:
        async with postgres.connect() as db:
            signed = (-32768, 0, 32767)
            ids = (0, 4294967295)
            assert await db.fetch_one(
                'SELECT $s::int2vector, $o::oidvector, $e::oidvector,$v',
                {'s': signed, 'o': ids, 'e': (), 'v': Literal(ids, type='oidvector')},
                row=tuple,
            ) == (signed, ids, (), ids)
            from gres import Array

            vectors = Array([(), ids, None])
            await db.execute(
                'CREATE TYPE pg_temp.lookup AS (a oidvector[],s int2vector)'
            )
            packed = {'a': vectors, 's': ()}
            assert await db.fetch_one(
                'SELECT $1::oidvector[], $2::pg_temp.lookup',
                (vectors, packed),
                row=tuple,
            ) == ([(), ids, None], {'a': [(), ids, None], 's': ()})
            await db.execute(
                'CREATE TEMP TABLE catalog_inputs(s int2vector,o oidvector)'
            )
            async with db.stream_arrow(
                "SELECT '-32768 0 32767'::int2vector AS s,'0 4294967295'::oidvector AS o UNION ALL SELECT NULL,NULL UNION ALL SELECT '', ''"
            ) as stream:
                batch = await anext(stream)
            assert batch.column(0).to_pylist() == [list(signed), None, []]
            assert batch.column(1).to_pylist() == [list(ids), None, []]
            await db.copy_from_arrow(
                'catalog_inputs', batch.slice(0, 2), columns=['s', 'o']
            )
            assert await db.fetch_all(
                'SELECT s,o FROM catalog_inputs ORDER BY s NULLS LAST', row=tuple
            ) == [(signed, ids), (None, None)]

    asyncio.run(run())


def test_physical_tuple_identifiers(postgres: Postgres) -> None:
    from gres import Array, Literal

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE locations(v tid); INSERT INTO locations VALUES (NULL)'
            )
            (location,) = await db.fetch_one('SELECT ctid FROM locations', row=tuple)
            assert await db.fetch_one(
                'SELECT count(*) FROM locations WHERE ctid=$1', (location,), row=tuple
            ) == (1,)
            high = (4294967295, 65535)
            assert await db.fetch_one(
                'SELECT $p::tid::text, $lit, $items::tid[]',
                {
                    'p': high,
                    'lit': Literal(high, type='tid'),
                    'items': Array([high, None]),
                },
                row=tuple,
            ) == ('(4294967295,65535)', high, [high, None])
            async with db.stream_arrow(
                'SELECT $1::tid AS v UNION ALL SELECT NULL', (high,)
            ) as stream:
                batch = await anext(stream)
            assert batch.column(0).to_pylist() == [
                {'block': high[0], 'offset': high[1]},
                None,
            ]
            await db.copy_from_arrow('locations', batch, columns=['v'])
            assert await db.fetch_one(
                'SELECT v FROM locations WHERE v IS NOT NULL', row=tuple
            ) == (high,)

    asyncio.run(run())


def test_unsigned_identifiers_and_wal_positions(postgres: Postgres) -> None:
    from arro3.core import Array
    from gres import errors, scalar

    max32, max64 = (1 << 32) - 1, (1 << 64) - 1

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE TEMP TABLE checkpoints(rel oid, tx xid8, pos pg_lsn)'
            )
            assert await db.fetch_one(
                "SELECT 'pg_catalog.pg_class'::regclass, $1::xid, $2::pg_lsn::text",
                (max32, max64),
                row=tuple,
            ) == (1259, max32, 'FFFFFFFF/FFFFFFFF')
            sql = "SELECT $1::oid AS rel, $2::xid8 AS tx, '80000000/1'::pg_lsn AS pos UNION ALL SELECT NULL,NULL,NULL"
            async with db.stream_arrow(sql, (max32, max64)) as stream:
                batch = await anext(stream)
            assert [batch.field(i).type for i in range(3)] == [
                DataType.uint32(),
                DataType.uint64(),
                DataType.uint64(),
            ]
            await db.copy_from_arrow('checkpoints', batch, columns=batch.schema.names)
            for bad in (-1, 1 << 32, True):
                with pytest.raises(errors.EncodingError):
                    await db.execute('INSERT INTO checkpoints(rel) VALUES ($1)', (bad,))
            invalid = RecordBatch.from_arrays(
                [Array([1, max64], type=DataType.uint64())], names=['rel']
            )
            with pytest.raises(errors.EncodingError):
                await db.copy_from_arrow('checkpoints', invalid, columns=['rel'])
            assert await db.fetch_all(
                'SELECT rel,tx,pos FROM checkpoints ORDER BY rel NULLS LAST', row=tuple
            ) == [(max32, max64, (1 << 63) + 1), (None, None, None)]
            if await db.fetch_one(
                "SELECT to_regtype('pg_catalog.oid8') IS NOT NULL", row=scalar(bool)
            ):
                await db.execute('CREATE TEMP TABLE wide_ids(id oid8)')
                async with db.stream_arrow('SELECT $1::oid8 AS id', (max64,)) as stream:
                    wide = await anext(stream)
                assert wide.field(0).type == DataType.uint64()
                await db.copy_from_arrow('wide_ids', wide, columns=['id'])
                assert (
                    await db.fetch_one('SELECT id FROM wide_ids', row=scalar(int))
                    == max64
                )

    asyncio.run(run())


def test_xml_unicode_across_wire_formats(postgres: Postgres) -> None:
    from arro3.core import Array, DataType, RecordBatch
    from gres import Literal, errors

    async def run() -> None:
        async with postgres.connect() as db:
            # A Unicode string can retain the encoding declaration of its source file.
            doc = '<?xml version="1.0" encoding="ISO-8859-1" standalone="yes"?><p>Ångström 東京</p>'
            (expected,) = await db.fetch_one(
                "SELECT convert_from(xml_send($1::text::xml),'UTF8')",
                (doc,),
                row=tuple[str],
            )
            assert 'Ångström 東京' in expected
            assert await db.fetch_one(
                'SELECT $doc::xml,$docs::xml[],$literal',
                {'doc': doc, 'docs': [None, doc], 'literal': Literal(doc, type='xml')},
                row=tuple,
            ) == (expected, [None, expected], expected)
            utf8 = doc.replace('ISO-8859-1', 'utf-8')
            assert await db.fetch_one('SELECT ($1::xml)::text', (utf8,), row=tuple) == (
                utf8,
            )
            with pytest.raises(errors.ServerError):
                await db.execute(
                    'SELECT $1::xml',
                    ('<?xml version="1.0" encoding="latin1" encoding="UTF-8"?><p/>',),
                )
            await db.execute('CREATE TEMP TABLE documents(v xml)')
            source = RecordBatch.from_arrays(
                [Array([doc], type=DataType.large_string())], names=['v']
            )
            await db.copy_from_arrow('documents', source, columns=['v'])
            async with db.stream_arrow('SELECT v FROM documents') as stream:
                assert (await anext(stream)).column(0).to_pylist() == [expected]

    asyncio.run(run())


def test_search_expressions_use_postgresql_text(postgres: Postgres) -> None:
    from gres import Decoding, Literal, errors

    async def run() -> None:
        async with postgres.connect() as db:
            vector = "'café':2B,1A 'foo':5 'café':4"
            query = '(foo | !bar) <2> café:*A'
            v, q = await db.fetch_one(
                'SELECT ($1::text::tsvector)::text,($2::text::tsquery)::text',
                (vector, query),
                row=tuple,
            )
            await db.execute(
                'CREATE TEMP TABLE searches(q tsquery); CREATE TYPE pg_temp.search_fields AS (document tsvector, filters tsquery[])'
            )
            args = {
                'v': vector,
                'q': query,
                'a': [query, None],
                'l': Literal(query, type='tsquery'),
            }
            assert await db.fetch_one(
                'SELECT $v::tsvector, $q::tsquery, $a::tsquery[], $l',
                args,
                row=tuple,
                decoding=Decoding(unknown='error'),
            ) == (v, q, [q, None], q)
            sql = 'SELECT ROW($1::tsvector,$2::tsquery[])::pg_temp.search_fields AS entry, $2::tsquery[] AS filters, $1::tsvector AS doc'
            async with db.stream_arrow(sql, (vector, [query, None])) as stream:
                batch = await anext(stream)
            assert batch.column(0).to_pylist()[0]['filters']['values'] == [q, None]
            assert batch.column(1).to_pylist()[0]['values'] == [q, None]
            assert (
                batch.column(2).to_pylist() == [v]
                and batch.field(2).metadata[b'gres.postgres.type'] == b'tsvector'
            )

            await db.execute(
                'CREATE TYPE pg_temp.search_hit AS (q tsquery, payload bytea)'
            )
            payload = bytes(range(256))
            for mode in ('hex', 'escape'):
                await db.fetch_one(
                    "SELECT set_config('bytea_output',$1,false)", (mode,)
                )
                projection = (
                    'SELECT ROW($1::tsquery,$2::bytea)::pg_temp.search_hit AS hit'
                )
                (hit,) = await db.fetch_one(projection, (query, payload), row=tuple)
                assert hit == {'q': q, 'payload': payload}
                async with db.stream_arrow(projection, (query, payload)) as stream:
                    assert (await anext(stream)).column(0).to_pylist() == [hit]

            async def no_pull():
                pytest.fail('destination needs text; producer must not be pulled')
                yield batch

            with pytest.raises(errors.EncodingError, match='text-search'):
                await db.copy_from_arrow('searches', no_pull(), columns=['q'])
            assert await db.fetch_one('SELECT count(*) FROM searches', row=tuple) == (
                0,
            )

    asyncio.run(run())


def test_jsonpath_expression_is_not_a_json_document(postgres: Postgres) -> None:
    from gres import Literal

    async def run() -> None:
        async with postgres.connect() as db:
            expr = 'strict $.é[0]'
            (canonical,) = await db.fetch_one(
                'SELECT ($1::text::jsonpath)::text', (expr,), row=tuple
            )
            assert await db.fetch_one(
                'SELECT $expr::jsonpath, $paths::jsonpath[], $literal',
                {
                    'expr': expr,
                    'paths': [expr, None],
                    'literal': Literal(expr, type='jsonpath'),
                },
                row=tuple,
            ) == (canonical, [canonical, None], canonical)
            async with db.stream_arrow(
                'SELECT $1::jsonpath AS path', (expr,)
            ) as stream:
                batch = await anext(stream)
            assert batch.column(0).to_pylist() == [canonical]
            assert b'ARROW:extension:name' not in batch.field(0).metadata
            assert batch.field(0).metadata[b'gres.postgres.type'] == b'jsonpath'
            await db.execute('CREATE TEMP TABLE filters(path jsonpath)')
            await db.copy_from_arrow('filters', batch, columns=['path'])
            assert await db.fetch_one(
                'SELECT path, jsonb_path_query_first(\'{"é":[42]}\',path)::int FROM filters',
                row=tuple,
            ) == (canonical, 42)

    asyncio.run(run())


def test_json_documents_rows_literals_and_copy(postgres: Postgres) -> None:
    from decimal import Decimal

    from gres import Decoding, Json, JsonDocument, Literal, errors

    source = b'{ "a" : 1, "a" : 123456789.234567890123456789, "a.b" : true }'
    doc = JsonDocument(memoryview(source))
    exact = {'a': Decimal('123456789.234567890123456789'), 'a.b': True}
    assert doc.decode(numbers='decimal') == exact and str(doc) == source.decode()
    assert JsonDocument('\t[0]\r\n').decode() == [0]
    for invalid in ('', '[]{}', '[]\u00a0', ' [] 0 '):
        with pytest.raises(errors.DecodingError):
            JsonDocument(invalid).decode()

    async def run() -> None:
        policy = Decoding(json='document')
        async with postgres.connect(decoding=policy) as db:
            record: list[object] = ['quote"\\', Decimal('12.5000'), 10**90, True]
            wrapped = Json(record)
            record.append(None)
            row = await db.fetch_one(
                'SELECT $doc::json, $doc_b::jsonb, $null::json, $absent::json, $literal',
                {
                    'doc': doc,
                    'doc_b': doc,
                    'null': Json(None),
                    'absent': None,
                    'literal': Literal(wrapped),
                },
                row=tuple[JsonDocument, JsonDocument, JsonDocument, None, JsonDocument],
            )
            assert row[0] == doc and row[1].decode(numbers='decimal') == exact
            assert row[2:4] == (JsonDocument('null'), None)
            assert row[4].decode(numbers='decimal') == record
            assert await db.fetch_one(
                'SELECT $1::jsonb',
                ({'list': [1, 'a']},),
                decoding=Decoding(json='parsed'),
                row=tuple,
            ) == ({'list': [1, 'a']},)
            await db.execute('CREATE TEMP TABLE json_items(j json,b jsonb)')
            async with db.stream_arrow(
                'SELECT $1::json AS j, $2::jsonb AS b UNION ALL SELECT NULL, NULL',
                (doc, Json(None)),
            ) as stream:
                batch = await anext(stream)
            assert batch.field(0).metadata[b'ARROW:extension:name'] == b'arrow.json'
            assert batch.column(0).to_pylist() == [doc.text, None]
            assert batch.column(1).to_pylist() == ['null', None]
            await db.copy_from_arrow('json_items', batch, columns=['j', 'b'])
            assert await db.fetch_all(
                'SELECT j,b FROM json_items ORDER BY j IS NULL', row=tuple
            ) == [(doc, JsonDocument('null')), (None, None)]
            cycle: list[object] = []
            cycle.append(cycle)
            for value in [cycle, {1: 2}, float('inf'), Decimal('NaN')]:
                with pytest.raises(errors.EncodingError) as refused:
                    await db.execute('INSERT INTO json_items(j) VALUES ($1)', (value,))
                assert refused.value.dispatch_state == 'not_sent'
            for token in ('1e400', '-1e-400'):
                with pytest.raises(errors.DecodingError) as invalid_number:
                    await db.fetch_one(
                        'SELECT 1, $1::json AS reading',
                        (JsonDocument(token),),
                        row=tuple,
                        decoding=Decoding(json='parsed'),
                    )
                assert invalid_number.value.phase == 'decode'
                assert invalid_number.value.column_name == 'reading'
                assert invalid_number.value.column_index == 1
                assert (
                    await db.fetch_one(
                        'SELECT $1::json',
                        (JsonDocument(token),),
                        row=tuple[JsonDocument],
                    )
                )[0].decode(numbers='decimal') == Decimal(token)

    asyncio.run(run())


def test_mac_address_widths(postgres: Postgres) -> None:
    from arro3.core import Array
    from gres import Literal, errors

    eui48 = bytes.fromhex('001122334455')
    expanded = bytes.fromhex('001122fffe334455')
    eui64 = bytes.fromhex('ffeeddccbbaa9988')

    async def run() -> None:
        async with postgres.connect() as db:
            assert await db.fetch_one(
                'SELECT $1::macaddr, $2::macaddr8, $3::macaddr8[]',
                (eui48, eui48, [eui64, None]),
                row=tuple,
            ) == (eui48, expanded, [eui64, None])
            assert await db.fetch_one(
                'SELECT $a,$b',
                {
                    'a': Literal(eui48, type='macaddr8'),
                    'b': Literal([eui64, None], type='macaddr8[]'),
                },
                row=tuple,
            ) == (expanded, [eui64, None])
            with pytest.raises(errors.EncodingError, match='width'):
                await db.execute('SELECT $1::macaddr', (eui64,))
            await db.execute('CREATE TEMP TABLE interfaces(a macaddr,b macaddr8)')
            async with db.stream_arrow(
                'SELECT $1::macaddr AS a, $2::macaddr8 AS b UNION ALL SELECT NULL,NULL',
                (eui48, eui64),
            ) as stream:
                batch = await anext(stream)
            assert batch.schema.field(0).type == DataType.binary(6)
            assert batch.schema.field(1).type == DataType.binary(8)
            await db.copy_from_arrow('interfaces', batch, columns=['a', 'b'])
            # A destination type can accept an input width different from its output width.
            short = RecordBatch.from_arrays(
                [Array([eui48], type=DataType.binary(6))], names=['b']
            )
            await db.copy_from_arrow('interfaces', short, columns=['b'])
            assert await db.fetch_all(
                'SELECT a,b FROM interfaces ORDER BY b NULLS LAST', row=tuple
            ) == [(None, expanded), (eui48, eui64), (None, None)]

    asyncio.run(run())


def test_uuid_row_arrow_copy_round_trip(postgres: Postgres) -> None:
    from uuid import UUID

    from arro3.core import Array, Schema
    from gres import Literal, errors, scalar

    identifier = UUID('00112233-4455-6677-8899-aabbccddeeff')

    async def run() -> None:
        async with postgres.connect() as db:
            assert (
                await db.fetch_one(
                    'SELECT $id::uuid', {'id': identifier}, row=scalar(UUID)
                )
                == identifier
            )
            assert await db.fetch_one(
                'SELECT $id', {'id': Literal(identifier)}, row=tuple
            ) == (identifier,)
            sql = 'SELECT id FROM (VALUES (1, $1::uuid), (2, NULL::uuid)) AS v(i,id) ORDER BY i'
            async with db.stream_arrow(sql, (identifier,)) as stream:
                schema = stream.schema
                batch = await anext(stream)
            field = schema.field(0)
            assert field.metadata[b'ARROW:extension:name'] == b'arrow.uuid'
            assert batch.column(0).to_pylist() == [identifier.bytes, None]
            async with db.stream_arrow(sql, (identifier,), schema=schema) as stream:
                assert (await anext(stream)).column(0).to_pylist() == [
                    identifier.bytes,
                    None,
                ]
            await db.execute('CREATE TEMP TABLE copied_ids(id uuid)')
            assert (
                await db.copy_from_arrow('copied_ids', batch, columns=['id'])
            ).row_count == 2
            wrong = field.with_metadata({'ARROW:extension:name': 'example.not_a_uuid'})
            with pytest.raises(errors.EncodingError):
                await db.copy_from_arrow(
                    'copied_ids', batch.with_schema(Schema([wrong])), columns=['id']
                )
            narrow = RecordBatch.from_arrays(
                [Array([b'short'], type=DataType.binary(5))], names=['id']
            )
            with pytest.raises(errors.EncodingError):
                await db.copy_from_arrow('copied_ids', narrow, columns=['id'])
            # The 16 bytes of UUID.bytes bind as that UUID; other lengths do not.
            await db.execute('INSERT INTO copied_ids VALUES ($1)', (identifier.bytes,))
            with pytest.raises(errors.EncodingError, match='16 bytes'):
                await db.execute('INSERT INTO copied_ids VALUES ($1)', (b'short',))
            assert await db.fetch_all(
                'SELECT id FROM copied_ids ORDER BY id NULLS LAST', row=tuple
            ) == [(identifier,), (identifier,), (None,)]

    asyncio.run(run())


def test_arrow_composite_preserves_parent_validity(postgres: Postgres) -> None:
    from gres import Codec, Identifier

    def forbidden(_: memoryview) -> bytes:
        raise AssertionError('Arrow must not materialize Python record values')

    binding = Codec(
        Identifier('public', 'arrow_ticket'), bytes, format='binary', decode=forbidden
    )

    async def run() -> None:
        async with postgres.connect(adapters=(binding,)) as db:
            await db.execute(
                'CREATE TYPE arrow_ticket AS (id int, label text); CREATE TYPE reversed_ticket AS (label text,id int); CREATE TEMP TABLE ticket_copy(ticket reversed_ticket)'
            )
            async with db.stream_arrow(
                "SELECT ticket FROM (VALUES (0,NULL::arrow_ticket), (1,ROW(NULL,NULL)::arrow_ticket), (2,ROW(7,'seven')::arrow_ticket)) v(n,ticket) ORDER BY n"
            ) as stream:
                fields = stream.schema.field(0).type.fields
                assert fields is not None and [f.name for f in fields] == [
                    'id',
                    'label',
                ]
                batch = await anext(stream)
            assert batch.column(0).to_pylist() == [
                None,
                {'id': None, 'label': None},
                {'id': 7, 'label': 'seven'},
            ]
            assert (
                await db.copy_from_arrow('ticket_copy', batch, columns=['ticket'])
            ).row_count == 3
            assert await db.fetch_one(
                'SELECT count(*),count(ticket),max((ticket).id),max((ticket).label) FROM ticket_copy',
                row=tuple,
            ) == (3, 2, 7, 'seven')
            await db.execute('CREATE TEMP TABLE party_copy(tickets reversed_ticket[])')
            async with db.stream_arrow(
                "SELECT array_fill(ROW(9,'nine')::arrow_ticket,ARRAY[2],ARRAY[-1]) AS tickets"
            ) as stream:
                party = await anext(stream)
            await db.copy_from_arrow('party_copy', party, columns=['tickets'])
            assert await db.fetch_one(
                'SELECT array_dims(tickets),(tickets[-1]).label,(tickets[0]).id FROM party_copy',
                row=tuple,
            ) == ('[-1:0]', 'nine', 9)
            await db.execute(
                'CREATE DOMAIN ticket_price AS numeric(8,2); CREATE DOMAIN sale_price AS ticket_price; CREATE TYPE price_record AS (price sale_price)'
            )
            async with db.stream_arrow(
                'SELECT ROW(18.75)::price_record AS receipt'
            ) as prices:
                children = prices.schema.field(0).type.fields
                assert children is not None and children[0].type == DataType.decimal128(
                    8, 2
                )
                assert children[0].metadata[b'gres.domain.name'] == b'sale_price'
                from decimal import Decimal

                assert (await anext(prices)).column(0).to_pylist() == [
                    {'price': Decimal('18.75')}
                ]

    asyncio.run(run())


def test_arrow_postgis_family(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; SET search_path=pg_catalog,spatial'
            )
            async with db.stream_arrow(
                "SELECT ST_GeomFromText('POINT EMPTY',4326) AS p,NULL::geography AS g",
                geometry='exact',
            ) as stream:
                batch = await anext(stream)
        assert batch.field(0).metadata == {b'gres.postgis': b'geometry'}
        assert batch.field(1).metadata == {b'gres.postgis': b'geography'}
        (value,) = batch.column(0).to_pylist()
        assert EwkbGeometry(value).srid == 4326 and batch.column(1).to_pylist() == [
            None
        ]

    asyncio.run(run())


def test_arrow_copy_column_grant_and_rollback(postgres: Postgres) -> None:
    from arro3.core import Array
    from gres import Identifier, errors

    def batch(integer: int) -> RecordBatch:
        return RecordBatch.from_arrays(
            [
                Array(['sent'], type=DataType.string()),
                Array([integer], type=DataType.int64()),
            ],
            names=['label', 'n'],
        )

    async def run() -> None:
        async with postgres.connect() as writer, postgres.connect() as observer:
            await observer.execute(
                'CREATE TABLE "arrow.destination"(n smallint, label text, other int DEFAULT 9); CREATE ROLE arrow_column_writer; GRANT INSERT(n,label) ON "arrow.destination" TO arrow_column_writer'
            )
            await writer.execute('SET ROLE arrow_column_writer')
            dest = Identifier('public', 'arrow.destination')
            args = ('n', 'label')
            assert (
                await writer.copy_from_arrow(dest, batch(17), columns=args)
            ).row_count == 1
            async with writer.transaction() as tx:
                await tx.copy_from_arrow(dest, batch(18), columns=args)
                assert await observer.fetch_all(
                    'SELECT n FROM "arrow.destination"', row=tuple
                ) == [(17,)]
                await tx.rollback()

            async def late_failure():
                yield batch(21)
                yield batch(40000)

            with pytest.raises(errors.EncodingError, match='smallint'):
                await writer.copy_from_arrow(dest, late_failure(), columns=args)
            assert await observer.fetch_all(
                'SELECT n,label,other FROM "arrow.destination"', row=tuple
            ) == [(17, 'sent', 9)]
            assert (await writer.execute('SELECT 1')).row_count == 1

    asyncio.run(run())


def test_arrow_producer_release_on_error_and_async_affinity(postgres: Postgres) -> None:
    import weakref
    from array import array
    from contextvars import ContextVar
    from threading import get_ident

    from arro3.core import Array, Field, RecordBatchReader, Schema
    from gres import errors, scalar

    context = ContextVar('arrow_owner', default='caller')
    schema = Schema([Field('n', DataType.int64())])
    observed: list[tuple[int, str]] = []

    def owner() -> tuple[int, str]:
        return get_ident(), context.get()

    def native_batches() -> Iterator[RecordBatch]:
        observed.append(owner())
        backing = array('q', [40000])
        weakref.finalize(backing, lambda: observed.append(owner()))
        # The Arrow array, not the suspended generator, owns the buffer on error.
        record = RecordBatch.from_arrays([Array.from_buffer(backing)], schema=schema)
        del backing
        yield record

    class NativeStream:
        def __arrow_c_stream__(self, requested_schema: object = None) -> object:
            context.set('native')
            return RecordBatchReader.from_batches(
                schema, native_batches()
            ).__arrow_c_stream__(requested_schema)

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE owned_batches(n smallint)')
            with pytest.raises(errors.EncodingError) as failure:
                await db.copy_from_arrow(
                    'owned_batches',
                    NativeStream(),
                    columns=['n'],
                )
            assert 'smallint' in str(failure.value)
            assert failure.value.dispatch_state == 'possibly_sent'
            assert len(observed) == 2 and observed[0] == observed[1]
            assert observed[0] != owner() and observed[0][1] == 'native'

            task = asyncio.current_task()
            data = RecordBatch.from_arrays(
                [Array([17] * 20000, type=DataType.int16())], names=['n']
            )

            class AffineBatch:
                def __arrow_c_array__(
                    self, requested_schema: object = None
                ) -> tuple[object, object]:
                    assert asyncio.current_task() is task
                    return data.__arrow_c_array__(requested_schema)

            async def batches() -> AsyncIterator[AffineBatch]:
                yield AffineBatch()

            await db.copy_from_arrow('owned_batches', batches(), columns=['n'])
            assert (
                await db.fetch_one('SELECT sum(n) FROM owned_batches', row=scalar(int))
                == 340000
            )

    asyncio.run(run())


def test_arrow_producer_errors_are_not_waiter_cancellation(postgres: Postgres) -> None:
    from concurrent.futures import CancelledError, InvalidStateError

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE rejected(n int)')
            stopped = StopIteration('unexpected')

            class Batches:
                def __init__(self, problem: BaseException) -> None:
                    self.problem = problem

                def __iter__(self) -> Iterator[RecordBatch]:
                    raise self.problem

            async with asyncio.timeout(5):
                for error in (
                    CancelledError,
                    asyncio.CancelledError,
                    InvalidStateError,
                ):
                    problem = error('producer')
                    with pytest.raises(error) as failure:
                        await db.copy_from_arrow(
                            'rejected', Batches(problem), columns=['n']
                        )
                    assert failure.value is problem
                with pytest.raises(RuntimeError, match='StopIteration') as invalid:
                    await db.copy_from_arrow(
                        'rejected', Batches(stopped), columns=['n']
                    )
                assert invalid.value.__cause__ is stopped
            assert await db.fetch_all('SELECT n FROM rejected') == []

    asyncio.run(run())


def test_sync_copy_abort_and_server_rejection(postgres: Postgres) -> None:
    import time

    from gres import errors

    with postgres.sync_connect() as db:
        db.execute('CREATE TEMP TABLE rejected(n int CHECK (n > 0))')
        batch = db.fetch_arrow('SELECT 1 AS n').to_batches()[0]

        def broken() -> Iterator[RecordBatch]:
            yield batch
            raise ValueError('producer failed')

        with pytest.raises(ValueError, match='producer failed'):
            db.copy_from_arrow('rejected', broken())
        assert db.fetch_all('SELECT n FROM rejected') == []

        def rejected() -> Iterator[bytes]:
            yield b'-1\n'
            # Give PostgreSQL time to reject the first frame during input.
            time.sleep(0.05)
            yield b'2\n'

        with pytest.raises(errors.ServerError) as failure:
            db.copy_in('COPY rejected FROM STDIN', rejected())
        assert failure.value.sqlstate == '23514'
        assert failure.value.connection_invalidated is False
        assert db.fetch_all('SELECT n FROM rejected') == []


def test_sync_arrow_blocked_source_exhausts_cleanup_budget(postgres: Postgres) -> None:
    import time

    from gres import errors

    with postgres.sync_connect(cleanup_timeout=0.05) as db:
        db.execute('CREATE TEMP TABLE blocked(n int)')
        batch = db.fetch_arrow('SELECT 1 AS n').to_batches()[0]

        def delayed() -> Iterator[RecordBatch]:
            yield batch
            time.sleep(0.25)

        with pytest.raises(errors.TimeoutError) as timeout:
            db.copy_from_arrow('blocked', delayed(), timeout=0.1)
        assert timeout.value.connection_invalidated is True
        # Retaining the exception must not retain the unfinished COPY lease
        # and prevent connection shutdown when the cleanup allowance is gone.
        db.close()


def test_cancel_blocked_arrow_pull(postgres: Postgres) -> None:
    from threading import Event

    from arro3.core import Array, RecordBatchReader
    from gres import errors, scalar

    async def run() -> None:
        entered = asyncio.Event()
        unblock = Event()
        loop = asyncio.get_running_loop()

        one = RecordBatch.from_arrays([Array([1], type=DataType.int32())], names=['i'])
        releases: list[bool] = []

        def blocks() -> Iterator[RecordBatch]:
            try:
                yield one
                loop.call_soon_threadsafe(entered.set)
                if not unblock.wait(10):
                    raise AssertionError('worker was not released')
                yield one
                raise AssertionError('producer pulled again after cancellation')
            finally:
                releases.append(True)

        reader = RecordBatchReader.from_batches(one.schema, blocks())
        db = postgres.connect(
            cleanup_timeout=0.12, application_name='gres-blocked-export'
        )
        await db.open()
        task = None
        try:
            async with postgres.connect() as observer:
                await observer.execute('CREATE TABLE blocked_export(i int)')
                task = asyncio.create_task(
                    db.copy_from_arrow('blocked_export', reader, columns=['i'])
                )
                await asyncio.wait_for(entered.wait(), 3)
                task.cancel()
                done, _ = await asyncio.wait([task], timeout=1)
                assert task in done, 'cancelling COPY waited for a blocked producer'
                with pytest.raises(asyncio.CancelledError):
                    await task
                with pytest.raises(errors.TimeoutError, match='producer'):
                    await db.aclose()
                assert (
                    await observer.fetch_one(
                        'SELECT count(*) FROM blocked_export', row=scalar(int)
                    )
                    == 0
                )
                unblock.set()
                await asyncio.wait_for(db.aclose(), 3)
                assert releases == [True]
        finally:
            unblock.set()
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
            await db.aclose()

    asyncio.run(run())


def test_copy_uuid_from_arrow_text(postgres: Postgres) -> None:
    import uuid

    from gres import errors, scalar

    pa = pytest.importorskip('pyarrow')

    async def run() -> None:
        ids = [uuid.uuid4(), None, uuid.uuid4()]
        texts = [None if i is None else str(i) for i in ids]
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE keyed(id uuid)')
            for storage in (pa.string(), pa.large_string(), pa.string_view()):
                await db.execute('TRUNCATE keyed')
                batch = pa.record_batch({'id': pa.array(texts, type=storage)})
                await db.copy_from_arrow('keyed', batch, columns=['id'])
                assert (
                    await db.fetch_all(
                        'SELECT id FROM keyed ORDER BY ctid', row=scalar()
                    )
                    == ids
                )
            # The rejected batch leaves the three rows of the last import untouched.
            bad = pa.record_batch({'id': pa.array([texts[0], 'not-a-uuid'])})
            with pytest.raises(
                errors.EncodingError,
                match=r'"id" \(Utf8\) at batch index 1: invalid UUID text',
            ):
                await db.copy_from_arrow('keyed', bad, columns=['id'])
            assert (
                await db.fetch_one('SELECT count(*)::int4 FROM keyed', row=scalar(int))
                == 3
            )

    asyncio.run(run())


def test_stream_arrow_accepts_pyarrow_schema_requests(postgres: Postgres) -> None:
    pa = pytest.importorskip('pyarrow')

    async def run() -> None:
        sql = 'SELECT 7::int8 AS n, $1::text AS label'
        async with postgres.connect() as db:
            whole = pa.schema([
                pa.field('n', pa.int64(), nullable=False),
                pa.field('label', pa.large_string()),
            ])
            async with db.stream_arrow(sql, ('x',), schema=whole) as stream:
                assert pa.schema(stream.schema) == pa.schema(stream) == whole
                batches = [pa.record_batch(batch) async for batch in stream]
            assert pa.Table.from_batches(batches).to_pylist() == [
                {'n': 7, 'label': 'x'}
            ]
            # A bare type overrides storage; a named field also carries nullability.
            for request, expected in (
                ({'label': pa.large_string()}, pa.field('label', pa.large_string())),
                (
                    {'n': pa.field('n', pa.int64(), nullable=False)},
                    pa.field('n', pa.int64(), nullable=False),
                ),
            ):
                async with db.stream_arrow(sql, ('x',), schema=request) as stream:
                    got = pa.schema(stream.schema)
                    assert got.field(expected.name) == expected
                    assert [b.num_rows async for b in stream] == [1]

    asyncio.run(run())


def test_empty_arrow_schema_rejected_without_pull(postgres: Postgres) -> None:

    from arro3.core import Field, RecordBatchReader, Schema
    from gres import errors

    async def run() -> None:
        pulls = []

        def empty() -> Iterator[RecordBatch]:
            pulls.append('pulled')
            yield from ()

        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE empty_target(n int)')
            reader = RecordBatchReader.from_batches(
                Schema([Field('n', DataType.string())]), empty()
            )
            with pytest.raises(
                errors.EncodingError,
                match=r'^column "n" \(Utf8\): incompatible Arrow storage',
            ) as rejected:
                await db.copy_from_arrow('empty_target', reader, columns=['n'])
            assert rejected.value.column_name == 'n'
            assert pulls == []
            task = asyncio.current_task()

            class AsyncBatches:
                @property
                def schema(self) -> Schema:
                    assert asyncio.current_task() is task
                    return Schema([Field('n', DataType.string())])

                async def __aiter__(self) -> AsyncIterator[RecordBatch]:
                    pulls.append('async pull')
                    for value in ():
                        yield value

            with pytest.raises(
                errors.EncodingError, match='incompatible Arrow storage'
            ):
                await db.copy_from_arrow('empty_target', AsyncBatches(), columns=['n'])
            assert pulls == []
            valid = RecordBatchReader.from_batches(
                Schema([Field('n', DataType.int32())]), empty()
            )
            assert (
                await db.copy_from_arrow('empty_target', valid, columns=['n'])
            ).row_count == 0
            assert pulls == ['pulled']
            assert await db.fetch_all('SELECT n FROM empty_target') == []

    asyncio.run(run())


def test_arrow_schema_error_dispatch_boundary(postgres: Postgres) -> None:
    from arro3.core import DataType, Field
    from gres import errors

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE arrow_dispatch(n int)')
            sql = 'INSERT INTO arrow_dispatch VALUES (NULL) RETURNING n'
            with pytest.raises(errors.QueryShapeError) as before:
                async with db.stream_arrow(sql, schema={'absent': DataType.int32()}):
                    pytest.fail('invalid selector admitted')
            assert before.value.dispatch_state == 'not_sent'
            async with db.stream_arrow(
                sql, schema={'n': Field('n', DataType.int32(), nullable=False)}
            ) as stream:
                with pytest.raises(errors.DecodingError) as after:
                    await anext(stream)
            assert after.value.dispatch_state == 'possibly_sent'
            assert await db.fetch_one(
                'SELECT count(*) FROM arrow_dispatch', row=tuple
            ) == (1,)

    asyncio.run(run())
