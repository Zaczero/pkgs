"""Destination-directed Arrow COPY with a transaction spanning discovery, input, and completion."""

from __future__ import annotations

import asyncio
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Callable,
    Generator,
    Iterable,
    Iterator,
)
from concurrent.futures import CancelledError as WorkerCancelledError
from concurrent.futures import InvalidStateError, ThreadPoolExecutor
from contextlib import asynccontextmanager, nullcontext
from contextvars import copy_context
from typing import TYPE_CHECKING, ParamSpec, TypeVar, cast

from gres import errors
from gres._adapters import BindingsByType
from gres._arrow_input import SpatialInput
from gres._command import Command
from gres._composite import Records
from gres._copy import transfer
from gres._copy_target import END, HEADER, destination
from gres._deadline import deadline, earlier, remaining
from gres._iteration import iterate
from gres._lib import CopyEncoder, RecordTypes

if TYPE_CHECKING:
    from arro3.core import RecordBatch, Schema
    from arro3.core.types import (
        ArrowArrayExportable,
        ArrowSchemaExportable,
        ArrowStreamExportable,
    )

    from gres._connection import Connection
    from gres._copy_target import Destination
    from gres._executor import _SessionExecutor
    from gres._identifier import Identifier
    from gres._lib import EncodedBatch, SessionHandle

_T = TypeVar('_T')
_P = ParamSpec('_P')


def _advertised_schema(source: object) -> Schema | None:
    """Read a separate schema without pulling a batch or exporting its buffers."""
    from arro3.core import Schema

    schema = getattr(source, 'schema', None)
    if isinstance(schema, Schema):
        return schema
    if schema is not None:
        return Schema.from_arrow(schema)
    if hasattr(source, '__arrow_c_schema__'):
        return Schema.from_arrow(cast('ArrowSchemaExportable', source))
    return None


_SOURCE_TYPES = (
    'expected an Arrow record batch, table or C stream, '
    'or an iterable or async iterable of record batches'
)


async def _resume(first: object, rest: AsyncIterator[object]) -> AsyncGenerator[object]:
    try:
        yield first
    finally:
        del first
    # Schema inference already acquired this iterator. Calling __aiter__ again
    # can restart the source and duplicate the first batch.
    while True:
        try:
            batch = await anext(rest)
        except StopAsyncIteration:
            return
        try:
            yield batch
        finally:
            del batch


def _record(batch: object) -> RecordBatch:
    from arro3.core import RecordBatch

    try:
        if isinstance(batch, RecordBatch):
            return batch
        if not hasattr(batch, '__arrow_c_array__'):
            raise TypeError(
                'expected an Arrow RecordBatch (or object with __arrow_c_array__), '
                f'got {type(batch).__name__}; pass a RecordBatch, Table, C stream, '
                'or iterable of RecordBatch'
            )
        return RecordBatch.from_arrow(cast('ArrowArrayExportable', batch))
    finally:
        # A foreign export error can outlive the worker through its traceback.
        del batch


# Row scheduling quantum, not a batch limit. A single large field remains indivisible.
# Each turn snapshots its rows into final wire buffers before the worker yields.
_ROWS_PER_TURN = 8192


class _BatchEncoder:
    """Convert one borrowed batch at a time, on its producer's execution context."""

    def __init__(self, encoder: CopyEncoder, spatial: SpatialInput | None) -> None:
        self.encoder = encoder
        self.spatial = spatial

    def check(self, schema: Schema) -> None:
        if self.spatial is not None:
            schema = self.spatial.layout(schema)
        self.encoder.check_schema(schema.__arrow_c_schema__())

    def parts(self, batch: object) -> Generator[EncodedBatch]:
        try:
            record = _record(batch)
            # Validate an empty batch's fields too, even when the source did not advertise a schema.
            for start in range(0, max(1, record.num_rows), _ROWS_PER_TURN):
                part = (
                    record
                    if record.num_rows <= _ROWS_PER_TURN
                    else record.slice(
                        start, min(_ROWS_PER_TURN, record.num_rows - start)
                    )
                )
                try:
                    if self.spatial is not None:
                        part = self.spatial.convert(part)
                    encoded = self.encoder.encode(*part.__arrow_c_array__(), start)
                except errors.Error as exc:
                    # The transfer owns CopyFail and final session disposition.
                    exc._phase = 'encode'
                    exc._dispatch_state = 'possibly_sent'
                    exc._connection_invalidated = None
                    raise
                yield encoded
        finally:
            # A retained exception owns its Python frames. End our foreign references
            # on the producer's thread even when the application keeps that traceback.
            batch = record = part = None


class _Producer:
    """Export, pull and release a native producer on its serialized worker."""

    def __init__(self, source: object) -> None:
        self.source = source
        # Batches from a C stream or a synchronous iterable, pulled one at a time.
        self.records: Iterator[object] | None = None
        self.first: RecordBatch | None = None
        self.closed = False
        self.blocks: Generator[EncodedBatch] | None = None

    def open(self) -> Schema | None:
        from arro3.core import RecordBatchReader

        if hasattr(self.source, '__arrow_c_stream__'):
            reader = RecordBatchReader.from_stream(
                cast('ArrowStreamExportable', self.source)
            )
            self.records = iter(reader)
            return reader.schema
        if hasattr(self.source, '__arrow_c_array__'):
            return _advertised_schema(self.source)
        if hasattr(self.source, '__iter__') and not isinstance(
            self.source, str | bytes
        ):
            batches = cast('Iterable[object]', self.source)
            self.records = iter(batches)
            return _advertised_schema(batches)
        raise TypeError(_SOURCE_TYPES)

    def infer(self) -> tuple[Schema | None, tuple[str, ...] | None]:
        if (schema := self.open()) is not None:
            return schema, tuple(schema.names)
        if self.records is None:
            self.first = _record(self.source)
        else:
            try:
                first = next(self.records)
            except StopIteration:
                return None, None
            try:
                self.first = _record(first)
            finally:
                del first
        # A first batch reveals names, not an advertised layout of later batches.
        return None, tuple(self.first.schema.names)

    def _blocks(self, encoder: _BatchEncoder) -> Generator[EncodedBatch]:
        if self.first is not None:
            first, self.first = self.first, None
            try:
                if not self.closed:
                    yield from encoder.parts(first)
            finally:
                del first
            if self.records is None:
                return
        if self.records is None:
            if not self.closed:
                yield from encoder.parts(self.source)
        else:
            # Continue the iterator acquired by open(), including after infer().
            # Keep the iterator on the producer, not in a retained traceback.
            while True:
                try:
                    record = next(self.records)
                except StopIteration:
                    return
                if self.closed:  # get_next may have completed after cancellation.
                    return
                try:
                    yield from encoder.parts(record)
                finally:
                    del record  # Release before another pull or exporting an exception.

    def pull(self, encoder: _BatchEncoder) -> EncodedBatch | None:
        if self.blocks is None:
            self.blocks = self._blocks(encoder)
        return next(self.blocks, None)

    def release(self) -> None:
        if self.blocks is not None:
            self.blocks.close()
        self.first = None
        self.records = None
        self.source = None


class _ProducerError(Exception):
    """Keep a callback's exception distinct from cancellation of its asyncio waiter."""


class ProducerLease:
    """Serialize foreign callbacks and expose their actual release to connection shutdown."""

    def __init__(self, source: object) -> None:
        self.producer = _Producer(source)
        self._context = copy_context()
        self._worker = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix='gres-arrow'
        )
        self._loop = asyncio.get_running_loop()
        self._release: asyncio.Future[None] | None = None

    async def call(
        self, fn: Callable[_P, _T], *args: _P.args, **kwargs: _P.kwargs
    ) -> _T:
        if self._release is not None:
            raise errors.InterfaceError('Arrow producer is closing')

        def invoke() -> _T:
            try:
                return self._context.run(fn, *args, **kwargs)
            except (
                WorkerCancelledError,
                InvalidStateError,
                asyncio.CancelledError,
            ) as exc:
                # asyncio translates concurrent.futures errors. Keep cancellation
                # from a producer separate until the session has settled.
                raise _ProducerError(exc) from exc
            except StopIteration as exc:
                # A Future cannot carry StopIteration. On older Python it never settles.
                raise RuntimeError(
                    'Arrow producer raised StopIteration outside iteration'
                ) from exc

        return await self._loop.run_in_executor(self._worker, invoke)

    def stop(self) -> asyncio.Future[None]:
        # Queue release *behind* any active callback, without waiting on the cancelled caller.
        if self._release is None:
            self.producer.closed = True
            self._release = self._loop.run_in_executor(
                self._worker, self._context.run, self.producer.release
            )
            self._worker.shutdown(wait=False)
        return self._release


async def _native_chunks(
    lease: ProducerLease,
    encoder: _BatchEncoder,
) -> AsyncGenerator[bytes | EncodedBatch, None]:
    yield HEADER
    while (block := await lease.call(lease.producer.pull, encoder)) is not None:
        yield block
    await asyncio.shield(lease.stop())
    yield END


async def _async_chunks(
    source: AsyncIterable[object], encoder: _BatchEncoder
) -> AsyncGenerator[bytes | EncodedBatch, None]:
    yield HEADER
    async for batch in source:
        try:
            for block in encoder.parts(batch):
                yield block
        finally:
            del batch
    yield END


@asynccontextmanager
async def _attached_producer(
    db: Connection,
    lease: ProducerLease,
) -> AsyncGenerator[None, None]:
    """Publish the lease only within the exclusive database operation."""
    db._producer = lease
    try:
        yield
    except asyncio.CancelledError:
        # A blocked callback cannot prevent the database from retiring.
        lease.stop()
        db._retire()
        raise
    finally:
        release = lease.stop()
        try:
            if not db._closed and not release.done():
                async with db._cleanup():
                    await asyncio.shield(release)
        except TimeoutError:
            db._retire()
        finally:
            if release.done():
                db._producer = None


async def _first_async(
    source: AsyncIterable[object],
) -> tuple[AsyncGenerator[object, None] | None, tuple[str, ...] | None]:
    pending = iterate(source)
    try:
        first = await anext(pending)
    except StopAsyncIteration:
        return None, None
    try:
        record = _record(first)
        return _resume(record, pending), tuple(record.schema.names)
    finally:
        del first


@asynccontextmanager
async def _discover_columns(
    db: Connection, expires: float | None
) -> AsyncGenerator[None, None]:
    # Reserve the session through the first pull: a producer must not move
    # this COPY across a transaction boundary. No SQL or wire cleanup yet.
    db._check_available()
    scope = db._active_scope
    if scope is not None:
        expires = earlier(expires, scope._expires)
    db._phase = 'discovery'
    try:
        # A managed scope already exists, but no dispatch evidence belongs
        # to this operation until discovery succeeds.
        async with deadline(remaining(expires), scope=scope, waiting='operation'):
            yield
        # An empty source may never yield to the timer or reach destination().
        if remaining(expires) == 0:
            failure = errors.TimeoutError('operation deadline expired', sent=False)
            if scope is not None:
                failure._transaction_aborted = scope._requires_rollback()
            raise failure
    except errors.TimeoutError:
        if scope is not None:
            scope._check_expiry(db)
        raise
    finally:
        db._end_operation()


async def copy_from_arrow(
    actor: _SessionExecutor,
    table: str | Identifier,
    source: object,
    columns: tuple[str, ...] | None,
    expires: float | None,
) -> Command:
    db = actor._connection
    if isinstance(source, AsyncIterable):
        cooperative = cast('AsyncIterable[object]', source)
        lease = None
    else:
        cooperative = None
        lease = ProducerLease(source)
    resumed = None
    schema = None
    infer = columns is None
    try:
        if columns is None:
            async with _discover_columns(db, expires):
                if lease is not None:
                    schema, columns = await lease.call(lease.producer.infer)
                else:
                    assert cooperative is not None
                    schema = _advertised_schema(cooperative)
                    if schema is not None:
                        columns = tuple(schema.names)
                    else:
                        resumed, columns = await _first_async(cooperative)
            # A zero-field schema can still describe rows. Only exhaustion
            # without a schema bypasses destination column validation.
            if columns is None:
                return Command('COPY 0')
        async with destination(actor, table, columns, remaining(expires)) as (
            owner,
            backend,
            dest,
        ):
            encoder = await _batch_encoder(backend, dest, db._max_value_bytes)
            if resumed is not None:
                cooperative = resumed
            async with (
                _attached_producer(db, lease) if lease is not None else nullcontext()
            ):
                if not infer:
                    if lease is not None:
                        schema = await lease.call(lease.producer.open)
                    elif cooperative is not None:
                        schema = _advertised_schema(cooperative)
                if encoder.spatial is not None:
                    await encoder.spatial.prepare(backend, schema)
                if lease is not None:
                    if schema is not None:
                        await lease.call(encoder.check, schema)
                    chunks = _native_chunks(lease, encoder)
                else:
                    assert cooperative is not None
                    if schema is not None:
                        encoder.check(schema)
                    # _first_async already guarded the resumed iterator. Check
                    # cancellation before invoking foreign batch exporters too.
                    batches = (
                        cooperative if resumed is not None else iterate(cooperative)
                    )
                    chunks = _async_chunks(batches, encoder)
                try:
                    return await transfer(owner, backend, dest.target.copy_sql, chunks)
                finally:
                    await chunks.aclose()
    except _ProducerError as failure:
        raise failure.args[0] from None
    finally:
        if lease is not None:
            # Discovery without a destination also owns its callbacks and first batch.
            lease.stop()
        if resumed is not None:
            await resumed.aclose()


async def _batch_encoder(
    backend: SessionHandle,
    dest: Destination,
    max_value_bytes: int | None,
) -> _BatchEncoder:
    records = None
    shapes = None
    if roots := {
        oid for oid, entry in dest.catalog.items() if entry.container_oid is not None
    }:
        native = BindingsByType(())
        records = await Records.discover(backend, dest.catalog, native, inputs=roots)
        for oid in roots:
            if True not in records.formats(dest.catalog[oid], native, output=False):
                index = dest.oids.index(oid)
                name = dest.columns[index]
                error = errors.EncodingError(
                    f'column {name!r} requires a destination with native binary COPY input'
                )
                error._column_index = index
                error._column_name = name
                error._dispatch_state = 'not_sent'
                error._connection_invalidated = False
                raise error
        shapes = records.arrow_types(set(dest.catalog))
    elif dest.catalog:
        shapes = RecordTypes(list(dest.catalog), dest.catalog, {})
    spatial = SpatialInput.for_target(dest, records)
    return _BatchEncoder(
        CopyEncoder(dest.target, dest.oids, shapes, max_value_bytes),
        spatial,
    )
