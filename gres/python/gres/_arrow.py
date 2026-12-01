"""Expose the fixed result schema and transfer ownership of each native batch to arro3."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from typing import TYPE_CHECKING

from gres import errors
from gres._resource import SessionResource

if TYPE_CHECKING:
    from arro3.core import RecordBatch, Schema
    from arro3.core.types import ArrowArrayExportable

    from gres._arrow_schema import ResultSchema


class Prefetched(AsyncIterator['ArrowArrayExportable']):
    """Deliver a batch read ahead of the consumer, then continue with its source.

    `None` stands for an empty result; the source is not read again after it ends.
    """

    def __init__(
        self, first: RecordBatch | None, rest: AsyncIterator[ArrowArrayExportable]
    ) -> None:
        self._first = first
        self._rest = None if first is None else rest

    async def __anext__(self) -> ArrowArrayExportable:
        if (first := self._first) is not None:
            self._first = None
            return first
        if self._rest is None:
            raise StopAsyncIteration
        return await anext(self._rest)


class ArrowStream(SessionResource, AsyncIterator['RecordBatch']):
    """Arrow record batches of one query, read inside its `async with` block.

    Obtained from `Executor.stream_arrow()`; not constructed directly. The
    schema and any batches already delivered remain valid after the block exits.
    """

    def __init__(
        self,
        reader: AsyncIterator[ArrowArrayExportable],
        schema: Schema,
        conversion: ResultSchema | None,
        first_result: Callable[[], None] | None,
    ) -> None:
        from arro3.core import RecordBatch

        self._import = RecordBatch.from_arrow
        self._schema = schema
        self._reader: AsyncIterator[ArrowArrayExportable] | None = reader
        self._conversion = conversion
        self._first_result = first_result

    @property
    def schema(self) -> Schema:
        """The PostgreSQL projection's Arrow schema, including for an empty result."""
        return self._schema

    def __arrow_c_schema__(self) -> object:
        """Export the stream schema through the Arrow PyCapsule interface."""
        return self._schema.__arrow_c_schema__()

    async def __anext__(self) -> RecordBatch:
        if self._reader is None:
            raise errors.InterfaceError('result stream is closed')
        batch = await anext(self._reader)
        if self._reader is None:  # pyright: ignore[reportUnnecessaryComparison] - context exit may run during await.
            raise errors.InterfaceError('result stream is closed')
        record = self._import(batch)
        if self._conversion is not None:
            record = self._conversion.convert(record)
        if self._first_result is not None:
            self._first_result()
            self._first_result = None
        return record

    def _release(self) -> None:
        self._reader = self._conversion = self._first_result = None
