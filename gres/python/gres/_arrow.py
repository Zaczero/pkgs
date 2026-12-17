"""Expose the fixed result schema and transfer ownership of each native batch to arro3."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from typing import TYPE_CHECKING

from gres import errors
from gres._resource import SessionResource

if TYPE_CHECKING:
    from collections import deque

    from arro3.core import RecordBatch, Schema
    from arro3.core.types import ArrowArrayExportable

    from gres._arrow_schema import ResultSchema


class Prefetched(AsyncIterator['ArrowArrayExportable']):
    """Replay the original batches in portal order, releasing each as it is delivered."""

    def __init__(
        self,
        batches: deque[RecordBatch],
        rest: AsyncIterator[ArrowArrayExportable],
        check: Callable[[], None],
    ) -> None:
        self._batches = batches
        self._rest = rest
        self._check = check

    async def __anext__(self) -> ArrowArrayExportable:
        if self._batches:
            self._check()
            return self._batches.popleft()
        return await anext(self._rest)


class ArrowStream(SessionResource, AsyncIterator['RecordBatch']):
    """Arrow record batches from `Executor.stream_arrow()`.

    Iterate inside the `async with` block. The schema and delivered batches
    remain valid after the block exits.
    """

    def __init__(
        self,
        reader: AsyncIterator[ArrowArrayExportable],
        schema: Schema,
        conversion: ResultSchema | None,
        first_result: Callable[[], None] | None,
        check_deadline: Callable[[], None] | None,
    ) -> None:
        from arro3.core import RecordBatch

        self._import = RecordBatch.from_arrow
        self._schema = schema
        self._reader: AsyncIterator[ArrowArrayExportable] | None = reader
        self._conversion = conversion
        self._first_result = first_result
        self._check_deadline = check_deadline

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
            try:
                record = self._conversion.convert(record)
            except errors.Error as exc:
                exc._mark_dispatch('possibly_sent')
                raise
        if self._first_result is not None:
            if self._check_deadline is not None:
                self._check_deadline()
            self._first_result()
            self._first_result = None
        if self._check_deadline is not None:
            self._check_deadline()
        return record

    def _release(self) -> None:
        self._reader = self._conversion = None
        self._first_result = self._check_deadline = None
