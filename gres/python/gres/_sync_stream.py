"""Exclusive ownership, read deadlines, zero-copy Arrow C stream export and bounded cleanup for sync streams."""

from __future__ import annotations

import time
from collections.abc import Callable, Generator, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Protocol, Self, TypeVar

from gres import errors
from gres._deadline import (
    InheritType,
    duration,
    earlier,
    sync_expires_after,
    sync_remaining,
)
from gres._resource import SessionResource

if TYPE_CHECKING:
    from collections import deque

    from arro3.core import RecordBatch, Schema
    from arro3.core.types import ArrowArrayExportable

    from gres._arrow_schema import ResultSchema
    from gres._lib import (
        ArrowPortal,
        Projection,
        RowBatch,
        SessionHandle,
    )
    from gres._sync_connection import SyncConnection
    from gres._sync_executor import SyncExecutor, _SyncSessionExecutor

_T = TypeVar('_T')
_Plan = TypeVar('_Plan')
_T_co = TypeVar('_T_co', covariant=True)


class SyncSource(Protocol[_T_co]):
    def read_sync(self, timeout: float | None = None) -> _T_co | None: ...
    def close_sync(self, timeout: float | None = None) -> None: ...


class SyncReader(SessionResource, Iterator[_T]):
    """Pull-driven synchronous reader over a portal, COPY OUT, Arrow portal, or LISTEN subscription."""

    def __init__(
        self,
        db: SyncConnection,
        backend: SessionHandle,
        output: SyncSource[_T],
        expires: float | None,
        read_timeout: float | None,
        *,
        resumable: bool = False,
    ) -> None:
        self.db = db
        self.backend = backend
        self.output = output
        self.expires = expires
        self.expired: bool = False
        self.read_timeout = read_timeout
        self.resumable = resumable
        self.done: bool = False
        self.closed: bool = False
        self.reading: bool = False
        self.exported: bool = False
        self._timer = (
            backend.arm_deadline(max(0.0, expires - time.monotonic()))
            if expires is not None
            else None
        )

    def __iter__(self) -> Self:
        return self

    def check_deadline(self) -> None:
        if self.expires is not None and time.monotonic() >= self.expires:
            self.db._retire()
            self.expires = None
            self.expired = True
            self.done = True
            message = (
                'listener wait deadline expired; set listen(..., timeout=seconds) or timeout=None'
                if self.resumable
                else 'result stream deadline expired'
            )
            raise errors.TimeoutError(message, sent=True, invalidated=True)

    def check_readable(self) -> None:
        self.db._check_process()
        if self.closed or self.reading:
            raise errors.InterfaceError(
                'result stream is closed or another read is active'
            )
        if self.expired:
            raise StopIteration
        self.check_deadline()

    def _next_budget(self) -> float | None:
        rem = sync_remaining(self.expires)
        return rem if self.resumable else earlier(rem, self.read_timeout)

    def __next__(self) -> _T:
        self.check_readable()
        if self.done:
            raise StopIteration
        budget = self._next_budget()
        if budget is not None and budget <= 0.0:
            self.check_deadline()
            raise errors.TimeoutError(
                'operation deadline expired', sent=False, invalidated=False
            )
        self.reading = True
        try:
            chunk = self.output.read_sync(timeout=budget)
            self.check_deadline()
        except KeyboardInterrupt:
            if not self.resumable:
                self.done = True
                self.db._retire()
            raise
        except errors.DecodingError as primary:
            self.done = True
            try:
                self._close_output()
            except errors.Error as cleanup:
                primary._connection_invalidated = self.backend.retiring
                primary.add_note(f'result stream cleanup: {cleanup}')
            raise
        except errors.Error as exc:
            if self.resumable:
                self.check_deadline()
                if exc.connection_invalidated:
                    self.done = True
                    self.db._retire()
                raise
            is_pre_dispatch = (
                isinstance(exc, errors.TimeoutError)
                and exc.dispatch_state == 'not_sent'
                and not exc.connection_invalidated
                and not self.backend.take_interrupted()
            )
            self.done = not is_pre_dispatch
            if not is_pre_dispatch and isinstance(exc, errors.TimeoutError):
                self.db._retire()
                exc._connection_invalidated = True
            elif exc.connection_invalidated:
                self.db._retire()
            self.check_deadline()
            raise
        finally:
            self.reading = False
        if chunk is None:
            self.done = True
            raise StopIteration
        return chunk

    def close(self) -> None:
        self.closed = True
        self._cancel_timer()
        self.check_deadline()
        if self.done and not self.exported:
            return
        if self.reading:
            self.db._retire()
            raise errors.InterfaceError('stream context exited with an unfinished read')
        self._close_output()

    def _cancel_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _close_output(self) -> None:
        # A decoding failure can enter cleanup before context exit.
        self._cancel_timer()
        in_tx = self.backend.in_transaction
        try:
            with self.db._cleanup(self.backend) as budget:
                self.output.close_sync(timeout=budget)
        except errors.TimeoutError as exc:
            self.db._retire()
            if in_tx:
                raise errors.TransactionLostError(
                    'transaction lost while closing unread result stream'
                ) from exc
            raise errors.TimeoutError(
                'result stream cleanup timed out', sent=True, invalidated=True
            ) from exc
        except errors.ConnectionError as exc:
            self.db._retire()
            if in_tx:
                raise errors.TransactionLostError(
                    'transaction lost while closing unread result stream'
                ) from exc
            raise
        except KeyboardInterrupt:
            self.db._retire()
            raise


class SyncRows(SessionResource, Iterator[Any]):
    """Pull one final row from each native batch on the calling thread."""

    def __init__(self, reader: SyncReader[RowBatch], plan: Projection) -> None:
        self.reader: SyncReader[RowBatch] | None = reader
        self.plan: Projection | None = plan
        self.pending: RowBatch | None = None
        self.first_result: Callable[[], None] | None = None

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> Any:
        reader = self.reader
        if reader is None or self.plan is None:
            raise errors.InterfaceError('result stream is closed')
        reader.check_readable()
        if not self.pending:
            batch = next(reader)
            if self.plan is None:  # pyright: ignore[reportUnnecessaryComparison]
                raise errors.InterfaceError('result stream is closed')
            self.pending = batch
        try:
            row = self.pending.take_one(self.plan)
        except StopIteration as exc:
            raise RuntimeError('row conversion raised StopIteration') from exc
        except errors.Error as exc:
            exc._mark_dispatch('possibly_sent')
            raise
        if self.first_result is not None:
            reader.check_deadline()
            self.first_result()
            self.first_result = None
        reader.check_deadline()
        return row

    def _release(self) -> None:
        self.reader = self.plan = self.pending = self.first_result = None


class SyncPrefetched(Iterator['ArrowArrayExportable']):
    """Replay prefetched Arrow batches in portal order, releasing each as delivered."""

    def __init__(
        self,
        batches: deque[RecordBatch],
        rest: Iterator[ArrowArrayExportable],
        check: Callable[[], None],
    ) -> None:
        self._batches = batches
        self._rest = rest
        self._check = check

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> ArrowArrayExportable:
        if self._batches:
            self._check()
            return self._batches.popleft()
        return next(self._rest)


class SyncArrowStream(SessionResource, Iterator['RecordBatch']):
    """Arrow record batches of one synchronous query, read inside its `with` block.

    Obtained from `SyncExecutor.stream_arrow()`; not constructed directly. Exports
    both `__arrow_c_schema__` and zero-copy `__arrow_c_stream__` for Polars,
    PyArrow, DuckDB, and arro3. The schema and any batches already delivered
    remain valid after the block exits.
    """

    def __init__(
        self,
        source: Iterator[ArrowArrayExportable],
        reader: SyncReader[Any],
        portal: ArrowPortal,
        schema: Schema,
        conversion: ResultSchema | None,
        first_result: Callable[[], None] | None,
        *,
        prefetched: bool = False,
    ) -> None:
        from arro3.core import RecordBatch

        self._import = RecordBatch.from_arrow
        self._schema = schema
        self._source: Iterator[ArrowArrayExportable] | None = source
        self._reader: SyncReader[Any] | None = reader
        self._portal: ArrowPortal | None = portal
        self._conversion = conversion
        self._first_result = first_result
        self._prefetched = prefetched
        self._started = False
        self._exported = False

    @property
    def schema(self) -> Schema:
        """The PostgreSQL projection's Arrow schema, including for an empty result."""
        return self._schema

    def __arrow_c_schema__(self) -> object:
        """Export the stream schema through the Arrow PyCapsule interface."""
        return self._schema.__arrow_c_schema__()

    def __arrow_c_stream__(self, requested_schema: object = None) -> object:
        """Export this stream through the Arrow C Stream PyCapsule interface.

        When no Python conversion or read-ahead is active and no schema cast is
        requested, this exports a native zero-copy Rust `FFI_ArrowArrayStream`
        directly from the PostgreSQL portal. Otherwise it exports a lazy
        `arro3.core.RecordBatchReader` over this iterator.
        """
        if self._source is None or self._reader is None or self._portal is None:
            raise errors.InterfaceError('result stream is closed')
        if self._exported:
            raise errors.InterfaceError('Arrow C stream has already been exported')
        self._reader.check_readable()
        if (
            self._conversion is None
            and not self._prefetched
            and not self._started
            and requested_schema is None
        ):
            self._exported = True
            self._reader.exported = True
            first_result = self._first_result
            self._first_result = None
            return self._portal.export_stream(
                self._schema.__arrow_c_schema__(),
                expires_in=sync_remaining(self._reader.expires),
                read_timeout=self._reader.read_timeout,
                first_result=first_result,
            )
        from arro3.core import RecordBatchReader

        self._exported = True
        return RecordBatchReader.from_batches(
            self._schema, self._consume_for_capsule()
        ).__arrow_c_stream__(requested_schema)

    def _consume_for_capsule(self) -> Iterator[RecordBatch]:
        while True:
            try:
                yield self._next_batch()
            except StopIteration:
                return

    def _next_batch(self) -> RecordBatch:
        reader = self._reader
        if self._source is None or reader is None:
            raise errors.InterfaceError('result stream is closed')
        reader.check_readable()
        self._started = True
        batch = next(self._source)
        if self._source is None:  # pyright: ignore[reportUnnecessaryComparison]
            raise errors.InterfaceError('result stream is closed')
        record = self._import(batch)
        if self._conversion is not None:
            try:
                record = self._conversion.convert(record)
            except errors.Error as exc:
                exc._mark_dispatch('possibly_sent')
                raise
        if self._first_result is not None:
            reader.check_deadline()
            self._first_result()
            self._first_result = None
        reader.check_deadline()
        return record

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> RecordBatch:
        if self._exported:
            raise errors.InterfaceError(
                'result stream was exported through __arrow_c_stream__'
            )
        return self._next_batch()

    def _release(self) -> None:
        if self._portal is not None:
            self._portal.mark_closed()
        self._source = self._reader = self._portal = None
        self._conversion = self._first_result = None


@contextmanager
def open_sync_stream(
    resource: SyncExecutor,
    start: Callable[
        [_SyncSessionExecutor, SessionHandle, float | None],
        tuple[SyncSource[_T], _Plan],
    ],
    timeout: float | InheritType | None,
    *,
    idle_subscription: bool = False,
) -> Generator[tuple[SyncReader[_T], _Plan], None, None]:
    inherited = isinstance(timeout, InheritType)
    expires = None if inherited else sync_expires_after(duration(timeout, 'timeout'))
    start_by = (
        earlier(expires, sync_expires_after(resource._query_timeout))
        if inherited or idle_subscription
        else expires
    )
    with resource._borrow(start_by) as actor:
        db = actor._connection
        db._check_process()
        if db._owner is not None and db._owner._expires is not None:
            parent = db._owner._expires
            expires = parent if expires is None else min(expires, parent)
        with db._use(actor, None, expires=start_by) as (_, backend, op_expires):
            try:
                output, plan = start(actor, backend, op_expires)
            except errors.Error as exc:
                exc._mark_dispatch('not_sent')
                raise
            stream = SyncReader(
                db,
                backend,
                output,
                expires,
                db._operation_timeout if inherited and not idle_subscription else None,
                resumable=idle_subscription,
            )
            del output
            primary: BaseException | None = None
            try:
                yield stream, plan
            except BaseException as exc:
                primary = exc
                raise
            finally:
                try:
                    stream.close()
                except errors.Error as cleanup:
                    if primary is None:
                        raise
                    primary.add_note(f'result stream cleanup: {cleanup}')
                finally:
                    # Even after a lifetime timeout bypasses protocol cleanup, a
                    # retained iterator must not keep the retired lease alive.
                    del stream.output
