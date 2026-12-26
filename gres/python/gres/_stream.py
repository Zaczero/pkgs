"""Exclusive ownership, read deadlines and bounded cleanup for a pull-driven result stream."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Protocol, Self, TypeVar

from gres import errors
from gres._deadline import InheritType, deadline, duration, earlier, expires_after
from gres._resource import SessionResource

if TYPE_CHECKING:
    from gres._connection import Connection
    from gres._executor import Executor, _SessionExecutor
    from gres._lib import Projection, RowBatch, SessionHandle
_T = TypeVar('_T')
_Plan = TypeVar('_Plan')
_T_co = TypeVar('_T_co', covariant=True)


def fetch_count(fetch_size: int | None) -> int:
    if fetch_size is not None and (type(fetch_size) is not int or fetch_size <= 0):
        raise ValueError('fetch_size must be a positive integer or None')
    # Execute counts are signed int32; requesting fewer than an enormous upper bound is valid.
    return 0 if fetch_size is None else min(fetch_size, 2**31 - 1)


class Source(Protocol[_T_co]):
    async def read(self) -> _T_co | None: ...
    async def close(self) -> None: ...


class Reader(SessionResource, AsyncIterator[_T]):
    def __init__(
        self,
        db: Connection,
        backend: SessionHandle,
        output: Source[_T],
        expires: float | None,
        read_timeout: float | None,
        *,
        resumable: bool = False,
    ) -> None:
        self.db = db
        self.backend = backend
        self.output = output
        self.expires = expires
        self.expired = False
        self.read_timeout = read_timeout
        # A resumable source buffers independently of its reader, so abandoning a read
        # leaves the session intact. The unfinished read is kept: its result may already
        # be set when cancellation reaches the caller, and must reach the next read.
        self.resumable = resumable
        self.pending: asyncio.Future[_T | None] | None = None
        self.done = False
        self.closed = False
        self.reading = False

    def __aiter__(self) -> Self:
        return self

    def check_deadline(self) -> None:
        if (
            self.expires is not None
            and asyncio.get_running_loop().time() >= self.expires
        ):
            self.db._retire()
            # This deadline has ended delivery. Closing still abandons a pending
            # read, but must not report the same failure a second time.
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
        self.db._check_loop()
        if self.closed or self.reading:
            raise errors.InterfaceError(
                'result stream is closed or another read is active'
            )
        # Source EOF can leave prefetched Arrow batches to deliver; expiry cannot.
        if self.expired:
            raise StopAsyncIteration
        if self.expires is not None:
            self.check_deadline()

    async def __anext__(self) -> _T:
        self.check_readable()
        if self.done:
            raise StopAsyncIteration
        self.reading = True
        try:
            if self.resumable:
                pending = self.pending
                if pending is None:
                    pending = self.pending = asyncio.ensure_future(self.output.read())
                try:
                    chunk = await asyncio.shield(pending)
                except asyncio.CancelledError:
                    raise
                except BaseException:
                    self.pending = None
                    raise
                self.pending = None
            else:
                async with deadline(self.read_timeout, backend=self.backend):
                    try:
                        chunk = await self.output.read()
                    except asyncio.CancelledError:
                        self.done = True
                        self.db._retire()
                        raise
            self.check_deadline()
        except errors.DecodingError as primary:
            # The native sink consumed a field but still owns the unfinished portal.
            # Close under its cleanup budget before reporting the conversion failure.
            self.done = True
            try:
                await self._close_output()
            except errors.Error as cleanup:
                primary._connection_invalidated = self.backend.retiring
                primary.add_note(f'result stream cleanup: {cleanup}')
            raise
        except errors.Error as exc:
            # An expired read budget at admission did not consume the active portal.
            self.done = not (
                isinstance(exc, errors.TimeoutError)
                and exc.dispatch_state == 'not_sent'
                and not exc.connection_invalidated
            )
            if exc.connection_invalidated:
                self.db._retire()
            self.check_deadline()
            raise
        finally:
            self.reading = False
        if chunk is None:
            self.done = True
            raise StopAsyncIteration
        return chunk

    async def close(self) -> None:
        self.abandon()
        self.check_deadline()
        if self.done:
            return
        if self.reading:
            self.db._retire()
            raise errors.InterfaceError('stream context exited with an unfinished read')
        await self._close_output()

    def abandon(self) -> None:
        """Refuse further reads and drop an unfinished resumable read."""
        self.closed = True
        if self.pending is not None:
            self.pending.cancel()
            self.pending = None

    async def _close_output(self) -> None:
        in_tx = self.backend.in_transaction
        try:
            async with self.db._cleanup():
                await self.output.close()
        except (TimeoutError, errors.ConnectionError) as exc:
            self.db._retire()
            if in_tx:
                raise errors.TransactionLostError(
                    'transaction lost while closing unread result stream'
                ) from exc
            if not isinstance(exc, errors.Error):
                raise errors.TimeoutError(
                    'result stream cleanup timed out', sent=True, invalidated=True
                ) from exc
            raise


class Rows(SessionResource, AsyncIterator[Any]):
    """Await only to refill; pull one final row from the native batch on the calling task."""

    def __init__(self, reader: Reader[RowBatch], plan: Projection) -> None:
        self.reader: Reader[RowBatch] | None = reader
        self.plan: Projection | None = plan
        self.pending: RowBatch | None = None
        self.first_result: Callable[[], None] | None = None

    async def __anext__(self) -> Any:
        reader = self.reader
        if reader is None or self.plan is None:
            raise errors.InterfaceError('result stream is closed')
        reader.check_readable()
        if not self.pending:
            batch = await anext(reader)
            if self.plan is None:  # pyright: ignore[reportUnnecessaryComparison] - context exit can release it during await.
                raise errors.InterfaceError('result stream is closed')
            self.pending = batch
        try:
            row = self.pending.take_one(self.plan)
        except StopAsyncIteration as exc:
            raise RuntimeError('row conversion raised StopAsyncIteration') from exc
        except errors.Error as exc:
            exc._mark_dispatch('possibly_sent')
            raise
        if self.first_result is not None:
            reader.check_deadline()
            self.first_result()
            self.first_result = None
        if reader.expires is not None:
            reader.check_deadline()
        return row

    def _release(self) -> None:
        self.reader = self.plan = self.pending = self.first_result = None


@asynccontextmanager
async def open_stream(
    resource: Executor,
    start: Callable[
        [_SessionExecutor, SessionHandle], Awaitable[tuple[Source[_T], _Plan]]
    ],
    timeout: float | InheritType | None,
    *,
    idle_subscription: bool = False,
) -> AsyncGenerator[tuple[Reader[_T], _Plan], None]:
    # INHERIT applies the operation timeout to the start and to each read. An explicit
    # timeout is the whole stream's budget, consumer pauses included; None disables it.
    inherited = isinstance(timeout, InheritType)
    expires = None if inherited else expires_after(duration(timeout, 'timeout'))
    start_by = (
        earlier(expires, expires_after(resource._query_timeout))
        if inherited or idle_subscription
        else expires
    )
    async with resource._borrow(start_by) as actor:
        db = actor._connection
        loop = db._check_loop()
        if db._owner is not None and db._owner._expires is not None:
            parent = db._owner._expires
            expires = parent if expires is None else min(expires, parent)
        async with db._use(None, expires=start_by) as (_, backend):
            try:
                output, plan = await start(actor, backend)
            except errors.Error as exc:
                exc._mark_dispatch('not_sent')
                raise
            # No Python task timeout crosses yield into application code. A scope
            # timer only closes admission and wakes any in-flight native reader.
            if db._clock is not None:
                db._clock.reschedule(None)
            stream = Reader(
                db,
                backend,
                output,
                expires,
                db._operation_timeout if inherited and not idle_subscription else None,
                resumable=idle_subscription,
            )
            timer = None if expires is None else loop.call_at(expires, db._expire)
            try:
                yield stream, plan
            except BaseException as primary:
                if isinstance(primary, asyncio.CancelledError):
                    stream.abandon()
                    db._retire()
                else:
                    try:
                        await stream.close()
                    except errors.Error as cleanup:
                        primary.add_note(f'stream cleanup: {cleanup}')
                raise
            else:
                await stream.close()
            finally:
                if timer is not None:
                    timer.cancel()
