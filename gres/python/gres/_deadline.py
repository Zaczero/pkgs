"""Operation-budget admission, including the distinction between inherited and disabled."""

import asyncio
import math
import time
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from enum import Enum
from typing import TYPE_CHECKING, Literal

from gres import errors
from gres._lib import SessionHandle

if TYPE_CHECKING:
    from gres._telemetry import Telemetry
    from gres._transaction import Transaction


class InheritType(Enum):
    """Type of `INHERIT`, for annotating a timeout that a wrapper forwards unchanged."""

    INHERIT = 0


INHERIT = InheritType.INHERIT
"""Default for a per-call timeout: use the connection or pool `operation_timeout`. `None` disables the deadline."""


def duration(value: float | None, setting: str) -> float | None:
    if value is not None and (not math.isfinite(value) or value < 0):
        raise errors.ConfigurationError(f'{setting} must be finite and nonnegative')
    return value


def expires_after(seconds: float | None) -> float | None:
    """Start a monotonic budget once, before any session acquisition."""
    return None if seconds is None else asyncio.get_running_loop().time() + seconds


def remaining(expires: float | None) -> float | None:
    return (
        None
        if expires is None
        else max(0.0, expires - asyncio.get_running_loop().time())
    )


def sync_expires_after(seconds: float | None) -> float | None:
    """Start a monotonic budget once for synchronous operations, before session acquisition."""
    return None if seconds is None else time.monotonic() + seconds


def sync_remaining(expires: float | None) -> float | None:
    return None if expires is None else max(0.0, expires - time.monotonic())


def earlier(a: float | None, b: float | None) -> float | None:
    return b if a is None else a if b is None else min(a, b)


UNTIMED = nullcontext()


def deadline(
    value: float | None,
    *,
    backend: SessionHandle | None = None,
    scope: 'Transaction | None' = None,
    waiting: str = 'opening',
    unavailable: bool = False,
) -> AbstractAsyncContextManager[asyncio.Timeout | None]:
    """Arm the caller-task timer only when there is a deadline to enforce.

    Without a backend, `waiting` names what the caller was waiting for in the message.
    Set `unavailable` for opening or checkout, not for operations or cleanup.
    """
    return (
        UNTIMED
        if value is None
        else _timed(value, backend, scope, waiting, unavailable)
    )


@asynccontextmanager
async def _timed(
    value: float,
    backend: SessionHandle | None,
    scope: 'Transaction | None',
    waiting: str,
    unavailable: bool,
) -> AsyncGenerator[asyncio.Timeout, None]:
    if value == 0:
        failure = errors.TimeoutError('deadline expired before dispatch', sent=False)
        failure._database_unavailable = unavailable
        if scope is not None:
            failure._transaction_aborted = scope._requires_rollback()
        raise failure
    clock = asyncio.timeout(value)
    cancelled = False
    try:
        async with clock:
            try:
                yield clock
            except asyncio.CancelledError:
                cancelled = True
                raise
    except TimeoutError as exc:
        # Only translate a cancellation converted by this clock, never a
        # producer's own TimeoutError raised while unwinding.
        if not cancelled or not clock.expired():
            raise
        if backend is not None:
            message = 'operation deadline expired'
        else:
            message = f'{waiting} deadline expired'
        failure = errors.TimeoutError(
            message,
            sent=backend is not None and backend.possibly_sent,
            invalidated=backend is not None and backend.retiring,
        )
        failure._database_unavailable = unavailable
        if scope is not None:
            failure._transaction_aborted = scope._requires_rollback()
        raise failure from exc


CleanupAction = Literal[
    'connection', 'arrow_producer', 'pool', 'pool_startup', 'pool_connection'
]
"""The `gres.cleanup.action` attribute of an expired cleanup wait."""

_CLEANUP_SUBJECTS: dict[CleanupAction, str] = {
    'connection': 'connection',
    'arrow_producer': 'connection and Arrow producer',
    'pool': 'pool',
    'pool_startup': 'pool startup',
    'pool_connection': 'pool connection',
}


async def observe_cleanup(
    task: asyncio.Task[None],
    budget: float,
    action: CleanupAction,
    signals: 'Telemetry | None',
) -> None:
    # Timeout bounds the observer, not the resource owner. Repeated aclose can observe the same work.
    if not task.done():
        done, _ = await asyncio.wait((task,), timeout=budget)
        if not done:
            if signals is not None:
                signals.cleanup_wait_expired(action)
            exc = errors.TimeoutError(
                f'{_CLEANUP_SUBJECTS[action]} cleanup is still pending', sent=False
            )
            exc._dispatch_state = None
            raise exc
    task.result()
