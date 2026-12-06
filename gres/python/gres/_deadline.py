"""Operation-budget admission, including the distinction between inherited and disabled."""

import asyncio
import math
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from enum import Enum
from typing import TYPE_CHECKING, Literal

from gres import errors
from gres._lib import SessionHandle

if TYPE_CHECKING:
    from gres._telemetry import Telemetry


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


def earlier(a: float | None, b: float | None) -> float | None:
    return b if a is None else a if b is None else min(a, b)


_UNTIMED = nullcontext()


def deadline(
    value: float | None,
    *,
    backend: SessionHandle | None = None,
    waiting: str = 'opening',
) -> AbstractAsyncContextManager[asyncio.Timeout | None]:
    """Arm the caller-task timer only when there is a deadline to enforce.

    Without a backend, `waiting` names what the caller was waiting for in the message.
    """
    return _UNTIMED if value is None else _timed(value, backend, waiting)


_POOL_CHECKOUT_EXPIRED = (
    'pool checkout deadline expired; if you already hold a lease, use the '
    'checked-out connection or transaction instead of calling the pool again'
)


@asynccontextmanager
async def _timed(
    value: float, backend: SessionHandle | None, waiting: str
) -> AsyncGenerator[asyncio.Timeout, None]:
    if value == 0:
        raise errors.TimeoutError(
            _POOL_CHECKOUT_EXPIRED
            if waiting == 'pool checkout'
            else 'deadline expired before dispatch',
            sent=False,
        )
    clock = asyncio.timeout(value)
    try:
        async with clock:
            yield clock
    except TimeoutError as exc:
        if not clock.expired():
            raise
        if backend is not None:
            message = 'operation deadline expired'
        elif waiting == 'pool checkout':
            message = _POOL_CHECKOUT_EXPIRED
        else:
            message = f'{waiting} deadline expired'
        raise errors.TimeoutError(
            message,
            sent=backend is not None and backend.possibly_sent,
            invalidated=backend is not None and backend.retiring,
        ) from exc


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
