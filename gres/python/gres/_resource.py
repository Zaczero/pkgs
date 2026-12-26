"""Live resources cannot be reconstructed from a snapshot of their Python attributes."""

import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any, Never, SupportsIndex

from gres import errors


def start_resource_task(
    coro: Coroutine[Any, Any, None], *, name: str
) -> asyncio.Task[None]:
    """Schedule an owned resource obligation on the current loop in the caller's context."""
    # These tasks already owe work (such as releasing a physical session slot).
    # The application task factory must not refuse it or run it before the owner
    # has retained the task. Direct Task construction is non-eager by default.
    return asyncio.Task(coro, loop=asyncio.get_running_loop(), name=name)


async def close_context(
    close: Callable[[], Awaitable[None]], resource: str, primary: BaseException | None
) -> None:
    """Preserve a body failure, but never suppress new task cancellation during cleanup."""
    try:
        await close()
    except errors.Error as cleanup:
        if primary is None:
            raise
        primary.add_note(f'{resource} cleanup: {cleanup}')


def close_sync_context(
    close: Callable[[], None], resource: str, primary: BaseException | None
) -> None:
    """Preserve a body failure, while never suppressing KeyboardInterrupt during cleanup."""
    try:
        close()
    except errors.Error as cleanup:
        if primary is None:
            raise
        primary.add_note(f'{resource} cleanup: {cleanup}')


class SessionResource:
    __slots__ = ()

    def __reduce_ex__(self, protocol: SupportsIndex, /) -> Never:
        raise TypeError(
            f'{type(self).__name__} owns session state and cannot be copied or pickled'
        )
