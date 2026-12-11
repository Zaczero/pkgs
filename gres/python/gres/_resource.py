"""Live resources cannot be reconstructed from a snapshot of their Python attributes."""

from collections.abc import Awaitable, Callable
from typing import Never, SupportsIndex

from gres import errors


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


class SessionResource:
    __slots__ = ()

    def __reduce_ex__(self, protocol: SupportsIndex, /) -> Never:
        raise TypeError(
            f'{type(self).__name__} owns session state and cannot be copied or pickled'
        )
