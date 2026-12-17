"""Pull inputs on the caller's task without reading ahead or mistaking cancellation for EOF."""

import asyncio
from collections.abc import AsyncIterable, AsyncIterator, Iterable
from typing import TypeVar

_T = TypeVar('_T')


async def iterate(
    source: Iterable[_T] | AsyncIterable[_T],
) -> AsyncIterator[_T]:
    # A producer may catch CancelledError and return, yield another item or
    # fail during cleanup. None of those authorize committing the prefix.
    # Only count cancellation requests made since we started this input.
    task = asyncio.current_task()
    assert task is not None
    cancellations = task.cancelling()
    try:
        if isinstance(source, AsyncIterable):
            async for chunk in source:
                try:
                    if task.cancelling() > cancellations:
                        raise asyncio.CancelledError
                    yield chunk
                finally:
                    del chunk  # Release borrowed buffers before the next pull.
        else:
            for chunk in source:
                if task.cancelling() > cancellations:
                    raise asyncio.CancelledError
                yield chunk
    except (asyncio.CancelledError, GeneratorExit):
        raise
    except BaseException as exc:
        if task.cancelling() > cancellations:
            raise asyncio.CancelledError from exc
        raise
    if task.cancelling() > cancellations:
        raise asyncio.CancelledError
