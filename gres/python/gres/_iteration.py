"""Consume synchronous or asynchronous producers on the calling event loop, without read-ahead."""

from collections.abc import AsyncIterable, AsyncIterator, Iterable
from typing import TypeVar

_T = TypeVar('_T')


async def iterate(
    source: Iterable[_T] | AsyncIterable[_T],
) -> AsyncIterator[_T]:
    if isinstance(source, AsyncIterable):
        async for chunk in source:
            yield chunk
    else:
        for chunk in source:
            yield chunk
