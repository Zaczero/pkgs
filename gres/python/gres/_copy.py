"""Transfer raw COPY buffers between the session and caller-owned producers or consumers."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from gres import errors
from gres._command import Command
from gres._iteration import iterate
from gres._lib import EncodedBatch

if TYPE_CHECKING:
    from collections.abc import AsyncIterable, Iterable

    from gres._executor import _SessionExecutor
    from gres._lib import LiteralChecks, SessionHandle

_Buffer = bytes | bytearray | memoryview


async def transfer(
    actor: _SessionExecutor,
    backend: SessionHandle,
    sql: str,
    chunks: Iterable[_Buffer | EncodedBatch] | AsyncIterable[_Buffer | EncodedBatch],
    checks: LiteralChecks | None = None,
) -> Command:
    """Start one COPY under an already-owned operation; call the source only after CopyInResponse."""
    sink = await backend.copy_in(sql, checks)
    source = iterate(chunks)
    index = 0
    while True:
        try:
            chunk = await anext(source)
            if isinstance(chunk, (bytes, EncodedBatch)):
                payload = chunk
            else:
                try:
                    payload = memoryview(chunk).tobytes()
                except (TypeError, ValueError, BufferError) as exc:
                    error = errors.EncodingError(
                        f'chunks[{index}] must provide a readable bytes-like buffer'
                    )
                    error._dispatch_state = 'possibly_sent'
                    error._connection_invalidated = False
                    error._phase = 'encode'
                    raise error from exc
        except StopAsyncIteration:
            break
        except asyncio.CancelledError:
            raise
        except BaseException as primary:
            # Preserve the producer exception; a synchronized CopyFail also leaves the
            # outer transaction aborted until its owner rolls back or restores a savepoint.
            try:
                async with actor._connection._cleanup():
                    await sink.finish(True)
            except errors.ServerError as abort:
                if abort.sqlstate != '57014':
                    primary.add_note(f'PostgreSQL rejected COPY: {abort}')
            except (errors.Error, TimeoutError) as cleanup:
                actor._connection._closed = True
                backend.retire()
                primary.add_note(f'COPY session closed during cleanup: {cleanup}')
            raise
        if isinstance(payload, EncodedBatch):
            await sink.write_batch(payload)
        else:
            await sink.write(payload)
        index += 1
    return Command(await sink.finish(False))
