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

    from gres._buffer import Buffer
    from gres._connection import Connection
    from gres._executor import _SessionExecutor
    from gres._lib import CopyInput, LiteralChecks, SessionHandle


async def _abort(db: Connection, sink: CopyInput, primary: BaseException) -> None:
    # The worker waits for input, not a session request. If cancellation raced
    # a write acknowledgment, it may already be waiting for the next chunk.
    try:
        async with db._cleanup():
            await sink.finish(True)
    except errors.ServerError as abort:
        if abort.connection_invalidated:
            db._retire()
        if abort.sqlstate != '57014':
            primary.add_note(f'PostgreSQL rejected COPY: {abort}')
    except asyncio.CancelledError:
        db._retire()
        raise
    except (errors.Error, TimeoutError) as cleanup:
        db._retire()
        primary.add_note(f'COPY session closed during cleanup: {cleanup}')
    finally:
        # ReadyForQuery or retirement: don't start a second cleanup wait.
        db._phase = 'settled'
        # Local buffer, row and Arrow encoders leave this pending until
        # CopyFail settles. A producer's own completed call keeps its status.
        if (
            isinstance(primary, errors.Error)
            and primary.phase == 'encode'
            and primary.dispatch_state == 'possibly_sent'
            and primary.connection_invalidated is None
        ):
            primary._connection_invalidated = db._closed


async def transfer(
    actor: _SessionExecutor,
    backend: SessionHandle,
    sql: str,
    chunks: Iterable[Buffer | EncodedBatch] | AsyncIterable[Buffer | EncodedBatch],
    checks: LiteralChecks | None = None,
) -> Command:
    """Start one COPY under an already-owned operation; call the source only after CopyInResponse."""
    sink = await backend.copy_in(sql, checks)
    db = actor._connection
    source = iterate(chunks)
    index = 0
    while True:
        try:
            try:
                chunk = await anext(source)
            except StopAsyncIteration:
                break
            if isinstance(chunk, (bytes, EncodedBatch)):
                payload = chunk
            else:
                try:
                    payload = memoryview(chunk).tobytes()
                except (TypeError, ValueError, BufferError) as exc:
                    invalid_buffer = errors.EncodingError(
                        f'chunks[{index}] must provide a readable bytes-like buffer'
                    )
                    invalid_buffer._dispatch_state = 'possibly_sent'
                    invalid_buffer._phase = 'encode'
                    raise invalid_buffer from exc
        except BaseException as primary:
            await _abort(db, sink, primary)
            raise
        try:
            if isinstance(payload, EncodedBatch):
                await sink.write_batch(payload)
            else:
                await sink.write(payload)
        except asyncio.CancelledError as cancelled:
            await _abort(db, sink, cancelled)
            raise
        index += 1
    return Command(await sink.finish(False))
