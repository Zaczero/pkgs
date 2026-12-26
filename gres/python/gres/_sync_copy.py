"""Transfer raw COPY buffers synchronously between the session and caller-owned producers."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

from gres import errors
from gres._command import Command
from gres._copy import _copy_payload
from gres._lib import EncodedBatch

if TYPE_CHECKING:
    from collections.abc import Iterable

    from gres._buffer import Buffer
    from gres._lib import LiteralChecks, SessionHandle
    from gres._sync_executor import _SyncSessionExecutor


def _remaining(expires: float | None, backend: SessionHandle) -> float | None:
    if expires is None:
        return None
    left = expires - time.monotonic()
    if left <= 0.0:
        raise errors.TimeoutError(
            'operation deadline expired',
            sent=backend.possibly_sent,
            invalidated=backend.retiring,
        )
    return left


def transfer_sync(
    actor: _SyncSessionExecutor,
    backend: SessionHandle,
    sql: str,
    chunks: Iterable[Buffer | EncodedBatch],
    checks: LiteralChecks | None = None,
    *,
    expires: float | None = None,
) -> Command:
    """Start one COPY under an already-owned sync operation; call the source only after CopyInResponse."""
    db = actor._connection
    sink = backend.copy_in_sync(sql, checks, timeout=_remaining(expires, backend))
    writing = False
    try:
        for index, chunk in enumerate(chunks):
            payload = _copy_payload(chunk, index)
            writing = True
            budget = _remaining(expires, backend)
            if isinstance(payload, EncodedBatch):
                sink.write_batch_sync(payload, timeout=budget)
            else:
                sink.write_sync(payload, timeout=budget)
            writing = False
        writing = True
        budget = _remaining(expires, backend)
    except KeyboardInterrupt:
        db._retire()
        raise
    except BaseException as primary:
        # A server rejection delivered by write already synchronized or retired
        # the session. A second finish would close even a reusable connection.
        # A producer may raise the same error type while COPY still needs abort.
        if (
            writing
            and isinstance(primary, errors.Error)
            and (
                isinstance(primary, errors.ServerError)
                or primary.connection_invalidated
            )
        ):
            raise
        try:
            with db._cleanup(backend) as cleanup_budget:
                sink.finish_sync(True, timeout=cleanup_budget)
        except errors.ServerError as abort:
            if abort.connection_invalidated:
                db._retire()
            if abort.sqlstate != '57014':
                primary.add_note(f'PostgreSQL rejected COPY: {abort}')
        except errors.Error as cleanup:
            db._retire()
            primary.add_note(f'COPY session closed during cleanup: {cleanup}')
        except BaseException:
            db._retire()
            raise
        finally:
            db._phase = 'settled'
            if writing and isinstance(primary, errors.TimeoutError):
                # The COPY statement was sent, even if a chunk wasn't.
                primary._dispatch_state = 'possibly_sent'
                primary._connection_invalidated = db._closed
            elif (
                isinstance(primary, errors.Error)
                and primary.phase == 'encode'
                and primary.dispatch_state == 'possibly_sent'
                and primary.connection_invalidated is None
            ):
                primary._connection_invalidated = db._closed
        raise
    else:
        return Command(sink.finish_sync(False, timeout=budget))
    finally:
        # A zero cleanup budget can leave the direct lease inside the sink.
        # Don't let an application retaining its traceback keep that lease.
        del sink
