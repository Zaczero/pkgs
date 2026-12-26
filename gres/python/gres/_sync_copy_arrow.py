"""Destination-directed synchronous Arrow COPY on the caller thread."""

from __future__ import annotations

from typing import TYPE_CHECKING

from gres import errors
from gres._command import Command
from gres._copy_arrow import _batch_encoder, _BatchEncoder, _Producer
from gres._copy_target import END, HEADER, destination_sync
from gres._deadline import sync_remaining
from gres._sync_bridge import as_backend, run_sync
from gres._sync_copy import transfer_sync

if TYPE_CHECKING:
    from collections.abc import Generator

    from gres._identifier import Identifier
    from gres._lib import EncodedBatch
    from gres._sync_executor import _SyncSessionExecutor


def _sync_arrow_chunks(
    producer: _Producer,
    encoder: _BatchEncoder,
) -> Generator[bytes | EncodedBatch, None, None]:
    yield HEADER
    while (block := producer.pull(encoder)) is not None:
        yield block
    yield END


def copy_from_arrow_sync(
    actor: _SyncSessionExecutor,
    table: str | Identifier,
    source: object,
    columns: tuple[str, ...] | None,
    timeout: float | None,
) -> Command:
    db = actor._connection
    producer = _Producer(source)
    schema = None
    infer = columns is None
    try:
        if columns is None:
            # Hold the same admission guard as a query: a schema provider must
            # not move the destination into a different transaction.
            with db._use(actor, timeout) as (_, _, deadline):
                db._phase = 'discovery'
                schema, columns = producer.infer()
                timeout = sync_remaining(deadline)
                if timeout == 0:
                    if (scope := db._owner) is not None:
                        scope._check_expiry(db)
                    raise errors.TimeoutError('operation deadline expired', sent=False)
            if columns is None:
                return Command('COPY 0')
        with destination_sync(actor, table, columns, timeout) as (
            owner,
            backend,
            dest,
            expires,
        ):
            adapted = as_backend(backend, expires)
            encoder = run_sync(_batch_encoder(adapted, dest, db._max_value_bytes))
            if not infer:
                schema = producer.open()
            if encoder.spatial is not None:
                run_sync(encoder.spatial.prepare(adapted, schema))
            if schema is not None:
                encoder.check(schema)
            chunks = _sync_arrow_chunks(producer, encoder)
            try:
                return transfer_sync(
                    owner, backend, dest.target.copy_sql, chunks, expires=expires
                )
            finally:
                chunks.close()
    finally:
        producer.closed = True
        producer.release()
