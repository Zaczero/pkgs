"""Stream Python records synchronously into binary COPY on the caller thread."""

from __future__ import annotations

from typing import TYPE_CHECKING

from gres._copy_rows import _row_encoder
from gres._copy_target import END, HEADER, destination_sync
from gres._sync_bridge import as_backend, run_sync
from gres._sync_copy import transfer_sync

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable

    from gres._adapters import BindingsByType
    from gres._command import Command
    from gres._deadline import InheritType
    from gres._identifier import Identifier
    from gres._lib import EncodedBatch, RowEncoder
    from gres._sync_executor import _SyncSessionExecutor


def _sync_chunks(
    rows: Iterable[object], encoder: RowEncoder
) -> Generator[bytes | EncodedBatch, None, None]:
    yield HEADER
    it = iter(rows)
    while (batch := encoder.next_block(it)) is not None:
        yield batch
    yield END


def copy_from_rows_sync(
    actor: _SyncSessionExecutor,
    table: str | Identifier,
    rows: Iterable[object],
    columns: tuple[str, ...],
    timeout: float | InheritType | None,
    bindings: BindingsByType,
) -> Command:
    with destination_sync(actor, table, columns, timeout, qualified_values=True) as (
        owner,
        backend,
        dest,
        expires,
    ):
        encoder = run_sync(
            _row_encoder(
                as_backend(backend, expires),
                dest,
                bindings,
                actor._connection._max_value_bytes,
            )
        )
        chunks = _sync_chunks(rows, encoder)
        try:
            return transfer_sync(
                owner, backend, dest.target.copy_sql, chunks, expires=expires
            )
        finally:
            chunks.close()
