"""Stream Python records into binary COPY; producers run on the operation's asyncio task."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable
from functools import partial
from typing import TYPE_CHECKING

from gres import errors
from gres._composite import Records
from gres._copy import transfer
from gres._copy_spatial import SpatialDestination
from gres._copy_target import END, HEADER, destination
from gres._identifier import Identifier
from gres._iteration import iterate
from gres._lib import RowEncoder
from gres._pgvalue import PgValue

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Iterable

    from gres._adapters import BindingsByType
    from gres._command import Command
    from gres._copy_target import Destination
    from gres._deadline import InheritType
    from gres._executor import _SessionExecutor
    from gres._lib import EncodedBatch, Entry, SessionHandle


async def _chunks(
    rows: Iterable[object] | AsyncIterable[object], encoder: RowEncoder
) -> AsyncGenerator[bytes | EncodedBatch, None]:
    yield HEADER
    if isinstance(rows, AsyncIterable):
        loop = asyncio.get_running_loop()
        started = loop.time()
        # Check each async pull, not just full buffers: after cancellation a
        # producer can yield one small row and then block on the next pull.
        async for row in iterate(rows):
            full = encoder.push(row)
            del row
            if full or loop.time() - started >= 0.002:
                batch = encoder.take()
                assert batch is not None
                yield batch
                started = loop.time()
        if (last := encoder.take()) is not None:
            yield last
    else:
        it = iter(rows)
        while (batch := encoder.next_block(it)) is not None:
            yield batch
    yield END


async def _row_encoder(
    backend: SessionHandle,
    dest: Destination,
    bindings: BindingsByType,
    max_value_bytes: int | None,
) -> RowEncoder:
    """Plan one binary encoder per destination column.

    Runs any catalog discovery on `backend`, inside the COPY transaction.
    Synchronous callers pass `as_backend(...)` and drive this with `run_sync`.
    """
    fields: list[
        tuple[
            str,
            Entry,
            object,
            Callable[[object], object] | None,
            Callable[[object], bytes] | None,
        ]
    ] = []
    selected = (
        {
            oid: bindings.field(entry, output=False)
            for oid, entry in dest.catalog.items()
        }
        if bindings.by_name
        else {}
    )
    roots = {
        oid
        for oid, entry in dest.catalog.items()
        if entry.container_oid is not None
        and not ((f := selected.get(oid)) and f.wire)
    }
    records = (
        await Records.discover(
            backend,
            dest.catalog,
            bindings,
            inputs=roots,
            max_value_bytes=max_value_bytes,
        )
        if roots
        else None
    )
    namespace = (
        records.spatial_namespace(roots, bindings, output=False)
        if records
        else None
    )
    spatial = dest.spatial or (
        SpatialDestination(namespace, None, {}) if namespace else None
    )
    for name, oid in zip(dest.columns, dest.oids, strict=True):
        entry = dest.catalog[oid]
        identity = Identifier(*entry.parts)
        if entry.kind == 'p' or not entry.io.binary_input:
            raise errors.EncodingError(
                f'column {name!r} of type {identity._sql()} does not accept binary COPY input'
            )
        field = selected.get(oid)
        adapt = field.whole if field else None
        leaf = field.leaf if field else None
        if field and (writer := field.wire):
            if not writer.binary:
                raise errors.EncodingError(
                    f'column {name!r} requires a binary encoder for COPY'
                )
            fields.append((
                name,
                entry,
                identity,
                adapt,
                writer.encoder(max_value_bytes),
            ))
            if dest.spatial is not None:
                dest.spatial.columns.pop(name, None)
            continue
        convert = (
            partial(dest.spatial.encode, name)
            if dest.spatial is not None and name in dest.spatial.columns
            else None
        )
        if records and oid in roots:
            if True not in records.formats(entry, bindings, output=False):
                raise errors.EncodingError(
                    f'column {name!r} requires a text record; COPY requires binary input'
                )
            convert = records.encoder(
                entry,
                bindings,
                spatial_input=spatial.attribute if spatial else None,
                leaf=leaf,
            )
        elif (element := entry.element) is not None:
            if not element.io.binary_input:
                raise errors.EncodingError(
                    f'column {name!r} has no binary array element input'
                )
            array = element.codec(max_value_bytes)
            if array is None:
                adapt = field.input(entry) if field else None
                convert = partial(
                    element.copy_opaque,
                    carrier=PgValue,
                    limit=max_value_bytes,
                )
            elif convert is not None or leaf is not None:
                convert = partial(array.encode, convert=convert, adapt=leaf)
            else:
                convert = array.encode
        fields.append((name, entry, identity, adapt, convert))
    if spatial and (spatial.columns or namespace):
        await spatial.prepare(backend, None)
    return RowEncoder(fields, PgValue, max_value_bytes)


async def copy_from_rows(
    actor: _SessionExecutor,
    table: str | Identifier,
    rows: Iterable[object] | AsyncIterable[object],
    columns: tuple[str, ...],
    timeout: float | InheritType | None,
    bindings: BindingsByType,
) -> Command:
    async with destination(actor, table, columns, timeout, qualified_values=True) as (
        owner,
        backend,
        dest,
    ):
        encoder = await _row_encoder(
            backend, dest, bindings, actor._connection._max_value_bytes
        )
        chunks = _chunks(rows, encoder)
        try:
            return await transfer(owner, backend, dest.target.copy_sql, chunks)
        finally:
            await chunks.aclose()
