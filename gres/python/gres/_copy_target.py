"""Pin typed COPY discovery, conversion and transfer to one transaction and locked relation."""

from __future__ import annotations

from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING

from gres._catalog import describe_types, spatial_types
from gres._copy_spatial import SpatialDestination
from gres._deadline import InheritType, duration, sync_remaining
from gres._identifier import Identifier
from gres._lib import CopyTarget
from gres._sync_bridge import as_backend, run_sync

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator

    from gres._executor import _SessionExecutor
    from gres._lib import Entry, SessionHandle
    from gres._sync_executor import _SyncSessionExecutor

HEADER = b'PGCOPY\n\xff\r\n\x00' + bytes(8)
END = b'\xff\xff'


class Destination:
    """Selected fields in wire order. Catalog identities are valid within the locking transaction."""

    def __init__(
        self,
        name: Identifier,
        columns: tuple[str, ...],
        target: CopyTarget,
        oids: list[int],
        catalog: dict[int, Entry],
    ) -> None:
        self.columns = columns
        self.target = target
        self.oids = oids
        self.catalog = catalog
        families, namespace = spatial_types(catalog)
        self.spatial = (
            None
            if namespace is None
            else SpatialDestination(
                namespace,
                name,
                {
                    col: (families[oid], catalog[oid].value_modifier)
                    for col, oid in zip(columns, oids, strict=True)
                    if oid in families
                },
            )
        )


@asynccontextmanager
async def destination(
    actor: _SessionExecutor,
    table: str | Identifier,
    columns: tuple[str, ...],
    timeout: float | InheritType | None,
    *,
    qualified_values: bool = False,
) -> AsyncGenerator[tuple[_SessionExecutor, SessionHandle, Destination], None]:
    name = table if isinstance(table, Identifier) else Identifier(table)
    target = CopyTarget(name.parts, columns)
    db = actor._connection
    db._check_loop()
    budget = (
        db._operation_timeout
        if isinstance(timeout, InheritType)
        else duration(timeout, 'timeout')
    )
    from gres._transaction import implicit_transaction

    async with (
        implicit_transaction(actor, budget) as owner,
        db._use(timeout) as (_, backend),
    ):
        desc = await backend.describe(target.describe_sql, False, False, auto=False)
        oids = desc.params
        needed = sorted(set(oids)) if qualified_values else desc.unknown
        catalog = await describe_types(backend, needed) if needed else {}
        yield owner, backend, Destination(name, columns, target, oids, catalog)


@contextmanager
def destination_sync(
    actor: _SyncSessionExecutor,
    table: str | Identifier,
    columns: tuple[str, ...],
    timeout: float | InheritType | None,
    *,
    qualified_values: bool = False,
) -> Generator[
    tuple[_SyncSessionExecutor, SessionHandle, Destination, float | None], None, None
]:
    name = table if isinstance(table, Identifier) else Identifier(table)
    target = CopyTarget(name.parts, columns)
    db = actor._connection
    db._check_process()
    budget = (
        db._operation_timeout
        if isinstance(timeout, InheritType)
        else duration(timeout, 'timeout')
    )
    from gres._sync_transaction import implicit_sync_transaction

    with (
        implicit_sync_transaction(actor, budget) as owner,
        db._use(owner, timeout) as (_, backend, expires),
    ):
        desc = backend.describe_sync(
            target.describe_sql,
            False,
            False,
            auto=False,
            timeout=sync_remaining(expires),
        )
        oids = desc.params
        needed = sorted(set(oids)) if qualified_values else desc.unknown
        catalog = (
            run_sync(describe_types(as_backend(backend, expires), needed))
            if needed
            else {}
        )
        yield owner, backend, Destination(name, columns, target, oids, catalog), expires
