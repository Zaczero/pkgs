"""Pin typed COPY discovery, conversion and transfer to one transaction and locked relation."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from gres._catalog import describe_types, spatial_types
from gres._copy_spatial import SpatialDestination
from gres._deadline import InheritType, duration
from gres._identifier import Identifier
from gres._lib import CopyTarget

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence

    from gres._executor import _SessionExecutor
    from gres._lib import Entry, SessionHandle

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
    columns: Sequence[str],
    timeout: float | InheritType | None,
    *,
    qualified_values: bool = False,
) -> AsyncGenerator[tuple[_SessionExecutor, SessionHandle, Destination], None]:
    if isinstance(columns, (str, bytes)):
        raise TypeError('columns must be a sequence of distinct column names')
    selected = tuple(columns)
    name = table if isinstance(table, Identifier) else Identifier(table)
    target = CopyTarget(name.parts, selected)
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
        db._use(owner, timeout) as (_, backend),
    ):
        desc = await backend.describe(target.describe_sql, False, False, auto=False)
        oids = desc.params
        needed = sorted(set(oids)) if qualified_values else desc.unknown
        catalog = await describe_types(backend, needed) if needed else {}
        yield owner, backend, Destination(name, selected, target, oids, catalog)
