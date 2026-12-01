"""Resolve spatial input metadata before COPY pins the session to its data stream."""

from __future__ import annotations

from typing import TYPE_CHECKING

from gres import errors
from gres._identifier import Identifier
from gres._lib import EwkbGeography, EwkbGeometry
from gres._postgis import SpatialPlan, fixed_srid

if TYPE_CHECKING:
    from collections.abc import Callable

    from gres._lib import SessionHandle


class SpatialDestination:
    """The database CRS definitions and fixed column SRIDs available before a typed COPY starts."""

    def __init__(
        self,
        namespace: str,
        table: Identifier | None,
        columns: dict[str, tuple[str, int]],
    ) -> None:
        self.columns = columns
        self.namespace = namespace
        self.table = table
        self.fixed: dict[str, int] = {}
        self.modifiers: set[int] = set()
        self.snapshot: list[list[str | None]] | None = None
        self.plan: SpatialPlan | None = None
        self.denied: str | None = None

    async def prepare(self, backend: SessionHandle, selected: set[str] | None) -> None:
        if selected is not None:
            if selected or self.modifiers:
                await self._discover(backend, selected)
            return
        # A schema-less source may never need computational conversion. Keep every
        # optional catalog read in the savepoint.
        await backend.catalog('SAVEPOINT gres_spatial_catalog')
        try:
            await self._discover(backend, None)
        except errors.ServerError as exc:
            if exc.sqlstate != '42501':
                raise
            await backend.catalog('ROLLBACK TO SAVEPOINT gres_spatial_catalog')
            self.denied = str(exc)
        await backend.catalog('RELEASE SAVEPOINT gres_spatial_catalog')

    async def _discover(
        self, backend: SessionHandle, selected: set[str] | None
    ) -> None:
        # Resolve the same quoted relation that Parse has already locked. The only
        # table-name parameter is data for regclass, not SQL or a search pattern.
        names = self.columns.keys() if selected is None else selected
        columns = {
            name: modifier for name in names if (modifier := self.columns[name][1]) >= 0
        }
        if names:
            assert self.table is not None
            for column, modifier in await backend.catalog(
                'SELECT attname,atttypmod FROM pg_catalog.pg_attribute WHERE attrelid=$1::pg_catalog.regclass AND NOT attisdropped AND attnum>0 AND atttypmod>=0',
                [self.table._sql()],
            ):
                if column is not None and column in names and modifier is not None:
                    columns[column] = int(modifier)
        self.fixed = {
            col: srid
            for col, modifier in columns.items()
            if (srid := fixed_srid(modifier)) is not None
        }
        attributes = {fixed_srid(modifier) for modifier in self.modifiers}
        constrained = len(self.fixed) == len(names) and None not in attributes
        srids = set(self.fixed.values()) | {
            srid for srid in attributes if srid is not None
        }
        constraint = (
            ' WHERE srid IN (' + ','.join(map(str, sorted(srids))) + ')'
            if constrained and srids
            else ''
        )
        table = Identifier(self.namespace, 'spatial_ref_sys')._sql()
        self.snapshot = await backend.catalog(
            f'SELECT srid,auth_name,auth_srid,srtext,proj4text FROM {table}{constraint}'
        )

    def model(self, name: str) -> SpatialPlan:
        if self.plan is None:
            if self.snapshot is None:
                raise errors.EncodingError(
                    f'column {name!r} requires database CRS definitions: {self.denied or "not available"}'
                )
            self.plan = SpatialPlan.from_snapshot(self.snapshot)
            self.snapshot = None
        return self.plan

    def encode(self, name: str, value: object) -> bytes:
        return self.encode_field(
            self.columns[name][0], name, value, self.fixed.get(name)
        )

    def attribute(
        self, family: str, name: str, modifier: int
    ) -> Callable[[object], bytes]:
        """Register a reached field's constraint before COPY; use it only for computational input."""
        self.modifiers.add(modifier)
        return lambda value: self.encode_field(
            family, name, value, fixed_srid(modifier)
        )

    def encode_field(
        self, family: str, name: str, value: object, srid: int | None = None
    ) -> bytes:
        if isinstance(value, (EwkbGeometry, EwkbGeography)):
            return SpatialPlan.exact_bytes(value, family)
        return self.model(name).encode_value(value, family, srid)
