"""Prepare selected GeoArrow fields for a single COPY without issuing catalog SQL mid-transfer."""

from __future__ import annotations

from types import EllipsisType
from typing import TYPE_CHECKING, TypeAlias

from gres import errors
from gres._arrow_nested import ColumnConversion, FieldPath, leaves, rewrite
from gres._geoarrow import declared, spatial_field
from gres._postgis import fixed_srid

if TYPE_CHECKING:
    from collections.abc import Iterator

    from arro3.core import Array, Field, RecordBatch, Schema

    from gres._composite import Records
    from gres._copy_spatial import SpatialDestination
    from gres._copy_target import Destination
    from gres._lib import Entry, SessionHandle
    from gres._postgis import SpatialPlan


_TargetPath: TypeAlias = tuple[str | EllipsisType | None, ...]


def _matches(target: _TargetPath, path: FieldPath) -> bool:
    """An SQL array is either a values list in the exact struct or one or more Arrow list axes."""
    for index, part in enumerate(target):
        if part is Ellipsis:
            tail = target[index + 1 :]
            if path[:2] == ('values', None):
                return _matches(tail, path[2:])
            for depth, axis in enumerate(path, 1):
                if axis is not None:
                    break
                if _matches(tail, path[depth:]):
                    return True
            return False
        if not path or path[0] != part:
            return False
        path = path[1:]
    return not path


class SpatialInput:
    def __init__(self, destination: SpatialDestination) -> None:
        self.destination = destination
        self.previous: Schema | None = None
        self.columns: list[tuple[int, ColumnConversion]] = []
        self.paths: dict[_TargetPath, tuple[str, str | None, int]] = {}

    @classmethod
    def for_target(
        cls, dest: Destination, records: Records | None
    ) -> SpatialInput | None:
        from gres._copy_spatial import SpatialDestination

        namespace = None
        paths: dict[_TargetPath, tuple[str, str | None, int]] = {}

        def visit(
            entry: Entry, path: _TargetPath, column: str | None, modifier: int
        ) -> None:
            nonlocal namespace
            if entry.element:
                path += (Ellipsis,)
            if spatial := entry.spatial_type:
                namespace, family = spatial
                paths[path] = (family, column, modifier)
            elif records and (edge := entry.range_child) is not None:
                child, multi = edge
                subtype = records.types[child]
                for part in (None,) if multi else ('lower', 'upper'):
                    visit(subtype, (*path, part), None, subtype.value_modifier)
            elif records and (r := entry.record_oid) is not None:
                for name, oid, m in records.attributes[r]:
                    visit(records.types[oid], (*path, name), None, m)

        for name, oid in zip(dest.columns, dest.oids, strict=True):
            if entry := dest.catalog.get(oid):
                visit(entry, (name,), name, entry.value_modifier)
        if namespace is None:
            return None
        spatial = cls(dest.spatial or SpatialDestination(namespace, None, {}))
        spatial.paths = paths
        return spatial

    def fields(
        self, schema: Schema
    ) -> Iterator[tuple[FieldPath, Field, str, str | None, int]]:
        for i in range(len(schema)):
            root = schema.field(i)
            for path, field in leaves(root, (root.name,)):
                if spatial_field(field):
                    for sql_path, target in self.paths.items():
                        if _matches(sql_path, path):
                            yield path, field, *target
                            break

    async def prepare(self, backend: SessionHandle, schema: Schema | None) -> None:
        required = (
            self.paths.values()
            if schema is None
            else ((family, col, m) for _, _, family, col, m in self.fields(schema))
        )
        columns: set[str] = set()
        for _, column, modifier in required:
            if column is not None:
                columns.add(column)
            else:
                self.destination.modifiers.add(modifier)
        await self.destination.prepare(backend, None if schema is None else columns)

    def layout(self, schema: Schema) -> Schema:
        from functools import partial

        from arro3.core import DataType, Field

        wire = schema
        replacements: dict[FieldPath, ColumnConversion] = {}
        for path, field, family, column, modifier in self.fields(schema):
            plan = self.destination.model(field.name)
            gm = plan.gm
            assert gm is not None
            value = declared(gm, field, family, errors.EncodingError)
            geography = family == 'geography'
            if geography and value.crs is None:
                raise errors.EncodingError(
                    'PostGIS geography needs a declared coordinate frame'
                )
            srid = (
                self.destination.fixed.get(column)
                if column is not None
                else fixed_srid(modifier)
            )
            if srid is not None and value.crs is None:
                raise errors.EncodingError(
                    f'column {field.name!r} needs a declared frame for destination SRID {srid}'
                )
            if srid is None and value.crs is not None:
                srid = plan.destination_srid(value.crs)
            convention = 'postgis_geography' if geography else None
            if srid is not None:
                # Check the destination against the declared Space even for an empty stream.
                try:
                    value.to_wkb_column(srid=srid, srids=plan, convention=convention)
                except (gm.GeometryError, gm.GeometryTypeError) as exc:
                    raise errors.EncodingError(
                        f'column {field.name!r} conflicts with destination SRID {srid}: {exc}'
                    ) from exc
            wire_field = Field(
                field.name,
                DataType.large_binary(),
                field.nullable,
                metadata={b'gres.postgis': family.encode('ascii')}
                | {
                    key: value
                    for key, value in field.metadata.items()
                    if key.startswith((b'gres.domain.', b'gres.postgres.'))
                },
            )
            replacements[path] = ColumnConversion(
                wire_field, partial(_encode, plan, field.name, srid, convention)
            )
        self.columns = []
        if replacements:
            for i in range(len(schema)):
                root = schema.field(i)
                if conversion := rewrite(
                    root, (root.name,), replacements, failure=errors.EncodingError
                ):
                    self.columns.append((i, conversion))
                    wire = wire.set(i, conversion.field)
        self.previous = schema
        return wire

    def convert(self, batch: RecordBatch) -> RecordBatch:
        try:
            if self.previous is None or not batch.schema.equals(self.previous):
                self.layout(batch.schema)
            for i, conversion in self.columns:
                batch = batch.set_column(  # pyright: ignore[reportUnknownMemberType] - arro3 also accepts untyped foreign arrays.
                    i, conversion.field, conversion.apply(batch.column(i))
                )
            return batch
        finally:
            # Do not transfer borrowed arrays to the caller inside an exception traceback.
            del batch


def _encode(
    plan: SpatialPlan,
    name: str,
    srid: int | None,
    convention: str | None,
    source: Array,
) -> Array:
    from arro3.core import Array

    gm = plan.gm
    assert gm is not None
    try:
        values = gm.from_arrow(source)
        return Array.from_arrow(
            values.to_wkb_column(srid=srid, srids=plan, convention=convention)
        )
    except (gm.GeometryError, gm.GeometryTypeError) as exc:
        raise errors.EncodingError(
            f'cannot encode GeoArrow field {name!r}: {exc}'
        ) from exc
