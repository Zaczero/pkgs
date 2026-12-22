"""Arrow import and export for aligned feature snapshots."""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING, Any, Literal, cast, overload

from gometry._arrow import _geoarrow_parse_error, _pyarrow
from gometry._feature_columns import (
    ExportColumn,
    arrow_property_column,
    property_column,
)
from gometry._lib import (
    Geometry,
    GeometryArray,
    GeometryError,
    Space,
    _arrow_stream_reader,
    _ArrowColumn,
    _ArrowColumnBuilder,
    _ArrowGeometryDecoder,
    _ArrowSchema,
    _ArrowStreamReader,
    _ArrowTable,
    _classify_arrow_field,
    _FeaturePropertyColumn,
    _from_arrow_chunks,
    _geometry_from_arrow,
    _snapshot_arrow_c,
)

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping, Sequence
    from types import EllipsisType

    import pyarrow as pa
    from pyarrow import BaseExtensionType

    from gometry._types import (
        ArrowEncoding,
        CrsInput,
        Features,
        SupportsArrowStream,
        _EpochInput,
    )


def _declared_geometry(pa: Any, field: Any) -> bool:
    data_type = field.type
    extension_name = (
        data_type.extension_name
        if isinstance(data_type, pa.BaseExtensionType)
        else (field.metadata or {}).get(b'ARROW:extension:name', b'').decode('utf-8')
    )
    return extension_name.startswith('geoarrow.')


def _geo_metadata(metadata: Mapping[bytes, bytes]) -> dict[str, Any] | None:
    geo = None
    if b'geo' in metadata:
        try:
            geo = json.loads(metadata[b'geo'])
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise _geoarrow_parse_error('invalid geometry schema metadata') from error
        if not isinstance(geo, dict):
            raise _geoarrow_parse_error('invalid geometry schema metadata')
    return geo


def _table_roles(
    names: list[str],
    metadata: Mapping[bytes, bytes],
    candidates: list[str],
    geoarrow_columns: list[str],
    geometry: str | None,
    id_column: Any,
) -> tuple[str, str | None, set[str]]:
    if len(set(names)) != len(names):
        raise GeometryError('Arrow feature tables require unique column names')
    geo = _geo_metadata(metadata)
    if geometry is not None and not isinstance(geometry, str):
        raise TypeError('geometry must be a column name or None')
    if geometry is None:
        primary = geo.get('primary_column') if geo is not None else None
        if primary is not None:
            if not isinstance(primary, str) or primary not in candidates:
                raise _geoarrow_parse_error(
                    'declared primary geometry column is invalid'
                )
            geometry = primary
        elif len(geoarrow_columns) == 1:
            geometry = geoarrow_columns[0]
        elif not geoarrow_columns and len(candidates) == 1:
            geometry = candidates[0]
        elif not candidates and names == ['geometry']:
            geometry = names[0]
        elif not candidates:
            raise TypeError('Arrow table has no geometry-like column')
        else:
            raise GeometryError(
                'select a geometry column when none or several are present'
            )
    elif geometry not in candidates and geometry not in geoarrow_columns:
        raise GeometryError(f'geometry column {geometry!r} is missing or unsupported')
    if id_column is ...:
        encoded_id = metadata.get(b'gometry:feature_id')
        if encoded_id is not None:
            try:
                id_column = encoded_id.decode('utf-8')
            except UnicodeDecodeError as error:
                raise _geoarrow_parse_error(
                    'invalid feature ID column metadata'
                ) from error
        else:
            id_column = None
    if id_column is not None and not isinstance(id_column, str):
        raise TypeError('id_column must be a column name or None')
    if id_column is not None and (id_column not in names or id_column == geometry):
        raise GeometryError(
            f'feature ID column {id_column!r} is missing or is geometry'
        )
    declared = set(geo.get('columns', {})) if geo is not None else set()
    return geometry, id_column, declared


def _validate_arrow_context(
    space: Any,
    crs: Any,
    epoch: Any,
    model: Any,
    interior: Any,
) -> None:
    if space is not None and any(value is not None for value in (crs, epoch, model)):
        raise TypeError(
            'space cannot be combined with non-None crs, epoch, or model arguments'
        )
    if interior is not None and (
        not isinstance(interior, str) or interior not in ('left', 'smaller')
    ):
        raise GeometryError("interior must be 'left' or 'smaller'")


class _TableDecoder:
    """Resolve one schema and keep each geometry field's admission across batches."""

    def __init__(
        self,
        schema: Any,
        first: Any = None,
        *,
        geometry: str | None,
        id_column: Any,
        crs: Any,
        srids: Any,
        epoch: Any,
        model: Any,
        space: Any,
        interior: Literal['left', 'smaller'] | None,
    ) -> None:
        if first is not None:
            schema = _first_schema(schema, first)
        self.schema = schema
        self.extension_indices: set[int] = set()
        names = schema.names
        if isinstance(schema, _ArrowSchema):
            decoders = dict(schema._geometry_decoders())
            geoarrow_columns = schema.geoarrow_columns
        else:
            pa = sys.modules['pyarrow']
            decoders = {}
            geoarrow_columns = []
            for index, field in enumerate(schema):
                decoder = _classify_arrow_field(field)
                if decoder is not None:
                    decoders[field.name] = decoder
                if _declared_geometry(pa, field):
                    geoarrow_columns.append(field.name)
                    if isinstance(field.type, pa.BaseExtensionType):
                        self.extension_indices.add(index)
        self.read_feature_id = id_column is ...
        geometry, id_column, declared = _table_roles(
            names,
            schema.metadata or {},
            list(decoders),
            geoarrow_columns,
            geometry,
            id_column,
        )
        declared.update(geoarrow_columns)

        def required(name: str) -> _ArrowGeometryDecoder:
            if name in decoders:
                return decoders[name]
            # Report the schema error for a declared but unsupported field.
            index = names.index(name)
            if isinstance(schema, _ArrowSchema):
                return schema._geometry_decoder(index)
            return _classify_arrow_field(schema.field(index), required=True)

        if first is not None:
            for _, field in self._batch_declarations(first):
                decoders[field.name] = required(field.name).reconcile(field)
        self.geometry = geometry
        self.geometry_index = names.index(geometry)
        self.id_column = id_column
        self.id_index = None if id_column is None else names.index(id_column)
        primary = required(geometry).stream(
            crs=crs,
            srids=srids,
            epoch=epoch,
            model=model,
            space=space,
            interior=interior,
        )
        self.streams = {self.geometry_index: primary}
        self.properties = [
            (index, name)
            for index, name in enumerate(names)
            if name not in (geometry, id_column)
        ]
        for index, name in self.properties:
            if name in declared:
                self.streams[index] = required(name).stream(srids=srids)

        # Bind attributes to their declarations even on a zero-batch reader.
        self.parts: dict[int, _ArrowColumnBuilder] = {}
        for index, name in enumerate(names):
            if index not in self.streams:
                property_name = None if index == self.id_index else name
                self.parts[index] = (
                    schema._column_builder(index, property_name)
                    if isinstance(schema, _ArrowSchema)
                    else _ArrowColumnBuilder(schema.field(index), property_name)
                )

    def push(self, table: Any, incoming: Any = None, *, first: bool = False) -> None:
        fields = {}
        if incoming is not None and not first:
            for index, field in self._batch_declarations(incoming):
                if index not in self.streams:
                    raise _geoarrow_parse_error(
                        f'record batch changed {field.name!r} to a geometry column'
                    )
                fields[index] = field
        for index, decoder in self.streams.items():
            column = table.column(index)
            decoder.push(
                tuple(column._chunks()) if isinstance(column, _ArrowColumn) else column,
                field=fields.get(index),
            )
        # Snapshot before requesting another batch. A producer can reuse both
        # its attribute and ID buffers, as well as encoded geometry storage.
        for index, parts in self.parts.items():
            parts.push(
                table.column(index), None if incoming is None else incoming.field(index)
            )

    def _column(self, index: int) -> Any:
        if index in self.streams:
            return self.streams[index].finish()
        return self.parts[index].finish()

    def finish(self) -> Features:
        from gometry._types import (
            Features,
            _arrow_feature_ids,
            _snapshot_feature_columns,
        )

        geometries = self._column(self.geometry_index)
        columns = {name: self._column(index) for index, name in self.properties}
        ids = None if self.id_index is None else self._column(self.id_index)
        return Features._from_property_rows(
            geometries,
            _snapshot_feature_columns(columns, len(geometries)),
            _arrow_feature_ids(ids, len(geometries)),
            self.id_column,
            self.schema,
            self.geometry,
        )

    def _batch_declarations(
        self, incoming: Any
    ) -> Generator[tuple[int, Any], None, None]:
        # ExtensionType equality can ignore serialized metadata. Object identity
        # avoids re-parsing shared types but never hides a second declaration.
        schema = self.schema
        if schema.equals(incoming, check_metadata=True):
            for index in self.extension_indices:
                field = incoming.field(index)
                if field.type is not schema.field(index).type:
                    yield index, field
            return
        _check_batch_layout(schema, incoming)
        metadata = incoming.metadata or {}
        declared = schema.metadata or {}
        feature_id = metadata.get(b'gometry:feature_id')
        if (
            self.read_feature_id
            and feature_id is not None
            and feature_id != declared.get(b'gometry:feature_id')
        ):
            raise _geoarrow_parse_error('conflicting record batch feature ID metadata')
        if b'geo' in metadata and _geo_metadata(metadata) != _geo_metadata(declared):
            raise _geoarrow_parse_error('conflicting record batch geometry metadata')

        pa = sys.modules['pyarrow']
        for index, field in enumerate(incoming):
            if not _declared_geometry(pa, field):
                continue
            original = schema.field(index)
            if not original.equals(field, check_metadata=True) or (
                index in self.extension_indices and field.type is not original.type
            ):
                yield index, field


def _check_batch_layout(schema: Any, incoming: Any) -> None:
    if schema.equals(incoming):
        return
    if schema.names != incoming.names:
        raise _geoarrow_parse_error(
            'record batch columns do not match the stream schema'
        )
    # Compare physical storage here; geometry declarations are reconciled by
    # the field decoder (including differently spelled equivalent CRSs).
    pa = sys.modules['pyarrow']
    for original, field in zip(schema, incoming, strict=True):
        if original.equals(field):
            continue
        expected, actual = original.type, field.type
        if _declared_geometry(pa, original) or _declared_geometry(pa, field):
            expected = getattr(expected, 'storage_type', expected)
            actual = getattr(actual, 'storage_type', actual)
        if original.nullable != field.nullable or actual != expected:
            raise _geoarrow_parse_error(
                f'record batch changed the type of {field.name!r}'
            )


def _first_schema(schema: Any, incoming: Any) -> Any:
    # PyArrow readers can put declarations on the first batch instead of
    # the stream. Fill absent declarations only; check overlaps separately.
    if schema.equals(incoming, check_metadata=True):
        return schema
    _check_batch_layout(schema, incoming)
    pa = sys.modules['pyarrow']
    metadata = schema.metadata or {}
    for key in (b'geo', b'gometry:feature_id'):
        if key not in metadata and key in (incoming.metadata or {}):
            metadata[key] = incoming.metadata[key]
            schema = schema.with_metadata(metadata)
    for index, field in enumerate(incoming):
        original = schema.field(index)
        if _declared_geometry(pa, field) and not _declared_geometry(pa, original):
            schema = schema.set(
                index,
                field.with_metadata({
                    **(original.metadata or {}),
                    **(field.metadata or {}),
                }),
            )
    return schema


def _read_tables(
    source: Any,
    *,
    eager: bool,
    geometry: str | None,
    id_column: Any,
    crs: Any,
    srids: Any,
    epoch: Any,
    model: Any,
    space: Any,
    interior: Literal['left', 'smaller'] | None,
) -> Generator[Features, None, None]:
    """Consume each batch once; only publication commits leading missing rows."""
    pa = sys.modules.get('pyarrow')
    if not eager and pa is not None and isinstance(source, pa.Table):
        # A table's C stream exposes one schema. Its PyArrow reader also
        # exposes declarations on the individual arrays in each batch.
        source = source.to_reader()
    pyarrow_reader = pa is not None and isinstance(source, pa.RecordBatchReader)
    if not eager and not pyarrow_reader:
        source = _arrow_stream_reader(source)
    native_reader = isinstance(source, _ArrowStreamReader)
    try:
        schema = source.schema
        batches = iter(source) if native_reader or pyarrow_reader else iter((source,))
        first = next(batches, None) if pyarrow_reader else None
        decoder = _TableDecoder(
            schema,
            None if first is None else first.schema,
            geometry=geometry,
            id_column=id_column,
            crs=crs,
            srids=srids,
            epoch=epoch,
            model=model,
            space=space,
            interior=interior,
        )
        if first is not None:
            decoder.push(first, first.schema, first=True)
            del first
            if not eager:
                yield decoder.finish()
        for batch in batches:
            decoder.push(batch, batch.schema if pyarrow_reader else None)
            del batch
            if not eager:
                yield decoder.finish()
    finally:
        if native_reader:
            source.close()
    if eager:
        yield decoder.finish()


@overload
def from_arrow(
    data: pa.Array | pa.ChunkedArray,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    crs: CrsInput | None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: _EpochInput | None = None,
    model: Literal['planar', 'chart', 'spherical'] | None = None,
    space: None = None,
    interior: Literal['left', 'smaller'] | None = None,
) -> GeometryArray[Geometry | None]: ...


@overload
def from_arrow(
    data: pa.Table | pa.RecordBatch | pa.RecordBatchReader,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    crs: CrsInput | None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: _EpochInput | None = None,
    model: Literal['planar', 'chart', 'spherical'] | None = None,
    space: None = None,
    interior: Literal['left', 'smaller'] | None = None,
) -> Features: ...


@overload
def from_arrow(
    data: object,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    crs: CrsInput | None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: _EpochInput | None = None,
    model: Literal['planar', 'chart', 'spherical'] | None = None,
    space: None = None,
    interior: Literal['left', 'smaller'] | None = None,
) -> GeometryArray[Geometry | None] | Features: ...


@overload
def from_arrow(
    data: pa.Array | pa.ChunkedArray,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    crs: None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: None = None,
    model: None = None,
    space: Space,
    interior: Literal['left', 'smaller'] | None = None,
) -> GeometryArray[Geometry | None]: ...


@overload
def from_arrow(
    data: pa.Table | pa.RecordBatch | pa.RecordBatchReader,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    crs: None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: None = None,
    model: None = None,
    space: Space,
    interior: Literal['left', 'smaller'] | None = None,
) -> Features: ...


@overload
def from_arrow(
    data: object,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    crs: None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: None = None,
    model: None = None,
    space: Space,
    interior: Literal['left', 'smaller'] | None = None,
) -> GeometryArray[Geometry | None] | Features: ...


def from_arrow(
    data: Any,
    *,
    geometry: str | None = None,
    id_column: Any = ...,
    crs: Any = None,
    srids: Any = None,
    epoch: Any = None,
    model: Any = None,
    space: Any = None,
    interior: Literal['left', 'smaller'] | None = None,
) -> Any:
    """Import a geometry array or a geometry-bearing Arrow feature table.

    Parameters
    ----------
    data : Arrow array, table, record batch or stream
        GeoArrow or WKB geometry data, or a table with a geometry column and
        aligned attributes. Arrow C data and stream providers are accepted.
    geometry : str or None, default None
        Geometry column name for a table. When omitted, a declared primary
        geometry or an unambiguous geometry column is selected.
    id_column : str, Ellipsis or None, default ...
        Feature ID column. The default uses recorded ID metadata when present;
        ``None`` treats all non-geometry columns as properties.
    crs : CrsInput or None, default None
        Coordinate reference system to apply to the imported geometry.
    srids : mapping[int, CrsInput] or None, default None
        Resolve nonzero identifiers in GeoArrow WKB storage through this source
        namespace. A supplied mapping disables EPSG fallback.
    epoch : float or None, default None
        Coordinate epoch to apply to the imported geometry.
    model : {"planar", "chart", "spherical"} or None, default None
        Edge model for plain WKB storage without GeoArrow edge metadata.
        GeoArrow extensions declare planar edges when ``edges`` is omitted.
    space : Space or None
        Complete interpretation to assert or apply. Cannot be combined with
        non-``None`` ``crs``, ``epoch``, or ``model`` values.
    interior : {"left", "smaller"} or None, default None
        Select the directed left-side or smaller region for geographic rings.
        Omission uses directed left-side admission.

    Returns
    -------
    GeometryArray or Features
        Arrays become geometry arrays; tables and record-batch streams become
        immutable feature collections.

    Raises
    ------
    CRSError
        If coordinate reference system or epoch metadata is invalid.
    GeometryError
        If feature column names or roles are invalid, geometry data violates
        an invariant, or ``interior`` is invalid for the geometry model.
    ParseError
        If Arrow buffers, geometry metadata, or encoded geometry are malformed.
    TypeError
        If the input or its schema is unsupported.
    OSError
        If an Arrow stream callback fails.
    MemoryError
        If an Arrow stream callback reports allocation failure.
    """
    if isinstance(data, (Geometry, GeometryArray)):
        raise TypeError('from_arrow expects Arrow data; geometry is already decoded')
    _validate_arrow_context(space, crs, epoch, model, interior)
    pa = sys.modules.get('pyarrow')
    table = data
    if pa is None or not isinstance(
        data, (pa.Table, pa.RecordBatch, pa.RecordBatchReader)
    ):
        if pa is None or not isinstance(data, (pa.Array, pa.ChunkedArray)):
            native = _snapshot_arrow_c(
                data,
                table_only=geometry is not None or id_column is not ...,
                crs=crs,
                srids=srids,
                epoch=epoch,
                model=model,
                space=space,
                interior=interior,
            )
            if isinstance(native, GeometryArray):
                return native
            if isinstance(native, _ArrowColumn):
                if geometry is not None or id_column is not ...:
                    raise TypeError(
                        'geometry and id_column require an Arrow feature table'
                    )
                return _from_arrow_chunks(
                    tuple(native._chunks()),
                    crs=crs,
                    srids=srids,
                    epoch=epoch,
                    model=model,
                    space=space,
                    interior=interior,
                )
            table = native
        if not isinstance(table, (_ArrowTable, _ArrowStreamReader)):
            if geometry is not None or id_column is not ...:
                raise TypeError('geometry and id_column require an Arrow feature table')
            return _geometry_from_arrow(
                data,
                crs=crs,
                srids=srids,
                epoch=epoch,
                model=model,
                space=space,
                interior=interior,
            )
    return next(
        _read_tables(
            table,
            eager=True,
            geometry=geometry,
            id_column=id_column,
            crs=crs,
            srids=srids,
            epoch=epoch,
            model=model,
            space=space,
            interior=interior,
        )
    )


@overload
def from_arrow_batches(
    reader: SupportsArrowStream | pa.RecordBatchReader | pa.Table,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    crs: CrsInput | None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: _EpochInput | None = None,
    model: Literal['planar', 'chart', 'spherical'] | None = None,
    space: None = None,
    interior: Literal['left', 'smaller'] | None = None,
) -> Generator[Features, None, None]: ...


@overload
def from_arrow_batches(
    reader: SupportsArrowStream | pa.RecordBatchReader | pa.Table,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    crs: None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: None = None,
    model: None = None,
    space: Space,
    interior: Literal['left', 'smaller'] | None = None,
) -> Generator[Features, None, None]: ...


def from_arrow_batches(
    reader: Any,
    *,
    geometry: str | None = None,
    id_column: Any = ...,
    crs: CrsInput | None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: _EpochInput | None = None,
    model: Literal['planar', 'chart', 'spherical'] | None = None,
    space: Space | None = None,
    interior: Literal['left', 'smaller'] | None = None,
) -> Generator[Features, None, None]:
    """Yield feature snapshots from a caller-owned Arrow record-batch stream.

    Parameters
    ----------
    reader : Arrow record-batch reader, table or stream
        The caller-owned reader, PyArrow table or Arrow C stream provider.
    geometry : str or None, default None
        Geometry column name, or ``None`` to select from metadata or an
        unambiguous geometry column.
    id_column : str, Ellipsis or None, default ...
        Feature ID column. The default uses recorded ID metadata when present;
        ``None`` treats non-geometry columns as properties.
    crs : CrsInput or None, default None
        CRS to attach when the stream schema omits it.
    srids : mapping[int, CrsInput] or None, default None
        Source-local WKB SRID mapping. Each geometry column resolves each
        encountered identifier once across all batches.
    epoch : float or None, default None
        Coordinate epoch to attach when stream metadata omits it.
    model : {"planar", "chart", "spherical"} or None, default None
        Edge model for plain WKB batches without GeoArrow edge metadata.
        GeoArrow extensions declare planar edges when ``edges`` is omitted.
    space : Space or None
        Complete interpretation to assert or apply. Cannot be combined with
        non-``None`` ``crs``, ``epoch``, or ``model`` values.
    interior : {"left", "smaller"} or None, default None
        Select the directed left-side or smaller region for geographic rings.
        Omission uses directed left-side admission.

    Returns
    -------
    generator of Features
        Immutable snapshots in stream order. Close the generator when stopping
        early to release its stream resources. The complete Space is resolved
        from schema metadata, explicit hints, or the first batch's present
        geometry records before that batch is yielded. That Space then governs
        the column. An inferred EWKB CRS does not label plain WKB in later
        batches. Each secondary geometry column has its own Space.
        An empty or all-missing first batch without a declared CRS
        commits an unreferenced Space; declare a CRS upfront if a later batch
        may contain only EWKB SRIDs. A conflicting later batch fails before it
        is yielded, and earlier snapshots remain usable.

    Raises
    ------
    TypeError
        If ``reader`` does not supply a record-batch stream, a field has an
        unsupported extension, or ``space`` is combined with a non-None
        ``crs``, ``epoch``, or ``model``.
    CRSError
        If the stream's coordinate reference system cannot be resolved or a
        batch conflicts with the retained reference frame.
    GeometryError
        If feature column names or roles are invalid, a batch cannot be
        interpreted in the stream's Space, or ``interior`` is unsupported.
    ParseError
        If Arrow buffers, geometry metadata, or encoded geometry are malformed.
    """
    _validate_arrow_context(space, crs, epoch, model, interior)
    pyarrow = sys.modules.get('pyarrow')
    pyarrow_reader = pyarrow is not None and isinstance(
        reader, pyarrow.RecordBatchReader
    )
    if not pyarrow_reader and not callable(getattr(reader, '__arrow_c_stream__', None)):
        raise TypeError('expected an Arrow record-batch stream')

    return _read_tables(
        reader,
        eager=False,
        geometry=geometry,
        id_column=id_column,
        crs=crs,
        srids=srids,
        epoch=epoch,
        model=model,
        space=space,
        interior=interior,
    )


def _row_columns(rows: Sequence[Mapping[str, Any] | None]) -> dict[str, list[Any]]:
    names: dict[str, None] = {}
    for row in rows:
        if row is not None:
            names.update(dict.fromkeys(row))
    return {
        name: [None if row is None else row.get(name) for row in rows] for name in names
    }


def _id_array(pa: Any, ids: Sequence[str | int | float | None]) -> Any:
    if isinstance(ids, _FeaturePropertyColumn):
        values = ids._snapshot(detach=False)
        return property_column(pa, values, 'arrow', '')
    kind: type[int | float | str] | None = None
    minimum = 0
    maximum = 0
    for value in ids:
        if value is None:
            continue
        current = (
            int
            if isinstance(value, int)
            else float
            if isinstance(value, float)
            else str
        )
        if kind is not None and current is not kind:
            raise TypeError('feature IDs have incompatible types for one Arrow column')
        kind = current
        if isinstance(value, int):
            minimum = min(minimum, value)
            maximum = max(maximum, value)
    if kind is None:
        return pa.nulls(len(ids))
    if kind is int:
        if minimum >= 0 and maximum > (1 << 63) - 1:
            return pa.array(ids, type=pa.uint64())
        return pa.array(ids, type=pa.int64())
    if kind is float:
        return pa.array(ids, type=pa.float64())
    return pa.array(ids, type=pa.string())


def _property_columns(features: Features, *, classify: bool = False) -> dict[str, Any]:
    mixed = features._properties._mixed_snapshot(detach=False, classify=classify)
    if mixed is None:
        snapshot = features._properties._column_snapshot(
            detach=False, classify=classify
        )
        if snapshot is not None:
            return _with_export_facts(snapshot) if classify else snapshot
        columns = _row_columns(features._geojson_properties())
        projection = features._properties._projection_snapshot()
    else:
        base_columns, rows, groups, projection = mixed
        columns = (
            _row_columns(rows)
            if base_columns is None
            else (_with_export_facts(base_columns) if classify else dict(base_columns))
        )
        for group in groups:
            columns.update(_with_export_facts(group) if classify else group)
    if projection is not None:
        return {
            name: columns[name] if name in columns else [None] * len(features)
            for name in projection
        }
    return columns


def _with_export_facts(columns: dict[str, Any]) -> dict[str, Any]:
    for name, column in columns.items():
        if isinstance(column, tuple):
            columns[name] = ExportColumn(*column)
    return columns


def _export_columns(
    features: Features,
    *,
    geometry: str | None,
    id_column: str | None,
    classify: bool = True,
) -> tuple[str, str | None, dict[str, Any]]:
    """Resolve output roles before combining them with the property columns."""
    geometry_name = features._geometry_name if geometry is None else geometry
    if not isinstance(geometry_name, str):
        raise TypeError('geometry must be a column name or None')
    if id_column is not None and not isinstance(id_column, str):
        raise TypeError('id_column must be a column name or None')
    role_name = features._id_column if id_column is None else id_column
    if features._id_column is None and id_column is not None:
        raise GeometryError('features have no ID column to rename')

    columns = _property_columns(features, classify=classify)
    if geometry_name in columns:
        raise GeometryError(
            f'geometry column {geometry_name!r} conflicts with a property'
        )
    if role_name is not None and (role_name == geometry_name or role_name in columns):
        raise GeometryError(f'ID column {role_name!r} conflicts with another column')

    return geometry_name, role_name, columns


def to_arrow(
    features: Features,
    *,
    geometry: str | None,
    id_column: str | None,
    encoding: ArrowEncoding,
) -> Any:
    """Export feature data, normalizing sparse properties to Arrow nulls."""
    geometry_name, role_name, columns = _export_columns(
        features, geometry=geometry, id_column=id_column
    )
    return _feature_table(
        features,
        geometry_name=geometry_name,
        role_name=role_name,
        encoding=encoding,
        columns=columns,
    )


def _feature_table(
    features: Features,
    *,
    geometry_name: str,
    role_name: str | None,
    encoding: ArrowEncoding,
    columns: dict[str, Any],
    geometry_columns: Mapping[str, Any] | None = None,
) -> Any:
    pa = _pyarrow()
    source_geometry = features._geometry_column
    schema = features._arrow_schema
    source_id = imported_id = features._id_column
    if isinstance(schema, tuple):
        schema, imported_id = schema
        source_id = None

    def property_source(name: str) -> str | None:
        return None if name in (source_geometry, imported_id) else name

    entries = [
        (
            geometry_name,
            features.geometries.to_arrow(encoding=encoding)
            if geometry_columns is None
            else geometry_columns[geometry_name],
            source_geometry,
        )
    ]
    for name, values in columns.items():
        if isinstance(values, GeometryArray):
            array = (
                values.to_arrow(encoding=encoding)
                if geometry_columns is None
                else geometry_columns[name]
            )
        else:
            array = arrow_property_column(pa, name, values)
        entries.append((name, array, property_source(name)))
    if role_name is not None:
        entries.append((role_name, _id_array(pa, features.ids), source_id))

    if isinstance(schema, _ArrowSchema):
        schema = pa.schema(schema)
    metadata = dict(schema.metadata or {}) if schema is not None else {}
    metadata.pop(b'gometry:feature_id', None)
    if role_name is not None:
        metadata[b'gometry:feature_id'] = role_name.encode('utf-8')
    if b'geo' in metadata and geometry_columns is None:
        from gometry._geoparquet import _build_geo_metadata

        geo = json.loads(metadata[b'geo'])
        old_columns = geo.get('columns', {})
        geometries = {
            geometry_name: (features.geometries, source_geometry),
            **{
                name: (values, property_source(name))
                for name, values in columns.items()
                if isinstance(values, GeometryArray)
            },
        }
        arrays_by_name = {name: array for name, array, _ in entries}
        updated = {}
        for name, (values, old_name) in geometries.items():
            extension = cast(
                'BaseExtensionType', arrays_by_name[name].type
            ).extension_name
            parquet_encoding = (
                'WKB'
                if extension == 'geoarrow.wkb'
                else extension.removeprefix('geoarrow.')
            )
            column_meta = _build_geo_metadata(
                values, parquet_encoding, native=geo.get('version', '').startswith('2.')
            )['columns']['geometry']
            extras = dict(old_columns.get(old_name, {}))
            for key in (
                'encoding',
                'geometry_types',
                'crs',
                'gometry:crs_definition',
                'epoch',
                'bbox',
                'covering',
                'orientation',
                'edges',
            ):
                extras.pop(key, None)
            updated[name] = {**extras, **column_meta}
        geo['primary_column'] = geometry_name
        geo['columns'] = updated
        metadata[b'geo'] = json.dumps(geo, separators=(',', ':')).encode('utf-8')
    if schema is not None and features._properties._projection_snapshot() is None:
        positions = {name: index for index, name in enumerate(schema.names)}
        entries.sort(key=lambda entry: positions.get(entry[2], len(positions)))
    fields = []
    arrays = []
    for name, array, source_name in entries:
        if schema is not None and source_name in schema.names:
            original = schema.field(source_name)
            field_metadata = dict(original.metadata or {})
            # Published geometry owns its extension declaration. Even when
            # both physical types are binary, GeoParquet WKB is plain binary.
            if original.type != array.type or (
                geometry_columns is not None and name in geometry_columns
            ):
                field_metadata.pop(b'ARROW:extension:name', None)
                field_metadata.pop(b'ARROW:extension:metadata', None)
            field = pa.field(
                name,
                array.type,
                nullable=original.nullable or array.null_count > 0,
                metadata=field_metadata or None,
            )
        else:
            field = pa.field(name, array.type)
        fields.append(field)
        arrays.append(array)
    return pa.Table.from_arrays(
        arrays, schema=pa.schema(fields, metadata=metadata or None)
    )
