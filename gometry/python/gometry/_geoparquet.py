"""GeoParquet feature-table read/write over WKB and native GeoArrow layouts."""

from __future__ import annotations

import itertools
import json
import numbers
import os
import stat
import tempfile
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO, Literal, cast, overload

from gometry._geoparquet_metadata import (
    _ENCODING_BASE_KIND,
    GEOARROW_ENCODINGS,
    _embedded_frame_conflicts,
    _geometry_type_base,
    _layout_error,
    _metadata_error,
    _parse_geo_metadata,
    _require_native_geometry_types_axes,
    _stored_arrow_schema,
    _validate_column_metadata,
)
from gometry._lib import (
    CRSMismatchError,
    Geometry,
    GeometryArray,
    GeometryError,
    GeometryTypeError,
    _GeoParquetPhysicalLayout,
)
from gometry._optional import missing_optional_dependency
from gometry._types import FloatScalar, mapping_as_dict

if TYPE_CHECKING:
    from types import EllipsisType

    import pyarrow as pa

    from gometry._types import Features

_READ_TABLE_OPTIONS = frozenset({
    'arrow_extensions_enabled',
    'binary_type',
    'buffer_size',
    'coerce_int96_timestamp_unit',
    'decryption_properties',
    'ignore_prefixes',
    'list_type',
    'memory_map',
    'page_checksum_verification',
    'partitioning',
    'pre_buffer',
    'read_dictionary',
    'thrift_container_size_limit',
    'thrift_string_size_limit',
    'use_pandas_metadata',
    'use_threads',
})
_ROW_GROUP_OPTIONS = frozenset({'use_pandas_metadata', 'use_threads'})
_PARQUET_FILE_OPTIONS = frozenset({
    'arrow_extensions_enabled',
    'binary_type',
    'buffer_size',
    'coerce_int96_timestamp_unit',
    'decryption_properties',
    'list_type',
    'memory_map',
    'page_checksum_verification',
    'pre_buffer',
    'read_dictionary',
    'thrift_container_size_limit',
    'thrift_string_size_limit',
})
_PARQUET_INSTALL = "install the 'gometry[arrow]' extra"


def _pyarrow() -> Any:
    try:
        import pyarrow as pa
    except ModuleNotFoundError as error:
        raise missing_optional_dependency(
            error, 'pyarrow', f'geoparquet interop requires pyarrow; {_PARQUET_INSTALL}'
        ) from error
    return pa


def _pyarrow_parquet() -> Any:
    try:
        import pyarrow.parquet as pq
    except ModuleNotFoundError as error:
        raise missing_optional_dependency(
            error, 'pyarrow', f'geoparquet interop requires pyarrow; {_PARQUET_INSTALL}'
        ) from error
    return pq


def _geometry_type_label(kind: str, axes: str) -> str:
    if axes == 'XYZ':
        return f'{kind} Z'
    if axes == 'XYM':
        return f'{kind} M'
    if axes == 'XYZM':
        return f'{kind} ZM'
    return kind


def _axes_token(has_z: bool, has_m: bool) -> str:
    """Coordinate-axes token for a (has_z, has_m) storage pair."""
    if has_z and has_m:
        return 'XYZM'
    if has_z:
        return 'XYZ'
    if has_m:
        return 'XYM'
    return 'XY'


def _geometry_types(arr: GeometryArray[Geometry | None]) -> list[str]:
    """Sorted unique GeoParquet geometry_types via one native batch call."""
    return arr._geoparquet_geometry_types()


def _remove_id_from_member_of_ensembles(json_dict: dict[str, Any]) -> None:
    for key, value in json_dict.items():
        if isinstance(value, dict):
            _remove_id_from_member_of_ensembles(value)
        elif key == 'members' and isinstance(value, list):
            for member in value:
                if isinstance(member, dict):
                    member.pop('id', None)


def _build_geo_metadata(
    arr: GeometryArray[Geometry | None], encoding: str, *, native: bool = False
) -> dict[str, Any]:
    from gometry._arrow import _CRS_DEFINITION_KEY, _crs_projjson

    column_meta: dict[str, Any] = {
        'encoding': encoding,
        'geometry_types': _geometry_types(arr),
    }
    if arr.crs is not None:
        crs_dict = _crs_projjson(arr.crs)
        _remove_id_from_member_of_ensembles(crs_dict)
        column_meta['crs'] = crs_dict
        column_meta[_CRS_DEFINITION_KEY] = arr.crs.definition
    else:
        column_meta['crs'] = None

    if arr.epoch is not None:
        column_meta['epoch'] = arr.epoch
    if arr.space.model == 'spherical':
        column_meta['edges'] = 'spherical'
    elif arr.space.model == 'chart':
        raise GeometryError(
            'GeoParquet cannot represent the chart curve model; explicitly '
            'convert the geometry before export'
        )

    # The JSON bbox cannot express M without Z; native statistics retain M bounds.
    if arr.has_z.any():
        import numpy as np

        bounds = arr.total_bounds
        min_z = arr.min_z  # NaN for missing / no-Z rows
        has_z_extent = np.isfinite(min_z)
        if bounds is not None and has_z_extent.any():
            column_meta['bbox'] = [
                bounds[0],
                bounds[1],
                float(min_z[has_z_extent].min()),
                bounds[2],
                bounds[3],
                float(arr.max_z[has_z_extent].max()),
            ]
            if native and arr.has_m.any():
                min_m = arr.min_m
                has_m_extent = np.isfinite(min_m)
                if has_m_extent.any():
                    column_meta['bbox'].insert(3, float(min_m[has_m_extent].min()))
                    column_meta['bbox'].append(float(arr.max_m[has_m_extent].max()))
    else:
        bounds = arr.total_bounds
        if bounds is not None:
            column_meta['bbox'] = list(bounds)

    return {
        'version': '2.0.0' if native else '1.1.0',
        'primary_column': 'geometry',
        'columns': {'geometry': column_meta},
    }


def _as_array(
    values: Geometry | GeometryArray[Geometry | None],
) -> GeometryArray[Geometry | None]:
    if isinstance(values, Geometry):
        return GeometryArray([values])
    return values


def _normalize_attribute_columns(
    attributes: Mapping[str, Any] | Any, row_count: int
) -> dict[str, Any]:
    """Normalize a Mapping of columns for table construction.

    Builds a plain ``dict`` via the shared keys()+seen copier (N4) so non-dict
    Mappings (e.g. ``UserDict``), keys()-only ducks, and repeated-key streams
    behave like the Rust mapping boundary. Non-Arrow columns are bounded to
    ``row_count + 1`` so infinite iterators terminate; the caller's row-count
    check then rejects mismatches. Arrow arrays / capsules / streams are
    preserved as-is.
    """
    import pyarrow as pa

    columns = mapping_as_dict(attributes)
    normalized: dict[str, Any] = {}
    for name, values in columns.items():
        if (
            isinstance(values, (pa.Array, pa.ChunkedArray))
            or hasattr(values, '__arrow_c_array__')
            or hasattr(values, '__arrow_c_stream__')
        ):
            normalized[name] = values
        elif hasattr(values, '__len__'):
            # Preserve dtype and dictionary encoding for sized columns.
            normalized[name] = values
        else:
            # The geometry row count bounds lengthless column iterators.
            normalized[name] = list(itertools.islice(values, row_count + 1))
    return normalized


def _attributes_table(
    pa: Any, attributes: Any, row_count: int, geometry_name: str = 'geometry'
) -> Any | None:
    if attributes is None:
        return None
    if isinstance(attributes, pa.Table):
        table = attributes
    elif isinstance(attributes, Mapping) or callable(getattr(attributes, 'keys', None)):
        # Accept keys()-only mappings and cap non-Arrow iterators at row_count + 1.
        from gometry._feature_columns import arrow_property_column

        table = pa.table({
            name: arrow_property_column(pa, name, values)
            for name, values in _normalize_attribute_columns(
                attributes, row_count
            ).items()
        })
    else:
        raise TypeError(
            'attributes must be a pyarrow Table, mapping of columns, or None'
        )
    names = set(table.column_names)
    if len(names) != table.num_columns:
        raise GeometryError('GeoParquet column names must be unique')
    if geometry_name in names:
        raise GeometryError(
            f'attributes must not contain the geometry column {geometry_name!r}'
        )
    if table.num_rows != row_count:
        raise GeometryError(
            f'attributes length {table.num_rows} does not match geometry length {row_count}'
        )
    return table


def to_geoparquet(
    values: Geometry | GeometryArray[Geometry | None] | Features,
    path: str | os.PathLike[str] | BinaryIO | pa.NativeFile,
    *,
    attributes: pa.Table | Mapping[str, Any] | None = None,
    geometry: str | None = None,
    id_column: str | None = None,
    encoding: Literal['wkb', 'geoarrow', 'geometry'] = 'wkb',
    **kwargs: Any,
) -> None:
    """Write a geometry feature table to GeoParquet.

    Parameters
    ----------
    values : Geometry, GeometryArray or Features
        Geometry rows or an aligned feature snapshot. A scalar is stored as
        a single-row table.
        Serialization describes the receiver CRS; use ``with_space`` when the
        stored coordinates need an explicit CRS assignment.
    path : str, path-like, or binary stream
        Output Parquet path or caller-owned binary writable stream. Text
        streams are not supported; the writer leaves streams open.
        Local files are replaced atomically after a successful write. Streams
        and remote filesystems may retain partial output if writing fails.
    attributes : pyarrow.Table or mapping, optional
        Aligned non-geometry columns with unique names. All are properties,
        even if the table retains feature ID metadata. Write ``Features``
        instead to preserve IDs.
    geometry : str or None, optional
        Output geometry name. Defaults to the retained name for Features
        and ``'geometry'`` for a scalar or array.
    id_column : str or None, optional
        Rename an existing Features ID column. Defaults to its retained name.
    encoding : {'wkb', 'geoarrow', 'geometry'}, default 'wkb'
        Plain WKB or separated GeoArrow (homogeneous arrays) in GeoParquet
        1.1, or native Parquet GEOMETRY with GeoParquet 2.0 metadata.
        Only ``'geometry'`` supports M ordinates. Geographic conversion may
        canonicalize longitude aliases, split parts and add rounded vertices
        or pole closures. These are finite planar drawings, not geodesic curves
        or a promise of identical source-point incidence.
    kwargs : mapping, optional
        Options forwarded to ``pyarrow.parquet.write_table``. The writer
        requires schema metadata and unchanged field names.

    Raises
    ------
    ModuleNotFoundError
        If pyarrow is not installed.
    TypeError
        If ``attributes`` is supplied with ``Features`` or has an unsupported
        type.
    GeometryError
        If attributes are misaligned, column names conflict, or native encoding
        is not possible.
    """
    pa = _pyarrow()
    from gometry._types import Features

    role_name = None
    properties: dict[str, Any] = {}
    if isinstance(values, Features):
        if attributes is not None:
            raise TypeError('attributes are already supplied by Features')
        from gometry._feature_arrow import _export_columns

        geometry_name, role_name, properties = _export_columns(
            values, geometry=geometry, id_column=id_column
        )
        geometries = {
            geometry_name: values.geometries,
            **{
                name: column
                for name, column in properties.items()
                if isinstance(column, GeometryArray)
            },
        }
    else:
        if id_column is not None:
            raise TypeError('id_column requires Features')
        geometry_name = 'geometry' if geometry is None else geometry
        geometries = {geometry_name: _as_array(values)}
    if encoding not in {'wkb', 'geoarrow', 'geometry'}:
        raise GeometryError(
            f"unknown GeoParquet encoding {encoding!r}; expected 'wkb', 'geoarrow', or 'geometry'"
        )
    published: dict[str, GeometryArray[Geometry | None]] = {}
    column_metadata: dict[str, Any] = {}
    geometry_columns: dict[str, Any] = {}
    for name, arr in geometries.items():
        geometry_column, published_array, parquet_encoding = _publish_geometry(
            pa, arr, encoding
        )
        geometry_columns[name] = geometry_column
        published[name] = published_array
        column_metadata[name] = _build_geo_metadata(
            published_array, parquet_encoding, native=encoding == 'geometry'
        )['columns']['geometry']

    if isinstance(values, Features):
        from gometry._feature_arrow import _feature_table

        table = _feature_table(
            values,
            geometry_name=geometry_name,
            role_name=role_name,
            encoding='auto',
            columns=properties,
            geometry_columns=geometry_columns,
        )
    else:
        attributes_table = _attributes_table(
            pa, attributes, len(geometries[geometry_name]), geometry_name
        )
        if attributes_table is None:
            table = pa.table({geometry_name: geometry_columns[geometry_name]})
        else:
            table = attributes_table.add_column(
                0, geometry_name, geometry_columns[geometry_name]
            )
    geo_metadata = {
        'version': '2.0.0' if encoding == 'geometry' else '1.1.0',
        'primary_column': geometry_name,
        'columns': column_metadata,
    }
    if encoding != 'geometry':
        from gometry._geoparquet_bbox import add_covering

        for name, array in published.items():
            table = add_covering(pa, table, name, array, column_metadata[name])
    metadata = dict(table.schema.metadata or {})
    # PyArrow writes the output schema. A copied footer can shadow it.
    metadata.pop(b'ARROW:schema', None)
    if role_name is None:
        # Arrow projections retain schema metadata even after dropping the ID.
        metadata.pop(b'gometry:feature_id', None)
    metadata[b'geo'] = json.dumps(geo_metadata, separators=(',', ':')).encode('utf-8')
    fields = []
    columns = []
    for i, field in enumerate(table.schema):
        stored, column = _parquet_column(pa, field, table.column(i))
        fields.append(stored)
        columns.append(column)
    table = pa.Table.from_arrays(columns, schema=pa.schema(fields, metadata=metadata))
    _write_table(table, path, kwargs)


def _publish_geometry(
    pa: Any, arr: GeometryArray[Geometry | None], encoding: str
) -> tuple[Any, Any, str]:
    # Packed storage keeps its M axis when every row is missing or the array is
    # empty; native encoding writes that axis and the reader rejects it.
    if encoding != 'geometry' and (
        'M' in (arr.common_coordinate_axes or '') or arr.has_m.any()
    ):
        raise GeometryError(
            'geoparquet 1.x does not support M ordinates; use force_2d() or with_coordinates(m=None)'
        )
    from gometry._lib import _geoparquet_publication

    arrow, published = _geoparquet_publication(
        arr, encoding='auto' if encoding == 'geoarrow' else 'wkb'
    )
    extension_name = arrow.type.extension_name
    parquet_encoding = (
        'WKB'
        if extension_name == 'geoarrow.wkb'
        else extension_name.removeprefix('geoarrow.')
    )
    if encoding == 'geoarrow' and parquet_encoding == 'WKB':
        raise GeometryError('GeoArrow encoding requires one homogeneous geometry type')

    # Native layouts keep the GeoArrow extension type so kind identity
    # (multipoint vs linestring, polygon vs multilinestring) survives Parquet
    # and cannot be silently relabeled by forging geo metadata. 1.1 WKB stays plain
    # binary storage: kind lives in the WKB payload, and some Parquet readers
    # rewrite geoarrow.wkb extension CRS metadata (EPSG:4326 → OGC:CRS84).
    if parquet_encoding == 'WKB':
        if not isinstance(arrow, pa.ExtensionArray):
            raise TypeError('WKB GeoArrow output must be an extension array')
        # pyarrow-stubs omits storage from the narrowed ExtensionArray model.
        geometry_column = arrow.storage  # pyright: ignore[reportAttributeAccessIssue]
        if encoding == 'geometry':
            from gometry._arrow import _serialized_extension_type

            extension_metadata = json.loads(
                arrow.type.__arrow_ext_serialize__() or b'{}'
            )
            if arr.crs is None:
                # Missing GeoArrow CRS would become Parquet's default CRS84.
                extension_metadata['crs'] = 'srid:0'
            else:
                # Arrow elides CRS definitions based on a root EPSG:4326 ID alone.
                # An authored definition can retain that ID while changing its frame.
                extension_metadata['crs'].pop('id', None)
            parquet_type = _serialized_extension_type(
                pa,
                'geoarrow.wkb',
                arrow.type.storage_type,
                json.dumps(extension_metadata, separators=(',', ':')).encode(),
            )
            geometry_column = pa.ExtensionArray.from_storage(
                parquet_type, geometry_column
            )
    else:
        geometry_column = arrow
    return geometry_column, published, parquet_encoding


def _trim_map_children(pa: Any, chunk: Any) -> Any:
    """Keep logical rows, dropping child values hidden by slices or nulls."""
    import pyarrow.compute as pc

    try:
        # A null mask entry emits a null row without copying its children.
        mask = pc.if_else(chunk.is_valid(), True, None)
        return chunk.filter(mask, null_selection_behavior='emit_null')
    except pa.ArrowNotImplementedError:
        # No take kernel for a string_view sibling. Concatenation still trims
        # slices; the caller checks the resulting key array before any cast.
        return pa.concat_arrays([chunk])


def _parquet_column(pa: Any, source: Any, column: Any) -> tuple[Any, Any]:
    """Decode only dictionary leaves that cannot round-trip through Parquet."""
    decode_views = False
    null_key = False

    def stored(field: Any, chunks: Callable[[], Iterable[Any]]) -> Any:
        nonlocal decode_views, null_key
        dtype = field.type
        if pa.types.is_dictionary(dtype):
            value = dtype.value_type
            # Null indices are fine. PyArrow rejects nulls in the dictionary
            # itself, even if a particular label is never referenced.
            has_null_label = False
            for chunk in chunks():
                if not chunk.dictionary.null_count:
                    continue
                has_null_label = True
                if field.nullable:
                    break
                if chunk.dictionary.is_null().take(chunk.indices).true_count:
                    field = field.with_nullable(True)
                    break
            if pa.types.is_string_view(value) or pa.types.is_binary_view(value):
                # Arrow can't take view labels directly. Convert the dictionary
                # first, then decode it only if it contains null labels.
                decode_views |= has_null_label
                labels = (
                    pa.large_string()
                    if pa.types.is_string_view(value)
                    else pa.large_binary()
                )
                return field.with_type(
                    pa.dictionary(dtype.index_type, labels, ordered=dtype.ordered)
                )
            # Otherwise PyArrow reads durations as int64 and named zones as UTC.
            if (
                has_null_label
                or pa.types.is_duration(value)
                or (pa.types.is_timestamp(value) and value.tz)
            ):
                return field.with_type(value)
        elif pa.types.is_struct(dtype):

            def member(index: int, child: Any) -> Any:
                return stored(child, lambda: (chunk.field(index) for chunk in chunks()))

            fields = [member(i, child) for i, child in enumerate(dtype)]
            return field.with_type(pa.struct(fields))
        elif pa.types.is_map(dtype):
            key = stored(dtype.key_field, lambda: (chunk.keys for chunk in chunks()))
            if key.nullable:
                null_key = True
                return field
            item = stored(dtype.item_field, lambda: (chunk.items for chunk in chunks()))
            return field.with_type(pa.map_(key, item, keys_sorted=dtype.keys_sorted))
        elif (
            pa.types.is_large_list(dtype)
            or pa.types.is_list(dtype)
            or pa.types.is_fixed_size_list(dtype)
        ):
            child = stored(
                dtype.value_field, lambda: (chunk.values for chunk in chunks())
            )
            if pa.types.is_large_list(dtype):
                return field.with_type(pa.large_list(child))
            return field.with_type(pa.list_(child, getattr(dtype, 'list_size', -1)))
        return field

    target = stored(source, column.iterchunks)
    if null_key:
        # Arrow can abort casting a null key even beyond the end of a slice.
        # Trim backing children to the logical rows, then recheck before cast.
        column = pa.chunked_array([
            _trim_map_children(pa, chunk) for chunk in column.iterchunks()
        ])
        null_key = False
        target = stored(source, column.iterchunks)
        if null_key:
            raise GeometryError(
                f'GeoParquet column {source.name!r} has null keys in its map key array'
            )
    if source.type != target.type:
        column = column.cast(target.type)
    if decode_views:
        target = stored(target, column.iterchunks)
        column = column.cast(target.type)
    return target, column


def _write_table(table: Any, path: Any, options: dict[str, Any]) -> None:
    from pyarrow import fs

    if not options.get('store_schema', True):
        raise GeometryError('store_schema=False would discard GeoParquet metadata')
    # PyArrow's Spark flavor sanitizes top-level names without updating
    # references in geo or gometry:feature_id metadata.
    flavor = options.get('flavor')
    if flavor is not None and 'spark' in flavor:
        for name in table.column_names:
            if not set(' ,;{}()\n\t=').isdisjoint(name):
                raise GeometryError(f"flavor='spark' would rename column {name!r}")

    filesystem = options.get('filesystem')
    local_path = None
    if isinstance(path, (str, os.PathLike)):
        destination = os.fspath(path)
        if filesystem is None and destination.startswith('file://'):
            filesystem, destination = fs.FileSystem.from_uri(destination)
        if (filesystem is None and '://' not in destination) or isinstance(
            filesystem, fs.LocalFileSystem
        ):
            local_path = Path(destination).resolve()
    if local_path is None:
        _pyarrow_parquet().write_table(table, path, **options)
        return

    # Follow a destination symlink as an ordinary file write would.
    mode = stat.S_IMODE(local_path.stat().st_mode) if local_path.exists() else None
    with tempfile.TemporaryDirectory(
        dir=local_path.parent, prefix=f'.{local_path.name}.'
    ) as directory:
        temporary = Path(directory) / local_path.name
        with temporary.open('xb') as output:
            stream_options = {
                key: value for key, value in options.items() if key != 'filesystem'
            }
            _pyarrow_parquet().write_table(table, output, **stream_options)
        if mode is not None:
            os.chmod(temporary, mode)
        os.replace(temporary, local_path)


def _dictionary_decode_column(pa: Any, column: Any) -> Any:
    """Materialize dictionary-encoded WKB, including under ExtensionType storage.

    Arrow order is extension outer, dictionary physical: peel ``.storage`` when
    it is dictionary-encoded, then top-level dictionary columns. Returns plain
    binary (or the original column when no dictionary is present). Frame is
    owned by admission, not by the materialised storage type.
    """

    def _decode_array(arr: Any) -> Any:
        storage = getattr(arr, 'storage', None)
        if storage is not None and pa.types.is_dictionary(storage.type):
            return storage.dictionary_decode()
        if pa.types.is_dictionary(arr.type):
            return arr.dictionary_decode()
        return arr

    chunks = getattr(column, 'chunks', None)
    if chunks is None:
        return _decode_array(column)
    decoded = [_decode_array(chunk) for chunk in chunks]
    return pa.chunked_array(decoded)


def _admit_geometry_storage(
    arrow_type: Any,
    encoding: str,
    column_name: str,
    field: Any | None = None,
) -> _GeoParquetPhysicalLayout:
    """Return the one native physical-layout admission record."""
    from gometry._lib import _admit_geoparquet_geometry_storage

    return _admit_geoparquet_geometry_storage(arrow_type, encoding, column_name, field)


def _native_geoarrow_column(
    pa: Any,
    column: Any,
    encoding: str,
    crs: str | None,
    epoch: float | None,
    model: str,
    field: Any | None = None,
    column_name: str = 'geometry',
    layout: _GeoParquetPhysicalLayout | None = None,
    declared_epoch_present: bool = True,
) -> Any:
    from gometry._arrow import _extension_type_from_storage

    if layout is None:
        layout = _admit_geometry_storage(column.type, encoding, column_name, field)
    if layout.encoding != encoding:
        raise _layout_error(
            f'admitted GeoParquet encoding {layout.encoding!r} does not match '
            f'requested {encoding!r}'
        )
    extension_name = f'geoarrow.{layout.encoding}'
    # Native admission owns dictionary unwrap, extension reconcile (name +
    # frame), list depth, coordinate axes, and same-depth relabeling. Raw-field
    # frame metadata is preserved when has_extension is true.
    has_extension = layout.has_extension
    embedded_crs = layout.embedded_crs
    embedded_epoch = layout.embedded_epoch
    embedded_model = layout.embedded_model
    # Absent CRS/epoch is "no opinion" (GeoParquet declared frame wins).
    # GeoArrow explicit ``"crs": null`` is rejected during native metadata
    # admission; ``None`` here means the extension made no CRS declaration.
    if has_extension and _embedded_frame_conflicts(
        embedded_crs,
        embedded_epoch,
        crs,
        epoch,
        declared_epoch_present=declared_epoch_present,
    ):
        raise _metadata_error(
            'geoparquet metadata conflicts with Arrow extension metadata'
        )
    if has_extension and embedded_model != model:
        raise _metadata_error(
            'GeoParquet edge metadata conflicts with Arrow extension metadata'
        )
    effective_epoch = (
        epoch if declared_epoch_present or embedded_epoch is None else embedded_epoch
    )
    try:
        storage_type = getattr(column.type, 'storage_type', column.type)
        extension_type = _extension_type_from_storage(
            pa, extension_name, storage_type, crs, effective_epoch, model=model
        )
        chunks = []
        for chunk in column.chunks:
            storage = getattr(chunk, 'storage', chunk)
            chunks.append(pa.ExtensionArray.from_storage(extension_type, storage))
    except (AttributeError, TypeError, ValueError, pa.ArrowInvalid) as error:
        raise _layout_error(
            f'invalid native GeoParquet {encoding!r} storage layout'
        ) from error
    return pa.chunked_array(chunks, type=extension_type)


def _decode_geometry_column(
    pa: Any,
    column: Any,
    column_metadata: Mapping[str, Any],
    column_name: str,
    encoding: str,
    crs: str | None,
    epoch: float | None,
    model: Literal['planar', 'spherical'] = 'planar',
    field: Any | None = None,
    layout: _GeoParquetPhysicalLayout | None = None,
    allow_m: bool = False,
) -> GeometryArray[Geometry | None]:
    if encoding == 'geometrycollection':
        raise _metadata_error(
            'native GeoArrow geometrycollection read is unsupported; re-encode as WKB'
        )
    if layout is None:
        layout = _admit_geometry_storage(column.type, encoding, column_name, field)
    if layout.encoding != encoding:
        raise _layout_error(
            f'admitted GeoParquet encoding {layout.encoding!r} does not match '
            f'requested {encoding!r}'
        )
    # Consume physical facts from the schema-admission record. The materialized
    # value may have been rewritten by extension registration or dictionary
    # decoding, so it is not a second source of layout truth.
    if encoding == 'WKB':
        has_extension = layout.has_extension
        embedded_crs = layout.embedded_crs
        embedded_epoch = layout.embedded_epoch
        # Absent CRS/epoch is "no opinion" (GeoParquet declared frame wins).
        # An omitted epoch leaves the embedded epoch authoritative; an explicit
        # JSON null remains a declaration and is checked as a conflict.
        if has_extension and _embedded_frame_conflicts(
            embedded_crs,
            embedded_epoch,
            crs,
            epoch,
            declared_epoch_present='epoch' in column_metadata,
        ):
            raise _metadata_error(
                'geoparquet metadata conflicts with Arrow extension metadata'
            )
        if has_extension and layout.embedded_model != model:
            raise _metadata_error(
                'GeoParquet edge metadata conflicts with Arrow extension metadata'
            )
        if 'epoch' not in column_metadata and embedded_epoch is not None:
            epoch = embedded_epoch
        # Unwrap dictionary (top-level or under ExtensionType storage) before
        # native import. Generic GeoArrow dictionary encodings are out of scope.
        source = _dictionary_decode_column(pa, column)
    elif encoding in GEOARROW_ENCODINGS:
        if 'epoch' not in column_metadata and layout.embedded_epoch is not None:
            epoch = layout.embedded_epoch
        source = _native_geoarrow_column(
            pa,
            column,
            encoding,
            crs,
            epoch,
            model,
            field,
            column_name=column_name,
            layout=layout,
            declared_epoch_present='epoch' in column_metadata,
        )
    else:
        source = column
    try:
        # The admitted record supplies the native classification to the Arrow
        # decoder; it must not classify the rewritten PyArrow value again.
        from gometry._lib import _from_geoparquet_arrow

        result: GeometryArray[Geometry | None] = _from_geoparquet_arrow(
            source, layout, crs=crs, epoch=epoch, model=model
        )
    except GeometryTypeError:
        # A decoded geometry kind can be unsupported even when its storage is valid.
        raise
    except (AttributeError, TypeError, pa.ArrowInvalid) as error:
        raise _layout_error(
            f'invalid native GeoParquet {encoding!r} storage layout'
        ) from error

    storage_has_z, storage_has_m = layout.has_z, layout.has_m

    # GeoParquet 1.x has no M ordinate; reject schema-wide from decoded content
    # OR structural native storage (empty/all-null native XYM must not slip).
    if not allow_m and (storage_has_m or result.has_m.any()):
        raise _metadata_error(
            'geoparquet 1.x does not support M ordinates; use force_2d() or with_coordinates(m=None)'
        )

    declared = column_metadata['geometry_types']
    # Native storage axes are structural — any declared type whose axes exceed
    # the physical fields is impossible (e.g. "Point Z" over XY struct). Must
    # run before the actual ⊆ declared subset test, which a matching base kind
    # (plain "Point") would otherwise mask. WKB skips this check.
    _require_native_geometry_types_axes(
        column_name, encoding, declared, storage_has_z, storage_has_m
    )
    actual = _geometry_types(result)
    # Empty / all-null columns yield no present-row type labels. For native
    # GeoArrow only, axes are structural on the storage type — synthesize
    # inventory from physical storage so declared-vs-physical mismatches still
    # reject. WKB encodes 3D inside the blob; binary storage makes no XY claim,
    # so leave actual empty and trust the column-level declaration.
    if declared and not actual and encoding in GEOARROW_ENCODINGS:
        axes = _axes_token(storage_has_z, storage_has_m)
        actual = sorted({
            _geometry_type_label(_geometry_type_base(label), axes) for label in declared
        })
    # File-level geometry_types is an inventory; a filtered row group may hold a
    # subset. Require actual ⊆ declared when the declaration is nonempty.
    if declared and not set(actual).issubset(declared):
        raise _metadata_error(
            f'column {column_name!r} geometry_types {declared!r} do not cover {actual!r}'
        )
    if encoding in _ENCODING_BASE_KIND:
        expected_kind = _ENCODING_BASE_KIND[encoding]
        # ``actual`` is already the native, sorted unique inventory.  Reading
        # ``geometry_type`` here re-walks every decoded row solely to recreate
        # the same base-kind set.
        actual_kinds = {_geometry_type_base(label) for label in actual}
        if actual_kinds and actual_kinds != {expected_kind}:
            raise _layout_error(
                f'column {column_name!r} encoding {encoding!r} produced '
                f'geometry kinds {sorted(actual_kinds)!r}'
            )
    # Producer assertion: exteriors CCW / holes CW (RFC 7946 / OGC).
    # Batch-orient once and reject any row that would change.
    if (
        column_metadata.get('orientation') == 'counterclockwise'
        and result.orient_polygons(ccw=True) != result
    ):
        raise _metadata_error(
            f"column {column_name!r} asserts orientation 'counterclockwise' "
            f'but polygonal rings violate that winding'
        )
    return result


def _schema_name_indices(schema_names: Sequence[str]) -> dict[str, list[int]]:
    """Map each schema name to its occurrence indices in one O(schema) pass."""
    indices: dict[str, list[int]] = {}
    for position, name in enumerate(schema_names):
        indices.setdefault(name, []).append(position)
    return indices


def _validate_declared_geometry_columns(
    pa: Any,
    schema: Any,
    metadata: Mapping[str, Any],
    *,
    admitted_layouts: dict[str, _GeoParquetPhysicalLayout] | None = None,
    declaration_schema: Any | None = None,
) -> frozenset[str]:
    """Validate every geo.columns entry exists once and matches physical encoding.

    Declared geometry columns are only excluded from attributes after this check,
    so a ghost name or a non-geometry physical type cannot silently suppress a
    real attribute column.

    Complexity is O(schema + metadata columns): one name→indices map replaces
    per-declared-column ``count`` / ``index`` scans over ``schema.names``.
    """
    columns = metadata.get('columns')
    if not isinstance(columns, Mapping):
        raise _metadata_error('columns must be an object')

    schema_names = list(schema.names)
    name_indices = _schema_name_indices(schema_names)
    declaration_indices = (
        _schema_name_indices(declaration_schema.names)
        if declaration_schema is not None
        else name_indices
    )
    validated: list[str] = []
    for name, column_meta in columns.items():
        if not isinstance(name, str):
            raise _metadata_error('columns keys must be strings')
        occurrences = name_indices.get(name)
        if not occurrences:
            raise _metadata_error(
                f'geometry column {name!r} declared in geo metadata is not '
                f'present in the schema'
            )
        if len(occurrences) != 1:
            raise _metadata_error(
                f'geometry column {name!r} must appear exactly once in the schema'
            )
        if not isinstance(column_meta, Mapping):
            raise _metadata_error(f'columns has no object entry for {name!r}')
        encoding = column_meta.get('encoding')
        if not isinstance(encoding, str):
            raise _metadata_error(f'column {name!r} encoding is required')
        if encoding not in {'WKB', *GEOARROW_ENCODINGS, 'geometrycollection'}:
            raise _metadata_error(
                f'unsupported GeoParquet geometry encoding: {encoding!r}'
            )
        field = schema.field(occurrences[0])
        declaration_occurrences = declaration_indices.get(name, [])
        if len(declaration_occurrences) != 1:
            raise _metadata_error(
                f'geometry column {name!r} must occur exactly once in stored Arrow schema'
            )
        declaration = (
            declaration_schema.field(declaration_occurrences[0])
            if declaration_schema is not None
            else field
        )
        try:
            layout = _admit_geometry_storage(field.type, encoding, name, declaration)
        except GeometryError as error:
            if getattr(error, 'code', None) != 'geoparquet_layout':
                raise
            raise _layout_error(
                f'column {name!r} encoding {encoding!r} does not match physical storage'
            ) from error
        if admitted_layouts is not None:
            admitted_layouts[name] = layout
        validated.append(name)
    return frozenset(validated)


def _materialize_row_groups(row_groups: Iterable[int] | None) -> list[int] | None:
    """Materialize a one-shot row-group iterable before validate + use."""
    if row_groups is None:
        return None
    if isinstance(row_groups, (str, bytes)):
        raise TypeError('row_groups must be a sequence of non-negative integers')
    return list(row_groups)


def _validate_attribute_columns(
    schema: Any,
    metadata: Mapping[str, Any],
    columns: Iterable[str] | None,
    *,
    selected_geometry: str,
    admitted_layouts: dict[str, _GeoParquetPhysicalLayout] | None = None,
    declaration_schema: Any | None = None,
) -> list[str]:
    pa = _pyarrow()
    _validate_declared_geometry_columns(
        pa,
        schema,
        metadata,
        admitted_layouts=admitted_layouts,
        declaration_schema=declaration_schema,
    )
    schema_names = list(schema.names)
    if columns is None:
        return [name for name in schema_names if name != selected_geometry]
    if isinstance(columns, (str, bytes)):
        raise TypeError('columns must be a sequence of attribute column names or None')
    # Online validation against the finite schema: unknown or duplicate names
    # reject immediately so infinite iterators (e.g. itertools.repeat) terminate.
    schema_name_set = set(schema_names)
    seen: set[str] = set()
    result: list[str] = []
    for name in columns:
        if not isinstance(name, str):
            raise TypeError(
                'columns must be a sequence of attribute column names or None'
            )
        if name in seen:
            raise GeometryError('columns must not contain duplicate names')
        if name == selected_geometry:
            raise GeometryError(f'columns must not include geometry column {name!r}')
        if name not in schema_name_set:
            raise GeometryError(
                f'attribute column {name!r} not found in GeoParquet file'
            )
        seen.add(name)
        result.append(name)
    return result


def _predicate_columns(filters: Any) -> list[str] | None:
    """Return the physical fields of a Parquet predicate list, not an opaque expression."""
    if filters is None:
        return []
    if not isinstance(filters, list) or not filters:
        return None
    groups = [filters] if isinstance(filters[0], tuple) else filters
    names: list[str] = []
    for group in groups:
        if not isinstance(group, list):
            return None
        for term in group:
            if (
                not isinstance(term, tuple)
                or len(term) != 3
                or not isinstance(term[0], str)
            ):
                return None
            names.append(term[0])
    return names


def _check_batch_storage(
    pa: Any, schema: Any, fields: list[str] | None, read_options: dict[str, Any]
) -> None:
    """Reject repeated extension dictionaries before Arrow can abort on an empty list."""

    def unsupported(dtype: Any, repeated: bool = False) -> bool:
        storage = getattr(dtype, 'storage_type', dtype)
        if repeated and storage is not dtype and pa.types.is_dictionary(storage):
            return True
        if not storage.num_fields:
            return False
        # A Parquet struct has one value per parent. A list or map can have
        # zero child values even in a batch of nonempty parent rows.
        repeated = repeated or not pa.types.is_struct(storage)
        return any(
            unsupported(storage.field(i).type, repeated)
            for i in range(storage.num_fields)
        )

    selected = None if fields is None else set(fields)
    if selected is not None and read_options.get('use_pandas_metadata'):
        selected.update(
            index
            for index in (schema.pandas_metadata or {}).get('index_columns', [])
            if isinstance(index, str)
        )
    for field in schema:
        if unsupported(field.type) and (
            selected is None
            or field.name in selected
            or any(name.startswith(field.name + '.') for name in selected)
        ):
            raise pa.ArrowNotImplementedError(
                f'Cannot read Parquet column {field.name!r}: dictionary-backed extension types inside lists or maps are unsupported'
            )


def _matching_row_groups(
    pa: Any, file: Any, groups: list[int] | None, expression: Any
) -> list[int] | None:
    """Use Arrow statistics to omit impossible groups, preserving requested occurrences."""
    if expression is None or file.num_row_groups <= 1 or groups == []:
        return groups
    import pyarrow.dataset as ds

    # Arrow accepts a file, not already-open FileMetaData, for fragment pruning.
    # Give it only the cached footer; never open or scan the payload a second time.
    output = pa.BufferOutputStream()
    try:
        file.metadata.write_metadata_file(output)
        with pa.BufferReader(output.getvalue()) as metadata:
            # make_fragment is typed on FileFormat; this concrete factory
            # returns a ParquetFileFragment, which exposes row-group statistics.
            fragment = cast(
                'ds.ParquetFileFragment', ds.ParquetFileFormat().make_fragment(metadata)
            )
            schema = file.schema_arrow
            if not schema.equals(fragment.physical_schema, check_metadata=True):
                return groups
            # pyarrow-stubs annotates subset() as a file format; the Arrow
            # API returns a ParquetFileFragment viewing the selected groups.
            subset = cast(
                'ds.ParquetFileFragment',
                fragment.subset(filter=expression, schema=schema),
            )
            matching = {group.id for group in subset.row_groups}
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
        # The live RecordBatch filter still validates the expression. A fragment
        # that cannot bind it is not evidence that the file has no matches.
        return groups
    if len(matching) == file.num_row_groups:
        return groups
    order = range(file.num_row_groups) if groups is None else groups
    return [group for group in order if group in matching]


@overload
def from_geoparquet(
    path: str | os.PathLike[str] | BinaryIO | pa.NativeFile,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    columns: Iterable[str] | None = None,
    filters: Any = None,
    row_groups: Iterable[int] | None = None,
    bbox: Iterable[FloatScalar] | None = None,
    filesystem: Any = None,
    stream: Literal[False] = False,
    batch_size: int | None = None,
    **kwargs: Any,
) -> Features: ...


@overload
def from_geoparquet(
    path: str | os.PathLike[str] | BinaryIO | pa.NativeFile,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    columns: Iterable[str] | None = None,
    filters: Any = None,
    row_groups: Iterable[int] | None = None,
    bbox: Iterable[FloatScalar] | None = None,
    filesystem: Any = None,
    stream: Literal[True],
    batch_size: int | None = None,
    **kwargs: Any,
) -> Generator[Features, None, None]: ...


@overload
def from_geoparquet(
    path: str | os.PathLike[str] | BinaryIO | pa.NativeFile,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    columns: Iterable[str] | None = None,
    filters: Any = None,
    row_groups: Iterable[int] | None = None,
    bbox: Iterable[FloatScalar] | None = None,
    filesystem: Any = None,
    stream: bool,
    batch_size: int | None = None,
    **kwargs: Any,
) -> Features | Generator[Features, None, None]: ...


def from_geoparquet(
    path: str | os.PathLike[str] | BinaryIO | pa.NativeFile,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    columns: Iterable[str] | None = None,
    filters: Any = None,
    row_groups: Iterable[int] | None = None,
    bbox: Iterable[FloatScalar] | None = None,
    filesystem: Any = None,
    stream: bool = False,
    batch_size: int | None = None,
    **kwargs: Any,
) -> Features | Generator[Features, None, None]:
    """Read a GeoParquet feature table with aligned geometry and attributes.

    Parameters
    ----------
    path : str, path-like, or binary stream
        GeoParquet file or caller-owned binary seekable stream. Text streams
        are not supported; the reader leaves streams open.
    geometry : str, optional
        Geometry column to decode; the primary column is used by default.
    id_column : str or None, optional
        ID column; omitted uses ``gometry:feature_id`` schema metadata.
        Explicit ``None`` treats every non-geometry column as a property.
    columns : iterable of str, optional
        Attribute columns to preserve; all non-geometry, non-covering columns
        by default. Covering columns remain available by explicit selection.
        One-shot iterables (e.g. generators) are materialized once.
    filters : object, optional
        PyArrow Parquet predicates or a PyArrow compute expression.
    row_groups : iterable of int, optional
        Row groups to read from a single file, in the requested order, including
        repetitions. One-shot iterables are materialized once.
    bbox : iterable of four floats, optional
        Closed query rectangle ``(xmin, ymin, xmax, ymax)`` in the selected
        geometry column's Space. Planar bounds require ``xmin <= xmax``, even
        with a geographic CRS. Chart and spherical rectangles may cross the
        longitude seam. Available covering columns or native statistics prune reads;
        exact intersection refinement removes bbox-only candidates. Empty and
        missing geometries do not match.
    filesystem : object, optional
        PyArrow filesystem used to open the source.
    stream : bool, optional
        By default, return the whole selection. Set to True to pull pages from one file. Close
        the iterator on early exit. A failing later page does not undo earlier pages.
    batch_size : int, optional
        Maximum input rows per page with streaming (default 8192), not a byte
        limit. Individual features, dictionaries and Parquet pages may be large.
    kwargs : mapping, optional
        PyArrow Parquet file and batch read options. As in PyArrow, dataset
        discovery options ``partitioning`` and ``ignore_prefixes`` do not
        affect a single file; streaming and explicit row groups reject them.

    Returns
    -------
    Features or generator of Features
        Immutable decoded geometries and aligned attributes and IDs. Streaming
        yields one typed empty page if no rows match. If a column has unknown
        CRS and uses embedded EWKB SRIDs, frame discovery can require a second
        pass over the selected data before yielding the first page.

    Raises
    ------
    ModuleNotFoundError
        If pyarrow is not installed.
    TypeError
        If unsupported read options, ``geometry``, ``id_column``, or
        ``row_groups`` have an invalid type.
    GeometryError
        If column names are duplicated, the selected ``id_column`` is missing
        or names a geometry column, or ``bbox`` is invalid.
    ParseError
        If declarations are malformed or inconsistent, or an edge model has no
        matching gometry Space. Native Parquet GEOMETRY files can be read without
        GeoParquet metadata. M ordinates require native GEOMETRY / GeoParquet 2.0.
    """
    if batch_size is not None:
        if not stream:
            raise TypeError('batch_size requires stream=True')
        if isinstance(batch_size, bool) or not isinstance(batch_size, numbers.Integral):
            raise TypeError('batch_size must be a positive integer')
        if batch_size < 1:
            raise ValueError('batch_size must be positive')
    pages = _read_geoparquet(
        path,
        geometry=geometry,
        id_column=id_column,
        columns=columns,
        filters=filters,
        row_groups=row_groups,
        bbox=bbox,
        filesystem=filesystem,
        batch_size=(8192 if batch_size is None else int(batch_size))
        if stream
        else None,
        **kwargs,
    )
    if stream:
        return pages
    with closing(pages):
        return next(pages)


def _read_geoparquet(
    path: str | os.PathLike[str] | BinaryIO | pa.NativeFile,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
    columns: Iterable[str] | None = None,
    filters: Any = None,
    row_groups: Iterable[int] | None = None,
    bbox: Iterable[FloatScalar] | None = None,
    filesystem: Any = None,
    batch_size: int | None = None,
    **kwargs: Any,
) -> Generator[Features, None, None]:
    pa = _pyarrow()
    pq = _pyarrow_parquet()
    unknown_options = sorted(set(kwargs) - _READ_TABLE_OPTIONS)
    if unknown_options:
        raise TypeError(f'unsupported GeoParquet read options: {unknown_options!r}')
    if geometry is not None and not isinstance(geometry, str):
        raise TypeError('geometry must be a column name or None')

    selected_row_groups = _materialize_row_groups(row_groups)

    if selected_row_groups is not None:
        if any(
            isinstance(group, bool)
            or not isinstance(group, numbers.Integral)
            or int(group) < 0
            for group in selected_row_groups
        ):
            raise TypeError('row_groups must be a sequence of non-negative integers')
        # Normalize NumPy integer scalars / other Integral to plain int for
        # pyarrow (which accepts int but not all Integral subclasses uniformly).
        selected_row_groups = [int(group) for group in selected_row_groups]
        row_group_unknown = sorted(
            set(kwargs) - _ROW_GROUP_OPTIONS - _PARQUET_FILE_OPTIONS
        )
        if row_group_unknown:
            raise TypeError(
                f'row_groups do not support read options: {row_group_unknown!r}'
            )

    parquet_file_options = {
        key: value for key, value in kwargs.items() if key in _PARQUET_FILE_OPTIONS
    }
    if batch_size is not None:
        unsupported = sorted(set(kwargs) - _ROW_GROUP_OPTIONS - _PARQUET_FILE_OPTIONS)
        if unsupported:
            raise TypeError(
                f'streaming a single file does not support dataset options: {unsupported!r}'
            )
    # Don't initiate speculative I/O on a caller's stream, or on a reader
    # which may be closed between pages. Explicit prefetch remains opt-in.
    if batch_size is not None or not isinstance(path, (str, os.PathLike)):
        parquet_file_options.setdefault('pre_buffer', False)
    with pq.ParquetFile(
        path, filesystem=filesystem, **parquet_file_options
    ) as parquet_file:
        schema = parquet_file.schema_arrow
        if len(set(schema.names)) != len(schema.names):
            raise GeometryError('GeoParquet column names must be unique')
        # File metadata may be finalized after the stored Arrow schema was
        # written. Keep the reconstructed fields, including extension and
        # timezone types, but use final file values for overlapping keys.
        footer = parquet_file.metadata.metadata or {}
        stored_schema = _stored_arrow_schema(pa, footer.pop(b'ARROW:schema', None))
        if footer:
            schema = schema.with_metadata((schema.metadata or {}) | footer)
        if selected_row_groups is not None and any(
            group >= parquet_file.num_row_groups for group in selected_row_groups
        ):
            raise pa.ArrowInvalid('row group index is out of range')
        from gometry._geoparquet_native import admit_native_columns, logical_columns

        native_columns = logical_columns(parquet_file.schema, schema)
        geo_metadata = (
            _parse_geo_metadata(schema)
            if b'geo' in (schema.metadata or {}) or not native_columns
            else None
        )
        if native_columns or (
            geo_metadata is not None and geo_metadata['version'].startswith('2.')
        ):
            schema, geo_metadata = admit_native_columns(
                pa,
                schema,
                native_columns,
                geo_metadata,
                geometry,
                stored_schema=stored_schema,
            )
        assert geo_metadata is not None
        primary = geo_metadata.get('primary_column')
        if not isinstance(primary, str):
            raise _metadata_error('primary_column is required and must be a string')
        geometry_metadata = geo_metadata.get('columns')
        if (
            not isinstance(geometry_metadata, Mapping)
            or primary not in geometry_metadata
        ):
            raise _metadata_error('primary_column must name an entry in columns')
        if primary not in schema.names:
            raise _metadata_error(
                f'primary geometry column {primary!r} not found in GeoParquet file'
            )
        selected_geometry = primary if geometry is None else geometry
        if selected_geometry not in schema.names:
            raise _metadata_error(
                f'geometry column {selected_geometry!r} not found in GeoParquet file'
            )
        if id_column is ...:
            encoded_id = (schema.metadata or {}).get(b'gometry:feature_id')
            if encoded_id is None:
                id_column = None
            else:
                try:
                    id_column = encoded_id.decode('utf-8')
                except UnicodeDecodeError as error:
                    raise _metadata_error(
                        'invalid feature ID column metadata'
                    ) from error
        if id_column is not None and not isinstance(id_column, str):
            raise TypeError('id_column must be a column name or None')
        if id_column is not None and (
            id_column not in schema.names or id_column in geometry_metadata
        ):
            raise GeometryError(
                f'feature ID column {id_column!r} is missing or is geometry'
            )
        selected_meta = _validate_column_metadata(geo_metadata, selected_geometry)
        # Schema is known: validate columns online (bounded by finite attribute set).
        # Selected geometry is already a member of the declared geometry columns.
        admitted_layouts: dict[str, _GeoParquetPhysicalLayout] = {}
        declaration_schema = stored_schema
        if stored_schema is not None and native_columns:
            # Native admission reconciles and resolves contextual frame metadata.
            # Other columns retain their original declarations through Arrow rewrites.
            native_fields = {
                field.name: field for field in schema if field.name in native_columns
            }
            declaration_schema = pa.schema([
                native_fields.get(field.name, field) for field in stored_schema
            ])
        attribute_columns = _validate_attribute_columns(
            schema,
            geo_metadata,
            columns,
            selected_geometry=selected_geometry,
            admitted_layouts=admitted_layouts,
            declaration_schema=declaration_schema,
        )

        from gometry._geoparquet_bbox import (
            candidate_groups,
            covering_column,
            covering_filter,
            query_rectangle,
        )

        coverings = (
            {
                name: covering_column(pa, schema, name, column_meta)
                for name, column_meta in geometry_metadata.items()
            }
            if geo_metadata['version'].startswith('1.')
            else {}
        )
        if columns is None:
            auxiliary_columns = set(coverings.values())
            attribute_columns = [
                name for name in attribute_columns if name not in auxiliary_columns
            ]

        predicate_columns = _predicate_columns(filters)
        rectangle = None
        if bbox is not None:
            from gometry import Space

            space = Space(
                crs=selected_meta[2], epoch=selected_meta[3], model=selected_meta[4]
            )
            rectangle, bounds = query_rectangle(bbox, space)
            covering = coverings.get(selected_geometry)
            if covering is not None:
                spatial_filter = covering_filter(
                    covering,
                    bounds,
                    space,
                    geometry_metadata[selected_geometry]['geometry_types'],
                )
                if spatial_filter is not None:
                    if predicate_columns is not None:
                        predicate_columns.append(covering)
                    filters = (
                        spatial_filter
                        if filters is None
                        else pq.filters_to_expression(filters) & spatial_filter
                    )
            if selected_geometry in native_columns:
                candidates = candidate_groups(
                    parquet_file, selected_geometry, bounds, space
                )
                groups = (
                    range(parquet_file.num_row_groups)
                    if selected_row_groups is None
                    else selected_row_groups
                )
                selected_row_groups = [group for group in groups if group in candidates]

        projected_columns = [selected_geometry, *attribute_columns]
        if id_column is not None and id_column not in projected_columns:
            projected_columns.append(id_column)
        declarations = {selected_geometry: selected_meta}
        declarations.update(
            (name, _validate_column_metadata(geo_metadata, name))
            for name in attribute_columns
            if name in geometry_metadata
        )
        resolved: dict[str, Any] = {}

        def decode_geometry(table: Any, name: str) -> GeometryArray[Geometry | None]:
            column = table[name]
            if not column.num_chunks:
                # Filtering away every row can leave no chunks from which
                # to infer the decoded storage type, notably for dictionaries.
                column = pa.chunked_array([pa.nulls(0, type=column.type)])
            if name in native_columns:
                column = pa.chunked_array(
                    [getattr(chunk, 'storage', chunk) for chunk in column.chunks],
                    type=getattr(column.type, 'storage_type', column.type),
                )
            meta, encoding, crs, epoch, model = declarations[name]
            array = _decode_geometry_column(
                pa,
                column,
                meta,
                name,
                encoding,
                crs,
                epoch,
                model,
                field=schema.field(name),
                layout=admitted_layouts[name],
                allow_m=geo_metadata['version'].startswith('2.'),
            )
            if name in resolved and array.space != resolved[name]:
                if bool(array.is_missing.all()):
                    return array.with_space(resolved[name])
                raise CRSMismatchError(
                    f'GeoParquet column {name!r} contains geometries with different coordinate reference systems'
                )
            return array

        def decode(table: Any) -> Features:
            from gometry._types import (
                Features,
                _snapshot_feature_columns,
                _snapshot_feature_ids,
            )

            geometry_array = decode_geometry(table, selected_geometry)
            if rectangle is not None:
                from gometry import intersects

                mask = intersects(geometry_array, rectangle)
                geometry_array = geometry_array[mask]
                table = table.filter(pa.array(mask))
            attributes = {
                name: decode_geometry(table, name)
                if name in declarations
                else table[name]
                for name in attribute_columns
                if name != id_column
            }
            ids = None if id_column is None else table[id_column]
            return Features._from_property_rows(
                geometry_array,
                _snapshot_feature_columns(attributes, len(geometry_array)),
                _snapshot_feature_ids(ids, len(geometry_array)),
                id_column,
                schema,
                selected_geometry,
            )

        # Keep the payload on the same reader as the footer. Dataset scans can
        # release a second reader's Python extension types on a worker after
        # interpreter finalization starts (apache/arrow#50482).
        expression = None if filters is None else pq.filters_to_expression(filters)
        # Keep decryption and its metadata inside the caller-configured reader.
        if parquet_file_options.get('decryption_properties') is None:
            selected_row_groups = _matching_row_groups(
                pa, parquet_file, selected_row_groups, expression
            )
        read_options = {
            key: value for key, value in kwargs.items() if key in _ROW_GROUP_OPTIONS
        }

        if batch_size is not None:
            read_options['batch_size'] = batch_size
        groups = (
            range(parquet_file.num_row_groups)
            if selected_row_groups is None
            else selected_row_groups
        )

        def tables(names: list[str]) -> Generator[Any, None, None]:
            # Opaque expressions may bind by position, so keep the full input
            # schema until after filtering. Named predicates need only their
            # own fields in addition to the requested output.
            fields = (
                None
                if predicate_columns is None
                else list(dict.fromkeys([*names, *predicate_columns]))
            )
            _check_batch_storage(pa, schema, fields, read_options)
            # Keep each row group's dictionaries local, preserving repetitions.
            # Arrow 26 can abort building a zero-row batch for extension types
            # over dictionaries, including on the final EOF probe. Stop at the
            # group's declared input count, before filtering.
            seen = False
            for group in groups:
                remaining = parquet_file.metadata.row_group(group).num_rows
                if remaining < 0:
                    raise pa.ArrowInvalid('Negative Parquet row count')
                if not remaining:
                    continue
                seen = True
                with closing(
                    parquet_file.iter_batches(
                        row_groups=[group], columns=fields, **read_options
                    )
                ) as batches:
                    for batch in batches:
                        remaining -= batch.num_rows
                        if remaining < 0:
                            break
                        table = pa.Table.from_batches([batch])
                        if expression is not None:
                            table = table.filter(expression).select(names)
                        yield table
                        if not remaining:
                            break
                if remaining:
                    raise pa.ArrowInvalid(
                        'Parquet row count does not match file metadata'
                    )
            if not seen:
                # Bind the predicate even when the file or selection is empty.
                empty = schema.empty_table()
                if expression is not None:
                    empty = empty.filter(expression)
                yield empty.select(names)

        if batch_size is None:
            with closing(tables(projected_columns)) as source:
                yield decode(pa.concat_tables(list(source)))
            return

        # SQL NULL does not determine the Space of an EWKB column. Probe only
        # columns without an authoritative frame, then replay on the same file.
        def resolve_unknown_frames() -> None:
            unknown = {
                name
                for name, (_, enc, crs, _, _) in declarations.items()
                if enc == 'WKB' and crs is None
            }
            if unknown:
                names = list(unknown)
                if rectangle is not None and selected_geometry not in names:
                    names.append(selected_geometry)
                with closing(tables(names)) as probe:
                    for sample in probe:
                        refined = None
                        for name in list(unknown):
                            source = sample
                            if name != selected_geometry and rectangle is not None:
                                if refined is None:
                                    from gometry import intersects

                                    refined = sample.filter(
                                        pa.array(
                                            intersects(
                                                decode_geometry(
                                                    sample, selected_geometry
                                                ),
                                                rectangle,
                                            )
                                        )
                                    )
                                source = refined
                            column = source[name]
                            if column.null_count < len(column):
                                first = column.is_valid().index(True).as_py()
                                resolved[name] = decode_geometry(
                                    source.slice(first, 1), name
                                ).space
                                unknown.remove(name)
                        if not unknown:
                            break

        resolve_unknown_frames()
        emitted = False
        with closing(tables(projected_columns)) as pages:
            for table in pages:
                page = decode(table)
                if len(page):
                    emitted = True
                    yield page
                del page, table
        if not emitted:
            yield decode(schema.empty_table().select(projected_columns))
