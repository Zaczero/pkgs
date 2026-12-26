"""Plan Arrow output fields before Execute; convert spatial values as packed columns, never as rows."""

from __future__ import annotations

from collections import deque
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from gres import errors
from gres._arrow_nested import ColumnConversion, FieldPath, leaves, rewrite
from gres._geoarrow import (
    EXTENSION,
    FAMILY,
    WKB,
    column_field,
    declared,
    spatial_field,
)
from gres._lib import ArrowLayout, first_srid, null_column, point_column
from gres._postgis import fixed_srid

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Sequence

    from arro3.core import Array, DataType, Field, RecordBatch, Schema
    from arro3.core.types import ArrowArrayExportable, ArrowSchemaExportable

    from gres._lib import Description
    from gres._postgis import SpatialPlan
    from gres._type_plan import TypePlan
    from gres._types import TemporalMode


def arrow_result(
    desc: Description,
    plan: TypePlan | None,
    requested: Schema | Mapping[str, DataType | Field] | None,
    temporal: TemporalMode,
    geoarrow: bool,
) -> ArrowResult:
    """Plan a stream's Arrow output; a reused plan keeps this for callers without a schema."""
    from arro3.core import Schema

    wire = None if plan is None else plan.wire
    shapes = (
        plan.records.arrow_types(set(plan.record_outputs))
        if plan and plan.records and plan.record_outputs
        else None
    )
    layout = ArrowLayout(desc, wire, shapes, temporal == 'exact')
    native = result = Schema.from_arrow(layout)
    defaults = (
        GeoArrowDefaults(
            native,
            desc.column_modifiers,
            None if isinstance(requested, Schema) else requested,
            plan.spatial,
        )
        if geoarrow and plan is not None and plan.spatial is not None
        else None
    )
    conversion = None
    if (target := defaults.schema() if defaults else requested) is not None:
        conversion = ResultSchema(native, target)
        if conversion.spatial:
            assert plan is not None and plan.spatial is not None
            conversion.bind(plan.spatial)
        result = conversion.schema
        if conversion.native_storage:
            layout = layout.with_storage(conversion.storage_schema.__arrow_c_schema__())
    # An undeclared SRID comes from the first values, read on context entry.
    finish = defaults if defaults and defaults.pending else None
    return layout, result, conversion, finish


def requested_schema(
    request: ArrowSchemaExportable | Mapping[str, ArrowSchemaExportable] | None,
) -> Schema | dict[str, DataType | Field] | None:
    """Admit any Arrow C schema exporter, such as a PyArrow schema, field or type.

    A mapping value that exports an unnamed field is a type override.
    """
    if request is None:
        return None
    from arro3.core import Field, Schema

    if not isinstance(request, Mapping):
        return Schema.from_arrow(request)
    overrides: dict[str, DataType | Field] = {}
    for name, override in request.items():
        field = Field.from_arrow(override)
        overrides[name] = field if field.name else field.type
    return overrides


def spatial_columns(
    request: Schema | Mapping[str, DataType | Field] | None, names: Sequence[str]
) -> set[int]:
    """Only an explicitly requested GeoArrow leaf consumes database CRS definitions."""
    if request is None:
        return set()
    from arro3.core import Field, Schema

    fields = (
        enumerate(request.field(i) for i in range(len(request)))
        if isinstance(request, Schema)
        else ((i, request[name]) for i, name in enumerate(names) if name in request)
    )
    return {
        i
        for i, f in fields
        if any(
            spatial_field(leaf)
            for _, leaf in leaves(f if isinstance(f, Field) else Field('', f), ())
        )
    }


class GeoArrowDefaults:
    """GeoArrow fields for the top-level PostGIS columns a caller leaves to the default.

    A column's type modifier fixes its layout and, when it names one, its SRID. Otherwise
    use the first non-NULL value seen during read-ahead, or the family's default CRS.
    A later value in another CRS is rejected, never relabelled. Arrays
    and composite fields keep exact EWKB unless a schema requests GeoArrow for them.
    """

    def __init__(
        self,
        native: Schema,
        modifiers: Sequence[int],
        requested: Mapping[str, DataType | Field] | None,
        catalog: SpatialPlan,
    ) -> None:
        from arro3.core import DataType, Field

        fields = [native.field(i) for i in range(len(native))]
        overridden: set[int] = set()
        for name, override in (requested or {}).items():
            indices = native.get_all_field_indices(name)
            if len(indices) != 1:
                raise errors.QueryShapeError(
                    f'Arrow override {name!r} must identify exactly one column'
                )
            index = indices[0]
            fields[index] = (
                override
                if isinstance(override, Field)
                else fields[index].with_type(override)
            )
            overridden.add(index)
        binary = (DataType.binary(), DataType.large_binary())
        self._fields = fields
        self._native = native
        self._metadata = native.metadata
        self._catalog = catalog
        self._columns = {
            i: (family.decode('ascii'), modifiers[i])
            for i, field in enumerate(fields)
            if i not in overridden
            and (family := field.metadata.get(FAMILY)) is not None
            and field.type in binary
        }
        self.pending = frozenset(
            i
            for i, (_, modifier) in self._columns.items()
            if fixed_srid(modifier) is None
        )

    def __bool__(self) -> bool:
        return bool(self._columns)

    def schema(self, inferred: Mapping[int, int] | None = None) -> Schema:
        """The requested schema, using the inferred SRIDs for unconstrained columns."""
        from arro3.core import Schema

        gm = self._catalog.gm
        assert gm is not None
        fields = list(self._fields)
        for i, (family, modifier) in self._columns.items():
            srid = fixed_srid(modifier) or (
                0 if inferred is None else inferred.get(i, 0)
            )
            fields[i] = column_field(
                gm,
                self._catalog,
                fields[i].name,
                family,
                modifier,
                srid,
                nullable=fields[i].nullable,
            )
        return Schema(fields, metadata=self._metadata)

    async def resolve(
        self, reader: AsyncIterator[ArrowArrayExportable]
    ) -> tuple[ResultSchema, deque[RecordBatch]]:
        """Infer each unframed column independently from this portal, preserving batch order."""
        from arro3.core import RecordBatch

        batches: deque[RecordBatch] = deque()
        missing = set(self.pending)
        inferred: dict[int, int] = {}
        buffered = 0
        async for chunk in reader:
            batch = RecordBatch.from_arrow(chunk)
            for i in tuple(missing):
                srid = first_srid(*batch.column(i).__arrow_c_array__())
                if srid is not None:
                    inferred[i] = srid
                    missing.remove(i)
            batches.append(batch)
            if not missing:
                break
            buffered += batch.nbytes
            if buffered >= _PREFIX_LIMIT:
                # Bound read-ahead, not the result. Unresolved fields use the
                # same defaults as at EOF; conversion checks every later CRS.
                break
        resolved = ResultSchema(self._native, self.schema(inferred))
        resolved.bind(self._catalog)
        return resolved, batches


_PREFIX_LIMIT = 64 * 1024 * 1024


def _array_element(field: Field) -> Field | None:
    """Return the element field of a native PostgreSQL array struct, if any."""
    from arro3.core import DataType

    if not DataType.is_struct(field.type):
        return None
    children = field.type.fields or ()
    if (
        len(children) == 3
        and tuple(c.name for c in children) == ('values', 'dimensions', 'lower_bounds')
        and DataType.is_large_list(children[0].type)
    ):
        return children[0].type.value_field
    return None


def _storage_leaf(source: Field, path: FieldPath) -> Field | None:
    """Resolve a target GeoArrow leaf path against a native source field.

    PostgreSQL arrays appear natively as Struct(values: LargeList(item), ...)
    while Arrow list overrides address their elements directly as one or more
    nested List or LargeList axes.
    """
    from arro3.core import DataType

    if not path:
        return source
    part, rest = path[0], path[1:]
    if part is None:
        if DataType.is_list(source.type) or DataType.is_large_list(source.type):
            item = source.type.value_field
            return None if item is None else _storage_leaf(item, rest)
        if (element := _array_element(source)) is not None:
            for depth, axis in enumerate(path, 1):
                if axis is not None:
                    break
                if (found := _storage_leaf(element, path[depth:])) is not None:
                    return found
        return None
    if DataType.is_struct(source.type):
        for child in source.type.fields or ():
            if child.name == part:
                return _storage_leaf(child, rest)
    return None


class ResultSchema:
    def __init__(
        self, native: Schema, requested: Schema | Mapping[str, DataType | Field]
    ) -> None:
        from arro3.core import DataType, Field, Schema

        fields = [native.field(i) for i in range(len(native))]
        if isinstance(requested, Schema):
            if requested.names != native.names:
                raise errors.QueryShapeError(
                    'Arrow schema must match the projection names and order'
                )
            fields = [requested.field(i) for i in range(len(requested))]
            metadata = requested.metadata
        else:
            metadata = native.metadata
            for name, override in requested.items():
                indices = native.get_all_field_indices(name)
                if len(indices) != 1:
                    raise errors.QueryShapeError(
                        f'Arrow override {name!r} must identify exactly one column'
                    )
                index = indices[0]
                fields[index] = (
                    override
                    if isinstance(override, Field)
                    else fields[index].with_type(override)
                )
        self.native_storage: bool = False
        self.spatial: dict[int, dict[FieldPath, tuple[Field, str]]] = {}
        exposed: dict[int, Field] = {}
        self.required: list[int] = [i for i, f in enumerate(fields) if not f.nullable]
        for i, target in enumerate(fields):
            source = native.field(i)
            if source.name != target.name:
                raise errors.QueryShapeError(
                    'Arrow override cannot rename a result column'
                )
            requested_spatial = {
                path: leaf for path, leaf in leaves(target, ()) if spatial_field(leaf)
            }
            if requested_spatial:
                restore: dict[FieldPath, ColumnConversion] = {}
                labels: dict[FieldPath, ColumnConversion] = {}
                self.spatial[i] = {}
                for path, leaf in requested_spatial.items():
                    storage = _storage_leaf(source, path)
                    if (
                        storage is None
                        or (family := storage.metadata.get(FAMILY)) is None
                    ):
                        raise errors.UnsupportedTypeError(
                            f'GeoArrow field {leaf.name!r} requires a PostGIS source'
                        )
                    if any(
                        key in leaf.metadata
                        and leaf.metadata[key] != storage.metadata.get(key)
                        for key in (b'gres.domain.name', b'gres.domain.schema')
                    ):
                        raise errors.QueryShapeError(
                            'GeoArrow override changes a PostgreSQL domain identity'
                        )
                    domain = {
                        key: value
                        for key, value in storage.metadata.items()
                        if key.startswith(b'gres.domain.')
                    }
                    if domain:
                        leaf = leaf.with_metadata(dict(leaf.metadata) | domain)
                        labels[path] = ColumnConversion(leaf, _identity)
                    self.spatial[i][path] = (leaf, family.decode('ascii'))
                    restore[path] = ColumnConversion(storage, _identity)
                labelled = rewrite(target, (), labels) if labels else None
                exposed[i] = labelled.field if labelled else target
                transport = rewrite(target, (), restore)
                assert transport is not None
                target = fields[i] = transport.field
            if any(
                source.metadata.get(k) != target.metadata.get(k)
                for k in source.metadata.keys() | target.metadata.keys()
                if k.startswith((
                    b'gres.postgres.',
                    b'gres.temporal',
                    b'gres.network.',
                    b'gres.pgvector.',
                    b'gres.geometric.',
                ))
            ):
                raise errors.UnsupportedTypeError(
                    'Arrow override cannot relabel PostgreSQL storage metadata'
                )
            if (
                source.metadata.get(b'gres.pgvector.type') == b'halfvec'
                and source.type != target.type
            ):
                # Rust verifies the list dimension, scalar width and nested field identity.
                self.native_storage = True
                continue
            if b'gres.numeric.typmod' in source.metadata:
                if target.type != source.type:
                    if not (
                        DataType.is_decimal128(target.type)
                        or DataType.is_decimal256(target.type)
                        or target.type == DataType.large_string()
                    ):
                        raise errors.UnsupportedTypeError(
                            f'incompatible numeric Arrow storage for {target.name!r}'
                        )
                    self.native_storage = True
                if EXTENSION in target.metadata or FAMILY in target.metadata:
                    raise errors.UnsupportedTypeError(
                        'numeric Arrow storage cannot be relabelled as an extension'
                    )
                fields[i] = target.with_metadata(
                    dict(target.metadata)
                    | {b'gres.numeric.typmod': source.metadata[b'gres.numeric.typmod']}
                )
                continue
            if target.type == DataType.month_day_nano_interval() and DataType.is_struct(
                source.type
            ):
                self.native_storage = (
                    True  # Native layout admission verifies the SQL source.
                )
                continue
            if DataType.is_struct(source.type) and (
                DataType.is_list(target.type) or DataType.is_large_list(target.type)
            ):
                if target.metadata != source.metadata:
                    raise errors.QueryShapeError(
                        'Arrow list override cannot relabel a PostgreSQL array'
                    )
                self.native_storage = True
                continue
            if DataType.is_struct(source.type) and DataType.is_struct(target.type):
                # arro3 type equality ignores nested field metadata. Rust checks the complete type.
                self.native_storage = True
            family = source.metadata.get(FAMILY)
            if (
                target.type != source.type
                or target.metadata.get(FAMILY) != family
                or target.metadata.get(EXTENSION) != source.metadata.get(EXTENSION)
                or target.metadata.get(b'ARROW:extension:metadata', b'')
                != source.metadata.get(b'ARROW:extension:metadata', b'')
            ):
                raise errors.UnsupportedTypeError(
                    f'unsupported Arrow conversion for column {target.name!r}'
                )
        self.storage_schema: Schema = Schema(fields, metadata=metadata)
        self.schema: Schema = Schema(
            [exposed.get(i, f) for i, f in enumerate(fields)], metadata=metadata
        )
        self.conversions: dict[int, ColumnConversion] = {}

    def bind(self, catalog: SpatialPlan) -> None:
        from functools import partial

        from arro3.core import DataType, Field

        assert catalog.gm is not None
        for i, spatial in self.spatial.items():
            replacements: dict[FieldPath, ColumnConversion] = {}
            for path, (field, family) in spatial.items():
                frame = declared(
                    catalog.gm, field, family, errors.QueryShapeError
                ).space
                # The input reader can accept physical layouts the native output
                # writer does not produce. Decide this before executing SQL, not
                # on the first non-NULL value of an effectful RETURNING stream.
                if field.metadata[EXTENSION] != WKB:
                    storage = field.type
                    while DataType.is_list(storage):
                        item = storage.value_field
                        assert item is not None
                        storage = item.type
                    if DataType.is_large_list(storage) or DataType.is_fixed_size_list(
                        storage
                    ):
                        raise errors.QueryShapeError(
                            'native GeoArrow export needs separated coordinate fields and 32-bit list offsets; use geoarrow.wkb for binary output'
                        )
                convert: Callable[[Array], Array] = partial(
                    _export, catalog, field, family, frame
                )
                if field.metadata[
                    EXTENSION
                ] == b'geoarrow.point' and field.type == DataType.struct([
                    Field('x', DataType.float64()),
                    Field('y', DataType.float64()),
                ]):
                    convert = _PointExport(convert)
                replacements[path] = ColumnConversion(field, convert)
            conversion = rewrite(
                self.storage_schema.field(i),
                (),
                replacements,
                failure=errors.DecodingError,
            )
            assert conversion is not None
            self.conversions[i] = conversion

    def convert(self, batch: RecordBatch) -> RecordBatch:
        for i in self.required:
            if batch.column(i).null_count:
                raise errors.DecodingError(
                    f'NULL in nonnullable Arrow column {self.schema.field(i).name!r}'
                )
        for i, conversion in self.conversions.items():
            batch = batch.set_column(  # pyright: ignore[reportUnknownMemberType] - arro3 also accepts untyped foreign arrays.
                i, conversion.field, conversion.apply(batch.column(i))
            )
        return batch.with_schema(self.schema)


def _identity(source: Array) -> Array:
    return source


class _PointExport:
    """Remember one verified SRID per stream column, not a connection-wide CRS assumption."""

    def __init__(self, general: Callable[[Array], Array]) -> None:
        self.general = general
        self.verified: int | None = None

    def __call__(self, source: Array) -> Array:
        from arro3.core import Array

        if (
            source.null_count != len(source)
            and (native := point_column(*source.__arrow_c_array__())) is not None
        ):
            pair, srid, index = native
            if srid != self.verified:
                # All present rows have identical EWKB layout and local SRID. Keep the same
                # CRS/Space, axis and schema checks as the general geometry conversion.
                self.general(source.slice(index, 1))
                self.verified = srid
            return Array.from_arrow_pycapsule(*pair)  # pyright: ignore[reportUnknownMemberType] - arro3 leaves capsule types unannotated.
        return self.general(source)


def _export(
    catalog: SpatialPlan, field: Field, family: str, frame: Any, source: Array
) -> Array:
    from arro3.core import Array

    if source.null_count == len(source):
        encoded = (
            source
            if source.type == field.type
            else Array.from_arrow_pycapsule(  # pyright: ignore[reportUnknownMemberType] - arro3 leaves capsule arguments unannotated.
                *null_column(field.__arrow_c_schema__(), len(source))
            )
        )
    else:
        assert catalog.gm is not None
        try:
            values = catalog.gm.from_wkb(
                source,
                srids=catalog,
                convention='postgis_geography' if family == 'geography' else None,
            )
            space = values.space
            if space != frame and not (
                space.model == frame.model
                and space.epoch == frame.epoch
                and space.crs is not None
                and frame.crs is not None
                and space.crs.same_as(frame.crs, mode='ignore_axis_order')
            ):
                raise errors.DecodingError(
                    f'column {field.name!r} has a value in another CRS than its GeoArrow '
                    'field; a GeoArrow column has one CRS, so transform the values in SQL '
                    "(ST_Transform) or pass geometry='exact' to keep each value's SRID"
                )
            if field.metadata[EXTENSION] == WKB:
                encoded = Array.from_arrow(
                    values.to_wkb_column(
                        convention='left' if family == 'geography' else None
                    )
                )
            else:
                encoded = Array.from_arrow(values)
                if (
                    encoded.field.metadata.get(EXTENSION) != field.metadata[EXTENSION]
                    or encoded.type != field.type
                ):
                    raise errors.DecodingError(
                        f'database geometry kind or dimensions disagree with GeoArrow field {field.name!r}'
                    )
        except (catalog.gm.GeometryError, catalog.gm.GeometryTypeError) as exc:
            raise errors.DecodingError(
                f'cannot convert PostGIS {family} column {field.name!r} to GeoArrow: '
                f"{exc}; pass geometry='exact' for each value's exact EWKB"
            ) from exc
    if encoded.type == field.type:
        return encoded
    try:
        return encoded.cast(field.type)
    except Exception as exc:
        raise errors.DecodingError(
            f'cannot fit the exported values in Arrow field {field.name!r}'
        ) from exc


if TYPE_CHECKING:
    from typing import TypeAlias

    ArrowResult: TypeAlias = tuple[
        ArrowLayout,
        Schema,
        ResultSchema | None,
        GeoArrowDefaults | None,
    ]
    """Native layout, result schema, its conversion, and a per-stream CRS inference step if needed."""
