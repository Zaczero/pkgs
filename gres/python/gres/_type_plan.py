"""Admit row and Arrow representations before the statement can execute."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, TypeAlias, cast

from gres import errors
from gres._adapters import (
    BindingsByType,
    ColumnAdapters,
    FieldBinding,
    Transform,
    TypeBinding,
    check_column_types,
    column_bindings,
    compose,
)
from gres._array import Array
from gres._catalog import describe_types, spatial_types
from gres._composite import RecordResult, Records, StagedInput
from gres._identifier import Identifier
from gres._lib import ArrayCodec, ArrayElement, Description, SessionHandle, WirePlan
from gres._pgvalue import PgValue
from gres._postgis import SpatialInputs, SpatialPlan, spatial_binding_hint
from gres._sync_bridge import as_backend, run_sync

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from gres._arrow_schema import ArrowResult
    from gres._decoding import Decoding
    from gres._lib import Entry, RowChecks
    from gres._rows import RowCheck
    from gres._types import TemporalMode

CatalogRow: TypeAlias = 'tuple[RowChecks | None, list[Transform | None] | None]'

_PlanKey: TypeAlias = tuple[
    int, int, bool, bool, bool, bool, frozenset[int] | None, bool, int | None
]
# Plans and field declarations live per SessionHandle (`backend.plan_cache()`), avoiding
# module-global WeakKeyDictionary contention on free-threaded Python and sharing entries
# between sync and async adapters.
_RETAINED_PLANS = 256


@dataclass(frozen=True, slots=True)
class _Fields:
    """Catalog declarations, not the format or encoded values chosen by a call."""

    bindings: BindingsByType
    catalog: dict[int, Entry]
    inputs: dict[int, FieldBinding]
    outputs: dict[int, FieldBinding]


async def _fields(
    backend: SessionHandle,
    column_oids: list[int],
    bindings: BindingsByType,
    oids: list[int],
    unknown: list[int],
    slots: list[int],
    columns: dict[int, TypeBinding],
    row_output: bool,
) -> _Fields:
    needed = set(unknown).union(oids[i] for i in slots)
    if bindings.by_name:
        needed.update(oids, column_oids if row_output else ())
    needed.update(column_oids[i] for i in columns)
    catalog = await describe_types(backend, sorted(needed)) if needed else {}
    if columns:
        await check_column_types(backend, columns, column_oids, catalog)
    inputs: dict[int, FieldBinding] = {}
    if bindings.by_name:
        for oid in set(oids):
            if (selected := bindings.field(catalog[oid], output=False)) is not None:
                inputs[oid] = selected
    outputs: dict[int, FieldBinding] = {}
    if row_output and (bindings.by_name or columns):
        for i, oid in enumerate(column_oids):
            if (i in columns or bindings.by_name) and (
                selected := bindings.field(
                    catalog[oid], output=True, override=columns.get(i)
                )
            ) is not None:
                outputs[i] = selected
    return _Fields(bindings, catalog, inputs, outputs)


def _input_error(
    desc: Description, slot: int, value: object, target: str, error: errors.Error
) -> errors.Error:
    """Attach the catalog type and original placeholder only when admission fails."""
    desc.label_parameter(slot, error)
    error._phase = 'encode'
    error._python_type = type(value)
    error._postgres_type = target
    return error


def _hex(encode: Callable[[object], bytes]) -> Callable[[object], bytes]:
    """Render a spatial element as text PostGIS reads in an array literal.

    A str passes through as given (WKT, EWKT or hex EWKB); other values become hex EWKB.
    """
    return lambda value: (
        value.encode() if isinstance(value, str) else encode(value).hex().encode()
    )


def _unsupported_column(
    desc: Description, index: int, name: str, reason: str
) -> errors.UnsupportedTypeError:
    error = errors.UnsupportedTypeError(f'{reason} for {name}')
    error._phase = 'describe'
    error._column_index = index
    error._column_name = desc.names[index]
    error._postgres_type = name
    return error


class TypePlan:
    def __init__(
        self,
        spatial: SpatialPlan | None,
        opaque: dict[int, Identifier],
        arrays: dict[int, ArrayCodec],
        text_arrays: dict[int, ArrayElement],
        outputs: dict[int, FieldBinding],
        json_oids: set[int],
        records: Records | None,
        record_outputs: dict[int, bool],
        columns: dict[int, TypeBinding],
        bindings: BindingsByType,
        wire: WirePlan,
        model_columns: set[int] | None,
    ) -> None:
        self.spatial = spatial
        self.opaque = opaque
        self.arrays = arrays
        self.text_arrays = text_arrays
        self.outputs = outputs
        self.json_oids = json_oids
        self.columns = columns
        self.record_outputs = record_outputs
        self.records = records
        self.bindings = bindings
        self.wire = wire
        self.model_columns = model_columns
        self.row_checks: dict[tuple[RowCheck, bool, bool, bool, bool], CatalogRow] = {}
        self._decoders: dict[
            tuple[bool, bool, object, bool], list[Callable[[object], object] | None]
        ] = {}
        # Arrow output by (temporal, geoarrow) for streams without a caller schema.
        self.arrow: dict[tuple[TemporalMode, bool], ArrowResult] = {}

    def row_classes(
        self,
        desc: Description,
        index: int,
        oid: int,
        policy: Decoding,
        result: RecordResult | None = None,
    ) -> tuple[type, ...]:
        """Known classes after decoding, or an empty tuple for a dynamic result."""
        from gres._json import json_classes
        from gres._lib import EwkbGeography, EwkbGeometry

        array = Array if policy.arrays == 'exact' else list
        field = self.outputs.get(index)
        if self.records and oid in self.record_outputs:
            return self.records.result_classes(
                self.records.types[oid],
                self.bindings,
                policy,
                field,
                self.columns.get(index),
                self.spatial,
                self.geometry_is_exact(index, policy.geometry == 'exact'),
                result,
            )
        if field:
            return field.result_classes(array)
        if oid in self.arrays or oid in self.text_arrays:
            return (array,)
        if oid in self.opaque:
            return (PgValue,)
        if oid in self.json_oids:
            return json_classes(policy.json == 'document')
        if self.spatial and (family := self.spatial.families.get(oid)) is not None:
            if self.geometry_is_exact(index, policy.geometry == 'exact'):
                return (EwkbGeography if family == 'geography' else EwkbGeometry,)
            return ()
        return tuple(desc.row_classes(index, self.wire, policy.temporal == 'exact', ()))

    def geometry_is_exact(self, index: int, exact: bool) -> bool:
        return exact or (
            self.model_columns is not None and index not in self.model_columns
        )

    def decoders(
        self,
        desc: Description,
        exact: bool,
        exact_arrays: bool,
        json_decoder: Callable[..., object],
        temporal_exact: bool,
        *,
        records: dict[int, RecordResult] | None = None,
    ) -> list[Callable[[object], object] | None]:
        """Column decoders for these options, built once per plan."""
        # Record constructors belong to the row target, not the policy cache.
        if records:
            return self._build_decoders(
                desc,
                exact,
                exact_arrays,
                json_decoder,
                temporal_exact,
                records,
            )
        key = (exact, exact_arrays, json_decoder, temporal_exact)
        if (cached := self._decoders.get(key)) is not None:
            return cached
        codecs = self._build_decoders(
            desc, exact, exact_arrays, json_decoder, temporal_exact
        )
        self._decoders[key] = codecs
        return codecs

    def _build_decoders(
        self,
        desc: Description,
        exact: bool,
        exact_arrays: bool,
        json_decoder: Callable[..., object],
        temporal_exact: bool,
        records: dict[int, RecordResult] | None = None,
    ) -> list[Callable[[object], object] | None]:
        oids = desc.columns
        codecs: list[Callable[[object], object] | None] = [None] * len(oids)
        for i, oid in enumerate(oids):
            geometry_exact = self.geometry_is_exact(i, exact)
            if self.spatial and (family := self.spatial.families.get(oid)) is not None:
                codecs[i] = self.spatial.decoder(family, f'column {i}', geometry_exact)
            field = self.outputs.get(i)
            if field and field.wire:
                codecs[i] = compose(
                    cast('Transform', field.wire.decoder(exact_arrays)), field.whole
                )
                continue
            child = field.leaf if field else None
            if self.records is not None and oid in self.record_outputs:
                codecs[i] = self.records.decoder(
                    self.records.types[oid],
                    self.bindings,
                    exact_arrays,
                    json_decoder,
                    self.columns.get(i),
                    binary=self.record_outputs[oid],
                    spatial=self.spatial,
                    geometry_exact=geometry_exact,
                    temporal_exact=temporal_exact,
                    leaf=child,
                    result=records.get(i) if records is not None else None,
                )
            elif array := self.arrays.get(oid):
                codecs[i] = cast(
                    'Callable[[object],object]',
                    partial(
                        array.decode,
                        temporal_exact=temporal_exact,
                        exact=exact_arrays,
                        carrier=Array,
                        convert=compose(
                            json_decoder if array.json_elements else codecs[i], child
                        ),
                    ),
                )
            elif (element := self.text_arrays.get(oid)) is not None:
                parts = element.opaque_name
                wrap = (
                    cast('Transform', partial(PgValue, type=Identifier(*parts)))
                    if parts is not None
                    else None
                )
                convert = compose(wrap, child)
                codecs[i] = cast(
                    'Callable[[object],object]',
                    partial(
                        element.decode_text,
                        exact=exact_arrays,
                        carrier=Array,
                        convert=convert,
                    ),
                )
            elif name := self.opaque.get(oid):
                codecs[i] = cast(
                    'Callable[[object],object]', partial(PgValue, type=name)
                )
            elif oid in self.json_oids:
                codecs[i] = json_decoder
            if field:
                codecs[i] = compose(codecs[i], field.whole)
        return codecs

    @staticmethod
    async def prepare(
        backend: SessionHandle,
        desc: Description,
        params: Sequence[object],
        exact: bool,
        strict: bool,
        bindings: BindingsByType,
        *,
        max_value_bytes: int | None,
        row_output: bool = True,
        arrow_output: bool = False,
        geo_columns: set[int] | None = None,
        geoarrow: bool = False,
        overrides: ColumnAdapters | None = None,
        row_check: RowCheck | None = None,
    ) -> tuple[TypePlan | None, Sequence[object]]:
        results = row_output or arrow_output
        admission = desc.discovery(
            params, PgValue, results, bool(bindings.by_name) or overrides is not None
        )
        if admission is None:
            return None, params
        oids = desc.params
        unknown, slots = admission
        declared = (
            row_check.declaration(desc) if row_check is not None and unknown else None
        )
        if declared is not None:
            geo_columns = declared.model_columns
        # Reuse declarations, or the whole plan if it has no value-dependent encoding.
        # Writes in this transaction may have changed spatial_ref_sys rows it relies on.
        key: _PlanKey | None = None
        cached: _Fields | None = None
        if not slots and overrides is None and not backend.transaction_writes:
            key = (
                desc.signature_id,
                backend.metadata_generation,
                exact,
                strict,
                row_output,
                arrow_output,
                None if geo_columns is None else frozenset(geo_columns),
                geoarrow,
                max_value_bytes,
            )
            candidate = backend.plan_cache().get(key)
            if candidate is not None and (
                candidate.bindings is bindings
                or candidate.bindings.same_adapters(bindings)
            ):
                if isinstance(candidate, TypePlan):
                    return candidate, params
                cached = candidate
        column_oids = (
            declared.oids if declared is not None else desc.columns if results else []
        )
        carriers = {i: cast('PgValue', params[i]) for i in slots}
        try:
            columns = (
                column_bindings(overrides, desc.names) if overrides is not None else {}
            )
            fields = (
                cached
                if cached is not None
                else await _fields(
                    backend,
                    column_oids,
                    bindings,
                    oids,
                    unknown,
                    slots,
                    columns,
                    row_output,
                )
            )
            catalog, inputs, outputs = fields.catalog, fields.inputs, fields.outputs
            writers = {oid: f.wire for oid, f in inputs.items() if f.wire is not None}
            readers = {i: f.wire for i, f in outputs.items() if f.wire is not None}
            families, namespace = spatial_types(catalog)
            arrays = {
                oid: codec
                for oid in unknown
                if (element := catalog[oid].element) is not None
                and (codec := element.codec(max_value_bytes)) is not None
            }
            if geoarrow:
                # The GeoArrow default covers top-level PostGIS columns; arrays and
                # composite fields stay exact EWKB unless the schema selects them.
                geo_columns = (geo_columns or set()) | {
                    i
                    for i, oid in enumerate(column_oids)
                    if oid in families and oid not in arrays
                }
                exact = not geo_columns
            vector_arrays = {
                oid: element
                for oid in set(oids) & arrays.keys()
                if (element := catalog[oid].element) is not None
                and element.scalar_oid in (22, 30)
            }
            text_arrays = {
                oid: element
                for oid in unknown
                if oid not in arrays and (element := catalog[oid].element) is not None
            }
            scalars = {
                oid: catalog[oid]
                for oid in unknown
                if catalog[oid].scalar_oid is not None
            }
            record_input_types = {
                oid
                for i, (oid, value) in enumerate(zip(oids, params, strict=True))
                if i not in carriers
                and value is not None
                and oid not in writers
                and oid in catalog
                and catalog[oid].container_oid is not None
            }
            record_output_types = {
                oid
                for i, oid in enumerate(column_oids)
                if (row_output or arrow_output)
                and i not in readers
                and oid in catalog
                and catalog[oid].container_oid is not None
            }
            record_roots = record_input_types | record_output_types
            records = (
                await Records.discover(
                    backend,
                    catalog,
                    bindings,
                    inputs=record_input_types,
                    outputs=record_output_types,
                    native_output=arrow_output,
                    max_value_bytes=max_value_bytes,
                )
                if record_roots
                else None
            )
            record_formats = (
                {
                    oid: records.formats(catalog[oid], bindings, output=False)[0]
                    for oid in record_input_types
                }
                if records
                else {}
            )
            output_bindings = (
                BindingsByType(()) if arrow_output and record_output_types else bindings
            )
            record_outputs = (
                {
                    oid: records.formats(
                        catalog[oid], output_bindings, output=True, strict=strict
                    )[0]
                    for oid in record_output_types
                }
                if records
                else {}
            )
            requirements = SpatialInputs()
            captures: dict[int, StagedInput] = {}
            if records:
                for oid in record_input_types:
                    if ns := records.spatial_namespace({oid}, bindings, output=False):
                        namespace = ns
                        captures[oid] = records.capture(
                            catalog[oid], bindings, requirements
                        )
            record_inputs = (
                {
                    oid: records.parameter(
                        catalog[oid], bindings, binary=record_formats[oid]
                    )
                    for oid in record_input_types
                    if oid not in captures
                }
                if records
                else {}
            )
            opaque = {
                oid: Identifier(*catalog[oid].parts)
                for oid in unknown
                if oid not in families
                and oid not in arrays
                and oid not in scalars
                and oid not in text_arrays
                and oid not in record_roots
            }
            for i, oid in enumerate(column_oids):
                if i in readers or oid in record_roots:
                    continue
                if oid in text_arrays and (
                    (strict and text_arrays[oid].opaque_name is not None)
                    or not text_arrays[oid].io.text_output
                ):
                    raise _unsupported_column(
                        desc,
                        i,
                        Identifier(*catalog[oid].parts)._sql(),
                        'array element has no native codec',
                    )
                if oid in opaque and (strict or not catalog[oid].io.text_output):
                    raise _unsupported_column(
                        desc, i, opaque[oid]._sql(), 'no permitted result codec'
                    )
            # Native array encoders own leaf conversion and the final parameter format.
            inline_leaves = {
                oid: f.leaf
                for oid, f in inputs.items()
                if f.leaf is not None and oid in arrays and oid not in families
            }
            # Lower application values once before inspecting them for CRS needs or capturing raw fields.
            original = params
            if inputs:
                lowered = list(params)
                for i, (oid, v) in enumerate(zip(oids, params, strict=True)):
                    if (
                        i not in carriers
                        and v is not None
                        and (f := inputs.get(oid)) is not None
                        and (
                            transform := f.whole
                            if oid in inline_leaves
                            else f.input(catalog[oid])
                        )
                        is not None
                    ):
                        try:
                            lowered[i] = transform(v)
                        except (
                            errors.EncodingError,
                            errors.UnsupportedTypeError,
                        ) as exc:
                            _input_error(
                                desc, i, v, Identifier(*catalog[oid].parts)._sql(), exc
                            )
                            raise
                        if isinstance(lowered[i], PgValue):
                            carriers[i] = cast('PgValue', lowered[i])
                params = lowered
            formats: dict[int, bool] = {}
            # A str is the PostgreSQL text form of any type; the server's input function
            # parses it, so none of the conversions below applies to it.
            text_inputs: set[int] = set()
            for i, (oid, value) in enumerate(zip(oids, params, strict=True)):
                if oid in catalog and catalog[oid].kind == 'p':
                    target = Identifier(*catalog[oid].parts)._sql()
                    raise _input_error(
                        desc,
                        i,
                        original[i],
                        target,
                        errors.UnsupportedTypeError(
                            f'{target} is not a bindable PostgreSQL type'
                        ),
                    )
                if isinstance(value, PgValue):
                    entry = catalog[oid]
                    if value.type.parts != entry.parts:
                        target = Identifier(*entry.parts)._sql()
                        raise _input_error(
                            desc,
                            i,
                            original[i],
                            target,
                            errors.EncodingError(
                                f'parameter requires {target}, not {value.type._sql()}'
                            ),
                        )
                    binary = value.format == 'binary'
                    if not (entry.io.binary_input if binary else entry.io.text_input):
                        target = Identifier(*entry.parts)._sql()
                        raise _input_error(
                            desc,
                            i,
                            original[i],
                            target,
                            errors.UnsupportedTypeError(
                                f'{target} does not accept this parameter format'
                            ),
                        )
                    formats[i] = binary
                elif writer := writers.get(oid):
                    formats[i] = writer.binary
                elif (
                    isinstance(value, str)
                    and i not in carriers
                    and (
                        oid in record_formats
                        or oid in opaque
                        or oid in arrays
                        or oid in text_arrays
                        or oid in families
                    )
                ):
                    formats[i] = False
                    text_inputs.add(i)
                elif oid in record_formats:
                    formats[i] = record_formats[oid]
                elif oid in opaque and value is None:
                    formats[i] = (
                        False  # NULL still has a wire format; do not require binary receive.
                    )
                elif oid in opaque:
                    target = opaque[oid]._sql()
                    raise _input_error(
                        desc,
                        i,
                        original[i],
                        target,
                        errors.EncodingError(
                            f'parameter requires PgValue with type {target}'
                        ),
                    )
            spatial = None
            encoded: Sequence[object] = params
            nested_namespace = (
                records.spatial_namespace(
                    record_output_types
                    if geo_columns is None
                    else {
                        oid
                        for i, oid in enumerate(column_oids)
                        if i in geo_columns and oid in record_output_types
                    },
                    output_bindings,
                    output=True,
                )
                if records and (row_output or (arrow_output and not exact))
                else None
            )
            namespace = namespace or nested_namespace
            pending = (
                {
                    i: stage.capture(v)
                    for i, (oid, v) in enumerate(zip(oids, params, strict=True))
                    if i not in carriers
                    and i not in text_inputs
                    and v is not None
                    and (stage := captures.get(oid)) is not None
                }
                if captures
                else {}
            )
            if namespace is not None:
                try:
                    spatial = await SpatialPlan.prepare(
                        backend,
                        families,
                        namespace,
                        oids,
                        params,
                        zip(column_oids, desc.column_modifiers, strict=True)
                        if results and not exact
                        else (),
                        exact or not results,
                        arrays,
                        writers,
                        readers,
                        nested_output=nested_namespace is not None,
                        geo_columns=geo_columns,
                        requirements=requirements,
                    )
                except errors.UnsupportedTypeError as exc:
                    # No Gometry codec was available. A recognized unadapted input
                    # has the same migration path whether or not Gometry is installed.
                    for i, (oid, value) in enumerate(zip(oids, params, strict=True)):
                        if (
                            i not in carriers
                            and oid not in writers
                            and oid not in arrays
                            and (family := families.get(oid)) is not None
                            and (hint := spatial_binding_hint(value, family))
                            is not None
                        ):
                            raise _input_error(
                                desc,
                                i,
                                original[i],
                                Identifier(*catalog[oid].parts)._sql(),
                                errors.EncodingError(hint),
                            ) from exc
                    raise
            needs_array_nulls = False
            if (
                spatial is not None
                or carriers
                or arrays
                or text_arrays
                or writers
                or record_inputs
            ):
                values = list(encoded)
                for i, (oid, v) in enumerate(zip(oids, encoded, strict=True)):
                    try:
                        if i in text_inputs:
                            continue
                        if i in carriers:
                            values[i] = carriers[i].data
                        elif v is not None and (writer := writers.get(oid)) is not None:
                            values[i], nulls = writer.parameter(v, max_value_bytes)
                            needs_array_nulls |= nulls
                        elif i in pending:
                            assert spatial is not None
                            values[i] = captures[oid].finish(spatial, pending[i])
                        elif v is not None and (record_input := record_inputs.get(oid)):
                            values[i], nulls = record_input(v)
                            needs_array_nulls |= nulls
                        elif (
                            v is not None
                            and (vectors := vector_arrays.get(oid)) is not None
                        ):
                            values[i], nulls = vectors.encode_text(
                                v, None, inline_leaves.get(oid), max_value_bytes
                            )
                            formats[i] = False
                            needs_array_nulls |= nulls
                        elif v is not None and (array := arrays.get(oid)) is not None:
                            convert = (
                                partial(spatial.encode_leaf, family=families[oid])
                                if spatial is not None and oid in families
                                else None
                            )
                            values[i], formats[i], nulls = array.encode_parameter(
                                v,
                                convert,
                                inline_leaves.get(oid),
                                None if convert is None else _hex(convert),
                            )
                            needs_array_nulls |= nulls
                        elif (
                            v is not None
                            and spatial is not None
                            and (family := families.get(oid)) is not None
                        ):
                            values[i] = spatial.encode_leaf(v, family=family)
                        elif (
                            v is not None
                            and (element := text_arrays.get(oid)) is not None
                        ):
                            if element.opaque_name is None:
                                values[i], nulls = element.encode_text(
                                    v, limit=max_value_bytes
                                )
                                formats[i] = False
                            else:
                                values[i], formats[i], nulls = element.encode_opaque(
                                    v, PgValue, max_value_bytes
                                )
                            needs_array_nulls |= nulls
                    except (errors.EncodingError, errors.UnsupportedTypeError) as exc:
                        _input_error(
                            desc,
                            i,
                            original[i],
                            Identifier(*catalog[oid].parts)._sql(),
                            exc,
                        )
                        raise
                encoded = values
            wire = WirePlan(
                {oid: family for oid, family in families.items() if oid not in arrays},
                {oid: (name.parts[0], name.parts[1]) for oid, name in opaque.items()},
                formats,
                {
                    oid: element
                    for oid in arrays.keys() | text_arrays.keys()
                    if (element := catalog[oid].element) is not None
                },
                {
                    i: record_outputs[oid]
                    for i, oid in enumerate(column_oids)
                    if oid in record_outputs
                }
                | {i: r.binary for i, r in readers.items()},
                scalars,
                needs_array_nulls,
            )
            plan = TypePlan(
                spatial,
                opaque,
                arrays,
                text_arrays,
                outputs,
                {
                    oid
                    for oid in column_oids
                    if oid in (114, 3802)
                    or (oid in scalars and catalog[oid].scalar_oid in (114, 3802))
                },
                records,
                record_outputs,
                columns,
                bindings,
                wire,
                geo_columns,
            )
        except errors.Error as e:
            if e.dispatch_state is None:
                e._dispatch_state = 'not_sent'
                e._connection_invalidated = False
            raise
        else:
            retained = None
            if key is not None and cached is None:
                if inputs:
                    retained = fields
                elif not carriers and not set(unknown).intersection(oids):
                    retained = plan
                elif not carriers and desc.builtin_array_dependencies:
                    # The codecs are stable, not the encoding: e.g. a later array may
                    # contain text representations and use the server's input function.
                    retained = fields
            if retained is not None and key is not None:
                session = backend.plan_cache()
                if len(session) >= _RETAINED_PLANS:
                    session.clear()
                session[key] = retained
            return plan, encoded

    @staticmethod
    def prepare_sync(
        backend: SessionHandle,
        desc: Description,
        params: Sequence[object],
        exact: bool,
        strict: bool,
        bindings: BindingsByType,
        *,
        max_value_bytes: int | None,
        row_output: bool = True,
        arrow_output: bool = False,
        geo_columns: set[int] | None = None,
        geoarrow: bool = False,
        overrides: ColumnAdapters | None = None,
        row_check: RowCheck | None = None,
        expires: float | None = None,
    ) -> tuple[TypePlan | None, Sequence[object]]:
        """Pure-sync fast path for builtin and cached plans; drives `prepare()` synchronously on misses."""
        results = row_output or arrow_output
        admission = desc.discovery(
            params, PgValue, results, bool(bindings.by_name) or overrides is not None
        )
        if admission is None:
            return None, params
        unknown, slots = admission
        if not slots and overrides is None and not backend.transaction_writes:
            declared = (
                row_check.declaration(desc)
                if row_check is not None and unknown
                else None
            )
            effective_geo = (
                declared.model_columns if declared is not None else geo_columns
            )
            key: _PlanKey = (
                desc.signature_id,
                backend.metadata_generation,
                exact,
                strict,
                row_output,
                arrow_output,
                None if effective_geo is None else frozenset(effective_geo),
                geoarrow,
                max_value_bytes,
            )
            candidate = backend.plan_cache().get(key)
            if isinstance(candidate, TypePlan) and (
                candidate.bindings is bindings
                or candidate.bindings.same_adapters(bindings)
            ):
                return candidate, params
        return run_sync(
            TypePlan.prepare(
                as_backend(backend, expires),
                desc,
                params,
                exact,
                strict,
                bindings,
                max_value_bytes=max_value_bytes,
                row_output=row_output,
                arrow_output=arrow_output,
                geo_columns=geo_columns,
                geoarrow=geoarrow,
                overrides=overrides,
                row_check=row_check,
            )
        )
