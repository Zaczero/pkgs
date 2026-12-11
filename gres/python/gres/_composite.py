"""Discover live PostgreSQL record attributes and compile native field layouts for an operation."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, cast

from gres import errors
from gres._adapters import CompositeBinding, compose, compose_input
from gres._array import Array
from gres._catalog import describe_types
from gres._identifier import Identifier
from gres._json import json_classes
from gres._lib import (
    EwkbGeography,
    EwkbGeometry,
    RangeCodec,
    RecordCodec,
    RecordTypes,
    registered_object,
)
from gres._pgvalue import PgValue
from gres._range import MultiRange, Range

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from gres._adapters import Binding, BindingsByType, FieldBinding, Transform
    from gres._decoding import Decoding
    from gres._lib import ArrayElement, Entry, SessionHandle, ValueCheck
    from gres._postgis import SpatialInputs, SpatialPlan


@dataclass(frozen=True, slots=True)
class StagedInput:
    """Capture application data before SQL; finish with the resolved operation-local CRS namespace."""

    capture: Transform
    finish: Callable[[SpatialPlan, object], bytes]

    def array(
        self, element: ArrayElement, adapt: Transform | None, limit: int | None
    ) -> StagedInput:
        encode = element.wire_codec(limit).encode
        convert = compose_input(adapt, self.capture)
        return StagedInput(
            partial(
                element.map_values,
                carrier=Array,
                convert=convert,
                tuple_axes=adapt is None,
            ),
            lambda plan, cells: encode(cells, partial(self.finish, plan)),
        )


class TextRecordInput:
    """Track the NULL-token setting required by any native array inside this text parameter."""

    def __init__(self, limit: int | None = None) -> None:
        self.limit = limit
        self.requires_array_nulls = False

    def array(
        self,
        element: ArrayElement,
        encode: Callable[[object], bytes] | None,
        adapt: Transform | None,
        *,
        tuple_axes: bool | None = None,
    ) -> Callable[[object], bytes]:
        def payload(value: object) -> bytes:
            text, nulls = element.encode_text(
                value, encode, adapt, self.limit, tuple_axes=tuple_axes
            )
            self.requires_array_nulls |= nulls
            return text.encode()

        return payload


@dataclass(frozen=True, slots=True)
class RecordAttribute:
    """The target-side operations for an attribute after its resolved wire codec."""

    keyword: str
    result: RecordResult | None
    check: ValueCheck | None


@dataclass(frozen=True, slots=True)
class RecordResult:
    """A dataclass target matched to one live named composite layout."""

    factory: type
    attributes: dict[str, RecordAttribute]
    nullable: bool  # For a composite array, whether its individual elements admit NULL.


class Records:
    """Catalog attributes keyed by declared record OID; field callbacks stay operation-local."""

    def __init__(
        self,
        attributes: dict[int, list[tuple[str, int, int]]],
        types: dict[int, Entry],
        max_value_bytes: int | None,
    ) -> None:
        self.max_value_bytes = max_value_bytes
        self.attributes = attributes
        self.types = types

    @classmethod
    async def discover(
        cls,
        backend: SessionHandle,
        types: dict[int, Entry],
        bindings: BindingsByType,
        *,
        inputs: set[int],
        outputs: set[int] | None = None,
        native_output: bool = False,
        max_value_bytes: int | None = None,
    ) -> Records:
        """Discover only native structural edges reached in each selected direction."""
        attributes: dict[int, list[tuple[str, int, int]]] = {}
        types = dict(types)
        pending = {
            (record, output)
            for roots, output in ((inputs, False), (outputs or (), True))
            for oid in roots
            if (record := types[oid].container_oid) is not None
        }
        seen: set[tuple[int, bool]] = set()
        while pending:
            seen.update(pending)
            roots = {oid for oid, _ in pending}
            missing = roots - types.keys()
            if missing:
                types.update(await describe_types(backend, sorted(missing)))
            unloaded = roots - attributes.keys()
            record_roots = [
                oid for oid in unloaded if types[oid].record_oid is not None
            ]
            layouts = (
                await backend.describe_records(record_roots) if record_roots else {}
            )
            for oid in unloaded:
                if (edge := types[oid].range_child) is not None:
                    child, multi = edge
                    layouts[oid] = [('range' if multi else 'bound', child, -1)]
            missing = {
                child for fields in layouts.values() for _, child, _ in fields
            } - types.keys()
            if missing:
                types.update(await describe_types(backend, sorted(missing)))
            for root, fields in layouts.items():
                attributes[root] = [
                    (
                        name,
                        child,
                        modifier if modifier >= 0 else types[child].value_modifier,
                    )
                    for name, child, modifier in fields
                ]
            pending = {
                (nested, output)
                for root, output in pending
                for _, child, _ in attributes[root]
                if (nested := types[child].container_oid) is not None
                and (nested, output) not in seen
                and not (
                    not (output and native_output)
                    and bindings.by_name
                    and (field := bindings.field(types[child], output=output))
                    and field.wire
                )
            }
        return cls(attributes, types, max_value_bytes)

    def arrow_types(self, roots: set[int]) -> RecordTypes:
        """Compile database storage only, without retaining application bindings."""
        return RecordTypes(list(roots), self.types, self.attributes)

    def composite_binding(
        self, oid: int, bindings: BindingsByType, override: Binding | None
    ) -> CompositeBinding[object] | None:
        binding = override or bindings.get(self.types[oid])
        return binding if isinstance(binding, CompositeBinding) else None

    def result_classes(
        self,
        entry: Entry,
        bindings: BindingsByType,
        policy: Decoding,
        field: FieldBinding | None,
        override: Binding | None,
        spatial: SpatialPlan | None,
        geometry_exact: bool,
        result: RecordResult | None = None,
    ) -> tuple[bool, tuple[type, ...]]:
        """Python carriers after the same field codecs and transforms as `decoder`."""
        array = Array if policy.arrays == 'exact' else list
        if field is not None:
            if field.whole is not None:
                cls = field.output_type
                return False, () if cls is None or cls is object else (cls,)
            if field.wire is not None:
                cls = field.wire.codec.python_type
                return (
                    (True, (array,))
                    if field.wire.element is not None
                    else (False, () if cls is object else (cls,))
                )
        if entry.element is not None:
            return True, (array,)
        if (oid := entry.record_oid) is not None:
            if result is not None:
                return False, (result.factory,)
            if composite := self.composite_binding(oid, bindings, override):
                cls = composite.factory
                return False, (cls,) if isinstance(cls, type) else ()
            return True, (dict,)
        if edge := entry.range_child:
            return True, (MultiRange if edge[1] else Range,)
        if entry.spatial_type is not None and spatial is not None:
            if geometry_exact:
                family = entry.spatial_type[1]
                return True, (EwkbGeography if family == 'geography' else EwkbGeometry,)
            assert spatial.gm is not None
            return False, (spatial.gm.Geometry,)
        if entry.scalar_oid in (114, 3802):
            return True, json_classes(policy.json == 'document')
        if entry.scalar_oid is None:
            return True, (PgValue,)
        return True, tuple(entry.row_classes(policy.temporal == 'exact'))

    def spatial_namespace(
        self, roots: set[int], bindings: BindingsByType, *, output: bool
    ) -> str | None:
        """Find a reached spatial leaf, excluding subtrees owned by an explicit wire codec."""
        pending = [self.types[root].container_oid for root in roots]
        seen: set[int] = set()
        while pending:
            record = pending.pop()
            if record is None or record in seen:
                continue
            seen.add(record)
            for _, child, _ in self.attributes[record]:
                entry = self.types[child]
                if (
                    bindings.by_name
                    and (field := bindings.field(entry, output=output))
                    and field.wire
                ):
                    continue
                if spatial := entry.spatial_type:
                    return spatial[0]
                pending.append(entry.container_oid)
        return None

    def formats(
        self,
        entry: Entry,
        bindings: BindingsByType,
        *,
        output: bool,
        strict: bool = False,
    ) -> tuple[bool, ...]:
        """Return usable wire formats in preference order. A vector leaf prefers text input so its empty value is representable."""
        allowed = {True, False}
        prefer_binary = True

        seen: set[int] = set()

        def intersect_io(target: Entry) -> None:
            element = target.element
            for io in (target.io, element.io) if element else (target.io,):
                if not (io.binary_output if output else io.binary_input):
                    allowed.discard(True)
                if not (io.text_output if output else io.text_input):
                    allowed.discard(False)

        def visit(record: int) -> None:
            nonlocal prefer_binary
            if record in seen:
                return
            seen.add(record)
            for name, child, _ in self.attributes[record]:
                target = self.types[child]
                intersect_io(target)
                field = (
                    bindings.field(target, output=output) if bindings.by_name else None
                )
                element = target.element
                scalar = element.scalar_oid if element else target.scalar_oid
                if field and field.wire:
                    allowed.intersection_update((field.wire.binary,))
                elif (nested := target.container_oid) is not None:
                    visit(nested)
                elif scalar in (3614, 3615):
                    allowed.discard(True)
                elif not output and scalar in (22, 30):
                    prefer_binary = False
                elif target.spatial_type:
                    allowed.discard(False)
                elif scalar is None:
                    if strict and output:
                        raise errors.UnsupportedTypeError(
                            f'no permitted result codec for composite field {name!r}'
                        )
                    allowed.discard(True)
                elif output and registered_object(scalar):
                    allowed.discard(False)

        record = entry.container_oid
        assert record is not None
        intersect_io(entry)
        visit(record)
        if not allowed:
            raise errors.UnsupportedTypeError(
                'composite fields have no common wire format'
            )
        return tuple(f for f in (prefer_binary, not prefer_binary) if f in allowed)

    def encoder(
        self,
        entry: Entry,
        bindings: BindingsByType,
        *,
        binary: bool = True,
        leaf: Transform | None = None,
        text: TextRecordInput | None = None,
        spatial_input: Callable[[str, str, int], Callable[[object], bytes]]
        | None = None,
    ) -> Callable[[object], bytes]:
        oid = entry.container_oid
        assert oid is not None
        encode = self.codec(
            oid,
            bindings,
            output=False,
            binary=binary,
            text=text,
            spatial_input=spatial_input,
        ).encode
        if not binary and entry.element:
            assert text is not None
            return text.array(entry.element, encode, leaf)
        return (
            partial(
                entry.element.wire_codec(self.max_value_bytes).encode,
                convert=encode,
                adapt=leaf,
            )
            if entry.element
            else encode
        )

    def capture(
        self,
        entry: Entry,
        bindings: BindingsByType,
        requirements: SpatialInputs,
        *,
        leaf: Transform | None = None,
    ) -> StagedInput:
        """Compile only record branches whose spatial inputs can need database definitions."""
        oid = entry.container_oid
        assert oid is not None
        codec = self.codec(oid, bindings, output=False, requirements=requirements)
        stage = StagedInput(
            codec.capture, cast('Callable[[SpatialPlan, object], bytes]', codec.finish)
        )
        return (
            stage.array(entry.element, leaf, self.max_value_bytes)
            if entry.element
            else stage
        )

    def parameter(
        self, entry: Entry, bindings: BindingsByType, binary: bool
    ) -> Callable[[object], tuple[object, bool]]:
        """Return the final wire payload and whether parsing it depends on PostgreSQL's array_nulls setting."""
        text = None if binary else TextRecordInput(self.max_value_bytes)
        encode = self.encoder(entry, bindings, binary=binary, text=text)
        return lambda value: (
            encode(value),
            text is not None and text.requires_array_nulls,
        )

    def literal(
        self, entry: Entry, bindings: BindingsByType
    ) -> Callable[[object], tuple[str, bool]]:
        """Produce PostgreSQL record input text; the outer SQL encoder owns literal quoting."""
        if False not in self.formats(entry, bindings, output=False):
            raise errors.EncodingError(
                f'Literal for {Identifier(*entry.parts)._sql()} requires text encoders for its attributes'
            )
        text = TextRecordInput()
        encode = self.encoder(entry, bindings, binary=False, text=text)

        def render(value: object) -> tuple[str, bool]:
            if isinstance(value, str):
                return value, False
            return encode(value).decode('utf-8'), text.requires_array_nulls

        return render

    def decoder(
        self,
        entry: Entry,
        bindings: BindingsByType,
        exact: bool,
        json_decoder: Transform | None,
        override: Binding | None = None,
        *,
        binary: bool = True,
        spatial: SpatialPlan | None = None,
        geometry_exact: bool = False,
        temporal_exact: bool = False,
        leaf: Transform | None = None,
        result: RecordResult | None = None,
    ) -> Transform:
        oid = entry.container_oid
        assert oid is not None
        decode = self.codec(
            oid,
            bindings,
            output=True,
            json_decoder=json_decoder,
            exact=exact,
            override=override if entry.element is None else None,
            spatial=spatial,
            geometry_exact=geometry_exact,
            temporal_exact=temporal_exact,
            binary=binary,
            result=result,
        ).decode
        read = cast('Transform', compose(cast('Transform', decode), leaf))
        if not binary and entry.element:
            return cast(
                'Transform',
                partial(
                    entry.element.decode_text,
                    exact=exact,
                    carrier=Array,
                    convert=read,
                    raw=True,
                    reject_null=result is not None and not result.nullable,
                ),
            )
        return cast(
            'Transform',
            partial(
                entry.element.wire_codec().decode,
                carrier=Array,
                exact=exact,
                convert=read,
                reject_null=result is not None and not result.nullable,
            )
            if entry.element
            else decode,
        )

    def codec(
        self,
        oid: int,
        bindings: BindingsByType,
        *,
        output: bool,
        json_decoder: Transform | None = None,
        override: Binding | None = None,
        exact: bool = False,
        spatial: SpatialPlan | None = None,
        geometry_exact: bool = False,
        temporal_exact: bool = False,
        binary: bool = True,
        requirements: SpatialInputs | None = None,
        text: TextRecordInput | None = None,
        spatial_input: Callable[[str, str, int], Callable[[object], bytes]]
        | None = None,
        result: RecordResult | None = None,
    ) -> RecordCodec | RangeCodec:
        fields: list[
            tuple[
                str,
                int,
                Entry | None,
                Transform | None,
                Callable[[SpatialPlan, object], bytes] | None,
            ]
        ] = []
        composite = self.composite_binding(oid, bindings, override)
        assert result is None or (output and composite is None)
        checks: list[ValueCheck | None] | None = [] if result is not None else None
        mapping: Mapping[str, str] = (
            composite.fields if composite and composite.fields else {}
        )
        attributes = self.attributes[oid]
        if mapping:
            live = {name for name, _, _ in attributes}
            if mapping.keys() - live or len({mapping.get(n, n) for n in live}) != len(
                live
            ):
                raise errors.QueryShapeError(
                    'invalid or colliding composite field mapping'
                )
        for name, child, modifier in self.attributes[oid]:
            attr = result.attributes[name] if result is not None else None
            finish = None
            entry = self.types[child]
            field = bindings.field(entry, output=output) if bindings.by_name else None
            hook = field.whole if field else None
            if field and field.wire:
                if binary != field.wire.binary:
                    raise errors.UnsupportedTypeError(
                        f'composite field {name!r} requires a different wire format'
                    )
                storage = None
                if output:
                    hook = compose(cast('Transform', field.wire.decoder(exact)), hook)
                elif text is not None and field.wire.element is not None:
                    hook = compose_input(
                        hook,
                        text.array(
                            field.wire.element,
                            field.wire.codec._bytes,
                            None,
                            tuple_axes=field.wire.tuple_axes,
                        ),
                    )
                else:
                    hook = compose_input(hook, field.wire.encoder(self.max_value_bytes))
            elif requirements is not None and entry.spatial_type:
                storage = None
                family = entry.spatial_type[1]
                stage = StagedInput(
                    partial(requirements.capture, modifier=modifier),
                    partial(requirements.finish, family, modifier),
                )
                if entry.element:
                    stage = stage.array(
                        entry.element,
                        field.leaf if field else None,
                        self.max_value_bytes,
                    )
                hook, finish = compose_input(hook, stage.capture), stage.finish
            elif (
                requirements is not None
                and entry.container_oid is not None
                and self.spatial_namespace({entry.oid}, bindings, output=False)
            ):
                storage = None
                stage = self.capture(
                    entry, bindings, requirements, leaf=field.leaf if field else None
                )
                hook, finish = compose_input(hook, stage.capture), stage.finish
            elif not output and entry.spatial_type and spatial_input is not None:
                storage = None
                write = spatial_input(entry.spatial_type[1], name, modifier)
                if entry.element:
                    writer = partial(
                        entry.element.wire_codec(self.max_value_bytes).encode,
                        convert=write,
                        adapt=field.leaf if field else None,
                    )
                    hook = compose_input(hook, writer)
                else:
                    hook = compose_input(hook, write)
            elif output and entry.spatial_type and spatial is not None:
                storage = None
                read = spatial.decoder(
                    entry.spatial_type[1], f'attribute {name!r}', geometry_exact
                )
                if entry.element:
                    convert = compose(read, field.leaf if field else None)
                    read = cast(
                        'Transform',
                        partial(
                            entry.element.wire_codec().decode,
                            carrier=Array,
                            exact=exact,
                            convert=convert,
                        ),
                    )
                hook = compose(read, hook)
            elif entry.container_oid is not None:
                storage = None
                hook = (
                    compose(
                        self.decoder(
                            entry,
                            bindings,
                            exact,
                            json_decoder,
                            binary=binary,
                            spatial=spatial,
                            geometry_exact=geometry_exact,
                            temporal_exact=temporal_exact,
                            leaf=field.leaf if field else None,
                            result=attr.result if attr is not None else None,
                        ),
                        hook,
                    )
                    if output
                    else compose_input(
                        hook,
                        self.encoder(
                            entry,
                            bindings,
                            binary=binary,
                            spatial_input=spatial_input,
                            text=text,
                            leaf=field.leaf if field else None,
                        ),
                    )
                )
            elif not binary and (element := entry.element) is not None:
                storage = None
                leaf = field.leaf if field else None
                opaque = element.opaque_name
                if output:
                    if opaque is not None:
                        decode = compose(
                            partial(_opaque_result, Identifier(*opaque)), leaf
                        )
                    else:
                        decode = compose(
                            json_decoder if element.scalar_oid in (114, 3802) else None,
                            leaf,
                        )
                    hook = compose(
                        cast(
                            'Transform',
                            partial(
                                element.decode_text,
                                temporal_exact=temporal_exact,
                                exact=exact,
                                carrier=Array,
                                convert=decode,
                                raw=opaque is not None,
                            ),
                        ),
                        hook,
                    )
                else:
                    assert text is not None
                    encode = (
                        partial(_opaque_input, Identifier(*opaque))
                        if opaque is not None
                        else None
                    )
                    hook = compose_input(hook, text.array(element, encode, leaf))
            elif (
                entry.element
                and (array := entry.element.codec(self.max_value_bytes)) is not None
                and entry.spatial_type is None
            ):
                storage = None
                leaf = field.leaf if field else None
                if output:
                    convert = compose(
                        json_decoder if array.json_elements else None, leaf
                    )
                    hook = compose(
                        cast(
                            'Transform',
                            partial(
                                array.decode,
                                temporal_exact=temporal_exact,
                                carrier=Array,
                                exact=exact,
                                convert=convert,
                            ),
                        ),
                        hook,
                    )
                else:
                    hook = compose_input(hook, partial(array.encode, adapt=leaf))
            elif not binary and entry.scalar_oid is None:
                storage = None
                identity = Identifier(*entry.parts)
                hook = (
                    compose(partial(_opaque_result, identity), hook)
                    if output
                    else compose_input(hook, partial(_opaque_input, identity))
                )
            else:
                if entry.scalar_oid is None:
                    raise errors.UnsupportedTypeError(
                        f'no binary record field codec for {name!r} ({entry.parts!r})'
                    )
                storage = entry
                if output and entry.scalar_oid in (114, 3802):
                    hook = compose(json_decoder, hook)
            key = (
                attr.keyword
                if attr is not None
                else name
                if not output and composite and composite.encode
                else mapping.get(name, name)
            )
            fields.append((key, child, storage, hook, finish))
            if checks is not None:
                assert attr is not None
                checks.append(attr.check)
        if edge := self.types[oid].range_child:
            assert result is None
            ((_, _, storage, convert, finish),) = fields
            return RangeCodec(
                storage,
                Range,
                MultiRange if edge[1] else None,
                convert,
                temporal_exact,
                finish,
                binary,
                self.max_value_bytes,
            )
        return RecordCodec(
            fields,
            composite.factory if output and composite else None,
            composite.encode if not output and composite else None,
            binary,
            temporal_exact,
            self.max_value_bytes,
            dataclass=None if result is None else result.factory,
            checks=checks,
        )


def _opaque_result(identity: Identifier, data: object) -> PgValue:
    return PgValue(cast('bytes', data).decode(), type=identity)


def _opaque_input(identity: Identifier, value: object) -> bytes:
    if (
        not isinstance(value, PgValue)
        or value.type != identity
        or not isinstance(value.data, str)
    ):
        raise errors.EncodingError(f'expected text PgValue for {identity._sql()}')
    return value.data.encode()
