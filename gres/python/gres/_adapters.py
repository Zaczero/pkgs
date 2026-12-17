"""Immutable application bindings keyed by qualified PostgreSQL type, never by a process-global OID."""

from __future__ import annotations

import builtins
from collections.abc import Callable, Mapping, Sequence
from dataclasses import KW_ONLY, dataclass
from enum import Enum
from functools import partial
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeAlias, TypeVar, cast

from gres import errors
from gres._array import Array
from gres._buffer import Buffer, snapshot
from gres._identifier import Identifier
from gres._types import WireFormat  # ruff: ignore[typing-only-first-party-import] - get_type_hints(Codec)

if TYPE_CHECKING:
    from gres._lib import ArrayElement, Entry, SessionHandle

_E = TypeVar('_E', bound=Enum)


@dataclass(frozen=True, slots=True, init=False, eq=False)
class EnumBinding(Generic[_E]):
    """Bind a schema-qualified two-part `Identifier` for a PostgreSQL enum to a Python `Enum`.

    Match members by `'name'`, by `'value'`, or via an explicit `{member: label}` mapping.
    """

    type: Identifier
    enum: builtins.type[_E]
    _by_member: Mapping[_E, str]
    _by_label: Mapping[str, _E]

    def __init__(
        self,
        type: Identifier,
        enum: builtins.type[_E],
        *,
        labels: Literal['name', 'value'] | Mapping[_E, str],
    ) -> None:
        if not isinstance(type, Identifier) or len(type.parts) != 2:  # pyright: ignore[reportUnnecessaryIsInstance] - validate untyped callers.
            raise ValueError('enum binding requires a schema-qualified type')
        if not issubclass(enum, Enum):  # pyright: ignore[reportUnnecessaryIsInstance] - reject invalid declarations from untyped callers.
            raise TypeError('enum binding requires an Enum class')
        if isinstance(labels, Mapping):
            mapping = dict(labels)
        elif labels == 'name':
            mapping = {member: member.name for member in enum}
        elif labels == 'value':
            mapping = {member: member.value for member in enum}
        else:
            raise ValueError('labels must be name, value, or a member-to-label mapping')
        reverse: dict[str, _E] = {}
        for member, label in mapping.items():
            if member.__class__ is not enum or not isinstance(label, str):  # pyright: ignore[reportUnnecessaryIsInstance] - runtime label contract includes untyped mappings and Enum.value.
                raise ValueError(
                    'enum labels must map members of the selected Enum to strings'
                )
            if label in reverse:
                raise ValueError(
                    'distinct enum members cannot have the same PostgreSQL label'
                )
            reverse[label] = member
        object.__setattr__(self, 'type', type)
        object.__setattr__(self, 'enum', enum)
        object.__setattr__(self, '_by_member', MappingProxyType(mapping))
        object.__setattr__(self, '_by_label', MappingProxyType(reverse))

    def _decode(self, label: str) -> _E:
        try:
            return self._by_label[label]
        except KeyError:
            raise errors.DecodingError(
                f'unmapped label {label!r} for {self.type._sql()}'
            ) from None

    def _encode(self, value: object) -> str:
        if isinstance(value, self.enum) and value in self._by_member:
            return self._by_member[value]
        raise errors.EncodingError(
            f'expected a mapped {self.enum.__qualname__} member for {self.type._sql()}'
        )

    def _bytes(self, value: object) -> bytes:
        return self._encode(value).encode('utf-8')


_T = TypeVar('_T')


@dataclass(frozen=True, slots=True, eq=False)
class CompositeBinding(Generic[_T]):
    """Bind a schema-qualified two-part `Identifier` for a PostgreSQL composite type to a Python factory.

    Decoding passes SQL attributes to `factory` as keyword arguments.
    Use `fields={sql_attr: python_kwarg}` to rename them. A custom `encode`
    must return `{sql_attr: value}`.
    """

    type: Identifier
    factory: Callable[..., _T]
    _: KW_ONLY
    fields: Mapping[str, str] | None = None
    encode: Callable[[_T], Mapping[str, object]] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.type, Identifier) or len(self.type.parts) != 2:  # pyright: ignore[reportUnnecessaryIsInstance] - runtime boundary.
            raise ValueError('composite binding requires a schema-qualified type')
        if not callable(self.factory) or (
            self.encode is not None and not callable(self.encode)
        ):
            raise TypeError('composite factory and encoder must be callable')
        if self.fields is not None:
            names = dict(self.fields)
            if not all(
                isinstance(k, str) and isinstance(v, str)  # pyright: ignore[reportUnnecessaryIsInstance] - validate untyped mappings.
                for k, v in names.items()
            ):
                raise TypeError('composite field names must be strings')
            if len(set(names.values())) != len(names):
                raise ValueError('duplicate composite field name')
            object.__setattr__(self, 'fields', MappingProxyType(names))


_Native = TypeVar('_Native')


@dataclass(frozen=True, slots=True, eq=False)
class Adapter(Generic[_T, _Native]):
    """Map an application value to or from the native Python representation of a SQL type.

    `type` must be a schema-qualified two-part `Identifier`. Provide `decode`,
    `encode`, or both; omitted directions use native conversion.
    """

    type: Identifier
    python_type: builtins.type[_T]
    _: KW_ONLY
    decode: Callable[[_Native], _T] | None = None
    encode: Callable[[_T], _Native] | None = None

    def __post_init__(self) -> None:
        _check_binding(self.type, self.python_type, self.encode, self.decode)


def _check_binding(
    identity: object, python_type: object, encode: object, decode: object
) -> None:
    if not isinstance(identity, Identifier) or len(identity.parts) != 2:
        raise ValueError('binding requires a schema-qualified type')
    if not isinstance(python_type, builtins.type):
        raise TypeError('python_type must be a class')
    if encode is None and decode is None:
        raise ValueError('binding requires an encoder or decoder')
    if (encode is not None and not callable(encode)) or (
        decode is not None and not callable(decode)
    ):
        raise TypeError('encoders and decoders must be callable')


@dataclass(frozen=True, slots=True, eq=False)
class Codec(Generic[_T]):
    """Encode or decode raw field bytes in PostgreSQL `'text'` or `'binary'` format.

    `type` must be a schema-qualified two-part `Identifier`. Provide `decode`,
    `encode`, or both; omitted directions use native conversion.
    """

    type: Identifier
    python_type: builtins.type[_T]
    _: KW_ONLY
    format: WireFormat
    decode: Callable[[memoryview], _T] | None = None
    encode: Callable[[_T], Buffer] | None = None

    def __post_init__(self) -> None:
        _check_binding(self.type, self.python_type, self.encode, self.decode)
        if self.format not in ('text', 'binary'):
            raise ValueError('codec format must be text or binary')

    def _bytes(self, value: _T) -> bytes:
        assert self.encode is not None
        encoded = self.encode(value)
        try:
            return snapshot(encoded)
        except (TypeError, ValueError, BufferError) as exc:
            raise errors.EncodingError(
                'codec encoder must return a readable one-byte buffer'
            ) from exc

    def _read(self, payload: bytes) -> _T:
        assert self.decode is not None
        return self.decode(memoryview(payload))


@dataclass(frozen=True, slots=True)
class WireBinding:
    """One field's reached wire codec and optional array frame; planned independently per direction."""

    codec: Codec[Any]
    element: ArrayElement | None

    @property
    def binary(self) -> bool:
        return self.codec.format == 'binary'

    @property
    def tuple_axes(self) -> bool:
        declared = self.codec.python_type
        return not (issubclass(tuple, declared) or issubclass(declared, tuple))

    def parameter(self, value: object, limit: int | None) -> tuple[object, bool]:
        if self.element is not None and not self.binary:
            return self.element.encode_text(
                value, self.codec._bytes, limit=limit, tuple_axes=self.tuple_axes
            )
        return self.encoder(limit)(value), False

    def literal_encoder(self) -> Callable[[object], tuple[str, bool]]:
        if self.binary:
            raise errors.EncodingError(
                f'{self.codec.type._sql()} requires a text encoder for SQL literals'
            )
        if self.element is not None:
            return partial(
                self.element.encode_text,
                convert=self.codec._bytes,
                tuple_axes=self.tuple_axes,
            )

        def encode(value: object) -> tuple[str, bool]:
            payload = self.codec._bytes(value)
            try:
                return payload.decode('utf-8'), False
            except UnicodeDecodeError as exc:
                raise errors.EncodingError('text codec did not produce UTF-8') from exc

        return encode

    def encoder(self, limit: int | None) -> Callable[[object], bytes]:
        if self.element is None:
            return self.codec._bytes
        return partial(
            self.element.wire_codec(limit, tuple_axes=self.tuple_axes).encode,
            convert=self.codec._bytes,
        )

    def decoder(self, exact: bool) -> Callable[[bytes], object]:
        if self.element is None:
            return self.codec._read
        if self.binary:
            return partial(
                self.element.wire_codec().decode,
                exact=exact,
                carrier=Array,
                convert=self.codec._read,
            )
        return partial(
            self.element.decode_text,
            exact=exact,
            carrier=Array,
            convert=self.codec._read,
            raw=True,
        )


TypeBinding: TypeAlias = (
    EnumBinding[Any] | Codec[Any] | Adapter[Any, Any] | CompositeBinding[Any]
)
"""Conversion for one PostgreSQL type, selected by its schema-qualified name."""

Transform: TypeAlias = Callable[[object], object]


def compose(first: Transform | None, second: Transform | None) -> Transform | None:
    if first is None:
        return second
    if second is None:
        return first
    return lambda v: second(first(v))


def compose_input(first: Transform | None, second: Transform) -> Transform:
    """An input adapter may lower its value to SQL NULL, bypassing the next encoder."""
    if first is None:
        return second
    return lambda v: None if (lowered := first(v)) is None else second(lowered)


@dataclass(frozen=True, slots=True)
class FieldBinding:
    """Reached application hooks for one direction, in structural order. A wire hook terminates descent."""

    whole: Transform | None
    leaf: Transform | None
    wire: WireBinding | None

    def result_classes(self, array: type) -> tuple[type, ...]:
        """Element hooks leave the array intact. A whole-value hook can return a subclass."""
        if self.whole is not None or (
            self.wire is not None and self.wire.element is None
        ):
            return ()
        return (array,)

    def input(self, entry: Entry) -> Transform | None:
        if self.leaf is None:
            return self.whole
        element = entry.element
        assert element is not None
        return compose_input(
            self.whole, partial(element.map_values, carrier=Array, convert=self.leaf)
        )


ColumnAdapters: TypeAlias = Mapping[str | int, TypeBinding]
"""Decoders keyed by unique result column name or zero-based position. Select each column at most once."""


def column_bindings(
    selectors: ColumnAdapters, names: list[str]
) -> dict[int, TypeBinding]:
    """Resolve unique names and zero-based positions before catalog access or callbacks."""
    positions: dict[str, int] = {}
    for i, name in enumerate(names):
        positions[name] = -1 if name in positions else i
    result: dict[int, TypeBinding] = {}
    for key, binding in selectors.items():
        i = positions.get(key, -1) if isinstance(key, str) else key
        if type(i) is not int or not 0 <= i < len(names) or i in result:
            raise errors.QueryShapeError(
                f'invalid, ambiguous or repeated column adapter selector {key!r}'
            )
        if not isinstance(binding, (EnumBinding, Adapter, Codec, CompositeBinding)):  # pyright: ignore[reportUnnecessaryIsInstance] - runtime admission for untyped callers.
            raise TypeError('column adapter must be a type binding')
        if isinstance(binding, (Adapter, Codec)) and binding.decode is None:
            raise errors.UnsupportedTypeError('column adapter has no decoder')
        result[i] = binding
    return result


async def check_column_types(
    backend: SessionHandle,
    columns: dict[int, TypeBinding],
    oids: list[int],
    catalog: dict[int, Entry],
) -> None:
    """A different qualified identity must be a domain over the reported type, not a lookalike."""
    unresolved: dict[int, TypeBinding] = {}
    for i, binding in columns.items():
        entry = catalog[oids[i]]
        parts = binding.type.parts
        if parts not in (entry.parts, entry.temporary_alias):
            unresolved[i] = binding
    if not unresolved:
        return
    # Parameterize the names. Only generated parameter positions enter the query text.
    names = sorted({binding.type.parts for binding in unresolved.values()})
    pairs = ','.join(
        f'(${i * 2 + 1}::pg_catalog.text,${i * 2 + 2}::pg_catalog.text)'
        for i in range(len(names))
    )
    rows = await backend.catalog(
        f'SELECT q.ns,q.typ,t.typtype,pg_catalog.pg_basetype(t.oid)::pg_catalog.oid '
        f'FROM (VALUES {pairs}) AS q(ns,typ) '
        "JOIN pg_catalog.pg_namespace n ON CASE WHEN q.ns='pg_temp' "
        'THEN n.oid=pg_catalog.pg_my_temp_schema() ELSE n.nspname::pg_catalog.text=q.ns END '
        'JOIN pg_catalog.pg_type t ON t.typnamespace=n.oid AND t.typname::pg_catalog.text=q.typ',
        [part for qualified in names for part in qualified],
    )
    identities: dict[tuple[str, str], tuple[str | None, int]] = {}
    for ns, name, kind, base in rows:
        assert ns is not None and name is not None and base is not None
        identities[ns, name] = (kind, int(base))
    for i, binding in unresolved.items():
        parts = binding.type.parts
        found = identities.get((parts[0], parts[1]))
        if found is None:
            raise errors.UnsupportedTypeError(
                f'unknown column adapter type {binding.type._sql()}'
            )
        if found != ('d', oids[i]) or isinstance(binding, EnumBinding):
            raise errors.UnsupportedTypeError(
                f'{binding.type._sql()} is incompatible with result column {i}'
            )


class BindingsByType:
    """A resource or operation's selected declarations. Omitted overrides inherit; empty overrides replace."""

    def __init__(self, bindings: Sequence[TypeBinding]) -> None:
        self.by_name: dict[tuple[str, ...], TypeBinding] = {
            b.type.parts: b for b in bindings
        }
        if len(self.by_name) != len(bindings):
            raise ValueError('duplicate binding for a PostgreSQL type')

    def get(self, target: Entry | ArrayElement) -> TypeBinding | None:
        """Use the declared identity, or the alias reported by this backend."""
        binding = self.by_name.get(target.parts)
        if binding is None and (alias := target.temporary_alias) is not None:
            return self.by_name.get(alias)
        return binding

    def field(
        self, entry: Entry, *, output: bool, override: TypeBinding | None = None
    ) -> FieldBinding | None:
        whole = leaf = None
        element = entry.element
        for target in (entry, element):
            if target is None:
                break
            b = (
                override
                if target is entry and override is not None
                else self.get(target)
            )
            if b is None:
                continue
            if isinstance(b, CompositeBinding):
                if target.kind != 'c':
                    raise errors.UnsupportedTypeError(
                        f'{b.type._sql()} is not a PostgreSQL composite'
                    )
                # The record codec compiles names and construction with the live attribute list.
                continue
            if isinstance(b, EnumBinding):
                if target.kind != 'e':
                    raise errors.UnsupportedTypeError(
                        f'{b.type._sql()} is not a PostgreSQL enum'
                    )
                hook: Transform | None = (
                    cast('Transform', b._decode) if output else b._encode
                )
            else:
                if (b.decode if output else b.encode) is None:
                    continue
                if isinstance(b, Codec):
                    binary = b.format == 'binary'
                    for io in (entry.io, target.io):
                        supported = (
                            (io.binary_output if binary else io.text_output)
                            if output
                            else (io.binary_input if binary else io.text_input)
                        )
                        if not supported:
                            raise errors.UnsupportedTypeError(
                                f'{b.type._sql()} does not support {b.format} in this direction'
                            )
                    return FieldBinding(
                        whole,
                        None,
                        WireBinding(b, element if target is element else None),
                    )
                hook = b.decode if output else b.encode
            if target is entry:
                whole = hook
            else:
                leaf = hook
        return (
            FieldBinding(whole, leaf, None)
            if whole is not None or leaf is not None
            else None
        )

    def same_adapters(self, other: BindingsByType) -> bool:
        """Compare fresh selections without relying on user equality or a mutable sequence.

        Only reuse the same frozen declarations. Subclasses can change a decoder
        or a name between calls, even when the binding itself hasn't changed.
        """
        if len(self.by_name) != len(other.by_name):
            return False
        for binding, previous in zip(
            self.by_name.values(), other.by_name.values(), strict=True
        ):
            if (
                binding is not previous
                or type(binding) is not Adapter
                or type(binding.type) is not Identifier
                or any(type(part) is not str for part in binding.type.parts)
            ):
                return False
        return True

    def select(self, override: Sequence[TypeBinding] | None) -> BindingsByType:
        return self if override is None else BindingsByType(override)
