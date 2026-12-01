"""Resolve row and scalar constructors once, before SQL execution; call them on the owning task."""

import dataclasses
import sys
from collections.abc import Callable, Iterator
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
from types import NoneType, UnionType
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Final,
    Generic,
    Literal,
    NewType,
    Protocol,
    TypeVar,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
    overload,
)
from uuid import UUID

if sys.version_info >= (3, 15):
    from typing import TypeAliasType, TypeForm, is_typeddict
else:
    from typing_extensions import TypeAliasType, TypeForm, is_typeddict


from gres import errors
from gres._json import JsonDocument, parse_json
from gres._lib import Projection

if TYPE_CHECKING:
    from gres._decoding import Decoding
    from gres._lib import Description, RowBatch
    from gres._type_plan import TypePlan


class _NamedTupleClass(Protocol):
    """The class attributes `typing.NamedTuple` generates but `tuple` does not declare."""

    _fields: tuple[str, ...]
    _field_defaults: dict[str, object]


_T_co = TypeVar('_T_co', covariant=True)


class _Scalar(Generic[_T_co]):
    __slots__ = ('convert', 'identity_type')

    def __init__(
        self,
        convert: Callable[[object], _T_co] | None,
        identity_type: type | None = None,
    ) -> None:
        self.convert: Final[Callable[[object], _T_co] | None] = convert
        self.identity_type: Final[type | None] = identity_type


_UNRESTRICTED: Any = object()

# PostgreSQL's boolean input spellings (boolin), matched case-insensitively.
_TRUE = frozenset({'t', 'tr', 'tru', 'true', 'y', 'ye', 'yes', 'on', '1'})
_FALSE = frozenset({'f', 'fa', 'fal', 'fals', 'false', 'n', 'no', 'of', 'off', '0'})


def _strict(cls: type, value: object) -> object:
    """Convert a decoded value to a built-in target only when no information is lost.

    Built-in constructors are not conversions: `bool('false')` is true, `int(3.9)` truncates,
    `str(...)` renders anything and `bytes(5)` allocates zeros. Text is parsed with the same
    rules PostgreSQL applies to its input, as returned by `SHOW` or `current_setting`.
    """
    if cls is int:
        if isinstance(value, str):
            return int(value.strip())
        if (isinstance(value, float) and value.is_integer()) or (
            isinstance(value, Decimal)
            and value.is_finite()
            and value == value.to_integral_value()
        ):
            return int(value)
    elif cls is float:
        if isinstance(value, (Decimal, str)) or (
            isinstance(value, int) and not isinstance(value, bool)
        ):
            return float(value)
    elif cls is Decimal:
        if isinstance(value, (str, float)) or (
            isinstance(value, int) and not isinstance(value, bool)
        ):
            return Decimal(value.strip() if isinstance(value, str) else str(value))
    elif cls is bool and isinstance(value, str):
        word = value.strip().lower()
        if word in _TRUE:
            return True
        if word in _FALSE:
            return False
    raise errors.DecodingError(
        f'{type(value).__name__} value cannot be decoded as {cls.__name__} without loss'
    )


# Targets whose constructor accepts unrelated values without signalling a mistake.
_BUILTIN_TARGETS = frozenset({
    bool,
    int,
    float,
    complex,
    str,
    bytes,
    bytearray,
    list,
    dict,
    tuple,
    set,
    frozenset,
    Decimal,
})


def _representations(
    target: Any, aliases: tuple[TypeAliasType, ...] = ()
) -> Iterator[tuple[type, Callable[..., Any], Any]]:
    """Resolve type forms to runtime checks and constructors, without inspecting elements or Annotated metadata.

    The third item is the one value a Literal member admits, or _UNRESTRICTED.
    """
    origin = get_origin(target)
    if isinstance(target, TypeAliasType):
        if target in aliases:
            raise TypeError(
                'recursive scalar alias has no finite set of runtime targets'
            )
        yield from _representations(target.__value__, (*aliases, target))
    elif isinstance(target, NewType):
        yield from _representations(target.__supertype__, aliases)
    elif origin is Annotated:
        yield from _representations(get_args(target)[0], aliases)
    elif origin in (UnionType, Union):
        for member in get_args(target):
            yield from _representations(member, aliases)
    elif origin is Literal:
        for member in get_args(target):
            yield type(member), type(member), member
    elif target is None or target is NoneType:
        yield NoneType, NoneType, _UNRESTRICTED
    elif target is Any:
        yield object, object, _UNRESTRICTED
    elif is_typeddict(origin or target):
        yield dict, dict, _UNRESTRICTED
    elif isinstance(target, type):
        yield target, target, _UNRESTRICTED
    elif isinstance(origin, type) and callable(target):
        yield (
            origin,
            origin if origin in (dict, list, set, tuple, frozenset) else target,
            _UNRESTRICTED,
        )
    else:
        raise TypeError('scalar target has no concrete runtime representation')


@overload
def scalar() -> _Scalar[object]: ...
@overload
def scalar(target: TypeForm[_T_co], /) -> _Scalar[_T_co]: ...
@overload
def scalar(target: Callable[..., _T_co], /) -> _Scalar[_T_co]: ...
def scalar(target: Any = object, /) -> _Scalar[Any]:
    """Select one decoded column, checked against a type form or passed to a factory.

    Built-in numeric, boolean and decimal targets accept another representation only when
    the value converts without loss: a numeric `sum()` becomes `int` when integral, and
    `SHOW` text parses with PostgreSQL's own input rules. Other classes, such as enums,
    are constructed from the decoded value. Explicit factories receive every value,
    including NULL.
    """
    if (
        callable(target)
        and not isinstance(target, (type, NewType, TypeAliasType))
        and get_origin(target) is None
    ):
        return _Scalar(target)
    targets: list[tuple[type, Callable[..., Any]]] = []
    # Literal members admitted per class; a class also named outright is unrestricted.
    members: dict[type, list[object] | None] = {}
    nullable = False
    for cls, constructor, member in _representations(target):
        if cls is object:
            return _Scalar(None)
        if cls is NoneType:
            nullable = True
            continue
        if member is _UNRESTRICTED:
            members[cls] = None
        elif (allowed := members.setdefault(cls, [])) is not None:
            allowed.append(member)
        if not any(t is cls and c is constructor for t, c in targets):
            targets.append((cls, constructor))

    def convert(value: object) -> object:
        if value is None:
            if nullable:
                return None
            raise errors.DecodingError(
                'SQL NULL cannot be decoded as a nonnullable scalar'
            )
        for cls, _ in targets:
            if (cls is int and isinstance(value, bool)) or (
                cls is date and isinstance(value, datetime)
            ):
                continue
            if isinstance(value, cls):
                break
        else:
            if len(targets) != 1:
                raise errors.DecodingError(
                    'no unambiguous scalar constructor for this value'
                )
            cls, constructor = targets[0]
            if cls in _BUILTIN_TARGETS:
                try:
                    value = _strict(cls, value)
                except (ValueError, ArithmeticError) as error:
                    raise errors.DecodingError(
                        f'{type(value).__name__} value cannot be decoded as {cls.__name__}'
                    ) from error
            else:
                try:
                    value = constructor(value)
                except (ValueError, TypeError) as error:
                    raise errors.DecodingError(
                        f'{type(value).__name__} value cannot be decoded as {cls.__name__}'
                    ) from error
        allowed = members[cls]
        if allowed is not None and value not in allowed:
            raise errors.DecodingError(
                'value is not a member of the Literal scalar target'
            )
        return value

    # Only an unrestricted, unambiguous class admits an exact instance without conversion.
    # In particular, a Literal restriction or explicit factory must still see each value.
    identity = (
        targets[0][0] if len(targets) == 1 and members[targets[0][0]] is None else None
    )
    return _Scalar(convert, identity)


# Built-in PostgreSQL types whose decoded Python class no Decoding option changes.
_DECODED_CLASS: dict[int, type] = {
    16: bool,
    17: bytes,
    19: str,
    20: int,
    21: int,
    23: int,
    25: str,
    26: int,
    700: float,
    701: float,
    1042: str,
    1043: str,
    1700: Decimal,
    2950: UUID,
}

RowCheck = Callable[['Description', bool], None]
"""Validate a result description against a typed row; the flag enables column type checks."""


def _classes(annotation: object) -> frozenset[type] | None:
    """Runtime classes a field annotation admits, or None when any value is admitted."""
    try:
        classes = frozenset(cls for cls, _, _ in _representations(annotation))
    except TypeError:
        return None
    classes -= {NoneType}
    return None if not classes or object in classes else classes


def _admits(classes: frozenset[type], decoded: type) -> bool:
    """Static typing rules: an int is a float, but a bool is not an int."""
    if decoded is bool:
        return bool in classes
    if (decoded is int and (float in classes or complex in classes)) or (
        decoded is float and complex in classes
    ):
        return True
    try:
        return any(issubclass(decoded, cls) for cls in classes)
    except TypeError:
        return True


def _check_type(
    desc: 'Description', index: int, classes: frozenset[type] | None
) -> None:
    if classes is None:
        return
    decoded = _DECODED_CLASS.get(desc.columns[index])
    if decoded is not None and not _admits(classes, decoded):
        names = desc.names
        label = f'{index + 1} ({names[index]!r})' if index < len(names) else index + 1
        expected = ' | '.join(sorted(cls.__name__ for cls in classes))
        raise errors.DecodingError(
            f'column {label} decodes to {decoded.__name__}, but the row type expects {expected}'
        )


def _named_check(
    owner: str, required: frozenset[str], fields: dict[str, frozenset[type] | None]
) -> RowCheck:
    def check(desc: 'Description', typed: bool) -> None:
        names = desc.names
        for column in names:
            if column not in fields:
                raise errors.QueryShapeError(
                    f'column {column!r} is not a field of {owner}'
                )
        if missing := required.difference(names):
            raise errors.QueryShapeError(
                f'{owner} requires columns the query does not return: '
                + ', '.join(sorted(missing))
            )
        if typed:
            for index, column in enumerate(names):
                _check_type(desc, index, fields[column])

    return check


def _hints(cls: type) -> dict[str, Any]:
    try:
        return get_type_hints(cls)
    except Exception:
        return {}


# Signature ids one compiled check remembers before it starts over.
_VERIFIED_SIGNATURES = 1024


def _once_per_signature(validate: RowCheck) -> RowCheck:
    """Validate each result signature once. Every describe creates a signature with a
    new id and a statement-cache hit returns the same immutable one, so a signature that
    matched this row type once always matches it.
    """
    verified: tuple[set[int], set[int]] = (set(), set())

    def check(desc: 'Description', typed: bool) -> None:
        seen = verified[typed]
        signature = desc.signature_id
        if signature in seen:
            return
        validate(desc, typed)
        if len(seen) >= _VERIFIED_SIGNATURES:
            seen.clear()
        seen.add(signature)

    return check


@lru_cache(maxsize=512)
def _compile_row_check(row: Any) -> RowCheck | None:
    validate = _row_validator(row)
    return None if validate is None else _once_per_signature(validate)


def _row_validator(row: Any) -> RowCheck | None:
    origin = get_origin(row)
    if origin is tuple:
        args = get_args(row)
        if len(args) == 2 and args[1] is Ellipsis:
            element = _classes(args[0])
            if element is None:
                return None

            def each(desc: 'Description', typed: bool) -> None:
                if typed:
                    for index in range(len(desc.columns)):
                        _check_type(desc, index, element)

            return each
        positions = [_classes(arg) for arg in args]

        def fixed(desc: 'Description', typed: bool) -> None:
            if len(desc.columns) != len(positions):
                count = len(desc.columns)
                raise errors.QueryShapeError(
                    f'the row type has {len(positions)} fields, but the query returns '
                    f'{count} column{"" if count == 1 else "s"}'
                )
            if typed:
                for index, classes in enumerate(positions):
                    _check_type(desc, index, classes)

        return fixed
    if origin is dict:
        args = get_args(row)
        value = _classes(args[1]) if len(args) == 2 else None
        if value is None:
            return None

        def values(desc: 'Description', typed: bool) -> None:
            if typed:
                for index in range(len(desc.columns)):
                    _check_type(desc, index, value)

        return values
    if is_typeddict(row):
        hints = _hints(row)
        return _named_check(
            row.__name__,
            frozenset(row.__required_keys__),
            {key: _classes(hints.get(key, Any)) for key in row.__annotations__},
        )
    # `tuple in __mro__` avoids narrowing `row` to a tuple of unknown elements.
    if isinstance(row, type) and tuple in row.__mro__ and hasattr(row, '_fields'):
        named = cast('_NamedTupleClass', row)
        fields, defaults = named._fields, named._field_defaults
        hints = _hints(row)
        return _named_check(
            row.__name__,
            frozenset(fields).difference(defaults),
            {name: _classes(hints.get(name, Any)) for name in fields},
        )
    if isinstance(row, type) and dataclasses.is_dataclass(row):
        initialized = [f for f in dataclasses.fields(row) if f.init]
        hints = _hints(row)
        return _named_check(
            row.__name__,
            frozenset(
                f.name
                for f in initialized
                if f.default is dataclasses.MISSING
                and f.default_factory is dataclasses.MISSING
            ),
            {f.name: _classes(hints.get(f.name, Any)) for f in initialized},
        )
    return None


def row_check(row: Any) -> RowCheck | None:
    """Compile a typed row form once: a fixed or variadic tuple, a `TypedDict`, a
    `dict[str, T]`, a `NamedTuple` or a dataclass. Other factories validate themselves.
    """
    # Only classes and parameterized generics declare fields. Caching an arbitrary
    # callable would keep a caller's factory, and whatever it closes over, alive.
    if (
        row is dict
        or row is tuple
        or not (isinstance(row, type) or get_origin(row) is not None)
    ):
        return None
    try:
        return _compile_row_check(row)
    except TypeError:  # An unhashable type form has no typed fields to check.
        return None


def row_factory(row: Any, scalar: bool) -> Any:
    """Resolve typing aliases once, before deciding whether SQL column names are needed."""
    if scalar or type(row) is type:
        return row
    if not callable(row):
        raise TypeError('row must be a runtime class, scalar selector or callable')
    origin = get_origin(row) or row
    if origin is tuple:
        return tuple
    if origin is dict or is_typeddict(origin):
        return dict
    return row


def row_projection(
    row: Any, desc: 'Description', plan: 'TypePlan | None', policy: 'Decoding'
) -> Projection:
    """Compile the descriptor and selected codecs into a native caller-task row constructor."""
    convert = JsonDocument if policy.json == 'document' else parse_json
    temporal = policy.temporal == 'exact'
    decoders = (
        None
        if plan is None
        else plan.decoders(
            desc,
            policy.geometry == 'exact',
            policy.arrays == 'exact',
            convert,
            temporal,
        )
    )
    if isinstance(row, _Scalar):
        return Projection(
            desc, row.convert, True, decoders, convert, temporal, row.identity_type
        )
    return Projection(
        desc, None if row is dict else row, False, decoders, convert, temporal
    )


def project_one(
    batch: 'RowBatch', desc: 'Description', row: Any, policy: 'Decoding', required: bool
) -> Any:
    """Consume a built-in result without a reusable Projection or retained callback."""
    scalar = isinstance(row, _Scalar)
    return batch.project_one(
        desc,
        row.convert if scalar else None if row is dict else row,
        scalar,
        JsonDocument if policy.json == 'document' else parse_json,
        policy.temporal == 'exact',
        required,
        row.identity_type if scalar else None,
    )
