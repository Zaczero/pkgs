"""Resolve row and scalar constructors once, before SQL execution; call them on the owning task."""

import dataclasses
import math
import re
import sys
from collections.abc import Callable, Iterator
from datetime import date, datetime
from decimal import Context, Decimal, InvalidOperation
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

if sys.version_info >= (3, 15):
    from typing import (
        NotRequired,
        ReadOnly,
        Required,
        TypeAliasType,
        TypeForm,
        is_typeddict,
    )
else:
    from typing import NotRequired, Required

    from typing_extensions import (
        ReadOnly,
        TypeAliasType,
        TypeForm,
        is_typeddict,
    )


from gres import errors
from gres._decoding import Decoding
from gres._json import JsonDocument, json_classes, parse_json
from gres._lib import EwkbGeography, EwkbGeometry, Projection, RowChecks

if TYPE_CHECKING:
    from collections.abc import Iterable
    from typing import Never

    from gres._lib import Description, RowBatch
    from gres._type_plan import TypePlan


class _InitVarAnnotation(Protocol):
    type: object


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

    def _decoding(self, policy: Decoding) -> Decoding:
        if policy.geometry is None and self.identity_type in _EWKB_TARGETS:
            return policy._with(_EWKB_DECODING)
        return policy


_EWKB_TARGETS = (EwkbGeometry, EwkbGeography)
_EWKB_DECODING = Decoding(geometry='exact')


_UNRESTRICTED: Any = object()

# PostgreSQL's boolean input spellings (boolin), matched case-insensitively.
_TRUE = frozenset({'t', 'tr', 'tru', 'true', 'y', 'ye', 'yes', 'on', '1'})
_FALSE = frozenset({'f', 'fa', 'fal', 'fals', 'false', 'n', 'no', 'of', 'off', '0'})


def _scalar_error(value: object, message: str) -> errors.DecodingError:
    error = errors.DecodingError(message)
    error._python_type = type(value)
    return error


# Bound the coefficient to 15 digits, excluding an optional decimal point.
_SHORT_FLOAT_TEXT = re.compile(
    r'[+-]?(?=[0-9.]{1,16}(?:[eE]|\Z))'
    r'(?:[0-9]{1,15}(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,3})?'
)


def _short_float(text: str) -> float | None:
    # Every character could be a digit. For longer inputs the regex bounds just
    # the coefficient, including when a sign, decimal point or exponent is present.
    if len(text) <= sys.float_info.dig or _SHORT_FLOAT_TEXT.fullmatch(text):
        try:
            value = float(text)
        except ValueError:
            # Decimal accepts some spellings that float does not.
            return None
        # DBL_DIG: short decimal coefficients have distinct floats throughout the
        # interior of the normal range. Near either range limit, use the exact test.
        if 1e-307 <= abs(value) <= 1e307:
            return value
    return None


def _decimal_text(value: str) -> Decimal:
    # Malformed text must not become a quiet NaN when the caller disabled this trap.
    return Decimal(value, context=Context(traps=[InvalidOperation]))


def _float_decimal(value: float) -> Decimal:
    return Decimal(repr(value))


def _decimal_float(value: Decimal) -> float | None:
    if value.is_nan():
        return math.nan
    converted = float(value)
    # Decimal equality ignores scale without rounding to the active context. It
    # also rejects overflow to infinity and underflow to zero.
    return converted if _float_decimal(converted) == value else None


def _strict(cls: type, value: object) -> object:
    """Convert a decoded built-in value by the scalar target's round-trip rule."""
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
        if isinstance(value, int) and not isinstance(value, bool):
            converted = float(value)
            # Python compares int and float exactly, including above 2**53.
            if converted == value:
                return converted
        elif isinstance(value, (str, Decimal)):
            text = value.strip() if isinstance(value, str) else str(value)
            if (converted := _short_float(text)) is not None:
                return converted
            decimal = _decimal_text(text) if isinstance(value, str) else value
            if (converted := _decimal_float(decimal)) is not None:
                return converted
    elif cls is Decimal:
        if isinstance(value, str):
            return _decimal_text(value.strip())
        if isinstance(value, float):
            return _float_decimal(value)
        if isinstance(value, int) and not isinstance(value, bool):
            return Decimal(value)
    elif cls is bool and isinstance(value, str):
        word = value.strip().lower()
        if word in _TRUE:
            return True
        if word in _FALSE:
            return False
    raise _scalar_error(
        value,
        f'{type(value).__name__} value cannot be decoded as {cls.__name__} without loss',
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


# Bare collection classes have generic constructors; matching those before TypeForm
# supplies defaults without catching concrete aliases or nominal subclasses.
# Require __new__ as well: Pyright also models a NewType as a generic callable.
if TYPE_CHECKING:
    _K = TypeVar('_K')
    _V = TypeVar('_V')

    class _CollectionConstructor(Protocol):
        def __new__(cls, value: Never, /) -> object: ...

    class _DictConstructor(_CollectionConstructor, Protocol):
        def __call__(self, iterable: Iterable[tuple[_K, _V]], /) -> dict[_K, _V]: ...

    class _ListConstructor(_CollectionConstructor, Protocol):
        def __call__(self, iterable: Iterable[_V], /) -> list[_V]: ...

    class _TupleConstructor(_CollectionConstructor, Protocol):
        def __call__(self, iterable: Iterable[_V], /) -> tuple[_V, ...]: ...


@overload
def scalar() -> _Scalar[object]: ...
@overload
def scalar(target: '_DictConstructor', /) -> _Scalar[dict[str, Any]]: ...
@overload
def scalar(target: '_ListConstructor', /) -> _Scalar[list[Any]]: ...
@overload
def scalar(target: '_TupleConstructor', /) -> _Scalar[tuple[object, ...]]: ...
@overload
def scalar(target: TypeForm[_T_co], /) -> _Scalar[_T_co]: ...
@overload
def scalar(target: Callable[..., _T_co], /) -> _Scalar[_T_co]: ...
def scalar(target: Any = object, /) -> _Scalar[Any]:
    """Select one decoded column, checked against a type form or passed to a factory.

    Compatible values pass through. Numeric conversions must round-trip: `int`
    requires a whole number, `int` to `float` must be exact, and `Decimal` and
    `float` round-trip through the float's shortest decimal spelling, ignoring
    decimal scale. `float` and `Decimal` preserve NaN and signed infinities as
    numeric categories; `int` rejects them. Booleans are not numbers here.

    Text uses Python's base-10 `int` or `Decimal` syntax (also for `float`,
    with the decimal round-trip check), or case-insensitive PostgreSQL boolean
    spellings. Gres does not cast the column in SQL. A single `EwkbGeometry`
    or `EwkbGeography` target (optionally nullable) selects exact PostGIS
    decoding unless the connection or call sets a geometry mode. The target
    must match the PostGIS family; change families explicitly in SQL.

    Args:
        target: A type form or a factory that receives the decoded value, even
            `None`. Other classes, such as enums, are constructed from that value.
            Omit the target to return the decoded value unchanged. Collection
            type arguments describe the intended result; Gres checks the outer
            collection type, not its contents.

    Returns:
        A row selector for an exactly one-column result.

    Raises:
        TypeError: The target has no concrete runtime representation.
        DecodingError: At fetch time, the value does not fit the target. A
            nonnullable type rejects decoded `None` (SQL NULL or parsed JSON null).
    """
    if target is int:
        return _Scalar(_INT_CONVERT, int)
    if target is float:
        return _Scalar(_FLOAT_CONVERT, float)
    if target is object or target is Any:
        return _Scalar(None)
    return _compile_scalar(target)


def _compile_scalar(target: Any) -> _Scalar[Any]:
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
            raise _scalar_error(
                value, 'decoded None is not valid for a nonnullable scalar'
            )
        result = value
        for cls, _ in targets:
            if (cls is int and isinstance(value, bool)) or (
                cls is date and isinstance(value, datetime)
            ):
                continue
            if isinstance(value, cls):
                break
        else:
            if len(targets) != 1:
                raise _scalar_error(
                    value, 'no unambiguous scalar constructor for this value'
                )
            cls, constructor = targets[0]
            if cls in _BUILTIN_TARGETS:
                try:
                    result = _strict(cls, value)
                except (ValueError, ArithmeticError) as error:
                    raise _scalar_error(
                        value,
                        f'{type(value).__name__} value cannot be decoded as {cls.__name__}',
                    ) from error
            else:
                if cls in _EWKB_TARGETS and isinstance(value, _EWKB_TARGETS):
                    family = (
                        'geography' if isinstance(value, EwkbGeography) else 'geometry'
                    )
                    raise _scalar_error(
                        value,
                        f'PostGIS {family} cannot be decoded as {cls.__name__}; cast explicitly in SQL to change families',
                    )
                try:
                    result = constructor(value)
                except (ValueError, TypeError) as error:
                    message = f'{type(value).__name__} value cannot be decoded as {cls.__name__}'
                    if cls in _EWKB_TARGETS:
                        message += (
                            "; use Decoding(geometry='exact') for PostGIS results"
                        )
                    raise _scalar_error(value, message) from error
            if not isinstance(result, cls):
                raise _scalar_error(
                    value, f'scalar constructor did not return {cls.__name__}'
                )
        allowed = members[cls]
        if allowed is not None and result not in allowed:
            raise _scalar_error(
                value, 'value is not a member of the Literal scalar target'
            )
        return result

    # Only an unrestricted, unambiguous class admits an exact instance without conversion.
    # In particular, a Literal restriction or explicit factory must still see each value.
    identity = (
        targets[0][0] if len(targets) == 1 and members[targets[0][0]] is None else None
    )
    return _Scalar(convert, identity)


# Reuse the compiled converters; each call still makes its own selector.
_INT_CONVERT = _compile_scalar(int).convert
_FLOAT_CONVERT = _compile_scalar(float).convert


@dataclasses.dataclass(frozen=True, slots=True)
class _Field:
    nullable: bool
    classes: frozenset[type] | None = None


_ANY_FIELD = _Field(True)
RowCheck = Callable[
    ['TypePlan | None', 'Decoding | None', 'Description'], RowChecks | None
]
_RowFields = Callable[['Description'], tuple[tuple[_Field, ...], list[str] | None]]


def _field(annotation: Any) -> _Field:
    """Compile top-level class and nullability; collection members are not traversed."""
    if isinstance(annotation, dataclasses.InitVar):
        annotation = cast('_InitVarAnnotation', annotation).type
    while get_origin(annotation) in (Required, NotRequired, ReadOnly):
        annotation = get_args(annotation)[0]
    try:
        classes = frozenset(cls for cls, _, _ in _representations(annotation))
    except TypeError:
        return _ANY_FIELD
    if object in classes:
        return _ANY_FIELD
    return _Field(NoneType in classes, classes - {NoneType})


def _admits(classes: frozenset[type], decoded: type) -> bool:
    """Preserve numeric widening but distinguish boolean and date from subclasses."""
    if (decoded is int and (float in classes or complex in classes)) or (
        decoded is float and complex in classes
    ):
        return True
    for cls in classes:
        if (decoded is bool and cls is int) or (decoded is datetime and cls is date):
            continue
        try:
            if issubclass(decoded, cls):
                return True
        except TypeError:
            # Protocols that do not support subclass tests have no shallow check.
            return True
    return False


def _mismatch(
    desc: 'Description', index: int, decoded: type, field: _Field
) -> errors.DecodingError:
    names = desc.names
    name = names[index] if index < len(names) else None
    label = f'{index + 1} ({name!r})' if name is not None else index + 1
    expected = ' | '.join(sorted(cls.__name__ for cls in field.classes or ()))
    error = errors.DecodingError(
        f'column {label} decodes to {decoded.__name__}, but the row type expects {expected}'
    )
    error._phase = 'describe'
    error._column_index = index
    error._column_name = name
    error._python_type = decoded
    return error


def _named_fields(
    owner: str,
    required: frozenset[str],
    fields: dict[str, _Field],
    *,
    extra: _Field | None = None,
    positional: frozenset[str] = frozenset(),
) -> _RowFields:
    # Keep the class's own exact string objects. CPython can match these keys to
    # constructor arguments by identity; interning arbitrary SQL aliases would
    # keep them alive indefinitely on free-threaded builds.
    declared = {name: name for name in fields if type(name) is str}

    def shape(desc: 'Description') -> tuple[tuple[_Field, ...], list[str] | None]:
        names = desc.names
        result: list[_Field] = []
        for column in names:
            field = fields.get(column, extra)
            if field is None:
                raise errors.QueryShapeError(
                    f'column {column!r} is not a field of {owner}'
                )
            result.append(field)
        if positional:
            raise errors.QueryShapeError(
                f'{owner} requires positional-only constructor arguments: '
                + ', '.join(sorted(positional))
            )
        if missing := required.difference(names):
            raise errors.QueryShapeError(
                f'{owner} requires columns the query does not return: '
                + ', '.join(sorted(missing))
            )
        return tuple(result), [declared.get(name, name) for name in names]

    return shape


def _hints(cls: Any) -> dict[str, Any]:
    try:
        return get_type_hints(cls, include_extras=True)
    except NameError:
        # Forward references to types imported only for type checking may be unavailable.
        return {}


def _key_required(annotation: Any, default: bool) -> bool:
    while get_origin(annotation) in (Annotated, ReadOnly):
        annotation = get_args(annotation)[0]
    origin = get_origin(annotation)
    return origin is Required or (origin is not NotRequired and default)


def _constructor_fields(row: type) -> _RowFields:
    """Bind exactly the keywords the constructor accepts, including InitVars."""
    from inspect import Parameter, signature

    try:
        params = signature(row).parameters
    except (TypeError, ValueError):
        # An application can provide an opaque constructor, like any row factory.
        return lambda _: ((), None)
    hints = _hints(row)
    init_hints = _hints(row.__init__)
    fields: dict[str, _Field] = {}
    required: set[str] = set()
    positional: set[str] = set()
    extra = None
    for name, p in params.items():
        annotation = init_hints.get(name, p.annotation)
        if annotation is Parameter.empty or isinstance(annotation, str):
            annotation = hints.get(name, Any)
        if p.kind in (Parameter.POSITIONAL_OR_KEYWORD, Parameter.KEYWORD_ONLY):
            fields[name] = _field(annotation)
            if p.default is Parameter.empty:
                required.add(name)
        elif p.kind is Parameter.POSITIONAL_ONLY and p.default is Parameter.empty:
            positional.add(name)
        elif p.kind is Parameter.VAR_KEYWORD:
            extra = _field(annotation)
    return _named_fields(
        row.__name__,
        frozenset(required),
        fields,
        extra=extra,
        positional=frozenset(positional),
    )


def _row_fields(row: Any) -> _RowFields | None:
    origin = get_origin(row)
    if origin is tuple:
        args = get_args(row)
        if len(args) == 2 and args[1] is Ellipsis:
            element = _field(args[0])
            return (
                None
                if element == _ANY_FIELD
                else lambda desc: ((element,) * len(desc.columns), None)
            )
        positions = tuple(_field(arg) for arg in args)

        def fixed(desc: 'Description') -> tuple[tuple[_Field, ...], None]:
            count = len(desc.columns)
            if count != len(positions):
                raise errors.QueryShapeError(
                    f'the row type has {len(positions)} fields, but the query returns '
                    f'{count} column{"" if count == 1 else "s"}'
                )
            return positions, None

        return fixed
    if origin is dict:
        args = get_args(row)
        value = _field(args[1]) if len(args) == 2 else _ANY_FIELD
        return (
            None
            if value == _ANY_FIELD
            else lambda desc: ((value,) * len(desc.columns), None)
        )
    if is_typeddict(row):
        hints = _hints(row)
        fields = {key: _field(hints.get(key, Any)) for key in row.__annotations__}
        return _named_fields(
            row.__name__,
            frozenset(
                key
                for key in fields
                if _key_required(hints.get(key), key in row.__required_keys__)
            ),
            fields,
        )
    # `tuple in __mro__` avoids narrowing `row` to an unknown tuple instance.
    if isinstance(row, type) and tuple in row.__mro__ and hasattr(row, '_fields'):
        named = cast('_NamedTupleClass', row)
        fields, defaults = named._fields, named._field_defaults
        hints = _hints(row)
        return _named_fields(
            row.__name__,
            frozenset(fields).difference(defaults),
            {name: _field(hints.get(name, Any)) for name in fields},
        )
    if isinstance(row, type) and dataclasses.is_dataclass(row):
        return _constructor_fields(row)
    return None


def _compile_columns(
    shape: _RowFields,
    desc: 'Description',
    plan: 'TypePlan | None',
    policy: 'Decoding',
) -> RowChecks | None:
    required: list[int] = []
    outputs: list[tuple[bool, tuple[bool, tuple[type, ...]] | None] | None] = []
    fields, keys = shape(desc)
    for index, field in enumerate(fields):
        if not field.nullable:
            required.append(index)
        output = None
        if field.classes is not None:
            if plan is None:
                exact, decoded = (
                    True,
                    tuple(
                        desc.row_classes(
                            index,
                            None,
                            policy.temporal == 'exact',
                            json_classes(policy.json == 'document'),
                        )
                    ),
                )
            else:
                exact, decoded = plan.row_classes(
                    desc, index, desc.columns[index], policy
                )
            if exact:
                may_return_none = NoneType in decoded
                classes = tuple(cls for cls in decoded if cls is not NoneType)
                allowed = tuple(cls for cls in classes if _admits(field.classes, cls))
                check = None
                if not field.classes or len(allowed) != len(classes):
                    if (
                        field.classes
                        and not allowed
                        and len(classes) == 1
                        and not may_return_none
                    ):
                        raise _mismatch(desc, index, classes[0], field)
                    check = True, allowed
                if check is not None or (may_return_none and not field.nullable):
                    output = field.nullable, check
            elif not field.nullable or decoded or not field.classes:
                # Application decoders (and polymorphic representations) may produce
                # a subclass or even None from a non-null input. Check only their outputs.
                check = None
                if decoded or not field.classes:
                    accepted = set(field.classes)
                    if float in accepted or complex in accepted:
                        accepted.add(int)
                    if complex in accepted:
                        accepted.add(float)
                    check = False, tuple(accepted)
                output = field.nullable, check
        outputs.append(output)
    if not any(output is not None for output in outputs):
        outputs.clear()
    return RowChecks(required, outputs, keys) if required or outputs or keys else None


# Descriptions identify the statement, not an execution. Catalog plans own their
# own cache because adapters and catalog metadata can change independently.
_VERIFIED_SIGNATURES = 1024


@lru_cache(maxsize=512)
def _compile_row_check(row: Any) -> RowCheck | None:
    shape = _row_fields(row)
    if shape is None:
        return None
    native: dict[tuple[int, Decoding], RowChecks | None] = {}

    def check(
        plan: 'TypePlan | None', policy: 'Decoding | None', desc: 'Description'
    ) -> RowChecks | None:
        try:
            if policy is None:
                # Catalog-dependent prepared statements know their shape before binding,
                # but resolve their codecs only when a caller actually fetches rows.
                shape(desc)
                return None
            if plan is None:
                key = (desc.signature_id, policy)
                if key not in native:
                    rules = _compile_columns(shape, desc, None, policy)
                    if len(native) >= _VERIFIED_SIGNATURES:
                        native.clear()
                    native[key] = rules
                return native[key]
            key_with_plan = (check, policy)
            if key_with_plan not in plan.row_checks:
                rules = _compile_columns(shape, desc, plan, policy)
                if len(plan.row_checks) >= _VERIFIED_SIGNATURES:
                    plan.row_checks.clear()
                plan.row_checks[key_with_plan] = rules
            return plan.row_checks[key_with_plan]
        except errors.Error as error:
            error._dispatch_state = 'not_sent'
            error._connection_invalidated = False
            raise

    return check


def row_check(row: Any) -> RowCheck | None:
    """Compile annotations for declared row forms; other factories validate themselves."""
    if (
        row is dict
        or row is tuple
        or not (isinstance(row, type) or get_origin(row) is not None)
    ):
        return None
    # Caching an arbitrary callable would retain its application state. An
    # unhashable type form still declares fields but cannot serve as a cache key.
    try:
        hash(row)
    except TypeError:
        return _compile_row_check.__wrapped__(row)
    return _compile_row_check(row)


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
    row: Any,
    desc: 'Description',
    plan: 'TypePlan | None',
    policy: 'Decoding',
    check: RowCheck | None = None,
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
            desc,
            row.convert,
            True,
            decoders,
            convert,
            temporal,
            row.identity_type,
        )
    return Projection(
        desc,
        None if row is dict else row,
        False,
        decoders,
        convert,
        temporal,
        checks=None if check is None else check(plan, policy, desc),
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
