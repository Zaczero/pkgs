"""Resolve row and scalar constructors once, before SQL execution; call them on the owning task."""

import dataclasses
import sys
from collections.abc import Callable, Iterator
from datetime import date, datetime
from decimal import Context, Decimal, InvalidOperation
from functools import lru_cache, partial
from types import NoneType, UnionType
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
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
from gres._array import Array
from gres._composite import RecordAttribute, RecordResult
from gres._decoding import Decoding
from gres._json import JsonDocument, json_classes, parse_json
from gres._lib import EwkbGeography, EwkbGeometry, Projection, RowChecks, ValueCheck
from gres._type_plan import TypePlan

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence
    from typing import Never

    from gres._adapters import Binding, BindingsByType, ColumnBindings, FieldBinding
    from gres._composite import Records
    from gres._lib import Description, Entry, RowBatch, SessionHandle
    from gres._type_plan import CatalogRow


class _InitVarAnnotation(Protocol):
    type: object


class _NamedTupleClass(Protocol):
    """The class attributes `typing.NamedTuple` generates but `tuple` does not declare."""

    _fields: tuple[str, ...]
    _field_defaults: dict[str, object]


_T_co = TypeVar('_T_co', covariant=True)


@dataclasses.dataclass(frozen=True, slots=True, eq=False)
class RowTarget:
    """The constructor, naming requirements and field declarations of a row form.

    Shared targets never retain opaque application callables: callers pass their
    original row form back when projecting. Typed forms and scalar selectors
    already own their normalized constructors.
    """

    factory: Any
    check: 'RowCheck | None' = None
    scalar: bool = False

    @property
    def named(self) -> bool:
        return not self.scalar and self.factory is not tuple

    async def plan(
        self,
        backend: 'SessionHandle',
        desc: 'Description',
        params: 'Sequence[object]',
        policy: Decoding,
        bindings: 'BindingsByType',
        limit: int | None,
        columns: 'ColumnBindings | None',
        *,
        discard: bool = False,
    ) -> 'tuple[TypePlan | None, Sequence[object]]':
        """Resolve the input codecs and, unless discarding, the output declarations."""
        return await TypePlan.prepare(
            backend,
            desc,
            params,
            policy.geometry == 'exact',
            policy.unknown == 'error',
            bindings,
            max_value_bytes=limit,
            row_output=not discard,
            overrides=None if discard else columns,
            row_check=self.check if not discard and policy.geometry is None else None,
        )

    def rules(
        self, plan: 'TypePlan | None', policy: Decoding, desc: 'Description'
    ) -> RowChecks | None:
        if self.scalar:
            desc.require_scalar()
        return None if self.check is None else self.check(plan, policy, desc)

    def projection(
        self,
        row: Any,
        desc: 'Description',
        plan: 'TypePlan | None',
        policy: Decoding,
        checks: RowChecks | None,
    ) -> Projection:
        json = JsonDocument if policy.json == 'document' else parse_json
        temporal = policy.temporal == 'exact'
        decoders = (
            None
            if plan is None or self.check is None
            else plan.row_checks[self.check, policy][1]
        )
        if plan is not None and decoders is None:
            decoders = plan.decoders(
                desc,
                policy.geometry == 'exact',
                policy.arrays == 'exact',
                json,
                temporal,
            )
        return Projection(
            desc,
            row if self is _FACTORY else self.factory,
            self.scalar,
            decoders,
            json,
            temporal,
            checks,
        )

    def project_one(
        self,
        row: Any,
        batch: 'RowBatch',
        desc: 'Description',
        policy: Decoding,
        required: bool,
        checks: RowChecks | None,
    ) -> Any:
        return batch.project_one(
            desc,
            row if self is _FACTORY else self.factory,
            self.scalar,
            JsonDocument if policy.json == 'document' else parse_json,
            policy.temporal == 'exact',
            required,
            checks,
        )


class _Scalar(RowTarget, Generic[_T_co]):
    __slots__ = ()

    def __init__(
        self, convert: Callable[[object], _T_co] | None, check: 'RowCheck | None' = None
    ) -> None:
        super().__init__(convert, check, True)


_EWKB_TARGETS = frozenset({EwkbGeometry, EwkbGeography})
_UNRESTRICTED: Any = object()


def _representations(
    target: Any, aliases: tuple[TypeAliasType, ...] = ()
) -> Iterator[tuple[type, Any, object | None]]:
    """Resolve runtime classes and retain array element forms for named composites."""
    origin = get_origin(target)
    if isinstance(target, TypeAliasType):
        if target in aliases:
            raise TypeError('recursive alias has no finite set of runtime targets')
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
            yield type(member), member, None
    elif target is None or target is NoneType:
        yield NoneType, _UNRESTRICTED, None
    elif target is Any:
        yield object, _UNRESTRICTED, None
    elif is_typeddict(origin or target):
        yield dict, _UNRESTRICTED, None
    elif isinstance(target, type):
        yield target, _UNRESTRICTED, None
    elif isinstance(origin, type) and callable(target):
        items = get_args(target) if origin in (list, Array) else ()
        yield origin, _UNRESTRICTED, items[0] if items else None
    else:
        raise TypeError('target has no concrete runtime representation')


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
    """Select exactly one result column, optionally with a type or an explicit converter.

    A type follows the same column conversion rules as a typed row field. Gres
    rejects incompatible columns before execution and checks value-dependent
    conversions (including NULL, Literal and Enum membership) while decoding.
    An exact EWKB target selects exact PostGIS decoding unless a mode is set.

    Args:
        target: A type form, or a function receiving the decoded value (even
            None). Omit to keep the value unchanged. A named composite can
            target a dataclass, including as an element of `list[T]` or `Array[T]`.

    Returns:
        A row selector for an exactly one-column result.

    Raises:
        TypeError: The target has no concrete runtime representation.
        DecodingError: The described column or a returned value cannot fit.
    """
    if target is int:
        return _INT_SCALAR
    if target is object or target is Any:
        return _RAW_SCALAR
    if (
        callable(target)
        and not isinstance(target, (type, NewType, TypeAliasType))
        and get_origin(target) is None
    ):
        return _Scalar(target)
    try:
        hash(target)
    except TypeError:
        return _typed_scalar.__wrapped__(target)
    return _typed_scalar(target)


@lru_cache(maxsize=512, typed=True)
def _typed_scalar(target: Any) -> _Scalar[Any]:
    field = _type_field(target)
    if field is _ANY_FIELD:
        return _RAW_SCALAR
    return _Scalar(None, RowCheck(lambda _: ((field,), None)))


@dataclasses.dataclass(frozen=True, slots=True)
class _Field:
    nullable: bool
    members: dict[type, list[object] | None] | None = None
    array_items: tuple[tuple[type, object], ...] = ()

    @property
    def label(self) -> str:
        names = [
            cls.__name__
            if allowed is None
            else f'Literal[{", ".join(map(repr, allowed))}]'
            for cls, allowed in (self.members or {}).items()
        ]
        if self.nullable:
            names.append('None')
        return ' | '.join(names)


_ANY_FIELD = _Field(True)
_RowFields = Callable[[list[str]], tuple[tuple[_Field, ...], list[str] | None]]


def _type_field(annotation: Any) -> _Field:
    members: dict[type, list[object] | None] = {}
    array_items: list[tuple[type, object]] = []
    nullable = False
    for cls, restriction, item in _representations(annotation):
        if cls is object:
            return _ANY_FIELD
        if cls is NoneType:
            nullable = True
        elif restriction is _UNRESTRICTED:
            members[cls] = None
            if cls in (list, Array):
                array_items.append((cls, item))
        elif (allowed := members.setdefault(cls, [])) is not None:
            allowed.append(restriction)
    return _Field(nullable, members, tuple(array_items))


def _field(annotation: Any) -> _Field:
    if isinstance(annotation, dataclasses.InitVar):
        annotation = cast('_InitVarAnnotation', annotation).type
    while get_origin(annotation) in (Required, NotRequired, ReadOnly):
        annotation = get_args(annotation)[0]
    try:
        return _type_field(annotation)
    except TypeError:
        return _ANY_FIELD


def _admits(cls: type, decoded: type) -> bool:
    if (cls is int and decoded is bool) or (
        cls is date and issubclass(decoded, datetime)
    ):
        return False
    try:
        return issubclass(decoded, cls)
    except TypeError:
        # A non-runtime protocol has no shallow check.
        return True


# Decimal syntax must reject malformed text regardless of the caller's context.
_PARSE_DECIMAL = partial(Decimal, context=Context(traps=[InvalidOperation]))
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
_Op = tuple[str, object]
_Rule = tuple[type, str, object, tuple[object, ...] | None]
_Output = tuple[bool, bool, str, list[type], list[_Rule]]


def _conversion(source: type[object], target: type[object]) -> _Op | None:
    source = next(
        (base for base in (bool, int, float, str, Decimal) if issubclass(source, base)),
        source,
    )
    if target is float:
        if source is str:
            return 'text_float', _PARSE_DECIMAL
        if source is int or source is Decimal:
            return 'float', None
    elif target is Decimal:
        if source is str:
            return 'parse', _PARSE_DECIMAL
        if source is int:
            return 'call', Decimal
        if source is float:
            return 'repr_decimal', Decimal
    elif target is complex and source in (int, float):
        return 'call', complex
    elif target is int and source in (str, Decimal, float):
        return ('parse' if source is str else 'call'), int
    elif target is bool and source is str:
        return 'bool', None
    elif target not in _BUILTIN_TARGETS and not (
        (source in (date, datetime) and target in (date, datetime))
        or (target in _EWKB_TARGETS and source in _EWKB_TARGETS)
    ):
        return 'construct', target
    return None


def _plan_column(
    label: str,
    name: str,
    index: int,
    field: _Field,
    exact: bool,
    decoded: tuple[type, ...],
) -> _Output | None:
    members = field.members
    assert members is not None
    classes = tuple(cls for cls in decoded if cls is not NoneType)
    # A nominal carrier can yield a subclass. Include the narrower requested
    # classes first; object is the fallback for an opaque adapter output.
    sources = (
        classes
        if exact
        else tuple(
            dict.fromkeys([
                *(
                    cls
                    for cls in (*members, bool, str, int, float, Decimal)
                    if not classes or any(_admits(base, cls) for base in classes)
                ),
                *(classes or (object,)),
            ])
        )
    )
    expected = field.label

    def refuse(message: str) -> 'Never':
        error = errors.DecodingError(
            f'{label} {message}; cast in SQL, register an adapter or EnumBinding, or use scalar(fn)'
        )
        error._phase = 'describe'
        error._column_index = index
        error._column_name = name
        if len(classes) == 1:
            error._python_type = classes[0]
        raise error

    # A metaclass may recognize individual values, not an entire source class.
    # Non-runtime Protocol annotations intentionally remain shallow/unconstrained.
    virtual = [
        cls
        for cls, allowed in members.items()
        if allowed is None
        and type(cls).__instancecheck__ is not type.__instancecheck__
        and not (
            getattr(cls, '_is_protocol', False)
            and not getattr(cls, '_is_runtime_protocol', False)
        )
    ]
    rules: list[_Rule] = []
    for source in sources:
        if any(
            allowed is None
            and (cls is source or (cls not in virtual and _admits(cls, source)))
            for cls, allowed in members.items()
        ):
            rules.append((source, 'pass', None, None))
        elif (allowed := members.get(source)) is not None:
            rules.append((source, 'pass', None, tuple(allowed)))
        else:
            ops = [
                (*op, None if literals is None else tuple(literals))
                for cls, literals in members.items()
                if (op := _conversion(source, cls)) is not None
            ]
            if len(ops) > 1:
                rules.append((source, 'ambiguous', None, None))
            elif ops:
                rules.append((source, *ops[0]))
    if rules and not virtual and all(op == 'ambiguous' for _, op, _, _ in rules):
        refuse(
            f'decodes to {" | ".join(c.__name__ for c in classes)}; conversion to {expected} is ambiguous'
        )
    if members and not rules:
        refuse(
            f'decodes to {" | ".join(c.__name__ for c in classes)}, but the row type expects {expected}'
        )
    if (
        exact
        and len(rules) == len(classes)
        and all(op == 'pass' and literals is None for _, op, _, literals in rules)
        and (field.nullable or NoneType not in decoded)
    ):
        return None
    return (
        field.nullable,
        exact and len(classes) == len(rules) == 1,
        f'{label} expects {expected}',
        virtual,
        rules,
    )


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

    def shape(names: list[str]) -> tuple[tuple[_Field, ...], list[str] | None]:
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
        pass

    # Evaluate a single annotation with typing's normal recursive handling of
    # strings, ForwardRef, Annotated, etc., in its declaring namespace.
    def field() -> None:
        pass

    resolved: dict[str, Any] = {}
    for owner in reversed(cls.__mro__) if isinstance(cls, type) else (cls,):
        if sys.version_info >= (3, 14):
            from annotationlib import Format, get_annotations

            annotations = get_annotations(owner, format=Format.FORWARDREF)
        else:
            from inspect import get_annotations

            annotations = get_annotations(owner)
        namespace = vars(sys.modules[owner.__module__])
        local = dict(vars(owner)) if isinstance(owner, type) else None
        for name, annotation in annotations.items():
            field.__annotations__ = {name: annotation}
            try:
                resolved[name] = get_type_hints(
                    field, namespace, local, include_extras=True
                )[name]
            except NameError:
                resolved[name] = Any
    return resolved


def _key_required(annotation: Any, default: bool) -> bool:
    while get_origin(annotation) in (Annotated, ReadOnly):
        annotation = get_args(annotation)[0]
    origin = get_origin(annotation)
    return origin is Required or (origin is not NotRequired and default)


def _constructor_fields(row: type) -> _RowFields:
    """Bind exactly the keywords the constructor accepts, including InitVars."""
    from inspect import Parameter, signature

    try:
        if sys.version_info >= (3, 14):
            from annotationlib import Format

            params = signature(row, annotation_format=Format.FORWARDREF).parameters
        else:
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
                else lambda names: ((element,) * len(names), None)
            )
        positions = tuple(_field(arg) for arg in args)

        def fixed(names: list[str]) -> tuple[tuple[_Field, ...], None]:
            count = len(names)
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
            None if value == _ANY_FIELD else lambda names: ((value,) * len(names), None)
        )
    if is_typeddict(row):
        hints = _hints(row)
        fields = {key: _field(annotation) for key, annotation in hints.items()}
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


@dataclasses.dataclass(frozen=True, slots=True)
class _Declaration:
    names: list[str]
    oids: list[int]
    fields: tuple[_Field, ...]
    keys: list[str] | None
    model_columns: set[int] | None


@dataclasses.dataclass(frozen=True, slots=True)
class _RecordColumn:
    """Plan one result column's recursive constructor against its resolved catalog."""

    plan: TypePlan
    records: 'Records'
    policy: Decoding
    index: int
    name: str

    def build(
        self,
        entry: 'Entry',
        target: _Field,
        label: str,
        selected: 'FieldBinding | None',
        override: 'Binding | None' = None,
    ) -> RecordResult | None:
        oid = entry.record_oid
        if (
            oid is None
            or selected is not None
            or self.records.composite_binding(
                oid, self.plan.bindings, override if entry.element is None else None
            )
            is not None
        ):
            return None
        if entry.element is not None:
            carrier = Array if self.policy.arrays == 'exact' else list
            items = [item for cls, item in target.array_items if cls is carrier]
            if len(items) != 1 or items[0] is None:
                return None
            item = items[0]
            while carrier is list and get_origin(item) is list:
                (item,) = get_args(item)
            target = _field(item)
            label += ' element'
        if target.members is None or len(target.members) != 1:
            return None
        (factory,) = target.members
        if not dataclasses.is_dataclass(factory):
            return None

        attributes = self.records.attributes[oid]
        fields, keys = _constructor_fields(factory)([name for name, _, _ in attributes])
        if keys is None:
            return None  # An opaque constructor still receives one positional value.
        geometry_exact = self.plan.geometry_is_exact(
            self.index, self.policy.geometry == 'exact'
        )
        result: dict[str, RecordAttribute] = {}
        for (name, child, _), field, key in zip(attributes, fields, keys, strict=True):
            nested = None
            check = None
            if field.members is not None:
                child_entry = self.records.types[child]
                bound = self.plan.bindings.field(child_entry, output=True)
                path = f'{label} attribute {name!r}'
                nested = self.build(child_entry, field, path, bound)
                exact, decoded = self.records.result_classes(
                    child_entry,
                    self.plan.bindings,
                    self.policy,
                    bound,
                    None,
                    self.plan.spatial,
                    geometry_exact,
                    nested,
                )
                rule = _plan_column(path, self.name, self.index, field, exact, decoded)
                if rule is not None or not field.nullable:
                    check = ValueCheck(f'{path} expects {field.label}', rule)
            result[name] = RecordAttribute(key, nested, check)
        return RecordResult(factory, result, target.nullable)


def _compile_columns(
    shape: _Declaration,
    desc: 'Description',
    plan: 'TypePlan | None',
    policy: 'Decoding',
) -> 'CatalogRow':
    required: list[tuple[int, str]] = []
    outputs: list[_Output | None] = []
    records: dict[int, RecordResult] = {}
    fields, keys = shape.fields, shape.keys
    names, oids = shape.names, shape.oids
    for index, field in enumerate(fields):
        output = None
        if field.members is not None:
            label = (
                f'column {index + 1} ({names[index]!r}, PostgreSQL OID {oids[index]})'
            )
            if not field.nullable:
                required.append((index, f'{label} expects {field.label}'))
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
                oid = oids[index]
                record = None
                if plan.records and oid in plan.record_outputs:
                    record = _RecordColumn(
                        plan, plan.records, policy, index, names[index]
                    ).build(
                        plan.records.types[oid],
                        field,
                        label,
                        plan.outputs.get(index),
                        plan.columns.get(index),
                    )
                    if record is not None:
                        records[index] = record
                exact, decoded = plan.row_classes(desc, index, oid, policy, record)
            output = _plan_column(label, names[index], index, field, exact, decoded)
        outputs.append(output)
    if not any(output is not None for output in outputs):
        outputs.clear()
    checks = RowChecks(required, outputs, keys) if required or outputs or keys else None
    decoders = None
    if plan is not None and records:
        decoders = plan.decoders(
            desc,
            policy.geometry == 'exact',
            policy.arrays == 'exact',
            JsonDocument if policy.json == 'document' else parse_json,
            policy.temporal == 'exact',
            records=records,
        )
    return checks, decoders


# Descriptions identify the statement, not an execution. Catalog plans own their
# own cache because adapters and catalog metadata can change independently.
_VERIFIED_SIGNATURES = 1024


class RowCheck:
    """Own the conversions accepted by this row declaration for each signature.

    The native fast path reads the same cache as the planner; a miss returns
    the description to Python unexecuted. Only JSON and temporal policy affect
    codecs that do not require a catalog plan.
    """

    def __init__(self, shape: _RowFields) -> None:
        self.shape = shape
        self._shapes: dict[int, _Declaration] = {}
        self._native: tuple[dict[int, RowChecks | None], ...] = ({}, {}, {}, {})

    def declaration(self, desc: 'Description') -> _Declaration:
        key = desc.signature_id
        cached = self._shapes.get(key)
        if cached is not None:
            return cached
        names = desc.names
        try:
            fields, keys = self.shape(names)
        except errors.Error as error:
            error._dispatch_state = 'not_sent'
            error._connection_invalidated = False
            raise
        ewkb = {
            i
            for i, field in enumerate(fields)
            if field.members and field.members.keys() <= _EWKB_TARGETS
        }
        result = _Declaration(
            names,
            desc.columns,
            fields,
            keys,
            set(range(len(names))) - ewkb if ewkb else None,
        )
        if len(self._shapes) >= _VERIFIED_SIGNATURES:
            self._shapes.clear()
        self._shapes[key] = result
        return result

    def native(self, policy: Decoding) -> dict[int, RowChecks | None]:
        return self._native[
            (policy.temporal == 'exact') * 2 + (policy.json == 'document')
        ]

    def __call__(
        self, plan: 'TypePlan | None', policy: Decoding, desc: 'Description'
    ) -> RowChecks | None:
        native = self.native(policy) if plan is None else None
        try:
            if native is not None:
                return native[desc.signature_id]
            assert plan is not None
            return plan.row_checks[self, policy][0]
        except KeyError:
            pass
        try:
            rules, decoders = _compile_columns(
                self.declaration(desc), desc, plan, policy
            )
        except errors.Error as error:
            error._dispatch_state = 'not_sent'
            error._connection_invalidated = False
            raise

        if native is not None:
            if len(native) >= _VERIFIED_SIGNATURES:
                native.clear()
            native[desc.signature_id] = rules
        else:
            assert plan is not None
            if len(plan.row_checks) >= _VERIFIED_SIGNATURES:
                plan.row_checks.clear()
            plan.row_checks[self, policy] = (rules, decoders)
        return rules


_DICT = RowTarget(None)
_TUPLE = RowTarget(tuple)
_FACTORY = RowTarget(None)


@lru_cache(maxsize=512)
def _typed_target(row: Any) -> RowTarget:
    shape = _row_fields(row)
    origin = get_origin(row) or row
    factory = (
        tuple
        if origin is tuple
        else None
        if origin is dict or is_typeddict(origin)
        else row
    )
    return RowTarget(factory, None if shape is None else RowCheck(shape))


def row_target(row: Any) -> RowTarget:
    if row is dict:
        return _DICT
    if row is tuple:
        return _TUPLE
    if isinstance(row, RowTarget):
        return row
    if not callable(row):
        raise TypeError('row must be a runtime class, scalar selector or callable')
    if not isinstance(row, type) and get_origin(row) is None:
        return _FACTORY
    try:
        hash(row)
    except TypeError:
        return _typed_target.__wrapped__(row)
    return _typed_target(row)


_RAW_SCALAR: _Scalar[Any] = _Scalar(None)
_INT_SCALAR = _typed_scalar(int)
