"""Resolve row and scalar constructors once, before SQL execution; call them on the owning task."""

import dataclasses
import sys
from collections.abc import Callable
from datetime import date, datetime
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

if sys.version_info >= (3, 15):
    _ALIAS_TYPES = (TypeAliasType,)
elif sys.version_info >= (3, 12):
    # The backport can be a different class from the one a `type` statement makes.
    from typing import TypeAliasType as _NativeAlias

    _ALIAS_TYPES = (TypeAliasType, _NativeAlias)
else:
    _ALIAS_TYPES = (TypeAliasType,)

from gres import errors
from gres._array import Array
from gres._composite import RecordAttribute, RecordResult
from gres._decoding import Decoding
from gres._json import JsonDocument, json_classes, parse_json
from gres._lib import (
    ArrayCodec,
    EwkbGeography,
    EwkbGeometry,
    Projection,
    RowChecks,
    enable_deferred_refcount,
)
from gres._pgvalue import PgValue
from gres._range import MultiRange, Range
from gres._type_plan import TypePlan

if TYPE_CHECKING:
    from collections.abc import Sequence
    from typing import Never, TypeAlias

    from gres._adapters import (
        BindingsByType,
        ColumnAdapters,
        FieldBinding,
        Transform,
        TypeBinding,
    )
    from gres._composite import Records
    from gres._lib import (
        Description,
        Entry,
        RowBatch,
        RowSignature,
        SessionHandle,
    )
    from gres._type_plan import CatalogRow

    _RecentPlans: TypeAlias = tuple[tuple[RowSignature, RowChecks | None], ...]
    _NativePlans: TypeAlias = tuple[dict[int, RowChecks | None], _RecentPlans]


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
        columns: 'ColumnAdapters | None',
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

    def plan_sync(
        self,
        backend: 'SessionHandle',
        desc: 'Description',
        params: 'Sequence[object]',
        policy: Decoding,
        bindings: 'BindingsByType',
        limit: int | None,
        columns: 'ColumnAdapters | None',
        *,
        discard: bool = False,
        expires: float | None = None,
    ) -> 'tuple[TypePlan | None, Sequence[object]]':
        """Resolve the input codecs and, unless discarding, the output declarations synchronously."""
        return TypePlan.prepare_sync(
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
            expires=expires,
        )

    def rules(
        self, plan: 'TypePlan | None', policy: Decoding, desc: 'Description'
    ) -> 'CatalogRow':
        if self.scalar:
            desc.require_scalar()
        return (None, None) if self.check is None else self.check(plan, policy, desc)

    def projection(
        self,
        row: Any,
        desc: 'Description',
        plan: 'TypePlan | None',
        policy: Decoding,
        checks: RowChecks | None,
        decoders: 'list[Transform | None] | None',
    ) -> Projection:
        json = JsonDocument if policy.json == 'document' else parse_json
        temporal = policy.temporal == 'exact'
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


def _specialize(annotation: Any, bindings: dict[object, Any]) -> Any:
    """Use the annotation's own parameter order, not declaration order."""
    if isinstance(annotation, TypeVar):
        return bindings.get(annotation, annotation)
    if isinstance(annotation, dataclasses.InitVar):
        return _specialize(cast('_InitVarAnnotation', annotation).type, bindings)
    parameters = getattr(annotation, '__parameters__', ())
    if parameters and get_origin(annotation) is not None:
        return annotation[tuple(bindings.get(p, p) for p in parameters)]
    return annotation


def _type_arguments(owner: Any, target: Any) -> dict[object, Any]:
    parameters: tuple[Any, ...] = owner.__parameters__
    arguments = get_args(target)
    if len(arguments) > len(parameters) or not all(
        isinstance(p, TypeVar) for p in parameters
    ):
        raise TypeError('expected one argument per ordinary type parameter')
    bindings = dict(zip(parameters, arguments, strict=False))
    for parameter in parameters[len(arguments) :]:
        if not hasattr(parameter, 'has_default') or not parameter.has_default():
            if target is owner:
                # An unspecialized model can still check its concrete fields.
                continue
            raise TypeError('expected one argument per ordinary type parameter')
        bindings[parameter] = _specialize(parameter.__default__, bindings)
    return bindings


@dataclasses.dataclass(slots=True, eq=False)
class _Alias:
    owner: object
    arguments: dict[object, Any]
    parent: '_Alias | None'


def _unwrap(
    target: Any,
    scope: _Alias | None = None,
    *,
    strict: bool = True,
    seen: set[tuple[object, ...]] | None = None,
) -> tuple[Any, _Alias | None] | None:
    """Walk transparent declarations, not the contents of a collection."""
    while True:
        if isinstance(target, TypeVar) and scope is not None:
            # An argument belongs to the caller. Id[Id[int]] is finite even
            # though the same alias would be recursive in its own definition.
            target = scope.arguments.get(target, target)
            scope = scope.parent
            continue
        origin = get_origin(target)
        alias = origin or target
        if isinstance(alias, _ALIAS_TYPES):
            active = scope
            while active is not None:
                if active.owner is alias:
                    raise TypeError(
                        'recursive alias has no finite set of runtime targets'
                    )
                active = active.parent
            arguments = _type_arguments(alias, target)
            if seen is not None:
                # Union branches often share a declaration. Compare effective
                # arguments, not paths: two aliases can forward the same T.
                key = (alias, *(_specialized(v, scope) for v in arguments.values()))
                try:
                    hash(key)
                except TypeError:
                    # Annotated metadata need not be hashable. The declaration
                    # holds its argument objects for the lifetime of this walk.
                    key = (alias, *(id(v) for v in arguments.values()), scope)
                if key in seen:
                    return None
                seen.add(key)
            scope = _Alias(alias, arguments, scope)
            try:
                target = alias.__value__
            except NameError as exc:
                if strict:
                    raise TypeError(
                        f'cannot resolve type alias {alias.__name__}'
                    ) from exc
                return Any, None
        elif origin is Annotated:
            target = get_args(target)[0]
        else:
            return target, scope


def _specialized(target: Any, scope: _Alias | None) -> Any:
    while scope is not None and (
        isinstance(target, TypeVar) or getattr(target, '__parameters__', ())
    ):
        if scope.arguments:
            target = _specialize(target, scope.arguments)
        scope = scope.parent
    return target


# Match bare collections before TypeForm, using object for unknown contents.
# Invariance leaves list[int] and other concrete members to TypeForm. Matching
# the class, not its constructor, avoids typing a row lambda as an iterable.
if TYPE_CHECKING:
    _K = TypeVar('_K')
    DictRow: TypeAlias = type[dict[_K, object]]
    ListRow: TypeAlias = type[list[object]]

    # Bare tuple can specialize to a single Never element. No fully static,
    # inhabited tuple type fits this shape, not even tuple[()]. Match named
    # tuples first because a field annotated Any could still match.
    TupleRow: TypeAlias = type[tuple[Never]]

    class NamedRow(Protocol):
        def _asdict(self) -> dict[str, Any]: ...

    _NT = TypeVar('_NT', bound=NamedRow)


@overload
def scalar() -> _Scalar[object]: ...
@overload
def scalar(target: 'DictRow[object]', /) -> _Scalar[dict[object, object]]: ...
@overload
def scalar(target: 'ListRow', /) -> _Scalar[list[object]]: ...
@overload
def scalar(target: 'TypeForm[_NT]', /) -> '_Scalar[_NT]': ...
@overload
def scalar(target: 'TupleRow', /) -> _Scalar[tuple[object, ...]]: ...
@overload
def scalar(target: TypeForm[_T_co], /) -> _Scalar[_T_co]: ...
@overload
def scalar(target: Callable[[Any], _T_co], /) -> _Scalar[_T_co]: ...
def scalar(target: Any = object, /) -> _Scalar[Any]:
    """Select a single column for `row=`. `scalar()` keeps the decoded value.

    `row=scalar(int)` returns one integer per row. `row=scalar(Price)` passes
    one value to `Price` by position; `row=Price` maps columns by name.

    `scalar(T)` returns the same value as `tuple[T]` without the tuple.
    Gres keeps a matching value or calls `T(value)`. For example, `scalar(time)`
    keeps a `time` or constructs one from an integer hour. Unions keep matches
    first, then widen to the nearest requested type along `int → float → complex`.
    Use `T | None` for nullable columns. A function receives the decoded value,
    including `None`.

    Collection arguments describe the contents for typing. For named composites,
    dataclasses receive SQL attributes by name. An EWKB type selects exact
    PostGIS decoding unless a decoding option overrides it.

    Raises:
        TypeError: The target has no concrete runtime representation.
        QueryShapeError: The query doesn't return exactly one column.
        DecodingError: A union is ambiguous, a nonnullable column contains
            `NULL` or a constructor raises `TypeError`, `ValueError` or
            `ArithmeticError`. Constructors run after SQL execution.
    """
    if target is int:
        return _INT_SCALAR
    if target is object or target is Any:
        return _RAW_SCALAR
    if (
        callable(target)
        and not isinstance(target, (type, NewType, *_ALIAS_TYPES))
        and get_origin(target) is None
    ):
        return _Scalar(target)
    try:
        key: tuple[object, type[object]] = (
            target,
            cast('type[object]', type(target)),
        )
        cached = _TYPED_SCALARS.get(key)
    except TypeError:
        return _build_typed_scalar(target)
    if cached is not None:
        return cached
    result = _build_typed_scalar(target)
    if len(_TYPED_SCALARS) >= _TYPED_SCALARS_LIMIT:
        _TYPED_SCALARS.clear()
    _TYPED_SCALARS[key] = result
    return result


_TYPED_SCALARS: dict[tuple[object, type[object]], _Scalar[Any]] = {}
_TYPED_SCALARS_LIMIT = 512


def _build_typed_scalar(target: Any) -> _Scalar[Any]:
    field = _field(target, strict=True)
    if field is _ANY_FIELD:
        return _RAW_SCALAR
    result: _Scalar[Any] = _Scalar(None, RowCheck(lambda _: ((field,), None)))
    enable_deferred_refcount(result)
    return result


@dataclasses.dataclass(frozen=True, slots=True)
class _Field:
    nullable: bool
    members: dict[type, list[object] | None] | None = None
    # Only a PostgreSQL record descriptor needs the type arguments of an
    # array or model. Retain the declarations without inspecting their fields.
    declarations: tuple[tuple[type, object], ...] = ()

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


def _field(*annotations: Any, strict: bool = False) -> _Field:
    """One SQL column. A union describes alternatives, never a sequence of casts."""
    members: dict[type, list[object] | None] = {}
    declarations: list[tuple[type, object]] = []
    nullable = False
    pending: list[tuple[Any, _Alias | None]] = [
        (a, None) for a in reversed(annotations)
    ]
    seen: set[tuple[object, ...]] = set()
    while pending:
        branch = _unwrap(*pending.pop(), strict=strict, seen=seen)
        if branch is None:
            continue
        target, scope = branch
        origin = get_origin(target)
        if not strict and isinstance(target, dataclasses.InitVar):
            pending.append((cast('_InitVarAnnotation', target).type, scope))
        elif isinstance(target, NewType):
            pending.append((target.__supertype__, scope))
        elif origin in (Required, NotRequired, ReadOnly):
            pending.append((get_args(target)[0], scope))
        elif origin in (UnionType, Union):
            pending.extend((variant, scope) for variant in reversed(get_args(target)))
        elif origin is Literal:
            for value in cast('tuple[object, ...]', get_args(target)):
                if isinstance(value, _ALIAS_TYPES):
                    pending.append((value, scope))
                elif value is None:
                    nullable = True
                elif (allowed := members.setdefault(type(value), [])) is not None:
                    allowed.append(value)
        elif target is None or target is NoneType:
            nullable = True
        elif target is Any or target is object:
            return _ANY_FIELD
        elif is_typeddict(origin or target):
            members[dict] = None
        elif isinstance(target, type):
            members[target] = None
            if target in (list, Array) or dataclasses.is_dataclass(target):
                declarations.append((target, target))
        elif isinstance(origin, type) and callable(target):
            members[origin] = None
            if origin in (list, Array) or dataclasses.is_dataclass(origin):
                declarations.append((origin, _specialized(target, scope)))
        elif strict:
            raise TypeError('target has no concrete runtime representation')
        else:
            # Unresolved model fields don't disable their siblings.
            return _ANY_FIELD
    if not members and not nullable:
        raise TypeError('recursive alias has no finite set of runtime targets')
    return _Field(nullable, members, tuple(declarations))


# bool and datetime subclass other Python types but represent distinct SQL
# values. Use the same exclusions for described columns and dynamic values.
_DISTINCT = {int: bool, date: datetime}
_Target = tuple[type, type | None, tuple[object, ...] | None]
_Widening = tuple[tuple[type, int], ...]
_Output = tuple[str, tuple[bool, type | None, list[_Target], _Widening] | None]


def _widening(targets: list[_Target]) -> _Widening:
    """Map missing built-in number types to the nearest wider target index.

    Union order isn't a priority: Python can cache opposite spellings together.
    """
    wider = None
    result: list[tuple[type, int]] = []
    for number in (complex, float, int):
        for i, (cls, _, _) in enumerate(targets):
            if cls is number:
                wider = i
                break
        else:
            if wider is not None:
                result.append((number, wider))
    return tuple(result)


def _plan_column(
    label: str,
    name: str,
    index: int,
    field: _Field,
    decoded: tuple[type, ...],
    *,
    check_null: bool = False,
) -> _Output | None:
    """Leave only value-dependent checks and necessary constructors to projection."""
    members = field.members
    assert members is not None
    expected = f'{label} expects {field.label}'
    # SQL NULL is checked once per native page. A composite attribute has no
    # such page, and JSON null and adapter results exist only after decoding.
    identity = (
        (expected, None)
        if not field.nullable and (check_null or not decoded or NoneType in decoded)
        else None
    )
    if len(decoded) == 1 and members.get(decoded[0], ()) is None:
        return identity

    targets: list[_Target] = []
    virtual = False
    for cls, allowed in members.items():
        if type(cls).__instancecheck__ is not type.__instancecheck__:
            if getattr(cls, '_is_protocol', False) and not getattr(
                cls, '_is_runtime_protocol', False
            ):
                # A non-runtime protocol imposes no shallow check.
                return identity
            virtual = True
        targets.append((
            cls,
            _DISTINCT.get(cls),
            None if allowed is None else tuple(allowed),
        ))

    # An adapter's declared class need not be the actual class. Its result
    # might match another base, and a metaclass can recognize individual values.
    source = None
    widen = _widening(targets) if len(targets) > 1 else ()
    if decoded and not virtual:
        classes = tuple(cls for cls in decoded if cls is not NoneType)
        matches = 0
        for actual in classes:
            for cls, excluded, _ in targets:
                if cls in actual.__mro__ and (
                    excluded is None or not issubclass(actual, excluded)
                ):
                    matches += 1
                    break
        if matches == len(classes) and all(t[2] is None for t in targets):
            return identity
        if not matches and classes and targets:
            # A JSON column can produce both widenable and ambiguous values.
            # Reject before execution only if no decoded class can succeed.
            choice = (
                next((i for cls, i in widen if cls in classes), None) if widen else None
            )
            if len(targets) > 1 and choice is None:
                error = errors.DecodingError(
                    f'{label} decodes to {" | ".join(c.__name__ for c in classes)}; '
                    f'conversion to {field.label} is ambiguous; cast in SQL or use scalar(fn)'
                )
                error._phase = 'describe'
                error._column_index = index
                error._column_name = name
                if len(classes) == 1:
                    error._python_type = classes[0]
                raise error
            if len(classes) == 1:
                # No per-value type lookup needed, even for error reporting.
                source = classes[0]
                if choice is not None:
                    targets = [targets[choice]]
                    widen = ()
    return expected, (field.nullable, source, targets, widen)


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


def _annotations(owner: Any) -> dict[str, Any]:
    if sys.version_info >= (3, 14):
        from annotationlib import Format, get_annotations

        return get_annotations(owner, format=Format.FORWARDREF)
    from inspect import get_annotations

    return get_annotations(owner)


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
        annotations = _annotations(owner)
        namespace = vars(sys.modules[owner.__module__])
        local = dict(vars(owner)) if isinstance(owner, type) else {}
        for parameter in getattr(owner, '__type_params__', ()):
            local.setdefault(parameter.__name__, parameter)
        for name, annotation in annotations.items():
            field.__annotations__ = {name: annotation}
            try:
                resolved[name] = get_type_hints(
                    field, namespace, local, include_extras=True
                )[name]
            except NameError:
                resolved[name] = Any
    return resolved


def _generic_scopes(target: Any) -> dict[type, dict[object, Any]]:
    """Bind each generic base once, substituting along the path from the leaf."""
    scopes: dict[type, dict[object, Any]] = {}

    def visit(model: Any) -> None:
        owner: type = get_origin(model) or model
        bindings = _type_arguments(owner, model)
        if owner in scopes:
            if scopes[owner] != bindings:
                raise TypeError(f'conflicting specializations of {owner.__name__}')
            return
        scopes[owner] = bindings
        # __orig_bases__ is inherited; consult only this class's own declaration.
        for base in vars(owner).get('__orig_bases__', owner.__bases__):
            parent = get_origin(base) or base
            if (
                parent is not Generic
                and isinstance(parent, type)
                and Generic in parent.__mro__
            ):
                visit(_specialize(base, bindings))

    visit(target)
    return scopes


def _specialized_hints(
    target: Any, *, init_hints: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Resolve class hints and specialize any supplied initializer hints in place."""
    owner = get_origin(target) or target
    hints = _hints(owner)
    if Generic not in owner.__mro__:
        return hints

    scopes = _generic_scopes(target)
    if is_typeddict(owner):
        # TypedDict flattens annotations and discards the original MRO. Resolve
        # inherited keys at their source, not against the leaf's type parameters.
        raw = _annotations(owner)
        for base, bindings in scopes.items():
            declared = hints if base is owner else _hints(base)
            source = raw if base is owner else _annotations(base)
            for name, annotation in declared.items():
                if name in raw and raw[name] == source[name]:
                    hints[name] = _specialize(annotation, bindings)
        return hints

    declarations = {
        name: (base, raw)
        for base in reversed(owner.__mro__)
        for name, raw in _annotations(base).items()
    }
    for name, (base, _) in declarations.items():
        if name in hints and (bindings := scopes.get(base)):
            hints[name] = _specialize(hints[name], bindings)
    if init_hints is not None:
        # A generated dataclass initializer copies field annotations, including
        # strings that may not resolve in the subclass's module. A separately
        # annotated constructor parameter takes precedence over the field.
        initializer = next(base for base in owner.__mro__ if '__init__' in vars(base))
        raw = _annotations(owner.__init__)
        for name, annotation in init_hints.items():
            if name in declarations and declarations[name][1] == raw.get(name):
                init_hints[name] = hints[name]
            elif bindings := scopes.get(initializer):
                init_hints[name] = _specialize(annotation, bindings)
    return hints


def _key_required(annotation: Any, default: bool) -> bool:
    while get_origin(annotation) in (Annotated, ReadOnly):
        annotation = get_args(annotation)[0]
    origin = get_origin(annotation)
    return origin is Required or (origin is not NotRequired and default)


def _constructor_fields(target: Any) -> _RowFields:
    """Bind exactly the keywords the constructor accepts, including InitVars."""
    from inspect import Parameter, signature

    row = get_origin(target) or target
    try:
        if sys.version_info >= (3, 14):
            from annotationlib import Format

            params = signature(row, annotation_format=Format.FORWARDREF).parameters
        else:
            params = signature(row).parameters
    except (TypeError, ValueError):
        # An application can provide an opaque constructor, like any row factory.
        return lambda _: ((), None)
    init_hints = _hints(row.__init__)
    hints = _specialized_hints(target, init_hints=init_hints)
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
        # typing.Tuple has no arguments; tuple[()] explicitly has zero fields.
        if not hasattr(row, '__args__'):
            return None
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
    owner = origin or row
    if is_typeddict(owner):
        hints = _specialized_hints(row)
        return _named_fields(
            owner.__name__,
            frozenset(
                key
                for key, annotation in hints.items()
                if _key_required(annotation, key in owner.__required_keys__)
            ),
            {key: _field(annotation) for key, annotation in hints.items()},
        )
    # `tuple in __mro__` avoids narrowing `owner` to an unknown tuple instance.
    if isinstance(owner, type) and tuple in owner.__mro__ and hasattr(owner, '_fields'):
        named = cast('_NamedTupleClass', owner)
        fields, defaults = named._fields, named._field_defaults
        hints = _specialized_hints(row)
        return _named_fields(
            owner.__name__,
            frozenset(fields).difference(defaults),
            {name: _field(hints.get(name, Any)) for name in fields},
        )
    if isinstance(owner, type) and dataclasses.is_dataclass(owner):
        return _constructor_fields(row)
    # An ordinary factory declares no layout. Let Python bind its keywords
    # when there is a row to project, not when describing the query.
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
        override: 'TypeBinding | None' = None,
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
            target = _record_element(target, carrier)
            label += ' element'
        if target.members is None or len(target.members) != 1:
            return None
        (factory,) = target.members
        # These dataclasses describe decoded values, not SQL record layouts.
        if factory in (
            Array,
            JsonDocument,
            PgValue,
            Range,
            MultiRange,
        ) or not dataclasses.is_dataclass(factory):
            return None

        model = target.declarations[0][1]
        if any(other != model for _, other in target.declarations[1:]):
            error = errors.DecodingError(
                f'{label} has ambiguous specializations of {factory.__name__}'
            )
            error._phase = 'describe'
            error._column_index = self.index
            error._column_name = self.name
            raise error
        attributes = self.records.attributes[oid]
        fields, keys = _constructor_fields(model)([name for name, _, _ in attributes])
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
                decoded = self.records.result_classes(
                    child_entry,
                    self.plan.bindings,
                    self.policy,
                    bound,
                    None,
                    self.plan.spatial,
                    geometry_exact,
                    nested,
                )
                check = _plan_column(
                    path, self.name, self.index, field, decoded, check_null=True
                )
            result[name] = RecordAttribute(key, nested, check)
        return RecordResult(factory, result, target.nullable)


def _record_element(field: _Field, carrier: type) -> _Field:
    """Only a named PostgreSQL record has attributes to bind to a model."""
    # PostgreSQL can supply at most this many list axes. In particular a
    # recursive list alias with no model cannot require unlimited expansion.
    for _ in range(ArrayCodec.MAX_DIMENSIONS):
        choices = [get_args(decl) for cls, decl in field.declarations if cls is carrier]
        if not choices or any(len(args) != 1 for args in choices):
            return _ANY_FIELD
        field = _field(*(args[0] for args in choices))
        if carrier is not list or field.members != {list: None}:
            return field
    return _ANY_FIELD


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
                decoded = tuple(
                    desc.row_classes(
                        index,
                        None,
                        policy.temporal == 'exact',
                        json_classes(policy.json == 'document'),
                    )
                )
            else:
                oid = oids[index]
                record = None
                if plan.records and oid in plan.record_outputs:
                    column = _RecordColumn(
                        plan, plan.records, policy, index, names[index]
                    )
                    entry = plan.records.types[oid]
                    record = column.build(
                        entry,
                        field,
                        label,
                        plan.outputs.get(index),
                        plan.columns.get(index),
                    )
                    if record is not None:
                        records[index] = record
                decoded = plan.row_classes(desc, index, oid, policy, record)
            output = _plan_column(label, names[index], index, field, decoded)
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
# The last few distinct layouts cover alternating queries without scanning
# the prepared-statement cache. Each retained native signature is <= 16 KiB.
_RECENT_LAYOUTS = 4


class RowCheck:
    """Own the conversions accepted by this row declaration for each signature.

    The native fast path reads the same cache as the planner; a miss returns
    the description to Python unexecuted. Only JSON and temporal policy affect
    codecs that do not require a catalog plan.
    """

    def __init__(self, shape: _RowFields) -> None:
        self.shape = shape
        self._shapes: dict[int, _Declaration] = {}
        self._native: list[_NativePlans] = [({}, ()) for _ in range(4)]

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

    def native(self, policy: Decoding) -> '_NativePlans':
        return self._native[_native_policy(policy)]

    def __call__(
        self, plan: 'TypePlan | None', policy: Decoding, desc: 'Description'
    ) -> 'CatalogRow':
        if plan is None:
            native, recent = self.native(policy)
            try:
                return native[desc.signature_id], None
            except KeyError:
                pass
            # Promotion and pool resets can give a known result a new id.
            for signature, candidate in recent:
                if signature.matches(desc):
                    rules = candidate
                    break
            else:
                rules, _ = self._compile(None, policy, desc)
                if (key := desc.row_signature) is not None:
                    # Publish a bounded immutable snapshot. The worker must
                    # keep the exact plan it accepted, even during eviction.
                    self._native[_native_policy(policy)] = (
                        native,
                        ((key, rules), *recent[: _RECENT_LAYOUTS - 1]),
                    )
            if len(native) >= _VERIFIED_SIGNATURES:
                native.clear()
            native[desc.signature_id] = rules
            return rules, None

        # Key on the actual representations, not a Decoding subclass's equality.
        # Keep record decoders paired with the checks that admitted the statement.
        row_key = (
            self,
            policy.geometry == 'exact',
            policy.arrays == 'exact',
            policy.json == 'document',
            policy.temporal == 'exact',
        )
        if (cached := plan.row_checks.get(row_key)) is not None:
            return cached
        result = self._compile(plan, policy, desc)
        if len(plan.row_checks) >= _VERIFIED_SIGNATURES:
            plan.row_checks.clear()
        plan.row_checks[row_key] = result
        return result

    def _compile(
        self, plan: 'TypePlan | None', policy: Decoding, desc: 'Description'
    ) -> 'CatalogRow':
        try:
            return _compile_columns(self.declaration(desc), desc, plan, policy)
        except errors.Error as error:
            error._dispatch_state = 'not_sent'
            error._connection_invalidated = False
            raise


def _native_policy(policy: Decoding) -> int:
    return (policy.temporal == 'exact') * 2 + (policy.json == 'document')


_DICT = RowTarget(None)
_TUPLE = RowTarget(tuple)
_FACTORY = RowTarget(None)
_EXPECTED_ROW = 'row must describe a whole row; use row=scalar(T) for one column'


_TYPED_TARGETS: dict[Any, RowTarget] = {}
_TYPED_TARGETS_LIMIT = 512


def _build_typed_target(row: Any) -> RowTarget:
    resolved = _unwrap(row)
    assert resolved is not None
    unwrapped = _specialized(*resolved)
    if unwrapped is not row:
        return row_target(unwrapped)
    if not callable(row):
        raise TypeError(_EXPECTED_ROW)
    origin = get_origin(row) or row
    shape = _row_fields(row)
    factory = (
        tuple
        if origin is tuple
        else None
        if origin is dict or is_typeddict(origin)
        else row
    )
    target = RowTarget(factory, None if shape is None else RowCheck(shape))
    enable_deferred_refcount(target)
    return target


def row_target(row: Any) -> RowTarget:
    if row is dict:
        return _DICT
    if row is tuple:
        return _TUPLE
    if isinstance(row, RowTarget):
        return row
    if not isinstance(row, (type, *_ALIAS_TYPES)) and get_origin(row) is None:
        if not callable(row):
            raise TypeError(_EXPECTED_ROW)
        return _FACTORY
    try:
        cached = _TYPED_TARGETS.get(row)
    except TypeError:
        return _build_typed_target(row)
    if cached is not None:
        return cached
    target = _build_typed_target(row)
    if len(_TYPED_TARGETS) >= _TYPED_TARGETS_LIMIT:
        _TYPED_TARGETS.clear()
    _TYPED_TARGETS[row] = target
    return target


_RAW_SCALAR: _Scalar[Any] = _Scalar(None)
_INT_SCALAR = _build_typed_scalar(int)
for _shared in (_DICT, _TUPLE, _FACTORY, _RAW_SCALAR, _INT_SCALAR):
    enable_deferred_refcount(_shared)
