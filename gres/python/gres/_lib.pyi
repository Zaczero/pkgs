import sys
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import (
    Any,
    Generic,
    Literal,
    Never,
    Self,
    SupportsIndex,
    TypeAlias,
    TypeVar,
    final,
    overload,
)

from gres._authentication import AuthOptions
from gres._buffer import Buffer
from gres._command import Command
from gres._deadline import InheritType
from gres._query import Bindings

__all__ = [
    'ArrayCodec',
    'ArrayElement',
    'ArrowLayout',
    'ArrowPortal',
    'BatchSlots',
    'BitString',
    'Completion',
    'Continuation',
    'CopyEncoder',
    'CopyInput',
    'CopyOutput',
    'CopyTarget',
    'CredentialReply',
    'Deferred',
    'Description',
    'EncodedBatch',
    'Entry',
    'EwkbGeography',
    'EwkbGeometry',
    'HalfVector',
    'Interval',
    'LiteralChecks',
    'LiteralTargets',
    'Notification',
    'Origins',
    'PackedGroup',
    'Parameters',
    'PgBox',
    'PgCircle',
    'PgDate',
    'PgLine',
    'PgLineSegment',
    'PgPath',
    'PgPoint',
    'PgPolygon',
    'PgTime',
    'PgTimestamp',
    'PoolGate',
    'PoolSlot',
    'Portal',
    'PreparedStatement',
    'Projection',
    'RangeCodec',
    'RecordCodec',
    'RecordTypes',
    'Route',
    'RowBatch',
    'RowChecks',
    'RowEncoder',
    'SessionHandle',
    'SparseVector',
    'Subscription',
    'TcpOptions',
    'Tls',
    'TypeIo',
    'ValueCheck',
    'Vector',
    'WirePlan',
    'array_dimensions',
    'array_to_list',
    'null_column',
    'pack_group',
    'parent_selection',
    'point_column',
    'prepared_statement',
    'registered_object',
    'row_count',
    'sql_summary',
]

def point_column(
    schema: object, array: object
) -> tuple[tuple[Any, Any], int, int] | None: ...
def parent_selection(
    schema: object, array: object
) -> tuple[tuple[Any, Any], tuple[Any, Any]] | None: ...
def array_dimensions(
    count: int,
    dimensions: Sequence[int] | None = None,
    lower_bounds: Sequence[int] | None = None,
) -> tuple[tuple[int, ...], tuple[int, ...]]: ...
def array_to_list(
    values: tuple[object, ...], dimensions: Sequence[int]
) -> list[object]: ...

@final
class PgPoint:
    """A PostgreSQL point: two float8 ordinates, without an SRID or an implicit transformation."""

    __match_args__ = ('x', 'y')
    def __new__(cls, x: float, y: float) -> Self: ...
    @property
    def x(self) -> float: ...
    @property
    def y(self) -> float: ...
    def __iter__(self) -> Iterator[float]: ...
    def __replace__(self, /, *, x: float = ..., y: float = ...) -> PgPoint: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...

_PointLike: TypeAlias = PgPoint | tuple[float, float]

@final
class PgLine:
    """A PostgreSQL line: coefficients of Ax + By + C = 0, stored without rescaling."""

    __match_args__ = ('a', 'b', 'c')
    def __new__(cls, a: float, b: float, c: float) -> Self: ...
    @property
    def a(self) -> float: ...
    @property
    def b(self) -> float: ...
    @property
    def c(self) -> float: ...
    def __iter__(self) -> Iterator[float]: ...
    def __replace__(
        self, /, *, a: float = ..., b: float = ..., c: float = ...
    ) -> PgLine: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...

@final
class PgLineSegment:
    """A PostgreSQL lseg: ordered endpoints. Coincident points still represent a segment."""

    __match_args__ = ('start', 'end')
    def __new__(cls, start: _PointLike, end: _PointLike) -> Self: ...
    @property
    def start(self) -> PgPoint: ...
    @property
    def end(self) -> PgPoint: ...
    def __iter__(self) -> Iterator[PgPoint]: ...
    def __replace__(
        self, /, *, start: _PointLike = ..., end: _PointLike = ...
    ) -> PgLineSegment: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...

@final
class PgBox:
    """A PostgreSQL box: opposite corners, ordered independently on each axis with `NaN` above finite ordinates."""

    __match_args__ = ('lower', 'upper')
    def __new__(cls, lower: _PointLike, upper: _PointLike) -> Self: ...
    @property
    def lower(self) -> PgPoint: ...
    @property
    def upper(self) -> PgPoint: ...
    def __iter__(self) -> Iterator[PgPoint]: ...
    def __replace__(
        self, /, *, lower: _PointLike = ..., upper: _PointLike = ...
    ) -> PgBox: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...

@final
class PgPath(Sequence[PgPoint]):
    """A PostgreSQL path: an ordered point sequence. Closed does not imply a repeated endpoint.

    A sequence of its points; a slice is a `tuple` of points, since part of a closed path is not closed.
    """

    __match_args__ = ('points', 'closed')
    def __new__(cls, points: Iterable[_PointLike], *, closed: bool = False) -> Self: ...
    @property
    def points(self) -> tuple[PgPoint, ...]: ...
    @property
    def closed(self) -> bool: ...
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, index: SupportsIndex, /) -> PgPoint: ...
    @overload
    def __getitem__(self, index: slice, /) -> tuple[PgPoint, ...]: ...
    def __replace__(
        self, /, *, points: Iterable[_PointLike] = ..., closed: bool = ...
    ) -> PgPath: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...
    def index(
        self, value: Any, start: int | None = None, stop: int | None = None, /
    ) -> int: ...

@final
class PgPolygon(Sequence[PgPoint]):
    """A PostgreSQL polygon's stored vertices, not an OGC topology or a normalized ring.

    A sequence of its vertices; a slice is a `tuple` of points, not a polygon.
    """

    __match_args__ = ('points',)
    def __new__(cls, points: Iterable[_PointLike]) -> Self: ...
    @property
    def points(self) -> tuple[PgPoint, ...]: ...
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, index: SupportsIndex, /) -> PgPoint: ...
    @overload
    def __getitem__(self, index: slice, /) -> tuple[PgPoint, ...]: ...
    def __replace__(self, /, *, points: Iterable[_PointLike] = ...) -> PgPolygon: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...
    def index(
        self, value: Any, start: int | None = None, stop: int | None = None, /
    ) -> int: ...

@final
class PgCircle:
    """A PostgreSQL circle: center and nonnegative radius in the native coordinate units."""

    __match_args__ = ('center', 'radius')
    def __new__(cls, center: _PointLike, radius: float) -> Self: ...
    @property
    def center(self) -> PgPoint: ...
    @property
    def radius(self) -> float: ...
    def __replace__(
        self, /, *, center: _PointLike = ..., radius: float = ...
    ) -> PgCircle: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...

@final
class Vector(Sequence[float], Buffer):
    """An immutable pgvector `vector` of finite `float32` components.

    Supports the sequence and buffer protocols. Rejects non-finite values
    (at `float32` precision) and raw `bytes`/`bytearray` inputs.
    """

    def __new__(cls, values: Iterable[float] | Buffer) -> Self: ...
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, index: SupportsIndex, /) -> float: ...
    @overload
    def __getitem__(self, index: slice, /) -> Vector: ...
    if sys.version_info >= (3, 12):
        def __buffer__(self, flags: int, /) -> memoryview: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...
    def index(
        self, value: Any, start: int | None = None, stop: int | None = None, /
    ) -> int: ...

@final
class HalfVector(Sequence[float], Buffer):
    """An immutable pgvector `halfvec` of finite `float16` components.

    Supports the sequence and buffer protocols. Rejects non-finite values
    (at `float16` precision) and raw `bytes`/`bytearray` inputs.
    """

    def __new__(cls, values: Iterable[float] | Buffer) -> Self: ...
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, index: SupportsIndex, /) -> float: ...
    @overload
    def __getitem__(self, index: slice, /) -> HalfVector: ...
    if sys.version_info >= (3, 12):
        def __buffer__(self, flags: int, /) -> memoryview: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...
    def index(
        self, value: Any, start: int | None = None, stop: int | None = None, /
    ) -> int: ...

@final
class SparseVector:
    """An immutable pgvector `sparsevec`: sorted zero-based indices, finite nonzero `float32` components, and a positive dimension count."""

    @overload
    def __new__(
        cls, indices: Mapping[int, float], values: None = None, *, dimensions: int
    ) -> Self: ...
    @overload
    def __new__(
        cls,
        indices: Iterable[int] | Buffer,
        values: Iterable[float] | Buffer,
        *,
        dimensions: int,
    ) -> Self: ...
    @property
    def dimensions(self) -> int:
        """Total number of dimensions in the sparse vector."""
    @property
    def indices(self) -> memoryview:
        """Read-only `memoryview` of sorted zero-based `int32` indices."""
    @property
    def values(self) -> memoryview:
        """Read-only `memoryview` of finite nonzero `float32` components."""
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...

@final
class BitString(Sequence[bool]):
    """An immutable PostgreSQL `bit` or `varbit` value. Equality and hashing include the bit length."""

    @overload
    def __new__(cls, value: str, /) -> Self: ...
    @overload
    def __new__(cls, value: Buffer, /, *, bit_length: int | None = None) -> Self: ...
    @property
    def data(self) -> bytes:
        """Packed bytes, most-significant bit first, with unused trailing bits zeroed."""
    @property
    def bit_length(self) -> int:
        """Number of bits in the string."""
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, index: SupportsIndex, /) -> bool: ...
    @overload
    def __getitem__(self, index: slice, /) -> BitString: ...
    def __bytes__(self) -> bytes: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...
    def __getnewargs_ex__(self, /) -> tuple[tuple[Any, ...], dict[str, Any]]: ...
    def index(
        self, value: Any, start: int | None = None, stop: int | None = None, /
    ) -> int: ...

@final
class Interval:
    """A finite PostgreSQL interval of months, days, and microseconds, with no normalization between them."""

    __match_args__ = ('months', 'days', 'microseconds')
    def __new__(
        cls, *, months: int = 0, days: int = 0, microseconds: int = 0
    ) -> Self: ...
    @property
    def months(self) -> int: ...
    @property
    def days(self) -> int: ...
    @property
    def microseconds(self) -> int: ...
    def __replace__(
        self, /, *, months: int = ..., days: int = ..., microseconds: int = ...
    ) -> Interval: ...
    @staticmethod
    def from_timedelta(value: timedelta) -> Interval:
        """Construct from a `datetime.timedelta`, as a bound `timedelta` parameter is sent: elapsed
        microseconds with `months` and `days` zero. `to_timedelta()` converts back.

        Raises `OverflowError` beyond PostgreSQL's signed 64-bit microsecond field.
        """
    def to_timedelta(self) -> timedelta:
        """Convert to an elapsed duration, counting each day as 24 hours.

        Months have no fixed length, so an interval with `months != 0` raises `ValueError`.
        """
    def __getnewargs_ex__(self, /) -> tuple[tuple[Any, ...], dict[str, Any]]: ...

@final
class PgDate:
    """A finite PostgreSQL date, independent of Python's year limits."""

    __match_args__ = ('year', 'month', 'day')
    def __new__(cls, year: int, month: int, day: int) -> Self: ...
    @property
    def year(self) -> int: ...
    @property
    def month(self) -> int: ...
    @property
    def day(self) -> int: ...
    @staticmethod
    def from_date(value: date, /) -> PgDate:
        """Construct from a `datetime.date`. Rejects `datetime.datetime` with `TypeError` to avoid silent truncation."""
    def to_date(self) -> date:
        """Convert to a `datetime.date`. Raises `OverflowError` outside years 1-9999."""
    def __replace__(
        self, /, *, year: int = ..., month: int = ..., day: int = ...
    ) -> PgDate: ...

@final
class PgTime:
    """A PostgreSQL `time` or `timetz`: a clock reading, including `24:00:00`, with an optional UTC offset."""

    __match_args__ = ('hour', 'minute', 'second', 'microsecond')
    def __new__(
        cls,
        hour: int = 0,
        minute: int = 0,
        second: int = 0,
        microsecond: int = 0,
        *,
        utc_offset: timedelta | None = None,
    ) -> Self: ...
    @property
    def hour(self) -> int: ...
    @property
    def minute(self) -> int: ...
    @property
    def second(self) -> int: ...
    @property
    def microsecond(self) -> int: ...
    @property
    def utc_offset(self) -> timedelta | None: ...
    @staticmethod
    def from_time(value: time, /) -> PgTime:
        """Construct from a `datetime.time`. A fixed-offset `tzinfo` becomes `utc_offset`; a zone without a fixed offset raises `ValueError`."""
    def to_time(self) -> time:
        """Convert to a `datetime.time`. Raises `OverflowError` for `24:00:00`."""
    def __replace__(
        self,
        /,
        *,
        hour: int = ...,
        minute: int = ...,
        second: int = ...,
        microsecond: int = ...,
        utc_offset: timedelta | None = ...,
    ) -> PgTime: ...
    def __getnewargs_ex__(self, /) -> tuple[tuple[Any, ...], dict[str, Any]]: ...

@final
class PgTimestamp:
    """A finite PostgreSQL `timestamp` or `timestamptz` outside or inside Python's `datetime` range."""

    __match_args__ = ('date', 'time')
    def __new__(cls, date: PgDate, time: PgTime) -> Self: ...
    @property
    def date(self) -> PgDate: ...
    @property
    def time(self) -> PgTime: ...
    @staticmethod
    def from_datetime(value: datetime, /) -> PgTimestamp:
        """Construct from a `datetime.datetime`. Aware values are normalized to UTC; naive values stay naive."""
    def to_datetime(self) -> datetime:
        """Convert to a `datetime.datetime` (UTC-aware when zoned, naive otherwise). Raises `OverflowError` outside years 1-9999."""
    def __replace__(
        self, /, *, date: PgDate = ..., time: PgTime = ...
    ) -> PgTimestamp: ...

@final
class TypeIo:
    @property
    def binary_output(self) -> bool: ...
    @property
    def text_input(self) -> bool: ...
    @property
    def text_output(self) -> bool: ...
    @property
    def binary_input(self) -> bool: ...

@final
class Entry:
    @property
    def modifier(self) -> int: ...
    @property
    def value_modifier(self) -> int: ...
    @property
    def oid(self) -> int: ...
    @property
    def parts(self) -> tuple[str, str]: ...
    @property
    def temporary_alias(self) -> tuple[str, str] | None: ...
    @property
    def io(self) -> TypeIo: ...
    @property
    def kind(self) -> str: ...
    @property
    def spatial_type(self) -> tuple[str, str] | None: ...
    @property
    def element(self) -> ArrayElement | None: ...
    @property
    def record_oid(self) -> int | None: ...
    @property
    def range_child(self) -> tuple[int, bool] | None: ...
    @property
    def container_oid(self) -> int | None: ...
    @property
    def scalar_oid(self) -> int | None: ...
    def row_classes(self, exact: bool) -> list[type]: ...

@final
class RangeCodec:
    def __new__(
        cls,
        storage: Entry | None,
        range_type: type,
        multirange_type: type | None = None,
        convert: Callable[[object], object] | None = None,
        temporal_exact: bool = False,
        finalize: Callable[..., bytes] | None = None,
        binary: bool = True,
        limit: int | None = None,
    ) -> Self: ...
    def capture(self, value: object) -> tuple[object, ...]: ...
    def finish(self, plan: object, cells: tuple[object, ...]) -> bytes: ...
    def encode(self, value: object) -> bytes: ...
    def decode(self, payload: bytes) -> object: ...

@final
class RecordCodec:
    def __new__(
        cls,
        fields: Sequence[
            tuple[
                str,
                int,
                Entry | None,
                Callable[[object], object] | None,
                Callable[..., bytes] | None,
            ]
        ],
        factory: Callable[..., object] | None = None,
        extract: Callable[..., object] | None = None,
        binary: bool = True,
        temporal_exact: bool = False,
        limit: int | None = None,
        *,
        dataclass: type | None = None,
        checks: Sequence[ValueCheck | None] | None = None,
    ) -> Self: ...
    def capture(self, value: object) -> tuple[object, ...]: ...
    def finish(self, plan: object, cells: tuple[object, ...]) -> bytes: ...
    def encode(self, value: object) -> bytes: ...
    def decode(self, payload: bytes) -> object: ...

@final
class ArrayElement:
    def __new__(cls, _nonconstructible: Never, /) -> Self: ...
    @property
    def scalar_oid(self) -> int | None: ...
    @property
    def oid(self) -> int: ...
    def map_values(
        self,
        value: object,
        carrier: type,
        convert: Callable[[object], object],
        *,
        tuple_axes: bool = ...,
    ) -> object: ...
    @property
    def kind(self) -> str: ...
    @property
    def parts(self) -> tuple[str, str]: ...
    @property
    def temporary_alias(self) -> tuple[str, str] | None: ...
    @property
    def io(self) -> TypeIo: ...
    def encode_opaque(
        self, value: object, carrier: type, limit: int | None = None
    ) -> tuple[str | bytes, bool, bool]: ...
    def copy_opaque(
        self, value: object, carrier: type, limit: int | None = None
    ) -> bytes: ...
    @property
    def opaque_name(self) -> tuple[str, str] | None: ...
    def decode_text(
        self,
        payload: bytes,
        exact: bool,
        carrier: type,
        convert: Callable[..., object] | None = None,
        raw: bool = False,
        temporal_exact: bool = False,
        *,
        reject_null: bool = False,
    ) -> object: ...
    def wire_codec(
        self, limit: int | None = None, *, tuple_axes: bool | None = None
    ) -> ArrayCodec: ...
    def encode_text(
        self,
        value: object,
        convert: Callable[[object], bytes] | None = None,
        adapt: Callable[[object], object] | None = None,
        limit: int | None = None,
        *,
        tuple_axes: bool | None = None,
    ) -> tuple[str, bool]: ...
    def codec(self, limit: int | None = None) -> ArrayCodec | None: ...

@final
class ArrayCodec:
    def spatial_inputs(
        self, value: object, explicit: type
    ) -> tuple[bool, list[int]]: ...
    @property
    def json_elements(self) -> bool: ...
    def encode(
        self,
        value: object,
        convert: Callable[[object], bytes] | None = None,
        adapt: Callable[[object], object] | None = None,
    ) -> bytes: ...
    def encode_parameter(
        self,
        value: object,
        convert: Callable[[object], bytes] | None = None,
        adapt: Callable[[object], object] | None = None,
    ) -> bytes | None:
        """Encode in binary, or return None when an element is a non-text type's text form."""
    def decode(
        self,
        payload: bytes,
        exact: bool,
        carrier: type,
        convert: Callable[..., object] | None = None,
        temporal_exact: bool = False,
        *,
        reject_null: bool = False,
    ) -> object: ...

@final
class Description:
    def label_parameter(self, index: int, error: Exception) -> None: ...
    @property
    def signature_id(self) -> int: ...
    @property
    def groupable(self) -> bool: ...
    def direct_dml(self, sql: str) -> bool: ...
    @property
    def returns_rows(self) -> bool: ...
    def discovery(
        self, values: Sequence[object], carrier: type
    ) -> tuple[list[int], list[int]] | None: ...
    @property
    def names(self) -> list[str]: ...
    @property
    def columns(self) -> list[int]: ...
    def require_scalar(self) -> None: ...
    def row_classes(
        self, index: int, plan: WirePlan | None, exact: bool, json: Sequence[type]
    ) -> list[type]: ...
    @property
    def column_modifiers(self) -> list[int]: ...
    @property
    def params(self) -> list[int]: ...
    @property
    def unknown(self) -> list[int]: ...
    @property
    def builtin_array_dependencies(self) -> bool: ...

_Decoders: TypeAlias = Sequence[Callable[[object], object] | None]

_ValueRule: TypeAlias = tuple[
    bool,
    bool,
    str,
    Sequence[type],
    Sequence[tuple[type, str, object, tuple[object, ...] | None]],
]

@final
class ValueCheck:
    def __new__(cls, label: str, column: _ValueRule | None) -> Self: ...

@final
class RowChecks:
    def __new__(
        cls,
        required: Sequence[tuple[int, str]],
        outputs: Sequence[_ValueRule | None],
        keys: Sequence[str] | None = None,
    ) -> Self: ...

@final
class Projection:
    def __new__(
        cls,
        description: Description,
        factory: Callable[..., object] | None,
        scalar: bool,
        decoders: _Decoders | None,
        json: Callable[..., object],
        temporal_exact: bool,
        checks: RowChecks | None = None,
    ) -> Self: ...

_R = TypeVar('_R')

@final
class Continuation:
    @property
    def awaitable(self) -> Awaitable[Any]: ...

@final
class PreparedStatement(Generic[_R]):
    """A fixed-signature PostgreSQL query owned by its `prepare()` context and physical session."""

    def __new__(cls, _nonconstructible: Never, /) -> Self: ...
    async def fetch_one(
        self,
        params: Bindings | None = None,
        *,
        timeout: float | InheritType | None = ...,
    ) -> _R:
        """Return exactly one row, or raise `CardinalityError` after command completion."""
    async def fetch_optional(
        self,
        params: Bindings | None = None,
        *,
        timeout: float | InheritType | None = ...,
    ) -> _R | None:
        """Return one row or `None`; multiple rows raise `CardinalityError`.

        When prepared with a nullable scalar selector, `None` can also mean
        a row whose column decoded to `None`. Use `fetch_one` if the row is
        required, or prepare with a row shape that keeps the value in its row.
        """
    async def fetch_all(
        self,
        params: Bindings | None = None,
        *,
        timeout: float | InheritType | None = ...,
    ) -> list[_R]:
        """Return all rows in order using the prepared projection."""
    async def execute(
        self,
        params: Bindings | None = None,
        *,
        timeout: float | InheritType | None = ...,
    ) -> Command:
        """Execute once and return the command tag, discarding result rows."""
    async def _exchange(
        self, backend: SessionHandle, name: str, params: Bindings | None
    ) -> Any: ...
    def _check_open(self) -> None: ...
    def _close(self) -> None: ...
    @classmethod
    def __class_getitem__(cls, key: Any) -> Any: ...

def prepared_statement(
    backend: SessionHandle,
    desc: Description,
    slots: BatchSlots,
    projection: Projection,
    scope: object,
    carrier: type,
    builtin: bool,
) -> PreparedStatement[Any]: ...

@final
class RowBatch:
    def __new__(cls, _nonconstructible: Never, /) -> Self: ...
    def project_one(
        self,
        description: Description,
        factory: Callable[..., object] | None,
        scalar: bool,
        json: Callable[..., object],
        temporal_exact: bool,
        required: bool,
        checks: RowChecks | None,
    ) -> Any: ...
    def single(self, plan: Projection, required: bool) -> Any: ...
    def __len__(self) -> int: ...
    def extend(self, plan: Projection, result: list[Any]) -> bool: ...
    def take_one(self, plan: Projection) -> Any: ...

def null_column(field: object, length: int) -> tuple[Any, Any]: ...

@final
class WirePlan:
    def __new__(
        cls,
        spatial: dict[int, str],
        opaque: dict[int, tuple[str, str]],
        raw_inputs: dict[int, bool],
        arrays: dict[int, ArrayElement],
        raw_outputs: dict[int, bool],
        scalars: dict[int, Entry],
        array_nulls: bool,
    ) -> Self: ...

@final
class RecordTypes:
    def __new__(
        cls,
        roots: list[int],
        entries: dict[int, Entry],
        layouts: dict[int, list[tuple[str, int, int]]],
    ) -> Self: ...

@final
class ArrowLayout:
    def __new__(
        cls,
        desc: Description,
        plan: WirePlan | None = None,
        records: RecordTypes | None = None,
        temporal_exact: bool = False,
    ) -> Self: ...
    def with_storage(self, requested: object) -> ArrowLayout: ...
    def __arrow_c_schema__(self) -> Any: ...

@final
class _ArrowBatch:
    def __arrow_c_array__(self, requested_schema: object = None) -> tuple[Any, Any]: ...

@final
class ArrowPortal:
    def __new__(cls, _nonconstructible: Never, /) -> Self: ...
    async def read(self) -> _ArrowBatch | None: ...
    async def close(self) -> None: ...

@final
class Portal:
    def __new__(cls, _nonconstructible: Never, /) -> Self: ...
    async def read(self) -> RowBatch | None: ...
    async def close(self) -> None: ...

@final
class Notification:
    """A committed notification as delivered by PostgreSQL. The PID identifies the sending backend."""

    __match_args__ = ('channel', 'payload', 'pid')
    def __new__(cls, channel: str, payload: str, pid: int) -> Self: ...
    @property
    def channel(self) -> str: ...
    @property
    def payload(self) -> str: ...
    @property
    def pid(self) -> int: ...
    def __copy__(self, /) -> Self: ...
    def __deepcopy__(self, /, _memo: Any) -> Self: ...

@final
class Subscription:
    async def read(self) -> Notification: ...
    async def close(self) -> None: ...

@final
class CopyOutput:
    async def read(self) -> bytes | None: ...
    async def close(self) -> None: ...

@final
class CopyTarget:
    def __new__(cls, parts: Sequence[str], columns: Sequence[str]) -> Self: ...
    @property
    def describe_sql(self) -> str: ...
    @property
    def copy_sql(self) -> str: ...
    def indices(self, names: Sequence[str]) -> list[int]: ...

@final
class EncodedBatch: ...

@final
class RowEncoder:
    def __new__(
        cls,
        columns: Sequence[
            tuple[
                str,
                Entry,
                object,
                Callable[[object], object] | None,
                Callable[[object], bytes] | None,
            ]
        ],
        carrier: type,
        max_value_bytes: int | None,
    ) -> Self: ...
    def push(self, row: object) -> bool: ...
    def next_block(self, source: Iterator[object]) -> EncodedBatch | None: ...
    def take(self) -> EncodedBatch | None: ...

@final
class CopyEncoder:
    def __new__(
        cls,
        target: CopyTarget,
        oids: Sequence[int],
        records: RecordTypes | None = None,
        max_value_bytes: int | None = None,
    ) -> Self: ...
    def check_schema(self, schema: object) -> None: ...
    def encode(
        self, schema: object, array: object, row_offset: int
    ) -> EncodedBatch: ...

@final
class CopyInput:
    async def write_batch(self, batch: EncodedBatch) -> None: ...
    async def write(self, data: bytes) -> None: ...
    async def finish(self, abort: bool) -> str: ...

@final
class Completion:
    def __new__(cls, *, savepoint: bool = False) -> Self: ...
    @property
    def outcome(self) -> Literal['committed', 'rolled_back', 'released'] | None: ...

@final
class PoolSlot:
    def release(self) -> None: ...

@final
class PoolGate:
    def __new__(cls, size: int, limit: int) -> Self: ...
    @property
    def waiters(self) -> int: ...
    def try_acquire(self) -> PoolSlot | None: ...
    async def acquire(self) -> PoolSlot: ...
    def close(self) -> None: ...

@final
class LiteralTargets: ...

@final
class PackedGroup: ...

async def pack_group(
    description: Description,
    slots: BatchSlots,
    sets: Sequence[object],
    start: int,
    max_value_bytes: int | None,
    first: list[object] | None = None,
) -> PackedGroup | None: ...
def row_count(tag: str) -> int | None: ...
def sql_summary(sql: str, static_target: bool) -> tuple[str | None, str | None]: ...
def registered_object(oid: int) -> bool: ...

@final
class Origins: ...

@final
class BatchSlots:
    @property
    def parameterized(self) -> bool: ...
    def bind(self, bundle: object) -> list[object]: ...

@final
class LiteralChecks: ...

@final
class Deferred:
    def inputs(self, targets: LiteralTargets) -> list[Entry]: ...
    def render(
        self,
        targets: LiteralTargets,
        encoders: dict[int, Callable[[object], tuple[str, bool]]] | None = None,
        transforms: dict[int, Callable[[object], object]] | None = None,
    ) -> tuple[str, LiteralChecks]: ...

@final
class CredentialReply:
    @property
    def abandoned(self) -> bool: ...
    def complete(self, value: bytes | None) -> None: ...
    def failed(self, cause: BaseException) -> None: ...
    def cancelled(self) -> None: ...

@final
class Tls:
    def __new__(
        cls,
        mode: str,
        roots: Path | None,
        identity: tuple[Path, Path] | None,
        password: bytes | None,
        require_client: bool,
        direct: bool,
        sni: bool,
        version: str | None,
        crl: Path | None,
    ) -> Self: ...

@final
class Parameters:
    def __new__(
        cls,
        user: str,
        database: str,
        app: str,
        options: str,
        encoding: str,
        settings: dict[str, str],
        protocol: tuple[int, int],
    ) -> Self: ...

@final
class TcpOptions:
    def __new__(
        cls, enabled: bool, idle: int, interval: int, count: int, user_timeout: int
    ) -> Self: ...

@final
class Route:
    def __new__(
        cls,
        endpoints: Sequence[tuple[str, str | None, int]],
        attrs: str,
        random: bool,
        connect_timeout: float | None,
        tcp: TcpOptions,
    ) -> Self: ...

@final
class SessionHandle:
    @property
    def metadata_generation(self) -> int: ...
    async def execute_group(self, group: PackedGroup) -> tuple[int, int]: ...
    async def literal_types(self, literal: Deferred) -> LiteralTargets: ...
    def invalidate_types(self) -> None: ...
    async def describe_records(
        self, oids: list[int]
    ) -> dict[int, list[tuple[str, int, int]]]: ...
    async def describe_types(self, oids: list[int]) -> list[Entry]: ...
    @staticmethod
    def start(
        route: Route,
        tls: Tls | None,
        parameters: Parameters,
        cleanup: float,
        auth: AuthOptions,
        mode: str,
        provider: tuple[object | None, object | None, object | None] | None = None,
        max_value_bytes: int | None = None,
        metered: bool = False,
        auto_prepare: bool | None = None,
    ) -> SessionHandle: ...
    def bind_text(
        self,
        sql: str,
        params: object,
        query: type,
        identifier: type,
        literal_atom: type,
        template: type | None,
        captured: bool,
        adapt_literals: bool,
        /,
    ) -> tuple[str | Deferred, list[object], Origins | None]: ...
    def batch_text(
        self,
        sql: str,
        params: object,
        query: type,
        identifier: type,
        literal_atom: type,
        template: type | None,
        captured: bool,
        adapt_literals: bool,
    ) -> tuple[str | Deferred, BatchSlots, Origins | None]: ...
    async def ready(self) -> None: ...
    async def reset(self) -> None: ...
    async def execute(
        self,
        sql: str,
        receipt: Completion | None = None,
        reset_after: bool = False,
    ) -> str: ...
    async def prepare(
        self,
        sql: str,
        named: bool,
        checks: LiteralChecks | None,
        origins: Origins | None,
    ) -> Description: ...
    async def close_prepared(self, desc: Description) -> None: ...
    async def fetch_described(
        self,
        sql: str,
        values: list[object],
        named: bool,
        scalar: bool,
        singular: bool,
        origins: Origins | None,
        auto: bool | None,
        reset_after: bool,
        check: dict[int, RowChecks | None] | None,
        /,
    ) -> tuple[Description, tuple[str, RowBatch] | None, RowChecks | None]: ...
    async def describe(
        self,
        sql: str,
        named: bool,
        collect: bool | None,
        checks: LiteralChecks | None = None,
        origins: Origins | None = None,
        auto: bool | None = None,
        *,
        batch: bool = False,
    ) -> Description: ...
    async def listen(
        self, channels: set[str], start: str, finish: str | None, budget: int
    ) -> Subscription: ...
    async def copy_out(self, sql: str, checks: LiteralChecks | None) -> CopyOutput: ...
    async def copy_in(self, sql: str, checks: LiteralChecks | None) -> CopyInput: ...
    async def catalog(
        self, sql: str, params: Sequence[str] = ...
    ) -> list[list[str | None]]: ...
    async def stream_arrow(
        self,
        description: Description,
        params: Sequence[object],
        plan: WirePlan | None,
        count: int,
        layout: ArrowLayout,
    ) -> ArrowPortal: ...
    async def stream(
        self,
        description: Description,
        params: Sequence[object],
        plan: WirePlan | None,
        count: int,
    ) -> Portal: ...
    async def fetch(
        self,
        description: Description,
        params: Sequence[object],
        plan: WirePlan | None,
        singular: bool,
        discard: bool = False,
        reset_after: bool = False,
    ) -> tuple[str, RowBatch]: ...
    @property
    def in_transaction(self) -> bool: ...
    @property
    def transaction_failed(self) -> bool: ...
    @property
    def transaction_writes(self) -> bool: ...
    def watch_transaction(self) -> None: ...
    @property
    def transaction_end(
        self,
    ) -> Literal['committed', 'rolled_back', 'unknown'] | None: ...
    def begin_batch(self) -> None: ...
    @staticmethod
    def metric_instruments() -> list[tuple[str, str, str, str]]: ...
    def take_counters(self) -> list[tuple[str, str, int]]: ...
    def take_notices(
        self,
    ) -> tuple[list[tuple[str, str, str, str | None, str | None]], int] | None: ...
    def begin_operation(self) -> None: ...
    @property
    def possibly_sent(self) -> bool: ...
    @property
    def retiring(self) -> bool: ...
    @property
    def resetting(self) -> bool: ...
    def take_reset_queued(self) -> bool: ...
    def retire(self) -> None: ...
    async def settle(self) -> bool: ...
    async def closed(self) -> None: ...

@final
class EwkbGeometry(Buffer):
    """A PostGIS `geometry` value as stored, in extended well-known binary (EWKB).

    Results use this carrier for `geometry` columns under
    `Decoding(geometry='exact')`, and it binds only to `geometry`
    parameters and columns. Reading or binding it needs neither gometry nor
    access to `spatial_ref_sys`. Construction checks the binary structure but
    does not interpret coordinates. Values compare and hash by their bytes,
    pickle, and export a read-only buffer.

    Every PostGIS geometry kind is accepted, including curves and polyhedral
    surfaces.
    """

    def __new__(
        cls,
        wkb: Buffer | EwkbGeometry | EwkbGeography,
        /,
        *,
        srid: int | None = None,
    ) -> Self:
        """Construct a PostGIS `geometry` carrier from EWKB or ISO WKB bytes.

        Args:
            wkb: EWKB or ISO WKB bytes, any byte buffer, or another carrier.
            srid: SRID to record when `wkb` has none or has SRID 0.

        Raises:
            ValueError: The bytes are not a well-formed PostGIS value, nested
                parts carry different SRIDs, or `srid` conflicts with a nonzero
                SRID already in `wkb`.
        """
    @property
    def ewkb(self) -> bytes:
        """The EWKB bytes, including the SRID when it is nonzero."""
    @property
    def srid(self) -> int:
        """The database SRID, or 0 when unspecified. Not necessarily an EPSG code."""
    @property
    def geometry_type(self) -> str:
        """The PostGIS shape kind, such as `'Point'` or `'CircularString'`."""
    @property
    def has_z(self) -> bool:
        """Whether coordinates carry a Z ordinate."""
    @property
    def has_m(self) -> bool:
        """Whether coordinates carry an M ordinate."""
    if sys.version_info >= (3, 12):
        def __buffer__(self, flags: int, /) -> memoryview: ...

@final
class EwkbGeography(Buffer):
    """A PostGIS `geography` value as stored, in extended well-known binary (EWKB).

    Results use this carrier for `geography` columns under
    `Decoding(geometry='exact')`, and it binds only to `geography`
    parameters and columns. Reading or binding it needs neither gometry nor
    access to `spatial_ref_sys`. Construction checks the binary structure but
    does not interpret coordinates. Values compare and hash by their bytes,
    pickle, and export a read-only buffer.

    Kinds that PostGIS geography does not support, such as curves, are
    rejected.
    """

    def __new__(
        cls,
        wkb: Buffer | EwkbGeometry | EwkbGeography,
        /,
        *,
        srid: int | None = None,
    ) -> Self:
        """Construct a PostGIS `geography` carrier from EWKB or ISO WKB bytes.

        Args:
            wkb: EWKB or ISO WKB bytes, any byte buffer, or another carrier.
            srid: SRID to record when `wkb` has none or has SRID 0.

        Raises:
            ValueError: The bytes are not a well-formed PostGIS value, nested
                parts carry different SRIDs, or `srid` conflicts with a nonzero
                SRID already in `wkb`.
        """
    @property
    def ewkb(self) -> bytes:
        """The EWKB bytes, including the SRID when it is nonzero."""
    @property
    def srid(self) -> int:
        """The database SRID, or 0 when unspecified. Not necessarily an EPSG code."""
    @property
    def geometry_type(self) -> str:
        """The PostGIS shape kind, such as `'Point'` or `'MultiPolygon'`."""
    @property
    def has_z(self) -> bool:
        """Whether coordinates carry a Z ordinate."""
    @property
    def has_m(self) -> bool:
        """Whether coordinates carry an M ordinate."""
    if sys.version_info >= (3, 12):
        def __buffer__(self, flags: int, /) -> memoryview: ...
