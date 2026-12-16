"""Lossless admission of optional feature column and scalar providers."""

from __future__ import annotations

import sys
from contextlib import closing
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import numpy as np

from gometry._lib import (
    ArrowValue,
    CellArray,
    Geometry,
    GeometryArray,
    GeometryError,
    H3EdgeArray,
    H3VertexArray,
    _arrow_stream_reader,
    _ArrowColumn,
    _ArrowColumnBuilder,
    _snapshot_arrow_column,
)

if TYPE_CHECKING:
    from collections.abc import Iterable


def temporal_as_py(
    kind: str, value: int, zone: str | None, unit: str
) -> date | datetime | timedelta | time:
    """Convert an Arrow temporal value only when Python can represent it exactly."""
    try:
        return _temporal_value(kind, value, zone, unit)
    except GeometryError:
        raise
    except (OverflowError, ValueError, ZoneInfoNotFoundError) as error:
        raise GeometryError(
            f'{kind} value cannot be represented exactly in Python: {error}'
        ) from error


def _temporal_value(
    kind: str, value: int, zone: str | None, unit: str
) -> date | datetime | timedelta | time:
    if kind == 'date32':
        return date(1970, 1, 1) + timedelta(days=value)
    if kind == 'date64':
        days, remainder = divmod(value, 86_400_000)
        if remainder:
            raise GeometryError('date value is not an exact number of days')
        return date(1970, 1, 1) + timedelta(days=days)
    if unit == 'ns':
        microseconds, remainder = divmod(value, 1000)
    else:
        microseconds = value * {'s': 1_000_000, 'ms': 1000, 'us': 1}[unit]
        remainder = 0
    if remainder:
        raise GeometryError('nanosecond value cannot be represented exactly in Python')
    if kind == 'duration':
        return timedelta(microseconds=microseconds)
    if kind == 'time':
        seconds, micros = divmod(microseconds, 1_000_000)
        hours, seconds = divmod(seconds, 3600)
        minutes, seconds = divmod(seconds, 60)
        return time(hours, minutes, seconds, micros)
    origin = datetime(1970, 1, 1)  # ruff: ignore[call-datetime-without-tzinfo] — Arrow timestamps may be timezone-free.
    if zone is None:
        return origin + timedelta(microseconds=microseconds)
    if zone.startswith(('+', '-')):
        target = datetime.fromisoformat(f'2000-01-01T00:00:00{zone}').tzinfo
    else:
        target = ZoneInfo(zone)
    return (
        origin.replace(tzinfo=UTC) + timedelta(microseconds=microseconds)
    ).astimezone(target)


def check_arrow_type(value: Any, path: str) -> None:
    """Check a PyArrow field, dtype or value before losing its child names."""
    pa = sys.modules.get('pyarrow')
    # A C-only provider's actual declaration is the C schema. It need not
    # expose a Python type at all, even if PyArrow happens to be loaded.
    if pa is None or not issubclass(
        type(value), (pa.Array, pa.ChunkedArray, pa.Scalar, pa.Field, pa.DataType)
    ):
        return
    data_type = value if isinstance(value, pa.DataType) else value.type
    _check_arrow_dtype(pa, data_type, path)


def _check_arrow_dtype(pa: Any, data_type: Any, path: str) -> None:
    if isinstance(data_type, pa.BaseExtensionType):
        raise TypeError(f'{path}: unsupported Arrow extension value')
    if pa.types.is_dictionary(data_type):
        _check_arrow_dtype(pa, data_type.value_type, path)
    for index in range(data_type.num_fields):
        field = data_type.field(index)
        # ArrowSchema.name is NUL-terminated. Only the enclosing column's
        # name travels separately from the C schema in a feature snapshot.
        if '\0' in field.name:
            raise TypeError(f'{path}: nested Arrow field name contains NUL')
        _check_arrow_dtype(pa, field.type, path)


def column_value(scalar: Any) -> Any:
    """Expose a typed column scalar using the common feature value model."""
    if scalar is None or isinstance(scalar, Geometry):
        return scalar
    if isinstance(scalar, np.generic):
        normalized, _ = normalize_scalar(scalar, 'column')
        return normalized
    return scalar


def pandas_missing(value: Any) -> bool:
    """Recognize only pandas' missing singletons, never an actual float NaN."""
    pd = sys.modules.get('pandas')
    return pd is not None and (value is pd.NA or value is pd.NaT)


def check_timezone(zone: object, path: str) -> None:
    """Only retain immutable standard timezones in a feature snapshot."""
    if zone is not None and type(zone) not in (timezone, ZoneInfo):
        raise TypeError(f'{path}: unsupported timezone; convert it explicitly')


def fractional_offset(zone: object) -> bool:
    """Pandas and Polars can truncate fixed offsets to whole seconds."""
    return isinstance(zone, timezone) and zone.utcoffset(None).microseconds != 0


def nullable_numpy_column(values: np.ma.MaskedArray) -> Iterable[Any]:
    """Keep masked cells out of snapshots; retain the dense path when no mask is set."""
    if values.ndim != 1:
        raise GeometryError('masked feature columns must be one-dimensional')
    mask = np.ma.getmask(values)
    if not isinstance(mask, np.ndarray) or not mask.any():
        return values.data
    if values.dtype.kind in 'Mm':
        # A temporal array already has a missing sentinel. Keep its unit
        # even if no value survives selection.
        temporal = values.data.copy()
        temporal[mask] = 'NaT'
        return temporal
    # Numeric scalars box in bulk; never visit masked payloads through Python's
    # scalar-normalization protocol. Other dtypes retain their lossless adapters.
    if (
        type(values) is np.ma.MaskedArray
        and values.dtype.kind in 'biuf'
        and values.dtype.itemsize <= 8
    ):
        return values.tolist()
    return (
        None if missing else value
        for value, missing in zip(values.data, mask, strict=True)
    )


def _categorical_labels(array: Any) -> Any:
    """Gather pandas labels in their own storage before inspecting the column."""
    codes = array.codes
    labels = array.categories
    if not isinstance(labels.dtype, np.dtype) or labels.dtype.kind in 'Mm':
        # Extension arrays and temporal dtypes have their own null storage.
        # In particular, a valid Arrow duration can have NumPy's NaT bits.
        return labels.array.take(codes, allow_fill=True)
    # Filling -1 with NaN promotes integer labels *before* pandas casts
    # the result to object. Gather only present labels in their own dtype.
    present = codes != -1
    if present.all():
        return array.to_numpy()
    result = np.full(len(codes), None, dtype=object)
    result[present] = labels.take(codes[present]).to_numpy(dtype=object)
    return result


def pandas_storage(values: Any) -> Any:
    """Return the positional array for a pandas column, or None for other inputs."""
    pd = sys.modules.get('pandas')
    if pd is None:
        return None
    if isinstance(values, (pd.Series, pd.Index)):
        values = values.array
    if isinstance(values, pd.Categorical):
        return _categorical_labels(values)
    return values if isinstance(values, pd.api.extensions.ExtensionArray) else None


def polars_storage(
    values: Any, *, ids: bool = False
) -> _ArrowColumn | list[Any] | None:
    """Snapshot a Polars column without rounding temporal leaves to microseconds."""
    pl = sys.modules.get('polars')
    if pl is None or not issubclass(type(values), getattr(pl, 'Series', ())):
        return None
    # Inspect the complete type before choosing Python storage: an ordinary
    # Struct can contain both a non-Arrow field and nanosecond timestamps.
    leaves: set[Any] = set()

    def arrow_type(dtype: Any) -> Any:
        if isinstance(dtype, pl.Struct):
            return pl.Struct({f.name: arrow_type(f.dtype) for f in dtype.fields})
        if isinstance(dtype, pl.List):
            return pl.List(arrow_type(dtype.inner))
        if isinstance(dtype, pl.Array):
            return pl.Array(arrow_type(dtype.inner), dtype.size)
        leaves.add(dtype.base_type())
        # Parquet writers (including the map renderer) cannot consume
        # dictionaries of string views. Polars also exports an extra buffer
        # for Null. Keep the enclosing list or struct with nullable text leaves.
        return pl.String if dtype in (pl.Null, pl.Categorical, pl.Enum) else dtype

    source = values.dtype
    target = arrow_type(source)
    # Object exports process-local pointers and 128-bit integers use private
    # formats. Never unbox a temporal sibling: it can lose range and precision.
    if source == pl.Null or leaves & {pl.Object, pl.Int128, pl.UInt128}:
        if any(leaf.is_temporal() for leaf in leaves):
            raise TypeError(
                'pass Polars temporal and Object or 128-bit integer fields as separate columns'
            )
        return values.to_list()
    if target != source:
        values = values.cast(target)
    # The table reader accepts a stream of batches. Wrap even a Struct in a
    # one-field frame so it stays one property, not a batch of its children.
    with closing(_arrow_stream_reader(values.to_frame())) as reader:
        builder = reader.schema._column_builder(0, None if ids else values.name)
        for batch in reader:
            builder.push(batch.column(0))
        return builder.finish()


def feature_column(values: Any, name: str | None, rows: int) -> Any:
    """Read declared storage once, before conversion can discard type or validity."""
    path = 'ids' if name is None else f'columns.{name}'
    if isinstance(values, _ArrowColumn):
        if name is None:
            values._validate_ids()
        return values
    if isinstance(values, np.ma.MaskedArray):
        return nullable_numpy_column(values)
    # Native scalars and cell arrays also export Arrow for interchange, not
    # as a substitute for their Python value semantics here.
    if isinstance(
        values,
        (
            np.ndarray,
            GeometryArray,
            Geometry,
            ArrowValue,
            CellArray,
            H3EdgeArray,
            H3VertexArray,
        ),
    ):
        return values
    if (column := polars_storage(values, ids=name is None)) is not None:
        return column
    array = pandas_storage(values)
    if isinstance(array, np.ndarray):
        return array
    # This also returns an ArrowDtype column's original export: a second
    # export need not contain the same rows, and NumPy can coerce nested IDs.
    try:
        storage = GeometryArray._feature_column_storage(
            values if array is None else array
        )
    except TypeError as exc:
        raise TypeError(f'{path}: {exc}') from exc
    if isinstance(storage, GeometryArray):
        return storage
    if storage is not None:
        values = storage
    elif array is not None:
        return pandas_values(array, path)
    # Table and struct exports share the same Arrow layout. Require callers
    # with a frame, table or record batch reader to select a column first.
    cls = type(values)
    if (hasattr(cls, 'columns') or hasattr(cls, 'read_next_batch')) and (
        hasattr(cls, '__arrow_c_stream__') or hasattr(cls, '__arrow_c_array__')
    ):
        raise TypeError(f'{path}: select a single column from the table')
    pa = sys.modules.get('pyarrow')
    if pa is not None and issubclass(cls, pa.ChunkedArray):
        if len(values) != rows:
            raise GeometryError(
                f'{path} length {len(values)} does not match geometries length {rows}'
            )
        builder = _ArrowColumnBuilder(values.type, name)
        builder.push(values)
        return builder.finish()
    column = _snapshot_arrow_column(values, rows, name)
    return values if column is None else column


def pandas_values(array: Any, path: str) -> np.ndarray:
    """Convert a pandas array without mistaking dense NaN for a null mask."""
    import pandas as pd

    dtype = array.dtype
    # StringArray subclasses this wrapper, but its NaN is a missing label.
    if isinstance(dtype, np.dtype) or type(array) is pd.arrays.NumpyExtensionArray:
        return array.to_numpy()
    if isinstance(dtype, pd.DatetimeTZDtype):
        check_timezone(dtype.tz, path)
        if fractional_offset(dtype.tz):
            raise TypeError(f'{path}: unsupported fractional timezone offset')
        try:
            # to_pydatetime alone silently drops sub-microsecond data.
            return array.as_unit('us', round_ok=False).to_pydatetime()
        except (ValueError, OverflowError) as error:
            raise TypeError(
                f'{path}: cannot represent timestamps exactly as Python '
                'datetimes; use Features.from_columns with a typed Arrow array'
            ) from error
    if array.isna().any():
        return array.to_numpy(dtype=object, na_value=None)
    return array.to_numpy()


def arrow_properties(value: Any, path: str) -> dict[str, Any] | None:
    """Keep top-level names and typed children until the native mapping snapshot."""
    pa = sys.modules['pyarrow']
    if not value.is_valid:
        return None
    if isinstance(value, pa.StructScalar):
        pairs = value.items()  # Positional, unlike value[key] with repeated fields.
    elif isinstance(value, pa.MapScalar):
        # Iterating the scalar converts both sides to Python, including timestamps.
        pairs = zip(value.keys(), value.values.field(1), strict=True)
    else:
        raise TypeError(f'{path}: properties must be a mapping or None')
    result: dict[str, Any] = {}
    for key, child in pairs:
        if not isinstance(key, str):
            raise TypeError(f'{path}: property keys must be strings')
        if key in result:
            raise GeometryError(f'{path}: duplicate property key')
        result[key] = child
    return result


def normalize_scalar(value: Any, path: str) -> tuple[Any, bool]:
    """Admit non-builtin scalar providers; container traversal stays native."""
    if isinstance(value, ArrowValue):
        return value, True
    if isinstance(value, np.generic):
        if isinstance(value, (np.datetime64, np.timedelta64)):
            # Keep typed column storage (and its unit) intact, but expose a
            # missing instant or duration just like an Arrow or pandas null.
            return (None, False) if np.isnat(value) else (value, True)
        normalized = np.generic.item(value)
        if isinstance(normalized, np.generic):
            return value, True
        return normalized, False
    if type(value) in (date, timedelta) or isinstance(value, Geometry):
        return value, True
    if type(value) in (datetime, time):
        check_timezone(value.tzinfo, path)
        return value, True
    if type(value) is Decimal:
        return value, True
    pa = sys.modules.get('pyarrow')
    if pandas_missing(value):
        return None, False
    if pa is not None and isinstance(value, pa.Scalar):
        check_arrow_type(value, path)
        if not value.is_valid:
            return None, True
        from gometry._lib import _snapshot_arrow_array

        # Repeat consumes the typed scalar directly. Rebuilding a Python
        # sequence can recode its dictionary or reject a nested union.
        return _snapshot_arrow_array(pa.repeat(value, 1))[0], True
    raise TypeError(f'{path}: unsupported property value {type(value).__name__}')
