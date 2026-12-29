"""Lossless inference for feature property columns at dataframe and Arrow export."""

from __future__ import annotations

import sys
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from itertools import pairwise
from typing import Any, Literal, NamedTuple

import numpy as np

from gometry._feature_values import (
    check_timezone,
    fractional_offset,
    nullable_numpy_column,
    pandas_storage,
    pandas_values,
    polars_storage,
)
from gometry._lib import (
    _FEATURE_PROPERTY_FLAGS,
    ArrowValue,
    _ArrowColumn,
    _feature_property_flags,
    _snapshot_feature_column,
)

(
    _HAS_NULL,
    _HAS_INT,
    _HAS_FLOAT,
    _HAS_BOOL,
    _HAS_NESTED,
    _HAS_SPECIAL,
    _HAS_WIDE_INT,
    _HAS_INEXACT_INT,
    _HAS_TEXT,
    _HAS_BYTES,
) = _FEATURE_PROPERTY_FLAGS


class ExportColumn(NamedTuple):
    """A snapshotted Python column and the native type facts over its live rows."""

    values: tuple[Any, ...]
    flags: int


_I64_MIN = -(1 << 63)
_I64_MAX = (1 << 63) - 1
_U64_MAX = (1 << 64) - 1
_TEMPORAL_UNITS = {'s', 'ms', 'us', 'ns'}


def _temporal_bounds(values: np.ndarray) -> tuple[int, int]:
    if not values.size:
        return 0, 0
    # fmin/fmax ignore NaT unless the entire operand is NaT.
    low = np.fmin.reduce(values)
    high = np.fmax.reduce(values)
    if np.isnat(low):
        return 0, 0
    return int(low.astype('i8')), int(high.astype('i8'))


def _check_temporal_scale(values: np.ndarray, unit: str, scale: int) -> None:
    low, high = _temporal_bounds(values)
    # The minimum int64 bit pattern encodes NaT, not a temporal value.
    if low * scale <= _I64_MIN or high * scale > _I64_MAX:
        raise OverflowError(f'temporal values do not fit in {unit!r} units')


def _temporal_unit(values: np.ndarray, unit: str, scale: int) -> np.ndarray:
    _check_temporal_scale(values, unit, scale)
    return values.astype(f'{values.dtype.kind}8[{unit}]', copy=False)


def arrow_endian(values: np.ndarray) -> np.ndarray:
    if not values.dtype.isnative:
        return values.astype(values.dtype.newbyteorder('='), copy=False)
    return values


_NULL = type(None)
_INT_TYPES = {int, _NULL}
_NESTED_TYPES = {tuple, list, dict}
_NUMPY_TEMPORAL_TYPES = {np.datetime64, np.timedelta64}
_COMMON_TYPES = {int, float, str, bytes, bool, _NULL}


def _scalar_kind(kind: type) -> type:
    # Direct attributes can contain scalar subclasses. Classify them like
    # Features without unboxing typed scalars (including Arrow timestamps).
    if kind is np.bool_:
        return bool
    for family in (str, bytes, datetime, date, time, timedelta):
        if issubclass(kind, family):
            return family
    return kind


class _Inference:
    """Classify once; inspect values only when the observed types need it."""

    def __init__(self, values: list[Any] | tuple[Any, ...]) -> None:
        kinds = set(map(type, values))
        self.temporal: np.dtype | None = None
        self.mixed_temporal = self.null_temporal = False
        if kinds & _NUMPY_TEMPORAL_TYPES:
            null_dtype: np.dtype | None = None
            for value in values:
                if type(value) not in _NUMPY_TEMPORAL_TYPES:
                    continue
                if np.isnat(value):
                    null_dtype = value.dtype
                elif self.temporal is None:
                    self.temporal = value.dtype
                elif self.temporal != value.dtype:
                    self.mixed_temporal = True
            other = kinds - _NUMPY_TEMPORAL_TYPES - {_NULL}
            if self.temporal is None and not other:
                self.temporal = null_dtype
            self.null_temporal = null_dtype is not None
            self.mixed_temporal |= self.temporal is not None and bool(other)
            if self.temporal is None:
                kinds = other | {_NULL}
        self.kinds = kinds

    def incompatible(self, values: list[Any] | tuple[Any, ...]) -> bool:
        """Whether one inferred scalar type would erase a distinction."""
        kinds = {_scalar_kind(k) for k in self.kinds if k is not _NULL}
        if (
            kinds & {bool, str, bytes, date, datetime, time, timedelta}
            and len(kinds) > 1
        ):
            return True
        if time in kinds:
            # Time-of-day columns have no timezone metadata.
            return any(isinstance(v, time) and v.tzinfo is not None for v in values)
        if datetime in kinds:
            # A timestamp column shares one display zone, but two distinct
            # offsets still identify exact instants. Providers can truncate
            # fractional seconds in a fixed offset even at microsecond precision.
            aware = None
            for value in values:
                if not isinstance(value, datetime):
                    continue
                zone = value.tzinfo
                if fractional_offset(zone):
                    return True
                if aware is not None and aware != (zone is not None):
                    return True
                aware = zone is not None
        return False

    @property
    def extended(self) -> bool:
        return not self.kinds <= _COMMON_TYPES and any(
            issubclass(kind, np.complexfloating)
            or (issubclass(kind, np.floating) and np.dtype(kind).itemsize > 8)
            for kind in self.kinds
        )

    @property
    def integer(self) -> bool:
        return int in self.kinds and self.kinds <= _INT_TYPES

    def integer_bounds(self, values: list[Any] | tuple[Any, ...]) -> tuple[int, int]:
        if _NULL in self.kinds:
            # This path only serves homogeneous integers, so zeros can be
            # omitted from the extrema used to choose a wider integer type.
            return min(filter(None, values), default=0), max(
                filter(None, values), default=0
            )
        return min(values), max(values)

    def inexact_float(self, values: list[Any] | tuple[Any, ...]) -> bool:
        if int not in self.kinds or not (self.kinds & {float, _NULL}):
            return False
        if self.kinds <= {int, float, _NULL}:
            candidates = filter(None, values) if _NULL in self.kinds else values
            # Numeric comparisons find whether any integer could exceed the
            # exact binary64 range without running a Python predicate per cell.
            if min(candidates, default=0) >= -(1 << 53):
                candidates = filter(None, values) if _NULL in self.kinds else values
                if max(candidates, default=0) <= 1 << 53:
                    return False
        return any(
            type(value) is int
            and abs(value) > 1 << 53
            and (abs(value) > sys.float_info.max or int(float(value)) != value)
            for value in values
        )

    def replace_nat(
        self, values: list[Any] | tuple[Any, ...]
    ) -> list[Any] | tuple[Any, ...]:
        if not self.null_temporal:
            return values
        return [
            None if type(value) in _NUMPY_TEMPORAL_TYPES and np.isnat(value) else value
            for value in values
        ]

    def temporal_array(self, values: list[Any] | tuple[Any, ...]) -> np.ndarray:
        return np.array(self.replace_nat(values), dtype=self.temporal)


def _nested_values(
    values: list[Any] | tuple[Any, ...],
) -> dict[str, list[Any]] | list[Any] | None:
    """Visit homogeneous list values as elements and structs as named fields."""
    if all(value is None or type(value) is dict for value in values):
        keys = dict.fromkeys(
            key for value in values if value is not None for key in value
        )
        return {
            key: [None if value is None else value.get(key) for value in values]
            for key in keys
        }
    if all(value is None or type(value) in (tuple, list) for value in values):
        return [item for value in values if value is not None for item in value]
    return None


def _numpy_temporal(
    provider: Any,
    values: np.ndarray,
    target: Literal['arrow', 'arro3', 'pandas', 'polars'],
    name: str,
) -> Any:
    unit, scale = np.datetime_data(values.dtype)
    if unit == 'generic':
        # Unbound NumPy temporal values can only contain NaT.
        if target == 'arrow':
            return provider.nulls(len(values))
        if target == 'arro3':
            return _missing_attributes(len(values))
        if target == 'polars':
            return provider.Series(name, [None] * len(values))
        return values.astype(f'{values.dtype.kind}8[ns]')
    day = unit == 'D' and values.dtype.kind == 'M'
    if target == 'pandas':
        # Unsupported resolutions can otherwise truncate or wrap on inference.
        if (unit not in _TEMPORAL_UNITS and not day) or scale != 1:
            return provider.Series(list(values), dtype=object)
        if day:
            try:
                _check_temporal_scale(values, 's', 86_400)
            except OverflowError:
                return provider.Series(list(values), dtype=object)
        return values
    if not day and unit not in _TEMPORAL_UNITS:
        if target == 'polars':
            return provider.Series(name, list(values), dtype=provider.Object)
        raise TypeError(f'unsupported NumPy temporal unit {unit!r}')
    if target == 'polars' and unit == 's':
        try:
            values = _temporal_unit(values, 'ms', scale * 1000)
        except OverflowError:
            return provider.Series(name, list(values), dtype=provider.Object)
    elif scale != 1:
        try:
            values = _temporal_unit(values, unit, scale)
        except OverflowError:
            if target == 'polars':
                return provider.Series(name, list(values), dtype=provider.Object)
            raise
    if day:
        low, high = _temporal_bounds(values)
        if low < -(1 << 31) or high >= 1 << 31:
            if target == 'polars':
                return provider.Series(name, list(values), dtype=provider.Object)
            raise OverflowError('datetime days do not fit in a signed 32-bit Date')
    if target == 'arrow':
        return provider.array(arrow_endian(values))
    if target == 'arro3':
        if day:
            dtype = provider.DataType.date32()
        elif values.dtype.kind == 'M':
            dtype = provider.DataType.timestamp(unit)
        else:
            dtype = provider.DataType.duration(unit)
        return _map_temporal(values.astype(np.int64, copy=False), dtype)
    return provider.Series(name, values)


def _arrow_cells(pa: Any, values: list[Any] | tuple[Any, ...]) -> Any:
    """Keep typed cells as arrays, never infer their type from Python scalars."""
    arrays = [pa.array(value) if value is not None else None for value in values]
    sample = next(array for array in arrays if array is not None)
    dtype = sample.type
    if any(
        not array.type.equals(dtype, check_metadata=True)
        for array in arrays
        if array is not None
    ):
        raise TypeError('incompatible Arrow value types for one property')
    struct = pa.types.is_struct(dtype)
    if any(array is None for array in arrays):
        # A null struct needs only a parent mask. Reuse valid child storage:
        # pa.nulls can create invalid run-end children and empty dictionaries.
        if struct:
            missing = pa.StructArray.from_arrays(
                [sample.field(i) for i in range(dtype.num_fields)],
                fields=list(dtype),
                mask=pa.array([True]),
            )
        else:
            missing = pa.nulls(1, type=dtype)
        arrays = [missing if array is None else array for array in arrays]
    # A struct may contain different dictionaries or local run-end offsets.
    # Keep those with their source; plain temporal values need one buffer.
    return arrays if struct else pa.concat_arrays(arrays)


def _arrow_nested(pa: Any, values: list[Any] | tuple[Any, ...]) -> Any:
    """Infer each child across all rows, even when some parents are empty."""
    children = _nested_values(values)
    if children is None:
        raise TypeError('incompatible nested property values')
    mask = pa.array([value is None for value in values])
    if isinstance(children, dict):
        if not children:
            return pa.array(values)
        fields = [
            _arrow_sequence(pa, items, _Inference(items)) for items in children.values()
        ]
        names = list(children)
        if not any(isinstance(field, list) for field in fields):
            return pa.StructArray.from_arrays(fields, names=names, mask=mask)
        # A positional child owns one array per row. Align its ordinary
        # siblings with zero-copy windows, keeping the parent's own nulls.
        return [
            pa.StructArray.from_arrays(
                [
                    field[i] if isinstance(field, list) else field.slice(i, 1)
                    for field in fields
                ],
                names=names,
                mask=mask.slice(i, 1),
            )
            for i in range(len(values))
        ]

    child = _arrow_sequence(pa, children, _Inference(children))
    offsets = [0]
    for value in values:
        offsets.append(offsets[-1] + (0 if value is None else len(value)))
    if not isinstance(child, list):
        return pa.ListArray.from_arrays(offsets, child, mask=mask)
    # Only the elements of a single list must share a child array. Index
    # cells directly: slicing a ChunkedArray repeatedly rescans earlier chunks.
    chunks = []
    for i, (start, end) in enumerate(pairwise(offsets)):
        if start == end:
            items = child[0].slice(0, 0)
        elif end == start + 1:
            items = child[start]
        else:
            items = pa.concat_arrays(child[start:end])
        chunks.append(
            pa.ListArray.from_arrays([0, end - start], items, mask=mask.slice(i, 1))
        )
    return chunks


def _arrow_sequence(
    pa: Any, values: list[Any] | tuple[Any, ...], inference: _Inference
) -> Any:
    """Return an array or, for positional structs, a list of one-row arrays."""
    pd = sys.modules.get('pandas')
    if pd is not None and inference.kinds & {type(pd.NaT), type(pd.NA)}:
        values = [None if v is pd.NaT or v is pd.NA else v for v in values]
        inference = _Inference(values)
    if inference.extended:
        raise TypeError('extended-precision or complex NumPy scalars are not supported')
    if inference.mixed_temporal:
        raise TypeError('incompatible NumPy temporal property values')
    if inference.temporal is not None:
        return _numpy_temporal(pa, inference.temporal_array(values), 'arrow', '')
    values = inference.replace_nat(values)
    if inference.incompatible(values):
        raise TypeError('incompatible scalar types or timezones for one Arrow field')
    if ArrowValue in inference.kinds:
        if not inference.kinds <= {ArrowValue, _NULL}:
            raise TypeError('cannot mix Arrow values and untyped values in one field')
        return _arrow_cells(pa, values)
    # PyArrow otherwise treats a list of pandas scalars as Python datetimes
    # or timedeltas, truncating sub-microsecond values. Use the typed provider.
    if pd is not None:
        if pd.Timestamp in inference.kinds:
            if len({v.tzinfo for v in values if v is not None}) > 1:
                return pa.array(pd.to_datetime(values, utc=True))
            return pa.array(pd.DatetimeIndex(values))
        if pd.Timedelta in inference.kinds:
            return pa.array(pd.TimedeltaIndex(values))
    if inference.integer:
        try:
            return pa.array(values)
        except (OverflowError, pa.ArrowInvalid):
            minimum, maximum = inference.integer_bounds(values)
            if minimum >= _I64_MIN and maximum <= _I64_MAX:
                raise
            if minimum >= 0 and maximum <= _U64_MAX:
                return pa.array(values, type=pa.uint64())
            raise OverflowError(
                'integer values do not fit in a single Arrow int64 or uint64 column'
            ) from None
    if inference.kinds & _NESTED_TYPES:
        return _arrow_nested(pa, values)
    return pa.array(values)


def _polars_decimal_needs_object(
    values: list[Any] | tuple[Any, ...], *, nested: bool
) -> bool:
    # Polars stores at most 38 digits *after* aligning all fractional parts.
    # An overflow at the common scale can silently produce a null.
    whole = 0
    scale: int | None = None
    for value in values:
        if value is None:
            continue
        _, digits, exponent = value.as_tuple()
        if not isinstance(exponent, int):  # NaN or infinity
            return True
        fractional = max(0, -exponent)
        # Nested inference can reuse the first child's scale and truncate later ones.
        if nested and scale is not None and fractional != scale:
            return True
        scale = max(scale or 0, fractional)
        # A plain zero needs no whole digits, but Polars expands positive
        # exponents even for zero before checking Decimal128 capacity.
        if value or exponent > 0:
            whole = max(whole, len(digits) + exponent)
        if whole + scale > 38:
            return True
    return False


_POLARS_MIN_US = timedelta(microseconds=_I64_MIN)
_POLARS_MAX_US = timedelta(microseconds=_I64_MAX)


def _polars_nested_needs_object(
    values: list[Any] | tuple[Any, ...], inference: _Inference, *, nested: bool = False
) -> bool:
    # A nested Object dtype is not supported. Keep the whole property column
    # as objects when native inference could narrow or misinterpret a child.
    if (
        inference.temporal is not None
        or inference.extended
        or ArrowValue in inference.kinds
        or inference.incompatible(values)
    ):
        return True
    if Decimal in inference.kinds:
        return not inference.kinds <= {Decimal, _NULL} or _polars_decimal_needs_object(
            values, nested=nested
        )
    if timedelta in inference.kinds:
        # Outside the microsecond range Polars may truncate to milliseconds.
        return any(
            not _POLARS_MIN_US <= value <= _POLARS_MAX_US
            for value in values
            if value is not None
        )
    if int in inference.kinds:
        if nested:
            if float in inference.kinds:
                # Polars can infer from the first child and narrow later values.
                return True
            if inference.integer:
                minimum, maximum = inference.integer_bounds(values)
                if minimum < _I64_MIN or maximum > _I64_MAX:
                    return True
        if float in inference.kinds and inference.inexact_float(values):
            return True
    if inference.kinds & _NESTED_TYPES:
        values = inference.replace_nat(values)
        children = _nested_values(values)
        if children is None:
            return True
        if isinstance(children, dict):
            first = next(value for value in values if value is not None)
            return len(first) != len(children) or any(
                _polars_nested_needs_object(items, _Inference(items), nested=True)
                for items in children.values()
            )
        return _polars_nested_needs_object(children, _Inference(children), nested=True)
    return False


def _nullable_numbers(pd: Any, values: list[Any] | tuple[Any, ...], flags: int) -> Any:
    """Keep numeric operations and distinguish missing cells from floating NaNs."""
    if not flags & _HAS_FLOAT:
        if not flags & _HAS_WIDE_INT:
            return pd.array(values, dtype='Int64')
        low, high = _Inference(values).integer_bounds(values)
        if low >= 0 and high <= _U64_MAX:
            return pd.array(values, dtype='UInt64')
        return pd.Series(values, dtype=object)
    if flags & _HAS_INEXACT_INT or (
        flags & _HAS_WIDE_INT and _Inference(values).inexact_float(values)
    ):
        return pd.Series(values, dtype=object)
    # pd.array(..., dtype='Float64') would mask both None and NaN.
    mask = np.fromiter(
        (value is None for value in values), dtype=bool, count=len(values)
    )
    return pd.arrays.FloatingArray(np.asarray(values, dtype=np.float64), mask)


def property_column(
    provider: Any, values: Any, target: Literal['arrow', 'pandas', 'polars'], name: str
) -> Any:
    """Export one property without relying on a provider's lossy coercions."""
    flags: int | None = None
    if isinstance(values, ExportColumn):
        values, flags = values
    if isinstance(values, _ArrowColumn):
        if target == 'arrow':
            return _arrow_column(provider, values)
        if target == 'pandas':
            if (buffers := values._numeric_buffers()) is not None:
                data, mask = buffers
                if data.dtype.kind == 'f':
                    return provider.arrays.FloatingArray(data, mask)
                return provider.arrays.IntegerArray(data, mask)
            # Encoded numbers (including dictionaries) still have a real
            # validity mask. An object column would drop valid NaNs on dropna.
            rows = list(values)
            flags = _feature_property_flags(rows)
            if flags & (_HAS_INT | _HAS_FLOAT) and not flags & (
                _HAS_NESTED | _HAS_SPECIAL | _HAS_BOOL | _HAS_TEXT | _HAS_BYTES
            ):
                return _nullable_numbers(provider, rows, flags)
            return provider.Series(rows, dtype=object)
        values = list(values)
    if isinstance(values, np.ndarray):
        if values.dtype.kind in 'Mm':
            return _numpy_temporal(provider, values, target, name)
        if values.dtype.kind == 'f' and values.dtype.itemsize > 8:
            if target == 'polars':
                return provider.Series(name, list(values), dtype=provider.Object)
            if target == 'arrow':
                raise TypeError('extended-precision floating point is not supported')
        if target == 'arrow':
            return provider.array(arrow_endian(values))
        if target == 'polars':
            return provider.Series(name, values)
        return values
    if isinstance(values, (tuple, list)):
        if flags is None:
            flags = _feature_property_flags(values)
        # Homogeneous strings and bytes need no second pass. On mixed fields
        # Arrow can turn text into bytes or True into 1.0 without warning.
        scalar = flags & (_HAS_BOOL | _HAS_TEXT | _HAS_BYTES | _HAS_FLOAT | _HAS_INT)
        if (
            target == 'pandas'
            and flags & _HAS_NULL
            and not flags & (_HAS_NESTED | _HAS_SPECIAL)
            and scalar in (_HAS_INT, _HAS_FLOAT, _HAS_INT | _HAS_FLOAT)
        ):
            return _nullable_numbers(provider, values, flags)
        unusual = flags & (_HAS_SPECIAL | _HAS_WIDE_INT) or (
            scalar.bit_count() > 1 and scalar != _HAS_FLOAT | _HAS_INT
        )
        if not unusual:
            if target == 'arrow' and not flags & _HAS_NESTED:
                return provider.array(values)
            if target == 'pandas':
                if flags & _HAS_INEXACT_INT and flags & _HAS_FLOAT:
                    return provider.Series(values, dtype=object)
                return values
            if target == 'polars' and not flags & _HAS_NESTED:
                if scalar == _HAS_INT | _HAS_FLOAT:
                    dtype = (
                        provider.Object
                        if flags & _HAS_INEXACT_INT
                        else provider.Float64
                    )
                    return provider.Series(name, values, dtype=dtype)
                return provider.Series(name, values)
        inference = _Inference(values)
        if target == 'arrow':
            data = _arrow_sequence(provider, values, inference)
            return provider.chunked_array(data) if isinstance(data, list) else data
        if inference.temporal is None:
            values = inference.replace_nat(values)
        if target == 'pandas':
            if (
                inference.extended
                or inference.mixed_temporal
                or inference.inexact_float(values)
                or inference.incompatible(values)
                or (inference.null_temporal and inference.temporal is None)
            ):
                return provider.Series(values, dtype=object)
            if inference.temporal is not None:
                # Keep pandas' regular inference for ordinary datetime and
                # timedelta inputs, but not for silently narrowed units.
                array = inference.temporal_array(values)
                return _numpy_temporal(provider, array, target, name)
            return values
        if inference.temporal is not None and not inference.mixed_temporal:
            return _numpy_temporal(
                provider, inference.temporal_array(values), target, name
            )
        if inference.integer:
            try:
                # Polars' ordinary integer inference is exact when it succeeds.
                return provider.Series(name, values)
            except (
                TypeError,
                OverflowError,
                provider.exceptions.InvalidOperationError,
            ):
                minimum, maximum = inference.integer_bounds(values)
                if minimum >= _I64_MIN and maximum <= _I64_MAX:
                    raise
                if minimum >= 0 and maximum <= _U64_MAX:
                    return provider.Series(name, values, dtype=provider.UInt64)
                if minimum >= -(1 << 127) and maximum < 1 << 127:
                    return provider.Series(name, values, dtype=provider.Int128)
                return provider.Series(name, values, dtype=provider.Object)
        if _polars_nested_needs_object(values, inference):
            return provider.Series(name, values, dtype=provider.Object)
        if inference.kinds - {_NULL} == {int, float}:
            return provider.Series(name, values, dtype=provider.Float64)
    if target == 'arrow':
        if isinstance(values, (provider.Array, provider.ChunkedArray)):
            return values
        return provider.array(values)
    if target == 'polars':
        return provider.Series(name, values)
    return values


def _arrow_column(pa: Any, column: _ArrowColumn) -> Any:
    """Publish logical chunks without unifying local dictionary codes."""
    chunks, slices = column._pyarrow_chunks()
    arrays = [pa.array(chunk) for chunk in chunks]
    if slices:
        arrays = [arrays[i].slice(start, length) for i, start, length in slices]
    return pa.chunked_array(arrays)


def object_values(values: Any) -> Any:
    """Expose untyped columns and avoid implicit pandas NaN-to-null conversion."""
    if (column := polars_storage(values)) is not None:
        return column
    if isinstance(values, np.ndarray):
        if isinstance(values, np.ma.MaskedArray) and values.dtype.kind in 'Mm':
            # An explicit Arrow mask otherwise overrides the array's own NaTs.
            return nullable_numpy_column(values)
        return values.tolist() if values.dtype.kind == 'O' else values
    if (pd := sys.modules.get('pandas')) is not None and isinstance(
        values, (pd.Series, pd.Index, pd.api.extensions.ExtensionArray)
    ):
        if pd.api.types.is_object_dtype(values.dtype):
            return values.to_numpy(dtype=object).tolist()
        if isinstance(values.dtype, np.dtype) and values.dtype.kind == 'f':
            return values.to_numpy()
    return values


def arrow_property_column(pa: Any, name: str, values: Any) -> Any:
    """Admit an Arrow property column or report which column could not be exported."""
    try:
        return property_column(pa, object_values(values), 'arrow', name)
    except (TypeError, ValueError, OverflowError, pa.ArrowException) as error:
        raise TypeError(f'cannot export property column {name!r}: {error}') from error


def _missing_attributes(length: int) -> Any:
    """Use nullable hover text for an untyped column with no observed values."""
    from arro3.core import Array, DataType

    # arro3 cannot construct an Array of type Null from a Python sequence.
    return Array([None] * length, type=DataType.string())


def _map_temporal(counts: np.ndarray, dtype: Any) -> Any:
    """Convert pandas or NumPy ticks, where the minimum i64 is always NaT."""
    from arro3.core import Array, DataType

    # from_numpy treats NaT as a valid i64 and can overflow converting that
    # sentinel to Date32. Set validity before casting to the temporal type.
    missing = counts == _I64_MIN
    if missing.any():
        ticks = Array(np.ma.array(counts, mask=missing).tolist(), type=DataType.int64())
    else:
        ticks = Array.from_numpy(counts)
    return ticks.cast(dtype)


def map_attribute(name: str, values: Any) -> Any:
    """Use pandas storage directly: Series' Arrow stream needs optional PyArrow."""
    if isinstance(values, np.ma.MaskedArray):
        return object_values(nullable_numpy_column(values))
    array = pandas_storage(values)
    if array is None:
        return object_values(values)
    if isinstance(array, np.ndarray):
        return object_values(array)
    import pandas as pd

    dtype = array.dtype
    if isinstance(dtype, pd.ArrowDtype):
        return array.__arrow_array__()
    if isinstance(dtype, pd.DatetimeTZDtype):
        from arro3.core import DataType

        check_timezone(dtype.tz, name)
        if isinstance(dtype.tz, timezone):
            offset = dtype.tz.utcoffset(None)
            if offset.total_seconds() % 60:
                raise TypeError(f'{name}: Arrow offsets require whole minutes')
            zone = str(timezone(offset)).removeprefix('UTC') or 'UTC'
        else:
            zone = dtype.tz.key
            if not zone:
                raise TypeError(f'{name}: expected a named timezone')
        return _map_temporal(array.asi8, DataType.timestamp(dtype.unit, tz=zone))
    return object_values(pandas_values(array, name))


def arro3_property_column(name: str, values: list[Any] | np.ndarray) -> Any:
    """Export the primitive attribute types supported by the map renderer."""
    from arro3 import core
    from arro3.core import Array, DataType

    if isinstance(values, np.ndarray):
        if values.ndim != 1:
            raise TypeError('attribute columns must be one-dimensional')
        if values.dtype.kind in 'Mm':
            return _numpy_temporal(core, values, 'arro3', name)
        return Array.from_numpy(arrow_endian(values))
    rows, flags = _snapshot_feature_column(values, name, len(values))
    kinds = flags & ~(_HAS_NULL | _HAS_INEXACT_INT | _HAS_WIDE_INT)
    if not kinds:
        return _missing_attributes(len(rows))
    if kinds == _HAS_INT and flags & _HAS_WIDE_INT:
        low, high = _Inference(rows).integer_bounds(rows)
        if low < 0 or high > _U64_MAX:
            raise OverflowError(
                f'attribute {name!r} does not fit one Arrow integer type'
            )
        data_type = DataType.uint64()
    elif kinds == _HAS_INT:
        data_type = DataType.int64()
    elif kinds in (_HAS_FLOAT, _HAS_INT | _HAS_FLOAT) and not (
        flags & _HAS_INEXACT_INT
        or (flags & _HAS_WIDE_INT and _Inference(rows).inexact_float(rows))
    ):
        data_type = DataType.float64()
    elif kinds == _HAS_BOOL:
        data_type = DataType.bool()
    elif kinds == _HAS_TEXT:
        data_type = DataType.string()
    elif kinds == _HAS_BYTES:
        data_type = DataType.binary()
    else:
        raise TypeError(f'attribute {name!r} requires compatible Arrow scalar values')
    return Array(rows, type=data_type)
