"""Lossless inference for feature property columns at dataframe and Arrow export."""

from __future__ import annotations

import sys
from typing import Any, Literal, NamedTuple

import numpy as np

from gometry._lib import (
    _FEATURE_PROPERTY_FLAGS,
    ArrowValue,
    _ArrowColumn,
    _feature_property_flags,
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
    # fmin/fmax ignore NaT unless the entire operand is NaT.
    low = np.fmin.reduce(values, initial='NaT')
    high = np.fmax.reduce(values, initial='NaT')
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


def _arrow_endian(values: np.ndarray) -> np.ndarray:
    if not values.dtype.isnative:
        return values.astype(values.dtype.newbyteorder('='), copy=False)
    return values


_NULL = type(None)
_INT_TYPES = {int, _NULL}
_NESTED_TYPES = {tuple, list, dict}
_NUMPY_TEMPORAL_TYPES = {np.datetime64, np.timedelta64}
_COMMON_TYPES = {int, float, str, bytes, bool, _NULL}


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

    @property
    def extended(self) -> bool:
        return not self.kinds <= _COMMON_TYPES and any(
            issubclass(kind, (np.floating, np.complexfloating)) for kind in self.kinds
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
    target: Literal['arrow', 'pandas', 'polars'],
    name: str,
) -> Any:
    unit, scale = np.datetime_data(values.dtype)
    if unit == 'generic':
        # Unbound NumPy temporal values can only contain NaT.
        if target == 'arrow':
            return provider.nulls(len(values))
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
        return provider.array(_arrow_endian(values))
    return provider.Series(name, values)


def _arrow_sequence(
    pa: Any, values: list[Any] | tuple[Any, ...], inference: _Inference
) -> Any:
    if inference.extended:
        raise TypeError('extended-precision or complex NumPy scalars are not supported')
    if inference.mixed_temporal:
        raise TypeError('incompatible NumPy temporal property values')
    if inference.temporal is not None:
        return _numpy_temporal(pa, inference.temporal_array(values), 'arrow', '')
    values = inference.replace_nat(values)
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
        children = _nested_values(values)
        if children is None:
            raise TypeError('incompatible nested property values')
        if isinstance(children, dict):
            if not children:
                return pa.array(values)
            fields = [
                _arrow_sequence(pa, items, _Inference(items))
                for items in children.values()
            ]
            return pa.StructArray.from_arrays(
                fields,
                names=list(children),
                mask=pa.array([value is None for value in values]),
            )
        child = _arrow_sequence(pa, children, _Inference(children))
        offsets = [0]
        for value in values:
            offsets.append(offsets[-1] + (0 if value is None else len(value)))
        return pa.ListArray.from_arrays(
            offsets, child, mask=pa.array([value is None for value in values])
        )
    if ArrowValue in inference.kinds:
        return pa.array([
            pa.array(value)[0] if isinstance(value, ArrowValue) else value
            for value in values
        ])
    return pa.array(values)


def _polars_nested_needs_object(
    values: list[Any] | tuple[Any, ...], inference: _Inference, *, nested: bool = False
) -> bool:
    # A nested Object dtype is not supported. Keep the whole property column
    # as objects when native inference could narrow or misinterpret a child.
    if (
        inference.temporal is not None
        or inference.extended
        or ArrowValue in inference.kinds
    ):
        return True
    if int in inference.kinds:
        if nested:
            if inference.kinds & {float, bool}:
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
        values = list(values)
        if target == 'pandas':
            return provider.Series(values, dtype=object)
    if isinstance(values, np.ndarray):
        if values.dtype.kind in 'Mm':
            return _numpy_temporal(provider, values, target, name)
        if values.dtype.kind == 'f' and values.dtype.itemsize > 8:
            if target == 'polars':
                return provider.Series(name, list(values), dtype=provider.Object)
            if target == 'arrow':
                raise TypeError('extended-precision floating point is not supported')
        if target == 'arrow':
            return provider.array(_arrow_endian(values))
        if target == 'polars':
            return provider.Series(name, values)
        return values
    if isinstance(values, (tuple, list)):
        if flags is None:
            flags = _feature_property_flags(values)
        unusual = flags & (_HAS_SPECIAL | _HAS_WIDE_INT)
        if not unusual:
            if target == 'arrow' and not flags & _HAS_NESTED:
                return provider.array(values)
            if target == 'pandas':
                if flags & _HAS_INEXACT_INT and flags & (_HAS_NULL | _HAS_FLOAT):
                    return provider.Series(values, dtype=object)
                return values
            if target == 'polars' and not flags & _HAS_NESTED:
                if flags & _HAS_INEXACT_INT and flags & _HAS_FLOAT:
                    return provider.Series(name, values, dtype=provider.Object)
                return provider.Series(name, values)
        inference = _Inference(values)
        if target == 'arrow':
            return _arrow_sequence(provider, values, inference)
        if inference.temporal is None:
            values = inference.replace_nat(values)
        if target == 'pandas':
            if (
                inference.extended
                or inference.mixed_temporal
                or inference.inexact_float(values)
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
    if target == 'arrow':
        if isinstance(values, (provider.Array, provider.ChunkedArray)):
            return values
        return provider.array(values)
    if target == 'polars':
        return provider.Series(name, values)
    return values


def _arrow_column(pa: Any, column: _ArrowColumn) -> Any:
    """Publish an existing Arrow column, gathering only when required."""
    values = pa.chunked_array([pa.array(chunk) for chunk in column._chunks()])
    indices = column._indices()
    return (
        values if indices is None else values.take(pa.array(indices, type=pa.int64()))
    )


def arrow_property_column(pa: Any, name: str, values: Any) -> Any:
    """Admit an Arrow property column or report which column could not be exported."""
    try:
        return property_column(pa, values, 'arrow', name)
    except (TypeError, ValueError, OverflowError, pa.ArrowException) as error:
        raise TypeError(f'cannot export property column {name!r}: {error}') from error
