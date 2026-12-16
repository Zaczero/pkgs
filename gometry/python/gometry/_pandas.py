"""pandas extension storage and conversion — thin glue over GeometryArray.

Missing-data model (glue-level, geopandas-compatible): ``None``/``pd.NA`` is
*missing*, an empty geometry is a *value*. Missing rows are gometry-native
``GeometryArray`` state, so pandas stores and round-trips the same mask the
Rust core uses while preserving pandas' nullable scalar conventions.
"""

# The dynamic pandas bases require mypy-only ignores; pyright does not need
# those ignores and should not reject them as unnecessary.
# pyright: reportUnnecessaryTypeIgnoreComment=false

from __future__ import annotations

import builtins  # ruff: ignore[typing-only-standard-library-import] - required by runtime get_type_hints
import types  # ruff: ignore[typing-only-standard-library-import] - required by runtime get_type_hints
from collections.abc import (  # ruff: ignore[typing-only-standard-library-import] - required by runtime get_type_hints
    Callable,
    Hashable,
    Sequence,
)
from typing import TYPE_CHECKING, Any, TypeAlias, cast, overload

import numpy as np
import numpy.typing as npt

from gometry._lib import Geometry, GeometryArray
from gometry._optional import missing_optional_dependency

_PANDAS_INSTALL = "install the 'gometry[pandas]' extra"
_ARROW_INSTALL = "install the 'gometry[arrow]' extra"

BoolArray: TypeAlias = npt.NDArray[np.bool_]
IndexArray: TypeAlias = np.ndarray[
    tuple[int], np.dtype[np.signedinteger[Any] | np.unsignedinteger[Any]]
]
ObjectArray: TypeAlias = npt.NDArray[np.object_]


def _pandas() -> Any:
    try:
        import pandas as pd
    except ModuleNotFoundError as error:
        raise missing_optional_dependency(
            error, 'pandas', f'pandas interop requires pandas; {_PANDAS_INSTALL}'
        ) from error
    return pd


if TYPE_CHECKING:
    import pandas as pd
    import pyarrow as pa
    from pandas.api.typing.aliases import ListLike

    _ArrowArray: TypeAlias = pa.Array | pa.ChunkedArray

    # pandas' public stubs model several extension-protocol members more
    # narrowly than pandas itself accepts. Keep the implementation bases
    # dynamic while retaining exact public Series/Index annotations.
    _pd: Any = pd
else:
    _pd = _pandas()
    pd = _pd

_ExtensionDtype = _pd.api.extensions.ExtensionDtype
_ExtensionArray = _pd.api.extensions.ExtensionArray


def _unpickle_geometry_dtype_v1() -> GeometryDtype:
    return GeometryDtype()


# mypy cannot model these runtime-selected pandas extension bases. This module
# is imported only by pandas adapter calls, so pandas remains optional to the
# top-level package.
@_pd.api.extensions.register_extension_dtype
class GeometryDtype(_ExtensionDtype):  # type: ignore[valid-type, misc]
    """pandas extension dtype for gometry geometries."""

    name = 'gometry.geometry'
    type: builtins.type[Geometry] = Geometry
    na_value = None

    def __reduce__(self):
        return _unpickle_geometry_dtype_v1, ()

    @classmethod
    def construct_from_string(cls, string: str) -> GeometryDtype:
        if not isinstance(string, str):
            raise TypeError(
                f"'construct_from_string' expects a string, got {type(string)}"
            )
        if string == cls.name:
            return cls()
        raise TypeError(f"Cannot construct a '{cls.__name__}' from '{string}'")

    @classmethod
    def construct_array_type(cls) -> builtins.type[GeometryExtensionArray]:
        return GeometryExtensionArray

    def __from_arrow__(self, array: _ArrowArray) -> GeometryExtensionArray:
        from gometry import from_arrow

        return GeometryExtensionArray(from_arrow(array))

    def __repr__(self) -> str:
        return 'GeometryDtype()'

    def __eq__(self, other: object) -> bool:
        if isinstance(other, str):
            return other == self.name
        return isinstance(other, GeometryDtype)

    def __hash__(self) -> int:
        return hash(self.name)


def _is_missing_scalar(value: object) -> bool:
    """None / pd.NA / float NaN — the scalars pandas treats as missing.

    Accepts both Python ``float`` NaN and NumPy floating scalars
    (``np.float64``, ``np.float32``, …); ``isinstance(np.float32('nan'), float)``
    is False on modern NumPy.
    """
    if value is None or value is _pd.NA:
        return True
    if isinstance(value, (float, np.floating)):
        return bool(np.isnan(value))
    return False


_INVALID_INDEX = (
    'only integers, slices (`:`), ellipsis (`...`), numpy.newaxis '
    '(`None`) and integer or boolean arrays are valid indices'
)
_INTEGER_NA = 'Cannot index with an integer indexer containing NA values'


def _positions(
    key: Any, size: int, *, allow_mask: bool = False, allow_fill: bool = False
) -> IndexArray:
    """Capture one-dimensional positions before pandas or NumPy narrows them."""
    if not hasattr(key, 'dtype') and not hasattr(key, '__array__'):
        if not _pd.api.types.is_list_like(key):
            raise IndexError(_INVALID_INDEX)
        # Inspect the original scalars. Even a mixture of signed and unsigned
        # integers can otherwise acquire a floating-point common dtype.
        items = list(key)
        if not items:
            return np.empty(0, dtype=np.intp)
        kind = _pd.api.types.infer_dtype(items, skipna=True)
        if kind == 'boolean':
            key = _pd.array(items, dtype='boolean')
        elif kind == 'integer':
            if _pd.api.types.infer_dtype(items, skipna=False) != 'integer':
                raise ValueError(_INTEGER_NA)
            # Python integers preserve arbitrary precision, including uint64.
            key = np.array([int(v) for v in items], dtype=object)
        else:
            raise IndexError(_INVALID_INDEX)
    else:
        dtype = getattr(key, 'dtype', None)
        if isinstance(dtype, _pd.api.extensions.ExtensionDtype):
            if _pd.api.types.is_integer_dtype(dtype) and key.isna().any():
                raise ValueError(_INTEGER_NA)
        else:
            key = np.asarray(key)
        if not (
            _pd.api.types.is_integer_dtype(key.dtype)
            or _pd.api.types.is_bool_dtype(key.dtype)
        ):
            raise IndexError(_INVALID_INDEX)

    if key.ndim != 1:
        raise IndexError(_INVALID_INDEX)
    if _pd.api.types.is_bool_dtype(key.dtype):
        if not allow_mask:
            raise IndexError('take requires integer indices')
        mask = _pd.api.indexers.check_array_indexer(range(size), key)
        return np.flatnonzero(mask)

    values = np.asarray(key)
    if not values.size:
        return np.empty(0, dtype=np.intp)
    low, high = int(values.min()), int(values.max())
    if allow_fill and low < -1:
        raise ValueError('take with allow_fill accepts only -1 as a fill index')
    if high >= size or (not allow_fill and low < -size):
        if not size:
            raise IndexError('cannot do a non-empty take from an empty axes')
        raise IndexError('take index out of bounds')
    positions = values.astype(np.intp, copy=False)
    if low < 0 and not allow_fill:
        positions = np.where(positions < 0, positions + size, positions)
    return positions


def _unpickle_geometry_extension_array_v1(
    state: list[GeometryArray[Geometry | None]],
    readonly: bool,
) -> GeometryExtensionArray:
    array = GeometryExtensionArray.__new__(GeometryExtensionArray)
    array._state = state
    array._readonly = readonly
    return array


class GeometryExtensionArray(_ExtensionArray):  # type: ignore[valid-type, misc]
    """pandas ExtensionArray backed by a gometry ``GeometryArray``.

    Missing rows are first-class in the core array itself (``is_missing`` /
    ``None`` on access); this wrapper only adds pandas' mutable-container
    contract on top.
    """

    # pandas' mutable extension container is intentionally unhashable; mypy
    # inherits object.__hash__ and rejects the runtime-correct assignment.
    __hash__ = None  # type: ignore[assignment]
    _dtype = GeometryDtype()

    def __init__(self, values: GeometryArray[Geometry | None]) -> None:
        # one shared, mutable cell so ``view()`` twins alias the same data
        self._state = [values]

    @property
    def _geoms(self) -> GeometryArray[Geometry | None]:
        return self._state[0]

    @_geoms.setter
    def _geoms(self, values: GeometryArray[Geometry | None]) -> None:
        self._state[0] = values

    @property
    def _mask(self) -> BoolArray | None:
        mask = self._geoms.is_missing
        return mask if mask.any() else None

    def view(self, dtype: object | None = None) -> GeometryExtensionArray:
        if dtype is not None:
            raise NotImplementedError(
                'GeometryExtensionArray.view supports only dtype=None'
            )
        twin = type(self).__new__(type(self))
        twin._state = self._state
        twin._readonly = self._readonly
        return twin

    def __reduce__(self):
        return (_unpickle_geometry_extension_array_v1, (self._state, self._readonly))

    @property
    def geometry_array(self) -> GeometryArray[Geometry | None]:
        return self._geoms

    @property
    def dtype(self) -> GeometryDtype:
        return self._dtype

    def __len__(self) -> int:
        return len(self._geoms)

    @overload
    def __getitem__(self, item: int) -> Geometry | None: ...

    @overload
    def __getitem__(
        self,
        item: slice | BoolArray | IndexArray | Sequence[int],
    ) -> GeometryExtensionArray: ...

    def __getitem__(
        self,
        item: int | slice | BoolArray | IndexArray | Sequence[int],
    ) -> Geometry | GeometryExtensionArray | None:
        if isinstance(item, tuple):
            # numpy-style (..., :) forms from block slicing
            parts = [part for part in item if part is not Ellipsis]
            if len(parts) > 1:
                raise IndexError('too many indices for GeometryExtensionArray')
            item = parts[0] if parts else slice(None)
        if _pd.api.types.is_integer(item):
            index = int(cast('int', item))
            if index < 0:
                index += len(self)
            if not 0 <= index < len(self):
                raise IndexError('index out of bounds')
            return self._geoms[index]
        if item is Ellipsis:
            item = slice(None)
        if isinstance(item, slice):
            if item == slice(None) or item == slice(None, None, 1):
                # `self[:]` is pandas' canonical view: share the state cell
                return self.view()
            result = type(self)(self._geoms[item])
            result._readonly = self._readonly
            return result
        key_arr = _positions(item, len(self), allow_mask=True)
        # Fancy selection always materializes a copy; do not propagate
        # readonly (only real views/slices share the parent flag).
        return type(self)(self._geoms[key_arr])

    def __setitem__(self, key: int | np.integer[Any] | ListLike, value: object) -> None:
        if self._readonly:
            raise ValueError('cannot modify read-only array')
        size = len(self)
        positions: IndexArray
        if _pd.api.types.is_integer(key):
            idx = int(cast('int', key))
            if not -size <= idx < size:
                raise IndexError(
                    f'index {idx} is out of bounds for axis 0 with size {size}'
                )
            positions = np.array([idx + size if idx < 0 else idx], dtype=np.intp)
        elif isinstance(key, slice):
            start, stop, step = key.indices(size)
            selected = range(start, stop, step)
            selected_count = len(selected)
            if selected_count == 0:
                return
            if selected_count == 1:
                positions = np.array([start], dtype=np.intp)
            else:
                # More than one selected row bounds the step by the
                # admitted array length, so it fits the native index dtype.
                positions = np.arange(start, stop, step, dtype=np.intp)
        else:
            positions = _positions(key, size, allow_mask=True)
        if len(positions) == 0:
            return
        fill_values: list[Geometry | None]
        if isinstance(value, Geometry) or _is_missing_scalar(value):
            fill_values = [None if _is_missing_scalar(value) else value] * len(  # type: ignore[list-item]
                positions
            )
        else:
            # Bound growth by the known selection size (plus one for mismatch).
            expected = len(positions)
            fill_values = []
            for item in value:  # type: ignore[attr-defined]
                if _is_missing_scalar(item):
                    fill_values.append(None)
                elif isinstance(item, Geometry):
                    fill_values.append(item)
                else:
                    raise TypeError(
                        f'expected Geometry or missing, got {type(item).__name__}'
                    )
                if len(fill_values) > expected:
                    break
            if len(fill_values) != expected:
                raise ValueError(
                    f'cannot set {expected} positions from {len(fill_values)} values'
                )
        # One native batch scatter — cost scales with selection size, not column.
        self._geoms = self._geoms._replace_at(positions, fill_values)

    def _compare(self, other: object, *, invert: bool) -> BoolArray | None:
        """Elementwise value identity (``gometry.equals_identical`` — the
        vectorized scalar ``==``); missing rows compare unequal.
        """
        from gometry import equals_identical

        if isinstance(other, GeometryExtensionArray):
            other_values: GeometryArray[Geometry | None] | Geometry = other._geoms
        elif isinstance(other, (GeometryArray, Geometry)):
            other_values = other
        elif _is_missing_scalar(other):
            result = np.zeros(len(self), dtype=np.bool_)
            return ~result if invert else result
        else:
            return None
        # Missing rows compare False in the core (predicate null semantics).
        result = np.array(
            equals_identical(self._geoms, other_values), dtype=np.bool_, copy=True
        )
        return ~result if invert else result

    # ExtensionArray comparisons are elementwise; object's scalar-bool model is
    # incorrect for pandas and mypy reports this valid override as incompatible.
    def __eq__(self, other: object) -> BoolArray | types.NotImplementedType:  # type: ignore[override]
        result = self._compare(other, invert=False)
        # NotImplemented defers to the other operand (standard dunder protocol)
        return NotImplemented if result is None else result

    def __ne__(self, other: object) -> BoolArray | types.NotImplementedType:  # type: ignore[override]
        result = self._compare(other, invert=True)
        return NotImplemented if result is None else result

    def __contains__(self, item: object) -> bool:
        if _is_missing_scalar(item):
            # only the dtype's own na_value counts (pandas GH-37867)
            return item is None and self._mask is not None
        if isinstance(item, Geometry):
            matches = self._compare(item, invert=False)
            return matches is not None and bool(matches.any())
        return False

    def _values_for_argsort(self) -> ObjectArray:
        """Use native hashes for a non-spatial sort key.

        Sorting order is unspecified; collisions and process hash seeds can
        change the relative order of distinct geometries.
        """
        return np.asarray(
            [0 if row is None else hash(row) for row in self._geoms], dtype=object
        )

    def isna(self) -> BoolArray:
        # writable copy: pandas mutates this in place (ffill limit_area)
        return np.array(self._geoms.is_missing, dtype=np.bool_)

    def take(
        self,
        indices: Sequence[int],
        *,
        allow_fill: bool = False,
        fill_value: object = None,
    ) -> GeometryExtensionArray:
        indices_arr = _positions(indices, len(self), allow_fill=allow_fill)
        if not allow_fill:
            return type(self)(self._geoms[indices_arr])

        fill_positions = indices_arr == -1
        fill_missing = _is_missing_scalar(fill_value)
        if not fill_missing and not isinstance(fill_value, Geometry):
            raise TypeError(
                f'fill_value must be a Geometry or missing, got '
                f'{type(fill_value).__name__}'
            )

        # One native indexed take + mask merge (batch FFI). Fill slots are
        # logically absent: gather with a safe stand-in index, then OR-merge
        # fill positions into the missing mask — never rebox/reingest rows.
        safe_indices: IndexArray = np.where(fill_positions, 0, indices_arr)
        if len(self) == 0:
            n = len(indices_arr)
            rebuilt = GeometryArray([None] * n, space=self._geoms.space)
            if not fill_missing:
                fill_geom = cast('Geometry', fill_value)
                rebuilt = rebuilt._replace_at(
                    np.arange(n, dtype=np.intp), [fill_geom] * n
                )
            return type(self)(rebuilt)

        gathered = self._geoms[safe_indices]
        if fill_missing:
            if fill_positions.any():
                # Existing missing rows in gathered stay missing; fill positions
                # become missing. Non-fill present rows stay present.
                mask = np.asarray(gathered.is_missing, dtype=bool).copy()
                mask[fill_positions] = True
                gathered = gathered._with_missing(mask)
            return type(self)(gathered)

        fill_geom = cast('Geometry', fill_value)
        if not fill_positions.any():
            return type(self)(gathered)
        # Scatter only the fill slots natively.  The gathered source rows stay
        # in their native storage and retain their row-product provenance.
        positions = np.flatnonzero(fill_positions).astype(np.intp, copy=False)
        replaced = gathered._replace_at(positions, [fill_geom] * len(positions))
        return type(self)(replaced)

    def unique(self) -> GeometryExtensionArray:
        # Select retained rows: even a result with no present geometry has a Space.
        return type(self)(self._geoms[np.flatnonzero(~self.duplicated())])

    def value_counts(self, dropna: bool = True) -> pd.Series:
        codes, keys = self.factorize(use_na_sentinel=dropna)
        counts = np.bincount(codes[codes >= 0] if dropna else codes)
        return pd.Series(counts, index=pd.Index(keys), name='count')

    def _values_for_factorize(self) -> tuple[ObjectArray, object]:
        return np.asarray(list(self._geoms), dtype=object), None

    def copy(self) -> GeometryExtensionArray:
        return type(self)(self._geoms)

    @classmethod
    def _from_sequence(
        cls,
        scalars: Sequence[object],
        *,
        dtype: object | None = None,
        copy: bool = False,
    ) -> GeometryExtensionArray:
        del dtype, copy
        if isinstance(scalars, GeometryArray):
            return cls(scalars)
        geometries: list[Geometry | None] = []
        for index, item in enumerate(scalars):
            if _is_missing_scalar(item):
                geometries.append(None)
            elif isinstance(item, Geometry):
                geometries.append(item)
            else:
                raise TypeError(
                    f'expected Geometry or missing at position {index}, '
                    f'got {type(item).__name__}'
                )
        # The core constructor accepts None rows (first-class missing).
        return cls(GeometryArray(geometries))

    @classmethod
    def _from_factorized(
        cls,
        values: ObjectArray,
        original: object,
    ) -> GeometryExtensionArray:
        space = (
            original._geoms.space
            if isinstance(original, GeometryExtensionArray)
            else None
        )
        rows = values.tolist()
        geometries: list[Geometry | None] = []
        for index, value in enumerate(rows):
            if _is_missing_scalar(value):
                geometries.append(None)
            elif isinstance(value, Geometry):
                geometries.append(value)
            else:
                raise TypeError(
                    f'pandas factorization returned {type(value).__name__} '
                    f'at position {index}, expected Geometry or missing'
                )
        return cls(GeometryArray(geometries, space=space))

    @classmethod
    def _concat_same_type(
        cls,
        to_concat: Sequence[GeometryExtensionArray],
    ) -> GeometryExtensionArray:
        blocks = list(to_concat)
        if not blocks:
            return cls(GeometryArray([]))
        # Core concat carries the masks (dense sides contribute all-present).
        merged = blocks[0]._geoms.concat(*(block._geoms for block in blocks[1:]))
        return cls(merged)

    @property
    def nbytes(self) -> int:
        return self._geoms.nbytes

    def _formatter(self, boxed: bool = False) -> Callable[[object], str]:
        del boxed
        return lambda value: str(value) if isinstance(value, Geometry) else repr(value)

    def __arrow_array__(self, type: object | None = None) -> object:
        try:
            import pyarrow as pa
        except ModuleNotFoundError as error:
            raise missing_optional_dependency(
                error, 'pyarrow', f'Arrow export requires pyarrow; {_ARROW_INSTALL}'
            ) from error

        array = self._geoms.to_arrow()
        if type is None:
            return array
        try:
            # pandas permits an opaque Arrow cast target; pyarrow stubs require
            # its concrete DataType, so neither checker can express the bridge.
            return array.cast(type)  # type: ignore[type-var]  # pyright: ignore[reportArgumentType]
        except (TypeError, ValueError, pa.ArrowException) as error:
            raise TypeError(
                f'cannot cast gometry geometry Arrow array to {type!r}'
            ) from error


def to_pandas(
    values: GeometryArray[Geometry | None],
    *,
    index: pd.Index | Sequence[Hashable] | None = None,
    name: Hashable | None = None,
) -> pd.Series:
    """Build a pandas Series with ``GeometryDtype`` from a ``GeometryArray``.

    Parameters
    ----------
    values : GeometryArray
        Geometries to wrap (zero-copy; the Series shares the array).
    index, name : optional
        Existing axes retain their dtype. Sequences label rows in order.

    Returns
    -------
    pandas.Series
        A ``gometry.geometry``-dtyped Series.
    """
    from gometry._types import _pandas_index

    return _pd.Series(
        GeometryExtensionArray(values),
        index=None if index is None else _pandas_index(index),
        name=name,
        dtype=GeometryDtype(),
    )
