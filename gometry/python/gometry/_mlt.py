"""MapLibre tile layers retain their local grid and optional vertex and triangle data."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from operator import index
from types import EllipsisType, MappingProxyType
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    Self,
    SupportsIndex,
    TypeAlias,
    Unpack,
    overload,
)

import numpy as np
import numpy.typing as npt

from gometry._lib import (
    Geometry,
    GeometryArray,
    GeometryError,
    InvalidGeometryError,
    RepresentabilityError,
    Space,
    Tile,
    _FeaturePropertyRows,
    _mlt_decode_local,
    _mlt_encode_layer,
    _mlt_encode_local,
    _mlt_encode_ordinates,
    _mlt_prepare_xy_grid,
    _mlt_validate_properties,
    _MLTTopology,
    _snapshot_feature_column,
)
from gometry._types import (
    Buffer,
    FeatureId,
    Features,
    _snapshot_feature_columns,
    _snapshot_feature_ids,
)
from gometry._vector_tile import (
    TileBounds,
    TileOptions,
    _check_tile_options,
    _extent,
    _names,
    _policy,
    locate_grid,
)

if TYPE_CHECKING:
    MLTWireValue: TypeAlias = (
        bool
        | int
        | float
        | str
        | Sequence['MLTWireValue']
        | Mapping[str, 'MLTWireValue']
        | None
    )
else:
    MLTWireValue = Any

MLTPropertyColumn: TypeAlias = Sequence[MLTWireValue] | npt.NDArray[Any]
MLTMeasureEntry: TypeAlias = tuple[
    Literal['vertex', 'triangle'],
    Sequence[str | None] | npt.NDArray[Any],
    Sequence[tuple[int, int] | None],
]


def _mlt_extent(width: int) -> int:
    if not (64 <= width <= 2097152 and width.bit_count() == 1):
        raise GeometryError('MLT v2 extent must be a power of two from 64 to 2097152')
    return width


def _z_exponent(value: SupportsIndex) -> int:
    if isinstance(value, (bool, np.bool_)):
        raise TypeError('z_exponent must be an integer')
    result = index(value)
    if not -3 <= result <= 4:
        raise GeometryError('z_exponent must be between -3 and 4')
    return result


def _readonly(array: np.ndarray) -> np.ndarray:
    # Bytes-backed arrays cannot be made writable by toggling the NumPy flag.
    return np.frombuffer(array.tobytes(), dtype=array.dtype)


def _aligned(values: np.ndarray, valid: np.ndarray | None) -> np.ndarray:
    if valid is None:
        if values.flags.writeable:
            values.setflags(
                write=False
            )  # Owned Rust Vec, with a non-writeable buffer base.
        return values
    full = np.zeros(len(valid), dtype=values.dtype)
    full[valid] = values
    return np.ma.MaskedArray(
        _readonly(full), mask=_readonly(~valid), copy=False, hard_mask=True
    )


class _NullableColumn:
    """Keep decoded values packed until a consumer asks for a row-aligned NumPy array."""

    __slots__ = ('_storage',)

    def __init__(self, values: np.ndarray, valid: np.ndarray) -> None:
        self._storage: tuple[np.ndarray, np.ndarray] | np.ndarray = (values, valid)

    def array(self) -> np.ndarray:
        storage = self._storage
        if isinstance(storage, tuple):
            # Readers may race to align the same immutable pair. Both results own
            # equivalent read-only storage; published views retain their own base.
            storage = _aligned(*storage)
            self._storage = storage
        return storage

    def feature_values(self) -> list[Any]:
        storage = self._storage
        if isinstance(storage, tuple):
            values, valid = storage
            boxed = iter(values.tolist())
            return [next(boxed) if present else None for present in valid.tolist()]
        return _masked_values(storage)


def _decoded_column(
    values: np.ndarray, valid: np.ndarray | None
) -> np.ndarray | _NullableColumn:
    if valid is None:
        return _aligned(values, None)
    return _NullableColumn(values, valid)


def _masked_values(column: np.ndarray) -> list[Any]:
    # The layer admits only 1-D primitive numeric arrays with a row-aligned mask.
    # Avoid MaskedArray.tolist()'s intermediate object array for these inputs.
    assert isinstance(column, np.ma.MaskedArray)
    data = column.data.tolist()
    for i, missing in enumerate(np.ma.getmaskarray(column).tolist()):
        if missing:
            data[i] = None
    return data


def _feature_values(value: Any) -> Any:
    if isinstance(value, _NullableColumn):
        return value.feature_values()
    if isinstance(value, np.ma.MaskedArray):
        return _masked_values(value)
    return value


def _view(value: Any) -> Any:
    if isinstance(value, _NullableColumn):
        value = value.array()
    return value.view() if isinstance(value, np.ndarray) else value


class _Columns(Mapping[str, Any]):
    """Keep array headers private; borrowed public views can change shape but not storage."""

    __slots__ = ('_data',)

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __getitem__(self, key: str) -> Any:
        return _view(self._data[key])

    def feature_values(self) -> dict[str, Any]:
        return {k: _feature_values(v) for k, v in self._data.items()}


def _freeze_nested(value: Any) -> Any:
    if isinstance(value, dict):
        return MappingProxyType({k: _freeze_nested(v) for k, v in value.items()})
    if isinstance(value, (tuple, list)):
        return tuple(_freeze_nested(v) for v in value)
    return value


def _checked_properties(
    columns: Mapping[str, Sequence[Any] | np.ndarray], count: int
) -> _Columns:
    # Features owns provider admission and alignment. The tile codec additionally
    # checks homogeneous list/map shapes and representability before publication.
    out: dict[str, Any] = {}
    generic: dict[str, Any] = {}
    for name, col in columns.items():
        if not isinstance(name, str):
            raise TypeError('MLT property names must be strings')
        if isinstance(col, np.ndarray) and col.dtype.kind in 'biuf':
            if col.ndim != 1 or len(col) != count:
                raise GeometryError(
                    f'column {name!r} must contain one value per feature'
                )
            dtype = col.dtype.newbyteorder('=')
            if dtype.name in {'int16', 'uint16', 'float16'}:
                dtype = np.dtype(
                    {'int16': 'int32', 'uint16': 'uint32', 'float16': 'float32'}[
                        dtype.name
                    ]
                )
            if dtype.name not in {
                'bool',
                'int8',
                'uint8',
                'int32',
                'uint32',
                'int64',
                'uint64',
                'float32',
                'float64',
            }:
                raise TypeError(f'unsupported MLT numeric dtype {col.dtype}')
            data = _readonly(
                np.asarray(
                    col.data if isinstance(col, np.ma.MaskedArray) else col, dtype=dtype
                )
            )
            if isinstance(col, np.ma.MaskedArray):
                mask = np.ma.getmaskarray(col)
                if mask.any():
                    data = np.ma.MaskedArray(
                        data, mask=_readonly(mask), copy=False, hard_mask=True
                    )
            out[name] = data
        else:
            vals, _ = _snapshot_feature_column(col, name, count)
            generic[name] = vals
            out[name] = _freeze_nested(vals)
    if generic:
        _mlt_validate_properties(
            _FeaturePropertyRows.from_columns(generic, count), count
        )
    return _Columns(out)


def _encode_columns(
    columns: _Columns, count: int
) -> tuple[_FeaturePropertyRows, dict[str, Any]]:
    numeric: dict[str, tuple[np.ndarray, np.ndarray | None]] = {}
    generic = {}
    for name, col in columns.items():
        if isinstance(col, np.ma.MaskedArray):
            numeric[name] = (np.asarray(col.data), np.ma.getmaskarray(col))
        elif isinstance(col, np.ndarray):
            numeric[name] = (col, None)
        else:
            if not any(v is not None for v in col):
                raise RepresentabilityError(
                    f'the MLT writer cannot retain the declared all-null column {name!r}'
                )
            generic[name] = col
    if count == 0 and numeric:
        raise RepresentabilityError(
            'cannot retain the numeric schema of a zero-row MLT layer'
        )
    return _snapshot_feature_columns(generic, count), numeric


def _ids(
    values: Iterable[SupportsIndex | None] | None, count: int
) -> np.ndarray | None:
    if values is None:
        return None
    if isinstance(values, np.ma.MaskedArray):
        values = values.tolist()
    ids = _snapshot_feature_ids(values, count)
    numbers = np.zeros(count, dtype=np.uint64)
    mask = np.zeros(count, dtype=np.bool_)
    for row, v in enumerate(ids):
        if v is None:
            mask[row] = True
        elif not isinstance(v, int) or isinstance(v, bool):
            raise TypeError(f'feature {row} ID must be an unsigned integer')
        elif not 0 <= v <= 2**64 - 1:
            raise OverflowError(f'feature {row} ID is outside uint64')
        else:
            numbers[row] = v
    nums = _readonly(numbers)
    return (
        np.ma.MaskedArray(nums, mask=_readonly(mask), copy=False, hard_mask=True)
        if mask.any()
        else nums
    )


class MLTLayer:
    """A tile-local snapshot of feature, vertex and triangle columns.

    Obtain a layer with ``from_mlt`` or ``MLTLayer.from_mesh``. Properties and
    measures are read-only snapshots, not the caller's original containers.
    ``__replace__`` provides checked field edits without copying geometry.
    """

    __slots__ = (
        '_extent',
        '_ids',
        '_measures',
        '_name',
        '_properties',
        '_topology',
        '_version',
    )
    _name: str
    _version: int
    _extent: int
    _ids: np.ndarray | _NullableColumn | None
    _properties: _Columns
    _measures: dict[str, Any]
    _topology: _MLTTopology

    def __new__(cls) -> Self:
        """Use ``from_mlt`` to read a layer or ``from_mesh`` to build an indexed mesh."""
        raise TypeError(
            'read a layer with from_mlt or build one with MLTLayer.from_mesh'
        )

    @classmethod
    def _from_parts(
        cls,
        name: str,
        version: int,
        extent: int,
        ids: np.ndarray | _NullableColumn | None,
        properties: _Columns,
        measures: dict[str, Any],
        topology: _MLTTopology,
    ) -> MLTLayer:
        result = object.__new__(cls)
        result._name, result._version, result._extent = name, version, extent
        result._ids, result._properties, result._measures, result._topology = (
            ids,
            properties,
            measures,
            topology,
        )
        return result

    @property
    def name(self) -> str:
        """Layer name; an explicit output name can rename it on serialization."""
        return self._name

    @property
    def version(self) -> int:
        """Wire version of the decoded layer, or 2 for a new layer."""
        return self._version

    @property
    def extent(self) -> int:
        """Horizontal tile width and height in local grid units."""
        return self._extent

    @property
    def ids(self) -> npt.NDArray[np.uint64] | None:
        """Row-aligned uint64 IDs, masked for missing entries, or None without an ID column."""
        return _view(self._ids)

    @property
    def properties(self) -> Mapping[str, MLTPropertyColumn]:
        """Read-only feature columns. Integers remain exact, including in nullable columns."""
        return self._properties

    @property
    def measures(self) -> Mapping[str, MLTMeasureEntry]:
        """Named vertex or triangle values and one half-open range per feature; None means no run."""
        return MappingProxyType({
            k: (scope, _view(data), spans)
            for k, (scope, data, spans) in self._measures.items()
        })

    def __replace__(
        self,
        *,
        properties: Mapping[str, Sequence[Any] | np.ndarray] | EllipsisType = ...,
        ids: Iterable[SupportsIndex | None] | EllipsisType | None = ...,
    ) -> MLTLayer:
        """Replace whole feature-property or ID columns, retaining the existing local topology."""
        props = (
            self._properties
            if properties is ...
            else _checked_properties(properties, len(self))
        )
        if overlap := props.keys() & self._measures.keys():
            raise GeometryError(
                f'property and measure names overlap: {sorted(overlap)}'
            )
        return self._from_parts(
            self.name,
            self.version,
            self.extent,
            self._ids if ids is ... else _ids(ids, len(self)),
            props,
            self._measures,
            self._topology,
        )

    @classmethod
    def from_mesh(
        cls,
        vertices: Iterable[Sequence[SupportsIndex]],
        triangles: Iterable[Sequence[SupportsIndex]],
        *,
        name: str,
        extent: SupportsIndex = 4096,
        z_exponent: SupportsIndex,
        height_reference: Literal['absolute', 'relative to ground'],
        id: SupportsIndex | None = None,
        properties: Mapping[str, Any] | None = None,
        vertex_values: Mapping[str, Sequence[Any] | np.ndarray] | None = None,
        triangle_values: Mapping[str, Sequence[Any] | np.ndarray] | None = None,
    ) -> MLTLayer:
        """Build a one-feature layer from indexed XYZ vertices on a local integer tile grid.

        Parameters
        ----------
        vertices : iterable of integer triples
            Local X, Y and Z grid coordinates. X grows rightward and Y downward.
        triangles : iterable of integer triples
            Zero-based indices into ``vertices``. Order each face counterclockwise
            when viewed from its front in east/north/up coordinates.
        name : str
            Nonempty layer name.
        extent : int
            Horizontal grid width and height in tile units.
        z_exponent : int
            One vertical grid unit is ``10**z_exponent`` metres. Supported
            exponents range from -3 to 4 inclusive.
        height_reference : {'absolute', 'relative to ground'}
            Heights above mean sea level or above local terrain, respectively.
        id : int or None
            Optional unsigned 64-bit feature identifier.
        properties : mapping or None
            Attributes of this feature, including supported lists and maps.
        vertex_values, triangle_values : mapping or None
            Each name maps to a typed sequence with one value per vertex or
            triangle, not per corner. Names must not collide with properties
            or other measures. Individual entries may not be missing.

        Returns
        -------
        MLTLayer
            One tile-local mesh feature ready for ``to_mlt``.

        Raises
        ------
        GeometryError
            If a triangle references a missing vertex, the grid is invalid,
            or a measure has the wrong length.
        TypeError
            If a name, coordinate, index or measure has an unsupported type.
        OverflowError
            If a coordinate, index, ID or value exceeds its wire range.
        """
        if not isinstance(name, str) or not name:
            raise TypeError('an MLT layer requires a nonempty string name')
        if height_reference not in ('absolute', 'relative to ground'):
            raise GeometryError(
                'height_reference must be absolute or relative to ground'
            )
        width = _mlt_extent(_extent(extent))
        exponent = _z_exponent(z_exponent)
        topo = _MLTTopology.mesh(
            vertices,
            triangles,
            exponent,
            height_reference == 'relative to ground',
        )
        assert topo.triangles is not None
        values = {}
        for scope, mapping, n in [
            ('vertex', vertex_values, len(topo.vertices)),
            ('triangle', triangle_values, len(topo.triangles)),
        ]:
            for k, raw in (mapping or {}).items():
                if k in values or (properties is not None and k in properties):
                    raise GeometryError(f'repeated MLT column name {k!r}')
                if isinstance(raw, (str, bytes)):
                    raise TypeError(
                        f'measure {k!r} must contain one scalar per {scope}'
                    )
                if isinstance(raw, np.ma.MaskedArray) and np.ma.getmaskarray(raw).any():
                    raise GeometryError(
                        f'MLT does not allow individually masked values in measure {k!r}'
                    )
                if isinstance(raw, np.ndarray):
                    arr = np.asarray(raw)
                else:
                    # NumPy's default coercion turns [2**64-1, -1] into rounded floats,
                    # and [True, 1] into integers. Preserve the observed scalar domain.
                    from numbers import Integral

                    seq = tuple(raw)
                    if all(isinstance(v, (bool, np.bool_)) for v in seq):
                        arr = np.array(seq, dtype=np.bool_)
                    elif all(
                        isinstance(v, Integral) and not isinstance(v, (bool, np.bool_))
                        for v in seq
                    ):
                        lo, hi = min(map(int, seq)), max(map(int, seq))
                        if lo < -(2**63) or hi >= 2**64 or (lo < 0 and hi >= 2**63):
                            raise OverflowError(
                                f'measure {k!r} has no lossless 64-bit integer representation'
                            )
                        arr = np.array(
                            seq, dtype=np.uint64 if hi >= 2**63 else np.int64
                        )
                    elif all(
                        (
                            isinstance(v, float)
                            or (isinstance(v, np.floating) and v.dtype.itemsize <= 8)
                        )
                        for v in seq
                    ):
                        arr = np.array(seq, dtype=np.float64)
                    elif all(isinstance(v, str) for v in seq):
                        arr = np.array(seq, dtype=np.str_)
                    else:
                        raise TypeError(f'measure {k!r} must have one scalar type')
                if arr.ndim != 1 or len(arr) != n:
                    raise GeometryError(f'measure {k!r} requires {n} {scope} values')
                data: tuple[str, ...] | np.ndarray
                if arr.dtype.kind == 'U':
                    data = tuple(str(v) for v in arr)
                elif arr.dtype.name in {'int16', 'uint16'}:
                    data = arr.astype(np.int32 if arr.dtype.kind == 'i' else np.uint32)
                elif arr.dtype.name in {
                    'bool',
                    'int8',
                    'uint8',
                    'int32',
                    'uint32',
                    'int64',
                    'uint64',
                    'float32',
                    'float64',
                }:
                    data = arr
                else:
                    raise TypeError(f'unsupported MLT measure dtype {arr.dtype}')
                values[k] = (
                    scope,
                    _readonly(np.asarray(data, dtype=data.dtype.newbyteorder('=')))
                    if isinstance(data, np.ndarray)
                    else data,
                    ((0, n),),
                )
        props = _checked_properties({k: (v,) for k, v in (properties or {}).items()}, 1)
        return cls._from_parts(
            name, 2, width, None if id is None else _ids((id,), 1), props, values, topo
        )

    def __len__(self) -> int:
        return len(self._topology)

    @property
    def geometry_types(self) -> npt.NDArray[np.uint8]:
        """Return a new array of the MLT geometry code for each feature."""
        return self._topology.geometry_types

    @property
    def layout(self) -> Literal['plain', 'tessellated', 'mesh']:
        """Return the representation of this layer's geometry."""
        return self._topology.layout

    @property
    def z_axis(self) -> tuple[int, str] | None:
        """Return the decimal metre exponent and height reference, or None for XY."""
        return self._topology.z_axis

    @property
    def vertices(self) -> npt.NDArray[np.int32]:
        """Read-only signed integer XY or XYZ vertex matrix; rings omit the closing vertex."""
        return self._topology.vertices

    @property
    def triangles(self) -> npt.NDArray[np.uint32] | None:
        """Read-only triangle triples indexing vertices across the layer, or None."""
        return self._topology.triangles

    @property
    def triangle_offsets(self) -> npt.NDArray[np.uint32] | None:
        """Triangle run boundaries per polygon in tessellations, per feature in meshes."""
        return self._topology.triangle_offsets

    @property
    def geometry_offsets(self) -> npt.NDArray[np.uint32] | None:
        """Boundaries of component geometries for mixed and multipart layers, when present."""
        return self._topology.geometry_offsets

    @property
    def part_offsets(self) -> npt.NDArray[np.uint32] | None:
        """Ring or vertex boundaries for parts, when present. Absent for triangle-only layers."""
        return self._topology.part_offsets

    @property
    def ring_offsets(self) -> npt.NDArray[np.uint32] | None:
        """Vertex boundaries of rings in the outline, when present."""
        return self._topology.ring_offsets

    def to_features(
        self,
        *,
        tile: Tile | None = None,
        frame: TileBounds | None = None,
        target_space: Space | None = None,
        tolerance: float | None = None,
        unit: Literal['meters'] | None = None,
    ) -> Features:
        """Materialize ordinary XY features in local tile units, without discarding side data.

        Parameters
        ----------
        tile : Tile or None
            Place the grid on an XYZ tile in Web Mercator.
        frame : TileBounds or None
            Custom planar placement instead of ``tile``. Omit both for local XY.
        target_space : Space or None
            Further transform placed coordinates to this Space.
        tolerance : float or None
            Positional objective for that transformation.
        unit : {'meters'} or None
            Unit for the positional objective.

        Returns
        -------
        Features
            Local or located XY features, with missing property cells exposed
            as None. Coordinates remain local unless you supply a tile or frame.

        Raises
        ------
        RepresentabilityError
            If Features could not retain triangle topology, a vertical reference,
            or a named measure. Read those columns directly from the layer instead.
        """
        if self._measures:
            raise RepresentabilityError(
                'Features cannot retain named vertex or triangle measures'
            )
        if (
            tile is None
            and frame is None
            and any(v is not None for v in (target_space, tolerance, unit))
        ):
            raise TypeError('conversion options require a tile or frame')
        geometries = self._topology.geometries()
        if tile is not None or frame is not None:
            geometries = locate_grid(
                geometries, self.extent, tile, frame, target_space, tolerance, unit
            )
        return Features.from_columns(
            geometries,
            columns=self._properties.feature_values(),
            ids=_feature_values(self._ids),
        )


@overload
def from_mlt(
    data: Buffer,
    *,
    layer: str,
    target_space: None = None,
) -> MLTLayer: ...


@overload
def from_mlt(
    data: Buffer,
    *,
    layers: Iterable[str] | None = None,
    target_space: None = None,
) -> dict[str, MLTLayer]: ...


@overload
def from_mlt(
    data: Buffer,
    *,
    layer: str,
    tile: Tile,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> Features: ...


@overload
def from_mlt(
    data: Buffer,
    *,
    layer: str,
    frame: TileBounds,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> Features: ...


@overload
def from_mlt(
    data: Buffer,
    *,
    tile: Tile,
    layers: Iterable[str] | None = None,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> dict[str, Features]: ...


@overload
def from_mlt(
    data: Buffer,
    *,
    frame: TileBounds,
    layers: Iterable[str] | None = None,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> dict[str, Features]: ...


def from_mlt(
    data: Buffer,
    *,
    layer: str | None = None,
    layers: Iterable[str] | None = None,
    tile: Tile | None = None,
    frame: TileBounds | None = None,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> MLTLayer | dict[str, MLTLayer] | Features | dict[str, Features]:
    """Read uncompressed MLT frames, preserving vertex data, indices and nested properties.

    Parameters
    ----------
    data : buffer
        Uncompressed tile bytes. Decompress HTTP content coding first.
    layer : str or None
        Select one named layer and return it directly.
    layers : iterable of str or None
        Select layers by name. Omit for all supported layers. Mutually exclusive
        with ``layer``. Unknown frame types are skipped.
    tile : Tile or None
        Return located Features in an XYZ tile instead of native layer columns.
    frame : TileBounds or None
        Locate in this custom planar frame instead of an XYZ tile.
    target_space : Space or None
        Optional further conversion after placement. Requires a tile or frame.
    tolerance : float or None
        Positional objective for converting located geometry to a target Space.
    unit : {'meters'} or None
        Unit for the positional objective.

    Returns
    -------
    MLTLayer, Features or dict
        Without placement, retain the native local layer, including Z references,
        measures and triangle indices. With placement, return ordinary Features
        and reject unrepresentable layers. Select one name to return its value
        directly, or omit it for a mapping in wire order.

    Raises
    ------
    ParseError
        If framing or the selected layer data are malformed.
    KeyError
        If a requested layer is not in the tile.
    TypeError
        If the input is not a byte buffer or the selection is invalid.
    """
    if tile is not None and frame is not None:
        raise TypeError('choose only one tile or frame')
    if tile is not None and not isinstance(tile, Tile):
        raise TypeError('tile must be a Tile')
    if frame is not None and not isinstance(frame, TileBounds):
        raise TypeError('frame must be a TileBounds')
    located = tile is not None or frame is not None
    if not located and (
        target_space is not None or tolerance is not None or unit is not None
    ):
        raise TypeError('conversion options require a tile or frame')
    if target_space is not None and not isinstance(target_space, Space):
        raise TypeError('target_space must be a Space')
    if layer is not None and layers is not None:
        raise TypeError('layer and layers are mutually exclusive')
    if layer is not None and not isinstance(layer, str):
        raise TypeError('layer must be a string')
    selected = [layer] if layer is not None else _names(layers, 'layers')
    if located:
        placed = {}
        for r in _mlt_decode_local(data, selected, True):
            geometry = locate_grid(
                r['geometry'], r['extent'], tile, frame, target_space, tolerance, unit
            )
            cols = r['properties']
            for k, values in r['nested'].items():
                cols[k] = _snapshot_feature_column(values, k, len(geometry))[0]
            rows = _FeaturePropertyRows.from_columns(cols, len(geometry))
            ids = r['ids']
            placed[r['name']] = Features._from_property_rows(
                geometry, rows, ids, 'id' if ids is not None else None
            )
        return placed[layer] if layer is not None else placed
    result = {}
    for r in _mlt_decode_local(data, selected):
        props = {
            k: _decoded_column(*v)
            if len(v) == 2 and isinstance(v[0], np.ndarray)
            else v
            for k, v in r['properties'].items()
        }
        props.update((key, _freeze_nested(rows)) for key, rows in r['nested'].items())
        measures = {}
        for k, (scope, data, spans) in r['measures'].items():
            if isinstance(data, np.ndarray) and data.flags.writeable:
                data.setflags(write=False)
            measures[k] = (scope, data, tuple(spans))
        value = MLTLayer._from_parts(
            r['name'],
            r['version'],
            r['extent'],
            None if r['ids'] is None else _decoded_column(*r['ids']),
            _Columns(props),
            measures,
            r['topology'],
        )
        result[value.name] = value
    return result[layer] if layer is not None else result


@overload
def to_mlt(
    values: MLTLayer,
    *,
    layer: str | None = None,
) -> bytes: ...
@overload
def to_mlt(
    values: Features,
    *,
    layer: str,
    tile: None = None,
    frame: None = None,
    z_exponent: SupportsIndex | None = None,
    height_reference: Literal['absolute', 'relative to ground'] | None = None,
    m_name: str | None = None,
    extent: SupportsIndex = ...,
) -> bytes: ...
@overload
def to_mlt(
    values: Features,
    *,
    layer: str,
    tile: Tile,
    frame: None = None,
    z_exponent: None = None,
    height_reference: None = None,
    m_name: None = None,
    **options: Unpack[TileOptions],
) -> bytes: ...
@overload
def to_mlt(
    values: Features,
    *,
    layer: str,
    tile: None = None,
    frame: TileBounds,
    z_exponent: None = None,
    height_reference: None = None,
    m_name: None = None,
    **options: Unpack[TileOptions],
) -> bytes: ...
@overload
def to_mlt(
    values: Mapping[str, Features | MLTLayer],
    *,
    layer: None = None,
    tile: Tile | None = None,
    frame: TileBounds | None = None,
    z_exponent: SupportsIndex | None = None,
    height_reference: Literal['absolute', 'relative to ground'] | None = None,
    m_name: str | None = None,
    **options: Unpack[TileOptions],
) -> bytes: ...
def to_mlt(
    values: Features | MLTLayer | Mapping[str, Features | MLTLayer],
    *,
    layer: str | None = None,
    tile: Tile | None = None,
    frame: TileBounds | None = None,
    z_exponent: SupportsIndex | None = None,
    height_reference: Literal['absolute', 'relative to ground'] | None = None,
    m_name: str | None = None,
    **options: Unpack[TileOptions],
) -> bytes:
    """Encode feature layers as one uncompressed experimental MLT v2 tile.

    Parameters
    ----------
    values : Features, MLTLayer or mapping
        One layer or a mapping from names to layers. Local feature inputs
        use signed integer XY coordinates. An MLTLayer owns its grid and
        vertical reference. In a mixed mapping preparation settings apply only to
        the Features inputs; names in the mapping are the output names.
    layer : str or None
        Required name for a single Features input. An MLTLayer defaults to
        its own name. Omit for a mapping.
    tile : Tile or None
        Place world XY features on an XYZ Web Mercator grid.
    frame : TileBounds or None
        Place world XY features on a custom planar grid instead of ``tile``.
        Omit both to encode already-local coordinates with no CRS or epoch.
    z_exponent : int or None
        For local XYZ features, one wire unit is ``10**z_exponent`` metres.
        Input Z is a height in metres and must be exactly representable.
    height_reference : {'absolute', 'relative to ground'} or None
        Mean sea level or terrain-relative height. Supply with ``z_exponent``.
    m_name : str or None
        Name for a local geometry's M values. Each measured vertex gets one
        floating-point value; a feature without M has a missing run. A ring
        stores its closing vertex only once. Z and M follow their vertices
        when polygon winding changes.
    extent : int, optional
        Horizontal tile width and height in local grid units for local
        Features. MLT v2 requires a power of two from 64 through 2,097,152.
    **options
        XY grid settings: extent, buffer, clipping, collapse and simplification,
        as for ``mvt_prepare``. Only ``extent`` applies to local Features.
        MLT v2 requires a power of two from 64 through 2,097,152.

    Returns
    -------
    bytes
        A v2 tile. An empty mapping yields no frames; named empty XY layers
        retain their names and extents. Use invalidatable caches and readers
        that can be updated with this experimental format.

    Raises
    ------
    CRSError
        If local coordinates carry a CRS or epoch, or a transformation fails.
    GeometryError
        If the geometry is not representable on the requested tile grid.
    RepresentabilityError
        If a rewrite would discard a polygon's stored tessellation.
    TypeError
        For conflicting grid options or incompatible property types.
    OverflowError
        If an integer exceeds the supported range.
    """
    if (z_exponent is None) != (height_reference is None):
        raise TypeError('supply z_exponent and height_reference together')
    if height_reference not in (None, 'absolute', 'relative to ground'):
        raise GeometryError('height_reference must be absolute or relative to ground')
    axis = (
        None
        if z_exponent is None
        else (_z_exponent(z_exponent), height_reference == 'relative to ground')
    )
    if m_name is not None and (not isinstance(m_name, str) or not m_name):
        raise TypeError('m_name must be a nonempty string')
    ordinates = axis is not None or m_name is not None
    if ordinates and (tile is not None or frame is not None):
        raise TypeError(
            'annotated Z or M requires tile-local features; XY clipping cannot preserve vertex measures'
        )
    if isinstance(values, MLTLayer) and layer is None:
        layer = values.name
    if isinstance(values, (MLTLayer, Features)):
        if not isinstance(layer, str):
            raise TypeError('a single layer requires a string layer= name')
        named: Mapping[str, Features | MLTLayer] = {layer: values}
    elif isinstance(values, Mapping):
        if layer is not None:
            raise TypeError('layer= is only valid for a single layer')
        named = values
    else:
        raise TypeError(
            'values must be Features, MLTLayer, or a mapping of named layers'
        )
    if tile is not None and frame is not None:
        raise TypeError('choose only one tile or frame')
    if tile is not None and not isinstance(tile, Tile):
        raise TypeError('tile must be a Tile')
    if frame is not None and not isinstance(frame, TileBounds):
        raise TypeError('frame must be a TileBounds')
    if tile is None and frame is None and options.keys() - {'extent'}:
        raise TypeError('tile-local features accept only extent')
    _check_tile_options(options)
    policy = _policy(**options)
    _mlt_extent(policy.extent)
    target = (
        frame.space
        if frame is not None
        else Space(crs=3857, model='planar')
        if tile is not None
        else None
    )
    if (target is not None or options or ordinates) and not any(
        isinstance(v, Features) for v in named.values()
    ):
        raise TypeError('preparation options require at least one Features layer')
    chunks = []
    for name, features in named.items():
        if not isinstance(name, str) or not name:
            raise TypeError('an MLT layer requires a nonempty string name')
        if isinstance(features, MLTLayer):
            count = len(features)
            generic, numeric = _encode_columns(features._properties, count)
            chunks.append(
                _mlt_encode_layer(
                    name,
                    features.extent,
                    features._topology,
                    generic,
                    numeric,
                    _snapshot_feature_ids(features.ids, count),
                    features._measures,
                )
            )
            continue
        if not isinstance(features, Features):
            raise TypeError('layers must map names to Features or MLTLayer')
        prepared: GeometryArray[Geometry | None]
        ids: Sequence[FeatureId]
        if target is not None:
            geoms = features.geometries
            invalid = np.flatnonzero(
                ~geoms.is_valid & ~(geoms.is_empty | geoms.is_missing)
            )
            if invalid.size:
                raise InvalidGeometryError(f'feature {int(invalid[0])} is invalid')
            prepared, ix = _mlt_prepare_xy_grid(
                geoms,
                target,
                None if frame is None else frame.bounds,
                None if tile is None else (tile.zoom, tile.x, tile.y),
                policy.extent,
                policy.buffer.to_bytes((policy.buffer.bit_length() + 7) // 8, 'little'),
                policy.clip,
                policy.on_collapse == 'raise',
                policy.tolerance,
                policy.method == 'dp',
            )
            # Keep the source column backing; only align selected properties and IDs.
            rows = tuple(ix)
            props = features._properties._take(rows)
            ids = tuple(features.ids[i] for i in rows)
        else:
            prepared, props, ids = (
                features.geometries,
                features._properties,
                features.ids,
            )
        if ordinates:
            chunks.append(
                _mlt_encode_ordinates(
                    name, prepared, props, ids, policy.extent, axis, m_name
                )
            )
        else:
            chunks.append(_mlt_encode_local(name, prepared, props, ids, policy.extent))
    return b''.join(chunks)
