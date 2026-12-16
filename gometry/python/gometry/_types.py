"""Private typed structures and token vocabularies of the ``gometry._lib`` API.

This is the private single source of truth for stub token aliases, protocols,
and structured return types. The top-level facade and native stub
(``gometry/_lib.pyi``) import it. NumPy is an unconditional runtime dependency
and is imported here eagerly for precise ``ndarray`` spellings
(``BoolArray`` / ``Float64Array``).

Do not redeclare these types elsewhere. Public users receive them through
precise signatures rather than a separate annotation catalog. Public re-exports from this module are the cross-grid protocol ``Cell``,
the single-feature record ``Feature``, and the structured result records
``Extremes``, ``Features``, ``PolygonizeResult``, and ``TriangleMesh``.
"""

# Features must remain explicitly unhashable; mypy needs a narrow assignment
# ignore for this runtime contract, while pyright does not.
# pyright: reportUnnecessaryTypeIgnoreComment=false
# NumPy arrays expose SupportsIndex regardless of rank; rank-aware overloads
# precede scalar overloads to match runtime selection.
# pyright: reportOverlappingOverload=false

from __future__ import annotations

import itertools
import math
import operator
import sys
from collections.abc import Callable, Hashable, Iterable, Iterator, Mapping, Sequence
from types import EllipsisType  # ruff: ignore[typing-only-standard-library-import] — core runtime annotations
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    ForwardRef,
    Generic,
    Literal,
    NamedTuple,
    Never,
    NotRequired,
    Protocol,
    Self,
    SupportsFloat,
    SupportsIndex,
    TypeAlias,
    TypedDict,
    TypeVar,
    cast,
    overload,
)

import numpy as np
import numpy.typing as npt

if sys.version_info >= (3, 12):
    from collections.abc import Buffer
else:  # Python 3.11: Buffer predates collections.abc
    from typing_extensions import Buffer

if sys.version_info >= (3, 13):
    from types import CapsuleType
else:  # Python 3.11 and 3.12 predate types.CapsuleType
    from typing_extensions import CapsuleType

# NumPy is core: precise array aliases are real at runtime and for checkers.
BoolArray: TypeAlias = npt.NDArray[np.bool_]
Float64Array: TypeAlias = npt.NDArray[np.float64]
# A 0-D NumPy array follows the scalar native numeric path. Ordinary NDArray
# aliases erase shape, so only an explicitly shaped value earns scalar returns.
ScalarFloatArray: TypeAlias = np.ndarray[
    tuple[()],
    np.dtype[np.floating[Any] | np.signedinteger[Any] | np.unsignedinteger[Any]],
]
# Python and NumPy numeric scalar values accepted by the native f64 boundary.
FloatScalar: TypeAlias = (
    float | np.floating[Any] | np.signedinteger[Any] | np.unsignedinteger[Any]
)
# Epochs use Python's numeric conversion protocols while retaining the NumPy
# scalar and zero-dimensional array inputs supported by the native boundary.
# This private alias is shared by `_lib.pyi` and optional Python adapters.
_EpochInput: TypeAlias = SupportsFloat | SupportsIndex | FloatScalar | ScalarFloatArray  # ruff: ignore[unused-private-type-alias]

if TYPE_CHECKING:
    from datetime import date, datetime, time, timedelta
    from decimal import Decimal
    from os import PathLike
    from typing import BinaryIO

    # Static consumers see the nominal optional dependency types. Runtime
    # aliases for those external types remain forward references until a caller
    # supplies the corresponding modules and symbol names. Arrow C capsules
    # intentionally remain opaque objects.
    import geopandas as gpd
    import pandas as pd
    import polars as pl
    import pyarrow as pa
    from pyproj import (
        CRS as PyprojCrs,  # ruff: ignore[constant-imported-as-non-constant] — CRS is a class, not a constant
    )
    from pyproj.aoi import AreaOfInterest as PyprojAreaOfInterest

    from gometry._lib import ArrowValue, _ArrowColumn

    PyArrowArray: TypeAlias = pa.Array | pa.ExtensionArray
    PyArrowChunkedArray: TypeAlias = pa.ChunkedArray
    PyArrowNativeFile: TypeAlias = pa.NativeFile
    PyArrowTable: TypeAlias = pa.Table
    PyArrowRecordBatch: TypeAlias = pa.RecordBatch
    PyArrowRecordBatchReader: TypeAlias = pa.RecordBatchReader
    PyArrowCapsule: TypeAlias = object
    PyArrowSchemaCapsule: TypeAlias = object
    GeoPandasDataFrame: TypeAlias = gpd.GeoDataFrame
    GeoPandasSeries: TypeAlias = gpd.GeoSeries
    PandasDataFrame: TypeAlias = pd.DataFrame
    PandasSeries: TypeAlias = pd.Series
    PandasIndex: TypeAlias = pd.Index
    PolarsDataFrame: TypeAlias = pl.DataFrame
    PolarsSeries: TypeAlias = pl.Series
else:
    PyArrowArray: TypeAlias = ForwardRef('pa.Array | pa.ExtensionArray')
    PyArrowChunkedArray: TypeAlias = ForwardRef('pa.ChunkedArray')
    PyArrowNativeFile: TypeAlias = ForwardRef('pa.NativeFile')
    PyArrowTable: TypeAlias = ForwardRef('pa.Table')
    PyArrowRecordBatch: TypeAlias = ForwardRef('pa.RecordBatch')
    PyArrowRecordBatchReader: TypeAlias = ForwardRef('pa.RecordBatchReader')
    PyArrowCapsule: TypeAlias = object
    PyArrowSchemaCapsule: TypeAlias = object
    GeoPandasDataFrame: TypeAlias = ForwardRef('gpd.GeoDataFrame')
    GeoPandasSeries: TypeAlias = ForwardRef('gpd.GeoSeries')
    PandasDataFrame: TypeAlias = ForwardRef('pd.DataFrame')
    PandasSeries: TypeAlias = ForwardRef('pd.Series')
    PandasIndex: TypeAlias = ForwardRef('pd.Index')
    PolarsDataFrame: TypeAlias = ForwardRef('pl.DataFrame')
    PolarsSeries: TypeAlias = ForwardRef('pl.Series')
    PyprojCrs: TypeAlias = ForwardRef('pyproj.CRS')
    PyprojAreaOfInterest: TypeAlias = ForwardRef('pyproj.aoi.AreaOfInterest')

from gometry._lib import (
    CellArray,
    Geometry,
    GeometryArray,
    GeometryError,
    LineString,
    ListArray,
    ParseError,
    Point,
    Polygon,
    _iter_feature_rows,
    _snapshot_feature_rows,
    _snapshot_feature_value,
)
from gometry._lib import (
    _expose_feature_value as exposed_value,
)
from gometry._lib import (
    _FeaturePropertyColumn as PropertyColumn,
)
from gometry._lib import (
    _FeaturePropertyRows as PropertyRows,
)
from gometry._lib import (
    _thaw_feature_value as mutable_value,
)


def mapping_as_dict(value: Any) -> dict[Any, Any]:
    """Copy a mapping via ``keys()`` while rejecting duplicate keys.

    Matches ``dict(value)`` key enumeration: iterate ``keys()`` through the
    iterator protocol (accepts ``__iter__`` *and* legacy ``__getitem__``
    sequences), then ``value[key]``. Rejects repeated keys. Exact ``dict``
    instances take a shallow-copy fast path.
    """
    if type(value) is dict:
        return dict(value)
    keys_fn = getattr(value, 'keys', None)
    if keys_fn is None or not callable(keys_fn):
        raise TypeError('expected a mapping')
    keys: Any = keys_fn()
    # str/bytes are iterable of characters — not a key stream.
    if isinstance(keys, (str, bytes, bytearray)):
        raise TypeError('mapping keys() must return an iterable of keys')
    # iter() accepts legacy __getitem__ sequences that ABC Iterable rejects
    # (same as builtin dict(mapping)).
    try:
        key_iter = iter(keys)
    except TypeError:
        raise TypeError('mapping keys() must return an iterable of keys') from None
    out: dict[Any, Any] = {}
    for key in key_iter:
        if key in out:
            raise GeometryError('mapping has duplicate key')
        out[key] = value[key]
    return out


if TYPE_CHECKING:
    if sys.version_info >= (3, 15):
        from typing import TypeVar as _DefaultTypeVar
    else:
        from typing_extensions import TypeVar as _DefaultTypeVar

    _ExtremeT = _DefaultTypeVar('_ExtremeT', default=Point)
    _GeoJsonInterfaceT_co = _DefaultTypeVar(
        '_GeoJsonInterfaceT_co',
        bound=Mapping[str, Any],
        covariant=True,
        default=Mapping[str, Any],
    )
    _GroupMissingT_co = _DefaultTypeVar(
        '_GroupMissingT_co',
        Never,
        None,
        covariant=True,
        default=Never,
    )
    _FeatureG_co = _DefaultTypeVar(
        '_FeatureG_co', bound=Geometry | None, covariant=True, default=Geometry | None
    )
    _FeatureV_co = _DefaultTypeVar('_FeatureV_co', covariant=True, default=object)
    _FeatureId_co = _DefaultTypeVar(
        '_FeatureId_co',
        bound=str | int | float,
        covariant=True,
        default=str | int | float,
    )
else:
    _ExtremeT = TypeVar('_ExtremeT')
    _GeoJsonInterfaceT_co = TypeVar(
        '_GeoJsonInterfaceT_co',
        bound=Mapping[str, Any],
        covariant=True,
    )
    _GroupMissingT_co = TypeVar('_GroupMissingT_co', covariant=True)
    _FeatureG_co = TypeVar('_FeatureG_co', bound=Geometry | None, covariant=True)
    _FeatureV_co = TypeVar('_FeatureV_co', covariant=True)
    _FeatureId_co = TypeVar('_FeatureId_co', bound=str | int | float, covariant=True)


class SupportsArrowArray(Protocol):
    """An object exporting Arrow C Data ``(schema, array)`` capsules.

    Gometry passes only a schema capsule or ``None``, so exporters that
    accept nothing wider (pyarrow's typed stubs) still conform.
    """

    def __arrow_c_array__(
        self, requested_schema: CapsuleType | None = None, /
    ) -> tuple[PyArrowCapsule, PyArrowCapsule]: ...


class SupportsArrowStream(Protocol):
    """An object exporting an Arrow C stream capsule."""

    def __arrow_c_stream__(
        self, requested_schema: CapsuleType | None = None, /
    ) -> PyArrowCapsule: ...


_ArrowColumnInput: TypeAlias = SupportsArrowArray | SupportsArrowStream

if TYPE_CHECKING:
    _NewFeatureG = _DefaultTypeVar(
        '_NewFeatureG', bound=Geometry | None, default=Geometry | None
    )
    _NewFeatureV = _DefaultTypeVar('_NewFeatureV', default=object)
    _NewFeatureId = _DefaultTypeVar(
        '_NewFeatureId', bound=str | int | float, default=str | int | float
    )
    _FeatureScalar: TypeAlias = (
        bool
        | int
        | float
        | str
        | bytes
        | date
        | datetime
        | time
        | timedelta
        | Decimal
        | ArrowValue
        | None
    )
    _FeatureValue: TypeAlias = (
        _FeatureScalar
        | Geometry
        | np.datetime64
        | np.timedelta64
        | np.longdouble
        | tuple['_FeatureValue', ...]
        | Mapping[str, '_FeatureValue']
    )
    _FeatureInput: TypeAlias = (
        _FeatureScalar
        | Geometry
        | pa.Scalar[Any]
        | np.generic
        | list['_FeatureInput']
        | tuple['_FeatureInput', ...]
        | Mapping[str, '_FeatureInput']
    )
    _FeatureScalarT = _DefaultTypeVar(
        '_FeatureScalarT', bound=_FeatureScalar, default=_FeatureScalar
    )
    _FeatureIdInput: TypeAlias = str | int | float | np.integer[Any] | np.floating[Any]
    _FeatureIdArray: TypeAlias = (
        _ArrowColumnInput
        | np.ndarray[Any, np.dtype[np.integer[Any] | np.floating[Any]]]
    )
    _IntArray0D: TypeAlias = np.ndarray[
        tuple[()], np.dtype[np.signedinteger[Any] | np.unsignedinteger[Any]]
    ]
    _IntArray1D: TypeAlias = np.ndarray[
        tuple[int], np.dtype[np.signedinteger[Any] | np.unsignedinteger[Any]]
    ]
    _IntArrayUnknownRank: TypeAlias = np.ndarray[
        tuple[int, ...], np.dtype[np.signedinteger[Any] | np.unsignedinteger[Any]]
    ]
    _BoolArray1D: TypeAlias = np.ndarray[tuple[int], np.dtype[np.bool_]]
else:
    _NewFeatureG = TypeVar('_NewFeatureG', bound=Geometry | None)
    _NewFeatureV = TypeVar('_NewFeatureV')
    _NewFeatureId = TypeVar('_NewFeatureId', bound=str | int | float)
    _FeatureScalarT = TypeVar('_FeatureScalarT')

__all__ = [
    'ArrowEncoding',
    'BufferSide',
    'CapStyle',
    'Cell',
    'CellRule',
    'CoordinateAxes',
    'CrsAreaBounds',
    'CrsAreaInput',
    'CrsAreaOfInterestLike',
    'CrsAreaOfUse',
    'CrsAuthorityObject',
    'CrsAxisInfo',
    'CrsCacheBucketInfo',
    'CrsCacheInfo',
    'CrsCatalogInfo',
    'CrsCatalogKind',
    'CrsCelestialBodyInfo',
    'CrsCfAxisInfo',
    'CrsCfInfo',
    'CrsComparison',
    'CrsCoordinateOperationInfo',
    'CrsDatabaseKind',
    'CrsDatumInfo',
    'CrsDomainInfo',
    'CrsEllipsoidCatalogInfo',
    'CrsEllipsoidInfo',
    'CrsEngineInfo',
    'CrsGridDatabaseInfo',
    'CrsGridInfo',
    'CrsIdentifyCandidate',
    'CrsInfo',
    'CrsInput',
    'CrsKind',
    'CrsMethodInfo',
    'CrsOperationInfo',
    'CrsOperationParameterInfo',
    'CrsPrimeMeridianCatalogInfo',
    'CrsPrimeMeridianInfo',
    'CrsProjOperationCatalogInfo',
    'CrsProjectionFactors',
    'CrsProjectionFactorsBatch',
    'CrsRuntimeConfig',
    'CrsUnitInfo',
    'DistanceUnit',
    'Extremes',
    'Feature',
    'FeatureId',
    'Features',
    'FloatColumn',
    'FloatInput',
    'GeoJsonFeature',
    'GeoJsonFeatureCollection',
    'GeoJsonFeatureNonNull',
    'GeoJsonGeometry',
    'GeoJsonPosition',
    'GeoPandasSeries',
    'GeometryType',
    'GridOrigin',
    'JoinStyle',
    'LineReferenceBasis',
    'NavigationPath',
    'NestedCoordinates',
    'OffsetMode',
    'Origin',
    'PandasDataFrame',
    'PandasIndex',
    'PandasSeries',
    'ParseFormat',
    'PolarsSeries',
    'PolygonizeResult',
    'Predicate',
    'PyArrowArray',
    'PyArrowCapsule',
    'PyArrowChunkedArray',
    'PyArrowNativeFile',
    'PyArrowRecordBatch',
    'PyArrowRecordBatchReader',
    'PyArrowTable',
    'PyprojAreaOfInterest',
    'PyprojCrs',
    'RepairMethod',
    'SimplifyMethod',
    'SmoothMethod',
    'SpatialCurve',
    'SupportsArrowArray',
    'SupportsArrowStream',
    'SupportsGeoInterface',
    'SupportsToWkt',
    'SymmetricPredicate',
    'SymmetricTopologicalPredicate',
    'TopologicalPredicate',
    'TransformDirection',
    'TriangleMesh',
    'TriangleMeshMethod',
    'TriangulationMethod',
    'VoronoiOutput',
    'WktAxisRule',
    'WktVersion',
]

#: Arrow export encoding: native GeoArrow where possible or forced WKB.
ArrowEncoding: TypeAlias = Literal['auto', 'wkb']
#: How ``coverage_clean`` assigns a region covered by more than one row.
CoverageOverlapRule: TypeAlias = Literal[
    'longest_border', 'max_area', 'min_area', 'min_index'
]
#: End-cap shape for ``buffer``.
CapStyle: TypeAlias = Literal['round', 'flat', 'square']
#: Which side(s) of lineal input ``buffer`` grows.
BufferSide: TypeAlias = Literal['both', 'left', 'right']
#: Whole-input visible offset support or the untrimmed construction walk.
OffsetMode: TypeAlias = Literal['clean', 'raw']

#: Simplification algorithm for ``simplify`` / ``coverage_simplify``:
#: ``'vw'`` (Visvalingam-Whyatt, area-based) or ``'dp'`` (Douglas-Peucker,
#: distance-based).
SimplifyMethod: TypeAlias = Literal['vw', 'dp']
#: Line and polygon boundary smoothing algorithm: ``'chaikin'`` (corner-cutting
#: quadratic B-spline) or ``'catmull_rom'`` (centripetal interpolating cubic).
SmoothMethod: TypeAlias = Literal['chaikin', 'catmull_rom']
#: Triangulation policy for indexed planar faces from ``triangle_mesh``.
TriangleMeshMethod: TypeAlias = Literal['auto', 'earcut', 'constrained']
#: Triangulation kernel selected by ``Geometry.triangulate``.
TriangulationMethod: TypeAlias = Literal['earcut', 'delaunay', 'constrained']
#: Space-filling curve selected by ``GeometryArray.spatial_key`` and ``sort_by_spatial_key``.
SpatialCurve: TypeAlias = Literal['hilbert', 'morton']
#: Distance or stored-M stationing selected by the ``line_*`` reference methods.
LineReferenceBasis: TypeAlias = Literal['distance', 'm']
#: Route model for point navigation and ``segmentize``. ``'geodesic'`` follows
#: the shortest ellipsoidal path; ``'rhumb'`` follows a constant-bearing route.
NavigationPath: TypeAlias = Literal['geodesic', 'rhumb']
#: Corner join shape for ``buffer``.
JoinStyle: TypeAlias = Literal['round', 'miter', 'bevel']
#: Voronoi clipping mode (a ``Polygon`` clip is passed as the geometry itself).
#: Geometry representation returned by ``Geometry.voronoi`` and
#: ``GeometryArray.voronoi``.
VoronoiOutput: TypeAlias = Literal['polygons', 'edges']
#: Which grid cells a coverage materializes (the tiling rule), strictest to
#: loosest — uniform across H3, S2, geohash, and tiles.
CellRule: TypeAlias = Literal['center', 'within', 'overlap', 'bbox']


class Cell(Protocol):
    """One cell of a discrete global grid — the uniform surface every cell
    class (``H3Cell``, ``S2Cell``, ``GeohashCell``, ``Tile``) satisfies
    structurally, without inheriting it. Annotate grid-system-agnostic code
    with this protocol:

    ```python
    import gometry as gm

    def ring_area(cell: gm.Cell) -> float:
        return sum(neighbor.area for neighbor in cell.neighbors)
    ```

    Each system keeps its own named depth property (``resolution``, ``level``,
    ``precision``, ``zoom``) alongside the uniform ``depth`` property;
    ``parent``/``children`` accept the depth positionally, defaulting to one
    step coarser/finer.

    ``contains``/``intersects`` are typed to accept a cell or its ``token``.
    Numeric-id systems also accept ``int`` ids on the concrete classes; the
    protocol leaves that out so token-based systems satisfy it too.
    """

    @property
    def depth(self) -> int:
        """Hierarchy depth of this cell (resolution, level, precision, or zoom).

        Returns
        -------
        int
            Non-negative hierarchy depth in the cell's grid system.
        """
        ...

    @property
    def token(self) -> str:
        """The cell id in its system's canonical lowercase text form.

        Returns
        -------
        str
            Canonical text for this cell.
        """
        ...

    @property
    def center(self) -> Point:
        """Cell center as a longitude/latitude ``Point`` in the grid's complete WGS 84 Space.

        Returns
        -------
        Point
            The center in longitude/latitude coordinates.
        """
        ...

    @property
    def polygon(self) -> Polygon:
        """The cell as a filled WGS 84 ``Polygon`` (lon/lat).

        H3 and S2 use Spherical Space with great-circle edges. Geohash and
        tile cells use Chart Space with straight meridian and parallel edges.

        Returns
        -------
        Polygon
            The filled cell boundary in longitude/latitude coordinates.
        """
        ...

    @property
    def neighbors(self) -> CellArray[Self]:
        """The edge-adjacent cells at this cell's depth.

        How many there are is system-specific, and can vary with position:
        six around an H3 hexagon but five around a pentagon, four for S2,
        eight for geohash away from the poles.

        Returns
        -------
        CellArray[Self]
            The edge-adjacent cells at the same depth.
        """
        ...

    @property
    def area(self) -> float:
        """Area of the cell in square meters, using its grid's area model.

        H3 and S2 use an authalic sphere; geohash and tile use the WGS 84
        ellipsoidal area of their lon/lat rectangle.

        Returns
        -------
        float
            Area in square meters.
        """
        ...

    def parent(self, depth: int | None = None, /) -> Self:
        """Parent cell at a coarser depth, one step coarser by default.

        Parameters
        ----------
        depth : int or None, optional, default None
            Requested parent depth; ``None`` selects one step coarser.

        Returns
        -------
        Self
            The ancestor at the requested depth.
        """
        ...

    def children(self, depth: int | None = None, /) -> CellArray[Self]:
        """Child cells at a finer depth, one step finer by default.

        Parameters
        ----------
        depth : int or None, optional, default None
            Requested child depth; ``None`` selects one step finer.

        Returns
        -------
        CellArray[Self]
            The cells at the requested depth.
        """
        ...

    def children_count(self, depth: int | None = None, /) -> int:
        """Count descendants at a finer depth without materializing them.

        Parameters
        ----------
        depth : int or None, optional, default None
            Requested child depth; ``None`` selects one step finer.

        Returns
        -------
        int
            Number of cells at the requested depth.
        """
        ...

    def contains(self, other: Self | str) -> bool:
        """Whether this cell is, or is an ancestor of, ``other``.

        Parameters
        ----------
        other : Self or str
            A cell or its canonical token.

        Returns
        -------
        bool
            Whether ``other`` is this cell or one of its descendants.
        """
        ...

    def intersects(self, other: Self | str) -> bool:
        """Whether either cell hierarchically contains the other.

        This compares cell IDs. Use ``gometry.intersects`` on the cells'
        ``polygon`` geometries to test their closed geographic support.

        Parameters
        ----------
        other : Self or str
            A cell or its canonical token.

        Returns
        -------
        bool
            Whether the two cells overlap hierarchically.
        """
        ...


# Every coordinate has X/Y. Layout selection can pad the extra slots only.
_CoordinateTuple: TypeAlias = (
    tuple[float, float]
    | tuple[float, float, float | None]
    | tuple[float, float, float | None, float | None]
)

#: Topology-preserving nested coordinate payload from ``Coordinates.to_nested``.
#: A point is a flat ``list[float]``; lines/multipoints are lists of ordinate
#: tuples; polygons nest rings; multiparts and arrays nest further. An empty
#: MultiPoint member is ``()``. ``None`` represents missing geometry rows and
#: absent Z/M in a selected layout.
NestedCoordinates: TypeAlias = (
    list[float | None]
    | list[_CoordinateTuple | tuple[()]]
    | list['NestedCoordinates | None']
)

#: Canonical CRS kind token returned by ``CRS.kind`` / ``CrsInfo['kind']``
#: (``crs_type_name`` output for CRS objects).
CrsKind: TypeAlias = Literal[
    'geographic_2d',
    'geographic_3d',
    'geographic',
    'geocentric',
    'projected',
    'vertical',
    'compound',
    'temporal',
    'engineering',
    'bound',
    'other',
    'unknown',
]

#: ``kind=`` filter accepted by ``gm.crs_catalog``
#: (``CrsObjectKind::parse_crs`` — CRS types only).
CrsCatalogKind: TypeAlias = Literal[
    'crs',
    'geodetic',
    'geographic',
    'geographic_2d',
    'geographic_3d',
    'geocentric',
    'projected',
    'vertical',
    'compound',
    'temporal',
    'engineering',
    'bound',
    'other',
]

#: ``kind=`` filter accepted by ``gm.crs_codes`` (``CrsObjectKind::parse`` — full
#: PROJ database object vocabulary, including non-CRS kinds and aliases).
CrsDatabaseKind: TypeAlias = (
    CrsCatalogKind
    | Literal[
        'derived_projected_crs',
        'ellipsoid',
        'prime_meridian',
        'geodetic_reference_frame',
        'dynamic_geodetic_reference_frame',
        'vertical_reference_frame',
        'dynamic_vertical_reference_frame',
        'datum_ensemble',
        'temporal_datum',
        'engineering_datum',
        'parametric_datum',
        'conversion',
        'transformation',
        'concatenated_operation',
        'other_coordinate_operation',
    ]
)

#: Direction of a CRS coordinate operation.
TransformDirection: TypeAlias = Literal['forward', 'inverse']
#: Predicates that never take a distance parameter.
TopologicalPredicate: TypeAlias = Literal[
    'intersects',
    'contains',
    'contains_properly',
    'covers',
    'within',
    'covered_by',
    'equals',
    'touches',
    'crosses',
    'overlaps',
]
#: Spatial predicate token for ``join``/``SpatialIndex`` queries.
Predicate: TypeAlias = TopologicalPredicate | Literal['dwithin']
#: The symmetric predicates ``SpatialIndex.self_join`` accepts (a self-join
#: needs a predicate that is the same in both directions).
SymmetricTopologicalPredicate: TypeAlias = Literal[
    'intersects', 'equals', 'touches', 'crosses', 'overlaps'
]
SymmetricPredicate: TypeAlias = SymmetricTopologicalPredicate | Literal['dwithin']
#: Anchor for the affine helpers (``rotate``/``scale``/``skew``): the
#: ``'centroid'``, the bounds ``'center'``, or any two-value ``(x, y)``
#: iterable (including lists, NumPy arrays, and generators).
Origin: TypeAlias = Literal['centroid', 'center'] | Iterable[float]
#: Grid origin for ``snap_to_grid``: only a two-value numeric ``(x, y)``
#: iterable (not ``'centroid'``/``'center'`` — those are affine-only).
GridOrigin: TypeAlias = Iterable[float]
#: Distance/area unit for a CRS-aware metric's ``unit`` keyword. ``None``
#: follows the CRS: ellipsoidal units for geographic data, native linear units
#: for projected data, and raw coordinate units when CRS-free. Geographic
#: shape area and length follow straight longitude/latitude edges; point
#: distances use ellipsoidal geodesics. ``'planar'`` uses Cartesian coordinate
#: space (native angular units for geographic data); ``'meters'`` uses the CRS
#: metric and requires a CRS.
DistanceUnit: TypeAlias = Literal['meters']
#: Equality strictness for ``CRS`` comparisons.
CrsComparison: TypeAlias = Literal['ignore_axis_order', 'equivalent', 'exact']

WktVersion: TypeAlias = Literal[
    'WKT2_2019',
    'WKT2_2019_SIMPLIFIED',
    'WKT2_2015',
    'WKT2_2015_SIMPLIFIED',
    'WKT1_GDAL',
    'WKT1_ESRI',
]

WktAxisRule: TypeAlias = Literal['auto', 'yes', 'no']
#: Repair backend for ``make_valid``.
RepairMethod: TypeAlias = Literal['linework', 'structure']
#: Ordinate layout of a geometry: which of X/Y/Z/M are present.
CoordinateAxes: TypeAlias = Literal['XY', 'XYZ', 'XYM', 'XYZM']
#: WKT name of a geometry's kind, as returned by ``geometry_type``.
GeometryType: TypeAlias = Literal[
    'Point',
    'MultiPoint',
    'LineString',
    'MultiLineString',
    'Polygon',
    'MultiPolygon',
    'GeometryCollection',
    'CircularString',
    'CompoundCurve',
    'CurvePolygon',
    'MultiCurve',
    'MultiSurface',
    'PolyhedralSurface',
    'TIN',
    'Triangle',
]


# GeoJSON typing vocabulary shared by the TypedDicts below and user code.
GeoJsonPosition: TypeAlias = list[float] | tuple[float, ...]
FeatureId: TypeAlias = str | int | float | None


def _pandas_index(index: PandasIndex | Sequence[Hashable]) -> PandasIndex:
    """Keep existing axes intact; tuples in a label sequence are single labels."""
    import pandas as pd

    if isinstance(index, pd.Index):
        return index
    if isinstance(index, (str, bytes)):
        raise TypeError('index must be a sequence of labels, not a string')
    if isinstance(index, range):
        return pd.RangeIndex(index)
    # Letting pandas infer a common dtype can round distinct integer IDs to
    # the same float whenever another label is fractional or missing.
    return pd.Index(list(index), dtype=object, tupleize_cols=False)


def _feature_id(value: Any) -> FeatureId:
    if value is None or type(value) in (str, int):
        return value
    from gometry._feature_values import pandas_missing

    if pandas_missing(value):
        return None
    pa = sys.modules.get('pyarrow')
    if pa is not None and isinstance(value, pa.Scalar):
        if not value.is_valid:
            return None
        data_type = value.type
        if pa.types.is_dictionary(data_type):
            return _feature_id(value.value)
        if not (
            pa.types.is_integer(data_type)
            or pa.types.is_floating(data_type)
            or pa.types.is_string(data_type)
            or pa.types.is_large_string(data_type)
            or pa.types.is_string_view(data_type)
        ):
            raise TypeError('feature ids must be strings, numbers, or None')
        value = value.as_py()
    if isinstance(value, np.generic):
        # datetime64/timedelta64.item() can return an integer for nanosecond units.
        if value.dtype.kind in 'Mm':
            raise TypeError('feature ids must be strings, numbers, or None')
        value = value.item()
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise TypeError('feature ids must be strings, numbers, or None')
    if isinstance(value, float) and not math.isfinite(value):
        raise GeometryError('numeric feature ids must be finite')
    return value


class Feature(Generic[_FeatureG_co, _FeatureV_co, _FeatureId_co]):
    """One immutable geometry, property and ID snapshot."""

    __slots__ = ('_geometry', '_id', '_properties')
    __hash__: ClassVar[None] = None  # type: ignore[assignment]
    _geometry: _FeatureG_co
    _properties: Mapping[str, _FeatureV_co] | None
    _id: _FeatureId_co | None

    if TYPE_CHECKING:

        @overload
        def __new__(
            cls,
            geometry: _NewFeatureG,
            *,
            properties: Mapping[str, _FeatureScalarT],
            id: _NewFeatureId | None = None,
        ) -> Feature[_NewFeatureG, _FeatureScalarT, _NewFeatureId]: ...

        @overload
        def __new__(
            cls,
            geometry: _NewFeatureG,
            *,
            properties: Mapping[str, _FeatureInput] | None = None,
            id: _NewFeatureId | None = None,
        ) -> Feature[_NewFeatureG, _FeatureValue, _NewFeatureId]: ...

        @overload
        def __new__(
            cls,
            geometry: _NewFeatureG,
            *,
            properties: Mapping[str, _FeatureScalarT],
            id: _FeatureIdInput,
        ) -> Feature[_NewFeatureG, _FeatureScalarT, str | int | float]: ...

        @overload
        def __new__(
            cls,
            geometry: _NewFeatureG,
            *,
            properties: Mapping[str, _FeatureInput] | None = None,
            id: _FeatureIdInput,
        ) -> Feature[_NewFeatureG, _FeatureValue, str | int | float]: ...

        def __new__(cls, *_args: Any, **_kwargs: Any) -> Any:
            return super().__new__(cls)

    def __init__(
        self,
        geometry: Geometry | None,
        *,
        properties: Mapping[str, Any] | None = None,
        id: Any = None,
    ) -> None:
        """Create a feature snapshot.

        Parameters
        ----------
        geometry : Geometry or None
            The geometry, or ``None`` for an unlocated feature.
        properties : mapping or None
            Property values to snapshot recursively. ``None`` denotes null
            properties; an empty mapping remains distinct.
        id : str, int, float or None
            The optional feature identifier. Numeric IDs must be finite and
            boolean IDs are not accepted.

        Returns
        -------
        Feature
            The immutable feature snapshot.

        Raises
        ------
        TypeError
            If ``geometry``, ``properties``, or ``id`` has an unsupported type.
        GeometryError
            If a numeric ``id`` is non-finite or a mapping contains duplicate
            keys.
        """
        if geometry is not None and not isinstance(geometry, Geometry):
            raise TypeError('geometry must be a Geometry or None')
        if properties is not None and not (
            isinstance(properties, Mapping)
            or callable(getattr(properties, 'keys', None))
        ):
            raise TypeError('properties must be a mapping or None')
        snapshot = (
            None
            if properties is None
            else _snapshot_feature_value(properties, 'properties')
        )
        object.__setattr__(self, '_geometry', geometry)
        object.__setattr__(
            self, '_properties', None if snapshot is None else exposed_value(snapshot)
        )
        object.__setattr__(self, '_id', _feature_id(id))

    @classmethod
    def _from_snapshot(
        cls,
        geometry: Geometry | None,
        properties: Mapping[str, Any] | None,
        id: FeatureId,
    ) -> Self:
        instance = object.__new__(cls)
        object.__setattr__(instance, '_geometry', geometry)
        object.__setattr__(instance, '_properties', properties)
        object.__setattr__(instance, '_id', id)
        return instance

    @property
    def geometry(self) -> _FeatureG_co:
        """The feature geometry.

        Returns
        -------
        Geometry or None
            The geometry, or ``None`` for an unlocated feature.
        """
        return self._geometry

    @property
    def properties(self) -> Mapping[str, _FeatureV_co] | None:
        """The feature properties.

        Returns
        -------
        mapping or None
            Read-only values, or ``None`` for null properties.
        """
        return self._properties

    @property
    def id(self) -> _FeatureId_co | None:
        """The explicit feature ID.

        Returns
        -------
        str, int, float or None
            The ID, or ``None`` when absent.
        """
        return self._id

    def __copy__(self) -> Self:
        """Copy the carrier while sharing its immutable values."""
        return type(self)._from_snapshot(self.geometry, self.properties, self.id)

    def __deepcopy__(self, memo: dict[int, Any]) -> Self:
        """Share admitted immutable values without serializing them."""
        result = self.__copy__()
        memo[id(self)] = result
        return result

    @overload
    def __replace__(
        self,
        /,
        *,
        geometry: _NewFeatureG,
        properties: EllipsisType | None = ...,
        id: EllipsisType | None = ...,
    ) -> Feature[_NewFeatureG, _FeatureV_co, _FeatureId_co]: ...

    @overload
    def __replace__(
        self,
        /,
        *,
        properties: EllipsisType | None = ...,
        id: EllipsisType | None = ...,
    ) -> Feature[_FeatureG_co, _FeatureV_co, _FeatureId_co]: ...

    @overload
    def __replace__(
        self,
        /,
        *,
        geometry: _NewFeatureG,
        properties: Mapping[str, _FeatureInput] | EllipsisType | None = ...,
        id: _FeatureIdInput | EllipsisType | None = ...,
    ) -> Feature[_NewFeatureG, _FeatureValue, str | int | float]: ...

    @overload
    def __replace__(
        self,
        /,
        *,
        properties: Mapping[str, _FeatureInput] | EllipsisType | None = ...,
        id: _FeatureIdInput | EllipsisType | None = ...,
    ) -> Feature[_FeatureG_co, _FeatureValue, str | int | float]: ...

    def __replace__(
        self,
        /,
        *,
        geometry: Geometry | EllipsisType | None = ...,
        properties: Mapping[str, Any] | EllipsisType | None = ...,
        id: Any = ...,
    ) -> Feature:
        """Replace fields, admitting changed inputs and sharing omitted values."""
        if geometry is ...:
            geometry = self.geometry
        elif geometry is not None and not isinstance(geometry, Geometry):
            raise TypeError('geometry must be a Geometry or None')
        if properties is ...:
            property_values = self.properties
        elif properties is None:
            property_values = None
        else:
            if not (
                isinstance(properties, Mapping)
                or callable(getattr(properties, 'keys', None))
            ):
                raise TypeError('properties must be a mapping or None')
            property_values = exposed_value(
                _snapshot_feature_value(properties, 'properties')
            )
        return type(self)._from_snapshot(
            geometry, property_values, self.id if id is ... else _feature_id(id)
        )

    def _geojson_property(self) -> dict[str, Any] | None:
        return None if self._properties is None else mutable_value(self._properties)

    def to_geojson(self) -> str:
        """Serialize this feature as an RFC 7946 GeoJSON Feature string.

        Coordinate epoch metadata is not represented in GeoJSON Feature
        strings; the complete Space remains on the source feature.

        Returns
        -------
        str
            Compact RFC 7946 GeoJSON Feature JSON string.

        Raises
        ------
        InvalidGeometryError
            If the geometry has an M ordinate or coordinates outside WGS 84
            longitude/latitude bounds.
        CRSError
            If a CRS-tagged geometry is not WGS 84 longitude/latitude.
        GeometryError
            If a property value is not valid GeoJSON data. The error names
            the feature index and property.
        """
        from gometry._lib import _feature_geojson

        return _feature_geojson(self)

    @property
    def __geo_interface__(self) -> GeoJsonFeature:
        """A detached Feature mapping with literal Planar XY or XYZ coordinates.

        Preserves ring order and omits CRS and epoch. Properties must be JSON
        values. Use ``to_geojson()`` for RFC 7946 bounds and ring orientation.
        """
        from gometry._lib import _to_feature

        return _to_feature(self)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f'cannot set attribute {name!r} on frozen Feature')

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f'cannot delete attribute {name!r} on frozen Feature')

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Feature):
            return NotImplemented
        return (
            self.geometry == other.geometry
            and self.properties == other.properties
            and self.id == other.id
        )

    def __reduce__(self) -> tuple[Callable[..., Feature], tuple[Any, ...]]:
        return (_restore_feature_v1, (self.geometry, self._geojson_property(), self.id))

    def __repr__(self) -> str:
        return (
            f'Feature(geometry={self.geometry!r}, '
            f'properties={self.properties!r}, id={self.id!r})'
        )

    def _repr_html_(self) -> str:
        """Return a dark/light-mode-adaptive HTML preview card for Jupyter."""
        import html as html_lib

        geom = self.geometry
        if geom is None:
            svg = (
                '<svg xmlns="http://www.w3.org/2000/svg" class="gometry-geom" '
                'width="120" height="80" viewBox="0 0 120 80">'
                '<rect x="1" y="1" width="118" height="78" rx="4" '
                'fill="rgba(128,128,128,0.12)" stroke="rgba(128,128,128,0.35)"/>'
                '<text x="60" y="44" text-anchor="middle" font-size="13" '
                'font-family="system-ui,sans-serif" fill="currentColor" opacity="0.65">'
                'missing</text></svg>'
            )
            geom_header = 'None'
        else:
            svg = geom._repr_svg_()
            geom_header = repr(geom)

        rows: list[str] = []
        if self.id is not None:
            rows.append(
                '<tr><th style="text-align:left;padding:2px 10px 2px 0;opacity:0.75;'
                'font-weight:500">id</th>'
                '<td style="text-align:left;padding:2px 0;'
                f'font-family:ui-monospace,SFMono-Regular,Menlo,monospace">{html_lib.escape(repr(self.id))}</td></tr>'
            )
        if self.properties:
            total_props = len(self.properties)
            for key, value in itertools.islice(self.properties.items(), 12):
                val_text = repr(value)
                if len(val_text) > 80:
                    val_text = f'{val_text[:77]}...'
                rows.append(
                    '<tr><th style="text-align:left;padding:2px 10px 2px 0;opacity:0.75;'
                    f'font-weight:500">{html_lib.escape(str(key))}</th>'
                    '<td style="text-align:left;padding:2px 0;'
                    f'font-family:ui-monospace,SFMono-Regular,Menlo,monospace">{html_lib.escape(val_text)}</td></tr>'
                )
            if total_props > 12:
                rows.append(
                    '<tr><td colspan="2" style="padding:2px 0;opacity:0.65">'
                    f'... and {total_props - 12} more properties</td></tr>'
                )
        table = (
            f'<table style="border-collapse:collapse;margin-top:6px">{"".join(rows)}</table>'
            if rows
            else ''
        )
        return (
            '<div class="gometry-feature-html" style="font-family:system-ui,sans-serif;'
            'font-size:13px;display:inline-block;border:1px solid rgba(128,128,128,0.25);'
            'border-radius:6px;padding:8px 12px">'
            '<div style="font-family:ui-monospace,SFMono-Regular,Menlo,monospace;'
            f'font-weight:600;margin-bottom:6px">{html_lib.escape(geom_header)}</div>'
            f'<div>{svg}</div>{table}</div>'
        )


def _restore_feature_v1(
    geometry: Geometry | None, properties: dict[str, Any] | None, id: FeatureId
) -> Feature:
    return Feature(geometry, properties=properties, id=id)


class _MissingFeatureIds(Sequence[None]):
    """Immutable all-null logical column with no per-row allocation."""

    __slots__ = ('_length',)
    _length: int

    def __new__(cls, length: int) -> Self:
        instance = super().__new__(cls)
        object.__setattr__(instance, '_length', length)
        return instance

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f'cannot set attribute {name!r} on missing feature IDs')

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f'cannot delete attribute {name!r} on missing feature IDs')

    def __len__(self) -> int:
        return self._length

    def __iter__(self) -> Iterator[None]:
        return itertools.repeat(None, self._length)

    @overload
    def __getitem__(self, index: SupportsIndex, /) -> None: ...

    @overload
    def __getitem__(self, index: slice, /) -> tuple[None, ...]: ...

    def __getitem__(self, index: SupportsIndex | slice, /) -> tuple[None, ...] | None:
        if isinstance(index, slice):
            return (None,) * len(range(*index.indices(self._length)))
        row = operator.index(index)
        if not -self._length <= row < self._length:
            raise IndexError('tuple index out of range')
        return None

    def __eq__(self, other: object) -> bool:
        if isinstance(other, _MissingFeatureIds):
            return self._length == other._length
        if isinstance(other, tuple):
            return self._length == len(other) and all(value is None for value in other)
        return NotImplemented

    def __repr__(self) -> str:
        if self._length <= 3:
            return repr(tuple(self))
        return f'Ids(rows={self._length}, {self[:3]!r}, ...)'

    def __hash__(self) -> int:
        return hash(tuple(self))

    def __reduce__(self) -> tuple[type[tuple], tuple[tuple[None, ...]]]:
        # The public sequence retains its original standalone pickle type.
        return tuple, (tuple(self),)


def _arrow_feature_ids(ids: _ArrowColumn | None, rows: int) -> Sequence[FeatureId]:
    """Publish IDs that have passed admission at their source batch."""
    if ids is None:
        return _MissingFeatureIds(rows)
    if len(ids) != rows:
        raise GeometryError(
            f'ids length {len(ids)} does not match geometries length {rows}'
        )
    return cast(
        'Sequence[FeatureId]',
        PropertyRows.from_columns({'id': ids}, rows).column('id'),
    )


def _snapshot_feature_ids(
    ids: Iterable[Any] | _ArrowColumnInput | None, rows: int
) -> Sequence[FeatureId]:
    if ids is None:
        return _MissingFeatureIds(rows)
    from gometry._feature_values import feature_column
    from gometry._lib import _ArrowColumn

    ids = feature_column(ids, None, rows)
    if isinstance(ids, _ArrowColumn):
        return _arrow_feature_ids(ids, rows)
    if isinstance(ids, np.ndarray):
        array = np.asarray(ids)
        if array.ndim != 1:
            raise TypeError('ids must be a one-dimensional iterable')
        if array.dtype.kind == 'b':
            raise TypeError('feature ids must not be boolean')
        if array.dtype.kind in 'iufU':
            if len(array) != rows:
                raise GeometryError(
                    f'ids length {len(array)} does not match geometries length {rows}'
                )
            if array.dtype.kind == 'f':
                if array.dtype.itemsize > 8:
                    raise TypeError('feature IDs cannot lose floating-point precision')
                if not np.isfinite(array).all():
                    raise GeometryError('numeric feature ids must be finite')
            return cast(
                'Sequence[FeatureId]',
                _snapshot_feature_columns({'id': array}, rows).column('id'),
            )
    if isinstance(ids, (str, bytes, bytearray)) or not isinstance(ids, Iterable):
        raise TypeError('ids must be an iterable or None')
    result = tuple(
        _feature_id(identifier) for identifier in itertools.islice(ids, rows + 1)
    )
    if len(result) != rows:
        raise GeometryError(
            f'ids length {len(result)} does not match geometries length {rows}'
        )
    # Explicit Python IDs are snapshotted as a tuple, including an all-null input.
    # Only omitted IDs have known missingness without inspecting any values.
    return result


def _snapshot_property_rows(
    properties: Mapping[str, Any] | Iterable[Mapping[str, Any] | None] | None,
    rows: int,
) -> PropertyRows:
    if properties is None:
        return PropertyRows.from_broadcast(None, rows)
    if isinstance(properties, Mapping) or callable(getattr(properties, 'keys', None)):
        snapshot = _snapshot_feature_value(properties, 'properties')
        return PropertyRows.from_broadcast(snapshot, rows)
    if isinstance(properties, (str, bytes, bytearray)) or not isinstance(
        properties, Iterable
    ):
        raise TypeError('properties must be a mapping, iterable, or None')
    values = _snapshot_feature_rows(properties, rows)
    if all(value is None for value in values):
        return PropertyRows.from_broadcast(None, rows)
    return PropertyRows(values)


def _snapshot_feature_columns(
    columns: Mapping[str, Iterable[Any] | _ArrowColumnInput], rows: int
) -> PropertyRows:
    from gometry._feature_values import feature_column
    from gometry._lib import _ArrowColumn, _snapshot_feature_column

    owned: dict[str, Any] = {}
    summaries: dict[str, int] = {}
    for name, values in mapping_as_dict(columns).items():
        if not isinstance(name, str):
            raise TypeError('column names must be strings')
        values = feature_column(values, name, rows)
        if isinstance(values, (_ArrowColumn, GeometryArray)):
            if len(values) != rows:
                raise GeometryError(
                    f'column {name!r} length {len(values)} does not match geometries length {rows}'
                )
            if isinstance(values, _ArrowColumn):
                values._validate_feature_type(f'columns.{name}')
            owned[name] = values
        elif isinstance(values, np.ndarray) and values.dtype.kind in 'biufmMSU':
            array = np.asarray(values)
            if array.ndim != 1:
                raise GeometryError(f'column {name!r} must be one-dimensional')
            if len(array) != rows:
                raise GeometryError(
                    f'column {name!r} length {len(array)} does not match geometries length {rows}'
                )
            owned[name] = np.frombuffer(array.tobytes(), dtype=array.dtype)
        else:
            if isinstance(values, (str, bytes, bytearray)) or not isinstance(
                values, Iterable
            ):
                raise TypeError(f'column {name!r} must be an iterable')
            owned[name], summaries[name] = _snapshot_feature_column(values, name, rows)
    return PropertyRows.from_columns(owned, rows, summaries)


def _geometry_column(
    values: GeometryArray[Geometry | None] | Iterable[Geometry | None],
) -> GeometryArray[Geometry | None]:
    """Admit a geometry column without silently discarding feature data."""
    if isinstance(values, GeometryArray):
        return values
    if isinstance(values, Features):
        raise TypeError(
            'expected a geometry column, not Features; use Features.from_rows(rows) '
            'to keep complete features or pass features.geometries for geometry only'
        )
    return GeometryArray._from_geometry_column(values)


class Features(Generic[_FeatureG_co, _FeatureV_co, _FeatureId_co]):
    """Immutable, row-aligned geometries, properties and feature IDs."""

    __slots__ = (
        '_arrow_schema',
        '_geometries',
        '_geometry_column',
        '_id_column',
        '_ids',
        '_properties',
    )
    __match_args__ = ('geometries', 'properties', 'ids')

    _geometries: GeometryArray[_FeatureG_co]
    _ids: Sequence[_FeatureId_co | None]
    _properties: PropertyRows
    _id_column: str | None
    _arrow_schema: Any
    _geometry_column: str | None

    @property
    def _geometry_name(self) -> str:
        """Use the imported column name, including an empty string, before the default."""
        return 'geometry' if self._geometry_column is None else self._geometry_column

    @property
    def geometries(self) -> GeometryArray[_FeatureG_co]:
        """The geometry column.

        Returns
        -------
        GeometryArray
            One parsed geometry or ``None`` per input feature.
        """
        return self._geometries

    @property
    def properties(self) -> Sequence[Mapping[str, _FeatureV_co] | None]:
        """The property rows.

        Returns
        -------
        Sequence
            Immutable row-aligned snapshots, with ``None`` for null properties.
        """
        return cast('Sequence[Mapping[str, _FeatureV_co] | None]', self._properties)

    @property
    def ids(self) -> Sequence[_FeatureId_co | None]:
        """The feature IDs.

        Returns
        -------
        Sequence
            Row-aligned IDs, with ``None`` for missing IDs.
        """
        return self._ids

    if TYPE_CHECKING:

        @overload
        def __new__(
            cls,
            geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
            properties: Mapping[str, _FeatureScalarT]
            | Iterable[Mapping[str, _FeatureScalarT] | None],
            ids: _FeatureIdArray | None = None,
        ) -> Features[_NewFeatureG, _FeatureScalarT, str | int | float]: ...

        @overload
        def __new__(
            cls,
            geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
            properties: Mapping[str, _FeatureInput]
            | Iterable[Mapping[str, _FeatureInput] | None]
            | None = None,
            ids: _FeatureIdArray = ...,
        ) -> Features[_NewFeatureG, _FeatureValue, str | int | float]: ...

        @overload
        def __new__(
            cls,
            geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
            properties: Mapping[str, _FeatureScalarT]
            | Iterable[Mapping[str, _FeatureScalarT] | None],
            ids: Iterable[_NewFeatureId | None] | None = None,
        ) -> Features[_NewFeatureG, _FeatureScalarT, _NewFeatureId]: ...

        @overload
        def __new__(
            cls,
            geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
            properties: Mapping[str, _FeatureInput]
            | Iterable[Mapping[str, _FeatureInput] | None]
            | None = None,
            ids: Iterable[_NewFeatureId | None] | None = None,
        ) -> Features[_NewFeatureG, _FeatureValue, _NewFeatureId]: ...

        @overload
        def __new__(
            cls,
            geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
            properties: Mapping[str, _FeatureScalarT]
            | Iterable[Mapping[str, _FeatureScalarT] | None],
            ids: Iterable[_FeatureIdInput | None],
        ) -> Features[_NewFeatureG, _FeatureScalarT, str | int | float]: ...

        @overload
        def __new__(
            cls,
            geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
            properties: Mapping[str, _FeatureInput]
            | Iterable[Mapping[str, _FeatureInput] | None]
            | None = None,
            ids: Iterable[_FeatureIdInput | None] | None = None,
        ) -> Features[_NewFeatureG, _FeatureValue, str | int | float]: ...

        def __new__(cls, *_args: Any, **_kwargs: Any) -> Any:
            return super().__new__(cls)

    def __init__(
        self,
        geometries: GeometryArray[Geometry | None] | Iterable[Geometry | None],
        properties: Mapping[str, Any]
        | Iterable[Mapping[str, Any] | None]
        | None = None,
        ids: Iterable[Any] | _ArrowColumnInput | None = None,
    ) -> None:
        """Build row-aligned feature columns.

        Parameters
        ----------
        geometries : GeometryArray[Geometry | None] or iterable
            One geometry or ``None`` for each input feature. For complete
            ``Feature`` rows, use ``Features.from_rows(rows)`` instead.
        properties : Mapping[str, Any] or Iterable[Mapping[str, Any] | None] or None
            A mapping or object with a callable ``keys()`` is snapshotted once
            and broadcast as one shared property row, even if its values are
            lists. Pass one mapping or ``None`` per geometry for distinct
            rows. This iterable is consumed once. ``None`` supplies null
            properties. If you have one array per property, use
            ``Features.from_columns(geometries, columns={"rank": [2, 1]})``
            for two input geometries.
        ids : Iterable[FeatureId], Arrow column or None
            One string, non-boolean integer, finite float, or ``None`` per
            geometry. ``None`` supplies one missing id per geometry.

        Returns
        -------
        Features
            The geometry, property, and id columns aligned by input row.

        Raises
        ------
        TypeError
            If ``geometries`` contains features, a property input is not a
            mapping or row iterable, a property key is not a string, or an id
            is not a string, non-boolean integer, finite float, or ``None``.
        GeometryError
            If property or id rows do not match the geometry count, property
            keys repeat, or a numeric id is not finite.
        """
        geometries = _geometry_column(geometries)
        rows = len(geometries)
        property_rows = _snapshot_property_rows(properties, rows)
        id_rows = _snapshot_feature_ids(ids, rows)
        # ``object.__setattr__`` bypasses the frozen instance ``__setattr__``.
        object.__setattr__(self, '_geometries', geometries)
        object.__setattr__(self, '_properties', property_rows)
        object.__setattr__(self, '_ids', id_rows)
        object.__setattr__(self, '_id_column', None if ids is None else 'id')
        object.__setattr__(self, '_arrow_schema', None)
        object.__setattr__(self, '_geometry_column', None)

    @classmethod
    def from_rows(
        cls, rows: Iterable[Feature[_NewFeatureG, _NewFeatureV, _NewFeatureId]]
    ) -> Features[_NewFeatureG, _NewFeatureV, _NewFeatureId]:
        """Build a collection from complete feature rows in iteration order.

        Parameters
        ----------
        rows : iterable of Feature
            Native rows, consumed once. An existing ``Features`` collection
            is returned unchanged, including its table metadata.

        Returns
        -------
        Features
            Aligned geometries, properties and IDs. Individual rows do not
            carry a table schema or a Space for missing geometries.

        Raises
        ------
        TypeError
            If an item is not a ``Feature``.
        GeometryError
            If the geometries cannot share a geometry column.

        Examples
        --------
        >>> import gometry as gm
        >>> places = gm.Features.from_rows([gm.Feature(None, id=7)])
        >>> places[0].id
        7
        """
        if isinstance(rows, Features):
            return rows

        properties: list[Mapping[str, Any] | None] = []
        ids: list[FeatureId] = []

        def geometries() -> Iterator[Geometry | None]:
            for index, row in enumerate(rows):
                if not isinstance(row, Feature):
                    raise TypeError(
                        f'Features.from_rows expected a Feature at row {index}, '
                        f'got {type(row).__name__}'
                    )
                # A subclass may provide mutable or unvalidated field overrides.
                if type(row) is not Feature:
                    row = Feature(
                        row.geometry, properties=cast('Any', row.properties), id=row.id
                    )
                properties.append(row.properties)
                ids.append(row.id)
                yield row.geometry

        column = GeometryArray(geometries())
        return cast(
            'Features[_NewFeatureG, _NewFeatureV, _NewFeatureId]',
            cls._from_normalized(column, tuple(properties), tuple(ids)),
        )

    @classmethod
    def _from_normalized(
        cls,
        geometries: GeometryArray[Geometry | None],
        properties: tuple[Mapping[str, Any] | None, ...],
        ids: tuple[FeatureId, ...],
    ) -> Self:
        """Publish aligned feature rows with admitted IDs."""
        has_ids = any(value is not None for value in ids)
        return cls._from_property_rows(
            geometries,
            PropertyRows.from_snapshots(properties),
            ids if has_ids else None,
            'id' if has_ids else None,
        )

    @classmethod
    def _from_property_rows(
        cls,
        geometries: GeometryArray[Geometry | None],
        properties: PropertyRows,
        ids: Sequence[FeatureId] | None,
        id_column: str | None,
        arrow_schema: Any = None,
        geometry_column: str | None = None,
    ) -> Self:
        instance = object.__new__(cls)
        object.__setattr__(instance, '_geometries', geometries)
        object.__setattr__(instance, '_properties', properties)
        object.__setattr__(
            instance,
            '_ids',
            _MissingFeatureIds(len(geometries)) if ids is None else ids,
        )
        object.__setattr__(instance, '_id_column', id_column)
        object.__setattr__(instance, '_arrow_schema', arrow_schema)
        object.__setattr__(instance, '_geometry_column', geometry_column)
        return instance

    @overload
    @classmethod
    def from_columns(
        cls,
        geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
        *,
        columns: Mapping[str, Iterable[_FeatureScalarT]],
        ids: _FeatureIdArray,
    ) -> Features[_NewFeatureG, _FeatureScalarT, str | int | float]: ...

    @overload
    @classmethod
    def from_columns(
        cls,
        geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
        *,
        columns: Mapping[str, Iterable[_FeatureInput] | _ArrowColumnInput],
        ids: _FeatureIdArray,
    ) -> Features[_NewFeatureG, _FeatureValue, str | int | float]: ...

    @overload
    @classmethod
    def from_columns(
        cls,
        geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
        *,
        columns: Mapping[str, Iterable[_FeatureScalarT]],
        ids: Iterable[_NewFeatureId | None] | None = None,
    ) -> Features[_NewFeatureG, _FeatureScalarT, _NewFeatureId]: ...

    @overload
    @classmethod
    def from_columns(
        cls,
        geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
        *,
        columns: Mapping[str, Iterable[_FeatureInput] | _ArrowColumnInput],
        ids: Iterable[_NewFeatureId | None] | None = None,
    ) -> Features[_NewFeatureG, _FeatureValue, _NewFeatureId]: ...

    @overload
    @classmethod
    def from_columns(
        cls,
        geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
        *,
        columns: Mapping[str, Iterable[_FeatureScalarT]],
        ids: Iterable[_FeatureIdInput | None],
    ) -> Features[_NewFeatureG, _FeatureScalarT, str | int | float]: ...

    @overload
    @classmethod
    def from_columns(
        cls,
        geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
        *,
        columns: Mapping[str, Iterable[_FeatureInput] | _ArrowColumnInput],
        ids: Iterable[_FeatureIdInput | None],
    ) -> Features[_NewFeatureG, _FeatureValue, str | int | float]: ...

    @classmethod
    def from_columns(
        cls,
        geometries: GeometryArray[Geometry | None] | Iterable[Geometry | None],
        *,
        columns: Mapping[str, Iterable[Any] | _ArrowColumnInput],
        ids: Iterable[Any] | _ArrowColumnInput | None = None,
    ) -> Any:
        """Build features from aligned named attribute columns.

        Parameters
        ----------
        geometries : GeometryArray or iterable
            One geometry or ``None`` per row. Use ``Features.from_rows``
            instead for complete features.
        columns : mapping
            Property names and equally sized value columns. Inputs are
            snapshotted so later changes cannot alter the features. Masked NumPy
            cells in columns and IDs become ``None``. Both accept individual
            Arrow C arrays or streams, including chunked arrays.
        ids : iterable, Arrow column or None
            Optional row-aligned feature IDs.

        Returns
        -------
        Features
            The immutable, aligned feature collection.

        Raises
        ------
        TypeError
            If column names are not strings or inputs have unsupported types.
        GeometryError
            If any column or ``ids`` length mismatches ``geometries``, a
            numeric column is not 1D, or a numeric ID is non-finite.

        Examples
        --------
        >>> import gometry as gm
        >>> points = gm.points([1, 2], [4, 5])
        >>> features = gm.Features.from_columns(points, columns={"rank": [2, 1]})
        >>> list(features.column("rank"))
        [2, 1]
        """
        geometries = _geometry_column(geometries)
        rows = len(geometries)
        return cls._from_property_rows(
            geometries,
            _snapshot_feature_columns(columns, rows),
            _snapshot_feature_ids(ids, rows),
            None if ids is None else 'id',
        )

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f'cannot set attribute {name!r} on frozen Features')

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f'cannot delete attribute {name!r} on frozen Features')

    def __sizeof__(self) -> int:
        """Report the shallow retained footprint of the feature columns."""
        row_size = self._properties._broadcast_shallow_size()
        if row_size is None:
            row_size = sum(
                row.__sizeof__() for row in self.properties if row is not None
            )
        return (
            object.__sizeof__(self)
            + self.geometries.__sizeof__()
            + self.properties.__sizeof__()
            + self.ids.__sizeof__()
            + row_size
        )

    def __eq__(self, other: object) -> bool:
        if self is other:
            return True
        if not isinstance(other, Features):
            return NotImplemented
        return (
            self.geometries == other.geometries
            and self.properties == other.properties
            and self.ids == other.ids
        )

    # Attribute values do not have a universal hash/equality contract.
    __hash__: ClassVar[None] = None  # type: ignore[assignment]

    def __copy__(self) -> Self:
        """Return a new record sharing its existing columns."""
        instance = object.__new__(type(self))
        object.__setattr__(instance, '_geometries', self.geometries)
        object.__setattr__(instance, '_properties', self._properties)
        object.__setattr__(instance, '_ids', self.ids)
        object.__setattr__(instance, '_id_column', self._id_column)
        object.__setattr__(instance, '_arrow_schema', self._arrow_schema)
        object.__setattr__(instance, '_geometry_column', self._geometry_column)
        return instance

    def __deepcopy__(self, memo: dict[int, Any]) -> Self:
        """Share admitted immutable columns without traversing their rows."""
        result = self.__copy__()
        memo[id(self)] = result
        return result

    def _retain_metadata(self, result: Features) -> Any:
        schema = self._arrow_schema
        if (
            self._id_column != result._id_column
            and schema is not None
            and not isinstance(schema, tuple)
        ):
            # On the first ID addition/removal retain the imported role
            # alongside the schema. Any subsequent IDs have no source field.
            schema = (schema, self._id_column)
        object.__setattr__(result, '_arrow_schema', schema)
        object.__setattr__(result, '_geometry_column', self._geometry_column)
        return result

    def with_geometries(
        self, geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG]
    ) -> Features[_NewFeatureG, _FeatureV_co, _FeatureId_co]:
        """Replace the geometry column while retaining aligned attributes and IDs.

        Parameters
        ----------
        geometries : GeometryArray or iterable
            Replacement geometries, with the same number of rows. To use
            another table's geometry column, pass ``other.geometries``.

        Returns
        -------
        Features
            A new collection sharing the existing properties and IDs.

        Raises
        ------
        TypeError
            If ``geometries`` contains features instead of geometries.
        GeometryError
            If ``geometries`` length does not match the feature count.
        """
        column = _geometry_column(geometries)
        if len(column) != len(self):
            raise GeometryError(
                f'geometries length {len(column)} does not match feature count {len(self)}'
            )
        return cast(
            'Features[_NewFeatureG, _FeatureV_co, _FeatureId_co]',
            self._retain_metadata(
                type(self)._from_property_rows(
                    column, self._properties, self.ids, self._id_column
                )
            ),
        )

    @overload
    def with_ids(
        self, ids: _FeatureIdArray
    ) -> Features[_FeatureG_co, _FeatureV_co, str | int | float]: ...

    @overload
    def with_ids(
        self, ids: Iterable[_NewFeatureId | None] | None
    ) -> Features[_FeatureG_co, _FeatureV_co, _NewFeatureId]: ...

    @overload
    def with_ids(
        self, ids: Iterable[_FeatureIdInput | None]
    ) -> Features[_FeatureG_co, _FeatureV_co, str | int | float]: ...

    def with_ids(self, ids: Iterable[Any] | _ArrowColumnInput | None) -> Any:
        """Replace the feature IDs while retaining geometry and properties.

        Parameters
        ----------
        ids : iterable, Arrow column or None
            One ID or ``None`` per row, or ``None`` to clear all IDs.

        Returns
        -------
        Features
            A new collection with the replacement IDs.

        Raises
        ------
        TypeError
            If ``ids`` has an unsupported type or contains invalid ID values.
        GeometryError
            If ``ids`` length does not match the feature count or a numeric ID
            is non-finite.
        """
        return self._retain_metadata(
            type(self)._from_property_rows(
                self.geometries,
                self._properties,
                _snapshot_feature_ids(ids, len(self)),
                None
                if ids is None
                else ('id' if self._id_column is None else self._id_column),
            )
        )

    @overload
    def with_columns(
        self, columns: Mapping[str, Iterable[_FeatureScalarT]]
    ) -> Features[_FeatureG_co, _FeatureV_co | _FeatureScalarT, _FeatureId_co]: ...

    @overload
    def with_columns(
        self, columns: Mapping[str, Iterable[_FeatureInput] | _ArrowColumnInput]
    ) -> Features[_FeatureG_co, _FeatureV_co | _FeatureValue, _FeatureId_co]: ...

    def with_columns(
        self, columns: Mapping[str, Iterable[Any] | _ArrowColumnInput]
    ) -> Any:
        """Add or replace aligned property columns.

        Parameters
        ----------
        columns : mapping
            Property names and value columns, each with one value per row.
            Accepts the same inputs as ``from_columns``.

        Returns
        -------
        Features
            A new collection with the supplied columns snapshotted.

        Raises
        ------
        TypeError
            If column names are not strings or values have unsupported types.
        GeometryError
            If any column length does not match the feature count or a numeric
            column is not 1D.
        """
        additions = _snapshot_feature_columns(columns, len(self))
        return self._retain_metadata(
            type(self)._from_property_rows(
                self.geometries,
                self._properties.with_columns(additions),
                self.ids,
                self._id_column,
            )
        )

    def column(self, name: str) -> Sequence[_FeatureV_co | None]:
        """View a property column, using ``None`` for missing keys and rows.

        Parameters
        ----------
        name : str
            The property name.

        Returns
        -------
        Sequence
            Row-aligned property values.
        """
        return cast('Sequence[_FeatureV_co | None]', self._properties.column(name))

    def select_columns(self, names: Iterable[str]) -> Self:
        """Return a feature collection containing the named properties.

        Parameters
        ----------
        names : iterable of str
            Property names to retain.

        Returns
        -------
        Features
            A new collection with the selected property columns.

        Raises
        ------
        TypeError
            If ``names`` is a string/bytes object or not an iterable of strings.
        """
        if isinstance(names, (str, bytes, bytearray)):
            raise TypeError('column names must be an iterable of strings')
        return self._retain_metadata(
            type(self)._from_property_rows(
                self.geometries,
                self._properties.project(tuple(names)),
                self.ids,
                self._id_column,
            )
        )

    def materialize(self) -> Features[_FeatureG_co, _FeatureV_co, _FeatureId_co]:
        """Detach selected geometry and properties from their parent storage.

        Returns
        -------
        Features
            A compact independent collection containing the selected rows.
        """
        from gometry._lib import _materialize_feature_geometries

        ids = (
            self.ids._materialize()
            if isinstance(self.ids, PropertyColumn)
            else self.ids
        )
        return cast(
            'Features[_FeatureG_co, _FeatureV_co, _FeatureId_co]',
            self._retain_metadata(
                type(self)._from_property_rows(
                    _materialize_feature_geometries(self.geometries),
                    self._properties._materialize(),
                    ids,
                    self._id_column,
                )
            ),
        )

    def to_arrow(
        self,
        *,
        geometry: str | None = None,
        id_column: str | None = None,
        encoding: ArrowEncoding = 'auto',
    ) -> PyArrowTable:
        """Export a feature table, normalizing absent sparse properties to null.

        Parameters
        ----------
        geometry : str or None, default None
            Geometry column name. ``None`` retains the imported name when
            available, otherwise uses the default name.
        id_column : str or None, default None
            ID column name. ``None`` retains the existing name when available.
        encoding : {'auto', 'wkb'}, default 'auto'
            Geometry encoding for the Arrow column.

        Returns
        -------
        pyarrow.Table
            A geometry-bearing Arrow table with aligned properties and IDs.

        Raises
        ------
        ModuleNotFoundError
            If pyarrow is not installed.
        TypeError
            If column names are not strings or a property column cannot be
            converted to Arrow.
        GeometryError
            If ``id_column`` is supplied when features have no ID column, or if
            the geometry or ID column name conflicts with another column.
        """
        from gometry._feature_arrow import to_arrow

        return to_arrow(self, geometry=geometry, id_column=id_column, encoding=encoding)

    def to_geojson(self) -> str:
        """Serialize these features as an RFC 7946 GeoJSON FeatureCollection string.

        Coordinate epoch metadata is not represented in GeoJSON
        FeatureCollection strings; the complete Space remains on the source
        features.

        Returns
        -------
        str
            Compact RFC 7946 GeoJSON FeatureCollection JSON string.

        Raises
        ------
        InvalidGeometryError
            If a geometry has an M ordinate or coordinates outside WGS 84
            longitude/latitude bounds.
        CRSError
            If a CRS-tagged geometry is not WGS 84 longitude/latitude.
        GeometryError
            If a property value is not valid GeoJSON data. The error names
            the feature index and property.
        """
        from gometry._lib import _feature_collection_geojson

        return _feature_collection_geojson(self)

    def to_pandas(
        self,
        *,
        index: PandasIndex | Sequence[Hashable] | None = None,
        geometry: str | None = None,
        id_column: str | None = None,
    ) -> PandasDataFrame:
        """Export aligned geometries, properties, and IDs as a pandas DataFrame.

        Geometry columns use ``GeometryExtensionArray`` without copying native
        storage.

        Parameters
        ----------
        index : sequence or pandas.Index, optional
            One label per row in feature order. Defaults to a RangeIndex.
        geometry : str or None, default None
            Geometry column name. ``None`` retains the imported name when
            available, otherwise uses ``'geometry'``.
        id_column : str or None, default None
            ID column name. ``None`` retains the existing name when available.

        Returns
        -------
        pandas.DataFrame
            DataFrame containing the geometry column, property columns, and
            optional feature ID column.

        Raises
        ------
        ModuleNotFoundError
            If pandas is not installed.
        TypeError
            If ``geometry`` or ``id_column`` is not a string or ``None``.
        GeometryError
            If ``id_column`` is supplied when features have no ID column, or if
            the geometry or ID column name conflicts with another column.
        """
        from gometry._feature_arrow import _export_columns
        from gometry._feature_columns import property_column
        from gometry._pandas import pd

        geometry_name, role_name, columns = _export_columns(
            self, geometry=geometry, id_column=id_column
        )

        data: dict[str, Any] = {geometry_name: self.geometries.to_pandas()}
        for name, values in columns.items():
            if isinstance(values, GeometryArray):
                data[name] = values.to_pandas()
            else:
                data[name] = property_column(pd, values, 'pandas', name)
        if role_name is not None:
            data[role_name] = pd.Series(list(self.ids), dtype=object)
        frame = pd.DataFrame(data)
        if index is not None:
            # Constructor index= would reindex each Series by label.
            frame.index = _pandas_index(index)
        if role_name is not None:
            frame.attrs['gometry:feature_id'] = role_name
        return frame

    def to_polars(
        self,
        *,
        geometry: str | None = None,
        id_column: str | None = None,
        srids: Mapping[int, CrsInput] | None = None,
    ) -> PolarsDataFrame:
        """Export aligned geometries, properties, and IDs as a Polars DataFrame.

        Geometry columns are encoded as binary WKB/EWKB via
        ``GeometryArray.to_polars``.

        Parameters
        ----------
        geometry : str or None, default None
            Geometry column name. ``None`` retains the imported name when
            available, otherwise uses ``'geometry'``.
        id_column : str or None, default None
            ID column name. ``None`` retains the existing name when available.
        srids : Mapping[int, CRS-like], optional
            Validate any emitted nonzero SRID in this destination namespace.
            A supplied mapping is exclusive; a missing identifier or CRS
            mismatch fails rather than falling back to EPSG or dropping the
            identifier.

        Returns
        -------
        polars.DataFrame
            DataFrame containing WKB/EWKB geometry columns, property columns,
            and optional feature ID column.

        Raises
        ------
        ModuleNotFoundError
            If polars is not installed.
        TypeError
            If ``geometry`` or ``id_column`` is not a string or ``None``.
        GeometryError
            If ``id_column`` is supplied when features have no ID column, if a
            column name conflicts, or if a selected region has no WKB form.
        """
        from gometry._feature_arrow import _export_columns
        from gometry._feature_columns import property_column
        from gometry._polars import _polars, to_polars

        pl = _polars()
        geometry_name, role_name, columns = _export_columns(
            self, geometry=geometry, id_column=id_column
        )

        # Pass names as mapping keys: Polars treats nameless Series in a list
        # as positional columns and would replace a real empty name with column_0.
        series = {
            geometry_name: to_polars(self.geometries, name=geometry_name, srids=srids)
        }
        for name, values in columns.items():
            if isinstance(values, GeometryArray):
                series[name] = to_polars(values, name=name, srids=srids)
            else:
                series[name] = property_column(pl, values, 'polars', name)
        if role_name is not None:
            series[role_name] = property_column(pl, list(self.ids), 'polars', role_name)
        return pl.DataFrame(series)

    def to_geopandas(
        self,
        *,
        index: PandasIndex | Sequence[Hashable] | None = None,
        geometry: str | None = None,
        id_column: str | None = None,
    ) -> GeoPandasDataFrame:
        """Export aligned geometries, properties, and IDs as a GeoDataFrame.

        Parameters
        ----------
        index : sequence or pandas.Index, optional
            One label per row in feature order. Defaults to a RangeIndex.
        geometry : str or None, default None
            Output geometry name. Defaults to the imported name or ``'geometry'``.
        id_column : str or None, default None
            Rename the existing ID column for this export only.

        Returns
        -------
        geopandas.GeoDataFrame
            GeoDataFrame with CRS retained from the geometry array.

        Raises
        ------
        ModuleNotFoundError
            If geopandas is not installed.
        GeometryError
            If a geometry column does not have Planar Space, column names
            conflict, or there is no ID column to rename.
        """
        from gometry._geopandas import to_geopandas

        return to_geopandas(self, index=index, geometry=geometry, id_column=id_column)

    def to_geoparquet(
        self,
        path: str | PathLike[str] | BinaryIO | PyArrowNativeFile,
        *,
        geometry: str | None = None,
        id_column: str | None = None,
        encoding: Literal['wkb', 'geoarrow', 'geometry'] = 'wkb',
        **kwargs: Any,
    ) -> None:
        """Write aligned geometries, properties and IDs as GeoParquet.

        Parameters
        ----------
        path : path-like or file-like
            Destination accepted by PyArrow.
        geometry : str or None, default None
            Output geometry name. Defaults to the imported name or ``'geometry'``.
        id_column : str or None, default None
            Rename the existing ID column for this export only.
        encoding : {'wkb', 'geoarrow', 'geometry'}, default 'wkb'
            Geometry encoding.
        **kwargs
            Additional options passed to the Parquet writer.

        Raises
        ------
        ModuleNotFoundError
            If pyarrow is not installed.
        GeometryError
            If encoding options or column names are invalid or there is no
            ID column to rename.
        """
        from gometry._geoparquet import to_geoparquet

        to_geoparquet(
            self,
            path,
            geometry=geometry,
            id_column=id_column,
            encoding=encoding,
            **kwargs,
        )

    @overload
    def __replace__(
        self,
        /,
        *,
        geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
        properties: EllipsisType | None = ...,
        ids: EllipsisType | None = ...,
    ) -> Features[_NewFeatureG, _FeatureV_co, _FeatureId_co]: ...

    @overload
    def __replace__(
        self,
        /,
        *,
        properties: EllipsisType | None = ...,
        ids: EllipsisType | None = ...,
    ) -> Self: ...

    @overload
    def __replace__(
        self,
        /,
        *,
        geometries: GeometryArray[_NewFeatureG] | Iterable[_NewFeatureG],
        properties: Mapping[str, _FeatureInput]
        | Iterable[Mapping[str, _FeatureInput] | None]
        | EllipsisType
        | None = ...,
        ids: Iterable[_FeatureIdInput | None]
        | _ArrowColumnInput
        | EllipsisType
        | None = ...,
    ) -> Features[_NewFeatureG, _FeatureValue, str | int | float]: ...

    @overload
    def __replace__(
        self,
        /,
        *,
        properties: Mapping[str, _FeatureInput]
        | Iterable[Mapping[str, _FeatureInput] | None]
        | EllipsisType
        | None = ...,
        ids: Iterable[_FeatureIdInput | None]
        | _ArrowColumnInput
        | EllipsisType
        | None = ...,
    ) -> Features[_FeatureG_co, _FeatureValue, str | int | float]: ...

    def __replace__(
        self,
        /,
        *,
        geometries: GeometryArray[Geometry | None]
        | Iterable[Geometry | None]
        | EllipsisType = ...,
        properties: Mapping[str, Any]
        | Iterable[Mapping[str, Any] | None]
        | EllipsisType
        | None = ...,
        ids: Iterable[Any] | _ArrowColumnInput | EllipsisType | None = ...,
    ) -> Any:
        """Return a new ``Features`` with the given fields replaced.

        Omitted fields retain their existing objects. Supplied fields pass
        through the validating constructor, which checks row alignment and
        normalizes properties and ids.
        """
        geometry_rows = (
            self.geometries if geometries is ... else _geometry_column(geometries)
        )
        rows = len(geometry_rows)
        if properties is ...:
            if len(self._properties) != rows:
                raise GeometryError(
                    f'properties length {len(self._properties)} does not match geometries length {rows}'
                )
            property_rows = self._properties
        else:
            property_rows = _snapshot_property_rows(properties, rows)
        id_rows: Sequence[FeatureId]
        if ids is ...:
            if len(self.ids) != rows:
                raise GeometryError(
                    f'ids length {len(self.ids)} does not match geometries length {rows}'
                )
            id_rows = self.ids
            id_column = self._id_column
        else:
            id_rows = _snapshot_feature_ids(ids, rows)
            id_column = (
                None
                if ids is None
                else ('id' if self._id_column is None else self._id_column)
            )
        return self._retain_metadata(
            type(self)._from_property_rows(
                geometry_rows, property_rows, id_rows, id_column
            )
        )

    @property
    def __geo_interface__(self) -> GeoJsonFeatureCollection:
        """A detached FeatureCollection with literal Planar XY or XYZ coordinates.

        Preserves ring order and omits CRS and epoch. Properties must be JSON
        values. Use ``to_geojson()`` for RFC 7946 bounds and ring orientation.
        """
        from gometry._lib import _to_feature_collection

        return _to_feature_collection(self)

    def _geojson_properties(self) -> tuple[dict[str, Any] | None, ...]:
        return self._properties.mutable_rows()

    def __reduce__(
        self,
    ) -> tuple[Callable[..., Features], tuple[Any, ...]]:
        mixed = self._properties._mixed_snapshot()
        if mixed is not None:
            data = ('mixed', mixed)
        else:
            columns = self._properties._column_snapshot()
            data = (
                ('columns', columns)
                if columns is not None
                else (
                    'rows',
                    (
                        self._geojson_properties(),
                        self._properties._projection_snapshot(),
                    ),
                )
            )
        return (
            _restore_features_v2,
            (
                self.geometries,
                data,
                self.ids._snapshot()
                if isinstance(self.ids, PropertyColumn)
                else None
                if isinstance(self.ids, _MissingFeatureIds)
                else self.ids,
                self._id_column,
                self._arrow_schema,
                self._geometry_column,
            ),
        )

    def __len__(self) -> int:
        """Number of aligned feature rows."""
        return len(self.geometries)

    @overload
    def __getitem__(
        self, index: _IntArray0D, /
    ) -> Feature[_FeatureG_co, _FeatureV_co, _FeatureId_co]: ...

    @overload
    def __getitem__(
        self, index: _IntArray1D | _BoolArray1D, /
    ) -> Features[_FeatureG_co, _FeatureV_co, _FeatureId_co]: ...

    @overload
    def __getitem__(
        self, index: _IntArrayUnknownRank, /
    ) -> (
        Feature[_FeatureG_co, _FeatureV_co, _FeatureId_co]
        | Features[_FeatureG_co, _FeatureV_co, _FeatureId_co]
    ): ...

    @overload
    def __getitem__(
        self, index: SupportsIndex, /
    ) -> Feature[_FeatureG_co, _FeatureV_co, _FeatureId_co]: ...

    @overload
    def __getitem__(
        self, index: slice | Sequence[bool] | Sequence[SupportsIndex], /
    ) -> Features[_FeatureG_co, _FeatureV_co, _FeatureId_co]: ...

    def __getitem__(self, index: Any, /) -> Feature | Features:
        """Select a row or select aligned rows by slice, indices or mask."""
        ids = None if isinstance(self.ids, _MissingFeatureIds) else self.ids
        result = self._properties.select(self.geometries, ids, self._id_column, index)
        return self._retain_metadata(result) if isinstance(result, Features) else result

    def __iter__(self) -> Iterator[Feature[_FeatureG_co, _FeatureV_co, _FeatureId_co]]:
        """Iterate feature rows in their current order."""
        ids = None if isinstance(self.ids, _MissingFeatureIds) else self.ids
        return cast(
            'Iterator[Feature[_FeatureG_co, _FeatureV_co, _FeatureId_co]]',
            _iter_feature_rows(self.geometries, self._properties, ids),
        )

    def __repr__(self) -> str:
        """Return a bounded row-oriented summary."""
        rows = len(self.geometries)
        shown = min(rows, 3)
        suffix = ', ...' if rows > shown else ''
        properties = repr(self.properties[:shown])
        ids = repr(self.ids[:shown])
        if len(properties) > 120:
            properties = f'{properties[:117]}...'
        if len(ids) > 120:
            ids = f'{ids[:117]}...'
        return (
            f'Features(rows={rows}, properties={properties}{suffix}, ids={ids}{suffix})'
        )

    def _repr_html_(self) -> str:
        """Return a bounded HTML preview table with geometry thumbnails for Jupyter."""
        import html as html_lib

        max_rows = 12
        max_cols = 10
        total = len(self.geometries)
        shown = min(total, max_rows)
        crs = self.geometries.crs
        crs_badge = f' · {html_lib.escape(str(crs))}' if crs is not None else ''
        suffix = f' (showing first {shown})' if total > shown else ''

        head_props = [self.properties[i] for i in range(shown)]
        head_ids = [self.ids[i] for i in range(shown)]
        has_ids = any(item is not None for item in head_ids)
        col_names: list[str] = []
        seen_cols: set[str] = set()
        for prop_row in head_props:
            if prop_row is None:
                continue
            for key in prop_row:
                if key not in seen_cols:
                    seen_cols.add(key)
                    col_names.append(key)
        extra_cols = max(0, len(col_names) - max_cols)
        visible_cols = col_names[:max_cols]

        headers = ['<th>#</th>', '<th>geometry</th>']
        if has_ids:
            headers.append('<th>id</th>')
        headers.extend(f'<th>{html_lib.escape(col)}</th>' for col in visible_cols)
        if extra_cols:
            headers.append(f'<th>+{extra_cols} more</th>')

        body_rows: list[str] = []
        for idx in range(shown):
            geom = self.geometries[idx]
            if geom is None:
                geom_cell = '<span style="opacity:0.6">missing</span>'
            else:
                svg = geom._repr_svg_()
                geom_cell = (
                    '<div style="width:48px;height:36px;display:inline-flex;'
                    'align-items:center;justify-content:center;overflow:hidden">'
                    f'{svg}</div>'
                )
            cells = [f'<td style="opacity:0.65">{idx}</td>', f'<td>{geom_cell}</td>']
            if has_ids:
                id_val = head_ids[idx]
                id_text = '' if id_val is None else html_lib.escape(repr(id_val))
                cells.append(
                    '<td style="font-family:ui-monospace,SFMono-Regular,Menlo,monospace">'
                    f'{id_text}</td>'
                )
            prop_row = head_props[idx]
            for col in visible_cols:
                if prop_row is None or col not in prop_row:
                    cell_text = ''
                else:
                    raw = repr(prop_row[col])
                    if len(raw) > 60:
                        raw = f'{raw[:57]}...'
                    cell_text = html_lib.escape(raw)
                cells.append(f'<td>{cell_text}</td>')
            if extra_cols:
                cells.append('<td style="opacity:0.5">…</td>')
            body_rows.append(f'<tr>{"".join(cells)}</tr>')

        table_html = (
            '<table style="border-collapse:collapse;margin-top:4px">'
            f'<thead><tr>{"".join(headers)}</tr></thead>'
            f'<tbody>{"".join(body_rows)}</tbody></table>'
            if shown > 0
            else ''
        )
        return (
            '<div class="gometry-features-html" style="font-family:system-ui,sans-serif;'
            'font-size:13px">'
            f'<div style="margin-bottom:4px;opacity:0.85">{total} features'
            f'{crs_badge}{suffix}</div>{table_html}</div>'
        )


def _restore_features_v2(
    geometries: GeometryArray[Geometry | None],
    data: tuple[str, Any],
    ids: Iterable[Any] | None,
    id_column: str | None,
    arrow_schema: Any,
    geometry_column: str | None,
) -> Features:
    kind, values = data
    if kind == 'columns':
        result = Features.from_columns(geometries, columns=values, ids=ids)
    elif kind == 'rows':
        rows, projection = values
        result = Features(geometries, properties=rows, ids=ids)
        if projection is not None:
            result = Features._from_property_rows(
                result.geometries,
                result._properties.project_admitted(projection),
                result.ids,
                result._id_column,
            )
    elif kind == 'mixed':
        columns, rows, groups, projection = values
        result = (
            Features.from_columns(geometries, columns=columns, ids=ids)
            if columns is not None
            else Features(geometries, properties=rows, ids=ids)
        )
        for group in groups:
            result = result.with_columns(group)
        if projection is not None:
            result = Features._from_property_rows(
                result.geometries,
                result._properties.project_admitted(projection),
                result.ids,
                result._id_column,
            )
    else:
        error = ParseError('unknown feature snapshot representation')
        error.format = 'pickle'
        raise error
    object.__setattr__(result, '_id_column', id_column)
    object.__setattr__(result, '_arrow_schema', arrow_schema)
    object.__setattr__(result, '_geometry_column', geometry_column)
    return result


class Extremes(NamedTuple, Generic[_ExtremeT]):
    """The westmost/southmost/eastmost/northmost vertices of a geometry.

    Returned by `Geometry.extremes()` (four scalar `Point` fields, or ``None``
    for an empty geometry) and `GeometryArray.extremes()` (four row-aligned
    ``GeometryArray[Point | None]`` columns; missing rows remain missing and
    present empty rows contain empty points). Unpacks as ``(west, south, east,
    north)``; ties keep the first vertex in storage order, and Z/M ordinates are
    carried through.
    """

    west: _ExtremeT
    """The vertex with the smallest X."""

    south: _ExtremeT
    """The vertex with the smallest Y."""

    east: _ExtremeT
    """The vertex with the largest X."""

    north: _ExtremeT
    """The vertex with the largest Y."""

    def __reduce__(self) -> tuple[Callable[..., Extremes[_ExtremeT]], tuple[Any, ...]]:
        return _restore_extremes_v1, tuple(self)


def _restore_extremes_v1(
    west: _ExtremeT, south: _ExtremeT, east: _ExtremeT, north: _ExtremeT
) -> Extremes[_ExtremeT]:
    return Extremes(west, south, east, north)


class PolygonizeResult(NamedTuple, Generic[_GroupMissingT_co]):
    """Full polygonization output: the polygons plus the leftover linework.

    Returned by `polygonize_all(diagnostics=True)`; unpacks as ``(polygons, cut_edges,
    dangles, invalid_rings)``, or use the named fields. ``polygons`` is the
    pooled result; each diagnostic is a `ListArray` of `GeometryArray[LineString]`
    rows, one per input source. Missing sources yield ``None`` rows, distinct
    from present sources with no diagnostic linework. The generic argument is
    ``None`` when source rows may be missing; it defaults to ``Never`` for dense
    source rows.
    """

    polygons: GeometryArray[Polygon]
    """The polygons formed from the noded linework."""

    cut_edges: ListArray[GeometryArray[LineString] | _GroupMissingT_co]
    """Noded edges that are not part of a polygon, grouped by source row."""

    dangles: ListArray[GeometryArray[LineString] | _GroupMissingT_co]
    """Noded edges with at least one free end, grouped by source row."""

    invalid_rings: ListArray[GeometryArray[LineString] | _GroupMissingT_co]
    """Invalid noded rings or duplicate edges, grouped by source row."""

    def __reduce__(
        self,
    ) -> tuple[Callable[..., PolygonizeResult[_GroupMissingT_co]], tuple[Any, ...]]:
        return _restore_polygonize_result_v1, tuple(self)


def _restore_polygonize_result_v1(
    polygons: GeometryArray[Polygon],
    cut_edges: ListArray[GeometryArray[LineString] | _GroupMissingT_co],
    dangles: ListArray[GeometryArray[LineString] | _GroupMissingT_co],
    invalid_rings: ListArray[GeometryArray[LineString] | _GroupMissingT_co],
) -> PolygonizeResult[_GroupMissingT_co]:
    return PolygonizeResult(polygons, cut_edges, dangles, invalid_rings)


class TriangleMesh(NamedTuple):  # ruff: ignore[eq-without-hash] — set after NamedTuple creation
    """Indexed triangles and source rings for one or more planar geometries.

    `Geometry.triangle_mesh()` returns the same layout as a one-row call to
    `GeometryArray.triangle_mesh()`. Use ``mesh.vertices[mesh.triangles]`` to
    gather the three vertices of every triangle. All arrays are fresh,
    writable NumPy arrays. Editing them does not change the source geometry.

    Each offset array contains cumulative int64 counts starting at zero.
    Consecutive offsets bound a half-open slice: for input row ``i``, take
    ``start, stop = mesh.triangle_offsets[i:i + 2]`` and index
    ``mesh.triangles[start:stop]``. Empty and missing rows have no triangles.
    Explicit empty MultiPolygon members keep their polygon slots but have
    no rings. Only missing rows have ``is_missing[i]`` set.
    """

    vertices: np.ndarray[tuple[int, int], np.dtype[np.float64]]
    """Float64 coordinates in source order, omitting only each ring's final
    closing coordinate. Shape ``(V, D)``, with one column per axis in
    ``coordinate_axes`` and NaN for absent Z or M values.
    """

    triangles: np.ndarray[tuple[int, int], np.dtype[np.int64]]
    """Int64 array of shape ``(T, 3)``. Each triple indexes ``vertices`` from
    zero across the whole mesh, in counterclockwise XY order. Earcut may
    skip collinear vertices. Constrained triangulation uses the first
    occurrence of a repeated XY position within the input row.
    """

    ring_offsets: np.ndarray[tuple[int], np.dtype[np.int64]]
    """Vertex ranges for each ring."""

    polygon_offsets: np.ndarray[tuple[int], np.dtype[np.int64]]
    """Ring ranges for each polygon, exterior first, then holes."""

    geometry_offsets: np.ndarray[tuple[int], np.dtype[np.int64]]
    """Polygon ranges for each input row."""

    triangle_offsets: np.ndarray[tuple[int], np.dtype[np.int64]]
    """Triangle ranges for each input row, not each polygon."""

    is_missing: np.ndarray[tuple[int], np.dtype[np.bool_]]
    """One boolean per input row, true for ``None``."""

    coordinate_axes: CoordinateAxes
    """Vertex column order: XY, XYZ, XYM or XYZM. Takes the union of axes
    declared by present geometries, including empty ones. Defaults to XY
    if there are no present geometries.
    """

    # Tuple comparisons would ask NumPy for the truth of entire arrays.
    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, TriangleMesh)
            and self.coordinate_axes == other.coordinate_axes
            and all(
                np.array_equal(a, b, equal_nan=True)
                for a, b in zip(self[:-1], other[:-1], strict=True)
            )
        )

    def __ne__(self, other: object) -> bool:
        return not self == other

    def __reduce__(self) -> tuple[Callable[..., TriangleMesh], tuple[Any, ...]]:
        return _restore_triangle_mesh_v1, tuple(self)


# NamedTuple would treat an annotated __hash__ inside the class as a field.
TriangleMesh.__hash__ = None  # type: ignore[assignment]


def _restore_triangle_mesh_v1(
    vertices: np.ndarray[tuple[int, int], np.dtype[np.float64]],
    triangles: np.ndarray[tuple[int, int], np.dtype[np.int64]],
    ring_offsets: np.ndarray[tuple[int], np.dtype[np.int64]],
    polygon_offsets: np.ndarray[tuple[int], np.dtype[np.int64]],
    geometry_offsets: np.ndarray[tuple[int], np.dtype[np.int64]],
    triangle_offsets: np.ndarray[tuple[int], np.dtype[np.int64]],
    is_missing: np.ndarray[tuple[int], np.dtype[np.bool_]],
    coordinate_axes: CoordinateAxes,
) -> TriangleMesh:
    return TriangleMesh(
        vertices,
        triangles,
        ring_offsets,
        polygon_offsets,
        geometry_offsets,
        triangle_offsets,
        is_missing,
        coordinate_axes,
    )


class SupportsGeoInterface(Protocol[_GeoJsonInterfaceT_co]):
    """Any object exposing a typed GeoJSON-like ``__geo_interface__`` mapping."""

    @property
    def __geo_interface__(self) -> _GeoJsonInterfaceT_co: ...


class SupportsToWkt(Protocol):
    """An object that serializes itself to WKT — e.g. a ``gometry.CRS`` or
    ``pyproj.CRS``.
    """

    def to_wkt(self) -> str: ...


class _SupportsToAuthority(Protocol):
    def to_authority(
        self,
    ) -> tuple[str, str | SupportsIndex] | list[str | SupportsIndex] | None: ...


class _SupportsToEpsg(Protocol):
    def to_epsg(self) -> SupportsIndex | None: ...


class _SupportsToJson(Protocol):
    def to_json(self) -> str: ...


_CrsDirectInput: TypeAlias = (
    str
    | SupportsIndex
    | tuple[str, str | SupportsIndex]
    | list[str | SupportsIndex]
    | Mapping[str, Any]
    | SupportsToWkt
    | _SupportsToAuthority
    | _SupportsToEpsg
    | _SupportsToJson
)


class _SupportsDirectCrsHolder(Protocol):
    @property
    def crs(self) -> _CrsDirectInput | None: ...


class _SupportsDirectSrsHolder(Protocol):
    @property
    def srs(self) -> _CrsDirectInput | None: ...


_CrsNestedInput: TypeAlias = (
    _CrsDirectInput | _SupportsDirectCrsHolder | _SupportsDirectSrsHolder
)


class _SupportsCrsHolder(Protocol):
    @property
    def crs(self) -> _CrsNestedInput | None: ...


class _SupportsSrsHolder(Protocol):
    @property
    def srs(self) -> _CrsNestedInput | None: ...


#: A float lane: any iterable of floats, or a PEP-3118 buffer exporter
#: (numpy arrays — float32 included — ``array.array``, memoryviews). Buffer
#: values are copied into native storage; float32 values are converted to f64.
FloatColumn: TypeAlias = Iterable[float] | Buffer

#: One float per geometry: a scalar broadcasts, or pass an iterable /
#: zero-copy buffer with one value per element.
FloatInput: TypeAlias = FloatScalar | ScalarFloatArray | FloatColumn

ParseFormat: TypeAlias = Literal[
    'wkt',
    'wkb',
    'geojson',
    'geo_interface',
    'geoarrow',
    'geoparquet',
    'mvt',
    'mlt',
    'h3',
    's2',
    'geohash',
    'tile',
    'quadkey',
    'polyline',
    'pluscode',
    'osm_shortlink',
    'pickle',
]

#: Anything accepted where a CRS is expected: an authority string
#: (``'EPSG:4326'``, WKT, PROJ), an integer-like EPSG code, an
#: ``(authority, code)`` pair, a PROJJSON/CF mapping, or a CRS-like object
#: exposing a supported conversion or holder protocol (including ``gometry.CRS``
#: and ``pyproj.CRS``).
CrsInput: TypeAlias = _CrsNestedInput | _SupportsCrsHolder | _SupportsSrsHolder

# ---------------------------------------------------------------------------
# Structured return shapes (GeoJSON + CRS metadata TypedDict catalog).
# ---------------------------------------------------------------------------


class GeoJsonPointGeometry(TypedDict):
    """GeoJSON Point geometry (RFC 7946 §3.1.2)."""

    type: Literal['Point']
    coordinates: GeoJsonPosition


class GeoJsonMultiPointGeometry(TypedDict):
    """GeoJSON MultiPoint geometry (RFC 7946 §3.1.3)."""

    type: Literal['MultiPoint']
    coordinates: Sequence[GeoJsonPosition]


class GeoJsonLineStringGeometry(TypedDict):
    """GeoJSON LineString geometry (RFC 7946 §3.1.4)."""

    type: Literal['LineString']
    coordinates: Sequence[GeoJsonPosition]


class GeoJsonMultiLineStringGeometry(TypedDict):
    """GeoJSON MultiLineString geometry (RFC 7946 §3.1.5)."""

    type: Literal['MultiLineString']
    coordinates: Sequence[Sequence[GeoJsonPosition]]


class GeoJsonPolygonGeometry(TypedDict):
    """GeoJSON Polygon geometry (RFC 7946 §3.1.6)."""

    type: Literal['Polygon']
    coordinates: Sequence[Sequence[GeoJsonPosition]]


class GeoJsonMultiPolygonGeometry(TypedDict):
    """GeoJSON MultiPolygon geometry (RFC 7946 §3.1.7)."""

    type: Literal['MultiPolygon']
    coordinates: Sequence[Sequence[Sequence[GeoJsonPosition]]]


class GeoJsonGeometryCollectionGeometry(TypedDict):
    """GeoJSON GeometryCollection (RFC 7946 §3.1.8)."""

    type: Literal['GeometryCollection']
    geometries: Sequence[GeoJsonGeometry]


GeoJsonGeometry: TypeAlias = (
    GeoJsonPointGeometry
    | GeoJsonMultiPointGeometry
    | GeoJsonLineStringGeometry
    | GeoJsonMultiLineStringGeometry
    | GeoJsonPolygonGeometry
    | GeoJsonMultiPolygonGeometry
    | GeoJsonGeometryCollectionGeometry
)
"""Geometry mapping shape shared by GeoJSON and ``__geo_interface__``.

The type describes structure, not the RFC 7946 coordinate domain. Protocol
mappings can contain pixel or projected coordinates and preserve ring order.

Every geometry kind requires its payload key: ``coordinates`` for all kinds
except ``GeometryCollection``, which requires ``geometries``. A Feature may
carry ``geometry: None`` to represent a missing geometry row; missing payload
keys are rejected at parse time.
"""


class GeoJsonFeature(TypedDict):
    """Feature mapping shape shared by GeoJSON and ``__geo_interface__``.

    ``geometry`` may be ``None`` to represent a missing geometry.
    """

    type: Literal['Feature']
    geometry: GeoJsonGeometry | None
    properties: NotRequired[Mapping[str, object] | None]
    id: NotRequired[str | int | float]


class GeoJsonFeatureNonNull(TypedDict):
    """A GeoJSON Feature with a non-null geometry (scalar ``from_geojson``)."""

    type: Literal['Feature']
    geometry: GeoJsonGeometry
    properties: NotRequired[Mapping[str, object] | None]
    id: NotRequired[str | int | float]


class GeoJsonFeatureCollection(TypedDict):
    """FeatureCollection shape shared by GeoJSON and ``__geo_interface__``."""

    type: Literal['FeatureCollection']
    features: Sequence[GeoJsonFeature]


class CrsAreaBounds(TypedDict):
    west: float
    south: float
    east: float
    north: float


class CrsAreaOfUse(CrsAreaBounds):
    name: str | None


class CrsAreaOfInterestLike(Protocol):
    west_lon_degree: float
    south_lat_degree: float
    east_lon_degree: float
    north_lat_degree: float


CrsAreaInput: TypeAlias = (
    tuple[float, float, float, float]
    | Iterable[float]
    | CrsAreaBounds
    | Mapping[str, float]
    | CrsAreaOfInterestLike
)


class CrsAuthorityObject(TypedDict):
    crs: str
    definition: NotRequired[str]
    authority: str | None
    code: str | None
    name: str | None
    kind: CrsKind
    deprecated: bool
    area_of_use: CrsAreaOfUse | None


class CrsAxisInfo(TypedDict):
    name: str | None
    abbreviation: str | None
    direction: str | None
    unit_name: str | None
    unit_conversion_factor: float


class CrsDatumInfo(TypedDict):
    name: str | None
    authority: str | None
    code: str | None
    kind: str | None
    frame_reference_epoch: float | None
    ensemble_accuracy: float | None
    ensemble_members: list[CrsDatumInfo]


class CrsEllipsoidInfo(TypedDict):
    name: str | None
    semi_major_meter: float
    semi_minor_meter: float
    inverse_flattening: float
    is_semi_minor_computed: bool


class CrsPrimeMeridianInfo(TypedDict):
    name: str | None
    longitude: float
    unit_name: str | None
    unit_conversion_factor: float


class CrsCfAxisInfo(TypedDict):
    standard_name: str
    long_name: str
    units: str
    axis: str
    positive: str


class CrsCfInfo(TypedDict, total=False):
    crs_wkt: str
    spatial_ref: str
    semi_major_axis: float
    semi_minor_axis: float
    inverse_flattening: float
    reference_ellipsoid_name: str
    longitude_of_prime_meridian: float
    prime_meridian_name: str
    geographic_crs_name: str
    horizontal_datum_name: str
    projected_crs_name: str
    grid_mapping_name: str
    latitude_of_projection_origin: float
    longitude_of_central_meridian: float
    longitude_of_projection_origin: float
    perspective_point_height: float
    sweep_angle_axis: str
    fixed_angle_axis: str
    false_easting: float
    false_northing: float
    scale_factor_at_central_meridian: float
    scale_factor_at_projection_origin: float
    standard_parallel: float | list[float]
    straight_vertical_longitude_from_pole: float
    # Native projected linear unit token for CF→PROJ parse (m / ft / us-ft).
    units: str
    proj_units: str


class CrsDomainInfo(TypedDict):
    scope: str | None
    area_of_use: CrsAreaOfUse | None


class CrsMethodInfo(TypedDict):
    name: str | None
    authority: str | None
    code: str | None


class CrsOperationParameterInfo(TypedDict):
    name: str | None
    authority: str | None
    code: str | None
    value: float
    value_string: str | None
    unit_conversion_factor: float
    unit_name: str | None
    unit_authority: str | None
    unit_code: str | None
    unit_category: str | None


class CrsGridInfo(TypedDict):
    short_name: str | None
    full_name: str | None
    package_name: str | None
    available: bool


class CrsGridDatabaseInfo(TypedDict):
    name: str
    full_name: str | None
    package_name: str | None
    url: str | None
    direct_download: bool
    available: bool


class CrsCoordinateOperationInfo(TypedDict):
    name: str | None
    description: str | None
    definition: str | None
    accuracy: float | None
    has_inverse: bool
    has_ballpark_transformation: bool
    requires_coordinate_epoch: bool
    method: CrsMethodInfo | None
    parameters: list[CrsOperationParameterInfo]
    grids: list[CrsGridInfo]
    steps: list[CrsCoordinateOperationInfo]
    area_of_use: CrsAreaOfUse | None
    instantiable: bool


class CrsInfo(TypedDict):
    crs: str
    name: str | None
    authority: str | None
    code: str | None
    kind: CrsKind
    is_derived: bool
    deprecated: bool
    remarks: str | None
    scope: str | None
    sub_crs: list[CrsAuthorityObject]
    source_crs: CrsAuthorityObject | None
    target_crs: CrsAuthorityObject | None
    coordinate_operation: CrsCoordinateOperationInfo | None
    geodetic_crs: CrsAuthorityObject | None
    horizontal_datum: CrsAuthorityObject | None
    domains: list[CrsDomainInfo]
    datum: CrsDatumInfo | None
    ellipsoid: CrsEllipsoidInfo | None
    prime_meridian: CrsPrimeMeridianInfo | None
    celestial_body: str | None
    coordinate_system: str | None
    axis_order: list[str]
    axes: list[CrsAxisInfo]
    has_point_motion_operation: bool
    is_geographic: bool
    is_projected: bool
    is_vertical: bool
    is_geocentric: bool
    is_compound: bool
    is_engineering: bool
    is_bound: bool
    area_of_use: CrsAreaOfUse | None


class CrsEngineInfo(TypedDict):
    backend: str
    bundled_proj: bool
    version: str | None
    release: str | None
    major: int
    minor: int
    patch: int
    search_path: str | None
    paths: list[str]
    database_path: str | None
    database_metadata: dict[str, str]
    user_writable_directory: str | None


class CrsCacheBucketInfo(TypedDict):
    name: str
    entries: int
    capacity: int


class CrsCacheInfo(TypedDict):
    """CRS cache state and current-thread transform-engine observations.

    ``last_transform_engine`` answers whether the most recent transform used
    the accelerated ``'in_core'`` engine or bundled ``'proj'``;
    ``transform_invocations`` counts actual in-core batches and PROJ calls
    since the last cache clear/reset.
    """

    generation: int
    total_entries: int
    total_capacity: int
    buckets: list[CrsCacheBucketInfo]
    last_transform_engine: Literal['in_core', 'proj'] | None
    transform_invocations: int


class CrsRuntimeConfig(TypedDict):
    search_paths: list[str] | None
    user_writable_directory: str | None


class CrsCatalogInfo(CrsAuthorityObject):
    projection_method_name: str | None
    celestial_body: str | None


class CrsUnitInfo(TypedDict):
    authority: str | None
    code: str | None
    name: str | None
    category: str | None
    conversion_factor: float
    proj_short_name: str | None


class CrsIdentifyCandidate(TypedDict):
    crs: str
    name: str | None
    authority: str | None
    code: str | None
    confidence: int


class CrsCelestialBodyInfo(TypedDict):
    authority: str | None
    name: str | None


class CrsOperationInfo(CrsCoordinateOperationInfo):
    source: str
    target: str
    source_epoch: float | None
    target_epoch: float | None


class CrsProjectionFactors(TypedDict):
    meridional_scale: float
    parallel_scale: float
    areal_scale: float
    angular_distortion: float
    meridian_parallel_angle: float
    meridian_convergence: float
    tissot_semimajor: float
    tissot_semiminor: float
    dx_dlam: float
    dx_dphi: float
    dy_dlam: float
    dy_dphi: float


class CrsProjectionFactorsBatch(TypedDict):
    meridional_scale: Float64Array
    parallel_scale: Float64Array
    areal_scale: Float64Array
    angular_distortion: Float64Array
    meridian_parallel_angle: Float64Array
    meridian_convergence: Float64Array
    tissot_semimajor: Float64Array
    tissot_semiminor: Float64Array
    dx_dlam: Float64Array
    dx_dphi: Float64Array
    dy_dlam: Float64Array
    dy_dphi: Float64Array


class CrsProjOperationCatalogInfo(TypedDict):
    id: str
    description: str | None


class CrsEllipsoidCatalogInfo(TypedDict):
    id: str
    semi_major: str | None
    definition: str | None
    name: str | None


class CrsPrimeMeridianCatalogInfo(TypedDict):
    id: str
    definition: str | None
