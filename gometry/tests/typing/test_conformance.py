"""Static conformance for the stub's overload narrowing.

Every ``assert_type`` here is checked by a targeted pyright run in
``tools/gates/_check_typing_runtime.py`` (pyproject scopes the default pyright gate
to ``python/gometry`` only, so pytest alone does not type-check this file).
A wrong overload order, a TypeVar that stops flowing, or an orphaned overload
set therefore fails the typing-runtime gate — the ``h3_cell`` overloads were
once silently obscured by a stray bare def, which only a static probe like
this catches. At runtime ``assert_type`` is a no-op; the tiny fixtures keep
the module cheap to execute as an ordinary test, and the single test
function asserts the few values whose runtime class must match the narrowed
static type.
"""

# pandas and GeoPandas do not ship mypy-readable inline typing metadata; the
# pyright lane supplies their external stubs while both checkers still verify
# gometry's native method signatures and return narrowing.
# mypy: disable-error-code="import-untyped"

from __future__ import annotations

import types
from collections.abc import Callable, Generator, Iterable, Sequence
from typing import (
    TYPE_CHECKING,
    Any,
    Never,
    SupportsIndex,
    TypeVar,
    assert_type,
    cast,
    reveal_type,
)

import gometry as gm
import gometry._types as sht
import numpy as np
import numpy.typing as npt

if TYPE_CHECKING:
    import io

    import pyarrow as pa
    from lonboard import Map

POINT = gm.Point(1, 1)
LINE = gm.LineString([(0, 0), (1, 1), (2, 0)])
GEOGRAPHIC_POINT = gm.Point(0, 0, space=gm.Space(crs=4326))
GEOGRAPHIC_LINE = gm.LineString([(0, 0), (1, 1), (2, 0)], space=gm.Space(crs=4326))
GEOGRAPHIC_POINTS = gm.GeometryArray([GEOGRAPHIC_POINT, None])
METER_LINE = gm.LineString([(0, 0), (1, 1), (2, 0)], space=gm.Space(crs=3857))
METER_POINT = gm.Point(1, 1, space=gm.Space(crs=3857))
METER_LINES = gm.GeometryArray([METER_LINE])
GEOGRAPHIC_LINES = gm.GeometryArray([GEOGRAPHIC_LINE])
MEASURED_LINE = gm.LineString([(0, 0, 0, 0), (1, 1, 0, 10), (2, 0, 0, 20)])
M_STATION_COLUMN = cast(
    'sht.FloatColumn',
    np.array([5.0, 15.0], dtype=np.float64),
)
MEASURED_LINES = gm.GeometryArray([MEASURED_LINE])
NULLABLE_MEASURED_LINES = gm.GeometryArray([MEASURED_LINE, None])
PROJECTED_LINE = gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=3857))
PROJECTED_POINT = gm.Point(1, 1, space=gm.Space(crs=3857))
POLY = gm.box(0, 0, 2, 2)
MULTILINE = gm.MultiLineString([LINE])
MULTIPOINT = gm.MultiPoint([POINT, gm.Point(2, 2)])
MULTIPOLYGON = gm.MultiPolygon([POLY])
COLLECTION = gm.GeometryCollection([POINT, LINE])
POINTS = gm.GeometryArray([POINT, gm.Point(2, 2)])
NULLABLE_POINTS = gm.GeometryArray([POINT, None])
BATCH_POINTS: list[gm.Point | None] = [POINT, None, gm.Point(3, 4)]
LINES = gm.GeometryArray([LINE])
LINES2 = gm.GeometryArray([LINE, LINE])
NULLABLE_LINES = gm.GeometryArray([LINE, None])
MULTILINES = gm.GeometryArray([MULTILINE])
NULLABLE_MULTILINES = gm.GeometryArray([MULTILINE, None])
MULTIPOINTS = gm.GeometryArray([MULTIPOINT])
NULLABLE_MULTIPOINTS = gm.GeometryArray([MULTIPOINT, None])
POLYS = gm.GeometryArray([POLY])
_Float64Array1D = np.ndarray[tuple[int], np.dtype[np.float64]]
_Int64Array1D = np.ndarray[tuple[int], np.dtype[np.int64]]
NULLABLE_POLYGONS = gm.GeometryArray([POLY, None])
MULTIPOLYGONS = gm.GeometryArray([MULTIPOLYGON])
NULLABLE_MULTIPOLYGONS = gm.GeometryArray([MULTIPOLYGON, None])
COLLECTIONS = gm.GeometryArray([COLLECTION])
NULLABLE_COLLECTIONS = gm.GeometryArray([COLLECTION, None])
GENERAL_GEOMETRIES: gm.GeometryArray[gm.Geometry] = gm.GeometryArray([
    POINT,
    MULTIPOINT,
])
NULLABLE_GENERAL_GEOMETRIES: gm.GeometryArray[gm.Geometry | None] = gm.GeometryArray([
    POINT,
    None,
])
MIXED_PARTS: gm.GeometryArray[gm.Point | gm.MultiPoint] = gm.GeometryArray([
    POINT,
    MULTIPOINT,
])
NORMALIZED: bool = True

_GeometryT = TypeVar('_GeometryT', bound=gm.Geometry)

if TYPE_CHECKING:
    from decimal import Decimal
    from fractions import Fraction
    from typing import SupportsFloat

    _dense_points: gm.GeometryArray[gm.Point] = gm.GeometryArray([POINT])
    _nullable_points: gm.GeometryArray[gm.Point | None] = gm.GeometryArray([
        POINT,
        None,
    ])
    _point_rows: list[gm.Point] = [POINT, gm.Point(2, 2)]
    _nullable_point_rows: list[gm.Point | None] = [POINT, None]
    _coordinate_rows = np.array([[1.0, 2.0, 3.0], [4.0, 5.0, 6.0]])
    _geometry_rows: list[gm.Geometry | None] = [POLY, None]


def _check_epoch_input_families(
    float_epoch: SupportsFloat,
    index_epoch: SupportsIndex,
    decimal_epoch: Decimal,
    fraction_epoch: Fraction,
    numpy_float_epoch: np.float64,
    numpy_index_epoch: np.int64,
    numpy_array_epoch: np.ndarray[tuple[()], np.dtype[np.float64]],
    arrow_column: pa.Array,
    polars_column: sht.PolarsSeries,
    wkb_rows: np.ndarray[tuple[int], np.dtype[np.uint8]],
    bounds_rows: np.ndarray[tuple[int, int], np.dtype[np.float64]],
    coordinate_rows: np.ndarray[tuple[int], np.dtype[np.float64]],
    features: bool,
) -> None:
    reveal_type(gm.Point())
    reveal_type(gm.Point(POINT, space=gm.Space(crs=4326, epoch=float_epoch)))
    reveal_type(gm.Point(1, 2, space=gm.Space(crs=4326, epoch=float_epoch)))
    reveal_type(gm.Point(1, 2, space=gm.Space(crs=4326, epoch=decimal_epoch)))
    reveal_type(gm.Point(1, 2, space=gm.Space(crs=4326, epoch=fraction_epoch)))
    reveal_type(
        gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=4326, epoch=index_epoch))
    )
    reveal_type(
        gm.LineString(
            x=[0, 1], y=[0, 1], space=gm.Space(crs=4326, epoch=numpy_float_epoch)
        )
    )
    reveal_type(
        gm.Polygon(
            [(0, 0), (1, 0), (1, 1), (0, 0)],
            space=gm.Space(crs=4326, epoch=numpy_float_epoch),
        )
    )
    reveal_type(
        gm.Polygon(
            x=[0, 1, 1, 0],
            y=[0, 0, 1, 0],
            space=gm.Space(crs=4326, epoch=numpy_array_epoch),
        )
    )
    reveal_type(
        gm.MultiPoint(
            [(0, 0), (1, 1)], space=gm.Space(crs=4326, epoch=numpy_index_epoch)
        )
    )
    reveal_type(
        gm.MultiPoint(
            x=[0, 1], y=[0, 1], space=gm.Space(crs=4326, epoch=numpy_array_epoch)
        )
    )
    reveal_type(
        gm.MultiLineString(
            [[(0, 0), (1, 1)]], space=gm.Space(crs=4326, epoch=numpy_array_epoch)
        )
    )
    reveal_type(
        gm.MultiPolygon(
            [[[(0, 0), (1, 0), (1, 1), (0, 0)]]],
            space=gm.Space(crs=4326, epoch=float_epoch),
        )
    )
    reveal_type(
        gm.GeometryCollection([POINT], space=gm.Space(crs=4326, epoch=index_epoch))
    )

    reveal_type(
        gm.GeometryArray([POINT], space=gm.Space(crs=4326, epoch=numpy_index_epoch))
    )
    reveal_type(
        gm.GeometryArray(
            [POINT, None], space=gm.Space(crs=4326, epoch=numpy_array_epoch)
        )
    )
    reveal_type(gm.box(0, 0, 1, 1, space=gm.Space(crs=4326, epoch=float_epoch)))
    reveal_type(gm.box(170, -10, -170, 10, space=gm.Space(crs=4326, epoch=index_epoch)))
    reveal_type(
        gm.boxes(0, 0, [1, 2], [1, 2], space=gm.Space(crs=4326, epoch=index_epoch))
    )
    reveal_type(
        gm.boxes(
            [170, -10],
            [-10, -10],
            [-170, 10],
            [10, 10],
            space=gm.Space(crs=4326, epoch=numpy_float_epoch),
        )
    )
    reveal_type(
        gm.points([(0, 0), (1, 1)], space=gm.Space(crs=4326, epoch=numpy_float_epoch))
    )
    reveal_type(gm.points([0, 1], [0, 1], space=gm.Space(crs=4326, epoch=index_epoch)))
    reveal_type(
        gm.line_strings(
            [[(0, 0), (1, 1)]], space=gm.Space(crs=4326, epoch=numpy_index_epoch)
        )
    )
    reveal_type(
        gm.polygons(
            [[(0, 0), (1, 0), (1, 1), (0, 0)]],
            space=gm.Space(crs=4326, epoch=index_epoch),
        )
    )
    reveal_type(
        gm.multi_points([[(0, 0), (1, 1)]], space=gm.Space(crs=4326, epoch=float_epoch))
    )
    reveal_type(
        gm.multi_line_strings(
            [[[(0, 0), (1, 1)]]], space=gm.Space(crs=4326, epoch=numpy_array_epoch)
        )
    )
    reveal_type(
        gm.multi_polygons(
            [[[[(0, 0), (1, 0), (1, 1), (0, 0)]]]],
            space=gm.Space(crs=4326, epoch=numpy_float_epoch),
        )
    )

    reveal_type(gm.from_wkt('POINT (0 0)', crs=4326, epoch=index_epoch))
    reveal_type(
        gm.from_wkt(['POINT (0 0)', 'POINT (1 1)'], crs=4326, epoch=float_epoch)
    )
    reveal_type(gm.from_wkt(['POINT (0 0)', None], crs=4326, epoch=numpy_array_epoch))
    reveal_type(gm.from_wkt(arrow_column, crs=4326, epoch=numpy_index_epoch))
    reveal_type(
        gm.from_wkb(b'\x01\x01\x00\x00\x00' + b'\x00' * 16, crs=4326, epoch=index_epoch)
    )
    reveal_type(
        gm.from_wkb(
            [b'\x01\x01\x00\x00\x00' + b'\x00' * 16], crs=4326, epoch=float_epoch
        )
    )
    reveal_type(gm.from_wkb(wkb_rows, crs=4326, epoch=numpy_array_epoch))
    reveal_type(gm.from_wkb(arrow_column, crs=4326, epoch=numpy_index_epoch))
    reveal_type(
        gm.from_geojson(
            '{"type":"Point","coordinates":[0,0]}',
            crs=4326,
            epoch=numpy_float_epoch,
        )
    )
    reveal_type(
        gm.from_geojson(
            '{"type":"Point","coordinates":[0,0]}',
            as_features=True,
            crs=4326,
            epoch=index_epoch,
        )
    )
    reveal_type(
        gm.from_geojson(
            ['{"type":"Point","coordinates":[0,0]}', None],
            crs=4326,
            epoch=numpy_array_epoch,
        )
    )
    reveal_type(
        gm.from_geojson(
            '{"type":"Point","coordinates":[0,0]}',
            as_features=features,
            crs=4326,
            epoch=numpy_index_epoch,
        )
    )
    reveal_type(gm.from_geojson(arrow_column, crs=4326, epoch=float_epoch))
    reveal_type(gm.from_polyline('encoded', crs=4326, epoch=float_epoch))
    reveal_type(gm.from_polyline(['encoded', None], crs=4326, epoch=numpy_array_epoch))
    reveal_type(gm.from_polyline(arrow_column, crs=4326, epoch=index_epoch))
    reveal_type(gm.from_arrow(arrow_column, crs=4326, epoch=numpy_index_epoch))
    reveal_type(gm.from_polars(polars_column, crs=4326, epoch=index_epoch))

    reveal_type(POINT.with_space(POINT.space.__replace__(epoch=numpy_float_epoch)))
    reveal_type(POINT.with_space(POINT.space.__replace__(epoch=None)))
    reveal_type(POINT.__replace__(space=POINT.space.__replace__(epoch=index_epoch)))
    reveal_type(
        POINT.to_space(gm.Space(crs=3857, model='planar', epoch=numpy_index_epoch))
    )
    reveal_type(POINTS.with_space(POINTS.space.__replace__(epoch=numpy_array_epoch)))
    reveal_type(POINTS.to_space(gm.Space(crs=3857, model='planar', epoch=float_epoch)))
    assert_type(POINT.to_space(gm.Space(crs=3857, model='planar')), gm.Point)
    assert_type(
        POINTS.to_space(gm.Space(crs=3857, model='planar')),
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        NULLABLE_POINTS.to_space(gm.Space(crs=3857, model='planar')),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(
        POINT.to_space_vertices(
            gm.Space(crs=3857, model='planar'),
            accuracy=numpy_array_epoch,
        ),
        gm.Point,
    )
    assert_type(
        POINTS.to_space_vertices(gm.Space(crs=3857, model='planar')),
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        NULLABLE_POINTS.to_space_vertices(
            gm.Space(crs=3857, model='planar'),
            accuracy=numpy_array_epoch,
        ),
        gm.GeometryArray[gm.Point | None],
    )
    accuracy: np.ndarray[tuple[()], np.dtype[np.float64]] = np.array(1.0)
    assert_type(
        POINT.to_space_vertices(gm.Space(crs=3857), accuracy=accuracy),
        gm.Point,
    )
    assert_type(
        POINTS.to_space_vertices(gm.Space(crs=3857), accuracy=accuracy),
        gm.GeometryArray[gm.Point],
    )
    reveal_type(
        gm.CRS(4326).operation(3857, source_epoch=index_epoch, target_epoch=float_epoch)
    )
    reveal_type(
        gm.CRS(4326).operations(
            3857, source_epoch=numpy_index_epoch, target_epoch=numpy_float_epoch
        )
    )
    reveal_type(
        gm.crs_transform(
            4326,
            3857,
            1.0,
            2.0,
            source_epoch=index_epoch,
            target_epoch=float_epoch,
        )
    )
    reveal_type(
        gm.crs_transform(
            4326,
            3857,
            coordinate_rows,
            2.0,
            source_epoch=numpy_index_epoch,
            target_epoch=numpy_float_epoch,
        )
    )
    reveal_type(
        gm.crs_transform_bounds(
            4326,
            3857,
            (0.0, 0.0, 1.0, 1.0),
            source_epoch=numpy_index_epoch,
            target_epoch=numpy_float_epoch,
        )
    )
    reveal_type(
        gm.crs_transform_bounds(
            4326,
            3857,
            bounds_rows,
            source_epoch=index_epoch,
            target_epoch=numpy_float_epoch,
        )
    )
    reveal_type(
        gm.crs_roundtrip(
            4326,
            3857,
            1.0,
            2.0,
            source_epoch=index_epoch,
            target_epoch=float_epoch,
        )
    )
    reveal_type(
        gm.crs_roundtrip(
            4326,
            3857,
            coordinate_rows,
            2.0,
            source_epoch=numpy_index_epoch,
            target_epoch=numpy_float_epoch,
        )
    )

    reveal_type(gm.pluscode_encode(POINT))
    reveal_type(gm.pluscode_encode(8.0, 47.0))
    reveal_type(gm.pluscode_encode(_dense_points))
    reveal_type(gm.pluscode_encode(_nullable_points))
    reveal_type(gm.pluscode_encode([8.0, 9.0], [47.0, 48.0]))
    reveal_type(gm.pluscode_encode(_coordinate_rows[:, 0], 47.0))
    reveal_type(gm.osm_shortlink_encode(POINT))
    reveal_type(gm.osm_shortlink_encode(8.0, 47.0))
    reveal_type(gm.osm_shortlink_encode(_dense_points))
    reveal_type(gm.osm_shortlink_encode(_nullable_points))
    reveal_type(gm.osm_shortlink_encode([8.0, 9.0], [47.0, 48.0]))
    reveal_type(gm.osm_shortlink_encode(_coordinate_rows[:, 0], 47.0))

    reveal_type(gm.pluscode_shorten('9C3W9QCJ+2VX', POINT))
    reveal_type(gm.pluscode_shorten(['9C3W9QCJ+2VX'], POINT))
    reveal_type(gm.pluscode_shorten('9C3W9QCJ+2VX', [-1.2, -1.3], 51.0))
    reveal_type(gm.pluscode_shorten('9C3W9QCJ+2VX', _coordinate_rows[:, 0], 51.0))
    reveal_type(gm.pluscode_recover('CJ+2VX', POINT))
    reveal_type(gm.pluscode_recover(['CJ+2VX'], POINT))
    reveal_type(gm.pluscode_recover('CJ+2VX', [-1.2, -1.3], 51.0))
    reveal_type(gm.pluscode_recover('CJ+2VX', _coordinate_rows[:, 0], 51.0))

    def _reveal_nullable_geocode_decoders() -> None:
        reveal_type(gm.pluscode_polygon(['8FVC9G8F+6X']))
        reveal_type(gm.pluscode_polygon(['8FVC9G8F+6X', None]))
        reveal_type(gm.pluscode_shorten(['9C3W9QCJ+2VX'], POINT))
        reveal_type(gm.pluscode_shorten(['9C3W9QCJ+2VX', None], POINT))
        reveal_type(gm.pluscode_recover(['CJ+2VX'], POINT))
        reveal_type(gm.pluscode_recover(['CJ+2VX', None], POINT))
        reveal_type(gm.osm_shortlink_location(['0MbEUxVoG-']))
        reveal_type(gm.osm_shortlink_location(['0MbEUxVoG-', None]))
        assert_type(
            gm.pluscode_polygon(['8FVC9G8F+6X']),
            gm.GeometryArray[gm.Polygon],
        )
        assert_type(
            gm.pluscode_polygon(['8FVC9G8F+6X', None]),
            gm.GeometryArray[gm.Polygon | None],
        )
        assert_type(gm.pluscode_shorten(['9C3W9QCJ+2VX'], POINT), list[str])
        assert_type(
            gm.pluscode_shorten(['9C3W9QCJ+2VX', None], POINT),
            list[str | None],
        )
        assert_type(gm.pluscode_recover(['CJ+2VX'], POINT), list[str])
        assert_type(
            gm.pluscode_recover(['CJ+2VX', None], POINT),
            list[str | None],
        )
        assert_type(
            gm.osm_shortlink_location(['0MbEUxVoG-']),
            tuple[npt.NDArray[np.float64], npt.NDArray[np.float64], _Int64Array1D],
        )
        assert_type(
            gm.osm_shortlink_location(['0MbEUxVoG-', None]),
            tuple[npt.NDArray[np.float64], npt.NDArray[np.float64], _Int64Array1D],
        )

    reveal_type(gm.h3_cells(_dense_points, resolution=7))
    reveal_type(gm.h3_cells(_nullable_points, resolution=7))
    reveal_type(gm.h3_cells(_point_rows, resolution=7))
    reveal_type(gm.h3_cells(_nullable_point_rows, resolution=7))
    reveal_type(gm.h3_cells(_coordinate_rows, resolution=7))
    reveal_type(gm.h3_cells([1.0, 2.0], [3.0, 4.0], resolution=7))
    reveal_type(gm.s2_cells(_dense_points, level=12))
    reveal_type(gm.s2_cells(_nullable_points, level=12))
    reveal_type(gm.s2_cells(_point_rows, level=12))
    reveal_type(gm.s2_cells(_nullable_point_rows, level=12))
    reveal_type(gm.s2_cells(_coordinate_rows, level=12))
    reveal_type(gm.s2_cells([1.0, 2.0], [3.0, 4.0], level=12))
    reveal_type(gm.geohash_cells(_dense_points, precision=6))
    reveal_type(gm.geohash_cells(_nullable_points, precision=6))
    reveal_type(gm.geohash_cells(_point_rows, precision=6))
    reveal_type(gm.geohash_cells(_nullable_point_rows, precision=6))
    reveal_type(gm.geohash_cells(_coordinate_rows, precision=6))
    reveal_type(gm.geohash_cells([1.0, 2.0], [3.0, 4.0], precision=6))
    reveal_type(gm.tile_cells(_dense_points, zoom=12))
    reveal_type(gm.tile_cells(_nullable_points, zoom=12))
    reveal_type(gm.tile_cells(_point_rows, zoom=12))
    reveal_type(gm.tile_cells(_nullable_point_rows, zoom=12))
    reveal_type(gm.tile_cells(_coordinate_rows, zoom=12))
    reveal_type(gm.tile_cells([1.0, 2.0], [3.0, 4.0], zoom=12))

    reveal_type(gm.h3_cover(POLY, resolution=7))
    reveal_type(gm.h3_cover(_geometry_rows, resolution=7))
    reveal_type(gm.s2_cover(POLY, level=10))
    reveal_type(gm.s2_cover(POLY, level_mod=2))
    reveal_type(gm.s2_cover(_geometry_rows))
    reveal_type(gm.geohash_cover(POLY, precision=6))
    reveal_type(gm.geohash_cover(_geometry_rows, precision=6))
    reveal_type(gm.tile_cover(POLY, zoom=12))
    reveal_type(gm.tile_cover(_geometry_rows, zoom=12))

    _dense_h3 = gm.CellArray([gm.H3Cell(1.0, 2.0, resolution=7)])
    _nullable_h3 = gm.CellArray([gm.H3Cell(1.0, 2.0, resolution=7), None])
    _dense_s2 = gm.CellArray([gm.S2Cell(1.0, 2.0, level=12)])
    _nullable_s2 = gm.CellArray([gm.S2Cell(1.0, 2.0, level=12), None])
    _dense_geohash = gm.CellArray([gm.GeohashCell('u33d')])
    _nullable_geohash = gm.CellArray([gm.GeohashCell('u33d'), None])
    _dense_tile = gm.CellArray([gm.Tile(x=4, y=5, zoom=5)])
    _nullable_tile = gm.CellArray([gm.Tile(x=4, y=5, zoom=5), None])
    reveal_type(_dense_h3.contains(_dense_h3[0]))
    reveal_type(_dense_h3.contains(_dense_h3[0].id))
    reveal_type(_nullable_h3.contains(_dense_h3[0].token))
    reveal_type(_nullable_h3.intersects(_dense_h3[0].id))
    reveal_type(_dense_s2.contains(_dense_s2[0].id))
    reveal_type(_nullable_s2.intersects(_dense_s2[0].token))
    reveal_type(_dense_geohash.contains(_dense_geohash[0].token))
    reveal_type(_nullable_geohash.intersects(_dense_geohash[0].token))
    reveal_type(_dense_tile.contains(_dense_tile[0].id))
    reveal_type(_nullable_tile.intersects(_dense_tile[0].token))

    reveal_type(_dense_h3.token)
    reveal_type(_nullable_h3.token)
    reveal_type(_dense_h3.to_numpy())
    reveal_type(_nullable_h3.to_numpy())
    reveal_type(_nullable_geohash.to_numpy())
    reveal_type(_dense_h3.__array__())
    reveal_type(_nullable_h3.__array__())

    reveal_type(_dense_h3.union(_nullable_h3))
    reveal_type(_dense_h3 | _nullable_h3)
    reveal_type(_dense_h3 & _nullable_h3)
    reveal_type(_dense_h3 - _nullable_h3)


class _RowIndex:
    def __index__(self) -> int:
        return 0


class _CoverIndex:
    def __init__(self, value: int) -> None:
        self.value = value

    def __index__(self) -> int:
        return self.value


cover_depth: SupportsIndex = _CoverIndex(4)
cover_budget: SupportsIndex = _CoverIndex(100)
assert_type(
    gm.h3_cover(GEOGRAPHIC_POINT, cover_depth, max_cells=cover_budget),
    gm.CellArray[gm.H3Cell],
)
assert_type(
    gm.geohash_cover(GEOGRAPHIC_POINT, cover_depth, max_cells=cover_budget),
    gm.CellArray[gm.GeohashCell],
)
assert_type(
    gm.tile_cover(GEOGRAPHIC_POINTS, cover_depth, max_cells=cover_budget),
    gm.ListArray[gm.CellArray[gm.Tile] | None],
)
assert_type(
    gm.s2_cover(GEOGRAPHIC_POINT, level=cover_depth, max_cells=cover_budget),
    gm.CellArray[gm.S2Cell],
)
assert_type(
    gm.s2_cover(
        GEOGRAPHIC_POINT,
        target_cells=_CoverIndex(8),
        min_level=cover_depth,
        max_level=cover_depth,
        level_mod=1,
        max_cells=cover_budget,
    ),
    gm.CellArray[gm.S2Cell],
)


row_index: SupportsIndex = _RowIndex()
assert_type(POINTS[[row_index]], gm.GeometryArray[gm.Point])
integer_index_0d: np.ndarray[tuple[()], np.dtype[np.int64]] = np.array(
    0, dtype=np.int64
)
integer_index_1d: np.ndarray[tuple[int], np.dtype[np.int64]] = np.array(
    [0], dtype=np.int64
)


def _drop_missing_generic(
    values: gm.GeometryArray[_GeometryT | None],
) -> gm.GeometryArray[_GeometryT]:
    return values.drop_missing()


def _check_feature_projection(
    row: gm.Feature[gm.Point], nullable: gm.Feature[gm.Point | None]
) -> None:
    assert_type(gm.require(row), gm.Point)
    assert_type(gm.require([row]), gm.GeometryArray[gm.Point])
    assert_type(gm.GeometryArray([row]), gm.GeometryArray[gm.Point])
    assert_type(gm.GeometryArray([nullable]), gm.GeometryArray[gm.Point | None])
    assert_type(gm.require([nullable]), gm.GeometryArray[gm.Point | None])
    features = gm.Features.from_rows([nullable])
    assert_type(gm.GeometryArray(features), gm.GeometryArray[gm.Point | None])
    assert_type(gm.require(features), gm.GeometryArray[gm.Point | None])
    assert_type(
        gm.SpatialIndex([nullable]).query(features),
        gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]] | None],
    )


def _check_require_row_types(
    nullable_array: gm.GeometryArray[gm.Point | None],
    nullable_groups: gm.ListArray[gm.GeometryArray[gm.Point | None]],
    nullable_group_rows: gm.ListArray[gm.GeometryArray[gm.Point] | None],
    nullable_rows: Iterable[gm.Point | None],
    foreign_rows: Iterable[gm.Point | str | None],
) -> None:
    assert_type(gm.require(nullable_array), gm.GeometryArray[gm.Point | None])
    assert_type(
        gm.require(nullable_array, space=gm.Space(crs=4326, model='chart')),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(
        gm.require(nullable_groups),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(gm.require(nullable_group_rows), gm.GeometryArray[gm.Point])
    assert_type(
        gm.require(nullable_group_rows.values),
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        gm.require(nullable_rows, model='spherical', epoch=2020.0),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(
        gm.require(foreign_rows),
        gm.GeometryArray[gm.Geometry | None],
    )


def _check_geoparquet_binary_stream_types(
    binary_stream: io.BytesIO,
    arrow_file: pa.NativeFile,
    stream: bool,
) -> None:
    assert_type(
        gm.from_geoparquet(binary_stream, bbox=(0.0, 0.0, 2.0, 3.0)),
        gm.Features,
    )
    assert_type(
        gm.from_geoparquet(arrow_file),
        gm.Features,
    )
    assert_type(
        gm.from_geoparquet(binary_stream, bbox=np.array([0.0, 0.0, 2.0, 3.0])),
        gm.Features,
    )
    assert_type(
        gm.from_geoparquet(arrow_file, stream=True), Generator[gm.Features, None, None]
    )
    assert_type(
        gm.from_geoparquet(arrow_file, stream=stream),
        gm.Features | Generator[gm.Features, None, None],
    )
    assert_type(POINT.to_geoparquet(binary_stream, geometry='shape'), None)
    assert_type(POINTS.to_geoparquet(binary_stream, geometry='shape'), None)
    POINTS.to_geoparquet(arrow_file)
    features = gm.Features(POINTS, ids=[1, 2])
    assert_type(
        features.to_geoparquet(binary_stream, geometry='shape', id_column='fid'), None
    )


def _check_complete_space_import_overloads(
    reader: pa.RecordBatchReader,
    table: pa.Table,
    geojson_geometry: sht.GeoJsonGeometry,
) -> None:
    space = gm.Space(crs=4326, model='spherical')
    assert_type(
        gm.from_arrow(table, space=space, crs=None, epoch=None, model=None),
        gm.Features,
    )
    assert_type(
        gm.from_arrow_batches(
            reader,
            space=space,
            crs=None,
            epoch=None,
            model=None,
        ),
        Generator[gm.Features, None, None],
    )
    assert_type(
        gm.from_geojson(
            geojson_geometry, space=gm.Space(crs=4326), crs=None, epoch=None
        ),
        gm.Geometry,
    )


def _check_cell_projection_row_types(
    h3: gm.CellArray[gm.H3Cell],
    nullable_h3: gm.CellArray[gm.H3Cell | None],
    s2: gm.CellArray[gm.S2Cell],
    nullable_s2: gm.CellArray[gm.S2Cell | None],
    geohash: gm.CellArray[gm.GeohashCell],
    nullable_geohash: gm.CellArray[gm.GeohashCell | None],
    tile: gm.CellArray[gm.Tile],
    nullable_tile: gm.CellArray[gm.Tile | None],
) -> None:
    assert_type(h3.center, gm.GeometryArray[gm.Point])
    assert_type(nullable_h3.center, gm.GeometryArray[gm.Point | None])
    assert_type(h3.polygon, gm.GeometryArray[gm.Polygon])
    assert_type(nullable_h3.polygon, gm.GeometryArray[gm.Polygon | None])
    assert_type(s2.center, gm.GeometryArray[gm.Point])
    assert_type(nullable_s2.center, gm.GeometryArray[gm.Point | None])
    assert_type(s2.polygon, gm.GeometryArray[gm.Polygon])
    assert_type(nullable_s2.polygon, gm.GeometryArray[gm.Polygon | None])
    assert_type(geohash.center, gm.GeometryArray[gm.Point])
    assert_type(nullable_geohash.center, gm.GeometryArray[gm.Point | None])
    assert_type(geohash.polygon, gm.GeometryArray[gm.Polygon])
    assert_type(nullable_geohash.polygon, gm.GeometryArray[gm.Polygon | None])
    assert_type(tile.center, gm.GeometryArray[gm.Point])
    assert_type(nullable_tile.center, gm.GeometryArray[gm.Point | None])
    assert_type(tile.polygon, gm.GeometryArray[gm.Polygon])
    assert_type(nullable_tile.polygon, gm.GeometryArray[gm.Polygon | None])


def _check_buffer_input_precision(
    dense: gm.GeometryArray[gm.Point],
    nullable: gm.GeometryArray[gm.Point | None],
    numpy_scalar: np.float64,
    scalar_array: np.ndarray[tuple[()], np.dtype[np.float64]],
    column: np.ndarray[tuple[int], np.dtype[np.float64]],
    values: list[float],
) -> None:
    assert_type(dense.buffer(1.0), gm.GeometryArray[gm.Polygon])
    assert_type(
        nullable.buffer(1.0),
        gm.GeometryArray[gm.Polygon | None],
    )
    assert_type(dense.buffer(numpy_scalar), gm.GeometryArray[gm.Polygon])
    assert_type(
        nullable.buffer(numpy_scalar),
        gm.GeometryArray[gm.Polygon | None],
    )
    assert_type(dense.buffer(scalar_array), gm.GeometryArray[gm.Polygon])
    assert_type(
        nullable.buffer(scalar_array),
        gm.GeometryArray[gm.Polygon | None],
    )
    assert_type(dense.buffer(column), gm.GeometryArray[gm.Polygon])
    assert_type(
        nullable.buffer(column),
        gm.GeometryArray[gm.Polygon | None],
    )
    assert_type(dense.buffer(values), gm.GeometryArray[gm.Polygon])
    assert_type(
        nullable.buffer(values),
        gm.GeometryArray[gm.Polygon | None],
    )


def _check_fixed_output_nullability(
    values: gm.GeometryArray[gm.Geometry | None],
    distances: list[float],
) -> None:
    assert_type(values.polylabel(), gm.GeometryArray[gm.Point | None])
    assert_type(values.minimum_clearance_line(), gm.GeometryArray[gm.LineString | None])
    assert_type(
        values.minimum_clearance_line(metric='cartesian'),
        gm.GeometryArray[gm.LineString | None],
    )
    assert_type(
        values.boundary(),
        gm.GeometryArray[
            gm.MultiPoint
            | gm.LineString
            | gm.MultiLineString
            | gm.GeometryCollection
            | None
        ],
    )
    assert_type(
        values.line_merge(),
        gm.GeometryArray[gm.LineString | gm.MultiLineString | None],
    )
    assert_type(
        values.minimum_rotated_rectangle(),
        gm.GeometryArray[gm.Point | gm.LineString | gm.Polygon | None],
    )
    assert_type(
        gm.intersection(
            values,
            gm.box(
                0.0, 0.0, 1.0, 1.0, space=gm.Space(crs=values.crs, epoch=values.epoch)
            ),
        ),
        gm.GeometryArray[gm.Geometry | None],
    )
    assert_type(
        values.line_substring(distances, distances),
        gm.GeometryArray[gm.LineString | gm.Point | None],
    )
    assert_type(
        values.unique_points(),
        gm.GeometryArray[gm.MultiPoint | gm.GeometryCollection | None],
    )
    assert_type(
        gm.coverage_invalid_edges(values),
        gm.GeometryArray[gm.LineString | gm.MultiLineString | None],
    )
    assert_type(
        gm.coverage_simplify(values, 0.1),
        gm.GeometryArray[gm.Polygon | gm.MultiPolygon | None],
    )
    assert_type(
        gm.coverage_clean(values),
        gm.GeometryArray[gm.Polygon | gm.MultiPolygon | None],
    )
    assert_type(values.make_valid(), gm.GeometryArray[gm.Geometry | None])
    assert_type(values.line_interpolate(distances), gm.GeometryArray[gm.Point | None])
    assert_type(
        values.maximum_inscribed_circle(tolerance=1.0).to_geometry(),
        gm.GeometryArray[gm.Point | gm.Polygon | None],
    )
    assert_type(
        values.minimum_bounding_circle().to_geometry(),
        gm.GeometryArray[gm.Point | gm.Polygon | None],
    )
    assert_type(
        values.concave_hull(concavity=distances, length_threshold=distances),
        gm.GeometryArray[gm.Point | gm.LineString | gm.Polygon | None],
    )
    assert_type(values.point_on_surface(), gm.GeometryArray[gm.Point | None])
    assert_type(values.extremes(), gm.Extremes[gm.GeometryArray[gm.Point | None]])
    assert_type(
        values.to_space(gm.Space(crs=4326, model='planar')),
        gm.GeometryArray[gm.Geometry | None],
    )
    assert_type(
        values.offset_curve(distances),
        gm.GeometryArray[
            gm.Point
            | gm.LineString
            | gm.MultiPoint
            | gm.MultiLineString
            | gm.GeometryCollection
            | None
        ],
    )
    assert_type(
        values.envelope(),
        gm.GeometryArray[
            gm.Point | gm.LineString | gm.Polygon | gm.MultiPolygon | None
        ],
    )
    assert_type(values.centroid(), gm.GeometryArray[gm.Point | None])
    assert_type(values.snap_to_grid(1.0), gm.GeometryArray[gm.Geometry | None])
    assert_type(
        values.build_area(),
        gm.GeometryArray[gm.Polygon | gm.MultiPolygon | gm.GeometryCollection | None],
    )
    assert_type(
        values.convex_hull(),
        gm.GeometryArray[gm.Point | gm.LineString | gm.Polygon | None],
    )
    assert_type(values.node(), gm.GeometryArray[gm.MultiLineString | None])


def _check_kind_narrowing(
    point: gm.Point,
    multipoint: gm.MultiPoint,
    line: gm.LineString,
    multiline: gm.MultiLineString,
    polygon: gm.Polygon,
    multipolygon: gm.MultiPolygon,
    collection: gm.GeometryCollection,
    geometry: gm.Geometry,
    points: gm.GeometryArray[gm.Point],
    lines: gm.GeometryArray[gm.LineString],
    multilines: gm.GeometryArray[gm.MultiLineString],
    polygons: gm.GeometryArray[gm.Polygon],
    nullable_points: gm.GeometryArray[gm.Point | None],
    nullable_lines: gm.GeometryArray[gm.LineString | None],
    nullable_multilines: gm.GeometryArray[gm.MultiLineString | None],
    nullable_polygons: gm.GeometryArray[gm.Polygon | None],
    mixed: gm.GeometryArray[gm.Point | gm.Polygon],
) -> None:
    assert_type(point.boundary(), gm.GeometryCollection)
    assert_type(collection.boundary(), gm.GeometryCollection)
    assert_type(multiline.boundary(), gm.MultiPoint)
    assert_type(
        polygon.boundary(),
        gm.MultiPoint | gm.LineString | gm.MultiLineString | gm.GeometryCollection,
    )
    assert_type(
        multipolygon.boundary(),
        gm.MultiPoint | gm.LineString | gm.MultiLineString | gm.GeometryCollection,
    )
    assert_type(
        geometry.boundary(),
        gm.MultiPoint | gm.LineString | gm.MultiLineString | gm.GeometryCollection,
    )
    assert_type(point.make_valid(), gm.Point)
    assert_type(
        multiline.make_valid(),
        gm.Point
        | gm.MultiPoint
        | gm.LineString
        | gm.MultiLineString
        | gm.GeometryCollection,
    )
    assert_type(collection.make_valid(), gm.GeometryCollection)
    assert_type(line.make_valid(), gm.Point | gm.LineString | gm.MultiLineString)
    assert_type(multipolygon.make_valid(), gm.Polygon | gm.MultiPolygon)
    assert_type(geometry.make_valid(), gm.Geometry)
    assert_type(polygon.snap_to_grid(1.0), gm.Polygon)
    assert_type(point.snap_to_grid(1.0, repair=True), gm.Point)
    assert_type(line.snap_to_grid(1.0, repair=True), gm.LineString | gm.MultiLineString)
    assert_type(polygon.snap_to_grid(1.0, repair=True), gm.Polygon | gm.MultiPolygon)
    assert_type(geometry.snap_to_grid(1.0, repair=True), gm.Geometry)
    assert_type(multipolygon.to_space(gm.Space(crs=4326, model='planar')), gm.Geometry)
    assert_type(line.to_space(gm.Space(crs=4326, model='planar')), gm.Geometry)
    assert_type(polygon.to_space(gm.Space(crs=4326, model='planar')), gm.Geometry)
    assert_type(
        line.offset_curve(1.0),
        gm.Point
        | gm.LineString
        | gm.MultiPoint
        | gm.MultiLineString
        | gm.GeometryCollection,
    )
    assert_type(line.offset_curve(1.0, mode='raw'), gm.Point | gm.LineString)
    assert_type(collection.offset_curve(1.0), gm.GeometryCollection)
    assert_type(
        geometry.offset_curve(1.0),
        gm.Point
        | gm.LineString
        | gm.MultiPoint
        | gm.MultiLineString
        | gm.GeometryCollection,
    )
    assert_type(line.line_merge(), gm.LineString)
    assert_type(multiline.line_merge(), gm.LineString | gm.MultiLineString)
    assert_type(
        gm.intersection(point, gm.box(0, 0, 1, 1, space=point.space)),
        gm.Point,
    )
    assert_type(
        gm.intersection(
            multipoint,
            gm.box(0, 0, 1, 1, space=multipoint.space),
        ),
        gm.MultiPoint | gm.Point,
    )
    assert_type(polygon.unique_points(), gm.MultiPoint)
    assert_type(collection.unique_points(), gm.MultiPoint | gm.GeometryCollection)
    assert_type(line.build_area(), gm.Polygon | gm.MultiPolygon)
    assert_type(point.envelope(), gm.Point | gm.Polygon)

    assert_type(points.boundary(), gm.GeometryArray[gm.GeometryCollection])
    assert_type(lines.boundary(), gm.GeometryArray[gm.MultiPoint])
    assert_type(
        polygons.boundary(),
        gm.GeometryArray[
            gm.MultiPoint | gm.LineString | gm.MultiLineString | gm.GeometryCollection
        ],
    )
    assert_type(
        nullable_polygons.boundary(),
        gm.GeometryArray[
            gm.MultiPoint
            | gm.LineString
            | gm.MultiLineString
            | gm.GeometryCollection
            | None
        ],
    )
    assert_type(points.buffer(1.0), gm.GeometryArray[gm.Polygon])
    assert_type(nullable_points.buffer(1.0), gm.GeometryArray[gm.Polygon | None])
    assert_type(points.make_valid(), gm.GeometryArray[gm.Point])
    assert_type(nullable_points.make_valid(), gm.GeometryArray[gm.Point | None])
    assert_type(
        lines.make_valid(),
        gm.GeometryArray[gm.Point | gm.LineString | gm.MultiLineString],
    )
    assert_type(
        nullable_lines.make_valid(),
        gm.GeometryArray[gm.Point | gm.LineString | gm.MultiLineString | None],
    )
    assert_type(
        multilines.make_valid(),
        gm.GeometryArray[
            gm.Point
            | gm.MultiPoint
            | gm.LineString
            | gm.MultiLineString
            | gm.GeometryCollection
        ],
    )
    assert_type(
        nullable_multilines.make_valid(),
        gm.GeometryArray[
            gm.Point
            | gm.MultiPoint
            | gm.LineString
            | gm.MultiLineString
            | gm.GeometryCollection
            | None
        ],
    )
    assert_type(
        nullable_polygons.make_valid(),
        gm.GeometryArray[gm.Polygon | gm.MultiPolygon | None],
    )
    assert_type(mixed.make_valid(), gm.GeometryArray[gm.Geometry])
    assert_type(polygons.snap_to_grid(1.0), gm.GeometryArray[gm.Polygon])
    assert_type(
        nullable_lines.snap_to_grid(1.0, repair=True),
        gm.GeometryArray[gm.LineString | gm.MultiLineString | None],
    )
    assert_type(
        points.to_space(gm.Space(crs=4326, model='planar')),
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        nullable_polygons.to_space(gm.Space(crs=4326, model='planar')),
        gm.GeometryArray[gm.Geometry | None],
    )
    assert_type(
        lines.offset_curve(1.0),
        gm.GeometryArray[
            gm.Point
            | gm.LineString
            | gm.MultiPoint
            | gm.MultiLineString
            | gm.GeometryCollection
        ],
    )
    assert_type(
        lines.offset_curve(1.0, mode='raw'),
        gm.GeometryArray[gm.Point | gm.LineString],
    )
    assert_type(
        nullable_lines.offset_curve(1.0, mode='raw'),
        gm.GeometryArray[gm.Point | gm.LineString | None],
    )
    assert_type(nullable_lines.line_merge(), gm.GeometryArray[gm.LineString | None])
    assert_type(
        gm.intersection(
            points,
            gm.box(0, 0, 1, 1, space=gm.Space(crs=points.crs, epoch=points.epoch)),
        ),
        gm.GeometryArray[gm.Point],
    )
    assert_type(polygons.unique_points(), gm.GeometryArray[gm.MultiPoint])
    assert_type(
        nullable_lines.build_area(),
        gm.GeometryArray[gm.Polygon | gm.MultiPolygon | None],
    )
    assert_type(points.envelope(), gm.GeometryArray[gm.Point | gm.Polygon])


def _check_overlay_narrowing(
    point: gm.Point,
    multipoint: gm.MultiPoint,
    polygon: gm.Polygon,
    points: gm.GeometryArray[gm.Point],
    multipoints: gm.GeometryArray[gm.MultiPoint],
    polygons: gm.GeometryArray[gm.Polygon],
    nullable_points: gm.GeometryArray[gm.Point | None],
    nullable_polygons: gm.GeometryArray[gm.Polygon | None],
    nullable_multipoints: gm.GeometryArray[gm.MultiPoint | None],
    geometry: gm.Geometry,
    line: gm.LineString,
    multilinestring: gm.MultiLineString,
    multipolygon: gm.MultiPolygon,
    collection: gm.GeometryCollection,
    other: object,
) -> None:
    assert_type(gm.intersection(point, polygon, grid_size=1), gm.Point)
    assert_type(
        gm.intersection(polygon, nullable_points, grid_size=(2, 3), origin=(0, 0)),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(gm.union_all(nullable_points, grid_size=1), gm.Point | gm.MultiPoint)
    assert_type(
        points.dissolve(['district'], grid_size=1),
        tuple[gm.GeometryArray[gm.Geometry], list[str]],
    )
    assert_type(
        nullable_points.dissolve([[1]], grid_size=1),
        tuple[gm.GeometryArray[gm.Geometry], list[list[int]]],
    )
    assert_type(gm.intersection(point, polygon), gm.Point)
    assert_type(gm.intersection(polygon, point), gm.Point)
    assert_type(gm.intersection(multipoint, polygon), gm.MultiPoint | gm.Point)
    assert_type(gm.intersection(polygon, multipoint), gm.MultiPoint | gm.Point)
    assert_type(gm.intersection(polygon, polygon), gm.Geometry)
    assert_type(gm.intersection(points, polygon), gm.GeometryArray[gm.Point])
    assert_type(gm.intersection(polygons, points), gm.GeometryArray[gm.Point])
    assert_type(gm.intersection(point, polygons), gm.GeometryArray[gm.Point])
    assert_type(gm.intersection(polygons, point), gm.GeometryArray[gm.Point])
    assert_type(
        gm.intersection(nullable_points, polygons),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(
        gm.intersection(points, nullable_polygons),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(
        gm.intersection(point, nullable_polygons),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(
        gm.intersection(multipoints, polygons),
        gm.GeometryArray[gm.MultiPoint | gm.Point],
    )
    assert_type(gm.intersection(polygons, polygons), gm.GeometryArray[gm.Geometry])
    assert_type(gm.difference(point, polygon), gm.Point)
    assert_type(gm.difference(multipoint, polygon), gm.MultiPoint | gm.Point)
    assert_type(gm.difference(polygon, point), gm.Geometry)
    assert_type(gm.difference(points, polygons), gm.GeometryArray[gm.Point])
    assert_type(
        gm.difference(nullable_points, polygon), gm.GeometryArray[gm.Point | None]
    )
    assert_type(gm.union(point, multipoint), gm.Point | gm.MultiPoint)
    assert_type(gm.union(point, polygon), gm.Geometry)
    assert_type(
        gm.union(points, multipoints), gm.GeometryArray[gm.Point | gm.MultiPoint]
    )
    assert_type(
        gm.symmetric_difference(nullable_points, point),
        gm.GeometryArray[gm.Point | gm.MultiPoint | None],
    )
    assert_type(point & polygon, gm.Point)
    assert_type(polygon & point, gm.Point)
    assert_type(polygon & multipoint, gm.MultiPoint | gm.Point)
    assert_type(point & polygons, gm.GeometryArray[gm.Point])
    assert_type(polygon & points, gm.GeometryArray[gm.Point])
    assert_type(point & nullable_polygons, gm.GeometryArray[gm.Point | None])
    assert_type(point - polygon, gm.Point)
    assert_type(polygon - point, gm.Geometry)
    assert_type(point | multipoint, gm.Point | gm.MultiPoint)
    assert_type(point ^ point, gm.Point | gm.MultiPoint)
    assert_type(points & polygon, gm.GeometryArray[gm.Point])
    assert_type(polygons & point, gm.GeometryArray[gm.Point])
    assert_type(polygons & points, gm.GeometryArray[gm.Point])
    assert_type(nullable_points & polygons, gm.GeometryArray[gm.Point | None])
    assert_type(points - polygons, gm.GeometryArray[gm.Point])
    assert_type(points | multipoints, gm.GeometryArray[gm.Point | gm.MultiPoint])
    assert_type(polygons & polygons, gm.GeometryArray[gm.Geometry])

    # Direct reflected calls are narrower by the left (other) operand.
    assert_type(point.__rand__(polygon), gm.Point)
    assert_type(polygon.__rand__(point), gm.Point)
    assert_type(multipoint.__rand__(polygon), gm.MultiPoint | gm.Point)
    assert_type(multipoint.__rand__(point), gm.Point)
    assert_type(point.__ror__(multipoint), gm.Point | gm.MultiPoint)
    assert_type(point.__rxor__(polygon), gm.Geometry)
    assert_type(multipoint.__ror__(point), gm.Point | gm.MultiPoint)
    assert_type(point.__rsub__(polygon), gm.Geometry)
    assert_type(polygon.__rsub__(point), gm.Point)
    assert_type(multipoint.__rsub__(point), gm.Point)
    assert_type(polygon.__rsub__(multipoint), gm.MultiPoint | gm.Point)
    assert_type(geometry.__rsub__(point), gm.Point)
    assert_type(line.__rsub__(point), gm.Point)
    assert_type(multilinestring.__rsub__(point), gm.Point)
    assert_type(multipolygon.__rsub__(point), gm.Point)
    assert_type(collection.__rsub__(point), gm.Point)

    # Array reflection accepts another array and preserves either side's
    # nullability; subtraction's kind narrowing follows the other array.
    assert_type(points.__rand__(polygons), gm.GeometryArray[gm.Point])
    assert_type(polygons.__rand__(points), gm.GeometryArray[gm.Point])
    assert_type(
        multipoints.__rand__(polygons),
        gm.GeometryArray[gm.MultiPoint | gm.Point],
    )
    assert_type(
        polygons.__rand__(multipoints),
        gm.GeometryArray[gm.MultiPoint | gm.Point],
    )
    assert_type(
        nullable_points.__rand__(polygons),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(
        points.__rand__(nullable_polygons),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(
        nullable_multipoints.__rand__(polygons),
        gm.GeometryArray[gm.MultiPoint | gm.Point | None],
    )
    assert_type(
        multipoints.__rand__(nullable_polygons),
        gm.GeometryArray[gm.MultiPoint | gm.Point | None],
    )
    assert_type(
        points.__ror__(multipoints),
        gm.GeometryArray[gm.Point | gm.MultiPoint],
    )
    assert_type(
        multipoints.__rxor__(points),
        gm.GeometryArray[gm.Point | gm.MultiPoint],
    )
    assert_type(
        nullable_points.__ror__(multipoints),
        gm.GeometryArray[gm.Point | gm.MultiPoint | None],
    )
    assert_type(
        points.__rxor__(nullable_multipoints),
        gm.GeometryArray[gm.Point | gm.MultiPoint | None],
    )
    assert_type(
        points.__rsub__(polygons),
        gm.GeometryArray[gm.Geometry],
    )
    assert_type(
        polygons.__rsub__(points),
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        points.__rsub__(multipoints),
        gm.GeometryArray[gm.MultiPoint | gm.Point],
    )
    assert_type(
        multipoints.__rsub__(points),
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        nullable_points.__rsub__(polygons),
        gm.GeometryArray[gm.Geometry | None],
    )
    assert_type(
        points.__rsub__(nullable_polygons),
        gm.GeometryArray[gm.Geometry | None],
    )
    assert_type(
        nullable_points.__rsub__(multipoints),
        gm.GeometryArray[gm.MultiPoint | gm.Point | None],
    )
    assert_type(
        points.__rsub__(nullable_multipoints),
        gm.GeometryArray[gm.MultiPoint | gm.Point | None],
    )

    # These descriptors decline cross-family calls directly, despite mixed
    # scalar/array infix operations being supported by the forward slots.
    assert_type(polygon.__rand__(points), types.NotImplementedType)
    assert_type(polygon.__ror__(points), types.NotImplementedType)
    assert_type(polygon.__rsub__(points), types.NotImplementedType)
    assert_type(polygon.__rxor__(points), types.NotImplementedType)
    assert_type(points.__rand__(polygon), types.NotImplementedType)
    assert_type(points.__ror__(polygon), types.NotImplementedType)
    assert_type(points.__rsub__(polygon), types.NotImplementedType)
    assert_type(points.__rxor__(polygon), types.NotImplementedType)
    assert_type(point.__rand__(polygons), types.NotImplementedType)

    # An object-typed operand may be a supported Geometry or GeometryArray.
    assert_type(
        point.__rand__(other),
        gm.Point | types.NotImplementedType,
    )
    assert_type(
        points.__rsub__(other),
        gm.GeometryArray[gm.Geometry | None] | types.NotImplementedType,
    )


class _ArrowStream:
    def __arrow_c_stream__(self, requested_schema: object | None = None, /) -> object:
        return object()


class _ArrowArray:
    def __arrow_c_array__(
        self, requested_schema: object | None = None, /
    ) -> tuple[object, object]:
        return (object(), object())


class _GeoInterfaceObject:
    @property
    def __geo_interface__(self) -> Mapping[str, Any]:
        return {'type': 'Point', 'coordinates': [3.0, 4.0]}


assert_type(
    LINE.round_corners(0.3, tolerance=0.01, fixed_vertices=[False, True, False]),
    gm.LineString,
)
assert_type(
    NULLABLE_LINES.round_corners(
        [0.3, 0], fixed_vertices=np.array([False, True, False])
    ),
    gm.GeometryArray[gm.LineString | None],
)
assert_type(LINE.simplify(0.1), gm.LineString)
assert_type(LINE.simplify(1.0, metric='cartesian'), gm.LineString)
assert_type(POINT.reverse(), gm.Point)
assert_type(LINE.line_merge(directed=True), gm.LineString)
assert_type(LINE.segments(), gm.GeometryArray[gm.LineString])
assert_type(POINT.segments(), gm.GeometryArray[gm.LineString])
assert_type(LINE.map_coordinate_sequences(lambda coords: coords), gm.LineString)


def _check_linework_group_types(
    routes: gm.GeometryArray[gm.LineString],
    nullable_routes: gm.GeometryArray[gm.LineString | None],
) -> None:
    distances: _Float64Array1D = np.array([0.25, 0.75, 0.5], dtype=np.float64)
    stations = gm.ListArray(distances, [0, 2, 3])
    nullable_stations = gm.ListArray(distances, [0, 3, 3], missing=[False, True])
    assert_type(stations, gm.ListArray[_Float64Array1D])
    assert_type(nullable_stations, gm.ListArray[_Float64Array1D | None])
    assert_type(stations.values, _Float64Array1D)
    assert_type(routes.segments(), gm.ListArray[gm.GeometryArray[gm.LineString]])
    assert_type(
        nullable_routes.segments(), gm.ListArray[gm.GeometryArray[gm.LineString] | None]
    )
    assert_type(
        routes.map_coordinate_sequences(lambda coords: coords),
        gm.GeometryArray[gm.LineString],
    )
    assert_type(
        routes.line_interpolate(stations), gm.ListArray[gm.GeometryArray[gm.Point]]
    )
    assert_type(
        nullable_routes.line_interpolate(stations),
        gm.ListArray[gm.GeometryArray[gm.Point] | None],
    )
    assert_type(
        routes.line_interpolate(nullable_stations),
        gm.ListArray[gm.GeometryArray[gm.Point] | None],
    )
    assert_type(
        routes.line_interpolate(stations, basis='m'),
        gm.ListArray[gm.GeometryArray[gm.Point]],
    )


def _check_groups_construction_types(
    geometries: gm.GeometryArray[gm.Point | None],
    cells: gm.CellArray[gm.H3Cell | None],
    numeric: npt.NDArray[np.int64] | npt.NDArray[np.float64],
    missing: list[bool] | None,
) -> None:
    ids: _Int64Array1D = np.array([2**53 + 1], dtype=np.int64)
    integers = gm.ListArray(ids, [0, 1])
    assert_type(integers, gm.ListArray[_Int64Array1D])
    assert_type(integers.values, _Int64Array1D)
    assert_type(
        gm.ListArray(geometries, [0, 0], missing=[True]),
        gm.ListArray[gm.GeometryArray[gm.Point | None] | None],
    )
    assert_type(
        gm.ListArray(cells, [0, 0]), gm.ListArray[gm.CellArray[gm.H3Cell | None]]
    )
    assert_type(
        gm.ListArray(geometries, [0, 0], missing=missing),
        gm.ListArray[gm.GeometryArray[gm.Point | None] | None],
    )
    assert_type(
        gm.GeometryArray([LINE]).line_interpolate(gm.ListArray(numeric, [0, 0])),
        gm.ListArray[gm.GeometryArray[gm.Point]],
    )


assert_type(gm.snap(LINE, POINT, 0.5), gm.LineString)
assert_type(
    gm.GeometryArray([LINE]).polygonize(), gm.ListArray[gm.GeometryArray[gm.Polygon]]
)
assert_type(gm.polygonize_all([LINE]), gm.GeometryArray[gm.Polygon])
assert_type(
    gm.polygonize_all([LINE], diagnostics=True),
    gm.PolygonizeResult,
)


def _check_polygonize_diagnostics_bool_overload(diagnostics: bool) -> None:
    result = gm.polygonize_all([LINE], diagnostics=diagnostics)
    assert_type(result, gm.GeometryArray[gm.Polygon] | gm.PolygonizeResult)
    if TYPE_CHECKING:
        reveal_type(result)


assert_type(
    gm.polygonize_all([LINE], diagnostics=True).dangles,
    gm.ListArray[gm.GeometryArray[gm.LineString]],
)
assert_type(POINTS.simplify(0.1, method='vw'), gm.GeometryArray[gm.Point])
assert_type(POINT.buffer(1.0), gm.Polygon)
assert_type(LINE.buffer(0.5), gm.Polygon | gm.MultiPolygon)
assert_type(LINE.boundary(), gm.MultiPoint)
assert_type(POINT.centroid(), gm.Point)
assert_type(hash(POINT), int)
assert_type(hash(POINTS), int)
assert_type(POLY.exterior, gm.LineString)

# Scalar<->array return duality (the 32 `-> Self` lies, gated by pyo3stubs
# return-parity): kind-changing array methods return the scalar leaf union,
# kind-preserving ones return Self.
assert_type(POINTS.buffer(1.0), gm.GeometryArray[gm.Polygon])
assert_type(POINTS.snap_to_grid(grid_size=1.0), gm.GeometryArray[gm.Point])
assert_type(POINTS.centroid(), gm.GeometryArray[gm.Point])
assert_type(
    POINTS.convex_hull(),
    gm.GeometryArray[gm.Point | gm.LineString | gm.Polygon],
)
assert_type(
    POLYS.triangulate(method='earcut'), gm.ListArray[gm.GeometryArray[gm.Polygon]]
)
assert_type(
    POINTS.triangulate(method='delaunay'), gm.ListArray[gm.GeometryArray[gm.Polygon]]
)
assert_type(
    POLYS.triangulate(method='constrained', min_angle=25.0, max_area=1.0),
    gm.ListArray[gm.GeometryArray[gm.Polygon]],
)
assert_type(
    POLYS.triangulate(method='constrained', min_angle=[25.0], max_area=[1.0]),
    gm.ListArray[gm.GeometryArray[gm.Polygon]],
)
assert_type(POLY.triangle_mesh(), gm.TriangleMesh)
assert_type(MULTIPOLYGON.triangle_mesh(method='constrained'), gm.TriangleMesh)
assert_type(POLYS.triangle_mesh(method='earcut'), gm.TriangleMesh)
mesh = assert_type(NULLABLE_POLYGONS.triangle_mesh(method='auto'), gm.TriangleMesh)
assert_type(mesh.vertices, np.ndarray[tuple[int, int], np.dtype[np.float64]])
assert_type(mesh.triangles, np.ndarray[tuple[int, int], np.dtype[np.int64]])
assert_type(mesh.ring_offsets, _Int64Array1D)
assert_type(mesh.polygon_offsets, _Int64Array1D)
assert_type(mesh.geometry_offsets, _Int64Array1D)
assert_type(mesh.triangle_offsets, _Int64Array1D)
assert_type(mesh.is_missing, np.ndarray[tuple[int], np.dtype[np.bool_]])
assert_type(mesh.coordinate_axes, sht.CoordinateAxes)
buffered = POINTS.buffer(1.0)[0]
assert buffered is not None
assert_type(buffered.area, float)
assert_type(
    gm.require(
        POINTS.with_space(
            POINTS.space.__replace__(
                crs=4326,
            )
        ),
        crs=4326,
    ),
    gm.GeometryArray[gm.Point],
)
assert_type(gm.require(POINTS), gm.GeometryArray[gm.Point])
assert_type(gm.require(POINT), gm.Point)
assert_type(gm.require([POINT, None]), gm.GeometryArray[gm.Point | None])
assert_type(gm.require('POINT (1 1)'), gm.Geometry)
assert_type(POLY.polylabel(), gm.Point)
assert_type(POLY.minimum_bounding_circle().radius, float)
assert_type(POLY.minimum_bounding_circle().is_empty, bool)
assert_type(POINTS.minimum_bounding_circle().radius, npt.NDArray[np.float64])
assert_type(POINTS.minimum_bounding_circle().is_empty, npt.NDArray[np.bool_])
assert_type(POLY.minimum_bounding_circle(), gm.Circle)
assert_type(POLY.maximum_inscribed_circle(), gm.Circle)
assert_type(POLY.minimum_bounding_circle().center, gm.Point)
assert_type(POLY.minimum_bounding_circle().to_geometry(), gm.Polygon | gm.Point)
assert_type(POINTS.minimum_bounding_circle(), gm.CircleArray[gm.Circle])
assert_type(POINTS.minimum_bounding_circle().center, gm.GeometryArray[gm.Point])
assert_type(POINTS.minimum_bounding_circle()[0], gm.Circle)
assert_type(POINTS.minimum_bounding_circle()[1:], gm.CircleArray[gm.Circle])
assert_type(POINTS.minimum_bounding_circle()[[1, 0]], gm.CircleArray[gm.Circle])
assert_type(
    NULLABLE_POINTS.minimum_bounding_circle()[[True, False]],
    gm.CircleArray[gm.Circle | None],
)
assert_type(NULLABLE_POINTS.minimum_bounding_circle(), gm.CircleArray[gm.Circle | None])
assert_type(NULLABLE_POINTS.minimum_bounding_circle()[0], gm.Circle | None)
assert_type(
    NULLABLE_POINTS.minimum_bounding_circle().center, gm.GeometryArray[gm.Point | None]
)
assert_type(next(iter(POINTS.minimum_bounding_circle())), gm.Circle)
assert_type(next(reversed(NULLABLE_POINTS.minimum_bounding_circle())), gm.Circle | None)
assert_type(
    POINTS.minimum_bounding_circle().to_geometry(),
    gm.GeometryArray[gm.Polygon | gm.Point],
)
assert_type(
    NULLABLE_POINTS.minimum_bounding_circle().to_geometry(),
    gm.GeometryArray[gm.Polygon | gm.Point | None],
)
assert_type(POLYS.maximum_inscribed_circle(), gm.CircleArray[gm.Circle])
assert_type(
    NULLABLE_POLYGONS.maximum_inscribed_circle(), gm.CircleArray[gm.Circle | None]
)
assert_type(POLYS.maximum_inscribed_circle()[0], gm.Circle)
assert_type(NULLABLE_POLYGONS.maximum_inscribed_circle()[0], gm.Circle | None)
assert_type(POLYS.maximum_inscribed_circle().center, gm.GeometryArray[gm.Point])
assert_type(
    NULLABLE_POLYGONS.maximum_inscribed_circle().center,
    gm.GeometryArray[gm.Point | None],
)
assert_type(POLY.minimum_width(), float)
assert_type(POINTS.minimum_width(), npt.NDArray[np.float64])
assert_type(
    gm.hausdorff_distance(LINES, LINE, max_error=1e-12),
    npt.NDArray[np.float64],
)
assert_type(gm.hausdorff_distance(LINES, LINE), npt.NDArray[np.float64])
assert_type(
    gm.frechet_distance(LINES, LINE, densify=[0.5]),
    npt.NDArray[np.float64],
)
assert_type(POLY.minimum_clearance_line(), gm.LineString)
assert_type(POLY.minimum_clearance(metric='cartesian'), float)
assert_type(POLY.minimum_clearance_line(metric='cartesian'), gm.LineString)
assert_type(POLY.snap_to_grid(0.5), gm.Polygon)
assert_type(POLY.snap_to_grid(grid_size=0.5), gm.Polygon)
assert_type(POLY.snap_to_grid(0.5, repair=True), gm.Polygon | gm.MultiPolygon)
assert_type(
    gm.nearest_points(POINTS, LINE),
    tuple[gm.GeometryArray[gm.Point], gm.GeometryArray[gm.Point]],
)
assert_type(gm.nearest_points(POINTS, LINE)[0], gm.GeometryArray[gm.Point])
assert_type(
    gm.nearest_points(LINE, POINTS),
    tuple[gm.GeometryArray[gm.Point], gm.GeometryArray[gm.Point]],
)
assert_type(gm.split(LINE, POINT), gm.GeometryArray[gm.LineString])
assert_type(
    gm.split(LINE, NULLABLE_POINTS),
    gm.GeometryArray[gm.LineString],
)
assert_type(
    gm.split(LINES, POINT),
    gm.ListArray[gm.GeometryArray[gm.LineString]],
)
assert_type(
    gm.split(NULLABLE_LINES, POINT),
    gm.ListArray[gm.GeometryArray[gm.LineString] | None],
)
assert_type(
    gm.split(NULLABLE_LINES, NULLABLE_POINTS),
    gm.ListArray[gm.GeometryArray[gm.LineString] | None],
)
assert_type(
    gm.split(LINES2, POINTS),
    gm.ListArray[gm.GeometryArray[gm.LineString]],
)
assert_type(
    gm.split(LINES2, NULLABLE_POINTS),
    gm.ListArray[gm.GeometryArray[gm.LineString] | None],
)
assert_type(gm.from_wkt('POINT (0 0)'), gm.Geometry)
assert_type(gm.from_wkt(['POINT (0 0)']), gm.GeometryArray[gm.Geometry])
assert_type(gm.from_wkt(['POINT (0 0)', None]), gm.GeometryArray[gm.Geometry | None])
assert_type(POINT, gm.Point)
assert_type(POINTS, gm.GeometryArray[gm.Point])
assert_type(gm.MultiPoint([POINT, gm.Point(2, 2)]), gm.MultiPoint)
if TYPE_CHECKING:
    _multipoint_sequence: Sequence[gm.Point] = gm.MultiPoint([(0, 0), (1, 1)])
    _multiline_sequence: Sequence[gm.LineString] = gm.MultiLineString([
        [(0, 0), (1, 1)]
    ])
    _multipolygon_sequence: Sequence[gm.Polygon] = gm.MultiPolygon([
        [[(0, 0), (1, 0), (1, 1), (0, 0)]]
    ])
    _geometrycollection_sequence: Sequence[gm.Geometry] = gm.GeometryCollection([POINT])
    reveal_type(_multipoint_sequence)
    reveal_type(_multiline_sequence)
    reveal_type(_multipolygon_sequence)
    reveal_type(_geometrycollection_sequence)

    from collections.abc import Hashable, Mapping
    from pathlib import Path
    from tempfile import TemporaryDirectory

    import geopandas as gpd
    import pandas as pd
    import polars as pl

    class _CrsAuthority:
        def to_authority(self) -> tuple[str, int]: ...

    class _CrsEpsg:
        def to_epsg(self) -> int: ...

    class _CrsJson:
        def to_json(self) -> str: ...

    class _CrsHolder:
        @property
        def crs(self) -> int: ...

    class _SrsHolder:
        @property
        def srs(self) -> int: ...

    class _NestedCrsHolder:
        @property
        def crs(self) -> _SrsHolder: ...

    reveal_type(gm.CRS(_CrsAuthority()))
    reveal_type(gm.CRS(_CrsEpsg()))
    reveal_type(gm.CRS(_CrsJson()))
    reveal_type(gm.CRS(_CrsHolder()))
    reveal_type(gm.CRS(_SrsHolder()))
    reveal_type(gm.CRS(_NestedCrsHolder()))
    hashable_geometry_array: Hashable = POINTS
    pandas_series = POINTS.to_pandas()
    assert_type(pandas_series, pd.Series)
    assert_type(gm.from_pandas(pandas_series), gm.GeometryArray[gm.Geometry | None])

    reveal_type(gm.from_wkt('POINT (1 2)'))
    reveal_type(gm.from_wkt(['POINT (1 2)']))
    reveal_type(gm.from_wkt(['POINT (1 2)', None]))
    reveal_type(gm.from_wkt(pandas_series))

    wkb_scalar_bytes: bytes = POINT.to_wkb()
    wkb_scalar_array: npt.NDArray[np.uint8] = np.frombuffer(
        wkb_scalar_bytes, dtype=np.uint8
    )
    wkb_signed_scalar_array: npt.NDArray[np.int8] = np.frombuffer(
        wkb_scalar_bytes, dtype=np.int8
    )
    wkb_object_rows: npt.NDArray[np.object_] = np.array(
        [wkb_scalar_bytes, None], dtype=object
    )
    reveal_type(gm.from_wkb(wkb_scalar_bytes))
    reveal_type(gm.from_wkb(wkb_scalar_array))
    reveal_type(gm.from_wkb(wkb_signed_scalar_array))
    reveal_type(gm.from_wkb(wkb_object_rows))
    reveal_type(gm.from_wkb([wkb_scalar_bytes]))
    reveal_type(gm.from_wkb([wkb_scalar_bytes, None]))
    reveal_type(gm.from_wkb(pandas_series))
    arrow_wkb_stream: sht.SupportsArrowStream = pa.chunked_array([
        pa.array([wkb_scalar_bytes, None], type=pa.binary())
    ])
    assert_type(gm.from_wkb(arrow_wkb_stream), gm.GeometryArray[gm.Geometry | None])

    reveal_type(gm.from_polyline('_seK_ibE'))
    reveal_type(gm.from_polyline(['_seK_ibE']))
    reveal_type(gm.from_polyline(['_seK_ibE', None]))
    reveal_type(gm.from_polyline(pandas_series))
    polyline_space = gm.Space(crs=4326, model='chart')
    assert_type(
        gm.from_polyline(
            '_seK_ibE', space=polyline_space, crs=None, epoch=None, model=None
        ),
        gm.Point | gm.LineString,
    )
    planar_geojson_point: sht.GeoJsonGeometry = {
        'type': 'Point',
        'coordinates': [1.0, 2.0],
    }
    assert_type(
        gm.from_geojson(
            planar_geojson_point,
            space=gm.Space(crs=4326),
            crs=None,
            epoch=None,
        ),
        gm.Geometry,
    )
    tuple_geojson_gc: sht.GeoJsonGeometryCollectionGeometry = {
        'type': 'GeometryCollection',
        'geometries': (planar_geojson_point,),
    }
    tuple_geojson_fc: sht.GeoJsonFeatureCollection = {
        'type': 'FeatureCollection',
        'features': ({'type': 'Feature', 'geometry': planar_geojson_point},),
    }
    assert_type(
        gm.from_geojson(tuple_geojson_gc),
        gm.Geometry,
    )
    assert_type(
        gm.from_geojson(tuple_geojson_fc),
        gm.Features,
    )
    polars_text_column: pl.Series = pl.Series('wkt', ['POINT (1 2)', None])
    arrow_binary_column: pa.Array = pa.array([wkb_scalar_bytes, None])
    arrow_text_column: pa.ChunkedArray = pa.chunked_array([
        pa.array(['POINT (1 2)']),
        pa.array([None], type=pa.string()),
    ])
    reveal_type(gm.from_wkt(polars_text_column))
    reveal_type(gm.from_wkt(arrow_text_column))
    reveal_type(gm.from_wkb(arrow_binary_column))
    reveal_type(gm.from_polyline(arrow_text_column))

    feature_row: sht.GeoJsonFeature = {
        'type': 'Feature',
        'geometry': {'type': 'Point', 'coordinates': [1.0, 2.0]},
        'properties': {'name': 'site'},
    }
    feature_non_null: sht.GeoJsonFeatureNonNull = {
        'type': 'Feature',
        'geometry': {'type': 'Point', 'coordinates': [1.0, 2.0]},
        'properties': {'name': 'site'},
    }
    feature_collection: sht.GeoJsonFeatureCollection = {
        'type': 'FeatureCollection',
        'features': [feature_row],
    }
    feature_rows: list[sht.GeoJsonFeature | None] = [feature_row, None]
    feature_text: str = '{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]},"properties":{}}'
    reveal_type(gm.from_geojson(feature_row))
    reveal_type(gm.from_geojson(feature_collection))
    reveal_type(gm.from_geojson(feature_rows))
    reveal_type(gm.from_geojson(pandas_series))
    reveal_type(gm.from_geojson(feature_non_null, as_features=False))
    reveal_type(gm.from_geojson(feature_non_null, as_features=True))
    reveal_type(gm.from_geojson(arrow_text_column))
    assert_type(gm.from_geojson(feature_row, as_features=True), gm.Features)
    assert_type(gm.from_geojson(feature_rows, as_features=True), gm.Features)

    def _feature_result_for_runtime_flag(features: bool) -> None:
        reveal_type(gm.from_geojson(feature_text, as_features=features))

    def _reveal_serialized_feature_rows() -> None:
        serialized_text = (
            '{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]}}'
        )
        serialized_bytes = b'{"type":"Feature","geometry":null}'

        class _FeatureInterface:
            @property
            def __geo_interface__(self) -> sht.GeoJsonFeatureNonNull:
                return {
                    'type': 'Feature',
                    'geometry': {'type': 'Point', 'coordinates': [1.0, 2.0]},
                    'properties': {'name': 'feature'},
                }

        reveal_type(gm.from_geojson([serialized_text, None], as_features=True))
        reveal_type(gm.from_geojson([serialized_bytes, None], as_features=True))
        reveal_type(
            gm.from_geojson(_FeatureInterface().__geo_interface__, as_features=True)
        )
        assert_type(
            gm.from_geojson([serialized_text, None], as_features=True),
            gm.Features,
        )
        assert_type(
            gm.from_geojson([serialized_bytes, None], as_features=True),
            gm.Features,
        )
        assert_type(
            gm.from_geojson(_FeatureInterface().__geo_interface__, as_features=True),
            gm.Features,
        )
        assert_type(
            gm.from_geojson([_FeatureInterface().__geo_interface__], as_features=True),
            gm.Features,
        )

    def _feature_interface_roundtrips(
        features: gm.Features,
    ) -> None:
        class _NullableFeatureInterface:
            @property
            def __geo_interface__(self) -> sht.GeoJsonFeature:
                return feature_row

        class _FeatureCollectionInterface:
            @property
            def __geo_interface__(self) -> sht.GeoJsonFeatureCollection:
                return feature_collection

        nullable_feature = _NullableFeatureInterface().__geo_interface__
        collection = _FeatureCollectionInterface().__geo_interface__
        assert_type(
            gm.from_geojson(features.__geo_interface__, as_features=True),
            gm.Features,
        )
        assert_type(
            gm.from_geojson(gm.Feature(None).__geo_interface__, as_features=True),
            gm.Features,
        )
        assert_type(
            gm.from_geojson(gm.Feature(POINT).__geo_interface__, as_features=True),
            gm.Features,
        )
        assert_type(gm.from_geojson(nullable_feature, as_features=True), gm.Features)
        assert_type(gm.from_geojson([nullable_feature], as_features=True), gm.Features)
        assert_type(gm.from_geojson(collection, as_features=True), gm.Features)
        reveal_type(gm.from_geojson(collection))
        assert_type(
            gm.from_geojson(collection),
            gm.Features,
        )

    reveal_type(gm.points([(1.0, 2.0)]))
    reveal_type(gm.points(1.0, 2.0))
    reveal_type(gm.Point((1.0, 2.0)))
    reveal_type(gm.Point(1.0, 2.0))
    reveal_type(POINTS.to_wkt())
    reveal_type(gm.GeometryArray([POINT, None]).to_wkt())
    reveal_type(POINTS.to_wkb())
    reveal_type(gm.GeometryArray([POINT, None]).to_wkb())
    reveal_type(POINTS.to_geojson())
    reveal_type(gm.GeometryArray([POINT, None]).to_geojson())
    reveal_type(POINTS.to_polyline())
    reveal_type(gm.GeometryArray([POINT, None]).to_polyline())

    polars_series = POINTS.to_polars()
    assert_type(polars_series, pl.Series)
    assert_type(gm.from_polars(polars_series), gm.GeometryArray[gm.Geometry | None])
    assert_type(POINTS.to_polars(srids={4326: 'EPSG:4326'}), pl.Series)
    assert_type(
        gm.from_polars(polars_series, srids={4326: 'EPSG:4326'}),
        gm.GeometryArray[gm.Geometry | None],
    )
    spherical_space = gm.Space(crs=4326, model='spherical')
    assert_type(
        gm.from_polars(polars_series, space=spherical_space),
        gm.GeometryArray[gm.Geometry | None],
    )

    labels = pd.Index(['origin'])
    assert_type(POINTS.to_pandas(index=labels), pd.Series)
    assert_type(gm.to_geopandas(POINTS, index=[1], name=0), gpd.GeoSeries)
    indexed_features = gm.Features(POINTS)
    assert_type(indexed_features.to_pandas(index=[1]), pd.DataFrame)
    assert_type(indexed_features.to_geopandas(index=labels), gpd.GeoDataFrame)
    assert_type(gm.to_geopandas(indexed_features, index=labels), gpd.GeoDataFrame)
    named = gm.Features(POINTS, ids=[1, 2])
    assert_type(gm.explore(named, geometry='shape', id_column='fid'), Map)
    assert_type(
        gm.explore(POINTS, attributes={'geometry': ['a', 'b']}, geometry='point'), Map
    )
    assert_type(named.to_geopandas(geometry='shape', id_column='fid'), gpd.GeoDataFrame)
    assert_type(
        gm.to_geopandas(named, geometry='shape', id_column='fid'), gpd.GeoDataFrame
    )
    geopandas_series = POINTS.to_geopandas(index=labels, name='shape')
    assert_type(geopandas_series, gpd.GeoSeries)
    assert_type(
        gm.from_geopandas(geopandas_series), gm.GeometryArray[gm.Geometry | None]
    )

    float_column: sht.FloatColumn = [1.0, 2.0]
    assert_type(gm.Point(np.float32(1.0), np.int64(2)), gm.Point)
    reveal_type(POINT.with_coordinates(z=np.float32(3.0)))
    reveal_type(POINT.with_coordinates(None, z=np.float32(3.0)))
    reveal_type(POINTS.with_coordinates(x=float_column))
    nullable_points: gm.GeometryArray[gm.Point | None] = gm.GeometryArray([POINT, None])
    reveal_type(nullable_points.with_coordinates(z=None))
    assert_type(
        gm.Point(1.0, 2.0).with_coordinates(np.zeros((1, 2), dtype=np.float32)),
        gm.Point,
    )
    assert_type(POINT.with_coordinates(z=np.float32(3.0)), gm.Point)
    assert_type(POINT.with_coordinates(x=np.float32(1.0)), gm.Point)
    assert_type(POINTS.with_coordinates(z=np.float32(3.0)), gm.GeometryArray[gm.Point])
    assert_type(
        nullable_points.with_coordinates(z=None),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(
        POINT.with_space(
            POINT.space.__replace__(
                crs=4326,
            )
        ),
        gm.Point,
    )
    assert_type(
        POINTS.with_space(POINTS.space.__replace__(epoch=2020.0)),
        gm.GeometryArray[gm.Point],
    )
    assert_type(POINTS[np.int64(0)], gm.Point)
    assert_type(gm.contains(POLY, x=np.float32(1.0), y=np.int64(1)), bool)
    assert_type(
        gm.crs_transform(4326, 3857, np.float32(1.0), np.float64(2.0)),
        tuple[float, float],
    )
    coordinate_column_1d: np.ndarray[tuple[int], np.dtype[np.float64]] = np.array(
        [1.0, 2.0], dtype=np.float64
    )
    assert_type(
        gm.crs_transform(4326, 3857, 1.0, 2.0, None, t=2020.0), tuple[float, float]
    )
    assert_type(
        gm.crs_transform(4326, 3857, coordinate_column_1d, 2.0),
        tuple[npt.NDArray[np.float64], npt.NDArray[np.float64]],
    )
    assert_type(
        gm.crs_transform(4326, 3857, 1.0, [2.0], 3.0),
        tuple[
            npt.NDArray[np.float64], npt.NDArray[np.float64], npt.NDArray[np.float64]
        ],
    )
    assert_type(
        gm.crs_transform(4326, 3857, 1.0, 2.0, coordinate_column_1d),
        tuple[
            npt.NDArray[np.float64], npt.NDArray[np.float64], npt.NDArray[np.float64]
        ],
    )
    assert_type(
        gm.crs_transform(4326, 3857, 1.0, 2.0, t=coordinate_column_1d),
        tuple[npt.NDArray[np.float64], npt.NDArray[np.float64]],
    )
    op = '+proj=noop'
    assert_type(gm.crs_apply(op, 1.0, 2.0), tuple[float, float])
    assert_type(gm.crs_apply(op, 1.0, 2.0, 3.0), tuple[float, float, float])
    assert_type(gm.crs_apply(op, 1.0, 2.0, t=2020.0), tuple[float, float, float])
    assert_type(
        gm.crs_apply(op, coordinate_column_1d, 2.0),
        tuple[npt.NDArray[np.float64], npt.NDArray[np.float64]],
    )
    assert_type(
        gm.crs_apply(op, 1.0, coordinate_column_1d, domain_errors='mask'),
        tuple[npt.NDArray[np.float64], npt.NDArray[np.float64], npt.NDArray[np.bool_]],
    )
    assert_type(
        gm.crs_apply(op, 1.0, 2.0, z=coordinate_column_1d),
        tuple[
            npt.NDArray[np.float64], npt.NDArray[np.float64], npt.NDArray[np.float64]
        ],
    )
    assert_type(
        gm.crs_apply(op, 1.0, 2.0, t=coordinate_column_1d),
        tuple[
            npt.NDArray[np.float64], npt.NDArray[np.float64], npt.NDArray[np.float64]
        ],
    )
    scalar: np.ndarray[tuple[()], np.dtype[np.float64]] = np.array(1.0)
    assert_type(
        gm.crs_transform(4326, 3857, scalar, 2.0, t=2020.0, domain_errors='mask'),
        tuple[float, float, bool],
    )
    assert_type(
        gm.crs_apply(op, scalar, 2.0, 3.0, t=2020.0, domain_errors='mask'),
        tuple[float, float, float, float, bool],
    )
    grid: np.ndarray[tuple[int, int], np.dtype[np.float32]] = np.zeros(
        (2, 3), dtype=np.float32
    )
    assert_type(
        gm.crs_transform(4326, 3857, grid, grid, domain_errors='mask'),
        tuple[npt.NDArray[np.float64], npt.NDArray[np.float64], npt.NDArray[np.bool_]],
    )
    assert_type(
        gm.crs_transform(4326, 3857, 1.0, 2.0, t=grid, domain_errors='raise'),
        tuple[npt.NDArray[np.float64], npt.NDArray[np.float64]],
    )
    assert_type(
        gm.crs_transform(4326, 3857, 1.0, 2.0, grid, t=2020.0, domain_errors='mask'),
        tuple[
            npt.NDArray[np.float64],
            npt.NDArray[np.float64],
            npt.NDArray[np.float64],
            npt.NDArray[np.bool_],
        ],
    )
    assert_type(
        gm.crs_apply(op, 1.0, grid, 3.0, t=grid, domain_errors='mask'),
        tuple[
            npt.NDArray[np.float64],
            npt.NDArray[np.float64],
            npt.NDArray[np.float64],
            npt.NDArray[np.float64],
            npt.NDArray[np.bool_],
        ],
    )
    assert_type(gm.TransformError().coordinate_index, int | None)
    assert_type(gm.InvalidGeometryError().coordinate_index, int | None)
    reveal_type(gm.crs_roundtrip(4326, 3857, 1.0, 2.0))
    reveal_type(gm.crs_roundtrip(4326, 3857, 1.0, 2.0, z=coordinate_column_1d))
    reveal_type(gm.crs_roundtrip(4326, 3857, 1.0, 2.0, t=coordinate_column_1d))
    bounds_array: np.ndarray[tuple[int], np.dtype[np.float64]] = np.array(
        [-1.0, 50.0, 1.0, 51.0], dtype=np.float64
    )
    assert_type(
        gm.crs_transform_bounds(4326, 3857, bounds_array),
        tuple[float, float, float, float]
        | tuple[float, float, float, float, float, float]
        | npt.NDArray[np.float64],
    )
    reveal_type(gm.crs_transform_bounds(4326, 3857, bounds_array))
    reveal_type(gm.CRS(np.int64(4326)))
    assert_type(
        gm.pluscode_encode(np.float32(8.0), np.float64(47.0), length=np.int64(10)),
        str,
    )
    assert_type(
        gm.osm_shortlink_encode(np.float32(8.0), np.float64(47.0), zoom=np.int64(16)),
        str,
    )
    navigation_path: sht.NavigationPath = 'rhumb'
    features = gm.Features[gm.Point, sht._FeatureValue, str | int | float](POINTS)
    reveal_type(features.__replace__())
    assert_type(
        features.__replace__(),
        gm.Features[gm.Point, sht._FeatureValue, str | int | float],
    )
    assert_type(
        features.__replace__(geometries=POINTS),
        gm.Features[gm.Point, sht._FeatureValue, str | int | float],
    )
    assert_type(
        features.__replace__(properties=None),
        gm.Features[gm.Point, sht._FeatureValue, str | int | float],
    )
    assert_type(
        features.__replace__(ids=None),
        gm.Features[gm.Point, sht._FeatureValue, str | int | float],
    )
    reveal_type(features.__geo_interface__)
    assert_type(features.__geo_interface__, sht.GeoJsonFeatureCollection)
    with TemporaryDirectory() as _temporary:
        parquet_path = Path(_temporary) / 'points.parquet'
        assert_type(POINTS.to_geoparquet(parquet_path, encoding='geoarrow'), None)
        assert_type(POINTS.to_geoparquet(parquet_path, encoding='geometry'), None)
        assert parquet_path.is_file()
    assert_type(
        features.to_geojson(),
        str,
    )
    geometry_like_rows: list[
        gm.Geometry | bytes | Mapping[str, Any] | _GeoInterfaceObject | None
    ] = [POINT, POINT.to_wkb(), _GeoInterfaceObject(), None]
    present_geometry_like_rows: list[
        gm.Geometry | bytes | Mapping[str, Any] | _GeoInterfaceObject
    ] = [POINT, POINT.to_wkb(), _GeoInterfaceObject()]
    binary_geometry_rows: list[gm.Geometry | bytes] = [POINT, POINT.to_wkb()]
    mixed_array = gm.GeometryArray(geometry_like_rows)
    assert_type(mixed_array, gm.GeometryArray[gm.Geometry | None])
    # Even a present mapping or provider can carry a Feature with null geometry.
    assert_type(
        gm.GeometryArray(present_geometry_like_rows),
        gm.GeometryArray[gm.Geometry | None],
    )
    assert_type(gm.GeometryArray(binary_geometry_rows), gm.GeometryArray[gm.Geometry])
    mixed_index = gm.SpatialIndex(geometry_like_rows)
    assert_type(mixed_index, gm.SpatialIndex)
    assert_type(mixed_index.insert(binary_geometry_rows), _Int64Array1D)
    assert_type(
        mixed_index.join(present_geometry_like_rows),
        tuple[_Int64Array1D, _Int64Array1D],
    )
    assert_type(gm.nearest(POINT, geometry_like_rows), _Int64Array1D)
    assert_type(
        gm.join(present_geometry_like_rows, geometry_like_rows),
        tuple[_Int64Array1D, _Int64Array1D],
    )
    assert_type(gm.union_all(geometry_like_rows), gm.Geometry)
    assert_type(gm.intersection_all(geometry_like_rows), gm.Geometry)
    assert_type(gm.symmetric_difference_all(geometry_like_rows), gm.Geometry)
    foreign_coordinate_view = gm.GeometryArray(geometry_like_rows).coords
    # With an explicit dtype NumPy recognizes a sequence of position tuples
    # as a matrix, including when geometry kinds or coordinate layouts vary.
    assert_type(
        np.asarray(foreign_coordinate_view, dtype=np.float64),
        np.ndarray[tuple[int, int], np.dtype[np.float64]],
    )
    point_coordinate_view = POINTS.coords
    assert_type(
        np.asarray(point_coordinate_view, dtype=np.float64),
        np.ndarray[tuple[int, int], np.dtype[np.float64]],
    )
    assert_type(
        point_coordinate_view.row_index,
        _Int64Array1D,
    )
    assert_type(POINTS.parts, gm.ListArray[gm.GeometryArray[gm.Point]])
    assert_type(MULTIPOINTS.parts, gm.ListArray[gm.GeometryArray[gm.Point]])
    assert_type(LINES.parts, gm.ListArray[gm.GeometryArray[gm.LineString]])
    assert_type(MULTILINES.parts, gm.ListArray[gm.GeometryArray[gm.LineString]])
    assert_type(POLYS.parts, gm.ListArray[gm.GeometryArray[gm.Polygon]])
    assert_type(MULTIPOLYGONS.parts, gm.ListArray[gm.GeometryArray[gm.Polygon]])
    assert_type(
        COLLECTIONS.parts,
        gm.ListArray[gm.GeometryArray[gm.Geometry]],
    )
    assert_type(
        NULLABLE_POINTS.parts,
        gm.ListArray[gm.GeometryArray[gm.Point] | None],
    )
    assert_type(
        NULLABLE_MULTIPOINTS.parts,
        gm.ListArray[gm.GeometryArray[gm.Point] | None],
    )
    assert_type(
        NULLABLE_LINES.parts,
        gm.ListArray[gm.GeometryArray[gm.LineString] | None],
    )
    assert_type(
        NULLABLE_MULTILINES.parts,
        gm.ListArray[gm.GeometryArray[gm.LineString] | None],
    )
    assert_type(
        NULLABLE_POLYGONS.parts,
        gm.ListArray[gm.GeometryArray[gm.Polygon] | None],
    )
    assert_type(
        NULLABLE_MULTIPOLYGONS.parts,
        gm.ListArray[gm.GeometryArray[gm.Polygon] | None],
    )
    assert_type(
        NULLABLE_COLLECTIONS.parts,
        gm.ListArray[gm.GeometryArray[gm.Geometry] | None],
    )
    assert_type(
        GENERAL_GEOMETRIES.parts,
        gm.ListArray[gm.GeometryArray[gm.Geometry]],
    )
    assert_type(
        NULLABLE_GENERAL_GEOMETRIES.parts,
        gm.ListArray[gm.GeometryArray[gm.Geometry] | None],
    )
    assert_type(MIXED_PARTS.parts, gm.ListArray[gm.GeometryArray[gm.Geometry]])
    assert_type(
        NULLABLE_MULTIPOINTS.parts[1],
        gm.GeometryArray[gm.Point] | None,
    )
    assert_type(
        POINTS.parts[0],
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        POINTS.parts.values,
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        next(iter(NULLABLE_MULTIPOINTS.parts)),
        gm.GeometryArray[gm.Point] | None,
    )
    assert_type(
        NULLABLE_MULTIPOINTS.parts.values,
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        NULLABLE_MULTIPOINTS.parts.to_list(),
        list[list[gm.Point] | None],
    )
    assert_type(
        NULLABLE_MULTIPOINTS.parts.is_missing,
        np.ndarray[tuple[int], np.dtype[np.bool_]],
    )
    assert_type(
        POINTS.self_intersections(),
        gm.ListArray[gm.GeometryArray[gm.Point]],
    )
    assert_type(
        NULLABLE_POINTS.self_intersections(),
        gm.ListArray[gm.GeometryArray[gm.Point] | None],
    )
    assert_type(
        POINTS.triangulate(method='earcut'),
        gm.ListArray[gm.GeometryArray[gm.Polygon]],
    )
    assert_type(
        NULLABLE_POINTS.triangulate(method='earcut'),
        gm.ListArray[gm.GeometryArray[gm.Polygon] | None],
    )
    assert_type(
        POINTS.triangulate(method='delaunay'),
        gm.ListArray[gm.GeometryArray[gm.Polygon]],
    )
    assert_type(
        NULLABLE_POINTS.triangulate(method='delaunay'),
        gm.ListArray[gm.GeometryArray[gm.Polygon] | None],
    )
    assert_type(
        POINTS.triangulate(method='constrained'),
        gm.ListArray[gm.GeometryArray[gm.Polygon]],
    )
    assert_type(
        NULLABLE_POINTS.triangulate(method='constrained'),
        gm.ListArray[gm.GeometryArray[gm.Polygon] | None],
    )
    assert_type(
        LINES.line_interpolate(count=2),
        gm.ListArray[gm.GeometryArray[gm.Point]],
    )
    assert_type(
        NULLABLE_LINES.line_interpolate(count=2),
        gm.ListArray[gm.GeometryArray[gm.Point] | None],
    )
    assert_type(
        LINES.subdivide(),
        gm.ListArray[gm.GeometryArray[gm.Geometry]],
    )
    assert_type(
        NULLABLE_LINES.subdivide(),
        gm.ListArray[gm.GeometryArray[gm.Geometry] | None],
    )
    assert_type(
        POINTS.voronoi(),
        gm.ListArray[gm.GeometryArray[gm.Polygon | gm.MultiPolygon]],
    )
    assert_type(
        POINTS.voronoi(tolerance=0.5),
        gm.ListArray[gm.GeometryArray[gm.Polygon | gm.MultiPolygon]],
    )
    assert_type(
        NULLABLE_POINTS.voronoi(),
        gm.ListArray[gm.GeometryArray[gm.Polygon | gm.MultiPolygon] | None],
    )
    assert_type(
        POINTS.voronoi(output='edges'),
        gm.ListArray[gm.GeometryArray[gm.LineString]],
    )
    assert_type(
        NULLABLE_POINTS.voronoi(output='edges'),
        gm.ListArray[gm.GeometryArray[gm.LineString] | None],
    )
    assert_type(
        NULLABLE_POINTS.voronoi(output='edges', tolerance=None),
        gm.ListArray[gm.GeometryArray[gm.LineString] | None],
    )
    assert_type(
        POLYS.sample_points(2, seed=5),
        gm.ListArray[gm.GeometryArray[gm.Point]],
    )
    assert_type(
        NULLABLE_POLYGONS.sample_points(2, seed=5),
        gm.ListArray[gm.GeometryArray[gm.Point] | None],
    )
    assert_type(
        LINES.polygonize(),
        gm.ListArray[gm.GeometryArray[gm.Polygon]],
    )
    assert_type(
        NULLABLE_LINES.polygonize(),
        gm.ListArray[gm.GeometryArray[gm.Polygon] | None],
    )
    assert_type(POINTS.bounds, npt.NDArray[np.float64])
    assert_type(POLY.parts, gm.GeometryParts[gm.Polygon])
    assert_type(POLY.exterior, gm.LineString)
    assert_type(POLY.interiors, list[gm.LineString])
    assert_type(
        gm.polygonize_all(present_geometry_like_rows), gm.GeometryArray[gm.Polygon]
    )
    assert_type(
        gm.polygonize_all(LINES, diagnostics=True),
        gm.PolygonizeResult[Never],
    )
    assert_type(
        gm.polygonize_all(NULLABLE_LINES, diagnostics=True),
        gm.PolygonizeResult[None],
    )
    assert_type(
        gm.polygonize_all(LINES, diagnostics=True).dangles,
        gm.ListArray[gm.GeometryArray[gm.LineString]],
    )
    assert_type(
        gm.polygonize_all(NULLABLE_LINES, diagnostics=True).dangles,
        gm.ListArray[gm.GeometryArray[gm.LineString] | None],
    )
    assert_type(gm.coverage_is_valid([POLY.to_wkb()]), bool)
    assert_type(POINT.scale(2.0, origin=[0.0, 0.0]), gm.Point)
    assert_type(POINT.rotate(45.0, origin=iter([0.0, 0.0])), gm.Point)
    assert_type(
        POINT.triangulate(method='earcut', min_angle=None, max_area=None),
        gm.GeometryArray[gm.Polygon],
    )
    assert_type(
        POINTS.triangulate(method='delaunay', min_angle=None, max_area=None),
        gm.ListArray[gm.GeometryArray[gm.Polygon]],
    )
    assert_type(LINE.segmentize(1.0, fraction=None), gm.LineString)
    assert_type(LINE.segmentize(None, fraction=0.5), gm.LineString)
    assert_type(LINE.segmentize(1.0, path='geodesic'), gm.LineString)
    assert_type(LINE.segmentize(1.0, path='rhumb', unit=None), gm.LineString)
    assert_type(LINE.segmentize(1.0, path='rhumb', unit='meters'), gm.LineString)
    assert_type(LINE.segmentize(fraction=0.5, path='geodesic'), gm.LineString)
    assert_type(LINES.segmentize(1.0, path='rhumb'), gm.GeometryArray[gm.LineString])
    assert_type(
        MEASURED_LINE.line_substring(0.0, 10.0, basis='m', normalized=False, unit=None),
        gm.LineString | gm.Point,
    )
    assert_type(
        MEASURED_LINE.line_locate(POINT, basis='m', normalized=False, unit=None),
        float,
    )
    assert_type(
        LINE.line_interpolate(0.5, count=None),
        gm.Point,
    )
    assert_type(
        LINE.line_interpolate(None, count=2),
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        MEASURED_LINE.line_interpolate(
            10.0, count=None, basis='m', normalized=False, unit=None
        ),
        gm.Point,
    )
    assert_type(
        gm.box(170.0, -10.0, -170.0, 10.0, space=gm.Space(crs=4326)),
        gm.Polygon | gm.MultiPolygon,
    )
    assert_type(
        gm.boxes([170.0], [-10.0], [-170.0], [10.0], space=gm.Space(crs=4326)),
        gm.GeometryArray[gm.Polygon | gm.MultiPolygon],
    )
    arrow_array: sht.SupportsArrowArray = _ArrowArray()
    arrow_stream: sht.SupportsArrowStream = _ArrowStream()
    assert_type(
        gm.from_arrow(arrow_array), gm.GeometryArray[gm.Geometry | None] | gm.Features
    )
    assert_type(
        gm.from_arrow(arrow_stream), gm.GeometryArray[gm.Geometry | None] | gm.Features
    )
    assert_type(
        gm.from_arrow(arrow_stream, interior='smaller'),
        gm.GeometryArray[gm.Geometry | None] | gm.Features,
    )
    native_stream_as_object: object = _ArrowStream()
    assert_type(
        gm.from_arrow(native_stream_as_object, interior='left'),
        gm.GeometryArray[gm.Geometry | None] | gm.Features,
    )
    geographic_end = gm.Point(1.0, 0.0, space=GEOGRAPHIC_POINT.space)
    assert_type(gm.bearing(POINT, gm.Point(2, 2), path='rhumb'), float)
    assert_type(gm.bearing(POINT, gm.Point(2, 2), metric='cartesian'), float)
    assert_type(
        gm.bearing(
            GEOGRAPHIC_POINT,
            geographic_end,
            path='rhumb',
            metric=gm.Sphere(),
        ),
        float,
    )
    assert_type(
        gm.bearing(POINTS, POINT, path=navigation_path), npt.NDArray[np.float64]
    )
    assert_type(POINT.destination(90.0, 1_000.0, path='rhumb', unit=None), gm.Point)
    assert_type(POINT.destination(90.0, 1_000.0, metric='cartesian'), gm.Point)
    assert_type(
        GEOGRAPHIC_POINT.destination(
            90.0,
            1_000.0,
            path='rhumb',
            unit='meters',
            metric=gm.Sphere(),
        ),
        gm.Point,
    )
    assert_type(
        POINTS.destination(90.0, 1_000.0, path=navigation_path),
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        POINTS.destination(90.0, 1_000.0, metric='cartesian'),
        gm.GeometryArray[gm.Point],
    )
    assert_type(
        GEOGRAPHIC_POINTS.destination(
            90.0,
            1_000.0,
            path='rhumb',
            unit='meters',
            metric=gm.Sphere(),
        ),
        gm.GeometryArray[gm.Point | None],
    )
    assert_type(POINT.destination([90.0], 1_000.0), gm.GeometryArray[gm.Point])
    assert_type(POINT.destination(90.0, [1_000.0]), gm.GeometryArray[gm.Point])
    assert_type(
        POINT.destination([90.0], [1_000.0], path='rhumb'),
        gm.GeometryArray[gm.Point],
    )
    scalar_array: np.ndarray[tuple[()], np.dtype[np.float64]] = np.array(90.0)
    assert_type(POINT.destination(scalar_array, 1_000.0), gm.Point)
    assert_type(gm.point_between(POINT, POINT, scalar_array), gm.Point)
    scalar_float32: np.ndarray[tuple[()], np.dtype[np.float32]] = np.array(
        90.0, dtype=np.float32
    )
    scalar_int: np.ndarray[tuple[()], np.dtype[np.int64]] = np.array(90, dtype=np.int64)
    assert_type(POINT.destination(scalar_float32, 1_000.0), gm.Point)
    assert_type(POINT.destination(scalar_int, 1_000.0), gm.Point)
    assert_type(gm.distance(POINT, POINT, path='rhumb'), float)
    assert_type(
        gm.distance(
            GEOGRAPHIC_POINT,
            geographic_end,
            path='rhumb',
            unit='meters',
        ),
        float,
    )
    reveal_type(gm.distance(POINT, POINT, path='geodesic'))
    assert_type(gm.distance(POINTS, POINT, path='rhumb'), npt.NDArray[np.float64])
    assert_type(gm.distance(POINT, POINT, metric=gm.Sphere(1.0)), float)
    assert_type(
        gm.distance(POINTS, POINT, metric=gm.Sphere(1.0)),
        npt.NDArray[np.float64],
    )
    assert_type(gm.distance(POINT, POINT, path='rhumb', metric=gm.Sphere(1.0)), float)
    assert_type(gm.dwithin(POINT, POINT, 1.0, metric=gm.Sphere(1.0)), bool)
    assert_type(
        gm.dwithin(POINTS, POINT, 1.0, metric=gm.Sphere(1.0)),
        npt.NDArray[np.bool_],
    )
    assert_type(
        gm.point_between(
            POINT,
            gm.Point(2, 2),
            0.5,
            normalized=True,
            path='rhumb',
            unit=None,
        ),
        gm.Point,
    )
    assert_type(
        gm.point_between(
            POINT,
            gm.Point(2, 2),
            0.5,
            normalized=True,
            metric='cartesian',
        ),
        gm.Point,
    )
    assert_type(
        gm.point_between(
            GEOGRAPHIC_POINT,
            geographic_end,
            0.5,
            normalized=True,
            path='rhumb',
            unit='meters',
            metric=gm.Sphere(),
        ),
        gm.Point,
    )
    assert_type(
        gm.point_between(POINTS, POINT, 0.5, path=navigation_path, normalized=True),
        gm.GeometryArray[gm.Point],
    )
    assert_type(gm.points([1.0], [2.0]), gm.GeometryArray[gm.Point])
    assert_type(gm.boxes([0.0], [0.0], [1.0], [1.0]), gm.GeometryArray[gm.Polygon])
    assert_type(gm.h3_cells([1.0], [2.0], resolution=5), gm.CellArray[gm.H3Cell])
    assert_type(gm.H3VertexArray(['20a194e699ab7fff']), gm.H3VertexArray)
assert_type(gm.H3Cell(POINT, resolution=9), gm.H3Cell)
assert_type(gm.pluscode_encode(8.0, 47.0), str)
assert_type(gm.pluscode_polygon('8FVC2222+22'), gm.Polygon)
assert_type(gm.osm_shortlink_encode(8.0, 47.0), str)
assert_type(gm.osm_shortlink_location('0MbEUxVoG-'), tuple[float, float, int])
assert_type(gm.h3_cells([1.0, 2.0], [2.0, 3.0], resolution=9), gm.CellArray[gm.H3Cell])
assert_type(gm.h3_cells(POINTS, resolution=9), gm.CellArray[gm.H3Cell])
# A coarse resolution on purpose: `assert_type` is a runtime no-op, but Python
# still *evaluates* the argument, and this module is imported by every xdist
# worker.  `resolution=9` over a 2-degree box measured 3.55s per worker (~114
# CPU-seconds across 32) purely to build a value that is then discarded.  The
# narrowed static type depends only on the argument *types*, never on the
# resolution value, so pyright checks exactly the same thing at 2.
assert_type(
    gm.h3_cover(gm.GeometryArray([POLY]), resolution=2),
    gm.ListArray[gm.CellArray[gm.H3Cell]],
)
assert_type(gm.h3_cover(POLY, resolution=2), gm.CellArray[gm.H3Cell])
h3_cell = gm.H3Cell(POINT, resolution=9)
assert_type(gm.CellArray([h3_cell]), gm.CellArray[gm.H3Cell])
assert_type(
    gm.CellArray([h3_cell.id], type=gm.H3Cell),
    gm.CellArray[gm.H3Cell],
)
h3_vertices = h3_cell.vertices
h3_edges = h3_cell.edges
reveal_type(h3_vertices.__arrow_c_array__())
reveal_type(h3_edges.__arrow_c_array__())
assert_type(h3_vertices[row_index], gm.H3Vertex)
assert_type(h3_vertices[integer_index_0d], gm.H3Vertex)
assert_type(h3_vertices[integer_index_1d], gm.H3VertexArray)
assert_type(h3_edges[row_index], gm.H3Edge)
assert_type(h3_edges[integer_index_0d], gm.H3Edge)
assert_type(h3_edges[integer_index_1d], gm.H3EdgeArray)
assert_type(
    gm.H3VertexArray([h3_vertices[0], h3_vertices[0].id, h3_vertices[0].token]),
    gm.H3VertexArray,
)
assert_type(
    gm.H3EdgeArray([h3_edges[0], h3_edges[0].id, h3_edges[0].token]),
    gm.H3EdgeArray,
)
assert_type(h3_vertices, gm.H3VertexArray)
assert_type(h3_vertices[0], gm.H3Vertex)
assert_type(h3_vertices[:2], gm.H3VertexArray)
assert_type(h3_vertices[[True, False, True, False, True, False]], gm.H3VertexArray)
vertex_indexes: _Int64Array1D = np.asarray([0, 1], dtype=np.int64)
assert_type(h3_vertices[vertex_indexes], gm.H3VertexArray)
assert_type(gm.H3VertexArray(h3_vertices.token), gm.H3VertexArray)
assert_type(gm.H3VertexArray(h3_vertices.to_numpy()), gm.H3VertexArray)
signed_vertex_ids: _Int64Array1D = np.asarray([h3_vertices[0].id], dtype=np.int64)
assert_type(gm.H3VertexArray(signed_vertex_ids), gm.H3VertexArray)
assert_type(h3_vertices.point, gm.GeometryArray[gm.Point])
assert_type(h3_vertices[0].point, gm.Point)
assert_type(h3_edges, gm.H3EdgeArray)
assert_type(h3_edges[0], gm.H3Edge)
assert_type(h3_edges[:2], gm.H3EdgeArray)
assert_type(h3_edges[[True, False, True, False, True, False]], gm.H3EdgeArray)
edge_indexes: _Int64Array1D = np.asarray([0, 1], dtype=np.int64)
assert_type(h3_edges[edge_indexes], gm.H3EdgeArray)
assert_type(gm.H3EdgeArray(h3_edges.token), gm.H3EdgeArray)
assert_type(gm.H3EdgeArray(h3_edges.to_numpy()), gm.H3EdgeArray)
signed_edge_ids: _Int64Array1D = np.asarray([h3_edges[0].id], dtype=np.int64)
assert_type(gm.H3EdgeArray(signed_edge_ids), gm.H3EdgeArray)
assert_type(h3_edges.origin, gm.CellArray[gm.H3Cell])
assert_type(h3_edges.destination, gm.CellArray[gm.H3Cell])
assert_type(h3_edges.reverse(), gm.H3EdgeArray)
assert_type(h3_edges.line, gm.GeometryArray[gm.LineString])
assert_type(h3_edges.length, npt.NDArray[np.float64])
assert_type(
    gm.SpatialIndex([POINT]).query(POINTS).to_pairs(),
    tuple[_Int64Array1D, _Int64Array1D],
)
h3_cells = gm.h3_cells([1.0, 2.0], [2.0, 3.0], resolution=9)
assert_type(h3_cells.contains(h3_cell), npt.NDArray[np.bool_])
assert_type(h3_cells[row_index], gm.H3Cell)
assert_type(h3_cells[integer_index_0d], gm.H3Cell)
assert_type(h3_cells[integer_index_1d], gm.CellArray[gm.H3Cell])
assert_type(h3_cells.neighbors, gm.ListArray[gm.CellArray[gm.H3Cell]])
assert_type(h3_cells.children(), gm.ListArray[gm.CellArray[gm.H3Cell]])
assert_type(h3_cells.intersects(h3_cells), npt.NDArray[np.bool_])
assert_type(
    gm.h3_cells([1.0, 2.0], [2.0, 3.0], resolution=9).value_counts(),
    tuple[gm.CellArray[gm.H3Cell], _Int64Array1D],
)
assert_type(
    gm.h3_cells([1.0, 2.0], [2.0, 3.0], resolution=9).factorize(),
    tuple[_Int64Array1D, gm.CellArray[gm.H3Cell]],
)
assert_type(gm.S2Cell(POINT, level=12), gm.S2Cell)
assert_type(gm.GeohashCell(POINT, precision=7), gm.GeohashCell)
assert_type(gm.Tile(POINT, zoom=10), gm.Tile)
s2_cells = gm.s2_cells(POINTS, level=12)
geohash_cells = gm.geohash_cells(POINTS, precision=7)
tile_cells = gm.tile_cells(POINTS, zoom=10)
assert_type(s2_cells, gm.CellArray[gm.S2Cell])
assert_type(geohash_cells, gm.CellArray[gm.GeohashCell])
assert_type(tile_cells, gm.CellArray[gm.Tile])
reveal_type(h3_cells.__arrow_c_array__())
reveal_type(s2_cells.__arrow_c_array__())
reveal_type(geohash_cells.__arrow_c_array__())
reveal_type(tile_cells.__arrow_c_array__())
assert_type(s2_cells.contains(gm.S2Cell(POINT, level=12)), npt.NDArray[np.bool_])
assert_type(
    geohash_cells.intersects(gm.GeohashCell(POINT, precision=7)),
    npt.NDArray[np.bool_],
)
assert_type(tile_cells.contains(gm.Tile(POINT, zoom=10)), npt.NDArray[np.bool_])
assert_type(
    gm.s2_cover(gm.GeometryArray([POLY]), level=12),
    gm.ListArray[gm.CellArray[gm.S2Cell]],
)
assert_type(gm.s2_cover(POLY, level=12), gm.CellArray[gm.S2Cell])
assert_type(
    gm.s2_cover(gm.GeometryArray([POLY])),
    gm.ListArray[gm.CellArray[gm.S2Cell]],
)
assert_type(gm.s2_cover(POLY), gm.CellArray[gm.S2Cell])
assert_type(
    gm.geohash_cover(gm.GeometryArray([POLY]), precision=5),
    gm.ListArray[gm.CellArray[gm.GeohashCell]],
)
assert_type(gm.geohash_cover(POLY, precision=5), gm.CellArray[gm.GeohashCell])
assert_type(
    gm.tile_cover(gm.GeometryArray([POLY]), zoom=10),
    gm.ListArray[gm.CellArray[gm.Tile]],
)
assert_type(gm.tile_cover(POLY, zoom=10), gm.CellArray[gm.Tile])
H3_GROUPS = gm.h3_cover(gm.GeometryArray([POLY]), resolution=2)
assert_type(H3_GROUPS, gm.ListArray[gm.CellArray[gm.H3Cell]])
H3_NULLABLE_GROUPS = gm.h3_cover(gm.GeometryArray([POLY, None]), resolution=2)
assert_type(
    H3_NULLABLE_GROUPS,
    gm.ListArray[gm.CellArray[gm.H3Cell] | None],
)
assert_type(
    gm.s2_cover(gm.GeometryArray([POLY]), level=2),
    gm.ListArray[gm.CellArray[gm.S2Cell]],
)
assert_type(
    gm.s2_cover(gm.GeometryArray([POLY, None]), level=2),
    gm.ListArray[gm.CellArray[gm.S2Cell] | None],
)
assert_type(
    gm.geohash_cover(gm.GeometryArray([POLY]), precision=3),
    gm.ListArray[gm.CellArray[gm.GeohashCell]],
)
assert_type(
    gm.geohash_cover(gm.GeometryArray([POLY, None]), precision=3),
    gm.ListArray[gm.CellArray[gm.GeohashCell] | None],
)
assert_type(
    gm.tile_cover(gm.GeometryArray([POLY]), zoom=3),
    gm.ListArray[gm.CellArray[gm.Tile]],
)
assert_type(
    gm.tile_cover(gm.GeometryArray([POLY, None]), zoom=3),
    gm.ListArray[gm.CellArray[gm.Tile] | None],
)
assert_type(H3_GROUPS.index(H3_GROUPS[0]), int)
assert_type(H3_GROUPS.count(H3_GROUPS[0]), int)
assert_type(H3_GROUPS[0], gm.CellArray[gm.H3Cell])
assert_type(H3_GROUPS[0][0], gm.H3Cell)
assert_type(H3_GROUPS[:1], gm.ListArray[gm.CellArray[gm.H3Cell]])
assert_type(H3_GROUPS.to_list(), list[list[gm.H3Cell]])
assert_type(
    H3_NULLABLE_GROUPS[1],
    gm.CellArray[gm.H3Cell] | None,
)
assert_type(
    H3_NULLABLE_GROUPS.to_list(),
    list[list[gm.H3Cell] | None],
)
nullable_h3_cells = gm.CellArray([h3_cell, None])
assert_type(
    h3_cells.neighbors,
    gm.ListArray[gm.CellArray[gm.H3Cell]],
)
assert_type(
    nullable_h3_cells.neighbors,
    gm.ListArray[gm.CellArray[gm.H3Cell] | None],
)
assert_type(
    h3_cells.children(),
    gm.ListArray[gm.CellArray[gm.H3Cell]],
)
assert_type(
    gm.h3_cover(POLY, resolution=2).to_numpy(),
    npt.NDArray[np.uint64],
)
INDEX = gm.SpatialIndex(POINTS)
assert_type(INDEX.crs, gm.CRS | None)
assert_type(INDEX.epoch, float | None)
assert_type(INDEX.query(POINT), _Int64Array1D)
assert_type(
    INDEX.query(POINTS),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]]],
)
assert_type(
    INDEX.query(NULLABLE_POINTS),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]] | None],
)
assert_type(
    INDEX.query(NULLABLE_POINTS).to_list(),
    list[list[int] | None],
)
assert_type(
    INDEX.query(NULLABLE_POINTS).to_pairs(),
    tuple[_Int64Array1D, _Int64Array1D],
)
assert_type(
    INDEX.query(POINTS, predicate='dwithin', distance=1.0),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]]],
)
assert_type(
    INDEX.query(NULLABLE_POINTS, predicate='dwithin', distance=1.0),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]] | None],
)
assert_type(
    INDEX.query(
        POINTS,
        predicate='dwithin',
        distance=1.0,
        metric=gm.Sphere(radius=1_000_000),
    ),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]]],
)
assert_type(
    INDEX.candidates(POINTS),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]]],
)
assert_type(
    INDEX.candidates(NULLABLE_POINTS),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]] | None],
)
assert_type(
    INDEX.candidates(POINTS, distance=1.0, metric='cartesian'),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]]],
)
assert_type(
    INDEX.nearest(POINTS),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]]],
)
assert_type(
    INDEX.nearest(NULLABLE_POINTS),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]] | None],
)
assert_type(
    INDEX.nearest(POINTS, metric=gm.Sphere()),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]]],
)
assert_type(
    INDEX.nearest(POINTS, return_distance=True),
    tuple[
        gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]]],
        npt.NDArray[np.float64],
    ],
)
assert_type(
    INDEX.nearest(NULLABLE_POINTS, return_distance=True),
    tuple[
        gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]] | None],
        npt.NDArray[np.float64],
    ],
)
assert_type(
    gm.nearest(POINTS, POINTS),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]]],
)
assert_type(
    gm.nearest(NULLABLE_POINTS, POINTS),
    gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]] | None],
)
assert_type(
    gm.nearest(NULLABLE_POINTS, POINTS, return_distance=True),
    tuple[
        gm.ListArray[np.ndarray[tuple[int], np.dtype[np.int64]] | None],
        npt.NDArray[np.float64],
    ],
)
assert_type(INDEX[np.int64(0)], gm.Geometry)
assert_type(INDEX.get(np.int64(0)), gm.Geometry | None)
assert_type(POINTS[INDEX.query(POINT)], gm.GeometryArray[gm.Point])
if TYPE_CHECKING:
    # Python interpreters see only these declarations' runtime-neutral type
    # probes; pyright reports their inferred types for every migrated overload.
    reveal_type(gm.contains(POLY, POINT))
    reveal_type(gm.contains(BATCH_POINTS, POINT))
    reveal_type(gm.contains(NULLABLE_POINTS, POINT))
    reveal_type(gm.contains(POLY, x=np.float64(1), y=np.float64(1)))
    reveal_type(gm.contains(POLY, x=[0.0, 1.0], y=0.0))
    reveal_type(gm.contains(POLYS, x=0.0, y=0.0))
    reveal_type(gm.intersects(POLY, POINT))
    reveal_type(gm.intersects(BATCH_POINTS, POINT))
    reveal_type(gm.intersects(NULLABLE_POINTS, POINT))
    reveal_type(gm.intersects(POLY, x=1.0, y=1.0))
    reveal_type(gm.intersects(POLY, x=0.0, y=[0.0, 1.0]))
    reveal_type(gm.intersects(POLYS, x=0.0, y=0.0))

    def _reveal_overlay_batches() -> None:
        # Object dtype erases item types; these casts retain the known rows.
        point_array = cast(
            'Iterable[gm.Point]',
            np.asarray([POINT, gm.Point(2, 2)], dtype=object),
        )
        nullable_point_array = cast(
            'Iterable[gm.Point | None]',
            np.asarray([POINT, None], dtype=object),
        )

        reveal_type(gm.union(_point_rows, POINT))
        reveal_type(gm.union(point_array, POINT))
        reveal_type(gm.union(_nullable_point_rows, POINT))
        reveal_type(gm.union(nullable_point_array, POINT))
        reveal_type(gm.intersection(_point_rows, POINT))
        reveal_type(gm.intersection(point_array, POINT))
        reveal_type(gm.intersection(_nullable_point_rows, POINT))
        reveal_type(gm.intersection(nullable_point_array, POINT))
        reveal_type(gm.difference(_point_rows, POINT))
        reveal_type(gm.difference(point_array, POINT))
        reveal_type(gm.difference(_nullable_point_rows, POINT))
        reveal_type(gm.difference(nullable_point_array, POINT))
        reveal_type(gm.symmetric_difference(_point_rows, POINT))
        reveal_type(gm.symmetric_difference(point_array, POINT))
        reveal_type(gm.symmetric_difference(_nullable_point_rows, POINT))
        reveal_type(gm.symmetric_difference(nullable_point_array, POINT))
        reveal_type(gm.snap(_point_rows, POINT, 0.1))
        reveal_type(gm.snap(point_array, POINT, 0.1))
        reveal_type(gm.snap(_nullable_point_rows, POINT, 0.1))
        reveal_type(gm.snap(nullable_point_array, POINT, 0.1))
        reveal_type(gm.union(POINT, _point_rows))
        reveal_type(gm.intersection(gm.MultiPoint([POINT]), _point_rows))
        reveal_type(gm.difference(gm.MultiPoint([POINT]), _point_rows))
        reveal_type(gm.snap(gm.MultiPoint([POINT]), _point_rows, 0.1))
        assert_type(
            gm.union(_point_rows, POINT),
            gm.GeometryArray[gm.Point | gm.MultiPoint],
        )
        assert_type(
            gm.union(_nullable_point_rows, POINT),
            gm.GeometryArray[gm.Point | gm.MultiPoint | None],
        )
        assert_type(
            gm.union(point_array, POINT),
            gm.GeometryArray[gm.Point | gm.MultiPoint],
        )
        assert_type(
            gm.union(nullable_point_array, POINT),
            gm.GeometryArray[gm.Point | gm.MultiPoint | None],
        )
        assert_type(gm.intersection(_point_rows, POINT), gm.GeometryArray[gm.Point])
        assert_type(
            gm.intersection(_nullable_point_rows, POINT),
            gm.GeometryArray[gm.Point | None],
        )
        assert_type(gm.difference(_point_rows, POINT), gm.GeometryArray[gm.Point])
        assert_type(
            gm.difference(_nullable_point_rows, POINT),
            gm.GeometryArray[gm.Point | None],
        )
        assert_type(
            gm.symmetric_difference(_point_rows, POINT),
            gm.GeometryArray[gm.Point | gm.MultiPoint],
        )
        assert_type(
            gm.symmetric_difference(_nullable_point_rows, POINT),
            gm.GeometryArray[gm.Point | gm.MultiPoint | None],
        )
        assert_type(gm.snap(_point_rows, POINT, 0.1), gm.GeometryArray[gm.Point])
        assert_type(
            gm.snap(_nullable_point_rows, POINT, 0.1),
            gm.GeometryArray[gm.Point | None],
        )
        assert_type(
            gm.snap(gm.MultiPoint([POINT]), _point_rows, 0.1),
            gm.GeometryArray[gm.MultiPoint],
        )

    reveal_type(gm.contains_properly(BATCH_POINTS, POINT))
    reveal_type(gm.covered_by(BATCH_POINTS, POINT))
    reveal_type(gm.covers(BATCH_POINTS, POINT))
    reveal_type(gm.crosses(BATCH_POINTS, POINT))
    reveal_type(gm.disjoint(BATCH_POINTS, POINT))
    reveal_type(gm.dwithin(BATCH_POINTS, POINT, [1.0, 2.0, 3.0]))
    reveal_type(gm.equals(BATCH_POINTS, POINT))
    reveal_type(gm.equals_exact(BATCH_POINTS, POINT))
    reveal_type(gm.equals_identical(BATCH_POINTS, POINT))
    reveal_type(gm.overlaps(BATCH_POINTS, POINT))
    reveal_type(gm.touches(BATCH_POINTS, POINT))
    reveal_type(gm.within(BATCH_POINTS, POINT))
    reveal_type(gm.relate(BATCH_POINTS, POINT))
    reveal_type(gm.relate_pattern(BATCH_POINTS, POINT, 'T********'))
    reveal_type(gm.distance(BATCH_POINTS, POINT))
    reveal_type(gm.distance_3d(BATCH_POINTS, POINT))
    reveal_type(gm.hausdorff_distance(BATCH_POINTS, POINT))
    reveal_type(gm.frechet_distance([LINE, None], LINE))
    reveal_type(gm.nearest_points(BATCH_POINTS, POINT))
    reveal_type(gm.shortest_line(BATCH_POINTS, POINT))

    def _reveal_iterable_metrics() -> None:
        # Object dtype erases item types; these casts retain the known rows.
        point_array = cast(
            'Iterable[gm.Point]',
            np.asarray([POINT, gm.Point(2, 2)], dtype=object),
        )
        nullable_point_array = cast(
            'Iterable[gm.Point | None]',
            np.asarray([POINT, None], dtype=object),
        )
        line_rows: list[gm.LineString] = [LINE]
        nullable_line_rows: list[gm.LineString | None] = [LINE, None]
        line_array = cast('Iterable[gm.LineString]', np.asarray([LINE], dtype=object))
        nullable_line_array = cast(
            'Iterable[gm.LineString | None]',
            np.asarray([LINE, None], dtype=object),
        )

        reveal_type(np.asarray([POINT, None], dtype=object))
        reveal_type(gm.shortest_line(_point_rows, POINT))
        reveal_type(gm.shortest_line(_nullable_point_rows, POINT))
        reveal_type(gm.shortest_line(point_array, POINT))
        reveal_type(gm.shortest_line(nullable_point_array, POINT))
        reveal_type(gm.hausdorff_distance(_point_rows, POINT))
        reveal_type(gm.hausdorff_distance(_nullable_point_rows, POINT))
        reveal_type(gm.hausdorff_distance(point_array, POINT))
        reveal_type(gm.hausdorff_distance(nullable_point_array, POINT))
        reveal_type(gm.frechet_distance(line_rows, LINE))
        reveal_type(gm.frechet_distance(nullable_line_rows, LINE))
        reveal_type(gm.frechet_distance(line_array, LINE))
        reveal_type(gm.frechet_distance(nullable_line_array, LINE))
        assert_type(
            gm.shortest_line(_nullable_point_rows, POINT),
            gm.GeometryArray[gm.LineString | None],
        )
        assert_type(
            gm.frechet_distance(nullable_line_rows, LINE),
            npt.NDArray[np.float64],
        )

    reveal_type(gm.shared_paths([LINE, None], LINE))
    reveal_type(POINTS.parts)
    reveal_type(MULTIPOINTS.parts)
    reveal_type(LINES.parts)
    reveal_type(MULTILINES.parts)
    reveal_type(POLYS.parts)
    reveal_type(MULTIPOLYGONS.parts)
    reveal_type(COLLECTIONS.parts)
    reveal_type(NULLABLE_POINTS.parts)
    reveal_type(NULLABLE_MULTIPOINTS.parts)
    reveal_type(NULLABLE_LINES.parts)
    reveal_type(NULLABLE_MULTILINES.parts)
    reveal_type(NULLABLE_POLYGONS.parts)
    reveal_type(NULLABLE_MULTIPOLYGONS.parts)
    reveal_type(NULLABLE_COLLECTIONS.parts)
    reveal_type(GENERAL_GEOMETRIES.parts)
    reveal_type(NULLABLE_GENERAL_GEOMETRIES.parts)
    reveal_type(MIXED_PARTS.parts)
    reveal_type(POINTS.parts[0])
    reveal_type(POINTS.parts.values)
    reveal_type(NULLABLE_MULTIPOINTS.parts[1])
    reveal_type(next(iter(NULLABLE_MULTIPOINTS.parts)))
    reveal_type(NULLABLE_MULTIPOINTS.parts.values)
    reveal_type(NULLABLE_MULTIPOINTS.parts.to_list())
    reveal_type(NULLABLE_MULTIPOINTS.parts.is_missing)
    reveal_type(POINTS.self_intersections())
    reveal_type(NULLABLE_POINTS.self_intersections())
    reveal_type(POINTS.triangulate(method='earcut'))
    reveal_type(NULLABLE_POINTS.triangulate(method='earcut'))
    reveal_type(POINTS.triangulate(method='delaunay'))
    reveal_type(NULLABLE_POINTS.triangulate(method='delaunay'))
    reveal_type(POINTS.triangulate(method='constrained'))
    reveal_type(NULLABLE_POINTS.triangulate(method='constrained'))
    reveal_type(LINES.line_interpolate(count=2))
    reveal_type(NULLABLE_LINES.line_interpolate(count=2))
    reveal_type(LINES.subdivide())
    reveal_type(NULLABLE_LINES.subdivide())
    reveal_type(POINTS.voronoi())
    reveal_type(NULLABLE_POINTS.voronoi())
    reveal_type(POINTS.voronoi(output='edges'))
    reveal_type(NULLABLE_POINTS.voronoi(output='edges'))
    reveal_type(POLYS.sample_points(2, seed=5))
    reveal_type(NULLABLE_POLYGONS.sample_points(2, seed=5))
    reveal_type(LINES.polygonize())
    reveal_type(NULLABLE_LINES.polygonize())
    reveal_type(gm.split(LINES, POINT))
    reveal_type(gm.split(NULLABLE_LINES, POINT))
    reveal_type(gm.split(LINES2, NULLABLE_POINTS))
    reveal_type(gm.split(NULLABLE_LINES, NULLABLE_POINTS))
    reveal_type(gm.area(BATCH_POINTS))
    reveal_type(gm.length(BATCH_POINTS))
    reveal_type(gm.length_3d(BATCH_POINTS))
    reveal_type(INDEX.query(BATCH_POINTS))
    reveal_type(INDEX.query(POINTS))
    reveal_type(INDEX.query(NULLABLE_POINTS))
    reveal_type(INDEX.query(POINTS, predicate='dwithin', distance=1.0))
    reveal_type(INDEX.query(NULLABLE_POINTS, predicate='dwithin', distance=1.0))
    reveal_type(INDEX.candidates(BATCH_POINTS))
    reveal_type(INDEX.candidates(POINTS))
    reveal_type(INDEX.candidates(NULLABLE_POINTS))
    reveal_type(INDEX.nearest(POINT, return_distance=False))
    reveal_type(INDEX.nearest(POINT, return_distance=True))
    reveal_type(INDEX.nearest(POINTS, return_distance=False))
    reveal_type(INDEX.nearest(POINTS, return_distance=True))
    reveal_type(INDEX.nearest(NULLABLE_POINTS, return_distance=False))
    reveal_type(INDEX.nearest(NULLABLE_POINTS, return_distance=True))
    reveal_type(INDEX.query(NULLABLE_POINTS).to_list())
    reveal_type(INDEX.query(NULLABLE_POINTS).to_pairs())
    reveal_type(INDEX.remove(np.int64(0)))
    reveal_type(INDEX == {0: POINT})
    reveal_type(INDEX.__hash__)
    reveal_type(gm.nearest(POINT, POINTS, return_distance=True))
    reveal_type(gm.nearest(POINT, POINTS, return_distance=False))
    reveal_type(gm.nearest(NULLABLE_POINTS, POINTS, return_distance=False))
    reveal_type(gm.nearest(NULLABLE_POINTS, POINTS, return_distance=True))
    reveal_type(gm.nearest(POINTS, POINTS, return_distance=False))
    reveal_type(gm.nearest(NULLABLE_POINTS, POINTS, return_distance=False))
    reveal_type(gm.h3_cover(gm.GeometryArray([POLY]), resolution=2))
    reveal_type(gm.h3_cover(gm.GeometryArray([POLY, None]), resolution=2))
    reveal_type(gm.s2_cover(gm.GeometryArray([POLY]), level=2))
    reveal_type(gm.s2_cover(gm.GeometryArray([POLY, None]), level=2))
    reveal_type(gm.geohash_cover(gm.GeometryArray([POLY]), precision=3))
    reveal_type(gm.geohash_cover(gm.GeometryArray([POLY, None]), precision=3))
    reveal_type(gm.tile_cover(gm.GeometryArray([POLY]), zoom=3))
    reveal_type(gm.tile_cover(gm.GeometryArray([POLY, None]), zoom=3))
    reveal_type(h3_cells.neighbors)
    reveal_type(nullable_h3_cells.neighbors)
    reveal_type(h3_cells.children())
    reveal_type(nullable_h3_cells.children())
    reveal_type(gm.polygonize_all(LINES, diagnostics=True))
    reveal_type(gm.polygonize_all(NULLABLE_LINES, diagnostics=True))
    reveal_type(gm.polygonize_all(LINES, diagnostics=True).dangles)
    reveal_type(gm.polygonize_all(NULLABLE_LINES, diagnostics=True).dangles)
    reveal_type(gm.join(BATCH_POINTS, BATCH_POINTS))
    reveal_type(NULLABLE_POINTS.num_coordinates)
    reveal_type(POLY.extremes())
    reveal_type(NULLABLE_POINTS.extremes())

    def _reveal_dynamic_nearest_flag(flag: bool) -> None:
        reveal_type(INDEX.nearest(POINT, return_distance=flag))
        reveal_type(INDEX.nearest(POINTS, return_distance=flag))
        reveal_type(gm.nearest(POINT, POINTS, return_distance=flag))

    assert_type(
        INDEX.query(POINTS),
        gm.ListArray[_Int64Array1D],
    )
else:
    assert isinstance(INDEX.query(POINTS), gm.ListArray)
assert_type(INDEX.self_join(), tuple[_Int64Array1D, _Int64Array1D])
assert_type(
    INDEX.nearest(POINT, return_distance=True),
    tuple[_Int64Array1D, npt.NDArray[np.float64]],
)
if TYPE_CHECKING:
    assert_type(
        INDEX.nearest(POINTS, return_distance=True),
        tuple[gm.ListArray[_Int64Array1D], npt.NDArray[np.float64]],
    )
assert_type(gm.join(POINTS, POINTS), tuple[_Int64Array1D, _Int64Array1D])
assert_type(
    gm.nearest(POINT, POINTS, return_distance=True),
    tuple[_Int64Array1D, npt.NDArray[np.float64]],
)
if TYPE_CHECKING:
    assert_type(
        gm.nearest(POINTS, POINTS, return_distance=True),
        tuple[gm.ListArray[_Int64Array1D], npt.NDArray[np.float64]],
    )
assert_type(POINTS.length, npt.NDArray[np.float64])
assert_type(POINTS.is_empty, npt.NDArray[np.bool_])
assert_type(cast('list[bool]', POINTS.is_empty.tolist()), list[bool])
assert_type(POINTS.spatial_key(), npt.NDArray[np.uint64])
assert_type(POINTS.spatial_key(curve='morton'), npt.NDArray[np.uint64])
assert_type(POINTS.sort_by_spatial_key(), gm.GeometryArray[gm.Point])
assert_type(POINTS.sort_by_spatial_key(curve='morton'), gm.GeometryArray[gm.Point])
assert_type(LINE.segmentize(0.5), gm.LineString)
assert_type(LINE.segmentize(fraction=0.5), gm.LineString)
assert_type(GEOGRAPHIC_LINE.segmentize(0.5, path='geodesic'), gm.LineString)
assert_type(GEOGRAPHIC_LINE.segmentize(fraction=0.5, path='rhumb'), gm.LineString)
assert_type(LINES.segmentize(0.5), gm.GeometryArray[gm.LineString])
assert_type(LINES.segmentize(fraction=0.5), gm.GeometryArray[gm.LineString])
assert_type(
    gm.GeometryArray([GEOGRAPHIC_LINE]).segmentize(0.5, path='geodesic'),
    gm.GeometryArray[gm.LineString],
)
assert_type(LINE.line_interpolate(0.5), gm.Point)
assert_type(LINE.line_interpolate(at=0.5), gm.Point)
assert_type(
    LINE.line_interpolate(0.5, normalized=True, metric='cartesian'),
    gm.Point,
)
assert_type(LINES.line_interpolate(at=0.5), gm.GeometryArray[gm.Point])
assert_type(LINE.line_interpolate([0.25, 0.75]), gm.GeometryArray[gm.Point])
assert_type(LINE.line_interpolate(count=3), gm.GeometryArray[gm.Point])
assert_type(
    METER_LINE.line_interpolate(count=3, unit='meters'),
    gm.GeometryArray[gm.Point],
)
assert_type(
    GEOGRAPHIC_LINE.line_interpolate(count=3, unit='meters'),
    gm.GeometryArray[gm.Point],
)
assert_type(
    PROJECTED_LINE.line_interpolate(count=3, unit='meters'),
    gm.GeometryArray[gm.Point],
)
assert_type(MEASURED_LINE.line_interpolate(5.0), gm.Point)
assert_type(GEOGRAPHIC_LINE.line_locate(GEOGRAPHIC_POINT), float)
assert_type(
    GEOGRAPHIC_LINE.line_locate(GEOGRAPHIC_POINT, normalized=True, unit='meters'),
    float,
)
assert_type(
    MEASURED_LINE.line_interpolate([5.0, 15.0], basis='m'),
    gm.GeometryArray[gm.Point],
)
assert_type(
    MEASURED_LINE.line_interpolate(M_STATION_COLUMN, basis='m'),
    gm.GeometryArray[gm.Point],
)
assert_type(
    MEASURED_LINES.line_interpolate([5.0], basis='m'),
    gm.GeometryArray[gm.Point],
)
assert_type(
    NULLABLE_MEASURED_LINES.line_interpolate([5.0, 5.0], basis='m'),
    gm.GeometryArray[gm.Point | None],
)
assert_type(
    LINES.line_interpolate([5.0], basis='m'),
    gm.GeometryArray[gm.Point],
)
assert_type(
    NULLABLE_LINES.line_interpolate([5.0, 15.0], basis='m'),
    gm.GeometryArray[gm.Point | None],
)
assert_type(LINE.line_locate(POINT), float)
assert_type(METER_LINE.line_locate(METER_POINT, normalized=True, unit='meters'), float)
assert_type(
    GEOGRAPHIC_LINE.line_locate(GEOGRAPHIC_POINT, normalized=True, unit='meters'),
    float,
)
assert_type(
    PROJECTED_LINE.line_locate(PROJECTED_POINT, normalized=True, unit='meters'),
    float,
)
assert_type(LINE.line_locate(point=POINT), float)
assert_type(LINE.line_locate(point=NULLABLE_POINTS), npt.NDArray[np.float64])
assert_type(
    LINE.line_locate(point=POINT, normalized=NORMALIZED),
    float,
)
assert_type(
    MEASURED_LINE.line_locate(
        point=NULLABLE_POINTS, basis='m', normalized=False, unit=None
    ),
    npt.NDArray[np.float64],
)
assert_type(MEASURED_LINE.line_locate(POINT), float)
assert_type(LINE.line_substring(0.25, 0.75), gm.LineString | gm.Point)
assert_type(
    LINE.line_substring(0.25, 0.75, normalized=True, metric='cartesian'),
    gm.LineString | gm.Point,
)
assert_type(MEASURED_LINE.line_substring(5.0, 10.0), gm.LineString | gm.Point)
assert_type(LINES.line_interpolate(0.5), gm.GeometryArray[gm.Point])
assert_type(LINES.line_interpolate(count=3), gm.ListArray[gm.GeometryArray[gm.Point]])
assert_type(LINES.line_interpolate(count=[3]), gm.ListArray[gm.GeometryArray[gm.Point]])
assert_type(
    LINES.line_interpolate(count=[3], metric='cartesian'),
    gm.ListArray[gm.GeometryArray[gm.Point]],
)
assert_type(POINT.sample_points(3, seed=7), gm.GeometryArray[gm.Point])
assert_type(POINT.sample_points(3), gm.GeometryArray[gm.Point])
assert_type(
    POINT.sample_points(3, seed=np.random.default_rng(7), metric='cartesian'),
    gm.GeometryArray[gm.Point],
)
assert_type(
    POINT.sample_points(3, seed=7, metric=gm.Sphere(radius=1_000_000)),
    gm.GeometryArray[gm.Point],
)
assert_type(
    POINTS.sample_points([2, 3], seed=[11, 12]),
    gm.ListArray[gm.GeometryArray[gm.Point]],
)
assert_type(
    POINTS.sample_points([2, 3], seed=[11, 12], metric='cartesian'),
    gm.ListArray[gm.GeometryArray[gm.Point]],
)
assert_type(GEOGRAPHIC_LINES.line_locate(GEOGRAPHIC_POINT), npt.NDArray[np.float64])
assert_type(LINES.line_locate(POINT), npt.NDArray[np.float64])
assert_type(LINES2.line_locate(point=NULLABLE_POINTS), npt.NDArray[np.float64])
assert_type(
    GEOGRAPHIC_LINES.line_locate(GEOGRAPHIC_POINT, normalized=True, metric='cartesian'),
    npt.NDArray[np.float64],
)
assert_type(
    NULLABLE_MEASURED_LINES.line_locate(
        point=NULLABLE_POINTS, basis='m', normalized=False, unit=None
    ),
    npt.NDArray[np.float64],
)
assert_type(gm.GeometryArray([LINE]).validate(), list[gm.ValidationReport])
assert_type(NULLABLE_LINES.validate(), list[gm.ValidationReport | None])
assert_type(
    LINES.line_locate(POINT, normalized=NORMALIZED, metric='cartesian'),
    npt.NDArray[np.float64],
)
assert_type(
    LINES.line_substring(0.25, 0.75),
    gm.GeometryArray[gm.LineString | gm.Point],
)
assert_type(
    METER_LINES.line_substring(0.25, 0.75, normalized=True, unit='meters'),
    gm.GeometryArray[gm.LineString | gm.Point],
)
assert_type(
    GEOGRAPHIC_LINES.line_substring(0.25, 0.75, normalized=True, unit='meters'),
    gm.GeometryArray[gm.LineString | gm.Point],
)
assert_type(
    gm.GeometryArray([PROJECTED_LINE]).line_substring(
        0.25, 0.75, normalized=True, unit='meters'
    ),
    gm.GeometryArray[gm.LineString | gm.Point],
)
assert_type(np.asarray(POINTS.coords), npt.NDArray[np.float64])
first_point = POINTS[0]
assert_type(first_point, gm.Point)
assert_type(first_point.x, float)
assert_type(POINTS[row_index], gm.Point)
assert_type(POINTS[[True, False]], gm.GeometryArray[gm.Point])
assert_type(POINTS[[1, 0]], gm.GeometryArray[gm.Point])
assert_type(POINTS[POINTS.is_empty], gm.GeometryArray[gm.Point])
assert_type(POINTS[integer_index_0d], gm.Point)
assert_type(POINTS[integer_index_1d], gm.GeometryArray[gm.Point])
iter_point = next(iter(POINTS))
assert_type(iter_point, gm.Point)
assert_type(iter_point.x, float)
assert_type(NULLABLE_POINTS, gm.GeometryArray[gm.Point | None])
assert_type(NULLABLE_POINTS[0], gm.Point | None)
assert_type(NULLABLE_POINTS[row_index], gm.Point | None)
assert_type(NULLABLE_POINTS[:1], gm.GeometryArray[gm.Point | None])
assert_type(NULLABLE_POINTS[[True, False]], gm.GeometryArray[gm.Point | None])
assert_type(NULLABLE_POINTS[integer_index_0d], gm.Point | None)
assert_type(
    NULLABLE_POINTS[integer_index_1d],
    gm.GeometryArray[gm.Point | None],
)
if TYPE_CHECKING:
    reveal_type(gm.bearing(POINT, POINT))
    reveal_type(gm.bearing(POINTS, POINT))
    reveal_type(gm.bearing(NULLABLE_POINTS, POINT))
    reveal_type(gm.cross_track_distance(POINT, POINT, POINT))
    reveal_type(gm.cross_track_distance(NULLABLE_POINTS, POINT, POINT))
    reveal_type(gm.cross_track_distance(POINT, NULLABLE_POINTS, POINT))
    reveal_type(gm.point_between(POINT, POINT, 1.0))
    reveal_type(gm.point_between(NULLABLE_POINTS, POINT, 1.0))
    reveal_type(gm.point_between(POINT, NULLABLE_POINTS, 1.0, path='rhumb'))
    reveal_type(gm.distance(POINT, POINT))
    reveal_type(gm.distance(BATCH_POINTS, POINT))
    reveal_type(gm.distance(POINT, BATCH_POINTS))
    reveal_type(gm.distance(BATCH_POINTS, BATCH_POINTS))
    reveal_type(gm.distance(POINT, POINT, path='rhumb'))
    reveal_type(gm.distance(BATCH_POINTS, POINT, path='rhumb'))
    reveal_type(gm.distance(POINT, BATCH_POINTS, path='rhumb'))
    reveal_type(gm.distance(BATCH_POINTS, BATCH_POINTS, path='rhumb'))
    reveal_type(gm.distance(NULLABLE_POINTS, POINT, path='rhumb'))
    reveal_type(gm.distance(POINT, NULLABLE_POINTS, path='rhumb'))
    reveal_type(gm.distance(NULLABLE_POINTS, NULLABLE_POINTS, path='rhumb'))
    reveal_type(gm.crs_catalog('WGS 84'))
    reveal_type(gm.CRS(4326).to_projjson())
    reveal_type(gm.CRS(4326).to_projjson(as_dict=False))
    reveal_type(gm.CRS(4326).to_projjson(as_dict=True))
    reveal_type(gm.CRS(4326).to_projjson(as_dict=cast('bool', True)))
    reveal_type(gm.CRS(np.int64(4326)))
nullable_iter = next(iter(NULLABLE_POINTS))
assert_type(nullable_iter, gm.Point | None)
assert_type(NULLABLE_POINTS.centroid(), gm.GeometryArray[gm.Point | None])
assert_type(NULLABLE_POINTS.buffer(1.0), gm.GeometryArray[gm.Polygon | None])
assert_type(NULLABLE_POINTS.simplify(0.1), gm.GeometryArray[gm.Point | None])
assert_type(NULLABLE_POINTS.drop_missing(), gm.GeometryArray[gm.Point])
assert_type(NULLABLE_POINTS.fill_missing(POINT), gm.GeometryArray[gm.Point])
assert_type(
    NULLABLE_POINTS.fill_missing(gm.GeometryArray([None, POINT])),
    gm.GeometryArray[gm.Point],
)
assert_type(
    _drop_missing_generic(NULLABLE_POINTS),
    gm.GeometryArray[gm.Point],
)
assert_type(
    gm.GeometryArray([None, None]),
    gm.GeometryArray[gm.Geometry | None],
)
assert_type(gm.intersection(POINTS, POLY), gm.GeometryArray[gm.Point])
assert_type(gm.intersection(NULLABLE_POINTS, POLY), gm.GeometryArray[gm.Point | None])
assert_type(gm.union(POINTS, POINTS), gm.GeometryArray[gm.Point | gm.MultiPoint])
assert_type(
    gm.union(NULLABLE_POINTS, POINTS),
    gm.GeometryArray[gm.Point | gm.MultiPoint | None],
)
assert_type(gm.difference(POINTS, POLY), gm.GeometryArray[gm.Point])
assert_type(gm.difference(NULLABLE_POINTS, POLY), gm.GeometryArray[gm.Point | None])
assert_type(gm.symmetric_difference(POINTS, POLY), gm.GeometryArray[gm.Geometry])
assert_type(
    gm.symmetric_difference(NULLABLE_POINTS, POLY),
    gm.GeometryArray[gm.Geometry | None],
)
assert_type(POLY & NULLABLE_POINTS, gm.GeometryArray[gm.Point | None])
assert_type(
    gm.nearest_points(POINTS, POLY),
    tuple[gm.GeometryArray[gm.Point], gm.GeometryArray[gm.Point]],
)
assert_type(
    gm.nearest_points(NULLABLE_POINTS, POINT),
    tuple[gm.GeometryArray[gm.Point | None], gm.GeometryArray[gm.Point | None]],
)
assert_type(
    gm.nearest_points(POINT, NULLABLE_POINTS),
    tuple[gm.GeometryArray[gm.Point | None], gm.GeometryArray[gm.Point | None]],
)
assert_type(gm.shortest_line(POINTS, POLY), gm.GeometryArray[gm.LineString])
assert_type(
    gm.shortest_line(NULLABLE_POINTS, POINT), gm.GeometryArray[gm.LineString | None]
)
assert_type(
    gm.shortest_line(POINT, NULLABLE_POINTS), gm.GeometryArray[gm.LineString | None]
)
assert_type(gm.shared_paths(LINE, LINE), gm.GeometryCollection)
assert_type(
    gm.shared_paths(gm.GeometryArray([LINE]), LINE),
    gm.GeometryArray[gm.GeometryCollection],
)
assert_type(
    gm.shared_paths(gm.GeometryArray([LINE, None]), LINE),
    gm.GeometryArray[gm.GeometryCollection | None],
)
assert_type(
    gm.shared_paths(LINE, gm.GeometryArray([LINE, None])),
    gm.GeometryArray[gm.GeometryCollection | None],
)
assert_type(
    gm.from_geojson(['{"type": "Point", "coordinates": [0, 0]}']),
    gm.GeometryArray[gm.Geometry | None] | gm.Features,
)
assert_type(
    gm.coverage_invalid_edges(POLY),
    gm.GeometryArray[gm.LineString | gm.MultiLineString],
)
assert_type(
    gm.coverage_invalid_edges([POLY, POLY]),
    gm.GeometryArray[gm.LineString | gm.MultiLineString],
)
assert_type(
    gm.coverage_simplify([POLY, gm.box(2, 0, 4, 2)], 0.1),
    gm.GeometryArray[gm.Polygon | gm.MultiPolygon],
)
assert_type(
    gm.coverage_clean([POLY, POLY]),
    gm.GeometryArray[gm.Polygon | gm.MultiPolygon],
)
assert_type(
    gm.from_polyline(['_p~iF~ps|U']),
    gm.GeometryArray[gm.Point | gm.LineString],
)
assert_type(
    gm.coverage_invalid_edges(gm.GeometryArray([POLY, None])),
    gm.GeometryArray[gm.LineString | gm.MultiLineString | None],
)
NULLABLE_H3 = gm.CellArray([h3_cell, None])
assert_type(NULLABLE_H3, gm.CellArray[gm.H3Cell | None])
assert_type(
    gm.CellArray([None, h3_cell], type=gm.H3Cell),
    gm.CellArray[gm.H3Cell | None],
)
assert_type(NULLABLE_H3[0], gm.H3Cell | None)
assert_type(NULLABLE_H3[row_index], gm.H3Cell | None)
assert_type(NULLABLE_H3[integer_index_0d], gm.H3Cell | None)
assert_type(
    NULLABLE_H3[integer_index_1d],
    gm.CellArray[gm.H3Cell | None],
)
if TYPE_CHECKING:
    reveal_type(POINTS[row_index])
    reveal_type(POINTS[integer_index_0d])
    reveal_type(POINTS[integer_index_1d])
    reveal_type(NULLABLE_POINTS[row_index])
    reveal_type(NULLABLE_POINTS[integer_index_0d])
    reveal_type(NULLABLE_POINTS[integer_index_1d])
    reveal_type(h3_cells[row_index])
    reveal_type(h3_cells[integer_index_0d])
    reveal_type(h3_cells[integer_index_1d])
    reveal_type(NULLABLE_H3[row_index])
    reveal_type(NULLABLE_H3[integer_index_0d])
    reveal_type(NULLABLE_H3[integer_index_1d])
    reveal_type(h3_vertices[row_index])
    reveal_type(h3_vertices[integer_index_0d])
    reveal_type(h3_vertices[integer_index_1d])
    reveal_type(h3_edges[row_index])
    reveal_type(h3_edges[integer_index_0d])
    reveal_type(h3_edges[integer_index_1d])
assert_type(NULLABLE_H3[:1], gm.CellArray[gm.H3Cell | None])
assert_type(next(iter(NULLABLE_H3)), gm.H3Cell | None)
assert_type(NULLABLE_H3.parent(), gm.CellArray[gm.H3Cell | None])
assert_type(NULLABLE_H3.compact(), gm.CellArray[gm.H3Cell])
assert_type(NULLABLE_H3.contains(h3_cell), npt.NDArray[np.bool_])
assert_type(NULLABLE_H3.to_numpy(), npt.NDArray[np.uint64] | npt.NDArray[np.object_])
assert_type(NULLABLE_H3.__array__(), npt.NDArray[np.uint64] | npt.NDArray[np.object_])
assert_type(NULLABLE_H3.__array__(dtype=np.dtype(np.object_)), npt.NDArray[np.object_])
assert_type(NULLABLE_H3.__array__(dtype=object), npt.NDArray[np.object_])
nullable_h3_var: gm.CellArray[gm.H3Cell | None] = NULLABLE_H3
assert_type(
    nullable_h3_var.to_numpy(), npt.NDArray[np.uint64] | npt.NDArray[np.object_]
)
assert_type(
    nullable_h3_var.__array__(), npt.NDArray[np.uint64] | npt.NDArray[np.object_]
)
assert_type(
    NULLABLE_H3.neighbors,
    gm.ListArray[gm.CellArray[gm.H3Cell] | None],
)
assert_type(
    NULLABLE_H3.value_counts(),
    tuple[gm.CellArray[gm.H3Cell], _Int64Array1D],
)
assert_type(
    NULLABLE_H3.factorize(),
    tuple[_Int64Array1D, gm.CellArray[gm.H3Cell]],
)
GRID = gm.GeometryArray([POLY, gm.box(2, 0, 4, 2)])
assert_type(
    gm.coverage_simplify(GRID, 0.1), gm.GeometryArray[gm.Polygon | gm.MultiPolygon]
)
assert_type(gm.coverage_is_valid([POLY]), bool)
assert_type(gm.coverage_is_valid(POLY), bool)
assert_type(gm.coverage_union_all(iter([POLY])), gm.Polygon | gm.MultiPolygon)
assert_type(gm.coverage_union_all(POLY), gm.Polygon | gm.MultiPolygon)
assert_type(gm.polygonize_all(POLY), gm.GeometryArray[gm.Polygon])
assert_type(gm.coverage_union_all(GRID), gm.Polygon | gm.MultiPolygon)
assert_type(gm.coverage_union_all(POLYS), gm.Polygon | gm.MultiPolygon)
assert_type(
    gm.coverage_union_all(NULLABLE_POLYGONS),
    gm.Polygon | gm.MultiPolygon,
)
assert_type(gm.polygonize_all(GRID), gm.GeometryArray[gm.Polygon])
assert_type(gm.union_all(GRID), gm.Geometry)
assert_type(gm.union_all(POINT), gm.Point | gm.MultiPoint)
assert_type(gm.union_all(POINTS), gm.Point | gm.MultiPoint)
assert_type(gm.union_all(NULLABLE_POINTS), gm.Point | gm.MultiPoint)
assert_type(gm.intersection_all(POINT), gm.Point | gm.MultiPoint)
assert_type(gm.intersection_all(POINTS), gm.Point | gm.MultiPoint)
assert_type(gm.intersection_all(NULLABLE_POINTS), gm.Point | gm.MultiPoint)
assert_type(gm.symmetric_difference_all(POINT), gm.Point | gm.MultiPoint)
assert_type(gm.symmetric_difference_all(POINTS), gm.Point | gm.MultiPoint)
assert_type(gm.symmetric_difference_all(NULLABLE_POINTS), gm.Point | gm.MultiPoint)
assert_type(gm.Features([POLY]).to_geojson(), str)
assert_type(gm.Feature(POLY).to_geojson(), str)
assert_type(gm.Features([POLY]).__geo_interface__, sht.GeoJsonFeatureCollection)
assert_type(POINT.voronoi(), gm.GeometryArray[gm.Polygon | gm.MultiPolygon])
assert_type(
    POINT.voronoi(output='edges'),
    gm.GeometryArray[gm.LineString],
)
assert_type(
    POINTS.voronoi(), gm.ListArray[gm.GeometryArray[gm.Polygon | gm.MultiPolygon]]
)
assert_type(
    POINTS.voronoi(output='edges'),
    gm.ListArray[gm.GeometryArray[gm.LineString]],
)

# Overload-narrowing coverage: one probe per @overload group that once shipped
# dead (undecorated) variants — pyright's last-def-wins silently widened these
# to unions until the 2026-07 repair. Every group keeps a live probe.
assert_type(POLY & POLY, gm.Geometry)
assert_type(POLY | POLY, gm.Geometry)
assert_type(POLY - POLY, gm.Geometry)
assert_type(POLY ^ POLY, gm.Geometry)
assert_type(POLY & POINTS, gm.GeometryArray[gm.Point])
assert_type(POINTS.buffer(1.0), gm.GeometryArray[gm.Polygon])
assert_type(POINTS[:1], gm.GeometryArray[gm.Point])
assert_type(POINTS.concat(POINTS), gm.GeometryArray[gm.Point])
if TYPE_CHECKING:

    def _reveal_concat_positions() -> None:
        reveal_type(POINTS.concat(POINTS))
        reveal_type(POINTS.concat(POINTS, POINTS))
        assert_type(POINTS.concat(POINTS), gm.GeometryArray[gm.Point])
        assert_type(POINTS.concat(POINTS, POINTS), gm.GeometryArray[gm.Point])


MULTI = gm.MultiPoint([(0.0, 0.0), (1.0, 1.0)])
assert_type(MULTI.parts[0], gm.Point)
assert_type(MULTI.parts[:1], list[gm.Point])
BARE_OK: gm.GeometryArray = POINTS  # PEP 696 default: bare == [Geometry]
BARE_CELLS_OK: gm.CellArray = h3_cells  # PEP 696 default: bare == [Cell]

# --- High-value free-function overload groups (manifest: _OVERLOAD_TARGETS) ---
assert_type(gm.contains(POLY, POINT), bool)
assert_type(gm.equals(POLY, POLY), bool)
assert_type(gm.contains(POINTS, POINT), npt.NDArray[np.bool_])
assert_type(gm.intersects(POLY, POINT), bool)
assert_type(gm.intersects(POINTS, POINT), npt.NDArray[np.bool_])

# A scalar is valid on either side of every topological predicate against an
# array.
assert_type(gm.contains(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.contains(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.contains_properly(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.contains_properly(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.within(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.within(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.covers(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.covers(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.covered_by(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.covered_by(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.intersects(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.intersects(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.relate(POLY, POLY), str)
assert_type(gm.relate(POLY, POLY), str)
assert_type(gm.relate(POLY, POINTS), list[str | None])
assert_type(gm.relate(POINTS, POLY), list[str | None])
assert_type(gm.relate(NULLABLE_POINTS, POLY), list[str | None])
assert_type(gm.relate(POLY, NULLABLE_POINTS), list[str | None])
assert_type(gm.relate_pattern(POLY, POLY, 'T********'), bool)
assert_type(gm.relate_pattern(POLY, POLY, 'T********'), bool)
assert_type(gm.relate_pattern(POLY, POINTS, 'T********'), npt.NDArray[np.bool_])
assert_type(gm.relate_pattern(POINTS, POLY, 'T********'), npt.NDArray[np.bool_])
assert_type(gm.disjoint(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.disjoint(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.touches(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.touches(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.crosses(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.crosses(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.overlaps(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.overlaps(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.equals(POLY, POINTS), npt.NDArray[np.bool_])
assert_type(gm.equals(POINTS, POLY), npt.NDArray[np.bool_])
assert_type(gm.intersects(POLY, x=0.0, y=0.0), bool)
assert_type(gm.intersects(POLY, x=[0.0], y=[0.0]), npt.NDArray[np.bool_])
assert_type(gm.equals(POLY, POLY), bool)
assert_type(gm.dwithin(POLY, POLY, 0.0), bool)
assert_type(gm.equals_exact(POLY, POLY), bool)
assert_type(gm.distance(POINT, POLY), float)
assert_type(gm.distance(POINTS, POLY), npt.NDArray[np.float64])
assert_type(gm.area(POLY), float)
assert_type(gm.area(POINTS), npt.NDArray[np.float64])
assert_type(gm.area([POLY]), npt.NDArray[np.float64])
assert_type(gm.area(POLY, metric='cartesian'), float)
assert_type(gm.area(POINTS, metric='cartesian'), npt.NDArray[np.float64])
assert_type(gm.length(LINE), float)
assert_type(gm.length(POINTS), npt.NDArray[np.float64])
assert_type(gm.length([LINE]), npt.NDArray[np.float64])
assert_type(gm.length(LINE, metric='cartesian'), float)
assert_type(gm.length(POINTS, metric='cartesian'), npt.NDArray[np.float64])
assert_type(gm.from_wkt('POINT (0 0)'), gm.Geometry)
assert_type(gm.from_wkt(['POINT (0 0)']), gm.GeometryArray[gm.Geometry])
_WKB = POINT.to_wkb()
assert_type(gm.from_wkb(_WKB), gm.Geometry)
assert_type(gm.from_wkb([_WKB]), gm.GeometryArray[gm.Geometry])
assert_type(gm.from_wkb([_WKB, None]), gm.GeometryArray[gm.Geometry | None])
assert_type(gm.Point(0.0, 0.0), gm.Point)

# Dtype-family overloads: call __array__ directly because np.asarray's overloads
# erase dtype precision for array-protocol objects. Exercise both dtype objects
# and the builtin ``object`` spelling; assert_type evaluates every call.
assert_type(POINT.coords.__array__(), npt.NDArray[np.float64])
assert_type(POINT.coords.__array__(dtype=np.dtype(np.float32)), npt.NDArray[np.float32])
assert_type(POINTS.__array__(), npt.NDArray[np.object_])
assert_type(POINTS.__array__(dtype=object), npt.NDArray[np.object_])
assert_type(POINTS.to_numpy(), npt.NDArray[np.object_])
assert_type(h3_cells.__array__(), npt.NDArray[np.uint64])
assert_type(h3_cells.__array__(dtype=np.dtype(np.object_)), npt.NDArray[np.object_])
assert_type(h3_cells.__array__(dtype=object), npt.NDArray[np.object_])
assert_type(h3_vertices.__array__(), npt.NDArray[np.uint64])
assert_type(h3_vertices.__array__(dtype=np.dtype(np.object_)), npt.NDArray[np.object_])
assert_type(h3_vertices.__array__(dtype=object), npt.NDArray[np.object_])
assert_type(h3_edges.__array__(), npt.NDArray[np.uint64])
assert_type(h3_edges.__array__(dtype=np.dtype(np.object_)), npt.NDArray[np.object_])
assert_type(h3_edges.__array__(dtype=object), npt.NDArray[np.object_])
if TYPE_CHECKING:
    reveal_type(POINTS.__array__(dtype=object))
    reveal_type(NULLABLE_H3.__array__(dtype=object))
    reveal_type(h3_vertices.__array__(dtype=object))
    reveal_type(h3_edges.__array__(dtype=object))

# Coordinates.to_dict / to_nested honesty.
assert_type(POINT.coords.to_dict(), dict[str, npt.NDArray[np.float64]])
assert_type(
    POINT.coords.to_dict(index=True),
    dict[str, npt.NDArray[np.float64] | _Int64Array1D],
)
assert_type(POINT.coords.to_nested(), sht.NestedCoordinates)
# Native rows have floating X/Y and at most two floating extra ordinates.
# Only a selected layout can pad a missing Z/M with None.
assert_type([(x, y) for x, y, *_ in LINE.coords], list[tuple[float, float]])
assert_type(POINTS.coords[0][1], float)
assert_type(gm.LineString(LINE.coords[:]), gm.LineString)
assert_type(LINE.coords.select('XY')[:-1], list[tuple[float, float]])
assert_type(next(iter(POINT.coords.select('XYM'))), tuple[float, float, float | None])
assert_type(
    next(reversed(POINTS.coords.select('XYZM'))),
    tuple[float, float, float | None, float | None],
)
assert_type(gm.LineString(LINE.coords), gm.LineString)
assert_type(gm.MultiPoint(POINTS.coords), gm.MultiPoint)

# CRS kind vocabulary.
assert_type(gm.CRS(4326).kind, sht.CrsKind)
assert_type(hash(gm.CRS(4326)), int)
assert_type(
    POINT.coords.__reduce__(), tuple[Callable[..., gm.Coordinates], tuple[Any, ...]]
)
assert_type(
    POINTS.__reduce_ex__(5),
    tuple[Callable[..., gm.GeometryArray[gm.Geometry | None]], tuple[Any, ...]],
)
if TYPE_CHECKING:
    _kind_ok: sht.CrsCatalogKind = 'projected'
    _db_kind_ok: sht.CrsDatabaseKind = 'ellipsoid'
assert_type(gm.crs_catalog('WGS', kind='geographic_2d'), list[sht.CrsCatalogInfo])
assert_type(gm.crs_codes('EPSG', kind='projected'), list[str])

# Bare CellArray defaults to Cell (protocol), not Any.
if TYPE_CHECKING:
    _bare_cell = h3_cells[0]
    assert _bare_cell is not None
    _bare_cell_ok: gm.Cell = _bare_cell
    _h3_cell_ok: gm.Cell = h3_cell
    _s2_cell_ok: gm.Cell = gm.S2Cell(POINT, level=12)
    _geohash_cell_ok: gm.Cell = gm.GeohashCell(POINT, precision=7)
    _tile_cell_ok: gm.Cell = gm.Tile(POINT, zoom=10)
    assert_type(_h3_cell_ok.children_count(), int)


def _check_crs_planes(x: npt.NDArray[np.float64], y: npt.NDArray[np.float64]) -> None:
    # NDArray erases the rank. Keep ordinary NumPy callers on the array path,
    # including when they pass a returned plane straight into another transform.
    lon, lat, valid = gm.crs_transform(3857, 4326, x, y, domain_errors='mask')
    assert_type(valid, npt.NDArray[np.bool_])
    assert_type(
        gm.crs_apply('+proj=noop', lon, lat),
        tuple[npt.NDArray[np.float64], npt.NDArray[np.float64]],
    )


def _check_rank_erased_integer_selectors(
    index: np.ndarray[
        tuple[int, ...],
        np.dtype[np.signedinteger[Any] | np.unsignedinteger[Any]],
    ],
) -> None:
    if TYPE_CHECKING:
        reveal_type(index)
        reveal_type(POINTS[index])
        reveal_type(NULLABLE_POINTS[index])
        reveal_type(h3_cells[index])
        reveal_type(NULLABLE_H3[index])
        reveal_type(h3_vertices[index])
        reveal_type(h3_edges[index])


if TYPE_CHECKING:

    def _check_voronoi_output_union(output: sht.VoronoiOutput) -> None:
        assert_type(
            POINT.voronoi(output=output),
            gm.GeometryArray[gm.Polygon | gm.MultiPolygon]
            | gm.GeometryArray[gm.LineString],
        )
        assert_type(
            POINTS.voronoi(output=output),
            gm.ListArray[gm.GeometryArray[gm.Polygon | gm.MultiPolygon]]
            | gm.ListArray[gm.GeometryArray[gm.LineString]],
        )
        reveal_type(POINT.voronoi(output=output))
        reveal_type(POINTS.voronoi(output=output))

    # CE01: repair narrows only to kinds its runtime can actually produce.
    reveal_type(LINE.make_valid())
    reveal_type(MULTILINE.make_valid())
    reveal_type(LINES.make_valid())
    reveal_type(NULLABLE_LINES.make_valid())
    reveal_type(MULTILINES.make_valid())
    reveal_type(NULLABLE_MULTILINES.make_valid())

    # CE02: split preserves a group for every line row and keeps scalar
    # splitter-array use pooled.
    reveal_type(gm.split(LINE, POINT))
    reveal_type(gm.split(LINE, NULLABLE_POINTS))
    reveal_type(gm.split(LINES, POINT))
    reveal_type(gm.split(NULLABLE_LINES, NULLABLE_POINTS))

    # CE03: one line accepts an M-station column as a point array.
    reveal_type(MEASURED_LINE.line_interpolate(5.0, basis='m'))
    reveal_type(MEASURED_LINE.line_interpolate([5.0, 15.0], basis='m'))
    reveal_type(MEASURED_LINE.line_interpolate(np.array([5.0, 15.0]), basis='m'))
    reveal_type(MEASURED_LINES.line_interpolate([5.0], basis='m'))
    reveal_type(NULLABLE_MEASURED_LINES.line_interpolate([5.0, 5.0], basis='m'))

    # CE04: validation preserves known row nullability and locate accepts only
    # point queries, including nullable point columns.
    reveal_type(gm.GeometryArray([LINE]).validate())
    reveal_type(NULLABLE_LINES.validate())
    reveal_type(LINE.line_locate(point=POINT))
    reveal_type(MEASURED_LINE.line_locate(point=NULLABLE_POINTS, basis='m'))
    reveal_type(LINES.line_locate(point=NULLABLE_POINTS, normalized=NORMALIZED))

    # CE05: the pooled coverage aggregate has the same result for scalar,
    # nullable-array and iterable polygon inputs.
    reveal_type(gm.coverage_union_all(POLY))
    reveal_type(gm.coverage_union_all(NULLABLE_POLYGONS))
    reveal_type(gm.coverage_union_all(iter([POLY])))

    # CE06: a Literal output chooses a return kind; a union-typed value keeps
    # both choices visible, and array inputs retain ListArray.
    reveal_type(POINT.voronoi())
    reveal_type(POINT.voronoi(output='edges'))
    reveal_type(POINTS.voronoi())
    reveal_type(POINTS.voronoi(output='edges'))

    # CE08: point-only aggregates retain their closed result family for
    # scalar, dense-array and nullable-array inputs.
    reveal_type(gm.union_all(POINT))
    reveal_type(gm.union_all(POINTS))
    reveal_type(gm.union_all(NULLABLE_POINTS))
    reveal_type(gm.intersection_all(NULLABLE_POINTS))
    reveal_type(gm.symmetric_difference_all(NULLABLE_POINTS))
