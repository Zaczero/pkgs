"""Negative typing conformance: misuse that must FAIL type-checking.

Every line here is a deliberate error carrying a checker-specific ignore.
``tools/gates/_check_typing_runtime.py`` runs mypy with ``--warn-unused-ignores``
and pyright with ``reportUnnecessaryTypeIgnoreComment=error`` over this file:
if the stub ever *loosens* (an overload widens, a Literal vocabulary drifts,
``@final`` is dropped), the corresponding ignore becomes unused and both
checkers fail. The positive twin is ``test_conformance.py``.

Everything lives under ``if TYPE_CHECKING`` — the misuse must never execute.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from datetime import UTC, date, datetime

    import gometry as gm
    import pyarrow as pa


if TYPE_CHECKING:
    import gometry._types as sht
    import numpy as np

    POINT = gm.Point(0.0, 0.0)
    POLY = gm.box(0.0, 0.0, 2.0, 2.0)
    POINTS = gm.GeometryArray([POINT])
    ARROW_READER = cast('pa.RecordBatchReader', object())
    GEOMS: gm.GeometryArray[gm.Geometry] = gm.GeometryArray([POLY])
    H3_CELLS = gm.h3_cells([1.0], [2.0], resolution=9)
    S2_CELLS = gm.s2_cells([1.0], [2.0], level=9)

    FEATURE_ROWS = gm.Features(POINTS, properties={'name': 'a'}, ids=[1])
    gm.Features([FEATURE_ROWS[0]])  # type: ignore[list-item]
    gm.Features.from_rows([POINT])  # type: ignore[list-item]
    gm.SpatialIndex(POINTS).query([FEATURE_ROWS[0]])  # type: ignore[list-item]
    FEATURE_ROWS.geometries = POINTS  # type: ignore[misc]
    FEATURE_ROWS.ids = (2,)  # type: ignore[misc]
    FEATURE_ROWS[0] = gm.Feature(POINT)  # type: ignore[index]
    FEATURE_ROW_PROPERTIES = FEATURE_ROWS[0].properties
    if FEATURE_ROW_PROPERTIES is not None:
        FEATURE_ROW_PROPERTIES['name'] = 'b'  # type: ignore[index]
    NESTED_FEATURES = gm.Features(POINTS, properties={'items': [1, 2]})
    NESTED_PROPERTIES = NESTED_FEATURES[0].properties
    if NESTED_PROPERTIES is not None:
        NESTED_PROPERTIES['items'].append(3)  # type: ignore[attr-defined]

    # S2 levels and adaptive controls use integer parameters.
    gm.s2_cover(POLY, '8')  # type: ignore[call-overload]
    gm.s2_cover(POLY, level='8')  # type: ignore[call-overload]
    gm.s2_cover(POLY, min_level='8')  # type: ignore[call-overload]
    gm.s2_cover(POLY, level_mod=True)  # type: ignore[call-overload]

    # Domain families are flat, prefix-discoverable top-level functions;
    # namespace spellings are deliberately not retained for this first release.

    # Literal vocabulary: unknown token must be rejected.
    POINT.buffer(1.0, cap_style='rounds')  # type: ignore[arg-type]

    # Argument types: strings are not distances.
    POINT.buffer('1.0')  # type: ignore[arg-type]
    gm.Point(0.0, 0.0, crs=4326, epoch=date(2020, 1, 1))  # type: ignore[call-overload]
    POINT.with_space(POINT.space.__replace__(epoch=datetime(2020, 1, 1, tzinfo=UTC)))  # type: ignore[arg-type]

    # A provider is not a GeoJSON document, even in a row batch.
    gm.from_geojson(POINT)  # type: ignore[call-overload]
    gm.from_geojson([POINT])  # type: ignore[list-item]

    # Unknown keyword arguments are rejected.
    POINT.buffer(1.0, wrong_kw=2)  # type: ignore[call-arg]
    gm.from_geojson(POINT.__geo_interface__, as_features='yes')  # type: ignore[call-overload]

    # Algorithm options are available only for the matching literal method.
    POINT.triangulate(method='delaunay', min_angle=10.0)  # type: ignore[call-overload]
    POINT.triangulate(method='earcut', max_area=1.0)  # type: ignore[call-overload]
    POINT.triangulate(method='not_a_method')  # type: ignore[call-overload]
    POLY.triangle_mesh(method='delaunay')  # type: ignore[arg-type]
    GEOMS.triangle_mesh(method='constrained', max_area=1.0)  # type: ignore[call-arg]
    gm.Features(POINTS).to_geojson(drop_epoch=True)  # type: ignore[call-arg]
    POINTS.spatial_key(curve='zorder')  # type: ignore[arg-type]
    POINTS.sort_by_spatial_key(curve='zorder')  # type: ignore[arg-type]

    # area/length default ``unit`` exactly like their properties, so the bare
    # call is valid; what stays constrained is the token vocabulary.
    gm.area(POINT, unit='metres')  # type: ignore[call-overload]
    gm.length(POINT, unit='metres')  # type: ignore[call-overload]

    # Segmentization has exactly two mutually exclusive shapes.
    LINE = gm.LineString([(0.0, 0.0), (1.0, 0.0)])
    LINE.segmentize(max_length=0.5)  # type: ignore[call-overload]
    LINE.segmentize(0.5, fraction=0.5)  # type: ignore[call-overload]
    LINE.segmentize()  # type: ignore[call-overload]
    LINE.segmentize(None)  # type: ignore[call-overload]
    LINE.segmentize(0.5, path='straight')  # type: ignore[call-overload]
    LINE.segmentize(fraction=0.5, path='geodesic', metric='cartesian')  # type: ignore[call-overload]
    LINE.segmentize(fraction=0.5, unit='meters')  # type: ignore[call-overload]

    # ``basis`` is a closed vocabulary. The native boundary validates
    # distance-only kwargs whenever runtime ``basis='m'`` is chosen; the
    # canonical fallback keeps that exact runtime signature available.
    LINE.line_interpolate(1.0, basis='not_a_basis')  # type: ignore[call-overload]

    # Rhumb navigation is point-only, uses metres, and cannot select Cartesian.
    gm.bearing(POINT, POINT, path='constant')  # type: ignore[call-overload]
    gm.bearing(POLY, POINT)  # type: ignore[call-overload]
    gm.bearing(GEOMS, POINT)  # type: ignore[arg-type]
    gm.bearing(POINT, POINT, path='rhumb', metric='cartesian')  # type: ignore[call-overload]
    POINT.destination(90.0, 1_000.0, path='rhumb', metric='cartesian')  # type: ignore[call-overload]
    POINT.destination(90.0, 1_000.0, path='rhumb', unit='planar')  # type: ignore[call-overload]
    POLY.destination(90.0, 1_000.0, path='rhumb')  # type: ignore[attr-defined]
    GEOMS.destination(90.0, 1_000.0)  # type: ignore[misc]
    gm.point_between(POINT, POINT, 0.5, path='rhumb', metric='cartesian')  # type: ignore[call-overload]
    gm.point_between(POINT, POINT, 0.5, path='rhumb', unit='planar')  # type: ignore[call-overload]
    gm.point_between(POLY, POINT, 0.5)  # type: ignore[call-overload]
    gm.point_between(GEOMS, POINT, 0.5)  # type: ignore[arg-type]
    gm.distance(POLY, POINT, path='rhumb')  # type: ignore[call-overload]
    gm.distance(GEOMS, POINT, path='rhumb')  # type: ignore[call-overload]
    gm.distance(POINT, POINT, path='rhumb', metric='cartesian')  # type: ignore[call-overload]
    gm.distance(POINT, POINT, path='rhumb', unit='planar')  # type: ignore[call-overload]
    LINE.line_interpolate(1.0, basis='m', unit='meters')  # type: ignore[call-overload]
    LINE.line_interpolate(1.0, basis='m', metric='cartesian')  # type: ignore[call-overload]
    LINE.line_interpolate(count=2, basis='m')  # type: ignore[call-overload]
    LINE.line_interpolate(count=2, normalized=True)  # type: ignore[call-overload]
    LINE.line_locate(POLY)  # type: ignore[call-overload]
    LINE.line_locate(geom=POINT)  # type: ignore[call-overload]
    POINT.voronoi(output='triangles')  # type: ignore[call-overload]
    POINT.voronoi(tolerance='near')  # type: ignore[call-overload]
    LINE.line_substring(0.0, 1.0, basis='m', metric='cartesian')  # type: ignore[call-overload]
    LINE.line_substring(0.0, 1.0, basis='m', normalized=True)  # type: ignore[call-overload]

    # Runtime-final classes cannot be subclassed.
    class _MyPoint(gm.Point):  # type: ignore[misc]
        pass

    class _MySpatialIndex(gm.SpatialIndex):  # type: ignore[misc]
        pass

    class _MyValidationReport(gm.ValidationReport):  # type: ignore[misc]
        pass

    # Return-only native types have no statically constructible path.
    gm.Geometry()  # type: ignore[call-arg]
    gm.Coordinates()  # type: ignore[call-arg]
    gm.GeometryParts()  # type: ignore[call-arg]
    gm.ValidationReport()  # type: ignore[call-arg]

    # ListArray requires typed values and offsets.
    gm.ListArray()  # type: ignore[call-overload]

    gm.H3VertexArray([1.5])  # type: ignore[list-item]
    gm.H3EdgeArray([1.5])  # type: ignore[list-item]

    def _reject_to_pairs_for_noninteger_groups(
        geometries: gm.ListArray[gm.GeometryArray[gm.Geometry]],
        cells: gm.ListArray[gm.CellArray[gm.H3Cell]],
    ) -> None:
        geometries.to_pairs()  # type: ignore[misc]
        cells.to_pairs()  # type: ignore[misc]

    gm.SpatialIndex(POINTS).query(POINTS).__getitem__(index=0)  # type: ignore[call-overload]

    # Covariance permits this boundary widening, but its erased CellArray
    # receiver cannot consume a different grid scalar.
    def _reject_cross_grid_after_widening(
        cells: gm.CellArray[gm.Cell], other: gm.S2Cell
    ) -> None:
        cells.contains(other)  # type: ignore[misc]
        cells.intersects(other)  # type: ignore[misc]

    s2_cell = S2_CELLS[0]
    assert s2_cell is not None
    _reject_cross_grid_after_widening(H3_CELLS, s2_cell)

    h3_cell = H3_CELLS[0]
    assert h3_cell is not None
    _ = h3_cell.vertices.values  # type: ignore[attr-defined]
    _ = h3_cell.edges.values  # type: ignore[attr-defined]

    # nearest_points is exactly a pair — a 3-name unpack must fail.
    _a, _b, _c = gm.nearest_points(POINT, POLY)  # type: ignore[misc]

    # Geometry operators take geometries, not numbers.
    POINT & 1.0  # type: ignore[operator]

    # Reflected difference narrows from the other (left) operand, not self.
    _bad_reflected_scalar: gm.Point = POINT.__rsub__(POLY)  # type: ignore[assignment]
    _bad_reflected_array: gm.GeometryArray[gm.Point] = POINTS.__rsub__(GEOMS)  # type: ignore[assignment]

    # Covariance points one way: a Geometry array is not a Point array.
    _pts: gm.GeometryArray[gm.Point] = GEOMS  # type: ignore[assignment]

    # Nullability is part of the element type: a nullable array is not dense.
    nullable_points = gm.GeometryArray([POINT, None])
    _dense_pts: gm.GeometryArray[gm.Point] = nullable_points  # type: ignore[assignment]
    _ = gm.GeometryArray([POINT, None])[0].x  # type: ignore[union-attr]
    _ = next(iter(gm.GeometryArray([POINT, None]))).x  # type: ignore[union-attr]
    _dense_required: gm.GeometryArray[gm.Point] = gm.require(nullable_points)  # type: ignore[assignment]
    _ = gm.require(nullable_points)[0].x  # type: ignore[union-attr]
    _dense_cells: gm.CellArray[gm.H3Cell] = gm.CellArray([h3_cell, None])  # type: ignore[assignment]
    _ = gm.CellArray([h3_cell, None])[0].token  # type: ignore[union-attr]
    _ = gm.GeometryArray([POINT, None]).centroid()[0].x  # type: ignore[union-attr]
    _dense_overlay: gm.GeometryArray[gm.Geometry] = gm.intersection(
        gm.GeometryArray([POINT, None]), POLY
    )  # type: ignore[assignment]
    _wrong_union_rows: list[gm.Geometry | int] = [POINT, 1]
    gm.union(_wrong_union_rows, POINT)  # type: ignore[arg-type]
    POINTS.concat(other=POINTS)  # type: ignore[call-overload]

    def _reject_unchecked_nullable_group(
        groups: gm.ListArray[gm.GeometryArray[gm.Point | None]],
    ) -> None:
        _ = gm.require(groups)[0].x  # type: ignore[union-attr]

    def _reject_unchecked_cell_projections(
        centers: gm.CellArray[gm.H3Cell | None],
        polygons: gm.CellArray[gm.S2Cell | None],
    ) -> None:
        _ = centers.center[0].x  # type: ignore[union-attr]
        _ = polygons.polygon[0].area  # type: ignore[union-attr]
        centers.center = centers.center  # type: ignore[assignment]

    # Scalar overload result is a bare float — it has no ndarray attributes.
    _ = gm.distance(POINT, POLY).dtype  # type: ignore[attr-defined]

    # OSM shortlink zoom is an int.
    gm.osm_shortlink_encode(0.0, 0.0, zoom='17')  # type: ignore[call-overload]

    # self_join returns plain (left, right) columns, not an object.
    _ = gm.SpatialIndex(POINTS).self_join().pairs  # type: ignore[attr-defined]

    # Selector-dependent index calls deliberately have no broad fallback:
    # dynamically correlated ``predicate``/``distance`` values must be narrowed
    # before the call, so literal misuse gets an immediate diagnostic.
    INDEX = gm.SpatialIndex(POINTS)
    INDEX.query(POINT, predicate='dwithin')  # type: ignore[call-overload]
    INDEX.query(POINT, predicate='intersects', distance=1.0)  # type: ignore[call-overload]
    INDEX.join(POINTS, predicate='dwithin')  # type: ignore[call-overload]
    INDEX.join(POINTS, predicate='within', distance=1.0)  # type: ignore[call-overload]
    INDEX.self_join(predicate='dwithin')  # type: ignore[call-overload]
    INDEX.self_join(predicate='equals', distance=1.0)  # type: ignore[call-overload]
    gm.join(POINTS, POINTS, predicate='dwithin')  # type: ignore[call-overload]
    gm.join(POINTS, POINTS, predicate='overlaps', distance=1.0)  # type: ignore[call-overload]

    # --- High-value free-function overload groups (manifest: _OVERLOAD_TARGETS) ---
    # Binary predicates reject non-geometry operands.
    gm.contains(POINT, 1.0)  # type: ignore[call-overload]
    gm.intersects(POINT, 'not-a-geom')  # type: ignore[arg-type]
    gm.distance(POINT, 0)  # type: ignore[call-overload]
    # from_wkt/from_wkb reject wrong payload types.
    gm.from_wkt(123)  # type: ignore[call-overload]
    gm.from_wkb(123)  # type: ignore[call-overload]
    gm.from_wkb(b'\x00', space=gm.Space(crs=4326, model='spherical'), model='spherical')  # type: ignore[call-overload]
    gm.from_polyline('_seK_ibE', space=gm.Space(crs=4326), crs=4326)  # type: ignore[call-overload]
    gm.from_geojson(POINT.__geo_interface__, space=POINT.space, crs=4326)  # type: ignore[call-overload]
    gm.from_geo_interface('{}')  # type: ignore[arg-type]
    gm.from_geo_interface(POINT.__geo_interface__, space=32632)  # type: ignore[arg-type]
    gm.from_arrow_batches(ARROW_READER, space=gm.Space(crs=4326), crs=4326)  # type: ignore[call-overload]
    # Point constructor rejects non-numeric coordinates.
    gm.Point('x', 'y')  # type: ignore[call-overload]
    gm.Point(None, 1.0)  # type: ignore[call-overload]
    matrix_1d: np.ndarray[tuple[int], np.dtype[np.float64]] = np.array(
        [0.0, 0.0], dtype=np.float64
    )
    POINT.with_coordinates(matrix_1d)  # type: ignore[arg-type]
    matrix_3d: np.ndarray[tuple[int, int, int], np.dtype[np.float64]] = np.zeros(
        (1, 1, 2), dtype=np.float64
    )
    POINT.with_coordinates(matrix_3d)  # type: ignore[arg-type]
    gm.LineString([(0.0, 0.0), (1.0, 1.0)], x=[0.0], y=[1.0])  # type: ignore[call-overload]
    POINT.with_coordinates(x=None)  # type: ignore[call-overload]
    POINT.to_geoparquet('points.parquet', geometry=0)  # type: ignore[arg-type]
    POINTS.to_geoparquet('points.parquet', geometry=0)  # type: ignore[arg-type]
    POINTS.to_geoparquet('points.parquet', encoding='bogus')  # type: ignore[arg-type]
    POINTS.to_geoparquet('points.parquet', encoding='native')  # type: ignore[arg-type]

    # Optional dataframe boundaries are explicit and statically typed; native
    # arrays are not framework Series/GeoSeries values.
    gm.from_pandas(POINTS)  # type: ignore[arg-type]
    POINTS.to_pandas(name=[])  # type: ignore[arg-type]
    gm.from_polars(POINTS)  # type: ignore[call-overload]
    gm.from_polars(POINTS.to_polars(), space=gm.Space(crs=4326), crs=4326)  # type: ignore[call-overload]
    POINTS.to_polars(name=1)  # type: ignore[arg-type]
    POINTS.to_polars(srids={'4326': 4326})  # type: ignore[dict-item]
    gm.from_polars(POINTS.to_polars(), srids={'4326': 4326})  # type: ignore[dict-item]
    gm.from_geopandas(POINTS)  # type: ignore[call-overload]
    POINTS.to_geopandas(name=[])  # type: ignore[arg-type]
    gm.to_geopandas(FEATURE_ROWS, name='shape')  # type: ignore[call-overload]
    gm.to_geopandas(POINTS, geometry='shape')  # type: ignore[call-overload]
    FEATURE_ROWS.to_geopandas(id_column=0)  # type: ignore[arg-type]
    gm.explore(POINTS, id_column='fid')  # type: ignore[call-overload]
    gm.explore(FEATURE_ROWS, attributes={'name': ['a']})  # type: ignore[call-overload]
    FEATURE_ROWS.to_geoparquet('points.parquet', geometry=0)  # type: ignore[arg-type]
    POINTS.to_geopandas(drop_epoch=True)  # type: ignore[call-arg]

    # Geometry-like collection lanes accept native geometries, binary buffers,
    # mappings, and __geo_interface__ objects — not ambiguous text or numbers.
    gm.GeometryArray([POINT, 'POINT (1 2)'])  # type: ignore[list-item]
    gm.SpatialIndex([1])  # type: ignore[list-item]

    # Affine origins are two-value float iterables or the two named anchors.
    POINT.scale(2.0, origin=['x', 'y'])  # type: ignore[list-item]

    # CellArray inference requires actual homogeneous typed cells; raw
    # identities need an explicit type= discriminator.
    h3_id_cell = H3_CELLS[0]
    assert h3_id_cell is not None
    gm.CellArray([h3_id_cell.id])  # type: ignore[list-item]
    H3_CELLS.union(h3_id_cell.id)  # type: ignore[arg-type]
    H3_CELLS.union([h3_id_cell])  # type: ignore[arg-type]

    # Cell factories have two disjoint grammars: an existing identity, or a
    # point/longitude plus its required depth. A bare point is neither.
    gm.H3Cell(POINT)  # type: ignore[call-overload]
    gm.S2Cell(POINT)  # type: ignore[call-overload]
    gm.GeohashCell(POINT)  # type: ignore[call-overload]
    gm.Tile(POINT)  # type: ignore[call-overload]

    # A point is encoded alone; a numeric longitude always needs latitude.
    gm.pluscode_encode(8.5)  # type: ignore[call-overload]
    gm.pluscode_encode(POINT, 47.0)  # type: ignore[call-overload]

    # A box infers seam splitting from geographic metadata; there is no wrap flag.
    gm.box(170.0, -10.0, -170.0, 10.0, crs=4326, wrap='split')  # type: ignore[call-overload]

    # The builtin object spelling necessarily widens __array__ to type[object],
    # so use dtype instances to probe static rejection of unsupported dtypes.
    POINTS.__array__(dtype=np.dtype(np.float64))  # type: ignore[arg-type]
    POINTS.to_numpy(np.float64)  # type: ignore[call-arg]
    H3_CELLS.__array__(dtype=np.dtype(np.float64))  # type: ignore[arg-type]
    gm.CellArray([h3_cell, None]).__array__(dtype='uint64')  # type: ignore[call-overload]
    POINT.coords.__array__(dtype=np.int64)  # type: ignore[arg-type]
    # CRS kind vocabulary rejects unknown tokens.
    gm.crs_catalog('WGS', kind='not_a_kind')  # type: ignore[arg-type]
    gm.crs_catalog(kind='ellipsoid')  # type: ignore[arg-type]
    gm.crs_codes('EPSG', kind='nope')  # type: ignore[arg-type]
    _bad_kind: sht.CrsKind = 'not_a_kind'  # type: ignore[assignment]
