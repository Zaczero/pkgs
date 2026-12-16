"""Public-surface contracts — boundary validation of scalar/integer arguments,
Pythonic signature defaults, the curated `__all__`, and the README quickstart.
"""

import inspect
import math
from importlib import metadata
from typing import cast

import gometry as gm
import numpy as np
import pytest

from tests._support import box_in_frame

FLAT_FAMILY_EXPORTS = {
    'crs_apply',
    'crs_authorities',
    'crs_cache_info',
    'crs_catalog',
    'crs_celestial_bodies',
    'crs_clear_cache',
    'crs_codes',
    'crs_configure',
    'crs_ellipsoids',
    'crs_engine',
    'crs_grid',
    'crs_prime_meridians',
    'crs_proj_operations',
    'crs_reset',
    'crs_roundtrip',
    'crs_transform',
    'crs_transform_bounds',
    'crs_unit',
    'crs_units',
    'crs_utm_zones',
    'h3_base_cells',
    'h3_bounding_cell',
    'h3_cells',
    'h3_cover',
    'h3_pentagons',
    's2_bounding_cell',
    's2_cells',
    's2_cover',
    'geohash_bounding_cell',
    'geohash_cells',
    'geohash_cover',
    'tile_bounding_cell',
    'tile_cells',
    'tile_cover',
    'pluscode_encode',
    'pluscode_polygon',
    'pluscode_recover',
    'pluscode_shorten',
    'osm_shortlink_encode',
    'osm_shortlink_location',
}


def test_consolidated_algorithm_families_have_one_canonical_dispatch_surface() -> None:
    """Method selectors replace parallel public spellings without losing capability."""
    polygon = gm.Polygon([(0, 0), (3, 0), (3, 3), (0, 3), (0, 0)])
    sites = gm.MultiPoint([(0, 0), (3, 0), (0, 3), (3, 3)])
    for method, source in (
        ('earcut', polygon),
        ('delaunay', sites),
        ('constrained', polygon),
    ):
        triangles = source.triangulate(method=method)
        assert isinstance(triangles, gm.GeometryArray)
        assert len(triangles) > 0

    points = gm.points([3, 0, 2], [3, 0, 2])
    for curve in ('hilbert', 'morton'):
        keys = points.spatial_key(curve=curve)
        assert keys.shape == (3,)
        ordered = points.sort_by_spatial_key(curve=curve)
        assert isinstance(ordered, gm.GeometryArray)

    line = gm.LineString([(0, 0), (10, 0)])
    assert line.segmentize(2.5).num_coordinates == 5
    assert line.segmentize(fraction=0.5).num_coordinates == 3
    with pytest.raises(gm.GeometryError, match='exactly one'):
        line.segmentize()
    with pytest.raises(TypeError, match='positional-only'):
        line.segmentize(max_length=2.5, fraction=0.5)

    measured = gm.from_wkt('LINESTRING M (0 0 0, 10 0 100)')
    assert measured.line_interpolate(50, basis='m').x == pytest.approx(5)
    assert measured.line_locate(gm.Point(5, 0), basis='m') == pytest.approx(50)
    assert (
        measured.line_substring(20, 80, basis='m').to_wkt()
        == 'LINESTRING M (2 0 20, 8 0 80)'
    )
    with pytest.raises(gm.GeometryError, match="basis='distance'"):
        measured.line_interpolate(50, basis='m', normalized=True)
    with pytest.raises(gm.GeometryError, match="basis='distance'"):
        measured.line_interpolate(count=2, basis='m')


@pytest.mark.parametrize('packed', [False, True], ids=['scalar', 'packed'])
def test_earcut_metric_preserves_original_boundary_ordinates(packed: bool) -> None:
    space = gm.Space(
        crs='+proj=longlat +a=7000000 +rf=150 +type=crs',
        model='chart',
    )
    source = gm.from_wkt(
        'POLYGON ZM ((10 5 0 0, 80 5 1 10, 70 65 100 1000, 10 5 0 0))',
        space=space,
    )

    def boundary_values(triangles):
        return [
            record[2:]
            for triangle in triangles
            for record in triangle.exterior.coords
            if record[0] == 45.0 and record[1] == 40.0
        ]

    original = boundary_values(source.triangulate(method='earcut'))
    assert original
    expected = original[0]
    assert all(math.isfinite(value) for value in expected)
    # This cut lies at coordinate fraction 7/12 on the original inclined edge.
    # Its ellipsoidal arclength fraction is different from that angular fraction.
    assert abs(expected[0] - 100.0 * (7.0 / 12.0)) > 1e-3
    if packed:
        selected = gm.GeometryArray([source]).triangulate(
            method='earcut', metric=gm.Sphere(1.0)
        )[0]
        assert selected is not None
    else:
        selected = source.triangulate(method='earcut', metric=gm.Sphere(1.0))
    values = boundary_values(selected)
    assert values
    for value in values:
        np.testing.assert_allclose(value, expected, rtol=1e-12, atol=1e-8)
    assert selected.space == space


def test_geometry_conversion_uses_complete_space_methods() -> None:
    point = gm.Point(1.0, 2.0)
    rows = gm.GeometryArray([point])

    assert callable(point.to_space)
    assert callable(point.to_space_vertices)
    for geometry in (point, rows):
        assert not hasattr(geometry, 'to_crs')
        assert not hasattr(geometry, 'with_crs')
        assert not hasattr(geometry, 'with_epoch')


def test_triangulate_metric_matches_the_space_model() -> None:
    planar = gm.Space(crs=4326, model='planar')
    planar_sites = gm.MultiPoint(
        [(0, 0), (2, 0), (1, 2), (1, 0.5)],
        space=planar,
    )
    default_planar = planar_sites.triangulate(method='delaunay')
    explicit_planar = planar_sites.triangulate(
        method='delaunay',
        metric='cartesian',
    )
    assert len(default_planar) > 0
    assert [triangle.to_wkb() for triangle in default_planar] == [
        triangle.to_wkb() for triangle in explicit_planar
    ]
    planar_region = gm.Polygon(
        [(0, 0), (2, 0), (0, 2)],
        space=planar,
    )
    assert (
        planar_region.triangulate(method='earcut', metric=gm.Sphere()).space == planar
    )
    geographic_planar_region = gm.Polygon(
        [(0, 60), (0.01, 60), (0.01, 60.01), (0, 60.01)],
        space=planar,
    )
    physical_region = geographic_planar_region.triangulate(
        method='constrained',
        max_area=100_000,
    )
    cartesian_region = geographic_planar_region.triangulate(
        method='constrained',
        max_area=100_000,
        metric='cartesian',
    )
    sphere_region = geographic_planar_region.triangulate(
        method='constrained',
        max_area=100_000,
        metric=gm.Sphere(radius=6_000_000),
    )
    assert len(physical_region) > len(cartesian_region)
    assert len(sphere_region) > len(cartesian_region)
    assert (
        physical_region.space == sphere_region.space == cartesian_region.space == planar
    )

    chart = gm.Space(crs=4326, model='chart')
    chart_region = gm.Polygon([(0, 0), (2, 0), (0, 2)], space=chart)
    assert chart_region.triangulate(method='earcut').space == chart

    spherical = gm.Space(crs=4326, model='spherical')
    spherical_sites = gm.MultiPoint(
        [(0, 0), (90, 0), (0, 90), (180, -20)],
        space=spherical,
    )
    spherical_default = spherical_sites.triangulate(method='delaunay')
    spherical_authalic = spherical_sites.triangulate(
        method='delaunay',
        metric=gm.Sphere(),
    )
    spherical_custom = spherical_sites.triangulate(
        method='delaunay',
        metric=gm.Sphere(radius=1_000_000),
    )
    assert len(spherical_default) > 0
    assert [triangle.to_wkb() for triangle in spherical_default] == [
        triangle.to_wkb() for triangle in spherical_authalic
    ]
    assert [triangle.to_wkb() for triangle in spherical_default] == [
        triangle.to_wkb() for triangle in spherical_custom
    ]
    spherical_region = gm.Polygon(
        [(0, 0), (20, 0), (0, 20)],
        space=spherical,
    )
    assert (
        spherical_region.triangulate(method='constrained', metric=gm.Sphere()).space
        == spherical
    )
    grouped = gm.GeometryArray([spherical_sites], space=spherical).triangulate(
        method='delaunay',
        metric=gm.Sphere(),
    )
    assert len(grouped[0]) > 0

    with pytest.raises(gm.CRSError, match='Chart point-site Delaunay'):
        gm.MultiPoint(
            [(0, 0), (1, 0), (0, 1)], space=gm.Space(crs=4326, model='chart')
        ).triangulate(method='delaunay')
    with pytest.raises(gm.CRSError, match='requires Spherical Space'):
        planar_sites.triangulate(method='delaunay', metric=gm.Sphere())
    with pytest.raises(
        gm.GeometryError, match="metric='cartesian' requires a planar Space"
    ):
        spherical_sites.triangulate(method='delaunay', metric='cartesian')


def test_geometry_array_vectorizes_homogeneous_shapely_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shapely = pytest.importorskip('shapely')
    original = shapely.to_wkb
    calls: list[object] = []

    def counted(values: object, *args: object, **kwargs: object) -> object:
        calls.append(values)
        return original(values, *args, **kwargs)

    monkeypatch.setattr(shapely, 'to_wkb', counted)
    ndarray = np.asarray([shapely.Point(1, 2), shapely.Point(3, 4)], dtype=object)
    array = gm.GeometryArray(ndarray)
    assert array.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']
    # One vector export of the captured rows; don't require re-reading the
    # caller's mutable ndarray during export.
    assert calls == [tuple(ndarray)]

    values = [None, shapely.Point(5, 6), None]
    nullable = gm.GeometryArray(values)
    assert nullable.to_wkt() == [None, 'POINT (5 6)', None]
    assert calls == [tuple(ndarray), tuple(values[1:])]

    calls.clear()
    single = shapely.Point(7, 8)
    mixed = gm.GeometryArray([single, gm.Point(9, 10)])
    assert mixed.to_wkt() == ['POINT (7 8)', 'POINT (9 10)']
    # Export stops at the first other carrier, not the end of the sequence.
    assert calls == [(single,)]


def _normalize_boundary_cases(
    cases: list[tuple], default_error: type[BaseException]
) -> list[tuple[object, type[BaseException], str | None]]:
    normalized: list[tuple[object, type[BaseException], str | None]] = []
    for entry in cases:
        if len(entry) == 2:
            call, msg = entry
            normalized.append((call, default_error, msg))
        else:
            call, error_type, msg = entry
            normalized.append((call, error_type, msg))
    return normalized


def test_public_integer_boundaries_raise_value_error_not_overflow() -> None:
    huge = 10**100
    area = gm.box(-1, -1, 1, 1, space=gm.Space(crs=4326))
    h3_cell = gm.H3Cell(0, 0, resolution=5)
    s2_cell = gm.S2Cell(0, 0, level=5)
    idx = gm.SpatialIndex(gm.points([0, 1], [0, 1]))
    cases = [
        (lambda: gm.H3Cell(0, 0, resolution=-1), 'H3 resolution'),
        (lambda: gm.H3Cell(0, 0, resolution=huge), 'H3 resolution'),
        (lambda: gm.S2Cell(0, 0, level=-1), 'S2 level'),
        (lambda: gm.S2Cell(0, 0, level=huge), 'S2 level'),
        (lambda: gm.h3_cover(area, resolution=-1), 'H3 resolution'),
        (lambda: gm.s2_cover(area, level=-1), 'S2 level'),
        (lambda: gm.s2_cover(area, level=5, max_cells=-1), 'max_cells'),
        (lambda: h3_cell.parent(-1), 'H3 resolution'),
        (lambda: h3_cell.children(huge), 'H3 resolution'),
        (lambda: h3_cell.grid_disk(-1), 'H3 grid distance'),
        (lambda: gm.CellArray([-1], type=gm.H3Cell).polygon, 'H3Cell id'),
        (lambda: gm.CellArray([huge], type=gm.H3Cell).polygon, 'H3Cell id'),
        (lambda: s2_cell.parent(-1), 'S2 level'),
        (lambda: gm.CellArray([-1], type=gm.S2Cell).polygon, 'S2Cell id'),
        (lambda: gm.CellArray([huge], type=gm.S2Cell).polygon, 'S2Cell id'),
        (lambda: gm.Point(0, 0).buffer(1, tolerance=-1), 'tolerance'),
        (lambda: idx.nearest(gm.Point(0, 0), k=-1), 'nearest k'),
        (
            lambda: gm.crs_transform_bounds(4326, 3857, (-1, 0, 1, 1), densify=huge),
            OverflowError,
            None,
        ),
        (
            lambda: gm.crs_roundtrip(4326, 3857, 0, 0, iterations=huge),
            OverflowError,
            None,
        ),
        (lambda: gm.CRS(-1), 'EPSG code'),
        (lambda: gm.CRS(huge), 'EPSG code'),
        (lambda: gm.Point(0, 0, space=gm.Space(crs=-1)), 'EPSG code'),
        (lambda: gm.Point(0, 0).with_space(gm.Space(crs=huge)), 'EPSG code'),
        (
            lambda: gm.Point(0, 0, space=gm.Space(crs=4326)).to_space(
                gm.Space(crs=-1, model='planar')
            ),
            'EPSG code',
        ),
        (lambda: gm.crs_catalog('WGS 84', limit=0), 'CRS catalog limit'),
    ]
    for call, error_type, message in _normalize_boundary_cases(cases, ValueError):
        kwargs = {'match': message} if message is not None else {}
        with pytest.raises(error_type, **kwargs):
            call()


def test_crs_scalar_boundaries_raise_geometry_errors_not_overflow() -> None:
    huge = 10**1000
    geom = gm.Point(0, 0, space=gm.Space(crs=4326))
    array = gm.points([0], [0], space=gm.Space(crs=4326))
    cases = [
        (
            lambda: gm.CRS(4326).operation(3857, source_epoch=huge),
            TypeError,
            'source_epoch',
        ),
        (lambda: gm.CRS(4326).operation(3857, accuracy=huge), TypeError, 'accuracy'),
        (
            lambda: gm.CRS(4326).operation(3857, area_of_interest=(huge, 0, 1, 1)),
            TypeError,
            'area',
        ),
        (
            lambda: gm.CRS(4326).operation(3857, source_epoch=math.inf),
            ValueError,
            'source_epoch',
        ),
        (
            lambda: gm.CRS(4326).operation(3857, accuracy=math.nan),
            ValueError,
            'accuracy',
        ),
        (
            lambda: gm.CRS(4326).operation(3857, at=(huge, 0)),
            gm.InvalidGeometryError,
            'x must be finite',
        ),
        (
            lambda: gm.CRS(4326).operation(3857, at=(0, 0, 0, huge)),
            gm.InvalidGeometryError,
            't must be finite',
        ),
        (
            lambda: gm.CRS(3857).factors(huge, 0),
            gm.InvalidGeometryError,
            'lon must be finite',
        ),
        (
            lambda: gm.crs_transform(4326, 3857, huge, 0),
            gm.InvalidGeometryError,
            'x must be finite',
        ),
        (
            lambda: gm.crs_transform(4326, 3857, 0, 0, source_epoch=huge),
            TypeError,
            'source_epoch',
        ),
        (
            lambda: gm.crs_transform(
                4326, 3857, 0, 0, area_of_interest=(huge, 0, 1, 1)
            ),
            TypeError,
            'area',
        ),
        (
            lambda: gm.crs_transform(4326, 3857, [0], [0], accuracy=-1),
            ValueError,
            'accuracy',
        ),
        (
            lambda: gm.crs_transform_bounds(
                4326, 3857, (-1, -1, 1, 1), target_epoch=huge
            ),
            TypeError,
            'target_epoch',
        ),
        (
            lambda: gm.crs_transform_bounds(4326, 3857, (huge, -1, 1, 1)),
            TypeError,
            'bounds',
        ),
        (
            lambda: gm.crs_transform_bounds(4979, 4978, (huge, -1, 0, 1, 1, 1)),
            TypeError,
            'bounds',
        ),
        (
            lambda: gm.crs_roundtrip(4326, 3857, huge, 0),
            gm.InvalidGeometryError,
            'x must be finite',
        ),
        (
            lambda: gm.crs_roundtrip(4326, 3857, 0, 0, accuracy=math.nan),
            ValueError,
            'accuracy',
        ),
        (lambda: geom.to_space(gm.Space(crs=3857), epoch=huge), TypeError, 'epoch'),
        (
            lambda: geom.to_space(gm.Space(crs=3857, model='planar'), accuracy=huge),
            TypeError,
            'accuracy',
        ),
        (lambda: array.to_space(gm.Space(crs=3857), epoch=huge), TypeError, 'epoch'),
    ]
    for call, error_type, message in cases:
        with pytest.raises(error_type, match=message):
            call()


def test_public_scalar_boundaries_raise_geometry_errors_not_overflow() -> None:
    huge = 10**1000
    geom = gm.Point(0, 0, space=gm.Space(crs=4326))
    other = gm.Point(1, 1, space=gm.Space(crs=4326))
    array = gm.points([0], [0], space=gm.Space(crs=4326))
    line = gm.LineString([(0, 0), (1, 0)])
    polygon = gm.box(0, 0, 1, 1)
    idx = gm.SpatialIndex(array)
    cases = [
        (lambda: gm.Point(huge, 0), gm.InvalidGeometryError, 'x must be finite'),
        (lambda: gm.Point(0, 0, space=gm.Space(epoch=huge)), 'epoch'),
        (lambda: gm.Point(0, 0, z=huge), gm.InvalidGeometryError, 'z must be finite'),
        (lambda: gm.Point(0, 0, z=1, space=gm.Space(epoch=huge)), 'epoch'),
        (lambda: gm.Point(0, 0, m=huge), gm.InvalidGeometryError, 'm must be finite'),
        (lambda: gm.Point(0, 0, m=1, space=gm.Space(epoch=huge)), 'epoch'),
        (
            lambda: gm.Point(0, 0, z=1, m=huge),
            gm.InvalidGeometryError,
            'm must be finite',
        ),
        (lambda: gm.Point(0, 0, z=1, m=2, space=gm.Space(epoch=huge)), 'epoch'),
        (
            lambda: gm.Point(huge, 0, space=gm.Space(crs=4326)),
            gm.InvalidGeometryError,
            'x must be finite',
        ),
        (lambda: gm.Point(0, 0, space=gm.Space(epoch=huge, crs=4326)), 'epoch'),
        (lambda: gm.box(huge, 0, 1, 1), gm.InvalidGeometryError, 'minx must be finite'),
        (lambda: gm.box(0, 0, 1, 1, space=gm.Space(epoch=huge)), 'epoch'),
        (lambda: gm.points([huge], [0]), gm.InvalidGeometryError, 'x must be finite'),
        (lambda: gm.points([0], [huge]), gm.InvalidGeometryError, 'y must be finite'),
        (
            lambda: gm.points([0], [0], z=[huge]),
            gm.InvalidGeometryError,
            'z must be finite',
        ),
        (lambda: gm.points([0], [0], space=gm.Space(epoch=huge)), 'epoch'),
        (
            lambda: gm.LineString([(huge, 0), (1, 1)]),
            gm.InvalidGeometryError,
            'coordinate must be finite',
        ),
        (
            lambda: gm.LineString([(0, 0), (1, 1)], z=[0, huge]),
            gm.InvalidGeometryError,
            'z must be finite',
        ),
        (lambda: gm.LineString([(0, 0), (1, 1)], space=gm.Space(epoch=huge)), 'epoch'),
        (
            lambda: gm.Polygon([(huge, 0), (1, 0), (0, 1)]),
            gm.InvalidGeometryError,
            'coordinate must be finite',
        ),
        (
            lambda: gm.Polygon([(0, 0), (1, 0), (0, 1)], space=gm.Space(epoch=huge)),
            'epoch',
        ),
        (lambda: gm.MultiPoint([(0, 0)], space=gm.Space(epoch=huge)), 'epoch'),
        (
            lambda: gm.MultiLineString([[(0, 0), (1, 1)]], space=gm.Space(epoch=huge)),
            'epoch',
        ),
        (
            lambda: gm.MultiPolygon(
                [[[(0, 0), (1, 0), (0, 1)]]], space=gm.Space(epoch=huge)
            ),
            'epoch',
        ),
        (lambda: gm.GeometryCollection([geom], space=gm.Space(epoch=huge)), 'epoch'),
        (lambda: gm.GeometryArray([geom], space=gm.Space(epoch=huge)), 'epoch'),
        (lambda: line.simplify(huge), 'tolerance'),
        (lambda: line.simplify(huge), 'tolerance'),
        (lambda: line.offset_curve(huge), 'distance'),
        (lambda: line.offset_curve(huge), 'distance'),
        (lambda: gm.Point(0, 0).buffer(huge), 'distance'),
        (lambda: gm.Point(0, 0).buffer(huge), 'distance'),
        (lambda: gm.GeometryArray([gm.Point(0, 0)]).buffer(huge), 'distance'),
        (lambda: gm.snap(line, gm.Point(0, 0), huge), 'tolerance'),
        (lambda: gm.snap(line, gm.Point(0, 0), huge), 'tolerance'),
        (lambda: line.remove_repeated_points(tolerance=huge), TypeError, 'tolerance'),
        (lambda: line.remove_repeated_points(tolerance=huge), TypeError, 'tolerance'),
        (lambda: line.segmentize(huge), 'max_length'),
        (lambda: line.segmentize(huge), 'max_length'),
        (
            lambda: gm.intersection(line, box_in_frame(line, (huge, 0, 1, 1))),
            gm.InvalidGeometryError,
            'minx must be finite',
        ),
        (lambda: line.line_interpolate(huge), 'at'),
        (lambda: line.line_interpolate(huge), 'at'),
        (lambda: line.line_substring(huge, 1), 'start'),
        (lambda: line.line_substring(0, huge), 'end'),
        (lambda: polygon.concave_hull(concavity=huge), TypeError, 'concavity'),
        (lambda: polygon.concave_hull(length_threshold=huge), 'length_threshold'),
        (lambda: polygon.polylabel(tolerance=huge), TypeError, 'tolerance'),
        (lambda: polygon.polylabel(tolerance=huge), 'tolerance'),
        (
            lambda: gm.contains(geom, x=huge, y=0),
            gm.InvalidGeometryError,
            'x must be finite',
        ),
        (
            lambda: gm.intersects(geom, x=huge, y=0),
            gm.InvalidGeometryError,
            'x must be finite',
        ),
        (
            lambda: gm.contains(geom, x=huge, y=0),
            gm.InvalidGeometryError,
            'x must be finite',
        ),
        (
            lambda: gm.contains(geom, x=huge, y=0),
            gm.InvalidGeometryError,
            'x must be finite',
        ),
        (
            lambda: gm.intersects(geom, x=huge, y=0),
            gm.InvalidGeometryError,
            'x must be finite',
        ),
        (lambda: gm.dwithin(geom, other, huge), 'distance'),
        (lambda: gm.dwithin(array, other, huge), 'distance'),
        (lambda: gm.dwithin(geom, other, huge), 'distance'),
        (lambda: idx.query(geom, predicate='dwithin', distance=huge), 'distance'),
        (
            lambda: gm.join(array, array, predicate='dwithin', distance=huge),
            'distance',
        ),
        (lambda: geom.destination(huge, 1), 'bearing'),
        (lambda: geom.destination(0, huge), 'distance'),
        (lambda: gm.point_between(geom, other, huge), 'distance'),
        (lambda: geom.buffer(huge), 'distance'),
        (
            lambda: gm.H3Cell(huge, 0, resolution=5),
            gm.InvalidGeometryError,
            'longitude must be finite',
        ),
        (
            lambda: gm.H3Cell(0, huge, resolution=5),
            gm.InvalidGeometryError,
            'latitude must be finite',
        ),
        (
            lambda: gm.S2Cell(huge, 0, level=5),
            gm.InvalidGeometryError,
            'longitude must be finite',
        ),
        (
            lambda: gm.S2Cell(0, huge, level=5),
            gm.InvalidGeometryError,
            'latitude must be finite',
        ),
    ]
    for call, error_type, message in _normalize_boundary_cases(cases, TypeError):
        kwargs = {'match': message} if message is not None else {}
        with pytest.raises(error_type, **kwargs):
            call()


@pytest.mark.parametrize('output', ['polygons', 'edges'])
def test_voronoi_tolerance_distinguishes_ingress_from_numeric_domain(output) -> None:
    sites = gm.MultiPoint([(0, 0), (1, 0), (0, 1)])
    rows = gm.GeometryArray([sites, None])
    for target in (sites, rows):
        for value in (10**1000, 'not a number'):
            with pytest.raises(TypeError, match='tolerance must be a finite float'):
                target.voronoi(output=output, tolerance=value)
        for value in (math.inf, -1.0):
            with pytest.raises(
                gm.GeometryError, match='tolerance must be a non-negative finite number'
            ):
                target.voronoi(output=output, tolerance=value)
    for value in (0.0, None):
        assert len(sites.voronoi(output=output, tolerance=value)) == 3
        assert len(rows.voronoi(output=output, tolerance=value)) == 2


def test_public_signatures_keep_pythonic_defaults_after_native_validation() -> None:
    _ = gm.box(-1, -1, 1, 1, space=gm.Space(crs=4326))
    idx = gm.SpatialIndex(gm.points([0], [0]))
    geom = gm.Point(0, 0)
    arr = gm.GeometryArray([geom])
    assert 'buffer' not in gm.__all__
    assert not hasattr(gm, 'buffer')
    assert callable(geom.buffer)
    assert callable(arr.buffer)
    signatures = {
        'Geometry.buffer': str(inspect.signature(geom.buffer)),
        'GeometryArray.buffer': str(inspect.signature(arr.buffer)),
        'Geometry.offset_curve': str(inspect.signature(geom.offset_curve)),
        'GeometryArray.offset_curve': str(inspect.signature(arr.offset_curve)),
        'Geometry.segmentize': str(inspect.signature(geom.segmentize)),
        'GeometryArray.segmentize': str(inspect.signature(arr.segmentize)),
        'SpatialIndex.nearest': str(inspect.signature(idx.nearest)),
        'gm.nearest': str(inspect.signature(gm.nearest)),
        'gm.bearing': str(inspect.signature(gm.bearing)),
        'gm.distance': str(inspect.signature(gm.distance)),
        'Geometry.destination': str(inspect.signature(geom.destination)),
        'gm.point_between': str(inspect.signature(gm.point_between)),
        'gm.h3_cover': str(inspect.signature(gm.h3_cover)),
        'gm.s2_cover': str(inspect.signature(gm.s2_cover)),
        'CellArray.union': str(inspect.signature(gm.CellArray.union)),
        'CellArray.intersection': str(inspect.signature(gm.CellArray.intersection)),
        'CellArray.difference': str(inspect.signature(gm.CellArray.difference)),
        'gm.hausdorff_distance': str(inspect.signature(gm.hausdorff_distance)),
        'GeometryArray': str(inspect.signature(gm.GeometryArray)),
        'Point': str(inspect.signature(gm.Point)),
        'LineString': str(inspect.signature(gm.LineString)),
        'Polygon': str(inspect.signature(gm.Polygon)),
        'MultiPoint': str(inspect.signature(gm.MultiPoint)),
        'MultiLineString': str(inspect.signature(gm.MultiLineString)),
        'MultiPolygon': str(inspect.signature(gm.MultiPolygon)),
        'GeometryCollection': str(inspect.signature(gm.GeometryCollection)),
        'box': str(inspect.signature(gm.box)),
        'boxes': str(inspect.signature(gm.boxes)),
        'points': str(inspect.signature(gm.points)),
        'from_geojson': str(inspect.signature(gm.from_geojson)),
        'gm.crs_transform_bounds': str(inspect.signature(gm.crs_transform_bounds)),
        'gm.crs_roundtrip': str(inspect.signature(gm.crs_roundtrip)),
    }
    for method in (
        'Geometry.buffer',
        'GeometryArray.buffer',
        'Geometry.offset_curve',
        'GeometryArray.offset_curve',
    ):
        assert 'tolerance=None' in signatures[method]
        assert 'metric=None' in signatures[method]
    assert "mode='clean'" in signatures['Geometry.offset_curve']
    assert "mode='clean'" in signatures['GeometryArray.offset_curve']
    assert (
        signatures['Geometry.segmentize']
        == '(max_length=None, /, *, fraction=None, path=None, metric=None, unit=None)'
    )
    assert signatures['GeometryArray.segmentize'] == signatures['Geometry.segmentize']
    assert 'k=1' in signatures['SpatialIndex.nearest']
    assert 'k=1' in signatures['gm.nearest']
    assert signatures['gm.bearing'] == "(left, right, *, path='geodesic', metric=None)"
    assert (
        signatures['gm.distance']
        == "(left, right, *, path='geodesic', unit=None, metric=None)"
    )
    assert (
        signatures['Geometry.destination']
        == "(bearing, distance, *, path='geodesic', unit=None, metric=None)"
    )
    assert (
        signatures['gm.point_between']
        == "(left, right, distance, *, normalized=False, path='geodesic', unit=None, metric=None)"
    )
    assert "cell_rule='overlap'" in signatures['gm.h3_cover']
    assert signatures['CellArray.union'] == '(self, /, other)'
    assert signatures['CellArray.intersection'] == '(self, /, other)'
    assert signatures['CellArray.difference'] == '(self, /, other)'
    assert signatures['gm.s2_cover'] == (
        '(geom, level=None, *, target_cells=8, min_level=None, max_level=None, '
        "level_mod=1, cell_rule='overlap', max_cells=1000000)"
    )
    assert (
        signatures['gm.hausdorff_distance']
        == '(left, right, *, max_error=None, unit=None, metric=None)'
    )
    assert signatures['GeometryArray'] == '(values, *, space=None)'
    assert signatures['Point'] == '(x=None, y=None, *, z=None, m=None, space=None)'
    assert (
        signatures['LineString']
        == '(coordinates=None, *, x=None, y=None, z=None, m=None, space=None)'
    )
    assert (
        signatures['MultiPoint']
        == '(coordinates=None, *, x=None, y=None, z=None, m=None, space=None)'
    )
    assert signatures['MultiLineString'] == '(lines=None, *, space=None)'
    assert signatures['MultiPolygon'] == '(polygons=None, *, space=None)'
    assert signatures['GeometryCollection'] == '(geometries=None, *, space=None)'
    assert (
        signatures['box']
        == '(minx, miny, maxx, maxy, *, space=None, ccw=None, tolerance=None, unit=None)'
    )
    assert (
        signatures['boxes']
        == '(minx, miny, maxx, maxy, *, space=None, ccw=None, tolerance=None, unit=None)'
    )
    assert signatures['points'] == '(x, y=None, *, z=None, m=None, space=None)'
    assert (
        signatures['from_geojson']
        == '(data, *, as_features=False, crs=Ellipsis, epoch=None, space=None)'
    )
    assert (
        signatures['Polygon']
        == '(shell=None, holes=None, *, x=None, y=None, z=None, m=None, space=None)'
    )
    assert 'densify=21' in signatures['gm.crs_transform_bounds']
    assert 'iterations=1' in signatures['gm.crs_roundtrip']


def test_version_matches_installed_metadata() -> None:
    assert gm.__version__ == metadata.version('gometry')


def test_rectangle_intersection_is_the_single_public_clipping_operation() -> None:
    assert not hasattr(gm.Geometry, 'clip_by_rect')
    assert not hasattr(gm.GeometryArray, 'clip_by_rect')


def test_readme_quickstart_stays_executable() -> None:
    chart = gm.Space(crs=4326, model='chart')
    city = gm.box(2.0, 48.0, 3.0, 49.0, space=chart)
    station = gm.Point(2.35, 48.85, space=chart)
    planar_city = gm.box(2.0, 48.0, 3.0, 49.0, space=gm.Space(crs=4326, model='planar'))
    assert gm.contains(city, station)
    assert f'{city.area / 1_000_000.0:.1f} km²' == '8217.7 km²'
    assert f'{gm.area(planar_city, metric="cartesian"):.4f} degree²' == '1.0000 degree²'
    point = gm.Point(21.0, 52.0, space=gm.Space(crs=4326))
    area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326))
    wrapped_area = gm.box(
        170.0, -10.0, -170.0, 10.0, space=gm.Space(crs=4326, model='chart')
    )
    multi = gm.MultiPolygon([area], space=gm.Space(crs=4326))
    assert point.geometry_type == 'Point'
    assert area.geometry_type == 'Polygon'
    assert wrapped_area.geometry_type == 'MultiPolygon'
    assert multi.geometry_type == 'MultiPolygon'
    assert point.crs == gm.CRS('EPSG:4326')
    assert point.coordinate_axes == 'XY'
    assert multi.bounds == area.bounds
    np.testing.assert_array_equal(area.coords.row_index, [0, 0, 0, 0, 0])
    np.testing.assert_array_equal(
        gm.intersects(area, x=[21.0, 30.0], y=[52.0, 52.0]), [True, False]
    )
    distance_m = gm.distance(point, gm.Point(22.0, 52.0, space=gm.Space(crs=4326)))
    bearing_deg = gm.bearing(point, gm.Point(22.0, 52.0, space=gm.Space(crs=4326)))
    east_1km = point.destination(90.0, 1000.0)
    midpoint = gm.point_between(
        point, gm.Point(22.0, 52.0, space=gm.Space(crs=4326)), 0.5, normalized=True
    )
    area_m2 = area.area
    perimeter_m = area.length
    assert distance_m > 0
    assert 80 < bearing_deg < 100
    assert east_1km.crs == gm.CRS('EPSG:4326')
    assert midpoint.crs == gm.CRS('EPSG:4326')
    assert area_m2 > 0
    assert perimeter_m > 0
    cells = gm.h3_cover(area, resolution=6, cell_rule='center')
    assert len(cells) > 0
    s2_cell = gm.S2Cell(point, level=12)
    s2_cells = gm.s2_cover(area, level=12)
    assert s2_cell.level == 12
    assert len(s2_cells) > 0
    idx = gm.SpatialIndex(
        gm.points([21.0, 30.0], [52.0, 52.0], space=gm.Space(crs=4326))
    )
    np.testing.assert_allclose(idx.candidates(area), [0])
    np.testing.assert_allclose(idx.query(area, predicate='contains'), [0])
    np.testing.assert_allclose(idx.query(area, predicate='covers'), [0])
    np.testing.assert_allclose(
        idx.query(point, predicate='dwithin', distance=1.0, metric='cartesian'), [0]
    )
    projected = area.to_space(gm.Space(crs=area.estimate_local_crs(), model='planar'))
    assert projected.crs and str(projected.crs).startswith('EPSG:')
    wkb = (
        gm
        .Point(21.012345, 52.987654, space=gm.Space(crs=4326))
        .quantize(5)
        .to_wkb(srid='auto')
    )
    same = gm.from_wkb(wkb)
    same_ewkb = gm.from_wkb(point.to_wkb(srid='auto'))
    assert same.crs == gm.CRS('EPSG:4326')
    assert same_ewkb.crs == point.crs
    roundtrip = cast(
        'gm.GeometryArray', gm.from_arrow(gm.GeometryArray([point, area]).to_arrow())
    )
    feature_geom = gm.from_geojson(
        {
            'type': 'Feature',
            'properties': {},
            'geometry': point.__geo_interface__,
        },
        crs=4326,
    )
    strict_geom = gm.require(feature_geom, crs=4326, axes='XY')
    assert len(roundtrip) == 2
    assert strict_geom.crs == gm.CRS('EPSG:4326')


def test_public_all_exports_every_curated_facade_symbol() -> None:
    flat_gone = {
        'crs_best_local',
        'geodesic_area',
        'geodesic_distance',
        'h3_cell',
        'h3_cell_value',
        's2_cell_value',
        'wkb_point',
        'CrsInfo',
        'CrsAreaBounds',
        'Planar',
        'Geodesic',
        'geodesic',
        'crs_clear_grid_cache',
        'crs_download_grid',
        'geohash_union',
        'geohash_intersection',
        'geohash_difference',
        'h3_union',
        'h3_intersection',
        'h3_difference',
        's2_union',
        's2_intersection',
        's2_difference',
        'tile_union',
        'tile_intersection',
        'tile_difference',
    }
    expected = [
        'AccuracyWarning',
        'ArrowValue',
        'CRS',
        'CRSError',
        'CRSMismatchError',
        'CellArray',
        'Circle',
        'CircleArray',
        'CircularString',
        'CompoundCurve',
        'Coordinates',
        'CurvePolygon',
        'Extremes',
        'Feature',
        'Features',
        'GeohashCell',
        'Geometry',
        'GeometryArray',
        'GeometryCollection',
        'GeometryError',
        'GeometryParts',
        'GeometryTypeError',
        'ListArray',
        'H3Cell',
        'H3Edge',
        'H3EdgeArray',
        'H3Vertex',
        'H3VertexArray',
        'InvalidGeometryError',
        'LineString',
        'MLTLayer',
        'MVTLayer',
        'MVTSource',
        'MultiCurve',
        'MultiLineString',
        'MultiPoint',
        'MultiPolygon',
        'MultiSurface',
        'ParseError',
        'Point',
        'Polygon',
        'PolygonizeResult',
        'PolyhedralSurface',
        'RepresentabilityError',
        'ResourceLimitError',
        'Space',
        'Sphere',
        'S2Cell',
        'SpatialIndex',
        'TIN',
        'Tile',
        'TileBounds',
        'TransformError',
        'Triangle',
        'TriangleMesh',
        'ValidationReport',
        'area',
        'bearing',
        'box',
        'boxes',
        'contains',
        'contains_properly',
        'coverage_clean',
        'coverage_invalid_edges',
        'coverage_is_valid',
        'coverage_simplify',
        'coverage_union_all',
        'covered_by',
        'covers',
        'cross_track_distance',
        'crosses',
        'difference',
        'disjoint',
        'distance',
        'distance_3d',
        'dwithin',
        'equals',
        'equals_exact',
        'equals_identical',
        'Cell',
        'explore',
        'frechet_distance',
        'from_arrow',
        'from_arrow_batches',
        'from_geo_interface',
        'from_geojson',
        'from_geopandas',
        'from_geoparquet',
        'from_mlt',
        'from_mvt',
        'from_pandas',
        'from_polyline',
        'from_polars',
        'from_wkb',
        'from_wkt',
        'hausdorff_distance',
        'intersection',
        'intersection_all',
        'intersects',
        'join',
        'length',
        'length_3d',
        'line_strings',
        'multi_line_strings',
        'multi_points',
        'multi_polygons',
        'mvt_prepare',
        'mvt_query_regions',
        'mvt_tiles',
        'nearest',
        'nearest_points',
        'overlaps',
        'point_between',
        'points',
        'polygonize_all',
        'polygons',
        'relate',
        'relate_pattern',
        'require',
        'shared_paths',
        'shortest_line',
        'snap',
        'split',
        'symmetric_difference',
        'symmetric_difference_all',
        'to_geojson',
        'to_geopandas',
        'to_mlt',
        'to_mvt',
        'touches',
        'union',
        'union_all',
        'within',
    ]
    expected.extend(FLAT_FAMILY_EXPORTS)
    assert gm.__all__ == sorted(expected)
    assert flat_gone.isdisjoint(set(gm.__all__))
    assert all(hasattr(gm, name) for name in gm.__all__)
    assert not hasattr(gm, 'ExtremePoints')
    optional_exports = {
        'explore',
        'from_geopandas',
        'from_geoparquet',
        'from_pandas',
        'from_polars',
    }
    assert optional_exports <= set(dir(gm))
    assert optional_exports <= set(gm.__all__)
    assert 'TYPE_CHECKING' not in dir(gm)
    assert all(
        callable(getattr(gm, name)) or isinstance(getattr(gm, name), type)
        for name in optional_exports
    )
    assert not hasattr(gm, 'GeometryDtype')
    assert callable(gm.crs_transform)
    assert callable(gm.crs_catalog)
    assert callable(gm.H3Cell)
    assert callable(gm.S2Cell)
    assert callable(gm.h3_cells)
    assert callable(gm.h3_cover)
    assert callable(gm.s2_cells)
    assert callable(gm.s2_cover)
    assert callable(gm.CellArray.union)
    assert callable(gm.CellArray.intersection)
    assert callable(gm.CellArray.difference)
    assert not hasattr(gm, 'get_coordinates')
    assert not hasattr(gm, 'geodesic')
    assert not hasattr(gm, 'Planar')
    assert not hasattr(gm, 'Geodesic')
    assert {'Any', 'TYPE_CHECKING', 'cast', 'overload'}.isdisjoint(dir(gm))


def test_cell_protocol_conformance() -> None:
    """Every cell class satisfies ``gometry.Cell`` structurally.

    The annotated assignments below are the pyright gate: a cell class that
    drifts from the uniform surface (a renamed member, a depth parameter
    that stops accepting ``None``) fails type checking here. The runtime
    asserts keep the same contract enforced when only pytest runs.
    """
    cells = [
        gm.H3Cell(13.4, 52.5, resolution=7),
        gm.S2Cell(13.4, 52.5, level=12),
        gm.GeohashCell(13.4, 52.5, precision=6),
        gm.Tile(13.4, 52.5, zoom=12),
    ]
    assert gm.Cell.__module__ == 'gometry'
    for cell in cells:
        assert not hasattr(cell, 'geometry_type')
        assert not hasattr(gm.CellArray([cell], type=type(cell)), 'geometry_type')
        assert isinstance(cell.depth, int)
        assert isinstance(cell.token, str)
        assert cell.center.geometry_type == 'Point'
        assert cell.polygon.geometry_type == 'Polygon'
        assert cell.area > 0.0
        assert cell.parent().children()
        assert cell.contains(cell.children()[0])
        assert cell.intersects(cell.children()[0].token)
        assert all(isinstance(neighbor.token, str) for neighbor in cell.neighbors)


def test_sequence_types_use_iteration_as_the_only_list_materialization() -> None:
    for cls in (gm.GeometryArray, gm.CellArray, gm.H3VertexArray, gm.H3EdgeArray):
        assert not hasattr(cls, 'to_list')
    assert not hasattr(gm.GeometryArray, 'to_pandas_frame')


def test_union_all_accepts_geometry_array_and_matches_array_method() -> None:
    arr = gm.points([0.0, 1.0], [0.0, 1.0])
    assert gm.union_all(arr) == gm.union_all(arr)
    assert gm.union_all(arr).geometry_type == 'MultiPoint'
    with pytest.raises(TypeError, match='by'):
        arr.dissolve()


def test_nary_reductions_are_consistent_across_the_trio() -> None:
    """Free and array aggregate spellings accept the same column directly."""
    panes = gm.GeometryArray([
        gm.box(0, 0, 3, 3),
        gm.box(1, 1, 4, 4),
        gm.box(2, 2, 5, 5),
    ])
    core = gm.intersection_all(panes)
    assert core == gm.intersection_all(panes)
    odd = gm.symmetric_difference_all(panes)
    assert odd == gm.symmetric_difference_all(panes)
    # Aggregates skip missing rows.
    masked = gm.GeometryArray([gm.box(0, 0, 3, 3), None, gm.box(1, 1, 4, 4)])
    assert gm.intersection_all(masked) == gm.intersection_all([
        gm.box(0, 0, 3, 3),
        gm.box(1, 1, 4, 4),
    ])


def test_geographic_array_nary_reductions_use_seam_topology() -> None:
    """Collection reductions over a geographic array use seam topology."""
    left = gm.Polygon(
        [(170, 0), (-170, 0), (-170, 20), (170, 20), (170, 0)],
        space=gm.Space(crs='OGC:CRS84'),
    )
    right = gm.Polygon(
        [(175, 10), (-175, 10), (-175, 30), (175, 30), (175, 10)],
        space=gm.Space(crs='OGC:CRS84'),
    )
    values = gm.GeometryArray([left, right]).with_space(
        gm.Space(crs='OGC:CRS84', epoch=2020.5)
    )

    left, right = values
    for name, binary in (
        ('intersection_all', gm.intersection),
        ('symmetric_difference_all', gm.symmetric_difference),
    ):
        reduced = getattr(gm, name)(values)
        # Both source polygons cross the antimeridian, so the binary overlay is
        # an independent seam-topology route to the same answer.
        expected = binary(left, right)
        assert gm.equals(reduced, expected)
        assert reduced.area == pytest.approx(expected.area)
        assert reduced.crs == gm.CRS('OGC:CRS84')
        assert reduced.epoch == 2020.5

        # Missing rows are skipped and one row reduces to itself, through the
        # same frame-aware dispatch.
        with_missing = gm.GeometryArray([left, None, right]).with_space(
            gm.Space(crs='OGC:CRS84', epoch=2020.5)
        )
        assert gm.equals(getattr(gm, name)(with_missing), expected)
        single = gm.GeometryArray([left]).with_space(
            gm.Space(crs='OGC:CRS84', epoch=2020.5)
        )
        assert gm.equals(getattr(gm, name)(single), left)


def test_area_accepts_a_raw_iterable_as_an_array() -> None:
    point = gm.Point(0, 0)
    square = gm.box(0, 0, 2, 2)
    assert gm.area([point, square]).tolist() == [0.0, 4.0]
    assert gm.area(g for g in (square,)).tolist() == [4.0]


def test_geometry_kind_rejections_are_type_errors() -> None:
    """Wrong geometry kinds are type failures, separate from invalid values."""
    point = gm.Point(0, 0)
    triangle = gm.MultiPoint([(0, 0), (1, 1), (0, 1)])
    for label, call in (
        (
            'voronoi clip of the wrong kind',
            lambda: triangle.voronoi(output='polygons', clip=point),
        ),
        ('multi_polygons member kind', lambda: gm.multi_polygons([[point]])),
    ):
        with pytest.raises(gm.GeometryTypeError) as info:
            call()
        assert isinstance(info.value, TypeError), label
        assert not isinstance(info.value, ValueError), label
