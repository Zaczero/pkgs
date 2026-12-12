"""Constructive and overlay operations — buffer/simplify/offset, cleanup,
orientation, normalize, clip, polygonize, summaries, and Z interpolation.
"""

import itertools
import math
from typing import Any, cast

import gometry as gm
import numpy as np
import pytest


@pytest.mark.parametrize('method', ['convex_hull', 'concave_hull'])
def test_chart_hulls_require_explicit_conversion(method: str) -> None:
    space = gm.Space(crs=4326, model='chart')
    points = gm.MultiPoint(
        [(0, 0), (1, 0), (0, 1)], space=gm.Space(crs=4326)
    ).with_space(space)
    for geometry in (points, gm.GeometryArray([points, None])):
        with pytest.raises(gm.GeometryError) as error:
            getattr(geometry, method)()
        assert error.value.code == 'model_mismatch'
        assert error.value.operation == method


def test_ecosystem_parity_ops() -> None:
    assert gm.Point(1, 2).with_coordinates(z=5.0).to_wkt() == 'POINT Z (1 2 5)'
    assert gm.Point(1, 2).with_coordinates(m=3.0).to_wkt() == 'POINT M (1 2 3)'
    assert gm.Point(1, 2).force_3d().to_wkt() == 'POINT Z (1 2 0)'
    assert gm.Point(1, 2).force_3d(7.0).to_wkt() == 'POINT Z (1 2 7)'
    assert gm.from_wkt('POINT Z (1 2 9)').force_3d().to_wkt() == 'POINT Z (1 2 9)'
    assert (
        gm.from_wkt('POINT Z (1 2 9)').with_coordinates(z=4.0).to_wkt()
        == 'POINT Z (1 2 4)'
    )
    assert (
        gm.from_wkt('POINT ZM (1 2 9 7)').with_coordinates(z=None).to_wkt()
        == 'POINT M (1 2 7)'
    )
    assert gm.from_wkt('POINT ZM (1 2 9 7)').force_2d().to_wkt() == 'POINT (1 2)'
    assert gm.from_wkt('POINT ZM (1 2 9 7)').force_2d().to_wkt() == 'POINT (1 2)'
    assert gm.GeometryArray([gm.Point(1, 2)]).with_coordinates(z=0.0)[0].has_z
    mixed_z = gm.GeometryArray([gm.from_wkt('POINT Z (1 2 9)'), gm.Point(3, 4)])
    assert mixed_z.force_3d(0.0).to_wkt() == ['POINT Z (1 2 9)', 'POINT Z (3 4 0)']
    assert gm.GeometryArray([
        gm.from_wkt('POINT ZM (1 2 9 7)')
    ]).force_2d().to_wkt() == ['POINT (1 2)']
    ring = gm.LineString([(0, 0), (1, 0), (1, 1), (0, 0)])
    assert ring.is_ccw and (not ring.reverse().is_ccw)
    assert not gm.LineString([(0, 0), (1, 1)]).is_ccw
    assert not gm.Point(0, 0).is_ccw
    np.testing.assert_array_equal(
        gm.GeometryArray([ring, ring.reverse()]).is_ccw, [True, False]
    )
    line = gm.shortest_line(gm.box(0, 0, 1, 1), gm.box(3, 0, 4, 1))
    assert line.geometry_type == 'LineString'
    assert line.length == pytest.approx(2.0)
    assert gm.equals(gm.shortest_line(gm.box(0, 0, 1, 1), gm.box(3, 0, 4, 1)), line)
    mic = gm.box(0, 0, 4, 2).maximum_inscribed_circle(tolerance=0.01).to_geometry()
    assert mic.geometry_type == 'Polygon'
    assert gm.box(0, 0, 4, 2).maximum_inscribed_circle(
        tolerance=0.01
    ).radius == pytest.approx(1.0, abs=0.02)
    assert gm.box(0, 0, 4, 2).maximum_inscribed_circle().radius == pytest.approx(
        1.0, abs=1e-06
    )


def test_polylabel_family_on_empty_polygonal_input() -> None:
    """Empty polygonal input yields the documented empty results (never a
    fabricated ``POINT (0 0)``), for both the typed POLYGON EMPTY and the
    empty MultiPolygon container.
    """
    import math

    for wkt in ('POLYGON EMPTY', 'MULTIPOLYGON EMPTY', 'MULTIPOLYGON Z EMPTY'):
        empty = gm.from_wkt(wkt)
        assert empty.polylabel().to_wkt() == 'POINT EMPTY', wkt
        assert (
            empty.maximum_inscribed_circle().to_geometry().to_wkt() == 'POLYGON EMPTY'
        ), wkt
        assert math.isnan(empty.maximum_inscribed_circle().radius), wkt


def test_polylabel_handles_extreme_aspect_ratio_with_scale_aware_default() -> None:
    ribbon = gm.box(0.0, 0.0, 1.0e12, 1.0)
    pole = ribbon.polylabel()
    assert (pole.x, pole.y) == pytest.approx((5.0e11, 0.5))
    assert ribbon.maximum_inscribed_circle().radius == pytest.approx(0.5)


def test_polylabel_refines_a_right_triangle_to_its_analytic_inradius() -> None:
    triangle = gm.Polygon([(0, 0), (10, 0), (0, 10)])
    tolerance = 0.01
    pole = triangle.polylabel(tolerance=tolerance)
    expected_radius = 10.0 - 5.0 * math.sqrt(2.0)
    clearance = min(
        pole.x,
        pole.y,
        (10.0 - pole.x - pole.y) / math.sqrt(2.0),
    )

    assert pole.x > 0.0 and pole.y > 0.0 and pole.x + pole.y < 10.0
    assert gm.covers(triangle, pole)
    assert expected_radius - tolerance <= clearance
    assert clearance <= expected_radius + 8.0 * math.ulp(expected_radius)

    array_pole = gm.GeometryArray([triangle]).polylabel(tolerance=[tolerance])[0]
    assert gm.equals_exact(array_pole, pole, 0.0)


def test_minimum_bounding_circle_polygon_contains_support_points() -> None:
    # Support directions intentionally fall between the 64-gon's vertices.
    points = gm.MultiPoint([
        (math.cos(0.017), math.sin(0.017)),
        (math.cos(2.111), math.sin(2.111)),
        (math.cos(4.205), math.sin(4.205)),
    ])
    circle = points.minimum_bounding_circle().to_geometry()
    assert all(gm.covers(circle, point) for point in points.parts)


def test_cell_parity_accessors() -> None:
    h3_cell = gm.H3Cell(13.4, 52.5, resolution=9)
    assert len(h3_cell.neighbors) == 6
    assert all(neighbor.resolution == 9 for neighbor in h3_cell.neighbors)
    assert gm.H3Cell(h3_cell.token) == h3_cell
    s2_cell = gm.S2Cell(13.4, 52.5, level=12)
    assert 3000000.0 < s2_cell.area < 7000000.0
    assert 50000.0 < h3_cell.area < 150000.0


def test_simplify_vw_area_criterion_and_topology_preservation() -> None:
    line = gm.LineString([(0, 0), (1, 0.1), (2, 0), (3, 0.1), (4, 0)])
    assert list(line.simplify(1.0, method='vw').coords) == [(0.0, 0.0), (4.0, 0.0)]
    assert list(line.simplify(0.01, method='vw').coords) == list(line.coords)
    polygon = gm.Polygon([(0, 0), (10, 0), (10, 10), (5, 10.01), (0, 10)])
    simplified = polygon.simplify(1.0, method='vw')
    assert simplified.geometry_type == 'Polygon'
    assert simplified.is_valid
    assert len(simplified.exterior.coords) < len(polygon.exterior.coords)
    tricky = gm.from_wkt('POLYGON ((5 5.2, 8.2 7.7, 4.2 7, 4 0.7, 6.8 5.9, 5 5.2))')
    raw = tricky.simplify(3.0, method='vw', preserve_topology=False)
    assert raw.to_wkt() == 'POLYGON EMPTY'
    safe = tricky.simplify(3.0, method='vw')
    assert safe.is_valid and (not safe.is_empty)
    assert set(safe.coords) <= set(tricky.coords)
    array = gm.GeometryArray([line.with_space(gm.Space(crs=4326))])
    by_array = array.simplify(1.0, method='vw')
    by_free = cast('gm.GeometryArray', array.simplify(1.0, method='vw'))
    assert gm.equals(by_array[0], by_free[0])
    assert by_array.crs == gm.CRS('EPSG:4326')
    lifted = gm.LineString([(0, 0), (1, 0.1), (2, 0)], z=[5, 6, 7])
    assert list(lifted.simplify(5.0, method='vw').coords) == [
        (0.0, 0.0, 5.0),
        (2.0, 0.0, 7.0),
    ]
    with pytest.raises(gm.GeometryError, match='non-negative'):
        line.simplify(-1.0, method='vw')


@pytest.mark.parametrize('method', ['vw', 'dp'])
@pytest.mark.parametrize('tolerance', [0.01, 0.5, 1.5, 100.0])
def test_topology_preserving_simplify_keeps_closed_simple_lines(
    method: str,
    tolerance: float,
) -> None:
    ring = gm.from_wkt('LINESTRING(0 0,5 0.2,10 0,5 -0.2,0 0)')
    simplified = ring.simplify(tolerance, method=method)
    coordinates = list(simplified.coords)

    assert simplified.is_closed, (method, tolerance, coordinates)
    assert simplified.is_simple, (method, tolerance, coordinates)
    assert simplified.is_valid, (method, tolerance, coordinates)
    assert len(coordinates) >= 4, (method, tolerance, coordinates)
    assert len({coordinate[:2] for coordinate in coordinates[:-1]}) >= 3


@pytest.mark.parametrize('method', ['vw', 'dp'])
def test_topology_preserving_simplify_keeps_closed_lines_with_zm(method: str) -> None:
    ring = gm.LineString(
        [(0, 0), (5, 0.2), (10, 0), (5, -0.2), (0, 0)],
        z=[1, 2, 3, 4, 1],
        m=[10, 20, 30, 40, 10],
    )
    simplified = ring.simplify(100.0, method=method)
    coordinates = list(simplified.coords)

    assert simplified.coordinate_axes == 'XYZM'
    assert simplified.is_closed
    assert simplified.is_simple
    assert len(coordinates) >= 4
    assert len({coordinate[:2] for coordinate in coordinates[:-1]}) >= 3
    assert coordinates[0] == coordinates[-1]
    assert set(coordinates) <= set(ring.coords)


@pytest.mark.parametrize('method', ['vw', 'dp'])
def test_topology_preserving_simplify_does_not_collapse_retraced_line(
    method: str,
) -> None:
    line = gm.from_wkt('LINESTRING(0 4,1 5,0 4)')
    simplified = line.simplify(0.5, method=method)
    coordinates = list(simplified.coords)

    assert simplified.is_closed
    assert len({coordinate[:2] for coordinate in coordinates}) == 2


def test_planar_hull_keeps_longitude_aliases_as_literal_coordinates() -> None:
    planar = gm.Space(crs=4326, model='planar')
    hull = gm.MultiPoint(
        [(0.0, 10.0), (360.0, 30.0)],
        space=planar,
    ).convex_hull()
    assert list(hull.coords) == [(0.0, 10.0), (360.0, 30.0)]

    source_path = gm.LineString(
        [(0.0, 10.0), (90.0, 15.0), (180.0, 20.0), (270.0, 25.0), (360.0, 30.0)],
        space=planar,
    )
    line_hull = source_path.convex_hull()
    assert list(line_hull.coords) == [(0.0, 10.0), (360.0, 30.0)]

    line_rectangle = source_path.minimum_rotated_rectangle()
    assert list(line_rectangle.coords) == [
        (0.0, 10.0),
        (360.0, 30.0),
    ]
    assert line_rectangle.length == pytest.approx(source_path.length, rel=2e-12)


@pytest.mark.parametrize(
    ('method', 'preserve_topology'),
    list(itertools.product(('dp', 'vw'), (False, True))),
    ids=('dp-raw', 'dp-topology', 'vw-raw', 'vw-topology'),
)
def test_geographic_simplify_keeps_new_edges_on_the_input_side_of_the_seam(
    method: str,
    preserve_topology: bool,
) -> None:
    chart = gm.Space(crs=4326, model='chart')
    wide = gm.box(-170, -60, 170, 60, space=chart)
    simplified = wide.simplify(
        1.0,
        method=method,
        preserve_topology=preserve_topology,
    )
    assert gm.contains(simplified, gm.Point(0, 0, space=chart))
    assert not gm.contains(simplified, gm.Point(179, 0, space=chart))
    assert simplified.bounds == (-170.0, -60.0, 170.0, 60.0)
    assert (
        gm
        .GeometryArray([wide])
        .simplify(
            1.0,
            method=method,
            preserve_topology=preserve_topology,
        )[0]
        .to_wkb()
        == simplified.to_wkb()
    )

    line = gm.LineString(
        [(longitude, 10) for longitude in range(-170, 171, 10)],
        space=chart,
    )
    simplified_line = line.simplify(
        1000.0,
        method=method,
        preserve_topology=preserve_topology,
    )
    coordinates = list(simplified_line.coords)
    assert len(coordinates) >= 3
    assert all(
        abs(right[0] - left[0]) <= 180.0
        for left, right in itertools.pairwise(coordinates)
    )
    assert (
        gm
        .GeometryArray([line])
        .simplify(
            1000.0,
            method=method,
            preserve_topology=preserve_topology,
        )[0]
        .to_wkb()
        == simplified_line.to_wkb()
    )

    grad_source = gm.LineString(
        [(longitude, 0) for longitude in range(-190, 191, 10)],
        space=gm.Space(crs=4807, model='chart'),
    )
    grad_line = grad_source.simplify(
        1000.0,
        method=method,
        preserve_topology=preserve_topology,
    )
    assert all(
        abs(right[0] - left[0]) <= 200.0
        for left, right in itertools.pairwise(grad_line.coords)
    )
    assert (
        gm
        .GeometryArray([grad_source])
        .simplify(
            1000.0,
            method=method,
            preserve_topology=preserve_topology,
        )[0]
        .to_wkb()
        == grad_line.to_wkb()
    )

    aliased_line = gm.LineString([(500, 0), (575, 0), (650, 0)], space=chart)
    aliased_simplified = aliased_line.simplify(
        1000.0,
        method=method,
        preserve_topology=preserve_topology,
    )
    aliased_coordinates = list(aliased_simplified.coords)
    assert aliased_coordinates[0] == (500.0, 0.0)
    assert aliased_coordinates[-1] == (650.0, 0.0)
    assert all(
        abs(right[0] - left[0]) <= 180.0
        for left, right in itertools.pairwise(aliased_coordinates)
    )
    assert (
        gm
        .GeometryArray([aliased_line])
        .simplify(
            1000.0,
            method=method,
            preserve_topology=preserve_topology,
        )[0]
        .to_wkb()
        == aliased_simplified.to_wkb()
    )

    world_band_source = gm.box(-180, -85, 180, 85, space=chart)
    world_band = world_band_source.simplify(
        1.0,
        method=method,
        preserve_topology=preserve_topology,
    )
    assert gm.contains(world_band, gm.Point(0, 0, space=chart))
    assert gm.contains(world_band, gm.Point(179, 0, space=chart))
    assert not gm.contains(world_band, gm.Point(0, 86, space=chart))
    assert (
        gm
        .GeometryArray([world_band_source])
        .simplify(
            1.0,
            method=method,
            preserve_topology=preserve_topology,
        )[0]
        .to_wkb()
        == world_band.to_wkb()
    )

    for crs in (None, 3857):
        cartesian = gm.LineString(
            [(0, 0), (1, 0.1), (2, 0), (3, 0.1), (4, 0)], space=gm.Space(crs=crs)
        )
        expected = gm.LineString([(0, 0), (4, 0)], space=gm.Space(crs=crs))
        simplified = cartesian.simplify(
            1.0,
            method=method,
            preserve_topology=preserve_topology,
        )
        assert simplified.to_wkb() == expected.to_wkb()
        assert (
            gm
            .GeometryArray([cartesian])
            .simplify(
                1.0,
                method=method,
                preserve_topology=preserve_topology,
            )[0]
            .to_wkb()
            == expected.to_wkb()
        )


def test_simplify_vw_packed_lines_matches_per_row() -> None:
    """Packed Lines take the columnar VW lane when topology is off."""
    space = gm.Space(crs=4326)
    lines = gm.GeometryArray(
        [
            gm.LineString([(0, 0), (1, 0.1), (2, 0), (3, 0.1), (4, 0)], space=space),
            gm.LineString([(0, 0), (2, 0.2), (4, 0)], space=space),
        ],
    )
    packed = lines.simplify(1.0, method='vw', preserve_topology=False)
    scalar = gm.GeometryArray(
        [geom.simplify(1.0, method='vw', preserve_topology=False) for geom in lines],
        space=gm.Space(crs=4326),
    )
    assert packed.to_wkt() == scalar.to_wkt()
    assert packed.to_arrow().type.extension_name == 'geoarrow.linestring'


def _aba_zm_line() -> gm.LineString:
    return gm.LineString(
        [(0.0, 0.0), (1.0, 0.0), (0.0, 0.0)],
        z=[1.0, 2.0, 9.0],
        m=[10.0, 20.0, 90.0],
    )


def _assert_aba_endpoints(geom: gm.Geometry) -> None:
    assert geom.coordinate_axes == 'XYZM'
    assert list(geom.coords) == [
        (0.0, 0.0, 1.0, 10.0),
        (0.0, 0.0, 9.0, 90.0),
    ]
    assert list(geom.coords.z) == [1.0, 9.0]
    assert list(geom.coords.m) == [10.0, 90.0]


def test_simplify_vw_keeps_repeated_xy_endpoint_ordinates_without_safe_collapse() -> (
    None
):
    """Raw VW keeps endpoint ordinates; guarded VW must not collapse A-B-A."""
    line = _aba_zm_line()
    raw = line.simplify(1.0, method='vw', preserve_topology=False)
    _assert_aba_endpoints(raw)
    safe = line.simplify(1.0, method='vw')
    assert list(safe.coords) == list(line.coords)

    packed = gm.GeometryArray([line, line])
    assert packed.to_arrow().type.extension_name == 'geoarrow.linestring'
    packed_out = packed.simplify(1.0, method='vw', preserve_topology=False)
    assert packed_out.to_arrow().type.extension_name == 'geoarrow.linestring'
    for row in packed_out:
        _assert_aba_endpoints(row)

    nullable = gm.GeometryArray([None, line])
    nullable_out = nullable.simplify(1.0, method='vw', preserve_topology=False)
    assert nullable_out[0] is None
    _assert_aba_endpoints(nullable_out[1])
    assert nullable_out.is_missing.tolist() == [True, False]


def test_buffer_side_builds_one_sided_strips() -> None:
    line = gm.LineString([(0, 0), (2, 0)])
    left = line.buffer(1.0, side='left')
    right = line.buffer(1.0, side='right')
    assert gm.equals(left, line.reverse().buffer(1.0, side='right'))
    assert gm.equals(right, line.reverse().buffer(1.0, side='left'))
    assert left.bounds == (0.0, 0.0, 2.0, 1.0)
    assert right.bounds == (0.0, -1.0, 2.0, 0.0)
    assert abs(left.area - 2.0) < 1e-12
    assert abs(right.area - 2.0) < 1e-12
    both_bounds = line.buffer(1.0).bounds
    assert both_bounds is not None and both_bounds[1] < -0.99
    bend = gm.LineString([(0, 0), (1, 0), (1, 1), (0, 1)])
    strip = bend.buffer(0.3, side='left')
    assert strip.geometry_type == 'Polygon'
    assert strip.is_valid
    array = gm.GeometryArray([line.with_space(gm.Space(crs=32634))])
    assert gm.equals(
        array.buffer(1.0, side='left')[0],
        left.with_space(
            left.space.__replace__(
                crs=32634,
            )
        ),
    )
    assert gm.equals(cast('gm.Geometry', line.buffer(1.0, side='right')), right)
    geodesic = gm.LineString([(13.0, 52.0), (13.01, 52.0)], space=gm.Space(crs=4326))
    sided = geodesic.buffer(100.0, side='left')
    assert sided.geometry_type == 'Polygon'
    assert 60000 < sided.area < 80000
    zigzag = gm.LineString([(0, 0), (2, 2), (0, 2), (2, 0)])
    swept = zigzag.buffer(0.2, side='left')
    assert swept.is_valid and (not swept.is_empty)
    assert 0.566 < swept.area <= zigzag.length * 0.2
    square = gm.LineString([(0, 0), (1, 0), (1, 1), (0, 1), (0, 0)])
    assert abs(square.buffer(0.2, side='left').area - 0.64) < 1e-06
    target = 0.2 * (1.0 - math.cos(math.pi / 32.0))
    rounded_area = square.buffer(0.2, side='right').area
    # Three quarter-circle joins survive the flat coincident closure ends.
    assert 0.8 + 3 * math.pi * (0.2 - target) ** 2 / 4 <= rounded_area
    assert rounded_area <= 0.8 + 3 * math.pi * 0.2**2 / 4
    assert abs(square.buffer(0.2, side='right', join_style='miter').area - 0.92) < 1e-12
    spike = gm.LineString([(0, 0), (2, 0), (0.001, 1e-06), (2, 2e-06)])
    for side in ('left', 'right'):
        strip2 = spike.buffer(0.2, side=side)
        spike_bounds = strip2.bounds
        assert spike_bounds is not None
        assert spike_bounds[0] > -1.5 and spike_bounds[2] < 3.5
        assert strip2.area < 2.0
    with pytest.raises(TypeError, match='lineal'):
        gm.box(0, 0, 1, 1).buffer(1.0, side='left')
    with pytest.raises(gm.GeometryError, match='non-negative'):
        line.buffer(-1.0, side='right')


@pytest.mark.parametrize('model', ['planar', 'chart'])
@pytest.mark.parametrize('side', ['left', 'right'])
@pytest.mark.parametrize('metric', [None, gm.Sphere(6_371_000.0)])
def test_geographic_sided_buffer_rejects_negative_distance(model, side, metric):
    space = gm.Space(crs=4326, model=model)
    line = gm.LineString([(13.0, 52.0), (13.01, 52.0)], space=space)

    assert not line.buffer(100.0, side=side, metric=metric).is_empty
    with pytest.raises(gm.GeometryError, match='non-negative'):
        line.buffer(-100.0, side=side, metric=metric)

    rows = gm.GeometryArray([None, line, line], space=space)[[2, 0, 1]]
    with pytest.raises(gm.GeometryError, match='non-negative'):
        rows.buffer([100.0, 100.0, -100.0], side=side, metric=metric)


@pytest.mark.parametrize(
    ('x', 'y'),
    [(math.nan, 1.0), (math.inf, 1.0), (1.0, -math.inf)],
    ids=['nan-x', 'infinite-x', 'infinite-y'],
)
def test_offset_and_sided_buffer_do_not_reconnect_nonfinite_records(x, y):
    coordinates = np.array([(0.0, 0.0), (x, y), (2.0, 0.0)])
    source = gm.LineString(coordinates)

    np.testing.assert_array_equal(
        np.asarray(source.offset_curve(0).coords), coordinates
    )
    with pytest.raises(gm.InvalidGeometryError):
        source.offset_curve(1, mode='raw')
    with pytest.raises(gm.InvalidGeometryError):
        source.offset_curve(1, mode='clean')
    with pytest.raises(gm.InvalidGeometryError):
        source.buffer(1, side='left')
    with pytest.raises(gm.InvalidGeometryError):
        source.buffer(1, side='right')
    np.testing.assert_array_equal(np.asarray(source.coords), coordinates)


def test_clean_offset_uses_whole_collection_visibility_and_preserves_members():
    lower = gm.LineString([(0, 0), (4, 0)])
    upper = gm.LineString([(0, 0.5), (4, 0.5)])
    source = gm.GeometryCollection([lower, gm.GeometryCollection([upper])])
    raw = source.offset_curve(1, mode='raw', join_style='miter', tolerance=0.01)
    clean = source.offset_curve(1, join_style='miter', tolerance=0.01)

    assert gm.equals(raw[0], gm.LineString([(0, 1), (4, 1)]))
    assert clean[0].is_empty
    assert isinstance(clean[1], gm.GeometryCollection)
    assert gm.equals(clean[1][0], gm.LineString([(0, 1.5), (4, 1.5)]))
    independent = gm.GeometryArray([lower, upper, None]).offset_curve(
        1, join_style='miter', tolerance=0.01
    )
    assert gm.equals(independent[0], raw[0])
    assert gm.equals(independent[1], clean[1][0])
    assert independent[2] is None


@pytest.mark.parametrize('reverse', [False, True], ids=['forward', 'reverse'])
def test_raw_offset_dimensional_collapse_carries_real_corner_records(
    reverse: bool,
) -> None:
    source = gm.LineString(
        [(0, 0), (2, 0), (2, 2)],
        z=[2, 5, 14],
        m=[11, 11, 11],
    )
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        -2 if reverse else 2, mode='raw', join_style='miter', tolerance=100
    )

    assert isinstance(result, gm.Point)
    assert tuple(result.coords[0]) == (0.0, 2.0, 7.0, 11.0)


def test_areal_erosion_expands_holes_and_discards_line_only_collapse():
    source = gm.Polygon(
        [(-4, -4), (4, -4), (4, 4), (-4, 4)],
        holes=[[(-1, -1), (1, -1), (1, 1), (-1, 1)]],
    )
    eroded = source.buffer(-1, tolerance=0.001)

    assert gm.covers(eroded, gm.Point(2.5, 0))
    assert not gm.covers(eroded, gm.Point(1.5, 0))
    assert not gm.covers(eroded, gm.Point(0, 0))
    collapsed = gm.box(0, 0, 4, 2).buffer(-1, tolerance=0.001)
    assert isinstance(collapsed, gm.Polygon)
    assert collapsed.is_empty


def _circle_center_radius(circle):
    """Recover the (cx, cy, radius) of a bounding-circle Polygon from its
    64-gon vertices (centroid + maximum polygon-vertex distance). The polygon
    is circumscribed, so this is intentionally larger than the exact radius
    exposed by ``minimum_bounding_circle().radius``.
    """
    verts = list(circle.coords)[:-1]
    cx = sum((x for x, _ in verts)) / len(verts)
    cy = sum((y for _, y in verts)) / len(verts)
    radius = max((math.hypot(x - cx, y - cy) for x, y in verts))
    return (cx, cy, radius)


def test_minimum_bounding_circle_is_smallest_enclosing() -> None:
    circle = gm.box(0, 0, 2, 2).minimum_bounding_circle().to_geometry()
    assert circle.geometry_type == 'Polygon'
    cx, cy, radius = _circle_center_radius(circle)
    assert (round(cx, 9), round(cy, 9)) == (1.0, 1.0)
    assert gm.box(0, 0, 2, 2).minimum_bounding_circle().radius == pytest.approx(
        math.sqrt(2)
    )
    assert math.sqrt(2) <= radius <= math.sqrt(2) * 1.005
    points = gm.MultiPoint([(0, 0), (5, 1), (2, 4), (1, 1), (3, 3)])
    cx, cy, radius = _circle_center_radius(
        points.minimum_bounding_circle().to_geometry()
    )
    for x, y in [(0, 0), (5, 1), (2, 4), (1, 1), (3, 3)]:
        assert math.hypot(x - cx, y - cy) <= radius * (1 + 1e-09)
    assert (
        gm.Point(3, 4).minimum_bounding_circle().to_geometry().to_wkt() == 'POINT (3 4)'
    )
    assert (
        gm
        .from_wkt('MULTIPOINT ((1 1), (1 1))')
        .minimum_bounding_circle()
        .to_geometry()
        .to_wkt()
        == 'POINT (1 1)'
    )
    assert (
        gm.LineString([]).minimum_bounding_circle().to_geometry().to_wkt()
        == 'POLYGON EMPTY'
    )
    _, _, r_col = _circle_center_radius(
        gm.LineString([(0, 0), (1, 0), (4, 0)]).minimum_bounding_circle().to_geometry()
    )
    assert 2.0 <= r_col <= 2.0 * 1.005
    assert gm.LineString([
        (0, 0),
        (1, 0),
        (4, 0),
    ]).minimum_bounding_circle().radius == pytest.approx(2.0)
    assert math.isnan(gm.LineString([]).minimum_bounding_circle().radius)
    shapely = pytest.importorskip('shapely')
    array = gm.GeometryArray([points.with_space(gm.Space(crs=3857))])
    assert array.minimum_bounding_circle().to_geometry().crs == gm.CRS('EPSG:3857')
    assert array.minimum_bounding_circle().to_geometry()[0].geometry_type == 'Polygon'
    np.testing.assert_allclose(
        array.minimum_bounding_circle().radius,
        [points.minimum_bounding_circle().radius],
    )
    free = cast('gm.Geometry', points.minimum_bounding_circle().to_geometry())
    assert free.area == pytest.approx(
        shapely.minimum_bounding_circle(shapely.from_wkt(points.to_wkt())).area,
        rel=0.02,
    )
    lifted = gm.Point(0, 0, z=1)
    assert lifted.minimum_bounding_circle().to_geometry().to_wkt() == 'POINT Z (0 0 1)'
    _, _, r_huge = _circle_center_radius(
        gm
        .MultiPoint([(1e155, 0), (0, 1e155), (-1e155, 0)])
        .minimum_bounding_circle()
        .to_geometry()
    )
    assert 1e155 <= r_huge <= 1e155 * 1.005


def test_physical_minimum_bounding_circle_uses_an_independent_endpoint_oracle() -> None:
    from pyproj import Geod

    space = gm.Space(crs=4326, model='planar')
    points = gm.MultiPoint([(0.0, 0.0), (0.0, 1.0)], space=space)
    meridian = gm.LineString([(0.0, 0.0), (0.0, 1.0)], space=space)
    geod = Geod(ellps='WGS84')
    expected_diameter = geod.inv(0.0, 0.0, 0.0, 1.0)[2]

    tolerance = 0.01
    circle = points.minimum_bounding_circle(tolerance=tolerance)
    line_circle = meridian.minimum_bounding_circle(tolerance=tolerance)
    center = circle.center

    for radius in (circle.radius, line_circle.radius):
        assert radius == pytest.approx(expected_diameter / 2.0, rel=0.0, abs=tolerance)
    distances = []
    for latitude in (0.0, 1.0):
        distance = geod.inv(center.x, center.y, 0.0, latitude)[2]
        distances.append(distance)
        assert distance <= circle.radius + 1e-7  # Binary64 inverse roundoff.
    assert max(distances) == pytest.approx(circle.radius, rel=0.0, abs=tolerance)

    cartesian = points.minimum_bounding_circle(metric='cartesian')
    assert cartesian.radius == pytest.approx(0.5)


def test_minimum_bounding_radius_does_not_accept_relative_containment_slack() -> None:
    """A point just outside a diameter must drive the binary64 circle."""
    delta = 2.5e-13
    points = gm.MultiPoint([(-1.0, 0.0), (1.0, 0.0), (0.0, 1.0 + delta)])

    # The exact triangle circumcenter has y =
    # ((1 + delta)**2 - 1) / (2 * (1 + delta)), so its circumradius is
    # sqrt(1 + y**2), which rounds to 1.0. Outward publication can use its
    # next binary64 neighbour. A relative containment tolerance of 1e-12
    # instead keeps the diameter midpoint and reports radius 1 + delta.
    circle = points.minimum_bounding_circle()
    assert circle.center.y > 0.0
    assert 1.0 <= circle.radius <= math.nextafter(1.0, math.inf)


def test_minimum_bounding_radius_preserves_subnormal_extrema_scale() -> None:
    """Midpoint normalization keeps the radius of signed subnormal points."""
    s = math.ulp(0.0)
    cases = (
        ([(-s, 0.0), (0.0, 0.0), (s, 0.0)], s),
        ([(s, 0.0), (0.0, 0.0), (-s, 0.0)], s),
        ([(-1e-160, 0.0), (0.0, 0.0), (1e-160, 0.0)], 1e-160),
    )
    for coordinates, expected in cases:
        assert gm.MultiPoint(coordinates).minimum_bounding_circle().radius == expected


def test_geographic_concave_hull_preserves_selected_input_vertices_exactly() -> None:
    line = gm.LineString(
        [
            (13.123456789012344, 52.123456789012344),
            (13.123456789012344, 52.123456789012344),
            (13.223456789012342, 52.123456789012344),
            (13.123456789012344, 52.22345678901234),
        ],
        space=gm.Space(crs=4326),
    )
    hull = line.concave_hull(length_threshold=100000.0)
    input_vertices = {
        (13.123456789012344, 52.123456789012344),
        (13.223456789012343, 52.123456789012344),
        (13.123456789012344, 52.22345678901234),
    }
    selected = [(coord[0], coord[1]) for coord in hull.coords]
    assert selected[0] == selected[-1]
    assert set(selected[:-1]) == input_vertices
    assert all(vertex in input_vertices for vertex in selected)


@pytest.mark.parametrize('as_array', [False, True], ids=['scalar', 'array'])
def test_geographic_concave_hull_preserves_selected_zm_provenance(
    as_array: bool,
) -> None:
    space = gm.Space(crs=4326)
    outer = [
        (13.123456789012344, 52.123456789012344, 10.0, 1.0),
        (13.223456789012343, 52.123456789012344, 20.0, 2.0),
        (13.223456789012343, 52.22345678901234, 30.0, 3.0),
        (13.123456789012344, 52.22345678901234, 40.0, 4.0),
    ]
    source = gm.GeometryCollection(
        [gm.Point(x, y, z=z, m=m, space=space) for x, y, z, m in outer]
        + [gm.Point(13.173456789012343, 52.17345678901234, space=space)],
        space=space,
    )
    value = gm.GeometryArray([source], space=space) if as_array else source
    hull = value.concave_hull(length_threshold=100000.0)
    if as_array:
        hull = hull[0]
    coordinates = list(hull.exterior.coords)
    assert hull.coordinate_axes == 'XYZM'
    assert hull.crs == gm.CRS('EPSG:4326')
    assert coordinates[0] == coordinates[-1]
    assert set(coordinates[:-1]) == set(outer)


@pytest.mark.parametrize('vertex_count', [2, 3], ids=['two-selected', 'three-selected'])
def test_geographic_concave_hull_drops_missing_source_ordinates(
    vertex_count: int,
) -> None:
    space = gm.Space(crs=4326)
    points = (
        [gm.Point(13.0, 52.0, z=10.0, space=space), gm.Point(13.1, 52.1, space=space)]
        if vertex_count == 2
        else [
            gm.Point(13.0, 52.0, z=10.0, space=space),
            gm.Point(13.1, 52.0, space=space),
            gm.Point(13.0, 52.1, space=space),
        ]
    )
    source = gm.GeometryCollection(points, space=space)
    hull = source.concave_hull(length_threshold=100000.0)
    assert hull.coordinate_axes == 'XY'


def test_geographic_concave_hull_empty_preserves_polygon_type() -> None:
    empty = gm.GeometryCollection([], space=gm.Space(crs=4326))
    hull = empty.concave_hull()
    assert hull.to_wkt() == 'POLYGON EMPTY'
    assert hull.crs == gm.CRS('EPSG:4326')


def test_concave_hull_covers_line_and_filled_source_in_gathered_rows() -> None:
    line = gm.from_wkt('LINESTRING (0 0, 2 0, 2 2, 0 2, 0 0, 1 0.2)')
    polygon = gm.from_wkt(
        'POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0), (0.2 0.8, 0.4 1, 0.2 1.2, 0.2 0.8))'
    )
    rows = gm.GeometryArray([line, None, polygon])

    hulls = rows[[2, 0, 1]].concave_hull(
        metric='cartesian',
        allow_holes=False,
    )

    assert hulls[0].geometry_type == 'Polygon'
    assert gm.covers(hulls[0], polygon)
    assert hulls[1].geometry_type == 'Polygon'
    assert gm.covers(hulls[1], line)
    assert hulls[2] is None
    permitted = polygon.concave_hull(metric='cartesian', allow_holes=True)
    assert permitted.geometry_type == 'Polygon'
    assert gm.covers(permitted, polygon)


def test_cartesian_concave_hull_keeps_planar_geographic_coordinates_literal() -> None:
    source = gm.MultiPoint(
        [(0.0, 91.0), (1.0, 91.0), (0.5, 92.0)],
        space=gm.Space(crs=4326, model='planar'),
    )

    hull = source.concave_hull(metric='cartesian')

    assert hull.geometry_type == 'Polygon'
    assert gm.covers(hull, source)


def test_envelope_and_mrr_empty_are_typed() -> None:
    for wkt in (
        'POLYGON EMPTY',
        'LINESTRING EMPTY',
        'POINT EMPTY',
        'GEOMETRYCOLLECTION EMPTY',
    ):
        assert gm.from_wkt(wkt).envelope().to_wkt() == 'POLYGON EMPTY'
        assert gm.from_wkt(wkt).minimum_rotated_rectangle().to_wkt() == 'POLYGON EMPTY'
    arr = gm.GeometryArray([gm.from_wkt('POLYGON EMPTY'), gm.box(0, 0, 2, 2)])
    assert arr.envelope()[0].to_wkt() == 'POLYGON EMPTY'
    assert arr.envelope()[1].geometry_type == 'Polygon'
    assert arr.minimum_rotated_rectangle()[0].to_wkt() == 'POLYGON EMPTY'
    empty_point_rows = gm.GeometryArray(
        [gm.from_wkt('POINT EMPTY', crs=4326)], space=gm.Space(crs=4326)
    )
    assert empty_point_rows.minimum_rotated_rectangle()[0].to_wkt() == 'POLYGON EMPTY'
    empty_rows = gm.GeometryArray(
        [
            gm.from_wkt('POINT EMPTY', crs=4326),
            None,
            gm.from_wkt('LINESTRING EMPTY', crs=4326),
        ],
        space=gm.Space(crs=4326),
    )
    gathered = empty_rows[[2, 1, 0]].minimum_rotated_rectangle()
    assert gathered[0].to_wkt() == 'POLYGON EMPTY'
    assert gathered[1] is None
    assert gathered[2].to_wkt() == 'POLYGON EMPTY'


def test_geographic_point_envelope_canonicalizes_packed_and_mixed_rows() -> None:
    chart = gm.Space(crs=4326, model='chart')
    point = gm.Point(450.0, 3.0, space=chart)
    assert point.envelope().to_wkt() == 'POINT (90 3)'
    dense = gm.points([450.0, -270.0], [3.0, 3.0], space=chart)
    assert [shape.to_wkt() for shape in dense.envelope()] == [
        'POINT (90 3)',
        'POINT (90 3)',
    ]
    packed = gm.GeometryArray([point, None, point], space=chart)
    for selected in (packed, packed[[2, 1, 0]], packed[:2]):
        result = selected.envelope()
        assert result[0].to_wkt() == 'POINT (90 3)'
        assert result[1] is None
    mixed = gm.GeometryArray(
        [
            point,
            gm.LineString([(450.0, 3.0), (450.0, 4.0)], space=chart),
        ],
        space=chart,
    )
    assert [shape.to_wkt() for shape in mixed.envelope()] == [
        'POINT (90 3)',
        'LINESTRING (90 3, 90 4)',
    ]


def test_geographic_envelope_preserves_its_authentic_longitude_endpoints() -> None:
    source = gm.LineString(
        [(0.1, 1.0), (0.2, 2.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    expected = [
        [0.1, 1.0],
        [0.2, 1.0],
        [0.2, 2.0],
        [0.1, 2.0],
        [0.1, 1.0],
    ]
    for envelope in (source.envelope(), gm.GeometryArray([source]).envelope()[0]):
        np.testing.assert_array_equal(
            np.asarray(envelope.coords, dtype=np.float64), expected
        )


def test_wrapped_geographic_envelope_uses_the_canonical_seam_vertex() -> None:
    source = gm.LineString(
        [(170.0, -10.0), (-170.0, 10.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    np.testing.assert_array_equal(
        np.asarray(source.envelope().coords, dtype=np.float64),
        [
            [170.0, -10.0],
            [-180.0, -10.0],
            [-170.0, -10.0],
            [-170.0, 10.0],
            [-180.0, 10.0],
            [170.0, 10.0],
            [170.0, -10.0],
        ],
    )


def test_full_longitude_envelope_uses_canonical_quarter_turn_vertices() -> None:
    source = gm.LineString(
        [(0.0, -10.0), (90.0, -5.0), (180.0, 0.0), (270.0, 5.0), (360.0, 10.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    expected = [
        [-180.0, -10.0],
        [-90.0, -10.0],
        [0.0, -10.0],
        [90.0, -10.0],
        [-180.0, -10.0],
        [-180.0, 10.0],
        [90.0, 10.0],
        [0.0, 10.0],
        [-90.0, 10.0],
        [-180.0, 10.0],
        [-180.0, -10.0],
    ]
    for envelope in (source.envelope(), gm.GeometryArray([source]).envelope()[0]):
        np.testing.assert_array_equal(
            np.asarray(envelope.coords, dtype=np.float64), expected
        )


def test_simplify_collapse_drops_degenerate_rings_not_invalid() -> None:
    sliver = 'POLYGON ((0 0, 4 0, 4 0.01, 0 0))'
    for method in ('dp', 'vw'):
        out = gm.from_wkt(sliver).simplify(1.0, method=method, preserve_topology=False)
        assert out.to_wkt() == 'POLYGON EMPTY', method
        assert out.is_valid, method
    holed = 'POLYGON ((0 0, 8 0, 8 8, 0 8, 0 0), (1 1, 7 1, 7 1.001, 1 1))'
    cleaned = gm.from_wkt(holed).simplify(1.0, preserve_topology=False)
    assert cleaned.is_valid
    assert cleaned.area == pytest.approx(64)
    assert gm.from_wkt(sliver).simplify(1.0, preserve_topology=True).is_valid
    chunky = 'POLYGON ((0 0, 10 0, 10 10, 5 5, 0 10, 0 0))'
    simple = gm.from_wkt(chunky).simplify(0.5, preserve_topology=False)
    assert simple.geometry_type == 'Polygon' and simple.is_valid
    for tol in (0.001, 0.1, 1.0, 5.0, 100.0):
        result = gm.from_wkt(sliver).simplify(tol, preserve_topology=False)
        assert result.is_valid, tol


def test_subdivide_bounds_complexity_and_covers_input() -> None:
    ring = gm.Polygon(
        [
            (
                1e-4 * math.cos(index * math.tau / 256),
                1e-4 * math.sin(index * math.tau / 256),
            )
            for index in range(256)
        ],
        space=gm.Space(crs=4326),
    )
    parts = ring.subdivide(max_vertices=64)
    assert len(parts) > 1
    assert all(len(cast('gm.Polygon', part).exterior.coords) <= 64 for part in parts)
    assert parts.crs == gm.CRS('EPSG:4326')
    union = gm.union_all(parts)
    assert abs(union.area - ring.area) <= 1e-06 * ring.area
    assert len(gm.box(0, 0, 1, 1).subdivide()) == 1
    array = gm.GeometryArray([ring, gm.box(0, 0, 1, 1, space=gm.Space(crs=4326))])
    # Array subdivide is per-row Groups: one group of parts per input geometry.
    groups = array.subdivide(max_vertices=64)
    assert isinstance(groups, gm.ListArray) and len(groups) == 2
    assert len(groups[0]) == len(parts)
    assert len(groups[1]) == 1
    assert len(ring.subdivide(max_vertices=64)) == len(parts)
    dense = gm.Point(0, 0).buffer(
        10, tolerance=10 * (1.0 - math.cos(math.pi / (4.0 * 128)))
    )
    tight = dense.subdivide(max_vertices=16)
    assert max(len(part.coords) for part in tight) <= 16
    assert abs(sum(part.area for part in tight) - dense.area) <= 1e-06 * dense.area
    skewed = gm.LineString(
        [(1000000000.0, 0.0)] + [(i * 1e-09, float(i % 2)) for i in range(8)]
    )
    parts2 = skewed.subdivide(max_vertices=8)
    assert len(parts2) <= 8
    assert all(len(part.coords) <= 8 for part in parts2)
    with pytest.raises(gm.GeometryError, match='max_vertices must be >= 8'):
        ring.subdivide(max_vertices=4)


def test_subdivide_parts_preserves_coordinate_epoch() -> None:
    polygon = gm.box(0, 0, 10, 10, space=gm.Space(crs=3857)).with_space(
        gm.box(0, 0, 10, 10, space=gm.Space(crs=3857)).space.__replace__(epoch=2020.0)
    )
    parts = polygon.subdivide(max_vertices=8)
    assert parts.epoch == 2020.0
    assert all(part.epoch == 2020.0 for part in parts)


def test_subdivide_shared_seam_allows_rounded_exterior_crossings() -> None:
    parent = gm.Polygon([
        (0, 0),
        (3, 1),
        (3, 2),
        (2, 2),
        (1, 2),
        (0, 2),
        (-1, 2),
        (-1, 1),
        (-1, 0),
    ])
    children = parent.subdivide(max_vertices=8)
    assert len(children) == 2
    left, right = children
    seam = gm.LineString([(0.5, 0.16666666666666666), (0.5, 2)])
    assert gm.equals(gm.intersection(left, right), seam)
    assert gm.relate(left, right).startswith('F')
    union = gm.union_all(children)
    assert union.is_valid
    assert isinstance(union, gm.Polygon)
    assert len(union.interiors) == 0
    # The exact crossing ordinate 1/6 is not representable in binary64.
    assert not gm.equals(union, parent)


def test_subdivide_disconnected_parent_can_have_an_empty_seam() -> None:
    parent = gm.from_wkt(
        'MULTIPOLYGON (((0 0,1 0,2 0,2 1,2 2,1 2,0 2,0 1,0 0)),'
        '((10 0,11 0,12 0,12 1,12 2,11 2,10 2,10 1,10 0)))'
    )
    children = parent.subdivide(max_vertices=8)
    left_box, right_box = gm.box(0, 0, 2, 2), gm.box(10, 0, 12, 2)
    left = [child for child in children if gm.covers(left_box, child)]
    right = [child for child in children if gm.covers(right_box, child)]
    assert left and right and len(left) + len(right) == len(children)
    assert all(len(child.coords) <= 8 for child in children)
    left_union, right_union = gm.union_all(left), gm.union_all(right)
    assert gm.intersection(left_union, right_union).is_empty
    assert gm.relate(left_union, right_union).startswith('F')
    assert gm.equals(left_union, left_box)
    assert gm.equals(right_union, right_box)
    assert sum(child.area for child in children) == pytest.approx(parent.area)
    union = gm.union_all(children)
    assert union.is_valid
    assert isinstance(union, gm.MultiPolygon)
    assert len(union) == 2
    assert all(len(polygon.interiors) == 0 for polygon in union)
    assert gm.equals(union, parent)


def test_dissolve_unions_per_group_in_first_occurrence_order() -> None:
    array = gm.GeometryArray([
        gm.box(0, 0, 1, 1),
        gm.box(1, 0, 2, 1),
        gm.box(5, 5, 6, 6),
        gm.box(0.5, 0.5, 1.5, 1.5),
    ])
    result = array.dissolve(by=['a', 'a', 'b', 'a'])
    assert isinstance(result, tuple)
    geometries, groups = result
    assert groups == ['a', 'b']
    assert geometries[0].geometry_type == 'Polygon'
    assert abs(geometries[0].area - 2.5) < 1e-09
    assert gm.equals(geometries[1], gm.box(5, 5, 6, 6))
    tagged = gm.GeometryArray(
        [gm.box(0, 0, 1, 1, space=gm.Space(crs=4326))], space=gm.Space(crs=4326)
    )
    assert tagged.dissolve(by=[0])[0].crs == gm.CRS('EPSG:4326')
    _, keyed_groups = array.dissolve(by=[(2, 1), 0, (2, 1), 0])
    assert keyed_groups == [(2, 1), 0]
    with pytest.raises(gm.GeometryError, match='one key per geometry'):
        array.dissolve(by=['a', 'a'])

    dissolved = gm.union_all(array)
    assert isinstance(dissolved, gm.Geometry)
    assert dissolved.area == pytest.approx(3.5)


def test_dissolve_preserves_hashable_and_unhashable_key_grouping_order() -> None:
    class UnhashableAlias:
        __hash__ = None  # type: ignore[assignment]

        def __init__(self, value: str) -> None:
            self.value = value

        def __eq__(self, other: object) -> bool:
            if isinstance(other, UnhashableAlias):
                return self.value == other.value
            return other == self.value

    first_b = UnhashableAlias('b')
    array = gm.GeometryArray([gm.box(i, 0, i + 1, 1) for i in range(6)])
    geometries, groups = array.dissolve(
        by=['a', UnhashableAlias('a'), first_b, 'b', ('tuple'), ('tuple')]
    )

    assert groups[0] == 'a'
    assert groups[1] is first_b
    assert groups[1] == 'b'
    assert groups[2] == ('tuple')
    np.testing.assert_allclose([geom.area for geom in geometries], [2.0, 2.0, 2.0])

    class BrokenEquality:
        __hash__ = None

        def __eq__(self, other: object) -> bool:
            raise RuntimeError('group comparison failed')

    with pytest.raises(RuntimeError, match='group comparison failed'):
        array[:2].dissolve(by=[BrokenEquality(), BrokenEquality()])


def test_dissolve_nullable_rows_skip_keys_without_hashing_them() -> None:
    class BrokenHash:
        def __hash__(self) -> int:
            raise RuntimeError('missing key was hashed')

    array = gm.GeometryArray([
        gm.box(0, 0, 1, 1),
        None,
        gm.box(1, 0, 2, 1),
        gm.box(4, 0, 5, 1),
    ])
    first_key = ('first',)
    geometries, groups = array.dissolve(by=[first_key, BrokenHash(), first_key, 'last'])
    assert groups[0] is first_key
    assert groups[1] == 'last'
    assert len(geometries) == len(groups) == 2
    assert gm.equals(geometries[0], gm.box(0, 0, 2, 1))
    assert gm.equals(geometries[1], gm.box(4, 0, 5, 1))


def test_dissolve_all_missing_rows_produces_no_groups() -> None:
    array = gm.GeometryArray([None, None])
    geometries, groups = array.dissolve(by=[0, 1])
    assert len(geometries) == 0
    assert groups == []


def test_swap_xy_exchanges_axes_and_keeps_zm() -> None:
    assert gm.Point(52.0, 21.0).swap_xy().to_wkt() == 'POINT (21 52)'
    swapped = gm.LineString([(1, 2), (3, 4)], z=[9, 8], m=[1, 2]).swap_xy()
    assert swapped.to_wkt() == 'LINESTRING ZM (2 1 9 1, 4 3 8 2)'
    array = gm.points([1.0, 2.0], [3.0, 4.0], space=gm.Space(crs=3857)).swap_xy()
    assert array.crs == gm.CRS('EPSG:3857')
    assert (array[0].x, array[0].y) == (3.0, 1.0)
    assert gm.equals(array.swap_xy()[1], gm.Point(2.0, 4.0, space=gm.Space(crs=3857)))
    assert gm.box(0, 1, 2, 3).swap_xy().bounds == (1.0, 0.0, 3.0, 2.0)
    assert gm.from_wkt('POINT EMPTY').swap_xy().is_empty


def test_snap_to_grid_snaps_dedups_and_collapses() -> None:
    line = gm.LineString(
        [(0.2, 0.1), (0.4, 0.3), (1.3, 0.9)], z=[1, 2, 3], m=[10, 20, 30]
    )
    assert line.snap_to_grid(1).to_wkt() == 'LINESTRING ZM (0 0 1 10, 1 1 3 30)'
    assert len(line.quantize(0).coords) == 3
    assert gm.equals(gm.Point(0.5, -0.5).snap_to_grid(1), gm.Point(1, -1))
    assert gm.equals(
        gm.Point(0.7, 0.7).snap_to_grid(1, origin=(0.5, 0.5)), gm.Point(0.5, 0.5)
    )
    assert gm.equals(gm.Point(1.4, 1.4).snap_to_grid((1.0, 0.5)), gm.Point(1, 1.5))
    assert gm.equals(
        gm.Point(1.4, 1.4).snap_to_grid(iter([1.0, 0.5]), origin=[0, 0]),
        gm.Point(1, 1.5),
    )
    assert gm.LineString([(0.1, 0.1), (0.2, 0.2)]).snap_to_grid(1).is_empty
    assert gm.box(0.1, 0.1, 0.4, 0.4).snap_to_grid(1).to_wkt() == 'POLYGON EMPTY'
    multi = gm.from_wkt('MULTILINESTRING ((0.1 0.1, 0.2 0.2), (0 0, 3.4 0.1))')
    assert multi.snap_to_grid(1).to_wkt() == 'MULTILINESTRING (EMPTY, (0 0, 3 0))'
    collection = gm.from_wkt(
        'GEOMETRYCOLLECTION (POINT (1.2 1.2), LINESTRING (0.1 0.1, 0.2 0.2))'
    )
    assert collection.snap_to_grid(1).to_wkt() == 'GEOMETRYCOLLECTION (POINT (1 1))'
    snapped_box = gm.box(0.1, 0.1, 0.9, 1.9).snap_to_grid(1)
    assert snapped_box.is_valid
    assert snapped_box.area == 2.0
    assert gm.equals(gm.Point(0.2, 0.1).snap_to_grid(1), gm.Point(0, 0))
    array = gm.GeometryArray([
        gm.Point(0.2, 0.1, space=gm.Space(crs=4326))
    ]).snap_to_grid(1)
    assert array.crs == gm.CRS('EPSG:4326')
    assert gm.equals(array[0], gm.Point(0, 0, space=gm.Space(crs=4326)))
    with pytest.raises(gm.GeometryError, match='positive finite'):
        gm.Point(0, 0).snap_to_grid(0)
    with pytest.raises(gm.GeometryError, match='positive finite'):
        gm.Point(0, 0).snap_to_grid((1.0, -2.0))
    with pytest.raises(gm.GeometryError, match='got 3 values'):
        gm.Point(0, 0).snap_to_grid((1.0, 1.0, 1.0))
    with pytest.raises(TypeError, match='positive number or an'):
        gm.Point(0, 0).snap_to_grid(cast('Any', 'nope'))
    with pytest.raises(gm.GeometryError, match='origin must be finite'):
        gm.Point(0, 0).snap_to_grid(1, origin=(float('nan'), 0.0))
    with pytest.raises(TypeError, match='origin must be a finite'):
        gm.Point(0, 0).snap_to_grid(1, origin=cast('Any', 7))
    assert gm.Point(1e308, 0).snap_to_grid(1e-308).x == 1e308
    assert gm.Point(1e308, 0).snap_to_grid(1, origin=(-1e308, 0)).x == 1e308


def test_snap_to_grid_grid_size_keyword_is_shared_by_scalar_and_array() -> None:
    point = gm.Point(0.6, 0.4)
    assert point.snap_to_grid(grid_size=1).to_wkt() == 'POINT (1 0)'

    points = gm.GeometryArray([point, gm.Point(1.4, 1.6)])
    assert points.snap_to_grid(grid_size=1).to_wkt() == [
        'POINT (1 0)',
        'POINT (1 2)',
    ]

    with pytest.raises(TypeError):
        point.snap_to_grid(size=1)
    with pytest.raises(TypeError):
        points.snap_to_grid(size=1)


@pytest.mark.parametrize('repair', [False, True])
def test_snap_to_grid_shifted_ties_preserve_nullable_point_fields(
    repair: bool,
) -> None:
    point = gm.Point(1.25, -2.5, z=7.0, m=9.0)
    packed = gm.GeometryArray([point])
    points = gm.GeometryArray([None, point])

    snapped = point.snap_to_grid(iter((1.0, 2.0)), origin=(0.75, -1.5), repair=repair)
    packed_result = packed.snap_to_grid((1.0, 2.0), origin=(0.75, -1.5), repair=repair)
    results = points.snap_to_grid(iter((1.0, 2.0)), origin=(0.75, -1.5), repair=repair)

    assert snapped.coords.to_nested() == [1.75, -3.5, 7.0, 9.0]
    assert packed_result[0].coords.to_nested() == snapped.coords.to_nested()
    assert results[0] is None
    assert results[1].coords.to_nested() == snapped.coords.to_nested()


@pytest.mark.parametrize('argument', ['grid_size', 'origin'])
def test_snap_to_grid_preserves_an_iterable_provider_error(argument: str) -> None:
    failure = TypeError('grid pair producer failed after the first ordinate')

    def pair():
        yield 1.0
        raise failure

    point = gm.Point(0, 0)
    for value in (point, gm.GeometryArray([None, point])):
        kwargs: dict[str, Any] = {'grid_size': 1.0, argument: pair()}
        with pytest.raises(TypeError) as captured:
            value.snap_to_grid(**kwargs)
        assert captured.value is failure


@pytest.mark.parametrize('repair', [False, True])
def test_snap_to_grid_recovers_a_finite_site_after_affine_overflow(
    repair: bool,
) -> None:
    x = float.fromhex('0x1.fffffffffffffp+1023')
    spacing = float.fromhex('0x1.ffffffffffffcp+1022')
    origin = float.fromhex('-0x1.ffffffffffff6p+1022')
    # Both x - origin and the unscaled 3 * spacing overflow, but the exact
    # lattice site origin + 3 * spacing is x itself.
    point = gm.Point(x, 0)
    assert point.snap_to_grid((spacing, 1), origin=(origin, 0), repair=repair).x == x
    points = gm.GeometryArray([None, point]).snap_to_grid(
        (spacing, 1), origin=(origin, 0), repair=repair
    )
    assert points[0] is None
    assert points[1].x == x


@pytest.mark.parametrize('repair', [False, True])
def test_snap_to_grid_reports_the_same_grid_error_for_packed_points(
    repair: bool,
) -> None:
    maximum = float.fromhex('0x1.fffffffffffffp+1023')
    point = gm.Point(maximum, 0)
    for geometry in (point, gm.GeometryArray([None, point])):
        with pytest.raises(gm.GeometryError, match='nearest grid slot') as error:
            geometry.snap_to_grid(
                (maximum, 1), origin=(maximum * 0.5, 0), repair=repair
            )
        assert error.type is gm.GeometryError


def test_snap_to_grid_cleans_packed_lines_and_preserves_missing_rows() -> None:
    collapsed = gm.LineString([(0.1, 0.1), (0.2, 0.2)])
    surviving = gm.LineString([(0.1, 0.1), (0.2, 0.2), (1.2, 1.2)])
    lines = gm.GeometryArray([collapsed, None, surviving]).snap_to_grid(1)
    assert lines[0].is_empty
    assert lines[1] is None
    assert lines[2].coords.to_nested() == [(0.0, 0.0), (1.0, 1.0)]


def test_snap_to_grid_repairs_a_pinched_shell_and_hole_from_original_edges() -> None:
    # The crossing of the two rounded flanks moves one cell per linework
    # pass. Both lobes fit when the long edge visits the tip's return cell.
    ring = [(1.3, -0.2), (-63, 14), (0.4, 0.2), (-47, 21), (10, 20)]
    shell = gm.Polygon(ring)
    hole = gm.Polygon([(-100, -100), (100, -100), (100, 100), (-100, 100)], [ring])
    assert shell.is_valid and hole.is_valid
    assert not shell.snap_to_grid(1).is_valid and not hole.snap_to_grid(1).is_valid

    fixed = shell.snap_to_grid(1, repair=True)
    assert isinstance(fixed, gm.MultiPolygon) and fixed.is_valid
    assert sorted(part.area for part in fixed) == [7, 585]
    assert fixed.snap_to_grid(1) == fixed

    rows = gm.GeometryArray([None, hole]).snap_to_grid(1, repair=True)
    assert rows[0] is None
    repaired = rows[1]
    assert isinstance(repaired, gm.Polygon) and repaired.is_valid
    assert len(repaired.interiors) == 2 and repaired.area == 40_000 - fixed.area
    assert repaired.snap_to_grid(1) == repaired


def test_snap_to_grid_repairs_an_inward_spike_without_adding_an_island() -> None:
    outer = [(-100, -100), (100, -100), (100, 100), (-100, 100)]
    ring = [
        (1.3, -0.2),
        (-63, 14),
        (0.4, 0.2),
        (-47, 21),
        (-80, 21),
        (-80, -10),
        (10, -10),
    ]
    polygon = gm.Polygon(outer, [ring])
    assert polygon.is_valid and not polygon.snap_to_grid(1).is_valid
    fixed = polygon.snap_to_grid(1, repair=True)
    expected = gm.Polygon(
        outer, [[(1, 0), (0, 0), (-47, 21), (-80, 21), (-80, -10), (10, -10)]]
    )
    assert (
        isinstance(fixed, gm.Polygon) and fixed.is_valid and gm.equals(fixed, expected)
    )


def test_snap_to_grid_separates_two_disjoint_pinches_together() -> None:
    outer = [(-100, -100), (100, -100), (100, 100), (-100, 100)]
    spike = [(1.3, -0.2), (-63, 14), (0.4, 0.2), (-47, 21), (10, 20)]
    polygon = gm.Polygon(outer, [spike, [(x, y + 40) for x, y in spike]])
    assert polygon.is_valid and not polygon.snap_to_grid(1).is_valid
    fixed = polygon.snap_to_grid(1, repair=True)
    assert isinstance(fixed, gm.Polygon) and fixed.is_valid
    assert len(fixed.interiors) == 4 and fixed.area == 40_000 - 2 * (585 + 7)
    assert fixed.snap_to_grid(1) == fixed


def test_snap_to_grid_drops_a_collapsed_packed_polygon() -> None:
    polygons = gm.GeometryArray([gm.box(0.1, 0.1, 0.4, 0.4), gm.box(2, 2, 3, 3)])
    snapped = polygons.snap_to_grid(1)
    assert snapped[0].is_empty
    assert snapped[1].bounds == (2.0, 2.0, 3.0, 3.0)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('collinear', [False, True])
@pytest.mark.parametrize('reversed_storage', [False, True])
def test_repaired_grid_collapse_preserves_complementary_backgrounds(
    model: Any, collinear: bool, reversed_storage: bool
) -> None:
    space = gm.Space(crs=4326, model=model)
    ring = (
        [(0, 0), (2, 0), (1, 0.1)]
        if collinear
        else [(0.1, 0.1), (0.2, 0.1), (0.2, 0.2)]
    )
    island = gm.Polygon(ring, space=space)
    complement = gm.Polygon(ring[::-1], space=space)
    surface = island.area + complement.area
    assert island.is_valid and complement.is_valid
    assert 0 < island.area < complement.area
    if reversed_storage:
        island, complement = island.reverse(), complement.reverse()
    vanished = island.snap_to_grid(1, repair=True)
    full = complement.snap_to_grid(1, repair=True)
    assert isinstance(vanished, gm.Polygon) and vanished.is_empty
    assert isinstance(full, gm.Polygon) and full.is_valid and not full.is_empty
    assert full.space == space and full.area == pytest.approx(surface)
    assert full.coords.to_nested() == []
    assert full.snap_to_grid(1, repair=True).area == full.area
    if collinear:
        raw = island.snap_to_grid(1)
        assert not raw.is_empty and not raw.is_valid


def test_repaired_grid_uses_the_automatic_exterior_for_a_spherical_tie() -> None:
    space = gm.Space(crs=4326, model='spherical')
    ring = [(45, 0), (45, 60), (225, 60), (225, 0), (225, -60), (45, -60), (45, 0)]
    occupied = gm.Polygon(ring, space=space)
    background = gm.Polygon(ring[::-1], space=space)
    assert gm.equals(occupied, gm.LineString(ring, space=space).build_area())
    assert occupied.snap_to_grid((720, 180), repair=True).is_empty
    full = background.reverse().snap_to_grid((720, 180), repair=True)
    assert full.is_valid and full.area == pytest.approx(occupied.area + background.area)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_repaired_grid_drops_polygon_remnants_but_keeps_original_line_fields(
    model: Any,
) -> None:
    space = gm.Space(crs=4326, model=model)
    collapsed = gm.Polygon([(0, 0), (1, 0), (2, 0)], space=space)
    line = gm.LineString([(0, 2), (2, 2)], z=[7, 11], m=[4, 8], space=space)
    geometry = gm.GeometryCollection([collapsed, line], space=space)
    array = gm.GeometryArray([None, geometry]).snap_to_grid(1, repair=True)
    assert array[0] is None
    assert array[1].is_valid and array[1].space == space
    assert isinstance(array[1], gm.GeometryCollection)
    parts = list(array[1])
    assert len(parts) == 1
    assert parts[0].coords.to_nested() == [(0.0, 2.0, 7.0, 4.0), (2.0, 2.0, 11.0, 8.0)]
    if model == 'spherical':
        assert isinstance(collapsed.make_valid(), gm.LineString)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_repaired_grid_keeps_surviving_exclusion_after_large_shell_collapses(
    model: Any,
) -> None:
    space = gm.Space(crs=4326, model=model)
    shell = [(0.1, 0.1), (0.1, 0.2), (0.2, 0.2)]
    hole = [(2, 2), (2, 3), (3, 3), (3, 2)]
    polygon = gm.Polygon(shell, [hole], space=space)
    assert polygon.is_valid
    result = polygon.snap_to_grid(1, repair=True)
    assert gm.equals(result, gm.Polygon(hole, space=space))
    assert result.is_valid


def test_repaired_grid_does_not_infer_background_from_a_reconstructed_ring() -> None:
    ring = [(0, 0), (1, 0), (0, 1), (1, -2), (0, 0)]
    space = gm.Space(crs=4326, model='spherical')
    bowtie = gm.Polygon(ring, space=space)
    rounded = bowtie.snap_to_grid(1)
    assert not rounded.is_valid
    repaired = rounded.make_valid()
    assert repaired.is_valid and isinstance(repaired, gm.MultiPolygon)
    # One valid lobe is bounded by an off-grid crossing near (0, 0).
    # Re-quantization erases that new ring, which has no original side binding.
    assert any(part.snap_to_grid(1).is_empty for part in repaired)
    with pytest.raises(
        gm.InvalidGeometryError, match='could not establish a valid grid-aligned result'
    ):
        bowtie.snap_to_grid(1, repair=True)

    # A planar repair does not need a geographic background to drop the lobe.
    planar = gm.Polygon(ring).snap_to_grid(1, repair=True)
    assert planar.is_valid and planar.area == pytest.approx(0.5)


def test_repaired_grid_publishes_chart_regions_with_selected_sides() -> None:
    space = gm.Space(crs=4326, model='chart')
    bowtie = gm.Polygon([(0, 0), (2, 2), (0, 2), (2, 0)], space=space)
    assert not bowtie.snap_to_grid(1).is_valid
    result = bowtie.snap_to_grid(1, repair=True)
    south = gm.Polygon([(0, 0), (2, 0), (1, 1)], space=space)
    north = gm.Polygon([(0, 2), (1, 1), (2, 2)], space=space)
    assert result.space == space and result.is_valid
    assert result.area == pytest.approx(south.area + north.area)
    assert gm.covers(result, gm.Point(1, 0.25, space=space))
    assert not gm.covers(result, gm.Point(0.1, 1, space=space))


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_repaired_grid_keeps_a_valid_shell_and_uncollapsed_hole(model: Any) -> None:
    space = gm.Space(crs=4326, model=model)
    shell = [(0, 0), (8, 0), (8, 8), (0, 8)]
    kept = [(2, 2), (2, 4), (4, 4), (4, 2)]
    collapsed = [(6.1, 6.1), (6.1, 6.2), (6.2, 6.2)]
    expected = gm.Polygon(shell, [kept], space=space)
    ordinary = expected.snap_to_grid(1, repair=True)
    assert (
        ordinary.is_valid and ordinary.coords.to_nested() == expected.coords.to_nested()
    )
    polygon = gm.Polygon(shell, [kept, collapsed], space=space)
    assert polygon.is_valid
    result = polygon.snap_to_grid(1, repair=True)
    assert result.is_valid and result.coords.to_nested() == expected.coords.to_nested()


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_repaired_grid_does_not_hide_out_of_domain_latitude_in_a_collapse(
    model: Any,
) -> None:
    space = gm.Space(crs=4326, model=model)
    line = gm.LineString([(0, 80), (0.2, 81)], space=space)
    assert line.snap_to_grid((1, 100)).is_empty
    with pytest.raises(gm.GeometryError, match='latitude'):
        line.snap_to_grid((1, 100), repair=True)


def test_sample_points_is_deterministic_and_area_weighted() -> None:
    box = gm.box(0, 0, 1, 1, space=gm.Space(crs=3857))
    first = box.sample_points(100, seed=7)
    again = box.sample_points(100, seed=7)
    assert first.crs == gm.CRS('EPSG:3857')
    assert len(first) == 100
    assert [(p.x, p.y) for p in first] == [(p.x, p.y) for p in again]
    assert all(gm.within(p, box) for p in first)
    assert [(p.x, p.y) for p in box.sample_points(100, seed=8)] != [
        (p.x, p.y) for p in first
    ]
    parts = gm.from_wkt(
        'MULTIPOLYGON (((0 0, 1 0, 1 1, 0 1, 0 0)), ((2 0, 5 0, 5 3, 2 3, 2 0)))'
    )
    big = gm.box(2, 0, 5, 3)
    inside_big = sum(gm.within(p, big) for p in parts.sample_points(200, seed=1))
    assert 160 <= inside_big <= 199
    donut = gm.from_wkt(
        'POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 3 1, 3 3, 1 3, 1 1))'
    )
    hole = gm.box(1, 1, 3, 3)
    samples = donut.sample_points(300, seed=3)
    assert all(gm.within(p, donut) for p in samples)
    assert not any(gm.within(p, hole) for p in samples)
    assert len(box.sample_points(0, seed=1)) == 0
    for empty in ('POLYGON EMPTY', 'POINT EMPTY', 'GEOMETRYCOLLECTION EMPTY'):
        assert len(gm.from_wkt(empty).sample_points(3, seed=1)) == 0
    line = gm.LineString([(0, 0), (10, 0), (10, 5)])
    on_line = line.sample_points(50, seed=4)
    assert len(on_line) == 50
    assert all(gm.distance(line, p) < 1e-09 for p in on_line)
    assert [(p.x, p.y) for p in on_line] == [
        (p.x, p.y) for p in line.sample_points(50, seed=4)
    ]
    first_leg = sum(p.x < 10 or (p.x == 10 and p.y == 0) for p in on_line)
    assert 25 <= first_leg <= 45
    multi = gm.from_wkt('MULTIPOINT ((0 0), (1 1), (2 2))')
    atoms = {(p.x, p.y) for p in multi.sample_points(60, seed=5)}
    assert atoms == {(0.0, 0.0), (1.0, 1.0), (2.0, 2.0)}
    assert [(p.x, p.y) for p in gm.Point(7, 8).sample_points(3, seed=1)] == [
        (7.0, 8.0)
    ] * 3
    # Degenerate area-zero triangle (closed, ≥4 verts) samples its boundary.
    sliver = gm.from_wkt('POLYGON ((0 0, 2 0, 1 0, 0 0))')
    boundary_samples = sliver.sample_points(10, seed=6)
    assert all(0 <= p.x <= 2 and p.y == 0 for p in boundary_samples)
    titan = gm.box(0, 0, 1e155, 1e155)
    assert all(gm.covers(titan, p) for p in titan.sample_points(5, seed=1))
    long_line = gm.LineString([(0, 0), (1e308, 0)])
    assert all(p.y == 0 for p in long_line.sample_points(4, seed=2))
    rows = gm.GeometryArray([gm.box(0, 0, 1, 1), gm.box(0, 0, 1, 1)])
    per_row = rows.sample_points(5, seed=7)
    assert isinstance(per_row, gm.ListArray)
    assert [(p.x, p.y) for p in per_row[0]] != [(p.x, p.y) for p in per_row[1]]
    assert [(p.x, p.y) for p in rows.sample_points(5, seed=7)[0]] == [
        (p.x, p.y) for p in per_row[0]
    ]
    varied = rows.sample_points([2, 3], seed=[11, 12])
    assert [len(group) for group in varied] == [2, 3]
    assert [(p.x, p.y) for p in varied[0]] == [
        (p.x, p.y) for p in rows[0].sample_points(2, seed=11)
    ]
    assert [(p.x, p.y) for p in varied[1]] == [
        (p.x, p.y) for p in rows[1].sample_points(3, seed=12)
    ]
    assert len(gm.box(0, 0, 1, 1).sample_points(9, seed=2)) == 9


def test_sample_points_geographic_lines_use_retained_support_and_keep_row_seeds() -> (
    None
):
    chart = gm.Space(crs=4326, model='chart')
    line = gm.LineString([(170.0, 0.0), (-170.0, 0.0)], space=chart)
    samples = line.sample_points(8, seed=1)
    coordinates = [(point.x, point.y) for point in samples]

    assert len(coordinates) == 8
    assert all(not (-170.0 < x < 170.0) and y == 0.0 for x, y in coordinates)
    assert coordinates[0] == pytest.approx((-171.12871538270292, 0.0), abs=1.0e-12)
    assert (
        len(
            gm.LineString([(0.0, 100.0), (1.0, 101.0)], space=chart).sample_points(
                0, seed=1
            )
        )
        == 0
    )

    rows = gm.GeometryArray([line, line], space=chart)
    groups = rows.sample_points(5, seed=7)
    assert [(point.x, point.y) for point in groups[0]] == [
        (point.x, point.y) for point in line.sample_points(5, seed=7)
    ]
    varied = rows.sample_points([2, 3], seed=[11, 12])
    for index, (count, seed) in enumerate(((2, 11), (3, 12))):
        assert [(point.x, point.y) for point in varied[index]] == [
            (point.x, point.y) for point in rows[index].sample_points(count, seed=seed)
        ]
    gathered = rows[[1, 0, 1]]
    gathered_groups = gathered.sample_points(3, seed=13)
    assert [(point.x, point.y) for point in gathered_groups[0]] == [
        (point.x, point.y) for point in gathered[0].sample_points(3, seed=13)
    ]
    assert [(point.x, point.y) for point in gathered_groups[0]] != [
        (point.x, point.y) for point in gathered_groups[2]
    ]
    nullable = gm.GeometryArray([line, None, line], space=chart)
    nullable_groups = nullable.sample_points([2, 1, 3], seed=[11, 99, 12])
    assert [None if group is None else len(group) for group in nullable_groups] == [
        2,
        None,
        3,
    ]
    for index, (count, seed) in ((0, (2, 11)), (2, (3, 12))):
        assert [(point.x, point.y) for point in nullable_groups[index]] == [
            (point.x, point.y) for point in line.sample_points(count, seed=seed)
        ]


def test_sample_points_geographic_segment_weights_use_retained_lengths() -> None:
    mixed = gm.from_wkt(
        'MULTILINESTRING ((170 0, -170 0), (0 0, 100 0))',
        crs=4326,
        model='chart',
    )

    point = mixed.sample_points(1, seed=0)[0]

    # The first splitmix selection draw is 0.652448..., between the corrected
    # 1:5 boundary (1/6) and the raw-chord boundary (340/440). The retained
    # weights therefore select the ordinary 100-degree segment; the following
    # placement draw is 0.701212....
    assert (point.x, point.y) == pytest.approx((70.12121095215252, 0.0), abs=1.0e-12)


def test_sample_points_geographic_period_aliases_have_zero_extent() -> None:
    circle = gm.LineString(
        [(0.0, 0.0), (360.0, 0.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    circle_points = circle.sample_points(16, seed=3)
    assert len(circle_points) == 16
    assert all(point.x in {0.0, 360.0} and point.y == 0.0 for point in circle_points)

    for coordinates, aliases in (
        ([(-180.0, 0.0), (180.0, 0.0)], {-180.0, 180.0}),
        ([(0.0, 0.0), (720.0, 0.0)], {0.0, 720.0}),
    ):
        line = gm.LineString(coordinates, space=gm.Space(crs=4326, model='chart'))
        points = line.sample_points(16, seed=3)
        assert all(point.x in aliases and point.y == 0.0 for point in points)


def test_spherical_box_tolerance_accepts_only_meter_units() -> None:
    space = gm.Space(crs=4326, model='spherical')
    for construct in (gm.box, gm.boxes):
        with pytest.raises(ValueError, match="unit must be 'meters' or None"):
            construct(0, 0, 2, 1, space=space, tolerance=1000.0, unit='planar')

    explicit = gm.box(0, 0, 2, 1, space=space, tolerance=1000.0, unit='meters')
    implicit = gm.box(0, 0, 2, 1, space=space, tolerance=1000.0)
    assert gm.equals(explicit, implicit)


def test_sample_points_geographic_area_keeps_overlap_multiplicity() -> None:
    crossing = gm.Polygon(
        [(170, 0), (-170, 0), (-170, 10), (170, 10)],
        space=gm.Space(crs=4326, model='chart'),
    )
    ordinary = gm.box(0, 0, 20, 10, space=gm.Space(crs=4326, model='chart'))
    overlapping_members = gm.MultiPolygon(
        [crossing, crossing, ordinary], space=gm.Space(crs=4326, model='chart')
    )

    point = overlapping_members.sample_points(1, seed=0)[0]

    # The first split member contributes 200 square degrees, the duplicate
    # contributes another 200, and the ordinary member contributes 200. Seed
    # zero selects the duplicate crossing support only when member multiplicity
    # remains in the weighted sample space.
    assert abs(point.x) > 170.0
    assert 0.0 <= point.y <= 10.0


def test_sample_points_geographic_areas_use_split_seam_and_pole_support() -> None:
    shell = [(160, -20), (-160, -20), (-160, 20), (160, 20)]
    hole = [(170, -5), (180, -5), (-170, -5), (-170, 5), (180, 5), (170, 5)]
    chart = gm.Space(crs=4326, model='chart')
    donut = gm.Polygon(shell, holes=[list(reversed(hole))], space=chart)
    hole_geometry = gm.Polygon(hole, space=chart)
    donut_points = donut.sample_points(64, seed=9)
    assert all(gm.within(point, donut) for point in donut_points)
    assert not any(gm.within(point, hole_geometry) for point in donut_points)

    band = gm.Polygon(
        [
            (-180, -30),
            (-90, -30),
            (0, -30),
            (90, -30),
            (180, -30),
            (180, 30),
            (90, 30),
            (0, 30),
            (-90, 30),
            (-180, 30),
        ],
        space=chart,
    )
    band_points = band.sample_points(32, seed=12)
    assert all(
        -180.0 <= point.x <= 180.0 and -30.0 <= point.y <= 30.0 for point in band_points
    )
    assert all(gm.within(point, band) for point in band_points)

    def latitude_ring(latitude: int) -> list[tuple[int, int]]:
        return [(longitude, latitude) for longitude in (0, 60, 120, 180, 240, 300)]

    annulus = gm.Polygon(
        latitude_ring(70),
        holes=[list(reversed(latitude_ring(80)))],
        space=chart,
    )
    annulus_points = annulus.sample_points(32, seed=13)
    assert all(gm.within(point, annulus) for point in annulus_points)


def test_sample_points_raw_compatible_geographic_support_keeps_base_bits() -> None:
    geographic = (
        gm.LineString(
            [(190.0, 10.0), (200.0, 20.0)],
            space=gm.Space(crs=4326, model='planar'),
        ),
        gm.Polygon(
            [(190, 10), (200, 10), (200, 20), (190, 20)],
            space=gm.Space(crs=4326, model='planar'),
        ),
    )
    planar = (
        gm.LineString([(190.0, 10.0), (200.0, 20.0)]),
        gm.Polygon([(190, 10), (200, 10), (200, 20), (190, 20)]),
    )
    for geographic_shape, planar_shape in zip(geographic, planar, strict=True):
        geographic_samples = geographic_shape.sample_points(
            7, seed=19, metric='cartesian'
        )
        planar_samples = planar_shape.sample_points(7, seed=19)
        assert [(point.x.hex(), point.y.hex()) for point in geographic_samples] == [
            (point.x.hex(), point.y.hex()) for point in planar_samples
        ]


def test_sample_points_error_gates() -> None:
    box = gm.box(0, 0, 1, 1)
    with pytest.raises(gm.GeometryError, match='count must be >= 0'):
        box.sample_points(-1, seed=1)
    assert len(box.sample_points(5)) == 5
    with pytest.raises(TypeError, match='count must be an integer'):
        box.sample_points(cast('Any', 2.5), seed=1)
    rows = gm.GeometryArray([gm.box(0, 0, 1, 1), gm.from_wkt('POLYGON EMPTY')])
    with pytest.raises(gm.GeometryError, match='length-2'):
        rows.sample_points([1], seed=1)
    # An empty ROW degrades to an empty group — one bad row never fails the
    # batch. The scalar surface (asserted above) still raises.
    assert [len(group) for group in rows.sample_points(3, seed=1)] == [3, 0]


def test_generated_points_and_linework_keep_their_ordinate_contracts() -> None:
    box_z = gm.from_wkt('POLYGON Z ((0 0 9, 1 0 9, 1 1 9, 0 1 9, 0 0 9))')
    assert all(
        point.coordinate_axes == 'XY' for point in box_z.sample_points(3, seed=1)
    )
    assert len(gm.box(0, 0, 1, 1).sample_points(3, seed=1)) == 3
    z_lines = gm.from_wkt(
        'MULTILINESTRING Z ((0 0 5, 1 0 5), (1 0 5, 1 1 5), (1 1 5, 0 0 5))'
    )
    carried = z_lines.polygonize()
    assert len(carried) == 1
    assert carried[0].coordinate_axes == 'XYZ'
    assert carried[0].force_2d().coordinate_axes == 'XY'
    z_with_dangle = gm.from_wkt(
        'MULTILINESTRING Z ((0 0 5, 1 0 5), (1 0 5, 1 1 5), (1 1 5, 0 0 5), (2 2 5, 3 3 5))'
    )
    polygons, _cuts, dangles, _invalid = gm.polygonize_all(
        [z_with_dangle], diagnostics=True
    )
    assert polygons[0].coordinate_axes == 'XYZ'
    assert dangles[0] and all(d.coordinate_axes == 'XYZ' for d in dangles[0])
    bowtie_z = gm.from_wkt('POLYGON Z ((0 0 1, 2 2 5, 2 0 3, 0 2 7, 0 0 1))')
    repaired = bowtie_z.make_valid()
    assert repaired.is_valid
    assert repaired.coordinate_axes == 'XYZ'
    crossing = [coord for coord in repaired.coords if coord[:2] == (1.0, 1.0)]
    assert crossing and all(coord[2] == 4.0 for coord in crossing)
    assert repaired.force_2d().coordinate_axes == 'XY'


def test_normalize_is_the_smallest_presentation() -> None:
    """The canonical form is the lexicographically smallest equivalent
    presentation — one comparator (pointwise, then shorter-first), parts
    ascending, lines by smaller direction, closed lines by smallest
    rotation, polygon rings min-vertex-first with RFC 7946 winding.
    This is an ascending representation with counter-clockwise shells.
    """
    cases = [
        ('MULTIPOINT ((2 2), (0 0), (1 1))', 'MULTIPOINT ((0 0), (1 1), (2 2))'),
        (
            'MULTILINESTRING ((3 3, 4 4), (1 1, 0 0))',
            'MULTILINESTRING ((0 0, 1 1), (3 3, 4 4))',
        ),
        (
            'MULTIPOINT ((3 0), EMPTY, (1 0), EMPTY, (2 0))',
            'MULTIPOINT ((1 0), EMPTY, (2 0), EMPTY, (3 0))',
        ),
        (
            'MULTILINESTRING ((3 0, 4 0), EMPTY, (1 0, 2 0), EMPTY)',
            'MULTILINESTRING ((1 0, 2 0), EMPTY, (3 0, 4 0), EMPTY)',
        ),
        (
            'MULTIPOLYGON (((3 0, 4 0, 4 1, 3 1, 3 0)), EMPTY, '
            '((1 0, 2 0, 2 1, 1 1, 1 0)), EMPTY)',
            'MULTIPOLYGON (((1 0, 2 0, 2 1, 1 1, 1 0)), EMPTY, '
            '((3 0, 4 0, 4 1, 3 1, 3 0)), EMPTY)',
        ),
        ('LINESTRING (9 9, 0 0)', 'LINESTRING (0 0, 9 9)'),
        ('LINESTRING (5 1, 3 7, 0 0, 5 1)', 'LINESTRING (0 0, 3 7, 5 1, 0 0)'),
        (
            'POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0), (1 1, 1.5 1, 1.5 1.5, 1 1))',
            'POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0), (1 1, 1.5 1.5, 1.5 1, 1 1))',
        ),
        (
            'GEOMETRYCOLLECTION (LINESTRING (0 0, 1 1), POINT (5 5), POINT (1 2))',
            'GEOMETRYCOLLECTION (POINT (1 2), POINT (5 5), LINESTRING (0 0, 1 1))',
        ),
    ]
    for source, canon in cases:
        assert gm.from_wkt(source).normalize().to_wkt() == canon, source
    cycle = [(0, 0), (5, 1), (3, 7), (1, 4)]
    forms = set()
    for start in range(len(cycle)):
        rotated = cycle[start:] + cycle[:start]
        for pts in (rotated, rotated[::-1]):
            normalized = gm.LineString([*pts, pts[0]]).normalize()
            forms.add(normalized.to_wkt())
            assert gm.equals_exact(normalized.normalize(), normalized)
    assert len(forms) == 1
    permutations = itertools.permutations([(0, 0), (2, 1), (1, 2)])
    assert len({gm.MultiPoint(list(p)).normalize().to_wkt() for p in permutations}) == 1
    tricky = gm.from_wkt(
        'POLYGON ((2 0, 0 0, 0 2, 2 2, 2 0), (1 1, 1.5 1.5, 1 1.5, 1 1))'
    )
    assert gm.equals(tricky.normalize(), tricky)


def test_simplify_delta_guard_catches_hole_escape() -> None:
    shell = [(0, 0), (20, 0), (20, 20), (0, 20)]
    hole = [(2, 2), (18, 2), (18, 4), (3, 4), (3, 16), (18, 16), (18, 18), (2, 18)]
    polygon = gm.Polygon(shell, holes=[hole])
    assert polygon.is_valid
    raw = polygon.simplify(12.0, preserve_topology=False)
    assert raw.is_valid and len(raw.interiors) == 0
    safe = polygon.simplify(12.0)
    assert safe.is_valid and len(safe.interiors) == 1


def test_build_area_and_node_surfaces_agree() -> None:
    space = gm.Space(crs=3857)
    square_edges = gm.MultiLineString(
        [[(0, 0), (1, 0)], [(1, 0), (1, 1)], [(1, 1), (0, 1)], [(0, 1), (0, 0)]],
        space=space,
    )
    built = square_edges.build_area()
    top_level = square_edges.build_area()
    array_built = gm.GeometryArray([square_edges]).build_area()[0]
    assert built.geometry_type == 'Polygon'
    assert built.area == pytest.approx(1.0)
    assert built.crs == gm.CRS('EPSG:3857')
    assert top_level.to_wkt() == built.to_wkt()
    assert array_built.to_wkt() == built.to_wkt()
    hole_edges = gm.GeometryCollection(
        [
            gm.LineString([(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)], space=space),
            gm.LineString([(1, 1), (1, 3), (3, 3), (3, 1), (1, 1)], space=space),
        ],
        space=space,
    )
    with_hole = cast('gm.Polygon', hole_edges.build_area())
    assert with_hole.geometry_type == 'Polygon'
    assert len(with_hole.interiors) == 1
    assert with_hole.area == pytest.approx(12.0)
    open_line = gm.LineString([(0, 0), (1, 0)])
    assert open_line.build_area().is_empty
    assert open_line.build_area().geometry_type == 'Polygon'
    crossing = gm.MultiLineString(
        [[(0, 0), (2, 0)], [(1, -1), (1, 1)]], space=gm.Space(crs=3857)
    )
    noded = crossing.node()
    top_noded = crossing.node()
    array_noded = gm.GeometryArray([crossing]).node()[0]
    assert noded.geometry_type == 'MultiLineString'
    assert noded.num_geometries == 4
    assert noded.crs == gm.CRS('EPSG:3857')
    assert any(coord[:2] == (1.0, 0.0) for line in noded.parts for coord in line.coords)
    assert top_noded.to_wkt() == noded.to_wkt()
    assert array_noded.to_wkt() == noded.to_wkt()
    z_crossing = gm.from_wkt(
        'MULTILINESTRING Z ((0 0 5, 2 0 5), (1 -1 5, 1 1 5))', crs=3857
    )
    assert z_crossing.node().coordinate_axes == 'XYZ'


def test_build_area_array_preserves_missing_middle_row() -> None:
    rows = gm.GeometryArray([
        gm.MultiLineString([
            [(0, 0), (2, 0)],
            [(2, 0), (2, 2)],
            [(2, 2), (0, 2)],
            [(0, 2), (0, 0)],
        ]),
        None,
        gm.MultiLineString([
            [(10, 10), (12, 10)],
            [(12, 10), (12, 12)],
            [(12, 12), (10, 12)],
            [(10, 12), (10, 10)],
        ]),
    ])

    built = rows.build_area()

    assert len(built) == 3
    assert built.is_missing.tolist() == [False, True, False]
    assert built.geometry_type == ['Polygon', None, 'Polygon']
    assert built[0].area == pytest.approx(4.0)
    assert built[2].area == pytest.approx(4.0)
    assert gm.covers(built[0], gm.Point(1, 1))
    assert gm.covers(built[2], gm.Point(11, 11))
    assert not gm.covers(built[0], gm.Point(11, 11))
    assert not gm.covers(built[2], gm.Point(1, 1))


def test_build_area_preserves_mixed_member_axes() -> None:
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ('
        'LINESTRING (0 0, 2 0, 2 2, 0 2, 0 0), '
        'LINESTRING Z (10 0 7, 12 0 8, 12 2 9, 10 2 10, 10 0 7))'
    )
    expected_xy = [
        (0.0, 0.0),
        (2.0, 0.0),
        (2.0, 2.0),
        (0.0, 2.0),
        (0.0, 0.0),
    ]
    expected_xyz = [
        (10.0, 0.0, 7.0),
        (12.0, 0.0, 8.0),
        (12.0, 2.0, 9.0),
        (10.0, 2.0, 10.0),
        (10.0, 0.0, 7.0),
    ]
    results = [source.build_area(), gm.GeometryArray([source]).build_area()[0]]
    for result in results:
        assert result.geometry_type == 'GeometryCollection'
        assert result.coordinate_axes == 'XYZ'
        assert result.area == pytest.approx(8.0)
        parts = list(result.parts)
        assert len(parts) == 2
        assert [part.coordinate_axes for part in parts] == ['XY', 'XYZ']
        assert list(parts[0].coords) == expected_xy
        assert list(parts[1].coords) == expected_xyz


def test_build_area_keeps_homogeneous_and_empty_output_shapes() -> None:
    xyz = gm.from_wkt(
        'GEOMETRYCOLLECTION ('
        'LINESTRING Z (0 0 1, 2 0 2, 2 2 3, 0 2 4, 0 0 1), '
        'LINESTRING Z (10 0 11, 12 0 12, 12 2 13, 10 2 14, 10 0 11))'
    )
    homogeneous = xyz.build_area()
    assert homogeneous.geometry_type == 'MultiPolygon'
    assert homogeneous.coordinate_axes == 'XYZ'
    homogeneous_parts = list(homogeneous.parts)
    assert [part.coordinate_axes for part in homogeneous_parts] == ['XYZ', 'XYZ']
    assert list(homogeneous_parts[0].exterior.coords) == [
        (0.0, 0.0, 1.0),
        (2.0, 0.0, 2.0),
        (2.0, 2.0, 3.0),
        (0.0, 2.0, 4.0),
        (0.0, 0.0, 1.0),
    ]
    assert list(homogeneous_parts[1].exterior.coords) == [
        (10.0, 0.0, 11.0),
        (12.0, 0.0, 12.0),
        (12.0, 2.0, 13.0),
        (10.0, 2.0, 14.0),
        (10.0, 0.0, 11.0),
    ]

    singleton = gm.from_wkt('LINESTRING Z (0 0 1, 2 0 2, 2 2 3, 0 2 4, 0 0 1)')
    singleton_result = singleton.build_area()
    assert singleton_result.geometry_type == 'Polygon'
    assert singleton_result.coordinate_axes == 'XYZ'
    assert not singleton_result.is_empty
    assert list(singleton_result.exterior.coords) == [
        (0.0, 0.0, 1.0),
        (2.0, 0.0, 2.0),
        (2.0, 2.0, 3.0),
        (0.0, 2.0, 4.0),
        (0.0, 0.0, 1.0),
    ]

    empty_source = gm.from_wkt('LINESTRING Z (0 0 1, 1 1 2)')
    empty = empty_source.build_area()
    array_empty = gm.GeometryArray([empty_source]).build_area()[0]
    assert empty.geometry_type == 'Polygon'
    assert empty.coordinate_axes == 'XY'
    assert empty.is_empty
    assert array_empty.to_wkt() == empty.to_wkt()
    assert array_empty.geometry_type == 'Polygon'
    assert array_empty.coordinate_axes == 'XY'
    assert array_empty.is_empty


def test_smooth_catmull_and_chaikin_are_deterministic() -> None:
    line = gm.LineString([(float(i), (i % 7) * 0.1) for i in range(32)])
    for method in ('chaikin', 'catmull_rom'):
        for tolerance in (0.1, 0.01, 0.001):
            a = line.smooth(tolerance=tolerance, method=method)
            b = line.smooth(tolerance=tolerance, method=method)
            assert a.to_wkt() == b.to_wkt(), (method, tolerance)
            assert not a.is_empty
    # Closed polygon ring path.
    poly = gm.box(0, 0, 10, 10)
    smoothed = poly.smooth(method='chaikin')
    assert smoothed.geometry_type == 'Polygon'
    assert smoothed.is_valid
