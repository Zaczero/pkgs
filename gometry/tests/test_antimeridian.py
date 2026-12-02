"""Geographic seam, planar conversion and pole-closure contract tests."""

import math
from itertools import pairwise
from typing import cast

import gometry as gm
import numpy as np
import pytest

from tests._support import (
    EAST_DEGREE_SOUTH_LATITUDE_CRS,
    WEST_RADIAN_SOUTH_GRAD_CRS,
    box_in_frame,
    oblique_chart_arclength_fraction,
)

pyproj = pytest.importorskip('pyproj', reason='pyproj is an optional oracle dependency')
Geod = pyproj.Geod


def _wgs84_parallel_length(latitude: float, longitude_span: float) -> float:
    """Ellipsoidal parallel length in metres for a longitude span in degrees."""
    geod = Geod(ellps='WGS84')
    phi = math.radians(latitude)
    eccentricity_squared = geod.f * (2.0 - geod.f)
    radius = (
        geod.a
        * math.cos(phi)
        / math.sqrt(1.0 - eccentricity_squared * math.sin(phi) ** 2)
    )
    return radius * math.radians(longitude_span)


def _wgs84_meridian_length(start: float, end: float) -> float:
    return abs(Geod(ellps='WGS84').inv(0.0, start, 0.0, end)[2])


def test_seam_conversion_requires_an_explicit_target_space() -> None:
    source = gm.LineString(
        [(170, 0), (-170, 0)], space=gm.Space(crs=4326, model='chart')
    )
    assert not hasattr(source, 'split_antimeridian')
    result = source.to_space(gm.Space(crs=4326, model='planar'))
    assert result.space == gm.Space(crs=4326, model='planar')
    assert result.geometry_type == 'MultiLineString'


def test_planar_conversion_with_extreme_angular_units() -> None:
    crs = (
        'GEOGCRS["WGS 84 huge angular units",'
        'DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],'
        'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
        'CS[ellipsoidal,2],'
        'AXIS["Longitude",east,ORDER[1],ANGLEUNIT["huge",1e308]],'
        'AXIS["Latitude",north,ORDER[2],ANGLEUNIT["huge",1e308]]]'
    )
    ordinary = [
        (-1e-308, -1e-308),
        (1e-308, -1e-308),
        (1e-308, 1e-308),
        (-1e-308, 1e-308),
        (-1e-308, -1e-308),
    ]
    shape = gm.Polygon(ordinary, space=gm.Space(crs=crs, model='chart'))
    ordinary_planar = shape.to_space(gm.Space(crs=crs, model='planar'))
    assert gm.equals(ordinary_planar, shape.with_space(ordinary_planar.space))

    source = [
        (3e-308, -1e-308),
        (-3e-308, -1e-308),
        (-3e-308, 1e-308),
        (3e-308, 1e-308),
        (3e-308, -1e-308),
    ]
    actual = gm.Polygon(source, space=gm.Space(crs=crs, model='chart')).to_space(
        gm.Space(crs=crs, model='planar')
    )
    degrees = [(math.degrees(x * 1e308), math.degrees(y * 1e308)) for x, y in source]
    expected = gm.Polygon(degrees, space=gm.Space(crs=4326, model='chart')).to_space(
        gm.Space(crs=4326, model='planar')
    )
    assert len(actual.parts) == len(expected.parts)
    for actual_part, expected_part in zip(actual.parts, expected.parts, strict=True):
        converted = [
            (math.degrees(x * 1e308), math.degrees(y * 1e308))
            for x, y in actual_part.exterior.coords
        ]
        np.testing.assert_allclose(
            converted, list(expected_part.exterior.coords), atol=1e-12
        )
    rows = gm.GeometryArray([
        gm.Polygon(source, space=gm.Space(crs=crs, model='chart'))
    ])
    assert (
        rows.to_space(gm.Space(crs=crs, model='planar'))[0].to_wkt() == actual.to_wkt()
    )


def test_planar_conversion_lines_and_seam_latitudes() -> None:
    line = gm.LineString(
        [(170, -10), (-170, 10)], space=gm.Space(crs=4326, model='chart')
    )
    split = line.to_space(gm.Space(crs=4326, model='planar'))
    planar = gm.Space(crs=4326, model='planar')
    for x, y in ((170, -10), (175, -5), (180, 0), (-180, 0), (-175, 5), (-170, 10)):
        assert gm.covers(split, gm.Point(x, y, space=planar))
    assert not gm.covers(split, gm.Point(0, 0, space=planar))
    assert split.crs == gm.CRS('EPSG:4326')
    multi = gm.from_wkt(
        'MULTILINESTRING ((170 -10, -170 10), (0 0, 1 1))', crs=4326, model='chart'
    ).to_space(gm.Space(crs=4326, model='planar'))
    assert gm.covers(multi, gm.Point(175, -5, space=planar))
    assert gm.covers(multi, gm.Point(-175, 5, space=planar))
    assert gm.covers(multi, gm.Point(0.5, 0.5, space=planar))
    measured = gm.LineString(
        [(170, 0), (-170, 0)],
        z=[10, 20],
        m=[1, 3],
        space=gm.Space(crs=4326, model='chart'),
    ).to_space(gm.Space(crs=4326, model='planar'))
    seam = [
        coordinate
        for part in measured.parts
        for coordinate in part.coords
        if abs(coordinate[0]) == 180.0
    ]
    assert len(seam) == 2
    assert {coordinate[0] for coordinate in seam} == {-180.0, 180.0}
    assert all(coordinate[1:] == (0.0, 15.0, 2.0) for coordinate in seam)
    for line, expected in (
        (
            gm.LineString(
                [(170.0, 10.0), (-150.0, 30.0)],
                z=[10.0, 50.0],
                m=[1.0, 5.0],
                space=gm.Space(crs=4326, model='chart'),
            ),
            (15.0, 20.339021393918856, 2.0339021393918855),
        ),
        (
            gm.LineString(
                [(-150.0, 30.0), (170.0, 10.0)],
                z=[50.0, 10.0],
                m=[5.0, 1.0],
                space=gm.Space(crs=4326, model='chart'),
            ),
            (15.0, 20.339021393918856, 2.0339021393918855),
        ),
    ):
        seam = [
            coordinate[1:]
            for part in line.to_space(gm.Space(crs=4326, model='planar')).parts
            for coordinate in part.coords
            if abs(coordinate[0]) == 180.0
        ]
        assert len(seam) == 2
        for value in seam:
            assert value == pytest.approx(expected, abs=1.0e-7)


@pytest.mark.parametrize(
    ('z', 'm', 'expected'),
    [
        ([0.0, 100.0], None, (50.43879822149836,)),
        (None, [1000.0, 3000.0], (2008.7759644299672,)),
        ([0.0, 100.0], [1000.0, 3000.0], (50.43879822149836, 2008.7759644299672)),
    ],
    ids=['xyz', 'xym', 'xyzm'],
)
def test_planar_conversion_tilted_edge_ordinates_follow_ellipsoidal_arclength(
    z: list[float] | None,
    m: list[float] | None,
    expected: tuple[float, ...],
) -> None:
    line = gm.LineString(
        [(170.0, 0.0), (-170.0, 60.0)],
        z=z,
        m=m,
        space=gm.Space(crs=4326, model='chart'),
    )
    split = line.to_space(gm.Space(crs=4326, model='planar'))
    seam = [
        coordinate[2:]
        for part in split.parts
        for coordinate in part.coords
        if abs(coordinate[0]) == 180.0
    ]

    assert len(seam) == 2
    for value in seam:
        assert value == pytest.approx(expected, abs=2.0e-9)


def test_overlay_quotients_longitude_aliases_without_rewriting_inputs() -> None:
    left = gm.from_wkt(
        'POLYGON ((-10 -10, 10 -10, 10 10, -10 10, -10 -10))', crs=4326, model='chart'
    )
    right = gm.from_wkt(
        'POLYGON ((350 -10, 370 -10, 370 10, 350 10, 350 -10))', crs=4326, model='chart'
    )
    spelling = right.to_wkb()

    outputs = [
        gm.union(left, right),
        gm.union_all([left, right]),
        gm.union_all(gm.GeometryArray([left, right])),
    ]
    for output in outputs:
        assert len(output.parts) == 1
        assert output.parts[0].geometry_type == 'Polygon'
        assert gm.equals(output, left)

    for output in [
        gm.symmetric_difference(left, right),
        gm.symmetric_difference_all([left, right]),
        gm.symmetric_difference_all(gm.GeometryArray([left, right])),
    ]:
        assert output.is_empty
    assert right.to_wkb() == spelling

    seam_union = gm.union(
        gm.box(179.5, -1.0, 180.0, 1.0, space=gm.Space(crs=4326, model='chart')),
        gm.box(-180.0, -1.0, -179.5, 1.0, space=gm.Space(crs=4326, model='chart')),
    )
    assert len(seam_union.parts) == 1
    assert not seam_union.is_empty


def test_planar_conversion_polygons_use_affine_chart_crossings() -> None:
    box = gm.Polygon(
        [(170, 40), (-170, 40), (-170, 50), (170, 50)],
        space=gm.Space(crs=4326, model='chart'),
    )
    parts = box.to_space(gm.Space(crs=4326, model='planar')).parts
    assert [part.geometry_type for part in parts] == ['Polygon', 'Polygon']
    seam_lats = sorted({
        y
        for part in parts
        for x, y in cast('gm.Polygon', part).exterior.coords
        if abs(x) == 180.0
    })
    assert seam_lats == [40.0, 50.0]
    ring = [(-45, 40), (45, 40), (135, 40), (-135, 40)]
    source_cap = gm.Polygon(ring, space=gm.Space(crs=4326, model='chart'))
    capped = source_cap.to_space(gm.Space(crs=4326, model='planar'))
    assert capped.geometry_type == 'Polygon'
    coords = list(cast('gm.Polygon', capped).exterior.coords)
    assert (180.0, 90.0) in coords
    assert (-180.0, 90.0) in coords
    assert gm.contains(
        source_cap, gm.Point(0, 89, space=gm.Space(crs=4326, model='chart'))
    )
    assert gm.contains(
        capped, gm.Point(0, 89.9, space=gm.Space(crs=4326, model='planar'))
    )
    both_geojson = gm.from_geojson(
        '{"type": "Polygon", "coordinates": [[[100, 60], [175, 65], [-175, 65], [-120, 0], [-170, -85], [175, -85], [0, -68], [-90, 0], [-90, 80], [0, 85], [100, 60]]]}'
    )
    assert both_geojson.space.model == 'planar'
    both_source = both_geojson.with_space(gm.Space(crs=both_geojson.crs, model='chart'))
    both = both_source.to_space(gm.Space(crs=both_geojson.crs, model='planar'))
    assert both.is_valid
    assert both.bounds == (-180.0, -90.0, 180.0, 90.0)
    for longitude, latitude, inside in [(0, 89, True), (0, -89, True), (0, 0, False)]:
        assert (
            gm.contains(
                both_source, gm.Point(longitude, latitude, space=both_source.space)
            )
            is inside
        )
        assert (
            gm.contains(both, gm.Point(longitude, latitude, space=both.space)) is inside
        )
    # A ring touching the seam keeps to its side: its seam vertices take that
    # side's spelling and nothing else changes.
    seam_ring = gm.Polygon(
        [(166, 77), (180, 78), (-180, 81), (162, 81)],
        space=gm.Space(crs=4326, model='chart'),
    )
    canonical = seam_ring.to_space(gm.Space(crs=4326, model='planar'))
    assert canonical.bounds == (162.0, 77.0, 180.0, 81.0)
    for latitude in (78, 81):
        assert gm.covers(canonical, gm.Point(180, latitude, space=canonical.space))
    again = canonical.to_space(gm.Space(crs=4326, model='planar'))
    assert gm.equals(again, canonical)
    donut_geojson = gm.from_geojson(
        '{"type": "Polygon", "coordinates": [[[170, 40], [-170, 40], [-170, 60], [170, 60], [170, 40]],[[175, 45], [175, 55], [-175, 55], [-175, 45], [175, 45]]]}',
        crs=4326,
    )
    assert donut_geojson.space.model == 'planar'
    donut_source = donut_geojson.with_space(
        gm.Space(crs=4326, model='chart'), overwrite=True
    )
    donut = donut_source.to_space(gm.Space(crs=4326, model='planar'))
    assert donut.geometry_type == 'MultiPolygon'
    halves = donut.parts
    assert len(halves) == 2
    for point, expected in (
        (gm.Point(172, 57, space=gm.Space(crs=4326, model='chart')), True),
        (gm.Point(-172, 57, space=gm.Space(crs=4326, model='chart')), True),
        (gm.Point(179, 50, space=gm.Space(crs=4326, model='chart')), False),
    ):
        assert gm.contains(donut_source, point) is expected
        assert (
            gm.contains(donut, point.to_space(gm.Space(crs=4326, model='planar')))
            is expected
        )
    assert any(
        gm.contains(part, gm.Point(172, 57, space=gm.Space(crs=4326, model='planar')))
        for part in halves
    )
    assert any(
        gm.contains(part, gm.Point(-172, 57, space=gm.Space(crs=4326, model='planar')))
        for part in halves
    )
    assert not any(
        gm.contains(part, gm.Point(179, 50, space=gm.Space(crs=4326, model='planar')))
        for part in halves
    )
    plain = gm.box(90, 40, 100, 50, space=gm.Space(crs=4326, model='chart'))
    plain_target = gm.Space(crs=4326, model='planar')
    assert gm.equals(plain.to_space(plain_target), plain.with_space(plain_target))
    assert gm.equals(
        gm.Point(1, 2, space=gm.Space(crs=4326, model='chart')).to_space(
            gm.Space(crs=4326, model='planar')
        ),
        gm.Point(1, 2, space=gm.Space(crs=4326, model='planar')),
    )
    line = gm.LineString(
        [(170, -10), (-170, 10)], space=gm.Space(crs=4326, model='chart')
    )
    rows = gm.GeometryArray([
        line,
        gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=4326, model='chart')),
    ])
    split_rows = rows.to_space(gm.Space(crs=4326, model='planar'))
    assert split_rows[0].geometry_type == 'MultiLineString'
    assert split_rows[1].geometry_type == 'LineString'
    assert (
        line.to_space(gm.Space(crs=4326, model='planar')).to_wkt()
        == split_rows[0].to_wkt()
    )


def test_planar_conversion_nullable_gather_keeps_logical_rows() -> None:
    crossing = gm.LineString(
        [(170.0, -10.0), (-170.0, 10.0)], space=gm.Space(crs=4326, model='chart')
    )
    ordinary = gm.LineString(
        [(0.0, 0.0), (1.0, 1.0)], space=gm.Space(crs=4326, model='chart')
    )
    source = gm.GeometryArray([crossing, None, ordinary, crossing])

    target = gm.Space(crs=4326, model='planar')
    gathered = source[[3, 1, 0, 2, 3]].to_space(target)

    expected_crossing = crossing.to_space(target).to_wkt()
    expected_ordinary = ordinary.to_space(target)
    assert gm.equals(expected_ordinary, gm.LineString([(0, 0), (1, 1)], space=target))
    assert gathered.is_missing.tolist() == [False, True, False, False, False]
    assert [
        gathered[index].to_wkt() if gathered[index] is not None else None
        for index in range(len(gathered))
    ] == [
        expected_crossing,
        None,
        expected_crossing,
        expected_ordinary.to_wkt(),
        expected_crossing,
    ]
    assert gathered.crs == gm.CRS('EPSG:4326')


def test_multipolygon_perimeter_cancels_partial_periodic_seam_overlap() -> None:
    geometry = gm.from_wkt(
        'MULTIPOLYGON (((170 -10, 180 -10, 180 10, 170 10, 170 -10)),'
        '((-180 0, -170 0, -170 20, -180 20, -180 0)))',
        crs=4326,
        model='chart',
    )
    assert geometry.is_valid
    west, east = geometry.parts
    shared = gm.distance(
        gm.Point(180, 0, space=gm.Space(crs=4326, model='chart')),
        gm.Point(-180, 10, space=gm.Space(crs=4326, model='chart')),
    )
    expected = west.length + east.length - 2.0 * shared
    assert geometry.length == pytest.approx(expected, abs=1.0e-8)


def test_multipolygon_perimeter_cancels_seam_overlap_with_south_axis() -> None:
    def polygon(points: list[tuple[float, float]]) -> gm.Polygon:
        return gm.Polygon(
            [(x, -y) for x, y in points],
            space=gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='chart'),
        )

    west = polygon([(170, -10), (180, -10), (180, 10), (170, 10), (170, -10)])
    east = polygon([(-180, 0), (-170, 0), (-170, 20), (-180, 20), (-180, 0)])
    geometry = gm.MultiPolygon([west, east])
    shared = gm.distance(
        gm.Point(
            180, 0, space=gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='chart')
        ),
        gm.Point(
            180, -10, space=gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='chart')
        ),
    )

    expected = west.length + east.length - 2.0 * shared
    assert geometry.length == pytest.approx(expected, abs=1.0e-8)


@pytest.mark.parametrize('seam', [180.0, -180.0])
@pytest.mark.parametrize(
    'ring',
    [
        # Reaches the seam along an edge and stays east of it.
        [(170.0, 0.0), ('seam', 0.0), ('seam', 10.0), (170.0, 10.0)],
        # Runs along the seam, then leaves to the west: Fiji's outline.
        [
            (177.0, -16.0),
            ('seam', -15.5),
            ('seam', -19.2),
            (-179.0, -21.0),
            ('seam', -19.8),
            (177.0, -19.0),
        ],
    ],
    ids=['touching', 'transiting'],
)
def test_seam_vertex_spelling_does_not_change_validity(
    ring: list[tuple[float | str, float]], seam: float
) -> None:
    spelled = [(seam if x == 'seam' else x, y) for x, y in ring]
    polygon = gm.Polygon(spelled, space=gm.Space(crs=4326, model='chart'))
    assert polygon.is_valid
    assert gm.union_all([polygon]).is_valid


def _ellipsoidal_point_mean(points):
    """Independent ECEF averaging followed by radial surface projection."""
    longitude, latitude = zip(*points, strict=True)
    forward = pyproj.Transformer.from_crs(4326, 4978, always_xy=True)
    inverse = pyproj.Transformer.from_crs(4978, 4326, always_xy=True)
    x, y, z = np.sum(
        forward.transform(longitude, latitude, np.zeros(len(points))), axis=1
    )
    ellipsoid = pyproj.CRS(4326).ellipsoid
    radius = math.sqrt(
        (x * x + y * y) / ellipsoid.semi_major_metre**2
        + z * z / ellipsoid.semi_minor_metre**2
    )
    longitude, latitude, _ = inverse.transform(x / radius, y / radius, z / radius)
    return longitude, latitude


def _assert_centroid_angles(actual, expected):
    assert math.remainder(actual[0] - expected[0], 360.0) == pytest.approx(
        0.0, abs=1e-9
    )
    assert actual[1] == pytest.approx(expected[1], abs=1e-9)


def _sphere_chart_line_centroid(start, end):
    """Interior arclength quadrature of the affine latitude/longitude curve."""
    longitude, latitude = map(math.radians, start)
    delta_longitude = math.radians(math.remainder(end[0] - start[0], 360.0))
    delta_latitude = math.radians(end[1] - start[1])
    nodes, weights = np.polynomial.legendre.leggauss(32)
    parameter = (nodes + 1.0) / 2.0
    lambdas = longitude + parameter * delta_longitude
    phis = latitude + parameter * delta_latitude
    speed = np.sqrt(delta_latitude**2 + (np.cos(phis) * delta_longitude) ** 2)
    normals = np.array([
        np.cos(phis) * np.cos(lambdas),
        np.cos(phis) * np.sin(lambdas),
        np.sin(phis),
    ])
    x, y, z = np.sum(normals * speed * weights, axis=1)
    return math.degrees(math.atan2(y, x)), math.degrees(math.atan2(z, math.hypot(x, y)))


def test_point_set_centroid_uses_physical_positions_for_shifted_sites() -> None:
    points = gm.MultiPoint(
        [(370.0, 0.0), (380.0, 10.0)], space=gm.Space(crs=4326, model='chart')
    )

    centroid = points.centroid()

    _assert_centroid_angles(
        (centroid.x, centroid.y), _ellipsoidal_point_mean([(10.0, 0.0), (20.0, 10.0)])
    )


def test_offcenter_ordinary_multipoint_centroid_matches_analytic_mean() -> None:
    points = gm.MultiPoint(
        [(100.0, 0.0), (110.0, 10.0)], space=gm.Space(crs=4326, model='chart')
    )

    centroid = points.centroid()

    _assert_centroid_angles(
        (centroid.x, centroid.y), _ellipsoidal_point_mean([(100.0, 0.0), (110.0, 10.0)])
    )


def test_offcenter_ordinary_multipoint_surface_returns_a_source_point() -> None:
    points = gm.MultiPoint(
        [(100.0, 0.0), (110.0, 10.0)], space=gm.Space(crs=4326, model='chart')
    )

    surface_point = points.point_on_surface()

    assert (surface_point.x, surface_point.y) in {(100.0, 0.0), (110.0, 10.0)}


@pytest.mark.parametrize(
    'operation_name',
    ['centroid', 'point_on_surface'],
    ids=['centroid', 'point-on-surface'],
)
def test_late_nan_point_set_error_keeps_source_coordinate_index(
    operation_name: str,
) -> None:
    points = gm.MultiPoint(
        np.array(
            [[10.0, 1.0], [20.0, 2.0], [30.0, 3.0], [40.0, 4.0], [np.nan, 5.0]],
            dtype=np.float64,
        ),
        space=gm.Space(crs=4326, model='chart'),
    )

    with pytest.raises(gm.GeometryError, match='member 4, coordinate 0') as error:
        getattr(points, operation_name)()
    assert 'longitude' in str(error.value)


def test_planar_point_set_hull_and_rectangle_cover_literal_sites() -> None:
    points = gm.MultiPoint(
        [(170.0, 0.0), (-170.0, 0.0), (180.0, 10.0)],
        space=gm.Space(crs=4326, model='planar'),
    )

    hull = points.convex_hull()
    rectangle = points.minimum_rotated_rectangle()
    rows = gm.GeometryArray([points, points])

    assert all(gm.covers(hull, point) for point in points)
    assert all(gm.covers(rectangle, point) for point in points)
    assert all(gm.equals(value, hull) for value in rows.convex_hull())
    assert all(
        gm.equals(value, rectangle) for value in rows.minimum_rotated_rectangle()
    )


def test_planar_point_aliases_remain_distinct_in_hull_and_rectangle() -> None:
    points = gm.from_wkt(
        'MULTIPOINT Z ((10 0 7), (370 0 11))',
        crs=4326,
        model='planar',
    )

    hull = points.convex_hull()
    rectangle = points.minimum_rotated_rectangle()
    rows = gm.GeometryArray([points])

    for result in (
        hull,
        rectangle,
        rows.convex_hull()[0],
        rows.minimum_rotated_rectangle()[0],
    ):
        assert result.geometry_type == 'LineString'
        assert set(result.coords) == {(10.0, 0.0, 7.0), (370.0, 0.0, 11.0)}


def test_point_hull_and_rectangle_preserve_scalar_and_packed_point_records() -> None:
    points = [
        gm.Point(370.0, -0.0, z=7.0, m=11.0, space=gm.Space(crs=4326, model='planar')),
        gm.Point(-170.0, 5.0, z=13.0, m=17.0, space=gm.Space(crs=4326, model='planar')),
    ]
    rows = gm.GeometryArray(points)

    assert points[0].coordinate_axes == 'XYZM'
    assert points[0].convex_hull().to_wkb() == points[0].to_wkb()
    assert points[0].minimum_rotated_rectangle().to_wkb() == points[0].to_wkb()
    assert [value.to_wkb() for value in rows.convex_hull()] == [
        point.to_wkb() for point in points
    ]
    assert [value.to_wkb() for value in rows.minimum_rotated_rectangle()] == [
        point.to_wkb() for point in points
    ]
    gathered = gm.GeometryArray(
        [points[0], None, points[1], points[0]],
        space=gm.Space(crs=4326, model='planar'),
    )[[2, 1, 0]]
    for result in (gathered.convex_hull(), gathered.minimum_rotated_rectangle()):
        assert result[0].to_wkb() == points[1].to_wkb()
        assert result[1] is None
        assert result[2].to_wkb() == points[0].to_wkb()


def test_point_set_surface_keeps_first_source_on_a_chart_distance_tie() -> None:
    points = gm.MultiPoint(
        [(370.0, 0.0), (380.0, 10.0)], space=gm.Space(crs=4326, model='chart')
    )

    representative = points.point_on_surface()

    assert (representative.x, representative.y) == (370.0, 0.0)
    assert representative.coordinate_axes == 'XY'


def test_late_nan_point_set_surface_error_keeps_source_coordinate_index() -> None:
    points = gm.MultiPoint(
        np.array(
            [[10.0, 1.0], [20.0, 2.0], [30.0, 3.0], [40.0, 4.0], [50.0, np.nan]],
            dtype=np.float64,
        ),
        space=gm.Space(crs=4326, model='chart'),
    )

    with pytest.raises(gm.GeometryError, match='member 4, coordinate 0') as error:
        points.point_on_surface()
    assert 'latitude' in str(error.value)


def test_point_only_collection_chart_is_shared_by_scalar_and_array_selection() -> None:
    collection = gm.GeometryCollection(
        [
            gm.MultiPoint([(170.0, 0.0)], space=gm.Space(crs=4326, model='chart')),
            gm.GeometryCollection([
                gm.Point(-170.0, 10.0, space=gm.Space(crs=4326, model='chart'))
            ]),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )

    centroid = collection.centroid()
    representative = collection.point_on_surface()
    rows = gm.GeometryArray([collection])

    _assert_centroid_angles(
        (centroid.x, centroid.y),
        _ellipsoidal_point_mean([(170.0, 0.0), (-170.0, 10.0)]),
    )
    assert (representative.x, representative.y) == (170.0, 0.0)
    assert gm.equals(rows.centroid()[0], centroid)
    assert gm.equals(rows.point_on_surface()[0], representative)


def test_gathered_point_sets_keep_chart_results_and_missing_alignment() -> None:
    source = gm.GeometryArray([
        gm.MultiPoint(
            [(170.0, 0.0), (-170.0, 10.0)], space=gm.Space(crs=4326, model='chart')
        ),
        gm.MultiPoint(
            [(370.0, 0.0), (380.0, 10.0)], space=gm.Space(crs=4326, model='chart')
        ),
        None,
    ])
    gathered = source[[1, 0, 2]]

    centroids = gathered.centroid()
    representatives = gathered.point_on_surface()

    _assert_centroid_angles(
        (centroids[0].x, centroids[0].y),
        _ellipsoidal_point_mean([(10.0, 0.0), (20.0, 10.0)]),
    )
    _assert_centroid_angles(
        (centroids[1].x, centroids[1].y),
        _ellipsoidal_point_mean([(170.0, 0.0), (-170.0, 10.0)]),
    )
    assert centroids[2] is None
    assert (representatives[0].x, representatives[0].y) == (370.0, 0.0)
    assert (representatives[1].x, representatives[1].y) == (170.0, 0.0)
    assert representatives[2] is None


def test_point_only_collection_hulls_and_rectangles_keep_gathered_missing_alignment() -> (
    None
):
    collection = gm.GeometryCollection(
        [
            gm.MultiPoint([(170.0, 0.0)], space=gm.Space(crs=4326, model='chart')),
            gm.GeometryCollection([
                gm.Point(-170.0, 10.0, space=gm.Space(crs=4326, model='chart'))
            ]),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    planar_space = gm.Space(crs=4326, model='planar')
    with pytest.raises(gm.GeometryError):
        collection.convex_hull()
    with pytest.raises(gm.GeometryError):
        collection.minimum_rotated_rectangle()
    planar_collection = collection.to_space(planar_space)
    scalar_hull = planar_collection.convex_hull()
    scalar_rectangle = planar_collection.minimum_rotated_rectangle()
    source = gm.GeometryArray([
        gm.MultiPoint(
            [(170.0, 0.0), (-170.0, 0.0), (180.0, 10.0)],
            space=gm.Space(crs=4326, model='chart'),
        ),
        gm.MultiPoint(
            [(370.0, 0.0), (380.0, 10.0), (375.0, 20.0)],
            space=gm.Space(crs=4326, model='chart'),
        ),
        collection,
        None,
    ])
    planar_source = source.to_space(planar_space)
    gathered = planar_source[[1, 0, 2, 3]]

    hulls = gathered.convex_hull()
    rectangles = gathered.minimum_rotated_rectangle()

    assert gm.equals(hulls[0], planar_source[1].convex_hull())
    assert gm.equals(hulls[1], planar_source[0].convex_hull())
    assert set(hulls[2].coords) == {(170.0, 0.0), (-170.0, 10.0)}
    assert gm.equals(hulls[2], scalar_hull)
    assert hulls[3] is None
    assert gm.equals(rectangles[0], planar_source[1].minimum_rotated_rectangle())
    assert gm.equals(rectangles[1], planar_source[0].minimum_rotated_rectangle())
    assert set(rectangles[2].coords) == {(170.0, 0.0), (-170.0, 10.0)}
    assert gm.equals(rectangles[2], scalar_rectangle)
    assert rectangles[3] is None


def test_centroid_and_point_on_surface_array_match_scalar_antimeridian() -> None:
    poly = gm.Polygon(
        [(170, -5), (-170, -5), (-170, 5), (170, 5)],
        space=gm.Space(crs=4326, epoch=2020.0, model='chart'),
    )
    arr = gm.GeometryArray([poly])
    scalar_centroid = poly.centroid()
    array_centroid = arr.centroid()[0]
    assert gm.equals(scalar_centroid, array_centroid)
    _assert_centroid_angles((scalar_centroid.x, scalar_centroid.y), (-180.0, 0.0))
    scalar_surface = poly.point_on_surface()
    array_surface = arr.point_on_surface()[0]
    assert gm.equals(scalar_surface, array_surface)
    assert gm.covers(poly, scalar_surface)
    assert scalar_surface.coordinate_axes == 'XY'
    assert (scalar_surface.crs, scalar_surface.epoch) == (poly.crs, poly.epoch)
    assert (array_surface.crs, array_surface.epoch) == (poly.crs, poly.epoch)


def test_split_seam_connected_polygon_centroid_matches_unsplit_scalar_and_array() -> (
    None
):
    raw = gm.Polygon(
        [(170, -10), (-170, -10), (-170, 10), (170, 10), (170, -10)],
        space=gm.Space(crs=4326, model='chart'),
    )
    split = raw.to_space(gm.Space(crs=4326, model='planar'))
    wrapped = gm.box(170, -10, -170, 10, space=raw.space)
    planar_wrapped = wrapped.to_space(gm.Space(crs=4326, model='planar'))
    expected = raw.centroid()
    _assert_centroid_angles((expected.x, expected.y), (-180.0, 0.0))

    for geometry in (split, planar_wrapped):
        assert gm.equals(split, geometry)
        centroid = geometry.centroid()
        _assert_centroid_angles((centroid.x, centroid.y), (expected.x, expected.y))
        assert gm.covers(geometry, centroid)
        assert gm.contains(geometry, geometry.point_on_surface())

    rows = gm.GeometryArray([split, planar_wrapped])
    centroids = rows.centroid()
    surfaces = rows.point_on_surface()
    for index, geometry in enumerate((split, planar_wrapped)):
        centroid = centroids[index]
        _assert_centroid_angles((centroid.x, centroid.y), (expected.x, expected.y))
        assert gm.covers(geometry, centroid)
        assert gm.contains(geometry, surfaces[index])


def test_asymmetric_split_polygon_centroid_matches_unsplit() -> None:
    raw = gm.Polygon(
        [(175, -10), (-165, -10), (-165, 10), (175, 10), (175, -10)],
        space=gm.Space(crs=4326, model='chart'),
    )
    split = raw.to_space(gm.Space(crs=4326, model='planar'))
    expected = raw.centroid()
    _assert_centroid_angles((expected.x, expected.y), (-175.0, 0.0))

    centroid = split.centroid()
    _assert_centroid_angles((centroid.x, centroid.y), (expected.x, expected.y))
    assert gm.contains(split, centroid)


def test_split_line_centroid_matches_unsplit_scalar_and_array() -> None:
    raw = gm.LineString(
        [(170, -10), (-170, 10)], space=gm.Space(crs=4326, model='chart')
    )
    split = raw.to_space(gm.Space(crs=4326, model='planar'))
    expected = raw.centroid()
    _assert_centroid_angles((expected.x, expected.y), (-180.0, 0.0))

    centroid = split.centroid()
    _assert_centroid_angles((centroid.x, centroid.y), (expected.x, expected.y))

    array_centroid = gm.GeometryArray([split]).centroid()[0]
    _assert_centroid_angles(
        (array_centroid.x, array_centroid.y), (expected.x, expected.y)
    )


def test_disconnected_parts_at_opposite_seam_spellings_use_physical_mass() -> None:
    space = gm.Space(crs=4326, model='chart')
    east = gm.box(170, -10, 180, -5, space=space)
    west = gm.box(-180, 5, -170, 10, space=space)
    geometry = gm.MultiPolygon([east, west], space=space)

    # Distinct source members retain their mass even when no seam join exists.
    centroid = geometry.centroid()
    _assert_centroid_angles((centroid.x, centroid.y), (-180.0, 0.0))


def test_single_side_seam_touch_preserves_physical_centroid() -> None:
    one_side = gm.Polygon(
        [(170, -10), (180, -10), (180, 10), (170, 10), (170, -10)],
        space=gm.Space(crs=4326, model='chart'),
    )
    split = one_side.to_space(gm.Space(crs=4326, model='planar'))
    assert split.is_valid
    assert gm.equals(split, one_side.with_space(split.space))
    source_centroid = one_side.centroid()
    _assert_centroid_angles((source_centroid.x, source_centroid.y), (175.0, 0.0))
    _assert_centroid_angles((split.centroid().x, split.centroid().y), (175.0, 0.0))


def test_centroid_uses_native_frame_period_for_grad_seam_scalar_and_array() -> None:
    factor = cast('float', gm.CRS(4807).axes[0]['unit_conversion_factor'])
    scale = math.degrees(factor)
    line = gm.LineString(
        [(170.0 / scale, -10.0 / scale), (-170.0 / scale, 10.0 / scale)],
        space=gm.Space(crs=4807, model='chart'),
    )
    centroid = line.centroid()
    array_centroid = gm.GeometryArray([line]).centroid()[0]

    # The native seam is ±200 grads, the same location as ±180 degrees. The
    # half-open canonical representative can differ in sign at the seam.
    assert abs(centroid.x * scale) == pytest.approx(180.0)
    assert centroid.y * scale == pytest.approx(0.0)
    assert centroid.crs == gm.CRS('EPSG:4807')
    assert gm.equals(centroid, array_centroid)
    assert abs(array_centroid.x * scale) == pytest.approx(180.0)


def _epsg_4807_degree_scale() -> float:
    factor = cast('float', gm.CRS(4807).axes[0]['unit_conversion_factor'])
    return math.degrees(factor)


def test_grad_centroid_nonsymmetric_crossing_rewraps_away_from_seam() -> None:
    scale = _epsg_4807_degree_scale()
    degree_line = gm.LineString(
        [(170.0, 0.0), (-160.0, 20.0)], space=gm.Space(crs=4326, model='chart')
    )
    grad_line = gm.LineString(
        [(170.0 / scale, 0.0), (-160.0 / scale, 20.0 / scale)],
        space=gm.Space(crs=4807, model='chart'),
    )

    degree_centroid = degree_line.centroid(metric=gm.Sphere(7.0))
    grad_centroid = grad_line.centroid(metric=gm.Sphere(7.0))
    expected = _sphere_chart_line_centroid((170.0, 0.0), (200.0, 20.0))
    _assert_centroid_angles((degree_centroid.x, degree_centroid.y), expected)
    _assert_centroid_angles(
        (grad_centroid.x * scale, grad_centroid.y * scale), expected
    )
    assert gm.equals(
        grad_centroid, gm.GeometryArray([grad_line]).centroid(metric=gm.Sphere(7.0))[0]
    )


def test_grad_centroid_non_crossing_uses_physical_curve_moments() -> None:
    scale = _epsg_4807_degree_scale()
    ordinary = gm.LineString(
        [(0.0, 0.0), (10.0 / scale, 2.0 / scale)],
        space=gm.Space(crs=4807, model='chart'),
    )
    ordinary_centroid = ordinary.centroid(metric=gm.Sphere(7.0))
    assert ordinary.crosses_antimeridian is False
    _assert_centroid_angles(
        (ordinary_centroid.x * scale, ordinary_centroid.y * scale),
        _sphere_chart_line_centroid((0.0, 0.0), (10.0, 2.0)),
    )


def test_grad_centroid_and_interior_preserve_a_polar_selection() -> None:
    scale = _epsg_4807_degree_scale()
    degree_cap = gm.Polygon(
        [(-45.0, 40.0), (45.0, 40.0), (135.0, 40.0), (-135.0, 40.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    grad_cap = gm.Polygon(
        [
            (-45.0 / scale, 40.0 / scale),
            (45.0 / scale, 40.0 / scale),
            (135.0 / scale, 40.0 / scale),
            (-135.0 / scale, 40.0 / scale),
        ],
        space=gm.Space(crs=4807, model='chart'),
    )
    degree_surface = degree_cap.point_on_surface()
    grad_surface = grad_cap.point_on_surface()
    assert grad_surface.x * scale == pytest.approx(degree_surface.x)
    assert grad_surface.y * scale == pytest.approx(degree_surface.y)
    degree_cap_centroid = degree_cap.centroid()
    grad_cap_centroid = grad_cap.centroid()
    assert degree_cap_centroid.y == pytest.approx(90.0)
    assert grad_cap_centroid.y * scale == pytest.approx(90.0)


def test_packed_bounds_match_scalar_antimeridian_crossing() -> None:
    poly = gm.from_wkt(
        'POLYGON((170 40,-170 40,-170 50,170 50,170 40))', crs=4326, model='chart'
    )
    assert poly.bounds == (170.0, 40.0, -170.0, 50.0)
    arr = gm.GeometryArray([poly])
    assert np.array_equal(arr.bounds, np.array([[170.0, 40.0, -170.0, 50.0]]))
    assert arr.total_bounds == poly.bounds
    plain = gm.box(150.0, 41.0, 160.0, 45.0, space=gm.Space(crs=4326, model='chart'))
    mixed = gm.GeometryArray([poly, plain])
    assert np.array_equal(
        mixed.bounds,
        np.array([
            [170.0, 40.0, -170.0, 50.0],
            [150.0, 41.0, 160.0, 45.0],
        ]),
    )
    assert mixed.total_bounds == (150.0, 40.0, -170.0, 50.0)


def test_crossing_bounds_round_trip_through_box_and_boxes() -> None:
    source = gm.Polygon(
        [(170, 40), (-170, 40), (-170, 50), (170, 50), (170, 40)],
        space=gm.Space(crs=4326, epoch=2020.0, model='chart'),
    )
    bounds = source.bounds
    assert bounds == (170.0, 40.0, -170.0, 50.0)

    scalar = gm.box(*bounds, space=source.space)
    array = gm.boxes(
        [bounds[0]],
        [bounds[1]],
        [bounds[2]],
        [bounds[3]],
        space=source.space,
    )
    assert scalar.bounds == bounds
    assert array[0].bounds == bounds
    assert (scalar.crs, scalar.epoch) == (source.crs, source.epoch)
    assert (array.crs, array.epoch) == (source.crs, source.epoch)
    assert gm.equals(source, scalar)
    assert gm.equals(source, array[0])


def test_seam_only_bounds_use_the_canonical_seam() -> None:
    polygon = gm.Polygon(
        [(-180, -30), (180, -30), (180, 30), (-180, 30), (-180, -30)],
        space=gm.Space(crs='OGC:CRS84', model='chart'),
    )
    expected = (-180.0, -30.0, -180.0, 30.0)
    assert polygon.bounds == expected
    array = gm.GeometryArray([polygon])
    np.testing.assert_array_equal(array.bounds, [expected])
    assert array.total_bounds == expected

    # Both seam spellings denote the same periodic longitude in public bounds.
    assert gm.LineString(
        [(180, 0), (180, 10)], space=gm.Space(crs=4326, model='chart')
    ).bounds == (
        -180.0,
        0.0,
        -180.0,
        10.0,
    )
    assert gm.LineString(
        [(-180, 0), (180, 10)], space=gm.Space(crs=4326, model='chart')
    ).bounds == (
        -180.0,
        0.0,
        -180.0,
        10.0,
    )
    assert gm.LineString(
        [(180, 0), (-170, 10)], space=gm.Space(crs=4326, model='chart')
    ).bounds == (
        -180.0,
        0.0,
        -170.0,
        10.0,
    )

    crossing = gm.from_wkt(
        'POLYGON((170 40,-170 40,-170 50,170 50,170 40))',
        crs=4326,
        model='chart',
    )
    assert crossing.bounds == (170.0, 40.0, -170.0, 50.0)
    assert _pole_ring().bounds == (-180.0, 80.0, 180.0, 90.0)


def test_ordinary_geographic_bounds_preserve_endpoint_bits_through_retagging() -> None:
    endpoint = math.nextafter(1.0, 2.0)
    line = gm.LineString(
        [(-0.0, -0.0), (endpoint, endpoint)], space=gm.Space(crs=4326, model='chart')
    )
    expected = line.bounds
    assert [value.hex() for value in expected] == [
        (-0.0).hex(),
        (-0.0).hex(),
        endpoint.hex(),
        endpoint.hex(),
    ]

    array = gm.GeometryArray([line], space=gm.Space(crs=4326, model='chart'))
    assert [float(value).hex() for value in array.bounds[0]] == [
        value.hex() for value in expected
    ]

    untagged = gm.GeometryArray([gm.LineString([(170.0, 0.0), (-170.0, 10.0)])])
    assert untagged.total_bounds == (-170.0, 0.0, 170.0, 10.0)
    retagged = untagged.with_space(gm.Space(crs=4326, model='chart'))
    assert tuple(retagged.bounds[0]) == (170.0, 0.0, -170.0, 10.0)
    assert retagged.total_bounds == (170.0, 0.0, -170.0, 10.0)


def test_geographic_bounds_keep_invalid_getter_and_empty_full_results() -> None:
    raw = gm.LineString(
        [(0.0, 100.0), (1.0, 100.0)], space=gm.Space(crs=4326, model='chart')
    )
    crossing = gm.LineString(
        [(170.0, 100.0), (-170.0, 100.0)], space=gm.Space(crs=4326, model='chart')
    )
    assert raw.bounds == (0.0, 100.0, 1.0, 100.0)
    assert crossing.bounds is None
    rows = gm.GeometryArray([raw, crossing], space=gm.Space(crs=4326, model='chart'))
    assert tuple(rows.bounds[0]) == raw.bounds
    assert np.isnan(rows.bounds[1]).all()

    assert (
        gm.GeometryArray([None], space=gm.Space(crs=4326, model='chart')).total_bounds
        is None
    )
    assert gm.box(
        -180.0, -10.0, 180.0, 10.0, space=gm.Space(crs=4326, model='chart')
    ).bounds == (
        -180.0,
        -10.0,
        180.0,
        10.0,
    )


def test_crosses_antimeridian_follows_the_source_model() -> None:
    for crs in (4269, 4326):
        line = gm.LineString(
            [(170, -10), (-170, 10)],
            space=gm.Space(crs=crs, model='planar'),
        )
        assert line.crosses_antimeridian is False
        for model in ('chart', 'spherical'):
            geographic = line.with_space(gm.Space(crs=crs, model=model))
            assert geographic.crosses_antimeridian is True
            assert gm.GeometryArray([
                geographic,
                None,
            ]).crosses_antimeridian.tolist() == [
                True,
                False,
            ]
        aliases = gm.LineString(
            [(0, 0), (360, 0)],
            space=gm.Space(crs=crs, model='planar'),
        )
        assert aliases.crosses_antimeridian is True
        chart_aliases = aliases.with_space(gm.Space(crs=crs, model='chart'))
        assert chart_aliases.crosses_antimeridian is False
    with pytest.raises(gm.CRSError, match='geographic CRS'):
        _ = gm.LineString([(0, 0), (1, 1)]).crosses_antimeridian
    with pytest.raises(gm.CRSError, match='geographic CRS'):
        _ = gm.GeometryArray([None]).crosses_antimeridian
    with pytest.raises(gm.CRSError, match='geographic CRS'):
        _ = gm.LineString(
            [(0, 0), (1, 1)], space=gm.Space(crs=3857)
        ).crosses_antimeridian


@pytest.mark.parametrize(
    'geometry',
    [
        gm.LineString([(-180, 0), (180, 0)]),
        gm.LineString([(0, 0), (360, 0)]),
        gm.Polygon([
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
        ]),
        gm.Polygon([(170, 0), (-180, 0), (-180, 10), (170, 10)]),
    ],
    ids=[
        'seam-to-seam-line',
        'longitude-alias-line',
        'full-longitude-band',
        'touching-spelled-west',
    ],
)
def test_crosses_antimeridian_agrees_across_scalar_and_array_lanes(
    geometry: gm.Geometry,
) -> None:
    geometry = geometry.with_space(gm.Space(crs=4326, model='chart'))
    expected = geometry.crosses_antimeridian
    assert gm.GeometryArray([geometry]).crosses_antimeridian.tolist() == [expected]


def test_planar_conversion_requires_an_explicit_source_frame() -> None:
    with pytest.raises(gm.CRSError):
        gm.LineString([(170, 0), (-170, 0)]).to_space(
            gm.Space(crs=4326, model='planar')
        )
    projected = gm.LineString([(170, 0), (-170, 0)], space=gm.Space(crs=3857))
    assert (
        projected.to_space(gm.Space(crs=3857, model='planar')).to_wkt()
        == projected.to_wkt()
    )
    periodic = gm.LineString(
        [(190, 0), (200, 0)], space=gm.Space(crs=4326, model='chart')
    ).to_space(gm.Space(crs=4326, model='planar'))
    assert periodic.space == gm.Space(crs=4326, model='planar')
    nad = gm.LineString(
        [(170, -10), (-170, 10)], space=gm.Space(crs=4269, model='chart')
    ).to_space(gm.Space(crs=4269, model='planar'))
    assert nad.geometry_type == 'MultiLineString'
    rows = gm.GeometryArray([
        gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=4326, model='chart')),
        gm.LineString([(181, 0), (1, 1)], space=gm.Space(crs=4326, model='chart')),
        None,
    ]).to_space(gm.Space(crs=4326, model='planar'))
    # The written delta is -180°, so the half-turn runs west, through the seam.
    half_turn = rows[1]
    assert half_turn is not None and half_turn.geometry_type == 'MultiLineString'
    first, second = [
        list(cast('gm.LineString', part).coords) for part in half_turn.parts
    ]
    assert first[0] == (-179.0, 0.0)
    assert first[-1] == (-180.0, 1 / 180)
    assert second[0] == (180.0, 1 / 180)
    assert second[-1] == (1.0, 1.0)
    for chain, start in [(first, -179), (second, 181)]:
        assert all(a[0] > b[0] for a, b in pairwise(chain))
        for x, y in chain:
            assert y == pytest.approx((start - x) / 180, rel=1e-15, abs=0.0)
    assert rows[2] is None


@pytest.mark.parametrize(
    ('wkt', 'axes', 'seam'),
    [
        ('LINESTRING Z (170 0 10, -170 0 20)', 'XYZ', (15.0,)),
        ('LINESTRING M (170 0 1, -170 0 3)', 'XYM', (2.0,)),
        ('LINESTRING ZM (170 0 10 1, -170 0 20 3)', 'XYZM', (15.0, 2.0)),
    ],
)
def test_planar_conversion_ordinate_policy(
    wkt: str, axes: str, seam: tuple[float, ...]
) -> None:
    split = gm.from_wkt(wkt, crs=4326, model='chart').to_space(
        gm.Space(crs=4326, model='planar')
    )
    assert split.coordinate_axes == axes
    east = list(split.parts[0].coords)[-1]
    assert east[2:] == seam
    assert split.to_space(gm.Space(crs=4326, model='planar')).to_wkt() == split.to_wkt()

    # Every generated cut vertex here is on an original edge with constant
    # fields, so source-path evaluation has an unambiguous answer.
    polygon_wkt = {
        'XYZ': 'POLYGON Z ((170 -1 1,-170 -1 1,-170 1 1,170 1 1,170 -1 1))',
        'XYM': 'POLYGON M ((170 -1 1,-170 -1 1,-170 1 1,170 1 1,170 -1 1))',
        'XYZM': 'POLYGON ZM ((170 -1 1 2,-170 -1 1 2,-170 1 1 2,170 1 1 2,170 -1 1 2))',
    }[axes]
    expected_fields = (1.0, 2.0) if axes == 'XYZM' else (1.0,)
    polygon = gm.from_wkt(polygon_wkt, crs=4326, model='chart').to_space(
        gm.Space(crs=4326, model='planar')
    )
    assert polygon.coordinate_axes == axes
    for part in polygon.parts:
        for coordinate in cast('gm.Polygon', part).exterior.coords:
            assert coordinate[2:] == expected_fields


def test_explicit_chart_conversion_uses_crs_arclength_for_zm() -> None:
    line = gm.LineString(
        [(170.0, 0.0), (-170.0, 60.0)],
        z=[0.0, 100.0],
        m=[1000.0, 3000.0],
        space=gm.Space(crs=4326, model='chart'),
    )

    split = line.to_space(gm.Space(crs=4326, model='planar'))

    assert split.space == gm.Space(crs=4326, model='planar')
    seam = [
        coordinate
        for part in split.parts
        for coordinate in part.coords
        if abs(coordinate[0]) == 180.0
    ]
    assert len(seam) == 2
    expected = (50.43879822149836, 2008.7759644299672)
    for coordinate in seam:
        assert coordinate[2:] == pytest.approx(expected, abs=2.0e-9)


def test_planar_pole_closure_drops_an_unavailable_source_axis() -> None:
    # The source boundary has no pole record or areal Z field. The target's
    # polar closure cannot derive a Z value from the varying ring ordinates.
    cap = gm.Polygon(
        [(-45, 40), (45, 40), (135, 40), (-135, 40)],
        z=[1.0, 2.0, 3.0, 4.0],
        space=gm.Space(crs=4326, model='chart'),
    )
    target = gm.Space(crs=4326, model='planar')
    cut = cap.to_space(target)

    assert cut.space == target
    assert cut.is_valid
    assert cut.coordinate_axes == 'XY'
    assert gm.area(cut, metric='cartesian') == 18_000.0
    assert gm.covers(cut, gm.Point(0, 90, space=target))
    assert cap.coordinate_axes == 'XYZ'
    np.testing.assert_array_equal(
        np.asarray(cap.exterior.coords)[:, 2], [1, 2, 3, 4, 1]
    )


def test_planar_conversion_exact_world_band_and_xy_pole() -> None:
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
        space=gm.Space(crs=4326, model='chart'),
    )
    split = band.to_space(gm.Space(crs=4326, model='planar'))
    assert split.bounds == (-180.0, -30.0, 180.0, 30.0)
    assert gm.area(split, metric='cartesian') == pytest.approx(360.0 * 60.0)
    for longitude in (-179, 0, 179):
        point = gm.Point(longitude, 0, space=gm.Space(crs=4326, model='chart'))
        assert gm.contains(band, point)
        assert gm.contains(split, point.to_space(gm.Space(crs=4326, model='planar')))
    assert split.to_space(gm.Space(crs=4326, model='planar')).to_wkt() == split.to_wkt()

    cap = gm.Polygon(
        [(-45, 40), (45, 40), (135, 40), (-135, 40)],
        space=gm.Space(crs=4326, model='chart'),
    )
    fixed = cap.to_space(gm.Space(crs=4326, model='planar'))
    assert gm.contains(cap, gm.Point(0, 89, space=gm.Space(crs=4326, model='chart')))
    assert gm.contains(fixed, gm.Point(0, 89, space=gm.Space(crs=4326, model='planar')))


_RADIAN_CRS = (
    'GEOGCS["WGS 84 rad",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0],UNIT["radian",1],'
    'AXIS["Longitude",EAST],AXIS["Latitude",NORTH]]'
)


@pytest.mark.parametrize(
    ('crs', 'period'),
    [(4326, 360.0), (_RADIAN_CRS, math.tau), (4807, 400.0)],
    ids=['degree', 'radian', 'grad'],
)
def test_planar_conversion_uses_selected_native_period_for_seam_coordinates(
    crs: int | str, period: float
) -> None:
    native_per_degree = period / 360.0
    # Independent WGS84 chart-arclength fractions at t=1/4, integrated from
    # the ellipsoid metric along the retained +40° source edge.
    fraction = 0.25847437372344956 if crs == 4807 else 0.25847553484797166
    for coordinates, z, m in (
        ([(170.0, 10.0), (-150.0, 30.0)], [10.0, 50.0], [1.0, 5.0]),
        ([(-150.0, 30.0), (170.0, 10.0)], [50.0, 10.0], [5.0, 1.0]),
    ):
        line = gm.LineString(
            [
                (longitude * native_per_degree, latitude * native_per_degree)
                for longitude, latitude in coordinates
            ],
            z=z,
            m=m,
            space=gm.Space(crs=crs, model='chart'),
        )
        seam = [
            coordinate
            for part in line.to_space(gm.Space(crs=crs, model='planar')).parts
            for coordinate in part.coords
            if abs(coordinate[0]) == period / 2.0
        ]
        assert sorted(coordinate[0] for coordinate in seam) == [
            -period / 2.0,
            period / 2.0,
        ]
        expected = (10.0 + 40.0 * fraction, 1.0 + 4.0 * fraction)
        for coordinate in seam:
            assert coordinate[1] == pytest.approx(15.0 * native_per_degree, abs=1.0e-12)
            assert coordinate[2:] == pytest.approx(expected, abs=1.0e-7)
    rotation = period
    polygon = gm.Polygon(
        [
            (longitude * native_per_degree + rotation, latitude * native_per_degree)
            for longitude, latitude in (
                (170.0, 0.0),
                (-170.0, 0.0),
                (-170.0, 12.0),
                (170.0, 12.0),
            )
        ],
        space=gm.Space(crs=crs, model='chart'),
    )
    point = gm.Point(
        175.0 * native_per_degree + rotation,
        6.0 * native_per_degree,
        space=gm.Space(crs=crs, model='chart'),
    )
    assert gm.contains(polygon, point)
    planar = gm.Space(crs=crs, model='planar')
    # The polygon is drawn in principal banks. The standalone point retains
    # its written longitude when changing only its edge model.
    assert point.to_space(planar).x == point.x
    assert gm.contains(
        polygon.to_space(planar),
        gm.Point(
            175.0 * native_per_degree,
            6.0 * native_per_degree,
            space=planar,
        ),
    )


def test_planar_conversion_reexpresses_west_south_mixed_axes() -> None:
    # The radian endpoints and grad unit factor are binary64 approximations;
    # these direction-specific latitudes follow those exact stored values.
    for physical, z, m, expected_latitude in (
        (
            [(179.0, 0.0), (-175.0, 6.0)],
            [10.0, 50.0],
            [2.0, 10.0],
            0.9999999999999915,
        ),
        (
            [(-175.0, 6.0), (179.0, 0.0)],
            [50.0, 10.0],
            [10.0, 2.0],
            0.9999999999999919,
        ),
    ):
        native = [
            (-math.radians(longitude), -latitude * 10.0 / 9.0)
            for longitude, latitude in physical
        ]
        split = gm.LineString(
            native,
            z=z,
            m=m,
            space=gm.Space(crs=WEST_RADIAN_SOUTH_GRAD_CRS, model='chart'),
        ).to_space(gm.Space(crs=WEST_RADIAN_SOUTH_GRAD_CRS, model='planar'))
        coordinates = np.asarray(
            split.to_space(gm.Space(crs=4326, model='planar')).coords, dtype=np.float64
        ).tolist()
        seam = [point for point in coordinates if abs(point[0]) == 180.0]

        assert len(seam) == 2
        latitude_tolerance = 2.0 * math.ulp(expected_latitude)
        assert all(
            point[1] == pytest.approx(expected_latitude, abs=latitude_tolerance)
            for point in seam
        )
        expected = (16.67246866128446, 3.3344937322568917)
        for point in seam:
            assert point[2:] == pytest.approx(expected, abs=1.0e-7)


@pytest.mark.parametrize(
    ('crs', 'period', 'pole'),
    [(4326, 360.0, 90.0), (_RADIAN_CRS, math.tau, math.pi / 2), (4807, 400.0, 100.0)],
    ids=['degree', 'radian', 'grad'],
)
@pytest.mark.parametrize('north', [False, True], ids=['south', 'north'])
def test_planar_conversion_normalizes_only_admitted_pole_ulp_in_chart(
    crs: int | str, period: float, pole: float, *, north: bool
) -> None:
    half_turn = period / 2.0
    sign = 1.0 if north else -1.0
    exterior = math.nextafter(sign * pole, math.copysign(math.inf, sign))
    interior = sign * (pole - half_turn / 18.0)
    line = gm.LineString(
        [
            (half_turn - half_turn / 18.0, exterior),
            (-half_turn + half_turn / 18.0, interior),
        ],
        space=gm.Space(crs=crs, model='chart'),
    )
    split = line.to_space(gm.Space(crs=crs, model='planar'))
    assert any(y == sign * pole for part in split.parts for _, y in part.coords)
    assert split.to_space(gm.Space(crs=crs, model='planar')).to_wkt() == split.to_wkt()

    two_outside = math.nextafter(exterior, math.copysign(math.inf, sign))
    invalid = gm.LineString(
        [
            (half_turn - half_turn / 18.0, two_outside),
            (-half_turn + half_turn / 18.0, interior),
        ],
        space=gm.Space(crs=crs, model='chart'),
    )
    with pytest.raises(
        gm.InvalidGeometryError, match='outside the physical axis limits'
    ):
        invalid.to_space(gm.Space(crs=crs, model='planar'))


@pytest.mark.parametrize(('first_m', 'seam'), [(0, (150.0,)), (10, (150.0, 15.0))])
def test_planar_conversion_resolves_repeated_ordinates(
    first_m: int, seam: tuple[float, ...]
) -> None:
    doubled = gm.LineString(
        [(170, 0), (170, 0), (-170, 0)],
        z=[0, 100, 200],
        m=[first_m, 10, 20],
        space=gm.Space(crs=4326, model='chart'),
    )
    east, west = doubled.to_space(gm.Space(crs=4326, model='planar')).parts
    east_coords = list(east.coords)
    west_coords = list(west.coords)
    assert east_coords[0] == (170.0, 0.0, 50.0, *((10.0,) if first_m == 10 else ()))
    assert east_coords[-1] == (180.0, 0.0, *seam)
    assert west_coords[0] == (-180.0, 0.0, *seam)


def test_planar_conversion_preserves_crossing_polygon_holes() -> None:
    two_holes = gm.from_wkt(
        'POLYGON ((170 0, -170 0, -170 30, 170 30, 170 0), '
        '(172 5, 172 10, 174 10, 174 5, 172 5), '
        '(172 15, 172 20, 174 20, 174 15, 172 15))',
        crs=4326,
        model='chart',
    )
    assert sorted(
        len(cast('gm.Polygon', p).interiors)
        for p in two_holes.to_space(gm.Space(crs=4326, model='planar')).parts
    ) == [0, 2]
    swath = gm.Polygon(
        [
            (98.0, 60.0),
            (98.6, 73.1),
            (98.8, 80.3),
            (94.1, 87.4),
            (37.99, 89.6),
            (-122.0, 88.9),
            (-134.4, 80.6),
            (-160.0, 70.0),
            (-179.0, 65.0),
            (170.0, 64.0),
            (120.0, 62.0),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert swath.to_space(gm.Space(crs=4326, model='planar')).geometry_type in (
        'Polygon',
        'MultiPolygon',
    )


def test_planar_conversion_preserves_south_pole_ownership() -> None:
    """A south-owned ring keeps its cap when seam edges have equal latitudes."""
    ring = [(-135, -40), (135, -40), (45, -40), (-45, -40)]
    source = gm.Polygon(ring, space=gm.Space(crs=4326, model='chart'))
    split = source.to_space(gm.Space(crs=4326, model='planar'))
    coords = list(cast('gm.Polygon', split).exterior.coords)
    seam_lats = {y for x, y in coords if abs(x) == 180.0}

    assert -90.0 in seam_lats
    assert 90.0 not in seam_lats
    for longitude in (0.0, 90.0, -90.0, 179.0, -179.0):
        for latitude in (-89.0, -60.0):
            point = gm.Point(
                longitude, latitude, space=gm.Space(crs=4326, model='chart')
            )
            assert gm.contains(source, point)
            planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
            assert gm.contains(split, planar_point)
            assert gm.intersects(source, point)
            assert gm.intersects(split, planar_point)
        for latitude in (-39.0, 0.0, 60.0, 89.0):
            point = gm.Point(
                longitude, latitude, space=gm.Space(crs=4326, model='chart')
            )
            assert not gm.contains(source, point)
            planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
            assert not gm.contains(split, planar_point)
            assert not gm.intersects(source, point)
            assert not gm.intersects(split, planar_point)
    assert split.to_space(gm.Space(crs=4326, model='planar')).to_wkt() == split.to_wkt()


def test_planar_conversion_preserves_north_pole_ownership() -> None:
    """A north-owned ring keeps its cap when seam edges have equal latitudes."""
    ring = [(-45, 40), (45, 40), (135, 40), (-135, 40)]
    source = gm.Polygon(ring, space=gm.Space(crs=4326, model='chart'))
    split = source.to_space(gm.Space(crs=4326, model='planar'))
    coords = list(cast('gm.Polygon', split).exterior.coords)
    seam_lats = {y for x, y in coords if abs(x) == 180.0}

    assert 90.0 in seam_lats
    assert -90.0 not in seam_lats
    for longitude in (0.0, 90.0, -90.0, 179.0, -179.0):
        for latitude in (89.0, 60.0):
            point = gm.Point(
                longitude, latitude, space=gm.Space(crs=4326, model='chart')
            )
            assert gm.contains(source, point)
            planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
            assert gm.contains(split, planar_point)
            assert gm.intersects(source, point)
            assert gm.intersects(split, planar_point)
        for latitude in (39.0, 0.0, -60.0, -89.0):
            point = gm.Point(
                longitude, latitude, space=gm.Space(crs=4326, model='chart')
            )
            assert not gm.contains(source, point)
            planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
            assert not gm.contains(split, planar_point)
            assert not gm.intersects(source, point)
            assert not gm.intersects(split, planar_point)
    assert split.to_space(gm.Space(crs=4326, model='planar')).to_wkt() == split.to_wkt()


def test_t2_split_reused_notched_overlay_keeps_pole_free_strip_support() -> None:
    source = gm.Polygon(
        [
            (-180, 5),
            (-90, 5),
            (-10, 5),
            (-10, -10),
            (0, -10),
            (10, -10),
            (10, 5),
            (90, 5),
            (180, 5),
            (-180, 5),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    band = gm.box(-180, -30, 180, 30, space=gm.Space(crs=4326, model='chart'))
    strip = gm.intersection(source, band)
    split = strip.to_space(gm.Space(crs=4326, model='planar'))

    assert split.is_valid
    assert split.validate().is_valid
    for point in ((0, -5), (0, 20), (180, 20), (-180, 20)):
        assert gm.covers(
            split, gm.Point(*point, space=gm.Space(crs=4326, model='planar'))
        ), point
    for point in ((50, 0), (0, 60), (0, 90), (0, -90)):
        assert not gm.contains(
            split, gm.Point(*point, space=gm.Space(crs=4326, model='planar'))
        ), point
    assert split.area == pytest.approx(strip.area)
    source_perimeter = (
        _wgs84_parallel_length(5.0, 340.0)
        + _wgs84_parallel_length(-10.0, 20.0)
        + _wgs84_parallel_length(30.0, 360.0)
        + 2 * _wgs84_meridian_length(-10.0, 5.0)
    )
    assert strip.length == pytest.approx(source_perimeter, rel=0.0, abs=0.01)
    assert split.length == pytest.approx(
        source_perimeter + 2 * _wgs84_meridian_length(5.0, 30.0), rel=0.0, abs=0.01
    )
    assert split.to_space(gm.Space(crs=4326, model='planar')).to_wkt() == split.to_wkt()


def test_planar_conversion_both_poles_reverse_winding() -> None:
    """Inverted winding that implies both poles reverses segments instead of capping."""
    literal = gm.from_geojson(
        '{"type": "Polygon", "coordinates": [[[100, -60], [175, -65], [-175, -65], [-120, 0], [-170, 85], [175, 85], [0, 68], [-90, 0], [-90, -80], [0, -85], [100, -60]]]}'
    )
    chart = gm.Space(crs=literal.crs, model='chart')
    planar = gm.Space(crs=literal.crs, model='planar')
    source = literal.with_space(chart)
    split = source.to_space(planar)
    assert split.geometry_type in ('Polygon', 'MultiPolygon')
    assert not split.is_empty
    for longitude, latitude, contains, intersects in (
        (0.0, 0.0, True, True),
        (90.0, 0.0, True, True),
        (-90.0, 0.0, False, True),
        (-90.0, 30.0, False, False),
        (0.0, 89.0, False, False),
        (0.0, -89.0, False, False),
    ):
        point = gm.Point(longitude, latitude, space=chart)
        assert gm.contains(source, point) is contains
        planar_point = point.to_space(planar)
        assert gm.contains(split, planar_point) is contains
        assert gm.intersects(source, point) is intersects
        assert gm.intersects(split, planar_point) is intersects
    again = split.to_space(planar)
    assert again.to_wkt() == split.to_wkt()


def test_planar_conversion_directed_wrap_preserves_non_dyadic_ordinates() -> None:
    line = gm.LineString(
        [(173.0, 0.0), (-164.0, 60.0)],
        z=[0.0, 100.0],
        m=[100.0, 1100.0],
        space=gm.Space(crs=4326, model='chart'),
    )
    split = line.to_space(gm.Space(crs=4326, model='planar'))
    coordinates = [coordinate for part in split.parts for coordinate in part.coords]
    seam = [coordinate for coordinate in coordinates if abs(coordinate[0]) == 180.0]
    source_fraction = oblique_chart_arclength_fraction(
        (173.0, 0.0),
        (196.0, 60.0),
        7.0 / 23.0,
        semi_major=6_378_137.0,
        flattening=1.0 / 298.257223563,
    )
    expected_ordinates = (100.0 * source_fraction, 100.0 + 1_000.0 * source_fraction)
    assert len(seam) == 2
    assert {-180.0, 180.0} <= {coordinate[0] for coordinate in seam}
    assert (
        len({(coordinate[1], coordinate[2], coordinate[3]) for coordinate in seam}) == 1
    )
    assert 0.0 < seam[0][1] < 60.0
    assert seam[0][2:] == pytest.approx(expected_ordinates, rel=0.0, abs=4.0e-12)


def test_planar_conversion_reversed_grad_hole_overlay_ordinates() -> None:
    crs = (
        'GEOGCS["West south grad",DATUM["Custom datum",'
        'SPHEROID["Custom",7000000,150]],PRIMEM["Greenwich",0],'
        'UNIT["grad",0.015707963267948967],'
        'AXIS["Longitude",WEST],AXIS["Latitude",SOUTH]]'
    )
    lower_owner_z = 38.36571009570337
    lower_owner_m = 383.6571009570337
    upper_owner_z = 76.731420191406755
    upper_owner_m = 767.31420191406755
    polygon = gm.from_wkt(
        f'POLYGON ZM ('
        '(-150 50 0 0, 150 50 0 0, 150 -80 100 1000, '
        '-150 -80 100 1000, -150 50 0 0),'
        f'(-160 0 {lower_owner_z!r} {lower_owner_m!r}, '
        f'-160 -50 {upper_owner_z!r} {upper_owner_m!r}, '
        f'-200 -50 {upper_owner_z!r} {upper_owner_m!r}, '
        f'-200 0 {lower_owner_z!r} {lower_owner_m!r}, '
        f'-160 0 {lower_owner_z!r} {lower_owner_m!r}))',
        crs=crs,
        model='chart',
    )

    target = gm.Space(crs=crs, model='planar')
    split = polygon.to_space(target)
    assert polygon.is_valid and split.is_valid
    assert split.coordinate_axes == 'XYZM'
    assert gm.area(split, metric='cartesian') == pytest.approx(
        100.0 * 130.0 - 40.0 * 50.0
    )
    gathered = gm.GeometryArray([polygon, None, polygon], space=polygon.space)[
        [2, 1, 0]
    ]
    packed = gathered.to_space(target)
    assert packed.is_missing.tolist() == [False, True, False]
    assert packed[0].to_wkb() == packed[2].to_wkb() == split.to_wkb()
    # The lower seam owner rounds one ULP below the compensated Simpson reference.
    for native_latitude, owner_z, owner_m, expected_z, expected_m in (
        (0.0, lower_owner_z, lower_owner_m, 38.365710095703378, 383.65710095703378),
        (-50.0, upper_owner_z, upper_owner_m, 76.731420191406755, 767.31420191406755),
    ):
        seam = [
            coordinate
            for part in split.parts
            for coordinate in part.coords
            if abs(coordinate[0]) == 200.0 and coordinate[1] == native_latitude
        ]
        assert {coordinate[0] for coordinate in seam} == {-200.0, 200.0}
        for coordinate in seam:
            assert (coordinate[2].hex(), coordinate[3].hex()) == (
                owner_z.hex(),
                owner_m.hex(),
            )
            assert abs(coordinate[2] - expected_z) <= 4.0 * math.ulp(expected_z)
            assert abs(coordinate[3] - expected_m) <= 4.0 * math.ulp(expected_m)
        assert len({(coordinate[2], coordinate[3]) for coordinate in seam}) == 1


def test_planar_conversion_crs84_identity_and_period_aliases() -> None:
    half_period = gm.LineString(
        [(180, 0), (0, 0)], space=gm.Space(crs=4326, model='chart')
    )
    half_planar = half_period.to_space(gm.Space(crs=4326, model='planar'))
    assert half_planar.space.model == 'planar'
    assert half_planar.length == pytest.approx(half_period.length)
    full_period = gm.LineString(
        [(-180, 0), (180, 0)], space=gm.Space(crs=4326, model='chart')
    )
    full_planar = full_period.to_space(gm.Space(crs=4326, model='planar'))
    assert full_planar.space.model == 'planar'
    assert gm.length(full_planar, metric='cartesian') == 0.0
    two_periods = gm.LineString(
        [(0, 0), (720, 0)], space=gm.Space(crs=4326, model='chart')
    )
    assert not two_periods.crosses_antimeridian
    assert gm.length(two_periods) == 0.0
    two_periods = two_periods.to_space(gm.Space(crs=4326, model='planar'))
    assert gm.length(two_periods, metric='cartesian') == 0.0

    circle = gm.LineString(
        [(0, 0), (360, 0)],
        z=[10, 110],
        m=[2, 202],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert not circle.crosses_antimeridian
    assert gm.length(circle) == 0.0
    assert list(circle.coords) == [(0.0, 0.0, 10.0, 2.0), (360.0, 0.0, 110.0, 202.0)]
    image = circle.to_space(gm.Space(crs=4326, model='planar'))
    assert gm.length(image, metric='cartesian') == 0.0

    reverse_circle = gm.LineString(
        [(0, 0), (-360, 0)],
        z=[10, 110],
        m=[2, 202],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert gm.length(reverse_circle) == 0.0
    assert list(reverse_circle.coords) == [
        (0.0, 0.0, 10.0, 2.0),
        (-360.0, 0.0, 110.0, 202.0),
    ]
    image = reverse_circle.to_space(gm.Space(crs=4326, model='planar'))
    assert gm.length(image, metric='cartesian') == 0.0

    band_xy = [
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
    ]
    band_zm = gm.Polygon(
        band_xy,
        z=list(range(10)),
        # The two spellings of each physical seam endpoint agree in M.
        m=[100, 200, 300, 400, 100, 600, 700, 800, 900, 600],
        space=gm.Space(crs=4326, model='chart'),
    ).to_space(gm.Space(crs=4326, model='planar'))
    assert band_zm.coordinate_axes == 'XYZM'
    band_coords = np.asarray(band_zm.coords, dtype=np.float64)
    expected_band_coords = [
        (-180, -30, 2, 100),
        (-90, -30, 1, 200),
        (0, -30, 2, 300),
        (90, -30, 3, 400),
        (180, -30, 2, 100),
        (180, 30, 7, 600),
        (90, 30, 6, 700),
        (0, 30, 7, 800),
        (-90, 30, 8, 900),
        (-180, 30, 7, 600),
    ]
    assert all(
        np.any(np.all(band_coords == vertex, axis=1)) for vertex in expected_band_coords
    )
    assert tuple(band_coords[0]) == tuple(band_coords[-1])
    assert band_zm.is_valid
    conflicting_band = gm.Polygon(
        band_xy,
        z=list(range(10)),
        m=list(range(100, 1100, 100)),
        space=gm.Space(crs=4326, model='chart'),
    ).to_space(gm.Space(crs=4326, model='planar'))
    assert conflicting_band.coordinate_axes == 'XYZ'
    np.testing.assert_array_equal(
        np.asarray(conflicting_band.coords), band_coords[:, :3]
    )
    collection = gm.GeometryCollection(
        [
            gm.LineString(
                [(0, 0), (360, 0)],
                z=[10, 110],
                m=[2, 202],
                space=gm.Space(crs=4326, model='chart'),
            )
        ],
        space=gm.Space(crs=4326, model='chart'),
    ).to_space(gm.Space(crs=4326, model='planar'))
    assert collection.geometry_type == 'GeometryCollection'
    assert gm.length(collection, metric='cartesian') == 0.0

    # A pole-to-pole world ring needs ordinary longitude witnesses; seam
    # aliases alone have no full-turn edge.
    world = gm.Polygon(
        [
            (-180, -90),
            (-90, -90),
            (0, -90),
            (90, -90),
            (180, -90),
            (180, 90),
            (90, 90),
            (0, 90),
            (-90, 90),
            (-180, 90),
            (-180, -90),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    split_world = world.to_space(gm.Space(crs=4326, model='planar'))
    assert split_world.bounds == (-180.0, -90.0, 180.0, 90.0)
    assert gm.area(split_world, metric='cartesian') == pytest.approx(360.0 * 180.0)
    for point in (
        gm.Point(0.0, 0.0, space=gm.Space(crs=4326, model='chart')),
        gm.Point(179.0, 0.0, space=gm.Space(crs=4326, model='chart')),
        gm.Point(-179.0, 0.0, space=gm.Space(crs=4326, model='chart')),
    ):
        assert gm.contains(world, point)
        planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
        assert gm.contains(split_world, planar_point)
        assert gm.intersects(world, point)
        assert gm.intersects(split_world, planar_point)
    with_holes = gm.Polygon(
        [(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)],
        holes=[[(2, 2), (2, 4), (4, 4), (4, 2), (2, 2)]],
        space=gm.Space(crs=4326, model='chart'),
    )
    hole_space = gm.Space(crs=4326, model='planar')
    converted_hole = with_holes.to_space(hole_space)
    assert converted_hole.is_valid
    assert gm.equals(converted_hole, with_holes.with_space(hole_space))
    nested = gm.GeometryCollection(
        [
            gm.LineString(
                [(1, 3), (2, 4)],
                z=[10, 20],
                m=[7, 8],
                space=gm.Space(crs=4326, model='chart'),
            ),
            gm.GeometryCollection([
                gm.Point(5, 6, z=1, m=2, space=gm.Space(crs=4326, model='chart'))
            ]),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert (
        nested.to_space(gm.Space(crs=4326, model='planar')).to_wkt() == nested.to_wkt()
    )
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
        space=gm.Space(crs=4326, model='chart'),
    )
    planar_band = band.to_space(gm.Space(crs=4326, model='planar'))
    assert planar_band.bounds == (-180.0, -30.0, 180.0, 30.0)
    assert gm.area(planar_band, metric='cartesian') == pytest.approx(360.0 * 60.0)


def test_planar_conversion_crossing_band() -> None:
    """A directed band crossing the antimeridian splits and stays non-empty."""
    band = gm.Polygon(
        [(170, -30), (-170, -30), (-170, 30), (170, 30)],
        space=gm.Space(crs=4326, model='chart'),
    )
    split = band.to_space(gm.Space(crs=4326, model='planar'))
    assert split.geometry_type == 'MultiPolygon'
    assert not split.is_empty
    assert len(split.parts) == 2
    for longitude in (175.0, -175.0):
        point = gm.Point(longitude, 0.0, space=gm.Space(crs=4326, model='chart'))
        assert gm.contains(band, point)
        assert gm.contains(split, point.to_space(gm.Space(crs=4326, model='planar')))
    for latitude in (40.0, -40.0):
        point = gm.Point(175.0, latitude, space=gm.Space(crs=4326, model='chart'))
        assert not gm.contains(band, point)
        assert not gm.contains(
            split, point.to_space(gm.Space(crs=4326, model='planar'))
        )
    assert any(
        gm.contains(part, gm.Point(175, 0, space=gm.Space(crs=4326, model='planar')))
        for part in split.parts
    )
    assert any(
        gm.contains(part, gm.Point(-175, 0, space=gm.Space(crs=4326, model='planar')))
        for part in split.parts
    )


def test_planar_conversion_line_crossing_north_pole() -> None:
    """A meridional line through the pole splits into seam-bounded pieces."""
    line = gm.LineString([(0, 80), (0, -80)], space=gm.Space(crs=4326, model='chart'))
    split = line.to_space(gm.Space(crs=4326, model='planar'))
    assert split.geometry_type == 'LineString'
    assert not split.is_empty
    coords = list(split.coords)
    assert any((abs(x) == 180.0 for x, _ in coords)) or len(coords) >= 2


_CROSSING_BAND = [(170, 40), (-170, 40), (-170, 50), (170, 50)]
_TOPOLOGY_PREDICATES = (
    'contains',
    'within',
    'covers',
    'covered_by',
    'contains_properly',
    'intersects',
    'disjoint',
    'touches',
    'overlaps',
    'crosses',
    'equals',
)
_OVERLAY_OPS = ('intersection', 'union', 'difference', 'symmetric_difference')


def _crossing_band_polygon(*, crs: int | str = 4326) -> gm.Polygon:
    return gm.Polygon(_CROSSING_BAND, space=gm.Space(crs=crs, model='chart'))


def _crossing_band_probes() -> list[gm.Geometry]:
    return [
        gm.Point(175, 45, space=gm.Space(crs=4326, model='chart')),
        gm.box(-10, 40, 10, 50, space=gm.Space(crs=4326, model='chart')),
        gm.box(172, 42, 178, 48, space=gm.Space(crs=4326, model='chart')),
    ]


def test_crossing_polygon_predicates_preserve_nonseam_probes() -> None:
    """Probes away from the cut retain their topological relationships."""
    poly = _crossing_band_polygon()
    split = poly.to_space(gm.Space(crs=4326, model='planar'))
    for predicate in _TOPOLOGY_PREDICATES:
        for probe in _crossing_band_probes():
            raw = getattr(gm, predicate)(poly, probe)
            planar_probe = probe.to_space(gm.Space(crs=4326, model='planar'))
            fixed = getattr(gm, predicate)(split, planar_probe)
            assert raw == fixed, (predicate, probe.to_wkt(), raw, fixed)

    chart_seam = gm.Point(180, 45, space=poly.space)
    planar_seam = gm.Point(180, 45, space=split.space)
    assert gm.contains(poly, chart_seam)
    assert not gm.touches(poly, chart_seam)
    assert gm.covers(split, planar_seam)
    assert not gm.contains(split, planar_seam)
    assert gm.touches(split, planar_seam)


def test_crossing_polygon_concrete_contains_and_intersects() -> None:
    poly = _crossing_band_polygon()
    assert gm.contains(poly, gm.Point(175, 45, space=gm.Space(crs=4326, model='chart')))
    assert gm.contains(
        poly, gm.Point(-175, 45, space=gm.Space(crs=4326, model='chart'))
    )
    assert not gm.contains(
        poly, gm.Point(0, 45, space=gm.Space(crs=4326, model='chart'))
    )
    assert not gm.intersects(
        poly, gm.box(-10, 40, 10, 50, space=gm.Space(crs=4326, model='chart'))
    )


@pytest.mark.parametrize(
    ('height', 'longitude'),
    [
        pytest.param(12.0, 175.0, id='north'),
        pytest.param(12.0, -185.0, id='north-negative-alias'),
        pytest.param(12.0, 535.0, id='north-positive-alias'),
        pytest.param(12.0, 180.0, id='north-positive-seam'),
        pytest.param(12.0, -180.0, id='north-negative-seam'),
        pytest.param(-12.0, 175.0, id='south'),
        pytest.param(-12.0, -185.0, id='south-negative-alias'),
        pytest.param(-12.0, 535.0, id='south-positive-alias'),
        pytest.param(-12.0, 180.0, id='south-positive-seam'),
        pytest.param(-12.0, -180.0, id='south-negative-seam'),
    ],
)
def test_crossing_polygon_chart_predicates_match_split(
    height: float, longitude: float
) -> None:
    ring = [(170.0, 0.0), (-170.0, 0.0), (-170.0, height), (170.0, height)]
    if height < 0.0:
        ring.reverse()
    polygon = gm.Polygon(ring, space=gm.Space(crs=4326, model='chart'))
    split = polygon.to_space(gm.Space(crs=4326, model='planar'))
    for latitude, contains, intersects in (
        (math.copysign(11.95, height), True, True),
        (height, False, True),
        (math.copysign(12.05, height), False, False),
    ):
        point = gm.Point(longitude, latitude, space=gm.Space(crs=4326, model='chart'))
        assert gm.contains(polygon, point) is contains
        assert gm.intersects(polygon, point) is intersects
        principal = (
            longitude
            if abs(longitude) <= 180.0
            else (longitude + 180.0) % 360.0 - 180.0
        )
        planar_point = gm.Point(
            principal, latitude, space=gm.Space(crs=4326, model='planar')
        )
        if abs(planar_point.x) == 180.0 and contains:
            assert gm.covers(split, planar_point)
        else:
            assert gm.contains(split, planar_point) is contains
        assert gm.intersects(split, planar_point) is intersects


def test_planar_conversion_is_invariant_under_longitude_rotation() -> None:
    coordinates = [(170.0, 0.0), (-170.0, 0.0), (-170.0, 12.0), (170.0, 12.0)]
    expected = gm.Polygon(
        coordinates, space=gm.Space(crs=4326, model='chart')
    ).to_space(gm.Space(crs=4326, model='planar'))
    for rotation in (-360.0, 360.0, 720.0):
        rotated = gm.Polygon(
            [(longitude + rotation, latitude) for longitude, latitude in coordinates],
            space=gm.Space(crs=4326, model='chart'),
        )
        point = gm.Point(175.0 + rotation, 6.0, space=gm.Space(crs=4326, model='chart'))
        assert gm.contains(rotated, point)
        assert gm.intersects(rotated, point)
        split = rotated.to_space(gm.Space(crs=4326, model='planar'))
        planar_point = gm.Point(175.0, 6.0, space=gm.Space(crs=4326, model='planar'))
        assert gm.contains(split, planar_point)
        assert gm.intersects(split, planar_point)
        assert gm.equals(split, expected)


def test_planar_conversion_preserves_straight_chart_under_longitude_rotation() -> None:
    crossing = gm.Polygon(
        [(170.0, 0.0), (-170.0, 0.0), (-170.0, 12.0), (170.0, 12.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    ordinary = gm.Polygon(
        [(100.0, 0.0), (120.0, 0.0), (120.0, 12.0), (100.0, 12.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    crossing_split = crossing.to_space(gm.Space(crs=4326, model='planar'))
    for latitude, contains, intersects in (
        (11.95, True, True),
        (12.0, False, True),
        (12.05, False, False),
    ):
        seam_point = gm.Point(175.0, latitude, space=gm.Space(crs=4326, model='chart'))
        rotated_point = gm.Point(
            105.0, latitude, space=gm.Space(crs=4326, model='chart')
        )
        assert gm.contains(crossing, seam_point) is contains
        assert gm.intersects(crossing, seam_point) is intersects
        planar_point = seam_point.to_space(gm.Space(crs=4326, model='planar'))
        assert gm.contains(crossing_split, planar_point) is contains
        assert gm.intersects(crossing_split, planar_point) is intersects
        assert gm.contains(ordinary, rotated_point) is contains
        assert gm.intersects(ordinary, rotated_point) is intersects


def test_crossing_polygon_contains_broadcast_agrees() -> None:
    poly = _crossing_band_polygon()
    pt = gm.Point(175, 45, space=gm.Space(crs=4326, model='chart'))
    arr_poly = gm.GeometryArray([poly])
    arr_pt = gm.GeometryArray([pt])
    scalar = gm.contains(poly, pt)
    assert scalar is True
    assert gm.contains(poly, arr_pt)[0] == scalar
    assert gm.contains(arr_poly, pt)[0] == scalar
    assert gm.contains(arr_poly, arr_pt)[0] == scalar


def test_crossing_polygon_overlay_and_operator_match_split() -> None:
    poly = _crossing_band_polygon()
    split = poly.to_space(gm.Space(crs=4326, model='planar'))
    box = gm.box(172, 42, 178, 48, space=gm.Space(crs=4326, model='chart'))
    planar_box = box.to_space(gm.Space(crs=4326, model='planar'))
    for op_name in _OVERLAY_OPS:
        op = getattr(gm, op_name)
        raw_area = op(poly, box).area
        fixed_area = op(split, planar_box).area
        assert abs(raw_area - fixed_area) < 1.0, op_name
    assert (poly | box).area == pytest.approx((split | planar_box).area, abs=1.0)


def test_crossing_polygon_relate_centroid_bounds_point_on_surface() -> None:
    poly = _crossing_band_polygon()
    split = poly.to_space(gm.Space(crs=4326, model='planar'))
    box = gm.box(172, 42, 178, 48, space=gm.Space(crs=4326, model='chart'))
    assert gm.relate(poly, box) == gm.relate(
        split, box.to_space(gm.Space(crs=4326, model='planar'))
    )
    centroid_lon = poly.centroid().x
    assert abs(centroid_lon) >= 170.0
    assert abs(centroid_lon) <= 180.0
    pos_lon = poly.point_on_surface().x
    assert pos_lon >= 170.0 or pos_lon <= -170.0
    assert poly.bounds == (170.0, 40.0, -170.0, 50.0)


def test_crossing_polygon_intersection_with_box_scalar_and_array() -> None:
    poly = _crossing_band_polygon()
    split = poly.to_space(gm.Space(crs=4326, model='planar'))
    east_rect = (172, 42, 178, 48)
    assert gm.intersection(poly, box_in_frame(poly, east_rect)).area == pytest.approx(
        gm.intersection(split, box_in_frame(split, east_rect)).area
    )
    rows = gm.GeometryArray([split, split])
    east_clips = gm.intersection(rows, box_in_frame(rows, east_rect))
    assert east_clips[0].area == pytest.approx(
        gm.intersection(poly, box_in_frame(poly, east_rect)).area
    )
    assert east_clips[0].area == pytest.approx(east_clips[1].area)
    cross_rect = (175, 42, -175, 48)
    cross_clip = gm.intersection(poly, box_in_frame(poly, cross_rect))
    half_union = gm.union(
        gm.intersection(poly, box_in_frame(poly, (175, 42, 180, 48))),
        gm.intersection(poly, box_in_frame(poly, (-180, 42, -175, 48))),
    )
    assert cross_clip.area == pytest.approx(half_union.area)
    single_row = gm.GeometryArray([poly])
    cross_rows = gm.intersection(single_row, box_in_frame(single_row, cross_rect))
    half_rows = gm.intersection(
        single_row, box_in_frame(single_row, (175, 42, 180, 48))
    )
    west_rows = gm.intersection(
        single_row, box_in_frame(single_row, (-180, 42, -175, 48))
    )
    assert cross_rows[0].area == pytest.approx(
        gm.union(half_rows[0], west_rows[0]).area
    )


def test_geographic_intersection_with_box_canonical_boundaries_match_scalar_and_array() -> (
    None
):
    cases = [
        (
            gm.LineString([(-2, 0), (2, 0)], space=gm.Space(crs=4326, model='chart')),
            (-1, -1, 1, 1),
            gm.LineString([(-1, 0), (1, 0)], space=gm.Space(crs=4326, model='chart')),
        ),
        (
            gm.LineString(
                [(175, 0), (-175, 0)], space=gm.Space(crs=4326, model='chart')
            ),
            (170, -1, -170, 1),
            gm.LineString(
                [(175, 0), (-175, 0)], space=gm.Space(crs=4326, model='chart')
            ),
        ),
        (
            gm.LineString([(-10, 0), (10, 0)], space=gm.Space(crs=4326, model='chart')),
            (-180, -1, 180, 1),
            gm.LineString([(-10, 0), (10, 0)], space=gm.Space(crs=4326, model='chart')),
        ),
        (
            gm.LineString(
                [(180, -2), (180, 2)], space=gm.Space(crs=4326, model='chart')
            ),
            (180, -1, 180, 1),
            gm.LineString(
                [(180, -1), (180, 1)], space=gm.Space(crs=4326, model='chart')
            ),
        ),
    ]
    for shape, rect, expected in cases:
        assert gm.equals(gm.intersection(shape, box_in_frame(shape, rect)), expected)
        rows = gm.GeometryArray([shape])
        result = gm.intersection(rows, box_in_frame(rows, rect))
        assert gm.equals(result[0], expected)


def test_geographic_intersection_with_box_resolves_longitude_and_pole_aliases() -> None:
    noncanonical = gm.Point(360, 0, space=gm.Space(crs=4326, model='chart'))
    pole = gm.Point(0, 90, space=gm.Space(crs=4326, model='chart'))
    cases = [
        (
            noncanonical,
            (-1, -1, 1, 1),
            gm.Point(0, 0, space=gm.Space(crs=4326, model='chart')),
        ),
        (
            pole,
            (10, 80, 20, 90),
            gm.Point(10, 90, space=gm.Space(crs=4326, model='chart')),
        ),
        (
            gm.LineString(
                [(170, 0), (-170, 0)], space=gm.Space(crs=4326, model='chart')
            ),
            (175, -1, 180, 1),
            gm.LineString(
                [(175, 0), (180, 0)], space=gm.Space(crs=4326, model='chart')
            ),
        ),
        (
            gm.Point(0, 0, space=gm.Space(crs=4326, model='chart')),
            (-1, -1, 1, 1),
            gm.Point(0, 0, space=gm.Space(crs=4326, model='chart')),
        ),
    ]
    for shape, rect, expected in cases:
        clipped = gm.intersection(shape, box_in_frame(shape, rect))
        assert gm.equals(clipped, expected)
        rows = gm.GeometryArray([shape])
        assert gm.equals(gm.intersection(rows, box_in_frame(rows, rect))[0], expected)


def test_geographic_boxes_select_wrapped_and_full_period_intervals() -> None:
    space = gm.Space(crs=4326, model='chart')
    line = gm.LineString([(-175, 0), (0, 0), (175, 0)], space=space)
    wrapped = gm.box(170, -1, -170, 1, space=space)
    full_band = gm.box(-180, -1, 180, 1, space=space)
    assert wrapped.bounds == (170, -1, -170, 1)
    assert full_band.bounds == (-180, -1, 180, 1)
    assert full_band.is_valid
    assert gm.equals(
        gm.intersection(line, wrapped),
        gm.MultiLineString(
            [[(-175, 0), (-170, 0)], [(170, 0), (175, 0)]],
            space=space,
        ),
    )
    assert gm.equals(gm.intersection(line, full_band), line)
    assert not gm.intersects(full_band, gm.Point(0, 2, space=space))


def test_geographic_box_rejects_unordered_latitudes() -> None:
    with pytest.raises(ValueError, match='box miny'):
        gm.box(-1, 1, 1, -1, space=gm.Space(crs=4326, model='chart'))


def test_grad_seam_box_intersection_matches_scalar_and_array_paths() -> None:
    point = gm.Point(195, 0, space=gm.Space(crs=4807, model='chart'))
    rect = (190, -1, -190, 1)
    window = gm.box(*rect, space=point.space)

    scalar = gm.intersection(point, window)
    assert scalar.to_wkb() == point.to_wkb()
    assert gm.equals(scalar, point)

    mixed = gm.GeometryArray([
        point,
        gm.LineString([(-199, 0), (199, 0)], space=gm.Space(crs=4807, model='chart')),
    ])[0:1]
    mixed_result = gm.intersection(mixed, box_in_frame(mixed, rect))[0]
    assert mixed_result.to_wkb() == point.to_wkb()

    packed_rows = gm.GeometryArray([point])
    packed = gm.intersection(packed_rows, box_in_frame(packed_rows, rect))[0]
    assert packed.to_wkb() == point.to_wkb()

    window_rows = gm.boxes([190], [-1], [-190], [1], space=point.space)
    assert gm.equals(window_rows[0], window)

    with pytest.raises(ValueError, match='geographic rectangle bounds'):
        gm.intersection(point, box_in_frame(point, (201, -1, 190, 1)))
    with pytest.raises(ValueError, match='geographic rectangle bounds'):
        gm.box(201, -1, 190, 1, space=gm.Space(crs=4807, model='chart'))
    with pytest.raises(ValueError, match='geographic rectangle bounds'):
        gm.intersection(point, box_in_frame(point, (190, -1, -190, 101)))


def test_packed_geographic_intersection_preserves_canonical_rows_and_missingness() -> (
    None
):
    canonical_line = gm.LineString(
        [(-2, 0), (0, 0), (2, 0)], space=gm.Space(crs=4326, model='chart')
    )
    canonical_expected = gm.LineString(
        [(-1, 0), (0, 0), (1, 0)], space=gm.Space(crs=4326, model='chart')
    )
    first_row = gm.GeometryArray([canonical_line])
    assert gm.equals(
        gm.intersection(first_row, box_in_frame(first_row, (-1, -1, 1, 1)))[0],
        canonical_expected,
    )

    rows = gm.GeometryArray([
        canonical_line,
        gm.LineString([], space=gm.Space(crs=4326, model='chart')),
        canonical_line,
    ])
    masked_rows = rows._with_missing([False, False, True])
    rows = gm.intersection(masked_rows, box_in_frame(masked_rows, (-1, -1, 1, 1)))
    assert gm.equals(rows[0], canonical_expected)
    assert rows[1].to_wkt() == 'LINESTRING EMPTY'
    assert rows[2] is None


def test_crossing_line_and_multiline_predicates_and_planar_ops() -> None:
    """Chart predicates keep seam identity; planar hulls keep literal paths."""
    line = gm.LineString(
        [(170, 10), (-170, 10)], space=gm.Space(crs=4326, model='chart')
    )
    meridian = gm.LineString(
        [(180, 0), (180, 20)], space=gm.Space(crs=4326, model='chart')
    )
    assert gm.intersects(line, meridian)
    assert gm.distance(line, meridian) == 0.0
    multi = gm.MultiLineString(
        [[(170, 10), (-170, 10)], [(0, 0), (1, 1)]],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert gm.intersects(multi, meridian)
    assert multi.length > 0.0
    planar = gm.Space(crs=4326, model='planar')
    planar_line = line.with_space(planar, overwrite=True)
    assert planar_line.simplify(1.0, metric='cartesian').to_wkt() == (
        'LINESTRING (170 10, -170 10)'
    )
    hull = planar_line.convex_hull()
    assert gm.covers(hull, gm.Point(0, 10, space=planar))
    assert not gm.covers(hull, gm.Point(180, 10, space=planar))


def test_crossing_line_geographic_distance_to_seam_is_zero() -> None:
    crossing = gm.LineString(
        [(170, 10), (-170, 10)], space=gm.Space(crs=4326, model='chart')
    )
    seam = gm.LineString([(180, 0), (180, 20)], space=gm.Space(crs=4326, model='chart'))
    assert gm.distance(crossing, seam) == 0.0


def test_geodesic_distance_measures_split_crossing_polygons() -> None:
    split = _crossing_band_polygon().to_space(gm.Space(crs=4326, model='planar'))
    east_lobe = gm.box(172, 42, 178, 48, space=gm.Space(crs=4326, model='planar'))
    inside = gm.Point(175, 45, space=gm.Space(crs=4326, model='planar'))
    assert gm.distance(split, east_lobe) == 0.0
    assert gm.dwithin(split, east_lobe, 0.0)
    assert gm.distance(split, inside) == 0.0
    assert gm.dwithin(split, inside, 0.0)
    planar = gm.Space(crs=4326, model='planar')
    planar_split = split.with_space(planar, overwrite=True)
    planar_lobe = east_lobe.with_space(planar, overwrite=True)
    planar_inside = inside.with_space(planar, overwrite=True)
    assert gm.distance(planar_split, planar_lobe, metric='cartesian') == 0.0
    assert gm.distance(planar_split, planar_inside, metric='cartesian') == 0.0


def test_geodesic_distance_measures_unsplit_crossing_polygon() -> None:
    poly = _crossing_band_polygon()
    inside = gm.Point(175, 45, space=gm.Space(crs=4326, model='chart'))
    east_lobe = gm.box(172, 42, 178, 48, space=gm.Space(crs=4326, model='chart'))
    assert gm.distance(poly, inside) == 0.0
    assert gm.distance(poly, east_lobe) == 0.0
    assert gm.dwithin(poly, inside, 0.0)
    assert gm.dwithin(poly, east_lobe, 0.0)


def test_nad83_crossing_polygon_predicates_match_split_form() -> None:
    """EPSG:4269 shares the antimeridian predicate frame with WGS84."""
    poly = _crossing_band_polygon(crs=4269)
    split = poly.to_space(gm.Space(crs=4269, model='planar'))
    pt = gm.Point(175, 45, space=gm.Space(crs=4269, model='chart'))
    assert gm.contains(poly, pt) == gm.contains(
        split, pt.to_space(gm.Space(crs=4269, model='planar'))
    )
    assert gm.intersects(
        poly, gm.box(172, 42, 178, 48, space=gm.Space(crs=4269, model='chart'))
    ) == gm.intersects(
        split, gm.box(172, 42, 178, 48, space=gm.Space(crs=4269, model='planar'))
    )


@pytest.mark.parametrize(
    'base_latitude',
    [
        pytest.param(0.0, id='equator'),
        pytest.param(40.0, id='mid-latitude'),
    ],
)
def test_thin_crossing_band_split_preserves_chart_area_and_support(
    base_latitude: float,
) -> None:
    height = 1e-8
    polygon = gm.Polygon(
        [
            (170.0, base_latitude),
            (-170.0, base_latitude),
            (-170.0, base_latitude + height),
            (170.0, base_latitude + height),
            (170.0, base_latitude),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    split = polygon.to_space(gm.Space(crs=4326, model='planar'))
    parts = list(split.parts)
    unwrapped_width = 20.0
    # The analytic rectangle uses the stored binary64 endpoint height, not
    # the decimal request that may round at a nonzero base latitude.
    represented_height = (base_latitude + height) - base_latitude
    expected_piece_area = unwrapped_width * represented_height / 2.0
    planar = gm.Space(crs=4326, model='planar')
    planar_parts = [part.with_space(planar, overwrite=True) for part in parts]
    planar_split = split.with_space(planar, overwrite=True)

    assert len(parts) == 2
    assert gm.area(planar_parts[0], metric='cartesian') == expected_piece_area
    assert gm.area(planar_parts[1], metric='cartesian') == expected_piece_area
    assert gm.area(planar_split, metric='cartesian') == (
        unwrapped_width * represented_height
    )
    assert polygon.bounds == (170.0, base_latitude, -170.0, base_latitude + height)
    assert split.bounds == (
        -180.0,
        base_latitude,
        180.0,
        base_latitude + height,
    )
    for longitude in (175.0, -175.0, 180.0, -180.0):
        point = gm.Point(
            longitude,
            base_latitude + height / 2.0,
            space=gm.Space(crs=4326, model='chart'),
        )
        assert gm.contains(polygon, point)
        planar_point = point.to_space(planar)
        if abs(planar_point.x) == 180.0:
            assert gm.covers(split, planar_point)
        else:
            assert gm.contains(split, planar_point)


def test_spatial_index_handles_crossing_geographic() -> None:
    poly = _crossing_band_polygon()
    idx = gm.SpatialIndex(
        gm.GeometryArray(
            [poly, gm.box(0, 0, 10, 10, space=gm.Space(crs=4326, model='chart'))],
            space=gm.Space(crs=4326, model='chart'),
        )
    )
    assert sorted(
        idx.query(
            gm.Point(175, 45, space=gm.Space(crs=4326, model='chart')),
            predicate='intersects',
        )
    ) == [0]
    assert (
        sorted(
            idx.query(
                gm.Point(0, 45, space=gm.Space(crs=4326, model='chart')),
                predicate='intersects',
            )
        )
        == []
    )
    assert sorted(
        idx.query(
            gm.box(172, 42, 178, 48, space=gm.Space(crs=4326, model='chart')),
            predicate='intersects',
        )
    ) == [0]
    assert (
        sorted(
            idx.query(
                gm.box(-10, 40, 10, 50, space=gm.Space(crs=4326, model='chart')),
                predicate='intersects',
            )
        )
        == []
    )
    east = gm.SpatialIndex(
        gm.GeometryArray(
            [gm.box(174, 42, 178, 48, space=gm.Space(crs=4326, model='chart'))],
            space=gm.Space(crs=4326, model='chart'),
        )
    )
    assert sorted(east.query(poly, predicate='intersects')) == [0]


def test_prepared_geometry_handles_crossing_geographic() -> None:
    poly = _crossing_band_polygon()
    assert (
        gm.contains(poly, gm.Point(175, 45, space=gm.Space(crs=4326, model='chart')))
        is True
    )
    assert (
        gm.contains(poly, gm.Point(0, 45, space=gm.Space(crs=4326, model='chart')))
        is False
    )
    probes = gm.GeometryArray(
        [
            gm.Point(175, 45, space=gm.Space(crs=4326, model='chart')),
            gm.Point(0, 45, space=gm.Space(crs=4326, model='chart')),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert [bool(x) for x in gm.contains(poly, probes)] == [True, False]


def test_spatial_index_handles_pole_enclosing_geographic() -> None:
    hex_north = gm.Polygon(
        [(0, 80), (60, 80), (120, 80), (180, 80), (-120, 80), (-60, 80)],
        space=gm.Space(crs=4326, model='chart'),
    )
    idx = gm.SpatialIndex(
        gm.GeometryArray(
            [hex_north, gm.Point(1, 1, space=gm.Space(crs=4326, model='chart'))],
            space=gm.Space(crs=4326, model='chart'),
        )
    )
    assert sorted(
        idx.query(
            gm.Point(0, 90, space=gm.Space(crs=4326, model='chart')),
            predicate='intersects',
        )
    ) == [0]
    assert (
        sorted(
            idx.query(
                gm.Point(0, -90, space=gm.Space(crs=4326, model='chart')),
                predicate='intersects',
            )
        )
        == []
    )


def _crossing_band() -> 'gm.Polygon':
    return gm.Polygon(
        [(170, -10), (-170, -10), (-170, 10), (170, 10)],
        space=gm.Space(crs=4326, model='chart'),
    )


def _pole_ring() -> 'gm.Polygon':
    return gm.Polygon(
        [(-179, 80), (-120, 80), (-60, 80), (0, 80), (60, 80), (120, 80), (179, 80)],
        space=gm.Space(crs=4326, model='chart'),
    )


def _latitude_ring(latitude: float) -> list[tuple[float, float]]:
    return [
        (0, latitude),
        (60, latitude),
        (120, latitude),
        (180, latitude),
        (-120, latitude),
        (-60, latitude),
    ]


def test_xy_predicates_handle_antimeridian() -> None:
    poly = _crossing_band()
    for x, y in [(178, 0), (-178, 0), (175, 5)]:
        assert gm.contains(poly, x=x, y=y) == gm.contains(
            poly, gm.Point(x, y, space=gm.Space(crs=4326, model='chart'))
        )
        assert gm.intersects(poly, x=x, y=y) == gm.intersects(
            poly, gm.Point(x, y, space=gm.Space(crs=4326, model='chart'))
        )
    assert not gm.contains(poly, x=0, y=0)
    assert list(gm.contains(poly, x=[178, 0, -178], y=[0, 0, 0])) == [True, False, True]
    assert gm.contains(poly, x=178, y=0)


def test_vertex_at_pole_predicates_are_consistent() -> None:
    tri = gm.Polygon(
        [(-10, 80), (10, 80), (0, 90)], space=gm.Space(crs=4326, model='chart')
    )
    pole = gm.Point(0, 90, space=gm.Space(crs=4326, model='chart'))
    assert gm.intersects(tri, pole) and gm.covers(tri, pole) and gm.touches(tri, pole)
    assert not gm.contains(tri, pole) and (not gm.disjoint(tri, pole))
    assert gm.intersects(
        tri, gm.Point(180, 90, space=gm.Space(crs=4326, model='chart'))
    )
    ring = _pole_ring()
    assert gm.contains(ring, pole) and (not gm.touches(ring, pole))
    collection = gm.GeometryCollection(
        [ring, tri], space=gm.Space(crs=4326, model='chart')
    )
    assert gm.contains(collection, pole)
    assert not gm.touches(collection, pole)

    # The polar enclosure shortcut is areal-only: it must not intercept the
    # ordinary point kernel for a non-areal container.
    assert gm.intersects(pole, pole)
    assert not gm.disjoint(pole, pole)
    assert gm.contains(pole, pole)
    assert gm.covers(pole, pole)
    assert not gm.touches(pole, pole)


def test_xy_predicates_match_full_topology_at_poles() -> None:
    cap = gm.Polygon(_latitude_ring(80), space=gm.Space(crs=4326, model='chart'))
    for longitude in (0.0, 180.0, -180.0):
        pole = gm.Point(longitude, 90, space=gm.Space(crs=4326, model='chart'))
        assert gm.contains(cap, x=longitude, y=90) == gm.contains(cap, pole) is True
        assert gm.intersects(cap, x=longitude, y=90) == gm.intersects(cap, pole) is True
        assert gm.contains(cap, x=longitude, y=90) is True
        assert gm.intersects(cap, x=longitude, y=90) is True

    boundary = gm.Polygon(
        [(-10, 80), (10, 80), (0, 90)], space=gm.Space(crs=4326, model='chart')
    )
    for longitude in (0.0, 180.0, -180.0):
        assert gm.contains(boundary, x=longitude, y=90) is False
        assert gm.intersects(boundary, x=longitude, y=90) is True
        assert gm.contains(boundary, x=longitude, y=90) is False
        assert gm.intersects(boundary, x=longitude, y=90) is True


def test_polar_prepared_and_free_point_batches_keep_original_topology() -> None:
    cap = gm.Polygon(_latitude_ring(80), space=gm.Space(crs=4326, model='chart'))
    probes = gm.GeometryArray(
        [
            gm.Point(0, 90, space=gm.Space(crs=4326, model='chart')),
            gm.Point(0, 85, space=gm.Space(crs=4326, model='chart')),
            None,
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    for evaluate in (gm.contains, gm.intersects, gm.covers):
        np.testing.assert_array_equal(evaluate(cap, probes), [True, True, False])
    for name in ('contains', 'intersects', 'covers'):
        np.testing.assert_array_equal(
            getattr(gm, name)(cap, probes), [True, True, False]
        )


def test_xy_pole_broadcast_array_and_missing_rows() -> None:
    north = gm.Polygon(_latitude_ring(80), space=gm.Space(crs=4326, model='chart'))
    south = gm.Polygon(
        _latitude_ring(-80)[::-1],
        space=gm.Space(crs=4326, model='chart'),
    )
    annulus = gm.Polygon(
        _latitude_ring(70),
        holes=[_latitude_ring(80)[::-1]],
        space=gm.Space(crs=4326, model='chart'),
    )
    rows = gm.GeometryArray(
        [north, south, None, annulus], space=gm.Space(crs=4326, model='chart')
    )

    np.testing.assert_array_equal(
        gm.contains(rows, x=[0, 0, 0, 180], y=[90, -90, 90, 75]),
        [True, True, False, True],
    )
    np.testing.assert_array_equal(
        gm.intersects(rows, x=[0, 0, 0, 180], y=[90, -90, 90, 75]),
        [True, True, False, True],
    )
    np.testing.assert_array_equal(
        gm.contains(rows, x=0, y=90), [True, False, False, False]
    )
    np.testing.assert_array_equal(
        gm.contains(rows, x=[0, 180, 0, 180], y=90),
        [True, False, False, False],
    )
    probes = gm.GeometryArray(
        [
            gm.Point(0, 90, space=gm.Space(crs=4326, model='chart')),
            gm.Point(0, -90, space=gm.Space(crs=4326, model='chart')),
            gm.Point(0, 90, space=gm.Space(crs=4326, model='chart')),
            gm.Point(180, 75, space=gm.Space(crs=4326, model='chart')),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    np.testing.assert_array_equal(gm.contains(rows, probes), [True, True, False, True])
    np.testing.assert_array_equal(
        gm.intersects(rows, probes), [True, True, False, True]
    )


def test_polar_annulus_split_membership_bounds_and_index() -> None:
    cap = gm.Polygon(_latitude_ring(80), space=gm.Space(crs=4326, model='chart'))
    annulus = gm.Polygon(
        _latitude_ring(70),
        holes=[_latitude_ring(80)[::-1]],
        space=gm.Space(crs=4326, model='chart'),
    )
    split = annulus.to_space(gm.Space(crs=4326, model='planar'))
    assert split.is_valid
    assert annulus.bounds == (-180.0, 70.0, 180.0, 80.0)

    for longitude in (0.0, 180.0, -180.0):
        for latitude, expected in ((89.0, False), (75.0, True), (65.0, False)):
            point = gm.Point(
                longitude, latitude, space=gm.Space(crs=4326, model='chart')
            )
            assert gm.contains(annulus, point) is expected
            planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
            if abs(longitude) == 180.0 and expected:
                assert gm.covers(split, planar_point)
            else:
                assert gm.contains(split, planar_point) is expected
            assert gm.contains(annulus, x=longitude, y=latitude) is expected
            if abs(longitude) != 180.0 or not expected:
                assert gm.contains(split, x=longitude, y=latitude) is expected
        for latitude in (70.0, 80.0):
            point = gm.Point(
                longitude, latitude, space=gm.Space(crs=4326, model='chart')
            )
            assert not gm.contains(annulus, point)
            planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
            assert not gm.contains(split, planar_point)
            assert gm.intersects(annulus, point)
            assert gm.intersects(split, planar_point)
            assert not gm.contains(annulus, x=longitude, y=latitude)
            assert not gm.contains(split, x=longitude, y=latitude)
            assert gm.intersects(annulus, x=longitude, y=latitude)
            assert gm.intersects(split, x=longitude, y=latitude)

    index = gm.SpatialIndex([cap, annulus])
    assert list(
        index.query(
            gm.Point(180, 89, space=gm.Space(crs=4326, model='chart')),
            predicate='intersects',
        )
    ) == [0]
    assert list(
        index.query(
            gm.Point(180, 75, space=gm.Space(crs=4326, model='chart')),
            predicate='intersects',
        )
    ) == [1]
    assert list(
        index.query(
            gm.Point(0, 75, space=gm.Space(crs=4326, model='chart')),
            predicate='intersects',
        )
    ) == [1]


@pytest.mark.parametrize(
    (
        'shell_latitude',
        'hole_latitude',
        'inside_latitude',
        'hole_probe',
        'outside_latitude',
    ),
    [
        (70.0, 80.0, 75.0, 85.0, 65.0),
        (60.0, 75.0, 67.5, 80.0, 50.0),
    ],
    ids=['70-80', '60-75'],
)
@pytest.mark.parametrize('south', [False, True], ids=['north', 'south'])
def test_polar_annulus_split_preserves_chart_area_length_and_membership(
    shell_latitude: float,
    hole_latitude: float,
    inside_latitude: float,
    hole_probe: float,
    outside_latitude: float,
    *,
    south: bool,
) -> None:
    direction = -1.0 if south else 1.0
    winding = -1 if south else 1
    annulus = gm.Polygon(
        _latitude_ring(direction * shell_latitude)[::winding],
        holes=[_latitude_ring(direction * hole_latitude)[::-winding]],
        space=gm.Space(crs=4326, model='chart'),
    )
    split = annulus.to_space(gm.Space(crs=4326, model='planar'))

    assert annulus.is_valid
    assert split.is_valid
    assert split.area == pytest.approx(annulus.area, rel=1e-15)
    source_perimeter = _wgs84_parallel_length(shell_latitude, 360.0) + (
        _wgs84_parallel_length(hole_latitude, 360.0)
    )
    assert annulus.length == pytest.approx(source_perimeter, rel=0.0, abs=0.01)
    assert split.length == pytest.approx(
        source_perimeter + 2 * _wgs84_meridian_length(shell_latitude, hole_latitude),
        rel=0.0,
        abs=0.01,
    )
    for longitude in (0.0, 180.0, -180.0):
        for latitude, expected in (
            (direction * inside_latitude, True),
            (direction * hole_probe, False),
            (direction * outside_latitude, False),
        ):
            point = gm.Point(
                longitude, latitude, space=gm.Space(crs=4326, model='chart')
            )
            assert gm.contains(annulus, point) is expected
            planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
            if abs(longitude) == 180.0 and expected:
                assert gm.covers(split, planar_point)
            else:
                assert gm.contains(split, planar_point) is expected
            assert gm.contains(annulus, x=longitude, y=latitude) is expected
            if abs(longitude) != 180.0 or not expected:
                assert gm.contains(split, x=longitude, y=latitude) is expected


def test_split_seam_donut_preserves_area_and_membership() -> None:
    # Existing seam vertices keep the split on the source chart edges.
    shell = [(160, -20), (180, -20), (-160, -20), (-160, 20), (180, 20), (160, 20)]
    hole = [(170, -5), (180, -5), (-170, -5), (-170, 5), (180, 5), (170, 5)]
    donut = gm.Polygon(
        shell, holes=[hole[::-1]], space=gm.Space(crs=4326, model='chart')
    )
    split = donut.to_space(gm.Space(crs=4326, model='planar'))

    assert donut.is_valid
    assert split.is_valid
    assert split.area == pytest.approx(donut.area, rel=1e-15)
    source_perimeter = (
        2 * _wgs84_parallel_length(20.0, 40.0)
        + 2 * _wgs84_meridian_length(-20.0, 20.0)
        + 2 * _wgs84_parallel_length(5.0, 20.0)
        + 2 * _wgs84_meridian_length(-5.0, 5.0)
    )
    assert donut.length == pytest.approx(source_perimeter, rel=0.0, abs=0.01)
    assert split.length == pytest.approx(
        source_perimeter + 4 * _wgs84_meridian_length(5.0, 20.0),
        rel=0.0,
        abs=0.01,
    )
    for longitude, latitude, expected in (
        (180.0, 0.0, False),
        (-180.0, 0.0, False),
        (165.0, 0.0, True),
        (-165.0, 0.0, True),
        (180.0, 10.0, True),
        (-180.0, 10.0, True),
        (155.0, 0.0, False),
        (-155.0, 0.0, False),
    ):
        point = gm.Point(longitude, latitude, space=gm.Space(crs=4326, model='chart'))
        assert gm.contains(donut, point) is expected
        planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
        if abs(longitude) == 180.0 and expected:
            assert gm.covers(split, planar_point)
        else:
            assert gm.contains(split, planar_point) is expected
        assert gm.contains(donut, x=longitude, y=latitude) is expected
        if abs(longitude) != 180.0 or not expected:
            assert gm.contains(split, x=longitude, y=latitude) is expected


def test_split_polar_annulus_carries_resolvable_zm() -> None:
    longitudes = (0, 60, 120, 180, -120, -60)
    shell = [(longitude, 70, 5, 50) for longitude in longitudes]
    hole = [(longitude, 80, 5, 50) for longitude in reversed(longitudes)]
    annulus = gm.Polygon(shell, holes=[hole], space=gm.Space(crs=4326, model='chart'))
    split = annulus.to_space(gm.Space(crs=4326, model='planar'))
    coordinates = np.asarray(split.coords, dtype=np.float64)

    assert annulus.is_valid
    assert split.is_valid
    assert split.coordinate_axes == 'XYZM'
    assert split.area == annulus.area
    np.testing.assert_array_equal(
        coordinates[:, 2:], np.tile([5.0, 50.0], (len(coordinates), 1))
    )


def test_geographic_validation_and_repair_use_normalized_topology() -> None:
    shell = _latitude_ring(70)
    hole = list(reversed(_latitude_ring(80)))
    planar = gm.Polygon(shell, holes=[hole])
    annulus = gm.Polygon(shell, holes=[hole], space=gm.Space(crs=4326, model='chart'))

    # Frame semantics are deliberate and cache-safe: the same stored
    # coordinates are invalid in a planar frame but form a valid geographic
    # annulus once the antimeridian and polar hole are normalized.
    assert not planar.is_valid
    assert not planar.is_simple
    assert not planar.validate().is_valid
    assert annulus.is_valid
    assert annulus.is_simple
    assert annulus.validate().is_valid
    assert gm.require(annulus, crs=4326).to_wkt() == annulus.to_wkt()
    with pytest.raises(gm.InvalidGeometryError, match='self-intersection'):
        gm.require(planar)

    # A full Space change selects the Chart annulus semantics; clearing the CRS
    # from Chart would create an invalid Space.
    chart = gm.Space(crs=4326, model='chart')
    assert planar.with_space(chart).is_valid
    with pytest.raises(
        ValueError,
        match='chart and spherical geometry models require a geographic CRS',
    ):
        annulus.with_space(annulus.space.__replace__(crs=None, epoch=None))
    planar_rows = gm.GeometryArray([planar])
    np.testing.assert_array_equal(planar_rows.is_valid, [False])
    np.testing.assert_array_equal(
        planar_rows.with_space(chart).is_valid,
        [True],
    )

    repaired = annulus.make_valid()
    report_repaired = annulus.make_valid()
    snapped = annulus.snap_to_grid(1, repair=True)
    for unchanged in (repaired, report_repaired, snapped):
        assert unchanged.to_wkt() == annulus.to_wkt()
        assert unchanged.crs == annulus.crs
        assert unchanged.is_valid

    assert len(annulus.self_intersections()) == 0
    assert len(planar.self_intersections()) > 0

    rows = gm.GeometryArray([annulus, annulus], space=gm.Space(crs=4326, model='chart'))
    np.testing.assert_array_equal(rows.is_valid, [True, True])
    np.testing.assert_array_equal(rows.is_simple, [True, True])
    assert all(report is not None and report.is_valid for report in rows.validate())
    assert rows.make_valid().to_wkt() == rows.to_wkt()
    assert [len(group) for group in rows.self_intersections()] == [0, 0]
    missing = gm.GeometryArray([annulus, None], space=gm.Space(crs=4326, model='chart'))
    np.testing.assert_array_equal(missing.is_valid, [True, False])
    assert missing.validate()[0] is not None and missing.validate()[0].is_valid
    assert missing.validate()[1] is None
    assert missing.make_valid()[1] is None

    ring = gm.LineString([*shell, shell[0]], space=gm.Space(crs=4326, model='chart'))
    assert ring.is_closed and ring.is_simple and ring.is_ring
    assert len(ring.self_intersections()) == 0


def test_geographic_validation_does_not_hide_an_outside_crossing_hole() -> None:
    shell = [(170, -10), (-170, -10), (-170, 10), (170, 10), (170, -10)]
    outside_hole = [(170, 20), (-170, 20), (-170, 30), (170, 30), (170, 20)]
    invalid = gm.Polygon(
        shell, holes=[outside_hole[::-1]], space=gm.Space(crs=4326, model='chart')
    )

    assert not invalid.is_valid
    report = invalid.validate()
    assert not report.is_valid
    assert report.reason is not None and 'not contained' in report.reason
    with pytest.raises(gm.InvalidGeometryError, match='not contained'):
        gm.require(invalid, crs=4326)

    # Repair may deliberately use the same set-difference assembly to discard
    # the outside hole; validation itself must never do that implicitly.
    repaired = invalid.make_valid()
    assert repaired.is_valid
    assert gm.equals(
        repaired, gm.Polygon(shell, space=gm.Space(crs=4326, model='chart'))
    )

    nested_holes = gm.Polygon(
        _latitude_ring(60),
        holes=[_latitude_ring(70)[::-1], _latitude_ring(80)[::-1]],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert not nested_holes.is_valid
    nested_report = nested_holes.validate()
    assert (
        nested_report.reason is not None
        and 'intersect on an area' in nested_report.reason
    )

    shared_edge_hole = [(170, -10), (-170, -10), (-170, 0), (170, 0), (170, -10)]
    shared_edge = gm.Polygon(
        shell, holes=[shared_edge_hole], space=gm.Space(crs=4326, model='chart')
    )
    assert not shared_edge.is_valid
    shared_report = shared_edge.validate()
    assert shared_report.reason is not None and 'on a line' in shared_report.reason

    invalid = gm.Polygon(
        [(160, 0), (170, 10), (160, 10), (170, 0), (-170, 5)],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert not invalid.is_valid
    assert not invalid.is_simple
    assert not invalid.validate().is_valid
    assert len(invalid.self_intersections()) > 0
    assert invalid.make_valid().is_valid

    annulus = gm.Polygon(
        _latitude_ring(70),
        holes=[_latitude_ring(80)[::-1]],
        space=gm.Space(crs=4326, model='chart'),
    )
    mixed = gm.GeometryArray(
        [annulus, invalid], space=gm.Space(crs=4326, model='chart')
    )
    np.testing.assert_array_equal(mixed.is_valid, [True, False])
    repaired_mixed = mixed.make_valid()
    np.testing.assert_array_equal(repaired_mixed.is_valid, [True, True])
    assert repaired_mixed[0].to_wkt() == annulus.to_wkt()

    crossing = gm.Polygon(
        [(170, 0), (-170, 0), (170, 10), (-170, 10), (175, 5)],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert not crossing.is_valid
    repaired = crossing.make_valid()
    assert repaired.is_valid and repaired.space == crossing.space
    # In the continuous 170..190 chart the sides cross at (178, 6).
    # Both lobes survive; neither the notch nor the far side is filled.
    for x, y, inside in [
        (178, 1, True),
        (-179, 8, True),
        (171, 5, False),
        (0, 5, False),
    ]:
        assert gm.covers(repaired, gm.Point(x, y, space=crossing.space)) == inside


def test_artificial_seam_is_not_a_topological_boundary() -> None:
    crossing = gm.LineString(
        [(170, 0), (-170, 0)], space=gm.Space(crs=4326, model='chart')
    )
    endpoint = gm.LineString(
        [(170, 0), (180, 0)], space=gm.Space(crs=4326, model='chart')
    )
    for longitude in (180.0, -180.0):
        point = gm.Point(longitude, 0, space=gm.Space(crs=4326, model='chart'))
        assert gm.contains(crossing, point)
        assert not gm.touches(crossing, point)
        assert gm.contains(crossing, x=longitude, y=0)
    assert gm.covers(
        endpoint, gm.Point(180, 0, space=gm.Space(crs=4326, model='chart'))
    )
    assert gm.touches(
        endpoint, gm.Point(180, 0, space=gm.Space(crs=4326, model='chart'))
    )
    assert not gm.contains(endpoint, x=180, y=0)


def test_derived_points_and_bounds_handle_pole_enclosure() -> None:
    ring = _pole_ring()
    assert gm.contains(ring, ring.point_on_surface())
    assert gm.contains(ring, ring.centroid())
    bounds = ring.bounds
    assert bounds is not None and bounds[3] == 90.0
    band = _crossing_band()
    assert gm.contains(band, band.point_on_surface())


def test_geodesic_shortest_line_uses_crossing_polygon_boundary() -> None:
    poly = _crossing_band()
    probe = gm.Point(179, 12, space=gm.Space(crs=4326, model='chart'))
    left, right = gm.nearest_points(poly, probe)
    assert left.y == 10.0
    assert 170.0 <= left.x <= 180.0
    assert (right.x, right.y) == (probe.x, probe.y)

    geod = Geod(ellps='WGS84')
    sampled_minimum = min(
        geod.inv(179.0, 12.0, 170.0 + 20.0 * step / 4096.0, 10.0)[2]
        for step in range(4097)
    )
    witnesses = (
        gm.shortest_line(poly, probe),
        gm.shortest_line(
            poly.to_space(gm.Space(crs=4326, model='planar')),
            probe.to_space(gm.Space(crs=4326, model='planar')),
        ),
        gm.shortest_line(gm.GeometryArray([poly]), probe)[0],
    )
    for shortest in witnesses:
        (lon, lat), (query_lon, query_lat) = list(shortest.coords)
        assert lat == 10.0
        assert 170.0 <= lon <= 180.0
        assert (query_lon, query_lat) == (probe.x, probe.y)
        assert geod.inv(probe.x, probe.y, lon, lat)[2] <= sampled_minimum


def test_zm_polygon_crossing_antimeridian_overlay() -> None:
    zp = gm.from_wkt(
        'POLYGON Z ((179 -1 5, -179 -1 5, -179 1 5, 179 1 5, 179 -1 5))',
        crs=4326,
        model='chart',
    )
    assert not gm.intersection(
        zp, gm.box(178, -2, 180, 2, space=gm.Space(crs=4326, model='chart'))
    ).is_empty
    assert not gm.union(
        zp, gm.box(178, -2, 180, 2, space=gm.Space(crs=4326, model='chart'))
    ).is_empty


def test_relate_and_relate_pattern_split_on_array_and_freefn() -> None:
    poly = _crossing_band()
    probe = gm.Point(175, 0, space=gm.Space(crs=4326, model='chart'))
    scalar = gm.relate(poly, probe)
    assert scalar == gm.relate(
        poly.to_space(gm.Space(crs=4326, model='planar')),
        probe.to_space(gm.Space(crs=4326, model='planar')),
    )
    assert list(gm.relate(gm.GeometryArray([poly]), probe)) == [scalar]
    assert gm.relate_pattern(poly, probe, 'T*****FF*')
    assert list(gm.relate_pattern(gm.GeometryArray([poly]), probe, 'T*****FF*')) == [
        True
    ]
