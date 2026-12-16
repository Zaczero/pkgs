"""Geometry constructors — metadata, box orientation and antimeridian
splitting, explicit Z/M axes, lon/lat range validation, and point equality.
"""

from collections.abc import Iterator
from itertools import groupby
from typing import Any, Literal, cast

import gometry as gm
import numpy as np
import pytest


def test_point_and_crs_metadata() -> None:
    point = gm.Point(21.0, 52.0, space=gm.Space(crs=4326))
    assert point.geometry_type == 'Point'
    assert point.crs == gm.CRS('EPSG:4326')
    assert point.x == 21.0
    assert point.y == 52.0
    assert point.bounds == (21.0, 52.0, 21.0, 52.0)
    assert point.__geo_interface__ == {'type': 'Point', 'coordinates': [21.0, 52.0]}


def test_constructors_require_complete_space_metadata() -> None:
    with pytest.raises(TypeError):
        gm.Point(1, 2, crs=4326)
    with pytest.raises(TypeError):
        gm.points([1], [2], epoch=2020.0)
    with pytest.raises(TypeError):
        gm.GeometryArray([gm.Point(1, 2)], model='spherical')
    with pytest.raises(TypeError):
        gm.box(0, 0, 1, 1, crs=4326)


def test_point_accepts_one_coordinate_sequence() -> None:
    assert gm.Point((1, 2)).to_wkt() == 'POINT (1 2)'
    assert gm.Point(np.array([1.0, 2.0, 3.0, 4.0])).to_wkt() == 'POINT ZM (1 2 3 4)'
    assert gm.Point((1, 2, 3), m=4).to_wkt() == 'POINT ZM (1 2 3 4)'


def test_point_copy_preserves_axes_and_frame() -> None:
    original = gm.Point(5, 6, z=7, space=gm.Space(crs=4326, epoch=2020.0))
    copied = gm.Point(original)
    assert copied == original
    assert copied.coordinate_axes == 'XYZ'
    assert copied.crs == gm.CRS('EPSG:4326')
    assert copied.epoch == 2020.0
    assert gm.Point(original, space=gm.Space(crs=4326, epoch=2020.0)) == original


def test_point_coordinate_rejects_conflicting_embedded_ordinates() -> None:
    with pytest.raises(gm.InvalidGeometryError, match=r'conflicts with.*embedded'):
        gm.Point((1, 2, 3), z=4)


def test_point_coordinate_rejects_malformed_dimensions() -> None:
    with pytest.raises(gm.InvalidGeometryError, match='coordinate requires x and y'):
        gm.Point((1,))


def test_point_copy_reconciles_explicit_crs() -> None:
    original = gm.Point(5, 6, space=gm.Space(crs=4326))
    with pytest.raises(gm.CRSMismatchError, match='matching CRS metadata'):
        gm.Point(original, space=gm.Space(crs=3857))


def test_box_ccw_controls_ring_orientation() -> None:
    assert gm.box(0, 0, 2, 1).to_wkt() == 'POLYGON ((0 0, 2 0, 2 1, 0 1, 0 0))'
    assert (
        gm.box(0, 0, 2, 1, ccw=False).to_wkt() == 'POLYGON ((0 0, 0 1, 2 1, 2 0, 0 0))'
    )
    assert gm.equals(gm.box(0, 0, 2, 1), gm.box(0, 0, 2, 1, ccw=False))


def test_geographic_box_splits_antimeridian_crossing_bounds() -> None:
    chart = gm.Space(crs=4326, model='chart')
    wrapped = gm.box(170, -10, -170, 10, space=chart)
    whole_world = gm.box(-180, -10, 180, 10, space=chart)
    assert wrapped.geometry_type == 'MultiPolygon'
    assert wrapped.crs == gm.CRS('EPSG:4326')
    assert wrapped.bounds == (170.0, -10.0, -170.0, 10.0)
    assert gm.LineString([(170, 0), (-170, 0)], space=chart).crosses_antimeridian
    assert gm.contains(wrapped, gm.Point(179, 0, space=chart))
    assert gm.contains(wrapped, gm.Point(-179, 0, space=chart))
    assert not gm.contains(wrapped, gm.Point(0, 0, space=chart))
    assert wrapped.area > 0.0
    assert np.array_equal(
        gm.GeometryArray([wrapped, whole_world], space=chart).crosses_antimeridian,
        [True, True],
    )
    assert [part.to_wkt() for part in wrapped.parts] == [
        'POLYGON ((170 -10, 180 -10, 180 10, 170 10, 170 -10))',
        'POLYGON ((-180 -10, -170 -10, -170 10, -180 10, -180 -10))',
    ]
    assert whole_world.bounds == (-180.0, -10.0, 180.0, 10.0)
    assert whole_world.area > 0.0
    assert gm.contains(whole_world, gm.Point(0, 0, space=chart))
    assert not gm.contains(whole_world, gm.Point(0, 20, space=chart))
    full = gm.box(-180, -90, 180, 90, space=chart)
    assert gm.equals(full, gm.Polygon.full(space=chart))
    with pytest.raises(ValueError, match='geographic CRS'):
        _ = gm.LineString(
            [(170, 0), (-170, 0)], space=gm.Space(crs=3857)
        ).crosses_antimeridian
    with pytest.raises(gm.CRSError, match='geographic CRS'):
        _ = gm.LineString([(170, 0), (-170, 0)]).crosses_antimeridian
    with pytest.raises(gm.GeometryError):
        gm.box(170, -10, -170, 10)
    with pytest.raises(gm.InvalidGeometryError):
        gm.box(170, -10, -170, 10, space=gm.Space(crs=4326))
    with pytest.raises(gm.GeometryError):
        gm.box(170, -10, -170, 10, space=gm.Space(crs=3857))
    with pytest.raises(TypeError, match='unexpected keyword argument'):
        gm.box(170, -10, -170, 10, space=chart, wrap=cast('Any', 'split'))
    with pytest.raises(TypeError, match='unexpected keyword argument'):
        gm.boxes(
            [170],
            [-10],
            [-170],
            [10],
            space=chart,
            wrap=cast('Any', 'split'),
        )


def test_seam_crossing_box_keeps_wide_and_degenerate_intervals() -> None:
    chart = gm.Space(crs=4326, model='chart')
    wide = gm.box(-10, -5, -170, 5, space=chart)
    assert len(wide.parts) == 2
    for longitude in (0, 100, 179, -175):
        assert gm.contains(wide, gm.Point(longitude, 0, space=chart))
    assert not gm.contains(wide, gm.Point(-160, 0, space=chart))
    assert wide.bounds == (-10.0, -5.0, -170.0, 5.0)
    wide_round_trip = gm.box(*wide.bounds, space=chart)
    assert gm.equals(wide, wide_round_trip)
    assert wide.area > gm.box(-10, -5, 170, 5, space=chart).area

    degenerate = gm.box(170, 0, -170, 0, space=chart)
    assert degenerate.geometry_type == 'MultiPolygon'
    assert len(degenerate.parts) == 2
    for longitude in (175, -175):
        assert gm.covers(degenerate, gm.Point(longitude, 0, space=chart))
    assert not gm.covers(degenerate, gm.Point(0, 0, space=chart))
    assert degenerate.area == 0.0


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_zero_height_boxes_retrace_the_selected_longitude_interval(
    model: Literal['chart', 'spherical'],
) -> None:
    space = gm.Space(crs=4326, model=model)
    sites = gm.points([-120, 0, 120], [0, 0, 0], space=space)
    assert sites.total_bounds == (-120, 0, 120, 0)
    wide = gm.box(*sites.total_bounds, space=space)
    assert wide.bounds == sites.total_bounds
    assert gm.covers(wide, gm.Point(0, 0, space=space))
    assert not gm.covers(wide, gm.Point(180, 0, space=space))

    # The first piece alone spans 190 degrees in the seam-crossing row.
    west = [-120, -180, -10, -90]
    east = [120, 180, -170, 90]
    rows = gm.boxes(west, 0, east, 0, space=space)
    assert rows[0] == wide
    for i, (start, end) in enumerate(zip(west, east, strict=True)):
        box = gm.box(start, 0, end, 0, space=space)
        assert rows[i] == box
        assert box.geometry_type == ('MultiPolygon' if start > end else 'Polygon')
        assert box.bounds == (start, 0, end, 0)
        assert box.area == 0.0


def test_spherical_zero_height_box_refines_the_parallel_without_filling_it() -> None:
    space = gm.Space(crs=4326, model='spherical')
    coarse, fine = gm.boxes(
        [-180, -180], 30, 180, 30, space=space, tolerance=[100000, 1000]
    )
    assert fine == gm.box(-180, 30, 180, 30, space=space, tolerance=1000)
    assert fine.bounds[:3] == (-180, 30, 180)
    # A thousand metres is less than 0.01 degree of latitude on WGS84.
    assert 30 <= fine.bounds[3] < 30.01
    assert fine.bounds[3] < coarse.bounds[3]
    # Invalid-ring area is an algebraic diagnostic, not occupied support.
    # Compare against the outward trace alone to rule out any filled sliver.
    coords = list(fine.exterior.coords)
    assert gm.equals(fine, gm.LineString(coords[: len(coords) // 2], space=space))


def test_spherical_zero_width_box_identifies_its_pole_to_pole_meridian() -> None:
    space = gm.Space(crs=4326, model='spherical')
    meridian = gm.box(7, -90, 7, 90, space=space)
    assert meridian.bounds == (7, -90, 7, 90)
    assert meridian.area == 0.0


def test_spherical_box_keeps_selected_region_and_full_bounds() -> None:
    space = gm.Space(crs=4326, model='spherical')
    ordinary = gm.box(-10, -5, 10, 5, space=space)
    assert gm.contains(ordinary, gm.Point(0, 0, space=space))
    assert not gm.contains(ordinary, gm.Point(0, 20, space=space))

    wrapped = gm.box(170, -10, -170, 10, space=space)
    assert gm.contains(wrapped, gm.Point(179, 0, space=space))
    assert gm.contains(wrapped, gm.Point(-179, 0, space=space))
    assert not gm.contains(wrapped, gm.Point(0, 0, space=space))
    assert wrapped.area > 0.0

    full = gm.box(-180, -90, 180, 90, space=space)
    assert gm.equals(full, gm.Polygon.full(space=space))
    degenerate = gm.box(10, 0, 10, 5, space=space)
    assert degenerate.geometry_type == 'Polygon'
    assert degenerate.area == 0.0


@pytest.mark.parametrize(
    ('minx', 'miny', 'maxx', 'maxy'),
    [
        (0.0, 100.0, 0.0, 110.0),
        (0.0, 100.0, 1.0, 100.0),
    ],
    ids=['zero-longitude-width', 'zero-latitude-height'],
)
def test_chart_degenerate_boxes_still_validate_geographic_latitudes(
    minx: float,
    miny: float,
    maxx: float,
    maxy: float,
) -> None:
    chart = gm.Space(crs=4326, model='chart')
    with pytest.raises(gm.GeometryError, match='geographic rectangle bounds'):
        gm.box(minx, miny, maxx, maxy, space=chart)


def test_geographic_box_preserves_wide_directed_longitude_interval() -> None:
    """Wide geographic boxes keep their eastward longitude span unambiguous."""
    chart = gm.Space(crs=4326, model='chart')
    # A box narrower than half the longitude period needs only its four
    # corners, with the same canonical ring spelling as an ordinary polygon.
    for extent in [
        (0.0, 50.0, 0.01, 50.01),
        (0.0, 50.0, 0.1, 50.1),
        (0.0, 0.0, 0.35, 0.35),
        (0.0, 50.0, 1.0, 51.0),
        (0.0, 50.0, 5.0, 55.0),
        (14.0, 49.0, 24.0, 55.0),
    ]:
        minx, miny, maxx, maxy = extent
        legacy = gm.Polygon(
            [(minx, miny), (maxx, miny), (maxx, maxy), (minx, maxy), (minx, miny)],
            space=chart,
        )
        actual = gm.box(*extent, space=chart)
        assert len(actual.exterior.coords) == 5
        assert actual.to_wkb() == legacy.to_wkb()
        assert actual.area == legacy.area
        assert actual.length == legacy.length

    # Split a side only when its longitude span would otherwise reach half a
    # period. Every directed chart step stays strictly below 180 degrees,
    # including steps to the canonical negative seam spelling.
    for span, expected_positions in [
        (0.01, 5),
        (179.9, 5),
        (180.0, 7),
        (180.1, 7),
        (200.0, 7),
        (358.0, 7),
        (360.0, 9),
    ]:
        band = gm.box(-span / 2.0, -10.0, span / 2.0, 10.0, space=chart)
        coordinates = np.asarray(band.coords, dtype=np.float64)
        assert len(band.exterior.coords) == expected_positions
        steps = np.diff(coordinates[:, 0])
        steps = np.where(steps > 180.0, steps - 360.0, steps)
        steps = np.where(steps < -180.0, steps + 360.0, steps)
        assert np.all(np.abs(steps) < 180.0)
        assert band.bounds == (-span / 2.0, -10.0, span / 2.0, 10.0)

    # `box(-100, ..., 100, ...)` is the 200-degree band, not the 160-degree
    # complement, and every public region consumer sees that same band.
    assert (
        gm.box(-100.0, -10.0, 100.0, 10.0, space=chart).area
        > gm.box(-80.0, -10.0, 80.0, 10.0, space=chart).area
    )
    for span in (160.0, 180.1, 200.0, 358.0, 360.0):
        band = gm.box(-span / 2.0, -10.0, span / 2.0, 10.0, space=chart)
        point = gm.Point(0.0, 0.0, space=chart)
        h3 = gm.h3_cover(band, resolution=0)
        s2 = gm.s2_cover(band, level=1)
        assert band.bounds == (-span / 2.0, -10.0, span / 2.0, 10.0)
        assert gm.contains(band, point)
        assert band.area > 0.0
        assert band.length > 0.0
        assert len(h3) > 0
        assert len(s2) > 0
        assert gm.H3Cell(point, resolution=0) in h3
        assert gm.S2Cell(point, level=1) in s2


def test_geographic_box_building_leaves_projected_and_split_boxes_unchanged() -> None:
    projected = gm.box(0.0, 0.0, 1000.0, 1000.0, space=gm.Space(crs=3857))
    assert projected.to_wkt() == 'POLYGON ((0 0, 1000 0, 1000 1000, 0 1000, 0 0))'
    split = gm.box(170.0, -10.0, -170.0, 10.0, space=gm.Space(crs=4326, model='chart'))
    assert [part.to_wkt() for part in split.parts] == [
        'POLYGON ((170 -10, 180 -10, 180 10, 170 10, 170 -10))',
        'POLYGON ((-180 -10, -170 -10, -170 10, -180 10, -180 -10))',
    ]

    values = gm.boxes(
        [-100.0, 20.0],
        [-10.0, 51.0],
        [100.0, 21.0],
        [10.0, 52.0],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert [len(values[index].exterior.coords) for index in range(2)] == [7, 5]
    assert (
        values[0].to_wkb()
        == gm.box(
            -100.0, -10.0, 100.0, 10.0, space=gm.Space(crs=4326, model='chart')
        ).to_wkb()
    )
    assert (
        values[1].to_wkb()
        == gm.box(
            20.0, 51.0, 21.0, 52.0, space=gm.Space(crs=4326, model='chart')
        ).to_wkb()
    )
    literal = gm.box(-200.0, -10.0, 200.0, 10.0, space=gm.Space(crs=4326))
    assert list(literal.exterior.coords) == [
        (-200.0, -10.0),
        (200.0, -10.0),
        (200.0, 10.0),
        (-200.0, 10.0),
        (-200.0, -10.0),
    ]


def test_spherical_box_refines_with_shared_controls_and_scalar_array_parity() -> None:
    space = gm.Space(crs=4326, model='spherical')
    scalar = gm.box(-45, 30, 45, 40, space=space, tolerance=1000)
    array = gm.boxes(
        [-45],
        [30],
        [45],
        [40],
        space=space,
        tolerance=[1000],
        unit='meters',
    )

    assert scalar.space == array.space == space
    assert scalar == array[0]
    with pytest.raises(ValueError, match='ccw is a Planar box control'):
        gm.box(-45, 30, 45, 40, space=space, ccw=False)


def test_explicit_z_m_point_constructors_preserve_axes_without_affecting_xy_topology() -> (
    None
):
    xy = gm.Point(1, 2, space=gm.Space(crs=4326))
    xyz = gm.Point(1, 2, z=3, space=gm.Space(crs=4979))
    xym = gm.Point(1, 2, m=4, space=gm.Space(crs=4326))
    xyzm = gm.Point(1, 2, z=3, m=4, space=gm.Space(crs=4326))
    line = gm.LineString([(0, 0), (1, 1)], z=[10, 11], m=[20, 21])
    values = gm.GeometryArray([xy, xyzm])
    assert xyz.coordinate_axes == 'XYZ'
    assert xyz.topological_dimension == 0
    assert xyz.has_z
    assert not xyz.has_m
    assert xyz.z == 3
    assert xyz.coords.to_nested() == [1.0, 2.0, 3.0]
    assert xym.coordinate_axes == 'XYM'
    assert xym.has_m
    assert xym.m == 4
    assert xyzm.coordinate_axes == 'XYZM'
    assert xyzm.coords.to_nested() == [1.0, 2.0, 3.0, 4.0]
    assert values.common_coordinate_axes is None
    np.testing.assert_array_equal(values.has_z, [False, True])
    np.testing.assert_array_equal(values.has_m, [False, True])
    assert gm.equals(xy, xyzm)
    assert gm.equals_exact(xy, xyzm, include_z=False, include_m=False)
    assert not gm.equals_exact(xy, xyzm)
    with pytest.raises(ValueError, match='matching CRS'):
        gm.equals_exact(xyzm, gm.Point(1, 2, z=3, m=4, space=gm.Space(crs=3857)))
    assert not gm.equals_exact(xyzm, gm.Point(1, 2, z=3, m=5, space=gm.Space(crs=4326)))
    assert list(xyzm.coords.select('XYZM')) == [(1.0, 2.0, 3.0, 4.0)]
    assert xyzm.quantize(0).coords.to_nested() == [1.0, 2.0, 3.0, 4.0]
    assert xyzm.with_coordinates(z=None, m=None).coordinate_axes == 'XY'
    assert xyzm.with_coordinates(z=None, m=None).coords.to_nested() == [1.0, 2.0]
    assert xyz.to_wkt() == 'POINT Z (1 2 3)'
    assert xyz.force_2d().to_wkt() == 'POINT (1 2)'
    assert xym.to_wkt() == 'POINT M (1 2 4)'
    assert xyzm.to_wkt() == 'POINT ZM (1 2 3 4)'
    assert line.force_2d().to_wkt() == 'LINESTRING (0 0, 1 1)'
    assert gm.from_wkt('POINT M (1 2 4)').coords.to_nested() == [1.0, 2.0, 4.0]
    assert gm.from_wkt('POINT ZM (1 2 3 4)').coords.to_nested() == [1.0, 2.0, 3.0, 4.0]
    assert gm.from_geojson(xyz.to_geojson(), crs=4979).coords.to_nested() == [
        1.0,
        2.0,
        3.0,
    ]
    with pytest.raises(ValueError, match='XY or XYZ only'):
        gm.from_geojson({'type': 'Point', 'coordinates': [1, 2, 3, 4]})
    with pytest.raises(ValueError, match='expected axes'):
        gm.require(xyz, axes='XY')
    wkb = xyzm.to_wkb()
    assert int.from_bytes(wkb[1:5], 'little') == 3001
    assert gm.from_wkb(wkb).coords.to_nested() == [1.0, 2.0, 3.0, 4.0]
    ewkb = xyzm.to_wkb(srid='auto')
    assert int.from_bytes(ewkb[1:5], 'little') == 3758096385
    assert gm.from_wkb(ewkb).crs == gm.CRS('EPSG:4326')
    assert gm.from_wkb(ewkb).coords.to_nested() == [1.0, 2.0, 3.0, 4.0]
    with pytest.raises(gm.InvalidGeometryError, match='GeoJSON cannot represent M'):
        xym.to_geojson()


def test_sequence_and_column_constructors_preserve_explicit_axes() -> None:
    assert gm.LineString([], z=[]).coordinate_axes == 'XYZ'
    assert gm.MultiPoint([], m=[]).coordinate_axes == 'XYM'
    assert gm.LineString(np.empty((0, 4))).coordinate_axes == 'XYZM'

    empty_xy = gm.LineString(np.empty((0, 2)))
    empty_xyz = gm.LineString(np.empty((0, 2)), z=[])
    empty_xym = gm.LineString(np.empty((0, 2)), m=[])
    empty_xyzm = gm.LineString(np.empty((0, 2)), z=[], m=[])
    empty_inline_xyz = gm.LineString(np.empty((0, 3)))
    empty_inline_xyzm = gm.LineString(np.empty((0, 4)))
    assert [
        empty.coordinate_axes
        for empty in (
            empty_xy,
            empty_xyz,
            empty_xym,
            empty_xyzm,
            empty_inline_xyz,
            empty_inline_xyzm,
        )
    ] == ['XY', 'XYZ', 'XYM', 'XYZM', 'XYZ', 'XYZM']
    assert [
        np.asarray(empty.coords).shape
        for empty in (empty_xy, empty_xyz, empty_xym, empty_xyzm)
    ] == [(0, 2), (0, 3), (0, 3), (0, 4)]
    for axis in ('z', 'm'):
        with pytest.raises(
            gm.InvalidGeometryError,
        ):
            gm.LineString(np.empty((0, 2)), **{axis: [1.0]})

    polygon = gm.Polygon([(0, 0), (1, 0), (0, 1)], z=[1, 2, 3])
    assert polygon.coordinate_axes == 'XYZ'
    assert polygon.to_wkt().startswith('POLYGON Z')
    assert list(polygon.exterior.coords)[-1] == (0.0, 0.0, 1.0)

    empty = gm.Polygon([], z=[])
    assert empty.coordinate_axes == 'XYZ'
    assert empty.to_wkt() == 'POLYGON Z EMPTY'
    with pytest.raises(ValueError, match='z must have the same length'):
        gm.Polygon(z=[1])
    with pytest.raises(ValueError, match='m must have the same length'):
        gm.Polygon(m=[1])


def test_topological_point_equality_canonicalizes_signed_zero() -> None:
    assert gm.equals(gm.Point(-0.0, 0.0), gm.Point(0.0, 0.0))
    np.testing.assert_array_equal(
        gm.contains(gm.points([-0.0], [0.0]), gm.Point(0.0, 0.0)), [True]
    )


def test_points_numpy_columns_copy_values_and_preserve_zm_axes() -> None:
    x = np.array([1.0, 2.0], dtype=np.float64)
    y = np.array([3.0, 4.0], dtype=np.float64)
    z = np.array([5.0, 6.0], dtype=np.float64)
    m = np.array([7.0, 8.0], dtype=np.float64)
    points = gm.points(x, y, z=z, m=m, space=gm.Space(crs=4326))

    assert points[0].coordinate_axes == 'XYZM'
    assert points[0].crs == gm.CRS('EPSG:4326')
    coordinates = np.asarray(points.coords, dtype=np.float64)
    assert coordinates.shape == (2, 4)
    np.testing.assert_array_equal(coordinates, np.column_stack((x, y, z, m)))
    # The packed constructor owns its columns; later producer mutation cannot
    # change an already-created immutable geometry array.
    x[0] = 99.0
    z[1] = 99.0
    assert points[0].x == 1.0
    assert points[1].z == 6.0


def test_points_reject_multidimensional_columns_without_flattening() -> None:
    matrix = np.zeros((3, 3), dtype=np.float64)
    with pytest.raises(TypeError, match='one-dimensional'):
        gm.points(matrix, matrix)
    with pytest.raises(TypeError, match='one-dimensional'):
        gm.points(np.zeros(3), np.zeros(3), z=matrix)

    points = gm.points(
        np.array([-0.0, 1e300]),
        np.array([0.0, -1e300]),
    )
    assert len(points) == 2
    assert gm.equals(points[0], gm.Point(0.0, 0.0))
    assert points[1].coords.to_nested() == [1e300, -1e300]


@pytest.mark.parametrize(
    ('z', 'm', 'axes'),
    [
        (None, None, 'XY'),
        ([5.0, 6.0], None, 'XYZ'),
        (None, [7.0, 8.0], 'XYM'),
        ([5.0, 6.0], [7.0, 8.0], 'XYZM'),
    ],
)
def test_points_numpy_columns_preserve_each_axis_layout(
    z: list[float] | None,
    m: list[float] | None,
    axes: str,
) -> None:
    points = gm.points(
        np.array([1.0, 2.0]),
        np.array([3.0, 4.0]),
        z=None if z is None else np.array(z),
        m=None if m is None else np.array(m),
    )
    assert points[0].coordinate_axes == axes


def test_points_numpy_big_endian_and_strided_columns_keep_axis_order() -> None:
    source = np.arange(12.0, dtype=np.float64).reshape(6, 2)
    x = source[::2, 0].astype('>f8')
    y = source[::2, 1][::-1].astype('>f8')[::-1]
    points = gm.points(x, y)
    coordinates = np.asarray(points.coords, dtype=np.float64)
    assert coordinates.shape == (3, 2)
    np.testing.assert_array_equal(
        coordinates,
        np.column_stack((
            np.asarray(x, dtype=np.float64),
            np.asarray(y, dtype=np.float64),
        )),
    )


def test_points_numpy_rejects_nonfinite_coordinates() -> None:
    with pytest.raises(gm.InvalidGeometryError, match='finite'):
        gm.points(np.array([1.0, np.nan]), np.array([2.0, 3.0]))


def test_lonlat_range_validation_on_grid_paths() -> None:
    match_lat = r'invalid longitude/latitude \(0, 91\)'
    for cover, kwargs in [
        (gm.h3_cover, {'resolution': 1}),
        (gm.s2_cover, {'level': 1}),
    ]:
        aliased = gm.box(181, 0, 182, 1, space=gm.Space(crs=4326))
        canonical = gm.box(-179, 0, -178, 1, space=gm.Space(crs=4326))
        assert {str(cell) for cell in cover(aliased, **kwargs)} == {
            str(cell) for cell in cover(canonical, **kwargs)
        }
    # A reflected selection image requires |latitude| > 90. Cover ingress
    # rejects it, so it can never replace raw source authority on a public
    # H3/S2 path.
    with pytest.raises(ValueError, match=match_lat):
        gm.h3_cover(gm.box(0, 91, 1, 92, space=gm.Space(crs=4326)), resolution=1)
    with pytest.raises(ValueError, match=match_lat):
        gm.s2_cover(gm.box(0, 91, 1, 92, space=gm.Space(crs=4326)), level=1)

    bad = gm.Point(0.0, 95.0, space=gm.Space(crs=4326))
    match_point = r'invalid longitude/latitude \(0, 95\)'
    with pytest.raises(ValueError, match=match_point):
        gm.h3_cover(gm.GeometryArray([bad]), resolution=1)
    with pytest.raises(ValueError, match=match_point):
        gm.geohash_cells(gm.GeometryArray([bad]), precision=6)

    geographic = gm.box(13.4, 52.5, 13.5, 52.6, space=gm.Space(crs=4326, model='chart'))
    projected = geographic.to_space(gm.Space(crs=3857, model='planar'))
    assert list(gm.h3_cover(projected, resolution=5)) == list(
        gm.h3_cover(geographic, resolution=5)
    )


def test_polygon_mixed_shell_hole_axes_rejected_at_construction() -> None:
    """D21/G2: Polygon(xy_shell, xyz_hole) rejects at construction (writer parity).

    Writers refuse mixed ring axes rather than invent Z/M; construction matches.
    Promote with force_3d/with_coordinates(m=...) (or build homogeneous rings) first.
    """
    shell = [(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 0.0)]
    hole = [(1.0, 1.0, 1.0), (2.0, 1.0, 1.0), (1.0, 2.0, 1.0), (1.0, 1.0, 1.0)]
    with pytest.raises(gm.InvalidGeometryError, match=r'share one coordinate axes'):
        gm.Polygon(shell, holes=[hole])

    # Within-sequence mixed vertices still reject (uniformity preserved).
    with pytest.raises(gm.InvalidGeometryError, match='axis layout'):
        gm.Polygon([(0.0, 0.0), (1.0, 0.0, 1.0), (1.0, 1.0), (0.0, 0.0)])

    uniform = gm.Polygon(
        [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)],
        holes=[[(0.2, 0.2), (0.4, 0.2), (0.2, 0.4), (0.2, 0.2)]],
    )
    assert uniform.coordinate_axes == 'XY'


def test_m05_mixed_multipart_rejects_at_construction() -> None:
    """m05/G2: mixed-axes MultiLineString / MultiPolygon reject at construction.

    Writers refuse mixed members rather than invent Z/M; construction matches.
    Homogeneous XYZ multiparts still expose NaN-free Z columns.
    """
    with pytest.raises(gm.InvalidGeometryError, match=r'share one coordinate axes'):
        gm.MultiLineString([
            [(0.0, 0.0), (1.0, 1.0)],
            [(0.0, 0.0, 5.0), (1.0, 1.0, 6.0)],
        ])

    mls = gm.MultiLineString([
        [(0.0, 0.0, 0.0), (1.0, 1.0, 0.0)],
        [(0.0, 0.0, 5.0), (1.0, 1.0, 6.0)],
    ])
    assert mls.coordinate_axes == 'XYZ'
    assert [part.coordinate_axes for part in mls.parts] == ['XYZ', 'XYZ']
    mls_coords = np.asarray(mls.coords)
    np.testing.assert_allclose(mls_coords[:, 2], [0.0, 0.0, 5.0, 6.0])
    _ = mls.length_3d  # all members carry Z

    with pytest.raises(gm.InvalidGeometryError, match=r'share one coordinate axes'):
        gm.MultiPolygon([
            [[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]],
            [[(0.0, 0.0, 1.0), (1.0, 0.0, 1.0), (1.0, 1.0, 1.0), (0.0, 0.0, 1.0)]],
        ])
    with pytest.raises(gm.InvalidGeometryError, match=r'share one coordinate axes'):
        gm.MultiPolygon([
            [
                [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)],
                [(0.0, 0.0, 1.0), (1.0, 0.0, 1.0), (1.0, 1.0, 1.0), (0.0, 0.0, 1.0)],
            ]
        ])
    mpoly = gm.MultiPolygon([
        [[(0.0, 0.0, 0.0), (1.0, 0.0, 0.0), (1.0, 1.0, 0.0), (0.0, 0.0, 0.0)]],
        [[(0.0, 0.0, 1.0), (1.0, 0.0, 1.0), (1.0, 1.0, 1.0), (0.0, 0.0, 1.0)]],
    ])
    assert mpoly.coordinate_axes == 'XYZ'
    assert [part.coordinate_axes for part in mpoly.parts] == ['XYZ', 'XYZ']
    mpoly_coords = np.asarray(mpoly.coords)
    np.testing.assert_allclose(mpoly_coords[0, 2], 0.0)
    np.testing.assert_allclose(mpoly_coords[4, 2], 1.0)


def test_empty_multipart_sequences_construct_typed_empties() -> None:
    """Every spelling of "no members" is the typed empty, on every ingress.

    The member-sequence path used to reach an infallible Rust conversion that
    asserted a non-empty payload, so `MultiPoint([])` raised `PanicException`
    while `MultiPoint()`, `MultiPoint(np.zeros((0, 2)))` and the two sibling
    multipart constructors all returned `... EMPTY`.
    """
    empties: dict[str, gm.Geometry] = {
        'MULTIPOINT EMPTY': gm.MultiPoint([]),
        'MULTILINESTRING EMPTY': gm.MultiLineString([]),
        'MULTIPOLYGON EMPTY': gm.MultiPolygon([]),
    }
    for expected, geometry in empties.items():
        assert geometry.to_wkt() == expected
        assert geometry.is_empty

    for empty in (
        gm.MultiPoint(()),
        gm.MultiPoint(iter([])),
        gm.MultiPoint(np.zeros((0, 2))),
        gm.MultiPoint(x=[], y=[]),
        gm.MultiPoint(),
    ):
        assert empty.to_wkt() == 'MULTIPOINT EMPTY'

    tagged = gm.MultiPoint([], space=gm.Space(crs=4326))
    assert tagged.to_wkt() == 'MULTIPOINT EMPTY'
    assert tagged.crs == gm.CRS('EPSG:4326')


def test_polygon_streams_capture_vertices_before_advancing() -> None:
    shell = [(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0)]
    hole = [(1.0, 1.0), (1.0, 2.0), (2.0, 2.0)]

    def vertices() -> Iterator[list[float]]:
        row: list[float] = []
        for pair in shell:
            row[:] = pair
            yield row

    expected = gm.Polygon(shell)
    assert gm.polygons([vertices()])[0] == expected
    assert gm.MultiPolygon([[vertices()]]).parts[0] == expected

    # Each group shares the source iterator with the following group.
    rows = enumerate(shell + hole)
    rings = (
        (xy for _, xy in group)
        for _, group in groupby(rows, lambda row: row[0] < len(shell))
    )
    assert gm.multi_polygons([[rings]])[0] == gm.MultiPolygon([
        gm.Polygon(shell, [hole])
    ])


@pytest.mark.parametrize(
    'constructor', [gm.GeometryCollection, gm.CompoundCurve, gm.MultiLineString]
)
def test_member_space_conflict_stops_at_logical_member(constructor: Any) -> None:
    space = gm.Space(crs=3857, model='planar')
    failure = RuntimeError('member source failed')

    def members(*, conflict: bool) -> Iterator[object]:
        yield gm.LineString([(0, 0), (1, 1)], space=space)
        if constructor is not gm.GeometryCollection:
            yield [(1, 1), (2, 2)]
        if conflict:
            yield gm.LineString([(2, 2), (3, 3)])
        raise failure

    row = 1 if constructor is gm.GeometryCollection else 2
    with pytest.raises(gm.CRSMismatchError) as caught:
        constructor(members(conflict=True))
    assert caught.value.row == row
    assert caught.value.__notes__ == [f'while processing array element {row}']
    with pytest.raises(RuntimeError) as provider:
        constructor(members(conflict=False))
    assert provider.value is failure
    assert constructor(gm.MultiLineString(space=space).parts).space == space


def test_collection_keeps_geographic_points_unresolved_until_line() -> None:
    chart = gm.Space(crs=4326, model='chart')
    spherical = gm.Space(crs=4326, model='spherical')
    members = [
        gm.Point(1, 1, space=chart),
        gm.Point(2, 2, space=spherical),
        gm.LineString([(0, 0), (1, 1)], space=spherical),
    ]
    assert gm.GeometryCollection(iter(members)).space == spherical


def test_curve_polygon_admits_shell_before_streaming_holes() -> None:
    space = gm.Space(crs=3857, model='planar')
    shell = gm.LineString([(0, 0), (4, 0), (4, 4), (0, 0)], space=space)

    def holes() -> Iterator[gm.LineString]:
        yield gm.LineString([(1, 1), (3, 1), (3, 3), (1, 1)])
        pytest.fail('read past conflicting hole')

    with pytest.raises(gm.CRSMismatchError) as caught:
        gm.CurvePolygon(shell, holes())
    assert caught.value.row == 1
    assert caught.value.__notes__ == ['while processing array element 1']
    assert gm.CurvePolygon(holes=gm.MultiLineString(space=space).parts).space == space


@pytest.mark.parametrize(
    'constructor',
    [gm.GeometryArray, gm.MultiPoint, gm.GeometryCollection, gm.points, gm.require],
)
def test_explicit_space_rejects_conflict_before_advancing(constructor: Any) -> None:
    space = gm.Space(crs=3857)

    def points() -> Iterator[gm.Point]:
        yield gm.Point(3, 4, space=gm.Space(crs=4326))
        pytest.fail('read past a conflict with explicit space')

    with pytest.raises(gm.CRSMismatchError) as caught:
        constructor(points(), space=space)
    assert caught.value.row == 0
    assert caught.value.__notes__ == ['while processing array element 0']


def test_explicit_model_reaches_nested_iterators_before_advancing() -> None:
    sphere = gm.Space(crs=4326, model='spherical')
    chart = gm.Space(crs=4326, model='chart')

    def lines() -> Iterator[gm.LineString]:
        yield gm.LineString([(170, 0), (-170, 0)], space=chart)
        pytest.fail('read past a conflicting curve')

    with pytest.raises(gm.GeometryError, match='compatible geometry models') as caught:
        gm.multi_line_strings([[], lines()], space=sphere)
    assert caught.value.row == 1
    assert caught.value.__notes__ == [
        'while processing array element 0',
        'while processing array element 1',
    ]
    mixed = [gm.Point(1, 0, space=chart), gm.Point(2, 0, space=sphere)]
    assert gm.multi_points([iter(mixed)], space=sphere).space == sphere
    with pytest.raises(gm.GeometryError, match='explicit common Space'):
        gm.multi_points([iter(mixed)])
