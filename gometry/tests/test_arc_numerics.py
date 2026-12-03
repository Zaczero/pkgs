"""Analytic arc evaluation in a chord-local frame."""

import math

import gometry as gm
import pytest


def _segment(arc: gm.CircularString) -> gm.CurvePolygon:
    start, *_, end = arc.coords
    return gm.CurvePolygon(gm.CompoundCurve([arc, [end, start]]))


@pytest.mark.parametrize('height', [1e-10, 1e-18, 1e-160])
def test_shallow_segment_retains_its_local_geometry(height: float) -> None:
    # For this span the circle differs from its osculating parabola by less
    # than binary64 precision, including the arc's and segment's centroids.
    arc = gm.CircularString([(0, 0), (50, height), (100, 0)])
    segment = _segment(arc)
    assert arc.length == pytest.approx(100.0, rel=2e-15)
    bounds = arc.bounds
    assert bounds is not None
    assert bounds[:3] == (0.0, 0.0, 100.0)
    # The computed extremum may round outward by one ULP but must not
    # exclude the stored apex.
    assert height <= bounds[3] <= math.nextafter(height, math.inf)
    center = arc.centroid()
    assert center.x == pytest.approx(50.0, rel=2e-15)
    assert center.y == pytest.approx(2.0 * height / 3.0, rel=3e-15, abs=0.0)
    assert segment.area == pytest.approx(200.0 * height / 3.0, rel=3e-15, abs=0.0)
    assert segment.centroid().y == pytest.approx(0.4 * height, rel=3e-4, abs=0.0)
    chorded = arc.linearize(max_deviation=height / 10)
    assert len(chorded.coords) == 5
    for (x, y), fraction in zip(
        chorded.coords, [0.0, 0.25, 0.5, 0.75, 1.0], strict=True
    ):
        assert x == pytest.approx(100 * fraction)
        assert y == pytest.approx(
            4 * height * fraction * (1.0 - fraction), rel=3e-15, abs=0.0
        )


def test_nearly_collinear_diagonal_uses_the_stored_determinant() -> None:
    top = math.nextafter(6.0, math.inf)
    # The exact cross product is 3*(top - 6); the two rounded products of
    # rounded differences give a residual 4*(top - 6), 33% larger.
    arc = gm.CircularString([(0, 0), (3, 3), (6, top)])
    assert _segment(arc).area == pytest.approx(2 * (top - 6), rel=1e-14, abs=0.0)


@pytest.mark.parametrize('scale', [1e-150, 1e150])
def test_semicircle_does_not_square_or_cube_the_source_scale(scale: float) -> None:
    arc = gm.CircularString([(0, 0), (scale, scale), (2 * scale, 0)])
    assert arc.bounds == (0.0, 0.0, 2 * scale, scale)
    assert arc.length == pytest.approx(math.pi * scale, rel=2e-15, abs=0.0)
    assert _segment(arc).area == pytest.approx(
        (math.pi / 2) * scale**2, rel=2e-15, abs=0.0
    )


def test_major_arc_moments_and_unstored_extrema() -> None:
    arc = gm.CircularString([(5, 0), (0, 5), (0, -5)])
    assert arc.bounds == pytest.approx((-5, -5, 5, 5), rel=2e-15)
    assert arc.length == pytest.approx(7.5 * math.pi, rel=2e-15)
    center = arc.centroid()
    assert (center.x, center.y) == pytest.approx(
        (-10 / (3 * math.pi), 10 / (3 * math.pi)), rel=3e-15
    )
    assert _segment(arc).area == pytest.approx(12.5 * (1.5 * math.pi + 1), rel=2e-15)


@pytest.mark.parametrize('height', [0.0, 1.0], ids=['collinear', 'semicircle'])
def test_linearization_interpolates_across_the_full_ordinate_range(
    height: float,
) -> None:
    arc = gm.CircularString(
        x=[0, 1, 2],
        y=[0, height, 0],
        z=[-1e308, 1e308, -1e308],
        m=[1e308, -1e308, 1e308],
    )
    drawing = arc.linearize(quadrant_segments=2)
    expected = [-1e308, 1e308, -1e308] if height == 0 else [-1e308, 0, 1e308, 0, -1e308]
    assert [(z, m) for _, _, z, m in drawing.coords] == [(z, -z) for z in expected]


def test_subnormal_sagitta_does_not_exhaust_the_chord_budget() -> None:
    unit = math.ulp(0.0)
    radius = 20 * unit
    arc = gm.CircularString([(0, 0), (radius, radius), (2 * radius, 0)])
    # Four equal chords have sagitta r*(1-cos(pi/8)) > unit; five suffice.
    assert len(arc.linearize(max_deviation=unit).coords) == 6


@pytest.mark.parametrize(
    'points',
    [
        [(0, 0), (1.2e154, 0), (0, 1.6e154)],
        [(1e154, 1e154), (1.4e154, 1.4e154), (1.5e154, 1.5e154)],
    ],
    ids=['double-area-overflow', 'collinear-products'],
)
def test_straight_sqlmm_patches_measure_the_same_area_as_polygons(points) -> None:
    triangle = gm.Triangle(points)
    parcel = gm.CurvePolygon(points)
    expected = gm.Polygon(points).area
    assert triangle.area == parcel.area == gm.TIN([triangle]).area == expected


def test_curve_polygon_subtracts_holes_before_overflowing_ring_areas() -> None:
    ring = gm.CompoundCurve([[(0, 0), (2e154, 0)], [(2e154, 0), (0, 2e154), (0, 0)]])
    assert gm.CurvePolygon(ring).area == math.inf
    assert gm.CurvePolygon(ring, holes=[ring]).area == 0.0


@pytest.mark.parametrize('scale', [1e-200, 1e-130, 1e130, 1e200])
def test_centroid_keeps_analytic_weights_outside_coordinate_range(scale: float) -> None:
    coords = [(0, 0), (3 * scale, 0), (0, 3 * scale)]
    triangle = gm.Triangle(coords)
    parcel = gm.CurvePolygon(coords)
    center = gm.Polygon(coords).centroid()
    for value in (
        triangle,
        parcel,
        gm.TIN([triangle]),
        gm.MultiSurface([parcel]),
        gm.GeometryCollection([gm.Point(42, -7), gm.GeometryCollection([triangle])]),
    ):
        actual = value.centroid()
        assert (actual.x / scale, actual.y / scale) == pytest.approx(
            (center.x / scale, center.y / scale), rel=2e-15, abs=0
        )

    arc = gm.CircularString([(0, 0), (scale, scale), (2 * scale, 0)])
    cap = _segment(arc)
    for value, height in (
        (arc, 2 / math.pi),
        (gm.MultiCurve([arc]), 2 / math.pi),
        (cap, 4 / (3 * math.pi)),
        (gm.GeometryCollection([cap, arc]), 4 / (3 * math.pi)),
    ):
        p = value.centroid()
        assert (p.x / scale, p.y / scale) == pytest.approx(
            (1, height), rel=3e-15, abs=0
        )


@pytest.mark.parametrize(('factor', 'side'), [(1e-200, 1e200), (1e200, 1e-200)])
def test_sqlmm_areas_scale_to_metres_before_rounding(
    factor: float, side: float
) -> None:
    space = gm.Space(
        crs=f'+proj=utm +zone=32 +datum=WGS84 +to_meter={factor} +type=crs'
    )
    points = [(0, 0), (side, 0), (0, side)]
    triangle = gm.Triangle(points, space=space)
    straight = gm.CurvePolygon(points, space=space)
    circle = gm.CurvePolygon(
        gm.CircularString([(-side, 0), (side, 0), (-side, 0)], space=space)
    )
    assert gm.area(gm.Polygon(points, space=space), unit='meters') == pytest.approx(0.5)
    for shape, expected in (
        (triangle, 0.5),
        (gm.TIN([triangle]), 0.5),
        (straight, 0.5),
        (circle, math.pi),
        (gm.MultiSurface([circle]), math.pi),
        (gm.GeometryCollection([circle]), math.pi),
    ):
        assert gm.area(shape, unit='meters') == pytest.approx(
            expected, rel=3e-15, abs=0
        )
        assert gm.area(gm.GeometryArray([None, shape]), unit='meters')[
            1
        ] == pytest.approx(expected, rel=3e-15, abs=0)


def test_collapsed_arc_centroid_retains_stored_station_multiplicity() -> None:
    arc = gm.CircularString([(0, 0), (0, 0), (0, 0)])
    value = gm.GeometryCollection([arc, gm.Point(4, 0)])
    assert value.centroid() == gm.Point(1, 0)
