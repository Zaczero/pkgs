"""Behavioral matrix for CRS-aware metric and constructive operations.

For every practical metric operation family:

* US-survey-foot CRS (EPSG:2263) returns/accepts **native feet** by default
* ``unit='meters'`` scales by the foot→metre factor
* CRS-free geometries reject ``unit='meters'``
* local-projection ops accept foot inputs at a plausible magnitude

The explicit operation sets make failures local and readable without shipping
a private runtime registry solely to inspect our own API.
"""

from __future__ import annotations

import copy
import itertools
import math
import pickle
from collections.abc import Callable
from typing import Any

import gometry as gm
import numpy as np
import pytest

FOOT_CRS = 2263
FOOT_UNIT_M = 0.3048006096012192


def test_sphere_selects_surface_for_scalar_and_array_distance():
    space = gm.Space(crs='OGC:CRS84', model='chart')
    start = gm.Point(0, 0, space=space)
    end = gm.Point(90, 0, space=space)
    radius = 1_000_000.0

    assert gm.distance(start, end, metric=gm.Sphere(radius)) == pytest.approx(
        math.pi * radius / 2, rel=1e-13
    )
    assert gm.distance(
        start, end, path='rhumb', unit='meters', metric=gm.Sphere(radius)
    ) == pytest.approx(math.pi * radius / 2, rel=1e-13)
    assert gm.distance(
        gm.Point(0, 60, space=space),
        gm.Point(90, 60, space=space),
        path='rhumb',
        metric=gm.Sphere(radius),
    ) == pytest.approx(math.pi * radius / 4, rel=1e-13)
    result = gm.distance(
        gm.GeometryArray([start, None, start]), end, metric=gm.Sphere(radius)
    )
    np.testing.assert_allclose(result[[0, 2]], [math.pi * radius / 2] * 2, rtol=1e-13)
    assert math.isnan(result[1])
    np.testing.assert_array_equal(
        gm.dwithin(
            gm.GeometryArray([start, None]),
            end,
            [2_000_000, 2_000_000],
            metric=gm.Sphere(radius),
        ),
        [True, False],
    )
    # A different radius must not reuse prepared work keyed only by the CRS.
    assert gm.distance(start, end, metric=gm.Sphere(2 * radius)) == pytest.approx(
        math.pi * radius, rel=1e-13
    )


def test_spherical_line_dwithin_retains_tiny_native_separation():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    latitude = 1e-322
    probe = gm.Point(0, latitude, space=space)
    line = gm.LineString([(0, 0), (1, 0)], space=space)
    metric = gm.Sphere(1e308)
    expected = math.radians(latitude * 1e308)

    assert gm.distance(probe, line, metric=metric) == pytest.approx(
        expected, rel=1e-12, abs=0.0
    )
    assert not gm.dwithin(probe, line, 0.0, metric=metric)
    assert not gm.dwithin(probe, line, expected / 2, metric=metric)
    assert gm.dwithin(probe, line, expected * 2, metric=metric)
    assert not gm.dwithin(line, probe, 0.0, metric=metric)
    assert gm.dwithin(line, gm.Point(0.5, 0, space=space), 0.0, metric=metric)


def test_spherical_line_zero_threshold_distinguishes_underflow_from_contact():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    line = gm.LineString([(0, 0), (1, 0)], space=space)
    metric = gm.Sphere(1)
    separated = gm.Point(0, math.ulp(0.0), space=space)
    endpoint = gm.Point(0, 0, space=space)

    assert not gm.dwithin(separated, line, 0.0, metric=metric)
    assert gm.dwithin(endpoint, line, 0.0, metric=metric)


def test_spherical_nonaxis_zero_threshold_does_not_use_a_rounded_distance():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = 1e-322
    line = gm.LineString([(0, 0), (width, width)], space=space)
    chord_midpoint = gm.Point(width / 2, width / 2, space=space)
    metric = gm.Sphere(1)

    # Northern great-circle latitude is strictly concave: this native chord
    # midpoint lies below the arc even when its separation rounds to zero.
    assert not gm.dwithin(chord_midpoint, line, 0.0, metric=metric)
    assert not gm.dwithin(line, chord_midpoint, 0.0, metric=metric)
    assert gm.dwithin(gm.Point(0, 0, space=space), line, 0.0, metric=metric)


@pytest.mark.parametrize('radius', [1.0, 1e308])
def test_spherical_multipoint_contact_uses_original_sites(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = 1e-322
    points = gm.MultiPoint([(-width, 0), (-2 * width, 0)], space=space)
    line = gm.LineString([(0, 0), (width, width)], space=space)
    metric = gm.Sphere(radius)

    assert not gm.dwithin(points, line, 0.0, metric=metric)
    assert not gm.dwithin(line, points, 0.0, metric=metric)
    if radius == 1e308:
        expected = width * radius * math.pi / 180
        assert gm.distance(points, line, metric=metric) == pytest.approx(
            expected, rel=1e-10, abs=0.0
        )
        assert gm.distance(line, points, metric=metric) == pytest.approx(
            expected, rel=1e-10, abs=0.0
        )


@pytest.mark.parametrize('radius', [1.0, 1e308])
def test_spherical_curve_contact_respects_original_hemisphere_separation(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = 1e-322
    equator = gm.LineString([(-width, 0), (width, 0)], space=space)
    north = gm.LineString([(-width, width), (width, width)], space=space)
    crossing = gm.LineString([(0, -width), (0, width)], space=space)
    metric = gm.Sphere(radius)

    assert not gm.dwithin(equator, north, 0.0, metric=metric)
    assert not gm.dwithin(north, equator, 0.0, metric=metric)
    assert gm.dwithin(equator, crossing, 0.0, metric=metric)
    if radius == 1e308:
        expected = width * radius * math.pi / 180
        assert gm.distance(equator, north, metric=metric) == pytest.approx(
            expected, rel=1e-10, abs=0.0
        )


@pytest.mark.parametrize('radius', [1.0, 1e308])
def test_spherical_tiny_curve_contact_uses_original_longitude_order(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = 1e-322
    left = gm.LineString([(0, 0), (width, width)], space=space)
    separated = gm.LineString([(0, width), (width, 2 * width)], space=space)
    crossing = gm.LineString([(0, width), (width, 0)], space=space)
    metric = gm.Sphere(radius)

    assert not gm.dwithin(left, separated, 0.0, metric=metric)
    assert not gm.dwithin(separated, left, 0.0, metric=metric)
    assert gm.dwithin(left, crossing, 0.0, metric=metric)
    if radius == 1e308:
        # At this footprint the spherical curvature correction is below
        # coordinate publication; the perpendicular separation is width/sqrt(2).
        expected = width * radius * math.pi / 180 / math.sqrt(2)
        assert gm.distance(left, separated, metric=metric) == pytest.approx(
            expected, rel=1e-10, abs=0.0
        )


@pytest.mark.parametrize('radius', [1.0, 1e308])
def test_spherical_short_curve_separation_covers_unequal_longitude_windows(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = 1e-322
    left = gm.LineString([(0, 0), (width, width)], space=space)
    right = gm.LineString([(width * 0.5, width), (width * 2, width * 2.5)], space=space)
    metric = gm.Sphere(radius)

    assert not gm.dwithin(left, right, 0.0, metric=metric)
    assert not gm.dwithin(right, left, 0.0, metric=metric)
    assert not gm.dwithin(left.reverse(), right.reverse(), 0.0, metric=metric)
    if radius == 1e308:
        # At this footprint spherical curvature is below native publication;
        # the parallel native chords are separated by width/(2*sqrt(2)).
        expected = (width * radius) * math.pi / 180 / (2 * math.sqrt(2))
        assert gm.distance(left, right, metric=metric) == pytest.approx(
            expected, rel=1e-10, abs=0.0
        )
        assert gm.distance(right, left, metric=metric) == pytest.approx(
            expected, rel=1e-10, abs=0.0
        )


@pytest.mark.parametrize('radius', [1.0, 1e308])
def test_spherical_local_separation_covers_distinct_source_arcs(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0) * 4
    left = gm.LineString(
        [(width, width), (3 * width, 3 * width), (5 * width, 4 * width)], space=space
    )
    right = gm.LineString(
        [(width, 4 * width), (3 * width, 6 * width), (5 * width, 7 * width)],
        space=space,
    )
    metric = gm.Sphere(radius)

    # Each line has two genuinely different original great-circle arcs.
    # Longitude and latitude ranges overlap, but y-x separates the complete
    # curves. Every endpoint's angle would round to zero before sine evaluation.
    for first, second in (
        (left, right),
        (right, left),
        (left.reverse(), right.reverse()),
    ):
        assert not gm.dwithin(first, second, 0.0, metric=metric)
        if radius == 1e308:
            assert gm.distance(first, second, metric=metric) > 0.0
            first_point, second_point = gm.nearest_points(first, second, metric=metric)
            assert (first_point.x, first_point.y) != (second_point.x, second_point.y)


@pytest.mark.parametrize('radius', [1.0, 1e308])
def test_spherical_local_separation_keeps_nonconvex_source_support(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0) * 7
    outer = gm.LineString(
        [(0, 0), (0, 4 * width), (4 * width, 4 * width), (4 * width, 0)],
        space=space,
    )
    inner = gm.LineString([(2 * width, width), (2 * width, 3 * width)], space=space)
    metric = gm.Sphere(radius)

    # No plane separates the whole U from its interior line. Each actual
    # component is separated, and the open U does not occupy its convex hull.
    for first, second in ((outer, inner), (inner, outer)):
        assert not gm.dwithin(first, second, 0.0, metric=metric)
        if radius == 1e308:
            assert gm.distance(first, second, metric=metric) > 0.0


def test_spherical_local_union_separation_keeps_absorbed_original_point_contact():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0) * 4
    line = gm.LineString(
        [(width, width), (3 * width, 3 * width), (5 * width, 4 * width)], space=space
    )
    target = gm.LineString(
        [(width, 4 * width), (3 * width, 6 * width), (5 * width, 7 * width)],
        space=space,
    )
    contact = gm.Point(width, 4 * width, space=space)
    source = gm.GeometryCollection([line, contact], space=space)
    metric = gm.Sphere(1e308)

    # The point is absorbed at the common encoded site, but its actual input
    # position belongs to the target and prevents the line-only separation.
    assert gm.dwithin(source, target, 0.0, metric=metric)
    assert gm.dwithin(target, source, 0.0, metric=metric)
    assert gm.distance(source, target, metric=metric) == 0.0


@pytest.mark.parametrize('radius', [1.0, 1e308])
@pytest.mark.parametrize('reverse', [False, True])
def test_spherical_local_crossing_keeps_each_original_interior_field(radius, reverse):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0) * 32
    left = gm.LineString([(0.0, 0.0, 0.0, 7.0), (width, width, 80.0, 7.0)], space=space)
    right = gm.LineString(
        [(width * 0.5, width, 100.0, 11.0), (width * 0.75, width * 0.25, 180.0, 11.0)],
        space=space,
    )
    if reverse:
        left = left.reverse()
        right = right.reverse()
    metric = gm.Sphere(radius)

    assert gm.dwithin(left, right, 0.0, metric=metric)
    assert gm.distance(left, right, metric=metric) == 0.0
    first, second = gm.nearest_points(left, right, metric=metric)

    assert (first.x, first.y) == (width * 0.625, width * 0.625)
    assert (second.x, second.y) == (first.x, first.y)
    assert first.z == pytest.approx(50.0, rel=1e-10)
    assert second.z == pytest.approx(140.0, rel=1e-10)
    assert first.m == 7.0
    assert second.m == 11.0


def test_spherical_local_crossing_coalesces_geometry_without_erasing_field_occurrences():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0) * 32
    first_source = gm.LineString(
        [(0.0, 0.0, 0.0, 7.0), (width, width, 80.0, 7.0)], space=space
    )
    reversed_source = gm.LineString(
        [(width, width, 160.0, 7.0), (0.0, 0.0, 80.0, 7.0)], space=space
    )
    target = gm.LineString(
        [
            (width * 0.5, width, 100.0, 11.0),
            (width * 0.75, width * 0.25, 180.0, 11.0),
        ],
        space=space,
    )
    metric = gm.Sphere(1e308)

    for sources in ([first_source, reversed_source], [reversed_source, first_source]):
        source = gm.GeometryCollection(sources, space=space)
        first, second = gm.nearest_points(source, target, metric=metric)
        assert (first.x, first.y) == (width * 0.625, width * 0.625)
        assert (second.x, second.y) == (first.x, first.y)
        # At the crossing the two source records carry Z=50 and Z=130.
        assert first.z == pytest.approx(90.0, rel=1e-10)
        assert second.z == pytest.approx(140.0, rel=1e-10)
        assert first.m == 7.0
        assert second.m == 11.0


@pytest.mark.parametrize('swap', [False, True])
def test_spherical_midpoint_subarcs_keep_all_original_fields(swap):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0) * 16
    short = gm.LineString(
        [(0.0, 0.0, 0.0, 7.0), (width, width, 80.0, 7.0)], space=space
    )
    full = gm.LineString(
        [(-width, -width, 100.0, 7.0), (width, width, 260.0, 7.0)], space=space
    )
    separate = gm.LineString(
        [
            (0.0, width * 1.5, 1000.0, 19.0),
            (width, width * 1.5, 2000.0, 19.0),
        ],
        space=space,
    )
    probe = gm.Point(width * 0.5, width, z=900.0, m=7.0, space=space)
    metric = gm.Sphere(1e308)
    for reverse in [False, True]:
        parts = [short, full, separate]
        if reverse:
            parts = [part.reverse() for part in reversed(parts)]
        source = gm.GeometryCollection(parts, space=space)
        first, second = (
            gm.nearest_points(source, probe, metric=metric)
            if swap
            else gm.nearest_points(probe, source, metric=metric)
        )
        if swap:
            first, second = second, first
        assert (second.x, second.y) == (width * 0.75, width * 0.75)
        # The short and full records carry Z=60 and Z=240 at the same point.
        assert second.z == pytest.approx(150.0, rel=1e-10)
        assert second.m == 7.0
        assert first.z == 900.0
        assert first.m == 7.0


@pytest.mark.parametrize('swap', [False, True])
def test_spherical_contact_in_multicurve_keeps_only_actual_source_fields(swap):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0) * 16
    crossed = gm.LineString(
        [(0.0, 0.0, 0.0, 7.0), (width, width, 80.0, 7.0)], space=space
    )
    separate = gm.LineString(
        [(0.0, width * 1.25, 1000.0, 19.0), (width, width * 1.5, 2000.0, 19.0)],
        space=space,
    )
    target = gm.LineString(
        [
            (width * 0.5, width, 100.0, 11.0),
            (width * 0.75, width * 0.25, 180.0, 11.0),
        ],
        space=space,
    )
    metric = gm.Sphere(1e308)

    for parts in ([crossed, separate], [separate, crossed]):
        source = gm.GeometryCollection(parts, space=space)
        first, second = (
            gm.nearest_points(target, source, metric=metric)
            if swap
            else gm.nearest_points(source, target, metric=metric)
        )
        if swap:
            first, second = second, first
        # Only the first geometric curve meets the target. All its fields
        # belong to the interior crossing, not to the shared encoded node.
        assert (first.x, first.y) == (width * 0.625, width * 0.625)
        assert (second.x, second.y) == (first.x, first.y)
        assert first.z == pytest.approx(50.0, rel=1e-10)
        assert second.z == pytest.approx(140.0, rel=1e-10)
        assert first.m == 7.0
        assert second.m == 11.0


@pytest.mark.parametrize('swap', [False, True])
@pytest.mark.parametrize('distant', ['none', 'curve', 'encoded_contact'])
def test_spherical_contact_between_multicurves_keeps_actual_interior_fields(
    swap, distant
):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0) * 16
    crossed = gm.LineString(
        [(0.0, 0.0, 0.0, 7.0), (width, width, 80.0, 7.0)], space=space
    )
    left_extra = gm.LineString(
        [(0.0, width * 1.25, 1000.0, 19.0), (width, width * 1.5, 2000.0, 19.0)],
        space=space,
    )
    target = gm.LineString(
        [
            (width * 0.5, width, 100.0, 11.0),
            (width * 0.75, width * 0.25, 180.0, 11.0),
        ],
        space=space,
    )
    right_extra = gm.LineString(
        [(width * 1.25, 0.0, 3000.0, 23.0), (width * 1.5, width, 4000.0, 23.0)],
        space=space,
    )
    metric = gm.Sphere(1e308)
    for reverse in [False, True]:
        left_parts = [crossed, left_extra]
        right_parts = [target, right_extra]
        if distant == 'curve':
            left_parts.append(
                gm.LineString(
                    [(40.0, 35.0, 5000.0, 29.0), (80.0, 50.0, 6000.0, 29.0)],
                    space=space,
                )
            )
        elif distant == 'encoded_contact':
            left_parts.append(
                gm.LineString(
                    [
                        (math.ulp(0.0) * 12, 50.0, 5000.0, 29.0),
                        (math.ulp(0.0) * 20, 50.0, 6000.0, 29.0),
                    ],
                    space=space,
                )
            )
            right_parts.append(
                gm.LineString(
                    [(0.0, 49.0, 7000.0, 31.0), (0.0, 51.0, 8000.0, 31.0)],
                    space=space,
                )
            )
        if reverse:
            left_parts.reverse()
            right_parts.reverse()
        left = gm.GeometryCollection(left_parts, space=space)
        right = gm.GeometryCollection(right_parts, space=space)
        first, second = (
            gm.nearest_points(right, left, metric=metric)
            if swap
            else gm.nearest_points(left, right, metric=metric)
        )
        if swap:
            first, second = second, first
        assert (first.x, first.y) == (width * 0.625, width * 0.625)
        assert (second.x, second.y) == (first.x, first.y)
        assert first.z == pytest.approx(50.0, rel=1e-10)
        assert second.z == pytest.approx(140.0, rel=1e-10)
        assert first.m == 7.0
        assert second.m == 11.0


@pytest.mark.parametrize('swap', [False, True])
@pytest.mark.parametrize('distant', ['none', 'curve', 'local_curve', 'point'])
def test_spherical_disjoint_multicurves_keep_separate_local_components(swap, distant):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    spacing = math.ulp(0.0)

    def segment(first, last):
        return gm.LineString(
            [(spacing * first, spacing * first), (spacing * last, spacing * last)],
            space=space,
        )

    for reverse in [False, True]:
        left_parts = [segment(-16, -8), segment(16, 24)]
        right_parts = [segment(-24, -22), segment(0, 8)]
        if distant == 'curve':
            left_parts.append(gm.LineString([(40.0, 35.0), (80.0, 50.0)], space=space))
        elif distant == 'local_curve':
            left_parts.append(
                gm.LineString([(40.0, 35.0), (40.0 + 1e-9, 35.0 + 1e-9)], space=space)
            )
        elif distant == 'point':
            left_parts.append(gm.Point(60.0, 45.0, space=space))
        if reverse:
            left_parts.reverse()
            right_parts.reverse()
        left = gm.GeometryCollection(left_parts, space=space)
        right = gm.GeometryCollection(right_parts, space=space)
        if swap:
            left, right = right, left
        # Each operand has a component inside the other's total coordinate
        # ranges. Only the separate complete covers exclude all contact pairs.
        # A far component cannot discard the tiny components' separation.
        assert not gm.dwithin(left, right, 0.0, metric=gm.Sphere(1.0))
        metric = gm.Sphere(1e308)
        distance = gm.distance(left, right, metric=metric)
        expected = (spacing * 6 * 1e308) * (math.pi / 180.0) * math.sqrt(2.0)
        assert distance == pytest.approx(expected, rel=1e-8, abs=0.0)
        assert not gm.dwithin(left, right, expected * 0.5, metric=metric)
        assert gm.dwithin(left, right, expected * 2.0, metric=metric)
        first, second = gm.nearest_points(left, right, metric=metric)
        assert {(first.x, first.y), (second.x, second.y)} == {
            (-16 * spacing, -16 * spacing),
            (-22 * spacing, -22 * spacing),
        }


def test_spherical_disjoint_multicurves_keep_original_endpoint_fields():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    spacing = math.ulp(0.0)

    def segment(first, last, z, measure):
        return gm.LineString(
            [
                (spacing * first, spacing * first, z, measure),
                (spacing * last, spacing * last, z + 10.0, measure + 1.0),
            ],
            space=space,
        )

    left = gm.GeometryCollection(
        [
            gm.LineString(
                [(40.0, 35.0, 1.0, 2.0), (80.0, 50.0, 3.0, 4.0)], space=space
            ),
            segment(16, 24, 30.0, 40.0),
            segment(-16, -8, 10.0, 20.0),
        ],
        space=space,
    )
    right = gm.GeometryCollection(
        [segment(0, 8, 70.0, 80.0), segment(-24, -22, 50.0, 60.0)],
        space=space,
    )
    for first_input, second_input in [(left, right), (right, left)]:
        first, second = gm.nearest_points(
            first_input, second_input, metric=gm.Sphere(1e308)
        )
        actual = {
            (first.x, first.y): (first.z, first.m),
            (second.x, second.y): (second.z, second.m),
        }
        assert actual == {
            (-16 * spacing, -16 * spacing): (10.0, 20.0),
            (-22 * spacing, -22 * spacing): (60.0, 61.0),
        }


@pytest.mark.parametrize('swap', [False, True])
def test_spherical_parallel_multicurves_do_not_inherit_witness_rounding(swap):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    spacing = math.ulp(0.0)

    def segment(first, last):
        return gm.LineString(
            [
                (spacing * first[0], spacing * first[1]),
                (spacing * last[0], spacing * last[1]),
            ],
            space=space,
        )

    for reverse in [False, True]:
        left_parts = [segment((0, 0), (16, 16)), segment((20, 0), (24, 1))]
        right_parts = [segment((0, 1), (16, 17)), segment((20, 20), (24, 21))]
        if reverse:
            left_parts.reverse()
            right_parts.reverse()
        left = gm.GeometryCollection(left_parts, space=space)
        right = gm.GeometryCollection(right_parts, space=space)
        if swap:
            left, right = right, left
        # The parallel sources have a one-native-ULP gap. Rounded witnesses
        # may share XY, but their publication error cannot erase that gap.
        assert not gm.dwithin(left, right, 0.0, metric=gm.Sphere(1.0))
        assert gm.distance(left, right, metric=gm.Sphere(1e308)) > 0.0


@pytest.mark.parametrize('swap', [False, True])
def test_spherical_contact_in_mixed_support_keeps_genuine_original_point(swap):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0) * 16
    single = gm.LineString([(0.0, 0.0, 0.0, 7.0), (width, 0.0, 80.0, 7.0)], space=space)
    separate = gm.LineString(
        [(0.0, width * 1.25, 1000.0, 19.0), (width, width * 1.5, 2000.0, 19.0)],
        space=space,
    )
    contact = gm.Point(width * 0.5, 0.0, z=900.0, m=13.0, space=space)
    metric = gm.Sphere(1e308)

    for parts in ([separate, contact], [contact, separate]):
        mixed = gm.GeometryCollection(parts, space=space)
        first, second = (
            gm.nearest_points(mixed, single, metric=metric)
            if swap
            else gm.nearest_points(single, mixed, metric=metric)
        )
        if swap:
            first, second = second, first
        assert (first.x, first.y) == (width * 0.5, 0.0)
        assert (second.x, second.y) == (first.x, first.y)
        assert first.z == pytest.approx(40.0, rel=1e-10)
        assert first.m == 7.0
        assert second.z == 900.0
        assert second.m == 13.0


def test_sphere_measures_chart_length_and_area_on_selected_surface():
    space = gm.Space(crs='OGC:CRS84', model='chart')
    radius = 1_000_000.0
    chart = gm.Space(crs='+proj=longlat +a=6378137 +f=0.1 +type=crs', model='chart')
    line = gm.LineString([(0, 0), (90, 0)], space=chart)
    polygon = gm.Polygon([(0, 0), (90, 0), (90, 30), (0, 30)], space=space)

    assert gm.length(line, metric=gm.Sphere(radius)) == pytest.approx(
        math.pi * radius / 2, rel=1e-12
    )
    assert gm.area(polygon, metric=gm.Sphere(radius)) == pytest.approx(
        radius**2 * math.pi / 4, rel=1e-12
    )
    query = gm.Point(45, 0, space=chart)
    assert line.line_locate(query, metric=gm.Sphere(radius)) == pytest.approx(
        math.pi * radius / 4, rel=1e-10
    )
    assert line.line_locate(query, metric=gm.Sphere(2 * radius)) == pytest.approx(
        math.pi * radius / 2, rel=1e-10
    )


@pytest.mark.parametrize(
    ('name', 'factor', 'half_turn', 'expected_angle'),
    [
        ('degree', math.pi / 180, 180.0, 0.0),
        ('grad', math.pi / 200, 200.0, 0.0),
        ('radian', 1.0, math.pi, 2.4492935982947064e-16),
    ],
    ids=['degree', 'grad', 'radian'],
)
def test_spherical_stored_seam_angles_preserve_native_records(
    name, factor, half_turn, expected_angle
):
    crs = (
        'GEOGCS["Native angular source",DATUM["WGS_1984",'
        'SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],'
        f'UNIT["{name}",{factor!r}],AXIS["Longitude",EAST],AXIS["Latitude",NORTH]]'
    )
    line = gm.LineString(
        [(-half_turn, 0.0), (half_turn, 0.0)],
        z=[11.0, 23.0],
        m=[101.0, 205.0],
        space=gm.Space(crs=crs, model='spherical'),
    )
    # The radian answer is twice the difference between mathematical pi and
    # its stored binary64 approximation, evaluated independently at 100 digits.
    expected = 7.0 * expected_angle
    actual = gm.length(line, metric=gm.Sphere(7.0))
    left = gm.Point(-half_turn, 0, space=line.space)
    right = gm.Point(half_turn, 0, space=line.space)
    assert gm.distance(left, right, metric=gm.Sphere(7)) == pytest.approx(
        expected, rel=32 * math.ulp(1.0), abs=0.0
    )
    assert gm.dwithin(left, right, 0, metric=gm.Sphere(7)) == (expected == 0)
    if expected_angle:
        assert actual > 0.0
        assert actual == pytest.approx(expected, rel=32 * math.ulp(1.0), abs=0.0)
    else:
        assert actual == 0.0
    packed = gm.length(gm.GeometryArray([line, None]), metric=gm.Sphere(7.0))
    assert packed[0] == actual
    assert math.isnan(packed[1])
    np.testing.assert_array_equal(
        line.coords, [(-half_turn, 0.0, 11.0, 101.0), (half_turn, 0.0, 23.0, 205.0)]
    )


def test_spherical_represented_radian_half_turn_has_one_native_minor_carrier():
    crs = (
        'GEOGCS["Radian source",DATUM["WGS_1984",'
        'SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],'
        'UNIT["radian",1],AXIS["Longitude",EAST],AXIS["Latitude",NORTH]]'
    )
    space = gm.Space(crs=crs, model='spherical')
    line = gm.LineString([(0.0, 0.0), (math.pi, 0.0)], space=space)
    assert gm.length(line, metric=gm.Sphere(7.0)) == pytest.approx(
        7.0 * math.pi, rel=32 * math.ulp(1.0)
    )
    assert gm.intersects(line, gm.Point(math.pi / 2, 0.0, space=space))
    assert gm.disjoint(line, gm.Point(math.pi / 2, 0.25, space=space))


def test_sphere_radius_admission_and_cartesian_space():
    for radius in [0.0, -1.0, math.inf, math.nan]:
        with pytest.raises(ValueError, match='Sphere radius'):
            gm.Sphere(radius)
    point = gm.Point(0, 0)
    with pytest.raises(gm.GeometryError):
        gm.distance(point, gm.Point(1, 0), metric=gm.Sphere(1))
    chart = gm.Space(crs='OGC:CRS84', model='chart')
    with pytest.raises(gm.GeometryError):
        gm.distance(
            gm.Point(0, 0, space=chart), gm.Point(1, 0, space=chart), metric='cartesian'
        )
    spherical = gm.Space(crs='OGC:CRS84', model='spherical')
    point = gm.Point(0, 0, space=chart)
    line = gm.LineString([(1, 0), (2, 0)], space=spherical)
    for left, right in [(point, line), (line, point)]:
        with pytest.raises(gm.GeometryError):
            gm.distance(left, right, metric='cartesian')
    with pytest.raises(gm.GeometryError):
        gm.distance(gm.Point(0, 0), gm.Point(1, 0), unit='planar')


def test_nearest_points_resolves_each_mixed_model_pair():
    chart = gm.Space(crs='OGC:CRS84', model='chart')
    spherical = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.GeometryArray([
        gm.Point(0, 0, space=chart),
        gm.LineString([(0, 0), (2, 0)], space=chart),
    ])
    right = gm.GeometryArray([
        gm.LineString([(1, 0), (2, 0)], space=spherical),
        gm.Point(1, 0, space=spherical),
    ])
    first, second = gm.nearest_points(left, right, metric=gm.Sphere(1))
    assert first.space == chart
    assert second.space == spherical
    assert first[0].x == pytest.approx(0)
    assert second[0].x == pytest.approx(1)
    assert first[1].x == pytest.approx(1)
    assert second[1].x == pytest.approx(1)
    connector = gm.shortest_line(left[0], right[0], metric=gm.Sphere(1))
    assert connector.space == spherical
    assert gm.shortest_line(right[0], left[0], metric=gm.Sphere(1)).space == spherical
    for first_point, second_point in [(left[0], right[1]), (right[1], left[0])]:
        first, second = gm.nearest_points(
            first_point, second_point, metric=gm.Sphere(1)
        )
        assert first.space == first_point.space
        assert second.space == second_point.space
        with pytest.raises(gm.GeometryError, match='align their Spaces'):
            gm.shortest_line(first_point, second_point, metric=gm.Sphere(1))
    with pytest.raises(gm.GeometryError, match='one output Space'):
        gm.shortest_line(left, right, metric=gm.Sphere(1))


@pytest.mark.parametrize('neutral_first', [True, False])
@pytest.mark.parametrize('swap', [True, False])
def test_shortest_line_array_resolves_neutral_rows_at_finalization(neutral_first, swap):
    chart = gm.Space(crs='OGC:CRS84', model='chart')
    spherical = gm.Space(crs='OGC:CRS84', model='spherical')
    pairs = [
        (gm.Point(0, 0, space=chart), gm.Point(1, 0, space=spherical)),
        (
            gm.Point(0, 0, space=chart),
            gm.LineString([(1, 0), (2, 0)], space=spherical),
        ),
    ]
    if not neutral_first:
        pairs.reverse()
    left = gm.GeometryArray([left for left, _ in pairs])
    right = gm.GeometryArray([right for _, right in pairs])
    if swap:
        left, right = right, left

    result = gm.shortest_line(left, right, metric=gm.Sphere(1))
    assert result.space == spherical
    assert len(result) == 2


def test_planar_geographic_witness_retains_physical_preimage():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    point = gm.Point(360, 0, space=space)
    region = gm.box(-1, -1, 1, 1, space=space)
    first, second = gm.nearest_points(point, region, metric=gm.Sphere(1))
    assert first.x == 360
    assert second.x == 0
    assert gm.distance(point, region, metric=gm.Sphere(1)) == 0
    with pytest.raises(gm.GeometryError, match='geographic Space'):
        gm.shortest_line(point, region, metric=gm.Sphere(1))


def test_planar_physical_connector_handles_polar_and_antipodal_routes():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    start = gm.Point(0, 0, space=space)
    end = gm.Point(180, 0, space=space)
    connector = gm.shortest_line(start, end, metric=gm.Sphere(1))
    assert connector.space == space
    assert gm.length(connector, metric=gm.Sphere(1)) == pytest.approx(math.pi)
    north = gm.Point(0, 10, space=space)
    opposite = gm.Point(180, 10, space=space)
    for first, last in [(north, opposite), (opposite, north)]:
        for metric in [None, gm.Sphere(1)]:
            with pytest.raises(gm.GeometryError, match='geographic Space'):
                gm.shortest_line(first, last, metric=metric)


def test_planar_radian_near_half_turn_connector_keeps_native_branch():
    crs = (
        'GEOGCS["Radian source",DATUM["WGS_1984",'
        'SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],'
        'UNIT["radian",1],AXIS["Longitude",EAST],AXIS["Latitude",NORTH]]'
    )
    space = gm.Space(crs=crs, model='planar')
    start = gm.Point(0.0, 1e-16, space=space)
    end = gm.Point(math.pi, 1e-16, space=space)
    connector = gm.shortest_line(start, end, metric=gm.Sphere(1.0))
    assert connector.space == space
    assert tuple(connector.coords[0]) == (start.x, start.y)
    assert tuple(connector.coords[-1]) == (end.x, end.y)
    assert gm.length(connector, metric=gm.Sphere(1.0)) == pytest.approx(
        math.pi, abs=1e-6
    )
    midpoint_latitude = math.atan2(
        math.sin(start.y), math.cos(start.y) * math.cos(math.pi / 2)
    )
    assert max(point[1] for point in connector.coords) == pytest.approx(
        midpoint_latitude, abs=1e-5
    )


def test_cartesian_metric_and_metre_units_are_independent():
    space = gm.Space(crs=FOOT_CRS)
    left = gm.Point(0, 0, space=space)
    right = gm.Point(3, 4, space=space)

    assert gm.distance(left, right, metric='cartesian') == pytest.approx(5.0)
    assert gm.distance(left, right, metric='cartesian', unit='meters') == pytest.approx(
        5.0 * FOOT_UNIT_M
    )


def test_sphere_value_is_immutable_and_round_trips():
    sphere = gm.Sphere(1_000_000)
    assert sphere.radius == 1_000_000
    assert gm.Sphere().radius is None
    assert copy.copy(sphere) == sphere
    assert copy.deepcopy(sphere) == sphere
    assert pickle.loads(pickle.dumps(sphere)) == sphere
    assert hash(pickle.loads(pickle.dumps(sphere))) == hash(sphere)
    with pytest.raises(AttributeError):
        sphere.radius = 2_000_000


@pytest.mark.parametrize('radius', [math.ulp(0.0), 1.0, 1e308])
def test_full_circle_metrics_and_context_survive_missing_rows(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    full = gm.Polygon.full(space=space)
    sphere = gm.Sphere(radius)

    enclosing = full.minimum_bounding_circle(metric=sphere)
    inscribed = full.maximum_inscribed_circle(metric=sphere)
    assert enclosing.space == inscribed.space == space
    assert enclosing.metric == inscribed.metric == sphere
    assert enclosing.unit == inscribed.unit == 'meters'
    if math.isfinite(math.pi * radius):
        assert enclosing.radius == pytest.approx(
            math.pi * radius, rel=4 * math.ulp(1.0), abs=math.ulp(math.pi * radius)
        )
    else:
        assert math.isinf(enclosing.radius)
    assert math.isinf(inscribed.radius)
    assert enclosing != inscribed
    assert enclosing.to_geometry() == full
    assert inscribed.to_geometry() == full
    for circle in (enclosing, inscribed):
        restored = pickle.loads(pickle.dumps(circle))
        assert restored == circle
        assert restored.metric == sphere
        assert restored.to_geometry() == full

    circles = gm.GeometryArray([full, None], space=space).maximum_inscribed_circle(
        metric=sphere
    )
    assert circles.space == space
    assert circles.metric == sphere
    assert circles.unit == 'meters'
    assert math.isinf(circles.radius[0])
    assert math.isnan(circles.radius[1])
    assert circles[1] is None
    missing = gm.GeometryArray([None], space=space).maximum_inscribed_circle(
        metric=sphere
    )
    assert (
        missing.space == space and missing.metric == sphere and missing.unit == 'meters'
    )
    with pytest.raises(gm.GeometryError):
        missing.to_geometry(tolerance=-1)
    for empty in (
        circles[:0],
        gm.GeometryArray([], space=space).maximum_inscribed_circle(metric=sphere),
    ):
        assert len(empty) == 0
        assert empty.space == space
        assert empty.metric == sphere
        assert empty.unit == 'meters'
        restored = pickle.loads(pickle.dumps(empty))
        assert restored == empty
        assert restored.space == space
        assert restored.metric == sphere
        assert restored.unit == 'meters'
        with pytest.raises(gm.GeometryError):
            restored.to_geometry(tolerance=-1)


@pytest.mark.parametrize('fractions', [(0.0, 1.0), (0.0, 0.5, 1.0)])
def test_spherical_circle_radius_survives_overflowing_surface_diameter(fractions):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    angle_degrees = 1e-307
    radius = 1e308
    source = gm.MultiPoint(
        [(angle_degrees * fraction, 0.0) for fraction in fractions], space=space
    )
    expected = (math.radians(angle_degrees) * radius) / 2.0
    sphere = gm.Sphere(radius)

    scalar = source.minimum_bounding_circle(metric=sphere)
    batch = gm.GeometryArray([source, None], space=space).minimum_bounding_circle(
        metric=sphere
    )
    assert math.isfinite(expected) and expected > 0.0
    assert scalar.radius == pytest.approx(expected, rel=0.002)
    assert batch[0].radius == pytest.approx(expected, rel=0.002)
    assert batch[1] is None


def test_planar_circle_keeps_physical_scale_when_unit_angle_underflows():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    longitude = 1e-322
    sphere_radius = 1e308
    source = gm.MultiPoint([(0.0, 0.0), (longitude, 0.0)], space=space)
    metric = gm.Sphere(sphere_radius)
    circle = source.minimum_bounding_circle(metric=metric)
    expected = ((longitude * sphere_radius) * math.pi / 180.0) / 2.0

    assert expected > 0.0
    assert circle.radius == pytest.approx(expected, rel=0.002, abs=0.0)
    assert circle.radius >= expected * (1.0 - 1e-14)
    assert 0.0 < circle.center.x < longitude
    for x in [0.0, longitude]:
        distance = math.hypot(
            (circle.center.x - x) * sphere_radius,
            circle.center.y * sphere_radius,
        ) * (math.pi / 180.0)
        assert circle.radius >= distance * (1.0 - 1e-14)
    assert pickle.loads(pickle.dumps(circle)) == circle
    circles = gm.GeometryArray([source, None]).minimum_bounding_circle(metric=metric)
    assert circles[0].radius == pytest.approx(expected, rel=0.002, abs=0.0)
    assert circles[1] is None


def test_planar_circle_keeps_subradian_line_midpoint():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    longitude = 1e-322
    sphere_radius = 1e308
    source = gm.LineString([(0.0, 0.0), (longitude, 0.0)], space=space)
    circle = source.minimum_bounding_circle(metric=gm.Sphere(sphere_radius))
    expected = ((longitude * sphere_radius) * math.pi / 180.0) / 2.0

    assert circle.radius == pytest.approx(expected, rel=0.01, abs=0.0)


def test_spherical_circle_keeps_distinct_points_with_one_rounded_ray():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    longitude = 1e-322
    radius = 1e308
    points = gm.MultiPoint([(0.0, 0.0), (longitude, 0.0)], space=space)
    circle = points.minimum_bounding_circle(metric=gm.Sphere(radius))
    expected = ((longitude * radius) * math.pi / 180.0) / 2.0

    assert circle.radius == pytest.approx(expected, rel=0.002, abs=0.0)
    assert circle.radius > 0.0


def test_spherical_circle_keeps_nonzero_line_with_one_rounded_ray():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    longitude = 1e-322
    radius = 1e308
    line = gm.LineString([(0.0, 0.0), (longitude, 0.0)], space=space)
    circle = line.minimum_bounding_circle(metric=gm.Sphere(radius))
    expected = ((longitude * radius) * math.pi / 180.0) / 2.0

    assert circle.radius == pytest.approx(expected, rel=0.002, abs=0.0)
    assert circle.radius > 0.0


def test_spherical_circle_keeps_mixed_point_line_with_one_rounded_ray():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    longitude = 1e-322
    radius = 1e308
    source = gm.GeometryCollection([
        gm.Point(0.0, 0.0, space=space),
        gm.LineString([(0.0, 0.0), (longitude, 0.0)], space=space),
    ])
    circle = source.minimum_bounding_circle(metric=gm.Sphere(radius))
    expected = ((longitude * radius) * math.pi / 180.0) / 2.0

    assert circle.radius == pytest.approx(expected, rel=0.002, abs=0.0)
    assert circle.radius > 0.0


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize('kind', ['points', 'line'])
def test_physical_circle_covers_sources_when_the_midpoint_rounds_to_an_endpoint(
    model, kind
):
    space = gm.Space(crs='OGC:CRS84', model=model)
    width = math.ulp(0.0)
    coordinates = [(0.0, 0.0), (width, 0.0)]
    source = (
        gm.MultiPoint(coordinates, space=space)
        if kind == 'points'
        else gm.LineString(coordinates, space=space)
    )
    metric = gm.Sphere(1e308)
    circle = source.minimum_bounding_circle(metric=metric)
    required = max(
        gm.distance(circle.center, gm.Point(x, y, space=space), metric=metric)
        for x, y in coordinates
    )

    assert circle.center.x in (0.0, width)
    assert circle.center.y == 0.0
    assert required > 0
    assert circle.radius >= required
    assert circle.radius == pytest.approx(required, rel=1e-8, abs=0.0)


def test_spherical_distance_retains_tiny_original_arc_scale():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = math.ulp(0.0)
    radius = 1e308
    source = gm.LineString([(0.0, 0.0), (width, 0.0)], space=space)
    point = gm.Point(0.0, width, space=space)
    expected = (width * radius) * (math.pi / 180.0)

    assert gm.distance(point, source, metric=gm.Sphere(radius)) == pytest.approx(
        expected, rel=1e-8, abs=0.0
    )


def test_planar_circle_keeps_positive_radius_when_display_rounds_to_zero():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    longitude = 1e-322
    metric = gm.Sphere(1.0)
    points = gm.MultiPoint([(0.0, 0.0), (longitude, 0.0)], space=space)
    circle = points.minimum_bounding_circle(metric=metric)
    zero = circle.center.minimum_bounding_circle(metric=metric)

    assert circle.radius == 0.0
    assert 0.0 < circle.center.x < longitude
    assert circle != zero
    assert pickle.loads(pickle.dumps(circle)) == circle


def test_planar_inscribed_circle_keeps_subradian_area_clearance():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    extent = math.ulp(0.0) * 80
    sphere_radius = 1e308
    source = gm.Polygon(
        [(0, 0), (extent, 0), (extent, extent), (0, extent), (0, 0)],
        space=space,
    )
    circle = source.maximum_inscribed_circle(metric=gm.Sphere(sphere_radius))
    expected = ((extent * sphere_radius) * math.pi / 180.0) / 2.0

    assert circle.radius == pytest.approx(expected, rel=0.002, abs=0.0)
    assert circle.radius <= expected * (1.0 + 1e-14)
    assert 0.0 < circle.center.x < extent
    assert 0.0 < circle.center.y < extent
    clearance = min(
        circle.center.x,
        extent - circle.center.x,
        circle.center.y,
        extent - circle.center.y,
    )
    assert circle.radius <= (clearance * sphere_radius) * (math.pi / 180.0) * (
        1.0 + 1e-14
    )


def test_planar_inscribed_circle_preserves_small_source_angles():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    extent = 2e-20
    sphere_radius = 1e308
    source = gm.Polygon(
        [(0, 0), (extent, 0), (extent, extent), (0, extent), (0, 0)],
        space=space,
    )
    circle = source.maximum_inscribed_circle(metric=gm.Sphere(sphere_radius))
    expected = ((extent * sphere_radius) * math.pi / 180.0) / 2.0

    assert circle.radius == pytest.approx(expected, rel=0.002, abs=0.0)
    assert circle.radius <= expected * (1.0 + 1e-14)


@pytest.mark.parametrize('reverse', [False, True])
def test_planar_inscribed_circle_uses_a_tiny_diagonal_source_edge(reverse):
    space = gm.Space(crs='OGC:CRS84', model='planar')
    extent = math.ulp(0.0) * 4096
    sphere_radius = 1e308
    ring = [(0, 0), (extent, 0), (0, extent), (0, 0)]
    source = gm.Polygon(list(reversed(ring)) if reverse else ring, space=space)
    circle = source.maximum_inscribed_circle(metric=gm.Sphere(sphere_radius))
    expected = (
        (extent * sphere_radius) * (math.pi / 180.0) * (1.0 - 1.0 / math.sqrt(2.0))
    )

    assert circle.radius == pytest.approx(expected, rel=0.002, abs=0.0)
    assert circle.radius <= expected * (1.0 + 1e-14)
    assert 0.0 < circle.center.x < extent
    assert 0.0 < circle.center.y < extent
    clearance = min(
        circle.center.x * sphere_radius,
        circle.center.y * sphere_radius,
        ((extent - circle.center.x - circle.center.y) * sphere_radius) / math.sqrt(2.0),
    )
    assert circle.radius <= clearance * (math.pi / 180.0) * (1.0 + 1e-14)


def test_spherical_circle_measures_a_tiny_complete_source_arc():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    angle_degrees = 1e-307
    radius = 1e308
    source = gm.LineString([(0.0, 0.0), (angle_degrees, 0.0)], space=space)
    circle = source.minimum_bounding_circle(metric=gm.Sphere(radius))
    expected = (math.radians(angle_degrees) * radius) / 2.0

    assert math.isfinite(circle.radius)
    assert circle.radius == pytest.approx(expected, rel=0.002)


def test_spherical_antipodal_circle_keeps_finite_half_diameter():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.MultiPoint([(0, 0), (180, 0)], space=space)
    circle = source.minimum_bounding_circle(metric=gm.Sphere(1e308))

    assert math.isfinite(circle.radius)
    assert circle.radius == pytest.approx((math.pi / 2) * 1e308, rel=0.002)


def test_spherical_finite_circle_with_overflowing_radius_is_not_full():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    latitude = math.degrees(math.asin(1 / math.sqrt(3)))
    source = gm.MultiPoint(
        [(45, latitude), (-135, latitude), (135, -latitude), (-45, -latitude)],
        space=space,
    )
    circle = source.minimum_bounding_circle(metric=gm.Sphere(1e308))

    # The optimal tetrahedron cap is larger than f64::MAX in metres but
    # still excludes a neighborhood of the center's antipode.
    assert math.isinf(circle.radius)
    restored = pickle.loads(pickle.dumps(circle))
    center = restored.center
    antipode = gm.Point((center.x + 360) % 360 - 180, -center.y, space=space)
    disk = restored.to_geometry()
    assert gm.covers(disk, source)
    assert not gm.covers(disk, antipode)


def test_planar_finite_circle_retains_native_radius_when_metre_display_overflows():
    space = gm.Space(
        crs='+proj=eqc +datum=WGS84 +to_meter=2 +type=crs',
        model='planar',
    )
    extent = 9e307
    polygon = gm.Polygon(
        [(-extent, -extent), (extent, -extent), (extent, extent), (-extent, extent)],
        space=space,
    )
    circle = polygon.maximum_inscribed_circle(metric='cartesian', unit='meters')

    assert math.isinf(circle.radius)
    restored = pickle.loads(pickle.dumps(circle))
    assert restored.space == space
    assert restored.unit == 'meters'
    assert math.isinf(restored.radius)
    disk = restored.to_geometry()
    assert not disk.is_empty
    assert gm.covers(polygon, disk)
    batch = gm.GeometryArray([polygon, None], space=space).maximum_inscribed_circle(
        metric='cartesian', unit='meters'
    )
    restored_batch = pickle.loads(pickle.dumps(batch))
    assert math.isinf(restored_batch[0].radius)
    assert restored_batch[1] is None
    assert gm.covers(polygon, restored_batch[0].to_geometry())


def test_planar_circle_scales_an_overflowing_native_radius_before_display():
    space = gm.Space(crs=FOOT_CRS, model='planar')
    extent = 1.7e308
    source = gm.MultiPoint(
        [(-extent, -extent), (extent, -extent), (extent, extent), (-extent, extent)],
        space=space,
    )
    expected = (extent * FOOT_UNIT_M) * math.sqrt(2.0)

    assert math.isfinite(expected)
    circle = source.minimum_bounding_circle(metric='cartesian', unit='meters')
    assert circle.radius == pytest.approx(expected, rel=1e-14)
    restored = pickle.loads(pickle.dumps(circle))
    assert restored.radius == pytest.approx(expected, rel=1e-14)


def test_planar_buffer_tolerance_and_nullable_array_use_the_same_boundary():
    point = gm.Point(0, 0)
    buffered = point.buffer(10, tolerance=0.1, metric='cartesian')
    clearance = gm.distance(point, buffered.boundary(), metric='cartesian')

    assert 9.9 <= clearance <= 10
    batch = gm.GeometryArray([point, None]).buffer(
        10, tolerance=0.1, metric='cartesian'
    )
    assert batch[0] == buffered
    assert batch[1] is None


@pytest.mark.parametrize('distance', [0.4, 2.5])
def test_spherical_point_buffer_uses_selected_surface_and_region(distance):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    point = gm.Point(0, 0, space=space)
    antipode = gm.Point(180, 0, space=space)
    sphere = gm.Sphere(1)
    buffered = point.buffer(distance, tolerance=0.005, metric=sphere)

    assert buffered.space == space
    assert gm.covers(buffered, point)
    assert not gm.covers(buffered, antipode)
    clearance = gm.distance(point, buffered.boundary(), metric=sphere)
    assert clearance == pytest.approx(distance, abs=0.005)
    batch = gm.GeometryArray([point, None], space=space).buffer(
        distance, tolerance=0.005, metric=sphere
    )
    assert batch[0] == buffered
    assert batch[1] is None


def test_spherical_point_buffer_keeps_empty_and_full_outcomes_distinct():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    point = gm.Point(0, 0, space=space)
    sphere = gm.Sphere(1)

    assert point.buffer(0, metric=sphere).is_empty
    assert point.buffer(math.pi + 0.1, metric=sphere) == gm.Polygon.full(space=space)


def test_full_spherical_buffer_is_full_for_each_finite_sign():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    full = gm.Polygon.full(space=space)
    sphere = gm.Sphere(1)

    for distance in (-0.5, 0.0, 0.5):
        assert full.buffer(distance, metric=sphere) == full
        batch = gm.GeometryArray([full, None], space=space).buffer(
            distance, metric=sphere
        )
        assert batch[0] == full
        assert batch[1] is None


def test_full_spherical_buffer_with_default_metric_needs_no_local_frame():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    full = gm.Polygon.full(space=space)
    for distance in (-1.0, 0.0, 1.0):
        assert full.buffer(distance) == full


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_geographic_zero_buffer_keeps_selected_area_and_discards_linework(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    polygon = gm.Polygon([(170, 0), (-170, 0), (180, 20)], space=space)
    line = gm.LineString([(0, 0), (1, 0)], space=space)
    source = gm.GeometryCollection([polygon, line], space=space)
    buffered = source.buffer(0)

    assert buffered.space == space
    assert gm.equals(buffered, polygon)
    assert line.buffer(0).is_empty


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_zero_buffer_synthesizes_xy_in_scalar_and_nullable_rows(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.from_wkt(
        'POLYGON ZM ((0 0 2 10, 1 0 4 20, 1 1 6 30, 0 1 8 40, 0 0 2 10))',
        space=space,
    )
    scalar = source.buffer(0)
    rows = gm.GeometryArray([source, None], space=space).buffer(0)

    assert scalar.space == space
    assert not scalar.has_z and not scalar.has_m
    assert rows.space == space
    assert rows[1] is None
    assert not rows[0].has_z and not rows[0].has_m
    assert gm.equals(rows[0], scalar)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_negative_geographic_nonareal_buffers_are_empty_without_projection(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    point = gm.Point(179, 80, space=space)
    line = gm.LineString([(170, 5), (-170, 5)], space=space)
    collection = gm.GeometryCollection([point, line], space=space)

    for source in (point, line, collection):
        assert source.buffer(-1e308).is_empty
        result = gm.GeometryArray([source, None], space=space).buffer(-1e308)
        assert result[0].is_empty and result[1] is None


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_large_default_sphere_nonareal_buffer_covers_the_surface(model):
    space = gm.Space(crs='+proj=longlat +R=1 +type=crs', model=model)
    point = gm.Point(0, 0, space=space)
    line = gm.LineString([(0, 0), (90, 0)], space=space)
    full = gm.Polygon.full(space=space)

    for source in (point, line):
        assert source.buffer(math.pi + 0.1) == full
        batch = gm.GeometryArray([source, None], space=space).buffer(math.pi + 0.1)
        assert batch[0] == full and batch[1] is None
    if model == 'spherical':
        with pytest.raises(gm.GeometryError):
            gm.LineString([(0, 0), (180, 0)], space=space).buffer(math.pi + 0.1)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_large_spherical_buffer_uses_selected_not_stored_area(model):
    space = gm.Space(crs='+proj=longlat +R=1 +type=crs', model=model)
    shell = [(0, 0), (10, 0), (0, 10), (0, 0)]
    polygon = gm.Polygon(shell, space=space)
    same_directed = gm.Polygon(shell, holes=[shell], space=space)
    cancelled = gm.Polygon(shell, holes=[shell[::-1]], space=space)
    interior = gm.Point(1, 1, space=space)
    point = gm.Point(40, 0, space=space)
    mixed = gm.GeometryCollection([cancelled, point], space=space)
    full = gm.Polygon.full(space=space)
    assert gm.covers(same_directed, interior)
    assert not gm.covers(same_directed, point)
    assert not gm.covers(cancelled, interior)
    assert not gm.covers(cancelled, point)
    assert cancelled.buffer(0).is_empty

    sources = [polygon, same_directed, cancelled, mixed]
    values = gm.GeometryArray([*sources, None], space=space).buffer(math.pi + 0.1)
    for index, source in enumerate(sources):
        scalar = source.buffer(math.pi + 0.1)
        assert scalar.is_empty is (index == 2)
        assert (scalar == full) is (index != 2)
        assert scalar == values[index]
    assert values[4] is None


def test_large_planar_geographic_buffer_requires_conversion_when_nonempty():
    space = gm.Space(crs='+proj=longlat +R=1 +type=crs', model='planar')
    point = gm.Point(0, 0, space=space)
    shell = [(0, 0), (10, 0), (0, 10), (0, 0)]
    cancelled = gm.Polygon(shell, holes=[shell], space=space)

    with pytest.raises(gm.GeometryError, match='to_space'):
        point.buffer(math.pi + 0.1)
    with pytest.raises(gm.GeometryError, match='to_space'):
        gm.GeometryArray([point], space=space).buffer(math.pi + 0.1)
    assert cancelled.buffer(math.pi + 0.1).is_empty


def test_tiny_point_buffer_scales_native_coordinates_before_sphere_radius():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    center = gm.Point(0, 0, space=space)
    result = center.buffer(8.6e-17, metric=gm.Sphere(1e308), tolerance=0)

    assert isinstance(result, gm.Polygon)
    assert result.space == space
    assert not result.is_empty
    assert result != gm.Polygon.full(space=space)
    assert gm.covers(result, center)
    assert any(x != 0 or y != 0 for x, y in result.exterior.coords)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_ellipsoidal_point_buffer_beyond_local_normal_domain(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    center = gm.Point(0, 0, space=space)
    antipode = gm.Point(180, 0, space=space)
    # The antipode lies about 3,000 km beyond the buffer; a 100 km
    # positional tolerance still distinguishes the selected side.
    result = center.buffer(17_000_000, tolerance=100_000)

    assert isinstance(result, gm.Polygon)
    assert result.space == space
    assert not result.is_empty
    assert result != gm.Polygon.full(space=space)
    assert gm.covers(result, gm.GeometryArray([center, antipode])).tolist() == [
        True,
        False,
    ]


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('distance,tolerance', [(2.0, 0.001), (math.pi - 1e-4, 1e-6)])
def test_point_buffer_selects_large_cap(model, distance, tolerance):
    space = gm.Space(crs='OGC:CRS84', model=model)
    center = gm.Point(180, 0, space=space)
    antipode = gm.Point(0, 0, space=space)
    sphere = gm.Sphere(1)
    buffered = center.buffer(distance, metric=sphere, tolerance=tolerance)
    assert gm.covers(buffered, center)
    assert not gm.covers(buffered, antipode)

    # Compare selected area, not the area of the small excluded boundary ring.
    def cap_area(angle):
        return 4 * math.pi * math.sin(angle / 2) ** 2

    assert (
        cap_area(distance - tolerance)
        <= gm.area(buffered, metric=sphere)
        <= cap_area(distance + tolerance)
    )


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize(
    'distance,axis,is_full',
    [
        (math.nextafter(math.pi, 0.0), 1, False),
        (math.pi, 1, False),
        (math.nextafter(math.pi, math.inf), 1, True),
        (245_850_922, 78_256_779, False),
        (2_549_491_779, 811_528_438, True),
    ],
)
def test_point_buffer_resolves_antipodal_threshold(model, distance, axis, is_full):
    space = gm.Space(crs='OGC:CRS84', model=model)
    center = gm.Point(180, 0, space=space)
    antipode = gm.Point(0, 0, space=space)
    sphere = gm.Sphere(axis)
    # The two non-unit quotients both round to math.pi, but they straddle π.
    buffered = center.buffer(distance, metric=sphere)
    packed = gm.GeometryArray([center, None], space=space).buffer(
        distance, metric=sphere
    )
    assert (buffered == gm.Polygon.full(space=space)) is is_full
    assert (not buffered.is_empty) and gm.covers(buffered, center)
    assert gm.covers(buffered, antipode) is is_full
    assert packed[0] == buffered
    assert packed[1] is None


@pytest.mark.parametrize('longitude', [179.999, 190.0, 359.9])
def test_physical_planar_point_buffer_retains_its_longitude_sheet(longitude):
    space = gm.Space(crs='OGC:CRS84', model='planar')
    center = gm.Point(longitude, 0, space=space)
    result = center.buffer(1000, metric=gm.Sphere(1e6), tolerance=1)

    assert result.space == space
    bounds = result.bounds
    assert bounds is not None
    extent = math.degrees(
        1001 / 1e6
    )  # Requested radius plus the 1 m positional target.
    assert bounds[0] < longitude < bounds[2]
    assert longitude - extent < bounds[0]
    assert bounds[2] < longitude + extent


def test_clean_offset_excludes_a_raw_walk_hidden_by_the_buffer():
    line = gm.LineString([(0, 0), (4, 0), (4, 0.1), (0, 0.1)])
    witness = gm.Point(2, 0.2)
    raw = line.offset_curve(0.2, mode='raw', metric='cartesian')
    clean = line.offset_curve(0.2, metric='cartesian')

    assert gm.covers(raw, witness)
    assert gm.contains(line.buffer(0.2, metric='cartesian'), witness)
    assert not gm.covers(clean, witness)
    values = gm.GeometryArray([line, None])
    raw_array = values.offset_curve(0.2, mode='raw', metric='cartesian')
    clean_array = values.offset_curve(0.2, metric='cartesian')
    assert raw_array[0] == raw and raw_array[1] is None
    assert clean_array[0] == clean and clean_array[1] is None


@pytest.mark.parametrize('distance', [-1.0, 1.0])
def test_collapsed_raw_offset_keeps_original_source_fields(distance):
    tiny = math.ulp(0.0)
    line = gm.LineString(
        [(0.0, 0.0), (tiny, tiny)],
        z=[0.0, 100.0],
        m=[5.0, 9.0],
    )
    result = line.offset_curve(distance, mode='raw', metric='cartesian')

    assert result.geometry_type == 'Point'
    assert result.z == 50.0
    assert not result.has_m
    assert gm.equals_identical(line.offset_curve(0.0, mode='raw'), line)
    values = gm.GeometryArray([line, None]).offset_curve(
        distance, mode='raw', metric='cartesian'
    )
    assert values[0] == result and values[1] is None


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_single_site_circle_resolves_alias_ordinates(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.from_wkt('MULTIPOINT ZM ((0 0 10 2), (360 0 20 2))', space=space)
    circle = source.minimum_bounding_circle(metric=gm.Sphere(1))

    assert circle.radius == 0
    assert circle.center.z == 15
    assert circle.center.m == 2
    assert circle.to_geometry() == circle.center
    conflicting = gm.from_wkt(
        'MULTIPOINT ZM ((0 0 10 2), (360 0 20 3))', space=space
    ).minimum_bounding_circle(metric=gm.Sphere(1))
    assert conflicting.center.z == 15
    assert not conflicting.center.has_m


def test_planar_circle_rejects_physically_equal_distinct_longitude_sheets():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.MultiPoint([(0, 0), (360, 0)], space=space)
    with pytest.raises(gm.GeometryError, match='to_space'):
        source.minimum_bounding_circle(metric=gm.Sphere(1))


@pytest.mark.parametrize(
    'coordinates',
    [
        [(0, 0), (1, 0), (360, 0)],
        [(0, 0), (1, 0), (361, 0)],
        [(0, 0), (0, 90), (90, 90)],
        [(0, 0), (359, 0)],
    ],
)
def test_planar_circle_rejects_incompatible_source_sheets_in_any_order(coordinates):
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.MultiPoint(coordinates, space=space)
    with pytest.raises(gm.GeometryError, match='to_space'):
        source.minimum_bounding_circle(metric=gm.Sphere(1))


def test_planar_bounding_circle_keeps_a_local_noncanonical_sheet():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.MultiPoint([(190, 0), (191, 0)], space=space)
    circle = source.minimum_bounding_circle(metric=gm.Sphere(1))

    assert 190.0 <= circle.center.x <= 191.0
    assert circle.radius == pytest.approx(math.pi / 360.0, rel=0.002)


@pytest.mark.parametrize('metric', [None, gm.Sphere(1)], ids=['ellipsoid', 'sphere'])
@pytest.mark.parametrize(
    'wkt',
    [
        'LINESTRING(190 0,191 0)',
        'POLYGON((190 0,191 0,191 1,190 1,190 0))',
    ],
    ids=['line', 'filled_area'],
)
def test_planar_bounding_circle_retains_selected_support_sheet(wkt, metric):
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.from_wkt(wkt, space=space)
    circle = source.minimum_bounding_circle(metric=metric)

    assert 190 <= circle.center.x <= 191
    assert circle.radius > 0
    for longitude, latitude in [(190, 0), (191, 0)]:
        endpoint = gm.Point(longitude, latitude, space=space)
        distance = gm.distance(endpoint, circle.center, metric=metric)
        # The inverse allowance is axis-relative; these one-degree examples
        # leave several orders of magnitude between it and the circle radius.
        assert distance <= circle.radius * (1 + 1e-8)


@pytest.mark.parametrize('metric', [None, gm.Sphere(1)], ids=['ellipsoid', 'sphere'])
def test_planar_circle_sheet_ignores_cancelled_original_records(metric):
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION('
        'POLYGON((-170 0,-169 0,-169 1,-170 1,-170 0),'
        '(-170 0,-169 0,-169 1,-170 1,-170 0)),'
        'LINESTRING(190 0,191 0))',
        space=gm.Space(crs='OGC:CRS84', model='planar'),
    )
    circle = source.minimum_bounding_circle(metric=metric)

    assert 190 <= circle.center.x <= 191
    assert circle.radius > 0


@pytest.mark.parametrize('metric', [None, gm.Sphere(1)], ids=['ellipsoid', 'sphere'])
@pytest.mark.parametrize(
    'wkt',
    [
        'LINESTRING(0 0,0 90)',
        'LINESTRING(0 90,1 90)',
        'POLYGON((0 0,1 0,1 90,0 90,0 0))',
    ],
    ids=['line', 'distinct_literal_pole_positions', 'filled_area'],
)
def test_planar_bounding_circle_rejects_pole_in_selected_support(wkt, metric):
    source = gm.from_wkt(wkt, space=gm.Space(crs='OGC:CRS84', model='planar'))

    with pytest.raises(gm.GeometryError, match='to_space'):
        source.minimum_bounding_circle(metric=metric)


def test_planar_spherical_circle_accepts_a_pole_free_longitude_span():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.MultiPoint([(-40, 0), (40, 0)], space=space)
    circle = source.minimum_bounding_circle(metric=gm.Sphere(1))

    assert circle.radius == pytest.approx(2 * math.pi / 9, rel=0.002)
    assert -40.0 <= circle.center.x <= 40.0


def test_planar_spherical_circle_rejects_a_solved_disk_reaching_a_pole():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.MultiPoint([(-46, 80), (46, 80)], space=space)
    # The physical minimum reaches the pole. A slightly larger pole-free disk
    # is not a substitute for representing that solved minimum.
    with pytest.raises(gm.GeometryError, match='to_space'):
        source.minimum_bounding_circle(metric=gm.Sphere(1), tolerance=1e-6)


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_degenerate_geographic_polygon_has_zero_inscribed_radius(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    polygon = gm.Polygon([(0, 0), (1, 0), (2, 0)], space=space)
    circle = polygon.maximum_inscribed_circle(metric=gm.Sphere(1))

    assert circle.radius == 0.0
    assert gm.covers(polygon, circle.center)
    assert circle.to_geometry() == circle.center


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_degenerate_circle_center_resolves_source_ordinates(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    polygon = gm.from_wkt(
        'POLYGON ZM ((0 0 10 5, 2 0 20 5, 4 0 30 5, 0 0 10 5))',
        space=space,
    )
    circle = polygon.maximum_inscribed_circle(metric=gm.Sphere(1))

    assert circle.radius == 0.0
    assert gm.covers(polygon, circle.center)
    assert circle.center.z == pytest.approx(10 + 5 * circle.center.x)
    assert circle.center.m == 5


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_collapsed_line_enclosing_circle_resolves_source_ordinates(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    line = gm.from_wkt('LINESTRING ZM (0 0 10 5, 0 0 20 5)', space=space)

    circle = line.minimum_bounding_circle(metric=gm.Sphere(1))

    assert circle.radius == 0.0
    assert circle.center.z == pytest.approx(15)
    assert circle.center.m == 5
    assert circle.to_geometry() == circle.center


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize('second_measure', [5, 6])
def test_coincident_point_circle_resolves_all_source_ordinates(model, second_measure):
    space = gm.Space(crs='OGC:CRS84', model=model)
    points = gm.from_wkt(
        f'MULTIPOINT ZM ((0 0 10 5), (0 0 20 {second_measure}))',
        space=space,
    )

    circle = points.minimum_bounding_circle(metric=gm.Sphere(1))
    assert circle.radius == 0.0
    assert circle.center.z == pytest.approx(15)
    if second_measure == 5:
        assert circle.center.m == 5
    else:
        assert not circle.center.has_m
    assert circle.to_geometry() == circle.center


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_coincident_point_circle_resolves_longitude_alias_ordinates(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    points = gm.from_wkt('MULTIPOINT Z ((0 0 10), (360 0 20))', space=space)

    circle = points.minimum_bounding_circle(metric=gm.Sphere(1))
    assert circle.radius == 0.0
    assert circle.center.z == pytest.approx(15)


@pytest.mark.parametrize(
    'coordinates',
    [
        [(360, 0)] * 4,  # Three coincident vertices plus closure.
        [(360, 0), (361, 0), (362, 0)],
    ],
)
def test_degenerate_planar_polygon_keeps_its_longitude_sheet(coordinates):
    space = gm.Space(crs='OGC:CRS84', model='planar')
    polygon = gm.Polygon(coordinates, space=space)
    circle = polygon.maximum_inscribed_circle(metric=gm.Sphere(1))

    assert circle.radius == 0.0
    assert 360.0 <= circle.center.x <= 362.0
    assert gm.covers(polygon, circle.center)


def test_polylabel_uses_spherical_selected_region_and_metric():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    octant = gm.Polygon([(0, 0), (90, 0), (0, 90)], space=space)
    sphere = gm.Sphere(1)
    label = octant.polylabel(tolerance=0.02, metric=sphere)
    latitude = math.radians(label.y)
    longitude = math.radians(label.x)
    ray = (
        math.cos(latitude) * math.cos(longitude),
        math.cos(latitude) * math.sin(longitude),
        math.sin(latitude),
    )
    assert min(ray) == pytest.approx(1 / math.sqrt(3), abs=0.02)
    assert gm.covers(octant, label)

    labels = gm.GeometryArray([octant, None], space=space).polylabel(
        tolerance=0.02, metric=sphere
    )
    assert labels[0] == label
    assert labels[1] is None

    full = gm.Polygon.full(space=space).polylabel(metric=sphere)
    assert (full.x, full.y) == (0.0, 0.0)


def test_planar_polylabel_accepts_zero_tolerance():
    label = gm.box(0, 0, 2, 2).polylabel(tolerance=0, metric='cartesian')
    assert (label.x, label.y) == (1.0, 1.0)


def test_planar_polylabel_uses_selected_degenerate_support():
    disconnected = gm.from_wkt(
        'MULTIPOLYGON (((0 0, 1 0, 2 0, 0 0)), ((100 0, 101 0, 102 0, 100 0)))'
    )
    assert gm.covers(disconnected, disconnected.polylabel())

    cancelled = gm.from_wkt(
        'POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), (0 0, 4 0, 4 4, 0 4, 0 0))'
    )
    assert cancelled.polylabel(tolerance=100).is_empty


def test_sphere_distance_retains_literal_planar_geographic_edge():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    line = gm.LineString([(170, 0), (-170, 0)], space=space)
    point = gm.Point(0, 0, space=space)

    assert gm.distance(point, line, metric=gm.Sphere(1_000_000)) == pytest.approx(
        0.0, abs=1e-6
    )
    distances = gm.distance(
        gm.GeometryArray([point, None]), line, metric=gm.Sphere(1_000_000)
    )
    assert distances[0] == 0.0
    assert math.isnan(distances[1])
    default_distances = gm.distance(gm.GeometryArray([point, None]), line)
    assert default_distances[0] == 0.0
    assert math.isnan(default_distances[1])
    np.testing.assert_array_equal(gm.distance(gm.GeometryArray([point]), line), [0.0])
    np.testing.assert_array_equal(
        gm.dwithin(
            gm.GeometryArray([point, None]),
            line,
            [0.0, 0.0],
            metric=gm.Sphere(1_000_000),
        ),
        [True, False],
    )
    np.testing.assert_array_equal(
        gm.dwithin(gm.GeometryArray([point, None]), line, 0.0), [True, False]
    )
    np.testing.assert_array_equal(
        gm.dwithin(gm.GeometryArray([point]), line, 0.0), [True]
    )
    outside = gm.Point(180, 0, space=space)
    assert not gm.dwithin(outside, line, 0.0, metric=gm.Sphere(1_000_000))
    np.testing.assert_array_equal(
        gm.dwithin(gm.GeometryArray([point, outside]), line, [0.0, 0.0]),
        [True, False],
    )
    assert gm.distance(outside, line, metric=gm.Sphere(1_000_000)) == pytest.approx(
        math.pi * 1_000_000 / 18, rel=1e-12
    )


def test_chart_zero_threshold_preserves_native_contact_and_aliases():
    space = gm.Space(crs='OGC:CRS84', model='chart')
    line = gm.LineString([(0.0, 0.0), (1.0, 0.0)], space=space)
    tiny_line = gm.LineString([(0.0, 0.0), (1e-322, 0.0)], space=space)
    stationary = gm.LineString([(0.0, 0.0), (0.0, 0.0)], space=space)
    outside = gm.Point(0.0, 1e-322, space=space)
    contact = gm.Point(0.0, 0.0, space=space)
    alias = gm.Point(360.0, 0.0, space=space)
    metric = gm.Sphere(1.0)

    for source in (line, tiny_line, stationary):
        assert not gm.dwithin(outside, source, 0.0, metric=metric)
        assert gm.dwithin(contact, source, 0.0, metric=metric)
        assert gm.dwithin(alias, source, 0.0, metric=metric)
        result = gm.dwithin(
            gm.GeometryArray([outside, contact, alias, None], space=space),
            source,
            0.0,
            metric=metric,
        )
        np.testing.assert_array_equal(result, [False, True, True, False])


@pytest.mark.parametrize('radius', [1.0, 1e308])
def test_spherical_nearest_keeps_distinct_original_sites_at_one_native_node(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.from_wkt(
        'MULTIPOINT ZM ((0 0 10 7),(1e-322 0 90 8),(0 0 30 7))', space=space
    )
    right = gm.from_wkt(
        'MULTIPOINT ZM ((-1e-322 0 200 11),(-2e-322 0 300 12))', space=space
    )
    metric = gm.Sphere(radius)

    first, second = gm.nearest_points(left, right, metric=metric)
    assert (first.x, first.y, first.z, first.m) == (0.0, 0.0, 20.0, 7.0)
    assert (second.x, second.y, second.z, second.m) == (-1e-322, 0.0, 200.0, 11.0)
    reverse_first, reverse_second = gm.nearest_points(right, left, metric=metric)
    assert reverse_first == second
    assert reverse_second == first


def test_spherical_nearest_original_control_excludes_an_absorbed_rounded_neighbor():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.GeometryCollection(
        [
            gm.from_wkt('LINESTRING ZM (0 0 10 7,10 0 20 8)', space=space),
            gm.from_wkt('POINT ZM (1e-322 0 90 9)', space=space),
        ],
        space=space,
    )
    probe = gm.from_wkt('POINT ZM (-1 0 200 11)', space=space)

    first, second = gm.nearest_points(source, probe, metric=gm.Sphere(1_000_000))

    assert (first.x, first.y, first.z, first.m) == (0.0, 0.0, 10.0, 7.0)
    assert (second.x, second.y, second.z, second.m) == (-1.0, 0.0, 200.0, 11.0)


def test_spherical_original_point_survives_native_absorption_by_linework():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.GeometryCollection(
        [
            gm.from_wkt('LINESTRING ZM (0 0 10 7,1 0 20 8)', space=space),
            gm.from_wkt('POINT ZM (0 1e-322 90 9)', space=space),
        ],
        space=space,
    )
    probe = gm.from_wkt('POINT ZM (0 1e-322 200 11)', space=space)
    metric = gm.Sphere(1e308)

    assert gm.dwithin(probe, source, 0.0, metric=metric)
    assert gm.distance(probe, source, metric=metric) == 0
    first, second = gm.nearest_points(source, probe, metric=metric)
    assert (first.x, first.y, first.z, first.m) == (0.0, 1e-322, 90.0, 9.0)
    assert (second.x, second.y, second.z, second.m) == (0.0, 1e-322, 200.0, 11.0)


@pytest.mark.parametrize('radius', [1.0, 1e308])
def test_spherical_curve_endpoint_contact_keeps_the_actual_control_fields(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.from_wkt('LINESTRING ZM (0 0 10 7,1e-322 0 30 9)', space=space)
    right = gm.from_wkt('LINESTRING ZM (1e-322 0 100 11,2e-322 0 200 13)', space=space)

    first, second = gm.nearest_points(left, right, metric=gm.Sphere(radius))

    assert (first.x, first.y, first.z, first.m) == (1e-322, 0.0, 30.0, 9.0)
    assert (second.x, second.y, second.z, second.m) == (1e-322, 0.0, 100.0, 11.0)


@pytest.mark.parametrize('radius', [1.0, 1e308])
def test_spherical_disjoint_curve_nearest_orders_gaps_before_scalar_rounding(radius):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.from_wkt('LINESTRING ZM (0 0 10 7,1e-322 0 30 9)', space=space)
    right = gm.from_wkt('LINESTRING ZM (3e-322 0 200 13,2e-322 0 100 11)', space=space)
    metric = gm.Sphere(radius)

    first, second = gm.nearest_points(left, right, metric=metric)

    assert (first.x, first.y, first.z, first.m) == (1e-322, 0.0, 30.0, 9.0)
    assert (second.x, second.y, second.z, second.m) == (2e-322, 0.0, 100.0, 11.0)
    reverse_first, reverse_second = gm.nearest_points(right, left, metric=metric)
    assert reverse_first == second
    assert reverse_second == first


def test_spherical_curve_nearest_orders_finite_angles_when_all_distances_overflow():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.from_wkt('LINESTRING Z (-150 0 17,-140 0 29)', space=space)
    right = gm.from_wkt('LINESTRING Z (5 0 41,0 0 53)', space=space)

    first, second = gm.nearest_points(left, right, metric=gm.Sphere(1e308))

    assert (first.x, first.y, first.z) == (-140.0, 0.0, 29.0)
    assert (second.x, second.y, second.z) == (0.0, 0.0, 53.0)


@pytest.mark.parametrize('latitude', [0.0, math.ulp(0.0)])
def test_spherical_equatorial_nearest_retains_subpublication_source_fraction(latitude):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    longitude = math.ulp(0.0)
    source = gm.from_wkt('LINESTRING Z (0 0 0,4 0 1e308)', space=space)
    probe = gm.Point(longitude, latitude, z=73.0, space=space)
    metric = gm.Sphere(1e308)

    first, second = gm.nearest_points(source, probe, metric=metric)

    assert (first.x, first.y) == (longitude, 0.0)
    # The source fraction longitude/4 is below binary64's positive range,
    # while its ordinate contribution remains representable.
    assert first.z == pytest.approx(longitude * 1e308 / 4, rel=1e-10, abs=0.0)
    assert (second.x, second.y, second.z) == (longitude, latitude, 73.0)


@pytest.mark.parametrize('reverse', [False, True])
def test_spherical_nonaxis_nearest_keeps_a_subpublication_original_field_fraction(
    reverse,
):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt('LINESTRING Z (0 0 0,4 4 1e308)', space=space)
    if reverse:
        source = source.reverse()
    tiny = math.ulp(0.0)
    probe = gm.Point(tiny, tiny, z=73.0, space=space)

    first, second = gm.nearest_points(source, probe, metric=gm.Sphere(1e308))

    assert (first.x, first.y) == (tiny, tiny)
    # The fraction (or its complement on the reversed source) displays zero,
    # but its original-ellipsoid ordinate contribution is still positive.
    assert 0.0 < first.z < tiny * 1e308
    assert (second.x, second.y, second.z) == (tiny, tiny, 73.0)


@pytest.mark.parametrize('radius', [math.ulp(0.0), 1e308])
def test_spherical_nonaxis_clamped_nearest_compares_original_controls_before_narrowing(
    radius,
):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt('LINESTRING ZM (4 4 30 9,0 0 10 7)', space=space)
    tiny = math.ulp(0.0)
    probe = gm.Point(-tiny, 0.0, z=200.0, m=11.0, space=space)

    first, second = gm.nearest_points(source, probe, metric=gm.Sphere(radius))

    assert (first.x, first.y, first.z, first.m) == (0.0, 0.0, 10.0, 7.0)
    assert (second.x, second.y, second.z, second.m) == (-tiny, 0.0, 200.0, 11.0)


def test_spherical_nonaxis_nearest_preserves_tiny_original_latitude():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt('LINESTRING Z (0 1e-322 10,1 1e-322 50)', space=space)
    probe = gm.Point(0.25, 2e-322, z=73.0, space=space)

    first, second = gm.nearest_points(source, probe, metric=gm.Sphere(1e308))

    assert first.x == pytest.approx(0.25, rel=1e-12)
    assert first.y == 1e-322
    assert first.z == pytest.approx(20.0, rel=1e-10)
    assert (second.x, second.y, second.z) == (0.25, 2e-322, 73.0)


def test_spherical_nonaxis_projection_resolves_all_actual_carrier_fields():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    first_source = gm.from_wkt('LINESTRING ZM (0 0 0 0,4 4 1e308 1)', space=space)
    second_source = gm.from_wkt('LINESTRING ZM (0 0 0 0,4 4 3e307 2)', space=space)
    source = gm.GeometryCollection([first_source, second_source], space=space)
    tiny = math.ulp(0.0)
    probe = gm.Point(tiny, tiny, z=73.0, m=8.0, space=space)
    metric = gm.Sphere(1e308)
    first_alone, _ = gm.nearest_points(first_source, probe, metric=metric)
    second_alone, _ = gm.nearest_points(second_source, probe, metric=metric)

    blended, query = gm.nearest_points(source, probe, metric=metric)

    no_fields, _ = gm.nearest_points(
        source, gm.Point(tiny, tiny, space=space), metric=metric
    )
    assert not no_fields.has_z and not no_fields.has_m
    assert (no_fields.x, no_fields.y) == (blended.x, blended.y) == (tiny, tiny)
    assert first_alone.has_m and second_alone.has_m
    assert (first_alone.m, second_alone.m) == (0.0, tiny)
    # The local spherical tangent projection, integrated in WGS 84 along
    # the great circle, gives this fraction times the first endpoint Z.
    assert first_alone.z == pytest.approx(1.235645368667e-16, rel=1e-10, abs=0.0)
    assert second_alone.z == pytest.approx(0.3 * first_alone.z, rel=1e-10, abs=0.0)
    assert query.z == 73.0

    assert blended.z == pytest.approx(
        (first_alone.z + second_alone.z) / 2, rel=1e-10, abs=0.0
    )
    assert blended.z > 0.0
    assert not blended.has_m


def test_spherical_nonzero_origin_projection_preserves_each_carrier_field_inverse():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    first_source = gm.from_wkt('LINESTRING Z (10 20 0,14 24 1e308)', space=space)
    second_source = gm.from_wkt('LINESTRING Z (10 20 0,14 24 3e307)', space=space)
    source = gm.GeometryCollection([first_source, second_source], space=space)
    probe = gm.Point(10.0, math.nextafter(20.0, math.inf), z=73.0, space=space)
    metric = gm.Sphere(1e308)
    first_alone, _ = gm.nearest_points(first_source, probe, metric=metric)
    second_alone, _ = gm.nearest_points(second_source, probe, metric=metric)

    blended, query = gm.nearest_points(source, probe, metric=metric)

    # Same original-ellipsoid clock, now with a one-ULP latitude offset at 20°.
    assert first_alone.z == pytest.approx(4.831810976312e292, rel=1e-10, abs=0.0)
    assert (query.x, query.y, query.z) == (probe.x, probe.y, probe.z)
    assert second_alone.z == pytest.approx(0.3 * first_alone.z, rel=1e-10, abs=0.0)
    assert (
        (blended.x, blended.y)
        == (first_alone.x, first_alone.y)
        == (second_alone.x, second_alone.y)
    )
    assert blended.x > 10.0
    assert blended.z == pytest.approx(
        (first_alone.z + second_alone.z) / 2, rel=1e-10, abs=0.0
    )


def test_spherical_interpolation_preserves_tiny_original_latitude():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString([(0.0, 1e-322), (1.0, 1e-322)], space=space)

    point = source.line_interpolate(0.25, normalized=True, metric=gm.Sphere(1))

    assert point.space == space
    assert point.x == pytest.approx(0.25, rel=1e-12)
    assert point.y == 1e-322


def test_spherical_interpolation_keeps_native_longitude_at_a_shifted_prime_meridian():
    space = gm.Space(
        crs='+proj=longlat +ellps=WGS84 +pm=20 +type=crs', model='spherical'
    )
    longitude = 1e-300
    source = gm.LineString([(longitude, 0.0), (longitude, 1.0)], space=space)

    point = source.line_interpolate(0.25, normalized=True, metric=gm.Sphere(1))

    assert point.space == space
    assert point.x == longitude
    assert point.y == 0.25


def test_spherical_hausdorff_includes_an_original_point_absorbed_by_a_native_node():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    width = 1e-322
    line = gm.LineString([(0, 0), (width, 0)], space=space)
    source = gm.GeometryCollection([line, gm.Point(0, width, space=space)], space=space)
    metric = gm.Sphere(1e308)
    expected = width * 1e308 * math.pi / 180

    assert gm.hausdorff_distance(source, line, metric=metric) == pytest.approx(
        expected, rel=1e-8, abs=0.0
    )
    assert gm.hausdorff_distance(line, source, metric=metric) == pytest.approx(
        expected, rel=1e-8, abs=0.0
    )


def test_planar_geographic_nearest_keeps_literal_source_ordinates():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    line = gm.from_wkt('LINESTRING ZM (170 0 5 10,-170 0 15 30)', space=space)
    point = gm.from_wkt('POINT ZM (0 0 40 50)', space=space)
    first, second = gm.nearest_points(line, point, metric=gm.Sphere(1_000_000))

    assert (first.x, first.y, first.z, first.m) == pytest.approx((0, 0, 10, 20))
    assert (second.x, second.y, second.z, second.m) == (0, 0, 40, 50)
    assert gm.dwithin(line, point, 0.0, metric=gm.Sphere(1_000_000))
    points = gm.GeometryArray([point, None], space=space)
    point_witnesses, line_witnesses = gm.nearest_points(
        points, line, metric=gm.Sphere(1_000_000)
    )
    assert (point_witnesses[0].z, point_witnesses[0].m) == (40, 50)
    assert (line_witnesses[0].z, line_witnesses[0].m) == pytest.approx((10, 20))
    assert point_witnesses[1] is None and line_witnesses[1] is None


def test_planar_geographic_nearest_collects_overlapping_source_fields():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    lines = gm.from_wkt(
        'MULTILINESTRING ZM ((-10 0 0 0,10 0 20 20),(0 0 40 100,10 0 60 200))',
        space=space,
    )
    point = gm.from_wkt('POINT ZM (5 0 1 2)', space=space)
    first, second = gm.nearest_points(lines, point, metric=gm.Sphere(1))

    assert (first.x, first.y, first.z) == pytest.approx((5, 0, 32.5))
    assert first.coordinate_axes == second.coordinate_axes == 'XYZ'
    assert (second.x, second.y, second.z) == (5, 0, 1)


def test_planar_geographic_nearest_retains_shared_endpoint_measure():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    lines = gm.from_wkt(
        'MULTILINESTRING M ((0 0 5,1 0 10),(0 0 5,0 1 20))', space=space
    )
    point = gm.from_wkt('POINT M (-1 -1 99)', space=space)
    sphere = gm.Sphere(1)

    for left, right in ((lines, point), (point, lines)):
        first, second = gm.nearest_points(left, right, metric=sphere)
        line_point, query_point = (first, second) if left is lines else (second, first)
        assert (line_point.x, line_point.y, line_point.m) == (0, 0, 5)
        assert (query_point.x, query_point.y, query_point.m) == (-1, -1, 99)

    points = gm.GeometryArray([point, None], space=space)
    for left, right in ((lines, points), (points, lines)):
        first, second = gm.nearest_points(left, right, metric=sphere)
        line_points, query_points = (
            (first, second) if left is lines else (second, first)
        )
        assert line_points[0].m == 5
        assert query_points[0].m == 99
        assert line_points[1] is None and query_points[1] is None


def test_planar_geographic_point_line_preserves_wide_sphere_distance():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    line = gm.LineString([(-10, 0), (10, 0)], space=space)
    point = gm.Point(0, 10, space=space)
    sphere = gm.Sphere(1e308)
    expected = 1e308 * math.radians(10)

    assert gm.distance(point, line, metric=sphere) == pytest.approx(expected, rel=1e-9)
    assert not gm.dwithin(point, line, expected * 0.99, metric=sphere)
    assert gm.dwithin(point, line, expected * 1.01, metric=sphere)
    first, second = gm.nearest_points(point, line, metric=sphere)
    assert gm.distance(first, second, metric=sphere) == pytest.approx(
        expected, rel=1e-9
    )


def test_planar_geographic_nearest_retains_longitude_turns():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    line = gm.LineString([(360, 0), (720, 0)], space=space)
    point = gm.Point(0, 10, space=space)
    sphere = gm.Sphere(1)
    first, second = gm.nearest_points(line, point, metric=sphere)

    assert 360 <= first.x <= 720
    assert first.y == pytest.approx(0)
    assert (second.x, second.y) == (0, 10)
    assert gm.distance(first, second, metric=sphere) == pytest.approx(math.radians(10))


def test_planar_geographic_sections_contact_inside_both_source_intervals():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    left = gm.from_wkt('LINESTRING ZM (0 0 0 0,10 10 40 80)', space=space)
    right = gm.from_wkt('LINESTRING ZM (365 0 20 100,355 10 60 180)', space=space)
    sphere = gm.Sphere(1)

    assert gm.distance(left, right, metric=sphere) == 0
    assert gm.dwithin(left, right, 0.0, metric=sphere)
    first, second = gm.nearest_points(left, right, metric=sphere)
    assert (first.x, first.y, first.z, first.m) == pytest.approx((2.5, 2.5, 10, 20))
    assert (second.x, second.y, second.z, second.m) == pytest.approx((
        362.5,
        2.5,
        30,
        120,
    ))
    with pytest.raises(gm.GeometryError, match='geographic Space'):
        gm.shortest_line(left, right, metric=sphere)


def test_planar_geographic_area_contact_uses_periodic_source_support():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    area = gm.box(-1, 0, 1, 2, space=space)
    crossing = gm.LineString([(360, -1), (360, 3)], space=space)
    shifted = gm.box(360, 1, 362, 3, space=space)
    sphere = gm.Sphere(1)

    for other in (crossing, shifted):
        assert gm.distance(area, other, metric=sphere) == 0
        assert gm.dwithin(area, other, 0.0, metric=sphere)
        first, second = gm.nearest_points(area, other, metric=sphere)
        assert first.x != second.x
        assert gm.distance(first, second, metric=sphere) == 0


def test_planar_geographic_pair_minimum_handles_many_turns_in_both_orders():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    wide = gm.LineString([(0, 0), (360 * 2**40, 0)], space=space)
    short = gm.LineString([(17, 1), (17, 2)], space=space)
    sphere = gm.Sphere(1)
    expected = math.radians(1)

    for left, right in ((wide, short), (short, wide)):
        assert gm.distance(left, right, metric=sphere) == pytest.approx(
            expected, rel=1e-8
        )
        assert not gm.dwithin(left, right, expected * 0.99, metric=sphere)
        assert gm.dwithin(left, right, expected * 1.01, metric=sphere)
        first, second = gm.nearest_points(left, right, metric=sphere)
        assert gm.distance(first, second, metric=sphere) == pytest.approx(
            expected, rel=1e-8
        )


@pytest.mark.parametrize(
    ('radius', 'longitude', 'expected'),
    [
        (1e200, 1e-200, math.pi / 180),
        (1e-200, 90.0, math.pi * 1e-200 / 2),
        (
            1e308,
            float.fromhex('0x0.0000000000001p-1022'),
            (1e308 * float.fromhex('0x0.0000000000001p-1022')) * (math.pi / 180),
        ),
    ],
)
def test_sphere_radius_does_not_overflow_intermediate_measurements(
    radius, longitude, expected
):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.Point(0, 0, space=space)
    right = gm.Point(longitude, 0, space=space)

    assert gm.distance(left, right, metric=gm.Sphere(radius)) == pytest.approx(
        expected, rel=1e-10, abs=0
    )
    assert gm.distance(
        left, right, path='rhumb', metric=gm.Sphere(radius)
    ) == pytest.approx(expected, rel=1e-10, abs=0)
    values = gm.distance(
        gm.GeometryArray([left, None]), right, metric=gm.Sphere(radius)
    )
    assert values[0] == pytest.approx(expected, rel=1e-10, abs=0)
    assert math.isnan(values[1])
    assert gm.dwithin(left, right, values[0], metric=gm.Sphere(radius))
    assert gm.dwithin(left, right, expected * 1.01, metric=gm.Sphere(radius))
    assert not gm.dwithin(left, right, expected * 0.99, metric=gm.Sphere(radius))
    assert not gm.dwithin(left, right, 0.0, metric=gm.Sphere(radius))
    line = gm.LineString([(0, 0), (longitude, 0)], space=space)
    assert gm.length(line, metric=gm.Sphere(radius)) == pytest.approx(
        expected, rel=1e-10, abs=0
    )


def test_sphere_distance_accepts_antipodal_points_and_real_overflow():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.Point(0, 0, space=space)
    antipode = gm.Point(180, 0, space=space)

    assert gm.distance(left, antipode, metric=gm.Sphere(1_000_000)) == pytest.approx(
        math.pi * 1_000_000, rel=1e-14
    )
    assert math.isinf(gm.distance(left, antipode, metric=gm.Sphere(1e308)))
    assert math.isinf(
        gm.distance(left, antipode, path='rhumb', metric=gm.Sphere(1e308))
    )


@pytest.mark.parametrize(
    ('crs', 'seam', 'latitude', 'probe'),
    [
        (4326, 180, 73, (-177.2204341781847, 74.24914843837985)),
        (4807, 200, 81, (-197, 82)),
    ],
)
def test_sphere_point_threshold_is_symmetric_across_seam_aliases(
    crs, seam, latitude, probe
):
    space = gm.Space(crs=crs, model='spherical')
    metric = gm.Sphere(6_371_000)
    q = gm.Point(*probe, space=space)
    sites = gm.GeometryArray([
        gm.Point(x, latitude, space=space) for x in (-seam, seam, 3 * seam)
    ])
    distance = gm.distance(sites[0], q, metric=metric)
    np.testing.assert_array_equal(gm.distance(q, sites, metric=metric), distance)
    np.testing.assert_array_equal(
        gm.distance(sites, gm.GeometryArray([q] * 3), metric=metric), distance
    )
    index = gm.SpatialIndex(sites)
    for limit, hits in ((distance, [0, 1, 2]), (math.nextafter(distance, 0), [])):
        assert (
            sorted(index.query(q, predicate='dwithin', distance=limit, metric=metric))
            == hits
        )
        assert (
            sorted(
                index.join([q], predicate='dwithin', distance=limit, metric=metric)[1]
            )
            == hits
        )


def test_sphere_zero_threshold_uses_geographic_point_identity():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    sphere = gm.Sphere(1e308)
    assert gm.dwithin(
        gm.Point(0, 0, space=space), gm.Point(360, 0, space=space), 0, metric=sphere
    )
    assert gm.dwithin(
        gm.Point(0, 90, space=space), gm.Point(120, 90, space=space), 0, metric=sphere
    )
    assert not gm.dwithin(
        gm.Point(0, 0, space=space),
        gm.Point(float.fromhex('0x0.0000000000001p-1022'), 0, space=space),
        0,
        metric=sphere,
    )
    line = gm.LineString([(0, 0), (30, 30)], space=space)
    assert gm.dwithin(gm.Point(360, 0, space=space), line, 0, metric=sphere)
    meridian = gm.LineString([(0, -1), (0, 1)], space=space)
    near = gm.Point(float.fromhex('0x0.0000000000001p-1022'), 0, space=space)
    assert not gm.dwithin(near, meridian, 0, metric=sphere)


def test_spherical_nonareal_area_is_zero_with_selected_metric():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    point = gm.Point(0, 0, space=space)
    line = gm.LineString([(0, 0), (30, 30)], space=space)

    assert gm.area(point, metric=gm.Sphere(1_000_000)) == 0.0
    assert gm.area(line, metric=gm.Sphere(1_000_000)) == 0.0


def test_spherical_intersection_has_zero_distance():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    full = gm.Polygon.full(space=space)
    point = gm.Point(30, 20, space=space)

    assert gm.distance(point, full, metric=gm.Sphere(1_000_000)) == 0.0
    assert gm.dwithin(point, full, 0.0, metric=gm.Sphere(1_000_000))
    assert gm.dwithin(point, full, 1.0, metric=gm.Sphere(1_000_000))
    assert gm.dwithin(point, full, math.inf, metric=gm.Sphere(1_000_000))


def test_spherical_full_hausdorff_identity_keeps_missing_rows():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    full = gm.Polygon.full(space=space)
    assert gm.hausdorff_distance(full, full) == 0.0

    rows = gm.GeometryArray([full, None, full])
    values = gm.hausdorff_distance(rows, rows)
    np.testing.assert_allclose(values, [0.0, np.nan, 0.0], equal_nan=True)


def test_prolate_source_crs_is_rejected_at_public_admission():
    with pytest.raises(gm.CRSError, match='cannot create CRS'):
        gm.Space(
            crs='+proj=longlat +a=7000000 +b=7046666.666666667 +type=crs',
            model='spherical',
        )


@pytest.mark.parametrize('model', ['spherical', 'planar'])
def test_selected_sphere_preserves_admitted_oblate_source(model):
    definition = '+proj=longlat +a=7000000 +b=6953333.333333333 +type=crs'
    space = gm.Space(crs=definition, model=model)
    ellipsoid = space.crs.info['ellipsoid']
    assert ellipsoid['semi_major_meter'] == pytest.approx(7_000_000, rel=0, abs=1e-7)
    assert ellipsoid['semi_minor_meter'] == pytest.approx(
        6_953_333.333333333, rel=0, abs=1e-7
    )
    assert space.crs == gm.CRS(definition)
    left = gm.Point(0, 0, space=space)
    right = gm.Point(90, 0, space=space)
    line = gm.LineString([(0, 0), (1, 0)], space=space)
    selected = gm.Sphere(1)

    assert gm.distance(left, right) == pytest.approx(7_000_000 * math.pi / 2)
    assert gm.distance(left, right, metric=selected) == pytest.approx(math.pi / 2)
    np.testing.assert_allclose(
        gm.distance(gm.GeometryArray([left]), right), [7_000_000 * math.pi / 2]
    )
    np.testing.assert_allclose(
        gm.distance(gm.GeometryArray([left]), right, metric=selected), [math.pi / 2]
    )
    assert not gm.dwithin(gm.GeometryArray([left]), right, 2.0)[0]
    assert gm.dwithin(gm.GeometryArray([left]), right, 2.0, metric=selected)[0]
    np.testing.assert_allclose(
        gm.length(gm.GeometryArray([line])), [7_000_000 * math.pi / 180]
    )
    np.testing.assert_allclose(
        gm.length(gm.GeometryArray([line]), metric=selected), [math.pi / 180]
    )
    assert left.space == right.space == line.space == space
    assert (left.x, left.y, right.x, right.y) == (0, 0, 90, 0)
    assert line.coords.to_nested() == [(0.0, 0.0), (1.0, 0.0)]


def test_rhumb_selected_sphere_validates_source_points():
    space = gm.Space(crs='+proj=longlat +a=6378137 +f=0.1 +type=crs', model='planar')
    invalid = gm.Point(0, 95, space=space)
    valid = gm.Point(0, 0, space=space)

    with pytest.raises(gm.GeometryError, match='invalid longitude/latitude'):
        gm.distance(invalid, valid, path='rhumb', metric=gm.Sphere())
    with pytest.raises(gm.GeometryError, match='invalid longitude/latitude'):
        gm.distance(
            gm.GeometryArray([invalid]), valid, path='rhumb', metric=gm.Sphere()
        )
    with pytest.raises(gm.GeometryError, match='invalid longitude/latitude'):
        gm.distance(gm.GeometryArray([invalid]), gm.GeometryArray([valid]))
    with pytest.raises(gm.GeometryError, match='invalid longitude/latitude'):
        gm.dwithin(gm.GeometryArray([invalid]), gm.GeometryArray([valid]), 1.0)
    with pytest.raises(gm.GeometryError, match='invalid longitude/latitude'):
        gm.dwithin(gm.GeometryArray([invalid]), valid, [1.0], metric=gm.Sphere())
    with pytest.raises(gm.CRSError, match='order-six'):
        gm.distance(
            gm.GeometryArray([valid, invalid]), gm.GeometryArray([valid, valid])
        )
    missing = gm.GeometryArray([None], space=space)
    assert math.isnan(gm.distance(missing, valid, path='rhumb', metric=gm.Sphere())[0])


def test_empty_measurements_do_not_resolve_an_unused_ellipsoid():
    space = gm.Space(crs='+proj=longlat +a=6378137 +f=0.1 +type=crs', model='planar')
    empty = gm.LineString([], space=space)
    point = gm.Point(0, 0, space=space)
    missing = gm.GeometryArray([None], space=space)

    assert gm.area(empty) == 0.0
    assert gm.length(empty) == 0.0
    np.testing.assert_allclose(
        gm.length(gm.GeometryArray([empty, None])),
        [0.0, np.nan],
        equal_nan=True,
    )
    assert math.isinf(gm.distance(empty, point))
    assert not gm.dwithin(empty, point, 1.0)
    assert math.isnan(gm.distance(missing, point)[0])
    assert not gm.dwithin(missing, point, 1.0)[0]
    assert gm.dwithin(point, point, math.inf)
    invalid = gm.Point(0, 95, space=space)
    with pytest.raises(gm.GeometryError, match='invalid longitude/latitude'):
        gm.distance(gm.GeometryArray([empty, point]), invalid)


def test_default_sphere_uses_authalic_radius_outside_inverse_domain():
    a = 6_378_137.0
    axis_ratio = 0.9
    eccentricity = math.sqrt(1.0 - axis_ratio**2)
    radius = a * math.sqrt(
        (1.0 + axis_ratio**2 * math.atanh(eccentricity) / eccentricity) / 2.0
    )
    space = gm.Space(crs='+proj=longlat +a=6378137 +f=0.1 +type=crs', model='planar')
    origin = gm.Point(0, 0, space=space)
    quarter = gm.Point(90, 0, space=space)
    line = gm.LineString([(0, 0), (90, 0)], space=space)

    assert gm.distance(origin, quarter, metric=gm.Sphere()) == pytest.approx(
        math.pi * radius / 2.0, rel=1e-12
    )
    assert gm.distance(
        origin, quarter, path='rhumb', metric=gm.Sphere()
    ) == pytest.approx(math.pi * radius / 2.0, rel=1e-12)
    assert len(line.sample_points(1, seed=3, metric=gm.Sphere())) == 1


@pytest.mark.parametrize('densify', [None, 0.5])
def test_frechet_uses_selected_surface_on_geographic_planar_lines(densify):
    space = gm.Space(crs='+proj=longlat +a=6378137 +f=0.1 +type=crs', model='planar')
    left = gm.LineString([(0, 0), (10, 0)], space=space)
    right = gm.LineString([(0, 10), (10, 10)], space=space)

    assert gm.frechet_distance(
        left, right, densify=densify, metric=gm.Sphere(1)
    ) == pytest.approx(math.pi / 18, rel=1e-12)
    assert gm.frechet_distance(
        left, right, densify=densify, metric='cartesian'
    ) == pytest.approx(10.0)
    rows = gm.GeometryArray([left, None, left])
    np.testing.assert_allclose(
        gm.frechet_distance(rows, right, densify=densify, metric=gm.Sphere(1)),
        [math.pi / 18, np.nan, math.pi / 18],
        rtol=1e-12,
        equal_nan=True,
    )


def test_frechet_selected_sphere_can_return_infinite_rounded_distance():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    left = gm.LineString([(0, 0), (1, 0)], space=space)
    right = gm.LineString([(180, 0), (181, 0)], space=space)

    assert math.isinf(gm.frechet_distance(left, right, metric=gm.Sphere(1e308)))


def test_frechet_densification_does_not_measure_unused_source_ordinates():
    space = gm.Space(crs='+proj=longlat +a=6378137 +f=0.1 +type=crs', model='chart')
    left = gm.from_wkt('LINESTRING ZM (0 0 1 10, 10 0 2 20)').with_space(
        space, overwrite=True
    )
    right = gm.from_wkt('LINESTRING ZM (0 10 3 30, 10 10 4 40)').with_space(
        space, overwrite=True
    )

    assert gm.frechet_distance(
        left, right, densify=0.5, metric=gm.Sphere(1)
    ) == pytest.approx(math.pi / 18, rel=1e-12)

    mixed_left = gm.GeometryArray([
        gm.LineString([(0, 0), (10, 0)], space=space),
        left,
    ])
    mixed_right = gm.GeometryArray([
        gm.LineString([(0, 10), (10, 10)], space=space),
        right,
    ])
    np.testing.assert_allclose(
        gm.frechet_distance(mixed_left, mixed_right, densify=0.5, metric=gm.Sphere(1)),
        [math.pi / 18, math.pi / 18],
        rtol=1e-12,
    )


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize('flattening', [0.01, 0.1])
def test_frechet_stations_on_the_selected_surface(model, flattening):
    space = gm.Space(
        crs=f'+proj=longlat +a=6378137 +f={flattening} +type=crs', model=model
    )
    left = gm.LineString([(0, 10), (0, 70)], space=space)
    right = gm.LineString([(0, 10), (0, 40), (0, 65)], space=space)
    # On a unit sphere the stations on this meridian have latitudes
    # [10, 40, 70] and [10, 25, 40, 52.5, 65]. The right station at
    # 25 is 15 degrees from either nearest left station, and an ordered
    # matching attains that lower bound. Without samples the minimum is 30.
    sphere = gm.Sphere(1)
    assert gm.frechet_distance(left, right, metric=sphere) == pytest.approx(
        math.radians(30), rel=1e-12
    )
    assert gm.frechet_distance(
        left, right, densify=0.5, metric=sphere
    ) == pytest.approx(math.radians(15), rel=1e-12)
    if flattening == 0.1:
        # The same ellipsoid must still be admitted when it is selected.
        with pytest.raises(gm.CRSError, match='order-six binary64 series domain'):
            gm.frechet_distance(left, right, densify=0.5)


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_frechet_densification_retains_the_source_curve(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    left = gm.LineString([(-60, 60), (60, 60)], space=space)
    right = gm.LineString([(0, -90), (0, -90)], space=space)
    # The maximum distance to the south pole occurs at the middle station.
    # Only the spherical arc bows north of the endpoints' latitude.
    latitude = math.radians(60)
    if model == 'spherical':
        latitude = math.atan(math.tan(latitude) / math.cos(math.radians(60)))
    assert gm.frechet_distance(
        left, right, densify=0.5, metric=gm.Sphere(1)
    ) == pytest.approx(math.pi / 2 + latitude, rel=1e-12)


def test_frechet_identical_lines_do_not_expand_for_densification():
    line = gm.LineString([(0, 0), (1, 0)])

    assert gm.frechet_distance(line, line, densify=1e-9) == 0.0
    np.testing.assert_array_equal(
        gm.frechet_distance(gm.GeometryArray([line, line]), line, densify=1e-9),
        [0.0, 0.0],
    )


@pytest.mark.parametrize('path', ['geodesic', 'rhumb'])
def test_point_navigation_uses_the_selected_sphere(path):
    space = gm.Space(crs='+proj=longlat +a=6378137 +f=0.1 +type=crs', model='planar')
    start = gm.Point(0, 0, space=space)
    end = gm.Point(90, 0, space=space)
    sphere = gm.Sphere(1)

    assert gm.bearing(start, end, path=path, metric=sphere) == pytest.approx(90.0)
    midpoint = gm.point_between(start, end, math.pi / 4, path=path, metric=sphere)
    assert (midpoint.x, midpoint.y) == pytest.approx((45.0, 0.0), abs=1e-10)
    destination = start.destination(
        90, math.pi / 4, path=path, unit='meters', metric=sphere
    )
    assert (destination.x, destination.y) == pytest.approx((45.0, 0.0), abs=1e-10)
    points = gm.GeometryArray([start, None, start])
    destinations = points.destination(90, math.pi / 4, path=path, metric=sphere)
    assert destinations[1] is None
    assert [destinations[0].x, destinations[2].x] == pytest.approx(
        [45.0, 45.0], abs=1e-10
    )


@pytest.mark.parametrize('radius', [float.fromhex('0x0.0000000000001p-1022'), 1e308])
def test_spherical_point_between_keeps_extreme_radius_normalized(radius):
    space = gm.Space(crs='OGC:CRS84', model='planar')
    start = gm.Point(0, 0, space=space)
    end = gm.Point(90, 0, space=space)
    midpoint = gm.point_between(
        start, end, 0.5, normalized=True, metric=gm.Sphere(radius)
    )
    assert (midpoint.x, midpoint.y) == pytest.approx((45.0, 0.0), abs=1e-10)


def test_spherical_point_between_keeps_finite_absolute_distance():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    start = gm.Point(0, 0, space=space)
    end = gm.Point(90, 0, space=space)
    point = gm.point_between(start, end, 1e308, metric=gm.Sphere(1e308))
    assert (point.x, point.y) == pytest.approx((math.degrees(1.0), 0.0), abs=1e-10)


def test_spherical_point_between_retains_subnormal_source_coordinate():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    tiny = float.fromhex('0x0.0000000000001p-1022')
    start = gm.Point(0, 0, space=space)
    end = gm.Point(tiny, 0, space=space)
    point = gm.point_between(start, end, 0.9, normalized=True, metric=gm.Sphere(1e308))
    assert point.x == tiny


def test_rhumb_point_between_preserves_coincident_endpoint_fields():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    start = gm.Point(0, 0, z=7, m=17, space=space)
    end = gm.Point(0, 0, z=9, m=19, space=space)
    options = {'path': 'rhumb', 'metric': gm.Sphere(1), 'normalized': True}

    result = gm.point_between(start, end, 1.0, **options)
    assert (result.x, result.y, result.z, result.m) == (0.0, 0.0, 9.0, 19.0)
    midpoint = gm.point_between(start, end, 0.5, **options)
    assert (midpoint.z, midpoint.m) == (8.0, 18.0)
    dense = gm.point_between(gm.GeometryArray([start, start]), end, 1.0, **options)
    assert [(point.z, point.m) for point in dense] == [(9.0, 19.0)] * 2
    rows = gm.point_between(gm.GeometryArray([start, None, start]), end, 1.0, **options)
    assert rows[1] is None
    assert [(rows[0].z, rows[0].m), (rows[2].z, rows[2].m)] == [(9.0, 19.0)] * 2


def test_rhumb_point_between_does_not_require_representable_total_distance():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    start = gm.Point(0, 0, space=space)
    end = gm.Point(180, 0, space=space)
    sphere = gm.Sphere(1e308)
    midpoint = gm.point_between(
        start, end, 0.5, normalized=True, path='rhumb', metric=sphere
    )
    step = gm.point_between(start, end, 1e308, path='rhumb', metric=sphere)
    assert (midpoint.x, midpoint.y) == pytest.approx((90.0, 0.0), abs=1e-10)
    assert (step.x, step.y) == pytest.approx((math.degrees(1.0), 0.0), abs=1e-10)
    dense = gm.point_between(
        gm.GeometryArray([start, start]), end, 1e308, path='rhumb', metric=sphere
    )
    assert [point.x for point in dense] == pytest.approx(
        [math.degrees(1.0)] * 2, abs=1e-10
    )
    rows = gm.point_between(
        gm.GeometryArray([start, None, start]),
        end,
        0.5,
        normalized=True,
        path='rhumb',
        metric=sphere,
    )
    assert rows[1] is None
    assert [rows[0].x, rows[2].x] == pytest.approx([90.0, 90.0], abs=1e-10)


def test_sampling_selected_sphere_preserves_admitted_oblate_source():
    definition = '+proj=longlat +a=7000000 +b=6953333.333333333 +type=crs'
    space = gm.Space(crs=definition, model='spherical')
    assert space.crs == gm.CRS(definition)
    assert space.crs.info['ellipsoid']['semi_major_meter'] == pytest.approx(
        7_000_000, rel=0, abs=1e-7
    )
    assert space.crs.info['ellipsoid']['semi_minor_meter'] == pytest.approx(
        6_953_333.333333333, rel=0, abs=1e-7
    )
    point = gm.Point(0, 0, space=space)
    assert len(point.sample_points(0, seed=3)) == 0
    assert point.sample_points(1, seed=3)[0] == point
    line = gm.LineString([(0, 0), (0, 60), (60, 60)], space=space)
    selected = gm.Sphere(1)
    assert gm.length(line) > 1_000_000
    assert gm.length(line, metric=selected) == pytest.approx(
        math.pi / 3 + math.acos(7 / 8)
    )
    samples = line.sample_points(8, seed=3, metric=selected)
    default_samples = line.sample_points(8, seed=3)
    assert len(samples) == 8
    assert len(default_samples) == 8
    assert all(sample.space == space for sample in samples)
    assert any(sample.x == 0 for sample in samples)
    assert any(sample.x > 0 for sample in samples)
    assert all(gm.distance(line, sample, metric=selected) < 1e-10 for sample in samples)
    assert any(
        abs(sample.x - default.x) + abs(sample.y - default.y) > 1e-5
        for sample, default in zip(samples, default_samples, strict=True)
    )
    assert line.space == space
    assert line.coords.to_nested() == [(0.0, 0.0), (0.0, 60.0), (60.0, 60.0)]


def test_spherical_point_to_selected_octant_uses_boundary_arcs():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    octant = gm.Polygon([(0, 0), (90, 0), (0, 90)], space=space)
    outside = gm.Point(-10, 0, space=space)
    inside = gm.Point(30, 20, space=space)
    metric = gm.Sphere(1)

    assert gm.distance(outside, octant, metric=metric) == pytest.approx(
        math.pi / 18, abs=1e-9
    )
    assert gm.distance(inside, octant, metric=metric) == 0.0
    assert gm.dwithin(outside, octant, math.pi / 18 + 1e-4, metric=metric)
    assert not gm.dwithin(outside, octant, math.pi / 18 - 1e-4, metric=metric)
    values = gm.distance(
        gm.GeometryArray([outside, inside, None]), octant, metric=metric
    )
    np.testing.assert_allclose(values[:2], [math.pi / 18, 0.0], atol=1e-9)
    assert math.isnan(values[2])
    np.testing.assert_allclose(
        gm.distance(octant, gm.GeometryArray([outside, inside]), metric=metric),
        [math.pi / 18, 0.0],
        atol=1e-9,
    )
    np.testing.assert_array_equal(
        gm.dwithin(
            gm.GeometryArray([outside, inside, None]),
            octant,
            math.pi / 18 - 1e-4,
            metric=metric,
        ),
        [False, True, False],
    )
    np.testing.assert_array_equal(
        gm.dwithin(
            gm.GeometryArray([outside, outside, inside, None]),
            octant,
            [math.pi / 18 - 1e-4, math.pi / 18 + 1e-4, 0.0, 1.0],
            metric=metric,
        ),
        [False, True, True, False],
    )
    ellipsoidal = [gm.distance(point, octant) for point in (outside, inside)]
    np.testing.assert_allclose(
        gm.distance(gm.GeometryArray([outside, inside]), octant), ellipsoidal
    )
    probes = [
        gm.Point(-20.0, 10.0, space=space),
        gm.Point(100.0, 10.0, space=space),
        gm.Point(45.0, -15.0, space=space),
        gm.Point(-130.0, -20.0, space=space),
    ]
    for selected in (None, metric):
        scalar = [gm.distance(probe, octant, metric=selected) for probe in probes]
        np.testing.assert_allclose(
            gm.distance(gm.GeometryArray(probes), octant, metric=selected),
            scalar,
            rtol=1e-10,
            atol=1e-10,
        )


def test_spherical_disjoint_curve_support_distance():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    first = gm.LineString([(0.0, 0.0), (30.0, 0.0)], space=space)
    second = gm.LineString([(50.0, 10.0), (50.0, 20.0)], space=space)
    sphere = gm.Sphere(1)
    expected = math.acos(math.cos(math.radians(20)) * math.cos(math.radians(10)))

    assert gm.distance(first, second, metric=sphere) == pytest.approx(
        expected, abs=1e-9
    )
    assert not gm.dwithin(first, second, expected - 1e-5, metric=sphere)
    assert gm.dwithin(first, second, expected + 1e-5, metric=sphere)


def test_spherical_support_distance_keeps_finite_gap_on_large_sphere():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    first = gm.LineString([(-80, 0), (80, 0)], space=space)
    second = gm.LineString([(-80, 10), (80, 10)], space=space)
    sphere = gm.Sphere(1e308)
    expected = 1e308 * math.radians(10)

    assert gm.distance(first, second, metric=sphere) == pytest.approx(
        expected, rel=1e-10
    )
    assert not gm.dwithin(first, second, expected * 0.99, metric=sphere)
    assert gm.dwithin(first, second, expected * 1.01, metric=sphere)


def test_spherical_point_line_distance_keeps_finite_gap_on_large_sphere():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    line = gm.LineString([(-80, 0), (80, 0)], space=space)
    point = gm.Point(0, 10, space=space)
    sphere = gm.Sphere(1e308)
    expected = 1e308 * math.radians(10)

    assert gm.distance(point, line, metric=sphere) == pytest.approx(expected, rel=1e-10)
    assert not gm.dwithin(point, line, expected * 0.99, metric=sphere)
    assert gm.dwithin(point, line, expected * 1.01, metric=sphere)


def test_spherical_threshold_retains_collapsed_line_and_empty_semantics():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    point = gm.Point(0, 0, space=space)
    collapsed = gm.LineString([(0, 0), (0, 0)], space=space)
    empty = gm.LineString(space=space)
    sphere = gm.Sphere(1)

    assert gm.dwithin(point, collapsed, 0.0, metric=sphere)
    assert not gm.dwithin(gm.Point(1, 0, space=space), collapsed, 0.0, metric=sphere)
    assert not gm.dwithin(point, empty, math.inf, metric=sphere)


def test_spherical_nearest_keeps_finite_gap_on_large_sphere():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    first = gm.LineString([(-80, 0), (80, 0)], space=space)
    second = gm.LineString([(-80, 10), (80, 10)], space=space)
    sphere = gm.Sphere(1e308)
    expected = 1e308 * math.radians(10)

    left, right = gm.nearest_points(first, second, metric=sphere)
    assert gm.distance(left, right, metric=sphere) == pytest.approx(expected, rel=1e-7)


def test_spherical_disjoint_filled_and_curve_support_distance():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    octant = gm.Polygon([(0, 0), (90, 0), (0, 90)], space=space)
    line = gm.LineString([(10, -10), (20, -10)], space=space)
    sphere = gm.Sphere(1)
    expected = math.pi / 18

    assert gm.distance(octant, line, metric=sphere) == pytest.approx(expected, abs=1e-9)
    assert not gm.dwithin(octant, line, expected - 1e-5, metric=sphere)
    assert gm.dwithin(octant, line, expected + 1e-5, metric=sphere)


def test_spherical_oblate_disjoint_support_uses_original_curves():
    space = gm.Space(
        crs='+proj=longlat +a=6378137 +f=0.02 +type=crs',
        model='spherical',
    )
    expected = 6_378_137 * math.radians(10)

    for reverse in [False, True]:
        first_coords = [(-10, 0), (10, 0)]
        second_coords = [(20, 0), (30, 0)]
        if reverse:
            first_coords.reverse()
            second_coords.reverse()
        first = gm.LineString(first_coords, space=space)
        second = gm.LineString(second_coords, space=space)
        for left, right in [(first, second), (second, first)]:
            assert gm.distance(left, right) == pytest.approx(expected, rel=1e-7)
            assert not gm.dwithin(left, right, expected * 0.99)
            assert gm.dwithin(left, right, expected * 1.01)
            nearest = gm.nearest_points(left, right)
            before, after = sorted((point.x, point.y) for point in nearest)
            assert before == pytest.approx((10.0, 0.0), abs=1e-8)
            assert after == pytest.approx((20.0, 0.0), abs=1e-8)


def test_spherical_oblate_support_distance_handles_flat_pole_minimum():
    space = gm.Space(
        crs='+proj=longlat +a=6378137 +f=0.02 +type=crs',
        model='spherical',
    )
    equator = gm.LineString([(-45, 0), (45, 0)], space=space)
    pole = gm.MultiPoint([(0, 90)], space=space)
    expected = gm.distance(gm.Point(0, 0, space=space), gm.Point(0, 90, space=space))

    assert gm.distance(equator, pole) == pytest.approx(expected, rel=1e-7)
    assert not gm.dwithin(equator, pole, expected * 0.99)
    assert gm.dwithin(equator, pole, expected * 1.01)


def test_spherical_oblate_distance_keeps_intersection_bounded_source_span():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.MultiLineString(
        [
            [(-30, 0), (30, 0)],
            [(-20, -10), (-20, 1)],
            [(-10, -10), (-10, 1)],
        ],
        space=space,
    )
    target = gm.LineString([(-16, 5), (-14, 5)], space=space)
    expected = gm.distance(gm.Point(-14, 0, space=space), gm.Point(-14, 5, space=space))

    for left, right in [(source, target), (target, source)]:
        assert gm.distance(left, right) == pytest.approx(expected, rel=1e-7)
        assert not gm.dwithin(left, right, expected * 0.99)
        assert gm.dwithin(left, right, expected * 1.01)
        first, second = gm.nearest_points(left, right)
        assert gm.distance(first, second) == pytest.approx(expected, rel=1e-7)


def test_spherical_oblate_point_threshold_on_intersection_bounded_span():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.MultiLineString(
        [
            [(-30, 0), (30, 0)],
            [(-20, -10), (-20, 1)],
            [(-10, -10), (-10, 1)],
        ],
        space=space,
    )
    point = gm.Point(-15, 5, space=space)
    expected = gm.distance(point, gm.Point(-15, 0, space=space))

    for left, right in [(point, source), (source, point)]:
        assert gm.distance(left, right) == pytest.approx(expected, rel=1e-7)
        assert not gm.dwithin(left, right, expected * 0.99)
        assert gm.dwithin(left, right, expected * 1.01)


def test_spherical_oblate_restricted_span_nearest_preserves_operand_fields():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt(
        'MULTILINESTRING ZM ((-30 0 10 20, 30 0 10 20), '
        '(-20 -10 30 40, -20 1 30 40), (-10 -10 50 60, -10 1 50 60))'
    ).with_space(space, overwrite=True)
    target = gm.from_wkt('LINESTRING ZM (-16 5 70 90, -14 5 70 90)').with_space(
        space, overwrite=True
    )
    expected = gm.distance(gm.Point(-14, 0, space=space), gm.Point(-14, 5, space=space))

    target_point, source_point = gm.nearest_points(target, source)
    assert gm.distance(target_point, source_point) == pytest.approx(expected, rel=1e-7)
    assert (target_point.z, target_point.m) == pytest.approx((70.0, 90.0))
    assert (source_point.z, source_point.m) == pytest.approx((10.0, 20.0))


def test_spherical_nearest_crossing_preserves_each_source_ordinates():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.from_wkt('LINESTRING ZM (-10 0 0 0, 10 0 10 10)').with_space(
        space, overwrite=True
    )
    right = gm.from_wkt('LINESTRING ZM (1 -10 20 20, 1 10 30 30)').with_space(
        space, overwrite=True
    )

    first, second = gm.nearest_points(left, right)
    assert (first.x, first.y) == pytest.approx((1.0, 0.0), abs=1e-10)
    assert (second.x, second.y) == pytest.approx((1.0, 0.0), abs=1e-10)
    assert (first.z, first.m) == pytest.approx((5.5, 5.5), abs=1e-8)
    assert (second.z, second.m) == pytest.approx((25.0, 25.0), abs=1e-8)


def test_spherical_nearest_disjoint_lines_retain_endpoint_records():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.from_wkt('LINESTRING ZM (-10 0 1 10, 10 0 2 20)').with_space(
        space, overwrite=True
    )
    right = gm.from_wkt('LINESTRING ZM (20 0 3 30, 30 0 4 40)').with_space(
        space, overwrite=True
    )

    first, second = gm.nearest_points(left, right)
    assert (first.x, first.y, first.z, first.m) == (10.0, 0.0, 2.0, 20.0)
    assert (second.x, second.y, second.z, second.m) == (20.0, 0.0, 3.0, 30.0)


def test_spherical_shortest_line_tracks_selected_physical_route():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    first = gm.Point(0, 30, space=space)
    second = gm.Point(90, 40, space=space)
    connector = gm.shortest_line(first, second)
    midpoint = gm.point_between(first, second, 0.5, normalized=True)

    assert gm.distance(midpoint, connector) < 1.0
    assert gm.length(connector) == pytest.approx(gm.distance(first, second), rel=1e-7)
    sphere = gm.Sphere(1)
    spherical = gm.shortest_line(first, second, metric=sphere)
    assert gm.length(spherical, metric=sphere) == pytest.approx(
        gm.distance(first, second, metric=sphere), rel=1e-10
    )


def test_planar_geographic_shortest_line_rejects_incompatible_sheets():
    space = gm.Space(crs='OGC:CRS84', model='planar')
    first = gm.Point(0, 0, space=space)
    second = gm.Point(360, 0, space=space)

    with pytest.raises(gm.GeometryError, match='convert'):
        gm.shortest_line(first, second)


def test_external_spherical_hole_does_not_enlarge_shell():
    space = gm.Space(crs=4326, model='spherical')
    shell = [(0, 0), (8, 0), (0, 8), (0, 0)]
    hole = [(30, 0), (30, 8), (38, 0), (30, 0)]
    outside = gm.Point(31, 1, space=space)
    for ring in (hole, hole[::-1]):
        polygon = gm.Polygon(shell, holes=[ring], space=space)
        assert not gm.covers(polygon, outside)
        assert gm.intersection(polygon, outside).is_empty


@pytest.mark.parametrize('metric', [None, gm.Sphere(1)], ids=['ellipsoid', 'sphere'])
def test_spherical_dwithin_infinity_respects_empty_selected_support(metric):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    shell = [(0, 0), (10, 0), (0, 10), (0, 0)]
    # A directed hole removes its right side: reverse the shell to remove
    # the small triangle, rather than excluding its large complement.
    cancelled = gm.Polygon(shell, holes=[list(reversed(shell))], space=space)
    same_direction = gm.Polygon(shell, holes=[shell], space=space)
    boundary_only = gm.Polygon([(0, 0), (5, 0), (10, 0), (0, 0)], space=space)
    empty = gm.from_wkt('POLYGON EMPTY', space=space)
    inside = gm.Point(2, 2, space=space)
    on_edge = gm.Point(5, 0, space=space)
    remote = gm.LineString([(30, 0), (40, 0)], space=space)

    assert not cancelled.is_empty  # Stored rings do not imply selected support.
    assert not gm.intersects(cancelled, inside)
    assert not gm.intersects(cancelled, on_edge)
    assert gm.intersects(same_direction, inside)
    assert not gm.intersects(boundary_only, inside)
    assert gm.intersects(boundary_only, on_edge)
    gap = math.radians(20) * (6_378_137 if metric is None else 1)
    for shape, expected in [
        (cancelled, math.inf),
        (empty, math.inf),
        (boundary_only, gap),
        (same_direction, gap),
    ]:
        for left, right in [(shape, remote), (remote, shape)]:
            measured = gm.distance(left, right, metric=metric)
            assert measured == pytest.approx(expected, rel=1e-10)
            for limit in (0.0, gap / 2, gap * 2, math.inf):
                assert gm.dwithin(left, right, limit, metric=metric) == (
                    math.isfinite(expected) and expected <= limit
                )

    shapes = gm.GeometryArray([cancelled, boundary_only, same_direction, empty, None])
    distances = gm.distance(shapes, remote, metric=metric)
    np.testing.assert_allclose(
        distances, [math.inf, gap, gap, math.inf, math.nan], rtol=1e-10, atol=0
    )
    for threshold in (math.inf, [math.inf] * 5):
        assert gm.dwithin(shapes, remote, threshold, metric=metric).tolist() == [
            False,
            True,
            True,
            False,
            False,
        ]
    remotes = gm.GeometryArray([remote] * 5)
    assert gm.dwithin(remotes, shapes, math.inf, metric=metric).tolist() == [
        False,
        True,
        True,
        False,
        False,
    ]

    points = gm.GeometryArray([inside, on_edge, None])
    for threshold in (0.0, [0.0] * 3, math.inf, [math.inf] * 3):
        assert gm.dwithin(points, cancelled, threshold, metric=metric).tolist() == [
            False,
            False,
            False,
        ]
    assert gm.dwithin(points, boundary_only, 0, metric=metric).tolist() == [
        False,
        True,
        False,
    ]
    assert gm.dwithin(points, boundary_only, math.inf, metric=metric).tolist() == [
        True,
        True,
        False,
    ]
    assert gm.dwithin(same_direction, inside, 0, metric=metric)
    assert not gm.dwithin(cancelled, inside, math.inf, metric=metric)


def test_default_spherical_crs_point_distance_matches_packed_paths():
    radius = 6_371_000.0
    space = gm.Space(crs='+proj=longlat +R=6371000 +type=crs', model='chart')
    origin = gm.Point(0, 0, space=space)
    nearby = gm.Point(1e-9, 0, space=space)
    expected = radius * math.radians(1e-9)

    assert gm.distance(origin, nearby) == pytest.approx(expected, rel=1e-10)
    left = gm.GeometryArray([nearby])
    right = gm.GeometryArray([origin])
    np.testing.assert_allclose(
        gm.distance(left, origin), [expected], rtol=1e-10, atol=0
    )
    np.testing.assert_allclose(gm.distance(left, right), [expected], rtol=1e-10, atol=0)
    assert not gm.dwithin(left, origin, 0)[0]
    assert not gm.dwithin(left, right, 0)[0]
    assert gm.dwithin(left, origin, [expected * 2])[0]


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_geographic_full_area_scales_before_rounding(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    full = gm.Polygon.full(space=space)
    tiny = gm.area(full, metric=gm.Sphere(1e-162))

    assert tiny == float.fromhex('0x0.0000000000003p-1022')
    values = gm.area(gm.GeometryArray([full, None]), metric=gm.Sphere(1e-162))
    assert values[0] == tiny
    assert math.isnan(values[1])
    collection = gm.GeometryCollection([full, gm.Point(0, 0, space=space)])
    assert gm.area(collection, metric=gm.Sphere(1e-162)) == tiny
    assert math.isinf(gm.area(full, metric=gm.Sphere(1e200)))


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_geographic_area_preserves_selected_complement(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    points = [(0, 0), (10, 0), (0, 10)]
    polygon = gm.Polygon(points, space=space)
    opposite = gm.Polygon(list(reversed(points)), space=space)
    sphere = gm.Sphere(1)
    area = gm.area(polygon, metric=sphere)
    complement = gm.area(opposite, metric=sphere)

    assert 0 < area < 2 * math.pi
    assert complement > 2 * math.pi
    assert area + complement == pytest.approx(4 * math.pi, rel=1e-12)


def test_chart_area_for_wrapping_ring_crossing_equator():
    space = gm.Space(crs='OGC:CRS84', model='chart')
    points = [(-135, -20), (-45, 10), (45, -20), (135, 10)]
    north = gm.Polygon(points, space=space)
    south = gm.Polygon(list(reversed(points)), space=space)

    north_area = gm.area(north, metric=gm.Sphere(1))
    south_area = gm.area(south, metric=gm.Sphere(1))
    assert north_area > 0
    assert south_area > 0
    assert north_area + south_area == pytest.approx(4 * math.pi, rel=1e-12)


def test_spherical_invalid_ring_area_keeps_stored_arithmetic():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    sphere = gm.Sphere(1)
    ring = [(0, 0), (10, 0), (0, 10), (0, 0), (0, -5), (-5, 0)]

    def triangle_area(degrees):
        return 2 * math.atan(math.tan(math.radians(degrees) / 2) ** 2)

    expected = triangle_area(10) - triangle_area(5)

    for points in (ring, list(reversed(ring))):
        assert gm.area(gm.Polygon(points, space=space), metric=sphere) == pytest.approx(
            expected, rel=1e-12
        )
        assert gm.area(
            gm.Polygon(points * 2, space=space), metric=sphere
        ) == pytest.approx(2 * expected, rel=1e-12)
    collapsed = gm.Polygon([(0, 0), (10, 0), (20, 0)], space=space)
    assert gm.area(collapsed, metric=sphere) == 0.0


@pytest.mark.parametrize(
    'cell',
    [
        gm.H3Cell(-122.4194, 37.7749, resolution=5),
        gm.S2Cell(21.0, 52.0, level=12),
        gm.GeohashCell(21.0, 52.0, precision=6),
        gm.Tile(x=0, y=0, zoom=0),
    ],
)
def test_cell_area_matches_published_boundary(cell):
    expected = cell.polygon.area
    assert cell.area == pytest.approx(expected, rel=1e-12)
    values = gm.CellArray([cell, None]).area
    assert values[0] == pytest.approx(expected, rel=1e-12)
    assert math.isnan(values[1])


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_geographic_point_to_multipoint_distance(model):
    space = gm.Space(crs='OGC:CRS84', model=model)
    point = gm.Point(0, 0, space=space)
    sites = gm.MultiPoint([(30, 0), (60, 0)], space=space)
    sphere = gm.Sphere(1)

    assert gm.distance(point, sites, metric=sphere) == pytest.approx(math.pi / 6)
    assert gm.distance(sites, point, metric=sphere) == pytest.approx(math.pi / 6)
    assert gm.dwithin(
        point, sites, gm.distance(point, sites, metric=sphere), metric=sphere
    )
    assert gm.dwithin(point, sites, 0.6, metric=sphere)
    assert gm.dwithin(sites, point, 0.6, metric=sphere)
    assert not gm.dwithin(point, sites, 0.5, metric=sphere)
    assert gm.distance(point, sites) == pytest.approx(
        gm.distance(point, gm.Point(30, 0, space=space))
    )
    values = gm.distance(gm.GeometryArray([point, None]), sites, metric=sphere)
    assert values[0] == pytest.approx(math.pi / 6)
    assert math.isnan(values[1])

    adjacent = gm.MultiPoint([(math.ulp(0.0), 0)], space=space)
    assert not gm.dwithin(point, adjacent, 0, metric=sphere)
    large = gm.Sphere(1e308)
    expected = gm.distance(point, gm.Point(math.ulp(0.0), 0, space=space), metric=large)
    assert expected > 0
    assert gm.distance(point, adjacent, metric=large) == expected
    assert gm.dwithin(point, adjacent, expected, metric=large)
    assert gm.dwithin(point, adjacent, expected * 1.01, metric=large)
    assert not gm.dwithin(point, adjacent, expected * 0.99, metric=large)


def test_chart_packed_zero_threshold_uses_source_contact():
    space = gm.Space(crs='OGC:CRS84', model='chart')
    line = gm.LineString([(0, -1), (0, 1)], space=space)
    points = gm.GeometryArray([
        gm.Point(0, 0, space=space),
        gm.Point(math.ulp(0.0), 0, space=space),
    ])

    np.testing.assert_array_equal(gm.dwithin(points, line, 0.0), [True, False])


def test_chart_convex_hull_requires_explicit_model_conversion():
    space = gm.Space(crs='OGC:CRS84', model='chart')
    for shape in (
        gm.Point(0, 0, space=space),
        gm.LineString([(0, 0), (1, 1)], space=space),
    ):
        with pytest.raises(gm.GeometryError) as error:
            shape.convex_hull()
        assert error.value.code == 'model_mismatch'
    with pytest.raises(gm.GeometryError) as error:
        gm.GeometryArray([gm.Point(0, 0, space=space)]).convex_hull()
    assert error.value.code == 'model_mismatch'

    polygon = gm.Polygon([(0, 0), (1, 0), (0, 1)], space=space)
    with pytest.raises(gm.GeometryError) as error:
        _ = polygon.is_convex
    assert error.value.code == 'model_mismatch'
    with pytest.raises(gm.GeometryError) as error:
        _ = gm.GeometryArray([polygon]).is_convex
    assert error.value.code == 'model_mismatch'


def test_spherical_convex_hull_uses_complete_hemisphere_support():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    sites = [(0.0, 0.0), (120.0, 45.0), (-120.0, 45.0)]
    points = gm.MultiPoint(sites, space=space)
    hull = points.convex_hull()

    assert hull.space == space
    assert hull.geometry_type == 'Polygon'
    assert hull != gm.Polygon.full(space=space)
    for site in sites:
        assert gm.covers(hull, gm.Point(*site, space=space))
    assert gm.area(hull, metric=gm.Sphere(1.0)) == pytest.approx(2.021694, abs=1e-5)
    assert gm.equals(hull.convex_hull(), hull)
    assert hull.is_convex
    rows = gm.GeometryArray([points, None], space=space).convex_hull()
    assert rows.space == space
    assert gm.equals(rows[0], hull)
    assert rows[1] is None

    large_region = gm.Polygon(list(reversed(sites)), space=space)
    assert gm.area(large_region, metric=gm.Sphere(1.0)) > 2.0 * math.pi
    assert large_region.convex_hull() == gm.Polygon.full(space=space)
    global_concave = large_region.concave_hull(
        concavity=0.0, length_threshold=0.0, metric=gm.Sphere(1.0)
    )
    assert global_concave.geometry_type == 'Polygon'
    # The antipode of (0°, 0°) is not on the source arc across the seam.
    # Routing through it would cut this interior point out of the hull.
    interior = gm.Point(-180.0, 30.0, space=space)
    assert gm.contains(large_region, interior)
    assert gm.covers(global_concave, interior)
    assert gm.covers(global_concave, large_region)
    assert gm.area(global_concave, metric=gm.Sphere(1.0)) < 4.0 * math.pi
    assert not large_region.is_convex
    full = gm.Polygon.full(space=space)
    hemisphere = gm.Polygon([(0, 0), (90, 0), (180, 0), (-90, 0)], space=space)
    concave = gm.Polygon([(0, 0), (20, 0), (10, 5), (20, 20), (0, 20)], space=space)
    holed = gm.Polygon(
        [(0, 0), (20, 0), (20, 20), (0, 20)],
        holes=[[(5, 5), (5, 10), (10, 10), (10, 5)]],
        space=space,
    )
    collapsed = gm.Polygon([(0, 0), (10, 0), (20, 0)], space=space)
    assert full.is_convex
    assert not hemisphere.is_convex
    assert not concave.is_convex
    assert not holed.is_convex
    assert collapsed.is_convex
    np.testing.assert_array_equal(
        gm.GeometryArray(
            [hull, large_region, full, hemisphere, concave, holed, collapsed],
            space=space,
        ).is_convex,
        [True, False, True, False, False, False, True],
    )

    antipodes = gm.MultiPoint([(0.0, 0.0), (180.0, 0.0)], space=space)
    assert antipodes.convex_hull() == gm.Polygon.full(space=space)
    assert gm.GeometryArray([antipodes], space=space).convex_hull()[
        0
    ] == gm.Polygon.full(space=space)
    near_antipodes = gm.MultiPoint([(0.0, 0.0), (179.999, 0.0)], space=space)
    assert near_antipodes.convex_hull().geometry_type == 'LineString'
    single = gm.Point(12.0, 30.0, z=7.0, m=9.0, space=space)
    assert single.convex_hull() == single
    line = gm.LineString([(0.0, 0.0), (30.0, 0.0), (60.0, 0.0)], space=space)
    assert gm.equals(
        line.convex_hull(), gm.LineString([(0.0, 0.0), (60.0, 0.0)], space=space)
    )


def test_spherical_hull_retains_original_site_ordinates_in_scalar_and_array():
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    coordinates = [
        (0.0, 0.0, 3.0, 30.0),
        (30.0, 0.0, 7.0, 70.0),
        (0.0, 30.0, 11.0, 110.0),
    ]
    source = gm.from_wkt(
        'MULTIPOINT ZM ((0 0 3 30), (30 0 7 70), (0 30 11 110))',
        space=space,
    )
    array = gm.GeometryArray([source, None], space=space).convex_hull()
    assert array[1] is None
    for hull in (source.convex_hull(), array[0]):
        assert hull.space == space
        assert hull.has_z and hull.has_m
        vertices = [tuple(point) for point in hull.exterior.coords[:-1]]
        assert len(vertices) == 3
        assert set(vertices) == set(coordinates)


def test_chart_sphere_area_retains_representable_subnormal():
    space = gm.Space(crs='OGC:CRS84', model='chart')
    polygon = gm.Polygon([(0, 0), (90, 0), (90, 60), (0, 60)], space=space)

    assert gm.area(polygon, metric=gm.Sphere(1.5e-162)) == float.fromhex(
        '0x0.0000000000001p-1022'
    )


@pytest.mark.parametrize('side', [1e-100, 1e-200])
def test_chart_sphere_area_avoids_overflow_before_small_region_scale(side):
    space = gm.Space(crs='OGC:CRS84', model='chart')
    polygon = gm.Polygon([(0, 0), (side, 0), (side, side), (0, side)], space=space)
    expected = (1e200 * math.radians(side)) ** 2

    assert gm.area(polygon, metric=gm.Sphere(1e200)) == pytest.approx(
        expected, rel=1e-10
    )


EXACT_OPS = sorted({
    'area',
    'length',
    'length_3d',
    'distance',
    'distance_3d',
    'dwithin',
    'hausdorff_distance',
    'frechet_distance',
    'nearest_points',
    'shortest_line',
    'destination',
    'point_between',
    'line_interpolate',
    'line_substring',
    'line_locate',
})
LOCAL_OPS = sorted({
    'buffer',
    'offset_curve',
    'concave_hull',
    'polylabel',
    'maximum_inscribed_circle',
    'maximum_inscribed_circle.radius',
    'minimum_bounding_circle',
    'minimum_bounding_circle.radius',
    'minimum_clearance',
    'minimum_clearance_line',
    'minimum_width',
})


# ---------------------------------------------------------------------------
# Fixtures shared across ops
# ---------------------------------------------------------------------------


def _foot_point(x: float = 0.0, y: float = 0.0) -> gm.Point:
    return gm.Point(x, y, space=gm.Space(crs=FOOT_CRS))


def _foot_line(length: float = 10.0) -> gm.LineString:
    return gm.LineString([(0.0, 0.0), (length, 0.0)], space=gm.Space(crs=FOOT_CRS))


def _foot_line_offset(dy: float = 1.0) -> gm.LineString:
    return gm.LineString([(0.0, dy), (10.0, dy)], space=gm.Space(crs=FOOT_CRS))


def _foot_box(side: float = 10.0) -> gm.Polygon:
    return gm.box(0.0, 0.0, side, side, space=gm.Space(crs=FOOT_CRS))


def _free_point(x: float = 0.0, y: float = 0.0) -> gm.Point:
    return gm.Point(x, y)


def _free_line(length: float = 10.0) -> gm.LineString:
    return gm.LineString([(0.0, 0.0), (length, 0.0)])


def _free_box(side: float = 10.0) -> gm.Polygon:
    return gm.box(0.0, 0.0, side, side)


def _as_length(value: Any) -> float:
    """Normalize a metric result to a comparable length/distance magnitude."""
    if isinstance(value, (int, float, np.floating)):
        return float(value)
    if isinstance(value, gm.Geometry):
        # Geometry-valued metrics (shortest_line, circles, clearance line, …)
        # report length/radius via .length or bounds diagonal when empty.
        if value.geometry_type == 'Point':
            return 0.0
        length = value.length
        if math.isfinite(length) and length > 0.0:
            return float(length)
        # Circles / polygons: use sqrt(area/pi) as a radius proxy when needed.
        area = value.area
        if math.isfinite(area) and area > 0.0:
            return math.sqrt(area / math.pi)
        return 0.0
    if isinstance(value, tuple) and len(value) == 2:
        left, right = value
        if isinstance(left, gm.Geometry) and isinstance(right, gm.Geometry):
            return float(gm.distance(left, right))
    raise TypeError(f'cannot extract length from {type(value)!r}: {value!r}')


# Each exact op: (native_runner, meters_runner, free_meters_runner, expected_native)
# runners take no args; free_meters_runner must raise on unit='meters'.
ExactCase = tuple[
    str,
    Callable[[], Any],
    Callable[[], Any],
    Callable[[], Any],
    float,
]


def _exact_cases() -> list[ExactCase]:
    cases: list[ExactCase] = []

    # area — free function only for unit= override (property is unit-free)
    unit_sq = _foot_box(1.0)
    free_sq = _free_box(1.0)
    cases.append((
        'area',
        lambda: unit_sq.area,
        lambda: gm.area(unit_sq, unit='meters'),
        lambda: gm.area(free_sq, unit='meters'),
        1.0,
    ))

    line = _foot_line(10.0)
    free_line = _free_line(10.0)
    cases.append((
        'length',
        lambda: line.length,
        lambda: gm.length(line, unit='meters'),
        lambda: gm.length(free_line, unit='meters'),
        10.0,
    ))

    # The 3D family belongs to this matrix for the same reason the 2D one does,
    # and its absence is exactly why `length_3d` shipped returning SI metres
    # from a foot CRS while `length` returned feet — for the very same line.
    line_3d = gm.LineString(
        [(0.0, 0.0, 0.0), (10.0, 0.0, 0.0)], space=gm.Space(crs=FOOT_CRS)
    )
    free_line_3d = gm.LineString([(0.0, 0.0, 0.0), (10.0, 0.0, 0.0)])
    cases.append((
        'length_3d',
        lambda: line_3d.length_3d,
        lambda: gm.length_3d(line_3d, unit='meters'),
        lambda: gm.length_3d(free_line_3d, unit='meters'),
        10.0,
    ))

    a_3d = gm.Point(0.0, 0.0, z=0.0, space=gm.Space(crs=FOOT_CRS))
    b_3d = gm.Point(10.0, 0.0, z=0.0, space=gm.Space(crs=FOOT_CRS))
    free_a_3d = gm.Point(0.0, 0.0, z=0.0)
    free_b_3d = gm.Point(10.0, 0.0, z=0.0)
    cases.append((
        'distance_3d',
        lambda: gm.distance_3d(a_3d, b_3d),
        lambda: gm.distance_3d(a_3d, b_3d, unit='meters'),
        lambda: gm.distance_3d(free_a_3d, free_b_3d, unit='meters'),
        10.0,
    ))

    a, b = _foot_point(0, 0), _foot_point(10, 0)
    fa, fb = _free_point(0, 0), _free_point(10, 0)
    cases.extend([
        (
            'distance',
            lambda: gm.distance(a, b),
            lambda: gm.distance(a, b, unit='meters'),
            lambda: gm.distance(fa, fb, unit='meters'),
            10.0,
        ),
        (
            'dwithin',
            lambda: float(gm.dwithin(a, b, 10.0)),
            # Use the measured metre distance so float rounding cannot miss the edge.
            lambda: float(
                gm.dwithin(a, b, gm.distance(a, b, unit='meters'), unit='meters')
            ),
            lambda: gm.dwithin(fa, fb, 10.0, unit='meters'),
            1.0,  # True
        ),
    ])

    line2 = _foot_line_offset(1.0)
    free_line2 = gm.LineString([(0.0, 1.0), (10.0, 1.0)])
    cases.extend([
        (
            'hausdorff_distance',
            lambda: gm.hausdorff_distance(line, line2, max_error=1e-12),
            lambda: gm.hausdorff_distance(line, line2, max_error=1e-12, unit='meters'),
            lambda: gm.hausdorff_distance(
                free_line,
                free_line2,
                max_error=1e-12,
                unit='meters',
            ),
            1.0,
        ),
        (
            'frechet_distance',
            lambda: gm.frechet_distance(line, line2),
            lambda: gm.frechet_distance(line, line2, unit='meters'),
            lambda: gm.frechet_distance(free_line, free_line2, unit='meters'),
            1.0,
        ),
        (
            'nearest_points',
            lambda: gm.nearest_points(a, b),
            lambda: gm.nearest_points(a, b, unit='meters'),
            lambda: gm.nearest_points(fa, fb, unit='meters'),
            10.0,
        ),
        (
            'shortest_line',
            lambda: gm.shortest_line(a, b),
            lambda: gm.shortest_line(a, b, unit='meters'),
            lambda: gm.shortest_line(fa, fb, unit='meters'),
            10.0,
        ),
        (
            'line_locate',
            lambda: line.line_locate(_foot_point(5, 0)),
            lambda: line.line_locate(_foot_point(5, 0), unit='meters'),
            lambda: free_line.line_locate(_free_point(5, 0), unit='meters'),
            5.0,
        ),
        (
            'line_interpolate',
            lambda: line.line_interpolate(1.0).x,
            lambda: line.line_interpolate(FOOT_UNIT_M, unit='meters').x,
            lambda: free_line.line_interpolate(1.0, unit='meters'),
            1.0,
        ),
        (
            'line_substring',
            lambda: line.line_substring(0.0, 1.0).length,
            lambda: line.line_substring(0.0, FOOT_UNIT_M, unit='meters').length,
            lambda: free_line.line_substring(0.0, 1.0, unit='meters'),
            1.0,
        ),
        (
            'destination',
            lambda: a.destination(90.0, 1.0).x,
            lambda: a.destination(90.0, FOOT_UNIT_M, unit='meters').x,
            lambda: fa.destination(90.0, 1.0, unit='meters'),
            1.0,
        ),
        (
            'point_between',
            lambda: gm.point_between(a, b, 1.0).x,
            lambda: gm.point_between(a, b, FOOT_UNIT_M, unit='meters').x,
            lambda: gm.point_between(fa, fb, 1.0, unit='meters'),
            1.0,
        ),
    ])
    return cases


_EXACT_BY_NAME = {c[0]: c for c in _exact_cases()}


@pytest.mark.parametrize('op', EXACT_OPS)
def test_exact_crs_metric_foot_native_and_meters_and_crs_free(op: str) -> None:
    """Foot CRS: native units; unit='meters' scales; CRS-free rejects meters."""
    assert op in _EXACT_BY_NAME, f'missing behavioral driver for exact op {op!r}'
    _name, native_run, meters_run, free_meters_run, expected_native = _EXACT_BY_NAME[op]

    native = native_run()
    if op == 'dwithin':
        assert native == pytest.approx(expected_native)
        assert meters_run() == pytest.approx(1.0)
    elif op in {
        'line_interpolate',
        'destination',
        'point_between',
    }:
        # Coordinate results: 1 foot of travel lands at x=1 under both unit modes
        # when the metre input is the foot→metre conversion of 1 foot.
        assert float(native) == pytest.approx(expected_native)
        assert float(meters_run()) == pytest.approx(expected_native)
    elif op in {'nearest_points', 'shortest_line'}:
        native_len = _as_length(native)
        meters_len = _as_length(meters_run())
        assert native_len == pytest.approx(expected_native)
        # Geometry-valued results keep coordinate units; unit= scales the
        # distance interpretation for locate-style ops. For nearest/shortest
        # the returned geometries sit at the same foot coordinates — the free
        # distance between them is still 10 feet; unit='meters' on the free
        # function scales the reported separation when extracted via distance.
        if op == 'nearest_points':
            n1, n2 = meters_run()
            assert gm.distance(n1, n2, unit='meters') == pytest.approx(
                expected_native * FOOT_UNIT_M
            )
        else:
            # shortest_line returns a LineString in the source CRS (feet).
            assert meters_len == pytest.approx(expected_native)
            assert gm.length(meters_run(), unit='meters') == pytest.approx(
                expected_native * FOOT_UNIT_M
            )
        assert native_len == pytest.approx(expected_native)
    elif op == 'line_locate':
        assert float(native) == pytest.approx(expected_native)
        assert float(meters_run()) == pytest.approx(expected_native * FOOT_UNIT_M)
    elif op == 'line_substring':
        assert float(native) == pytest.approx(expected_native)
        # substring with meter bounds of 1 foot-equivalent yields ~1 foot length
        assert float(meters_run()) == pytest.approx(expected_native)
    elif op == 'area':
        assert float(native) == pytest.approx(expected_native)
        assert float(meters_run()) == pytest.approx(expected_native * FOOT_UNIT_M**2)
    else:
        # length, distance, hausdorff, frechet — scale by linear foot factor
        assert float(native) == pytest.approx(expected_native)
        assert float(meters_run()) == pytest.approx(expected_native * FOOT_UNIT_M)

    with pytest.raises(gm.GeometryError, match="unit='meters' requires a CRS"):
        free_meters_run()


def test_interpolate_m_keeps_labels_independent_of_coordinate_units() -> None:
    for space in (gm.Space(crs=FOOT_CRS), gm.Space()):
        line = gm.LineString([(0, 0), (5, 0), (10, 0)], space=space)
        measured = line.interpolate_m(2.0, 12.0, metric='cartesian')
        assert measured.space == space
        assert [coordinate[-1] for coordinate in measured.coords] == pytest.approx([
            2.0,
            7.0,
            12.0,
        ])
        assert measured.line_locate(
            gm.Point(5, 0, space=space), basis='m'
        ) == pytest.approx(7.0)


def test_pairwise_metrics_preserve_nullable_iterable_rows() -> None:
    origin = gm.Point(0, 0)
    target = gm.Point(3, 4)
    values = [origin, None, target]

    distances = gm.distance(iter(values), origin)
    assert distances[0] == 0.0
    assert math.isnan(distances[1])
    assert distances[2] == 5.0
    np.testing.assert_array_equal(
        gm.dwithin(values, origin, [0.0, 0.0, 5.0]), [True, False, True]
    )

    left_points, right_points = gm.nearest_points(values, origin)
    assert left_points[1] is None and right_points[1] is None
    assert left_points[2] == target and right_points[2] == origin
    assert gm.relate(values, origin)[1] is None

    lines = [gm.LineString([(0, 0), (2, 0)]), None, gm.LineString([(4, 0), (6, 0)])]
    shared = gm.shared_paths(lines, gm.LineString([(1, 0), (5, 0)]))
    assert len(shared) == 3
    assert shared[1] is None


# ---------------------------------------------------------------------------
# Local-projection constructive metrics
# ---------------------------------------------------------------------------


LocalCase = tuple[str, Callable[[], Any], float, float]


def _local_cases() -> list[LocalCase]:
    """(op, runner, min_plausible, max_plausible) in foot CRS native units."""
    point = _foot_point(0, 0)
    line = _foot_line(10.0)
    box = _foot_box(10.0)
    multipoint = gm.MultiPoint(
        [(0, 0), (10, 0), (10, 10), (0, 10), (3, 3)], space=gm.Space(crs=FOOT_CRS)
    )
    return [
        ('buffer', lambda: point.buffer(1.0).area, math.pi * 0.5, math.pi * 2.0),
        ('offset_curve', lambda: line.offset_curve(1.0).length, 5.0, 20.0),
        ('concave_hull', lambda: multipoint.concave_hull().area, 1.0, 200.0),
        ('polylabel', lambda: box.polylabel(tolerance=0.1), 0.0, 10.0),  # point in box
        (
            'maximum_inscribed_circle',
            lambda: box.maximum_inscribed_circle(tolerance=0.01).to_geometry(),
            4.0,
            6.0,
        ),
        (
            'maximum_inscribed_circle.radius',
            lambda: box.maximum_inscribed_circle().radius,
            4.0,
            6.0,
        ),
        (
            'minimum_bounding_circle',
            lambda: box.minimum_bounding_circle().to_geometry(),
            0.0,
            50.0,
        ),
        (
            'minimum_bounding_circle.radius',
            lambda: box.minimum_bounding_circle().radius,
            5.0,
            10.0,
        ),
        ('minimum_clearance', box.minimum_clearance, 5.0, 15.0),
        ('minimum_width', box.minimum_width, 5.0, 15.0),
        (
            'minimum_clearance_line',
            lambda: box.minimum_clearance_line().length,
            5.0,
            15.0,
        ),
    ]


_LOCAL_BY_NAME = {c[0]: c for c in _local_cases()}


@pytest.mark.parametrize('op', LOCAL_OPS)
def test_local_projection_metric_accepts_foot_inputs(op: str) -> None:
    """Local-projection constructive ops accept US-foot inputs at plausible scale."""
    assert op in _LOCAL_BY_NAME, f'missing behavioral driver for local op {op!r}'
    _name, runner, lo, hi = _LOCAL_BY_NAME[op]
    result = runner()
    if op == 'polylabel':
        assert isinstance(result, gm.Point)
        assert 0.0 <= result.x <= 10.0
        assert 0.0 <= result.y <= 10.0
        return
    if op == 'maximum_inscribed_circle':
        # Returns a circle Polygon; radius ~ sqrt(area/pi) ~ 5 for the 10x10 box.
        assert isinstance(result, gm.Geometry)
        assert result.geometry_type in ('Polygon', 'MultiPolygon')
        radius = math.sqrt(result.area / math.pi)
        assert lo <= radius <= hi
        return
    if op == 'minimum_bounding_circle':
        assert isinstance(result, gm.Geometry)
        assert result.area > 0.0
        return
    magnitude = float(result)
    assert math.isfinite(magnitude)
    assert lo <= magnitude <= hi, (op, magnitude, lo, hi)


@pytest.mark.parametrize('densify', [None, 0.5])
def test_frechet_meter_distance_survives_native_unit_overflow(
    densify: float | None,
) -> None:
    left = gm.LineString([(-1e308, 0.0), (-1e308, 1.0)], space=gm.Space(crs=FOOT_CRS))
    right = gm.LineString([(1e308, 0.0), (1e308, 1.0)], space=gm.Space(crs=FOOT_CRS))
    expected = 1e308 * (2400.0 / 3937.0)
    scalar = gm.frechet_distance(left, right, unit='meters', densify=densify)
    packed = gm.frechet_distance(
        gm.GeometryArray([left]),
        gm.GeometryArray([right]),
        unit='meters',
        densify=densify,
    )
    assert scalar == pytest.approx(expected, rel=1e-14)
    np.testing.assert_allclose(packed, [expected], rtol=1e-14, atol=0)


def test_frechet_scales_subnormal_distance_before_rounding() -> None:
    crs = '+proj=utm +zone=32 +datum=WGS84 +to_meter=1e200 +type=crs'
    step = math.ulp(0.0)
    left = gm.LineString([(0.0, 0.0), (0.0, 0.0)], space=gm.Space(crs=crs))
    right = gm.LineString([(step, step), (step, step)], space=gm.Space(crs=crs))
    expected = step * 1e200 * math.sqrt(2.0)
    assert gm.frechet_distance(left, right, unit='meters') == pytest.approx(
        expected, rel=1e-14, abs=0
    )
    np.testing.assert_allclose(
        gm.frechet_distance(
            gm.GeometryArray([left]), gm.GeometryArray([right]), unit='meters'
        ),
        [expected],
        rtol=1e-14,
        atol=0,
    )


def test_distance_and_dwithin_scale_extreme_source_separations() -> None:
    left = gm.Point(-1e308, 0.0, space=gm.Space(crs=FOOT_CRS))
    right = gm.Point(1e308, 0.0, space=gm.Space(crs=FOOT_CRS))
    line = gm.LineString([(1e308, -1.0), (1e308, 1.0)], space=gm.Space(crs=FOOT_CRS))
    expected = 1e308 * (2400.0 / 3937.0)
    for target in (right, line):
        assert gm.distance(left, target, unit='meters') == pytest.approx(
            expected, rel=1e-14
        )
        assert not gm.dwithin(left, target, 5.5e307, unit='meters')
        assert gm.dwithin(left, target, 6.5e307, unit='meters')
        for a, b in (
            (gm.GeometryArray([left]), target),
            (gm.GeometryArray([left]), gm.GeometryArray([target])),
        ):
            np.testing.assert_allclose(
                gm.distance(a, b, unit='meters'), [expected], rtol=1e-14
            )
            np.testing.assert_array_equal(
                gm.dwithin(a, b, 5.5e307, unit='meters'), [False]
            )
            np.testing.assert_array_equal(
                gm.dwithin(a, b, 6.5e307, unit='meters'), [True]
            )

    left_batch = gm.points(
        [0.0] * 15 + [-1e308], [0.0] * 16, space=gm.Space(crs=FOOT_CRS)
    )
    right_batch = gm.points(
        [1.0] * 15 + [1e308], [0.0] * 16, space=gm.Space(crs=FOOT_CRS)
    )
    expected_batch = [FOOT_UNIT_M] * 15 + [expected]
    np.testing.assert_allclose(
        gm.distance(left_batch, right_batch, unit='meters'),
        expected_batch,
        rtol=1e-14,
        atol=0,
    )


def test_dwithin_uses_source_distance_below_native_subnormal_range() -> None:
    crs = '+proj=utm +zone=32 +datum=WGS84 +to_meter=1e200 +type=crs'
    step = math.ulp(0.0)
    point = gm.Point(0.5, 0.0, space=gm.Space(crs=crs))
    line = gm.LineString([(0.0, 0.0), (1.0, step)], space=gm.Space(crs=crs))
    expected = step * 1e200 / 2.0
    assert gm.distance(point, line, unit='meters') == pytest.approx(
        expected, rel=1e-14, abs=0
    )
    assert not gm.dwithin(point, line, 0.0)
    assert not gm.dwithin(point, line, 1e-124, unit='meters')
    assert gm.dwithin(point, line, 3e-124, unit='meters')
    contact = gm.Point(0.0, 0.0, space=gm.Space(crs=crs))
    empty = gm.from_wkt('LINESTRING EMPTY', space=gm.Space(crs=crs))
    assert gm.dwithin(contact, line, 0.0)
    assert not gm.dwithin(point, empty, 0.0)
    assert math.isinf(gm.distance(point, empty, unit='meters'))
    for left, right in (
        (gm.GeometryArray([point]), line),
        (gm.GeometryArray([point]), gm.GeometryArray([line])),
    ):
        np.testing.assert_allclose(
            gm.distance(left, right, unit='meters'), [expected], rtol=1e-14, atol=0
        )
        np.testing.assert_array_equal(gm.dwithin(left, right, 0.0), [False])
        np.testing.assert_array_equal(
            gm.dwithin(left, right, 1e-124, unit='meters'), [False]
        )
        np.testing.assert_array_equal(
            gm.dwithin(left, right, 3e-124, unit='meters'), [True]
        )
        np.testing.assert_array_equal(
            gm.dwithin(left, right, np.array([1e-124]), unit='meters'), [False]
        )
    nullable = gm.GeometryArray([contact, point, None])
    np.testing.assert_array_equal(gm.dwithin(nullable, line, 0.0), [True, False, False])


def test_scaled_point_distance_preserves_subnormal_norms_in_batches() -> None:
    crs = '+proj=utm +zone=32 +datum=WGS84 +to_meter=1e200 +type=crs'
    step = math.ulp(0.0)
    left = gm.points([0.0] * 16, [0.0] * 16, space=gm.Space(crs=crs))
    right = gm.points([0.0] * 15 + [step], [0.0] * 15 + [step], space=gm.Space(crs=crs))
    expected = [0.0] * 15 + [step * 1e200 * math.sqrt(2.0)]
    np.testing.assert_allclose(
        gm.distance(left, right, unit='meters'), expected, rtol=1e-14, atol=0
    )
    assert not gm.dwithin(left[-1], right[-1], 6e-124, unit='meters')
    assert gm.dwithin(left[-1], right[-1], 8e-124, unit='meters')


def test_scaled_distance_indexes_extreme_multipoints() -> None:
    left = gm.MultiPoint(
        [(-1e308, float(index)) for index in range(64)], space=gm.Space(crs=FOOT_CRS)
    )
    right = gm.MultiPoint(
        [(1e308, float(index)) for index in range(64)], space=gm.Space(crs=FOOT_CRS)
    )
    expected = 1e308 * (2400.0 / 3937.0)
    assert gm.distance(left, right, unit='meters') == pytest.approx(expected, rel=1e-14)
    assert not gm.dwithin(left, right, 5.5e307, unit='meters')
    assert gm.dwithin(left, right, 6.5e307, unit='meters')


def test_lengths_preserve_extreme_segment_scaling() -> None:
    line = gm.LineString(
        [(-1e308, 0.0), (1e308, 0.0)], z=[0.0, 0.0], space=gm.Space(crs=FOOT_CRS)
    )
    expected = 1e308 * (2400.0 / 3937.0)
    for operation in (gm.length, gm.length_3d):
        assert operation(line, unit='meters') == pytest.approx(expected, rel=1e-14)
        np.testing.assert_allclose(
            operation(gm.GeometryArray([line]), unit='meters'),
            [expected],
            rtol=1e-14,
            atol=0,
        )
        gathered = gm.GeometryArray([line, None, line])[[2, 1, 0]]
        np.testing.assert_allclose(
            operation(gathered, unit='meters'),
            [expected, np.nan, expected],
            rtol=1e-14,
            atol=0,
            equal_nan=True,
        )
        ordinary = gm.LineString(
            [(0.0, 0.0), (1.0, 0.0)], z=[0.0, 0.0], space=gm.Space(crs=FOOT_CRS)
        )
        batch = gm.GeometryArray([ordinary] * 15 + [line])
        np.testing.assert_allclose(
            operation(batch, unit='meters'),
            [FOOT_UNIT_M] * 15 + [expected],
            rtol=1e-14,
            atol=0,
        )

    shorter = gm.LineString([(-5e307, 0.0), (5e307, 0.0)], space=gm.Space(crs=FOOT_CRS))
    for combined in (
        gm.MultiLineString([shorter, shorter], space=gm.Space(crs=FOOT_CRS)),
        gm.GeometryCollection([shorter, shorter], space=gm.Space(crs=FOOT_CRS)),
    ):
        assert gm.length(combined, unit='meters') == pytest.approx(expected, rel=1e-14)
    polygon = gm.Polygon(
        [(-1e308, -1.0), (1e308, -1.0), (1e308, 1.0), (-1e308, 1.0)],
        space=gm.Space(crs=FOOT_CRS),
    )
    np.testing.assert_allclose(
        gm.length(gm.GeometryArray([polygon]), unit='meters'),
        [2.0 * expected],
        rtol=1e-14,
        atol=0,
    )

    crs = '+proj=utm +zone=32 +datum=WGS84 +to_meter=1e200 +type=crs'
    step = math.ulp(0.0)
    tiny = gm.LineString(
        [(0.0, 0.0), (step, step)], z=[0.0, 0.0], space=gm.Space(crs=crs)
    )
    expected = step * 1e200 * math.sqrt(2.0)
    for operation in (gm.length, gm.length_3d):
        assert operation(tiny, unit='meters') == pytest.approx(
            expected, rel=1e-14, abs=0
        )
        np.testing.assert_allclose(
            operation(gm.GeometryArray([tiny]), unit='meters'),
            [expected],
            rtol=1e-14,
            atol=0,
        )
        ordinary = gm.LineString(
            [(0.0, 0.0), (1.0, 0.0)], z=[0.0, 0.0], space=gm.Space(crs=crs)
        )
        batch = gm.GeometryArray([ordinary] * 15 + [tiny])
        np.testing.assert_allclose(
            operation(batch, unit='meters'),
            [1e200] * 15 + [expected],
            rtol=1e-14,
            atol=0,
        )


def test_segmentize_respects_extreme_output_unit_limits() -> None:
    line = gm.LineString(
        [(-1e308, -1e308), (1e308, 1e308)], space=gm.Space(crs=FOOT_CRS)
    )
    limit = 8e307
    for result in (
        line.segmentize(limit, unit='meters'),
        gm.GeometryArray([line]).segmentize(limit, unit='meters')[0],
    ):
        coordinates = list(result.coords)
        assert len(coordinates) == 3
        assert coordinates[1] == (0.0, 0.0)
        for left, right in itertools.pairwise(coordinates):
            assert (
                gm.distance(
                    gm.Point(*left, space=gm.Space(crs=FOOT_CRS)),
                    gm.Point(*right, space=gm.Space(crs=FOOT_CRS)),
                    unit='meters',
                )
                <= limit
            )

    crs = '+proj=utm +zone=32 +datum=WGS84 +to_meter=1e200 +type=crs'
    step = math.ulp(0.0)
    tiny = gm.LineString([(0.0, 0.0), (8 * step, 0.0)], space=gm.Space(crs=crs))
    limit = 4 * step * 1e200
    for result in (
        tiny.segmentize(limit, unit='meters'),
        gm.GeometryArray([tiny]).segmentize(limit, unit='meters')[0],
    ):
        assert list(result.coords) == [(0.0, 0.0), (4 * step, 0.0), (8 * step, 0.0)]


def test_linear_reference_preserves_extreme_route_stations() -> None:
    line = gm.LineString([(-1e308, 0.0), (1e308, 0.0)], space=gm.Space(crs=FOOT_CRS))
    midpoint = gm.Point(0.0, 0.0, space=gm.Space(crs=FOOT_CRS))
    half_metres = 1e308 * FOOT_UNIT_M
    for source in (line, gm.GeometryArray([line])):

        def scalar(value: Any) -> Any:
            return value[0] if isinstance(value, gm.GeometryArray) else value

        assert scalar(source.line_interpolate(0.5, normalized=True)).x == pytest.approx(
            0.0, abs=5e292
        )
        assert scalar(
            source.line_interpolate(half_metres, unit='meters')
        ).x == pytest.approx(0.0, abs=5e292)
        located = source.line_locate(midpoint, normalized=True)
        assert (
            located[0] if isinstance(located, np.ndarray) else located
        ) == pytest.approx(0.5)
        substring = scalar(source.line_substring(0.25, 0.75, normalized=True))
        np.testing.assert_allclose(
            [point[0] for point in substring.coords],
            [-5e307, 5e307],
            rtol=1e-14,
            atol=0,
        )

    route = gm.LineString(
        [(0, 0), (1, 0), (1e308, 0), (-1e308, 0)], space=gm.Space(crs=FOOT_CRS)
    )
    assert route.line_interpolate(0.5).x == 0.5
    assert route.line_interpolate(-half_metres, unit='meters').x == pytest.approx(
        0.0, abs=5e292
    )
    assert route.line_interpolate(1.0, normalized=True).x == -1e308
    short = gm.LineString([(0, 0), (1, 0)], space=gm.Space(crs=FOOT_CRS))
    assert short.line_interpolate(1e308, unit='meters').x == 1.0
    assert gm.length(short.line_substring(0, 1e308, unit='meters')) == 1.0
    zero = gm.LineString([(3, 4), (3, 4)], space=gm.Space(crs=FOOT_CRS))
    assert zero.line_interpolate(1e308, unit='meters').x == 3.0
    repeated = gm.LineString(
        [(-1e308, 0), (-1e308, 0), (1e308, 0), (1e308, 0)], space=gm.Space(crs=FOOT_CRS)
    )
    samples = repeated.line_interpolate(count=3)
    np.testing.assert_allclose(
        [sample.x for sample in samples], [-1e308, 0.0, 1e308], rtol=1e-14, atol=0
    )
    for x, expected in [(-1e308, 0.0), (0.0, 0.5), (1e308, 1.0)]:
        probe = gm.Point(x, 1.0, space=gm.Space(crs=FOOT_CRS))
        assert repeated.line_locate(probe, normalized=True) == pytest.approx(expected)
        np.testing.assert_allclose(
            gm.GeometryArray([repeated]).line_locate(probe, normalized=True), [expected]
        )


@pytest.mark.parametrize('concavity', [0.0, 1.0, 2.0])
def test_concave_hull_preserves_extreme_unit_threshold(concavity: float) -> None:
    points = gm.MultiPoint(
        [(0, 0), (10, 0), (10, 10), (0, 10), (5, 5)], space=gm.Space(crs=FOOT_CRS)
    )
    expected = points.convex_hull()
    assert gm.equals(
        points.concave_hull(length_threshold=1e308, unit='meters'), expected
    )
    packed = gm.GeometryArray([points]).concave_hull(
        length_threshold=1e308, unit='meters'
    )
    assert gm.equals(packed[0], expected)

    vertices = [(-1.7, -1.7), (1.7, -1.7), (1.7, 1.7), (-1.7, 1.7), (0, -0.8), (0, 0.8)]
    ordinary = gm.MultiPoint(vertices, space=gm.Space(crs=FOOT_CRS)).concave_hull(
        concavity=concavity, length_threshold=1.0, unit='meters'
    )
    extreme = gm.MultiPoint(
        [(x * 1e308, y * 1e308) for x, y in vertices], space=gm.Space(crs=FOOT_CRS)
    )
    actual = extreme.concave_hull(
        concavity=concavity, length_threshold=1e308, unit='meters'
    )
    np.testing.assert_allclose(
        np.asarray(actual.exterior.coords) / 1e308,
        np.asarray(ordinary.exterior.coords),
        rtol=1e-14,
        atol=0,
    )


def test_planar_geographic_hull_peeling_is_invariant_to_sphere_scale() -> None:
    coordinates = [(0, 0), (360, 0), (360, 89), (0, 89), (180, 80)]
    points = gm.MultiPoint(
        coordinates,
        space=gm.Space(crs=4326, model='planar'),
    )

    unit_sphere = points.concave_hull(
        concavity=2.0,
        length_threshold=0.0,
        metric=gm.Sphere(1.0),
    )
    huge_sphere = points.concave_hull(
        concavity=2.0,
        length_threshold=0.0,
        metric=gm.Sphere(1e308),
    )

    assert unit_sphere.to_wkt() == huge_sphere.to_wkt()
    assert {
        (coordinate[0], coordinate[1])
        for coordinate in unit_sphere.exterior.coords[:-1]
    } <= set(coordinates)


def test_global_spherical_concave_hull_uses_a_strict_cap_exterior() -> None:
    latitude = math.degrees(math.atan(1.0 / math.sqrt(2.0)))
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    coordinates = [
        (45.0, latitude),
        (-45.0, -latitude),
        (135.0, -latitude),
        (-135.0, latitude),
    ]
    sites = gm.MultiPoint(coordinates, space=space)
    metric = gm.Sphere(1.0)
    hulls = [
        sites.concave_hull(metric=metric),
        sites.concave_hull(length_threshold=0.5, metric=metric),
        sites.concave_hull(length_threshold=2.0, metric=metric),
    ]

    for hull in hulls:
        assert hull.geometry_type == 'Polygon'
        assert gm.covers(hull, sites)
        assert gm.area(hull, metric=metric) < 4.0 * math.pi
        assert {
            (coordinate[0], coordinate[1]) for coordinate in hull.exterior.coords[:-1]
        } <= set(coordinates)
        assert any(
            not gm.covers(
                hull,
                gm.Point(longitude + 180.0, -latitude, space=space),
            )
            for longitude, latitude in coordinates
        )
    assert gm.covers(hulls[2], hulls[1])


def test_spherical_great_circle_support_returns_the_complement_of_its_largest_gap() -> (
    None
):
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    metric = gm.Sphere(1.0)
    circle_sites = gm.MultiPoint(
        [(0.0, 0.0), (90.0, 0.0), (180.0, 0.0), (-90.0, 0.0)],
        space=space,
    )
    antipodes = gm.MultiPoint([(0.0, 0.0), (180.0, 0.0)], space=space)
    closed_circle = gm.LineString(
        [(0.0, 0.0), (90.0, 0.0), (180.0, 0.0), (-90.0, 0.0), (0.0, 0.0)],
        space=space,
    )

    half_circle_hull = circle_sites.concave_hull(metric=metric)
    antipodal_hull = antipodes.concave_hull(metric=metric)
    closed_hull = closed_circle.concave_hull(metric=metric)

    assert half_circle_hull.geometry_type == 'LineString'
    assert gm.covers(half_circle_hull, circle_sites)
    assert gm.length(half_circle_hull, metric=metric) == pytest.approx(1.5 * math.pi)
    assert antipodal_hull.geometry_type == 'LineString'
    assert gm.covers(antipodal_hull, antipodes)
    assert len(antipodal_hull.coords) >= 3
    assert gm.length(antipodal_hull, metric=metric) == pytest.approx(math.pi)
    assert closed_hull.geometry_type == 'LineString'
    assert gm.covers(closed_hull, closed_circle)
    assert gm.length(closed_hull, metric=metric) == pytest.approx(2.0 * math.pi)


@pytest.mark.parametrize('method', ['dp', 'vw'])
@pytest.mark.parametrize('preserve_topology', [False, True])
def test_simplify_preserves_extreme_unit_tolerance(
    method: str, preserve_topology: bool
) -> None:
    line = gm.LineString([(0, 0), (1, 1), (2, 0)], space=gm.Space(crs=FOOT_CRS))
    result = line.simplify(
        1e308, unit='meters', method=method, preserve_topology=preserve_topology
    )
    assert list(result.coords) == [(0.0, 0.0), (2.0, 0.0)]
    packed = gm.GeometryArray([line]).simplify(
        1e308, unit='meters', method=method, preserve_topology=preserve_topology
    )
    assert list(packed[0].coords) == list(result.coords)

    vertices = [(-1.7, -1.7), (0, 1.7), (1.7, -1.7)]
    ordinary = gm.LineString(vertices, space=gm.Space(crs=FOOT_CRS)).simplify(
        1.0, unit='meters', method=method, preserve_topology=preserve_topology
    )
    extreme = gm.LineString(
        [(x * 1e308, y * 1e308) for x, y in vertices], space=gm.Space(crs=FOOT_CRS)
    )
    result = extreme.simplify(
        1e308, unit='meters', method=method, preserve_topology=preserve_topology
    )
    np.testing.assert_allclose(
        np.asarray(result.coords) / 1e308,
        np.asarray(ordinary.coords),
        rtol=1e-14,
        atol=0,
    )
    packed_extreme = gm.GeometryArray([extreme]).simplify(
        1e308, unit='meters', method=method, preserve_topology=preserve_topology
    )
    np.testing.assert_array_equal(
        np.asarray(packed_extreme[0].coords), np.asarray(result.coords)
    )
    column = gm.GeometryArray([line, extreme]).simplify(
        [1e308, 1e308],
        unit='meters',
        method=method,
        preserve_topology=preserve_topology,
    )
    np.testing.assert_array_equal(
        np.asarray(column[1].coords), np.asarray(result.coords)
    )

    step = float.fromhex('0x0.0000000000001p-1022')
    huge_unit = '+proj=utm +zone=18 +datum=WGS84 +to_meter=1e308 +type=crs'
    tiny = gm.LineString(
        [(0, 0), (step, step), (2 * step, 0)], space=gm.Space(crs=huge_unit)
    )
    tiny_result = tiny.simplify(
        1e-16, unit='meters', method=method, preserve_topology=preserve_topology
    )
    assert list(tiny_result.coords) == list(tiny.coords)

    if preserve_topology:
        polygon = gm.Polygon(
            [(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], space=gm.Space(crs=FOOT_CRS)
        )
        expected = polygon.simplify(
            1e300, unit='meters', method=method, preserve_topology=True
        )
        actual = polygon.simplify(
            1e308, unit='meters', method=method, preserve_topology=True
        )
        assert gm.equals(actual, expected)


def test_simplify_extreme_tolerance_uses_indexed_long_line() -> None:
    step = float.fromhex('0x0.0000000000001p-1022')
    crs = '+proj=utm +zone=18 +datum=WGS84 +to_meter=1e308 +type=crs'
    points = [(index * step, (index % 2) * step) for index in range(1101)]
    line = gm.LineString(points, space=gm.Space(crs=crs))
    result = line.simplify(1e-16, unit='meters', method='dp', preserve_topology=False)
    assert list(result.coords) == points


def test_polylabel_preserves_extreme_unit_tolerance() -> None:
    polygon = gm.Polygon(
        [(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], space=gm.Space(crs=FOOT_CRS)
    )
    expected = polygon.polylabel(tolerance=1e300, unit='meters')
    assert gm.equals(polygon.polylabel(tolerance=1e308, unit='meters'), expected)
    rows = gm.GeometryArray([polygon]).polylabel(tolerance=1e308, unit='meters')
    assert gm.equals(rows[0], expected)

    step = float.fromhex('0x0.0000000000001p-1022')
    huge_unit = '+proj=utm +zone=18 +datum=WGS84 +to_meter=1e308 +type=crs'
    tiny = gm.Polygon(
        [(0, 0), (10 * step, 0), (10 * step, 10 * step), (0, 10 * step), (0, 0)],
        space=gm.Space(crs=huge_unit),
    )
    # The explicit metre tolerance underflows if divided by the CRS scale,
    # but the filled polygon still has a representable center and nonzero radius.
    tolerance = 1e-16
    points = gm.GeometryArray([tiny, None]).polylabel(
        tolerance=tolerance, unit='meters'
    )
    for point in (tiny.polylabel(tolerance=tolerance, unit='meters'), points[0]):
        assert point.space == tiny.space
        assert (point.x, point.y) == (5 * step, 5 * step)
        assert gm.contains(tiny, point)
    assert points[1] is None
    circle = tiny.maximum_inscribed_circle(tolerance=tolerance, unit='meters')
    assert circle.radius == pytest.approx(5 * step * 1e308, rel=1e-14, abs=0)
    with pytest.raises(gm.GeometryError, match='non-negative finite'):
        polygon.polylabel(tolerance=math.inf, unit='meters')


def test_oversized_negative_buffer_is_empty() -> None:
    polygon = gm.Polygon(
        [(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], space=gm.Space(crs=FOOT_CRS)
    )
    line = gm.LineString([(0, 0), (10, 0)], space=gm.Space(crs=FOOT_CRS))
    point = gm.Point(0, 0, space=gm.Space(crs=FOOT_CRS))
    for shape in (polygon, line, point):
        assert shape.buffer(-1e308, unit='meters').is_empty
    rows = gm.GeometryArray([polygon, line, point, None])
    result = rows.buffer(-1e308, unit='meters')
    assert [value.is_empty if value is not None else None for value in result] == [
        True,
        True,
        True,
        None,
    ]
    with pytest.raises(gm.GeometryError, match='finite'):
        polygon.buffer(-math.inf, unit='meters')


def test_area_preserves_extreme_unit_scaling() -> None:
    polygon = gm.box(0.0, 0.0, 1.5e154, 1.5e154, space=gm.Space(crs=FOOT_CRS))
    expected = (1.5e154 * FOOT_UNIT_M) ** 2
    collection = gm.GeometryCollection([polygon, polygon], space=gm.Space(crs=FOOT_CRS))
    for shape in (polygon, collection):
        assert gm.area(shape, unit='meters') == pytest.approx(expected, rel=1e-14)
    np.testing.assert_allclose(
        gm.area(gm.GeometryArray([polygon]), unit='meters'),
        [expected],
        rtol=1e-14,
        atol=0,
    )
    ordinary = gm.box(0.0, 0.0, 1.0, 1.0, space=gm.Space(crs=FOOT_CRS))
    np.testing.assert_allclose(
        gm.area(gm.GeometryArray([ordinary] * 15 + [polygon]), unit='meters'),
        [FOOT_UNIT_M**2] * 15 + [expected],
        rtol=1e-14,
        atol=0,
    )
    outer = [(0.0, 0.0), (2e154, 0.0), (2e154, 2e154), (0.0, 2e154)]
    inner = [(0.0, 0.0), (1e154, 0.0), (1e154, 1e154), (0.0, 1e154)]
    multipart = gm.MultiPolygon(
        [
            gm.Polygon(outer, space=gm.Space(crs=FOOT_CRS)),
            gm.Polygon(inner, holes=[outer], space=gm.Space(crs=FOOT_CRS)),
        ],
        space=gm.Space(crs=FOOT_CRS),
    )
    assert gm.area(multipart, unit='meters') == pytest.approx(
        (1e154 * FOOT_UNIT_M) ** 2, rel=1e-14
    )

    for factor, side, expected in (
        (1e-200, 1e154, 1e-92),
        (1e200, 1e-154, 1e92),
        (1e200, 1e-200, 1.0),
    ):
        crs = f'+proj=utm +zone=32 +datum=WGS84 +to_meter={factor} +type=crs'
        polygon = gm.box(0.0, 0.0, side, side, space=gm.Space(crs=crs))
        assert gm.area(polygon, unit='meters') == pytest.approx(
            expected, rel=1e-14, abs=0
        )
        np.testing.assert_allclose(
            gm.area(gm.GeometryArray([polygon]), unit='meters'),
            [expected],
            rtol=1e-14,
            atol=0,
        )
        if side == 1e-200:
            batch = gm.GeometryArray(
                [gm.box(0.0, 0.0, 1.0, 1.0, space=gm.Space(crs=crs))] * 15 + [polygon]
            )
            np.testing.assert_allclose(
                gm.area(batch, unit='meters'),
                [math.inf] * 15 + [expected],
                rtol=1e-14,
                atol=0,
            )


def test_minimum_clearance_meter_distance_survives_native_unit_overflow() -> None:
    line = gm.LineString([(-1e308, 0.0), (1e308, 0.0)], space=gm.Space(crs=FOOT_CRS))
    projected = gm.GeometryCollection([
        gm.Point(-1e308, 0.0, space=gm.Space(crs=FOOT_CRS)),
        gm.LineString(
            [(1e308, -1.7e308), (1e308, 1.7e308)], space=gm.Space(crs=FOOT_CRS)
        ),
    ])
    expected = 1e308 * (2400.0 / 3937.0)
    for shape in (line, projected):
        assert shape.minimum_clearance(unit='meters') == pytest.approx(
            expected, rel=1e-14
        )
        np.testing.assert_allclose(
            gm.GeometryArray([shape]).minimum_clearance(unit='meters'),
            [expected],
            rtol=1e-14,
            atol=0,
        )


def test_minimum_clearance_scales_below_native_subnormal_range() -> None:
    crs = '+proj=utm +zone=32 +datum=WGS84 +to_meter=1e200 +type=crs'
    shape = gm.GeometryCollection([
        gm.Point(0.5, 0.0, space=gm.Space(crs=crs)),
        gm.LineString([(0.0, 0.0), (1.0, math.ulp(0.0))], space=gm.Space(crs=crs)),
    ])
    expected = math.ulp(0.0) * 1e200 / 2.0
    assert shape.minimum_clearance(unit='meters') == pytest.approx(
        expected, rel=1e-14, abs=0
    )
    np.testing.assert_allclose(
        gm.GeometryArray([shape]).minimum_clearance(unit='meters'),
        [expected],
        rtol=1e-14,
        atol=0,
    )


def test_minimum_bounding_radius_scales_to_metres() -> None:
    """The same solved circle reports its radius in the selected units."""
    points = gm.MultiPoint([(0.0, 0.0), (1.0, 5.0)], space=gm.Space(crs=FOOT_CRS))
    native = points.minimum_bounding_circle().radius
    meters = points.minimum_bounding_circle(unit='meters').radius

    assert native == pytest.approx(math.sqrt(26.0) / 2.0, rel=1e-14)
    assert meters == pytest.approx(native * FOOT_UNIT_M, rel=1e-14)


@pytest.mark.parametrize('op', LOCAL_OPS)
def test_local_projection_metric_crs_free_rejects_unit_meters(op: str) -> None:
    """unit='meters' on a CRS-free local-projection op raises."""
    free_point = _free_point()
    free_line = _free_line()
    free_box = _free_box()
    free_mp = gm.MultiPoint([(0, 0), (10, 0), (10, 10), (0, 10), (3, 3)])
    callers: dict[str, Callable[[], Any]] = {
        'buffer': lambda: free_point.buffer(1.0, unit='meters'),
        'offset_curve': lambda: free_line.offset_curve(1.0, unit='meters'),
        'concave_hull': lambda: free_mp.concave_hull(
            length_threshold=1.0, unit='meters'
        ),
        'polylabel': lambda: free_box.polylabel(tolerance=0.1, unit='meters'),
        'maximum_inscribed_circle': lambda: free_box.maximum_inscribed_circle(
            tolerance=0.01, unit='meters'
        ).to_geometry(),
        'maximum_inscribed_circle.radius': lambda: (
            free_box.maximum_inscribed_circle(unit='meters').radius
        ),
        'minimum_bounding_circle': lambda: free_box.minimum_bounding_circle(
            unit='meters'
        ).to_geometry(),
        'minimum_bounding_circle.radius': lambda: (
            free_box.minimum_bounding_circle(unit='meters').radius
        ),
        'minimum_clearance': lambda: free_box.minimum_clearance(unit='meters'),
        'minimum_width': lambda: free_box.minimum_width(unit='meters'),
        'minimum_clearance_line': lambda: free_box.minimum_clearance_line(
            unit='meters'
        ),
    }
    with pytest.raises(gm.GeometryError, match="unit='meters' requires a CRS"):
        callers[op]()
