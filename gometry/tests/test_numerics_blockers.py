"""R15-A numerics blockers: subnormal squared distances + tiny-ring topology.

Deterministic Fraction-referenced fixtures. No wall-clock assertions.
"""

from __future__ import annotations

import math
from fractions import Fraction

import gometry as gm
import numpy as np
import pytest

# Subnormal-square separations (exact f64 values used as Fraction numerators).
_SEP_EXACT_ZERO = 1.5e-162  # square fully underflows → pre-fix rescue path
_SEP_SUBNORMAL_SQ = 1.6e-162  # positive subnormal square (was +38.9% wrong)
_SEP_BOUNDARY_DW = 2.2e-162  # dwithin(1.6e-162) must be False
_DW_LIMIT = 1.6e-162


def _exact_sep(value: float) -> Fraction:
    return Fraction(value).limit_denominator()


def test_subnormal_distance_matches_exact_separation() -> None:
    """Squared norm is trustworthy only when normal (or exact-zero deltas)."""
    origin = gm.Point(0.0, 0.0)
    for sep in (_SEP_EXACT_ZERO, _SEP_SUBNORMAL_SQ, _SEP_BOUNDARY_DW, 1e-160, 3e-162):
        got = gm.distance(origin, gm.Point(sep, 0.0))
        exact = float(sep)
        assert got == exact, f'sep={sep}: got {got!r} != exact {exact!r}'
        # Relative error vs Fraction truth must be 0 at these dyadic inputs.
        rel = abs(Fraction(got) - Fraction(exact)) / Fraction(exact)
        assert rel == 0


def test_subnormal_dwithin_boolean_is_exact() -> None:
    """Dwithin must not accept a positive-subnormal square as a faithful norm."""
    origin = gm.Point(0.0, 0.0)
    cases = [
        (_SEP_EXACT_ZERO, True),
        (_SEP_SUBNORMAL_SQ, True),
        (_SEP_BOUNDARY_DW, False),
    ]
    for sep, expected in cases:
        got = gm.dwithin(origin, gm.Point(sep, 0.0), _DW_LIMIT)
        assert got is expected, f'sep={sep}: dwithin={got} expected={expected}'


def test_subnormal_distance_is_monotone_in_separation() -> None:
    """Answer must not get worse as the true separation grows (pre-fix did)."""
    origin = gm.Point(0.0, 0.0)
    seps = [1.5e-162, 1.6e-162, 1.8e-162, 2.0e-162, 2.2e-162]
    dists = [gm.distance(origin, gm.Point(s, 0.0)) for s in seps]
    for i in range(len(dists) - 1):
        assert dists[i] <= dists[i + 1], f'non-monotone: {dists}'
        assert dists[i] == seps[i]
    assert dists[-1] == seps[-1]


def test_subnormal_distance_and_dwithin_array_packed() -> None:
    """Array/packed lanes share the same squared-norm trust rule."""
    origins = gm.GeometryArray([
        gm.Point(0.0, 0.0),
        gm.Point(0.0, 0.0),
        gm.Point(0.0, 0.0),
    ])
    seps = [_SEP_EXACT_ZERO, _SEP_SUBNORMAL_SQ, _SEP_BOUNDARY_DW]
    others = gm.GeometryArray([gm.Point(s, 0.0) for s in seps])
    dists = gm.distance(origins, others)
    np.testing.assert_array_equal(dists, np.asarray(seps, dtype=np.float64))
    dw = gm.dwithin(origins, others, _DW_LIMIT)
    np.testing.assert_array_equal(dw, np.asarray([True, True, False]))
    # Packed homogeneous point columns (same path as GeometryArray of points).
    packed_a = gm.points([0.0, 0.0, 0.0], [0.0, 0.0, 0.0])
    packed_b = gm.points(seps, [0.0, 0.0, 0.0])
    np.testing.assert_array_equal(gm.distance(packed_a, packed_b), seps)
    np.testing.assert_array_equal(
        gm.dwithin(packed_a, packed_b, _DW_LIMIT), [True, True, False]
    )


def test_packed_dwithin_keeps_inclusive_boundary_distinct_from_intersects() -> None:
    """Packed point pairs compare the requested radius, including its boundary."""
    left = gm.points([0.0, 0.0], [0.0, 0.0])
    right = gm.points([3.0, 0.0], [4.0, 5.0])

    np.testing.assert_array_equal(gm.dwithin(left, right, 5.0), [True, True])
    np.testing.assert_array_equal(
        gm.dwithin(left, right, np.nextafter(5.0, 0.0)), [False, False]
    )
    np.testing.assert_array_equal(gm.dwithin(left, right, 0.0), [False, False])


def test_packed_dwithin_rescues_subnormal_limit_square() -> None:
    """A vector-sized tiny-radius batch must not compare quantized squares."""
    left = gm.points([0.0] * 8, [0.0] * 8)
    right = gm.points([2.2e-162] * 8, [0.0] * 8)

    np.testing.assert_array_equal(gm.dwithin(left, right, 1.6e-162), [False] * 8)


def test_ordinary_magnitude_distance_bit_identical_smoke() -> None:
    """Ordinary mid-range results stay on the normal-square fast path."""
    cases = [
        ((0.0, 0.0), (3.0, 4.0), 5.0),
        ((1.0, 2.0), (1.0, 2.0), 0.0),
        ((-1e6, 0.0), (1e6, 0.0), 2e6),
        ((0.0, 0.0), (1e-8, 0.0), 1e-8),
    ]
    for (ax, ay), (bx, by), expected in cases:
        got = gm.distance(gm.Point(ax, ay), gm.Point(bx, by))
        assert got == expected


def test_subnormal_hausdorff_matches_independent_separation_bound() -> None:
    """Hausdorff finishers inherit the shared squared-norm trust rule."""
    origin = gm.Point(0.0, 0.0)
    for sep in (_SEP_EXACT_ZERO, _SEP_SUBNORMAL_SQ, _SEP_BOUNDARY_DW):
        max_error = math.ulp(float(sep))
        got = gm.hausdorff_distance(origin, gm.Point(sep, 0.0), max_error=max_error)
        assert abs(got - float(sep)) <= max_error, f'scalar sep={sep}: {got!r}'
        # Parallel unit lines: continuous HD equals the offset.
        left = gm.LineString([(0.0, 0.0), (1.0, 0.0)])
        right = gm.LineString([(0.0, sep), (1.0, sep)])
        got_line = gm.hausdorff_distance(left, right, max_error=max_error)
        assert abs(got_line - float(sep)) <= max_error, (
            f'parallel sep={sep}: {got_line!r}'
        )


def test_subnormal_frechet_matches_exact_separation() -> None:
    """Frechet finishers inherit the shared squared-norm trust rule."""
    for sep in (_SEP_EXACT_ZERO, _SEP_SUBNORMAL_SQ, _SEP_BOUNDARY_DW):
        left = gm.LineString([(0.0, 0.0), (1.0, 0.0)])
        right = gm.LineString([(0.0, sep), (1.0, sep)])
        got = gm.frechet_distance(left, right)
        assert got == float(sep), f'sep={sep}: {got!r}'


def test_subnormal_minimum_clearance_matches_exact_separation() -> None:
    """Minimum clearance finisher inherits the shared squared-norm trust rule."""
    for sep in (_SEP_EXACT_ZERO, _SEP_SUBNORMAL_SQ, _SEP_BOUNDARY_DW):
        mp = gm.MultiPoint([(0.0, 0.0), (sep, 0.0)])
        got = mp.minimum_clearance()
        assert got == float(sep), f'sep={sep}: {got!r}'


def test_subnormal_metric_family_is_monotone() -> None:
    """Hausdorff / Frechet / clearance must not get worse as separation grows."""
    seps = [1.5e-162, 1.6e-162, 1.8e-162, 2.0e-162, 2.2e-162]
    haus = []
    frech = []
    clear = []
    for sep in seps:
        a = gm.Point(0.0, 0.0)
        b = gm.Point(sep, 0.0)
        haus.append(gm.hausdorff_distance(a, b, max_error=math.ulp(sep)))
        left = gm.LineString([(0.0, 0.0), (1.0, 0.0)])
        right = gm.LineString([(0.0, sep), (1.0, sep)])
        frech.append(gm.frechet_distance(left, right))
        clear.append(gm.MultiPoint([(0.0, 0.0), (sep, 0.0)]).minimum_clearance())
    for series, name in ((haus, 'hausdorff'), (frech, 'frechet'), (clear, 'clearance')):
        for i in range(len(series) - 1):
            assert series[i] <= series[i + 1], f'{name} non-monotone: {series}'
            assert series[i] == pytest.approx(
                seps[i], rel=0.0, abs=math.ulp(seps[i])
            ), f'{name} sep={seps[i]}: {series[i]!r}'
        assert series[-1] == pytest.approx(seps[-1], rel=0.0, abs=math.ulp(seps[-1]))


def test_tiny_ring_area_decision_keeps_nonzero_orientation() -> None:
    """1e-162 rings must not be classified as zero (topology deleted)."""
    s = 1e-162
    ring = gm.Polygon([(0.0, 0.0), (s, 0.0), (s, s), (0.0, s), (0.0, 0.0)])
    # Measurement may underflow to 0; the ring must still be valid topology
    # and produce non-empty constructive results.
    assert ring.is_valid is True
    triangles = list(ring.triangulate(method='earcut'))
    assert len(triangles) >= 1
    assert all(not t.is_empty for t in triangles)
    edges = gm.MultiLineString([
        [(0.0, 0.0), (s, 0.0)],
        [(s, 0.0), (s, s)],
        [(s, s), (0.0, s)],
        [(0.0, s), (0.0, 0.0)],
    ])
    polys = gm.polygonize_all(edges)
    assert len(polys) >= 1
    assert not polys[0].is_empty


def test_tiny_overlapping_rectangles_union_contains_intersection() -> None:
    """Union is a superset of intersection — empty-union + nonempty-inter is impossible."""
    s = 1e-162
    r1 = gm.Polygon([(0.0, 0.0), (s, 0.0), (s, s), (0.0, s), (0.0, 0.0)])
    r2 = gm.Polygon([
        (s / 2.0, s / 2.0),
        (s * 1.5, s / 2.0),
        (s * 1.5, s * 1.5),
        (s / 2.0, s * 1.5),
        (s / 2.0, s / 2.0),
    ])
    inter = gm.intersection(r1, r2)
    union = gm.union(r1, r2)
    assert not inter.is_empty
    assert not union.is_empty
    assert gm.covers(union, inter) is True


def test_mixed_axis_ring_orientation_is_nonzero() -> None:
    """Per-axis power-of-two scaling keeps 1e300 x 1e-300 rings decisive."""
    a, b = 1e300, 1e-300
    ring = gm.Polygon([(0.0, 0.0), (a, 0.0), (a, b), (0.0, b), (0.0, 0.0)])
    assert ring.is_valid is True
    # Exact area is a*b = 1.0 in f64; measurement must recover it.
    assert ring.area == pytest.approx(1.0, rel=0, abs=0.0)
    assert float(Fraction(a) * Fraction(b)) == pytest.approx(
        ring.area, rel=0, abs=1e-15
    )
    assert ring.area > 0.0
    # A zero-area classification would make both paths empty/invalid under overlay.
    assert not gm.intersection(ring, ring).is_empty


@pytest.mark.parametrize(
    ('probe', 'vertices'),
    # Projected West Oakland and Monaco streets, © OpenStreetMap contributors.
    # The nearest segment in the latter ends at the final vertex.
    [
        (
            gm.Point(561438.3372648609, 4184872.224380101),
            [
                (561547.7258874377, 4184917.924055034),
                (561494.2321309857, 4184832.8196322084),
            ],
        ),
        (
            gm.Point(372936.10589317576, 4843274.701359608),
            [
                (372725.60156501085, 4843353.941932401),
                (372728.6633950765, 4843352.694713604),
                (372739.4947846544, 4843348.2328272695),
                (372751.9409225708, 4843343.529068691),
                (372816.2333219446, 4843321.649023862),
                (372876.4202308072, 4843307.958472962),
                (372902.54569202836, 4843304.0610355865),
                (372932.0722558293, 4843301.921057485),
                (372960.06752140576, 4843301.443601777),
            ],
        ),
    ],
    ids=['single-segment', 'full-facet'],
)
def test_reciprocal_streets_remain_tied(
    probe: gm.Point, vertices: list[tuple[float, float]]
) -> None:
    line = gm.LineString(vertices)
    reverse = line.reverse()
    probes = gm.GeometryArray([probe, probe])
    roads = gm.GeometryArray([line, reverse])
    distance = gm.distance(probe, gm.LineString(vertices[-2:]))
    assert gm.distance(reverse, probe) == distance
    assert gm.distance(probe, line) == distance
    np.testing.assert_array_equal(gm.distance(probes, roads), [distance, distance])
    np.testing.assert_array_equal(gm.distance(probes, line), [distance, distance])
    np.testing.assert_array_equal(gm.dwithin(probes, line, distance), [True, True])
    index = gm.SpatialIndex(roads)
    assert index.nearest(probe, ties=True).tolist() == [0, 1]
    assert index.nearest(probes, ties=True, max_distance=distance).to_list() == [
        [0, 1],
        [0, 1],
    ]


def test_planar_dwithin_includes_returned_distance_without_widening() -> None:
    # Squaring sqrt(13) rounds below 13. The same issue affects the bounds
    # check, the SIMD point comparison and the final segment comparison.
    probe = gm.Point(0, 0)
    site = gm.Point(2, 3)
    line = gm.LineString([(2, 3), (4, 5)])
    index = gm.SpatialIndex([site, line])
    radius = gm.distance(probe, line)
    assert radius == gm.distance(probe, site) == math.sqrt(13)
    for limit, expected in [(radius, True), (math.nextafter(radius, 0), False)]:
        assert gm.dwithin(probe, site, limit) is expected
        assert gm.dwithin(probe, line, limit) is expected
        np.testing.assert_array_equal(
            gm.dwithin([probe] * 8, [site] * 8, limit), [expected] * 8
        )
        assert index.query(probe, predicate='dwithin', distance=limit).tolist() == (
            [0, 1] if expected else []
        )


def test_planar_meter_threshold_uses_the_published_scale() -> None:
    # The inverse conversion rounds down at the first distance and up at
    # the predecessor of the second, both measured in international feet.
    space = gm.Space(crs=2222)
    origin = gm.Point(0, 0, space=space)
    for feet in (27.146956889802745, 68.29270837803675):
        site = gm.Point(feet, 0, space=space)
        radius = gm.distance(origin, site, unit='meters')
        previous = math.nextafter(radius, 0)
        assert gm.dwithin(origin, site, radius, unit='meters')
        assert not gm.dwithin(origin, site, previous, unit='meters')
        np.testing.assert_array_equal(
            gm.dwithin([origin, origin], site, [previous, radius], unit='meters'),
            [False, True],
        )
        assert gm.SpatialIndex([site]).query(
            origin, predicate='dwithin', distance=radius, unit='meters'
        ).tolist() == [0]


def test_index_keeps_rounded_gaps_across_cancellation() -> None:
    line = gm.LineString([(-1, 0), (-1, 1)])
    site = gm.Point(2.0**-54, 0)
    radius = gm.distance(line, site)
    assert gm.dwithin(line, site, radius)
    assert gm.SpatialIndex([site]).query(
        line, predicate='dwithin', distance=radius
    ).tolist() == [0]
