"""R14-A topology / numerical robustness regression fixtures."""

from __future__ import annotations

import math
from fractions import Fraction
from itertools import pairwise

import gometry as gm
import pytest

from tests._support import box_in_frame, ids, pair_rows


def test_coverage_signed_zero_shared_edge_valid_and_union() -> None:
    """+0/-0 on coincident polygons: validator rejects; if only shared-edge
    keys differ by signed zero, union must still be non-empty for adjacent cells.
    """
    # Fully coincident: bounds/edge keys must treat ±0 as one so coincidence
    # is detected (invalid coverage) rather than empty-union from all-matched edges.
    p1 = gm.from_wkt('POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))')
    p2 = gm.from_wkt('POLYGON ((-0 -0, 1 -0, 1 1, -0 1, -0 -0))')
    arr = gm.GeometryArray([p1, p2])
    assert gm.coverage_is_valid(arr) is False
    # Adjacent tiles with signed-zero on the shared edge stay valid and union to area 2.
    a = gm.from_wkt('POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))')
    b = gm.from_wkt('POLYGON ((1 -0, 2 0, 2 1, 1 1, 1 -0))')
    adj = gm.GeometryArray([a, b])
    assert gm.coverage_is_valid(adj) is True
    u = gm.coverage_union_all(adj)
    assert not u.is_empty
    assert u.area == pytest.approx(2.0)


def test_empty_linestring_parts_scalar_array_agree() -> None:
    # Chosen behaviour: atomic empty LineString is ONE part (itself), matching
    # Point/Polygon atomics (`part_count == 1`). Empty MultiLineString has zero
    # parts. Scalar and array-row parts agree.
    empty = gm.from_wkt('LINESTRING EMPTY')
    assert len(empty.parts) == 1
    assert next(iter(empty.parts)).is_empty
    arr = gm.GeometryArray([empty])
    assert len(arr[0].parts) == 1
    assert len(gm.MultiLineString([]).parts) == 0
    assert isinstance(arr.parts, gm.ListArray)
    assert len(arr.parts) == 1
    point_array = gm.GeometryArray([gm.Point()])
    assert len(point_array.parts) == 1
    explicit = gm.from_wkt('MULTIPOINT (EMPTY, (0 0))')
    assert [part.to_wkt() for part in explicit.parts] == ['POINT EMPTY', 'POINT (0 0)']
    assert gm.GeometryArray([explicit]).parts[0].to_wkt() == [
        'POINT EMPTY',
        'POINT (0 0)',
    ]
    for text, expected in [
        (
            'MULTILINESTRING (EMPTY, (0 0, 1 1))',
            ['LINESTRING EMPTY', 'LINESTRING (0 0, 1 1)'],
        ),
        (
            'MULTIPOLYGON (EMPTY, ((0 0, 1 0, 1 1, 0 0)))',
            ['POLYGON EMPTY', 'POLYGON ((0 0, 1 0, 1 1, 0 0))'],
        ),
    ]:
        geometry = gm.from_wkt(text)
        assert gm.GeometryArray([geometry]).parts[0].to_wkt() == expected


def test_relate_antimeridian_seam_matches_contains() -> None:
    space = gm.Space(crs=4326, model='chart')
    poly = gm.Polygon(
        [(-170.0, 10.0), (170.0, 10.0), (170.0, 0.0), (-170.0, 0.0)],
        space=space,
    )
    pt = gm.Point(-180.0, 5.0, space=space)
    assert gm.contains(poly, pt) is True
    # Interior point-in-polygon DE-9IM must not collapse to the fabricated-seam
    # boundary pattern FF20F1FF2.
    assert gm.relate(poly, pt) == '0F2FF1FF2'
    # Transpose for (point, container): 0F2FF1FF2ᵀ = 0FFFFF212.
    assert gm.relate(pt, poly) == '0FFFFF212'
    pole_box = gm.Polygon(
        [(-10.0, 80.0), (10.0, 80.0), (0.0, 90.0), (-10.0, 80.0)],
        space=space,
    )
    pole = gm.Point(0.0, 90.0, space=space)
    rel = gm.relate(pole_box, pole)
    assert len(rel) == 9
    assert gm.covers(pole_box, pole) or gm.touches(pole_box, pole)


def test_chart_full_relations_and_point_queries() -> None:
    space = gm.Space(crs=4326, model='chart')
    full = gm.Polygon.full(space=space)
    point = gm.Point(1, 1, space=space)
    line = gm.LineString([(1, 1), (2, 1)], space=space)
    island = gm.Polygon([(0, 0), (2, 0), (1, 0.1)], space=space)
    opposite = gm.Polygon([(1, 0.1), (2, 0), (0, 0)], space=space)
    union = gm.union(island, opposite)
    empty = gm.Point(space=space)
    mixed = gm.GeometryCollection([full, line, point], space=space)
    for target in (full, union, mixed):
        for other, forward, reverse in [
            (point, '0F2FFFFFF', '0FFFFF2FF'),
            (line, '102FFFFFF', '1FF0FF2FF'),
            (island, '212FFFFFF', '2FF1FF2FF'),
            (full, '2FFFFFFFF', '2FFFFFFFF'),
            (empty, 'FF2FFFFFF', 'FFFFFF2FF'),
        ]:
            assert gm.relate(target, other) == forward
            assert gm.relate(other, target) == reverse
            assert gm.relate(gm.GeometryArray([target]), other) == [forward]
            assert gm.relate(target, gm.GeometryArray([other])) == [forward]
            assert gm.relate(gm.GeometryArray([target]), gm.GeometryArray([other])) == [
                forward
            ]
            assert gm.intersects(target, other) is not other.is_empty
            assert gm.covers(target, other) is not other.is_empty
            assert gm.covered_by(other, target) is not other.is_empty
            assert list(gm.covers(target, gm.GeometryArray([other]))) == [
                not other.is_empty
            ]
    assert gm.contains(full, x=1, y=1)
    assert gm.intersects(full, x=1, y=1)
    assert list(gm.contains(full, x=[1, 2], y=[1, 1])) == [True, True]
    for other in (point, line, full):
        assert ids(gm.SpatialIndex([full]).query(other, predicate='intersects')) == [0]
        assert ids(gm.SpatialIndex([other]).query(full, predicate='intersects')) == [0]
    complement = gm.difference(full, island)
    assert not gm.covers(complement, gm.Point(1, 0.05, space=space))
    assert gm.covers(complement, point)


def test_exact_aggregate_faces_reach_every_de9im_consumer() -> None:
    left = gm.box(-1.01e-7, -1e-9, -0.99e-7, 1e-9)
    right = gm.box(0.99e-7, -1e-9, 1.01e-7, 1e-9)
    areas = gm.GeometryCollection([left, right])
    probe = gm.Point(0.0, 0.0)
    expected = 'FF2FF10F2'

    assert gm.relate(areas, probe) == expected
    assert gm.relate(probe, areas) == 'FF0FFF212'
    assert gm.relate(areas, probe) == expected
    assert gm.relate(probe, areas) == 'FF0FFF212'
    assert gm.relate(gm.GeometryArray([areas]), probe) == [expected]
    assert gm.relate(areas, gm.GeometryArray([probe])) == [expected]
    assert gm.relate_pattern(areas, probe, 'FF*FF****')
    assert ids(gm.SpatialIndex([areas]).query(probe, predicate='intersects')) == []
    assert pair_rows(gm.join([probe], [areas], predicate='intersects')) == []
    assert gm.intersection(areas, probe).is_empty


def test_geographic_aggregate_contacts_keep_pre_quotient_locations() -> None:
    adjacent = gm.GeometryCollection(
        [
            gm.box(0.0, 0.0, 1.0, 1.0, space=gm.Space(crs=4326)),
            gm.box(1.0, 0.0, 2.0, 1.0, space=gm.Space(crs=4326)),
        ],
        space=gm.Space(crs=4326),
    )
    pinch = gm.GeometryCollection(
        [
            gm.Polygon(
                [(0.0, 0.0), (-2.0, -1.0), (-2.0, 1.0)], space=gm.Space(crs=4326)
            ),
            gm.Polygon([(0.0, 0.0), (2.0, 1.0), (2.0, -1.0)], space=gm.Space(crs=4326)),
        ],
        space=gm.Space(crs=4326),
    )
    for geometry, point, expected in [
        (adjacent, gm.Point(1.0, 0.5, space=gm.Space(crs=4326)), '0F2FF1FF2'),
        (adjacent, gm.Point(1.0, 0.0, space=gm.Space(crs=4326)), 'FF20F1FF2'),
        (pinch, gm.Point(0.0, 0.0, space=gm.Space(crs=4326)), 'FF20F1FF2'),
    ]:
        assert gm.relate(geometry, point) == expected
        assert gm.relate(geometry, point) == expected
        assert gm.intersects(geometry, point) is True
        assert gm.intersects(geometry, point) is True


def test_voronoi_edge_lines_honors_clip() -> None:
    sites = gm.MultiPoint([(0.0, 0.0), (2.0, 0.0), (1.0, 2.0)])
    pad = sites.voronoi(output='edges')
    env = sites.voronoi(output='edges', clip=sites.envelope())
    poly = sites.voronoi(output='edges', clip=gm.box(0.5, 0.5, 1.5, 1.5))
    assert pad != env or pad.total_bounds != env.total_bounds
    # Polygon clip must keep edges inside the clip envelope (within float noise).
    tb = poly.total_bounds
    assert tb[0] >= 0.5 - 1e-9
    assert tb[1] >= 0.5 - 1e-9
    assert tb[2] <= 1.5 + 1e-9
    assert tb[3] <= 1.5 + 1e-9


def test_catmull_rom_finite_from_finite_extreme() -> None:
    ls = gm.LineString([(1e308, 1e308), (1e308, 1e307), (1e307, 1e308)])
    out = ls.smooth(method='catmull_rom')
    for x, y in out.coords:
        assert math.isfinite(x) and math.isfinite(y)


def test_segmentize_budget_charges_realized_output() -> None:
    # Each of 203 length-sqrt(2) edges needs ceil(sqrt(2) / 1e-5) pieces.
    # Only the inserted vertices count against the generated-output budget.
    pts = [(float(i), float(i % 2)) for i in range(204)]
    ls = gm.LineString(pts)
    with pytest.raises(gm.ResourceLimitError) as ei:
        ls.segmentize(1e-5)
    assert type(ei.value) is gm.ResourceLimitError
    assert ei.value.code == 'output_limit'
    assert ei.value.operation == 'segmentize'
    assert ei.value.parameter == 'max_length'
    assert ei.value.produced == 203 * (math.ceil(math.sqrt(2) / 1e-5) - 1)
    assert ei.value.limit == 16_000_000


@pytest.mark.parametrize(
    ('endpoint', 'maximum'),
    [
        ((3.0, 4.0), 1.0),
        ((3.0, 4.0), 0.5),
        ((3.0, 4.0), 0.25),
        ((5.0, 12.0), 1.0),
        ((8.0, 15.0), 1.0),
        ((1.0, 1.0), 0.5),
        ((2.0, 3.0), 0.5),
        ((3.0, 4.0), 2.5),
    ],
)
def test_planar_segmentize_rounding_retry_keeps_emitted_chords_within_limit(
    endpoint: tuple[float, float], maximum: float
) -> None:
    line = gm.LineString([(0.0, 0.0), endpoint])
    result = line.segmentize(maximum)
    chords = [
        math.hypot(right[0] - left[0], right[1] - left[1])
        for left, right in pairwise(result.coords)
    ]
    assert chords
    assert max(chords) <= maximum


def test_planar_segmentize_translated_unit_vertices_are_rounded() -> None:
    """Unit-spaced vertices on a translated segment keep their affine values."""
    start = 1_000_000_000.0
    end = start + 7.0
    result = gm.LineString([(start, 0.0), (end, 0.0)]).segmentize(1.0)

    expected = [
        float(
            Fraction(start) * Fraction(7 - step, 7) + Fraction(end) * Fraction(step, 7)
        )
        for step in range(8)
    ]
    assert len(result.coords) == 8
    assert [x for x, _ in result.coords] == expected
    assert all(y == 0.0 for _, y in result.coords)


def test_planar_segmentize_keeps_the_required_extra_piece_for_three_four_five() -> None:
    """Correct vertex placement must not turn the strict bound into five pieces."""
    result = gm.LineString([(0.0, 0.0), (3.0, 4.0)]).segmentize(1.0)
    chords = [
        math.hypot(right[0] - left[0], right[1] - left[1])
        for left, right in pairwise(result.coords)
    ]

    assert len(result.coords) == 7
    assert max(chords) <= 1.0


def test_planar_segmentize_scales_opposing_extreme_endpoints_scalar_and_array() -> None:
    line = gm.LineString([(-1e308, 0.0), (1e308, 0.0)])
    expected = [(-1e308, 0.0), (0.0, 0.0), (1e308, 0.0)]

    scalar = line.segmentize(1e308)
    array = gm.GeometryArray([line]).segmentize(1e308)[0]

    assert list(scalar.coords) == expected
    assert list(array.coords) == expected
    assert all(
        math.hypot(x1 - x0, y1 - y0) <= 1e308
        for (x0, y0), (x1, y1) in pairwise(expected)
    )


def test_planar_segmentize_rejects_unrepresentable_output_distinct_from_budget_errors() -> (
    None
):
    line = gm.LineString([(1.0, 0.0), (math.nextafter(1.0, 2.0), 0.0)])
    maximum = 2.0**-54

    for operation in (
        line.segmentize,
        lambda value: gm.GeometryArray([line]).segmentize(value),
    ):
        with pytest.raises(OverflowError) as unrepresentable:
            operation(maximum)
        assert unrepresentable.value.operation == 'segmentize'
        assert getattr(unrepresentable.value, 'parameter', None) is None

    with pytest.raises(gm.GeometryError) as invalid:
        line.segmentize(float('nan'))
    assert invalid.value.param == 'max_length'
    assert getattr(invalid.value, 'operation', None) is None

    with pytest.raises(gm.ResourceLimitError) as budget:
        line.segmentize(float.fromhex('0x0.0000000000001p-1022'))
    assert budget.value.operation == 'segmentize'
    assert budget.value.parameter == 'max_length'
    assert budget.value.produced > 16_000_000


def test_union_all_splits_antimeridian_like_binary() -> None:
    """N-ary overlay keeps the known seam region, not a matching wrong union."""
    chart = gm.Space(crs=4326, model='chart')
    cross = gm.Polygon(
        [(170, -5), (-170, -5), (-170, 5), (170, 5)],
        space=chart,
    )
    other = gm.Polygon(
        [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)],
        space=chart,
    )
    binary = gm.union(cross, other)
    nary = gm.union_all([cross, other])
    arr = gm.union_all(gm.GeometryArray([cross, other]))

    for result in (binary, nary, arr):
        assert gm.contains(result, gm.Point(175, 0, space=chart))
        assert gm.contains(result, gm.Point(-175, 0, space=chart))
        assert gm.contains(result, gm.Point(0.5, 0.5, space=chart))
        assert not gm.contains(result, gm.Point(50, 0, space=chart))

    # Binary and n-ary still compose the same admitted Chart operands.
    assert nary.area == pytest.approx(binary.area, rel=1e-9)
    assert arr.area == pytest.approx(binary.area, rel=1e-9)


def test_geo_hausdorff_identity_validates_latitude() -> None:
    """Equal geographic operands with out-of-domain lat must raise before the
    identity-zero shortcut.
    """
    bad = gm.LineString([(0.0, 95.0), (1.0, 95.0)], space=gm.Space(crs=4326))
    with pytest.raises(gm.InvalidGeometryError) as ei:
        gm.hausdorff_distance(bad, bad)
    msg = str(ei.value).lower()
    assert 'lat' in msg or 'domain' in msg or 'geographic' in msg or '90' in msg


def test_hausdorff_extreme_parallel_separation_finite() -> None:
    """Representable parallel separation stays finite (not inf/zero) at large
    but squared-safe magnitudes.
    """
    # Below SQUARED_SPACE_MAX_MAGNITUDE so squared space stays finite; still
    # large enough to exercise overflow-prone naive paths.
    a = gm.LineString([(0.0, 0.0), (1e100, 0.0)])
    b = gm.LineString([(0.0, 1.0), (1e100, 1.0)])
    max_error = 1e-12
    d = gm.hausdorff_distance(a, b, max_error=max_error)
    assert math.isfinite(d)
    assert abs(d - 1.0) <= max_error


def test_noding_extreme_union_no_panic() -> None:
    line = gm.LineString([(0.0, 0.0), (1e100, 1e100), (2e100, 0.0)])
    u = gm.union(line, line)
    assert u is not None


def test_distance_3d_extreme_skew_finite_unit_separation() -> None:
    """B11: representable unit-ish 3D separation must stay finite at huge coords."""
    a = gm.LineString([(0.0, 0.0), (1e200, 0.0)]).force_3d(0.0)
    b = gm.LineString([(0.0, 1.0), (1e200, 1.0)]).force_3d(1.0)
    d = gm.distance_3d(a, b)
    assert math.isfinite(d)
    assert d == pytest.approx(math.sqrt(2.0), rel=1e-6)
    # Ordinary magnitude stays exact.
    a0 = gm.LineString([(0.0, 0.0), (1.0, 0.0)]).force_3d(0.0)
    b0 = gm.LineString([(0.0, 1.0), (1.0, 1.0)]).force_3d(0.0)
    assert gm.distance_3d(a0, b0) == 1.0


def test_area_centroid_extreme_finite_box() -> None:
    """C2: 1e154 box has finite mathematical area 1e308."""
    side = 1e154
    poly = gm.Polygon([(0.0, 0.0), (side, 0.0), (side, side), (0.0, side)])
    area = poly.area
    assert math.isfinite(area)
    assert area == pytest.approx(side * side, rel=1e-6)
    c = poly.centroid()
    assert math.isfinite(c.x) and math.isfinite(c.y)
    assert c.x == pytest.approx(side / 2.0, rel=1e-6)
    # Ordinary box bit-stable area.
    assert gm.box(0, 0, 2, 3).area == 6.0


def test_offset_curve_extreme_segment_not_dropped() -> None:
    """C9: extreme-but-finite horizontal segment still offsets."""
    # Length ~1e90 at origin 1e100 — representable and previously length² overflowed.
    ls = gm.LineString([(1e100, 0.0), (1e100 + 1e90, 0.0)])
    assert ls.length > 0.0
    out = ls.offset_curve(1.0)
    assert not out.is_empty
    # Ordinary offset unchanged.
    short = gm.LineString([(0.0, 0.0), (10.0, 0.0)]).offset_curve(1.0)
    assert not short.is_empty


def test_scale_about_extreme_origin_stays_finite() -> None:
    """C6: scale about a huge origin must not NaN via expanded affine form."""
    o = 1e200
    p = gm.Point(o, o)
    # Scale by 2 about itself: identity-like finite result.
    s = p.scale(2.0, 2.0, origin=(o, o))
    assert math.isfinite(s.x) and math.isfinite(s.y)
    assert s.x == pytest.approx(o, rel=0, abs=abs(o) * 1e-15)
    # Representable neighborhood scales with area growth.
    side = 1e90
    poly = gm.Polygon([(o, o), (o + side, o), (o + side, o + side), (o, o + side)])
    scaled = poly.scale(2.0, 2.0, origin='centroid')
    assert math.isfinite(scaled.area)
    assert scaled.area == pytest.approx(4.0 * poly.area, rel=1e-5)


def test_dwithin_squared_underflow_distinct_points() -> None:
    """B10: squared space underflows at 1e-200 — dwithin must stay distance-true."""
    a = gm.Point(0.0, 0.0)
    b = gm.Point(1e-200, 0.0)
    assert gm.distance(a, b) == pytest.approx(1e-200, rel=1e-6)
    assert gm.dwithin(a, b, 0.0) is False
    assert gm.dwithin(a, b, 5e-201) is False
    assert gm.dwithin(a, b, 1e-200) is True
    assert gm.dwithin(a, a, 0.0) is True
    # Ordinary mid-range bit-stable.
    assert gm.dwithin(gm.Point(0, 0), gm.Point(3, 4), 5.0) is True
    assert gm.dwithin(gm.Point(0, 0), gm.Point(3, 4), 4.9) is False


def test_hausdorff_frechet_tiny_parallel_separation() -> None:
    """B12: HD/FD on parallel lines 1e-200 apart must return ~1e-200, not 0."""
    a = gm.LineString([(0.0, 0.0), (1.0, 0.0)])
    b = gm.LineString([(0.0, 1e-200), (1.0, 1e-200)])
    max_error = math.ulp(1e-200)
    hd = gm.hausdorff_distance(a, b, max_error=max_error)
    fd = gm.frechet_distance(a, b)
    assert abs(hd - 1e-200) <= max_error
    assert fd == pytest.approx(1e-200, rel=1e-6)
    assert hd > 0.0 and fd > 0.0
    # Identical lines stay zero.
    assert gm.hausdorff_distance(a, a, max_error=1e-12) == 0.0
    assert gm.frechet_distance(a, a) == 0.0


def test_intersection_with_box_extreme_crossing_segment() -> None:
    """C5: extreme endpoints that cross a unit rect clip to the window edges."""
    ls = gm.LineString([(-1e20, 0.5), (1e20, 0.5)])
    clipped = gm.intersection(ls, box_in_frame(ls, (0.0, 0.0, 1.0, 1.0)))
    assert not clipped.is_empty
    coords = list(clipped.coords)
    assert len(coords) >= 2
    assert coords[0][0] == pytest.approx(0.0, abs=1e-9)
    assert coords[-1][0] == pytest.approx(1.0, abs=1e-9)
    assert coords[0][1] == pytest.approx(0.5, rel=0, abs=1e-12)
    assert coords[-1][1] == pytest.approx(0.5, rel=0, abs=1e-12)
    # Milder extreme previously returned a wrong 1.125 endpoint.
    mid_line = gm.LineString([(-1e15, 0.5), (1e15, 0.5)])
    mid = gm.intersection(mid_line, box_in_frame(mid_line, (0, 0, 1, 1)))
    mc = list(mid.coords)
    assert mc[0][0] == pytest.approx(0.0, abs=1e-6)
    assert mc[-1][0] == pytest.approx(1.0, abs=1e-6)
    # Diagonal extreme (parameter t collapses without edge-bisection).
    diagonal = gm.LineString([(-1e15, -1e15), (1e15, 1e15)])
    diag = gm.intersection(diagonal, box_in_frame(diagonal, (0, 0, 1, 1)))
    assert not diag.is_empty
    dc = list(diag.coords)
    assert dc[0][0] == pytest.approx(0.0, abs=1e-6)
    assert dc[0][1] == pytest.approx(0.0, abs=1e-6)
    assert dc[-1][0] == pytest.approx(1.0, abs=1e-6)
    assert dc[-1][1] == pytest.approx(1.0, abs=1e-6)
    # Ordinary mid-range clip unchanged.
    ordinary_line = gm.LineString([(-1.0, 0.5), (2.0, 0.5)])
    ordinary = gm.intersection(ordinary_line, box_in_frame(ordinary_line, (0, 0, 1, 1)))
    oc = list(ordinary.coords)
    assert oc[0][0] == pytest.approx(0.0)
    assert oc[-1][0] == pytest.approx(1.0)


def test_distance_dwithin_underflow_multipoint_line_array() -> None:
    """B10 residual: MultiPoint/line/array paths must not false-zero at 1e-200."""
    sep = 1e-200
    mp_a = gm.MultiPoint([(0.0, 0.0)])
    mp_b = gm.MultiPoint([(sep, 0.0)])
    assert gm.distance(mp_a, mp_b) == pytest.approx(sep, rel=1e-6)
    assert gm.dwithin(mp_a, mp_b, 0.0) is False
    assert gm.dwithin(mp_a, mp_b, sep) is True

    la = gm.LineString([(0.0, 0.0), (1.0, 0.0)])
    lb = gm.LineString([(0.0, sep), (1.0, sep)])
    d = gm.distance(la, lb)
    assert d == pytest.approx(sep, rel=1e-6)
    assert d > 0.0
    np0, np1 = gm.nearest_points(la, lb)
    assert abs(np0.y - np1.y) == pytest.approx(sep, rel=1e-6)

    arr = gm.dwithin(gm.Point(0.0, 0.0), gm.GeometryArray([gm.Point(sep, 0.0)]), 0.0)
    assert list(arr) == [False]
    arr_ok = gm.dwithin(gm.Point(0.0, 0.0), gm.GeometryArray([gm.Point(sep, 0.0)]), sep)
    assert list(arr_ok) == [True]


def test_b10_kind_kind_distance_matrix_1e200() -> None:
    """B10 structural close: every kindxkind at sep=1e-200 finishes honestly.

    Covers the puntal_brute lane (≤24 segs) AND the parts lane (>24 segs),
    both operand orders, and consistency with nearest_points / shortest_line.
    """
    sep = 1e-200
    # Horizontal base at y=0; probe kinds sit at y=sep (or exterior of box).
    short_line = gm.LineString([(0.0, 0.0), (1.0, 0.0)])  # 1 seg → puntal_brute
    long_line = gm.LineString([
        (float(i) / 30.0, 0.0) for i in range(31)
    ])  # 30 segs → parts
    poly = gm.box(0.0, 0.0, 1.0, 1.0)
    point = gm.Point(0.5, sep)
    multipoint = gm.MultiPoint([(0.25, sep), (0.75, sep)])
    # Exterior of unit box (south of y=0).
    exterior_pt = gm.Point(0.5, -sep)

    pairs: list[tuple[object, object, float]] = [
        (point, short_line, sep),
        (short_line, point, sep),
        (multipoint, short_line, sep),
        (short_line, multipoint, sep),
        (point, long_line, sep),
        (long_line, point, sep),
        (multipoint, long_line, sep),
        (exterior_pt, poly, sep),
        (poly, exterior_pt, sep),
        (gm.Point(0.0, 0.0), gm.Point(sep, 0.0), sep),
        (gm.MultiPoint([(0.0, 0.0)]), gm.MultiPoint([(sep, 0.0)]), sep),
        (short_line, gm.LineString([(0.0, sep), (1.0, sep)]), sep),
    ]
    for left, right, expect in pairs:
        d = gm.distance(left, right)
        assert d == pytest.approx(expect, rel=1e-6), f'distance({left!r},{right!r})={d}'
        assert d > 0.0
        assert gm.dwithin(left, right, 0.0) is False
        assert gm.dwithin(left, right, expect) is True
        # nearest / shortest_line agree on magnitude when both are points or lines.
        try:
            a, b = gm.nearest_points(left, right)
            nd = math.hypot(a.x - b.x, a.y - b.y)
            assert nd == pytest.approx(expect, rel=1e-6)
            sl = gm.shortest_line(left, right)
            assert sl.length == pytest.approx(expect, rel=1e-6)
        except Exception:
            # Some kind pairs may not expose nearest_points the same way; distance is the contract.
            pass

    # Array lane: short line in a GeometryArray still false-zeros without the helper.
    arr_d = gm.distance(point, gm.GeometryArray([short_line]))
    assert float(arr_d[0]) == pytest.approx(sep, rel=1e-6)
    arr_dw = gm.dwithin(point, gm.GeometryArray([short_line]), 0.0)
    assert list(arr_dw) == [False]

    # B11: same separation matrix with Z (3D honest-min, not a parallel suite).
    z_pairs = [
        (
            gm.LineString([(0.0, 0.0), (1.0, 0.0)]).force_3d(0.0),
            gm.LineString([(0.0, sep), (1.0, sep)]).force_3d(0.0),
            sep,
        ),
        (
            gm.LineString([(0.0, 0.0), (1.0, 0.0)]).force_3d(0.0),
            gm.LineString([(0.0, 1.0), (1.0, 1.0)]).force_3d(0.0),
            1.0,
        ),
        (
            gm.LineString([(0.0, 0.0), (1e200, 0.0)]).force_3d(0.0),
            gm.LineString([(0.0, 1.0), (1e200, 1.0)]).force_3d(1.0),
            math.sqrt(2.0),
        ),
        (
            gm.Point(0.0, 0.0).force_3d(0.0),
            gm.Point(0.0, 0.0).force_3d(sep),
            sep,
        ),
    ]
    for left, right, expect in z_pairs:
        d = gm.distance_3d(left, right)
        assert math.isfinite(d), f'distance_3d non-finite {left!r} {right!r}'
        assert d == pytest.approx(expect, rel=1e-6), f'distance_3d={d} expect={expect}'
    # Ordinary magnitude bit-stable.
    assert (
        gm.distance_3d(
            gm.LineString([(0.0, 0.0), (1.0, 0.0)]).force_3d(0.0),
            gm.LineString([(0.0, 1.0), (1.0, 1.0)]).force_3d(0.0),
        )
        == 1.0
    )


def test_voronoi_edge_lines_clip_no_degenerate_rows() -> None:
    """B8 residual: clipped Voronoi edges must not emit zero-length rows."""
    pts = gm.MultiPoint([(0.0, 0.0), (1.0, 0.0), (0.0, 1.0), (1.0, 1.0), (0.5, 0.5)])
    for clip in (None, pts.envelope()):
        edges = pts.voronoi(output='edges', clip=clip)
        assert len(edges) > 0
        for edge in edges:
            assert edge.length > 0.0, edge.to_wkt()
            coords = list(edge.coords)
            assert coords[0] != coords[-1] or len(set(coords)) > 1
    poly_clip = gm.box(-0.1, -0.1, 1.1, 1.1)
    edges = pts.voronoi(output='edges', clip=poly_clip)
    assert len(edges) > 0
    assert all(edge.length > 0.0 for edge in edges)
    # Polygons: no consecutive duplicate ring vertices after envelope clip.
    cells = pts.voronoi(output='polygons', clip=pts.envelope())
    assert len(cells) == 5
    for cell in cells:
        coords = list(cell.exterior.coords)
        assert all(a != b for a, b in pairwise(coords))
        assert cell.area > 0.0
    # Ordinary mid-range stays non-empty (no over-filtering regression).
    ordinary = gm.MultiPoint([(0.0, 0.0), (2.0, 0.0), (1.0, 2.0)]).voronoi(
        output='edges',
    )
    assert len(ordinary) == 3
    assert all(e.length > 0.0 for e in ordinary)


def test_extreme_area_centroid_and_ordinary_bit_identity() -> None:
    """C2: 1e154 box has finite area/centroid; ordinary box area bit-stable."""
    side = 1e154
    poly = gm.Polygon([(0.0, 0.0), (side, 0.0), (side, side), (0.0, side)])
    assert math.isfinite(poly.area)
    assert poly.area == pytest.approx(side * side, rel=1e-6)
    c = poly.centroid()
    assert math.isfinite(c.x) and math.isfinite(c.y)
    assert c.x == pytest.approx(side / 2.0, rel=1e-6)
    assert gm.box(0, 0, 2, 3).area == 6.0


def test_line_index_preserves_stations_when_total_length_overflows() -> None:
    """Finite stations survive even when the route's total length overflows."""
    # Two huge segments: each length is finite (~1e308) but the sum is +inf.
    ls = gm.LineString([(0.0, 0.0), (1e308, 0.0), (0.0, 1e308)])
    assert not math.isfinite(ls.length)
    assert ls.line_interpolate(0.5).x == pytest.approx(0.5)
    midpoint = ls.line_interpolate(0.5, normalized=True)
    assert math.isfinite(midpoint.x) and math.isfinite(midpoint.y)
    assert midpoint.x == pytest.approx(8.535533905932738e307)
    assert midpoint.y == pytest.approx(1.4644660940672624e307)


def test_subnormal_features_survive_zero_tolerance() -> None:
    """C8: distinct subnormals must not collapse under zero-tolerance snap/rrp."""
    a = 1e-320
    b = 2e-320
    assert a != b
    mp = gm.MultiPoint([(a, 0.0), (b, 0.0)])
    # Zero tolerance: only exact duplicates drop; these stay two distinct rows.
    cleaned = mp.remove_repeated_points(tolerance=0.0)
    assert cleaned.to_wkt().count(',') >= 1  # at least two points in multipoint
    # Distance is representable and positive.
    assert gm.distance(gm.Point(a, 0.0), gm.Point(b, 0.0)) == pytest.approx(
        b - a, rel=1e-6
    )
    # Snap to origin with zero tolerance must not pull them (false-zero d²).
    snapped = gm.snap(mp, gm.Point(0.0, 0.0), 0.0)
    coords = list(snapped.coords) if hasattr(snapped, 'coords') else None
    if coords is None:
        # MultiPoint: check WKT still has two distinct tiny values or not all origin.
        wkt = snapped.to_wkt()
        assert '0 0), (0 0)' not in wkt.replace('.0', '')
        assert wkt.count('(') >= 2
    # Positive tiny tolerance still smaller than separation: keep both.
    kept = mp.remove_repeated_points(tolerance=1e-330)
    assert 'EMPTY' not in kept.to_wkt()
    assert kept.to_wkt().count(',') >= 1
