"""Maximum-inscribed-circle output containment and representation failures."""

import math
from fractions import Fraction

import gometry as gm
import pytest


def test_maximum_inscribed_circle_covers_axis_aligned_boxes_scalar_and_array() -> None:
    sources = [gm.box(0, 0, 2, 2), gm.box(0, 0, 4, 2)]
    outputs = [
        source.maximum_inscribed_circle(tolerance=1e-12).to_geometry()
        for source in sources
    ]
    assert [
        gm.covers(source, output)
        for source, output in zip(sources, outputs, strict=True)
    ] == [True, True]

    rows = gm.GeometryArray(sources)
    batch = rows.maximum_inscribed_circle(tolerance=1e-12).to_geometry()
    assert [
        gm.covers(source, output) for source, output in zip(rows, batch, strict=True)
    ] == [True, True]
    assert [
        gm.equals_exact(output, batch[index]) for index, output in enumerate(outputs)
    ] == [
        True,
        True,
    ]


def test_maximum_inscribed_radius_uses_the_stored_coordinate_clearance() -> None:
    square = gm.box(0.1, 0.1, 0.3, 0.3)
    center = square.polylabel(tolerance=1e-12)
    radius = square.maximum_inscribed_circle(tolerance=1e-12).radius
    assert radius == pytest.approx(0.1, abs=1e-12)
    assert radius <= gm.distance(center, square.boundary())
    assert gm.covers(
        square, square.maximum_inscribed_circle(tolerance=1e-12).to_geometry()
    )


def test_maximum_inscribed_circle_respects_an_enclosed_hole() -> None:
    source = gm.Polygon(
        [(0, 0), (10, 0), (10, 10), (0, 10)],
        holes=[[(4.5, 4.5), (5.5, 4.5), (5.5, 5.5), (4.5, 5.5)]],
    )
    circle = source.maximum_inscribed_circle(tolerance=1e-12).to_geometry()
    assert gm.covers(source, circle)
    assert not gm.covers(circle, gm.Point(5, 5))


def test_maximum_inscribed_circle_emits_boundary_point_for_degenerate_ring() -> None:
    source = gm.from_wkt('POLYGON ((0 0, 1 0, 0 0, 1 0, 0 0))')
    result = source.maximum_inscribed_circle(tolerance=1e-12).to_geometry()
    assert result.geometry_type == 'Point'
    assert gm.covers(source, result)


@pytest.mark.parametrize('model', ['planar', 'chart'])
@pytest.mark.parametrize('hole', ['left', 'right'])
def test_degenerate_circle_uses_model_selected_hole_side(model: str, hole: str) -> None:
    space = gm.Space(crs=4326, model=model)
    ring = [(-1, -1), (1, -1), (1, 2), (-1, 2), (-1, -1)]
    if hole == 'right':
        ring.reverse()
    source = gm.Polygon([(0, 0), (3, 1), (0, 0), (3, 1), (0, 0)], [ring], space=space)
    tail = model == 'planar' or hole == 'right'
    assert gm.covers(source, gm.Point(0, 0, space=space)) is not tail
    assert gm.covers(source, gm.Point(1.5, 0.5, space=space)) is tail

    circle = source.maximum_inscribed_circle()
    assert circle.radius == 0.0
    assert gm.covers(source, circle.center)
    assert Fraction(circle.center.x) == 3 * Fraction(circle.center.y)
    assert gm.equals(circle.center, circle.to_geometry())


@pytest.mark.parametrize(
    'left_height, left_cut', [(2, Fraction(1, 3)), (4, Fraction(1, 5))]
)
@pytest.mark.parametrize('with_cancelled', [False, True])
def test_chart_degenerate_circle_resolves_a_covered_non_node(
    with_cancelled: bool,
    left_height: int,
    left_cut: Fraction,
) -> None:
    space = gm.Space(crs=4326, model='chart')
    source = gm.from_wkt(
        'POLYGON ZM ((0 0 7 0, 1 0 7 10, 0 0 7 0, 1 0 7 10, 0 0 7 0),'
        f'(-1 -2 20 99, -1 {left_height} 20 99, 1 {left_height} 20 99, '
        '0 -1 20 99, -1 -2 20 99),'
        '(1 -1 30 99, 0 4 30 99, 2 4 30 99, 2 -1 30 99, 1 -1 30 99))',
        space=space,
    )
    if with_cancelled:
        cancelled = gm.from_wkt(
            'POLYGON ZM ((0 0 90 99, 1 0 90 99, 0 0 90 99,'
            '1 0 90 99, 0 0 90 99),'
            '(0 0 90 99, 1 0 90 99, 0 0 90 99,'
            '1 0 90 99, 0 0 90 99))',
            space=space,
        )
        source = gm.MultiPolygon([source, cancelled])

    assert gm.covers(source, gm.Point(0.5, 0, space=space))
    assert gm.covers(source, gm.Point(float(left_cut), 0, space=space)) is (
        Fraction(float(left_cut)) > left_cut
    )
    for x in (0, 1):
        assert not gm.covers(source, gm.Point(x, 0, space=space))
    circle = source.maximum_inscribed_circle()
    assert circle.radius == 0.0
    assert gm.covers(source, circle.center)
    assert left_cut <= Fraction(circle.center.x) <= Fraction(4, 5)
    assert circle.center.y == 0.0
    if with_cancelled:
        assert 7.0 < circle.center.z < 90.0
        assert not circle.center.has_m
    else:
        assert circle.center.z == 7.0
        assert circle.center.m == pytest.approx(10.0 * circle.center.x)


def test_chart_inscribed_center_solves_clipped_affine_lattice() -> None:
    space = gm.Space(crs=4326, model='chart')
    # The clockwise holes clip x = 3y at y = 50/97 and 52/97.
    # Rounding the midpoint or either endpoint on either axis and computing
    # the other axis misses all six times, though (51/32, 17/32) is covered.
    source = gm.Polygon(
        [(0, 0), (3, 1), (0, 0), (3, 1), (0, 0)],
        [
            [(-0.5, -85), (-0.5, 66), (4, -78), (4, -85), (-0.5, -85)],
            [(-0.5, 68), (-0.5, 85), (4, 85), (4, -76), (-0.5, 68)],
        ],
        space=space,
    )
    assert gm.covers(source, gm.Point(51 / 32, 17 / 32, space=space))
    circle = source.maximum_inscribed_circle()
    assert circle.radius == 0.0
    assert gm.covers(source, circle.center)
    y = Fraction(circle.center.y)
    assert Fraction(50, 97) < y < Fraction(52, 97)
    assert Fraction(circle.center.x) == 3 * y


def test_chart_inscribed_center_rejects_an_unrepresentable_affine_interval() -> None:
    space = gm.Space(crs=4326, model='chart')
    low = math.nextafter(0.75, math.inf)
    a, b = (low, 1.75), (1.75, low)
    source = gm.Polygon(
        [a, b, a, b, a],
        [
            [(0, 0), (0, 3), (1.125, 3), (1.125, 0), (0, 0)],
            [(1.375, 0), (1.375, 3), (3, 3), (3, 0), (1.375, 0)],
        ],
        space=space,
    )
    # Both axes stay in [1, 2), so two binary64 coordinates would sum to
    # a multiple of 2**-52, not the required 2.5 + 2**-53.
    assert not gm.covers(source, gm.Point(1.25, 1.25, space=space))
    with pytest.raises(OverflowError, match='maximum_inscribed_circle'):
        source.maximum_inscribed_circle()


def test_chart_degenerate_circle_keeps_incident_node_records() -> None:
    space = gm.Space(crs=4326, model='chart')
    line = gm.from_wkt(
        'POLYGON ZM ((0 0 7 0, 1 0 7 10, 0 0 7 0, 1 0 7 10, 0 0 7 0))',
        space=space,
    )
    cancelled = gm.from_wkt(
        'POLYGON ZM ((0 0 90 99, 1 0 90 99, 0 0 90 99,'
        '1 0 90 99, 0 0 90 99),'
        '(0 0 90 99, 1 0 90 99, 0 0 90 99,'
        '1 0 90 99, 0 0 90 99))',
        space=space,
    )
    source = gm.MultiPolygon([line, cancelled])

    circle = source.maximum_inscribed_circle()
    assert circle.radius == 0.0
    assert gm.covers(source, circle.center)
    assert 7.0 < circle.center.z < 90.0
    assert not circle.center.has_m


def test_chart_degenerate_circle_keeps_incident_collapsed_point_records() -> None:
    space = gm.Space(crs=4326, model='chart')
    point = gm.from_wkt(
        'POLYGON ZM ((0 0 7 5, 0 0 7 5, 0 0 7 5, 0 0 7 5))',
        space=space,
    )
    cancelled = gm.from_wkt(
        'POLYGON ZM ((0 0 90 99, 0 0 90 99, 0 0 90 99, 0 0 90 99),'
        '(0 0 90 99, 0 0 90 99, 0 0 90 99, 0 0 90 99))',
        space=space,
    )
    source = gm.MultiPolygon([point, cancelled])

    circle = source.maximum_inscribed_circle()
    assert circle.radius == 0.0
    assert gm.covers(source, circle.center)
    assert 7.0 < circle.center.z < 90.0
    assert not circle.center.has_m


def test_maximum_inscribed_circle_repairs_diamond_vertex_rounding() -> None:
    diamond = gm.Polygon([(0, 1), (-1, 0), (0, -1), (1, 0)])
    circle = diamond.maximum_inscribed_circle(tolerance=1e-12).to_geometry()
    assert gm.covers(diamond, circle)
    assert diamond.maximum_inscribed_circle(tolerance=1e-12).radius == pytest.approx(
        2**-0.5, abs=1e-12
    )


def test_maximum_inscribed_circle_repairs_rotated_vertex_rounding() -> None:
    rotated = gm.Polygon([
        (0.00000000000000008659560562354934, 1.4142135623730951),
        (-1.4142135623730951, 0.00000000000000017319121124709868),
        (-0.000000000000000259786816870648, -1.4142135623730951),
        (1.4142135623730951, -0.00000000000000034638242249419736),
    ])
    circle = rotated.maximum_inscribed_circle(tolerance=1e-12).to_geometry()
    assert gm.covers(rotated, circle)


def test_maximum_inscribed_radius_certifies_the_square_inradius() -> None:
    source = gm.box(0, 0, 4, 4)
    tolerance = 1e-12
    radius = Fraction(source.maximum_inscribed_circle(tolerance=tolerance).radius)
    error = Fraction(tolerance)
    assert Fraction(2) - error <= radius <= Fraction(2)


def test_maximum_inscribed_circle_keeps_a_deterministic_parallel_plateau_center() -> (
    None
):
    source = gm.box(0, 0, 8, 4)
    first = source.maximum_inscribed_circle(tolerance=1e-12)
    second = source.maximum_inscribed_circle(tolerance=1e-12)
    assert first.to_geometry().to_wkt() == second.to_geometry().to_wkt()
    assert first.radius == 2.0
    assert 2.0 <= first.center.x <= 6.0
    assert first.center.y == 2.0


def test_maximum_inscribed_radius_certifies_the_reflex_l_shape_analytically() -> None:
    source = gm.Polygon([(0, 0), (5, 0), (5, 2), (2, 2), (2, 5), (0, 5)])
    tolerance = 1e-9
    radius = Fraction(source.maximum_inscribed_circle(tolerance=tolerance).radius)
    error = Fraction(tolerance)
    # The two outer sides meet the reflex corner at 45 degrees:
    # r = 4 - 2 * sqrt(2). These squared inequalities
    # avoid importing a geometric oracle or rounding the irrational answer.
    assert (4 - radius) ** 2 >= 8
    assert (4 - radius - error) ** 2 <= 8
    assert gm.covers(
        source, source.maximum_inscribed_circle(tolerance=tolerance).to_geometry()
    )


def test_maximum_inscribed_circle_selects_a_deterministic_multipart_winner() -> None:
    source = gm.from_wkt(
        'MULTIPOLYGON (((0 0,4 0,4 4,0 4,0 0)),((10 0,14 0,14 4,10 4,10 0)))'
    )
    first = source.maximum_inscribed_circle(tolerance=1e-9)
    second = source.maximum_inscribed_circle(tolerance=1e-9)
    assert first.to_geometry().to_wkt() == second.to_geometry().to_wkt()
    assert gm.covers(source, first.center)
    assert first.radius <= 2.0


def test_maximum_inscribed_circle_handles_reciprocal_coordinate_scales() -> None:
    source = gm.box(-1e150, -1e-150, 1e150, 1e-150)
    tolerance = 1e-153
    radius = Fraction(source.maximum_inscribed_circle(tolerance=tolerance).radius)
    expected = Fraction(1e-150)
    error = Fraction(tolerance)
    assert expected - error <= radius <= expected
    assert gm.covers(
        source, source.maximum_inscribed_circle(tolerance=tolerance).to_geometry()
    )


def test_maximum_inscribed_radius_refines_a_tiny_reflex_corner() -> None:
    scale = 1e-300
    source = gm.Polygon([
        (0, 0),
        (5 * scale, 0),
        (5 * scale, 2 * scale),
        (2 * scale, 2 * scale),
        (2 * scale, 5 * scale),
        (0, 5 * scale),
    ])
    tolerance = 1e-303
    radius = Fraction(
        source.maximum_inscribed_circle(tolerance=tolerance).radius
    ) / Fraction(scale)
    error = Fraction(tolerance) / Fraction(scale)
    assert (4 - radius) ** 2 >= 8
    assert (4 - radius - error) ** 2 <= 8


def test_maximum_inscribed_circle_keeps_best_representable_translated_center() -> None:
    left = 1e300
    adjacent = math.nextafter(left, math.inf)
    source = gm.box(left, 1e-300, adjacent, 2e-300)
    # The exact continuous inradius is 5e-301, but neither representable
    # x-coordinate lies inside the box. The published optimum is zero.
    circle = source.maximum_inscribed_circle(tolerance=1e-301)
    assert circle.radius == 0.0
    point = circle.to_geometry()
    assert point.geometry_type == 'Point'
    assert gm.covers(source, point)

    wider = gm.box(left, 1e-300, math.nextafter(adjacent, math.inf), 2e-300)
    positive = wider.maximum_inscribed_circle(tolerance=1e-301)
    assert positive.center.x == adjacent
    assert 4e-301 <= positive.radius <= 5e-301
    assert gm.covers(wider, positive.center)


def test_maximum_inscribed_circle_radius_matches_the_emitted_polygon() -> None:
    source = gm.box(0, 0, 8, 4)
    circle = source.maximum_inscribed_circle(tolerance=1e-12).to_geometry()
    radius = source.maximum_inscribed_circle(tolerance=1e-12).radius
    count = len(circle.coords) - 1
    inferred = math.sqrt(2.0 * circle.area / (count * math.sin(2.0 * math.pi / count)))
    assert inferred == pytest.approx(radius, abs=1e-12)


def test_maximum_inscribed_circle_center_and_radius_describe_one_disk() -> None:
    source = gm.Polygon([(0, 0), (5, 0), (5, 2), (2, 2), (2, 5), (0, 5)])
    tolerance = 1e-12
    disk = source.maximum_inscribed_circle(tolerance=tolerance)
    center = disk.center
    radius = disk.radius

    assert gm.covers(source, center)
    assert gm.distance(center, source.boundary()) == pytest.approx(
        radius, abs=tolerance
    )


def test_maximum_inscribed_circle_omitted_and_explicit_tolerances_are_certified() -> (
    None
):
    source = gm.Polygon([(0, 0), (5, 0), (5, 2), (2, 2), (2, 5), (0, 5)])
    omitted = source.maximum_inscribed_circle().radius
    explicit = source.maximum_inscribed_circle(tolerance=1e-3).radius
    expected = 4.0 - 2.0 * math.sqrt(2.0)
    assert expected - 1e-3 <= explicit <= expected
    assert expected - 0.01 <= omitted <= expected


def test_maximum_inscribed_circle_realizes_at_large_coordinate_spacing() -> None:
    base = 2.0**60
    source = gm.Polygon([(base, base), (base + 2.0**20, base), (base, base + 2.0**12)])
    assert gm.covers(source, source.maximum_inscribed_circle().to_geometry())
