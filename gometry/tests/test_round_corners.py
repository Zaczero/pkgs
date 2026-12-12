"""Bounded quadratic trims, source correspondence and vertex masks."""

from fractions import Fraction
from itertools import pairwise

import gometry as gm
import numpy as np
import pytest


def test_coarse_and_fine_chords_bound_both_paths() -> None:
    line = gm.LineString([(-4, 0), (0, 0), (0, 4)])
    coarse = line.round_corners(max_displacement=1, tolerance=100)
    # Dropping the midpoint would put the bend sqrt(2) from the chord.
    assert list(coarse.coords) == [(-4, 0), (-2, 0), (-0.5, 0.5), (0, 2), (0, 4)]
    fine = line.round_corners(1, tolerance=0.01)
    assert len(fine.coords) > len(coarse.coords)
    trim = list(fine.coords)[1:-1]
    steps = len(trim) - 1
    assert steps % 2 == 0
    for index, ((x, y), (x1, y1)) in enumerate(pairwise(trim)):
        t = (index + 0.5) / steps
        # Mid-chord is the maximum parameter-matched quadratic error.
        assert (
            np.hypot((x + x1) / 2 + 2 * (1 - t) ** 2, (y + y1) / 2 - 2 * t * t) <= 0.01
        )
    for index, (x, y) in enumerate(trim):
        t = index / steps
        # Each successive pair lies on a single source arm, so this also
        # bounds each intervening chord and arm by convexity.
        assert np.hypot(x - min(4 * t - 2, 0), y - max(4 * t - 2, 0)) <= 1


def test_near_reversal_and_large_origin_respect_the_stored_bound() -> None:
    origin = 2**40
    line = gm.LineString([(origin - 100, 0), (origin, 0), (origin - 100, 1)])
    limit = 0.125
    result = line.round_corners(limit, tolerance=1)
    assert len(result.coords) == 5
    x, y = result.coords[2]
    distance2 = (Fraction(x) - origin) ** 2 + Fraction(y) ** 2
    assert Fraction(0.1) ** 2 < distance2 <= Fraction(limit) ** 2
    # No representable horizontal trim that short: retaining the source is safe.
    assert line.round_corners(1e-10) == line


def test_short_connector_uses_each_half_once_and_preserves_anchors() -> None:
    line = gm.LineString([
        (-10, 0, 0, 0),
        (0, 0, 10, 20),
        (0, 2, 14, 40),
        (10, 2, 24, 60),
    ])
    rounded = line.round_corners(5, tolerance=10)
    assert list(rounded.coords) == [
        (-10, 0, 0, 0),
        (-1, 0, 9, 18),
        (-0.25, 0.25, 10, 20),
        (0, 1, 12, 30),
        (0.25, 1.75, 14, 40),
        (1, 2, 15, 42),
        (10, 2, 24, 60),
    ]
    mask = [False, True, False, False]
    pinned = line.round_corners(5, fixed_vertices=mask)
    assert pinned.coords[1] == line.coords[1]
    assert line.coords[2] not in pinned.coords
    assert (
        line.reverse().round_corners(5, fixed_vertices=mask[::-1]) == pinned.reverse()
    )


def test_repeated_records_straight_runs_and_reversal_are_preserved() -> None:
    line = gm.from_wkt('LINESTRING M (0 0 0, 1 0 1, 1 0 1, 1 0 2, 1 1 3, 1 2 4, 1 1 5)')
    assert line.round_corners(10, tolerance=0) == line


def test_seam_uses_both_mask_bits_or_distinct_terminal_ordinates() -> None:
    loop = gm.LineString([(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)])
    rounded = loop.round_corners(1)
    assert rounded.coords[0] == rounded.coords[-1] == (0.5, 0.5)
    assert loop.reverse().round_corners(1) == rounded.reverse()
    locked = [True, False, False, False, False]
    first = loop.round_corners(1, fixed_vertices=locked)
    assert first.coords[0] == first.coords[-1] == (0, 0)
    assert loop.round_corners(1, fixed_vertices=locked[::-1]) == first
    measured = gm.from_wkt('LINESTRING M (0 0 0, 4 0 4, 4 4 8, 0 4 12, 0 0 16)')
    result = measured.round_corners(1)
    assert result.coords[0] == (0, 0, 0)
    assert result.coords[-1] == (0, 0, 16)


def test_flat_vertices_follow_parts_and_logical_rows_not_storage() -> None:
    bend = gm.LineString([(0, 0), (4, 0), (4, 4)])
    roads = gm.MultiLineString([bend, gm.LineString(), bend])
    array = gm.GeometryArray([bend, gm.LineString(), None, roads])[::-1]
    # First logical part is pinned by a reverse-strided, noncanonical true byte.
    raw = np.zeros(len(array.coords), dtype=np.uint8)
    raw[-2] = 2
    out = array.round_corners([1, 10, 10, 0], fixed_vertices=raw.view(bool)[::-1])
    assert out[0].parts[0] == bend
    assert out[0].parts[1].is_empty
    assert out[0].parts[2] == bend.round_corners(1)
    assert out[1] is None
    assert out[2].is_empty
    assert out[3] == bend


def test_mask_includes_unchanged_members_and_polygon_closure() -> None:
    poly = gm.box(0, 0, 4, 4)
    group = gm.GeometryCollection([gm.Point(0, 0), poly])
    mask = [False] * len(group.coords)
    mask[-1] = True
    out = group.round_corners(1, fixed_vertices=mask)
    assert out.parts[0] == group.parts[0]
    assert out.parts[1] == poly.round_corners(1, fixed_vertices=mask[1:])
    assert out.coords[1] == out.coords[-1] == group.coords[1]


def test_planar_space_preserved_and_chart_rejected_even_for_no_op() -> None:
    line = gm.LineString([(0, 0), (2, 0), (2, 2)], space=gm.Space(crs=3857, epoch=2020))
    assert line.round_corners(1).space == line.space
    chart = gm.LineString(
        [(0, 0), (2, 0), (2, 2)], space=gm.Space(crs=4326, model='chart')
    )
    for value in (chart, gm.GeometryArray([chart])):
        with pytest.raises(gm.GeometryError, match='planar'):
            value.round_corners(0)


@pytest.mark.parametrize('bad', [-1, float('nan'), float('inf')])
def test_invalid_displacement_even_for_missing_rows(bad: float) -> None:
    line = gm.LineString([(0, 0), (2, 0), (2, 2)])
    with pytest.raises(gm.GeometryError, match='max_displacement'):
        line.round_corners(bad)
    with pytest.raises(gm.GeometryError, match='max_displacement'):
        gm.GeometryArray([line, None]).round_corners([1, bad])


def test_vertex_mask_never_broadcasts_or_selects_by_index() -> None:
    line = gm.LineString([(0, 0), (2, 0), (2, 2)])
    with pytest.raises(gm.GeometryError, match='fixed_vertices'):
        line.round_corners(1, fixed_vertices=[True])
    for invalid in (True, [0, 1, 0], np.array([0, 1, 0]), np.zeros((3, 1), dtype=bool)):
        with pytest.raises(TypeError):
            line.round_corners(1, fixed_vertices=invalid)
    with pytest.raises(gm.GeometryError, match='max_displacement'):
        gm.GeometryArray([line, None]).round_corners([1])


def test_rounded_seam_uses_active_position_not_zero_sign() -> None:
    square = gm.LineString([(-0.0, 0), (4, 0), (4, 4), (0, 4), (0, 0)])
    rounded = square.round_corners(1.0)
    assert rounded.coords[0] == rounded.coords[-1] == (0.5, 0.5)
    assert all(a != b for a, b in pairwise(rounded.coords))


def test_large_arms_do_not_inflate_sampling_or_shrink_short_trims() -> None:
    line = gm.LineString([(1e15, 0), (0, 0), (0, 1e15)])
    rounded = line.round_corners(1.0, tolerance=1.0)
    assert 0.99 < gm.distance(gm.Point(0, 0), rounded) <= 1.0
    # The unscaled second derivative overflows even though the required
    # chord count is only two.
    line = gm.LineString([(1e308, 0), (0, 0), (1e308, 1e308)])
    assert len(line.round_corners(1e308, tolerance=1e307).coords) == 5
