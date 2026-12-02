from __future__ import annotations

import math

import gometry as gm
import numpy as np
import pytest

from tests._support import ndarray_lane


def test_bounds_array_semantics() -> None:
    values = gm.GeometryArray([
        gm.Point(0.0, 0.0),
        gm.GeometryCollection([]),
        gm.box(2.0, 3.0, 4.0, 5.0),
    ]).bounds
    assert isinstance(values, np.ndarray)
    assert values.shape == (3, 4)
    assert values.dtype == np.float64
    assert values.flags.writeable is False
    np.testing.assert_allclose(
        values,
        [[0.0, 0.0, 0.0, 0.0], [np.nan, np.nan, np.nan, np.nan], [2.0, 3.0, 4.0, 5.0]],
        equal_nan=True,
    )
    np.testing.assert_allclose(
        values[::-1],
        [[2.0, 3.0, 4.0, 5.0], [np.nan, np.nan, np.nan, np.nan], [0.0, 0.0, 0.0, 0.0]],
        equal_nan=True,
    )


def test_geographic_point_bounds_follow_aliases_masks_and_retagged_caches() -> None:
    chart = gm.Space(crs=4326, model='chart')
    first = gm.Point(450.0, 3.0, space=chart)
    second = gm.Point(-270.0, 3.0, space=chart)
    assert first.bounds == (90.0, 3.0, 90.0, 3.0)
    assert second.bounds == (90.0, 3.0, 90.0, 3.0)
    rows = gm.GeometryArray([first, None, second], space=chart)
    expected = [
        [90.0, 3.0, 90.0, 3.0],
        [np.nan, np.nan, np.nan, np.nan],
        [90.0, 3.0, 90.0, 3.0],
    ]
    for selected in (rows, rows[[2, 1, 0]], rows[:2]):
        for _ in range(2):
            np.testing.assert_allclose(
                selected.bounds, expected[: len(selected)], equal_nan=True
            )
            assert selected.total_bounds == (90.0, 3.0, 90.0, 3.0)
    projected_planar = gm.Space(crs=3857, model='planar')
    retagged = rows.with_space(projected_planar, overwrite=True)
    np.testing.assert_allclose(
        retagged.bounds,
        [[450.0, 3.0, 450.0, 3.0], [np.nan] * 4, [-270.0, 3.0, -270.0, 3.0]],
        equal_nan=True,
    )
    assert retagged.total_bounds == (-270.0, 3.0, 450.0, 3.0)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_geographic_total_bounds_aggregate_points_before_choosing_a_hull(
    model: str,
) -> None:
    space = gm.Space(crs=4326, model=model)
    points = gm.MultiPoint([(0.0, 0.0), (120.0, 0.0), (-120.0, 0.0)], space=space)
    extra = gm.Point(180.0, 0.0, space=space)
    assert points.bounds == (-120.0, 0.0, 120.0, 0.0)
    rows = gm.GeometryArray([points, extra], space=space)
    # The largest gaps are (-120, 0) and (0, 120). Their complements
    # start at 0 and 120, so the canonical-start tie chooses the 240° arc from 0.
    assert rows.total_bounds == (0.0, 0.0, -120.0, 0.0)
    np.testing.assert_array_equal(
        rows.bounds, [[-120.0, 0.0, 120.0, 0.0], [-180.0, 0.0, -180.0, 0.0]]
    )
    assert rows.total_bounds == (0.0, 0.0, -120.0, 0.0)
    planar = gm.Space(crs=4326)
    assert gm.GeometryArray([
        gm.MultiPoint([(0, 0), (120, 0), (-120, 0)], space=planar),
        gm.Point(180, 0, space=planar),
    ]).total_bounds == (-120.0, 0.0, 180.0, 0.0)
    assert rows[[1, 0, 1]].total_bounds == (0.0, 0.0, -120.0, 0.0)


def test_invalid_noncrossing_geographic_total_bounds_preserves_raw_bounds() -> None:
    chart = gm.Space(crs=4326, model='chart')
    invalid = gm.LineString([(0.0, 100.0), (1.0, 100.0)], space=chart)
    expected = (0.0, 100.0, 1.0, 100.0)
    packed = gm.GeometryArray([invalid], space=chart)

    invalid_point = gm.Point(10.0, 100.0, space=chart)
    assert gm.GeometryArray([invalid_point], space=chart).total_bounds == (
        10.0,
        100.0,
        10.0,
        100.0,
    )
    assert packed.total_bounds == expected
    assert packed.total_bounds == expected
    assert packed[:1].total_bounds == expected
    assert packed[[0, 0]].total_bounds == expected

    cached = gm.GeometryArray([invalid], space=chart)
    np.testing.assert_array_equal(cached.bounds, [expected])
    assert cached.total_bounds == expected

    nullable = gm.GeometryArray([invalid, None], space=chart)
    assert nullable.total_bounds == expected

    invalid_alias = gm.LineString([(450.0, 100.0), (451.0, 100.0)], space=chart)
    assert gm.GeometryArray([invalid_alias], space=chart).total_bounds == (
        450.0,
        100.0,
        451.0,
        100.0,
    )

    mixed = gm.GeometryArray(
        [invalid, gm.Point(2.0, 3.0, space=chart)],
        space=chart,
    )
    assert mixed.total_bounds == (0.0, 3.0, 2.0, 100.0)

    selected_crossing = gm.LineString([(170.0, 100.0), (-170.0, 100.0)], space=chart)
    assert gm.GeometryArray([selected_crossing], space=chart).total_bounds is None
    assert (
        gm.GeometryArray(
            [selected_crossing, gm.Point(2.0, 3.0, space=chart)],
            space=chart,
        ).total_bounds
        is None
    )


@pytest.mark.parametrize(('crs', 'quarter'), [(4326, 90.0), (4807, 100.0)])
def test_spherical_bounds_include_interior_arc_extrema(
    crs: int, quarter: float
) -> None:
    sphere = gm.Space(crs=crs, model='spherical')
    angle = quarter / 2
    arc = gm.LineString([(-angle, angle), (angle, angle)], space=sphere)
    planar = gm.LineString([(-angle, angle), (angle, angle)], space=gm.Space(crs=crs))
    expected = (-angle, angle, angle, math.atan(math.sqrt(2)) * quarter / (math.pi / 2))
    assert planar.bounds == (-angle, angle, angle, angle)
    assert arc.bounds == pytest.approx(expected, abs=1e-10, rel=0)
    empty = gm.LineString([], space=sphere)
    packed = gm.GeometryArray([None, arc, empty], space=sphere)
    mixed = gm.GeometryArray(
        [None, arc, gm.Point(0, angle, space=sphere)], space=sphere
    )
    for rows in (packed, mixed):
        assert rows.bounds[1] == pytest.approx(expected, abs=1e-10, rel=0)
        assert not rows.bounds.flags.writeable
        assert rows.total_bounds == pytest.approx(expected, abs=1e-10, rel=0)
        selected = rows[[1, 0, 1]]
        np.testing.assert_allclose(
            selected.bounds, [expected, [np.nan] * 4, expected], atol=1e-10, rtol=0
        )
        assert selected.total_bounds == pytest.approx(expected, abs=1e-10, rel=0)
        assert selected.is_missing.tolist() == [False, True, False]
    assert packed[:1].total_bounds is None
    assert packed[2:].total_bounds is None
    assert np.isnan(packed.bounds[[0, 2]]).all()


def test_spherical_bounds_keep_seam_pole_and_selected_side() -> None:
    space = gm.Space(crs=4326, model='spherical')
    seam = gm.LineString([(170, 0), (-170, 0)], space=space)
    meridian = gm.LineString([(0, 80), (45, 90)], space=space)
    full = gm.Polygon.full(space=space)
    assert seam.bounds == (170.0, 0.0, -170.0, 0.0)
    assert meridian.bounds == (0.0, 80.0, 0.0, 90.0)
    pole = gm.Point(405, math.nextafter(90, math.inf), space=space)
    assert pole.bounds == (45.0, 90.0, 45.0, 90.0)
    assert full.bounds == (-180.0, -90.0, 180.0, 90.0)
    assert gm.GeometryArray([seam, full], space=space).total_bounds == full.bounds
    cap = gm.from_wkt(
        'POLYGON ((-135 80, -45 80, 45 80, 135 80, -135 80))',
        space=space,
        convention='left',
    )
    complement = gm.from_wkt(
        'POLYGON ((135 80, 45 80, -45 80, -135 80, 135 80))',
        space=space,
        convention='left',
    )
    assert cap.bounds == (-180.0, 80.0, 180.0, 90.0)
    west, south, east, north = complement.bounds
    assert (west, south, east) == (-180.0, -90.0, 180.0)
    assert north == pytest.approx(
        math.degrees(math.atan(math.tan(math.radians(80)) * math.sqrt(2))),
        abs=1e-10,
        rel=0,
    )


@pytest.mark.parametrize('coordinates', [[(0, 95), (1, 96)], [(0, 0), (180, 0)]])
def test_undefined_spherical_bounds_do_not_return_raw_extrema(coordinates) -> None:
    space = gm.Space(crs=4326, model='spherical')
    invalid = gm.LineString(coordinates, space=space)
    with pytest.raises(gm.GeometryError):
        _ = invalid.bounds
    for peer in (
        gm.LineString([(1, 0), (2, 0)], space=space),
        gm.Point(1, 0, space=space),
    ):
        rows = gm.GeometryArray([peer, None, invalid], space=space)[[1, 2, 0]]
        with pytest.raises(gm.GeometryError) as caught:
            _ = rows.bounds
        assert any('array element 1' in note for note in caught.value.__notes__)
        with pytest.raises(gm.GeometryError) as caught:
            _ = rows.total_bounds
        assert any('array element 1' in note for note in caught.value.__notes__)
        assert len(rows[1].coords) == 2
    full = gm.Polygon.full(space=space)
    rows = gm.GeometryArray([invalid, None, full], space=space)[[2, 1, 0]]
    assert rows[:2].total_bounds == full.bounds
    with pytest.raises(gm.GeometryError) as caught:
        _ = rows.total_bounds
    assert any('array element 2' in note for note in caught.value.__notes__)


def test_buffer_vectors_array_protocol_dtype_and_copy() -> None:
    points = gm.points([0.0, 1.0, 2.0], [0.0, 0.0, 0.0])
    floats = gm.distance(points, gm.Point(0, 0))
    bools = points.is_empty
    ids = gm.SpatialIndex(points).query(gm.box(-1, -1, 1.5, 1.5))
    keys = (points).spatial_key(curve='hilbert')
    assert ndarray_lane(np.asarray(floats, copy=False), np.float64) is floats
    assert ndarray_lane(np.asarray(bools, copy=False), np.bool_) is bools
    assert ndarray_lane(np.asarray(ids, copy=False), np.int64) is ids
    assert ndarray_lane(np.asarray(keys, copy=False), np.uint64) is keys
    copied = np.asarray(floats, dtype=np.float32, copy=True)
    assert copied.dtype == np.float32
    assert copied.flags.owndata
    with pytest.raises(ValueError, match='copy'):
        np.asarray(floats, dtype=np.float32, copy=False)
