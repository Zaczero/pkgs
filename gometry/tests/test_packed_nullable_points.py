"""Columnar nullable point transforms and bounds."""

from __future__ import annotations

import gometry as gm
import numpy as np
import pytest


def _assert_point_rows(
    actual: gm.GeometryArray, expected: list[gm.Geometry | None]
) -> None:
    assert actual.is_missing.tolist() == [row is None for row in expected]
    for got, want in zip(actual, expected, strict=True):
        if want is None:
            assert got is None
            continue
        assert got is not None
        assert (got.x, got.y) == pytest.approx((want.x, want.y))
        if want.has_z:
            assert got.z == pytest.approx(want.z)
        if want.has_m:
            assert got.m == pytest.approx(want.m)


def test_sparse_nullable_points_to_space_and_bounds_match_dense_rows() -> None:
    count = 1_000
    dense = gm.points(
        [float(index) / 10.0 for index in range(count)],
        [40.0 + float(index) / 100.0 for index in range(count)],
        space=gm.Space(crs=4326),
    )
    nullable = gm.GeometryArray([
        None if index == 0 else row for index, row in enumerate(dense)
    ])

    projected = nullable.to_space(gm.Space(crs=3857, model='planar'))
    expected = [None, *dense[1:].to_space(gm.Space(crs=3857, model='planar'))]
    _assert_point_rows(projected, expected)
    expected_bounds = np.asarray([
        [np.nan] * 4 if row is None else row.bounds for row in expected
    ])
    np.testing.assert_allclose(
        np.asarray(projected.bounds),
        expected_bounds,
        equal_nan=True,
    )


@pytest.mark.parametrize('measured', [False, True])
@pytest.mark.parametrize('with_z', [False, True])
def test_nullable_point_to_space_preserves_zm_axes(
    measured: bool,
    with_z: bool,
) -> None:
    def point(x: float, y: float, value: float) -> gm.Geometry:
        return gm.Point(
            x,
            y,
            z=value if with_z else None,
            m=value + 10.0 if measured else None,
            space=gm.Space(crs=4326),
        )

    values = [point(-1.0, 2.0, 3.0), None, point(5.0, 6.0, 7.0)]
    actual = gm.GeometryArray(values).to_space(gm.Space(crs=3857, model='planar'))
    expected = [
        values[0].to_space(gm.Space(crs=3857, model='planar')),
        None,
        values[2].to_space(gm.Space(crs=3857, model='planar')),
    ]  # type: ignore[union-attr]
    _assert_point_rows(actual, expected)


def test_nullable_point_gather_preserves_reversed_and_duplicate_logical_order() -> None:
    source = gm.GeometryArray([
        gm.Point(0.0, 0.0, space=gm.Space(crs=4326)),
        None,
        gm.Point(2.0, 2.0, space=gm.Space(crs=4326)),
        gm.Point(4.0, 4.0, space=gm.Space(crs=4326)),
    ])
    rows = [3, 0, 1, 3, 2, 0]
    selected = source[rows]
    expected = [source[row] for row in rows]

    actual = selected.to_space(gm.Space(crs=3857, model='planar'))
    _assert_point_rows(
        actual,
        [
            None if row is None else row.to_space(gm.Space(crs=3857, model='planar'))
            for row in expected
        ],
    )
    np.testing.assert_array_equal(
        gm.equals_exact(selected, selected, 0.0),
        [True, True, False, True, True, True],
    )
    assert np.asarray(actual.bounds).shape == (len(rows), 4)
    assert np.isnan(np.asarray(actual.bounds)[2]).all()


def test_gathered_point_equality_accepts_requested_axes_absent_on_both() -> None:
    source = gm.points([1.0, 2.0, 3.0], [4.0, 5.0, 6.0])
    gathered = source[[2, 0, 2]]
    materialized = gm.points([3.0, 1.0, 3.0], [6.0, 4.0, 6.0])

    expected = [True, True, True]
    assert (
        gm.equals_exact(
            materialized, materialized, include_z=True, include_m=True
        ).tolist()
        == expected
    )
    assert (
        gm.equals_exact(gathered, materialized, include_z=True, include_m=True).tolist()
        == expected
    )


def test_packed_point_equality_aligns_optional_axes_in_windows_and_gathers() -> None:
    source = gm.points(
        [1.0, 2.0, 3.0, 4.0],
        [5.0, 6.0, 7.0, 8.0],
        z=[10.0, 20.0, 30.0, 40.0],
        m=[50.0, 60.0, 70.0, 80.0],
    )
    window = source[1:4]
    materialized = gm.points(
        [2.0, 3.0, 4.0],
        [6.0, 7.0, 8.0],
        z=[20.0, 31.0, 40.0],
        m=[60.0, 70.0, 81.0],
    )
    assert gm.equals_exact(
        window, materialized, include_z=True, include_m=True
    ).tolist() == [True, False, False]

    gathered = window[[2, 0, 2]]
    reordered = gm.points(
        [4.0, 2.0, 4.0],
        [8.0, 6.0, 8.0],
        z=[40.0, 20.0, 40.0],
        m=[81.0, 60.0, 80.0],
    )
    assert gm.equals_exact(
        gathered, reordered, include_z=True, include_m=True
    ).tolist() == [False, True, True]


def test_nullable_point_equality_keeps_missing_and_axis_mismatch_distinct() -> None:
    left = gm.points([1.0, 2.0, 3.0], [4.0, 5.0, 6.0], z=[7.0, 8.0, 9.0])
    right = gm.points([1.0, 2.0, 3.0], [4.0, 5.0, 6.0], z=[7.0, 8.0, 10.0])
    gathered = left._with_missing([False, True, False])[[2, 1, 0]]
    materialized = gm.GeometryArray([right[2], right[1], right[0]])

    assert gm.equals_exact(
        gathered, materialized, include_z=True, include_m=True
    ).tolist() == [False, False, True]
    xy = gm.points([3.0, 2.0, 1.0], [6.0, 5.0, 4.0])
    assert gm.equals_exact(gathered, xy, include_z=True, include_m=True).tolist() == [
        False,
        False,
        False,
    ]


def test_all_missing_compact_points_transform_to_typed_empty_payload() -> None:
    source = gm.GeometryArray([gm.Point(1.0, 2.0, space=gm.Space(crs=4326)), None])
    all_missing = source[[1, 1, 1]]

    assert all_missing.nbytes == 0
    projected = all_missing.to_space(gm.Space(crs=3857, model='planar'))
    assert projected.is_missing.tolist() == [True, True, True]
    assert projected.nbytes == 0
    assert np.asarray(projected.coords.x).size == 0
    assert np.isnan(np.asarray(projected.bounds)).all()


def test_geographic_nullable_point_bounds_keep_logical_rows() -> None:
    values = gm.GeometryArray([
        gm.Point(170.0, 10.0, space=gm.Space(crs='OGC:CRS84')),
        None,
        gm.Point(-3.0, 4.0, space=gm.Space(crs='OGC:CRS84')),
    ])

    np.testing.assert_allclose(
        np.asarray(values.bounds),
        [[170.0, 10.0, 170.0, 10.0], [np.nan] * 4, [-3.0, 4.0, -3.0, 4.0]],
        equal_nan=True,
    )
