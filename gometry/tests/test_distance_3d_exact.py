"""Exact 3D segment-distance regressions."""

from __future__ import annotations

import math

import gometry as gm
import numpy as np
import pytest


def _line(
    a: tuple[float, float, float], b: tuple[float, float, float]
) -> gm.LineString:
    return gm.LineString([(a[0], a[1]), (b[0], b[1])], z=[a[2], b[2]])


def _point(value: tuple[float, float, float]) -> gm.Point:
    return gm.Point(value[0], value[1], z=value[2])


@pytest.mark.parametrize('span', [1e77, 1e150])
def test_segment_distance_rescues_dot_product_overflow(span: float) -> None:
    left = _line((-span, 0.0, 0.0), (span, 0.0, 0.0))
    right = _line((0.0, -span, 1.0), (0.0, span, 1.0))
    assert gm.distance_3d(left, right) == 1.0


def test_segment_distance_rescues_tiny_direction_endpoint_contact() -> None:
    tiny = 2.0**-538
    segment = _line((0.0, 0.0, 0.0), (tiny, 0.0, 0.0))
    assert gm.distance_3d(segment, _point((tiny, 0.0, 0.0))) == 0.0


@pytest.mark.parametrize('offset', [2.0**-28, 0.1])
def test_segment_distance_rescues_near_parallel_exact_contact(offset: float) -> None:
    left = _line((0.0, 0.0, 0.0), (1.0, 0.0, 0.0))
    right = _line((0.0, offset, 0.0), (1.0, -offset, 0.0))
    assert gm.distance_3d(left, right) == 0.0


def test_segment_distance_preserves_large_witness_residual() -> None:
    base = 2.0**53
    left = _line((base, base + 2.0, 0.0), (base - 2.0, base - 2.0, 0.0))
    right = _line((base + 4.0, base - 4.0, 0.0), (base - 4.0, base - 2.0, 0.0))
    assert gm.distance_3d(left, right) == pytest.approx(math.sqrt(4.0 / 17.0))


def test_segment_distance_preserves_reciprocal_axis_separation() -> None:
    left = _line((-1e200, 0.0, 0.0), (1e200, 0.0, 0.0))
    right = _line((0.0, -1e200, 1e-150), (0.0, 1e200, 1e-150))
    assert gm.distance_3d(left, right) == 1e-150


def test_segment_distance_handles_overflow_and_subnormal_rounding() -> None:
    maximum = float.fromhex('0x1.fffffffffffffp+1023')
    left = _line((-maximum, 0.0, 0.0), (maximum, 0.0, 0.0))
    crossing = _line((0.0, -maximum, 0.0), (0.0, maximum, 0.0))
    offset = _line((0.0, -maximum, 1.0), (0.0, maximum, 1.0))
    assert gm.distance_3d(left, crossing) == 0.0
    assert gm.distance_3d(left, offset) == 1.0

    minimum = math.ulp(0.0)
    assert (
        gm.distance_3d(_point((0.0, 0.0, 0.0)), _point((minimum, 0.0, 0.0))) == minimum
    )


def test_distance_3d_scales_extreme_source_separations() -> None:
    left = gm.Point(-1e308, 0.0, z=0.0, space=gm.Space(crs=2263))
    right = gm.Point(1e308, 0.0, z=0.0, space=gm.Space(crs=2263))
    expected = 1e308 * (2400.0 / 3937.0)
    assert gm.distance_3d(left, right, unit='meters') == pytest.approx(
        expected, rel=1e-14
    )
    np.testing.assert_allclose(
        gm.distance_3d(gm.GeometryArray([left]), right, unit='meters'),
        [expected],
        rtol=1e-14,
        atol=0,
    )

    crs = '+proj=utm +zone=32 +datum=WGS84 +to_meter=1e200 +type=crs'
    step = math.ulp(0.0)
    point = gm.Point(0.5, 0.0, z=0.0, space=gm.Space(crs=crs))
    line = gm.LineString(
        [(0.0, 0.0), (1.0, step)], z=[0.0, 0.0], space=gm.Space(crs=crs)
    )
    expected = step * 1e200 / 2.0
    assert gm.distance_3d(point, line, unit='meters') == pytest.approx(
        expected, rel=1e-14, abs=0
    )
    np.testing.assert_allclose(
        gm.distance_3d(gm.GeometryArray([point]), line, unit='meters'),
        [expected],
        rtol=1e-14,
        atol=0,
    )
    indexed = gm.MultiLineString(
        [
            line,
            *[
                gm.LineString(
                    [(2.0, 0.0), (3.0, 0.0)], z=[0.0, 0.0], space=gm.Space(crs=crs)
                )
                for _ in range(64)
            ],
        ],
        space=gm.Space(crs=crs),
    )
    assert gm.distance_3d(point, indexed, unit='meters') == pytest.approx(
        expected, rel=1e-14, abs=0
    )


def test_indexed_distance_preserves_subnormal_box_gap() -> None:
    gap = float.fromhex('0x1.8p-538')
    middle = float.fromhex('0x1.cp-538')
    probe = _point((0.0, middle * math.sqrt(2.0), 0.0))
    target_lines = [
        gm.LineString([(gap, -100.0, 0.0), (gap, 100.0, 0.0)]),
        *[gm.LineString([(1.0, -100.0, 0.0), (1.0, -100.0, 0.0)]) for _ in range(31)],
        gm.LineString([(-1.0, -1.0, 0.0), (1.0, 1.0, 0.0)]),
        *[gm.LineString([(1.0, 0.0, 0.0), (1.0, 0.0, 0.0)]) for _ in range(31)],
    ]
    assert gm.distance_3d(probe, gm.MultiLineString(target_lines)) == gap


def test_distance_3d_empty_operand_returns_infinity() -> None:
    assert (
        gm.distance_3d(gm.from_wkt('POINT EMPTY'), _point((0.0, 0.0, 0.0))) == math.inf
    )


def test_segment_distance_scalar_and_array_result_paths_match() -> None:
    left = _line((0.0, 0.0, 0.0), (10.0, 0.0, 0.0))
    right = _line((5.0, -5.0, 1.0), (5.0, 5.0, 1.0))
    values = gm.GeometryArray([left, right])
    target = _point((5.0, 0.0, 0.0))
    expected = [gm.distance_3d(value, target) for value in values]
    np.testing.assert_array_equal(gm.distance_3d(values, target), expected)


def test_array_distance_3d_rejects_missing_z_at_the_logical_row() -> None:
    values = gm.GeometryArray([
        _point((0.0, 0.0, 0.0)),
        None,
        gm.Point(1.0, 0.0),
    ])
    target = _point((0.0, 0.0, 1.0))

    with pytest.raises(gm.InvalidGeometryError, match='array element 2'):
        gm.distance_3d(values, target)


def test_array_distance_3d_keeps_missing_and_empty_sentinels() -> None:
    values = gm.GeometryArray([
        _point((0.0, 0.0, 0.0)),
        None,
        gm.from_wkt('POINT Z EMPTY'),
    ])
    target = _point((0.0, 0.0, 1.0))

    result = gm.distance_3d(values, target)
    assert result[0] == 1.0
    assert math.isnan(result[1])
    assert result[2] == math.inf


def test_segment_distance_handles_degenerate_parallel_and_outside_cases() -> None:
    assert gm.distance_3d(
        _line((0.0, 0.0, 0.0), (0.0, 0.0, 0.0)),
        _line((1.0, 2.0, 3.0), (1.0, 2.0, 3.0)),
    ) == pytest.approx(math.sqrt(14.0))
    assert (
        gm.distance_3d(
            _line((0.0, 0.0, 0.0), (10.0, 0.0, 0.0)),
            _line((5.0, 0.0, 0.0), (15.0, 0.0, 0.0)),
        )
        == 0.0
    )
    assert gm.distance_3d(
        _line((0.0, 0.0, 0.0), (1.0, 0.0, 0.0)),
        _line((2.0, 1.0, 0.0), (2.0, 2.0, 0.0)),
    ) == pytest.approx(math.sqrt(2.0))
