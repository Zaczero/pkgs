"""Binary metric admission keeps operand order and row sentinels stable."""

from __future__ import annotations

from typing import TYPE_CHECKING

import gometry as gm
import numpy as np
import pytest

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


def test_scalar_array_metric_directions_preserve_missing_and_empty_rows() -> None:
    scalar = gm.Point(0.0, 0.0)
    values = gm.GeometryArray([
        gm.Point(3.0, 0.0),
        None,
        gm.from_wkt('POINT EMPTY'),
    ])

    for operands in ((scalar, values), (values, scalar)):
        np.testing.assert_allclose(
            gm.distance(*operands),
            [3.0, np.nan, np.inf],
            equal_nan=True,
        )
        np.testing.assert_array_equal(
            gm.dwithin(*operands, 3.0),
            [True, False, False],
        )


def test_three_d_no_fast_scalar_array_lane_preserves_direction_and_missing() -> None:
    scalar = gm.Point(0.0, 0.0, z=0.0, space=gm.Space(crs=3857))
    values = gm.GeometryArray([
        gm.Point(0.0, 0.0, z=3.0, space=gm.Space(crs=3857)),
        None,
    ])

    for operands in ((scalar, values), (values, scalar)):
        np.testing.assert_allclose(
            gm.distance_3d(*operands),
            [3.0, np.nan],
            equal_nan=True,
        )


def test_similarity_and_shortest_line_normalize_nullable_iterable_operands() -> None:
    point = gm.Point(1.0, 1.0)
    reference = gm.Point(3.0, 1.0)
    line = gm.LineString([(0.0, 0.0), (2.0, 0.0)])

    def batches(values):
        return (
            lambda: values,
            lambda: iter(values),
            lambda: np.asarray(values, dtype=object),
        )

    for batch in batches([point, None]):
        for reverse in (False, True):
            left = (lambda: reference) if reverse else batch
            right = batch if reverse else (lambda: reference)
            result = gm.shortest_line(left(), right())
            assert result.to_wkt() == [
                'LINESTRING (3 1, 1 1)' if reverse else 'LINESTRING (1 1, 3 1)',
                None,
            ]
            np.testing.assert_allclose(
                gm.hausdorff_distance(left(), right()),
                [2.0, np.nan],
                equal_nan=True,
            )

    for batch in batches([line, None]):
        for reverse in (False, True):
            left = (lambda: line) if reverse else batch
            right = batch if reverse else (lambda: line)
            np.testing.assert_allclose(
                gm.frechet_distance(left(), right()),
                [0.0, np.nan],
                equal_nan=True,
            )


@pytest.mark.parametrize(
    'wkt',
    [
        'LINESTRING (0 0, 2 1)',
        'LINESTRING Z (0 0 3, 2 1 5)',
        'LINESTRING M (0 0 7, 2 1 9)',
        'LINESTRING ZM (0 0 3 7, 2 1 5 9)',
        'POLYGON ((0 0, 2 0, 2 2, 0 0))',
        'GEOMETRYCOLLECTION (POINT (0 0), LINESTRING (1 0, 2 1))',
    ],
)
def test_nullable_iterable_matches_native_array_with_leading_missing(wkt: str) -> None:
    values = [None, gm.from_wkt(wkt), None]
    reference = gm.Point(3.0, 4.0)
    array = gm.GeometryArray(values)

    np.testing.assert_allclose(
        gm.distance(iter(values), reference),
        gm.distance(array, reference),
        equal_nan=True,
    )
    assert (
        gm.shortest_line(iter(values), reference).to_wkt()
        == gm.shortest_line(array, reference).to_wkt()
    )


def test_nullable_iterable_all_missing_keeps_logical_rows() -> None:
    reference = gm.Point(3.0, 4.0)
    np.testing.assert_allclose(
        gm.distance(iter([None, None, None]), reference),
        [np.nan, np.nan, np.nan],
        equal_nan=True,
    )
    assert gm.shortest_line(iter([None, None, None]), reference).to_wkt() == [
        None,
        None,
        None,
    ]


def test_operand_admission_stops_at_first_decisive_row() -> None:
    a = gm.Point(0, 0, space=gm.Space(crs=4326))
    b = gm.Point(0, 0, space=gm.Space(crs=3857))

    def source() -> Iterator[gm.Point | None]:
        yield a
        yield None
        yield b
        raise AssertionError('read past a frame conflict')

    for operation in (gm.shortest_line, gm.distance, gm.intersects):
        with pytest.raises(gm.CRSMismatchError) as caught:
            operation(source(), a)
        assert caught.value.row == 2
        assert caught.value.__notes__ == ['while processing array element 2']
    with pytest.raises(gm.CRSMismatchError) as conflict:
        gm.shortest_line(a, [a, b, object()])
    assert conflict.value.row == 1
    with pytest.raises(
        TypeError, match='iterable rows must be Geometry or None'
    ) as wrong:
        gm.shortest_line(a, iter([a, object(), b]))
    assert wrong.value.__notes__ == ['while processing array element 1']


def test_operand_infers_the_curve_model_only_after_considering_all_rows() -> None:
    chart = gm.Space(crs=4326, model='chart')
    sphere = gm.Space(crs=4326, model='spherical')
    a = gm.Point(175, 0, space=chart)
    q = gm.Point(180, 0, space=sphere)
    line = gm.LineString([(170, 0), (-170, 0)], space=sphere)
    rows = [a, q, None, line]
    np.testing.assert_array_equal(
        gm.intersects(iter(rows), q), [False, True, False, True]
    )
    np.testing.assert_allclose(
        gm.distance(q, rows[::-1]), gm.distance(q, gm.GeometryArray(rows[::-1]))
    )
    with pytest.raises(gm.GeometryError, match='explicit common Space'):
        gm.intersects(iter([a, q]), q)

    failure = RuntimeError('source stopped before the resolving line')

    def interrupted() -> Iterator[gm.Point]:
        yield a
        yield q
        raise failure

    with pytest.raises(RuntimeError) as provider:
        gm.intersects(interrupted(), q)
    assert provider.value is failure


def test_empty_parts_operand_still_owns_its_space() -> None:
    space = gm.Space(crs=4326, model='spherical')
    empty = gm.MultiPoint(space=space).parts
    assert len(gm.intersects(empty, gm.Point(0, 0, space=space))) == 0
    with pytest.raises(gm.CRSMismatchError):
        gm.distance(gm.Point(0, 0), empty)


@pytest.mark.parametrize(
    'operation',
    [
        pytest.param(gm.hausdorff_distance, id='hausdorff'),
        pytest.param(gm.frechet_distance, id='frechet'),
        pytest.param(gm.shortest_line, id='shortest-line'),
    ],
)
def test_metric_batch_normalization_preserves_provider_iteration_errors(
    operation: Callable[..., object],
) -> None:
    failure = RuntimeError('row source unavailable')

    class FailingRows:
        def __iter__(self) -> Iterator[object]:
            raise failure

    line = gm.LineString([(0.0, 0.0), (2.0, 0.0)])
    with pytest.raises(RuntimeError) as exc_info:
        operation(FailingRows(), line)
    assert exc_info.value is failure


@pytest.mark.parametrize(
    'operation',
    [
        pytest.param(gm.hausdorff_distance, id='hausdorff'),
        pytest.param(gm.frechet_distance, id='frechet'),
        pytest.param(gm.shortest_line, id='shortest-line'),
    ],
)
def test_metric_batch_normalization_classifies_non_iterables(
    operation: Callable[..., object],
) -> None:
    line = gm.LineString([(0.0, 0.0), (2.0, 0.0)])

    with pytest.raises(TypeError):
        operation(object(), line)


def test_geographic_filled_metric_results_are_order_independent() -> None:
    polygon = gm.box(0.0, 0.0, 1.0, 1.0, space=gm.Space(crs=4326))
    point = gm.Point(0.5, 0.5, space=gm.Space(crs=4326))

    distances = [
        gm.distance(*operands) for operands in ((polygon, point), (point, polygon))
    ]
    within = [
        gm.dwithin(*operands, 0.0) for operands in ((polygon, point), (point, polygon))
    ]

    assert distances == [0.0, 0.0]
    assert within == [True, True]
