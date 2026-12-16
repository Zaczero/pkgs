"""Typed CRS causes and logical positions survive native transform boundaries."""

from __future__ import annotations

import math

import gometry as gm
import numpy as np
import pytest


@pytest.mark.parametrize('definition', ['EPSG:not-a-code', 'EPSG:999999', 'not-a-crs'])
def test_invalid_definition_is_not_a_transform_failure(definition: str) -> None:
    with pytest.raises(gm.CRSError) as exc:
        gm.CRS(definition)
    assert type(exc.value) is gm.CRSError
    assert exc.value.code == 'invalid_crs'


@pytest.mark.parametrize(
    ('latitude', 'code'),
    [(90.0, 'outside_projection_domain'), (91.0, 'invalid_coordinate')],
)
def test_source_latitude_and_projection_domain_are_distinct(
    latitude: float, code: str
) -> None:
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(4326, 3857, 0.0, latitude)
    assert exc.value.code == code
    assert exc.value.coordinate_index == 0
    assert exc.value.row is None
    assert (exc.value.source, exc.value.target) == ('EPSG:4326', 'EPSG:3857')


@pytest.mark.parametrize('target', [3857, 32660])
@pytest.mark.parametrize('force_over', [False, True])
def test_projection_failure_identifies_crs_pair(target: int, force_over: bool) -> None:
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(4326, target, [0.0, 0.0], [0.0, 91.0], force_over=force_over)
    assert exc.value.code == 'invalid_coordinate'
    assert exc.value.coordinate_index == 1
    assert (exc.value.source, exc.value.target) == ('EPSG:4326', f'EPSG:{target}')


@pytest.mark.parametrize(
    ('x', 'y', 'code'),
    [
        ([-90.0, 0.0], [0.0, 91.0], 'outside_projection_domain'),
        ([0.0, -90.0], [91.0, 0.0], 'invalid_coordinate'),
    ],
)
def test_first_failure_not_last_proj_errno(
    x: list[float], y: list[float], code: str
) -> None:
    # Native PROJ processes the whole batch. A later error must not supply
    # the code for the first failed coordinate, even with column-major storage.
    xs = np.asfortranarray([[177.0, x[0]], [x[1], 177.0]])
    ys = np.asfortranarray([[0.0, y[0]], [y[1], 0.0]])
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(4326, 32660, xs, ys, force_over=True)
    assert exc.value.code == code
    assert exc.value.coordinate_index == 1
    assert exc.value.row is None
    assert (exc.value.source, exc.value.target) == ('EPSG:4326', 'EPSG:32660')


def test_operation_definition_keeps_the_failing_coordinate() -> None:
    definition = '+proj=utm +zone=60 +ellps=WGS84'
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_apply(definition, [math.radians(177.0), math.radians(-90.0)], [0.0, 0.0])
    assert exc.value.code == 'outside_projection_domain'
    assert exc.value.coordinate_index == 1
    assert (exc.value.source, exc.value.target) == ('coordinates', definition)


def test_operation_selection_has_no_coordinate() -> None:
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(4326, 4267, 0.0, 0.0, accuracy=0.00001, allow_ballpark=False)
    assert exc.value.code == 'operation_unavailable'
    assert exc.value.coordinate_index is None


def test_only_best_reports_known_missing_grid() -> None:
    gm.crs_reset()
    with pytest.raises(gm.TransformError, match=r'us_noaa_conus[.]tif') as exc:
        gm.crs_transform(4267, 4326, -104.0, 40.0, only_best=True)
    assert exc.value.code == 'missing_grid'
    assert exc.value.coordinate_index == 0


@pytest.mark.parametrize('force_over', [False, True])
def test_geometry_array_row_is_not_a_raw_coordinate(force_over: bool) -> None:
    points = gm.points([177.0, -90.0], [0.0, 0.0], space=gm.Space(crs=4326))
    with pytest.raises(gm.TransformError) as exc:
        points.to_space(gm.Space(crs=32660, model='planar'), force_over=force_over)
    assert exc.value.code == 'outside_projection_domain'
    assert exc.value.row == 1
    assert exc.value.coordinate_index is None
