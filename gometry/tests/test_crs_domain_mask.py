"""Mask only projection-domain misses in independent coordinate samples."""

import math
from typing import Any, cast

import gometry as gm
import numpy as np
import pytest

_UTM = '+proj=utm +zone=60 +ellps=WGS84'


def test_scalar_domain_policy_is_opt_in() -> None:
    with pytest.raises(gm.TransformError):
        gm.crs_transform(4326, 3857, 0, 90, domain_errors='raise')
    x, y, valid = gm.crs_transform(4326, 3857, 0, 90, domain_errors='mask')
    assert valid is False
    assert math.isnan(x) and math.isnan(y)
    x, y, valid = gm.crs_transform(4326, 4326, 1, 2, t=2020, domain_errors='mask')
    assert (x, y) == (1, 2)
    assert valid is True
    with pytest.raises(gm.TransformError):
        gm.crs_transform(4326, 3857, 0, 90)


def test_mask_keeps_sample_positions_and_epoch_contracts() -> None:
    lon = np.asfortranarray([[177.0, -90.0, 178.0], [-90.0, 176.0, 177.0]])
    epochs = np.arange(2020.0, 2026.0).reshape(lon.shape)[:, ::-1]
    keep = lon != -90
    # The CRS pair consumes epochs. The literal operation also returns them.
    projected = gm.crs_transform(
        4326, 32660, lon, 0.0, 7.0, t=epochs, domain_errors='mask'
    )
    applied = gm.crs_apply(
        _UTM, np.radians(lon), 0.0, 7.0, t=epochs, domain_errors='mask'
    )
    east, north = gm.crs_transform(4326, 32660, lon[keep], 0.0)
    xyz = (east, north, np.full(keep.sum(), 7.0))
    for result, expected in ((projected, xyz), (applied, (*xyz, epochs[keep]))):
        *columns, valid = result
        np.testing.assert_array_equal(valid, keep, strict=True)
        for column, values in zip(columns, expected, strict=True):
            assert np.isnan(column[~keep]).all()
            np.testing.assert_allclose(column[keep], values, atol=1e-8)


def test_apply_scalar_and_empty_masks_without_height() -> None:
    x, y, t, valid = gm.crs_apply(
        _UTM, -math.pi / 2, 0.0, t=2020.0, domain_errors='mask'
    )
    assert valid is False
    assert all(map(math.isnan, (x, y, t)))
    empty = np.empty((2, 0, 3))
    _, _, valid_grid = gm.crs_transform(4326, 3857, empty, 0.0, domain_errors='mask')
    np.testing.assert_array_equal(
        valid_grid, np.empty(empty.shape, dtype=bool), strict=True
    )


@pytest.mark.parametrize('force_over', [False, True])
def test_domain_miss_does_not_hide_later_fatal_error(force_over: bool) -> None:
    lon = np.asfortranarray([[177.0, -90.0], [177.0, 177.0]])
    lat = np.asfortranarray([[0.0, 0.0], [91.0, 0.0]])
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(
            4326, 32660, lon, lat, force_over=force_over, domain_errors='mask'
        )
    assert exc.value.code == 'invalid_coordinate'
    assert exc.value.coordinate_index == 2


def test_literal_operation_keeps_fatal_index_after_domain_miss() -> None:
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_apply(
            _UTM,
            np.radians([-90.0, 177.0]),
            np.radians([0.0, 91.0]),
            domain_errors='mask',
        )
    assert exc.value.code == 'invalid_coordinate'
    assert exc.value.coordinate_index == 1


def test_mask_does_not_relax_configuration_validation() -> None:
    with pytest.raises(ValueError, match=r'raise.*mask'):
        cast('Any', gm.crs_transform)(4326, 4326, 0.0, 0.0, domain_errors='ignore')
    with pytest.raises(ValueError, match=r'raise.*mask'):
        cast('Any', gm.crs_apply)(_UTM, 0.0, 0.0, domain_errors='ignore')
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(
            4326,
            4267,
            0.0,
            0.0,
            accuracy=0.00001,
            allow_ballpark=False,
            domain_errors='mask',
        )
    assert exc.value.code == 'operation_unavailable'
    assert exc.value.coordinate_index is None


def test_missing_grid_still_raises_or_warns_once_per_batch() -> None:
    gm.crs_reset()
    lon = [-104.0, -100.0]
    lat = [40.0, 55.0]
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(4267, 4326, lon, lat, only_best=True, domain_errors='mask')
    assert exc.value.code == 'missing_grid'
    assert exc.value.coordinate_index == 0
    with pytest.warns(gm.AccuracyWarning) as seen:
        _, _, valid = gm.crs_transform(4267, 4326, lon, lat, domain_errors='mask')
    assert len(seen) == 1
    np.testing.assert_array_equal(valid, np.array([True, True]), strict=True)


def test_identity_validates_coordinates_even_with_mask() -> None:
    with pytest.raises(gm.InvalidGeometryError) as exc:
        gm.crs_transform(4326, 4326, 0.0, [0.0, 91.0], domain_errors='mask')
    assert exc.value.coordinate_index == 1
    assert exc.value.code == 'invalid_coordinate'


def test_literal_inverse_and_height_overflow() -> None:
    op = '+inv +proj=affine +xoff=1 +yoff=2'
    assert gm.crs_apply(op, 0.0, 0.0, domain_errors='mask') == (-1.0, -2.0, True)
    assert gm.crs_apply(op, 0.0, 0.0, direction='inverse') == (1.0, 2.0)
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_apply('+proj=affine +s33=2', 0.0, 0.0, 1e308, domain_errors='mask')
    assert exc.value.coordinate_index == 0
    assert exc.value.code != 'outside_projection_domain'


def test_domain_miss_cannot_hide_required_epoch() -> None:
    # The selected time-dependent transformation ends in a transverse
    # Mercator step. Its equatorial singularity is not an implicit epoch.
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(7912, 28355, 57.0, 0.0, domain_errors='mask')
    assert exc.value.code == 'missing_epoch'
    assert (
        gm.crs_transform(7912, 28355, 57.0, 0.0, t=2010.0, domain_errors='mask')[-1]
        is False
    )


def test_mask_does_not_consume_grid_warning_or_poison_cache() -> None:
    gm.crs_reset()
    with pytest.warns(gm.AccuracyWarning) as seen:
        *_, valid = gm.crs_transform(
            4267, 32613, [-15.0, -104.0], [0.0, 40.0], domain_errors='mask'
        )
    assert len(seen) == 1
    assert valid.tolist() == [False, True]
    with pytest.warns(gm.AccuracyWarning):
        gm.crs_transform(4267, 32613, -104.0, 40.0)


def test_only_best_distinguishes_unavailable_grid_from_invalid_sample() -> None:
    assert (
        gm.crs_transform(4267, 32660, -90.0, 0.0, only_best=True, domain_errors='mask')[
            -1
        ]
        is False
    )
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(
            4267,
            32660,
            177.0,
            91.0,
            force_over=True,
            only_best=True,
            domain_errors='mask',
        )
    assert exc.value.code == 'invalid_coordinate'
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(
            4267,
            32613,
            [-15.0, -104.0],
            [0.0, 40.0],
            only_best=True,
            domain_errors='mask',
        )
    assert exc.value.code == 'missing_grid'
    assert exc.value.coordinate_index == 1


@pytest.mark.parametrize(
    ('operation', 'code'),
    [
        ('+proj=hgridshift +grids=missing_test_grid.gsb', 'resource_unavailable'),
        ('+proj=not-a-projection', 'operation_unavailable'),
    ],
)
def test_literal_configuration_error_cannot_be_masked(
    operation: str, code: str
) -> None:
    with pytest.raises(gm.CRSError) as exc:
        gm.crs_apply(operation, 0.0, 0.0, domain_errors='mask')
    assert exc.value.code == code


def test_inverse_iteration_failure_is_not_a_maskable_domain_miss() -> None:
    # The in-core Lambert inverse cannot evaluate this finite magnitude.
    with pytest.raises(gm.TransformError) as exc:
        gm.crs_transform(
            2154, 4171, [0.0, 1.7e308], [0.0, 1.7e308], domain_errors='mask'
        )
    assert exc.value.coordinate_index == 1
    assert exc.value.code != 'outside_projection_domain'
