"""Raw CRS operations pair coordinate arrays in logical C order."""

from typing import Any, cast

import gometry as gm
import numpy as np
import pytest

_AFFINE = '+proj=affine +xoff=1 +yoff=2 +zoff=3'


def test_transform_broadcast_grid_and_reversed_crop() -> None:
    x, y = np.broadcast_arrays(
        np.array([-120.0, -117.0, -113.0, -110.0]),
        np.array([[30.0], [32.0], [35.0]]),
    )
    assert x.strides[0] == y.strides[1] == 0
    for region in (np.s_[:, :], np.s_[::-2, 1::2]):
        xx, yy = x[region], y[region]
        actual = gm.crs_transform(4326, 3857, xx, yy)
        flat = gm.crs_transform(4326, 3857, xx.ravel(), yy.ravel())
        for plane, expected in zip(actual, flat, strict=True):
            np.testing.assert_array_equal(
                plane, expected.reshape(xx.shape), strict=True
            )
            assert plane.flags.c_contiguous and plane.flags.writeable
            assert not np.shares_memory(plane, xx) and not np.shares_memory(plane, yy)


def test_apply_mixed_layouts_and_scalar_expansion() -> None:
    x = np.arange(12.0, dtype='>f4').reshape(3, 2, 2).T
    y = np.arange(24, dtype=np.int16).reshape(2, 2, 6)[..., ::-2]
    t = np.broadcast_to(np.array([2010.0, 2012.0, 2015.0]), x.shape)
    actual = gm.crs_apply(_AFFINE, x, y, np.array(7), t=t)
    expected = (x + 1, y + 2, np.full(x.shape, 10.0), t)
    for plane, values in zip(actual, expected, strict=True):
        np.testing.assert_array_equal(plane, values.astype(np.float64), strict=True)


def test_epoch_alone_can_establish_grid_shape() -> None:
    t = np.array([[2020.0], [2021.0]])
    x, y = gm.crs_transform(4326, 4326, 12.0, 45.0, t=t)
    np.testing.assert_array_equal(x, np.full(t.shape, 12.0), strict=True)
    np.testing.assert_array_equal(y, np.full(t.shape, 45.0), strict=True)
    _, _, times = gm.crs_apply(_AFFINE, 12.0, 45.0, t=t)
    np.testing.assert_array_equal(times, t, strict=True)


def test_only_scalars_expand_including_onto_empty_arrays() -> None:
    assert gm.crs_transform(4326, 4326, np.array(4), np.array(5.0)) == (4.0, 5.0)
    for shape in ((1,), (0,), (2, 0, 3)):
        for lane in gm.crs_apply(_AFFINE, np.zeros(shape), 2.0, 3.0, t=2020.0):
            assert lane.shape == shape
    with pytest.raises(gm.InvalidGeometryError, match='same length'):
        gm.crs_transform(4326, 4326, np.array([4.0]), np.zeros(2))


def test_no_implicit_axis_broadcast_or_flat_pairing() -> None:
    grid = np.zeros((2, 3))
    for other in (grid.T, grid.ravel(), grid[:, :1], [1.0] * grid.size):
        with pytest.raises(gm.InvalidGeometryError, match='same shape'):
            gm.crs_transform(4326, 4326, other, grid)
    with pytest.raises(gm.InvalidGeometryError, match='same shape'):
        gm.crs_apply(_AFFINE, grid, 0.0, t=grid.T)
    with pytest.raises(gm.InvalidGeometryError, match='same shape'):
        gm.crs_apply(_AFFINE, np.zeros((3, 0)), 0.0, np.zeros((0, 3)))


def test_invalid_coordinates_keep_flat_index_and_exception_class() -> None:
    grid = np.array([[1.0, 2.0, 3.0], [4.0, np.inf, np.nan]])[:, ::-1]
    for values, expected in ((grid, 3), (grid.ravel().tolist(), 3), (np.nan, 0)):
        with pytest.raises(gm.InvalidGeometryError, match='y must be finite') as exc:
            gm.crs_transform(4326, 3857, 0.0, values)
        assert exc.value.coordinate_index == expected
        assert exc.value.code == 'invalid_coordinate'


def test_grid_does_not_coerce_masked_or_complex_values() -> None:
    apply = cast('Any', gm.crs_apply)
    for bad in (np.zeros((1, 2), dtype=complex), np.array([[1, 2j]], dtype=object)):
        with pytest.raises(TypeError, match='complex'):
            apply(_AFFINE, 1.0, bad)
    with pytest.raises(TypeError, match='masked'):
        apply(_AFFINE, np.ma.array([[1.0, 2.0]], mask=[[False, True]]), 0.0)


def test_coordinate_provider_error_passes_through_unmodified() -> None:
    error = gm.InvalidGeometryError('provider rejected value')

    class Provider:
        def __float__(self) -> float:
            raise error

    with pytest.raises(gm.InvalidGeometryError) as exc:
        gm.crs_apply(_AFFINE, np.array([[Provider()]], dtype=object), 0.0)
    assert exc.value is error
    assert not vars(error)
