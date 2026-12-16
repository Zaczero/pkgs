"""Inverse projections partition the original path before drawing its image."""

import math
from typing import Literal

import gometry as gm
import pytest


@pytest.mark.parametrize('model', ['chart', 'planar'])
def test_continental_laea_grid_includes_northern_edge_extremum(model: str) -> None:
    # CORINE Land Cover 100 m grid. Both northern corners lie below 60°,
    # but the top edge reaches 72.6644° at the central meridian.
    grid = gm.box(900_000, 900_000, 7_400_000, 5_500_000, space=gm.Space(crs=3035))
    drawing = grid.to_space(
        gm.Space(crs=4326, model=model), tolerance=20, unit='meters'
    )
    assert drawing.is_valid
    assert drawing.bounds[3] == pytest.approx(72.6644100546, abs=0.00018)


@pytest.mark.parametrize('only_best', [None, True])
def test_utm_tile_cut_on_original_diagonal(only_best: bool | None) -> None:
    # Sentinel-2 60HYC, native pixel corners. Inverting the date line on
    # the diagonal gives M=56.6914; cutting its geographic chord gives 56.96.
    source = gm.Space(crs=32760)
    diagonal = gm.LineString(
        [(699960, 5690200, 0, 0), (809760, 5800000, 20, 100)], space=source
    )
    row = gm.GeometryCollection([gm.from_wkt('POINT ZM EMPTY', space=source), diagonal])
    empty, result = row.to_space(
        gm.Space(crs=4326), tolerance=50000, only_best=only_best
    ).parts
    assert empty.is_empty
    assert isinstance(result, gm.MultiLineString)
    east, west = result.parts
    cut = east.coords[-1]
    assert cut == pytest.approx(
        (180, -38.337771587, 11.338285271, 56.691426356), abs=1e-8
    )
    assert west.coords[0] == (-180, *cut[1:])


@pytest.mark.parametrize('only_best', [None, True])
@pytest.mark.parametrize('reverse', [False, True])
def test_transverse_meridian_twice_inside_first_quarter(
    only_best: bool | None, reverse: bool
) -> None:
    # A straight segment 50 m inside the tangent to the 180° meridian at
    # 30° N. Endpoints and all three quarter probes lie on the same bank.
    source = gm.Space(crs=32660)
    target = gm.Space(crs=4326)
    rows = [
        (792635.1736220466, 3197575.9043847634, 0, 0),
        (766431.0105374034, 4197575.904384764, 20, 100),
    ]
    if reverse:
        rows.reverse()
    line = gm.LineString(rows, space=source)
    xy = gm.LineString([p[:2] for p in rows], space=source)
    for tolerance in (50000, 100):
        result = line.to_space(target, tolerance=tolerance, only_best=only_best)
        plain = xy.to_space(target, tolerance=tolerance, only_best=only_best)
        assert list(result.coords.select('XY')) == list(plain.coords)
        assert isinstance(result, gm.MultiLineString)
        start, middle, end = result.parts
        assert any(179 < p[0] < 180 for p in middle.coords)
        assert start.coords[-1] == (-180, *middle.coords[0][1:])
        assert end.coords[0] == (-180, *middle.coords[-1][1:])
        # Stations independently inverted on the unrolled UTM meridian.
        first, last = middle.coords[0], middle.coords[-1]
        if reverse:
            first, last = last, first
        assert first == pytest.approx(
            (180, 28.934849767, 0.137962504, 0.689812521), abs=2e-8
        )
        assert last == pytest.approx(
            (180, 31.068890933, 4.870611786, 24.353058931), abs=2e-8
        )
    outside = gm.LineString([(x + 100, y) for x, y, _, _ in rows], space=source)
    clear = outside.to_space(target, tolerance=50000, only_best=only_best)
    assert isinstance(clear, gm.LineString)
    assert all(-180 < p[0] < -179 for p in clear.coords)


@pytest.mark.parametrize('code', [3857, 3832])
@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_full_width_mercator_band(
    code: int, model: Literal['planar', 'chart', 'spherical']
) -> None:
    half = math.pi * 6378137
    band = gm.box(-half, -1e6, half, 1e6, space=gm.Space(crs=code))
    target = gm.Space(crs=4326, model=model)
    result = band.to_space(target, tolerance=50000)
    assert result.is_valid
    for longitude in (-179, -30, 0, 179):
        assert gm.covers(result, gm.Point(longitude, 0, space=target))
        for latitude in (-12, 12):
            assert not gm.covers(result, gm.Point(longitude, latitude, space=target))


@pytest.mark.parametrize('force_over', [False, True])
def test_polar_cap_uses_operation_cut(force_over: bool) -> None:
    source = gm.Space(crs=3413)
    cap = gm.box(-500000, -500000, 500000, 500000, space=source)
    target = gm.Space(crs=4326)
    drawing = cap.to_space(
        target, tolerance=50000, only_best=True, force_over=force_over
    )
    center = -45 if force_over else 0
    assert drawing.is_valid
    xmin, _, xmax, ymax = drawing.bounds
    assert (xmin, xmax, ymax) == pytest.approx((center - 180, center + 180, 90))
    for longitude in (center - 179, center, center + 179):
        assert gm.contains(drawing, gm.Point(longitude, 89, space=target))
        assert not gm.contains(drawing, gm.Point(longitude, 80, space=target))
