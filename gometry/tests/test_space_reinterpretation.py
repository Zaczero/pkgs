"""Reinterpretation preserves the selected region when the target can express it."""

import math

import gometry as gm
import pytest


@pytest.mark.parametrize('packed', [False, True], ids=['scalar', 'packed'])
def test_bounded_surface_reinterpretation_measures_literal_planar_area(packed):
    crs = '+proj=longlat +a=7 +b=7 +type=crs'
    chart = gm.Space(crs=crs, model='chart')
    planar = gm.Space(crs=crs, model='planar')
    clockwise = [(170.0, 0.0), (-170.0, 0.0), (-170.0, 30.0), (170.0, 30.0)]
    source = gm.Polygon(list(reversed(clockwise)), space=chart).reverse()
    reinterpreted = source.with_space(planar)
    value = gm.GeometryArray([reinterpreted, None]) if packed else reinterpreted
    result = gm.area(value)
    actual = result[0] if packed else result

    assert actual == pytest.approx(49.0 * math.radians(340.0) * 0.5, rel=1e-13)
    if packed:
        assert math.isnan(result[1])


def test_planar_reinterpretation_rejects_selected_exterior():
    chart = gm.Space(crs=4326, model='chart')
    planar = gm.Space(crs=4326, model='planar')
    exterior = gm.Polygon(
        [(170.0, 0.0), (-170.0, 0.0), (-170.0, 30.0), (170.0, 30.0)],
        space=chart,
    )

    with pytest.raises(gm.GeometryError):
        exterior.with_space(planar)
