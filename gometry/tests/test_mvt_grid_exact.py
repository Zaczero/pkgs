"""Grid clipping keeps only published, representable coordinates."""

import math

import gometry as gm


def test_point_clip_uses_half_open_rounding_edges() -> None:
    xs = [
        math.nextafter(-1.5, -math.inf),
        -1.5,
        math.nextafter(-1.5, math.inf),
        math.nextafter(5.5, -math.inf),
        5.5,
        math.nextafter(5.5, math.inf),
    ]
    result = gm.mvt_prepare(
        gm.Features(gm.points(xs, -2), ids=range(6)),
        frame=gm.TileBounds((0, -4, 4, 0)),
        extent=4,
        buffer=1,
    )
    assert result.features.ids == (1, 2, 3)
    assert [feature.geometry.x for feature in result.features] == [-1, -1, 5]
    assert [feature.geometry.y for feature in result.features] == [2, 2, 2]


def test_excluded_extreme_component_does_not_hide_surviving_polygon() -> None:
    boundary = 1 << 54
    outside = gm.Polygon([
        (boundary - 2, -boundary - 4),
        (boundary + 4, -boundary + 2),
        (boundary + 4, -boundary - 4),
        (boundary - 2, -boundary - 4),
    ])
    inside = gm.Polygon([(0, -1), (2, -1), (2, -3), (0, -3), (0, -1)])
    features = gm.Features([gm.MultiPolygon([inside, outside])], ids=[9])
    result = gm.mvt_prepare(
        features,
        frame=gm.TileBounds((0, -1, 1, 0)),
        extent=1,
        buffer=boundary,
    )
    assert result.features.ids == (9,)
    assert result.features.geometries[0].is_valid
    assert result.features.geometries[0].area == 4


def test_buffer_larger_than_machine_integer_preserves_nearby_polygon() -> None:
    polygon = gm.Polygon([(0, -1), (2, -1), (2, -3), (0, -3), (0, -1)])
    result = gm.mvt_prepare(
        gm.Features([polygon]),
        frame=gm.TileBounds((0, -1, 1, 0)),
        extent=1,
        buffer=1 << 100,
    )
    assert result.features.geometries[0].area == 4


def test_excluded_component_can_cross_machine_integer_grid_range() -> None:
    step = 2.0**-60
    boundary = 16.0
    delta = math.ulp(boundary)
    outside = gm.Polygon([
        (boundary - delta, -boundary - 2 * delta),
        (boundary + 2 * delta, -boundary + delta),
        (boundary + 2 * delta, -boundary - 2 * delta),
        (boundary - delta, -boundary - 2 * delta),
    ])
    inside = gm.Polygon([(0, 0), (step, 0), (step, -step), (0, -step), (0, 0)])
    result = gm.mvt_prepare(
        gm.Features([gm.MultiPolygon([inside, outside])], ids=[9]),
        frame=gm.TileBounds((0, -step, step, 0)),
        extent=1,
        buffer=1 << 64,
    )
    assert result.features.ids == (9,)
    assert result.features.geometries[0].area == 1


def test_tile_affine_precedes_narrowing_constructed_large_origin_contacts() -> None:
    space = gm.Space(crs=3857, model='planar')
    line = gm.LineString([(1e15, -2e15), (1e15 + 1, 1e15)], space=space)
    source = gm.MVTSource(gm.Features([line], ids=[5]), extent=256, buffer=0)
    frame = gm.TileBounds((1e15, -1, 1e15 + 1, 1), space=space)
    layer = gm.mvt_prepare(source, frame=frame)
    assert layer.features.ids == (5,)
    # At y=0 the original parameter is 2/3, hence x-grid=512/3,
    # which rounds to 171. Rounding the world-coordinate contact first
    # gives 1e15+0.625 and the incorrect grid coordinate 160.
    assert layer.features.geometries[0].bounds == (171, 0, 171, 256)
