"""Whole-source and bounded consumers share the held directional family laws."""

from itertools import pairwise
from pathlib import Path

import gometry as gm
import numpy as np
import pytest


@pytest.mark.parametrize(
    ('geographic', 'projected', 'center'),
    [
        pytest.param(4326, 32631, (4.0, 45.0), id='transverse'),
        pytest.param(4269, 2249, (-71.3, 42.3), id='lambert-survey-feet'),
        pytest.param(4326, 3413, (-40.0, 75.0), id='north-polar'),
        pytest.param(4326, 3031, (4.0, -75.0), id='south-polar'),
        pytest.param(4289, 28992, (5.4, 52.0), id='double-stereographic'),
        pytest.param(
            4326,
            '+proj=ortho +datum=WGS84 +lat_0=20 +lon_0=17 +alpha=13 '
            '+k=0.8 +x_0=7 +y_0=-11 +units=km +type=crs',
            (20.0, 30.0),
            id='oblique-ellipsoidal-orthographic',
        ),
        pytest.param(
            '+proj=longlat +a=6378137 +rf=50.25 +type=crs',
            '+proj=laea +a=6378137 +rf=50.25 +lat_0=10 +lon_0=17 +type=crs',
            (20.0, 15.0),
            id='nonseries-authalic-laea',
        ),
        pytest.param(
            '+proj=longlat +a=6378137 +rf=50.25 +type=crs',
            '+proj=cea +a=6378137 +rf=50.25 +lon_0=17 +type=crs',
            (20.0, 15.0),
            id='nonseries-authalic-cylindrical',
        ),
    ],
)
@pytest.mark.parametrize('inverse', [False, True], ids=['forward', 'inverse'])
def test_directional_projection_preserves_area_and_fields_in_whole_and_bounded_consumers(
    geographic: int | str,
    projected: int | str,
    center: tuple[float, float],
    *,
    inverse: bool,
) -> None:
    # At rf=50.25 the native auxiliary latitude uses its non-series Newton branch,
    # comfortably inside the physical error metric's supported flattening domain.
    angular = gm.Space(crs=geographic, model='planar')
    plane = gm.Space(crs=projected, model='planar')
    x, y = center
    corners = [
        (x - 0.02, y - 0.02),
        (x + 0.02, y - 0.02),
        (x + 0.02, y + 0.02),
        (x - 0.02, y + 0.02),
    ]
    if inverse:
        source_space, target = plane, angular
        corners = [
            (p.x, p.y)
            for p in (gm.Point(*xy, space=angular).to_space(plane) for xy in corners)
        ]
        probe = gm.Point(x, y, space=angular).to_space(plane)
    else:
        source_space, target = angular, plane
        probe = gm.Point(x, y, space=angular)
    source = gm.Polygon(
        [(*xy, 11.0, 97.0) for xy in [*corners, corners[0]]],
        space=source_space,
    )
    converted = source.to_space(target)
    mapped_probe = probe.to_space(target)
    assert converted.space == target
    assert gm.covers(converted, mapped_probe)
    np.testing.assert_array_equal(converted.coords.z, 11.0)
    np.testing.assert_array_equal(converted.coords.m, 97.0)
    scalar_corners = [
        gm.Point(*xy, space=source_space).to_space(target) for xy in corners
    ]
    half_x = 2 * max(abs(p.x - mapped_probe.x) for p in scalar_corners)
    half_y = 2 * max(abs(p.y - mapped_probe.y) for p in scalar_corners)
    frame = gm.TileBounds(
        (
            mapped_probe.x - half_x,
            mapped_probe.y - half_y,
            mapped_probe.x + half_x,
            mapped_probe.y + half_y,
        ),
        space=target,
    )
    layer = gm.mvt_prepare(
        gm.Features([source], ids=[7]),
        frame=frame,
        extent=256,
        buffer=0,
        tolerance=0,
        drop_zm=True,
    )
    assert layer.features.ids == (7,)
    assert gm.covers(layer.features.geometries[0], gm.Point(128, 128))
    assert not gm.covers(layer.features.geometries[0], gm.Point(1, 1))


@pytest.mark.parametrize('method', ['laea', 'cea'])
def test_strong_authalic_inverse_uses_the_bounded_coordinate_consumer(
    method: str,
) -> None:
    angular = gm.Space(crs='+proj=longlat +a=6378137 +rf=2 +type=crs')
    plane = gm.Space(
        crs=f'+proj={method} +a=6378137 +rf=2 +lat_0=10 +lon_0=17 +type=crs'
    )
    sites = [(19.98, 14.98), (20.02, 14.98), (20.02, 15.02), (19.98, 15.02)]
    corners = [gm.Point(*site, space=angular).to_space(plane) for site in sites]
    source = gm.Polygon(
        [(p.x, p.y, 11.0, 97.0) for p in [*corners, corners[0]]],
        space=plane,
    )
    # Tile units own positional quality here. This does not request the separate
    # order-six physical geodesic metric on a flattening-one-half ellipsoid.
    layer = gm.mvt_prepare(
        gm.Features([source]),
        extent=256,
        buffer=0,
        drop_zm=True,
        frame=gm.TileBounds((19.9, 14.9, 20.1, 15.1), space=angular),
    )
    assert len(layer.features) == 1
    assert gm.covers(layer.features.geometries[0], gm.Point(128, 128))


@pytest.mark.parametrize(
    ('source_crs', 'target_crs', 'epoch'),
    [
        pytest.param(32631, 3413, None, id='projected-transverse-to-polar'),
        pytest.param(28992, 3395, None, id='projected-stereographic-with-datum'),
        pytest.param(9000, 7844, 2010.0, id='fixed-epoch-helmert'),
    ],
)
def test_projected_and_datum_compositions_keep_original_fields(
    source_crs: int,
    target_crs: int,
    epoch: float | None,
) -> None:
    if source_crs == 9000:
        source_space = gm.Space(crs=source_crs, epoch=epoch)
        vertices = [(133.0, -25.0), (133.01, -25.0), (133.01, -24.99), (133.0, -24.99)]
    else:
        base = gm.Space(crs=4326)
        source_space = gm.Space(crs=source_crs)
        x, y = (5.4, 52.0) if source_crs == 28992 else (4.0, 45.0)
        vertices = [
            (p.x, p.y)
            for p in (
                gm.Point(x + dx, y + dy, space=base).to_space(source_space)
                for dx, dy in [
                    (-0.01, -0.01),
                    (0.01, -0.01),
                    (0.01, 0.01),
                    (-0.01, 0.01),
                ]
            )
        ]
    source = gm.Polygon(
        [(*xy, 19.0, 2050.0) for xy in [*vertices, vertices[0]]], space=source_space
    )
    target = gm.Space(crs=target_crs)
    result = source.to_space(target)
    assert result.space == target
    np.testing.assert_array_equal(result.coords.z, 19.0)
    np.testing.assert_array_equal(result.coords.m, 2050.0)
    center = gm.Point(
        sum(x for x, _ in vertices) / 4,
        sum(y for _, y in vertices) / 4,
        space=source_space,
    ).to_space(target)
    assert gm.covers(result, center)
    xs, ys = result.coords.x, result.coords.y
    dx, dy = float(np.ptp(xs)), float(np.ptp(ys))
    frame = gm.TileBounds(
        (center.x - dx, center.y - dy, center.x + dx, center.y + dy),
        space=target,
    )
    layer = gm.mvt_prepare(
        gm.Features([source]),
        frame=frame,
        extent=256,
        buffer=0,
        drop_zm=True,
    )
    assert len(layer.features) == 1
    assert gm.covers(layer.features.geometries[0], gm.Point(128, 128))


@pytest.mark.parametrize(
    ('longitudes', 'travel'),
    [
        pytest.param([0, 90, 180, 270], 270, id='partial'),
        pytest.param([0, 90, 180, 270, 360], 360, id='east'),
        pytest.param([0, -90, -180, -270, -360], -360, id='west'),
        pytest.param([360, 450, 540, 630, 720], 360, id='shifted'),
    ],
)
def test_chart_datum_conversion_preserves_directed_equatorial_travel(
    longitudes: list[int], travel: int
) -> None:
    source = gm.Space(crs=4267, model='chart')
    target = gm.Space(crs='OGC:CRS84', model='chart')
    line = gm.LineString([(longitude, 0) for longitude in longitudes], space=source)

    converted = line.to_space(target)
    assert isinstance(converted, gm.LineString)
    assert converted.space == target
    assert converted.is_valid
    points = converted.coords.to_nested()
    assert all(y == 0 for _, y in points)
    steps = [(b - a + 180) % 360 - 180 for (a, _), (b, _) in pairwise(points)]
    assert all(abs(step) < 180 and step * travel >= 0 for step in steps)
    assert sum(steps) == travel


@pytest.mark.parametrize('inverse', [False, True], ids=['forward', 'inverse'])
def test_real_alabama_grid_composes_through_whole_and_bounded_sources(
    *,
    inverse: bool,
) -> None:
    directory = Path(__file__).with_name('fixtures')
    assert (directory / 'us_noaa_alhpgn.tif').is_file()
    previous = gm.crs_configure()
    gm.crs_configure(search_paths=[directory], user_writable_directory=None)
    try:
        source_space = gm.Space(crs=4152 if inverse else 4269)
        target = gm.Space(crs=4269 if inverse else 4152)
        source = gm.Polygon(
            [
                (-86.6, 32.1, 23.0, 83.0),
                (-86.4, 32.1, 23.0, 83.0),
                (-86.4, 32.4, 23.0, 83.0),
                (-86.6, 32.4, 23.0, 83.0),
                (-86.6, 32.1, 23.0, 83.0),
            ],
            space=source_space,
        )
        missing_preferred_grid = r'us_noaa_nadcon5_nad83_1986_nad83_harn_conus\.tif'
        with pytest.warns(gm.AccuracyWarning, match=missing_preferred_grid):
            result = source.to_space(target)
        with pytest.warns(gm.AccuracyWarning, match=missing_preferred_grid):
            probe = gm.Point(-86.5, 32.25, space=source_space).to_space(target)
        assert abs(probe.x + 86.5) + abs(probe.y - 32.25) > 1e-10
        assert gm.covers(result, probe)
        np.testing.assert_array_equal(result.coords.z, 23.0)
        np.testing.assert_array_equal(result.coords.m, 83.0)
        with pytest.warns(gm.AccuracyWarning, match=missing_preferred_grid):
            layer = gm.mvt_prepare(
                gm.Features([source]),
                extent=256,
                buffer=0,
                drop_zm=True,
                frame=gm.TileBounds((-86.7, 32.0, -86.3, 32.5), space=target),
            )
        assert len(layer.features) == 1
        assert gm.covers(layer.features.geometries[0], gm.Point(128, 128))
    finally:
        gm.crs_configure(**previous)


@pytest.mark.parametrize(
    ('target_crs', 'vertices'),
    [
        pytest.param(
            '+proj=ortho +datum=WGS84 +lat_0=20 +lon_0=17 +type=crs',
            [(170.0, -20.0), (171.0, -20.0), (171.0, -19.0), (170.0, -19.0)],
            id='orthographic-backside',
        ),
        pytest.param(
            32631,
            [(92.0, -0.1), (94.0, -0.1), (94.0, 0.1), (92.0, 0.1)],
            id='transverse-series-singularity',
        ),
        pytest.param(
            3413,
            [(0.0, -90.0), (10.0, -89.9), (-10.0, -89.9)],
            id='polar-excluded-antipode',
        ),
    ],
)
def test_whole_source_does_not_publish_a_partial_projection_domain(
    target_crs: int | str,
    vertices: list[tuple[float, float]],
) -> None:
    source = gm.Polygon([*vertices, vertices[0]], space=gm.Space(crs=4326))
    with pytest.raises((gm.CRSError, gm.GeometryError)):
        source.to_space(gm.Space(crs=target_crs))


def test_missing_required_real_grid_is_not_admitted_as_a_partial_geometry(
    tmp_path: Path,
) -> None:
    previous = gm.crs_configure()
    gm.crs_configure(search_paths=[tmp_path], user_writable_directory=None)
    source = gm.LineString([(-86.6, 32.1), (-86.4, 32.4)], space=gm.Space(crs=4269))
    target = gm.Space(crs=4152)
    try:
        with pytest.raises(gm.CRSError):
            source.to_space(target, only_best=True, allow_ballpark=False)
    finally:
        gm.crs_configure(**previous)


def test_fixed_epoch_shape_uses_coordinate_time_instead_of_carried_measure() -> None:
    vertices = [(133.0, -25.0), (133.01, -25.01), (133.02, -25.0)]
    target = gm.Space(crs=7844)
    early = gm.LineString(
        vertices,
        z=[11.0] * 3,
        m=[2000.0, 2050.0, 2100.0],
        space=gm.Space(crs=9000, epoch=2010.0),
    ).to_space(target)
    changed_m = gm.LineString(
        vertices,
        z=[11.0] * 3,
        m=[71.0, 83.0, 97.0],
        space=gm.Space(crs=9000, epoch=2010.0),
    ).to_space(target)
    later = gm.LineString(
        vertices,
        z=[11.0] * 3,
        m=[2000.0, 2050.0, 2100.0],
        space=gm.Space(crs=9000, epoch=2020.0),
    ).to_space(target)
    assert early.space == changed_m.space == later.space == target
    np.testing.assert_array_equal(early.coords.x, changed_m.coords.x)
    np.testing.assert_array_equal(early.coords.y, changed_m.coords.y)
    assert abs(float(early.coords.x[0]) - float(later.coords.x[0])) > 1e-10
    np.testing.assert_array_equal(changed_m.coords.z, 11.0)
