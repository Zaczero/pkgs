"""Original Chart regions and ordinates survive seam publication."""

import gometry as gm
import pytest


@pytest.mark.parametrize(
    ('wkt', 'area', 'probes'),
    [
        pytest.param(
            'POLYGON ((-180 -30,-60 -30,60 -30,180 -30,180 30,60 30,-60 30,'
            '-180 30,-180 -30),(175 0,175 5,-175 5,-175 0,175 0))',
            21_550.0,
            [
                (0, 0, True),
                (-179, 2, False),
                (179, 2, False),
                (-179, 6, True),
                (179, 6, True),
            ],
            id='authored-lap-with-crossing-hole',
        ),
        pytest.param(
            'POLYGON ZM ((170 -20 0 10,-170 -20 0 10,-170 30 100 1010,'
            '170 30 20 210,170 -20 0 10),(175 30 40 410,-175 20 35 350,'
            '-175 12 30 300,175 12 30 300,175 30 40 410))',
            870.0,
            [(176, 16, False), (-176, 16, False), (178, 8, True), (-178, 8, True)],
            id='crossing-hole-touching-original-parallel',
        ),
    ],
)
def test_chart_seam_polygon_publication(
    wkt: str, area: float, probes: list[tuple[int, int, bool]]
) -> None:
    chart = gm.Space(crs=4326, model='chart')
    planar = gm.Space(crs=4326, model='planar')
    source = gm.from_wkt(wkt, space=chart)
    assert source.is_valid
    result = source.to_space(planar)
    assert result.is_valid
    assert gm.area(result, metric='cartesian') == pytest.approx(area)
    for x, y, occupied in probes:
        assert gm.contains(result, gm.Point(x, y, space=planar)) == occupied

    rows = gm.GeometryArray([source, None, source], space=chart)[[2, 1, 0, 2]]
    packed = rows.to_space(planar)
    assert packed.space == planar
    assert packed.is_missing.tolist() == [False, True, False, False]
    assert (
        packed[0].to_wkb()
        == packed[2].to_wkb()
        == packed[3].to_wkb()
        == result.to_wkb()
    )

    if source.has_m:
        assert result.coordinate_axes == 'XYZM'
        assert isinstance(result, gm.MultiPolygon)
        coordinates = {
            tuple(point) for part in result.parts for point in part.exterior.coords
        }
        for x in (-180, 180):
            assert {p for p in coordinates if p[:2] == (x, 30)} == {(x, 30, 60, 610)}
        assert {p for p in coordinates if p[:2] == (175, 30)} == {(175, 30, 40, 410)}
