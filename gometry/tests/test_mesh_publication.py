"""Public geographic mesh publication regressions."""

from __future__ import annotations

import gometry as gm
import pytest


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('method', ['earcut', 'constrained'])
def test_full_region_mesh_covers_the_surface(model: str, method: str) -> None:
    space = gm.Space(crs=4326, model=model)
    full = gm.Polygon.full(space=space)
    scalar = full.triangulate(method=method)
    grouped = gm.GeometryArray([full, None]).triangulate(method=method)

    assert grouped[1] is None
    for mesh in (scalar, grouped[0]):
        assert len(mesh) > 0
        assert gm.equals(gm.union_all(mesh), full)
        assert sum(gm.area(face) for face in mesh) == pytest.approx(
            gm.area(full), rel=1e-11
        )


def test_geographic_earcut_receipt_paths_keep_selected_records() -> None:
    polygon = gm.from_wkt(
        'POLYGON ZM ((10 0 1 11,14 0 2 12,14 4 3 13,10 4 4 14,10 0 1 11),'
        '(11 1 5 15,12 1 6 16,12 2 7 17,11 2 8 18,11 1 5 15))',
        crs=4326,
    )
    source_records = {
        (10.0, 0.0, 1.0, 11.0),
        (14.0, 0.0, 2.0, 12.0),
        (14.0, 4.0, 3.0, 13.0),
        (10.0, 4.0, 4.0, 14.0),
        (11.0, 1.0, 5.0, 15.0),
        (12.0, 1.0, 6.0, 16.0),
        (12.0, 2.0, 7.0, 17.0),
        (11.0, 2.0, 8.0, 18.0),
    }
    scalar = polygon.triangulate(method='earcut')
    grouped = gm.GeometryArray([polygon, polygon]).triangulate(method='earcut')

    assert len(scalar) == 8
    for row in (scalar, grouped[0], grouped[1]):
        assert len(row) == 8
        for triangle in row:
            assert triangle.coordinate_axes == 'XYZM'
            ring = list(triangle.exterior.coords)
            assert ring[0] == ring[-1]
            assert all(tuple(coordinate) in source_records for coordinate in ring)


def test_geographic_earcut_groups_keep_mixed_axes_and_missing_rows() -> None:
    xy = gm.Polygon([(0, 0), (4, 0), (0, 3)], space=gm.Space(crs=4326))
    xyz = gm.Polygon([(10, 0, 1), (14, 0, 2), (10, 3, 3)], space=gm.Space(crs=4326))

    groups = gm.GeometryArray([xy, None, xyz]).triangulate(method='earcut')

    assert len(groups[0]) == 1
    assert groups[0][0].coordinate_axes == 'XY'
    assert groups[1] is None
    assert len(groups[2]) == 1
    assert groups[2][0].coordinate_axes == 'XYZ'


def test_mixed_axis_delaunay_keeps_planar_source_records() -> None:
    records = [
        (-170.0, -10.0, 1.0, 101.0),
        (-60.0, 30.0, 2.0, 102.0),
        (60.0, -20.0, 3.0, 103.0),
        (170.0, 40.0, 4.0, 104.0),
        (0.0, 5.0, 5.0, 105.0),
    ]
    source = gm.from_wkt(
        'MULTIPOINT ZM ((-170 -10 1 101),(-60 30 2 102),'
        '(60 -20 3 103),(170 40 4 104),(0 5 5 105))',
        crs=4326,
    )
    xy_row = gm.MultiPoint(
        [(0.0, 0.0), (1.0, 0.0), (0.0, 1.0)], space=gm.Space(crs=4326)
    )
    grouped = gm.GeometryArray([source, xy_row]).triangulate(method='delaunay')
    expected_faces = {
        frozenset(records[index] for index in face)
        for face in ((0, 4, 1), (0, 2, 4), (1, 4, 3), (4, 2, 3))
    }

    assert source.space == gm.Space(crs=4326, model='planar')
    for triangles in (source.triangulate(method='delaunay'), grouped[0]):
        assert triangles.space == source.space
        assert len(triangles) == len(expected_faces)
        assert all(triangle.coordinate_axes == 'XYZM' for triangle in triangles)
        assert {
            frozenset(tuple(record) for record in triangle.exterior.coords[:3])
            for triangle in triangles
        } == expected_faces
    assert len(grouped[1]) == 1
    assert grouped[1][0].coordinate_axes == 'XY'
    assert set(map(tuple, grouped[1][0].exterior.coords[:3])) == {
        (0.0, 0.0),
        (1.0, 0.0),
        (0.0, 1.0),
    }
