"""Indexed triangles refer to the open source rings, even across nullable rows."""

from __future__ import annotations

import gometry as gm
import numpy as np
import pytest


def test_scalar_mesh_keeps_raw_planar_xy_in_fresh_columns() -> None:
    space = gm.Space(crs=4326, model='planar')
    ring = [(179, 0), (179, 2), (181, 0)]
    polygon = gm.Polygon(ring, space=space)
    mesh = polygon.triangle_mesh(method='earcut')
    assert isinstance(mesh, gm.TriangleMesh)
    vertices, triangles, rings, polygons, rows, faces, missing, axes = mesh
    assert axes == 'XY'
    assert vertices.dtype == np.float64
    np.testing.assert_array_equal(vertices, ring)
    assert triangles.shape == (1, 3)
    assert triangles[0].tolist() in ([0, 2, 1], [2, 1, 0], [1, 0, 2])
    assert rings.tolist() == [0, 3]
    assert polygons.tolist() == rows.tolist() == faces.tolist() == [0, 1]
    assert missing.dtype == np.bool_
    assert missing.tolist() == [False]
    for column in (triangles, rings, polygons, rows, faces):
        assert column.dtype == np.int64
    for column, fresh in zip(mesh[:-1], polygon.triangle_mesh()[:-1], strict=True):
        assert column.flags.writeable
        assert not np.shares_memory(column, fresh)


def test_batch_mesh_keeps_empty_members_and_row_local_contacts() -> None:
    rows = gm.from_wkt([
        'POLYGON Z ((0 0 1, 2 0 2, 0 2 3, 0 0 1))',
        'POLYGON EMPTY',
        None,
        'MULTIPOLYGON EMPTY',
        'MULTIPOLYGON M (((0 0 4, 2 0 5, 0 2 6, 0 0 4)), EMPTY, '
        '((0 0 7, -2 0 8, 0 -2 9, 0 0 7)))',
    ])
    mesh = rows.triangle_mesh()
    assert isinstance(mesh, gm.TriangleMesh)
    assert mesh.is_missing.tolist() == [False, False, True, False, False]
    assert mesh.geometry_offsets.tolist() == [0, 1, 1, 1, 1, 4]
    assert mesh.polygon_offsets.tolist() == [0, 1, 2, 2, 3]
    assert mesh.ring_offsets.tolist() == [0, 3, 6, 9]
    assert mesh.triangle_offsets.tolist() == [0, 1, 1, 1, 1, 3]
    assert mesh.coordinate_axes == 'XYZM'
    nan = np.nan
    np.testing.assert_array_equal(
        mesh.vertices,
        [
            [0, 0, 1, nan],
            [2, 0, 2, nan],
            [0, 2, 3, nan],
            [0, 0, nan, 4],
            [2, 0, nan, 5],
            [0, 2, nan, 6],
            [0, 0, nan, 7],
            [-2, 0, nan, 8],
            [0, -2, nan, 9],
        ],
    )
    # The shared corner uses the first occurrence in this row, not in the batch.
    assert sorted(mesh.triangles[0]) == [0, 1, 2]
    assert sorted(sorted(face) for face in mesh.triangles[1:]) == [[3, 4, 5], [3, 7, 8]]


def test_mesh_covers_the_floor_but_not_the_courtyard() -> None:
    shell = [(0, 0), (0, 6), (6, 6), (6, 0)]
    hole = [(2, 2), (4, 2), (4, 4), (2, 4)]
    floor = gm.Polygon(shell, holes=[hole])
    mesh = floor.triangle_mesh(method='constrained')
    np.testing.assert_array_equal(mesh.vertices, shell + hole)
    assert mesh.ring_offsets.tolist() == [0, 4, 8]
    assert mesh.polygon_offsets.tolist() == [0, 2]
    assert mesh.triangles.shape == (8, 3)
    assert mesh.triangles.min() == 0
    pieces = []
    area = 0
    for a, b, c in mesh.vertices[mesh.triangles]:
        dx, dy = b - a
        ex, ey = c - a
        signed_area = (dx * ey - dy * ex) / 2
        assert signed_area > 0
        pieces.append(gm.Polygon([tuple(a), tuple(b), tuple(c)]))
        area += signed_area
    assert area == 32
    assert gm.equals(gm.union_all(pieces), floor)


def test_auto_accepts_a_hole_touching_the_shell_at_one_vertex() -> None:
    polygon = gm.Polygon(
        [(0, 0), (6, 0), (6, 6), (0, 6)], holes=[[(0, 0), (1, 2), (2, 1)]]
    )
    with pytest.raises(gm.InvalidGeometryError, match="method='constrained'"):
        polygon.triangle_mesh(method='earcut')
    assert polygon.triangle_mesh().triangles.shape == (5, 3)


@pytest.mark.parametrize('hole', [[(6, 3), (4, 2), (4, 4)], [(0, 3), (2, 4), (2, 2)]])
def test_earcut_recommends_constrained_for_valid_ring_contact(
    hole: list[tuple[int, int]],
) -> None:
    polygon = gm.Polygon([(0, 0), (6, 0), (6, 6), (0, 6)], holes=[hole])
    assert polygon.is_valid
    rows = gm.GeometryArray([None, polygon])
    for source in (polygon, rows):
        with pytest.raises(gm.InvalidGeometryError, match="method='constrained'"):
            source.triangulate(method='earcut')
        with pytest.raises(
            gm.InvalidGeometryError, match="method='constrained'"
        ) as caught:
            source.triangle_mesh(method='earcut')
        if source is rows:
            assert caught.value.row == 1
    assert len(polygon.triangulate(method='constrained')) == 6
    assert rows.triangle_mesh(method='constrained').triangle_offsets.tolist() == [
        0,
        0,
        6,
    ]


def test_empty_mesh_keeps_matrix_dimensions() -> None:
    mesh = gm.Polygon().triangle_mesh()
    assert mesh.vertices.shape == (0, 2)
    assert mesh.triangles.shape == (0, 3)
    assert mesh.ring_offsets.tolist() == mesh.polygon_offsets.tolist() == [0]
    assert mesh.geometry_offsets.tolist() == mesh.triangle_offsets.tolist() == [0, 0]


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_mesh_rejects_nonplanar_edges(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    polygon = gm.Polygon([(0, 0), (2, 0), (0, 2)], space=space)
    with pytest.raises(gm.GeometryError):
        polygon.triangle_mesh()


def test_mesh_reports_logical_row_after_gather() -> None:
    rows = gm.GeometryArray([gm.Point(0, 0), gm.box(0, 0, 1, 1), None])
    with pytest.raises(gm.GeometryTypeError) as caught:
        rows[[1, 1, 2, 0]].triangle_mesh()
    error = caught.value
    assert error.row == 3
    assert error.got == 'Point'
    assert error.expected == 'Polygon or MultiPolygon'
    with pytest.raises(gm.GeometryTypeError) as missing_first:
        rows[[2, 0]].triangle_mesh()
    assert missing_first.value.row == 1
    assert missing_first.value.got == 'Point'


def test_mesh_distinguishes_empty_parts_from_missing_and_keeps_axes() -> None:
    rows = gm.from_wkt(['MULTIPOLYGON Z (EMPTY, EMPTY)', None, 'POLYGON M EMPTY'])
    mesh = rows.triangle_mesh()
    assert mesh.coordinate_axes == 'XYZM'
    assert mesh.vertices.shape == (0, 4)
    assert mesh.geometry_offsets.tolist() == [0, 2, 2, 2]
    assert mesh.polygon_offsets.tolist() == [0, 0, 0]
    assert mesh.is_missing.tolist() == [False, True, False]
    missing = rows[[1, 1]].triangle_mesh()
    assert missing.coordinate_axes == 'XY'
    assert missing.vertices.shape == (0, 2)
    assert missing.triangle_offsets.tolist() == [0, 0, 0]
    assert missing.is_missing.all()
