"""Grid geometry outputs retain their native boundary models."""

import gometry as gm


def test_cell_geometry_outputs_follow_the_grid_curve_model() -> None:
    cells = [
        (gm.H3Cell(21.0, 52.0, resolution=6), 'spherical'),
        (gm.S2Cell(21.0, 52.0, level=8), 'spherical'),
        (gm.GeohashCell(21.0, 52.0, precision=5), 'chart'),
        (gm.Tile(lon=21.0, lat=52.0, zoom=6), 'chart'),
    ]
    for cell, model in cells:
        assert cell.center.space.model == model
        assert cell.polygon.space.model == model
        cell_array = gm.CellArray([cell])
        assert cell_array.center.space.model == model
        assert cell_array.polygon.space.model == model
        assert cell_array.to_polygon().space.model == model


def test_h3_vertex_and_edge_geometry_uses_spherical_space() -> None:
    cell = gm.H3Cell(13.4, 52.5, resolution=7)
    neighbor = cell.neighbors[0]
    edge = cell.edge(neighbor)

    assert cell.vertices.point.space.model == 'spherical'
    assert cell.vertices[0].point.space.model == 'spherical'
    assert edge.line.space.model == 'spherical'
    assert cell.edges.line.space.model == 'spherical'
