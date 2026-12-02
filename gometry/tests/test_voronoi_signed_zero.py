"""Projective-sign independence at exact Voronoi vertices."""

from __future__ import annotations

import struct
from typing import TYPE_CHECKING

import gometry as gm
import pytest

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence


SITES = (
    (0.0, 0.0),
    (4.0, 0.0),
    (0.0, 4.0),
    (4.0, 4.0),
    (1.0, 2.0),
    (3.0, 1.0),
    (2.0, 3.0),
    (5.0, 2.0),
    (-1.0, 1.0),
    (6.0, 4.0),
    (2.0, -1.0),
    (5.0, -2.0),
)


def _float_bits(value: float) -> bytes:
    return struct.pack('=d', value)


def _vertex_bits(
    geometries: Iterable[gm.Geometry | None],
) -> dict[tuple[float, float], set[tuple[bytes, bytes]]]:
    vertices: dict[tuple[float, float], set[tuple[bytes, bytes]]] = {}
    for geometry in geometries:
        assert geometry is not None
        for x, y in geometry.coords:
            assert x is not None and y is not None
            vertex = (x, y)
            vertices.setdefault(vertex, set()).add((
                _float_bits(vertex[0]),
                _float_bits(vertex[1]),
            ))
    return vertices


def _wkb_signature(geometries: Iterable[gm.Geometry | None]) -> tuple[bytes, ...]:
    signature = []
    for geometry in geometries:
        assert geometry is not None
        signature.append(geometry.to_wkb())
    return tuple(signature)


def _cell_wkb_by_site(
    sites: Sequence[tuple[float, float]],
    cells: Iterable[gm.Geometry | None],
) -> dict[tuple[float, float], bytes]:
    result = {}
    for site, cell in zip(sites, cells, strict=True):
        assert cell is not None
        result[site] = cell.to_wkb()
    return result


def _bounds_clip(source: gm.Geometry) -> gm.Polygon:
    bounds = source.bounds
    assert bounds is not None
    return gm.box(*bounds, space=source.space)


def _orders(
    sites: Sequence[tuple[float, float]],
) -> tuple[tuple[tuple[float, float], ...], ...]:
    sites = tuple(sites)
    return sites, tuple(reversed(sites)), sites[1:] + sites[:1]


def _swept_orders() -> Iterable[tuple[int, tuple[tuple[float, float], ...]]]:
    for count in range(5, 13):
        for order in _orders(SITES[:count]):
            yield count, order


def test_polygons_and_edges_share_identical_synthesized_vertex_bits() -> None:
    source = gm.MultiPoint(SITES[:6])
    clip = _bounds_clip(source)
    polygons = source.voronoi(output='polygons', clip=clip)
    edges = source.voronoi(output='edges', clip=clip)
    polygon_vertices = _vertex_bits(polygons)
    edge_vertices = _vertex_bits(edges)
    shared = polygon_vertices.keys() & edge_vertices.keys()

    assert len(shared) == 10
    assert all(polygon_vertices[vertex] == edge_vertices[vertex] for vertex in shared)
    for vertex in ((0.0, 1.25), (0.0, 2.75), (5.0 / 3.0, 0.0), (3.0, 0.0)):
        assert polygon_vertices[vertex] == edge_vertices[vertex]
        assert all(
            bits == _float_bits(0.0)
            for coordinate, bits in zip(
                vertex, next(iter(polygon_vertices[vertex])), strict=True
            )
            if coordinate == 0.0
        )


@pytest.mark.parametrize(
    'sites',
    [
        SITES[:6],
        tuple((x * 0.5, y * 0.5) for x, y in SITES[:6]),
        SITES[:11],
    ],
    ids=['integer-six', 'fractional-six', 'integer-eleven'],
)
def test_bounds_derived_clip_preserves_site_space(
    sites: tuple[tuple[float, float], ...],
) -> None:
    source = gm.MultiPoint(sites)
    clip = _bounds_clip(source)
    cells = source.voronoi(output='polygons', clip=clip)
    assert all(cell.space == source.space for cell in cells)
    assert gm.equals(gm.union_all(cells), clip)


def test_integer_site_sweep_polygons_and_edges_share_vertex_bits() -> None:
    for count, order in _swept_orders():
        source = gm.MultiPoint(order)
        polygon_vertices = _vertex_bits(
            source.voronoi(output='polygons', clip=_bounds_clip(source))
        )
        edge_vertices = _vertex_bits(
            source.voronoi(output='edges', clip=_bounds_clip(source))
        )
        shared = polygon_vertices.keys() & edge_vertices.keys()

        assert shared, (count, order)
        assert all(
            polygon_vertices[vertex] == edge_vertices[vertex] for vertex in shared
        ), (count, order)


def test_integer_site_sweep_emits_only_positive_zero() -> None:
    for count, order in _swept_orders():
        source = gm.MultiPoint(order)
        for vertices in (
            _vertex_bits(source.voronoi(output='polygons', clip=_bounds_clip(source))),
            _vertex_bits(source.voronoi(output='edges', clip=_bounds_clip(source))),
        ):
            assert all(
                bits == _float_bits(0.0)
                for vertex, encodings in vertices.items()
                for encoding in encodings
                for coordinate, bits in zip(vertex, encoding, strict=True)
                if coordinate == 0.0
            ), (count, order)


@pytest.mark.parametrize('count', range(5, 13))
def test_integer_site_sweep_explicit_bounds_clip_is_permutation_deterministic(
    count: int,
) -> None:
    by_site = []
    for order in _orders(SITES[:count]):
        source = gm.MultiPoint(order)
        by_site.append(
            _cell_wkb_by_site(
                order,
                source.voronoi(output='polygons', clip=_bounds_clip(source)),
            )
        )

    assert all(signature == by_site[0] for signature in by_site[1:]), count


@pytest.mark.parametrize('count', range(5, 13))
def test_integer_site_sweep_explicit_polygon_lane_is_permutation_deterministic(
    count: int,
) -> None:
    by_site = []
    for order in _orders(SITES[:count]):
        source = gm.MultiPoint(order)
        bounds = source.bounds
        assert bounds is not None
        by_site.append(
            _cell_wkb_by_site(
                order,
                source.voronoi(output='polygons', clip=gm.box(*bounds)),
            )
        )

    assert all(signature == by_site[0] for signature in by_site[1:]), count
