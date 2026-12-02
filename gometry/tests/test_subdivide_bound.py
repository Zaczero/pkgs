"""Subdivision keeps every emitted part within its public coordinate bound."""

from __future__ import annotations

import json
import math
import random
from fractions import Fraction
from itertools import pairwise
from pathlib import Path

import gometry as gm
import pyproj
import pytest

shapely = pytest.importorskip(
    'shapely', reason='shapely==2.1.2 oracle wheel is unavailable for this interpreter'
)

_COUNTRIES = (
    Path(__file__).resolve().parents[1] / 'fixtures' / 'osm_countries_0_1.geojson'
)


def _polygon_members(geometry: gm.Geometry) -> list[gm.Geometry]:
    return [geometry] if geometry.geometry_type == 'Polygon' else list(geometry.parts)


def _geometry_rings(geometry: gm.Geometry) -> list[list[tuple[float, ...]]]:
    return [
        list(ring.coords)
        for polygon in _polygon_members(geometry)
        for ring in [polygon.exterior, *polygon.interiors]
    ]


def _shapely_polygon_hole_counts(geometry) -> tuple[int, int]:
    polygons = [geometry] if geometry.geom_type == 'Polygon' else list(geometry.geoms)
    return len(polygons), sum(len(polygon.interiors) for polygon in polygons)


def _exact_ring_area(ring) -> Fraction:
    twice_area = sum(
        (
            Fraction(float(start[0])) * Fraction(float(end[1]))
            - Fraction(float(end[0])) * Fraction(float(start[1]))
        )
        for start, end in pairwise(ring.coords)
    )
    return abs(twice_area) / 2


def _exact_planar_area(geometry: gm.Geometry) -> Fraction:
    # Keep floating area-evaluation error out of the geometric rounding bound.
    area = Fraction()
    for polygon in _polygon_members(geometry):
        rings = [polygon.exterior, *polygon.interiors]
        area += _exact_ring_area(rings[0])
        area -= sum((_exact_ring_area(ring) for ring in rings[1:]), Fraction())
    return area


def _rounding_area_bound(
    source: gm.Geometry,
    parts: gm.GeometryArray,
    union: shapely.Geometry,
    label: str,
) -> float:
    source_rings = _geometry_rings(source)
    source_vertices = {
        (float(coordinate[0]), float(coordinate[1]))
        for ring in source_rings
        for coordinate in ring
    }
    cut_x = {float(part.bounds[index]) for part in parts for index in (0, 2)}
    cut_y = {float(part.bounds[index]) for part in parts for index in (1, 3)}
    union_geometry = shapely.from_wkb(union.wkb)
    union_rings = [
        list(ring.coords)
        for polygon in (
            [union_geometry]
            if union_geometry.geom_type == 'Polygon'
            else list(union_geometry.geoms)
        )
        for ring in [polygon.exterior, *polygon.interiors]
    ]
    for ring in union_rings:
        for coordinate in ring[:-1]:
            vertex = (float(coordinate[0]), float(coordinate[1]))
            assert (
                vertex in source_vertices or vertex[0] in cut_x or vertex[1] in cut_y
            ), f'{label}: constructed union vertex {vertex} is off every cut line'

    area_bound = 0.0
    for part in parts:
        for ring in _geometry_rings(part):
            vertices = [(float(point[0]), float(point[1])) for point in ring[:-1]]
            for index, (x, y) in enumerate(vertices):
                if (x, y) in source_vertices:
                    continue
                assert x in cut_x or y in cut_y, (
                    f'{label}: constructed part vertex {(x, y)} is off every cut line'
                )
                previous = vertices[(index - 1) % len(vertices)]
                following = vertices[(index + 1) % len(vertices)]
                x_ulp, y_ulp = math.ulp(x), math.ulp(y)
                incident_edge_lengths = math.hypot(
                    x - previous[0], y - previous[1]
                ) + math.hypot(following[0] - x, following[1] - y)
                area_bound += (
                    math.sqrt(2.0) * 0.5 * max(x_ulp, y_ulp) * incident_edge_lengths
                )
    return area_bound


def _assert_subdivision_contract(
    geometry: gm.Geometry,
    max_vertices: int,
    label: str,
) -> None:
    parts = geometry.subdivide(max_vertices=max_vertices)

    assert len(parts) > 0, label
    assert all(part.num_coordinates <= max_vertices for part in parts), label
    assert all(part.is_valid for part in parts), label

    spatial_index = gm.SpatialIndex(parts)
    for left_index, left in enumerate(parts):
        for right_index in spatial_index.query(left):
            if right_index <= left_index:
                continue
            assert gm.relate_pattern(left, parts[right_index], 'F********'), (
                f'{label}: parts {left_index} and {right_index} overlap in their interiors'
            )

    source = shapely.from_wkb(geometry.to_wkb())
    # Keep the set oracle independent of gometry's exact overlay implementation.
    union = shapely.union_all([shapely.from_wkb(part.to_wkb()) for part in parts])
    assert _shapely_polygon_hole_counts(source) == _shapely_polygon_hole_counts(
        union
    ), label

    area_bound = _rounding_area_bound(geometry, parts, union, label)
    assert union.symmetric_difference(source).area <= area_bound, (
        f'{label}: symmetric-difference area exceeds the constructed-node rounding bound'
    )
    exact_part_area = sum((_exact_planar_area(part) for part in parts), Fraction())
    exact_source_area = _exact_planar_area(geometry)
    assert abs(exact_part_area - exact_source_area) <= area_bound, (
        f'{label}: exact planar area sum exceeds the constructed-node rounding bound'
    )


@pytest.fixture(scope='module')
def countries() -> list[tuple[str, gm.Geometry]]:
    features = json.loads(_COUNTRIES.read_text(encoding='utf-8'))['features']
    collection = json.dumps({'type': 'FeatureCollection', 'features': features})
    parsed = gm.from_geojson(collection, crs=4326)
    assert isinstance(parsed, gm.Features)
    geometries = parsed.geometries
    return [
        (
            feature['properties']['tags'].get('ISO3166-1:alpha2', f'feature-{index}'),
            geometry,
        )
        for index, (feature, geometry) in enumerate(
            zip(features, geometries, strict=True)
        )
    ]


@pytest.mark.parametrize('max_vertices', [8, 16, 64])
def test_country_subdivisions_obey_the_bound_and_preserve_the_partition(
    countries: list[tuple[str, gm.Geometry]],
    max_vertices: int,
) -> None:
    for code, geometry in countries:
        _assert_subdivision_contract(
            geometry, max_vertices, f'{code}, max_vertices={max_vertices}'
        )


def _star_polygon_with_hole(rng: random.Random, vertex_count: int) -> gm.Geometry:
    phase = rng.random() * math.tau
    shell = []
    for index in range(vertex_count):
        angle = phase + math.tau * index / vertex_count
        radius = 10.0 * (0.78 + 0.22 * rng.random())
        shell.append((radius * math.cos(angle), radius * math.sin(angle)))
    shell.append(shell[0])

    hole_count = 7
    hole_phase = rng.random() * math.tau
    hole = [
        (
            0.25 + 0.8 * math.cos(hole_phase + math.tau * index / hole_count),
            -0.15 + 0.8 * math.sin(hole_phase + math.tau * index / hole_count),
        )
        for index in range(hole_count)
    ]
    hole.append(hole[0])
    return gm.Polygon(shell, holes=[hole])


@pytest.mark.parametrize('max_vertices', [8, 16, 64])
def test_random_star_polygons_with_holes_obey_the_bound(
    max_vertices: int,
) -> None:
    rng = random.Random(255)
    for vertex_count in (31, 47, 63):
        geometry = _star_polygon_with_hole(rng, vertex_count)
        assert geometry.is_valid
        _assert_subdivision_contract(
            geometry,
            max_vertices,
            f'star-{vertex_count}, max_vertices={max_vertices}',
        )


def test_subdivision_revisits_over_budget_clipped_multipart_children() -> None:
    geometry = gm.from_wkt('POLYGON((0 0,20 0,20 20,0 20,0 0),(0 0,5 2,2 5,0 0))')
    _assert_subdivision_contract(geometry, 8, 'shell-touching hole')


def test_subdivision_separates_multipolygon_members_that_fit() -> None:
    geometry = gm.from_wkt(
        'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 10,20 10,20 20,10 20,10 10)))'
    )
    parts = geometry.subdivide(max_vertices=8)

    assert [part.geometry_type for part in parts] == ['Polygon', 'Polygon']
    _assert_subdivision_contract(geometry, 8, 'touching MultiPolygon')


def test_geographic_subdivide_keeps_seam_edge_support_in_scalar_and_array() -> None:
    space = gm.Space(crs='EPSG:4326', model='chart')
    line = gm.LineString(
        [
            (179, 0),
            (-179, 30),
            (-178, 31),
            (-177, 32),
            (-176, 33),
            (-175, 34),
            (-174, 35),
            (-173, 36),
            (-172, 37),
        ],
        space=space,
    )
    scalar_parts = line.subdivide(max_vertices=8)
    ordinary = gm.LineString([(0, 0), (1, 1), (2, 0)], space=space)
    groups = gm.GeometryArray([line, ordinary]).subdivide(max_vertices=8)

    assert all(part.num_coordinates <= 8 for part in scalar_parts)
    assert len(groups) == 2
    assert [part.to_wkb() for part in groups[0]] == [
        part.to_wkb() for part in scalar_parts
    ]
    assert [part.to_wkb() for part in groups[1]] == [ordinary.to_wkb()]

    for part in scalar_parts:
        line_members = (
            [part] if part.geometry_type == 'LineString' else list(part.parts)
        )
        for member in line_members:
            for x, y in member.coords:
                if y >= 30:
                    continue
                if 179 - 1e-12 <= x <= 180 + 1e-12:
                    continuous_x = x
                elif -180 - 1e-12 <= x <= -179 + 1e-12:
                    continuous_x = x + 360
                else:
                    pytest.fail(
                        f'output point {(x, y)} is outside the first source edge'
                    )
                assert 179 - 1e-12 <= continuous_x <= 181 + 1e-12
                assert y == pytest.approx(15 * (continuous_x - 179), abs=2e-12)


def test_chart_subdivide_preserves_records_for_later_seam_publication() -> None:
    coordinates = [
        (179, 0),
        (-179, 30),
        (-178, 31),
        (-177, 32),
        (-176, 33),
        (-175, 34),
        (-174, 35),
        (-173, 36),
        (-172, 37),
    ]
    space = gm.Space(crs='EPSG:4326', model='chart')
    z = [10, 210, 310, 410, 510, 610, 710, 810, 910]
    m = [100, 1100, 2100, 3100, 4100, 5100, 6100, 7100, 8100]
    line = gm.LineString(
        coordinates,
        z=z,
        m=m,
        space=space,
    )
    scalar_parts = line.subdivide(max_vertices=8)
    ordinary = gm.LineString([(0, 0), (1, 1), (2, 0)], space=space)
    groups = gm.GeometryArray([line, ordinary]).subdivide(max_vertices=8)

    assert [part.to_wkb() for part in groups[0]] == [
        part.to_wkb() for part in scalar_parts
    ]
    records = [(x, y, zi, mi) for (x, y), zi, mi in zip(coordinates, z, m, strict=True)]
    part_records = [list(map(tuple, part.coords)) for part in scalar_parts]
    assert part_records == [records[:8], records[7:]]

    geod = pyproj.Geod(ellps='WGS84')
    chart_points = [
        (179 + 2 * index / 1024, 30 * index / 1024) for index in range(1025)
    ]
    total_length = sum(
        geod.inv(*start, *end)[2] for start, end in pairwise(chart_points)
    )
    first_half_length = sum(
        geod.inv(*start, *end)[2] for start, end in pairwise(chart_points[:513])
    )
    arclength_fraction = first_half_length / total_length
    assert abs(arclength_fraction - 0.5) > 1e-5

    seam_vertices = []
    target = gm.Space(crs='EPSG:4326', model='planar')
    for source in scalar_parts:
        part = source.to_space(target)
        members = [part] if part.geometry_type == 'LineString' else list(part.parts)
        for member in members:
            seam_vertices.extend(
                coordinate
                for coordinate in member.coords
                if abs(abs(coordinate[0]) - 180) < 1e-12
                and abs(coordinate[1] - 15) < 1e-12
            )

    assert sorted(coordinate[0] for coordinate in seam_vertices) == [-180, 180]
    for coordinate in seam_vertices:
        assert coordinate[2] == pytest.approx(10 + 200 * arclength_fraction, abs=2e-5)
        assert coordinate[3] == pytest.approx(100 + 1000 * arclength_fraction, abs=1e-4)


def test_geographic_array_subdivide_keeps_original_roots_per_row() -> None:
    space = gm.Space(crs='EPSG:4326', model='chart')
    lines = [
        gm.LineString(
            [(10 * index, 5 * index) for index in range(9)],
            z=[10 + 100 * index for index in range(9)],
            m=[100 + 1000 * index for index in range(9)],
            space=space,
        ),
        gm.LineString(
            [(5 * index, 10 * index) for index in range(9)],
            z=[1000 + 200 * index for index in range(9)],
            m=[10000 + 2000 * index for index in range(9)],
            space=space,
        ),
    ]

    groups = gm.GeometryArray(lines).subdivide(max_vertices=8)
    assert len(groups) == 2

    geod = pyproj.Geod(ellps='WGS84')
    for group, line, cut, root_index in zip(
        groups,
        lines,
        [(35.0, 17.5), (17.5, 35.0)],
        [3, 3],
        strict=True,
    ):
        scalar_parts = line.subdivide(max_vertices=8)
        assert [part.to_wkb() for part in group] == [
            part.to_wkb() for part in scalar_parts
        ]

        start = line.coords[root_index]
        end = line.coords[root_index + 1]
        chart_points = [
            (
                start[0] + (end[0] - start[0]) * index / 1024,
                start[1] + (end[1] - start[1]) * index / 1024,
            )
            for index in range(1025)
        ]
        total_length = sum(
            geod.inv(*start, *end)[2] for start, end in pairwise(chart_points)
        )
        half_length = sum(
            geod.inv(*start, *end)[2] for start, end in pairwise(chart_points[:513])
        )
        fraction = half_length / total_length
        start_z, end_z = line.coords[root_index][2], line.coords[root_index + 1][2]
        start_m, end_m = line.coords[root_index][3], line.coords[root_index + 1][3]
        samples = [
            coordinate
            for part in group
            for coordinate in part.coords
            if coordinate[:2] == pytest.approx(cut, abs=1e-12)
        ]
        assert samples
        for coordinate in samples:
            assert coordinate[2] == pytest.approx(
                start_z + (end_z - start_z) * fraction, abs=2e-5
            )
            assert coordinate[3] == pytest.approx(
                start_m + (end_m - start_m) * fraction, abs=1e-4
            )


def test_geographic_polygon_subdivide_keeps_seam_source_edges_bounded() -> None:
    polygon = gm.Polygon(
        [
            (179, -2),
            (-179, -2),
            (-179, -1),
            (-179, 0),
            (-179, 1),
            (-179, 2),
            (179, 2),
            (179, 1),
            (179, 0),
            (179, -1),
            (179, -2),
        ],
        space=gm.Space(crs='EPSG:4326'),
    )

    parts = polygon.subdivide(max_vertices=8)

    assert len(parts) == 2
    assert all(part.num_coordinates <= 8 for part in parts)


@pytest.mark.parametrize(
    ('ring', 'inside', 'outside'),
    [
        (
            [
                (170, 0),
                (175, -1),
                (179, -2),
                (-179, -1),
                (-174, -2),
                (-170, 0),
                (-170, 10),
                (-175, 11),
                (-179, 12),
                (179, 11),
                (174, 12),
                (170, 10),
            ],
            (179, 5),
            (0, 5),
        ),
        (
            [
                (-10, 10),
                (-8, 12),
                (-5, 11),
                (-2, 12),
                (2, 11),
                (5, 10),
                (5, 0),
                (2, -2),
                (-2, -1),
                (-5, -2),
                (-8, -1),
                (-10, 0),
            ],
            (120, 0),
            (0, 5),
        ),
    ],
    ids=['wrapped', 'complement'],
)
def test_chart_subdivision_preserves_selected_polygon_support(
    ring: list[tuple[int, int]], inside: tuple[int, int], outside: tuple[int, int]
) -> None:
    space = gm.Space(crs=4326, model='chart')
    source = gm.Polygon(ring, space=space)
    parts = source.subdivide(max_vertices=8)
    combined = gm.GeometryCollection(list(parts), space=space)

    assert len(parts) > 1
    assert all(part.num_coordinates <= 8 and part.is_valid for part in parts)
    assert gm.intersects(combined, gm.Point(*inside, space=space))
    assert not gm.intersects(combined, gm.Point(*outside, space=space))
    assert gm.relate(source, combined) == '2FFF1FFF2'


@pytest.mark.parametrize('mixed', [False, True], ids=['multipart', 'mixed'])
def test_chart_subdivision_preserves_aggregate_support(mixed: bool) -> None:
    space = gm.Space(crs=4326, model='chart')
    wrapped = gm.Polygon(
        [
            (170, 0),
            (175, -1),
            (179, -2),
            (-179, -1),
            (-174, -2),
            (-170, 0),
            (-170, 10),
            (-175, 11),
            (-179, 12),
            (179, 11),
            (174, 12),
            (170, 10),
        ],
        space=space,
    )
    local = gm.Polygon([(30, 0), (32, 0), (32, 2), (30, 2)], space=space)
    if mixed:
        source: gm.Geometry = gm.GeometryCollection(
            [
                wrapped,
                local,
                gm.LineString([(40, 0), (41, 0)], space=space),
                gm.Point(0, 40, space=space),
            ],
            space=space,
        )
    else:
        source = gm.MultiPolygon([wrapped, local], space=space)
    scalar = source.subdivide(max_vertices=8)
    packed = gm.GeometryArray([source]).subdivide(max_vertices=8)[0]
    assert [part.to_wkb() for part in scalar] == [part.to_wkb() for part in packed]
    assert all(part.num_coordinates <= 8 and part.is_valid for part in scalar)
    combined = gm.GeometryCollection(list(scalar), space=space)
    assert gm.equals(source, combined)
    assert gm.intersects(combined, gm.Point(179, 5, space=space))
    assert gm.intersects(combined, gm.Point(31, 1, space=space))
    assert not gm.intersects(combined, gm.Point(0, 5, space=space))
    if mixed:
        assert gm.intersects(combined, gm.Point(40.5, 0, space=space))
        assert gm.intersects(combined, gm.Point(0, 40, space=space))
