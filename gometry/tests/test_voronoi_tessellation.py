"""R21-B Voronoi/tessellation blocker regressions."""

from __future__ import annotations

import itertools
import math
import random
from itertools import combinations

import gometry as gm
import numpy as np
import pytest


def _partition(cells: gm.GeometryArray, clip: gm.Geometry) -> None:
    union = gm.union_all(cells)
    assert gm.difference(clip, union).is_empty
    assert gm.difference(union, clip).is_empty
    assert gm.equals(union, clip)
    assert all(cell.is_valid for cell in cells)
    for left, right in combinations(cells, 2):
        assert gm.relate_pattern(left, right, 'F********')


def test_voronoi_output_selects_cells_or_internal_edges_and_groups_rows() -> None:
    sites = gm.MultiPoint([(0, 0), (2, 0), (1, 2)])
    clip = gm.box(-1, -1, 3, 3)

    default_cells = sites.voronoi(clip=clip)
    polygon_cells = sites.voronoi(output='polygons', clip=clip)
    edges = sites.voronoi(output='edges', clip=clip)

    assert [cell.to_wkb() for cell in default_cells] == [
        cell.to_wkb() for cell in polygon_cells
    ]
    assert len(polygon_cells) == 3
    assert len(edges) == 3

    rows = gm.GeometryArray([sites, None, sites])
    grouped_edges = rows.voronoi(output='edges', clip=clip)
    assert grouped_edges.offsets.tolist() == [0, 3, 3, 6]
    assert [edge.to_wkb() for edge in grouped_edges[0]] == [
        edge.to_wkb() for edge in edges
    ]
    assert grouped_edges[1] is None
    assert grouped_edges.is_missing.tolist() == [False, True, False]
    assert [edge.to_wkb() for edge in grouped_edges[2]] == [
        edge.to_wkb() for edge in edges
    ]


def test_voronoi_metric_follows_space_and_tolerance_does_not_snap_sites() -> None:
    planar = gm.Space(crs=4326, model='planar')
    planar_sites = gm.MultiPoint([(0, 0), (2, 0), (1, 2)], space=planar)
    planar_clip = gm.box(-1, -1, 3, 3, space=planar)
    natural = planar_sites.voronoi(clip=planar_clip)
    cartesian = planar_sites.voronoi(metric='cartesian', clip=planar_clip)
    broad_accuracy = planar_sites.voronoi(
        metric='cartesian',
        tolerance=1.0e20,
        clip=planar_clip,
    )

    assert [cell.to_wkb() for cell in natural] == [cell.to_wkb() for cell in cartesian]
    assert len(broad_accuracy) == len(planar_sites)
    assert all(
        gm.covers(cell, site)
        for cell, site in zip(broad_accuracy, planar_sites, strict=True)
    )

    spherical = gm.Space(crs=4326, model='spherical')
    spherical_sites = gm.MultiPoint(
        [(0, 0), (120, 0), (-120, 0), (0, 80)],
        space=spherical,
    )
    spherical_cells = spherical_sites.voronoi(
        metric=gm.Sphere(radius=1_000_000.0),
        tolerance=1.0e8,
    )
    assert len(spherical_cells) == len(spherical_sites)
    assert all(
        gm.covers(cell, site)
        for cell, site in zip(spherical_cells, spherical_sites, strict=True)
    )

    chart = gm.Space(crs=4326, model='chart')
    chart_sites = gm.MultiPoint([(0, 0), (2, 0), (1, 2)], space=chart)
    with pytest.raises(gm.GeometryError):
        chart_sites.voronoi()


@pytest.mark.parametrize(
    ('delta', 'tolerance', 'pair', 'bound'),
    [
        pytest.param(1e-7, None, (0, 3), 0.05, id='automatic-near-semicircle'),
        pytest.param(1e-5, 0.001, (2, 3), 0.0005, id='tight-near-semicircle'),
        pytest.param(1e-4, 1e-5, (2, 3), 5e-6, id='explicit-refines-ordinary-edge'),
        pytest.param(1e-4, None, (2, 3), 0.001, id='ordinary-encoding'),
    ],
)
def test_spherical_voronoi_retains_the_labelled_bisector(
    delta: float, tolerance: float | None, pair: tuple[int, int], bound: float
) -> None:
    radius = 6_371_000.0
    space = gm.Space(crs='+proj=longlat +R=6371000 +type=crs', model='spherical')
    vertices = [(0.0, 30.0), (90.0, 30.0), (180.0, 30.0), (-90.0, 30.0 + delta)]
    sites = gm.MultiPoint(vertices, space=space)
    cells = sites.voronoi(tolerance=tolerance)
    interfaces = sites.voronoi(output='edges', tolerance=tolerance)
    assert all(gm.contains(cell, site) for cell, site in zip(cells, sites, strict=True))
    assert len(interfaces) == 6

    def segments(coordinates):
        return {frozenset(edge) for edge in itertools.pairwise(coordinates)}

    # Identify the edge from both public recipient rings, not from the
    # nearest-site calculation that will judge it.
    a, b = pair
    common = segments(cells[a].exterior.coords) & segments(cells[b].exterior.coords)
    (edge,) = [edge for edge in interfaces if segments(edge.coords) == common]
    if delta == 1e-4 and tolerance is None:
        # A nearly semicircular arc in this control fits the ordinary target
        # without a waypoint. Do not make refinements unconditional.
        assert len(edge.coords) == 2

    def unit(vector):
        return vector / np.linalg.norm(vector)

    def ray(lon, lat):
        # Form the radial component from angular distance to the pole,
        # without rounding a nearly polar latitude to a radian right angle.
        longitude = math.radians(lon)
        polar_distance = math.radians(90.0 - abs(lat))
        horizontal = math.sin(polar_distance)
        return np.array([
            math.cos(longitude) * horizontal,
            math.sin(longitude) * horizontal,
            math.copysign(math.cos(polar_distance), lat),
        ])

    generators = [ray(*xy) for xy in vertices]
    normal = unit(generators[a] - generators[b])
    points = [ray(*xy) for xy in edge.coords]
    for start, end in itertools.pairwise(points):
        # Normalized chord midpoint is also the midpoint of the represented
        # minor arc. Its distance to the *infinite* ideal bisector is a lower
        # bound on displacement from the ideal labelled interface.
        middle = unit(start + end)
        displacement = radius * abs(math.asin(middle @ normal))
        assert displacement < bound
        distances = [
            radius
            * math.atan2(
                np.linalg.norm(np.cross(middle, generator)), middle @ generator
            )
            for generator in generators
        ]
        assert max(distances[a], distances[b]) - min(distances) < 2 * bound

    if tolerance is None:
        assert [cell.to_wkb() for cell in sites.voronoi()] == [
            cell.to_wkb() for cell in cells
        ]
    else:
        rows = gm.GeometryArray([None, sites])
        missing, packed = rows.voronoi(output='edges', tolerance=tolerance)
        assert missing is None
        assert packed is not None
        assert [line.to_wkb() for line in packed] == [
            line.to_wkb() for line in interfaces
        ]


def test_spherical_voronoi_clips_the_same_conditioned_interface_for_both_recipients() -> (
    None
):
    space = gm.Space(crs=4326, model='spherical')
    sites = gm.MultiPoint(
        [(0.0, 30.0), (90.0, 30.0), (180.0, 30.0), (-90.0, 30.0000001)],
        space=space,
    )
    clip = gm.Polygon([(-50, -5), (-40, -5), (-40, 5), (-50, 5)], space=space)

    cells = sites.voronoi(clip=clip, tolerance=0.0)
    (edge,) = sites.voronoi(output='edges', clip=clip, tolerance=0.0)
    assert [cell.is_empty for cell in cells] == [False, True, True, False]
    assert gm.covers(cells[0], gm.Point(-42.0, 0.0, space=space))
    assert gm.covers(cells[3], gm.Point(-48.0, 0.0, space=space))
    assert gm.relate_pattern(cells[0], cells[3], 'F********')
    assert gm.equals(gm.intersection(cells[0], cells[3]), edge)
    assert sum(cell.area for cell in cells) == pytest.approx(clip.area, rel=1e-12)


@pytest.mark.parametrize('frontend', ['scalar', 'packed'])
def test_collinear_voronoi_edges_ignore_repeated_closing_vertex(frontend: str) -> None:
    sites = gm.MultiPoint([(-1, -1), (1, 1)])
    clip = gm.from_wkt('POLYGON ((0 0, 2 0, 2 -1, 0 -1, 0 0, 0 0))')
    assert clip.is_valid

    edges = (
        sites.voronoi(output='edges', clip=clip)
        if frontend == 'scalar'
        else gm.GeometryArray([sites]).voronoi(output='edges', clip=clip)[0]
    )
    assert len(edges) == 1
    assert gm.equals(edges[0], gm.from_wkt('LINESTRING (0 0, 1 -1)'))


@pytest.mark.parametrize('output', ['polygons', 'edges'])
def test_planar_geographic_voronoi_storage_matches_grouped_public_output(
    output: str,
) -> None:
    sites = gm.from_wkt(
        'MULTIPOINT ((170 0), (-170 0), (-170 10), (170 8))',
        crs=4326,
        model='planar',
    )
    clip = gm.from_wkt(
        'POLYGON ((160 -10, 200 -10, 200 20, 160 20, 160 -10))',
        crs=4326,
        model='planar',
    )

    scalar = sites.voronoi(output=output, clip=clip)
    grouped = gm.GeometryArray([sites, None, sites]).voronoi(
        output=output,
        clip=clip,
    )

    scalar_wkb = [geometry.to_wkb() for geometry in scalar]
    assert grouped.offsets.tolist() == [0, len(scalar), len(scalar), 2 * len(scalar)]
    assert [geometry.to_wkb() for geometry in grouped[0]] == scalar_wkb
    assert grouped[1] is None
    assert grouped.is_missing.tolist() == [False, True, False]
    assert [geometry.to_wkb() for geometry in grouped[2]] == scalar_wkb


@pytest.mark.parametrize('carrier', ['multipart', 'collection'])
@pytest.mark.parametrize('frontend', ['scalar', 'packed'])
def test_cocircular_faces_share_one_vertex_for_every_site_order(
    carrier: str, frontend: str
) -> None:
    sites = [(22.0, -61.0), (62.0, -19.0), (-22.0, 61.0), (-62.0, 19.0)]
    diagrams = set()
    for order in itertools.permutations(sites):
        source: gm.Geometry = gm.MultiPoint(order)
        if carrier == 'collection':
            source = gm.GeometryCollection([source])
        edges = (
            source.voronoi(
                output='edges',
            )
            if frontend == 'scalar'
            else gm.GeometryArray([source]).voronoi(
                output='edges',
            )[0]
        )
        assert len(edges) == 4
        assert all((0.0, 0.0) in list(edge.coords) for edge in edges)
        diagrams.add(tuple(edge.to_wkt() for edge in edges))
    assert len(diagrams) == 1


@pytest.mark.parametrize('carrier', ['multipart', 'collection'])
@pytest.mark.parametrize('frontend', ['scalar', 'packed'])
@pytest.mark.parametrize(
    'holes',
    [
        [(-1, -1, 1, 1)],  # isolated child face
        [(-12, -1, 12, 1)],  # crossed by multiple Voronoi edges
        [(-6, -6, 6, 6)],  # nested beneath the owning cell face
        [(-13, -13, -8, -8), (8, -13, 13, -8)],  # disconnected children
    ],
    ids=['isolated', 'crossed', 'nested-face', 'disconnected'],
)
def test_shared_arrangement_preserves_clip_holes(
    carrier: str, frontend: str, holes: list[tuple[int, int, int, int]]
) -> None:
    clip: gm.Geometry = gm.box(-20, -20, 20, 20)
    for hole in holes:
        clip = gm.difference(clip, gm.box(*hole))
    source: gm.Geometry = gm.MultiPoint([(-10, -10), (10, -10), (0, 10)])
    if carrier == 'collection':
        source = gm.GeometryCollection([source])
    cells = (
        source.voronoi(output='polygons', clip=clip)
        if frontend == 'scalar'
        else gm.GeometryArray([source]).voronoi(output='polygons', clip=clip)[0]
    )
    _partition(cells, clip)


def test_reciprocal_sites_use_actual_nonrectangular_clip() -> None:
    clip = gm.Polygon([(0, 0), (3, 0), (3, 1.5), (1.5, 1.5), (1.5, 3), (0, 3), (0, 0)])
    cells = gm.MultiPoint([(0, 0), (1e150, 0), (0, 1e-150)]).voronoi(
        output='polygons', clip=clip
    )
    _partition(cells, clip)


@pytest.mark.parametrize('site_count', [10, 100, 1_000])
def test_convex_quad_clip_keeps_every_cell_valid_at_site_count(
    site_count: int,
) -> None:
    rng = random.Random(7)
    sites = [(rng.uniform(0, 1_000), rng.uniform(0, 1_000)) for _ in range(site_count)]
    clip = gm.Polygon([(50, 50), (950, 120), (900, 900), (120, 850), (50, 50)])
    cells = gm.MultiPoint(sites).voronoi(output='polygons', clip=clip)
    assert cells
    assert all(cell.is_valid for cell in cells)


def test_tolerance_grid_never_overflows_at_finite_extremes() -> None:
    extent = 1.0e150
    sites = gm.MultiPoint([(-extent, 0), (extent, 0)])
    clip = gm.box(-extent, -1, extent, 1)

    edges = sites.voronoi(output='edges', tolerance=1.0, clip=clip)

    assert len(edges) == 1
    assert gm.equals(edges[0], gm.LineString([(0.0, -1.0), (0.0, 1.0)]))


def test_voronoi_tolerance_keeps_strict_radius_boundary_sites() -> None:
    sites = gm.MultiPoint([(0.0, 0.0), (0.0, 1.0)])
    without_tolerance = sites.voronoi(output='polygons', tolerance=0.0)
    at_boundary = sites.voronoi(output='polygons', tolerance=1.0)

    assert len(at_boundary) == 2
    assert [cell.to_wkb() for cell in at_boundary] == [
        cell.to_wkb() for cell in without_tolerance
    ]


def test_voronoi_tolerance_never_snaps_distinct_sites() -> None:
    sites = gm.MultiPoint([(0.0, 1.0), (0.0, 1.0e20)])
    original = sites.to_wkb()
    cells = sites.voronoi(output='polygons', tolerance=1.0e20)

    assert len(cells) == 2
    assert sites.to_wkb() == original


def test_voronoi_tolerance_preserves_4097_equal_x_sparse_y_sites() -> None:
    sites = gm.MultiPoint([(0.0, 2.0 * index) for index in range(4_097)])
    without_tolerance = sites.voronoi(output='polygons', tolerance=0.0)
    sparse_y = sites.voronoi(output='polygons', tolerance=1.0)

    assert len(sparse_y) == 4_097
    assert [cell.to_wkb() for cell in sparse_y] == [
        cell.to_wkb() for cell in without_tolerance
    ]


@pytest.mark.parametrize('exponent', [76, 77, 100, 153, 154])
def test_reciprocal_concave_hull_covers_every_input_site(exponent: int) -> None:
    x = 10.0**exponent
    y = 10.0**-exponent
    sites = [(0, 0), (4 * x, 0), (4 * x, 4 * y), (0, 4 * y), (2 * x, 2 * y)]
    hull = gm.MultiPoint(sites).concave_hull(concavity=0)
    assert hull.is_valid
    assert all(gm.covers(hull, gm.Point(*site)) for site in sites)
    if exponent == 100:
        assert hull.area == 12.0


@pytest.mark.parametrize('exponent', [*range(150, 161), *range(-160, -149)])
def test_uniform_scale_voronoi_partition_has_no_arrangement_gap(exponent: int) -> None:
    side = 10.0**exponent
    sites = [(0, 0), (side, 0), (side, side), (0, side), (side / 2, side / 2)]
    envelope = gm.box(0, 0, side, side)
    cells = gm.MultiPoint(sites).voronoi(output='polygons', clip=envelope)
    merged = gm.union_all(cells)
    assert gm.covers(merged, envelope)
    assert gm.covers(envelope, merged)
    assert gm.difference(envelope, merged).is_empty
    for left, right in combinations(cells, 2):
        assert gm.relate_pattern(left, right, 'F********')


@pytest.mark.parametrize(
    ('sites', 'expected'),
    [
        (
            'MULTIPOINT ((0 0), (4 0))',
            [
                'POLYGON ((-2 -2, 2 -2, 2 2, -2 2, -2 -2))',
                'POLYGON ((2 -2, 6 -2, 6 2, 2 2, 2 -2))',
            ],
        ),
        (
            'MULTIPOINT ((0 0), (1 0), (5 0))',
            [
                'POLYGON ((-2.5 -2.5, 0.5 -2.5, 0.5 2.5, -2.5 2.5, -2.5 -2.5))',
                'POLYGON ((0.5 -2.5, 3 -2.5, 3 2.5, 0.5 2.5, 0.5 -2.5))',
                'POLYGON ((3 -2.5, 7.5 -2.5, 7.5 2.5, 3 2.5, 3 -2.5))',
            ],
        ),
        (
            'LINESTRING (0 0, 3 4)',
            [
                'POLYGON ((-2 -2, 5 -2, 5 -0.625, -2 4.625, -2 -2))',
                'POLYGON ((-2 4.625, 5 -0.625, 5 6, -2 6, -2 4.625))',
            ],
        ),
    ],
)
def test_collinear_sites_split_the_frame_at_their_bisectors(
    sites: str, expected: list[str]
) -> None:
    # The cells are the strips between consecutive perpendicular bisectors
    # (x = 2; x = 0.5 and x = 3; the line 3x + 4y = 12.5), cut from the padded
    # frame of half the larger span.
    cells = gm.from_wkt(sites).voronoi(
        output='polygons',
    )
    assert cells.to_wkt() == expected
    frame = gm.union_all(cells)
    assert frame.area == sum(cell.area for cell in cells)
    assert gm.equals(frame, frame.envelope())
    for site in gm.from_wkt(sites).unique_points().parts:
        assert sum(gm.covers(cell, site) for cell in cells) == 1


def test_collinear_sites_follow_the_envelope_and_polygon_clips() -> None:
    diagonal = gm.MultiPoint([(0, 0), (4, 2)])
    diagonal_clip = gm.box(0, 0, 4, 2)
    assert diagonal.voronoi(output='polygons', clip=diagonal_clip).to_wkt() == [
        'POLYGON ((0 0, 2.5 0, 1.5 2, 0 2, 0 0))',
        'POLYGON ((1.5 2, 2.5 0, 4 0, 4 2, 1.5 2))',
    ]
    horizontal = gm.MultiPoint([(0, 0), (4, 0)])
    horizontal_clip = gm.box(0, -1, 4, 1)
    horizontal_cells = horizontal.voronoi(output='polygons', clip=horizontal_clip)
    assert len(horizontal_cells) == 2
    _partition(horizontal_cells, horizontal_clip)
    holed = gm.from_wkt(
        'POLYGON ((-2 -2, 6 -2, 6 2, -2 2, -2 -2), (1.5 -1, 2.5 -1, 2.5 1, 1.5 1, 1.5 -1))'
    )
    cells = gm.MultiPoint([(0, 0), (4, 0)]).voronoi(output='polygons', clip=holed)
    assert [cell.area for cell in cells] == [15.0, 15.0]
    assert gm.equals(gm.union_all(cells), holed)


def test_voronoi_accepts_multipolygon_clip() -> None:
    sites = gm.MultiPoint([(-2, 0), (2, 0)])
    clip = gm.MultiPolygon([gm.box(-3, -2, -1, 2), gm.box(1, -2, 3, 2)])

    cells = sites.voronoi(clip=clip)

    assert len(cells) == 2
    assert gm.equals(gm.union_all(cells), clip)
    assert all(cell.is_valid for cell in cells)


def test_a_lone_site_owns_the_whole_clip_polygon() -> None:
    clip = gm.box(0, 0, 3, 3)
    assert gm.Point(1, 1).voronoi(output='polygons', clip=clip).to_wkt() == [
        clip.to_wkt()
    ]
    # A one-site diagram over its degenerate default Planar domain retains one
    # typed empty cell rather than dropping the distinct generator.
    default_cell = gm.Point(1, 1).voronoi(output='polygons')
    assert len(default_cell) == 1
    assert default_cell[0].geometry_type == 'Polygon'
    assert default_cell[0].is_empty
