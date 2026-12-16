"""H3 and S2 discrete global grids — cells, boundaries, coverage,
exact membership predicates, compaction, and antimeridian-aware bounds.
"""

import copy
import math
import operator
import os
import pickle
import subprocess
import sys
import textwrap
from itertools import pairwise
from typing import Any, cast

import gometry as gm
import numpy as np
import pytest
from gometry import _lib

from tests._support import h3_oracle


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_h3_bounding_cell_uses_selected_interior(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    clockwise = gm.Polygon([(10, 10), (10, 11), (11, 11), (11, 10)])
    complement = clockwise.with_space(space, interior='left')
    small = clockwise.with_space(space, interior='smaller')
    for source in (complement, gm.GeometryArray([None, complement, small])):
        with pytest.raises(gm.GeometryError, match='no single H3'):
            gm.h3_bounding_cell(source)
    cell = gm.h3_bounding_cell(small)
    assert cell.token == '8258e7fffffffff'
    assert gm.h3_bounding_cell(gm.GeometryArray([None, small])) == cell
    if model == 'spherical':
        assert gm.covers(cell.polygon, small)


def test_h3_bounding_cell_keeps_the_literal_planar_span() -> None:
    planar = gm.Space(crs=4326, model='planar')
    turn = gm.LineString([(190, 10), (550, 10)], space=planar)
    with pytest.raises(gm.GeometryError, match='no single H3'):
        gm.h3_bounding_cell(turn)
    tight = gm.LineString([(190, 10), (191, 10)], space=planar)
    assert gm.h3_bounding_cell(tight) == gm.h3_bounding_cell((-170, 10, -169, 10))
    wrapped = gm.LineString([(179, 10), (181, 10)], space=planar)
    assert gm.h3_bounding_cell(wrapped).token == '805bfffffffffff'


def test_h3_point_cell_and_boundary() -> None:
    cell = gm.H3Cell(21.0, 52.0, resolution=7)
    geometry_cell = gm.H3Cell(
        gm.Point(21.0, 52.0, space=gm.Space(crs=4326)), resolution=7
    )
    projected_cell = gm.H3Cell(
        gm.Point(21.0, 52.0, space=gm.Space(crs=4326)).to_space(
            gm.Space(crs=32634, model='planar')
        ),
        resolution=7,
    )
    cells = gm.h3_cells([21.0, 22.0], [52.0, 53.0], resolution=7)
    projected_cells = gm.h3_cells([21.0, 22.0], [52.0, 53.0], resolution=7)
    boundary = cell.polygon
    assert cell.resolution == 7
    assert cell.id > 0
    assert int(cell) == cell.id
    assert operator.index(cell) == cell.id
    assert str(geometry_cell) == str(cell)
    assert str(projected_cell) == str(cell)
    assert isinstance(cells, gm.CellArray)
    assert [str(value) for value in projected_cells] == [str(value) for value in cells]
    assert len(cells) == 2
    assert all(isinstance(value, gm.H3Cell) for value in cells)
    assert str(cell)
    assert boundary.geometry_type == 'Polygon'
    assert boundary.crs == gm.CRS('OGC:CRS84')
    assert cell.parent(6).resolution == 6
    assert len(cell.parent(6).children(7)) == 7
    disk = cell.grid_disk(0)
    assert isinstance(disk, gm.CellArray)
    assert cell in disk
    ring = cell.grid_ring(1)
    assert isinstance(ring, gm.CellArray)
    assert len(ring) == 6
    assert cell.grid_distance(ring[0]) == 1
    assert cell.grid_distance(ring[0].id) == 1
    assert cell.grid_distance(str(ring[0])) == 1
    assert list(cell.grid_path(ring[0])) == [cell, ring[0]]
    assert list(cell.grid_path(ring[0].id)) == [cell, ring[0]]
    assert list(cell.grid_path(str(ring[0]))) == [cell, ring[0]]
    assert {cell, geometry_cell, ring[0]} == {cell, ring[0]}
    assert hash(cell) == hash(geometry_cell)
    assert (
        gm.CellArray([str(cell)], type=gm.H3Cell).polygon[0].to_wkt()
        == boundary.to_wkt()
    )
    assert (
        gm.CellArray([cell.id], type=gm.H3Cell).polygon[0].to_wkt() == boundary.to_wkt()
    )
    np.testing.assert_array_equal(np.asarray(cells, copy=False), cells.to_numpy())
    np.testing.assert_array_equal(np.asarray(cells, copy=True), cells.to_numpy())
    with pytest.raises(ValueError, match='without copying'):
        np.asarray(cells[[1, 0]], copy=False)
    with pytest.raises(ValueError, match='without copying'):
        np.asarray(cells, dtype=object, copy=False)
    with pytest.raises(TypeError, match='lat must not be provided'):
        gm.H3Cell(gm.Point(21.0, 52.0, space=gm.Space(crs=4326)), 52.0, resolution=7)


def test_h3_traversal_max_cells_is_an_explicit_output_cap() -> None:
    cell = gm.H3Cell('872830828ffffff')
    neighbor = cell.grid_ring(1)[0]

    assert len(cell.grid_disk(1, max_cells=7)) == 7
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        cell.grid_disk(1, max_cells=6)
    assert len(cell.grid_disk(1, max_cells=None)) == 7

    assert len(cell.grid_ring(1, max_cells=6)) == 6
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        cell.grid_ring(1, max_cells=5)

    assert len(cell.grid_path(neighbor, max_cells=2)) == 2
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        cell.grid_path(neighbor, max_cells=1)

    for method, argument in (
        (cell.grid_disk, 1),
        (cell.grid_ring, 1),
        (cell.grid_path, neighbor),
    ):
        for invalid in (0, -1):
            with pytest.raises(gm.GeometryError, match='max_cells'):
                method(argument, max_cells=invalid)


def test_h3_pentagon_traversal_charges_actual_returned_cells() -> None:
    pentagon = gm.H3Cell('81083ffffffffff')
    assert len(pentagon.grid_ring(1, max_cells=5)) == 5
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        pentagon.grid_ring(1, max_cells=4)

    # At resolution 1, k=50 reaches all 842 cells although the generic disk
    # upper bound is 7,651. The public cap follows actual visible output.
    assert len(pentagon.grid_disk(50, max_cells=842)) == 842
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        pentagon.grid_disk(50, max_cells=841)

    # Distortion also shortens rings: k=10 returns 50 against an upper bound
    # of 60.
    assert len(pentagon.grid_ring(10, max_cells=50)) == 50
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        pentagon.grid_ring(10, max_cells=49)


def test_h3_finite_graph_radius_is_classified_before_native_width() -> None:
    class IndexRadius:
        def __init__(self, value: int) -> None:
            self.value = value
            self.calls = 0

        def __index__(self) -> int:
            self.calls += 1
            return self.value

    cell = gm.H3Cell('8003fffffffffff')
    all_cells = set(gm.h3_base_cells())
    assert len(all_cells) == 122
    for radius in (121, 1 << 100):
        request = IndexRadius(radius)
        assert set(cell.grid_disk(request, max_cells=122)) == all_cells
        assert request.calls == 1
        with pytest.raises(gm.ResourceLimitError, match='max_cells') as excinfo:
            cell.grid_disk(radius, max_cells=121)
        assert excinfo.value.parameter == 'max_cells'
        assert excinfo.value.limit == 121
    for radius in (122, 1 << 100):
        request = IndexRadius(radius)
        assert len(cell.grid_ring(request, max_cells=1)) == 0
        assert request.calls == 1

    # A planar size hint of 127 does not prove all 122 cells have been reached.
    partial = cell.grid_disk(6, max_cells=91)
    assert len(partial) == 91
    assert set(partial) < all_cells

    high_resolution = gm.h3_pentagons(15)[0]
    assert len(high_resolution.grid_ring(1 << 100, max_cells=1)) == 0
    with pytest.raises(gm.ResourceLimitError, match='max_cells') as excinfo:
        high_resolution.grid_disk(1 << 100, max_cells=1)
    assert excinfo.value.parameter == 'max_cells'
    assert excinfo.value.limit == 1


def test_h3_discarded_fast_ring_prefix_does_not_spend_output_budget() -> None:
    cell = gm.H3Cell('8003fffffffffff')
    expected = set(cell.grid_ring(4, max_cells=None))
    assert len(expected) == 18
    assert set(cell.grid_ring(4, max_cells=18)) == expected
    with pytest.raises(gm.ResourceLimitError, match='max_cells') as excinfo:
        cell.grid_ring(4, max_cells=17)
    assert excinfo.value.limit == 17


def test_h3_pentagon_two_hop_path_and_budget() -> None:
    origin = gm.H3Cell('870800002ffffff')
    destination = gm.H3Cell('870800004ffffff')
    assert origin.grid_distance(origin) == 0
    assert list(origin.grid_path(origin, max_cells=1)) == [origin]
    assert origin.grid_distance(destination) == 2
    path = list(origin.grid_path(destination, max_cells=3))
    assert len(path) == 3
    assert path[0] == origin
    assert path[-1] == destination
    assert all(right in left.neighbors for left, right in pairwise(path))
    with pytest.raises(gm.ResourceLimitError, match='max_cells') as excinfo:
        origin.grid_path(destination, max_cells=2)
    assert excinfo.value.parameter == 'max_cells'
    assert excinfo.value.limit == 2


def test_h3_base_cell_path_and_wide_disk_radius() -> None:
    origin = gm.H3Cell('8001fffffffffff')
    destination = gm.H3Cell('800dfffffffffff')
    assert origin.grid_distance(destination) == 2
    route = list(origin.grid_path(destination, max_cells=3))
    assert route[0] == origin and route[-1] == destination
    assert len(route) == 3
    assert all(right in left.neighbors for left, right in pairwise(route))

    distant = gm.H3Cell('80f3fffffffffff')
    expected = next(k for k in range(122) if distant in origin.grid_ring(k))
    assert expected > 2
    path = list(origin.grid_path(distant, max_cells=expected + 1))
    assert len(path) == expected + 1
    assert path[0] == origin and path[-1] == distant
    assert all(right in left.neighbors for left, right in pairwise(path))
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        origin.grid_path(distant, max_cells=expected)

    class IndexRadius:
        def __init__(self) -> None:
            self.calls = 0

        def __index__(self) -> int:
            self.calls += 1
            return 1 << 32

    request = IndexRadius()
    high_resolution = gm.h3_pentagons(15)[0]
    with pytest.raises(gm.ResourceLimitError, match='max_cells') as excinfo:
        high_resolution.grid_disk(request, max_cells=1)
    assert excinfo.value.parameter == 'max_cells'
    assert excinfo.value.limit == 1
    assert request.calls == 1


def test_h3_pair_errors_identify_local_limit_and_resolution() -> None:
    origin = gm.H3Cell('870800002ffffff')
    distant = gm.H3Cell('872830828ffffff')
    for method in (origin.grid_distance, origin.grid_path):
        with pytest.raises(gm.GeometryError, match='local traversal'):
            method(distant)
        with pytest.raises(gm.GeometryError, match='resolution'):
            method(gm.H3Cell('8001fffffffffff'))
        with pytest.raises(gm.ParseError):
            method('not-a-cell')


@pytest.mark.parametrize('method_name', ['grid_disk', 'grid_ring'])
def test_h3_radius_keeps_integer_provider_errors(method_name: str) -> None:
    failure = RuntimeError('radius provider failed')

    class BrokenRadius:
        def __index__(self) -> int:
            raise failure

    method = getattr(gm.H3Cell('8003fffffffffff'), method_name)
    with pytest.raises(RuntimeError) as excinfo:
        method(BrokenRadius())
    assert excinfo.value is failure
    with pytest.raises(TypeError):
        method(True)
    with pytest.raises(gm.GeometryError, match='non-negative'):
        method(-1)


@pytest.mark.parametrize('operation', ['grid_disk', 'grid_ring', 'grid_path'])
def test_h3_traversal_large_output_bounds_and_integer_protocol(operation: str) -> None:
    class IndexLimit:
        def __init__(self, value: int) -> None:
            self.value = value
            self.calls = 0

        def __index__(self) -> int:
            self.calls += 1
            return self.value

    cell = gm.H3Cell('872830828ffffff')
    method = getattr(cell, operation)
    argument = cell.grid_ring(1)[0] if operation == 'grid_path' else 1
    expected = list(method(argument, max_cells=None))
    assert len(expected) > 1
    for value in (1 << 63, 1 << 100):
        limit = IndexLimit(value)
        assert list(method(argument, max_cells=limit)) == expected
        assert limit.calls == 1
    for invalid in (0, -(1 << 100)):
        with pytest.raises(gm.GeometryError, match='max_cells') as excinfo:
            method(argument, max_cells=invalid)
        assert excinfo.value.param == 'max_cells'
        assert excinfo.value.value == invalid
    with pytest.raises(TypeError, match='max_cells'):
        method(argument, max_cells=True)

    failure = RuntimeError('traversal limit provider failed')

    class RaisingLimit:
        def __index__(self) -> int:
            raise failure

    with pytest.raises(
        RuntimeError, match='traversal limit provider failed'
    ) as excinfo:
        method(argument, max_cells=RaisingLimit())
    assert excinfo.value is failure


@pytest.mark.skipif(
    sys.platform != 'linux',
    reason='large-radius allocation regression needs Linux RLIMIT_AS',
)
@pytest.mark.skipif(
    'ASAN_OPTIONS' in os.environ,
    reason='ASan shadow mappings are incompatible with the address-space limit',
)
def test_h3_large_grid_radius_honors_budget_and_resolution_in_child() -> None:
    script = textwrap.dedent(
        """
        import resource

        limit = 4 * 1024**3
        _, hard = resource.getrlimit(resource.RLIMIT_AS)
        if hard != resource.RLIM_INFINITY:
            limit = min(limit, hard)
        if limit < 1024**3:
            print('SKIP: address-space limit is below 1 GiB', flush=True)
            raise SystemExit(77)
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))

        import gometry as gm

        pentagon = gm.h3_pentagons(0)[0]
        try:
            pentagon.grid_disk(13_780_510, max_cells=1)
        except gm.ResourceLimitError as error:
            assert 'max_cells' in str(error)
        else:
            raise AssertionError('the one-cell disk budget must reject this disk')

        high_resolution_pentagon = gm.h3_pentagons(15)[0]
        try:
            high_resolution_pentagon.grid_disk(13_780_510, max_cells=1)
        except gm.ResourceLimitError as error:
            assert 'max_cells' in str(error)
        else:
            raise AssertionError(
                'the one-cell high-resolution disk budget must reject this disk'
            )

        disk = pentagon.grid_disk(13_780_510, max_cells=None)
        ring = pentagon.grid_ring(13_780_510, max_cells=1)
        print(len(disk), len(ring))
        """
    )
    try:
        result = subprocess.run(
            [sys.executable, '-B', '-c', script],
            capture_output=True,
            text=True,
            timeout=8,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        pytest.fail(f'large-radius H3 child exceeded its bound: {error}')
    if result.returncode == 77 and result.stdout.startswith(
        'SKIP: address-space limit is below 1 GiB\n'
    ):
        pytest.skip(result.stdout.strip())
    assert result.returncode == 0, (
        f'large-radius H3 child failed with {result.returncode}:\n'
        f'stdout={result.stdout!r}\nstderr={result.stderr!r}'
    )
    assert result.stdout.splitlines() == ['122 0']


def test_h3_polygon_coverage() -> None:
    polygon = gm.box(20.99, 51.99, 21.01, 52.01, space=gm.Space(crs=4326))
    coverage = gm.h3_cover(polygon, resolution=7)
    projected = polygon.to_space(gm.Space(crs=32634, model='planar'))
    projected_coverage = gm.h3_cover(projected, resolution=7)
    assert coverage
    assert set(map(str, projected_coverage)) == set(map(str, coverage))
    assert all(cell.resolution == 7 for cell in coverage)
    assert coverage[0] in coverage
    assert int(coverage[0]) in coverage
    assert str(coverage[0]) in coverage
    assert gm.H3Cell(30.0, 52.0, resolution=7) not in coverage
    assert coverage.polygon.crs == gm.CRS('OGC:CRS84')
    assert coverage.compact().uncompact(7).polygon.crs == gm.CRS('OGC:CRS84')
    assert isinstance(np.asarray(coverage, dtype=object)[0], gm.H3Cell)
    with pytest.raises(TypeError, match=r'ufunc|does not support'):
        np.add(coverage, coverage)
    center = gm.h3_cover(polygon, resolution=7, cell_rule='center')
    within = gm.h3_cover(polygon, resolution=7, cell_rule='within')
    bbox = gm.h3_cover(polygon, resolution=7, cell_rule='bbox')
    explicit_overlap = gm.h3_cover(polygon, resolution=7, cell_rule='overlap')
    assert [cell.id for cell in coverage] == [cell.id for cell in explicit_overlap]
    assert set(map(str, within)) <= set(map(str, center))
    assert set(map(str, center)) <= set(map(str, coverage))
    assert set(map(str, coverage)) <= set(map(str, bbox))
    for unknown in ('intersects', 'contains', 'bbox_overlap'):
        with pytest.raises(ValueError, match='cell_rule'):
            gm.h3_cover(polygon, resolution=7, cell_rule=cast('Any', unknown))
    points = gm.points([21.0, 30.0], [52.0, 52.0], space=gm.Space(crs=4326))
    np.testing.assert_array_equal(gm.contains(polygon, points), [True, False])
    np.testing.assert_array_equal(
        gm.contains(projected, points.to_space(gm.Space(crs=32634, model='planar'))),
        [True, False],
    )
    membership_points = gm.points(
        [21.0, 21.005, 21.02, 30.0],
        [52.0, 51.995, 52.0, 52.0],
        space=gm.Space(crs=4326),
    )
    expected_contains = gm.contains(polygon, membership_points)
    np.testing.assert_array_equal(expected_contains, [True, True, False, False])
    crossing = gm.LineString([(20.98, 52.0), (21.02, 52.0)], space=gm.Space(crs=4326))
    assert not gm.contains(polygon, crossing)
    assert gm.intersects(polygon, crossing)
    other = gm.box(21.99, 51.99, 22.01, 52.01, space=gm.Space(crs=4326))
    multipolygon = gm.MultiPolygon([polygon, other], space=gm.Space(crs=4326))
    multi_coverage = gm.h3_cover(multipolygon, resolution=7)
    single_cells = set(map(str, coverage)) | set(
        map(str, gm.h3_cover(other, resolution=7))
    )
    assert set(map(str, multi_coverage)) == single_cells
    np.testing.assert_array_equal(
        gm.contains(
            multipolygon,
            gm.points([21.0, 22.0, 21.5], [52.0, 52.0, 52.0], space=gm.Space(crs=4326)),
        ),
        [True, True, False],
    )


def test_h3_center_cover_ids_are_sorted_unique_and_repeatable() -> None:
    source = gm.box(-10.0, -10.0, 10.0, 10.0, space=gm.Space(crs=4326))
    cells = gm.h3_cover(source, resolution=3, cell_rule='center', max_cells=512)
    ids = cells.to_numpy().tolist()

    assert len(cells) >= 2
    assert ids == sorted(ids)
    assert len(ids) == len(set(ids))

    repeated = gm.h3_cover(source, resolution=3, cell_rule='center', max_cells=512)
    assert ids == repeated.to_numpy().tolist()


def test_h3_point_and_line_coverage_matches_other_grids() -> None:
    point = gm.Point(13.4, 52.5, space=gm.Space(crs=4326))
    line = gm.LineString([(13.4, 52.5), (13.55, 52.62)], space=gm.Space(crs=4326))
    for geom in (point, line):
        assert len(gm.h3_cover(geom, resolution=2, cell_rule='center')) == 0
        assert len(gm.h3_cover(geom, resolution=2, cell_rule='within')) == 0
        overlap = gm.h3_cover(geom, resolution=2, cell_rule='overlap')
        assert len(overlap) > 0
        assert len(gm.h3_cover(geom, resolution=2, cell_rule='bbox')) >= len(overlap)
        assert overlap[0] in overlap
    assert list(gm.h3_cover(point, resolution=2)) == [gm.H3Cell(point, resolution=2)]
    assert gm.contains(point, point)
    line_cov = gm.h3_cover(line, resolution=2)
    assert gm.covers(line, gm.Point(13.4, 52.5, space=gm.Space(crs=4326)))
    assert line_cov.to_polygon().geometry_type in ('Polygon', 'MultiPolygon')
    assert set(
        map(
            str,
            gm.h3_cover(
                line.to_space(gm.Space(crs=32634, model='planar')), resolution=2
            ),
        )
    ) == set(map(str, line_cov))


def test_h3_cover_line_endpoint_owners_named_regressions() -> None:
    """Line covers must include the H3 cell that owns each endpoint.

    Pre-fix: terminal-exclusive edge sampling + chord-proxy filtering omitted
    the owner of a line endpoint while ``covers(endpoint)`` stayed True
    (membership answers against the source).
    """
    # Mid-latitude long edge at res 2: terminal endpoint (10, -40).
    mid = gm.LineString([(-10.0, -40.0), (10.0, -40.0)], space=gm.Space(crs=4326))
    mid_tokens = {c.token for c in gm.h3_cover(mid, resolution=2)}
    assert '82d10ffffffffff' in mid_tokens
    assert gm.H3Cell(10.0, -40.0, resolution=2).token == '82d10ffffffffff'

    # Polar long edge at res 0: start endpoint (-50, 85) — chord proxy rejects
    # the spherical owner while ``to_cell`` assigns it.
    polar = gm.LineString([(-50.0, 85.0), (50.0, 85.0)], space=gm.Space(crs=4326))
    polar_tokens = {c.token for c in gm.h3_cover(polar, resolution=0)}
    assert '8003fffffffffff' in polar_tokens
    assert gm.H3Cell(-50.0, 85.0, resolution=0).token == '8003fffffffffff'
    assert '8001fffffffffff' in polar_tokens


def test_h3_bbox_covers_the_source_envelope() -> None:
    """BBox is the overlap cover of the source envelope, points and lines too."""
    for source, resolution in (
        (gm.Point(-170.0, 74.0, space=gm.Space(crs=4326)), 0),
        (gm.LineString([(-90.0, 85.0), (90.0, 85.0)], space=gm.Space(crs=4326)), 2),
        (gm.LineString([(-10.0, -40.0), (10.0, -40.0)], space=gm.Space(crs=4326)), 2),
        (
            gm.Polygon(
                [(0, -2), (4, 2), (2, 4), (-2, 0), (0, -2)], space=gm.Space(crs=4326)
            ),
            3,
        ),
    ):
        bbox = {
            cell.token for cell in gm.h3_cover(source, resolution, cell_rule='bbox')
        }
        envelope = {
            cell.token
            for cell in gm.h3_cover(source.envelope(), resolution, cell_rule='overlap')
        }
        assert bbox == envelope


def test_h3_cover_collinear_vertex_is_invariant_for_every_visible_rule() -> None:
    """Exact lift canonicalization may not change any public H3 rule set."""
    sparse = gm.LineString([(-90.0, 85.0), (90.0, 85.0)], space=gm.Space(crs=4326))
    dense = gm.LineString(
        [(-90.0, 85.0), (0.0, 85.0), (90.0, 85.0)], space=gm.Space(crs=4326)
    )
    for rule in ('center', 'within', 'overlap', 'bbox'):
        sparse_cells = {
            cell.token for cell in gm.h3_cover(sparse, resolution=2, cell_rule=rule)
        }
        dense_cells = {
            cell.token for cell in gm.h3_cover(dense, resolution=2, cell_rule=rule)
        }
        assert sparse_cells == dense_cells, rule
    assert len(gm.h3_cover(sparse, resolution=2, cell_rule='overlap')) == 9


def test_h3_cover_dense_collinear_band_is_stack_safe_and_four_corner_exact() -> None:
    """A dense affine ring must not recurse once per removable vertex."""
    west, south, east, north = -20.0, -2.0, 20.0, 2.0
    side_vertices = 1_000
    shell = [
        (west + (east - west) * index / (side_vertices - 1), south)
        for index in range(side_vertices)
    ]
    shell.extend(
        (east, south + (north - south) * index / (side_vertices - 1))
        for index in range(1, side_vertices)
    )
    shell.extend(
        (east - (east - west) * index / (side_vertices - 1), north)
        for index in range(1, side_vertices)
    )
    shell.extend(
        (west, north - (north - south) * index / (side_vertices - 1))
        for index in range(1, side_vertices - 1)
    )
    shell.append(shell[0])

    dense = gm.Polygon(shell, space=gm.Space(crs=4326))
    sparse = gm.box(west, south, east, north, space=gm.Space(crs=4326))
    for rule in ('center', 'within', 'overlap', 'bbox'):
        sparse_ids = {cell.token for cell in gm.h3_cover(sparse, 2, cell_rule=rule)}
        dense_ids = {cell.token for cell in gm.h3_cover(dense, 2, cell_rule=rule)}
        assert dense_ids == sparse_ids, rule


def test_h3_cover_superset_invariant_over_handwritten_corpus() -> None:
    """Every source point must lie in some returned cell.

    The source predicate can hold even when a discrete cell set omits the
    containing cell; this pins that defect class (mirror of the S2 invariant).
    Only the documented visible supersets, ``overlap`` and ``bbox``, are
    required to retain every covered-point owner. Probes always include every
    source vertex and both line endpoints.
    """
    chart = gm.Space(crs=4326, model='chart')
    corpus: list[tuple[gm.Geometry, int, list[gm.Point]]] = [
        (
            gm.LineString([(-2.0, -40.0), (2.0, -40.0)], space=gm.Space(crs=4326)),
            2,
            [
                gm.Point(-2.0, -40.0, space=gm.Space(crs=4326)),
                gm.Point(0.0, -40.0, space=gm.Space(crs=4326)),
                gm.Point(2.0, -40.0, space=gm.Space(crs=4326)),
            ],
        ),
        (
            gm.LineString([(-10.0, 85.0), (10.0, 85.0)], space=gm.Space(crs=4326)),
            0,
            [
                gm.Point(-10.0, 85.0, space=gm.Space(crs=4326)),
                gm.Point(0.0, 85.0, space=gm.Space(crs=4326)),
                gm.Point(10.0, 85.0, space=gm.Space(crs=4326)),
            ],
        ),
        (
            gm.LineString([(179.0, 0.0), (-179.0, 0.0)], space=chart),
            2,
            [
                gm.Point(179.0, 0.0, space=chart),
                gm.Point(180.0, 0.0, space=chart),
                gm.Point(-180.0, 0.0, space=chart),
                gm.Point(-179.0, 0.0, space=chart),
            ],
        ),
        (
            gm.LineString([(0.0, 80.0), (10.0, 85.0)], space=gm.Space(crs=4326)),
            2,
            [
                gm.Point(0.0, 80.0, space=gm.Space(crs=4326)),
                gm.Point(5.0, 82.5, space=gm.Space(crs=4326)),
                gm.Point(10.0, 85.0, space=gm.Space(crs=4326)),
            ],
        ),
        (
            gm.Polygon(
                [
                    (-5.0, -45.0),
                    (5.0, -45.0),
                    (5.0, -35.0),
                    (-5.0, -35.0),
                    (-5.0, -45.0),
                ],
                space=gm.Space(crs=4326),
            ),
            2,
            [
                gm.Point(0.0, -40.0, space=gm.Space(crs=4326)),
                gm.Point(-5.0, -45.0, space=gm.Space(crs=4326)),
                gm.Point(5.0, -35.0, space=gm.Space(crs=4326)),
                gm.Point(5.0, -45.0, space=gm.Space(crs=4326)),
                gm.Point(-5.0, -35.0, space=gm.Space(crs=4326)),
            ],
        ),
        (
            gm.Polygon(
                [
                    (-10.0, 80.0),
                    (10.0, 80.0),
                    (10.0, 85.0),
                    (-10.0, 85.0),
                    (-10.0, 80.0),
                ],
                space=gm.Space(crs=4326),
            ),
            1,
            [
                gm.Point(-10.0, 85.0, space=gm.Space(crs=4326)),
                gm.Point(10.0, 85.0, space=gm.Space(crs=4326)),
                gm.Point(0.0, 82.5, space=gm.Space(crs=4326)),
            ],
        ),
    ]
    for source, resolution, probes in corpus:
        for rule in ('overlap', 'bbox'):
            coverage = gm.h3_cover(source, resolution=resolution, cell_rule=rule)
            source_tokens = {c.token for c in coverage}
            for probe in probes:
                assert gm.covers(source, probe), f'{source!r} covers {probe!r}'
                owner = gm.H3Cell(probe.x, probe.y, resolution=resolution)
                assert owner.token in source_tokens, (
                    f'{rule}: {probe!r} owner {owner.token} not in cover for {source!r} '
                    f'res={resolution}; cover={sorted(source_tokens)}'
                )


def test_h3_set_utilities_compact_uncompact_children_count() -> None:
    parent = gm.H3Cell(21.0, 52.0, resolution=5)
    children = parent.children(6)
    assert len(gm.CellArray([parent, parent], type=gm.H3Cell).compact()) == 1
    assert list(children.compact()) == [parent]
    mixed = [f'{children[0].id:x}', children[1].id, *children[2:]]
    assert list(gm.CellArray(mixed, type=gm.H3Cell).compact()) == [parent]
    assert sorted(c.id for c in children[1:].compact()) == sorted(
        c.id for c in children[1:]
    )
    assert sorted(
        c.id for c in gm.CellArray([parent], type=gm.H3Cell).uncompact(6)
    ) == sorted(c.id for c in children)
    with pytest.raises(ValueError, match='resolution'):
        children.uncompact(5)
    assert parent.children_count(6) == len(children) == 7
    assert parent.children_count(8) == len(parent.children(8))


def test_h3_compact_skips_missing_rows_without_folding_incomplete_parent() -> None:
    parent = gm.H3Cell(21.0, 52.0, resolution=5)
    children = list(parent.children(6))
    present = [child.token for index, child in enumerate(children) if index != 1]
    values = _lib._unpickle_cell_array_v1(
        present,
        'h3',
        bytes([0, 1, 0, 0, 0, 0, 0]),
    )

    compacted = values.compact()
    assert len(compacted) == 6
    assert parent.token not in compacted.token
    assert set(compacted.token) == set(present)


def test_h3_depth_accessors_and_local_ij() -> None:
    cell = gm.H3Cell(13.4, 52.5, resolution=9)
    neighbor = cell.neighbors[0]
    assert cell.is_neighbor(neighbor) and (not neighbor.is_neighbor(neighbor))
    i, j = neighbor.local_ij(cell)
    assert cell.cell_from_local_ij(i, j) == neighbor
    assert not hasattr(gm.H3Cell, 'from_local_ij')
    assert 0 <= cell.base_cell <= 121
    assert cell.child_position(8) is not None
    assert cell.child_position(15) is None
    assert len(gm.h3_pentagons(3)) == 12
    assert len(gm.h3_base_cells()) == 122


def test_h3_vertices_canonical_identity() -> None:
    cell = gm.H3Cell(13.4, 52.5, resolution=7)
    vertices = cell.vertices
    assert isinstance(vertices, gm.H3VertexArray)
    assert not isinstance(vertices, gm.CellArray)
    assert len(vertices) == 6
    assert len(gm.h3_pentagons(4)[0].vertices) == 5
    np.testing.assert_array_equal(np.asarray(vertices, copy=False), vertices.to_numpy())
    assert isinstance(np.asarray(vertices, dtype=object)[0], gm.H3Vertex)
    np.testing.assert_array_equal(np.asarray(vertices, copy=False), vertices.to_numpy())
    np.testing.assert_array_equal(np.asarray(vertices, copy=True), vertices.to_numpy())
    with pytest.raises(ValueError, match='without copying'):
        np.asarray(vertices[[1, 0]], copy=False)
    with pytest.raises(ValueError, match='without copying'):
        np.asarray(vertices, dtype=object, copy=False)
    assert vertices.token == [v.token for v in vertices]
    assert vertices.point.to_wkt() == [v.point.to_wkt() for v in vertices]
    assert vertices.point.space.model == 'spherical'
    assert list(vertices[1:3]) == list(vertices)[1:3]
    assert list(vertices[[4, 1]][:1]) == [vertices[4]]
    assert next(reversed(vertices)) == vertices[-1]
    assert vertices.count(vertices[0]) == 1
    assert vertices.index(vertices[0]) == 0
    assert vertices[0] in vertices
    assert pickle.loads(pickle.dumps(vertices)) == vertices
    assert copy.copy(vertices) is vertices
    neighbor = cell.neighbors[0]
    shared = set(vertices) & set(neighbor.vertices)
    assert len(shared) == 2
    vertex = vertices[0]
    assert int(vertex) == vertex.id
    with pytest.raises(gm.ParseError):
        gm.H3Cell(vertex.token)
    assert vertex.point.crs == gm.CRS('OGC:CRS84')
    assert vertex.point.space.model == 'spherical'
    assert pickle.loads(pickle.dumps(vertex)) == vertex
    assert copy.copy(vertex) is vertex
    assert copy.deepcopy(vertex) is vertex
    match vertex:
        case gm.H3Vertex(vertex_id):
            assert vertex_id == vertex.id
        case _:
            pytest.fail('H3Vertex did not destructure')


def test_cell_set_ops_match_uncompacted_h3_flat_algebra() -> None:
    """The hierarchy-aware H3 set ops agree with plain set algebra after
    expanding both sides to a common resolution (the id-algebra contract).
    """
    box = gm.box(13.3, 52.4, 13.45, 52.55, space=gm.Space(crs=4326))
    other = gm.box(13.4, 52.5, 13.55, 52.65, space=gm.Space(crs=4326))
    left = gm.h3_cover(box, resolution=6).compact()
    right = gm.h3_cover(other, resolution=6)
    flat = 7
    left_flat = set(left.uncompact(flat))
    right_flat = set(right.uncompact(flat))
    for ours, want in [
        (left.union(right), left_flat | right_flat),
        (left.intersection(right), left_flat & right_flat),
        (left.difference(right), left_flat - right_flat),
    ]:
        assert set(ours.uncompact(flat)) == want


def test_h3_directed_edges() -> None:
    cell = gm.H3Cell(13.4, 52.5, resolution=7)
    neighbor = cell.neighbors[0]
    edge = cell.edge(neighbor)
    assert edge.origin == cell
    assert edge.destination == neighbor
    assert edge.reverse().origin == neighbor
    assert edge.reverse().reverse() == edge
    assert int(edge) == edge.id
    assert str(edge) == edge.token
    assert gm.H3Edge(edge.token) == edge
    assert gm.H3Edge(edge.id) == edge
    boundary = edge.line
    assert isinstance(boundary, gm.LineString)
    assert boundary.crs == gm.CRS('OGC:CRS84')
    assert boundary.space.model == 'spherical'
    assert 1000 < edge.length < 3000
    edges = cell.edges
    assert isinstance(edges, gm.H3EdgeArray)
    assert not isinstance(edges, gm.CellArray)
    assert len(edges) == 6
    assert {e.destination for e in edges} == set(cell.neighbors)
    np.testing.assert_array_equal(np.asarray(edges, copy=False), edges.to_numpy())
    assert isinstance(np.asarray(edges, dtype=object)[0], gm.H3Edge)
    np.testing.assert_array_equal(np.asarray(edges, copy=False), edges.to_numpy())
    np.testing.assert_array_equal(np.asarray(edges, copy=True), edges.to_numpy())
    with pytest.raises(ValueError, match='without copying'):
        np.asarray(edges[[1, 0]], copy=False)
    with pytest.raises(ValueError, match='without copying'):
        np.asarray(edges, dtype=object, copy=False)
    assert edges.token == [e.token for e in edges]
    assert list(edges.origin) == [e.origin for e in edges]
    assert list(edges.destination) == [e.destination for e in edges]
    assert not hasattr(edges, 'cells')
    assert list(edges.reverse()) == [e.reverse() for e in edges]
    assert edges.line.to_wkt() == [e.line.to_wkt() for e in edges]
    assert edges.line.space.model == 'spherical'
    assert list(edges[[4, 1]][:1]) == [edges[4]]
    np.testing.assert_allclose(edges.length, [e.length for e in edges])
    assert list(edges[1:3]) == list(edges)[1:3]
    assert next(reversed(edges)) == edges[-1]
    assert edges.count(edges[0]) == 1
    assert edges.index(edges[0]) == 0
    counted, counts = gm.H3EdgeArray([edges[0], edges[1], edges[0]]).value_counts()
    assert list(counted) == [edges[0], edges[1]]
    np.testing.assert_array_equal(counts, [2, 1])
    codes, unique = edges.factorize()
    np.testing.assert_array_equal(codes, np.arange(len(edges)))
    assert list(unique) == list(edges)
    assert pickle.loads(pickle.dumps(edges)) == edges
    assert copy.copy(edges) is edges
    assert pickle.loads(pickle.dumps(edge)) == edge
    assert copy.copy(edge) is edge
    match edge:
        case gm.H3Edge(edge_id):
            assert edge_id == edge.id
        case _:
            pytest.fail('H3Edge did not destructure')
    with pytest.raises(gm.GeometryError, match='not a neighbor'):
        cell.edge(cell)
    with pytest.raises(gm.ParseError, match='invalid H3 edge'):
        gm.H3Edge('zzz')


def test_h3_vertex_and_edge_value_counts_and_factorize() -> None:
    cell = gm.H3Cell(13.4, 52.5, resolution=7)
    cases = [
        (gm.H3VertexArray, list(cell.vertices[:3])),
        (gm.H3EdgeArray, list(cell.edges[:3])),
    ]
    for array_type, items in cases:
        first, second, third = items
        values = array_type([first, second, first, third, second, second])
        codes, uniques = values.factorize()
        assert isinstance(uniques, array_type)
        assert list(uniques) == [first, second, third]
        np.testing.assert_array_equal(codes, [0, 1, 0, 2, 1, 1])
        assert codes.dtype == np.int64
        assert codes.flags.writeable

        counted, counts = values.value_counts()
        assert isinstance(counted, array_type)
        assert list(counted) == [second, first, third]
        np.testing.assert_array_equal(counts, [3, 2, 1])
        assert counts.dtype == np.int64
        assert counts.flags.writeable

        tied = array_type([third, first, second, first, second, third])
        tied_counted, tied_counts = tied.value_counts()
        assert list(tied_counted) == [third, first, second]
        np.testing.assert_array_equal(tied_counts, [2, 2, 2])

        empty = array_type([])
        empty_codes, empty_uniques = empty.factorize()
        empty_counted, empty_counts = empty.value_counts()
        assert isinstance(empty_uniques, array_type)
        assert isinstance(empty_counted, array_type)
        assert len(empty_uniques) == len(empty_counted) == 0
        np.testing.assert_array_equal(empty_codes, [])
        np.testing.assert_array_equal(empty_counts, [])
        assert empty_codes.dtype == np.int64
        assert empty_counts.dtype == np.int64

        selected = values[[2, 0, 5]]
        selected_codes, selected_uniques = selected.factorize()
        assert list(selected) == [first, first, second]
        assert list(selected_uniques) == [first, second]
        np.testing.assert_array_equal(selected_codes, [0, 0, 1])
        selected_counted, selected_counts = selected.value_counts()
        assert list(selected_counted) == [first, second]
        np.testing.assert_array_equal(selected_counts, [2, 1])


def test_h3_index_scalar_and_bulk_parsing_share_validation() -> None:
    cell = gm.H3Cell(13.4, 52.5, resolution=7)
    vertex = cell.vertices[0]
    edge = cell.edges[0]

    assert gm.H3Cell(cell.id) == gm.H3Cell(cell.token) == cell
    assert gm.H3Vertex(vertex.id) == gm.H3Vertex(vertex.token) == vertex
    assert str(vertex) == vertex.token
    assert gm.H3Edge(edge.id) == gm.H3Edge(edge.token) == edge
    assert list(gm.CellArray(np.array([cell.id], dtype=np.uint64), type=gm.H3Cell)) == [
        cell
    ]
    assert list(gm.H3VertexArray(np.array([vertex.id], dtype=np.uint64))) == [vertex]
    assert list(gm.H3EdgeArray(np.array([edge.id], dtype=np.uint64))) == [edge]
    assert list(gm.H3VertexArray([vertex, vertex.id, vertex.token])) == [
        vertex,
        vertex,
        vertex,
    ]
    assert list(gm.H3EdgeArray([edge, edge.id, edge.token])) == [edge, edge, edge]

    provider_error = TypeError('H3 vertex provider is not iterable after admission')

    class RaisingVertices:
        def __iter__(self):
            yield vertex
            raise provider_error

    with pytest.raises(
        TypeError, match='provider is not iterable after admission'
    ) as caught:
        gm.H3VertexArray(RaisingVertices())
    assert caught.value is provider_error

    with pytest.raises(TypeError, match=r'bare token text is ambiguous; use \['):
        gm.H3VertexArray(vertex.token)
    with pytest.raises(TypeError, match='H3 vertex array ids must be an iterable'):
        gm.H3VertexArray(17)

    with pytest.raises(gm.ParseError, match='invalid H3 cell id 0'):
        gm.CellArray(np.array([0], dtype=np.uint64), type=gm.H3Cell)
    with pytest.raises(gm.ParseError, match='invalid H3 vertex id 0'):
        gm.H3VertexArray(np.array([0], dtype=np.uint64))
    with pytest.raises(gm.ParseError, match='invalid H3 edge id 0'):
        gm.H3EdgeArray(np.array([0], dtype=np.uint64))


@pytest.mark.parametrize(
    'call',
    [
        lambda: gm.H3Cell(13.4, 52.5, resolution=16),
        lambda: gm.h3_pentagons(16),
        lambda: gm.h3_cover(
            gm.Point(13.4, 52.5, space=gm.Space(crs=4326)), resolution=16
        ),
    ],
    ids=['cell', 'pentagons', 'cover'],
)
def test_h3_resolution_boundaries_share_the_typed_parser(call: Any) -> None:
    with pytest.raises(
        gm.GeometryError, match='H3 resolution must be between 0 and 15, got 16'
    ):
        call()


def test_h3_child_at_inverts_child_position() -> None:
    cell = gm.H3Cell(13.4, 52.5, resolution=7)
    for child in (cell.children(9)[0], cell.children(9)[37]):
        position = child.child_position(7)
        assert position is not None
        assert cell.child_at(position, 9) == child
    assert cell.center_child(9).parent(7) == cell
    assert cell.center_child(7) == cell
    with pytest.raises(gm.GeometryError, match='child position must be between'):
        cell.child_at(10**9, 8)
    with pytest.raises(gm.GeometryError, match='child position must be between'):
        cell.child_at(-1, 8)
    with pytest.raises(TypeError, match='child position must be an integer'):
        cell.child_at(1.5, 8)
    with pytest.raises(gm.GeometryError, match='children resolution'):
        cell.center_child(5)


def test_h3_to_polygon_dissolves_shared_edges() -> None:
    coverage = gm.h3_cover(
        gm.box(13.2, 52.4, 13.6, 52.6, space=gm.Space(crs=4326)), resolution=6
    )
    outline = coverage.to_polygon()
    assert outline.geometry_type == 'Polygon'
    assert outline.crs == gm.CRS('OGC:CRS84')
    assert outline.is_valid
    union = gm.union_all(coverage.polygon)
    assert (outline ^ union).area <= 1e-06 * outline.area
    assert gm.equals(coverage.compact().to_polygon(), outline)
    cells = list(coverage)
    assert gm.equals(gm.CellArray(cells + cells, type=gm.H3Cell).to_polygon(), outline)
    empty = gm.h3_cover(
        gm.Point(13.4, 52.5, space=gm.Space(crs=4326)).buffer(1),
        resolution=5,
        cell_rule='within',
    )
    assert len(empty) == 0
    with pytest.raises(gm.GeometryError, match='at least one cell'):
        empty.to_polygon()
    cell = gm.H3Cell(13.4, 52.5, resolution=5)
    rebuilt = cell.children(7).to_polygon()
    hexagon = cell.polygon
    assert rebuilt.geometry_type == 'Polygon'
    assert abs(rebuilt.area - hexagon.area) <= 0.02 * hexagon.area
    assert gm.contains(rebuilt, cell.center)
    with pytest.raises(gm.GeometryError, match='at least one cell'):
        gm.CellArray([], type=gm.H3Cell).to_polygon()


def test_h3_to_polygon_expands_mixed_resolutions_without_fixed_budget() -> None:
    cells = [
        gm.H3Cell(0.0, 0.0, resolution=0),
        gm.H3Cell(0.0, 0.0, resolution=2),
    ]
    outline = gm.CellArray(cells, type=gm.H3Cell).to_polygon()
    assert outline.geometry_type == 'Polygon'
    assert outline.is_valid


def test_h3_to_polygon_keeps_a_hole_in_a_cell_ring() -> None:
    center = gm.H3Cell(13.4, 52.5, resolution=4)
    ring = center.grid_ring(1)
    outline = ring.to_polygon()

    assert outline.is_valid
    assert not gm.contains(outline, center.center)
    assert gm.contains(outline, ring[0].center)


@pytest.mark.parametrize(
    'cell',
    [
        pytest.param(gm.H3Cell(180.0, 0.0, resolution=2), id='seam'),
        pytest.param(gm.H3Cell(0.0, 90.0, resolution=2), id='pole'),
    ],
)
def test_h3_to_polygon_keeps_seam_and_pole_cell_support(cell: gm.H3Cell) -> None:
    outline = cell.grid_disk(1).to_polygon()

    assert outline.is_valid
    assert gm.contains(outline, cell.center)
    assert not gm.contains(outline, gm.Point(0.0, 0.0, space=outline.space))


def test_h3_to_polygon_keeps_disjoint_cell_components() -> None:
    cells = gm.CellArray(
        [
            gm.H3Cell(0.0, 0.0, resolution=3),
            gm.H3Cell(120.0, 0.0, resolution=3),
        ],
        type=gm.H3Cell,
    )
    outline = cells.to_polygon()

    assert outline.geometry_type == 'MultiPolygon'
    assert gm.contains(outline, gm.H3Cell(0.0, 0.0, resolution=3).center)
    assert gm.contains(outline, gm.H3Cell(120.0, 0.0, resolution=3).center)
    assert not gm.contains(outline, gm.Point(60.0, 0.0, space=outline.space))


@pytest.mark.parametrize('resolution', [0, 1], ids=['base-cells', 'face-crossings'])
def test_h3_to_polygon_world_has_no_internal_cracks(resolution: int) -> None:
    outline = gm.h3_base_cells().uncompact(resolution).to_polygon()

    assert outline.is_valid
    assert outline.coordinate_axes == 'XY'
    assert outline.crs == gm.CRS('OGC:CRS84')
    world = gm.box(
        -180,
        -90,
        180,
        90,
        space=gm.Space(crs=4326, model='spherical'),
    )
    assert gm.equals(outline, world)
    crack = gm.Point(-170.73685688640091, -4.865828734023259, space=outline.space)
    assert gm.contains(outline, crack)
    assert gm.covers(outline, crack)


@pytest.mark.parametrize(
    'omitted',
    [
        pytest.param(gm.H3Cell(0.0, 0.0, resolution=0), id='ordinary-hole'),
        pytest.param(gm.H3Cell(180.0, 0.0, resolution=0), id='seam-hole'),
        pytest.param(gm.H3Cell(0.0, 90.0, resolution=0), id='pole-hole'),
    ],
)
def test_h3_to_polygon_preserves_world_complement(omitted: gm.H3Cell) -> None:
    cells = gm.CellArray(
        [cell for cell in gm.h3_base_cells() if cell != omitted], type=gm.H3Cell
    )
    outline = cells.to_polygon()

    assert outline.is_valid
    assert not gm.covers(outline, omitted.center)
    np.testing.assert_array_equal(
        gm.covers(outline, cells.center), np.ones(len(cells), dtype=bool)
    )


# ---------------------------------------------------------------------------
# Independent finite-universe H3 coverage oracle
# ---------------------------------------------------------------------------


def _expected_h3_rule_ids(source: gm.Geometry, resolution: int) -> dict[str, set[int]]:
    """Use cell centers as points in the source's declared Space."""
    universe = gm.h3_base_cells().uncompact(resolution)
    ids = [int(cell) for cell in universe]
    centers = universe.center.to_space(source.space)
    return {
        # Exact spherical overlap is pinned by literal analytic boundary cases
        # below. A planar presentation polygon may witness contact, but may not
        # establish a negative for a true H3 arc.
        'overlap': set(),
        # Exact `within` is checked separately with native spherical-arc
        # witnesses. A planar cell polygon is not an independent oracle for
        # the universal claim that the true spherical cell stays inside.
        'within': set(),
        'center': {
            ids[index]
            for index, included in enumerate(gm.covers(source, centers))
            if included
        },
        # The contract itself: bbox is the overlap cover of the envelope windows.
        'bbox': {
            int(cell)
            for cell in gm.h3_cover(
                _envelope_windows(source), resolution, cell_rule='overlap'
            )
        },
    }


def _envelope_windows(source: gm.Geometry) -> gm.Geometry:
    """The windows of the bbox rule in the source's planar frame."""
    planar = source.to_space(
        gm.Space(crs=source.crs, epoch=source.epoch, model='planar')
    )
    return gm.GeometryCollection([part.envelope() for part in planar.parts])


def _actual_h3_rule_ids(
    source: gm.Geometry,
    resolution: int,
    *,
    rules: tuple[str, ...] = ('overlap', 'within', 'center', 'bbox'),
) -> dict[str, set[int]]:
    return {
        rule: {int(cell) for cell in gm.h3_cover(source, resolution, cell_rule=rule)}
        for rule in rules
    }


def _assert_h3_cover_universe_equal(
    source: gm.Geometry,
    resolution: int,
    *,
    expected_counts: tuple[int, int, int, int] | None = None,
    rules: tuple[str, ...] = ('overlap', 'within', 'center', 'bbox'),
) -> dict[str, set[int]]:
    expected = _expected_h3_rule_ids(source, resolution)
    actual = _actual_h3_rule_ids(source, resolution, rules=rules)
    for rule in ('center', 'bbox'):
        assert actual[rule] == expected[rule], (
            f'{rule}: extra={actual[rule] - expected[rule]!r} '
            f'missing={expected[rule] - actual[rule]!r} '
            f'(|actual|={len(actual[rule])}, |expected|={len(expected[rule])})'
        )
    if expected_counts is not None:
        counts = tuple(
            len(actual[rule]) for rule in ('overlap', 'within', 'center', 'bbox')
        )
        assert counts == expected_counts, f'counts {counts} != {expected_counts}'

    return actual


def _minor_great_circle_midpoint(
    left: tuple[float, float], right: tuple[float, float]
) -> tuple[float, float]:
    """Closed minor-arc midpoint from independent unit-Cartesian geometry."""

    def unit(latitude: float, longitude: float) -> tuple[float, float, float]:
        lat = math.radians(latitude)
        lon = math.radians(longitude)
        cos_lat = math.cos(lat)
        return cos_lat * math.cos(lon), cos_lat * math.sin(lon), math.sin(lat)

    a = unit(*left)
    b = unit(*right)
    summed = tuple(x + y for x, y in zip(a, b, strict=True))
    norm = math.sqrt(sum(value * value for value in summed))
    x, y, z = (value / norm for value in summed)
    return math.degrees(math.atan2(z, math.hypot(x, y))), math.degrees(math.atan2(y, x))


def _minor_arc_latitude_extrema(
    left: tuple[float, float], right: tuple[float, float]
) -> tuple[float, float]:
    """Analytic latitude extrema of one native H3 minor great-circle arc."""

    def unit(point: tuple[float, float]) -> tuple[float, float, float]:
        latitude, longitude = map(math.radians, point)
        cosine = math.cos(latitude)
        return (
            cosine * math.cos(longitude),
            cosine * math.sin(longitude),
            math.sin(latitude),
        )

    def dot(a: tuple[float, ...], b: tuple[float, ...]) -> float:
        return sum(x * y for x, y in zip(a, b, strict=True))

    def angle(a: tuple[float, ...], b: tuple[float, ...]) -> float:
        return math.acos(max(-1.0, min(1.0, dot(a, b))))

    a, b = unit(left), unit(right)
    normal = (
        a[1] * b[2] - a[2] * b[1],
        a[2] * b[0] - a[0] * b[2],
        a[0] * b[1] - a[1] * b[0],
    )
    normal_sq = dot(normal, normal)
    projected = (
        -normal[2] * normal[0] / normal_sq,
        -normal[2] * normal[1] / normal_sq,
        1.0 - normal[2] * normal[2] / normal_sq,
    )
    norm = math.sqrt(dot(projected, projected))
    north = tuple(value / norm for value in projected)
    candidates = [a, b]
    total = angle(a, b)
    candidates.extend(
        candidate
        for candidate in (north, tuple(-value for value in north))
        if abs(angle(a, candidate) + angle(candidate, b) - total) <= 2e-14
    )
    latitudes = [math.degrees(math.asin(point[2])) for point in candidates]
    return min(latitudes), max(latitudes)


def _analytic_h3_within_box(
    h3: Any, resolution: int, west: float, south: float, east: float, north: float
) -> set[str]:
    """Native vertices plus analytic arc latitudes for an axis-aligned box."""
    expected = set()
    for base in h3.get_res0_cells():
        for token in h3.cell_to_children(base, resolution):
            boundary = h3.cell_to_boundary(token)
            if not all(west <= longitude <= east for _, longitude in boundary):
                continue
            # Vertex-latitude prefilter.  `_minor_arc_latitude_extrema` seeds
            # `candidates` with both endpoints and only ever *adds* to them, so
            # every arc's minimum is <= both its vertex latitudes and its
            # maximum is >= both.  A cell with a vertex outside [south, north]
            # therefore always fails the exact test below, and skipping it here
            # cannot change the result — this is a necessary condition, not an
            # approximation.  It matters because the polar box spans the full
            # longitude range, so the longitude prefilter above rejects nothing
            # and all 288k res-4 descendants would otherwise pay the arc math.
            latitudes = [latitude for latitude, _ in boundary]
            if min(latitudes) < south or max(latitudes) > north:
                continue
            extrema = [
                _minor_arc_latitude_extrema(left, right)
                for left, right in pairwise((*boundary, boundary[0]))
            ]
            if (
                min(low for low, _ in extrema) >= south
                and max(high for _, high in extrema) <= north
            ):
                expected.add(token)
    return expected


@pytest.mark.parametrize(('resolution', 'count'), [(2, 145)])
def test_h3_within_polar_box_matches_independent_arc_extrema(
    resolution: int, count: int
) -> None:
    h3 = h3_oracle()
    source = gm.box(-180.0, 70.0, 180.0, 90.0, space=gm.Space(crs=4326))
    actual = {
        cell.token for cell in gm.h3_cover(source, resolution, cell_rule='within')
    }
    expected = _analytic_h3_within_box(h3, resolution, -180.0, 70.0, 180.0, 90.0)
    assert len(expected) == count
    assert actual == expected
    if resolution == 2:
        assert {'820297fffffffff', '820b6ffffffffff'} <= actual


@pytest.mark.parametrize(('resolution', 'count'), [(2, 53)])
def test_h3_within_central_box_is_analytic_strict_overlap_subset(
    resolution: int, count: int
) -> None:
    h3 = h3_oracle()
    source = gm.box(-10.0, -10.0, 10.0, 10.0, space=gm.Space(crs=4326))
    within = {
        cell.token for cell in gm.h3_cover(source, resolution, cell_rule='within')
    }
    overlap = {
        cell.token for cell in gm.h3_cover(source, resolution, cell_rule='overlap')
    }
    assert within == _analytic_h3_within_box(h3, resolution, -10.0, -10.0, 10.0, 10.0)
    assert len(within) == count
    assert within < overlap


def test_h3_overlap_keeps_both_closed_owners_at_native_arc_midpoint() -> None:
    """Literal independent great-circle midpoint, not a chord proxy oracle."""
    point = gm.Point(1.5835173670280838, -0.9613796866574875, space=gm.Space(crs=4326))
    assert {cell.token for cell in gm.h3_cover(point, 2, cell_rule='overlap')} == {
        '82754ffffffffff',
        '82825ffffffffff',
    }


@pytest.mark.parametrize(
    ('token', 'midpoint'),
    [
        ('83754efffffffff', (0.5172308918727361, 0.8269979500342317)),
        ('820807fffffffff', (11.273252371614177, 65.6511436123123)),
        ('827eb7fffffffff', (-179.47923852161605, -0.8280394647539239)),
    ],
    ids=['class-III', 'pentagon', 'seam'],
)
def test_h3_within_rejects_an_independent_arc_witness_outside_literal_chords(
    token, midpoint
) -> None:
    # Normalized sums of adjacent native H3 boundary vectors, converted to
    # (longitude, latitude). Each lies strictly outside its literal chord loop.
    owner = gm.H3Cell(token)
    planar = gm.Space(crs=4326, model='planar')
    source = gm.Polygon(list(owner.polygon.exterior.coords), space=planar)
    assert not gm.covers(source, gm.Point(*midpoint, space=planar))
    assert owner not in gm.h3_cover(source, owner.resolution, cell_rule='within')


@pytest.mark.parametrize(
    ('token', 'pole'), [('820327fffffffff', 90), ('82f297fffffffff', -90)]
)
def test_chart_polar_caps_resolve_strict_separation_at_turning_arcs(
    token: str, pole: int
) -> None:
    owner = gm.H3Cell(token)
    frame = gm.Space(crs=4326, model='chart')
    # Widen or shrink the cap by a visible 1e-5 degrees at every longitude.
    # The native sides bow poleward from the straight chart edges. Shifting
    # the rim away from the pole encloses every side; shifting toward it
    # excludes the native corners while still covering the pole itself.
    for shift, expected in [(-1e-5, True), (1e-5, False)]:
        rim = [(x, y + shift * (pole / 90)) for x, y in owner.polygon.exterior.coords]
        cap = gm.Polygon(rim, space=frame)
        assert gm.covers(cap, gm.Point(180, pole, space=frame))
        assert (owner in gm.h3_cover(cap, 2, cell_rule='within')) == expected


def test_polar_chart_rim_is_not_an_h3_vertex_identity() -> None:
    owner = gm.H3Cell('820327fffffffff')
    spherical = owner.polygon
    frame = gm.Space(crs=4326, model='chart')
    chart = gm.Polygon(list(spherical.exterior.coords), space=frame)
    for shape in (chart, spherical):
        assert gm.covers(shape, gm.Point(0, 90, space=shape.space))
        assert not gm.covers(shape, gm.Point(0, 0, space=shape.space))
    # The east seam side crosses 180 at 88.83889 degrees on its affine lift;
    # its great-circle plane crosses at 89.18305. Both cap interiors face
    # north. A point between them distinguishes the models on either bank.
    for longitude in (-180, 180):
        assert gm.covers(chart, gm.Point(longitude, 89.0, space=frame))
        assert not gm.covers(
            spherical, gm.Point(longitude, 89.0, space=spherical.space)
        )
    # Raw face-1 lattice vertex (x2=30, y_sqrt3=-8) lies 6.14e-15 degrees
    # south of this stored chart rim at its own longitude. Whole-cell
    # containment must not be inferred from its rounded corner or midpoints.
    try:
        cover = gm.h3_cover(chart, 2, cell_rule='within')
    except gm.InvalidGeometryError as exc:
        if f'could not resolve H3 cell {owner.token}' not in str(exc):
            raise
    else:
        assert owner not in cover


def test_h3_polar_arc_extremum_depends_on_source_model() -> None:
    def cover(model):
        line = gm.LineString(
            [(-90, 85), (90, 85)], space=gm.Space(crs=4326, model=model)
        )
        return {cell.token for cell in gm.h3_cover(line, 2, cell_rule='overlap')}

    chart = cover('chart')
    assert chart == cover('planar')
    assert len(chart) == 9
    assert '820377fffffffff' in chart
    # The minor arc from one meridian to its opposite crosses the north pole
    # instead of following the 85-degree parallel.
    spherical = cover('spherical')
    assert '820327fffffffff' in spherical - chart
    assert '820377fffffffff' not in spherical


def test_h3_cell_polygon_retains_its_spherical_boundary() -> None:
    """Cell polygon edges follow the H3 great-circle boundary."""
    h3 = h3_oracle()

    cell = gm.H3Cell(0x82754FFFFFFFFFF)
    source = cell.polygon
    boundary = h3.cell_to_boundary(cell.token)
    midpoint_lat, midpoint_lon = _minor_great_circle_midpoint(boundary[0], boundary[1])
    assert midpoint_lon == pytest.approx(1.5835173670280838, abs=5e-15)
    assert midpoint_lat == pytest.approx(-0.9613796866574875, abs=5e-15)

    (start_lat, start_lon), (end_lat, end_lon) = boundary[:2]
    fraction = (midpoint_lon - start_lon) / (end_lon - start_lon)
    chord_lat = start_lat + fraction * (end_lat - start_lat)
    # At this longitude the spherical edge bows south of the chart chord.
    # Keep both probes clear of the rounded boundary; the northern one is
    # still below the chord and would be outside a chart-straight polygon.
    assert midpoint_lat < chord_lat
    offset = (chord_lat - midpoint_lat) / 4
    outside = gm.Point(midpoint_lon, midpoint_lat - offset, space=source.space)
    inside = gm.Point(midpoint_lon, midpoint_lat + offset, space=source.space)
    assert source.space.model == 'spherical'
    assert not gm.covers(source, outside)
    assert gm.covers(source, inside)


@pytest.mark.parametrize(
    ('first', 'second', 'count'),
    [
        ('8001fffffffffff', '8003fffffffffff', 2),
        ('81017ffffffffff', '8107bffffffffff', 3),
    ],
    ids=['shared-corners', 'face-crossing'],
)
def test_h3_neighbors_publish_one_shared_spherical_side(
    first: str, second: str, count: int
) -> None:
    left, right = gm.H3Cell(first), gm.H3Cell(second)
    forward, backward = left.edge(right), right.edge(left)
    points = list(forward.line.coords)
    assert len(points) == count
    assert list(backward.line.coords) == points[::-1]
    assert [list(line.coords) for line in gm.H3EdgeArray([forward, backward]).line] == [
        points,
        points[::-1],
    ]
    for cell, directed in [(left, points), (right, points[::-1])]:
        ring = list(cell.polygon.exterior.coords)[:-1]
        repeated = ring + ring[: count - 1]
        assert any(repeated[i : i + count] == directed for i in range(len(ring)))


def test_h3_within_includes_the_cell_of_its_own_polygon() -> None:
    cell = gm.H3Cell(0x82754FFFFFFFFFF)
    assert [
        candidate.token
        for candidate in gm.h3_cover(cell.polygon, cell.resolution, cell_rule='within')
    ] == [cell.token]


def test_h3_public_spherical_full_uses_all_rules_bbox_and_output_budget() -> None:
    space = gm.Space(crs=4326, model='spherical')
    source = gm.Polygon.full(space=space)
    expected = {cell.token for cell in gm.h3_base_cells()}
    assert len(expected) == 122

    for rule in ('center', 'within', 'overlap', 'bbox'):
        actual = {
            cell.token
            for cell in gm.h3_cover(
                source, resolution=0, cell_rule=rule, max_cells=len(expected)
            )
        }
        assert actual == expected, rule
        with pytest.raises(gm.ResourceLimitError, match='max_cells'):
            gm.h3_cover(
                source,
                resolution=0,
                cell_rule=rule,
                max_cells=len(expected) - 1,
            )

    rows = gm.h3_cover(
        gm.GeometryArray([source, None], space=space),
        resolution=0,
        cell_rule='overlap',
        max_cells=len(expected),
    )
    assert len(rows) == 2
    assert {cell.token for cell in rows[0]} == expected
    assert rows[1] is None


def test_h3_chart_full_bbox_uses_the_complete_world_window() -> None:
    full = gm.Polygon.full(space=gm.Space(crs=4326, model='chart'))
    expected = {cell.token for cell in gm.h3_base_cells()}
    assert {
        cell.token for cell in gm.h3_cover(full, resolution=0, cell_rule='bbox')
    } == expected


def test_h3_public_spherical_overlap_uses_the_native_great_circle_path() -> None:
    endpoints = ((30.0, -45.0), (30.0, 45.0))
    midpoint_latitude, midpoint_longitude = _minor_great_circle_midpoint(*endpoints)
    witness = gm.H3Cell(midpoint_longitude, midpoint_latitude, resolution=2)
    spherical = gm.LineString(
        [(longitude, latitude) for latitude, longitude in endpoints],
        space=gm.Space(crs=4326, model='spherical'),
    )
    chart = gm.LineString(
        [(longitude, latitude) for latitude, longitude in endpoints],
        space=gm.Space(crs=4326, model='chart'),
    )

    spherical_cells = gm.h3_cover(spherical, resolution=2, cell_rule='overlap')
    chart_cells = gm.h3_cover(chart, resolution=2, cell_rule='overlap')
    assert witness in spherical_cells
    assert witness not in chart_cells


@pytest.mark.parametrize('model', ['chart', 'planar'], ids=['chart', 'literal-planar'])
def test_h3_within_certifies_against_the_complete_component_union(model: str) -> None:
    """Two touching components jointly, but not individually, contain a cell."""
    cell = gm.H3Cell(0x82754FFFFFFFFFF)
    split = cell.center.x
    space = gm.Space(crs=4326, model=model)
    left = gm.box(-10.0, -10.0, split, 10.0, space=space)
    right = gm.box(split, -10.0, 10.0, 10.0, space=space)
    source = gm.MultiPolygon([left, right], space=space)

    assert cell not in gm.h3_cover(left, 2, cell_rule='within')
    assert cell not in gm.h3_cover(right, 2, cell_rule='within')
    assert cell in gm.h3_cover(source, 2, cell_rule='within')


@pytest.mark.parametrize(
    'token',
    [
        '82754ffffffffff',  # named ordinary Class II cell
        '83754efffffffff',  # Class III child neighbourhood
        '820807fffffffff',  # pentagon
        '820327fffffffff',  # north-polar owner
        '827eb7fffffffff',  # antimeridian neighbourhood
    ],
)
def test_h3_within_uses_the_published_spherical_cell_polygon(
    token: str,
) -> None:
    owner = gm.H3Cell(token)
    source = owner.polygon
    coverage = gm.h3_cover(source, owner.resolution, cell_rule='within')
    assert gm.covers(source, source)
    assert [cell.token for cell in coverage] == [owner.token]


def test_h3_cell_complement_overlaps_its_boundary_but_does_not_cover_it() -> None:
    cell = gm.h3_pentagons(1)[0]
    polygon = cell.polygon
    complement = gm.Polygon(list(polygon.exterior.coords)[::-1], space=polygon.space)
    assert not gm.covers(complement, cell.center)
    assert gm.intersects(complement, polygon)
    assert not gm.covers(complement, polygon)
    for rule in ('within', 'overlap', 'center'):
        actual = {
            candidate.token for candidate in gm.h3_cover(complement, 1, cell_rule=rule)
        }
        assert (cell.token in actual) == (rule == 'overlap'), rule


@pytest.mark.parametrize('rule', ['within', 'overlap'])
def test_h3_area_cover_matches_ordinary_predicates_on_the_complete_base_grid(
    rule: str,
) -> None:
    source = gm.H3Cell('8009fffffffffff').polygon
    predicate = gm.covers if rule == 'within' else gm.intersects
    expected_ids = {
        cell.token for cell in gm.h3_base_cells() if predicate(source, cell.polygon)
    }
    actual_ids = {cell.token for cell in gm.h3_cover(source, 0, cell_rule=rule)}
    assert actual_ids == expected_ids


def test_h3_cover_north_polar_cap_exact() -> None:
    source = gm.box(-180.0, 70.0, 180.0, 90.0, space=gm.Space(crs=4326))
    actual = _assert_h3_cover_universe_equal(
        source, 1, rules=('overlap', 'center', 'bbox')
    )
    assert len(actual['overlap']) == 36


@pytest.mark.parametrize(
    ('longitude', 'latitude'),
    [(0.0, 89.9)],
)
def test_h3_public_pole_points_reach_the_leaf_traversal(
    longitude: float, latitude: float
) -> None:
    """Public overlap/bbox traversal, not just the leaf classifier, retains poles.

    The finite r1 universe is the analytic oracle. This fails if a parent or
    leaf bbox prunes the signed full-turn pole before the exact arc relation.
    """
    point = gm.Point(longitude, latitude, space=gm.Space(crs=4326))
    # A pole-adjacent point retains its H3 owner through conservative bbox
    # traversal. The planar reference bbox deliberately cannot model that.
    actual = _actual_h3_rule_ids(point, 1, rules=('overlap', 'center', 'bbox'))
    assert len(actual['overlap']) == len(actual['bbox']) == 1
    assert gm.contains(point, point)


@pytest.mark.parametrize(
    ('pole', 'owner'),
    [(90.0, '820327fffffffff'), (-90.0, '82f297fffffffff')],
)
def test_h3_exact_pole_lines_are_point_carriers_through_neighbourhood(
    pole: float, owner: str
) -> None:
    """Exact poles and both stored-double sides keep their one H3 owner.

    The source is linear in lon/lat except at the exact physical pole, where
    longitude is structurally irrelevant. The nearest stored-double values
    below each pole are deliberately retained as real line sources so a
    boundary special case cannot hide a one-ULP strip-selection regression.
    """
    latitudes = [pole]
    for _ in range(2):
        latitudes.append(math.nextafter(latitudes[-1], 0.0))
    latitudes.append(math.nextafter(pole, math.copysign(math.inf, pole)))
    for latitude in latitudes:
        source = gm.LineString(
            [(-10.0, latitude), (10.0, latitude)], space=gm.Space(crs=4326)
        )
        for rule in ('overlap', 'bbox'):
            coverage = gm.h3_cover(source, resolution=2, cell_rule=rule, max_cells=1)
            assert {cell.token for cell in coverage} == {owner}, (
                pole,
                latitude,
                rule,
            )


def _pole_neighbourhood_shapes(latitude: float, longitude: float) -> dict[str, Any]:
    near = 80.0 if latitude > 0.0 else -80.0
    cap = [
        (longitude - 10.0, near),
        (longitude + 10.0, near),
        (longitude + 10.0, latitude),
        (longitude - 10.0, latitude),
    ]
    return {
        'point': gm.Point(longitude, latitude, space=gm.Space(crs=4326)),
        'polygon': gm.Polygon(cap, space=gm.Space(crs=4326)),
    }


def test_h3_pole_normalization_closes_every_shape_and_rule_neighbourhood() -> None:
    """Accepted exterior pole rounding has the exact-pole cover for representatives.

    The reference is the exact same stored-double geometry with its pole
    coordinate exact.  Point overlap/bbox and polygon all-rule paths cover the
    remaining atomic cases; line and aggregate paths have focused sister tests.
    """
    rules_by_shape = {
        'point': ('overlap', 'bbox'),
        'polygon': ('overlap', 'bbox', 'center', 'within'),
    }
    for pole in (90.0, -90.0):
        neighbours = (
            math.nextafter(pole, 0.0),
            math.nextafter(pole, math.copysign(math.inf, pole)),
        )
        # One longitude is enough for normalization; retain the seam-touching
        # longitude so the special longitude boundary remains in the matrix.
        for longitude in (170.0,):
            expected = _pole_neighbourhood_shapes(pole, longitude)
            expected_tokens = {
                (name, rule): {
                    cell.token for cell in gm.h3_cover(exact, 1, cell_rule=rule)
                }
                for name, exact in expected.items()
                for rule in rules_by_shape[name]
            }
            for latitude in neighbours:
                actual = _pole_neighbourhood_shapes(latitude, longitude)
                for name in expected:
                    for rule in rules_by_shape[name]:
                        actual_tokens = {
                            cell.token
                            for cell in gm.h3_cover(actual[name], 1, cell_rule=rule)
                        }
                        assert actual_tokens == expected_tokens[name, rule], (
                            pole,
                            latitude,
                            longitude,
                            name,
                            rule,
                        )


def test_h3_pole_component_decomposition_merges_before_its_global_budget() -> None:
    """An inward-ULP pole component cannot poison an ordinary sibling.

    This must traverse the same atomic-decomposition rule as every aggregate,
    then charge `max_cells` only after the deduplicated union is known.
    """
    polar_latitude = math.nextafter(90.0, 0.0)
    polar = gm.LineString(
        [(-10.0, polar_latitude), (10.0, polar_latitude)], space=gm.Space(crs=4326)
    )
    ordinary = gm.LineString([(0.0, 0.0), (1.0, 1.0)], space=gm.Space(crs=4326))
    for aggregate in (
        gm.MultiLineString([polar, ordinary], space=gm.Space(crs=4326)),
        gm.GeometryCollection([polar, ordinary], space=gm.Space(crs=4326)),
    ):
        rule = 'bbox'
        component_union = {
            cell.token
            for component in (polar, ordinary)
            for cell in gm.h3_cover(component, 2, cell_rule=rule)
        }
        kwargs = {'max_cells': len(component_union)} if component_union else {}
        covered = gm.h3_cover(aggregate, 2, cell_rule=rule, **kwargs)
        assert {cell.token for cell in covered} == component_union
        if component_union:
            with pytest.raises(gm.ResourceLimitError, match='max_cells'):
                gm.h3_cover(
                    aggregate,
                    2,
                    cell_rule=rule,
                    max_cells=len(component_union) - 1,
                )


def test_h3_cover_partial_north_cap_exact() -> None:
    source = gm.box(0.0, 70.0, 10.0, 90.0, space=gm.Space(crs=4326))
    actual = _assert_h3_cover_universe_equal(
        source, 1, rules=('overlap', 'center', 'bbox')
    )
    assert len(actual['overlap']) == 6


def test_h3_cover_source_gate_counterexample_barrier_gate() -> None:
    """box(0,60,60,88) r2: the outline reaches the polar cell."""
    h3 = h3_oracle()
    source = gm.box(0.0, 60.0, 60.0, 88.0, space=gm.Space(crs=4326))
    actual = _assert_h3_cover_universe_equal(
        source, 2, expected_counts=(104, 56, 77, 104)
    )
    assert {
        gm.H3Cell(value).token for value in actual['within']
    } == _analytic_h3_within_box(h3, 2, 0.0, 60.0, 60.0, 88.0)


def test_h3_cover_south_polar_symmetry() -> None:
    full = gm.box(-180.0, -90.0, 180.0, -70.0, space=gm.Space(crs=4326))
    partial = gm.box(-60.0, -90.0, 0.0, -70.0, space=gm.Space(crs=4326))
    _assert_h3_cover_universe_equal(full, 1, rules=('center', 'bbox'))
    _assert_h3_cover_universe_equal(partial, 1, rules=('center', 'bbox'))
    north = gm.box(-180.0, 70.0, 180.0, 90.0, space=gm.Space(crs=4326))
    assert len(gm.h3_cover(full, 1)) == len(gm.h3_cover(north, 1))


def test_h3_cover_full_longitude_nonpolar_band() -> None:
    h3 = h3_oracle()
    source = gm.box(
        -180.0,
        -4.0,
        180.0,
        4.0,
        space=gm.Space(crs=4326, model='chart'),
    )
    actual = {cell.token for cell in gm.h3_cover(source, 1, cell_rule='within')}
    expected = _analytic_h3_within_box(h3, 1, -180.0, -4.0, 180.0, 4.0)
    assert expected
    assert actual == expected


def test_h3_cover_raw_antimeridian_polygon() -> None:
    """The exact carrier owns the raw seam source, not a historical split."""
    source = gm.Polygon(
        [(179.0, -5.0), (-179.0, -5.0), (-179.0, 5.0), (179.0, 5.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    split = source.to_space(gm.Space(crs=4326, model='planar'))
    for longitude, expected in ((179.5, True), (-179.5, True), (0.0, False)):
        point = gm.Point(longitude, 0.0, space=gm.Space(crs=4326, model='chart'))
        assert gm.contains(source, point) is expected
        planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
        assert gm.contains(split, planar_point) is expected
        assert gm.intersects(source, point) is expected
        assert gm.intersects(split, planar_point) is expected
    actual = _assert_h3_cover_universe_equal(source, 2, expected_counts=(9, 0, 4, 9))
    near_seam = gm.H3Cell(0x827FB7FFFFFFFFF)
    # The northwest cell edge crosses longitude -179° between -6° and -5°.
    # The -5° band misses that cell; extending it to -6° makes real contact.
    assert int(near_seam) not in actual['overlap']
    extended = gm.Polygon(
        [(179.0, -6.0), (-179.0, -6.0), (-179.0, 5.0), (179.0, 5.0)],
        space=source.space,
    )
    assert near_seam in gm.h3_cover(extended, 2, cell_rule='overlap')
    # The planar conversion materializes straight longitude/latitude edges.
    # It is a planar working representation, not source authority, so raw and
    # split polygons are deliberately not required to select the same H3 set.


def test_h3_public_planar_lap_and_chart_waypoints_keep_distinct_support() -> None:
    planar = gm.Space(crs=4326, model='planar')
    chart = gm.Space(crs=4326, model='chart')
    literal_lap = gm.LineString([(0.0, 0.0), (360.0, 0.0)], space=planar)
    chart_alias = gm.LineString([(0.0, 0.0), (360.0, 0.0)], space=chart)
    chart_lap = gm.LineString(
        [(0.0, 0.0), (120.0, 0.0), (240.0, 0.0), (0.0, 0.0)], space=chart
    )
    far_cell = gm.H3Cell(100.0, 0.0, resolution=1)

    assert gm.covers(literal_lap, gm.Point(100.0, 0.0, space=planar))
    assert not gm.covers(chart_alias, gm.Point(100.0, 0.0, space=chart))
    assert far_cell in gm.h3_cover(literal_lap, 1, cell_rule='overlap')
    assert far_cell not in gm.h3_cover(chart_alias, 1, cell_rule='overlap')
    assert far_cell in gm.h3_cover(chart_lap, 1, cell_rule='overlap')
    zero_cell = gm.H3Cell(0.0, 0.0, resolution=1)
    distant_alias = gm.Point(720.0, 0.0, space=planar)
    assert [
        cell.token for cell in gm.h3_cover(distant_alias, 1, cell_rule='overlap')
    ] == [zero_cell.token]
    center = zero_cell.center
    exact_center = gm.Point(center.x, center.y, space=planar)
    assert [
        cell.token for cell in gm.h3_cover(exact_center, 1, cell_rule='center')
    ] == [zero_cell.token]


def test_h3_planar_within_subtracts_holes_before_alias_union() -> None:
    space = gm.Space(crs=4326, model='planar')
    cell = gm.H3Cell(0.0, 0.0, resolution=1)
    center = cell.center

    def region(east: float, with_hole: bool) -> gm.Geometry:
        west, south, north = center.x - 20.0, center.y - 20.0, center.y + 20.0
        shell = [
            (west, south),
            (east, south),
            (east, north),
            (west, north),
            (west, south),
        ]
        holes = (
            [
                [
                    (center.x - 1.0, center.y - 1.0),
                    (center.x - 1.0, center.y + 1.0),
                    (center.x + 1.0, center.y + 1.0),
                    (center.x + 1.0, center.y - 1.0),
                    (center.x - 1.0, center.y - 1.0),
                ]
            ]
            if with_hole
            else []
        )
        return gm.Polygon(shell, holes=holes, space=space)

    def within(source: gm.Geometry) -> set[str]:
        return {covered.token for covered in gm.h3_cover(source, 1, cell_rule='within')}

    assert cell.token in within(region(center.x + 20.0, with_hole=False))
    assert cell.token not in within(region(center.x + 20.0, with_hole=True))
    # A second literal sheet covers the cell's physical image even though the
    # hole removes its center only from the first sheet.
    assert cell.token in within(region(center.x + 380.0, with_hole=True))


def test_h3_chart_within_keeps_a_selected_large_left_side() -> None:
    excluded = gm.H3Cell(0.0, 0.0, resolution=0)
    center = excluded.center
    coordinates = [
        (center.x - 0.1, center.y - 0.1),
        (center.x - 0.1, center.y + 0.1),
        (center.x + 0.1, center.y + 0.1),
        (center.x + 0.1, center.y - 0.1),
        (center.x - 0.1, center.y - 0.1),
    ]
    ring = ', '.join(f'{x!r} {y!r}' for x, y in coordinates)
    source = gm.from_wkt(
        f'POLYGON (({ring}))',
        crs=4326,
        model='chart',
        convention='left',
    )
    all_cells = {cell.token for cell in gm.h3_base_cells()}
    within = {cell.token for cell in gm.h3_cover(source, 0, cell_rule='within')}
    overlap = {cell.token for cell in gm.h3_cover(source, 0, cell_rule='overlap')}

    assert within == all_cells - {excluded.token}
    assert overlap == all_cells


def test_h3_cover_polar_ring_winding_is_orientation_invariant() -> None:
    """Reversing a polar ring keeps its physical cap and overlap IDs."""
    for latitude, north in ((60.0, True), (-60.0, False)):
        longitudes = (-180, -60, 60, -180) if north else (-180, 60, -60, -180)
        ring = ', '.join(f'{longitude} {latitude}' for longitude in longitudes)
        forward = gm.from_wkt(
            f'POLYGON(({ring}))', crs=4326, model='chart', convention='left'
        )
        reverse = forward.reverse()
        assert forward.is_valid and reverse.is_valid
        for shape in (forward, reverse):
            assert gm.covers(
                shape, gm.Point(0, 85 if north else -85, space=shape.space)
            )
            assert not gm.covers(shape, gm.Point(0, 0, space=shape.space))
        forward_cells = gm.h3_cover(forward, 0, cell_rule='overlap')
        reverse_cells = gm.h3_cover(reverse, 0, cell_rule='overlap')
        forward_ids = {cell.token for cell in forward_cells}
        reverse_ids = {cell.token for cell in reverse_cells}
        assert len(forward_ids) == 14
        assert reverse_ids == forward_ids
        for coverage in (forward_cells, reverse_cells):
            bounds = [cell.polygon.bounds for cell in coverage]
            if north:
                assert all(bound[3] >= 0.0 for bound in bounds)
            else:
                assert all(bound[1] <= 0.0 for bound in bounds)


def test_h3_cover_polar_annulus() -> None:
    """A directed Chart cap with a hole selects the intervening latitudes."""
    source = gm.from_wkt(
        'POLYGON((-180 60,-60 60,60 60,-180 60),(-180 80,60 80,-60 80,-180 80))',
        crs=4326,
        model='chart',
        convention='left',
    )
    assert source.is_valid
    assert gm.covers(source, gm.Point(0, 70, space=source.space))
    assert not gm.covers(source, gm.Point(0, 85, space=source.space))
    universe = gm.h3_base_cells().uncompact(0)
    expected = {int(cell) for cell in universe if 60 <= cell.center.y <= 80}
    assert len(expected) == 9
    actual = {
        int(cell)
        for cell in gm.h3_cover(source, 0, cell_rule='center', max_cells=len(expected))
    }
    assert actual == expected

    overlap = gm.h3_cover(source, 1, cell_rule='overlap')
    hole_cell = next(cell for cell in sorted(overlap, key=int) if cell.center.y > 80.0)
    center = gm.h3_cover(source, 1, cell_rule='center')
    assert hole_cell in overlap
    assert hole_cell not in center
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        gm.h3_cover(source, 0, cell_rule='center', max_cells=len(expected) - 1)


def test_h3_cover_multipart_polar_plus_midlatitude() -> None:
    polar = gm.box(0.0, 80.0, 10.0, 90.0, space=gm.Space(crs=4326))
    mid = gm.box(10.0, 0.0, 20.0, 10.0, space=gm.Space(crs=4326))
    source = gm.MultiPolygon([polar, mid], space=gm.Space(crs=4326))
    actual = _assert_h3_cover_universe_equal(
        source, 1, rules=('overlap', 'center', 'bbox')
    )
    union_ids = {int(cell) for cell in gm.h3_cover(polar, 1)} | {
        int(cell) for cell in gm.h3_cover(mid, 1)
    }
    assert actual['overlap'] == union_ids


def test_h3_multipart_global_uncertainty_keeps_independent_component_caps() -> None:
    """A polar component must not poison a disjoint rectangular sibling's cap.

    Each component is covered independently from its exact source, and the
    multipart cover must be exactly that disjoint union.
    """
    polar = gm.box(-180.0, 70.0, 180.0, 90.0, space=gm.Space(crs=4326))
    middle = gm.box(10.0, 0.0, 18.0, 8.0, space=gm.Space(crs=4326))
    multipart = gm.MultiPolygon([polar, middle], space=gm.Space(crs=4326))
    polar_ids = {cell.token for cell in gm.h3_cover(polar, 2, cell_rule='bbox')}
    middle_ids = {cell.token for cell in gm.h3_cover(middle, 2, cell_rule='bbox')}
    combined_ids = {cell.token for cell in gm.h3_cover(multipart, 2, cell_rule='bbox')}
    assert len(polar_ids) == 202
    assert middle_ids == {
        cell.token for cell in gm.h3_cover(middle, 2, cell_rule='overlap')
    }
    assert polar_ids.isdisjoint(middle_ids)
    assert combined_ids == polar_ids | middle_ids


def test_h3_multipart_cap_charges_the_incremental_union() -> None:
    """The cap counts the multipart union, not either component alone."""
    polar = gm.box(-180.0, 70.0, 180.0, 90.0, space=gm.Space(crs=4326))
    middle = gm.box(10.0, 0.0, 18.0, 8.0, space=gm.Space(crs=4326))
    multipart = gm.MultiPolygon([polar, middle], space=gm.Space(crs=4326))
    total = len(gm.h3_cover(multipart, 2, cell_rule='bbox', max_cells=None))
    assert total > len(gm.h3_cover(polar, 2, cell_rule='bbox'))
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        gm.h3_cover(multipart, 2, cell_rule='bbox', max_cells=total - 1)
    assert len(gm.h3_cover(multipart, 2, cell_rule='bbox', max_cells=total)) == total


def test_h3_cover_pentagon_neighborhood() -> None:
    source = gm.box(10.0, 64.0, 11.0, 65.0, space=gm.Space(crs=4326))
    pentagon = gm.H3Cell(0x820807FFFFFFFFF)
    assert pentagon.resolution == 2
    assert len(pentagon.grid_ring(1)) == 5
    assert pentagon in gm.h3_cover(source, 2, cell_rule='overlap')


def test_h3_cover_fast_path_controls_unchanged() -> None:
    """Ordinary mid-latitude sources retain exact visible rule sets."""
    cases: list[gm.Geometry] = [
        gm.Polygon(
            [(21.0, 52.0), (21.5, 52.0), (21.5, 52.5), (21.0, 52.5), (21.0, 52.0)],
            [[(21.1, 52.1), (21.4, 52.1), (21.4, 52.4), (21.1, 52.4), (21.1, 52.1)]],
            space=gm.Space(crs=4326),
        ),
        gm.box(170.0, -5.0, 175.0, 5.0, space=gm.Space(crs=4326)),
    ]
    for source in cases:
        _assert_h3_cover_universe_equal(source, 1, rules=('center', 'bbox'))


def test_h3_cover_polar_pickle_roundtrip() -> None:
    source = gm.box(-180.0, 70.0, 180.0, 90.0, space=gm.Space(crs=4326))
    for rule in ('overlap', 'within', 'center', 'bbox'):
        cov = gm.h3_cover(source, 1, cell_rule=rule)
        restored = pickle.loads(pickle.dumps(cov))
        assert {int(c) for c in restored} == {int(c) for c in cov}


def test_h3_center_reconstructed_as_an_ordinary_point_is_a_closed_match() -> None:
    cell = gm.H3Cell('862830017ffffff')
    center = cell.center
    point = gm.Point(center.x, center.y, space=center.space)
    cover = gm.h3_cover(point, cell.resolution, cell_rule='center', max_cells=1)
    assert [candidate.token for candidate in cover] == [cell.token]
