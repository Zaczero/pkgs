"""Metric proximity selects edits without changing source-model identity or paths."""

import math

import gometry as gm
import numpy as np
import pytest


def test_planar_physical_snap_can_copy_another_sheet_but_zero_is_model_identity() -> (
    None
):
    space = gm.Space(crs='OGC:CRS84', model='planar')
    line = gm.LineString([(0, 0), (1, 0)], z=[11, 29], m=[101, 307], space=space)
    reference = gm.Point(360, 0, z=999, m=999, space=space)
    physical = gm.snap(line, reference, 1, unit='meters')
    np.testing.assert_array_equal(
        np.asarray(physical.coords)[:, :2], [(360, 0), (1, 0)]
    )
    assert list(physical.coords.z) == [11, 29]
    assert list(physical.coords.m) == [101, 307]
    assert physical.space == line.space
    for options in [{'tolerance': 0.0}, {'tolerance': 1.0, 'metric': 'cartesian'}]:
        result = gm.snap(line, reference, **options)
        np.testing.assert_array_equal(result.coords, line.coords)
    # An existing exact Planar match wins over the lexicographically earlier
    # physically coincident reference on the negative longitude sheet.
    references = gm.MultiPoint([(-360, 0), (0, 0)], space=space)
    np.testing.assert_array_equal(gm.snap(line, references, 1).coords, line.coords)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_geographic_snap_aliases_keep_source_side_records_and_pole_departure(
    model: str,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    line = gm.LineString([(0, 80), (0, 90), (90, 90), (90, 80)], space=space)
    references = gm.MultiPoint([(360, 80), (-90, 90), (450, 80)], space=space)
    result = gm.snap(line, references, 1.0)
    np.testing.assert_array_equal(result.coords, line.coords)
    assert result.space == line.space


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_snap_insertions_use_original_source_fields_and_not_reference_fields(
    model: str,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    line = gm.LineString([(0, 0), (2, 0)], z=[11, 31], m=[100, 300], space=space)
    reference = gm.Point(1, 0, z=999, m=-999, space=space)
    for metric in [None, gm.Sphere(1)]:
        result = gm.snap(line, reference, 0.0, metric=metric)
        np.testing.assert_array_equal(
            np.asarray(result.coords)[:, :2], [(0, 0), (1, 0), (2, 0)]
        )
        np.testing.assert_allclose(result.coords.z, [11, 21, 31], rtol=0, atol=2e-12)
        np.testing.assert_allclose(result.coords.m, [100, 200, 300], rtol=0, atol=2e-11)
        assert result.space == space


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_snap_reference_cloud_finds_off_sheet_edge_insertions(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    line = gm.LineString([(0, 0), (2, 0)], z=[10, 30], m=[100, 300], space=space)
    coordinates = [(x, 30) for x in range(-170, 171, 10)]
    coordinates.extend([(123, 90), (-57, -90), (360.5, 0)])
    for ordered in [coordinates, coordinates[::-1]]:
        reference = gm.MultiPoint(
            ordered, z=[901] * len(ordered), m=[-902] * len(ordered), space=space
        )
        for tolerance in (0.0, 1.0):
            result = gm.snap(line, reference, tolerance)
            assert result.space == space
            if model == 'planar' and tolerance == 0.0:
                np.testing.assert_array_equal(result.coords, line.coords)
                continue

            xy = np.asarray(result.coords)[:, :2]
            if model == 'planar':
                np.testing.assert_array_equal(xy, [(0, 0), (360.5, 0), (2, 0)])
            else:
                # Retain the source arc. An intermediate longitude alias may
                # differ in spelling without changing the selected branch.
                np.testing.assert_array_equal(xy[[0, 2]], [(0, 0), (2, 0)])
                assert gm.equals(
                    gm.Point(*xy[1], space=space), gm.Point(0.5, 0, space=space)
                )
                assert gm.equals(result, line)
            np.testing.assert_allclose(
                result.coords.z, [10, 15, 30], rtol=0, atol=2e-12
            )
            np.testing.assert_allclose(
                result.coords.m, [100, 150, 300], rtol=0, atol=2e-11
            )


@pytest.mark.parametrize('model', ['planar', 'chart'])
def test_proximity_inserted_fields_follow_original_model_and_source_ellipsoid(
    model: str,
) -> None:
    space = gm.Space(crs=4326, model=model)
    line = gm.LineString([(0, 0), (120, 60)], z=[10, 210], m=[100, 500], space=space)
    cutter = gm.Point(60, 30, z=-999, m=-999, space=space)
    # For Chart, integrate hypot(M(phi), 2*N(phi)*cos(phi)) on the WGS84
    # ellipsoid. The arclength ratio to latitudes 30 and 60 is 0.55536969204467.
    # Planar instead uses the geometric midpoint of the original XY segment.
    expected = (
        (110, 300) if model == 'planar' else (121.0739384089345, 322.147876817869)
    )
    for metric in [None, gm.Sphere(1), gm.Sphere(7)]:
        snapped = gm.snap(line, cutter, 0, metric=metric)
        parts = gm.split(line, cutter, metric=metric)
        assert len(parts) == 2
        np.testing.assert_array_equal(
            np.asarray(snapped.coords)[:, :2], [(0, 0), (60, 30), (120, 60)]
        )
        for joined in (snapped.coords[1], parts[0].coords[-1], parts[1].coords[0]):
            np.testing.assert_array_equal(tuple(joined)[:2], (60, 30))
            assert tuple(joined)[2:] == pytest.approx(expected, rel=0, abs=2e-9)


def test_spherical_split_uses_source_ellipsoid_for_measured_ordinates() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    line = gm.LineString([(0, 10), (0, 70)], m=[0, 100], space=space)
    cutter = gm.Point(0, 40, space=space)
    # Independent WGS84 meridional distance ratio, not the sphere's 50%.
    expected = 49.88160586672633
    for radius in (1.0, 6_371_000.0):
        parts = gm.split(line, cutter, tolerance=0, metric=gm.Sphere(radius))
        assert len(parts) == 2
        assert parts[0].coords.m[-1] == pytest.approx(expected, abs=1e-9)
        assert parts[1].coords.m[0] == pytest.approx(expected, abs=1e-9)
        assert parts[0].space == parts[1].space == space


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_proximity_defaults_use_metres_and_selected_sphere_changes_distance(
    model: str,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.Point(0, 0, space=space)
    target = gm.Point(0.0001, 0, space=space)
    assert gm.snap(source, target, 1).x == 0
    assert gm.snap(source, target, 20).x == target.x
    # On the unit measuring sphere this separation is below 0.001 metres.
    assert gm.snap(source, target, 0.001, metric=gm.Sphere(1)).x == target.x
    line = gm.LineString([(0, 0), (0.0001, 0), (1, 0)], space=space)
    assert len(line.remove_repeated_points(tolerance=1).coords) == 3
    assert len(line.remove_repeated_points(tolerance=20).coords) == 2
    assert (
        len(line.remove_repeated_points(tolerance=0.001, metric=gm.Sphere(1)).coords)
        == 2
    )


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_snap_coincident_multipoint_targets_keep_each_original_members_fields(
    model: str,
) -> None:
    space = gm.Space(crs=4326, model=model)
    source = gm.MultiPoint(
        [(0.0001, 0), (0.0002, 0)], z=[11, 29], m=[101, 307], space=space
    )
    result = gm.snap(source, gm.Point(0, 0, z=-999, m=-999, space=space), 50)
    assert len(result) == 2
    np.testing.assert_array_equal(np.asarray(result.coords)[:, :2], [(0, 0), (0, 0)])
    np.testing.assert_array_equal(result.coords.z, [11, 29])
    np.testing.assert_array_equal(result.coords.m, [101, 307])


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_repeat_pruning_removes_extra_ring_closures(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    shell = [(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)]
    hole = [(1, 1), (1, 2), (2, 1), (1, 1)]
    source = gm.Polygon(
        [*shell, shell[0], shell[0]], [[*hole, hole[0], hole[0]]], space=space
    )
    expected = gm.Polygon(shell, [hole], space=space)
    assert source.num_coordinates == 13
    assert source.remove_repeated_points() == expected
    rows = gm.GeometryArray([None, source])
    assert list(rows.remove_repeated_points()) == [None, expected]


def test_repeat_pruning_retains_the_original_closing_ordinates() -> None:
    ring = gm.from_wkt('POLYGON ZM ((0 0 1 4, 3 0 2 5, 0 3 3 6, 0 0 7 8, 0 0 1 4))')
    assert ring.remove_repeated_points().to_wkt() == (
        'POLYGON ZM ((0 0 1 4, 3 0 2 5, 0 3 3 6, 0 0 1 4))'
    )


@pytest.mark.parametrize('tolerance', [0.0, 1.0])
def test_repeat_pruning_keeps_branch_records_but_not_identical_neighbors(
    tolerance: float,
) -> None:
    space = gm.Space(crs=4326, model='chart')
    for path in (
        [(170, 15), (-170, 15)],
        [(0, 0), (360, 0), (180, 0)],
        [(0, 90), (90, 90), (90, 80)],
    ):
        source = gm.LineString([path[0], *path], space=space)
        assert source.remove_repeated_points(tolerance=tolerance) == gm.LineString(
            path, space=space
        )


def test_repeat_pruning_keeps_literal_laps_and_chart_half_turn_provenance() -> None:
    planar = gm.LineString(
        [(0, 0), (360, 0), (1, 0)], space=gm.Space(crs=4326, model='planar')
    )
    np.testing.assert_array_equal(
        planar.remove_repeated_points(tolerance=1).coords, planar.coords
    )
    chart = gm.LineString(
        [(0, 0), (360, 0), (180, 0)], space=gm.Space(crs=4326, model='chart')
    )
    for tolerance in [0.0, 1.0]:
        np.testing.assert_array_equal(
            chart.remove_repeated_points(tolerance=tolerance).coords, chart.coords
        )
    # This spelling retains the same eastward half-turn without the alias.
    east = gm.LineString([(0, 0), (360, 0), (540, 0)], space=chart.space)
    assert list(east.remove_repeated_points().coords) == [(0, 0), (540, 0)]
    # An alias just before the closure can instead be needed to finish a lap.
    lap = gm.Polygon([(0, 0), (90, 0), (180, 0), (360, 0), (0, 0)], space=chart.space)
    assert lap.remove_repeated_points() == lap


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_repeat_pruning_keeps_pole_departure_records(model: str) -> None:
    source = gm.LineString(
        [(0, 80), (0, 90), (90, 90), (90, 80)],
        space=gm.Space(crs=4326, model=model),
    )
    for tolerance in [0.0, 1.0]:
        np.testing.assert_array_equal(
            source.remove_repeated_points(tolerance=tolerance).coords, source.coords
        )


def test_repeat_pruning_qualifies_arc_interiors_and_combined_ring_closure() -> None:
    space = gm.Space(crs=4326, model='spherical')
    # Supplied vertices are at most 120 degrees from the start, but the complete
    # path visits its antipode. A 150-degree distance allowance cannot collapse it.
    for coordinates in [
        [(0, 0), (120, 0), (240, 0), (360, 0)],
        [(0, 0), (120, 0), (180, 0), (240, 0), (360, 0)],
    ]:
        source = gm.LineString(coordinates, space=space)
        result = source.remove_repeated_points(
            tolerance=math.radians(150), metric=gm.Sphere(1)
        )
        assert len(result.coords) > 2
    ring = gm.Polygon([(0, 0), (-10, 0), (0, 1), (0.25, 1.75), (0, 0)])
    cleaned = ring.remove_repeated_points(tolerance=1)
    assert not cleaned.is_empty
    assert cleaned.area > 0


@pytest.mark.parametrize('layout', ['dense', 'nullable', 'gathered'])
def test_repeat_pruning_and_snap_broadcast_preserve_rows_and_original_fields(
    layout: str,
) -> None:
    space = gm.Space(crs=4326, model='chart')
    line = gm.LineString(
        [(0, 0), (0.0001, 0), (1, 0)], z=[11, 17, 29], m=[101, 211, 307], space=space
    )
    sources = [line, line] if layout == 'dense' else [line, None, line]
    rows = gm.GeometryArray(sources)
    if layout == 'gathered':
        rows = rows[[2, 0, 1]]
        sources = [sources[2], sources[0], sources[1]]
    allowances = [20.0 if i % 2 == 0 else 1.0 for i in range(len(rows))]
    cleaned = rows.remove_repeated_points(tolerance=allowances, unit='meters')
    reference = gm.Point(360, 0, z=901, m=-902, space=space)
    snapped = gm.snap(rows, reference, allowances)
    iterable_snapped = gm.snap(sources, reference, allowances)
    for i, source in enumerate(sources):
        if source is None:
            assert cleaned[i] is None
            assert snapped[i] is None
            assert iterable_snapped[i] is None
        else:
            expected = [(0, 0, 11, 101), (1, 0, 29, 307)]
            if allowances[i] == 1.0:
                expected.insert(1, (0.0001, 0, 17, 211))
            for result in (cleaned[i], snapped[i], iterable_snapped[i]):
                np.testing.assert_array_equal(result.coords, expected)
                assert result.space == space


def test_positive_split_positions_off_sheet_planar_cutter_but_zero_does_not() -> None:
    space = gm.Space(crs=4326, model='planar')
    line = gm.LineString([(0, 0), (1, 0)], z=[11, 31], m=[100, 300], space=space)
    cutter = gm.Point(360.5, 0, z=999, m=-999, space=space)
    assert len(gm.split(line, cutter)) == 1
    assert len(gm.split(line, cutter, tolerance=1, metric='cartesian')) == 1
    for metric in [None, gm.Sphere(1)]:
        pieces = gm.split(line, cutter, tolerance=1, metric=metric, unit='meters')
        assert len(pieces) == 2
        np.testing.assert_array_equal(
            pieces[0].coords, [(0, 0, 11, 100), (0.5, 0, 21, 200)]
        )
        np.testing.assert_array_equal(
            pieces[1].coords, [(0.5, 0, 21, 200), (1, 0, 31, 300)]
        )
        assert pieces.space == line.space


def test_split_positions_once_across_parts_then_cuts_all_visits() -> None:
    source = gm.MultiLineString([
        [(0, 0.2), (2, 0.2)],
        [(0, 0.1), (2, 0.1), (0, 0.1)],
    ])
    parts = gm.split(source, gm.Point(1, 0), tolerance=0.25)
    # The farther part is unchanged. The nearest position is visited twice in
    # the second part, so its three pieces follow the untouched first part.
    assert len(parts) == 4
    np.testing.assert_array_equal(parts[0].coords, [(0, 0.2), (2, 0.2)])
    np.testing.assert_array_equal(parts[1].coords, [(0, 0.1), (1, 0.1)])
    np.testing.assert_array_equal(parts[2].coords, [(1, 0.1), (2, 0.1), (1, 0.1)])
    np.testing.assert_array_equal(parts[3].coords, [(1, 0.1), (0, 0.1)])


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_sparse_geographic_split_keeps_all_original_part_visits(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    coordinates = [[(x, 0), (x + 0.25, 0)] for x in range(-64, 65)]
    coordinates.append([(0.25, 0), (0, 0)])
    source = gm.MultiLineString(coordinates, space=space)
    pieces = gm.split(source, gm.Point(0.125, 0, space=space), tolerance=1)
    assert len(pieces) == len(coordinates) + 2
    np.testing.assert_array_equal(pieces[64].coords, [(0, 0), (0.125, 0)])
    np.testing.assert_array_equal(pieces[65].coords, [(0.125, 0), (0.25, 0)])
    np.testing.assert_array_equal(pieces[-2].coords, [(0.25, 0), (0.125, 0)])
    np.testing.assert_array_equal(pieces[-1].coords, [(0.125, 0), (0, 0)])
    assert pieces.space == source.space


def test_split_keeps_distinct_close_cuts_and_stationary_source_records() -> None:
    source = gm.LineString([(0, 0), (2, 0)])
    cutters = gm.MultiPoint([(0.9, 0), (1.0, 0), (0.9, 0)])
    parts = gm.split(source, cutters, tolerance=0.25)
    assert len(parts) == 3
    np.testing.assert_array_equal(parts[1].coords, [(0.9, 0), (1, 0)])
    stationary = gm.from_wkt('LINESTRING M (0 0 0, 1 0 1, 1 0 2, 2 0 3)')
    pieces = gm.split(stationary, gm.Point(1, 0), tolerance=0.25)
    assert len(pieces) == 2
    assert list(pieces[0].coords.m) == [0, 1]
    assert list(pieces[1].coords.m) == [1, 2, 3]
    assert len(gm.split(stationary, gm.Point(2, 0), tolerance=0.25)) == 1


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_split_geographic_incidence_seam_and_ragged_missing_groups(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    line = gm.LineString([(170, 0), (-170, 0)], space=space)
    on_path = gm.Point(180, 0, space=space)
    outside = gm.Point(0, 0, space=space)
    assert len(gm.split(line, outside)) == 1
    assert len(gm.split(line, on_path)) == 2
    rows = gm.GeometryArray([line, None, line])
    cutters = gm.GeometryArray([on_path, on_path, outside])
    groups = gm.split(rows, cutters, metric=gm.Sphere(1), tolerance=0.001)
    assert len(groups[0]) == 2
    assert groups[1] is None
    assert len(groups[2]) == 1
    assert groups[0].space == line.space
