"""Polygonal-coverage suite — validation, topology-preserving simplification,
and cleaning (the GEOS/PostGIS coverage model over a GeometryArray).
"""

import math
from typing import Literal

import gometry as gm
import numpy as np
import pytest

from tests._support import oblique_chart_arclength_fraction


def grid_rows() -> list[gm.Polygon]:
    return [
        gm.box(0, 0, 1, 1),
        gm.box(1, 0, 2, 1),
        gm.box(0, 1, 1, 2),
        gm.box(1, 1, 2, 2),
    ]


def test_coverage_is_valid_verdicts() -> None:
    grid = gm.GeometryArray(grid_rows())
    assert gm.coverage_is_valid(grid)
    assert all(g.is_empty for g in gm.coverage_invalid_edges(grid))
    overlap = gm.GeometryArray([gm.box(0, 0, 1.1, 1), gm.box(1, 0, 2, 1)])
    assert not gm.coverage_is_valid(overlap)
    assert not any(g.is_empty for g in gm.coverage_invalid_edges(overlap))
    tjoin = gm.GeometryArray([
        gm.box(0, 0, 1, 2),
        gm.from_wkt('POLYGON ((1 0, 2 0, 2 1, 1 1, 1 0))'),
        gm.from_wkt('POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))'),
    ])
    assert not gm.coverage_is_valid(tjoin)
    gap = gm.GeometryArray([gm.box(0, 0, 0.999, 1), gm.box(1, 0, 2, 1)])
    assert gm.coverage_is_valid(gap)
    assert not gm.coverage_is_valid(gap, gap_width=0.01)
    assert gm.coverage_is_valid(grid_rows())
    assert gm.coverage_is_valid(gm.box(0, 0, 1, 1))
    assert len(gm.coverage_invalid_edges(gm.box(0, 0, 1, 1))) == 1
    assert len(gm.coverage_clean(gm.box(0, 0, 1, 1))) == 1
    assert len(gm.coverage_simplify(gm.box(0, 0, 1, 1), 0.0)) == 1
    assert gm.coverage_union_all(gm.box(0, 0, 1, 1)).geometry_type == 'Polygon'
    edges = gm.coverage_invalid_edges([
        gm.box(0, 0, 1.1, 1, space=gm.Space(crs=3857)),
        gm.box(1, 0, 2, 1, space=gm.Space(crs=3857)),
    ])
    assert edges.crs == gm.CRS('EPSG:3857')
    with pytest.raises(gm.GeometryTypeError, match='Polygon or MultiPolygon'):
        gm.coverage_is_valid([gm.Point(0, 0)])
    with pytest.raises(gm.GeometryError, match='gap_width'):
        gm.coverage_is_valid(grid, gap_width=-1)


def test_geographic_disjoint_rows_are_valid_without_invalid_edges() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    seam = gm.Polygon([(170, 0), (-170, 0), (-170, 10), (170, 10)], space=space)
    greenwich = gm.Polygon([(-5, 2), (5, 2), (5, 8), (-5, 8)], space=space)
    rows = [seam, greenwich]

    assert gm.coverage_is_valid(rows)
    assert all(edge.is_empty for edge in gm.coverage_invalid_edges(rows))


def test_geographic_overlap_is_invalid_and_reports_source_edges() -> None:
    rows = [
        gm.box(0, 0, 2, 2, space=gm.Space(crs='OGC:CRS84')),
        gm.box(1, 0.5, 3, 1.5, space=gm.Space(crs='OGC:CRS84')),
    ]

    assert not gm.coverage_is_valid(rows)
    assert any(not edge.is_empty for edge in gm.coverage_invalid_edges(rows))


def test_geographic_max_area_overlap_uses_ellipsoidal_area() -> None:
    rows = [
        gm.box(0, 60, 10, 85, space=gm.Space(crs='OGC:CRS84')),
        gm.box(0, 50, 10, 70, space=gm.Space(crs='OGC:CRS84')),
    ]

    cleaned = gm.coverage_clean(rows, grid_size=0, overlap_rule='max_area')
    overlap = gm.Point(5, 65, space=gm.Space(crs='OGC:CRS84'))

    assert not gm.covers(cleaned[0], overlap)
    assert gm.covers(cleaned[1], overlap)


def test_geographic_min_area_overlap_uses_ellipsoidal_area() -> None:
    rows = [
        gm.box(0, 60, 10, 85, space=gm.Space(crs='OGC:CRS84')),
        gm.box(0, 50, 10, 70, space=gm.Space(crs='OGC:CRS84')),
    ]

    cleaned = gm.coverage_clean(rows, grid_size=0, overlap_rule='min_area')
    overlap = gm.Point(5, 65, space=gm.Space(crs='OGC:CRS84'))

    assert gm.covers(cleaned[0], overlap)
    assert not gm.covers(cleaned[1], overlap)


def test_geographic_longest_border_uses_ellipsoidal_chart_edge_length() -> None:
    rows = [
        gm.box(0, 60, 10, 80, space=gm.Space(crs='OGC:CRS84')),
        gm.box(0, 70, 10, 90, space=gm.Space(crs='OGC:CRS84')),
    ]

    cleaned = gm.coverage_clean(rows, grid_size=0, overlap_rule='longest_border')
    overlap = gm.Point(5, 75, space=gm.Space(crs='OGC:CRS84'))

    # The rows share equal chart-length borders with the overlap, but the
    # border at 70 degrees is longer on the ellipsoid than the one at 80.
    assert not gm.covers(cleaned[0], overlap)
    assert gm.covers(cleaned[1], overlap)


def test_geographic_t_junction_is_invalid_and_reports_source_edges() -> None:
    rows = [
        gm.box(0, 0, 1, 2, space=gm.Space(crs='OGC:CRS84')),
        gm.from_wkt(
            'POLYGON ((1 0, 2 0, 2 1, 1 1, 1 0))',
            crs='OGC:CRS84',
        ),
        gm.from_wkt(
            'POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))',
            crs='OGC:CRS84',
        ),
    ]

    assert not gm.coverage_is_valid(rows)
    assert any(not edge.is_empty for edge in gm.coverage_invalid_edges(rows))


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize('reverse', [False, True])
def test_shared_interface_requires_matching_original_midpoint_records(
    model: str, reverse: bool
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    left = gm.Polygon([(0, 0), (2, 0), (2, 1), (0, 1)], space=space)
    right = gm.Polygon([(2, 0), (3, 0), (3, 1), (2, 1)], space=space)
    assert gm.coverage_is_valid([left, right])

    split_right = gm.Polygon([(2, 0), (3, 0), (3, 1), (2, 1), (2, 0.5)], space=space)
    rows = [left, split_right]
    if reverse:
        rows.reverse()
    assert not gm.coverage_is_valid(rows)
    invalid = gm.coverage_invalid_edges(rows)
    midpoint = gm.Point(2, 0.5, space=space)
    assert len(invalid) == 2
    assert all(gm.covers(edge, midpoint) for edge in invalid)


def test_geographic_gap_width_uses_physical_units_and_explicit_cartesian() -> None:
    rows = [
        gm.box(0, 0, 1, 1, space=gm.Space(crs='OGC:CRS84')),
        gm.box(1.005, 0, 2, 1, space=gm.Space(crs='OGC:CRS84')),
    ]

    assert gm.coverage_is_valid(rows)
    assert gm.coverage_is_valid(rows, gap_width=100)
    assert not gm.coverage_is_valid(rows, gap_width=1_000)
    assert any(
        not edge.is_empty for edge in gm.coverage_invalid_edges(rows, gap_width=1_000)
    )
    assert not gm.coverage_is_valid(rows, gap_width=0.01, metric='cartesian')


def test_geographic_gap_merges_into_ellipsoidally_longest_border_neighbor() -> None:
    rows = [
        gm.box(0, 78, 100, 79, space=gm.Space(crs='OGC:CRS84')),
        gm.box(-0.1, 79, 0, 79.1, space=gm.Space(crs='OGC:CRS84')),
        gm.box(100, 79, 100.1, 79.1, space=gm.Space(crs='OGC:CRS84')),
        gm.box(0, 79.1, 100, 80, space=gm.Space(crs='OGC:CRS84')),
    ]

    cleaned = gm.coverage_clean(
        rows,
        grid_size=0,
        gap_width=20_000,
        overlap_rule='min_index',
    )
    gap = gm.Point(50, 79.05, space=gm.Space(crs='OGC:CRS84'))

    assert gm.covers(cleaned[0], gap)
    assert not gm.covers(cleaned[3], gap)


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize(('radius', 'filled'), [(1.0, True), (2.0, False)])
def test_whole_gap_measurement_selects_sphere_and_preserves_nullable_rows(
    model: Literal['planar', 'chart', 'spherical'], radius: float, filled: bool
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.Polygon(
        [(-5, -5), (5, -5), (5, 5), (-5, 5)],
        holes=[[(0, 0), (0, 1), (1, 1), (1, 0)]],
        space=space,
    )
    rows = gm.GeometryArray([None, source, None])
    output = gm.coverage_clean(
        rows, gap_width=0.025, overlap_rule='min_index', metric=gm.Sphere(radius)
    )
    assert len(output) == 3
    assert output[0] is None
    assert output[2] is None
    assert output.space == space
    row = output[1]
    assert row is not None
    # The one-degree hole has diameter below .018 on a unit sphere. Its
    # center's clearance exceeds .008 radians, so radius two cannot fill it
    # at diameter .025. This is independent of the coverage implementation.
    assert bool(gm.covers(row, gm.Point(0.5, 0.5, space=space))) is filled
    assert gm.coverage_is_valid(output)


@pytest.mark.parametrize(('width', 'filled'), [(1.5, False), (2.0, True)])
def test_cartesian_gap_width_is_inscribed_diameter(width: float, filled: bool) -> None:
    row = gm.Polygon(
        [(-5, -5), (5, -5), (5, 5), (-5, 5)],
        holes=[[(-1, -1), (-1, 1), (1, 1), (1, -1)]],
    )
    output = gm.coverage_clean([row], gap_width=width, metric='cartesian')
    # The square's inscribed diameter is exactly two, whereas 2*area/perimeter
    # is one and would incorrectly fill the first case.
    assert bool(gm.covers(output[0], gm.Point(0, 0))) is filled


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize(('radius', 'valid'), [(1.0, False), (2.0, True)])
def test_proximity_and_diagnostics_share_selected_sphere(
    model: Literal['planar', 'chart', 'spherical'], radius: float, valid: bool
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    rows = [
        gm.Polygon([(0, 0), (1, 0), (1, 1), (0, 1)], space=space),
        gm.Polygon([(1.1, 0), (2.1, 0), (2.1, 1), (1.1, 1)], space=space),
    ]
    # The .1-degree separation is about .00175 on radius one and .00349 on
    # radius two, on opposite sides of the requested .002 threshold.
    metric = gm.Sphere(radius)
    assert gm.coverage_is_valid(rows, gap_width=0.002, metric=metric) is valid
    diagnostics = gm.coverage_invalid_edges(rows, gap_width=0.002, metric=metric)
    assert all(row.is_empty for row in diagnostics) is valid
    assert diagnostics.space == space


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize('reverse_rows', [False, True])
@pytest.mark.parametrize('reverse_members', [False, True])
def test_proximity_contact_exempts_only_incident_boundary_pairs(
    model: Literal['planar', 'chart', 'spherical'],
    reverse_rows: bool,
    reverse_members: bool,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    # Literal rings give exact corner contact. On the sphere, box() expands
    # its latitude bounds to enclose parallels and would instead share an arc.
    left = gm.Polygon([(0, 0), (2, 0), (2, 2), (0, 2)], space=space)
    members = [
        gm.Polygon([(2, -1), (3, -1), (3, 0), (2, 0)], space=space),
        gm.Polygon([(2.01, 0.5), (4, 0.5), (4, 1.5), (2.01, 1.5)], space=space),
    ]
    if reverse_members:
        members.reverse()
    right = gm.MultiPolygon(members, space=space)
    rows = gm.GeometryArray(
        [right, None, left] if reverse_rows else [left, None, right]
    )
    metric = gm.Sphere(1)
    # The corner at (2, 0) is legal. The unrelated component's .01-degree
    # gap is about .000175 on the selected unit sphere, below .0002.
    assert gm.coverage_is_valid(rows, gap_width=0.0, metric=metric)
    assert not gm.coverage_is_valid(rows, gap_width=0.0002, metric=metric)
    edges = gm.coverage_invalid_edges(rows, gap_width=0.0002, metric=metric)
    assert edges.space == space
    assert edges.is_missing.tolist() == [False, True, False]
    left_edges, right_edges = (
        (edges[2], edges[0]) if reverse_rows else (edges[0], edges[2])
    )
    assert left_edges is not None
    assert right_edges is not None
    # Transverse probes distinguish the two facing boundaries from diagnostics
    # confined to the legal corner or to the other multipart component.
    assert gm.intersects(
        left_edges, gm.LineString([(1.999, 1), (2.001, 1)], space=space)
    )
    assert gm.intersects(
        right_edges, gm.LineString([(2.009, 1), (2.011, 1)], space=space)
    )


def test_spherical_proximity_does_not_refine_an_invalid_coverage_predicate() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    # Spherical boxes enclose their parallel bounds. The padded meridian
    # intervals overlap without matching endpoints, already invalid at zero.
    rows = gm.GeometryArray([
        gm.box(0, 0, 2, 2, space=space),
        None,
        gm.box(2, -1, 3, 0, space=space),
    ])
    assert not gm.coverage_is_valid(rows)
    assert not gm.coverage_is_valid(rows, gap_width=0.0002, metric=gm.Sphere(1))


def test_spherical_proximity_diagnostics_keep_gaps_after_interface_violations() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    left = gm.box(0, 0, 2, 2, space=space)
    contact = gm.box(2, -1, 3, 0, space=space)
    near = gm.box(2.01, 0.5, 4, 1.5, space=space)
    rows = gm.GeometryArray([left, None, gm.MultiPolygon([contact, near], space=space)])
    metric = gm.Sphere(1)
    incident = gm.LineString([(1.999, 0), (2.001, 0)], space=space)
    separated = gm.LineString([(2.009, 1), (2.011, 1)], space=space)
    for width, detects_gap in [(0.0, False), (0.00015, False), (0.0002, True)]:
        edges = gm.coverage_invalid_edges(rows, gap_width=width, metric=metric)
        assert edges.space == space
        assert edges.is_missing.tolist() == [False, True, False]
        assert gm.intersects(edges[0], incident) and gm.intersects(edges[2], incident)
        assert gm.intersects(edges[2], separated) is detects_gap


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize(
    ('include_near', 'width'),
    [(False, 0.0002), (True, 0.0)],
    ids=['contact-only', 'zero-width'],
)
def test_proximity_preserves_legal_contact_and_zero_width(
    model: Literal['planar', 'chart', 'spherical'], include_near: bool, width: float
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    members = [gm.Polygon([(2, -1), (3, -1), (3, 0), (2, 0)], space=space)]
    if include_near:
        members.append(
            gm.Polygon([(2.01, 0.5), (4, 0.5), (4, 1.5), (2.01, 1.5)], space=space)
        )
    rows = [
        gm.Polygon([(0, 0), (2, 0), (2, 2), (0, 2)], space=space),
        gm.MultiPolygon(members, space=space),
    ]
    metric = gm.Sphere(1)
    assert gm.coverage_is_valid(rows, gap_width=width, metric=metric)
    assert all(
        edge.is_empty
        for edge in gm.coverage_invalid_edges(rows, gap_width=width, metric=metric)
    )


def test_projected_proximity_converts_requested_metres() -> None:
    space = gm.Space(crs=2263)
    rows = [gm.box(0, 0, 1, 1, space=space), gm.box(2, 0, 3, 1, space=space)]
    # EPSG:2263 uses US survey feet: a one-foot gap exceeds .5 native units,
    # but is below .5 metres.
    assert gm.coverage_is_valid(rows, gap_width=0.5)
    assert not gm.coverage_is_valid(rows, gap_width=0.5, unit='meters')
    assert any(
        not edge.is_empty
        for edge in gm.coverage_invalid_edges(rows, gap_width=0.5, unit='meters')
    )


def test_planar_physical_gap_keeps_its_own_other_sheet_boundary_images() -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    gap = [
        (0, -20),
        (40, -20),
        (40, -1),
        (380, -1),
        (380, -20),
        (420, -20),
        (420, 20),
        (380, 20),
        (380, 1),
        (40, 1),
        (40, 20),
        (0, 20),
    ]
    row = gm.Polygon(
        [(-10, -30), (430, -30), (430, 30), (-10, 30)],
        holes=[gap],
        space=space,
    )
    result = gm.coverage_clean([row], gap_width=math.radians(30), metric=gm.Sphere(1))
    # Physical boundary images include meridians at 0,20,40,60 degrees.
    # Every lobe point can reach one within 10 longitudinal degrees, plus at
    # most one latitude degree around the channel. Diameter is therefore at
    # most 22 degrees. A unique footprint instead contains a 20-degree-radius
    # disk and would reject this 30-degree diameter threshold.
    assert gm.covers(result[0], gm.Point(10, 0, space=space))
    assert gm.covers(result[0], gm.Point(400, 0, space=space))
    assert gm.covers(result[0], gm.Point(200, 0, space=space))


def test_geographic_disjoint_coverage_preserves_nullable_rows() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    seam = gm.Polygon([(170, 0), (-170, 0), (-170, 10), (170, 10)], space=space)
    greenwich = gm.Polygon([(-5, 2), (5, 2), (5, 8), (-5, 8)], space=space)
    rows = gm.GeometryArray([seam, None, greenwich])

    assert gm.coverage_is_valid(rows)
    edges = gm.coverage_invalid_edges(rows)
    assert edges.is_missing.tolist() == [False, True, False]
    assert edges[0].is_empty
    assert edges[2].is_empty


def test_geographic_clean_preserves_valid_disjoint_row_support_and_fields() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    seam = gm.Polygon(
        [(170, 0), (-170, 0), (-170, 10), (170, 10)], space=space
    ).with_coordinates(z=10, m=100)
    greenwich = gm.Polygon(
        [(-5, 2), (5, 2), (5, 8), (-5, 8)], space=space
    ).with_coordinates(z=20, m=200)
    rows = gm.GeometryArray([seam, None, greenwich])
    original_wkb = rows.to_wkb()

    cleaned = gm.coverage_clean(rows)
    assert cleaned.space == space
    assert cleaned.is_missing.tolist() == [False, True, False]
    assert rows.to_wkb() == original_wkb
    for original, result, expected_z, expected_m in [
        (seam, cleaned[0], 10.0, 100.0),
        (greenwich, cleaned[2], 20.0, 200.0),
    ]:
        assert gm.equals(result, original)
        assert result.coordinate_axes == 'XYZM'
        assert all(z == expected_z for z in result.coords.z)
        assert all(m == expected_m for m in result.coords.m)
    assert gm.equals(gm.coverage_union_all(cleaned), gm.coverage_union_all(rows))
    assert gm.coverage_is_valid(cleaned)


@pytest.mark.parametrize('gathered_nullable', [False, True])
def test_geographic_grid_coverage_preserves_source_identity(
    gathered_nullable: bool,
) -> None:
    polygons: list[gm.Polygon | None] = [
        gm.Polygon(
            [
                (x, y, 5.0, 7.0),
                (x + 1, y, 5.0, 7.0),
                (x + 1, y + 1, 5.0, 7.0),
                (x, y + 1, 5.0, 7.0),
                (x, y, 5.0, 7.0),
            ],
            space=gm.Space(crs='OGC:CRS84'),
        )
        for y in range(16)
        for x in range(32)
    ]
    if gathered_nullable:
        polygons[0] = None
    rows = gm.GeometryArray(polygons)
    if gathered_nullable:
        rows = rows[np.arange(len(rows) - 1, -1, -1, dtype=np.int64)]

    cleaned = gm.coverage_clean(
        rows, grid_size=0.0, gap_width=0.0, overlap_rule='min_index'
    )

    assert cleaned.to_wkb() == rows.to_wkb()
    assert cleaned.crs == gm.CRS('OGC:CRS84')
    assert cleaned.is_missing.tolist() == rows.is_missing.tolist()
    assert all(row.coordinate_axes == 'XYZM' for row in cleaned if row is not None)
    assert gm.coverage_is_valid(rows)
    edges = gm.coverage_invalid_edges(rows)
    assert edges.is_missing.tolist() == rows.is_missing.tolist()
    assert all(edge.is_empty for edge in edges if edge is not None)


@pytest.mark.parametrize('model', ['planar', 'chart'])
@pytest.mark.parametrize(
    ('slope', 'survives'),
    [(2**-52, False), (2**-49, True)],
    ids=['one-ulp-erased', 'eight-ulp-survives'],
)
def test_geographic_clean_respects_working_precision_at_sliver(
    model: Literal['planar', 'chart'], slope: float, survives: bool
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    rows = [
        gm.Polygon(
            [(1, 0), (2, 0), (2, 1), (1 + slope, 1)],
            space=space,
        ),
        gm.Polygon(
            [(1, 0.25), (1.5, 0.25), (1.5, 0.5), (1, 0.5)],
            space=space,
        ),
    ]
    originals = [row.to_wkb() for row in rows]
    outcome = gm.coverage_clean(
        [rows[0], None, rows[1]], grid_size=0, gap_width=0, overlap_rule='min_index'
    )
    assert outcome.space == space
    assert outcome.is_missing.tolist() == [False, True, False]
    assert [row.to_wkb() for row in rows] == originals
    assert not outcome[0].is_empty
    assert outcome[2].is_valid
    assert gm.coverage_is_valid(outcome)
    if survives:
        # At the two clipping latitudes the eight-ULP source displacement is
        # respectively two and four ULPs, leaving an encoded interior.
        assert not outcome[2].is_empty
        assert outcome[2].area > 0
        assert gm.contains(outcome[2], gm.Point(1 + 2**-52, 0.375, space=space))
    else:
        # Both one-ULP intersections round to x=1; no distinct face remains.
        assert outcome[2].is_empty


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('permute_distant', [False, True])
def test_geographic_clean_keeps_occurrence_local_zm(
    reverse: bool, permute_distant: bool
) -> None:
    rows = [
        gm.Polygon(
            [(lo, 0, z, 7), (hi, 0, z, 7), (hi, 1, z, 7), (lo, 1, z, 7)],
            space=gm.Space(crs='OGC:CRS84'),
        )
        for lo, hi, z in [(0, 1, 10), (1, 2, 20), (10, 12, 30), (11, 13, 30)]
    ]
    if reverse:
        rows = [row.reverse() for row in rows]
    if permute_distant:
        rows[2], rows[3] = rows[3], rows[2]
    for selected in [rows[:2], rows]:
        cleaned = gm.coverage_clean(
            selected, grid_size=0, gap_width=0, overlap_rule='min_index'
        )
        for row, expected_z in zip(cleaned[:2], [10, 20], strict=True):
            assert row.has_z
            assert row.has_m
            assert all(z == expected_z for z in row.coords.z)
            assert all(m == 7 for m in row.coords.m)


@pytest.mark.parametrize('empty_axes', ['XYZM', 'XYM'])
@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_geographic_clean_empty_row_keeps_source_axes(
    empty_axes: str, model: Literal['planar', 'chart', 'spherical']
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    row = gm.Polygon(
        [(0, 0, 10, 7), (1, 0, 10, 7), (1, 1, 10, 7), (0, 1, 10, 7)],
        space=space,
    )
    second = (
        row
        if empty_axes == 'XYZM'
        else gm.from_wkt(
            'POLYGON M ((0 0 7, 1 0 7, 1 1 7, 0 1 7, 0 0 7))',
            crs='OGC:CRS84',
            model=model,
        )
    )
    cleaned = gm.coverage_clean(
        [row, None, second], grid_size=0, gap_width=0, overlap_rule='min_index'
    )
    assert cleaned.is_missing.tolist() == [False, True, False]
    assert cleaned.space == space
    assert cleaned[2].is_empty
    assert cleaned[2].has_z == (empty_axes == 'XYZM')
    assert cleaned[2].has_m


def test_geographic_nonidentity_clean_assigns_seam_overlap_to_input_owner() -> None:
    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    space = gm.Space(crs=crs, model='chart')
    first = gm.Polygon(
        [
            (170, 0, 1, 10),
            (-165, 0, 11, 60),
            (-165, 10, 21, 110),
            (170, 10, 31, 160),
            (170, 0, 1, 10),
        ],
        space=space,
    )
    second = gm.Polygon(
        [(175, 0), (-160, 0), (-160, 10), (175, 10), (175, 0)], space=space
    )

    cleaned = gm.coverage_clean(
        [first, second],
        grid_size=0,
        overlap_rule='min_index',
    )

    # In the continuous longitude chart, the source rows cover [170, 195]
    # and [175, 200]. The overlap belongs to row zero, leaving row one only
    # [195, 200].
    probes = [
        gm.Point(172.5, 5, space=space),
        gm.Point(177, 5, space=space),
        gm.Point(-172, 5, space=space),
        gm.Point(-162.5, 5, space=space),
        gm.Point(0, 5, space=space),
    ]
    assert [[gm.covers(row, point) for row in cleaned] for point in probes] == [
        [True, False],
        [True, False],
        [True, False],
        [False, True],
        [False, False],
    ]
    assert gm.coverage_is_valid(cleaned)
    assert cleaned[0].coordinate_axes == 'XYZM'

    reversed_rows = gm.coverage_clean(
        [second, first],
        grid_size=0,
        overlap_rule='min_index',
    )
    assert [[gm.covers(row, point) for row in reversed_rows] for point in probes] == [
        [False, True],
        [True, False],
        [True, False],
        [True, False],
        [False, False],
    ]
    assert gm.coverage_is_valid(reversed_rows)


def test_geographic_nonidentity_clean_scatters_nullable_rows_after_publication() -> (
    None
):
    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    space = gm.Space(crs=crs, model='chart')
    first = gm.Polygon(
        [
            (170, 0, 1, 10),
            (-165, 0, 11, 60),
            (-165, 10, 21, 110),
            (170, 10, 31, 160),
            (170, 0, 1, 10),
        ],
        space=space,
    )
    second = gm.Polygon(
        [(175, 0), (-160, 0), (-160, 10), (175, 10), (175, 0)], space=space
    )
    rows = gm.GeometryArray([first, None, second])

    cleaned = gm.coverage_clean(rows, grid_size=0, overlap_rule='min_index')

    assert cleaned.is_missing.tolist() == [False, True, False]
    assert cleaned.crs == gm.CRS(crs)
    assert cleaned[1] is None
    assert gm.covers(cleaned[0], gm.Point(177, 5, space=space))
    assert not gm.covers(cleaned[2], gm.Point(177, 5, space=space))
    assert gm.covers(cleaned[2], gm.Point(-162.5, 5, space=space))
    assert gm.coverage_is_valid(cleaned)


def test_geographic_nonidentity_clean_assigns_polar_overlap_to_input_owner() -> None:
    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    space = gm.Space(crs=crs, model='chart')

    def polar_cap(latitude: float, offset: float) -> gm.Polygon:
        return gm.Polygon(
            [
                (0, latitude, offset, 100 + offset),
                (90, latitude, offset + 10, 200 + offset),
                (180, latitude, offset + 20, 300 + offset),
                (270, latitude, offset + 30, 400 + offset),
                (0, latitude, offset, 100 + offset),
            ],
            space=space,
        )

    outer = polar_cap(80, 1)
    inner = polar_cap(85, 10)
    polar_probes = [
        gm.Point(0, 89, space=space),
        gm.Point(45, 82, space=space),
        gm.Point(45, 79, space=space),
    ]
    polar_cleaned = gm.coverage_clean(
        [outer, inner],
        grid_size=0,
        overlap_rule='min_index',
    )
    assert [
        [gm.covers(row, point) for row in polar_cleaned] for point in polar_probes
    ] == [
        [True, False],
        [True, False],
        [False, False],
    ]
    reversed_polar = gm.coverage_clean(
        [inner, outer],
        grid_size=0,
        overlap_rule='min_index',
    )
    assert [
        [gm.covers(row, point) for row in reversed_polar] for point in polar_probes
    ] == [
        [True, False],
        [False, True],
        [False, False],
    ]


def test_geographic_coverage_simplify_rebuilds_an_unshared_polar_cap() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    polar = gm.Polygon([(0, 80), (90, 80), (180, 80), (270, 80)], space=space)
    equator = gm.box(-5, -5, 5, 5, space=space)
    rows = gm.GeometryArray([polar, equator])
    assert gm.coverage_is_valid(rows)

    simplified = gm.coverage_simplify(rows, 1.0, method='dp')

    assert gm.coverage_is_valid(simplified)
    assert gm.covers(simplified[0], gm.Point(0, 89, space=space))
    assert not gm.covers(simplified[0], gm.Point(45, 70, space=space))
    assert gm.covers(simplified[1], gm.Point(0, 0, space=space))


def test_geographic_zero_tolerance_simplify_keeps_valid_disjoint_rows_as_identity() -> (
    None
):
    space = gm.Space(crs='OGC:CRS84', model='chart')
    seam = gm.Polygon([(170, 0), (-170, 0), (-170, 10), (170, 10)], space=space)
    greenwich = gm.Polygon([(-5, 2), (5, 2), (5, 8), (-5, 8)], space=space)
    rows = gm.GeometryArray([seam, greenwich])

    simplified = gm.coverage_simplify(rows, 0.0)
    assert simplified.to_wkt() == rows.to_wkt()
    assert gm.coverage_is_valid(simplified)


def test_nonzero_geographic_simplify_keeps_disjoint_chart_support() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    seam = gm.Polygon([(170, 0), (-170, 0), (-170, 10), (170, 10)], space=space)
    greenwich = gm.Polygon([(-5, -1), (5, -1), (5, 1), (-5, 1)], space=space)

    simplified = gm.coverage_simplify([seam, greenwich], 0.5)

    assert gm.coverage_is_valid(simplified)
    assert gm.covers(simplified[0], gm.Point(175, 5, space=space))
    assert not gm.covers(simplified[0], gm.Point(0, 0, space=space))
    assert gm.covers(simplified[1], gm.Point(0, 0, space=space))
    assert not gm.covers(simplified[1], gm.Point(175, 5, space=space))


def test_nonzero_geographic_simplify_reduces_disjoint_row_boundary() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    seam = gm.Polygon([(170, 0), (-170, 0), (-170, 10), (170, 10)], space=space)
    central = gm.Polygon([(-5, -1), (5, -1), (5, 1), (0, 1.2), (-5, 1)], space=space)

    # Geographic coverage simplification uses metres by default.
    simplified = gm.coverage_simplify([seam, central], 50_000.0, method='dp')

    assert len(simplified[1].exterior.coords) < len(central.exterior.coords)
    assert gm.coverage_is_valid(simplified)


def test_nonzero_geographic_simplify_preserves_measured_disjoint_rows() -> None:
    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    ring = [
        (0.0, 45.0, 35.25, 551.0),
        (90.0, 54.0, 40.0, 600.0),
        (180.0, 63.0, 45.0, 675.0),
        (275.0, 72.5, 49.5, 726.0),
        (275.0, 82.5, 60.0, 800.0),
        (180.0, 73.0, 55.0, 775.0),
        (90.0, 64.0, 50.0, 650.0),
        (0.0, 55.0, 45.0, 600.0),
        (0.0, 45.0, 35.25, 551.0),
    ]
    source = gm.Polygon(ring, space=gm.Space(crs=crs))
    separate = gm.box(-5, -80, -1, -75, space=gm.Space(crs=crs))

    simplified = gm.coverage_simplify([source, separate], 0.1, method='vw')

    assert gm.coverage_is_valid(simplified)
    assert simplified[0].has_z
    assert simplified[0].has_m
    source_ordinates = {(x, y): (z, m) for x, y, z, m in ring}
    for x, y, z, m in simplified[0].exterior.coords:
        if (x, y) in source_ordinates:
            assert (z, m) == source_ordinates[x, y]
        else:
            assert math.isfinite(z)
            assert math.isfinite(m)


def test_nonzero_geographic_shared_seam_simplify_keeps_the_interface() -> None:
    west = gm.Polygon(
        [(170, 0), (180, 0), (180, 5), (180, 10), (170, 10)],
        space=gm.Space(crs='OGC:CRS84'),
    )
    east = gm.Polygon(
        [(-180, 0), (-170, 0), (-170, 10), (-180, 10), (-180, 6)],
        space=gm.Space(crs='OGC:CRS84'),
    )

    simplified = gm.coverage_simplify([west, east], 2.0, method='dp')

    assert gm.coverage_is_valid(simplified)
    assert gm.covers(
        simplified[0].boundary(),
        gm.Point(180, 5, space=gm.Space(crs='OGC:CRS84')),
    )
    assert gm.covers(
        simplified[1].boundary(),
        gm.Point(-180, 5, space=gm.Space(crs='OGC:CRS84')),
    )
    assert gm.covers(simplified[0], gm.Point(175, 5, space=gm.Space(crs='OGC:CRS84')))
    assert gm.covers(simplified[1], gm.Point(-175, 5, space=gm.Space(crs='OGC:CRS84')))


def test_nonzero_geographic_shared_seam_simplify_replays_reversed_zm_owners() -> None:
    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    space = gm.Space(crs=crs, model='chart')
    west = gm.Polygon(
        [
            (170, 0, 1, 10),
            (180, 0, 2, 20),
            (180, 4, 3, 30),
            (180, 6, 4, 40),
            (180, 7, 4.5, 45),
            (180, 10, 5, 50),
            (170, 10, 6, 60),
            (170, 0, 1, 10),
        ],
        space=space,
    )
    east = gm.Polygon(
        [
            (-180, 0, 102, 120),
            (-170, 0, 7, 70),
            (-170, 10, 8, 80),
            (-180, 10, 105, 150),
            (-180, 7, 104.5, 145),
            (-180, 6, 104, 140),
            (-180, 4, 103, 130),
            (-180, 0, 102, 120),
        ],
        space=space,
    )

    simplified = gm.coverage_simplify([west, east], 2.0, method='dp')

    probes = [
        gm.Point(175, 5, space=space),
        gm.Point(-175, 5, space=space),
        gm.Point(180, 5, space=space),
        gm.Point(-180, 5, space=space),
        gm.Point(0, 5, space=space),
    ]
    assert [[gm.covers(row, point) for row in simplified] for point in probes] == [
        [True, False],
        [False, True],
        [True, True],
        [True, True],
        [False, False],
    ]
    assert [row.coordinate_axes for row in simplified] == ['XYZM', 'XYZM']
    assert gm.coverage_is_valid(simplified)
    expected = [
        {
            0.0: (2.0, 20.0),
            4.0: (3.0, 30.0),
            6.0: (4.0, 40.0),
            7.0: (4.5, 45.0),
            10.0: (5.0, 50.0),
        },
        {
            0.0: (102.0, 120.0),
            4.0: (103.0, 130.0),
            6.0: (104.0, 140.0),
            7.0: (104.5, 145.0),
            10.0: (105.0, 150.0),
        },
    ]
    for row, source_values in zip(simplified, expected, strict=True):
        seam = {y: (z, m) for x, y, z, m in row.exterior.coords if abs(x) == 180.0}
        assert {0.0, 10.0} <= seam.keys()
        assert not {4.0, 6.0, 7.0} <= seam.keys()
        for latitude, values in seam.items():
            assert values == source_values[latitude]


def test_geographic_disjoint_coverage_union_preserves_selected_regions() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    seam = gm.Polygon([(170, 0), (-170, 0), (-170, 10), (170, 10)], space=space)
    greenwich = gm.Polygon([(-5, 2), (5, 2), (5, 8), (-5, 8)], space=space)

    expected = gm.from_wkt(
        'MULTIPOLYGON (((-180 0, -170 0, -170 10, -180 10, -180 0)), '
        '((180 10, 170 10, 170 0, 180 0, 180 10)), '
        '((-5 2, 5 2, 5 8, -5 8, -5 2)))',
        crs='OGC:CRS84',
        model='chart',
    )
    merged = gm.coverage_union_all([seam, greenwich])
    assert gm.equals(merged, expected)
    assert merged.is_valid
    assert merged.crs == seam.crs


def test_geographic_seam_coverage_union_preserves_selected_region() -> None:
    west = gm.Polygon(
        [(170, 0), (180, 0), (180, 10), (170, 10)], space=gm.Space(crs='OGC:CRS84')
    )
    east = gm.Polygon(
        [(-180, 0), (-170, 0), (-170, 10), (-180, 10)], space=gm.Space(crs='OGC:CRS84')
    )

    expected = gm.from_wkt(
        'MULTIPOLYGON (((170 0, 180 0, 180 10, 170 10, 170 0)), '
        '((-180 0, -170 0, -170 10, -180 10, -180 0)))',
        crs='OGC:CRS84',
    )
    merged = gm.coverage_union_all([west, east])
    assert gm.equals(merged, expected)
    assert merged.is_valid
    assert merged.crs == west.crs


def test_geographic_coverage_union_keeps_presplit_original_zm_arclength() -> None:
    from math import cos, hypot, radians, sin, sqrt

    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    space = gm.Space(crs=crs, model='chart')
    crossing = gm.Polygon(
        [
            (165, -40, 10, 100),
            (-170, -30, 90, 900),
            (-170, 20, 80, 800),
            (-175, 20, 70, 700),
            (165, -40, 10, 100),
        ],
        space=space,
    )
    separate = gm.box(20, 0, 21, 1, space=space).with_coordinates(z=200, m=2000)
    # Raw ring order selects the small Chart region, not its complement.
    assert gm.covers(crossing, gm.Point(180, 0, space=space))
    assert not gm.covers(crossing, gm.Point(20.5, 0.5, space=space))
    assert gm.coverage_is_valid([crossing, separate])

    semi_major = 7_000_000.0
    flattening = 1.0 / 150.0
    eccentricity_squared = flattening * (2.0 - flattening)
    latitude_rate = radians(60.0)
    longitude_rate = radians(20.0)
    intervals = 4096

    def chart_edge_length(start: float, end: float) -> float:
        step = (end - start) / intervals
        weighted_speeds = []
        for index in range(intervals + 1):
            parameter = start + index * step
            latitude = radians(-40.0 + 60.0 * parameter)
            denominator = 1.0 - eccentricity_squared * sin(latitude) ** 2
            meridian_radius = (
                semi_major * (1.0 - eccentricity_squared) / denominator**1.5
            )
            prime_vertical_radius = semi_major / sqrt(denominator)
            speed = hypot(
                meridian_radius * latitude_rate,
                prime_vertical_radius * cos(latitude) * longitude_rate,
            )
            weight = 1 if index in (0, intervals) else 4 if index % 2 else 2
            weighted_speeds.append(weight * speed)
        return step * math.fsum(weighted_speeds) / 3.0

    source_fraction = chart_edge_length(0.0, 0.75) / chart_edge_length(0.0, 1.0)
    expected_z = 10.0 + 60.0 * source_fraction
    expected_m = 100.0 + 600.0 * source_fraction
    assert abs(source_fraction - 0.75) > 1e-6

    for rows in ([crossing, separate], [separate, crossing]):
        union = gm.coverage_union_all(rows)
        records = {
            tuple(float(value) for value in coordinate)
            for polygon in union.parts
            for coordinate in polygon.exterior.coords
        }
        assert {
            (165.0, -40.0, 10.0, 100.0),
            (-175.0, 20.0, 70.0, 700.0),
            (20.0, 0.0, 200.0, 2000.0),
        } <= records
        seam_records = {
            tuple(float(value) for value in coordinate)
            for polygon in union.parts
            for coordinate in polygon.exterior.coords
            if abs(float(coordinate[0])) == 180.0 and float(coordinate[1]) == 5.0
        }
        assert seam_records
        assert all(abs(record[0]) == 180.0 for record in seam_records)
        assert all(record[1] == 5.0 for record in seam_records)
        assert all(
            record[2:] == pytest.approx((expected_z, expected_m), rel=0.0, abs=2e-9)
            for record in seam_records
        )
        assert union.coordinate_axes == 'XYZM'
        assert gm.covers(union, gm.Point(180, 0, space=space))
        assert gm.covers(union, gm.Point(20.5, 0.5, space=space))
        assert not gm.covers(union, gm.Point(0, 0, space=space))


def test_geographic_coverage_union_keeps_original_roots_after_seam_dissolve() -> None:
    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    space = gm.Space(crs=crs, model='chart')
    first_start = (165, -20, 1, 10)
    first_lower_end = (-165, -10, 11, 110)
    shared_end = (-165, 30, 21, 210)
    second_upper_end = (165, 20, 31, 310)
    first = gm.Polygon(
        [first_start, first_lower_end, shared_end, first_start], space=space
    )
    second = gm.Polygon(
        [first_start, shared_end, second_upper_end, first_start],
        space=space,
    )
    assert gm.coverage_is_valid([first, second])

    semi_major = 7_000_000.0
    flattening = 1.0 / 150.0
    eccentricity_squared = flattening * (2.0 - flattening)
    latitude_rate = math.radians(10.0)
    longitude_rate = math.radians(30.0)
    intervals = 4096

    def chart_edge_length(start: float, end: float) -> float:
        step = (end - start) / intervals
        weighted_speeds = []
        for index in range(intervals + 1):
            parameter = start + index * step
            latitude = math.radians(-20.0 + 10.0 * parameter)
            denominator = 1.0 - eccentricity_squared * math.sin(latitude) ** 2
            meridian_radius = (
                semi_major * (1.0 - eccentricity_squared) / denominator**1.5
            )
            prime_vertical_radius = semi_major / math.sqrt(denominator)
            speed = math.hypot(
                meridian_radius * latitude_rate,
                prime_vertical_radius * math.cos(latitude) * longitude_rate,
            )
            weight = 1 if index in (0, intervals) else 4 if index % 2 else 2
            weighted_speeds.append(weight * speed)
        return step * math.fsum(weighted_speeds) / 3.0

    source_fraction = chart_edge_length(0.0, 0.5) / chart_edge_length(0.0, 1.0)
    expected_z = 1.0 + 10.0 * source_fraction
    expected_m = 10.0 + 100.0 * source_fraction

    for rows in ([first, second], [second, first]):
        union = gm.coverage_union_all(rows)
        assert union.coordinate_axes == 'XYZM'
        seam_records = {
            tuple(float(value) for value in coordinate)
            for polygon in (
                union.parts if union.geometry_type == 'MultiPolygon' else [union]
            )
            for coordinate in polygon.exterior.coords
            if abs(float(coordinate[0])) == 180.0 and float(coordinate[1]) == -15.0
        }
        assert seam_records
        assert all(abs(record[0]) == 180.0 for record in seam_records)
        assert all(
            record[2:] == pytest.approx((expected_z, expected_m), abs=2e-9)
            for record in seam_records
        )
        assert gm.covers(union, gm.Point(179, 0, space=space))
        assert gm.covers(union, gm.Point(-179, 0, space=space))
        assert not gm.covers(union, gm.Point(0, 0, space=space))


def test_geographic_coverage_union_keeps_oblique_source_ordinates() -> None:
    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    fraction = oblique_chart_arclength_fraction((0.0, 10.0), (60.0, 40.0), 0.5)
    expected_z = 10.0 + 200.0 * fraction
    assert fraction - 0.5 > 0.01
    left = gm.Polygon(
        [
            (0.0, 10.0, 10.0),
            (30.0, 25.0, expected_z),
            (60.0, 40.0, 210.0),
            (60.0, 70.0, 220.0),
            (0.0, 40.0, 20.0),
            (0.0, 10.0, 10.0),
        ],
        space=gm.Space(crs=crs),
    )
    right = gm.Polygon(
        [
            (60.0, 40.0, 210.0),
            (90.0, 40.0, 30.0),
            (90.0, 70.0, 40.0),
            (60.0, 70.0, 220.0),
            (60.0, 40.0, 210.0),
        ],
        space=gm.Space(crs=crs),
    )
    assert gm.coverage_is_valid([left, right])

    union = gm.coverage_union_all([left, right])

    assert union.coordinate_axes == 'XYZ'
    polygons = union.parts if union.geometry_type == 'MultiPolygon' else [union]
    samples = [
        coordinate
        for polygon in polygons
        for coordinate in polygon.exterior.coords
        if coordinate[:2] == (30.0, 25.0)
    ]
    assert samples
    assert all(
        sample[2] == pytest.approx(expected_z, rel=0.0, abs=2e-9) for sample in samples
    )
    assert abs(samples[0][2] - 110.0) > 1.0


def test_geographic_coverage_union_keeps_oblique_xyz_at_inserted_seam_vertices() -> (
    None
):
    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    source = gm.Polygon(
        [
            (120.0, 10.0, 10.0),
            (-120.0, 70.0, 210.0),
            (-120.0, 80.0, 220.0),
            (120.0, 20.0, 20.0),
            (120.0, 10.0, 10.0),
        ],
        space=gm.Space(crs=crs, model='chart'),
    )
    fraction = oblique_chart_arclength_fraction((120.0, 10.0), (240.0, 70.0), 0.5)
    expected_z = 10.0 + 200.0 * fraction
    assert fraction - 0.5 > 0.07
    assert abs(expected_z - 110.0) > 14.0

    union = gm.coverage_union_all(source)

    assert union.coordinate_axes == 'XYZ'
    polygons = union.parts if union.geometry_type == 'MultiPolygon' else [union]
    seam_samples = [
        coordinate
        for polygon in polygons
        for coordinate in polygon.exterior.coords
        if abs(coordinate[0]) == 180.0 and coordinate[1] == 40.0
    ]
    assert seam_samples
    assert all(
        coordinate[2] == pytest.approx(expected_z, rel=0.0, abs=2e-8)
        for coordinate in seam_samples
    )


def test_coverage_is_valid_keeps_subnormal_gap_width_in_distance_space() -> None:
    scale = 1.0e-162
    rows = gm.GeometryArray([
        gm.box(0.0, 0.0, scale, scale),
        gm.box(2.0 * scale, 0.0, 3.0 * scale, scale),
    ])

    assert gm.coverage_is_valid(rows)
    assert not gm.coverage_is_valid(rows, gap_width=1.1 * scale)


def test_coverage_free_functions_accept_geometry_array() -> None:
    grid = gm.GeometryArray(grid_rows())
    assert gm.coverage_is_valid(grid)
    assert gm.coverage_invalid_edges(grid)[0].is_empty
    assert gm.coverage_is_valid(gm.coverage_simplify(grid, 0.0))
    assert gm.coverage_is_valid(gm.coverage_clean(grid, grid_size=0.0))
    assert gm.coverage_union_all(grid).geometry_type == 'Polygon'


def test_coverage_union_normalize_is_stable() -> None:
    """Canonical presentation lives on normalize(); raw ring start may vary."""
    tiles = [gm.box(0, 0, 1, 1), gm.box(1, 0, 2, 1)]
    union = gm.coverage_union_all(tiles)
    assert union.area == pytest.approx(2.0)
    canonical = {union.normalize().to_wkt() for _ in range(20)}
    assert len(canonical) == 1
    assert canonical.pop() == 'POLYGON ((0 0, 1 0, 2 0, 2 1, 1 1, 0 1, 0 0))'


def test_coverage_union_dissolves_shared_edges() -> None:
    grid = [gm.box(i, j, i + 1, j + 1) for i in range(3) for j in range(3)]
    union = gm.coverage_union_all(grid)
    assert union.geometry_type == 'Polygon'
    assert union.area == pytest.approx(9.0)
    ring = [
        gm.box(i, j, i + 1, j + 1)
        for i in range(3)
        for j in range(3)
        if not (i == 1 and j == 1)
    ]
    holed = gm.coverage_union_all(ring)
    assert holed.area == pytest.approx(8.0)
    disjoint = gm.coverage_union_all([gm.box(0, 0, 1, 1), gm.box(5, 5, 6, 6)])
    assert disjoint.geometry_type == 'MultiPolygon'
    assert disjoint.area == pytest.approx(2.0)
    assert gm.coverage_union_all([
        gm.box(0, 0, 1, 1, space=gm.Space(crs=3857))
    ]).crs == gm.CRS('EPSG:3857')
    with pytest.raises(gm.GeometryTypeError, match='Polygon or MultiPolygon'):
        gm.coverage_union_all([gm.Point(0, 0)])
    empty = gm.coverage_union_all([])
    assert empty.geometry_type == 'Polygon'
    assert empty.is_empty
    with pytest.raises(gm.InvalidGeometryError):
        gm.coverage_union_all([gm.box(0, 0, 2, 2), gm.box(1, 1, 3, 3)])


def test_coverage_union_keeps_point_touching_parts_separate() -> None:
    """An all-exterior edge inventory may bypass arrangement without merging a touch."""
    touching = [gm.box(0, 0, 1, 1), gm.box(1, 1, 2, 2)]
    union = gm.coverage_union_all(touching)
    assert union.geometry_type == 'MultiPolygon'
    assert union.area == pytest.approx(2.0)


def test_coverage_union_mixed_axes_stays_homogeneous_in_sparse_path() -> None:
    xy = gm.box(0, 0, 1, 1)
    xyz = gm.box(3, 0, 4, 1).with_coordinates(z=7.0)
    xym = gm.box(6, 0, 7, 1).with_coordinates(m=9.0)
    xyzm = gm.box(9, 0, 10, 1).with_coordinates(z=11.0, m=12.0)
    xyz_second = gm.box(12, 0, 13, 1).with_coordinates(z=8.0)
    explicit_empty_xy = gm.from_wkt('MULTIPOLYGON (EMPTY, ((0 0, 1 0, 1 1, 0 1, 0 0)))')
    explicit_empty_xyz = gm.from_wkt(
        'MULTIPOLYGON Z (EMPTY, ((3 0 7, 4 0 8, 4 1 9, 3 1 10, 3 0 7)))'
    )

    cases = [
        (
            'xy_xyz',
            xy,
            xyz,
            'XY',
            [
                (0.0, 0.0),
                (1.0, 0.0),
                (1.0, 1.0),
                (0.0, 1.0),
                (0.0, 0.0),
                (3.0, 0.0),
                (4.0, 0.0),
                (4.0, 1.0),
                (3.0, 1.0),
                (3.0, 0.0),
            ],
        ),
        (
            'xyz_xym',
            xyz,
            xym,
            'XY',
            [
                (3.0, 0.0),
                (4.0, 0.0),
                (4.0, 1.0),
                (3.0, 1.0),
                (3.0, 0.0),
                (6.0, 0.0),
                (7.0, 0.0),
                (7.0, 1.0),
                (6.0, 1.0),
                (6.0, 0.0),
            ],
        ),
        (
            'xyz_xyzm',
            xyz,
            xyzm,
            'XYZ',
            [
                (3.0, 0.0, 7.0),
                (4.0, 0.0, 7.0),
                (4.0, 1.0, 7.0),
                (3.0, 1.0, 7.0),
                (3.0, 0.0, 7.0),
                (9.0, 0.0, 11.0),
                (10.0, 0.0, 11.0),
                (10.0, 1.0, 11.0),
                (9.0, 1.0, 11.0),
                (9.0, 0.0, 11.0),
            ],
        ),
        (
            'xyz_xyz',
            xyz,
            xyz_second,
            'XYZ',
            [
                (3.0, 0.0, 7.0),
                (4.0, 0.0, 7.0),
                (4.0, 1.0, 7.0),
                (3.0, 1.0, 7.0),
                (3.0, 0.0, 7.0),
                (12.0, 0.0, 8.0),
                (13.0, 0.0, 8.0),
                (13.0, 1.0, 8.0),
                (12.0, 1.0, 8.0),
                (12.0, 0.0, 8.0),
            ],
        ),
        (
            'explicit_empty_xy_xyz',
            explicit_empty_xy,
            explicit_empty_xyz,
            'XY',
            [
                (0.0, 0.0),
                (1.0, 0.0),
                (1.0, 1.0),
                (0.0, 1.0),
                (0.0, 0.0),
                (3.0, 0.0),
                (4.0, 0.0),
                (4.0, 1.0),
                (3.0, 1.0),
                (3.0, 0.0),
            ],
        ),
    ]
    for name, left, right, axes, expected in cases:
        for order, rows in (('forward', (left, right)), ('reverse', (right, left))):
            label = f'{name}/{order}'
            result = gm.coverage_union_all(list(rows))
            assert result.geometry_type == 'MultiPolygon', label
            assert result.coordinate_axes == axes, label
            assert result.area == pytest.approx(2.0), label
            assert all(part.coordinate_axes == axes for part in result.parts), label
            actual = [
                coordinate
                for polygon in result.coords.to_nested()
                for ring in polygon
                for coordinate in ring
            ]
            assert sorted(actual) == sorted(expected), label


def test_coverage_union_all_empty_members_use_declared_union_axes() -> None:
    cases = [
        (
            gm.from_wkt('MULTIPOLYGON (EMPTY)'),
            gm.from_wkt('MULTIPOLYGON Z (EMPTY)'),
            'XYZ',
        ),
        (
            gm.from_wkt('MULTIPOLYGON Z (EMPTY)'),
            gm.from_wkt('MULTIPOLYGON M (EMPTY)'),
            'XYZM',
        ),
    ]
    for left, right, axes in cases:
        for rows in ((left, right), (right, left)):
            result = gm.coverage_union_all(list(rows))
            assert result.geometry_type == 'Polygon'
            assert result.is_empty
            assert result.coordinate_axes == axes
            assert result.area == 0.0


@pytest.mark.parametrize('model', ['planar', 'chart'])
def test_coverage_operations_reject_individually_invalid_polygon_rows(
    model: Literal['planar', 'chart'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    bowtie = gm.from_wkt('POLYGON ((0 0, 2 2, 0 2, 2 0, 0 0))', space=space)
    disjoint = gm.box(5, 0, 6, 1, space=space)
    shared_edge = gm.Polygon([(0, 0), (2, 2), (3, 0)], space=space)
    for rows in ([bowtie], [bowtie, disjoint], [bowtie, shared_edge]):
        assert not gm.coverage_is_valid(rows)
        with pytest.raises(gm.InvalidGeometryError):
            gm.coverage_union_all(rows)
        for tolerance in (0.0, 0.5):
            with pytest.raises(gm.InvalidGeometryError):
                gm.coverage_simplify(rows, tolerance)
        with pytest.raises(gm.InvalidGeometryError):
            gm.coverage_clean(rows, grid_size=0, gap_width=0)


def test_coverage_clean_rejects_retraced_spur() -> None:
    import shapely

    row = gm.from_wkt('POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0, -2 0, 0 0))')
    assert not shapely.is_valid(shapely.from_wkt(row.to_wkt()))
    with pytest.raises(gm.InvalidGeometryError, match='individually valid'):
        gm.coverage_clean([row, gm.box(2, 0, 6, 4)], grid_size=0)


def test_geographic_invalid_edges_preserve_retraced_source_support() -> None:
    import shapely

    space = gm.Space(crs='OGC:CRS84', model='chart')
    row = gm.from_wkt(
        'POLYGON ZM ((0 0 0 0, 2 0 20 200, 2 2 22 220, '
        '2 0 24 240, 0 0 2 20, 0 -2 4 40, -2 -2 6 60, 0 0 0 0))',
        space=space,
    )
    overlap = gm.from_wkt(
        'POLYGON ((0.5 -0.5, 1.5 -0.5, 1.5 0.5, 0.5 0.5, 0.5 -0.5))',
        space=space,
    )
    edges = gm.coverage_invalid_edges([row, overlap])
    expected = shapely.from_wkt(
        'MULTILINESTRING ((0 0, 2 0, 2 2), (0 0, 0 -2, -2 -2, 0 0))',
    )
    assert shapely.equals(shapely.from_wkt(edges[0].to_wkt()), expected)
    assert edges[1].is_empty


def test_coverage_union_matches_shapely_oracle() -> None:
    import shapely

    cases = [
        [gm.box(i, j, i + 1, j + 1) for i in range(4) for j in range(4)],
        [
            gm.box(i, j, i + 1, j + 1)
            for i in range(3)
            for j in range(3)
            if not (i == 1 and j == 1)
        ],
        [gm.box(0, 0, 1, 1), gm.box(2, 2, 3, 3)],
    ]
    for rows in cases:
        ours = gm.coverage_union_all(rows)
        theirs = shapely.coverage_union_all(
            shapely.from_wkt([g.to_wkt() for g in rows])
        )
        assert ours.area == pytest.approx(shapely.area(theirs)), [
            g.to_wkt() for g in rows
        ]


def test_coverage_validity_matches_shapely_oracle() -> None:
    import shapely

    cases = [
        grid_rows(),
        [gm.box(0, 0, 1.05, 1), gm.box(1, 0, 2, 1)],
        [
            gm.box(0, 0, 1, 2),
            gm.from_wkt('POLYGON ((1 0, 2 0, 2 1, 1 1, 1 0))'),
            gm.from_wkt('POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))'),
        ],
        [gm.box(0, 0, 1, 1), gm.box(2, 2, 3, 3)],
    ]
    for rows in cases:
        ours = gm.coverage_is_valid(rows)
        theirs = bool(
            shapely.coverage_is_valid([shapely.from_wkt(g.to_wkt()) for g in rows])
        )
        assert ours == theirs, [g.to_wkt() for g in rows]


def test_three_polygons_sharing_one_edge_is_invalid() -> None:
    """An interface must be matched by exactly two rows; a third claimant is invalid."""
    triple = gm.GeometryArray([
        gm.box(0, 0, 1, 1),
        gm.box(1, 0, 2, 1),
        gm.box(1, 0, 1.5, 1),
    ])
    assert not gm.coverage_is_valid(triple)
    assert not any(g.is_empty for g in gm.coverage_invalid_edges(triple))


@pytest.mark.parametrize('copies', [2, 3, 5])
def test_coincident_rows_are_invalid_coverage(copies: int) -> None:
    """Repeated boundaries enclose overlap, not a shared interface."""
    first = gm.box(0, 0, 1, 1)
    # Equivalent presentation with a different ring start and orientation.
    second = gm.from_wkt('POLYGON ((1 1, 1 0, 0 0, 0 1, 1 1))')
    rows = gm.GeometryArray([first, *[second] * (copies - 1)])
    assert not gm.coverage_is_valid(rows)
    assert all(not edge.is_empty for edge in gm.coverage_invalid_edges(rows))
    for operation in (
        lambda: gm.coverage_union_all(rows),
        lambda: gm.coverage_simplify(rows, 0.0),
    ):
        with pytest.raises(gm.InvalidGeometryError, match='valid polygonal coverage'):
            operation()


def test_adjacent_coverage_rows_can_have_identical_bounds() -> None:
    rows = gm.from_wkt([
        'POLYGON ((0 0, 1 0, 1 1, 0 0))',
        'POLYGON ((0 0, 1 1, 0 1, 0 0))',
    ])
    assert gm.coverage_is_valid(rows)
    assert all(edge.is_empty for edge in gm.coverage_invalid_edges(rows))
    assert gm.equals(gm.coverage_union_all(rows), gm.box(0, 0, 1, 1))


def test_check_and_do_coverage_operations_reject_invalid_input() -> None:
    overlap = gm.GeometryArray([gm.box(0, 0, 1.2, 1), gm.box(1, 0, 2, 1)])
    for operation in (
        lambda: gm.coverage_union_all(overlap),
        lambda: gm.coverage_simplify(overlap, 0.1),
        lambda: gm.coverage_union_all(list(overlap)),
        lambda: gm.coverage_simplify(list(overlap), 0.1),
    ):
        with pytest.raises(
            gm.InvalidGeometryError,
            match=r'valid polygonal coverage.*coverage_invalid_edges.*coverage_clean',
        ) as exc_info:
            operation()
        assert type(exc_info.value) is gm.InvalidGeometryError
        assert exc_info.value.operation in {'coverage_union_all', 'coverage_simplify'}


def test_coverage_union_keeps_validity_gate_distinct_from_union_all() -> None:
    """The coverage fast path must not silently become a general dissolve."""
    overlap = [gm.box(0, 0, 1.2, 1), gm.box(1, 0, 2, 1)]
    assert gm.union_all(overlap).area == pytest.approx(2.0)
    with pytest.raises(gm.InvalidGeometryError, match='valid polygonal coverage'):
        gm.coverage_union_all(overlap)


def test_coverage_union_rejects_tjunction() -> None:
    """T-junction coverages fail the precondition through coverage_union_all too."""
    tjoin = gm.GeometryArray([
        gm.box(0, 0, 1, 2),
        gm.from_wkt('POLYGON ((1 0, 2 0, 2 1, 1 1, 1 0))'),
        gm.from_wkt('POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))'),
    ])
    assert not gm.coverage_is_valid(tjoin)
    for operation in (
        lambda: gm.coverage_union_all(tjoin),
        lambda: gm.coverage_union_all(list(tjoin)),
    ):
        with pytest.raises(
            gm.InvalidGeometryError,
            match=r'valid polygonal coverage.*coverage_invalid_edges.*coverage_clean',
        ) as exc_info:
            operation()
        assert exc_info.value.operation == 'coverage_union_all'


def test_coverage_union_rejects_gap_under_width() -> None:
    """gap_width is a coverage_is_valid concern; union always uses exact match.

    A narrow gap is still a *valid* exact coverage (no shared edge required
    across a gap), so coverage_union_all dissolves the disjoint parts. Document
    that union does not apply gap_width — rejection for gap is only via
    coverage_is_valid(gap_width=...).
    """
    gap = gm.GeometryArray([gm.box(0, 0, 0.999, 1), gm.box(1, 0, 2, 1)])
    assert gm.coverage_is_valid(gap)
    assert not gm.coverage_is_valid(gap, gap_width=0.01)
    # Exact-match union still accepts (two components); not a rejection class.
    union = gm.coverage_union_all(gap)
    assert union.geometry_type == 'MultiPolygon'
    assert union.area == pytest.approx(0.999 + 1.0)


@pytest.mark.parametrize(
    'simplify_boundary',
    [
        pytest.param(True, id='simplify-exterior'),
        pytest.param(False, id='preserve-exterior'),
    ],
)
def test_coverage_simplify_walks_open_exterior_chains(
    simplify_boundary: bool,
) -> None:
    """A removable exterior kink must not make an open shared chain look cyclic."""
    left = gm.from_wkt(
        'POLYGON ((0 0, 0.5 0.035, 1 0, 1 1, 0 1, 0 0))',
        crs=3857,
    )
    right = gm.from_wkt(
        'POLYGON ((1 0, 2 0, 2 1, 1 1, 1 0))',
        crs=3857,
    )
    rows = gm.GeometryArray([left, right], space=gm.Space(crs=3857))

    assert [geometry.is_valid for geometry in rows] == [True, True]
    assert gm.coverage_is_valid(rows)

    simplified = gm.coverage_simplify(
        rows,
        0.2,
        method='vw',
        simplify_boundary=simplify_boundary,
    )

    assert len(simplified) == 2
    assert simplified.crs == gm.CRS('EPSG:3857')
    assert gm.coverage_is_valid(simplified)
    expected = (
        [
            gm.box(0, 0, 1, 1, space=gm.Space(crs=3857)),
            gm.box(1, 0, 2, 1, space=gm.Space(crs=3857)),
        ]
        if simplify_boundary
        else [left, right]
    )
    assert [
        gm.equals(got, want) for got, want in zip(simplified, expected, strict=True)
    ] == [
        True,
        True,
    ]


@pytest.mark.parametrize('with_m', [False, True], ids=['xyz', 'xyzm'])
def test_planar_geographic_simplify_then_cut_uses_coordinate_fraction(
    with_m: bool,
) -> None:
    crs = '+proj=longlat +a=7000000 +rf=150 +type=crs'
    space = gm.Space(crs=crs, model='planar')
    ring = [
        (0.0, 45.0, 35.25, 551.0),
        (90.0, 54.0, 40.0, 600.0),
        (180.0, 63.0, 45.0, 675.0),
        (275.0, 72.5, 49.5, 726.0),
        (275.0, 82.5, 60.0, 800.0),
        (180.0, 73.0, 55.0, 775.0),
        (90.0, 64.0, 50.0, 650.0),
        (0.0, 55.0, 45.0, 600.0),
        (0.0, 45.0, 35.25, 551.0),
    ]
    records = [coordinate if with_m else coordinate[:3] for coordinate in ring]
    source = gm.Polygon(records, space=space)
    simplified = gm.coverage_simplify(source, 0.1, method='vw')
    coordinates = list(simplified[0].exterior.coords)
    assert simplified[0].space == space
    assert simplified[0].coordinate_axes == ('XYZM' if with_m else 'XYZ')
    assert coordinates[-1] == coordinates[0]
    assert len(coordinates) < len(records)
    assert records[0] in coordinates
    assert records[3] in coordinates
    assert all(
        coordinate[:2] not in {(90.0, 54.0), (180.0, 63.0)}
        for coordinate in coordinates
    )

    xy_source = gm.Polygon([(x, y) for x, y, *_ in ring], space=space)
    xy_simplified = gm.coverage_simplify(xy_source, 0.1, method='vw')
    assert [(x, y) for x, y, *_ in coordinates] == list(
        xy_simplified[0].exterior.coords
    )
    cutter = gm.box(0.0, 0.0, 137.5, 90.0, space=space)
    clipped = gm.intersection(simplified[0], cutter)
    xy_clipped = gm.intersection(xy_simplified[0], cutter)
    assert clipped.coordinate_axes == ('XYZM' if with_m else 'XYZ')
    assert [(x, y) for x, y, *_ in clipped.exterior.coords] == list(
        xy_clipped.exterior.coords
    )
    sample = next(
        coordinate
        for coordinate in clipped.exterior.coords
        if coordinate[:2] == (137.5, 58.75)
    )
    parameter = 137.5 / 275.0
    assert sample[2] == pytest.approx(
        35.25 + (49.5 - 35.25) * parameter, rel=0.0, abs=2e-8
    )
    if with_m:
        assert sample[3] == pytest.approx(
            551.0 + (726.0 - 551.0) * parameter, rel=0.0, abs=2e-7
        )


def test_coverage_simplify_preserves_topology() -> None:
    left = gm.from_wkt(
        'POLYGON ((0 0, 1 0, 1.05 0.25, 0.95 0.5, 1.05 0.75, 1 1, 0 1, 0 0))',
        space=gm.Space(crs=3857),
    )
    right = gm.from_wkt(
        'POLYGON ((1 0, 2 0, 2 1, 1 1, 1.05 0.75, 0.95 0.5, 1.05 0.25, 1 0))',
        space=gm.Space(crs=3857),
    )
    arr = gm.GeometryArray([left, right], space=gm.Space(crs=3857))
    assert gm.coverage_is_valid(arr)
    out = gm.coverage_simplify(arr, 0.5)
    assert gm.coverage_is_valid(out)
    assert [g.to_wkt() for g in out] == [
        'POLYGON ((1 0, 1 1, 0 1, 0 0, 1 0))',
        'POLYGON ((1 0, 2 0, 2 1, 1 1, 1 0))',
    ]
    assert out.crs == gm.CRS('EPSG:3857')
    assert sum(g.area for g in out) == pytest.approx(sum(g.area for g in arr), rel=0.1)
    pinned = gm.coverage_simplify(arr, 0.5, simplify_boundary=False)
    assert gm.coverage_is_valid(pinned)
    measured = gm.GeometryArray([g.with_coordinates(z=1.0) for g in grid_rows()])
    carried = gm.coverage_simplify(measured, 0.1)
    assert all(g.has_z for g in carried)
    assert all(z == 1.0 for geom in carried for z in geom.coords.z)


def test_coverage_simplify_remains_valid_across_aggressive_tolerances() -> None:
    """One exact chain decision stays shared across multipart rows."""
    left = gm.from_wkt(
        'POLYGON ((0 0, 1 0, 1.05 0.25, 0.95 0.5, 1.05 0.75, 1 1, 0 1, 0 0))'
    )
    right = gm.from_wkt(
        'POLYGON ((1 0, 2 0, 2 1, 1 1, 1.05 0.75, 0.95 0.5, 1.05 0.25, 1 0))'
    )
    rows = [
        gm.MultiPolygon([left, gm.box(10, 0, 11, 1)]),
        right,
        gm.box(11, 0, 12, 1),
    ]
    assert gm.coverage_is_valid(rows)
    for tolerance in (0.0, 0.01, 0.1, 0.5, 1.0, 1.1, 2.0, 10.0, 100.0):
        simplified = gm.coverage_simplify(rows, tolerance)
        assert gm.coverage_is_valid(simplified), (
            tolerance,
            [geometry.to_wkt() for geometry in simplified],
        )


def test_coverage_dp_keeps_vertex_when_shortcut_projection_clamps() -> None:
    """DP measures a removable vertex to the finite shortcut segment."""
    polygon = gm.from_wkt('POLYGON ((0 0, 6 3, 5 0, 25 -5, 0 -5, 0 0))')
    vertex = gm.Point(6, 3)
    tolerance = 3.1

    # The projection of (6, 3) onto the supporting line of (0, 0)-(5, 0)
    # is (6, 0), past the shortcut's endpoint. Its finite-segment distance
    # is therefore the witnessed endpoint distance sqrt(10), above tolerance.
    assert math.sqrt(10.0) > tolerance
    simplified = gm.coverage_simplify([polygon], tolerance, method='dp')[0]

    assert gm.covers(simplified.boundary(), vertex)


def test_coverage_simplify_matches_shapely_oracle() -> None:
    import shapely

    left = gm.from_wkt(
        'POLYGON ((0 0, 1 0, 1.05 0.25, 0.95 0.5, 1.05 0.75, 1 1, 0 1, 0 0))'
    )
    right = gm.from_wkt(
        'POLYGON ((1 0, 2 0, 2 1, 1 1, 1.05 0.75, 0.95 0.5, 1.05 0.25, 1 0))'
    )
    ours = gm.coverage_simplify([left, right], 0.5)
    theirs = shapely.coverage_simplify(
        [shapely.from_wkt(g.to_wkt()) for g in (left, right)], 0.5
    )
    for got, want in zip(ours, theirs, strict=True):
        assert shapely.equals(shapely.from_wkt(got.to_wkt()), want), (
            got.to_wkt(),
            want.wkt,
        )


def test_coverage_clean_overlap_rules_and_gaps() -> None:
    overlap = gm.GeometryArray([gm.box(0, 0, 1.2, 1), gm.box(1, 0, 2, 1)])
    assert not gm.coverage_is_valid(overlap)
    expected: dict[str, list[float]] = {
        'longest_border': [1.2, 0.8],
        'max_area': [1.2, 0.8],
        'min_area': [1.0, 1.0],
        'min_index': [1.2, 0.8],
    }
    for rule, areas in expected.items():
        out = gm.coverage_clean(overlap, grid_size=0, overlap_rule=rule)
        assert [g.area for g in out] == pytest.approx(areas)
        assert gm.coverage_is_valid(out)
    reversed_overlap = gm.GeometryArray(list(reversed(overlap)))
    reversed_cleaned = gm.coverage_clean(
        reversed_overlap,
        grid_size=0,
        overlap_rule='longest_border',
    )
    assert [g.area for g in reversed_cleaned] == pytest.approx([1.0, 1.0])
    outer = gm.from_wkt(
        'POLYGON ((0 0, 3 0, 3 3, 0 3, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1))'
    )
    inner = gm.box(1.005, 1.005, 1.995, 1.995)
    ring = gm.GeometryArray([outer, inner])
    merged = gm.coverage_clean(ring, grid_size=0, gap_width=0.05)
    assert sum(g.area for g in merged) == pytest.approx(9.0)
    assert gm.coverage_is_valid(merged)
    kept = gm.coverage_clean(ring, grid_size=0)
    assert sum(g.area for g in kept) == pytest.approx(8.9801)
    near = gm.GeometryArray([gm.box(0, 0, 1.0000001, 1), gm.box(1, 0, 2, 1)])
    assert not gm.coverage_is_valid(near)
    unchanged_default = gm.coverage_clean(near)
    assert gm.coverage_is_valid(unchanged_default)
    coordinates = np.asarray(unchanged_default.coords, dtype=np.float64)
    assert sorted(set(coordinates[:, 0])) == [
        0.0,
        1.0,
        1.0000001,
        2.0,
    ]
    healed = gm.coverage_clean(near, grid_size=1e-6)
    assert gm.coverage_is_valid(healed)
    grid = gm.GeometryArray(grid_rows())
    identity = gm.coverage_clean(grid, grid_size=0)
    assert gm.coverage_is_valid(identity)
    assert [g.area for g in identity] == pytest.approx([1.0] * 4)
    assert identity.to_wkb() == grid.to_wkb()
    twice = gm.coverage_clean(identity)
    assert twice.to_wkb() == identity.to_wkb()


def test_coverage_clean_longest_border_orders_individual_length_overflow() -> None:
    rows = gm.GeometryArray([
        gm.box(-1.6e308, -1.7e308, 1.6e308, 1.7e308),
        gm.box(-1.7e308, 0.0, 1.7e308, 1.0e308),
    ])
    overlap = gm.Point(0.0, 0.5e308)
    output = gm.coverage_clean(rows, grid_size=0, overlap_rule='longest_border')
    assert not gm.contains(output[0], overlap)
    assert gm.contains(output[1], overlap)

    reversed_output = gm.coverage_clean(
        gm.GeometryArray(list(reversed(rows))),
        grid_size=0,
        overlap_rule='longest_border',
    )
    assert gm.contains(reversed_output[0], overlap)
    assert not gm.contains(reversed_output[1], overlap)

    scaled_rows = gm.GeometryArray([
        gm.box(-1.6, -1.7, 1.6, 1.7),
        gm.box(-1.7, 0.0, 1.7, 1.0),
    ])
    scaled_output = gm.coverage_clean(
        scaled_rows,
        grid_size=0,
        overlap_rule='longest_border',
    )
    assert not gm.contains(scaled_output[0], gm.Point(0.0, 0.5))
    assert gm.contains(scaled_output[1], gm.Point(0.0, 0.5))


def test_coverage_clean_longest_border_orders_overflowed_sums_with_finite_edges() -> (
    None
):
    rows = gm.GeometryArray([
        gm.box(0.0, -1.7e308, 1.5e308, 1.7e308),
        gm.box(-1.7e308, 0.0, 1.7e308, 1.0e308),
    ])
    output = gm.coverage_clean(rows, grid_size=0, overlap_rule='longest_border')
    assert not gm.contains(output[0], gm.Point(0.75e308, 0.5e308))
    assert gm.contains(output[1], gm.Point(0.75e308, 0.5e308))

    scaled_rows = gm.GeometryArray([
        gm.box(0.0, -0.017, 0.015, 0.017),
        gm.box(-0.017, 0.0, 0.017, 0.01),
    ])
    scaled_output = gm.coverage_clean(
        scaled_rows,
        grid_size=0,
        overlap_rule='longest_border',
    )
    assert not gm.contains(scaled_output[0], gm.Point(0.0075, 0.005))
    assert gm.contains(scaled_output[1], gm.Point(0.0075, 0.005))


def test_coverage_clean_longest_border_keeps_overflowed_tie_order() -> None:
    rows = gm.GeometryArray([
        gm.box(-1.7e308, 0.0, 1.7e308, 1.5e308),
        gm.box(0.0, -1.7e308, 1.5e308, 1.7e308),
    ])
    overlap = gm.Point(0.75e308, 0.75e308)
    output = gm.coverage_clean(rows, grid_size=0, overlap_rule='longest_border')
    assert gm.contains(output[0], overlap)
    assert not gm.contains(output[1], overlap)

    reversed_output = gm.coverage_clean(
        gm.GeometryArray(list(reversed(rows))),
        grid_size=0,
        overlap_rule='longest_border',
    )
    assert gm.contains(reversed_output[0], overlap)
    assert not gm.contains(reversed_output[1], overlap)


def test_coverage_clean_publishes_shared_bits_and_source_ordinates() -> None:
    import numpy as np

    rows = gm.GeometryArray([
        gm.box(0, 0, 1.2, 1).with_coordinates(z=7.0, m=11.0),
        gm.box(1, 0, 2, 1).with_coordinates(z=7.0, m=11.0),
    ])
    out = gm.coverage_clean(rows)
    assert all(geometry.coordinate_axes == 'XYZM' for geometry in out)
    assert all(z == 7.0 for geometry in out for z in geometry.coords.z)
    assert all(m == 11.0 for geometry in out for m in geometry.coords.m)

    expected = np.asarray([[1.2, 0.0], [1.2, 1.0]], dtype=np.float64)
    expected_bits = {tuple(row) for row in expected.view(np.uint64)}
    shared_bits = []
    for geometry in out:
        coordinates = np.asarray(geometry.force_2d().coords, dtype=np.float64)
        selected = coordinates[
            (coordinates[:, 0] == 1.2)
            & ((coordinates[:, 1] == 0.0) | (coordinates[:, 1] == 1.0))
        ]
        shared_bits.append({tuple(row) for row in selected.view(np.uint64)})
    assert shared_bits == [expected_bits, expected_bits]

    mixed = gm.coverage_clean(
        gm.GeometryArray([
            gm.box(0, 0, 1.2, 1).with_coordinates(z=5.0),
            gm.box(1, 0, 2, 1),
        ])
    )
    assert [geometry.coordinate_axes for geometry in mixed] == ['XYZ', 'XY']


def test_coverage_clean_deterministic_jitter_corpus() -> None:
    """Pinned near-coverages stay valid and conserve their union area."""
    jitters = (
        (
            (0.012, -0.009),
            (-0.018, 0.021),
            (0.0, 0.015),
            (0.027, -0.024),
            (-0.006, 0.003),
            (0.019, -0.011),
        ),
        (
            (-0.03, 0.03),
            (0.03, -0.03),
            (-0.02, 0.01),
            (0.01, -0.02),
            (0.025, 0.005),
            (-0.005, -0.025),
        ),
        (
            (0.0, 0.0),
            (1e-9, -1e-9),
            (-1e-7, 1e-7),
            (0.02, 0.02),
            (-0.02, -0.02),
            (0.01, -0.01),
        ),
    )
    for case in jitters:
        rows = []
        for index, (x_jitter, y_jitter) in enumerate(case):
            i, j = divmod(index, 2)
            rows.append(gm.box(i, j, i + 1 + x_jitter, j + 1 + y_jitter))
        arr = gm.GeometryArray(rows)
        out = gm.coverage_clean(arr, grid_size=0)
        assert gm.coverage_is_valid(out)
        union_in = gm.union_all(list(arr)).area
        union_out = gm.union_all([g for g in out if not g.is_empty]).area
        assert union_out == pytest.approx(union_in, rel=1e-06)


def test_fully_matched_edges_still_require_opposite_interiors() -> None:
    # Every edge appears exactly twice, yet the large polygon overlaps both
    # halves. No two entire rows have identical bounds or boundary segments.
    parent = gm.from_wkt('POLYGON ((0 0,1 0,2 0,2 1,1 1,0 1,0 0))')
    left, right = gm.box(0, 0, 1, 1), gm.box(1, 0, 2, 1)
    rows = gm.GeometryArray([right, None, parent, left])[[2, 1, 3, 0]]
    assert not gm.coverage_is_valid(rows)
    edges = gm.coverage_invalid_edges(rows)
    assert edges[1] is None
    assert all(not edges[row].is_empty for row in (0, 2, 3))
    with pytest.raises(gm.InvalidGeometryError):
        gm.coverage_union_all(rows)
    with pytest.raises(gm.InvalidGeometryError):
        gm.coverage_simplify(rows, 0)
    cleaned = gm.coverage_clean(rows, overlap_rule='min_index')
    assert gm.equals(cleaned[0], parent)
    assert cleaned[1] is None and cleaned[2].is_empty and cleaned[3].is_empty


@pytest.mark.parametrize('padding', [0, 64])
def test_rank_cartesian_coverage_before_rounding_area(padding: int) -> None:
    # The triangular notch is smaller than one ULP of the reported area. It
    # must nevertheless decide ownership in both inline and tree row sets.
    eps = 2.0**-30
    smaller = gm.Polygon([(0, eps), (eps, 0), (1, 0), (1, 1), (0, 1)])
    larger = gm.box(0, 0, 1, 1)
    assert smaller.area == larger.area
    empties = [gm.from_wkt('POLYGON EMPTY')] * padding
    point = gm.Point(0.5, 0.5)
    for first, last, rule in (
        (smaller, larger, 'max_area'),
        (larger, smaller, 'min_area'),
    ):
        cleaned = gm.coverage_clean(
            [first, *empties, last], grid_size=0, overlap_rule=rule
        )
        assert not gm.covers(cleaned[0], point)
        assert gm.covers(cleaned[-1], point)


@pytest.mark.parametrize('rule', ['min_area', 'max_area'])
def test_equal_area_parcels_choose_lowest_gathered_row(
    rule: Literal['min_area', 'max_area'],
) -> None:
    # Each box has area two and they overlap by one. Reversing the packed
    # rows swaps the winning source but the first logical row always owns two.
    parcels = gm.boxes([0, 1], [0, 0], [2, 3], [1, 1])
    for selection in ([0, 1], [1, 0]):
        cleaned = gm.coverage_clean(parcels[selection], overlap_rule=rule)
        assert cleaned.area.tolist() == [2.0, 1.0]


def test_packed_union_admits_only_selected_polygon_boundaries() -> None:
    import shapely

    # The first face is deliberately concave, the second has a hole. Reverse
    # their row order, keep the null slot and leave the invalid bow-tie out.
    rows = gm.from_wkt([
        'POLYGON ((0 0, 3 0, 3 2, 1 1, 0 2, 0 0))',
        None,
        'POLYGON ((3 0, 6 0, 6 2, 3 2, 3 0), (4 0.5, 5 0.5, 5 1.5, 4 1.5, 4 0.5))',
        'POLYGON ((10 0, 12 2, 10 2, 12 0, 10 0))',
    ])
    result = gm.coverage_union_all(rows[[2, 1, 0]])
    expected = shapely.from_wkt(
        'POLYGON ((0 0, 6 0, 6 2, 3 2, 1 1, 0 2, 0 0), (4 0.5, 5 0.5, 5 1.5, 4 1.5, 4 0.5))'
    )
    assert shapely.equals(shapely.from_wkb(result.to_wkb()), expected)
    with pytest.raises(gm.InvalidGeometryError, match='valid polygonal coverage'):
        gm.coverage_union_all(rows[[2, 1, 0, 3]])
    with pytest.raises(gm.InvalidGeometryError, match='valid polygonal coverage'):
        gm.coverage_union_all(rows[[2, 0, 2]])
