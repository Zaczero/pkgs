"""Directed joins use geographic site identity and retain source chart edges."""

from __future__ import annotations

import math

import gometry as gm
import numpy as np
import pytest

from tests._support import WEST_RADIAN_SOUTH_GRAD_CRS


@pytest.mark.parametrize(('crs', 'seam'), [(4326, 180.0), (4807, 200.0)])
def test_directed_merge_joins_forward_seam_aliases(crs: int, seam: float) -> None:
    source = gm.MultiLineString(
        [[(seam - 10, 0), (seam, 0)], [(-seam, 0), (-seam + 10, 0)]],
        space=gm.Space(crs=crs, model='chart'),
    )
    result = source.line_merge(directed=True)
    assert isinstance(result, gm.LineString)
    assert result.crs == source.crs
    assert gm.equals(result, source)
    assert result.length == pytest.approx(source.length, rel=1e-10)


def test_directed_merge_does_not_reverse_opposed_seam_lines() -> None:
    source = gm.MultiLineString(
        [[(170, 0), (180, 0)], [(-170, 0), (-180, 0)]],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert source.line_merge(directed=True) == source


@pytest.mark.parametrize('model', ['planar', 'chart'])
@pytest.mark.parametrize('directed', [False, True])
def test_merge_uses_the_source_models_endpoint_identity(model, directed: bool) -> None:
    space = gm.Space(crs=4326, model=model)
    right = [(-180, 0, 2, 20), (-170, 0, 3, 30)]
    # An undirected walk must transport the right branch in reverse.
    source = gm.MultiLineString(
        [[(170, 0, 1, 10), (180, 0, 2, 20)], right if directed else right[::-1]],
        space=space,
    )
    result = source.line_merge(directed=directed)
    assert result.space == space
    assert gm.equals(result, source)
    if model == 'planar':
        assert isinstance(result, gm.MultiLineString)
        assert len(result.parts) == 2
        return
    assert isinstance(result, gm.LineString)
    coords = [tuple(point) for point in result.coords]
    assert {coords[0], coords[-1]} == {(170, 0, 1, 10), (-170, 0, 3, 30)}
    assert all(point[2:] == (2, 20) for point in coords[1:-1])
    assert len(coords) >= 3


def test_directed_seam_join_keeps_distinct_ordinate_occurrences_and_nullable_rows() -> (
    None
):
    source = gm.from_wkt(
        'MULTILINESTRING ZM ((170 0 1 10, 180 0 3 30), (-180 0 4 40, -170 0 5 50))',
        space=gm.Space(crs=4326, model='chart', epoch=2025),
    )
    result = source.line_merge(directed=True)
    assert isinstance(result, gm.LineString)
    assert result.epoch == source.epoch
    assert result.coordinate_axes == 'XYZM'
    np.testing.assert_array_equal(
        np.asarray(result.coords)[:, 2:],
        [
            [1, 10],
            [3, 30],
            [4, 40],
            [5, 50],
        ],
    )
    assert result.length == pytest.approx(source.length, rel=1e-10)
    rows = gm.GeometryArray([None, source, source])[::-1].line_merge(directed=True)
    assert rows.epoch == result.epoch
    assert rows.to_wkt() == [
        result.to_wkt(),
        result.to_wkt(),
        None,
    ]


@pytest.mark.parametrize('spelling', [-180, 180])
@pytest.mark.parametrize('directed', [False, True])
@pytest.mark.parametrize('reverse', [False, True])
def test_chart_merge_resolves_conflicts_at_a_join_independently_of_spelling(
    spelling: int, directed: bool, reverse: bool
) -> None:
    space = gm.Space(crs=4326, model='chart', epoch=2025)
    members = [
        [(179, 0, 30, 10), (180, 0, 31, 11)],
        [(spelling, 0, 99, 19), (-179, 0, 98, 20)],
    ]
    if reverse:
        members = [member[::-1] for member in reversed(members)]
    source = gm.MultiLineString(members, space=space)
    result = source.line_merge(directed=directed)
    assert isinstance(result, gm.LineString)
    assert result.space == source.space
    assert gm.equals(result, source)
    assert result.length == pytest.approx(source.length, rel=1e-10)
    coords = [tuple(point) for point in result.coords]
    if directed:
        assert coords[0][0] == (-179 if reverse else 179)
    if coords[0][0] == -179:
        coords.reverse()
    assert [point[:3] for point in (coords[0], coords[-1])] == [
        (179, 0, 30),
        (-179, 0, 98),
    ]
    assert all(abs(point[0]) == 180 for point in coords[1:-1])
    if directed:
        assert result.coordinate_axes == 'XYZM'
        assert [point[2:] for point in coords] == [
            (30, 10),
            (31, 11),
            (99, 19),
            (98, 20),
        ]
    else:
        assert result.coordinate_axes == 'XYZ'
        assert {point[2] for point in coords[1:-1]} == {65}


@pytest.mark.parametrize('reverse', [False, True])
def test_chart_merge_queries_source_interiors_on_the_retained_edge(
    reverse: bool,
) -> None:
    space = gm.Space(crs=4326, model='chart')
    # The midpoint at the seam is in the Chart edge; the raw chord instead
    # passes through Greenwich. Neither interior location is a merge junction.
    crossing = [(170, -10, 100, 30), (-170, 10, 200, 50)]
    if reverse:
        crossing.reverse()
    members = [
        crossing,
        [(180, 0, 50, 40), (180, 1, 55, 41)],
        [(0, 0, 20, 10), (0, 1, 30, 11)],
    ]
    edge = gm.LineString(crossing, space=space)
    assert gm.covers(edge, gm.Point(180, 0, space=space))
    assert not gm.covers(edge, gm.Point(0, 0, space=space))

    source = gm.MultiLineString(members, space=space)
    result = source.line_merge()
    assert isinstance(result, gm.MultiLineString)
    assert len(result.parts) == 3
    assert result.coordinate_axes == 'XYZM'
    assert gm.equals(result, source)
    by_xy = {(x, y): (z, m) for part in result.parts for x, y, z, m in part.coords}
    # Symmetry makes the seam half the source ellipsoid arclength in both orders.
    assert by_xy[180, 0] == pytest.approx((100, 40), rel=0.0, abs=2e-9)
    assert by_xy[0, 0] == (20, 10)


@pytest.mark.parametrize('crs', [None, 4326])
def test_directed_join_keeps_distinct_signed_zero_ordinates(crs) -> None:
    source = gm.from_wkt(
        'MULTILINESTRING ZM ((0 0 1 -1, 1 0 -0 -0), (1 0 0 0, 2 0 2 1))',
        crs=crs,
    )
    result = source.line_merge(directed=True)
    assert len(result.coords) == 4
    np.testing.assert_array_equal(
        np.asarray(result.coords)[1:3, 2:].view(np.uint64),
        [[1 << 63, 1 << 63], [0, 0]],
    )


@pytest.mark.parametrize('sign', [1, -1], ids=['eastward', 'westward'])
def test_directed_join_preserves_authored_full_period_lap(sign: int) -> None:
    source = gm.MultiLineString(
        [
            [(0, -10), (sign * 10, -10)],
            [
                (sign * 370, -10),
                (sign * 490, -10 / 3),
                (sign * 610, 10 / 3),
                (sign * 730, 10),
            ],
            [(sign * 10, 10), (sign * 20, 10)],
        ],
        space=gm.Space(crs=4326),
    ).with_space(gm.Space(crs=4326, model='chart'))
    result = source.line_merge(directed=True)
    assert isinstance(result, gm.LineString)
    assert gm.equals(result, source)
    assert result.length == pytest.approx(source.length, rel=1e-10)
    assert result.length > 35_000_000


def test_full_period_loop_remains_a_branch_barrier() -> None:
    source = gm.MultiLineString(
        [
            [(0, 0), (10, 0)],
            [(10, 0), (130, 0), (250, 0), (370, 0)],
            [(10, 0), (20, 0)],
        ],
        space=gm.Space(crs=4326),
    ).with_space(gm.Space(crs=4326, model='chart'))
    result = source.line_merge(directed=True)
    assert isinstance(result, gm.MultiLineString)
    assert len(result.parts) == 3
    assert result.length == pytest.approx(source.length, rel=1e-10)


def test_full_period_join_keeps_original_zm_records() -> None:
    source = gm.from_wkt(
        'MULTILINESTRING ZM ('
        '(0 -10 1 10, 10 -10 2 20), '
        '(370 -10 3 30, 490 -3.3333333333333335 3.6666666666666665 36.666666666666664, '
        '610 3.3333333333333335 4.333333333333333 43.333333333333336, 730 10 5 50), '
        '(10 10 6 60, 20 10 7 70))',
        crs=4326,
    ).with_space(gm.Space(crs=4326, model='chart'))
    result = source.line_merge(directed=True)
    assert isinstance(result, gm.LineString)
    coords = np.asarray(result.coords)
    interior = coords[np.isclose(np.abs(coords[:, 1]), 10 / 3)]
    np.testing.assert_allclose(
        interior[:, 2:],
        [[11 / 3, 110 / 3], [13 / 3, 130 / 3]],
        rtol=1e-12,
    )
    assert gm.equals(result, source)
    assert result.length == pytest.approx(source.length, rel=1e-10)


def test_seam_alias_edge_is_a_meridian_not_an_authored_full_period() -> None:
    source = gm.from_wkt(
        'MULTILINESTRING ZM ('
        '(170 -10 1 10, 180 -10 2 20), '
        '(-180 -10 3 30, 180 10 5 50), '
        '(-180 10 6 60, -170 10 7 70))',
        crs=4326,
    ).with_space(gm.Space(crs=4326, model='chart'))
    meridian = gm.LineString(
        [(-180, -10), (-180, 10)], space=gm.Space(crs=4326)
    ).with_space(gm.Space(crs=4326, model='chart'))
    result = source.line_merge(directed=True)
    assert gm.equals(source.parts[1], meridian)
    assert gm.equals(result, source)
    np.testing.assert_array_equal(
        np.asarray(result.coords)[:, 2:],
        [
            [1, 10],
            [2, 20],
            [3, 30],
            [5, 50],
            [6, 60],
            [7, 70],
        ],
    )
    assert result.length == pytest.approx(source.length, rel=1e-10)


@pytest.mark.parametrize(('crs', 'pole'), [(4326, 90.0), (4807, 100.0)])
def test_directed_merge_joins_pole_aliases_without_changing_source_meridians(
    crs: int, pole: float
) -> None:
    source = gm.MultiLineString(
        [[(0, pole - 10), (0, pole)], [(120, pole), (120, pole - 10)]],
        space=gm.Space(crs=crs, model='chart'),
    )
    result = source.line_merge(directed=True)
    assert isinstance(result, gm.LineString)
    assert gm.equals(result, source)
    assert result.length == pytest.approx(source.length, rel=1e-10)
    np.testing.assert_array_equal(
        np.asarray(result.coords),
        [
            [0, pole - 10],
            [0, pole],
            [120, pole],
            [120, pole - 10],
        ],
    )


@pytest.mark.parametrize(
    ('crs', 'pole', 'half'), [(4326, 90.0, 180.0), (4807, 100.0, 200.0)]
)
@pytest.mark.parametrize('sign', [1, -1], ids=['north', 'south'])
def test_pole_only_half_period_has_zero_metric_length(
    crs: int,
    pole: float,
    half: float,
    sign: int,
) -> None:
    line = gm.LineString(
        [(0, sign * pole), (half, sign * pole)], space=gm.Space(crs=crs)
    )
    assert line.length == 0


@pytest.mark.parametrize(
    ('crs', 'pole', 'half'), [(4326, 90.0, 180.0), (4807, 100.0, 200.0)]
)
def test_non_degenerate_near_pole_half_period_keeps_its_parallel_length(
    crs: int,
    pole: float,
    half: float,
) -> None:
    latitude = np.nextafter(pole, 0.0)
    space = gm.Space(crs=crs, model='chart')
    line = gm.LineString([(0, latitude), (half, latitude)], space=space)
    subdivided = gm.LineString(
        [(0, latitude), (half / 2, latitude), (half, latitude)], space=space
    )
    assert line.length > 0.0
    assert line.length == pytest.approx(
        subdivided.length, rel=32 * np.finfo(float).eps, abs=0.0
    )


@pytest.mark.parametrize(
    'longitude', [180, 360], ids=['pole_half_turn', 'pole_period_alias']
)
def test_alias_join_does_not_sample_ambiguous_ordinates_on_a_pole_only_edge(
    longitude: int,
) -> None:
    alias = longitude - 360
    source = gm.from_wkt(
        f'MULTILINESTRING ZM ((0 80 1 10, 0 90 2 20, {longitude} 90 3 30, '
        f'{longitude} 70 4 40), ({alias} 70 5 50, {alias} 60 6 60))',
        crs=4326,
        model='chart',
    )
    result = source.line_merge(directed=True)
    assert isinstance(result, gm.LineString)
    assert gm.equals(result, source)
    np.testing.assert_array_equal(
        np.asarray(result.coords)[:, 2:],
        [
            [1, 10],
            [2, 20],
            [3, 30],
            [4, 40],
            [5, 50],
            [6, 60],
        ],
    )
    assert result.length == pytest.approx(source.length, rel=1e-10)


@pytest.mark.parametrize('directed', [False, True])
@pytest.mark.parametrize(
    ('crs', 'joint', 'alias'),
    [
        (4326, (180, 20), (-180, 20)),
        (4326, (0, 90), (83, 90)),
        (4807, (200, 30), (-200, 30)),
    ],
)
def test_spherical_merge_joins_only_physical_endpoints(
    crs, joint, alias, directed: bool
) -> None:
    space = gm.Space(crs=crs, model='spherical')
    start, end = (150, 42), (-150, 53)
    right = [alias, end]
    source = gm.MultiLineString(
        [[start, joint], right if directed else right[::-1]], space=space
    )
    merged = source.line_merge(directed=directed)
    assert isinstance(merged, gm.LineString)
    assert merged.space == source.space
    assert gm.equals(merged, source)
    assert merged.length == pytest.approx(source.length)
    assert tuple(merged.coords[0]) == start
    assert tuple(merged.coords[-1]) == end
    assert all(tuple(point) in (start, joint, alias, end) for point in merged.coords)


def test_spherical_attributed_merge_preserves_authored_or_resolves_shared_fields() -> (
    None
):
    space = gm.Space(crs=4326, model='spherical', epoch=2020.5)
    source = gm.from_wkt(
        'MULTILINESTRING ZM ((170 1 1 10,180 2 3 30),(-180 2 5 50,-170 4 7 70))',
        space=space,
    )
    directed = source.line_merge(directed=True)
    assert directed.coords.to_nested() == [
        (170, 1, 1, 10),
        (180, 2, 3, 30),
        (-180, 2, 5, 50),
        (-170, 4, 7, 70),
    ]
    merged = source.line_merge()
    assert isinstance(merged, gm.LineString)
    assert merged.coords.to_nested() == [(170, 1, 1), (180, 2, 4), (-170, 4, 7)]
    assert merged.space == directed.space == source.space
    rows = gm.GeometryArray([None, source])[[1, 0, 1]]
    assert rows.line_merge().to_wkt() == [merged.to_wkt(), None, merged.to_wkt()]
    assert rows.line_merge(directed=True).to_wkt() == [
        directed.to_wkt(),
        None,
        directed.to_wkt(),
    ]
    scalar = source.parts[0]
    assert scalar.line_merge() == scalar
    assert gm.GeometryArray([None, scalar]).line_merge().to_wkt() == [
        None,
        scalar.to_wkt(),
    ]


def test_spherical_merge_keeps_original_arc_incidence_for_interpolated_z() -> None:
    s = gm.Space(crs=4326, model='spherical')
    # The minor arc from longitude 0 to 180 goes over the pole; its ordinary
    # coordinate chord has latitude 80 throughout. The pole is halfway by
    # ellipsoidal arclength too, by symmetry. Neither interior site is a join.
    source = gm.MultiLineString(
        [
            [(0, 80, 10), (180, 80, 30)],
            [(48, 90, 8), (48, 85, 11)],
            [(90, 80, 6), (90, 79, 8)],
        ],
        space=s,
    )
    result = source.line_merge()
    assert isinstance(result, gm.MultiLineString)
    assert len(result.parts) == 3
    assert result.parts[1].coords[0][2] == pytest.approx(14.0)
    assert result.parts[2].coords[0][2] == 6
    assert gm.equals(result, source)


def test_spherical_merge_rejects_out_of_domain_multipart_and_undefined_carrier() -> (
    None
):
    s = gm.Space(crs=4326, model='spherical')
    for directed in (False, True):
        for parts in (
            [[(0, 91), (1, 3)], [(1, 3), (2, 4)]],
            [[(0, 0), (180, 0)], [(180, 0), (12, 4)]],
        ):
            with pytest.raises(gm.GeometryError):
                gm.MultiLineString(parts, space=s).line_merge(directed=directed)


@pytest.mark.parametrize('directed', [False, True])
def test_rounded_native_radian_turn_is_not_a_spherical_join(directed: bool) -> None:
    parts = [[(-0.1, 0), (0, 0)], [(math.tau, 0), (math.tau + 0.1, 0)]]
    spherical = gm.MultiLineString(
        parts, space=gm.Space(crs=WEST_RADIAN_SOUTH_GRAD_CRS, model='spherical')
    )
    assert spherical.line_merge(directed=directed) == spherical
    # The chart explicitly identifies the two ends of its binary64 period.
    chart = gm.MultiLineString(
        parts, space=gm.Space(crs=WEST_RADIAN_SOUTH_GRAD_CRS, model='chart')
    )
    assert isinstance(chart.line_merge(directed=directed), gm.LineString)


def test_spherical_merge_keeps_donor_records_and_interior_clock_distinct() -> None:
    space = gm.Space(crs=4326, model='spherical')
    # The collapsed, separately stored pair at the join still donates two Zs.
    source = gm.from_wkt(
        'MULTILINESTRING Z ((0 0 1,1 0 3),(1 0 5,2 0 7),(361 0 12,361 0 12))',
        space=space,
    )
    assert source.line_merge().coords.to_nested() == [(0, 0, 1), (1, 0, 8), (2, 0, 7)]
    # Original endpoints keep their literal M. A projected interior station
    # cannot certify agreement with the other line's separately authored M.
    cross = gm.from_wkt(
        'MULTILINESTRING M ((0 0 0,10 0 10),(5 0 5,5 5 7))', space=space
    )
    assert cross.line_merge().coordinate_axes == 'XY'


@pytest.mark.parametrize(
    ('fraction', 'axes', 'z'), [(0.5, 'XYZM', 6.0), (0.25, 'XYZ', 5.5)]
)
def test_conditioned_spherical_merge_uses_only_the_retained_half_clock(
    fraction: float, axes: str, z: float
) -> None:
    # The binary64 radian pi is short of a true half turn, but its first ray
    # encoding requires two sections. Only their common station certifies M.
    space = gm.Space(crs=WEST_RADIAN_SOUTH_GRAD_CRS, model='spherical')
    x, clock = fraction * math.pi, fraction * 4
    source = gm.from_wkt(
        f'MULTILINESTRING ZM ((0 0 0 0,{math.pi} 0 4 4),({x} 0 10 {clock},{x} 5 9 2))',
        space=space,
    )
    merged = source.line_merge()
    assert merged.coordinate_axes == axes
    assert tuple(merged.parts[1].coords[0]) == (
        (x, 0, z, clock) if axes == 'XYZM' else (x, 0, z)
    )
