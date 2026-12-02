"""Original-feature clearance and stable nearest-source witnesses."""

import math
from typing import Literal

import gometry as gm
import numpy as np
import pytest


@pytest.mark.parametrize(
    'spacing',
    [2.0**-700, 1.0, 2.0**600],
    ids=['tiny', 'normal', 'huge'],
)
def test_minimum_clearance_finishes_the_selected_source_pair(spacing: float) -> None:
    shape = gm.MultiPoint([(0.0, 0.0), (5.0 * spacing, 0.0), (spacing, 0.0)])

    assert shape.minimum_clearance() == spacing
    assert (
        shape.minimum_clearance_line().to_wkb()
        == gm.LineString([(0.0, 0.0), (spacing, 0.0)]).to_wkb()
    )


@pytest.mark.parametrize(
    'spacing',
    [2.0**-700, 2.0**600],
    ids=['indexed-tiny', 'indexed-huge'],
)
def test_indexed_minimum_clearance_keeps_tiny_and_huge_source_pairs(
    spacing: float,
) -> None:
    shape = gm.MultiPoint([
        (0.0, 0.0),
        (5.0 * spacing, 0.0),
        (spacing, 0.0),
        *[((8.0 + 2.0 * index) * spacing, 0.0) for index in range(64)],
    ])

    assert shape.minimum_clearance() == spacing
    assert (
        shape.minimum_clearance_line().to_wkb()
        == gm.LineString([(0.0, 0.0), (spacing, 0.0)]).to_wkb()
    )


@pytest.mark.parametrize(
    'spacing',
    [2.0**-700, 1.0, 2.0**600],
    ids=['tiny-segments', 'ordinary-segments', 'huge-segments'],
)
def test_indexed_clearance_bit_reversal_keeps_first_equal_source_segment(
    spacing: float,
) -> None:
    order = [int(f'{index:06b}'[::-1], 2) for index in range(64)]
    lines = [
        gm.LineString([(10 * index * spacing, 0.0), ((10 * index + 1) * spacing, 0.0)])
        for index in order
    ]
    shape = gm.MultiLineString(lines)

    assert shape.minimum_clearance() == spacing
    assert shape.minimum_clearance_line().to_wkb() == lines[0].to_wkb()


@pytest.mark.parametrize('extra', [0, 58], ids=['small', 'indexed'])
def test_clearance_equal_probes_retain_first_improving_probe(extra: int) -> None:
    shape = gm.GeometryCollection([
        gm.MultiPoint([(0, 1), (10, 1)]),
        gm.LineString([(9, 0), (11, 0)]),
        gm.LineString([(-1, 0), (1, 0)]),
        *(gm.Point(1000 + 10 * i, 1000) for i in range(extra)),
    ])
    assert shape.minimum_clearance() == 1.0
    assert (
        shape.minimum_clearance_line().to_wkb()
        == gm.LineString([
            (0, 1),
            (0, 0),
        ]).to_wkb()
    )


def test_indexed_clearance_uses_exact_source_distance_for_rounded_near_tie() -> None:
    shape = gm.GeometryCollection([
        gm.MultiPoint([(0.0, 0.0), (1.0, 2.0**-28)]),
        gm.LineString([(-10.0, -1.0), (10.0, -1.0)]),
        *(gm.Point(100.0 + 10.0 * index, 100.0) for index in range(64)),
    ])

    assert shape.minimum_clearance() == 1.0
    assert (
        shape.minimum_clearance_line().to_wkb()
        == gm.LineString([(0.0, 0.0), (0.0, -1.0)]).to_wkb()
    )


@pytest.mark.parametrize('extra', [0, 64], ids=['small', 'indexed'])
def test_clearance_counts_original_site_on_edge_interior(extra: int) -> None:
    shape = gm.GeometryCollection([
        gm.Point(0.0, 0.0),
        gm.LineString([(-10.0, 0.0), (10.0, 0.0)]),
        gm.LineString([(-1.0, 1.0), (1.0, 1.0)]),
        *(gm.Point(100.0 + 10.0 * index, 100.0) for index in range(extra)),
    ])

    assert shape.minimum_clearance() == 0.0
    connector = shape.minimum_clearance_line()
    assert not connector.is_empty
    assert connector.length == 0.0
    assert gm.covers(connector, gm.Point(0, 0))


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_feature_clearance_keeps_t_junction_zero_after_native_noding(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.MultiLineString([[(-1, 0), (1, 0)], [(0, 0), (0, 1)]], space=space)
    metric = gm.Sphere(1)
    assert source.minimum_clearance(metric=metric) == 0.0
    connector = source.minimum_clearance_line(metric=metric)
    assert connector.space == space
    assert not connector.is_empty
    assert gm.length(connector, metric=metric) == 0.0
    assert gm.covers(connector, gm.Point(0, 0, space=space))
    rows = gm.GeometryArray([source, None, source])
    np.testing.assert_array_equal(
        rows.minimum_clearance(metric=metric), [0.0, math.nan, 0.0]
    )
    connectors = rows.minimum_clearance_line(metric=metric)
    assert connectors.space == space
    assert connectors[1] is None
    for index in [0, 2]:
        connector = connectors[index]
        assert connector is not None
        assert not connector.is_empty
        assert gm.length(connector, metric=metric) == 0.0


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_feature_clearance_uses_model_site_identity(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    sites = gm.MultiPoint([(0, 0), (360, 0)], space=space)
    metric = gm.Sphere(1)
    if model == 'planar':
        # Measurement may see physical coincidence without merging two planar
        # records. No shortest connector can preserve both longitude sheets.
        assert sites.minimum_clearance(metric=metric) == 0.0
        with pytest.raises(gm.GeometryError, match='geographic Space'):
            sites.minimum_clearance_line(metric=metric)
    else:
        assert sites.minimum_clearance(metric=metric) == math.inf
        assert sites.minimum_clearance_line(metric=metric).is_empty


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_feature_clearance_measures_the_declared_curve(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.GeometryCollection([
        gm.LineString([(-45, 60), (45, 60)], space=space),
        gm.Point(0, 60, space=space),
    ])
    metric = gm.Sphere(1)
    # A literal/Chart edge stays at latitude 60 degrees. The spherical
    # great-circle midpoint has tan(latitude) = tan(60) / cos(45).
    expected = (
        math.atan(math.tan(math.radians(60)) / math.cos(math.radians(45)))
        - math.radians(60)
        if model == 'spherical'
        else 0.0
    )
    assert source.minimum_clearance(metric=metric) == pytest.approx(expected, abs=1e-8)
    connector = source.minimum_clearance_line(metric=metric)
    assert connector.space == space
    assert not connector.is_empty
    assert gm.length(connector, metric=metric) == pytest.approx(expected, abs=1e-8)


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_feature_clearance_no_pair_and_missing_are_distinct(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    sites = [
        gm.MultiPoint([], space=space),
        gm.MultiPoint([(0, 0), (0, 0)], space=space),
    ]
    if model != 'planar':
        sites.append(gm.Polygon.full(space=space))
    metric = gm.Sphere(1)
    for source in sites:
        assert source.minimum_clearance(metric=metric) == math.inf
        connector = source.minimum_clearance_line(metric=metric)
        assert connector.is_empty
        assert connector.space == space
    rows = gm.GeometryArray([sites[0], None, sites[1]])
    np.testing.assert_array_equal(
        rows.minimum_clearance(metric=metric), [math.inf, math.nan, math.inf]
    )
    connectors = rows.minimum_clearance_line(metric=metric)
    assert connectors[1] is None
    for index in [0, 2]:
        connector = connectors[index]
        assert connector is not None
        assert connector.is_empty


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize('radius', [1.0, 3.0])
def test_feature_clearance_measures_original_arc_endpoints_without_extra_sites(
    model: Literal['planar', 'chart', 'spherical'], radius: float
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.LineString([(0, 0), (179, 0)], space=space)
    metric = gm.Sphere(radius)
    # There are exactly two original sites, incident to their only edge.
    # Conditioning, noding and output refinement cannot add clearance sites.
    expected = radius * math.radians(179)
    assert source.minimum_clearance(metric=metric) == pytest.approx(expected)
    connector = source.minimum_clearance_line(metric=metric)
    assert connector.space == space
    assert gm.length(connector, metric=metric) == pytest.approx(expected)


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_feature_sites_follow_closed_support_before_dimensional_absorption(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    ring = [(0, 0), (4, 0), (4, 4), (0, 4)]
    # The polygon excludes the directed right side of a geographic hole.
    cancelled = gm.Polygon(ring, holes=[ring[::-1]], space=space)
    assert not gm.covers(cancelled, gm.Point(1, 1, space=space))
    metric = gm.Sphere(1)
    assert cancelled.minimum_clearance(metric=metric) == math.inf
    assert cancelled.minimum_clearance_line(metric=metric).is_empty

    # The stored Point is inside the polygon, so output absorption must not
    # erase it from ORIGINAL-site feature separation.
    source = gm.GeometryCollection([
        gm.Polygon(ring, space=space),
        gm.Point(1, 0.125, space=space),
    ])
    expected = math.radians(0.125)
    assert source.minimum_clearance(metric=metric) == pytest.approx(expected)
    connector = source.minimum_clearance_line(metric=metric)
    assert not connector.is_empty
    assert connector.space == space
    assert gm.length(connector, metric=metric) == pytest.approx(expected)


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_feature_clearance_packed_gathered_and_nullable_lines_share_metric(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    rows = gm.line_strings([[(0, 0), (1, 0)], [(0, 0), (2, 0)]], space=space)
    gathered = rows[[1, 0, 1]]
    metric = gm.Sphere(3)
    expected = 3 * np.radians([2, 1, 2])
    np.testing.assert_allclose(gathered.minimum_clearance(metric=metric), expected)
    for connector, distance in zip(
        gathered.minimum_clearance_line(metric=metric), expected, strict=True
    ):
        assert connector.space == space
        assert gm.length(connector, metric=metric) == pytest.approx(distance)
    nullable = gm.from_wkt(
        ['LINESTRING (0 0, 1 0)', None, 'LINESTRING (0 0, 2 0)'],
        crs='OGC:CRS84',
        model=model,
    )
    np.testing.assert_allclose(
        nullable.minimum_clearance(metric=metric, unit='meters'),
        [3 * math.radians(1), math.nan, 3 * math.radians(2)],
    )
    connectors = nullable.minimum_clearance_line(metric=metric)
    assert connectors.is_missing.tolist() == [False, True, False]
    assert connectors.space == space


def test_cartesian_clearance_selects_original_sites_before_absorption() -> None:
    ring = [(0, 0), (4, 0), (4, 4), (0, 4)]
    cancelled = gm.Polygon(ring, holes=[ring])
    assert cancelled.minimum_clearance() == math.inf
    assert cancelled.minimum_clearance_line().is_empty
    source = gm.GeometryCollection([gm.Polygon(ring), gm.Point(1, 0.125)])
    assert source.minimum_clearance(metric='cartesian') == 0.125
    assert source.minimum_clearance_line(metric='cartesian').length == 0.125


def _single_site_strip(space: gm.Space) -> gm.GeometryCollection:
    polygon = gm.Polygon(
        [(-2, -2), (2, -2), (2, 2), (-2, 2)],
        holes=[
            [(-3, 1), (3, 1), (3, -3), (-3, -3)],
            [(-3, 3), (3, 3), (3, 1.5), (-3, 1.5)],
        ],
        space=space,
    )
    return gm.GeometryCollection([polygon, gm.Point(0, 1.25, space=space)])


def test_one_original_site_can_have_cartesian_edge_clearance() -> None:
    source = _single_site_strip(gm.Space())
    # Every ring vertex is outside the remaining [-2,2] x [1,1.5] strip.
    # Its corners are constructed; the explicit interior point is its only
    # original logical site, with an eligible retained boundary .25 away.
    without_site = source.parts[0]
    assert gm.covers(without_site, gm.Point(0, 1.25))
    assert without_site.minimum_clearance(metric='cartesian') == math.inf
    assert without_site.minimum_clearance_line(metric='cartesian').is_empty
    assert source.minimum_clearance(metric='cartesian') == 0.25
    connector = source.minimum_clearance_line(metric='cartesian')
    assert not connector.is_empty
    assert connector.length == 0.25
    assert gm.covers(connector, gm.Point(0, 1.25))
    assert gm.covers(source, connector)
    rows = gm.GeometryArray([None, source, None])
    np.testing.assert_array_equal(rows.minimum_clearance(), [math.nan, 0.25, math.nan])
    connectors = rows.minimum_clearance_line()
    assert connectors.is_missing.tolist() == [True, False, True]
    connector = connectors[1]
    assert connector is not None
    assert connector.length == 0.25


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_one_original_site_can_have_physical_edge_clearance(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model, epoch=2020.25)
    source = _single_site_strip(space)
    lower_latitude = (
        math.atan(math.tan(math.radians(1)) / math.cos(math.radians(3)))
        if model == 'spherical'
        else math.radians(1)
    )
    expected = math.radians(1.25) - lower_latitude
    metric = gm.Sphere(1)
    without_site = source.parts[0]
    assert gm.covers(without_site, gm.Point(0, 1.25, space=space))
    assert without_site.minimum_clearance(metric=metric) == math.inf
    assert without_site.minimum_clearance_line(metric=metric).is_empty
    assert source.minimum_clearance(metric=metric) == pytest.approx(expected, abs=1e-8)
    connector = source.minimum_clearance_line(metric=metric)
    assert not connector.is_empty
    assert connector.space == space
    assert gm.length(connector, metric=metric) == pytest.approx(expected, abs=1e-8)
    rows = gm.GeometryArray([None, source, None])
    np.testing.assert_allclose(
        rows.minimum_clearance(metric=metric), [math.nan, expected, math.nan], atol=1e-8
    )
    connectors = rows.minimum_clearance_line(metric=metric)
    assert connectors.is_missing.tolist() == [True, False, True]
    assert connectors.space == space


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize(
    'physical', [False, True], ids=['cartesian', 'physical-planar']
)
def test_retained_span_clearance_uses_all_original_contributors(
    reverse: bool, physical: bool
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar') if physical else gm.Space()
    lines = [
        gm.LineString([(0, 0), (5, 0)], space=space),
        gm.LineString([(0, 0), (10, 0)], space=space),
    ]
    if reverse:
        lines.reverse()
    source = gm.GeometryCollection([
        *lines,
        gm.Polygon([(5, 0), (20, -10), (20, 10)], space=space),
    ])
    metric = gm.Sphere(1) if physical else 'cartesian'
    # The triangle absorbs 5->10. Its retained outside span 0->5 still has
    # BOTH line roots: (5,0) is an endpoint of the short root but is interior
    # to the long root, which makes the span eligible with zero clearance.
    assert source.minimum_clearance(metric=metric) == 0.0
    connector = source.minimum_clearance_line(metric=metric)
    assert not connector.is_empty
    assert connector.space == space
    assert gm.length(connector, metric=metric) == 0.0
    assert gm.covers(connector, gm.Point(5, 0, space=space))


def test_literal_clearance_does_not_broaden_eligibility_across_merged_spans() -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.GeometryCollection([
        gm.LineString([(0, 0), (10, 0)], space=space),
        gm.LineString([(5, 0), (10, 0)], space=space),
    ])
    metric = gm.Sphere(1)
    # Only 5->10 has a contributor nonincident to (0,0). Merging it with 0->5
    # under that broader eligibility would invent a zero at the first site.
    # The real zero is (5,0), interior to the long original root.
    assert source.minimum_clearance(metric=metric) == 0.0
    connector = source.minimum_clearance_line(metric=metric)
    assert not connector.is_empty
    assert gm.length(connector, metric=metric) == 0.0
    assert gm.covers(connector, gm.Point(5, 0, space=space))
    assert not gm.covers(connector, gm.Point(0, 0, space=space))


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_feature_eligibility_does_not_purge_cancelled_incident_fields(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ZM ('
        'LINESTRING ZM (0 0 0 0,2 0 0 0),'
        'POLYGON ZM ((1 0 30 300,2 1 30 300,1 2 30 300,0 1 30 300,1 0 30 300),'
        '(1 0 90 900,0 1 90 900,1 2 90 900,2 1 90 900,1 0 90 900)))',
        crs='OGC:CRS84',
        model=model,
    )
    metric = gm.Sphere(1)
    # The cancelled polygon contributes no occupied area. Its vertex at (1, 0)
    # nevertheless belongs to the interior of the selected line. The two
    # ring records and the line's interior sample average to Z=40 and disagree
    # on M. The rings share only this vertex with the line, so the minimum is unique.
    assert source.parts[1].minimum_clearance(metric=metric) == math.inf
    assert source.minimum_clearance(metric=metric) == 0.0
    connector = source.minimum_clearance_line(metric=metric)
    assert not connector.is_empty
    assert gm.covers(connector, gm.Point(1, 0, space=source.space))
    assert connector.has_z and not connector.has_m
    np.testing.assert_allclose(connector.coords.z, [40, 40])


def test_indexed_nearest_exact_tie_uses_lowest_source_segment() -> None:
    target = gm.MultiLineString([
        gm.LineString([(-1, 1), (1, 1)]),
        gm.LineString([(-1 + 3 * i, -3 + 4 * i) for i in range(81)]),
    ])
    _, foot = gm.nearest_points(gm.Point(0, 0), target)
    assert foot.to_wkb() == gm.Point(0, 1).to_wkb()


def test_indexed_clearance_vertex_witness_resolves_original_site_records() -> None:
    shape = gm.MultiPoint(
        [(1, 0), (0, 0), (0, 0), *((1000 + 10 * i, 1000) for i in range(61))],
        z=[20, 10, 100, *([1] * 61)],
    )
    assert (
        shape.minimum_clearance_line().to_wkb()
        == gm.LineString([(1, 0), (0, 0)], z=[20, 55]).to_wkb()
    )


@pytest.mark.parametrize('count', [31, 32, 1000])
@pytest.mark.parametrize('axes', ['XYZ', 'XYM', 'XYZM'])
def test_nearest_point_index_retains_source_ordinates(count: int, axes: str) -> None:
    query_kwargs = {}
    site_kwargs = {}
    expected_kwargs = {}
    if 'Z' in axes:
        query_kwargs['z'] = 2
        site_kwargs['z'] = [100 + i for i in range(count)]
        expected_kwargs['z'] = 100
    if 'M' in axes:
        query_kwargs['m'] = 3
        site_kwargs['m'] = [200 + i for i in range(count)]
        expected_kwargs['m'] = 200
    query = gm.Point(0.1, 1, **query_kwargs)
    sites = gm.MultiPoint([(i, 0) for i in range(count)], **site_kwargs)
    expected = gm.Point(0, 0, **expected_kwargs)
    left, right = gm.nearest_points(query, sites)
    assert left.to_wkb() == query.to_wkb()
    assert right.to_wkb() == expected.to_wkb()
    assert (
        gm.shortest_line(query, sites).to_wkb()
        == gm.LineString(
            [(0.1, 1), (0, 0)],
            **{
                name: [query_kwargs[name], expected_kwargs[name]]
                for name in query_kwargs
            },
        ).to_wkb()
    )
    rows = gm.GeometryArray([sites, None, sites])[[2, 0, 1, 2]]
    for operands, expected_first, expected_second in (
        ((query, rows), query, expected),
        ((rows, query), expected, query),
    ):
        first, second = gm.nearest_points(*operands)
        assert list(first.to_wkb()) == [
            expected_first.to_wkb(),
            expected_first.to_wkb(),
            None,
            expected_first.to_wkb(),
        ]
        assert list(second.to_wkb()) == [
            expected_second.to_wkb(),
            expected_second.to_wkb(),
            None,
            expected_second.to_wkb(),
        ]


@pytest.mark.parametrize('axes', ['XYZ', 'XYM', 'XYZM'])
def test_nearest_packed_point_rows_retain_each_source_ordinate(axes: str) -> None:
    query_kwargs = {}
    point_kwargs = {}
    if 'Z' in axes:
        query_kwargs['z'] = 2
        point_kwargs['z'] = 100
    if 'M' in axes:
        query_kwargs['m'] = 3
        point_kwargs['m'] = 200
    query = gm.Point(0.1, 1, **query_kwargs)
    source = [
        gm.Point(i, 0, **{k: v + i for k, v in point_kwargs.items()})
        for i in range(1000)
    ]
    rows = gm.GeometryArray([*source, None])[[999, 0, 1000, 32, 31]]
    left, right = gm.nearest_points(query, rows)
    assert list(left.to_wkb()) == [
        query.to_wkb(),
        query.to_wkb(),
        None,
        query.to_wkb(),
        query.to_wkb(),
    ]
    assert list(right.to_wkb()) == [
        source[999].to_wkb(),
        source[0].to_wkb(),
        None,
        source[32].to_wkb(),
        source[31].to_wkb(),
    ]
