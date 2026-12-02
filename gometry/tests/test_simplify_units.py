"""CRS-natural simplification tolerance and packed/scalar parity."""

from typing import Literal

import gometry as gm
import pytest


@pytest.mark.parametrize('method', ['dp', 'vw'])
def test_simplify_geographic_tolerance_is_physical_with_planar_escape(
    method: str,
) -> None:
    line = gm.LineString([(0, 0), (1, 0.0001), (2, 0)], space=gm.Space(crs=4326))
    assert len(line.simplify(1, method=method).coords) == 3
    assert len(line.simplify(20_000, method=method).coords) == 2
    assert len(line.simplify(1, method=method, metric='cartesian').coords) == 2
    assert (
        line.simplify(1, method=method).to_wkt()
        == line.simplify(
            1,
            method=method,
            unit='meters',
        ).to_wkt()
    )


def test_simplify_projected_metre_override_converts_native_feet() -> None:
    line = gm.LineString([(0, 0), (1, 0.4), (2, 0)], space=gm.Space(crs=2263))
    assert len(line.simplify(0.5, method='dp').coords) == 2
    assert len(line.simplify(0.1, method='dp', unit='meters').coords) == 3
    rows = gm.GeometryArray([line, line])
    result = rows.simplify(0.1, method='dp', preserve_topology=False, unit='meters')
    assert result.to_wkt() == [line.to_wkt()] * 2


def test_physical_simplification_admits_geographic_coordinates_in_both_lanes() -> None:
    line = gm.LineString([(0, 100), (1, 101), (2, 100)], space=gm.Space(crs=4326))
    with pytest.raises(gm.InvalidGeometryError, match='latitude'):
        line.simplify(1.0)
    rows = gm.GeometryArray([line, line])
    with pytest.raises(gm.InvalidGeometryError, match='latitude'):
        rows.simplify(1.0, preserve_topology=False)
    assert len(line.simplify(1.0, metric='cartesian').coords) >= 2


@pytest.mark.parametrize('method', ['dp', 'vw'])
@pytest.mark.parametrize('nested', [False, True])
@pytest.mark.parametrize('contact', ['crossing', 'point'])
def test_topology_preserving_simplify_keeps_collection_members_disjoint(
    method: Literal['dp', 'vw'], nested: bool, contact: str
) -> None:
    bent = gm.LineString([(0, 0), (0, 3), (4, 3), (4, 0)])
    other = (
        gm.LineString([(2, -1), (2, 1)]) if contact == 'crossing' else gm.Point(2, 0)
    )
    assert gm.disjoint(bent, other)
    member = gm.GeometryCollection([other]) if nested else other
    separate = gm.LineString([(10, 0), (11, 1), (12, 0)])
    source = gm.GeometryCollection([bent, member, separate])
    raw = source.simplify(
        100.0,
        metric='cartesian',
        method=method,
        preserve_topology=False,
    )
    raw_bent, raw_other, _ = list(raw)
    assert gm.intersects(raw_bent, raw_other)
    simplified = source.simplify(
        100.0,
        metric='cartesian',
        method=method,
        preserve_topology=True,
    )
    simplified_bent, simplified_other, simplified_separate = list(simplified)
    assert gm.disjoint(simplified_bent, simplified_other)
    assert len(simplified_separate.coords) == 2


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('method', ['dp', 'vw'])
@pytest.mark.parametrize('contact', ['crossing', 'point'])
def test_geographic_simplify_preserves_nested_collection_contacts(
    model: Literal['chart', 'spherical'],
    method: Literal['dp', 'vw'],
    contact: str,
) -> None:
    space = gm.Space(crs=4326, model=model)
    bent = gm.LineString([(0, 0), (0, 3), (4, 3), (4, 0)], space=space)
    other = (
        gm.LineString([(2, -1), (2, 1)], space=space)
        if contact == 'crossing'
        else gm.Point(2, 0, space=space)
    )
    assert gm.disjoint(bent, other)
    separate = gm.LineString([(10, 0), (11, 1), (12, 0)], space=space)
    source = gm.GeometryCollection([gm.GeometryCollection([bent]), other, separate])
    raw_bent, raw_other, _ = source.simplify(
        600_000, method=method, preserve_topology=False
    )
    assert gm.intersects(raw_bent, raw_other)

    rows = gm.GeometryArray([source, None])
    packed = rows.simplify(600_000, method=method)
    assert packed[1] is None
    for simplified in [source.simplify(600_000, method=method), packed[0]]:
        assert simplified is not None
        assert simplified.space == space
        kept_bent, kept_other, kept_separate = simplified
        assert gm.disjoint(kept_bent, kept_other)
        assert len(kept_separate.coords) == 2


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize('method', ['dp', 'vw'])
def test_simplify_preserves_an_existing_nested_junction(
    model: Literal['planar', 'chart', 'spherical'], method: Literal['dp', 'vw']
) -> None:
    space = gm.Space(crs=4326, model=model)
    route = gm.LineString([(0, 0), (0, 3), (4, 3), (4, 0)], space=space)
    spur = gm.LineString([(-1, 3), (0, 3)], space=space)
    source = gm.GeometryCollection([gm.GeometryCollection([route]), spur])
    assert gm.touches(route, spur)

    raw_route, raw_spur = source.simplify(
        600_000, method=method, preserve_topology=False
    )
    assert gm.disjoint(raw_route, raw_spur)
    kept_route, kept_spur = source.simplify(600_000, method=method)
    assert gm.touches(kept_route, kept_spur)
    assert gm.intersects(kept_route, gm.Point(0, 3, space=space))
    assert gm.intersects(kept_spur, gm.Point(0, 3, space=space))


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize('method', ['dp', 'vw'])
def test_simplify_preserves_nested_polygon_containment_and_hole(
    model: Literal['planar', 'chart', 'spherical'], method: Literal['dp', 'vw']
) -> None:
    space = gm.Space(crs=4326, model=model)
    polygon = gm.Polygon(
        [(0, 0), (4, 0), (4, 4), (2, 4.2), (0, 4), (0, 0)],
        [[(1, 1), (1, 3), (3, 3), (3, 1), (1, 1)]],
        space=space,
    )
    bump = gm.Point(2, 4.1, space=space)
    hole = gm.Point(2, 2, space=space)
    source = gm.GeometryCollection([gm.GeometryCollection([polygon]), bump, hole])
    assert gm.contains(polygon, bump)
    assert gm.disjoint(polygon, hole)

    raw_region, raw_bump, _ = source.simplify(
        120_000, method=method, preserve_topology=False
    )
    assert gm.disjoint(raw_region, raw_bump)
    kept_region, kept_bump, kept_hole = source.simplify(120_000, method=method)
    assert gm.contains(kept_region, kept_bump)
    assert gm.disjoint(kept_region, kept_hole)
    assert gm.contains(kept_region, gm.Point(0.5, 0.5, space=space))


@pytest.mark.parametrize('method', ['dp', 'vw'])
@pytest.mark.parametrize(
    ('metric', 'unit'),
    [(None, None), (None, 'meters'), ('cartesian', None)],
)
def test_simplify_packed_units_match_scalar_and_per_row_tolerances(
    method: str,
    metric: Literal['cartesian'] | None,
    unit: Literal['meters'] | None,
) -> None:
    line = gm.LineString(
        [(0, 0), (1, 0.0001), (2, 0)],
        z=[1, 2, 3],
        m=[11, 12, 13],
        space=gm.Space(crs=4326),
    )
    rows = gm.GeometryArray([line, line])
    expected = line.simplify(
        1.0,
        method=method,
        preserve_topology=False,
        metric=metric,
        unit=unit,
    )
    scalar_tolerance = rows.simplify(
        1.0,
        method=method,
        preserve_topology=False,
        metric=metric,
        unit=unit,
    )
    per_row = rows.simplify(
        [1.0, 1.0],
        method=method,
        preserve_topology=False,
        metric=metric,
        unit=unit,
    )
    assert scalar_tolerance.to_wkt() == [expected.to_wkt()] * 2
    assert per_row.to_wkt() == scalar_tolerance.to_wkt()


@pytest.mark.parametrize(
    ('model', 'count'), [('planar', 2), ('chart', 2), ('spherical', 3)]
)
@pytest.mark.parametrize('preserve_topology', [False, True])
def test_physical_vw_uses_model_deviation_area_on_scalar_surfaces(
    model: str, count: int, preserve_topology: bool
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    line = gm.LineString(
        [(0, 0), (90, 0), (0, 90)], z=[11, 22, 33], m=[101, 202, 303], space=space
    )
    # On a unit sphere the Chart trace area is 1, but the normal octant is π/2.
    # Their threshold is 1.5²/2 = 1.125; a coordinate proxy incorrectly keeps both.
    for source in [line, line.reverse()]:
        options = {
            'method': 'vw',
            'preserve_topology': preserve_topology,
            'metric': gm.Sphere(1),
            'unit': 'meters',
        }
        result = source.simplify(1.5, **options)
        assert len(result.coords) == count
        assert result.space == source.space
        expected_z = list(source.coords.z)
        expected_m = list(source.coords.m)
        if count == 2:
            expected_z = [expected_z[0], expected_z[-1]]
            expected_m = [expected_m[0], expected_m[-1]]
        assert list(result.coords.z) == expected_z
        assert list(result.coords.m) == expected_m
        larger = source.simplify(
            1.5,
            method='vw',
            preserve_topology=preserve_topology,
            metric=gm.Sphere(2),
        )
        assert len(larger.coords) == 3
        assert larger.space == source.space
        assert list(larger.coords.z) == list(source.coords.z)
        assert list(larger.coords.m) == list(source.coords.m)
    if model == 'planar':
        assert len(line.simplify(1.5, method='vw', metric='cartesian').coords) == 3


@pytest.mark.parametrize('model', ['planar', 'chart'])
@pytest.mark.parametrize(
    'layout', ['dense', 'gathered', 'nullable', 'gathered_nullable']
)
@pytest.mark.parametrize('per_row', [False, True])
def test_physical_vw_packed_nullable_and_rowwise_paths_use_the_same_area(
    model: str, layout: str, per_row: bool
) -> None:
    line = gm.LineString(
        [(0, 0), (90, 0), (0, 90)],
        z=[11, 22, 33],
        m=[101, 202, 303],
        space=gm.Space(crs='OGC:CRS84', model=model),
    )
    sources = (
        [line, line.reverse()]
        if layout in {'dense', 'gathered'}
        else [line, None, line.reverse()]
    )
    rows = gm.GeometryArray(sources)
    if layout == 'gathered':
        rows = rows[[1, 0, 1]]
        sources = [sources[1], sources[0], sources[1]]
    elif layout == 'gathered_nullable':
        rows = rows[[2, 0, 1]]
        sources = [sources[2], sources[0], sources[1]]
    tolerance = [1.5] * len(rows) if per_row else 1.5
    options = {
        'method': 'vw',
        'preserve_topology': False,
        'metric': gm.Sphere(1),
        'unit': 'meters',
    }
    result = rows.simplify(tolerance, **options)
    assert len(result) == len(sources)
    for source, output in zip(sources, result, strict=True):
        if source is None:
            assert output is None
        else:
            assert len(output.coords) == 2
            assert output.space == source.space
            assert list(output.coords.z) == [source.coords.z[0], source.coords.z[-1]]
            assert list(output.coords.m) == [source.coords.m[0], source.coords.m[-1]]


@pytest.mark.parametrize(('model', 'count'), [('planar', 3), ('chart', 2)])
@pytest.mark.parametrize('preserve_topology', [False, True])
def test_physical_vw_preserves_literal_planar_and_periodic_chart_trace_banks(
    model: str, count: int, preserve_topology: bool
) -> None:
    line = gm.LineString(
        [(170, 0), (-170, 0), (170, 60)], space=gm.Space(crs=4326, model=model)
    )
    # Integrating the angular width W*(1 - phi/L) against cos(phi) gives
    # W*(1 - cos(L))/L. With L = π/3 this is 1/6 for Chart (W = π/9)
    # and 17/6 for literal Planar longitude. The thresholds bracket 1/6.
    for source in [line, line.reverse()]:
        retained = source.simplify(
            0.5,
            method='vw',
            metric=gm.Sphere(1),
            preserve_topology=preserve_topology,
        )
        assert list(map(tuple, retained.coords)) == list(map(tuple, source.coords))
        result = source.simplify(
            0.6,
            method='vw',
            metric=gm.Sphere(1),
            preserve_topology=preserve_topology,
        )
        assert len(result.coords) == count
