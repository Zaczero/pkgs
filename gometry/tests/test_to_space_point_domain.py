"""Whole point images use the represented source domain, not the vertex spelling."""

from typing import Literal

import gometry as gm
import pytest


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('code', [4326, 3857])
def test_point_alias_uses_same_sheet_as_path(
    model: Literal['chart', 'spherical'], code: int
) -> None:
    source = gm.Space(crs=4326, model=model)
    target = gm.Space(crs=code)
    point = gm.Point(181, 0, space=source)
    line = gm.LineString([(181, 0), (182, 0)], space=source)
    collection = gm.GeometryCollection([point, line])
    expected = gm.Point(-179, 0, space=source).to_space(target, force_over=True)
    mapped = point.to_space(target, force_over=True)
    mixed_point, mixed_line = collection.to_space(target, force_over=True).parts
    assert mapped == expected == mixed_point
    assert gm.covers(mixed_line, mapped)
    assert gm.covers(line.to_space(target, force_over=True), mapped)

    literal = gm.crs_transform(4326, code, 181, 0, force_over=True)
    assert literal[0] > 0 > expected.x
    assert point.to_space_vertices(target, force_over=True).x == literal[0]
    planar = gm.Space(crs=4326)
    raw = gm.Point(181, 0, space=planar)
    assert raw.to_space(target, force_over=True).x == literal[0]
    assert raw.to_space(source).x == 181
    assert point.to_space(source).x == 181


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('code', [4326, 3857])
def test_point_sheet_preserves_banks_fields_and_gathers(
    model: Literal['chart', 'spherical'], code: int
) -> None:
    source = gm.Space(crs=4326, model=model)
    target = gm.Space(crs=code)
    values = gm.points([181, 540, -540], 0, z=3, m=4, space=source)
    expected = gm.points([-179, 180, -180], 0, z=3, m=4, space=source)
    gather = [2, 0, 1, 0]
    mapped = values[gather].to_space(target, force_over=True)
    canonical = expected[gather].to_space_vertices(target, force_over=True)
    assert list(mapped) == list(canonical)
    assert values.to_space_vertices(target, force_over=True)[0].x > 0
    multi = gm.MultiPoint(values, space=source)
    collection = gm.GeometryCollection([multi])
    (mapped_multi,) = collection.to_space(target, force_over=True).parts
    assert list(mapped_multi.parts) == list(
        expected.to_space_vertices(target, force_over=True)
    )


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize(('code', 'force_over'), [(3857, True), (3395, False)])
def test_mercator_opens_the_incident_bank_before_projection(
    model: Literal['chart', 'spherical'], code: int, force_over: bool
) -> None:
    source = gm.Space(crs=4326, model=model)
    target = gm.Space(crs=code)
    west = gm.LineString([(180, 0), (-179, 0)], space=source)
    east = gm.LineString([(-180, 0), (179, 0)], space=source)
    crossing = gm.LineString([(179, 0), (-179, 0)], space=source)
    west_image = west.to_space(target, force_over=force_over)
    east_image = east.to_space(target, force_over=force_over)
    split = crossing.to_space(target, force_over=force_over)
    assert west_image.bounds is not None and west_image.bounds[2] < -19_000_000
    assert east_image.bounds is not None and east_image.bounds[0] > 19_000_000
    assert isinstance(split, gm.MultiLineString)
    assert gm.equals(split, gm.GeometryCollection([east_image, west_image]))


def test_spherical_alias_one_ulp_across_either_bank() -> None:
    source = gm.Space(crs=4326, model='spherical')
    target = gm.Space(crs=3857)
    for x, y, alias, end in (
        (180.00000000000003, 181, -179.99999999999997, -179),
        (-180.00000000000003, -181, 179.99999999999997, 179),
    ):
        line = gm.LineString([(x, 0), (y, 0)], space=source)
        canonical = gm.LineString([(alias, 0), (end, 0)], space=source)
        assert line.to_space(target, force_over=True) == canonical.to_space(
            target, force_over=True
        )


def test_chart_half_turn_keeps_authored_direction() -> None:
    chart = gm.Space(crs=4326, model='chart')
    target = gm.Space(crs=3857)
    east = gm.LineString([(0, 0), (180, 0)], space=chart)
    west = gm.LineString([(0, 0), (-180, 0)], space=chart)
    east_bounds = east.to_space(target, force_over=True).bounds
    assert east_bounds is not None and east_bounds[0] == 0
    west_bounds = west.to_space(target, force_over=True).bounds
    assert west_bounds is not None and west_bounds[2] == 0


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_aliased_point_and_curve_round_trip_calibration(
    model: Literal['chart', 'spherical'],
) -> None:
    source = gm.Space(crs=4326, model=model)
    target = gm.Space(crs=3857)
    point = gm.Point(181, 0, z=3, m=4, space=source)
    path = gm.LineString([(181, 0, 3, 4), (182, 0, 5, 6)], space=source)
    rows = gm.GeometryArray([point, None, gm.GeometryCollection([point, path])])
    projected = rows.to_space(target, force_over=True)
    assert projected[1] is None
    assert projected[0] == projected[2].parts[0]
    isolated, missing, mixed = projected.to_space(source)
    assert missing is None
    restored_point, restored_line = mixed.parts
    assert isolated == restored_point == gm.Point(-179, 0, z=3, m=4, space=source)
    assert tuple(restored_line.coords[0]) == (-179, 0, 3, 4)
    assert tuple(restored_line.coords[-1]) == (-178, 0, 5, 6)
