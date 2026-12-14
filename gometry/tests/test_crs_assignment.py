"""CRS behavior — geodesic measurement, transforms, best-UTM selection,
runtime config, cache info, and the PROJ authority metadata surface.
"""

import json
import math
from typing import Literal

import gometry as gm
import numpy as np
import pytest


def test_with_space_assigns_and_to_space_transforms_web_mercator() -> None:
    raw_point = gm.Point(1, 2)
    point = raw_point.with_space(
        raw_point.space.__replace__(
            crs=4326,
        )
    )
    raw_points = gm.points([1.0, 2.0], [2.0, 3.0])
    points = raw_points.with_space(
        raw_points.space.__replace__(
            crs=4326,
        )
    )
    assert raw_point.crs is None
    assert raw_points.crs is None
    measured = gm.Point(1, 2, z=3, m=4, space=gm.Space(crs=4326))
    epoch_point = gm.Point(1, 2, z=3, space=gm.Space(crs=4979, epoch=2010.0))
    epoch_points = gm.points(
        [1.0, 2.0], [2.0, 3.0], space=gm.Space(crs=4326, epoch=2010.0)
    )
    dynamic_epoch_a = gm.Point(
        3657660.66, 255768.55, z=5201382.11, space=gm.Space(crs=7789, epoch=2010.0)
    )
    dynamic_epoch_b = gm.Point(
        3657660.66, 255768.55, z=5201382.11, space=gm.Space(crs=7789, epoch=2020.0)
    )
    assert point.crs == gm.CRS('EPSG:4326')
    assert points.crs == gm.CRS('EPSG:4326')
    assert point.epoch is None
    assert epoch_point.epoch == 2010.0
    assert epoch_points.epoch == 2010.0
    assert [item.epoch for item in epoch_points] == [2010.0, 2010.0]
    with pytest.raises(ValueError, match='matching coordinate epoch metadata'):
        gm.GeometryArray([
            point,
            gm.Point(1, 2, space=gm.Space(crs=4326, epoch=2010.0)),
        ])
    with pytest.raises(ValueError, match='matching coordinate epoch metadata'):
        gm.GeometryArray([dynamic_epoch_a, dynamic_epoch_b])
    assert (
        gm.GeometryArray(
            [point.with_space(gm.Space(crs=4326, epoch=2020.0))],
            space=gm.Space(crs=4326, epoch=2020.0),
        )[0].epoch
        == 2020.0
    )
    assert point.to_space(gm.Space(crs='EPSG:4326', model='planar')).crs == gm.CRS(
        'EPSG:4326'
    )
    assert (points).to_space(gm.Space(crs=3857, model='planar')).crs == gm.CRS(
        'EPSG:3857'
    )
    dynamic_target = gm.Space(crs=7660, model='planar', epoch=2010.0)
    later_dynamic_target = dynamic_target.__replace__(epoch=2020.0)
    dynamic_epoch_array = gm.GeometryArray([dynamic_epoch_a, dynamic_epoch_a]).to_space(
        dynamic_target
    )
    web_mercator = point.to_space(gm.Space(crs='epsg:3857', model='planar'))
    recovered = web_mercator.to_space(gm.Space(crs=4326, model='planar'))
    measured_web = measured.to_space(gm.Space(crs=3857, model='planar'))
    epoch_geocentric = epoch_point.to_space(
        gm.Space(crs=4978, model='planar', epoch=2010.0)
    )
    with pytest.raises(gm.TransformError, match='point motion'):
        epoch_point.to_space(gm.Space(crs=4978, model='planar', epoch=2020.0))
    assert web_mercator.crs == gm.CRS('EPSG:3857')
    assert web_mercator.epoch is None
    expected_dynamic_epoch_coordinates = [
        dynamic_epoch_a.to_space(dynamic_target).coords.to_nested(),
        dynamic_epoch_a.to_space(dynamic_target).coords.to_nested(),
    ]
    for actual, expected in zip(
        dynamic_epoch_array, expected_dynamic_epoch_coordinates, strict=True
    ):
        assert actual.coords.to_nested() == pytest.approx(expected)
    assert (
        max(
            (
                abs(left - right)
                for left, right in zip(
                    dynamic_epoch_a.to_space(dynamic_target).coords.to_nested(),
                    dynamic_epoch_b.to_space(later_dynamic_target).coords.to_nested(),
                    strict=True,
                )
            )
        )
        > 0.001
    )
    assert dynamic_epoch_b.to_space(later_dynamic_target).epoch == 2020.0
    with pytest.raises(gm.TransformError, match='point motion'):
        dynamic_epoch_b.to_space(dynamic_target)
    # Both target frames admit the source epoch.
    assert dynamic_epoch_array.epoch == 2010.0
    assert [item.epoch for item in dynamic_epoch_array] == [2010.0, 2010.0]
    assert epoch_geocentric.epoch == 2010.0
    assert web_mercator.coords.to_nested() == pytest.approx(
        [111319.49, 222684.21], rel=1e-06
    )
    assert recovered.coords.to_nested() == pytest.approx([1, 2])
    assert measured_web.coordinate_axes == 'XYZM'
    assert measured_web.z == 3
    assert measured_web.m == 4
    geographic_3d = gm.Point(21, 52, z=9, space=gm.Space(crs=4979))
    assert geographic_3d.to_space(
        gm.Space(crs=4326, model='planar')
    ).coords.to_nested() == [21.0, 52.0, 9.0]
    assert geographic_3d.to_space(gm.Space(crs=3857, model='planar')).to_space(
        gm.Space(crs=4979, model='planar')
    ).coords.to_nested() == pytest.approx([21.0, 52.0, 9.0])
    with pytest.raises(ValueError, match='coordinate epoch must be'):
        gm.Point(1, 2, space=gm.Space(epoch=float('nan')))
    with pytest.raises(gm.TransformError):
        gm.Point(1, 90, space=gm.Space(crs=4326)).to_space(
            gm.Space(crs=3857, model='planar')
        )
    with pytest.raises(gm.CRSError):
        gm.Point(1, 2).to_space(gm.Space(crs=3857, model='planar'))


def test_with_space_assigns_clears_and_guards_epoch_retag() -> None:
    point = gm.Point(1, 2, space=gm.Space(crs=4326))
    stamped = point.with_space(point.space.__replace__(epoch=2020.0))
    assert stamped.epoch == 2020.0
    assert point.epoch is None
    assert str(stamped) == 'POINT (1 2)'
    assert stamped.crs == gm.CRS('EPSG:4326')
    assert stamped.with_space(stamped.space.__replace__(epoch=None)).epoch is None
    with pytest.raises(
        ValueError, match='with_space would change the coordinate epoch'
    ):
        stamped.with_space(stamped.space.__replace__(epoch=2024.0))
    assert (
        stamped.with_space(
            stamped.space.__replace__(epoch=2024.0), overwrite=True
        ).epoch
        == 2024.0
    )
    assert stamped.with_space(stamped.space.__replace__(epoch=2020.0)).epoch == 2020.0
    with pytest.raises(ValueError, match='finite decimal year'):
        point.with_space(point.space.__replace__(epoch=float('inf')))
    referenced_point = gm.Point(0, 0, space=gm.Space(crs=4326))
    assert (
        referenced_point.with_space(
            referenced_point.space.__replace__(epoch=2021.5)
        ).epoch
        == 2021.5
    )
    array = gm.GeometryArray([
        gm.Point(0, 0, space=gm.Space(crs=4326)),
        gm.Point(1, 1, space=gm.Space(crs=4326)),
    ]).with_space(
        gm.GeometryArray([
            gm.Point(0, 0, space=gm.Space(crs=4326)),
            gm.Point(1, 1, space=gm.Space(crs=4326)),
        ]).space.__replace__(epoch=2015.0)
    )
    assert array.epoch == 2015.0
    assert [item.epoch for item in array] == [2015.0, 2015.0]
    assert array.with_space(array.space.__replace__(epoch=None)).epoch is None
    assert array.epoch == 2015.0


def _raw_seam_strip() -> gm.Polygon:
    # In a short longitude lift the asymmetric shell is clockwise and the
    # crossing hole is counterclockwise. Neither directed choice is smaller.
    return gm.Polygon(
        [
            (168, 8, 1, 11),
            (169, 24, 2, 12),
            (-170, 25, 3, 13),
            (-167, 9, 4, 14),
            (168, 8, 1, 11),
        ],
        [
            [
                (176, 12, 5, 15),
                (-175, 13, 6, 16),
                (-176, 19, 7, 17),
                (177, 18, 8, 18),
                (176, 12, 5, 15),
            ]
        ],
        space=gm.Space(crs=4326),
    )


def _assert_seam_strip_region(strip: gm.Polygon, target: gm.Space) -> None:
    assert strip.space == target
    assert strip.is_valid
    for longitude in (171, -172):
        assert gm.covers(strip, gm.Point(longitude, 16, space=target))
    # Both banks of the hole and a point away from the seam are excluded.
    for longitude in (179, -178, 0):
        assert not gm.covers(strip, gm.Point(longitude, 15, space=target))


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_with_space_selects_smaller_shell_and_hole_without_moving_records(
    model: Literal['chart', 'spherical'],
) -> None:
    source = _raw_seam_strip()
    target = gm.Space(crs=4326, model=model, epoch=2020.0)
    strip = source.with_space(target, interior='smaller')
    assert isinstance(strip, gm.Polygon)
    assert strip.coordinate_axes == 'XYZM'
    assert strip.coords.to_nested() == source.coords.to_nested()
    assert source.space == gm.Space(crs=4326)
    _assert_seam_strip_region(strip, target)

    other = target.__replace__(model='spherical' if model == 'chart' else 'chart')
    _assert_seam_strip_region(strip.with_space(other, interior=None), other)
    _assert_seam_strip_region(gm.GeometryArray([strip]).with_space(other)[0], other)


def test_with_space_selects_smaller_regions_in_nullable_and_gathered_rows() -> None:
    strip = _raw_seam_strip()
    target = strip.space.__replace__(model='chart')
    elsewhere = gm.Polygon(
        [(1, 2, 1, 2), (1, 4, 3, 4), (3, 4, 5, 6), (3, 2, 7, 8), (1, 2, 1, 2)],
        space=strip.space,
    )
    rows = gm.GeometryArray([strip, None, elsewhere])
    for source in (rows, rows[[2, 1, 0, 2]]):
        result = source.with_space(target, interior='smaller')
        assert result.space == target
        assert result.is_missing.tolist() == source.is_missing.tolist()
        for before, after in zip(source, result, strict=True):
            if before is None:
                assert after is None
                continue
            assert isinstance(after, gm.Polygon)
            assert after.coords.to_nested() == before.coords.to_nested()
            if before == strip:
                _assert_seam_strip_region(after, target)
            else:
                assert gm.covers(after, gm.Point(2, 3, space=target))
                assert not gm.covers(after, gm.Point(0, 0, space=target))

    missing = gm.GeometryArray([None, None], space=strip.space).with_space(
        target, interior='smaller'
    )
    assert missing.space == target
    assert list(missing) == [None, None]


def test_with_space_selects_smaller_regions_in_mixed_rows_and_collections() -> None:
    strip = _raw_seam_strip()
    target = strip.space.__replace__(model='spherical')
    point = gm.Point(7, 31, z=2, m=3, space=strip.space)
    collection = gm.GeometryCollection([point, strip])
    result = gm.GeometryArray([None, point, collection]).with_space(
        target, interior='smaller'
    )
    assert result.space == target
    assert result[0] is None
    expected_point = point.with_space(target, interior='smaller')
    assert expected_point.coords.to_nested() == point.coords.to_nested()
    assert result[1] == expected_point
    converted = result[2]
    assert isinstance(converted, gm.GeometryCollection)
    assert len(converted) == 2
    assert converted[0] == expected_point
    member = converted[1]
    assert isinstance(member, gm.Polygon)
    assert member.coords.to_nested() == strip.coords.to_nested()
    _assert_seam_strip_region(member, target)


@pytest.mark.parametrize(
    ('bad_ring', 'message'),
    [
        ([(0, 0), (1, 0), (0, 91), (0, 0)], 'invalid longitude/latitude'),
        (
            [(0, 0), (20, 20), (0, 20), (20, 0), (0, 0)],
            'requires valid geographic ring regions',
        ),
    ],
    ids=['domain', 'smaller-region'],
)
def test_with_space_reports_smaller_interior_failure_in_selected_logical_row(
    bad_ring: list[tuple[int, int]], message: str
) -> None:
    planar = gm.Space(crs=4326)
    target = planar.__replace__(model='spherical')
    invalid = gm.Polygon(bad_ring, space=planar)
    valid = gm.box(1, 1, 2, 2, space=planar)
    rows = gm.GeometryArray([invalid, valid, None])
    with pytest.raises(gm.InvalidGeometryError, match=message):
        invalid.with_space(target, interior='smaller')
    with pytest.raises(gm.InvalidGeometryError, match=message) as error:
        rows[[2, 1, 0]].with_space(target, interior='smaller')
    assert 'while processing array element 2' in error.value.__notes__
    selected = rows[[2, 1]].with_space(target, interior='smaller')
    assert selected.is_missing.tolist() == [True, False]


@pytest.mark.parametrize('bad_coordinate', [gm.box(0, 89, 1, 91), gm.Point(1, 92)])
def test_smaller_admission_reports_first_failure_across_checks(
    bad_coordinate: gm.Geometry,
) -> None:
    invalid_ring = gm.Polygon([(0, 0), (2, 2), (2, 0), (0, 2)])
    target = gm.Space(crs=4326, model='chart')
    dense = gm.GeometryArray([invalid_ring, bad_coordinate])
    for arr in (dense, dense[[0, 1, 0]]):
        with pytest.raises(
            gm.InvalidGeometryError, match='valid geographic ring'
        ) as error:
            arr.with_space(target, interior='smaller')
        assert 'while processing array element 0' in error.value.__notes__
    with pytest.raises(gm.InvalidGeometryError, match='longitude/latitude') as error:
        dense[[1, 0]].with_space(target, interior='smaller')
    assert 'while processing array element 0' in error.value.__notes__


def test_smaller_retag_validates_non_polygons_without_changing_wire_admission() -> None:
    target = gm.Space(crs=4326, model='spherical')
    # The wire convention selects polygon sides, not coordinate validity.
    wire = gm.from_wkt(['POINT (0 91)'], space=target, convention='smaller')
    assert not wire[0].is_valid
    with pytest.raises(gm.InvalidGeometryError, match='longitude/latitude'):
        gm.points([0.0], [91.0]).with_space(target, interior='smaller')
    with pytest.raises(gm.GeometryError, match='antipodal'):
        gm.GeometryArray([gm.LineString([(0, 0), (180, 0)])]).with_space(
            target, interior='smaller'
        )


def test_with_space_explicit_left_keeps_the_directed_default() -> None:
    planar = gm.Space(crs=4326)
    target = planar.__replace__(model='chart')
    source = gm.Polygon([(0, 0), (0, 3), (2, 3), (2, 0), (0, 0)], space=planar)
    outside = gm.Point(12, 12, space=target)
    inside = gm.Point(1, 1, space=target)
    for result in (
        source.with_space(target),
        source.with_space(target, interior='left'),
        gm.GeometryArray([source]).with_space(target, interior='left')[0],
    ):
        assert gm.covers(result, outside)
        assert not gm.covers(result, inside)


@pytest.mark.parametrize('interior', ['left', 'smaller'])
def test_with_space_rejects_explicit_interior_outside_planar_to_geographic(
    interior: Literal['left', 'smaller'],
) -> None:
    planar = gm.Space(crs=4326)
    chart = planar.__replace__(model='chart')
    spherical = planar.__replace__(model='spherical')
    source = _raw_seam_strip()
    admitted = source.with_space(chart, interior='smaller')
    for value, target in ((source, planar), (admitted, chart), (admitted, spherical)):
        with pytest.raises(gm.GeometryError, match='requires a Planar source'):
            value.with_space(target, overwrite=True, interior=interior)
        with pytest.raises(gm.GeometryError, match='requires a Planar source'):
            gm.GeometryArray([value]).with_space(
                target, overwrite=True, interior=interior
            )


def test_with_space_planar_admission_tracks_selected_polygon_regions() -> None:
    ccw = [(0, 0), (2, 0), (2, 2), (0, 2), (0, 0)]
    cw = [(0, 0), (0, 2), (2, 2), (2, 0), (0, 0)]
    spherical = gm.Space(crs=4326, model='spherical')
    planar = gm.Space(crs=4326, model='planar')

    # Reversing a CCW left-interior ring retains its bounded region as a CW
    # Right-interior ring; the planar target can express that bounded side.
    bounded_cw = gm.Polygon(ccw, space=spherical).reverse()
    converted = bounded_cw.with_space(planar)
    assert converted.space == planar
    assert gm.covers(converted, gm.Point(1.0, 1.0, space=planar))
    converted_array = gm.GeometryArray([bounded_cw]).with_space(planar)
    assert converted_array.space == planar
    assert gm.covers(converted_array[0], gm.Point(1.0, 1.0, space=planar))
    converted_collection = gm.GeometryCollection([bounded_cw]).with_space(planar)
    assert converted_collection.space == planar
    assert gm.covers(converted_collection, gm.Point(1.0, 1.0, space=planar))

    # Reversing a CW left-interior ring retains its exterior as a CCW
    # Right-interior ring; a planar shell cannot represent that selected side.
    exterior = gm.Polygon(cw, space=spherical).reverse()
    with pytest.raises(
        gm.GeometryError,
        match='cannot be represented by a bounded Planar ring',
    ):
        exterior.with_space(planar)
    with pytest.raises(
        gm.GeometryError,
        match='cannot be represented by a bounded Planar ring',
    ):
        gm.GeometryArray([exterior]).with_space(planar)
    collection = gm.GeometryCollection([exterior])
    with pytest.raises(
        gm.GeometryError,
        match='cannot be represented by a bounded Planar ring',
    ):
        collection.with_space(planar)


def test_with_space_admits_collapsed_and_representable_invalid_rings() -> None:
    spherical = gm.Space(crs=4326, model='spherical')
    planar = gm.Space(crs=4326, model='planar')
    collapsed = gm.Polygon([(0, 0), (2, 0), (0, 0), (0, 0)], space=spherical)
    bowtie = gm.Polygon(
        [(0, 0), (2, 0), (0, 2), (2, 2), (0, 0)],
        space=spherical,
    )
    alternatives = [collapsed, collapsed.reverse(), bowtie, bowtie.reverse()]

    converted_rows = [geometry.with_space(planar) for geometry in alternatives]
    assert all(geometry.space == planar for geometry in converted_rows)
    for original, converted in zip(alternatives, converted_rows, strict=True):
        assert {tuple(row) for row in np.asarray(original.coords)} == {
            tuple(row) for row in np.asarray(converted.coords)
        }
    assert gm.covers(converted_rows[2], gm.Point(1.0, 0.5, space=planar))
    # The spherical upper edge reaches 2.0003044 degrees at its midpoint;
    # reinterpreting its records as a planar edge puts the whole edge at 2.
    for index in (2, 3):
        assert gm.covers(alternatives[index], gm.Point(1.0, 2.0001, space=spherical))
        assert not gm.covers(converted_rows[index], gm.Point(1.0, 2.0001, space=planar))
    converted = gm.GeometryArray(alternatives).with_space(planar)
    assert converted.space == planar


def test_reverse_preserves_spherical_winding_on_both_sides_of_a_crossing() -> None:
    spherical = gm.Space(crs=4326, model='spherical')
    ring = [(0, 0), (2, 0), (0, 2), (2, 2), (0, 0)]
    polygon = gm.Polygon(ring, space=spherical)
    # Constructing with opposite raw traversal selects a new directed side.
    # Reversing storage instead must keep each original selected side.
    opposite = gm.Polygon(ring[::-1], space=spherical)
    for original in (polygon, opposite):
        reversed_polygon = original.reverse()
        for x, y in ((1.0, 0.5), (1.0, 1.5), (3.0, 1.0)):
            point = gm.Point(x, y, space=spherical)
            assert gm.covers(reversed_polygon, point) == gm.covers(original, point), (
                x,
                y,
            )


def test_with_space_does_not_call_a_cancelling_ring_an_exterior() -> None:
    spherical = gm.Space(crs=4326, model='spherical')
    planar = gm.Space(crs=4326, model='planar')
    cancelling_rings = [
        [(0, 0), (2, 0), (0, 0), (0, 2), (0, 0)],
        # The reverse traversal subdivides the A-C edge at (0, 5), so raw
        # endpoint-pair cancellation does not see the zero-winding chain.
        [(0, 0), (10, 0), (0, 10), (0, 0), (0, 5), (0, 10), (10, 0), (0, 0)],
    ]

    for coordinates in cancelling_rings:
        with pytest.raises(
            gm.GeometryError,
            match='selected polygon support cannot be represented by a bounded Planar ring',
        ):
            gm.Polygon(coordinates, space=spherical).with_space(planar)


def test_to_space_vertices_transforms_records_without_densifying_paths() -> None:
    source = gm.Space(crs=4326, model='chart')
    target = gm.Space(crs=3857, model='planar')
    line = gm.LineString(
        [(0.0, 0.0, 4.0, 5.0), (10.0, 60.0, 6.0, 7.0)],
        space=source,
    )

    transformed = line.to_space_vertices(target)
    coordinates = transformed.coords.to_nested()
    assert transformed.space == target
    assert transformed.geometry_type == 'LineString'
    assert transformed.coordinate_axes == 'XYZM'
    assert len(coordinates) == 2
    assert coordinates[0] == pytest.approx([0.0, 0.0, 4.0, 5.0])
    earth_radius = 6_378_137.0
    expected_x = earth_radius * math.radians(10.0)
    expected_y = earth_radius * math.log(
        math.tan(math.pi / 4.0 + math.radians(60.0) / 2.0)
    )
    assert coordinates[1] == pytest.approx([expected_x, expected_y, 6.0, 7.0])


def test_to_space_vertices_preserves_array_missingness_and_maps_errors_to_rows() -> (
    None
):
    source = gm.Space(crs=4326, model='chart')
    target = gm.Space(crs=3857, model='planar')
    line = gm.LineString([(0.0, 0.0), (10.0, 60.0)], space=source)
    values = gm.GeometryArray([line, None, line], space=source)
    transformed = values.to_space_vertices(target)
    assert transformed.space == target
    assert transformed.is_missing.tolist() == [False, True, False]
    assert transformed[1] is None
    assert len(transformed[0].coords) == 2

    all_missing = gm.GeometryArray([None, None], space=source)
    empty_result = all_missing.to_space_vertices(target)
    assert empty_result.space == target
    assert empty_result.is_missing.tolist() == [True, True]
    assert gm.GeometryArray([None]).to_space_vertices(target).space == target

    spherical = gm.Space(crs=4326, model='spherical')
    source_rows = gm.GeometryArray(
        [
            gm.Point(0.0, 0.0, space=spherical),
            gm.Polygon.full(space=spherical),
        ],
        space=spherical,
    )
    with pytest.raises(gm.GeometryError) as error:
        source_rows.to_space_vertices(gm.Space(crs=4326, model='planar'))
    assert error.value.__notes__ == ['while processing array element 1']


def test_spherical_full_envelope_remains_full() -> None:
    spherical = gm.Space(crs=4326, model='spherical')
    full = gm.Polygon.full(space=spherical)

    assert full.envelope() == full
    assert gm.GeometryArray([full], space=spherical).envelope()[0] == full


def test_epoch_requires_a_crs_and_clearing_space_clears_epoch() -> None:
    with pytest.raises(
        ValueError,
        match=r'^a coordinate epoch requires a CRS in the complete Space$',
    ):
        gm.Point(0, 0, space=gm.Space(epoch=2020.0))
    with pytest.raises(
        ValueError,
        match=r'^a coordinate epoch requires a CRS in the complete Space$',
    ):
        gm.Point(0, 0).with_space(gm.Point(0, 0).space.__replace__(epoch=2020.0))
    with pytest.raises(
        ValueError,
        match=r'^a coordinate epoch requires a CRS in the complete Space$',
    ):
        gm.GeometryArray([gm.Point(0, 0)], space=gm.Space(epoch=2020.0))
    with pytest.raises(
        ValueError,
        match=r'^a coordinate epoch requires a CRS in the complete Space$',
    ):
        gm.points([0], [0]).with_space(
            gm.points([0], [0]).space.__replace__(epoch=2020.0)
        )
    assert gm.Point(10, 20, space=gm.Space(epoch=2020.0, crs=4326)).epoch == 2020.0
    stamped = gm.Point(0, 0, space=gm.Space(crs=4326, epoch=2020.0))
    cleared = stamped.with_space(stamped.space.__replace__(crs=None, epoch=None))
    assert cleared.crs is None and cleared.epoch is None
    assert (
        stamped.with_space(
            stamped.space.__replace__(
                crs=3857,
            ),
            overwrite=True,
        ).epoch
        == 2020.0
    )
    array = gm.GeometryArray([gm.Point(0, 0, space=gm.Space(crs=4326))]).with_space(
        gm.GeometryArray([gm.Point(0, 0, space=gm.Space(crs=4326))]).space.__replace__(
            epoch=2020.0
        )
    )
    cleared_array = array.with_space(array.space.__replace__(crs=None, epoch=None))
    assert cleared_array.crs is None and cleared_array.epoch is None
    assert [item.epoch for item in cleared_array] == [None]
    assert (
        gm
        .Point(0, 0, space=gm.Space(crs=4326))
        .with_space(
            gm.Point(0, 0, space=gm.Space(crs=4326)).space.__replace__(epoch=-0.0)
        )
        .epoch
        == 0.0
    )
    point = gm.Point(1, 2, space=gm.Space(crs=4326))
    with pytest.raises(TypeError):
        point.to_space(gm.Space(crs=3857, model='planar'), source_epoch=2020.0)
    with pytest.raises(TypeError):
        point.to_space(gm.Space(crs=3857, model='planar'), target_epoch=2020.0)
    assert (
        point
        .with_space(point.space.__replace__(epoch=2020.0))
        .to_space(gm.Space(crs=4326, model='planar', epoch=2020.0))
        .epoch
        == 2020.0
    )
    with pytest.raises(gm.TransformError, match='physical height'):
        point.with_space(point.space.__replace__(epoch=2010.0)).to_space(
            gm.Space(crs=4978, model='planar', epoch=2020.0)
        )
    assert (
        point
        .with_space(point.space.__replace__(epoch=2020.0))
        .to_space(gm.Space(crs=4326, model='planar', epoch=2020.0), only_best=True)
        .epoch
        == 2020.0
    )
    assert (
        point
        .with_space(point.space.__replace__(epoch=2020.0))
        .to_space(gm.Space(crs=3857, model='planar', epoch=2020.0))
        .epoch
        == 2020.0
    )
    stamped_array = gm.GeometryArray([
        gm.Point(0, 0, space=gm.Space(crs=4326))
    ]).with_space(
        gm.GeometryArray([gm.Point(0, 0, space=gm.Space(crs=4326))]).space.__replace__(
            epoch=2020.0
        )
    )
    assert (
        stamped_array.to_space(
            gm.Space(crs=4326, model='planar', epoch=2020.0), only_best=True
        ).epoch
        == 2020.0
    )
    assert (
        stamped_array.to_space(gm.Space(crs=3857, model='planar', epoch=2020.0)).epoch
        == 2020.0
    )


def test_epoch_requires_an_admitted_crs_at_the_shared_frame_owner(
    capsys: pytest.CaptureFixture[str],
) -> None:
    message = r'^a coordinate epoch is not admitted for CRS EPSG:2180; remove epoch= or transform to a CRS that admits coordinate epochs first$'
    for make in (
        lambda: gm.Point(1.0, 2.0, space=gm.Space(crs=2180, epoch=2020.0)),
        lambda: gm.GeometryArray(
            [gm.Point(1.0, 2.0)], space=gm.Space(crs=2180, epoch=2020.0)
        ),
        lambda: gm.points([1.0], [2.0], space=gm.Space(crs=2180, epoch=2020.0)),
        lambda: gm.box(0.0, 0.0, 1.0, 1.0, space=gm.Space(crs=2180, epoch=2020.0)),
        lambda: gm.Point(1.0, 2.0, space=gm.Space(crs=2180)).with_space(
            gm.Point(1.0, 2.0, space=gm.Space(crs=2180)).space.__replace__(epoch=2020.0)
        ),
    ):
        with pytest.raises(ValueError, match=message):
            make()

    observed = gm.Point(21.0, 52.0, space=gm.Space(crs=4326, epoch=2020.0))
    with pytest.raises(ValueError, match=message):
        gm.Space(crs=2180, model='planar', epoch=2025.5)
    with pytest.raises(ValueError, match=message):
        observed.with_space(
            observed.space.__replace__(
                crs=2180,
            ),
            overwrite=True,
        )
    assert capsys.readouterr().err == ''

    # The WGS84 ensemble and true dynamic datums remain usable end to end.
    assert (
        observed.to_space(gm.Space(crs=9000, model='planar', epoch=2020.0)).epoch
        == 2020.0
    )
    assert observed.to_space(gm.Space(crs=2180, model='planar')).epoch is None


def test_estimate_local_crs_normalizes_frames_and_preserves_datums() -> None:
    geom = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326))
    assert geom.estimate_local_crs() == gm.CRS('EPSG:32634')
    assert geom.to_space(
        gm.Space(crs=3857, model='planar')
    ).estimate_local_crs() == gm.CRS('EPSG:32634')
    assert geom.to_space(
        gm.Space(crs=32634, model='planar')
    ).estimate_local_crs() == gm.CRS('EPSG:32634')
    assert gm.Point(
        21, 52, z=9, space=gm.Space(crs=4979)
    ).estimate_local_crs() == gm.CRS('EPSG:32634')
    osgb = gm.Point(530000, 180000, space=gm.Space(crs=27700))
    osgb_local = osgb.estimate_local_crs()
    assert osgb_local.info['name'] == 'Local conformal CRS'
    assert osgb_local.info['datum']['name'] == gm.CRS(27700).info['datum']['name']
    assert gm.Point(
        -74.0, 41.0, space=gm.Space(crs=4269)
    ).estimate_local_crs() == gm.CRS('EPSG:26918')
    assert gm.Point(
        500000, 4500000, space=gm.Space(crs=26918)
    ).estimate_local_crs() == gm.CRS('EPSG:26918')
    assert gm.Point(6.0, 60.0, space=gm.Space(crs=4326)).estimate_local_crs() == gm.CRS(
        'EPSG:32632'
    )
    assert gm.Point(9.0, 78.0, space=gm.Space(crs=4326)).estimate_local_crs() == gm.CRS(
        'EPSG:32633'
    )
    antimeridian = gm.LineString(
        [(179.0, 0.0), (-179.0, 0.0)], space=gm.Space(crs=4326)
    )
    assert antimeridian.estimate_local_crs().is_projected
    array = gm.GeometryArray(
        [
            gm.Point(20.5, 51.5, space=gm.Space(crs=4326)),
            gm.Point(21.5, 52.5, space=gm.Space(crs=4326)),
        ],
        space=gm.Space(crs=4326),
    )
    assert array.estimate_local_crs() == gm.CRS('EPSG:32634')
    assert (
        gm.Point(0.0, 89.0, space=gm.Space(crs=4326)).estimate_local_crs().is_projected
    )
    assert (
        gm.Point(0.0, -89.0, space=gm.Space(crs=4326)).estimate_local_crs().is_projected
    )
    with pytest.raises(ValueError, match='present, non-empty'):
        gm.GeometryArray([], space=gm.Space(crs=4326)).estimate_local_crs()


_LOCAL_SURVEY_CRS = json.dumps({
    '$schema': 'https://proj.org/schemas/v0.7/projjson.schema.json',
    'type': 'GeographicCRS',
    'name': 'Local survey geographic',
    'datum': {
        'type': 'GeodeticReferenceFrame',
        'name': 'Local survey datum',
        'ellipsoid': {
            'name': 'Local ellipsoid',
            'semi_major_axis': 6378137,
            'inverse_flattening': 298.257223563,
        },
    },
    'coordinate_system': {
        'subtype': 'ellipsoidal',
        'axis': [
            {
                'name': 'Longitude',
                'abbreviation': 'lon',
                'direction': 'east',
                'unit': 'degree',
            },
            {
                'name': 'Latitude',
                'abbreviation': 'lat',
                'direction': 'north',
                'unit': 'degree',
            },
        ],
    },
})


@pytest.mark.parametrize(
    ('x', 'y', 'z', 'crs', 'expected'),
    [
        (10.0, 51.0, None, 4258, 'EPSG:25832'),
        (10.0, 51.0, 0.0, 4937, 'EPSG:25832'),
        (-74.0, 46.0, None, 4617, 'EPSG:2959'),
        (-74.0, 46.0, 0.0, 4955, 'EPSG:2959'),
        (-74.0, 41.0, None, 4269, 'EPSG:26918'),
        (500000.0, 4500000.0, None, 26918, 'EPSG:26918'),
        (-74.0, 41.0, None, 6318, 'EPSG:6347'),
        (-74.0, 41.0, 0.0, 6319, 'EPSG:6347'),
        (151.2, -33.9, None, 4283, 'EPSG:28356'),
        (151.2, -33.9, 0.0, 4939, 'EPSG:28356'),
        (151.2, -33.9, None, 7844, 'EPSG:7856'),
        (151.2, -33.9, 0.0, 7843, 'EPSG:7856'),
        (151.2, -33.9, None, 4202, 'EPSG:20256'),
        (21.0, 52.0, None, _LOCAL_SURVEY_CRS, None),
        (4.0, 60.0, None, 4258, None),
        (9.0, 78.0, None, 4258, None),
        (6.0, 60.0, None, 4326, 'EPSG:32632'),
        (9.0, 78.0, None, 4326, 'EPSG:32633'),
        (21.0, 52.0, 9.0, 4979, 'EPSG:32634'),
    ],
    ids=[
        'etrs89_2d_germany',
        'etrs89_3d_germany',
        'csrs_2d_quebec',
        'csrs_3d_quebec',
        'nad83_2d_ny',
        'nad83_utm_ny',
        'nad83_2011_2d_ny',
        'nad83_2011_3d_ny',
        'gda94_2d_sydney',
        'gda94_3d_sydney',
        'gda2020_2d_sydney',
        'gda2020_3d_sydney',
        'agd66_sydney',
        'custom_no_id_warsaw',
        'etrs89_norway_source_datum_tm',
        'etrs89_svalbard_source_datum_tm',
        'wgs84_norway',
        'wgs84_svalbard',
        'wgs84_3d_warsaw',
    ],
)
def test_estimate_local_crs_prefers_datum_matched_utm_and_preserves_other_datums(
    x: float, y: float, z: float | None, crs: int | str, expected: str | None
) -> None:
    point = (
        gm.Point(x, y, space=gm.Space(crs=crs))
        if z is None
        else gm.Point(x, y, z=z, space=gm.Space(crs=crs))
    )
    local = point.estimate_local_crs()
    if expected is not None:
        assert local == gm.CRS(expected)
        return

    source_datum = gm.CRS(crs).info['datum']
    assert local.info['name'] == 'Local conformal CRS'
    assert local.info['datum']['name'] == source_datum['name']


def test_derived_geometries_inherit_the_full_frame() -> None:
    """The frame doctrine: every derived output carries CRS AND epoch, and
    binary ops require one frame (docs/guide/crs.md, 'frame doctrine').
    """
    geom = gm.Point(21.0, 52.0, space=gm.Space(crs=4326, epoch=2020.0))
    other = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326)).with_space(
        gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326)).space.__replace__(
            epoch=2020.0
        )
    )
    for derived in (geom.buffer(1.0), geom.centroid(), gm.intersection(geom, other)):
        assert str(derived.crs) == str(geom.crs)
        assert derived.epoch == 2020.0
    with pytest.raises(gm.CRSMismatchError):
        gm.distance(
            geom,
            other.with_space(other.space.__replace__(epoch=2010.0), overwrite=True),
        )


def test_to_space_returns_the_exact_target_epoch() -> None:
    """Output epoch is selected explicitly in the complete target Space."""
    observed = gm.Point(21.0, 52.0, space=gm.Space(crs=4326, epoch=2010.0))
    # The WGS 84 ensemble, its derived Web Mercator CRS, and ITRF admit epochs.
    assert (
        observed.to_space(gm.Space(crs=9000, model='planar', epoch=2010.0)).epoch
        == 2010.0
    )
    assert (
        observed.to_space(gm.Space(crs=3857, model='planar', epoch=2010.0)).epoch
        == 2010.0
    )
    # Static target clears it; the result composes with epoch-free data.
    projected = observed.to_space(gm.Space(crs=2180, model='planar'))
    assert projected.epoch is None
    plain = gm.Point(360000.0, 500000.0, space=gm.Space(crs=2180))
    assert gm.distance(projected, plain) >= 0.0
    # Dynamic round trip preserves it end to end.
    assert (
        observed
        .to_space(gm.Space(crs=9000, model='planar', epoch=2010.0))
        .to_space(gm.Space(crs=4326, model='planar', epoch=2010.0))
        .epoch
        == 2010.0
    )
    # A changed epoch requires a selected operation capable of point motion.
    with pytest.raises(gm.TransformError, match='point motion'):
        observed.to_space(gm.Space(crs=9000, model='planar', epoch=2025.5))
    assert (
        observed.to_space(gm.Space(crs=4326, model='planar', epoch=2010.0)).epoch
        == 2010.0
    )
    # Arrays ride the same frame machinery.
    arr = gm.points([21.0, 22.0], [52.0, 53.0], space=gm.Space(crs=4326, epoch=2010.0))
    assert (
        arr.to_space(gm.Space(crs=9000, model='planar', epoch=2010.0)).epoch == 2010.0
    )
    assert arr.to_space(gm.Space(crs=2180, model='planar')).epoch is None
