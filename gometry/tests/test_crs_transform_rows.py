"""GeometryArray CRS failures retain the first displayed logical row."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Literal

import gometry as gm
import numpy as np
import pytest

WGS84_RADIANS = (
    'GEOGCRS["WGS 84 radians",DATUM["World Geodetic System 1984",'
    'ELLIPSOID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
    'CS[ellipsoidal,2],AXIS["Longitude",east,ORDER[1]],'
    'AXIS["Latitude",north,ORDER[2]],ANGLEUNIT["radian",1]]'
)
WGS84_SOUTH_WEST_GRADS = (
    'GEOGCRS["WGS 84 south-west grads",'
    'DATUM["World Geodetic System 1984",'
    'ELLIPSOID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
    'CS[ellipsoidal,2],'
    'AXIS["Longitude",west,ORDER[1]],'
    'AXIS["Latitude",south,ORDER[2]],'
    'ANGLEUNIT["grad",0.015707963267948967]]'
)
TARGET_SPHERE_DEGREES = (
    'GEOGCRS["Sphere degrees",'
    'DATUM["Sphere",ELLIPSOID["Sphere",6371000,0]],'
    'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
    'CS[ellipsoidal,2],'
    'AXIS["Longitude",east,ORDER[1]],'
    'AXIS["Latitude",north,ORDER[2]],'
    'ANGLEUNIT["degree",0.017453292519943295]]'
)

if TYPE_CHECKING:
    from collections.abc import Callable


def _assert_row_error(operation: Callable[[], object], row: int) -> BaseException:
    with pytest.raises(gm.TransformError) as excinfo:
        operation()
    assert excinfo.value.__notes__ == [f'while processing array element {row}']
    return excinfo.value


def _assert_identity_row_error(
    operation: Callable[[], object], row: int
) -> BaseException:
    with pytest.raises(
        gm.InvalidGeometryError, match='invalid longitude/latitude'
    ) as excinfo:
        operation()
    assert excinfo.value.__notes__ == [f'while processing array element {row}']
    return excinfo.value


@pytest.mark.parametrize('force_over', [False, True], ids=['in-core', 'proj'])
def test_mixed_to_space_arbitrates_xy_and_xyz_failures_by_logical_row(
    force_over: bool,
) -> None:
    values = gm.GeometryArray([
        gm.Point(-90.0, 0.0, z=1.0, space=gm.Space(crs=4326)),
        gm.Point(-90.0, 0.0, space=gm.Space(crs=4326)),
    ])

    error = _assert_row_error(
        lambda: values.to_space(
            gm.Space(crs=32660, model='planar'), force_over=force_over
        ),
        0,
    )
    if force_over:
        assert error.source == 'EPSG:4326'
        assert error.target == 'EPSG:32660'


@pytest.mark.parametrize(
    ('selected', 'row'),
    [
        ('slice', 1),
        ('fancy', 0),
        ('reverse', 0),
        ('duplicate', 0),
    ],
)
@pytest.mark.parametrize('force_over', [False, True], ids=['in-core', 'proj'])
def test_packed_point_to_space_reports_displayed_selection_row(
    selected: str,
    row: int,
    force_over: bool,
) -> None:
    source = gm.points(
        [0.0, 1.0, -90.0, -90.0], [0.0, 0.0, 0.0, 0.0], space=gm.Space(crs=4326)
    )
    values = {
        'slice': source[1:4],
        'fancy': source[[3, 2, 0]],
        'reverse': source[::-1],
        'duplicate': source[[2, 2, 0]],
    }[selected]

    _assert_row_error(
        lambda: values.to_space(
            gm.Space(crs=32660, model='planar'), force_over=force_over
        ),
        row,
    )


@pytest.mark.parametrize('force_over', [False, True], ids=['in-core', 'proj'])
@pytest.mark.parametrize('kind', ['lines', 'polygons'])
def test_packed_line_and_polygon_to_space_reports_displayed_row(
    force_over: bool,
    kind: str,
) -> None:
    if kind == 'lines':
        source = gm.GeometryArray([
            gm.LineString([(177.0, 0.0), (178.0, 1.0)], space=gm.Space(crs=4326)),
            gm.LineString([(177.0, 0.0), (87.0, 0.0)], space=gm.Space(crs=4326)),
            gm.LineString([(177.0, 2.0), (178.0, 3.0)], space=gm.Space(crs=4326)),
        ])
    else:
        source = gm.GeometryArray([
            gm.box(177.0, 0.0, 178.0, 1.0, space=gm.Space(crs=4326)),
            gm.Polygon(
                [(87.0, 0.0), (88.0, 0.0), (88.0, 1.0), (87.0, 0.0)],
                space=gm.Space(crs=4326),
            ),
            gm.box(177.0, 2.0, 178.0, 3.0, space=gm.Space(crs=4326)),
        ])

    selected = source[[2, 1, 0]]
    _assert_row_error(
        lambda: selected.to_space(
            gm.Space(crs=32660, model='planar'), force_over=force_over
        ),
        1,
    )


@pytest.mark.parametrize('force_over', [False, True], ids=['in-core', 'proj'])
def test_compact_nullable_packed_point_to_space_reports_gathered_logical_row(
    force_over: bool,
) -> None:
    source = gm.GeometryArray([
        gm.Point(0.0, 0.0, space=gm.Space(crs=4326)),
        None,
        gm.Point(-90.0, 0.0, space=gm.Space(crs=4326)),
    ])
    selected = source[[1, 2, 0]]

    # The point extension and present-only coordinate child are public
    # evidence for the packed nullable path; the mask stays logical.
    assert selected.to_arrow().type.extension_name == 'geoarrow.point'
    assert len(selected.coords.x) == 2

    _assert_row_error(
        lambda: selected.to_space(
            gm.Space(crs=32660, model='planar'), force_over=force_over
        ),
        1,
    )


@pytest.mark.parametrize('force_over', [False, True], ids=['in-core', 'proj'])
def test_masked_mixed_to_space_reports_gathered_logical_row(force_over: bool) -> None:
    """Mixed WKB storage keeps row-aligned missingness outside packed lanes."""
    source = gm.GeometryArray([
        None,
        gm.Point(-90.0, 0.0, space=gm.Space(crs=4326)),
        gm.LineString([(177.0, 0.0), (178.0, 1.0)], space=gm.Space(crs=4326)),
    ])
    selected = source[[2, 0, 1]]

    # A generic WKB extension is the public consequence of heterogeneous
    # storage; the missing row is still before the bad present row after gather.
    assert selected.to_arrow().type.extension_name == 'geoarrow.wkb'
    assert selected.geometry_type == ['LineString', None, 'Point']

    _assert_row_error(
        lambda: selected.to_space(
            gm.Space(crs=32660, model='planar'), force_over=force_over
        ),
        2,
    )


@pytest.mark.parametrize('force_over', [False, True], ids=['in-core', 'proj'])
def test_multiple_bad_rows_report_first_logical_row(
    force_over: bool,
) -> None:
    values = gm.points([-90.0, -90.0, 0.0], [0.0, 0.0, 0.0], space=gm.Space(crs=4326))

    _assert_row_error(
        lambda: values.to_space(
            gm.Space(crs=32660, model='planar'), force_over=force_over
        ),
        0,
    )


def test_array_setup_error_and_scalar_transform_error_have_no_row_note() -> None:
    values = gm.points([0.0], [0.0], space=gm.Space(crs=4326))
    with pytest.raises(gm.CRSError) as setup:
        values.to_space(gm.Space(crs='EPSG:999999', model='planar'))
    assert not hasattr(setup.value, '__notes__')

    with pytest.raises(gm.TransformError) as scalar:
        gm.Point(-90.0, 0.0, space=gm.Space(crs=4326)).to_space(
            gm.Space(crs=32660, model='planar')
        )
    assert not hasattr(scalar.value, '__notes__')


@pytest.mark.parametrize(
    ('source', 'target', 'outside_latitude', 'pole_neighbor'),
    [
        pytest.param(
            4326,
            WGS84_RADIANS,
            91.0,
            math.nextafter(90.0, math.inf),
            id='degree-to-radian',
        ),
        pytest.param(
            WGS84_RADIANS,
            4326,
            math.radians(91.0),
            math.nextafter(math.pi / 2.0, math.inf),
            id='radian-to-degree',
        ),
        pytest.param(
            WGS84_SOUTH_WEST_GRADS,
            4326,
            101.0,
            math.nextafter(100.0, math.inf),
            id='south-west-grad-to-degree',
        ),
    ],
)
@pytest.mark.parametrize('sign', [-1.0, 1.0], ids=['south', 'north'])
def test_default_proj_transform_admits_latitude_in_the_selected_source_frame(
    source: int | str,
    target: int | str,
    outside_latitude: float,
    pole_neighbor: float,
    sign: float,
) -> None:
    latitude = sign * outside_latitude
    with pytest.raises(
        gm.TransformError,
        match=r'latitude .* outside the geographic coordinate domain',
    ):
        gm.crs_transform(source, target, 0.0, latitude, authority='EPSG')
    with pytest.raises(
        gm.TransformError,
        match=r'latitude .* outside the geographic coordinate domain',
    ):
        gm.Point(0.0, latitude, space=gm.Space(crs=source)).to_space(
            gm.Space(crs=target, model='planar'), authority='EPSG'
        )

    numeric = gm.crs_transform(
        source,
        target,
        0.0,
        sign * pole_neighbor,
        authority='EPSG',
    )
    geometry = gm.Point(0.0, sign * pole_neighbor, space=gm.Space(crs=source)).to_space(
        gm.Space(crs=target, model='planar'),
        authority='EPSG',
    )
    assert all(math.isfinite(value) for value in numeric)
    assert (geometry.x, geometry.y) == numeric


def test_default_proj_source_failure_preserves_earlier_prefix_backend_error() -> None:
    gm.crs_clear_cache()
    with pytest.raises(gm.TransformError, match='Point outside of projection domain'):
        gm.crs_transform(
            4326,
            32660,
            [-90.0, 0.0],
            [0.0, 91.0],
            authority='EPSG',
        )
    assert gm.crs_cache_info()['transform_invocations'] == 1


def test_default_proj_source_latitude_precedes_a_later_backend_failure() -> None:
    gm.crs_clear_cache()
    with pytest.raises(
        gm.TransformError,
        match=r'latitude 9\.1e1 is outside the geographic coordinate domain',
    ):
        gm.crs_transform(
            4326,
            32660,
            [0.0, -90.0],
            [91.0, 0.0],
            authority='EPSG',
        )
    assert gm.crs_cache_info()['transform_invocations'] == 0


def test_force_over_source_latitude_keeps_backend_domain_error() -> None:
    gm.crs_clear_cache()
    with pytest.raises(gm.TransformError, match='Invalid coordinate'):
        gm.crs_transform(4326, 3857, 0.0, 91.0, force_over=True)


def test_proj_source_failure_keeps_xy_xyz_first_logical_row() -> None:
    values = gm.GeometryArray([
        gm.Point(0.0, 91.0, z=3.0, space=gm.Space(crs=4326)),
        gm.Point(0.0, 91.0, space=gm.Space(crs=4326)),
    ])

    error = _assert_row_error(
        lambda: values.to_space(
            gm.Space(crs=WGS84_RADIANS, model='planar'), authority='EPSG'
        ),
        0,
    )
    assert 'latitude 9.1e1 is outside the geographic coordinate domain' in str(error)


@pytest.mark.parametrize('kind', ['lines', 'polygons'])
def test_packed_proj_source_failure_reports_selected_logical_row(kind: str) -> None:
    if kind == 'lines':
        source = gm.GeometryArray([
            gm.LineString([(0.0, 0.0), (1.0, 1.0)], space=gm.Space(crs=4326)),
            gm.LineString([(0.0, 0.0), (1.0, 91.0)], space=gm.Space(crs=4326)),
            gm.LineString([(2.0, 2.0), (3.0, 3.0)], space=gm.Space(crs=4326)),
        ])
        assert (
            source
            .with_space(source.space.__replace__(crs=None, epoch=None))
            .to_arrow()
            .type.extension_name
            == 'geoarrow.linestring'
        )
    else:
        source = gm.GeometryArray([
            gm.box(0.0, 0.0, 1.0, 1.0, space=gm.Space(crs=4326)),
            gm.Polygon(
                [(0.0, 0.0), (1.0, 0.0), (1.0, 91.0), (0.0, 0.0)],
                space=gm.Space(crs=4326),
            ),
            gm.box(2.0, 2.0, 3.0, 3.0, space=gm.Space(crs=4326)),
        ])
        assert (
            source
            .with_space(source.space.__replace__(crs=None, epoch=None))
            .to_arrow()
            .type.extension_name
            == 'geoarrow.polygon'
        )

    selected = source[[2, 1, 1, 0]]
    _assert_row_error(
        lambda: selected.to_space(
            gm.Space(crs=WGS84_RADIANS, model='planar'), authority='EPSG'
        ),
        1,
    )
    assert source[[2, 0]].to_space(
        gm.Space(crs=WGS84_RADIANS, model='planar'), authority='EPSG'
    ).geometry_type == [
        'LineString' if kind == 'lines' else 'Polygon',
        'LineString' if kind == 'lines' else 'Polygon',
    ]


def test_nullable_mixed_proj_source_failure_uses_gathered_logical_row() -> None:
    source = gm.GeometryArray([
        None,
        gm.Point(0.0, 0.0, space=gm.Space(crs=4326)),
        gm.LineString([(0.0, 0.0), (1.0, 91.0)], space=gm.Space(crs=4326)),
        gm.Point(1.0, 1.0, space=gm.Space(crs=4326)),
    ])
    selected = source[[3, 0, 2, 2, 1]]
    assert (
        selected
        .with_space(selected.space.__replace__(crs=None, epoch=None))
        .to_arrow()
        .type.extension_name
        == 'geoarrow.wkb'
    )

    _assert_row_error(
        lambda: selected.to_space(
            gm.Space(crs=WGS84_RADIANS, model='planar'), authority='EPSG'
        ),
        2,
    )
    assert selected[[0, 1, 4]].to_space(
        gm.Space(crs=WGS84_RADIANS, model='planar'),
        authority='EPSG',
    ).geometry_type == ['Point', None, 'Point']

    all_missing = gm.GeometryArray([None, None], space=gm.Space(crs=4326)).to_space(
        gm.Space(crs=WGS84_RADIANS, model='planar'),
        authority='EPSG',
    )
    assert list(all_missing) == [None, None]
    empty = gm.LineString([], space=gm.Space(crs=4326)).to_space(
        gm.Space(crs=WGS84_RADIANS, model='planar'), authority='EPSG'
    )
    assert empty.is_empty


def test_space_transforms_retag_typed_empty_rows_without_resolving_a_crs_pair() -> None:
    source_space = gm.Space()
    target_space = gm.Space(crs=3857, model='planar')
    empty = gm.LineString([], space=source_space)
    rows = gm.GeometryArray([empty, None], space=source_space)

    scalar = empty.to_space(target_space)
    transformed = rows.to_space(target_space)
    vertices = rows.to_space_vertices(target_space)

    assert scalar.space == target_space
    for result in (transformed, vertices):
        assert result.space == target_space
        assert result.geometry_type == ['LineString', None]
        assert result.is_missing.tolist() == [False, True]
        assert result[0].is_empty

    full_space = gm.Space(crs=4326, model='spherical')
    full_rows = gm.GeometryArray(
        [gm.Polygon.full(space=full_space), None],
        space=full_space,
    )
    for operation in ('to_space', 'to_space_vertices'):
        with pytest.raises(gm.CRSError):
            getattr(full_rows, operation)(source_space)


def test_scalar_identity_to_space_admits_source_and_retags_target_frame() -> None:
    with pytest.raises(
        gm.InvalidGeometryError, match=r'invalid longitude/latitude \(0, 91\)'
    ):
        gm.Point(0.0, 91.0, space=gm.Space(crs=4326)).to_space(
            gm.Space(crs='OGC:CRS84', model='planar')
        )
    source = gm.Point(12.0, 34.0, space=gm.Space(crs=4326))
    transformed = source.to_space(gm.Space(crs='OGC:CRS84', model='planar'))
    assert str(transformed.crs) == 'OGC:CRS84'
    assert (transformed.x, transformed.y) == (source.x, source.y)


def test_packed_identity_to_space_admits_selected_rows() -> None:
    packed = gm.points([0.0, 1.0], [0.0, 91.0], space=gm.Space(crs=4326))
    selected_valid = packed[[0]].to_space(gm.Space(crs='OGC:CRS84', model='planar'))
    assert str(selected_valid.crs) == 'OGC:CRS84'
    assert selected_valid.geometry_type == ['Point']
    _assert_identity_row_error(
        lambda: packed.to_space(gm.Space(crs='OGC:CRS84', model='planar')), 1
    )
    _assert_identity_row_error(
        lambda: packed[[1, 0]].to_space(gm.Space(crs='OGC:CRS84', model='planar')), 0
    )


@pytest.mark.parametrize('kind', ['lines', 'polygons'])
def test_packed_identity_to_space_validates_selected_csr_rows(kind: str) -> None:
    if kind == 'lines':
        source = gm.GeometryArray([
            gm.LineString([(0.0, 0.0), (1.0, 1.0)], space=gm.Space(crs=4326)),
            gm.LineString([(0.0, 0.0), (1.0, 91.0)], space=gm.Space(crs=4326)),
            gm.LineString([(2.0, 2.0), (3.0, 3.0)], space=gm.Space(crs=4326)),
        ])
        assert (
            source
            .with_space(source.space.__replace__(crs=None, epoch=None))
            .to_arrow()
            .type.extension_name
            == 'geoarrow.linestring'
        )
    else:
        source = gm.GeometryArray([
            gm.Polygon(
                [(0.0, 0.0), (1.0, 0.0), (0.0, 1.0), (0.0, 0.0)],
                space=gm.Space(crs=4326),
            ),
            gm.Polygon(
                [(0.0, 0.0), (1.0, 0.0), (0.0, 91.0), (0.0, 0.0)],
                space=gm.Space(crs=4326),
            ),
            gm.Polygon(
                [(2.0, 2.0), (3.0, 2.0), (2.0, 3.0), (2.0, 2.0)],
                space=gm.Space(crs=4326),
            ),
        ])
        assert (
            source
            .with_space(source.space.__replace__(crs=None, epoch=None))
            .to_arrow()
            .type.extension_name
            == 'geoarrow.polygon'
        )
    _assert_identity_row_error(
        lambda: source[[2, 1, 0]].to_space(gm.Space(crs='OGC:CRS84', model='planar')), 1
    )


def test_mixed_identity_to_space_admits_present_rows_and_empty_payloads() -> None:
    mixed = gm.GeometryArray([
        gm.LineString([(0.0, 0.0), (1.0, 1.0)], space=gm.Space(crs=4326)),
        gm.Point(0.0, 91.0, space=gm.Space(crs=4326)),
    ])
    _assert_identity_row_error(
        lambda: mixed.to_space(gm.Space(crs='OGC:CRS84', model='planar')), 1
    )

    nullable_mixed = gm.GeometryArray([
        None,
        gm.Point(0.0, 91.0, space=gm.Space(crs=4326)),
        gm.LineString([(0.0, 0.0), (1.0, 1.0)], space=gm.Space(crs=4326)),
    ])
    _assert_identity_row_error(
        lambda: nullable_mixed.to_space(gm.Space(crs='OGC:CRS84', model='planar')), 1
    )
    selected = nullable_mixed[[2, 0, 1]]
    _assert_identity_row_error(
        lambda: selected.to_space(gm.Space(crs='OGC:CRS84', model='planar')), 2
    )
    assert selected[[0]].to_space(
        gm.Space(crs='OGC:CRS84', model='planar')
    ).geometry_type == ['LineString']

    all_missing = gm.GeometryArray([None, None], space=gm.Space(crs=4326)).to_space(
        gm.Space(crs='OGC:CRS84', model='planar')
    )
    assert str(all_missing.crs) == 'OGC:CRS84'
    assert list(all_missing) == [None, None]
    empty = gm.GeometryArray([], space=gm.Space(crs=4326)).to_space(
        gm.Space(crs='OGC:CRS84', model='planar')
    )
    assert str(empty.crs) == 'OGC:CRS84'
    assert len(empty) == 0
    empty_geometry = gm.GeometryArray(
        [gm.LineString([], space=gm.Space(crs=4326))],
    ).to_space(gm.Space(crs='OGC:CRS84', model='planar'))
    assert empty_geometry.geometry_type == ['LineString']
    assert empty_geometry.is_empty.tolist() == [True]


def test_identity_to_space_preserves_coordinate_bytes_and_epoch() -> None:
    source = gm.from_wkt(
        'LINESTRING ZM (180 -0 3 4, 540 0 5 6)',
        crs=4326,
    )
    transformed = source.to_space(gm.Space(crs='OGC:CRS84', model='planar'))
    assert str(transformed.crs) == 'OGC:CRS84'
    assert transformed.to_wkb() == source.to_wkb()
    assert transformed.to_wkt() == source.to_wkt()

    dynamic = (
        'GEOGCRS["xyzzy-dyn-geo",'
        'DYNAMIC[FRAMEEPOCH[2010.0]],'
        'DATUM["Xyzzy Dynamic Geodetic",'
        'ELLIPSOID["GRS 1980",6378137,298.257222101,LENGTHUNIT["metre",1]]],'
        'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.0174532925199433]],'
        'CS[ellipsoidal,2],'
        'AXIS["geodetic latitude (Lat)",north,ORDER[1],ANGLEUNIT["degree",0.0174532925199433]],'
        'AXIS["geodetic longitude (Lon)",east,ORDER[2],ANGLEUNIT["degree",0.0174532925199433]]]'
    )
    epoch_source = gm.Point(180.0, -0.0, space=gm.Space(crs=dynamic)).with_space(
        gm.Point(180.0, -0.0, space=gm.Space(crs=dynamic)).space.__replace__(
            epoch=2010.0
        )
    )
    gm.crs_clear_cache()
    equal_epoch = epoch_source.to_space(
        gm.Space(crs=epoch_source.crs, epoch=2010.0, model='planar')
    )
    assert equal_epoch.epoch == 2010.0
    assert equal_epoch.to_wkb() == epoch_source.to_wkb()
    assert gm.crs_cache_info()['last_transform_engine'] is None

    gm.crs_clear_cache()
    with pytest.raises(
        gm.TransformError, match='does not provide the requested point motion'
    ):
        epoch_source.to_space(gm.Space(crs=dynamic, model='planar', epoch=2020.0))
    assert gm.crs_cache_info()['last_transform_engine'] == 'proj'
    assert epoch_source.epoch == 2010.0
    assert epoch_source.to_wkb() == equal_epoch.to_wkb()


@pytest.mark.parametrize('reverse', [False, True], ids=['westward', 'eastward'])
def test_projected_line_to_chart_preserves_long_traversal_and_endpoint_fields(
    reverse: bool,
) -> None:
    first = (20_000_000.0, 0.0, 11.0, 101.0)
    last = (-20_000_000.0, 0.0, 29.0, 307.0)
    if reverse:
        first, last = last, first
    source = gm.from_wkt(
        f'LINESTRING ZM ({first[0]} {first[1]} {first[2]} {first[3]}, '
        f'{last[0]} {last[1]} {last[2]} {last[3]})',
        crs=3857,
    )
    target = gm.Space(crs=4326, model='chart')
    coordinates = np.asarray(source.to_space(target).coords, dtype=np.float64)

    assert coordinates.shape[1] == 4
    assert coordinates[0, 0] == pytest.approx(first[0] / 6_378_137.0 * 180.0 / math.pi)
    assert coordinates[-1, 0] == pytest.approx(last[0] / 6_378_137.0 * 180.0 / math.pi)
    np.testing.assert_array_equal(coordinates[0, 2:], first[2:])
    np.testing.assert_array_equal(coordinates[-1, 2:], last[2:])
    # The represented source passes Greenwich, not the short path across the seam.
    steps = np.diff(coordinates[:, 0])
    assert np.all(steps >= 0 if reverse else steps <= 0)
    # Each short Chart edge must follow that same traversal.
    assert np.all(np.abs(steps) <= 180.0)


def test_numeric_geographic_transform_publishes_but_raw_paths_do_not() -> None:
    radius = 6_378_137.0
    east_half_period = radius * math.pi
    transformed = gm.crs_transform(
        3857,
        4326,
        east_half_period,
        -0.0,
        authority='EPSG',
    )
    assert transformed == (-180.0, 0.0)
    assert math.copysign(1.0, transformed[1]) < 0.0
    geometry = gm.Point(east_half_period, -0.0, space=gm.Space(crs=3857)).to_space(
        gm.Space(crs=4326, model='planar'),
        authority='EPSG',
    )
    assert (geometry.x, geometry.y) == transformed
    assert math.copysign(1.0, geometry.y) < 0.0

    native = gm.crs_transform(4326, WGS84_RADIANS, 180.0, -0.0, authority='EPSG')
    assert native == (-math.pi, 0.0)
    assert math.copysign(1.0, native[1]) < 0.0
    native_geometry = gm.Point(180.0, -0.0, space=gm.Space(crs=4326)).to_space(
        gm.Space(crs=WGS84_RADIANS, model='planar'),
        authority='EPSG',
    )
    assert (native_geometry.x, native_geometry.y) == native
    zero = gm.crs_transform(4326, WGS84_RADIANS, -0.0, -0.0, authority='EPSG')
    assert zero[0] == 0.0
    assert math.copysign(1.0, zero[0]) > 0.0
    assert math.copysign(1.0, zero[1]) < 0.0

    raw_over = gm.crs_transform(
        3857,
        4326,
        east_half_period,
        0.0,
        force_over=True,
    )
    assert raw_over[0] == 180.0
    pipeline = (
        '+proj=pipeline +step +inv +proj=webmerc +a=6378137 +b=6378137 +over '
        '+step +proj=unitconvert +xy_in=rad +xy_out=deg'
    )
    assert gm.crs_apply(pipeline, radius * 2.0 * math.pi, 0.0) == (360.0, 0.0)


@pytest.mark.parametrize(
    ('source_x', 'step'),
    [
        pytest.param(0.0, -90.0, id='west-axis-forward-circle'),
        pytest.param(400.0, 90.0, id='west-axis-reversed-circle'),
    ],
)
def test_authored_chart_circle_uses_both_target_seam_banks(
    source_x: float,
    step: float,
) -> None:
    chart = gm.Space(crs=WGS84_SOUTH_WEST_GRADS, model='chart')
    target = gm.Space(crs=4326)
    native_step = 100.0 if source_x == 0.0 else -100.0
    source = gm.LineString(
        [(source_x + native_step * i, 0.0) for i in range(5)], space=chart
    )
    transformed = source.to_space(target, authority='EPSG')

    assert transformed.geometry_type == 'MultiLineString'
    first, last = transformed.parts
    for part, endpoints, middle in (
        (first, (0.0, 2 * step), step),
        (last, (-2 * step, 0.0), -step),
    ):
        coordinates = np.asarray(part.coords, dtype=np.float64)
        np.testing.assert_allclose(
            coordinates[[0, -1], 0], endpoints, rtol=0, atol=1e-12
        )
        np.testing.assert_allclose(coordinates[:, 1], 0, rtol=0, atol=1e-12)
        assert np.any(np.isclose(coordinates[:, 0], middle, rtol=0, atol=1e-12))
        assert np.all(np.diff(coordinates[:, 0]) * step > 0)

    # A bare period-sized alias authors no intermediate traversal.
    alias = gm.LineString([(source_x, 0.0), (400.0 - source_x, 0.0)], space=chart)
    point = alias.to_space(target, authority='EPSG')
    assert point.geometry_type == 'Point'
    assert (point.x, point.y) == (0.0, 0.0)


@pytest.mark.parametrize(
    'array_route',
    [
        pytest.param(False, id='scalar'),
        pytest.param(True, id='array'),
    ],
)
def test_west_axis_300_grad_transform_uses_paired_source_connection(
    array_route: bool,
) -> None:
    source = gm.LineString(
        [(0.0, 0.0), (300.0, 0.0)], space=gm.Space(crs=WGS84_SOUTH_WEST_GRADS)
    )
    if array_route:
        transformed = gm.GeometryArray([source]).to_space(
            gm.Space(crs=4326, model='planar'), authority='EPSG'
        )[0]
    else:
        transformed = source.to_space(
            gm.Space(crs=4326, model='planar'), authority='EPSG'
        )

    # A geographic CRS does not wrap the Planar model's written connection.
    np.testing.assert_allclose(
        transformed.coords, [(0.0, 0.0), (-270.0, 0.0)], rtol=0, atol=1e-12
    )
    chart = gm.LineString(
        [(0.0, 0.0), (300.0, 0.0)],
        space=gm.Space(crs=WGS84_SOUTH_WEST_GRADS, model='chart'),
    )
    target = gm.Space(crs=4326, model='planar')
    chart_result = (
        gm.GeometryArray([chart]).to_space(target, authority='EPSG')[0]
        if array_route
        else chart.to_space(target, authority='EPSG')
    )
    coordinates = np.asarray(chart_result.coords, dtype=np.float64)
    np.testing.assert_allclose(
        coordinates[[0, -1]], [(0, 0), (90, 0)], rtol=0, atol=1e-12
    )
    np.testing.assert_allclose(coordinates[:, 1], 0, rtol=0, atol=1e-12)
    assert np.all(np.diff(coordinates[:, 0]) > 0)


def _authored_chart_circuit() -> gm.LineString:
    return gm.LineString(
        [(lon, 0.0) for lon in (0.0, 100.0, 200.0, 300.0, 400.0)],
        space=gm.Space(crs=WGS84_SOUTH_WEST_GRADS, model='chart'),
    )


def _assert_westward_equator_circuit(geometry: gm.Geometry) -> None:
    first, last = geometry.parts
    for part, endpoints in ((first, [0, -180]), (last, [180, 0])):
        coordinates = np.asarray(part.coords, dtype=np.float64)
        np.testing.assert_allclose(
            coordinates[[0, -1], 0], endpoints, rtol=0, atol=1e-12
        )
        np.testing.assert_allclose(coordinates[:, 1], 0, rtol=0, atol=1e-12)
        assert np.all(np.diff(coordinates[:, 0]) < 0)


def test_geographic_source_connector_is_shared_by_shape_and_array_routes() -> None:
    circle = _authored_chart_circuit()
    line = circle.to_space(gm.Space(crs=4326, model='planar'), authority='EPSG')
    _assert_westward_equator_circuit(line)

    other = gm.LineString([(10.0, 1.0), (11.0, 2.0)], space=circle.space)
    dense = gm.GeometryArray([circle, other])
    dense_output = dense.to_space(gm.Space(crs=4326, model='planar'), authority='EPSG')
    assert dense_output.geometry_type == ['MultiLineString', 'LineString']
    assert dense_output[0].to_wkb() == line.to_wkb()
    assert (
        dense_output[1].to_wkb()
        == other.to_space(gm.Space(crs=4326, model='planar'), authority='EPSG').to_wkb()
    )
    selected_dense = dense[[1, 0, 0]].to_space(
        gm.Space(crs=4326, model='planar'), authority='EPSG'
    )
    assert selected_dense[0].to_wkb() == dense_output[1].to_wkb()
    assert selected_dense[1].to_wkb() == line.to_wkb()
    assert selected_dense[2].to_wkb() == line.to_wkb()

    nullable_lines = gm.GeometryArray([circle, None, other])
    nullable_lines_output = nullable_lines.to_space(
        gm.Space(crs=4326, model='planar'), authority='EPSG'
    )
    assert nullable_lines_output[0].to_wkb() == line.to_wkb()
    assert nullable_lines_output[1] is None
    assert nullable_lines_output[2].to_wkb() == dense_output[1].to_wkb()

    point = gm.Point(25.0, 4.0, space=circle.space)
    nullable = gm.GeometryArray([circle, None, point])
    nullable_output = nullable.to_space(
        gm.Space(crs=4326, model='planar'), authority='EPSG'
    )
    assert nullable_output.to_arrow().type.extension_name == 'geoarrow.wkb'
    point_output = point.to_space(gm.Space(crs=4326, model='planar'), authority='EPSG')
    assert nullable_output[0].to_wkb() == line.to_wkb()
    assert nullable_output[1] is None
    assert nullable_output[2].to_wkb() == point_output.to_wkb()

    selected = nullable[[2, 1, 0, 0]].to_space(
        gm.Space(crs=4326, model='planar'), authority='EPSG'
    )
    assert selected[0].to_wkb() == point_output.to_wkb()
    assert selected[1] is None
    assert selected[2].to_wkb() == line.to_wkb()
    assert selected[3].to_wkb() == line.to_wkb()

    collection = gm.GeometryCollection([circle, point])
    collection_output = collection.to_space(
        gm.Space(crs=4326, model='planar'), authority='EPSG'
    )
    expected_collection = gm.GeometryCollection([line, point_output])
    assert collection_output.to_wkb() == expected_collection.to_wkb()


def test_selected_packed_lines_publish_the_paired_source_circle() -> None:
    circle = _authored_chart_circuit()
    other = gm.LineString([(10.0, 1.0), (11.0, 2.0)], space=circle.space)
    source = gm.GeometryArray([circle, other])

    transformed = source[[1, 0, 0]].to_space(
        gm.Space(crs=4326, model='planar'), authority='EPSG'
    )

    assert transformed.geometry_type == [
        'LineString',
        'MultiLineString',
        'MultiLineString',
    ]
    for row in (1, 2):
        _assert_westward_equator_circuit(transformed[row])


def test_selected_nullable_mixed_lines_publish_the_paired_source_circle() -> None:
    circle = _authored_chart_circuit()
    point = gm.Point(25.0, 4.0, space=circle.space)
    source = gm.GeometryArray([circle, None, point])

    transformed = source[[2, 1, 0, 0]].to_space(
        gm.Space(crs=4326, model='planar'), authority='EPSG'
    )

    assert transformed.is_missing.tolist() == [False, True, False, False]
    assert transformed[1] is None
    assert transformed.to_arrow().type.extension_name == 'geoarrow.wkb'
    np.testing.assert_allclose(
        transformed[0].coords, [[-22.5, -3.6]], rtol=0, atol=1e-12
    )
    for row in (2, 3):
        _assert_westward_equator_circuit(transformed[row])


def test_chart_seam_zm_uses_original_ellipsoid_arclength() -> None:
    wkt = 'LINESTRING ZM (190 0 10 100, 210 40 110 300)'
    target = gm.Space(crs=TARGET_SPHERE_DEGREES, model='planar')
    source = gm.from_wkt(wkt, space=gm.Space(crs=WGS84_SOUTH_WEST_GRADS, model='chart'))
    first, last = source.to_space(target, allow_ballpark=True).parts
    np.testing.assert_allclose(first.coords[0], [-171, 0, 10, 100], rtol=0, atol=1e-12)
    np.testing.assert_allclose(
        last.coords[-1], [171, -36, 110, 300], rtol=0, atol=1e-12
    )

    # Simpson integration of the original WGS84 chart speed for the
    # 18° longitude and 36° latitude changes gives the half-clock fraction.
    fraction = 0.5042341747729651
    for record, bank in ((first.coords[-1], -180), (last.coords[0], 180)):
        np.testing.assert_allclose(
            record,
            [bank, -18, 10 + 100 * fraction, 100 + 200 * fraction],
            rtol=0,
            atol=1e-8,
        )

    planar = gm.from_wkt(wkt, space=gm.Space(crs=WGS84_SOUTH_WEST_GRADS))
    np.testing.assert_allclose(
        planar.to_space(target, allow_ballpark=True).coords,
        [[-171, 0, 10, 100], [-189, -36, 110, 300]],
        rtol=0,
        atol=1e-12,
    )


def test_selected_packed_polygon_transform_pairs_each_source_ring() -> None:
    band = gm.Polygon(
        [
            (0.0, 0.0),
            (100.0, 0.0),
            (200.0, 0.0),
            (300.0, 0.0),
            (400.0, 0.0),
            (400.0, 10.0),
            (300.0, 10.0),
            (200.0, 10.0),
            (100.0, 10.0),
            (0.0, 10.0),
            (0.0, 0.0),
        ],
        holes=[[(10.0, 2.0), (10.0, 5.0), (20.0, 5.0), (20.0, 2.0), (10.0, 2.0)]],
        space=gm.Space(crs=WGS84_SOUTH_WEST_GRADS, model='chart'),
    )
    other = gm.box(
        10.0,
        10.0,
        20.0,
        20.0,
        space=gm.Space(crs=WGS84_SOUTH_WEST_GRADS, model='chart'),
    )
    source = gm.GeometryArray([band, other])
    with pytest.raises(
        gm.GeometryError, match='GeoArrow cannot represent the chart curve model'
    ):
        source.to_arrow()
    target = gm.Space(crs=4326, model='planar')
    expected_band = band.to_space(target, authority='EPSG')
    expected_other = other.to_space(
        gm.Space(crs=4326, model='planar'), authority='EPSG'
    )

    transformed = source[[1, 0, 0]].to_space(
        gm.Space(crs=4326, model='planar'), authority='EPSG'
    )

    assert transformed[0].to_wkb() == expected_other.to_wkb()
    assert transformed[1].to_wkb() == expected_band.to_wkb()
    assert transformed[2].to_wkb() == expected_band.to_wkb()
    assert transformed.to_arrow().type.extension_name == 'geoarrow.polygon'
    for x, y, covered in (
        (-14.0, -3.0, False),
        (-20.0, -3.0, True),
        (-175.0, -3.0, True),
        (175.0, -3.0, True),
        (175.0, 1.0, False),
    ):
        assert gm.covers(transformed[1], gm.Point(x, y, space=target)) is covered
    assert transformed[1].num_coordinates == expected_band.num_coordinates
    assert transformed[2].num_coordinates == expected_band.num_coordinates


@pytest.mark.parametrize(
    ('longitude_factor', 'latitude_factor', 'longitude_half'),
    [
        pytest.param(
            math.tau / 400.0,
            math.tau / 400.0,
            200.0,
            id='uniform-grad',
        ),
        pytest.param(
            math.nextafter(math.tau / 400.0, math.inf),
            math.nextafter(math.tau / 400.0, math.inf),
            200.0,
            id='recognized-factor-above',
        ),
        pytest.param(
            math.tau / math.nextafter(400.0, math.inf),
            math.tau / math.nextafter(400.0, math.inf),
            200.0,
            id='recognized-period-below',
        ),
        pytest.param(
            1.0,
            math.nextafter(math.tau / 400.0, math.inf),
            math.pi,
            id='mixed-radian-grad',
        ),
    ],
)
def test_proj_default_units_preserve_grad_poles_with_mixed_axis_factors(
    longitude_factor: float,
    latitude_factor: float,
    longitude_half: float,
) -> None:
    gm.crs_clear_cache()
    source = (
        'GEOGCRS["conventional angular units",'
        'DATUM["World Geodetic System 1984",'
        'ELLIPSOID["WGS 84",6378137,298.257223563]],'
        'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
        'CS[ellipsoidal,2],'
        'AXIS["Latitude",north,ORDER[1],ANGLEUNIT["probe grad",'
        f'{latitude_factor!r}]],'
        'AXIS["Longitude",east,ORDER[2],ANGLEUNIT["probe longitude",'
        f'{longitude_factor!r}]]]'
    )
    info = gm.CRS(source)
    assert info.axes[0]['unit_conversion_factor'] == latitude_factor
    assert info.axes[1]['unit_conversion_factor'] == longitude_factor
    assert gm.crs_cache_info()['last_transform_engine'] is None
    listed = next(
        candidate
        for candidate in info.operations(4326)
        if any(
            step['method'] is not None and step['method']['code'] == '9619'
            for step in candidate['steps']
        )
    )
    assert listed['definition'] is None

    operation = info.operation(4326, only_best=True)
    assert operation['definition'] is None
    assert operation['source'] == source
    assert operation['target']
    assert any(
        step['definition'] is None
        and step['method'] is not None
        and step['method']['code'] == '9619'
        and len(step['parameters']) == 2
        for step in operation['steps']
    )

    north = gm.crs_transform(source, 4326, 0.0, 100.0, only_best=True)
    south = gm.crs_transform(source, 4326, 0.0, -100.0, only_best=True)
    east_seam = gm.crs_transform(source, 4326, longitude_half, 0.0, only_best=True)
    neighbor = gm.crs_transform(
        source, 4326, 0.0, math.nextafter(100.0, 0.0), only_best=True
    )
    assert north == (0.0, 90.0)
    assert south == (0.0, -90.0)
    assert east_seam == (-180.0, 0.0)
    assert neighbor[1] == 89.99999999999999
    assert gm.crs_cache_info()['last_transform_engine'] == 'proj'

    native_north = gm.crs_transform(4326, source, 0.0, 90.0, only_best=True)
    native_south = gm.crs_transform(4326, source, 0.0, -90.0, only_best=True)
    native_seam = gm.crs_transform(4326, source, 180.0, 0.0, only_best=True)
    assert native_north == (0.0, 100.0)
    assert native_south == (0.0, -100.0)
    assert native_seam == (-longitude_half, 0.0)
    assert gm.crs_cache_info()['last_transform_engine'] == 'proj'


def test_force_over_preserves_execution_not_lossy_pipeline_strings() -> None:
    # At 181° a wrapped replay lands one entire world west of the input.
    east = 6378137.0 * math.radians(181.0)
    assert gm.crs_transform(4326, 3857, 181, 0, force_over=True) == pytest.approx((
        east,
        0,
    ))
    assert gm.crs_transform(3857, 4326, east, 0, force_over=True) == pytest.approx((
        181,
        0,
    ))
    forward = gm.CRS(4326).operation(3857, force_over=True)
    (reverse,) = gm.CRS(3857).operations(4326, force_over=True)
    for info in (forward, reverse):
        assert info['definition'] is None
        assert info['steps'] and all(
            step['definition'] is None for step in info['steps']
        )

    # An authored literal with pipeline-wide +over still works both ways.
    literal = (
        '+proj=pipeline +over +step +proj=unitconvert +xy_in=deg +xy_out=rad '
        '+step +proj=webmerc +ellps=WGS84'
    )
    assert gm.crs_apply(literal, 181, 0) == pytest.approx((east, 0))
    assert gm.crs_apply(literal, east, 0, direction='inverse') == pytest.approx((
        181,
        0,
    ))
    definition = gm.CRS(3857).operation(3395)['definition']
    assert definition is not None
    assert gm.crs_apply(definition, 12345, 67890) == pytest.approx(
        gm.crs_transform(3857, 3395, 12345, 67890)
    )


def test_operation_at_selects_under_execution_options() -> None:
    nad27 = gm.CRS(4267)
    # Multiple local candidates, but no point to select one: PROJ's
    # diagnostic placeholder is not a pipeline definition.
    assert nad27.operation(4326)['definition'] is None
    for point in ((-75.0, 40.0), (-120.0, 35.0)):
        ordinary = nad27.operation(4326, at=point, only_best=False)
        forced = nad27.operation(4326, at=point, only_best=False, force_over=True)
        assert forced['accuracy'] == ordinary['accuracy'] is not None
        assert forced['description'] == ordinary['description']
        assert forced['definition'] is None
        assert forced['steps'] and all(
            step['definition'] is None for step in forced['steps']
        )

    # The bundled offline database lacks the best US datum-shift grid.
    with pytest.raises(gm.TransformError):
        nad27.operation(4326, at=(-75.0, 40.0), only_best=True)


def test_proj_noop_phase_uses_coalesced_original_prime_meridians() -> None:
    gm.crs_clear_cache()
    standard_grad = math.tau / 400.0
    next_pm = math.nextafter(2.0, 0.0)
    next_factor = math.nextafter(standard_grad, math.inf)

    def geographic(name: str, pm: float, factor: float) -> str:
        return (
            f'GEOGCRS["{name}",DATUM["World Geodetic System 1984",'
            'ELLIPSOID["WGS 84",6378137,298.257223563]],'
            f'PRIMEM["Probe PM",{pm!r},ANGLEUNIT["probe grad",{factor!r}]],'
            'CS[ellipsoidal,2],AXIS["Longitude",east,ORDER[1]],'
            'AXIS["Latitude",north,ORDER[2]],'
            'ANGLEUNIT["degree",0.017453292519943295]]'
        )

    source = geographic('Selected PM source', 2.0, standard_grad)
    target = geographic('Selected PM target', next_pm, next_factor)
    source_pm = 2.0 * standard_grad
    target_pm = next_pm * next_factor
    assert source_pm == target_pm

    listed = gm.CRS(source).operations(target)
    assert listed
    assert all(item['definition'] is None for item in listed)
    assert all(item['source'] == source and item['target'] == target for item in listed)

    operation = gm.CRS(source).operation(target, at=(0.0, 0.0), only_best=True)
    assert operation['definition'] is None
    assert gm.CRS(source).operation(target, at=(0.0, 0.0))['definition'] is None
    assert operation['source'] == source
    assert operation['target'] == target
    eastward = gm.crs_transform(source, target, 0.0, 0.0, only_best=True)
    westward = gm.crs_transform(target, source, 0.0, 0.0, only_best=True)
    expected_shift = float.fromhex('0x1.ccccccccccccdp-53')
    assert eastward == (expected_shift, 0.0)
    assert westward == (-expected_shift, 0.0)

    # Explicit definitions and force-over use their original literal operation.
    literal_noop = 'proj=noop ellps=GRS80'
    assert gm.crs_apply(literal_noop, 0.0, 0.0) == (0.0, 0.0)
    assert gm.crs_transform(source, target, 0.0, 0.0, force_over=True) == (0.0, 0.0)
    assert gm.crs_transform(source, target, 0.0, 0.0, only_best=True) == eastward


def test_successful_homogeneous_packed_transform_stays_one_batch_invocation() -> None:
    gm.crs_clear_cache()
    values = gm.points([0.0, 1.0], [0.0, 1.0], space=gm.Space(crs=4326))

    transformed = values.to_space(gm.Space(crs=3857, model='planar'))

    assert transformed.geometry_type == ['Point', 'Point']
    assert gm.crs_cache_info()['transform_invocations'] == 1


@pytest.mark.parametrize(
    ('source_model', 'target_crs', 'target_model'),
    [
        ('chart', 3857, 'planar'),
        ('spherical', 3857, 'planar'),
        ('chart', 'OGC:CRS84', 'chart'),
        ('spherical', 'OGC:CRS84', 'spherical'),
    ],
)
def test_to_space_resolves_the_edge_model_for_its_target_frame(
    source_model: Literal['chart', 'spherical'],
    target_crs: int | str,
    target_model: Literal['planar', 'chart', 'spherical'],
) -> None:
    source_space = gm.Space(crs=4326, model=source_model)
    source = gm.LineString([(10, 20), (11, 21)], space=source_space)

    target_space = gm.Space(crs=target_crs, model=target_model)
    scalar = source.to_space(target_space)
    array = gm.GeometryArray([source, None], space=source_space).to_space(target_space)

    assert scalar.space == target_space
    assert array.space == target_space
    assert gm.equals(scalar, array[0])
    assert array[1] is None


def test_successful_mixed_xyz_and_xy_transform_preserves_known_values_and_engine() -> (
    None
):
    gm.crs_clear_cache()
    values = gm.GeometryArray([
        gm.Point(1.0, 2.0, z=7.0, space=gm.Space(crs=4326)),
        gm.Point(-3.0, 4.0, space=gm.Space(crs=4326)),
    ])

    transformed = values.to_space(gm.Space(crs=3857, model='planar'))

    assert transformed[0].x == pytest.approx(111319.49079327357)
    assert transformed[0].y == pytest.approx(222684.20850554405)
    assert transformed[0].z == pytest.approx(7.0)
    assert transformed[1].x == pytest.approx(-333958.4723798207)
    assert transformed[1].y == pytest.approx(445640.10965602624)
    assert gm.crs_cache_info()['last_transform_engine'] == 'in_core'
