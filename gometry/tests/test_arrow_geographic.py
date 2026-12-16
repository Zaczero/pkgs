"""Coordinate serialization and explicitly converted geographic drawings."""

from __future__ import annotations

import json
import math
from typing import TYPE_CHECKING, Any, Literal

import gometry as gm
import numpy as np
import pytest
from gometry._arrow import _extension_type_from_storage

from tests._support import _capsule_only_from_pyarrow, _StreamOnly, arrow_geometries

if TYPE_CHECKING:
    from pathlib import Path

pa = pytest.importorskip('pyarrow', reason='typed Arrow interchange requires pyarrow')
pq = pytest.importorskip('pyarrow.parquet', reason='GeoParquet requires pyarrow')


def _foreign_column(
    source: gm.GeometryArray[gm.Geometry | None],
    encoding: Literal['auto', 'wkb'],
    *,
    epoch: float | None = None,
) -> Any:
    """Attach a geographic CRS without changing the declared planar edge model."""
    raw: Any = source.to_arrow(encoding=encoding)
    extension = _extension_type_from_storage(
        pa, raw.type.extension_name, raw.storage.type, 'EPSG:4326', epoch
    )
    return pa.ExtensionArray.from_storage(extension, raw.storage)


def _import(column: Any, frontend: str) -> gm.GeometryArray[gm.Geometry | None]:
    if frontend == 'cdata':
        column = _capsule_only_from_pyarrow(column)
    elif frontend == 'stream':
        column = _StreamOnly(pa.table({'geometry': column}))
    return arrow_geometries(column)


def _export(
    values: gm.Geometry | gm.GeometryArray[gm.Geometry | None], frontend: str
) -> Any:
    if frontend == 'cdata':
        return pa.array(values)
    if frontend == 'stream':
        return pa.chunked_array(_StreamOnly(values))
    return values.to_arrow(encoding='wkb' if frontend == 'wkb' else 'auto')


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_plain_wkb_column_uses_the_requested_model_and_ring_interiors(
    model: str,
) -> None:
    space = gm.Space(crs=4326, model=model)
    ring = gm.from_wkt('POLYGON ((170 10,-170 10,-170 20,170 20,170 10))')
    line = gm.from_wkt('LINESTRING ZM (170 0 1 4,-170 0 2 3)')
    source = [ring.to_wkb(), ring.reverse().to_wkb(), line.to_wkb()]
    data = pa.chunked_array([[None, source[0]], source[1:]])
    for interior in (None, 'left', 'smaller'):
        column = arrow_geometries(data, space=space, interior=interior)
        assert column[0] is None
        probe = gm.Point(179, 15, space=space)
        assert gm.contains(column[1], probe)
        assert gm.contains(column[2], probe) == (interior == 'smaller')
        assert gm.equals_identical(column[3], gm.from_wkb(source[2], space=space))
        assert gm.intersects(column[3], gm.Point(180, 0, space=space))
        assert not gm.intersects(column[3], gm.Point(0, 0, space=space))


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_smaller_region_errors_precede_later_wire_errors(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    ring = 'POLYGON ((0 0,20 20,0 20,20 0,0 0))'
    raw = gm.from_wkt(ring).to_wkb()
    column = pa.chunked_array([[None, raw], [b'bad']])
    for read in (
        lambda: gm.from_wkt([None, ring, 'bad'], space=space, convention='smaller'),
        lambda: gm.from_wkb(column, space=space, convention='smaller'),
        lambda: gm.from_arrow(column, space=space, interior='smaller'),
        lambda: gm.from_arrow(_StreamOnly(column), space=space, interior='smaller'),
    ):
        with pytest.raises(
            gm.InvalidGeometryError, match='valid geographic ring'
        ) as exc:
            read()
        assert exc.value.row == 1


def test_spherical_wkb_extension_admits_directed_polygon_regions() -> None:
    source = gm.GeometryArray([
        gm.Polygon([(0.0, 0.0), (2.0, 0.0), (1.0, 2.0), (0.0, 0.0)])
    ])
    raw = source.to_arrow(encoding='wkb')
    extension = _extension_type_from_storage(
        pa,
        raw.type.extension_name,
        raw.storage.type,
        'EPSG:4326',
        None,
        model='spherical',
    )
    column = pa.ExtensionArray.from_storage(extension, raw.storage)

    restored = gm.from_arrow(column)
    expected = gm.from_wkb(
        raw.storage[0].as_py(),
        space=gm.Space(crs=4326, model='spherical'),
    )
    assert restored.space.model == 'spherical'
    assert gm.equals_identical(restored[0], expected)


@pytest.mark.parametrize('encoding', ['auto', 'wkb'])
@pytest.mark.parametrize('frontend', ['pyarrow', 'cdata', 'stream'])
def test_foreign_geographic_crs_preserves_planar_long_edges(
    encoding: Literal['auto', 'wkb'], frontend: str
) -> None:
    source = gm.GeometryArray([
        gm.LineString([(170, 0), (-170, 0)], z=[7, 19], m=[23, 47]),
        None,
    ])
    result = _import(_foreign_column(source, encoding, epoch=2020.5), frontend)
    assert result.is_missing.tolist() == [False, True]
    assert result.crs == gm.CRS(4326)
    assert result.epoch == 2020.5
    assert result.space.model == 'planar'
    line = result[0]
    assert line is not None
    assert gm.intersects(line, gm.Point(0, 0, space=gm.Space(crs=4326, epoch=2020.5)))
    assert not gm.intersects(
        line, gm.Point(180, 0, space=gm.Space(crs=4326, epoch=2020.5))
    )
    coordinates = list(line.coords.select('XYZM'))
    assert coordinates == [(170, 0, 7, 23), (-170, 0, 19, 47)]
    # The raw codec continues to publish the foreign coordinates literally.
    original = source[0]
    assert original is not None
    assert (
        gm.from_wkb(original.to_wkb()).coords.to_nested() == original.coords.to_nested()
    )


@pytest.mark.parametrize('encoding', ['auto', 'wkb'])
@pytest.mark.parametrize('frontend', ['pyarrow', 'cdata', 'stream'])
def test_adjacent_binary64_heights_import_without_resampling(
    encoding: Literal['auto', 'wkb'], frontend: str
) -> None:
    low = 0.1
    high = math.nextafter(low, math.inf)
    source = gm.GeometryArray([gm.LineString([(170, low), (-170, high)])])
    result = _import(_foreign_column(source, encoding), frontend)[0]
    assert result is not None
    coordinates = result.coords.to_nested()
    assert coordinates[0] == (170, low)
    assert coordinates[-1] == (-170, high)
    assert len(coordinates) == 2
    assert np.isfinite(np.asarray(coordinates)).all()
    assert gm.intersects(
        result, gm.LineString([(0, 0), (0, 1)], space=gm.Space(crs=4326))
    )
    assert not gm.intersects(
        result, gm.LineString([(180, 0), (180, 1)], space=gm.Space(crs=4326))
    )


def test_planar_geographic_export_preserves_coordinate_aliases() -> None:
    source = gm.LineString([(530, 2), (190, 4)], z=[7, 19], space=gm.Space(crs=4326))
    result = arrow_geometries(source.to_arrow())[0]
    assert result is not None
    assert result.space.model == 'planar'
    assert list(result.coords.select('XYZ')) == [(530, 2, 7), (190, 4, 19)]
    assert source.coords.to_nested() == [(530, 2, 7), (190, 4, 19)]


@pytest.mark.parametrize(
    ('wkt', 'inside', 'outside'),
    [
        pytest.param('LINESTRING (170 75, -170 75)', (180, 75), (0, 75), id='seam'),
        pytest.param(
            'POLYGON ((-135 80, -45 80, 45 80, 135 80, -135 80))',
            (0, 89),
            (0, 0),
            id='pole',
        ),
    ],
)
def test_explicit_planar_drawing_is_readable_by_shapely(
    wkt: str, inside: tuple[int, int], outside: tuple[int, int]
) -> None:
    shapely = pytest.importorskip('shapely', reason='independent WKB reader')
    source = gm.from_wkt(wkt, space=gm.Space(crs=4326, model='chart'))
    planar = source.to_space(gm.Space(crs=4326, model='planar'))
    column: Any = planar.to_arrow(encoding='wkb')
    drawing = shapely.from_wkb(column.storage[0].as_py())
    assert drawing.intersects(shapely.Point(inside))
    assert not drawing.intersects(shapely.Point(outside))


@pytest.mark.parametrize('frontend', ['pyarrow', 'cdata', 'stream', 'wkb'])
def test_adjacent_binary64_heights_export_as_a_finite_seam_drawing(
    frontend: str,
) -> None:
    low = 0.1
    high = math.nextafter(low, math.inf)
    source = gm.LineString(
        [(170, low), (-170, high)], space=gm.Space(crs=4326, model='chart')
    )
    planar = source.to_space(gm.Space(crs=4326, model='planar'))
    result = arrow_geometries(_export(gm.GeometryArray([planar]), frontend))[0]
    assert result is not None
    coordinates = list(result.coords)
    assert (170, low) in coordinates
    assert (-170, high) in coordinates
    assert len(coordinates) > 2
    assert np.isfinite(np.asarray(coordinates)).all()
    drawing = gm.from_wkb(result.to_wkb())
    assert gm.intersects(drawing, gm.LineString([(180, 0), (180, 1)]))
    assert not gm.intersects(drawing, gm.LineString([(0, 0), (0, 1)]))


def test_literal_long_edge_import_requires_no_generated_drawing() -> None:
    source = gm.GeometryArray([gm.LineString([(0, 1), (360_000_000_000, 2)])])
    column = _foreign_column(source, 'wkb')
    result = arrow_geometries(column)
    assert result.space.model == 'planar'
    line = result[0]
    assert line is not None
    assert list(line.coords) == [(0, 1), (360_000_000_000, 2)]


@pytest.mark.parametrize('frontend', ['pyarrow', 'cdata', 'stream', 'wkb'])
def test_outgoing_seam_drawing_uses_source_arclength_ordinates(frontend: str) -> None:
    line = gm.LineString(
        [(170, 70), (-170, 80)],
        z=[0, 1000],
        m=[0, 1000],
        space=gm.Space(crs=4326, model='chart'),
    )
    values = gm.GeometryArray([
        line,
        None,
        gm.LineString([(1, 2), (3, 4)], space=gm.Space(crs=4326, model='chart')),
    ])
    source_wkb = line.to_wkb()
    original_last = values[2]
    assert original_last is not None
    last_source_wkb = original_last.to_wkb()
    planar = values.to_space(gm.Space(crs=4326, model='planar'))
    restored = arrow_geometries(_export(planar, frontend))
    assert restored.is_missing.tolist() == [False, True, False]
    first = restored[0]
    assert first is not None
    drawing = gm.from_wkb(first.to_wkb())
    assert gm.intersects(drawing, gm.Point(180, 75))
    assert not gm.intersects(drawing, gm.Point(0, 75))
    coordinates = np.asarray(list(drawing.coords.select('XYZM')))
    seam = coordinates[np.abs(coordinates[:, 0]) == 180]
    np.testing.assert_allclose(seam[:, 2:], 516.9666283425563)
    assert (170, 70, 0, 0) in list(drawing.coords.select('XYZM'))
    assert (-170, 80, 1000, 1000) in list(drawing.coords.select('XYZM'))
    assert line.to_wkb() == source_wkb
    assert original_last.to_wkb() == last_source_wkb
    last = restored[2]
    published_last = planar[2]
    assert last is not None
    assert published_last is not None
    assert last.to_wkb() == published_last.to_wkb()


@pytest.mark.parametrize('axes', ['Z', 'M', 'ZM'])
@pytest.mark.parametrize('frontend', ['pyarrow', 'cdata', 'stream', 'wkb'])
def test_polar_drawing_drops_axes_without_eligible_closure_fields(
    axes: str, frontend: str
) -> None:
    extra = ' 17 29' if axes == 'ZM' else ' 17'
    ring = ', '.join(f'{x} 80{extra}' for x in (-135, -45, 45, 135, -135))
    source = gm.from_wkt(
        f'POLYGON {axes} (({ring}))', space=gm.Space(crs=4326, model='chart')
    )
    source_wkb = source.to_wkb()
    planar = source.to_space(gm.Space(crs=4326, model='planar'))
    # Boundary records do not supply an areal field at the artificial pole cut.
    assert planar.coordinate_axes == 'XY'
    result = arrow_geometries(_export(planar, frontend))[0]
    assert result is not None
    assert result.space == planar.space
    assert result.to_wkb() == planar.to_wkb()
    drawing = gm.from_wkb(result.to_wkb())
    assert gm.intersects(drawing, gm.Point(0, 89))
    assert not gm.intersects(drawing, gm.Point(0, 0))
    assert source.to_wkb() == source_wkb
    if 'Z' in axes:
        np.testing.assert_array_equal(source.coords.z, 17)
    if 'M' in axes:
        np.testing.assert_array_equal(source.coords.m, 29 if axes == 'ZM' else 17)


@pytest.mark.parametrize('encoding', ['wkb', 'geoarrow', 'geometry'])
def test_parquet_metadata_covering_and_rows_follow_published_drawing(
    tmp_path: Path, encoding: Literal['wkb', 'geoarrow', 'geometry']
) -> None:
    path = tmp_path / 'seam.parquet'
    source = gm.GeometryArray([
        gm.LineString([(170, 0), (-170, 0)], space=gm.Space(crs=4326, model='chart')),
        None,
        gm.MultiLineString(
            [[(1, 2), (3, 4)], [(5, 6), (7, 8)]],
            space=gm.Space(crs=4326, model='chart'),
        ),
    ])
    planar = source.to_space(gm.Space(crs=4326, model='planar'))
    planar.to_geoparquet(
        path, encoding=encoding, attributes={'id': [31, 47, 59]}, row_group_size=1
    )
    metadata = json.loads(pq.read_schema(path).metadata[b'geo'])
    features = gm.from_geoparquet(path, row_groups=[2, 0, 2, 1])
    restored = features.geometries
    assert restored.space.model == 'planar'
    assert metadata['columns']['geometry']['geometry_types'] == sorted({
        row.geometry_type for row in restored if row is not None
    })
    assert restored.is_missing.tolist() == [False, False, False, True]
    assert list(features.column('id')) == [59, 31, 59, 47]
    cut = restored[1]
    assert cut is not None
    drawing = gm.from_wkb(cut.to_wkb())
    assert gm.intersects(drawing, gm.Point(180, 0))
    assert not gm.intersects(drawing, gm.Point(0, 0))
    selected = gm.from_geoparquet(path, bbox=(179, -1, 180, 1))
    assert len(selected) == 1
    assert list(selected.column('id')) == [31]


def test_plain_native_parquet_admits_literal_long_edges(tmp_path: Path) -> None:
    path = tmp_path / 'foreign.parquet'
    literal = gm.GeometryArray([gm.LineString([(170, 0), (-170, 0)]), None])
    column = _foreign_column(literal, 'wkb')
    pq.write_table(pa.table({'geometry': column, 'id': [31, 47]}), path)
    features = gm.from_geoparquet(path)
    result = features.geometries
    assert result.is_missing.tolist() == [False, True]
    line = result[0]
    assert line is not None
    assert gm.intersects(line, gm.Point(0, 0, space=gm.Space(crs=4326)))
    assert not gm.intersects(line, gm.Point(180, 0, space=gm.Space(crs=4326)))
    assert list(features.column('id')) == [31, 47]
