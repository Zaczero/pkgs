"""Output roles are independent of property names and retained input fields."""

import inspect
import io
import json

import gometry as gm
import pytest

from tests._support import read_parquet_buffer


def _parcels() -> gm.Features:
    rows = gm.Features.from_rows([
        gm.Feature(gm.Point(2, 3), id=91, properties={'id': 'A7', 'geometry': 'marker'})
    ])
    return rows.with_columns({'centroid': gm.points([7], [8])})


def _check_parcels(rows: gm.Features) -> None:
    assert rows.ids == (91,)
    assert rows.geometries.to_wkt() == ['POINT (2 3)']
    assert rows.column('id')[:] == ('A7',)
    assert rows.column('geometry')[:] == ('marker',)
    assert rows.column('centroid')[0].to_wkt() == 'POINT (7 8)'


def test_geopandas_output_options() -> None:
    """The module combines two option sets, not one shared method signature."""

    def options(function):
        return tuple(
            p.replace(annotation=inspect.Parameter.empty)
            for p in list(inspect.signature(function).parameters.values())[1:]
        )

    index, name, geometry, id_column = options(gm.to_geopandas)
    assert options(gm.GeometryArray.to_geopandas) == (index, name)
    assert options(gm.Features.to_geopandas) == (index, geometry, id_column)


@pytest.mark.parametrize(
    ('geometry', 'id_column'), [('shape', 'fid'), ('', 'fid'), ('shape', '')]
)
def test_geopandas_output_roles(geometry: str, id_column: str) -> None:
    pytest.importorskip('geopandas')
    rows = _parcels()
    frame = rows.to_geopandas(geometry=geometry, id_column=id_column, index=['parcel'])
    assert frame.active_geometry_name == geometry
    assert frame.attrs['gometry:feature_id'] == id_column
    assert frame.loc['parcel', id_column] == 91
    _check_parcels(gm.from_geopandas(frame))
    swapped = gm.to_geopandas(
        gm.from_geopandas(frame), geometry=id_column, id_column=geometry
    )
    assert swapped.active_geometry_name == id_column
    _check_parcels(gm.from_geopandas(swapped))
    with pytest.raises(gm.GeometryError, match='conflicts'):
        rows.to_geopandas()
    with pytest.raises(TypeError, match='require Features'):
        gm.to_geopandas(rows.geometries, geometry='shape')
    assert gm.to_geopandas(rows.geometries, name='shape').name == 'shape'


@pytest.mark.parametrize('encoding', ['wkb', 'geoarrow', 'geometry'])
def test_geoparquet_swapped_roles_keep_source_fields(encoding: str) -> None:
    pa = pytest.importorskip('pyarrow')
    pq = pytest.importorskip('pyarrow.parquet')
    source = (
        _parcels()
        .to_arrow(geometry='shape', id_column='fid')
        .select(['id', 'centroid', 'shape', 'geometry', 'fid'])
    )
    schema = pa.schema(
        [
            f.with_nullable(False).with_metadata({'origin': f.name})
            for f in source.schema
        ],
        metadata=source.schema.metadata,
    )
    rows = gm.from_arrow(
        pa.Table.from_arrays(source.columns, schema=schema), geometry='shape'
    )
    stream = io.BytesIO()
    rows.to_geoparquet(stream, geometry='fid', id_column='shape', encoding=encoding)
    stream.seek(0)
    saved = pq.read_schema(stream)
    assert saved.names[:5] == ['id', 'centroid', 'fid', 'geometry', 'shape']
    for i, original in enumerate(schema):
        assert saved.field(i).metadata[b'origin'] == original.name.encode()
        assert not saved.field(i).nullable
    assert saved.metadata[b'gometry:feature_id'] == b'shape'
    assert json.loads(saved.metadata[b'geo'])['primary_column'] == 'fid'
    stream.seek(0)
    _check_parcels(gm.from_geoparquet(stream))
    assert rows.to_arrow().column_names == source.column_names


@pytest.mark.parametrize('count', [0, 1])
def test_wkb_covering_matches_required_geometry(count: int) -> None:
    pa = pytest.importorskip('pyarrow')
    pytest.importorskip('pyarrow.parquet')
    field = pa.field(
        'shape',
        pa.binary(),
        nullable=False,
        metadata={
            b'ARROW:extension:name': b'geoarrow.wkb',
            b'ARROW:extension:metadata': b'{}',
            b'origin': b'raw',
        },
    )
    data = pa.array([gm.Point().to_wkb()] * count, type=pa.binary())
    rows = gm.from_arrow(pa.Table.from_arrays([data], schema=pa.schema([field])))
    stream = io.BytesIO()
    rows.to_geoparquet(stream, geometry='')
    stream.seek(0)
    table = read_parquet_buffer(stream)
    assert table.schema.field('').type == pa.binary()
    assert table.schema.field('').metadata == {b'origin': b'raw'}
    assert not table.schema.field('').nullable
    assert not table.schema.field('bbox').nullable
    assert table.column('bbox').null_count == 0
    stream.seek(0)
    assert gm.from_geoparquet(stream).geometries.to_wkt() == ['POINT EMPTY'] * count


@pytest.mark.parametrize(('name', 'table'), [('shape', True), ('', False)])
def test_geoparquet_geometry_attribute(name: str, table: bool) -> None:
    pa = pytest.importorskip('pyarrow')
    pq = pytest.importorskip('pyarrow.parquet')
    colors = {'geometry': ['red']}
    attributes = pa.table(colors) if table else colors
    point = gm.Point(2, 3)
    for values in (point, gm.GeometryArray([point])):
        stream = io.BytesIO()
        with pytest.raises(gm.GeometryError, match='geometry column'):
            values.to_geoparquet(stream, attributes=attributes, geometry=None)
        with pytest.raises(TypeError, match='id_column'):
            values.to_geoparquet(stream, geometry=name, id_column='fid')
        assert stream.getvalue() == b''
        values.to_geoparquet(stream, attributes=attributes, geometry=name)
        stream.seek(0)
        assert (
            json.loads(pq.read_schema(stream).metadata[b'geo'])['primary_column']
            == name
        )
        stream.seek(0)
        rows = gm.from_geoparquet(stream)
        assert rows.geometries.to_wkt() == ['POINT (2 3)']
        assert rows.column('geometry')[:] == ('red',)


@pytest.mark.parametrize('keep_id', [False, True])
def test_geoparquet_projected_attributes_are_properties(keep_id: bool) -> None:
    pa = pytest.importorskip('pyarrow')
    pq = pytest.importorskip('pyarrow.parquet')
    points = gm.points([2], [3])
    source = gm.Features.from_columns(
        points, columns={'label': ['A']}, ids=[17]
    ).to_arrow()
    projected = source.select(['label', 'id'] if keep_id else ['label'])
    attributes = projected.set_column(
        0,
        pa.field('label', pa.string(), nullable=False, metadata={'origin': 'parcel'}),
        pa.array(['A']),
    ).replace_schema_metadata(projected.schema.metadata | {b'owner': b'city'})
    stream = io.BytesIO()
    values = points if keep_id else gm.Point(2, 3)
    values.to_geoparquet(stream, attributes=attributes)
    stream.seek(0)
    saved = pq.read_schema(stream)
    assert b'gometry:feature_id' not in saved.metadata
    assert saved.metadata[b'owner'] == b'city'
    assert saved.field('label').equals(
        attributes.schema.field('label'), check_metadata=True
    )
    stream.seek(0)
    rows = gm.from_geoparquet(stream)
    assert rows.ids == (None,)
    assert rows.column('label')[:] == ('A',)
    if keep_id:
        assert rows.column('id')[:] == (17,)


def test_geoparquet_regenerates_stored_arrow_schema() -> None:
    pa = pytest.importorskip('pyarrow')
    attributes = pa.table({'label': ['A']}).replace_schema_metadata({
        b'ARROW:schema': b'stale'
    })
    stream = io.BytesIO()
    gm.Point(2, 3).to_geoparquet(stream, attributes=attributes)
    stream.seek(0)
    assert gm.from_geoparquet(stream).column('label')[:] == ('A',)


def test_geoparquet_duplicate_attributes_fail_before_write() -> None:
    pa = pytest.importorskip('pyarrow')
    attributes = pa.Table.from_arrays([[1], [2]], names=['a', 'a'])
    stream = io.BytesIO()
    with pytest.raises(gm.GeometryError, match='unique'):
        gm.Point(2, 3).to_geoparquet(stream, attributes=attributes)
    assert stream.getvalue() == b''


def test_geoparquet_roles_and_writer_options() -> None:
    pytest.importorskip('pyarrow')
    rows = _parcels()
    stream = io.BytesIO()
    for values in (rows.geometries[0], rows.geometries, rows.select_columns([])):
        with pytest.raises(gm.GeometryError, match='store_schema'):
            values.to_geoparquet(stream, store_schema=False)
    with pytest.raises(gm.GeometryError, match='spark'):
        rows.to_geoparquet(
            stream, geometry='site shape', id_column='fid', flavor='spark'
        )
    for geometry, role in [('centroid', 'fid'), ('shape', 'shape'), ('shape', 'id')]:
        with pytest.raises(gm.GeometryError, match='conflicts'):
            rows.to_geoparquet(stream, geometry=geometry, id_column=role)
    with pytest.raises(gm.GeometryError, match='no ID column'):
        rows.with_ids(None).to_geoparquet(stream, geometry='shape', id_column='fid')
    with pytest.raises(TypeError, match='id_column'):
        rows.to_geoparquet(stream, geometry='shape', id_column=0)
    assert stream.getvalue() == b''
    rows.to_geoparquet(stream, geometry='shape', id_column='', flavor='spark')
    stream.seek(0)
    _check_parcels(gm.from_geoparquet(stream))
