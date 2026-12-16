"""Arrow field metadata belongs to the imported role, not the output spelling."""

import io
import json
import pickle

import gometry as gm
import pytest


def _import(*, id_column: str | None) -> gm.Features:
    pa = pytest.importorskip('pyarrow')
    points = gm.points([2], [3])
    source = (
        gm.Features
        .from_columns(points, columns={'id': [7], 'center': points})
        .to_arrow(geometry='shape')
        .select(['id', 'center', 'shape'])
    )
    schema = pa.schema([
        f.with_nullable(False).with_metadata({'origin': f.name}) for f in source.schema
    ])
    return gm.from_arrow(
        pa.Table.from_arrays(source.columns, schema=schema),
        geometry='shape',
        id_column=id_column,
    )


@pytest.mark.parametrize('parquet', [False, True])
@pytest.mark.parametrize('import_id', [False, True])
def test_reusing_imported_role_names(parquet: bool, import_id: bool) -> None:
    rows = _import(id_column='id' if import_id else None).with_ids([91])
    if import_id:
        swapped = rows.to_arrow(geometry='id', id_column='shape').schema
        assert swapped.field('shape').metadata[b'origin'] == b'id'
        assert swapped.field('id').metadata[b'origin'] == b'shape'
        rows = rows.with_columns({'id': [11]})
    rows = rows.with_columns({'shape': ['label']})
    selected = pickle.loads(pickle.dumps(rows[:]))
    if parquet:
        pq = pytest.importorskip('pyarrow.parquet')
        stream = io.BytesIO()
        selected.to_geoparquet(stream, geometry='geom', id_column='fid')
        stream.seek(0)
        schema = pq.read_schema(stream)
    else:
        schema = selected.to_arrow(geometry='geom', id_column='fid').schema
    retained, added = ('fid', 'id') if import_id else ('id', 'fid')
    assert schema.names[:3] == [retained, 'center', 'geom']
    for name, origin in [(retained, b'id'), ('center', b'center'), ('geom', b'shape')]:
        field = schema.field(name)
        assert field.metadata[b'origin'] == origin
        assert not field.nullable
    for name in (added, 'shape'):
        field = schema.field(name)
        assert not field.metadata
        assert field.nullable


def test_removed_id_does_not_supply_metadata_to_new_fields() -> None:
    rows = _import(id_column='id').with_ids(None).with_columns({'id': [11]})
    schema = rows.with_ids([91]).to_arrow(id_column='fid').schema
    assert not schema.field('id').metadata
    assert not schema.field('fid').metadata


def test_geometry_property_does_not_inherit_primary_column_metadata() -> None:
    pa = pytest.importorskip('pyarrow')
    point = gm.points([2], [3])
    geo = {
        'version': '1.1.0',
        'primary_column': 'shape',
        'columns': {
            'shape': {
                'encoding': 'point',
                'geometry_types': ['Point'],
                'origin': 'parcel',
            }
        },
    }
    table = pa.table({'shape': point.to_arrow()}).replace_schema_metadata({
        b'geo': json.dumps(geo).encode()
    })
    rows = gm.from_arrow(table).with_columns({'shape': gm.points([4], [5])})
    schema = rows.to_arrow(geometry='geom').schema
    columns = json.loads(schema.metadata[b'geo'])['columns']
    assert columns['geom']['origin'] == 'parcel'
    assert 'origin' not in columns['shape']
