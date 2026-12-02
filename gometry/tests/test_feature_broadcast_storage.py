"""Broadcast side data stays compact while following the feature row protocol."""

import pickle
import sys

import gometry as gm
import numpy as np
import pytest


def test_omitted_columns_do_not_retain_per_row_storage() -> None:
    small = gm.points(np.arange(4, dtype=float), 0)
    large = gm.points(np.arange(4_096, dtype=float), 0)
    for properties in (None, {}, {'name': 'road'}):
        few = gm.Features(small, properties)
        many = gm.Features(large, properties)
        assert sys.getsizeof(many) - sys.getsizeof(few) == (
            large.__sizeof__() - small.__sizeof__()
        )
        for selected in (many[1:-1], many[::-2], many[[8, 1, 8]]):
            assert sys.getsizeof(selected.ids) == sys.getsizeof(few.ids)
            assert selected.properties[0] == properties
            assert selected[0].id is None
            assert tuple(selected.ids[-2:]) == (None, None)


def test_broadcast_nulls_and_empty_mappings_remain_distinct() -> None:
    geometries = gm.GeometryArray([gm.Point(1, 1), None, gm.Point(3, 3)])
    absent = gm.Features(geometries)
    expected_ids = (None, None, None)
    assert absent.ids == expected_ids
    assert expected_ids == absent.ids
    assert absent.ids != (None, 0, None)
    assert absent.ids[np.int64(-1)] is None
    with pytest.raises(IndexError):
        _ = absent.ids[-4]
    with pytest.raises(TypeError, match='strings, numbers, or None'):
        gm.Features(geometries, ids=[None, False, None])
    with pytest.raises(gm.GeometryError, match='ids length'):
        gm.Features(geometries, ids=iter((None, None)))

    empty = gm.Features(geometries, {})
    assert absent != empty
    for rows, value in ((absent, None), (empty, {})):
        selected = rows[[2, 0, 2]][np.array([True, False, True])]
        assert list(selected.geometries) == [geometries[2], geometries[2]]
        assert list(selected.ids) == [None, None]
        for collection in (
            selected,
            selected.materialize(),
            pickle.loads(pickle.dumps(selected)),
        ):
            assert [row.properties for row in collection] == [value, value]
            assert list(collection.ids) == [None, None]
        assert [
            row['properties'] for row in selected.__geo_interface__['features']
        ] == [value, value]
        assert list(rows[:0]) == []


def test_broadcast_mapping_is_snapshotted_and_joins_typed_columns() -> None:
    values = {'rank': 1, 'names': ['road']}
    features = gm.Features(gm.points([0, 1, 2], 0), values)
    values['names'].append('changed')
    dense = features.with_columns({'rank': np.array([4, 5, 6], dtype=np.int16)})
    selected = dense[[2, 0, 2]].select_columns(['names', 'rank']).materialize()
    assert selected.column('rank')[:] == (6, 4, 6)
    assert [row.properties for row in selected] == [
        {'names': ('road',), 'rank': 6},
        {'names': ('road',), 'rank': 4},
        {'names': ('road',), 'rank': 6},
    ]
    projected = features.select_columns(['names'])[::-1].materialize()
    assert projected.properties[0] == {'names': ('road',)}
    empty = features[:0]
    with pytest.raises(KeyError):
        empty.column('names')


def test_explicit_null_id_role_survives_selection_and_pickle() -> None:
    pytest.importorskip('pyarrow')
    geometries = gm.points([0, 1, 2], 0)
    absent = gm.Features(geometries, ids=None)
    explicit = gm.Features(geometries, ids=iter((None, None, None)))
    assert absent == explicit
    assert absent.to_arrow().column_names == ['geometry']
    selected = explicit[[2, 0, 2]].with_columns({
        'area': np.array([1, 2, 3], dtype=np.int16)
    })
    restored = pickle.loads(pickle.dumps(selected.materialize()))
    exported = restored.to_arrow()
    assert exported.column_names == ['geometry', 'area', 'id']
    assert exported['id'].to_pylist() == [None, None, None]
    assert exported['area'].to_pylist() == [1, 2, 3]
    assert exported.schema.metadata[b'gometry:feature_id'] == b'id'
