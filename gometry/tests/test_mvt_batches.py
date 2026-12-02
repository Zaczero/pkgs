"""One-shot MVT batches preserve sparse values, IDs, and input order."""

import gometry as gm
import pytest


def test_one_shot_batches_encode_once_with_aligned_sparse_attributes() -> None:
    consumed = []

    def batches():
        consumed.append(1)
        yield gm.Features([gm.Point(1, 1)], properties=[{'a': 2}], ids=[0])
        consumed.append(2)
        yield gm.Features([gm.Point(3, 3)], properties=[{'b': 'two'}], ids=[9])

    payload = gm.to_mvt(
        batches(),
        layer='items',
        frame=gm.TileBounds((0, 0, 4, 4)),
        extent=4,
        buffer=0,
    )
    decoded = gm.from_mvt(payload, layer='items').features
    assert consumed == [1, 2]
    assert decoded.ids == (0, 9)
    assert decoded[0].properties == {'a': 2}
    assert decoded[1].properties == {'b': 'two'}


def test_prepared_batches_keep_null_and_sparse_properties_through_edits() -> None:
    batches = iter([
        gm.Features(
            [gm.Point(1, 1), gm.Point(2, 1)], properties=[None, {'a': 5}], ids=[0, 1]
        ),
        gm.Features([gm.Point(3, 1)], properties=[{'b': 'x'}], ids=[2]),
    ])
    frame = gm.TileBounds((0, 0, 4, 4))
    features = gm.mvt_prepare(batches, frame=frame, extent=4, buffer=0).features
    assert features.properties[:] == (None, {'a': 5}, {'b': 'x'})
    assert features[1:].column('a')[:] == (5, None)
    edited = features.with_columns({'rank': [8, 9, 10]})
    assert edited.properties[:] == (
        {'rank': 8},
        {'a': 5, 'rank': 9},
        {'b': 'x', 'rank': 10},
    )
    assert edited.materialize().properties == edited.properties


def test_source_batches_preserve_order_and_validate_each_batch() -> None:
    batches = [
        gm.Features([gm.Point(1, 1)], properties=[{'a': 5}], ids=[0]),
        gm.Features([gm.Point(2, 1)], properties=[{'b': 7}], ids=[2]),
    ]
    source = gm.MVTSource(iter(batches), target_space=gm.Space(), extent=4, buffer=0)
    frame = gm.TileBounds((0, 0, 4, 4))
    features = gm.mvt_prepare(source, frame=frame).features
    assert features.ids == (0, 2)
    assert features.properties[:] == ({'a': 5}, {'b': 7})
    with pytest.raises(TypeError):
        gm.MVTSource(iter([batches[0], object()]), target_space=gm.Space())


@pytest.mark.parametrize('prepare', [False, True], ids=['source', 'one-shot'])
@pytest.mark.parametrize('invalid', ['geometry', 'id'])
def test_late_batch_failure_names_global_row(prepare: bool, invalid: str) -> None:
    first = gm.Features([None, gm.Point(99, 99), gm.from_wkt('POINT EMPTY')])
    bad = (
        gm.Features([gm.GeometryCollection([gm.Point(1, 1)])])
        if invalid == 'geometry'
        else gm.Features([gm.Point(1, 1)], ids=['text'])
    )
    batches = iter([first, bad])
    error = gm.GeometryTypeError if invalid == 'geometry' else TypeError
    if prepare:
        with pytest.raises(error, match=r'feature 3\b'):
            gm.mvt_prepare(batches, frame=gm.TileBounds((0, 0, 4, 4)))
    else:
        with pytest.raises(error, match=r'feature 3\b'):
            gm.MVTSource(batches, target_space=gm.Space())


def test_late_batch_collapse_keeps_global_row_context() -> None:
    batches = iter([
        gm.Features([None, gm.Point(99, 99), gm.from_wkt('POINT EMPTY')]),
        gm.Features([gm.LineString([(1.1, 15), (1.4, 15)])]),
    ])
    with pytest.raises(gm.GeometryError, match=r'feature 3\b.*collapsed'):
        gm.mvt_prepare(
            batches,
            frame=gm.TileBounds((0, 0, 16, 16)),
            extent=16,
            buffer=0,
            on_collapse='raise',
        )


def test_original_source_batches_in_different_spaces_keep_global_row_identity() -> None:
    batches = [
        gm.Features(
            [
                gm.Point(-10000, 10000, space=gm.Space(crs=3857)),
                gm.Point(100, -100, space=gm.Space(crs=3857)),
            ],
            properties=[{'name': 'outside'}, {'name': 'projected'}],
            ids=[3, 4],
        ),
        gm.Features(
            gm.GeometryArray([
                None,
                gm.Point(1, -1, space=gm.Space(crs=4326, model='chart')),
            ]),
            properties=[{'name': 'missing'}, {'name': 'geographic'}],
            ids=[5, 6],
        ),
    ]
    source = gm.MVTSource(iter(batches), buffer=0)
    layer = gm.mvt_prepare(source, tile=gm.Tile(x=1, y=1, zoom=1))
    assert layer.features.ids == (4, 6)
    assert layer.features.column('name')[:] == ('projected', 'geographic')
