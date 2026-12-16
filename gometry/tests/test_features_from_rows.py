"""Keep complete feature rows distinct from geometry column inputs."""

from collections.abc import Iterator

import gometry as gm
import pytest


def test_from_rows_keeps_native_geometry_and_immutable_side_data() -> None:
    space = gm.Space(crs=3857, epoch=2020.25)
    point = gm.Point(1, 2, m=3, space=space)
    located = gm.Feature(
        point, properties={'payload': [b'data'], 'tags': [{'n': 1}]}, id=0
    )
    unlocated = gm.Feature(None, properties={}, id='unlocated')
    rows = [gm.Feature(None), located, unlocated, located]
    result = gm.Features.from_rows(iter(rows))
    assert list(result) == rows
    assert result.geometries.space == space
    assert result[1].geometry.m == 3
    assert result.ids == (None, 0, 'unlocated', 0)
    assert result.properties[0] is None
    assert result.properties[2] == {}
    assert result.column('payload')[1] is located.properties['payload']
    with pytest.raises(TypeError):
        result[1].properties['tags'][0]['n'] = 2
    with pytest.raises(TypeError):
        result.ids[0] = 9


def test_from_rows_preserves_selected_column_values_and_reuses_tables() -> None:
    space = gm.Space(crs=4326, model='spherical', epoch=2020.25)
    source = gm.Features.from_columns(
        [gm.Point(1, 2, space=space), None],
        columns={'name': ['A', 'B']},
        ids=[None, None],
    )
    selected = source[[1, 0, 1]]
    result = gm.Features.from_rows(list(selected))
    assert list(result.column('name')) == ['B', 'A', 'B']
    assert result.geometries.space == space
    for table in (selected, source[1:], source[:0]):
        assert gm.Features.from_rows(table) is table
    assert len(gm.Features.from_rows([])) == 0


def test_from_rows_stops_on_first_non_feature() -> None:
    def rows() -> Iterator[object]:
        yield gm.Feature(None)
        yield {'type': 'Feature', 'geometry': None, 'properties': {}}
        pytest.fail('read beyond the invalid row')

    with pytest.raises(TypeError, match=r'Feature.*row 1'):
        gm.Features.from_rows(rows())


def test_from_rows_rejects_mixed_spaces() -> None:
    a = gm.Feature(gm.Point(1, 2, space=gm.Space(crs=4326)))
    b = gm.Feature(gm.Point(1, 2, space=gm.Space(crs=3857)))
    with pytest.raises(gm.GeometryError):
        gm.Features.from_rows([a, b])


def test_from_rows_snapshots_subclass_fields_before_advancing() -> None:
    values = [1]

    class CustomRow(gm.Feature):
        @property
        def properties(self) -> dict[str, list[int]]:
            return {'values': values}

    def rows() -> Iterator[gm.Feature]:
        yield CustomRow(None)
        values.append(2)
        yield CustomRow(None)

    assert list(gm.Features.from_rows(rows()).column('values')) == [(1,), (1, 2)]


def test_geometry_columns_reject_complete_features_instead_of_dropping_data() -> None:
    source = gm.Features([gm.Point(1, 2)], {'name': 'A'}, ids=[7])
    for values in (source, list(source)):
        with pytest.raises(TypeError, match='from_rows'):
            gm.Features(values)
        with pytest.raises(TypeError, match='from_rows'):
            gm.Features.from_columns(values, columns={'name': ['B']})
        with pytest.raises(TypeError, match='from_rows'):
            source.with_geometries(values)
        with pytest.raises(TypeError, match='from_rows'):
            source.__replace__(geometries=values)
    assert source.with_geometries(source.geometries).geometries is source.geometries


def test_geometry_column_checks_foreign_kind_once() -> None:
    class Provider:
        calls = 0

        @property
        def __geo_interface__(self) -> dict[str, object]:
            self.calls += 1
            return {'type': 'Feature', 'geometry': None, 'properties': {'name': 'A'}}

    provider = Provider()
    with pytest.raises(TypeError, match='from_geojson'):
        gm.Features(iter([None, provider]))
    assert provider.calls == 1
    with pytest.raises(TypeError, match='from_geojson'):
        gm.Features([provider.__geo_interface__])
    geometry = {'type': 'Point', 'coordinates': [1, 2]}
    assert gm.Features([geometry])[0].geometry == gm.Point(1, 2)
