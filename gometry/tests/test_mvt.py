"""Public MVT wire and local-layer contracts."""

import copy
import itertools
import math
import pickle
from typing import Literal

import gometry as gm
import numpy as np
import pytest

INDEPENDENT_TILE = bytes.fromhex(
    '1a570a0873746174696f6e73120d1204000001011801220309184412100800120400020103'
    '1801220409709c011a046e616d651a046f70656e22090a0743656e7472616c220238012206'
    '0a0457657374220238002880207802'
)


@pytest.mark.parametrize(
    ('options', 'message'),
    [
        ({'method': 'invalid'}, 'method'),
        ({'on_collapse': 'invalid'}, 'on_collapse'),
        ({'tolerance': -1}, 'tolerance'),
    ],
)
def test_prepare_invalid_policy_raises_geometry_error(options, message) -> None:
    tile = gm.Tile(x=0, y=0, zoom=0)
    with pytest.raises(gm.GeometryError, match=message):
        gm.mvt_prepare(gm.Features([]), tile=tile, **options)


def test_prepare_invalid_property_string_raises_geometry_error() -> None:
    point = gm.Point(0, 0, space=gm.Space(crs=4326, model='planar'))
    features = gm.Features([point], properties=[{'name': '\ud800'}])
    tile = gm.Tile(x=0, y=0, zoom=0)
    with pytest.raises(gm.GeometryError, match=r'row 0.*string must be valid UTF-8'):
        gm.mvt_prepare(features, tile=tile)


def test_duplicate_mvt_layer_name_raises_geometry_error() -> None:
    class DuplicateLayers(dict[str, gm.MVTLayer]):
        def items(self):
            return itertools.chain(super().items(), super().items())

    layers = DuplicateLayers(places=gm.MVTLayer(gm.Features([])))
    with pytest.raises(gm.GeometryError, match='duplicate layer name'):
        gm.to_mvt(layers)


def test_independent_mvt_tile_keeps_missing_and_zero_ids() -> None:
    layer = gm.from_mvt(INDEPENDENT_TILE, layer='stations')
    assert isinstance(layer, gm.MVTLayer)
    assert layer.extent == 4096
    assert layer.version == 2
    assert layer.features.ids == (None, 0)
    assert layer.features.geometries.to_wkt() == ['POINT (12 34)', 'POINT (56 78)']
    assert layer.features[0].properties == {'name': 'Central', 'open': True}
    assert layer.features[1].properties == {'name': 'West', 'open': False}


def test_local_mvt_roundtrip_preserves_scalar_kinds_and_sparse_properties() -> None:
    features = gm.Features(
        [gm.Point(25, 17), gm.LineString([(2, 2), (2, 10), (10, 10)])],
        properties=[
            {'boolean': True, 'integer': 1, 'real': 1.0, 'negative_zero': -0.0},
            {'name': 'road', 'missing': None},
        ],
        ids=[0, None],
    )
    layer = gm.MVTLayer(features, extent=4096)
    decoded = gm.from_mvt(gm.to_mvt({'places': layer}), layer='places')
    assert decoded.features.ids == (0, None)
    assert decoded.features.geometries.to_wkt() == features.geometries.to_wkt()
    values = decoded.features[0].properties
    assert values['boolean'] is True
    assert type(values['integer']) is int
    assert type(values['real']) is float
    assert math.copysign(1.0, values['negative_zero']) == -1.0
    assert decoded.features[1].properties == {'name': 'road'}
    assert layer.features[1].properties == {'name': 'road', 'missing': None}


def test_located_decode_uses_explicit_custom_or_xyz_frame() -> None:
    source = gm.MVTLayer(gm.Features([gm.Point(2048, 2048)], ids=[0]))
    tile = gm.to_mvt({'center': source})
    local = gm.from_mvt(tile, layer='center')
    frame = gm.TileBounds((0, 0, 10, 10))
    custom = local.to_features(frame=frame)
    assert custom.geometries.to_wkt() == ['POINT (5 5)']
    assert custom.geometries.crs is None
    assert custom.ids == (0,)
    world = gm.Tile(x=0, y=0, zoom=0)
    located = gm.from_mvt(tile, layer='center', tile=world)
    assert isinstance(located, gm.Features)
    assert located.geometries[0].x == 0 and located.geometries[0].y == 0
    assert located.geometries.crs == gm.CRS(3857)
    geographic = gm.from_mvt(
        tile,
        layer='center',
        tile=world,
        target_space=gm.Space(crs=4326, model='planar'),
    )
    assert geographic.geometries.crs == gm.CRS(4326)
    assert geographic.geometries[0].x == 0 and geographic.geometries[0].y == 0
    with pytest.raises(gm.CRSError):
        local.to_features(frame=frame, target_space=gm.Space(crs=4326, model='planar'))


def test_one_shot_encoding_matches_explicit_preparation() -> None:
    features = gm.Features(
        [gm.Point(2, 3), gm.LineString([(1, 2), (7, 5)])],
        properties=[{'name': 'point'}, {'name': 'line'}],
        ids=[0, 3],
    )
    frame = gm.TileBounds((0, 0, 8, 8))
    prepared = gm.mvt_prepare(features, frame=frame, extent=8, buffer=1)
    direct = gm.to_mvt(features, layer='items', frame=frame, extent=8, buffer=1)
    explicit = gm.to_mvt({'items': prepared})
    direct_features = gm.from_mvt(direct, layer='items').features
    explicit_features = gm.from_mvt(explicit, layer='items').features
    assert direct_features.ids == explicit_features.ids
    assert direct_features.properties == explicit_features.properties
    assert direct_features.geometries.to_wkt() == explicit_features.geometries.to_wkt()


def test_xyz_point_scan_keeps_gathered_attributes_and_unclipped_rows() -> None:
    space = gm.Space(crs=4326)
    geometry = gm.GeometryArray([
        gm.Point(1, -1, space=space),
        None,
        gm.Point(130, -1, space=space),
        gm.Point(2, -2, space=space),
    ])
    features = gm.Features(geometry, [{'rank': i} for i in range(4)], ids=range(4))[
        [3, 1, 0, 3, 2]
    ]
    tile = gm.Tile(x=32, y=32, zoom=6)
    for clip, ids in [(True, (3, 0, 3)), (False, (3, 0, 3, 2))]:
        fast = gm.to_mvt(features, layer='places', tile=tile, buffer=0, clip=clip)
        indexed = gm.to_mvt(
            gm.MVTSource(features, buffer=0, clip=clip), layer='places', tile=tile
        )
        assert fast == indexed
        result = gm.from_mvt(fast, layer='places').features
        assert result.ids == ids
        assert [feature.properties['rank'] for feature in result] == list(ids)


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_xyz_point_scan_preserves_wrapped_halo(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    features = gm.Features(
        gm.points([179, -179, 176, -170], -1, space=gm.Space(crs=4326, model=model)),
        ids=range(4),
    )
    tile = gm.Tile(x=0, y=32, zoom=6)
    fast = gm.to_mvt(features, layer='places', tile=tile, buffer=2048)
    indexed = gm.to_mvt(gm.MVTSource(features, buffer=2048), layer='places', tile=tile)
    assert fast == indexed
    result = gm.from_mvt(fast, layer='places').features
    assert result.ids == (0, 1)
    assert [feature.geometry.x for feature in result] == [-728, 728]


def test_xyz_point_scan_preserves_affine_narrowing_at_grid_ties() -> None:
    tie = 11.25
    features = gm.Features(
        gm.points(
            [math.nextafter(tie, -math.inf), tie, math.nextafter(tie, math.inf), -tie],
            0,
            space=gm.Space(crs=4326),
        ),
        ids=range(4),
    )
    tile = gm.Tile(x=2, y=2, zoom=2)
    fast = gm.to_mvt(features, layer='places', tile=tile, extent=4, buffer=1)
    indexed = gm.to_mvt(
        gm.MVTSource(features, extent=4, buffer=1), layer='places', tile=tile
    )
    assert fast == indexed
    decoded = gm.from_mvt(fast, layer='places').features
    assert decoded.ids == (0, 1, 2, 3)
    assert decoded.geometries.to_wkt() == [
        'POINT (0 0)',
        'POINT (1 0)',
        'POINT (1 0)',
        'POINT (0 0)',
    ]


def test_xyz_point_scan_defers_poles_and_exact_seam_aliases() -> None:
    space = gm.Space(crs=4326, model='spherical')
    features = gm.Features(
        gm.points([0, 180, -179.9], [90, 84, 84], space=space), ids=range(3)
    )
    tile = gm.Tile(x=0, y=0, zoom=1)
    fast = gm.to_mvt(features, layer='places', tile=tile, buffer=1)
    indexed = gm.to_mvt(gm.MVTSource(features, buffer=1), layer='places', tile=tile)
    assert fast == indexed
    assert gm.from_mvt(fast, layer='places').features.ids == (1, 2)
    with pytest.raises(gm.GeometryError, match='finite Web Mercator'):
        gm.to_mvt(features, layer='places', tile=tile, clip=False)


def test_local_layer_renaming_does_not_change_its_validated_payload() -> None:
    original = gm.from_mvt(INDEPENDENT_TILE, layer='stations')
    validated = gm.MVTLayer(original.features)
    for name in ['stations', '🚉' * 40, '']:
        assert gm.to_mvt(validated, layer=name) == gm.to_mvt(original, layer=name)
    assert gm.to_mvt(validated, layer='stations') == INDEPENDENT_TILE


def test_local_layer_rejects_fractional_geometry_and_invalid_ids() -> None:
    with pytest.raises(gm.GeometryError):
        gm.MVTLayer(gm.Features([gm.Point(0.5, 2)]))
    with pytest.raises((TypeError, gm.GeometryError)):
        gm.MVTLayer(gm.Features([gm.Point(1, 2)], ids=['station']))


def test_local_layer_is_immutable_and_replaceable() -> None:
    layer = gm.MVTLayer(gm.Features([gm.Point(1, 2)]))
    with pytest.raises(AttributeError):
        del layer._features
    assert copy.copy(layer) is layer
    assert copy.deepcopy(layer) is layer
    replacement = layer.__replace__(extent=8192)
    assert replacement.extent == 8192
    assert replacement.features is layer.features
    assert layer.extent == 4096
    for invalid in (True, np.bool_(True), 0, -1, 1 << 32):
        with pytest.raises((TypeError, ValueError)):
            gm.MVTLayer(layer.features, extent=invalid)


def test_tile_frame_validates_and_preserves_its_coordinate_frame() -> None:
    space = gm.Space(crs=4326, epoch=2020.5, model='planar')
    frame = gm.TileBounds((1, 2, 5, 8), space=space)
    assert frame.bounds == (1, 2, 5, 8)
    assert frame.space is space
    assert frame.__replace__(bounds=(0, 0, 1, 1)).space is space
    assert frame.__replace__(space=None).space == gm.Space()
    assert copy.copy(frame) is frame
    with pytest.raises(AttributeError):
        del frame._bounds
    with pytest.raises(ValueError, match='four coordinates'):
        gm.TileBounds(itertools.count())
    with pytest.raises(ValueError, match='positive width'):
        gm.TileBounds((1, 2, 1, 4))
    assert gm.TileBounds((0, 0, 1, 1)).space == gm.Space()


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_tile_and_preparation_frames_require_planar_space(
    model: Literal['chart', 'spherical'],
) -> None:
    space = gm.Space(crs=4326, model=model)
    with pytest.raises(ValueError, match='planar'):
        gm.TileBounds((0, 0, 1, 1), space=space)
    with pytest.raises(gm.GeometryError, match='planar'):
        gm.MVTSource(gm.Features([]), target_space=space)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_located_decode_preserves_frame_and_converts_complete_target_space(
    model: Literal['chart', 'spherical'],
) -> None:
    local = gm.MVTLayer(
        gm.Features([gm.Point(25, 75)], properties=[{'name': 'located'}], ids=[7]),
        extent=100,
    )
    space = gm.Space(crs=4326, model='planar', epoch=2020.5)
    frame = gm.TileBounds((-10, 40, 10, 60), space=space)
    placed = local.to_features(frame=frame)
    assert placed.geometries.space == space
    target = gm.Space(crs=4326, model=model, epoch=None)
    converted = local.to_features(frame=frame, target_space=target)
    decoded = gm.from_mvt(
        gm.to_mvt({'places': local}),
        layer='places',
        frame=frame,
        target_space=target,
    )
    assert converted.geometries.space == target
    assert decoded.geometries.space == target
    assert decoded.ids == (7,)
    assert decoded[0].properties == {'name': 'located'}
    assert decoded.geometries[0].x == -5
    assert decoded.geometries[0].y == 45


def test_located_spherical_conversion_does_not_relabel_projected_edges() -> None:
    local = gm.MVTLayer(gm.Features([gm.LineString([(0, 256), (256, 0)])]), extent=256)
    frame = gm.TileBounds((0, 40, 8, 60), space=gm.Space(crs=4326, model='planar'))
    target = gm.Space(crs=4326, model='spherical')
    coarse = local.to_features(
        frame=frame, target_space=target, tolerance=1_000_000, unit='meters'
    )
    converted = gm.from_mvt(
        gm.to_mvt({'lines': local}),
        layer='lines',
        frame=frame,
        target_space=target,
        tolerance=1,
        unit='meters',
    )
    assert converted.geometries.space == target
    # Two spherical endpoints alone would replace the source's straight
    # longitude/latitude trace with a different great-circle curve.
    assert converted.geometries[0].num_coordinates > 2
    assert (
        converted.geometries[0].num_coordinates > coarse.geometries[0].num_coordinates
    )


def test_raw_decode_requires_location_for_target_space() -> None:
    with pytest.raises(TypeError):
        gm.from_mvt(INDEPENDENT_TILE, target_space=gm.Space(crs=4326, model='chart'))


def test_query_regions_include_grid_halo_and_split_world_wrap() -> None:
    frame = gm.TileBounds((0, 0, 9, 9))
    assert gm.mvt_query_regions(frame=frame, extent=9, buffer=0)[0].bounds == (
        -1,
        -1,
        10,
        10,
    )
    world = math.pi * 6_378_137
    tile = gm.Tile(x=0, y=0, zoom=1)
    regions = gm.mvt_query_regions(tile=tile, extent=16, buffer=0)
    assert len(regions) == 2
    assert regions[0].bounds[0] == -world
    assert regions[1].bounds[2] == world
    assert all(region.space == gm.Space(crs=3857, model='planar') for region in regions)
    assert regions[0].bounds[3] > world
    whole = gm.mvt_query_regions(tile=tile, extent=16, buffer=1 << 100)
    assert len(whole) == 1
    assert whole[0].bounds[0] == -world and whole[0].bounds[2] == world


def test_decode_layer_and_property_selection_preserve_wire_order() -> None:
    selected = gm.from_mvt(INDEPENDENT_TILE, layers=['stations'], properties=['name'])
    assert list(selected) == ['stations']
    assert selected['stations'].features[0].properties == {'name': 'Central'}
    with pytest.raises(KeyError):
        gm.from_mvt(INDEPENDENT_TILE, layer='missing')


def test_selected_decode_skips_unrequested_layer_contents_and_versions() -> None:
    malformed_unselected_layer = b'\x1a\x0a\x0a\x03bad\x12\x01\xff\x78\x01'
    tile = INDEPENDENT_TILE + malformed_unselected_layer
    selected = gm.from_mvt(tile, layer='stations', properties=[])
    assert selected.features.properties == ({}, {})
    with pytest.raises(gm.ParseError):
        gm.from_mvt(tile)


def test_decoded_sparse_properties_support_selection_edits_and_pickle() -> None:
    source = gm.from_mvt(INDEPENDENT_TILE, layer='stations').features
    edited = source[[1, 0]].with_columns({'name': ['changed', 'kept'], 'rank': [1, 2]})
    assert edited[0].properties == {'name': 'changed', 'open': False, 'rank': 1}
    assert edited.select_columns(['rank'])[1].properties == {'rank': 2}
    assert pickle.loads(pickle.dumps(edited)).properties == edited.properties
    assert source[0].properties == {'name': 'Central', 'open': True}
    restored = gm.from_mvt(
        gm.to_mvt({'stations': gm.MVTLayer(edited)}), layer='stations'
    )
    assert restored.features.properties == edited.properties


def test_layer_checks_attributes_and_ids_even_for_missing_geometry() -> None:
    with pytest.raises(TypeError, match='field'):
        gm.MVTLayer(gm.Features([None], properties=[{'unsupported': [1]}]))
    with pytest.raises(TypeError, match='ID'):
        gm.MVTLayer(gm.Features([None], ids=['not-an-integer']))


def test_local_layer_omits_missing_and_empty_geometry_rows() -> None:
    source = gm.Features(
        [None, gm.from_wkt('POINT EMPTY'), gm.Point(2, 3)],
        properties=[{'name': 'missing'}, {'name': 'empty'}, {'name': 'kept'}],
        ids=[1, 2, 3],
    )
    result = gm.MVTLayer(source)
    assert result.features.ids == (3,)
    assert result.features[0].properties == {'name': 'kept'}
    assert len(source) == 3


def test_layer_rejects_non_utf8_property_strings_with_field_context() -> None:
    for properties in ({'label': '\ud800'}, {'\ud800': 'value'}):
        with pytest.raises(ValueError, match='row 0'):
            gm.MVTLayer(gm.Features([gm.Point(1, 2)], properties=[properties]))


def test_float_special_values_are_not_treated_as_missing() -> None:
    layer = gm.MVTLayer(
        gm.Features(
            [gm.Point(1, 2)],
            properties=[{'nan': math.nan, 'positive': math.inf, 'negative': -math.inf}],
        )
    )
    values = (
        gm.from_mvt(gm.to_mvt({'values': layer}), layer='values').features[0].properties
    )
    assert math.isnan(values['nan'])
    assert values['positive'] == math.inf
    assert values['negative'] == -math.inf


def test_integer_values_and_ids_keep_full_wire_range() -> None:
    source = gm.Features(
        [gm.Point(1, 2)],
        properties=[{'signed': -(1 << 63), 'unsigned': (1 << 64) - 1}],
        ids=[(1 << 64) - 1],
    )
    result = gm.from_mvt(gm.to_mvt({'values': gm.MVTLayer(source)}), layer='values')
    assert result.features.ids == ((1 << 64) - 1,)
    assert result.features[0].properties == {
        'signed': -(1 << 63),
        'unsigned': (1 << 64) - 1,
    }
    with pytest.raises(OverflowError, match='range'):
        gm.MVTLayer(gm.Features([gm.Point(1, 2)], ids=[1 << 64]))


def test_prepare_routes_hole_near_diagonal_onto_integer_grid() -> None:
    geometry = gm.from_wkt('POLYGON ((0 9,9 9,9 6,0 9),(3 8.5,4.6 7.49,6 8.5,3 8.5))')
    rows = gm.Features([geometry], properties=[{'name': 'building'}], ids=[7])
    frame = gm.TileBounds((0, 0, 9, 9))
    result = gm.mvt_prepare(rows, frame=frame, extent=9, buffer=0)
    assert result.features.ids == (7,)
    assert result.features[0].properties == {'name': 'building'}
    shape = result.features.geometries[0]
    assert shape.is_valid
    assert shape.area == 13
    for x, y in shape.coords:
        assert x == round(x)
        assert y == round(y)


def test_adjacent_frames_keep_a_shared_line_boundary_anchor() -> None:
    rows = gm.Features(
        [gm.LineString([(12, 13.6), (20, 11.2)])],
        properties=[{'name': 'road'}],
    )
    west = gm.mvt_prepare(
        rows, frame=gm.TileBounds((0, 0, 16, 16)), extent=16, buffer=2
    )
    east = gm.mvt_prepare(
        rows, frame=gm.TileBounds((16, 0, 32, 16)), extent=16, buffer=2
    )
    west_edge = gm.LineString([(16, -2), (16, 18)])
    east_edge = gm.LineString([(0, -2), (0, 18)])
    assert (
        gm.intersection(west.features.geometries[0], west_edge).to_wkt()
        == 'POINT (16 4)'
    )
    assert (
        gm.intersection(east.features.geometries[0], east_edge).to_wkt()
        == 'POINT (0 4)'
    )


@pytest.mark.parametrize('option', ['clip', 'drop_zm'])
def test_prepare_identifies_the_non_boolean_flag(option: str) -> None:
    features = gm.Features([gm.Point(1, 1)])
    frame = gm.TileBounds((0, 0, 2, 2))
    with pytest.raises(TypeError, match=rf'^{option} must be boolean$'):
        gm.mvt_prepare(features, frame=frame, **{option: 0})


def test_encode_distinguishes_invalid_and_missing_layer_names() -> None:
    local = gm.MVTLayer(gm.Features([gm.Point(1, 1)]))
    with pytest.raises(TypeError, match='requires layer='):
        gm.to_mvt(local)
    with pytest.raises(TypeError, match='layer must be a string'):
        gm.to_mvt(local, layer=1)


def test_prepare_without_clipping_bypasses_index_nomination() -> None:
    space = gm.Space(crs=3857, model='planar')
    frame = gm.TileBounds((0, 0, 2, 2), space=space)
    features = gm.Features(
        gm.points([1, 3], [1, 1], space=space),
        ids=[41, 52],
    )
    source = gm.MVTSource(features, target_space=space, extent=2, buffer=0)
    assert gm.mvt_prepare(source, frame=frame).features.ids == (41,)
    unclipped = gm.mvt_prepare(source.with_options(clip=False), frame=frame)
    assert unclipped.features.ids == (41, 52)
    assert unclipped.features.geometries.to_wkt() == ['POINT (1 1)', 'POINT (3 1)']
