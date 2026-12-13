"""MapLibre tile layers: exact IDs, attribute shape, local topology, and feature selection."""

import gometry as gm
import numpy as np
import pytest


def test_world_features_and_empty_layer_are_selectable_in_wire_order() -> None:
    space = gm.Space(crs=3857, model='planar')
    data = gm.Features.from_columns(
        gm.points([0, 5, 12], [0, 2, 4], space=space),
        columns={'routes': [[3, 7], [], [11]]},
        ids=[2**64 - 1, None, 5],
    )
    payload = gm.to_mlt(
        {'β' * 64: gm.Features(gm.GeometryArray([], space=space)), 'stops': data},
        frame=gm.TileBounds((0, 0, 8, 8), space=space),
        extent=64,
        buffer=0,
    )
    empty, stops = gm.from_mlt(payload).values()
    assert (empty.name, empty.extent, len(empty)) == ('β' * 64, 64, 0)
    assert gm.from_mlt(gm.to_mlt(empty), layer='β' * 64).vertices.shape == (0, 2)
    assert stops.version == 2 and stops.vertices.tolist() == [[0, 64], [40, 48]]
    assert stops.to_features().ids == (2**64 - 1, None)
    assert stops.properties['routes'] == ((3, 7), ())
    with pytest.raises(KeyError):
        gm.from_mlt(payload, layer='missing')


def test_xy_frame_does_not_accept_mvt_dimension_loss_policy() -> None:
    frame = gm.TileBounds((0, 0, 8, 8))
    with pytest.raises(TypeError, match='drop_zm'):
        gm.to_mlt(
            gm.Features([gm.Point(2, 3)]),
            layer='stops',
            frame=frame,
            drop_zm=True,
        )


def test_property_and_id_views_preserve_both_feature_and_rewrite_paths() -> None:
    values = (2**64 - 1, None, 0)
    payload = gm.to_mlt(
        gm.Features.from_columns(
            gm.points([0, 3, 5], [2, 4, 6]), columns={'count': values}, ids=values
        ),
        layer='p',
    )
    layer = gm.from_mlt(payload, layer='p')
    before = layer.to_features()
    count, ids = layer.properties['count'], layer.ids
    assert isinstance(count, np.ma.MaskedArray) and isinstance(ids, np.ma.MaskedArray)
    for column in (count, ids):
        assert column.dtype == np.uint64 and column.tolist() == list(values)
        with pytest.raises(ValueError, match=r'WRITEABLE|writeable'):
            column.mask.setflags(write=True)
        with pytest.raises(ValueError, match=r'WRITEABLE|writeable'):
            column.data.setflags(write=True)
    after = layer.to_features()
    rewritten = gm.from_mlt(gm.to_mlt(layer), layer='p').to_features()
    for result in (before, after, rewritten):
        assert tuple(result.column('count')) == values and result.ids == values
    del layer
    assert count.tolist() == ids.tolist() == list(values)


def test_nested_columns_keep_null_items_and_full_width_integers() -> None:
    features = gm.Features(
        gm.points([0, 5], [2, 4]),
        properties=[
            {'name': 'café', 'items': [{'id': 2**64 - 1}, None]},
            {'name': 'park', 'items': [{'id': 3, 'flag': True}]},
        ],
    )
    result = gm.from_mlt(gm.to_mlt(features, layer='nested'), layer='nested')
    assert result.properties['name'] == ('café', 'park')
    assert result.properties['items'] == (
        ({'id': 2**64 - 1}, None),
        ({'id': 3, 'flag': True},),
    )
    values = result.vertices
    del result
    np.testing.assert_array_equal(values, [[0, 2], [5, 4]])
    with pytest.raises(ValueError, match=r'WRITEABLE|writeable'):
        values.setflags(write=True)


def test_repeated_string_codes_preserve_nulls_and_measure_order() -> None:
    labels = ('Łąki', None, 'central', 'Łąki') * 24
    points = gm.Features.from_columns(
        gm.points(range(96), range(96)), columns={'name': labels}
    )
    wire = gm.to_mlt(points, layer='roads')
    assert gm.from_mlt(wire, layer='roads').properties['name'] == labels

    names = ('north', 'south', 'north')
    mesh = gm.MLTLayer.from_mesh(
        [(0, 0, 1), (1, 0, 2), (0, 1, 3)],
        [(0, 1, 2)],
        name='roof',
        z_exponent=0,
        height_reference='absolute',
        vertex_values={'label': names},
    )
    roof = gm.from_mlt(gm.to_mlt(mesh), layer='roof')
    assert roof.measures['label'] == ('vertex', names, ((0, 3),))


def test_sparse_nested_maps_stay_immutable_on_both_decode_paths() -> None:
    frame = gm.TileBounds((0, 0, 8, 8), space=gm.Space(crs=3857, model='planar'))
    points = gm.Features(
        gm.points([0, 8, 16], [8, 16, 24]),
        properties=[
            {'stop': {'code': 'Łąki', 'days': [2, None, 5]}},
            {},
            {'stop': {'code': 'Bus'}},
        ],
    )
    wire = gm.to_mlt(points, layer='stops', extent=64)
    raw = gm.from_mlt(wire, layer='stops')
    placed = gm.from_mlt(wire, layer='stops', frame=frame)
    expected = ({'code': 'Łąki', 'days': (2, None, 5)}, None, {'code': 'Bus'})
    assert raw.properties['stop'] == expected
    assert tuple(placed.column('stop')) == expected
    for stop in (raw.properties['stop'][0], placed.properties[0]['stop']):
        with pytest.raises(TypeError):
            stop['code'] = 'edited'
    assert placed == raw.to_features(frame=frame)
    assert gm.from_mlt(gm.to_mlt(raw), layer='stops').properties['stop'] == expected


def test_lossy_property_merge_reports_the_feature_and_field() -> None:
    features = gm.Features(
        gm.points([0, 5], [2, 4]),
        properties=[{'counter': [-1]}, {'counter': [2**64 - 1]}],
    )
    with pytest.raises(TypeError, match='feature 1 property "counter"'):
        gm.to_mlt(features, layer='counts')


def test_author_mesh_preserves_wound_faces_and_both_measure_associations() -> None:
    vertices = [(0, 0, 5), (9, 0, 8), (0, 7, -3), (4, 2, 1)]
    faces = [(0, 1, 2), (0, 2, 3)]
    shade = [0, 2, 2**64 - 1, 7]
    material = [23, -8]
    mesh = gm.MLTLayer.from_mesh(
        iter(vertices),
        iter(faces),
        name='roof',
        extent=64,
        z_exponent=-2,
        height_reference='relative to ground',
        id=2**64 - 1,
        properties={'inspections': [{'year': 2024}]},
        vertex_values={'shade': shade},
        triangle_values={'material': material},
    )
    decoded = gm.from_mlt(gm.to_mlt(mesh), layer='roof')
    assert decoded.z_axis == (-2, 'relative to ground')
    assert decoded.ids.tolist() == [2**64 - 1]
    assert decoded.properties['inspections'] == (({'year': 2024},),)

    def oriented(v):
        return min(v[i:] + v[:i] for i in range(3))

    def mesh_values(vertices, triangles, shades, materials):
        corners = [
            (tuple(vertex), int(s)) for vertex, s in zip(vertices, shades, strict=True)
        ]
        return sorted(
            (oriented(tuple(corners[i] for i in face)), int(m))
            for face, m in zip(triangles, materials, strict=True)
        )

    scope, shades, spans = decoded.measures['shade']
    assert scope == 'vertex' and spans == ((0, 4),)
    scope, materials, spans = decoded.measures['material']
    assert scope == 'triangle' and spans == ((0, 2),)
    assert mesh_values(
        decoded.vertices, decoded.triangles, shades, materials
    ) == mesh_values(vertices, faces, shade, material)
    with pytest.raises(gm.RepresentabilityError):
        decoded.to_features()
    with pytest.raises(gm.GeometryError, match='triangle 0'):
        gm.MLTLayer.from_mesh(
            vertices, [(0, 1, 4)], name='bad', z_exponent=0, height_reference='absolute'
        )


def test_local_polygon_zm_stays_attached_when_shell_and_hole_reverse() -> None:
    # Both rings deliberately oppose wire winding. XYZM differs at every corner.
    geometry = gm.from_wkt(
        'POLYGON ZM ((0 0 1.25 14,0 20 -2.5 77,20 20 3.75 4,20 0 4 9,0 0 1.25 14),(2 2 6 1,8 2 7 3,8 8 8 6,2 8 9 10,2 2 6 1))'
    )
    values = gm.Features([geometry], ids=[2**64 - 1])
    encoded = gm.to_mlt(
        values,
        layer='lots',
        z_exponent=-2,
        height_reference='absolute',
        m_name='survey',
    )
    layer = gm.from_mlt(encoded, layer='lots')
    assert layer.z_axis == (-2, 'absolute') and layer.ids.tolist() == [2**64 - 1]
    assert layer.ring_offsets.tolist() == [0, 4, 8]
    scope, measures, spans = layer.measures['survey']
    assert scope == 'vertex' and spans == ((0, 8),)
    attached = {
        (int(x), int(y)): (int(z), float(m))
        for (x, y, z), m in zip(layer.vertices, measures, strict=True)
    }
    assert attached == {
        (0, 0): (125, 14),
        (0, 20): (-250, 77),
        (20, 20): (375, 4),
        (20, 0): (400, 9),
        (2, 2): (600, 1),
        (8, 2): (700, 3),
        (8, 8): (800, 6),
        (2, 8): (900, 10),
    }
    with pytest.raises(gm.GeometryError, match='exactly representable'):
        gm.to_mlt(
            values,
            layer='lots',
            z_exponent=0,
            height_reference='absolute',
            m_name='survey',
        )


def test_local_vertex_measure_run_can_be_absent_and_cannot_be_clipped_implicitly() -> (
    None
):
    data = gm.Features([
        gm.from_wkt('LINESTRING M (0 1 4, 5 1 9)'),
        gm.LineString([(0, 2), (4, 2)]),
    ])
    layer = gm.from_mlt(gm.to_mlt(data, layer='paths', m_name='survey'), layer='paths')
    scope, measures, spans = layer.measures['survey']
    assert scope == 'vertex' and spans == ((0, 2), None) and list(measures) == [4, 9]
    with pytest.raises(TypeError, match='tile-local'):
        gm.to_mlt(
            data, layer='paths', m_name='survey', frame=gm.TileBounds((0, 0, 8, 8))
        )


def test_v1_column_lengths_must_match_geometry_before_publication() -> None:
    # The geometry stream has four points. IDs and optional i32 properties
    # have independent counts; neither may shorten the layer to one row.
    points = '023062020201040400134208081a54031478281363'
    short_ids = bytes.fromhex('21010178400200041002010164' + points)
    short_values = bytes.fromhex(
        '2b010178400204110376616c' + points + '00600102ff011002010154'
    )
    valid = bytes.fromhex(
        '2e010178400204110376616c' + points + '00600402ff0f1002040454545454'
    )
    frame = gm.TileBounds((0, 0, 64, 64))
    for payload in (short_ids, short_values):
        with pytest.raises(gm.ParseError, match='expected 4, got 1'):
            gm.from_mlt(payload)
        with pytest.raises(gm.ParseError, match='expected 4, got 1'):
            gm.from_mlt(payload, layer='x', frame=frame)
    assert gm.from_mlt(valid, layer='x').properties['val'].tolist() == [42] * 4


def test_v2_fastpfor_interleaves_ids_across_four_lanes() -> None:
    # Hand-packed 128-point layer. Only the first lane has bits set. The
    # previous packing reads successfully but assigns 1 to the first 32 rows.
    stored = bytes.fromhex(
        '3a02017810800101880101010002300380010001 000c24'
        ' 80000000 05000000 ffffffff 00000000 00000000 00000000'
        ' 02000000 01000000 00000000'
    )
    assert gm.from_mlt(stored, layer='x').ids.tolist() == [1, 0, 0, 0] * 32


def test_v2_fastpfor_preserves_full_width_ids() -> None:
    # Two points, no full blocks, a variable-byte tail with 64-bit IDs.
    stored = bytes.fromhex(
        '1f020178100200100303003901 010c10 00000000 80 7f7f7f7f7f7f7f7f7f81 00'
    )
    assert gm.from_mlt(stored, layer='x').to_features().ids == (0, 2**64 - 1)


# Pinned MapLibre specification fixtures (`id` v1, `mix_2_poly_mpoly_tri` v2),
# revision 1011dd8cec0aef1972e77738db4a9dca8ee2e64c. These bytes were not
# emitted by Gometry. The references exercise two cases a self round-trip misses.
def test_read_mixed_wire_versions_and_missing_layer() -> None:
    stable = bytes.fromhex(
        '1d01066c6179657231400200041002010164023002010100134202021a54'
    )
    current = gm.to_mlt(
        gm.Features(gm.points([0], [3]), ids=[2**64 - 1]), layer='current'
    )
    for blob, versions in [(stable + current, [1, 2]), (current + stable, [2, 1])]:
        layers = gm.from_mlt(blob)
        assert [x.version for x in layers.values()] == versions
        assert list(gm.from_mlt(blob, layers=['current', 'current'])) == ['current']
        assert gm.from_mlt(blob, layer='current').to_features().ids == (2**64 - 1,)


def test_read_triangle_only_polygons_without_inventing_outlines() -> None:
    stored = bytes.fromhex(
        '4902066c617965723100020c08020205080201078808080003020102000000880e0e0001020304050306070806090a0b900c16004440af440a2303ebd3ac49be56abc9010a48b19f0400'
    )
    layer = gm.from_mlt(stored, layer='layer1')
    assert layer.layout == 'tessellated' and layer.part_offsets is None
    assert layer.geometry_types.tolist() == [2, 5]
    assert len(layer.vertices) == 12 and layer.triangles.shape == (8, 3)
    with pytest.raises(gm.RepresentabilityError):
        layer.to_features()
    with pytest.raises(gm.RepresentabilityError):
        gm.to_mlt(layer)


def test_mesh_indices_do_not_treat_booleans_as_vertices() -> None:
    with pytest.raises(TypeError, match='vertex index'):
        gm.MLTLayer.from_mesh(
            [(0, 0, 10), (8, 0, 20), (0, 8, 7)],
            [(False, 1, 2)],
            name='roof',
            z_exponent=0,
            height_reference='absolute',
        )


def test_assemble_local_mesh_and_located_feature_layer_without_reprojecting_mesh() -> (
    None
):
    roof = gm.MLTLayer.from_mesh(
        np.array([(0, 2, 7), (8, 2, 1), (4, 9, -3)], dtype='>i4')[::-1],
        np.array([(0, 1, 2)], dtype='>u4'),
        name='roof',
        extent=64,
        z_exponent=0,
        height_reference='absolute',
    )
    original = roof.vertices.copy()
    space = gm.Space(crs=3857, model='planar')
    frame = gm.TileBounds((0, 0, 8, 8), space=space)
    site = gm.Features(gm.points([2], [6], space=space), ids=[123])
    layers = gm.from_mlt(
        gm.to_mlt({'roofs': roof, 'sites': site}, frame=frame, extent=128, buffer=0)
    )
    assert list(layers) == ['roofs', 'sites']
    assert layers['roofs'].extent == 64 and {
        tuple(p) for p in layers['roofs'].vertices
    } == {tuple(p) for p in original}
    assert layers['sites'].extent == 128 and layers['sites'].vertices.tolist() == [
        [32, 32]
    ]
    located = layers['sites'].to_features(frame=frame)
    assert (
        located.geometries.space == space
        and located.geometries.to_wkt() == ['POINT (2 6)']
        and located.ids == (123,)
    )


def test_mesh_snapshot_rejects_bad_properties_and_owns_caller_values() -> None:
    verts = [(0, 0, 1), (3, 0, 7), (0, 3, -4)]
    faces = [(0, 1, 2)]
    properties = {'roof': {'kind': 'metal'}}

    def make(props):
        return gm.MLTLayer.from_mesh(
            verts,
            faces,
            name='roof',
            height_reference='absolute',
            z_exponent=0,
            properties=props,
        )

    layer = make(properties)
    properties['roof']['kind'] = 'wood'
    assert layer.properties['roof'][0]['kind'] == 'metal'
    with pytest.raises(TypeError):
        layer.properties['roof'][0]['kind'] = 'wood'
    with pytest.raises(TypeError, match='null'):
        make({'roof': {'kind': None}})


def test_edit_keeps_float32_bits_validity_and_wire_integer_types() -> None:
    base = gm.from_mlt(
        gm.to_mlt(gm.Features(gm.points([0, 2, 4], [1, 3, 5])), layer='p'), layer='p'
    )
    f = np.array([0x3F800001, 0x80000000, 0x40900000], dtype=np.uint32).view(np.float32)
    cols = {
        'f': f,
        'maybe': np.ma.MaskedArray(f, mask=[False, True, False]),
        'i': np.array([2, 4, 6], dtype=np.int32),
        'small': np.array([-2, 1, 5], dtype=np.int8),
        'label': ['a', 'b', 'c'],
    }
    typed = base.__replace__(properties=cols, ids=[None, 2**64 - 1, 4])
    f[0] = 42
    decoded = gm.from_mlt(gm.to_mlt(typed), layer='p')
    edited = decoded.__replace__(
        properties={**decoded.properties, 'label': ['X', 'Y', 'Z']}
    )
    result = gm.from_mlt(gm.to_mlt(edited), layer='p')
    assert result.properties['f'].view(np.uint32).tolist() == [
        0x3F800001,
        0x80000000,
        0x40900000,
    ]
    assert (
        result.properties['maybe'].mask.tolist() == [False, True, False]
        and result.properties['maybe'].dtype == np.float32
    )
    assert (
        result.properties['small'].dtype == np.int8
        and result.properties['i'].dtype == np.int32
    )
    assert result.ids.tolist() == [None, 2**64 - 1, 4] and result.properties[
        'label'
    ] == ('X', 'Y', 'Z')
    with pytest.raises(ValueError, match=r'read-only|WRITEABLE'):
        result.properties['f'][0] = 7
    with pytest.raises(gm.GeometryError, match=r'length|one value per feature'):
        result.__replace__(properties={'x': np.array([2])})


def test_read_located_features_preserves_selection_nullable_and_nested_properties() -> (
    None
):
    frame = gm.TileBounds((0, 0, 8, 8), space=gm.Space(crs=3857, model='planar'))
    pts = gm.Features(
        gm.points([0, 8, 16], [8, 16, 24]),
        properties=[
            {'n': 2**64 - 1, 'items': []},
            {'items': [{'tag': 'A'}]},
            {'n': 0, 'items': [None]},
        ],
        ids=[0, None, 2**64 - 1],
    )
    mixed = gm.to_mlt(
        {'stops': pts, 'other': gm.Features(gm.points([8], [8]))}, extent=64
    )
    located = gm.from_mlt(mixed, layer='stops', frame=frame)
    assert isinstance(located, gm.Features)
    assert located.geometries.to_wkt() == ['POINT (0 7)', 'POINT (1 6)', 'POINT (2 5)']
    assert (
        located.geometries.space == frame.space
        and located.ids == (0, None, 2**64 - 1)
        and list(located.column('n')) == [2**64 - 1, None, 0]
    )
    plain = gm.from_mlt(mixed, layer='stops').to_features(frame=frame)
    assert located == plain and located.properties == plain.properties
    assert list(gm.from_mlt(mixed, layers=['other'], frame=frame)) == ['other']
    z = gm.Features(gm.from_wkt(['POINT Z (1 2 3)']))
    rich = gm.to_mlt(z, layer='z', z_exponent=0, height_reference='absolute')
    with pytest.raises(gm.RepresentabilityError):
        gm.from_mlt(rich, layer='z', frame=frame)
