"""GeoArrow extension-metadata boundary rules: malformed metadata tagging,
crs_type/edges validation, epoch strictness, and the install-extra error.
"""

import json as _json
import math
import pickle
import subprocess
import sys
from typing import Any, cast

import gometry as gm
import pytest

from tests._support import arrow_geometries

pa = pytest.importorskip('pyarrow')


def test_nested_extensions_are_not_anonymous_geometry_rows() -> None:
    space = gm.Space(crs=4326, epoch=2010, model='spherical')
    column = gm.GeometryArray([gm.Point(1, 2, space=space)]).to_arrow(encoding='wkb')
    dictionary = pa.DictionaryArray.from_arrays([0, None], column)
    union = pa.UnionArray.from_dense(
        pa.array([0], type=pa.int8()), pa.array([0], type=pa.int32()), [column]
    )
    for storage in (
        dictionary,
        pa.chunked_array([dictionary]),
        union,
        pa.RunEndEncodedArray.from_arrays([2], column),
    ):
        for rows in (storage, storage[:0]):
            with pytest.raises(TypeError, match='nested Arrow extension'):
                gm.GeometryArray(rows)
    raw = pa.DictionaryArray.from_arrays([0, None], column.storage)
    assert list(gm.GeometryArray(raw)) == [gm.Point(1, 2), None]


_RADIAN_CRS = (
    'GEOGCS["WGS 84 rad",'
    'DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0],UNIT["radian",1],'
    'AXIS["Longitude",EAST],AXIS["Latitude",NORTH]]'
)


@pytest.mark.parametrize(
    ('crs', 'coordinates'),
    [
        pytest.param(4326, (120.0, 45.0), id='degree'),
        pytest.param(4807, (200.0, 50.0), id='grad'),
        pytest.param(_RADIAN_CRS, (1.0, 0.5), id='radian'),
    ],
)
def test_arrow_round_trip_preserves_native_geographic_coordinates(
    crs: object, coordinates: tuple[float, float]
) -> None:
    """Arrow frame metadata must not reinterpret native angular ordinates."""
    source = gm.points([coordinates[0]], [coordinates[1]], space=gm.Space(crs=crs))
    restored = arrow_geometries(source.to_arrow())

    assert restored.to_wkt() == source.to_wkt()
    assert restored.crs is not None
    assert restored.crs.same_as(source.crs, mode='ignore_axis_order')


def test_geoarrow_extension_types_and_arrays_pickle_round_trip() -> None:
    values = gm.points([1.0, 2.0], [3.0, 4.0], space=gm.Space(crs=4326, epoch=2020.0))
    arrow = values.to_arrow()
    restored_type = pickle.loads(pickle.dumps(arrow.type))
    restored_array = pickle.loads(pickle.dumps(arrow))

    assert restored_type == arrow.type
    assert restored_array == arrow
    assert restored_array.type == arrow.type
    assert arrow_geometries(restored_array).crs.to_epsg() == 4326
    assert arrow_geometries(restored_array).epoch == 2020.0


@pytest.mark.parametrize(
    ('metadata', 'match'),
    [
        pytest.param(b'{bad', 'invalid GeoArrow extension metadata', id='invalid-json'),
        pytest.param(
            b'{"crs": 123}', 'crs must be a string or object', id='wrong-crs-type'
        ),
        pytest.param(
            b'{"crs": "EPSG:NOPE"}', 'invalid GeoArrow extension metadata', id='bad-crs'
        ),
        pytest.param(
            b'{"epoch": "2020"}', 'epoch must be a number', id='wrong-epoch-type'
        ),
        pytest.param(b'[]', 'expected a JSON object', id='non-object-root'),
        # spherical is a supported curve model, including for point-only columns
        pytest.param(b'{"edges":"bogus"}', 'unknown edges value', id='unknown-edges'),
        pytest.param(
            b'{"crs_type":"bogus"}', 'unknown crs_type', id='unknown-crs-type'
        ),
        pytest.param(b'{"crs_type":null}', 'unknown crs_type', id='null-crs-type'),
        pytest.param(
            b'{"crs":"opaque","crs_type":"srid"}',
            'requires out-of-band CRS resolution',
            id='opaque-srid',
        ),
    ],
)
def test_from_arrow_malformed_geoarrow_metadata_is_tagged_parse_error(
    metadata: bytes, match: str
) -> None:
    storage = pa.StructArray.from_arrays(
        [pa.array([0.0]), pa.array([0.0])], names=['x', 'y']
    )
    field = pa.field(
        'geometry',
        storage.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': metadata,
        },
    )
    table = pa.Table.from_arrays([storage], schema=pa.schema([field]))
    with pytest.raises(gm.ParseError, match=match) as excinfo:
        arrow_geometries(table)
    assert excinfo.value.format == 'geoarrow'


def test_from_arrow_rejects_private_crs_definition_that_conflicts_with_projjson() -> (
    None
):
    storage = pa.StructArray.from_arrays(
        [pa.array([0.0]), pa.array([0.0])], names=['x', 'y']
    )
    metadata = _json.dumps({
        'crs': gm.CRS(4326).to_projjson(as_dict=True),
        'crs_type': 'projjson',
        'gometry:crs_definition': 'EPSG:3857',
    }).encode()
    field = pa.field(
        'geometry',
        storage.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': metadata,
        },
    )
    table = pa.Table.from_arrays([storage], schema=pa.schema([field]))

    with pytest.raises(gm.ParseError, match='gometry:crs_definition conflicts'):
        arrow_geometries(table)


def test_from_arrow_keeps_standard_only_geoarrow_crs_fallback() -> None:
    source = gm.points([1.0], [2.0], space=gm.Space(crs=4326))
    source_crs = source.crs
    assert source_crs is not None
    arrow = source.to_arrow()
    metadata = _json.loads(arrow.type.__arrow_ext_serialize__())
    metadata.pop('gometry:crs_definition', None)
    field = pa.field(
        'geometry',
        arrow.storage.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': _json.dumps(metadata).encode(),
        },
    )
    table = pa.Table.from_arrays([arrow.storage], schema=pa.schema([field]))

    restored = arrow_geometries(table)

    assert restored.crs is not None
    assert restored.crs.same_as(source_crs, mode='ignore_axis_order')
    assert restored.crs.definition != source_crs.definition


def test_geoarrow_spherical_edges_preserve_space_for_points_and_lines() -> None:
    """A spherical edge declaration remains in Space even for point columns."""
    point_storage = pa.StructArray.from_arrays(
        [pa.array([0.0]), pa.array([0.0])], names=['x', 'y']
    )
    point_field = pa.field(
        'geometry',
        point_storage.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': b'{"crs":"OGC:CRS84","edges":"spherical"}',
        },
    )
    point_table = pa.Table.from_arrays([point_storage], schema=pa.schema([point_field]))
    points = arrow_geometries(point_table)
    assert points.to_wkt() == ['POINT (0 0)']
    assert points.space.model == 'spherical'

    # linestring: list of point structs
    coord = pa.struct([('x', pa.float64()), ('y', pa.float64())])
    line_storage = pa.array(
        [[(0.0, 0.0), (1.0, 1.0)]],
        type=pa.list_(coord),
    )
    line_field = pa.field(
        'geometry',
        line_storage.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.linestring',
            b'ARROW:extension:metadata': b'{"crs":"OGC:CRS84","edges":"spherical"}',
        },
    )
    line_table = pa.Table.from_arrays([line_storage], schema=pa.schema([line_field]))
    lines = arrow_geometries(line_table)
    assert lines.space.model == 'spherical'
    encoded = lines.to_arrow()
    metadata = _json.loads(encoded.type.__arrow_ext_serialize__())
    assert metadata['edges'] == 'spherical'
    assert arrow_geometries(encoded).space == lines.space


def test_geoarrow_type_and_field_edge_models_must_agree() -> None:
    space = gm.Space(crs=4326, model='spherical')
    source = gm.GeometryArray(
        [gm.LineString([(0, 0), (1, 1)], space=space)], space=space
    ).to_arrow()
    field = pa.field(
        'geometry',
        source.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.linestring',
            b'ARROW:extension:metadata': b'{"crs":"OGC:CRS84","edges":"planar"}',
        },
    )
    table = pa.Table.from_arrays([source], schema=pa.schema([field]))

    with pytest.raises(gm.ParseError, match='conflicting GeoArrow extension metadata'):
        arrow_geometries(table)


def test_reserved_extension_name_must_be_utf8_on_all_arrow_frontends() -> None:
    storage = pa.StructArray.from_arrays(
        [pa.array([0.0]), pa.array([0.0])], names=['x', 'y']
    )
    field = pa.field(
        'geometry', storage.type, metadata={b'ARROW:extension:name': b'\xff'}
    )
    table = pa.Table.from_arrays([storage], schema=pa.schema([field]))
    batch = table.to_batches()[0]
    for source in (table, _ArrowCStreamOnly(table), _ArrowCArrayOnly(batch)):
        with pytest.raises(
            gm.ParseError, match='extension name metadata is not UTF-8'
        ) as exc:
            arrow_geometries(source)
        assert exc.value.format == 'geoarrow'


def test_python_arrow_metadata_frame_matches_rust_boundary_rules() -> None:
    from gometry import _arrow as gometry_arrow

    # Python adapter now delegates to the native GeoArrow metadata parser —
    # accept/reject and messages match the from_arrow boundary.
    assert gometry_arrow._metadata_frame(b'{"crs":"EPSG:4326"}') == (
        'EPSG:4326',
        None,
        'planar',
    )
    assert gometry_arrow._metadata_frame(b'{"crs":"EPSG:4326","epoch":-0.0}') == (
        'EPSG:4326',
        0.0,
        'planar',
    )
    assert gometry_arrow._metadata_frame(b'{"edges":"spherical"}') == (
        None,
        None,
        'spherical',
    )
    with pytest.raises(ValueError, match='crs must be a string or object'):
        gometry_arrow._metadata_frame(b'{"crs":123}')
    with pytest.raises(ValueError, match='invalid GeoArrow extension metadata'):
        # Non-standard Python ``Infinity`` token is not valid JSON for serde.
        gometry_arrow._metadata_frame(b'{"crs":"EPSG:4326","epoch":Infinity}')
    with pytest.raises(
        gm.ParseError,
        match=r'^invalid GeoArrow extension metadata: a coordinate epoch requires a CRS in the complete Space$',
    ) as exc:
        gometry_arrow._metadata_frame(b'{"epoch":2020.0}')
    assert exc.value.format == 'geoarrow'
    with pytest.raises(
        gm.ParseError,
        match=r'^invalid GeoArrow extension metadata: a coordinate epoch is not admitted for CRS EPSG:2180; remove epoch= or transform to a CRS that admits coordinate epochs first$',
    ):
        gometry_arrow._metadata_frame(b'{"crs":"EPSG:2180","epoch":2020.0}')
    with pytest.raises(ValueError, match='JSON object'):
        gometry_arrow._metadata_frame(b'[]')
    with pytest.raises(
        ValueError, match=r'edges "vincenty".*not a supported Space model'
    ):
        gometry_arrow._metadata_frame(b'{"edges":"vincenty"}')
    with pytest.raises(gm.ParseError, match='require a geographic CRS') as exc:
        gometry_arrow._metadata_frame(b'{"crs":"EPSG:3857","edges":"spherical"}')
    assert exc.value.format == 'geoarrow'
    with pytest.raises(ValueError, match='unknown crs_type'):
        gometry_arrow._metadata_frame(b'{"crs_type":"bogus"}')
    with pytest.raises(ValueError, match='unknown crs_type'):
        gometry_arrow._metadata_frame(b'{"crs_type":null}')
    with pytest.raises(ValueError, match='out-of-band CRS resolution'):
        gometry_arrow._metadata_frame(b'{"crs":"opaque","crs_type":"srid"}')


@pytest.mark.parametrize('epoch', [True, '2020'])
def test_python_arrow_metadata_frame_rejects_non_numeric_epoch(epoch: object) -> None:
    from gometry import _arrow as gometry_arrow

    metadata = _json.dumps({'crs': 'EPSG:4326', 'epoch': epoch}).encode()
    with pytest.raises(ValueError, match='epoch must be a number'):
        gometry_arrow._metadata_frame(metadata)


class _ArrowCStreamOnly:
    """Pure `__arrow_c_stream__` frontend — no type/chunks/column_names/read_all."""

    def __init__(self, value: object) -> None:
        self._value = value

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        return self._value.__arrow_c_stream__(requested_schema)  # type: ignore[attr-defined]


class _ArrowCArrayOnly:
    """Pure `__arrow_c_array__` frontend — forces capsule path."""

    def __init__(self, value: object) -> None:
        self._value = value

    def __arrow_c_array__(self, requested_schema: object | None = None) -> object:
        return self._value.__arrow_c_array__(requested_schema)  # type: ignore[attr-defined]


def _conflicted_point_table() -> Any:
    """ExtensionType CRS=4326 + empty field extension metadata (semantic conflict)."""
    arr = gm.points([1.0], [2.0], space=gm.Space(crs=4326)).to_arrow()
    field = pa.field(
        'geometry',
        arr.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': b'{}',
        },
    )
    return pa.Table.from_arrays([arr], schema=pa.schema([field]))


def _pure_stream_freevar(carrier: object) -> object:
    """Objective-style pure protocol: free/global carrier, no wrapper attrs."""

    class S:
        def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
            return carrier.__arrow_c_stream__(requested_schema)  # type: ignore[attr-defined]

    return S()


def _pure_array_freevar(carrier: object) -> object:
    """Pure `__arrow_c_array__` with free/global carrier (no `_value` attr)."""

    class A:
        def __arrow_c_array__(self, requested_schema: object | None = None) -> object:
            return carrier.__arrow_c_array__(requested_schema)  # type: ignore[attr-defined]

    return A()


def _arrow_frontends(table: Any) -> list[tuple[str, object]]:
    """PyArrow-direct, pure stream, pure array — the D07 three-frontend matrix."""
    batch = table.to_batches()[0]
    return [
        ('pyarrow-direct', table),
        ('arrow-c-stream-attr', _ArrowCStreamOnly(table)),
        ('arrow-c-stream-freevar', _pure_stream_freevar(table)),
        ('arrow-c-array-attr', _ArrowCArrayOnly(batch)),
        ('arrow-c-array-freevar', _pure_array_freevar(batch)),
    ]


@pytest.mark.parametrize('c_stream', [False, True])
def test_arrow_column_keeps_its_space_across_decoded_batches(c_stream: bool) -> None:
    space = gm.Space(crs=4326, epoch=2021.5, model='spherical')
    first = gm.points([1.0], [2.0], space=space).to_arrow(encoding='wkb')
    second = gm.points([3.0], [4.0], space=space).to_arrow(encoding='wkb')
    column = pa.chunked_array([first, second])
    if c_stream:
        table = pa.table({'geometry': column})
        restored = arrow_geometries(_ArrowCStreamOnly(table))
    else:
        restored = arrow_geometries(column)

    assert restored.space == space
    assert restored.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']


def test_from_arrow_rejects_extension_type_vs_field_metadata_conflict_pyarrow_paths() -> (
    None
):
    """D07: dual-source conflict raises on PyArrow-direct / read_all (both carriers visible).

    Pure Arrow-C capsule/stream paths trust the exported schema after collapse
    (field wins) — dual-source reconcilation is not invented by walking wrapper
    freevars/globals (R05).
    """
    table = _conflicted_point_table()
    match = 'conflicting GeoArrow extension metadata'
    with pytest.raises(gm.ParseError, match=match) as direct:
        arrow_geometries(table)
    assert direct.value.format == 'geoarrow'

    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
    with pytest.raises(gm.ParseError, match=match):
        arrow_geometries(reader)

    empty_reader = pa.RecordBatchReader.from_batches(table.schema, [])
    with pytest.raises(gm.ParseError, match=match):
        arrow_geometries(empty_reader)

    arr = table.column(0).chunk(0)
    mismatch = pa.field(
        'geometry',
        arr.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': b'{"crs":"EPSG:3857"}',
        },
    )
    mismatch_table = pa.Table.from_arrays([arr], schema=pa.schema([mismatch]))
    with pytest.raises(gm.ParseError, match=match):
        arrow_geometries(mismatch_table)
    with pytest.raises(gm.ParseError, match=match):
        arrow_geometries(
            pa.RecordBatchReader.from_batches(
                mismatch_table.schema, mismatch_table.to_batches()
            )
        )

    # Pure C of the same dual-source table trusts the collapsed export (field
    # wins: empty field metadata → CRS-free). Coordinates still import.
    batch = table.to_batches()[0]
    pure_c = arrow_geometries(_ArrowCArrayOnly(batch))
    assert pure_c.crs is None
    assert pure_c.to_wkt() == ['POINT (1 2)']
    pure_stream = arrow_geometries(_pure_stream_freevar(table))
    assert pure_stream.crs is None
    assert pure_stream.to_wkt() == ['POINT (1 2)']

    # Capsule of the bare ExtensionArray still has only ExtensionType (no field).
    bare = gm.points([1.0], [2.0], space=gm.Space(crs=4326)).to_arrow()
    assert arrow_geometries(bare).crs.to_epsg() == 4326
    assert arrow_geometries(_ArrowCArrayOnly(bare)).crs.to_epsg() == 4326
    assert arrow_geometries(_pure_array_freevar(bare)).crs.to_epsg() == 4326


def test_from_arrow_honest_capsule_ignores_unrelated_conflicted_globals() -> None:
    """R05: pure C export of GOOD must not inherit conflicts from BAD in scope.

    An honest provider returns only GOOD's capsules. An untaken branch merely
    *references* an unrelated dual-source-conflicted BAD table — that object is
    never exported and must not invent a ParseError.
    """
    good = gm.points([1.0], [2.0], space=gm.Space(crs=4326)).to_arrow()
    bad = _conflicted_point_table()

    class HonestArrayProvider:
        def __arrow_c_array__(self, requested_schema: object | None = None) -> object:
            if False:  # untaken — still a co_names global/free reference to BAD
                return bad.__arrow_c_array__(requested_schema)  # type: ignore[attr-defined]
            return good.__arrow_c_array__(requested_schema)  # type: ignore[attr-defined]

    class HonestStreamProvider:
        def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
            if False:
                return bad.__arrow_c_stream__(requested_schema)  # type: ignore[attr-defined]
            return pa.table({'geometry': good}).__arrow_c_stream__(requested_schema)

    for provider in (HonestArrayProvider(), HonestStreamProvider()):
        restored = arrow_geometries(provider)
        assert restored.crs.to_epsg() == 4326
        assert restored.to_wkt() == ['POINT (1 2)']

    # Positive: when BAD itself is the PyArrow carrier, dual-source still errors.
    with pytest.raises(
        gm.ParseError, match='conflicting GeoArrow extension metadata'
    ) as exc:
        arrow_geometries(bad)
    assert exc.value.format == 'geoarrow'


def test_from_arrow_geoarrow_wkb_over_point_storage_same_verdict_all_frontends() -> (
    None
):
    """D07: geoarrow.wkb declared over point (struct) storage rejects on every frontend."""
    storage = pa.StructArray.from_arrays(
        [pa.array([1.0]), pa.array([2.0])], names=['x', 'y']
    )
    field = pa.field(
        'geometry',
        storage.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.wkb',
            b'ARROW:extension:metadata': b'{}',
        },
    )
    table = pa.Table.from_arrays([storage], schema=pa.schema([field]))
    match = 'geoarrow.wkb storage must be'
    errors: list[tuple[str, type[BaseException], str]] = []
    for frontend_id, frontend in _arrow_frontends(table):
        with pytest.raises(TypeError) as excinfo:
            arrow_geometries(frontend)
        errors.append((frontend_id, type(excinfo.value), str(excinfo.value)))
        assert match in str(excinfo.value), (frontend_id, excinfo.value)
    # Same exception class on every frontend (no silent accept / divergent type).
    classes = {cls for _, cls, _ in errors}
    assert len(classes) == 1, errors


def test_from_arrow_extension_only_and_field_only_crs_agree_across_frontends() -> None:
    """D07 positive: single-source CRS is preserved (no over-rejection)."""
    # ExtensionType-only (field metadata absent).
    arr = gm.points([1.0], [2.0], space=gm.Space(crs=4326)).to_arrow()
    table = pa.table({'geometry': arr})
    assert arrow_geometries(table).crs.to_epsg() == 4326
    assert arrow_geometries(arr).crs.to_epsg() == 4326
    assert arrow_geometries(_ArrowCArrayOnly(arr)).crs.to_epsg() == 4326
    assert arrow_geometries(_ArrowCStreamOnly(table)).crs.to_epsg() == 4326
    assert arrow_geometries(_pure_stream_freevar(table)).crs.to_epsg() == 4326
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
    assert arrow_geometries(reader).crs.to_epsg() == 4326

    # Field-metadata-only (no ExtensionType wrapper).
    storage = pa.StructArray.from_arrays(
        [pa.array([1.0]), pa.array([2.0])], names=['x', 'y']
    )
    field = pa.field(
        'geometry',
        storage.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': b'{"crs":"EPSG:4326"}',
        },
    )
    field_table = pa.Table.from_arrays([storage], schema=pa.schema([field]))
    assert arrow_geometries(field_table).crs.to_epsg() == 4326
    assert arrow_geometries(_ArrowCStreamOnly(field_table)).crs.to_epsg() == 4326
    assert arrow_geometries(_pure_stream_freevar(field_table)).crs.to_epsg() == 4326
    field_reader = pa.RecordBatchReader.from_batches(
        field_table.schema, field_table.to_batches()
    )
    assert arrow_geometries(field_reader).crs.to_epsg() == 4326
    assert arrow_geometries(field_table).to_wkt() == ['POINT (1 2)']

    # Agreeing dual sources (same CRS) must not reject on any frontend.
    agree = pa.field(
        'geometry',
        arr.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': b'{"crs":"EPSG:4326"}',
        },
    )
    agree_table = pa.Table.from_arrays([arr], schema=pa.schema([agree]))
    assert arrow_geometries(agree_table).crs.to_epsg() == 4326
    assert arrow_geometries(_ArrowCStreamOnly(agree_table)).crs.to_epsg() == 4326
    assert arrow_geometries(_pure_stream_freevar(agree_table)).crs.to_epsg() == 4326


def test_from_arrow_accepts_operationally_equivalent_extension_crs_labels() -> None:
    """Frame agreement is semantic even when producers choose axis aliases."""
    values = gm.points([1.0], [2.0], space=gm.Space(crs=4326))
    arrow = values.to_arrow()
    field = pa.field(
        'geometry',
        arrow.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': _json.dumps({
                'crs': gm.CRS('OGC:CRS84').to_projjson(as_dict=True)
            }).encode(),
        },
    )
    table = pa.Table.from_arrays([arrow], schema=pa.schema([field]))

    restored = arrow_geometries(table)
    assert restored.crs.to_epsg() == 4326
    assert restored.to_wkt() == ['POINT (1 2)']


def test_from_arrow_plain_stream_preserves_crs() -> None:
    """D07 positive: plain crs=4326 through pure stream keeps EPSG:4326."""
    table = pa.table({
        'geometry': gm.points([1.0], [2.0], space=gm.Space(crs=4326)).to_arrow()
    })
    assert arrow_geometries(_pure_stream_freevar(table)).crs.to_epsg() == 4326
    assert arrow_geometries(_ArrowCStreamOnly(table)).crs.to_epsg() == 4326
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
    assert arrow_geometries(reader).crs.to_epsg() == 4326


def test_from_arrow_empty_and_zero_batch_preserve_crs_epoch() -> None:
    """D07 positive: empty/zero-chunk framed readers keep CRS+epoch (no over-rejection)."""
    arr = gm.points([1.0], [2.0], space=gm.Space(crs=4326, epoch=2020.0)).to_arrow()
    table = pa.table({'geometry': arr})
    full = arrow_geometries(table)
    assert full.crs.to_epsg() == 4326
    assert full.epoch == 2020.0

    empty_reader = pa.RecordBatchReader.from_batches(table.schema, [])
    empty = arrow_geometries(empty_reader)
    assert len(empty) == 0
    assert empty.crs.to_epsg() == 4326
    assert empty.epoch == 2020.0

    empty_table = table.slice(0, 0)
    via_stream = arrow_geometries(_pure_stream_freevar(empty_table))
    assert len(via_stream) == 0
    assert via_stream.crs.to_epsg() == 4326
    assert via_stream.epoch == 2020.0

    empty_arr = arr.slice(0, 0)
    via_arr = arrow_geometries(empty_arr)
    assert len(via_arr) == 0
    assert via_arr.crs.to_epsg() == 4326
    assert via_arr.epoch == 2020.0


def test_python_arrow_extension_type_rejects_epoch_without_crs() -> None:
    from gometry import _arrow as gometry_arrow

    with pytest.raises(
        ValueError,
        match=r'^invalid GeoArrow extension metadata: a coordinate epoch requires a CRS in the complete Space$',
    ):
        gometry_arrow._extension_type(cast('Any', pa), 'geoarrow.point', None, 2020.0)
    with pytest.raises(ValueError, match='epoch must be finite'):
        gometry_arrow._extension_type(
            cast('Any', pa), 'geoarrow.point', 'EPSG:4326', math.inf
        )


def test_arrow_missing_pyarrow_error_names_install_extra() -> None:
    code = """
import builtins
import gometry._arrow as arrow

real_import = builtins.__import__
def blocked_import(name, *args, **kwargs):
    if name == 'pyarrow' or name.startswith('pyarrow.'):
            raise ModuleNotFoundError("No module named 'pyarrow'", name='pyarrow')
    return real_import(name, *args, **kwargs)

builtins.__import__ = blocked_import
try:
    arrow._pyarrow()
except ModuleNotFoundError as error:
    assert "'gometry[arrow]'" in str(error)
else:
    raise AssertionError('missing pyarrow should fail')
"""
    subprocess.run([sys.executable, '-c', code], check=True)


@pytest.mark.parametrize(
    'values',
    [
        [gm.Point(float(i), float(-i)) for i in range(12)],
        [gm.LineString([(float(i), 0.0), (float(i + 1), 1.0)]) for i in range(12)],
        [gm.box(float(i), 0.0, float(i + 1), 1.0) for i in range(12)],
    ],
)
def test_multichunk_packed_arrow_import_preserves_all_rows(
    values: list[object],
) -> None:
    arrow = gm.GeometryArray(values).to_arrow()
    chunks = pa.chunked_array([arrow.slice(0, 3), arrow.slice(3, 4), arrow.slice(7, 5)])
    restored = arrow_geometries(chunks, crs=None)
    assert restored.to_wkt() == gm.GeometryArray(values).to_wkt()


def test_binary_view_wkb_import_handles_inline_and_external_rows() -> None:
    if not hasattr(pa, 'binary_view'):
        pytest.skip('pyarrow has no binary_view type')
    # Empty GeometryCollection WKB is 9 bytes (< 12-byte BinaryView inline
    # threshold); Point/LineString WKB is external. Both paths must work.
    empty_gc = gm.from_wkt('GEOMETRYCOLLECTION EMPTY')
    assert len(empty_gc.to_wkb()) == 9
    values = gm.GeometryArray([
        empty_gc,
        gm.Point(1, 2),
        gm.LineString([(0, 0), (1, 1), (2, 2)]),
    ])
    from gometry._arrow import GEOARROW_WKB, _extension_type_from_storage

    storage = pa.array(values.to_wkb(), type=pa.binary_view())
    arrow = pa.ExtensionArray.from_storage(
        _extension_type_from_storage(pa, GEOARROW_WKB, storage.type, None, None),
        storage,
    )
    restored = arrow_geometries(arrow, crs=None)
    assert restored.to_wkt() == values.to_wkt()
