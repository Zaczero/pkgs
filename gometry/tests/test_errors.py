"""Public exception recovery categories, structured context, and pickling."""

from __future__ import annotations

import base64
import inspect
import math
import pickle
import struct
from functools import partial

import gometry as gm
import pytest

# Keep the assertions below compact while exercising the canonical top-level
# exception classes; there is deliberately no public ``gometry.errors`` module.
errors = gm

HIERARCHY = {
    'GeometryError': ValueError,
    'InvalidGeometryError': errors.GeometryError,
    'GeometryTypeError': TypeError,
    'CRSError': errors.GeometryError,
    'CRSMismatchError': errors.CRSError,
    'TransformError': errors.CRSError,
    'ParseError': errors.GeometryError,
    'RepresentabilityError': OverflowError,
    'ResourceLimitError': RuntimeError,
}


def test_hierarchy_bases_identity_and_module() -> None:
    for name, base in HIERARCHY.items():
        cls = getattr(errors, name)
        assert cls.__bases__ == (base,)
        assert getattr(gm, name) is cls
        assert cls.__module__ == 'gometry'
        assert cls.__doc__
    assert issubclass(errors.GeometryTypeError, TypeError)
    assert not issubclass(errors.GeometryTypeError, ValueError)
    assert not issubclass(errors.ResourceLimitError, errors.GeometryError)
    assert issubclass(errors.AccuracyWarning, UserWarning)
    assert not issubclass(errors.AccuracyWarning, errors.GeometryError)


def test_opaque_allowlist_exceptions_keep_their_inherited_constructor_family() -> None:
    from stubconfig import UNINSPECTABLE_ALLOWLIST

    def inherits_constructor(cls: type) -> bool:
        base = cls.__base__
        return (
            '__init__' not in cls.__dict__
            and '__new__' not in cls.__dict__
            and cls.__init__ is base.__init__
            and cls.__new__ is base.__new__
        )

    assert UNINSPECTABLE_ALLOWLIST.keys() == {*HIERARCHY, 'AccuracyWarning'}
    for name, reason in UNINSPECTABLE_ALLOWLIST.items():
        assert reason.strip(), name
        assert inherits_constructor(getattr(gm, name)), name

    class OpaqueSignature(type):
        @property
        def __signature__(cls):
            raise ValueError('constructor signature is opaque')

    class CustomOpaqueError(ValueError, metaclass=OpaqueSignature):
        def __init__(self, message: str) -> None:
            self.message = message

    with pytest.raises(ValueError, match='constructor signature is opaque'):
        inspect.signature(CustomOpaqueError)
    assert not inherits_constructor(CustomOpaqueError)


@pytest.mark.parametrize(
    ('payload', 'position'),
    [
        (b'\x01', 1),
        (b'\x01\x01\x00\x00\x00', 5),
        (b'\x01\x01\x00\x00\x00' + struct.pack('<d', 1.0), 13),
        (b'\x01\x01\x00\x00\x00' + struct.pack('<dd', 1.0, 2.0) + b'xx', 21),
        (b'\x07', 1),
        (b'\x01\x63\x00\x00\x00', 5),
    ],
)
def test_parse_position_tracks_wkb_cursor(payload: bytes, position: int) -> None:
    with pytest.raises(errors.ParseError) as excinfo:
        gm.from_wkb(payload)
    assert excinfo.value.position == position


def test_structured_error_defaults_and_parse_position() -> None:
    assert errors.GeometryError('x').code is None
    assert errors.InvalidGeometryError('x').code is None
    assert errors.ResourceLimitError('x').code is None
    assert errors.ResourceLimitError('x').limit is None
    assert errors.ParseError('x').position is None
    assert errors.GeometryTypeError('x').expected is None
    assert errors.TransformError('x').source is None
    with pytest.raises(errors.ParseError) as json_error:
        gm.from_geojson('{')
    assert json_error.value.position is None


@pytest.mark.parametrize(
    ('text', 'position'),
    [
        ('POINT (1)', 8),
        ('POINT (1 bad)', 9),
        ('POINT M (1 2 bad)', 13),
        ('POINT Q (1 2)', 6),
        ('POINT (1 2) garbage', 12),
        ('POLYGON ((0 0, 1 bad, 2 2, 0 0))', 17),
        ('GEOMETRYCOLLECTION (POINT (0 0), POINT (1 bad))', 42),
        ('GEOMETRYCOLLECTION (POINT (0 0), POINT (é bad))', 40),
    ],
)
def test_wkt_position_is_detected_utf8_byte_offset(text: str, position: int) -> None:
    with pytest.raises(errors.ParseError) as excinfo:
        gm.from_wkt(text)
    assert excinfo.value.position == position


def test_ewkt_position_includes_prefix_for_each_parser_ingress() -> None:
    text = 'SRID=4326;POINT (1 bad)'
    for parse in (gm.from_wkt, lambda value: gm.from_wkt([value]), gm.require):
        with pytest.raises(errors.ParseError) as excinfo:
            parse(text)
        assert excinfo.value.position == 19


def test_axis_conflict_position_points_to_the_child_tag() -> None:
    text = 'GEOMETRYCOLLECTION Z (POINT M (1 2 3))'
    with pytest.raises(errors.ParseError) as excinfo:
        gm.from_wkt(text)
    assert excinfo.value.position == 28


def test_exceptions_pickle() -> None:
    for name in HIERARCHY:
        error = getattr(errors, name)('boom')
        clone = pickle.loads(pickle.dumps(error))
        assert type(clone) is type(error)
        assert str(clone) == 'boom'


def test_resource_failure_preserves_recovery_fields_and_row_through_pickle() -> None:
    lines = gm.GeometryArray([None, gm.LineString([(0, 0), (1, 0)])])
    with pytest.raises(gm.ResourceLimitError, match='segmentize') as raised:
        lines.segmentize(float.fromhex('0x0.0000000000001p-1022'))
    error = raised.value
    assert isinstance(error, RuntimeError)
    assert not isinstance(error, ValueError)
    assert error.code == 'output_limit'
    assert error.operation == 'segmentize'
    assert error.parameter == 'max_length'
    assert error.produced > error.limit
    assert error.__notes__ == ['while processing array element 1']
    clone = pickle.loads(pickle.dumps(error))
    assert type(clone) is gm.ResourceLimitError
    assert clone.__dict__ == error.__dict__


def test_invalid_geometry_error_on_structural_rules() -> None:
    with pytest.raises(
        errors.InvalidGeometryError, match='x must be finite'
    ) as excinfo:
        gm.Point(float('nan'), 0)
    assert type(excinfo.value) is errors.InvalidGeometryError
    with pytest.raises(
        errors.InvalidGeometryError, match='at least three coordinates'
    ) as excinfo:
        gm.Polygon([(0, 0), (1, 1)])
    assert type(excinfo.value) is errors.InvalidGeometryError
    with pytest.raises(errors.InvalidGeometryError, match='same length') as excinfo:
        gm.LineString(x=[0.0, 1.0], y=[0.0])
    assert type(excinfo.value) is errors.InvalidGeometryError


def test_geometry_type_error_on_wrong_kind() -> None:
    line_only = gm.box(0, 0, 1, 1)
    with pytest.raises(errors.GeometryTypeError, match='LineString'):
        line_only.line_locate(gm.Point(0, 0))
    with pytest.raises(TypeError):
        line_only.line_interpolate(0.5)
    with pytest.raises(errors.GeometryTypeError) as excinfo:
        line_only.line_interpolate(0.5)
    assert not isinstance(excinfo.value, ValueError)
    # Empty-point ordinate access is an AttributeError so `match Point(x, y)`
    # patterns FAIL (per the match protocol) instead of raising mid-match.
    with pytest.raises(AttributeError, match='empty point'):
        _ = gm.from_wkt('POINT EMPTY').x


def test_crs_error_on_invalid_crs() -> None:
    with pytest.raises(errors.CRSError, match='cannot create CRS'):
        gm.CRS('not-a-crs')
    with pytest.raises(errors.CRSError, match='re-tag'):
        gm.Point(0, 0, space=gm.Space(crs=4326)).with_space(
            gm.Point(0, 0, space=gm.Space(crs=4326)).space.__replace__(
                crs=3857,
            )
        )


def test_crs_mismatch_error_on_index_frame_guard() -> None:
    index = gm.SpatialIndex(gm.GeometryArray([gm.Point(0.5, 0.5)]))
    with pytest.raises(
        errors.CRSMismatchError, match='requires matching CRS metadata'
    ) as query:
        index.query(gm.box(0, 0, 1, 1, space=gm.Space(crs=4326)))
    assert (
        query.value.field,
        query.value.left,
        query.value.right,
        query.value.index,
    ) == ('crs', None, 'EPSG:4326', None)
    with pytest.raises(errors.CRSMismatchError, match='requires matching CRS metadata'):
        index.insert(gm.Point(1, 1, space=gm.Space(crs=4326)))


def test_direct_frame_mismatch_paths_keep_structured_attributes() -> None:
    bare = gm.GeometryArray([gm.Point(0, 0)])
    tagged = gm.GeometryArray([gm.Point(1, 1, space=gm.Space(crs=4326))])
    with pytest.raises(gm.CRSMismatchError) as concat:
        bare.concat(tagged)
    assert (
        concat.value.field,
        concat.value.left,
        concat.value.right,
        concat.value.index,
    ) == ('crs', None, 'EPSG:4326', 1)


def test_require_reports_required_then_actual_for_whole_space_and_fields() -> None:
    point = gm.Point(0, 0, space=gm.Space(crs=3857, epoch=2010))
    for value, row in (
        (point, None),
        (gm.GeometryArray([point]), None),
        ([None, point], 1),
    ):
        for kwargs in ({'crs': 4326}, {'space': gm.Space(crs=4326)}):
            with pytest.raises(gm.CRSMismatchError, match='expected CRS') as crs:
                gm.require(value, **kwargs)
            error = crs.value
            assert (error.field, error.left, error.right) == (
                'crs',
                'EPSG:4326',
                'EPSG:3857',
            )
            assert error.row == error.index == row

        for kwargs in ({'epoch': 2020}, {'space': gm.Space(crs=3857, epoch=2020)}):
            with pytest.raises(
                gm.CRSMismatchError, match='expected coordinate epoch'
            ) as epoch:
                gm.require(value, **kwargs)
            error = epoch.value
            assert (error.field, error.left, error.right) == ('epoch', 2020, 2010)
            assert error.row == error.index == row

    # Omitting a field leaves it unconstrained; a complete Space asserts absence.
    assert gm.require(point, crs=3857).space == point.space
    with pytest.raises(gm.CRSMismatchError) as missing:
        gm.require(point, space=gm.Space(crs=3857))
    assert (missing.value.field, missing.value.left, missing.value.right) == (
        'epoch',
        None,
        2010,
    )
    with pytest.raises(gm.CRSMismatchError) as bare:
        gm.require(point, space=gm.Space())
    assert (bare.value.field, bare.value.left, bare.value.right) == (
        'crs',
        None,
        'EPSG:3857',
    )
    geographic = gm.Point(1, 2, space=gm.Space(crs=4326))
    assert (
        gm.require(geographic, space=gm.Space(crs='OGC:CRS84')).space
        == geographic.space
    )


def test_require_checks_model_even_on_a_declared_missing_row() -> None:
    chart = gm.Space(crs=4326, model='chart')
    feature = {
        'type': 'Feature',
        'geometry': None,
        'properties': {},
        'crs': {'type': 'name', 'properties': {'name': 'EPSG:4326'}},
    }

    def rows(value):
        yield None
        yield value
        raise AssertionError('read past a conflicting model')

    for value in (
        gm.Point(1, 2, space=gm.Space(crs=4326)),
        feature,
        '{"type":"Feature","geometry":null,"properties":{}}',
    ):
        for kwargs in ({'model': 'chart'}, {'space': chart}):
            with pytest.raises(
                gm.GeometryError, match='expected model chart, got planar'
            ) as caught:
                gm.require(rows(value), **kwargs)
            error = caught.value
            assert (error.code, error.operation, error.row) == (
                'model_mismatch',
                'require',
                1,
            )

    assert gm.require([None, gm.Feature(None)], space=chart).space == chart


def test_crs_mismatch_error_on_frame_conflicts() -> None:
    tagged = gm.Point(1, 1, space=gm.Space(crs=4326))
    bare = gm.box(0, 0, 2, 2)
    with pytest.raises(errors.CRSMismatchError, match='matching CRS metadata'):
        gm.contains(bare, tagged)
    with pytest.raises(
        errors.CRSMismatchError,
        match=r'GeometryArray requires matching CRS metadata:.*EPSG:4326.*EPSG:3857',
    ):
        gm.GeometryArray([tagged, gm.Point(0, 0, space=gm.Space(crs=3857))])
    epoch = gm.Point(0, 0, space=gm.Space(crs=4326, epoch=2020.5))
    with pytest.raises(errors.CRSMismatchError, match='coordinate epoch'):
        gm.distance(tagged, epoch)


def test_epoch_without_crs_is_a_crs_error_not_a_mismatch() -> None:
    with pytest.raises(
        errors.CRSError,
        match=r'^a coordinate epoch requires a CRS in the complete Space$',
    ) as raised:
        gm.Point(0, 0, space=gm.Space(epoch=2020.0))
    assert not isinstance(raised.value, errors.CRSMismatchError)


def test_transform_error_on_transform_failures() -> None:
    with pytest.raises(errors.TransformError, match='finite Web Mercator') as excinfo:
        gm.Point(0, 90.0, space=gm.Space(crs=4326)).to_space(
            gm.Space(crs=3857, model='planar')
        )
    assert excinfo.value.source is None
    assert excinfo.value.target is None


def test_parse_error_on_malformed_input() -> None:
    with pytest.raises(errors.ParseError, match='invalid WKT'):
        gm.from_wkt('POINT (oops)')
    with pytest.raises(errors.ParseError, match='invalid WKB'):
        gm.from_wkb(b'\x00\x01\x02')
    with pytest.raises(errors.ParseError, match='GeoJSON'):
        gm.from_geojson('{"type": "Nope"}')


def test_from_wkb_rejects_multipoint_members_with_mismatched_axes() -> None:
    payload = base64.b64decode(
        'AQQAAAACAAAAAQEAAEAA7e3t7e3t7e3t7e3t7e0BBAAAAAIAAAABAQAAAEDt7e3t7e3t7e3t7e3t7e3tAAEAAAAEAAAAAAAAAA=='
    )
    with pytest.raises(errors.ParseError, match='invalid WKB'):
        gm.from_wkb(payload)


def test_geometry_error_on_grid_parameters() -> None:
    square = gm.box(0, 0, 1, 1, space=gm.Space(crs=4326))
    with pytest.raises(errors.GeometryError, match='H3 resolution must be between'):
        gm.h3_cover(square, resolution=99)
    with pytest.raises(errors.GeometryError, match='S2 level'):
        gm.s2_cover(square, max_cells=4, min_level=99)
    with pytest.raises(errors.ParseError, match='invalid H3 cell token') as h3_info:
        gm.H3Cell('zzz')
    assert h3_info.value.format == 'h3'
    with pytest.raises(errors.ParseError, match='S2 cell id must be') as s2_info:
        gm.S2Cell(-1)
    assert s2_info.value.format == 's2'
    with pytest.raises(errors.ParseError, match='tile id must be') as tile_info:
        gm.Tile(2**64)
    assert tile_info.value.format == 'tile'


def test_geometry_error_on_cross_domain_parameters() -> None:
    with pytest.raises(errors.GeometryError, match='unknown buffer cap_style'):
        gm.Point(0, 0).buffer(1.0, cap_style='fancy')
    with pytest.raises(errors.GeometryError, match='tolerance'):
        gm.Point(0, 0).buffer(1.0, tolerance=-1)


def test_non_finite_scalar_parameters_carry_attrs() -> None:
    cases = [
        (lambda: gm.Point(0, 0).buffer(float('inf')), 'distance', float('inf')),
        (
            lambda: gm.LineString([(0, 0), (1, 0)]).offset_curve(float('inf')),
            'distance',
            float('inf'),
        ),
        (
            lambda: gm.LineString([(0, 0), (1, 0)]).interpolate_m(float('nan'), 1.0),
            'start_m',
            float('nan'),
        ),
        (
            lambda: gm.GeometryArray([gm.Point(0, 0)]).buffer([float('inf')]),
            'distance',
            float('inf'),
        ),
    ]
    for trigger, param, value in cases:
        with pytest.raises(
            errors.GeometryError, match=f'{param} must be finite'
        ) as excinfo:
            trigger()
        assert type(excinfo.value) is errors.GeometryError
        assert excinfo.value.param == param
        if math.isnan(value):
            assert math.isnan(excinfo.value.value)
        else:
            assert excinfo.value.value == value


def test_protocol_errors_stay_builtin() -> None:
    arr = gm.GeometryArray([gm.Point(0, 0)])
    with pytest.raises(IndexError):
        arr[5]
    with pytest.raises(TypeError, match='expected Geometry'):
        gm.union_all([1, 2])
    with pytest.raises(
        TypeError, match='element 0; strings parse via from_wkt/from_wkb/from_geojson'
    ):
        gm.GeometryCollection(['POINT (0 0)'])
    with pytest.raises(ValueError, match='not in array') as excinfo:
        arr.index(gm.Point(9, 9))
    assert not isinstance(excinfo.value, errors.GeometryError)


def test_parse_error_covers_content_violations() -> None:
    with pytest.raises(
        errors.ParseError, match='invalid WKT: coordinates must be finite'
    ):
        gm.from_wkt('POINT (NaN 0)')


def test_export_srid_without_epsg_is_crs_error() -> None:
    # CRS84 is a PostGIS wire alias (encodes as SRID 4326); a truly non-EPSG
    # non-alias CRS still raises CRSError.
    ewkb = gm.Point(0, 0, space=gm.Space(crs='OGC:CRS84')).to_wkb(srid='auto')
    assert gm.from_wkb(ewkb).crs == gm.CRS('EPSG:4326')
    with pytest.raises(
        errors.CRSError, match='EWKB SRID requires an EPSG-authority CRS'
    ):
        gm.Point(0, 0, space=gm.Space(crs='ESRI:102001')).to_wkb(srid='auto')


def test_from_arrow_rejects_non_arrow_objects() -> None:
    with pytest.raises(TypeError, match='expected a GeoArrow-encoded Arrow'):
        gm.from_arrow(object())


def test_from_arrow_rejects_bare_capsule_tuple() -> None:
    capsules = gm.points([1.0], [2.0]).__arrow_c_array__()
    with pytest.raises(TypeError, match='expected a GeoArrow-encoded Arrow'):
        gm.from_arrow(capsules)


def test_index_construction_frame_conflict() -> None:
    with pytest.raises(
        errors.CRSMismatchError,
        match=r'spatial index requires matching CRS metadata:.*None.*EPSG:4326',
    ):
        gm.SpatialIndex([gm.Point(0, 0), gm.Point(1, 1, space=gm.Space(crs=4326))])


def test_frechet_separates_kind_from_content() -> None:
    """Wrong KIND raises; empty CONTENT degrades to ``inf``, scalar and array."""
    line = gm.from_wkt('LINESTRING (0 0, 1 1)')
    with pytest.raises(errors.GeometryTypeError, match='Frechet distance requires'):
        gm.frechet_distance(gm.box(0, 0, 1, 1), line)
    polygon = gm.box(0, 0, 1, 1)
    with pytest.raises(errors.GeometryTypeError, match='Frechet distance requires'):
        gm.frechet_distance(polygon, polygon, densify=1e-12)
    assert gm.frechet_distance(gm.from_wkt('LINESTRING EMPTY'), line) == math.inf

    polygons = gm.GeometryArray([gm.box(0, 0, 1, 1), gm.box(1, 1, 2, 2)])
    with pytest.raises(errors.GeometryTypeError, match='Frechet distance requires'):
        gm.frechet_distance(polygons, polygons)
    empty_lines = gm.GeometryArray([gm.from_wkt('LINESTRING EMPTY'), line])
    assert gm.frechet_distance(empty_lines, empty_lines).tolist() == [math.inf, 0.0]


def test_frechet_empty_geographic_degrades_like_the_planar_lane() -> None:
    """The geodesic lane uses the same sentinel as the planar one.

    Domain validation still runs first — an out-of-domain latitude is a real
    error — but emptiness is total on both lanes.
    """
    empty = gm.from_wkt('LINESTRING EMPTY', crs=4326)
    line = gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=4326))
    assert gm.frechet_distance(empty, line) == math.inf
    assert gm.frechet_distance(line, empty) == math.inf


def test_parameter_coherence_is_geometry_error() -> None:
    tx, ty = gm.crs_transform(4326, 3857, [1.0], [2.0], t=[2020.0])
    assert tx.shape == ty.shape == (1,)
    with pytest.raises(errors.GeometryError, match='4-tuple or 6-tuple'):
        gm.crs_transform_bounds(4326, 3857, (0.0, 0.0, 1.0))


def test_unknown_tokens_suggest_the_closest_spelling() -> None:
    with pytest.raises(gm.GeometryError, match="did you mean 'flat'"):
        gm.box(0, 0, 1, 1).buffer(1, cap_style='flatt')
    with pytest.raises(gm.GeometryError, match="did you mean 'intersects'"):
        gm.SpatialIndex([gm.Point(0, 0)]).query(gm.Point(0, 0), predicate='intersect')
    with pytest.raises(gm.GeometryError, match="did you mean 'round'"):
        gm.box(0, 0, 1, 1).buffer(1, cap_style='rond')
    with pytest.raises(gm.GeometryError) as excinfo:
        gm.box(0, 0, 1, 1).buffer(1, cap_style='zzzzzz')
    assert 'did you mean' not in str(excinfo.value)
    # Short nonsense must not get a distance-2 suggestion (threshold is
    # (len/3).clamp(1, 2), not a floor of 2).
    with pytest.raises(gm.GeometryError) as short:
        gm.box(0, 0, 1, 1).simplify(1, method='xx')
    assert 'did you mean' not in str(short.value)
    assert str(short.value) == "unknown simplify method \"xx\"; expected 'vw' or 'dp'"
    with pytest.raises(gm.GeometryError) as short3:
        gm.box(0, 0, 1, 1).buffer(1, cap_style='zzz')
    assert 'did you mean' not in str(short3.value)


def test_unknown_token_suggestions_keep_public_error_shape() -> None:
    with pytest.raises(gm.GeometryError) as excinfo:
        gm.box(0, 0, 1, 1).buffer(1, cap_style=' flatt ')
    assert str(excinfo.value).startswith('unknown buffer cap_style " flatt "; ')
    assert "did you mean 'flat'?" in str(excinfo.value)

    with pytest.raises(gm.GeometryError) as empty:
        gm.box(0, 0, 1, 1).simplify(1, method='')
    assert 'did you mean' not in str(empty.value)


def test_web_mercator_projection_domain_error_has_transform_type() -> None:
    with pytest.raises(errors.TransformError) as excinfo:
        gm.Point(1e30, 1e30, space=gm.Space(crs=4326)).to_space(
            gm.Space(crs=3857, model='planar')
        )
    message = str(excinfo.value)
    assert 'finite Web Mercator projection domain' in message
    assert '1000000000000000' not in message
    assert 'e30' in message.lower() or 'e+30' in message.lower()


@pytest.mark.parametrize(
    ('reader', 'bad'), [(gm.from_wkt, 'POINT (oops)'), (gm.from_wkb, b'invalid')]
)
def test_streamed_parse_errors_keep_the_same_address_as_batch_errors(
    reader, bad
) -> None:
    rows = [None, bad]
    for values in (rows, iter(rows)):
        with pytest.raises(gm.ParseError) as caught:
            reader(values)
        assert caught.value.row == 1
        assert caught.value.__notes__ == ['while processing array element 1']


def test_array_operations_note_the_failing_row() -> None:
    with pytest.raises(gm.ParseError) as excinfo:
        gm.from_wkt(['POINT (0 0)', 'POINT (oops)'])
    assert excinfo.value.__notes__ == ['while processing array element 1']
    with pytest.raises(gm.GeometryTypeError) as excinfo2:
        gm.GeometryArray([
            gm.LineString([(0, 0), (1, 1)]),
            gm.Point(0, 0),
        ]).line_interpolate(0.5)
    assert excinfo2.value.__notes__ == ['while processing array element 1']
    with pytest.raises(gm.GeometryTypeError) as excinfo3:
        gm.frechet_distance(
            gm.GeometryArray([
                gm.from_wkt('LINESTRING (0 0, 1 1)'),
                gm.box(0, 0, 1, 1),
            ]),
            gm.from_wkt('LINESTRING (0 0, 1 1)'),
        )
    assert excinfo3.value.__notes__ == ['while processing array element 1']


def test_masked_array_error_note_uses_original_logical_row() -> None:
    values = gm.GeometryArray([None, gm.LineString([(0, 0), (1, 1)]), gm.Point(0, 0)])
    with pytest.raises(gm.GeometryTypeError) as excinfo:
        values.line_interpolate(0.5)
    assert excinfo.value.__notes__ == ['while processing array element 2']


def test_errors_carry_structured_attributes() -> None:
    with pytest.raises(gm.CRSMismatchError) as excinfo:
        gm.contains(gm.Point(0, 0), gm.Point(1, 1, space=gm.Space(crs=4326)))
    assert excinfo.value.field == 'crs'
    assert excinfo.value.right == 'EPSG:4326'
    assert excinfo.value.left is None
    with pytest.raises(gm.ParseError) as excinfo2:
        gm.from_wkt('POINT (bad)')
    assert excinfo2.value.format == 'wkt'
    codec_cases = [
        ('geohash', lambda: gm.GeohashCell('not-a-cell')),
        ('quadkey', lambda: gm.Tile('9')),
        ('polyline', lambda: gm.from_polyline('???')),
        ('pluscode', lambda: gm.pluscode_polygon('nope')),
        ('osm_shortlink', lambda: gm.osm_shortlink_location('ab!cd')),
    ]
    for expected, call in codec_cases:
        with pytest.raises(gm.ParseError) as info:
            call()
        assert info.value.format == expected
    with pytest.raises(gm.CRSMismatchError) as excinfo3:
        gm.union_all([gm.Point(0, 0), gm.Point(1, 1, space=gm.Space(crs=4326))])
    assert excinfo3.value.field == 'crs'
    assert excinfo3.value.right == 'EPSG:4326'
    assert gm.CRSMismatchError('boom').left is None
    assert gm.ParseError('boom').format is None


def test_linref_messages_name_only_public_spellings() -> None:
    """An error must name the API the caller actually called.

    These messages named private internals (`line_interpolate_points`) and
    parameters that do not exist on any public signature (`distances`,
    `start_distance`, `end_distance`, `start_m`, `end_m`) — so a user reading
    one could not find the thing it referred to.
    """
    line = gm.LineString([(0, 0), (1, 1)], m=[0, 1])
    private = (
        'line_interpolate_points',
        'line_substring_m',
        'line_locate_point',
        'distances',
        'start_distance',
        'end_distance',
        'start_m',
        'end_m',
    )
    cases = (
        partial(line.line_substring, 0.8, 0.2),
        partial(line.line_substring, math.nan, 1.0),
        partial(line.line_substring, 0.0, math.nan),
        partial(line.line_substring, math.nan, 1.0, basis='m'),
        partial(line.line_interpolate, 0.5, count=3),
        partial(line.line_interpolate),
        partial(line.line_interpolate, count=3, normalized=True),
    )
    for call in cases:
        with pytest.raises(gm.GeometryError) as info:
            call()
        message = str(info.value)
        assert not [token for token in private if token in message], message


def test_ewkt_prefix_recognition_is_shared_between_classifier_and_parser() -> None:
    """`require`'s WKT classifier and the EWKT parser share ONE prefix rule.

    They are different jobs — a classifier and a parser — so they are not
    merged. But the `SRID=` prefix test was written out in both, and a change
    to one would silently stop `require` recognizing EWKT and misroute it to
    the GeoJSON decoder. The rule now lives in one place.
    """
    for text in (
        'SRID=4326;POINT (1 2)',
        'srid=4326;POINT (1 2)',
        '  SrId=4326;POINT (1 2)',
    ):
        assert gm.require(text).crs == gm.CRS('EPSG:4326'), text

    # a malformed SRID must reach the WKT parser's diagnostic, not GeoJSON
    with pytest.raises(gm.ParseError):
        gm.require('SRID=bad;POINT (1 2)')

    # a bare WKT body is unaffected
    assert gm.require('POINT (1 2)').crs is None
