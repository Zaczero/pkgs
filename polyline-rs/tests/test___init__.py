import gc
import sys
import weakref
from math import ulp
from typing import Any, Literal

import pytest
from polyline_rs import decode, encode

Order = Literal['lonlat', 'latlon']


@pytest.mark.parametrize(
    ('coords', 'precision', 'expected'),
    [
        (
            [(38.5, -120.2), (40.7, -120.95), (43.252, -126.453)],
            5,
            '_p~iF~ps|U_ulLnnqC_mqNvxq`@',
        ),
        (
            [
                (51.77263, 18.08583),
                (51.77261, 18.08586),
                (51.77261, 18.08589),
                (51.77263, 18.08596),
                (51.77269, 18.08604),
                (51.77301, 18.08661),
                (51.77302, 18.08677),
                (51.77302, 18.08702),
            ],
            5,
            '}y~zHmkkmBBE?ECMKO_AqBA_@?q@',
        ),
        (
            [
                (51.772627, 18.085833),
                (51.772611, 18.085859),
                (51.772606, 18.085893),
                (51.772613, 18.085927),
                (51.772628, 18.085957),
                (51.772685, 18.086038),
                (51.773014, 18.086607),
                (51.773023, 18.086775),
                (51.773022, 18.08694),
                (51.77302, 18.08702),
            ],
            6,
            'el}vaBq{zna@^s@HcAMcA]{@qBaDqSqb@QoI@iIB_D',
        ),
    ],
)
def test_encode_decode(coords, precision, expected):
    coords_iter = ((v for v in c) for c in coords)
    coords_lonlat = tuple((x, y) for y, x in coords)
    assert encode(coords, precision=precision, order='latlon') == expected
    assert encode(coords_iter, precision=precision, order='latlon') == expected
    assert encode(coords_lonlat, precision=precision) == expected
    assert encode(coords_lonlat, precision=precision, order='lonlat') == expected
    # These golden coordinates lie on the encoded grid; decoding may differ
    # from the Python literal by one binary64 ulp, never by a whole grid unit.
    assert all(
        actual == pytest.approx(expected_value, abs=ulp(expected_value))
        for decoded, expected_coord in zip(
            decode(expected, precision=precision, order='latlon'), coords, strict=True
        )
        for actual, expected_value in zip(decoded, expected_coord, strict=True)
    )
    assert all(
        actual == pytest.approx(expected_value, abs=ulp(expected_value))
        for decoded, expected_coord in zip(
            decode(expected, precision=precision), coords_lonlat, strict=True
        )
        for actual, expected_value in zip(decoded, expected_coord, strict=True)
    )


def test_invalid_order_and_kwonly_options():
    with pytest.raises(ValueError, match="order must be 'lonlat' or 'latlon'"):
        encode([], order='xy')  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="order must be 'lonlat' or 'latlon'"):
        decode('', order='xy')  # pyright: ignore[reportArgumentType]
    with pytest.raises(TypeError):
        encode([], 5)  # pyright: ignore[reportCallIssue]
    with pytest.raises(TypeError):
        decode('', 5)  # pyright: ignore[reportCallIssue]


@pytest.mark.parametrize('order', ['latlon', 'lonlat'])
def test_encode_uses_yielded_rows_when_length_overstates_capacity(order: Order):
    class Coordinates:
        def __iter__(self):
            return iter([(1.0, -1.0), (1.0, 0.0)])

        def __len__(self):
            # The estimated byte count fits usize but exceeds isize::MAX.
            return sys.maxsize // 12 + 1

    expected = 'A@?A' if order == 'latlon' else '@AA?'
    assert encode(Coordinates(), precision=0, order=order) == expected


@pytest.mark.parametrize('order', ['latlon', 'lonlat'])
def test_encode_preserves_length_provider_errors(order: Order):
    sentinel = ValueError('length provider sentinel')

    class Coordinates:
        def __iter__(self):
            return iter([(0.0, 0.0)])

        def __len__(self):
            raise sentinel

    with pytest.raises(ValueError, match='length provider sentinel') as caught:
        encode(Coordinates(), order=order)
    assert caught.value is sentinel


@pytest.mark.parametrize('order', ['latlon', 'lonlat'])
def test_encode_acquires_iterator_before_querying_length(order: Order):
    sentinel = TypeError('iterator provider sentinel')

    class Coordinates:
        def __iter__(self):
            raise sentinel

        def __len__(self):
            raise AssertionError('length must not precede iterator admission')

    with pytest.raises(TypeError) as caught:
        encode(Coordinates(), order=order)
    assert caught.value is sentinel


def test_encode_accepts_extra_tuple_values_and_subclass_iterators():
    class CustomTuple(tuple):
        __slots__ = ()

        def __iter__(self):
            return iter((0.000006, 0.000002))

    assert encode([(0.000006, 0.000002, float('nan'))], order='latlon') == 'A?'
    assert encode([CustomTuple((42.0, 42.0))], order='latlon') == 'A?'
    assert encode(([0.000006, 0.000002, float('nan')],), order='latlon') == 'A?'

    class CustomRows(tuple):
        __slots__ = ()

        def __iter__(self):
            return iter(((0.000006, 0.000002),))

    assert encode(CustomRows(((42.0, 42.0),)), order='latlon') == 'A?'
    with pytest.raises(ValueError, match='coordinate'):
        encode([(0.0,)], order='latlon')
    with pytest.raises(ValueError, match='coordinate'):
        encode(([0.0],), order='latlon')


@pytest.mark.parametrize('order', ['latlon', 'lonlat'])
def test_decoded_points_do_not_prevent_collection_of_containing_cycles(order: Order):
    class Owner:
        points: list[Any]

    owner = Owner()
    points = decode('?A' * 100, order=order)
    assert all(
        type(point) is tuple
        and len(point) == 2
        and all(type(value) is float for value in point)
        for point in points
    )
    owner.points = points
    owner.points.append(owner)
    reference = weakref.ref(owner)
    del owner, points

    gc.collect()
    assert reference() is None


@pytest.mark.parametrize(
    ('polyline', 'latitude'),
    [
        ('}~~~~~B?', 2_147_483_647.0),
        ('~~~~~~B?', -2_147_483_648.0),
    ],
    ids=['maximum-wire-coordinate', 'minimum-wire-coordinate'],
)
def test_decode_accepts_full_signed_coordinate_range(polyline, latitude):
    assert decode(polyline, precision=0, order='latlon') == [(latitude, 0.0)]
    assert decode(polyline, precision=0, order='lonlat') == [(0.0, latitude)]


@pytest.mark.parametrize(
    'polyline',
    [
        '\x01',
        '\x7f',
        '~' * 8,
        '_',
        '?',
        '}~~~~~B?A?',  # i32::MAX followed by a +1 coordinate delta.
        '~~~~~~B?@?',  # i32::MIN followed by a -1 coordinate delta.
    ],
)
def test_decode_rejects_malformed_input(polyline):
    with pytest.raises(ValueError, match='polyline'):
        decode(polyline, order='latlon')
    with pytest.raises(ValueError, match='polyline'):
        decode(polyline, order='lonlat')


def test_encode_rounds_scaled_values_per_spec():
    # 0.000006 * 1e5 = 0.6 must round to 1 (the reference implementations
    # round; truncation would encode 0 and bias toward zero).
    assert encode([(0.000006, 0.000002)], precision=5, order='latlon') == 'A?'
    assert encode([(-0.000006, -0.000002)], precision=5, order='latlon') == '@?'


@pytest.mark.parametrize(
    ('order', 'coordinates', 'precision', 'message'),
    [
        pytest.param(
            'latlon',
            [(30.0, 0.0)],
            8,
            'latitude at index 0',
            id='precision-8-latitude-30',
        ),
        pytest.param(
            'lonlat',
            [(0.0, 30.0)],
            8,
            'latitude at index 0',
            id='precision-8-lonlat-order',
        ),
        pytest.param(
            'latlon',
            [(0.0, 180.0), (0.0, -180.0)],
            7,
            'longitude delta at index 1',
            id='longitude-delta-exceeds-i32',
        ),
        pytest.param(
            'lonlat',
            [(180.0, 0.0), (-180.0, 0.0)],
            7,
            'longitude delta at index 1',
            id='lonlat-large-delta',
        ),
    ],
)
def test_encode_rejects_unrepresentable_coordinates_and_deltas(
    order: Order, coordinates, precision, message
):
    with pytest.raises(ValueError, match=message):
        encode(coordinates, precision=precision, order=order)


@pytest.mark.parametrize(
    ('coordinates', 'precision', 'expected'),
    [
        ([(21.47483647, 0.0)], 7, (21.47483647, 0.0)),
        ([(-21.47483648, 0.0)], 7, (-21.47483648, 0.0)),
    ],
)
def test_encode_accepts_signed_i32_coordinate_endpoints(
    coordinates, precision, expected
):
    encoded = encode(coordinates, precision=precision, order='latlon')
    decoded = decode(encoded, precision=precision, order='latlon')[0]
    assert decoded == pytest.approx(expected, abs=1e-7)


@pytest.mark.parametrize(
    ('coordinates', 'axis'),
    [
        ([(float('nan'), 0.0)], 'latitude'),
        ([(float('inf'), 0.0)], 'latitude'),
        ([(0.0, float('nan'))], 'longitude'),
        ([(0.0, float('-inf'))], 'longitude'),
    ],
)
def test_encode_rejects_nonfinite_coordinates(coordinates, axis):
    with pytest.raises(ValueError, match=f'{axis} at index 0'):
        encode(coordinates, precision=5, order='latlon')


@pytest.mark.parametrize('precision', [-(2**31), -299, 309, 2**31 - 1])
def test_encode_and_decode_reject_unusable_precision_scales(precision):
    for order in ('latlon', 'lonlat'):
        with pytest.raises(ValueError, match=f'precision {precision}'):
            encode([], precision=precision, order=order)
        with pytest.raises(ValueError, match=f'precision {precision}'):
            decode('', precision=precision, order=order)


@pytest.mark.parametrize('precision', [-298, 308])
def test_encode_and_decode_accept_finite_precision_scale_boundaries(precision):
    assert encode([], precision=precision, order='latlon') == ''
    assert encode([], precision=precision, order='lonlat') == ''
    assert decode('', precision=precision, order='latlon') == []
    assert decode('', precision=precision, order='lonlat') == []
