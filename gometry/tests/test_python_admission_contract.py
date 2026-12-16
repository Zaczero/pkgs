"""Admission-contract regressions for Python values and providers."""

from __future__ import annotations

import collections.abc
import itertools
import math
import subprocess
import sys
import textwrap
from typing import TYPE_CHECKING, Self

if TYPE_CHECKING:
    from collections.abc import Iterable

import gometry as gm
import numpy as np
import pytest
from gometry import _lib

_CHILD_HANG_TIMEOUT_SECONDS = 30


def assert_same(call, error: BaseException) -> None:
    with pytest.raises(type(error)) as excinfo:
        call()
    assert excinfo.value is error


class ExactLengthRows:
    def __init__(self, rows: Iterable[object]) -> None:
        self.rows = list(rows)
        self.length_calls = 0

    def __iter__(self):
        return iter(self.rows)

    def __len__(self) -> int:
        self.length_calls += 1
        return len(self.rows)


class ExactLengthList(list):
    def __init__(self, rows: Iterable[object]) -> None:
        self.length_calls = 0
        super().__init__(rows)
        self.length_calls = 0

    def __len__(self) -> int:
        self.length_calls += 1
        return super().__len__()


@pytest.mark.parametrize('value', [2**100, 2**1023])
def test_float_like_coordinates_admit_finite_huge_integers(value: int) -> None:
    point = gm.Point(value, 0)
    assert math.isfinite(point.x)


@pytest.mark.parametrize('value', [2**1024, math.inf, math.nan])
def test_float_like_coordinates_reject_nonfinite_values(value: float) -> None:
    with pytest.raises(gm.InvalidGeometryError, match=r'^x must be finite$'):
        gm.Point(value, 0)


@pytest.mark.parametrize('value', [2**1024, math.inf, math.nan])
@pytest.mark.parametrize(
    ('construct', 'message'),
    [
        pytest.param(
            lambda value: gm.points([value], [0]), 'x must be finite', id='points'
        ),
        pytest.param(
            lambda value: gm.box(value, 0, 1, 1), 'minx must be finite', id='box'
        ),
        pytest.param(
            lambda value: gm.LineString([(value, 0), (1, 1)]),
            'coordinate must be finite',
            id='LineString',
        ),
        pytest.param(
            lambda value: gm.Polygon([(value, 0), (1, 0), (0, 1)]),
            'coordinate must be finite',
            id='Polygon',
        ),
    ],
)
def test_constructor_coordinate_lanes_reject_nonfinite_values(
    construct, message, value: float
) -> None:
    with pytest.raises(gm.InvalidGeometryError, match=message):
        construct(value)


def test_integer_domains_reject_bool_and_report_large_ids() -> None:
    with pytest.raises(TypeError, match='H3 cell'):
        gm.H3Cell(True)
    with pytest.raises(gm.GeometryError, match='64-bit'):
        gm.H3Cell(2**64)
    with pytest.raises(TypeError, match='integer'):
        gm.h3_cover(gm.Point(0, 0), resolution=True)


def test_array_spatial_key_rejects_bool_level() -> None:
    points = gm.GeometryArray([gm.Point(0, 0)])
    with pytest.raises(TypeError, match='integer'):
        points.sort_by_spatial_key(level=True)


def test_spatial_key_reports_oversized_level_as_geometry_error() -> None:
    points = gm.GeometryArray([gm.Point(0, 0)])
    with pytest.raises(gm.GeometryError, match='integer is too large') as excinfo:
        points.sort_by_spatial_key(level=10**100)
    assert not isinstance(excinfo.value, OverflowError)


def test_scalar_float_providers_are_admitted_once_and_must_be_finite() -> None:
    with pytest.raises(gm.GeometryError, match='x_angle must be finite'):
        gm.Point(0, 0).skew(x_angle=math.nan)

    class RaisingFloat:
        def __float__(self):
            raise RuntimeError('float provider boom')

    with pytest.raises(RuntimeError, match='float provider boom'):
        gm.Point(0, 0).skew(x_angle=RaisingFloat())


def test_point_binds_float_descriptor_once() -> None:
    bindings = []

    class FloatDescriptor:
        def __get__(self, instance, owner):
            bindings.append(instance)
            return lambda: 1.5

    class Scalar:
        __float__ = FloatDescriptor()

    value = Scalar()
    assert gm.Point(value, 2.0).x == 1.5
    assert bindings == [value]


def test_point_preserves_numeric_slot_semantics() -> None:
    class IndexScalar:
        def __index__(self) -> int:
            return -1

    class FloatSubclass(float):
        @property
        def __float__(self):
            raise AssertionError('C float conversion must not bind this descriptor')

    assert gm.Point(IndexScalar(), FloatSubclass(2.5)).to_wkt() == 'POINT (-1 2.5)'

    failure = TypeError('index provider failed')

    class FailingIndex:
        def __index__(self) -> int:
            raise failure

    with pytest.raises(TypeError) as raised:
        gm.Point(FailingIndex(), 2.0)
    assert raised.value is failure

    with pytest.raises(TypeError) as raised:
        gm.LineString([(0, 0), (FailingIndex(), 2.0)])
    assert raised.value is failure


def test_scalar_float_classification_does_not_reprobe_stateful_values() -> None:
    class OnceFloat:
        def __init__(self, value: float) -> None:
            self.value = value
            self.calls = 0

        def __float__(self) -> float:
            self.calls += 1
            if self.calls > 1:
                raise RuntimeError('float provider called twice')
            return self.value

    bounds_value = OnceFloat(0.0)
    assert gm.crs_transform_bounds(
        4326, 4326, [bounds_value, 0.0, 1.0, 1.0], densify=0
    ) == (0.0, 0.0, 1.0, 1.0)
    assert bounds_value.calls == 1

    at = OnceFloat(1.0)
    assert (
        gm.LineString([(0, 0), (10, 0)]).line_interpolate(at).to_wkt() == 'POINT (1 0)'
    )
    assert at.calls == 1


def test_crs_transform_bounds_captures_each_yield() -> None:
    boxes = [(0.0, 0.0, 1.0, 1.0), (2.0, 2.0, 3.0, 3.0)]

    def rows() -> Iterable[list[float]]:
        row: list[float] = []
        for box in boxes:
            row[:] = box
            yield row

    np.testing.assert_array_equal(gm.crs_transform_bounds(4326, 4326, rows()), boxes)

    def ordinates():
        value = np.zeros(())
        for x in boxes[1]:
            value[()] = x
            yield value

    assert gm.crs_transform_bounds(4326, 4326, ordinates()) == boxes[1]


def test_crs_transform_bounds_preserves_second_next_error_identity() -> None:
    error = RuntimeError('bounds iterator boom')

    class Rows:
        def __init__(self) -> None:
            self.iter_calls = 0
            self.next_calls = 0

        def __iter__(self):
            self.iter_calls += 1

            def rows():
                self.next_calls = 1
                yield (0.0, 0.0, 1.0, 1.0)
                self.next_calls = 2
                raise error

            return rows()

    rows = Rows()
    assert_same(
        lambda: gm.crs_transform_bounds('not-a-crs', 3857, rows, densify=0),
        error,
    )
    assert (rows.iter_calls, rows.next_calls) == (1, 2)


def test_crs_transform_bounds_preserves_len_error_identity_after_first_row() -> None:
    error = RuntimeError('bounds len boom')

    class Rows:
        def __init__(self) -> None:
            self.iter_calls = 0
            self.next_calls = 0
            self.len_calls = 0

        def __iter__(self):
            self.iter_calls += 1

            def rows():
                self.next_calls = 1
                yield (0.0, 0.0, 1.0, 1.0)
                self.next_calls = 2
                yield (0.0, 0.0, 1.0, 1.0)

            return rows()

        def __len__(self) -> int:
            self.len_calls += 1
            assert self.next_calls == 1
            raise error

    rows = Rows()
    assert_same(
        lambda: gm.crs_transform_bounds(4326, 3857, rows, densify=0),
        error,
    )
    assert (rows.iter_calls, rows.next_calls, rows.len_calls) == (1, 1, 1)


def test_crs_transform_bounds_parses_crs_before_scalar_finiteness() -> None:
    with pytest.raises(gm.CRSError):
        gm.crs_transform_bounds(
            'not-a-crs',
            3857,
            (math.inf, 0.0, 1.0, 1.0),
            densify=0,
        )


def test_crs_transform_bounds_parses_crs_before_batch_row_shape() -> None:
    with pytest.raises(gm.CRSError):
        gm.crs_transform_bounds(
            'not-a-crs',
            3857,
            [(0.0, 0.0, 1.0)],
            densify=0,
        )


def test_crs_transform_bounds_scalar_lane_probes_only_one_excess_value() -> None:
    class Repeating:
        def __init__(self) -> None:
            self.iter_calls = 0
            self.next_calls = 0

        def __iter__(self):
            self.iter_calls += 1
            return self

        def __next__(self) -> float:
            self.next_calls += 1
            if self.next_calls <= 7:
                return 0.0
            raise AssertionError('scalar bounds consumed a second excess value')

    values = Repeating()
    with pytest.raises(gm.GeometryError, match='4-tuple or 6-tuple'):
        gm.crs_transform_bounds(4326, 3857, values, densify=0)
    assert (values.iter_calls, values.next_calls) == (1, 7)


def test_line_interpolate_drains_at_provider_before_processing_array_rows() -> None:
    class RaisingDistances:
        def __len__(self) -> int:
            return 2

        def __iter__(self):
            yield 1.0
            raise RuntimeError('at provider boom')

    rows = gm.GeometryArray([gm.Point(0, 0), gm.LineString([(0, 0), (10, 0)])])

    with pytest.raises(RuntimeError, match='at provider boom'):
        rows.line_interpolate(RaisingDistances())


@pytest.mark.parametrize(
    'operation',
    [
        pytest.param(
            lambda: gm.nearest(gm.Point(0, 0), [gm.Point(0, 0)], k=True), id='k'
        ),
        pytest.param(lambda: gm.s2_cover(gm.Point(0, 0), level=True), id='level'),
        pytest.param(
            lambda: gm.s2_cover(gm.Point(0, 0), target_cells=True),
            id='target_cells',
        ),
        pytest.param(
            lambda: gm.s2_cover(gm.Point(0, 0), min_level=True),
            id='min_level',
        ),
        pytest.param(
            lambda: gm.s2_cover(gm.Point(0, 0), max_level=True),
            id='max_level',
        ),
        pytest.param(
            lambda: gm.s2_cover(gm.Point(0, 0), level_mod=True),
            id='level_mod',
        ),
        pytest.param(lambda: gm.crs_catalog('WGS', limit=True), id='limit'),
        pytest.param(lambda: gm.pluscode_encode(0, 0, length=True), id='length'),
        pytest.param(
            lambda: gm.H3Cell('8928308280fffff').cell_from_local_ij(True, 0),
            id='local ij',
        ),
        pytest.param(
            lambda: gm.CRS(4326).to_epsg(min_confidence=True), id='confidence'
        ),
    ],
)
def test_integer_parameter_lanes_reject_bool(operation) -> None:
    with pytest.raises(TypeError, match='integer'):
        operation()


def test_s2_cover_rejects_conflicting_fixed_and_adaptive_controls() -> None:
    point = gm.Point(0, 0, space=gm.Space(crs=4326))

    adaptive = gm.s2_cover(point)
    assert adaptive == gm.s2_cover(
        point,
        target_cells=8,
        min_level=0,
        max_level=30,
        level_mod=1,
    )
    assert gm.s2_cover(point, level=8) == gm.s2_cover(point, 8)
    for control in (
        {'target_cells': 9},
        {'min_level': 0},
        {'max_level': 30},
        {'level_mod': 2},
    ):
        with pytest.raises(gm.GeometryError, match='fixed S2 level cannot be combined'):
            gm.s2_cover(point, level=8, **control)
    for control in (
        {'min_level': 0.0},
        {'max_level': 30.0},
    ):
        with pytest.raises(TypeError, match='integer'):
            gm.s2_cover(point, **control)


def test_s2_cover_integer_index_providers_and_overflow() -> None:
    class IndexValue:
        def __init__(self, value: int) -> None:
            self.value = value

        def __index__(self) -> int:
            return self.value

    point = gm.Point(1, 1, space=gm.Space(crs=4326))
    assert len(gm.s2_cover(point, level=IndexValue(4), max_cells=IndexValue(1))) == 1
    adaptive = gm.s2_cover(
        point,
        target_cells=IndexValue(1),
        min_level=IndexValue(4),
        max_level=IndexValue(4),
        level_mod=IndexValue(1),
        max_cells=IndexValue(1),
    )
    assert len(adaptive) == 1
    with pytest.raises(gm.GeometryError, match='integer is too large'):
        gm.s2_cover(point, max_level=10**100)


def test_boolean_options_remain_boolean_options() -> None:
    assert gm.CRS(4326).to_proj(pretty=True).startswith('+')
    indices, distances = gm.nearest(
        gm.Point(0, 0), [gm.Point(0, 0)], return_distance=True
    )
    assert indices.tolist() == [0]
    assert distances.tolist() == [0.0]


def test_mapping_subclass_uses_mapping_protocol_and_preserves_provider_error() -> None:
    class RaisingKeys(dict[str, object]):
        def keys(self):
            raise RuntimeError('keys provider boom')

    with pytest.raises(RuntimeError, match='keys provider boom'):
        gm.from_geojson(RaisingKeys(type='Point', coordinates=[0, 0]))

    accesses = []

    class MappingSubclass(dict[str, object]):
        def __len__(self):
            return 1

        def keys(self):
            return ('type', 'coordinates')

        def __getitem__(self, key):
            accesses.append(key)
            return super().__getitem__(key)

    value = MappingSubclass()
    dict.__setitem__(value, 'type', 'Point')
    dict.__setitem__(value, 'coordinates', [0, 0])
    assert gm.from_geojson(value).to_wkt() == 'POINT (0 0)'
    assert accesses == ['type', 'coordinates']

    class RaisingGetItem(MappingSubclass):
        def __getitem__(self, key):
            raise LookupError(f'getitem provider boom: {key}')

    bad_value = RaisingGetItem()
    dict.__setitem__(bad_value, 'type', 'Point')
    dict.__setitem__(bad_value, 'coordinates', [0, 0])
    with pytest.raises(LookupError, match='getitem provider boom'):
        gm.from_geojson(bad_value)


def test_arrow_generic_table_shape_is_not_treated_as_pyarrow() -> None:
    class RaisingColumn:
        @property
        def type(self):
            raise RuntimeError('column type provider boom')

    class Table:
        column_names = ('candidate',)

        def column(self, index):
            assert index == 0
            return RaisingColumn()

    with pytest.raises(TypeError, match='expected a GeoArrow-encoded Arrow'):
        gm.from_arrow(Table())


def test_arrow_generic_type_shape_is_not_treated_as_pyarrow() -> None:
    class RaisingType:
        @property
        def type(self):
            raise RuntimeError('top-level type provider boom')

    with pytest.raises(TypeError, match='expected a GeoArrow-encoded Arrow'):
        gm.from_arrow(RaisingType())


def test_iter_and_len_provider_errors_are_not_reclassified() -> None:
    class RaisingIter:
        def __iter__(self):
            raise RuntimeError('iter provider boom')

    class RaisingLen:
        def __len__(self):
            raise RuntimeError('len provider boom')

        def __iter__(self):
            return iter([gm.Point(0, 0)])

    with pytest.raises(RuntimeError, match='iter provider boom'):
        gm.GeometryArray(RaisingIter())
    with pytest.raises(RuntimeError, match='len provider boom'):
        gm.GeometryArray(RaisingLen())


@pytest.mark.parametrize(
    'parse',
    [
        gm.MultiPoint,
        gm.line_strings,
        gm.from_wkt,
        gm.from_wkb,
        gm.from_geojson,
        gm.from_polyline,
        gm.require,
    ],
    ids=[
        'MultiPoint',
        'line_strings',
        'from_wkt',
        'from_wkb',
        'from_geojson',
        'from_polyline',
        'require',
    ],
)
def test_row_adapters_acquire_iterators_before_exact_lengths(parse) -> None:
    iter_error = RuntimeError('iter provider boom')
    len_error = RuntimeError('len provider boom')

    class RaisingProviders:
        def __iter__(self):
            raise iter_error

        def __len__(self):
            raise len_error

    assert_same(lambda: parse(RaisingProviders()), iter_error)


def test_from_wkt_stream_reserves_from_exact_source_length_once() -> None:
    rows = ExactLengthRows(['POINT (1 2)', 'POINT (3 4)'])

    geometries = gm.from_wkt(rows)

    assert rows.length_calls == 1
    assert geometries.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']


def test_from_wkb_stream_reserves_from_exact_source_length_once() -> None:
    rows = ExactLengthRows([
        gm.Point(1, 2).to_wkb(),
        gm.Point(3, 4).to_wkb(),
    ])

    geometries = gm.from_wkb(rows)

    assert rows.length_calls == 1
    assert geometries.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']


def test_from_geojson_stream_reads_source_length_at_most_once() -> None:
    rows = ExactLengthRows([
        {'type': 'Point', 'coordinates': [1, 2]},
        {'type': 'Point', 'coordinates': [3, 4]},
    ])

    geometries = gm.from_geojson(rows)

    assert rows.length_calls <= 1
    assert geometries.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']


def test_from_polyline_stream_reserves_from_exact_source_length_once() -> None:
    encoded = '_p~iF~ps|U_ulLnnqC_mqNvxq`@'
    rows = ExactLengthRows([encoded, encoded])

    geometries = gm.from_polyline(rows)

    assert rows.length_calls == 1
    assert geometries.to_wkt() == [
        'LINESTRING (-120.2 38.5, -120.95 40.7, -126.453 43.252)',
        'LINESTRING (-120.2 38.5, -120.95 40.7, -126.453 43.252)',
    ]


def test_require_stream_reserves_from_exact_source_length_once() -> None:
    rows = ExactLengthRows([gm.Point(1, 2), gm.Point(3, 4)])

    geometries = gm.require(rows)

    assert rows.length_calls == 1
    assert geometries.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']


def test_concrete_wkt_batch_reserves_from_exact_source_length_once() -> None:
    wkt_rows = ExactLengthList(['POINT (1 2)', 'POINT (3 4)'])
    wkt = gm.from_wkt(wkt_rows)
    assert wkt_rows.length_calls == 1
    assert wkt.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']


def test_concrete_wkb_batch_reserves_from_exact_source_length_once() -> None:
    wkb_rows = ExactLengthList([
        gm.Point(1, 2).to_wkb(),
        gm.Point(3, 4).to_wkb(),
    ])
    wkb = gm.from_wkb(wkb_rows)
    assert wkb_rows.length_calls == 1
    assert wkb.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']


def test_concrete_geojson_batch_reserves_from_exact_source_length_once() -> None:
    geojson_rows = ExactLengthList([
        {'type': 'Point', 'coordinates': [1, 2]},
        {'type': 'Point', 'coordinates': [3, 4]},
    ])
    geojson = gm.from_geojson(geojson_rows)
    assert geojson_rows.length_calls == 1
    assert geojson.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']


def test_missing_mask_preserves_iterator_acquisition_error() -> None:
    error = TypeError('provider not iterable sentinel')

    class RaisingIter:
        def __iter__(self):
            raise error

    array = gm.points([1.0, 2.0], [3.0, 4.0])
    assert_same(lambda: array._with_missing(RaisingIter()), error)


@pytest.mark.parametrize(
    'prefix',
    [[], [True], [True, False]],
    ids=['first-item', 'second-item', 'surplus-probe'],
)
def test_missing_mask_preserves_iteration_error(prefix: list[bool]) -> None:
    error = TypeError('provider not iterable sentinel')

    def values():
        yield from prefix
        raise error

    array = gm.points([1.0, 2.0], [3.0, 4.0])
    assert_same(lambda: array._with_missing(values()), error)


@pytest.mark.parametrize(
    ('mask', 'observed'),
    [([], 0), ([True], 1), ([True, False, object()], 3)],
    ids=['empty', 'short', 'surplus-before-type-check'],
)
def test_missing_mask_reports_observed_length(mask: list, observed: int) -> None:
    array = gm.points([1.0, 2.0], [3.0, 4.0])
    with pytest.raises(
        ValueError, match=f'^mask length {observed} does not match array length 2$'
    ):
        array._with_missing(iter(mask))


def test_index_provider_errors_are_not_reclassified() -> None:
    class RaisingIndex:
        def __index__(self):
            raise RuntimeError('index provider boom')

    with pytest.raises(RuntimeError, match='index provider boom'):
        gm.h3_cover(gm.Point(0, 0), resolution=RaisingIndex())
    with pytest.raises(RuntimeError, match='index provider boom'):
        gm.SpatialIndex([gm.Point(0, 0)]).__contains__(RaisingIndex())


def test_index_protocol_uses_the_type_slot_once() -> None:
    class ClassIndex:
        def __init__(self, value: int) -> None:
            self.value = value
            self.calls = 0

        def __index__(self) -> int:
            self.calls += 1
            return self.value

    provider = ClassIndex(7)
    cells = gm.h3_cover(gm.Point(0, 0), resolution=provider)
    assert len(cells) == 1
    assert provider.calls == 1


def test_instance_only_index_attribute_is_not_the_index_protocol() -> None:
    class InstanceIndex:
        def __init__(self) -> None:
            self.calls = 0

            def index() -> int:
                self.calls += 1
                return 7

            self.__index__ = index

    provider = InstanceIndex()
    with pytest.raises(TypeError):
        gm.h3_cover(gm.Point(0, 0), resolution=provider)
    assert provider.calls == 0


def test_index_protocol_uses_the_builtin_int_slot_for_int_subclasses() -> None:
    array = gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)])

    class IntSubclass(int):
        def __new__(cls, value: int) -> Self:
            return int.__new__(cls, value)

        def __init__(self, value: int) -> None:
            self.calls = 0

        def __index__(self) -> int:
            self.calls += 1
            raise RuntimeError('int subclass provider must not run')

    provider = IntSubclass(1)
    assert array[provider,].to_wkt() == ['POINT (1 1)']
    assert provider.calls == 0


def test_positional_index_provider_exception_instances_are_preserved() -> None:
    array = gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)])

    class Provider:
        def __init__(self, error: BaseException) -> None:
            self.error = error

        def __index__(self):
            raise self.error

    point = gm.Point(0, 0)
    row_views = (
        point.coords,
        gm.GeometryCollection([point]).parts,
    )
    for error_type in (gm.GeometryError, TypeError, RuntimeError):
        error = error_type('provider error')
        assert_same(lambda error=error: array[Provider(error)], error)

        for view in row_views:
            error = error_type('provider error')
            assert_same(lambda error=error, view=view: view[Provider(error)], error)

        error = error_type('provider error')
        assert_same(lambda error=error: array[[Provider(error)]], error)

        error = error_type('provider error')
        assert_same(
            lambda error=error: array._replace_at([Provider(error)], [None]), error
        )


def test_list_and_tuple_keep_distinct_mixed_provider_admission_order() -> None:
    array = gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)])

    class Provider:
        def __init__(self, error: BaseException) -> None:
            self.error = error
            self.calls = 0

        def __index__(self) -> int:
            self.calls += 1
            raise self.error

    for error_type in (gm.GeometryError, TypeError, RuntimeError):
        error = error_type('list provider error')
        provider = Provider(error)
        assert_same(lambda provider=provider: array[[True, provider]], error)
        assert provider.calls == 1

        tuple_provider = Provider(TypeError('tuple provider must not run'))
        with pytest.raises(TypeError) as excinfo:
            array[True, tuple_provider]
        assert type(excinfo.value) is TypeError
        assert tuple_provider.calls == 0


def test_mixed_mask_and_oversized_integer_stays_a_type_error() -> None:
    array = gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)])
    with pytest.raises(TypeError, match='indices must be'):
        array[[True, 1 << 100]]


def test_list_fancy_index_snapshots_before_ordered_provider_mutation() -> None:
    array = gm.GeometryArray([gm.Point(0, 10), gm.Point(1, 11), gm.Point(2, 12)])
    selectors: list[object] = []
    order: list[str] = []

    class MutatingIndex:
        def __init__(self, name: str, value: int) -> None:
            self.name = name
            self.value = value

        def __index__(self) -> int:
            order.append(self.name)
            if self.name == 'first':
                selectors.clear()
            return self.value

    selectors.extend([
        MutatingIndex('first', 2),
        MutatingIndex('second', 0),
    ])
    selected = array[selectors]

    assert order == ['first', 'second']
    assert selectors == []
    assert [tuple(row.coords[0]) for row in selected] == [
        (2.0, 12.0),
        (0.0, 10.0),
    ]


def test_generic_fancy_sequence_failure_precedes_item_provider() -> None:
    array = gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)])
    calls: list[str] = []

    class Provider:
        def __index__(self) -> int:
            calls.append('provider')
            return 0

    provider = Provider()
    iteration_error = RuntimeError('sequence iterator error')

    class FailingSequence(collections.abc.Sequence):
        def __len__(self) -> int:
            return 2

        def __getitem__(self, index: int) -> object:
            if index == 0:
                return provider
            if index == 1:
                return 1
            raise IndexError(index)

        def __iter__(self):
            yield provider
            raise iteration_error

    assert_same(lambda: array[FailingSequence()], iteration_error)
    assert calls == []


def test_empty_replace_at_consumes_both_inputs_before_returning() -> None:
    array = gm.GeometryArray(
        [gm.Point(0, 0, z=1, m=2, space=gm.Space(crs=4326, epoch=2020.0)), None],
        space=gm.Space(crs=4326, epoch=2020.0),
    )

    class Tracked:
        def __init__(self, values):
            self.values = values
            self.started = False
            self.exhausted = False

        def __iter__(self):
            self.started = True
            yield from self.values
            self.exhausted = True

    positions = Tracked([])
    values = Tracked([])
    assert isinstance(array._replace_at(positions, values), gm.GeometryArray)

    assert positions.started and positions.exhausted
    assert values.started and values.exhausted

    mismatch_positions = Tracked([])
    mismatch_values = Tracked([object()])
    with pytest.raises(ValueError, match='length') as excinfo:
        array._replace_at(mismatch_positions, mismatch_values)
    assert type(excinfo.value) is ValueError
    assert mismatch_positions.started and mismatch_positions.exhausted
    assert mismatch_values.started and mismatch_values.exhausted


def test_empty_replace_at_does_not_swallow_provider_errors() -> None:
    array = gm.GeometryArray([gm.Point(0, 0)])

    class Raising:
        def __init__(self, error: BaseException) -> None:
            self.error = error

        def __iter__(self):
            raise self.error

    positions_error = RuntimeError('positions provider')
    assert_same(
        lambda: array._replace_at(Raising(positions_error), []), positions_error
    )
    values_error = RuntimeError('values provider')
    assert_same(lambda: array._replace_at([], Raising(values_error)), values_error)


def test_one_shot_coordinate_and_part_sources_are_consumed_once() -> None:
    class Once:
        def __init__(self, values):
            self.values = values
            self.used = False

        def __iter__(self):
            if self.used:
                raise RuntimeError('source iterated twice')
            self.used = True
            return iter(self.values)

    line = gm.LineString(Once([(0, 0), (1, 0)]))
    assert len(line.coords) == 2
    multi = gm.MultiPoint(Once([(0, 0), (1, 1)]))
    assert len(multi) == 2

    polygon = gm.Polygon(
        Once([(0, 0), (4, 0), (4, 4), (0, 4)]),
        holes=Once([Once([(1, 1), (2, 1), (2, 2), (1, 2)])]),
    )
    multi_polygon = gm.MultiPolygon(
        Once([Once([Once([(0, 0), (4, 0), (4, 4), (0, 4)])])])
    )
    assert len(multi_polygon.parts) == 1
    rings = gm.GeometryArray(Once([polygon])).boundary().parts
    assert len(rings) == 1 and len(rings[0]) == 2
    parts = gm.GeometryArray(Once([polygon])).parts
    assert len(parts) == 1 and len(parts[0]) == 1


def test_fixed_arity_sources_stop_after_one_excess_item() -> None:
    with pytest.raises(gm.GeometryError, match='too many'):
        gm.MultiPoint([itertools.repeat(1)])
    with pytest.raises(gm.GeometryError, match='too many'):
        gm.MultiPolygon([[itertools.repeat(1)]])
    with pytest.raises(gm.GeometryError, match='4-tuple or 6-tuple'):
        gm.crs_transform_bounds(4326, 3857, itertools.repeat(0))


def test_groups_materialize_one_shot_row_needles_once() -> None:
    groups = _lib._unpickle_int64_groups_v1([1, 2, 3, 4], [0, 2, 4])

    assert iter([3, 4]) in groups
    assert groups.index(iter([3, 4])) == 1
    assert groups.count(iter([3, 4])) == 1

    class RaisingIndex:
        def __index__(self):
            raise RuntimeError('row index provider boom')

    with pytest.raises(RuntimeError, match='row index provider boom'):
        groups.count([RaisingIndex()])


@pytest.mark.skipif(
    sys.platform == 'win32',
    reason='uses POSIX interval timers to interrupt a GIL-holding native iterator',
)
def test_native_python_iterator_checks_signals() -> None:
    script = textwrap.dedent(
        """
        import itertools
        import signal
        import gometry as gm

        def interrupt(_signum, _frame):
            raise KeyboardInterrupt

        signal.signal(signal.SIGALRM, interrupt)
        signal.setitimer(signal.ITIMER_REAL, 0.1)
        try:
            gm.GeometryArray(itertools.repeat(gm.Point(0, 0)))
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError('infinite native iterator was not interrupted')
        """
    )
    # SIGALRM is the behavior oracle; this outer timeout only contains a child
    # that never handles the signal.
    completed = subprocess.run(
        [sys.executable, '-c', script],
        capture_output=True,
        text=True,
        timeout=_CHILD_HANG_TIMEOUT_SECONDS,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr


@pytest.mark.parametrize(
    'value',
    [
        pytest.param(1 + 2j, id='python-complex'),
        pytest.param(np.complex64(1 + 2j), id='numpy-scalar'),
        pytest.param(np.clongdouble(1 + 0j), id='numpy-zero-imaginary-scalar'),
        pytest.param(np.array(1 + 2j), id='zero-dimensional'),
        pytest.param(
            np.array(np.complex64(1 + 2j), dtype=object), id='zero-dimensional-object'
        ),
    ],
)
@pytest.mark.parametrize(
    ('construct', 'argument'),
    [
        pytest.param(lambda x: gm.Point(x, 3), 'x', id='point'),
        pytest.param(lambda x: gm.points(x, [3, 4]), 'x', id='points'),
        pytest.param(lambda x: gm.box(x, 0, 3, 4), 'minx', id='box'),
        pytest.param(
            lambda x: gm.H3Cell(x, 3, resolution=5), 'longitude', id='h3-cell'
        ),
    ],
)
def test_complex_scalar_coordinates_are_rejected(value, construct, argument) -> None:
    with pytest.raises(TypeError, match=rf'{argument}.*complex.*not supported'):
        construct(value)


@pytest.mark.parametrize(
    'column',
    [
        pytest.param(np.array([1 + 2j], dtype=np.complex64), id='array'),
        pytest.param(
            np.array([0, 1 + 2j, 0], dtype='>c16')[1::2], id='strided-big-endian'
        ),
        pytest.param(np.array([np.complex64(1 + 2j)], dtype=object), id='object-array'),
        pytest.param(memoryview(np.array([1 + 2j])), id='memoryview'),
        pytest.param(
            np.array([1 + 2j], dtype=np.dtype(np.clongdouble).newbyteorder('S')),
            id='swapped-clongdouble',
        ),
    ],
)
@pytest.mark.parametrize(
    ('construct', 'argument'),
    [
        pytest.param(lambda c: gm.points(c, [3]), 'x', id='points'),
        pytest.param(lambda c: gm.boxes(c, 0, 3, 4), 'minx', id='boxes'),
        pytest.param(lambda c: gm.h3_cells(c, [3], resolution=5), 'lon', id='h3'),
        pytest.param(lambda c: gm.s2_cells(c, [3], level=5), 'lon', id='s2'),
        pytest.param(
            lambda c: gm.geohash_cells(c, [3], precision=5), 'lon', id='geohash'
        ),
        pytest.param(lambda c: gm.tile_cells(c, [3], zoom=5), 'lon', id='tiles'),
        pytest.param(lambda c: gm.points([1], [3], z=c), 'z', id='z-column'),
        pytest.param(lambda c: gm.points([1], [3], m=c), 'm', id='m-column'),
    ],
)
def test_complex_coordinate_columns_are_rejected(column, construct, argument) -> None:
    with pytest.raises(TypeError, match=rf'{argument}.*complex.*not supported'):
        construct(column)


@pytest.mark.parametrize('dtype', [np.complex64, object])
def test_complex_coordinate_matrix_is_not_cast_to_float(dtype) -> None:
    matrix = np.array([[np.complex64(1 + 2j), 3], [4, 5]], dtype=dtype)
    line = gm.LineString([(0, 0), (1, 1)])
    with pytest.raises(TypeError, match=r'coordinate.*complex.*not supported'):
        line.with_coordinates(matrix)
    with pytest.raises(TypeError, match=r'coordinate.*complex.*not supported'):
        line.map_coordinates(lambda _coords: matrix)
    with pytest.raises(TypeError, match=r'coordinate.*complex.*not supported'):
        gm.LineString(matrix)


def test_empty_complex_coordinate_dtype_is_rejected() -> None:
    with pytest.raises(TypeError, match=r'x.*complex.*not supported'):
        gm.points(np.empty(0, dtype=np.complex64), np.empty(0))
    matrix = np.empty((0, 2), dtype=np.complex64)
    with pytest.raises(TypeError, match=r'x.*complex.*not supported'):
        gm.points(matrix)
    with pytest.raises(TypeError, match=r'coordinate.*complex.*not supported'):
        gm.LineString(matrix)
    with pytest.raises(TypeError, match=r'values.*complex.*not supported'):
        gm.h3_cells(matrix, resolution=5)


@pytest.mark.parametrize('error_type', [TypeError, RuntimeError])
def test_coordinate_conversions_preserve_provider_exceptions(error_type) -> None:
    failure = error_type('provider boom')

    class FailingFloat:
        def __float__(self):
            raise failure

    class FailingIndex:
        def __index__(self):
            raise failure

    def check(value) -> None:
        assert_same(lambda: gm.points(value, [3]), failure)
        assert_same(lambda: gm.points(np.array([value], dtype=object), [3]), failure)
        assert_same(lambda: gm.points(np.array(value, dtype=object), [3]), failure)
        assert_same(lambda: gm.Point(value, 3), failure)

    check(FailingFloat())
    check(FailingIndex())


def test_ndarray_provider_type_error_is_not_a_rank_diagnostic() -> None:
    failure = TypeError('subclass conversion boom')

    class FloatProvider(np.ndarray):
        def __float__(self):
            raise failure

    assert_same(lambda: gm.points(np.array([1]).view(FloatProvider), [3]), failure)


@pytest.mark.parametrize('byte_order', ['=', '>'])
def test_float32_columns_preserve_strides_byte_order_and_all_ordinates(
    byte_order,
) -> None:
    source = np.array([-0.0, 0.1, 25.25, 3.5], dtype=f'{byte_order}f4')
    x, y = source[::2], memoryview(source[::-2])
    z, m = np.broadcast_to(source[1], (2,)), source[1:3].copy()
    result = gm.points(x, y, z=z, m=m)
    expected = [
        tuple(map(float, row)) for row in zip(x, source[::-2], z, m, strict=True)
    ]
    assert list(result.coords) == expected
    assert np.signbit(result.coords.x[0])
    source[:] = 99
    assert list(result.coords) == expected


def test_zero_dimensional_float_columns_broadcast_regardless_of_dtype() -> None:
    actual = gm.points(
        np.array(1, dtype=np.float64), [2, 3], z=np.array(4, dtype='>f4')
    )
    assert list(actual.coords) == [(1, 2, 4), (1, 3, 4)]


@pytest.mark.parametrize(
    'dtype',
    ['i1', 'u1', 'i2', 'u2', 'i4', 'u4', 'i8', 'u8', 'f2', 'f4', 'f8', '?', 'O'],
)
def test_real_numpy_coordinate_dtypes_agree_across_constructors(dtype) -> None:
    x = np.array([0, 1], dtype=dtype)
    y = np.array([1, 0], dtype=dtype)
    rows = [(0.0, 1.0), (1.0, 0.0)]
    assert list(gm.points(x, y).coords) == rows
    assert list(gm.points(np.column_stack((x, y))).coords) == rows
    assert list(gm.LineString(x=x, y=y).coords) == rows
    assert gm.boxes(x, y, 3, 4).to_wkt() == gm.boxes([0, 1], [1, 0], 3, 4).to_wkt()
    assert list(gm.h3_cells(x, y, resolution=5)) == list(
        gm.h3_cells([0, 1], [1, 0], resolution=5)
    )


def test_uint64_column_rounds_as_scalar_without_narrowing_to_signed() -> None:
    x = np.array([2**64 - 1], dtype=np.uint64)
    assert gm.points(x, [0])[0].x == gm.Point(x[0], 0).x == float(2**64 - 1)


def test_spatial_index_captures_rows_before_advancing() -> None:
    a, b = gm.Point(0, 0), gm.Point(1, 1)

    def rows():
        buf = bytearray(a.to_wkb())
        yield buf
        yield None
        buf[:] = b.to_wkb()
        yield buf

    index = gm.SpatialIndex(rows())
    assert index.query(a).tolist() == [0]
    assert index.query(b).tolist() == [2]
    with pytest.raises(gm.ParseError) as failure:
        gm.SpatialIndex([None, b'invalid'])
    assert 'while processing array element 1' in failure.value.__notes__


def test_geometry_array_list_subclass_uses_iterable_admission() -> None:
    class Records(list):
        def __iter__(self):
            buf = bytearray()
            for geometry in super().__iter__():
                buf[:] = geometry.to_wkb()
                yield buf

    points = [gm.Point(0, 0), gm.Point(1, 1)]
    assert list(gm.GeometryArray(Records(points))) == points


def test_shapely_measure_is_not_reinterpreted_as_height() -> None:
    shapely = pytest.importorskip('shapely')
    if shapely.geos_version < (3, 12, 0):
        pytest.skip('M requires GEOS 3.12')
    measured = shapely.from_wkt('POINT M (1 2 3)')
    expected = gm.Point(1, 2, m=3)
    assert gm.GeometryArray([measured])[0] == expected
    assert gm.GeometryArray(iter([measured]))[0] == expected
    assert gm.GeometryArray([None, measured])[1] == expected
    assert gm.GeometryArray([gm.Point(0, 0), measured])[1] == expected
    assert gm.SpatialIndex([measured])[0] == expected
    assert gm.require(measured, axes='XYM') == expected
    assert gm.require(iter([measured]), axes='XYM')[0] == expected
    ewkb = shapely.to_wkb(shapely.set_srid(measured, 4326), include_srid=True)
    assert gm.GeometryArray([ewkb])[0] == expected.with_space(
        gm.Space(crs=4326, model='planar')
    )


@pytest.mark.parametrize('carrier', [list, tuple, iter])
def test_shapely_rows_admit_in_logical_order(carrier) -> None:
    shapely = pytest.importorskip('shapely')
    xy = shapely.Point(1, 2)
    tagged = shapely.set_srid(xy, 3857)
    # A later CRS conflict must not pre-empt the earlier row's axes error.
    with pytest.raises(gm.InvalidGeometryError) as invalid:
        gm.require(carrier([None, xy, shapely.Point(1, 2, 3), tagged]), axes='XY')
    assert invalid.value.row == 2
    for reader in (gm.GeometryArray, gm.SpatialIndex, gm.require):
        with pytest.raises(gm.CRSMismatchError) as mismatch:
            reader(carrier([None, tagged, xy]))
        assert mismatch.value.row == 2
        assert mismatch.value.__notes__ == ['while processing array element 2']


def test_bulk_shapely_rows_keep_positions_before_another_carrier() -> None:
    shapely = pytest.importorskip('shapely')
    first, last = shapely.Point(1, 2), shapely.Point(3, 4)
    rows = (None, first, last) * 6000
    third = gm.Point(5, 6)
    expected = [gm.Point(1, 2), gm.Point(3, 4), None, gm.Point(1, 2), gm.Point(3, 4)]
    for reader in (gm.GeometryArray, gm.require):
        values = reader((*rows, third.to_wkb()))
        assert len(values) == len(rows) + 1
        assert list(values[-6:-1]) == expected
        assert values[-1] == third
        assert list(values[16381:16386]) == expected


def test_geo_interface_preserves_shapely_measures_unlike_xyz_mapping() -> None:
    shapely = pytest.importorskip('shapely')
    if shapely.geos_version < (3, 12, 0):
        pytest.skip('M requires GEOS 3.12')
    point = shapely.from_wkt('POINT M (1 2 3)')
    feature = {'type': 'Feature', 'geometry': point, 'properties': {}}
    for read in (
        lambda: gm.from_geojson(point),
        lambda: gm.from_geojson([point]),
        lambda: gm.from_geojson(feature, as_features=True),
    ):
        with pytest.raises(TypeError, match='from_geo_interface'):
            read()
    with pytest.raises(TypeError, match=r'(?:gm|gometry)\.require'):
        gm.distance(point, gm.Point())
    imported = gm.from_geo_interface(point)
    assert imported.coordinate_axes == 'XYM'
    assert imported == gm.Point(1, 2, m=3)
    assert gm.from_geo_interface(shapely.set_srid(point, 3857)) == imported.with_space(
        gm.Space(crs=3857, model='planar')
    )
    assert gm.from_geo_interface(point.__geo_interface__) == gm.Point(1, 2, z=3)
    xyz = shapely.Point(1, 2, 3)
    with pytest.raises(TypeError, match='from_geo_interface'):
        gm.from_geojson(xyz)
    assert gm.from_geojson(xyz.__geo_interface__).coordinate_axes == 'XYZ'
    expected = gm.from_wkb(shapely.to_wkb(point, include_srid=True))
    assert expected == gm.Point(1, 2, m=3)
    assert gm.Features.from_columns((point,), columns={}).geometries[0] == expected

    for wkt in (
        'GEOMETRYCOLLECTION (POINT M (1 2 3), POINT (4 5))',
        'GEOMETRYCOLLECTION (POINT Z (1 2 3), GEOMETRYCOLLECTION (POINT M (4 5 6)))',
    ):
        collection = shapely.from_wkt(wkt)
        with pytest.raises(TypeError, match='from_geo_interface'):
            gm.from_geojson(collection)
        assert gm.from_geo_interface(collection).has_m
        assert gm.GeometryArray([collection])[0].has_m


@pytest.mark.parametrize('ctor', [gm.GeometryArray, gm.SpatialIndex])
@pytest.mark.parametrize('carrier', [list, tuple, iter])
def test_geometry_ingress_reports_first_logical_row(ctor, carrier) -> None:
    a = gm.Point(1, 2, space=gm.Space(crs=4326))
    b = gm.Point(1, 2, space=gm.Space(crs=3857))
    for rows, kind, row in (
        ([None, 'bad'], TypeError, 1),
        ([None, b'bad', 'bad'], gm.ParseError, 1),
        ([None, a, b, b'bad'], gm.CRSMismatchError, 2),
    ):
        with pytest.raises(kind) as failure:
            ctor(carrier(rows))
        assert failure.value.__notes__ == [f'while processing array element {row}']


@pytest.mark.parametrize('ctor', [gm.GeometryArray, gm.SpatialIndex])
def test_geometry_ingress_does_not_read_past_bad_generator_row(ctor) -> None:
    class Records(list):
        calls = 0

        def __iter__(self):
            self.calls += 1
            yield None
            yield b'bad'
            pytest.fail('read past bad row')

    records = Records()
    with pytest.raises(gm.ParseError):
        ctor(records)
    assert records.calls == 1


def test_sparse_ingress_preserves_missing_runs_across_batches() -> None:
    point = gm.Point(1, 2)
    gap = [None] * 32_768
    rows = [*gap, point, None, point, *gap]
    array = gm.GeometryArray(rows)
    assert len(array) == len(rows)
    expected = [len(gap), len(gap) + 2]
    assert np.flatnonzero(~array.is_missing).tolist() == expected
    assert sorted(gm.SpatialIndex(tuple(rows)).query(point)) == expected
    with pytest.raises(gm.ParseError) as failure:
        gm.GeometryArray([*rows, b'bad', 'later'])
    assert failure.value.__notes__ == [f'while processing array element {len(rows)}']
