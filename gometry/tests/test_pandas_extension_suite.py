"""pandas' own extension-array conformance suite over GeometryExtensionArray.

Borrowed gate: ``pandas.tests.extension.base`` exercises the behavior classes
bespoke probes cannot enumerate (this suite would have caught both live glue
bugs — the scalar ``__eq__`` and the empty-deleting ``dropna``). Sorting runs
on the array's non-spatial hash key; order comparisons, ``searchsorted``,
``diff`` and the numeric reductions and arithmetic are refused by design, and
the overrides here pin each refusal. Focused interop tests cover the mutable
pandas-container contract.
"""

from __future__ import annotations

import importlib
import itertools
import operator
from io import StringIO

import gometry as gm
import numpy as np
import pytest

pd = pytest.importorskip(
    'pandas', reason='pandas is an optional extension-array dependency'
)
base = pytest.importorskip(
    'pandas.tests.extension.base',
    reason='pandas extension-test module is unavailable in this environment',
)
_pandas = importlib.import_module('gometry._pandas')
GeometryDtype = _pandas.GeometryDtype
GeometryExtensionArray = _pandas.GeometryExtensionArray


def _points(n: int) -> list[gm.Point]:
    return [gm.Point(float(i), float(i % 7)) for i in range(n)]


def _ordered_points() -> tuple[gm.Point, gm.Point, gm.Point]:
    """Points A < B < C under the array's argsort key.

    Sorting uses an unspecified hash key, not spatial or numeric order.
    Order these distinct fixtures by the same public scalar hashes.
    """
    base = 1.0
    first = np.nextafter(base, 2.0)
    second = np.nextafter(first, 2.0)
    points = [gm.Point(base, 0.0), gm.Point(first, 0.0), gm.Point(second, 0.0)]
    assert len({hash(point) for point in points}) == 3
    a, b, c = sorted(points, key=hash)
    return a, b, c


@pytest.fixture
def dtype() -> GeometryDtype:
    return GeometryDtype()


@pytest.fixture
def data() -> GeometryExtensionArray:
    """Length-10, first two distinct non-missing (suite contract)."""
    return GeometryExtensionArray(gm.GeometryArray(_points(10)))


@pytest.fixture
def data_missing() -> GeometryExtensionArray:
    """[missing, valid] (suite requirement)."""
    return GeometryExtensionArray._from_sequence([None, gm.Point(1.0, 1.0)])


@pytest.fixture(params=['data', 'data_missing'])
def all_data(request, data, data_missing):
    if request.param == 'data':
        return data
    return data_missing


@pytest.fixture
def data_repeated(data):
    def gen(count):
        for _ in range(count):
            yield data

    return gen


@pytest.fixture
def data_for_sorting() -> GeometryExtensionArray:
    """[B, C, A] with A < B < C under the argsort order."""
    a, b, c = _ordered_points()
    return GeometryExtensionArray._from_sequence([b, c, a])


@pytest.fixture
def data_missing_for_sorting() -> GeometryExtensionArray:
    """[B, NA, A] with A < B under the argsort order."""
    a, b, _ = _ordered_points()
    return GeometryExtensionArray._from_sequence([b, None, a])


@pytest.fixture
def na_cmp():
    return lambda x, y: x is None and y is None


@pytest.fixture
def na_value():
    return None


@pytest.fixture
def data_for_grouping() -> GeometryExtensionArray:
    """[B, B, NA, NA, A, A, B, C] with A < B < C under the argsort order."""
    a, b, c = _ordered_points()
    return GeometryExtensionArray._from_sequence([b, b, None, None, a, a, b, c])


@pytest.fixture(params=[True, False])
def box_in_series(request):
    return request.param


@pytest.fixture(
    params=[
        lambda _x: 1,
        lambda x: [1] * len(x),
        lambda x: pd.Series([1] * len(x)),
        lambda x: x,
    ],
    ids=['scalar', 'list', 'series', 'object'],
)
def groupby_apply_op(request):
    return request.param


@pytest.fixture(params=[True, False])
def as_frame(request):
    return request.param


@pytest.fixture(params=[True, False])
def as_series(request):
    return request.param


@pytest.fixture(params=[True, False])
def use_numpy(request):
    return request.param


@pytest.fixture(params=['ffill', 'bfill'])
def fillna_method(request):
    return request.param


@pytest.fixture(params=[None, lambda x: x])
def sort_by_key(request):
    """Mirrors pandas' own fixture (pandas/conftest.py): no key, then identity."""
    return request.param


@pytest.fixture(params=[True, False])
def as_array(request):
    return request.param


@pytest.fixture
def invalid_scalar(data):
    return object.__new__(object)


@pytest.fixture(params=[True, False])
def using_nan_is_na(request):
    """Mirrors pandas' own session fixture (pandas/conftest.py)."""
    with pd.option_context('future.distinguish_nan_and_na', not request.param):
        yield request.param


class TestDtype(base.BaseDtypeTests):
    pass


class TestInterface(base.BaseInterfaceTests):
    pass


class TestConstructors(base.BaseConstructorsTests):
    def test_from_dtype(self, data):
        """Concrete dtype instances construct extension arrays directly."""
        expected = pd.Series(data)
        result = pd.Series(list(data), dtype=data.dtype)
        pd.testing.assert_series_equal(result, expected)


class TestGetitem(base.BaseGetitemTests):
    @pytest.mark.parametrize(
        'indexer',
        [[0, 1, 2, pd.NA], pd.array([0, 1, 2, pd.NA], dtype='Int64')],
        ids=['list', 'integer-array'],
    )
    def test_getitem_series_integer_with_missing_raises(self, data, indexer):
        """A string-indexed Series treats integers as labels, so NA never matches.

        pandas' base test (xfailed upstream for every extension array) expects
        the integer-NA `ValueError`; pandas resolves this lookup by label and
        raises `KeyError` before the array is consulted.
        """
        series = pd.Series(data, index=[chr(100 + i) for i in range(len(data))])
        with pytest.raises(KeyError, match='are in the'):
            series[indexer]


class TestIndex(base.BaseIndexTests):
    pass


class TestMissing(base.BaseMissingTests):
    def test_fillna_readonly(self, data_missing) -> None:
        data = data_missing.copy()
        data._readonly = True

        result = data.fillna(data_missing[1])
        assert result[0] == data_missing[1]
        pd.testing.assert_extension_array_equal(data, data_missing)

        before = data.copy()
        with pytest.raises(ValueError, match='cannot modify read-only array'):
            data.fillna(data_missing[1], copy=False)
        pd.testing.assert_extension_array_equal(data, before)


class TestCasting(base.BaseCastingTests):
    pass


class TestPrinting(base.BasePrintingTests):
    pass


class TestReshaping(base.BaseReshapingTests):
    @pytest.mark.parametrize(
        'index',
        [
            pd.MultiIndex.from_product([['A', 'B'], ['a', 'b']], names=['a', 'b']),
            pd.MultiIndex.from_tuples([('A', 'a'), ('A', 'b'), ('B', 'b')]),
            pd.MultiIndex.from_product([('A', 'B'), ('a', 'b', 'c'), (0, 1, 2)]),
            pd.MultiIndex.from_tuples([
                ('A', 'a', 1),
                ('A', 'b', 0),
                ('A', 'a', 0),
                ('B', 'a', 0),
                ('B', 'c', 1),
            ]),
        ],
    )
    @pytest.mark.parametrize('obj', ['series', 'frame'])
    def test_unstack(self, data, index, obj):
        """Unstack with `None` as the missing geometry.

        The base test passes `fill_value=data.dtype.na_value` to the object
        reference; for `na_value=None` pandas reads that as "no fill value" and
        fills with NaN, so its expectation names the wrong missing marker.
        Everything else is pandas' own assertion sequence.
        """
        final_length = min(len(index), len(data))
        index = index[:final_length]
        data = data[:final_length]
        if obj == 'series':
            ser = pd.Series(data, index=index)
        else:
            ser = pd.DataFrame({'A': data, 'B': data}, index=index)

        levels = range(index.nlevels)
        combinations = itertools.chain.from_iterable(
            itertools.permutations(levels, size) for size in range(1, index.nlevels)
        )
        for level in combinations:
            result = ser.unstack(level=list(level))
            assert all(
                isinstance(result[column].array, type(data))
                for column in result.columns
            )
            if obj == 'series':
                alternative = ser.to_frame().unstack(level=list(level))
                pd.testing.assert_frame_equal(result, alternative.droplevel(0, axis=1))

            expected = ser.astype(object).unstack(level=list(level))
            expected = expected.where(expected.notna(), None)
            if obj == 'series':
                assert expected.dtypes.eq(np.dtype(object)).all()
            pd.testing.assert_frame_equal(result.astype(object), expected)


class TestGroupby(base.BaseGroupbyTests):
    pass


class TestMethods(base.BaseMethodsTests):
    """Sorting uses the WKB-byte argsort key; order comparisons are refused."""

    def test_json_roundtrip(self, data):
        series = pd.Series(data)
        encoded = series.astype(object).to_json(
            default_handler=lambda geometry: geometry.to_wkb().hex()
        )
        values = pd.read_json(StringIO(encoded), typ='series', dtype=str)
        restored = gm.from_wkb([bytes.fromhex(value) for value in values])
        pd.testing.assert_series_equal(
            pd.Series(restored.to_pandas(), index=values.index), series
        )

    def test_combine_le(self, data_repeated):
        first, second = data_repeated(2)
        with pytest.raises(TypeError, match='not supported'):
            pd.Series(first).combine(pd.Series(second), operator.le)

    def test_searchsorted(self, data_for_sorting, as_series):
        smallest = data_for_sorting.take([2, 0, 1])
        needle = data_for_sorting[2]
        values = pd.Series(smallest) if as_series else smallest
        with pytest.raises(TypeError, match='not supported'):
            values.searchsorted(needle)

    @pytest.mark.parametrize('periods', [1, -2])
    def test_diff(self, data, periods):
        with pytest.raises(TypeError, match='diff'):
            pd.Series(data).diff(periods)
