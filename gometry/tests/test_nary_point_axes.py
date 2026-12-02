"""N-ary point axes follow partition reconciliation before assembly."""

import gometry as gm
import pytest


@pytest.mark.parametrize(
    ('binary', 'aggregate'),
    [(gm.union, gm.union_all), (gm.symmetric_difference, gm.symmetric_difference_all)],
)
@pytest.mark.parametrize('include_empty', [False, True])
def test_disjoint_points_retain_their_own_axes(binary, aggregate, include_empty):
    xy = gm.Point(0, 0)
    xyz = gm.Point(1, 0, z=7)
    expected = gm.GeometryCollection([xy, xyz])
    for left, right in ((xy, xyz), (xyz, xy)):
        values = [left, right]
        if include_empty:
            values.append(gm.from_wkt('POINT EMPTY'))
        packed = gm.GeometryArray([left, None])
        for result in (
            aggregate(values),
            aggregate(gm.GeometryArray(values)),
            binary(left, right),
            binary(packed, right)[0],
            binary(right, packed)[0],
        ):
            assert isinstance(result, gm.GeometryCollection)
            assert gm.equals(result, expected)
            assert result.coordinate_axes == 'XYZ'
            assert {part.coords[0] for part in result} == {(0, 0), (1, 0, 7)}


@pytest.mark.parametrize(
    ('left', 'right', 'axes', 'record'),
    [
        (gm.Point(0, 0), gm.Point(0, 0, z=7, m=9), 'XYZM', (0, 0, 7, 9)),
        (gm.Point(0, 0, z=7), gm.Point(0, 0, m=9), 'XYZM', (0, 0, 7, 9)),
        (gm.Point(0, 0, z=1, m=5), gm.Point(0, 0, z=3, m=5), 'XYZM', (0, 0, 2, 5)),
        (gm.Point(0, 0, z=1, m=5), gm.Point(0, 0, z=3, m=6), 'XYZ', (0, 0, 2)),
    ],
)
def test_coincident_points_resolve_z_and_m_independently(left, right, axes, record):
    # The remote line makes this operand non-puntal. Its fields do not
    # participate in attribution or change the intersected point's axes.
    remote = gm.LineString([(10, 0), (11, 0)], z=[80, 81], m=[90, 91])
    mixed = gm.GeometryCollection([right, remote])
    disjoint = gm.Point(20, 0, z=100, m=100)
    for result in (
        gm.union(left, right),
        gm.intersection(left, right),
        gm.intersection(right, left),
        gm.intersection_all([left, right]),
        gm.intersection(left, mixed),
        gm.intersection(gm.GeometryArray([mixed]), left)[0],
        gm.intersection(gm.GeometryArray([left]), mixed)[0],
        gm.intersection_all([left, mixed]),
    ):
        assert isinstance(result, gm.Point)
        assert gm.equals(result, gm.Point(0, 0))
        assert result.coordinate_axes == axes
        assert result.coords[0] == record
    # Odd row membership keeps the site, but an unrelated site is not a donor.
    odd = gm.symmetric_difference_all([left, right, gm.Point(0, 0), disjoint])
    assert gm.equals(odd, gm.MultiPoint([(0, 0), (20, 0)]))
    assert set(odd.coords) == {record, (20, 0, 100, 100)}
    even = gm.symmetric_difference_all([left, right])
    assert even.is_empty and even.coordinate_axes == 'XYZM'


@pytest.mark.parametrize('operation', [gm.union_all, gm.symmetric_difference_all])
def test_point_overlay_visits_shared_collection_support_once(operation):
    point = gm.from_wkt('POINT ZM (1 2 3 4)')
    value = point
    for _ in range(128):
        value = gm.GeometryCollection([value, value])

    assert operation([value]).to_wkb() == point.to_wkb()


@pytest.mark.parametrize('shared_prefix', [False, True])
def test_point_source_order_skips_equal_shared_collection_prefixes(shared_prefix):
    left_prefix = gm.Point(1, 2)
    right_prefix = gm.Point(1, 2)
    for _ in range(127):
        left_prefix = gm.GeometryCollection([left_prefix, left_prefix])
        right_prefix = gm.GeometryCollection([right_prefix, right_prefix])
    if shared_prefix:
        right_prefix = left_prefix
    positive = gm.GeometryCollection([left_prefix, gm.Point(0.0, 0.0)])
    negative = gm.GeometryCollection([right_prefix, gm.Point(-0.0, -0.0)])
    expected = gm.from_wkt('MULTIPOINT ((-0 -0), (1 2))')

    assert gm.union_all([positive, negative]).to_wkb() == expected.to_wkb()
    assert (
        gm.symmetric_difference_all([positive, negative, negative]).to_wkb()
        == expected.to_wkb()
    )
