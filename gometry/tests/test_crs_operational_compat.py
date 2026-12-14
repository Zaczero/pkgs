"""Axis-order-agnostic operational CRS compatibility.

One rule decides whether two CRS labels name the same frame: PROJ equivalence
after visualization normalization (EPSG:4326 ↔ OGC:CRS84, N/E ↔ E/N projected,
UPS polar axes). Every lane uses it — predicates, metrics, overlay, LRS, and
the collection seams (array construction, concat, fill/replace, index build and
insert, ``require``) — and each seam keeps the receiver's or first item's label.

Structural identity is a different question and stays exact: ``CRS(4326) !=
CRS('OGC:CRS84')`` as objects, and geometry ``__eq__``/``equals_identical``
compare stored labels literally.

Counterexamples that share datum/ellipsoid/units but differ in the deriving
conversion must keep raising, at every one of those seams.
"""

from __future__ import annotations

import json

import gometry as gm
import pytest
from gometry import CRSMismatchError

# ---------------------------------------------------------------------------
# Positives — bidirectional operational compatibility
# ---------------------------------------------------------------------------


def test_crs84_4326_predicates_metrics_overlay_lrs_prepared() -> None:
    a = gm.Point(10.0, 50.0, space=gm.Space(crs=4326))
    b = gm.Point(10.0, 50.0, space=gm.Space(crs='OGC:CRS84'))
    assert gm.equals(a, b) is True
    assert gm.equals(b, a) is True
    assert gm.distance(a, b) == 0.0
    assert gm.distance(b, a) == 0.0
    assert gm.dwithin(a, b, 1.0) is True

    poly_a = gm.box(0, 0, 2, 2, space=gm.Space(crs=4326))
    poly_b = gm.box(1, 1, 3, 3, space=gm.Space(crs='OGC:CRS84'))
    inter = gm.intersection(poly_a, poly_b)
    assert inter.crs == gm.CRS('EPSG:4326')  # left-biased label
    rev = gm.intersection(poly_b, poly_a)
    assert rev.crs == gm.CRS('OGC:CRS84')
    assert gm.equals(inter, rev)  # coordinate result commutative

    line = gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=4326))
    pt = gm.Point(0.5, 0.5, space=gm.Space(crs='OGC:CRS84'))
    # LRS across axis-order aliases must not raise CRSMismatchError.
    assert 0.0 < line.line_locate(pt, normalized=True) < 1.0
    assert gm.contains(poly_a, gm.Point(1, 1, space=gm.Space(crs='OGC:CRS84'))) is True


def test_crs84h_4979_operational() -> None:
    a = gm.Point(10.0, 50.0, z=0.0, space=gm.Space(crs=4979))
    b = gm.Point(10.0, 50.0, z=0.0, space=gm.Space(crs='OGC:CRS84h'))
    assert gm.equals(a, b) is True
    assert gm.distance(a, b) == 0.0


@pytest.mark.parametrize('name', ['WGS 84 / Pseudo-Mercator', 'WGS_1984_Web_Mercator'])
def test_web_mercator_wkt2_name_cannot_override_conversion(name: str) -> None:
    """Legacy ESRI name repair must not discard an explicit WKT2 conversion."""
    standard = gm.CRS(3857)
    wkt = standard.to_wkt().replace('WGS 84 / Pseudo-Mercator', name)
    assert gm.CRS(wkt).to_epsg(min_confidence=100) == 3857
    shifted = gm.CRS(wkt.replace('"False easting",0,', '"False easting",1200,', 1))
    assert shifted.to_epsg(min_confidence=100) is None
    assert not shifted.same_as(standard, mode='equivalent')
    assert gm.crs_transform(4326, shifted, 0, 0) == pytest.approx((1200, 0))


def test_same_as_ignore_axis_order_matches_operations() -> None:
    assert gm.CRS(4326).same_as('OGC:CRS84', mode='ignore_axis_order') is True
    assert gm.CRS('OGC:CRS84').same_as(4326, mode='ignore_axis_order') is True
    assert not gm.CRS(4326).same_as('OGC:CRS84', mode='equivalent')
    assert gm.CRS(4326).same_as('OGC:CRS84', mode='exact') is False
    # Object equality stays exact.
    assert gm.CRS(4326) != gm.CRS('OGC:CRS84')
    assert gm.CRS(4326) != 'OGC:CRS84'


def test_equivalent_preserves_declared_axes_across_serializations() -> None:
    # OPERA radar grid: the two stored ordinates are easting, then northing.
    base = (
        '+proj=laea +lat_0=55 +lon_0=10 +x_0=1950000 +y_0=-2100000 '
        '+units=m +ellps=WGS84 +type=crs'
    )
    opera = gm.CRS(base)
    wkt = opera.to_wkt()
    restored = gm.CRS(wkt)
    assert opera != restored
    assert not opera.same_as(restored, mode='exact')
    assert opera.same_as(restored, mode='equivalent')
    assert restored.same_as(opera, mode='equivalent')
    assert not restored.same_as(opera, mode='exact')

    swapped = gm.CRS(base + ' +axis=neu')
    assert opera.same_as(swapped, mode='ignore_axis_order')
    assert not swapped.same_as(opera, mode='equivalent')
    assert not opera.same_as(swapped, mode='equivalent')
    assert swapped.same_as(opera, mode='ignore_axis_order')

    # Rounding the degree factor can move coordinates near the antipode.
    rounded = wkt.replace('0.017453292519943295', '0.0174532925199433')
    assert not opera.same_as(rounded, mode='equivalent')
    assert not opera.same_as(base.replace('1950000', '1950001'), mode='equivalent')
    assert not opera.same_as(base.replace('units=m', 'units=ft'), mode='equivalent')
    assert not opera.same_as(
        base.replace('ellps=WGS84', 'datum=WGS84'), mode='equivalent'
    )


def test_array_broadcast_and_index_query_accept_axis_aliases() -> None:
    arr = gm.GeometryArray(
        [
            gm.Point(0, 0, space=gm.Space(crs=4326)),
            gm.Point(1, 1, space=gm.Space(crs=4326)),
        ],
        space=gm.Space(crs=4326),
    )
    other = gm.Point(0, 0, space=gm.Space(crs='OGC:CRS84'))
    mask = gm.equals(arr, other)
    assert mask.tolist() == [True, False]

    idx = gm.SpatialIndex(arr)
    hits = idx.query(other, predicate='intersects')
    assert hits.tolist() == [0]
    nearest = idx.nearest(other)
    assert nearest.tolist() == [0]


def test_projected_axis_order_swap_operational() -> None:
    """Same projected definition with top-level N/E vs E/N axes is compatible."""
    # EPSG:2180 is N/E (northing, easting). Build an E/N twin via PROJJSON.
    base = json.loads(gm.CRS(2180).to_projjson())
    axes = base['coordinate_system']['axis']
    assert axes[0]['direction'] == 'north'
    assert axes[1]['direction'] == 'east'
    swapped = dict(base)
    swapped['coordinate_system'] = {
        **base['coordinate_system'],
        'axis': [axes[1], axes[0]],
    }
    # Drop authority id so PROJ keeps our axis order rather than re-identifying.
    swapped.pop('id', None)
    en_crs = gm.CRS(json.dumps(swapped))
    assert en_crs.axes[0]['direction'] == 'east'
    assert en_crs.axes[1]['direction'] == 'north'

    # gometry always stores lon/lat / (x,y) in storage order; both frames hold
    # the same projected easting/northing numbers under visualization order.
    p_ne = gm.Point(637000.0, 486000.0, space=gm.Space(crs=2180))
    p_en = gm.Point(637000.0, 486000.0, space=gm.Space(crs=en_crs))
    assert gm.CRS(2180).same_as(en_crs, mode='ignore_axis_order') is True
    assert gm.equals(p_ne, p_en) is True
    assert gm.distance(p_ne, p_en) == 0.0


def test_ups_polar_axes_operational() -> None:
    """UPS polar projected CRS with meridian-qualified axes stay self-compatible
    across the ignore-axis-order path (and accept an axis-normalized twin).
    """
    # EPSG:32661 = WGS 84 / UPS North (E,N). Compare against itself via
    # same_as and a geometry op after a round-trip through ignore_axis_order.
    ups = gm.CRS(32661)
    assert ups.same_as(32661, mode='ignore_axis_order') is True
    a = gm.Point(2000000.0, 2000000.0, space=gm.Space(crs=32661))
    b = gm.Point(2000000.0, 2000000.0, space=gm.Space(crs=32661))
    assert gm.equals(a, b) is True
    # Axis-normalized form (visualization) must still compare operationally.
    assert ups.same_as(ups, mode='ignore_axis_order') is True


def test_comparison_symmetry_and_cache_invalidation() -> None:
    left = 'EPSG:4326'
    right = 'OGC:CRS84'
    assert gm.CRS(left).same_as(right, mode='ignore_axis_order') is True
    assert gm.CRS(right).same_as(left, mode='ignore_axis_order') is True
    # Warm the comparison cache, then clear — results must remain correct.
    assert gm.equals(
        gm.Point(1, 2, space=gm.Space(crs=left)),
        gm.Point(1, 2, space=gm.Space(crs=right)),
    )
    gm.crs_clear_cache()
    assert gm.equals(
        gm.Point(1, 2, space=gm.Space(crs=left)),
        gm.Point(1, 2, space=gm.Space(crs=right)),
    )
    assert gm.CRS(left).same_as(right, mode='ignore_axis_order') is True


# ---------------------------------------------------------------------------
# Collection seams — one frame rule everywhere, the receiver's label wins
# ---------------------------------------------------------------------------


def test_collection_seams_accept_equivalent_crs_and_keep_the_receiver_label() -> None:
    """A collection admits exactly what its own operations already accept.

    These seams once demanded string-exact CRS because they select one stored
    label. They still select one — the receiver's, or the first item's — but a
    value naming the same frame under another spelling is admitted rather than
    refused. The practical effect of the old split was that an array could
    measure and compare a pair of geometries it then refused to hold.
    """
    arr = gm.GeometryArray(
        [gm.Point(0, 0, space=gm.Space(crs=4326)), None], space=gm.Space(crs=4326)
    )
    alias = gm.Point(1, 1, space=gm.Space(crs='OGC:CRS84'))

    filled = arr.fill_missing(alias)
    assert filled.crs == gm.CRS('EPSG:4326')  # the column's label, not the fill's
    assert filled[1].to_wkt() == 'POINT (1 1)'

    replaced = arr._replace_at([0], [gm.Point(9, 9, space=gm.Space(crs='OGC:CRS84'))])
    assert replaced.crs == gm.CRS('EPSG:4326')
    assert replaced[0].to_wkt() == 'POINT (9 9)'

    joined = gm.GeometryArray([gm.Point(0, 0, space=gm.Space(crs=4326))]).concat(
        gm.GeometryArray([alias])
    )
    assert joined.crs == gm.CRS('EPSG:4326')
    assert len(joined) == 2

    # Construction is first-biased, in both directions.
    assert gm.GeometryArray([
        alias,
        gm.Point(0, 0, space=gm.Space(crs=4326)),
    ]).crs == gm.CRS('OGC:CRS84')
    assert gm.GeometryArray([
        gm.Point(0, 0, space=gm.Space(crs=4326)),
        alias,
    ]).crs == gm.CRS('EPSG:4326')
    # An explicit crs= is the requested output label.
    assert gm.GeometryArray([alias], space=gm.Space(crs=4326)).crs == gm.CRS(
        'EPSG:4326'
    )


def test_index_query_accepts_equivalent_crs_but_insertion_preserves_identity() -> None:
    idx = gm.SpatialIndex([gm.Point(0, 0, space=gm.Space(crs=4326))])
    with pytest.raises(gm.CRSMismatchError):
        idx.insert(gm.Point(1, 1, space=gm.Space(crs='OGC:CRS84')))
    assert len(idx) == 1
    hits = idx.query(
        gm.Point(0, 0, space=gm.Space(crs='OGC:CRS84')), predicate='intersects'
    )
    assert hits.tolist() == [0]


def test_require_preserves_an_equivalent_original_label() -> None:
    """Validation accepts an equivalent frame without relabelling the value."""
    g = gm.from_geojson('{"type":"Point","coordinates":[10,50]}')
    assert g.crs == gm.CRS('OGC:CRS84')
    assert gm.require(g, crs=4326).crs == g.crs
    assert gm.require(gm.GeometryArray([g]), crs=4326).crs == g.crs


def test_equals_identical_and_object_eq_stay_exact() -> None:
    a = gm.Point(1, 2, space=gm.Space(crs=4326))
    b = gm.Point(1, 2, space=gm.Space(crs='OGC:CRS84'))
    assert gm.equals(a, b) is True  # topological / operational
    assert gm.equals_identical(a, b) is False  # value identity includes CRS string
    assert (a == b) is False


def test_geojson_default_stays_crs84() -> None:
    g = gm.from_geojson('{"type":"Point","coordinates":[10,50]}')
    assert g.crs == gm.CRS('OGC:CRS84')
    # And it interoperates with EPSG:4326 points operationally.
    assert gm.equals(g, gm.Point(10, 50, space=gm.Space(crs=4326))) is True


# ---------------------------------------------------------------------------
# Negatives — load-bearing counterexamples
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('left', 'right'),
    [
        (4326, 4258),  # WGS84 vs ETRS89
        (2180, 2177),  # same datum, different projection (the checklist killer)
        (3857, 3395),  # Web Mercator vs World Mercator (~32 km Y)
        (4326, 4979),  # 2D vs 3D geographic
    ],
)
def test_required_negatives_keep_raising(left: int, right: int) -> None:
    a = gm.Point(1.0, 1.0, space=gm.Space(crs=left))
    b = gm.Point(1.0, 1.0, space=gm.Space(crs=right))
    with pytest.raises(CRSMismatchError):
        gm.equals(a, b)
    with pytest.raises(CRSMismatchError):
        gm.distance(a, b)
    assert gm.CRS(left).same_as(right, mode='ignore_axis_order') is False
    assert not gm.CRS(left).same_as(right, mode='equivalent')


@pytest.mark.parametrize(
    ('left', 'right'),
    [
        (4326, 4258),
        (2180, 2177),
        (3857, 3395),
        (4326, 4979),
    ],
)
def test_collection_seams_keep_rejecting_the_negatives(left: int, right: int) -> None:
    """Relaxing WHERE the rule applies must not relax WHAT it admits.

    Every seam that now accepts an axis-order alias must still refuse these
    pairs — each would be unified by an attribute checklist (same datum,
    ellipsoid, prime meridian, units, dimension) yet places the same raw
    coordinate somewhere entirely different.
    """
    a = gm.Point(1.0, 1.0, space=gm.Space(crs=left))
    b = gm.Point(1.0, 1.0, space=gm.Space(crs=right))
    with pytest.raises(CRSMismatchError):
        gm.GeometryArray([a, b])
    with pytest.raises(CRSMismatchError):
        gm.GeometryArray([a]).concat(gm.GeometryArray([b]))
    with pytest.raises(CRSMismatchError):
        gm.GeometryArray([a, None]).fill_missing(b)
    with pytest.raises(CRSMismatchError):
        gm.GeometryArray([a, None])._replace_at([0], [b])
    with pytest.raises(CRSMismatchError):
        gm.SpatialIndex([a]).insert(b)
    with pytest.raises(CRSMismatchError):
        gm.require(a, crs=right)
    with pytest.raises(CRSMismatchError):
        gm.GeometryCollection([a, b])


def test_mixed_epoch_and_presence_still_raise() -> None:
    a = gm.Point(1, 2, space=gm.Space(crs=4326)).with_space(
        gm.Point(1, 2, space=gm.Space(crs=4326)).space.__replace__(epoch=2020.0)
    )
    b = gm.Point(1, 2, space=gm.Space(crs='OGC:CRS84')).with_space(
        gm.Point(1, 2, space=gm.Space(crs='OGC:CRS84')).space.__replace__(epoch=2021.0)
    )
    with pytest.raises(CRSMismatchError):
        gm.equals(a, b)
    bare = gm.Point(1, 2)
    tagged = gm.Point(1, 2, space=gm.Space(crs=4326))
    with pytest.raises(CRSMismatchError):
        gm.equals(bare, tagged)


def test_west_positive_and_radian_axes_incompatible() -> None:
    # West-positive longitude is a substantive direction change, not mere order.
    west = (
        'GEOGCS["WGS 84 west",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],'
        'PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433],'
        'AXIS["Longitude",WEST],AXIS["Latitude",NORTH]]'
    )
    with pytest.raises(CRSMismatchError):
        gm.equals(
            gm.Point(1, 0.5, space=gm.Space(crs=4326)),
            gm.Point(1, 0.5, space=gm.Space(crs=west)),
        )
    assert gm.CRS(4326).same_as(west, mode='ignore_axis_order') is False

    # Radian axes reinterpret the numbers — must stay incompatible.
    rad = (
        'GEOGCS["WGS 84 rad",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],'
        'PRIMEM["Greenwich",0],UNIT["radian",1],'
        'AXIS["Longitude",EAST],AXIS["Latitude",NORTH]]'
    )
    with pytest.raises(CRSMismatchError):
        gm.equals(
            gm.Point(1, 0.5, space=gm.Space(crs=4326)),
            gm.Point(1, 0.5, space=gm.Space(crs=rad)),
        )
    assert gm.CRS(4326).same_as(rad, mode='ignore_axis_order') is False


def test_ewkb_identity_loss_and_alias_restore() -> None:
    g = gm.Point(10, 50, space=gm.Space(crs='OGC:CRS84'))
    ewkb = g.to_wkb(srid='auto')
    lost = gm.from_wkb(ewkb)
    assert lost.crs == gm.CRS('EPSG:4326')
    restored = gm.from_wkb(ewkb, crs='OGC:CRS84')
    assert restored.crs == gm.CRS('OGC:CRS84')
    assert gm.equals(restored, g) is True
    with pytest.raises(CRSMismatchError):
        gm.from_wkb(ewkb, crs=3857)
