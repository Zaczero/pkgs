"""Public PairCase builders and timed callables for the release manifest.

Registers into ``PUBLIC_CASE_BUILDERS`` (keyed by gometry row name). Timed
callables perform no validation; all checks live in compare/preconditions.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from hashlib import sha256
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import numpy as np
import gometry as gm

from _bench_chart_edge_reference import (
    country_exterior_chart_length,
    polygonal_chart_areas,
)

if TYPE_CHECKING:
    from collections.abc import Callable

from _bench_oracles import (
    OracleContext,
    OracleMismatch,
    PairCase,
    _as_shapely,
    areal_result_equivalent,
    exact_coordinates,
    exact_mask,
    linework_result_equivalent,
    metric_allclose,
    non_unique_points_contract,
    normalized_index_pairs,
    normalized_tile_set,
    normalized_uint64_set,
    parsed_geometry_exact,
    register_public_builders,
    wrap_longitude_allclose,
)
from _bench_public_fixtures import (
    arrow_mixed_100k,
    webmerc_transform_10k,
    buildings_10k_gometry,
    buildings_10k_shapely,
    rectangle_intersection_linework_10k,
    destination_inputs_10k,
    dwithin_pairs_10k,
    geodesic_pairs_10k,
    index_build_probe_boxes,
    index_nearest_queries_1k,
    index_query_boxes_1k,
    index_rectangle_queries,
    intersection_pairs_1k,
    intersects_polygon_and_points,
    geohash_encode_inputs,
    masked_crs_200k,
    mixed_10k_gometry,
    mixed_10k_shapely,
    mixed_ewkb_10k,
    mixed_wkt_10k,
    parcels_10k,
    points_10k_gometry,
    points_10k_shapely,
    points_xy_numpy,
    prepared_polygon_and_probes,
    repair_1k_gometry,
    repair_1k_shapely,
    roads_10k_gometry,
    roads_10k_shapely,
    service_areas_1024,
    validity_10k_gometry,
    validity_10k_shapely,
)
from _bench_real_world_layers import (
    BRAZIL_BOUNDS,
    brazil_bbox_polygon,
    brazil_geometry,
    country_exteriors_multilinestring,
    country_exteriors_shapely,
    country_parts_shapely,
    country_pois_10k,
    country_pois_10k_shapely,
    load_country_geojson_text,
    load_country_features,
    load_country_parts,
)


# ---------------------------------------------------------------------------
# Case wrapper: kind + unit for the oracle driver display / helpers
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class PublicCase:
    """PairCase + display kind/unit (PairCase itself has no kind field)."""

    pair: PairCase
    kind: str
    unit: str | None = None
    useful_work: dict[str, object] = field(
        default_factory=lambda: {'count': 1, 'unit': 'equivalent-case-invocation'}
    )
    output_validator: Callable[[object], None] | None = None
    close: Callable[[], None] | None = None
    fixture_metadata: dict[str, object] | None = None

    def verify(self, context: OracleContext) -> None:
        ctx = OracleContext(
            operation=context.operation,
            kind=self.kind,
            unit=self.unit,
            oracle_identity=context.oracle_identity,
        )
        self.pair.verify(ctx)


def _case(
    gometry_call: Callable[[], object],
    competitor_call: Callable[[], object] | None,
    compare: Callable[[object, object | None, OracleContext], None],
    *,
    kind: str,
    unit: str | None = None,
    preconditions: tuple[Callable[[], None], ...] = (),
    useful_work: dict[str, object] | None = None,
    output_validator: Callable[[object], None] | None = None,
) -> PublicCase:
    return PublicCase(
        pair=PairCase(
            gometry_call=gometry_call,
            competitor_call=competitor_call,
            compare=compare,
            preconditions=preconditions,
        ),
        kind=kind,
        unit=unit,
        useful_work=useful_work or {'count': 1, 'unit': 'equivalent-case-invocation'},
        output_validator=output_validator,
    )


# Timed callables keyed by raw benchmark row name (both sides)
PUBLIC_TIMED: dict[str, Callable[[], object]] = {}


def _reg(name: str, fn: Callable[[], object]) -> Callable[[], object]:
    PUBLIC_TIMED[name] = fn
    return fn


# ---------------------------------------------------------------------------
# Compare helpers specialized for public ops
# ---------------------------------------------------------------------------


def _compare_ewkb_roundtrip(
    left: object, right: object | None, context: OracleContext
) -> None:
    """Exact parsed structure plus EWKB SRID."""
    import shapely

    if right is None:
        raise OracleMismatch('from_wkb requires competitor')
    left_rows = list(left)  # type: ignore[arg-type]
    right_rows = list(right)  # type: ignore[arg-type]
    if len(left_rows) != len(right_rows):
        raise OracleMismatch(
            'from_wkb count mismatch',
            details=f'{len(left_rows)} vs {len(right_rows)}',
        )
    for i, (lg, rg) in enumerate(zip(left_rows, right_rows, strict=True)):
        if lg is None or rg is None:
            if lg is not rg:
                raise OracleMismatch(f'from_wkb missing mismatch row={i}')
            continue
        crs = getattr(lg, 'crs', None)
        l_srid = crs.to_epsg() if crs is not None and hasattr(crs, 'to_epsg') else None
        r_srid = int(shapely.get_srid(rg))
        if l_srid != r_srid and not (l_srid is None and r_srid == 0):
            raise OracleMismatch(
                'from_wkb SRID mismatch',
                details=f'row={i} {l_srid!r} vs {r_srid!r}',
            )
    parsed_geometry_exact(left, right, context)


def _compare_from_arrow(
    left: object, right: object | None, context: OracleContext
) -> None:
    import shapely

    if right is None:
        raise OracleMismatch('from_arrow requires competitor')
    gm_arr = left
    gpd_s = right
    if len(gm_arr) != len(gpd_s):  # type: ignore[arg-type]
        raise OracleMismatch(
            'from_arrow length mismatch',
            details=f'{len(gm_arr)} vs {len(gpd_s)}',  # type: ignore[arg-type]
        )
    gm_miss = np.asarray(gm_arr.is_missing)  # type: ignore[union-attr]
    sh_miss = np.asarray(gpd_s.isna())  # type: ignore[union-attr]
    if not np.array_equal(gm_miss, sh_miss):
        raise OracleMismatch(
            'from_arrow missing mask mismatch',
            details=f'gm missing={int(gm_miss.sum())} gpd={int(sh_miss.sum())}',
        )
    if int(gm_miss.sum()) != 10_000:
        raise OracleMismatch(
            'from_arrow missing count', details=str(int(gm_miss.sum()))
        )
    crs = getattr(gm_arr, 'crs', None)
    epsg = crs.to_epsg() if crs is not None and hasattr(crs, 'to_epsg') else None
    if epsg != 32634:
        raise OracleMismatch('from_arrow CRS not 32634', details=repr(epsg))
    # Full-column topological equality outside any timed region (oracle is untimed).
    checked = 0
    for i, (g, s) in enumerate(zip(gm_arr, gpd_s, strict=True)):  # type: ignore[arg-type]
        if g is None:
            continue
        checked += 1
        ga = (
            g.with_space(g.space.__replace__(crs=None, epoch=None))
            if getattr(g, 'crs', None) is not None
            else g
        )
        if not bool(shapely.equals(_as_shapely(ga), _as_shapely(s))):
            raise OracleMismatch(f'from_arrow geometry mismatch row={i}')
    if checked != 90_000:
        raise OracleMismatch('from_arrow non-missing count', details=str(checked))


def _compare_to_wkb(left: object, right: object | None, context: OracleContext) -> None:
    """Element-for-element EWKB bytes (spec §3: same automatic-SRID path)."""
    if right is None:
        raise OracleMismatch('to_wkb requires competitor')
    a = list(left)  # type: ignore[arg-type]
    b = list(right)  # type: ignore[arg-type]
    if len(a) != len(b):
        raise OracleMismatch('to_wkb length mismatch', details=f'{len(a)} vs {len(b)}')
    for i, (ba, bb) in enumerate(zip(a, b, strict=True)):
        ba_b = bytes(ba)
        bb_b = bytes(bb)
        if ba_b != bb_b:
            raise OracleMismatch(
                'to_wkb exact bytes mismatch',
                details=(
                    f'row={i} gometry={ba_b[:12].hex()}… '
                    f'competitor={bb_b[:12].hex()}… '
                    f'lens={len(ba_b)}/{len(bb_b)}'
                ),
            )


def _coordinate_values_and_indices(
    value: object, operation: str
) -> tuple[object, np.ndarray]:
    if not isinstance(value, tuple) or len(value) != 2:
        raise OracleMismatch(f'{operation} result must be (coordinates, indexes)')
    coordinates, indexes = value
    return coordinates, np.asarray(indexes)


def _compare_coords_matrix_and_row_index(
    left: object, right: object | None, context: OracleContext
) -> None:
    if right is None:
        raise OracleMismatch('coords matrix and row_index require competitor')
    l_coords, l_idx = _coordinate_values_and_indices(
        left, 'coords matrix and row_index'
    )
    r_coords, r_idx = right  # type: ignore[misc]
    exact_coordinates(
        l_coords,
        r_coords,
        OracleContext(
            operation=context.operation,
            kind=context.kind,
            unit='m',
            oracle_identity=context.oracle_identity,
        ),
    )
    if not np.array_equal(np.asarray(l_idx), np.asarray(r_idx)):
        raise OracleMismatch(
            'coords row_index mismatch',
            details=f'shapes {np.asarray(l_idx).shape} vs {np.asarray(r_idx).shape}',
        )


def _compare_points(left: object, right: object | None, context: OracleContext) -> None:
    if right is None:
        raise OracleMismatch('points requires competitor')

    if len(left) != len(right):  # type: ignore[arg-type]
        raise OracleMismatch(
            'points count mismatch',
            details=f'{len(left)} vs {len(right)}',  # type: ignore[arg-type]
        )
    # exact XY
    lx = np.asarray([g.x for g in left], dtype=np.float64)  # type: ignore[union-attr]
    ly = np.asarray([g.y for g in left], dtype=np.float64)  # type: ignore[union-attr]
    import shapely

    rx = shapely.get_coordinates(right)[:, 0]
    ry = shapely.get_coordinates(right)[:, 1]
    if not np.array_equal(lx, rx) or not np.array_equal(ly, ry):
        raise OracleMismatch('points XY mismatch')


def _precondition_prepared_hit_rate() -> None:
    import gometry as gm

    data = prepared_polygon_and_probes()
    mask = gm.contains(data['gm_poly'], x=data['xs'], y=data['ys'])
    rate = float(np.asarray(mask).mean())
    if not (0.40 <= rate <= 0.60):
        raise OracleMismatch(
            'prepared hit rate outside 40-60%',
            details=f'rate={rate:.4%}',
        )
    if data['n_coords'] != 1316:
        raise OracleMismatch(
            'prepared polygon coordinate count',
            details=f'n_coords={data["n_coords"]}',
        )


def _precondition_dwithin_count() -> None:
    import shapely

    d = dwithin_pairs_10k()
    mask = shapely.dwithin(d['sh_a'], d['sh_b'], 100.0)
    n = int(np.asarray(mask).sum())
    if n != 5000:
        raise OracleMismatch('dwithin match count', details=f'got {n}, want 5000')


def _precondition_validity_dist() -> None:
    arr = validity_10k_gometry()
    n_valid = int(np.asarray(arr.is_valid).sum())
    if n_valid != 8000:
        raise OracleMismatch(
            'validity distribution', details=f'valid={n_valid}, want 8000'
        )


def _compare_simplify(
    left: object, right: object | None, context: OracleContext
) -> None:
    import shapely

    if right is None:
        raise OracleMismatch('simplify requires competitor')
    view = left.coords
    l_coordinates = (np.asarray(view, dtype=np.float64), view.row_index)
    l_coords, l_idx = _coordinate_values_and_indices(l_coordinates, 'simplify')
    r_coords, r_idx = shapely.get_coordinates(right, include_z=False, return_index=True)
    if len(l_coords) != len(r_coords):
        raise OracleMismatch(
            'simplify vertex count mismatch',
            details=f'{len(l_coords)} vs {len(r_coords)}',
        )
    if not np.array_equal(np.asarray(l_idx), np.asarray(r_idx)):
        raise OracleMismatch('simplify row-index mismatch')
    # endpoints preserved per row: check first/last of each run
    exact_coordinates(
        l_coords,
        r_coords,
        OracleContext(
            operation=context.operation,
            kind=context.kind,
            unit='m',
            oracle_identity=context.oracle_identity,
        ),
        atol=1e-9,
        rtol=0.0,
    )


def _as_geom_rows(value: object) -> list[object]:
    """Normalize scalar geometry / array / sequence to a row list."""
    if value is None:
        return []
    # numpy object array of shapely geoms
    if isinstance(value, np.ndarray):
        return list(value)
    # GeometryArray (has is_missing)
    if hasattr(value, 'is_missing'):
        return list(value)  # type: ignore[arg-type]
    # scalar gometry geometry (has geometry_type, no is_missing)
    if hasattr(value, 'geometry_type'):
        return [value]
    # scalar shapely (has geom_type)
    if hasattr(value, 'geom_type') and not isinstance(value, (list, tuple)):
        return [value]
    return list(value)  # type: ignore[arg-type]


def _compare_areal_result(
    left: object, right: object | None, context: OracleContext
) -> None:
    """Compare pure areal overlay output with its explicit area budget."""
    areal_result_equivalent(left, right, context, rtol=1e-6, atol=1e-3)


def _compare_repair(left: object, right: object | None, context: OracleContext) -> None:
    import shapely

    if right is None:
        raise OracleMismatch('repair requires competitor')
    left_rows = _as_geom_rows(left)
    right_rows = _as_geom_rows(right)
    if len(left_rows) != len(right_rows):
        raise OracleMismatch(
            'repair count mismatch',
            details=f'{len(left_rows)} vs {len(right_rows)}',
        )
    for i, (lg, rg) in enumerate(zip(left_rows, right_rows, strict=True)):
        if lg is None or rg is None:
            if lg is not rg:
                raise OracleMismatch(f'repair missing mismatch row={i}')
            continue
        try:
            left_valid = bool(shapely.is_valid(_as_shapely(lg)))
            right_valid = bool(shapely.is_valid(_as_shapely(rg)))
        except Exception as exc:
            raise OracleMismatch(
                'repair Shapely validity check failed', details=f'row={i}: {exc}'
            ) from exc
        if not left_valid:
            raise OracleMismatch(f'repair gometry output invalid row={i}')
        if not right_valid:
            raise OracleMismatch('repair competitor output has invalids')
    areal_result_equivalent(
        left,
        right,
        context,
        rtol=1e-6,
        atol=1e-3,
        allow_collapsed=True,
    )


def _compare_to_space(
    left: object, right: object | None, context: OracleContext
) -> None:

    if right is None:
        raise OracleMismatch('to_space requires competitor')
    gm_arr = left
    gpd_s = right
    gm_rows = list(gm_arr)  # type: ignore[call-overload]
    gm_miss = np.array([g is None for g in gm_rows], dtype=bool)
    sh_miss = np.asarray(gpd_s.isna())  # type: ignore[union-attr]
    if not np.array_equal(gm_miss, sh_miss):
        raise OracleMismatch('to_space missing mask mismatch')
    crs = getattr(gm_arr, 'crs', None)
    epsg = crs.to_epsg() if crs is not None else None
    if epsg != 3857:
        raise OracleMismatch('to_space result CRS not 3857', details=repr(epsg))
    # coordinates
    lxy = []
    rxy = []
    for g, s in zip(gm_rows, gpd_s, strict=True):  # type: ignore[arg-type]
        if g is None:
            continue
        lxy.append([g.x, g.y])
        rxy.append([s.x, s.y])
    exact_coordinates(
        np.asarray(lxy, dtype=np.float64),
        np.asarray(rxy, dtype=np.float64),
        OracleContext(
            operation=context.operation,
            kind=context.kind,
            unit='m_3857',
            oracle_identity=context.oracle_identity,
        ),
    )


def _compare_crs_transform(
    left: object, right: object | None, context: OracleContext
) -> None:
    if not isinstance(left, tuple) or not isinstance(right, tuple):
        raise OracleMismatch('crs_transform must return a tuple of coordinate arrays')
    exact_coordinates(
        np.column_stack(left),
        np.column_stack(right),
        OracleContext(
            operation=context.operation,
            kind=context.kind,
            unit='m_3857',
            oracle_identity=context.oracle_identity,
        ),
        rtol=5e-12,
        atol=1e-8,
    )


def _compare_destination(
    left: object, right: object | None, context: OracleContext
) -> None:

    if right is None:
        raise OracleMismatch('destination requires competitor')
    # left GeometryArray; right GeoSeries
    gm_rows = list(left)  # type: ignore[call-overload]
    gpd_s = right
    if len(gm_rows) != len(gpd_s):  # type: ignore[arg-type]
        raise OracleMismatch('destination length mismatch')
    lxy = np.array([[g.x, g.y] for g in gm_rows], dtype=np.float64)
    rxy = np.array([[p.x, p.y] for p in gpd_s], dtype=np.float64)  # type: ignore[union-attr]
    wrap_longitude_allclose(
        lxy,
        rxy,
        OracleContext(
            operation=context.operation,
            kind=context.kind,
            unit='deg_destination',
            oracle_identity=context.oracle_identity,
        ),
    )
    # CRS check
    crs = getattr(left, 'crs', None)
    if crs is not None and hasattr(crs, 'to_epsg') and crs.to_epsg() != 4326:
        raise OracleMismatch('destination CRS not 4326')


def _compare_index_build(
    left: object, right: object | None, context: OracleContext
) -> None:
    import shapely

    if right is None:
        raise OracleMismatch('index build requires competitor')
    gm_idx = left
    sh_tree = right
    if len(gm_idx) != 10_000:  # type: ignore[arg-type]
        raise OracleMismatch(
            'gometry index length',
            details=str(len(gm_idx)),  # type: ignore[arg-type]
        )
    if len(sh_tree) != 10_000:  # type: ignore[arg-type]
        raise OracleMismatch(
            'shapely tree length',
            details=str(len(sh_tree)),  # type: ignore[arg-type]
        )
    probes = index_build_probe_boxes()
    for box in probes:
        gm_c = set(np.asarray(gm_idx.candidates(box)).tolist())  # type: ignore[union-attr]
        sh_c = set(
            np.asarray(sh_tree.query(shapely.box(*box.bounds))).tolist()  # type: ignore[union-attr]
        )
        if gm_c != sh_c:
            raise OracleMismatch(
                'index build probe candidates mismatch',
                details=f'gm={sorted(gm_c)[:8]} sh={sorted(sh_c)[:8]}',
            )


def _compare_nearest(
    left: object, right: object | None, context: OracleContext
) -> None:
    if right is None:
        raise OracleMismatch('nearest requires competitor')
    # left: (query_ids, tree_ids, dist)
    lq, lt, ld = left  # type: ignore[misc]
    rq, rt, rd = right  # type: ignore[misc]
    normalized_index_pairs(
        (lq, lt),
        (rq, rt),
        context,
    )
    metric_allclose(
        ld,
        rd,
        OracleContext(
            operation=context.operation,
            kind=context.kind,
            unit='m',
            oracle_identity=context.oracle_identity,
        ),
    )
    # uniqueness: each query once
    lq_a = np.asarray(lq)
    if lq_a.size != np.unique(lq_a).size:
        raise OracleMismatch('nearest query ids not unique')


def _compare_from_geojson(
    left: object, right: object | None, context: OracleContext
) -> None:
    import gometry as gm
    import shapely

    if not isinstance(left, gm.Features):
        raise OracleMismatch('from_geojson requires a feature collection')
    geometries = left.geometries
    if right is None:
        raise OracleMismatch('from_geojson requires competitor')
    if hasattr(left, 'geometries'):
        left = left.geometries  # type: ignore[union-attr]
    if len(geometries) != 217:
        raise OracleMismatch(
            'from_geojson country count',
            details=str(len(geometries)),
        )
    right_geometries, properties, ids = right  # type: ignore[misc]

    def same_value(actual, expected):
        # Gometry exposes frozen JSON arrays and objects rather than lists and dicts.
        if isinstance(expected, dict):
            return actual.keys() == expected.keys() and all(
                same_value(actual[key], value) for key, value in expected.items()
            )
        if isinstance(expected, list):
            return len(actual) == len(expected) and all(
                same_value(a, b) for a, b in zip(actual, expected, strict=True)
            )
        return actual == expected

    if not same_value(left.properties, properties) or list(left.ids) != ids:
        raise OracleMismatch('country feature properties or IDs changed row alignment')
    if len(right_geometries) != 217:
        raise OracleMismatch(
            'from_geojson competitor count',
            details=str(len(right_geometries)),
        )
    # coordinate count
    n_coords = 0
    for g in geometries:
        if g is None:
            raise OracleMismatch('from_geojson country geometry is missing')
        n_coords += len(g.coords)
    if n_coords != 16_604:
        raise OracleMismatch('from_geojson coordinate count', details=str(n_coords))
    # Rowwise geometric equality is required. Equal bounds alone must NOT pass
    # unequal shapes; when exact OGC equals fails on presentation noise, accept
    # only a tiny Hausdorff distance (never bounds-as-equality).
    for i, (g, s) in enumerate(zip(geometries, right_geometries, strict=True)):
        if bool(shapely.equals(_as_shapely(g), _as_shapely(s))):
            continue
        try:
            hausdorff = float(
                shapely.hausdorff_distance(_as_shapely(g), _as_shapely(s))
            )
        except Exception as exc:
            raise OracleMismatch(
                'from_geojson geometry mismatch',
                details=(
                    f'row={i} equals=False hausdorff_error={exc!r} '
                    f'bounds_gm={g.bounds!r} bounds_sh={s.bounds!r}'
                ),
            ) from exc
        if hausdorff > 1e-9:
            raise OracleMismatch(
                'from_geojson geometry mismatch',
                details=(
                    f'row={i} equals=False hausdorff={hausdorff!r} '
                    f'bounds_gm={g.bounds!r} bounds_sh={s.bounds!r}'
                ),
            )


def _compare_join(left: object, right: object | None, context: OracleContext) -> None:
    if right is None:
        raise OracleMismatch('join requires competitor')
    normalized_index_pairs(left, right, context)
    q, _t = left  # type: ignore[misc]
    n = len(np.asarray(q))
    if n != 10_046:
        raise OracleMismatch('join pair count', details=f'got {n}, want 10046')
    mult = Counter(np.asarray(q).tolist())
    ones = sum(1 for v in mult.values() if v == 1)
    twos = sum(1 for v in mult.values() if v == 2)
    if ones != 9_954 or twos != 46:
        raise OracleMismatch(
            'join multiplicities',
            details=f'ones={ones} twos={twos}',
        )


def _compare_h3_compact(
    left: object, right: object | None, context: OracleContext
) -> None:
    normalized_uint64_set(left, right, context)
    # uncompact recovers source — checked in precondition with shared ids


# ---------------------------------------------------------------------------
# Builders
# ---------------------------------------------------------------------------


def build_from_wkb() -> PublicCase:
    ewkb = mixed_ewkb_10k()

    def gometry_call():
        import gometry as gm

        return gm.from_wkb(ewkb)

    def competitor_call():
        import shapely

        return shapely.from_wkb(ewkb, on_invalid='raise')

    _reg('gometry.from_wkb.batch/10k_mixed_ewkb', gometry_call)
    _reg('shapely.from_wkb.batch/10k_mixed_ewkb', competitor_call)

    def pre() -> None:
        # same object identity
        assert ewkb is mixed_ewkb_10k()

    return _case(
        gometry_call,
        competitor_call,
        _compare_ewkb_roundtrip,
        kind='parsed_geometry_exact',
        preconditions=(pre,),
    )


def _compare_from_wkt(
    left: object, right: object | None, context: OracleContext
) -> None:
    """Check every parsed row's recursive WKB structure exactly."""
    if right is None:
        raise OracleMismatch('from_wkt requires competitor')
    left_rows = _as_geom_rows(left)
    right_rows = _as_geom_rows(right)
    if len(left_rows) != 10_000 or len(right_rows) != 10_000:
        raise OracleMismatch(
            'from_wkt row count mismatch',
            details=f'{len(left_rows)} vs {len(right_rows)} (want 10000)',
        )
    parsed_geometry_exact(left_rows, right_rows, context)


def build_from_wkt() -> PublicCase:
    wkts = mixed_wkt_10k()

    def gometry_call():
        import gometry as gm

        return gm.from_wkt(wkts)

    def competitor_call():
        import shapely

        return shapely.from_wkt(wkts)

    _reg('gometry.from_wkt.batch/10k_realistic_mixed_wkt', gometry_call)
    _reg('shapely.from_wkt.batch/10k_realistic_mixed_wkt', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_from_wkt,
        kind='parsed_geometry_exact',
        preconditions=(lambda: len(wkts) == 10_000,),
    )


def build_from_arrow() -> PublicCase:
    arrow = arrow_mixed_100k()

    def gometry_call():
        import gometry as gm

        return gm.from_arrow(arrow)

    def competitor_call():
        import geopandas as gpd

        return gpd.GeoSeries.from_arrow(arrow)

    _reg('gometry.from_arrow/100k_mixed_10pct_missing', gometry_call)
    _reg(
        'geopandas.GeoSeries.from_arrow/100k_mixed_10pct_missing',
        competitor_call,
    )
    return _case(
        gometry_call,
        competitor_call,
        _compare_from_arrow,
        kind='rowwise_geometry_topological',
    )


def build_to_wkb() -> PublicCase:
    gm_mixed = mixed_10k_gometry()
    sh_mixed = mixed_10k_shapely()

    def gometry_call():
        return gm_mixed.to_wkb(srid='auto')

    def competitor_call():
        import shapely

        return shapely.to_wkb(
            sh_mixed,
            hex=False,
            output_dimension=2,
            byte_order=1,
            include_srid=True,
            flavor='extended',
        )

    _reg('gometry.to_wkb.batch/10k_mixed_ewkb', gometry_call)
    _reg('shapely.to_wkb.batch/10k_mixed_ewkb', competitor_call)
    return _case(gometry_call, competitor_call, _compare_to_wkb, kind='exact_bytes')


def build_coords_matrix_and_index() -> PublicCase:
    gm_roads = roads_10k_gometry()
    sh_roads = roads_10k_shapely()

    def gometry_call():

        view = gm_roads.coords
        return np.asarray(view, dtype=np.float64), view.row_index

    def competitor_call():
        import shapely

        return shapely.get_coordinates(sh_roads, include_z=False, return_index=True)

    _reg('gometry.coords.matrix_and_index/100k_vertices', gometry_call)
    _reg('shapely.get_coordinates/100k_vertices_with_index', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_coords_matrix_and_row_index,
        kind='exact_coordinates',
        unit='m',
    )


def build_points() -> PublicCase:
    x, y = points_xy_numpy()

    def gometry_call():
        import gometry as gm

        return gm.points(x, y)

    def competitor_call():
        import shapely

        return shapely.points(x, y)

    _reg('gometry.points/10k_numpy_xy', gometry_call)
    _reg('shapely.points/10k_numpy_xy', competitor_call)
    return _case(
        gometry_call, competitor_call, _compare_points, kind='exact_coordinates'
    )


def build_coordinate_contains() -> PublicCase:
    data = prepared_polygon_and_probes()
    polygon = data['gm_poly']
    sh_poly = data['sh_poly']
    xs, ys = data['xs'], data['ys']

    def gometry_call():
        import gometry as gm

        return gm.contains(polygon, x=xs, y=ys)

    def competitor_call():
        import shapely

        return shapely.contains_xy(sh_poly, xs, ys)

    _reg(
        'gometry.contains/coordinate_100k_probes_1316_vertex_polygon',
        gometry_call,
    )
    _reg(
        'shapely.contains_xy.prepared/100k_probes_1316_vertex_polygon',
        competitor_call,
    )
    return _case(
        gometry_call,
        competitor_call,
        exact_mask,
        kind='exact_mask',
        preconditions=(_precondition_prepared_hit_rate,),
    )


def build_intersects_polygon_points() -> PublicCase:
    data = intersects_polygon_and_points()

    def gometry_call():
        import gometry as gm

        return gm.intersects(data['gm_polygon'], data['gm_points'])

    def competitor_call():
        import shapely

        return shapely.intersects(data['sh_polygon'], data['sh_points'])

    def precondition() -> None:
        result = np.asarray(gometry_call())
        for category, expected in (
            ('interior', True),
            ('boundary', True),
            ('exterior', False),
        ):
            values = result[np.asarray([label == category for label in data['labels']])]
            if values.size == 0 or not np.all(values == expected):
                raise OracleMismatch('intersects category coverage', details=category)

    _reg('gometry.intersects/12k_irregular_polygon_point_array', gometry_call)
    _reg('shapely.intersects/12k_irregular_polygon_point_array', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        exact_mask,
        kind='exact_mask',
        preconditions=(precondition,),
    )


def build_dwithin() -> PublicCase:
    d = dwithin_pairs_10k()

    def gometry_call():
        import gometry as gm

        return gm.dwithin(d['gm_a'], d['gm_b'], 100.0)

    def competitor_call():
        import shapely

        return shapely.dwithin(d['sh_a'], d['sh_b'], 100.0)

    _reg('gometry.dwithin/pairwise_10k_50pct_matches', gometry_call)
    _reg('shapely.dwithin/pairwise_10k_50pct_matches', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        exact_mask,
        kind='exact_mask',
        preconditions=(_precondition_dwithin_count,),
    )


def build_area() -> PublicCase:
    gm_b = buildings_10k_gometry()
    sh_b = buildings_10k_shapely()

    def gometry_call():
        return gm_b.area

    def competitor_call():
        import shapely

        return shapely.area(sh_b)

    def compare(left: object, right: object | None, context: OracleContext) -> None:
        # gometry's area kernel origin-shifts each ring (src/geometry/area.rs), so
        # it matches GEOS to machine precision even at UTM-scale coordinates
        # (verified max ~6e-16 relative on this fixture). Strict tolerance holds.
        metric_allclose(left, right, context, rtol=1e-12, atol=1e-6)

    _reg('gometry.area/10k_projected_buildings', gometry_call)
    _reg('shapely.area/10k_projected_buildings', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        compare,
        kind='metric_allclose',
        unit='m2',
    )


def build_bounds() -> PublicCase:
    gm_buildings = buildings_10k_gometry()
    sh_buildings = buildings_10k_shapely()

    def gometry_call():
        return gm_buildings.bounds

    def competitor_call():
        import shapely

        return shapely.bounds(sh_buildings)

    def compare(left: object, right: object | None, context: OracleContext) -> None:
        if right is None:
            raise OracleMismatch('bounds requires competitor')
        a = np.asarray(left)
        b = np.asarray(right)
        if a.dtype != np.float64 or b.dtype != np.float64:
            raise OracleMismatch(
                'bounds requires float64 output', details=f'{a.dtype} vs {b.dtype}'
            )
        if a.shape != (10_000, 4) or b.shape != (10_000, 4):
            raise OracleMismatch(
                'bounds shape mismatch', details=f'{a.shape} vs {b.shape}'
            )
        if np.isnan(a).any() or np.isnan(b).any():
            raise OracleMismatch('bounds projected buildings unexpectedly masked')
        exact_coordinates(a, b, context, rtol=0.0, atol=0.0)

    _reg('gometry.bounds/10k_projected_buildings', gometry_call)
    _reg('shapely.bounds/10k_projected_buildings', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        compare,
        kind='float64_bounds',
        unit='m',
    )


def build_length() -> PublicCase:
    gm_r = roads_10k_gometry()
    sh_r = roads_10k_shapely()

    def gometry_call():
        return gm_r.length

    def competitor_call():
        import shapely

        return shapely.length(sh_r)

    _reg('gometry.length/10k_roads_100k_vertices', gometry_call)
    _reg('shapely.length/10k_roads_100k_vertices', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        metric_allclose,
        kind='metric_allclose',
        unit='m',
    )


def build_simplify() -> PublicCase:
    gm_r = roads_10k_gometry()
    sh_r = roads_10k_shapely()

    def gometry_call():
        return gm_r.simplify(2.0, method='dp', preserve_topology=False)

    def competitor_call():
        import shapely

        return shapely.simplify(sh_r, 2.0, preserve_topology=False)

    _reg('gometry.simplify.dp/10k_roads_100k_vertices', gometry_call)
    _reg('shapely.simplify.dp/10k_roads_100k_vertices', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_simplify,
        kind='exact_coordinates',
        unit='m',
    )


def build_buffer() -> PublicCase:
    gm_p = points_10k_gometry()
    sh_p = points_10k_shapely()
    radius = 25
    quadrant_segments = 8
    # The 32-edge comparator meets this quarter-metre target (its largest
    # radial gap is about 0.1204 m). The areal oracle checks the actual outputs.
    tolerance = 0.25

    def gometry_call():
        return gm_p.buffer(
            radius,
            cap_style='round',
            join_style='round',
            tolerance=tolerance,
            miter_limit=5,
            side='both',
        )

    def competitor_call():
        import shapely

        return shapely.buffer(
            sh_p,
            radius,
            quad_segs=quadrant_segments,
            cap_style='round',
            join_style='round',
            mitre_limit=5,
            single_sided=False,
        )

    _reg('gometry.buffer/10k_projected_points', gometry_call)
    _reg('shapely.buffer/10k_projected_points', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_areal_result,
        kind='areal_result',
    )


def build_intersection() -> PublicCase:
    d = intersection_pairs_1k()

    def gometry_call():
        import gometry as gm

        return gm.intersection(d['gm_a'], d['gm_b'])

    def competitor_call():
        import shapely

        return shapely.intersection(d['sh_a'], d['sh_b'])

    _reg('gometry.intersection/pairwise_1k_irregular_polygons', gometry_call)
    _reg('shapely.intersection/pairwise_1k_irregular_polygons', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_areal_result,
        kind='areal_result',
    )


def build_intersects_pairs() -> PublicCase:
    d = intersection_pairs_1k()

    def gometry_call():
        import gometry as gm

        return gm.intersects(d['gm_a'], d['gm_b'])

    def competitor_call():
        import shapely

        return shapely.intersects(d['sh_a'], d['sh_b'])

    _reg('gometry.intersects/pairwise_1k_irregular_polygons', gometry_call)
    _reg('shapely.intersects/pairwise_1k_irregular_polygons', competitor_call)
    return _case(gometry_call, competitor_call, exact_mask, kind='exact_mask')


def build_union_all() -> PublicCase:
    d = service_areas_1024()

    def gometry_call():
        import gometry as gm

        return gm.union_all(d['gm'])

    def competitor_call():
        import shapely

        return shapely.union_all(d['sh'])

    def output_validator(value: object) -> None:
        if value is None or bool(value.is_empty):  # type: ignore[union-attr]
            raise ValueError('union_all output is empty')

    _reg('gometry.union_all/1024_service_areas', gometry_call)
    _reg('shapely.union_all/1024_service_areas', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_areal_result,
        kind='areal_result',
        useful_work={'count': 1_024, 'unit': 'input-geometries'},
        output_validator=output_validator,
    )


def build_coverage_union() -> PublicCase:
    d = parcels_10k()

    def gometry_call():
        import gometry as gm

        return gm.coverage_union_all(d['gm'])

    def competitor_call():
        import shapely

        return shapely.coverage_union_all(d['sh'])

    def pre() -> None:
        import shapely

        if not hasattr(shapely, 'coverage_is_valid'):
            raise OracleMismatch('coverage validity unavailable on Shapely competitor')
        if not bool(np.all(shapely.coverage_is_valid(d['sh']))):
            raise OracleMismatch('parcels not coverage-valid on shapely')

    _reg('gometry.coverage_union_all/10k_edge_matched_parcels', gometry_call)
    _reg('shapely.coverage_union_all/10k_edge_matched_parcels', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_areal_result,
        kind='areal_result',
        preconditions=(pre,),
    )


def build_fixed_grid_dissolve() -> PublicCase:
    """Dissolve noisy parcel boundaries into projected district footprints."""
    import geopandas as gpd
    import shapely

    # Interleave districts as in a parcel feed, keeping source group order
    # deliberately different from sorted key order. Overlap adjacent parcels
    # by 0.25 m; a 1 m grid removes the overlaps without collapsing any parcel.
    districts = np.arange(31, -1, -1)
    district_x = districts * 100 + 500_000
    keys = np.tile(districts, 16)
    x = np.tile(district_x, 16) + 10 * np.repeat(np.tile(np.arange(4), 4), 32)
    y = 5_000_000 + 10 * np.repeat(np.repeat(np.arange(4), 4), 32)
    cells = shapely.box(x - 0.125, y - 0.125, x + 10.125, y + 10.125)
    payloads = shapely.to_wkb(cells)
    space = gm.Space(crs=32632, model='planar')
    parcels = gm.from_wkb(payloads, space=space)
    groups = keys.tolist()
    table = gpd.GeoDataFrame({'district': keys}, geometry=cells, crs=32632)
    expected = shapely.box(district_x, 5_000_000, district_x + 40, 5_000_040)

    def left() -> object:
        result, ordered_keys = parcels.dissolve(by=groups, grid_size=1.0)
        return result.to_wkb(), ordered_keys, result.space

    def right() -> object:
        result = table.dissolve('district', sort=False, grid_size=1.0)
        return result.geometry.to_wkb().to_numpy(), result.index.tolist(), result.crs

    def compare(first, second, _context: OracleContext) -> None:
        for payload, order, frame in (first, second):
            if order != districts.tolist():
                raise OracleMismatch('dissolve did not preserve first group order')
            crs = frame.crs if isinstance(frame, gm.Space) else frame
            if isinstance(frame, gm.Space) and frame != space:
                raise OracleMismatch('dissolve changed Gometry Space')
            geoms = shapely.from_wkb(payload)
            if (
                str(crs) != 'EPSG:32632'
                or geoms.shape != expected.shape
                or not np.all(shapely.is_valid(geoms))
                or not np.all(shapely.equals(geoms, expected))
            ):
                raise OracleMismatch(
                    'dissolve did not produce the expected district footprints'
                )

    row = 'fixed_grid/512_parcels_32_districts'
    _reg(f'gometry.dissolve.{row}', left)
    _reg(f'geopandas.GeoDataFrame.dissolve.{row}', right)
    case = _case(
        left,
        right,
        compare,
        kind='fixed-grid-dissolve',
        useful_work={'count': len(cells), 'unit': 'input-parcels'},
    )
    case.fixture_metadata = {
        'source': 'interleaved projected parcel footprints with sub-grid overlaps',
        'sha256': sha256(b''.join(payloads) + keys.astype('<i8').tobytes()).hexdigest(),
        'groups': len(districts),
        'crs': 'EPSG:32632',
        'grid_m': 1,
        'output': 'district keys, frame and WKB',
    }
    return case


def build_is_valid() -> PublicCase:
    gm_v = validity_10k_gometry()
    sh_v = validity_10k_shapely()

    def gometry_call():
        return gm_v.is_valid

    def competitor_call():
        import shapely

        return shapely.is_valid(sh_v)

    _reg('gometry.is_valid/10k_mixed_polygons_20pct_invalid', gometry_call)
    _reg('shapely.is_valid/10k_mixed_polygons_20pct_invalid', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        exact_mask,
        kind='exact_mask',
        preconditions=(_precondition_validity_dist,),
    )


def build_repair() -> PublicCase:
    gm_r = repair_1k_gometry()
    sh_r = repair_1k_shapely()

    def gometry_call():
        return gm_r.make_valid(method='linework')

    def competitor_call():
        import shapely

        return shapely.make_valid(sh_r, method='linework', keep_collapsed=True)

    _reg('gometry.repair.linework/1k_invalid_polygons', gometry_call)
    _reg('shapely.make_valid.linework/1k_invalid_polygons', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_repair,
        kind='repair_result',
    )


def _compare_intersection_with_box(
    left: object, right: object | None, context: OracleContext
) -> None:
    if right is None:
        raise OracleMismatch('rectangle intersection requires competitor')
    left_rows = _as_geom_rows(left)
    right_rows = _as_geom_rows(right)
    if len(left_rows) != 10_000 or len(right_rows) != 10_000:
        raise OracleMismatch(
            'rectangle intersection row alignment mismatch',
            details=f'{len(left_rows)} vs {len(right_rows)}',
        )
    for i, (lg, rg) in enumerate(zip(left_rows, right_rows, strict=True)):
        if lg is None or rg is None:
            raise OracleMismatch(f'rectangle intersection unexpected missing row={i}')
    linework_result_equivalent(left_rows, right_rows, context)


def build_intersection_with_box() -> PublicCase:
    data = rectangle_intersection_linework_10k()

    def gometry_call():
        import gometry as gm

        rectangle = gm.box(
            0.0,
            0.0,
            1.0,
            1.0,
            space=gm.Space(crs=data['gm'].crs, epoch=data['gm'].epoch),
        )
        return gm.intersection(data['gm'], rectangle)

    def competitor_call():
        import shapely

        return shapely.intersection(data['sh'], shapely.box(0.0, 0.0, 1.0, 1.0))

    def precondition() -> None:
        result = _as_geom_rows(gometry_call())
        if len(result) != 10_000:
            raise OracleMismatch(
                'rectangle intersection precondition lost row alignment'
            )
        categories = data['categories']
        counts = dict.fromkeys(('crossing', 'inside', 'outside'), 0)
        for i, (category, source, clipped) in enumerate(
            zip(categories, data['gm'], result, strict=True)
        ):
            counts[category] += 1
            if clipped is None:
                raise OracleMismatch(f'rectangle intersection returned missing row={i}')
            source_sh = _as_shapely(source)
            clipped_sh = _as_shapely(clipped)
            import shapely

            if category == 'crossing':
                if bool(shapely.is_empty(clipped_sh)) or bool(
                    shapely.equals(source_sh, clipped_sh)
                ):
                    raise OracleMismatch(
                        'rectangle intersection crossing category was not clipped',
                        details=f'row={i}',
                    )
            elif category == 'inside':
                if bool(shapely.is_empty(clipped_sh)):
                    raise OracleMismatch(
                        'rectangle intersection inside category became empty',
                        details=f'row={i}',
                    )
            elif not bool(shapely.is_empty(clipped_sh)):
                raise OracleMismatch(
                    'rectangle intersection outside category was not empty',
                    details=f'row={i}',
                )
        if counts != {'crossing': 4_000, 'inside': 4_000, 'outside': 2_000}:
            raise OracleMismatch(
                'rectangle intersection category distribution drifted',
                details=repr(counts),
            )

    _reg('gometry.intersection/10k_realistic_linework_categories', gometry_call)
    _reg('shapely.intersection/10k_realistic_linework_categories', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_intersection_with_box,
        kind='linework_result',
        preconditions=(precondition,),
    )


def build_point_on_surface() -> PublicCase:
    gm_buildings = buildings_10k_gometry()
    sh_buildings = buildings_10k_shapely()

    def gometry_call():
        return gm_buildings.point_on_surface()

    def competitor_call():
        import shapely

        return shapely.point_on_surface(sh_buildings)

    def precondition() -> None:
        holes = sum(1 for geometry in gm_buildings if len(geometry.interiors) > 0)
        if holes != 2_000:
            raise OracleMismatch(
                'point_on_surface holed source count', details=str(holes)
            )
        if len(gm_buildings) != 10_000:
            raise OracleMismatch(
                'point_on_surface source count', details=str(len(gm_buildings))
            )
        concave = False
        for geometry in gm_buildings:
            coords = list(
                zip(geometry.exterior.coords.x, geometry.exterior.coords.y, strict=True)
            )
            turns = []
            for first, second, third in zip(
                coords, coords[1:], coords[2:], strict=False
            ):
                turns.append(
                    (second[0] - first[0]) * (third[1] - second[1])
                    - (second[1] - first[1]) * (third[0] - second[0])
                )
            if any(turn > 0.0 for turn in turns) and any(turn < 0.0 for turn in turns):
                concave = True
                break
        if not concave:
            raise OracleMismatch('point_on_surface fixture has no concave sources')

    def compare(left: object, right: object | None, context: OracleContext) -> None:
        non_unique_points_contract(left, right, context, sources=gm_buildings)

    _reg('gometry.point_on_surface/10k_concave_holed_buildings', gometry_call)
    _reg('shapely.point_on_surface/10k_concave_holed_buildings', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        compare,
        kind='non_unique_points_contract',
        preconditions=(precondition,),
    )


def build_to_space() -> PublicCase:
    d = masked_crs_200k()
    target_space = gm.Space(crs=3857, model='planar')

    def gometry_call():
        return d['gm'].to_space(target_space)

    def competitor_call():
        return d['gpd'].to_crs(3857)

    _reg('gometry.to_space.masked/200k_points_10pct_missing', gometry_call)
    _reg('geopandas.GeoSeries.to_crs/200k_points_10pct_missing', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_to_space,
        kind='exact_coordinates',
        unit='m_3857',
    )


def build_crs_transform() -> PublicCase:
    lon, lat = webmerc_transform_10k()
    from pyproj import Transformer

    transformer = Transformer.from_crs(4326, 3857, always_xy=True)

    def gometry_call():
        import gometry as gm

        return gm.crs_transform(4326, 3857, lon, lat)

    def competitor_call():
        return transformer.transform(lon, lat)

    _reg('gometry.crs_transform/10k_epsg4326_to3857', gometry_call)
    _reg('pyproj.Transformer.transform/10k_epsg4326_to3857', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_crs_transform,
        kind='exact_coordinates',
        unit='m_3857',
    )


def build_distance_geodesic() -> PublicCase:
    d = geodesic_pairs_10k()
    from pyproj import Geod

    geod = Geod(ellps='WGS84')

    def gometry_call():
        import gometry as gm

        return gm.distance(d['gm_a'], d['gm_b'], unit='meters')

    def competitor_call():
        _az12, _az21, dist = geod.inv(d['lon1'], d['lat1'], d['lon2'], d['lat2'])
        return np.asarray(dist, dtype=np.float64)

    _reg('gometry.distance.geodesic/10k_wgs84_pairs', gometry_call)
    _reg('pyproj.Geod.inv/10k_wgs84_pairs', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        metric_allclose,
        kind='metric_allclose',
        unit='m_geodesic',
    )


def build_destination() -> PublicCase:
    d = destination_inputs_10k()
    from pyproj import Geod

    geod = Geod(ellps='WGS84')

    def gometry_call():
        return d['starts'].destination(
            d['az'], d['dist'], path='geodesic', unit='meters'
        )

    def competitor_call():
        import geopandas as gpd
        import shapely

        lon, lat, _back = geod.fwd(
            d['lon'],
            d['lat'],
            d['az'],
            d['dist'],
            return_back_azimuth=False,
        )
        pts = shapely.points(lon, lat)
        return gpd.GeoSeries(pts, crs=4326)

    _reg('gometry.destination.geodesic/10k_wgs84', gometry_call)
    _reg(
        'pyproj.Geod.fwd+Shapely.points+GeoPandas.GeoSeries/10k_wgs84',
        competitor_call,
    )
    return _case(
        gometry_call,
        competitor_call,
        _compare_destination,
        kind='wrap_longitude_allclose',
        unit='deg_destination',
    )


def build_h3_cover() -> PublicCase:
    br = brazil_geometry()
    import h3
    from h3.api import numpy_int

    h3_shape = h3.geo_to_h3shape(br.__geo_interface__)

    def gometry_call():
        import gometry as gm

        return gm.h3_cover(br, 5, cell_rule='center').to_numpy()

    def competitor_call():
        return np.asarray(numpy_int.h3shape_to_cells(h3_shape, 5), dtype=np.uint64)

    def pre() -> None:
        ids = gometry_call()
        n = len(np.asarray(ids))
        if n != 32_260:
            raise OracleMismatch('h3 cover cell count', details=f'got {n}, want 32260')

    _reg('gometry.h3_cover.center/BR_res5_32260_cells', gometry_call)
    _reg('h3.numpy_int.h3shape_to_cells/BR_res5_32260_cells', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        normalized_uint64_set,
        kind='normalized_uint64_set',
        preconditions=(pre,),
    )


def build_h3_compact() -> PublicCase:
    br = brazil_geometry()
    import gometry as gm
    from h3.api import numpy_int

    # Common sorted resolution-5 IDs (built outside timing)
    h3_ids = np.sort(
        gm.h3_cover(br, 5, cell_rule='center').to_numpy().astype(np.uint64)
    )
    gm_cells = gm.CellArray(h3_ids, type=gm.H3Cell)

    def gometry_call():
        return gm_cells.compact().to_numpy()

    def competitor_call():
        return np.asarray(numpy_int.compact_cells(h3_ids), dtype=np.uint64)

    def pre() -> None:
        compact = np.asarray(gometry_call(), dtype=np.uint64)
        if len(compact) != 1_732:
            raise OracleMismatch(
                'h3 compact count', details=f'got {len(compact)}, want 1732'
            )
        # uncompact recovers source
        recovered = np.sort(
            gm_cells.compact().uncompact(5).to_numpy().astype(np.uint64)
        )
        if not np.array_equal(recovered, h3_ids):
            raise OracleMismatch('h3 uncompact did not recover source ids')

    _reg('gometry.h3_compact/32260_to_1732_cells', gometry_call)
    _reg('h3.numpy_int.compact_cells/32260_to_1732_cells', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        normalized_uint64_set,
        kind='normalized_uint64_set',
        preconditions=(pre,),
    )


def build_tile_cover() -> PublicCase:
    bbox = brazil_bbox_polygon()
    w, s, e, n = BRAZIL_BOUNDS

    def gometry_call():
        import gometry as gm

        return gm.tile_cover(bbox, zoom=10, cell_rule='bbox', max_cells=None)

    def competitor_call():
        import mercantile

        return tuple(mercantile.tiles(w, s, e, n, [10], truncate=False))

    def pre() -> None:
        tiles = gometry_call()
        n_tiles = len(tiles)
        if n_tiles != 15_340:
            raise OracleMismatch(
                'tile cover count', details=f'got {n_tiles}, want 15340'
            )

    def output_validator(value: object) -> None:
        if value is None or len(value) != 15_340:  # type: ignore[arg-type]
            raise ValueError('expected 15340 output tiles')

    _reg('gometry.tile_cover.bbox/BR_z10_15340_tiles', gometry_call)
    _reg('mercantile.tiles/BR_z10_15340_tiles', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        normalized_tile_set,
        kind='normalized_tile_set',
        preconditions=(pre,),
        useful_work={'count': 15_340, 'unit': 'output-tiles'},
        output_validator=output_validator,
    )


def build_index_join() -> PublicCase:
    countries = load_country_parts()
    pois_gm = country_pois_10k()
    pois_sh = country_pois_10k_shapely()
    import gometry as gm
    import shapely

    country_index = gm.SpatialIndex(countries)
    sh_parts = [shapely.from_wkb(g.to_wkb()) for g in countries]
    tree = shapely.STRtree(sh_parts)

    def gometry_call():
        return country_index.join(pois_gm, predicate='within')

    def competitor_call():
        pairs = tree.query(pois_sh, predicate='within')
        # Shapely 2 array query: pairs[0]=input/query indices, pairs[1]=tree
        return pairs[0], pairs[1]

    _reg('gometry.index.join.within/10k_pois_217_countries', gometry_call)
    _reg('shapely.STRtree.query.within/10k_pois_217_countries', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_join,
        kind='normalized_index_pairs',
    )


def build_join_within() -> PublicCase:
    countries = load_country_parts()
    pois_gm = country_pois_10k()
    pois_sh = country_pois_10k_shapely()
    import shapely

    sh_parts = [shapely.from_wkb(g.to_wkb()) for g in countries]

    def gometry_call():
        import gometry as gm

        return gm.join(pois_gm, countries, predicate='within')

    def competitor_call():
        tree = shapely.STRtree(sh_parts)
        pairs = tree.query(pois_sh, predicate='within')
        return pairs[0], pairs[1]

    _reg('gometry.join.within/10k_pois_217_countries', gometry_call)
    _reg(
        'shapely.STRtree.query.one_shot.within/10k_pois_217_countries', competitor_call
    )
    return _case(
        gometry_call, competitor_call, _compare_join, kind='normalized_index_pairs'
    )


def build_geohash_encode() -> PublicCase:
    data = geohash_encode_inputs()

    def gometry_tokens(lon, lat, precision):
        import gometry as gm

        return list(gm.geohash_cells(lon, lat, precision=precision).token)

    def gometry_call():
        return gometry_tokens(data['lon'], data['lat'], 6)

    def competitor_call():
        import pygeohash

        return [
            pygeohash.encode(float(lat), float(lon), precision=6)
            for lon, lat in zip(data['lon'], data['lat'], strict=True)
        ]

    def precondition() -> None:
        import pygeohash

        for precision in (1, 6, 12):
            # gometry canonicalizes longitude +180 to the same meridian at -180.
            expected = [
                pygeohash.encode(
                    float(lat),
                    -180.0 if lon == 180.0 else float(lon),
                    precision=precision,
                )
                for lon, lat in zip(data['edge_lon'], data['edge_lat'], strict=True)
            ]
            if (
                gometry_tokens(data['edge_lon'], data['edge_lat'], precision)
                != expected
            ):
                raise OracleMismatch(
                    'geohash edge probe mismatch', details=str(precision)
                )

    def compare(left, right, context):
        if list(left) != list(right):
            raise OracleMismatch('geohash token list mismatch')

    _reg('gometry.geohash_encode/10k_precision6', gometry_call)
    _reg('pygeohash.encode/10k_precision6', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        compare,
        kind='exact_token_list',
        preconditions=(precondition,),
    )


def build_index_candidates() -> PublicCase:
    buildings_gm = buildings_10k_gometry()
    buildings_sh = buildings_10k_shapely()
    boxes = index_query_boxes_1k()
    import gometry as gm
    import shapely

    index = gm.SpatialIndex(buildings_gm)
    tree = shapely.STRtree(buildings_sh)

    def gometry_call():
        return index.candidates(boxes['gm']).to_pairs()

    def competitor_call():
        pairs = tree.query(boxes['sh'])
        # pairs[0]=query indices, pairs[1]=tree indices
        return pairs[0], pairs[1]

    _reg('gometry.index.candidates/1k_queries_10k_polygons', gometry_call)
    _reg('shapely.STRtree.query/1k_queries_10k_polygons', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        normalized_index_pairs,
        kind='normalized_index_pairs',
    )


def build_index_nearest() -> PublicCase:
    buildings_gm = buildings_10k_gometry()
    buildings_sh = buildings_10k_shapely()
    queries = index_nearest_queries_1k()
    import gometry as gm
    import shapely

    index = gm.SpatialIndex(buildings_gm)
    tree = shapely.STRtree(buildings_sh)

    def gometry_call():
        groups, dist = index.nearest(
            queries['gm'], k=1, return_distance=True, ties=False
        )
        q, t = groups.to_pairs()
        return q, t, dist

    def competitor_call():
        idx, dist = tree.query_nearest(
            queries['sh'],
            return_distance=True,
            all_matches=False,
            exclusive=False,
        )
        # idx[0]=query indices, idx[1]=tree indices (same layout as query)
        return idx[0], idx[1], dist

    def precondition() -> None:
        _q, _t, distances = gometry_call()
        values = np.asarray(distances, dtype=np.float64)
        if values.shape != (1_000,) or not np.all(np.isfinite(values)):
            raise OracleMismatch('nearest distance shape/finite precondition failed')
        if not np.all(values > 0.1):
            raise OracleMismatch(
                'nearest probes must be outside buildings with meaningful distances',
                details=f'min={float(values.min())}',
            )

    _reg('gometry.index.nearest/1k_queries_10k_polygons_k1', gometry_call)
    _reg(
        'shapely.STRtree.query_nearest/1k_queries_10k_polygons_k1',
        competitor_call,
    )
    return _case(
        gometry_call,
        competitor_call,
        _compare_nearest,
        kind='normalized_index_pairs+metric',
        unit='m',
        preconditions=(precondition,),
    )


def build_index_rectangle_query(*, packed: bool = False, geographic: bool = False):
    import gometry as gm
    import shapely

    data = index_rectangle_queries(packed=packed, geographic=geographic)
    index = gm.SpatialIndex(data['gm'])
    tree = shapely.STRtree(data['sh'])

    def gometry_call():
        return index.query(data['queries_gm'], predicate='intersects').to_pairs()

    def competitor_call():
        pairs = tree.query(data['queries_sh'], predicate='intersects')
        return pairs[0], pairs[1]

    def precondition():
        result = gometry_call()
        if not packed:
            if np.any(result[0] % 4 == 0):
                raise OracleMismatch('rectangle queries must reject polygon holes')
            candidates = index.candidates(data['queries_gm']).to_pairs()
            if len(candidates[0]) <= len(result[0]):
                raise OracleMismatch('rectangle queries must exercise exact refinement')

    regime = (
        'geographic_mixed' if geographic else 'packed_points' if packed else 'mixed'
    )
    suffix = f'256_rectangles_10k_{regime}'
    _reg(f'gometry.index.query.intersects/{suffix}', gometry_call)
    _reg(f'shapely.STRtree.query.intersects/{suffix}', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        normalized_index_pairs,
        kind='normalized_index_pairs',
        preconditions=(precondition,),
        useful_work={'count': 256, 'unit': 'viewport-queries'},
    )


def build_index_build() -> PublicCase:
    buildings_gm = buildings_10k_gometry()
    buildings_sh = buildings_10k_shapely()

    def gometry_call():
        import gometry as gm

        return gm.SpatialIndex(buildings_gm)

    def competitor_call():
        import shapely

        return shapely.STRtree(buildings_sh)

    _reg('gometry.index.build/10k_polygons', gometry_call)
    _reg('shapely.STRtree/10k_polygons', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_index_build,
        kind='index_build_probe',
    )


def build_from_geojson() -> PublicCase:
    text = load_country_geojson_text()

    def gometry_call():
        import gometry as gm

        return gm.from_geojson(text)

    def competitor_call():
        import shapely

        features = json.loads(text)['features']
        return (
            [shapely.geometry.shape(feature['geometry']) for feature in features],
            [feature.get('properties', {}) for feature in features],
            [feature.get('id') for feature in features],
        )

    _reg('gometry.from_geojson/217_countries_2_26mb', gometry_call)
    _reg('shapely.shape.feature_rows/217_countries_2_26mb', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        _compare_from_geojson,
        kind='rowwise_geometry_hausdorff',
    )


def build_geoparquet_viewport() -> PublicCase:
    """Read the same covering-indexed file and return exact viewport hits."""
    import geopandas as gpd

    # Both readers use Arrow's dataset engine; load it before native identity capture.
    import pyarrow.dataset  # ruff: ignore[unused-import]
    import shapely

    axis = np.arange(128) * 10
    x = 500_000 + np.tile(axis, 128)
    y = 5_000_000 + np.repeat(axis, 128)
    xmin, ymin = 500_300, 5_000_400
    bbox = (xmin, ymin, xmin + 165, ymin + 165)
    window = shapely.box(*bbox)
    # These witnesses distinguish bbox candidates from exact closed hits.
    miss = shapely.Polygon([
        (xmin - 3, ymin + 1),
        (xmin + 1, ymin - 3),
        (xmin - 3, ymin - 3),
    ])
    touch = shapely.box(xmin - 3, ymin + 3, xmin, ymin + 7)
    geoms = np.concatenate((shapely.box(x, y, x + 8, y + 8), [miss, touch]))
    ids = np.arange(len(geoms))
    hits = shapely.intersects(geoms, window)
    if not shapely.intersects(shapely.box(*miss.bounds), window) or hits[
        -2:
    ].tolist() != [False, True]:
        raise OracleMismatch(
            'viewport fixture did not distinguish bbox-only and boundary hits'
        )

    fixture = TemporaryDirectory(prefix='gometry-bench-parcels-')
    path = Path(fixture.name) / 'parcels.parquet'
    try:
        gpd.GeoDataFrame({'parcel_id': ids}, geometry=geoms, crs=32632).to_parquet(
            path,
            index=False,
            schema_version='1.1.0',
            write_covering_bbox=True,
            compression='zstd',
            row_group_size=512,
        )
        dataset_digest = sha256(path.read_bytes()).hexdigest()
    except BaseException:
        fixture.cleanup()
        raise

    def left() -> object:
        return gm.from_geoparquet(
            path, bbox=bbox, columns=['parcel_id'], use_threads=False
        )

    def right() -> object:
        candidates = gpd.read_parquet(
            path, bbox=bbox, columns=['parcel_id', 'geometry'], use_threads=False
        )
        return candidates.loc[candidates.geometry.intersects(window)]

    def compare(first, second, _context: OracleContext) -> None:
        frame = first.geometries.space
        if (
            frame.model != 'planar'
            or frame.crs is None
            or not frame.crs.same_as(32632, mode='exact')
            or second.crs is None
            or second.crs.to_epsg() != 32632
        ):
            raise OracleMismatch('GeoParquet viewport changed the projected frame')
        for row_ids, values in (
            (
                list(first.column('parcel_id')),
                shapely.from_wkb(first.geometries.to_wkb()),
            ),
            (second['parcel_id'].to_numpy(), second.geometry.to_numpy()),
        ):
            if not np.array_equal(row_ids, ids[hits]):
                raise OracleMismatch('GeoParquet viewport changed result IDs or order')
            if not np.all(
                shapely.equals_exact(values, geoms[hits], tolerance=0, normalize=True)
            ):
                raise OracleMismatch('GeoParquet viewport changed source geometry')

    _reg('gometry.from_geoparquet.viewport/16k_parcels', left)
    _reg('geopandas.read_parquet.refined_viewport/16k_parcels', right)
    case = _case(
        left,
        right,
        compare,
        kind='parquet-viewport',
        useful_work={'count': int(np.count_nonzero(hits)), 'unit': 'returned-parcels'},
    )
    case.close = fixture.cleanup
    case.fixture_metadata = {
        'source': 'one spatially ordered, WKB GeoParquet 1.1 file with covering columns',
        'sha256': dataset_digest,
        'input_rows': len(geoms),
        'row_group_size': 512,
        'query': bbox,
        'crs': 'EPSG:32632',
        'compression': 'zstd',
        'output': 'ordered complete intersecting geometries and parcel IDs',
    }
    return case


def build_chart_edge_area() -> PublicCase:
    parts_gm = load_country_parts()
    parts_sh = country_parts_shapely()
    from pyproj import Geod

    geod = Geod(ellps='WGS84')

    def gometry_call():
        return parts_gm.area

    def competitor_call():
        return polygonal_chart_areas(parts_sh, geod)

    _reg('gometry.chart_edge_area/217_countries', gometry_call)
    _reg('pyproj.chart_edge_area_reference/217_countries', competitor_call)
    return _case(
        gometry_call,
        competitor_call,
        metric_allclose,
        kind='metric_allclose',
        unit='m2_ellipsoidal',
    )


def build_chart_edge_length() -> PublicCase:
    ext_gm = country_exteriors_multilinestring()
    ext_sh = country_exteriors_shapely()
    from pyproj import Geod

    geod = Geod(ellps='WGS84')

    def gometry_call():
        return ext_gm.length

    def competitor_call():
        return country_exterior_chart_length(ext_sh.geoms, geod)

    _reg(
        'gometry.chart_edge_length/1034_exteriors_16135_vertices',
        gometry_call,
    )
    _reg(
        'pyproj.chart_edge_length_reference/1034_exteriors_16135_vertices',
        competitor_call,
    )
    return _case(
        gometry_call,
        competitor_call,
        metric_allclose,
        kind='metric_allclose',
        unit='m_ellipsoidal',
    )


_SPHERE_RADIUS_M = 6_371_000.0
# A millimetre absolute allowance protects short point distances; one part in
# 10^10 permits a few millimetres on a half-circumference. These are benchmark
# agreement budgets in metres, checked against analytic arcs, not API guarantees.
_SPHERE_DISTANCE_RTOL = 1e-10
_SPHERE_DISTANCE_ATOL_M = 1e-3


def _require_space(space: object, *geometries: object) -> None:
    if any(getattr(geometry, 'space', None) != space for geometry in geometries):
        raise OracleMismatch('benchmark input did not retain its declared Space')


def build_spherical_line_length(vertices: int) -> PublicCase:
    import spherely

    feature = next(
        feature
        for feature in load_country_features()
        if ((feature.get('properties') or {}).get('tags') or {}).get('ISO3166-1:alpha2')
        == 'BR'
    )
    geometry = feature['geometry']
    polygons = (
        geometry['coordinates']
        if geometry['type'] == 'MultiPolygon'
        else [geometry['coordinates']]
    )
    ring = np.asarray(max((polygon[0] for polygon in polygons), key=len))
    # Sample the same boundary at each resolution. Both libraries receive the
    # same stored vertices and interpret each consecutive pair as a great arc.
    stations = np.arange(len(ring))
    samples = np.linspace(0, stations[-1], vertices)
    coordinates = np.column_stack([
        np.interp(samples, stations, axis) for axis in ring.T[:2]
    ])
    space = gm.Space(crs=4326, model='spherical')
    metric = gm.Sphere(_SPHERE_RADIUS_M)
    line = gm.LineString(coordinates, space=space)
    reference = spherely.create_linestring(coordinates)

    equator = gm.LineString([(0.0, 0.0), (1.0, 0.0)], space=space)

    def left() -> object:
        return gm.length(line, metric=metric)

    def right() -> object:
        return spherely.length(reference, radius=_SPHERE_RADIUS_M)

    def compare(a: object, b: object | None, context: OracleContext) -> None:
        metric_allclose(
            a, b, context, rtol=_SPHERE_DISTANCE_RTOL, atol=_SPHERE_DISTANCE_ATOL_M
        )
        if not np.isclose(
            float(gm.length(equator, metric=metric)),
            _SPHERE_RADIUS_M * np.pi / 180.0,
            rtol=1e-10,
            atol=1e-3,
        ):
            raise OracleMismatch('equatorial line length control failed')

    def validate(value: object) -> None:
        if not np.isfinite(float(value)) or float(value) <= 0:
            raise ValueError('spherical line length must be finite and positive')

    case = _case(
        left,
        right,
        compare,
        kind='metric_allclose',
        unit='m_spherical',
        preconditions=(lambda: _require_space(space, line),),
        useful_work={'count': vertices, 'unit': 'source-vertices'},
        output_validator=validate,
    )
    case.fixture_metadata = {
        'source': 'OSM Brazil exterior sampled by source vertex position',
        'sha256': sha256(coordinates.tobytes()).hexdigest(),
        'vertices': vertices,
        'crs': 'EPSG:4326',
        'model': 'spherical',
        'sphere_radius_m': _SPHERE_RADIUS_M,
        'axes': 'XY',
    }
    return case


def build_spherical_distance(count: int = 10_000) -> PublicCase:
    """Matched point distances, including a near-antipodal pair."""
    import spherely

    source_x = np.resize(np.array([0.0, 12.0, 0.0, 179.9, 0.0]), count)
    source_y = np.resize(np.array([0.0, 35.0, 0.0, 5.0, 89.999]), count)
    target_x = np.resize(np.array([1.0, 13.0, 179.999, -179.9, 180.0]), count)
    target_y = np.resize(np.array([0.0, 35.0, 0.0, 5.0, 89.999]), count)
    space = gm.Space(crs=4326, model='spherical')
    metric = gm.Sphere(_SPHERE_RADIUS_M)
    gm_a = gm.points(source_x, source_y, space=space)
    gm_b = gm.points(target_x, target_y, space=space)
    sp_a = spherely.points(source_x, source_y)
    sp_b = spherely.points(target_x, target_y)

    def left() -> object:
        return gm.distance(gm_a, gm_b, metric=metric)

    def right() -> object:
        return spherely.distance(sp_a, sp_b, radius=_SPHERE_RADIUS_M)

    def compare(a: object, b: object | None, context: OracleContext) -> None:
        metric_allclose(
            a, b, context, rtol=_SPHERE_DISTANCE_RTOL, atol=_SPHERE_DISTANCE_ATOL_M
        )
        expected = _SPHERE_RADIUS_M * np.pi / 180.0
        values = np.asarray(a, dtype=np.float64)
        if (
            values.shape != (count,)
            or not np.all(np.isfinite(values))
            or not np.isclose(values[0], expected, rtol=1e-10, atol=1e-3)
        ):
            raise OracleMismatch('spherical equatorial distance control failed')
        controls = {
            2: _SPHERE_RADIUS_M * np.deg2rad(179.999),
            3: 2
            * _SPHERE_RADIUS_M
            * np.arcsin(np.cos(np.deg2rad(5.0)) * np.sin(np.deg2rad(0.1))),
            4: _SPHERE_RADIUS_M * np.deg2rad(0.002),
        }
        for index, expected_distance in controls.items():
            if index < count and not np.isclose(
                values[index],
                expected_distance,
                rtol=_SPHERE_DISTANCE_RTOL,
                atol=_SPHERE_DISTANCE_ATOL_M,
            ):
                raise OracleMismatch(
                    'spherical antipodal, seam or polar distance control failed'
                )

    def validate(value: object) -> None:
        values = np.asarray(value, dtype=np.float64)
        if values.shape != (count,) or not np.all(np.isfinite(values)):
            raise ValueError(
                'spherical distance output has incorrect rows or nonfinite values'
            )

    case = _case(
        left,
        right,
        compare,
        kind='metric_allclose',
        unit='m_spherical',
        preconditions=(lambda: _require_space(space, gm_a, gm_b),),
        useful_work={'count': count, 'unit': 'point-pairs'},
        output_validator=validate,
    )
    case.fixture_metadata = {
        'source': 'equatorial, midlatitude, near-antipodal, seam and polar point pairs',
        'sha256': sha256(
            b''.join(a.tobytes() for a in (source_x, source_y, target_x, target_y))
        ).hexdigest(),
        'rows': count,
        'crs': 'EPSG:4326',
        'model': 'spherical',
        'sphere_radius_m': _SPHERE_RADIUS_M,
        'axes': 'XY',
    }
    return case


def build_spherical_contains(*, load: bool = False, count: int = 12_000) -> PublicCase:
    """Compare repeated queries or fresh WKB admission plus preparation."""
    import shapely
    import spherely

    polygon_wkb = shapely.to_wkb(
        shapely.Polygon([(-4, -3), (4, -3), (4, 3), (-4, 3), (-4, -3)])
    )
    xs = np.resize(np.array([0.0, 1.0, 12.0, -12.0]), count)
    ys = np.resize(np.array([0.0, 1.0, 0.0, 0.0]), count)
    space = gm.Space(crs=4326, model='spherical')
    gm_points = gm.points(xs, ys, space=space)
    sp_points = spherely.points(xs, ys)
    gm_polygon = gm.from_wkb(polygon_wkb, space=space, convention='smaller')
    sp_polygon = spherely.from_wkb(polygon_wkb, planar=False, oriented=False)
    spherely.prepare(sp_polygon)

    def left() -> object:
        polygon = (
            gm.from_wkb(polygon_wkb, space=space, convention='smaller')
            if load
            else gm_polygon
        )
        return gm.contains(polygon, gm_points)

    def right() -> object:
        if load:
            polygon = spherely.from_wkb(polygon_wkb, planar=False, oriented=False)
            spherely.prepare(polygon)
        else:
            polygon = sp_polygon
        return spherely.contains(polygon, sp_points)

    def compare(a: object, b: object | None, context: OracleContext) -> None:
        exact_mask(a, b, context)
        expected = np.resize(np.array([True, True, False, False]), count)
        if not np.array_equal(np.asarray(a), expected):
            raise OracleMismatch('spherical interior/exterior control failed')

    def validate(value: object) -> None:
        result = np.asarray(value)
        if result.shape != (len(xs),) or result.dtype != np.bool_:
            raise ValueError('spherical predicate output has incorrect rows or dtype')

    def precondition() -> None:
        _require_space(space, gm_polygon, gm_points)
        if not spherely.is_prepared(sp_polygon):
            raise OracleMismatch('spherical model or comparator preparation is missing')
        # Check boundary policy once, outside the timing sample.
        boundary = gm.points([-4.0], [-3.0], space=space)
        reference_boundary = spherely.points(np.array([-4.0]), np.array([-3.0]))
        if bool(gm.contains(gm_polygon, boundary)[0]) or bool(
            spherely.contains(sp_polygon, reference_boundary)[0]
        ):
            raise OracleMismatch('contains includes the polygon vertex')

    case = _case(
        left,
        right,
        compare,
        kind='exact_mask',
        preconditions=(precondition,),
        useful_work={'count': len(xs), 'unit': 'predicate-results'},
        output_validator=validate,
    )
    case.fixture_metadata = {
        'source': 'small WKB polygon and deterministic interior/exterior probes',
        'sha256': sha256(polygon_wkb + xs.tobytes() + ys.tobytes()).hexdigest(),
        'rows': len(xs),
        'crs': 'EPSG:4326',
        'model': 'spherical',
        'edges': 'great-circle',
        'interior': 'smaller',
        'axes': 'XY',
        'preparation': 'fresh WKB and in-place preparation'
        if load
        else 'prepared reuse',
    }
    return case


def build_spherical_country_area() -> PublicCase:
    """Compare one real spherical region under the same measuring sphere."""
    import shapely
    import spherely

    feature = next(
        feature
        for feature in load_country_features()
        if ((feature.get('properties') or {}).get('tags') or {}).get('ISO3166-1:alpha2')
        == 'BR'
    )
    payload = shapely.to_wkb(shapely.from_geojson(json.dumps(feature['geometry'])))
    space = gm.Space(crs=4326, model='spherical')
    polygon = gm.from_wkb(payload, space=space, convention='smaller')
    comparator = spherely.from_wkb(payload, planar=False, oriented=False)
    metric = gm.Sphere(_SPHERE_RADIUS_M)
    # An octant is bounded by three orthogonal great-circle arcs and has
    # exactly pi*R^2/2 area, independently of the country comparator.
    octant_wkb = shapely.to_wkb(shapely.Polygon([(0, 0), (90, 0), (0, 90), (0, 0)]))
    octant = gm.from_wkb(octant_wkb, space=space, convention='smaller')
    reference_octant = spherely.from_wkb(octant_wkb, planar=False, oriented=False)

    def left() -> object:
        return gm.area(polygon, metric=metric)

    def right() -> object:
        return spherely.area(comparator, radius=_SPHERE_RADIUS_M)

    def compare(a: object, b: object | None, context: OracleContext) -> None:
        # One part per billion of country area, plus one square metre near
        # zero, is an agreement budget for independent spherical summations.
        metric_allclose(a, b, context, rtol=1e-9, atol=1.0)
        if not np.isfinite(float(a)) or float(a) <= 0:
            raise OracleMismatch('Brazil spherical area must be finite and positive')

    def validate(value: object) -> None:
        if not np.isfinite(float(value)) or float(value) <= 0:
            raise ValueError('Brazil spherical area must be finite and positive')

    def precondition() -> None:
        _require_space(space, polygon, octant)
        expected = np.pi * _SPHERE_RADIUS_M**2 / 2
        for value in (
            gm.area(octant, metric=metric),
            spherely.area(reference_octant, radius=_SPHERE_RADIUS_M),
        ):
            if not np.isclose(float(value), expected, rtol=1e-9, atol=1.0):
                raise OracleMismatch('spherical octant area control failed')

    case = _case(
        left,
        right,
        compare,
        kind='metric_allclose',
        unit='m2_spherical',
        preconditions=(precondition,),
        useful_work={'count': 1, 'unit': 'country-area'},
        output_validator=validate,
    )
    case.fixture_metadata = {
        'source': 'osm_countries_0_1.geojson / ISO3166-1:alpha2=BR',
        'sha256': sha256(payload).hexdigest(),
        'rows': 1,
        'crs': 'EPSG:4326',
        'model': 'spherical',
        'edges': 'great-circle',
        'interior': 'smaller',
        'sphere_radius_m': _SPHERE_RADIUS_M,
        'axes': 'XY',
    }
    return case


def build_spherical_country_contains(
    *, load: bool = False, count: int = 10_000
) -> PublicCase:
    """Classify country-derived POIs against a multipart country with a hole."""
    import shapely
    import spherely

    feature = next(
        item
        for item in load_country_features()
        if ((item.get('properties') or {}).get('tags') or {}).get('ISO3166-1:alpha2')
        == 'ZA'
    )
    source = shapely.from_geojson(json.dumps(feature['geometry']))
    parts = shapely.get_parts(source)
    if len(parts) != 2 or sum(len(part.interiors) for part in parts) == 0:
        raise ValueError(
            'South Africa fixture must retain its island and interior hole'
        )
    component_points = shapely.point_on_surface(parts)
    original_pois = country_pois_10k()
    sample = np.linspace(0, len(original_pois) - 1, count - 4, dtype=np.intp)
    xs = np.concatenate((
        np.asarray(shapely.get_x(component_points), dtype=np.float64),
        np.array([27.5, -0.1278]),
        np.asarray(original_pois.coords.x, dtype=np.float64)[sample],
    ))
    ys = np.concatenate((
        np.asarray(shapely.get_y(component_points), dtype=np.float64),
        np.array([-29.31, 51.5074]),
        np.asarray(original_pois.coords.y, dtype=np.float64)[sample],
    ))
    payload = shapely.to_wkb(source)
    space = gm.Space(crs=4326, model='spherical')
    polygon = gm.from_wkb(payload, space=space, convention='smaller')
    points = gm.points(xs, ys, space=space)
    reference = spherely.from_wkb(payload, planar=False, oriented=False)
    reference_points = spherely.points(xs, ys)
    spherely.prepare(reference)

    def left() -> object:
        region = (
            gm.from_wkb(payload, space=space, convention='smaller') if load else polygon
        )
        return gm.contains(region, points)

    def right() -> object:
        if load:
            region = spherely.from_wkb(payload, planar=False, oriented=False)
            spherely.prepare(region)
        else:
            region = reference
        return spherely.contains(region, reference_points)

    def compare(a: object, b: object | None, context: OracleContext) -> None:
        exact_mask(a, b, context)
        result = np.asarray(a)
        if result.shape != (count,) or not np.array_equal(
            result[:4], [True, True, False, False]
        ):
            raise OracleMismatch('country component, hole or exterior control failed')
        if not np.any(result[4:]) or np.all(result[4:]):
            raise OracleMismatch('country-derived probes must contain hits and misses')

    def precondition() -> None:
        _require_space(space, polygon, points)
        if len(points) != count or np.any(points.is_missing):
            raise OracleMismatch(
                'country query input changed its row domain or missingness'
            )
        if not spherely.is_prepared(reference):
            raise OracleMismatch('country comparator preparation is missing')

    def validate(value: object) -> None:
        result = np.asarray(value)
        if result.shape != (count,) or result.dtype != np.bool_:
            raise ValueError('country queries must return one boolean per source row')

    case = _case(
        left,
        right,
        compare,
        kind='exact_mask',
        preconditions=(precondition,),
        useful_work={'count': count, 'unit': 'predicate-results'},
        output_validator=validate,
    )
    case.fixture_metadata = {
        'source': 'osm_countries_0_1.geojson / ISO3166-1:alpha2=ZA and country POIs',
        'sha256': sha256(payload + xs.tobytes() + ys.tobytes()).hexdigest(),
        'rows': count,
        'components': len(parts),
        'holes': sum(len(part.interiors) for part in parts),
        'vertices': int(shapely.get_num_coordinates(source)),
        'crs': 'EPSG:4326',
        'model': 'spherical',
        'edges': 'great-circle',
        'interior': 'smaller',
        'axes': 'XY',
        'preparation': 'fresh WKB and in-place preparation'
        if load
        else 'prepared reuse',
    }
    return case


def build_spherical_intersection_wkb() -> PublicCase:
    """Consume spherical overlays as WKB and compare their selected support."""
    import shapely
    import spherely

    # Rigid rotations preserve the analytic intersection but change how its
    # great circles meet the coordinate axes. Include distinct ordinary and
    # oblique rows rather than time repeated copies of one pair.
    def direction(coordinate: tuple[float, ...]) -> np.ndarray:
        longitude, latitude = map(math.radians, coordinate[:2])
        return np.array([
            math.cos(latitude) * math.cos(longitude),
            math.cos(latitude) * math.sin(longitude),
            math.sin(latitude),
        ])

    def lon_lat(rays: np.ndarray) -> np.ndarray:
        x, y, z = rays.T
        return np.degrees(
            np.column_stack((np.arctan2(y, x), np.arctan2(z, np.hypot(x, y))))
        )

    rotations = []
    left_input, right_input = [], []
    for roll, yaw in ((0.0, 0.0), (0.0, 0.31), (0.17, 0.0), (0.53, 0.0)):
        cr, sr = math.cos(roll), math.sin(roll)
        cy, sy = math.cos(yaw), math.sin(yaw)
        rotation = np.array([
            [cy, -sy * cr, sy * sr],
            [sy, cy * cr, -cy * sr],
            [0.0, sr, cr],
        ])
        rotations.append(rotation)
        for polygon, payloads in (
            (shapely.box(-4, -3, 2, 3), left_input),
            (shapely.box(-1, -2, 4, 2), right_input),
        ):
            rays = np.stack([direction(point) for point in polygon.exterior.coords])
            payloads.append(shapely.to_wkb(shapely.Polygon(lon_lat(rays @ rotation.T))))
    row_count = len(rotations)
    # Reuse the rotated probes outside both timing arms.
    probes = []
    for x, expected in ((0.0, True), (-3.0, False), (3.0, False)):
        locations = lon_lat(np.stack([direction((x, 0.0)) @ r.T for r in rotations]))
        probes.append((spherely.points(locations[:, 0], locations[:, 1]), expected))
    space = gm.Space(crs=4326, model='spherical')
    gm_left = gm.from_wkb(left_input, space=space, convention='smaller')
    gm_right = gm.from_wkb(right_input, space=space, convention='smaller')
    sp_left = spherely.from_wkb(left_input, planar=False, oriented=False)
    sp_right = spherely.from_wkb(right_input, planar=False, oriented=False)

    def left() -> object:
        return gm.intersection(gm_left, gm_right).to_wkb()

    def right() -> object:
        return spherely.to_wkb(spherely.intersection(sp_left, sp_right))

    def compare(a: object, b: object | None, context: OracleContext) -> None:
        if b is None or len(a) != row_count or len(b) != row_count:
            raise OracleMismatch('spherical overlay row count mismatch')
        # On the right input's latitude-2 great circle, the intersections
        # with longitude 2 have latitude atan(tan(2°) cos(.5°)/cos(2.5°)).
        # This binary64 value is independently rounded from that expression.
        phi = 2.0018276563922823
        corners = [(-1.0, -2.0), (2.0, -phi), (2.0, phi), (-1.0, 2.0)]
        angular_tolerance = math.radians(1e-12)

        def angle(first: np.ndarray, second: np.ndarray) -> float:
            return math.atan2(
                float(np.linalg.norm(np.cross(first, second))), float(first @ second)
            )

        corner_rays = [direction(corner) for corner in corners]

        def follows_boundary(
            coordinates: object, rotation: np.ndarray, *, reverse: bool
        ) -> bool:
            coordinates = list(coordinates)
            if any(
                len(coordinate) != 2
                or not all(math.isfinite(value) for value in coordinate)
                for coordinate in coordinates
            ):
                return False
            points = [direction(coordinate) @ rotation for coordinate in coordinates]
            if len(points) < 5 or angle(points[0], points[-1]) > angular_tolerance:
                return False
            points.pop()
            for start, point in enumerate(points):
                if angle(point, corner_rays[0]) > angular_tolerance:
                    continue
                ordered = points[start:] + points[:start] + [point]
                indices = [0, 3, 2, 1, 0] if reverse else [0, 1, 2, 3, 0]
                edge = 0
                previous = 0.0
                for position, current in enumerate(ordered[1:], start=1):
                    first, last = (
                        corner_rays[indices[edge]],
                        corner_rays[indices[edge + 1]],
                    )
                    length = angle(first, last)
                    along = angle(first, current)
                    remaining = angle(current, last)
                    # Both minor-arc membership and monotone traversal are
                    # required; visiting the right vertices alone is insufficient.
                    normal = np.cross(first, last)
                    cross_track = abs(float(current @ normal)) / float(
                        np.linalg.norm(normal)
                    )
                    if (
                        cross_track > angular_tolerance
                        or along + remaining > length + angular_tolerance
                        or along + angular_tolerance < previous
                    ):
                        break
                    if remaining <= angular_tolerance:
                        edge += 1
                        previous = 0.0
                        if edge == 4:
                            return position == len(ordered) - 1
                    else:
                        previous = along
            return False

        for label, values in (('gometry', a), ('spherely', b)):
            for row, (geometry, rotation) in enumerate(
                zip(shapely.from_wkb(values), rotations, strict=True)
            ):
                if (
                    geometry is None
                    or geometry.geom_type != 'Polygon'
                    or geometry.is_empty
                    or len(geometry.interiors) != 0
                    or not (
                        follows_boundary(
                            geometry.exterior.coords, rotation, reverse=False
                        )
                        or follows_boundary(
                            geometry.exterior.coords, rotation, reverse=True
                        )
                    )
                ):
                    raise OracleMismatch(
                        f'{label} spherical overlay row {row} does not follow the analytic boundary'
                    )
        ga = spherely.from_wkb(a, planar=False, oriented=False)
        sb = spherely.from_wkb(b, planar=False, oriented=False)
        for output in (ga, sb):
            if not np.all(np.asarray(spherely.get_dimension(output)) == 2):
                raise OracleMismatch('spherical overlay did not retain areal support')
            for probe, expected in probes:
                if not np.all(np.asarray(spherely.contains(output, probe)) == expected):
                    raise OracleMismatch(
                        'spherical overlay inside/outside control failed'
                    )

    def validate(value: object) -> None:
        if len(value) != row_count or any(item is None for item in value):
            raise ValueError('spherical overlay output has missing or incorrect rows')

    case = _case(
        left,
        right,
        compare,
        kind='spherical-support',
        preconditions=(lambda: _require_space(space, gm_left, gm_right),),
        useful_work={'count': row_count, 'unit': 'serialized-overlays'},
        output_validator=validate,
    )
    case.fixture_metadata = {
        'source': 'distinct overlapping great-circle polygons, aligned and oblique',
        'sha256': sha256(b''.join(left_input + right_input)).hexdigest(),
        'rows': row_count,
        'crs': 'EPSG:4326',
        'model': 'spherical',
        'edges': 'great-circle',
        'interior': 'smaller',
        'axes': 'XY',
    }
    return case


def build_vertex_transform_roads() -> PublicCase:
    """Compare vertex-only reprojection with GeoPandas' vertex operation."""
    import geopandas as gpd
    import shapely

    source = roads_10k_gometry()
    reference = gpd.GeoSeries(roads_10k_shapely(), crs=32634)
    target = gm.Space(crs=4326, model='planar')

    def left() -> object:
        return source.to_space_vertices(target)

    def right() -> object:
        return reference.to_crs(4326)

    def coordinates(value: object) -> np.ndarray:
        if isinstance(value, gm.GeometryArray):
            geometry = shapely.from_wkb(value.to_wkb())
        else:
            geometry = value.array
        return np.asarray(shapely.get_coordinates(geometry), dtype=np.float64)

    def compare(a: object, b: object | None, context: OracleContext) -> None:
        if b is None or len(a) != 10_000 or len(b) != 10_000:
            raise OracleMismatch('vertex transform row count mismatch')
        exact_coordinates(coordinates(a), coordinates(b), context)

    def validate(value: object) -> None:
        if len(value) != 10_000 or coordinates(value).shape != (100_000, 2):
            raise ValueError('vertex transform changed row or coordinate count')

    case = _case(
        left,
        right,
        compare,
        kind='exact_coordinates',
        unit='deg',
        useful_work={'count': 100_000, 'unit': 'transformed-vertices'},
        output_validator=validate,
    )
    case.fixture_metadata = {
        'source': '_bench_public_fixtures.roads_10k_shapely',
        'sha256': sha256(b''.join(shapely.to_wkb(reference.array))).hexdigest(),
        'rows': 10_000,
        'vertices': 100_000,
        'source_crs': 'EPSG:32634',
        'target_crs': 'EPSG:4326',
        'model': 'planar',
        'operation': 'vertices-only',
    }
    return case


def build_columnar_gather_workflow() -> PublicCase:
    """Import, gather nullable rows, transform vertices, measure and export."""
    import geopandas as gpd
    import shapely

    source = arrow_mixed_100k()
    indices = np.array([99_999, 0, 9, 9, 50_000, 77_777, 25_001], dtype=np.int64)
    target = gm.Space(crs=3857, model='planar')
    digest = sha256()
    for payload in shapely.to_wkb(gpd.GeoSeries.from_arrow(source).array):
        digest.update(b'\0' if payload is None else b'\1' + payload)

    def left() -> object:
        values = gm.from_arrow(source)[indices].to_space_vertices(target)
        return gm.area(values, metric='cartesian'), values.to_wkb()

    def right() -> object:
        values = gpd.GeoSeries.from_arrow(source).iloc[indices].to_crs(3857)
        return np.asarray(values.area), shapely.to_wkb(values.array)

    def compare(a: object, b: object | None, context: OracleContext) -> None:
        if b is None:
            raise OracleMismatch('columnar workflow has no comparator result')
        area_a, payload_a = a
        area_b, payload_b = b
        metric_allclose(area_a, area_b, context, rtol=1e-9, atol=1e-3)
        left_shapes = shapely.from_wkb(payload_a)
        right_shapes = shapely.from_wkb(payload_b)
        if not np.array_equal(
            shapely.is_missing(left_shapes), shapely.is_missing(right_shapes)
        ):
            raise OracleMismatch('columnar gather changed missing rows')
        valid = ~shapely.is_missing(left_shapes)
        if not np.all(
            shapely.equals_exact(
                left_shapes[valid], right_shapes[valid], tolerance=1e-7
            )
        ):
            raise OracleMismatch('columnar transformed output differs')

    def validate(value: object) -> None:
        area_values, payloads = value
        if len(area_values) != len(indices) or len(payloads) != len(indices):
            raise ValueError('columnar workflow changed the gather row count')

    case = _case(
        left,
        right,
        compare,
        kind='columnar-workflow',
        unit='m2',
        useful_work={'count': len(indices), 'unit': 'exported-rows'},
        output_validator=validate,
    )
    case.fixture_metadata = {
        'source': '_bench_public_fixtures.arrow_mixed_100k',
        'sha256': digest.hexdigest(),
        'input_rows': 100_000,
        'selection': indices.tolist(),
        'source_crs': 'EPSG:32634',
        'target_crs': 'EPSG:3857',
        'model': 'planar',
        'missing_fraction': 0.1,
        'operation': 'vertices-only',
    }
    return case


def build_viewport_refine_workflow(tolerance: float = 10.0) -> PublicCase:
    """Select chart roads, refine their images, clip and consume WKB."""
    import geopandas as gpd
    import pyproj
    import shapely

    row = np.arange(256)
    x0 = 8.1 + (row % 8) * 0.5
    y0 = 44.0 + (row % 12) * 0.4
    source_shapes = np.asarray(
        [
            shapely.LineString([
                (x, y),
                (x + 1.2, y + 0.8),
            ])
            for x, y in zip(x0, y0, strict=True)
        ],
        dtype=object,
    )
    payloads = shapely.to_wkb(source_shapes)
    source_space = gm.Space(crs=4326, model='chart')
    target_space = gm.Space(crs=3857, model='planar')
    source = gm.from_wkb(payloads, space=source_space)
    source_window = gm.box(9.0, 45.0, 11.0, 49.0, space=source_space)
    reference_window = shapely.box(9.0, 45.0, 11.0, 49.0)
    transformer = pyproj.Transformer.from_crs(4326, 3857, always_xy=True)
    minx, miny = transformer.transform(9.0, 45.0)
    maxx, maxy = transformer.transform(11.0, 49.0)
    target_window = gm.box(minx, miny, maxx, maxy, space=target_space)
    reference_target = shapely.box(minx, miny, maxx, maxy)

    # Web Mercator x is affine in longitude. Its y second derivative per
    # degree is R*(pi/180)^2*sec(latitude)*tan(latitude). Every chart
    # segment's latitude lies within [-49.2, 49.2] degrees, so M*h^2/8
    # bounds deviation from its target chord for a source step h.
    latitude_limit = np.deg2rad(49.2)
    mercator_radius = 6_378_137.0
    curvature_bound = (
        mercator_radius
        * (np.pi / 180.0) ** 2
        * np.tan(latitude_limit)
        / np.cos(latitude_limit)
    )
    segment_step = 0.9 * np.sqrt(8.0 * tolerance / curvature_bound)
    # Convert a distance-to-curve bound into a vertical error and then bound
    # the horizontal-cut endpoint shift. All source segments rise monotonically.
    slope_min = (0.8 / 1.2) / np.cos(np.deg2rad(44.0))
    slope_max = (0.8 / 1.2) / np.cos(latitude_limit)
    clip_factor = np.hypot(1.0, slope_max) * np.hypot(1.0, 1.0 / slope_min)

    # Independent monotone line/window interval arithmetic establishes each
    # selected logical row without using either implementation's predicate.
    start = np.maximum.reduce((np.zeros(256), (9.0 - x0) / 1.2, (45.0 - y0) / 0.8))
    end = np.minimum.reduce((np.ones(256), (11.0 - x0) / 1.2, (49.0 - y0) / 0.8))
    expected_rows = np.flatnonzero(start < end)
    parameter = (start[expected_rows] + end[expected_rows]) * 0.5
    witness_x = x0[expected_rows] + 1.2 * parameter
    witness_y = y0[expected_rows] + 0.8 * parameter
    witness_points = shapely.points(
        mercator_radius * np.deg2rad(witness_x),
        mercator_radius * np.arcsinh(np.tan(np.deg2rad(witness_y))),
    )
    if np.any(
        shapely.distance(witness_points, reference_target.boundary) <= tolerance + 1e-4
    ):
        raise ValueError('viewport midpoint controls require interior clipping margin')

    def left() -> object:
        rows = np.flatnonzero(np.asarray(gm.intersects(source, source_window)))
        selected = source[rows]
        transformed = selected.to_space(target_space, tolerance=tolerance)
        return rows, gm.intersection(transformed, target_window).to_wkb()

    def right() -> object:
        rows = np.flatnonzero(shapely.intersects(source_shapes, reference_window))
        selected = source_shapes[rows]
        refined = shapely.segmentize(selected, max_segment_length=segment_step)
        transformed = gpd.GeoSeries(refined, crs=4326).to_crs(3857)
        return rows, shapely.to_wkb(
            shapely.intersection(transformed.array, reference_target)
        )

    def compare(a: object, b: object | None, context: OracleContext) -> None:
        if b is None:
            raise OracleMismatch('viewport comparator output is missing')
        rows_a, payload_a = a
        rows_b, payload_b = b
        if not np.array_equal(rows_a, expected_rows) or not np.array_equal(
            rows_b, expected_rows
        ):
            raise OracleMismatch(
                'viewport source selection changed logical row identities'
            )
        a_shapes = shapely.from_wkb(payload_a)
        b_shapes = shapely.from_wkb(payload_b)
        slack = 1e-4  # metres for binary64 projection and distance evaluation
        for shapes in (a_shapes, b_shapes):
            if (
                np.any(shapely.is_missing(shapes))
                or np.any(shapely.is_empty(shapes))
                or not np.all(shapely.get_dimensions(shapes) == 1)
            ):
                raise OracleMismatch(
                    'viewport output changed line support or missingness'
                )
            if np.any(shapely.distance(shapes, witness_points) > tolerance + slack):
                raise OracleMismatch(
                    'viewport output exceeds its independent midpoint budget'
                )
        separation = shapely.hausdorff_distance(a_shapes, b_shapes, densify=0.25)
        if np.any(~np.isfinite(separation)) or np.any(
            separation > 2 * clip_factor * tolerance + slack
        ):
            raise OracleMismatch(
                'viewport output exceeds the combined target-space error budget'
            )

    def validate(value: object) -> None:
        rows, output = value
        if not np.array_equal(rows, expected_rows) or len(output) != len(expected_rows):
            raise ValueError(
                'viewport must retain the independently selected row identities'
            )

    case = _case(
        left,
        right,
        compare,
        kind='linework',
        unit='m',
        useful_work={'count': len(source_shapes), 'unit': 'source-roads'},
        output_validator=validate,
    )
    case.fixture_metadata = {
        'source': 'deterministic chart road segments in a local geographic viewport',
        'sha256': sha256(b''.join(payloads)).hexdigest(),
        'rows': len(source_shapes),
        'source_crs': 'EPSG:4326',
        'source_model': 'chart',
        'target_crs': 'EPSG:3857',
        'target_model': 'planar',
        'refinement': {
            'target_error_m_per_arm': tolerance,
            'baseline_step_degrees': float(segment_step),
            'max_abs_latitude_degrees': 49.2,
            'mercator_second_derivative_bound_m_per_degree2': float(curvature_bound),
            'clip_amplification_bound': float(clip_factor),
            'pairwise_clipped_budget_m': float(2 * clip_factor * tolerance),
        },
        'axes': 'XY',
        'output': 'clipped WKB',
    }
    return case


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------

BUILDERS: dict[str, Callable[[], PublicCase]] = {
    'gometry.space.spherical.contains/prepared_12k_points': build_spherical_contains,
    'gometry.space.spherical.load_contains/12k_points': lambda: (
        build_spherical_contains(load=True)
    ),
    'gometry.space.spherical.intersection_wkb/4_distinct_pairs': build_spherical_intersection_wkb,
    'gometry.space.spherical.distance/10k_pairs': build_spherical_distance,
    'gometry.space.spherical.area/osm_brazil': build_spherical_country_area,
    'gometry.space.spherical.contains/osm_south_africa_10k': build_spherical_country_contains,
    'gometry.space.spherical.load_contains/osm_south_africa_10k': lambda: (
        build_spherical_country_contains(load=True)
    ),
    'gometry.to_space_vertices/10k_roads_100k_vertices': build_vertex_transform_roads,
    'gometry.space.columnar/gather_transform_area_wkb': build_columnar_gather_workflow,
    'gometry.space.viewport/refine_clip_export_256_roads': build_viewport_refine_workflow,
    'gometry.from_wkb.batch/10k_mixed_ewkb': build_from_wkb,
    'gometry.from_arrow/100k_mixed_10pct_missing': build_from_arrow,
    'gometry.to_wkb.batch/10k_mixed_ewkb': build_to_wkb,
    'gometry.coords.matrix_and_index/100k_vertices': build_coords_matrix_and_index,
    'gometry.points/10k_numpy_xy': build_points,
    'gometry.from_wkt.batch/10k_realistic_mixed_wkt': build_from_wkt,
    'gometry.contains/coordinate_100k_probes_1316_vertex_polygon': build_coordinate_contains,
    'gometry.intersects/12k_irregular_polygon_point_array': build_intersects_polygon_points,
    'gometry.dwithin/pairwise_10k_50pct_matches': build_dwithin,
    'gometry.area/10k_projected_buildings': build_area,
    'gometry.bounds/10k_projected_buildings': build_bounds,
    'gometry.length/10k_roads_100k_vertices': build_length,
    'gometry.simplify.dp/10k_roads_100k_vertices': build_simplify,
    'gometry.buffer/10k_projected_points': build_buffer,
    'gometry.intersection/pairwise_1k_irregular_polygons': build_intersection,
    'gometry.intersects/pairwise_1k_irregular_polygons': build_intersects_pairs,
    'gometry.union_all/1024_service_areas': build_union_all,
    'gometry.coverage_union_all/10k_edge_matched_parcels': build_coverage_union,
    'gometry.dissolve.fixed_grid/512_parcels_32_districts': build_fixed_grid_dissolve,
    'gometry.is_valid/10k_mixed_polygons_20pct_invalid': build_is_valid,
    'gometry.repair.linework/1k_invalid_polygons': build_repair,
    'gometry.intersection/10k_realistic_linework_categories': build_intersection_with_box,
    'gometry.point_on_surface/10k_concave_holed_buildings': build_point_on_surface,
    'gometry.to_space.masked/200k_points_10pct_missing': build_to_space,
    'gometry.crs_transform/10k_epsg4326_to3857': build_crs_transform,
    'gometry.distance.geodesic/10k_wgs84_pairs': build_distance_geodesic,
    'gometry.destination.geodesic/10k_wgs84': build_destination,
    'gometry.h3_cover.center/BR_res5_32260_cells': build_h3_cover,
    'gometry.h3_compact/32260_to_1732_cells': build_h3_compact,
    'gometry.tile_cover.bbox/BR_z10_15340_tiles': build_tile_cover,
    'gometry.index.join.within/10k_pois_217_countries': build_index_join,
    'gometry.join.within/10k_pois_217_countries': build_join_within,
    'gometry.geohash_encode/10k_precision6': build_geohash_encode,
    'gometry.index.candidates/1k_queries_10k_polygons': build_index_candidates,
    'gometry.index.nearest/1k_queries_10k_polygons_k1': build_index_nearest,
    'gometry.index.query.intersects/256_rectangles_10k_packed_points': lambda: (
        build_index_rectangle_query(packed=True)
    ),
    'gometry.index.query.intersects/256_rectangles_10k_mixed': build_index_rectangle_query,
    'gometry.index.query.intersects/256_rectangles_10k_geographic_mixed': lambda: (
        build_index_rectangle_query(geographic=True)
    ),
    'gometry.index.build/10k_polygons': build_index_build,
    'gometry.from_geojson/217_countries_2_26mb': build_from_geojson,
    'gometry.from_geoparquet.viewport/16k_parcels': build_geoparquet_viewport,
    'gometry.chart_edge_area/217_countries': build_chart_edge_area,
    'gometry.chart_edge_length/1034_exteriors_16135_vertices': build_chart_edge_length,
}


def ensure_registered() -> None:
    """Idempotently register all public builders into PUBLIC_CASE_BUILDERS."""
    register_public_builders(BUILDERS)  # type: ignore[arg-type]


ensure_registered()
