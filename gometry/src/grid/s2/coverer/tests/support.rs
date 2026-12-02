//! Independent Chart relations and authored physical witnesses for S2 tests.

use super::*;
use crate::geometry::same_topological_coordinate;
use crate::grid::s2::cell::LatLngRect;
use crate::grid::s2::projection::lonlat_to_closed_owner_point;

/// Complete-source Chart relation; no grid candidate certifier is consulted.
pub(super) struct RelateCoverContext {
    plan: PreparedPlan,
    cache: FrameDependentCaches,
    covered_points: std::cell::RefCell<std::collections::HashSet<(u64, u64)>>,
}

impl RelateCoverContext {
    pub(super) fn new(source: &Shape) -> Self {
        Self {
            plan: PreparedPlan::new(source.clone()),
            cache: FrameDependentCaches::default(),
            covered_points: std::cell::RefCell::default(),
        }
    }

    fn relate(&self, shape: Shape) -> crate::geometry::De9im {
        let target = PreparedPlan::new(shape);
        let cache = FrameDependentCaches::default();
        crate::predicates::engine::PreparedTopologyPair::try_for_domain(
            &self.plan,
            &self.cache,
            &target,
            &cache,
            TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
        )
        .expect("Chart pair admits the source and target")
        .relate()
        .expect("Chart relation is defined")
    }
}

pub(super) fn has(cells: &[CellId], cell: CellId) -> bool {
    cells.binary_search(&cell).is_ok()
}

/// Relation to the enclosing rectangle, not to the S2 cell itself.
pub(super) fn classify_relate(ctx: &RelateCoverContext, id: CellId) -> CellClass {
    let cell = Cell::from_id(id);
    let rect = cell.rect_bound(&cell.vertices_lonlat());
    classify_chart_rect(ctx, rect)
}

/// Classify the proxy itself, including both spellings of a closed seam.
pub(super) fn classify_chart_rect(ctx: &RelateCoverContext, rect: LatLngRect) -> CellClass {
    let mut intersects = false;
    let mut covers = true;
    let ((lo0, hi0), second) = rect.lng_windows();
    for (lo, hi) in std::iter::once((lo0, hi0)).chain(second) {
        if same_topological_coordinate(lo, hi) {
            let edge = Shape::LineString(
                LineSeq::segment(
                    Point::new_raw_xy(lo, rect.lat_lo),
                    Point::new_raw_xy(lo, rect.lat_hi),
                )
                .expect("closed seam window is a line"),
            );
            let relation = ctx.relate(edge);
            intersects |= relation.is_intersects();
            covers &= relation.is_covers();
            continue;
        }
        // Each slab is narrower than a half turn, so the Chart target has
        // an unambiguous bounded side even at the seam and the poles.
        for (west, east) in [
            (-180.0_f64, -90.0_f64),
            (-90.0, 0.0),
            (0.0, 90.0),
            (90.0, 180.0),
        ] {
            let west = west.max(lo);
            let east = east.min(hi);
            if west >= east {
                continue;
            }
            let target = crate::geometry::geographic_bounds_chart(
                crate::geometry::Bounds::new_raw(west, rect.lat_lo, east, rect.lat_hi),
                crate::geographic::GeographicFrame::crs84(),
            )
            .expect("positive-width Chart window has a bounded surface");
            let relation = ctx.relate(target);
            intersects |= relation.is_intersects();
            covers &= relation.is_covers();
        }
    }
    if covers && intersects {
        CellClass::Interior
    } else if intersects {
        CellClass::Boundary
    } else {
        CellClass::Outside
    }
}

pub(super) fn box_shape(west: f64, south: f64, east: f64, north: f64) -> Shape {
    let shell = vec![
        Point::new_raw_xy(west, south),
        Point::new_raw_xy(east, south),
        Point::new_raw_xy(east, north),
        Point::new_raw_xy(west, north),
        Point::new_raw_xy(west, south),
    ];
    Shape::Polygon(Polygon::new(
        Ring::from_closed(CoordSeq::try_from_points(&shell).unwrap()).unwrap(),
        Vec::new(),
    ))
}

pub(super) fn polygon_with_hole() -> Shape {
    let shell = vec![
        Point::new_raw_xy(10.0, 10.0),
        Point::new_raw_xy(20.0, 10.0),
        Point::new_raw_xy(20.0, 20.0),
        Point::new_raw_xy(10.0, 20.0),
        Point::new_raw_xy(10.0, 10.0),
    ];
    let hole = vec![
        Point::new_raw_xy(13.0, 13.0),
        Point::new_raw_xy(13.0, 17.0),
        Point::new_raw_xy(17.0, 17.0),
        Point::new_raw_xy(17.0, 13.0),
        Point::new_raw_xy(13.0, 13.0),
    ];
    Shape::Polygon(Polygon::new(
        Ring::from_closed(CoordSeq::try_from_points(&shell).unwrap()).unwrap(),
        vec![Ring::from_closed(CoordSeq::try_from_points(&hole).unwrap()).unwrap()],
    ))
}

pub(super) fn fixed(level: u8) -> Coverer {
    Coverer {
        min_level: level,
        max_level: level,
        level_mod: 1,
        max_cells: Some(crate::grid::GRID_MAX_CELLS),
        target_cells: 8,
    }
}

/// Check authored support points and their closed S2-cell incidences.
pub(super) fn assert_witnesses(
    name: &str,
    ctx: &RelateCoverContext,
    outer: &[CellId],
    level: u8,
    witnesses: &[[f64; 2]],
) {
    assert!(!witnesses.is_empty());
    for &[longitude, latitude] in witnesses {
        let point = Point::new_raw_xy(longitude, latitude);
        assert!(
            ctx.relate(Shape::Point(point)).is_covers(),
            "{name}: authored point {point:?} must lie in the Chart source"
        );
        let (longitude, latitude) = crate::grid::canonical_lonlat(longitude, latitude);
        let xyz = lonlat_to_closed_owner_point(longitude, latitude);
        let owner = CellId::from_point(xyz).parent(level).expect("valid level");
        assert!(
            Cell::from_id(owner).contains_point(xyz),
            "{name}: witness {point:?} must belong to owner {}",
            owner.token()
        );
        assert!(
            has(outer, owner),
            "{name} level {level}: missing owner {}",
            owner.token()
        );
        // Closed cells share boundary points. Enumerate the owner's neighbors
        // and their neighbors, retaining only actual geometric incidence.
        for neighbor in owner.edge_neighbors() {
            if Cell::from_id(neighbor).contains_point(xyz) {
                assert!(
                    has(outer, neighbor),
                    "{name}: missing incident {}",
                    neighbor.token()
                );
                for diagonal in neighbor.edge_neighbors() {
                    if Cell::from_id(diagonal).contains_point(xyz) {
                        assert!(
                            has(outer, diagonal),
                            "{name}: missing incident {}",
                            diagonal.token()
                        );
                    }
                }
            }
        }
    }
}

/// Sample actual cell points, rather than requiring the broader rectangle
/// around every descendant to fit inside a previously certified ancestor.
pub(super) fn assert_interior_witnesses(ctx: &RelateCoverContext, id: CellId) {
    let cell = Cell::from_id(id);
    let mut points = Vec::from(cell.vertices_lonlat());
    points.push(cell.center_lonlat());
    if let Some(children) = id.children() {
        for child in children {
            points.extend(Cell::from_id(child).vertices_lonlat());
        }
    }
    for point in points {
        // Neighboring cells and levels share physical samples. A successful
        // relation is valid for every occurrence against this immutable source.
        let key = (point.x.to_bits(), point.y.to_bits());
        if ctx.covered_points.borrow().contains(&key) {
            continue;
        }
        assert!(
            ctx.relate(Shape::Point(point)).is_covers(),
            "interior {} has uncovered physical point {point:?}",
            id.token()
        );
        ctx.covered_points.borrow_mut().insert(key);
    }
}

/// `envelope` is authored for this fixture's selected Chart support, not
/// derived from raw source coordinates. Longitude may span the whole world.
pub(super) fn assert_relate_oracle_bounds(
    name: &str,
    source: &Shape,
    levels: &[u8],
    witnesses: &[[f64; 2]],
    envelope: [f64; 4],
) {
    let [west, south, east, north] = envelope;
    let ctx = RelateCoverContext::new(source);
    for &level in levels {
        let native = fixed(level)
            .cover_identity(source)
            .expect("fixed-level cover");
        let outer = native.outer();
        assert_witnesses(name, &ctx, &outer, level, witnesses);
        for id in native.interior() {
            assert_interior_witnesses(&ctx, id);
        }
        for id in outer {
            let cell = Cell::from_id(id);
            let rect = cell.rect_bound(&cell.vertices_lonlat());
            let latitude_overlaps = south <= rect.lat_hi && rect.lat_lo <= north;
            let pole_contact = matches!((north, rect.lat_hi), (90.0, 90.0))
                || matches!((south, rect.lat_lo), (-90.0, -90.0));
            let ((lo, hi), second) = rect.lng_windows();
            let longitude_overlaps = std::iter::once((lo, hi)).chain(second).any(|(lo, hi)| {
                (west <= hi && lo <= east)
                    || matches!((west, hi), (-180.0, 180.0))
                    || matches!((east, lo), (180.0, -180.0))
            });
            assert!(
                latitude_overlaps && (pole_contact || longitude_overlaps),
                "{name} level {level}: {} is outside fixture envelope {envelope:?}: {rect:?}",
                id.token()
            );
        }
    }
}

pub(super) fn adjacent_areal_collection() -> Shape {
    Shape::geometry_collection(vec![
        box_shape(-1.0, -1.0, 0.03, 1.0),
        box_shape(0.03, -1.0, 1.0, 1.0),
    ])
    .expect("test collection is valid")
}

pub(super) fn overlapping_areal_collection() -> Shape {
    Shape::geometry_collection(vec![
        box_shape(-1.0, -1.0, 0.25, 1.0),
        box_shape(-0.25, -1.0, 1.0, 1.0),
    ])
    .expect("test collection is valid")
}

pub(super) fn nested_areal_collection() -> Shape {
    Shape::geometry_collection(vec![
        box_shape(2.0, 2.0, 3.0, 3.0),
        box_shape(2.51, 2.45, 2.55, 2.56),
    ])
    .expect("test collection is valid")
}

pub(super) fn mixed_dimension_collection() -> Shape {
    Shape::geometry_collection(vec![
        box_shape(-2.0, -2.0, 2.0, 2.0),
        Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(3.0, -1.0),
                    Point::new_raw_xy(6.0, 1.0),
                ])
                .unwrap(),
            )
            .expect("test line is valid"),
        ),
        Shape::MultiPoint(
            CoordSeq::try_from_points(&[Point::new_raw_xy(-4.0, 0.0), Point::new_raw_xy(0.0, 4.0)])
                .unwrap()
                .into(),
        ),
    ])
    .expect("test collection is valid")
}

pub(super) fn antimeridian_seam_source() -> Shape {
    match (
        box_shape(179.5, -1.0, 180.0, 1.0),
        box_shape(-180.0, -1.0, -179.5, 1.0),
    ) {
        (Shape::Polygon(a), Shape::Polygon(b)) => Shape::MultiPolygon(vec![a, b].into()),
        _ => unreachable!(),
    }
}
