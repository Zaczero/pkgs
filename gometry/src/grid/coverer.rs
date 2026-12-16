//! Hierarchical coverer shared by the rectangular grids (geohash and XYZ
//! tiles).
//!
//! Descend from root cells using the source model's selected point and
//! rectangle queries. The query owner composes the complete source once;
//! certified interiors bulk-emit descendants while source-boundary candidates
//! refine to the requested depth.

use crate::geometry::{Bounds, Point};
use crate::grid::cell::HierarchicalCell;
use crate::grid::source_query::GridSourceQuery;
use crate::grid::{CoverError, ensure_cover_budget};

/// Target row sharing a physical pole. Both hemispheres are symmetric.
pub(crate) struct PolarRow {
    pub(crate) columns: usize,
    pub(crate) center_latitude: f64,
}

/// A cell of a rectangular lon/lat grid (geohash or tile).
///
/// Contract: `Ord`/`Eq` are cell *identity* — two values compare equal iff they
/// are the same cell — and `edge_neighbors` returns canonically-encoded cells
/// (so a neighbour `binary_search`es equal to the same cell built any other
/// way). `rect_dissolve` relies on both; an implementor that breaks either
/// would silently dissolve the wrong region.
pub(crate) trait RectCell: Copy + Eq + Ord {
    /// Only grids extending to the physical poles have polar rows.
    fn polar_row(_depth: u8) -> Option<PolarRow> {
        None
    }
    /// This cell's depth (geohash precision / tile zoom).
    fn depth(self) -> u8;
    /// The cell's exact lon/lat bounding rectangle.
    fn bounds(self) -> Bounds;
    /// The children one level finer, in increasing hierarchy-range order.
    fn children(self) -> impl ExactSizeIterator<Item = Self>;
    /// Push each child with its lon/lat bounds into `out`, derived from
    /// `parent_bounds` when the grid allows (tiles: four children from parent
    /// edges + one shared latitude split), retaining child order. Default
    /// recomputes `child.bounds()`.
    fn push_children_bounds(self, parent_bounds: Bounds, out: &mut Vec<(Self, Bounds)>) {
        let _ = parent_bounds;
        let children = self.children();
        out.reserve(children.len());
        out.extend(children.map(|child| (child, child.bounds())));
    }
    /// The edge-adjacent neighbours across the four rectangle sides, in the
    /// CCW order `[south(miny), east(maxx), north(maxy), west(minx)]` —
    /// matching the corner order `(minx,miny) -> (maxx,miny) -> (maxx,maxy)
    /// -> (minx,maxy)`. `None` where no lon/lat-adjacent same-depth cell
    /// exists: a grid edge (a pole row), or the antimeridian — which is
    /// deliberately NOT wrapped, so the dissolve emits that side and the
    /// outline splits at ±180 instead of merging the long way around
    /// longitude 0.
    fn edge_neighbors(self) -> [Option<Self>; 4];
}

impl PartialOrd for super::tile::Tile {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for super::tile::Tile {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.id().cmp(&other.id())
    }
}

/// Where a cell sits relative to the source geometry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RectClass {
    Outside,
    Interior,
    Boundary,
}

/// Rectangular-grid cell selection policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RectCoverRule {
    Overlap,
    Center,
    Within,
}

enum CoverProbe {
    Classify,
    Boundary,
}

enum CoverAnswer {
    Class(RectClass),
    KeepBoundary(bool),
}

/// Cover `source` with `roots`' descendants at `target_depth`.
///
/// Candidate branches descend until their terminal refinement; rectangle and
/// center facts come from the same model-specific selected query.
/// `roots` must be all disjoint base cells of the system, so every target
/// row is complete and each target-depth cell is classified exactly
/// once and the outputs need ordering but never dedup.
///
/// Returns a sorted cell vector. `Overlap` retains interior and refined
/// boundary cells, `Center` retains interior cells and boundary cells whose
/// binary64 midpoint is covered, and `Within` retains only interior cells.
///
/// The emitted cell count is bounded by `max_cells` (when `Some`). Certified
/// interior subtrees charge their exact descendant count before expansion;
/// boundary leaves charge at emission. `None` = unlimited.
pub(crate) fn cover<C: RectCell + HierarchicalCell>(
    query: &mut GridSourceQuery<'_>,
    rule: RectCoverRule,
    roots: Vec<C>,
    target_depth: u8,
    max_cells: Option<usize>,
) -> Result<Vec<C>, CoverError> {
    let polar_row = C::polar_row(target_depth);
    if rule == RectCoverRule::Overlap
        && let (Some(row), Some(limit)) = (&polar_row, max_cells)
        && row.columns > limit
        && (query.covers_point(Point::new_raw_xy(0.0, 90.0))?
            || query.covers_point(Point::new_raw_xy(0.0, -90.0))?)
    {
        // One selected pole touches every column. Use the actual source, not
        // an outward bound of a near-pole arc, to certify this overlap.
        return Err(super::CoverBudgetExceeded::new(limit).into());
    }
    traverse(
        roots,
        target_depth,
        max_cells,
        |bounds, probe| match probe {
            CoverProbe::Classify => {
                let mut class = query.classify_bounds(bounds)?;
                if rule != RectCoverRule::Overlap
                    && class == RectClass::Boundary
                    && let Some(row) = &polar_row
                    && (bounds.miny() < -row.center_latitude || bounds.maxy() > row.center_latitude)
                {
                    // A center or within hit must include a target-cell center.
                    // Prune pole-only contacts without ever certifying interior
                    // from the smaller rectangle.
                    let centers = Bounds::new_raw(
                        bounds.minx(),
                        bounds.miny().max(-row.center_latitude),
                        bounds.maxx(),
                        bounds.maxy().min(row.center_latitude),
                    );
                    if !query.may_intersect_bounds(centers)? {
                        class = RectClass::Outside;
                    }
                }
                Ok(CoverAnswer::Class(class))
            },
            CoverProbe::Boundary => Ok(CoverAnswer::KeepBoundary(match rule {
                RectCoverRule::Overlap => true,
                RectCoverRule::Center => query.covers_point(Point::new_raw_xy(
                    f64::midpoint(bounds.minx(), bounds.maxx()),
                    f64::midpoint(bounds.miny(), bounds.maxy()),
                ))?,
                RectCoverRule::Within => false,
            })),
        },
    )
}

/// Every cell meeting one of the closed lon/lat `windows` — the `'bbox'` rule
/// for grids whose cells are lon/lat rectangles. Cell and window are both
/// axis-aligned in lon/lat, so meeting is closed-interval overlap on each
/// axis and no source geometry is built.
pub(crate) fn cover_windows<C: RectCell + HierarchicalCell>(
    windows: &[Bounds],
    roots: Vec<C>,
    target_depth: u8,
    max_cells: Option<usize>,
) -> Result<Vec<C>, CoverError> {
    if let (Some(row), Some(limit)) = (C::polar_row(target_depth), max_cells)
        && row.columns > limit
        && windows.iter().any(|b| {
            b.minx() <= -180.0 && b.maxx() >= 180.0 && (b.miny() <= -90.0 || b.maxy() >= 90.0)
        })
    {
        return Err(super::CoverBudgetExceeded::new(limit).into());
    }
    traverse(roots, target_depth, max_cells, |cell, probe| {
        if matches!(probe, CoverProbe::Boundary) {
            return Ok(CoverAnswer::KeepBoundary(true));
        }
        let mut met = false;
        for window in windows {
            if cell.minx() > window.maxx()
                || cell.maxx() < window.minx()
                || cell.miny() > window.maxy()
                || cell.maxy() < window.miny()
            {
                continue;
            }
            if cell.minx() >= window.minx()
                && cell.maxx() <= window.maxx()
                && cell.miny() >= window.miny()
                && cell.maxy() <= window.maxy()
            {
                return Ok(CoverAnswer::Class(RectClass::Interior));
            }
            met = true;
        }
        Ok(CoverAnswer::Class(if met {
            RectClass::Boundary
        } else {
            RectClass::Outside
        }))
    })
}

#[cfg(test)]
thread_local! {
    static COVER_CELL_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static COVER_ENUMERATION_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The shared descent asks one mutable source query for both rectangle
/// classification and a terminal boundary-cell decision. It counts guaranteed
/// output before enumerating certified interior descendants.
fn traverse<C: RectCell + HierarchicalCell>(
    roots: Vec<C>,
    target_depth: u8,
    max_cells: Option<usize>,
    mut query: impl FnMut(Bounds, CoverProbe) -> Result<CoverAnswer, CoverError>,
) -> Result<Vec<C>, CoverError> {
    // Finish each sibling group before descending a boundary branch. This
    // charges coarse interior certificates promptly while keeping pending
    // candidates bounded by fanout times depth, even for discarded leaves.
    let mut siblings = Vec::with_capacity(roots.len());
    siblings.extend(roots.into_iter().map(|cell| (cell, cell.bounds())));
    let mut pending = Vec::new();
    let mut covered = Vec::new();
    let mut output_count = 0_usize;
    loop {
        for &(cell, bounds) in &siblings {
            #[cfg(test)]
            COVER_CELL_VISITS.with(|count| count.set(count.get().wrapping_add(1)));
            let CoverAnswer::Class(class) = query(bounds, CoverProbe::Classify)? else {
                unreachable!("classification probes return a rectangle class")
            };
            let count = match class {
                RectClass::Outside => continue,
                RectClass::Interior => usize::try_from(cell.descendant_count(target_depth))
                    .expect("rectangular descendant counts fit usize"),
                RectClass::Boundary if RectCell::depth(cell) < target_depth => {
                    pending.push((cell, bounds));
                    continue;
                },
                RectClass::Boundary => {
                    let CoverAnswer::KeepBoundary(keep) = query(bounds, CoverProbe::Boundary)?
                    else {
                        unreachable!("boundary probes return a keep decision")
                    };
                    if !keep {
                        continue;
                    }
                    1
                },
            };
            output_count = output_count.saturating_add(count);
            ensure_cover_budget(output_count, max_cells)?;
            covered.push(cell);
        }
        let Some((cell, bounds)) = pending.pop() else {
            break;
        };
        siblings.clear();
        cell.push_children_bounds(bounds, &mut siblings);
    }
    let mut cells = Vec::with_capacity(output_count);
    while let Some(cell) = covered.pop() {
        #[cfg(test)]
        {
            COVER_CELL_VISITS.with(|count| count.set(count.get().wrapping_add(1)));
            COVER_ENUMERATION_VISITS.with(|count| count.set(count.get().wrapping_add(1)));
        }
        if RectCell::depth(cell) >= target_depth {
            cells.push(cell);
        } else {
            let children = RectCell::children(cell);
            covered.reserve(children.len());
            covered.extend(children);
        }
    }
    cells.sort_unstable();
    Ok(cells)
}

/// Where a candidate cell sits relative to the source geometry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum CellClass {
    Outside,
    Boundary,
    Interior,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::{CoordSeq, Polygon, Ring, Shape, TopologyDomain};
    use crate::grid::source_query::GridSourceOwner;
    use crate::grid::{geohash, tile};

    fn chart_cover<C: RectCell + HierarchicalCell>(
        source: &Shape,
        rule: RectCoverRule,
        roots: Vec<C>,
        depth: u8,
        max_cells: Option<usize>,
    ) -> Result<Vec<C>, CoverError> {
        let frame = GeographicFrame::crs84();
        let owner = GridSourceOwner::build(source, TopologyDomain::Chart(frame))?;
        let mut query = owner.query()?;
        cover(&mut query, rule, roots, depth, max_cells)
    }

    fn polygon(points: &[(f64, f64)]) -> Shape {
        let points = points
            .iter()
            .map(|&(x, y)| crate::geometry::Point::new_raw_xy(x, y))
            .collect::<Vec<_>>();
        Shape::Polygon(Polygon::new(
            Ring::from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
            Vec::new(),
        ))
    }

    #[test]
    fn interior_cover_budget_counts_disjoint_subtrees_before_expansion() {
        let windows = [Bounds::new_raw(-180.0, -90.0, 180.0, 90.0)];
        COVER_CELL_VISITS.with(|count| count.set(0));
        COVER_ENUMERATION_VISITS.with(|count| count.set(0));
        let error = cover_windows(&windows, geohash::roots(), 2, Some(40)).unwrap_err();
        let CoverError::Budget(error) = error else {
            panic!("whole-world rectangles need no geometric preparation");
        };
        assert_eq!(error.limit, 40);
        assert_eq!(COVER_CELL_VISITS.with(std::cell::Cell::get), 2);
        assert_eq!(COVER_ENUMERATION_VISITS.with(std::cell::Cell::get), 0);

        let bounded = cover_windows(&windows, geohash::roots(), 2, Some(1_024)).unwrap();
        let unlimited = cover_windows(&windows, geohash::roots(), 2, None).unwrap();
        assert_eq!(bounded.len(), 1_024);
        assert_eq!(bounded, unlimited);
    }

    #[test]
    fn narrow_budget_stops_before_classifying_a_whole_boundary_level() {
        // The equator contacts both adjacent rows but contains no subtree.
        let windows = [Bounds::new_raw(-180.0, 0.0, 180.0, 0.0)];
        COVER_CELL_VISITS.with(|count| count.set(0));
        COVER_ENUMERATION_VISITS.with(|count| count.set(0));
        let result = cover_windows(&windows, geohash::roots(), 4, Some(1));
        assert!(matches!(result, Err(CoverError::Budget(_))));
        assert!(COVER_CELL_VISITS.with(std::cell::Cell::get) <= 4 * 32);
        assert_eq!(COVER_ENUMERATION_VISITS.with(std::cell::Cell::get), 0);
    }

    #[test]
    fn a_selected_pole_proves_the_whole_row_before_descent() {
        let pole = Shape::Point(Point::new_raw_xy(10.0, 90.0));
        let windows = [Bounds::new_raw(-180.0, 90.0, 180.0, 90.0)];
        COVER_CELL_VISITS.with(|count| count.set(0));
        assert!(matches!(
            chart_cover(
                &pole,
                RectCoverRule::Overlap,
                geohash::roots(),
                4,
                Some(1023)
            ),
            Err(CoverError::Budget(_))
        ));
        assert!(matches!(
            cover_windows(&windows, geohash::roots(), 4, Some(1023)),
            Err(CoverError::Budget(_))
        ));
        assert_eq!(COVER_CELL_VISITS.with(std::cell::Cell::get), 0);
        let center =
            chart_cover(&pole, RectCoverRule::Center, geohash::roots(), 4, Some(1)).unwrap();
        assert!(center.is_empty());
        assert_eq!(COVER_CELL_VISITS.with(std::cell::Cell::get), 32);
    }

    #[test]
    fn chart_center_rule_uses_the_same_selected_source_as_overlap() {
        let source = polygon(&[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0)]);
        let center =
            chart_cover(&source, RectCoverRule::Center, geohash::roots(), 3, None).unwrap();
        let overlap =
            chart_cover(&source, RectCoverRule::Overlap, geohash::roots(), 3, None).unwrap();
        let filtered = overlap
            .into_iter()
            .filter(|cell| {
                let bounds = cell.bounds();
                (0.0..=1.0).contains(&f64::midpoint(bounds.minx(), bounds.maxx()))
                    && (0.0..=1.0).contains(&f64::midpoint(bounds.miny(), bounds.maxy()))
            })
            .collect::<Vec<_>>();
        assert_eq!(center, filtered);
    }

    #[test]
    fn chart_rectangle_query_resolves_holes_and_closed_edges() {
        let shell = Ring::from_closed(
            CoordSeq::try_from_points(&[
                crate::geometry::Point::new_raw_xy(-45.0, -45.0),
                crate::geometry::Point::new_raw_xy(45.0, -45.0),
                crate::geometry::Point::new_raw_xy(45.0, 45.0),
                crate::geometry::Point::new_raw_xy(-45.0, 45.0),
                crate::geometry::Point::new_raw_xy(-45.0, -45.0),
            ])
            .unwrap(),
        )
        .unwrap();
        let hole = Ring::from_closed(
            CoordSeq::try_from_points(&[
                crate::geometry::Point::new_raw_xy(-5.0, -5.0),
                crate::geometry::Point::new_raw_xy(5.0, -5.0),
                crate::geometry::Point::new_raw_xy(5.0, 5.0),
                crate::geometry::Point::new_raw_xy(-5.0, 5.0),
                crate::geometry::Point::new_raw_xy(-5.0, -5.0),
            ])
            .unwrap(),
        )
        .unwrap();
        let source = Shape::Polygon(Polygon::new(shell, vec![hole]));
        let frame = GeographicFrame::crs84();
        let owner = GridSourceOwner::build(&source, TopologyDomain::Chart(frame)).unwrap();
        let mut query = owner.query().unwrap();
        assert_eq!(
            query
                .classify_bounds(Bounds::new_raw(10.0, 10.0, 11.0, 11.0))
                .unwrap(),
            RectClass::Interior
        );
        assert_eq!(
            query
                .classify_bounds(Bounds::new_raw(-2.0, -2.0, 2.0, 2.0))
                .unwrap(),
            RectClass::Outside
        );
        assert_eq!(
            query
                .classify_bounds(Bounds::new_raw(45.0, -2.0, 46.0, 2.0))
                .unwrap(),
            RectClass::Boundary
        );
    }

    #[test]
    fn spherical_rectangle_query_uses_native_selected_support() {
        let frame = GeographicFrame::crs84();
        let source = Shape::Polygon(Polygon::full());
        let owner = GridSourceOwner::build(&source, TopologyDomain::Spherical(frame)).unwrap();
        let mut query = owner.query().unwrap();
        assert!(query.has_area());
        assert_eq!(
            query
                .classify_bounds(Bounds::new_raw(-10.0, -10.0, 10.0, 10.0))
                .unwrap(),
            RectClass::Interior
        );
        assert!(
            query
                .covers_point(crate::geometry::Point::new_raw_xy(0.0, 0.0))
                .unwrap()
        );
    }

    #[test]
    fn point_on_tile_root_remains_a_closed_overlap() {
        let source = Shape::Point(crate::geometry::Point::new_raw_xy(1.0, 1.0));
        assert_eq!(
            chart_cover(&source, RectCoverRule::Overlap, vec![tile::root()], 0, None).unwrap(),
            [tile::root()]
        );
    }
}
