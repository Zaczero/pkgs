//! H3 traversal over each model's canonical selected source.
//!
//! Native descendant caps nominate candidates. Chart and Planar leaves borrow
//! their selected construction; Spherical leaves use the native normal query.
//! One disjoint root traversal owns output ordering and the cell budget.

use h3o::{CellIndex, LatLng, Resolution};

use crate::geometry::{Point, Shape};
use crate::grid::coverer::RectClass;
use crate::grid::spherical_arc::h3_fan::h3_cell_plan;
use crate::grid::spherical_arc::{
    Bound, CertifiedH3DescendantCap, DegreeWindowResult, H3FanPointClass,
};
use crate::grid::{CoverBudgetExceeded, ensure_cover_budget};

mod chart;
pub(crate) use chart::h3_cover_chart_centers;
mod exact_expansion;
mod native_chart;
pub(in crate::grid) use native_chart::native_chart_curve_arc;
mod planar;
pub(crate) use planar::h3_cover_planar_centers;
mod spherical;
pub(crate) use spherical::{SphericalH3Rule, h3_cover_spherical};

/// The 122 roots plus six siblings per depth-first step through 15 resolutions.
const MAX_DFS_FRONTIER: usize = 212;
const FULL_TURN_DEGREES: f64 = 360.0;

/// Conservative longitude/latitude enclosures supplied to H3 arc predicates.
#[derive(Clone, Copy, Debug)]
pub(crate) struct GridDegreePoint {
    /// Outward longitude interval in degrees.
    pub(crate) longitude: Bound,
    /// Outward latitude interval in degrees.
    pub(crate) latitude: Bound,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum H3TraversalRule {
    Within,
    Overlap,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct H3CoveredCell {
    pub(crate) cell: CellIndex,
    pub(crate) interior: bool,
}

#[derive(Debug)]
pub(crate) enum H3CoverError {
    Budget(CoverBudgetExceeded),
    Native(crate::error::Error),
    CapacityOverflow,
}

/// Target-wide cap state. An unavailable cap retains the subtree as a candidate.
#[derive(Clone, Debug)]
pub(crate) struct H3CoverPlan {
    target: Resolution,
    cap: Option<CertifiedH3DescendantCap>,
}

impl H3CoverPlan {
    pub(crate) fn new(target: Resolution) -> Self {
        Self {
            target,
            cap: CertifiedH3DescendantCap::for_target(target),
        }
    }
}

/// Prove one Chart or Planar overlap without constructing a cover. The point
/// key only nominates a candidate; count it only in the certified open kernel
/// of the native fan. Spherical leaves use a different, published boundary.
pub(crate) fn h3_native_overlap_witness(point: Point, resolution: Resolution) -> Option<CellIndex> {
    let (longitude, latitude) = crate::grid::canonical_lonlat(point.x, point.y);
    let cell = LatLng::new(latitude, longitude).ok()?.to_cell(resolution);
    let fan = h3_cell_plan(cell, resolution).fan();
    let location = fan.kernel_point_class(Bound::exact(longitude)?, Bound::exact(latitude)?);
    (location == H3FanPointClass::Open).then_some(cell)
}

/// Build a Chart H3 cover against one complete canonical source union.
pub(crate) fn h3_cover_shape(
    shape: &Shape,
    plan: &H3CoverPlan,
    rule: H3TraversalRule,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    chart::h3_cover_chart(shape, plan, rule, max_cells)
}

/// Cover the physical image of selected literal Planar support.
pub(crate) fn h3_cover_planar_shape(
    shape: &Shape,
    plan: &H3CoverPlan,
    rule: H3TraversalRule,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    planar::h3_cover_planar(shape, plan, rule, max_cells)
}

/// One bounded traversal; each model supplies candidate and leaf authority.
fn traverse_classified(
    plan: &H3CoverPlan,
    max_cells: Option<usize>,
    center_only: bool,
    mut classify: impl FnMut(DegreeWindowResult) -> Result<RectClass, H3CoverError>,
    mut leaf: impl FnMut(CellIndex, &mut Vec<H3CoveredCell>) -> Result<(), H3CoverError>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    let mut stack = Vec::with_capacity(MAX_DFS_FRONTIER);
    stack.extend(CellIndex::base_cells());
    debug_assert_eq!(stack.len(), 122, "vendor base-cell partition changed");
    let mut covered = Vec::new();
    while let Some(cell) = stack.pop() {
        let depth = cell.resolution();
        let window = plan
            .cap
            .as_ref()
            .map_or(DegreeWindowResult::Boundary, |cap| {
                if center_only {
                    cap.center_windows(cell, 0.0)
                } else {
                    cap.descendant_windows(cell)
                }
            });
        match classify(window)? {
            RectClass::Outside => {},
            RectClass::Interior => {
                emit_interior_descendants(cell, plan.target, max_cells, &mut covered)?;
            },
            RectClass::Boundary if depth == plan.target => leaf(cell, &mut covered)?,
            RectClass::Boundary => {
                let next = depth
                    .succ()
                    .expect("a boundary cell below target has a child resolution");
                stack.extend(cell.children(next));
            },
        }
    }
    covered.sort_unstable_by_key(|entry| u64::from(entry.cell));
    debug_assert!(
        covered
            .array_windows::<2>()
            .all(|pair| u64::from(pair[0].cell) < u64::from(pair[1].cell)),
        "all root branches must remain disjoint"
    );
    Ok(covered)
}

fn emit_leaf(
    cell: CellIndex,
    interior: bool,
    max_cells: Option<usize>,
    covered: &mut Vec<H3CoveredCell>,
) -> Result<(), H3CoverError> {
    let next_len = covered
        .len()
        .checked_add(1)
        .ok_or(H3CoverError::CapacityOverflow)?;
    ensure_cover_budget(next_len, max_cells).map_err(H3CoverError::Budget)?;
    covered.push(H3CoveredCell { cell, interior });
    Ok(())
}

fn emit_interior_descendants(
    cell: CellIndex,
    target: Resolution,
    max_cells: Option<usize>,
    covered: &mut Vec<H3CoveredCell>,
) -> Result<(), H3CoverError> {
    let count =
        usize::try_from(cell.children_count(target)).map_err(|_| H3CoverError::CapacityOverflow)?;
    let total = covered
        .len()
        .checked_add(count)
        .ok_or(H3CoverError::CapacityOverflow)?;
    ensure_cover_budget(total, max_cells).map_err(H3CoverError::Budget)?;
    covered.reserve(count);
    let start = covered.len();
    covered.extend(cell.children(target).map(|cell| H3CoveredCell {
        cell,
        interior: true,
    }));
    let emitted = covered
        .get(start..)
        .expect("descendants append after the existing prefix")
        .len();
    debug_assert_eq!(emitted, count, "vendor child count changed");
    Ok(())
}

/// Leaf relation after candidate refinement. Overlap retains unresolved contact;
/// within publishes only a resolved complete-coverage result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum H3LeafClass {
    Outside,
    Boundary,
    Interior,
}

#[cfg(test)]
#[path = "h3_coverer_tests.rs"]
mod tests;
