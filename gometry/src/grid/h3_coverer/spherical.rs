//! Native H3 refinement against one selected spherical source complex.
//!
//! Certified descendant windows prune through enclosing S2 cells. Those cells
//! are bounds only; the published H3 boundary owns the leaf relation. One
//! operation-local query borrows the canonical source throughout the traversal.

use gometry_spherical_sys::{QueryRelation, Ray, RectangleCandidateClass, SelectedQuery};
use h3o::CellIndex;
#[cfg(test)]
use h3o::LatLng;

use super::{
    H3CoverError, H3CoverPlan, H3CoveredCell, MAX_DFS_FRONTIER, RectClass,
    emit_interior_descendants, emit_leaf,
};
use crate::geographic::GeographicFrame;
use crate::geographic::spherical_angles::SphericalCenterFrame;
use crate::geometry::{GeometryErrorKind, Point, SelectedSphericalComplex, Shape};
use crate::grid::h3_boundary::visit_cell_boundary;
use crate::grid::spherical_arc::{
    Bound, CertifiedDegreeWindows, CertifiedLongitudeDegrees, DegreeWindowResult,
    MAX_H3_BOUNDARY_ARCS, h3_center_point,
};

/// Closed membership rule for a native H3 cell in spherical source support.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SphericalH3Rule {
    /// Retain the cell when its admitted center is covered.
    Center,
    /// Retain the cell only when its complete closed region is covered.
    Within,
    /// Retain every cell meeting the source's closed support.
    Overlap,
}

/// Cover an admitted Spherical value without a Chart working-shape proxy.
///
/// Every collection member participates in the same selected union. Coarse
/// interior proofs apply to all descendants; an unresolved rectangle is refined
/// before it can establish either leaf contact or complete-cell coverage.
pub(crate) fn h3_cover_spherical(
    shape: &Shape,
    frame: GeographicFrame,
    plan: &H3CoverPlan,
    rule: SphericalH3Rule,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    let complex = SelectedSphericalComplex::build(shape, frame).map_err(H3CoverError::Native)?;
    let mut query = complex.selected_query().map_err(H3CoverError::Native)?;
    let centers = (rule == SphericalH3Rule::Center)
        .then(|| SphericalCenterFrame::new(frame))
        .transpose()
        .map_err(H3CoverError::Native)?;
    let mut stack = Vec::with_capacity(MAX_DFS_FRONTIER);
    stack.extend(CellIndex::base_cells());
    let mut covered = Vec::new();
    while let Some(cell) = stack.pop() {
        let window = plan
            .cap
            .as_ref()
            .map_or(DegreeWindowResult::Boundary, |cap| match rule {
                SphericalH3Rule::Center => {
                    cap.center_windows(cell, SphericalCenterFrame::ANGULAR_ERROR)
                },
                SphericalH3Rule::Within | SphericalH3Rule::Overlap => {
                    cap.published_area_windows(cell)
                },
            });
        match classify_windows(&mut query, window)? {
            RectClass::Outside => {},
            RectClass::Interior => {
                emit_interior_descendants(cell, plan.target, max_cells, &mut covered)?;
            },
            RectClass::Boundary if cell.resolution() == plan.target => {
                let interior = match rule {
                    SphericalH3Rule::Center => {
                        let center = centers
                            .as_ref()
                            .expect("prepared Center frame")
                            .native_point(h3_center_point(cell))
                            .map_err(H3CoverError::Native)?;
                        let ray = Ray {
                            coordinates: complex.site_ray(center).map_err(H3CoverError::Native)?,
                        };
                        // SAFETY: the same source frame and native point codec
                        // admit the grid center; this synchronous query retains
                        // neither the probe nor another source construction.
                        if !unsafe { query.covers_point(ray) }.map_err(native_error)? {
                            continue;
                        }
                        false
                    },
                    SphericalH3Rule::Within | SphericalH3Rule::Overlap => {
                        let relation = classify_cell(&mut query, cell)?;
                        if relation == QueryRelation::Outside
                            || (rule == SphericalH3Rule::Within
                                && relation != QueryRelation::Interior)
                        {
                            continue;
                        }
                        relation == QueryRelation::Interior
                    },
                };
                emit_leaf(cell, interior, max_cells, &mut covered)?;
            },
            RectClass::Boundary => {
                let next = cell
                    .resolution()
                    .succ()
                    .expect("an H3 branch below target has a child resolution");
                stack.extend(cell.children(next));
            },
        }
    }
    covered.sort_unstable_by_key(|entry| u64::from(entry.cell));
    Ok(covered)
}

/// Refine against the published cell, not a raw vendor projection of its loop.
fn classify_cell(
    query: &mut SelectedQuery<'_>,
    cell: CellIndex,
) -> Result<QueryRelation, H3CoverError> {
    let mut vertices = [Ray {
        coordinates: [0.0; 3],
    }; MAX_H3_BOUNDARY_ARCS];
    let mut slots = vertices.iter_mut();
    let frame = GeographicFrame::crs84();
    visit_cell_boundary(cell, |point| {
        let coordinates = frame.spherical_direction(Point::new_raw_xy(point.x, point.y))?;
        *slots
            .next()
            .expect("published H3 boundary fits its fixed maximum") = Ray { coordinates };
        Ok(())
    })
    .map_err(H3CoverError::Native)?;
    let count = MAX_H3_BOUNDARY_ARCS.wrapping_sub(slots.len());
    let vertices = vertices.get(..count).expect("initialized H3 vertex prefix");
    // SAFETY: this is the same interior-left loop and site encoding as the
    // published Spherical cell polygon, with shared face crossings and no
    // closing duplicate. Its minor sides are non-antipodal and noncrossing,
    // and at most ten vertices fit the native signed namespace.
    unsafe { query.classify_polygon(vertices) }.map_err(native_error)
}

/// Compose the one/two closed windows enclosing every target descendant.
fn classify_windows(
    query: &mut SelectedQuery<'_>,
    window: DegreeWindowResult,
) -> Result<RectClass, H3CoverError> {
    let DegreeWindowResult::Windows(CertifiedDegreeWindows {
        latitude,
        longitude,
    }) = window
    else {
        // Unknown bounds still permit exact Empty/Full pruning.
        return rectangle_enclosure(query, [-180.0, -90.0, 180.0, 90.0]);
    };
    let classify = |query: &mut SelectedQuery<'_>, longitude: Bound| {
        classify_window(query, latitude, longitude)
    };
    match longitude {
        CertifiedLongitudeDegrees::Full => classify(
            query,
            Bound::new(-180.0, 180.0).expect("canonical full longitude interval"),
        ),
        CertifiedLongitudeDegrees::One(longitude) => classify(query, longitude),
        CertifiedLongitudeDegrees::Two([left, right]) => {
            let left = classify(query, left)?;
            let right = classify(query, right)?;
            Ok(if left == right {
                left
            } else {
                RectClass::Boundary
            })
        },
    }
}

/// Classify only an enclosing rectangle, never a longitude/latitude chord loop.
fn classify_window(
    query: &mut SelectedQuery<'_>,
    latitude: Bound,
    longitude: Bound,
) -> Result<RectClass, H3CoverError> {
    rectangle_enclosure(query, [
        longitude.lo,
        latitude.lo,
        longitude.hi,
        latitude.hi,
    ])
}

/// Native outer-cell proofs are bounds; Unresolved is not leaf contact.
fn rectangle_enclosure(
    query: &mut SelectedQuery<'_>,
    bounds: [f64; 4],
) -> Result<RectClass, H3CoverError> {
    match query.rectangle_enclosure(bounds).map_err(native_error)? {
        RectangleCandidateClass::Outside => Ok(RectClass::Outside),
        RectangleCandidateClass::Interior => Ok(RectClass::Interior),
        RectangleCandidateClass::Unresolved => Ok(RectClass::Boundary),
    }
}

fn native_error(message: Vec<u8>) -> H3CoverError {
    H3CoverError::Native(GeometryErrorKind::native_message(message))
}

#[cfg(test)]
mod tests;
