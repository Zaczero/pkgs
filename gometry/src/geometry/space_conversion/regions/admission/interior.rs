//! Actual selected-face input witnesses for source-domain admission.
//!
//! A failed finite input is actionable only after its complete rounding cell
//! has positive-dimensional overlap with the current selected source face.

use super::{RegionSource, Result, SpaceCoordinateRequest};
use crate::geometry::graph::{CellSelection, CellTopology as _, try_forward_dart};
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::{Bounds, ExactRational, Point};

/// Whether a failed local witness needs the complete stratum restriction.
#[derive(Clone, Copy)]
enum WitnessScope {
    /// Whole-source search may leave candidates without a local witness pending.
    Whole,
    /// Grid strata retain the complete exact source-restriction fallback.
    Stratum,
}

/// Observe locally witnessed selected-face inputs inside a finite Cartesian box.
///
/// Candidates without an incident-edge witness stay unresolved; this does not
/// prove that an unobserved interior or the rest of the box is admitted.
pub(super) fn observe_selected_interior_in_bounds<C: RegionSource>(
    source: &C,
    selection: &CellSelection,
    bounds: Bounds,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<()> {
    let values = [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()];
    if !values.into_iter().all(f64::is_finite) {
        return Ok(());
    }
    observe_selected_interior(
        source,
        selection,
        values.map(ExactRational::from_f64),
        |point| {
            bounds.minx() <= point.x
                && point.x <= bounds.maxx()
                && bounds.miny() <= point.y
                && point.y <= bounds.maxy()
        },
        coordinates,
        WitnessScope::Whole,
    )
}

/// Observe real selected-face inputs in a source stratum, respecting native ties.
///
/// Callers supply a Cartesian source and held Cartesian-source request, so
/// finite nominations enter its literal coordinate sheet. A success is not a
/// domain proof. A failure propagates only after an exact source restriction
/// establishes positive-dimensional overlap of its input-rounding cell with a
/// selected open face.
pub(super) fn observe_selected_interior_in_stratum<C: RegionSource>(
    source: &C,
    selection: &CellSelection,
    stratum: [ExactRational; 4],
    contains_input: impl Fn(Point) -> bool,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<()> {
    observe_selected_interior(
        source,
        selection,
        stratum,
        contains_input,
        coordinates,
        WitnessScope::Stratum,
    )
}

/// Evaluate nominated cells using the required source-relevance proof.
fn observe_selected_interior<C: RegionSource>(
    source: &C,
    selection: &CellSelection,
    mut stratum: [ExactRational; 4],
    contains_input: impl Fn(Point) -> bool,
    coordinates: &SpaceCoordinateRequest<'_>,
    scope: WitnessScope,
) -> Result<()> {
    // Native Cartesian vertices are finite; the virtual overflow midpoint is
    // not itself a source position or a usable floating candidate filter.
    let finite_min = ExactRational::from_f64(-f64::MAX);
    let finite_max = ExactRational::from_f64(f64::MAX);
    for bound in &mut stratum {
        if bound.try_cmp(&finite_min)?.is_lt() {
            *bound = finite_min.clone();
        } else if bound.try_cmp(&finite_max)?.is_gt() {
            *bound = finite_max.clone();
        }
    }
    let restricted =
        super::super::window::WindowSource::build_exact_window(source, stratum.clone(), selection)?;
    let selected = restricted.selection();
    let mut face_nodes = vec![false; restricted.node_count()];
    for span in 0..restricted.span_count() {
        let dart = try_forward_dart(span)?;
        if selected.face_selected(restricted.left_face(dart) as usize)
            || selected.face_selected(restricted.left_face(dart ^ 1) as usize)
        {
            for node in restricted.span_nodes(span) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the restricted span issues endpoints in this restricted node census"
                )]
                let incident = &mut face_nodes[node as usize];
                *incident = true;
            }
        }
    }
    let mut candidates = Vec::new();
    for (node, incident) in face_nodes.into_iter().enumerate() {
        if !incident {
            continue;
        }
        let node = u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        let [x, y] = restricted.source_exact_site(node)?;
        let x = x.round()?;
        let y = y.round()?;
        for x in [x.next_down(), x, x.next_up(), if x == 0.0 { -x } else { x }] {
            for y in [y.next_down(), y, y.next_up(), if y == 0.0 { -y } else { y }] {
                if x.is_finite() && y.is_finite() {
                    candidates.push(((x.to_bits(), y.to_bits()), node));
                }
            }
        }
    }
    candidates.sort_unstable();
    candidates.dedup();
    for group in candidates.chunk_by(|a, b| a.0 == b.0) {
        let &((x, y), _) = group.first().expect("candidate groups are nonempty");
        let x = f64::from_bits(x);
        let y = f64::from_bits(y);
        let point = Point::new_raw_xy(x, y);
        if !contains_input(point) {
            continue;
        }
        let [minx, maxx] = signed_input_cell(x)?;
        let [miny, maxy] = signed_input_cell(y)?;
        let mut limits = [minx, miny, maxx, maxy];
        if matches!(scope, WitnessScope::Stratum) {
            let [min_x, min_y, max_x, max_y] = &mut limits;
            let [left, bottom, right, top] = &stratum;
            for (lo, hi, floor, ceiling) in
                [(min_x, max_x, left, right), (min_y, max_y, bottom, top)]
            {
                if lo.try_cmp(floor)?.is_lt() {
                    *lo = floor.clone();
                }
                if hi.try_cmp(ceiling)?.is_gt() {
                    *hi = ceiling.clone();
                }
            }
        }
        let mut witnessed = false;
        for &(_, node) in group {
            if selected_edge_enters_cell(&restricted, selected, node, &limits)? {
                witnessed = true;
                break;
            }
        }
        if !witnessed {
            if matches!(scope, WitnessScope::Whole) {
                continue;
            }
            let candidate =
                super::super::window::WindowSource::build_exact_window(source, limits, selection)?;
            if !candidate.selection().faces.iter().any(|selected| *selected) {
                continue;
            }
        }
        coordinates
            .observe_source_execution(point)?
            .into_outcome()?;
    }
    Ok(())
}

/// A selected face adjacent to an edge entering an open cell enters that cell.
fn selected_edge_enters_cell<C: RegionSource>(
    source: &C,
    selection: &CellSelection,
    node: u32,
    limits: &[ExactRational; 4],
) -> Result<bool> {
    for dart in source.incident_darts(node) {
        let span = (dart / 2) as usize;
        if !selection.has_incident_area(source, span) {
            continue;
        }
        let [a, b] = source.span_nodes(span);
        let [ax, ay] = source.source_exact_site(a)?;
        let [bx, by] = source.source_exact_site(b)?;
        let a = ExactChartPoint { x: ax, y: ay };
        let b = ExactChartPoint { x: bx, y: by };
        let Some([low, high]) = super::super::window::clip([&a, &b], limits)? else {
            continue;
        };
        if !low.try_cmp(&high)?.is_lt() {
            continue;
        }
        let middle = low
            .try_add(&high)?
            .try_product(&ExactRational::from_f64(0.5))?;
        let x =
            a.x.try_add(&b.x.try_subtract(&a.x)?.try_product(&middle)?)?;
        let y =
            a.y.try_add(&b.y.try_subtract(&a.y)?.try_product(&middle)?)?;
        if x.try_cmp(&limits[0])?.is_gt()
            && x.try_cmp(&limits[2])?.is_lt()
            && y.try_cmp(&limits[1])?.is_gt()
            && y.try_cmp(&limits[3])?.is_lt()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Complete exact input-rounding cell for one finite native bit pattern.
pub(super) fn signed_input_cell(value: f64) -> Result<[ExactRational; 2]> {
    let [low, high] = crate::crs::binary64_cell(value)?;
    // Positive-dimensional overlap must lie on the matching side of zero to
    // prove its sign bit, which native execution is allowed to distinguish.
    Ok(if value != 0.0 {
        [low, high]
    } else if value.is_sign_negative() {
        [low, ExactRational::zero()]
    } else {
        [ExactRational::zero(), high]
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{ExpansionBudget, OriginalSource, TopologyDomain};

    #[test]
    fn local_edge_witness_requires_open_rounding_cell_overlap() {
        let shape = crate::io::parse_wkt("POLYGON((1 1,2 1,2 2,1 2,1 1))").unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "local face witness"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let node = (0..source.node_count())
            .find(|&node| {
                let point = source.node(node as u32);
                crate::geometry::same_point(point, crate::geometry::XY::new(1.0, 1.0))
            })
            .expect("the selected face has its original corner") as u32;
        let selection = source.conversion_selection();
        let [low, high] = signed_input_cell(1.0).unwrap();
        assert!(
            selected_edge_enters_cell(source.as_ref(), &selection, node, &[
                low.clone(),
                low,
                high.clone(),
                high
            ],)
            .unwrap()
        );
        assert!(
            !selected_edge_enters_cell(
                source.as_ref(),
                &selection,
                node,
                &[3.0, 3.0, 4.0, 4.0].map(ExactRational::from_f64),
            )
            .unwrap()
        );
    }
}
