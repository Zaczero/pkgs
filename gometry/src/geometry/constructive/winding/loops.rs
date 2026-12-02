//! Native disk adapters for scalar buffers and footprint observations.

use super::{ExpansionBudget, Point, Result, Shape};
use crate::geometry::space::Space;

/// One ordinate-column loop of the raw offset linework.
pub(crate) type LoopColumns = (Vec<f64>, Vec<f64>);

/// Open CCW columns from the common checked metric-disk proposal.
pub(crate) fn circle_loop(
    center: Point,
    distance: f64,
    tolerance: Option<f64>,
    capacity: crate::geometry::ProposalCapacity<'_>,
) -> Result<LoopColumns> {
    use super::super::metric_disk::{DiskAccuracy, DiskPolicy, DiskRadius, propose_planar_disk};
    let radius = DiskRadius::from_parts(distance, 0)?;
    let accuracy = DiskAccuracy::new(tolerance, false)?;
    let polygon = propose_planar_disk(
        center,
        radius,
        accuracy,
        1.0,
        DiskPolicy::Inscribed,
        capacity.with_temporary_capacity(1),
    )?;
    let ring = polygon
        .shell()
        .expect("a finite plane disk has a boundary")
        .coords();
    let count = ring.len().wrapping_sub(1);
    Ok((
        ring.xs()
            .get(..count)
            .expect("the open ring omits closure")
            .to_vec(),
        ring.ys()
            .get(..count)
            .expect("the open ring omits closure")
            .to_vec(),
    ))
}

/// The buffer of a single point: the inscribed-circle polygon directly —
/// no arrangement work at all.
pub(crate) fn point_buffer(
    center: Point,
    distance: f64,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    use crate::geometry::constructive::metric_disk::{
        DiskAccuracy, DiskPolicy, DiskRadius, realize_metric_disk,
    };
    realize_metric_disk(
        center,
        DiskRadius::from_parts(distance, 0)?,
        &crate::crs::ResolvedMetric::COORDINATE,
        &Space::default(),
        DiskAccuracy::new(tolerance, false)?,
        DiskPolicy::Inscribed,
        budget,
    )
}
