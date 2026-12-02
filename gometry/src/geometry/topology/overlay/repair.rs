//! Chart repair admission and publication through the native quotient.

use crate::error::Result;
use crate::geographic::ScalarGeographicView;
use crate::geographic::lonlat::geographic_admission_error;
use crate::geometry::embedding_search::account::{EvaluationBudget, EvaluationOnly};
use crate::geometry::topology::q::{ExactGeographicTopology, RetainedQDrawing};
use crate::geometry::{RepairMethod, Shape, SourceArcContext, TopologyDomain};

/// Rebuild Chart areal support without reconstructing a Cartesian polygon and
/// attaching a geographic frame afterwards.
pub(in crate::geometry) fn repair_chart_regions(
    shape: &Shape,
    method: RepairMethod,
    context: &SourceArcContext<'_, '_>,
) -> Result<Shape> {
    let TopologyDomain::Chart(frame) = context.domain() else {
        unreachable!("Chart repair uses a Chart source context");
    };
    let view = ScalarGeographicView::try_new(frame, shape)
        .map_err(|issue| geographic_admission_error(&issue))?;
    let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view))?;
    let mut growth = topology.expansion_budget("repair", "computed edges");
    let mut evaluation = EvaluationBudget::new("repair", 0)?;
    let mut work = EvaluationOnly::new(&mut evaluation);
    let drawing = RetainedQDrawing::build(&topology, "repair", &mut work)?;
    drawing.charge_growth(&topology, &mut growth, &mut work)?;
    let repaired = drawing.repair_regions(&topology, method, shape.axes(), context, &mut work)?;
    Ok(if repaired.is_empty() {
        Shape::typed_empty(crate::geometry::GeometryKind::of(shape), shape.axes())
    } else {
        repaired
    })
}
