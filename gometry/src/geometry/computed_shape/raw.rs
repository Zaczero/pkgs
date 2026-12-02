use super::{
    ComputedEdgeIntent, ComputedVertexIntent, CoordSeq, ExpansionBudget, GeographicFrame, Result,
    Shape, ShapeCountQuery, SourceArcContext, map_computed_shape_chains, publish_computed_chain,
    publish_native_computed_chain,
};

pub(crate) fn publish_raw_computed_shape(
    shape: &Shape,
    frame: GeographicFrame,
    operation: &'static str,
) -> Result<Shape> {
    let mut budget = ExpansionBudget::new(operation, "computed edges");
    budget.add(ShapeCountQuery::default().coordinates(shape)?)?;
    publish_raw_computed_shape_with_budget(shape, frame, &mut budget)
}

fn publish_raw_computed_shape_with_budget(
    shape: &Shape,
    frame: GeographicFrame,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    map_computed_shape_chains(shape, shape, |_, coords, closed| {
        publish_computed_chain(frame, coords, closed, budget, |_, start, end| {
            ComputedEdgeIntent::retained_binary64_pair(frame.longitude(), [start.x, end.x])
        })
    })
}

pub(crate) fn publish_raw_computed_shape_with_budget_and_context(
    shape: &Shape,
    frame: GeographicFrame,
    source_context: &SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    map_computed_shape_chains(shape, shape, |_, coords, closed| {
        let intent = |_, start: crate::geometry::Point, end: crate::geometry::Point| {
            ComputedEdgeIntent::retained_binary64_pair(frame.longitude(), [start.x, end.x])
        };
        let capture =
            crate::geometry::SourceArcCapture::for_output_axes(coords.axes(), source_context);
        publish_computed_chain_with_capture(frame, coords, closed, budget, &capture, intent)
    })
}

pub(crate) fn publish_raw_computed_shape_with_context(
    shape: &Shape,
    frame: GeographicFrame,
    operation: &'static str,
    source_context: &SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
) -> Result<Shape> {
    let mut budget = ExpansionBudget::new(operation, "computed edges");
    budget.add(ShapeCountQuery::default().coordinates(shape)?)?;
    publish_raw_computed_shape_with_budget_and_context(shape, frame, source_context, &mut budget)
}

fn publish_computed_chain_with_capture(
    frame: GeographicFrame,
    coordinates: &CoordSeq,
    closed_ring: bool,
    budget: &mut ExpansionBudget,
    source_capture: &crate::geometry::SourceArcCapture<'_, '_, crate::crs::GeodesicMetric>,
    edge_intent: impl Fn(
        usize,
        crate::geometry::Point,
        crate::geometry::Point,
    ) -> Result<ComputedEdgeIntent>,
) -> Result<Option<Vec<crate::geometry::Point>>> {
    match source_capture.context() {
        Some(source_context) => publish_native_computed_chain(
            frame,
            coordinates,
            closed_ring,
            budget,
            source_context,
            edge_intent,
            |_, _| ComputedVertexIntent::Canonical,
        ),
        None => publish_computed_chain(frame, coordinates, closed_ring, budget, edge_intent),
    }
}

pub(crate) fn publish_stored_computed_shape(
    shape: &Shape,
    frame: GeographicFrame,
    operation: &'static str,
) -> Result<Shape> {
    if let Shape::Point(point) = shape {
        return Ok(Shape::Point(
            frame
                .canonical_computed_point(*point)
                .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?,
        ));
    }
    let mut budget = ExpansionBudget::new(operation, "computed edges");
    budget.add(ShapeCountQuery::default().coordinates(shape)?)?;
    map_computed_shape_chains(shape, shape, |_, coords, closed| {
        publish_computed_chain(frame, coords, closed, &mut budget, |_, start, end| {
            ComputedEdgeIntent::retained_chart_connection(frame, [start.x, end.x])
        })
    })
}
