//! Publish periodic chart paths as literal planar wire drawings.

use crate::error::Result;
use crate::geographic::{ChartStep, EdgeDirection, GeographicFrame, Latitude};
use crate::geometry::space::Space;
use crate::geometry::{ChartMetric, GeometryErrorKind, Shape, SourceArcMetricAccess};

pub(crate) fn geographic_interchange_ready(shape: &Shape, frame: GeographicFrame) -> bool {
    let half = frame.longitude().half_period();
    let pole = frame.pole();
    let mut ready = true;
    shape.for_each_first_xy_point_run(|point| {
        ready &= point.x >= -half && point.x <= half && point.y >= -pole && point.y <= pole;
    });
    shape.for_each_vertex_pair(|start, end| {
        let span = (end.x - start.x).abs();
        ready &= span < half
            || (span.to_bits() == half.to_bits()
                && matches!(
                    frame.longitude().chart_step(start.x, end.x),
                    Ok(ChartStep::Shortest(EdgeDirection::HalfTurn(_)))
                ));
    });
    ready
}

pub(crate) fn geographic_interchange_drawing<M: ChartMetric>(
    shape: &Shape,
    frame: GeographicFrame,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
) -> Result<Shape> {
    if geographic_interchange_ready(shape, frame) {
        return Ok(shape.clone());
    }
    let drawing = shape.interchange_drawing_in_frame(frame, metric_access)?;
    let (drawing, _) = drawing.finish_scalar(Space::default())?.into_scalar()?;
    drawing.map_xy_with(|x, y| canonical_xy(x, y, frame))
}

#[expect(
    clippy::float_cmp,
    reason = "the positive seam spelling closes the east wire chart"
)]
fn canonical_xy(x: f64, y: f64, frame: GeographicFrame) -> Result<(f64, f64)> {
    let axis = frame.longitude();
    let x = if x == axis.half_period() {
        x
    } else {
        axis.canonicalize(x)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?
            .get()
    };
    let y = Latitude::try_new(frame, y)
        .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?
        .get();
    Ok((x, y))
}
