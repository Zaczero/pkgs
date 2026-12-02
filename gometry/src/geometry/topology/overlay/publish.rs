//! Geographic construction, source-field evaluation and literal publication.

use super::super::linework::{DiagnosticKind, QDiagnosticLine, QProducer};
use super::super::q::{ExactGeographicTopology, QRecipient, RetainedQDrawing};
use crate::error::{ResourceError, Result};
use crate::geometry::embedding_search::account::{EvaluationBudget, EvaluationOnly, SearchAccount};
use crate::geometry::ordinates::SourceArcMetricAccess;
use crate::geometry::publication::{
    FinishedGeometry, PendingPublicationRow, ProducerDrawingReceipt, StorageTarget,
    finish_producer_drawing,
};
use crate::geometry::topology::exact::SourceRowId;
use crate::geometry::{CoordinateAxes, GeometryErrorKind, GeometryKind, OverlayOp, Shape};

/// Construct pooled linework and diagnostics from the one admitted native Q.
pub(super) fn construct_geographic_linework<M: crate::geometry::ChartMetric>(
    topology: &ExactGeographicTopology,
    producer: QProducer,
    diagnostics: bool,
    strict: bool,
    declared_axes: CoordinateAxes,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
    work: &mut impl SearchAccount,
) -> Result<(Shape, Vec<QDiagnosticLine>)> {
    let mut expansion_budget = topology.expansion_budget(producer.operation(), "computed edges");
    let drawing = RetainedQDrawing::build(topology, producer.operation(), work)?;
    drawing.charge_growth(topology, &mut expansion_budget, work)?;
    if matches!(producer, QProducer::Node) {
        let shape = drawing.emit_layout(
            topology,
            drawing.noded_layout(),
            declared_axes,
            strict,
            None,
            metric_access,
            work,
        )?;
        let shape = match shape {
            Shape::LineString(line) => Shape::multi_line_string(line.axes(), vec![line]),
            shape @ (Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..)) => {
                if shape.is_empty() {
                    Shape::typed_empty(GeometryKind::MultiLineString, declared_axes)
                } else {
                    shape
                }
            },
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        };
        return Ok((shape, Vec::new()));
    }
    let (layout, diagnostics) = drawing.linework_layout(
        topology,
        matches!(producer, QProducer::BuildArea),
        diagnostics,
        work,
    )?;
    let mut tags = Vec::with_capacity(diagnostics.len());
    let mut recipients = Vec::with_capacity(diagnostics.len().wrapping_add(1));
    recipients.push(QRecipient {
        layout,
        axes: declared_axes,
        strict,
        source_row: None,
    });
    for diagnostic in diagnostics {
        tags.push((diagnostic.kind, diagnostic.row));
        recipients.push(QRecipient {
            layout: diagnostic.layout,
            axes: declared_axes,
            strict,
            source_row: Some(diagnostic.row),
        });
    }
    let mut shapes = drawing
        .emit_recipients(topology, recipients, metric_access, work)?
        .into_iter();
    let output = shapes
        .next()
        .expect("native Q linework has its primary recipient");
    let mut diagnostics = Vec::with_capacity(tags.len());
    for ((kind, row), shape) in tags.into_iter().zip(shapes) {
        let Shape::LineString(line) = shape else {
            return Err(GeometryErrorKind::message(
                "native Q diagnostic curve did not produce one line",
            ));
        };
        let coordinates = if kind == DiagnosticKind::InvalidRing {
            let mut points = line.iter().collect::<Vec<_>>();
            points.push(*points.first().expect("diagnostic curve has an endpoint"));
            crate::geometry::CoordSeq::try_from_points(&points)?
        } else {
            line.as_coords().clone()
        };
        diagnostics.push(QDiagnosticLine {
            kind,
            source_row: SourceRowId(u32::try_from(row).map_err(|_| ResourceError::SizeOverflow)?),
            coordinates,
        });
    }
    Ok((output, diagnostics))
}

pub(in crate::geometry) fn exact_geographic_overlay<M: crate::geometry::ChartMetric>(
    topology: &ExactGeographicTopology,
    operation: OverlayOp,
    declared_axes: CoordinateAxes,
    strict: bool,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
) -> Result<Shape> {
    let (shape, _budget) =
        construct_geographic_overlay(topology, operation, declared_axes, strict, metric_access)?;
    finish_native_q_shape(topology, shape)?
        .into_scalar()
        .map(|(shape, _)| shape)
}

/// Nominate one shared quotient contact and publish operand-scoped fields.
pub(in crate::geometry) fn exact_geographic_contact_pair<M: crate::geometry::ChartMetric>(
    topology: &ExactGeographicTopology,
    axes: [CoordinateAxes; 2],
    metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
) -> Result<Option<(crate::geometry::Point, crate::geometry::Point)>> {
    let operation = "nearest_points";
    let mut budget = EvaluationBudget::new(operation, 0)?;
    let mut work = EvaluationOnly::new(&mut budget);
    crate::geometry::topology::q::OriginalChartSelection::new(
        topology,
        OverlayOp::Intersection,
        &mut work,
    )?
    .contact_pair(axes, metric, &mut work)
}

pub(in crate::geometry) fn exact_geographic_overlay_pending_row<M: crate::geometry::ChartMetric>(
    topology: &ExactGeographicTopology,
    operation: OverlayOp,
    declared_axes: CoordinateAxes,
    strict: bool,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
    logical_row: usize,
) -> Result<PendingPublicationRow> {
    let (shape, budget) =
        construct_geographic_overlay(topology, operation, declared_axes, strict, metric_access)?;
    finish_native_q_shape(topology, shape)?.into_pending_row(
        logical_row,
        budget,
        topology.publication_frame(),
    )
}

fn construct_geographic_overlay<M: crate::geometry::ChartMetric>(
    topology: &ExactGeographicTopology,
    operation: OverlayOp,
    declared_axes: CoordinateAxes,
    strict: bool,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
) -> Result<(Shape, EvaluationBudget)> {
    let mut budget = EvaluationBudget::new(operation.name(), 0)?;
    let embedding = {
        let mut preparation_work = EvaluationOnly::new(&mut budget);
        let mut expansion_budget = topology.expansion_budget(operation.name(), "computed edges");
        crate::geometry::topology::q::OriginalChartSelection::new(
            topology,
            operation,
            &mut preparation_work,
        )?
        .realize(
            operation,
            declared_axes,
            strict,
            metric_access,
            &mut expansion_budget,
            &mut preparation_work,
        )?
    };
    Ok((embedding, budget))
}

pub(in crate::geometry) fn exact_geographic_boundary<M: crate::geometry::ChartMetric>(
    topology: &ExactGeographicTopology,
    declared_axes: CoordinateAxes,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
) -> Result<Shape> {
    let (shape, _budget) = construct_geographic_boundary(topology, declared_axes, metric_access)?;
    finish_native_q_shape(topology, shape)?
        .into_scalar()
        .map(|(shape, _)| shape)
}

pub(in crate::geometry) fn exact_geographic_boundary_pending_row<
    M: crate::geometry::ChartMetric,
>(
    topology: &ExactGeographicTopology,
    declared_axes: CoordinateAxes,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
    logical_row: usize,
) -> Result<PendingPublicationRow> {
    let (shape, budget) = construct_geographic_boundary(topology, declared_axes, metric_access)?;
    finish_native_q_shape(topology, shape)?.into_pending_row(
        logical_row,
        budget,
        topology.publication_frame(),
    )
}

fn construct_geographic_boundary<M: crate::geometry::ChartMetric>(
    topology: &ExactGeographicTopology,
    declared_axes: CoordinateAxes,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
) -> Result<(Shape, EvaluationBudget)> {
    if topology.sources.row_count != 1 {
        return Err(GeometryErrorKind::Invalid(
            "an exact geographic boundary requires one source row".into(),
        )
        .into());
    }
    let mut budget = EvaluationBudget::new("geographic boundary", 0)?;
    let embedding = {
        let mut preparation_work = EvaluationOnly::new(&mut budget);
        let mut expansion_budget =
            topology.expansion_budget("geographic boundary", "computed edges");
        let drawing = RetainedQDrawing::build(topology, "boundary", &mut preparation_work)?;
        drawing.charge_growth(topology, &mut expansion_budget, &mut preparation_work)?;
        let layout = drawing.boundary_layout(topology, &mut preparation_work)?;
        let shape = drawing.emit_layout(
            topology,
            layout,
            declared_axes,
            false,
            Some(0),
            metric_access,
            &mut preparation_work,
        )?;
        if shape.is_empty() {
            Shape::typed_empty(GeometryKind::MultiLineString, declared_axes)
        } else {
            shape
        }
    };
    Ok((embedding, budget))
}

fn finish_native_q_shape(
    topology: &ExactGeographicTopology,
    shape: Shape,
) -> Result<FinishedGeometry> {
    finish_producer_drawing(
        ProducerDrawingReceipt::drawing(shape)?,
        topology.publication_frame().clone(),
        StorageTarget::Scalar,
    )
}
