//! Labelled native coverage publication and literal storage receipts.
//!
//! One selected-layout traversal preserves all recipient interfaces. Original
//! attributes resolve by recipient row before the same native ports are frozen.

use std::sync::Arc;

use super::super::q::QRecipient;
use super::{GeographicCoverageAnalysis, GeographicCoverageFaceAssignment};
use crate::array::StreamingShapes;
use crate::error::Result;
use crate::geometry::embedding_completion::literals::{FlatLiteralLayout, LiteralAddress};
use crate::geometry::embedding_completion::storage::FrozenLiteralBuffers;
use crate::geometry::embedding_search::account::SearchAccount;
use crate::geometry::graph::{CellTopology as _, partition_layouts};
use crate::geometry::publication::{ProducerDrawingReceipt, StorageTarget};
use crate::geometry::storage::StorageLayout;
use crate::geometry::{
    ChartMetric, CoordinateAxes, GeometryErrorKind, GeometryKind, Shape, SourceArcContext,
    TopologyDomain,
};
use crate::work::Work;

impl GeographicCoverageAnalysis {
    pub(in crate::geometry) fn coverage_drawing_receipt<M: ChartMetric, A: SearchAccount>(
        &self,
        assignment: &GeographicCoverageFaceAssignment,
        source_axes: &[CoordinateAxes],
        context: &SourceArcContext<'_, '_, M>,
        target: StorageTarget,
        work: &mut A,
    ) -> Result<ProducerDrawingReceipt> {
        let drawing = self.admitted_drawing()?;
        if !matches!(context.domain(), TopologyDomain::Chart(frame) if frame == self.topology.sources.frame)
            || source_axes.len() != self.topology.sources.row_count
            || assignment.owners.len() != drawing.face_count()
        {
            return Err(GeometryErrorKind::Invalid(
                "coverage publication changed its admitted frame, rows or native faces".into(),
            )
            .into());
        }
        if target == StorageTarget::Groups
            || (target == StorageTarget::Scalar
                && assignment.owners.iter().flatten().any(|&row| row != 0))
        {
            return Err(GeometryErrorKind::Invalid(
                "coverage recipients do not match their scalar or array target".into(),
            )
            .into());
        }
        let row_count = if target == StorageTarget::Scalar {
            1
        } else {
            source_axes.len()
        };
        let pooled_axes = source_axes
            .iter()
            .fold(CoordinateAxes::XY, |axes, &row| axes.union(row));
        #[expect(
            clippy::indexing_slicing,
            reason = "array recipients and their output shapes preserve the admitted source row roster"
        )]
        let axes_at = |row: usize| {
            if target == StorageTarget::Scalar {
                pooled_axes
            } else {
                source_axes[row]
            }
        };
        let layouts = partition_layouts(drawing, &assignment.owners, row_count);
        let recipients = layouts
            .into_iter()
            .enumerate()
            .map(|(row, layout)| QRecipient {
                layout,
                axes: axes_at(row),
                strict: false,
                source_row: (target != StorageTarget::Scalar).then_some(row),
            })
            .collect();
        let shapes =
            drawing.emit_recipients(&self.topology, recipients, context.metric_access(), work)?;
        coverage_rows_receipt(
            target,
            shapes.into_iter(),
            |row, shape, _| {
                Ok(if shape.is_empty() {
                    Shape::typed_empty(GeometryKind::Polygon, axes_at(row))
                } else {
                    shape
                })
            },
            work,
        )
    }
}

/// Freeze row identity and literal metadata for finite, empty and Full results.
pub(super) fn coverage_rows_receipt<R, W: Work>(
    target: StorageTarget,
    rows: impl ExactSizeIterator<Item = R>,
    mut shape_at: impl FnMut(usize, R, &mut W) -> Result<Shape>,
    work: &mut W,
) -> Result<ProducerDrawingReceipt> {
    let count = rows.len();
    let mut writer = StreamingShapes::with_capacity(0, count);
    let mut scalar = None;
    let mut row_map = FlatLiteralLayout::with_capacity(count);
    let mut literals = Vec::new();
    for (logical_row, row) in rows.enumerate() {
        let shape = shape_at(logical_row, row, work)?;
        ProducerDrawingReceipt::capture_shape(
            &mut row_map,
            &mut literals,
            &shape,
            LiteralAddress {
                operation: 0,
                logical_row,
                group_row: None,
                value_row: None,
                output: 0,
            },
        )?;
        if target == StorageTarget::Scalar {
            scalar = Some(shape);
        } else {
            writer.try_push(shape)?;
        }
    }
    let buffers = if let Some(shape) = scalar {
        FrozenLiteralBuffers::flat_shape(shape, row_map)
    } else {
        let (storage, ..) = writer.finish_parts()?;
        FrozenLiteralBuffers::flat_rows(
            Arc::new(storage),
            None,
            StorageLayout::PresentOnly,
            row_map,
            work,
        )?
    };
    Ok(ProducerDrawingReceipt::new(buffers, literals))
}
