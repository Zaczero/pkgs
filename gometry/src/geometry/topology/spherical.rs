//! Spherical semantic construction and transparent computational subdivision.
//!
//! The native builder owns noding and directed fragment provenance. Rust owns
//! interpretation, original source records, selected cells and publication.
//! Actual semantic contacts are encoded and re-admitted before native incidence.
//! Exact computational cuts retain carrier ancestry without adding snap targets;
//! ordinary membership and publication consume the unchanged semantic drawing.

mod atoms;
mod boundary;
mod cells;
mod convex;
mod coverage;
mod decomposition;
mod derived;
use decomposition::original::SpanNominations;
pub(in crate::geometry) use derived::DerivedSphericalDrawing;
mod diagram;
mod direct;
mod emission;
mod graph;
mod grid_cells;
pub(in crate::geometry) mod grid_recovery;
mod linework;
mod merge_fields;
pub(in crate::geometry) use merge_fields::resolve_merge_fields;
mod mapped;
mod points;
mod publication;
mod query;
mod representative;
mod retained_source;
pub(in crate::geometry) use retained_source::{
    OriginalWindowSite, RetainedSphericalSource, SphericalCarrierBounds, SphericalCarrierStation,
    SphericalWindowContact,
};
pub(crate) use retained_source::{SphericalRectangleQuery, SphericalRectangleSource};
mod scores;
mod selected_complex;
mod subdivision;
mod support;
mod support_view;
#[cfg(test)]
pub(crate) use support_view::SphericalWalkField;
pub(crate) use support_view::{
    CollapsedSphericalSource, SelectedSphericalSupport, SphericalLocationIndex,
    SphericalSourceLocation, SphericalSourceWalks, SphericalWalkPosition, SphericalWalkVisit,
};

impl crate::HeapSize for SphericalPointOperand {
    fn heap_bytes(&self) -> usize {
        match &self.0 {
            SphericalPointOperandInner::Direct(direct) => direct.heap_bytes(),
            SphericalPointOperandInner::Convex(shell) => shell.heap_bytes(),
            SphericalPointOperandInner::Original(original) => original
                .cells
                .heap_bytes()
                .saturating_add(original.rows.heap_bytes()),
        }
    }
}

#[cfg(test)]
mod tests;
mod validity;
pub(in crate::geometry) use validity::{
    spherical_repair_with_dimension, spherical_valid_ring_background,
    spherical_valid_ring_smaller_side,
};
mod windings;
mod world;

use std::borrow::Borrow;

pub(in crate::geometry) use cells::OriginalCells;
pub(crate) use coverage::SphericalCoverage;
pub(in crate::geometry) use coverage::{
    spherical_coverage_clean_zero_gap, spherical_coverage_invalid_edges,
    spherical_coverage_is_valid, spherical_coverage_members_are_valid, spherical_coverage_union,
};
pub(crate) use diagram::{SphericalDiagram, SphericalDiagramPiece};
pub(crate) use linework::{spherical_boundary, spherical_node, spherical_polygonize};
pub(in crate::geometry) use mapped::{admit_spherical, changes_spherical_chord};
pub(crate) use publication::site as spherical_site;
#[cfg(test)]
pub(in crate::geometry) use query::SphericalWindowQuery;
pub(crate) use representative::spherical_point_on_surface;
pub(in crate::geometry) use selected_complex::{OriginalMeshPatch, OriginalMeshSelection};
pub(crate) use selected_complex::{SelectedSphericalComplex, SphericalSourceSpan};
pub(crate) use subdivision::spherical_subdivide;
pub(crate) use validity::{
    spherical_is_ring, spherical_repair, spherical_self_intersections, spherical_simple,
    spherical_validity,
};

use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::sources::SourceCatalog;
use crate::geometry::{
    ChartMetric, CoordinateAxes, De9im, OverlayOp, Shape, SourceArcContext, TopologyDomain, overlay,
};
use crate::work::Work;

/// Charge one conservative ordered lookup at this size. Recovery and host
/// review use the same allowance for map, set and binary-search probes.
fn charge_lookup<W: Work>(len: usize, work: &mut W) -> Result<()> {
    // The count's bit width is at most usize::BITS, well within u32.
    work.charge_into_error(u64::from(len.bit_width().wrapping_add(1)))
}

/// Frame-specific spherical point-in-region index shared by independent readers.
pub(crate) struct SphericalPointOperand(SphericalPointOperandInner);

enum SphericalPointOperandInner {
    Direct(direct::DirectSphericalPointOperand),
    Convex(Box<convex::ConvexShell>),
    Original(Box<OriginalSphericalPointOperand>),
}

struct OriginalSphericalPointOperand {
    cells: cells::OriginalCells,
    rows: support::RowSupport,
    outside: Option<direct::OutsideWedge>,
}

impl SphericalPointOperand {
    pub(crate) fn build(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        if let Some(shell) = convex::ConvexShell::prepare(shape, frame)? {
            return Ok(Self(SphericalPointOperandInner::Convex(Box::new(shell))));
        }
        let sources = SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            std::iter::once(shape),
            CoordinateAxes::XY,
        )?;
        if let Some(direct) = direct::DirectSphericalPointOperand::from_sites(&sources)? {
            return Ok(Self(SphericalPointOperandInner::Direct(direct)));
        }
        let cells = cells::OriginalCells::build(sources)?;
        let rows = cells.support_cells().original_composition(false)?.rows;
        let outside = direct::OutsideWedge::build(shape, &cells, &rows)?;
        Ok(Self(SphericalPointOperandInner::Original(Box::new(
            OriginalSphericalPointOperand {
                cells,
                rows,
                outside,
            },
        ))))
    }

    pub(crate) fn frame(&self) -> GeographicFrame {
        match &self.0 {
            SphericalPointOperandInner::Direct(direct) => direct.frame(),
            SphericalPointOperandInner::Convex(_) => GeographicFrame::crs84(),
            SphericalPointOperandInner::Original(original) => {
                original.cells.sources.spherical_frame()
            },
        }
    }
}

/// Query-local nominations over a shared immutable operand. No query holds a
/// plan lock while classifying points or preparing a chart's search index.
pub(crate) struct PreparedSphericalPoints {
    operand: std::sync::Arc<SphericalPointOperand>,
    spans: SpanNominations,
}

impl PreparedSphericalPoints {
    #[cfg(test)]
    pub(crate) fn build(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        Ok(Self::from_operand(std::sync::Arc::new(
            SphericalPointOperand::build(shape, frame)?,
        )))
    }

    pub(crate) fn from_operand(operand: std::sync::Arc<SphericalPointOperand>) -> Self {
        Self {
            operand,
            spans: SpanNominations::default(),
        }
    }

    pub(crate) fn frame(&self) -> GeographicFrame {
        self.operand.frame()
    }

    pub(crate) fn location(
        &mut self,
        point: crate::geometry::Point,
    ) -> Result<crate::geometry::Loc> {
        match &self.operand.as_ref().0 {
            SphericalPointOperandInner::Direct(direct) => direct.location(point),
            SphericalPointOperandInner::Convex(shell) => shell.location(point),
            SphericalPointOperandInner::Original(original) => {
                if let Some(loc) = original.outside.as_ref().and_then(|w| w.location(point)) {
                    return Ok(loc);
                }
                original
                    .cells
                    .locate_row_point(&original.rows, 0, point, &mut self.spans)
            },
        }
    }

    /// Resolve an ordered group on original angular sites. A group error does
    /// not identify a row; callers with indexed errors must replay it.
    pub(crate) fn locations(
        &mut self,
        points: &[crate::geometry::Point],
    ) -> Result<Vec<crate::geometry::Loc>> {
        match &self.operand.as_ref().0 {
            SphericalPointOperandInner::Direct(direct) => direct.locations(points),
            SphericalPointOperandInner::Convex(shell) => {
                points.iter().map(|&p| shell.location(p)).collect()
            },
            SphericalPointOperandInner::Original(original) => {
                if let Some(wedge) = &original.outside {
                    return wedge.locations(
                        &original.cells,
                        &original.rows,
                        points,
                        &mut self.spans,
                    );
                }
                original
                    .cells
                    .locate_row_points(&original.rows, 0, points, &mut self.spans)
            },
        }
    }
}

/// Evaluate a binary spherical relation over settled original cells.
pub(crate) fn spherical_relate(
    left: &Shape,
    right: &Shape,
    frame: GeographicFrame,
) -> Result<De9im> {
    // Identically written support has the same cells on both sides, including
    // directed surface choices. Admit and settle it once; even on this path
    // the matrix must describe the actual interior, boundary and exterior.
    let same = left.equals_exact_impl::<false, false>(right, 0.0);
    let inputs = [left, right];
    let right_row = usize::from(!same);
    cells::OriginalCells::build(SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        inputs.into_iter().take(if same { 1 } else { 2 }),
        CoordinateAxes::XY,
    )?)?
    .relate(right_row)
}

/// Construct selected closed Boolean support without a second noder.
///
/// Strict mode rejects an output component that cannot retain a field requested
/// by its selected sources. Incident donor records remain eligible independently.
pub(crate) fn spherical_overlay<S: Borrow<Shape>, M: ChartMetric>(
    inputs: &[S],
    operation: OverlayOp,
    strict: bool,
    context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let refs = inputs.iter().map(Borrow::borrow).collect::<Vec<_>>();
    let axes = overlay::overlay_declared_axes(&refs, operation);
    if let [left, right] = refs.as_slice()
        && operation == OverlayOp::Intersection
        && axes == CoordinateAxes::XY
        && let TopologyDomain::Spherical(frame) = context.domain()
        && let Some(result) = convex::intersection(left, right, frame)?
    {
        return Ok(result);
    }
    let sources = SourceCatalog::collect(context.domain(), refs.iter().copied(), axes)?;
    let output = cells::OriginalCells::build(sources)?.overlay(operation, axes, strict, context)?;
    Ok(if output.is_empty() {
        overlay::empty_nary_overlay_shape(&refs, operation)
    } else {
        output
    })
}

/// Measure occupied spherical areal support on the supplied physical surface.
///
/// Collection polygons union before integration. Length and other occurrence-
/// weighted consumers retain their independent source traversal.
pub(crate) fn spherical_shape_area(
    metric: &impl ChartMetric,
    shape: &Shape,
    frame: GeographicFrame,
) -> Result<f64> {
    let cells = cells::OriginalCells::build(SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        std::iter::once(shape),
        CoordinateAxes::XY,
    )?)?;
    let rows = cells.support_cells().original_composition(false)?.rows;
    cells.row_area(&rows, 0, metric)
}

impl cells::OriginalCells {
    /// Measure the selected row in this atlas's face and span namespaces.
    fn row_area(
        &self,
        rows: &support::RowSupport,
        row: usize,
        metric: &impl ChartMetric,
    ) -> Result<f64> {
        scores::RegionScores::original(self)?.area(
            rows.boundary_spans(row),
            |face| rows.face(row, face),
            metric,
        )
    }
}
