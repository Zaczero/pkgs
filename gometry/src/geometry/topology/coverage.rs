//! Coverage checks and edits over one canonical geographic quotient.
//!
//! Individually invalid rows retain raw incidence and source diagnostics.
//! Selected-area comparisons and publication borrow only admitted support;
//! rejected rows need a native drawing solely when diagnostics are requested.

use super::q::{ExactGeographicTopology, RetainedQDrawing};
use crate::error::Result;
use crate::geometry::Shape;
use crate::geometry::graph::forward_dart;
use crate::geometry::graph::support::RowSupport;
use crate::geometry::publication::ProducerDrawingReceipt;
use crate::geometry::storage::ValidityMask;
use crate::work::Work;

#[cfg(test)]
mod accounting_tests;
mod analysis;
#[cfg(test)]
mod emission_tests;
mod faces;
mod invalid_edges;
#[cfg(test)]
mod regions;
mod regions_emission;
mod simplification;
pub(crate) use simplification::{ChartCoverageInterface, ChartCoverageSimplification};
#[cfg(test)]
mod tests;

pub(crate) use analysis::{analyze_geographic_coverage, analyze_geographic_coverage_with_work};

pub(crate) struct GeographicCoverageAnalysis {
    pub(crate) topology: ExactGeographicTopology,
    area: CoverageArea,
    invalid_source_edge_flags: Vec<bool>,
    /// Requested proximity remains numerically unresolved; no boundary is invented.
    proximity_unresolved: bool,
}

/// Invalid rows retain genuine incidence and issues, but no asserted interiors.
enum CoverageArea {
    Admitted {
        drawing: RetainedQDrawing,
        support: RowSupport,
    },
    Invalid {
        issues: Box<[Option<crate::geometry::ValidationIssue>]>,
        /// Diagnostics alone need native serialization of the retained raw graph.
        drawing: std::sync::OnceLock<RetainedQDrawing>,
        budget: crate::geometry::ExpansionBudget,
    },
}

impl GeographicCoverageAnalysis {
    pub(crate) const fn individually_valid(&self) -> bool {
        matches!(self.area, CoverageArea::Admitted { .. })
    }

    fn admitted_support(&self) -> Result<&RowSupport> {
        match &self.area {
            CoverageArea::Admitted { support, .. } => Ok(support),
            CoverageArea::Invalid { issues, .. } => {
                debug_assert!(issues.iter().any(Option::is_some));
                Err(crate::geometry::GeometryErrorKind::message(
                    "coverage requires individually valid rows; repair invalid rows first",
                ))
            },
        }
    }

    fn admitted_drawing(&self) -> Result<&RetainedQDrawing> {
        self.admitted_support()?;
        let CoverageArea::Admitted { drawing, .. } = &self.area else {
            unreachable!("admitted support and drawing share one state")
        };
        Ok(drawing)
    }

    fn diagnostic_drawing(&self, work: &mut impl Work) -> Result<&RetainedQDrawing> {
        match &self.area {
            CoverageArea::Admitted { drawing, .. } => Ok(drawing),
            CoverageArea::Invalid {
                drawing, budget, ..
            } => drawing.get_or_try_init(|| {
                let drawing = RetainedQDrawing::build(&self.topology, budget.operation(), work)?;
                drawing.charge_growth(&self.topology, &mut budget.clone(), work)?;
                Ok(drawing)
            }),
        }
    }
    /// Add a boundary span to its issuing source recipient.
    #[expect(
        clippy::indexing_slicing,
        reason = "the row comes from the topology's original support, which sizes this bank"
    )]
    fn add_proximity_span(spans: &mut [Vec<usize>], row: usize, span: usize) {
        spans[row].push(span);
    }

    /// Record a proximity violation on an original source edge.
    #[expect(
        clippy::indexing_slicing,
        reason = "the flag bank covers the entire original edge census"
    )]
    fn mark_invalid_edge(&mut self, edge: usize) {
        self.invalid_source_edge_flags[edge] = true;
    }

    /// Measure unmatched native interfaces using the selected physical surface.
    ///
    /// Curves, endpoint identities and diagnostic recipients are read from this
    /// existing drawing. Metric choice never changes original source-row IDs.
    pub(crate) fn check_proximity(
        &mut self,
        width: f64,
        measurement: &crate::geometry::CoverageMetricAccess<'_>,
        work: &mut impl Work,
    ) -> Result<()> {
        use crate::geometry::distance::{
            BoundaryProximity, CoverageLinearBoundary, CoverageLinearCurve, boundary_proximity,
        };
        use crate::geometry::graph::CellTopology as _;
        if width == 0.0 {
            return Ok(());
        }
        let mut spans = vec![Vec::new(); self.topology.sources.row_count];
        match &self.area {
            CoverageArea::Admitted { support, .. } => {
                for (span, cell) in support.spans.iter().enumerate() {
                    if support.sets.count(cell.boundary) == 1 {
                        let row = support.sets.first(cell.boundary).expect("one boundary row");
                        Self::add_proximity_span(&mut spans, row, span);
                    }
                }
            },
            CoverageArea::Invalid { issues, .. } => {
                let boundary_rows = self.topology.coverage_span_boundary_rows(issues, work)?;
                let mut known = boundary_rows
                    .iter()
                    .filter(|rows| rows.len() == 1)
                    .flatten()
                    .copied()
                    .collect::<Vec<_>>();
                known.sort_unstable();
                known.dedup();
                if known.len() < 2 {
                    return Ok(());
                }
                let drawing = self.diagnostic_drawing(work)?;
                let mut owners = Vec::new();
                for span in 0..drawing.span_count() {
                    owners.clear();
                    for original in drawing.original_spans(span) {
                        owners.extend_from_slice(
                            boundary_rows
                                .get(original)
                                .expect("same-owner original Q span"),
                        );
                    }
                    owners.sort_unstable();
                    owners.dedup();
                    if let &[row] = owners.as_slice() {
                        Self::add_proximity_span(&mut spans, row, span);
                    }
                }
            },
        }
        if spans.iter().filter(|row| !row.is_empty()).count() < 2 {
            return Ok(());
        }
        let crate::crs::ResolvedMetric::Geodesic(selected) = measurement()? else {
            return Err(crate::geometry::GeometryErrorKind::message(
                "Chart coverage requires physical measurement",
            ));
        };
        selected.ensure_measuring_surface()?;
        let metric = selected.unit_surface();
        let drawing = self.diagnostic_drawing(work)?;
        let curves = spans
            .iter()
            .map(|spans| {
                spans
                    .iter()
                    .map(|&span| {
                        Ok(CoverageLinearBoundary {
                            curve: CoverageLinearCurve::Chart(faces::retained_edge(
                                self, span, work,
                            )?),
                            nodes: drawing.span_nodes(span).map(|node| node as usize),
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let proximity = boundary_proximity(&curves, width / selected.geodesic.a, &metric)?;
        let mut near_edges = Vec::new();
        let mut unresolved = false;
        for (row, (spans, outcomes)) in spans.into_iter().zip(proximity).enumerate() {
            for (span, outcome) in spans.into_iter().zip(outcomes) {
                match outcome {
                    BoundaryProximity::Clear => {},
                    BoundaryProximity::Unresolved => unresolved = true,
                    BoundaryProximity::Near => {
                        let dart = forward_dart(span);
                        for binding in drawing.span_bindings(&self.topology, dart) {
                            let edge = binding.owner().source_edge;
                            if self.topology.sources.active_edge(edge).row.0 as usize == row {
                                near_edges.push(edge.0 as usize);
                            }
                        }
                    },
                }
            }
        }
        for edge in near_edges {
            self.mark_invalid_edge(edge);
        }
        self.proximity_unresolved |= unresolved;
        Ok(())
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.individually_valid()
            && !self.proximity_unresolved
            && self
                .invalid_source_edge_flags
                .iter()
                .all(|invalid| !invalid)
            && !self.has_overlapping_faces()
    }

    pub(crate) fn invalid_source_shapes(&self, work: &mut impl Work) -> Result<Vec<Shape>> {
        invalid_edges::project_shapes(self, work)
    }

    pub(in crate::geometry) fn invalid_edges_drawing_receipt(
        &self,
        missing: Option<ValidityMask>,
        work: &mut impl Work,
    ) -> Result<ProducerDrawingReceipt> {
        invalid_edges::producer_drawing_receipt(self, missing, work)
    }

    #[cfg(test)]
    pub(crate) fn has_shared_boundary(&self) -> bool {
        let CoverageArea::Admitted { support, .. } = &self.area else {
            return false;
        };
        support
            .spans
            .iter()
            .any(|span| support.sets.count(span.boundary) > 1)
    }
}

pub(crate) struct GeographicCoverageFaceAssignment {
    pub(crate) owners: Vec<Option<usize>>,
}
