//! Coverage checks borrowing one canonical quotient and its original-row facts.
//!
//! Original Q occupancy owns inter-row comparisons, including known rows beside
//! rejected ones. Native encoding remains a publication/selected-edit phase.

use std::borrow::Borrow;

use super::super::q::{ExactGeographicTopology, RetainedQDrawing};
use super::{CoverageArea, GeographicCoverageAnalysis};
use crate::error::Result;
use crate::geographic::lonlat::geographic_admission_error;
use crate::geographic::{GeographicFrame, ScalarGeographicView};
use crate::geometry::{ExpansionBudget, Shape};
use crate::work::{Unmetered, Work};

pub(crate) fn analyze_geographic_coverage<S: Borrow<Shape>>(
    rows: &[S],
    frame: GeographicFrame,
    operation: &'static str,
) -> Result<GeographicCoverageAnalysis> {
    analyze_geographic_coverage_with_work(rows, frame, operation, &mut Unmetered)
}

pub(crate) fn analyze_geographic_coverage_with_work<S: Borrow<Shape>>(
    rows: &[S],
    frame: GeographicFrame,
    operation: &'static str,
    work: &mut impl Work,
) -> Result<GeographicCoverageAnalysis> {
    let mut views = Vec::with_capacity(rows.len());
    for row in rows {
        work.charge_into_error(1)?;
        views.push(
            ScalarGeographicView::try_new(frame, row.borrow())
                .map_err(|diagnostic| geographic_admission_error(&diagnostic))?,
        );
    }
    let mut expansion = ExpansionBudget::new(operation, "native chart coverage");
    let topology = ExactGeographicTopology::from_views_with_work_and_expansion_budget(
        frame,
        views.into_iter(),
        &mut expansion,
        work,
    )?;
    let issues = topology.row_validity_issues(rows)?;
    let invalid_source_edge_flags = topology.coverage_invalid_source_edges(&issues, work)?;
    if issues.iter().any(Option::is_some) {
        return Ok(GeographicCoverageAnalysis {
            topology,
            area: CoverageArea::Invalid {
                issues: issues.into_boxed_slice(),
                drawing: std::sync::OnceLock::new(),
                budget: expansion,
            },
            invalid_source_edge_flags,
            proximity_unresolved: false,
        });
    }
    let drawing = RetainedQDrawing::build(&topology, operation, work)?;
    drawing.charge_growth(&topology, &mut expansion, work)?;
    let support = drawing.row_support(&topology, work)?;
    Ok(GeographicCoverageAnalysis {
        topology,
        area: CoverageArea::Admitted { drawing, support },
        invalid_source_edge_flags,
        proximity_unresolved: false,
    })
}
