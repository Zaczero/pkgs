//! Retained original-group inputs and joint cross-Space coverage construction.
//!
//! Original groups own their native cells and records. Comparison and tile
//! drawings carry interval references into those groups; no emitted geometry
//! becomes another original source. Only a completed joint admission may become
//! a reusable coverage source.

use crate::geometry::space::Space;
mod accounts;
mod admission;
mod candidates;
mod comparison;
mod contacts;
mod grid;
mod input;
mod interface_cuts;
mod interfaces;
mod joint;
mod meridian;
mod neighborhoods;
mod position;
mod projection;
mod realization;
mod relation;
mod rendering;
mod shared;

pub(crate) use candidates::{CoverageBounds, CoverageCandidateGroup};
pub(in crate::geometry::space_conversion) use grid::JointTileAttempt;
pub(in crate::geometry::space_conversion) use input::CoverageBatch;

/// Owned result and the diagnostic handles of the actual completed invocation.
///
/// Handles survive coordinate failures and final request-guard errors. A Python
/// boundary applies its error and warning precedence after detached geometry
/// completes; no prepared template's execution state substitutes for an invocation
/// handle. Capture adapters retain logical-row errors through their own error type.
pub(crate) struct CoverageRun<T, E = crate::error::Error> {
    pub(crate) result: std::result::Result<T, E>,
    pub(crate) executions: Vec<crate::crs::TransformExecution>,
}

/// Immutable original capture retained while original-global comparison proceeds.
///
/// No tile can be rendered from this preparation. Only successful original
/// admission produces the owning retained source and its bound relationships.
pub(in crate::geometry::space_conversion) struct CoveragePreparation {
    originals: std::sync::Arc<input::CapturedCoverage>,
}

impl CoveragePreparation {
    /// Capture each original once, preserving missing rows, source axes and records.
    pub(in crate::geometry::space_conversion) fn capture(
        batches: Vec<CoverageBatch>,
        target: Space,
    ) -> crate::error::BatchResult<Self> {
        Ok(Self {
            originals: input::CapturedCoverage::capture(batches, target)?,
        })
    }

    /// Run complete original-pair admission before lending any render authority.
    ///
    /// `None` means the original comparison controller still has unimplemented
    /// source relationships. It is not empty coverage or permission to render;
    /// this preparation continues to own the unchanged original capture.
    /// Invalid originals and actual source/native errors retain their own errors.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion) fn try_admit_originals(
        &self,
        work: &mut crate::geometry::ExpansionBudget,
    ) -> crate::error::Result<Option<RetainedCoverageSource>> {
        self.try_admit_originals_observed(work).result
    }

    /// Original admission with diagnostics from every actual direct comparison.
    ///
    /// Pure source-law identity issuance creates no fabricated execution handle.
    /// Nonidentity comparisons retain the handles of their jointly held
    /// invocation, including when another pair or a final guard fails.
    pub(in crate::geometry::space_conversion) fn try_admit_originals_observed(
        &self,
        work: &mut crate::geometry::ExpansionBudget,
    ) -> CoverageRun<Option<RetainedCoverageSource>> {
        match admission::OriginalCoverageComparisons::new(&self.originals) {
            Ok(comparisons) => comparisons.exact_relations_observed(work),
            Err(error) => CoverageRun {
                result: Err(error),
                executions: Vec::new(),
            },
        }
    }
}

/// Immutable original-global coverage and its admitted interface directory.
///
/// The directory is created against these same shared originals; each held
/// tile attempt derives fresh stations from it.
pub(in crate::geometry::space_conversion) struct RetainedCoverageSource {
    originals: std::sync::Arc<input::CapturedCoverage>,
    interfaces: interface_cuts::OriginalInterfaceDirectory,
}

impl RetainedCoverageSource {
    /// Exact captured destination, including its declared model and epoch.
    pub(in crate::geometry::space_conversion) fn target(&self) -> &Space {
        &self.originals.target
    }

    /// Number of original logical slots, including missing and empty values.
    pub(in crate::geometry::space_conversion) fn len(&self) -> usize {
        self.originals.features.len()
    }
}
