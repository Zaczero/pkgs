//! Original-global coverage capture and request-bound tile completion.
//!
//! The region owner retains original topology, independent fields and joint
//! continuation state. This boundary exposes only an owning source and completed
//! grid rows to consumers outside represented conversion.

use super::super::RequestedImage;
use super::super::regions::{
    CoverageBatch, CoveragePreparation, JointTileAttempt, RetainedCoverageSource,
};
pub(crate) use super::super::regions::{CoverageBounds, CoverageCandidateGroup, CoverageRun};
use crate::error::{BatchError, ErrorKind, Result};
use crate::geometry::space::Space;
use crate::geometry::storage::ArrayRows;
use crate::geometry::{ExactRational, ExpansionBudget, Shape, TileGrid};

/// Admitted original coverage shared by repeated, independently framed tiles.
///
/// Input rows and their Spaces are captured together before tile visibility is
/// considered. Each render uses fresh request-bound stages on these originals;
/// neither an independently projected Shape nor a previous tile becomes a source.
pub(crate) struct TileCoverageSource {
    source: RetainedCoverageSource,
}

impl TileCoverageSource {
    /// Construct and admit one original-global polygonal coverage.
    ///
    /// Batches retain their own Spaces and logical missing/empty rows. Invalid
    /// originals and native failures are returned before any tile is rendered.
    pub(crate) fn capture(
        batches: Vec<(ArrayRows, Space)>,
        target: Space,
    ) -> CoverageRun<Self, BatchError> {
        let preparation = match CoveragePreparation::capture(
            batches
                .into_iter()
                .map(|(rows, space)| CoverageBatch { rows, space })
                .collect(),
            target,
        ) {
            Ok(preparation) => preparation,
            Err(error) => {
                return CoverageRun {
                    result: Err(error),
                    executions: Vec::new(),
                };
            },
        };
        let mut work = ExpansionBudget::for_input("MVTSource", "original comparison");
        let run = preparation.try_admit_originals_observed(&mut work);
        CoverageRun {
            result: run.result.map_err(BatchError::Batch).and_then(|source| {
                source.map(|source| Self { source }).ok_or_else(|| {
                    BatchError::Batch(incomplete("complete original-global source relationships"))
                })
            }),
            executions: run.executions,
        }
    }

    /// Number of original logical slots, including missing and typed-empty rows.
    pub(crate) fn len(&self) -> usize {
        self.source.len()
    }

    /// Captured target Space used by both nomination and joint rendering.
    pub(crate) fn target(&self) -> &Space {
        self.source.target()
    }

    /// Conservative target-native group bounds from the captured originals.
    ///
    /// Unknown groups remain eligible; no field or geometry admission follows
    /// from this nomination.
    pub(crate) fn candidate_bounds(&self) -> Result<Vec<CoverageCandidateGroup>> {
        self.source.candidate_bounds()
    }

    /// Complete one common grid, including every independently eligible field.
    ///
    /// `requested` is a target-native work window, not source-domain authority.
    /// The same held attempt applies all available continuation actions and
    /// checks its final guards before returning owned rows in original order.
    /// Unfinished work cannot escape as a completed or empty tile.
    pub(crate) fn prepare(
        &self,
        grid: &TileGrid,
        requested: &RequestedImage,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> CoverageRun<Vec<(Option<Shape>, bool)>> {
        self.source.with_grid_attempt_observed(
            grid,
            requested,
            buffer,
            clip,
            track_collapse,
            |attempt| {
                let missing = match attempt {
                    JointTileAttempt::Finished(rows) => return Ok(rows),
                    JointTileAttempt::NeedsProjection(_) => {
                        "original source placement on the held tile images"
                    },
                    JointTileAttempt::NeedsConstruction(_) => {
                        "joint point construction on the held tile images"
                    },
                    JointTileAttempt::SourceFeedback { .. } => {
                        "source correction after available geometry-changing actions"
                    },
                    JointTileAttempt::IncidenceFeedback(_) => {
                        "mixed incidence after available named source corrections"
                    },
                    JointTileAttempt::NeedsHosts { .. } => {
                        "complete original connected-face host correspondence"
                    },
                    JointTileAttempt::NeedsInterfaces { .. } => {
                        "complete retained interface realization"
                    },
                    JointTileAttempt::NeedsBackground(_) => {
                        "complete original Full target-background admission"
                    },
                };
                Err(incomplete(missing))
            },
        )
    }
}

fn incomplete(missing: &str) -> crate::error::Error {
    ErrorKind::IntegrationIncomplete {
        component: "retained coverage",
        missing: missing.into(),
    }
    .into()
}
