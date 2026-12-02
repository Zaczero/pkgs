//! Joint held source stages and their common grid/field correspondence.
//!
//! Target paths and final eligible fields finish inside the same joint request.
//! This is the grid phase of coverage construction: original-global validity and
//! cross-group interface sampling remain with the enclosing coverage controller.

use std::collections::BTreeSet;
use std::ops::Range;

use super::super::field_interest::FieldDemand;
use super::super::sampling::SourcePositionBounds;
use super::super::source_location::{
    OriginalGeometryLocation, OriginalNativeDomain, OriginalSampleSet, SourceCutAdmission,
};
use super::super::tile::{PolygonGridBindings, PolygonGridInput};
use super::super::{
    PreparedGeometryReadback, PreparedTileRegion, RequiredAdmission, select_region_source,
};
use super::accounts::PooledSourceAccounts;
use super::input::{CapturedCoverage, CoverageFeature, CoverageGroup};
use super::interface_cuts::InterfaceSamples;
use crate::crs::{GeodesicMetric, SpaceCoordinateTransform};
use crate::error::Result;
use crate::geometry::embedding_completion::admission::KnownIncidenceProblem;
use crate::geometry::embedding_completion::mapped::ChordFraction;
use crate::geometry::embedding_completion::rounding::{KnownPlanarCells, PlanarInputCells as _};
use crate::geometry::graph::forward_dart;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::space_conversion::regions::source_location::SurvivingNativeSpan;
use crate::geometry::space_conversion::{ConversionPrecision, RequestedImage};
use crate::geometry::tile_grid::{
    CoverageEligibilityPath, CoveragePolygonPaths, GridFeatureBudgets, GridSourceEdge,
    GridSourceVisit, RoutedGridGeometry,
};
use crate::geometry::{ExactRational, ExpansionBudget, Shape, SourceArcContext, TileGrid};

mod axis_inputs;
mod background;
mod chart_hosts;
mod host_domains;
mod rotations;

/// A live original group with its actual request-borrowed source correspondence.
struct TileGroup<'source, 'pass, 'request> {
    /// Immutable original geometry and native-to-global row directory.
    group: &'source CoverageGroup,
    /// The same held operation that prepared this stage, retained across retries.
    request: &'pass crate::crs::SpaceCoordinateRequest<'request>,
    /// Current source view and sampling setup on this actual request.
    stage: PreparedTileRegion<'pass, 'request>,
    /// This stage's source costs, independent of its next global-account loan.
    accounts: PooledSourceAccounts<'source>,
}

/// Current geometry and read views, all in the source stages' capture order.
#[derive(Clone, Copy)]
struct RenderInputs<'input, 'current> {
    readbacks: &'input [PreparedGeometryReadback<'current>],
    domains: &'input [OriginalNativeDomain<'current>],
    geometry: &'input [bool],
}

/// Readback and domain for the same current source stage, even if excluded.
#[derive(Clone, Copy)]
struct RenderInput<'input, 'current> {
    readback: &'input PreparedGeometryReadback<'current>,
    domain: &'input OriginalNativeDomain<'current>,
    has_geometry: bool,
}

impl<'input, 'current> RenderInputs<'input, 'current> {
    #[expect(
        clippy::indexing_slicing,
        reason = "all inputs are produced in joint source group order"
    )]
    const fn at(self, group: usize) -> RenderInput<'input, 'current> {
        RenderInput {
            readback: &self.readbacks[group],
            domain: &self.domains[group],
            has_geometry: self.geometry[group],
        }
    }
}

/// The complete set of tile stages inside one joint request attempt.
///
/// The loan cannot escape `with_grid_stages`. Source/controller work must
/// establish the common interface sampling before consuming the grid phase.
pub(super) struct JointTileStages<'source, 'pass, 'request, 'budget> {
    /// The immutable owner of every group and original ID used in this attempt.
    originals: &'source CapturedCoverage,
    /// Actual downward tile frame, applied by the existing sampling owner.
    grid: &'pass TileGrid,
    /// All source groups, retaining capture order and their own source namespaces.
    groups: Vec<TileGroup<'source, 'pass, 'request>>,
    /// One available finite background action on these same held operations.
    background: Option<background::BackgroundPreparation<'pass>>,
    /// Invocation-wide logical-row accounts, retained across discarded attempts.
    budgets: &'budget mut [Option<ExpansionBudget>],
}

/// Source sequence completion, independent of all-map common-XY admission.
pub(super) enum JointSourceSampling<'source, 'pass, 'request, 'budget> {
    Synchronized(JointTileStages<'source, 'pass, 'request, 'budget>),
    NeedsProjection(PendingJointTileStages<'source, 'pass, 'request, 'budget>),
    NeedsConstruction(PendingJointTileStages<'source, 'pass, 'request, 'budget>),
}

/// One source-synchronization result tied to its exact sampled intent schedule.
/// Inspection may borrow either half; construction consumes the pair.
struct PreparedJointStations<'source, 'pass, 'request, 'budget, 'directory> {
    stages: JointSourceSampling<'source, 'pass, 'request, 'budget>,
    samples: InterfaceSamples<'directory>,
}

/// Result of routing bounded members under the same held operations.
pub(super) enum JointGridFinish<'source, 'pass, 'request, 'budget> {
    /// Completed logical rows, ready to escape the enclosing request guard.
    Finished(Vec<(Option<Shape>, bool)>),
    /// A genuine Full/background member still needs its owning continuation.
    ///
    /// Every current stage and the cumulative original-row budgets remain
    /// borrowed by the same request scope.
    NeedsBackground {
        stages: JointTileStages<'source, 'pass, 'request, 'budget>,
        /// Actual source-group ordinal that returned an undivided member.
        group: usize,
    },
}

/// Completion or the exact checked drawing still requiring a same-image action.
pub(super) enum CheckedGridFinish<'source, 'pass, 'request, 'budget, 'directory> {
    /// All selected rows have passed the common grid and original field visits.
    Finished(Vec<(Option<Shape>, bool)>),
    /// Named host evidence remains unresolved or conflicts with this drawing.
    NeedsHosts {
        drawing: JointRenderDrawing<'source, 'pass, 'request, 'budget, 'directory>,
        check: RenderHostCheck,
    },
    /// Whole-interface admission remains owed for the named relationships.
    NeedsInterfaces {
        drawing: JointRenderDrawing<'source, 'pass, 'request, 'budget, 'directory>,
        relationships: Vec<super::rendering::RenderRelationship>,
    },
    /// Full/background continuation retains the checked drawing and its stages.
    NeedsBackground(PendingBackground<'source, 'pass, 'request, 'budget, 'directory>),
}

/// One held tile attempt through source, mixed drawing and final field routing.
///
/// Every unfinished variant owns its actual current source images and station
/// directory inside the same request scope. Only finished rows may escape it.
pub(in crate::geometry::space_conversion) enum JointTileAttempt<
    'source,
    'pass,
    'request,
    'budget,
    'directory,
> {
    /// Every live row and independently eligible field completed on the common grid.
    Finished(Vec<(Option<Shape>, bool)>),
    /// A named original source use still needs placement on the held images.
    NeedsProjection(PendingPointConstruction<'source, 'pass, 'request, 'budget, 'directory>),
    /// The current source uses still need a common point construction.
    NeedsConstruction(PendingPointConstruction<'source, 'pass, 'request, 'budget, 'directory>),
    /// A source check applied or stalled on named feedback before point admission.
    SourceFeedback {
        pending: PendingPointConstruction<'source, 'pass, 'request, 'budget, 'directory>,
        progress: Vec<(usize, super::super::RefinementProgress)>,
    },
    /// The mixed drawing exposed incidence that needs a source-owned correction.
    IncidenceFeedback(PendingMixedIncidence<'source, 'pass, 'request, 'budget, 'directory>),
    /// The current mixed faces do not yet establish all original host germs.
    NeedsHosts {
        drawing: JointRenderDrawing<'source, 'pass, 'request, 'budget, 'directory>,
        check: RenderHostCheck,
    },
    /// Named original relationships still need whole-interface realization.
    NeedsInterfaces {
        drawing: JointRenderDrawing<'source, 'pass, 'request, 'budget, 'directory>,
        relationships: Vec<super::rendering::RenderRelationship>,
    },
    /// An undivided Full member still needs actual target-background admission.
    NeedsBackground(PendingBackground<'source, 'pass, 'request, 'budget, 'directory>),
}

/// An actual undivided source member and the checked drawing it suspended.
pub(in crate::geometry::space_conversion) struct PendingBackground<
    'source,
    'pass,
    'request,
    'budget,
    'directory,
> {
    drawing: JointRenderDrawing<'source, 'pass, 'request, 'budget, 'directory>,
    /// Group nominated by the supplying original-polygon collector.
    group: usize,
}

impl JointTileAttempt<'_, '_, '_, '_, '_> {
    /// Continue source feedback while the actual mixed drawing changes.
    ///
    /// Named native host germs, incidence conflicts and qualified interface
    /// realization route only actual current intervals to the same source owner.
    /// Unavailable whole-map/input-bank laws, source placement and background
    /// duties keep their held owners. Cut nominations without changed geometry
    /// never drive another mixed-drawing pass.
    pub(in crate::geometry::space_conversion) fn continue_ready(
        mut self,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<Self> {
        loop {
            self = match self {
                Self::IncidenceFeedback(pending) => match pending.refine()? {
                    MixedIncidenceContinuation::DrawingChanged(point) => {
                        point.finish(buffer, clip, track_collapse)?
                    },
                    MixedIncidenceContinuation::NeedsProjection(pending) => {
                        Self::NeedsProjection(pending)
                    },
                    MixedIncidenceContinuation::NeedsConstruction(pending) => {
                        Self::NeedsConstruction(pending)
                    },
                    MixedIncidenceContinuation::Stalled(pending) => {
                        return Ok(Self::IncidenceFeedback(pending));
                    },
                },
                Self::SourceFeedback { pending, progress }
                    if progress
                        .iter()
                        .any(|(_, progress)| progress.geometry_changed()) =>
                {
                    pending.retry()?.finish(buffer, clip, track_collapse)?
                },
                state @ (Self::NeedsProjection(_) | Self::NeedsConstruction(_)) => {
                    let (pending, was_projection) = match state {
                        Self::NeedsProjection(pending) => (pending, true),
                        Self::NeedsConstruction(pending) => (pending, false),
                        Self::Finished(_)
                        | Self::SourceFeedback { .. }
                        | Self::IncidenceFeedback(_)
                        | Self::NeedsHosts { .. }
                        | Self::NeedsInterfaces { .. }
                        | Self::NeedsBackground(_) => {
                            unreachable!("this arm only accepts pending point states")
                        },
                    };
                    let (pending, admission) = pending.insert_available_station()?;
                    let changed = admission.as_ref().is_some_and(|admission| match admission {
                        SourceCutAdmission::Admitted(progress)
                        | SourceCutAdmission::NeedsProjection(progress)
                        | SourceCutAdmission::NeedsConstruction(progress) => {
                            progress.geometry_changed()
                        },
                    });
                    if changed {
                        pending.retry()?.finish(buffer, clip, track_collapse)?
                    } else {
                        // Even after this group advances, another group may owe placement.
                        let needs_projection = was_projection
                            || matches!(admission, Some(SourceCutAdmission::NeedsProjection(_)));
                        return Ok(if needs_projection {
                            Self::NeedsProjection(pending)
                        } else {
                            Self::NeedsConstruction(pending)
                        });
                    }
                },
                Self::NeedsHosts { drawing, check } => {
                    let problem = match &check {
                        RenderHostCheck::Conflict { germ } => {
                            Some(MixedIncidenceProblem::Host { germ: *germ })
                        },
                        RenderHostCheck::Unresolved(germs) if !germs.is_empty() => {
                            Some(MixedIncidenceProblem::Hosts {
                                germs: germs.clone(),
                            })
                        },
                        RenderHostCheck::FaceConflict { edges } if !edges.is_empty() => {
                            Some(MixedIncidenceProblem::FaceInputs {
                                edges: edges.clone(),
                            })
                        },
                        RenderHostCheck::FaceConflict { .. }
                        | RenderHostCheck::Unresolved(_)
                        | RenderHostCheck::Consistent => None,
                    };
                    let Some(problem) = problem else {
                        return Ok(Self::NeedsHosts { drawing, check });
                    };
                    let JointRenderDrawing { source, inputs, .. } = drawing;
                    Self::IncidenceFeedback(PendingMixedIncidence {
                        source,
                        problem,
                        inputs,
                    })
                },
                Self::NeedsInterfaces {
                    drawing,
                    relationships,
                } => {
                    let (corrections, station) = {
                        let domains = drawing.source.stages.original_domains()?;
                        let readbacks = drawing.source.stages.original_readbacks();
                        let geometry = domains
                            .iter()
                            .map(|domain| !domain.excludes_all_geometry())
                            .collect::<Vec<_>>();
                        let mut corrections = Vec::new();
                        let mut station = None;
                        for &relationship in &relationships {
                            if drawing.source.stages.common_axis_render_map(
                                RenderInputs {
                                    readbacks: &readbacks,
                                    domains: &domains,
                                    geometry: &geometry,
                                },
                                &drawing.source.samples,
                                relationship,
                                &mut station,
                            )? {
                                corrections.push(relationship);
                            }
                            if station.is_some() {
                                break;
                            }
                        }
                        (corrections, station)
                    };
                    if let Some((group, station)) = station {
                        let JointRenderDrawing {
                            source,
                            cells,
                            inputs,
                        } = drawing;
                        let SourceCheckedRenderStages {
                            mut stages,
                            samples,
                            candidates,
                            identities,
                        } = source;
                        let admission = stages.insert_station(group, &station)?;
                        let changed = match &admission {
                            SourceCutAdmission::Admitted(progress)
                            | SourceCutAdmission::NeedsProjection(progress)
                            | SourceCutAdmission::NeedsConstruction(progress) => {
                                progress.geometry_changed()
                            },
                        };
                        if changed {
                            drop((cells, inputs, candidates, identities));
                            stages.check_point_construction(samples)?.finish(
                                buffer,
                                clip,
                                track_collapse,
                            )?
                        } else {
                            match admission {
                                SourceCutAdmission::NeedsProjection(_) => {
                                    Self::NeedsProjection(PendingPointConstruction {
                                        stages: PendingJointTileStages { stages },
                                        samples,
                                    })
                                },
                                SourceCutAdmission::NeedsConstruction(_) => {
                                    Self::NeedsConstruction(PendingPointConstruction {
                                        stages: PendingJointTileStages { stages },
                                        samples,
                                    })
                                },
                                SourceCutAdmission::Admitted(_) => Self::NeedsInterfaces {
                                    drawing: JointRenderDrawing {
                                        source: SourceCheckedRenderStages {
                                            stages,
                                            samples,
                                            candidates,
                                            identities,
                                        },
                                        cells,
                                        inputs,
                                    },
                                    relationships,
                                },
                            }
                        }
                    } else {
                        if corrections.is_empty() {
                            // Source refinement cannot manufacture an unavailable
                            // whole-map/input-bank law from additional samples.
                            return Ok(Self::NeedsInterfaces {
                                drawing,
                                relationships,
                            });
                        }
                        let JointRenderDrawing { source, inputs, .. } = drawing;
                        Self::IncidenceFeedback(PendingMixedIncidence {
                            source,
                            problem: MixedIncidenceProblem::Interfaces {
                                relationships: corrections,
                            },
                            inputs,
                        })
                    }
                },
                Self::NeedsBackground(drawing) => {
                    match drawing.continue_background(buffer, clip, track_collapse)? {
                        std::ops::ControlFlow::Continue(attempt) => attempt,
                        std::ops::ControlFlow::Break(drawing) => {
                            return Ok(Self::NeedsBackground(drawing));
                        },
                    }
                },
                other @ (Self::Finished(_) | Self::SourceFeedback { .. }) => return Ok(other),
            };
        }
    }
}

/// An unresolved source/image set with no grid-finishing operation.
///
/// The joint controller owns its continuation under this same request loan.
/// No incomplete stage or target sample can become a persistent interface.
pub(super) struct PendingJointTileStages<'source, 'pass, 'request, 'budget> {
    stages: JointTileStages<'source, 'pass, 'request, 'budget>,
}

/// Point nominations checked against each unchanged original source signature.
///
/// The complete mixed drawing and whole-interval rendering relationships remain
/// owed. The synchronized station set and its original host directory move with
/// this owner, so a later drawing cannot borrow another directory's authority.
/// This owner deliberately has no grid-finishing operation.
pub(in crate::geometry::space_conversion) struct SourceCheckedRenderStages<
    'source,
    'pass,
    'request,
    'budget,
    'directory,
> {
    stages: JointTileStages<'source, 'pass, 'request, 'budget>,
    /// The actual original directory and synchronized stations used for this check.
    samples: InterfaceSamples<'directory>,
    /// Checked downward-tile candidates with their own regional publication.
    /// Actual observations and field positions stay with the source stages.
    candidates: Vec<super::super::construction::CheckedConstruction<[ExactRational; 2]>>,
    /// Source/event identities whose coordinate candidate passed each source.
    identities: Vec<Vec<usize>>,
}

/// Current-source checks, without promoting point cells into global admission.
pub(in crate::geometry::space_conversion) enum JointPointConstruction<
    'source,
    'pass,
    'request,
    'budget,
    'directory,
> {
    SourceChecked(SourceCheckedRenderStages<'source, 'pass, 'request, 'budget, 'directory>),
    /// Source placement remains pending with the same original station set.
    NeedsProjection(PendingPointConstruction<'source, 'pass, 'request, 'budget, 'directory>),
    /// Joint source construction remains pending with the same station set.
    NeedsConstruction(PendingPointConstruction<'source, 'pass, 'request, 'budget, 'directory>),
    /// Keep every applied/stalled source report; another admitted group cannot
    /// turn an incomplete current table into a completed joint assignment.
    SourceFeedback {
        pending: PendingPointConstruction<'source, 'pass, 'request, 'budget, 'directory>,
        progress: Vec<(usize, super::super::RefinementProgress)>,
    },
}

/// Unfinished source work bound to its actual original directory and stations.
///
/// A retry keeps the same request-borrowed stages and cumulative row accounts.
/// A stalled outcome remains pending; callers must not interpret it as absence.
pub(in crate::geometry::space_conversion) struct PendingPointConstruction<
    'source,
    'pass,
    'request,
    'budget,
    'directory,
> {
    stages: PendingJointTileStages<'source, 'pass, 'request, 'budget>,
    samples: InterfaceSamples<'directory>,
}

impl<'source, 'pass, 'request, 'budget, 'directory>
    PendingPointConstruction<'source, 'pass, 'request, 'budget, 'directory>
{
    /// Retry the existing source/station work without replacing either owner.
    pub(in crate::geometry::space_conversion) fn retry(
        self,
    ) -> Result<JointPointConstruction<'source, 'pass, 'request, 'budget, 'directory>> {
        self.stages.check_point_construction(self.samples)
    }

    /// Apply a station issued by an actual retained-axis source input.
    ///
    /// The query borrows the unchanged stages and ends before their owner is
    /// consumed. A missing or already-present station supplies no retry.
    fn insert_available_station(mut self) -> Result<(Self, Option<SourceCutAdmission>)> {
        let station = {
            let stages = &self.stages.stages;
            let domains = stages.original_domains()?;
            let readbacks = stages.original_readbacks();
            let geometry = domains
                .iter()
                .map(|domain| !domain.excludes_all_geometry())
                .collect::<Vec<_>>();
            let mut station = None;
            let relationships =
                self.samples
                    .directory()
                    .shared_intervals()
                    .enumerate()
                    .map(|(index, _)| super::rendering::RenderRelationship::SharedInterval(index))
                    .chain(
                        self.samples
                            .directory()
                            .contact_events()
                            .map(|(pair, event, ..)| {
                                super::rendering::RenderRelationship::Contact { pair, event }
                            }),
                    );
            for relationship in relationships {
                stages.common_axis_render_map(
                    RenderInputs {
                        readbacks: &readbacks,
                        domains: &domains,
                        geometry: &geometry,
                    },
                    &self.samples,
                    relationship,
                    &mut station,
                )?;
                if station.is_some() {
                    break;
                }
            }
            station
        };
        let Some((group, station)) = station else {
            return Ok((self, None));
        };
        let admission = self.stages.stages.insert_station(group, &station)?;
        Ok((self, Some(admission)))
    }
}

impl<'source, 'pass, 'request, 'budget> JointSourceSampling<'source, 'pass, 'request, 'budget> {
    /// Advance this same held source set to final rows or its next real owner.
    pub(super) fn attempt<'directory>(
        self,
        samples: InterfaceSamples<'directory>,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<JointTileAttempt<'source, 'pass, 'request, 'budget, 'directory>> {
        self.prepare_stations(samples)?
            .check_point_construction()?
            .finish(buffer, clip, track_collapse)
    }

    /// Incorporate the supplied schedule and retain the exact schedule with its images.
    fn prepare_stations<'directory>(
        self,
        samples: InterfaceSamples<'directory>,
    ) -> Result<PreparedJointStations<'source, 'pass, 'request, 'budget, 'directory>> {
        let stages = match self {
            Self::Synchronized(stages) => stages,
            Self::NeedsProjection(pending) | Self::NeedsConstruction(pending) => pending.stages,
        };
        stages.prepare_stations(samples)
    }
}

impl<'source, 'pass, 'request, 'budget, 'directory>
    PreparedJointStations<'source, 'pass, 'request, 'budget, 'directory>
{
    /// Nominate only against the images reached by this exact schedule.
    fn check_point_construction(
        self,
    ) -> Result<JointPointConstruction<'source, 'pass, 'request, 'budget, 'directory>> {
        let Self { stages, samples } = self;
        let stages = match stages {
            JointSourceSampling::Synchronized(stages) => stages,
            JointSourceSampling::NeedsProjection(pending) => {
                return Ok(JointPointConstruction::NeedsProjection(
                    PendingPointConstruction {
                        stages: pending,
                        samples,
                    },
                ));
            },
            // A standalone image may still need joint all-port construction.
            JointSourceSampling::NeedsConstruction(pending) => pending.stages,
        };
        stages.check_prepared_points(samples)
    }
}

impl<'source, 'pass, 'request, 'budget, 'directory>
    JointPointConstruction<'source, 'pass, 'request, 'budget, 'directory>
{
    /// Continue a point check, including a same-source retry, through grid routing.
    pub(in crate::geometry::space_conversion) fn finish(
        self,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<JointTileAttempt<'source, 'pass, 'request, 'budget, 'directory>> {
        let checked = match self {
            Self::SourceChecked(checked) => checked,
            Self::NeedsProjection(pending) => {
                return Ok(JointTileAttempt::NeedsProjection(pending));
            },
            Self::NeedsConstruction(pending) => {
                return Ok(JointTileAttempt::NeedsConstruction(pending));
            },
            Self::SourceFeedback { pending, progress } => {
                return Ok(JointTileAttempt::SourceFeedback { pending, progress });
            },
        };
        let drawing = match checked.rebuild_incidence()? {
            JointDrawingConstruction::IncidenceChecked(drawing) => drawing,
            JointDrawingConstruction::SourceFeedback {
                source,
                problem,
                inputs,
            } => {
                return Ok(JointTileAttempt::IncidenceFeedback(PendingMixedIncidence {
                    source,
                    problem,
                    inputs,
                }));
            },
        };
        Ok(
            match drawing.finish_bounded(buffer, clip, track_collapse)? {
                CheckedGridFinish::Finished(rows) => JointTileAttempt::Finished(rows),
                CheckedGridFinish::NeedsHosts { drawing, check } => {
                    JointTileAttempt::NeedsHosts { drawing, check }
                },
                CheckedGridFinish::NeedsInterfaces {
                    drawing,
                    relationships,
                } => JointTileAttempt::NeedsInterfaces {
                    drawing,
                    relationships,
                },
                CheckedGridFinish::NeedsBackground(drawing) => {
                    JointTileAttempt::NeedsBackground(drawing)
                },
            },
        )
    }
}

/// Source-checked coordinates and their complete mixed native incidence.
///
/// Global host/side correspondence and whole-interval relationships remain
/// independent obligations; this owner has no grid publisher.
pub(in crate::geometry::space_conversion) struct JointRenderDrawing<
    'source,
    'pass,
    'request,
    'budget,
    'directory,
> {
    source: SourceCheckedRenderStages<'source, 'pass, 'request, 'budget, 'directory>,
    cells: KnownPlanarCells,
    inputs: super::rendering::drawing::RenderDrawingInputs,
}

/// Named mixed-drawing duties retain exact current-source correspondence.
#[derive(Clone)]
pub(super) enum MixedIncidenceProblem {
    /// A named retained original germ disagrees with, or lacks, current hosts.
    Host { germ: usize },
    /// Every unresolved native host retains its independent source duty.
    Hosts { germs: Vec<usize> },
    /// Actual carrier input edges whose mixed face transport conflicted.
    FaceInputs { edges: Vec<usize> },
    /// Source-qualified cyclic order failed at this retained original contact.
    Rotation { pair: usize, contact: usize },
    /// Qualified interface maps still lack their current physical-use realizations.
    Interfaces {
        relationships: Vec<super::rendering::RenderRelationship>,
    },
    /// Two distinct current physical identities occupy one assigned point.
    Identity([super::rendering::RenderPort; 2]),
    /// Current mixed-input edges meet without their source-established incidence.
    Edges([usize; 2]),
    /// An actual source port meets a nonincident current mixed-input edge.
    Point {
        vertex: super::rendering::RenderPort,
        edge: usize,
    },
}

/// A mixed-incidence hint on one current source interval.
///
/// The chord fraction is target geometry only. The source mapper owns its
/// conversion to a useful station in that interval's actual sampler.
pub(super) struct MixedSourceRefinement {
    /// Original group owning this current source interval.
    pub(super) group: usize,
    /// The same source sampler and its current directed endpoint stations.
    pub(super) interval: super::super::RefinementInterval,
    /// Target-chord seed; it is not an original source or field parameter.
    pub(super) near: ChordFraction,
}

/// A rejected mixed drawing with its same-request source and input witnesses.
pub(in crate::geometry::space_conversion) struct PendingMixedIncidence<
    'source,
    'pass,
    'request,
    'budget,
    'directory,
> {
    source: SourceCheckedRenderStages<'source, 'pass, 'request, 'budget, 'directory>,
    problem: MixedIncidenceProblem,
    inputs: super::rendering::drawing::RenderDrawingInputs,
}

/// Result of applying a named mixed-incidence action to its held source stages.
pub(in crate::geometry::space_conversion) enum MixedIncidenceContinuation<
    'source,
    'pass,
    'request,
    'budget,
    'directory,
> {
    /// A source drawing changed and the whole point candidate was retried.
    DrawingChanged(JointPointConstruction<'source, 'pass, 'request, 'budget, 'directory>),
    /// Source placement remains pending on these same images.
    NeedsProjection(PendingPointConstruction<'source, 'pass, 'request, 'budget, 'directory>),
    /// The drawing did not change and standalone source construction remains pending.
    NeedsConstruction(PendingPointConstruction<'source, 'pass, 'request, 'budget, 'directory>),
    /// No source drawing changed; retain the actual rejected drawing.
    Stalled(PendingMixedIncidence<'source, 'pass, 'request, 'budget, 'directory>),
}

impl<'source, 'pass, 'request, 'budget, 'directory>
    PendingMixedIncidence<'source, 'pass, 'request, 'budget, 'directory>
{
    /// Borrow the actual conflicting source uses before selecting an action.
    #[cfg(test)]
    pub(super) fn witness(
        &self,
    ) -> (
        MixedIncidenceProblem,
        &SourceCheckedRenderStages<'source, 'pass, 'request, 'budget, 'directory>,
        &super::rendering::drawing::RenderDrawingInputs,
    ) {
        (self.problem.clone(), &self.source, &self.inputs)
    }

    /// Apply this conflict's named interval hints on the same source stages.
    ///
    /// A successful individual source does not admit the mixed drawing. A changed
    /// source drawing retires the old candidate and runs point admission again;
    /// an unchanged conflict remains available to another appropriate action.
    pub(in crate::geometry::space_conversion) fn refine(
        self,
    ) -> Result<MixedIncidenceContinuation<'source, 'pass, 'request, 'budget, 'directory>> {
        let requests = self
            .source
            .incidence_refinements(self.problem.clone(), &self.inputs)?;
        if requests.is_empty() {
            return Ok(MixedIncidenceContinuation::Stalled(self));
        }
        let Self {
            source:
                SourceCheckedRenderStages {
                    mut stages,
                    samples,
                    candidates,
                    identities,
                },
            problem,
            inputs,
        } = self;
        let mut feedback = std::iter::repeat_with(Vec::new)
            .take(stages.groups.len())
            .collect::<Vec<_>>();
        for request in requests {
            feedback
                .get_mut(request.group)
                .expect("mixed feedback names a retained source group")
                .push((request.interval, request.near));
        }
        let mut next = Vec::with_capacity(stages.groups.len());
        let mut drawing_changed = false;
        let mut needs_projection = false;
        let mut needs_construction = false;
        for (source, feedback) in stages.groups.into_iter().zip(feedback) {
            if feedback.is_empty() {
                next.push(source);
                continue;
            }
            let (source, admission) = source.refine_intervals(stages.budgets, feedback)?;
            match admission {
                SourceCutAdmission::Admitted(progress) => {
                    drawing_changed |= progress.geometry_changed();
                },
                SourceCutAdmission::NeedsProjection(progress) => {
                    drawing_changed |= progress.geometry_changed();
                    needs_projection = true;
                },
                SourceCutAdmission::NeedsConstruction(progress) => {
                    drawing_changed |= progress.geometry_changed();
                    needs_construction = true;
                },
            }
            next.push(source);
        }
        stages.groups = next;
        if drawing_changed {
            // A real source change retires the old mixed candidate even when
            // one source still owes placement. Re-run synchronization and the
            // complete point candidate on these same held stages first.
            return Ok(MixedIncidenceContinuation::DrawingChanged(
                stages.check_point_construction(samples)?,
            ));
        }
        if needs_projection {
            let pending = PendingPointConstruction {
                stages: PendingJointTileStages { stages },
                samples,
            };
            return Ok(MixedIncidenceContinuation::NeedsProjection(pending));
        }
        if needs_construction {
            return Ok(MixedIncidenceContinuation::NeedsConstruction(
                PendingPointConstruction {
                    stages: PendingJointTileStages { stages },
                    samples,
                },
            ));
        }
        Ok(MixedIncidenceContinuation::Stalled(Self {
            source: SourceCheckedRenderStages {
                stages,
                samples,
                candidates,
                identities,
            },
            problem,
            inputs,
        }))
    }
}

/// Rejected incidence retains exact current-source input correspondence.
#[expect(
    clippy::large_enum_variant,
    reason = "one immediate admission result owns its native drawing; boxing the successful path adds allocation without reducing resident collection storage"
)]
pub(super) enum JointDrawingConstruction<'source, 'pass, 'request, 'budget, 'directory> {
    IncidenceChecked(JointRenderDrawing<'source, 'pass, 'request, 'budget, 'directory>),
    SourceFeedback {
        source: SourceCheckedRenderStages<'source, 'pass, 'request, 'budget, 'directory>,
        problem: MixedIncidenceProblem,
        inputs: super::rendering::drawing::RenderDrawingInputs,
    },
}

/// Per-germ host checking never grants whole-interface or final grid admission.
pub(in crate::geometry::space_conversion) enum RenderHostCheck {
    /// Every retained germ is represented consistently, or a point is excluded
    /// by complete current-view correspondence.
    Consistent,
    /// A named retained germ has missing/crossing current-source correspondence.
    Unresolved(Vec<usize>),
    /// A retained germ or source face conflicts with the current mixed drawing.
    Conflict { germ: usize },
    /// Carrier-face transport disagrees at these actual mixed input edges.
    FaceConflict { edges: Vec<usize> },
}

/// One actual foreign interval use on the mixed native graph.
struct HostIntervalUse {
    mixed_span: usize,
    current_span: usize,
    /// Physical current image nodes in the original recipe's directed order.
    physical: [usize; 2],
    interval: super::super::RefinementInterval,
    original: [OriginalGeometryLocation; 2],
    range: [ExactRational; 2],
    prefix_end: ExactRational,
    mixed_faces: [u32; 2],
    reversed: bool,
    /// Actual render handedness relative to the original native clock.
    original_reversed: Option<bool>,
}

/// One mixed fragment whose actual native source interval can be lent to an exact host check.
struct HostSphericalFragment {
    mixed_span: usize,
    interval: super::super::RefinementInterval,
    mixed_faces: [u32; 2],
    reversed: bool,
}

/// Sorted complete original-use intervals for this attempt.
///
/// Prefix maxima exclude uses that cannot overlap the germ, including with
/// sewn/overlapping source intervals. Nested intervals can leave extra candidates.
struct HostUseIndex {
    uses: std::collections::BTreeMap<
        (usize, super::rendering::hosts::OriginalAuthority),
        Vec<HostIntervalUse>,
    >,
    spherical_fragments: std::collections::BTreeMap<(usize, usize), Vec<HostSphericalFragment>>,
}

impl HostUseIndex {
    fn new(drawing: &JointRenderDrawing<'_, '_, '_, '_, '_>) -> Result<Self> {
        use super::rendering::hosts::DirectedGerm;
        use crate::geometry::graph::CellTopology as _;
        let mut output = Self {
            uses: std::collections::BTreeMap::new(),
            spherical_fragments: std::collections::BTreeMap::new(),
        };
        for span in 0..drawing.cells.span_count() {
            let dart = forward_dart(span);
            let mixed_faces = [
                drawing.cells.left_face(dart),
                drawing.cells.left_face(dart ^ 1),
            ];
            for (use_, reversed) in drawing.inputs.span_uses(&drawing.cells, span) {
                let source = drawing.source.stages.group(use_.group);
                if matches!(
                    &source.group.source,
                    crate::geometry::OriginalSource::Spherical(_)
                ) {
                    output
                        .spherical_fragments
                        .entry((use_.group, use_.interval.span))
                        .or_default()
                        .push(HostSphericalFragment {
                            mixed_span: span,
                            interval: use_.interval.clone(),
                            mixed_faces,
                            reversed,
                        });
                }
                let Some(originals) = source
                    .stage
                    .original_interval_uses(&source.group.source, &use_.interval)?
                else {
                    continue;
                };
                let original_reversed = source.interval_reversed(use_.interval.span, &originals)?;
                for original in originals {
                    let Some(germ) = DirectedGerm::from_locations(&original) else {
                        continue;
                    };
                    let range = germ.closed_bounds()?;
                    let uses = output
                        .uses
                        .entry((use_.group, germ.authority()))
                        .or_default();
                    let physical = use_
                        .interval
                        .samples
                        .each_ref()
                        .map(|sample| source.source_coordinate_identity(sample.port));
                    let interval = use_.interval.clone();
                    let [_, upper] = &range;
                    let prefix_end = upper.clone();
                    uses.push(HostIntervalUse {
                        mixed_span: span,
                        current_span: use_.interval.span,
                        physical,
                        interval,
                        original,
                        range,
                        prefix_end,
                        mixed_faces,
                        reversed,
                        original_reversed,
                    });
                }
            }
        }
        for uses in output.uses.values_mut() {
            try_sort_by(uses, |a, b| a.range[0].try_cmp(&b.range[0]))?;
            let mut maximum = None::<ExactRational>;
            for use_ in uses {
                if match &maximum {
                    Some(maximum) => use_.range[1].try_cmp(maximum)?.is_gt(),
                    None => true,
                } {
                    maximum = Some(use_.range[1].clone());
                }
                use_.prefix_end = maximum
                    .as_ref()
                    .expect("the first interval establishes a maximum")
                    .clone();
            }
        }
        Ok(output)
    }

    fn overlapping<'a>(
        &'a self,
        group: usize,
        germ: super::rendering::hosts::DirectedGerm<'_>,
    ) -> Result<&'a [HostIntervalUse]> {
        use super::super::source_location::partition_parameters;
        let [lower, upper] = germ.closed_bounds()?;
        let Some(uses) = self.uses.get(&(group, germ.authority())) else {
            return Ok(&[]);
        };
        let first =
            partition_parameters(uses, |use_| Ok(use_.prefix_end.try_cmp(&lower)?.is_lt()))?;
        let last = partition_parameters(uses, |use_| Ok(!use_.range[0].try_cmp(&upper)?.is_gt()))?;
        #[expect(
            clippy::indexing_slicing,
            reason = "each skipped prefix ends below lower, so its start is at or below upper; both partitions bound this list"
        )]
        let candidates = &uses[first..last];
        Ok(candidates)
    }
}

impl super::RetainedCoverageSource {
    /// Route one fresh held tile attempt or lend its actual unfinished owner.
    ///
    /// The consumer runs inside the joint request guard and must resolve
    /// unfinished work before publishing rows. Borrowed stages cannot escape;
    /// the outer guard checks any returned owned result.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion) fn with_grid_attempt<'source, T>(
        &'source self,
        grid: &TileGrid,
        requested: &RequestedImage,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
        consume: impl for<'pass, 'request, 'budget> FnMut(
            super::JointTileAttempt<'source, 'pass, 'request, 'budget, 'source>,
        ) -> Result<T>,
    ) -> Result<T> {
        self.with_grid_attempt_observed(grid, requested, buffer, clip, track_collapse, consume)
            .result
    }

    /// Complete the held render attempt while retaining its actual diagnostics.
    ///
    /// Handles belong to the invocation forks that performed XY, every original
    /// field and final guards, not to the persistent render-plan templates.
    pub(in crate::geometry::space_conversion) fn with_grid_attempt_observed<'source, T>(
        &'source self,
        grid: &TileGrid,
        requested: &RequestedImage,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
        mut consume: impl for<'pass, 'request, 'budget> FnMut(
            super::JointTileAttempt<'source, 'pass, 'request, 'budget, 'source>,
        ) -> Result<T>,
    ) -> super::CoverageRun<T> {
        let interfaces = &self.interfaces;
        self.originals.with_grid_stages_observed(
            grid,
            requested,
            clip.then_some(buffer),
            |stages| {
                let samples = interfaces.samples();
                let attempt = stages
                    .attempt(samples, buffer, clip, track_collapse)?
                    .continue_ready(buffer, clip, track_collapse)?;
                consume(attempt)
            },
        )
    }

    /// Lend fresh held tile stages with stations from these admitted originals.
    ///
    /// A policy retry starts a new station union on the same immutable
    /// directory; no caller supplies or substitutes its original relationships.
    #[cfg(test)]
    pub(super) fn with_grid_stages<'source, T>(
        &'source self,
        grid: &TileGrid,
        requested: &RequestedImage,
        mut consume: impl for<'pass, 'request, 'budget> FnMut(
            JointSourceSampling<'source, 'pass, 'request, 'budget>,
            InterfaceSamples<'source>,
        ) -> Result<T>,
    ) -> Result<T> {
        let originals: &'source CapturedCoverage = self.originals.as_ref();
        let interfaces: &'source _ = &self.interfaces;
        originals.with_grid_stages(grid, requested, |stages| {
            consume(stages, interfaces.samples())
        })
    }
}

impl CapturedCoverage {
    /// Lend all original tile stages on the same held rendering operations.
    ///
    /// The caller supplies actual target work, including periodic/buffer/rounding
    /// halos, independently of the grid's final clipping policy. A policy change
    /// restages this complete callback, including fields, on the same operations;
    /// only the global original-row accounts survive discarded attempts.
    /// This operation does not confer original-global coverage validity.
    #[cfg(test)]
    fn with_grid_stages<'source, T>(
        &'source self,
        grid: &TileGrid,
        requested: &RequestedImage,
        consume: impl for<'pass, 'request, 'budget> FnMut(
            JointSourceSampling<'source, 'pass, 'request, 'budget>,
        ) -> Result<T>,
    ) -> Result<T> {
        self.with_grid_stages_observed(grid, requested, None, consume)
            .result
    }

    /// Actual held rendering with owning invocation handles on success or failure.
    fn with_grid_stages_observed<'source, T>(
        &'source self,
        grid: &TileGrid,
        requested: &RequestedImage,
        background_buffer: Option<&ExactRational>,
        mut consume: impl for<'pass, 'request, 'budget> FnMut(
            JointSourceSampling<'source, 'pass, 'request, 'budget>,
        ) -> Result<T>,
    ) -> super::CoverageRun<T> {
        let operations = self
            .groups
            .iter()
            .map(|group| group.render.coordinates.for_invocation())
            .collect::<Vec<_>>();
        let owners = operations.iter().collect::<Vec<_>>();
        let executions = operations
            .iter()
            .filter_map(SpaceCoordinateTransform::execution)
            .collect();
        let precision = ConversionPrecision::Tile(Box::new(grid.clone()));
        let background_buffer = background_buffer.filter(|_| {
            self.groups
                .iter()
                .any(|group| group.geometry.has_full_row())
        });
        let mut budgets = self
            .features
            .iter()
            .map(|feature| match feature {
                CoverageFeature::Missing => None,
                CoverageFeature::Present { publication, .. } => {
                    Some(publication.continue_for("MVT", "generated records"))
                },
            })
            .collect::<Vec<_>>();
        let result = SpaceCoordinateTransform::with_requests(&owners, |requests| {
            let background = background_buffer
                .map(|buffer| {
                    grid.projection_bounds(buffer)
                        .map(|bounds| RequestedImage::Bounded(vec![bounds].into_boxed_slice()))
                })
                .transpose()?;
            let mut groups = Vec::with_capacity(self.groups.len());
            let mut needs_source = false;
            let mut needs_construction = false;
            for (group, coordinates) in self.groups.iter().zip(requests) {
                let metric = || group.render.source_metric();
                let context = SourceArcContext::<GeodesicMetric>::new(
                    coordinates.source_domain(),
                    Some(&metric as &_),
                );
                let axes = self.group_axes(group);
                let mut accounts = PooledSourceAccounts::new(group);
                let selected = select_region_source(
                    axes,
                    group.source.clone(),
                    coordinates,
                    FieldDemand::GridEligibility,
                    &context,
                    &precision,
                    requested,
                    &mut accounts.lend(&mut budgets),
                )?;
                let stage = selected.prepare_tile(
                    &context,
                    &precision,
                    requested,
                    &mut accounts.lend(&mut budgets),
                )?;
                match stage.image_admission() {
                    RequiredAdmission::Admitted(_) => {},
                    RequiredAdmission::NeedsSource(_) => {
                        needs_source = true;
                    },
                    RequiredAdmission::NeedsConstruction(_) => {
                        needs_construction = true;
                    },
                }
                groups.push(TileGroup {
                    group,
                    request: coordinates,
                    stage,
                    accounts,
                });
            }
            let stages = JointTileStages {
                originals: self,
                grid,
                groups,
                background: background
                    .as_ref()
                    .map(|work| background::BackgroundPreparation::new(&precision, work)),
                budgets: &mut budgets,
            };
            consume(if needs_source {
                JointSourceSampling::NeedsProjection(PendingJointTileStages { stages })
            } else if needs_construction {
                JointSourceSampling::NeedsConstruction(PendingJointTileStages { stages })
            } else {
                JointSourceSampling::Synchronized(stages)
            })
        });
        super::CoverageRun { result, executions }
    }
}

impl<'source, 'pass, 'request, 'budget> PendingJointTileStages<'source, 'pass, 'request, 'budget> {
    /// Apply current original-interface intent without retiring any mapped stage.
    ///
    /// Every group keeps its actual request, current source restriction, sampling
    /// setup and cumulative accounts. The returned status describes this new
    /// attempt; an unchanged pending stage never grants grid publication.
    #[cfg(test)]
    pub(super) fn synchronize_source_samples(
        self,
        interfaces: &mut InterfaceSamples<'_>,
    ) -> Result<JointSourceSampling<'source, 'pass, 'request, 'budget>> {
        self.stages.synchronize_source_samples(interfaces)
    }

    /// Try a joint coordinate construction on the same pending source images.
    ///
    /// Standalone construction failure does not prevent a common candidate from
    /// satisfying every original source. Missing source placement is still
    /// returned before nomination.
    pub(super) fn check_point_construction<'directory>(
        self,
        interfaces: InterfaceSamples<'directory>,
    ) -> Result<JointPointConstruction<'source, 'pass, 'request, 'budget, 'directory>> {
        self.stages.check_point_construction(interfaces)
    }
}

impl TileGroup<'_, '_, '_> {
    /// Physical identity issued by this stage for one of its current ports.
    #[expect(
        clippy::indexing_slicing,
        reason = "each current port has one identity in its own source stage"
    )]
    fn source_coordinate_identity(&self, port: usize) -> usize {
        self.stage.coordinate_identities()[port]
    }

    /// Observe actual current sides against the native carrier's directed sides.
    fn native_host_reflection(
        &self,
        current_span: usize,
        original_span: usize,
        descending: bool,
    ) -> Option<bool> {
        self.group.geometry.interface(original_span)?;
        let current = self
            .stage
            .original_interval_faces(current_span)
            .map(|face| face.map(|face| self.group.geometry.face(face)));
        let mut expected = self.group.original_span_faces(original_span);
        if descending {
            expected.reverse();
        }
        if current == expected.map(Some) {
            Some(false)
        } else if current == [Some(expected[1]), Some(expected[0])] {
            Some(true)
        } else {
            None
        }
    }

    /// Transport native original side order through this actual current image.
    ///
    /// All provided native aliases must agree; Root-only ancestry cannot supply
    /// a native handedness relation. Faces are identities, not occupancy booleans.
    fn interval_reversed(
        &self,
        current_span: usize,
        originals: &[[OriginalGeometryLocation; 2]],
    ) -> Result<Option<bool>> {
        let mut reversed = None;
        for original in originals {
            let [
                OriginalGeometryLocation::NativeSpan {
                    span: a,
                    parameter: first,
                },
                OriginalGeometryLocation::NativeSpan {
                    span: b,
                    parameter: last,
                },
            ] = original
            else {
                continue;
            };
            if a != b || self.group.geometry.interface(*a).is_none() {
                continue;
            }
            let order = first.try_cmp(last)?;
            if order.is_eq() {
                return Ok(None);
            }
            let Some(reflected) = self.native_host_reflection(current_span, *a, order.is_gt())
            else {
                return Ok(None);
            };
            if reversed.is_some_and(|previous| previous != reflected) {
                return Ok(None);
            }
            reversed = Some(reflected);
        }
        Ok(reversed)
    }

    fn check_construction(
        self,
        budgets: &mut [Option<ExpansionBudget>],
        coordinates: std::collections::BTreeMap<usize, [ExactRational; 2]>,
    ) -> Result<(Self, super::super::construction::ConstructionCheck)> {
        let Self {
            group,
            request,
            stage,
            mut accounts,
        } = self;
        let metric = || group.render.source_metric();
        let context =
            SourceArcContext::<GeodesicMetric>::new(request.source_domain(), Some(&metric as &_));
        let (stage, check) =
            stage.check_construction(&context, &mut accounts.lend(budgets), coordinates)?;
        Ok((
            Self {
                group,
                request,
                stage,
                accounts,
            },
            check,
        ))
    }

    /// Refine current source intervals on this group's same held mapper.
    fn refine_intervals(
        self,
        budgets: &mut [Option<ExpansionBudget>],
        feedback: Vec<(super::super::RefinementInterval, ChordFraction)>,
    ) -> Result<(Self, SourceCutAdmission)> {
        let Self {
            group,
            request,
            stage,
            mut accounts,
        } = self;
        let metric = || group.render.source_metric();
        let context =
            SourceArcContext::<GeodesicMetric>::new(request.source_domain(), Some(&metric as &_));
        let (stage, admission) =
            stage.refine_source_intervals(&context, &mut accounts.lend(budgets), feedback)?;
        Ok((
            Self {
                group,
                request,
                stage,
                accounts,
            },
            admission,
        ))
    }

    /// Execute the station issued by this group's unchanged source sampler.
    fn insert_station(
        self,
        budgets: &mut [Option<ExpansionBudget>],
        station: &axis_inputs::CurrentStation,
    ) -> Result<(Self, SourceCutAdmission)> {
        let Self {
            group,
            request,
            stage,
            mut accounts,
        } = self;
        let metric = || group.render.source_metric();
        let context =
            SourceArcContext::<GeodesicMetric>::new(request.source_domain(), Some(&metric as &_));
        let (stage, admission) = stage.insert_source_station(
            &context,
            &mut accounts.lend(budgets),
            station.span,
            station.sampling,
            station.carrier,
            &station.parameter,
        )?;
        Ok((
            Self {
                group,
                request,
                stage,
                accounts,
            },
            admission,
        ))
    }

    /// Insert this group's immutable intent on its SAME source stage.
    fn insert(
        self,
        budgets: &mut [Option<ExpansionBudget>],
        addresses: &[OriginalGeometryLocation],
    ) -> Result<(Self, SourceCutAdmission)> {
        let Self {
            group,
            request,
            stage,
            mut accounts,
        } = self;
        let metric = || group.render.source_metric();
        let context =
            SourceArcContext::<GeodesicMetric>::new(request.source_domain(), Some(&metric as &_));
        let (stage, admission) = stage.insert_original_geometry(
            &context,
            &mut accounts.lend(budgets),
            &group.source,
            addresses,
        )?;
        Ok((
            Self {
                group,
                request,
                stage,
                accounts,
            },
            admission,
        ))
    }

    /// Recover this current image's chosen ORIGINAL stations for peer union.
    fn original_samples(&self) -> Result<OriginalSampleSet> {
        self.stage.original_samples(&self.group.source)
    }

    /// Collect this actual view without retiring its request or source costs.
    fn collect(
        self,
        budgets: &mut [Option<ExpansionBudget>],
        coordinates: Option<&super::super::construction::CheckedConstruction<[ExactRational; 2]>>,
    ) -> Result<(Self, Option<PolygonGridInput>)> {
        let Self {
            group,
            request,
            stage,
            mut accounts,
        } = self;
        let metric = || group.render.source_metric();
        let context =
            SourceArcContext::<GeodesicMetric>::new(request.source_domain(), Some(&metric as &_));
        let (stage, paths) = match coordinates {
            Some(coordinates) => stage.collect_polygons_with_candidate(
                &context,
                &mut accounts.lend(budgets),
                coordinates,
            )?,
            None => stage.collect_polygons(&context, &mut accounts.lend(budgets))?,
        };
        Ok((
            Self {
                group,
                request,
                stage,
                accounts,
            },
            paths,
        ))
    }

    /// Execute the final visits assigned to this source's local binding paths.
    fn finish_fields<'visits>(
        self,
        budgets: &mut [Option<ExpansionBudget>],
        bindings: &PolygonGridBindings,
        visits: impl IntoIterator<
            Item = (
                usize,
                &'visits GridSourceVisit,
                &'visits GridSourceEdge,
                bool,
            ),
        >,
    ) -> Result<()> {
        let Self {
            group,
            request,
            stage,
            mut accounts,
        } = self;
        let metric = || group.render.source_metric();
        let context =
            SourceArcContext::<GeodesicMetric>::new(request.source_domain(), Some(&metric as &_));
        let stage = stage.finish_polygon_fields_with_endpoints(
            &context,
            &mut accounts.lend(budgets),
            bindings,
            visits,
        )?;
        drop(stage);
        Ok(())
    }
}

impl<'source, 'pass, 'request, 'budget> JointTileStages<'source, 'pass, 'request, 'budget> {
    /// The live source stage at a group ordinal issued by this joint preparation.
    #[expect(
        clippy::indexing_slicing,
        reason = "source stages retain capture order and all issued group ordinals"
    )]
    fn group(&self, group: usize) -> &TileGroup<'source, 'pass, 'request> {
        &self.groups[group]
    }

    /// Replace an admitted group without changing its existing capture ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "continuations replace the stage of an already-issued group in this attempt"
    )]
    fn replace_group(&mut self, group: usize, source: TileGroup<'source, 'pass, 'request>) {
        self.groups[group] = source;
    }

    /// Apply an issued station to its one current source and its existing accounts.
    fn insert_station(
        &mut self,
        group: usize,
        station: &axis_inputs::CurrentStation,
    ) -> Result<SourceCutAdmission> {
        let source = self.groups.remove(group);
        let (source, admission) = source.insert_station(self.budgets, station)?;
        self.groups.insert(group, source);
        Ok(admission)
    }

    /// Rebuild source signatures for ONE complete all-port coordinate candidate.
    ///
    /// Source-cut synchronization precedes nomination. A candidate is discarded
    /// as a whole after any source feedback; rows retain their cumulative charges
    /// and every stage remains on its actual held rendering operation.
    pub(super) fn check_point_construction<'directory>(
        self,
        samples: InterfaceSamples<'directory>,
    ) -> Result<JointPointConstruction<'source, 'pass, 'request, 'budget, 'directory>> {
        self.prepare_stations(samples)?.check_point_construction()
    }

    fn prepare_stations<'directory>(
        self,
        mut samples: InterfaceSamples<'directory>,
    ) -> Result<PreparedJointStations<'source, 'pass, 'request, 'budget, 'directory>> {
        let stages = self.synchronize_source_samples(&mut samples)?;
        Ok(PreparedJointStations { stages, samples })
    }

    /// Check the supplied schedule only from its owning prepared stage transition.
    fn check_prepared_points<'directory>(
        self,
        samples: InterfaceSamples<'directory>,
    ) -> Result<JointPointConstruction<'source, 'pass, 'request, 'budget, 'directory>> {
        use super::super::construction::ConstructionCheck;
        let mut stages = self;
        let candidate = stages.construction_candidate(&samples)?;
        if candidate.has_unresolved() {
            drop(candidate);
            return Ok(JointPointConstruction::NeedsConstruction(
                PendingPointConstruction {
                    stages: PendingJointTileStages { stages },
                    samples,
                },
            ));
        }
        let nominations: Vec<_> = (0..stages.groups.len())
            .map(|group| candidate.changes(group).clone())
            .collect();
        let identities = candidate.identities().to_vec();
        drop(candidate);
        let mut candidates = Vec::with_capacity(stages.groups.len());
        let mut next = Vec::with_capacity(stages.groups.len());
        let mut progress = Vec::new();
        let mut needs_source = false;
        for (group, (source, nomination)) in stages.groups.into_iter().zip(nominations).enumerate()
        {
            let (source, check) = source.check_construction(stages.budgets, nomination)?;
            match check {
                ConstructionCheck::Admitted(checked) => candidates.push(checked),
                ConstructionCheck::NeedsSource => needs_source = true,
                ConstructionCheck::SourceFeedback(feedback) => progress.push((group, feedback)),
            }
            next.push(source);
        }
        stages.groups = next;
        if !progress.is_empty() {
            // Keep every source report even when a sibling also needs
            // projection. A real source change invalidates the whole candidate
            // and can make its next same-held construction projectable.
            Ok(JointPointConstruction::SourceFeedback {
                pending: PendingPointConstruction {
                    stages: PendingJointTileStages { stages },
                    samples,
                },
                progress,
            })
        } else if needs_source {
            Ok(JointPointConstruction::NeedsProjection(
                PendingPointConstruction {
                    stages: PendingJointTileStages { stages },
                    samples,
                },
            ))
        } else {
            Ok(JointPointConstruction::SourceChecked(
                SourceCheckedRenderStages {
                    stages,
                    samples,
                    candidates,
                    identities,
                },
            ))
        }
    }

    /// Nominate ONE all-port assignment before source/global drawing admission.
    ///
    /// Every retained independent use participates, including ports outside the
    /// shared-interface directory. Shared contacts/stations couple by genuine
    /// current port identity; no equality of XY creates another incidence.
    pub(super) fn construction_candidate(
        &self,
        samples: &InterfaceSamples<'_>,
    ) -> Result<super::rendering::RenderConstructionAssignment<'_>> {
        use super::rendering::{RenderConstructionAssignment, RenderRelationship};
        let readbacks = self.original_readbacks();
        let geometry = readbacks
            .iter()
            .map(PreparedGeometryReadback::has_selected_geometry)
            .collect::<Result<Vec<_>>>()?;
        let current = self
            .groups
            .iter()
            .map(|group| group.stage.coordinate_positions())
            .collect();
        let physical = self
            .groups
            .iter()
            .map(|group| group.stage.coordinate_identities())
            .collect::<Vec<_>>();
        let mut events = Vec::new();
        for (pair, event, groups, contact) in samples.directory().contact_events() {
            events.push(self.construction_event(
                &readbacks,
                RenderRelationship::Contact { pair, event },
                groups,
                contact,
                &geometry,
            )?);
        }
        for (index, (groups, _)) in samples.directory().shared_intervals().enumerate() {
            let mut used = BTreeSet::new();
            for contact in samples.shared_events(index)? {
                let mut event = self.construction_event(
                    &readbacks,
                    RenderRelationship::SharedInterval(index),
                    groups,
                    &contact,
                    &geometry,
                )?;
                if samples.is_exact_meridian(index) {
                    let mut current = BTreeSet::new();
                    for port in &event.ports {
                        current.insert((
                            port.group,
                            self.group(port.group).source_coordinate_identity(port.port),
                        ));
                    }
                    if current.iter().any(|receipt| used.contains(receipt)) {
                        // A working port collision is not station equality.
                        event.incomplete = true;
                        event.ports.clear();
                    }
                    used.extend(current);
                }
                events.push(event);
            }
        }
        RenderConstructionAssignment::nominate(current, &physical, &events)
    }

    fn construction_event(
        &self,
        readbacks: &[PreparedGeometryReadback<'_>],
        relationship: super::rendering::RenderRelationship,
        groups: [usize; 2],
        contact: &super::contacts::ContactEvent,
        geometry: &[bool],
    ) -> Result<super::rendering::RenderConstructionEvent> {
        use super::super::source_location::OriginalSampleProjection;
        use super::relation::PairSide;
        use super::rendering::{RenderConstructionEvent, RenderPort};
        let mut ports = Vec::new();
        let mut incomplete = false;
        for (group, side) in groups.into_iter().zip(PairSide::ALL) {
            #[expect(
                clippy::indexing_slicing,
                reason = "contact participants name stages in the current readback order"
            )]
            let (active, readback) = (geometry[group], &readbacks[group]);
            if !active {
                continue;
            }
            for address in contact.original_locations(side) {
                let observed = readback.original_observations(&address)?;
                incomplete |= matches!(
                    observed.correspondence,
                    OriginalSampleProjection::Unresolved
                ) || matches!(
                    address,
                    OriginalGeometryLocation::CoordinateCircleWall { .. }
                ) && observed.ports.is_empty();
                ports.extend(
                    observed
                        .ports
                        .into_iter()
                        .map(|(port, _)| RenderPort { group, port }),
                );
            }
        }
        ports.sort_unstable();
        ports.dedup();
        Ok(RenderConstructionEvent {
            relationship,
            ports,
            incomplete,
        })
    }

    /// Lend one same-current selected native directory per group for this pass.
    fn original_domains(&self) -> Result<Vec<OriginalNativeDomain<'_>>> {
        self.groups
            .iter()
            .map(|source| source.stage.original_native_domain(&source.group.source))
            .collect()
    }

    /// Share source/image-bound lookup scratch across this immutable read phase.
    fn original_readbacks(&self) -> Vec<PreparedGeometryReadback<'_>> {
        self.groups
            .iter()
            .map(|source| source.stage.original_readback(&source.group.source))
            .collect()
    }

    /// Re-admit original shared geometry on ALL actual current rendering maps.
    ///
    /// Complete affine composition can establish whole straight interfaces.
    /// Unresolved/noncommuting maps remain native-working obligations; this
    /// query does not admit the complete drawing or waive source-domain/fields.
    pub(super) fn interface_geometry(
        &self,
        samples: &InterfaceSamples<'_>,
    ) -> Result<super::rendering::InterfaceGeometry> {
        let readbacks = self.original_readbacks();
        super::rendering::common_affine_interfaces(
            self.originals,
            samples,
            |group, lower, upper| self.group(group).stage.exact_tile_box_image(lower, upper),
            |group, address, expected| {
                use super::super::source_location::OriginalSampleProjection;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the shared-interface directory names this invocation's admitted readback groups"
                )]
                let readback = &readbacks[group];
                let observations = readback.original_observations(address)?;
                Ok(matches!(
                    observations.correspondence,
                    OriginalSampleProjection::Complete
                ) && observations
                    .ports
                    .into_iter()
                    .all(|(_, point)| point.all_geometry_uses_at(expected)))
            },
        )
    }

    /// Share one current selection with station synchronization and drawing.
    fn restrict_chart_interfaces(&self, samples: &mut InterfaceSamples<'_>) -> Result<()> {
        if !self.groups.iter().any(|group| {
            matches!(
                group.group.source,
                crate::geometry::OriginalSource::Chart(_)
            ) && group.stage.restricts_original_support()
        }) {
            return Ok(());
        }
        let restricted = self
            .groups
            .iter()
            .map(|group| group.stage.restricts_original_support())
            .collect::<Vec<_>>();
        samples.restrict_chart(&restricted, self.originals, || self.original_domains())
    }

    /// Union chosen interface fractions across all current rendering stages.
    ///
    /// Additional cuts from this SAME mapper are exported in original source
    /// coordinates and reprojected into every peer on the next pass. Policy
    /// retry creates fresh stages and reapplies this inert original intent.
    /// Native-only source locations and unresolved image construction stay
    /// explicit; neither can authorize grid publication or a common assignment.
    pub(super) fn synchronize_source_samples(
        mut self,
        interfaces: &mut InterfaceSamples<'_>,
    ) -> Result<JointSourceSampling<'source, 'pass, 'request, 'budget>> {
        interfaces.prepare_meridians(self.originals)?;
        self.restrict_chart_interfaces(interfaces)?;
        loop {
            let mut next = Vec::with_capacity(self.groups.len());
            let mut samples = Vec::with_capacity(self.groups.len());
            let mut geometry_changed = false;
            for (group, source) in self.groups.into_iter().enumerate() {
                if !source
                    .stage
                    .original_readback(&source.group.source)
                    .has_selected_geometry()?
                {
                    // Geometry exclusion does not retire the stage's independent
                    // field inputs, observations, guards or cumulative accounts.
                    next.push(source);
                    continue;
                }
                let addresses = interfaces.addresses(group)?;
                let (source, admission) = source.insert(self.budgets, &addresses)?;
                let progress = match admission {
                    SourceCutAdmission::Admitted(progress)
                    | SourceCutAdmission::NeedsProjection(progress)
                    | SourceCutAdmission::NeedsConstruction(progress) => progress,
                };
                geometry_changed |= progress.geometry_changed();
                let original = source.original_samples()?;
                samples.push((group, original));
                next.push(source);
            }
            self.groups = next;
            let (mut placement, mut construction) = (false, false);
            for source in &self.groups {
                match source.stage.image_admission() {
                    RequiredAdmission::Admitted(_) => {},
                    RequiredAdmission::NeedsSource(_) => placement = true,
                    RequiredAdmission::NeedsConstruction(_) => construction = true,
                }
            }
            let progress = interfaces.union_samples(self.originals, samples)?;
            // Lazy source materialization can change actual geometry before an
            // original address becomes projectable, without adding another
            // common fraction. Retry its owner on that genuine change; a cut
            // nomination alone cannot keep this loop or a mixed rebuild alive.
            if progress.advanced || geometry_changed && (placement || progress.needs_projection) {
                continue;
            }
            if placement || progress.needs_projection {
                return Ok(JointSourceSampling::NeedsProjection(
                    PendingJointTileStages { stages: self },
                ));
            }
            if construction {
                return Ok(JointSourceSampling::NeedsConstruction(
                    PendingJointTileStages { stages: self },
                ));
            }
            return Ok(JointSourceSampling::Synchronized(self));
        }
    }

    /// Route all bounded original members once, then execute their final fields.
    ///
    /// An undivided native Full/background returns the complete stage set to
    /// the enclosing controller. No bounded sibling or unfinished field result
    /// is published on that path. Member liveness and collapse are decided
    /// across the common final grid, including independent field-interest linework.
    #[cfg(test)]
    fn finish_bounded(
        self,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<JointGridFinish<'source, 'pass, 'request, 'budget>> {
        self.finish_bounded_with_candidates(&[], buffer, clip, track_collapse)
    }

    /// Route bounded members using the current checked coordinate assignment.
    fn finish_bounded_with_candidates(
        self,
        candidates: &[super::super::construction::CheckedConstruction<[ExactRational; 2]>],
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<JointGridFinish<'source, 'pass, 'request, 'budget>> {
        let mut stages = self;
        match stages.prepare_bounded(candidates, buffer, clip, track_collapse, false)? {
            Ok(prepared) => Ok(JointGridFinish::Finished(stages.publish_bounded(prepared)?)),
            Err(group) => Ok(JointGridFinish::NeedsBackground { stages, group }),
        }
    }

    /// Collect and route once while retaining stages and independent field uses.
    fn prepare_bounded(
        &mut self,
        candidates: &[super::super::construction::CheckedConstruction<[ExactRational; 2]>],
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
        prove_open: bool,
    ) -> Result<std::result::Result<PreparedBoundedGrid, usize>> {
        let mut inputs = JointGridInput::default();
        let mut remaining = std::mem::take(&mut self.groups).into_iter();
        while let Some(source) = remaining.next() {
            let (source, input) =
                source.collect(self.budgets, candidates.get(self.groups.len()))?;
            self.groups.push(source);
            let Some(input) = input else {
                let group = self.groups.len().wrapping_sub(1);
                self.groups.extend(remaining);
                return Ok(Err(group));
            };
            inputs.push(
                &self
                    .groups
                    .last()
                    .expect("the current source was retained")
                    .group
                    .rows,
                input,
            );
        }
        let JointGridInput {
            polygons,
            eligibility,
            sources,
        } = inputs;
        let routed = self.grid.prepare_coverage_paths_proving_open(
            polygons,
            eligibility,
            self.budgets.len(),
            buffer,
            clip,
            track_collapse,
            prove_open,
            GridFeatureBudgets::Rows(&mut *self.budgets),
        )?;
        Ok(Ok(PreparedBoundedGrid {
            sources,
            routed,
            endpoint_visits: BTreeSet::new(),
            excluded_event_ports: BTreeSet::new(),
        }))
    }

    fn publish_bounded(self, prepared: PreparedBoundedGrid) -> Result<Vec<(Option<Shape>, bool)>> {
        let PreparedBoundedGrid {
            sources,
            routed,
            endpoint_visits,
            ..
        } = prepared;
        let ring_paths = sources.last().map_or(0, |source| source.rings.end);
        let visits = source_visits(&sources, ring_paths, &routed.visits);
        for ((group, source), visits) in self.groups.into_iter().zip(&sources).zip(visits) {
            group.finish_fields(
                self.budgets,
                &source.bindings,
                visits.into_iter().map(|(local, index)| {
                    #[expect(clippy::indexing_slicing, reason = "source_visits partitions the same routed visit bank by its own original ordinal")]
                    let visit = &routed.visits[index];
                    (
                        local,
                        visit,
                        routed.visit_origin(visit),
                        endpoint_visits.contains(&index),
                    )
                }),
            )?;
        }
        Ok(routed.rows)
    }
}

impl<'source, 'pass, 'request, 'budget, 'directory>
    SourceCheckedRenderStages<'source, 'pass, 'request, 'budget, 'directory>
{
    /// Identity after joint source and event agreement, not a source-only port ID.
    #[expect(
        clippy::indexing_slicing,
        reason = "assignment publishes one identity for each admitted port of every group"
    )]
    fn joint_identity(&self, group: usize, port: usize) -> usize {
        self.identities[group][port]
    }

    /// Import every current port/chord together in ONE rational proof frame.
    ///
    /// The known source/event identity partition is supplied, not reconstructed
    /// from coincident XY. New contacts return native feedback rather than being
    /// accepted by another noder. Target coordinates never become original input.
    pub(super) fn rebuild_incidence(
        self,
    ) -> Result<JointDrawingConstruction<'source, 'pass, 'request, 'budget, 'directory>> {
        use super::rendering::drawing::{self, RenderDrawingAttempt, RenderVertex};
        use crate::geometry::space_conversion::cartesian::{CartesianFrame as _, TileFrame};
        let geometry = self
            .stages
            .original_readbacks()
            .iter()
            .map(PreparedGeometryReadback::has_selected_geometry)
            .collect::<Result<Vec<_>>>()?;
        let vertices = self
            .stages
            .groups
            .iter()
            .zip(&geometry)
            .enumerate()
            .map(|(group, (source, &selected))| {
                if !selected {
                    return Ok(Vec::new());
                }
                source
                    .stage
                    .coordinate_positions()
                    .iter()
                    .enumerate()
                    .map(|(port, _)| {
                        Ok(RenderVertex {
                            identity: self.joint_identity(group, port),
                            point: TileFrame::admission_coordinates(self.coordinates(group, port))?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let chords = self
            .stages
            .groups
            .iter()
            .zip(geometry)
            .map(|(source, selected)| {
                if selected {
                    source.stage.coordinate_intervals()
                } else {
                    Vec::new()
                }
            })
            .collect();
        Ok(match drawing::rebuild(vertices, chords)? {
            RenderDrawingAttempt::Incidence { cells, inputs } => {
                let drawing = JointRenderDrawing {
                    source: self,
                    cells,
                    inputs,
                };
                if let Some((pair, contact)) = drawing.check_original_rotations()? {
                    let JointRenderDrawing { source, inputs, .. } = drawing;
                    JointDrawingConstruction::SourceFeedback {
                        source,
                        inputs,
                        problem: MixedIncidenceProblem::Rotation { pair, contact },
                    }
                } else {
                    JointDrawingConstruction::IncidenceChecked(drawing)
                }
            },
            RenderDrawingAttempt::Conflict { problem, inputs } => {
                let problem = self.name_incidence_problem(problem, &inputs)?;
                JointDrawingConstruction::SourceFeedback {
                    source: self,
                    problem,
                    inputs,
                }
            },
        })
    }

    /// Recover actual source ports for a rejected mixed-incidence witness.
    ///
    /// Identity collisions are located only after the known-incidence owner
    /// reports one. The positive affine proof frame preserves exact equality,
    /// so the held tile coordinates identify the same conflicting source uses.
    fn name_incidence_problem(
        &self,
        problem: KnownIncidenceProblem,
        inputs: &super::rendering::drawing::RenderDrawingInputs,
    ) -> Result<MixedIncidenceProblem> {
        Ok(match problem {
            KnownIncidenceProblem::Identity => {
                let mut ports = inputs.vertices.clone();
                try_sort_by(&mut ports, |a, b| {
                    let a = self.coordinates(a.group, a.port);
                    let b = self.coordinates(b.group, b.port);
                    let x = a[0].try_cmp(&b[0])?;
                    if x.is_eq() {
                        a[1].try_cmp(&b[1])
                    } else {
                        Ok(x)
                    }
                })?;
                let mut collision = None;
                for &[a, b] in ports.array_windows::<2>() {
                    let first = self.coordinates(a.group, a.port);
                    let second = self.coordinates(b.group, b.port);
                    if first[0].try_cmp(&second[0])?.is_eq()
                        && first[1].try_cmp(&second[1])?.is_eq()
                    {
                        collision = Some([a, b]);
                        break;
                    }
                }
                MixedIncidenceProblem::Identity(
                    collision
                        .expect("the known-incidence owner reported an exact identity collision"),
                )
            },
            KnownIncidenceProblem::Edges(edges) => MixedIncidenceProblem::Edges(edges),
            KnownIncidenceProblem::Point { vertex, edge } => MixedIncidenceProblem::Point {
                vertex: *inputs
                    .vertices
                    .get(vertex as usize)
                    .expect("the rejected vertex belongs to the mixed drawing"),
                edge,
            },
        })
    }

    /// Nominate actual chord midpoints adjacent to this retained relationship.
    ///
    /// Original events locate current ports through their source owner. Only
    /// current edges incident to those source-known physical identities are
    /// nominated, keeping every independent use of each edge. A chord half is
    /// a geometric hint, never a copied original/native/field fraction.
    fn relationship_refinements(
        &self,
        relationships: impl IntoIterator<Item = super::rendering::RenderRelationship>,
        inputs: &super::rendering::drawing::RenderDrawingInputs,
    ) -> Result<Vec<MixedSourceRefinement>> {
        use super::rendering::RenderRelationship;
        let readbacks = self.stages.original_readbacks();
        let geometry = readbacks
            .iter()
            .map(PreparedGeometryReadback::has_selected_geometry)
            .collect::<Result<Vec<_>>>()?;
        let directory = self.samples.directory();
        let mut identities = BTreeSet::new();
        for relationship in relationships {
            let mut append = |groups, event: &super::contacts::ContactEvent| -> Result<()> {
                identities.extend(
                    self.stages
                        .construction_event(&readbacks, relationship, groups, event, &geometry)?
                        .ports
                        .into_iter()
                        .map(|port| (port.group, self.joint_identity(port.group, port.port))),
                );
                Ok(())
            };
            match relationship {
                RenderRelationship::Contact { pair, event } => {
                    let (_, _, groups, event) = directory
                        .contact_events()
                        .find(|&(p, e, ..)| p == pair && e == event)
                        .expect("source correction names a retained original contact");
                    append(groups, event)?;
                },
                RenderRelationship::SharedInterval(index) => {
                    let (groups, _) = directory
                        .shared_intervals()
                        .nth(index)
                        .expect("source correction names a retained original interval");
                    for contact in self.samples.shared_events(index)? {
                        append(groups, &contact)?;
                    }
                },
            }
        }
        let mut output = Vec::new();
        for uses in &inputs.edges {
            if !uses.iter().any(|use_| {
                use_.interval.samples.iter().any(|sample| {
                    identities.contains(&(use_.group, self.joint_identity(use_.group, sample.port)))
                })
            }) {
                continue;
            }
            output.extend(uses.iter().map(|use_| MixedSourceRefinement {
                group: use_.group,
                interval: use_.interval.clone(),
                near: ChordFraction {
                    parameter: ExactRational::from_f64(0.5),
                },
            }));
        }
        Ok(output)
    }

    /// Route a mixed conflict to its actual current source chords on demand.
    ///
    /// This issues only geometric seeds on held target chords. It neither
    /// creates original locations nor changes source identities or fields.
    pub(super) fn incidence_refinements(
        &self,
        problem: MixedIncidenceProblem,
        inputs: &super::rendering::drawing::RenderDrawingInputs,
    ) -> Result<Vec<MixedSourceRefinement>> {
        use crate::geometry::segments::projection::project_rational_segment;

        let mut refinements = Vec::new();
        let mut add = |edge: usize, hints: &[[ExactRational; 2]]| -> Result<()> {
            for use_ in inputs.edges.get(edge).expect("the mixed edge is retained") {
                // The source action consumes this interval's directed chord,
                // not the possibly reversed canonical mixed-input edge.
                let endpoints = use_
                    .interval
                    .samples
                    .each_ref()
                    .map(|sample| self.coordinates(use_.group, sample.port).clone());
                for hint in hints {
                    refinements.push(MixedSourceRefinement {
                        group: use_.group,
                        interval: use_.interval.clone(),
                        near: ChordFraction {
                            parameter: project_rational_segment(&endpoints, hint)?,
                        },
                    });
                }
            }
            Ok(())
        };
        match problem {
            MixedIncidenceProblem::FaceInputs { edges } => {
                for edge in edges {
                    let representative = inputs
                        .edge_uses(edge)
                        .first()
                        .expect("each retained mixed edge has a source use");
                    let points = representative
                        .interval
                        .samples
                        .each_ref()
                        .map(|sample| self.coordinates(representative.group, sample.port));
                    let hint = [
                        points[0][0]
                            .try_add(&points[1][0])?
                            .try_quotient(&ExactRational::from_f64(2.0))?,
                        points[0][1]
                            .try_add(&points[1][1])?
                            .try_quotient(&ExactRational::from_f64(2.0))?,
                    ];
                    add(edge, &[hint])?;
                }
            },
            MixedIncidenceProblem::Hosts { germs } => {
                let mut requests = Vec::new();
                for germ in germs {
                    requests.extend(
                        self.incidence_refinements(MixedIncidenceProblem::Host { germ }, inputs)?,
                    );
                }
                return Ok(requests);
            },
            MixedIncidenceProblem::Host { germ } => {
                use super::super::source_location::{SurvivingNativeUse, SurvivingRootUse};
                use super::rendering::hosts::{GermFragment, germ_fragment};
                let (groups, germ) = self
                    .samples
                    .directory()
                    .host_germs()
                    .nth(germ)
                    .expect("host feedback retains its original directed germ");
                let source = self.stages.group(groups[1]);
                let domain = source.stage.original_native_domain(&source.group.source)?;
                if domain.excludes_all_geometry() {
                    return Ok(refinements);
                }
                let mut selected_spans = Vec::new();
                let mut geometry_germs = vec![germ.foreign.clone()];
                match &germ.foreign {
                    [
                        OriginalGeometryLocation::NativeSpan { span: a, .. },
                        OriginalGeometryLocation::NativeSpan { span: b, .. },
                    ] if a == b => {
                        for use_ in domain.uses(*a) {
                            if let SurvivingNativeUse::Span(SurvivingNativeSpan {
                                current_span,
                                ..
                            }) = use_
                            {
                                selected_spans.push(*current_span);
                            }
                        }
                    },
                    [
                        OriginalGeometryLocation::Root { root: a, .. },
                        OriginalGeometryLocation::Root { root: b, .. },
                    ] if a == b => {
                        if let Some(roots) = domain.cartesian_roots()? {
                            let Some(uses) = roots.uses(*a) else {
                                return Ok(refinements);
                            };
                            for use_ in uses {
                                if let SurvivingRootUse::Span {
                                    native: SurvivingNativeSpan { current_span, .. },
                                    ..
                                } = use_?
                                {
                                    selected_spans.push(*current_span);
                                }
                            }
                        } else if let Some(roots) = domain.spherical_roots()? {
                            let Some(chain) = roots.native_germ(germ.foreign.each_ref())? else {
                                return Ok(refinements);
                            };
                            geometry_germs.clear();
                            for interval in chain {
                                let directed = interval.directed().map(Clone::clone);
                                geometry_germs.push(directed.map(|parameter| {
                                    OriginalGeometryLocation::NativeSpan {
                                        span: interval.span(),
                                        parameter,
                                    }
                                }));
                                for use_ in domain.uses(interval.span()) {
                                    if let SurvivingNativeUse::Span(SurvivingNativeSpan {
                                        current_span,
                                        ..
                                    }) = use_
                                    {
                                        selected_spans.push(*current_span);
                                    }
                                }
                            }
                        } else {
                            return Ok(refinements);
                        }
                    },
                    _ => return Ok(refinements),
                }
                // Nominate actual selected current samplers through their
                // geometry-clock loan. An unavailable Root relation or singleton
                // never becomes subdivision of independent field-root inputs.
                for (edge, uses) in inputs.edges.iter().enumerate() {
                    let mut named = false;
                    for use_ in uses.iter().filter(|use_| use_.group == groups[1]) {
                        if !selected_spans.contains(&use_.interval.span) {
                            continue;
                        }
                        let Some(ancestry) = source
                            .stage
                            .original_interval_uses(&source.group.source, &use_.interval)?
                        else {
                            continue;
                        };
                        for original in ancestry {
                            for geometry_germ in &geometry_germs {
                                named |= !matches!(
                                    germ_fragment(geometry_germ, &original)?,
                                    GermFragment::Different
                                );
                            }
                        }
                    }
                    if named {
                        let use_ = uses
                            .first()
                            .expect("a named source germ has a contributing use");
                        let points = use_
                            .interval
                            .samples
                            .each_ref()
                            .map(|sample| self.coordinates(use_.group, sample.port));
                        let hint = [
                            points[0][0]
                                .try_add(&points[1][0])?
                                .try_quotient(&ExactRational::from_f64(2.0))?,
                            points[0][1]
                                .try_add(&points[1][1])?
                                .try_quotient(&ExactRational::from_f64(2.0))?,
                        ];
                        add(edge, &[hint])?;
                    }
                }
            },
            MixedIncidenceProblem::Rotation { pair, contact } => {
                return self.relationship_refinements(
                    [super::rendering::RenderRelationship::Contact {
                        pair,
                        event: contact,
                    }],
                    inputs,
                );
            },
            MixedIncidenceProblem::Interfaces { relationships } => {
                return self.relationship_refinements(relationships, inputs);
            },
            MixedIncidenceProblem::Edges([first, second]) => {
                for (edge, other) in [(first, second), (second, first)] {
                    let representative = inputs
                        .edges
                        .get(other)
                        .expect("the mixed edge is retained")
                        .first()
                        .expect("each retained mixed edge has a source use");
                    let hints =
                        representative.interval.samples.each_ref().map(|sample| {
                            self.coordinates(representative.group, sample.port).clone()
                        });
                    add(edge, &hints)?;
                }
            },
            MixedIncidenceProblem::Point { vertex, edge } => {
                add(
                    edge,
                    std::slice::from_ref(self.coordinates(vertex.group, vertex.port)),
                )?;
            },
            MixedIncidenceProblem::Identity(ports) => {
                let identity = |port: super::rendering::RenderPort| {
                    *self
                        .identities
                        .get(port.group)
                        .and_then(|group| group.get(port.port))
                        .expect("the source port has an admitted mixed identity")
                };
                let identities = ports.map(&identity);
                let hint = self.coordinates(ports[0].group, ports[0].port);
                for (edge, uses) in inputs.edges.iter().enumerate() {
                    if uses.iter().any(|use_| {
                        use_.interval.samples.iter().any(|sample| {
                            identities.contains(&identity(super::rendering::RenderPort {
                                group: use_.group,
                                port: sample.port,
                            }))
                        })
                    }) {
                        add(edge, std::slice::from_ref(hint))?;
                    }
                }
            },
        }
        Ok(refinements)
    }

    /// Borrow the checked candidate in its continuous downward-tile frame.
    ///
    /// No observation, source field request or literal output is replaced.
    pub(super) fn coordinates(&self, group: usize, port: usize) -> &[ExactRational; 2] {
        self.candidates
            .get(group)
            .expect("checked source group")
            .coordinates()
            .get(&port)
            .unwrap_or_else(|| {
                self.stages
                    .groups
                    .get(group)
                    .expect("checked source group")
                    .stage
                    .coordinate_positions()
                    .get(port)
                    .expect("checked image port")
                    .tile_coordinates()
            })
    }
}

impl<'source, 'pass, 'request, 'budget, 'directory>
    JointRenderDrawing<'source, 'pass, 'request, 'budget, 'directory>
{
    /// Publish a checked drawing only after host and whole-interface admission.
    ///
    /// Pending results retain this drawing, its checked coordinates and identity
    /// partition, the original source images and the same cumulative accounts.
    /// Background handling retains the same original authority and held request.
    pub(super) fn finish_bounded(
        self,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<CheckedGridFinish<'source, 'pass, 'request, 'budget, 'directory>> {
        let mut drawing = self;
        let mut prepared = None;
        let mut check = drawing.check_hosts()?;
        if clip && matches!(check, RenderHostCheck::Unresolved(_)) {
            let source = &mut drawing.source;
            if let Ok(mut route) = source.stages.prepare_bounded(
                &source.candidates,
                buffer,
                clip,
                track_collapse,
                true,
            )? {
                check = drawing.check_hosts_with_route(Some(&mut route))?;
                prepared = Some(route);
            }
        }
        if !matches!(check, RenderHostCheck::Consistent) {
            return Ok(CheckedGridFinish::NeedsHosts { drawing, check });
        }
        match drawing
            .source
            .stages
            .interface_geometry(&drawing.source.samples)?
        {
            super::rendering::InterfaceGeometry::CommonAffine => {},
            super::rendering::InterfaceGeometry::NeedsConstruction(relationships) => {
                let relationships = drawing.unrealized_relationships(relationships)?;
                if !relationships.is_empty() {
                    return Ok(CheckedGridFinish::NeedsInterfaces {
                        drawing,
                        relationships,
                    });
                }
            },
        }
        if let Some(prepared) = prepared {
            return Ok(CheckedGridFinish::Finished(
                drawing.source.stages.publish_bounded(prepared)?,
            ));
        }
        let Self {
            source:
                SourceCheckedRenderStages {
                    stages,
                    samples,
                    candidates,
                    identities,
                },
            cells,
            inputs,
        } = drawing;
        match stages.finish_bounded_with_candidates(&candidates, buffer, clip, track_collapse)? {
            JointGridFinish::Finished(rows) => Ok(CheckedGridFinish::Finished(rows)),
            JointGridFinish::NeedsBackground { stages, group } => {
                Ok(CheckedGridFinish::NeedsBackground(PendingBackground {
                    drawing: Self {
                        source: SourceCheckedRenderStages {
                            stages,
                            samples,
                            candidates,
                            identities,
                        },
                        cells,
                        inputs,
                    },
                    group,
                }))
            },
        }
    }

    /// Discharge complete contacts and qualified axes on this checked mixed drawing.
    ///
    /// A contact consumes its source-checked all-port construction and one mixed
    /// node. A shared interval additionally needs a whole current map/input law,
    /// and every consecutive shared station must have the same checked mixed
    /// edge with matching original interval ancestry on both sides.
    /// Incomplete, multiply banked or partially matched uses stay pending.
    #[expect(
        clippy::indexing_slicing,
        reason = "relationship, port and node IDs belong to this admitted mixed drawing"
    )]
    fn unrealized_relationships(
        &self,
        relationships: Vec<super::rendering::RenderRelationship>,
    ) -> Result<Vec<super::rendering::RenderRelationship>> {
        use super::rendering::RenderRelationship;
        use super::shared::RetainedSharedInterval;
        use crate::geometry::graph::CellTopology as _;

        if relationships.is_empty() {
            return Ok(relationships);
        }
        let readbacks = self.source.stages.original_readbacks();
        let native_domains = std::cell::OnceCell::new();
        let mut root_domains = std::collections::BTreeMap::new();
        let geometry = readbacks
            .iter()
            .map(PreparedGeometryReadback::has_selected_geometry)
            .collect::<Result<Vec<_>>>()?;
        let directory = self.source.samples.directory();
        let contacts = directory
            .contact_events()
            .map(|(pair, event, groups, contact)| ((pair, event), (groups, contact)))
            .collect::<std::collections::BTreeMap<_, _>>();
        let shared = directory.shared_intervals().collect::<Vec<_>>();
        let mut nodes = std::collections::BTreeMap::new();
        for (vertex, port) in self.inputs.vertices.iter().enumerate() {
            let identity = self.source.joint_identity(port.group, port.port);
            let vertex = u32::try_from(vertex).expect("admitted mixed source vertex");
            nodes.insert(identity, self.cells.input_node_image(vertex));
        }
        let mut edges = std::collections::BTreeMap::new();
        for span in 0..self.cells.span_count() {
            let mut endpoints = self.cells.span_nodes(span);
            endpoints.sort_unstable();
            edges.insert(endpoints, span);
        }
        let mut remaining = Vec::new();
        for relationship in relationships {
            let groups = match relationship {
                RenderRelationship::Contact { pair, event } => contacts[&(pair, event)].0,
                RenderRelationship::SharedInterval(index) => shared[index].0,
            };
            if groups.iter().any(|&group| !geometry[group]) {
                // This is a complete source-owned geometry exclusion, not an
                // empty span index or a field exclusion. No two-sided current
                // relationship remains for this pair to draw.
                continue;
            }
            let admitted = match relationship {
                RenderRelationship::Contact { pair, event } => {
                    let (groups, contact) = contacts[&(pair, event)];
                    self.identity_event_nodes(
                        &readbacks,
                        relationship,
                        groups,
                        contact,
                        &nodes,
                        &geometry,
                    )?
                    .is_some()
                },
                RenderRelationship::SharedInterval(index) => {
                    let (groups, original) = shared[index];
                    let native_domains =
                        native_domains.get_or_try_init(|| self.source.stages.original_domains())?;
                    if !matches!(
                        original,
                        RetainedSharedInterval::Meridian(_)
                            | RetainedSharedInterval::Equator(_, _)
                            | RetainedSharedInterval::ChartEquator(_)
                            | RetainedSharedInterval::MercatorAxis(_)
                    ) || !self.source.stages.common_axis_render_map(
                        RenderInputs {
                            readbacks: &readbacks,
                            domains: native_domains,
                            geometry: &geometry,
                        },
                        &self.source.samples,
                        relationship,
                        &mut None,
                    )? {
                        false
                    } else {
                        let mut admitted = true;
                        let mut previous = None;
                        let exact = self.source.samples.exact_meridian_origins(index);
                        for (ordinal, contact) in self
                            .source
                            .samples
                            .shared_events(index)?
                            .into_iter()
                            .enumerate()
                        {
                            let Some(current) = self.identity_event_nodes(
                                &readbacks,
                                relationship,
                                groups,
                                &contact,
                                &nodes,
                                &geometry,
                            )?
                            else {
                                admitted = false;
                                break;
                            };
                            if let Some((previous_contact, previous_nodes)) = previous
                                && !self.identity_shared_edge(
                                    groups,
                                    original,
                                    exact.map(|(law, origins)| {
                                        (law, [
                                            &origins[ordinal.wrapping_sub(1)],
                                            &origins[ordinal],
                                        ])
                                    }),
                                    native_domains,
                                    &mut root_domains,
                                    [&previous_contact, &contact],
                                    previous_nodes,
                                    current,
                                    &edges,
                                )?
                            {
                                admitted = false;
                                break;
                            }
                            previous = Some((contact, current));
                        }
                        admitted
                    }
                },
            };
            if !admitted {
                remaining.push(relationship);
            }
        }
        Ok(remaining)
    }
}

impl JointTileStages<'_, '_, '_, '_> {
    /// Requalify a retained source relationship on the actual held render maps.
    ///
    /// Coordinate identity preserves the original locus but not a derived
    /// source's current bank or point inputs; those remain source-qualified.
    /// Otherwise every participant must lend the same exact fixed-affine image of the
    /// original point or whole meridian segment. Angular originals can also share
    /// a fixed raw Mercator kernel or an actual borrowed fixed native map. The
    /// current source separately qualifies the original locus and input bank;
    /// map identity alone supplies no parameter commutation or source admission.
    /// Point nomination and the mixed graph still separately check every actual
    /// use and current station.
    fn common_axis_render_map(
        &self,
        inputs: RenderInputs<'_, '_>,
        samples: &InterfaceSamples<'_>,
        relationship: super::rendering::RenderRelationship,
        station: &mut Option<(usize, axis_inputs::CurrentStation)>,
    ) -> Result<bool> {
        use super::rendering::RenderRelationship;
        let directory = samples.directory();
        let projected = match relationship {
            RenderRelationship::SharedInterval(index) => directory
                .shared_intervals()
                .nth(index)
                .and_then(|(groups, original)| match original {
                    super::shared::RetainedSharedInterval::MercatorAxis(interval) => {
                        Some((groups, interval, None))
                    },
                    super::shared::RetainedSharedInterval::ExactIdentity(_)
                    | super::shared::RetainedSharedInterval::FixedAffine(_)
                    | super::shared::RetainedSharedInterval::MercatorParallel(_)
                    | super::shared::RetainedSharedInterval::Meridian(_)
                    | super::shared::RetainedSharedInterval::Equator(..)
                    | super::shared::RetainedSharedInterval::ChartEquator(_) => None,
                }),
            RenderRelationship::Contact { pair, event } => {
                let (_, _, groups, contact) = directory
                    .contact_events()
                    .find(|&(p, e, ..)| p == pair && e == event)
                    .expect("the retained contact belongs to this directory");
                let mut projected = None;
                for (pair, original) in directory.shared_intervals() {
                    let super::shared::RetainedSharedInterval::MercatorAxis(interval) = original
                    else {
                        continue;
                    };
                    if pair == groups && interval.anchors(contact)? {
                        projected = Some((groups, interval, Some(contact)));
                        break;
                    }
                }
                projected
            },
        };
        if let Some((groups, interval, contact)) = projected {
            return self.projected_axis_render_map(
                inputs,
                relationship,
                groups,
                interval,
                contact,
                station,
            );
        }
        let (groups, ends) = match relationship {
            RenderRelationship::Contact { pair, event } => {
                let (_, _, groups, contact) = directory
                    .contact_events()
                    .find(|&(p, e, ..)| p == pair && e == event)
                    .expect("the retained contact belongs to this directory");
                (groups, [contact.clone(), contact.clone()])
            },
            RenderRelationship::SharedInterval(index) => {
                let (groups, original) = directory
                    .shared_intervals()
                    .nth(index)
                    .expect("the retained shared interval belongs to this directory");
                if !matches!(
                    original,
                    super::shared::RetainedSharedInterval::Meridian(_)
                        | super::shared::RetainedSharedInterval::Equator(_, _)
                        | super::shared::RetainedSharedInterval::ChartEquator(_)
                ) {
                    return Ok(false);
                }
                (groups, [
                    samples.original_sample(index, &ExactRational::zero())?,
                    samples.original_sample(index, &ExactRational::one())?,
                ])
            },
        };
        let paired = groups.map(|group| (group, self.group(group), inputs.at(group)));
        let common_identity = paired
            .iter()
            .filter(|(_, _, input)| input.has_geometry)
            .all(|(_, source, _)| source.request.is_coordinate_identity());
        let common_raw_mercator = !common_identity
            && paired
                .iter()
                .filter(|(_, _, input)| input.has_geometry)
                .all(|(_, source, _)| {
                    source.request.is_raw_web_mercator_forward()
                        && matches!(
                            source.request.source_coordinate_sheet(),
                            crate::crs::SourceCoordinateSheet::Geographic(frame)
                                if frame == crate::geographic::GeographicFrame::crs84()
                        )
                });
        let common_fixed = if !common_identity
            && !common_raw_mercator
            && paired.iter().all(|(_, _, input)| input.has_geometry)
        {
            let requests = paired.map(|(_, source, _)| source.request);
            requests[0].common_fixed_xy_map(requests[1])?
        } else {
            None
        };
        let common_angular_map = common_identity || common_raw_mercator || common_fixed.is_some();
        let contact_inputs =
            if common_angular_map && matches!(relationship, RenderRelationship::Contact { .. }) {
                let contact = self.construction_event(
                    inputs.readbacks,
                    relationship,
                    groups,
                    &ends[0],
                    inputs.geometry,
                )?;
                if contact.incomplete {
                    return Ok(false);
                }
                Some(contact)
            } else {
                None
            };
        let literal_ports = if contact_inputs.is_some() {
            axis_inputs::literal_contact_ports(
                paired.map(|(_, source, _)| source),
                paired.map(|(_, _, input)| input.readback),
                paired.map(|(_, _, input)| input.domain),
                &ends[0],
                paired.map(|(_, _, input)| input.has_geometry),
            )?
        } else {
            None
        };
        let mut image = None;
        for (pair_side, (group, source, input)) in
            super::relation::PairSide::ALL.into_iter().zip(paired)
        {
            if !input.has_geometry {
                continue;
            }
            let unchanged_native = match (&source.stage, &source.group.source) {
                (
                    PreparedTileRegion::Chart(plan),
                    crate::geometry::OriginalSource::Chart(original),
                ) => matches!(
                    &plan.assignment.complex,
                    super::super::SourceView::Native(current)
                        if std::sync::Arc::ptr_eq(current, original)
                ),
                (
                    PreparedTileRegion::Spherical(plan),
                    crate::geometry::OriginalSource::Spherical(original),
                ) => matches!(
                    &plan.assignment.complex,
                    super::super::SourceView::Native(current)
                        if std::sync::Arc::ptr_eq(current, original)
                ),
                _ => false,
            };
            // The native loan only relates equal source XY. Even an unchanged
            // original must qualify its actual input law before using that loan.
            let check_inputs = common_angular_map && (!unchanged_native || common_fixed.is_some());
            let addresses = ends
                .each_ref()
                .map(|end| end.original_locations(pair_side).collect::<Vec<_>>());
            if addresses[0].is_empty() || addresses[0].len() != addresses[1].len() {
                return Ok(false);
            }
            let mut contact_nodes = BTreeSet::new();
            if check_inputs && !input.domain.is_complete() {
                return Ok(false);
            }
            for (first, last) in addresses[0].iter().zip(&addresses[1]) {
                if check_inputs && literal_ports.is_none() {
                    if contact_inputs.is_some() {
                        contact_nodes.extend(axis_inputs::current_contact_nodes(
                            source,
                            input.domain,
                            first,
                        )?);
                    } else if !axis_inputs::current_inputs(source, input.domain, [first, last])? {
                        return Ok(false);
                    }
                }
                let first = source.group.geometry_at(first)?;
                let last = source.group.geometry_at(last)?;
                if common_angular_map {
                    if common_identity {
                        // Identity preserves the admitted source spelling even
                        // on a seam or pole. Any derived input bank was
                        // independently checked above.
                        continue;
                    }
                    let [first, last] = [first, last].map(|point| {
                        Ok::<_, crate::error::Error>([point[0].round()?, point[1].round()?])
                    });
                    let [first, last] = [first?, last?];
                    let ordinary = crate::geometry::Bounds::new_raw(
                        first[0].min(last[0]),
                        first[1].min(last[1]),
                        first[0].max(last[0]),
                        first[1].max(last[1]),
                    );
                    let (crate::geometry::TopologyDomain::Chart(frame)
                    | crate::geometry::TopologyDomain::Spherical(frame)) =
                        source.request.source_domain()
                    else {
                        return Ok(false);
                    };
                    if !frame.bounds_certify_ordinary_support(ordinary) {
                        return Ok(false);
                    }
                    continue;
                }
                let SourcePositionBounds { lower, upper } =
                    SourcePositionBounds::from_points([first, last])?;
                let Some(current) = source.stage.exact_tile_box_image(&lower, &upper)? else {
                    return Ok(false);
                };
                if let Some(previous) = &image {
                    if *previous != current {
                        return Ok(false);
                    }
                } else {
                    image = Some(current);
                }
            }
            if check_inputs && let Some(contact) = &contact_inputs {
                for port in contact.ports.iter().filter(|port| port.group == group) {
                    if let Some(ports) = &literal_ports {
                        if !pair_side.select(ports).contains(&port.port) {
                            return Ok(false);
                        }
                        continue;
                    }
                    let Some(node) = axis_inputs::current_node(source, port.port) else {
                        return Ok(false);
                    };
                    if !contact_nodes.contains(&node) {
                        return Ok(false);
                    }
                }
            }
        }
        if let Some(relation) = common_fixed {
            relation.check()?;
        }
        Ok(common_angular_map || image.is_some())
    }

    /// Compose the captured latitude/Y law with THIS raw-forward/identity pair.
    ///
    /// The literal plane's complete current inputs are checked independently of
    /// the Chart's whole longitude-bank producer. Every current contact port
    /// retains its actual source inputs; mixed stations, edges, rotations, hosts and
    /// independent fields still pass their existing owning checks.
    fn projected_axis_render_map(
        &self,
        inputs: RenderInputs<'_, '_>,
        relationship: super::rendering::RenderRelationship,
        groups: [usize; 2],
        interval: &super::shared::MercatorAxisInterval,
        contact: Option<&super::contacts::ContactEvent>,
        station: &mut Option<(usize, axis_inputs::CurrentStation)>,
    ) -> Result<bool> {
        use super::relation::PairSide;

        let paired = groups.map(|group| (group, self.group(group), inputs.at(group)));
        let mut nodes = [BTreeSet::new(), BTreeSet::new()];
        for ((side, (group, source, input)), nodes) in
            PairSide::ALL.into_iter().zip(paired).zip(&mut nodes)
        {
            if !input.has_geometry {
                continue;
            }
            let coordinates = source.request;
            if side == interval.chart_side() {
                if !coordinates.is_raw_web_mercator_forward()
                    || !matches!(
                        coordinates.source_coordinate_sheet(),
                        crate::crs::SourceCoordinateSheet::Geographic(frame)
                            if frame == crate::geographic::GeographicFrame::crs84()
                    )
                {
                    return Ok(false);
                }
                for original in interval.native_occurrences(side) {
                    if interval.is_parallel() {
                        let mut split = None;
                        let Some(current) = axis_inputs::literal_current(
                            source,
                            input.domain,
                            original.span,
                            &mut split,
                        )?
                        else {
                            *station = split.map(|split| (group, split));
                            return Ok(false);
                        };
                        nodes.extend(current);
                        continue;
                    }
                    let addresses = original.parameters.each_ref().map(|parameter| {
                        OriginalGeometryLocation::NativeSpan {
                            span: original.span,
                            parameter: parameter.clone(),
                        }
                    });
                    if !axis_inputs::current_inputs(source, input.domain, addresses.each_ref())? {
                        return Ok(false);
                    }
                    nodes.extend(axis_inputs::current_contact_nodes(
                        source,
                        input.domain,
                        &addresses[0],
                    )?);
                }
            } else {
                if !coordinates.is_coordinate_identity() {
                    return Ok(false);
                }
                for original in interval.native_occurrences(side) {
                    let mut split = None;
                    let Some(current) = axis_inputs::literal_current(
                        source,
                        input.domain,
                        original.span,
                        &mut split,
                    )?
                    else {
                        *station = split.map(|split| (group, split));
                        return Ok(false);
                    };
                    nodes.extend(current);
                }
            }
        }
        if let Some(contact) = contact {
            let current = self.construction_event(
                inputs.readbacks,
                relationship,
                groups,
                contact,
                inputs.geometry,
            )?;
            if current.incomplete {
                return Ok(false);
            }
            let mut literal = [Vec::new(), Vec::new()];
            let mut complete = true;
            for ((side, (_, source, input)), literal) in
                PairSide::ALL.into_iter().zip(paired).zip(&mut literal)
            {
                if !input.has_geometry {
                    continue;
                }
                let Some((_, ports)) = axis_inputs::literal_original_ports(
                    source,
                    input.readback,
                    input.domain,
                    contact.original_locations(side),
                )?
                else {
                    complete = false;
                    break;
                };
                *literal = ports;
            }
            let [_, foreign_group] = groups;
            let participant = |group| {
                if group == foreign_group {
                    PairSide::Foreign
                } else {
                    PairSide::Carrier
                }
            };
            if complete
                && current.ports.iter().all(|port| {
                    participant(port.group)
                        .select(&literal)
                        .binary_search(&port.port)
                        .is_ok()
                })
            {
                // The whole raw-forward/identity composition and each current
                // curve/input bank were qualified above. Original correspondence
                // now supplies all actual ports, including refined stations.
                // Source and mixed construction/field checks remain separate.
                return Ok(true);
            }
            for port in current.ports {
                let source = self.group(port.group);
                let Some(node) = axis_inputs::current_node(source, port.port) else {
                    return Ok(false);
                };
                if !participant(port.group).select(&nodes).contains(&node) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

impl JointRenderDrawing<'_, '_, '_, '_, '_> {
    /// Resolve one retained event to its checked native-use nodes.
    #[expect(
        clippy::indexing_slicing,
        reason = "groups and ports belong to this checked source stage set"
    )]
    fn identity_event_nodes(
        &self,
        readbacks: &[PreparedGeometryReadback<'_>],
        relationship: super::rendering::RenderRelationship,
        groups: [usize; 2],
        contact: &super::contacts::ContactEvent,
        nodes: &std::collections::BTreeMap<usize, u32>,
        geometry: &[bool],
    ) -> Result<Option<[Option<u32>; 2]>> {
        let event = self.source.stages.construction_event(
            readbacks,
            relationship,
            groups,
            contact,
            geometry,
        )?;
        if event.incomplete {
            return Ok(None);
        }
        let mut result = [None, None];
        for port in event.ports {
            let side = usize::from(port.group == groups[1]);
            let source = self.source.stages.group(port.group);
            let source_node = source.source_coordinate_identity(port.port);
            let identity = self.source.joint_identity(port.group, port.port);
            let mixed_node = nodes[&identity];
            if let Some(previous) = result[side] {
                if previous != (source_node, mixed_node) {
                    // Distinct source nodes or mixed sites need actual use pairing.
                    return Ok(None);
                }
            } else {
                result[side] = Some((source_node, mixed_node));
            }
        }
        let result = result.map(|use_| use_.map(|(_, node)| node));
        if let [Some(first), Some(second)] = result
            && first != second
        {
            return Ok(None);
        }
        Ok(Some(result))
    }

    /// Check one shared mixed edge against both original interval namespaces.
    #[expect(
        clippy::indexing_slicing,
        reason = "mixed span inputs and source groups belong to the admitted drawing"
    )]
    fn identity_shared_edge<'current>(
        &self,
        groups: [usize; 2],
        original: &super::shared::RetainedSharedInterval,
        exact_meridian: Option<(
            &super::shared::ExactMeridian,
            [&super::shared::MeridianStation; 2],
        )>,
        native_domains: &'current [super::super::source_location::OriginalNativeDomain<'current>],
        root_domains: &mut std::collections::BTreeMap<usize, host_domains::RootDomain<'current>>,
        ends: [&super::contacts::ContactEvent; 2],
        first: [Option<u32>; 2],
        last: [Option<u32>; 2],
        edges: &std::collections::BTreeMap<[u32; 2], usize>,
    ) -> Result<bool> {
        use super::super::source_location::OriginalGeometryLocation::{NativeSpan, Root};

        let mut endpoints = match (first, last) {
            ([Some(a), Some(a_peer)], [Some(b), Some(b_peer)])
                if a == a_peer && b == b_peer && a != b =>
            {
                [a, b]
            },
            _ => {
                if let Some((law, origins)) = exact_meridian {
                    return law.open_excluded(groups.map(|group| &native_domains[group]), origins);
                }
                return self.shared_open_interval_excluded(
                    groups,
                    ends,
                    native_domains,
                    root_domains,
                );
            },
        };
        endpoints.sort_unstable();
        let Some(&span) = edges.get(&endpoints) else {
            return Ok(false);
        };
        let bindings = original.originals();
        let mut found = [false; 2];
        for input in self.cells.input_uses(span) {
            for use_ in &self.inputs.edges[input.input] {
                let side = if use_.group == groups[0] {
                    0
                } else if use_.group == groups[1] {
                    1
                } else {
                    continue;
                };
                let source = self.source.stages.group(use_.group);
                let Some(ancestry) = source
                    .stage
                    .original_interval_uses(&source.group.source, &use_.interval)?
                else {
                    return Ok(false);
                };
                found[side] |= ancestry.iter().any(|interval| match interval {
                    [NativeSpan { span: a, .. }, NativeSpan { span: b, .. }] if side == 0 => {
                        a == b && bindings.carriers.iter().any(|carrier| carrier.span == *a)
                    },
                    [Root { root: a, .. }, Root { root: b, .. }] if side == 1 => {
                        a == b && bindings.foreign.iter().any(|foreign| foreign.root == *a)
                    },
                    [NativeSpan { span: a, .. }, NativeSpan { span: b, .. }] if side == 1 => {
                        use super::shared::RetainedSharedInterval;
                        a == b
                            && match original {
                                RetainedSharedInterval::Meridian(interval)
                                | RetainedSharedInterval::Equator(interval, _) => interval
                                    .foreign_native()
                                    .iter()
                                    .any(|native| native.span == *a),
                                RetainedSharedInterval::ChartEquator(interval) => interval
                                    .foreign_native
                                    .iter()
                                    .any(|native| native.span == *a),
                                RetainedSharedInterval::MercatorAxis(interval) => interval
                                    .native_occurrences(super::relation::PairSide::Foreign)
                                    .iter()
                                    .any(|native| native.span == *a),
                                RetainedSharedInterval::ExactIdentity(_)
                                | RetainedSharedInterval::FixedAffine(_)
                                | RetainedSharedInterval::MercatorParallel(_) => false,
                            }
                    },
                    _ => false,
                });
            }
        }
        Ok(found.into_iter().all(|found| found))
    }

    /// Derive one carrier's ORIGINAL face identity on the actual mixed graph.
    ///
    /// No source view exterior is guessed. Unknown ancestry stays local to the
    /// corresponding mixed face and cannot become absence or final admission.
    pub(super) fn original_faces(&self, carrier: usize) -> super::rendering::hosts::FaceOrigins {
        let source = self.source.stages.group(carrier);
        super::rendering::hosts::transport(&self.cells, &self.inputs, carrier, |span| {
            source
                .stage
                .original_interval_faces(span)
                .map(|face| face.map(|face| source.group.geometry.face(face)))
        })
    }

    /// Check retained original germs against THIS complete mixed native drawing.
    ///
    /// Source-only endpoint ancestry selects foreign uses. Original carrier face
    /// IDs come from the current source's native-face hook, never an old target
    /// face or a rounded XY search. This is host evidence only: all complete
    /// interface, domain, selected-side and final-publication obligations remain.
    pub(super) fn check_hosts(&self) -> Result<RenderHostCheck> {
        self.check_hosts_with_route(None)
    }

    fn check_hosts_with_route(
        &self,
        mut prepared: Option<&mut PreparedBoundedGrid>,
    ) -> Result<RenderHostCheck> {
        use super::super::source_location::OriginalSampleProjection;
        use super::interfaces::OriginalHostFaces;
        use super::rendering::hosts::FaceOrigins;
        use crate::geometry::graph::CellTopology as _;

        let samples = &self.source.samples;
        let mut source_uses = None;
        // Root tables borrow the stable native domain of this same checked source.
        // Keep their shorter-lived lazily prepared loans in the readback column.
        let native_domains = std::iter::repeat_with(std::cell::OnceCell::new)
            .take(self.source.stages.groups.len())
            .collect::<Vec<_>>();
        let domain_for = |group| -> Result<&OriginalNativeDomain<'_>> {
            #[expect(
                clippy::indexing_slicing,
                reason = "the loan census is sized from the joint source groups that issue group IDs"
            )]
            let slot: &std::cell::OnceCell<OriginalNativeDomain<'_>> = &native_domains[group];
            slot.get_or_try_init(|| {
                let source = self.source.stages.group(group);
                source.stage.original_native_domain(&source.group.source)
            })
        };
        let foreign_loans = self
            .source
            .stages
            .original_readbacks()
            .into_iter()
            .map(|readback| {
                (
                    readback,
                    std::cell::OnceCell::new(),
                    std::cell::OnceCell::new(),
                )
            })
            .collect::<Vec<_>>();
        let mut unresolved = Vec::new();
        let mut isolated = self.cells.isolated_hosts().collect::<Vec<_>>();
        isolated.sort_unstable_by_key(|&(node, face)| (node, face));
        let mut identities = std::collections::BTreeMap::new();
        for (vertex, port) in self.inputs.vertices.iter().enumerate() {
            identities.insert(
                self.source.joint_identity(port.group, port.port),
                u32::try_from(vertex).expect("admitted mixed source vertex"),
            );
        }
        let mut by_carrier = std::collections::BTreeMap::<usize, Vec<_>>::new();
        for (index, (groups, germ)) in samples.directory().host_germs().enumerate() {
            by_carrier
                .entry(groups[0])
                .or_default()
                .push((index, groups, germ));
        }
        for (carrier, germs) in by_carrier {
            if domain_for(carrier)?.excludes_all_geometry() {
                continue;
            }
            let faces = match self.original_faces(carrier) {
                FaceOrigins::Consistent(faces) => faces,
                FaceOrigins::Conflict { span } => {
                    let mut edges = self
                        .cells
                        .input_uses(span)
                        .iter()
                        .filter_map(|native| {
                            self.inputs
                                .edge_uses(native.input)
                                .iter()
                                .any(|use_| use_.group == carrier)
                                .then_some(native.input)
                        })
                        .collect::<Vec<_>>();
                    edges.sort_unstable();
                    edges.dedup();
                    return Ok(RenderHostCheck::FaceConflict { edges });
                },
            };
            // Exterior separation is a property of the ordered groups in this drawing.
            let mut exteriors = std::collections::BTreeMap::new();
            for (index, groups, germ) in germs {
                let [_, foreign] = groups;
                let domain = domain_for(foreign)?;
                if domain.excludes_all_geometry() {
                    continue;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "foreign group IDs address the same source stages that supplied these readbacks"
                )]
                let (readback, cartesian, spherical) = &foreign_loans[foreign];
                let [start, _] = &germ.foreign;
                let root = matches!(start, OriginalGeometryLocation::Root { .. });
                let roots = if root {
                    cartesian
                        .get_or_try_init(|| domain.cartesian_roots())?
                        .as_ref()
                } else {
                    None
                };
                let spherical_roots =
                    if roots.is_none() && root && matches!(germ.faces, OriginalHostFaces::Sides(_))
                    {
                        spherical
                            .get_or_try_init(|| domain.spherical_roots())?
                            .as_ref()
                    } else {
                        None
                    };
                match &germ.faces {
                    OriginalHostFaces::Point(expected) => {
                        if domain.is_complete()
                            && let OriginalGeometryLocation::NativeSpan { span, parameter } = start
                        {
                            let mut survives = false;
                            for use_ in domain.uses(*span) {
                                use super::super::source_location::SurvivingNativeUse;
                                survives |= match use_ {
                                    SurvivingNativeUse::Span(SurvivingNativeSpan {
                                        interval,
                                        ..
                                    }) => interval.contains(parameter)?,
                                    SurvivingNativeUse::Point {
                                        parameter: actual, ..
                                    } => actual == parameter,
                                    SurvivingNativeUse::SphericalPoint { station, .. } => {
                                        domain.spherical_point_against(station, parameter)?.is_eq()
                                    },
                                };
                            }
                            if !survives {
                                continue;
                            }
                        }
                        if let OriginalGeometryLocation::Root { root, parameter } = start {
                            let Some(uses) = roots.and_then(|roots| roots.uses(*root)) else {
                                unresolved.push(index);
                                continue;
                            };
                            let mut survives = false;
                            for use_ in uses {
                                use super::super::source_location::SurvivingRootUse;
                                survives |= match use_? {
                                    SurvivingRootUse::Span { directed, .. } => {
                                        let [lower, upper] =
                                            if directed[0].try_cmp(&directed[1])?.is_gt() {
                                                [&directed[1], &directed[0]]
                                            } else {
                                                [&directed[0], &directed[1]]
                                            };
                                        !parameter.try_cmp(lower)?.is_lt()
                                            && !parameter.try_cmp(upper)?.is_gt()
                                    },
                                    SurvivingRootUse::Point {
                                        parameter: actual, ..
                                    } => actual == *parameter,
                                };
                            }
                            if !survives {
                                continue;
                            }
                        }
                        let observations = readback.original_observations(start)?;
                        if matches!(
                            observations.correspondence,
                            OriginalSampleProjection::Unresolved
                        ) {
                            unresolved.push(index);
                            continue;
                        }
                        let mut actual = Vec::new();
                        let mut missing = false;
                        let has_ports = !observations.ports.is_empty();
                        for (port, _) in observations.ports {
                            let identity = self.source.joint_identity(foreign, port);
                            let Some(&vertex) = identities.get(&identity) else {
                                missing = true;
                                continue;
                            };
                            let node = self.cells.input_node_image(vertex);
                            let start = isolated.partition_point(|&(site, _)| site < node);
                            for face in self
                                .cells
                                .incident_darts(node)
                                .flat_map(|dart| {
                                    [self.cells.left_face(dart), self.cells.left_face(dart ^ 1)]
                                })
                                .chain(
                                    isolated
                                        .iter()
                                        .skip(start)
                                        .take_while(|&&(site, _)| site == node)
                                        .map(|&(_, face)| face),
                                )
                            {
                                if let Some(face) = faces.original(face) {
                                    if !actual.contains(&face) {
                                        actual.push(face);
                                    }
                                } else {
                                    missing = true;
                                }
                            }
                        }
                        if missing || has_ports && actual.is_empty() {
                            unresolved.push(index);
                        } else if !actual.is_empty()
                            && (actual.len() != expected.len()
                                || actual.iter().any(|face| !expected.contains(face)))
                        {
                            return Ok(RenderHostCheck::Conflict { germ: index });
                        }
                    },
                    OriginalHostFaces::Sides(_) => {
                        if source_uses.is_none() {
                            source_uses = Some(HostUseIndex::new(self)?);
                        }
                        let source_uses = source_uses.as_ref().expect("the use index was prepared");
                        if let Some(check) = self.check_surviving_host(
                            groups,
                            index,
                            germ,
                            domain,
                            roots,
                            spherical_roots,
                            exteriors.entry(foreign).or_default(),
                            host_domains::MixedHostEvidence {
                                index: source_uses,
                                faces: &faces,
                                identities: &identities,
                                isolated: &isolated,
                            },
                            prepared.as_deref_mut(),
                        )? {
                            match check {
                                RenderHostCheck::Consistent => {},
                                RenderHostCheck::Unresolved(_) => unresolved.push(index),
                                RenderHostCheck::Conflict { .. }
                                | RenderHostCheck::FaceConflict { .. } => return Ok(check),
                            }
                            continue;
                        }
                        unresolved.push(index);
                    },
                }
            }
        }
        unresolved.sort_unstable();
        Ok(if unresolved.is_empty() {
            RenderHostCheck::Consistent
        } else {
            RenderHostCheck::Unresolved(unresolved)
        })
    }
}

/// One stage's local path directory in the grid's two concatenated columns.
struct GridSource {
    /// Original members and source intervals in this stage's local path order.
    bindings: PolygonGridBindings,
    /// This stage's fill paths in the common fill column.
    rings: Range<usize>,
    /// This stage's eligibility paths in the separate common field column.
    fields: Range<usize>,
}

/// One retained route, with independent endpoint duties for admitted exclusions.
struct PreparedBoundedGrid {
    sources: Vec<GridSource>,
    routed: RoutedGridGeometry,
    endpoint_visits: BTreeSet<usize>,
    excluded_event_ports: BTreeSet<(usize, usize)>,
}

impl PreparedBoundedGrid {
    /// An absent or unproved occurrence never retires an open source duty.
    fn excludes_open(&mut self, group: usize, interval: &super::super::RefinementInterval) -> bool {
        let Some(proofs) = &self.routed.no_open_links else {
            return false;
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "prepared grid sources are retained in the original group ordinal order"
        )]
        let source = &self.sources[group];
        let ring_count = source.rings.len();
        let mut matched = false;
        let mut endpoint_visits = Vec::new();
        let mut excluded = Vec::new();
        for (local, edge) in source.bindings.occurrence_edges(interval) {
            // Field paths cannot prove anything about an areal edge. They are
            // still processed independently when final recipients are sampled.
            if local >= ring_count {
                continue;
            }
            matched = true;
            let path = source.rings.start.wrapping_add(local);
            let Some(&Some(proof)) = proofs.get(path).and_then(|p| p.get(edge)) else {
                return false;
            };
            let before = endpoint_visits.len();
            for (index, visit) in self
                .routed
                .visits
                .iter()
                .enumerate()
                .filter(|(_, v)| v.path == path)
            {
                let origin = self.routed.visit_origin(visit);
                if origin.input_edge != edge {
                    continue;
                }
                if !source.bindings.has_endpoint_visit(local, visit, origin) {
                    return false;
                }
                endpoint_visits.push(index);
            }
            if endpoint_visits.len().wrapping_sub(before) != proof.surviving_visits {
                return false;
            }
            let [first, last] = proof.excluded_ends;
            for (end, outside) in [(false, first), (true, last)] {
                if outside && let Some(port) = source.bindings.event_port(local, edge, end) {
                    excluded.push((group, port));
                }
            }
        }
        if matched {
            self.endpoint_visits.extend(endpoint_visits);
            self.excluded_event_ports.extend(excluded);
        }
        matched
    }
}

/// Attempt-owned inputs without target coordinates in the original source owner.
#[derive(Default)]
struct JointGridInput {
    /// Fill components in source-stage order, with global logical rows.
    polygons: Vec<CoveragePolygonPaths>,
    /// Independent field nominations in the same source-stage order.
    eligibility: Vec<CoverageEligibilityPath>,
    /// Local bindings and each stage's ranges in the two common columns.
    sources: Vec<GridSource>,
}

impl JointGridInput {
    /// Rebase only logical rows and path columns; original member IDs stay local
    /// to their own unique global row, including repeated restricted pieces.
    fn push(&mut self, rows: &[usize], input: PolygonGridInput) {
        let PolygonGridInput {
            mut polygons,
            mut eligibility,
            bindings,
        } = input;
        let first_ring = self.sources.last().map_or(0, |source| source.rings.end);
        let mut ring_paths = first_ring;
        #[expect(
            clippy::indexing_slicing,
            reason = "fill and field records use the admitted group-local row directory supplied with this input"
        )]
        let original_row = |local: usize| rows[local];
        for polygon in &mut polygons {
            polygon.row = original_row(polygon.row);
            ring_paths = ring_paths.wrapping_add(polygon.rings.len());
        }
        for field in &mut eligibility {
            field.row = original_row(field.row);
        }
        let fields = self.eligibility.len()..self.eligibility.len().wrapping_add(eligibility.len());
        debug_assert_eq!(
            bindings.path_count(),
            ring_paths
                .wrapping_sub(first_ring)
                .wrapping_add(fields.len()),
        );
        self.sources.push(GridSource {
            bindings,
            rings: first_ring..ring_paths,
            fields,
        });
        self.polygons.extend(polygons);
        self.eligibility.extend(eligibility);
    }
}

/// Partition visits once by their source stage and recover its local path IDs.
///
/// The router concatenates ALL fill rings before ALL field-interest paths.
/// Source stages each number their own rings then fields, so a single stage
/// offset cannot resolve both columns. Empty stage ranges need no special IDs.
fn source_visits(
    sources: &[GridSource],
    ring_paths: usize,
    visits: &[GridSourceVisit],
) -> Vec<Vec<(usize, usize)>> {
    let mut output = std::iter::repeat_with(Vec::new)
        .take(sources.len())
        .collect::<Vec<_>>();
    for (index, visit) in visits.iter().enumerate() {
        let field = visit.path.checked_sub(ring_paths);
        let source = field.map_or_else(
            || sources.partition_point(|source| source.rings.end <= visit.path),
            |field| sources.partition_point(|source| source.fields.end <= field),
        );
        #[expect(
            clippy::indexing_slicing,
            reason = "the admitted visit belongs to exactly one source range in its issuing fill or field column"
        )]
        let (source, group_visits) = (&sources[source], &mut output[source]);
        let local = field.map_or_else(
            || visit.path.wrapping_sub(source.rings.start),
            |field| {
                source
                    .rings
                    .len()
                    .wrapping_add(field.wrapping_sub(source.fields.start))
            },
        );
        group_visits.push((local, index));
    }
    output
}

#[cfg(test)]
mod tests;
