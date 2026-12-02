//! Source-bound observations of one held operation's actual native phases.
//!
//! A phase map is issued from an observation made by this same request. Every
//! later sample executes the complete native operation again and checks the
//! actual path; it never executes a separately selected prefix. Phase points
//! nominate provisional drawings and refinement, not whole-interior admission.

use std::collections::BTreeMap;

use smol_str::SmolStr;

use super::SpaceCoordinateRequest;
use crate::crs::{
    GridPhase, GridPhaseState, GridView, InspectionOutcome, NativeStage, ProjDirection,
    ProjectionTrace, SelectionPolicyReceipt, StageEvent,
};
use crate::error::Result;
use crate::geometry::Point;

/// Numerical phase of an actual native stage invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NativePhaseKind {
    /// Prepared kernel input after the stage's native preparation.
    PreparedInput,
    /// Raw kernel result before wrapper normalization and finalization.
    KernelOutput,
    /// Actual internal grid lookup at this native phase and iteration.
    Lookup { phase: i32, iteration: i32 },
}

impl NativePhaseKind {
    fn matches(self, event: i32, phase: Option<GridPhase>, iteration: i32) -> bool {
        match self {
            Self::PreparedInput => event == 1,
            Self::KernelOutput => event == 6,
            Self::Lookup {
                phase: wanted,
                iteration: step,
            } => {
                event == 3
                    && phase.is_some_and(|phase| phase.native() == wanted)
                    && iteration == step
            },
        }
    }
}

/// Address-only stage identity, meaningful only under the enclosing request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct PhaseKey {
    identity: usize,
    direction: i32,
    candidate: i32,
}

/// One stored-record outcome and its actual horizontal native path.
///
/// Ordinary observations carry a successful Point. Source admission can retain
/// the terminal Result independently of finite phases that preceded its failure.
pub(crate) struct CoordinateObservation<'map, 'request, Outcome = Point> {
    request: &'map SpaceCoordinateRequest<'request>,
    /// Authentic stored record supplied to this execution, before sheet ingress.
    source: Point,
    trace: ProjectionTrace,
    mapped: Outcome,
    receipt: Option<SelectionPolicyReceipt<'request>>,
}

/// One unique, successful phase observation issued by the actual held request.
pub(crate) struct NativePhasePoint<'map, 'request> {
    pub(crate) mapping: NativePhaseMap<'map, 'request>,
    pub(crate) point: Point,
    /// Copied native lanes; absent/nonfinite ancillary values stay unavailable.
    pub(super) coordinate: [Option<f64>; 4],
}

/// Provisional source-to-phase sampler bound to one actual held operation.
///
/// A nomination does not pin operation selection. A changed or ambiguous native
/// path returns feedback rather than silently reusing another stage's values.
#[derive(Clone)]
pub(crate) struct NativePhaseMap<'map, 'request> {
    request: &'map SpaceCoordinateRequest<'request>,
    key: PhaseKey,
    kind: NativePhaseKind,
    method: Option<SmolStr>,
    receipt: Option<SelectionPolicyReceipt<'request>>,
}

/// Outcome of one named native phase, independently of terminal-coordinate success.
pub(crate) enum PhaseSample {
    /// Actual finite XY lanes from the uniquely matching successful phase.
    Value(Point),
    /// This source position follows a different operation or conditional path.
    DifferentPath,
    /// The stage was invoked repeatedly without a unique phase association.
    Ambiguous,
    /// Native invalidated this phase, even if its copied coordinates were finite.
    Failed,
    /// The actual phase supplied no finite, valid XY observation.
    Unobserved,
}

impl<'scope> SpaceCoordinateRequest<'scope> {
    /// Observe one source record on this same held operation.
    pub(crate) fn observe_sample(&self, point: Point) -> Result<CoordinateObservation<'_, 'scope>> {
        let (mapped, trace) = self.map_sample_record_observed(point)?;
        Ok(CoordinateObservation {
            request: self,
            source: point,
            trace,
            mapped,
            receipt: self.selection_policy_receipt(),
        })
    }

    /// Observe a source-only admission probe, including a failed first execution.
    ///
    /// Stable coordinate failure remains the owned terminal outcome. Input,
    /// setup/resource/global failures remain outer errors. This creates no
    /// terminal XY from an earlier successful phase and replays no prefix.
    pub(crate) fn observe_source_execution(
        &self,
        point: Point,
    ) -> Result<CoordinateObservation<'_, 'scope, Result<Point>>> {
        let receipt = self.selection_policy_receipt();
        let execution = self.observe_sample_execution(point);
        if receipt != self.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        let (mapped, trace) = execution?.into_parts();
        Ok(CoordinateObservation {
            request: self,
            source: point,
            trace,
            mapped,
            receipt,
        })
    }
}

impl CoordinateObservation<'_, '_> {
    /// Authentic input record before sheet ingress, not an interval-containment fact.
    pub(super) const fn source(&self) -> Point {
        self.source
    }

    pub(crate) const fn mapped(&self) -> Point {
        self.mapped
    }
}

impl<'map, 'request> CoordinateObservation<'map, 'request, Result<Point>> {
    /// Borrow the complete coordinate outcome without confusing it with a phase.
    pub(crate) const fn outcome(&self) -> std::result::Result<&Point, &crate::error::Error> {
        self.mapped.as_ref()
    }

    /// Preserve the actual ordinary terminal error when complete XY is required.
    pub(crate) fn into_outcome(self) -> Result<Point> {
        self.mapped
    }

    /// Move an authentic successful source probe into ordinary capability use.
    ///
    /// No coordinate call, trace copy or reader reentry occurs. A failed probe
    /// returns itself with its terminal error and successful prefix intact, so
    /// the source controller can retain that outcome rather than replaying it.
    #[expect(
        clippy::result_large_err,
        reason = "the failed source probe retains its trace and prefix without another allocation"
    )]
    pub(crate) fn into_successful(
        self,
    ) -> std::result::Result<CoordinateObservation<'map, 'request>, Self> {
        let Self {
            request,
            source,
            trace,
            mapped,
            receipt,
        } = self;
        match mapped {
            Ok(mapped) => Ok(CoordinateObservation {
                request,
                source,
                trace,
                mapped,
                receipt,
            }),
            Err(error) => Err(Self {
                request,
                source,
                trace,
                mapped: Err(error),
                receipt,
            }),
        }
    }
}

impl<'map, 'request, Outcome> CoordinateObservation<'map, 'request, Outcome> {
    /// Match the original record as well as the live request/policy receipt.
    ///
    /// Structural Point equality retains active Z/M and signed coordinate
    /// spellings. A normalized native input alone cannot identify its source.
    pub(super) fn check_source(
        &self,
        request: &SpaceCoordinateRequest<'_>,
        source: Point,
    ) -> Result<bool> {
        Ok(self.check_request(request)? && self.source == source)
    }

    /// Check this observation's live receipt and exact held-request association.
    pub(super) fn check_request(&self, request: &SpaceCoordinateRequest<'_>) -> Result<bool> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(std::ptr::eq(
            std::ptr::from_ref(self.request).cast::<()>(),
            std::ptr::from_ref(request).cast::<()>(),
        ))
    }

    /// Includes failed attempts for diagnosis; they do not become phase maps.
    pub(crate) const fn trace(&self) -> &ProjectionTrace {
        &self.trace
    }

    /// Actual initial lanes of the selected native horizontal path.
    ///
    /// The coordinates come from this trace's first entered active stage, not
    /// reconstructed source Z/time or a replayed prefix.
    pub(super) fn native_input(&self) -> Result<Option<[Option<f64>; 4]>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        let selected = self.trace.selected_candidate();
        Ok(self.trace.horizontal_stages().find_map(|sample| {
            (sample.event == 0
                && sample.error == 0
                && sample.lanes & 3 == 3
                && selected.map_or(sample.candidate < 0, |active| sample.candidate == active))
            .then(|| sample.observed_lanes())
        }))
    }

    /// Nominate uniquely associated successful phases on the selected path.
    ///
    /// Fixed execution uses native candidate −1. Adaptive execution retains its
    /// actual ordinal. Repeated identities are not guessed from visit order.
    /// Terminal coordinate failure does not invalidate an earlier error0 phase;
    /// failed adaptive candidates never become the selected execution.
    pub(crate) fn phases(&self, kind: NativePhaseKind) -> Vec<NativePhasePoint<'map, 'request>> {
        let selected = self.trace.selected_candidate();
        let active = |candidate| selected.map_or(candidate < 0, |selected| candidate == selected);
        let mut counts = BTreeMap::new();
        for sample in self.trace.horizontal_stages() {
            if active(sample.candidate)
                && kind.matches(sample.event, sample.phase, sample.iteration)
            {
                let key = PhaseKey {
                    identity: sample.identity,
                    direction: sample.direction,
                    candidate: sample.candidate,
                };
                let count = counts.entry(key).or_insert(0_usize);
                *count = count.wrapping_add(1);
            }
        }
        let mut output = Vec::with_capacity(counts.len());
        for sample in self.trace.horizontal_stages() {
            let key = PhaseKey {
                identity: sample.identity,
                direction: sample.direction,
                candidate: sample.candidate,
            };
            if !active(sample.candidate)
                || !kind.matches(sample.event, sample.phase, sample.iteration)
                || counts.get(&key) != Some(&1)
                || sample.error != 0
            {
                continue;
            }
            let Some([x, y]) = sample.observed_xy() else {
                continue;
            };
            output.push(NativePhasePoint {
                mapping: NativePhaseMap {
                    request: self.request,
                    key,
                    kind,
                    method: sample.method.clone(),
                    receipt: self.receipt,
                },
                point: Point::new_raw_xy(x, y),
                coordinate: sample.observed_lanes(),
            });
        }
        output
    }
}

impl<'map, 'request> NativePhaseMap<'map, 'request> {
    pub(super) fn check_selection(&self) -> Result<()> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(())
    }

    pub(super) const fn request(&self) -> &'map SpaceCoordinateRequest<'request> {
        self.request
    }

    /// Retain one complete execution outcome under this phase's issued baseline.
    ///
    /// A finite earlier phase can precede terminal coordinate failure. The
    /// ordinary error stays with that same trace; setup/resource/global errors
    /// remain outer errors and no failed coordinate is converted into a Point.
    pub(super) fn observe_source_execution(
        &self,
        point: Point,
    ) -> Result<crate::crs::ObservedCoordinateExecution> {
        self.check_selection()?;
        let execution = self.request.observe_sample_execution(point);
        self.check_selection()?;
        execution
    }

    pub(super) fn belongs_to(&self, request: &SpaceCoordinateRequest<'_>) -> bool {
        std::ptr::eq(
            std::ptr::from_ref(self.request).cast::<()>(),
            std::ptr::from_ref(request).cast::<()>(),
        )
    }

    pub(crate) const fn identity(&self) -> usize {
        self.key.identity
    }

    pub(crate) const fn direction(&self) -> i32 {
        self.key.direction
    }

    pub(crate) const fn candidate(&self) -> i32 {
        self.key.candidate
    }

    pub(crate) const fn kind(&self) -> NativePhaseKind {
        self.kind
    }

    pub(crate) fn method(&self) -> Option<&str> {
        self.method.as_deref()
    }

    /// Lend activation facts from the actual observed owner under this request.
    pub(crate) fn grid_phase(
        &self,
        phase: GridPhase,
    ) -> Result<(InspectionOutcome, Option<GridPhaseState>)> {
        self.with_stage(|stage| stage.grid_phase(phase))
    }

    /// Query effective support without selecting or executing another pipeline.
    ///
    /// The callback cannot transform. Geometry prepares its source-linked phase
    /// drawing before this loan and gathers any new source feedback afterward.
    /// A missing stage is not an empty or unsupported source domain.
    pub(crate) fn visit_grid_window(
        &self,
        phase: GridPhase,
        window: [f64; 4],
        visit: impl for<'grid> FnMut(GridView<'grid>) -> Result<()>,
    ) -> Result<(InspectionOutcome, Option<InspectionOutcome>)> {
        self.with_stage(|stage| stage.visit_grid_window(phase, window, visit))
    }

    fn with_stage<T>(
        &self,
        run: impl FnOnce(&mut NativeStage<'_>) -> Result<T>,
    ) -> Result<(InspectionOutcome, Option<T>)> {
        self.check_selection()?;
        let mut run = Some(run);
        let mut value = None;
        let inspection = self.request.visit_stages(ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::Enter
                && stage.identity() == self.key.identity
                && stage.direction() == self.key.direction
                && let Some(run) = run.take()
            {
                // Fixed structural walks and actual fixed execution can use
                // different candidate sentinels. The live observed PJ identity
                // and effective direction bind the same owner, without guessing
                // an adaptive candidate from its structural visit ordinal.
                value = Some(run(stage)?);
            }
            Ok(())
        })?;
        self.check_selection()?;
        Ok((inspection, value))
    }

    /// Execute the whole operation and return an actual matching phase or feedback.
    ///
    /// Genuine native coordinate errors propagate unchanged. A selector-policy
    /// transition invalidates this provisional mapping under the existing
    /// same-request readmission rule.
    #[cfg(test)]
    pub(crate) fn sample(&self, point: Point) -> Result<PhaseSample> {
        let (phase, terminal) = self.sample_source_execution(point)?;
        terminal?;
        Ok(phase)
    }

    /// Observe source-admission geometry without hiding terminal coordinate error.
    ///
    /// The phase and whole-coordinate outcomes are independent. A phase Value
    /// with a failed coordinate may restrict source work, but cannot authorize
    /// terminal XY, continuum/domain facts or stages absent from the trace.
    /// Failed adaptive attempts never become a selected phase map.
    pub(crate) fn sample_source_execution(
        &self,
        point: Point,
    ) -> Result<(PhaseSample, Result<Point>)> {
        let execution = self.observe_source_execution(point)?;
        let phase = if execution.outcome().is_err() && self.key.candidate >= 0 {
            PhaseSample::DifferentPath
        } else {
            self.match_trace(execution.trace())
        };
        let (outcome, _) = execution.into_parts();
        Ok((phase, outcome))
    }

    /// Match only the unique successful occurrence of this authentic phase key.
    fn match_trace(&self, trace: &crate::crs::ProjectionTrace) -> PhaseSample {
        let selected = trace.selected_candidate();
        if selected.is_some_and(|candidate| candidate != self.key.candidate)
            || selected.is_none() && self.key.candidate >= 0
        {
            return PhaseSample::DifferentPath;
        }
        let mut matches = trace.horizontal_stages().filter(|sample| {
            sample.identity == self.key.identity
                && sample.direction == self.key.direction
                && sample.candidate == self.key.candidate
                && self
                    .kind
                    .matches(sample.event, sample.phase, sample.iteration)
        });
        let Some(sample) = matches.next() else {
            return PhaseSample::DifferentPath;
        };
        if matches.next().is_some() {
            return PhaseSample::Ambiguous;
        }
        if sample.error != 0 {
            return PhaseSample::Failed;
        }
        let Some([x, y]) = sample.observed_xy() else {
            return PhaseSample::Unobserved;
        };
        PhaseSample::Value(Point::new_raw_xy(x, y))
    }
}

#[cfg(test)]
mod tests;
