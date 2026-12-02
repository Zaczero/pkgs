//! Complete candidate-program slices from the SAME captured native enumeration.
//!
//! This owns complete grouping and literal noop-walk recognition. Nomination,
//! ranking, invocation, retry and fallback remain native. A complete program list
//! supplies conditional coverage, never total dispatcher domain or a selected winner.

use super::{Backend, Kernel, NativeWalk, Stage, StageProgram};
use crate::crs::{StageEvent, StageFamily};

/// One actual candidate root and its complete ordered occurrence slice.
pub(super) struct CandidateProgram<'program> {
    pub(super) root: &'program Stage,
    pub(super) walk: NativeWalk<'program>,
}

/// A fixed walk or ALL actual alternatives, without an executable PJ handle.
pub(super) enum NativePrograms<'program> {
    /// One ordinary captured walk without a dispatcher.
    Fixed(NativeWalk<'program>),
    /// Complete enumeration in native ordinal order, not an eligible subset.
    Alternatives(Vec<CandidateProgram<'program>>),
}

/// Own-event sequence of one candidate root; nested children retain their depth.
#[derive(Clone, Copy)]
enum RootPhase {
    BeforeEnter,
    Entered,
    Running,
    Returned,
    Left,
}

impl StageProgram<'_, '_> {
    /// A complete literal XY identity, without arithmetic or transforming auxiliaries.
    ///
    /// The pinned native noop callback is empty. WHATEVER input/output units
    /// leave only finite-input/error guards in preparation/finalization; any
    /// auxiliary would add events to this complete walk. Reject compensated
    /// identity phases, wrappers, affine cancellations and all other kernels.
    /// Ordinary invocation, policy and whole-product success are separate.
    pub(super) fn unchanged_xy_program(events: NativeWalk<'_>) -> bool {
        let mut occurrences = events.iter();
        if occurrences.len() != 4 {
            return false;
        }
        let Some(enter) = occurrences.next() else {
            return false;
        };
        if enter.phase != StageEvent::Enter
            || !occurrences
                .zip([
                    StageEvent::Kernel,
                    StageEvent::KernelOutput,
                    StageEvent::Leave,
                ])
                .all(|(event, phase)| {
                    event.phase == phase
                        && event.depth == enter.depth
                        && std::ptr::eq(event.stage, enter.stage)
                })
        {
            return false;
        }
        let stage = enter.stage;
        stage.family == StageFamily::Identity
            && matches!(stage.kernel, Kernel::Common)
            && stage.units == [super::linear::WHATEVER; 2]
            && stage.has_directional_kernel
            && !stage.has_directional_omission
            && !stage.has_longitude_wrap
            && stage.frame.has_identity_phase == 0
    }

    /// Group complete native programs; unknown or nested dispatcher structure declines.
    pub(super) fn native_programs(&self) -> Option<NativePrograms<'_>> {
        let Backend::Native { table } = &self.backend else {
            return None;
        };
        let events = table.complete_walk()?;
        let first = events.first()?;
        let root = first.stage;
        if root.family != StageFamily::AdaptiveSelection {
            return (!table
                .stages()
                .iter()
                .any(|stage| stage.family == StageFamily::AdaptiveSelection))
            .then_some(NativePrograms::Fixed(events));
        }
        // The selector is synthetic, not an extra coordinate kernel. An actual
        // identity phase precedes it in proj_trans and cannot be discarded.
        if root.frame.has_identity_phase != 0
            || root.key.candidate >= 0
            || first.phase != StageEvent::Enter
            || first.depth != 0
        {
            return None;
        }
        let kernel = events.get(1)?;
        let last = events.last()?;
        if !std::ptr::eq(kernel.stage, first.stage)
            || kernel.phase != StageEvent::Kernel
            || kernel.depth != 0
            || !std::ptr::eq(last.stage, first.stage)
            || last.phase != StageEvent::Leave
            || last.depth != 0
        {
            return None;
        }
        let interior = events.get_range(2..events.len().checked_sub(1)?)?;
        let mut remaining = interior;
        let mut programs = Vec::new();
        while let Some(enter) = remaining.first() {
            let ordinal = i32::try_from(programs.len()).ok()?;
            let candidate = enter.stage;
            if enter.depth != 1
                || enter.phase != StageEvent::Enter
                || candidate.key.candidate != ordinal
                || candidate.family == StageFamily::AdaptiveSelection
            {
                return None;
            }
            let end = remaining
                .iter()
                .position(|event| event.depth == 1 && event.phase == StageEvent::Leave)?;
            let (body, tail) = remaining.split_at(end.wrapping_add(1));
            let mut phase = RootPhase::BeforeEnter;
            for event in body.iter() {
                let stage = event.stage;
                if event.depth < 1
                    || stage.key.candidate != ordinal
                    || stage.family == StageFamily::AdaptiveSelection
                {
                    return None;
                }
                if event.depth == 1 {
                    if !std::ptr::eq(event.stage, enter.stage) {
                        return None;
                    }
                    phase = match (phase, event.phase) {
                        (RootPhase::BeforeEnter, StageEvent::Enter) => RootPhase::Entered,
                        (RootPhase::Entered, StageEvent::Kernel) => RootPhase::Running,
                        (RootPhase::Running, StageEvent::LookupEnter | StageEvent::LookupLeave) => {
                            RootPhase::Running
                        },
                        (RootPhase::Running, StageEvent::KernelOutput) => RootPhase::Returned,
                        (RootPhase::Returned, StageEvent::Leave) => RootPhase::Left,
                        _ => return None,
                    };
                }
            }
            if !matches!(phase, RootPhase::Left) {
                return None;
            }
            programs.push(CandidateProgram {
                root: candidate,
                walk: body,
            });
            remaining = tail;
        }
        (!programs.is_empty()).then_some(NativePrograms::Alternatives(programs))
    }

    /// Whether a captured occurrence belongs to a complete conditional program.
    pub(super) fn conditional_walk(&self, stage: &Stage) -> Option<NativeWalk<'_>> {
        let Backend::Native { table } = &self.backend else {
            return None;
        };
        if !table
            .stages()
            .iter()
            .any(|other| std::ptr::eq(other, stage))
        {
            return None;
        }
        match self.native_programs()? {
            NativePrograms::Fixed(events) => Some(events),
            NativePrograms::Alternatives(programs) => programs
                .into_iter()
                .find(|program| {
                    program
                        .walk
                        .iter()
                        .any(|event| std::ptr::eq(event.stage, stage))
                })
                .map(|program| program.walk),
        }
    }
}
