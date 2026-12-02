//! Capture and borrow ordered native occurrences over their deduplicated stage table.

use std::collections::BTreeMap;
use std::ops::Range;

use super::{SpaceCoordinateRequest, Stage, StageKey};
use crate::crs::{InspectionOutcome, ProjDirection, StageEvent};
use crate::error::Result;

/// Structural occurrence order, including children in each native phase.
struct Event {
    stage: usize,
    phase: StageEvent,
    /// Occurrence depth is distinct from a deduplicated stage identity.
    depth: i32,
}

/// Stage identities and all their occurrences from one native enumeration.
pub(super) struct NativeTable {
    stages: Vec<Stage>,
    events: Vec<Event>,
    inspection: InspectionOutcome,
}

impl NativeTable {
    /// Capture stage facts on first sight and preserve every native occurrence in order.
    pub(super) fn capture(
        request: &SpaceCoordinateRequest<'_>,
        motion: Option<(f64, f64)>,
    ) -> Result<Self> {
        let mut stages = Vec::new();
        let mut events = Vec::new();
        let mut indices = BTreeMap::new();
        let inspection = request.visit_stages(ProjDirection::Forward, |stage| {
            let key = StageKey {
                identity: stage.identity(),
                direction: stage.direction(),
                candidate: stage.candidate(),
            };
            let index = match indices.entry(key) {
                std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let index = stages.len();
                    stages.push(Stage::capture(
                        stage,
                        &request.projection_preparation,
                        motion,
                    )?);
                    entry.insert(index);
                    index
                },
            };
            events.push(Event {
                stage: index,
                phase: stage.event(),
                depth: stage.depth(),
            });
            Ok(())
        })?;
        Ok(Self {
            stages,
            events,
            inspection,
        })
    }

    /// Deduplicated stages, for queries independent of occurrence order.
    pub(super) fn stages(&self) -> &[Stage] {
        &self.stages
    }

    /// Whether capture enumerated the entire native walk.
    pub(super) const fn is_complete(&self) -> bool {
        matches!(self.inspection, InspectionOutcome::Complete)
    }

    /// Borrow the ordered occurrences only if this table's inspection was complete.
    pub(super) fn complete_walk(&self) -> Option<NativeWalk<'_>> {
        self.is_complete().then_some(NativeWalk {
            stages: &self.stages,
            events: &self.events,
        })
    }
}

/// One occurrence of a stage; repeated occurrences borrow the same stage.
pub(super) struct Occurrence<'a> {
    /// Deduplicated native stage, shared by all its occurrences.
    pub(super) stage: &'a Stage,
    /// Native execution phase of this occurrence.
    pub(super) phase: StageEvent,
    /// Original native nesting depth, even within a subwalk.
    pub(super) depth: i32,
}

/// Ordered occurrences from one complete native capture. Positions are relative to this view;
/// splitting preserves each occurrence's original phase, depth and stage identity.
#[derive(Clone, Copy)]
pub(super) struct NativeWalk<'a> {
    stages: &'a [Stage],
    events: &'a [Event],
}

impl<'a> NativeWalk<'a> {
    /// Resolve a captured occurrence through its issuing stage table.
    #[expect(
        clippy::indexing_slicing,
        reason = "capture assigns each event a slot in this same stage table"
    )]
    const fn resolve(self, event: &Event) -> Occurrence<'a> {
        Occurrence {
            stage: &self.stages[event.stage],
            phase: event.phase,
            depth: event.depth,
        }
    }

    /// Number of occurrences, not the number of distinct stages.
    pub(super) const fn len(self) -> usize {
        self.events.len()
    }

    /// Resolve an occurrence by its position in this walk.
    pub(super) fn get(self, index: usize) -> Option<Occurrence<'a>> {
        self.events.get(index).map(|event| self.resolve(event))
    }

    /// Resolve the first occurrence, if present.
    pub(super) fn first(self) -> Option<Occurrence<'a>> {
        self.get(0)
    }

    /// Resolve the last occurrence, if present.
    pub(super) fn last(self) -> Option<Occurrence<'a>> {
        self.events.last().map(|event| self.resolve(event))
    }

    /// Borrow a checked range of occurrences without resolving them.
    pub(super) fn get_range(self, range: Range<usize>) -> Option<Self> {
        Some(Self {
            events: self.events.get(range)?,
            ..self
        })
    }

    /// Split at an in-bounds position without resolving either half.
    pub(super) const fn split_at(self, mid: usize) -> (Self, Self) {
        let (head, tail) = self.events.split_at(mid);
        (
            Self {
                events: head,
                ..self
            },
            Self {
                events: tail,
                ..self
            },
        )
    }

    /// Split the phases around one existing occurrence selected from this walk.
    /// Only that occurrence is excluded: its enter and finalization events
    /// still belong to their original side of the split.
    pub(super) const fn split_around(self, index: usize) -> (Self, Self) {
        let (head, tail) = self.split_at(index);
        let (_, after) = tail
            .events
            .split_first()
            .expect("selected native occurrence is in the walk");
        (head, Self {
            events: after,
            ..self
        })
    }

    /// Resolve occurrences on demand, in captured order.
    pub(super) fn iter(self) -> impl ExactSizeIterator<Item = Occurrence<'a>> {
        self.events.iter().map(move |event| self.resolve(event))
    }

    /// Resolve only occurrences in the given phase, retaining their positions in this walk.
    pub(super) fn stages_in_phase(
        self,
        phase: StageEvent,
    ) -> impl Iterator<Item = (usize, &'a Stage)> {
        self.events
            .iter()
            .enumerate()
            .filter(move |(_, event)| event.phase == phase)
            .map(move |(index, event)| (index, self.resolve(event).stage))
    }
}
