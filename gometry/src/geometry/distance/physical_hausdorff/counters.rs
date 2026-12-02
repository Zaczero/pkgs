//! Count actual source probes and correspondence work in the physical solver.

use std::cell::Cell;

use crate::geometry::clearance::counters::reset as reset_clearance;
pub(crate) use crate::geometry::clearance::counters::{
    set_source_evaluation_limit, source_evaluations,
};

thread_local! {
    static MOVING_CORRESPONDENCE_EVALUATIONS: Cell<u64> = const { Cell::new(0) };
}

pub(crate) fn reset() {
    reset_clearance();
    MOVING_CORRESPONDENCE_EVALUATIONS.set(0);
}

pub(crate) fn moving_correspondence_evaluation() {
    MOVING_CORRESPONDENCE_EVALUATIONS
        .set(MOVING_CORRESPONDENCE_EVALUATIONS.get().saturating_add(1));
}

pub(crate) fn moving_correspondence_evaluations() -> u64 {
    MOVING_CORRESPONDENCE_EVALUATIONS.get()
}
