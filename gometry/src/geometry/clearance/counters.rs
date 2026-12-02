//! Source-probe work observed at the shared continuous-search boundary.

use std::cell::Cell;

thread_local! {
    static SOURCE_EVALUATIONS: Cell<u64> = const { Cell::new(0) };
    static SOURCE_EVALUATION_LIMIT: Cell<Option<u64>> = const { Cell::new(None) };
}

pub(crate) fn reset() {
    SOURCE_EVALUATIONS.set(0);
    SOURCE_EVALUATION_LIMIT.set(None);
}

pub(crate) fn set_source_evaluation_limit(limit: u64) {
    SOURCE_EVALUATION_LIMIT.set(Some(limit));
}

pub(crate) fn source_evaluation() -> bool {
    let evaluations = SOURCE_EVALUATIONS.get().saturating_add(1);
    SOURCE_EVALUATIONS.set(evaluations);
    SOURCE_EVALUATION_LIMIT
        .get()
        .is_none_or(|limit| evaluations <= limit)
}

pub(crate) fn source_evaluations() -> u64 {
    SOURCE_EVALUATIONS.get()
}
