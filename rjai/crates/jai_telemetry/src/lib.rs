#![forbid(unsafe_code)]

mod config;
mod json;
mod metrics;
mod milestone;
mod owner;
mod process_memory;
mod recorder;
mod snapshot;
mod trace;

pub use config::{
    ProcessState, RunLabels, StorageState, TelemetryConfig, TelemetryIdentity, TelemetryMode,
    TelemetryOutputMode,
};
pub use json::SCHEMA;
pub use metrics::{Metric, Phase};
pub use milestone::{Milestone, MilestoneName, MilestoneOwner};
pub use owner::{
    LookupVisibilityRoute, LookupVisibilityWork, Owner, OwnerSpan, OwnerSummary, OwnerTotals, Work,
    checkpoint_thread, count, count_batch, current_handle, event, milestone, record_allocation,
    record_hir_lowering, record_lookup_visibility, record_on_thread, recording, span,
};
pub use recorder::{
    PhaseId, PhaseToken, SubprocessId, SubprocessToken, Telemetry, TelemetryHandle,
};
pub use snapshot::{MemoryMarker, PhaseRecord, SourceRecord, SubprocessRecord, TelemetrySnapshot};
pub use trace::Event;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod owner_checks;
