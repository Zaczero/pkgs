//! Attach generated source context and bound the primary frontend error count.

use std::io::{self, Write};

use jai_base::{DiagnosticCascadeGroup, DiagnosticReport, DiagnosticSourceArena};

pub(crate) fn add_origins(group: &mut DiagnosticCascadeGroup, sources: &DiagnosticSourceArena) {
    group.add_origins(sources);
}

pub(crate) fn write<W: Write>(
    out: &mut W,
    report: &DiagnosticReport,
    color: bool,
) -> io::Result<()> {
    report.write_annotated(out, color, &[])
}

pub(crate) const PRIMARY_ERROR_LIMIT: usize = 16;

/// Warnings and related notes do not consume the workspace's primary budget.
#[derive(Default)]
pub(crate) struct ErrorBudget(usize);

impl ErrorBudget {
    pub(crate) fn admit(&mut self, diag: &jai_core::Diag) -> bool {
        if diag.severity != jai_core::DiagSeverity::Error {
            return true;
        }
        if self.0 == PRIMARY_ERROR_LIMIT {
            return false;
        }
        self.0 += 1;
        true
    }
}

/// The scheduler may already have stopped optional work or folded duplicate
/// errors. The final merge also admits diagnostics raised by the coordinator.
pub(crate) fn apply_error_limit(merged: &mut Vec<jai_core::Diag>, scheduled_limit: bool) {
    let mut budget = ErrorBudget::default();
    merged.retain(|d| budget.admit(d));
    if (scheduled_limit || budget.0 == PRIMARY_ERROR_LIMIT)
        && let Some(last) = merged
            .iter_mut()
            .rev()
            .find(|d| d.severity == jai_core::DiagSeverity::Error)
    {
        last.notes.push(jai_core::DiagNote::note(
            None,
            format!("reached the limit of {PRIMARY_ERROR_LIMIT} errors; more errors may remain"),
        ));
    }
}
