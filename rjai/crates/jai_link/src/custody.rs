//! File retention when a producer's consuming wait cannot be established.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CleanupOperation {
    SignalGroup,
    ObserveExit,
    ConsumeWait,
    ReadStdout,
    ReadStderr,
    DescendantHeldStdout,
    DescendantHeldStderr,
    RemoveResponse,
    InspectGeneratedFile,
    RemoveGeneratedFile,
    RemoveGeneratedDirectory,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CleanupCause {
    pub resource: Option<PathBuf>,
    pub operation: CleanupOperation,
    pub message: String,
    pub os_error: Option<i32>,
}

impl CleanupCause {
    pub fn io(operation: CleanupOperation, error: &std::io::Error) -> Self {
        Self {
            resource: None,
            operation,
            message: error.to_string(),
            os_error: error.raw_os_error(),
        }
    }

    pub fn at_resource(mut self, resource: &std::path::Path) -> Self {
        self.resource = Some(resource.to_owned());
        self
    }

    pub fn description(&self) -> String {
        match &self.resource {
            Some(resource) => format!(
                "{:?} for {}: {}",
                self.operation,
                resource.display(),
                self.message
            ),
            None => format!("{:?}: {}", self.operation, self.message),
        }
    }

    /// Cleanup residue after a successful build is a nonfatal warning.
    pub fn warning_message(&self) -> String {
        let operation = match self.operation {
            CleanupOperation::InspectGeneratedFile => "inspect intermediate file",
            CleanupOperation::RemoveGeneratedFile => "remove intermediate file",
            CleanupOperation::RemoveGeneratedDirectory => "remove intermediate directory",
            CleanupOperation::RemoveResponse => "remove linker response file",
            CleanupOperation::SignalGroup => "signal the owned tool group",
            CleanupOperation::ObserveExit => "observe owned tool exit",
            CleanupOperation::ConsumeWait => "collect the owned tool wait status",
            CleanupOperation::ReadStdout => "capture owned tool stdout",
            CleanupOperation::ReadStderr => "capture owned tool stderr",
            CleanupOperation::DescendantHeldStdout => "drain descendant-held stdout stream",
            CleanupOperation::DescendantHeldStderr => "drain descendant-held stderr stream",
        };
        match &self.resource {
            Some(path) => format!("could not {operation} {}: {}", path.display(), self.message),
            None => format!("could not {operation}: {}", self.message),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetainedPathKind {
    Response,
    GeneratedFile,
    GeneratedDirectory,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetainedPath {
    pub path: PathBuf,
    pub kind: RetainedPathKind,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileCustodyReport {
    pub unknown: Option<CleanupCause>,
    pub cleanup_causes: Vec<CleanupCause>,
    pub retained: Vec<RetainedPath>,
}

impl FileCustodyReport {
    pub fn is_empty(&self) -> bool {
        self.unknown.is_none() && self.cleanup_causes.is_empty() && self.retained.is_empty()
    }

    pub fn diagnostic_messages(&self) -> Vec<String> {
        let mut messages = Vec::new();
        if let Some(unknown) = &self.unknown {
            messages.push(format!(
                "producer custody is unknown after {}",
                unknown.description()
            ));
        }
        messages.extend(
            self.cleanup_causes
                .iter()
                .map(|cause| format!("additional cleanup failure {}", cause.description())),
        );
        messages.extend(
            self.retained
                .iter()
                .map(|path| format!("retained {:?}: {}", path.kind, path.path.display())),
        );
        messages
    }

    /// Unknown producer custody is never downgraded to a success warning.
    pub fn successful_cleanup_warnings(&self) -> Vec<String> {
        self.cleanup_causes
            .iter()
            .map(CleanupCause::warning_message)
            .collect()
    }

    pub(crate) fn merge(mut self, other: Self) -> Self {
        if let Some(unknown) = other.unknown {
            if let Some(existing) = &self.unknown {
                if existing != &unknown && !self.cleanup_causes.contains(&unknown) {
                    self.cleanup_causes.push(unknown);
                }
            } else {
                self.unknown = Some(unknown);
            }
        }
        for cause in other.cleanup_causes {
            if !self.cleanup_causes.contains(&cause) {
                self.cleanup_causes.push(cause);
            }
        }
        for path in other.retained {
            if !self.retained.contains(&path) {
                self.retained.push(path);
            }
        }
        self
    }
}

/// A file disposition and observation handle, never process or deletion authority.
/// Absence of uncertainty does not certify settlement of pending work.
#[derive(Clone, Debug, Default)]
pub struct FileCustody(Arc<Mutex<CustodyState>>);

#[derive(Debug, Default)]
struct CustodyState {
    report: FileCustodyReport,
    // Native and pump boundaries can project one failure before other owners drop.
    // Keep append-only projection cursors, rather than replaying the same notes.
    projected_cleanup: usize,
    projected_retained: usize,
    projected_unknown: bool,
}

impl FileCustody {
    pub fn snapshot(&self) -> FileCustodyReport {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .report
            .clone()
    }

    /// Import the outcome of an independently settled child in admission order.
    pub(crate) fn merge(&self, report: FileCustodyReport) {
        if !report.is_empty() {
            let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
            state.report = std::mem::take(&mut state.report).merge(report);
        }
    }

    pub fn is_unknown(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .report
            .unknown
            .is_some()
    }

    pub(crate) fn mark_unknown(&self, cause: CleanupCause) {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .report
            .unknown
            .get_or_insert(cause);
    }

    pub fn record_cleanup(&self, cause: CleanupCause) {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let report = &mut state.report;
        if !report.cleanup_causes.contains(&cause) {
            report.cleanup_causes.push(cause);
        }
    }

    pub fn retain(&self, path: PathBuf, kind: RetainedPathKind) {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let report = &mut state.report;
        let path = RetainedPath { path, kind };
        if !report.retained.contains(&path) {
            report.retained.push(path);
        }
    }

    /// Acknowledge diagnostic projection only; this conveys no resource receipt.
    pub fn acknowledge_projection(&self, snapshot: &FileCustodyReport) {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if snapshot.unknown.is_some() && snapshot.unknown == state.report.unknown {
            state.projected_unknown = true;
        }
        if state
            .report
            .cleanup_causes
            .starts_with(&snapshot.cleanup_causes)
        {
            state.projected_cleanup = state.projected_cleanup.max(snapshot.cleanup_causes.len());
        }
        if state.report.retained.starts_with(&snapshot.retained) {
            state.projected_retained = state.projected_retained.max(snapshot.retained.len());
        }
    }

    /// New diagnostic facts since the previous projection; snapshot remains complete.
    pub fn take_unprojected(&self) -> FileCustodyReport {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let delta = FileCustodyReport {
            unknown: (!state.projected_unknown)
                .then(|| state.report.unknown.clone())
                .flatten(),
            cleanup_causes: state.report.cleanup_causes[state.projected_cleanup..].to_vec(),
            retained: state.report.retained[state.projected_retained..].to_vec(),
        };
        let has_unknown = state.report.unknown.is_some();
        state.projected_unknown = state.projected_unknown || has_unknown;
        state.projected_cleanup = state.report.cleanup_causes.len();
        state.projected_retained = state.report.retained.len();
        delta
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LinkError;

    #[test]
    fn later_owner_retention_adds_only_new_diagnostics_but_keeps_a_complete_snapshot() {
        let files = FileCustody::default();
        files.mark_unknown(CleanupCause::io(
            CleanupOperation::ObserveExit,
            &std::io::Error::other("exit observation failed"),
        ));
        files.retain("first.rsp".into(), RetainedPathKind::Response);
        files.acknowledge_projection(&files.snapshot());
        files.retain("later-staged".into(), RetainedPathKind::GeneratedFile);
        let delta = files.take_unprojected();
        assert!(delta.unknown.is_none());
        assert_eq!(delta.retained, vec![RetainedPath {
            path: "later-staged".into(),
            kind: RetainedPathKind::GeneratedFile
        }]);
        assert!(files.take_unprojected().is_empty());
        let complete = files.snapshot();
        assert!(complete.unknown.is_some());
        assert_eq!(complete.retained.len(), 2);
    }

    #[test]
    fn cleanup_enrichment_keeps_the_primary_and_all_independent_causes() {
        let files = FileCustody::default();
        files.mark_unknown(CleanupCause::io(
            CleanupOperation::ObserveExit,
            &std::io::Error::from_raw_os_error(10),
        ));
        files.retain("private-response.rsp".into(), RetainedPathKind::Response);
        let primary = LinkError::Failed {
            tool: "owned-tool".into(),
            command: "distinct-command".into(),
            stderr: "producer-29".into(),
        };
        let identity = primary.identity();
        let first = primary.with_cleanup(files.snapshot());
        let later = FileCustodyReport {
            unknown: None,
            cleanup_causes: vec![CleanupCause::io(
                CleanupOperation::RemoveGeneratedFile,
                &std::io::Error::from_raw_os_error(13),
            )],
            retained: Vec::new(),
        };
        let error = first.with_cleanup(later);
        assert_eq!(error.identity(), identity);
        assert_eq!(error.stderr(), Some("producer-29"));
        assert!(
            matches!(error.primary(), LinkError::Failed { command, .. } if command == "distinct-command")
        );
        let report = error.cleanup().unwrap();
        assert_eq!(
            report.unknown.as_ref().unwrap().operation,
            CleanupOperation::ObserveExit
        );
        assert_eq!(
            report.cleanup_causes[0].operation,
            CleanupOperation::RemoveGeneratedFile
        );
        assert_eq!(
            report.retained[0].path,
            PathBuf::from("private-response.rsp")
        );
    }
}
