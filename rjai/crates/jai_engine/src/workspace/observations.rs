//! Request-scoped compiler observations that outlive transactional workspace snapshots.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use jai_base::{
    CompileTimeTermination, Diagnostic, DiagnosticReportRecord, DiagnosticSource,
    DiagnosticSourceArena, DiagnosticWorkspace, ObservationId, ObservationScope, Severity,
    SourceOriginSnapshot,
};

use crate::workspace::messages::{AdmittedMessageSlots, WorkspaceMessageDraft};
use crate::workspace::publication::{
    WorkspaceReadSet, WorkspaceRevisionOwner, WorkspaceRevisionPlan,
};
use crate::{
    CompilerReportMode, WorkspaceError, WorkspaceHandle, WorkspaceMessageLocation,
    WorkspaceRevisionStamp, WorkspaceStore,
};

#[doc(hidden)]
pub type ReportSources = Rc<[Arc<SourceOriginSnapshot>]>;

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct ObservedReport {
    pub position: usize,
    pub mode: CompilerReportMode,
    pub location: Option<WorkspaceMessageLocation>,
    pub workspace: Option<DiagnosticWorkspace>,
    diagnostic: Arc<PreparedReportDiagnostic>,
}

impl ObservedReport {
    pub fn diagnostic(&self) -> &Diagnostic {
        &self.diagnostic.record.diagnostic
    }

    pub fn source(&self) -> Option<&DiagnosticSource> {
        self.diagnostic
            .record
            .source
            .and_then(|source| self.diagnostic.sources.get(source))
    }

    pub fn sources(&self) -> &DiagnosticSourceArena {
        &self.diagnostic.sources
    }
}

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct ProjectedObservedReport {
    pub position: usize,
    pub mode: CompilerReportMode,
    pub record: DiagnosticReportRecord,
    pub location: Option<WorkspaceMessageLocation>,
    pub workspace: Option<DiagnosticWorkspace>,
}

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct ObservationProjection {
    pub sources: DiagnosticSourceArena,
    pub reports: Vec<ProjectedObservedReport>,
    pub termination: Option<Arc<CompileTimeTermination>>,
}

#[derive(Debug)]
struct CompilerReport {
    mode: CompilerReportMode,
    diagnostic: Arc<PreparedReportDiagnostic>,
    location: Option<WorkspaceMessageLocation>,
    workspace: Option<DiagnosticWorkspace>,
}

#[derive(Debug)]
enum CompilerObservation {
    Report(CompilerReport),
    Exited(Arc<CompileTimeTermination>),
}

enum ProjectedObservation {
    Report {
        position: usize,
        mode: CompilerReportMode,
        diagnostic: Arc<PreparedReportDiagnostic>,
        location: Option<WorkspaceMessageLocation>,
        workspace: Option<DiagnosticWorkspace>,
    },
    Exited(Arc<CompileTimeTermination>),
}

#[derive(Debug)]
pub(super) struct CompilerObservations {
    scope: Arc<ObservationScope>,
    entries: Vec<CompilerObservation>,
}

impl Default for CompilerObservations {
    fn default() -> Self {
        Self {
            scope: ObservationScope::new(),
            entries: Vec::new(),
        }
    }
}

#[derive(Clone)]
#[doc(hidden)]
pub struct ObservationReceipt {
    journal: Rc<RefCell<CompilerObservations>>,
    end: usize,
}

impl std::fmt::Debug for ObservationReceipt {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ObservationReceipt")
            .field("end", &self.end)
            .finish_non_exhaustive()
    }
}

impl PartialEq for ObservationReceipt {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.journal, &other.journal) && self.end == other.end
    }
}

impl Eq for ObservationReceipt {}

impl ObservationReceipt {
    #[doc(hidden)]
    pub fn end(&self) -> usize {
        self.end
    }

    #[doc(hidden)]
    pub fn same_journal(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.journal, &other.journal)
    }

    #[doc(hidden)]
    pub fn join(&self, other: &Self) -> Result<Self, WorkspaceError> {
        if !self.same_journal(other) {
            return Err(WorkspaceError::ObservationScopeMismatch);
        }
        Ok(Self {
            journal: Rc::clone(&self.journal),
            end: self.end.max(other.end),
        })
    }

    #[doc(hidden)]
    pub fn termination(&self) -> Result<Option<Arc<CompileTimeTermination>>, WorkspaceError> {
        let journal = self.journal.borrow();
        self.validate_end(&journal)?;
        Ok(journal.entries[..self.end]
            .iter()
            .find_map(|entry| match entry {
                CompilerObservation::Exited(termination) => Some(Arc::clone(termination)),
                CompilerObservation::Report(_) => None,
            }))
    }

    #[doc(hidden)]
    pub fn contains_termination(
        &self,
        termination: &CompileTimeTermination,
    ) -> Result<bool, WorkspaceError> {
        let journal = self.journal.borrow();
        self.validate_end(&journal)?;
        let id = termination.id();
        if !Arc::ptr_eq(id.scope(), &journal.scope) || id.position() >= self.end {
            return Ok(false);
        }
        Ok(matches!(
            journal.entries.get(id.position()),
            Some(CompilerObservation::Exited(observed))
                if observed.as_ref() == termination
        ))
    }

    #[doc(hidden)]
    pub fn report(&self, id: &ObservationId) -> Option<ObservedReport> {
        let journal = self.journal.borrow();
        if !Arc::ptr_eq(id.scope(), &journal.scope) || id.position() >= self.end {
            return None;
        }
        match journal.entries.get(id.position())? {
            CompilerObservation::Report(report) => Some(ObservedReport {
                position: id.position(),
                mode: report.mode,
                location: report.location.clone(),
                workspace: report.workspace.clone(),
                diagnostic: Arc::clone(&report.diagnostic),
            }),
            CompilerObservation::Exited(_) => None,
        }
    }

    #[doc(hidden)]
    pub fn materialize(&self) -> Result<ObservationProjection, WorkspaceError> {
        let journal = self.journal.borrow();
        self.validate_end(&journal)?;

        let selected = journal.entries[..self.end]
            .iter()
            .enumerate()
            .map(|(position, entry)| match entry {
                CompilerObservation::Report(report) => ProjectedObservation::Report {
                    position,
                    mode: report.mode,
                    diagnostic: Arc::clone(&report.diagnostic),
                    location: report.location.clone(),
                    workspace: report.workspace.clone(),
                },
                CompilerObservation::Exited(observed) => {
                    ProjectedObservation::Exited(Arc::clone(observed))
                },
            })
            .collect::<Vec<_>>();
        drop(journal);

        let mut sources = DiagnosticSourceArena::default();
        let mut reports = Vec::new();
        let mut termination = None;
        for entry in selected {
            match entry {
                ProjectedObservation::Report {
                    position,
                    mode,
                    diagnostic,
                    location,
                    workspace,
                } => {
                    let mapped = sources.merge(&diagnostic.sources);
                    let mut record = diagnostic.record.clone();
                    if let Some(source) = record.source {
                        record.source = Some(*mapped.get(source.0 as usize).ok_or(
                            WorkspaceError::InvalidMessage(
                                "compiler observation references an unknown source".into(),
                            ),
                        )?);
                    }
                    reports.push(ProjectedObservedReport {
                        position,
                        mode,
                        record,
                        location,
                        workspace,
                    });
                },
                ProjectedObservation::Exited(observed) => {
                    termination.get_or_insert(observed);
                },
            }
        }
        Ok(ObservationProjection {
            sources,
            reports,
            termination,
        })
    }

    #[doc(hidden)]
    pub fn has_errors(&self) -> Result<bool, WorkspaceError> {
        let journal = self.journal.borrow();
        self.validate_end(&journal)?;
        Ok(journal.entries[..self.end].iter().any(|entry| match entry {
            CompilerObservation::Report(report) => {
                diagnostic_has_error(&report.diagnostic.record.diagnostic)
            },
            CompilerObservation::Exited(_) => false,
        }))
    }

    fn validate_end(&self, journal: &CompilerObservations) -> Result<(), WorkspaceError> {
        if self.end <= journal.entries.len() {
            Ok(())
        } else {
            Err(WorkspaceError::InvalidMessage(
                "compiler observation receipt extends beyond its journal".into(),
            ))
        }
    }
}

#[derive(Debug)]
pub(super) struct PreparedCompilerReport {
    workspace: WorkspaceHandle,
    reads: WorkspaceReadSet,
    state: Option<PreparedCompilerReportState>,
}

#[derive(Debug)]
struct PreparedCompilerReportState {
    workspace_identity: Option<DiagnosticWorkspace>,
    location: Option<WorkspaceMessageLocation>,
    diagnostic: Arc<PreparedReportDiagnostic>,
    mode: CompilerReportMode,
}

#[derive(Debug)]
struct PreparedReportDiagnostic {
    record: DiagnosticReportRecord,
    sources: DiagnosticSourceArena,
}

#[cfg(test)]
impl Drop for PreparedReportDiagnostic {
    fn drop(&mut self) {
        super::test_helpers::note_source_owner_drop();
    }
}

pub(super) struct PublishedCompilerReport {
    pub(super) receipt: ObservationReceipt,
    pub(super) id: ObservationId,
    pub(super) mode: CompilerReportMode,
    pub(super) revisions: Vec<WorkspaceRevisionStamp>,
}

struct ObservationAppendReservation {
    position: usize,
    end: usize,
}

struct AdmittedCompilerReport<'store, 'draft> {
    slots: AdmittedMessageSlots<'store>,
    prepared: &'draft mut PreparedCompilerReport,
    observation: ObservationAppendReservation,
    revisions: WorkspaceRevisionPlan,
}

fn diagnostic_has_error(diagnostic: &Diagnostic) -> bool {
    diagnostic.severity == Severity::Error || diagnostic.notes.iter().any(diagnostic_has_error)
}

impl WorkspaceStore {
    #[doc(hidden)]
    pub fn diagnostic_workspace(&self, handle: WorkspaceHandle) -> Option<DiagnosticWorkspace> {
        let number = u32::try_from(self.public_handle(handle).ok()?).ok()?;
        let name = self.name(handle).ok()?.to_owned();
        Some(DiagnosticWorkspace { number, name })
    }

    #[doc(hidden)]
    pub fn observation_receipt(&self) -> ObservationReceipt {
        let end = self.observations.borrow().entries.len();
        ObservationReceipt {
            journal: Rc::clone(&self.observations),
            end,
        }
    }

    fn reserve_report_observation(
        &mut self,
    ) -> Result<ObservationAppendReservation, WorkspaceError> {
        let mut observations = self.observations.borrow_mut();
        let end = observations
            .entries
            .len()
            .checked_add(1)
            .ok_or(WorkspaceError::SequenceExhausted)?;
        observations
            .entries
            .try_reserve(1)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        Ok(ObservationAppendReservation {
            position: end - 1,
            end,
        })
    }

    #[doc(hidden)]
    pub fn record_compile_time_exit(&mut self, status: i32) -> Arc<CompileTimeTermination> {
        let mut observations = self.observations.borrow_mut();
        let id = ObservationScope::observation_in(&observations.scope, observations.entries.len());
        let termination = Arc::new(CompileTimeTermination::new(id, status));
        observations
            .entries
            .push(CompilerObservation::Exited(Arc::clone(&termination)));
        termination
    }

    #[doc(hidden)]
    pub fn select_report_sources(
        &mut self,
        handle: WorkspaceHandle,
        sources: ReportSources,
    ) -> Result<(), WorkspaceError> {
        if self.record(handle)?.report_sources.as_deref() == Some(sources.as_ref()) {
            return Ok(());
        }
        let revisions = self.plan_revision_updates([
            WorkspaceRevisionOwner::ReportSources(handle),
            WorkspaceRevisionOwner::ReportSourceCatalog,
        ])?;
        self.preflight_commits(1)?;
        self.record_mut(handle)?.report_sources = Some(sources);
        revisions.apply(self);
        self.commit();
        Ok(())
    }

    #[doc(hidden)]
    pub fn report_source(
        &self,
        workspace: WorkspaceHandle,
        path: &[u8],
        execution_source: Option<&SourceOriginSnapshot>,
    ) -> Result<Option<Arc<SourceOriginSnapshot>>, WorkspaceError> {
        let execution_source = execution_source
            .filter(|source| source_path_matches(source, path))
            .map(|source| Arc::new(source.clone()));
        self.select_report_source(workspace, path, execution_source)
            .map(|(source, _)| source)
    }

    fn select_report_source(
        &self,
        workspace: WorkspaceHandle,
        path: &[u8],
        execution_source: Option<Arc<SourceOriginSnapshot>>,
    ) -> Result<
        (
            Option<Arc<SourceOriginSnapshot>>,
            Option<WorkspaceRevisionOwner>,
        ),
        WorkspaceError,
    > {
        let record = self.record(workspace)?;
        if let Some(source) = execution_source
            && source_path_matches(&source, path)
        {
            return Ok((Some(source), None));
        }

        let mut current = record
            .report_sources
            .as_deref()
            .into_iter()
            .flatten()
            .filter(|source| source_path_matches(source, path))
            .cloned()
            .collect::<Vec<_>>();
        if !current.is_empty() {
            return Ok((
                unique_equivalent_snapshot(current),
                Some(WorkspaceRevisionOwner::ReportSources(workspace)),
            ));
        }

        for (slot, record) in self.records.iter().enumerate() {
            if record.is_none() {
                continue;
            }
            let Some(&generation) = self.generations.get(slot) else {
                continue;
            };
            let handle = WorkspaceHandle {
                slot: slot as u32,
                generation,
            };
            if handle == workspace {
                continue;
            }
            if let Some(sources) = record
                .as_ref()
                .and_then(|record| record.report_sources.as_deref())
            {
                current.extend(
                    sources
                        .iter()
                        .filter(|source| source_path_matches(source, path))
                        .cloned(),
                );
            }
        }
        Ok((
            unique_equivalent_snapshot(current),
            Some(WorkspaceRevisionOwner::ReportSourceCatalog),
        ))
    }

    pub(super) fn prepare_compiler_report(
        &self,
        workspace: WorkspaceHandle,
        message: String,
        location: Option<WorkspaceMessageLocation>,
        execution_source: Option<Arc<SourceOriginSnapshot>>,
        mode: CompilerReportMode,
    ) -> Result<PreparedCompilerReport, WorkspaceError> {
        self.record(workspace)?;
        let workspace_identity = self.diagnostic_workspace(workspace);
        self.next_revision(WorkspaceRevisionOwner::Messages(workspace))?;
        let (source, source_owner) = match location.as_ref() {
            Some(location) => self.select_report_source(
                workspace,
                &location.fully_pathed_filename,
                execution_source,
            )?,
            None => (None, None),
        };
        let diagnostic = Arc::new(prepare_report_diagnostic(
            message,
            location.as_ref(),
            source,
            mode,
        ));
        let reads = self.capture_read_set(source_owner)?;
        Ok(PreparedCompilerReport {
            workspace,
            reads,
            state: Some(PreparedCompilerReportState {
                workspace_identity,
                location,
                diagnostic,
                mode,
            }),
        })
    }

    fn append_compiler_report(
        &mut self,
        reservation: ObservationAppendReservation,
        workspace_identity: Option<DiagnosticWorkspace>,
        location: Option<WorkspaceMessageLocation>,
        diagnostic: Arc<PreparedReportDiagnostic>,
        mode: CompilerReportMode,
    ) -> (ObservationReceipt, ObservationId) {
        debug_assert_eq!(
            self.observations.borrow().entries.len(),
            reservation.position
        );
        let mut observations = self.observations.borrow_mut();
        let id = ObservationScope::observation_in(&observations.scope, reservation.position);
        let receipt = ObservationReceipt {
            journal: Rc::clone(&self.observations),
            end: reservation.end,
        };
        observations
            .entries
            .push(CompilerObservation::Report(CompilerReport {
                mode,
                diagnostic,
                location,
                workspace: workspace_identity,
            }));
        (receipt, id)
    }
}

impl PreparedCompilerReport {
    pub(super) fn publish(
        &mut self,
        store: &mut WorkspaceStore,
    ) -> Result<PublishedCompilerReport, WorkspaceError> {
        Ok(self.admit(store)?.apply())
    }

    fn admit<'store, 'draft>(
        &'draft mut self,
        store: &'store mut WorkspaceStore,
    ) -> Result<AdmittedCompilerReport<'store, 'draft>, WorkspaceError> {
        let state = self
            .state
            .as_ref()
            .ok_or(WorkspaceError::PreparationConsumed)?;
        self.reads.validate(store)?;
        store.validate_live(self.workspace)?;
        store.preflight_commits(1)?;
        let marks_failed = matches!(
            state.mode,
            CompilerReportMode::Error | CompilerReportMode::ErrorContinuable
        );
        let revisions = store.plan_revision_updates(
            std::iter::once(WorkspaceRevisionOwner::Messages(self.workspace))
                .chain(marks_failed.then_some(WorkspaceRevisionOwner::Status(self.workspace))),
        )?;
        let observation = store.reserve_report_observation()?;
        let retained = store.record(self.workspace)?.terminal_message_reservation;
        let slots = store.admit_message_slots(self.workspace, 1, retained)?;
        Ok(AdmittedCompilerReport {
            slots,
            prepared: self,
            observation,
            revisions,
        })
    }
}

impl AdmittedCompilerReport<'_, '_> {
    fn apply(mut self) -> PublishedCompilerReport {
        let PreparedCompilerReportState {
            workspace_identity,
            location,
            diagnostic,
            mode,
        } = self
            .prepared
            .state
            .take()
            .expect("admitted compiler report retains its draft");
        let (receipt, id) = self.slots.store_mut().append_compiler_report(
            self.observation,
            workspace_identity,
            location,
            diagnostic,
            mode,
        );
        let store = self
            .slots
            .publish(std::iter::once(WorkspaceMessageDraft::compiler_report(
                receipt.clone(),
                id.clone(),
            )));
        if matches!(
            mode,
            CompilerReportMode::Error | CompilerReportMode::ErrorContinuable
        ) {
            store.records[self.prepared.workspace.slot as usize]
                .as_mut()
                .expect("admitted report retains its workspace")
                .status = jai_comptime_protocol::CompilerWorkspaceStatus::Failed;
        }
        let revisions = self.revisions.apply(store);
        store.commit();
        PublishedCompilerReport {
            receipt,
            id,
            mode,
            revisions,
        }
    }
}

fn report_diagnostic_severity(mode: CompilerReportMode) -> Severity {
    match mode {
        CompilerReportMode::Error | CompilerReportMode::ErrorContinuable => Severity::Error,
        CompilerReportMode::Warning => Severity::Warning,
        CompilerReportMode::Info => Severity::Info,
    }
}

fn prepare_report_diagnostic(
    message: String,
    location: Option<&WorkspaceMessageLocation>,
    source: Option<Arc<SourceOriginSnapshot>>,
    mode: CompilerReportMode,
) -> PreparedReportDiagnostic {
    #[cfg(test)]
    if source.is_some() {
        super::test_helpers::note_source_visit();
    }
    let mut diagnostic = Diagnostic::new(
        report_diagnostic_severity(mode),
        jai_base::TextRange::new(0, 0),
        message,
    );
    let mut sources = DiagnosticSourceArena::default();
    let source_reference = source.as_ref().and_then(|source| {
        let location = location?;
        let line = location
            .line_number
            .checked_sub(1)
            .and_then(|line| u32::try_from(line).ok())?;
        let column = location
            .character_number
            .checked_sub(1)
            .and_then(|column| usize::try_from(column).ok())?;
        let line_start = source.source.lines.line_start(line)? as usize;
        let line_end = source
            .source
            .lines
            .line_range(&source.source.source, line)?
            .end as usize;
        let start = line_start.checked_add(column)?.min(line_end);
        let range = jai_base::TextRange::new(start, start.saturating_add(1).min(line_end));
        let reference = sources.capture_source_origin_snapshot(source);
        diagnostic.set_source_anchor(jai_base::SourceAnchor {
            file: source.source.id,
            span: range,
        });
        Some(reference)
    });
    if source_reference.is_none()
        && let Some(location) = location
    {
        diagnostic.notes.push(Diagnostic::new(
            Severity::Note,
            jai_base::TextRange::new(0, 0),
            format!(
                "Reported at {}:{}.",
                jai_base::io::display_path_bytes(&location.fully_pathed_filename),
                location.line_number
            ),
        ));
    }
    PreparedReportDiagnostic {
        record: DiagnosticReportRecord {
            diagnostic,
            source: source_reference,
        },
        sources,
    }
}

fn source_path_matches(snapshot: &SourceOriginSnapshot, path: &[u8]) -> bool {
    #[cfg(test)]
    super::test_helpers::note_source_visit();
    jai_base::path_to_bytes(&jai_base::path_from_string(&snapshot.source.path)) == path
}

fn unique_equivalent_snapshot(
    candidates: Vec<Arc<SourceOriginSnapshot>>,
) -> Option<Arc<SourceOriginSnapshot>> {
    let first = candidates.first()?.clone();
    candidates
        .iter()
        .all(|candidate| first.source == candidate.source && first.parents == candidate.parents)
        .then_some(first)
}

#[cfg(test)]
mod tests;
