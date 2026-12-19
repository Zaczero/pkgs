//! The workspace state machine: `WorkspaceState`, legal phase advancement, target freeze,
//! and prepared terminal-failure publication.

use std::sync::Arc;

use jai_comptime_protocol::CompilerCompletionError;

use crate::workspace::messages::{AdmittedMessageSlots, WorkspaceMessageDraft};
use crate::workspace::operation::{
    AppliedWorkspaceOperation, CompilerOperationReply, OperationCommitReceiptKind,
};
use crate::workspace::publication::{
    WorkspaceReadSet, WorkspaceRevisionOwner, WorkspaceRevisionPlan,
};
use crate::{
    CompilerIntrinsicResponse, CustomLinkState, LinkPlanManifest, PublishedOutput,
    WorkspaceCompletion, WorkspaceError, WorkspaceHandle, WorkspaceMessageKind,
    WorkspaceMessagePayload, WorkspacePhase, WorkspaceStore, public_compilation_phase,
};

/// Complete lifecycle state for one compiler workspace.
///
/// `WorkspacePhase` remains the public message projection.  This richer state
/// owns the target freeze and link handshake data so a live record cannot pair
/// an unrelated phase with a stale target or custom-link outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkspaceState {
    Created {
        target: Option<jai_semantic_model::FrozenTarget>,
    },
    SourcesOpen {
        target: Option<jai_semantic_model::FrozenTarget>,
    },
    Parsing {
        target: Option<jai_semantic_model::FrozenTarget>,
    },
    Resolving {
        target: Option<jai_semantic_model::FrozenTarget>,
    },
    Typechecking {
        target: Option<jai_semantic_model::FrozenTarget>,
    },
    TargetCodeReady {
        target: jai_semantic_model::FrozenTarget,
    },
    LinkPlanReady {
        target: jai_semantic_model::FrozenTarget,
        manifest: LinkPlanManifest,
    },
    CustomLinkPending {
        target: jai_semantic_model::FrozenTarget,
        manifest: LinkPlanManifest,
    },
    CustomLinkCompleted {
        target: jai_semantic_model::FrozenTarget,
        manifest: LinkPlanManifest,
        exit_code: i32,
    },
    Linking {
        target: jai_semantic_model::FrozenTarget,
        manifest: Option<LinkPlanManifest>,
        custom_link: CustomLinkState,
    },
    Complete {
        completion: Arc<WorkspaceCompletion>,
    },
    Failed {
        target: Option<jai_semantic_model::FrozenTarget>,
        manifest: Option<LinkPlanManifest>,
        custom_link: CustomLinkState,
        message: String,
    },
    Cancelled {
        target: Option<jai_semantic_model::FrozenTarget>,
        manifest: Option<LinkPlanManifest>,
        custom_link: CustomLinkState,
    },
}

impl WorkspaceState {
    pub fn phase(&self) -> WorkspacePhase {
        match self {
            Self::Created { .. } => WorkspacePhase::Created,
            Self::SourcesOpen { .. } => WorkspacePhase::SourcesOpen,
            Self::Parsing { .. } => WorkspacePhase::Parsing,
            Self::Resolving { .. } => WorkspacePhase::Resolving,
            Self::Typechecking { .. } => WorkspacePhase::Typechecking,
            Self::TargetCodeReady { .. } => WorkspacePhase::TargetCodeReady,
            Self::LinkPlanReady { .. }
            | Self::CustomLinkPending { .. }
            | Self::CustomLinkCompleted { .. } => WorkspacePhase::LinkPlanReady,
            Self::Linking { .. } => WorkspacePhase::Linking,
            Self::Complete { .. } => WorkspacePhase::Complete,
            Self::Failed { .. } => WorkspacePhase::Failed,
            Self::Cancelled { .. } => WorkspacePhase::Cancelled,
        }
    }

    pub fn target(&self) -> Option<&jai_semantic_model::FrozenTarget> {
        match self {
            Self::Created { target }
            | Self::SourcesOpen { target }
            | Self::Parsing { target }
            | Self::Resolving { target }
            | Self::Typechecking { target } => target.as_ref(),
            Self::TargetCodeReady { target }
            | Self::LinkPlanReady { target, .. }
            | Self::CustomLinkPending { target, .. }
            | Self::CustomLinkCompleted { target, .. }
            | Self::Linking { target, .. } => Some(target),
            Self::Complete { completion } => completion.target(),
            Self::Failed { target, .. } | Self::Cancelled { target, .. } => target.as_ref(),
        }
    }

    pub fn link_plan(&self) -> Option<&LinkPlanManifest> {
        match self {
            Self::LinkPlanReady { manifest, .. }
            | Self::CustomLinkPending { manifest, .. }
            | Self::CustomLinkCompleted { manifest, .. } => Some(manifest),
            Self::Complete { completion } => completion.manifest.as_ref(),
            Self::Linking { manifest, .. }
            | Self::Failed { manifest, .. }
            | Self::Cancelled { manifest, .. } => manifest.as_ref(),
            _ => None,
        }
    }

    pub fn custom_link_state(&self) -> CustomLinkState {
        match self {
            Self::CustomLinkPending { .. } => CustomLinkState::Pending,
            Self::CustomLinkCompleted { exit_code, .. } => CustomLinkState::Completed {
                exit_code: *exit_code,
            },
            Self::Complete { completion } => completion.custom_link.clone(),
            Self::Linking { custom_link, .. }
            | Self::Failed { custom_link, .. }
            | Self::Cancelled { custom_link, .. } => custom_link.clone(),
            _ => CustomLinkState::NotRequested,
        }
    }

    pub(super) fn accepts_source_admission(&self) -> bool {
        self.target().is_none()
            && matches!(
                self.phase(),
                WorkspacePhase::Created | WorkspacePhase::SourcesOpen
            )
    }

    pub(super) fn accepts_options_update(&self) -> bool {
        self.accepts_source_admission()
    }

    pub(super) fn accepts_data_mutation(&self) -> bool {
        self.target().is_none()
            && matches!(
                self.phase(),
                WorkspacePhase::Created
                    | WorkspacePhase::SourcesOpen
                    | WorkspacePhase::Parsing
                    | WorkspacePhase::Resolving
                    | WorkspacePhase::Typechecking
            )
    }

    pub(super) fn pre_phase(
        phase: WorkspacePhase,
        target: Option<jai_semantic_model::FrozenTarget>,
    ) -> Self {
        match phase {
            WorkspacePhase::Created => Self::Created { target },
            WorkspacePhase::SourcesOpen => Self::SourcesOpen { target },
            WorkspacePhase::Parsing => Self::Parsing { target },
            WorkspacePhase::Resolving => Self::Resolving { target },
            WorkspacePhase::Typechecking => Self::Typechecking { target },
            _ => unreachable!("pre_phase only accepts source-analysis phases"),
        }
    }

    fn failure(self, message: String) -> Self {
        self.failure_with_custom_link(message, None)
    }

    fn failure_with_custom_link(self, message: String, exit_code: Option<i32>) -> Self {
        let target = self.target().cloned();
        let manifest = self.link_plan().cloned();
        let custom_link = match self.custom_link_state() {
            CustomLinkState::Pending => CustomLinkState::Failed {
                exit_code,
                message: message.clone(),
            },
            CustomLinkState::Completed {
                exit_code: accepted,
            } => CustomLinkState::Failed {
                exit_code: exit_code.or(Some(accepted)),
                message: message.clone(),
            },
            custom_link => custom_link,
        };
        Self::Failed {
            target,
            manifest,
            custom_link,
            message,
        }
    }
}

#[derive(Debug)]
pub struct PreparedAdvance {
    handle: WorkspaceHandle,
    reads: WorkspaceReadSet,
    next_state: WorkspaceState,
    messages: Vec<WorkspaceMessageDraft>,
    revision_owners: Vec<WorkspaceRevisionOwner>,
}

pub(super) struct AdmittedAdvance<'a> {
    slots: AdmittedMessageSlots<'a>,
    handle: WorkspaceHandle,
    next_state: WorkspaceState,
    terminal_message_reservation: usize,
    revisions: WorkspaceRevisionPlan,
    messages: Vec<WorkspaceMessageDraft>,
}

struct PreparedFailure {
    handle: WorkspaceHandle,
    reads: WorkspaceReadSet,
    next_state: WorkspaceState,
    messages: Vec<WorkspaceMessageDraft>,
    revision_owners: Vec<WorkspaceRevisionOwner>,
}

struct AdmittedFailure<'a> {
    slots: AdmittedMessageSlots<'a>,
    handle: WorkspaceHandle,
    next_state: WorkspaceState,
    messages: Vec<WorkspaceMessageDraft>,
    revisions: WorkspaceRevisionPlan,
}

impl PreparedAdvance {
    pub fn apply(self, store: &mut WorkspaceStore) -> Result<(), WorkspaceError> {
        self.publish(store).map(|_| ())
    }

    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        Ok(self.admit(store)?.apply())
    }

    fn preflight_for_external_effect(
        &self,
        store: &mut WorkspaceStore,
    ) -> Result<(), WorkspaceError> {
        self.reads.validate(store)?;
        store.preflight_commits(1)?;
        let terminal = matches!(
            self.next_state.phase(),
            WorkspacePhase::Complete | WorkspacePhase::Failed | WorkspacePhase::Cancelled
        );
        let retained = if terminal {
            0
        } else {
            store.record(self.handle)?.terminal_message_reservation
        };
        store.preflight_message_slots(self.handle, self.messages.len(), retained)?;
        store.plan_revision_updates(self.revision_owners.iter().copied())?;
        Ok(())
    }

    fn admit<'a>(
        self,
        store: &'a mut WorkspaceStore,
    ) -> Result<AdmittedAdvance<'a>, WorkspaceError> {
        self.reads.validate(store)?;
        store.preflight_commits(1)?;
        let terminal = matches!(
            self.next_state.phase(),
            WorkspacePhase::Complete | WorkspacePhase::Failed | WorkspacePhase::Cancelled
        );
        let terminal_message_reservation = if terminal {
            0
        } else {
            store.record(self.handle)?.terminal_message_reservation
        };
        let revisions = store.plan_revision_updates(self.revision_owners)?;
        let slots = store.admit_message_slots(
            self.handle,
            self.messages.len(),
            terminal_message_reservation,
        )?;
        Ok(AdmittedAdvance {
            slots,
            handle: self.handle,
            next_state: self.next_state,
            terminal_message_reservation,
            revisions,
            messages: self.messages,
        })
    }
}

impl AdmittedAdvance<'_> {
    fn apply(self) -> AppliedWorkspaceOperation {
        let store = self.slots.publish(self.messages.into_iter());
        let record = store.records[self.handle.slot as usize]
            .as_mut()
            .expect("admitted workspace transition retains its workspace");
        record.state = self.next_state;
        if record.state.phase() == WorkspacePhase::Failed {
            record.status = jai_comptime_protocol::CompilerWorkspaceStatus::Failed;
        }
        record.terminal_message_reservation = self.terminal_message_reservation;
        let revisions = self.revisions.apply(store);
        store.commit();
        store.record_phase_milestone(self.handle);
        AppliedWorkspaceOperation {
            reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
            receipt: OperationCommitReceiptKind::Applied(revisions),
        }
    }
}

impl PreparedFailure {
    fn publish(self, store: &mut WorkspaceStore) -> Result<(), WorkspaceError> {
        self.reads.validate(store)?;
        store.preflight_commits(1)?;
        let revisions = store.plan_revision_updates(self.revision_owners)?;
        let slots = store.admit_message_slots(self.handle, self.messages.len(), 0)?;
        AdmittedFailure {
            slots,
            handle: self.handle,
            next_state: self.next_state,
            messages: self.messages,
            revisions,
        }
        .apply();
        Ok(())
    }
}

impl AdmittedFailure<'_> {
    fn apply(self) {
        let store = self.slots.publish(self.messages.into_iter());
        let record = store.records[self.handle.slot as usize]
            .as_mut()
            .expect("admitted failure retains its workspace");
        record.state = self.next_state;
        record.status = jai_comptime_protocol::CompilerWorkspaceStatus::Failed;
        record.terminal_message_reservation = 0;
        self.revisions.apply(store);
        store.commit();
        store.record_phase_milestone(self.handle);
    }
}

impl WorkspaceStore {
    pub fn frozen_target(
        &self,
        handle: WorkspaceHandle,
    ) -> Result<Option<jai_semantic_model::FrozenTarget>, WorkspaceError> {
        Ok(self.record(handle)?.state.target().cloned())
    }

    pub fn configured_target(
        &self,
        handle: WorkspaceHandle,
    ) -> Result<jai_semantic_model::FrozenTarget, WorkspaceError> {
        let record = self.record(handle)?;
        Ok(record.options.target().clone())
    }

    /// Return the immutable target after the workspace has crossed its target
    /// boundary. The owner, rather than native callers, decides whether that
    /// boundary has been crossed.
    pub fn require_frozen_target(
        &self,
        handle: WorkspaceHandle,
    ) -> Result<jai_semantic_model::FrozenTarget, WorkspaceError> {
        let record = self.record(handle)?;
        record
            .state
            .target()
            .cloned()
            .ok_or_else(|| WorkspaceError::InvalidPhase {
                phase: record.state.phase(),
                requested: WorkspacePhase::TargetCodeReady,
            })
    }

    pub fn freeze_target(
        &mut self,
        handle: WorkspaceHandle,
    ) -> Result<jai_semantic_model::FrozenTarget, WorkspaceError> {
        let target = self.record(handle)?.options.target().clone();
        let state = self.record(handle)?.state.clone();
        if state.target().is_some() {
            return Err(WorkspaceError::InvalidPhase {
                phase: state.phase(),
                requested: WorkspacePhase::TargetCodeReady,
            });
        }
        let phase = state.phase();
        if !matches!(
            phase,
            WorkspacePhase::Created
                | WorkspacePhase::SourcesOpen
                | WorkspacePhase::Parsing
                | WorkspacePhase::Resolving
                | WorkspacePhase::Typechecking
        ) {
            return Err(WorkspaceError::InvalidPhase {
                phase,
                requested: WorkspacePhase::TargetCodeReady,
            });
        }
        let mut owners = vec![WorkspaceRevisionOwner::Lifecycle(handle)];
        if state.accepts_options_update() {
            owners.push(WorkspaceRevisionOwner::OptionsAdmission(handle));
        }
        if state.accepts_source_admission() {
            owners.push(WorkspaceRevisionOwner::SourceAdmission(handle));
        }
        if state.accepts_data_mutation() {
            owners.push(WorkspaceRevisionOwner::DataAdmission(handle));
        }
        let revisions = self.plan_revision_updates(owners)?;
        self.preflight_commits(1)?;
        self.record_mut(handle)?.state = WorkspaceState::pre_phase(phase, Some(target.clone()));
        revisions.apply(self);
        self.commit();
        Ok(target)
    }

    /// Open source intake once. Repeated callers observe the already-open
    /// workspace; later phases remain an error rather than being rewound.
    pub fn open_sources(&mut self, handle: WorkspaceHandle) -> Result<(), WorkspaceError> {
        match self.phase(handle)? {
            WorkspacePhase::Created => self.advance(handle, WorkspacePhase::SourcesOpen),
            WorkspacePhase::SourcesOpen => Ok(()),
            phase => Err(WorkspaceError::InvalidPhase {
                phase,
                requested: WorkspacePhase::SourcesOpen,
            }),
        }
    }

    /// Publish target-code readiness and freeze the target at that boundary.
    /// Source discovery and semantic providers must finish before calling this.
    pub fn ready_target(&mut self, handle: WorkspaceHandle) -> Result<(), WorkspaceError> {
        let phase = self.phase(handle)?;
        if phase == WorkspacePhase::TargetCodeReady {
            return Ok(());
        }
        if !matches!(
            phase,
            WorkspacePhase::Created
                | WorkspacePhase::SourcesOpen
                | WorkspacePhase::Parsing
                | WorkspacePhase::Resolving
                | WorkspacePhase::Typechecking
        ) {
            return Err(WorkspaceError::InvalidPhase {
                phase,
                requested: WorkspacePhase::TargetCodeReady,
            });
        }
        if phase == WorkspacePhase::Created {
            self.open_sources(handle)?;
        }
        for next in [
            WorkspacePhase::Parsing,
            WorkspacePhase::Resolving,
            WorkspacePhase::Typechecking,
            WorkspacePhase::TargetCodeReady,
        ] {
            if next > phase {
                self.advance(handle, next)?;
            }
        }
        Ok(())
    }

    /// Complete a workspace that has no native link artifact.
    pub fn complete_without_link(&mut self, handle: WorkspaceHandle) -> Result<(), WorkspaceError> {
        if matches!(
            self.phase(handle)?,
            WorkspacePhase::Complete | WorkspacePhase::Failed | WorkspacePhase::Cancelled
        ) {
            return Ok(());
        }
        self.ready_target(handle)?;
        self.advance(handle, WorkspacePhase::Complete)
    }

    pub fn begin_linking(&mut self, handle: WorkspaceHandle) -> Result<(), WorkspaceError> {
        self.advance(handle, WorkspacePhase::Linking)
    }

    pub fn prepare_output_completion(
        &mut self,
        handle: WorkspaceHandle,
        output: PublishedOutput,
    ) -> Result<PreparedAdvance, WorkspaceError> {
        if output.kind == crate::OutputType::NO_OUTPUT {
            return Err(WorkspaceError::InvalidOptions(
                "NO_OUTPUT completes without a published primary".into(),
            ));
        }
        if self
            .options(handle)?
            .commonly_propagated
            .use_custom_link_command
            && !matches!(
                self.custom_link_state(handle)?,
                CustomLinkState::Completed { exit_code: 0 }
            )
        {
            return Err(WorkspaceError::InvalidPhase {
                phase: self.phase(handle)?,
                requested: WorkspacePhase::Complete,
            });
        }
        let prepared =
            self.prepare_advance_impl(handle, WorkspacePhase::Complete, None, Some(output))?;
        if !matches!(prepared.next_state, WorkspaceState::Complete { .. }) {
            return Err(WorkspaceError::InvalidPhase {
                phase: prepared.next_state.phase(),
                requested: WorkspacePhase::Complete,
            });
        }
        prepared.preflight_for_external_effect(self)?;
        Ok(prepared)
    }

    /// Atomically publish the original failure diagnostic and terminal state.
    /// All capacity is reserved before the workspace or its visible messages
    /// change, so a publication failure leaves the original error available to
    /// the caller and the workspace untouched.
    pub fn publish_failure(
        &mut self,
        handle: WorkspaceHandle,
        message: impl Into<String>,
    ) -> Result<(), WorkspaceError> {
        self.publish_failure_at(handle, message, None)
    }

    /// Publish the original diagnostic location with the terminal ERROR, when known.
    pub fn publish_failure_at(
        &mut self,
        handle: WorkspaceHandle,
        message: impl Into<String>,
        location: Option<crate::WorkspaceMessageLocation>,
    ) -> Result<(), WorkspaceError> {
        if let Some(prepared) =
            self.prepare_failure_impl(handle, message.into(), false, None, location)?
        {
            prepared.publish(self)?;
        }
        Ok(())
    }

    /// Publish a custom-link failure while retaining the link outcome in the
    /// terminal workspace state. This prevents a failed linker from looking
    /// like a still-pending handshake to a later completion attempt.
    pub fn publish_custom_link_failure(
        &mut self,
        handle: WorkspaceHandle,
        exit_code: i32,
        message: impl Into<String>,
    ) -> Result<(), WorkspaceError> {
        if let Some(prepared) =
            self.prepare_failure_impl(handle, message.into(), false, Some(exit_code), None)?
        {
            prepared.publish(self)?;
        }
        Ok(())
    }

    fn prepare_failure_impl(
        &self,
        handle: WorkspaceHandle,
        message: String,
        fail_after_messages: bool,
        custom_link_exit_code: Option<i32>,
        location: Option<crate::WorkspaceMessageLocation>,
    ) -> Result<Option<PreparedFailure>, WorkspaceError> {
        let state = self.record(handle)?.state.clone();
        let phase = state.phase();
        if matches!(
            phase,
            WorkspacePhase::Complete | WorkspacePhase::Failed | WorkspacePhase::Cancelled
        ) {
            return Ok(None);
        }
        self.preflight_commits(1)?;
        let options = self.options(handle)?;
        let options_admission = state.accepts_options_update();
        let source_admission = state.accepts_source_admission();
        let data_admission = state.accepts_data_mutation();
        let mut messages = Vec::new();
        messages
            .try_reserve_exact(3)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        messages.push(WorkspaceMessageDraft::ordinary(
            WorkspaceMessageKind::Error,
            message.clone(),
            WorkspaceMessagePayload::Error {
                diagnostic: message.clone(),
                location,
            },
        ));
        messages.push(WorkspaceMessageDraft::ordinary(
            WorkspaceMessageKind::Phase,
            public_compilation_phase(WorkspacePhase::Failed)
                .name()
                .into(),
            WorkspaceMessagePayload::Phase {
                phase: WorkspacePhase::Failed,
                num_items_waiting_to_typecheck: 0,
                executable_name: options.output_executable_name.clone(),
                executable_write_failed: true,
                linker_exit_code: None,
                link: None,
            },
        ));
        messages.push(WorkspaceMessageDraft::ordinary(
            WorkspaceMessageKind::Complete,
            "workspace complete".into(),
            WorkspaceMessagePayload::Complete {
                error_code: CompilerCompletionError::CompilationFailed,
                final_status: WorkspacePhase::Failed,
                executable_name: Vec::new(),
            },
        ));
        if fail_after_messages {
            return Err(WorkspaceError::Allocation(
                "injected failure publication failure".into(),
            ));
        }
        let next_state = match custom_link_exit_code {
            Some(exit_code) => state.failure_with_custom_link(message, Some(exit_code)),
            None => state.failure(message),
        };
        let mut owners = vec![
            WorkspaceRevisionOwner::Lifecycle(handle),
            WorkspaceRevisionOwner::Messages(handle),
            WorkspaceRevisionOwner::Status(handle),
        ];
        if options_admission {
            owners.push(WorkspaceRevisionOwner::OptionsAdmission(handle));
        }
        if source_admission {
            owners.push(WorkspaceRevisionOwner::SourceAdmission(handle));
        }
        if data_admission {
            owners.push(WorkspaceRevisionOwner::DataAdmission(handle));
        }
        for owner in &owners {
            self.next_revision(*owner)?;
        }
        Ok(Some(PreparedFailure {
            handle,
            reads: self.capture_read_set([
                WorkspaceRevisionOwner::Lifecycle(handle),
                WorkspaceRevisionOwner::Options(handle),
            ])?,
            next_state,
            messages,
            revision_owners: owners,
        }))
    }

    #[cfg(test)]
    fn prepare_failure_with_injected_failure(
        &self,
        handle: WorkspaceHandle,
        message: impl Into<String>,
    ) -> Result<Option<PreparedFailure>, WorkspaceError> {
        self.prepare_failure_impl(handle, message.into(), true, None, None)
    }

    pub fn advance(
        &mut self,
        handle: WorkspaceHandle,
        requested: WorkspacePhase,
    ) -> Result<(), WorkspaceError> {
        let prepared = self.prepare_advance(handle, requested)?;
        prepared.apply(self)
    }

    pub fn prepare_advance(
        &self,
        handle: WorkspaceHandle,
        requested: WorkspacePhase,
    ) -> Result<PreparedAdvance, WorkspaceError> {
        self.prepare_advance_impl(handle, requested, None, None)
    }

    fn prepare_advance_impl(
        &self,
        handle: WorkspaceHandle,
        requested: WorkspacePhase,
        failed_linker_exit_code: Option<i32>,
        output: Option<PublishedOutput>,
    ) -> Result<PreparedAdvance, WorkspaceError> {
        let state = self.record(handle)?.state.clone();
        let current = state.phase();
        let options_admission = state.accepts_options_update();
        let source_admission = state.accepts_source_admission();
        let data_admission = state.accepts_data_mutation();
        if !valid_workspace_transition(current, requested) {
            return Err(WorkspaceError::InvalidPhase {
                phase: current,
                requested,
            });
        }
        let final_phase = if requested == WorkspacePhase::Complete
            && self.compiler_status(handle)?
                == jai_comptime_protocol::CompilerWorkspaceStatus::Failed
        {
            WorkspacePhase::Failed
        } else {
            requested
        };
        let next_state = self.next_state_for_phase(handle, state, final_phase, output)?;
        let public_phase = public_compilation_phase(final_phase).name();
        let options = self.options(handle)?;
        let (executable_write_failed, linker_exit_code) = (
            final_phase == WorkspacePhase::Failed,
            failed_linker_exit_code,
        );
        let terminal = matches!(
            final_phase,
            WorkspacePhase::Complete | WorkspacePhase::Failed | WorkspacePhase::Cancelled
        );
        let count = 1 + usize::from(terminal);
        let mut messages = Vec::new();
        messages
            .try_reserve_exact(count)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        messages.push(WorkspaceMessageDraft::ordinary(
            WorkspaceMessageKind::Phase,
            public_phase.to_owned(),
            WorkspaceMessagePayload::Phase {
                phase: final_phase,
                num_items_waiting_to_typecheck: 0,
                executable_name: options.output_executable_name.clone(),
                executable_write_failed,
                linker_exit_code,
                link: None,
            },
        ));
        if terminal {
            let error_code = if final_phase == WorkspacePhase::Complete {
                CompilerCompletionError::None
            } else {
                CompilerCompletionError::CompilationFailed
            };
            messages.push(WorkspaceMessageDraft::ordinary(
                WorkspaceMessageKind::Complete,
                "workspace complete".into(),
                WorkspaceMessagePayload::Complete {
                    error_code,
                    final_status: final_phase,
                    // COMPLETE names only the successfully published basename.
                    executable_name: match &next_state {
                        WorkspaceState::Complete { completion } => completion.executable_name(),
                        _ => Vec::new(),
                    },
                },
            ));
        }
        let message_count =
            u64::try_from(messages.len()).map_err(|_| WorkspaceError::SequenceExhausted)?;
        self.next_message_sequence
            .checked_add(message_count)
            .ok_or(WorkspaceError::SequenceExhausted)?;
        self.preflight_commits(1)?;
        let mut owners = vec![
            WorkspaceRevisionOwner::Lifecycle(handle),
            WorkspaceRevisionOwner::Messages(handle),
        ];
        if final_phase == WorkspacePhase::Failed {
            owners.push(WorkspaceRevisionOwner::Status(handle));
        }
        if source_admission && !next_state.accepts_source_admission() {
            owners.push(WorkspaceRevisionOwner::SourceAdmission(handle));
        }
        if options_admission && !next_state.accepts_options_update() {
            owners.push(WorkspaceRevisionOwner::OptionsAdmission(handle));
        }
        if data_admission && !next_state.accepts_data_mutation() {
            owners.push(WorkspaceRevisionOwner::DataAdmission(handle));
        }
        for owner in &owners {
            self.next_revision(*owner)?;
        }
        let mut read_owners = vec![
            WorkspaceRevisionOwner::Lifecycle(handle),
            WorkspaceRevisionOwner::Options(handle),
        ];
        if requested == WorkspacePhase::Complete {
            read_owners.push(WorkspaceRevisionOwner::Status(handle));
        }
        Ok(PreparedAdvance {
            handle,
            reads: self.capture_read_set(read_owners)?,
            next_state,
            messages,
            revision_owners: owners,
        })
    }

    fn next_state_for_phase(
        &self,
        handle: WorkspaceHandle,
        state: WorkspaceState,
        requested: WorkspacePhase,
        output: Option<PublishedOutput>,
    ) -> Result<WorkspaceState, WorkspaceError> {
        let current = state.phase();
        let target = || Ok::<_, WorkspaceError>(self.record(handle)?.options.target().clone());
        match requested {
            WorkspacePhase::Failed => Ok(state.failure("workspace failed".into())),
            WorkspacePhase::Cancelled => Ok(WorkspaceState::Cancelled {
                target: state.target().cloned(),
                manifest: state.link_plan().cloned(),
                custom_link: state.custom_link_state(),
            }),
            WorkspacePhase::TargetCodeReady => {
                Ok(WorkspaceState::TargetCodeReady { target: target()? })
            },
            WorkspacePhase::Linking => {
                let custom_link = state.custom_link_state();
                if self
                    .options(handle)?
                    .commonly_propagated
                    .use_custom_link_command
                    && !matches!(custom_link, CustomLinkState::Completed { exit_code: 0 })
                {
                    return Err(WorkspaceError::InvalidPhase {
                        phase: current,
                        requested,
                    });
                }
                Ok(WorkspaceState::Linking {
                    target: target()?,
                    manifest: state.link_plan().cloned(),
                    custom_link,
                })
            },
            WorkspacePhase::Complete => Ok(WorkspaceState::Complete {
                completion: Arc::new(WorkspaceCompletion {
                    target: state.target().cloned(),
                    manifest: state.link_plan().cloned(),
                    custom_link: state.custom_link_state(),
                    output,
                }),
            }),
            // Only publishing a link plan enters LinkPlanReady.
            WorkspacePhase::LinkPlanReady => Err(WorkspaceError::InvalidPhase {
                phase: current,
                requested,
            }),
            WorkspacePhase::Created
            | WorkspacePhase::SourcesOpen
            | WorkspacePhase::Parsing
            | WorkspacePhase::Resolving
            | WorkspacePhase::Typechecking => Ok(WorkspaceState::pre_phase(
                requested,
                state.target().cloned(),
            )),
        }
    }
}

fn valid_workspace_transition(current: WorkspacePhase, requested: WorkspacePhase) -> bool {
    matches!(
        (current, requested),
        (
            WorkspacePhase::Created,
            WorkspacePhase::SourcesOpen | WorkspacePhase::Cancelled | WorkspacePhase::Failed
        ) | (
            WorkspacePhase::SourcesOpen,
            WorkspacePhase::Parsing | WorkspacePhase::Cancelled | WorkspacePhase::Failed
        ) | (
            WorkspacePhase::Parsing,
            WorkspacePhase::Resolving | WorkspacePhase::Cancelled | WorkspacePhase::Failed
        ) | (
            WorkspacePhase::Resolving,
            WorkspacePhase::Typechecking | WorkspacePhase::Cancelled | WorkspacePhase::Failed
        ) | (
            WorkspacePhase::Typechecking,
            WorkspacePhase::TargetCodeReady | WorkspacePhase::Cancelled | WorkspacePhase::Failed
        ) | (
            WorkspacePhase::TargetCodeReady,
            WorkspacePhase::Complete | WorkspacePhase::Cancelled | WorkspacePhase::Failed
        ) | (
            WorkspacePhase::LinkPlanReady,
            WorkspacePhase::Linking | WorkspacePhase::Cancelled | WorkspacePhase::Failed
        ) | (
            WorkspacePhase::Linking,
            WorkspacePhase::Complete | WorkspacePhase::Cancelled | WorkspacePhase::Failed
        )
    )
}

#[cfg(test)]
mod tests;
