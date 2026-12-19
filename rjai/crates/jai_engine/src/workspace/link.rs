//! Link planning: the link-plan manifest, its atomic publication, and the
//! custom-link-command handshake.

use crate::workspace::messages::{AdmittedMessageSlots, WorkspaceMessageDraft};
use crate::workspace::operation::{
    AppliedWorkspaceOperation, CompilerOperationReply, OperationCommitReceiptKind,
};
use crate::workspace::publication::{
    WorkspaceReadSet, WorkspaceRevisionOwner, WorkspaceRevisionPlan,
};
use crate::{
    CompilerDataSegmentCharacteristics, CompilerIntrinsicResponse, WorkspaceError, WorkspaceHandle,
    WorkspaceMessageKind, WorkspaceMessagePayload, WorkspacePhase, WorkspaceState, WorkspaceStore,
    public_compilation_phase,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CustomLinkState {
    NotRequested,
    Pending,
    Completed {
        exit_code: i32,
    },
    Failed {
        exit_code: Option<i32>,
        message: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GlobalDataLinkInput {
    pub symbol: String,
    pub byte_count: u64,
    pub flags: crate::CompilerDataSegmentIndex,
    pub segment: Option<(String, CompilerDataSegmentCharacteristics)>,
}

/// Deterministic link inputs that are known at the workspace boundary. Object
/// paths are deliberately not fabricated here: the backend publishes those
/// through its own link-plan integration once code generation has materialized
/// them. The message still gives a custom linker the complete source/data,
/// target, runtime, and option context owned by this workspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkPlanManifest {
    pub target: String,
    pub output_type: String,
    pub output_path: Vec<u8>,
    pub executable_name: Vec<u8>,
    pub entry_symbol: String,
    pub dynamic_linker: Option<Vec<u8>>,
    pub compiler_objects: Vec<Vec<u8>>,
    pub runtime_objects: Vec<Vec<u8>>,
    pub search_paths: Vec<Vec<u8>>,
    pub archive_inputs: Vec<Vec<u8>>,
    pub libraries: Vec<String>,
    pub source_inputs: Vec<Vec<u8>>,
    pub data_segments: Vec<(String, CompilerDataSegmentCharacteristics)>,
    pub global_data: Vec<GlobalDataLinkInput>,
    pub additional_linker_arguments: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkPlanPublication {
    pub output_path: Vec<u8>,
    pub compiler_objects: Vec<Vec<u8>>,
    pub runtime_objects: Vec<Vec<u8>>,
    pub search_paths: Vec<Vec<u8>>,
    pub archive_inputs: Vec<Vec<u8>>,
    pub libraries: Vec<String>,
    pub entry_symbol: String,
    pub dynamic_linker: Option<Vec<u8>>,
}

#[derive(Debug)]
pub struct PreparedLinkPlan {
    handle: WorkspaceHandle,
    reads: WorkspaceReadSet,
    manifest: LinkPlanManifest,
    next_state: WorkspaceState,
    messages: Vec<WorkspaceMessageDraft>,
    revision_owners: Vec<WorkspaceRevisionOwner>,
}

pub(super) struct AdmittedLinkPlan<'a> {
    slots: AdmittedMessageSlots<'a>,
    handle: WorkspaceHandle,
    manifest: LinkPlanManifest,
    next_state: WorkspaceState,
    messages: Vec<WorkspaceMessageDraft>,
    revisions: WorkspaceRevisionPlan,
}

#[derive(Debug)]
pub(super) struct PreparedCustomLinkCompletion {
    workspace: WorkspaceHandle,
    exit_code: i32,
    reads: Option<WorkspaceReadSet>,
}

struct AdmittedCustomLinkCompletion<'a> {
    store: &'a mut WorkspaceStore,
    workspace: WorkspaceHandle,
    next_state: WorkspaceState,
    revisions: WorkspaceRevisionPlan,
}

impl PreparedLinkPlan {
    pub fn publish(self, store: &mut WorkspaceStore) -> Result<LinkPlanManifest, WorkspaceError> {
        Ok(self.admit(store)?.apply())
    }

    fn admit<'a>(
        self,
        store: &'a mut WorkspaceStore,
    ) -> Result<AdmittedLinkPlan<'a>, WorkspaceError> {
        self.reads.validate(store)?;
        let phase = store.phase(self.handle)?;
        if phase != WorkspacePhase::TargetCodeReady {
            return Err(WorkspaceError::InvalidPhase {
                phase,
                requested: WorkspacePhase::LinkPlanReady,
            });
        }
        store.preflight_commits(1)?;
        let revisions = store.plan_revision_updates(self.revision_owners)?;
        let slots = store.admit_message_slots(self.handle, self.messages.len(), 2)?;
        Ok(AdmittedLinkPlan {
            slots,
            handle: self.handle,
            manifest: self.manifest,
            next_state: self.next_state,
            messages: self.messages,
            revisions,
        })
    }
}

impl AdmittedLinkPlan<'_> {
    fn apply(self) -> LinkPlanManifest {
        let store = self.slots.publish(self.messages.into_iter());
        let record = store.records[self.handle.slot as usize]
            .as_mut()
            .expect("link-plan admission retains its workspace");
        record.state = self.next_state;
        record.terminal_message_reservation = 2;
        self.revisions.apply(store);
        store.commit();
        store.record_phase_milestone(self.handle);
        self.manifest
    }
}

impl WorkspaceStore {
    /// Prepare an immutable backend link plan and readiness messages for atomic
    /// publication. A new search directory invalidates the prepared plan; the
    /// backend must rebuild its search paths rather than having us append to them.
    /// Input order and duplicates are linker semantics and are preserved.
    pub fn prepare_link_plan(
        &mut self,
        handle: WorkspaceHandle,
        publication: LinkPlanPublication,
    ) -> Result<PreparedLinkPlan, WorkspaceError> {
        self.prepare_link_plan_impl(handle, publication, false)
    }

    fn prepare_link_plan_impl(
        &mut self,
        handle: WorkspaceHandle,
        publication: LinkPlanPublication,
        fail_after_messages: bool,
    ) -> Result<PreparedLinkPlan, WorkspaceError> {
        let phase = self.phase(handle)?;
        if !matches!(phase, WorkspacePhase::TargetCodeReady) {
            return Err(WorkspaceError::InvalidPhase {
                phase,
                requested: WorkspacePhase::LinkPlanReady,
            });
        }
        self.preflight_commits(1)?;
        if publication
            .compiler_objects
            .iter()
            .chain(&publication.runtime_objects)
            .chain(&publication.search_paths)
            .chain(&publication.archive_inputs)
            .any(Vec::is_empty)
            || publication
                .libraries
                .iter()
                .any(|library| library.trim().is_empty())
            || publication
                .dynamic_linker
                .as_ref()
                .is_some_and(Vec::is_empty)
        {
            return Err(WorkspaceError::EmptyName);
        }
        let reads = self.capture_read_set([
            WorkspaceRevisionOwner::Lifecycle(handle),
            WorkspaceRevisionOwner::Options(handle),
            WorkspaceRevisionOwner::Sources(handle),
            WorkspaceRevisionOwner::Segments(handle),
            WorkspaceRevisionOwner::GlobalData(handle),
            WorkspaceRevisionOwner::LinkSearchPaths(handle),
        ])?;
        let record = self.record(handle)?;
        let target = record.state.target().ok_or(WorkspaceError::InvalidPhase {
            phase,
            requested: WorkspacePhase::TargetCodeReady,
        })?;
        let options = &record.options;
        let manifest = LinkPlanManifest {
            target: target.canonical_name(),
            output_type: options.output_type.as_str().to_owned(),
            output_path: publication.output_path.clone(),
            executable_name: options.output_executable_name.clone(),
            entry_symbol: publication.entry_symbol.clone(),
            dynamic_linker: publication.dynamic_linker.clone(),
            compiler_objects: publication.compiler_objects.clone(),
            runtime_objects: publication.runtime_objects.clone(),
            search_paths: publication.search_paths.clone(),
            archive_inputs: publication.archive_inputs.clone(),
            libraries: publication.libraries.clone(),
            source_inputs: record
                .sources
                .iter()
                .map(|source| source.name.clone())
                .collect(),
            data_segments: record
                .segments
                .iter()
                .map(|segment| (segment.name.clone(), segment.flags))
                .collect(),
            global_data: record
                .global_data
                .iter()
                .enumerate()
                .map(|(slot, data)| {
                    Ok(GlobalDataLinkInput {
                        symbol: self.global_data_symbol(crate::GlobalDataHandle {
                            workspace: handle,
                            slot: u32::try_from(slot)
                                .map_err(|_| WorkspaceError::SequenceExhausted)?,
                        })?,
                        byte_count: data.backing.byte_count(),
                        flags: data.flags,
                        segment: data.segment.map(|handle| {
                            let segment = &record.segments[handle.slot as usize];
                            (segment.name.clone(), segment.flags)
                        }),
                    })
                })
                .collect::<Result<_, WorkspaceError>>()?,
            additional_linker_arguments: options.additional_linker_arguments.clone(),
        };
        let custom = options.commonly_propagated.use_custom_link_command;
        let next_state = if custom {
            WorkspaceState::CustomLinkPending {
                target: target.clone(),
                manifest: manifest.clone(),
            }
        } else {
            WorkspaceState::LinkPlanReady {
                target: target.clone(),
                manifest: manifest.clone(),
            }
        };
        let mut messages = Vec::new();
        if custom {
            messages
                .try_reserve_exact(1)
                .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
            messages.push(WorkspaceMessageDraft::ordinary(
                WorkspaceMessageKind::Phase,
                public_compilation_phase(WorkspacePhase::LinkPlanReady)
                    .name()
                    .into(),
                WorkspaceMessagePayload::Phase {
                    phase: WorkspacePhase::LinkPlanReady,
                    num_items_waiting_to_typecheck: 0,
                    executable_name: options.output_executable_name.clone(),
                    executable_write_failed: false,
                    linker_exit_code: None,
                    link: Some(Box::new(manifest.clone())),
                },
            ));
        }
        if fail_after_messages {
            return Err(WorkspaceError::Allocation(
                "injected link-plan publication failure".into(),
            ));
        }
        let mut revision_owners = vec![WorkspaceRevisionOwner::Lifecycle(handle)];
        if !messages.is_empty() {
            revision_owners.push(WorkspaceRevisionOwner::Messages(handle));
        }
        for owner in &revision_owners {
            self.next_revision(*owner)?;
        }
        self.preflight_message_slots(handle, messages.len(), 2)?;
        Ok(PreparedLinkPlan {
            handle,
            reads,
            manifest,
            next_state,
            messages,
            revision_owners,
        })
    }

    #[cfg(test)]
    fn prepare_link_plan_with_injected_failure(
        &mut self,
        handle: WorkspaceHandle,
        publication: LinkPlanPublication,
    ) -> Result<PreparedLinkPlan, WorkspaceError> {
        self.prepare_link_plan_impl(handle, publication, true)
    }

    pub fn publish_link_plan(
        &mut self,
        handle: WorkspaceHandle,
        publication: LinkPlanPublication,
    ) -> Result<LinkPlanManifest, WorkspaceError> {
        self.prepare_link_plan(handle, publication)?.publish(self)
    }

    pub fn custom_link_command_is_complete(
        &mut self,
        handle: WorkspaceHandle,
        exit_code: i32,
    ) -> Result<(), WorkspaceError> {
        self.prepare_custom_link_completion(handle, exit_code)?
            .publish(self)?;
        Ok(())
    }

    pub(super) fn prepare_custom_link_completion(
        &self,
        workspace: WorkspaceHandle,
        exit_code: i32,
    ) -> Result<PreparedCustomLinkCompletion, WorkspaceError> {
        let state = self.state(workspace)?;
        let reads = if matches!(state, WorkspaceState::CustomLinkPending { .. }) {
            self.next_revision(WorkspaceRevisionOwner::Lifecycle(workspace))?;
            Some(self.capture_read_set([WorkspaceRevisionOwner::Lifecycle(workspace)])?)
        } else {
            None
        };
        Ok(PreparedCustomLinkCompletion {
            workspace,
            exit_code,
            reads,
        })
    }

    pub fn custom_link_state(
        &self,
        handle: WorkspaceHandle,
    ) -> Result<CustomLinkState, WorkspaceError> {
        Ok(self.record(handle)?.state.custom_link_state())
    }
}

impl PreparedCustomLinkCompletion {
    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        if let Some(reads) = &self.reads {
            reads.validate(store)?;
        }
        let state = store.state(self.workspace)?;
        match state {
            WorkspaceState::CustomLinkPending { target, manifest } => {
                store.preflight_commits(1)?;
                let revisions = store
                    .plan_revision_updates([WorkspaceRevisionOwner::Lifecycle(self.workspace)])?;
                Ok(AdmittedCustomLinkCompletion {
                    store,
                    workspace: self.workspace,
                    next_state: WorkspaceState::CustomLinkCompleted {
                        target,
                        manifest,
                        exit_code: self.exit_code,
                    },
                    revisions,
                }
                .apply())
            },
            WorkspaceState::CustomLinkCompleted {
                exit_code: accepted,
                ..
            } if accepted == self.exit_code => Ok(AppliedWorkspaceOperation {
                reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
                receipt: OperationCommitReceiptKind::NoChange,
            }),
            WorkspaceState::CustomLinkCompleted {
                exit_code: accepted,
                ..
            } => Err(WorkspaceError::ConflictingCustomLinkCompletion {
                accepted,
                received: self.exit_code,
            }),
            state => Err(WorkspaceError::InvalidPhase {
                phase: state.phase(),
                requested: WorkspacePhase::LinkPlanReady,
            }),
        }
    }
}

impl AdmittedCustomLinkCompletion<'_> {
    fn apply(self) -> AppliedWorkspaceOperation {
        let AdmittedCustomLinkCompletion {
            store,
            workspace,
            next_state,
            revisions,
        } = self;
        store.records[workspace.slot as usize]
            .as_mut()
            .expect("custom-link completion retains its workspace")
            .state = next_state;
        let revisions = revisions.apply(store);
        store.commit();
        AppliedWorkspaceOperation {
            reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
            receipt: OperationCommitReceiptKind::Applied(revisions),
        }
    }
}

#[cfg(test)]
mod tests;
