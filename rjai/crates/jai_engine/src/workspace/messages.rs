//! Workspace messages: kinds, payloads, and the store operations that publish them.

use std::sync::Arc;

use jai_base::ObservationId;
use jai_comptime_protocol::{CompilerCompletionError, CompilerReportMode};
use serde::{Deserialize, Serialize};

use crate::workspace::publication::WorkspaceRevisionOwner;
use crate::{
    LinkPlanManifest, ObservationReceipt, TypecheckedCodeEntry, TypecheckedProcedureHeader,
    WorkspaceError, WorkspaceHandle, WorkspacePhase, WorkspaceStore,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum WorkspaceMessageKind {
    Import,
    File,
    FailedImport,
    Typechecked,
    Phase,
    DebugDump,
    Error,
    Report(CompilerReportMode),
    Complete,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkspaceMessagePayload {
    Import {
        module_name: String,
        module_type: jai_comptime_protocol::CompilerModuleType,
        fully_pathed_filename: String,
        resolved_identity: String,
    },
    File {
        fully_pathed_filename: String,
        source_identity: String,
        enclosing_import: Option<Box<WorkspaceMessage>>,
        from_a_string: bool,
    },
    FailedImport {
        requested_name: String,
        diagnostic_code: String,
        location: Option<WorkspaceMessageLocation>,
    },
    Typechecked {
        declarations: Vec<TypecheckedCodeEntry>,
        all: Vec<u32>,
        procedure_headers: Vec<TypecheckedProcedureHeader>,
        code_tree: Option<Box<jai_codetree::CodeGraphImage>>,
        procedure_bodies: Vec<TypecheckedCodeEntry>,
        structs: Vec<TypecheckedCodeEntry>,
    },
    Phase {
        phase: WorkspacePhase,
        num_items_waiting_to_typecheck: u32,
        executable_name: Vec<u8>,
        executable_write_failed: bool,
        linker_exit_code: Option<i32>,
        /// What a custom link command links, on READY_FOR_CUSTOM_LINK_COMMAND.
        link: Option<Box<LinkPlanManifest>>,
    },
    DebugDump {
        dump_text: String,
        dump_kind: String,
    },
    Error {
        diagnostic: String,
        location: Option<WorkspaceMessageLocation>,
    },
    Report {
        location: Option<WorkspaceMessageLocation>,
    },
    Complete {
        error_code: CompilerCompletionError,
        final_status: WorkspacePhase,
        executable_name: Vec<u8>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceMessageLocation {
    pub fully_pathed_filename: Vec<u8>,
    pub line_number: i64,
    pub character_number: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceMessage {
    pub sequence: u64,
    pub workspace: WorkspaceHandle,
    source: Option<Arc<jai_base::WorkspaceSourceDestination>>,
    content: WorkspaceMessageContent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum WorkspaceMessageContent {
    Ordinary {
        kind: WorkspaceMessageKind,
        text: String,
        payload: WorkspaceMessagePayload,
    },
    CompilerReport {
        receipt: ObservationReceipt,
        id: ObservationId,
    },
}

#[derive(Debug)]
pub(super) struct WorkspaceMessageDraft {
    source: Option<Arc<jai_base::WorkspaceSourceDestination>>,
    content: WorkspaceMessageContent,
}

impl WorkspaceMessageDraft {
    pub(super) fn ordinary(
        kind: WorkspaceMessageKind,
        text: String,
        payload: WorkspaceMessagePayload,
    ) -> Self {
        Self {
            source: None,
            content: WorkspaceMessageContent::Ordinary {
                kind,
                text,
                payload,
            },
        }
    }

    pub(super) fn compiler_report(receipt: ObservationReceipt, id: ObservationId) -> Self {
        Self {
            source: None,
            content: WorkspaceMessageContent::CompilerReport { receipt, id },
        }
    }

    fn at_destination(mut self, destination: Option<jai_base::WorkspaceSourceDestination>) -> Self {
        self.source = destination.map(Arc::new);
        self
    }

    fn into_message(self, sequence: u64, workspace: WorkspaceHandle) -> WorkspaceMessage {
        WorkspaceMessage {
            sequence,
            workspace,
            source: self.source,
            content: self.content,
        }
    }
}

pub(super) struct AdmittedMessageSlots<'a> {
    store: &'a mut WorkspaceStore,
    workspace: WorkspaceHandle,
    first_sequence: u64,
    next_sequence: u64,
    count: usize,
}

#[derive(Clone, Copy)]
struct MessageSlotRange {
    first_sequence: u64,
    next_sequence: u64,
    count: usize,
}

impl WorkspaceMessage {
    pub(super) fn ordinary(
        sequence: u64,
        workspace: WorkspaceHandle,
        kind: WorkspaceMessageKind,
        text: String,
        payload: WorkspaceMessagePayload,
    ) -> Self {
        Self {
            sequence,
            workspace,
            source: None,
            content: WorkspaceMessageContent::Ordinary {
                kind,
                text,
                payload,
            },
        }
    }

    pub fn report_observation(&self) -> Option<crate::ObservedReport> {
        match &self.content {
            WorkspaceMessageContent::CompilerReport { receipt, id } => receipt.report(id),
            WorkspaceMessageContent::Ordinary { .. } => None,
        }
    }

    pub fn kind(&self) -> WorkspaceMessageKind {
        match &self.content {
            WorkspaceMessageContent::Ordinary { kind, .. } => *kind,
            WorkspaceMessageContent::CompilerReport { .. } => WorkspaceMessageKind::Report(
                self.report_observation()
                    .expect("compiler report message retains its observation")
                    .mode,
            ),
        }
    }

    pub fn text(&self) -> String {
        match &self.content {
            WorkspaceMessageContent::Ordinary { text, .. } => text.clone(),
            WorkspaceMessageContent::CompilerReport { .. } => self
                .report_observation()
                .expect("compiler report message retains its observation")
                .diagnostic()
                .message
                .clone(),
        }
    }

    pub fn payload(&self) -> WorkspaceMessagePayload {
        match &self.content {
            WorkspaceMessageContent::Ordinary { payload, .. } => payload.clone(),
            WorkspaceMessageContent::CompilerReport { .. } => {
                let report = self
                    .report_observation()
                    .expect("compiler report message retains its observation");
                WorkspaceMessagePayload::Report {
                    location: report.location,
                }
            },
        }
    }

    pub(super) fn payload_mut(&mut self) -> Option<&mut WorkspaceMessagePayload> {
        match &mut self.content {
            WorkspaceMessageContent::Ordinary { payload, .. } => Some(payload),
            WorkspaceMessageContent::CompilerReport { .. } => None,
        }
    }

    pub(super) fn source_destination(
        &self,
    ) -> Result<jai_base::WorkspaceSourceDestination, WorkspaceError> {
        self.source.as_deref().copied().ok_or_else(|| {
            WorkspaceError::InvalidMessage(
                if self.kind() == WorkspaceMessageKind::File {
                    "the FILE source has not acquired its semantic attachment"
                } else {
                    "the compiler message does not identify a source destination"
                }
                .into(),
            )
        })
    }
}

impl<'a> AdmittedMessageSlots<'a> {
    pub(super) fn first_sequence(&self) -> Option<u64> {
        (self.count != 0).then_some(self.first_sequence)
    }

    pub(super) fn store_mut(&mut self) -> &mut WorkspaceStore {
        self.store
    }

    pub(super) fn publish(
        self,
        drafts: impl ExactSizeIterator<Item = WorkspaceMessageDraft>,
    ) -> &'a mut WorkspaceStore {
        debug_assert_eq!(drafts.len(), self.count);
        let Self {
            store,
            workspace,
            first_sequence,
            next_sequence,
            count,
        } = self;
        let record = store.records[workspace.slot as usize]
            .as_mut()
            .expect("message reservation keeps its workspace live");
        for (offset, draft) in drafts.enumerate() {
            debug_assert!(offset < count);
            let sequence = first_sequence
                .checked_add(
                    u64::try_from(offset).expect("admitted message count fits the sequence type"),
                )
                .expect("reserved message sequence range remains valid");
            record
                .messages
                .push(draft.into_message(sequence, workspace));
        }
        store.next_message_sequence = next_sequence;
        store
    }
}

impl WorkspaceStore {
    pub(super) fn enclosing_import_for_destination(
        &self,
        handle: WorkspaceHandle,
        destination: jai_base::WorkspaceSourceDestination,
    ) -> Result<Option<Box<WorkspaceMessage>>, WorkspaceError> {
        let module = match destination {
            jai_base::WorkspaceSourceDestination::Program => return Ok(None),
            jai_base::WorkspaceSourceDestination::Module(module)
            | jai_base::WorkspaceSourceDestination::File { module, .. } => module,
        };
        Ok(self
            .record(handle)?
            .messages
            .iter()
            .find(|message| {
                message.kind() == WorkspaceMessageKind::Import
                    && message.source.as_deref()
                        == Some(&jai_base::WorkspaceSourceDestination::Module(module))
            })
            .cloned()
            .map(Box::new))
    }

    pub fn report_debug_dump(
        &mut self,
        handle: WorkspaceHandle,
        dump_kind: impl Into<String>,
        dump_text: impl Into<String>,
    ) -> Result<(), WorkspaceError> {
        self.validate_live(handle)?;
        let kind = dump_kind.into();
        let text = dump_text.into();
        self.push_message(
            handle,
            WorkspaceMessageKind::DebugDump,
            text.clone(),
            WorkspaceMessagePayload::DebugDump {
                dump_text: text,
                dump_kind: kind,
            },
        )
    }

    pub fn report(
        &mut self,
        handle: WorkspaceHandle,
        text: impl Into<String>,
    ) -> Result<(), WorkspaceError> {
        self.prepare_compiler_report(handle, text.into(), None, None, CompilerReportMode::Error)?
            .publish(self)?;
        Ok(())
    }

    /// Publish a FILE message for a source the workspace has loaded. Callers
    /// that own discovery (add_build_file, import closure) supply the path
    /// metaprograms cast as `Message_File.fully_pathed_filename`.
    pub fn report_file(
        &mut self,
        handle: WorkspaceHandle,
        fully_pathed_filename: impl Into<String>,
        source_identity: impl Into<String>,
    ) -> Result<(), WorkspaceError> {
        self.report_file_with_import(
            handle,
            fully_pathed_filename,
            source_identity,
            None,
            false,
            None,
        )
    }

    pub fn report_file_with_import(
        &mut self,
        handle: WorkspaceHandle,
        fully_pathed_filename: impl Into<String>,
        source_identity: impl Into<String>,
        enclosing_import: Option<u64>,
        from_a_string: bool,
        destination: Option<jai_base::WorkspaceSourceDestination>,
    ) -> Result<(), WorkspaceError> {
        let fully_pathed_filename = fully_pathed_filename.into();
        let source_identity = source_identity.into();
        let record = self.record(handle)?;
        if record.messages.iter().any(|message| {
            matches!(
                &message.content,
                WorkspaceMessageContent::Ordinary {
                    payload:
                        WorkspaceMessagePayload::File {
                            source_identity: existing,
                            ..
                        },
                    ..
                } if existing == &source_identity
            )
        }) {
            return Ok(());
        }
        let enclosing_import = enclosing_import
            .map(|sequence| {
                self.record(handle)?
                    .messages
                    .iter()
                    .find(|message| {
                        message.sequence == sequence
                            && message.kind() == WorkspaceMessageKind::Import
                    })
                    .cloned()
                    .map(Box::new)
                    .ok_or_else(|| {
                        WorkspaceError::InvalidMessage(
                            "FILE enclosing import does not name its workspace's IMPORT".into(),
                        )
                    })
            })
            .transpose()?;
        self.push_message_draft(
            handle,
            WorkspaceMessageDraft::ordinary(
                WorkspaceMessageKind::File,
                fully_pathed_filename.clone(),
                WorkspaceMessagePayload::File {
                    fully_pathed_filename,
                    source_identity,
                    enclosing_import,
                    from_a_string,
                },
            )
            .at_destination(destination),
        )
    }

    pub fn report_import(
        &mut self,
        handle: WorkspaceHandle,
        module_name: String,
        module_type: jai_comptime_protocol::CompilerModuleType,
        fully_pathed_filename: String,
        resolved_identity: String,
        destination: Option<jai_base::WorkspaceSourceDestination>,
    ) -> Result<u64, WorkspaceError> {
        let destination = if module_type == jai_comptime_protocol::CompilerModuleType::MainProgram {
            Some(jai_base::WorkspaceSourceDestination::Program)
        } else {
            destination
        };
        if let Some(message) = self.record(handle)?.messages.iter().find(|message| {
            matches!(
                &message.content,
                WorkspaceMessageContent::Ordinary {
                    payload:
                        WorkspaceMessagePayload::Import {
                            resolved_identity: existing,
                            ..
                        },
                    ..
                } if existing == &resolved_identity
            )
        }) {
            return Ok(message.sequence);
        }
        let text = module_name.clone();
        self.push_message_draft(
            handle,
            WorkspaceMessageDraft::ordinary(
                WorkspaceMessageKind::Import,
                text,
                WorkspaceMessagePayload::Import {
                    module_name,
                    module_type,
                    fully_pathed_filename,
                    resolved_identity,
                },
            )
            .at_destination(destination),
        )?;
        Ok(self
            .record(handle)?
            .messages
            .last()
            .expect("published IMPORT")
            .sequence)
    }

    pub fn report_failed_import(
        &mut self,
        handle: WorkspaceHandle,
        requested_name: String,
        diagnostic_code: String,
    ) -> Result<(), WorkspaceError> {
        self.report_failed_import_with_location(handle, requested_name, diagnostic_code, None)
    }

    pub fn report_failed_import_with_location(
        &mut self,
        handle: WorkspaceHandle,
        requested_name: String,
        diagnostic_code: String,
        location: Option<WorkspaceMessageLocation>,
    ) -> Result<(), WorkspaceError> {
        let text = requested_name.clone();
        self.push_message(
            handle,
            WorkspaceMessageKind::FailedImport,
            text,
            WorkspaceMessagePayload::FailedImport {
                requested_name,
                diagnostic_code,
                location,
            },
        )
    }

    pub fn messages(&self, handle: WorkspaceHandle) -> Result<&[WorkspaceMessage], WorkspaceError> {
        Ok(&self.record(handle)?.messages)
    }

    pub(super) fn push_message(
        &mut self,
        handle: WorkspaceHandle,
        kind: WorkspaceMessageKind,
        text: String,
        payload: WorkspaceMessagePayload,
    ) -> Result<(), WorkspaceError> {
        self.push_message_draft(handle, WorkspaceMessageDraft::ordinary(kind, text, payload))
    }

    pub(super) fn push_message_draft(
        &mut self,
        handle: WorkspaceHandle,
        draft: WorkspaceMessageDraft,
    ) -> Result<(), WorkspaceError> {
        self.preflight_commits(1)?;
        let retained = self.record(handle)?.terminal_message_reservation;
        let revisions = self.plan_revision_updates([WorkspaceRevisionOwner::Messages(handle)])?;
        let slots = self.admit_message_slots(handle, 1, retained)?;
        let store = slots.publish(std::iter::once(draft));
        revisions.apply(store);
        self.commit();
        Ok(())
    }

    pub(super) fn admit_message_slots(
        &mut self,
        handle: WorkspaceHandle,
        count: usize,
        retain_capacity: usize,
    ) -> Result<AdmittedMessageSlots<'_>, WorkspaceError> {
        let range = self.reserve_message_slots(handle, count, retain_capacity)?;
        Ok(AdmittedMessageSlots {
            store: self,
            workspace: handle,
            first_sequence: range.first_sequence,
            next_sequence: range.next_sequence,
            count: range.count,
        })
    }

    pub(super) fn preflight_message_slots(
        &mut self,
        handle: WorkspaceHandle,
        count: usize,
        retain_capacity: usize,
    ) -> Result<(), WorkspaceError> {
        self.reserve_message_slots(handle, count, retain_capacity)
            .map(|_| ())
    }

    fn reserve_message_slots(
        &mut self,
        handle: WorkspaceHandle,
        count: usize,
        retain_capacity: usize,
    ) -> Result<MessageSlotRange, WorkspaceError> {
        self.validate_live(handle)?;
        let count_u64 = u64::try_from(count).map_err(|_| WorkspaceError::SequenceExhausted)?;
        let next_sequence = self
            .next_message_sequence
            .checked_add(count_u64)
            .ok_or(WorkspaceError::SequenceExhausted)?;
        let first_sequence = self.next_message_sequence;
        let record = self.record_mut(handle)?;
        let required = count
            .checked_add(retain_capacity)
            .ok_or(WorkspaceError::SequenceExhausted)?;
        record
            .messages
            .try_reserve_exact(required)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        Ok(MessageSlotRange {
            first_sequence,
            next_sequence,
            count,
        })
    }
}

#[cfg(test)]
mod tests;
