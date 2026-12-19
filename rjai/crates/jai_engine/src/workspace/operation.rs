//! Owned Compiler-operation preparation and scoped publication preconditions.

use jai_base::ObservationId;

use crate::workspace::inputs::PreparedWorkspaceInputMutation;
use crate::workspace::intercepts::PreparedInterceptOperation;
use crate::workspace::link::PreparedCustomLinkCompletion;
use crate::workspace::observations::PreparedCompilerReport;
use crate::workspace::options::{PreparedHostBuildOptions, PreparedOptionsMutation};
use crate::workspace::publication::{WorkspaceAuthority, WorkspaceReadSet, WorkspaceRevisionOwner};
use crate::workspace::{
    PreparedWorkspaceCreation, PreparedWorkspaceDestruction, WorkspaceCreationRole,
};
use crate::{
    BuildOptions, CompilerIntrinsicRequest, CompilerIntrinsicResponse, GlobalDataHandle,
    ObservationReceipt, PreparedActiveMessageWait, PreparedMessageCommit, PreparedMessageWait,
    WorkspaceError, WorkspaceHandle, WorkspaceRevisionStamp, WorkspaceSourceIndex,
    WorkspaceSourceKind, WorkspaceStore,
};

/// Owned values needed by the VM after a Compiler operation commits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompilerOperationReply {
    Intrinsic(CompilerIntrinsicResponse),
    BuildOptions {
        options: Box<BuildOptions>,
        command_line: Vec<Vec<u8>>,
    },
    VersionInfo {
        text: String,
        version: (i64, i64, i64),
    },
    Report {
        mode: crate::CompilerReportMode,
        message: String,
        receipt: ObservationReceipt,
        id: ObservationId,
    },
    GlobalData {
        handle: GlobalDataHandle,
        symbol: String,
        byte_count: u64,
    },
}

#[derive(Debug)]
pub(super) struct PreparedWorkspaceRead {
    pub(super) reply: CompilerOperationReply,
    pub(super) reads: WorkspaceReadSet,
}

#[derive(Debug)]
enum PreparedCompilerOperationKind {
    CurrentWorkspace {
        workspace: WorkspaceHandle,
        reply: CompilerOperationReply,
    },
    CreateWorkspace(Box<PreparedWorkspaceCreation>),
    DestroyWorkspace(PreparedWorkspaceDestruction),
    Status(super::status::PreparedCompilerStatus),
    Read(PreparedWorkspaceRead),
    EnsureHost {
        creation: Box<PreparedWorkspaceCreation>,
        reply: CompilerOperationReply,
        command_line_reads: WorkspaceReadSet,
    },
    Options(PreparedOptionsMutation),
    Inputs(PreparedWorkspaceInputMutation),
    Intercepts(PreparedInterceptOperation),
    CustomLink(PreparedCustomLinkCompletion),
    Report {
        report: PreparedCompilerReport,
        message: String,
    },
    Message {
        reply: CompilerOperationReply,
        commit: PreparedMessageCommit,
    },
    Pending(CompilerOperationPrerequisite),
}

/// An exact condition the existing coordinator can subscribe to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompilerOperationPrerequisite {
    Message(PreparedMessageWait),
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "boxing the reply would allocate after the workspace operation commits"
)]
pub enum CompilerOperationOutcome {
    Reply(CommittedCompilerOperation),
    Pending(CompilerOperationPrerequisite),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedWorkspaceInputReceipt {
    pub workspace: WorkspaceHandle,
    pub source_index: WorkspaceSourceIndex,
    pub kind: WorkspaceSourceKind,
    pub owner: Option<jai_base::SourceOwnerIdentity<jai_base::UnitInstanceFingerprint>>,
    pub source_revision: WorkspaceRevisionStamp,
    pub revisions: Vec<WorkspaceRevisionStamp>,
    pub message_sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OperationCommitReceiptKind {
    NoChange,
    Read(Vec<WorkspaceRevisionStamp>),
    Applied(Vec<WorkspaceRevisionStamp>),
    WorkspaceCreated(WorkspaceHandle),
    WorkspaceDestroyed(WorkspaceHandle),
    HostWorkspaceEnsured(WorkspaceHandle),
    AcceptedWorkspaceInput(AcceptedWorkspaceInputReceipt),
    MessageConsumed {
        intercept: crate::InterceptHandle,
        sequence: u64,
        cursor_revision: WorkspaceRevisionStamp,
    },
}

pub(super) struct AppliedWorkspaceOperation {
    pub(super) reply: CompilerOperationReply,
    pub(super) receipt: OperationCommitReceiptKind,
}

/// The receipt for one committed operation, bound to the table that published it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationCommitReceipt {
    authority: WorkspaceAuthority,
    kind: OperationCommitReceiptKind,
}

impl OperationCommitReceipt {
    pub fn kind_for(
        &self,
        store: &WorkspaceStore,
    ) -> Result<&OperationCommitReceiptKind, WorkspaceError> {
        self.validate_for(store)?;
        Ok(&self.kind)
    }

    pub fn validate_for(&self, store: &WorkspaceStore) -> Result<(), WorkspaceError> {
        store.validate_authority(&self.authority)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedCompilerOperation {
    reply: CompilerOperationReply,
    receipt: OperationCommitReceipt,
}

impl CommittedCompilerOperation {
    pub fn validate_for(&self, store: &WorkspaceStore) -> Result<(), WorkspaceError> {
        self.receipt.validate_for(store)
    }

    pub fn into_parts_for(
        self,
        store: &WorkspaceStore,
    ) -> Result<(CompilerOperationReply, OperationCommitReceipt), WorkspaceError> {
        self.validate_for(store)?;
        Ok((self.reply, self.receipt))
    }
}

/// A detached operation draft. It contains no workspace snapshot, root ID or
/// scheduler record; 466 retains root/request identity and joins this draft.
#[derive(Debug)]
pub struct PreparedCompilerOperation {
    authority: WorkspaceAuthority,
    kind: Option<PreparedCompilerOperationKind>,
}

impl PreparedCompilerOperation {
    /// The owned reply that must be validated/encoded before a message cursor is
    /// consumed. Mutations with commit-time handles have no preview.
    pub fn reply_preview(&self) -> Option<&CompilerOperationReply> {
        match self.kind.as_ref()? {
            PreparedCompilerOperationKind::CurrentWorkspace { reply, .. }
            | PreparedCompilerOperationKind::Message { reply, .. } => Some(reply),
            PreparedCompilerOperationKind::Read(read) => Some(&read.reply),
            PreparedCompilerOperationKind::EnsureHost { reply, .. } => Some(reply),
            PreparedCompilerOperationKind::CreateWorkspace(_)
            | PreparedCompilerOperationKind::DestroyWorkspace(_)
            | PreparedCompilerOperationKind::Status(_)
            | PreparedCompilerOperationKind::Options(_)
            | PreparedCompilerOperationKind::Inputs(_)
            | PreparedCompilerOperationKind::Intercepts(_)
            | PreparedCompilerOperationKind::CustomLink(_)
            | PreparedCompilerOperationKind::Report { .. }
            | PreparedCompilerOperationKind::Pending(_) => None,
        }
    }

    pub fn prerequisite(&self) -> Option<&CompilerOperationPrerequisite> {
        match self.kind.as_ref()? {
            PreparedCompilerOperationKind::Pending(prerequisite) => Some(prerequisite),
            _ => None,
        }
    }

    pub fn message_commit(&self) -> Option<&PreparedMessageCommit> {
        match self.kind.as_ref()? {
            PreparedCompilerOperationKind::Message { commit, .. } => Some(commit),
            _ => None,
        }
    }

    pub fn message_observation(
        &self,
    ) -> Result<Option<CompilerMessageObservation>, WorkspaceError> {
        match self.kind.as_ref() {
            None => Ok(None),
            Some(PreparedCompilerOperationKind::Pending(
                CompilerOperationPrerequisite::Message(wait),
            )) => Ok(Some(CompilerMessageObservation::Pending(wait.clone()))),
            Some(PreparedCompilerOperationKind::Message { reply, commit }) => {
                let CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Message(Some(
                    message,
                ))) = reply
                else {
                    return Err(WorkspaceError::InvalidMessage(
                        "a selected compiler-message operation has no message reply".into(),
                    ));
                };
                let message = crate::compiler_message_data(
                    message.clone(),
                    commit.phase(),
                    commit.public_workspace(),
                )
                .map_err(WorkspaceError::InvalidMessage)?;
                Ok(Some(CompilerMessageObservation::Selected {
                    commit: commit.clone(),
                    message: Box::new(message),
                }))
            },
            Some(PreparedCompilerOperationKind::Read(read))
                if matches!(
                    read.reply,
                    CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Message(None))
                ) =>
            {
                Ok(Some(CompilerMessageObservation::Closed(
                    crate::PreparedMessageRead {
                        reads: read.reads.clone(),
                    },
                )))
            },
            _ => Ok(None),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompilerMessageObservation {
    Pending(PreparedMessageWait),
    Selected {
        commit: PreparedMessageCommit,
        message: Box<jai_comptime_protocol::CompilerMessageData>,
    },
    Closed(crate::PreparedMessageRead),
}

impl WorkspaceStore {
    pub fn prepare_global_data_operation(
        &self,
        workspace: WorkspaceHandle,
        backing: crate::GlobalDataBacking,
        flags: crate::CompilerDataSegmentIndex,
        segment: Option<crate::DataSegmentHandle>,
    ) -> Result<PreparedCompilerOperation, WorkspaceError> {
        Ok(
            self.prepared_input_mutation(PreparedWorkspaceInputMutation::GlobalData(
                self.prepare_global_data(workspace, backing, flags, segment)?,
            )),
        )
    }

    pub fn prepare_data_segment_operation(
        &self,
        workspace: WorkspaceHandle,
        name: String,
        flags: crate::CompilerDataSegmentCharacteristics,
        backing: std::rc::Rc<dyn crate::CompilerDataBacking>,
    ) -> Result<PreparedCompilerOperation, WorkspaceError> {
        let mut prepared = self.prepare_data_segment(workspace, name, flags)?;
        prepared.backing = Some(backing);
        Ok(self.prepared_input_mutation(PreparedWorkspaceInputMutation::DataSegment(prepared)))
    }

    pub fn admit_compiler_message_observation(
        &mut self,
        observation: &CompilerMessageObservation,
    ) -> Result<Option<crate::AdmittedMessageDelivery<'_>>, WorkspaceError> {
        self.validate_compiler_message_observation(observation)?;
        match observation {
            CompilerMessageObservation::Selected { commit, .. } => {
                self.admit_message_delivery(commit).map(Some)
            },
            CompilerMessageObservation::Closed(read) => {
                read.validate(self)?;
                Ok(None)
            },
            CompilerMessageObservation::Pending(_) => Err(WorkspaceError::InvalidMessage(
                "a pending compiler-message wait cannot admit a reply".into(),
            )),
        }
    }

    /// Check the exact queued selection before preparing any receiver representation.
    pub fn validate_compiler_message_observation(
        &self,
        observation: &CompilerMessageObservation,
    ) -> Result<(), WorkspaceError> {
        let CompilerMessageObservation::Selected { commit, message } = observation else {
            return Ok(());
        };
        let PreparedActiveMessageWait::Message(delivery) =
            self.prepare_message_wait(commit.intercept())?
        else {
            return Err(WorkspaceError::InvalidMessage(
                "the selected compiler event is no longer available".into(),
            ));
        };
        let (issued_commit, issued) = delivery.into_parts();
        if issued_commit != *commit {
            return Err(WorkspaceError::InvalidMessage(
                "the selected compiler event does not match the queued event".into(),
            ));
        }
        let issued =
            crate::compiler_message_data(issued, commit.phase(), commit.public_workspace())
                .map_err(WorkspaceError::InvalidMessage)?;
        if issued != **message {
            return Err(WorkspaceError::InvalidMessage(
                "the selected compiler event changed its issued contents".into(),
            ));
        }
        Ok(())
    }

    pub fn prepare_active_compiler_message(
        &self,
    ) -> Result<PreparedCompilerOperation, WorkspaceError> {
        Ok(self.prepared_message_operation(self.prepare_active_message_wait()?))
    }

    fn prepared_message_operation(
        &self,
        wait: PreparedActiveMessageWait,
    ) -> PreparedCompilerOperation {
        let kind = match wait {
            PreparedActiveMessageWait::Message(delivery) => {
                let (commit, message) = (*delivery).into_parts();
                PreparedCompilerOperationKind::Message {
                    reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Message(
                        Some(message),
                    )),
                    commit,
                }
            },
            PreparedActiveMessageWait::Pending(wait) => {
                PreparedCompilerOperationKind::Pending(CompilerOperationPrerequisite::Message(wait))
            },
            PreparedActiveMessageWait::Closed(read) => {
                PreparedCompilerOperationKind::Read(PreparedWorkspaceRead {
                    reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Message(
                        None,
                    )),
                    reads: read.reads,
                })
            },
        };
        PreparedCompilerOperation {
            authority: self.authority.clone(),
            kind: Some(kind),
        }
    }

    /// Prepare a typed Compiler request with its resolved owners. All
    /// workspace references in the returned draft are concrete handles.
    pub fn prepare_operation(
        &self,
        request: CompilerIntrinsicRequest,
    ) -> Result<PreparedCompilerOperation, WorkspaceError> {
        use CompilerIntrinsicRequest as Request;
        let kind = match request {
            Request::CreateWorkspace { name } => {
                let creation =
                    self.prepare_workspace_creation(name, WorkspaceCreationRole::Child)?;
                PreparedCompilerOperationKind::CreateWorkspace(Box::new(creation))
            },
            Request::DestroyWorkspace { workspace } => {
                let destruction = self.prepare_workspace_destruction(workspace)?;
                PreparedCompilerOperationKind::DestroyWorkspace(destruction)
            },
            Request::SetBuildOptions { workspace, options } => {
                let change = self.prepare_options_replacement(workspace, *options)?;
                return Ok(self.prepared_options_mutation(change));
            },
            Request::SetCommandLineArguments { user, system } => {
                return Ok(
                    self.prepared_options_mutation(self.prepare_command_line_update(
                        user,
                        system,
                        self.command_line_top_level.clone(),
                    )?),
                );
            },
            Request::AddBuildFile { workspace, path } => {
                return Ok(
                    self.prepared_input_mutation(PreparedWorkspaceInputMutation::Source(Box::new(
                        self.prepare_build_file(workspace, path)?,
                    ))),
                );
            },
            Request::AddBuildString {
                workspace,
                destination,
                name,
                bytes,
                origin,
                owner,
            } => {
                return Ok(
                    self.prepared_input_mutation(PreparedWorkspaceInputMutation::Source(Box::new(
                        self.prepare_build_string(
                            workspace,
                            name,
                            bytes,
                            origin,
                            owner,
                            destination,
                        )?,
                    ))),
                );
            },
            Request::AddLibrarySearchDirectory { workspace, path } => {
                return Ok(self.prepared_input_mutation(
                    PreparedWorkspaceInputMutation::LinkSearchDirectory(
                        self.prepare_link_search_directory(workspace, path)?,
                    ),
                ));
            },
            Request::AddDataSegment {
                workspace,
                name,
                flags,
            } => {
                return Ok(self.prepared_input_mutation(
                    PreparedWorkspaceInputMutation::DataSegment(
                        self.prepare_data_segment(workspace, name, flags)?,
                    ),
                ));
            },
            Request::AddGlobalData {
                workspace,
                bytes,
                flags,
                segment,
            } => {
                return Ok(self.prepared_input_mutation(
                    PreparedWorkspaceInputMutation::GlobalData(
                        self.prepare_global_data(workspace, bytes, flags, segment)?,
                    ),
                ));
            },
            Request::BeginIntercept { workspace, flags } => {
                PreparedCompilerOperationKind::Intercepts(PreparedInterceptOperation::Begin(
                    self.prepare_begin_intercept(workspace, flags)?,
                ))
            },
            Request::EndIntercept { intercept } => PreparedCompilerOperationKind::Intercepts(
                PreparedInterceptOperation::End(self.prepare_end_intercept(intercept)?),
            ),
            Request::CustomLinkComplete {
                workspace,
                exit_code,
            } => PreparedCompilerOperationKind::CustomLink(
                self.prepare_custom_link_completion(workspace, exit_code)?,
            ),
            Request::Report {
                workspace,
                message,
                location,
                execution_source,
                mode,
            } => PreparedCompilerOperationKind::Report {
                report: self.prepare_compiler_report(
                    workspace,
                    message.clone(),
                    location,
                    execution_source,
                    mode,
                )?,
                message,
            },
            Request::SetWorkspaceStatus { workspace, status } => {
                PreparedCompilerOperationKind::Status(
                    self.prepare_compiler_status(workspace, status)?,
                )
            },
            Request::CurrentWorkspace { workspace } => {
                self.public_handle(workspace)?;
                PreparedCompilerOperationKind::CurrentWorkspace {
                    workspace,
                    reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Workspace(
                        workspace,
                    )),
                }
            },
            Request::GetBuildOptions { workspace } => {
                PreparedCompilerOperationKind::Read(self.prepare_build_options_read(workspace)?)
            },
            Request::GetHostBuildOptions => match self.prepare_host_build_options()? {
                PreparedHostBuildOptions::Read(read) => PreparedCompilerOperationKind::Read(read),
                PreparedHostBuildOptions::Ensure {
                    creation,
                    reply,
                    command_line_reads,
                } => PreparedCompilerOperationKind::EnsureHost {
                    creation,
                    reply,
                    command_line_reads,
                },
            },
            Request::GetCommandLineArguments => {
                PreparedCompilerOperationKind::Read(self.prepare_command_line_read()?)
            },
            Request::GetSourceFiles { workspace } => {
                PreparedCompilerOperationKind::Read(self.prepare_source_files(workspace)?)
            },
            Request::GetBasePath => PreparedCompilerOperationKind::Read(PreparedWorkspaceRead {
                reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Bytes(
                    crate::compiler_base_path().map_err(WorkspaceError::CompilerDistribution)?,
                )),
                reads: self.capture_read_set([])?,
            }),
            Request::GetVersionInfo => PreparedCompilerOperationKind::Read(PreparedWorkspaceRead {
                reply: CompilerOperationReply::VersionInfo {
                    text: jai_base::compiler_build_description(),
                    version: jai_base::COMPILER_VERSION,
                },
                reads: self.capture_read_set([])?,
            }),
            Request::WaitForMessage { intercept } => match self.prepare_message_wait(intercept)? {
                PreparedActiveMessageWait::Message(delivery) => {
                    let (commit, message) = (*delivery).into_parts();
                    PreparedCompilerOperationKind::Message {
                        reply: CompilerOperationReply::Intrinsic(
                            CompilerIntrinsicResponse::Message(Some(message)),
                        ),
                        commit,
                    }
                },
                PreparedActiveMessageWait::Pending(wait) => PreparedCompilerOperationKind::Pending(
                    CompilerOperationPrerequisite::Message(wait),
                ),
                PreparedActiveMessageWait::Closed(read) => {
                    PreparedCompilerOperationKind::Read(PreparedWorkspaceRead {
                        reply: CompilerOperationReply::Intrinsic(
                            CompilerIntrinsicResponse::Message(None),
                        ),
                        reads: read.reads,
                    })
                },
            },
        };
        Ok(self.prepared_workspace_operation(kind))
    }

    /// Admit a caller-owned prepared operation without consuming it on a
    /// rejected source/report preflight. The caller can release its store
    /// borrow before dropping or retrying the unchanged draft.
    pub fn commit_operation(
        &mut self,
        prepared: &mut PreparedCompilerOperation,
    ) -> Result<CompilerOperationOutcome, WorkspaceError> {
        self.validate_authority(&prepared.authority)?;
        let Some(kind) = prepared.kind.as_mut() else {
            return Err(WorkspaceError::PreparationConsumed);
        };
        if let PreparedCompilerOperationKind::Read(read) = kind {
            read.reads.validate(self)?;
            let Some(PreparedCompilerOperationKind::Read(read)) = prepared.kind.take() else {
                unreachable!("admitted read retains its preparation")
            };
            return Ok(CompilerOperationOutcome::Reply(self.committed_operation(
                read.reply,
                OperationCommitReceiptKind::Read(read.reads.into_stamps()),
            )));
        }
        if let PreparedCompilerOperationKind::Message { commit, .. } = kind {
            let intercept = commit.intercept();
            let sequence = commit.sequence();
            let cursor_revision =
                self.next_revision_stamp(WorkspaceRevisionOwner::Intercept(intercept))?;
            self.admit_message_delivery(commit)?.commit();
            let Some(PreparedCompilerOperationKind::Message { reply, .. }) = prepared.kind.take()
            else {
                unreachable!("admitted message retains its preparation")
            };
            return Ok(CompilerOperationOutcome::Reply(self.committed_operation(
                reply,
                OperationCommitReceiptKind::MessageConsumed {
                    intercept,
                    sequence,
                    cursor_revision,
                },
            )));
        }
        if let PreparedCompilerOperationKind::Status(status) = kind {
            let applied = status.publish(self)?;
            prepared.kind.take();
            return Ok(CompilerOperationOutcome::Reply(
                self.committed_operation(applied.reply, applied.receipt),
            ));
        }
        if let PreparedCompilerOperationKind::Report { report, message } = kind {
            let published = report.publish(self)?;
            let message = std::mem::take(message);
            prepared.kind.take();
            return Ok(CompilerOperationOutcome::Reply(self.committed_operation(
                CompilerOperationReply::Report {
                    mode: published.mode,
                    message,
                    receipt: published.receipt,
                    id: published.id,
                },
                OperationCommitReceiptKind::Applied(published.revisions),
            )));
        }
        if let PreparedCompilerOperationKind::Inputs(input) = kind
            && let Some(applied) = input.publish_borrowed(self)?
        {
            prepared.kind.take();
            return Ok(CompilerOperationOutcome::Reply(
                self.committed_operation(applied.reply, applied.receipt),
            ));
        }
        let kind = prepared
            .kind
            .take()
            .expect("unconsumed Compiler operation draft remains present");
        self.commit_operation_kind(kind)
    }

    fn commit_operation_kind(
        &mut self,
        kind: PreparedCompilerOperationKind,
    ) -> Result<CompilerOperationOutcome, WorkspaceError> {
        match kind {
            PreparedCompilerOperationKind::Status(_) => {
                unreachable!("status publication retains its draft until admission")
            },
            PreparedCompilerOperationKind::CurrentWorkspace { workspace, reply } => {
                self.validate_live(workspace)?;
                Ok(CompilerOperationOutcome::Reply(self.committed_operation(
                    reply,
                    OperationCommitReceiptKind::Read(Vec::new()),
                )))
            },
            PreparedCompilerOperationKind::CreateWorkspace(creation) => {
                let created = (*creation).publish(self)?;
                Ok(CompilerOperationOutcome::Reply(self.committed_operation(
                    CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Workspace(
                        created.handle,
                    )),
                    created.receipt,
                )))
            },
            PreparedCompilerOperationKind::DestroyWorkspace(destruction) => {
                let handle = destruction.publish(self)?;
                Ok(CompilerOperationOutcome::Reply(self.committed_operation(
                    CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
                    OperationCommitReceiptKind::WorkspaceDestroyed(handle),
                )))
            },
            PreparedCompilerOperationKind::Pending(prerequisite) => {
                match &prerequisite {
                    CompilerOperationPrerequisite::Message(wait) => {
                        self.validate_message_wait(wait)?;
                    },
                }
                Ok(CompilerOperationOutcome::Pending(prerequisite))
            },
            PreparedCompilerOperationKind::Message { .. }
            | PreparedCompilerOperationKind::Read(_) => {
                unreachable!("read and message operations retain their drafts until admission")
            },
            PreparedCompilerOperationKind::EnsureHost {
                creation,
                reply,
                command_line_reads,
            } => {
                command_line_reads.validate(self)?;
                let created = (*creation).publish(self)?;
                Ok(CompilerOperationOutcome::Reply(
                    self.committed_operation(reply, created.receipt),
                ))
            },
            PreparedCompilerOperationKind::Options(prepared) => {
                let applied = prepared.publish(self)?;
                Ok(CompilerOperationOutcome::Reply(
                    self.committed_operation(applied.reply, applied.receipt),
                ))
            },
            PreparedCompilerOperationKind::Inputs(prepared) => {
                let applied = prepared.publish(self)?;
                Ok(CompilerOperationOutcome::Reply(
                    self.committed_operation(applied.reply, applied.receipt),
                ))
            },
            PreparedCompilerOperationKind::Intercepts(prepared) => {
                let applied = prepared.publish(self)?;
                Ok(CompilerOperationOutcome::Reply(
                    self.committed_operation(applied.reply, applied.receipt),
                ))
            },
            PreparedCompilerOperationKind::CustomLink(prepared) => {
                let applied = prepared.publish(self)?;
                Ok(CompilerOperationOutcome::Reply(
                    self.committed_operation(applied.reply, applied.receipt),
                ))
            },
            PreparedCompilerOperationKind::Report { .. } => {
                unreachable!("report operations use borrowed admission")
            },
        }
    }

    fn committed_operation(
        &self,
        reply: CompilerOperationReply,
        kind: OperationCommitReceiptKind,
    ) -> CommittedCompilerOperation {
        CommittedCompilerOperation {
            reply,
            receipt: OperationCommitReceipt {
                authority: self.authority.clone(),
                kind,
            },
        }
    }

    fn prepared_options_mutation(
        &self,
        mutation: PreparedOptionsMutation,
    ) -> PreparedCompilerOperation {
        PreparedCompilerOperation {
            authority: self.authority.clone(),
            kind: Some(PreparedCompilerOperationKind::Options(mutation)),
        }
    }

    fn prepared_input_mutation(
        &self,
        mutation: PreparedWorkspaceInputMutation,
    ) -> PreparedCompilerOperation {
        PreparedCompilerOperation {
            authority: self.authority.clone(),
            kind: Some(PreparedCompilerOperationKind::Inputs(mutation)),
        }
    }

    fn prepared_workspace_operation(
        &self,
        kind: PreparedCompilerOperationKind,
    ) -> PreparedCompilerOperation {
        PreparedCompilerOperation {
            authority: self.authority.clone(),
            kind: Some(kind),
        }
    }
}
