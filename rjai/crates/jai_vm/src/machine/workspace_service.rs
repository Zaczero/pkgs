//! Retained Compiler request/reply custody. Typed failure categories survive
//! serialization and replay; request identity and code backing remain authoritative.
use std::sync::Arc;

use jai_base::TicketSource;
use jai_comptime_protocol::HostReplySlot;

use super::{CompilerDataToken, Fault};

#[cfg(test)]
mod failure_tests;

static NEXT_ACTIVATION_ID: TicketSource = TicketSource::new();
static NEXT_COMPILER_DATA_HANDLE: TicketSource = TicketSource::new();

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct ActivationIdentity(u64);

impl ActivationIdentity {
    pub fn fresh() -> Self {
        let id = NEXT_ACTIVATION_ID
            .try_issue()
            .expect("compile-time activation identity space is exhausted")
            .get();
        Self(id)
    }

    pub fn get(self) -> u64 {
        self.0
    }

    pub(super) fn from_raw(raw: u64) -> Option<Self> {
        (raw != 0).then_some(Self(raw))
    }
}

#[derive(Clone, Debug)]
pub struct WorkspaceRequestIdentity {
    /// The store that owns this execution, including jobs without an attached
    /// workspace.
    pub workspace_store: Option<u64>,
    /// The workspace that owns this execution, not a public handle supplied by
    /// a Compiler operation.
    pub workspace: Option<WorkspaceIdentity>,
    pub executable: Option<jai_jir::JirProgramIncarnation>,
    /// Actual semantic source domain, absent only for standalone VM inputs.
    pub source_owner: Option<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
    pub activation: ActivationIdentity,
    pub operation: u64,
    pub source_span: Option<jai_jir::SourceSpan>,
    pub source_origin: Option<jai_base::SourceOrigin>,
    pub report_source: Option<jai_base::SourceOriginSnapshot>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CompilerDataRequestHandle {
    pub activation: ActivationIdentity,
    pub operation: u64,
}

impl CompilerDataRequestHandle {
    pub(crate) fn fresh(activation: ActivationIdentity) -> Self {
        let operation = NEXT_COMPILER_DATA_HANDLE
            .try_issue()
            .expect("compiler-data request handle space is exhausted")
            .get();
        Self {
            activation,
            operation,
        }
    }
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct WorkspaceRequestHandle {
    pub activation: ActivationIdentity,
    pub operation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkspaceIdentity {
    pub store: u64,
    pub handle: jai_engine::WorkspaceHandle,
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct WorkspaceDataSegment {
    pub workspace_slot: u32,
    pub workspace_generation: u64,
    pub slot: u32,
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct WorkspaceGlobalData {
    pub workspace_slot: u32,
    pub workspace_generation: u64,
    pub slot: u32,
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct WorkspaceReportHandle {
    pub activation: ActivationIdentity,
    pub operation: u64,
}

#[derive(Clone, Debug)]
pub struct DuringCompileBuildOptions {
    pub do_output: bool,
    pub write_added_strings: bool,
    pub output_executable_name: Vec<u8>,
    pub output_path: Vec<u8>,
    pub append_linker_arguments: Vec<String>,
}

#[derive(Clone)]
pub struct WorkspaceRequest {
    pub identity: WorkspaceRequestIdentity,
    pub operation: WorkspaceOperation,
    pub reply_slot: HostReplySlot,
    pub compiler_message_cursor: Option<jai_engine::CompilerMessageCursor>,
    pub(crate) entered: Option<super::native_activation::EnteredExecution>,
}

impl std::fmt::Debug for WorkspaceRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WorkspaceRequest")
            .field("identity", &self.identity)
            .field("operation", &self.operation)
            .finish_non_exhaustive()
    }
}

/// Identity carried by a VM-issued message allocation, never decoded from guest fields.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IssuedMessage {
    Stored(jai_engine::WorkspaceMessageIdentity),
    Session { workspace: i64, sequence: u64 },
}

#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "The VM-to-sema operation shape is consumed by value; boxing options would change that shared protocol boundary."
)]
pub enum WorkspaceOperation {
    RemapImport {
        workspace: i64,
        importer: String,
        name: String,
        replacement: String,
    },
    ProvideImport {
        workspace: i64,
        message: IssuedMessage,
        kind: u8,
        payload: Vec<u8>,
        /// This operation's retained instruction site, not its activation or the failed import.
        response_site: Option<jai_base::DiagnosticSourceSpan>,
    },
    Create {
        name: String,
    },
    Destroy {
        workspace: i64,
    },
    Current,
    ArgCount,
    Arg {
        index: u64,
    },
    CommandLine,
    TopLevelCommandLine,
    SourceFiles,
    BuildOptions {
        workspace: i64,
    },
    TypeTable {
        workspace: i64,
    },
    HostBuildOptions,
    SetBuildOptions {
        workspace: i64,
        options: BuildOptionsUpdate,
    },
    Report {
        message: String,
        location: Option<jai_engine::WorkspaceMessageLocation>,
        mode: jai_engine::CompilerReportMode,
    },
    AddBuildString {
        workspace: i64,
        target: Option<IssuedMessage>,
        bytes: Vec<u8>,
        origin: jai_base::SourceOrigin,
    },
    AddBuildFile {
        workspace: i64,
        path: Vec<u8>,
    },
    /// An exact issued body and the detached edits to submit. The receiving
    /// workspace must check ownership, phase, and the edited body before
    /// publishing a successor; receipt does not itself mutate anything.
    ModifyProcedure {
        workspace: i64,
        body: ProcedureBodyEdit,
    },
    AddLibrarySearchDirectory {
        workspace: i64,
        path: Vec<u8>,
    },
    RetainCompilerDataBacking {
        handle: CompilerDataRequestHandle,
        backing: Arc<super::CompilerBacking>,
    },
    AddDataSegment {
        name: String,
        flags: jai_engine::CompilerDataSegmentCharacteristics,
        backing: CompilerDataRequestHandle,
    },
    AddGlobalData {
        flags: jai_engine::CompilerDataSegmentIndex,
        backing: CompilerDataRequestHandle,
        segment: Option<WorkspaceDataSegment>,
    },
    SetCheckMode {
        workspace: i64,
        name: String,
        imported: bool,
        mode: jai_comptime_protocol::CheckMode,
    },
    GetCheckMode {
        workspace: i64,
        name: String,
        imported: bool,
    },
    SetStatus {
        workspace: i64,
        status: jai_comptime_protocol::CompilerWorkspaceStatus,
    },
    WaitForMessage,
    BeginIntercept {
        workspace: i64,
        flags: u64,
    },
    EndIntercept {
        workspace: i64,
    },
    CustomLinkComplete {
        workspace: i64,
        exit_code: i32,
    },
    HostedArgc,
    HostedArguments,
    CompileTimeExit {
        code: i32,
    },
    CaptureCompilerDataBindings,
}

impl WorkspaceOperation {
    pub fn public_name(&self) -> &'static str {
        match self {
            Self::Create { .. } => "compiler_create_workspace",
            Self::Destroy { .. } => "compiler_destroy_workspace",
            Self::Current => "get_current_workspace",
            Self::ArgCount => "compiler_arg_count",
            Self::Arg { .. } => "compiler_arg",
            Self::CommandLine => "compiler_get_command_line_arguments",
            Self::TopLevelCommandLine => "compiler_get_top_level_command_line",
            Self::SourceFiles => "compiler_get_source_files",
            Self::BuildOptions { .. } => "get_build_options",
            Self::TypeTable { .. } => "get_type_table",
            Self::HostBuildOptions => "get_host_build_options",
            Self::SetBuildOptions {
                options: BuildOptionsUpdate::DuringCompile(_),
                ..
            } => "set_build_options_dc",
            Self::SetBuildOptions { .. } => "set_build_options",
            Self::Report { .. } => "compiler_report",
            Self::AddBuildString { .. } => "add_build_string",
            Self::RemapImport { .. } => "remap_import",
            Self::ProvideImport { .. } => "provide_import",
            Self::AddBuildFile { .. } => "add_build_file",
            Self::ModifyProcedure { .. } => "compiler_modify_procedure",
            Self::AddLibrarySearchDirectory { .. } => "compiler_add_library_search_directory",
            Self::RetainCompilerDataBacking { .. } => "compiler_retain_data_backing",
            Self::AddDataSegment { .. } => "compiler_add_data_segment",
            Self::AddGlobalData { .. } => "compiler_add_global_data",
            Self::SetCheckMode { .. } => "compiler_set_check_mode",
            Self::GetCheckMode { .. } => "compiler_get_check_mode",
            Self::SetStatus { .. } => "compiler_set_workspace_status",
            Self::WaitForMessage => "compiler_wait_for_message",
            Self::BeginIntercept { .. } => "compiler_begin_intercept",
            Self::EndIntercept { .. } => "compiler_end_intercept",
            Self::CustomLinkComplete { .. } => "compiler_custom_link_command_is_complete",
            Self::HostedArgc => "get_hosted_argc",
            Self::HostedArguments => "get_hosted_arguments",
            Self::CompileTimeExit { .. } => "compiler_exit",
            Self::CaptureCompilerDataBindings => "compiler_capture_data_bindings",
        }
    }
}

/// A submitted Code_Procedure_Body edit. Only the VM issues this proof;
/// the immutable origin and captured syntax outlive the guest slot.
#[derive(Clone, Debug)]
pub struct ProcedureBodyEdit {
    pub(super) original: crate::PinnedCodeValue,
    pub(super) edited: Arc<jai_codetree::CodeTree>,
}

impl ProcedureBodyEdit {
    pub fn original(&self) -> &crate::PinnedCodeValue {
        &self.original
    }
    pub fn edited(&self) -> &jai_codetree::CodeTree {
        &self.edited
    }
}

#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "Sema consumes replacement BuildOptions by value; boxing would change the shared operation contract and allocate for each replacement."
)]
pub enum BuildOptionsUpdate {
    Replace(jai_engine::BuildOptions),
    DuringCompile(DuringCompileBuildOptions),
}

#[derive(Clone, Debug)]
pub enum WorkspaceReply {
    CheckMode(jai_comptime_protocol::CheckMode),
    Unit,
    PublicWorkspace(i64),
    Count(u64),
    Bytes(Vec<u8>),
    ByteLists(Vec<Vec<u8>>),
    CommandLine {
        user: Vec<Vec<u8>>,
        system: Vec<Vec<u8>>,
    },
    SourceFiles {
        files: Vec<Vec<u8>>,
        strings: Vec<Vec<u8>>,
    },
    BuildOptions {
        options: Box<jai_engine::BuildOptions>,
        command_line: Vec<Vec<u8>>,
    },
    Report {
        handle: WorkspaceReportHandle,
        message: String,
        id: jai_base::ObservationId,
    },
    DataSegment {
        handle: WorkspaceDataSegment,
        will_be_created: bool,
        token: CompilerDataToken,
    },
    GlobalData {
        handle: WorkspaceGlobalData,
        byte_count: u64,
        token: CompilerDataToken,
    },
    CompilerMessageRaw {
        message: Option<Box<jai_comptime_protocol::CompilerMessageData>>,
    },
    CompilerMessagePointer {
        address: u64,
        cursor: jai_engine::CompilerMessageCursor,
    },
    InterceptBegun {
        cursor: jai_engine::CompilerMessageCursor,
    },
    InterceptEnded {
        cursor: Option<jai_engine::CompilerMessageCursor>,
    },
    CompileTimeExit {
        termination: std::sync::Arc<jai_base::CompileTimeTermination>,
    },
    CompilerDataBindingsCaptured,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RetainedWorkspaceReply {
    CheckMode(jai_comptime_protocol::CheckMode),
    Unit,
    PublicWorkspace(i64),
    Count(u64),
    Bytes(Vec<u8>),
    ByteLists(Vec<Vec<u8>>),
    CommandLine {
        user: Vec<Vec<u8>>,
        system: Vec<Vec<u8>>,
    },
    SourceFiles {
        files: Vec<Vec<u8>>,
        strings: Vec<Vec<u8>>,
    },
    BuildOptions {
        options: Box<jai_engine::BuildOptions>,
        command_line: Vec<Vec<u8>>,
    },
    Report {
        handle: WorkspaceReportHandle,
        message: String,
    },
    DataSegment {
        handle: WorkspaceDataSegment,
        will_be_created: bool,
    },
    GlobalData {
        handle: WorkspaceGlobalData,
        byte_count: u64,
    },
    CompilerMessageRaw {
        message: Option<Box<jai_comptime_protocol::CompilerMessageData>>,
    },
    CompilerMessagePointer {
        address: u64,
        cursor: jai_engine::CompilerMessageCursor,
    },
    InterceptBegun {
        cursor: jai_engine::CompilerMessageCursor,
    },
    InterceptEnded {
        cursor: Option<jai_engine::CompilerMessageCursor>,
    },
    CompileTimeExit {
        handle: WorkspaceRequestHandle,
    },
    CompilerDataBindingsCaptured,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RetainedWorkspaceResult {
    Reply(RetainedWorkspaceReply),
    Failure(WorkspaceFailure),
}

/// A retained Compiler-operation failure and its public classification.
///
/// The request retains the call's source custody. Replay must preserve whether
/// the operation rejected program input or encountered a private execution fault.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WorkspaceFailure {
    /// An inconsistent execution product or service invariant.
    Execution(String),
    /// A source-level outcome, with the same category as the initial execution.
    ProgramBehavior {
        kind: super::ProgramBehaviorKind,
        message: String,
    },
}

impl WorkspaceFailure {
    /// Retain the public classification of a returned service fault.
    pub fn from_fault(fault: &Fault) -> Self {
        match fault.kind {
            super::FaultKind::ProgramBehavior(kind) => Self::ProgramBehavior {
                kind,
                message: fault.message.clone(),
            },
            _ => Self::Execution(fault.message.clone()),
        }
    }

    /// Restore classification; the consuming request supplies its call location.
    pub fn into_fault(self) -> Fault {
        match self {
            Self::Execution(message) => Fault::new(message),
            Self::ProgramBehavior { kind, message } => Fault::program_behavior(kind, message),
        }
    }
}

pub struct PreparedWorkspaceReply<'a> {
    slot: std::sync::RwLockWriteGuard<'a, Option<crate::HostCompletion>>,
    completion: Option<crate::HostCompletion>,
}

impl PreparedWorkspaceReply<'_> {
    pub fn publish(mut self) {
        *self.slot = self.completion.take();
    }
}

impl WorkspaceRequest {
    pub fn new(identity: WorkspaceRequestIdentity, operation: WorkspaceOperation) -> Self {
        Self {
            identity,
            operation,
            reply_slot: HostReplySlot::new(),
            compiler_message_cursor: None,
            entered: None,
        }
    }

    pub fn retained_reply(
        &self,
    ) -> Result<Option<Result<RetainedWorkspaceReply, WorkspaceFailure>>, Fault> {
        let completion = self
            .reply_slot
            .try_read()
            .map_err(|_| Fault::new("a Compiler operation reply is busy"))?;
        match completion.as_ref() {
            None => Ok(None),
            Some(jai_comptime_protocol::HostCompletion::Unwound) => Err(Fault::new(
                "a Compiler operation has an unknown outcome and cannot be repeated",
            )),
            Some(jai_comptime_protocol::HostCompletion::Returned(Ok(
                jai_comptime_protocol::HostEffectResult::CompilerWorkspaceMessage {
                    identity,
                    message,
                },
            ))) => {
                if *identity != self.identity.host_identity() {
                    return Err(Fault::new(
                        "a Compiler operation reply belongs to another request",
                    ));
                }
                Ok(Some(Ok(RetainedWorkspaceReply::CompilerMessageRaw {
                    message: message.clone(),
                })))
            },
            Some(jai_comptime_protocol::HostCompletion::Returned(Ok(
                jai_comptime_protocol::HostEffectResult::CompilerWorkspace { identity, payload },
            ))) => {
                if *identity != self.identity.host_identity() {
                    return Err(Fault::new(
                        "a Compiler operation reply belongs to another request",
                    ));
                }
                match postcard::from_bytes(payload).map_err(|error| {
                    Fault::new(format!("a Compiler operation reply is malformed: {error}"))
                })? {
                    RetainedWorkspaceResult::Reply(
                        RetainedWorkspaceReply::CompilerMessageRaw { .. },
                    ) => Err(Fault::new(
                        "a raw Compiler message must use its typed completion",
                    )),
                    RetainedWorkspaceResult::Reply(reply) => Ok(Some(Ok(reply))),
                    RetainedWorkspaceResult::Failure(message) => Ok(Some(Err(message))),
                }
            },
            Some(jai_comptime_protocol::HostCompletion::Returned(Err(error))) => Ok(Some(Err(
                WorkspaceFailure::Execution(format!("Compiler operation failed: {error}")),
            ))),
            Some(jai_comptime_protocol::HostCompletion::Returned(Ok(_))) => Err(Fault::new(
                "a Compiler operation reply has the wrong result kind",
            )),
        }
    }

    pub fn begin(&self) -> Result<Option<Result<RetainedWorkspaceReply, WorkspaceFailure>>, Fault> {
        if let Some(reply) = self.retained_reply()? {
            return Ok(Some(reply));
        }
        let mut slot = self
            .reply_slot
            .try_write()
            .map_err(|_| Fault::new("a Compiler operation reply is busy"))?;
        if slot.is_some() {
            return Err(Fault::new(
                "a Compiler operation reply changed during admission",
            ));
        }
        *slot = Some(jai_comptime_protocol::HostCompletion::Unwound);
        Ok(None)
    }

    pub fn finish(&self, reply: Result<WorkspaceReply, WorkspaceFailure>) -> Result<(), Fault> {
        self.prepare_finish(reply)?.publish();
        Ok(())
    }

    pub fn prepare_finish(
        &self,
        reply: Result<WorkspaceReply, WorkspaceFailure>,
    ) -> Result<PreparedWorkspaceReply<'_>, Fault> {
        let retained = match reply {
            Ok(reply) => RetainedWorkspaceResult::Reply(self.retain_reply(reply)),
            Err(message) => RetainedWorkspaceResult::Failure(message),
        };
        let completion = match retained {
            RetainedWorkspaceResult::Reply(RetainedWorkspaceReply::CompilerMessageRaw {
                message,
            }) => jai_comptime_protocol::HostEffectResult::CompilerWorkspaceMessage {
                identity: self.identity.host_identity(),
                message,
            },
            retained => {
                let payload = postcard::to_allocvec(&retained).map_err(|error| {
                    Fault::new(format!("cannot retain a Compiler operation reply: {error}"))
                })?;
                jai_comptime_protocol::HostEffectResult::CompilerWorkspace {
                    identity: self.identity.host_identity(),
                    payload,
                }
            },
        };
        let completion = jai_comptime_protocol::HostCompletion::Returned(Ok(completion));
        let slot = self
            .reply_slot
            .try_write()
            .map_err(|_| Fault::new("a Compiler operation reply is busy"))?;
        Ok(PreparedWorkspaceReply {
            slot,
            completion: Some(completion),
        })
    }

    pub fn retain_compiler_message(
        &self,
        message: Option<Box<jai_comptime_protocol::CompilerMessageData>>,
    ) -> Result<(), Fault> {
        self.finish(Ok(WorkspaceReply::CompilerMessageRaw { message }))
    }

    pub fn fail_before_admission(&self, failure: WorkspaceFailure) -> Result<(), Fault> {
        self.finish(Err(failure))
    }

    fn retain_reply(&self, reply: WorkspaceReply) -> RetainedWorkspaceReply {
        match reply {
            WorkspaceReply::Unit => RetainedWorkspaceReply::Unit,
            WorkspaceReply::PublicWorkspace(value) => {
                RetainedWorkspaceReply::PublicWorkspace(value)
            },
            WorkspaceReply::CheckMode(mode) => RetainedWorkspaceReply::CheckMode(mode),
            WorkspaceReply::Count(value) => RetainedWorkspaceReply::Count(value),
            WorkspaceReply::Bytes(value) => RetainedWorkspaceReply::Bytes(value),
            WorkspaceReply::ByteLists(value) => RetainedWorkspaceReply::ByteLists(value),
            WorkspaceReply::CommandLine { user, system } => {
                RetainedWorkspaceReply::CommandLine { user, system }
            },
            WorkspaceReply::SourceFiles { files, strings } => {
                RetainedWorkspaceReply::SourceFiles { files, strings }
            },
            WorkspaceReply::BuildOptions {
                options,
                command_line,
            } => RetainedWorkspaceReply::BuildOptions {
                options,
                command_line,
            },
            WorkspaceReply::Report {
                handle, message, ..
            } => RetainedWorkspaceReply::Report { handle, message },
            WorkspaceReply::DataSegment {
                handle,
                will_be_created,
                ..
            } => RetainedWorkspaceReply::DataSegment {
                handle,
                will_be_created,
            },
            WorkspaceReply::GlobalData {
                handle, byte_count, ..
            } => RetainedWorkspaceReply::GlobalData { handle, byte_count },
            WorkspaceReply::CompilerMessageRaw { message } => {
                RetainedWorkspaceReply::CompilerMessageRaw { message }
            },
            WorkspaceReply::CompilerMessagePointer { address, cursor } => {
                RetainedWorkspaceReply::CompilerMessagePointer { address, cursor }
            },
            WorkspaceReply::InterceptBegun { cursor } => {
                RetainedWorkspaceReply::InterceptBegun { cursor }
            },
            WorkspaceReply::InterceptEnded { cursor } => {
                RetainedWorkspaceReply::InterceptEnded { cursor }
            },
            WorkspaceReply::CompileTimeExit { .. } => RetainedWorkspaceReply::CompileTimeExit {
                handle: WorkspaceRequestHandle {
                    activation: self.identity.activation,
                    operation: self.identity.operation,
                },
            },
            WorkspaceReply::CompilerDataBindingsCaptured => {
                RetainedWorkspaceReply::CompilerDataBindingsCaptured
            },
        }
    }

    pub fn host_request(&self) -> jai_comptime_protocol::HostEffectRequest {
        jai_comptime_protocol::HostEffectRequest::CompilerWorkspace {
            identity: self.identity.host_identity(),
        }
    }
}

impl WorkspaceRequestIdentity {
    pub fn host_identity(&self) -> jai_comptime_protocol::CompilerWorkspaceIdentity {
        jai_comptime_protocol::CompilerWorkspaceIdentity {
            workspace: self
                .workspace
                .map(|workspace| (workspace.handle.slot, workspace.handle.generation)),
            store: self
                .workspace_store
                .or_else(|| self.workspace.map(|workspace| workspace.store)),
            executable: self.executable.map(|incarnation| incarnation.get()),
            source_owner: self.source_owner,
            activation: self.activation.get(),
            operation: self.operation,
        }
    }
}
