//! The public Compiler workspace table: generation-checked handles, workspace records, and
//! the store-wide identity, session, and command-line state. Each child module adds the
//! `WorkspaceStore` operations for one concern.

pub(crate) mod compiler_message;
pub(crate) mod inputs;
pub(crate) mod intercepts;
pub(crate) mod intrinsics;
pub(crate) mod lifecycle;
pub(crate) mod link;
pub(crate) mod messages;
pub(crate) mod observations;
pub(crate) mod operation;
mod options;
pub(crate) mod output;
pub(crate) mod phase;
pub(crate) mod publication;

mod status;
pub(crate) mod typechecked;

use intercepts::InterceptRecord;

use crate::workspace::inputs::WorkspaceSource;
use crate::workspace::inputs::data::{DataSegmentHandle, GlobalDataHandle};
use crate::workspace::operation::OperationCommitReceiptKind;
use crate::workspace::publication::{
    WorkspaceReadSet, WorkspaceRevisionOwner, WorkspaceRevisionPlan,
};
use crate::{
    BuildOptions, InterceptHandle, WorkspaceMessage, WorkspaceMessageKind, WorkspaceMessagePayload,
    WorkspacePhase, WorkspaceState, public_compilation_phase,
};

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct WorkspaceHandle {
    pub slot: u32,
    pub generation: u64,
}

pub const SOURCE_ATTACHMENT_INVALIDATION_MESSAGE: &str = "This build option change would invalidate the source attachment selected by an earlier add_build_string call.";

pub const INVALID_WORKSPACE: WorkspaceHandle = WorkspaceHandle {
    slot: u32::MAX,
    generation: 0,
};

pub const FIRST_WORKSPACE_NAME: &str = "First Workspace";
const TARGET_PROGRAM_WORKSPACE_NAME: &str = "Target Program";

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkspaceError {
    #[error("invalid workspace handle {0:?}")]
    InvalidHandle(WorkspaceHandle),
    #[error("workspace {0:?} was destroyed")]
    DestroyedWorkspace(WorkspaceHandle),
    #[error("workspace name is empty")]
    EmptyName,
    #[error("invalid workspace options: {0}")]
    InvalidOptions(String),
    #[error("workspace phase {phase:?} does not permit {requested:?}")]
    InvalidPhase {
        phase: WorkspacePhase,
        requested: WorkspacePhase,
    },
    #[error("invalid data segment {0:?}")]
    InvalidSegment(DataSegmentHandle),
    #[error("invalid global data {0:?}")]
    InvalidGlobalData(GlobalDataHandle),
    #[error("workspace data storage: {0}")]
    DataStorage(String),
    #[error("{0}")]
    DataPlacement(String),
    #[error("invalid intercept {0:?}")]
    InvalidIntercept(InterceptHandle),
    #[error("a user data segment is required")]
    UserSegmentRequired,
    #[error("workspace belongs to another owner")]
    ForeignWorkspace,
    #[error("workspace store authority does not match")]
    ForeignStoreAuthority,
    #[doc(hidden)]
    #[error("workspace preparation was already consumed")]
    PreparationConsumed,
    #[error("workspace allocation failed: {0}")]
    Allocation(String),
    #[error("workspace sequence numbers are exhausted")]
    SequenceExhausted,
    #[error("workspace revisions are exhausted for {0:?}")]
    RevisionExhausted(publication::WorkspaceRevisionOwner),
    #[error("workspace preparation for {owner:?} expected revision {expected}, found {actual}")]
    StalePreparation {
        owner: publication::WorkspaceRevisionOwner,
        expected: u64,
        actual: u64,
    },
    #[error("custom link completion {received} conflicts with accepted completion {accepted}")]
    ConflictingCustomLinkCompletion { accepted: i32, received: i32 },
    #[error("invalid workspace message: {0}")]
    InvalidMessage(String),
    #[error("compiler distribution error: {0}")]
    CompilerDistribution(String),
    #[error("workspace argument conversion policy is already fixed")]
    ArgumentConversionPolicyFrozen,
    #[error("workspace source attachment {destination:?} from {origin:?} was invalidated")]
    SourceAttachmentInvalidated {
        destination: jai_base::WorkspaceSourceDestination,
        origin: Option<Box<jai_base::SourceOrigin>>,
    },
    #[doc(hidden)]
    #[error("workspace observation belongs to a different scope")]
    ObservationScopeMismatch,
}

#[derive(Clone, Debug)]
struct WorkspaceRecord {
    name: String,
    state: WorkspaceState,
    status: jai_comptime_protocol::CompilerWorkspaceStatus,
    options: crate::build_options::PublishedBuildOptions,
    argument_conversion_policy_selected: bool,
    sources: Vec<WorkspaceSource>,
    messages: Vec<WorkspaceMessage>,
    report_sources: Option<observations::ReportSources>,
    segments: Vec<inputs::data::DataSegmentRecord>,
    global_data: Vec<inputs::data::GlobalDataRecord>,
    link_search_paths: Vec<Vec<u8>>,
    terminal_message_reservation: usize,
    revisions: WorkspaceRecordRevisions,
}

/// The failure-bearing outcome transferred out of a destroyed workspace.
///
/// This retains only the handle and final failure bits; it does not retain the
/// workspace record or its resources.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetiredWorkspaceFailure {
    pub workspace: WorkspaceHandle,
    pub compiler_status_failed: bool,
    pub requested_product_failed: bool,
}

#[derive(Clone, Copy, Debug, Default)]
struct WorkspaceRecordRevisions {
    lifecycle: u64,
    status: u64,
    options_admission: u64,
    source_admission: u64,
    data_admission: u64,
    options: u64,
    sources: u64,
    messages: u64,
    segments: u64,
    global_data: u64,
    link_search_paths: u64,
    report_sources: u64,
}

impl PartialEq for WorkspaceRecord {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.state == other.state
            && self.status == other.status
            && self.options == other.options
            && self.argument_conversion_policy_selected == other.argument_conversion_policy_selected
            && self.sources == other.sources
            && self.messages == other.messages
            && self.report_sources == other.report_sources
            && self.segments == other.segments
            && self.global_data == other.global_data
            && self.link_search_paths == other.link_search_paths
            && self.terminal_message_reservation == other.terminal_message_reservation
    }
}

impl Eq for WorkspaceRecord {}

/// Deterministic public Compiler workspace table. Handles contain a slot and
/// generation; destruction never permits an old handle to address a new record.
#[derive(Debug, Default)]
pub struct WorkspaceStore {
    records: Vec<Option<WorkspaceRecord>>,
    generations: Vec<u64>,
    retired_failures: Vec<RetiredWorkspaceFailure>,
    next_message_sequence: u64,
    host: Option<WorkspaceHandle>,
    intercepts: Vec<InterceptRecord>,
    active_intercept: Option<InterceptHandle>,
    command_line_user: Vec<Vec<u8>>,
    command_line_system: Vec<Vec<u8>>,
    command_line_top_level: Vec<Vec<u8>>,
    source_base: Option<Vec<u8>>,
    revisions: WorkspaceStoreRevisions,
    observations: std::rc::Rc<std::cell::RefCell<observations::CompilerObservations>>,
    authority: publication::WorkspaceAuthority,
    committed_generation: u64,
}

impl Clone for WorkspaceStore {
    fn clone(&self) -> Self {
        let authority = publication::WorkspaceAuthority::new();
        let mut records = self.records.clone();
        for (slot, record) in records.iter_mut().enumerate() {
            if let Some(record) = record {
                for source in &mut record.sources {
                    source.input = jai_base::SourceAdmissionInput::Compiler(
                        jai_base::CompilerSourceInput::issue(
                            authority.identity(),
                            u32::try_from(slot).expect("workspace slot was already admitted"),
                            self.generations[slot],
                        ),
                    );
                }
            }
        }
        Self {
            records,
            generations: self.generations.clone(),
            retired_failures: self.retired_failures.clone(),
            next_message_sequence: self.next_message_sequence,
            host: self.host,
            intercepts: self.intercepts.clone(),
            active_intercept: self.active_intercept,
            command_line_user: self.command_line_user.clone(),
            command_line_system: self.command_line_system.clone(),
            command_line_top_level: self.command_line_top_level.clone(),
            source_base: self.source_base.clone(),
            revisions: self.revisions,
            observations: std::rc::Rc::clone(&self.observations),
            authority,
            committed_generation: self.committed_generation,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct WorkspaceStoreRevisions {
    host_workspace: u64,
    active_intercept: u64,
    command_line: u64,
    source_base: u64,
    intercepts: u64,
    report_source_catalog: u64,
}

/// Two stores are equal when they hold the same workspace state. Revision
/// stamps and commit generation track publication history, not that state.
impl PartialEq for WorkspaceStore {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            records,
            generations,
            retired_failures,
            next_message_sequence,
            host,
            intercepts,
            active_intercept,
            command_line_user,
            command_line_system,
            command_line_top_level,
            source_base,
            revisions: _,
            observations: _,
            authority: _,
            committed_generation: _,
        } = self;
        *records == other.records
            && *generations == other.generations
            && *retired_failures == other.retired_failures
            && *next_message_sequence == other.next_message_sequence
            && *host == other.host
            && *intercepts == other.intercepts
            && *active_intercept == other.active_intercept
            && *command_line_user == other.command_line_user
            && *command_line_system == other.command_line_system
            && *command_line_top_level == other.command_line_top_level
            && *source_base == other.source_base
    }
}

impl Eq for WorkspaceStore {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WorkspaceCreationRole {
    Child,
    Host,
    EnsureHost,
}

#[derive(Debug)]
pub(super) struct PreparedWorkspaceCreation {
    name: String,
    options: crate::build_options::PublishedBuildOptions,
    role: WorkspaceCreationRole,
    reads: WorkspaceReadSet,
}

pub(super) struct AdmittedWorkspaceCreation<'a> {
    store: &'a mut WorkspaceStore,
    handle: WorkspaceHandle,
    record: WorkspaceRecord,
    role: WorkspaceCreationRole,
    next_message_sequence: u64,
    host_revisions: Option<WorkspaceRevisionPlan>,
    commit_count: u64,
}

#[derive(Debug)]
pub(super) struct PreparedWorkspaceDestruction {
    handle: WorkspaceHandle,
}

pub(super) struct AdmittedWorkspaceDestruction<'a> {
    store: &'a mut WorkspaceStore,
    handle: WorkspaceHandle,
    active_after: Option<InterceptHandle>,
    next_generation: u64,
    retired_failure: Option<RetiredWorkspaceFailure>,
    revisions: WorkspaceRevisionPlan,
}

pub(super) struct WorkspaceCreationResult {
    pub(super) handle: WorkspaceHandle,
    pub(super) receipt: OperationCommitReceiptKind,
}

impl WorkspaceStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn initial_workspace_options() -> BuildOptions {
        let mut options = BuildOptions {
            do_output: true,
            output_flags: 1,
            ..BuildOptions::default()
        };
        // Standalone workspaces have no invocation to supply a target. The
        // generated schema defaults are fixed, not a compiler host selection.
        options.apply_frozen_target(&jai_semantic_model::FrozenTarget::default());
        options
    }

    /// Next sequence number for the global workspace message stream.
    pub fn next_message_sequence(&self) -> u64 {
        self.next_message_sequence
    }

    /// Monotonic identity of committed product writes. Cloning the store copies
    /// it; preparation-only reservations do not advance it. Structural
    /// [`PartialEq`] ignores it.
    pub fn committed_generation(&self) -> u64 {
        self.committed_generation
    }

    /// Stable identity of this workspace table, distinct from its local handles.
    pub fn identity(&self) -> u64 {
        self.authority.identity()
    }

    pub(crate) fn preflight_commits(&self, count: u64) -> Result<(), WorkspaceError> {
        self.committed_generation
            .checked_add(count)
            .ok_or(WorkspaceError::SequenceExhausted)?;
        Ok(())
    }

    fn record_phase_milestone(&self, handle: WorkspaceHandle) {
        if jai_telemetry::recording()
            && let Ok(record) = self.record(handle)
        {
            phase::record_transition(&record.name, record.state.phase());
        }
    }

    fn commit(&mut self) {
        self.committed_generation = self
            .committed_generation
            .checked_add(1)
            .expect("workspace committed generation space exhausted");
    }

    pub(super) fn prepare_workspace_creation(
        &self,
        name: impl Into<String>,
        role: WorkspaceCreationRole,
    ) -> Result<PreparedWorkspaceCreation, WorkspaceError> {
        let host = self.host();
        if role == WorkspaceCreationRole::EnsureHost
            && let Some(host) = host
        {
            return Err(WorkspaceError::InvalidHandle(host));
        }
        let mut read_owners = vec![WorkspaceRevisionOwner::HostWorkspace];
        let options = if let Some(host) = host {
            read_owners.push(WorkspaceRevisionOwner::Options(host));
            self.record(host)?.options.clone()
        } else {
            crate::build_options::PublishedBuildOptions::admit(Self::initial_workspace_options())?
        };
        let commit_count = match role {
            WorkspaceCreationRole::Child => 1,
            WorkspaceCreationRole::Host | WorkspaceCreationRole::EnsureHost => 2,
        };
        self.preflight_commits(commit_count)?;
        self.next_message_sequence
            .checked_add(1)
            .ok_or(WorkspaceError::SequenceExhausted)?;
        u32::try_from(self.records.len()).map_err(|_| WorkspaceError::SequenceExhausted)?;
        if role != WorkspaceCreationRole::Child {
            self.next_revision(WorkspaceRevisionOwner::HostWorkspace)?;
        }
        Ok(PreparedWorkspaceCreation {
            name: name.into(),
            options,
            role,
            reads: self.capture_read_set(read_owners)?,
        })
    }

    pub(super) fn prepare_workspace_destruction(
        &self,
        handle: WorkspaceHandle,
    ) -> Result<PreparedWorkspaceDestruction, WorkspaceError> {
        self.validate_live(handle)?;
        Ok(PreparedWorkspaceDestruction { handle })
    }

    /// Creation returns a child without changing any job's executing
    /// workspace; otherwise a workspace query's constant depends on job order.
    pub fn create(&mut self, name: impl Into<String>) -> Result<WorkspaceHandle, WorkspaceError> {
        let creation = self.prepare_workspace_creation(name, WorkspaceCreationRole::Child)?;
        Ok(creation.publish(self)?.handle)
    }

    /// Create and designate the workspace that owns the host compile-time
    /// invocation. Ordinary child workspace creation never changes this role.
    pub fn create_host(
        &mut self,
        name: impl Into<String>,
    ) -> Result<WorkspaceHandle, WorkspaceError> {
        let creation = self.prepare_workspace_creation(name, WorkspaceCreationRole::Host)?;
        Ok(creation.publish(self)?.handle)
    }

    /// The workspace that owns the host compile-time invocation. Child
    /// workspaces created by `#run,host` never replace this identity.
    pub fn host(&self) -> Option<WorkspaceHandle> {
        self.host.filter(|handle| self.is_live(*handle))
    }

    /// Lazily establish the host workspace for standalone semantic files that
    /// have not created their initial workspace through `SemanticWorkspace`.
    pub fn ensure_host(&mut self) -> Result<WorkspaceHandle, WorkspaceError> {
        if let Some(handle) = self.host() {
            return Ok(handle);
        }
        let creation = self
            .prepare_workspace_creation(FIRST_WORKSPACE_NAME, WorkspaceCreationRole::EnsureHost)?;
        Ok(creation.publish(self)?.handle)
    }

    /// Create the host/target pair for ordinary program analysis and return
    /// the program target. Its owner retains that handle as execution context.
    pub fn create_program_host_target(&mut self) -> Result<WorkspaceHandle, WorkspaceError> {
        self.create_host(FIRST_WORKSPACE_NAME)?;
        self.create(TARGET_PROGRAM_WORKSPACE_NAME)
    }

    /// Return live workspaces in stable slot order. The default build pump
    /// uses this snapshot to discover workspaces created by Jai build code
    /// without exposing the store's records or generation table.
    pub fn live_workspaces(&self) -> Vec<WorkspaceHandle> {
        self.records
            .iter()
            .enumerate()
            .filter_map(|(slot, record)| {
                record.as_ref().map(|_| WorkspaceHandle {
                    slot: slot as u32,
                    generation: self.generations[slot],
                })
            })
            .collect()
    }

    /// Failure outcomes transferred from destroyed workspace records. These
    /// immutable receipts remain scoped to their original handle generation.
    pub fn retired_workspace_failures(&self) -> &[RetiredWorkspaceFailure] {
        &self.retired_failures
    }

    /// Stable source-visible workspace identity.  The public handle is a
    /// positive slot number; generation validation remains owned by this
    /// store, so a destroyed handle cannot address a later workspace.
    pub fn public_handle(&self, handle: WorkspaceHandle) -> Result<i64, WorkspaceError> {
        self.validate_live(handle)?;
        i64::from(handle.slot)
            .checked_add(1)
            .ok_or(WorkspaceError::InvalidHandle(handle))
    }

    pub fn resolve_public_handle(
        &self,
        public_handle: i64,
    ) -> Result<WorkspaceHandle, WorkspaceError> {
        if public_handle <= 0 {
            return Err(WorkspaceError::InvalidHandle(INVALID_WORKSPACE));
        }
        let slot = u32::try_from(public_handle - 1)
            .map_err(|_| WorkspaceError::InvalidHandle(INVALID_WORKSPACE))?;
        let generation = *self
            .generations
            .get(slot as usize)
            .ok_or(WorkspaceError::InvalidHandle(INVALID_WORKSPACE))?;
        let handle = WorkspaceHandle { slot, generation };
        self.validate_live(handle)?;
        Ok(handle)
    }

    pub fn destroy(&mut self, handle: WorkspaceHandle) -> Result<(), WorkspaceError> {
        self.prepare_workspace_destruction(handle)?.publish(self)?;
        Ok(())
    }

    pub fn state(&self, handle: WorkspaceHandle) -> Result<WorkspaceState, WorkspaceError> {
        Ok(self.record(handle)?.state.clone())
    }

    pub fn phase(&self, handle: WorkspaceHandle) -> Result<WorkspacePhase, WorkspaceError> {
        Ok(self.record(handle)?.state.phase())
    }

    pub fn name(&self, handle: WorkspaceHandle) -> Result<&str, WorkspaceError> {
        Ok(&self.record(handle)?.name)
    }

    /// The directory a relative `add_build_file` path names a file in: the
    /// directory the compiler treats as its working directory.
    pub fn source_base(&self) -> Option<&[u8]> {
        self.source_base.as_deref()
    }

    pub fn set_source_base(&mut self, path: impl Into<Vec<u8>>) -> Result<(), WorkspaceError> {
        let revisions = self.plan_revision_updates([WorkspaceRevisionOwner::SourceBase])?;
        self.preflight_commits(1)?;
        self.source_base = Some(path.into());
        revisions.apply(self);
        self.commit();
        Ok(())
    }

    pub fn command_line_arguments(&self) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
        (
            self.command_line_user.clone(),
            self.command_line_system.clone(),
        )
    }

    pub fn top_level_command_line(&self) -> Vec<Vec<u8>> {
        self.command_line_top_level.clone()
    }

    pub fn set_command_line_arguments(
        &mut self,
        user: Vec<Vec<u8>>,
        system: Vec<Vec<u8>>,
        top_level: Vec<Vec<u8>>,
    ) -> Result<(), WorkspaceError> {
        self.prepare_command_line_update(user, system, top_level)?
            .publish(self)?;
        Ok(())
    }

    /// Set the compiler-level user channel inherited by subsequently created
    /// workspaces. It is intentionally a Build_Options field so the public
    /// Compiler API observes one source of truth.
    pub fn set_compile_time_command_line(
        &mut self,
        arguments: Vec<Vec<u8>>,
    ) -> Result<(), WorkspaceError> {
        let Some(host) = self.host() else {
            return Err(WorkspaceError::InvalidHandle(INVALID_WORKSPACE));
        };
        let mut options = self.options(host)?;
        options.compile_time_command_line = arguments;
        self.set_options(host, options)
    }

    fn is_live(&self, handle: WorkspaceHandle) -> bool {
        self.records
            .get(handle.slot as usize)
            .is_some_and(|record| record.is_some())
            && self.generations.get(handle.slot as usize) == Some(&handle.generation)
    }

    fn validate_live(&self, handle: WorkspaceHandle) -> Result<(), WorkspaceError> {
        if self
            .generations
            .get(handle.slot as usize)
            .is_some_and(|generation| *generation != handle.generation)
        {
            return Err(WorkspaceError::DestroyedWorkspace(handle));
        }
        if !self.is_live(handle) {
            return Err(WorkspaceError::InvalidHandle(handle));
        }
        Ok(())
    }

    fn record(&self, handle: WorkspaceHandle) -> Result<&WorkspaceRecord, WorkspaceError> {
        self.validate_live(handle)?;
        self.records[handle.slot as usize]
            .as_ref()
            .ok_or(WorkspaceError::InvalidHandle(handle))
    }

    fn record_mut(
        &mut self,
        handle: WorkspaceHandle,
    ) -> Result<&mut WorkspaceRecord, WorkspaceError> {
        self.validate_live(handle)?;
        self.records[handle.slot as usize]
            .as_mut()
            .ok_or(WorkspaceError::InvalidHandle(handle))
    }
}

impl PreparedWorkspaceCreation {
    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<WorkspaceCreationResult, WorkspaceError> {
        Ok(self.admit(store)?.apply())
    }

    fn admit<'a>(
        self,
        store: &'a mut WorkspaceStore,
    ) -> Result<AdmittedWorkspaceCreation<'a>, WorkspaceError> {
        self.reads.validate(store)?;
        let slot =
            u32::try_from(store.records.len()).map_err(|_| WorkspaceError::SequenceExhausted)?;
        let handle = WorkspaceHandle {
            slot,
            generation: 1,
        };
        let message_sequence = store.next_message_sequence;
        let next_message_sequence = message_sequence
            .checked_add(1)
            .ok_or(WorkspaceError::SequenceExhausted)?;
        let commit_count = match self.role {
            WorkspaceCreationRole::Child => 1,
            WorkspaceCreationRole::Host | WorkspaceCreationRole::EnsureHost => 2,
        };
        store.preflight_commits(commit_count)?;
        store
            .records
            .try_reserve(1)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        store
            .generations
            .try_reserve(1)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        let mut messages = Vec::new();
        messages
            .try_reserve_exact(1)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        let phase = WorkspacePhase::Created;
        messages.push(WorkspaceMessage::ordinary(
            message_sequence,
            handle,
            WorkspaceMessageKind::Phase,
            public_compilation_phase(phase).name().to_owned(),
            WorkspaceMessagePayload::Phase {
                phase,
                num_items_waiting_to_typecheck: 0,
                executable_name: self.options.output_executable_name.clone(),
                executable_write_failed: false,
                linker_exit_code: None,
                link: None,
            },
        ));
        let record = WorkspaceRecord {
            name: self.name,
            state: WorkspaceState::Created { target: None },
            status: jai_comptime_protocol::CompilerWorkspaceStatus::Ok,
            options: self.options,
            argument_conversion_policy_selected: false,
            sources: Vec::new(),
            messages,
            report_sources: None,
            segments: Vec::new(),
            global_data: Vec::new(),
            link_search_paths: Vec::new(),
            terminal_message_reservation: 0,
            revisions: WorkspaceRecordRevisions {
                messages: 1,
                ..WorkspaceRecordRevisions::default()
            },
        };
        let host_revisions = match self.role {
            WorkspaceCreationRole::Child => None,
            WorkspaceCreationRole::Host | WorkspaceCreationRole::EnsureHost => {
                Some(store.plan_revision_updates([WorkspaceRevisionOwner::HostWorkspace])?)
            },
        };
        Ok(AdmittedWorkspaceCreation {
            store,
            handle,
            record,
            role: self.role,
            next_message_sequence,
            host_revisions,
            commit_count,
        })
    }
}

impl AdmittedWorkspaceCreation<'_> {
    fn apply(self) -> WorkspaceCreationResult {
        let AdmittedWorkspaceCreation {
            store,
            handle,
            record,
            role,
            next_message_sequence,
            host_revisions,
            commit_count,
        } = self;
        store.records.push(Some(record));
        store.generations.push(handle.generation);
        store.next_message_sequence = next_message_sequence;
        match role {
            WorkspaceCreationRole::Child => {},
            WorkspaceCreationRole::Host | WorkspaceCreationRole::EnsureHost => {
                store.host = Some(handle);
            },
        }
        if let Some(revisions) = host_revisions {
            revisions.apply(store);
        }
        for _ in 0..commit_count {
            store.commit();
        }
        store.record_phase_milestone(handle);
        let receipt = match role {
            WorkspaceCreationRole::Child => OperationCommitReceiptKind::WorkspaceCreated(handle),
            WorkspaceCreationRole::Host | WorkspaceCreationRole::EnsureHost => {
                OperationCommitReceiptKind::HostWorkspaceEnsured(handle)
            },
        };
        WorkspaceCreationResult { handle, receipt }
    }
}

impl PreparedWorkspaceDestruction {
    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<WorkspaceHandle, WorkspaceError> {
        Ok(self.admit(store)?.apply())
    }

    fn admit<'a>(
        self,
        store: &'a mut WorkspaceStore,
    ) -> Result<AdmittedWorkspaceDestruction<'a>, WorkspaceError> {
        let handle = self.handle;
        store.validate_live(handle)?;
        store.preflight_commits(1)?;
        let record = store.record(handle)?;
        let compiler_status_failed =
            record.status == jai_comptime_protocol::CompilerWorkspaceStatus::Failed;
        let requested_product_failed = matches!(
            record.state.phase(),
            WorkspacePhase::Failed | WorkspacePhase::Cancelled
        ) && record.options.do_output
            && record.options.output_type != crate::OutputType::NO_OUTPUT;
        let retired_failure = (compiler_status_failed || requested_product_failed).then_some(
            RetiredWorkspaceFailure {
                workspace: handle,
                compiler_status_failed,
                requested_product_failed,
            },
        );
        if retired_failure.is_some() {
            store
                .retired_failures
                .try_reserve(1)
                .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        }

        let mut owners = Vec::new();
        let reserve = store
            .intercepts
            .len()
            .checked_add(4)
            .ok_or(WorkspaceError::SequenceExhausted)?;
        owners
            .try_reserve_exact(reserve)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        if store.host == Some(handle) {
            owners.push(WorkspaceRevisionOwner::HostWorkspace);
        }
        if store.record(handle)?.report_sources.is_some() {
            owners.push(WorkspaceRevisionOwner::ReportSourceCatalog);
        }
        let mut closes_intercepts = false;
        for (slot, intercept) in store.intercepts.iter().enumerate() {
            if intercept.workspace == handle && intercept.active {
                closes_intercepts = true;
                owners.push(WorkspaceRevisionOwner::Intercept(InterceptHandle {
                    workspace: handle,
                    slot: u32::try_from(slot).map_err(|_| WorkspaceError::SequenceExhausted)?,
                }));
            }
        }
        if closes_intercepts {
            owners.push(WorkspaceRevisionOwner::Intercepts);
        }
        let active_after = if let Some(active) = store.active_intercept
            && active.workspace == handle
        {
            let mut previous = store.intercepts[active.slot as usize].previous;
            let mut candidate = None;
            while let Some(intercept) = previous {
                let Some(record) = store
                    .intercepts
                    .get(intercept.slot as usize)
                    .filter(|record| record.workspace == intercept.workspace)
                else {
                    break;
                };
                if intercept.workspace != handle
                    && record.active
                    && store.is_live(intercept.workspace)
                {
                    candidate = Some(intercept);
                    break;
                }
                previous = record.previous;
            }
            candidate
        } else {
            store.active_intercept
        };
        if active_after != store.active_intercept {
            owners.push(WorkspaceRevisionOwner::ActiveIntercept);
        }
        let revisions = store.plan_revision_updates(owners)?;
        let next_generation = handle.generation.saturating_add(1);
        Ok(AdmittedWorkspaceDestruction {
            store,
            handle,
            active_after,
            next_generation,
            retired_failure,
            revisions,
        })
    }
}

impl AdmittedWorkspaceDestruction<'_> {
    fn apply(self) -> WorkspaceHandle {
        let AdmittedWorkspaceDestruction {
            store,
            handle,
            active_after,
            next_generation,
            retired_failure,
            revisions,
        } = self;
        for intercept in &mut store.intercepts {
            if intercept.workspace == handle {
                intercept.active = false;
            }
        }
        store.active_intercept = active_after;
        revisions.apply(store);
        if let Some(record) = &store.records[handle.slot as usize] {
            for segment in &record.segments {
                segment.authority.invalidate();
            }
            for data in &record.global_data {
                data.authority.invalidate();
            }
        }
        if let Some(retired_failure) = retired_failure {
            store.retired_failures.push(retired_failure);
        }
        store.records[handle.slot as usize] = None;
        store.generations[handle.slot as usize] = next_generation;
        if store.host == Some(handle) {
            store.host = None;
        }
        store.commit();
        handle
    }
}

#[cfg(test)]
pub(crate) mod test_helpers;
#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests;
