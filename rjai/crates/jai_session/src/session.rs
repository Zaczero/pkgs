//! A wave-quiescent coordinator for a build workspace and its targets.
//! Slots, source identities and body facets are append-only until native handoff.

mod data;
mod guest;
pub(crate) mod inspect;

use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use jai_base::{FileId, SourceOrigin, TextRange};
use jai_check::{FacetKey, ScopeFileId};
use jai_core::{DiagSeverity, SymId};
use jai_engine::{
    BuildOptions, CompilationPhase, CompilerReportMode, DeadCodeElimination, OutputType,
};
use jai_ir::Fragment;
use jai_semantic_model::{FrozenTarget, MetadataOwnerId, RuntimeStartupIntent};
use jai_vm::machine::{ActivationIdentity, DuringCompileBuildOptions};

use crate::build::{SessionRunner, absolute_path, host_path};
use crate::ctfe::{Comptime, RunWait};
use crate::scheduler::Map;
use crate::workspace::{BuildStringTarget, PhysicalSource, Workspace};
use crate::{CheckResult, NativeBuildPlanOutput, SessionConfig, SessionError, SessionStep};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkspaceId(NonZeroU32);

impl WorkspaceId {
    pub const BUILD: Self = Self(NonZeroU32::MIN);
    /// A transport ID is not a grant. Session operations check this slot.
    pub fn from_public_id(id: u32) -> Option<Self> {
        NonZeroU32::new(id).map(Self)
    }
    pub fn public_id(self) -> u32 {
        self.0.get()
    }
    fn index(self) -> usize {
        self.0.get() as usize - 1
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompilerMessage {
    File(FileId),
    ScopedFile {
        file: FileId,
        unit: ScopeFileId,
    },
    FailedImport {
        name: SymId,
        id: jai_check::MutatorId,
    },
    Import {
        unit: ScopeFileId,
        name: SymId,
        file: FileId,
        kind: jai_comptime_protocol::CompilerModuleType,
    },
    Typechecked {
        payload: Box<jai_comptime_protocol::CompilerMessagePayload>,
        facet: FacetKey,
        declaration: jai_check::DefId,
    },
    Phase(CompilationPhase),
    Error,
    Complete {
        success: bool,
    },
}

/// A detached request for the clean coordinator. Operations never borrow
/// guest memory or resume the interpreter that produced them.
pub enum SessionRequest {
    CreateWorkspace(Box<BuildOptions>),
    GetBuildOptions(WorkspaceId),
    /// Replace the complete options, not just fields differing from the schema
    /// defaults. Start from `GetBuildOptions` to preserve the admitted target.
    SetBuildOptions {
        workspace: WorkspaceId,
        options: Box<BuildOptions>,
    },
    SetBuildOptionsDuringCompile {
        workspace: WorkspaceId,
        options: DuringCompileBuildOptions,
    },
    AddBuildFile {
        workspace: WorkspaceId,
        path: PathBuf,
    },
    AddBuildString {
        workspace: WorkspaceId,
        bytes: Vec<u8>,
        /// When present, provenance must carry an external, owner-qualified
        /// parent rather than a local file number from the requesting run.
        origin: Option<SourceOrigin>,
    },
    BeginIntercept {
        activation: ActivationIdentity,
        workspace: WorkspaceId,
        flags: u64,
    },
    EndIntercept {
        activation: ActivationIdentity,
        workspace: WorkspaceId,
    },
    WaitForMessage(ActivationIdentity),
    ModifyProcedure {
        workspace: WorkspaceId,
        procedure: ProcedureBody,
        edit: Box<BodyEdit>,
    },
    Report {
        workspace: WorkspaceId,
        mode: CompilerReportMode,
        location: Option<(FileId, TextRange)>,
        message: String,
    },
}

/// The host services a request once. In particular, `Pending` is not a null
/// message: the outer VM coordinator must keep the original run suspended.
pub enum SessionReply {
    Unit,
    Workspace(WorkspaceId),
    BuildOptions(Box<BuildOptions>),
    Source(FileId),
    Message(MessagePoll),
    BodyRevision(u16),
    /// A fatal compiler_report was recorded; stop the requesting activation.
    Abort,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MessagePoll {
    Ready(CompilerMessage),
    Pending,
    Closed,
}

/// Live subscription results name the workspace that supplied the message
/// or that must advance before this activation can resume.
enum SubscriptionPoll {
    Ready(WorkspaceId, CompilerMessage),
    Pending(WorkspaceId),
    Closed,
}

/// An exact checked procedure revision issued by its workspace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcedureBody {
    owner: MetadataOwnerId,
    key: FacetKey,
}

impl ProcedureBody {
    pub fn revision(self) -> u16 {
        let FacetKey::Body(_, revision) = self.key else {
            unreachable!("issued body handle")
        };
        revision
    }
}

/// Same-workspace source custody for a replacement. It supplies code, not a
/// signature; the recipient's parameters and lexical environment check it.
pub struct BodyEdit {
    owner: MetadataOwnerId,
    file: ScopeFileId,
    fragment: Fragment,
}

struct Intercept {
    flags: jai_comptime_protocol::CompilerInterceptFlags,
    activation: Option<ActivationIdentity>,
    issued: Map<FileId, guest::IssuedSource>,
}

/// Guest creation supplies default options, not a request for a target.
/// Publishing options can request output before source admission locks the ABI.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkspaceInputs {
    Defaults,
    Configured,
    Source,
}

// Destruction cancels unfinished work. A completed failure belongs to the
// invocation, not to the guest's lease on the workspace or its messages.
enum WorkspaceSlot<'a> {
    Live(Box<LiveWorkspace<'a>>),
    Destroyed(Box<ClosedWorkspace>),
}

// Native registrations can outlive the workspace without retaining its
// scheduler, source table, or mutable compiler state.
struct ClosedWorkspace {
    identity: jai_vm::machine::WorkspaceIdentity,
    label: Option<jai_base::DiagnosticWorkspace>,
    failure: Option<ChildFailure>,
}

/// A diagnostic on the default host can stop its target without a guest
/// status change. The host already owns the failure and its report.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Handoff {
    Proceed,
    Cancel,
}

enum ChildFailure {
    Inspection {
        error: SessionError,
        acknowledged: bool,
    },
    Required(SessionError),
}

impl ChildFailure {
    /// Acknowledgement settles the inspection whether the publisher kept
    /// its report or already streamed it. It cannot excuse other failures.
    fn into_result(self) -> Result<Option<Box<CheckResult>>, SessionError> {
        match self {
            Self::Inspection {
                error: SessionError::Check(report),
                acknowledged: true,
            } => Ok(Some(report)),
            Self::Inspection {
                error: SessionError::Reported,
                acknowledged: true,
            } => Ok(None),
            Self::Inspection { error, .. } | Self::Required(error) => Err(error),
        }
    }
}

struct LiveWorkspace<'a> {
    data: data::WorkspaceData,
    runner: Option<SessionRunner>,
    // Delivery and custom-link failures can arrive after the runner is gone.
    closed_workspace: Option<jai_base::DiagnosticWorkspace>,
    // During intercepted native delivery the original scheduler has retired.
    // Keep only its settled world and an empty demand queue until handoff.
    reflection_runner: Option<Box<crate::scheduler::Runner<crate::workspace::Workspace>>>,
    // Only an observed checked frontier owns a table. Retain the immutable
    // projection through COMPLETE, not the workspace or its scheduler.
    observed_table: Option<jai_vm::machine::WorkspaceDescriptor>,
    // Selected descriptor roots of the current delivery wave only. These
    // belong to the VM coordinator, not to the scheduler's shared workspace.
    message_types: Option<Map<jai_intern::TypeId, jai_vm::machine::WorkspaceDescriptor>>,
    options: BuildOptions,
    status: jai_comptime_protocol::CompilerWorkspaceStatus,
    intercept: Option<Intercept>,
    pending: VecDeque<CompilerMessage>,
    phase: Option<CompilationPhase>,
    unopened_files: smallvec::SmallVec<[FileId; 2]>,
    waits_on: Option<WorkspaceId>,
    parked_intercepts: Map<jai_check::FacetKey, ActivationIdentity>,
    // Subscriptions, runners and descriptor waves can end before the last
    // use of a delivered message. Only admitted deliveries share this lease.
    messages: std::sync::Arc<jai_vm::machine::WorkspaceMessages>,
    next_message_sequence: u64,
    attachments: Map<u64, (ScopeFileId, bool)>,
    failure: Option<ChildFailure>,
    emitted: Option<EmittedTarget<'a>>,
    published: Option<PathBuf>,
    custom: Option<ExternalLink<'a>>,
    inputs: WorkspaceInputs,
    invocation_root: bool,
    warned_x64_backend: bool,
}

impl<'a> WorkspaceSlot<'a> {
    fn new(
        runner: SessionRunner,
        options: BuildOptions,
        inputs: WorkspaceInputs,
    ) -> Result<Self, SessionError> {
        Ok(Self::Live(Box::new(LiveWorkspace {
            data: data::WorkspaceData::new(&options)?,
            runner: Some(runner),
            closed_workspace: None,
            reflection_runner: None,
            observed_table: None,
            message_types: None,
            options,
            status: jai_comptime_protocol::CompilerWorkspaceStatus::Ok,
            intercept: None,
            pending: VecDeque::new(),
            phase: None,
            unopened_files: smallvec::SmallVec::new(),
            waits_on: None,
            parked_intercepts: Map::default(),
            messages: Default::default(),
            next_message_sequence: 1,
            attachments: Default::default(),
            failure: None,
            emitted: None,
            published: None,
            custom: None,
            inputs,
            invocation_root: false,
            warned_x64_backend: false,
        })))
    }

    // Borrow only the slots so callers can also use the VM or publisher.
    fn get_mut(
        slots: &mut [Self],
        id: WorkspaceId,
    ) -> Result<&mut LiveWorkspace<'a>, SessionError> {
        slots
            .get_mut(id.index())
            .and_then(Self::live_mut)
            .ok_or_else(unknown_workspace)
    }

    fn diagnostic_owner(
        &self,
        owner: jai_vm::machine::WorkspaceIdentity,
    ) -> Option<&jai_base::DiagnosticWorkspace> {
        match self {
            Self::Live(slot) if slot.data.identity() == owner => slot.diagnostic_label(),
            Self::Destroyed(slot) if slot.identity == owner => slot.label.as_ref(),
            _ => None,
        }
    }

    fn take_failure(&mut self) -> Option<ChildFailure> {
        match self {
            Self::Live(slot) => slot.failure.take(),
            Self::Destroyed(slot) => slot.failure.take(),
        }
    }

    fn live(&self) -> Option<&LiveWorkspace<'a>> {
        match self {
            Self::Live(workspace) => Some(workspace),
            Self::Destroyed(_) => None,
        }
    }

    fn live_mut(&mut self) -> Option<&mut LiveWorkspace<'a>> {
        match self {
            Self::Live(workspace) => Some(workspace),
            Self::Destroyed(_) => None,
        }
    }
}

impl LiveWorkspace<'_> {
    fn requests_output(&self) -> bool {
        self.inputs != WorkspaceInputs::Defaults
            && self.options.do_output
            && self.options.output_type != OutputType::NO_OUTPUT
    }

    /// Resolve an implicit entry after source selection, while intercepts can
    /// still observe and replace its checked body. Missing or ambiguous entries
    /// remain native handoff errors: source may still be added.
    fn demand_entry(&mut self) -> Result<bool, SessionError> {
        if self.options.commonly_propagated.dead_code_elimination != DeadCodeElimination::ALL
            || !self.requests_output()
            || !is_executable(self.options.output_type)
        {
            return Ok(false);
        }
        let entry = EntryRequest::new(&self.options, &self.data.target()?);
        let runner = self.runner_mut()?;
        let Ok(Some(key)) = runner.scheduler.workspace().program_entry(entry.name) else {
            return Ok(false);
        };
        Ok(runner.scheduler.demand_new(key))
    }

    fn set_status(&mut self, status: jai_comptime_protocol::CompilerWorkspaceStatus) {
        // Pre-handoff status cannot pre-acknowledge a later failed check.
        if let Some(ChildFailure::Inspection { acknowledged, .. }) = &mut self.failure {
            *acknowledged = status == jai_comptime_protocol::CompilerWorkspaceStatus::Ok;
        } else {
            self.status = status;
        }
    }

    fn complete(&mut self, result: Result<Handoff, ChildFailure>) {
        let success = matches!(result, Ok(Handoff::Proceed));
        self.reflection_runner = None;
        self.failure = result.err();
        if !success {
            self.publish(CompilerMessage::Error);
        }
        if self.published.is_some() {
            self.set_phase(CompilationPhase::PostWriteExecutable);
        }
        self.publish(CompilerMessage::Complete { success });
    }

    fn check_status(&self) -> Result<(), SessionError> {
        if self.status == jai_comptime_protocol::CompilerWorkspaceStatus::Failed {
            return Err(SessionError::Entry(
                "workspace marked failed by compiler_set_workspace_status".into(),
            ));
        }
        Ok(())
    }

    fn record_output(&mut self, path: PathBuf) {
        if let Some(name) = path.file_name() {
            self.options.output_executable_name = name.as_encoded_bytes().to_vec();
        }
        if let Some(parent) = path.parent() {
            self.options.output_path = parent.as_os_str().as_encoded_bytes().to_vec();
        }
        self.published = Some(path);
    }

    fn diagnostic_label(&self) -> Option<&jai_base::DiagnosticWorkspace> {
        if self.invocation_root {
            return None;
        }
        self.closed_workspace
            .as_ref()
            .or_else(|| self.runner.as_ref()?.diagnostic_workspace.as_ref())
    }

    fn runner_mut(&mut self) -> Result<&mut SessionRunner, SessionError> {
        self.runner
            .as_mut()
            .ok_or_else(|| SessionError::Entry("workspace source admission has closed".into()))
    }

    /// The logical status is reversible during checking. Only at handoff does
    /// a failed final status become a terminal diagnostic and prevent delivery.
    fn take_runner(&mut self) -> Result<SessionRunner, SessionError> {
        let mut runner = self
            .runner
            .take()
            .ok_or_else(|| SessionError::Entry("workspace already closed".into()))?;
        if self.invocation_root {
            runner.diagnostic_workspace = None;
        }
        self.closed_workspace = runner.diagnostic_workspace.clone();
        runner.end_intercept();
        if let Err(error) = self.check_status() {
            runner.scheduler.workspace_mut().compiler_report(
                None,
                DiagSeverity::Error,
                error.to_string(),
            )?;
        }
        Ok(runner)
    }

    fn admission_runner_mut(&mut self) -> Result<&mut SessionRunner, SessionError> {
        if self.phase == Some(CompilationPhase::PreWriteExecutable) {
            return Err(SessionError::Entry(
                "workspace source admission has closed".into(),
            ));
        }
        self.runner_mut()
    }

    fn publish(&mut self, message: CompilerMessage) {
        if self.intercept.is_some() {
            self.pending.push_back(message);
        }
    }

    fn admit_source(
        &mut self,
        add: impl FnOnce(&mut Workspace) -> Result<(FileId, FacetKey), SessionError>,
    ) -> Result<FileId, SessionError> {
        let file = self.admission_runner_mut()?.scheduler.admit(add)?;
        self.inputs = WorkspaceInputs::Source;
        self.reopen(None);
        if self.intercept.is_some() {
            self.publish(CompilerMessage::File(file));
        } else {
            self.unopened_files.push(file);
        }
        Ok(file)
    }

    fn reopen(&mut self, phase: Option<CompilationPhase>) {
        self.observed_table = None;
        self.phase = phase;
    }

    fn checked_frontier(&mut self, ctfe: &mut Comptime, polling: bool) -> Result<(), SessionError> {
        let signatures = self.intercept.as_ref().is_some_and(|sub| {
            sub.flags
                .contains(jai_comptime_protocol::CompilerInterceptFlags::PROCEDURE_SIGNATURES)
        });
        // Unlike the live stream, signatures describe a settled selection.
        // Give each preceding callback a chance to reopen the input. The
        // non-polling step API has no caller waiting between observations.
        let pause = signatures && polling;
        if pause && !self.pending.is_empty() {
            return Ok(());
        }
        if self.phase.is_none() {
            self.set_phase(CompilationPhase::AllSourceCodeParsed);
            if pause {
                return Ok(());
            }
        }
        if signatures {
            self.release_signatures(ctfe)?;
            if pause && !self.pending.is_empty() {
                return Ok(());
            }
        }
        self.set_phase(CompilationPhase::TypecheckedAllWeCan);
        Ok(())
    }

    fn set_phase(&mut self, phase: CompilationPhase) {
        self.phase = Some(phase);
        self.publish(CompilerMessage::Phase(phase));
    }
}

impl SessionRunner {
    fn has_errors(&self) -> bool {
        self.scheduler.has_errors() || self.scheduler.workspace().has_errors()
    }

    fn end_intercept(&mut self) {
        // Retry any remaining misses with admission closed, so ordinary
        // checking owns their final diagnostic, including notes and spans.
        for name in self.scheduler.workspace_mut().end_intercept() {
            self.scheduler
                .wake(jai_check::WaitTarget::InterceptName(name));
        }
    }
}

/// Custom builds identify the invocation by physical source. The generated
/// entry instead identifies one target with its own intercept call, even if a
/// plugin also builds or intercepts the same source.
enum InvocationRoot {
    Physical(PhysicalSource),
    DefaultEntry { file: FileId, stock_check: bool },
    DefaultTarget(WorkspaceId),
}

/// Flat owner of the metaprogram and target sessions. Its operations return
/// before another workspace starts; the VM is never stepped recursively.
/// Use [`Self::run_scoped`] when driving steps manually: dropping a session
/// releases its resources but cannot return a late callback error to the caller.
#[must_use = "run the session in a scope or finish it to observe callback outcomes"]
pub struct MultiWorkspaceSession<'a> {
    delivery: Option<&'a mut dyn TargetPublisher<'a>>,
    check_only: bool,
    root: Option<InvocationRoot>,
    workspaces: Vec<WorkspaceSlot<'a>>,
    intercepts_by_activation: Map<ActivationIdentity, VecDeque<WorkspaceId>>,
    config: SessionConfig,
    comptime: Comptime,
    live_waits: VecDeque<(WorkspaceId, RunWait)>,
}

// A suspended target transfers its one-shot product to the polling caller.
// The final child drain has no consumer for either suspension.
enum TargetProgress<'a> {
    Done,
    FailedInspection(Box<CheckResult>),
    Emitted(EmittedTarget<'a>),
    AwaitLink(ExternalLink<'a>),
}

pub enum TargetDelivery<'a> {
    Published(PathBuf),
    AwaitLink(ExternalLink<'a>),
}
/// A live target-specific link plan and the operation that validates its
/// result. Dropping it releases the preparation even on cancellation.
pub struct ExternalLink<'a> {
    pub inputs: jai_engine::LinkPlanPublication,
    /// Called only on a successful acknowledgment while publication is allowed.
    pub finish: Box<dyn FnOnce() -> Result<PathBuf, SessionError> + 'a>,
}

/// The default entry's intercepted target or, for a custom build, a workspace
/// that admitted the physical invocation source, has the root role.
#[derive(Clone)]
pub struct OutputWorkspace {
    pub name: String,
    pub id: WorkspaceId,
    pub invocation_root: bool,
}

/// The driver owns the private products across the guest's observation. Only
/// the one-shot handoff can link or publish them, using the final output options.
pub struct EmittedTarget<'a> {
    pub compiler_objects: Vec<Vec<u8>>,
    pub runtime_objects: Vec<Vec<u8>>,
    /// Final options and absolute library directories in registration order,
    /// including changes since target code was emitted.
    pub publish: Box<PublishTarget<'a>>,
}

type PublishTarget<'a> =
    dyn FnOnce(&BuildOptions, Vec<PathBuf>) -> Result<TargetDelivery<'a>, SessionError> + 'a;

/// A finished child workspace either delivers a native target (including its
/// check report) or just the report. Neither operation publishes an artifact.
pub trait TargetPublisher<'a>: Send {
    fn emit(
        &mut self,
        workspace: OutputWorkspace,
        options: &BuildOptions,
        native: NativeBuildPlanOutput,
    ) -> Result<EmittedTarget<'a>, SessionError>;

    /// Deliver standalone diagnostics, including acknowledged failed inspections.
    /// A reporting failure still fails the invocation.
    fn checked(&mut self, report: &CheckResult) -> Result<(), SessionError>;

    /// A failed child is observable before the guest decides whether to
    /// acknowledge it. Streaming consumers can render the failure now and
    /// return `SessionError::Reported` in place of its potentially large
    /// source snapshots. Otherwise retain the original error for handoff.
    /// A reporting error must be returned instead and cannot be acknowledged.
    /// Returning a termination transfers the original report to the publisher
    /// and stops the invocation without acknowledging the failed child.
    fn child_failed(
        &mut self,
        _workspace: Option<&jai_base::DiagnosticWorkspace>,
        error: SessionError,
    ) -> SessionError {
        error
    }
}

/// An artifact-only consumer has no stream for standalone observations.
impl<'a, F> TargetPublisher<'a> for F
where
    F: FnMut(
            OutputWorkspace,
            &BuildOptions,
            NativeBuildPlanOutput,
        ) -> Result<EmittedTarget<'a>, SessionError>
        + Send,
{
    fn emit(
        &mut self,
        workspace: OutputWorkspace,
        options: &BuildOptions,
        native: NativeBuildPlanOutput,
    ) -> Result<EmittedTarget<'a>, SessionError> {
        self(workspace, options, native)
    }

    fn checked(&mut self, _: &CheckResult) -> Result<(), SessionError> {
        Ok(())
    }
}

impl<'a> MultiWorkspaceSession<'a> {
    pub fn set_publisher(&mut self, publisher: &'a mut dyn TargetPublisher<'a>) {
        self.delivery = Some(publisher);
    }

    pub fn open(build_file: &Path, config: &SessionConfig) -> Result<Self, SessionError> {
        Self::open_file(build_file, config.clone())
    }

    fn open_file(build_file: &Path, mut config: SessionConfig) -> Result<Self, SessionError> {
        let options = config.initial_build_options();
        if config.arguments.source_files.is_none() {
            Arc::make_mut(&mut config.arguments).source_files =
                Some(vec![build_file.as_os_str().as_encoded_bytes().to_vec()]);
        }
        let invocation_path = if config.retain_run_root {
            config
                .arguments
                .source_files
                .as_ref()
                .and_then(|files| files.first())
                .map(|bytes| absolute_path(&host_path(bytes)?))
                .transpose()?
        } else {
            None
        };
        let invocation_source = invocation_path
            .as_deref()
            .map(PhysicalSource::open)
            .transpose()?
            .flatten();
        let selected = if let Some(path) = invocation_path {
            let entry = absolute_path(build_file)?;
            (path == entry)
                .then_some(invocation_source.as_ref())
                .flatten()
        } else {
            None
        };
        let runner = SessionRunner::open_with_source(build_file, &config, &options, selected)?;
        Self::from_runner(
            config,
            runner,
            options,
            invocation_source.map(InvocationRoot::Physical),
        )
    }

    fn open_default(
        source: Arc<[u8]>,
        mut config: SessionConfig,
        stock_check: bool,
    ) -> Result<Self, SessionError> {
        if config.arguments.source_files.is_none() {
            Arc::make_mut(&mut config.arguments).source_files = Some(Vec::new());
        }
        let options = config.initial_build_options();
        let path = Path::new("<default build>");
        let mut entry = None;
        let runner = SessionRunner::start(path, &config, &options, |workspace| {
            let mut roots = workspace.bootstrap(config.module_root_variable)?;
            let (file, root) = workspace.add_default_entry(path, source)?;
            entry = Some(InvocationRoot::DefaultEntry { file, stock_check });
            roots.push(root);
            workspace.add_extra_sources(&config.extra_sources, &mut roots)?;
            Ok(roots)
        })?;
        Self::from_runner(config, runner, options, entry)
    }

    fn from_runner(
        mut config: SessionConfig,
        runner: SessionRunner,
        options: BuildOptions,
        root: Option<InvocationRoot>,
    ) -> Result<Self, SessionError> {
        // Child workspaces inherit the settings, not the invocation's observer.
        config.automatic_check = None;
        config.check_unused = false;
        Ok(Self {
            delivery: None,
            check_only: false,
            root,
            workspaces: vec![WorkspaceSlot::new(
                runner,
                options,
                WorkspaceInputs::Source,
            )?],
            intercepts_by_activation: Map::default(),
            comptime: Comptime::new(&config),
            config,
            live_waits: VecDeque::new(),
        })
    }

    /// Create a child with the supplied target and options. `BuildOptions::default()`
    /// uses schema defaults, not the invocation target. To inherit the build
    /// workspace's settings, clone `self.build_options(WorkspaceId::BUILD)`'s value.
    pub fn create_workspace(&mut self, options: BuildOptions) -> Result<WorkspaceId, SessionError> {
        self.create_child(options, WorkspaceInputs::Configured)
    }

    fn create_child(
        &mut self,
        options: BuildOptions,
        inputs: WorkspaceInputs,
    ) -> Result<WorkspaceId, SessionError> {
        options.validate().map_err(invalid_options)?;
        self.add_workspace(self.config.clone(), options, inputs)
    }

    fn add_workspace(
        &mut self,
        config: SessionConfig,
        options: BuildOptions,
        inputs: WorkspaceInputs,
    ) -> Result<WorkspaceId, SessionError> {
        let id = u32::try_from(self.workspaces.len() + 1)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or_else(|| SessionError::Entry("workspace limit exceeded".into()))?;
        let runner = SessionRunner::empty(config, &options)?;
        self.workspaces
            .push(WorkspaceSlot::new(runner, options, inputs)?);
        Ok(WorkspaceId(id))
    }

    /// Current workspace configuration. Source admission freezes its target and import path.
    pub fn build_options(&self, id: WorkspaceId) -> Option<&BuildOptions> {
        self.slot(id).map(|slot| &slot.options)
    }

    pub fn add_build_file(&mut self, id: WorkspaceId, path: &Path) -> Result<FileId, SessionError> {
        let slot = WorkspaceSlot::get_mut(&mut self.workspaces, id)?;
        let file = slot.admit_source(|workspace| workspace.add_build_file(path))?;
        if !slot.invocation_root
            && let Some(InvocationRoot::Physical(source)) = &self.root
        {
            slot.invocation_root = slot
                .runner_mut()?
                .scheduler
                .workspace()
                .admitted_physical_source(file, source);
        }
        Ok(file)
    }

    pub fn add_build_string(
        &mut self,
        id: WorkspaceId,
        bytes: Vec<u8>,
    ) -> Result<FileId, SessionError> {
        self.add_build_string_origin(id, bytes, None, None)
    }

    fn add_build_string_origin(
        &mut self,
        id: WorkspaceId,
        bytes: Vec<u8>,
        origin: Option<SourceOrigin>,
        directory: Option<PathBuf>,
    ) -> Result<FileId, SessionError> {
        self.slot_mut(id)?.admit_source(|workspace| {
            workspace.add_build_string(bytes, origin, BuildStringTarget::Program { directory })
        })
    }

    fn set_build_options(
        &mut self,
        workspace: WorkspaceId,
        options: Box<BuildOptions>,
    ) -> Result<SessionReply, SessionError> {
        options.validate().map_err(invalid_options)?;
        let target = options.frozen_target().map_err(invalid_options)?;
        let slot = WorkspaceSlot::get_mut(&mut self.workspaces, workspace)?;
        if slot.emitted.is_some() {
            let mut next = slot.options.clone();
            next.output_executable_name
                .clone_from(&options.output_executable_name);
            next.output_path.clone_from(&options.output_path);
            next.additional_linker_arguments
                .clone_from(&options.additional_linker_arguments);
            next.do_output = options.do_output;
            next.commonly_propagated.write_added_strings =
                options.commonly_propagated.write_added_strings;
            if next != *options
                || runtime_definitions(&options, &target, None)
                    != runtime_definitions(&slot.options, &target, None)
            {
                return Err(SessionError::Entry(
                    "cannot change compilation inputs after target code emission".into(),
                ));
            }
            slot.options = *options;
            return Ok(SessionReply::Unit);
        }
        let fresh = slot.inputs != WorkspaceInputs::Source && slot.phase.is_none();
        let world = slot.runner_mut()?.scheduler.workspace();
        let retarget = *target.semantic() != world.target_spec();
        // Even a child without user source can yield an intercepted bootstrap
        // event before its first phase. The first wave freezes call policy.
        let can_bootstrap = fresh && world.argument_conversion_policy.is_none();
        let demand = options.commonly_propagated.dead_code_elimination;
        let demand_changed = demand != slot.options.commonly_propagated.dead_code_elimination;
        if demand_changed && !can_bootstrap {
            return Err(SessionError::Entry(
                "cannot change dead_code_elimination after source admission".into(),
            ));
        }
        let imports_changed = options.import_path != slot.options.import_path;
        if !can_bootstrap && (retarget || imports_changed) {
            return Err(SessionError::Entry(
                if retarget {
                    "cannot change target after source admission"
                } else {
                    "cannot change import_path after source admission"
                }
                .into(),
            ));
        }
        // Refresh the handler's Preload binding while the workspace is still
        // empty. Later trace changes affect emission, not imported source.
        let trace_changed =
            options.commonly_propagated.stack_trace != slot.options.commonly_propagated.stack_trace;
        if retarget || imports_changed || (can_bootstrap && trace_changed) {
            let mut config = self.config.clone();
            config.checks = slot.runner_mut()?.scheduler.workspace().checks;
            let mut next = SessionRunner::empty(config, &options)?;
            if let Some(intercept) = &slot.intercept {
                next.scheduler
                    .workspace_mut()
                    .begin_intercept(intercept.flags);
            }
            slot.data.set_options(&options)?;
            next.diagnostic_workspace = slot.runner_mut()?.diagnostic_workspace.take();
            slot.runner = Some(next);
        } else {
            let world = slot.runner_mut()?.scheduler.workspace();
            let definitions = runtime_definitions(&options, &target, Some(world));
            world.validate_runtime_definitions(definitions)?;
            slot.data.set_options(&options)?;
            let world = slot.runner_mut()?.scheduler.workspace_mut();
            if demand_changed {
                world.dead_code_elimination = demand;
            }
            world.stack_trace = options.commonly_propagated.stack_trace;
            world.maximum_polymorph_depth = options.commonly_propagated.maximum_polymorph_depth;
            world.runtime_definitions = definitions;
        }
        if slot.inputs == WorkspaceInputs::Defaults {
            slot.inputs = WorkspaceInputs::Configured;
        }
        slot.options = *options;
        Ok(SessionReply::Unit)
    }

    pub fn serve(&mut self, request: SessionRequest) -> Result<SessionReply, SessionError> {
        use SessionReply as Reply;
        use SessionRequest as Request;
        match request {
            Request::CreateWorkspace(options) => {
                self.create_workspace(*options).map(Reply::Workspace)
            },
            Request::GetBuildOptions(workspace) => self
                .build_options(workspace)
                .map(|options| Reply::BuildOptions(Box::new(options.clone())))
                .ok_or_else(unknown_workspace),
            Request::SetBuildOptions { workspace, options } => {
                self.set_build_options(workspace, options)
            },
            Request::SetBuildOptionsDuringCompile { workspace, options } => {
                let slot = self.slot_mut(workspace)?;
                let mut next = slot.options.clone();
                next.do_output = options.do_output;
                next.commonly_propagated.write_added_strings = options.write_added_strings;
                if !options.output_executable_name.is_empty() {
                    next.output_executable_name = options.output_executable_name;
                }
                if !options.output_path.is_empty() {
                    next.output_path = options.output_path;
                }
                next.additional_linker_arguments
                    .extend(options.append_linker_arguments);
                // Linker arguments can also select a direct entry point.
                self.set_build_options(workspace, Box::new(next))
            },
            Request::AddBuildFile { workspace, path } => {
                self.add_build_file(workspace, &path).map(Reply::Source)
            },
            Request::AddBuildString {
                workspace,
                bytes,
                origin,
            } => self
                .add_build_string_origin(workspace, bytes, origin, None)
                .map(Reply::Source),
            Request::BeginIntercept {
                activation,
                workspace,
                flags,
            } => self
                .start_intercept(workspace, flags, Some(activation))
                .map(|()| Reply::Unit),
            Request::EndIntercept {
                activation,
                workspace,
            } => {
                if self
                    .slot_mut(workspace)?
                    .intercept
                    .as_ref()
                    .and_then(|sub| sub.activation)
                    != Some(activation)
                {
                    return Err(SessionError::Entry(
                        "activation does not own this intercept".into(),
                    ));
                }
                self.end_intercept(workspace).map(|()| Reply::Unit)
            },
            Request::WaitForMessage(activation) => Ok(Reply::Message(
                match self.poll_subscriptions(activation, None)? {
                    SubscriptionPoll::Ready(_, message) => MessagePoll::Ready(message),
                    SubscriptionPoll::Pending(_) => MessagePoll::Pending,
                    SubscriptionPoll::Closed => MessagePoll::Closed,
                },
            )),
            Request::ModifyProcedure {
                workspace,
                procedure,
                edit,
            } => self
                .modify_procedure(workspace, procedure, *edit)
                .map(Reply::BodyRevision),
            Request::Report {
                workspace,
                mode,
                location,
                message,
            } => {
                let severity = match mode {
                    CompilerReportMode::Error | CompilerReportMode::ErrorContinuable => {
                        DiagSeverity::Error
                    },
                    CompilerReportMode::Warning => DiagSeverity::Warning,
                    CompilerReportMode::Info => DiagSeverity::Info,
                };
                self.slot_mut(workspace)?
                    .runner_mut()?
                    .scheduler
                    .workspace_mut()
                    .compiler_report(location, severity, message)?;
                Ok(if mode == CompilerReportMode::Error {
                    Reply::Abort
                } else {
                    Reply::Unit
                })
            },
        }
    }

    /// Advance each subscription at most once; a blocked sibling cannot prevent
    /// delivery, and a busy sibling cannot starve the next ready workspace.
    fn poll_subscriptions(
        &mut self,
        activation: ActivationIdentity,
        owner: Option<WorkspaceId>,
    ) -> Result<SubscriptionPoll, SessionError> {
        let count = self
            .intercepts_by_activation
            .get(&activation)
            .map_or(0, VecDeque::len);
        let mut pending = None;
        let mut blocked = false;
        for _ in 0..count {
            let subscriptions = self
                .intercepts_by_activation
                .get_mut(&activation)
                .expect("open subscriptions");
            let target = subscriptions[0];
            subscriptions.rotate_left(1);
            match self.poll_or_step_message(target)? {
                MessagePoll::Ready(message) => {
                    return Ok(SubscriptionPoll::Ready(target, message));
                },
                MessagePoll::Pending if owner.is_some_and(|id| self.wait_cycle(id, target)) => {
                    blocked = true
                },
                MessagePoll::Pending => pending = Some(target),
                MessagePoll::Closed => {},
            }
        }
        if let Some(target) = pending {
            Ok(SubscriptionPoll::Pending(target))
        } else if blocked {
            Err(SessionError::Entry(
                "compiler_wait_for_message would block its own workspace".into(),
            ))
        } else {
            Ok(SubscriptionPoll::Closed)
        }
    }

    /// Advance a watched workspace until its next observation. Completion is
    /// queued only after a no-output check or synchronous artifact publication.
    pub fn poll_or_step_message(&mut self, id: WorkspaceId) -> Result<MessagePoll, SessionError> {
        self.comptime.check_running()?;
        let slot = self.slot_mut(id)?;
        if slot.intercept.is_none() {
            return Ok(MessagePoll::Closed);
        }
        if let Some(message) = slot.pending.pop_front() {
            return Ok(MessagePoll::Ready(message));
        }
        // A delivery wave owns its projections until its pending messages
        // have been consumed. The VM replies already own what they use.
        slot.message_types = None;
        if slot.custom.take().is_some() {
            self.fail_child(
                id,
                SessionError::Entry("custom linker was not acknowledged".into()),
                false,
            )?;
        } else if slot.runner.is_none() && slot.emitted.is_none() {
            return Ok(MessagePoll::Closed);
        } else {
            // The guest may have changed the entry or enabled output while
            // consuming the checked wave. Demand only its final selection,
            // before native handoff closes source interception.
            if slot.phase == Some(CompilationPhase::TypecheckedAllWeCan) && slot.demand_entry()? {
                slot.reopen(Some(CompilationPhase::AllSourceCodeParsed));
            }
            match slot.phase {
                Some(CompilationPhase::AllTargetCodeBuilt) => {
                    slot.set_phase(CompilationPhase::PreWriteExecutable)
                },
                Some(CompilationPhase::TypecheckedAllWeCan) if !slot.requests_output() => {
                    // A no-output guest can still enable output at this boundary.
                    slot.set_phase(CompilationPhase::PreWriteExecutable);
                },
                Some(
                    CompilationPhase::TypecheckedAllWeCan | CompilationPhase::PreWriteExecutable,
                ) => {
                    let handoff = self.target_handoff(id)?;
                    let progress = self.finish_target(id, handoff);
                    let slot = self.slot_mut(id)?;
                    match progress {
                        Ok(TargetProgress::Done) => slot.complete(Ok(handoff)),
                        Ok(TargetProgress::FailedInspection(report)) => {
                            self.fail_child(id, SessionError::Check(report), true)?;
                        },
                        Ok(TargetProgress::Emitted(emitted)) => {
                            slot.emitted = Some(emitted);
                            if slot.phase == Some(CompilationPhase::PreWriteExecutable) {
                                // Output was enabled at the no-output boundary. Observe the
                                // new code, but don't replay PRE_WRITE or its guest effects.
                                slot.publish(CompilerMessage::Phase(
                                    CompilationPhase::AllTargetCodeBuilt,
                                ));
                            } else {
                                slot.set_phase(CompilationPhase::AllTargetCodeBuilt);
                            }
                        },
                        Ok(TargetProgress::AwaitLink(link)) => {
                            slot.custom = Some(link);
                            slot.set_phase(CompilationPhase::ReadyForCustomLinkCommand);
                        },
                        Err(error) => self.fail_child(id, error, false)?,
                    }
                },
                _ => {
                    self.step_wave(id, true)?;
                },
            }
        }
        Ok(self
            .next_message(id)
            .map_or(MessagePoll::Pending, MessagePoll::Ready))
    }

    fn child_error(&mut self, id: WorkspaceId, error: SessionError) -> SessionError {
        if matches!(error, SessionError::Reported) || error.is_terminal() {
            return error;
        }
        let Some(publisher) = &mut self.delivery else {
            return error;
        };
        let workspace = self.workspaces[id.index()]
            .live()
            .and_then(LiveWorkspace::diagnostic_label);
        let mut delivered = publisher.child_failed(workspace, error);
        if let SessionError::Terminated(stop) = &mut delivered {
            // The publisher owns the report, but its own exit(0) cannot
            // acknowledge the child failure that triggered delivery.
            stop.veto_success();
        }
        delivered
    }

    fn fail_child(
        &mut self,
        id: WorkspaceId,
        error: SessionError,
        inspection: bool,
    ) -> Result<(), SessionError> {
        let error = self.child_error(id, error);
        // Publication, custom link completion and reporting can themselves
        // stop the compilation. Never turn that stop into a child COMPLETE.
        if error.is_terminal() {
            return Err(error);
        }
        let failure =
            if inspection && matches!(error, SessionError::Check(_) | SessionError::Reported) {
                ChildFailure::Inspection {
                    error,
                    acknowledged: false,
                }
            } else {
                ChildFailure::Required(error)
            };
        self.slot_mut(id)?.complete(Err(failure));
        Ok(())
    }

    /// Recheck after each guest turn that can still prevent publication,
    /// including the acknowledgment of an external link. A late report
    /// cannot retract an already published artifact or its COMPLETE.
    fn target_handoff(&self, id: WorkspaceId) -> Result<Handoff, SessionError> {
        if matches!(self.root, Some(InvocationRoot::DefaultTarget(target)) if target == id)
            && self.has_errors(WorkspaceId::BUILD)?
        {
            return Ok(Handoff::Cancel);
        }
        Ok(Handoff::Proceed)
    }

    fn finish_target(
        &mut self,
        id: WorkspaceId,
        handoff: Handoff,
    ) -> Result<TargetProgress<'a>, SessionError> {
        if handoff == Handoff::Proceed {
            self.check_target_batch(id)?;
        }
        self.comptime.check_running()?;
        let check_only = self.check_only;
        let slot = self.slot_mut(id)?;
        let required = slot.requests_output();
        let emitted = if let Some(emitted) = slot.emitted.take() {
            emitted
        } else if handoff == Handoff::Cancel || check_only || !required {
            // Even when BUILD already failed, deliver the target's own diagnostics.
            let checked = slot.take_runner()?.finish()?;
            if !checked.is_ok() {
                return if required {
                    Err(SessionError::Check(Box::new(checked)))
                } else {
                    Ok(TargetProgress::FailedInspection(Box::new(checked)))
                };
            }
            if let Some(publisher) = &mut self.delivery {
                publisher.checked(&checked)?;
            }
            if required && handoff == Handoff::Proceed {
                return Err(SessionError::Entry(
                    "`jai check` cannot publish a child workspace; use `.NO_OUTPUT` for inspection"
                        .into(),
                ));
            }
            return Ok(TargetProgress::Done);
        } else {
            let native = self.native_plan(id)?;
            if let Err(mut error) = self.comptime.check_running() {
                // The plan now owns the last copy of the workspace report.
                error.retain_observation(native.checked);
                return Err(error);
            }
            let slot = WorkspaceSlot::get_mut(&mut self.workspaces, id)?;
            let workspace = OutputWorkspace {
                name: native
                    .checked
                    .workspace
                    .as_ref()
                    .map(|w| w.name.clone())
                    .unwrap_or_default(),
                id,
                invocation_root: slot.invocation_root,
            };
            let publisher = self.delivery.as_mut().ok_or_else(|| {
                SessionError::Entry("workspace requests output without a publisher".into())
            })?;
            let emitted = publisher.emit(workspace, &slot.options, native)?;
            if slot.intercept.is_some() {
                return Ok(TargetProgress::Emitted(emitted));
            }
            emitted
        };
        self.comptime.check_running()?;
        let slot = self.slot_mut(id)?;
        slot.reflection_runner = None;
        slot.check_status()?;
        if handoff == Handoff::Cancel || !slot.requests_output() {
            return Ok(TargetProgress::Done);
        }
        if slot.options.commonly_propagated.use_custom_link_command && slot.intercept.is_none() {
            return Err(SessionError::Entry(
                "custom linking needs an active intercept".into(),
            ));
        }
        match (emitted.publish)(&slot.options, slot.data.link_search_paths()?)? {
            TargetDelivery::Published(path) => {
                slot.record_output(path);
                Ok(TargetProgress::Done)
            },
            TargetDelivery::AwaitLink(link) => Ok(TargetProgress::AwaitLink(link)),
        }
    }

    fn complete_link(&mut self, id: WorkspaceId, code: i32) -> Result<(), SessionError> {
        let handoff = self.target_handoff(id)?;
        let slot = self.slot_mut(id)?;
        let pending = slot
            .custom
            .take()
            .ok_or_else(|| SessionError::Entry("workspace has no pending custom link".into()))?;
        let result = match (slot.check_status(), code) {
            (Ok(()), 0) if handoff == Handoff::Proceed => {
                (pending.finish)().map(|path| slot.record_output(path))
            },
            (status, 0) => status,
            (status, code) => {
                let mut message = format!("custom linker exited with status {code}");
                if let Err(error) = status {
                    message.push_str("; ");
                    message.push_str(&error.to_string());
                }
                Err(SessionError::Entry(message))
            },
        };
        match result {
            Ok(()) => slot.complete(Ok(handoff)),
            Err(error) => self.fail_child(id, error, false)?,
        }
        Ok(())
    }

    /// Start a forward-only intercept. Payload filtering flags are retained
    /// for declaration messages; file and phase messages do not use them.
    pub fn begin_intercept(&mut self, id: WorkspaceId, flags: u64) -> Result<(), SessionError> {
        self.start_intercept(id, flags, None)
    }

    fn start_intercept(
        &mut self,
        id: WorkspaceId,
        flags: u64,
        activation: Option<ActivationIdentity>,
    ) -> Result<(), SessionError> {
        let slot = self.slot_mut(id)?;
        if slot.intercept.is_some() {
            return Err(SessionError::Entry("workspace already intercepted".into()));
        }
        let flags = jai_comptime_protocol::CompilerInterceptFlags::from_bits_retain(flags);
        slot.runner_mut()?
            .scheduler
            .workspace_mut()
            .begin_intercept(flags);
        slot.intercept = Some(Intercept {
            activation,
            flags,
            issued: Map::default(),
        });
        slot.pending
            .extend(slot.unopened_files.drain(..).map(CompilerMessage::File));
        if let Some(activation) = activation {
            self.intercepts_by_activation
                .entry(activation)
                .or_default()
                .push_back(id);
        }
        Ok(())
    }

    pub fn end_intercept(&mut self, id: WorkspaceId) -> Result<(), SessionError> {
        let slot = self.slot_mut(id)?;
        let closed = slot.intercept.take();
        slot.reflection_runner = None;
        if let Some(runner) = &mut slot.runner {
            runner.end_intercept();
        }
        slot.pending.clear();
        slot.message_types = None;
        if let Some(activation) = closed.and_then(|intercept| intercept.activation) {
            let subscriptions = self
                .intercepts_by_activation
                .get_mut(&activation)
                .expect("owned subscription");
            subscriptions.retain(|&target| target != id);
            if subscriptions.is_empty() {
                self.intercepts_by_activation.remove(&activation);
            }
        }
        Ok(())
    }

    pub fn next_message(&mut self, id: WorkspaceId) -> Option<CompilerMessage> {
        self.slot_mut(id).ok()?.pending.pop_front()
    }

    /// Run one wave-quiescent step on the configured compiler stack.
    /// A callback interruption is provisional until [`Self::run_scoped`] or
    /// [`Self::finish`] retires native work and returns its diagnostic or exit.
    pub fn step(&mut self, id: WorkspaceId) -> Result<SessionStep, SessionError> {
        jai_base::assert_stack_floor_configured();
        self.comptime.check_running()?;
        self.slot_mut(id)?;
        if let Some((owner, request)) = self.live_waits.pop_front() {
            self.service_guest(owner, request)?;
            self.comptime.check_running()?;
            return Ok(SessionStep::Yielded);
        }
        self.step_wave(id, false)
    }

    fn step_wave(&mut self, id: WorkspaceId, polling: bool) -> Result<SessionStep, SessionError> {
        jai_base::assert_stack_floor_configured();
        let slot = WorkspaceSlot::get_mut(&mut self.workspaces, id)?;
        if let Some(runner) = &mut slot.runner {
            if runner.scheduler.vm_parked() {
                return Ok(SessionStep::Yielded);
            }
            runner.scheduler.expire_import();
        }
        if slot.phase == Some(CompilationPhase::PreWriteExecutable) {
            slot.runner_mut()?;
            return Ok(SessionStep::Quiescent);
        }
        // The guest may configure a fresh child until the first checking wave.
        // Reopening source never invalidates already checked calls.
        if let Some(runner) = &mut slot.runner {
            let world = runner.scheduler.workspace_mut();
            if world.argument_conversion_policy.is_none() {
                world.argument_conversion_policy =
                    Some(slot.data.select_argument_conversion_policy()?);
            }
        }
        slot.unopened_files.clear();
        self.comptime.workspace = Some(slot.data.identity());
        let runner = slot.runner_mut()?;
        self.comptime.yield_workspace = true;
        let result = self.comptime.step(&mut runner.scheduler);
        self.comptime.yield_workspace = false;
        let result = result.nonterminal()?;
        let drained = runner.scheduler.workspace_mut().take_intercept_events();
        let request = runner.scheduler.take_vm_wait();
        if let Some(events) = drained {
            // The map covers the selected TYPECHECKED messages already
            // queued, not the scheduler's quiescent steps or other events.
            // Only a new checked delivery adds roots to that selection.
            if events
                .iter()
                .any(|event| matches!(event, CompilerMessage::Typechecked { .. }))
            {
                slot.message_types = None;
            }
            slot.pending.extend(events);
        }
        if let Some(request) = request {
            self.live_waits.push_back((id, request));
            return Ok(SessionStep::Yielded);
        }
        let result = if result == SessionStep::Quiescent && slot.demand_entry()? {
            SessionStep::Yielded
        } else {
            result
        };
        if result == SessionStep::Quiescent
            && slot.phase != Some(CompilationPhase::TypecheckedAllWeCan)
        {
            slot.checked_frontier(&mut self.comptime, polling)?;
        }
        let mut closed = Vec::new();
        if !slot.parked_intercepts.is_empty() {
            use crate::scheduler::Executor;
            let world = slot
                .runner
                .as_ref()
                .expect("active runner")
                .scheduler
                .workspace();
            slot.parked_intercepts.retain(|key, activation| {
                if world.facets().get(*key).is_some() {
                    closed.push(*activation);
                    return false;
                }
                true
            });
        }
        for activation in closed {
            while let Some(target) = self
                .intercepts_by_activation
                .get(&activation)
                .and_then(|set| set.front().copied())
            {
                self.end_intercept(target)?;
            }
        }
        Ok(if result == SessionStep::HostWait {
            SessionStep::Yielded
        } else {
            result
        })
    }

    /// Drain checking obligations. Diagnostics are retained for preparation;
    /// quiescence alone does not mean checking succeeded. Propagate errors
    /// inside [`Self::run_scoped`] to include the final callback outcome.
    pub fn check_to_quiescence(&mut self, id: WorkspaceId) -> Result<(), SessionError> {
        while self.step(id)? == SessionStep::Yielded {}
        Ok(())
    }

    /// Retire the shared VM after the last workspace. Reaching a quiescent
    /// frontier or preparing a child plan doesn't discharge this obligation.
    pub fn finish(mut self) -> Result<(), SessionError> {
        let result = self.comptime.check_running();
        self.settle(result, |_| None)
    }

    /// Drive manual workspace operations and retire callbacks on both
    /// success and error. The last step alone cannot observe callbacks that
    /// complete while the session is closing. Run on the compiler stack.
    /// If retirement interrupts a successful operation, `checked` recovers
    /// its undelivered report (e.g. `|plan| Some(plan.checked)`). Use
    /// `|_| None` only for results with no outstanding diagnostics.
    pub fn run_scoped<T>(
        mut self,
        work: impl FnOnce(&mut Self) -> Result<T, SessionError>,
        checked: impl FnOnce(T) -> Option<CheckResult>,
    ) -> Result<T, SessionError> {
        let result = work(&mut self);
        self.settle(result, checked)
    }

    fn settle<T>(
        &mut self,
        result: Result<T, SessionError>,
        checked: impl FnOnce(T) -> Option<CheckResult>,
    ) -> Result<T, SessionError> {
        self.comptime
            .retire(
                result,
                |owner| {
                    self.workspaces
                        .iter()
                        .find_map(|slot| slot.diagnostic_owner(owner))
                        .cloned()
                },
                checked,
            )
            .map_err(|mut error| {
                if let SessionError::Terminated(stop) = &mut error {
                    // Do not drain siblings or re-enter the terminating guest.
                    for slot in &mut self.workspaces {
                        if let Some(failure) = slot.take_failure() {
                            match failure.into_result() {
                                Ok(Some(report)) => stop.retain_observation(*report),
                                Ok(None) => {},
                                Err(error) => stop.retain_failure(error),
                            }
                        }
                        if let Some(runner) = slot.live_mut().and_then(|slot| slot.runner.take()) {
                            stop.retain_observation(runner.into_report().1);
                        }
                    }
                }
                error
            })
    }

    /// Observe the direct program once, before native preparation. The host
    /// guest gets a finite batch, not control of publication. Keeping the
    /// original runner matters for scripts, argument views and `jai check`.
    pub(crate) fn check_program(&mut self) -> Result<(), SessionError> {
        let id = WorkspaceId::BUILD;
        if self
            .slot_mut(id)?
            .runner_mut()?
            .scheduler
            .workspace_mut()
            .take_live_check()
        {
            self.observe_program(crate::checks::AutomaticCheck::Replacement)?;
            // An observer can fail before it reaches its wait loop, or leave
            // missed lookups to settle after closing its intercept.
            return self.check_to_quiescence(id);
        }
        self.check_to_quiescence(id)?;
        self.check_target_batch(id)
    }

    /// Drain the stock observer only once, after plugins have finished adding
    /// source. The build guest remains parked in its own session; none of its
    /// requests, message handles or flags are shared with the observer.
    fn check_target_batch(&mut self, id: WorkspaceId) -> Result<(), SessionError> {
        let slot = WorkspaceSlot::get_mut(&mut self.workspaces, id)?;
        let Some(runner) = &mut slot.runner else {
            return Ok(());
        };
        // The normal handoff owns target errors. Do not start a second
        // compiler or report checks on a partial program after a failure.
        if slot.status == jai_comptime_protocol::CompilerWorkspaceStatus::Failed
            || runner.has_errors()
        {
            return Ok(());
        }
        let Some((kind, events)) = runner.scheduler.workspace_mut().take_check_events() else {
            return Ok(());
        };
        if events.is_empty() {
            return Ok(());
        }
        if id == WorkspaceId::BUILD {
            return self.check_batch(kind, events);
        }
        let runner = slot.runner.take().expect("quiescent target");
        let mut isolated =
            Self::from_runner(self.config.clone(), runner, slot.options.clone(), None)?;
        let result = isolated.check_batch(kind, events);
        let result = isolated.settle(result, |_| None);
        slot.runner = isolated.slot_mut(WorkspaceId::BUILD)?.runner.take();
        result
    }

    fn check_batch(
        &mut self,
        kind: crate::checks::AutomaticCheck,
        events: Vec<CompilerMessage>,
    ) -> Result<(), SessionError> {
        let slot = self.slot_mut(WorkspaceId::BUILD)?;
        slot.pending.extend(events);
        slot.pending.push_back(CompilerMessage::Phase(
            CompilationPhase::TypecheckedAllWeCan,
        ));
        self.observe_program(kind)
    }

    fn observe_program(&mut self, kind: crate::checks::AutomaticCheck) -> Result<(), SessionError> {
        let id = WorkspaceId::BUILD;
        let mut host = self.config.clone();
        host.target = crate::Target::HOST;
        host.eager_modules = false;
        if kind == crate::checks::AutomaticCheck::Stock {
            // Project dependencies (including Basic) are not dependencies
            // of the tool. A replacement Check uses normal import lookup.
            host.module_dirs = host.module_dirs.pop().into_iter().collect();
        }
        let options = host.initial_build_options();
        let observer = self.add_workspace(host, options, WorkspaceInputs::Source)?;
        let source = format!(
            "{}\n#run observe_program({});",
            include_str!("session/observe.jai"),
            id.public_id()
        );
        self.slot_mut(observer)?
            .admit_source(|workspace| workspace.add_check_observer(source.into_bytes()))?;
        let result = self.finish_check(observer)?;
        let world = self.slot_mut(id)?.runner_mut()?.scheduler.workspace_mut();
        world.accept_check_reports(&result);
        Ok(())
    }

    /// Diagnostics on a still-open workspace, including failures from the
    /// parked guest's coordinator task after it is resumed.
    pub(crate) fn finish_check(&mut self, id: WorkspaceId) -> Result<CheckResult, SessionError> {
        self.check_to_quiescence(id)?;
        let runner = self.slot_mut(id)?.take_runner()?;
        runner.finish()
    }

    pub fn diagnostics(
        &self,
        id: WorkspaceId,
    ) -> Result<impl Iterator<Item = &jai_core::Diag>, SessionError> {
        let slot = self.slot(id).ok_or_else(unknown_workspace)?;
        let runner = slot
            .runner
            .as_ref()
            .ok_or_else(|| SessionError::Entry("workspace already prepared".into()))?;
        let mut budget = crate::diagnostics::ErrorBudget::default();
        Ok(runner
            .scheduler
            .workspace()
            .diagnostics()
            .iter()
            .chain(runner.scheduler.diagnostics())
            .filter(move |diag| budget.admit(diag)))
    }

    pub fn has_errors(&self, id: WorkspaceId) -> Result<bool, SessionError> {
        let slot = self.slot(id).ok_or_else(unknown_workspace)?;
        let runner = slot
            .runner
            .as_ref()
            .ok_or_else(|| SessionError::Entry("workspace already prepared".into()))?;
        Ok(runner.has_errors())
    }

    pub fn procedure_body(&self, id: WorkspaceId, name: &str) -> Option<ProcedureBody> {
        let slot = self.slot(id)?;
        if slot.phase != Some(CompilationPhase::TypecheckedAllWeCan) {
            return None;
        }
        let workspace = slot.runner.as_ref()?.scheduler.workspace();
        Some(ProcedureBody {
            owner: workspace.metadata_owner(),
            key: workspace.checked_procedure(SymId::intern(name))?,
        })
    }

    /// Capture an authored, checked source body for a same-workspace edit.
    pub fn capture_body(&self, id: WorkspaceId, body: ProcedureBody) -> Option<BodyEdit> {
        let workspace = self.slot(id)?.runner.as_ref()?.scheduler.workspace();
        if workspace.metadata_owner() != body.owner {
            return None;
        }
        let (file, fragment) = workspace.capture_authored_body(body.key)?;
        Some(BodyEdit {
            owner: body.owner,
            file,
            fragment,
        })
    }

    pub fn modify_procedure(
        &mut self,
        id: WorkspaceId,
        procedure: ProcedureBody,
        edit: BodyEdit,
    ) -> Result<u16, SessionError> {
        let slot = self.slot_mut(id)?;
        let revision = slot.admission_runner_mut()?.scheduler.admit(|workspace| {
            if procedure.owner != workspace.metadata_owner() || edit.owner != procedure.owner {
                return Err(SessionError::Entry(
                    "body edit does not belong to this workspace".into(),
                ));
            }
            workspace.apply_body_edit(procedure.key, edit.file, edit.fragment)
        })?;
        // The edit schedules checking, not another authored parse pass.
        slot.reopen(Some(CompilationPhase::AllSourceCodeParsed));
        Ok(revision)
    }

    /// Irreversibly close the source side of a checked target and prepare its
    /// exact native product. Backend emission/publication belongs to the caller.
    pub fn prepare_native(
        &mut self,
        id: WorkspaceId,
    ) -> Result<NativeBuildPlanOutput, SessionError> {
        self.comptime.check_running()?;
        if self.slot_mut(id)?.phase != Some(CompilationPhase::PreWriteExecutable) {
            self.check_to_quiescence(id)?;
            self.slot_mut(id)?
                .set_phase(CompilationPhase::PreWriteExecutable);
        }
        let mut plan = self.native_plan(id)?;
        plan.search_paths = self.slot_mut(id)?.data.link_search_paths()?;
        Ok(plan)
    }

    fn native_parts(
        &mut self,
        id: WorkspaceId,
    ) -> Result<(crate::workspace::Workspace, NativeBuildPlanOutput), SessionError> {
        let slot = WorkspaceSlot::get_mut(&mut self.workspaces, id)?;
        let runner = slot.take_runner()?;
        let data = slot.data.capture()?;
        self.comptime.workspace = Some(slot.data.identity());
        let target = slot.data.target()?;
        let entry = is_executable(slot.options.output_type)
            .then(|| EntryRequest::new(&slot.options, &target));
        runner.prepare_native(&mut self.comptime, target, &slot.options, entry, data)
    }

    fn native_plan(&mut self, id: WorkspaceId) -> Result<NativeBuildPlanOutput, SessionError> {
        let (world, native) = self.native_parts(id)?;
        let slot = self.slot_mut(id)?;
        if slot.intercept.is_some() && slot.observed_table.is_none() {
            // No roots: the checked facets already exist, and a first query
            // after code generation alone may request the reflection ABI.
            slot.reflection_runner = Some(Box::new(crate::scheduler::Runner::new(
                world,
                [],
                1,
                crate::TimingMode::Off,
                false,
                None,
            )));
        }
        Ok(native)
    }

    // Reading settled outcomes never runs a child. In particular a failed
    // inspection must not cause earlier, unwatched products to be published.
    fn completed_children(&mut self) -> Result<(), SessionError> {
        for child in self.workspaces.iter_mut().skip(1) {
            if let Some(failure) = child.take_failure()
                && let Some(report) = failure.into_result()?
                && let Some(publisher) = &mut self.delivery
            {
                publisher.checked(&report)?;
            }
        }
        Ok(())
    }

    fn finish_children(&mut self) -> Result<(), SessionError> {
        self.completed_children()?;
        let mut index = 1;
        while index < self.workspaces.len() {
            let id =
                WorkspaceId::from_public_id((index + 1) as u32).ok_or_else(unknown_workspace)?;
            index += 1;
            self.finish_child(id)
                .map_err(|error| self.child_error(id, error))?;
        }
        // The drain can itself execute build code that watches another child.
        self.completed_children()
    }

    fn finish_child(&mut self, id: WorkspaceId) -> Result<(), SessionError> {
        let Some(slot) = self.slot(id) else {
            return Ok(());
        };
        if slot.custom.is_some() {
            return Err(SessionError::Entry(
                "custom linker was not acknowledged".into(),
            ));
        }
        if slot.runner.is_some() {
            self.check_to_quiescence(id)?;
        } else if slot.emitted.is_none() {
            return Ok(());
        }
        // The build runner finished successfully before this drain.
        match self.finish_target(id, Handoff::Proceed)? {
            TargetProgress::Done => Ok(()),
            TargetProgress::FailedInspection(report) => Err(SessionError::Check(report)),
            TargetProgress::Emitted(_) => Err(SessionError::Entry(
                "workspace still awaiting output publication".into(),
            )),
            TargetProgress::AwaitLink(_) => Err(SessionError::Entry(
                "custom linker was not acknowledged".into(),
            )),
        }
    }

    /// BUILD was checked before a child stopped the invocation. After a
    /// terminal stop transfer the report rather than re-entering the publisher.
    fn child_stop(&mut self, mut error: SessionError, checked: CheckResult) -> SessionError {
        if let SessionError::Terminated(stop) = &mut error {
            stop.retain_observation(checked);
        } else if !checked.diagnostics().is_empty()
            && let Some(publisher) = &mut self.delivery
            && let Err(mut delivery) = publisher.checked(&checked)
        {
            if let SessionError::Terminated(stop) = &mut delivery {
                stop.retain_failure(error);
            }
            return delivery;
        }
        error
    }

    fn slot(&self, id: WorkspaceId) -> Option<&LiveWorkspace<'a>> {
        self.workspaces.get(id.index())?.live()
    }

    fn slot_mut(&mut self, id: WorkspaceId) -> Result<&mut LiveWorkspace<'a>, SessionError> {
        WorkspaceSlot::get_mut(&mut self.workspaces, id)
    }
}

pub enum NativeBuildOutcome {
    /// Checked successfully, with no executable to publish or run.
    NoOutput(CheckResult),
    Native {
        plan: Box<NativeBuildPlanOutput>,
        options: Box<BuildOptions>,
    },
}

/// A direct linker request and the procedure name it refers to must agree
/// across Runtime_Support parameter binding and final native root selection.
#[derive(Clone, Copy)]
pub(crate) struct EntryRequest {
    pub name: SymId,
    pub startup: RuntimeStartupIntent,
}

impl EntryRequest {
    fn new(options: &BuildOptions, target: &FrozenTarget) -> Self {
        let name = options.entry_point_name.trim();
        Self {
            name: if name.is_empty() {
                SymId::MAIN
            } else {
                SymId::intern(name)
            },
            startup: jai_semantic_model::runtime_startup_intent(
                target,
                name,
                &options.additional_linker_arguments,
            ),
        }
    }
}

/// `do_output` can suspend publication after checking. It does not change the
/// program being checked or the set of runtime definitions it needs.
pub(crate) fn runtime_definitions(
    options: &BuildOptions,
    target: &jai_semantic_model::FrozenTarget,
    active: Option<&crate::workspace::Workspace>,
) -> jai_semantic_model::RuntimeDefinitionInputs {
    // An inspection starts without a hosted entry. Switching an active program
    // to NO_OUTPUT suppresses publication, not a branch already taken by its
    // runtime. Explicit omission and direct-entry requests still apply below.
    let program = is_executable(options.output_type)
        || (options.output_type == OutputType::NO_OUTPUT
            && active.is_some_and(|world| world.has_bound_system_entry()));
    let startup = program.then(|| EntryRequest::new(options, target).startup);
    let common = &options.commonly_propagated;
    // A deliberately empty entry name requests no startup family
    // (e.g. bootloaders). A normal object or library still supplies init.
    let omitted = common.runtime_support_definitions == jai_engine::RuntimeSupportDefinitions::OMIT
        || options.entry_point_name.trim().is_empty();
    jai_semantic_model::RuntimeDefinitionInputs::new(
        startup,
        omitted,
        BuildOptions::runtime_check_enabled(common.backtrace_on_crash),
        i64::try_from(options.temporary_storage_size).expect("validated storage size"),
    )
}

fn is_executable(kind: OutputType) -> bool {
    matches!(
        kind,
        OutputType::EXECUTABLE | OutputType::POSITION_INDEPENDENT_EXECUTABLE
    )
}

/// As [`crate::check_entry`], with a stream for completed child reports.
/// Never calls `emit` or drains unwatched work. A child requiring publication
/// cannot succeed if the guest explicitly drives it to completion during check.
pub fn check_entry_with_reports<'a>(
    path: &Path,
    config: &SessionConfig,
    reports: Option<&'a mut dyn TargetPublisher<'a>>,
) -> Result<CheckResult, SessionError> {
    crate::build::on_compiler_stack(|| {
        let session = MultiWorkspaceSession::open(path, config)?;
        session.run_scoped(
            |session| {
                session.delivery = reports;
                session.check_only = true;
                session.check_program()?;
                let checked = session.finish_check(WorkspaceId::BUILD)?;
                if checked.is_ok()
                    && let Err(error) = session.completed_children()
                {
                    return Err(session.child_stop(error, checked));
                }
                Ok(checked)
            },
            Some,
        )
    })
}

/// Plan a direct CLI build. A metaprogram can disable publication, and a
/// program with only active top-level `#run` work needs no native entry.
/// Neither case replays compile-time effects to collect diagnostics.
pub fn plan_native_program(
    path: &Path,
    config: &SessionConfig,
) -> Result<NativeBuildOutcome, SessionError> {
    plan_native(path, &[], config, None)
}

/// Plan a direct program while publishing any child targets its build code creates.
/// Intercepted work is published before COMPLETE; unwatched targets are drained
/// before the root plan is returned, without replaying build code.
pub fn plan_native_program_with_publisher<'a>(
    path: impl AsRef<Path>,
    config: SessionConfig,
    publisher: &'a mut dyn TargetPublisher<'a>,
) -> Result<NativeBuildOutcome, SessionError> {
    plan_native(path.as_ref(), &[], &config, Some(publisher))
}

/// Build the explicitly selected invocation files as one direct program.
/// Unlike a metaprogram, this admits every operand into BUILD before running
/// any guest code. The first file is the entry. Child delivery follows
/// [`plan_native_program_with_publisher`].
pub fn plan_native_invocation_with_publisher<'a>(
    config: &SessionConfig,
    publisher: &'a mut dyn TargetPublisher<'a>,
) -> Result<NativeBuildOutcome, SessionError> {
    let Some((entry, rest)) = config
        .arguments
        .source_files
        .as_deref()
        .and_then(|files| files.split_first())
    else {
        return Err(SessionError::Entry("missing entry source".into()));
    };
    plan_native(&host_path(entry)?, rest, config, Some(publisher))
}

fn plan_native<'a>(
    path: &Path,
    additional_sources: &[Vec<u8>],
    config: &SessionConfig,
    publisher: Option<&'a mut dyn TargetPublisher<'a>>,
) -> Result<NativeBuildOutcome, SessionError> {
    crate::build::on_compiler_stack(|| {
        let id = WorkspaceId::BUILD;
        let session = MultiWorkspaceSession::open(path, config)?;
        session.run_scoped(
            |session| {
                for file in additional_sources {
                    session.add_build_file(id, &host_path(file)?)?;
                }
                if let Some(publisher) = publisher {
                    session.set_publisher(publisher);
                }
                session.slot_mut(id)?.options.do_output = true;
                session.check_program()?;
                if session.has_errors(id)? || session.slot_mut(id)?.check_status().is_err() {
                    return Err(SessionError::Check(Box::new(session.finish_check(id)?)));
                }
                if session.delivery.is_some() {
                    if let Err(error) = session.finish_children() {
                        // No further work: retain any diagnostics already produced by BUILD.
                        let Some(runner) = session.slot_mut(id)?.runner.take() else {
                            return Err(error);
                        };
                        return Err(session.child_stop(error, runner.into_report().1));
                    }
                } else {
                    session.completed_children()?;
                }
                let slot = session.slot_mut(id)?;
                let kind = slot.options.output_type;
                if slot.requests_output() {
                    let entry = EntryRequest::new(&slot.options, &slot.data.target()?);
                    let world = slot.runner_mut()?.scheduler.workspace();
                    // Only an implicit hosted main can be absent in a build script.
                    if !is_executable(kind)
                        || entry.name != SymId::MAIN
                        || entry.startup == RuntimeStartupIntent::Direct
                        || !world.has_program_run()
                        || world.program_entry(entry.name)?.is_some()
                    {
                        let plan = session.prepare_native(id)?;
                        let slot = session.slot_mut(id)?;
                        return Ok(NativeBuildOutcome::Native {
                            plan: Box::new(plan),
                            options: Box::new(std::mem::take(&mut slot.options)),
                        });
                    }
                }
                // Final status is applied at handoff, after the last checking wave.
                session
                    .finish_check(id)?
                    .require_success()
                    .map(NativeBuildOutcome::NoOutput)
            },
            |result| {
                Some(match result {
                    NativeBuildOutcome::NoOutput(report) => report,
                    NativeBuildOutcome::Native { plan, .. } => plan.checked,
                })
            },
        )
    })
}

/// Execute the build file on the host. Child workspaces inherit the requested
/// target; watched and unwatched products pass through the same publisher.
pub fn run_metaprogram<'a>(
    build_file: &Path,
    config: &SessionConfig,
    publisher: &'a mut dyn TargetPublisher<'a>,
) -> Result<CheckResult, SessionError> {
    run_build_file(BuildEntry::File(build_file), config, publisher)
}

/// Execute the generated default entry. Only its intercepted target represents
/// the invocation, whether or not automatic Check is enabled.
pub fn run_default_metaprogram<'a>(
    source: Arc<[u8]>,
    config: &SessionConfig,
    publisher: &'a mut dyn TargetPublisher<'a>,
) -> Result<CheckResult, SessionError> {
    run_build_file(BuildEntry::Default(source), config, publisher)
}

enum BuildEntry<'a> {
    File(&'a Path),
    Default(Arc<[u8]>),
}

fn run_build_file<'a>(
    entry: BuildEntry<'_>,
    config: &SessionConfig,
    publisher: &'a mut dyn TargetPublisher<'a>,
) -> Result<CheckResult, SessionError> {
    crate::build::on_compiler_stack(|| {
        let mut host = config.clone();
        host.target = crate::Target::HOST;
        let stock_check = host.automatic_check.take() == Some(crate::checks::AutomaticCheck::Stock);
        let session = match entry {
            BuildEntry::File(path) => MultiWorkspaceSession::open_file(path, host)?,
            BuildEntry::Default(source) => {
                MultiWorkspaceSession::open_default(source, host, stock_check)?
            },
        };
        session.run_scoped(
            |session| {
                session.config.target = config.target;
                session.set_publisher(publisher);
                let checked = session
                    .finish_check(WorkspaceId::BUILD)?
                    .require_success()?;
                if let Err(error) = session.finish_children() {
                    return Err(session.child_stop(error, checked));
                }
                Ok(checked)
            },
            Some,
        )
    })
}

fn unknown_workspace() -> SessionError {
    SessionError::Entry("unknown workspace".into())
}

pub(crate) fn invalid_options(error: jai_engine::WorkspaceError) -> SessionError {
    SessionError::Entry(error.to_string())
}
