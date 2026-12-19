//! Public checking/native preparation boundary. Backend output publication is
//! the caller's responsibility and never follows a failed source check.

mod eval;
use std::fmt;
use std::io::{self, Write};
use std::num::NonZeroU8;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub use eval::{EvalInput, eval};
use jai_base::{
    Diagnostic, DiagnosticCascadeGroup, DiagnosticCode, DiagnosticGroupOrder, DiagnosticReport,
    DiagnosticReportRecord, DiagnosticSourceArena, DiagnosticSourceOrder, DiagnosticSourceRef,
    FileId, Severity, TextRange,
};
use jai_core::{Diag, DiagNoteKind, DiagSeverity, DiagSink, WorkerTelemetry};
use jai_engine::{
    ArrayBoundsCheck, BuildOptions, DeadCodeElimination, DebugInfoType, FatalityCheck, ToggleCheck,
};
use jai_jir::{CertifiedJirProgram, DebugInlineOrigin};
use jai_lower_jir::{LowerError, prepare_native_with_globals};
use jai_module_libraries::ProviderInputs;
use jai_semantic_model::{FrozenTarget, LibraryRequirement, Target};

use crate::ctfe::{Comptime, Termination};
use crate::scheduler;
use crate::session::EntryRequest;
use crate::workspace::Workspace;

/// Compiler API argument views. Values are bytes, not necessarily UTF-8.
#[derive(Clone, Default)]
pub struct InvocationArguments {
    /// CLI-selected source operands. `None` uses the physical session entry
    /// if any. An explicit empty list denotes an entryless metaprogram.
    /// A generated entry and later source admissions are not inputs.
    pub source_files: Option<Vec<Vec<u8>>>,
    /// Original operands of `-run`, before wrapping them in generated Jai.
    pub run_strings: Vec<Vec<u8>>,
    pub system: Vec<Vec<u8>>,
    /// Compiler argv for hosted code. Includes argv[0], not the launched program's tail.
    pub top_level: Arc<[Vec<u8>]>,
    /// Initial `Build_Options.compile_time_command_line`, inherited by guest workspaces.
    pub compile_time: Vec<Vec<u8>>,
    user: Vec<Vec<u8>>,
    plugin_tokens: usize,
}

impl InvocationArguments {
    /// Both the metaprogram and its children see normalized plugin groups
    /// followed by literal build arguments. Only the groups select factories
    /// for the default build, even if a literal argument starts with `+`.
    pub fn set_build_arguments(&mut self, mut plugins: Vec<Vec<u8>>, literals: Vec<Vec<u8>>) {
        self.plugin_tokens = plugins.len();
        self.user = if plugins.is_empty() {
            literals
        } else {
            plugins.extend(literals);
            plugins
        };
    }

    pub fn user(&self) -> &[Vec<u8>] {
        &self.user
    }

    pub fn plugin_tokens(&self) -> &[Vec<u8>] {
        &self.user[..self.plugin_tokens]
    }

    /// A custom build file may parse plugins from its entire argument list.
    pub fn use_custom_metaprogram(&mut self) {
        self.plugin_tokens = self.user.len();
    }
}

/// Physical sources shared across all workspaces in one publishing invocation.
/// Keep identities after workspace destruction, including no-output builds.
#[derive(Clone, Debug, Default)]
pub struct InvocationSources {
    physical: Arc<std::sync::Mutex<jai_base::HashSet<(u64, u64)>>>,
    operands: Arc<[PathBuf]>,
}

impl InvocationSources {
    /// Absolute command-line operands can be inputs even when a custom
    /// metaprogram doesn't open them through the compiler.
    pub fn new(operands: impl Iterator<Item = PathBuf>) -> Self {
        Self {
            operands: operands.collect(),
            ..Self::default()
        }
    }

    pub(crate) fn admit(&self, identity: (u64, u64)) {
        self.physical.lock().unwrap().insert(identity);
    }

    /// Include a source consumed by the driver itself in the same protection
    /// as workspace inputs. A later output may name a hard link to this file.
    pub fn read_source(&self, path: &Path) -> Result<String, SessionError> {
        let file = crate::workspace::PhysicalSource::open(path)?.ok_or_else(|| {
            SessionError::source(
                path,
                io::Error::new(io::ErrorKind::NotFound, "missing source file"),
            )
        })?;
        let text = String::from_utf8(file.read(path)?).map_err(|error| {
            SessionError::source(
                path,
                io::Error::new(io::ErrorKind::InvalidData, error.utf8_error()),
            )
        })?;
        self.admit(file.identity());
        Ok(text)
    }

    /// Check the final destination, including inode aliases. Missing outputs
    /// need no further checks. Never reopen or reread admitted sources.
    pub fn protects(&self, output: &Path) -> io::Result<bool> {
        use jai_base::io::file_identity;
        let Some(metadata) = jai_base::if_present(std::fs::metadata(output))? else {
            return Ok(false);
        };
        let id = file_identity(&metadata)?;
        if self.physical.lock().unwrap().contains(&id) {
            return Ok(true);
        }
        for path in self.operands.iter() {
            if path == output
                || jai_base::if_present(std::fs::metadata(path))?
                    .as_ref()
                    .map(file_identity)
                    .transpose()?
                    == Some(id)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[derive(Clone)]
pub struct SessionConfig {
    /// Set when native publication must avoid every invocation input.
    pub protected_sources: Option<InvocationSources>,
    pub module_dirs: Vec<PathBuf>,
    /// Environment setting replacing the last (installed) search root. The
    /// `Preload` module must resolve, possibly via earlier project roots.
    pub module_root_variable: Option<&'static str>,
    /// Captured owner of bundled sources and their host/target artifacts.
    /// Embedders should pass the same inputs to native delivery.
    pub provider_inputs: Arc<ProviderInputs>,
    pub target: Target,
    pub jobs: NonZeroU8,
    /// Shared by compile-time entries and their continuations in this session.
    pub ctfe: jai_vm::CompileTimeExecutionOptions,
    /// Select phase totals or a detailed worker timeline.
    pub timing_mode: crate::TimingMode,
    /// Retain the graph of observed dependency waits for DOT export.
    pub dump_deps: bool,
    /// Seed fresh workspaces with `dead_code_elimination = .NONE` (`-no_dce`).
    pub eager_modules: bool,
    /// Also check unused locals and members in concrete program code. Applies
    /// to the invocation workspace, not its imports or compiler-created children.
    pub check_unused: bool,
    pub arguments: Arc<InvocationArguments>,
    /// Retain the physical invocation source for the CLI's artifact selection.
    pub retain_run_root: bool,
    /// Start each workspace at optimization level 2, independently of checks.
    pub optimize: bool,
    /// Start with target checks off. Does not change source or compile-time checks.
    pub disable_runtime_checks: bool,
    /// Observer for the invocation root. In the generated default build,
    /// `Stock` binds to the entry file's intercepted target instead. Explicit
    /// metaprograms supply `None` and decide their own child subscriptions.
    pub automatic_check: Option<crate::checks::AutomaticCheck>,
    /// Static check policy for fresh workspaces.
    pub checks: crate::checks::CheckSettings,
    /// Explicit overflow policy after applying invocation presets.
    pub arithmetic_overflow_check: Option<FatalityCheck>,
    /// Enable debug information and frame pointers by default.
    pub native_debug: bool,
    /// Instrument contextual calls with runtime stack frames by default.
    pub stack_trace: bool,
    /// Named in-memory program files, admitted once alongside the entry file.
    pub extra_sources: Vec<(String, String)>,
}

impl SessionConfig {
    pub(crate) fn initial_build_options(&self) -> BuildOptions {
        self.build_options_for(&self.arguments.compile_time)
    }

    pub(crate) fn build_options_for(&self, arguments: &[Vec<u8>]) -> BuildOptions {
        let mut options = BuildOptions {
            compile_time_command_line: arguments.to_vec(),
            ..Default::default()
        };
        // Invocation modes seed fresh workspaces, not a second policy applied
        // at delivery. Unlike set_optimization, O2 alone must retain checks.
        if self.optimize {
            options
                .set_optimization_level(2, 0)
                .expect("valid O2 preset");
        }
        let common = &mut options.commonly_propagated;
        if self.eager_modules {
            common.dead_code_elimination = DeadCodeElimination::NONE;
        }
        common.stack_trace = self.stack_trace;
        common.enable_frame_pointers = self.native_debug;
        if !self.native_debug {
            common.emit_debug_info = DebugInfoType::NONE;
        }
        if self.disable_runtime_checks {
            common.array_bounds_check = ArrayBoundsCheck::OFF;
            common.cast_bounds_check = FatalityCheck::OFF;
            common.arithmetic_overflow_check = FatalityCheck::OFF;
            common.math_bounds_check = FatalityCheck::OFF;
            common.null_pointer_check = ToggleCheck::OFF;
        }
        if let Some(mode) = self.arithmetic_overflow_check {
            common.arithmetic_overflow_check = mode;
        }
        options.apply_frozen_target(&FrozenTarget::of(self.target));
        options
    }

    /// Recommended worker count for CLI builds/checks on the current machine.
    pub fn default_jobs() -> NonZeroU8 {
        let cpus = std::thread::available_parallelism()
            .map(|n| n.get().clamp(1, 16) as u8)
            .unwrap_or(1);
        NonZeroU8::new(cpus).unwrap_or(NonZeroU8::MIN)
    }
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            protected_sources: None,
            module_dirs: Vec::new(),
            module_root_variable: None,
            provider_inputs: ProviderInputs::external_only(),
            ctfe: Default::default(),
            target: Target::HOST,
            jobs: NonZeroU8::MIN,
            timing_mode: crate::TimingMode::Off,
            dump_deps: false,
            eager_modules: false,
            check_unused: false,
            arguments: Arc::default(),
            retain_run_root: false,
            optimize: false,
            automatic_check: None,
            checks: Default::default(),
            disable_runtime_checks: false,
            arithmetic_overflow_check: None,
            native_debug: true,
            stack_trace: true,
            extra_sources: Vec::new(),
        }
    }
}

pub struct CheckResult {
    /// Guest workspace, absent for the invocation root.
    pub workspace: Option<jai_base::DiagnosticWorkspace>,
    /// Monotonic origin shared by all frontend trace timestamps.
    pub trace_epoch: Option<std::time::Instant>,
    diagnostics: Vec<Diag>,
    sources: Vec<crate::workspace::SourceText>,
    telemetry: Vec<WorkerTelemetry>,
    profile: Option<Box<crate::workspace::profile::Profile>>,
    max_overlap: usize,
}

impl fmt::Debug for CheckResult {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("CheckResult")
            .field("diagnostics", &self.diagnostics)
            .field("source_count", &self.sources.len())
            .field("max_overlap", &self.max_overlap)
            .finish_non_exhaustive()
    }
}

impl CheckResult {
    pub(crate) fn source_text(&self, file: FileId) -> &crate::workspace::SourceText {
        &self.sources[file.0 as usize]
    }

    pub fn diagnostics(&self) -> &[Diag] {
        &self.diagnostics
    }
    pub fn source_path(&self, id: FileId) -> Option<&Path> {
        self.sources.get(id.0 as usize).map(|s| s.path.as_path())
    }
    /// Exact bytes of an admitted file, including for a clean native plan.
    pub fn source_bytes(&self, file: FileId) -> Option<&[u8]> {
        self.sources.get(file.0 as usize).map(|s| s.bytes.as_ref())
    }
    pub fn is_ok(&self) -> bool {
        self.diagnostics
            .iter()
            .all(|diag| diag.severity != DiagSeverity::Error)
    }
    /// Check the final diagnostic set after status and deferred work have settled.
    pub(crate) fn require_success(self) -> Result<Self, SessionError> {
        if self.is_ok() {
            Ok(self)
        } else {
            Err(SessionError::Check(Box::new(self)))
        }
    }
    /// Greatest number of simultaneously active parallel worker packets.
    pub fn max_overlap(&self) -> usize {
        self.max_overlap
    }
    pub fn counter(&self, counter: jai_core::Counter) -> u64 {
        self.telemetry
            .iter()
            .map(|worker| worker.count(counter))
            .sum()
    }
    pub fn dependency_dot(&self) -> Option<&str> {
        self.profile.as_ref()?.dot.as_deref()
    }
    pub fn accumulate_timings(&self, totals: &mut crate::TimingTotals) {
        totals.add_workers(&self.telemetry);
    }
    pub fn write_timings(&self, out: impl Write) -> io::Result<()> {
        WorkerTelemetry::write_timings(&self.telemetry, out)
    }
    /// Complete frontend events, relative to `trace_epoch`. Empty without detailed tracing.
    pub fn phase_spans(&self) -> impl Iterator<Item = &jai_core::PhaseSpan> {
        self.telemetry.iter().flat_map(WorkerTelemetry::spans)
    }
    pub fn write_trace(&self, out: impl Write) -> io::Result<()> {
        WorkerTelemetry::write_perfetto_json(&self.telemetry, out, |span| self.label(span))
    }
    fn label(&self, span: &jai_core::PhaseSpan) -> &Arc<str> {
        self.profile
            .as_ref()
            .expect("retained spans have labels")
            .label(span)
    }
    /// Workspace-local span labels shared by repeated attempts on the same task.
    pub fn named_phase_spans(&self) -> impl Iterator<Item = (&jai_core::PhaseSpan, &Arc<str>)> {
        self.phase_spans().map(|span| (span, self.label(span)))
    }
    /// Print the largest contributors to this workspace's detailed timings.
    /// A guest workspace heading accompanies its rankings; no rows means no output.
    pub fn write_top(&self, out: impl Write) -> io::Result<()> {
        match &self.profile {
            Some(profile) => profile.write_top(out, self.workspace.as_ref()),
            None => Ok(()),
        }
    }

    /// Bind a workspace-local anchor, retaining the generation chain even when
    /// a parent belongs to a different workspace with overlapping file IDs.
    pub fn capture_source(
        &self,
        file: FileId,
        arena: &mut DiagnosticSourceArena,
    ) -> Option<DiagnosticSourceRef> {
        Some(self.sources.get(file.0 as usize)?.capture(file, arena))
    }

    /// Adapt clean diagnostics to the shared versioned-report encoder. The
    /// arena indexes only primary and related source files, using their bytes
    /// captured at check time rather than reopening them.
    pub fn diagnostic_report(&self) -> Option<DiagnosticReport> {
        if self.diagnostics.is_empty() {
            return None;
        }
        let mut arena = DiagnosticSourceArena::default();
        let mut captured = jai_base::HashMap::default();
        let mut source_ref = |file| {
            *captured
                .entry(file)
                .or_insert_with(|| self.capture_source(file, &mut arena))
        };
        let mut groups: Vec<_> = self
            .diagnostics
            .iter()
            .enumerate()
            .map(|(sequence, diag)| {
                let severity = match diag.severity {
                    DiagSeverity::Error => Severity::Error,
                    DiagSeverity::Warning => Severity::Warning,
                    DiagSeverity::Note => Severity::Note,
                    DiagSeverity::Info => Severity::Info,
                };
                let code = DiagnosticCode(diag.code);
                let (mut primary, source, source_order) = match diag.location {
                    Some((file, range)) => {
                        let source = source_ref(file);
                        (
                            Diagnostic::coded_in_file(file, code, severity, range, &diag.message),
                            source,
                            DiagnosticSourceOrder::Position(file.0),
                        )
                    },
                    None => (
                        Diagnostic::coded(code, severity, TextRange::new(0, 0), &diag.message),
                        None,
                        DiagnosticSourceOrder::Unpositioned,
                    ),
                };
                let order = DiagnosticGroupOrder {
                    source_order,
                    unit: None,
                    sequence: sequence as u64,
                };
                primary.point_at_start = diag
                    .location
                    .is_some_and(|(_, range)| range == TextRange::new(0, 0));
                primary.label.clone_from(&diag.label);
                let primary = DiagnosticReportRecord {
                    diagnostic: primary,
                    source,
                };
                let related = diag.notes.iter().map(|note| {
                    let (mut diagnostic, source) = match note.location {
                        Some((file, span)) => {
                            let source = source_ref(file);
                            (
                                Diagnostic::in_file(file, Severity::Note, span, &note.message),
                                source,
                            )
                        },
                        None => (
                            Diagnostic::new(Severity::Note, TextRange::new(0, 0), &note.message),
                            None,
                        ),
                    };
                    diagnostic.point_at_start = note
                        .location
                        .is_some_and(|(_, range)| range == TextRange::new(0, 0));
                    diagnostic.is_help = note.kind == DiagNoteKind::Help;
                    diagnostic.label.clone_from(&note.label);
                    DiagnosticReportRecord { diagnostic, source }
                });
                (
                    order,
                    DiagnosticCascadeGroup::new(primary).with_related(related),
                )
            })
            .collect();
        for (_, group) in &mut groups {
            super::diagnostics::add_origins(group, &arena);
        }
        DiagnosticReport::from_ordered_groups(arena, groups)
    }

    pub fn write_diagnostics(&self, out: impl Write) -> io::Result<()> {
        self.write_diagnostics_styled(out, false)
    }

    pub fn write_diagnostics_styled(&self, mut out: impl Write, color: bool) -> io::Result<()> {
        if let Some(report) = self.diagnostic_report() {
            super::diagnostics::write(&mut out, &report, color)?;
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error("{path}: {error}")]
    Source {
        path: PathBuf,
        #[source]
        error: io::Error,
    },
    /// The publisher has already delivered this failure; propagate its status only.
    #[error("child failure already reported")]
    Reported,
    #[error("checking failed")]
    Check(Box<CheckResult>),
    /// Compilation stopped. Render the retained reports in order before
    /// interpreting the guest's exit status.
    #[error("{0}")]
    Terminated(Termination),
    /// A group of callback diagnostics in a terminated compilation's reports.
    #[error("compile-time callback failed")]
    Callbacks {
        diagnostics: Vec<(Diagnostic, Option<jai_base::DiagnosticWorkspace>)>,
    },
    #[error("{0}")]
    Entry(String),
    /// The host denied a mandatory compiler stack.
    #[error(transparent)]
    CompilerStack(#[from] jai_base::CompilerStackSpawnError),
    #[error("{}", lower_diagnostic(.0).public_message())]
    Lower(#[from] LowerError),
}

/// Enter a compiler stack without conflating host refusal with an operation failure.
pub(crate) fn on_compiler_stack<T: Send>(
    task: impl FnOnce() -> Result<T, SessionError> + Send,
) -> Result<T, SessionError> {
    jai_base::try_run_on_compiler_stack(task)?
}

/// A missing prerequisite at this boundary is a compiler failure: the
/// scheduler has already retried every prerequisite it could satisfy.
fn lower_diagnostic(error: &LowerError) -> Diagnostic {
    use jai_semantic_model::{
        NativeSelectionError as Foreign, RuntimeServiceBindingError as Service,
    };
    let range = TextRange::new(0, 0);
    let diagnostic = |message: String| Diagnostic::new(Severity::Error, range, message);
    let internal = || {
        jai_base::SemanticCause::internal(diagnostic(format!("{error:?}")))
            .diagnostic()
            .clone()
    };
    match error {
        LowerError::Unsupported { operation, .. } => {
            diagnostic(format!("unsupported operation: {operation}"))
        },
        LowerError::Foreign(failure) => match failure.as_ref() {
            Foreign::Unselected { source, .. } => {
                let diag = diagnostic(failure.to_string());
                let file = jai_base::DiagnosticSourceSpan::new(Arc::clone(source), range)
                    .expect("file start");
                diag.with_retained_source(file)
            },
            Foreign::Ambiguous { .. } | Foreign::UnsupportedHostCall { .. } => {
                diagnostic(failure.to_string())
            },
            Foreign::ForeignUniverse { .. } | Foreign::InvalidHeader { .. } => internal(),
        },
        LowerError::RuntimeService(name, reason) => {
            let reason = match reason {
                Service::InvalidAbi => "incompatible calling convention or signature",
                Service::InvalidLayout => "incompatible data layout",
                Service::WrongProvider | Service::WrongModule => "wrong provider",
                Service::MissingDeclaration => "missing declaration",
                Service::MissingHirOwner | Service::SourceOwnerMismatch => return internal(),
            };
            diagnostic(format!("cannot use runtime service `{name}`: {reason}"))
        },
        LowerError::InvalidHostedEntry(_)
        | LowerError::InvalidEntryCall(_)
        | LowerError::InvalidNoCallBody(_)
        | LowerError::StaleDataCallback
        | LowerError::StaleRunProcedure
        | LowerError::UnregisteredCompilerCall { .. }
        | LowerError::NativeCompilerCall { .. }
        | LowerError::Reflect { .. }
        | LowerError::TypeInfo(_) => diagnostic(error.to_string()),
        LowerError::Abi(_) => {
            diagnostic("cannot pass this argument to a variadic C procedure".into())
        },
        LowerError::Data(error) if error.retained_reference_diagnostic().is_some() => {
            diagnostic(error.message())
        },
        LowerError::MissingReadyFacet(_)
        | LowerError::MissingDescriptorSources { .. }
        | LowerError::MissingAbiType(_)
        | LowerError::InvalidInput(_)
        | LowerError::LayoutDisagreement(_)
        | LowerError::Build(_)
        | LowerError::Graph(_)
        | LowerError::Image(_)
        | LowerError::Data(_)
        | LowerError::Layout(_)
        | LowerError::BackendLayout(_)
        | LowerError::CodeCapture(_)
        | LowerError::Verification(_) => internal(),
    }
}

pub(crate) fn host_path(bytes: &[u8]) -> Result<PathBuf, SessionError> {
    jai_base::io::try_path_from_bytes(bytes).map_err(|error| {
        SessionError::Entry(format!(
            "invalid host path `{}`: {error}",
            jai_base::io::display_path_bytes(bytes)
        ))
    })
}

pub(crate) fn absolute_path(path: &Path) -> Result<PathBuf, SessionError> {
    std::path::absolute(path).map_err(|error| SessionError::source(path, error))
}

impl SessionError {
    /// Preserve private evidence and source snapshots until the final renderer.
    pub fn lowering_report(&self) -> Option<DiagnosticReport> {
        let Self::Lower(error) = self else {
            return None;
        };
        if let Some(report) = self.verification_report() {
            return Some(report);
        }
        Some(DiagnosticReport::new(
            DiagnosticSourceArena::default(),
            DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Unpositioned,
                unit: None,
                sequence: 0,
            },
            DiagnosticCascadeGroup::new(DiagnosticReportRecord {
                diagnostic: lower_diagnostic(error),
                source: None,
            }),
        ))
    }

    /// Keep verifier identities and arguments structured, and reserve the
    /// complete executable identity for private developer reports.
    pub fn verification_report(&self) -> Option<DiagnosticReport> {
        let Self::Lower(LowerError::Verification(failure)) = self else {
            return None;
        };
        let groups = failure.0.iter().enumerate().map(|(index, (error, site))| {
            let mut diagnostic =
                Diagnostic::new(Severity::Error, TextRange::new(0, 0), format!("{error}"))
                    .with_identity(error.identity())
                    .with_arguments(error.arguments())
                    .with_developer_detail(format!("{error:?}").into());
            if let Some(site) = site {
                diagnostic = diagnostic.with_retained_source(site.clone());
                diagnostic.label = Some("while compiling this body".into());
            }
            let order = DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Unpositioned,
                unit: None,
                sequence: index as u64,
            };
            (
                order,
                DiagnosticCascadeGroup::new(DiagnosticReportRecord {
                    diagnostic,
                    source: None,
                }),
            )
        });
        DiagnosticReport::from_ordered_groups(DiagnosticSourceArena::default(), groups)
    }

    pub(crate) fn source(path: &Path, error: io::Error) -> Self {
        Self::Source {
            path: path.to_owned(),
            error,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartupPlan {
    NoEntry,
    /// A reduced module set can lower a program for a standalone JIR consumer
    /// without providing any process startup. This is not a direct entry.
    MissingRuntime,
    Direct,
    AuthoredC,
    RuntimeSupport,
}

pub struct NativeBuildPlanOutput {
    pub certified: CertifiedJirProgram,
    pub frozen_target: FrozenTarget,
    /// Target-resolved debug policy used for JIR and required for emission.
    pub debug_info: DebugInfoType,
    pub startup_plan: StartupPlan,
    pub libraries: Vec<LibraryRequirement>,
    /// Absolute search directories for a standalone native plan. Inspection
    /// and `TargetPublisher::emit` do not link; the latter receives the final
    /// directories at `EmittedTarget::publish`, not during code generation.
    pub search_paths: Vec<PathBuf>,
    pub debug_origins: Vec<DebugInlineOrigin>,
    pub checked: CheckResult,
}

/// A checking session whose serial owner can yield between effects. Each
/// step returns with the pure workers idle; the same pool is reused on resume.
pub struct SessionRunner {
    pub(crate) diagnostic_workspace: Option<jai_base::DiagnosticWorkspace>,
    pub(crate) scheduler: scheduler::Runner<Workspace>,
    comptime: Comptime,
}

impl SessionRunner {
    /// Acquire initial source identities without driving semantic effects.
    pub fn open(path: &Path, config: &SessionConfig) -> Result<Self, SessionError> {
        Self::open_with_source(path, config, &config.initial_build_options(), None)
    }

    pub(crate) fn open_with_source(
        path: &Path,
        config: &SessionConfig,
        options: &BuildOptions,
        selected: Option<&crate::workspace::PhysicalSource>,
    ) -> Result<Self, SessionError> {
        Self::start(path, config, options, |workspace| {
            let mut roots = workspace.open(path, selected, config.module_root_variable)?;
            workspace.add_extra_sources(&config.extra_sources, &mut roots)?;
            Ok(roots)
        })
    }

    /// Child import roots select even Preload and Runtime_Support. Install them
    /// before bootstrap, without changing the parent's search order.
    pub(crate) fn empty(
        mut config: SessionConfig,
        options: &BuildOptions,
    ) -> Result<Self, SessionError> {
        let roots = options
            .import_path
            .iter()
            .map(|path| host_path(path))
            .collect::<Result<Vec<_>, _>>()?;
        config.module_dirs.splice(0..0, roots);
        Self::start(Path::new("<build>"), &config, options, |workspace| {
            workspace.bootstrap(config.module_root_variable)
        })
    }

    pub(crate) fn start(
        path: &Path,
        config: &SessionConfig,
        options: &BuildOptions,
        roots: impl FnOnce(&mut Workspace) -> Result<Vec<jai_check::FacetKey>, SessionError> + Send,
    ) -> Result<Self, SessionError> {
        let scheduler = on_compiler_stack(|| {
            let mut workspace = Workspace::new(path, config, options)?;
            let roots = roots(&mut workspace)?;
            let clock = workspace.epoch();
            Ok::<_, SessionError>(scheduler::Runner::new(
                workspace,
                roots,
                config.jobs.get(),
                config.timing_mode,
                config.dump_deps,
                clock,
            ))
        })?;
        Ok(Self {
            scheduler,
            diagnostic_workspace: None,
            comptime: Comptime::new(config),
        })
    }

    /// Test fixture: drive a real `#run` to its first workspace request, which
    /// must be `compiler_wait_for_message`, and take its certified receiver.
    #[cfg(feature = "compiler-wait-fixture")]
    pub fn compiler_wait_fixture(mut self) -> Result<Arc<CertifiedJirProgram>, SessionError> {
        self.comptime.yield_workspace = true;
        while self.step_until_quiescent_or_yield().nonterminal()? == scheduler::SessionStep::Yielded
        {
        }
        let Some(wait) = self.scheduler.take_vm_wait() else {
            return Err(SessionError::Check(Box::new(self.take_workspace().1)));
        };
        if !matches!(
            wait.request.operation,
            jai_vm::machine::WorkspaceOperation::WaitForMessage
        ) {
            return Err(SessionError::Entry(
                "fixture did not wait for a Compiler message".into(),
            ));
        }
        let program = self
            .comptime
            .fixture_program
            .upgrade()
            .expect("suspended program");
        assert_eq!(
            wait.request.identity.executable,
            Some(program.incarnation())
        );
        Ok(program)
    }

    /// Drain ready pure work, execute at most one serial effect, then drain
    /// any newly ready pure work before yielding back to the caller.
    ///
    /// Drive repeated steps within one `jai_base::run_on_compiler_stack`
    /// invocation. An unconfigured thread cannot execute coordinator work.
    pub fn step_until_quiescent_or_yield(&mut self) -> scheduler::SessionStep {
        jai_base::assert_stack_floor_configured();
        self.comptime.step(&mut self.scheduler)
    }

    /// Drain this runner without a workspace service and collect diagnostics.
    /// Requires a configured compiler stack, like stepping. Use [`check_entry`]
    /// for an entry that may make `Compiler` workspace requests.
    pub fn finish(mut self) -> Result<CheckResult, SessionError> {
        let result = self.drain();
        let result = self.comptime.retire(result, |_| None, |_| None);
        match result {
            Ok(()) => Ok(self.take_workspace().1),
            Err(mut error) => {
                error.retain_observation(self.into_report().1);
                Err(error)
            },
        }
    }

    fn drain(&mut self) -> Result<(), SessionError> {
        while self.step_until_quiescent_or_yield().nonterminal()? == scheduler::SessionStep::Yielded
        {
        }
        Ok(())
    }

    /// Prepare just the stock ABI needed by a query at a settled frontier.
    /// No outstanding guest work may be advanced by a reflection read.
    pub(crate) fn prepare_reflection(
        scheduler: &mut scheduler::Runner<Workspace>,
        ctfe: &mut Comptime,
    ) -> Result<(), SessionError> {
        loop {
            let mut demanded = false;
            for key in scheduler.workspace().reflection_abi_prerequisites() {
                demanded |= scheduler.demand_unpublished(key);
            }
            if !demanded {
                return Ok(());
            }
            if !pump_native_demands(scheduler, ctfe)? {
                return Err(SessionError::Entry(
                    "get_type_table could not check the workspace reflection ABI".into(),
                ));
            }
        }
    }

    pub(crate) fn prepare_native(
        mut self,
        ctfe: &mut Comptime,
        frozen_target: FrozenTarget,
        options: &BuildOptions,
        entry: Option<EntryRequest>,
        data: Option<jai_vm::CompilerDataCapture>,
    ) -> Result<(Workspace, NativeBuildPlanOutput), SessionError> {
        // The physical object target may differ from the language target.
        // Resolve DEFAULT once for lowering and delivery, after guest edits.
        let debug_info = options
            .resolved_debug_info_for(&frozen_target)
            .map_err(crate::session::invalid_options)?;
        self.scheduler.workspace_mut().native_debug = debug_info != DebugInfoType::NONE;
        let prepared = match prepare_native_with_demands(
            &mut self.scheduler,
            ctfe,
            &frozen_target,
            entry,
            data,
        ) {
            Ok(prepared) => prepared,
            Err(mut error) => {
                if error.is_terminal() {
                    error.retain_observation(self.into_report().1);
                }
                return Err(error);
            },
        };
        let (world, checked) = self.take_workspace();
        let Some(prepared) = prepared else {
            return Err(SessionError::Check(Box::new(checked)));
        };
        Ok((world, NativeBuildPlanOutput {
            certified: prepared.certified,
            frozen_target,
            debug_info,
            startup_plan: prepared.startup_plan,
            libraries: prepared.libraries,
            search_paths: Vec::new(),
            debug_origins: Vec::new(),
            checked,
        }))
    }

    pub(crate) fn take_workspace(mut self) -> (Workspace, CheckResult) {
        self.scheduler.workspace_mut().resolve_placeholders();
        self.into_report()
    }

    /// Collect observations without treating an early exit as a settled workspace.
    pub(crate) fn into_report(self) -> (Workspace, CheckResult) {
        let (mut workspace, mut schedule) = self.scheduler.into_parts();
        let mut diagnostics = DiagSink::default();
        let issued = workspace.take_diagnostics();
        // Both original diagnostics and target guards redirected to an
        // import must use the final caller's identity before deduplication.
        let mut emit = |mut diag| {
            workspace.explain_plugin_error(&mut diag);
            diagnostics.push(diag);
        };
        for diag in issued.into_iter().chain(schedule.diagnostics) {
            if !workspace.report_target_guard(&diag, &mut emit) {
                emit(diag);
            }
        }
        schedule
            .telemetry
            .push(workspace.take_workspace_telemetry());
        let mut merged = DiagSink::merge_and_sort([diagnostics]);
        crate::diagnostics::apply_error_limit(&mut merged, schedule.limit_reached);
        if !merged.is_empty() {
            workspace.explain_imports(&mut merged);
            workspace.add_import_hints(&mut merged);
        }
        // Do not enter the profile builder (or even visit the workers) on an
        // ordinary check. Dependency-only reports need names but no timing data.
        let detailed =
            workspace.epoch().is_some() && schedule.telemetry.iter().any(|w| !w.spans().is_empty());
        let profile = (detailed || schedule.edges.is_some())
            .then(|| workspace.profile(&schedule.telemetry, schedule.edges));
        let result = CheckResult {
            workspace: self.diagnostic_workspace,
            trace_epoch: workspace.epoch(),
            diagnostics: merged,
            sources: workspace.source_texts(),
            telemetry: schedule.telemetry,
            profile,
            max_overlap: schedule.max_overlap,
        };
        (workspace, result)
    }
}

/// Returns the BUILD report. A completed child failure that independently
/// prevents success is returned as an error if BUILD passed. Use
/// [`crate::check_entry_with_reports`] to observe child diagnostics too.
pub fn check_entry(path: &Path, config: &SessionConfig) -> Result<CheckResult, SessionError> {
    crate::check_entry_with_reports(path, config, None)
}

pub fn build_native_program(
    path: &Path,
    config: &SessionConfig,
) -> Result<NativeBuildPlanOutput, SessionError> {
    on_compiler_stack(|| {
        crate::MultiWorkspaceSession::open(path, config)?.run_scoped(
            |session| session.prepare_native(crate::WorkspaceId::BUILD),
            |plan| Some(plan.checked),
        )
    })
}

struct PreparedNative {
    certified: CertifiedJirProgram,
    startup_plan: StartupPlan,
    libraries: Vec<LibraryRequirement>,
}

fn prepare_native_with_demands(
    runner: &mut scheduler::Runner<Workspace>,
    ctfe: &mut Comptime,
    target: &FrozenTarget,
    entry: Option<EntryRequest>,
    data: Option<jai_vm::CompilerDataCapture>,
) -> Result<Option<PreparedNative>, SessionError> {
    use scheduler::{Executor as _, SessionStep};

    use crate::workspace::native_demands::NativeDemands;

    // Preserve normal checking's full diagnostic collection. Subsequent
    // native-only checks stop as soon as a wave reports an error.
    while ctfe.step(runner).nonterminal()? == SessionStep::Yielded {}
    runner.workspace_mut().resolve_placeholders();
    if runner.has_errors() || runner.workspace().has_errors() {
        return Ok(None);
    }
    let entry = if let Some(request) = entry {
        let world = runner.workspace();
        let Some(user) = world.program_entry(request.name)? else {
            let message = format!("no entry procedure named `{}`", request.name);
            let Some(diag) = world.missing_entry_hint(request, &message) else {
                return Err(SessionError::Entry(message));
            };
            runner.workspace_mut().push_diagnostic(diag);
            return Ok(None);
        };
        Some((request, user))
    } else {
        None
    };
    let (startup_plan, native) = runner.workspace().native_roots(entry)?;
    let mut discovery = NativeDemands::new(runner.workspace(), &native);
    loop {
        if !drain_native_demands(&mut discovery, runner, ctfe)? {
            return Ok(None);
        }
        runner
            .workspace_mut()
            .prepare_ctfe(|inputs, publisher| publisher.refresh_context(inputs));
        let world = runner.workspace();
        let inputs = world.lower_inputs();
        match prepare_native_with_globals(
            &native,
            &inputs,
            target,
            data.as_ref(),
            ctfe.working_machine(),
            |symbol| ctfe.baked_global(inputs.execution_owner, symbol),
        ) {
            Ok(certified) => {
                let libraries = world.native_libraries(&certified);
                return Ok(Some(PreparedNative {
                    certified,
                    startup_plan,
                    libraries,
                }));
            },
            Err(error) if let Some(diag) = world.lowering_diagnostic(&error) => {
                runner.workspace_mut().push_diagnostic(diag);
                return Ok(None);
            },
            Err(error) => {
                let Some((key, siblings)) = error.missing_facets() else {
                    return Err(error.into());
                };
                if let Some(hook) = world.unimplemented_check_hook(&native, key) {
                    return Err(SessionError::Entry(format!(
                        "runtime check hook `{}` requires a concrete procedure body",
                        hook.symbol(),
                    )));
                }
                if !runner.demand_unpublished(key) {
                    return Err(error.into());
                }
                for &sibling in siblings {
                    runner.demand_unpublished(sibling);
                }
                if !pump_native_demands(runner, ctfe)? {
                    return Ok(None);
                }
                // Publication is monotonic. Retry only on actual progress,
                // independent of how many distinct descriptors were selected.
                if runner.workspace().facets().get(key).is_none() {
                    return Err(error.into());
                }
                // Descriptor sources are inputs to selection, not executable
                // roots. Even a single method header can otherwise pull in
                // Context and its initializers. Let lowering select actual
                // body or layout dependencies on retry.
                if let LowerError::MissingReadyFacet(key) = error {
                    discovery.revisit([key]);
                } else if let Some(mut work) = NativeDemands::methods(&error)
                    && !drain_native_demands(&mut work, runner, ctfe)?
                {
                    return Ok(None);
                }
            },
        }
    }
}

fn drain_native_demands(
    work: &mut crate::workspace::native_demands::NativeDemands,
    runner: &mut scheduler::Runner<Workspace>,
    ctfe: &mut Comptime,
) -> Result<bool, SessionError> {
    loop {
        let mut keys = work.next_batch(runner.workspace());
        keys.retain(|&key| runner.demand_unpublished(key));
        if keys.is_empty() {
            return Ok(true);
        }
        if !pump_native_demands(runner, ctfe)? {
            return Ok(false);
        }
        work.revisit(keys);
    }
}

fn pump_native_demands(
    runner: &mut scheduler::Runner<Workspace>,
    ctfe: &mut Comptime,
) -> Result<bool, SessionError> {
    loop {
        let step = ctfe.step(runner).nonterminal()?;
        if runner.has_errors() || runner.workspace().has_errors() {
            return Ok(false);
        }
        if step == scheduler::SessionStep::Quiescent {
            return Ok(true);
        }
    }
}

#[test]
fn internal_lowering_failures_keep_private_evidence_out_of_public_text() {
    let failure = SessionError::Lower(LowerError::InvalidInput("private detail"));
    let report = failure.lowering_report().unwrap();
    let diag = &report.primary().diagnostic;
    assert!(diag.is_internal());
    assert!(diag.message.contains("private detail"));
    assert!(!diag.public_message().contains("private detail"));
    assert_eq!(failure.to_string(), diag.public_message());
}

#[test]
fn reflection_failure_names_the_root_without_assuming_native_execution() {
    let failure = SessionError::from(LowerError::Reflect {
        root: "Packet".into(),
        error: Box::new(jai_semantic_model::TypeInfoError::UnsupportedType(
            "unsupported field".into(),
        )),
    });
    assert_eq!(
        failure.to_string(),
        "cannot prepare Type_Info for `Packet`: unsupported field"
    );
}

#[test]
fn verifier_failure_reports_the_producing_body_without_debug_internals() {
    use jai_jir::{FunctionBuilder, SignatureId, Terminator};
    use jai_semantic_model::{ExecutableCallingConvention, ExecutableSignature, TypeId};
    let mut builder = FunctionBuilder::new(SignatureId(0), ExecutableSignature {
        parameters: vec![],
        returns: vec![],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(TypeId(1), 1);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_load(entry, place, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut errors = builder
        .finish()
        .unwrap()
        .verify_initialization()
        .unwrap_err();
    let error = errors.pop().unwrap();
    let source: Arc<[u8]> = Arc::from(&b"\nmain :: () {}"[..]);
    let snapshot = jai_base::SourceOriginSnapshot::new(
        jai_base::UnitInstanceFingerprint([1; 32]),
        jai_base::SourceFile {
            id: FileId(3),
            path: "test.jai".into(),
            kind: jai_base::SourceKind::Physical,
            revision: jai_base::SourceRevision(1),
            lines: jai_base::LineIndex::new(&source),
            source,
            origin: None,
        },
        &[],
    );
    let site =
        jai_base::DiagnosticSourceSpan::new(Arc::new(snapshot), TextRange::new(1, 1)).unwrap();
    let failure = SessionError::Lower(LowerError::Verification(
        jai_lower_jir::VerificationFailure(vec![(error.clone(), Some(site))]),
    ));
    assert!(failure.to_string().contains("Internal compiler error"));
    let report = failure.verification_report().unwrap();
    let primary = report.primary();
    assert_eq!(
        report.sources.get(primary.source.unwrap()).unwrap().path,
        "test.jai"
    );
    assert_eq!(primary.diagnostic.identity, Some(error.identity()));
    assert_eq!(primary.diagnostic.arguments, error.arguments());
    let message = primary.diagnostic.public_message();
    assert!(message.contains("reads uninitialized place"));
    assert!(!message.contains("VerifyError"));
    assert_eq!(
        primary.diagnostic.developer_detail().unwrap(),
        format!("{error:?}")
    );
}
