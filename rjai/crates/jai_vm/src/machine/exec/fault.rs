//! Execution failures retain their source/host category separately from private
//! VM-product failures, with source custody and active frames for reporting.
use super::*;

/// Source-level runtime outcomes the corpus VM can report without treating
/// them as compiler failures.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum ProgramBehaviorKind {
    /// A Compiler operation rejected values supplied by the program.
    CompilerInput,
    /// A declared foreign library or symbol could not be loaded or resolved.
    ForeignLibrary,
    /// An indirect call used a different prototype from its foreign declaration.
    ForeignSignature,
    MemoryAccess,
    /// A collection index failed its logical count check before element access.
    ArrayBounds,
    NullDereference,
    CastBounds,
    Overflow,
    Assertion,
    Arithmetic,
}

/// Why compile-time execution stopped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FaultKind {
    OriginalValue(OriginalValueRefusal),
    /// The VM could not execute the JIR/compiler product consistently.
    Execution,
    /// The program reached a source-level runtime outcome.
    ProgramBehavior(ProgramBehaviorKind),
    /// Execution stopped for a resource or host reason rather than a program fault.
    Terminated(ExecutionTermination),
    /// An outer Compiler service failed with this original source-backed report.
    CompilerService(Box<jai_base::DiagnosticReport>),
    /// A global initializer failed with its original semantic cause.
    GlobalInitializer(Box<jai_base::SemanticCause>),
    /// A Compiler handler unwound before its outcome could be established.
    CompilerServiceUnwound,
    /// The service owner cancelled the pending request before returning a reply.
    CompilerServiceCancelled,
    Layout(Box<jai_semantic_model::LayoutFailure>),
    /// A final native data edge points to storage whose lifetime has ended.
    ExpiredRetainedStorage {
        root: String,
    },
    /// A final image edge carries an address meaningful only in the compiler process.
    ProcessLocalAddress {
        root: String,
    },
    /// A final image edge names storage but points outside it (one past the
    /// end is inside).
    RetainedPointerOutsideAllocation {
        root: String,
    },
    StaticSymbolicStorage {
        symbol: String,
    },
    /// Internal readiness interrupt. The selected operation must retain its
    /// inputs and join reflection production rather than classify it as failure.
    ReflectionRequired(jai_semantic_model::TypeInfoSource),
    /// Native visibility requires the original global publication before its
    /// address may escape. This interrupts preparation, not a completed call.
    GlobalInputRequired(Box<super::super::GlobalInputWaitDescriptor>),
    /// The original reflection producer failed with this source-backed cause.
    ReflectionFailure(Box<jai_base::SemanticCause>),
}

impl FaultKind {
    /// Original semantic cause forwarded by execution rather than diagnosed anew.
    pub fn semantic_cause(&self) -> Option<&jai_base::SemanticCause> {
        match self {
            Self::GlobalInitializer(cause) | Self::ReflectionFailure(cause) => Some(cause),
            _ => None,
        }
    }
}

/// An execution outcome distinct from a source declaration failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionTermination {
    /// A supervised callback failed. The compilation owns the original outcome.
    CallbackFailed,
    /// Terminal handoff stopped guest work alongside an outstanding Thread.
    WorkerShutdown,
    Cancelled,
    /// The original outcome is unknown; native work may still be in flight.
    OutcomeUnknown,
    ResourceLimit {
        kind: ExecutionLimit,
    },
    HostUnavailable {
        service: HostService,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionLimit {
    CompilerStack,
    CodeRendering,
    Deadline,
    InstructionBudget,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostService {
    Debugger,
    ForeignCall,
    Output,
    CompilerWorkspace,
}

pub use jai_jir::OperationSite as FaultSite;

type InlineSite = (jai_jir::InlineKind, jai_base::DiagnosticSourceSpan);

#[derive(Clone)]
pub struct ExecutionSite {
    pub(super) product: std::sync::Arc<super::super::ExecutableInputProduct>,
    pub(super) body: jai_jir::ExecutableBodyKey,
    pub(super) site: Option<FaultSite>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fault(Box<FaultDetail>);

// Successful operations should not reserve stack space for diagnostic payloads.
const _: () = assert!(size_of::<Fault>() <= 2 * size_of::<usize>());

impl std::ops::Deref for Fault {
    type Target = FaultDetail;
    fn deref(&self) -> &FaultDetail {
        &self.0
    }
}
impl std::ops::DerefMut for Fault {
    fn deref_mut(&mut self) -> &mut FaultDetail {
        &mut self.0
    }
}

/// The diagnostic and custody of a failed execution, allocated only on failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FaultDetail {
    pub message: String,
    /// Primary source location when the failing resource has its own declaration.
    pub location: Option<jai_base::DiagnosticSourceSpan>,
    /// JIR source anchor when the failing value has no retained source snapshot.
    pub source_span: Option<jai_jir::SourceSpan>,
    pub kind: FaultKind,
    /// The report observation that terminated this job, if any.
    pub compiler_report: Option<Box<CompilerReportAbort>>,
    /// Innermost last: the body and JIR site of each active call.
    pub trace: Vec<ExecutionSite>,
    /// Captured once by the failing site's owner. `Some` can record that the
    /// actual site has no retained source; an outer call cannot replace it.
    halt: Option<FaultHalt>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FaultHalt {
    inline: Box<[InlineSite]>,
    location: Option<jai_base::DiagnosticSourceSpan>,
    source_span: Option<jai_jir::SourceSpan>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompilerReportAbort {
    pub handle: super::super::WorkspaceReportHandle,
    pub id: jai_base::ObservationId,
}

impl ExecutionSite {
    /// The exact executable product whose instruction this site identifies.
    pub(in crate::machine) fn executable_product(
        &self,
    ) -> &std::sync::Arc<super::super::ExecutableInputProduct> {
        &self.product
    }

    pub fn body(&self) -> &jai_jir::ExecutableBodyKey {
        &self.body
    }
    pub fn site(&self) -> Option<FaultSite> {
        self.site
    }
    pub fn function(&self) -> Option<&jai_jir::Function> {
        self.product.function_for(&self.body)
    }
    pub fn source_span(&self) -> Option<jai_jir::SourceSpan> {
        let function = self.function()?;
        match self.site? {
            FaultSite::Instruction(instruction) => {
                function.instruction_metadata(instruction).source
            },
            FaultSite::Terminator(block) => function
                .blocks
                .get(block.0 as usize)
                .and_then(|block| block.terminator_metadata().source),
        }
    }
    pub fn diagnostic_source(&self) -> Option<jai_base::DiagnosticSourceSpan> {
        let function = self.function()?;
        match self.site? {
            FaultSite::Instruction(instruction) => {
                function.instruction_diagnostic_source(instruction)
            },
            FaultSite::Terminator(block) => function.terminator_diagnostic_source(block),
        }
    }
    pub fn inline_sites(&self) -> impl Iterator<Item = InlineSite> + '_ {
        self.function()
            .zip(self.site)
            .into_iter()
            .flat_map(|(function, site)| function.inline_sites(site))
    }
    fn runtime_location(&self) -> Option<jai_base::DiagnosticSourceSpan> {
        let function = self.function()?;
        match self.site? {
            FaultSite::Instruction(instruction) => {
                let metadata = function.instruction_metadata(instruction);
                metadata
                    .runtime_source
                    .as_ref()
                    .map(jai_base::RuntimeSourceSite::span)
                    .or_else(|| metadata.diagnostic_source())
            },
            FaultSite::Terminator(block) => function.blocks.get(block.0 as usize).and_then(|b| {
                b.terminator_metadata()
                    .runtime_source
                    .as_ref()
                    .map(jai_base::RuntimeSourceSite::span)
                    .or_else(|| b.diagnostic_source())
            }),
        }
    }
    pub fn source(&self) -> Option<&jai_base::SourceOriginSnapshot> {
        self.product.source()
    }
}

impl std::fmt::Debug for ExecutionSite {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExecutionSite")
            .field("body", &self.body)
            .field("site", &self.site)
            .finish_non_exhaustive()
    }
}

impl PartialEq for ExecutionSite {
    fn eq(&self, other: &Self) -> bool {
        self.product.identity() == other.product.identity()
            && self.body == other.body
            && self.site == other.site
    }
}

impl Eq for ExecutionSite {}

impl Fault {
    /// Consume the failure to transfer owned diagnostic or source fields.
    pub fn into_detail(self) -> FaultDetail {
        *self.0
    }
    /// Retained source issued by the faulting operation, not a caller frame.
    pub fn halt_location(&self) -> Option<&jai_base::DiagnosticSourceSpan> {
        self.halt.as_ref()?.location.as_ref()
    }

    /// Original loose coordinates when no source allocation was retained.
    pub fn halt_source_span(&self) -> Option<jai_jir::SourceSpan> {
        self.halt.as_ref()?.source_span
    }

    /// Decode can fault before its callee frame exists. Do not infer this
    /// chain from the innermost surviving caller.
    pub fn halt_inline_sites(&self) -> &[InlineSite] {
        self.halt.as_ref().map_or(&[], |halt| &halt.inline)
    }

    pub(crate) fn capture_halt(&mut self, site: Option<&ExecutionSite>) {
        self.halt.get_or_insert_with(|| FaultHalt {
            inline: site
                .into_iter()
                .flat_map(ExecutionSite::inline_sites)
                .collect(),
            location: site.and_then(ExecutionSite::diagnostic_source),
            source_span: site.and_then(ExecutionSite::source_span),
        });
    }

    pub(in crate::machine) fn global_input_required(
        wait: super::super::GlobalInputWaitDescriptor,
    ) -> Self {
        let source = wait.source();
        Self::with_kind(
            "native visibility requires the original global initializer",
            FaultKind::GlobalInputRequired(Box::new(wait)),
        )
        .at_source(source)
    }

    /// Preserve an initializer's source-backed failure across a VM wait.
    pub fn global_initializer(cause: jai_base::SemanticCause) -> Self {
        Self::with_kind(
            cause.diagnostic().message.clone(),
            FaultKind::GlobalInitializer(Box::new(cause)),
        )
    }

    pub fn original_value(reason: OriginalValueRefusal) -> Self {
        let message = match reason {
            OriginalValueRefusal::Missing => "original value root has no retained input",
            OriginalValueRefusal::Memory => {
                "original value root belongs to another execution world"
            },
            OriginalValueRefusal::Layout => {
                "original value root belongs to another execution layout"
            },
            OriginalValueRefusal::Extent => "original value root has a different declared extent",
        };
        Self::with_kind(message, FaultKind::OriginalValue(reason))
    }

    pub fn foreign(error: jai_ffi::FfiError) -> Self {
        let message = error.to_string();
        let kind = match error {
            jai_ffi::FfiError::Layout(failure) => FaultKind::Layout(Box::new(failure)),
            _ => FaultKind::Execution,
        };
        Self::with_kind(message, kind)
    }

    pub fn layout(error: jai_semantic_model::LayoutError) -> Self {
        let failure = error.into_failure();
        Self::with_kind(
            jai_semantic_model::render_layout_failure(&failure.cause),
            FaultKind::Layout(Box::new(failure)),
        )
    }

    fn with_kind(message: impl Into<String>, kind: FaultKind) -> Self {
        Self(Box::new(FaultDetail {
            message: message.into(),
            location: None,
            source_span: None,
            kind,
            compiler_report: None,
            trace: Vec::new(),
            halt: None,
        }))
    }

    pub fn new(message: impl Into<String>) -> Self {
        Self::with_kind(message, FaultKind::Execution)
    }

    pub fn program_behavior(kind: ProgramBehaviorKind, message: impl Into<String>) -> Self {
        Self::with_kind(message, FaultKind::ProgramBehavior(kind))
    }

    /// Reject program-supplied Compiler arguments without classifying a VM failure.
    pub fn compiler_input(message: impl Into<String>) -> Self {
        Self::program_behavior(ProgramBehaviorKind::CompilerInput, message)
    }

    /// Report an unavailable declared library or symbol at the foreign boundary.
    pub fn foreign_library(message: impl Into<String>) -> Self {
        Self::program_behavior(ProgramBehaviorKind::ForeignLibrary, message)
    }

    pub fn compiler_report(message: String, report: CompilerReportAbort) -> Self {
        let mut fault = Self::new(message);
        fault.compiler_report = Some(Box::new(report));
        fault
    }

    pub(in crate::machine) fn compiler_stack() -> Self {
        Self::with_kind(
            "Code syntax exceeds the compiler stack budget",
            FaultKind::Terminated(ExecutionTermination::ResourceLimit {
                kind: ExecutionLimit::CompilerStack,
            }),
        )
    }

    pub(in crate::machine) fn code_render_limit(variable: &'static str) -> Self {
        Self::with_kind(
            jai_codetree::CodeTreeError::RenderLimit { variable }.to_string(),
            FaultKind::Terminated(ExecutionTermination::ResourceLimit {
                kind: ExecutionLimit::CodeRendering,
            }),
        )
    }

    pub(crate) fn execution_budget(error: crate::VmExecutionBudgetError) -> Self {
        let reason = match error {
            crate::VmExecutionBudgetError::InstructionLimitExceeded => {
                ExecutionTermination::ResourceLimit {
                    kind: ExecutionLimit::InstructionBudget,
                }
            },
            crate::VmExecutionBudgetError::CallbackFailed => ExecutionTermination::CallbackFailed,
            crate::VmExecutionBudgetError::WorkerShutdown => ExecutionTermination::WorkerShutdown,
            crate::VmExecutionBudgetError::Cancelled => ExecutionTermination::Cancelled,
            crate::VmExecutionBudgetError::DeadlineExceeded => {
                ExecutionTermination::ResourceLimit {
                    kind: ExecutionLimit::Deadline,
                }
            },
        };
        Self::with_kind(error.message(), FaultKind::Terminated(reason))
    }

    pub(in crate::machine) fn initializer_terminated(
        reason: ExecutionTermination,
        diagnostic: &jai_base::Diagnostic,
    ) -> Self {
        Self::with_kind(diagnostic.message.clone(), FaultKind::Terminated(reason))
    }

    pub fn debug_break() -> Self {
        Self::with_kind(
            "A breakpoint was hit during compile-time execution, but no debugger is attached.",
            FaultKind::Terminated(ExecutionTermination::HostUnavailable {
                service: HostService::Debugger,
            }),
        )
    }

    /// Describes a host provider error; the suspended machine adds its trace.
    pub fn host_effect(
        request: &jai_comptime_protocol::HostEffectRequest,
        error: impl std::fmt::Display,
    ) -> Self {
        let (kind, service) = match request {
            jai_comptime_protocol::HostEffectRequest::CallForeignByName { .. } => {
                ("foreign call", HostService::ForeignCall)
            },
            jai_comptime_protocol::HostEffectRequest::Output { .. } => {
                ("output", HostService::Output)
            },
            jai_comptime_protocol::HostEffectRequest::CompilerWorkspace { .. } => (
                "Compiler workspace operation",
                HostService::CompilerWorkspace,
            ),
        };
        Self::with_kind(
            format!("compile-time {kind} host effect failed: {error}"),
            FaultKind::Terminated(ExecutionTermination::HostUnavailable { service }),
        )
    }

    pub fn at_source(mut self, source: Option<jai_jir::SourceSpan>) -> Self {
        if self.location.is_none() && self.source_span.is_none() {
            self.source_span = source;
        }
        self
    }

    pub(in crate::machine) fn at_jir_source(
        mut self,
        runtime: Option<&jai_base::RuntimeSourceSite>,
        diagnostic: Option<jai_base::DiagnosticSourceSpan>,
        source: Option<jai_jir::SourceSpan>,
        inline: impl Iterator<Item = InlineSite>,
    ) -> Self {
        if self.halt.is_some() {
            return self;
        }
        let location = runtime
            .map(jai_base::RuntimeSourceSite::span)
            .or(diagnostic);
        self.halt = Some(FaultHalt {
            inline: inline.collect(),
            location: location.clone(),
            source_span: source,
        });
        if self.location.is_none() && self.source_span.is_none() {
            self.location = location;
            if self.location.is_none() {
                self.source_span = source;
            }
        }
        self
    }

    pub fn source_span(&self) -> Option<jai_jir::SourceSpan> {
        self.location
            .as_ref()
            .map(|location| {
                let anchor = location.anchor();
                jai_jir::SourceSpan {
                    file: anchor.file,
                    range: anchor.span,
                }
            })
            .or(self.source_span)
    }
}

impl std::fmt::Display for Fault {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)?;
        for site in self.trace.iter().rev() {
            let name = site
                .function()
                .and_then(|function| function.debug_name.as_deref());
            if let Some(span) = site.diagnostic_source().or_else(|| site.runtime_location()) {
                let file = &span.source().source;
                let pos = file.lines.position(span.range().start);
                write!(
                    formatter,
                    "\n  at {} ({}:{}:{})",
                    name.unwrap_or("#run"),
                    jai_base::path_display(&file.path),
                    pos.line + 1,
                    pos.column + 1
                )?;
            } else if let Some(name) = name {
                write!(formatter, "\n  at {name}")?;
            }
        }
        Ok(())
    }
}
