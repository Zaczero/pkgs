#![forbid(unsafe_code)]
#![cfg_attr(windows, feature(windows_by_handle))]

#[cfg(not(all(
    target_pointer_width = "64",
    target_endian = "little",
    any(target_arch = "x86_64", target_arch = "aarch64"),
    any(
        target_os = "linux",
        target_os = "macos",
        all(target_os = "windows", target_env = "msvc")
    ),
)))]
compile_error!(
    "unsupported compiler host: expected x64 or little-endian ARM64 on Linux, macOS or Windows MSVC"
);

mod aggregate_alignment;
pub use aggregate_alignment::{AggregateAlignment, PlacementStep, RecordExtent, checked_align_up};
/// Prefix for an ordinal-backed `_` field. `$` cannot occur in an authored
/// identifier. Reflection exposes the spelling, not this storage key.
pub const ANONYMOUS_FIELD_PREFIX: &str = "$anonymous_field";
mod anonymous_type;
mod build_counters;
mod compiler_identity;
pub mod concurrency;
mod debug_sources;
mod diagnostics;
mod dispatch;
mod fingerprint;
mod flags;
#[doc(hidden)]
pub use bitflags::bitflags as impl_bitflags;
mod inlining;
pub mod io;
mod observations;
mod paths;
mod procedure;
mod revised;
mod runtime_check_mode;
pub mod scalar;
mod semantic_demand;
mod semantic_ids;
mod source;
mod source_coordinates;
mod source_input;
mod source_owner;
mod stack;
mod symbol;
mod terminal;
mod text_range;
pub mod ticket;
mod type_info_id;
mod type_nesting;
mod unit;
mod worker_cap;

pub use anonymous_type::{
    AnonymousTypeIdentity, AnonymousTypeSyntaxIdentity, structural_fingerprint,
};
pub use build_counters::{
    BuildCounter, BuildCounterBucket, BuildCounterOwner, BuildCounterSnapshot, BuildCounterValues,
    BuildCounters, BuildPhase, BuildSourceCounter, BuildSourceCounts, BuildSourceKey, BuildWorld,
};
pub use compiler_identity::{
    COMPILER_BUILD_DATE_UTC, COMPILER_NAME, COMPILER_VERSION, compiler_build_description,
    compiler_version_label, compiler_version_number,
};
pub use concurrency::{GroupPanic, compiler_ranges};
pub use debug_sources::{
    DebugDocumentId, DebugSourceDocument, DebugSourceDocuments, DebuggerSourceProjections,
};
pub use diagnostics::{
    ALL_DIAGNOSTIC_IDENTITY_KINDS, ALL_DIAGNOSTIC_NAMESPACES, Diagnostic, DiagnosticArgument,
    DiagnosticCascadeGroup, DiagnosticCode, DiagnosticControl, DiagnosticFields,
    DiagnosticGroupOrder, DiagnosticIdentity, DiagnosticIdentityKind, DiagnosticLocation,
    DiagnosticNamespace, DiagnosticRenderer, DiagnosticReport, DiagnosticReportRecord,
    DiagnosticSourceOrder, DiagnosticStyle, DiagnosticView, DiagnosticWorkspace, RenderOptions,
    Severity, SourceAnchor, append_diagnostic_occurrence, render_highlighted_line,
};
pub use dispatch::*;
pub use fingerprint::{Fnv64, Hex, fnv1a};
pub use inlining::{Inlining, ProcedurePolicy};
pub use io::if_present;
pub use observations::{CompileTimeTermination, ObservationId, ObservationScope};
pub use paths::{CompilerDistribution, DistributionLayout};
pub use procedure::{ArgumentConversionPolicy, ProcFlags, ProcedureDirectives};
pub use revised::{Revised, next_revision};
pub use runtime_check_mode::RuntimeCheckMode;
pub use rustc_hash::FxBuildHasher;
pub use scalar::{
    DivRem, IntBinaryOp, IntFault, IntRepr, IntResult, IntWidth, SignedMinNegOne, Word, eval_neg,
    eval_word, signed_min_neg_one,
};
#[doc(hidden)]
pub use semantic_demand::{DiagnosticOccurrence, SemanticCause, SemanticDemand};
pub use semantic_ids::{ConstId, PRIVATE_SEMANTIC_RECORD_BIT, TypeId};
pub use source::{
    DiagnosticSource, DiagnosticSourceArena, DiagnosticSourceOrigin, DiagnosticSourceRef,
    DiagnosticSourceSpan, DiagnosticSourceSpanError, FileId, GeneratedSource, LineIndex,
    LinePosition, SourceAppendError, SourceDb, SourceDbAdmission, SourceDbAppend,
    SourceDbAppendBatch, SourceDbAppendLease, SourceFile, SourceIssuanceCounter, SourceIssuanceId,
    SourceKind, SourceOrigin, SourceOriginParent, SourceOriginSnapshot, SourceRangeReplacement,
    SourceRevision, SourceSnapshotIdentity, Vfs, VfsFile, VfsLayer, path_display,
    path_display_for_machine, path_from_bytes, path_from_string, path_to_bytes, path_to_string,
};
pub use source_coordinates::{
    AdmissionSourceSpan, AdmittedContentPiece, DebuggerSourceProjection,
    GeneratedDebugSourceBinding, ProjectedAdmissionRange, ProjectedSourceRange, RuntimeSourceSite,
    SourceAdmissionProjection, SourceCoordinateContext, SourceMaterializationExtension,
    SourceProjectionError, physical_source_range,
};
pub use source_input::{CompilerSourceInput, SourceAdmissionInput};
pub use source_owner::{
    InstanceSourceOwner, SourceOwnerIdentity, TemplateSourceOwner, TemplateSourceOwnerIssuer,
};
pub use stack::{
    COMPILER_DESCENT_BUDGET, COMPILER_STACK_SIZE, CompilerStackSpawnError, DESCENT_BUDGET_VARIABLE,
    assert_stack_floor_configured, initialize_stack_floor, initialize_stack_floor_with_size,
    run_on_compiler_stack, spawn_compiler_thread, stack_exhausted, stack_exhausted_with_reserve,
    stack_floor_is_configured, try_run_on_compiler_stack,
};
pub use symbol::Symbol;
pub use terminal::{escape_terminal_controls, escape_terminal_controls_preserving_lines};
pub use text_range::{TextRange, innermost_enclosing};
pub use ticket::TicketSource;
pub use type_info_id::TypeInfoId;
pub use type_nesting::{MAX_TYPE_NESTING, TypeNesting, TypeNestingProvenance};
pub use unit::{
    ModuleParameterSetKey, ModuleRootFingerprint, ProgramParameterSetFingerprint, SourceAdmission,
    UnitFingerprint, UnitId, UnitInstanceFingerprint, UnitInstanceKey, UnitOwner, UnitOwners,
    UnitOwnersAppend, UnitOwnersError, UnitSyntaxSite, WorkspaceSourceDestination,
};
pub use worker_cap::WorkerCap;

/// The compiler's hash maps key on interned ids and short names from its own
/// tables, never on input chosen by someone trying to collide them, so they
/// use a fast multiply-xor hash rather than the SipHash the standard library
/// defaults to for untrusted keys.
pub type HashMap<K, V> = std::collections::HashMap<K, V, rustc_hash::FxBuildHasher>;
pub type HashSet<T> = std::collections::HashSet<T, rustc_hash::FxBuildHasher>;

#[cfg(test)]
#[path = "build_metadata.rs"]
mod build_metadata;

/// A compiler resource ceiling read at the start of the owning operation.
/// Values are unsigned decimal counts; absent or malformed settings use the default.
#[derive(Clone, Copy)]
pub struct ResourceLimit {
    pub variable: &'static str,
    pub default: usize,
}

impl ResourceLimit {
    pub fn configured(self) -> usize {
        std::env::var(self.variable)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(self.default)
    }
}
