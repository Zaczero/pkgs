mod api;
// LLVM's generated C API types keep upstream spellings verbatim.
#[expect(
    dead_code,
    non_snake_case,
    non_upper_case_globals,
    reason = "generated LLVM C bindings preserve upstream names and signatures"
)]
mod bindings;
mod inlining;
mod loader;
mod module;
mod target;

// Cargo features are additive: the static backend replaces the dynamic loader
// in this crate, but cannot turn off its manifest dependency. Mark the
// intentional configuration-specific non-use for Cargo's dependency lint.
#[cfg(feature = "static-llvm")]
use libloading as _;
pub use loader::{Llvm, LlvmError, LlvmErrorKind, LlvmSource, library_search_candidates};
pub use module::*;
pub use target::{
    CodeGenLevel, CodegenMode, CodegenProcess, PassOptions, RelocationModel, SizeOptimization,
    TargetMachine, host_cpu_features, host_cpu_name,
};
#[cfg(all(windows, feature = "static-llvm"))]
use windows_sys as _;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagnosticSeverity {
    Error,
    Warning,
    Remark,
    Note,
    Unknown(u32),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Diagnostic {
    pub severity: DiagnosticSeverity,
    pub message: String,
}
