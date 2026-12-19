// Checking that a prepared program can enter a compiler thread walks the full type graph.
#![recursion_limit = "512"]
#![feature(deref_patterns)]
#![cfg_attr(windows, feature(rename_noreplace))]
#![forbid(unsafe_code)]
//! Native compiler delivery, artifact custody, and structured diagnostics.

// Cargo does not count integration-test imports for normal dependencies.
// This dependency must stay optional: only math_numerics needs GMP/MPFR.
#[cfg(feature = "math-acceptance")]
use rug as _;

mod diagnostics;
pub mod native;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub use diagnostics::{
    DriverDiagnostic, ReportedDriverError, render_diagnostic_report,
    render_diagnostic_report_jsonl_v1, write_developer_ice_report,
    write_diagnostic_report_jsonl_v1, write_numbered_report_jsonl_v1,
};
pub use jai_module_libraries::{
    ArtifactKind, BuildReceipt, FileIdentity, GeneratedBindingsIdentity, HeaderTree,
    InstalledManifest, InstalledProvider, ModuleLibraryIdentity, NativeArtifact, ProviderAbi,
    ProviderBuild, ProviderCatalog, ProviderError, ProviderInputs, ProviderUse,
    SelectedProviderArtifact,
};
pub use jai_telemetry::{
    MemoryMarker as TelemetryMemoryMarker, Metric as TelemetryMetric, Phase as TelemetryPhase,
    PhaseId as TelemetryPhaseId, PhaseRecord as TelemetryPhaseRecord,
    ProcessState as TelemetryProcessState, RunLabels as TelemetryRunLabels,
    SourceRecord as TelemetrySourceRecord, StorageState as TelemetryStorageState,
    SubprocessRecord as TelemetrySubprocessRecord, Telemetry, TelemetryConfig, TelemetryHandle,
    TelemetryIdentity, TelemetryMode, TelemetryOutputMode, TelemetrySnapshot,
};
pub use native::{
    DebugSourceArtifact, NativeBuildArtifact, NativeBuildError, NativeBuildOptions,
    NativeContextFrame, NativeFailure, NativeUnsupportedOperation, RUNTIME_ARCHIVE_PATH,
};

#[derive(Debug, thiserror::Error)]
pub enum DriverError {
    #[error(transparent)]
    CompilerStack(#[from] jai_base::CompilerStackSpawnError),
    #[error("{0}")]
    Diagnostic(DriverDiagnostic),
    /// A typed driver failure and its canonical report at the public boundary.
    #[error(transparent)]
    Reported(ReportedDriverError),
    #[error("{0}")]
    NativeBuild(NativeBuildError),
}
