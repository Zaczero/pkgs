#![cfg_attr(target_os = "linux", forbid(unsafe_code))]
#![cfg_attr(not(target_os = "linux"), deny(unsafe_code))]

mod c_toolchain;
mod coff;
mod compiler_sections;
mod control;
mod custody;
mod elf_linkage;
mod error;
mod execution;
mod invocation;
mod linker;
mod macho;
mod plan;
mod runtime_archives;
mod snapshot;
mod tool_resolution;

pub use c_toolchain::{system_library_directory, system_library_directory_with_control};
pub use compiler_sections::CompilerSections;
pub use control::{LinkCancellation, LinkCanceller, LinkControl, link_cancellation};
pub use custody::{
    CleanupCause, CleanupOperation, FileCustody, FileCustodyReport, RetainedPath, RetainedPathKind,
};
pub use elf_linkage::exclude_elf_debug_index;
pub use error::{LinkError, LinkPlanError, LinkerCause, ToolSearchSource};
pub use execution::{ExecutionError, ExecutionHost, ExecutionOptions, execution_command};
pub use invocation::LinkerProcessEvent;
pub use jai_module_libraries::{
    AARCH64_LINUX_TRIPLE, Aarch64Environment, Aarch64RuntimeArchives, RuntimeEnvironmentError,
};
pub use linker::{LinkedArtifact, LldLinker, PreparedLink};
pub use macho::link_dsym;
pub use plan::{ArchiveInput, LinkPlan, OutputKind, StartupPlan};
pub use runtime_archives::{DevelopmentArchives, RuntimeLinkInputs};
pub use snapshot::{
    SnapshotPublicationError, validate_snapshot_artifact, validate_snapshot_object,
};

fn path_is_file(path: &std::path::Path) -> Result<bool, LinkError> {
    jai_base::if_present(std::fs::metadata(path))
        .map(|metadata| metadata.is_some_and(|metadata| metadata.is_file()))
        .map_err(|error| LinkError::Driver {
            operation: "inspect file",
            message: format!("{}: {error}", path.display()),
        })
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    reason = "fixture path assertions intentionally use the standard boolean probes"
)]
mod tests;
