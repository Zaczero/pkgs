use super::*;

mod control;

mod debug_documents;
mod emit;
pub use emit::inspect_native;
mod error;
mod link;

mod options;
mod output;

mod prepared;
mod publication_fs;

pub(crate) use control::{NativeBuildControl, finish_custody_result, successful_custody_warnings};
use control::{PublicationTicket, admit_native_publication};
pub use emit::{NativeBuildResult, NativeEmissionContext, StagedNative, stage_certified_native};
pub use error::{NativeBuildError, NativeContextFrame, NativeFailure, NativeUnsupportedOperation};
pub use jai_semantic_model::LibraryRequirement;
pub use link::RUNTIME_ARCHIVE_PATH;
use link::{append_resolved_library_request, link_with_telemetry, native_linker};
pub use options::NativeBuildOptions;
#[cfg(test)]
use output::rename_native_output;
pub use output::{DebugSourceArtifact, NativeBuildArtifact};
use output::{GeneratedFileKind, GeneratedNativeFiles, commit_native_output};
pub use prepared::{DriverNativeStartupPlan, PreparedNativeOutput};

fn file_size(path: &Path) -> Option<u64> {
    std::fs::metadata(path).ok().map(|metadata| metadata.len())
}

#[cfg(test)]
mod tests;
