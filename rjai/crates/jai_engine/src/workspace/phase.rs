//! The public workspace phase and its projection onto Jai's `Compilation_Phase`.

use serde::{Deserialize, Serialize};

/// Full build lifecycle. `jai check` can execute required compile-time
/// evaluations, but does not publish target code or invoke the linker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum WorkspacePhase {
    Created,
    SourcesOpen,
    Parsing,
    Resolving,
    Typechecking,
    TargetCodeReady,
    LinkPlanReady,
    Linking,
    Complete,
    Failed,
    Cancelled,
}

pub(super) fn record_transition(workspace: &str, phase: WorkspacePhase) {
    let phase = match phase {
        WorkspacePhase::Created => "created",
        WorkspacePhase::SourcesOpen => "sources_open",
        WorkspacePhase::Parsing => "parsing",
        WorkspacePhase::Resolving => "resolving",
        WorkspacePhase::Typechecking => "typechecking",
        WorkspacePhase::TargetCodeReady => "target_code_ready",
        WorkspacePhase::LinkPlanReady => "link_plan_ready",
        WorkspacePhase::Linking => "linking",
        WorkspacePhase::Complete => "complete",
        WorkspacePhase::Failed => "failed",
        WorkspacePhase::Cancelled => "cancelled",
    };
    jai_telemetry::milestone(jai_telemetry::MilestoneName::WorkspacePhase { workspace, phase });
}

include!("../../generated/compilation_phase.rs");

/// The public `Compilation_Phase` a workspace phase reports. Internal phases
/// are richer, so the projection is not one to one: every phase before
/// typechecking reports `ALL_SOURCE_CODE_PARSED`, every terminal phase
/// `POST_WRITE_EXECUTABLE`, and `LinkPlanReady` projects to
/// `READY_FOR_CUSTOM_LINK_COMMAND` (issued only for custom links).
pub fn public_compilation_phase(phase: WorkspacePhase) -> CompilationPhase {
    match phase {
        WorkspacePhase::Created
        | WorkspacePhase::SourcesOpen
        | WorkspacePhase::Parsing
        | WorkspacePhase::Resolving => CompilationPhase::AllSourceCodeParsed,
        WorkspacePhase::Typechecking => CompilationPhase::TypecheckedAllWeCan,
        WorkspacePhase::TargetCodeReady => CompilationPhase::AllTargetCodeBuilt,
        WorkspacePhase::Linking => CompilationPhase::PreWriteExecutable,
        WorkspacePhase::Complete | WorkspacePhase::Failed | WorkspacePhase::Cancelled => {
            CompilationPhase::PostWriteExecutable
        },
        WorkspacePhase::LinkPlanReady => CompilationPhase::ReadyForCustomLinkCommand,
    }
}
