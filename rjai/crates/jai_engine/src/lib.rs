#![forbid(unsafe_code)]

/// The compiler home whose `modules/` directory holds the standard modules.
/// For a development build this is the source checkout; for an installed
/// compiler it is the directory containing `bin/` and `modules/`.
///
/// The path comes from the running compiler executable, so eager evaluation,
/// deferred compile-time execution, and child workspaces use the same owner.
pub fn compiler_base_path() -> Result<Vec<u8>, String> {
    let distribution = jai_base::CompilerDistribution::current()?;
    Ok(jai_base::path_to_bytes(distribution.root()))
}

mod build_options;
mod effects;
mod unit_key;
mod workspace;

pub use build_options::*;
pub use effects::{
    AdmittedEffectOrder, EffectError, EffectExpressionPosition, EffectOrderKey, EffectRequest,
    EffectResource, EffectSourcePosition, ExecutionCausalClock, ExecutionCausalCut,
    ExecutionCausalDomain, ExecutionCausalOrigin, ExecutionOrderAmbiguity, ExecutionOrderPosition,
    canonicalize_effects, select_execution_frontier,
};
pub use jai_comptime_protocol::{CompilerReportMode, Refused, TypecheckedInterest};
pub use unit_key::{
    CodeTreeProjectionId, CodegenFunctionId, CodegenUnitId, ComptimeTaskId, ComptimeTaskKey,
    ConstEvalId, ContinuationId, DeclId, ModuleInstanceId, NameUseKey, ProcInstanceId, Revision,
    SemanticWorkId, TypeLayoutKey, UnitComptimeTaskKey, UnitKey, UnitRevisionKey,
    WorkspaceRevisionKey,
};
pub use workspace::compiler_message::compiler_message_data;
pub use workspace::inputs::data::{
    CompilerDataAuthority, CompilerDataBacking, CompilerDataContents, CompilerDataIdentity,
    CompilerGlobalData, GlobalDataBacking, global_data_symbol_name,
};
pub use workspace::inputs::{
    CompilerDataSegmentCharacteristics, CompilerDataSegmentIndex, DataSegmentHandle,
    GlobalDataHandle, WorkspaceSource, WorkspaceSourceIndex, WorkspaceSourceKind,
};
pub use workspace::intercepts::{
    ActiveMessageWait, AdmittedMessageDelivery, CompilerMessageCursor, InterceptHandle,
    PreparedActiveMessageWait, PreparedMessageCommit, PreparedMessageDelivery, PreparedMessageRead,
    PreparedMessageWait, WorkspaceMessageIdentity,
};
pub use workspace::intrinsics::{CompilerIntrinsicRequest, CompilerIntrinsicResponse};
pub use workspace::lifecycle::{PreparedAdvance, WorkspaceState};
pub use workspace::link::{
    CustomLinkState, GlobalDataLinkInput, LinkPlanManifest, LinkPlanPublication, PreparedLinkPlan,
};
pub use workspace::messages::{
    WorkspaceMessage, WorkspaceMessageKind, WorkspaceMessageLocation, WorkspaceMessagePayload,
};
pub use workspace::observations::{
    ObservationProjection, ObservationReceipt, ObservedReport, ProjectedObservedReport,
    ReportSources,
};
pub use workspace::operation::{
    AcceptedWorkspaceInputReceipt, CommittedCompilerOperation, CompilerMessageObservation,
    CompilerOperationOutcome, CompilerOperationPrerequisite, CompilerOperationReply,
    OperationCommitReceipt, OperationCommitReceiptKind, PreparedCompilerOperation,
};
pub use workspace::output::{PublishedOutput, WorkspaceCompletion};
pub use workspace::phase::{CompilationPhase, WorkspacePhase, public_compilation_phase};
pub use workspace::publication::{WorkspaceRevisionOwner, WorkspaceRevisionStamp};
pub use workspace::typechecked::{
    TypecheckedCodeEntry, TypecheckedHeaderLocation, TypecheckedProcedureHeader,
};
pub use workspace::{
    FIRST_WORKSPACE_NAME, INVALID_WORKSPACE, RetiredWorkspaceFailure,
    SOURCE_ATTACHMENT_INVALIDATION_MESSAGE, WorkspaceError, WorkspaceHandle, WorkspaceStore,
};
