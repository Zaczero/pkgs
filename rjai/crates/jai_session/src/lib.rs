//! Demand-driven workspace coordination. Pure workers observe immutable scope
//! facts; only the serial coordinator admits source or executes effects.

#![forbid(unsafe_code)]
#![recursion_limit = "512"]
#![deny(clippy::disallowed_types)]

mod build;
pub mod checks;
mod ctfe;
mod diagnostics;
pub mod doc;
pub mod scheduler;
mod session;
mod wait_graph;
mod workspace;

pub use build::{
    CheckResult, EvalInput, InvocationArguments, InvocationSources, NativeBuildPlanOutput,
    SessionConfig, SessionError, SessionRunner, StartupPlan, build_native_program, check_entry,
    eval,
};
pub use ctfe::Termination;
pub use jai_core::telemetry::{TimingMode, TimingTotals};
pub use jai_engine::{BuildOptions, OutputType};
pub use jai_semantic_model::{LibraryRequirement, Target};
pub use scheduler::SessionStep;
pub use session::inspect::{
    AssemblyProcedure, CodeSelection, Inspection, ProcedureSelector, inspect, inspect_code,
};
pub use session::{
    BodyEdit, CompilerMessage, EmittedTarget, ExternalLink, MessagePoll, MultiWorkspaceSession,
    NativeBuildOutcome, OutputWorkspace, ProcedureBody, SessionReply, SessionRequest,
    TargetDelivery, TargetPublisher, WorkspaceId, check_entry_with_reports,
    plan_native_invocation_with_publisher, plan_native_program, plan_native_program_with_publisher,
    run_default_metaprogram, run_metaprogram,
};
pub use workspace::{module_candidate_identity, module_candidates};
