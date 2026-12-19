//! Opt-in coordinator-owned workspace operations. No workspace callback runs
//! while the interpreter's mutable machine borrow is live.

use std::rc::Rc;

use jai_comptime_protocol::CompilerMessageData;
use jai_jir::ExecutableBodyKey;

use super::{
    ExecutionArgument, ExecutionInputs, Fault, Machine, Outcome, Run, WorkspaceOperation,
    WorkspaceRequestIdentity, exec,
};
use crate::VmExecutionBudget;

/// The exact suspended activation. Dropping this receipt abandons it, like an
/// ordinary VM run receipt. It cannot be resumed on a different `Machine`.
#[must_use]
#[derive(Debug)]
pub struct WorkspaceContinuation(Box<Run>);

/// A request and its one-shot completion authority. The operation has no
/// borrowed guest state and can be serviced while other activations run.
#[derive(Debug)]
pub struct WorkspaceYield {
    pub identity: WorkspaceRequestIdentity,
    pub operation: WorkspaceOperation,
    pub continuation: WorkspaceContinuation,
}

pub enum WorkspaceStepOutcome {
    Vm(Outcome),
    Workspace(Box<WorkspaceYield>),
}

/// Checked `*Type_Info` projections keyed by nodes of the issued primary
/// revision. Their local IDs have no meaning in the waiting image.
pub type NodeDescriptors = jai_base::HashMap<jai_codetree::CodeNodeId, super::WorkspaceDescriptor>;

/// One scoped file of an intercepted compilation. A program is not itself
/// imported by name and has no import filename. These are inspection facts,
/// not FILE or IMPORT event handles for targeting a build string.
#[derive(Debug)]
pub struct CheckedLoad {
    pub unit: jai_base::UnitId,
    pub file: jai_base::FileId,
    pub from_a_string: bool,
    pub module: CheckedModule,
}

#[derive(Debug)]
pub enum CheckedModule {
    Program,
    /// Shared #module_parameters code has a file but no enclosing import.
    Common,
    /// The graph's own filename is also the module entry.
    Imported {
        name: &'static str,
    },
    /// A separate file loaded into a named module.
    Loaded {
        name: &'static str,
        entry: Vec<u8>,
    },
}

/// The producer's projections for the primary graph. Edited syntax is not
/// an authored declaration projection and cannot claim its source links.
#[derive(Debug)]
pub struct CheckedView {
    /// Header projections referenced by checked calls. Each is a separate
    /// source owner; its node IDs are not in the primary tree's domain.
    pub providers: jai_base::HashMap<jai_codetree::CodeTreeOwnerId, (NodeDescriptors, CheckedLoad)>,
    pub descriptors: NodeDescriptors,
    pub load: Option<CheckedLoad>,
    pub workspace: i64,
}

/// An independently pinned subtree of a checked wave. Node IDs are local to
/// this part, even when two parts were observed by one wait.
#[derive(Debug)]
pub struct CheckedPart {
    pub payload: jai_comptime_protocol::CompilerMessagePayload,
    pub graph: std::sync::Arc<jai_codetree::CodeGraphImage>,
    pub view: Box<CheckedView>,
}

/// A pending reply does not own previously published guest records. Pass
/// `Arc::downgrade` of the producer's lease. The coordinator must serialize
/// producer destruction with guest execution, including `resume_workspace`.
/// Resuming a delivery after lease expiry faults before encoding.
#[derive(Debug)]
pub struct MessageDelivery {
    pub storage: std::sync::Weak<super::WorkspaceMessages>,
    pub message: Box<CompilerMessageData>,
    /// Original graph pins for TYPECHECKED, never reconstructed from mutable
    /// guest fields. Empty for other messages.
    pub parts: Vec<CheckedPart>,
}

/// Detached replies; the VM encodes records using the waiting body's frozen
/// guest layout. A coordinator with an open but empty queue keeps the wait
/// parked. `Message(None)` means an exhausted or closed intercept, not pending.
#[derive(Debug)]
pub enum CleanWorkspaceReply {
    Unit,
    WorkspaceId(i64),
    CheckMode(jai_comptime_protocol::CheckMode),
    Count(u64),
    Bytes(Vec<u8>),
    ByteLists(Vec<Vec<u8>>),
    CommandLine {
        user: Vec<Vec<u8>>,
        system: Vec<Vec<u8>>,
    },
    /// The resolved ID names the executing activation's own workspace.
    CurrentTypeTable,
    TypeTable(Option<super::WorkspaceDescriptor>),
    SourceFiles {
        files: Vec<Vec<u8>>,
        strings: Vec<Vec<u8>>,
    },
    BuildOptions {
        options: Box<jai_engine::BuildOptions>,
        command_line: Vec<Vec<u8>>,
    },
    DataSegment {
        handle: super::WorkspaceDataSegment,
        will_be_created: bool,
        token: super::CompilerDataToken,
    },
    GlobalData {
        handle: super::WorkspaceGlobalData,
        byte_count: u64,
        token: super::CompilerDataToken,
    },
    Message(Option<MessageDelivery>),
    Fault(String),
}

#[allow(
    clippy::result_large_err,
    reason = "workspace stepping preserves the located Fault returned by ordinary VM entry and resume"
)]
impl Machine {
    /// Execute until a coordinator-owned workspace request or an ordinary VM
    /// stop. `Program::serve_workspace` is not called for these requests.
    pub fn run_yielding_workspace(
        &mut self,
        inputs: Rc<dyn ExecutionInputs>,
        entry: &ExecutableBodyKey,
        arguments: &[ExecutionArgument],
        budget: Option<&VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    ) -> Result<WorkspaceStepOutcome, Fault> {
        let outcome = self.run_entry(
            inputs,
            entry,
            (None, exec::EntryMode::YieldWorkspace),
            arguments,
            budget,
            arithmetic_overflow_check,
        )?;
        self.workspace_step(outcome)
    }

    /// Classify the outcome of an ordinary binder, effect or dependency
    /// resume performed on an opted-in run. Other outcomes pass through.
    pub fn workspace_step(&self, outcome: Outcome) -> Result<WorkspaceStepOutcome, Fault> {
        let request = match &outcome {
            Outcome::Suspended { dependency, run } if dependency == exec::WORKSPACE_WAIT => {
                let resident = self.resident_run(run).map_err(|why| {
                    Fault::new(format!("workspace continuation refused: {why:?}"))
                })?;
                exec::workspace_request(&resident)
                    .map(|(identity, operation)| (identity.clone(), operation.clone()))
            },
            _ => None,
        };
        if let Some((identity, operation)) = request {
            let Outcome::Suspended { run, .. } = outcome else {
                unreachable!()
            };
            return Ok(WorkspaceStepOutcome::Workspace(Box::new(WorkspaceYield {
                identity,
                operation,
                continuation: WorkspaceContinuation(run),
            })));
        }
        Ok(WorkspaceStepOutcome::Vm(outcome))
    }

    /// Consume an admitted workspace wait, install the reply, and continue at
    /// the next instruction. A refusal or malformed reply faults this run;
    /// no workspace operation is replayed. Use the same budget as at entry.
    pub fn resume_workspace(
        &mut self,
        WorkspaceContinuation(mut run): WorkspaceContinuation,
        reply: CleanWorkspaceReply,
        budget: Option<&VmExecutionBudget>,
    ) -> Result<WorkspaceStepOutcome, Fault> {
        self.reconcile_roots();
        {
            let resident = self
                .resident_run(&run)
                .map_err(|why| Fault::new(format!("workspace continuation refused: {why:?}")))?;
            if exec::workspace_request(&resident).is_none() {
                return Err(Fault::new(
                    "the activation is not waiting on a workspace operation",
                ));
            }
        }
        let (publication, resident) = self.take_run(&mut run);
        let machine = &mut *publication.machine;
        let outcome = exec::resume_workspace(machine, resident, reply, budget)?;
        let outcome = machine.retain_outcome(outcome);
        machine.workspace_step(outcome)
    }
}
