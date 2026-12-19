//! Qualified binder reads and replies for a resident VM activation.

use std::sync::Arc;

use jai_jir::ExecutableBodyKey;
use jai_semantic_model::TypeId;

use super::decode::{Kind, Slot};
use super::exec::{Pending, Run};
use super::memory::StorageInputDemand;
use super::{ExecutionArgument, Fault, Machine, ResumeRefusal};

#[derive(Clone)]
/// The exact qualified binder read held by a waiting run.
pub struct BinderWaitDescriptor {
    ticket: Arc<()>,
    pub(super) demand: Arc<StorageInputDemand>,
}

impl BinderWaitDescriptor {
    pub fn key(&self) -> jai_jir::BinderInputKey {
        self.demand.key
    }

    pub fn storage_type(&self) -> TypeId {
        self.demand.ty
    }

    pub fn body(&self) -> &ExecutableBodyKey {
        &self.demand.body
    }
}

impl std::fmt::Debug for BinderWaitDescriptor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BinderWaitDescriptor")
            .field("key", &self.key())
            .field("body", self.body())
            .field("storage_type", &self.storage_type())
            .finish()
    }
}

impl PartialEq for BinderWaitDescriptor {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.ticket, &other.ticket)
    }
}

impl Eq for BinderWaitDescriptor {}

#[derive(Clone)]
/// A typed value prepared for the key and wait ticket returned by the VM.
pub struct BinderInputReply {
    wait: BinderWaitDescriptor,
    key: jai_jir::BinderInputKey,
    value: ExecutionArgument,
}

impl BinderInputReply {
    /// Construct a request; the VM authenticates its key, ticket, type and owner.
    pub fn new(
        wait: &BinderWaitDescriptor,
        key: jai_jir::BinderInputKey,
        value: ExecutionArgument,
    ) -> Self {
        Self {
            wait: wait.clone(),
            key,
            value,
        }
    }
}

impl Machine {
    /// Prepare an admitted value for the exact type and ticket of a binder read.
    pub fn binder_input_reply(
        &self,
        wait: &BinderWaitDescriptor,
        value: ExecutionArgument,
    ) -> Result<BinderInputReply, Fault> {
        if !value.belongs_to(self) || value.representation().len() as u64 != wait.demand.extent() {
            return Err(Fault::new(
                "binder input belongs to another machine or has the wrong extent",
            ));
        }
        let value = value
            .for_binder(wait.demand.universe, wait.demand.ty)
            .ok_or_else(|| Fault::new("binder input has a different semantic type"))?;
        Ok(BinderInputReply::new(wait, wait.key(), value))
    }
}

impl std::fmt::Debug for BinderInputReply {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BinderInputReply")
            .field("wait", &self.wait)
            .field("key", &self.key)
            .field("typing", &self.value.typing())
            .finish()
    }
}

#[derive(Clone, Debug)]
pub(super) enum InputAction {
    Load {
        frame: usize,
        pc: u32,
        base: usize,
        body: ExecutableBodyKey,
        destination: Slot,
        kind: Kind,
    },
    Resolve {
        frame: usize,
        pc: u32,
        base: usize,
        body: ExecutableBodyKey,
    },
}

#[derive(Clone, Debug)]
pub(super) struct InputWait {
    pub(super) descriptor: BinderWaitDescriptor,
    action: InputAction,
}

#[derive(Debug)]
pub(super) struct GlobalInitializerRequired {
    pub(super) key: jai_jir::GlobalKey,
    pub(super) ticket: super::GlobalInitializerTicket,
    pub(super) allocation: super::memory::StorageReference,
}

#[derive(Debug)]
pub(super) enum ReadInterrupt {
    Fault(Fault),
    Required(Arc<StorageInputDemand>),
    GlobalRequired(Box<GlobalInitializerRequired>),
}

impl From<Fault> for ReadInterrupt {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}

pub(super) fn park(demand: Arc<StorageInputDemand>, action: InputAction) -> InputWait {
    InputWait {
        descriptor: BinderWaitDescriptor {
            ticket: Arc::new(()),
            demand,
        },
        action,
    }
}

pub(super) fn check_reply(
    machine: &Machine,
    run: &Run,
    reply: &BinderInputReply,
) -> Result<(), ResumeRefusal> {
    let core = run.core();
    let Some(Pending::BinderInput(wait)) = &core.pending else {
        return Err(ResumeRefusal::WrongWaitKind);
    };
    if wait.descriptor != reply.wait {
        return Err(ResumeRefusal::WrongBinderRead);
    }
    let demand = &wait.descriptor.demand;
    if demand.key != reply.key {
        return Err(ResumeRefusal::WrongBinder);
    }
    if reply.value.typing() != Some((demand.universe, demand.ty)) {
        return Err(ResumeRefusal::WrongInputType);
    }
    if !reply.value.belongs_to(machine) {
        return Err(ResumeRefusal::WrongMachine);
    }
    if reply.value.representation().len() as u64 != demand.extent() {
        return Err(ResumeRefusal::WrongInputType);
    }
    let action = &wait.action;
    let frame_index = match action {
        InputAction::Load { frame, .. } | InputAction::Resolve { frame, .. } => *frame,
    };
    if frame_index.checked_add(1) != Some(core.frames.len()) {
        return Err(ResumeRefusal::MalformedWait);
    }
    let frame = core
        .frames
        .get(frame_index)
        .ok_or(ResumeRefusal::MalformedWait)?;
    let (pc, base, body) = match action {
        InputAction::Load { pc, base, body, .. } | InputAction::Resolve { pc, base, body, .. } => {
            (*pc, *base, body)
        },
    };
    if frame.code.key != *body
        || frame.base != base
        || frame.pc != pc.checked_add(1).ok_or(ResumeRefusal::MalformedWait)?
    {
        return Err(ResumeRefusal::MalformedWait);
    }
    if let InputAction::Load { kind, .. } = action
        && kind.size() as usize != demand.size
    {
        return Err(ResumeRefusal::MalformedWait);
    }
    machine
        .memory
        .input_value(demand, reply.value.representation())
        .map_err(encoding_refusal)?;
    Ok(())
}

fn encoding_refusal(fault: Fault) -> ResumeRefusal {
    let fault = fault.into_detail();
    ResumeRefusal::ReplyEncoding {
        message: fault.message,
        location: fault.location,
    }
}

pub(super) fn apply_reply(
    machine: &Machine,
    run: &mut Run,
    reply: &BinderInputReply,
) -> Result<(), ResumeRefusal> {
    check_reply(machine, run, reply)?;
    let core = run.core_mut();
    let Some(Pending::BinderInput(wait)) = core.pending.as_ref() else {
        unreachable!("binder reply admission retained its wait")
    };
    let demand = Arc::clone(&wait.descriptor.demand);
    let action = wait.action.clone();
    let value = machine
        .memory
        .input_value(&demand, reply.value.representation())
        .map_err(encoding_refusal)?;
    let resume = match action {
        InputAction::Load {
            frame,
            pc,
            base,
            destination,
            kind,
            ..
        } => {
            let frame_code = core
                .frames
                .get(frame)
                .ok_or(ResumeRefusal::MalformedWait)?
                .code
                .clone();
            let start =
                usize::try_from(demand.read_offset()).map_err(|_| ResumeRefusal::MalformedWait)?;
            let end = start
                .checked_add(demand.size)
                .ok_or(ResumeRefusal::MalformedWait)?;
            let mut read = value
                .project(start..end)
                .map_err(|error| encoding_refusal(Fault::new(error.to_string())))?;
            super::type_values::retain_executed_type_origin(
                &mut read,
                &frame_code,
                pc,
                &core.frames,
                &core.type_origin,
            )
            .map_err(encoding_refusal)?;
            let mut slots = core
                .values
                .window(base..base + frame_code.slot_bytes as usize)
                .map_err(encoding_refusal)?;
            let write = slots
                .prepare_put(destination, kind, &read)
                .map_err(encoding_refusal)?;
            let prepared = slots
                .prepare_commit(&[write], &[])
                .map_err(encoding_refusal)?;
            machine
                .memory
                .domain()
                .write_reference(&demand.root, &value)
                .map_err(encoding_refusal)?;
            prepared.commit();
            None
        },
        InputAction::Resolve { frame, pc, .. } => {
            machine
                .memory
                .domain()
                .write_reference(&demand.root, &value)
                .map_err(encoding_refusal)?;
            Some((frame, pc))
        },
    };
    if let Some((frame_index, pc)) = resume {
        let frame = core
            .frames
            .get_mut(frame_index)
            .ok_or(ResumeRefusal::MalformedWait)?;
        frame.pc = pc;
        core.resume_instruction = Some((frame_index, pc));
    }
    core.pending.take();
    run.stop = super::exec::RunStop::Executing;
    Ok(())
}
