use std::sync::Arc;

use super::{Machine, MachineWorld, ResumeRefusal, RunStop, exec};

/// A local operation scope that reconciles released execution receipts.
#[must_use]
pub struct WorldScope<'a> {
    machine: &'a mut Machine,
    outermost: bool,
}

impl std::ops::Deref for WorldScope<'_> {
    type Target = Machine;

    fn deref(&self) -> &Self::Target {
        self.machine
    }
}

impl std::ops::DerefMut for WorldScope<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.machine
    }
}

impl Drop for WorldScope<'_> {
    fn drop(&mut self) {
        if !self.outermost {
            return;
        }
        self.machine.scope_active = false;
        self.machine.reconcile_roots();
    }
}

/// A suspended execution receipt. Its live state belongs to its local executor.
pub struct Run {
    inputs: Arc<super::ExecutableInputProduct>,
    stop: RunStop,
    machine: u64,
    identity: u64,
    world: Arc<MachineWorld>,
    releases: Arc<super::local::Releases>,
    _custody: Arc<super::local::StorageCustody>,
    armed: bool,
    completion: Option<jai_comptime_protocol::HostReplySlot>,
    arguments: usize,
    frames: usize,
    pending: bool,
}

impl std::fmt::Debug for Run {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Run")
            .field("program", &self.inputs.incarnation())
            .field("stop", &self.stop)
            .field("arguments", &self.arguments)
            .field("frames", &self.frames)
            .field("waits_on_host", &self.pending)
            .finish()
    }
}

impl Run {
    pub fn inputs(&self) -> &Arc<super::ExecutableInputProduct> {
        &self.inputs
    }

    pub fn host_reply_slot(&self) -> Option<jai_comptime_protocol::HostReplySlot> {
        self.completion.clone()
    }

    pub fn stop(&self) -> &RunStop {
        &self.stop
    }

    pub(super) fn machine(&self) -> u64 {
        self.machine
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        if self.armed {
            self.releases
                .release(super::local::Release::Run(self.identity));
        }
    }
}

#[cfg(test)]
impl Run {
    pub(super) fn published_context(&self, machine: &Machine) -> u64 {
        machine
            .resident_run(self)
            .expect("a live run receipt")
            .published_context()
    }
}

/// How an execution stopped without a fault.
pub enum Outcome<R = Run> {
    /// A qualified binder read waits for a typed value before the same run continues.
    BinderInput {
        wait: super::BinderWaitDescriptor,
        run: Box<R>,
    },
    /// A file-global load waits for the exact initializer producer that owns it.
    GlobalInput {
        wait: super::GlobalInputWaitDescriptor,
        run: Box<R>,
    },
    /// Detached representations backed by their original execution.
    Returned(super::RawReturn),
    /// The program ended the run itself.
    Exited {
        code: i32,
        activation: super::ActivationIdentity,
        operation: u64,
    },
    /// The run waits for `dependency`; [`Machine::resume`] continues it.
    Suspended { dependency: String, run: Box<R> },
    /// The run waits for the host to perform `request`;
    /// [`Machine::resume_effect`] continues it with the answer.
    Effect {
        request: Box<jai_comptime_protocol::HostEffectRequest>,
        run: Box<R>,
    },
}

impl Machine {
    pub fn enter_world(&mut self) -> WorldScope<'_> {
        self.reconcile_roots();
        let outermost = !std::mem::replace(&mut self.scope_active, true);
        WorldScope {
            machine: self,
            outermost,
        }
    }

    pub(super) fn reconcile_roots(&self) {
        self.local.reconcile();
    }

    pub(super) fn resident_run(
        &self,
        run: &Run,
    ) -> Result<std::cell::Ref<'_, exec::Run>, ResumeRefusal> {
        if run.machine != self.identity
            || !Arc::ptr_eq(&run.world, &self.world)
            || !Arc::ptr_eq(&run.releases, &self.local.releases)
        {
            return Err(ResumeRefusal::WrongMachine);
        }
        std::cell::Ref::filter_map(self.local.runs.borrow(), |runs| {
            runs.get(&run.identity).map(Box::as_ref)
        })
        .map_err(|_| ResumeRefusal::Retired)
    }

    pub(super) fn retain_run(&mut self, mut resident: Box<exec::Run>) -> Box<Run> {
        resident.park_resources(self);
        let identity = self.local.next_run.get();
        self.local.next_run.set(
            identity
                .checked_add(1)
                .expect("execution run receipts are never reused"),
        );
        let custody = super::local::StorageCustody::new(self.memory.clone());
        resident.custody = Some(Arc::downgrade(&custody));
        let run = Box::new(Run {
            inputs: Arc::clone(&resident.inputs),
            stop: resident.stop.clone(),
            machine: resident.machine,
            identity,
            world: Arc::clone(&self.world),
            releases: Arc::clone(&self.local.releases),
            _custody: custody,
            armed: true,
            completion: resident.host_reply_slot(),
            arguments: resident.core().arguments.len(),
            frames: resident.core().frames.len(),
            pending: resident.core().pending.is_some(),
        });
        self.local.runs.borrow_mut().insert(identity, resident);
        run
    }

    pub(super) fn take_run(
        &mut self,
        run: &mut Run,
    ) -> (super::native_resources::Publication<'_>, Box<exec::Run>) {
        let mut resident = self
            .local
            .runs
            .borrow_mut()
            .remove(&run.identity)
            .expect("an authenticated run receipt retains its resident state");
        run.armed = false;
        (self.publish_resources(resident.take_resources()), resident)
    }

    pub(super) fn restore_run(&mut self, run: &mut Run, mut resident: Box<exec::Run>) {
        resident.park_resources(self);
        let previous = self.local.runs.borrow_mut().insert(run.identity, resident);
        debug_assert!(previous.is_none(), "one executor restores a resident run");
        run.armed = true;
    }

    pub(super) fn retain_outcome(&mut self, outcome: exec::Outcome) -> Outcome {
        match outcome {
            exec::Outcome::Returned(returned) => Outcome::Returned(returned),
            exec::Outcome::Exited {
                code,
                activation,
                operation,
            } => Outcome::Exited {
                code,
                activation,
                operation,
            },
            exec::Outcome::BinderInput { wait, run } => Outcome::BinderInput {
                wait,
                run: self.retain_run(run),
            },
            exec::Outcome::GlobalInput { wait, run } => Outcome::GlobalInput {
                wait,
                run: self.retain_run(run),
            },
            exec::Outcome::Suspended { dependency, run } => Outcome::Suspended {
                dependency,
                run: self.retain_run(run),
            },
            exec::Outcome::Effect { request, run } => Outcome::Effect {
                request,
                run: self.retain_run(run),
            },
        }
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        self.reconcile_roots();
    }
}
