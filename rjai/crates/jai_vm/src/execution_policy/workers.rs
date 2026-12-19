//! Compilation-owned #run workers. Admission and wait edges share the callback
//! gate. Only the joining caller touches the native handle; no gate is held
//! while waiting, releasing the source, or running guest instructions.

use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::{Duration, Instant};

use crate::machine::{
    ActivationIdentity, ExecutionTermination, Fault, FaultKind, MachineWorld, StorageReference,
    WorkerSource,
};
use crate::{CallbackCause, CallbackFailure, CompilationExecutionPolicy, VmExecutionBudget};

/// The joining party must know whether this worker (not a sibling) ended
/// the compilation. This travels with the sole native join handle so that
/// a failure racing with shutdown cannot miss its owner.
pub(crate) struct PublishedFailure;
type WorkerReturn = Result<(), PublishedFailure>;

pub(super) struct Worker {
    id: u64,
    pub(super) source: WorkerSource,
    pub(super) budget: VmExecutionBudget,
    thread: ThreadId,
    interrupted_join: bool,
    custody: Custody,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("id", &self.id)
            .field("thread", &self.thread)
            .finish_non_exhaustive()
    }
}

enum Custody {
    Stored(Join),
    Joining(ThreadId),
}

struct Join {
    handle: Option<JoinHandle<WorkerReturn>>,
    returned: mpsc::Receiver<()>,
    reaping: bool,
}

impl Join {
    fn finish(&mut self) -> thread::Result<WorkerReturn> {
        self.handle.take().expect("only one joiner").join()
    }

    fn wait(
        &mut self,
        milliseconds: i64,
        budget: Option<&VmExecutionBudget>,
    ) -> Result<bool, Fault> {
        let start = Instant::now();
        let timeout = u64::try_from(milliseconds).ok().map(Duration::from_millis);
        if timeout.is_some() || budget.is_some() {
            loop {
                if !super::wait_for_signal(&self.returned, start, timeout, budget)? {
                    return Ok(false);
                }
                if self.reaping {
                    break;
                }
                // Guest return precedes TLS destruction. Only an OS join proves
                // completion. Transfer the worker *after* observer creation succeeds;
                // subsequent polls share that join, even across a timeout.
                let (send, receive) = mpsc::channel::<JoinHandle<WorkerReturn>>();
                let (done, returned) = mpsc::channel();
                let observer = thread::Builder::new()
                    .name("jai-ctfe-join".into())
                    .spawn(move || {
                        let _signal = done;
                        match receive.recv() {
                            Ok(worker) => match worker.join() {
                                Ok(result) => result,
                                Err(payload) => std::panic::resume_unwind(payload),
                            },
                            Err(_) => Ok(()),
                        }
                    })
                    .map_err(|why| {
                        Fault::new(format!("cannot observe thread termination: {why}"))
                    })?;
                let handle = self.handle.replace(observer).expect("worker to join");
                if let Err(mpsc::SendError(handle)) = send.send(handle) {
                    let observer = self.handle.replace(handle).expect("failed observer");
                    if let Err(payload) = observer.join() {
                        std::panic::resume_unwind(payload);
                    }
                    return Err(Fault::new("thread observer stopped before handoff"));
                }
                self.returned = returned;
                self.reaping = true;
            }
        }
        if let Err(payload) = self.finish() {
            std::panic::resume_unwind(payload);
        }
        Ok(true)
    }
}

impl CompilationExecutionPolicy {
    pub(super) fn callback_state(&self) -> std::sync::MutexGuard<'_, super::CallbackServices> {
        jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn start_worker(
        &self,
        source: WorkerSource,
        budget: VmExecutionBudget,
        execute: impl FnOnce() -> WorkerReturn + Send + 'static,
    ) -> Result<u64, Fault> {
        // Thread creation itself can take the OS loader lock. The loader
        // can call back into this compilation, so never hold its admission
        // gate across spawn. Until publication the caller alone owns a parked
        // thread, not an admitted guest. A lost race owes an actual join.
        let (publish, start) = mpsc::channel();
        let (signal, returned) = mpsc::channel();
        let Ok(handle) = thread::Builder::new()
            .name("jai-ctfe-worker".into())
            .stack_size(jai_base::COMPILER_STACK_SIZE)
            .spawn(move || {
                let Ok(_return_signal) = start.recv() else {
                    return Ok(());
                };
                jai_base::initialize_stack_floor();
                execute()
            })
        else {
            return Ok(0);
        };
        let mut state = self.callback_state();
        let retired = state.retired;
        if retired
            || state
                .workers
                .iter()
                .any(|worker| worker.source.matches(&source.world, &source.location))
        {
            drop(state);
            drop(publish);
            if let Err(payload) = handle.join() {
                std::panic::resume_unwind(payload);
            }
            return if retired {
                Err(Fault::new("the compilation is closing worker admission"))
            } else {
                Ok(0)
            };
        }
        let id = ActivationIdentity::fresh().get();
        state.workers.push(Worker {
            id,
            source,
            budget,
            thread: handle.thread().id(),
            interrupted_join: false,
            custody: Custody::Stored(Join {
                handle: Some(handle),
                returned,
                reaping: false,
            }),
        });
        drop(state);
        // Publish the return signal only after custody and cancellation are
        // visible. If the receiver unwound, dropping the unsent signal wakes
        // the joiner, which observes the original panic on the native handle.
        drop(publish.send(signal));
        Ok(id)
    }

    pub(crate) fn join_worker(
        &self,
        world: &Arc<MachineWorld>,
        location: &StorageReference,
        id: u64,
        milliseconds: i64,
        budget: Option<&VmExecutionBudget>,
    ) -> Result<bool, Fault> {
        let caller = thread::current_id();
        let mut join = {
            let mut state = self.callback_state();
            let Some(index) = state
                .workers
                .iter()
                .position(|w| w.id == id && w.source.matches(world, location))
            else {
                return Err(Fault::new("this Thread does not own that worker"));
            };
            if matches!(state.workers[index].custody, Custody::Joining(_)) {
                return Ok(false);
            }
            // Follow only current waits, not parentage: a child may join a parent
            // which is not itself waiting. Reject self-join and closing a cycle.
            let mut next = state.workers[index].thread;
            loop {
                if next == caller {
                    return Ok(false);
                }
                let Some(worker) = state
                    .workers
                    .iter()
                    .find(|w| matches!(w.custody, Custody::Joining(waiter) if waiter == next))
                else {
                    break;
                };
                next = worker.thread;
            }
            let Custody::Stored(join) =
                std::mem::replace(&mut state.workers[index].custody, Custody::Joining(caller))
            else {
                unreachable!("the worker has no waiter")
            };
            join
        };
        // Restore a timed-out or interrupted wait before propagating its
        // outcome. A panicking worker also consumes the native handle.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            join.wait(milliseconds, budget)
        }));
        let mut state = self.callback_state();
        let index = state
            .workers
            .iter()
            .position(|w| w.id == id)
            .expect("shutdown drains admitted callbacks before workers");
        if join.handle.is_none() {
            let worker = state.workers.swap_remove(index);
            drop(state);
            drop(worker);
        } else {
            let worker = &mut state.workers[index];
            worker.interrupted_join |= matches!(&outcome, Ok(Err(fault))
                if matches!(fault.kind, FaultKind::Terminated(ExecutionTermination::CallbackFailed)));
            worker.custody = Custody::Stored(join);
            drop(state);
        }
        match outcome {
            Ok(result) => result,
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    pub(super) fn drain_workers(&self) {
        let workers = std::mem::take(&mut self.callback_state().workers);
        for worker in workers {
            let Custody::Stored(mut join) = worker.custody else {
                unreachable!("the creator and admitted callbacks have returned");
            };
            let result = join.finish();
            let cause = match result {
                // The worker can fail before the caller even gets the handle.
                // A different callback's exit doesn't excuse a missing join.
                Ok(Err(PublishedFailure)) => continue,
                Ok(Ok(())) if worker.interrupted_join => continue,
                Ok(Ok(())) => {
                    CallbackCause::Fault(Fault::new("#run ended with an unjoined Thread"))
                },
                Err(payload) => CallbackCause::Panic(payload),
            };
            self.record_callback_failure(CallbackFailure {
                callback: worker.source.product,
                registration: worker.source.registration,
                trace: Vec::new(),
                cause,
                _world: worker.source.world,
            });
        }
    }
}
