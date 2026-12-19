use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use jai_base::HashMap;

use super::{activation, callback, exec, memory};

pub(super) struct Releases {
    pending: Mutex<Vec<Release>>,
    alive: AtomicBool,
}

impl Default for Releases {
    fn default() -> Self {
        Self {
            pending: Mutex::default(),
            alive: AtomicBool::new(true),
        }
    }
}

pub(super) enum Release {
    Run(u64),
    Activation(u64),
}

impl Releases {
    pub(super) fn release(&self, release: Release) {
        jai_ffi::lock_preserving_errno(&self.pending)
            .unwrap_or_else(PoisonError::into_inner)
            .push(release);
    }

    pub(super) fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }
}

pub(super) struct StorageCustody {
    memory: memory::Memory,
    stacks: Mutex<Vec<memory::ReturnedStackIdentity>>,
}

impl StorageCustody {
    pub(super) fn new(memory: memory::Memory) -> Arc<Self> {
        Arc::new(Self {
            memory,
            stacks: Mutex::default(),
        })
    }

    pub(super) fn retain(&self, identity: memory::ReturnedStackIdentity) {
        jai_ffi::lock_preserving_errno(&self.stacks)
            .unwrap_or_else(PoisonError::into_inner)
            .push(identity);
    }
}

impl Drop for StorageCustody {
    fn drop(&mut self) {
        for identity in self
            .stacks
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
        {
            self.memory.release_returned_stack(identity);
        }
    }
}

pub(super) struct Execution {
    /// Actual native command beneath any reentrant callbacks sharing this local.
    pub(super) entered_native: RefCell<Option<Arc<super::native_activation::NativeEntry>>>,
    pub(super) runs: RefCell<HashMap<u64, Box<exec::Run>>>,
    pub(super) next_run: Cell<u64>,
    pub(super) activations: RefCell<activation::Activations>,
    pub(super) parked_runs: RefCell<HashMap<u64, Box<exec::RunCore>>>,
    pub(super) next_parked_run: Cell<u64>,
    pub(super) invocations: RefCell<callback::Invocations>,
    pub(super) releases: Arc<Releases>,
    memory: memory::Memory,
}

impl Execution {
    pub(super) fn new(memory: memory::Memory) -> Self {
        Self {
            entered_native: RefCell::default(),
            runs: RefCell::default(),
            next_run: Cell::new(0),
            activations: RefCell::new(activation::Activations::new(memory.clone())),
            parked_runs: RefCell::default(),
            next_parked_run: Cell::new(0),
            invocations: RefCell::default(),
            releases: Arc::default(),
            memory,
        }
    }

    pub(super) fn reconcile(&self) {
        let released = {
            let mut released = jai_ffi::lock_preserving_errno(&self.releases.pending)
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *released)
        };
        for release in released {
            match release {
                Release::Run(identity) => {
                    let run = self.runs.borrow_mut().remove(&identity);
                    if let Some(mut run) = run {
                        exec::finish_native_resources(&mut run);
                        if let Some(stack) = run.core_mut().stack.take() {
                            self.memory.return_stack(stack);
                        }
                    }
                },
                Release::Activation(identity) => {
                    let state = self.activations.borrow_mut().entries.remove(&identity);
                    if let Some(state) = state {
                        state
                            .expect("the final activation receipt outlives its segment")
                            .release(&self.memory);
                    }
                },
            }
        }
    }
}

impl Drop for Execution {
    fn drop(&mut self) {
        self.releases.alive.store(false, Ordering::Release);
        debug_assert!(
            self.parked_runs.get_mut().is_empty(),
            "an entering native thread retains its parked cores"
        );
        for (_, mut run) in self.runs.get_mut().drain() {
            exec::finish_native_resources(&mut run);
            if let Some(custody) = run.custody.as_ref().and_then(std::sync::Weak::upgrade) {
                if let Some(stack) = run.detach_storage(&self.memory) {
                    custody.retain(stack);
                }
            } else if let Some(stack) = run.core_mut().stack.take() {
                self.memory.return_stack(stack);
            }
        }
    }
}
