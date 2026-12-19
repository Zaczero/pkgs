//! Thread waits share the memory transaction that serializes VM atomics.
//! No native call receives guest memory. A queued location is identity only:
//! withdrawal never dereferences it, even if a failed caller retired its frame.

use std::num::NonZeroU64;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use super::{
    Fault, MemoryDomain, MemoryTransaction, Representation, StorageReference, next_identity,
    representation_fault,
};
use crate::VmExecutionBudget;

pub(super) struct Waiter {
    location: StorageReference,
    id: NonZeroU64,
    // Dropping the sole sender wakes this receiver even before its first wait.
    _signal: mpsc::Sender<()>,
}

struct Registration<'a> {
    domain: &'a MemoryDomain,
    id: Option<NonZeroU64>,
    receiver: mpsc::Receiver<()>,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let Some(id) = self.id else { return };
        self.domain.transact(|tx| {
            let waiters = &mut tx.state.waiters;
            if let Some(index) = waiters.iter().position(|w| w.id == id) {
                waiters.swap_remove(index);
            }
        });
    }
}

impl<'a> MemoryTransaction<'a> {
    fn private_sync_storage(
        &mut self,
        location: &StorageReference,
        size: usize,
    ) -> Result<(), Fault> {
        self.state.observations = None;
        let (allocation, _) = self.checked_region(location, size as u64)?;
        if allocation.foreign_writable || !location.address().is_multiple_of(size as u64) {
            return Err(Fault::new(
                "Thread synchronization needs aligned private VM storage",
            ));
        }
        // Synchronization cannot service a lazy input while holding this lock.
        if self.pending_initializer(allocation, location).is_some()
            || Self::region_input_demand(location, allocation, size).is_some()
        {
            return Err(Fault::new(
                "Thread synchronization needs initialized VM storage",
            ));
        }
        Ok(())
    }

    fn word(&mut self, location: &StorageReference) -> Result<i32, Fault> {
        self.private_sync_storage(location, 4)?;
        let value = self.read_reference(location, 4)?;
        Ok(i32::from_le_bytes(
            *value.initialized_array(0).map_err(representation_fault)?,
        ))
    }

    fn set_word(&mut self, location: &StorageReference, value: i32) -> Result<(), Fault> {
        let bytes =
            Representation::initialized(&value.to_le_bytes()).map_err(representation_fault)?;
        self.write_reference(location, &bytes)
    }

    fn release_permit(&mut self, location: &StorageReference, limit: i32) -> Result<bool, Fault> {
        let count = self.word(location)?;
        if count >= limit {
            return Ok(false);
        }
        self.set_word(location, count + 1)?;
        // No waiter owns this permit until it reacquires the transaction.
        // Selecting one would strand the others if it times out or is cancelled.
        self.wake(location, true);
        Ok(true)
    }

    fn wake(&mut self, location: &StorageReference, all: bool) {
        let waiters = &mut self.state.waiters;
        if all {
            waiters.retain(|w| !w.location.same_location(location));
        } else if let Some(index) = waiters
            .iter()
            .position(|w| w.location.same_location(location))
        {
            waiters.swap_remove(index);
        }
    }

    // Consume the transaction so it cannot survive into the blocking wait.
    fn register(mut self, location: &StorageReference) -> Registration<'a> {
        let (signal, receiver) = mpsc::channel();
        let id = next_identity();
        self.state.waiters.push(Waiter {
            location: location.clone(),
            id,
            _signal: signal,
        });
        Registration {
            domain: self.owner,
            receiver,
            id: Some(id),
        }
    }
}

impl Registration<'_> {
    fn wait(
        mut self,
        start: Instant,
        timeout: Option<Duration>,
        budget: Option<&VmExecutionBudget>,
    ) -> Result<bool, Fault> {
        let notified =
            crate::execution_policy::wait_for_signal(&self.receiver, start, timeout, budget)?;
        if notified {
            // Notification already removed this exact registration.
            self.id = None;
        }
        Ok(notified)
    }
}

impl MemoryDomain {
    pub(in crate::machine) fn notify(
        &self,
        location: &StorageReference,
        all: bool,
    ) -> Result<(), Fault> {
        self.transact(|tx| {
            tx.private_sync_storage(location, 1)?;
            tx.wake(location, all);
            Ok(())
        })
    }

    pub(in crate::machine) fn release_permit(
        &self,
        location: &StorageReference,
        limit: i32,
    ) -> Result<bool, Fault> {
        self.transact(|tx| tx.release_permit(location, limit))
    }

    pub(in crate::machine) fn acquire_permit(
        &self,
        location: &StorageReference,
        nanoseconds: i64,
        budget: Option<&VmExecutionBudget>,
    ) -> Result<bool, Fault> {
        let timeout = u64::try_from(nanoseconds).ok().map(Duration::from_nanos);
        let start = Instant::now();
        loop {
            if let Some(budget) = budget {
                budget.poll().map_err(Fault::execution_budget)?;
            }
            let mut tx = self.transaction();
            let count = tx.word(location)?;
            if count > 0 {
                tx.set_word(location, count - 1)?;
                return Ok(true);
            }
            if timeout.is_some_and(|t| start.elapsed() >= t) {
                return Ok(false);
            }
            if !tx.register(location).wait(start, timeout, budget)? {
                return Ok(false);
            }
        }
    }

    pub(in crate::machine) fn wait_condition(
        &self,
        location: &StorageReference,
        mutex: &StorageReference,
        budget: Option<&VmExecutionBudget>,
    ) -> Result<(), Fault> {
        let mut tx = self.transaction();
        tx.private_sync_storage(location, 1)?;
        if location.same_location(mutex) || !tx.release_permit(mutex, 1)? {
            return Err(Fault::new("Thread condition needs a distinct locked mutex"));
        }
        // No VM operation can observe the unlock before registration. The
        // stock wrapper reacquires the mutex before returning to its caller.
        tx.register(location).wait(Instant::now(), None, budget)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::TryRecvError;

    use super::*;
    use crate::machine::memory::{Arena, Memory};
    use crate::machine::{ExecutionLimit, ExecutionTermination, FaultKind};

    #[test]
    fn wake_selects_only_current_waiters_at_the_exact_location() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let first = memory.allocate(8, 4).unwrap().reference;
        let neighbor = first.offset_bytes(4).unwrap();
        let a = memory.transaction().register(&first);
        let b = memory.transaction().register(&first);
        let other = memory.transaction().register(&neighbor);

        memory.notify(&first, false).unwrap();
        let disconnected = [a.receiver.try_recv(), b.receiver.try_recv()]
            .into_iter()
            .filter(|result| matches!(result, Err(TryRecvError::Disconnected)))
            .count();
        assert_eq!(disconnected, 1);
        assert!(matches!(
            other.receiver.try_recv(),
            Err(TryRecvError::Empty)
        ));

        memory.notify(&first, true).unwrap();
        assert_eq!(a.receiver.try_recv(), Err(TryRecvError::Disconnected));
        assert_eq!(b.receiver.try_recv(), Err(TryRecvError::Disconnected));
        assert_eq!(other.receiver.try_recv(), Err(TryRecvError::Empty));

        memory.notify(&first, true).unwrap();
        let late = memory.transaction().register(&first);
        assert!(matches!(late.receiver.try_recv(), Err(TryRecvError::Empty)));
    }

    #[test]
    fn cancelled_contender_leaves_the_permit_at_the_word() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let word = memory.allocate(4, 4).unwrap().reference;
        memory.transaction().set_word(&word, 0).unwrap();
        let cancelled = memory.transaction().register(&word);
        let survivor = memory.transaction().register(&word);
        assert!(memory.release_permit(&word, 1).unwrap());
        let budget = VmExecutionBudget::with_instruction_limit(1);
        budget.cancel();
        let fault = cancelled
            .wait(Instant::now(), None, Some(&budget))
            .unwrap_err();
        assert_eq!(
            fault.kind,
            FaultKind::Terminated(ExecutionTermination::Cancelled)
        );
        assert!(
            survivor
                .wait(Instant::now(), Some(Duration::ZERO), None)
                .unwrap()
        );
        assert!(memory.acquire_permit(&word, 0, None).unwrap());
        assert!(!memory.acquire_permit(&word, 0, None).unwrap());
        assert!(memory.release_permit(&word, 1).unwrap());
        assert!(!memory.release_permit(&word, 1).unwrap());
        memory.transaction().set_word(&word, i32::MAX).unwrap();
        assert!(!memory.release_permit(&word, i32::MAX).unwrap());
    }

    #[test]
    fn retirement_and_timeout_withdraw_only_the_original_ticket() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let old = memory.allocate(8, 16).unwrap();
        let retired = memory.transaction().register(&old.reference);
        memory.free(old.address).unwrap();
        let new = memory.allocate(8, 16).unwrap();
        assert_eq!(new.address, old.address);
        let live = memory.transaction().register(&new.reference);
        assert!(memory.notify(&old.reference, true).is_err());
        memory.notify(&new.reference, true).unwrap();
        assert_eq!(retired.receiver.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(live.receiver.try_recv(), Err(TryRecvError::Disconnected));
        let next = memory.transaction().register(&new.reference);
        drop(retired);
        assert_eq!(next.receiver.try_recv(), Err(TryRecvError::Empty));
        let budget = VmExecutionBudget::with_limits(Some(1), Some(Instant::now()));
        let fault = next.wait(Instant::now(), None, Some(&budget)).unwrap_err();
        assert_eq!(
            fault.kind,
            FaultKind::Terminated(ExecutionTermination::ResourceLimit {
                kind: ExecutionLimit::Deadline
            })
        );
        assert_eq!(budget.metrics().instructions, 0);
        assert!(memory.transaction().state.waiters.is_empty());
    }
}
