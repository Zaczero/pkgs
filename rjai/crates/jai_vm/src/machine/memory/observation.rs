//! Sparse changes to guest inputs over one uninterrupted interpreter segment.
//!
//! A registration records a range and allocation identity, never guest bytes
//! or custody. Removing the range on its first write covers any subsequent
//! writes up to the poll. The reader must acquire and register it again.
//! Any uncertain lifetime or second changed tag discards the proof entirely.
//!
//! Native code need not take our lock. Even previously exposed storage is
//! observable between *ordinary, synchronized* guest accesses: a conflicting
//! native store needs a handoff, or would race with those accesses. Do not
//! carry observations across such a handoff (including atomic operations),
//! admission of a native callback, or any exit from `execute`. In particular
//! native return is NOT evidence that borrowed pointers were discarded.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use super::*;

enum Scope {
    Ranges(RangeScope),
    /// Only a strictly later reservation proves that a checked destination
    /// is new. A reservation predating its actual placement may give a false
    /// miss, never a false clean. No allocation index or byte snapshots.
    PriorWrites(ValueAllocationIdentity),
}

/// Guest tag zero revokes the proof on a hit; it cannot report a change.
#[derive(Clone, Copy, PartialEq, Eq)]
enum OnWrite {
    Invalidate,
    Report(NonZeroU64),
}

const _: () = assert!(size_of::<OnWrite>() == size_of::<u64>());

#[derive(Default)]
struct RangeScope {
    // Disjoint intervals permit predecessor queries even for a byte write
    // inside a larger watch. One logarithmic lookup per hit and one miss.
    ranges: BTreeMap<u64, (u64, OnWrite)>,
    allocations: BTreeSet<AllocationIdentity>,
    changed: Option<NonZeroU64>,
}

impl RangeScope {
    fn register(
        &mut self,
        key: AllocationIdentity,
        address: u64,
        len: u64,
        action: OnWrite,
    ) -> Option<bool> {
        let end = address.checked_add(len)?;
        if let Some((&start, &(stop, previous))) = self.ranges.range(..end).next_back()
            && stop > address
        {
            return (start == address && stop == end && previous == action).then_some(true);
        }
        self.allocations.insert(key);
        self.ranges.insert(address, (end, action));
        Some(false)
    }

    fn write(&mut self, address: u64, end: u64) -> bool {
        while let Some((&start, &(stop, action))) = self.ranges.range(..end).next_back() {
            if stop <= address {
                break;
            }
            let OnWrite::Report(tag) = action else {
                return false;
            };
            if self.changed.is_some_and(|previous| previous != tag) {
                return false;
            }
            self.changed = Some(tag);
            self.ranges.remove(&start);
        }
        true
    }
}

/// Present only while observing. Keep interval processing out of the
/// ordinary VM write paths, including the scalar-window fast path.
#[derive(Default)]
pub(super) struct Observations(BTreeMap<u64, Scope>);

impl Observations {
    fn write(&mut self, address: u64, len: u64, destination: Option<ValueAllocationIdentity>) {
        if len != 0 {
            self.0.retain(|_, scope| match scope {
                Scope::Ranges(ranges) => ranges.write(address, address.saturating_add(len)),
                Scope::PriorWrites(cut) => destination.is_some_and(|id| id > *cut),
            });
        }
    }

    fn retire(&mut self, key: AllocationIdentity) {
        self.0.retain(|_, scope| match scope {
            Scope::Ranges(ranges) => !ranges.allocations.contains(&key),
            Scope::PriorWrites(cut) => key.value > *cut,
        });
    }
}

impl MemoryState {
    // Revoke the last proof immediately, even when the guest will not call end
    // until after a long fallback. Keep the tree processing behind the guard:
    // entering retain's stack frame on every ordinary store is expensive.
    #[inline]
    fn update_observations(&mut self, update: impl FnOnce(&mut Observations)) {
        if let Some(active) = &mut self.observations {
            update(active);
            if active.0.is_empty() {
                self.observations = None;
            }
        }
    }

    /// Supply an identity only if the entire write lies in that lifetime.
    #[inline]
    pub(super) fn observe_write(
        &mut self,
        address: u64,
        len: u64,
        destination: Option<ValueAllocationIdentity>,
    ) {
        self.update_observations(|active| active.write(address, len, destination));
    }

    #[inline]
    pub(super) fn observe_retirement(&mut self, key: AllocationIdentity) {
        self.update_observations(|active| active.retire(key));
    }

    fn close_observation(&mut self, id: u64) {
        self.update_observations(|active| {
            active.0.remove(&id);
        });
    }
}

/// Scope IDs cannot cross a yield or be consumed by an independent execution
/// sharing the same arena. Dropping this local also handles faults and exits
/// for which the guest's deferred cleanup never runs.
#[derive(Default)]
pub(in crate::machine) struct ObservationSegment {
    memory: Option<Memory>,
    scopes: Vec<u64>,
}

impl Drop for ObservationSegment {
    fn drop(&mut self) {
        self.invalidate();
    }
}

impl ObservationSegment {
    pub(in crate::machine) fn invalidate(&mut self) {
        if let Some(memory) = self.memory.take() {
            memory.transact(|tx| {
                for id in self.scopes.drain(..) {
                    tx.state.close_observation(id);
                }
            });
        }
    }

    pub(in crate::machine) fn begin(&mut self, memory: &Memory) -> u64 {
        self.start(memory, || Some(Scope::Ranges(RangeScope::default())))
    }

    pub(in crate::machine) fn begin_prior_writes(&mut self, memory: &Memory) -> u64 {
        self.start(memory, || {
            ValueAllocationIdentity::fresh()
                .ok()
                .map(Scope::PriorWrites)
        })
    }

    fn start(&mut self, memory: &Memory, issue: impl FnOnce() -> Option<Scope>) -> u64 {
        let id = next_identity().get();
        // Take the lifetime cut and install the observer under the same lock.
        let started = memory.transact(|tx| {
            let scope = issue()?;
            tx.state
                .observations
                .get_or_insert_default()
                .0
                .insert(id, scope);
            Some(())
        });
        if started.is_none() {
            return 0;
        }
        self.memory.get_or_insert_with(|| memory.clone());
        self.scopes.push(id);
        id
    }

    pub(in crate::machine) fn end(&mut self, id: u64) {
        if let Some(index) = self.scopes.iter().position(|&scope| scope == id) {
            self.scopes.swap_remove(index);
            self.memory.as_ref().expect("scope owner").transact(|tx| {
                tx.state.close_observation(id);
            });
            if self.scopes.is_empty() {
                self.memory = None;
            }
        }
    }

    pub(in crate::machine) fn poll(&self, id: u64) -> Option<u64> {
        if !self.scopes.contains(&id) {
            return None;
        }
        self.memory.as_ref()?.transact(|tx| {
            let scope = tx.state.observations.as_mut()?.0.get_mut(&id)?;
            Some(match scope {
                Scope::Ranges(ranges) => ranges.changed.take().map_or(0, NonZeroU64::get),
                Scope::PriorWrites(_) => 0,
            })
        })
    }

    pub(in crate::machine) fn register(
        &self,
        id: u64,
        reference: Option<&StorageReference>,
        address: u64,
        length: u64,
        tag: u64,
    ) -> bool {
        if !self.scopes.contains(&id) {
            return false;
        }
        self.memory.as_ref().expect("scope owner").transact(|tx| {
            let registration = reference.and_then(|r| {
                let (allocation, _) = tx.checked_region(r, length).ok()?;
                if r.address() != address
                    || length == 0
                    || allocation.native_uses != 0
                    || allocation.input().is_some()
                    || allocation.type_value().is_some()
                    || allocation.symbolic().is_some()
                {
                    return None;
                }
                let Scope::Ranges(ranges) = tx.state.observations.as_mut()?.0.get_mut(&id)? else {
                    return None;
                };
                let action = NonZeroU64::new(tag).map_or(OnWrite::Invalidate, OnWrite::Report);
                ranges.register(r.allocation, address, length, action)
            });
            registration.unwrap_or_else(|| {
                tx.state.close_observation(id);
                false
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prior_writes_follow_lifetime_not_address_or_scope_nesting() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut segment = ObservationSegment::default();
        let mut stack = memory.take_stack().unwrap();
        memory.push_frame(&mut stack, 16, 16).unwrap();
        let caller = stack.frame_reference();
        let recycled = memory.allocate(16, 16).unwrap();
        memory.free(recycled.address).unwrap();
        let outer = segment.begin_prior_writes(&memory);
        let fresh = memory.allocate(16, 16).unwrap();
        assert_eq!(fresh.address, recycled.address);
        memory.fill_reference(&fresh.reference, 16, 1).unwrap();
        memory.push_frame(&mut stack, 16, 16).unwrap();
        let callee = stack.frame_reference();
        let nested = segment.begin_prior_writes(&memory);
        memory
            .with_scalar_window(&callee, |window| {
                window.cell(0, 8).unwrap().write_word(0).unwrap();
            })
            .unwrap();
        assert_eq!(segment.poll(nested), None);
        stack.pop_frame(&callee).unwrap();
        let fresh = memory.reallocate(fresh.address, 8, 16).unwrap();
        let fresh = memory.reallocate(fresh.address, 128, 16).unwrap();
        memory.initialize_text(&fresh.reference, b"new").unwrap();
        let before_free = segment.begin_prior_writes(&memory);
        memory.free(fresh.address).unwrap();
        assert_eq!(segment.poll(before_free), None);
        assert_eq!(segment.poll(outer), Some(0));
        memory.fill_reference(&caller, 1, 0).unwrap();
        assert_eq!(segment.poll(outer), None);
        assert!(memory.transact(|tx| tx.state.observations.is_none()));
        let before_return = segment.begin_prior_writes(&memory);
        stack.pop_frame(&caller).unwrap();
        assert_eq!(segment.poll(before_return), None);
        memory.return_stack(stack);
    }

    #[test]
    fn raw_writes_resize_and_handoffs_cannot_certify_earlier_storage() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut segment = ObservationSegment::default();
        let raw = segment.begin_prior_writes(&memory);
        let x = memory.allocate(16, 16).unwrap();
        // SAFETY: this test owns the full live destination, with no native accesses.
        unsafe {
            memory.write_pointer_representation(
                x.address,
                &Representation::initialized(&[1; 16]).unwrap(),
            )
        }
        .unwrap();
        assert_eq!(segment.poll(raw), None, "no checked lifetime");
        let raw_fill = segment.begin_prior_writes(&memory);
        let fresh = memory.allocate(8, 16).unwrap();
        // SAFETY: this test owns this newly allocated destination.
        unsafe { memory.fill_pointer(fresh.address, 8, 1) }.unwrap();
        assert_eq!(segment.poll(raw_fill), None);
        let before_resize = segment.begin_prior_writes(&memory);
        let y = memory.reallocate(x.address, 8, 16).unwrap();
        assert_eq!(x.address, y.address);
        assert_eq!(segment.poll(before_resize), None);
        let before_atomic = segment.begin_prior_writes(&memory);
        assert!(
            memory
                .atomic_access(&y.reference, 8, AtomicAccess::Load)
                .is_ok()
        );
        assert_eq!(segment.poll(before_atomic), None);
        let before_entry = segment.begin_prior_writes(&memory);
        memory.mark_foreign();
        let mut reentered = ObservationSegment::default();
        let after_entry = reentered.begin_prior_writes(&memory);
        assert_eq!(segment.poll(before_entry), None);
        assert_eq!(segment.poll(after_entry), None);
        assert_eq!(reentered.poll(after_entry), Some(0));
        let mut external = [0u8; 8];
        // SAFETY: this test owns the external bytes and excludes conflicting access.
        unsafe { memory.fill_pointer(external.as_mut_ptr() as u64, 8, 42) }.unwrap();
        assert_eq!(external, [42; 8]);
        assert_eq!(reentered.poll(after_entry), None);
        let before_external_write = segment.begin_prior_writes(&memory);
        // SAFETY: the same private external bytes remain live and writable.
        unsafe {
            memory.write_pointer_representation(
                external.as_mut_ptr() as u64,
                &Representation::initialized(&[1]).unwrap(),
            )
        }
        .unwrap();
        assert_eq!(segment.poll(before_external_write), None);
        let before_yield = segment.begin_prior_writes(&memory);
        segment.invalidate();
        assert_eq!(segment.poll(before_yield), None);
    }

    #[test]
    fn byte_writes_consume_overlapping_registrations_in_each_scope() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let x = memory.allocate(32, 16).unwrap();
        let mut segment = ObservationSegment::default();
        let outer = segment.begin(&memory);
        let inner = segment.begin(&memory);
        assert!(!segment.register(outer, Some(&x.reference), x.address, 8, 7));
        assert!(segment.register(outer, Some(&x.reference), x.address, 8, 7));
        assert!(!segment.register(inner, Some(&x.reference), x.address, 16, 19));
        memory.fill(x.address + 16, 16, 0).unwrap();
        assert_eq!(segment.poll(outer), Some(0));
        assert_eq!(segment.poll(inner), Some(0));
        memory
            .with_scalar_window(&x.reference, |window| {
                window.cell(7, 1).unwrap().write_word(0).unwrap();
            })
            .unwrap();
        assert_eq!(segment.poll(inner), Some(19));
        segment.end(inner);
        assert_eq!(segment.poll(outer), Some(7));
        assert!(!segment.register(outer, Some(&x.reference), x.address, 8, 7));
        let tail = x.reference.offset_bytes(8).unwrap();
        segment.register(outer, Some(&tail), x.address + 8, 8, 9);
        memory.fill_reference(&x.reference, 12, 0).unwrap();
        assert_eq!(segment.poll(outer), None, "one bulk write hit both tags");
    }

    #[test]
    fn matching_tags_coalesce_but_zero_revokes_instead_of_reporting_clean() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let x = memory.allocate(16, 16).unwrap();
        let tail = x.reference.offset_bytes(8).unwrap();
        let mut segment = ObservationSegment::default();
        let id = segment.begin(&memory);
        segment.register(id, Some(&x.reference), x.address, 8, u64::MAX);
        segment.register(id, Some(&tail), x.address + 8, 8, u64::MAX);
        memory.fill_reference(&x.reference, 16, 1).unwrap();
        assert_eq!(segment.poll(id), Some(u64::MAX));
        assert_eq!(segment.poll(id), Some(0));

        segment.register(id, Some(&x.reference), x.address, 8, 0);
        assert_eq!(segment.poll(id), Some(0));
        memory.fill_reference(&x.reference, 1, 2).unwrap();
        assert_eq!(segment.poll(id), None);
    }

    #[test]
    fn overlap_unknown_storage_and_atomic_transfer_revoke_observations() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut segment = ObservationSegment::default();
        let x = memory.allocate(16, 16).unwrap();
        let sid = segment.begin(&memory);
        segment.register(sid, Some(&x.reference), x.address, 8, 7);
        segment.register(sid, Some(&x.reference), x.address, 16, 7);
        assert_eq!(segment.poll(sid), None);
        let sid = segment.begin(&memory);
        segment.register(sid, None, x.address, 8, 7);
        assert_eq!(segment.poll(sid), None);
        let sid = segment.begin(&memory);
        segment.register(sid, Some(&x.reference), x.address, 8, 7);
        memory.fill(x.address + 8, 8, 0).unwrap();
        let atomic = x.reference.offset_bytes(8).unwrap();
        assert!(memory.atomic_access(&atomic, 8, AtomicAccess::Load).is_ok());
        assert_eq!(segment.poll(sid), None);
    }

    #[test]
    fn stale_storage_and_handoffs_cannot_issue_clean_polls() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut segment = ObservationSegment::default();
        let x = memory.allocate(8, 16).unwrap();
        let sid = segment.begin(&memory);
        segment.register(sid, Some(&x.reference), x.address, 8, 0);
        memory.free(x.address).unwrap();
        let y = memory.allocate(8, 16).unwrap();
        assert_eq!(x.address, y.address);
        assert_eq!(segment.poll(sid), None);
        let sid = segment.begin(&memory);
        segment.register(sid, Some(&x.reference), x.address, 8, 0);
        assert_eq!(segment.poll(sid), None);
        let sid = segment.begin(&memory);
        segment.register(sid, Some(&y.reference), y.address, 8, 0);
        memory.mark_foreign();
        assert_eq!(segment.poll(sid), None);
        let sid = segment.begin(&memory);
        segment.register(sid, Some(&y.reference), y.address, 8, 0);
        assert_eq!(segment.poll(sid), Some(0));
        assert_eq!(ObservationSegment::default().poll(sid), None);
        drop(segment);
        assert!(memory.transact(|tx| tx.state.observations.is_none()));
    }
}
