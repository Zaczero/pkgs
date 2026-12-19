//! Guest addresses for Shared_Memory_Channel. A handle occupies only address
//! space in the high end of the arena, outside every ordinary allocation. It
//! is never reused, even if a reconnect maps the same native address. Thus a
//! stale alias can't fall through to external-memory access after an FFI call.

use std::sync::atomic::{AtomicU8, AtomicU16, AtomicU32, AtomicU64, Ordering as Order};

use super::*;
use crate::machine::ActivationIdentity;
use crate::machine::native_resources::ChannelAccess;

pub(super) struct View {
    owner: ActivationIdentity,
    host: u64,
    size: usize,
}

/// Held only by the owning channel. Removal waits for outstanding VM copies
/// and atomic operations; none can retain the host address past the lock.
#[derive(Debug)]
pub(in crate::machine) struct ChannelRegistration {
    domain: Weak<MemoryDomain>,
    base: u64,
}

impl Drop for ChannelRegistration {
    fn drop(&mut self) {
        if let Some(domain) = self.domain.upgrade() {
            domain.transact(|tx| {
                tx.state.channels.remove(&self.base);
            });
        }
    }
}

impl ChannelRegistration {
    pub(in crate::machine) fn address(&self, memory: &Memory) -> Result<u64, Fault> {
        if !self.domain.ptr_eq(&Arc::downgrade(&memory.0)) {
            return Err(Fault::new("channel belongs to another memory domain"));
        }
        Ok(self.base)
    }
}

impl MemoryDomain {
    /// # Safety
    /// The caller owns a writable mapping for this entire extent and must drop
    /// the registration before unmapping. Guest accesses obey the same native
    /// synchronization and initialized-field requirements as external places.
    pub(in crate::machine) unsafe fn register_channel(
        &self,
        owner: ActivationIdentity,
        pointer: *mut u8,
        size: usize,
    ) -> Result<ChannelRegistration, Fault> {
        self.transact(|tx| {
            let state = &mut tx.state;
            // Keep a gap on each side, including at a one-past pointer. No
            // page is committed and the live table shrinks on reset/close.
            let start = state
                .limit
                .checked_sub(size)
                .and_then(|n| n.checked_sub(16))
                .map(|n| n & !15)
                .filter(|n| *n > state.bump)
                .ok_or_else(|| {
                    Fault::new("compile-time address space exhausted reserving a channel view")
                })?;
            state.limit = start - 1;
            let base = state.arena.base() + start as u64;
            state.channels.insert(base, View {
                owner,
                host: pointer as u64,
                size,
            });
            // The address is published to the guest only after registration.
            // Never raise this threshold on removal: stale aliases still name
            // guest-only bytes even after native admission.
            self.channel_floor.store(base, Order::Relaxed);
            Ok(ChannelRegistration {
                domain: state.domain.clone(),
                base,
            })
        })
    }

    /// Classify raw places without a second memory transaction. This is
    /// only a hint: a channel place carries no host address and the actual
    /// operation must resolve it under the transaction that uses it.
    pub(in crate::machine) fn channel_place(
        &self,
        address: u64,
        access: impl FnOnce() -> ChannelAccess,
    ) -> Option<ChannelPlace> {
        (address >= self.channel_floor.load(Order::Relaxed)
            && address.wrapping_sub(self.arena.base()) < self.arena.reserved() as u64)
            .then(|| ChannelPlace {
                origin: address,
                address,
                access: access(),
            })
    }
}

impl MemoryState {
    fn channel_address(&self, address: u64) -> bool {
        let offset = address.wrapping_sub(self.arena.base());
        offset > self.limit as u64 && offset < self.arena.reserved() as u64
    }

    pub(super) fn check_native_address(&self, address: u64) -> Result<(), Fault> {
        if self.channel_address(address) {
            return Err(Fault::new(
                "a compile-time channel view cannot be passed to native code; copy the bytes to a Jai buffer first",
            ));
        }
        Ok(())
    }

    /// Return a native address only for immediate use inside this transaction.
    /// An offset projection must still belong to its original mapping.
    pub(super) fn channel_host(
        &self,
        origin: u64,
        address: u64,
        size: usize,
        authorized: impl FnOnce(ActivationIdentity) -> bool,
    ) -> Result<Option<u64>, Fault> {
        if !self.channel_address(origin) {
            return Ok(None);
        }
        let invalid = || self.invalid(address, size as u64);
        let (&base, view) = self
            .channels
            .range(..=origin)
            .next_back()
            .ok_or_else(invalid)?;
        let offset = address.checked_sub(base).ok_or_else(invalid)?;
        if origin - base > view.size as u64
            || offset > view.size.checked_sub(size).ok_or_else(invalid)? as u64
            || !authorized(view.owner)
        {
            return Err(invalid());
        }
        Ok(Some(view.host + offset))
    }
}

/// Only the guest address goes in a slot. Later instructions reauthenticate
/// against their own frame and lease, including after suspension.
#[derive(Clone, Copy)]
pub(in crate::machine) struct ChannelPlace {
    origin: u64,
    pub(in crate::machine) address: u64,
    access: ChannelAccess,
}

type Value = Representation<ReferenceInterpretation>;

impl ChannelPlace {
    fn host(self, state: &MemoryState, size: usize) -> Result<u64, Fault> {
        state
            .channel_host(self.origin, self.address, size, |owner| {
                self.access.owns(owner)
            })?
            .ok_or_else(|| state.invalid(self.address, size as u64))
    }

    pub(in crate::machine) fn read(self, memory: &Memory, size: usize) -> Result<Value, Fault> {
        memory.transact(|tx| {
            let host = self.host(&tx.state, size)?;
            // SAFETY: the live registration covers the exact range through
            // the copy. The guest synchronizes; padding remains opaque.
            unsafe { Value::load_external_repr(host, size) }.map_err(representation_fault)
        })
    }

    pub(in crate::machine) fn write(self, memory: &Memory, value: &Value) -> Result<(), Fault> {
        memory.transact(|tx| {
            let host = self.host(&tx.state, value.len())?;
            tx.state.observations = None;
            // SAFETY: registration pins this range; the source is detached
            // and guest code excludes conflicting native accesses.
            unsafe { Arena::write_external_repr(host, value.lanes()) }.map_err(memory_fault)
        })
    }

    pub(in crate::machine) fn fill(
        self,
        memory: &Memory,
        size: usize,
        byte: u8,
    ) -> Result<(), Fault> {
        memory.transact(|tx| {
            let host = self.host(&tx.state, size)?;
            tx.state.observations = None;
            // SAFETY: same registered extent and guest exclusion as write.
            unsafe { Arena::fill_external(host, size, byte) }.map_err(memory_fault)
        })
    }

    pub(in crate::machine) fn atomic(
        self,
        memory: &Memory,
        size: usize,
        access: AtomicAccess<Value>,
    ) -> Result<Option<Value>, Fault> {
        memory.transact(|tx| {
            let host = self.host(&tx.state, size)?;
            tx.state.observations = None;
            if !matches!(size, 1 | 2 | 4 | 8) || !host.is_multiple_of(size as u64) {
                return Err(Fault::new(
                    "atomic access needs naturally aligned scalar storage",
                ));
            }
            // A peer may execute native code or use another mapping of the
            // same bytes. The transaction protects lifetime, not atomicity.
            macro_rules! access {
                ($atomic:ty, $int:ty) => {{
                    let bits = |value: &Value| {
                        value
                            .initialized_array(0)
                            .map(|bytes| <$int>::from_le_bytes(*bytes))
                            .map_err(representation_fault)
                    };
                    // SAFETY: this live writable mapping covers the aligned
                    // scalar for the transaction; the guest protocol excludes
                    // racing non-atomic or differently sized accesses.
                    let cell = unsafe { <$atomic>::from_ptr(host as *mut $int) };
                    let observed = match &access {
                        AtomicAccess::Load => cell.load(Order::Acquire),
                        AtomicAccess::Store(value) => {
                            cell.store(bits(value)?, Order::Release);
                            return Ok(None);
                        },
                        AtomicAccess::CompareExchange { expected, desired } => cell
                            .compare_exchange(
                                bits(expected)?,
                                bits(desired)?,
                                Order::SeqCst,
                                Order::SeqCst,
                            )
                            .unwrap_or_else(|actual| actual),
                    };
                    Representation::initialized(&observed.to_le_bytes())
                        .map(Some)
                        .map_err(representation_fault)
                }};
            }
            match size {
                1 => access!(AtomicU8, u8),
                2 => access!(AtomicU16, u16),
                4 => access!(AtomicU32, u32),
                8 => access!(AtomicU64, u64),
                _ => unreachable!(),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinary_raw_addresses_do_not_request_channel_custody() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let address = memory.reserve(32, 8).unwrap();
        assert!(
            memory
                .channel_place(address, || panic!("ordinary raw address"))
                .is_none()
        );
    }

    #[test]
    fn descriptor_copy_requires_current_custody_and_a_live_registration() {
        let mut machine = crate::machine::Machine::new().unwrap();
        let mut payload = *b"!FX";
        let owner = ActivationIdentity::fresh();
        let access = ChannelAccess::direct(owner);
        // SAFETY: this test exclusively owns the initialized array until
        // after revocation, with no simultaneous readers or writers.
        let registration = unsafe {
            machine
                .memory
                .register_channel(owner, payload.as_mut_ptr(), payload.len())
        }
        .unwrap();
        let address = registration.address(&machine.memory).unwrap() + 1;
        let raw = Value::initialized(&address.to_le_bytes()).unwrap();
        let slot = DataPointerSlot::decode(&raw, 0).unwrap();
        machine.memory.mark_foreign();
        assert!(slot.text(&machine, 2).is_err());
        {
            let inputs = machine.descriptor_inputs(access);
            let other = ChannelAccess::direct(ActivationIdentity::fresh());
            assert!(
                slot.text(inputs.machine.descriptor_inputs(other).machine, 2)
                    .is_err()
            );
            assert_eq!(slot.text(inputs.machine, 2).unwrap(), b"FX");
            assert!(slot.text(inputs.machine, 3).is_err());
        }
        assert!(slot.text(&machine, 2).is_err());
        drop(registration);
        assert!(
            slot.text(machine.descriptor_inputs(access).machine, 2)
                .is_err()
        );
    }

    #[test]
    fn channel_aliases_are_bounded_revocable_and_never_ffi_pointers() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let owner = ActivationIdentity::fresh();
        let mut bytes = [0u64; 4];
        let host = bytes.as_mut_ptr().cast::<u8>();
        // SAFETY: bytes stays live, synchronized and exclusively available
        // to the registration until dropped. Simulate reuse of the same view.
        let register = || unsafe { memory.register_channel(owner, host, 32) }.unwrap();
        let registration = register();
        let base = registration.address(&memory).unwrap();
        assert_ne!(base, host as u64);
        assert!(memory.reserve(4096, 1).is_err());
        let access = ChannelAccess::direct(owner);
        let denied = memory.channel_place(base, ChannelAccess::default).unwrap();
        assert!(denied.read(&memory, 1).is_err());
        let resolve = |address| memory.channel_place(address, || access).unwrap();
        let alias = resolve(base + 8);
        alias.fill(&memory, 24, 0).unwrap();
        assert!(alias.fill(&memory, 25, 1).is_err());
        assert!(
            resolve(base + 1)
                .atomic(&memory, 4, AtomicAccess::Load)
                .is_err()
        );
        let word = |n: u32| Value::initialized(&n.to_le_bytes()).unwrap();
        let swap = |desired| {
            alias
                .atomic(&memory, 4, AtomicAccess::CompareExchange {
                    expected: word(0),
                    desired: word(desired),
                })
                .unwrap()
                .unwrap()
        };
        assert_eq!(
            swap(42).initialized_bytes(0..4).unwrap(),
            &0u32.to_le_bytes()
        );
        assert_eq!(
            swap(73).initialized_bytes(0..4).unwrap(),
            &42u32.to_le_bytes()
        );
        let observed = alias
            .atomic(&memory, 4, AtomicAccess::Load)
            .unwrap()
            .unwrap();
        assert_eq!(
            observed.initialized_bytes(0..4).unwrap(),
            &42u32.to_le_bytes()
        );
        let Err(error) = memory.native_argument_reference(base + 8, &[]) else {
            panic!("a channel pointer must not reach native code");
        };
        assert!(error.message.contains("copy the bytes"));
        let raw = Value::initialized(&alias.address.to_le_bytes()).unwrap();
        let slot = DataPointerSlot::decode(&raw, 0).unwrap();
        // SAFETY: the four bytes hold an initialized word, exclusively used here.
        let order = unsafe { memory.compare_bytes(slot, slot, 4, |id| id == owner) }.unwrap();
        assert!(order.is_eq());
        memory.mark_foreign();
        drop(registration);
        let next = register();
        assert_ne!(next.address(&memory).unwrap(), base);
        assert!(resolve(base + 8).read(&memory, 1).is_err());
        assert!(alias.read(&memory, 1).is_err());
        assert!(alias.write(&memory, &word(1)).is_err());
        assert!(alias.atomic(&memory, 4, AtomicAccess::Load).is_err());
        assert!(memory.native_argument_reference(base + 8, &[]).is_err());
        drop(next);
        assert_eq!(bytes[1], 42);
    }
}
