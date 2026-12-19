//! Stable native backing for bytes the compile-time VM can address.
//!
//! This module owns the mapping only. It does not hand out references to guest
//! data or decide whether an address names a live VM allocation.

use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::ptr::NonNull;
#[cfg(windows)]
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(windows)]
use windows_sys::Win32::System::Memory::{
    MEM_COMMIT, MEM_RELEASE, MEM_RESERVE, PAGE_READWRITE, VirtualAlloc, VirtualFree,
};

use crate::MemoryError;

/// First preferred slot. Reservations scan upward by max(bytes, 64 GiB),
/// rounded to a power of two; unavailable slots are skipped.
const PREFERRED_BASE: usize = 0x2000_0000_0000;
/// Conservative exclusive 47-bit address ceiling for preferred mappings.
const PREFERRED_ADDRESS_LIMIT: usize = 1 << 47;
const PREFERRED_SLOT_ALIGNMENT: usize = 64 << 30;

pub struct Arena {
    base: NonNull<MaybeUninit<u8>>,
    reserved: usize,
    // Avoid a kernel transition for adjacent allocations in the same page.
    #[cfg(windows)]
    committed_page: AtomicUsize,
}

// SAFETY: process-mapping identity and extent are immutable.
// Safe methods construct bounded raw spans, never references to mapped bytes.
// Every byte access is unsafe and requires the caller's lifetime, alignment and
// synchronization proof (the VM baton for metadata and native synchronization
// for shared guest bytes). Borrowed spans retain the mapping; exclusive Drop
// cannot unmap it until those borrows end. The mapping has no thread affinity.
unsafe impl Send for Arena {}
// SAFETY: Windows commits are idempotent and never revoked while borrowed;
// the cache is atomic. Shared access grants no safe byte access.
// Overlapping raw accesses remain subject to the unsafe span contracts.
unsafe impl Sync for Arena {}

/// A bounded raw range whose mapping owner remains alive.
///
/// This carries no allocation-lifetime, initializedness or aliasing authority.
/// A span may bound a sparse reservation. Every unsafe byte operation requires
/// the accessed range to have backing established by [`Arena::commit`] and
/// the caller to obey the memory owner's lifetime and synchronization contract.
pub struct RawSpan<'mapping> {
    pointer: NonNull<MaybeUninit<u8>>,
    len: usize,
    _mapping: PhantomData<&'mapping Arena>,
}

impl Arena {
    pub const DEFAULT_RESERVATION: usize = PREFERRED_SLOT_ALIGNMENT;

    pub fn reserve(bytes: usize) -> Result<Self, MemoryError> {
        if bytes == 0 {
            return Err(MemoryError::InvalidSize);
        }
        if bytes > isize::MAX as usize {
            return Err(MemoryError::OutOfMemory);
        }
        if let Some(stride) = bytes
            .max(PREFERRED_SLOT_ALIGNMENT)
            .checked_next_power_of_two()
        {
            let mut address = PREFERRED_BASE;
            while address
                .checked_add(bytes)
                .is_some_and(|end| end <= PREFERRED_ADDRESS_LIMIT)
            {
                if let Ok(candidate) = Self::map(address, bytes)
                    && candidate.base() == address as u64
                {
                    return Ok(candidate);
                }
                // Darwin and older Linux kernels may return a different
                // address. Drop that candidate before probing the next slot.
                let Some(next) = address.checked_add(stride) else {
                    break;
                };
                address = next;
            }
        }
        Self::map(0, bytes)
    }

    #[cfg(windows)]
    pub(super) fn for_code(bytes: usize) -> Result<Self, MemoryError> {
        // Bypass preferred slots: only VM allocations need stable addresses.
        Self::map(0, bytes)
    }

    fn map(hint: usize, bytes: usize) -> Result<Self, MemoryError> {
        #[cfg(unix)]
        let pointer = {
            // Never use MAP_FIXED: the hint may name a live reservation.
            let flags = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS;
            #[cfg(target_os = "linux")]
            let flags = flags
                | libc::MAP_NORESERVE
                | if hint != 0 {
                    libc::MAP_FIXED_NOREPLACE
                } else {
                    0
                };
            // SAFETY: anonymous mapping, nonzero bounded length, no fixed
            // replacement, address is only a hint, no file is referenced.
            let pointer = unsafe {
                libc::mmap(
                    hint as *mut _,
                    bytes,
                    libc::PROT_READ | libc::PROT_WRITE,
                    flags,
                    -1,
                    0,
                )
            };
            if pointer == libc::MAP_FAILED {
                return Err(MemoryError::last_mapping_error());
            }
            if pointer.is_null() {
                // SAFETY: successful but unusable mapping, never published.
                unsafe { libc::munmap(pointer, bytes) };
                return Err(MemoryError::OutOfMemory);
            }
            pointer
        };
        #[cfg(windows)]
        // SAFETY: MEM_RESERVE never replaces an existing allocation. The
        // hint is null or a slot aligned to Windows allocation granularity.
        let pointer = unsafe { VirtualAlloc(hint as *const _, bytes, MEM_RESERVE, PAGE_READWRITE) };
        Ok(Self {
            base: NonNull::new(pointer.cast()).ok_or_else(MemoryError::last_mapping_error)?,
            reserved: bytes,
            #[cfg(windows)]
            committed_page: AtomicUsize::new(usize::MAX),
        })
    }

    /// Establish read/write backing for a concrete range before exposing
    /// it. Recommitting leaves bytes unchanged; this does not initialize
    /// guest values or transfer any allocation or synchronization authority.
    pub fn commit(&self, offset: usize, size: usize) -> Result<RawSpan<'_>, MemoryError> {
        let span = self.span(offset, size)?;
        #[cfg(windows)]
        if size != 0 {
            // Cache one fully covered 4 KiB unit. Even on a host with a
            // different page size we explicitly commit the entire unit.
            const UNIT: usize = 4096;
            let start = offset & !(UNIT - 1);
            let end = offset + size;
            if end > start + UNIT || self.committed_page.load(Ordering::Acquire) != start {
                let len = (start + UNIT).max(end).min(self.reserved) - start;
                // SAFETY: span validated the range. The rounded start and
                // clamped end are inside this live reservation. MEM_COMMIT
                // only adds backing, even on overlapping concurrent calls.
                let result = unsafe {
                    VirtualAlloc(
                        self.base.as_ptr().wrapping_add(start).cast(),
                        len,
                        MEM_COMMIT,
                        PAGE_READWRITE,
                    )
                };
                if result.is_null() {
                    return Err(MemoryError::last_mapping_error());
                }
                self.committed_page.store(start, Ordering::Release);
            }
        }
        Ok(span)
    }

    /// Process address for ABI representation only; this is not an allocation
    /// capability and does not authorize access.
    pub fn base(&self) -> u64 {
        self.base.as_ptr() as u64
    }

    pub fn reserved(&self) -> usize {
        self.reserved
    }

    /// Bound a range without committing any storage. The caller separately
    /// establishes backing, VM allocation/place lifetime and initializedness.
    pub fn span(&self, offset: usize, size: usize) -> Result<RawSpan<'_>, MemoryError> {
        if offset > self.reserved || size > self.reserved - offset {
            return Err(MemoryError::OutsideArena {
                address: u64::try_from(offset)
                    .ok()
                    .and_then(|offset| self.base().checked_add(offset))
                    .unwrap_or(u64::MAX),
                size,
            });
        }
        let pointer = self.base.as_ptr().wrapping_add(offset);
        Ok(RawSpan {
            pointer: NonNull::new(pointer).ok_or(MemoryError::OutOfMemory)?,
            len: size,
            _mapping: PhantomData,
        })
    }

    /// Raw access to a provider-owned address outside this mapping.
    ///
    /// # Safety
    /// `address..address+out.len()` must be live, readable, initialized and
    /// race-free for this operation, and must not overlap `out`. The caller
    /// retains its true provider lifetime. This function creates no Rust
    /// reference to the source.
    pub unsafe fn read_external(address: u64, out: &mut [u8]) -> Result<(), MemoryError> {
        if out.is_empty() {
            return Ok(());
        }
        let address = usize::try_from(address).map_err(|_| MemoryError::AddressOverflow)?;
        address
            .checked_add(out.len())
            .ok_or(MemoryError::AddressOverflow)?;
        // SAFETY: validity, initialization, lifetime and race freedom are the
        // caller's obligations stated above.
        unsafe {
            std::ptr::copy_nonoverlapping(
                address as *const MaybeUninit<u8>,
                out.as_mut_ptr().cast::<MaybeUninit<u8>>(),
                out.len(),
            );
        }
        Ok(())
    }

    /// Raw access to a provider-owned address outside this mapping.
    ///
    /// # Safety
    /// `address..address+bytes.len()` must be live, writable and race-free for
    /// this operation, and must not overlap `bytes`. The caller retains its
    /// true provider lifetime. This function creates no Rust reference to the
    /// destination.
    pub unsafe fn write_external(address: u64, bytes: &[u8]) -> Result<(), MemoryError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let address = usize::try_from(address).map_err(|_| MemoryError::AddressOverflow)?;
        address
            .checked_add(bytes.len())
            .ok_or(MemoryError::AddressOverflow)?;
        // SAFETY: validity, lifetime and race freedom are the caller's
        // obligations stated above; source bytes are an owned initialized slice.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr().cast::<MaybeUninit<u8>>(),
                address as *mut MaybeUninit<u8>,
                bytes.len(),
            );
        }
        Ok(())
    }

    /// Copy a provider-owned representation without observing unknown lanes.
    ///
    /// # Safety
    /// The requested source range must be live, readable and race-free for the
    /// operation. It may contain uninitialized bytes. The provider's lifetime
    /// must cover the copy, and the range must not overlap `out`.
    pub(crate) unsafe fn read_external_repr(
        address: u64,
        out: &mut [MaybeUninit<u8>],
    ) -> Result<(), MemoryError> {
        if out.is_empty() {
            return Ok(());
        }
        let address = usize::try_from(address).map_err(|_| MemoryError::AddressOverflow)?;
        address
            .checked_add(out.len())
            .ok_or(MemoryError::AddressOverflow)?;
        // SAFETY: caller supplies readable disjoint storage and exclusion;
        // MaybeUninit lanes preserve unknown bytes without observing them.
        unsafe {
            std::ptr::copy_nonoverlapping(
                address as *const MaybeUninit<u8>,
                out.as_mut_ptr(),
                out.len(),
            )
        };
        Ok(())
    }

    /// Copy opaque lanes into provider-owned storage.
    ///
    /// # Safety
    /// The destination range must be live, writable and race-free for the
    /// operation, with its provider lifetime retained. It must not overlap
    /// `lanes`. The destination may become partially uninitialized.
    pub unsafe fn write_external_repr(
        address: u64,
        lanes: &[MaybeUninit<u8>],
    ) -> Result<(), MemoryError> {
        if lanes.is_empty() {
            return Ok(());
        }
        let address = usize::try_from(address).map_err(|_| MemoryError::AddressOverflow)?;
        address
            .checked_add(lanes.len())
            .ok_or(MemoryError::AddressOverflow)?;
        // SAFETY: the caller supplies writable disjoint storage and exclusion.
        unsafe {
            std::ptr::copy_nonoverlapping(
                lanes.as_ptr(),
                address as *mut MaybeUninit<u8>,
                lanes.len(),
            )
        };
        Ok(())
    }

    /// Fill a provider-owned range outside this mapping.
    ///
    /// # Safety
    /// The destination range must be live, writable and race-free for the
    /// operation. The caller retains its actual provider lifetime.
    pub unsafe fn fill_external(address: u64, size: usize, byte: u8) -> Result<(), MemoryError> {
        if size == 0 {
            return Ok(());
        }
        let address = usize::try_from(address).map_err(|_| MemoryError::AddressOverflow)?;
        address
            .checked_add(size)
            .ok_or(MemoryError::AddressOverflow)?;
        // SAFETY: validity, lifetime and race freedom are the caller's
        // obligations stated above.
        unsafe { std::ptr::write_bytes(address as *mut u8, byte, size) };
        Ok(())
    }
}

impl RawSpan<'_> {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn subspan(&self, range: Range<usize>) -> Result<RawSpan<'_>, MemoryError> {
        if range.start > range.end || range.end > self.len {
            return Err(MemoryError::RangeOutOfBounds {
                offset: range.start,
                size: range.end.saturating_sub(range.start),
                range_size: self.len,
            });
        }
        let pointer = self.pointer.as_ptr().wrapping_add(range.start);
        Ok(RawSpan {
            pointer: NonNull::new(pointer).ok_or(MemoryError::OutOfMemory)?,
            len: range.end - range.start,
            _mapping: PhantomData,
        })
    }

    /// Copy representation bytes into an equally sized, non-overlapping owned
    /// destination. Uninitialized source representation remains uninitialized.
    ///
    /// # Safety
    /// No concurrent access may conflict with this range. `out` must not
    /// overlap the mapping range. Callers may treat output as initialized `u8`
    /// only when their owner has established that fact.
    pub unsafe fn read_repr(&self, out: &mut [MaybeUninit<u8>]) -> Result<(), MemoryError> {
        self.check_length(out.len())?;
        if self.len == 0 {
            return Ok(());
        }
        // SAFETY: the stated preconditions guarantee source validity and
        // non-overlap; MaybeUninit accepts any representation bytes.
        unsafe { std::ptr::copy_nonoverlapping(self.pointer.as_ptr(), out.as_mut_ptr(), self.len) };
        Ok(())
    }

    /// Write equally sized representation bytes from a non-overlapping owned
    /// source. Initialization state is copied with the bytes.
    ///
    /// # Safety
    /// No concurrent access may conflict with this range. `input` must not
    /// overlap the mapping range.
    pub unsafe fn write_repr(&self, input: &[MaybeUninit<u8>]) -> Result<(), MemoryError> {
        self.check_length(input.len())?;
        if self.len == 0 {
            return Ok(());
        }
        // SAFETY: the stated preconditions guarantee destination validity and
        // non-overlap; MaybeUninit accepts any representation bytes.
        unsafe { std::ptr::copy_nonoverlapping(input.as_ptr(), self.pointer.as_ptr(), self.len) };
        Ok(())
    }

    /// Copy an equally sized range with memmove semantics.
    ///
    /// # Safety
    /// The caller excludes conflicting accesses and ensures both spans remain
    /// within live backing throughout the operation.
    pub unsafe fn copy_from(&self, source: &RawSpan<'_>) -> Result<(), MemoryError> {
        self.check_length(source.len)?;
        if self.len == 0 {
            return Ok(());
        }
        // SAFETY: each span is bounded by its live mapping and the caller
        // excludes conflicting access. `copy` permits overlapping ranges.
        unsafe { std::ptr::copy(source.pointer.as_ptr(), self.pointer.as_ptr(), self.len) };
        Ok(())
    }

    /// Fill only this range.
    ///
    /// # Safety
    /// The caller excludes conflicting accesses and keeps this range live.
    pub unsafe fn fill(&self, byte: u8) {
        if self.len != 0 {
            // SAFETY: the range is bounded and the caller excludes conflicts.
            unsafe { std::ptr::write_bytes(self.pointer.as_ptr(), byte, self.len) };
        }
    }

    /// Compare bounded byte sequences in place, including overlapping spans.
    /// Compare the common prefix first, then the lengths.
    ///
    /// # Safety
    /// Both prefixes through the shorter length must cover live, initialized,
    /// readable bytes with no conflicting accesses throughout the comparison.
    pub unsafe fn compare_bytes(&self, other: &RawSpan<'_>) -> std::cmp::Ordering {
        let len = self.len.min(other.len);
        if len == 0 {
            return self.len.cmp(&other.len);
        }
        // SAFETY: both mappings cover the shorter length. The caller
        // establishes readable lifetimes, initialization and synchronization.
        // memcmp accepts overlap and needs no Rust references to guest bytes.
        unsafe {
            libc::memcmp(
                self.pointer.as_ptr().cast(),
                other.pointer.as_ptr().cast(),
                len,
            )
        }
        .cmp(&0)
        .then_with(|| self.len.cmp(&other.len))
    }

    /// Read initialized representation as bytes into an owned destination.
    ///
    /// # Safety
    /// Every source byte must be initialized and race-free, and `out` must not
    /// overlap this span.
    pub unsafe fn read_bytes(&self, out: &mut [u8]) -> Result<(), MemoryError> {
        self.check_length(out.len())?;
        if self.len != 0 {
            // SAFETY: the caller establishes initialization and non-overlap.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.pointer.as_ptr().cast::<u8>(),
                    out.as_mut_ptr(),
                    self.len,
                )
            };
        }
        Ok(())
    }

    /// Write initialized bytes from an owned source.
    ///
    /// # Safety
    /// The caller excludes conflicting access and `input` must not overlap
    /// this span.
    pub unsafe fn write_bytes(&self, input: &[u8]) -> Result<(), MemoryError> {
        self.check_length(input.len())?;
        if self.len != 0 {
            // SAFETY: the caller establishes non-overlap and no conflicting
            // access; input is initialized Rust byte data.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    input.as_ptr(),
                    self.pointer.as_ptr().cast::<u8>(),
                    self.len,
                )
            };
        }
        Ok(())
    }

    /// Actual native address for a separately authorized exposure.
    ///
    /// # Safety
    /// The caller must retain the backing owner and enforce the provider's
    /// pointer lifetime/synchronization contract.
    pub unsafe fn native_pointer(&self) -> *mut MaybeUninit<u8> {
        self.pointer.as_ptr()
    }

    fn check_length(&self, actual: usize) -> Result<(), MemoryError> {
        if actual == self.len {
            return Ok(());
        }
        Err(MemoryError::InvalidRangeLength {
            expected: self.len,
            actual,
        })
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        #[cfg(windows)]
        // SAFETY: exclusive Drop owns the original VirtualAlloc reservation;
        // MEM_RELEASE requires its original base and zero length.
        unsafe {
            VirtualFree(self.base.as_ptr().cast(), 0, MEM_RELEASE);
        }
        #[cfg(unix)]
        // SAFETY: the mapping was created by reserve and is unmapped once.
        unsafe {
            libc::munmap(self.base.as_ptr().cast(), self.reserved);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapping_owner_is_send_sync_without_granting_byte_access() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Arena>();
    }

    #[test]
    fn shared_mapping_retains_native_atomic_storage_until_workers_return() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::{Arc, Barrier};

        let arena = Arc::new(Arena::reserve(1 << 20).unwrap());
        let weak = Arc::downgrade(&arena);
        let span = arena.commit(64, std::mem::size_of::<AtomicU64>()).unwrap();
        // SAFETY: this span is private, mapped and large enough for the atomic.
        let pointer = unsafe { span.native_pointer().cast::<AtomicU64>() };
        assert_eq!(pointer.addr() % std::mem::align_of::<AtomicU64>(), 0);
        // SAFETY: initialize the aligned atomic before publishing any worker.
        unsafe { pointer.write(AtomicU64::new(41)) };
        let ready = Arc::new(Barrier::new(5));
        let workers = (0..4)
            .map(|_| {
                let arena = Arc::clone(&arena);
                let ready = Arc::clone(&ready);
                std::thread::spawn(move || {
                    ready.wait();
                    let span = arena.commit(64, std::mem::size_of::<AtomicU64>()).unwrap();
                    // SAFETY: the initialized atomic remains live in this retained
                    // mapping; all overlapping accesses use the same atomic width.
                    let atomic = unsafe { &*span.native_pointer().cast::<AtomicU64>() };
                    for _ in 0..17 {
                        atomic.fetch_add(3, Ordering::Relaxed);
                    }
                    arena
                })
            })
            .collect::<Vec<_>>();
        drop(arena);
        assert!(weak.upgrade().is_some());
        ready.wait();
        let retained = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>();
        let span = retained[0]
            .commit(64, std::mem::size_of::<AtomicU64>())
            .unwrap();
        assert_eq!(
            // SAFETY: every worker returned; this is the same retained atomic.
            unsafe { &*span.native_pointer().cast::<AtomicU64>() }.load(Ordering::Relaxed),
            245
        );
        drop(retained);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn raw_span_transfers_initialized_representation() {
        let arena = Arena::reserve(1 << 20).unwrap();
        let span = arena.commit(16, 8).unwrap();
        // SAFETY: the test owns the mapped span exclusively and initializes
        // every byte before reading it.
        unsafe {
            span.write_bytes(&7u64.to_le_bytes()).unwrap();
            let mut output = [0; 8];
            span.read_bytes(&mut output).unwrap();
            assert_eq!(output, 7u64.to_le_bytes());
            span.fill(0);
            span.read_bytes(&mut output).unwrap();
            assert_eq!(output, [0; 8]);
        }
    }

    #[test]
    fn raw_ranges_are_bounded_by_the_mapping() {
        let arena = Arena::reserve(1 << 20).unwrap();
        assert!(arena.commit(1 << 20, 1).is_err());
        assert!(arena.commit(1, usize::MAX).is_err());
        assert!(arena.commit(0, 1 << 20).is_ok());
    }

    #[test]
    fn byte_equality_is_counted_and_allows_overlapping_packed_spans() {
        let arena = Arena::reserve(1 << 20).unwrap();
        let whole = arena.commit(1, 6).unwrap();
        let first = whole.subspan(0..4).unwrap();
        let shifted = whole.subspan(2..6).unwrap();
        let empty = whole.subspan(6..6).unwrap();
        // SAFETY: exclusive arena access, with all compared bytes initialized.
        unsafe {
            whole.write_bytes(&[0, 255, 0, 255, 0, 255]).unwrap();
            assert!(first.compare_bytes(&shifted).is_eq());
            assert!(whole.compare_bytes(&first).is_gt());
            assert!(empty.compare_bytes(&empty).is_eq());
            whole.subspan(5..6).unwrap().fill(1);
            assert!(first.compare_bytes(&shifted).is_gt());
        }
    }

    #[test]
    fn raw_move_overlaps_in_both_directions_and_at_exact_alias() {
        let arena = Arena::reserve(1 << 20).unwrap();
        let whole = arena.commit(0, 8).unwrap();
        let first = arena.commit(0, 6).unwrap();
        let shifted = arena.commit(2, 6).unwrap();
        // SAFETY: all spans belong to this live, exclusively accessed arena;
        // copy_from permits overlap and bytes are initialized before reading.
        unsafe {
            whole.write_bytes(&[1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
            shifted.copy_from(&first).unwrap();
            let mut output = [0; 8];
            whole.read_bytes(&mut output).unwrap();
            assert_eq!(output, [1, 2, 1, 2, 3, 4, 5, 6]);

            whole.write_bytes(&[1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
            first.copy_from(&shifted).unwrap();
            whole.read_bytes(&mut output).unwrap();
            assert_eq!(output, [3, 4, 5, 6, 7, 8, 7, 8]);

            whole.copy_from(&whole).unwrap();
            let empty = arena.commit(8, 0).unwrap();
            empty.copy_from(&empty).unwrap();
            empty.fill(0xFF);
        }
    }

    #[test]
    fn byte_ranges_allow_packed_offsets_and_preserve_unknown_lanes() {
        let arena = Arena::reserve(1 << 20).unwrap();
        let packed = arena.commit(1, 9).unwrap();
        let source = [
            MaybeUninit::new(0x31),
            MaybeUninit::uninit(),
            MaybeUninit::new(0x79),
        ];
        let destination = packed.subspan(2..5).unwrap();
        // SAFETY: the destination is live and exclusively accessed; the repr
        // copy permits unknown lanes and only initialized lanes are read.
        unsafe {
            destination.write_repr(&source).unwrap();
            let mut copied = [MaybeUninit::uninit(); 3];
            destination.read_repr(&mut copied).unwrap();
            assert_eq!(copied[0].assume_init(), 0x31);
            assert_eq!(copied[2].assume_init(), 0x79);
        }
    }

    #[test]
    fn raw_transfers_reject_wrong_lengths_without_touching_bytes() {
        let arena = Arena::reserve(1 << 20).unwrap();
        let span = arena.commit(0, 4).unwrap();
        let other = arena.commit(8, 3).unwrap();
        assert!(span.subspan(2..5).is_err());
        // SAFETY: both spans are live and exclusively held; the wrong lengths
        // are rejected before any bytes are read or written.
        assert!(unsafe { span.copy_from(&other) }.is_err());
        // SAFETY: the span is live and exclusive; the length mismatch is rejected.
        assert!(unsafe { span.write_bytes(&[1, 2, 3]) }.is_err());
    }

    #[test]
    fn sparse_commit_preserves_neighbors_and_does_not_back_the_gap() {
        let size = Arena::DEFAULT_RESERVATION + 1;
        let arena = Arena::reserve(size).unwrap();
        let reservation = arena.span(0, size).unwrap();
        assert_eq!(reservation.len(), size);
        assert!(arena.commit(size, 0).unwrap().is_empty());
        let first = arena.commit(4095, 2).unwrap();
        // SAFETY: exclusive, freshly committed bytes.
        unsafe { first.write_bytes(&[11, 12]).unwrap() };
        let last = arena.commit(size - 1, 1).unwrap();
        let again = arena.commit(4096, 1).unwrap();
        let mut bytes = [0; 2];
        // SAFETY: all accessed bytes were committed above; reads follow
        // exclusive initialization and do not overlap the destination.
        unsafe {
            last.fill(42);
            again.fill(13);
            first.read_bytes(&mut bytes).unwrap();
            let mut tail = [0];
            last.read_bytes(&mut tail).unwrap();
            assert_eq!(tail, [42]);
        }
        assert_eq!(bytes, [11, 13]);
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Memory::{MEMORY_BASIC_INFORMATION, VirtualQuery};
            for (offset, state) in [
                (4095, MEM_COMMIT),
                (size / 2, MEM_RESERVE),
                (size - 1, MEM_COMMIT),
            ] {
                let mut info = MEMORY_BASIC_INFORMATION::default();
                let len = size_of::<MEMORY_BASIC_INFORMATION>();
                // SAFETY: query this live reservation into a sized record.
                let written = unsafe {
                    VirtualQuery(
                        arena.base.as_ptr().wrapping_add(offset).cast(),
                        &mut info,
                        len,
                    )
                };
                assert_eq!(written, len);
                assert_eq!(info.State, state);
            }
        }
    }

    #[test]
    fn preferred_slots_are_deterministic_and_reused_after_drop() {
        // Other tests, including representation tests, reserve preferred
        // slots concurrently. Check the exact process-wide sequence alone.
        const CHILD: &str = "JAI_MEMORY_PREFERRED_SLOTS_TEST";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "--nocapture",
                    "arena::tests::preferred_slots_are_deterministic_and_reused_after_drop",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success() && String::from_utf8_lossy(&output.stderr).contains(CHILD),
                "{output:?}"
            );
            return;
        }
        let first = Arena::reserve(1 << 20).unwrap();
        let second = Arena::reserve(1 << 20).unwrap();
        let third = Arena::reserve(1 << 20).unwrap();

        let stride = PREFERRED_SLOT_ALIGNMENT as u64;
        assert_eq!(first.base(), PREFERRED_BASE as u64);
        assert_eq!(second.base(), PREFERRED_BASE as u64 + stride);
        assert_eq!(third.base(), PREFERRED_BASE as u64 + 2 * stride);

        drop(second);
        let reused = Arena::reserve(1 << 20).unwrap();
        assert_eq!(reused.base(), PREFERRED_BASE as u64 + stride);
        eprintln!("{CHILD}");
    }
}
