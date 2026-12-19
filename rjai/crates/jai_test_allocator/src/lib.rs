//! Counting global allocator for test binaries.
//!
//! A test binary installs [`CountingAllocator`] once and then observes
//! allocation activity in one of two scopes:
//!
//! - [`observe_thread`] counts the calling thread's allocations while a closure
//!   runs. Work on other threads, including the test harness, cannot disturb
//!   it, so it suits assertions such as "this operation allocates nothing".
//! - [`ProcessAllocations`] counts every thread's allocations from the moment a
//!   session starts, including threads the test spawns. Differences between
//!   readings measure bytes retained across phases. Process-wide counts only
//!   describe the test when its process runs nothing else, so a session refuses
//!   to start outside nextest's process-per-test execution.
//!
//! Both scopes panic when the binary has not installed the allocator, so a
//! missing `#[global_allocator]` cannot read as "no allocations".
//!
//! ```
//! use jai_test_allocator::{CountingAllocator, observe_thread};
//!
//! #[global_allocator]
//! static ALLOCATOR: CountingAllocator = CountingAllocator::new();
//!
//! fn main() {
//!     let (bytes, counts) = observe_thread(|| vec![0_u8; 64]);
//!     assert_eq!(bytes.len(), 64);
//!     assert_eq!(counts.allocations, 1);
//!     assert_eq!(counts.allocated_bytes, 64);
//! }
//! ```
//!
//! Declaring the allocator static needs no unsafe code, so crates that forbid
//! `unsafe_code` can install it in their test targets. This crate owns the
//! single unsafe boundary: forwarding each request unchanged to [`System`].

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::ffi::OsStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Global allocator that forwards to [`System`] and counts what it serves.
///
/// Install it with `#[global_allocator]` in the test binary that observes
/// allocations. Counting adds one thread-local read per request, plus shared
/// atomic updates only while a [`ProcessAllocations`] session is active.
pub struct CountingAllocator(());

impl CountingAllocator {
    /// The allocator value to place in a `#[global_allocator]` static.
    #[must_use]
    pub const fn new() -> Self {
        Self(())
    }
}

impl Default for CountingAllocator {
    fn default() -> Self {
        Self::new()
    }
}

/// Allocation events and bytes observed in one scope.
///
/// A reallocation counts as one deallocation of the old size and one
/// allocation of the new size. Requests the system allocator refuses are not
/// counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AllocationCounts {
    /// Successful allocation, zeroed-allocation and reallocation requests.
    pub allocations: u64,
    /// Deallocations, including the release half of each reallocation.
    pub deallocations: u64,
    /// Bytes requested by the counted allocations.
    pub allocated_bytes: u64,
    /// Bytes released by the counted deallocations.
    pub deallocated_bytes: u64,
}

impl AllocationCounts {
    /// Bytes allocated minus bytes released in this scope.
    ///
    /// Negative when the observed work released memory allocated before the
    /// scope began.
    #[must_use]
    pub fn net_bytes(&self) -> i128 {
        i128::from(self.allocated_bytes) - i128::from(self.deallocated_bytes)
    }

    /// The events recorded after `earlier`, a reading from the same scope.
    ///
    /// # Panics
    ///
    /// Panics if `earlier` records more of any quantity than `self`, which
    /// means the readings come from different scopes or are reversed.
    #[must_use]
    pub fn since(&self, earlier: &Self) -> Self {
        let difference = |later: u64, earlier: u64| {
            later
                .checked_sub(earlier)
                .expect("allocation readings are reversed or come from different scopes")
        };
        Self {
            allocations: difference(self.allocations, earlier.allocations),
            deallocations: difference(self.deallocations, earlier.deallocations),
            allocated_bytes: difference(self.allocated_bytes, earlier.allocated_bytes),
            deallocated_bytes: difference(self.deallocated_bytes, earlier.deallocated_bytes),
        }
    }

    fn record_allocation(&mut self, bytes: usize) {
        self.allocations += 1;
        self.allocated_bytes += bytes as u64;
    }

    fn record_deallocation(&mut self, bytes: usize) {
        self.deallocations += 1;
        self.deallocated_bytes += bytes as u64;
    }
}

/// Run `operation` and count the allocations made on the calling thread.
///
/// Allocations made by other threads, including threads `operation` spawns,
/// are excluded; use [`ProcessAllocations`] to include them.
///
/// # Panics
///
/// Panics if [`CountingAllocator`] is not this binary's global allocator, or
/// if the calling thread is already inside `observe_thread`.
pub fn observe_thread<T>(operation: impl FnOnce() -> T) -> (T, AllocationCounts) {
    require_installed();
    THREAD_COUNTS.with(|counts| {
        assert!(
            counts.get().is_none(),
            "observe_thread does not nest on one thread"
        );
        counts.set(Some(AllocationCounts::default()));
    });
    let observation = ThreadObservation;
    let result = operation();
    let counts = THREAD_COUNTS
        .with(Cell::get)
        .expect("the thread observation started above is still active");
    drop(observation);
    (result, counts)
}

/// Ends the calling thread's observation, including when the operation unwinds.
struct ThreadObservation;

impl Drop for ThreadObservation {
    fn drop(&mut self) {
        // A thread being torn down has no observation left to end.
        let _ignored = THREAD_COUNTS.try_with(|counts| counts.set(None));
    }
}

/// Process-wide allocation counting, active from [`start`](Self::start) until
/// the session is dropped.
///
/// Readings include every thread. Join the threads whose work you measure
/// before reading: the join orders their counter updates before the read.
/// One session may be active at a time.
pub struct ProcessAllocations(());

impl ProcessAllocations {
    /// Reset the process-wide counters and start counting.
    ///
    /// # Panics
    ///
    /// Panics if [`CountingAllocator`] is not this binary's global allocator,
    /// if another session is active, or if the process is not running under
    /// nextest's process-per-test execution (`NEXTEST_EXECUTION_MODE`), where
    /// unrelated tests could share the process and its counts.
    #[must_use]
    pub fn start() -> Self {
        require_installed();
        if let Err(reason) =
            admit_execution_mode(std::env::var_os(EXECUTION_MODE_VARIABLE).as_deref())
        {
            panic!("{reason}");
        }
        assert!(
            SESSION_ACTIVE
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok(),
            "another ProcessAllocations session is active"
        );
        for counter in [
            &PROCESS_ALLOCATIONS,
            &PROCESS_DEALLOCATIONS,
            &PROCESS_ALLOCATED_BYTES,
            &PROCESS_DEALLOCATED_BYTES,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
        PROCESS_COUNTING.store(true, Ordering::Release);
        Self(())
    }

    /// Counts recorded since this session started.
    #[must_use]
    pub fn counts(&self) -> AllocationCounts {
        AllocationCounts {
            allocations: PROCESS_ALLOCATIONS.load(Ordering::Relaxed),
            deallocations: PROCESS_DEALLOCATIONS.load(Ordering::Relaxed),
            allocated_bytes: PROCESS_ALLOCATED_BYTES.load(Ordering::Relaxed),
            deallocated_bytes: PROCESS_DEALLOCATED_BYTES.load(Ordering::Relaxed),
        }
    }
}

impl Drop for ProcessAllocations {
    fn drop(&mut self) {
        PROCESS_COUNTING.store(false, Ordering::Release);
        SESSION_ACTIVE.store(false, Ordering::Release);
    }
}

const EXECUTION_MODE_VARIABLE: &str = "NEXTEST_EXECUTION_MODE";
const PROCESS_PER_TEST: &str = "process-per-test";

/// Admit process-wide counting only when this process runs a single test.
fn admit_execution_mode(mode: Option<&OsStr>) -> Result<(), String> {
    match mode {
        Some(mode) if mode == PROCESS_PER_TEST => Ok(()),
        Some(mode) => Err(format!(
            "process-wide allocation counts need one test per process, but \
             {EXECUTION_MODE_VARIABLE} is {mode:?}; run this test with cargo nextest"
        )),
        None => Err(format!(
            "process-wide allocation counts need one test per process; run this \
             test with cargo nextest, which sets {EXECUTION_MODE_VARIABLE}={PROCESS_PER_TEST}"
        )),
    }
}

/// Panic unless allocations in this process are served by [`CountingAllocator`].
fn require_installed() {
    if !INSTALLED.load(Ordering::Relaxed) {
        drop(std::hint::black_box(Box::new(0_u8)));
    }
    assert!(
        INSTALLED.load(Ordering::Relaxed),
        "jai_test_allocator::CountingAllocator is not installed; declare \
         `#[global_allocator] static ALLOCATOR: CountingAllocator = CountingAllocator::new();` \
         in this test binary"
    );
}

thread_local! {
    static THREAD_COUNTS: Cell<Option<AllocationCounts>> = const { Cell::new(None) };
}

static INSTALLED: AtomicBool = AtomicBool::new(false);
static SESSION_ACTIVE: AtomicBool = AtomicBool::new(false);
static PROCESS_COUNTING: AtomicBool = AtomicBool::new(false);
static PROCESS_ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static PROCESS_DEALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static PROCESS_ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);
static PROCESS_DEALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);

fn record_allocation(bytes: usize) {
    if !INSTALLED.load(Ordering::Relaxed) {
        INSTALLED.store(true, Ordering::Relaxed);
    }
    // A thread being torn down has no counts to update.
    let _ignored = THREAD_COUNTS.try_with(|counts| {
        if let Some(mut value) = counts.get() {
            value.record_allocation(bytes);
            counts.set(Some(value));
        }
    });
    if PROCESS_COUNTING.load(Ordering::Relaxed) {
        PROCESS_ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        PROCESS_ALLOCATED_BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

fn record_deallocation(bytes: usize) {
    // A thread being torn down has no counts to update.
    let _ignored = THREAD_COUNTS.try_with(|counts| {
        if let Some(mut value) = counts.get() {
            value.record_deallocation(bytes);
            counts.set(Some(value));
        }
    });
    if PROCESS_COUNTING.load(Ordering::Relaxed) {
        PROCESS_DEALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        PROCESS_DEALLOCATED_BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

// SAFETY: every method forwards its pointer, layout and size unchanged to
// `System`, which upholds the `GlobalAlloc` contract; counting only touches
// atomics and a const-initialized thread-local `Cell`, neither of which
// allocates or alters the ownership of the returned memory.
unsafe impl GlobalAlloc for CountingAllocator {
    /// # Safety
    ///
    /// The caller upholds the `GlobalAlloc::alloc` contract for `layout`.
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's layout satisfies `System.alloc`'s contract.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            record_allocation(layout.size());
        }
        pointer
    }

    /// # Safety
    ///
    /// The caller upholds the `GlobalAlloc::alloc_zeroed` contract for `layout`.
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's layout satisfies `System.alloc_zeroed`'s contract.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            record_allocation(layout.size());
        }
        pointer
    }

    /// # Safety
    ///
    /// The caller upholds the `GlobalAlloc::dealloc` contract: `pointer` is a
    /// live allocation from this allocator made with `layout`.
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: every allocation this allocator returns came from `System`
        // with the same layout, so the caller's pointer and layout are valid
        // for `System.dealloc`.
        unsafe { System.dealloc(pointer, layout) };
        record_deallocation(layout.size());
    }

    /// # Safety
    ///
    /// The caller upholds the `GlobalAlloc::realloc` contract: `pointer` is a
    /// live allocation from this allocator made with `layout`, and `new_size`
    /// is valid for `layout`'s alignment.
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the allocation came from `System` with `layout`, and the
        // caller guarantees `new_size` is valid for it.
        let resized = unsafe { System.realloc(pointer, layout, new_size) };
        if !resized.is_null() {
            record_deallocation(layout.size());
            record_allocation(new_size);
        }
        resized
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_counting_admits_only_process_per_test_execution() {
        assert_eq!(
            admit_execution_mode(Some(OsStr::new(PROCESS_PER_TEST))),
            Ok(())
        );
        let other = admit_execution_mode(Some(OsStr::new("shared-process"))).unwrap_err();
        assert!(other.contains("\"shared-process\""), "{other}");
        let absent = admit_execution_mode(None).unwrap_err();
        assert!(absent.contains("cargo nextest"), "{absent}");
    }

    #[test]
    fn readings_subtract_within_one_scope() {
        let earlier = AllocationCounts {
            allocations: 2,
            deallocations: 1,
            allocated_bytes: 96,
            deallocated_bytes: 32,
        };
        let later = AllocationCounts {
            allocations: 5,
            deallocations: 4,
            allocated_bytes: 160,
            deallocated_bytes: 128,
        };
        let delta = later.since(&earlier);
        assert_eq!(delta, AllocationCounts {
            allocations: 3,
            deallocations: 3,
            allocated_bytes: 64,
            deallocated_bytes: 96,
        });
        assert_eq!(delta.net_bytes(), -32);
    }

    #[test]
    #[should_panic(expected = "reversed or come from different scopes")]
    fn reversed_readings_are_rejected() {
        let later = AllocationCounts {
            allocations: 1,
            ..AllocationCounts::default()
        };
        let _ignored = AllocationCounts::default().since(&later);
    }
}
