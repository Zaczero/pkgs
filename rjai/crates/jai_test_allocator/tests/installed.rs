//! Observations through an installed counting allocator.

use jai_test_allocator::{AllocationCounts, CountingAllocator, ProcessAllocations, observe_thread};

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator::new();

const LARGE: usize = 1 << 20;

#[test]
fn thread_observation_counts_the_operation_and_its_release() {
    let ((), counts) = observe_thread(|| {
        let bytes = std::hint::black_box(vec![13_u8; 127]);
        drop(bytes);
    });
    assert_eq!(counts.allocations, 1);
    assert_eq!(counts.deallocations, 1);
    assert_eq!(counts.allocated_bytes, 127);
    assert_eq!(counts.net_bytes(), 0);
}

#[test]
fn thread_observation_reports_no_allocations_as_zero() {
    let (sum, counts) = observe_thread(|| std::hint::black_box([1_u64, 2, 3]).iter().sum::<u64>());
    assert_eq!(sum, 6);
    assert_eq!(counts, AllocationCounts::default());
}

#[test]
fn thread_observation_excludes_other_threads() {
    let ((), counts) = observe_thread(|| {
        std::thread::spawn(|| drop(std::hint::black_box(vec![0_u8; LARGE])))
            .join()
            .unwrap();
    });
    assert!(
        counts.allocated_bytes < LARGE as u64,
        "the spawned thread's allocation was attributed to the observer: {counts:?}"
    );
}

#[test]
fn reallocation_releases_the_old_size_and_allocates_the_new_size() {
    let ((), counts) = observe_thread(|| {
        let mut bytes = std::hint::black_box(Vec::<u8>::with_capacity(16));
        bytes.reserve_exact(4096);
        std::hint::black_box(&bytes);
        drop(bytes);
    });
    assert_eq!(counts.allocations, 2);
    assert_eq!(counts.deallocations, 2);
    assert_eq!(counts.allocated_bytes, 16 + 4096);
    assert_eq!(counts.deallocated_bytes, 16 + 4096);
}

#[test]
fn thread_observation_ends_when_the_operation_unwinds() {
    let unwound =
        std::panic::catch_unwind(|| observe_thread(|| panic!("observed operation failed")));
    assert!(unwound.is_err());
    let ((), counts) = observe_thread(|| drop(std::hint::black_box(Box::new(1_u32))));
    assert_eq!(counts.allocations, 1);
}

#[test]
#[should_panic(expected = "does not nest")]
fn thread_observation_does_not_nest() {
    let _ignored = observe_thread(|| observe_thread(|| ()));
}

#[test]
fn process_session_counts_spawned_threads_and_retained_bytes() {
    let session = ProcessAllocations::start();
    let before = session.counts();
    let retained = std::thread::spawn(|| std::hint::black_box(vec![7_u8; LARGE]))
        .join()
        .unwrap();
    let holding = session.counts().since(&before);
    assert!(holding.allocated_bytes >= LARGE as u64, "{holding:?}");
    assert!(holding.net_bytes() >= LARGE as i128, "{holding:?}");

    drop(retained);
    let released = session.counts().since(&before);
    assert!(
        released.net_bytes() <= holding.net_bytes() - LARGE as i128,
        "releasing the retained buffer did not lower net bytes: {holding:?} then {released:?}"
    );
}

#[test]
#[should_panic(expected = "another ProcessAllocations session is active")]
fn process_sessions_do_not_overlap() {
    let _first = ProcessAllocations::start();
    let _second = ProcessAllocations::start();
}
