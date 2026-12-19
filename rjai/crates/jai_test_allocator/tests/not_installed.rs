//! Observations refuse a binary that did not install the counting allocator.

#[test]
#[should_panic(expected = "CountingAllocator is not installed")]
fn thread_observation_requires_the_installed_allocator() {
    let _ignored = jai_test_allocator::observe_thread(|| vec![0_u8; 8]);
}

#[test]
#[should_panic(expected = "CountingAllocator is not installed")]
fn process_session_requires_the_installed_allocator() {
    let _session = jai_test_allocator::ProcessAllocations::start();
}
