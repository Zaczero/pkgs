#[test]
fn perf_counters_keep_running_validity_and_cycles() {
    let counters = super::parse_perf_counters(
        b"12345,,instructions:u,987654321,87.50\n6789,,cycles:u,987654321,87.50\n",
    );
    assert_eq!(counters.instructions.value, Some(12345));
    assert_eq!(
        counters.instructions.running_time.as_deref(),
        Some("987654321")
    );
    assert_eq!(counters.instructions.running_percent, Some(87.5));
    assert_eq!(counters.cycles.value, Some(6789));
    assert_eq!(counters.cycles.running_percent, Some(87.5));
}

#[test]
fn unavailable_perf_counter_is_null_with_a_reason() {
    let counter = super::parse_perf_counters(b"");
    let instructions = counter.instructions.to_value("instructions:u");
    assert_eq!(instructions["value"], serde_json::Value::Null);
    assert!(
        instructions["unavailable_reason"]
            .as_str()
            .is_some_and(|reason| !reason.is_empty())
    );
    assert_eq!(counter.cycles.value, None);
}

#[test]
fn zero_running_fraction_invalidates_a_zero_count() {
    let counters = super::parse_perf_counters(b"0,,instructions:u,0,0.00\n0,,cycles:u,0,0.00\n");
    assert_eq!(counters.instructions.value, None);
    assert!(counters.instructions.unavailable_reason.is_some());
}
