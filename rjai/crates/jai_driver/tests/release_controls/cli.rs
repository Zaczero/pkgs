#[test]
fn startup_requires_an_explicit_compiler_artifact() {
    let error = super::parse_args(vec!["--workload".into(), "startup_version".into()]).unwrap_err();
    assert!(error.contains("--compiler PATH"));
}

#[test]
fn heaptrack_requires_a_separate_pass_from_perf() {
    let error = super::parse_args(vec![
        "--workload".into(),
        "basic_check".into(),
        "--compiler".into(),
        "/test/jai".into(),
        "--heaptrack".into(),
    ])
    .unwrap_err();
    assert!(error.contains("separate pass"));
}

#[test]
fn heaptrack_can_run_without_perf_counters() {
    let config = super::parse_args(vec![
        "--workload".into(),
        "basic_check".into(),
        "--compiler".into(),
        "/test/jai".into(),
        "--heaptrack".into(),
        "--no-perf".into(),
    ])
    .unwrap();
    assert!(config.use_heaptrack);
    assert!(!config.use_perf);
}
