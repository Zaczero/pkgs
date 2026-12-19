use super::*;

#[test]
fn timing_totals_count_explicit_and_dropped_tokens_without_retaining_events() {
    let recorder = Telemetry::new(TelemetryConfig {
        mode: TelemetryMode::Timings,
        ..Default::default()
    });
    let handle = recorder.handle().unwrap();
    let a = handle.begin_phase(Phase::NativeCodegen);
    handle.begin_phase(Phase::NativeCodegen).finish();
    drop(a);
    handle.begin_subprocess("lld").finish(Some(0), None, None);
    let totals = recorder.timing_totals();
    assert_eq!(totals["native_codegen"].0, 2);
    assert_eq!(totals["link"].0, 1);
    let snapshot = recorder.snapshot();
    assert!(snapshot.phases.is_empty() && snapshot.subprocesses.is_empty());
}

#[test]
fn disabled_owner_has_no_events_or_timestamps() {
    let telemetry = Telemetry::disabled();
    assert!(!telemetry.is_enabled());
    assert!(telemetry.handle().is_none());
    assert!(!telemetry.snapshot().instrumented);
    assert!(telemetry.snapshot().phases.is_empty());
}

#[test]
fn phase_and_work_order_are_stable_and_unsupported_metrics_are_absent() {
    let telemetry = Telemetry::new(TelemetryConfig::enabled());
    telemetry.set_identity(TelemetryIdentity::new(
        "compiler",
        "artifact",
        "sources",
        "workspace",
        "llvm",
    ));
    let handle = telemetry.handle().unwrap();
    let parse = handle.begin_phase(Phase::Parse);
    parse.add_metric(Metric::Tokens, 7);
    parse.add_metric(Metric::Tokens, 2);
    parse.finish();
    let semantic = handle.begin_phase(Phase::Semantic);
    semantic.add_metric(Metric::SemanticQuiescence, 1);
    drop(semantic);
    let snapshot = telemetry.snapshot();
    assert_eq!(
        snapshot
            .phases
            .iter()
            .map(|phase| phase.phase)
            .collect::<Vec<_>>(),
        vec![Phase::Parse, Phase::Semantic]
    );
    assert_eq!(snapshot.metric(Metric::Tokens), Some(9));
    assert_eq!(snapshot.metric(Metric::PhasePeakBytes), None);
    assert!(snapshot.phases[0].end_ns >= snapshot.phases[0].start_ns);
}

#[test]
fn source_records_and_json_are_deterministic() {
    let telemetry = Telemetry::new(TelemetryConfig::enabled());
    let handle = telemetry.handle().unwrap();
    handle.record_source_visit("/z.jai", "user", 4);
    handle.record_source_visit("/a.jai", "compiler", 3);
    handle.record_source_visit("/z.jai", "user", 4);
    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.metric(Metric::SourceFiles), Some(2));
    assert_eq!(snapshot.metric(Metric::SourceBytes), Some(7));
    assert_eq!(snapshot.metric(Metric::SourceVisits), Some(3));
    assert_eq!(snapshot.sources[0].path, "/a.jai");
    let mut json = Vec::new();
    telemetry
        .emit(TelemetryOutputMode::Json, &mut json)
        .unwrap();
    let text = String::from_utf8(json).unwrap();
    assert!(text.starts_with("{\"schema\":\"jai.compiler.telemetry.v1\""));
    assert!(text.contains("\"source_files\":2"));
    assert!(!text.contains("phase_peak_bytes"));
}

#[test]
fn independent_handles_do_not_mix_workspaces() {
    let first = Telemetry::new(TelemetryConfig::enabled());
    let second = Telemetry::new(TelemetryConfig::enabled());
    first.handle().unwrap().add_metric(Metric::JirFunctions, 2);
    second.handle().unwrap().add_metric(Metric::JirFunctions, 9);
    assert_eq!(first.snapshot().metric(Metric::JirFunctions), Some(2));
    assert_eq!(second.snapshot().metric(Metric::JirFunctions), Some(9));
}

#[test]
fn separate_handles_remain_isolated_across_threads() {
    let first = Telemetry::new(TelemetryConfig::enabled());
    let second = Telemetry::new(TelemetryConfig::enabled());
    let first_handle = first.handle().unwrap();
    let second_handle = second.handle().unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| first_handle.add_metric(Metric::SourceFiles, 3));
        scope.spawn(|| second_handle.add_metric(Metric::SourceFiles, 5));
    });
    assert_eq!(first.snapshot().metric(Metric::SourceFiles), Some(3));
    assert_eq!(second.snapshot().metric(Metric::SourceFiles), Some(5));
}

#[cfg(target_os = "linux")]
#[test]
fn process_memory_is_sampled_only_when_requested() {
    let telemetry = Telemetry::new(TelemetryConfig::enabled().with_process_memory(true));
    let phase = telemetry.handle().unwrap().begin_phase(Phase::Complete);
    drop(phase);
    let snapshot = telemetry.snapshot();
    assert!(
        snapshot.phases[0]
            .memory
            .as_ref()
            .is_some_and(|memory| memory.rss_bytes.is_some())
    );
    assert_eq!(snapshot.metric(Metric::PhaseAllocatedBytes), None);
    assert_eq!(snapshot.metric(Metric::PhaseLiveBytes), None);
    assert_eq!(snapshot.metric(Metric::PhasePeakBytes), None);
}

#[test]
fn snapshot_json_preserves_v1_wire_bytes() {
    let snapshot = json_snapshot();
    let mut bytes = Vec::new();
    snapshot.write_json(&mut bytes).unwrap();

    assert_eq!(
        bytes.as_slice(),
        r#"{"schema":"jai.compiler.telemetry.v1","instrumented":true,"identity":{"compiler":"quote\" slash\\ nul\u0000 backspace\u0008 formfeed\u000c \u001f \u007f\u0080\u009f newline\n carriage\r tab\t snowman ☃","artifact":"artifact","source_set":"sources","workspace":"workspace","backend":"llvm"},"labels":{"process":"cold","storage":"arc_warm_storage_cold"},"metrics":{"semantic_passes":0,"namespace_imports":18446744073709551615},"sources":[{"path":"src/\u007f\u0085","provenance":"user","bytes":18446744073709551615,"visits":0}],"phases":[{"sequence":0,"phase":"complete","start_ns":0,"end_ns":18446744073709551615,"metrics":{"semantic_passes":0,"namespace_imports":18446744073709551615},"memory":{"allocated_bytes":0,"peak_bytes":2,"pss_bytes":4,"synchronized":true}},{"sequence":1,"phase":"parse","start_ns":3,"end_ns":4,"metrics":{}}],"subprocesses":[{"sequence":0,"identity":"linker","start_ns":0,"end_ns":1,"duration_ns":1,"status":-7,"input_bytes":0},{"sequence":1,"identity":"assembler","start_ns":2,"end_ns":3,"duration_ns":1,"output_bytes":9}]}"#
            .as_bytes()
    );
}

#[test]
fn snapshot_json_buffers_before_the_single_writer_call() {
    struct CountingWriter(usize);

    impl std::io::Write for CountingWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += 1;
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut writer = CountingWriter(0);
    json_snapshot().write_json(&mut writer).unwrap();
    assert_eq!(writer.0, 1);
}

#[test]
fn snapshot_json_propagates_writer_failure() {
    struct FailingWriter {
        calls: usize,
    }

    impl std::io::Write for FailingWriter {
        fn write(&mut self, _bytes: &[u8]) -> std::io::Result<usize> {
            self.calls += 1;
            Err(std::io::ErrorKind::BrokenPipe.into())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut writer = FailingWriter { calls: 0 };
    let error = json_snapshot().write_json(&mut writer).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    assert_eq!(writer.calls, 1);
}

fn json_snapshot() -> TelemetrySnapshot {
    use std::collections::BTreeMap;

    TelemetrySnapshot {
        instrumented: true,
        owners: OwnerSummary::default(),
        milestones: Vec::new(),
        identity: TelemetryIdentity::new(
            "quote\" slash\\ nul\0 backspace\u{8} formfeed\u{c} \u{1f} \u{7f}\u{80}\u{9f} newline\n carriage\r tab\t snowman ☃",
            "artifact",
            "sources",
            "workspace",
            "llvm",
        ),
        labels: RunLabels {
            process_state: ProcessState::Cold,
            storage_state: StorageState::ArcWarmStorageCold,
        },
        metrics: BTreeMap::from([
            (Metric::SemanticPasses, 0),
            (Metric::NamespaceImports, u64::MAX),
        ]),
        sources: vec![SourceRecord {
            path: "src/\u{7f}\u{85}".into(),
            provenance: "user".into(),
            bytes: u64::MAX,
            visits: 0,
        }],
        phases: vec![
            PhaseRecord {
                sequence: 0,
                phase: Phase::Complete,
                start_ns: 0,
                end_ns: u64::MAX,
                metrics: BTreeMap::from([
                    (Metric::SemanticPasses, 0),
                    (Metric::NamespaceImports, u64::MAX),
                ]),
                memory: Some(MemoryMarker {
                    allocated_bytes: Some(0),
                    live_bytes: None,
                    peak_bytes: Some(2),
                    rss_bytes: None,
                    pss_bytes: Some(4),
                    synchronized: true,
                }),
            },
            PhaseRecord {
                sequence: 1,
                phase: Phase::Parse,
                start_ns: 3,
                end_ns: 4,
                metrics: BTreeMap::new(),
                memory: None,
            },
        ],
        subprocesses: vec![
            SubprocessRecord {
                sequence: 0,
                identity: "linker".into(),
                start_ns: 0,
                end_ns: 1,
                duration_ns: 1,
                status: Some(-7),
                input_bytes: Some(0),
                output_bytes: None,
            },
            SubprocessRecord {
                sequence: 1,
                identity: "assembler".into(),
                start_ns: 2,
                end_ns: 3,
                duration_ns: 1,
                status: None,
                input_bytes: None,
                output_bytes: Some(9),
            },
        ],
    }
}

#[test]
fn owner_summary_counts_nested_work_without_double_counting_children() {
    let telemetry = Telemetry::new(TelemetryConfig {
        collect_allocations: true,
        ..TelemetryConfig::enabled()
    });
    let handle = telemetry.handle();
    record_on_thread(handle.as_ref(), || {
        let _command = span(Owner::Command);
        record_allocation(7);
        {
            let _lookup = span(Owner::NamespaceEvaluate);
            record_allocation(11);
            count(Work::LookupDeclarationRows, 5);
        }
    });
    count(Work::LookupDeclarationRows, 900);
    let summary = telemetry.snapshot().owners;
    assert_eq!(summary.work[&Work::LookupDeclarationRows], 5);
    let command = summary.owners[&Owner::Command];
    let lookup = summary.owners[&Owner::NamespaceEvaluate];
    assert_eq!(command.calls, 1);
    assert_eq!(command.allocated_bytes, Some(18));
    assert_eq!(command.self_allocated_bytes, Some(7));
    assert_eq!(lookup.allocated_bytes, Some(11));
    assert_eq!(command.wall_ns, command.self_wall_ns + lookup.wall_ns);
}
