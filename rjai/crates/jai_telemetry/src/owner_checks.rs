use super::*;

#[test]
fn trace_has_distinct_threads_and_structured_instants() {
    let telemetry = Telemetry::new(TelemetryConfig {
        collect_trace: true,
        ..TelemetryConfig::enabled()
    });
    let handle = telemetry.handle();
    record_on_thread(handle.as_ref(), || {
        let _owner = span(Owner::Command);
        event(Event::HeaderSuspended);
        std::thread::scope(|scope| {
            let handle = current_handle();
            scope.spawn(move || {
                record_on_thread(handle.as_ref(), || event(Event::UnitOutputJoinRefused));
            });
        });
    });
    let mut bytes = Vec::new();
    telemetry.write_trace(&mut bytes).unwrap();
    let document: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let events = document["traceEvents"].as_array().unwrap();
    let instant = |name| events.iter().find(|row| row["name"] == name).unwrap();
    let parent = instant("header_suspended");
    let worker = instant("unit_output_join_refused");
    assert_eq!(parent["ph"], "i");
    assert_ne!(parent["tid"], worker["tid"]);
    assert_eq!(document["otherData"]["dropped_events"], 0);
}

#[test]
fn batched_work_merges_repeated_kinds_and_ignores_disabled_calls() {
    count_batch([(Work::LookupScopeRows, 99)]);
    let telemetry = Telemetry::new(TelemetryConfig::enabled());
    let handle = telemetry.handle();
    record_on_thread(handle.as_ref(), || {
        count_batch([
            (Work::LookupScopeRows, 2),
            (Work::LookupScopeRows, 3),
            (Work::LookupDeclarationRows, 7),
        ]);
    });
    let work = telemetry.snapshot().owners.work;
    assert_eq!(work[&Work::LookupScopeRows], 5);
    assert_eq!(work[&Work::LookupDeclarationRows], 7);
}

#[test]
fn hir_lowering_census_merges_workers_and_separates_template_custody() {
    record_hir_lowering(0, 0, false);
    let telemetry = Telemetry::new(TelemetryConfig::enabled());
    let handle = telemetry.handle();
    record_on_thread(handle.as_ref(), || {
        record_hir_lowering(1, 2, false);
        record_hir_lowering(1, 2, true);
        std::thread::scope(|scope| {
            let handle = current_handle();
            scope.spawn(move || {
                record_on_thread(handle.as_ref(), || {
                    record_hir_lowering(1, 2, false);
                    record_hir_lowering(1, 3, false);
                });
            });
        });
    });
    let summary = telemetry.snapshot().owners;
    assert_eq!(summary.work[&Work::HirLowerings], 4);
    assert_eq!(summary.work[&Work::HirTemplateLowerings], 1);
    assert_eq!(
        serde_json::to_value(summary).unwrap()["hir_lowerings"],
        serde_json::json!([
            {"file": 1, "revision": 2, "template": false, "count": 2},
            {"file": 1, "revision": 2, "template": true, "count": 1},
            {"file": 1, "revision": 3, "template": false, "count": 1}
        ])
    );
}

#[test]
fn first_named_seals_include_live_and_settled_worker_totals_once() {
    let telemetry = Telemetry::new(TelemetryConfig::enabled());
    let handle = telemetry.handle();
    record_on_thread(handle.as_ref(), || {
        let _command = span(Owner::Command);
        let file = MilestoneName::FileSeal {
            path: "/example/unit.jai",
        };
        let phase = MilestoneName::WorkspacePhase {
            workspace: "example",
            phase: "typechecking",
        };
        count(Work::HeaderDemandsIssued, 2);
        std::thread::scope(|scope| {
            let (send, ready) = std::sync::mpsc::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let worker = scope.spawn(|| {
                record_on_thread(handle.as_ref(), move || {
                    let _header = span(Owner::HeaderPass);
                    count(Work::HeaderDemandsIssued, 5);
                    checkpoint_thread();
                    send.send(()).unwrap();
                    wait.recv().unwrap();
                });
            });
            ready.recv().unwrap();
            milestone(file);
            count(Work::HeaderDemandsIssued, 3);
            milestone(file); // The first sample is retained across another seal.
            release.send(()).unwrap();
            worker.join().unwrap();
        });
        milestone(phase);
    });
    let totals = telemetry.snapshot();
    assert_eq!(totals.milestones.len(), 2);
    let before = &totals.milestones[0];
    assert_eq!(before.owners[&Owner::Command].calls, 1);
    assert_eq!(before.owners[&Owner::HeaderPass].calls, 1);
    assert_eq!(before.work[&Work::HeaderDemandsIssued], 7);
    assert_eq!(totals.milestones[1].work[&Work::HeaderDemandsIssued], 10);
    assert_eq!(totals.owners.work[&Work::HeaderDemandsIssued], 10);
    let mut json = Vec::new();
    totals.write_json(&mut json).unwrap();
    let document: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert_eq!(
        document["milestones"][0]["name"],
        serde_json::json!({"kind": "file_seal", "path": "/example/unit.jai"})
    );
    assert_eq!(
        document["milestones"][1]["name"],
        serde_json::json!({"kind": "workspace_phase", "workspace": "example", "phase": "typechecking"})
    );
}

#[test]
fn hot_owner_self_slices_exclude_nested_owners() {
    let telemetry = Telemetry::new(TelemetryConfig {
        collect_trace: true,
        ..TelemetryConfig::enabled()
    });
    let handle = telemetry.handle();
    let pause = || std::thread::sleep(std::time::Duration::from_millis(1));
    record_on_thread(handle.as_ref(), || {
        let _header = span(Owner::HeaderPass);
        pause();
        {
            let _nested = span(Owner::FactReplay);
            pause();
        }
        pause();
    });
    let mut bytes = Vec::new();
    telemetry.write_trace(&mut bytes).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let events = json["traceEvents"].as_array().unwrap();
    let own: Vec<_> = events
        .iter()
        .filter(|row| row["cat"] == "compiler_owner_self")
        .collect();
    let nested = events
        .iter()
        .find(|row| row["name"] == "fact_replay")
        .unwrap();
    let timestamp = |row: &serde_json::Value| row["ts"].as_f64().unwrap();
    let end = |row: &serde_json::Value| timestamp(row) + row["dur"].as_f64().unwrap();
    assert_eq!(own.len(), 2);
    assert!(own.iter().all(|row| row["name"] == "header_pass"));
    // Trace units are floating-point microseconds; the original cuts are integer ns.
    assert!((end(own[0]) - timestamp(nested)).abs() < 0.001);
    assert!((end(nested) - timestamp(own[1])).abs() < 0.001);
    assert_ne!(own[0]["tid"], nested["tid"]);
}
