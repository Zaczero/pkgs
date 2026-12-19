use super::*;

#[test]
fn partitioned_snapshot_decodes_all_fields() {
    let spec = fixture_spec();
    let unit_map = unit_property_map();
    let service_map = service_property_map(&spec, true);
    assert_eq!(unit_map.len(), 4);
    assert!(!unit_map.contains_key("ControlGroup"));
    assert!(!unit_map.contains_key("Result"));
    assert_eq!(service_map.len(), 18);
    let unit = UnitProperties::decode(unit_map, FixturePhase::Terminal).unwrap();
    let service = ServiceProperties::decode(service_map, FixturePhase::Terminal).unwrap();
    assert_eq!(service.exec_start, vec![(
        spec.identity.executable.clone(),
        vec![
            spec.identity.executable.clone(),
            "--ignored".to_owned(),
            "--exact".to_owned(),
            spec.identity.entry.clone(),
            "--nocapture".to_owned(),
            "--test-threads=1".to_owned(),
        ],
        false,
        11,
        12,
        13,
        14,
        15,
        -16,
        -17,
    )]);
    let snapshot = assemble_snapshot_fixture(&spec, unit, service);

    assert_eq!(snapshot.unit, spec.identity.unit);
    assert_eq!(
        snapshot.unit_path.as_str(),
        "/org/freedesktop/systemd1/unit/jai_2dnative_2dcapture_2d7001_2d42_2eservice"
    );
    assert_eq!(snapshot.manager_owner, ":1.42");
    assert_eq!(snapshot.invocation_id, (0x10_u8..=0x1F).collect::<Vec<_>>());
    assert_eq!(
        snapshot.control_group,
        "/user.slice/user-1000.slice/user@1000.service/app.slice/service-7001.service"
    );
    assert_eq!(snapshot.load_state, "loaded");
    assert_eq!(snapshot.active_state, "active");
    assert_eq!(snapshot.sub_state, "running");
    assert_eq!(snapshot.result, "service-result");
    assert_eq!(snapshot.main_pid, 107);
    assert_eq!(snapshot.service_type, "exec");
    assert_eq!(snapshot.exec_start, vec![ExecStart {
        path: spec.identity.executable.clone(),
        argv: vec![
            spec.identity.executable.clone(),
            "--ignored".to_owned(),
            "--exact".to_owned(),
            spec.identity.entry.clone(),
            "--nocapture".to_owned(),
            "--test-threads=1".to_owned(),
        ],
        ignore_failure: false,
    }]);
    assert_eq!(snapshot.working_directory, spec.identity.root);
    assert_eq!(snapshot.environment, spec.environment);
    assert_eq!(snapshot.kill_mode, "control-group");
    assert!(snapshot.send_sigkill);
    assert_eq!(snapshot.restart, "no");
    assert_eq!(snapshot.timeout_start_usec, 101);
    assert_eq!(snapshot.timeout_stop_usec, 102);
    assert_eq!(snapshot.runtime_max_usec, 103);
    assert_eq!(snapshot.memory_max, 104);
    assert_eq!(snapshot.memory_swap_max, 105);
    assert_eq!(snapshot.tasks_max, 106);
    assert_eq!(snapshot.exec_main_code, -108);
    assert_eq!(snapshot.exec_main_status, -109);
}

#[test]
fn conflicting_unit_decoys_are_ignored_and_never_rescue_service_omissions() {
    let spec = fixture_spec();
    let phase = FixturePhase::Admission;
    let snapshot = decode_snapshot_fixture(
        &spec,
        unit_property_map_with_service_decoys(),
        service_property_map(&spec, true),
        phase,
    )
    .unwrap();
    assert_eq!(
        snapshot.control_group,
        "/user.slice/user-1000.slice/user@1000.service/app.slice/service-7001.service"
    );
    assert_eq!(snapshot.result, "service-result");

    for (name, signature) in [("ControlGroup", "s"), ("Result", "s")] {
        let mut service = service_property_map(&spec, true);
        service.remove(name);
        let failure = decode_snapshot_fixture(
            &spec,
            unit_property_map_with_service_decoys(),
            service,
            phase,
        )
        .unwrap_err();
        assert_missing_property(failure, SERVICE_INTERFACE, name, signature, phase);
    }
}

#[test]
fn all_required_properties_report_their_interface_when_missing() {
    let spec = fixture_spec();
    let phase = FixturePhase::Rescue;
    for (name, signature) in UNIT_PROPERTY_SHAPES {
        let mut unit = unit_property_map();
        unit.remove(name);
        let failure =
            decode_snapshot_fixture(&spec, unit, service_property_map(&spec, false), phase)
                .unwrap_err();
        assert_missing_property(failure, UNIT_INTERFACE, name, signature, phase);
    }
    for (name, signature) in SERVICE_PROPERTY_SHAPES {
        let failure = decode_snapshot_fixture(
            &spec,
            unit_property_map_with_service_decoys(),
            {
                let mut service = service_property_map(&spec, false);
                service.remove(name);
                service
            },
            phase,
        )
        .unwrap_err();
        assert_missing_property(failure, SERVICE_INTERFACE, name, signature, phase);
    }
}

#[test]
fn all_required_properties_reject_wrong_wire_types_at_their_interface() {
    let spec = fixture_spec();
    let phase = FixturePhase::Terminal;
    for (name, signature) in UNIT_PROPERTY_SHAPES {
        let mut unit = unit_property_map();
        replace_with_wrong_type(&mut unit, name, signature);
        let failure =
            decode_snapshot_fixture(&spec, unit, service_property_map(&spec, false), phase)
                .unwrap_err();
        assert_wrong_type(failure, UNIT_INTERFACE, name, signature, phase);
    }
    for (name, signature) in SERVICE_PROPERTY_SHAPES {
        let mut service = service_property_map(&spec, false);
        replace_with_wrong_type(&mut service, name, signature);
        let failure = decode_snapshot_fixture(
            &spec,
            unit_property_map_with_service_decoys(),
            service,
            phase,
        )
        .unwrap_err();
        assert_wrong_type(failure, SERVICE_INTERFACE, name, signature, phase);
    }
}

#[test]
fn exec_start_setter_shape_is_not_accepted_as_the_service_getter_shape() {
    let spec = fixture_spec();
    let mut service = service_property_map(&spec, false);
    service.remove("ExecStart");
    let executable = spec.identity.executable.clone();
    add_exec_start_setter_property(
        &mut service,
        executable.clone(),
        vec![executable, "--ignored".to_owned()],
        false,
    );
    let phase = FixturePhase::Admission;
    let failure = decode_snapshot_fixture(
        &spec,
        unit_property_map_with_service_decoys(),
        service,
        phase,
    )
    .unwrap_err();
    assert_wrong_type(
        failure,
        SERVICE_INTERFACE,
        "ExecStart",
        "a(sasbttttuii)",
        phase,
    );
}

#[test]
fn service_environment_must_match_the_requested_set_exactly() {
    let requested = vec![
        "ROLE=guardian".to_owned(),
        "HOME=/tmp/fixture/home".to_owned(),
    ];
    let reordered = vec![
        "HOME=/tmp/fixture/home".to_owned(),
        "ROLE=guardian".to_owned(),
    ];
    assert!(service_environment_matches(&requested, &reordered).unwrap());

    let mut extra = requested.clone();
    extra.push("LD_PRELOAD=/tmp/unrequested.so".to_owned());
    assert!(!service_environment_matches(&extra, &requested).unwrap());

    let duplicate = vec!["ROLE=guardian".to_owned(), "ROLE=runner".to_owned()];
    assert_eq!(
        service_environment_matches(&duplicate, &requested)
            .unwrap_err()
            .class,
        FixtureFailureClass::Protocol
    );
}

#[test]
fn service_definition_verification_rejects_extra_environment_and_changed_exec() {
    let spec = fixture_spec();
    let snapshot = service_snapshot(&spec);
    verify_service_spec(&snapshot, &spec).unwrap();

    let mut extra_environment = snapshot.clone();
    extra_environment
        .environment
        .push("LD_PRELOAD=/tmp/unrequested.so".to_owned());
    assert_eq!(
        verify_service_spec(&extra_environment, &spec)
            .unwrap_err()
            .class,
        FixtureFailureClass::Admission
    );

    let mut changed_exec = snapshot;
    changed_exec.exec_start[0].argv[0] = "/tmp/other-program".to_owned();
    assert_eq!(
        verify_service_spec(&changed_exec, &spec).unwrap_err().class,
        FixtureFailureClass::Admission
    );
}

#[test]
fn service_generation_identity_rejects_owner_or_invocation_changes() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);
    verify_owned_snapshot(&active, &active, &spec, SnapshotUse::Terminal).unwrap();

    let mut changed = active.clone();
    changed.unit.push_str("-other");
    assert_eq!(
        verify_owned_snapshot(&changed, &active, &spec, SnapshotUse::Terminal)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );

    let mut changed = active.clone();
    changed.unit_path = OwnedObjectPath::try_from("/org/freedesktop/systemd1/unit/other").unwrap();
    assert_eq!(
        verify_owned_snapshot(&changed, &active, &spec, SnapshotUse::Terminal)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );

    let mut changed = active.clone();
    changed.manager_owner = ":1.43".to_owned();
    assert_eq!(
        verify_owned_snapshot(&changed, &active, &spec, SnapshotUse::Terminal)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );

    let mut changed = active.clone();
    changed.invocation_id[0] ^= 1;
    assert_eq!(
        verify_owned_snapshot(&changed, &active, &spec, SnapshotUse::Terminal)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );

    let mut changed = active.clone();
    changed.control_group.push_str("-replaced");
    assert_eq!(
        verify_owned_snapshot(&changed, &active, &spec, SnapshotUse::Terminal)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );
}

#[test]
fn owned_snapshot_rejection_names_each_identity_facet_and_both_snapshots() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);
    type IdentityCase = (ServiceIdentityFacet, fn(&mut ServiceSnapshot), &'static str);
    let cases: [IdentityCase; 4] = [
        (
            ServiceIdentityFacet::Unit,
            |snapshot| snapshot.unit = "different-unit.service".to_owned(),
            "Unit: expected=\"jai-native-capture-7001-42.service\", observed=\"different-unit.service\"",
        ),
        (
            ServiceIdentityFacet::UnitPath,
            |snapshot| {
                snapshot.unit_path =
                    OwnedObjectPath::try_from("/org/freedesktop/systemd1/unit/other").unwrap()
            },
            "UnitPath: expected=",
        ),
        (
            ServiceIdentityFacet::ManagerOwner,
            |snapshot| snapshot.manager_owner = ":1.88".to_owned(),
            "ManagerOwner: expected=\":1.42\", observed=\":1.88\"",
        ),
        (
            ServiceIdentityFacet::InvocationId,
            |snapshot| snapshot.invocation_id[0] = 165,
            "InvocationID: expected=[16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31], observed=[165, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31]",
        ),
    ];
    for (facet, mutate, expected_difference) in cases {
        for released in [false, true] {
            let mut observed = active.clone();
            mutate(&mut observed);
            if released {
                observed.active_state = "inactive".to_owned();
                observed.control_group.clear();
            }
            assert_eq!(observed.identity_differences(&active), [facet]);
            let failure = verify_owned_snapshot(&observed, &active, &spec, SnapshotUse::Terminal)
                .unwrap_err();
            assert_eq!(failure.phase, FixturePhase::Terminal);
            assert_eq!(failure.class, FixtureFailureClass::AuthorityLost);
            assert!(
                failure
                    .detail
                    .starts_with("service invocation or manager authority changed; "),
                "{failure:?}"
            );
            assert!(failure.detail.contains(expected_difference), "{failure:?}");
            assert!(
                failure.detail.contains(&format!(
                    "; admitted snapshot={active:?}; observed snapshot={observed:?}"
                )),
                "both exact compared snapshots must survive rejection: {failure:?}"
            );
            if facet == ServiceIdentityFacet::UnitPath {
                assert!(
                    failure
                        .detail
                        .contains("/org/freedesktop/systemd1/unit/other"),
                    "{failure:?}"
                );
            }
            if released {
                assert!(
                    failure.detail.contains("; ControlGroup: expected="),
                    "{failure:?}"
                );
                assert!(failure.detail.contains("observed=\"\""), "{failure:?}");
            }
            let stop_failure = owned_stop_action(&observed, &active, &spec).unwrap_err();
            assert_eq!(stop_failure.phase, FixturePhase::Rescue);
            assert_eq!(stop_failure.class, FixtureFailureClass::AuthorityLost);
            assert!(
                stop_failure.detail.contains(expected_difference),
                "terminal no-op must not bypass identity: {stop_failure:?}"
            );
        }
    }
}

#[test]
fn owned_snapshot_rejection_retains_all_simultaneous_differences() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);
    let mut observed = active.clone();
    observed.unit = "other-unit.service".to_owned();
    observed.unit_path = OwnedObjectPath::try_from("/other/unit").unwrap();
    observed.manager_owner = ":1.99".to_owned();
    observed.invocation_id[0] = 201;
    observed.control_group = "/user.slice/other.service".to_owned();
    assert_eq!(observed.identity_differences(&active), [
        ServiceIdentityFacet::Unit,
        ServiceIdentityFacet::UnitPath,
        ServiceIdentityFacet::ManagerOwner,
        ServiceIdentityFacet::InvocationId,
    ]);
    let failure =
        verify_owned_snapshot(&observed, &active, &spec, SnapshotUse::Terminal).unwrap_err();
    for facet in [
        "Unit",
        "UnitPath",
        "ManagerOwner",
        "InvocationID",
        "ControlGroup",
    ] {
        assert!(
            failure.detail.contains(&format!("; {facet}: expected=")),
            "{facet} must not disappear behind the first difference: {failure:?}"
        );
    }
    assert!(
        failure.detail.ends_with(&format!(
            "; admitted snapshot={active:?}; observed snapshot={observed:?}"
        )),
        "{failure:?}"
    );
}

#[test]
fn owned_snapshot_rejection_captures_the_exact_compared_snapshots() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);
    let mut observed = active.clone();
    observed.control_group = "/user.slice/replacement.service".to_owned();
    observed.main_pid = 808;
    let failure =
        verify_owned_snapshot(&observed, &active, &spec, SnapshotUse::Terminal).unwrap_err();
    assert!(
        failure.detail.ends_with(&format!(
            "; admitted snapshot={active:?}; observed snapshot={observed:?}"
        )),
        "exact compared snapshots are missing or replaced: {failure:?}"
    );
}

#[test]
fn terminal_resource_release_is_valid_only_after_identity_and_definition() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);
    for state in ["inactive", "failed"] {
        for cgroup in ["", active.control_group.as_str()] {
            let mut terminal = active.clone();
            terminal.active_state = state.to_owned();
            terminal.main_pid = 0;
            terminal.control_group = cgroup.to_owned();
            verify_owned_snapshot(&terminal, &active, &spec, SnapshotUse::Terminal)
                .unwrap_or_else(|failure| panic!("{state} {cgroup:?}: {failure:?}"));
            assert_eq!(
                owned_stop_action(&terminal, &active, &spec).unwrap(),
                OwnedStopAction::AlreadyTerminal
            );
        }
    }
    verify_owned_snapshot(&active, &active, &spec, SnapshotUse::Admission).unwrap();
    assert_eq!(
        owned_stop_action(&active, &active, &spec).unwrap(),
        OwnedStopAction::StopActive
    );
    let mut invalid_definition = active.clone();
    invalid_definition.active_state = "inactive".to_owned();
    invalid_definition.control_group.clear();
    invalid_definition
        .environment
        .push("LD_PRELOAD=/tmp/unrequested.so".to_owned());
    let failure = verify_owned_snapshot(&invalid_definition, &active, &spec, SnapshotUse::Terminal)
        .unwrap_err();
    assert_eq!(failure.phase, FixturePhase::Terminal);
    assert_eq!(failure.class, FixtureFailureClass::AuthorityLost);
    assert!(
            failure.detail.starts_with(
                "service definition changed after admission; Terminal Admission: transient service definition differs from request:"
            ),
            "{failure:?}"
        );
    assert!(
        failure.detail.contains("LD_PRELOAD=/tmp/unrequested.so"),
        "{failure:?}"
    );
    assert!(
        failure.detail.ends_with(&format!(
            "; admitted snapshot={active:?}; observed snapshot={invalid_definition:?}"
        )),
        "{failure:?}"
    );
    assert_eq!(
        owned_stop_action(&invalid_definition, &active, &spec)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );
}

#[test]
fn cgroup_resource_rejects_empty_live_paths_and_nonempty_terminal_substitutions() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);
    for state in ["active", "activating", "deactivating", "reloading"] {
        let mut observed = active.clone();
        observed.active_state = state.to_owned();
        observed.control_group.clear();
        for usage in [
            SnapshotUse::Admission,
            SnapshotUse::Stop,
            SnapshotUse::Terminal,
        ] {
            let failure = verify_owned_snapshot(&observed, &active, &spec, usage).expect_err(
                &format!("{state} {usage:?} must reject an empty ControlGroup"),
            );
            assert_eq!(failure.phase, usage.phase());
            assert_eq!(failure.class, FixtureFailureClass::AuthorityLost);
            assert!(
                failure
                    .detail
                    .starts_with("service invocation or manager authority changed; ControlGroup:"),
                "{failure:?}"
            );
            assert!(failure.detail.contains("observed=\"\""), "{failure:?}");
            assert!(
                failure.detail.contains(&format!("active_state={state:?}")),
                "{failure:?}"
            );
        }
        let failure = owned_stop_action(&observed, &active, &spec).unwrap_err();
        assert!(failure.detail.contains("ControlGroup:"), "{failure:?}");
    }
    for state in ["inactive", "failed"] {
        let mut observed = active.clone();
        observed.active_state = state.to_owned();
        observed.control_group = "/user.slice/substituted.service".to_owned();
        for usage in [SnapshotUse::Stop, SnapshotUse::Terminal] {
            let failure = verify_owned_snapshot(&observed, &active, &spec, usage).unwrap_err();
            assert_eq!(failure.class, FixtureFailureClass::AuthorityLost);
            assert!(failure.detail.contains("ControlGroup:"), "{failure:?}");
            assert!(
                failure
                    .detail
                    .contains("observed=\"/user.slice/substituted.service\""),
                "{failure:?}"
            );
        }
        let stop_failure = owned_stop_action(&observed, &active, &spec).unwrap_err();
        assert_eq!(stop_failure.phase, FixturePhase::Rescue);
        assert_eq!(stop_failure.class, FixtureFailureClass::AuthorityLost);
        assert!(
            stop_failure
                .detail
                .contains("observed=\"/user.slice/substituted.service\""),
            "{stop_failure:?}"
        );
        observed.control_group.clear();
        let admission_failure =
            verify_owned_snapshot(&observed, &active, &spec, SnapshotUse::Admission).unwrap_err();
        assert!(
            admission_failure.detail.contains("ControlGroup:"),
            "{admission_failure:?}"
        );
    }
    let mut invalid_admitted = active.clone();
    invalid_admitted.control_group.clear();
    let failure = verify_owned_snapshot(
        &invalid_admitted,
        &invalid_admitted,
        &spec,
        SnapshotUse::Terminal,
    )
    .unwrap_err();
    assert!(
        failure
            .detail
            .contains("expected nonempty admitted path=\"\""),
        "{failure:?}"
    );
}

#[test]
fn released_terminal_evidence_cannot_restore_poisoned_stop_authority() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);
    let accepted = StartEvidence::Accepted {
        job: object_path("88"),
    };
    let poisoned = next_health(
        Health::Usable,
        false,
        false,
        Some(FixtureFailureClass::AuthorityLost),
    );
    assert_eq!(poisoned, Health::Poisoned);
    let mut terminal = active.clone();
    terminal.active_state = "inactive".to_owned();
    terminal.control_group.clear();
    assert_eq!(
        owned_stop_action(&terminal, &active, &spec).unwrap(),
        OwnedStopAction::AlreadyTerminal
    );
    assert!(!can_stop(poisoned, &accepted));
    assert!(!can_stop(
        Health::Usable,
        &StartEvidence::FailedMayHaveCreated
    ));
}

#[test]
fn terminal_snapshot_still_requires_the_admitted_service_definition() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);
    let mut terminal = active.clone();
    terminal.active_state = "inactive".to_owned();
    terminal
        .environment
        .push("LD_PRELOAD=/tmp/other.so".to_owned());
    assert_eq!(
        verify_owned_snapshot(&terminal, &active, &spec, SnapshotUse::Terminal)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );
}

#[test]
fn admission_snapshot_rejects_a_stopped_or_restarted_service() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);

    let mut stopped = active.clone();
    stopped.active_state = "inactive".to_owned();
    assert_eq!(
        verify_admission_snapshot(&stopped, &active, &spec)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );

    let mut restarted = active.clone();
    restarted.main_pid += 1;
    assert_eq!(
        verify_admission_snapshot(&restarted, &active, &spec)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );
}

#[test]
fn zero_main_pid_is_rejected_at_initial_and_pre_admission_checks() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);
    let mut zero_pid = active.clone();
    zero_pid.main_pid = 0;

    for failure in [
        verify_service_spec(&zero_pid, &spec).unwrap_err(),
        verify_admission_snapshot(&zero_pid, &active, &spec).unwrap_err(),
    ] {
        assert_eq!(failure.phase, FixturePhase::Admission);
        assert_eq!(failure.class, FixtureFailureClass::Identity);
        assert_eq!(failure.detail, "admitted service has no MainPID");
    }
}

#[test]
fn inactive_and_failed_terminal_services_may_have_zero_main_pid() {
    let spec = fixture_spec();
    let active = service_snapshot(&spec);

    for state in ["inactive", "failed"] {
        let mut terminal = active.clone();
        terminal.active_state = state.to_owned();
        terminal.main_pid = 0;
        verify_owned_snapshot(&terminal, &active, &spec, SnapshotUse::Terminal).unwrap_or_else(
            |failure| {
                panic!("terminal {state} snapshot with MainPID 0 was rejected: {failure:?}");
            },
        );
    }
}
