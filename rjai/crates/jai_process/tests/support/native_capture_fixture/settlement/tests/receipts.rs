#[test]
fn complete_exact_receipts_admit_both_registered_members_and_preserve_status() {
    let pair = admit_runner(
        Some(&receipt()),
        "settlement-model",
        &helper().installed_admission(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        ChildSettlement::RunnerConsumed(pair.helper).exit(),
        Some(ObservedExit::Code(37))
    );
    assert_eq!(
        ChildSettlement::RunnerConsumed(pair.descendant.unwrap()).exit(),
        Some(ObservedExit::Signal(9))
    );
}

#[test]
fn wrong_run_helper_and_descendant_have_specific_rejections() {
    let snapshot = receipt();
    assert_eq!(
        admit_runner(Some(&snapshot), "foreign", &helper().installed_admission()).unwrap_err(),
        "runner settlement belongs to a different run"
    );
    let mut info = helper();
    info.identity.process.pid = Pid::from_raw(4199).unwrap();
    info.identity.process.pgid = Pid::from_raw(4199).unwrap();
    assert_eq!(
        admit_runner(
            Some(&snapshot),
            "settlement-model",
            &info.installed_admission(),
        )
        .unwrap_err(),
        "runner settlement helper differs from authenticated admission"
    );
    info = helper();
    info.descendant = Some(ProcessIdentity {
        pid: Pid::from_raw(4198).unwrap(),
        pgid: Pid::from_raw(4101).unwrap(),
    });
    assert_eq!(
        admit_runner(
            Some(&snapshot),
            "settlement-model",
            &info.installed_admission(),
        )
        .unwrap_err(),
        "runner settlement descendant differs from authenticated admission"
    );
}

#[test]
fn pending_after_echild_and_faulted_or_partial_receipts_never_admit() {
    let mut snapshot = receipt();
    let CaptureRecord::Owned { descendant, .. } = &mut snapshot.record else {
        panic!("owned")
    };
    *descendant = DescendantSlot::Registered(ChildSlot::Pending(4102));
    assert_eq!(
        admit_runner(
            Some(&snapshot),
            "settlement-model",
            &helper().installed_admission(),
        )
        .unwrap_err(),
        "runner settlement descendant has no consuming receipt"
    );
    for fault in [
        CustodyFault::PoisonedRetention,
        CustodyFault::DuplicateReceipt,
    ] {
        snapshot = receipt();
        let CaptureRecord::Owned { fault: slot, .. } = &mut snapshot.record else {
            panic!("owned")
        };
        *slot = Some(fault);
        assert_eq!(
            admit_runner(
                Some(&snapshot),
                "settlement-model",
                &helper().installed_admission(),
            )
            .unwrap_err(),
            "runner settlement has a retention fault"
        );
    }
    for end in [
        Teardown::InProgress,
        Teardown::Finished(DrainEnd::WaitError(4)),
        Teardown::Finished(DrainEnd::UnexpectedNoStatus),
    ] {
        snapshot = receipt();
        let CaptureRecord::Owned { teardown, .. } = &mut snapshot.record else {
            panic!("owned")
        };
        *teardown = end;
        assert_eq!(
            admit_runner(
                Some(&snapshot),
                "settlement-model",
                &helper().installed_admission(),
            )
            .unwrap_err(),
            "runner settlement group drainage is incomplete"
        );
    }
    assert_eq!(
        admit_runner(None, "settlement-model", &helper().installed_admission()).unwrap(),
        None
    );
}

#[test]
fn guardian_requires_matching_actual_result_and_notchild_is_not_completion() {
    let exit = GroupExit {
        pid: 4102,
        code: 2,
        status: 15,
    };
    assert_eq!(
        guardian_consumed(4102, exit).unwrap().exit(),
        Some(ObservedExit::Signal(15))
    );
    assert_eq!(
        guardian_consumed(4199, exit).unwrap_err(),
        "guardian consuming result differs from the registered child"
    );
    assert!(!ChildSettlement::Unsettled(Availability::NotWaitable).is_consumed());
    assert!(!ChildSettlement::Failed("NotChild".to_owned()).complete_or_absent());
}

#[test]
fn settlement_codec_retains_each_consumer_and_original_reason() {
    let variants = [
        ChildSettlement::Absent,
        ChildSettlement::Unavailable("admission unavailable".to_owned()),
        ChildSettlement::Unsettled(Availability::Alive),
        ChildSettlement::RunnerConsumed(
            admit_runner(
                Some(&receipt()),
                "settlement-model",
                &helper().installed_admission(),
            )
            .unwrap()
            .unwrap()
            .helper,
        ),
        guardian_consumed(4102, GroupExit {
            pid: 4102,
            code: 1,
            status: 23,
        })
        .unwrap(),
        ChildSettlement::Failed("original custody failure".to_owned()),
    ];
    for expected in variants {
        let mut encoder = Encoder::default();
        encode(&mut encoder, &expected).unwrap();
        let mut decoder = Decoder::new(&encoder.0);
        assert_eq!(decode(&mut decoder).unwrap(), expected);
        decoder.finish().unwrap();
    }
    assert!(!ChildSettlement::Unsettled(Availability::Alive).is_runner_consumed());
}

fn observation() -> super::super::RunnerObservation {
    let snapshot = receipt();
    let helper = helper();
    let installed = helper.installed_admission();
    let pair = admit_runner(Some(&snapshot), "settlement-model", &installed)
        .unwrap()
        .unwrap();
    let mut observation = super::super::RunnerObservation::from_parts(
        super::super::CaseVerdict::Failed,
        super::super::ObservationOperation::Observe,
        "initiating timeout; secondary cleanup",
        Some(super::super::ChildObservation {
            admission: installed,
            helper_settlement: ChildSettlement::RunnerConsumed(pair.helper),
            descendant_settlement: ChildSettlement::RunnerConsumed(pair.descendant.unwrap()),
        }),
    );
    observation.diagnostics.custody = Some(snapshot);
    observation
}

fn terminal() -> super::super::TerminalReport {
    let observed = observation().child.unwrap();
    super::super::TerminalReport {
        phase: super::super::FixturePhase::Terminal,
        failure: None,
        guardian_pid: 4100,
        runner: super::super::WaitResult::Reaped(Some(ObservedExit::Code(0))),
        helper: observed.helper_settlement,
        descendant: observed.descendant_settlement,
        all_children: super::super::ChildSetResult::Echild,
        cgroup_pids: vec![4100],
        cgroup_error: None,
    }
}

#[test]
fn receiver_matches_exact_claims_and_rejects_changed_status_owner_or_missing_proof() {
    let mut observed = observation();
    let terminal = terminal();
    validate_observation(&observed, "settlement-model", &admission()).unwrap();
    validate_terminal(&observed, &terminal, "settlement-model", &admission()).unwrap();
    observed.child.as_mut().unwrap().helper_settlement =
        ChildSettlement::RunnerConsumed(ConsumedWait::DirectChild {
            pid: 4101,
            status: ExitStatus::from_raw(38 << 8),
        });
    assert_eq!(
        validate_observation(&observed, "settlement-model", &admission()).unwrap_err(),
        "runner helper receipt differs from its reported settlement"
    );
    observed = observation();
    observed.diagnostics.custody = None;
    assert_eq!(
        validate_observation(&observed, "settlement-model", &admission()).unwrap_err(),
        "NativeChild observation has no matching custody receipt"
    );
    observed = observation();
    observed.child.as_mut().unwrap().helper_settlement = guardian_consumed(4101, GroupExit {
        pid: 4101,
        code: 1,
        status: 37,
    })
    .unwrap();
    observed.child.as_mut().unwrap().descendant_settlement =
        ChildSettlement::Unsettled(Availability::Alive);
    assert_eq!(
        validate_observation(&observed, "settlement-model", &admission()).unwrap_err(),
        "runner helper receipt differs from its reported settlement"
    );
    let mut wrong_terminal = terminal.clone();
    wrong_terminal.descendant = ChildSettlement::GuardianConsumed(GroupExit {
        pid: 4198,
        code: 2,
        status: 9,
    });
    assert_eq!(
        validate_terminal(
            &observation(),
            &wrong_terminal,
            "settlement-model",
            &admission()
        )
        .unwrap_err(),
        "terminal child settlement differs from registered consuming authority"
    );
    observed = observation();
    observed.child.as_mut().unwrap().descendant_settlement = ChildSettlement::Absent;
    assert_eq!(
        validate_observation(&observed, "settlement-model", &admission()).unwrap_err(),
        "installed descendant cannot be reported absent"
    );
}

#[test]
fn receipt_projection_preserves_consumed_member_beside_retention_fault() {
    let snapshot = ReceiptSnapshot {
        run_id: Arc::from("settlement-model"),
        record: CaptureRecord::Owned {
            helper: ChildSlot::Consumed(ConsumedWait::DirectChild {
                pid: 4101,
                status: ExitStatus::from_raw(37 << 8),
            }),
            descendant: DescendantSlot::Registered(ChildSlot::Pending(4102)),
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: Some(CustodyFault::PoisonedRetention),
        },
    };

    let projected = project_capture_receipt(
        &snapshot,
        "settlement-model",
        &helper().installed_admission(),
    )
    .unwrap();
    assert_eq!(
        projected.helper,
        ReceiptMemberProjection::Consumed(ConsumedWait::DirectChild {
            pid: 4101,
            status: ExitStatus::from_raw(37 << 8),
        })
    );
    assert_eq!(projected.descendant, ReceiptMemberProjection::Pending(4102));
}

#[test]
fn observation_fault_stays_failed_after_independent_settlement_and_codec_roundtrip() {
    let mut observed = observation();
    observed.diagnostics.custody = Some(ReceiptSnapshot {
        run_id: Arc::from("settlement-model"),
        record: CaptureRecord::Owned {
            helper: ChildSlot::Pending(4101),
            descendant: DescendantSlot::Registered(ChildSlot::Pending(4102)),
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: Some(CustodyFault::PoisonedRetention),
        },
    });
    let child = observed.child.as_mut().unwrap();
    child.helper_settlement = ChildSettlement::Unsettled(Availability::Alive);
    child.descendant_settlement = ChildSettlement::Unsettled(Availability::Alive);
    let mut rescued = terminal();
    rescued.helper = guardian_consumed(4101, GroupExit {
        pid: 4101,
        code: 2,
        status: 9,
    })
    .unwrap();
    rescued.descendant = guardian_consumed(4102, GroupExit {
        pid: 4102,
        code: 2,
        status: 9,
    })
    .unwrap();
    rescued.failure = Some(super::super::FixtureFailure::new(
        super::super::FixturePhase::Rescue,
        super::super::FixtureFailureClass::Reap,
        "runner receipt retained partial children with PoisonedRetention",
    ));
    let decoded =
        super::super::decode_observation(&super::super::encode_observation(&observed).unwrap())
            .unwrap();
    assert!(!decoded.passed());
    assert_eq!(decoded.detail, "initiating timeout; secondary cleanup");
    validate_terminal(&decoded, &rescued, "settlement-model", &admission()).unwrap();
    assert!(!decoded.passed());
}

#[test]
fn failed_startup_lag_has_one_projection_and_preserves_the_helper_wait() {
    for descendant in [
        DescendantAdmission::Installing,
        DescendantAdmission::Installed(ProcessIdentity {
            pid: Pid::from_raw(4102).unwrap(),
            pgid: Pid::from_raw(4101).unwrap(),
        }),
    ] {
        for slot in [DescendantSlot::NotPermitted, DescendantSlot::Installing] {
            let mut installed = helper().installed_admission();
            installed.descendant = descendant;
            let failure = super::super::FixtureFailure::new(
                super::super::FixturePhase::HelperStartup,
                super::super::FixtureFailureClass::Io,
                "original startup failure",
            );
            installed.startup_failure = Some(failure.clone());
            let wait = ConsumedWait::DirectChild {
                pid: 4101,
                status: ExitStatus::from_raw(37 << 8),
            };
            let snapshot = ReceiptSnapshot {
                run_id: Arc::from("settlement-model"),
                record: CaptureRecord::Owned {
                    helper: ChildSlot::Consumed(wait),
                    descendant: slot,
                    teardown: Teardown::Finished(DrainEnd::Echild),
                    fault: Some(CustodyFault::MissingEnrollment),
                },
            };
            let projection =
                project_capture_receipt(&snapshot, "settlement-model", &installed).unwrap();
            assert_eq!(projection.helper, ReceiptMemberProjection::Consumed(wait));
            assert_eq!(projection.descendant, ReceiptMemberProjection::Installing);
            assert_eq!(
                runner_receipt(Some(&snapshot), "settlement-model", &installed).unwrap(),
                Some(snapshot.record)
            );
            let mut observed = super::super::RunnerObservation::from_parts(
                super::super::CaseVerdict::Failed,
                super::super::ObservationOperation::HelperStartup,
                "original startup failure; later cleanup failure",
                Some(super::super::ChildObservation {
                    admission: installed.clone(),
                    helper_settlement: ChildSettlement::RunnerConsumed(wait),
                    descendant_settlement: ChildSettlement::Unavailable(
                        "descendant installation outcome is unknown".into(),
                    ),
                }),
            );
            observed.diagnostics.custody = Some(snapshot.clone());
            let admission = HelperAdmission::Installed(installed.clone());
            super::super::diagnostics::validate_identity(
                &observed.diagnostics,
                "settlement-model",
                &admission,
            )
            .unwrap();
            validate_observation(&observed, "settlement-model", &admission).unwrap();
            let mut terminal = terminal();
            terminal.failure = Some(failure);
            terminal.helper = ChildSettlement::RunnerConsumed(wait);
            terminal.descendant = ChildSettlement::Unavailable("unregistered descendant".into());
            validate_terminal(&observed, &terminal, "settlement-model", &admission).unwrap();
            assert!(admit_runner(Some(&snapshot), "settlement-model", &installed).is_err());

            let mut without_failure = installed.clone();
            without_failure.startup_failure = None;
            if descendant == DescendantAdmission::Installing && slot == DescendantSlot::Installing {
                assert_eq!(
                    project_capture_receipt(&snapshot, "settlement-model", &without_failure)
                        .unwrap()
                        .descendant,
                    ReceiptMemberProjection::Installing
                );
            } else {
                assert_eq!(
                    project_capture_receipt(&snapshot, "settlement-model", &without_failure)
                        .unwrap_err(),
                    "runner settlement descendant differs from authenticated admission"
                );
            }
            let mut wrong_registered = snapshot;
            if let CaptureRecord::Owned { descendant, .. } = &mut wrong_registered.record {
                *descendant = DescendantSlot::Registered(ChildSlot::Consumed(
                    ConsumedWait::GroupExit(GroupExit {
                        pid: 4199,
                        code: 1,
                        status: 41,
                    }),
                ));
            }
            assert_eq!(
                project_capture_receipt(&wrong_registered, "settlement-model", &installed)
                    .unwrap_err(),
                "runner settlement descendant differs from authenticated admission"
            );
        }
    }
}
