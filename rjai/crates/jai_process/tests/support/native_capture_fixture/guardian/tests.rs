use super::*;

#[test]
fn startup_settlement_encoding_keeps_the_initiating_typed_cause() {
    for class in [
        FixtureFailureClass::Io,
        FixtureFailureClass::Identity,
        FixtureFailureClass::Protocol,
        FixtureFailureClass::Deadline,
    ] {
        let original = FixtureFailure::new(
            FixturePhase::HelperStartup,
            class,
            "original helper startup failure",
        );
        let mut retained = None;
        let bytes = prepare_startup_settlement(
            "startup-cause-run",
            &HelperAdmission::SpawnPending {
                mode: HelperMode::WaitWithoutReading,
                owner: RunnerChildOwner::NativeChild,
            },
            original.clone(),
            &mut retained,
        )
        .unwrap();
        let (run, admission, decoded) = super::super::decode_runner_settlement(&bytes).unwrap();
        assert_eq!(run, "startup-cause-run");
        assert!(matches!(admission, HelperAdmission::SpawnPending { .. }));
        assert_eq!(decoded, original);

        let returned = prepare_startup_settlement(
            &"R".repeat(65536),
            &HelperAdmission::NotRequested,
            original,
            &mut retained,
        )
        .unwrap_err();
        assert_eq!(returned.phase, FixturePhase::HelperStartup);
        assert_eq!(returned.class, class);
        assert!(
            returned
                .detail
                .starts_with("original helper startup failure; ")
        );
        assert!(
            returned
                .detail
                .contains("fixture field is too long: 65536 bytes")
        );
        assert_eq!(retained.unwrap(), returned);
    }
}

#[test]
fn startup_transport_and_observation_errors_remain_secondary() {
    for secondary_class in [FixtureFailureClass::Transport, FixtureFailureClass::Reap] {
        let mut retained = None;
        prepare_startup_settlement(
            "startup-cause-run",
            &HelperAdmission::NotRequested,
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Io,
                "original descriptor failure",
            ),
            &mut retained,
        )
        .unwrap();
        append_fixture_failure(
            &mut retained,
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                secondary_class,
                "later settlement failure",
            ),
            "guardian",
        );
        let retained = retained.unwrap();
        assert_eq!(retained.phase, FixturePhase::HelperStartup);
        assert_eq!(retained.class, FixtureFailureClass::Io);
        assert!(retained.detail.starts_with("original descriptor failure; "));
        assert!(retained.detail.contains("later settlement failure"));
    }
}

#[test]
fn unenrolled_runner_cause_survives_observation_codec_and_later_cleanup() {
    let mut observed = RunnerObservation::from_parts(
        CaseVerdict::Failed,
        super::super::ObservationOperation::HelperStartup,
        "original runner descriptor failure",
        None,
    );
    observed.diagnostics.startup_failure = Some(FixtureFailure::new(
        FixturePhase::HelperStartup,
        FixtureFailureClass::Io,
        "original runner descriptor failure",
    ));
    let bytes = super::super::encode_observation(&observed).unwrap();
    let decoded = super::super::decode_observation(&bytes).unwrap();
    let mut retained = None;
    retain_runner_startup_cause(&decoded, &mut retained);
    append_fixture_failure(
        &mut retained,
        FixtureFailure::new(
            FixturePhase::Rescue,
            FixtureFailureClass::Reap,
            "later private cleanup failed",
        ),
        "cleanup",
    );
    let retained = retained.unwrap();
    assert_eq!(retained.phase, FixturePhase::HelperStartup);
    assert_eq!(retained.class, FixtureFailureClass::Io);
    assert!(
        retained
            .detail
            .starts_with("original runner descriptor failure; ")
    );
    assert!(retained.detail.contains("later private cleanup failed"));
}

#[test]
fn unix_peer_credentials_bind_the_stream_to_the_expected_process() {
    let (stream, _peer) = UnixStream::pair().unwrap();
    let pid = std::process::id();
    verify_peer_pid(&stream, pid, FixturePhase::RunnerStartup, "runner").unwrap();

    let failure = verify_peer_pid(
        &stream,
        pid.saturating_add(1),
        FixturePhase::RunnerStartup,
        "runner",
    )
    .unwrap_err();
    assert_eq!(failure.class, FixtureFailureClass::Identity);
    assert!(failure.detail.contains("differs from installed PID"));
}
