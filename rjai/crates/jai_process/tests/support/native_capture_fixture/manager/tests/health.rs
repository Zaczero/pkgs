use super::*;

#[test]
fn start_collision_and_unknown_effects_do_not_authorize_stop() {
    let collision = start_evidence_after_error(FixtureFailureClass::Collision);
    let method_error = start_evidence_after_error(FixtureFailureClass::Admission);
    let timeout = start_evidence_after_error(FixtureFailureClass::Deadline);
    assert_eq!(collision, StartEvidence::Collision);
    assert_eq!(method_error, StartEvidence::FailedMayHaveCreated);
    assert_eq!(timeout, StartEvidence::MayHaveBeenSent);
    assert!(!StartEvidence::NotPolled.authorizes_stop());
    assert!(!collision.authorizes_stop());
    assert!(!method_error.authorizes_stop());
    assert!(!timeout.authorizes_stop());
}

#[test]
fn an_unpolled_start_is_no_effect_until_the_request_future_is_polled() {
    let mut evidence = StartEvidence::NotPolled;
    assert!(!evidence.authorizes_stop());
    evidence.note_request_poll();
    assert_eq!(evidence, StartEvidence::MayHaveBeenSent);
    evidence.note_request_poll();
    assert_eq!(evidence, StartEvidence::MayHaveBeenSent);
}

#[test]
fn only_an_accepted_job_authorizes_stop() {
    let accepted = StartEvidence::Accepted {
        job: object_path("42"),
    };
    assert!(accepted.authorizes_stop());
}

#[test]
fn start_transient_unit_body_serializes_exact_method_signature_and_properties() {
    let spec = ServiceSpec {
        identity: super::super::FixtureIdentity {
            run_id: "wire-8123-57".to_owned(),
            case: "preflight".to_owned(),
            unit: "jai-wire-8123-57.service".to_owned(),
            root: "/tmp/jai-wire-8123-57".to_owned(),
            executable: "/opt/jai-test-support/wire-fixture".to_owned(),
            entry: "native::capture::tests::native_capture_fixture_process".to_owned(),
        },
        environment: vec![
            "JAI_NATIVE_CAPTURE_FIXTURE_ROLE=guardian".to_owned(),
            "HOME=/tmp/jai-wire-8123-57/home".to_owned(),
        ],
    };
    let message = zbus::Message::method_call(MANAGER_PATH, "StartTransientUnit")
        .unwrap()
        .interface(MANAGER_INTERFACE)
        .unwrap()
        .build(&start_service_body(&spec).unwrap())
        .expect("serialize actual transient service request body");
    let body = message.body();
    assert_eq!(body.signature().to_string_no_parens(), "ssa(sv)a(sa(sv))");
    let (unit, mode, properties, auxiliary): StartServiceBody<'_> = body
        .deserialize()
        .expect("decode transient service request");
    assert_eq!(unit, "jai-wire-8123-57.service");
    assert_eq!(mode, "fail");
    assert!(auxiliary.is_empty());
    assert_eq!(properties.len(), 14);
    let mut properties: HashMap<_, _> = properties.into_iter().collect();
    assert_eq!(properties.len(), 14);
    for (name, expected) in [
        ("Type", "exec"),
        ("WorkingDirectory", "/tmp/jai-wire-8123-57"),
        ("KillMode", "control-group"),
        ("Restart", "no"),
    ] {
        assert_eq!(
            String::try_from(properties.remove(name).unwrap()).unwrap(),
            expected,
            "{name}"
        );
    }
    for name in ["SendSIGKILL", "AddRef"] {
        assert!(bool::try_from(properties.remove(name).unwrap()).unwrap());
    }
    for (name, expected) in [
        ("TimeoutStartUSec", SERVICE_START_TIMEOUT_USEC),
        ("TimeoutStopUSec", SERVICE_STOP_TIMEOUT_USEC),
        ("RuntimeMaxUSec", SERVICE_RUNTIME_MAX_USEC),
        ("MemoryMax", SERVICE_MEMORY_MAX),
        ("MemorySwapMax", SERVICE_MEMORY_SWAP_MAX),
        ("TasksMax", SERVICE_TASKS_MAX),
    ] {
        assert_eq!(
            u64::try_from(properties.remove(name).unwrap()).unwrap(),
            expected,
            "{name}"
        );
    }
    let exec_start: Vec<(String, Vec<String>, bool)> =
        properties.remove("ExecStart").unwrap().try_into().unwrap();
    assert_eq!(exec_start, [(
        "/opt/jai-test-support/wire-fixture".to_owned(),
        vec![
            "/opt/jai-test-support/wire-fixture".to_owned(),
            "--ignored".to_owned(),
            "--exact".to_owned(),
            "native::capture::tests::native_capture_fixture_process".to_owned(),
            "--nocapture".to_owned(),
            "--test-threads=1".to_owned(),
        ],
        false,
    )]);
    let environment: Vec<String> = properties
        .remove("Environment")
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(environment, [
        "JAI_NATIVE_CAPTURE_FIXTURE_ROLE=guardian",
        "HOME=/tmp/jai-wire-8123-57/home",
    ]);
    assert!(properties.is_empty());
}

#[test]
fn transient_service_retains_its_created_unit_metadata() {
    let mut properties: HashMap<_, _> = service_properties(&fixture_spec())
        .unwrap()
        .into_iter()
        .collect();
    let add_ref = bool::try_from(properties.remove("AddRef").unwrap())
        .expect("decode transient AddRef boolean");
    assert!(add_ref);
}

#[test]
fn a_poisoned_session_cannot_stop_even_an_accepted_job() {
    let accepted = StartEvidence::Accepted {
        job: object_path("42"),
    };
    assert!(can_stop(Health::Usable, &accepted));
    assert!(!can_stop(Health::Poisoned, &accepted));
    assert!(!can_stop(Health::Usable, &StartEvidence::MayHaveBeenSent));
}
