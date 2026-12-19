use super::*;

pub(super) fn job(path: OwnedObjectPath, unit: &str, result: &str) -> JobRemoved {
    JobRemoved {
        path,
        unit: unit.to_owned(),
        result: result.to_owned(),
    }
}

pub(super) fn object_path(suffix: &str) -> OwnedObjectPath {
    OwnedObjectPath::try_from(format!("/org/freedesktop/systemd1/job/{suffix}")).unwrap()
}

pub(super) fn fixture_spec() -> ServiceSpec {
    ServiceSpec {
        identity: super::super::FixtureIdentity {
            run_id: "run-7001-42".to_owned(),
            case: "preflight".to_owned(),
            unit: "jai-native-capture-7001-42.service".to_owned(),
            root: "/tmp/native-capture-7001-42".to_owned(),
            executable: "/tmp/native-capture-test".to_owned(),
            entry: "native_capture_fixture_process".to_owned(),
        },
        environment: vec![
            "JAI_NATIVE_CAPTURE_FIXTURE_ROLE=guardian".to_owned(),
            "HOME=/tmp/native-capture-7001-42/home".to_owned(),
        ],
    }
}

pub(super) fn add_test_property<T>(
    properties: &mut HashMap<String, OwnedValue>,
    name: &str,
    value: T,
) where
    T: Into<Value<'static>> + zbus::zvariant::DynamicType,
{
    insert_property(properties, name, value).expect("encode chosen manager property");
}

pub(super) fn add_exec_start_getter_property(
    properties: &mut HashMap<String, OwnedValue>,
    path: String,
    argv: Vec<String>,
    ignore_failure: bool,
    start_timestamp: u64,
    exit_timestamp: u64,
    handoff_timestamp: u64,
    start_timestamp_monotonic: u64,
    pid: u32,
    code: i32,
    status: i32,
) {
    let structure = zbus::zvariant::StructureBuilder::new()
        .add_field(path)
        .add_field(argv)
        .add_field(ignore_failure)
        .add_field(start_timestamp)
        .add_field(exit_timestamp)
        .add_field(handoff_timestamp)
        .add_field(start_timestamp_monotonic)
        .add_field(pid)
        .add_field(code)
        .add_field(status)
        .build()
        .expect("build chosen ExecStart getter structure");
    let signature = structure.signature().clone();
    let mut array = zbus::zvariant::Array::new(&signature);
    array
        .append(Value::from(structure))
        .expect("append chosen ExecStart getter structure");
    let value = OwnedValue::try_from(array).expect("own chosen ExecStart getter array");
    assert_eq!(value.value_signature().to_string(), "a(sasbttttuii)");
    let array = zbus::zvariant::Array::try_from(value.clone())
        .expect("inspect chosen ExecStart getter array");
    assert_eq!(array.len(), 1);
    let structure = array
        .get::<zbus::zvariant::Structure>(0)
        .expect("read chosen ExecStart getter structure")
        .expect("one chosen ExecStart getter structure");
    assert_eq!(
        structure
            .fields()
            .iter()
            .map(|field| field.value_signature().to_string())
            .collect::<Vec<_>>(),
        ["s", "as", "b", "t", "t", "t", "t", "u", "i", "i"]
    );
    let decoded: ExecStartProperty = value
        .try_clone()
        .expect("clone chosen ExecStart getter array")
        .try_into()
        .expect("decode chosen ExecStart getter tuple");
    assert_eq!(decoded.len(), 1);
    properties.insert("ExecStart".to_owned(), value);
}

pub(super) fn add_exec_start_setter_property(
    properties: &mut HashMap<String, OwnedValue>,
    path: String,
    argv: Vec<String>,
    ignore_failure: bool,
) {
    let structure = zbus::zvariant::StructureBuilder::new()
        .add_field(path)
        .add_field(argv)
        .add_field(ignore_failure)
        .build()
        .expect("build chosen ExecStart setter structure");
    let signature = structure.signature().clone();
    let mut array = zbus::zvariant::Array::new(&signature);
    array
        .append(Value::from(structure))
        .expect("append chosen ExecStart setter structure");
    let value = OwnedValue::try_from(array).expect("own chosen ExecStart setter array");
    assert_eq!(value.value_signature().to_string(), "a(sasb)");
    properties.insert("ExecStart".to_owned(), value);
}

pub(super) fn decoded_snapshot_fixture(
    spec: &ServiceSpec,
    phase: FixturePhase,
) -> Result<ServiceSnapshot, FixtureFailure> {
    let unit = UnitProperties::decode(unit_property_map(), phase)?;
    let service = ServiceProperties::decode(service_property_map(spec, false), phase)?;
    Ok(assemble_snapshot_fixture(spec, unit, service))
}

pub(super) fn unit_property_map() -> HashMap<String, OwnedValue> {
    let mut properties = HashMap::new();
    add_test_property(
        &mut properties,
        "InvocationID",
        (0x10_u8..=0x1F).collect::<Vec<_>>(),
    );
    add_test_property(&mut properties, "LoadState", "loaded".to_owned());
    add_test_property(&mut properties, "ActiveState", "active".to_owned());
    add_test_property(&mut properties, "SubState", "running".to_owned());
    properties
}

pub(super) fn unit_property_map_with_service_decoys() -> HashMap<String, OwnedValue> {
    let mut properties = unit_property_map();
    add_test_property(
        &mut properties,
        "ControlGroup",
        "/unit/decoy.service".to_owned(),
    );
    add_test_property(&mut properties, "Result", "unit-decoy".to_owned());
    properties
}

pub(super) fn service_property_map(
    spec: &ServiceSpec,
    distinct_values: bool,
) -> HashMap<String, OwnedValue> {
    let executable = spec.identity.executable.clone();
    let argv = vec![
        executable.clone(),
        "--ignored".to_owned(),
        "--exact".to_owned(),
        spec.identity.entry.clone(),
        "--nocapture".to_owned(),
        "--test-threads=1".to_owned(),
    ];
    let mut properties = HashMap::new();
    add_test_property(
        &mut properties,
        "ControlGroup",
        "/user.slice/user-1000.slice/user@1000.service/app.slice/service-7001.service".to_owned(),
    );
    add_test_property(&mut properties, "Result", "service-result".to_owned());
    add_test_property(&mut properties, "Type", "exec".to_owned());
    add_exec_start_getter_property(
        &mut properties,
        executable,
        argv,
        false,
        11,
        12,
        13,
        14,
        15,
        -16,
        -17,
    );
    add_test_property(
        &mut properties,
        "WorkingDirectory",
        spec.identity.root.clone(),
    );
    add_test_property(&mut properties, "Environment", spec.environment.clone());
    add_test_property(&mut properties, "KillMode", "control-group".to_owned());
    add_test_property(&mut properties, "SendSIGKILL", true);
    add_test_property(&mut properties, "Restart", "no".to_owned());
    add_test_property(
        &mut properties,
        "TimeoutStartUSec",
        if distinct_values {
            101
        } else {
            SERVICE_START_TIMEOUT_USEC
        },
    );
    add_test_property(
        &mut properties,
        "TimeoutStopUSec",
        if distinct_values {
            102
        } else {
            SERVICE_STOP_TIMEOUT_USEC
        },
    );
    add_test_property(
        &mut properties,
        "RuntimeMaxUSec",
        if distinct_values {
            103
        } else {
            SERVICE_RUNTIME_MAX_USEC
        },
    );
    add_test_property(
        &mut properties,
        "MemoryMax",
        if distinct_values {
            104
        } else {
            SERVICE_MEMORY_MAX
        },
    );
    add_test_property(
        &mut properties,
        "MemorySwapMax",
        if distinct_values {
            105
        } else {
            SERVICE_MEMORY_SWAP_MAX
        },
    );
    add_test_property(
        &mut properties,
        "TasksMax",
        if distinct_values {
            106
        } else {
            SERVICE_TASKS_MAX
        },
    );
    add_test_property(
        &mut properties,
        "MainPID",
        if distinct_values { 107_u32 } else { 7001_u32 },
    );
    add_test_property(
        &mut properties,
        "ExecMainCode",
        if distinct_values { -108_i32 } else { 0_i32 },
    );
    add_test_property(
        &mut properties,
        "ExecMainStatus",
        if distinct_values { -109_i32 } else { 0_i32 },
    );
    properties
}

pub(super) fn decode_snapshot_fixture(
    spec: &ServiceSpec,
    unit_properties: HashMap<String, OwnedValue>,
    service_properties: HashMap<String, OwnedValue>,
    phase: FixturePhase,
) -> Result<ServiceSnapshot, FixtureFailure> {
    let unit = UnitProperties::decode(unit_properties, phase)?;
    let service = ServiceProperties::decode(service_properties, phase)?;
    Ok(assemble_snapshot_fixture(spec, unit, service))
}

pub(super) fn assemble_snapshot_fixture(
    spec: &ServiceSpec,
    unit: UnitProperties,
    service: ServiceProperties,
) -> ServiceSnapshot {
    ServiceSnapshot::from_properties(
        spec.identity.unit.clone(),
        OwnedObjectPath::try_from(
            "/org/freedesktop/systemd1/unit/jai_2dnative_2dcapture_2d7001_2d42_2eservice",
        )
        .unwrap(),
        ":1.42".to_owned(),
        unit,
        service,
    )
}

pub(super) fn service_snapshot(spec: &ServiceSpec) -> ServiceSnapshot {
    decoded_snapshot_fixture(spec, FixturePhase::Admission)
        .expect("decode partitioned service properties")
}

pub(super) fn assert_missing_property(
    failure: FixtureFailure,
    interface: &str,
    name: &str,
    signature: &str,
    phase: FixturePhase,
) {
    assert_eq!(failure.phase, phase);
    assert_eq!(failure.class, FixtureFailureClass::Protocol);
    assert_eq!(
        failure.detail,
        format!("systemd omitted property {interface}.{name}; expected {signature}")
    );
}

pub(super) fn assert_wrong_type(
    failure: FixtureFailure,
    interface: &str,
    name: &str,
    signature: &str,
    phase: FixturePhase,
) {
    assert_eq!(failure.phase, phase);
    assert_eq!(failure.class, FixtureFailureClass::Protocol);
    assert!(
        failure.detail.starts_with(&format!(
            "systemd property {interface}.{name} has wrong wire type; expected {signature}:"
        )),
        "{}",
        failure.detail
    );
}

pub(super) fn replace_with_wrong_type(
    properties: &mut HashMap<String, OwnedValue>,
    name: &str,
    expected_signature: &str,
) {
    properties.remove(name);
    if expected_signature == "s" {
        add_test_property(properties, name, 0x1234_u64);
    } else {
        add_test_property(properties, name, "wrong-wire-type".to_owned());
    }
}
