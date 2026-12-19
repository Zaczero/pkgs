use super::super::TerminalReport;
use super::*;

fn identity() -> FixtureIdentity {
    FixtureIdentity {
        run_id: "run-23".to_owned(),
        case: "journal-controller".to_owned(),
        unit: "jai-native-capture-71-23.service".to_owned(),
        root: "/tmp/native-capture-23".to_owned(),
        executable: "/tmp/jai-driver-test".to_owned(),
        entry: "native_capture_fixture_process".to_owned(),
    }
}

fn before_rescue() -> super::super::BeforeRescueReport {
    super::super::BeforeRescueReport {
        admission: super::super::HelperAdmission::NotRequested,
        observation: super::super::RunnerObservation::no_child(true, "runner completed"),
        authority: Some(super::super::ServiceAuthority {
            unit: identity().unit,
            unit_path: "/org/freedesktop/systemd1/unit/jai_2dnative_2dcapture_2d71_2d23_2eservice"
                .to_owned(),
            manager_owner: ":1.23".to_owned(),
            invocation_id: vec![0x23; 16],
            control_group: "/user.slice/jai-test.service".to_owned(),
            main_pid: 7001,
        }),
        cgroup_pids: vec![7001, 7004],
        cgroup_error: None,
    }
}

fn helper_info(
    mode: super::super::HelperMode,
    descendant: Option<u32>,
) -> super::super::HelperInfo {
    use std::num::NonZeroUsize;

    use rustix::process::Pid;

    use super::super::{
        HelperIdentity, HelperInfo, HelperMetadata, ProcessIdentity, RunnerChildOwner,
        StreamCapabilities, StreamCapability,
    };

    let pid = Pid::from_raw(3101).unwrap();
    HelperInfo {
        identity: HelperIdentity {
            process: ProcessIdentity { pid, pgid: pid },
            mode,
        },
        owner: RunnerChildOwner::NativeChild,
        metadata: HelperMetadata {
            streams: StreamCapabilities {
                stdin: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
                stdout: StreamCapability::Pipe(NonZeroUsize::new(8192).unwrap()),
                stderr: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
            },
            stdin_pipe_released: false,
        },
        descendant: descendant.map(|raw| {
            let pid = Pid::from_raw(raw as i32).unwrap();
            ProcessIdentity {
                pid,
                pgid: Pid::from_raw(3101).unwrap(),
            }
        }),
    }
}

fn terminal(failure: Option<FixtureFailure>) -> TerminalReport {
    TerminalReport {
        phase: FixturePhase::Terminal,
        failure,
        guardian_pid: 7001,
        runner: super::super::WaitResult::Reaped(Some(super::super::ObservedExit::Code(0))),
        helper: super::super::ChildSettlement::Absent,
        descendant: super::super::ChildSettlement::Absent,
        all_children: super::super::ChildSetResult::Echild,
        cgroup_pids: vec![7001],
        cgroup_error: None,
    }
}

fn admitted_service() -> ServiceSnapshot {
    ServiceSnapshot {
        unit: "jai-native-capture-71-23.service".to_owned(),
        unit_path: "/org/freedesktop/systemd1/unit/jai_2dnative_2dcapture_2d71_2d23_2eservice"
            .try_into()
            .unwrap(),
        manager_owner: ":1.23".to_owned(),
        invocation_id: vec![0x23; 16],
        control_group: "/user.slice/jai-test.service".to_owned(),
        load_state: "loaded".to_owned(),
        active_state: "active".to_owned(),
        sub_state: "running".to_owned(),
        result: "success".to_owned(),
        main_pid: 7001,
        service_type: "exec".to_owned(),
        exec_start: vec![manager::ExecStart {
            path: "/tmp/jai-driver-test".to_owned(),
            argv: vec![
                "/tmp/jai-driver-test".to_owned(),
                "--ignored".to_owned(),
                "--exact".to_owned(),
                "native_capture_fixture_process".to_owned(),
                "--nocapture".to_owned(),
                "--test-threads=1".to_owned(),
            ],
            ignore_failure: false,
        }],
        working_directory: "/tmp/native-capture-23".to_owned(),
        environment: vec!["HOME=/tmp/native-capture-23/home".to_owned()],
        kill_mode: "control-group".to_owned(),
        send_sigkill: true,
        restart: "no".to_owned(),
        timeout_start_usec: 5_000_000,
        timeout_stop_usec: 2_000_000,
        runtime_max_usec: 45_000_000,
        memory_max: 268_435_456,
        memory_swap_max: 0,
        tasks_max: 64,
        exec_main_code: 0,
        exec_main_status: 0,
    }
}

include!("journal_tests/primary.rs");

include!("journal_tests/reconciliation.rs");
