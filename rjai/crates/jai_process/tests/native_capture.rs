//! Public native capture through the same executable and no command shell.

use std::io::{self, Read, Write};
use std::process::{self, Command, Stdio};
use std::time::Duration;

use jai_process::{run_child_with_stdin_timeout_named, spawn_native_child};
use jai_test_support::child_test_path;

const ROLE: &str = "JAI_PROCESS_CAPTURE_TEST_ROLE";
const TIMEOUT: Duration = Duration::from_secs(8);

fn command(test: &str, role: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test, "--nocapture"])
        .env(ROLE, role);
    command
}

#[test]
fn full_duplex_capture_preserves_bytes_and_exit_code() {
    let input = vec![0xE7; 256 * 1024];
    let output = vec![0xF5; 256 * 1024];
    if std::env::var(ROLE).as_deref() == Ok("exchange") {
        // Both directions exceed pipe capacity. Serializing input and output
        // would deadlock. Require EOF as well as the entire payload.
        io::stdout().write_all(&output).unwrap();
        io::stdout().flush().unwrap();
        let mut bytes = Vec::new();
        io::stdin().read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, input);
        io::stderr().write_all(b"received\0\xff").unwrap();
        process::exit(37);
    }
    let mut command = command(
        &child_test_path!(full_duplex_capture_preserves_bytes_and_exit_code),
        "exchange",
    );
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let child = spawn_native_child(&mut command).unwrap();
    let captured = run_child_with_stdin_timeout_named(child, input, TIMEOUT, "exchange").unwrap();
    assert_eq!(captured.status.code(), Some(37));
    // libtest emits a preamble on stdout before calling the child test.
    assert!(captured.stdout.ends_with(&output));
    assert!(captured.stderr.ends_with(b"received\0\xff"));
}

// Linux's subreaper cases live in the service-contained custody suite.
#[cfg(any(windows, target_os = "macos"))]
mod tree {
    use std::fs::File;
    use std::time::Instant;
    use std::{fs, thread};

    use jai_process::{
        NativeChildCause, run_child_with_timeout_named, run_command_builder_with_timeout,
    };
    use jai_test_support::TestRoot;

    use super::*;

    #[test]
    fn leader_exit_terminates_descendant_holding_the_pipes() {
        let test = child_test_path!(leader_exit_terminates_descendant_holding_the_pipes);
        match std::env::var(ROLE).as_deref() {
            Ok("holder") => {
                // Bound the fixture even if the group owner regresses.
                thread::sleep(TIMEOUT * 2);
                return;
            },
            Ok("leader") => {
                // The caller must own the descendant, not merely the leader.
                #[allow(
                    clippy::zombie_processes,
                    reason = "the fixture tests orphan cleanup by capture"
                )]
                let holder = command(&test, "holder").spawn().unwrap();
                drop(holder);
                process::exit(43);
            },
            _ => {},
        }
        let output =
            run_command_builder_with_timeout(&mut command(&test, "leader"), TIMEOUT, "leader")
                .unwrap();
        assert_eq!(output.status.code(), Some(43));
    }

    #[test]
    fn drop_and_timeout_release_a_live_child() {
        if std::env::var(ROLE).as_deref() == Ok("lock") {
            let file = File::create_new("held").unwrap();
            file.lock().unwrap();
            fs::write("ready", b"!").unwrap();
            thread::sleep(TIMEOUT * 2);
            return;
        }
        for capture in [false, true] {
            let root = TestRoot::new("capture");
            let dir = root.join("process \u{03bb}");
            fs::create_dir(&dir).unwrap();
            let mut command = command(
                &child_test_path!(drop_and_timeout_release_a_live_child),
                "lock",
            );
            command
                .current_dir(&dir)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let child = spawn_native_child(&mut command).unwrap();
            let start = Instant::now();
            while !dir.join("ready").try_exists().unwrap() {
                assert!(start.elapsed() < TIMEOUT, "child did not acquire the lock");
                thread::sleep(Duration::from_millis(5));
            }
            let held = File::options()
                .read(true)
                .write(true)
                .open(dir.join("held"))
                .unwrap();
            assert!(matches!(held.try_lock(), Err(fs::TryLockError::WouldBlock)));
            if capture {
                let error =
                    run_child_with_timeout_named(child, Duration::ZERO, "lock").unwrap_err();
                assert!(
                    matches!(error.cause(), NativeChildCause::TimedOut { .. }),
                    "{error}"
                );
            } else {
                drop(child);
            }
            held.try_lock().expect("capture returned with a live child");
            assert!(start.elapsed() < TIMEOUT, "child exited by itself");
        }
    }
}

#[cfg(windows)]
#[test]
fn job_termination_preserves_the_forced_status() {
    use std::os::windows::io::AsHandle;

    use jai_process::windows::{Job, wait_for_exit};

    if std::env::var(ROLE).as_deref() == Ok("wait") {
        std::thread::sleep(TIMEOUT);
        return;
    }
    let mut command = command(
        &child_test_path!(job_termination_preserves_the_forced_status),
        "wait",
    );
    let (job, mut child) = Job::spawn(&mut command).unwrap();
    job.terminate().unwrap();
    wait_for_exit(child.as_handle()).unwrap();
    assert!(job.termination_status(child.wait().unwrap()));
    job.wait_empty().unwrap();
}
