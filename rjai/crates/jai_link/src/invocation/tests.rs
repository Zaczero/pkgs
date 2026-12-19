#[cfg(target_os = "linux")]
use std::io::BufRead;
#[cfg(unix)]
use std::io::Read;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::process::Command;
#[cfg(target_os = "linux")]
use std::process::{ChildStdin, ChildStdout};

use super::*;

#[cfg(unix)]
fn executable_script(root: &jai_test_support::TestRoot, name: &str, body: &str) -> PathBuf {
    let path = root.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&path, permissions).unwrap();
    path
}

#[cfg(target_os = "linux")]
fn shell_quote(path: &Path) -> String {
    shell_quote_text(&path.to_string_lossy())
}

#[cfg(target_os = "linux")]
fn make_fifo(path: &Path) {
    rustix::fs::mkfifoat(
        rustix::fs::CWD,
        path,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
    )
    .unwrap();
}

#[cfg(target_os = "linux")]
fn shell_quote_text(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}

#[cfg(unix)]
fn assert_capture_error(error: LinkError, operation: &str, message: &str) {
    match error.primary() {
        LinkError::Driver {
            operation: actual_operation,
            message: actual_message,
        } => {
            assert_eq!(*actual_operation, operation);
            assert!(
                actual_message.contains(message),
                "expected {message:?} in {actual_message:?}"
            );
        },
        other => panic!("expected linker capture error, got {other:?}"),
    }
}

#[cfg(target_os = "linux")]
struct StartingChildControl {
    pipes: std::rc::Rc<std::cell::RefCell<StartingChildPipes>>,
    pid: std::rc::Rc<std::cell::Cell<Option<rustix::process::Pid>>>,
    checked: bool,
}

#[cfg(target_os = "linux")]
#[derive(Default)]
struct StartingChildPipes {
    stdin: Option<ChildStdin>,
    stdout: Option<std::io::BufReader<ChildStdout>>,
}

#[cfg(target_os = "linux")]
impl StartingChildControl {
    fn new() -> Self {
        Self {
            pipes: std::rc::Rc::new(std::cell::RefCell::new(StartingChildPipes::default())),
            pid: std::rc::Rc::new(std::cell::Cell::new(None)),
            checked: false,
        }
    }

    fn accept_ready_child(&mut self) -> std::io::Result<()> {
        let mut pipes = self.pipes.borrow_mut();
        let stdout = pipes.stdout.as_mut().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "test child stdout pipe was not retained",
            )
        })?;
        let mut line = String::new();
        loop {
            line.clear();
            if stdout.read_line(&mut line)? == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "test child exited before its custody handshake",
                ));
            }
            if line == "JAI_LINK_CUSTODY_READY\n" {
                return Ok(());
            }
        }
    }

    // This runs after the invocation owner returns or unwinds; it never competes with its wait.
    fn verify_owner_consumed_wait(&mut self) -> Result<(), String> {
        use rustix::process::{WaitOptions, waitpid};

        let pid = self
            .pid
            .get()
            .ok_or_else(|| "linker child was not spawned".to_owned())?;
        match waitpid(Some(pid), WaitOptions::NOHANG) {
            Err(error) if error == rustix::io::Errno::CHILD => {
                self.checked = true;
                Ok(())
            },
            Ok(Some(status)) => {
                self.checked = true;
                Err(format!(
                    "linker child remained waitable after owner return: {status:?}"
                ))
            },
            Ok(None) => {
                let cleanup = self.release_and_reap(pid);
                self.checked = true;
                Err(format!(
                    "linker child remained live after owner return{cleanup}"
                ))
            },
            Err(error) => {
                let cleanup = self.release_and_reap(pid);
                self.checked = true;
                Err(format!(
                    "cannot inspect completed linker child: {error}{cleanup}"
                ))
            },
        }
    }

    fn release_and_reap(&mut self, pid: rustix::process::Pid) -> String {
        use rustix::process::{WaitOptions, waitpid};

        let mut failures = Vec::new();
        match waitpid(Some(pid), WaitOptions::NOHANG) {
            Err(error) if error == rustix::io::Errno::CHILD => return String::new(),
            Ok(Some(_)) => return String::new(),
            Ok(None) => {},
            Err(error) => failures.push(format!("cannot inspect child: {error}")),
        }
        let mut pipes = self.pipes.borrow_mut();
        if let Some(mut stdin) = pipes.stdin.take()
            && let Err(error) = stdin.write_all(b"R")
        {
            failures.push(format!("cannot release child: {error}"));
        }
        if let Some(stdout) = pipes.stdout.as_mut() {
            let mut output = Vec::new();
            if let Err(error) = stdout.read_to_end(&mut output) {
                failures.push(format!("cannot drain child output: {error}"));
            }
        }
        if let Err(error) = waitpid(Some(pid), WaitOptions::empty())
            && error != rustix::io::Errno::CHILD
        {
            failures.push(format!("cannot reap child: {error}"));
        }
        if failures.is_empty() {
            String::new()
        } else {
            format!("; {}", failures.join("; "))
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for StartingChildControl {
    fn drop(&mut self) {
        if self.checked {
            return;
        }
        if let Some(pid) = self.pid.get() {
            let cleanup = self.release_and_reap(pid);
            if !cleanup.is_empty() && !std::thread::panicking() {
                panic!("linker fixture cleanup failed{cleanup}");
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn invoke_starting_custody_case(
    root: &jai_test_support::TestRoot,
    panic_on_start: bool,
) -> (
    StartingChildControl,
    std::thread::Result<Result<(), LinkError>>,
    bool,
) {
    let mut control = StartingChildControl::new();
    let child_pid = control.pid.clone();
    let child_pipes = control.pipes.clone();
    let executable = std::env::current_exe().unwrap();
    let arguments = [
        OsString::from("--ignored"),
        OsString::from("direct_child_custody_helper"),
    ];
    let mut finished = false;
    let mut observer_fn = |event| match event {
        LinkerProcessEvent::Starting(_) => {
            control.accept_ready_child().unwrap();
            if panic_on_start {
                std::panic::panic_any(String::from("starting observer panic"));
            }
            Err("report refused".to_owned())
        },
        LinkerProcessEvent::Finished(_) => {
            finished = true;
            Ok(())
        },
    };
    let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
        Some(&mut observer_fn);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        invoke_process_with_spawn(
            &executable,
            &root.join("unused-output"),
            &arguments,
            &mut observer,
            |executable, arguments| {
                let mut child = spawn_prepared_tool(executable, arguments, Stdio::piped())?;
                child_pid.set(Some(
                    rustix::process::Pid::from_raw(child.child.id() as i32)
                        .expect("child PID must be positive"),
                ));
                let mut pipes = child_pipes.borrow_mut();
                pipes.stdin = child.child.stdin.take();
                pipes.stdout = child.child.stdout.take().map(std::io::BufReader::new);
                Ok(child)
            },
            read_pipe_chunk,
        )
    }));
    drop(observer_fn);

    (control, outcome, finished)
}

#[test]
#[cfg(unix)]
fn oversized_query_is_not_parsed_as_a_path() {
    let root = jai_test_support::TestRoot::new("oversized-tool-query");
    let script = executable_script(&root, "query.sh", "printf '%131073s' ''");
    let error = invoke_query(
        &script,
        &[],
        LinkControl::default(),
        |_| -> Result<(), LinkError> { panic!("a truncated result must not reach the consumer") },
    )
    .unwrap_err();
    assert!(matches!(error.primary(), LinkError::Driver {
        operation: "read tool query result",
        ..
    }));
}

#[test]
#[cfg(target_os = "linux")]
fn linker_child_drains_beyond_default_pipe_capacity_on_both_streams() {
    let root = jai_test_support::TestRoot::new("linker-child-dual-streams");
    // Linux caps default capacity of newly created pipes at this value.
    let pipe_max_size = std::fs::read_to_string("/proc/sys/fs/pipe-max-size")
        .unwrap()
        .trim()
        .parse::<usize>()
        .unwrap();
    let byte_count = pipe_max_size.checked_add(1).unwrap();
    let script = executable_script(
        &root,
        "tool.sh",
        &format!(
            "printf '%{byte_count}s' '' &\n\
             printf '%{byte_count}s' '' >&2 &\n\
             wait"
        ),
    );
    let control = LinkControl::default();
    let admission = control.prepare_group().unwrap();
    let child = spawn_prepared_tool(&script, &[], Stdio::null()).unwrap();

    let mut child = LinkerChild::new(child, admission, control.files.clone());
    // The host pipe ceiling can exceed the default diagnostic budget.
    child.output_limit = byte_count;
    let output = child
        .collect(&script, StdoutRole::Diagnostic, read_pipe_chunk)
        .unwrap();
    assert!(output.status.success());
    for stream in [output.stdout, output.stderr] {
        assert_eq!(stream.len(), byte_count);
        assert!(stream.iter().all(|byte| *byte == b' '));
    }
}

#[test]
#[cfg(target_os = "linux")]
fn leader_exit_does_not_wait_for_a_setsid_descendant_holding_both_streams() {
    let root = jai_test_support::TestRoot::new("pidfd-escaped-pipe-writer");
    let gate = root.join("descendant-gate");
    let done = root.join("descendant-done");
    make_fifo(&gate);
    make_fifo(&done);
    let mut gate_io = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&gate)
        .unwrap();
    let mut done_io = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&done)
        .unwrap();
    let sh = shell_quote(&jai_test_support::resolve_external_tool("sh").unwrap());
    let setsid = shell_quote(&jai_test_support::resolve_external_tool("setsid").unwrap());
    let tool = executable_script(
        &root,
        "ar-wrapper.sh",
        &format!(
            "output=$2\n\
             {setsid} {sh} -c 'IFS= read -r value < \"$1\"; printf DONE-53 > \"$2\"' detached {} {} &\n\
             printf leader-out-31\nprintf leader-err-47 >&2\nprintf linked-29 > \"$output\"\nexit 0",
            shell_quote(&gate),
            shell_quote(&done),
        ),
    );
    let output_path = root.join("archive.a");
    let mut plan = crate::LinkPlan::new(
        crate::OutputKind::StaticArchive,
        &output_path,
        jai_semantic_model::FrozenTarget::default(),
    );
    plan.objects.push(root.join("unused.o"));
    let result = crate::LldLinker::new(root.join("unused-ld"))
        .with_archive_executable(&tool)
        .link(&plan);
    gate_io.write_all(b"leave\n").unwrap();
    let mut completed = [0; 7];
    done_io.read_exact(&mut completed).unwrap();
    assert_eq!(&completed, b"DONE-53");

    let artifact = result.unwrap();
    assert_eq!(std::fs::read(&output_path).unwrap(), b"linked-29");
    assert_eq!(artifact.path, output_path);
    let report = artifact.custody;
    assert!(
        report
            .cleanup_causes
            .iter()
            .any(|cause| cause.operation == CleanupOperation::DescendantHeldStdout),
        "{report:?}"
    );
    assert!(
        report
            .cleanup_causes
            .iter()
            .any(|cause| cause.operation == CleanupOperation::DescendantHeldStderr),
        "{report:?}"
    );
}

#[test]
#[cfg(target_os = "linux")]
fn poll_capture_collects_one_mebibyte_from_each_stream_before_leader_exit() {
    let root = jai_test_support::TestRoot::new("pidfd-capture-mebibyte-both-streams");
    let script = executable_script(
        &root,
        "large-tool.sh",
        "printf '%1048576s' ''\n\
             printf '%1048576s' '' >&2\n\
             exit 0",
    );
    let output = invoke_captured_tool(&script, &[], LinkControl::default(), Ok).unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, vec![b' '; 1_048_576]);
    assert_eq!(output.stderr, vec![b' '; 1_048_576]);
}

#[test]
#[cfg(target_os = "linux")]
fn leader_pipe_empty_at_collection_start_is_drained_after_leader_exit() {
    let root = jai_test_support::TestRoot::new("pidfd-drains-bytes-written-after-empty-poll");
    let ready = root.join("ready");
    let gate = root.join("gate");
    let output_path = root.join("tool-output");
    for path in [&ready, &gate] {
        make_fifo(path);
    }
    let mut ready_io = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&ready)
        .unwrap();
    let mut gate_io = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&gate)
        .unwrap();
    let tool = executable_script(
        &root,
        "gated-tool.sh",
        &format!(
            "printf READY > {}\nIFS= read -r value < {}\nprintf after-ready-37\nprintf after-ready-41 >&2\n: > \"$1\"\nexit 0",
            shell_quote(&ready),
            shell_quote(&gate),
        ),
    );
    let args = [output_path.clone().into_os_string()];
    let mut observer = |event| {
        if matches!(event, LinkerProcessEvent::Starting(_)) {
            let mut ready = [0; 5];
            ready_io.read_exact(&mut ready).unwrap();
            assert_eq!(&ready, b"READY");
            gate_io.write_all(b"continue\n").unwrap();
        }
        Ok(())
    };
    let output = invoke_captured_tool(
        &tool,
        &args,
        LinkControl {
            observer: Some(&mut observer),
            ..LinkControl::default()
        },
        Ok,
    )
    .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"after-ready-37");
    assert_eq!(output.stderr, b"after-ready-41");
    // The output path and both pipes were empty while Starting waited at the gate.
    assert!(output_path.is_file());
}

#[test]
#[ignore = "invoked by a parent test with controlled inherited stdin"]
#[cfg(unix)]
fn inherited_stdin_invoker_child() {
    let mode = std::env::var("JAI_LINK_STDIN_HELPER_MODE").unwrap();
    let executable = PathBuf::from(std::env::var_os("JAI_LINK_STDIN_HELPER_TOOL").unwrap());
    let output = PathBuf::from(std::env::var_os("JAI_LINK_STDIN_HELPER_OUTPUT").unwrap());
    let arguments = [output.clone().into_os_string()];

    if mode == "observed" {
        let mut observer_fn = |_event| Ok(());
        let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
            Some(&mut observer_fn);
        invoke_process(&executable, &output, &arguments, &mut observer).unwrap();
    } else {
        assert_eq!(mode, "unobserved");
        let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> = None;
        invoke_process(&executable, &output, &arguments, &mut observer).unwrap();
    }
}

#[test]
#[ignore = "invoked by the Starting custody controls"]
#[cfg(target_os = "linux")]
fn direct_child_custody_helper() {
    let mut stdout = std::io::stdout().lock();
    stdout.write_all(b"\nJAI_LINK_CUSTODY_READY\n").unwrap();
    stdout.flush().unwrap();
    drop(stdout);
    let mut release = [0];
    std::io::stdin().read_exact(&mut release).unwrap();
    assert_eq!(&release, b"R");
}

#[test]
#[cfg(unix)]
fn invoker_child_receives_null_stdin_with_and_without_observation() {
    let root = jai_test_support::TestRoot::new("linker-process-null-stdin");
    let script = executable_script(
        &root,
        "tool.sh",
        "if IFS= read -r line; then exit 91; fi\n: > \"$1\"",
    );
    let test_binary = std::env::current_exe().unwrap();

    for mode in ["observed", "unobserved"] {
        let output = root.join(format!("{mode}-output"));
        let mut invoker = Command::new(&test_binary)
            .args(["--ignored", "inherited_stdin_invoker_child"])
            .env("JAI_LINK_STDIN_HELPER_MODE", mode)
            .env("JAI_LINK_STDIN_HELPER_TOOL", &script)
            .env("JAI_LINK_STDIN_HELPER_OUTPUT", &output)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = invoker.stdin.take().unwrap();
        stdin
            .write_all(b"nonempty inherited stdin sentinel\n")
            .unwrap();
        drop(stdin);
        let status = invoker.wait().unwrap();
        let mut stdout = String::new();
        invoker
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut stdout)
            .unwrap();
        let mut stderr = String::new();
        invoker
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert!(status.success(), "{mode}: {stderr}");
        assert!(
            stdout.contains("1 passed"),
            "helper test was not executed for {mode}: {stdout}"
        );
        assert!(output.is_file());
    }
}

#[test]
#[cfg(unix)]
fn stream_capture_failures_precede_finished_report_refusal() {
    let root = jai_test_support::TestRoot::new("linker-capture-failure-precedence");
    let script = executable_script(&root, "tool.sh", ": > \"$1\"");
    let mut finished_events = 0;
    let mut observer_fn = |event| match event {
        LinkerProcessEvent::Starting(_) => Ok(()),
        LinkerProcessEvent::Finished(_) => {
            finished_events += 1;
            Err("report refused".to_owned())
        },
    };
    let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
        Some(&mut observer_fn);

    for (stream, label) in [(Stream::Stdout, "stdout"), (Stream::Stderr, "stderr")] {
        let output = root.join(format!("{label}-read"));
        let error = invoke_process_with_capture(
            &script,
            &output,
            &[output.clone().into_os_string()],
            &mut observer,
            |actual, reader, bytes| {
                if actual == stream {
                    Err(io::Error::other(format!(
                        "injected {label} capture refusal"
                    )))
                } else {
                    read_pipe_chunk(actual, reader, bytes)
                }
            },
        )
        .unwrap_err();
        assert_capture_error(
            error,
            if stream == Stream::Stdout {
                "capture linker stdout"
            } else {
                "capture linker stderr"
            },
            &format!("injected {label} capture refusal"),
        );
    }
    drop(observer_fn);
    assert_eq!(finished_events, 2);
}

#[test]
#[cfg(target_os = "linux")]
fn starting_refusal_observes_consumed_child_wait_without_finished_event() {
    let root = jai_test_support::TestRoot::new("linker-starting-refusal-child-custody");
    let (mut control, outcome, finished) = invoke_starting_custody_case(&root, false);
    let error = match outcome {
        Ok(result) => result.unwrap_err(),
        Err(payload) => std::panic::resume_unwind(payload),
    };

    assert!(
        matches!(
            &error,
            LinkError::Driver {
                operation: "write linker report",
                message
            } if message.as_str() == "report refused"
        ),
        "{error:?}"
    );
    assert!(!finished);
    control.verify_owner_consumed_wait().unwrap();
}

#[test]
#[cfg(target_os = "linux")]
fn starting_panic_observes_consumed_child_wait_and_resumes_original_payload() {
    let root = jai_test_support::TestRoot::new("linker-starting-panic-child-custody");
    let (mut control, outcome, finished) = invoke_starting_custody_case(&root, true);
    let panic = match outcome {
        Err(payload) => payload,
        Ok(result) => panic!("Starting observer did not panic: {result:?}"),
    };

    assert_eq!(
        panic.downcast_ref::<String>().map(String::as_str),
        Some("starting observer panic")
    );
    assert!(!finished);
    control.verify_owner_consumed_wait().unwrap();
}

#[test]
#[cfg(target_os = "linux")]
fn starting_panic_removes_response_file_and_resumes_the_original_payload() {
    let root = jai_test_support::TestRoot::new("linker-starting-panic-response-cleanup");
    let script = executable_script(&root, "tool.sh", "exit 0");
    let arguments = [OsString::from("x".repeat(RESPONSE_FILE_THRESHOLD))];
    let mut finished = false;
    let mut response_path = None;
    let mut observer_fn = |event| match event {
        LinkerProcessEvent::Starting(_) => {
            response_path = std::fs::read_dir(root.path())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| {
                    path.extension().and_then(|extension| extension.to_str()) == Some("rsp")
                });
            assert!(response_path.as_ref().is_some_and(|path| path.is_file()));
            std::panic::panic_any(String::from("starting observer panic"));
        },
        LinkerProcessEvent::Finished(_) => {
            finished = true;
            Ok(())
        },
    };
    let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
        Some(&mut observer_fn);

    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        invoke_linker(
            &script,
            &root.join("unused-output"),
            &arguments,
            &mut observer,
        )
    }))
    .unwrap_err();
    drop(observer_fn);

    assert_eq!(
        panic.downcast_ref::<String>().map(String::as_str),
        Some("starting observer panic")
    );
    assert!(!finished);
    let response_path = response_path.unwrap();
    assert!(!response_path.exists(), "{}", response_path.display());
}

#[test]
#[cfg(unix)]
fn finished_report_failure_does_not_hide_linker_failure_or_missing_output() {
    let root = jai_test_support::TestRoot::new("linker-finished-error-precedence");
    let failed_tool = executable_script(
        &root,
        "failed-tool.sh",
        "printf 'producer failure\\n' >&2\nexit 23",
    );
    let missing_output_tool = executable_script(&root, "missing-output.sh", "exit 0");
    let missing_output = root.join("missing-output");
    let mut observer = |event| match event {
        LinkerProcessEvent::Starting(_) => Ok(()),
        LinkerProcessEvent::Finished(_) => Err("report refused".to_owned()),
    };
    let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
        Some(&mut observer);

    let failed = invoke_linker(
        &failed_tool,
        &root.join("unused-output"),
        &[],
        &mut observer,
    )
    .unwrap_err();
    assert!(
        matches!(
            failed.primary(),
            LinkError::Failed {
                stderr,
                ..
            } if stderr == "producer failure\n"
        ),
        "{failed:?}"
    );
    assert_eq!(failed.finished_observer_failure(), Some("report refused"));
    assert_eq!(
        failed.stderr(),
        Some("producer failure\n"),
        "stderr remains opaque producer data"
    );

    let missing =
        invoke_process(&missing_output_tool, &missing_output, &[], &mut observer).unwrap_err();
    assert_eq!(missing.primary(), &LinkError::MissingOutput(missing_output));
    assert_eq!(missing.finished_observer_failure(), Some("report refused"));
}

#[test]
#[cfg(unix)]
fn finished_report_failure_keeps_cleanup_custody_with_the_primary_failure() {
    let root = jai_test_support::TestRoot::new("linker-finished-error-cleanup");
    let script = executable_script(
        &root,
        "failed-tool.sh",
        "printf 'producer failure\\n' >&2\nexit 23",
    );
    let mut observer = |event| match event {
        LinkerProcessEvent::Starting(_) => Ok(()),
        LinkerProcessEvent::Finished(_) => Err("report refused".to_owned()),
    };
    let control = LinkControl {
        observer: Some(&mut observer),
        ..LinkControl::default()
    };
    let files = control.files.clone();

    let error = invoke_captured_tool(&script, &[], control, |output| {
        files.mark_unknown(CleanupCause::io(
            CleanupOperation::ObserveExit,
            &io::Error::other("custody uncertain"),
        ));
        require_success(&script, &[], &output, None)
    })
    .unwrap_err();

    assert!(
        matches!(error.primary(), LinkError::Failed { .. }),
        "{error:?}"
    );
    assert_eq!(error.finished_observer_failure(), Some("report refused"));
    assert_eq!(
        error.cleanup().unwrap().unknown.as_ref().unwrap().operation,
        CleanupOperation::ObserveExit
    );
}

#[test]
#[cfg(unix)]
fn finished_report_failure_is_returned_after_successful_artifact_creation() {
    let root = jai_test_support::TestRoot::new("linker-finished-report-failure");
    let output = root.join("output");
    let script = executable_script(&root, "tool.sh", ": > \"$1\"");
    let arguments = [output.clone().into_os_string()];
    let mut observer = |event| match event {
        LinkerProcessEvent::Starting(_) => Ok(()),
        LinkerProcessEvent::Finished(_) => Err("report refused".to_owned()),
    };
    let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
        Some(&mut observer);

    let error = invoke_process(&script, &output, &arguments, &mut observer).unwrap_err();
    assert_eq!(error, LinkError::Driver {
        operation: "write linker report",
        message: "report refused".into(),
    });
    assert!(output.is_file());
}

#[test]
#[cfg(unix)]
fn finished_panic_preserves_a_completed_tool_failure() {
    let root = jai_test_support::TestRoot::new("linker-finished-panic-precedence");
    let script = executable_script(
        &root,
        "tool.sh",
        "printf 'producer failure\\n' >&2\nexit 23",
    );
    let mut observer = |event| match event {
        LinkerProcessEvent::Starting(_) => Ok(()),
        LinkerProcessEvent::Finished(_) => {
            std::panic::panic_any(String::from("finished observer panic"))
        },
    };
    let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
        Some(&mut observer);

    let error =
        invoke_process(&script, &root.join("unused-output"), &[], &mut observer).unwrap_err();
    assert!(
        matches!(
            error.primary(),
            LinkError::Failed {
                stderr,
                ..
            } if stderr == "producer failure\n"
        ),
        "{error:?}"
    );
}

#[test]
#[cfg(unix)]
fn finished_panic_propagates_after_successful_tool_completion() {
    let root = jai_test_support::TestRoot::new("linker-finished-panic-success");
    let output = root.join("output");
    let script = executable_script(&root, "tool.sh", ": > \"$1\"");
    let arguments = [output.clone().into_os_string()];
    let mut observer = |event| match event {
        LinkerProcessEvent::Starting(_) => Ok(()),
        LinkerProcessEvent::Finished(_) => {
            std::panic::panic_any(String::from("finished observer panic"))
        },
    };
    let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
        Some(&mut observer);

    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        invoke_process(&script, &output, &arguments, &mut observer)
    }))
    .unwrap_err();
    assert_eq!(
        panic.downcast_ref::<String>().map(String::as_str),
        Some("finished observer panic")
    );
    assert!(output.is_file());
}

#[test]
#[cfg(unix)]
fn response_file_guard_removes_written_contents() {
    let root = jai_test_support::TestRoot::new("linker-response-file-owner");
    let output = root.join("output");
    let response = write_response_file(&output, &[
        OsString::from("-o"),
        OsString::from("quoted \"argument\""),
    ])
    .unwrap();
    let path = response.path().to_owned();

    assert_eq!(
        std::fs::read(&path).unwrap(),
        b"\"-o\"\n\"quoted \\\"argument\\\"\"\n"
    );
    drop(response);
    assert!(!path.exists());
}

#[test]
fn partial_response_file_write_failure_removes_the_owned_file() {
    let root = jai_test_support::TestRoot::new("linker-response-file-partial-write");
    let path = root.join("partial.rsp");
    let error =
        match create_response_file_with(path.clone(), b"response contents", |file, contents| {
            file.write_all(&contents[..5])?;
            Err(io::Error::other("injected response write failure"))
        }) {
            Ok(response) => {
                drop(response);
                panic!("partial response-file write unexpectedly succeeded");
            },
            Err(error) => error,
        };

    assert!(
        matches!(
            &error,
            LinkError::ResponseFile {
                path: error_path,
                message,
            } if error_path == &path && message.contains("injected response write failure")
        ),
        "{error:?}"
    );
    assert!(!path.exists());
}

#[test]
fn response_file_collision_preserves_the_preexisting_file() {
    let root = jai_test_support::TestRoot::new("linker-response-file-collision");
    let path = root.join("existing.rsp");
    std::fs::write(&path, b"preexisting contents").unwrap();

    let error = match create_response_file(path.clone(), b"replacement contents") {
        Ok(response) => {
            drop(response);
            panic!("exclusive response-file creation replaced an existing file");
        },
        Err(error) => error,
    };
    assert!(
        matches!(
            &error,
            LinkError::ResponseFile {
                path: error_path,
                ..
            } if error_path == &path
        ),
        "{error:?}"
    );
    assert_eq!(std::fs::read(path).unwrap(), b"preexisting contents");
}

#[test]
#[cfg(target_os = "linux")]
fn starting_refusal_and_panic_settle_fork_and_wait_wrappers() {
    for panic_on_start in [false, true] {
        let root = jai_test_support::TestRoot::new("wrapper-starting-owned-group");
        let gate = root.join("gate");
        make_fifo(&gate);
        let helper = executable_script(
            &root,
            "helper",
            &format!(
                "printf '\\nJAI_LINK_CUSTODY_READY\\n'\nIFS= read -r value < {}\nprintf 'leaf-late\\n' >&2",
                shell_quote(&gate),
            ),
        );
        let wrapper = executable_script(
            &root,
            "wrapper",
            &format!(
                "{}\nstatus=$?\nprintf 'wrapper-finished\\n' >&2\nexit \"$status\"",
                shell_quote(&helper),
            ),
        );
        let mut custody = StartingChildControl::new();
        let pid = custody.pid.clone();
        let pipes = custody.pipes.clone();
        let mut observer = |event| match event {
            LinkerProcessEvent::Starting(_) => {
                custody.accept_ready_child().unwrap();
                if panic_on_start {
                    std::panic::panic_any(String::from("wrapper-report-panic"));
                }
                Err("wrapper-report-refused".into())
            },
            LinkerProcessEvent::Finished(_) => panic!("Starting failure cannot publish Finished"),
        };
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            invoke_process_with_spawn(
                &wrapper,
                &root.join("unused"),
                &[],
                &mut Some(&mut observer),
                |tool, arguments| {
                    let mut child = spawn_prepared_tool(tool, arguments, Stdio::null())?;
                    pid.set(rustix::process::Pid::from_raw(child.child.id() as i32));
                    pipes.borrow_mut().stdout =
                        child.child.stdout.take().map(std::io::BufReader::new);
                    Ok(child)
                },
                read_pipe_chunk,
            )
        }));
        drop(observer);
        if panic_on_start {
            assert_eq!(
                outcome
                    .unwrap_err()
                    .downcast_ref::<String>()
                    .map(String::as_str),
                Some("wrapper-report-panic")
            );
        } else {
            let error = outcome.unwrap().unwrap_err();
            assert!(
                matches!(error.primary(), LinkError::Driver { message, .. } if message == "wrapper-report-refused")
            );
        }
        custody.verify_owner_consumed_wait().unwrap();
    }
}

#[test]
#[cfg(target_os = "linux")]
fn explicit_cancel_at_starting_is_cancelled_and_never_runs_completion() {
    let root = jai_test_support::TestRoot::new("explicit-tool-cancel-starting");
    let (canceller, mut cancellation) = crate::link_cancellation();
    let helper = executable_script(&root, "helper", "printf never-published\nexit 0");
    let mut observer = |event| {
        if matches!(event, LinkerProcessEvent::Starting(_)) {
            canceller.cancel().unwrap();
        }
        Ok(())
    };
    let control = LinkControl {
        cancellation: Some(&mut cancellation),
        observer: Some(&mut observer),
        files: FileCustody::default(),
    };
    let error = invoke_captured_tool(&helper, &[], control, |_| -> Result<(), LinkError> {
        panic!("cancelled tool output cannot admit completion");
    })
    .unwrap_err();
    assert!(matches!(error.primary(), LinkError::Cancelled));
}

#[test]
#[cfg(target_os = "linux")]
fn terminal_forwarding_preserves_finite_foreground_wrapper_traps() {
    let root = jai_test_support::TestRoot::new("terminal-wrapper-finite-traps");
    let gate = root.join("gate");
    let ready = root.join("ready");
    for fifo in [&gate, &ready] {
        make_fifo(fifo);
    }
    let leaf_marker = root.join("leaf-cleaned");
    let wrapper_marker = root.join("wrapper-cleaned");
    let temporary = root.join("wrapper-owned-temporary");
    let leaf_cleanup = format!(
        "printf leaf-cleaned > {}; exit 71",
        shell_quote(&leaf_marker)
    );
    let helper = executable_script(
        &root,
        "helper",
        &format!(
            "trap {} INT\nprintf READY > {}\nIFS= read -r value <&3\nexit 89",
            shell_quote_text(&leaf_cleanup),
            shell_quote(&ready),
        ),
    );
    let wrapper_cleanup = format!(
        "rm -- {}; printf wrapper-cleaned > {}; exit 74",
        shell_quote(&temporary),
        shell_quote(&wrapper_marker)
    );
    let wrapper = executable_script(
        &root,
        "wrapper",
        &format!(
            ": > {}\ntrap {} INT\nexec 3< {}\n{}\nstatus=$?\nexit \"$status\"",
            shell_quote(&temporary),
            shell_quote_text(&wrapper_cleanup),
            shell_quote(&gate),
            shell_quote(&helper),
        ),
    );
    let (canceller, mut cancellation) = crate::link_cancellation();
    let mut observer = |event| {
        if matches!(event, LinkerProcessEvent::Starting(_)) {
            let gate_writer = std::fs::OpenOptions::new().write(true).open(&gate).unwrap();
            let mut readiness = [0; 5];
            std::fs::File::open(&ready)
                .unwrap()
                .read_exact(&mut readiness)
                .unwrap();
            assert_eq!(&readiness, b"READY");
            canceller.forward_terminal_interrupt().unwrap();
            // Bash can defer a trap delivered just before read until read finishes.
            // EOF makes the foreground operation finite even in that ordering.
            drop(gate_writer);
        }
        Ok(())
    };
    let files = FileCustody::default();
    let control = LinkControl {
        cancellation: Some(&mut cancellation),
        observer: Some(&mut observer),
        files: files.clone(),
    };
    let error = invoke_output_tool(&wrapper, &root.join("never-output"), &[], control).unwrap_err();
    assert!(matches!(error.primary(), LinkError::Failed { .. }));
    assert_eq!(std::fs::read(leaf_marker).unwrap(), b"leaf-cleaned");
    assert_eq!(std::fs::read(wrapper_marker).unwrap(), b"wrapper-cleaned");
    assert!(!temporary.exists());
    assert!(!files.is_unknown());
}

#[test]
#[cfg(target_os = "linux")]
fn unknown_wait_retains_the_response_before_returning_the_failure_snapshot() {
    let root = jai_test_support::TestRoot::new("unknown-wait-response-custody");
    let ready = root.join("ready");
    let output = root.join("output");
    make_fifo(&ready);
    let tool = executable_script(
        &root,
        "tool",
        &format!(
            "printf '%s\\n' \"$$\" > {}\nprintf output-67 > {}\nexit 0",
            shell_quote(&ready),
            shell_quote(&output),
        ),
    );
    let files = FileCustody::default();
    let mut response_path = None;
    let mut observer = |event| {
        if matches!(event, LinkerProcessEvent::Starting(_)) {
            response_path = std::fs::read_dir(root.path())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| path.extension().is_some_and(|extension| extension == "rsp"));
            assert!(response_path.as_ref().unwrap().is_file());
            let mut line = String::new();
            std::io::BufReader::new(std::fs::File::open(&ready).unwrap())
                .read_line(&mut line)
                .unwrap();
            let pid = rustix::process::Pid::from_raw(line.trim().parse().unwrap()).unwrap();
            // A real independent reap is an ownership violation, not a product receipt.
            let (_, status) =
                rustix::process::waitpid(Some(pid), rustix::process::WaitOptions::empty())
                    .unwrap()
                    .unwrap();
            assert_eq!(status.exit_status(), Some(0));
        }
        Ok(())
    };
    let arguments = [OsString::from("x".repeat(RESPONSE_FILE_THRESHOLD))];
    let error = invoke_linker_with_control(&tool, &output, None, &arguments, LinkControl {
        cancellation: None,
        observer: Some(&mut observer),
        files: files.clone(),
    })
    .unwrap_err();
    drop(observer);
    let response = response_path.unwrap();
    assert!(matches!(error.primary(), LinkError::Driver {
        operation: "wait for linker process",
        ..
    }));
    assert!(response.is_file());
    assert!(
        error
            .cleanup()
            .unwrap()
            .retained
            .iter()
            .any(|path| path.path == response)
    );
    assert_eq!(std::fs::read(output).unwrap(), b"output-67");
    assert!(files.is_unknown());
}

#[cfg(any(windows, target_os = "macos"))]
#[test]
#[ignore = "invoked with captured stdout/stderr by the native linker tests"]
fn native_capture_writer() {
    let mut stdout = std::io::stdout().lock();
    let mut stderr = std::io::stderr().lock();
    for _ in 0..64 {
        stdout.write_all(&[b'X'; 16 * 1024]).unwrap();
        stderr.write_all(&[b'Z'; 16 * 1024]).unwrap();
    }
}

#[cfg(any(windows, target_os = "macos"))]
#[test]
fn native_capture_drains_both_streams_and_consumes_the_process() {
    let tool = std::env::current_exe().unwrap();
    let files = FileCustody::default();
    let (canceller, mut cancellation) = crate::link_cancellation();
    let output = invoke_captured_tool(
        &tool,
        &["--ignored".into(), "native_capture_writer".into()],
        LinkControl {
            cancellation: Some(&mut cancellation),
            files: files.clone(),
            ..LinkControl::default()
        },
        Ok,
    )
    .unwrap();
    assert!(output.status.success());
    assert!(
        output
            .stdout
            .split(|byte| *byte != b'X')
            .any(|chunk| chunk.len() == 1024 * 1024)
    );
    assert!(
        output
            .stderr
            .split(|byte| *byte != b'Z')
            .any(|chunk| chunk.len() == 1024 * 1024)
    );
    canceller.cancel().unwrap();
    assert!(files.snapshot().is_empty());
}

#[cfg(any(windows, target_os = "macos"))]
#[test]
fn native_cancel_on_start_joins_the_child_and_closes_admission() {
    let tool = std::env::current_exe().unwrap();
    let files = FileCustody::default();
    let (canceller, mut cancellation) = crate::link_cancellation();
    let mut finished = false;
    let mut observer = |event| {
        match event {
            LinkerProcessEvent::Starting(_) => canceller.cancel().unwrap(),
            LinkerProcessEvent::Finished(_) => finished = true,
        }
        Ok(())
    };
    let error = invoke_captured_tool(
        &tool,
        &["--ignored".into(), "native_capture_writer".into()],
        LinkControl {
            cancellation: Some(&mut cancellation),
            files: files.clone(),
            observer: Some(&mut observer),
        },
        |_| -> Result<(), LinkError> { panic!("cancelled tool entered completion") },
    )
    .unwrap_err();
    assert!(matches!(error.primary(), LinkError::Cancelled), "{error:?}");
    assert!(finished);
    assert!(!files.is_unknown());
    assert!(matches!(
        cancellation.admit_publication(),
        Err(LinkError::Cancelled)
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn non_utf8_response_file_name_survives_the_actual_command() {
    use std::os::unix::ffi::OsStringExt;
    // TMPDIR may require UTF-8 filenames. Linux tmpfs accepts arbitrary
    // filename bytes but may be mounted noexec, so keep the tool separate.
    let tools = jai_test_support::TestRoot::new("linker-native-response-tool");
    let root =
        jai_test_support::TestRoot::new_in(Path::new("/dev/shm"), "linker-native-response-path");
    let script = executable_script(
        &tools,
        "link-tool",
        r#"
        export LC_ALL=C
        case "$1" in
            @*"$(printf 'bad-\377-path')"*) test -f "${1#@}" || exit 29 ;;
            *) exit 30 ;;
        esac
        "#,
    );
    let output = root.join(OsString::from_vec(b"bad-\xff-path".to_vec()));
    std::fs::write(&output, []).unwrap();
    invoke_linker(
        &script,
        &output,
        &["x".repeat(RESPONSE_FILE_THRESHOLD).into()],
        &mut None,
    )
    .unwrap();
}
