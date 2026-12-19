use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::io::{self, Write};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use jai_comptime_protocol::{EffectError, EffectProvider, HostEffectRequest, HostEffectResult};

use super::output::write_output;
use super::*;

// CWD is process-global. Even unrelated output providers capture and restore it.
fn isolated_cwd(test: &str, check: impl FnOnce()) {
    const CHILD: &str = "JAI_VM_CWD_TEST";
    if std::env::var_os(CHILD).as_deref() == Some(std::ffi::OsStr::new(test)) {
        check();
        println!("cwd check completed");
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, test)
        .output()
        .unwrap();
    assert!(
        output.status.success()
            && String::from_utf8_lossy(&output.stdout).contains("cwd check completed"),
        "{output:?}"
    );
}

#[test]
fn shutdown_reports_when_original_working_directory_was_removed() {
    isolated_cwd(
        &jai_test_support::child_test_path!(
            shutdown_reports_when_original_working_directory_was_removed
        ),
        || {
            let current = std::env::current_dir().expect("initial working directory");
            let root = jai_test_support::TestRoot::new("effect-provider-cwd");
            let original = root.join("original");
            std::fs::create_dir(&original).expect("create original directory");
            std::env::set_current_dir(&original).expect("enter original directory");
            let mut provider = LocalEffectProvider::new(OutputPolicy::Allow);
            std::env::set_current_dir(&current).expect("leave original directory");
            std::fs::remove_dir(&original).expect("remove original directory");
            assert!(matches!(
                provider.shutdown(),
                Err(EffectError::Io { operation, .. }) if operation == "restore working directory"
            ));
            provider.original_working_directory = Ok(current);
        },
    );
}

#[test]
fn shutdown_restores_original_after_attempting_to_remove_current_directory() {
    isolated_cwd(
        &jai_test_support::child_test_path!(
            shutdown_restores_original_after_attempting_to_remove_current_directory
        ),
        || {
            let original = std::env::current_dir().expect("initial working directory");
            let root = jai_test_support::TestRoot::new("effect-provider-deleted-cwd");
            let temporary = root.join("temporary");
            std::fs::create_dir(&temporary).expect("create temporary directory");
            let mut provider = LocalEffectProvider::new(OutputPolicy::Allow);
            std::env::set_current_dir(&temporary).expect("enter temporary directory");
            #[cfg(unix)]
            std::fs::remove_dir(&temporary).expect("remove current directory");
            #[cfg(windows)]
            assert_eq!(
                std::fs::remove_dir(&temporary).unwrap_err().raw_os_error(),
                Some(windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION as i32)
            );
            provider.shutdown().expect("restore the original directory");
            assert_eq!(std::env::current_dir().unwrap(), original);
            #[cfg(windows)]
            std::fs::remove_dir(&temporary).expect("shutdown released the directory");
        },
    );
}

enum WriteStep {
    Accept(usize),
    Fail(io::ErrorKind),
    FailWith(io::Error),
    Panic,
}

#[derive(Debug)]
struct ErrorMarker(Arc<()>);

impl fmt::Display for ErrorMarker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("scripted writer error")
    }
}

impl Error for ErrorMarker {}

struct ScriptedWriter {
    steps: VecDeque<WriteStep>,
    accepted: Vec<u8>,
    writes: usize,
}

impl ScriptedWriter {
    fn new(steps: impl IntoIterator<Item = WriteStep>) -> Self {
        Self {
            steps: steps.into_iter().collect(),
            accepted: Vec::new(),
            writes: 0,
        }
    }
}

impl Write for ScriptedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.writes += 1;
        match self.steps.pop_front() {
            Some(WriteStep::Accept(limit)) => {
                let accepted = limit.min(bytes.len());
                self.accepted.extend_from_slice(&bytes[..accepted]);
                Ok(accepted)
            },
            Some(WriteStep::Fail(kind)) => Err(io::Error::from(kind)),
            Some(WriteStep::FailWith(error)) => Err(error),
            Some(WriteStep::Panic) => panic!("scripted writer panic"),
            None => {
                self.accepted.extend_from_slice(bytes);
                Ok(bytes.len())
            },
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn output_retries_short_writes_until_all_bytes_are_accepted() {
    let mut writer = ScriptedWriter::new([
        WriteStep::Accept(2),
        WriteStep::Accept(1),
        WriteStep::Accept(usize::MAX),
    ]);
    let mut closed = false;
    assert_eq!(
        write_output(&mut writer, b"short writes", &mut closed),
        Ok(())
    );
    assert_eq!(writer.accepted, b"short writes");
    assert_eq!(writer.writes, 3);
    assert!(!closed);
}

#[test]
fn output_retries_interrupted_write_before_success() {
    let mut writer = ScriptedWriter::new([
        WriteStep::Fail(io::ErrorKind::Interrupted),
        WriteStep::Accept(usize::MAX),
    ]);
    let mut closed = false;
    assert_eq!(write_output(&mut writer, b"retry", &mut closed), Ok(()));
    assert_eq!(writer.accepted, b"retry");
    assert_eq!(writer.writes, 2);
    assert!(!closed);
}

#[test]
fn output_write_zero_fails_without_closing_the_sink() {
    let mut writer = ScriptedWriter::new([WriteStep::Accept(0)]);
    let mut closed = false;
    assert!(matches!(
        write_output(&mut writer, b"not written", &mut closed),
        Err(EffectError::Io {
            operation: "output",
            ..
        })
    ));
    assert!(writer.accepted.is_empty());
    assert!(!closed);
}

#[test]
fn output_partial_broken_pipe_keeps_only_the_accepted_prefix_and_closes_sink() {
    let mut writer = ScriptedWriter::new([
        WriteStep::Accept(3),
        WriteStep::Fail(io::ErrorKind::BrokenPipe),
    ]);
    let mut closed = false;
    assert_eq!(write_output(&mut writer, b"abcdef", &mut closed), Ok(()));
    assert_eq!(writer.accepted, b"abc");
    assert!(closed);

    let writes_after_close = writer.writes;
    assert_eq!(write_output(&mut writer, b"later", &mut closed), Ok(()));
    assert_eq!(writer.writes, writes_after_close);
    assert_eq!(writer.accepted, b"abc");
}

#[test]
fn output_broken_pipe_before_progress_closes_sink_without_accepting_bytes() {
    let mut writer = ScriptedWriter::new([WriteStep::Fail(io::ErrorKind::BrokenPipe)]);
    let mut closed = false;
    assert_eq!(
        write_output(&mut writer, b"not accepted", &mut closed),
        Ok(())
    );
    assert!(writer.accepted.is_empty());
    assert!(closed);
    assert_eq!(writer.writes, 1);
}

#[test]
fn output_already_closed_does_not_write() {
    let mut writer = ScriptedWriter::new([WriteStep::Accept(usize::MAX)]);
    let mut closed = true;
    assert_eq!(write_output(&mut writer, b"closed", &mut closed), Ok(()));
    assert!(writer.accepted.is_empty());
    assert_eq!(writer.writes, 0);
}

#[test]
fn output_empty_payload_completes_without_a_write() {
    let mut writer = ScriptedWriter::new([]);
    let mut closed = false;
    assert_eq!(write_output(&mut writer, b"", &mut closed), Ok(()));
    assert!(writer.accepted.is_empty());
    assert_eq!(writer.writes, 0);
    assert!(!closed);
}

#[test]
fn output_other_io_error_does_not_close_the_sink() {
    let mut writer = ScriptedWriter::new([WriteStep::Fail(io::ErrorKind::PermissionDenied)]);
    let mut closed = false;
    assert!(
        matches!(write_output(&mut writer, b"denied", &mut closed), Err(EffectError::Io { operation, source }) if operation == "output" && source.kind() == io::ErrorKind::PermissionDenied)
    );
    assert!(writer.accepted.is_empty());
    assert!(!closed);
}

#[test]
fn output_unwinds_after_accepted_bytes_without_rewriting_them() {
    let mut writer = ScriptedWriter::new([WriteStep::Accept(2), WriteStep::Panic]);
    let mut closed = false;
    let unwind = std::panic::catch_unwind(AssertUnwindSafe(|| {
        write_output(&mut writer, b"panic", &mut closed)
    }));
    assert!(unwind.is_err());
    assert_eq!(writer.accepted, b"pa");
    assert!(!closed);
}

#[test]
fn output_error_retains_original_io_error_identity_after_partial_progress() {
    let identity = Arc::new(());
    let mut writer = ScriptedWriter::new([
        WriteStep::Accept(2),
        WriteStep::FailWith(io::Error::new(
            io::ErrorKind::PermissionDenied,
            ErrorMarker(identity.clone()),
        )),
    ]);
    let mut closed = false;
    let error = write_output(&mut writer, b"partial", &mut closed).unwrap_err();
    assert_eq!(writer.accepted, b"pa");
    assert!(!closed);

    let source = Error::source(&error).expect("output error retains its source");
    let source = source
        .downcast_ref::<io::Error>()
        .expect("output source is the original io::Error");
    assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
    let marker = source
        .get_ref()
        .and_then(|source| source.downcast_ref::<ErrorMarker>())
        .expect("original io::Error retains its payload");
    assert!(Arc::ptr_eq(&identity, &marker.0));

    let logged = error.clone();
    assert_eq!(error, logged);
    assert!(std::ptr::eq(
        Error::source(&logged)
            .and_then(|source| source.downcast_ref::<io::Error>())
            .expect("the cloned error retains the same source"),
        source
    ));
}

fn began(
    provider: &mut LocalEffectProvider,
    request: HostEffectRequest,
) -> (Result<HostEffectResult, EffectError>, usize) {
    let mut count = 0;
    let result = EffectProvider::perform(provider, request, &mut || count += 1);
    (result, count)
}

#[test]
fn effect_begin_follows_validation_and_mutation_boundary() {
    let mut provider = LocalEffectProvider::new(OutputPolicy::Deny);
    assert_eq!(
        began(&mut provider, HostEffectRequest::Output {
            bytes: b"denied".to_vec(),
            error: false
        })
        .1,
        0
    );

    let mut provider = LocalEffectProvider::new(OutputPolicy::Allow);
    assert_eq!(
        began(&mut provider, HostEffectRequest::Output {
            bytes: Vec::new(),
            error: false
        })
        .1,
        1
    );
}

#[test]
fn output_deny_policy_is_logged_without_emitting() {
    let mut provider = LocalEffectProvider::new(OutputPolicy::Deny);
    assert!(matches!(
        provider.perform(HostEffectRequest::Output {
            bytes: b"not emitted".to_vec(),
            error: false
        }),
        Err(EffectError::Denied {
            operation: "output",
        })
    ));
    assert_eq!(provider.log().records().len(), 1);
}
