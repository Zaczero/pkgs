//! Storage lifetime boundaries exercised by compile-time calls.

use std::fs;
use std::path::PathBuf;

use jai_session::{SessionConfig, check_entry};

struct Source(PathBuf);

impl Source {
    fn new(name: &str, body: &str) -> Self {
        let scratch =
            std::env::temp_dir().join(format!("jai-ctfe-storage-{}-{name}", std::process::id()));
        fs::create_dir(&scratch).unwrap();
        let source = Self(scratch);
        fs::write(source.entry(), body).unwrap();
        source
    }

    fn entry(&self) -> PathBuf {
        self.0.join("main.jai")
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0)
            && !std::thread::panicking()
        {
            panic!("{}: {error}", self.0.display());
        }
    }
}

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

const POINTER_ITERATION: &str =
    include_str!("../../../jai_driver/tests/fixtures/pointer_iteration.jai");

#[test]
fn returning_an_aggregate_iterators_field_borrows_the_callers_slot() {
    let body = POINTER_ITERATION.replace("for * entries", "for entries");
    let source = Source::new("borrowed-iteration", &body);
    let checked = check_entry(&source.entry(), &SessionConfig::default()).unwrap();
    assert!(
        checked.diagnostics().is_empty(),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn returning_a_field_of_an_explicit_iteration_copy_expires_on_return() {
    let body = POINTER_ITERATION.replace("return *it.value;", "copy := it.*; return *copy.value;");
    let source = Source::new("value-iteration", &body);
    let checked = check_entry(&source.entry(), &SessionConfig::default()).unwrap();
    let [warning, diagnostic] = checked.diagnostics() else {
        panic!(
            "expected an escape warning and a CTFE fault: {:?}",
            checked.diagnostics()
        );
    };
    assert_eq!(warning.code, "return_local_address");
    assert_eq!(warning.severity, jai_core::DiagSeverity::Warning);
    assert_eq!(diagnostic.severity, jai_core::DiagSeverity::Error);
    assert_eq!(diagnostic.code, "CTFE");
    assert_eq!(
        diagnostic.message,
        "a memory reference names expired storage"
    );
}

#[test]
fn heap_backed_string_and_aggregate_survive_ctfe_frame_returns() {
    let source = Source::new(
        "heap-returns",
        r#"
#import "Basic";
Payload :: struct { text: string; numbers: [] s32; }
make_text :: (n: s32) -> string { return sprint("value=%", n); }
make_payload :: (n: s32) -> *Payload {
    result := cast(*Payload) alloc(size_of(Payload));
    result.text = make_text(n + 1);
    result.numbers.count = 2;
    result.numbers.data = cast(*s32) alloc(2 * size_of(s32));
    result.numbers[0] = n;
    result.numbers[1] = n + 1;
    return result;
}
probe :: () -> string {
    result := make_payload(41);
    defer free(result);
    defer free(result.numbers.data);
    if result.numbers.count != 2 || result.numbers[0] != 41 || result.numbers[1] != 42
        return "wrong array";
    return result.text;
}
observed :: #run probe();
#assert observed == "value=42";
"#,
    );
    let options = SessionConfig {
        module_dirs: vec![repo().join("modules")],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source.entry(), &options).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn run_releases_unclosed_channels_without_resetting_globals() {
    let source = Source::new(
        "channel-owner",
        &r#"
C :: #import "Shared_Memory_Channel";
saved: u64;
listen :: (prior: u64) -> u64 {
    if prior != saved return 0;
    ok, listener := C.reader_create_channel("jai-run-PID", 4096);
    if !ok return 0;
    // Deliberately omit reader_release_channel. A second entry must be
    // able to bind while the same compilation and globals remain live.
    saved = listener.transport.owner;
    return saved;
}
first :: #run listen(0);
second :: #run listen(first);
#assert first != 0 && second != 0 && first != second;
"#
        .replace("PID", &std::process::id().to_string()),
    );
    let options = SessionConfig {
        module_dirs: vec![repo().join("modules")],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source.entry(), &options).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}
