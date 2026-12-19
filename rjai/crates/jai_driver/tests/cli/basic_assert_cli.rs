//! Basic assertion behavior on the installed compiler command.

use super::run_jai;

#[test]
fn default_basic_assert_formats_and_aborts_through_jai_run() {
    let output = run_jai(
        r#"#import "Basic";
main :: () {
    assert(false, "value %", 42);
    write_string("unreachable\n");
}
"#,
        "enabled",
    );
    assert!(!output.status.success(), "assertion must abort: {output:?}");
    assert!(
        output.stdout.is_empty(),
        "stdout={:?}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("assertion failed: false: value 42")
            && stderr.contains("  0: main (")
            && !stderr.contains("runtime crash"),
        "stderr={stderr}"
    );
    assert!(!stderr.contains("unreachable"), "stderr={stderr}");
}

#[test]
fn disabled_basic_assert_compiles_out_condition_through_jai_run() {
    let output = run_jai(
        r#"#import "Basic"()(ENABLE_ASSERT=false);
counter: s32 = 0;
bump :: () -> bool {
    counter += 1;
    return false;
}
main :: () {
    assert(bump(), "disabled assertion");
    if counter != 0 {
        write_string("side effect observed\n");
        exit(2);
    }
    write_string("continued\n");
}
"#,
        "disabled",
    );
    assert!(
        output.status.success(),
        "disabled assertion must continue: {output:?}"
    );
    assert_eq!(output.stdout, b"continued\n");
    assert!(
        output.stderr.is_empty(),
        "stderr={:?}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn named_disabled_basic_import_compiles_out_condition_through_jai_run() {
    let output = run_jai(
        r#"Basic :: #import "Basic"()(ENABLE_ASSERT=false);
counter: s32 = 0;
bump :: () -> bool {
    counter += 1;
    return false;
}
main :: () {
    Basic.assert(bump(), "named disabled assertion");
    if counter != 0 {
        write_string("side effect observed\n");
        Basic.exit(2);
    }
    write_string("named continued\n");
}
"#,
        "named-disabled",
    );
    assert!(
        output.status.success(),
        "named disabled assertion must continue: {output:?}"
    );
    assert_eq!(output.stdout, b"named continued\n");
    assert!(
        output.stderr.is_empty(),
        "stderr={:?}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn basic_assert_return7_baseline_remains_through_jai_run() {
    let output = run_jai(
        r#"#import "Basic";
main :: () -> s32 {
    assert(true);
    return 7;
}
"#,
        "return7",
    );
    assert_eq!(
        output.status.code(),
        Some(7),
        "return7 baseline failed: {output:?}"
    );
    assert!(
        output.stdout.is_empty(),
        "stdout={:?}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        output.stderr.is_empty(),
        "stderr={:?}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn basic_assert_custom_callback_retains_its_message_and_can_continue() {
    let output = run_jai(
        r#"#import "Basic";
resume :: (loc: Source_Code_Location, message: string) -> bool {
    write_string(message);
    return false;
}
empty :: () -> [] Any {
    write_string("evaluated|");
    values: [] Any;
    return values;
}
forward :: (args: ..Any) { assert(false, "v=%|", ..args); }
main :: () {
    context.assertion_failed = resume;
    assert(false, "100%|");
    assert(true, "skipped", ..empty());
    assert(false, "raw%|", ..empty());
    forward(42);
    assert(false, "named=%|", args = 61);
    write_string("continued");
}"#,
        "custom-assert",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        output.stdout,
        b"100%|evaluated|raw%|v=42|named=61|continued"
    );
    assert!(output.stderr.is_empty());
}
