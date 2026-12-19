//! Scratch evaluation owns stdout; no physical entry or output artifact.
use super::*;

#[test]
fn evaluates_once_with_basic_and_target_declarations() {
    let root = TestRoot::new("eval");
    let out = jai(&root, &[
        "eval",
        "-i",
        "Math",
        "sin(PI / 4)",
        "--target",
        "wasm64",
    ]);
    assert_success(&out);
    assert_eq!(out.stdout, b"0.707107  (float32)\n");
    assert!(out.stderr.is_empty());
    assert_eq!(fs::read_dir(root.join(".")).unwrap().count(), 0);

    fs::write(
        root.join("my code.jai"),
        r#"once :: () -> CPU_Tag { print("cpu: "); return CPU; }"#,
    )
    .unwrap();
    let out = jai(&root, &[
        "eval",
        "--load",
        "my code.jai",
        "--target",
        "linux-arm64",
        "once()",
    ]);
    assert_success(&out);
    assert_eq!(out.stdout, b"cpu: ARM64  (CPU_Tag)\n");
    assert!(out.stderr.is_empty());
}

#[test]
fn separates_statements_from_expressions() {
    let root = TestRoot::new("eval-statements");
    for (text, expected) in [
        ("-42", "-42  (s64)\n"),
        (
            "    #location",
            "{\"<eval>\", 1, 5}  (Source_Code_Location)\n",
        ),
        ("[3]int.[1,2,3]", "[1, 2, 3]  ([3] s64)\n"),
        (r#"x := 7; print("%", x); // done"#, "7"),
        (r#"for 1..3 { print("%", it); }"#, "123"),
        (r#"{ print("ok"); }"#, "ok"),
    ] {
        let out = jai(&root, &["eval", text]);
        assert_success(&out);
        assert_eq!(out.stdout, expected.as_bytes());
    }
}

#[test]
fn reports_only_the_user_text_and_rejects_bad_usage_before_effects() {
    let root = TestRoot::new("eval-errors");
    for (text, location) in [("1 + nope", "1,5"), ("x := 1;\n  nope();", "2,3")] {
        let out = jai(&root, &["eval", "--no-color", text]);
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stdout.is_empty());
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(
            stderr.contains(&format!("<eval>:{location}: Error:")),
            "{stderr}"
        );
        assert!(
            stderr.contains(text.lines().last().unwrap()) && !stderr.contains("#run"),
            "{stderr}"
        );
    }
    let inserted = jai(&root, &["eval", r#"#insert "nope""#, "--no-color"]);
    let stderr = String::from_utf8(inserted.stderr).unwrap();
    assert!(
        stderr.contains("<eval>:1,1: Note:") && !stderr.contains("#run"),
        "{stderr}"
    );
    let invalid = jai(&root, &["eval", "\"abc", "--no-color"]);
    let stderr = String::from_utf8(invalid.stderr).unwrap();
    assert_eq!(stderr.matches("Error:").count(), 1, "{stderr}");
    let missing = jai(&root, &["eval", "-i", "AbsentModule", "exit(0);"]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&missing.stderr).contains("AbsentModule"));
    for args in [
        vec!["eval"],
        vec!["eval", "1", "2"],
        vec!["eval", "exit(8);", "--load"],
        vec!["eval", "exit(8);", "--diagnostics-jsonl-v1"],
        vec!["eval", "exit(8);", "-o", "app"],
    ] {
        let out = jai(&root, &args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(out.stdout.is_empty());
    }
}

#[test]
fn lex_failure_does_not_open_a_trace() {
    let root = TestRoot::new("eval-trace");
    let out = jai(&root, &["eval", "\"unterminated", "--trace", "out.json"]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(stderr.matches("Error:").count(), 1, "{stderr}");
    assert!(!root.join("out.json").try_exists().unwrap());
}

#[test]
fn guest_exit_preserves_projected_warnings() {
    let root = TestRoot::new("eval-exit");
    fs::write(
        root.join("old.jai"),
        r#"old :: (x: int) #no_context #deprecated "use new" {}"#,
    )
    .unwrap();
    let out = jai(&root, &[
        "eval",
        "--load",
        "old.jai",
        "old(1); exit(17);",
        "--no-color",
    ]);
    assert_eq!(out.status.code(), Some(17), "{out:?}");
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("<eval>:1,1: Warning:") && !stderr.contains("#run"),
        "{stderr}"
    );
}

#[test]
fn user_print_cannot_replace_the_expression_printer() {
    let root = TestRoot::new("eval-print");
    fs::write(
        root.join("print.jai"),
        "print :: (fmt: string, value: int, t: Type) { exit(17); } x :: 42;",
    )
    .unwrap();
    let out = jai(&root, &["eval", "--load", "print.jai", "-x"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"-42  (s64)\n");
}

#[test]
fn malformed_eval_options_are_not_expressions() {
    let root = TestRoot::new("eval-options");
    for (args, message) in [
        (&["eval", "1 + 2", "-x"][..], "unknown option `-x`"),
        (&["eval", "-target=wasm64", "1"][..], "use `-target wasm64`"),
        (&["eval", "-target=wasm64"][..], "use `-target wasm64`"),
    ] {
        let out = jai(&root, args);
        assert_eq!(out.status.code(), Some(2), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(message),
            "{out:?}"
        );
    }
}
