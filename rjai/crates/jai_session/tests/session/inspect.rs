use jai_session::{Inspection, inspect};

use super::*;

fn report(source: &str, view: Inspection<'_>, ok: bool) -> String {
    let scratch = Scratch::new();
    let path = scratch.file("view.jai", source);
    let config = stock_metaprogram_config();
    let (out, checked) = inspect(&path, &config, view).unwrap();
    assert_eq!(checked.is_ok(), ok, "{:?}", checked.diagnostics());
    String::from_utf8(out).unwrap()
}

#[test]
fn layout_accounts_for_holes_overlaps_and_context() {
    let out = report(
        "Data :: struct { a:u8; b:u64; c:u8; }\nEither :: union { a:u64; b:u8; }",
        Inspection::Layout(None),
        true,
    );
    assert!(
        out.contains("size 24  align 8") && out.contains("saves 8 bytes"),
        "{out}"
    );
    assert_eq!(out.matches("padding").count(), 2, "{out}");
    let out = report(
        "#add_context tag: s64;",
        Inspection::Layout(Some("Context")),
        true,
    );
    assert!(
        out.contains("Context_Base")
            && out.contains("tag: ")
            && out.contains("#add_context")
            && out.contains("view.jai:1,"),
        "{out}"
    );
}

#[test]
fn generated_errors_do_not_hide_the_text() {
    let out = report(r#"#insert "value : Missing;";"#, Inspection::Expand, false);
    assert!(
        out.contains("view.jai:1,") && out.contains("#insert") && out.contains("value : Missing;"),
        "{out}"
    );
}

#[test]
fn concrete_bindings() {
    let out = report(
        "id :: (x:$T) -> T { return x; }\nmain :: () { n := id(1); }",
        Inspection::Expand,
        true,
    );
    assert!(
        out.contains("view.jai:1,") && out.contains("procedure id (`$T = s64`)"),
        "{out}"
    );
}

#[test]
fn added_build_string_has_call_site_on_failure() {
    let out = report(
        r##"#import "Compiler";
#run { add_build_string("broken : Missing;"); }
"##,
        Inspection::Expand,
        false,
    );
    assert!(
        out.contains("view.jai:2,")
            && out.contains("add_build_string")
            && out.contains("broken : Missing;"),
        "{out}"
    );
}

#[test]
fn admitted_payload_survives_child_destruction() {
    let out = report(
        r##"#import "Compiler";
#run {
    child := compiler_create_workspace();
    add_build_string("gone :: 11;", child);
    compiler_destroy_workspace(child);
}
"##,
        Inspection::Expand,
        true,
    );
    assert_eq!(out.matches("gone :: 11;").count(), 1, "{out}");
}

#[test]
fn no_reorder_for_layout_sensitive_types() {
    let out = report(
        "Packet :: struct { a:u8; b:u64; c:u8; }\np:Packet;\nAlias :: struct { a:u8; b:u64; c:u8; #overlay(a) v:u8; }",
        Inspection::Layout(None),
        true,
    );
    assert!(
        out.contains("Packet") && out.contains("Alias") && !out.contains("saves"),
        "{out}"
    );
}

#[test]
fn layout_counts_canonical_identifiers_but_not_comments_or_strings() {
    let source = r#"
Used_Plain :: struct { a:u8; b:u64; c:u8; }
used_plain: Used\    _Plain;
Used\    _Escaped :: struct { a:u8; b:u64; c:u8; }
used_escaped: Used_Escaped;
Unused\    _Escaped :: struct { a:u8; b:u64; c:u8; }
Unused_Plain :: struct { a:u8; b:u64; c:u8; }
// Unused_Plain is not a reference.
text :: "Unused_Plain";
"#;
    for (name, hint) in [
        ("Used_Plain", false),
        ("Used_Escaped", false),
        ("Unused_Escaped", true),
        ("Unused_Plain", true),
    ] {
        let out = report(source, Inspection::Layout(Some(name)), true);
        assert_eq!(out.contains("saves 8 bytes"), hint, "{out}");
    }
}

#[test]
fn generic_layout_and_crossing_are_concrete() {
    let out = report(
        "Packet :: struct(N: int) { bytes:[N]u8; }\np:Packet(80);",
        Inspection::Layout(Some("Packet")),
        true,
    );
    assert!(
        out.contains("Packet(80)") && out.contains("size 80") && out.contains("[line 0..1]"),
        "{out}"
    );
}

#[test]
fn inferred_struct_constant_width_distinguishes_inspection_names() {
    let source = r#"
Stamp :: struct(K: $S) { value: S; }
narrow: Stamp(cast(s16) 18);
wide: Stamp(cast(s64) 18);
"#;
    let expansions = report(source, Inspection::Expand, true);
    let layouts = report(source, Inspection::Layout(Some("Stamp")), true);
    for label in ["Stamp(cast(s16) 18)", "Stamp(cast(s64) 18)"] {
        let expansion_suffix = format!(": type {label}");
        let layout_prefix = format!("{label}  ");
        assert!(
            expansions
                .lines()
                .any(|line| line.ends_with(&expansion_suffix)),
            "{expansions}"
        );
        assert!(
            layouts.lines().any(|line| line.starts_with(&layout_prefix)),
            "{layouts}"
        );
    }
}
