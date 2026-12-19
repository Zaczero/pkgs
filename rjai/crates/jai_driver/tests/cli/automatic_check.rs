//! Automatic Check observes only the invocation program. Explicit plugin
//! options and custom build files keep control of their own subscriptions.
use super::*;

const PROGRAM: &str = r#"
#import "Basic";
sink :: (fmt: string, args: ..Any, log := false) {} @PrintLike
Bits :: enum_flags { NONE :: 0; A; }
fixed :: (fmt:string) {} @PrintLike
fixed_call :: () { fixed("%"); }
hex :: () { sink("\x25"); }
named :: () { sink(fmt = "%3", log = true); }
bad :: () { sink("%3", 1, log = true); }
escaped :: () { sink("\\%"); }
clean :: () { sink("%", 1, log = true); }
missing :: () {
    #if false { push_context,unknown context { sink("%"); } }
    sink("%");
}
extra :: () { sink("literal", 1); }
flags :: () {
    bits := Bits.A;
    other := bits & .NONE;
    if bits & .NONE sink("never");
    while Bits.NONE & bits break;
}
main :: () {
    hex(); named(); fixed_call(); bad(); escaped(); clean(); missing(); extra(); flags();
    if true defer sink("ok");
    print("Hello\n");
}
"#;

#[test]
fn direct_and_default_metaprogram_report_the_same_sites_once() {
    let root = TestRoot::new("check-equivalence");
    fs::write(root.join("main.jai"), PROGRAM).unwrap();
    let warnings = |args: &[&str]| {
        let output = jai(&root, args);
        assert_success(&output);
        if args[0] == "run" {
            assert_eq!(output.stdout, b"Hello\n");
        }
        String::from_utf8(output.stderr).unwrap()
    };
    let expected = warnings(&["check", "main.jai", "-quiet", "-no_color"]);
    assert!(!root.join("main").try_exists().unwrap());
    assert_eq!(expected.matches("[format_string]").count(), 5, "{expected}");
    assert!(expected.contains("[immediate_defer]"));
    assert!(expected.contains("[enum_flags_zero_mask]"));
    for args in [
        &["build", "main.jai", "-quiet", "-no_color", "+Check"][..],
        &[
            "build",
            "main.jai",
            "-quiet",
            "-no_color",
            "-add",
            "X :: 2;",
        ],
        &[
            "run",
            "main.jai",
            "-quiet",
            "-no_color",
            "-no_check_bindings",
        ],
        &["check", "main.jai", "-no_color", "--target", "wasm64"],
        &["check", "main.jai", "-no_color", "--target", "linux-arm64"],
    ] {
        assert_eq!(warnings(args), expected, "{args:?}");
    }
}

#[test]
fn literal_format_indices_saturate_without_wrapping() {
    let root = TestRoot::new("format-index");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
main :: () {
    print("%18446744073709551616", "one");
    print("%9223372036854775808", "one");
    print("%0:%000:%02", "one", "two");
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["check", "main.jai", "-no_color"]);
    assert_success(&out);
    let text = String::from_utf8_lossy(&out.stderr);
    assert_eq!(text.matches("[format_string]").count(), 2, "{text}");
    assert_eq!(
        text.matches("references argument 9223372036854775807, but only 1 supplied")
            .count(),
        2,
        "{text}"
    );
}

#[test]
fn raised_check_blocks_delivery_unless_automatic_check_is_disabled() {
    let root = TestRoot::new("check-error");
    fs::write(
        root.join("main.jai"),
        r#"sink :: (fmt:string, args:..Any) {} @PrintLike
main :: () {sink("%");}"#,
    )
    .unwrap();
    for mode in ["check", "build", "run"] {
        let out = jai(&root, &[
            mode,
            "main.jai",
            "-check",
            "format_string=error",
            "-quiet",
        ]);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr)
                .contains("Error: sink requires 1 argument, got 0 [format_string]")
        );
        assert!(!root.join("main").try_exists().unwrap());
    }
    let out = jai(&root, &[
        "check",
        "main.jai",
        "--diagnostics-jsonl-v1",
        "-quiet",
    ]);
    assert_success(&out);
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(
        text.contains(
            r#""severity":"warning","message":"sink requires 1 argument, got 0 [format_string]"#
        ),
        "{text}"
    );
    let out = jai(&root, &[
        "run",
        "main.jai",
        "-no_check",
        "-check",
        "format_string=error",
        "-quiet",
    ]);
    assert_success(&out);
    assert!(out.stderr.is_empty());
}

#[test]
fn automatic_check_observes_overrides_but_does_not_inherit_target_basic() {
    let root = TestRoot::new("check-modules");
    fs::write(
        root.join("main.jai"),
        r#"sink :: (fmt:string, args:..Any) {} @PrintLike
main :: () {sink("%");}"#,
    )
    .unwrap();
    fs::create_dir(root.join("mods")).unwrap();
    for name in ["Basic.jai", "Compiler.jai"] {
        fs::write(root.join("mods").join(name), "X :: 1;").unwrap();
    }
    let out = jai(&root, &["check", "main.jai", "-import_dir", "mods"]);
    assert_success(&out);
    assert!(String::from_utf8_lossy(&out.stderr).contains("[format_string]"));
    fs::write(
        root.join("mods/Check.jai"),
        r#"
#import "Compiler";
check_options :: (w: Workspace) -> bool {return true;}
check_intercept_flags :: (w: Workspace, flag: *bool) -> Intercept_Flags {return .BATCH_TYPECHECKED;}
check_message :: (w: Workspace, flag: *bool, m: *Message) {
    if m.kind == .TYPECHECKED {
        typed := cast(*Message_Typechecked)m;
        compiler_report("custom checker",make_location(typed.all[0].expression),mode=.WARNING);
    }
}
"#,
    )
    .unwrap();
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    let out = jai(&root, &["check", "main.jai", "-import_dir", "mods"]);
    assert_success(&out);
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("custom checker"),
        "{out:?}"
    );
    let out = jai(&root, &[
        "check",
        "main.jai",
        "-import_dir",
        "mods",
        "-no_check",
    ]);
    assert_success(&out);
    assert!(out.stderr.is_empty());
}

#[test]
fn build_files_own_their_child_check_policy() {
    let root = TestRoot::new("check-build-file");
    fs::write(
        root.join("build.jai"),
        r#"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    if compiler_get_check_mode(w,"format_string") != .ERROR compiler_report("missing child policy");
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o,w);
    add_build_file("main.jai",w);
}
"#,
    )
    .unwrap();
    fs::write(root.join("main.jai"), PROGRAM).unwrap();
    for args in [&["build", "build.jai"][..], &["meta", "build.jai"], &[
        "build",
        "main.jai",
        "-meta",
        "./build.jai",
    ]] {
        let out = jai(
            &root,
            &[args, &["-check", "format_string=error", "-quiet"]].concat(),
        );
        assert_success(&out);
        assert!(out.stderr.is_empty(), "{out:?}");
    }
}

#[test]
fn broken_observer_cannot_silently_bypass_an_error_policy() {
    let root = TestRoot::new("broken-observer");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("modules/Check.jai"), "invalid ???;").unwrap();
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    let out = jai(&root, &[
        "check",
        "main.jai",
        "-check",
        "format_string=error",
    ]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("automatic Check failed"));
    let out = jai(&root, &["check", "main.jai"]);
    assert_success(&out);
    assert!(String::from_utf8_lossy(&out.stderr).contains("automatic Check failed"));
    let out = jai(&root, &["check", "main.jai", "-no_check"]);
    assert_success(&out);
    assert!(out.stderr.is_empty());
}

#[test]
fn bad_check_hook_names_the_interface_instead_of_the_generated_caller() {
    let root = TestRoot::new("check-hook");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(
        root.join("modules/Check.jai"),
        r#"
#import "Compiler";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin { return *state; }
plugin_intercept_flags :: (p: *Metaprogram_Plugin) -> string { return ""; }
"#,
    )
    .unwrap();
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    let prefix = &[
        "build",
        "main.jai",
        "--diagnostics-jsonl-v1",
        "-check",
        "format_string=error",
    ][..];
    for tail in [&[][..], &["-add", "x :: 1;"], &["+Check"]] {
        let out = jai(&root, &[prefix, tail].concat());
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(
            text.contains("Check.plugin_intercept_flags")
                && text.contains("string")
                && text.contains("Intercept_Flags")
                && !text.contains("<plugins>")
                && !text.contains("<default build>")
                && !text.contains("<automatic Check>")
                && !text.contains("<build-string>"),
            "{text}"
        );
    }
}

#[test]
fn check_reports_keep_loaded_files_and_generated_origins() {
    let root = TestRoot::new("check-origins");
    fs::write(root.join("load.jai"), r#"loaded :: () {sink("%3",1);}"#).unwrap();
    fs::write(
        root.join("main.jai"),
        r#"#load "load.jai";
#insert "generated :: () {sink(\"%\");}";
sink :: (fmt:string, args:..Any) {} @PrintLike
main :: () {generated();loaded();}"#,
    )
    .unwrap();
    let output = jai(&root, &["check", "main.jai", "--diagnostics-jsonl-v1"]);
    assert_success(&output);
    let items: Vec<serde_json::Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let sites: Vec<_> = items
        .iter()
        .filter(|r| r["record_type"] == "diagnostic")
        .map(|diag| {
            let source = items
                .iter()
                .find(|r| r["reference"] == diag["source_ref"])
                .unwrap();
            assert_eq!(source["file"], diag["file"]);
            (
                source["path"].as_str().unwrap(),
                diag["message"].as_str().unwrap(),
            )
        })
        .collect();
    assert!(
        sites
            .iter()
            .any(|(path, msg)| path.ends_with("load.jai") && msg.contains("references argument 3"))
    );
    assert!(
        sites
            .iter()
            .any(|(path, msg)| path.ends_with("main.jai") && msg.contains("generated by #insert"))
    );
    assert!(
        sites
            .iter()
            .any(|(path, msg)| path.contains("<insert-") && msg.contains("requires 1 argument"))
    );
}

#[test]
fn promoted_check_stops_plugin_publication_and_autorun() {
    let root = TestRoot::new("check-no-launch");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
sink :: (fmt:string,args:..Any){} @PrintLike
main :: () {sink("%");print("ran!\n");}"#,
    )
    .unwrap();
    let rejected = |tail: &[&str]| {
        let output = jai(
            &root,
            &[
                &[
                    "build",
                    "main.jai",
                    "-quiet",
                    "-check",
                    "format_string=error",
                ][..],
                tail,
            ]
            .concat(),
        );
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("[format_string]"));
        assert!(output.stdout.is_empty(), "{output:?}");
    };
    rejected(&["+Autorun"]);
    assert!(!root.join("main").try_exists().unwrap());
    fs::write(root.join("main"), b"prior").unwrap();
    for tail in [&["+Check"][..], &["-add", "X :: 2;"], &[
        "-meta",
        "Default_Metaprogram",
    ]] {
        rejected(tail);
        assert_eq!(fs::read(root.join("main")).unwrap(), b"prior");
    }
    let out = jai(&root, &["build", "main.jai", "-quiet", "+Autorun"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"ran!\n");
    assert!(String::from_utf8_lossy(&out.stderr).contains("[format_string]"));
}

#[test]
fn automatic_check_does_not_subscribe_other_plugins_to_typechecked() {
    let root = TestRoot::new("check-subscriptions");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("modules/Lib.jai"), "f :: () {}").unwrap();
    fs::write(
        root.join("main.jai"),
        r#"
#import "Lib";
sink :: (fmt:string,args:..Any) {} @PrintLike
main :: () { f(); sink("%"); }
"#,
    )
    .unwrap();
    fs::write(
        root.join("modules/Audit.jai"),
        r#"
#import "Compiler";
#import "Basic";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {state.message=observe; return *state;}
observe :: (p:*Metaprogram_Plugin, m:*Message) {
    if m.kind == .TYPECHECKED compiler_report("unexpected typed message");
    if m.kind == .COMPLETE print("complete\n");
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["build", "main.jai", "-quiet", "+Audit"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"complete\n");
    assert!(String::from_utf8_lossy(&out.stderr).contains("[format_string]"));
}

#[test]
fn replacement_check_selects_live_headers_structs_and_imports() {
    let root = TestRoot::new("check-live");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("modules/Lib.jai"), "f :: () {}").unwrap();
    fs::write(
        root.join("main.jai"),
        r#"
#import "Lib";
Shape :: struct { a:int; }
main :: () { x: Shape; f(); }
"#,
    )
    .unwrap();
    let check = r#"
#import "Basic";
#import "Compiler";
check_options :: (w:Workspace) -> bool {return true;}
check_intercept_flags :: (w:Workspace,c:*bool) -> Intercept_Flags {return .SKIP_PROCEDURE_BODIES;}
check_message :: (w:Workspace,c:*bool,m:*Message) {
    if m.kind == .IMPORT && (cast(*Message_Import)m).module_name == "Lib" print("import Lib\n");
    if m.kind != .TYPECHECKED return;
    tc := cast(*Message_Typechecked)m;
    for h:tc.procedure_headers if h.expression.name == "main" || h.expression.name == "f" print("header %\n",h.expression.name);
    if tc.structs.count != 0 print("struct\n");
    if tc.procedure_bodies.count != 0 print("unexpected body\n");
}
"#;
    for (flags, imports) in [
        (".SKIP_PROCEDURE_BODIES", true),
        (
            "Intercept_Flags.SKIP_PROCEDURE_BODIES | .SKIP_IMPORTS",
            false,
        ),
    ] {
        fs::write(
            root.join("modules/Check.jai"),
            check.replace(".SKIP_PROCEDURE_BODIES", flags),
        )
        .unwrap();
        for mode in ["check", "build"] {
            let out = jai(&root, &[mode, "main.jai", "-quiet"]);
            assert_success(&out);
            let text = String::from_utf8(out.stdout).unwrap();
            assert!(
                text.contains("header main")
                    && text.contains("struct")
                    && text.contains("import Lib"),
                "{text}"
            );
            assert_eq!(text.contains("header f"), imports, "{text}");
            assert!(!text.contains("unexpected body"), "{text}");
        }
    }
}

#[test]
fn shared_check_preserves_the_requested_header_stream() {
    let root = TestRoot::new("check-headers");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("modules/Lib.jai"), "f :: () {}").unwrap();
    fs::write(
        root.join("main.jai"),
        r#"
#import "Lib";
sink :: (fmt:string,args:..Any) {} @PrintLike
main :: () { f(); sink("%"); }
"#,
    )
    .unwrap();
    fs::write(root.join("modules/Headers.jai"),r#"
#import "Compiler";
#import "Basic";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {state.message=observe; state.before_intercept=headers; return *state;}
headers :: (p:*Metaprogram_Plugin, flags:*Intercept_Flags) {
    flags.* = .SKIP_PROCEDURE_BODIES | .SKIP_IMPORTS | .SKIP_OTHERS | .SKIP_STRUCTS;
}
observe :: (p:*Metaprogram_Plugin, m:*Message) {
    if m.kind != .TYPECHECKED return;
    tc := cast(*Message_Typechecked)m;
    if tc.procedure_headers.count != 1 compiler_report("expected one header");
    if tc.procedure_headers[0].expression.name == "main" print("main\n");
    if tc.procedure_headers[0].expression.name == "f" compiler_report("unexpected imported header");
}
"#).unwrap();
    let out = jai(&root, &["build", "main.jai", "-quiet", "+Headers"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"main\n");
    assert!(String::from_utf8_lossy(&out.stderr).contains("[format_string]"));
}

#[test]
fn positional_notes_do_not_move_to_a_different_formal() {
    let root = TestRoot::new("projected-notes");
    fs::write(
        root.join("main.jai"),
        r#"sink :: ($$label: string, $$fmt: string, args: ..Any) {} @PrintLike
plain :: (label: string, fmt: string, tag: int, args: ..Any) {} @PrintLike
fixed :: #bake_arguments plain(fmt="");
chained :: #bake_arguments fixed(tag=1);
kept :: #bake_arguments plain(label="", tag=1);
release :: ($$memory: string, $$label: string) {} @Free
fixed_memory :: #bake_arguments release(memory="");
temporary :: () -> string { return ""; } @TemporaryStorage
main :: () {
    sample: string = "";
    captured :: #procedure_of_call(sink(sample, ""));
    retained :: #procedure_of_call(sink("", sample));
    captured("%4");
    retained("%2");
    chained("%5");
    kept("%3");
    sink("label", "%6");
    label :: #procedure_of_call(release("", sample));
    memory :: #procedure_of_call(release(sample, ""));
    label(temporary());
    fixed_memory(temporary());
    memory(temporary());
}
"#,
    )
    .unwrap();
    for args in [&["check", "main.jai", "-no_color"][..], &[
        "build",
        "main.jai",
        "-no_color",
        "+Check",
    ]] {
        let out = jai(&root, args);
        assert_success(&out);
        let text = String::from_utf8_lossy(&out.stderr);
        assert_eq!(text.matches("[format_string]").count(), 3, "{text}");
        for index in [2, 3, 6] {
            assert!(
                text.contains(&format!("references argument {index},")),
                "{text}"
            );
        }
        assert_eq!(text.matches("[temp_storage_misuse]").count(), 1, "{text}");
        assert!(text.contains("main.jai:22,"), "{text}");
    }
}

#[test]
fn specialized_bodies_report_each_authored_site_once() {
    let root = TestRoot::new("check-specializations");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
sink :: (fmt: string, args: ..Any) {} @PrintLike
debug :: (x: $T) {
    sink("%3", x);
    if true defer sink("ok");
    left(x, "%5", x);
    right(x, "%6", x);
}
left :: (x: int, fmt: string, args: ..Any) {} @PrintLike
left :: (x: string, fmt: string, args: ..Any) {}
right :: (x: int, fmt: string, args: ..Any) {}
right :: (x: string, fmt: string, args: ..Any) {} @PrintLike
quiet :: (x: $T) { sink("%4", x); } @NoCheck
main :: () { debug(1); debug("text"); quiet(1); }
"#,
    )
    .unwrap();
    for args in [&["check", "main.jai", "-no_color"][..], &[
        "build",
        "main.jai",
        "-no_color",
        "+Check",
    ]] {
        let out = jai(&root, args);
        assert_success(&out);
        let text = String::from_utf8_lossy(&out.stderr);
        assert_eq!(text.matches("[format_string]").count(), 3, "{text}");
        assert_eq!(text.matches("[immediate_defer]").count(), 1, "{text}");
        for site in ["4,10", "5,13", "6,13", "7,14"] {
            assert!(text.contains(&format!("main.jai:{site}:")), "{text}");
        }
    }
}

#[test]
fn specialized_bodies_require_explicit_inspection_interest() {
    let root = TestRoot::new("check-specialized-intercept");
    fs::write(
        root.join("build.jai"),
        r##"
#import "Compiler";
inspect :: (flags: Intercept_Flags, expected: int) {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    compiler_begin_intercept(w, flags | .SKIP_IMPORTS | .BATCH_TYPECHECKED);
    add_build_string(#string CODE
f :: (x: $T) {}
main :: () { f(1); f(true); f(2); }
CODE
    , w);
    count := 0;
    while true {
        m := compiler_wait_for_message();
        if m.kind == .COMPLETE break;
        if m.kind != .TYPECHECKED continue;
        for (cast(*Message_Typechecked)m).procedure_bodies {
            if it.expression.header.name == "f" count += 1;
        }
    }
    compiler_end_intercept(w);
    if count != expected compiler_report("wrong specialization count");
}
#run {
    inspect(.NONE, 0);
    inspect(.SPECIALIZED_BODIES, 2);
    inspect(Intercept_Flags.SPECIALIZED_BODIES | .SKIP_PROCEDURE_BODIES, 0);
}
"##,
    )
    .unwrap();
    assert_success(&jai(&root, &["meta", "build.jai"]));
}

#[test]
fn private_checks_preserve_notes_batches_imports_and_plugin_order() {
    let root = TestRoot::new("check-private-stream");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(
        root.join("modules/Lib.jai"),
        r#"
sink :: (fmt:string,args:..Any){} @PrintLike
f :: () {sink("%");} @Marked
"#,
    )
    .unwrap();
    fs::write(
        root.join("main.jai"),
        r#"
#import "Lib";
main :: () { f(); inspect(7); sink("%2",1); } @Marked
unnoted :: () {}
inspect :: (x: $T) {sink("%3", x);}
"#,
    )
    .unwrap();
    let peer = r#"
#import "Compiler";
#import "Basic";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {state.message=observe;state.before_intercept=headers;state.init=start;return *state;}
start :: (p:*Metaprogram_Plugin,args:[]string) -> bool {
    compiler_set_check_mode(p.workspace,"format_string",.WARNING,true);
    return true;
}
headers :: (p:*Metaprogram_Plugin,flags:*Intercept_Flags) {
    flags.* = .BATCH_TYPECHECKED | .SKIP_PROCEDURE_BODIES | .SKIP_IMPORTS | .SKIP_EXPRESSIONS_WITHOUT_NOTES;
}
observe :: (p:*Metaprogram_Plugin,m:*Message) {
    if m.kind != .TYPECHECKED return;
    typed := cast(*Message_Typechecked)m;
    for h:typed.procedure_headers {
        if h.expression.name == "main" || h.expression.name == "unnoted" || h.expression.name == "f" print("header %\n",h.expression.name);
    }
    if typed.procedure_bodies.count print("body\n");
}
"#;
    fs::write(root.join("modules/Peer.jai"), peer).unwrap();
    let out = jai(&root, &["build", "main.jai", "-quiet", "+Peer"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"header main\n");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(stderr.matches("[format_string]").count(), 3, "{stderr}");
    assert!(
        stderr.contains("Lib.jai") && stderr.contains("main.jai"),
        "{stderr}"
    );
    fs::write(root.join("modules/Peer.jai"),peer.replace("flags.* = .BATCH_TYPECHECKED | .SKIP_PROCEDURE_BODIES | .SKIP_IMPORTS | .SKIP_EXPRESSIONS_WITHOUT_NOTES;", "flags.* &= ~Intercept_Flags.SKIP_ALL;")).unwrap();
    let muted = jai(&root, &[
        "build",
        "main.jai",
        "-quiet",
        "+Check",
        "format_string=off",
        "+Peer",
    ]);
    assert_success(&muted);
    let stderr = String::from_utf8_lossy(&muted.stderr);
    assert_eq!(stderr.matches("[format_string]").count(), 1, "{stderr}");
    assert!(stderr.contains("Lib.jai"));
    for (a, b) in [("+Peer", "+Check"), ("+Check", "+Peer")] {
        let out = jai(&root, &["build", "main.jai", "-quiet", a, b]);
        assert_success(&out);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(
            stderr.matches("[format_string]").count(),
            2,
            "{a} {b}: {stderr}"
        );
        let text = String::from_utf8(out.stdout).unwrap();
        for site in ["header main", "header unnoted", "header f"] {
            assert!(text.contains(site), "{a} {b}: {text}");
        }
    }
}

#[test]
fn setup_accepts_a_plugin_only_check_replacement() {
    let root = TestRoot::new("check-replacement-setup");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    fs::write(root.join("modules/Check.jai"), r#"
#import "Compiler";
#import "Basic";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {
    state.init = start;
    state.before_intercept = headers;
    state.add_source = add;
    state.message = observe;
    state.finish = finish;
    state.shutdown = shutdown;
    return *state;
}
start :: (p:*Metaprogram_Plugin,args:[]string) -> bool {print("init "); return true;}
headers :: (p:*Metaprogram_Plugin,flags:*Intercept_Flags) {flags.* = .SKIP_PROCEDURE_BODIES | .SKIP_IMPORTS;}
add :: (p:*Metaprogram_Plugin) {print("add ");}
observe :: (p:*Metaprogram_Plugin,m:*Message) {
    if m.kind == .TYPECHECKED for h:(cast(*Message_Typechecked)m).procedure_headers {
        if h.expression.name == "main" print("main ");
    }
}
finish :: (p:*Metaprogram_Plugin) {print("finish ");}
shutdown :: (p:*Metaprogram_Plugin) {print("shutdown\n");}
"#).unwrap();
    for flag in ["-add", "-run"] {
        let out = jai(&root, &["build", "main.jai", "-quiet", flag, "X :: 1;"]);
        assert_success(&out);
        assert_eq!(out.stdout, b"init add main finish shutdown\n");
    }
}

#[test]
fn a_check_replacement_cannot_acquire_a_peer_twice() {
    let root = TestRoot::new("check-duplicate");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    fs::write(
        root.join("modules/Peer.jai"),
        r#"
#import "Basic";
#import "Compiler";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {
    state.init = start;
    state.shutdown = shutdown;
    return *state;
}
start :: (p: *Metaprogram_Plugin, args: []string) -> bool { print("init "); return true; }
shutdown :: (p: *Metaprogram_Plugin) { print("shutdown\n"); }
"#,
    )
    .unwrap();
    fs::write(
        root.join("modules/Check.jai"),
        r#"
#import "Compiler";
Peer :: #import "Peer";
get_plugin :: () -> *Metaprogram_Plugin { return Peer.get_plugin(); }
"#,
    )
    .unwrap();
    for tail in [&["+Peer"][..], &["+Peer", "+Check"]] {
        let out = jai(
            &root,
            &[&["build", "main.jai", "-quiet"][..], tail].concat(),
        );
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("already-acquired pointer"),
            "{out:?}"
        );
        assert_eq!(out.stdout, b"init shutdown\n");
        assert!(!root.join(host_executable("main")).try_exists().unwrap());
    }
}

#[test]
fn an_options_only_checker_can_subscribe_beside_plugins() {
    let root = TestRoot::new("check-inspector");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    fs::write(root.join("modules/Check.jai"), r#"
#import "Compiler";
#import "Basic";
check_options :: (w: Workspace) -> bool { return false; }
check_intercept_flags :: (w: Workspace, seen: *bool) -> Intercept_Flags {
    return .SKIP_PROCEDURE_HEADERS | .SKIP_STRUCTS | .SKIP_OTHERS | .SKIP_IMPORTS | .BATCH_TYPECHECKED;
}
check_message :: (w: Workspace, seen: *bool, m: *Message) {
    if m.kind == .TYPECHECKED && (cast(*Message_Typechecked)m).procedure_bodies.count seen.* = true;
    if m.kind == .COMPLETE && seen.* print("checked\n");
}
"#).unwrap();
    fs::write(root.join("modules/Peer.jai"), r#"
#import "Compiler";
#import "Basic";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin { state.init = start; state.message = observe; return *state; }
start :: (p: *Metaprogram_Plugin, args: []string) -> bool {
    if args.count p.before_intercept = headers;
    return true;
}
headers :: (p: *Metaprogram_Plugin, flags: *Intercept_Flags) {
    flags.* = .SKIP_PROCEDURE_BODIES | .SKIP_IMPORTS | .SKIP_STRUCTS | .SKIP_OTHERS;
}
observe :: (p: *Metaprogram_Plugin, m: *Message) {
    if m.kind != .TYPECHECKED return;
    tc := cast(*Message_Typechecked)m;
    if tc.procedure_headers.count print("header ");
    if tc.procedure_bodies.count print("body ");
}
"#).unwrap();
    let out = jai(&root, &["build", "main.jai", "-quiet", "+Peer"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"checked\n");
    let out = jai(&root, &["build", "main.jai", "-quiet", "+Peer", "headers"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"header body checked\n");
}

#[test]
fn check_plugin_samples_options_when_the_caller_owns_the_subscription() {
    let root = TestRoot::new("check-manual-subscription");
    fs::write(
        root.join("main.jai"),
        r#"
sink :: (fmt:string,args:..Any){} @PrintLike
main :: () {sink("%"); if true defer sink("ok");}
"#,
    )
    .unwrap();
    let src = r#"
#import "Compiler";
Check :: #import "Check";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o,w);
    p := Check.get_plugin();
    defer p.shutdown(p);
    p.workspace = w;
    args: []string = .[OPTIONS];
    if !p.init(p,args) compiler_report("init failed");
    compiler_begin_intercept(w, Intercept_Flags.SKIP_IMPORTS | .BATCH_TYPECHECKED);
    add_build_file("main.jai",w);
    while true {
        m := compiler_wait_for_message();
        if m.kind == .COMPLETE break;
        p.message(p,m);
    }
    compiler_end_intercept(w);
}
"#;
    for (option, status) in [("", 0), (r#""format_string=error""#, 1)] {
        fs::write(root.join("build.jai"), src.replace("OPTIONS", option)).unwrap();
        let out = jai(&root, &["meta", "build.jai"]);
        assert_eq!(out.status.code(), Some(status), "{out:?}");
        let text = String::from_utf8_lossy(&out.stderr);
        assert_eq!(text.matches("[format_string]").count(), 1, "{text}");
        assert_eq!(text.matches("[immediate_defer]").count(), 1, "{text}");
    }
}

#[test]
fn replacement_check_errors_preserve_existing_setup_output() {
    let root = TestRoot::new("check-preserve-setup");
    fs::write(
        root.join("main.jai"),
        r#"
sink :: (fmt:string,args:..Any){} @PrintLike
main :: () {sink("%");}
"#,
    )
    .unwrap();
    fs::create_dir(root.join("custom")).unwrap();
    fs::write(root.join("custom/Check.jai"),r#"
#import "Compiler";
check_options :: (w:Workspace) -> bool {return true;}
check_intercept_flags :: (w:Workspace,c:*bool) -> Intercept_Flags {return .SKIP_IMPORTS | .BATCH_TYPECHECKED;}
check_message :: (w:Workspace,c:*bool,m:*Message) {
    if m.kind == .TYPECHECKED compiler_report("custom rejected",mode=.ERROR_CONTINUABLE);
}
"#).unwrap();
    let output = root.join(host_executable("main"));
    fs::write(&output, b"old").unwrap();
    for (flag, msg) in [("-add", "[format_string]"), ("-run", "custom rejected")] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_jai"));
        cmd.current_dir(root.join(".")).env(
            "JAI_MODULES_DIR",
            concat!(env!("CARGO_MANIFEST_DIR"), "/../../modules"),
        );
        cmd.args([
            "build",
            "main.jai",
            flag,
            "X :: 1;",
            "-check",
            "format_string=error",
        ]);
        if flag == "-run" {
            cmd.args(["-import_dir", "custom"]);
        }
        let out = cmd.output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let text = String::from_utf8_lossy(&out.stderr);
        assert!(text.contains(msg), "{out:?}");
        assert!(!text.contains("compiler_set_workspace_status"), "{text}");
        assert_eq!(fs::read(&output).unwrap(), b"old");
    }
}

#[test]
fn setup_root_is_independent_of_automatic_check() {
    let root = TestRoot::new("check-setup-root");
    fs::write(root.join("main.jai"), "main :: () {missing();}").unwrap();
    let error = |tail: &[&str]| {
        let out = jai(
            &root,
            &[&["build", "main.jai", "-add", "X :: 1;"][..], tail].concat(),
        );
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        String::from_utf8(out.stderr).unwrap()
    };
    let expected = error(&[]);
    assert!(expected.contains("undeclared name missing"));
    assert!(!expected.contains("In workspace"));
    assert_eq!(error(&["-no_check"]), expected);
    assert_eq!(error(&["+Check"]), expected);
}

#[test]
fn stock_check_names_direct_compiler_checks_to_the_right_channel() {
    let root = TestRoot::new("check-options");
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    for (arg, hint) in [
        (
            "uninitialized_local_read=error",
            "-check uninitialized_local_read=error",
        ),
        (
            "unknown=off",
            "format_string, immediate_defer, enum_flags_zero_mask",
        ),
    ] {
        let out = jai(&root, &[
            "build",
            "main.jai",
            "--diagnostics-jsonl-v1",
            "+Check",
            arg,
        ]);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(
            text.contains(hint)
                && !text.contains("<default build>")
                && !text.contains("Check/module.jai"),
            "{text}"
        );
    }
}

#[test]
fn installed_check_in_module_override_blocks_autorun_on_specialized_errors() {
    let root = TestRoot::new("check-module-override-autorun");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic"; log_val :: (x: $T) { print("% %\n", x); } main :: () { log_val(42); }
"#,
    )
    .unwrap();
    fs::write(root.join("main"), b"prior").unwrap();
    let installed = concat!(env!("CARGO_MANIFEST_DIR"), "/../../modules");
    fs::create_dir_all(root.join("replacement/Check")).unwrap();
    fs::copy(
        std::path::Path::new(installed).join("Check/module.jai"),
        root.join("replacement/Check/module.jai"),
    )
    .unwrap();
    for plugins in [
        &["+Autorun"][..],
        &["-import_dir", "replacement", "+Autorun"],
        &["-import_dir", "replacement", "-add", "X :: 1;"],
        &["+Check", "+Autorun"],
        &["+Autorun", "+Check"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_jai"))
            .current_dir(root.join("."))
            .env("JAI_MODULES_DIR", installed)
            .args(["build", "main.jai"])
            .args(plugins)
            .args(["---", "-check", "format_string=error"])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "{plugins:?}: {out:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("[format_string]"));
        assert!(out.stdout.is_empty(), "{out:?}");
        assert_eq!(fs::read(root.join("main")).unwrap(), b"prior");
    }
}

#[test]
fn check_subscribes_only_through_the_factory_that_returned_its_pointer() {
    let root = TestRoot::new("plugin-factory");
    let modules = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../modules"));
    let sdk = root.join("sdk");
    let entry = "Metaprogram_Plugins/module.jai";
    fs::create_dir_all(sdk.join("Metaprogram_Plugins")).unwrap();
    for file in [entry, "Default_Metaprogram.jai"] {
        fs::copy(modules.join(file), sdk.join(file)).unwrap();
    }
    let project = root.join("modules");
    fs::create_dir(&project).unwrap();
    fs::write(
        project.join("Check.jai"),
        r#"
#import "Basic";
#import "Compiler";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin { return *state; }
plugin_intercept_flags :: (p: *Metaprogram_Plugin) -> Intercept_Flags {
    if p != *state compiler_report("wrong plugin");
    print("private");
    return .SKIP_ALL;
}
"#,
    )
    .unwrap();
    fs::write(
        sdk.join("Metaprogram_Plugins/registry.jai"),
        r#"
#scope_export;
get_plugin :: (name: string) -> bool, *Metaprogram_Plugin { print("empty"); return false, null; }"#,
    )
    .unwrap();
    let opaque = r#"
#scope_export;
opaque: Metaprogram_Plugin;
get_plugin :: (name: string) -> bool, *Metaprogram_Plugin {
    print("project");
    return true, *opaque;
}
"#;
    let build = |args: &[&str], expected: &[u8]| {
        let output = Command::new(env!("CARGO_BIN_EXE_jai"))
            .current_dir(root.path())
            .env("JAI_MODULES_DIR", &sdk)
            .args([
                "build",
                "main.jai",
                "-quiet",
                "--modules-dir",
                "modules",
                "--modules-dir",
            ])
            .arg(modules)
            .args(args)
            .output()
            .unwrap();
        assert_success(&output);
        assert_eq!(output.stdout, expected);
    };
    // The same installed file via a project alias uses the installed empty
    // registry or the generated one. Neither comes from the alias's directory.
    fs::hard_link(sdk.join(entry), project.join("Metaprogram_Plugins.jai")).unwrap();
    fs::write(project.join("registry.jai"), opaque).unwrap();
    fs::write(
        root.join("main.jai"),
        r#"
#import "Compiler";
R :: #import "Metaprogram_Plugins";
#run { found, _ := R.get_plugin("Check"); if found compiler_report("unexpected plugin"); }
main :: () {}"#,
    )
    .unwrap();
    build(&["-no_check", "--", "+Check"], b"empty");
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    fs::write(
        project.join("Peer.jai"),
        r#"
#import "Compiler";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin { return *state; }"#,
    )
    .unwrap();
    build(&["+Peer", "argument", "+Check"], b"private");

    // A project copy with its own registry wins over that alias.
    fs::create_dir(project.join("Metaprogram_Plugins")).unwrap();
    fs::copy(sdk.join(entry), project.join(entry)).unwrap();
    fs::write(project.join("Metaprogram_Plugins/registry.jai"), opaque).unwrap();
    build(&["+Check"], b"project");
}

#[test]
fn replacement_check_can_request_specialized_bodies_beside_autorun() {
    let root = TestRoot::new("check-custom-specialized");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(
        root.join("main.jai"),
        "selected :: (x: $T) {} main :: () { selected(42); }",
    )
    .unwrap();
    fs::write(
        root.join("modules/Check.jai"),
        r#"
#import "Basic";
#import "Compiler";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {state.message=observe;return *state;}
plugin_intercept_flags :: (p:*Metaprogram_Plugin) -> Intercept_Flags {
    return .SKIP_IMPORTS | .SPECIALIZED_BODIES | .BATCH_TYPECHECKED;
}
observe :: (p:*Metaprogram_Plugin,m:*Message) {
    if m.kind != .TYPECHECKED return;
    for (cast(*Message_Typechecked)m).procedure_bodies {
        if it.expression.header.name == "selected" print("specialized\n");
    }
}
"#,
    )
    .unwrap();
    for args in [
        &["check", "main.jai"][..],
        &["build", "main.jai", "-quiet", "+Autorun"],
        &["build", "main.jai", "-quiet", "+Check"],
    ] {
        let out = jai(&root, args);
        assert_success(&out);
        assert_eq!(out.stdout, b"specialized\n", "{args:?}");
    }
}
