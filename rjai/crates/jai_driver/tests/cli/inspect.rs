use super::*;

#[test]
fn inspect_outputs_only_the_requested_native_definition() {
    let root = TestRoot::new("inspect-native");
    fs::write(
        root.join("main.jai"),
        r#"#program_export "a+b" twice :: (x:s64) -> s64 #c_call { return x+x; }
main :: () { n := twice(3); }"#,
    )
    .unwrap();
    for (target, operand) in [
        ("linux-x64", "%rax"),
        ("linux-arm64", "x0"),
        ("wasm64", "i64.shl"),
    ] {
        let asm = jai(&root, &[
            "inspect",
            "asm",
            "main.jai",
            "twice",
            "--target",
            target,
            "--release",
        ]);
        assert_success(&asm);
        let text = String::from_utf8(asm.stdout).unwrap();
        assert!(text.contains(operand), "{text}");
        let ir = jai(&root, &[
            "inspect",
            "ir",
            "--target",
            target,
            "main.jai",
            "twice",
            "--release",
        ]);
        assert_success(&ir);
        let text = String::from_utf8(ir.stdout).unwrap();
        assert!(
            text.starts_with("define ")
                && text.lines().next().unwrap().contains(" i64 @")
                && text.contains("ret i64")
                && text.matches("define ").count() == 1,
            "{text}"
        );
    }
    assert!(
        !root.join("main").try_exists().unwrap() && !root.join("main.wasm").try_exists().unwrap()
    );
}

#[test]
fn inspect_selects_overloads_and_specializations_by_listed_number() {
    let root = TestRoot::new("inspect-candidates");
    fs::write(root.join("main.jai"), "id :: (x:$T) -> T { return x; }\nf :: (x:bool) {}\nf :: (x:s64) {}\nmain :: () { f(id(true)); f(id(cast(s64) 3)); }").unwrap();
    for name in ["f", "id"] {
        let output = jai(&root, &["inspect", "ir", "main.jai", name]);
        assert_eq!(output.status.code(), Some(1));
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(
            error.contains("ambiguous procedure")
                && error.contains(&format!("{name}:1"))
                && error.contains(&format!("{name}:2"))
                && error.contains("bool")
                && error.contains("s64"),
            "{error}"
        );
        assert_success(&jai(&root, &[
            "inspect",
            "ir",
            "main.jai",
            &format!("{name}:2"),
        ]));
    }
}

#[test]
fn inspect_keeps_generated_text_on_a_check_error() {
    let root = TestRoot::new("inspect-generated");
    fs::write(root.join("main.jai"), r#"#insert "value : Missing;";"#).unwrap();
    let output = jai(&root, &["inspect", "expand", "main.jai"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains("value : Missing;")
    );
    assert!(String::from_utf8(output.stderr).unwrap().contains("Error:"));
}

#[test]
fn inspect_reserves_stdout_and_rejects_bad_requests_before_effects() {
    let root = TestRoot::new("inspect-streams");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
#run print("CTFE\n");
#add_context request_id: s64;
main :: () {}"#,
    )
    .unwrap();
    let output = jai(&root, &["inspect", "layout", "main.jai", "Context"]);
    assert_success(&output);
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains("request_id") && text.contains("print_style") && !text.contains("CTFE"),
        "{text}"
    );
    assert!(String::from_utf8(output.stderr).unwrap().contains("CTFE"));
    for (view, bad) in [
        ("layout", "--dump-deps"),
        ("expand", "--diagnostics-jsonl-v1"),
        ("asm", "main:0"),
    ] {
        let output = jai(&root, &["inspect", view, "main.jai", bad]);
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(!String::from_utf8(output.stderr).unwrap().contains("CTFE"));
    }
}

#[test]
fn inspect_rejects_unknown_view_before_requesting_a_file() {
    let root = TestRoot::new("inspect-view");
    let output = jai(&root, &["inspect", "typo"]);
    assert_eq!(output.status.code(), Some(2));
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(
        error.contains("expected `layout`, `expand`, `asm` or `ir`"),
        "{error}"
    );
}

#[test]
fn inspect_reports_native_time_and_trace_without_linking() {
    let root = TestRoot::new("inspect-timing");
    fs::write(root.join("main.jai"), "main :: () {}\n").unwrap();
    let output = jai(&root, &[
        "inspect",
        "asm",
        "main.jai",
        "main",
        "--timings",
        "--trace",
        "trace.json",
    ]);
    assert_success(&output);
    let timings = String::from_utf8(output.stderr).unwrap();
    assert!(
        timings.contains("native_codegen") && !timings.contains("\nlink"),
        "{timings}"
    );
    let trace: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("trace.json")).unwrap()).unwrap();
    let events = trace["traceEvents"].as_array().unwrap();
    assert!(
        events
            .iter()
            .any(|e| e["name"] == "native_codegen" && e["dur"].as_f64().unwrap() > 0.0)
    );
    assert!(!events.iter().any(|e| e["name"] == "link"));
}

#[test]
fn inspect_validates_the_cpu_selected_by_the_program() {
    let root = TestRoot::new("inspect-cpu");
    fs::write(
        root.join("main.jai"),
        r#"#import "Compiler";
#run {
    o := get_build_options();
    o.llvm_options.target_system_cpu = "native";
    set_build_options(o);
}
main :: () {}"#,
    )
    .unwrap();
    let output = jai(&root, &[
        "inspect", "ir", "main.jai", "main", "--target", "wasm64",
    ]);
    let error = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{error}");
    assert!(
        error.contains("`-target-cpu native` requires the host architecture"),
        "{error}"
    );
    assert!(output.stdout.is_empty());
}

#[test]
fn inspect_file_assembly_maps_emitted_instructions_and_hides_library_bodies() {
    let root = TestRoot::new("assembly listing");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
#run print("CTFE\n");
main :: () {
    who := "Sailor";
    print("Hello, %!\n", who);
}
"#,
    )
    .unwrap();
    for target in ["wasm64", "linux-x64", "linux-arm64"] {
        for release in [false, true] {
            let mut args = vec!["inspect", "asm", "main.jai", "-j", "1", "--target", target];
            if release {
                args.push("--release");
            }
            args.extend(["-g", "--quiet", "--jsonl-v1"]);
            let out = jai(&root, &args);
            assert_success(&out);
            assert!(String::from_utf8_lossy(&out.stderr).contains("CTFE"));
            let raw = String::from_utf8(out.stdout).unwrap();
            assert!(
                !raw.contains("CTFE") && !raw.contains(".loc\\t") && !raw.contains("main.jai"),
                "{raw}"
            );
            let result: serde_json::Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(result["target"], target);
            assert_eq!(result["format"], "jai-assembly");
            assert_eq!(result["version"], 1);
            let functions = result["functions"].as_array().unwrap();
            assert_eq!(functions.len(), 1, "{raw}");
            let function = &functions[0];
            assert!(function["name"].as_str().unwrap().starts_with("main"));
            let lines = function["lines"].as_array().unwrap();
            assert!(lines.iter().any(|r| r[0] == 5), "{raw}");
            assert!(
                lines.iter().all(|r| r[0].as_u64().unwrap() <= 6
                    && !r[1].as_str().unwrap().contains(char::is_control)),
                "{raw}"
            );
            let literals: &[&str] = if release {
                // No parsing, temporary builder or second write in the user path.
                let mut writes = 0;
                for row in lines {
                    let op = row[1].as_str().unwrap();
                    if op.contains("__jai_write_bytes") || op.contains("wasm_write_string") {
                        assert_eq!(row[0], 5, "{raw}");
                        writes += 1;
                    }
                    assert!(
                        !op.contains("print") && !op.contains("memcpy") && !op.contains("%!"),
                        "{raw}"
                    );
                }
                assert_eq!(writes, 1, "{raw}");
                &[r#" # "Hello, Sailor!\n""#]
            } else {
                &[r#" # "Sailor""#, r#" # "Hello, %!\n""#]
            };
            for &literal in literals {
                assert!(
                    lines
                        .iter()
                        .any(|r| r[1].as_str().unwrap().ends_with(literal)),
                    "{raw}"
                );
            }
            if !release {
                assert!(lines.iter().any(|r| r[0] == 0), "{raw}");
                assert!(
                    lines
                        .iter()
                        .any(|r| r[0] == 5 && r[1].as_str().unwrap().contains(" print")),
                    "{raw}"
                );
            }
        }
    }
}

#[test]
fn inspect_file_assembly_checks_unused_nested_declarations_before_emitting() {
    let root = TestRoot::new("assembly-unused");
    fs::write(
        root.join("main.jai"),
        "main :: () { bad :: () { missing_nested(); } }",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .env("JAI_CHECK_UNUSED", "1")
        .args(["inspect", "asm", "main.jai", "--jsonl-v1"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.contains("undeclared name missing_nested"),
        "{stdout}"
    );
    for line in stdout.lines() {
        let record: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(record["format"], "jai-diagnostics-jsonl");
    }
}

#[test]
fn inspect_file_assembly_reports_automatic_check_before_the_listing() {
    let root = TestRoot::new("assembly-check");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
main :: () { print("%3", 1); }"#,
    )
    .unwrap();
    let out = jai(&root, &[
        "inspect",
        "asm",
        "main.jai",
        "--jsonl-v1",
        "--quiet",
    ]);
    assert_success(&out);
    let stdout = String::from_utf8(out.stdout).unwrap();
    let mut records = stdout
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap());
    assert_eq!(records.next_back().unwrap()["format"], "jai-assembly");
    assert!(
        records.any(|r| r["format"] == "jai-diagnostics-jsonl"
            && r["severity"] == "warning"
            && r.to_string().contains("format_string")),
        "{stdout}"
    );
}

#[test]
fn inspect_file_assembly_uses_the_definition_not_the_specialization_site() {
    let root = TestRoot::new("assembly-generics");
    fs::create_dir(root.join("lib")).unwrap();
    fs::write(
        root.join("lib/main.jai"),
        "library :: no_inline (v:$T) -> T { return v; }",
    )
    .unwrap();
    fs::write(
        root.join("main.jai"),
        r#"#load "lib/main.jai";
copy :: no_inline (x:$T) -> T { return library(x); }
f :: no_inline (x:bool) {}
f :: no_inline (x:s64) {}
main :: () { f(copy(true)); f(copy(cast(s64) 3)); }"#,
    )
    .unwrap();
    let out = jai(&root, &["inspect", "asm", "main.jai", "--jsonl-v1"]);
    assert_success(&out);
    let result: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let funcs = result["functions"].as_array().unwrap();
    let names: std::collections::HashSet<_> =
        funcs.iter().map(|f| f["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        ["copy", "copy:2", "f", "f:2", "main"].into_iter().collect()
    );
    assert!(
        funcs
            .iter()
            .filter(|f| f["name"].as_str().unwrap().starts_with("copy"))
            .all(|f| f["lines"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r[1].as_str().unwrap().contains(" library")))
    );
}

#[test]
fn inspect_file_assembly_keeps_anonymous_bodies_and_inline_bytes() {
    let root = TestRoot::new("assembly-anonymous");
    fs::write(
        root.join("main.jai"),
        r#"main :: () -> s32 {
    f := (x:s32) -> s32 {
        #bytes .[0x90, 0x66, 0x90];
        #asm { rdtsc rax, rdx; }
        return x + 1;
    };
    return f(4);
}"#,
    )
    .unwrap();
    let out = jai(&root, &[
        "inspect",
        "asm",
        "main.jai",
        "--target",
        "linux-x64",
        "--jsonl-v1",
    ]);
    assert_success(&out);
    let result: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let funcs = result["functions"].as_array().unwrap();
    assert_eq!(funcs.len(), 2, "{result}");
    let anon = funcs.iter().find(|f| f["name"] == "<anonymous>").unwrap();
    let rows = anon["lines"].as_array().unwrap();
    assert!(
        rows.iter()
            .any(|r| r[0] == 3 && r[1].as_str().unwrap().starts_with(".byte ")),
        "{anon}"
    );
    assert!(rows.iter().any(|r| r[0] == 4 && r[1] == "rdtsc"), "{anon}");
}

#[test]
fn no_call_preserves_the_authored_body_and_the_callers_continuation() {
    let root = TestRoot::new("assembly-no-call");
    // Inspection only. The bytes are placeholders, not executable routines.
    let source = r#"
#program_export foreign_entry :: () #c_call #no_call { #bytes .[0]; }
marker :: () #no_call { #bytes .[0]; }
ordinary :: no_inline () #no_context {
    #bytes .[0];
    return;
}
#program_export inspect_call :: () -> s32 {
    marker();
    p := () #no_call { #bytes .[0]; };
    p();
    ordinary();
    foreign_entry();
    return 17;
}
main :: () -> s32 { return inspect_call(); }
"#;
    fs::write(root.join("main.jai"), source).unwrap();
    for (target, immediate) in [("linux-x64", "$17"), ("linux-arm64", "#17")] {
        for release in [false, true] {
            let mut args = vec!["inspect", "asm", "main.jai", "--target", target];
            if release {
                args.push("--release");
            }
            args.extend(["-g", "--quiet", "--jsonl-v1"]);
            let out = jai(&root, &args);
            assert_success(&out);
            let listing: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            for name in ["foreign_entry", "marker", "<anonymous>"] {
                let code = instructions(&listing, name);
                assert_eq!(code.lines().count(), 1, "{target} {name}: {code}");
                assert!(code.starts_with(".byte "), "{target} {name}: {code}");
            }
            let ordinary = listing["functions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|f| f["name"] == "ordinary")
                .unwrap();
            let rows = ordinary["lines"].as_array().unwrap();
            assert!(
                rows.iter()
                    .any(|r| r[0] == 6 && r[1].as_str().unwrap().starts_with("ret")),
                "{ordinary}"
            );
            // Neither the private nor exported body implies `noreturn`.
            let caller = instructions(&listing, "inspect_call");
            assert!(
                caller.contains("marker")
                    && caller.contains("foreign_entry")
                    && caller.contains(immediate),
                "{caller}"
            );
        }
    }
}

#[test]
fn no_call_reports_invalid_selected_bodies_without_debug_info() {
    let root = TestRoot::new("assembly-no-call-error");
    for body in ["", "#bytes u8.[];", "#bytes .[0]; x := 7;"] {
        let source =
            format!("main :: () {{ invalid_body(); }}\ninvalid_body :: () #no_call {{ {body} }}");
        fs::write(root.join("main.jai"), &source).unwrap();
        let out = jai(&root, &[
            "inspect",
            "ir",
            "main.jai",
            "invalid_body",
            "--release",
            "--no-color",
        ]);
        let message = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success()
                && message.contains("main.jai:2,")
                && message.contains("#no_call requires a nonempty linear body"),
            "{source}: {message}"
        );
    }
}

#[test]
fn inspect_file_assembly_requires_a_listing_even_on_compile_time_exit_zero() {
    let root = TestRoot::new("assembly-early-exit");
    fs::write(
        root.join("main.jai"),
        "#import \"Basic\";\n#run exit(0);\nmain :: () {}\n",
    )
    .unwrap();
    let out = jai(&root, &["inspect", "asm", "main.jai", "--jsonl-v1"]);
    assert_eq!(out.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["severity"], "error");
    assert!(
        report["message"]
            .as_str()
            .unwrap()
            .contains("status 0 before assembly"),
        "{report}"
    );
}

fn release_listing(root: &TestRoot, source: &str, target: &str) -> serde_json::Value {
    fs::write(root.join("main.jai"), source).unwrap();
    let out = jai(root, &[
        "inspect",
        "asm",
        "main.jai",
        "--target",
        target,
        "--release",
        "-g",
        "--jsonl-v1",
    ]);
    assert_success(&out);
    serde_json::from_slice(&out.stdout).unwrap()
}

fn instructions(listing: &serde_json::Value, name: &str) -> String {
    let body = listing["functions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"] == name)
        .unwrap_or_else(|| panic!("{listing}"));
    body["lines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[1].as_str().unwrap())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn codeview_keeps_checked_subtractions_at_one_location_each() {
    let root = TestRoot::new("codeview-checked-lines");
    fs::write(
        root.join("main.jai"),
        r#"probe :: (a: int, b: int, c: int) -> int, bool {
    first := b - a;
    second := first - c;
    return second, c >= 0 && second >= 0;
}
main :: () {
    result, good := probe(4, 8, 2);
}
"#,
    )
    .unwrap();
    let output = jai(&root, &[
        "inspect",
        "asm",
        "main.jai",
        "probe",
        "--target",
        "windows-x64",
    ]);
    assert_success(&output);
    let asm = String::from_utf8(output.stdout).unwrap();
    assert!(asm.contains("__arithmetic_overflow"), "{asm}");
    let locations = asm
        .lines()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            if words.next()? != ".cv_loc" {
                return None;
            }
            let row = words.nth(2)?;
            matches!(row, "2" | "3").then_some((row, words.next()?))
        })
        .collect::<Vec<_>>();
    assert_eq!(locations, [("2", "5"), ("3", "5")], "{asm}");
}

#[test]
fn source_assembly_maps_coff_and_macho_procedure_bodies() {
    let root = TestRoot::new("assembly-native-formats");
    let source = r#"#program_export "twice_public" twice :: (x:s64) -> s64 #c_call {
    return x + x;
}
main :: () -> s32 { return cast(s32) twice(4); }
"#;
    for target in ["windows-x64", "windows-arm64", "macos-x64", "macos-arm64"] {
        let listing = release_listing(&root, source, target);
        assert_eq!(listing["target"], target);
        let functions = listing["functions"].as_array().unwrap();
        let twice = functions
            .iter()
            .find(|f| f["name"] == "twice")
            .unwrap_or_else(|| panic!("{target}: {listing}"));
        assert!(
            twice["lines"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row[0] == 2 && !row[1].as_str().unwrap().ends_with(':')),
            "{target}: {listing}"
        );
    }
}

#[test]
fn release_assembly_does_not_inherit_missing_machine_locations() {
    let root = TestRoot::new("assembly-unknown-machine-location");
    let source = r#"probe :: no_inline (a: *s64, n: s64) -> s64 {
    sum: s64 = 0;
    for i: 0..n-1 {
        sum += a[i] * (i+1);
    }
    return sum;
}
a : [80]s64;
b : [67]s64;
main :: () -> s32 {
    a[79] = 4;
    b[66] = 7;
    if probe(a.data, a.count) != 320 return 1;
    if probe(b.data, b.count) != 469 return 2;
    return 0;
}
"#;
    for target in ["linux-x64", "wasm64"] {
        let listing = release_listing(&root, source, target);
        let probe = listing["functions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["name"] == "probe")
            .unwrap_or_else(|| panic!("{target}: {listing}"));
        // LLVM inserts unlocated machine instructions between located loop
        // operations. Require a gap *after* the body (4) and before more body
        // work (4) or the latch (3), not a line-zero label or epilogue.
        let mut previous = 0;
        let mut unlocated = false;
        let found = probe["lines"].as_array().unwrap().iter().any(|row| {
            let line = row[0].as_u64().unwrap();
            if row[1].as_str().unwrap().ends_with(':') {
                previous = 0;
                unlocated = false;
                return false;
            }
            if line == 0 {
                unlocated = true;
                return false;
            }
            let gap = previous == 4 && unlocated && matches!(line, 3 | 4);
            previous = line;
            unlocated = false;
            gap
        });
        assert!(found, "{target}: {probe}");
    }
}

#[test]
fn release_reuses_identical_read_only_loops_before_inlining() {
    let root = TestRoot::new("assembly-repeated-reads");
    let source = r#"
Crc :: #import "Crc";
#program_export same :: (p:*u8, n:int) -> u32 {
    s: string = .{n,p};
    return Crc.crc32(s) ^ Crc.crc32(s);
}
Frame :: struct { checksum: u32; data: [256]u8; }
#program_export snapshot :: (p: *Frame) -> u32 {
    bytes := p.data;
    s: string = .{bytes.count, bytes.data};
    p.checksum = Crc.crc32(s);
    return Crc.crc32(s);
}
#program_export prefix :: (p: *Frame, n: u8) -> u32 {
    bytes := p.data;
    s: string = .{n, bytes.data};
    p.checksum = Crc.crc32(s);
    if p.checksum != Crc.crc32(s) return 1234567;
    return p.checksum;
}
#program_export changing :: (p:*u8, n:int, q:*u8) -> u32 {
    s: string = .{n,p};
    first := Crc.crc32(s);
    q.* ^= 1;
    return first ^ Crc.crc32(s);
}
main :: () -> s32 {
    f: Frame;
    if snapshot(*f) != 0x0d968558 || f.checksum != 0x0d968558 return 2;
    if prefix(*f, 255) != 0xf48516ac || f.checksum != 0xf48516ac return 3;
    b := u8.[49,50,51];
    if same(b.data,3) != 0 || changing(b.data,3,b.data) == 0 return 1;
    return 0;
}
"#;
    for (target, traversal, backedge) in [
        ("linux-x64", "xorb (", "jne "),
        ("linux-arm64", "ldrb", "b.ne "),
        ("wasm64", "i32.load8_u", "loop"),
    ] {
        let listing = release_listing(&root, source, target);
        let same = instructions(&listing, "same");
        let changed = instructions(&listing, "changing");
        // The equal digests cancel: no traversal and no out-of-line call.
        assert!(
            !same.contains(traversal) && !same.contains("crc32"),
            "{target}: {same}"
        );
        assert!(changed.contains(traversal), "{target}: {changed}");
        let snapshot = instructions(&listing, "snapshot");
        let loops = snapshot.lines().filter(|s| s.starts_with(backedge)).count();
        assert_eq!(
            loops + snapshot.matches("crc32").count(),
            1,
            "{target}: {snapshot}"
        );
        // An unknown length can leave multiple loops from unrolling. The
        // mismatch path must still be dead for every possible prefix.
        let prefix = jai(&root, &[
            "inspect",
            "ir",
            "main.jai",
            "prefix",
            "--release",
            "--target",
            target,
        ]);
        assert_success(&prefix);
        let ir = String::from_utf8(prefix.stdout).unwrap();
        assert!(!ir.contains("1234567"), "{target}: {ir}");
        if target == "linux-x64" {
            assert_success(&jai(&root, &["run", "main.jai", "--release"]));
        }
    }
}

#[test]
fn release_folds_calls_writing_the_same_local_preserving_its_other_fields() {
    let root = TestRoot::new("assembly-caller-writes");
    let source = r#"#import "Basic";
Record :: struct { left: *u8; bytes: [128]u8; used: int; }
field :: (r: *Record, name: string) {
    for name {
        if it == #char "|" { r.bytes[r.used] = it; r.used += 1; }
        r.bytes[r.used] = it;
        r.used += 1;
    }
    r.bytes[r.used] = #char "|";
    r.used += 1;
}
report :: no_inline (left: *u8) -> int {
    line: Record;
    line.left = left;
    field(*line, "active");
    field(*line, "inquiry|pending");
    text: string = .{line.used, line.bytes.data};
    write_string(text);
    line.left.* += 7;
    return line.used;
}
#add_context sentinel: int = 3;
scramble :: (a: *int, b: *int, c: *int) -> int {
    a.* += 4;
    a.* += b.*;
    for i: 0..32 a.* = (a.* ^ 7) + 1;
    c.* = context.sentinel;
    return a.*;
}
combined :: (a: *int, b: *int) -> int { return a.* + b.*; }
read_back :: no_inline () -> int {
    a := 4;
    z := 0;
    v := scramble(*a, *a, *z);
    n := combined(*a, *z);
    if v != a return 111;
    return n;
}
main :: () -> s32 {
    n: u8 = 12;
    if report(*n) != 24 || n != 19 return 1;
    if read_back() != 283 return 2;
    context.sentinel = 6;
    if read_back() != 286 return 3;
    return 0;
}
"#;
    for target in ["linux-x64", "linux-arm64", "wasm64"] {
        let listing = release_listing(&root, source, target);
        let code = instructions(&listing, "report");
        assert!(
            code.contains(r#" # "inquiry||pending|""#),
            "{target}: {code}"
        );
        assert!(
            !code.contains("inquiry|pending") && !code.contains("field"),
            "{target}: {code}"
        );
    }
    let result = jai(&root, &["run", "main.jai", "--release", "--quiet"]);
    assert_success(&result);
    assert_eq!(result.stdout, b"active|inquiry||pending|");
}

#[test]
fn debug_indexes_constant_tables_in_place_unless_storage_escapes() {
    let root = TestRoot::new("inspect-constant-table");
    fs::write(
        root.join("main.jai"),
        r#"
make_table :: () -> [256] u32 {
    values: [256] u32;
    for 0..255 values[it] = cast(u32) (it + 1);
    return values;
}
TABLE :: #run make_table();
lookup :: (i: int) -> u32 { return TABLE[i]; }
byte_lookup :: (i: u8) -> u32 { return TABLE[i]; }
short_lookup :: (i: u8, a: *[255]u32) -> u32 { return a.*[i]; }
change :: (p: *u32) { p.* = 7; }
update :: (i: int) -> u32 {
    copy := TABLE;
    change(*copy[i]);
    return copy[i];
}
main :: () {
    short: [255]u32;
    a := lookup(1) + update(1) + byte_lookup(1) + short_lookup(1, *short);
}
"#,
    )
    .unwrap();
    let inspect = |name| {
        let output = jai(&root, &[
            "inspect",
            "ir",
            "main.jai",
            name,
            "--target",
            "linux-x64",
        ]);
        assert_success(&output);
        String::from_utf8(output.stdout).unwrap()
    };
    let lookup = inspect("lookup");
    assert!(lookup.contains("@__array_bounds_check_fail"), "{lookup}");
    assert!(
        lookup
            .lines()
            .any(|line| line.contains("getelementptr")
                && line.contains("@__jai_aggregate_constant_"))
            && !lookup.contains("@llvm.memcpy"),
        "{lookup}"
    );
    let full = inspect("byte_lookup");
    assert!(!full.contains("@__array_bounds_check_fail"), "{full}");
    let short = inspect("short_lookup");
    assert!(short.contains("@__array_bounds_check_fail"), "{short}");
    let update = inspect("update");
    assert!(
        update.contains("@llvm.memcpy") && update.contains("alloca [256 x i32]"),
        "{update}"
    );
}

#[test]
fn release_precomputes_local_tables_for_dynamic_lookups() {
    let root = TestRoot::new("assembly-local-tables");
    // The second array predates the first loop. Both loops have a fixed
    // path, but the exported index and therefore the final loads are live.
    let source = r#"
M :: #import "Math";
#program_export lookup :: (n:int) -> float {
    directions: [120]struct { x, y: float; };
    weights: [32]float;
    for *v, i: directions {
        a := cast(float) (i*37);
        v.x = M.sin(a);
        v.y = M.cos(cast(float) i);
    }
    for i: 0..31 weights[i] = cast(float) (i*i + 3);
    v := directions[n];
    return (v.x + v.y) * weights[n%32];
}
main :: () -> s32 {
    if lookup(0) != 3 return 1;
    return 0;
}
"#;
    for target in ["linux-x64", "linux-arm64", "wasm64"] {
        let listing = release_listing(&root, source, target);
        let code = instructions(&listing, "lookup");
        assert!(
            code.contains(".const.1") && code.contains(".const.2"),
            "{target}: {code}"
        );
        assert!(
            !["sin", "cos", "memcpy", "memory.copy", " # \""]
                .iter()
                .any(|text| code.contains(text)),
            "{target}: {code}"
        );
    }
}

#[test]
fn release_folds_a_counted_while_followed_by_an_in_place_transform() {
    let root = TestRoot::new("release-composed-tables");
    let source = r#"
M :: #import "Math";
#program_export lookup :: (n: int) -> float {
    values: [64]float;
    i := 0;
    while i < values.count {
        values[i] = M.sqrt(cast(float)i);
        i += 1;
    }
    for *v: values v.* = M.sin(v.*);
    return values[n];
}
main :: () -> s32 {
    if lookup(0) != 0 return 1;
    x := lookup(25);
    if !(x > -0.95893 && x < -0.95892) return 2;
    return 0;
}
"#;
    let text = inspect_release_client(&root, source, "lookup");
    assert!(
        text.contains("load float") && !text.contains("alloca ") && !text.contains(" call "),
        "{text}"
    );
}

#[test]
fn release_preserves_loop_effects_and_carried_values() {
    let root = TestRoot::new("release-loop-effects");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
M :: #import "Math";

#program_export counted :: (index: int) -> float {
    values: [64]float;
    i := 0;
    while i < values.count {
        values[i] = M.sqrt(cast(float) i);
        i += 1;
    }
    return values[index];
}

// Four tests, including the failing one. Re-executing the final store
// after replaying the writes of the loop would incorrectly return 35.
test_next :: (read: *int, write: *int) -> bool {
    <<write = <<read + 1;
    return <<read < 4;
}
#program_export replay :: () -> int {
    n, visits := 0, 0;
    while test_next(*n, *n) visits += 1;
    return 10 * visits + n;
}

condition_checks: int;
test_condition :: no_inline (i: int) -> bool {
    condition_checks += 1;
    return i < 4;
}
#program_export checks :: () -> int {
    i, sum := 0, 0;
    while test_condition(i) {
        i += 1;
        sum += i;
    }
    return 100 * condition_checks + sum;
}

#program_export break_cleanup :: (stop: int) -> int {
    i, sum := 0, 0;
    while i < 8 {
        defer sum += i;
        i += 1;
        if i == stop break;
        sum += 10;
    }
    return 100 * i + sum;
}

// All trips are known, but a body exit must still run this trip's defer.
#program_export late_break_cleanup :: () -> int {
    i, visits := 0, 0;
    while i < 8 {
        defer visits += 1;
        i += 1;
        if i == 6 break;
    }
    return 100 * i + visits;
}

// Same final values via the header exit, where replay is legal.
#program_export header_cleanup :: () -> int {
    i, visits := 0, 0;
    while i < 6 {
        defer visits += 1;
        i += 1;
    }
    return 100 * i + visits;
}

// The short-circuit RHS can re-enter the loop after its left test fails.
keep :: (i: int) -> bool { return i < 2; }
#program_export cycle_replayed_prefix :: () -> int {
    i := -1;
    while i < 0 || keep(i) {
        i += 1;
        if i == 4 break;
    }
    return i;
}

replace :: no_inline (slot: *float) { slot.* = 121; }
#program_export compose :: (index, changed: int) -> float {
    values: [96]float;
    for *v, i: values v.* = M.sqrt(cast(float) i);
    replace(*values[changed]);
    for *v: values v.* = M.sqrt(v.*);
    return values[index];
}

#program_export outer_loop :: (step: int) -> int {
    input, trace := 1, 0;
    for 0..2 {
        i, subtotal := 0, 0;
        while i < 2 {
            subtotal += input;
            i += 1;
        }
        trace = trace * 10 + subtotal;
        input += step;
    }
    return trace;
}

main :: () {
    print("counted % % %\n", counted(0), counted(25), counted(49));
    print("checks % %\n", checks(), replay());
    print("break % %\n", break_cleanup(3), break_cleanup(12));
    print("late break % header % cycle %\n", late_break_cleanup(), header_cleanup(), cycle_replayed_prefix());
    print("compose % % %\n", compose(16, 16), compose(16, 81), compose(81, 16));
    print("outer % %\n", outer_loop(1), outer_loop(3));
}
"#,
    )
    .unwrap();
    let out = jai(&root, &[
        "run",
        "main.jai",
        "--release",
        "-j",
        "1",
        "--quiet",
    ]);
    assert_success(&out);
    assert_eq!(
        out.stdout,
        b"counted 0 5 7\n\
          checks 510 34\n\
          break 326 916\n\
          late break 606 header 606 cycle 2\n\
          compose 11 2 3\n\
          outer 246 294\n"
    );
}

#[test]
fn release_replays_live_pointers_and_leaves_late_effects_in_place() {
    let root = TestRoot::new("assembly-pointer-binding");
    // Recover a local across a barrier, update a subrange without losing
    // its prefix, then actually use the pointer saved on the final trip.
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
seed :: no_inline (p: *s32) { p.* = 41; }
report :: no_inline (p: *s32) { print("%#", p.*); p.* = 700; }
main :: () -> s32 {
    a: [64]s32;
    last: *s32;
    seed(*a[0]);
    for i: 1..63 { a[i] = cast(s32)i; last = *a[i]; }
    last.* += 4;
    if a[0] != 41 || a[63] != 67 return 1;
    for *v, i: a {
        v.* = cast(s32)i;
        if i == 2 i += 4;
        if i == 63 report(*a[2]);
    }
    if a[2] != 700 || a[63] != 63 return 2;
    return 0;
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "main.jai", "--release", "--quiet"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"2#");
}

#[test]
fn release_does_not_confuse_two_unknown_values_when_replaying_stores() {
    let root = TestRoot::new("unknown-writes");
    // During speculation the contents before and after the write are both
    // unknown. Neither the helper nor the inline path is a redundant store.
    fs::write(
        root.join("main.jai"),
        r#"
set :: (p: *int, v: int) { p.* = v; }
assign :: no_inline (a: int, b: int) -> int { x := a; set(*x, b); return x; }
fill :: no_inline (a: int, b: int) -> int { x := a; for 0..3 x = b; return x; }
main :: () -> s32 {
    if assign(1, 2) != 2 return 1;
    if fill(3, 4) != 4 return 2;
    return 0;
}
"#,
    )
    .unwrap();
    let result = jai(&root, &["run", "main.jai", "--release", "--quiet"]);
    assert_success(&result);
}

#[test]
fn release_context_prediction_is_not_limited_by_the_first_callers_scratch() {
    let root = TestRoot::new("context-prediction");
    // The first body can afford its private buffer or a second Context
    // snapshot but not both. The latter is a shared, once-per-unit cost.
    fs::write(
        root.join("main.jai"),
        r#"#add_context seed: int = 12345;
#add_context padding: [16384]u8;
heavy :: () -> int {
    scratch: [500000]u8 = ---;
    scratch[0] = 1;
    return get_seed() + scratch[0];
}
get_seed :: () -> int { return context.seed; }
compute :: () -> int {
    x := context.seed;
    for 0..127 x = (x*37 + it) % 1000003;
    return x;
}
small :: no_inline () -> int { return compute(); }
main :: () -> s32 {
    a := heavy();
    b := small();
    return xx (a + b != 12346 + 756111);
}
"#,
    )
    .unwrap();
    let ir = jai(&root, &[
        "inspect",
        "ir",
        "main.jai",
        "small",
        "--release",
        "--target",
        "linux-x64",
    ]);
    assert_success(&ir);
    let text = String::from_utf8(ir.stdout).unwrap();
    // Keep both the predicted value and computation on a different seed.
    assert!(
        text.contains("756111") && text.contains("12345") && text.contains("srem"),
        "{text}"
    );
}

fn inspect_release_client(root: &TestRoot, source: &str, procedure: &str) -> String {
    fs::write(root.join("main.jai"), source).unwrap();
    assert_success(&jai(root, &["run", "main.jai", "--quiet", "-j", "1"]));
    assert_success(&jai(root, &[
        "run",
        "main.jai",
        "--release",
        "--quiet",
        "-j",
        "1",
    ]));
    let ir = jai(root, &[
        "inspect",
        "ir",
        "main.jai",
        procedure,
        "--release",
        "-j",
        "1",
        "--target",
        "linux-x64",
    ]);
    assert_success(&ir);
    String::from_utf8(ir.stdout).unwrap()
}

#[test]
fn release_folds_overlapping_constant_fields_without_zeroing_the_uncovered_bytes() {
    let root = TestRoot::new("aggregate-result-overlap");
    let source = r#"
Packed :: struct {
    word: u32 = 0x12345678;
    #overlay(word) low: u16 = ---;
}
consume :: (p: Packed) -> int #no_context {
    n: int = xx p.word;
    for i: 0..127 n = (n*37 + i) % 1000003;
    return n + cast(int) p.low;
}
#program_export overlap :: no_inline (k: int) -> int #no_context {
    return consume(Packed.{low = 0xABCD}) + k;
}
main :: () -> s32 { if overlap(23) != 762300 return 1; return 0; }
"#;
    let text = inspect_release_client(&root, source, "overlap");
    // The seed is 0x1234ABCD, not 0x0000ABCD or 0x12345678.
    assert!(text.contains("762277") && !text.contains("srem"), "{text}");
}

#[test]
fn release_folds_math_tables_returned_by_value_or_filled_after_a_preclear() {
    let root = TestRoot::new("aggregate-math-lookup");
    let source = r#"
M :: #import "Math";
S :: #import "Srgb";
wave :: (step: float) -> [64]float {
    values: [64]float;
    for *v, i: values v.* = M.sin(step*i);
    return values;
}
fill :: (out: *[256]float) {
    empty: [256]float;
    out.* = empty;
    for *v, i: out.* v.* = S.srgb_to_linear(cast(float)i / 255.0);
}
#program_export lookup :: (n: int) -> float {
    values := wave(0.25);
    levels: [256]float;
    fill(*levels);
    return values[n%64] + levels[n];
}
main :: () -> s32 {
    x := lookup(64);
    if !(x > 0.05126 && x < 0.05128) return 1;
    x = lookup(1);
    if !(x > 0.24770 && x < 0.24772) return 2;
    return 0;
}
"#;
    let text = inspect_release_client(&root, source, "lookup");
    assert!(
        text.matches("load float").count() == 2
            && !text.contains(" call ")
            && !text.contains("alloca "),
        "{text}"
    );
}

#[test]
fn release_guards_the_aggregate_bytes_actually_returned() {
    let root = TestRoot::new("aggregate-result-guarded");
    let source = r#"
#add_context seed: int = 12345;
Packet :: struct { flag: bool; number: int; }
make_packet :: () -> Packet {
    n := context.seed;
    for i: 0..127 n = (n*37 + i) % 1000003;
    p: Packet;
    p.number = n;
    bytes := cast(*u8) *p;
    bytes[0] = 2;
    bytes[1] = cast,trunc(u8) n;
    return p;
}
receive :: no_inline () -> s32 {
    p := make_packet();
    bytes := cast(*u8) *p;
    if !p.flag || bytes[0] != 2 return -1;
    return cast(s32) (256*p.number + bytes[1]);
}
main :: () -> s32 {
    if receive() != 193564559 return 1;
    context.seed = 7;
    if receive() != 25321568 return 2;
    return 0;
}
"#;
    let text = inspect_release_client(&root, source, "receive");
    // The default Context selects the predicted result; a changed seed
    // must keep the original recurrence. The predicted number field is
    // 756111; receive packs it together with byte 1 after the two paths join.
    assert!(
        text.contains("12345") && text.contains("756111") && text.contains("srem i64"),
        "{text}"
    );
}

#[test]
fn release_materializes_equal_aggregate_results_in_independent_places() {
    let root = TestRoot::new("aggregate-result-independent");
    let source = r#"
Payload :: struct { words: [5]int; }
make_payload :: (seed: int) -> Payload #no_context {
    n := seed;
    for i: 0..127 n = (n*37 + i) % 1000003;
    return .{.[n, n+1, n+2, n+3, n+4]};
}
change :: no_inline (p: *int, delta: int) #no_context { p.* += delta; }
exercise :: no_inline (delta: int) -> s32 #no_context {
    a := make_payload(17);
    b := make_payload(17);
    change(*a.words[0], delta);
    if a.words[0] != 215185+delta || b.words[0] != 215185 return 1;
    change(*b.words[4], -delta);
    if a.words[4] != 215189 || b.words[4] != 215189-delta return 2;
    return 0;
}
main :: () -> s32 { return exercise(9); }
"#;
    let text = inspect_release_client(&root, source, "exercise");
    // Neither original recurrence remains, but there are two mutable results.
    assert!(
        text.contains("215189")
            && !text.contains("srem i64")
            && text.contains("__jai_aggregate_constant_local"),
        "{text}"
    );
}

#[test]
fn release_falls_back_before_publishing_a_pointer_aggregate_and_its_write() {
    let root = TestRoot::new("aggregate-result-pointer");
    let source = r#"
Reply :: struct { place: *int; tag: int; }
update :: (p: *int) -> Reply #no_context {
    n := p.*;
    for i: 0..127 n = (n*37 + i) % 1000003;
    p.* += 7;
    return .{p, n + p.*};
}
exercise :: no_inline () -> s32 #no_context {
    x := 5;
    reply := update(*x);
    if x != 12 || reply.tag != 275670 || reply.place != *x return 1;
    reply.place.* += 11;
    if x != 23 return 2;
    return 0;
}
main :: () -> s32 { return exercise(); }
"#;
    let text = inspect_release_client(&root, source, "exercise");
    // The pointer prevents replacing the call. LLVM may inline the original,
    // but its recurrence remains. Runtime checks that the write occurred once.
    assert!(text.contains("srem i64"), "{text}");
}

#[test]
fn release_propagates_constants_through_nested_snapshots() {
    let root = TestRoot::new("assembly-nested-snapshot");
    // Force propagation across two real call edges, not inlining or
    // evaluation of the whole call in the compiler.
    let source = r#"
Point :: struct { a, b: int; }
Frame :: struct { point: Point; }
score :: no_inline (v: Point) -> int #no_context { return v.a * 7 + v.b; }
read_frame :: no_inline (f: Frame) -> int #no_context { return score(f.point); }
main :: () -> s32 { return cast(s32) read_frame(.{.{3, 5}}); }
"#;
    for (target, immediate) in [
        ("linux-x64", "$26"),
        ("linux-arm64", "#26"),
        ("wasm64", "i32.const 26"),
    ] {
        let listing = release_listing(&root, source, target);
        let main = instructions(&listing, "main");
        assert!(main.contains(immediate), "{target}: {listing}");
        assert!(!main.contains("read_frame"), "{target}: {listing}");
    }
}

#[test]
fn release_debug_locations_do_not_make_pure_arithmetic_effectful() {
    let root = TestRoot::new("assembly-pure-math");
    let source = r#"
Math :: #import "Math";
#program_export twice :: (x: float64) -> float64 { return Math.sin(x) + Math.sin(x); }
#program_export unused :: (x: float64) -> s32 { Math.exp(x); return 19; }
#program_export distinct :: (x: float64) -> float64 { return Math.sin(x) + Math.cos(x); }
main :: () -> s32 {
    if twice(0.0) != 0.0 || distinct(0.0) != 1.0 || unused(1.0) != 19 return 1;
    return 0;
}
"#;
    for target in ["linux-x64", "linux-arm64", "wasm64"] {
        let listing = release_listing(&root, source, target);
        let calls = |name| {
            let code = instructions(&listing, name);
            code.lines()
                .filter(|l| matches!(l.split_whitespace().next(), Some("callq" | "bl" | "call")))
                .count()
        };
        assert_eq!(calls("unused"), 0, "{target}: {listing}");
        assert_eq!(calls("twice"), 1, "{target}: {listing}");
        assert_eq!(calls("distinct"), 2, "{target}: {listing}");
    }
}

#[test]
fn release_folds_a_recurrence_through_scalar_intrinsics() {
    let root = TestRoot::new("assembly-scalar-intrinsics");
    let source = r#"
Math :: #import "Math";
#import "Bit_Operations";
measure :: (start: float64) -> s32 {
    root := start;
    for i: 1..96 root = Math.sqrt(root + popcount(i));
    if root != 0h4001_D2EE_5911_BF60 return 1;
    return cast(s32) (1000*root);
}
main :: () -> s32 { return measure(1); }
"#;
    for (target, immediate) in [
        ("linux-x64", "$2227"),
        ("linux-arm64", "#2227"),
        ("wasm64", "i32.const 2227"),
    ] {
        let listing = release_listing(&root, source, target);
        let main = instructions(&listing, "main");
        assert!(
            main.contains(immediate) && !main.contains("sqrt"),
            "{target}: {main}"
        );
    }
}

#[test]
fn release_evaluates_private_loops_and_reads_only_the_selected_formatter_state() {
    let root = TestRoot::new("assembly-known-private");
    let source = r#"
#import "Basic";
Port :: struct { index: int; }
show :: (b: *String_Builder, a: Any, data: *void) -> bool {
    if a.type != type_info(Port) return false;
    p := cast(*Port) a.value_pointer;
    append(b, ifx p.index == 2 then "aux" else "main");
    return true;
}
report :: no_inline () -> int { return print("reading=%\n", 1.25); }
main :: () {
    context.print_style.struct_printer = show;
    print("port=%\n", Port.{2});
    report();
    context.print_style.default_format_float = .{trailing_width = 1};
    print("reading=%\n", 1.25);
}
"#;
    for target in ["linux-x64", "linux-arm64", "wasm64"] {
        let listing = release_listing(&root, source, target);
        let main = instructions(&listing, "main");
        for text in [r#" # "port=aux\n""#, r#" # "reading=1.3\n""#] {
            assert!(main.contains(text), "{target}: {main}");
        }
        assert!(
            !main.contains("print_to_builder") && main.contains("report"),
            "{main}"
        );
        let report = instructions(&listing, "report");
        // Do not pay for the fallback builder's stack probe on a hit.
        if target == "linux-x64" {
            assert!(!report.contains("subq $4096, %rsp"), "{report}");
        }
        // Unlike the explicit settings, inherited style is a runtime input:
        // the fast path must retain a real fallback, tested at execution too.
        assert!(
            report.contains(r#" # "reading=1.25\n""#) && report.contains("print"),
            "{target}: {report}"
        );
    }
}

#[test]
fn release_folds_a_non_formatting_loop_over_private_scratch() {
    let root = TestRoot::new("assembly-private-loop");
    let source = r#"
key :: (s:string, dest:*[32]u8) -> s32 {
    n:s32;
    for s {
        if it == #char " " {
            if !n || dest.*[n-1] == #char "_" continue;
            dest.*[n] = #char "_";
        } else dest.*[n] = it;
        n+=1;
    }
    if n && dest.*[n-1] == #char "_" n-=1;
    return n;
}
main :: () -> s32 {
    scratch: [32]u8;
    n:= key("  red  green  blue  ", *scratch);
    return n + scratch[3];
}
"#;
    for (target, literal) in [
        ("linux-x64", "$109"),
        ("linux-arm64", "#109"),
        ("wasm64", "i32.const 109"),
    ] {
        let listing = release_listing(&root, source, target);
        let instructions = listing["functions"][0]["lines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r[1].as_str().unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            instructions.contains(literal)
                && !instructions.contains("green")
                && !instructions.contains("key"),
            "{target}: {listing}"
        );
    }
}

#[test]
fn inspect_file_assembly_keeps_constant_returns_without_guessing_locations() {
    let root = TestRoot::new("assembly-constant-return");
    for (target, operand) in [
        ("linux-x64", "$17"),
        ("linux-arm64", "#17"),
        ("wasm64", "i32.const 17"),
    ] {
        let listing = release_listing(&root, "main :: no_inline () -> s32 { return 17; }", target);
        let funcs = listing["functions"].as_array().unwrap();
        assert_eq!(funcs.len(), 1, "{listing}");
        assert_eq!(funcs[0]["name"], "main");
        assert!(
            funcs[0]["lines"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r[1].as_str().unwrap().contains(operand)),
            "{listing}"
        );
    }
    let listing = release_listing(
        &root,
        r#"#import "Compiler";
#run { options := get_build_options(); options.entry_point_name = "worker"; set_build_options(options); }
worker :: () -> s32 #no_debug { return 17; }"#,
        "linux-x64",
    );
    let func = &listing["functions"][0];
    assert_eq!(func["name"], "worker");
    assert!(
        func["lines"].as_array().unwrap().iter().all(|r| r[0] == 0),
        "{listing}"
    );
}

#[test]
fn inspect_file_assembly_prefers_the_entry_definition_and_excludes_loaded_entries() {
    let root = TestRoot::new("assembly-entry");
    let listing = release_listing(
        &root,
        // A constant result can propagate across even a no_inline call.
        "getpid :: () -> s32 #foreign; main :: no_inline () -> s32 { return getpid(); }",
        "linux-x64",
    );
    let funcs = listing["functions"].as_array().unwrap();
    assert_eq!(funcs.len(), 1);
    assert_eq!(funcs[0]["name"], "main");
    fs::write(root.join("library.jai"), "main :: () -> s32 { return 17; }").unwrap();
    let listing = release_listing(&root, r#"#load "library.jai";"#, "linux-x64");
    assert_eq!(listing["functions"], serde_json::json!([]));
}

#[test]
fn inspect_file_assembly_reports_incompatible_workspace_options() {
    let root = TestRoot::new("assembly-workspace");
    for (change, message) in [
        ("o.emit_debug_info = .NONE;", "debug info"),
        (
            "o.os_target = .WINDOWS; o.cpu_target = .X64; o.output_type = .OBJECT_FILE;",
            "target",
        ),
    ] {
        fs::write(
            root.join("main.jai"),
            format!(
                r#"#import "Compiler";
#run {{ o := get_build_options(); {change} set_build_options(o); }}
main :: () {{}}"#
            ),
        )
        .unwrap();
        let out = jai(&root, &["inspect", "asm", "main.jai", "--jsonl-v1"]);
        assert_eq!(out.status.code(), Some(1));
        let raw = String::from_utf8(out.stdout).unwrap();
        assert!(
            !raw.contains("jai-assembly") && raw.contains(message),
            "{raw}"
        );
    }
    let out = jai(&root, &[
        "inspect",
        "asm",
        "main.jai",
        "--release",
        "--jsonl-v1",
    ]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("-g"));
}

#[test]
fn inspect_file_assembly_previews_scalar_pool_bits_on_linux() {
    let root = TestRoot::new("assembly-scalars");
    let source = r#"f32_scale :: (x: float32) -> float32 #no_context { return x * 1.234567; }
f64_scale :: (x: float64) -> float64 #no_context { return x * -3.141592653589793; }
#program_export "scale" scale :: (x: float32,y: float64) -> float64 #c_call { return cast(float64) f32_scale(x) + f64_scale(y); }
main :: () {}"#;
    for target in ["linux-x64", "linux-arm64"] {
        let listing = release_listing(&root, source, target);
        let scale = listing["functions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["name"] == "scale")
            .unwrap();
        let loads = |op: &str, bits: &str| {
            scale["lines"].as_array().unwrap().iter().any(|row| {
                let text = row[1].as_str().unwrap();
                text.starts_with(op) && text.contains(".LCPI") && text.ends_with(bits)
            })
        };
        if target == "linux-x64" {
            let bits = 1.234567_f32.to_bits();
            assert!(loads("mulss ", &format!(" # {bits:#010x}")), "{scale}");
            assert!(loads("mulsd ", " # 0xc00921fb54442d18"), "{scale}");
        } else {
            assert!(loads("ldr ", " # 0xc00921fb54442d18"), "{scale}");
        }
        assert!(
            listing["functions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["name"] == "main"),
            "{listing}"
        );
    }
}

#[test]
fn release_eliminates_dead_reads_but_keeps_writes_and_possible_nontermination() {
    let root = TestRoot::new("assembly-effects");
    let source = r#"
read_value :: no_inline (x:*int) -> int #no_context { return 2 * x.* + 1; }
step :: no_inline (x:*int) -> int #no_context { x.* += 1; return 2 * x.* + 1; }
fold_view :: no_inline (s: []u8) -> int #no_context {
    result := 0;
    for s result = 9 * result + it;
    return result;
}
#program_export repeated_view :: (p:*u8, n:int) -> int #c_call {
    s: []u8 = .{n, p};
    return fold_view(s) + fold_view(s);
}
#program_export changed_view :: (p:*u8, n:int, dst:*u8) -> int #c_call {
    s: []u8 = .{n, p};
    a := fold_view(s);
    dst.* ^= 1;
    return a + fold_view(s);
}
spin :: no_inline (x:*int) #no_context { while x.* < 0 {} }
lookup :: no_inline (x:*int) -> (int, bool) #no_context { return 3 * x.*, x.* > 7; }
#program_export repeated :: (x:*int) -> int #c_call {
    a, ok := lookup(x);
    b, again := lookup(x);
    if ok && again return a + b;
    return a - b;
}
#program_export changed :: (x:*int, y:*int) -> int #c_call {
    a, ok := lookup(x);
    y.* = 5;
    b, again := lookup(x);
    if ok && again return a + b;
    return a - b;
}
Range :: struct { lo, hi: int; }
interval :: no_inline (p: *int) -> Range #no_context { return .{p.* * 3, p.* + 9}; }
#program_export ranges :: (p:*int) -> int #c_call {
    a := interval(p);
    b := interval(p);
    return a.lo+b.lo+a.hi+b.hi;
}
#program_export changed_ranges :: (p, q:*int) -> int #c_call {
    a := interval(p);
    q.* = 7;
    b := interval(p);
    return a.lo+b.lo+a.hi+b.hi;
}
#program_export analyze :: (x:*int) -> int #c_call {
    read_value(x);
    step(x);
    spin(x);
    return x.*;
}
#program_export sum :: (x:*int) -> int #c_call {
    return read_value(x) + read_value(x);
}
#program_export updated :: (x:*int, y:*int) -> int #c_call {
    a := read_value(x);
    y.* += 2;
    return a + read_value(x);
}
main :: () -> s32 {
    x := 2;
    if analyze(*x) != 3 || x != 3 return 1;
    if sum(*x) != 14 return 2;
    if updated(*x, *x) != 18 || x != 5 return 3;
    b := u8.[2,3];
    if repeated_view(b.data, b.count) != 42 return 4;
    if changed_view(b.data, b.count, b.data) != 51 || b[0] != 3 return 5;
    x = 9;
    if ranges(*x) != 90 || changed_ranges(*x, *x) != 82 return 6;
    x = 9;
    if repeated(*x) != 54 || changed(*x, *x) != 12 || x != 5 return 7;
    return 0;
}
"#;
    for target in ["linux-x64", "linux-arm64", "wasm64"] {
        let listing = release_listing(&root, source, target);
        let calls = |caller: &str, callee: &str| {
            let body = listing["functions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|f| f["name"] == caller)
                .unwrap();
            body["lines"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r[1].as_str().unwrap().split_whitespace().last() == Some(callee))
                .count()
        };
        assert_eq!(calls("analyze", "read_value"), 0, "{listing}");
        assert_eq!(calls("analyze", "step"), 1, "{listing}");
        assert_eq!(calls("analyze", "spin"), 1, "{listing}");
        assert_eq!(calls("sum", "read_value"), 1, "{listing}");
        assert_eq!(calls("updated", "read_value"), 2, "{listing}");
        assert_eq!(calls("repeated_view", "fold_view"), 1, "{listing}");
        assert_eq!(calls("changed_view", "fold_view"), 2, "{listing}");
        if target != "wasm64" {
            assert_eq!(calls("repeated", "lookup"), 1, "{listing}");
            assert_eq!(calls("ranges", "interval"), 1, "{listing}");
        }
        assert_eq!(calls("changed_ranges", "interval"), 2, "{listing}");
        assert_eq!(calls("changed", "lookup"), 2, "{listing}");
        if target == "linux-x64" {
            assert_success(&jai(&root, &["run", "main.jai", "--release"]));
        }
    }
}
