//! Selected `#elsewhere` and `#foreign` references to real C archives and shared libraries.

use std::fs;
use std::process::Command;

use jai_test_support::{TestRoot, require_llvm_tool};

use super::{assert_success, jai};

#[cfg(target_os = "linux")]
#[test]
fn elsewhere_preserves_the_exported_procedure_abi() {
    let root = TestRoot::new("elsewhere-abi");
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .DYNAMIC_LIBRARY;
    o.output_executable_name = "probe";
    o.runtime_support_definitions = .OMIT;
    o.dead_code_elimination = .ALL;
    set_optimization(*o, .OPTIMIZED);
    set_build_options(o, w);
    add_build_file("producer.jai", w);
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("producer.jai"),
        r"#add_context channel: u32;
#program_export sample :: () -> u32 { return 73; }
#program_export adjusted :: (x: u32) -> u32 { return context.channel + x; }
#program_export pair :: (x: u32) -> u32, u32 { return context.channel, x; }
#program_export control :: () -> u32 #c_call { return 91; }
#program_export isolated :: (x: u32) -> u32 #no_context { return x + 1; }
#program_export count_tail :: (xs: ..s32) -> int { return xs.count; }
",
    )
    .unwrap();
    assert_success(&jai(&root, &["meta", "build.jai", "-quiet", "-j", "1"]));
    fs::write(root.join("client.jai"), r#"peer :: #library "probe.so";
#add_context channel: u32;
sample :: () -> u32 #elsewhere peer;
adjusted :: (x: u32) -> u32 #elsewhere peer;
pair :: (x: u32) -> u32, u32 #elsewhere peer;
isolated :: (x: u32) -> u32 #no_context #elsewhere peer;
count_tail :: (xs: ..s32) -> int #elsewhere peer;
invoke :: no_inline (f: #type (u32) -> u32) -> u32 { return f(5); }
control :: () -> u32 #c_call #elsewhere peer;
external :: () -> u32 #foreign peer "control";
#assert #run control() == 91;
libc :: #system_library "libc";
format_count :: (buf: *u8, n: u64, format: *u8, args: ..Any) -> s32 #c_call #elsewhere libc "snprintf";
main :: () -> s32 {
    context.channel = 23;
    if sample() != 73 return 1;
    if invoke(adjusted) != 28 return 2;
    a, b := pair(7);
    if a != 23 || b != 7 return 3;
    if isolated(4) != 5 return 4;
    if count_tail(1, 2, 3) != 3 return 5;
    if control() != 91 || external() != 91 return 6;
    if format_count(null, 0, "%d:%.1f", cast(u8) 12, cast(float) 3.5) != 6 return 7;
    return 0;
}
"#).unwrap();
    assert_success(&jai(&root, &["run", "client.jai", "-quiet", "-j", "1"]));

    for (symbol, declaration, call) in [
        ("sample", "sample :: () -> u32", "sample();"),
        ("sample", "sample :: () -> u32", "f := sample; f();"),
        (
            "isolated",
            "isolated :: (x: u32) -> u32 #no_context",
            "f := isolated; f(4);",
        ),
    ] {
        fs::write(
            root.join("host.jai"),
            format!(
                r#"peer :: #library "probe.so";
{declaration} #elsewhere peer;
#run {{ {call} }}
"#
            ),
        )
        .unwrap();
        let out = jai(&root, &["meta", "host.jai", "-quiet", "-j", "1"]);
        assert_eq!(out.status.code(), Some(1), "{call}: {out:?}");
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(
            error.contains(&format!(
                "#run cannot call external Jai procedure `{symbol}`"
            )),
            "{call}: {error}"
        );
    }
}

fn archive(label: &str) -> TestRoot {
    let root = TestRoot::new(label);
    fs::write(
        root.join("peer.c"),
        "#include <stdint.h>\n\
         int32_t fix_global_counter = 41, fix_step = 31;\n\
         int32_t fix_read_counter(void) { return fix_global_counter; }\n",
    )
    .unwrap();
    for (tool, args) in [
        ("clang", ["-c", "peer.c", "-o", "peer.o"].as_slice()),
        ("llvm-ar", ["rcs", "libpeer.a", "peer.o"].as_slice()),
    ] {
        assert_success(
            &Command::new(require_llvm_tool(tool))
                .current_dir(root.join("."))
                .args(args)
                .output()
                .unwrap(),
        );
    }
    root
}

fn run_archive(root: &TestRoot, source: &str) -> std::process::Output {
    fs::write(
        root.join("main.jai"),
        format!("#import \"Basic\";\npeer :: #library \"libpeer.a\";\n{source}"),
    )
    .unwrap();
    jai(root, &[
        "run",
        "main.jai",
        "-o",
        "peer-test",
        "-quiet",
        "-j",
        "1",
    ])
}

#[test]
fn workspace_library_search_keeps_the_issuing_directory_and_order() {
    let root = TestRoot::new("library-directory-order");
    let name = if cfg!(windows) {
        "jaiselect.lib"
    } else {
        "libjaiselect.a"
    };
    for (dir, result) in [("nested/z first", 73), ("nested/a second", 19)] {
        fs::create_dir_all(root.join(dir)).unwrap();
        fs::write(
            root.join("peer.c"),
            format!("int select_path(void) {{ return {result}; }}"),
        )
        .unwrap();
        super::build_abi_peer(&root, "peer.c", &[]);
        fs::rename(root.join("libpeer.a"), root.join(dir).join(name)).unwrap();
    }
    fs::write(
        root.join("client.jai"),
        r#"
peer :: #system_library "jaiselect";
select_path :: () -> s32 #foreign peer;
main :: () -> s32 { return select_path(); }
"#,
    )
    .unwrap();
    for (output, first, second, phase, result) in [
        ("early", "z first", "a second", None, 73),
        ("reversed", "a second", "z first", None, 19),
        (
            "emitted",
            "z first",
            "a second",
            Some("ALL_TARGET_CODE_BUILT"),
            73,
        ),
        (
            "writing",
            "a second",
            "z first",
            Some("PRE_WRITE_EXECUTABLE"),
            19,
        ),
    ] {
        let (early, late) = phase.map_or(("register(w);", String::new()), |phase| {
            (
                "",
                format!(
                    r#"
    while true {{
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .{phase} register(w);
        if m.kind == .COMPLETE break;
    }}
    compiler_end_intercept(w);"#
                ),
            )
        });
        let intercept = if phase.is_some() {
            "compiler_begin_intercept(w, .SKIP_ALL);"
        } else {
            ""
        };
        fs::write(
            root.join("build.jai"),
            format!(
                r#"
#import "Basic";
#import "Compiler";
register :: (w: Workspace) {{
    assert(set_working_directory("nested"));
    compiler_add_library_search_directory("{first}", w);
    compiler_add_library_search_directory("{second}", w);
    compiler_add_library_search_directory("{first}", w);
    assert(set_working_directory(".."));
}}
#run {{
    w := compiler_create_workspace();
    {early}
    o := get_build_options(w);
    o.stack_trace = !o.stack_trace; // Reconfigure Preload before admitting source.
    o.output_executable_name = "{output}";
    set_build_options(o, w);
    {intercept}
    add_build_file("client.jai", w);
    {late}
}}
"#
            ),
        )
        .unwrap();
        assert_success(&jai(&root, &["meta", "build.jai", "-quiet", "-j", "1"]));
        let run = Command::new(root.join(super::host_executable(output)))
            .output()
            .unwrap();
        assert_eq!(run.status.code(), Some(result), "{first}: {run:?}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn no_dll_prefers_the_archive_only_at_native_link_time() {
    let root = archive("library-choice");
    fs::write(
        root.join("shared.c"),
        "int fix_global_counter = 73; int fix_read_counter(void) { return fix_global_counter; }",
    )
    .unwrap();
    assert_success(
        &Command::new(jai_test_support::require_host_tool("cc"))
            .current_dir(root.path())
            .args(["-shared", "-fPIC", "shared.c", "-o", "libpeer.so"])
            .output()
            .unwrap(),
    );
    for (directive, expected) in [
        ("library", 73),
        ("library,no_dll", 41),
        ("foreign_library,no_dll", 41),
    ] {
        fs::write(
            root.join("main.jai"),
            format!(
                r#"
plain :: #library "./libpeer";
peer :: #{directive} "./libpeer";
fix_read_counter :: () -> s32 #foreign peer;
fix_global_counter: s32 #elsewhere peer;
read :: () -> s32 {{ return fix_global_counter; }}
#assert #run read() == 73;
#assert #run fix_read_counter() == 73;
main :: () -> s32 {{ if read() != fix_read_counter() return 1; return read(); }}
"#
            ),
        )
        .unwrap();
        let run = jai(&root, &[
            "run", "main.jai", "-o", "choice", "-quiet", "-j", "1",
        ]);
        assert_eq!(run.status.code(), Some(expected), "{directive}: {run:?}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn cross_library_uses_host_image_without_rewriting_the_link_request() {
    use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest, Target};
    use jai_session::{SessionConfig, build_native_program, check_entry};

    let root = TestRoot::new("cross-library");
    fs::create_dir(root.join("private")).unwrap();
    fs::write(
        root.join("peer.c"),
        "int host_count = 43; int answer(void) { return 42; }",
    )
    .unwrap();
    assert_success(
        &Command::new(jai_test_support::require_host_tool("cc"))
            .current_dir(root.path())
            .args(["-shared", "-fPIC", "peer.c", "-o", "private/Peer-2.0.so"])
            .output()
            .unwrap(),
    );
    let source = root.join("main.jai");
    let binding = root.join("private/binding.jai");
    let caller = r#"
#load "private/binding.jai";
// This standalone session has no Preload to supply an implicit Context.
invoke :: (callback: #type () -> s32 #c_call) -> s32 #no_context { return callback(); }
#assert #run answer() == 42;
#assert #run invoke(answer) == 42;
read :: () -> s32 #no_context { return host_count; }
#assert #run read() == 43;
#program_export "main" main :: () -> s32 #c_call { return answer(); }
"#;
    fs::write(&source, caller).unwrap();
    for (target, link_file) in [
        (Target::WindowsX64, "Peer-2.0"),
        (Target::MacosX64, "Peer-2.0.dylib"),
    ] {
        let config = SessionConfig {
            target,
            ..SessionConfig::default()
        };
        let declare = |name: &str| {
            fs::write(
                &binding,
                format!(
                    r#"
#scope_file
peer :: #library,no_static_library "{name}";
#scope_export
host_count: s32 #elsewhere peer;
answer :: () -> s32 #foreign peer;
"#
                ),
            )
            .unwrap();
        };
        declare("Peer-2.0");
        let built = build_native_program(&source, &config).unwrap();
        assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
        let [library] = built.libraries.as_slice() else {
            panic!("expected one library")
        };
        assert_eq!(
            library.identity,
            ResolvedLibraryRequest::External(if target == Target::WindowsX64 {
                LinkerLibraryIdentity::ImportLibrary(root.join("private").join(link_file))
            } else {
                LinkerLibraryIdentity::Path(root.join("private").join(link_file))
            })
        );
        assert_eq!(library.spec.as_ref().unwrap().name, "Peer-2.0");
        assert!(library.symbols.keys().map(AsRef::as_ref).eq(["answer"]));

        let both = root.join("both.jai");
        fs::write(
            &both,
            caller.replace("return answer();", "return answer() + read();"),
        )
        .unwrap();
        let with_data = build_native_program(&both, &config).unwrap();
        assert!(
            with_data.checked.is_ok(),
            "{:?}",
            with_data.checked.diagnostics()
        );
        let [joint] = with_data.libraries.as_slice() else {
            panic!("expected one library");
        };
        assert_eq!(joint.identity, library.identity);
        assert!(
            joint
                .symbols
                .keys()
                .map(AsRef::as_ref)
                .eq(["answer", "host_count"])
        );

        // The working sibling above must not rescue an explicit archive.
        declare("Peer-2.0.LIB");
        let checked = check_entry(&source, &config).unwrap();
        assert!(!checked.is_ok());
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains("cannot load host library")
                    && d.message.contains("Peer-2.0.LIB")),
            "{:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn foreign_callable_constants_select_only_their_own_archive() {
    let root = archive("foreign-constant-only");
    let run = run_archive(
        &root,
        r#"
        unused :: #library "not-a-link-input.a";
        other :: () -> s32 #foreign unused "fix_read_counter";
        read_counter :: () -> s32 #foreign peer "fix_read_counter";
        Slot :: struct { read: #type () -> s32 #c_call = other; }
        selected :: Slot.{ read_counter };
        abs :: (n: s32) -> s32 #foreign;
        magnitude :: abs;
        main :: () {
            local := selected;
            print("% %\n", local.read(), magnitude(-17));
        }
        "#,
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"41 17\n");
}

#[test]
fn explicit_elsewhere_alias_links_alongside_a_foreign_procedure() {
    let root = archive("elsewhere-explicit-with-procedure");
    fs::write(
        root.join("Libraries.jai"),
        r#"api :: #library "libpeer.a";"#,
    )
    .unwrap();
    let run = run_archive(
        &root,
        r#"
        Libraries :: #import,file "Libraries.jai";
        api :: #library "not-a-link-input.a";
        counter: s32 #elsewhere Libraries.api "fix_global_" "counter";
        read_counter :: () -> s32 #foreign Libraries.api "fix_read_" "counter";
        main :: () {
            print("% %\n", counter, read_counter());
            counter = 72;
            print("%\n", read_counter());
        }
        "#,
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"41 41\n72\n");
}

#[test]
fn explicit_elsewhere_alias_is_a_data_only_library_edge() {
    let root = archive("elsewhere-explicit-data-only");
    let run = run_archive(
        &root,
        r#"
        counter: s32 #elsewhere peer "fix_global_counter";
        escaped: s32 #elsewhere peer "fix_global_coun\x74er";
        main :: () {
            print("%\n", counter);
            counter = 72;
            print("%\n", escaped);
        }
        "#,
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"41\n72\n");
}

#[test]
fn implicit_elsewhere_name_is_a_data_only_library_edge() {
    let root = archive("elsewhere-implicit-data-only");
    let run = run_archive(
        &root,
        r#"
        unused :: #library "not-a-link-input.a";
        unreferenced: s32 #elsewhere unused;
        fix_global_counter, fix_step: s32 #elsewhere peer;
        main :: () {
            p := *fix_global_counter;
            print("%\n", p.*);
            p.* += fix_step;
            print("%\n", fix_global_counter);
        }
        "#,
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"41\n72\n");
}

#[test]
fn missing_elsewhere_symbol_is_rejected_by_the_linker() {
    let root = archive("elsewhere-missing-symbol");
    let run = run_archive(
        &root,
        r#"
        unused :: #library,link_always "libpeer.a";
        absent: s32 #elsewhere peer "fix_missing_global";
        main :: () { print("%\n", absent); }
        "#,
    );
    assert_eq!(run.status.code(), Some(1));
    assert!(run.stdout.is_empty());
    assert_eq!(
        fs::symlink_metadata(root.join("peer-test"))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::NotFound,
    );
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(
        stderr.contains("undefined symbol: fix_missing_global"),
        "{stderr}"
    );
    assert!(stderr.contains("absent: s32 #elsewhere peer"), "{stderr}");
    assert!(
        stderr.contains("link input `") && stderr.contains("libpeer.a`"),
        "{stderr}"
    );
}

#[test]
fn global_foreign_reference_survives_ctfe_reset_and_retention() {
    let root = TestRoot::new("global-foreign");
    fs::write(
        root.join("main.jai"),
        r#"
unused :: #system_library "not-a-link-input";
other :: (n: s32) -> s32 #foreign unused "toupper";
libc :: #system_library "c";
upper :: (n: s32) -> s32 #foreign libc "toupper";
magnitude :: (n: s32) -> s32 #foreign libc "abs";
op: #type (n: s32) -> s32 #c_call = upper;
#no_reset saved: #type (n: s32) -> s32 #c_call;
probe :: () -> s32 {
    saved = op;
    op = magnitude;
    return saved(97);
}
observed :: #run probe();
main :: () -> s32 {
    if observed != 65 return 1;
    if op(97) != 65 return 2;
    return saved(98);
}
"#,
    )
    .unwrap();
    for args in [
        &["run", "main.jai", "-quiet"][..],
        &["run", "main.jai", "-quiet", "--release"][..],
    ] {
        let run = jai(&root, args);
        assert_eq!(run.status.code(), Some(66), "{run:?}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn retained_foreign_reference_selects_only_its_declared_library() {
    let root = TestRoot::new("retained-foreign");
    fs::write(
        root.join("main.jai"),
        r#"
unused :: #system_library "not-a-link-input";
other :: (n: s32) -> s32 #foreign unused "abs";
libc :: #system_library "c";
magnitude :: (n: s32) -> s32 #foreign libc "abs";
#no_reset op: #type (n: s32) -> s32 #c_call;
#run { op = magnitude; }
main :: () -> s32 { return op(-42); }
"#,
    )
    .unwrap();
    for args in [
        &["run", "main.jai", "-quiet"][..],
        &["run", "main.jai", "-quiet", "--release"][..],
    ] {
        let run = jai(&root, args);
        assert_eq!(run.status.code(), Some(42), "{run:?}");
    }
}

#[test]
fn conditional_foreign_store_preserves_the_initial_callback() {
    let root = TestRoot::new("conditional-callback");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
libc :: #system_library "c";
magnitude :: (n: s32) -> s32 #foreign libc "abs";
initial :: (n: s32) -> s32 #c_call { return 65; }
op: #type (n: s32) -> s32 #c_call = initial;
choose :: (change: bool) -> s32 {
    selected := op;
    if change { selected = magnitude; }
    return selected(-97);
}
kept :: #run choose(false);
changed :: #run choose(true);
main :: () {
    print("% %\n", kept, changed);
}
"#,
    )
    .unwrap();
    let run = jai(&root, &["run", "main.jai", "-quiet", "-j", "1"]);
    assert_success(&run);
    assert_eq!(run.stdout, b"65 97\n");
}

#[test]
fn indirect_helper_call_preserves_the_callback_argument() {
    let root = TestRoot::new("helper-callback");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
libc :: #system_library "c";
magnitude :: (n: s32) -> s32 #foreign libc "abs";
initial :: (n: s32) -> s32 #c_call { return 65; }
Op :: #type (n: s32) -> s32 #c_call;
Route :: #type (f: Op) -> s32;
invoke :: (f: Op) -> s32 { return f(-97); }
alternate :: (f: Op) -> s32 { return 100 + f(-41); }
route: Route = invoke;
choose :: (change: bool, use_foreign: bool) -> s32 {
    if invoke(magnitude) != 97 return 2;
    selected := route;
    if change { selected = alternate; }
    f: Op = initial;
    if use_foreign { f = magnitude; }
    return selected(f);
}
original_local :: #run choose(false, false);
original_foreign :: #run choose(false, true);
alternate_local :: #run choose(true, false);
alternate_foreign :: #run choose(true, true);
main :: () {
    print("% % % %\n", original_local, original_foreign, alternate_local, alternate_foreign);
}
"#,
    )
    .unwrap();
    let run = jai(&root, &["run", "main.jai", "-quiet", "-j", "1"]);
    assert_success(&run);
    assert_eq!(run.stdout, b"65 97 165 141\n");
}

fn datum_peer(label: &str, body: &str) -> TestRoot {
    let root = TestRoot::new(label);
    fs::write(
        root.join("datum.c"),
        r#"
#include <stdint.h>
#ifdef _WIN32
#define API __declspec(dllexport)
#else
#define API __attribute__((visibility("default")))
#endif
typedef int32_t (*Unary)(int32_t);
API Unary datum_callback;
static Unary saved;
API void save_callback(void) { saved = datum_callback; datum_callback = 0; }
API int32_t invoke_saved(void) { return saved ? saved(40) : -1; }
API Unary *callback_slot(void) { return &datum_callback; }
API int32_t datum_counter = -13;
API int32_t datum_update(int32_t *p) {
    if (p != &datum_counter) return -1;
    *p += 20;
    return datum_counter;
}
API int32_t datum_read(void) { return datum_counter; }
"#,
    )
    .unwrap();
    let flags: &[&str] = if cfg!(windows) {
        &["-shared", "-Wl,/implib:libdatum.lib", "-o", "libdatum.dll"]
    } else if cfg!(target_os = "macos") {
        &[
            "-dynamiclib",
            "-Wl,-install_name,@loader_path/libdatum.dylib",
            "-o",
            "libdatum.dylib",
        ]
    } else {
        &["-shared", "-fPIC", "-o", "libdatum.so"]
    };
    assert_success(
        &Command::new(require_llvm_tool("clang"))
            .current_dir(root.path())
            .arg("datum.c")
            .args(flags)
            .output()
            .unwrap(),
    );
    fs::write(
        root.join("main.jai"),
        format!(
            r#"
peer :: #library,no_static_library "./libdatum";
counter: s32 #elsewhere peer "datum_counter";
{body}
"#
        ),
    )
    .unwrap();
    root
}

#[test]
fn shared_datum_has_c_address_and_fresh_state_per_process() {
    let root = datum_peer(
        "datum-address",
        r#"
datum_counter: s32 #elsewhere peer;
datum_update :: (p: *s32) -> s32 #foreign peer;
datum_read :: () -> s32 #foreign peer;
ADDRESS :: cast(*s32) *counter;
END :: cast(*s32) (cast(*u8) ADDRESS + 4);
probe :: (replacement: s32) -> s32 {
    if counter != -13 return 1;
    p := ADDRESS;
    if p == null || p != *datum_counter || END != p + 1 return 8;
    if datum_update(p) != 7 return 2;
    if datum_counter != 7 return 3;
    datum_counter = replacement;
    if p.* != replacement return 4;
    if counter != replacement return 5;
    return datum_read();
}
observed :: #run probe(53);
main :: () -> s32 {
    if observed != 53 return 6;
    return probe(79);
}
"#,
    );
    let run = jai(&root, &[
        "run",
        "main.jai",
        "-o",
        "datum-test",
        "-quiet",
        "-j",
        "1",
    ]);
    assert_eq!(run.status.code(), Some(79), "{run:?}");
}

#[test]
fn shared_datum_cold_store_keeps_callback_and_does_not_replay_rhs() {
    let root = datum_peer(
        "datum-callback",
        r#"
Unary :: #type (n: s32) -> s32 #c_call;
datum_callback: Unary #elsewhere peer;
save_callback :: () #foreign peer;
invoke_saved :: () -> s32 #foreign peer;
callback_slot :: () -> *Unary #foreign peer;
first :: (n: s32) -> s32 #c_call { return n+1; }
second :: (n: s32) -> s32 #c_call { return n+2; }
select_first :: (calls: *s32) -> Unary { calls.* += 1; return first; }
probe :: () -> bool {
    calls: s32;
    datum_callback = select_first(*calls);
    if calls != 1 return false;
    save_callback();
    p := callback_slot();
    p.* = second;
    if invoke_saved() != 41 return false;
    save_callback();
    datum_callback = first;
    return invoke_saved() == 42;
}
#assert #run probe();
main :: () {}
"#,
    );
    assert_success(&jai(&root, &["check", "main.jai", "--no-color"]));
}

#[test]
fn shared_datum_resolution_waits_for_executed_load() {
    let root = datum_peer(
        "datum-demand",
        r#"
absent: s32 #elsewhere peer "datum_missing_counter";
choose :: (missing: bool) -> s32 {
    if missing return absent;
    return counter;
}
#load "selection.jai";
main :: () -> s32 { return selected; }
"#,
    );
    let check = |missing: bool| {
        fs::write(
            root.join("selection.jai"),
            format!("selected :: #run choose({missing});"),
        )
        .unwrap();
        jai(&root, &["check", "main.jai", "--no-color"])
    };
    assert_success(&check(false));
    let failed = check(true);
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
    let stderr = String::from_utf8_lossy(&failed.stderr);
    assert!(
        stderr.contains("cannot resolve symbol `datum_missing_counter`"),
        "{stderr}"
    );
}

#[test]
fn shared_datum_host_address_cannot_escape_run() {
    let root = datum_peer(
        "datum-escape",
        r#"
address :: () -> *s32 { return *counter; }
escaped :: #run address();
main :: () -> s32 { return escaped.*; }
"#,
    );
    let failed = jai(&root, &["check", "main.jai", "--no-color"]);
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
    let stderr = String::from_utf8_lossy(&failed.stderr);
    assert!(
        stderr.contains("cannot use a compile-time address as a `*s32` constant"),
        "{stderr}"
    );
}

/// Native code owns `#elsewhere` storage, so a word read back from it is a
/// native value even when Jai code wrote a compile-time address there.
#[test]
fn pointer_read_back_from_native_storage_is_not_retained_as_compile_time_storage() {
    let root = datum_peer(
        "datum-pointer-readback",
        r#"
slot: *u8 #elsewhere peer "datum_callback";
#no_reset storage: [4] u8;
#no_reset kept: *u8;
#run { slot = storage.data; kept = slot; }
main :: () -> s32 { return 0; }
"#,
    );
    let failed = jai(&root, &[
        "run",
        "main.jai",
        "-o",
        "datum-readback",
        "--no-color",
    ]);
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
    let stderr = String::from_utf8_lossy(&failed.stderr);
    assert!(
        stderr.contains("cannot emit a process-local address in retained data"),
        "{stderr}"
    );
}

#[test]
fn integer_read_back_from_native_storage_is_retained_as_a_number() {
    let root = datum_peer(
        "datum-integer-readback",
        r#"
number: u64 #elsewhere peer "datum_callback";
#no_reset kept: u64;
#run { number = 42; kept = number; }
main :: () -> s32 { if kept != 42 return 1; return 0; }
"#,
    );
    assert_success(&jai(&root, &[
        "run",
        "main.jai",
        "-o",
        "datum-number",
        "--no-color",
    ]));
}
