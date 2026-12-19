//! Exercise Context composition and call-frame lifetime through the installed command.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use jai_test_support::TestRoot;

fn jai(root: &TestRoot, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .args(args)
        .args(["-quiet", "--no-color"])
        .output()
        .unwrap()
}

fn success(output: Output) -> Vec<u8> {
    assert!(
        output.status.success(),
        "{}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

#[test]
fn hosted_jai_and_c_entries_return_status_to_the_caller() {
    let root = TestRoot::new("hosted-entry-status");
    for (convention, status) in [("#no_context", 37), ("#c_call", 41)] {
        fs::write(
            root.join("main.jai"),
            format!("main :: () -> s32 {convention} {{ return {status}; }}"),
        )
        .unwrap();
        success(jai(&root, &["build", "main.jai", "-o", "entry"]));
        assert_eq!(
            Command::new(root.join("entry")).status().unwrap().code(),
            Some(status)
        );
    }
}

#[test]
fn context_extensions_cannot_redeclare_the_wrapper_field() {
    let root = TestRoot::new("context-wrapper-field");
    for (line, declaration) in [
        (1, "#add_context base: s64;"),
        (
            2,
            "Options :: struct { payload: s64; }\n#add_context using base: Options;",
        ),
        (1, "#add_context base :: 7;"),
    ] {
        fs::write(
            root.join("main.jai"),
            format!("{declaration}\nmain :: () {{}}"),
        )
        .unwrap();
        let output = jai(&root, &["build", "main.jai", "-j", "1"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{stderr}");
        assert!(
            stderr.contains(&format!(
                "main.jai:{line},1: Error: duplicate Context member `base`"
            )) && !stderr.contains("Internal compiler error"),
            "{stderr}"
        );
    }

    fs::write(
        root.join("main.jai"),
        r#"#add_context sample: s32 = 42;
main :: () -> s32 {
    if context.base.thread_index != context.thread_index return 1;
    return context.sample;
}
"#,
    )
    .unwrap();
    success(jai(&root, &["build", "main.jai", "-j", "1", "-o", "entry"]));
    assert_eq!(
        Command::new(root.join("entry")).status().unwrap().code(),
        Some(42)
    );
}

#[test]
fn a_direct_run_gets_the_context_descriptor_without_a_formatter() {
    let root = TestRoot::new("context-descriptor");
    // Compile separately: an observer in one body must not mask a missing
    // dependency through a different spelling or helper.
    for probe in [
        "probe :: () -> bool { return context.context_info == cast(*Type_Info_Struct) type_info(#Context); }",
        "probe :: () -> bool { return context.base.context_info != null; }",
        "probe :: () -> bool { using base := context.base; return context_info != null; }",
        r#"
probe :: () -> bool {
    // The Preload ABI puts thread_index immediately after the descriptor.
    service := cast(*u8) *context.thread_index;
    return (cast(**Type_Info_Struct) (service - size_of(*void))).* != null;
}"#,
        r#"
read_info :: () -> bool { return context.context_info != null; }
Callback :: #type () -> bool;
cb: Callback;
#run { cb = read_info; }
probe :: () -> bool { return cb(); }"#,
        r#"
read_info :: (b: *Context_Base) -> *Type_Info_Struct { return b.context_info; }
probe :: () -> bool { return read_info(*context) != null; }"#,
    ] {
        fs::write(
            root.join("main.jai"),
            format!("{probe}\n#assert #run probe();\nmain :: () {{}}"),
        )
        .unwrap();
        success(jai(&root, &["check", "main.jai", "-j", "1"]));
    }
}

#[test]
fn a_context_callback_can_run_an_independent_computation_but_not_itself() {
    let root = TestRoot::new("context-callback");
    let source = r#"
Hooks :: struct { read: () -> s32; }
Config :: struct { hooks := Hooks.{measure}; }
Bias :: struct { values: [1]s32 = .[2]; }
#add_context config: Config;
#add_context bias: Bias;
compute :: () -> s32 {
    sum := 36 + cast(s32) context.base.thread_index;
    for context.bias.values sum += it;
    return sum + context.bias.values[0];
}
measure :: () -> s32 { N :: #run compute(); return N + context.bias.values[0]; }
probe :: () -> s32 {
    item: Config = ---;
    info := cast(*Type_Info_Struct) type_info(Config);
    if !info.initializer return 1;
    info.initializer(*item);
    if item.hooks.read() != 42 return 2;
    return context.config.hooks.read();
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#;
    fs::write(root.join("main.jai"), source).unwrap();
    success(jai(&root, &["build", "main.jai", "-o", "entry"]));
    assert_eq!(
        Command::new(root.join("entry")).status().unwrap().code(),
        Some(42)
    );

    fs::write(
        root.join("main.jai"),
        source.replace(
            "return sum + context.bias.values[0];",
            "return context.config.hooks.read();",
        ),
    )
    .unwrap();
    let output = jai(&root, &["check", "main.jai"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && stderr.contains("semantic dependency cycle")
            && stderr.contains("`measure` waits for `#run`")
            && stderr.contains("`#run` waits for `measure`"),
        "{stderr}"
    );
}

#[test]
fn a_borrow_of_inline_storage_can_observe_adjacent_context_fields() {
    let root = TestRoot::new("context-borrow");
    // Each spelling must work independently: a different borrow in the same
    // graph would also install the adjacent default and mask a missing edge.
    for probe in [
        "p := *context.offset.values[0]; return p[1] == 27;",
        "p := context.offset.values.data; return p[1] == 27;",
        "for * context.offset.values return it[1] == 27; return false;",
    ] {
        fs::write(
            root.join("main.jai"),
            format!(
                r#"
Offset :: struct {{ values: [1]s64; }}
#add_context offset: Offset;
#add_context adjacent: s64 = 27;
probe :: () -> bool {{ {probe} }}
#assert #run probe();
main :: () {{}}
"#
            ),
        )
        .unwrap();
        success(jai(&root, &["check", "main.jai"]));
    }
}

#[test]
fn a_run_contributing_a_field_sees_its_own_context_layout() {
    let root = TestRoot::new("context-snapshot");
    fs::write(
        root.join("main.jai"),
        r#"
Token :: struct(T: Type) { x: int; }
Tag :: struct { subject: Type; }
Envelope :: struct { tag := Tag.{#Context}; }
matches_token :: ($T: Type) -> bool {
    token := type_info(Token(T));
    p := token.specified_parameters[0];
    return (cast(*Type) (token.constant_storage.data + p.offset_into_constant_storage)).* == T;
}
current_token :: () -> bool {
    out: Envelope = ---;
    info := cast(*Type_Info_Struct) type_info(Envelope);
    if !info.initializer return false;
    info.initializer(*out);
    if out.tag.subject != #Context return false;
    return matches_token(#Context) && matches_token(Envelope);
}
probe :: () -> bool {
    if !current_token() return false;
    info := context.context_info;
    if info == null || info != cast(*Type_Info_Struct) type_info(#Context) return false;
    for member: info.members if member.name == "added" return false;
    return true;
}
#add_context added := #run probe();
see :: () -> bool {
    if !context.added || !current_token() return false;
    info := (cast(**Type_Info_Struct) *context).*;
    if info == null || info != cast(*Type_Info_Struct) type_info(#Context) return false;
    for member: info.members if member.name == "added" return true;
    return false;
}
#assert #run see();
main :: () {}
"#,
    )
    .unwrap();
    success(jai(&root, &["check", "main.jai"]));
}

#[test]
fn a_metadata_type_query_and_base_services_leave_context_open() {
    let root = TestRoot::new("context-open");
    fs::write(
        root.join("main.jai"),
        r##"
generate :: () -> string {
    #assert type_of(context.context_info) == *Type_Info_Struct;
    if context.base.thread_index == 0 return "#add_context extra: s64 = 42;";
    return "#assert false;";
}
#insert #run generate();
probe :: () -> s64 { return context.extra; }
#assert #run probe() == 42;
main :: () {}
"##,
    )
    .unwrap();
    success(jai(&root, &["check", "main.jai", "-j", "1"]));
}

const VERIFY: &str = r#"
seed :: () -> s64 {return 40;}
#add_context sample: s64 = (#run seed()) + 2;
#add_context Counter_Type :: s32;
#add_context expected :: 42;
#add_context inferred := 3;
verify :: () -> s32 {
    info := context.context_info;
    if info == null || info != cast(*Type_Info_Struct)type_info(#Context) return 1;
    if info.runtime_size != size_of(Context_Base) + 16 return 2;
    found := false;
    for member: info.members {
        if member.name == "sample" {
            p := cast(*s64)(cast(*u8)(*context) + member.offset_in_bytes);
            found = p == *context.sample && p.* == context.expected;
        }
    }
    if !found || context.inferred != 3 return 3;
    if context.default_allocator.proc == null return 5;
    local: context.Counter_Type = 7;
    if size_of(type_of(local)) != 4 return 4;
    return 0;
}
leaf :: (caller: *Stack_Trace_Node) -> s32 {
    node := context.stack_trace;
    if node == null || node.next != caller || caller == null return 10;
    if node.call_depth != caller.call_depth + 1 || node.info.name != "leaf" return 11;
    if node.hash == caller.hash || node.info.procedure_address == null return 12;
    if node.info.location.line_number == 0 || node.line_number == 0 return 13;
    if context.sample != 88 return 14;
    return 0;
}
check :: () -> s32 {
    problem := verify(); if problem != 0 return problem;
    caller := context.stack_trace;
    if caller == null || caller.info.name != "check" return 20;
    problem = leaf(caller,, sample=88);
    if problem != 0 return problem;
    if context.stack_trace != caller || context.sample != 42 return 21;
    return 0;
}
#run { write_number(check()); write_string("\n"); }
main :: () -> s32 { return check(); }
"#;

#[test]
fn initialized_extensions_metadata_and_live_frames_match_ctfe_and_native() {
    let root = TestRoot::new("context-native");
    fs::write(root.join("main.jai"), VERIFY).unwrap();
    assert_eq!(success(jai(&root, &["run", "main.jai"])), b"0\n");
}

#[test]
fn wasm64_startup_publishes_the_same_metadata_and_chain() {
    let root = TestRoot::new("context-wasm64");
    fs::write(root.join("main.jai"), VERIFY).unwrap();
    assert_eq!(
        success(jai(&root, &["build", "main.jai", "--target", "wasm64"])),
        b"0\n"
    );
    let run = Command::new("wasmtime")
        .args([
            "run",
            "-W",
            "memory64,unknown-imports-trap",
            "--invoke",
            "main",
        ])
        .arg(root.join("main.wasm"))
        .args(["0", "0"])
        .output()
        .expect("wasmtime is required for wasm64 execution");
    assert_eq!(success(run), b"0\n");
}

#[test]
fn disabled_tracing_preserves_a_null_head() {
    let root = TestRoot::new("context-trace-disabled");
    fs::write(
        root.join("main.jai"),
        r#"#import "Compiler";
#run { options := get_build_options(); options.stack_trace = false; set_build_options(options); }
inner :: () -> s32 { if context.stack_trace != null return 1; return 0; }
main :: () -> s32 { return inner(); }"#,
    )
    .unwrap();
    success(jai(&root, &["run", "main.jai"]));
}

#[test]
fn namespace_constants_resolve_in_the_contributing_module() {
    // Reuse the cross-module fixture: two aliases of one module instance,
    // a private imported namespace, a callable and a branch-selected constant.
    let root = TestRoot::new("context-namespace");
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../jai_driver/tests/fixtures/context_namespace");
    let source = fixture.join("main.jai");
    let output = jai(&root, &[
        "run",
        source.to_str().unwrap(),
        "--modules-dir",
        fixture.to_str().unwrap(),
        "-o",
        root.join("check").to_str().unwrap(),
    ]);
    assert_eq!(
        output.status.code(),
        Some(42),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn pushing_a_context_copies_its_value_in_ctfe_and_native_code() {
    let root = TestRoot::new("context-copy");
    fs::write(
        root.join("main.jai"),
        r#"
#add_context sample: int;
set_sample :: () { context.sample = 42; }
check :: () -> s32 {
    context.sample = 5;
    push_context context { set_sample(); if context.sample != 42 return 1; }
    if context.sample != 5 return 2;
    copy := context;
    copy.sample = 7;
    push_context copy {
        if context.sample != 7 return 3;
        set_sample();
    }
    if copy.sample != 7 || context.sample != 5 return 4;
    return 0;
}
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
    )
    .unwrap();
    success(jai(&root, &["run", "main.jai"]));
}

#[test]
fn returned_context_pointers_project_the_selected_storage_in_ctfe_and_native_code() {
    let root = TestRoot::new("context-pointer");
    fs::write(
        root.join("main.jai"),
        r#"
#add_context sample: s32 = 42;
#add_context expected :: 19;
select_context :: (value: *#Context, visits: *s32) -> *Context #no_context {
    visits.* += 1;
    return value;
}
update :: (value: *Context) -> s32 #no_context {
    visits: s32;
    select_context(value, *visits).sample = value.expected;
    if visits != 1 || select_context(value, *visits).sample != 19 return 1;
    if visits != 2 || *value.sample != *value.*.sample return 2;
    select_context(value, *visits).thread_index = 7;
    if visits != 3 || value.base.thread_index != 7 return 3;
    return 0;
}
exercise :: () -> s32 {
    context.sample = 6;
    other: #Context;
    if update(*other) != 0 || other.sample != 19 || context.sample != 6 return 4;
    if update(*context) != 0 || context.sample != 19 return 5;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#,
    )
    .unwrap();
    success(jai(&root, &["run", "main.jai"]));
}

#[test]
fn bare_push_uses_the_lexical_context_or_typed_defaults_in_ctfe_and_native_code() {
    let root = TestRoot::new("context-bare");
    fs::write(
        root.join("main.jai"),
        r#"
#add_context sample: s32 = 42;
read :: () -> s32 { return context.sample; }
change :: (n: s32) { context.sample = n; }
branch :: (flag: s32) -> s32 {
    if flag == 1 {
        push_context,defer_pop;
        change(89);
        return read();
    }
    if flag == {
        case 2;
            push_context,defer_pop;
            change(93);
            return read();
        case;
            return read();
    }
}
#program_export
EfiMain :: (n: s32) -> s32 #c_call {
    // The sample call has no runtime Context argument.
    saved: type_of(read());
    push_context {
        if read() != 42 || context.allocator.proc == null return 1;
        context.sample = n;
        push_context {
            if read() != n return 2;
            defer saved = read();
            change(91);
        }
        if saved != 91 || read() != n return 3;
    }
    push_context,defer_pop;
    if context.sample != 42 return 4;
    return 0;
}
start :: () #expand { `push_context,defer_pop; }
worker :: () -> s32 #no_context {
    start();
    context.sample = 6;
    return read();
}
check :: () -> s32 {
    context.sample = 17;
    push_context {
        if read() != 17 return 10;
        change(41);
        if EfiMain(12) != 0 || worker() != 6 return 11;
        if branch(1) != 89 || branch(2) != 93 || branch(0) != 41 return 12;
    }
    if read() != 17 return 13;
    return 0;
}
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
    )
    .unwrap();
    success(jai(&root, &["run", "main.jai"]));
}

#[test]
fn contextless_entry_requires_a_push_at_the_use_site() {
    let root = TestRoot::new("context-scope");
    for (signature, body) in [
        ("#c_call", "push_context { read(); } return context.sample;"),
        ("#no_context", "{ push_context,defer_pop; } return read();"),
        ("#c_call", "push_context context { return read(); }"),
    ] {
        let source = format!(
            "#add_context sample: s32;\nread :: () -> s32 {{ return context.sample; }}\n\
             entry :: () -> s32 {signature} {{ {body} }}\nmain :: () -> s32 {{ return entry(); }}"
        );
        fs::write(root.join("main.jai"), source).unwrap();
        let output = jai(&root, &["check", "main.jai"]);
        assert!(!output.status.success(), "{body}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("requires an active Context")
                && error.contains("Help:")
                && error.contains("push_context"),
            "{error}"
        );
    }
}

#[test]
#[cfg(target_os = "linux")]
fn callback_trace_storage_is_reusable_after_each_visit() {
    // Like a libclang visitor: the saved Context comes from native client data,
    // and a native call writes a different local in the callback. Neither one
    // publishes the active trace head. Amplify the cost of retaining one trace
    // node per visit so the ordinary stack budget catches the regression fast.
    let root = TestRoot::new("callback-trace-storage");
    fs::write(
        root.join("main.jai"),
        r#"
libc :: #system_library "c";
Compare :: #type (key: *void, element: *void) -> s32 #c_call;
bsearch :: (key: *void, base: *void, count: u64, size: u64, compare: Compare) -> *void #foreign libc;
memset :: (dst: *void, byte: s32, count: u64) -> *void #foreign libc;
#add_context sample: int;
Key :: struct { ctx: Context; }
touch :: (byte: *u8) { byte.* = 17; }
match :: () -> s32 {
    scratch: [4*1024*1024] u8 = ---;
    touch(*scratch[0]);
    if context.stack_trace == null || scratch[0] != 17 || context.sample != 42 return 1;
    return 0;
}
compare :: (key: *void, element: *void) -> s32 #c_call {
    data := cast(*Key) key;
    push_context data.ctx {
        out: u8;
        memset(*out, 0, 1);
        return match();
    }
}
run :: () -> bool {
    key: Key;
    key.ctx = context;
    key.ctx.sample = 42;
    byte: u8;
    for 1..18 if !bsearch(*key, *byte, 1, 1, compare) return false;
    return true;
}
#assert #run run();
"#,
    )
    .unwrap();
    success(jai(&root, &["check", "main.jai"]));
}

#[test]
fn native_borrows_reach_the_selected_stack_root_not_unrelated_locals() {
    let root = TestRoot::new("ctfe-frame-borrows");
    let preamble = r#"
libc :: #system_library "c";
memset :: (dst: *void, byte: s32, count: u64) -> *void #foreign libc;
expire :: () -> *u8 { byte: u8; return *byte; }
"#;
    let check = |body: &str| {
        fs::write(root.join("main.jai"), format!("{preamble}{body}")).unwrap();
        jai(&root, &["check", "main.jai"])
    };
    success(check(
        r#"
leaf :: () -> u8 {
    out: u8;
    memset(*out, 42, 1);
    if context.stack_trace.next.info.name != "caller" return 0;
    return out;
}
caller :: () -> bool {
    stale := expire();
    bytes: [4] u8;
    memset(*bytes[1], 42, 3);
    return leaf() == 42 && bytes[0] == 0 && bytes[3] == 42 && stale != null;
}
#assert #run caller();
"#,
    ));
    // Exposing a field still exposes its containing allocation and all of
    // its managed references, including this expired one.
    let rejected = check(
        r#"
Record :: struct { out: u8; retained: *u8; }
caller :: () {
    record: Record;
    record.retained = expire();
    memset(*record.out, 42, 1);
}
#run caller();
"#,
    );
    assert!(!rejected.status.success());
    let error = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        error.contains("native call references expired compile-time storage"),
        "{error}"
    );
}

// CC names one cl-compatible executable. Let the compiler parse CL so quoted
// SDK paths stay intact. Only split compilation from linking for an explicit
// Cargo linker: cl itself cannot select lld-link instead of link.exe.
fn windows_host_commands(get: impl Fn(&str) -> Option<std::ffi::OsString>) -> Vec<Command> {
    let setting = |name: &str| {
        get(&format!("{name}_x86_64-pc-windows-msvc"))
            .or_else(|| get(&format!("{name}_x86_64_pc_windows_msvc")))
            .or_else(|| get(name))
    };
    let mut cc = Command::new(setting("CC").unwrap_or_else(|| {
        jai_test_support::resolve_external_tool("cl")
            .or_else(|_| jai_test_support::resolve_external_tool("clang-cl"))
            .unwrap_or_else(|err| panic!("install cl or clang-cl, or set CC: {err}"))
            .into_os_string()
    }));
    if let Some(flags) = setting("CFLAGS") {
        let mut cl = get("CL").unwrap_or_default();
        cl.push(" ");
        cl.push(flags);
        cc.env("CL", cl);
    }
    cc.args(["/nologo", "host.c"]);
    if let Some(linker) = get("CARGO_TARGET_X86_64_PC_WINDOWS_MSVC_LINKER") {
        cc.args(["/c", "/Fohost.obj"]);
        let mut link = Command::new(linker);
        link.args(["/nologo", "/out:host.exe", "host.obj", "kernel32.lib"]);
        vec![cc, link]
    } else {
        cc.arg("/Fehost.exe");
        vec![cc]
    }
}

#[test]
fn windows_host_uses_target_sdk_and_explicit_linker() {
    let commands = windows_host_commands(|key| match key {
        "CC" => Some("cl.exe".into()),
        "CC_x86_64_pc_windows_msvc" => Some("LLVM bin/clang-cl.exe".into()),
        "CFLAGS_x86_64_pc_windows_msvc" => Some(r#"/I"SDK include""#.into()),
        "CL" => Some("/MT".into()),
        "CARGO_TARGET_X86_64_PC_WINDOWS_MSVC_LINKER" => Some("lld-link".into()),
        _ => None,
    });
    assert_eq!(commands[0].get_program(), "LLVM bin/clang-cl.exe");
    assert!(commands[0].get_args().any(|arg| arg == "/c"));
    assert!(commands[0].get_envs().any(|(key, value)| {
        key == "CL" && value == Some(std::ffi::OsStr::new(r#"/MT /I"SDK include""#))
    }));
    assert_eq!(commands[1].get_program(), "lld-link");
    assert!(commands[1].get_args().any(|arg| arg == "/out:host.exe"));
}

#[test]
fn hosted_entry_republishes_context_after_a_displacing_crash_initializer() {
    let root = TestRoot::new("entry-publication");
    fs::create_dir(root.join("provider")).unwrap();
    fs::write(
        root.join("provider/Runtime_Support_Crash_Handler.jai"),
        r#"
#scope_export
#add_context observed: bool;
jai_runtime_current_context :: () -> *Context #no_context #foreign;
jai_runtime_push_context :: (value: *Context) #no_context #foreign;
init :: () {
    context.observed = jai_runtime_current_context() == *context;
    jai_runtime_push_context(null);
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("main.jai"),
        r#"
jai_runtime_current_context :: () -> *Context #no_context #foreign;
jai_runtime_pop_context :: () #no_context #foreign;
main :: () -> s32 {
    if !context.observed return 1;
    if jai_runtime_current_context() != *context return 2;
    jai_runtime_pop_context();
    if jai_runtime_current_context() != *context return 3;
    return 37;
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("build.jai"),
        r#"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.import_path = .["provider"];
    options.output_executable_name = "image";
    set_build_options(options, w);
    add_build_file("main.jai", w);
}
"#,
    )
    .unwrap();
    success(jai(&root, &["build", "build.jai", "--release"]));
    let result = Command::new(root.join("image")).output().unwrap();
    assert_eq!(result.status.code(), Some(37), "{result:?}");
}

#[test]
fn interleaved_runtime_hooks_and_lexical_pushes_restore_the_displaced_binding() {
    let root = TestRoot::new("interleaved-context");
    fs::write(
        root.join("main.jai"),
        r#"
#add_context sample: s64;
jai_runtime_current_context :: () -> *Context #c_call #foreign;
jai_runtime_push_context :: (value: *Context) #c_call #foreign;
jai_runtime_pop_context :: () #c_call #foreign;
start :: () #expand { `push_context,defer_pop; }
read :: () -> s64 { return context.sample; }
#program_export
callback :: (other: *Context) -> s32 #c_call {
    incoming := jai_runtime_current_context();
    jai_runtime_push_context(other);
    push_context {
        jai_runtime_push_context(null);
        if jai_runtime_current_context() != null return 1;
        jai_runtime_pop_context();
        if jai_runtime_current_context() != *context return 2;
    }
    if jai_runtime_current_context() != other return 3;
    jai_runtime_pop_context();
    if jai_runtime_current_context() != incoming return 4;
    return 0;
}
main :: () -> s32 {
    context.sample = 11;
    other := context;
    other.sample = 27;
    push_context {
        result := callback(*other);
        if result != 0 return result;
        jai_runtime_push_context(*other);
        if read(,, sample=42) != 42 || jai_runtime_current_context() != *other return 5;
        {
            start();
            if jai_runtime_current_context() != *context || context.sample != 11 return 6;
        }
        if jai_runtime_current_context() != *other return 7;
        jai_runtime_pop_context();
        if jai_runtime_current_context() != *context return 8;
    }
    if jai_runtime_current_context() != *context return 9;
    return 0;
}
"#,
    )
    .unwrap();
    success(jai(&root, &["run", "main.jai"]));
    success(jai(&root, &["run", "main.jai", "--release"]));
}

#[test]
fn context_operands_run_before_a_push_or_call_takes_its_copy() {
    let root = TestRoot::new("context-operands");
    fs::write(
        root.join("main.jai"),
        r#"
#add_context sample: s64;
#add_context inherited: s64;
operand :: () -> Context #expand {
    `push_context,defer_pop;
    context.sample = 2;
    result := context;
    result.sample = 3;
    return result;
}
value :: () -> s64 #expand {
    `push_context,defer_pop;
    context.sample = 4;
    context.inherited = 5;
    return 6;
}
read :: () -> s64 { return 10 * context.sample + context.inherited; }
check :: () -> s32 {
    context.sample = 1;
    {
        push_context operand() { if read() != 30 return 1; }
        if read() != 20 return 2;
        if read(,, sample=value()) != 65 return 3;
        if read() != 45 return 4;
    }
    if read() != 10 return 5;
    return 0;
}
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
    )
    .unwrap();
    success(jai(&root, &["run", "main.jai"]));
}

#[test]
fn late_loaded_library_preserves_each_threads_context_across_c_reentry() {
    let root = TestRoot::new("late-loaded-context");
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    library := compiler_create_workspace();
    options := get_build_options(library);
    options.output_type = .DYNAMIC_LIBRARY;
    options.output_executable_name = "probe";
    set_build_options(options, library);
    add_build_file("library.jai", library);
    set_build_options_dc(.{do_output=false});
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("library.jai"),
        r#"
#add_context sample: s64;
jai_runtime_current_context :: () -> *Context #c_call #foreign;
Callback :: #type (tag: s64) -> s64 #c_call;
Report :: struct { before, nested, after: s64; }

#program_export
published :: () -> s64 #c_call {
    current := jai_runtime_current_context();
    if !current return 0;
    return current.sample;
}
#program_export
inner :: (tag: s64) -> s64 #c_call {
    push_context,defer_pop;
    context.sample = tag;
    #if OS == .LINUX {
        memory := default_allocator_proc(.ALLOCATE, 64, 0, null, null);
        if !memory return -1;
        default_allocator_proc(.FREE, 0, 64, memory, null);
    }
    return published();
}
#program_export
outer :: (tag: s64, callback: Callback) -> Report #c_call {
    push_context,defer_pop;
    context.sample = tag;
    report: Report;
    report.before = published();
    report.nested = callback(tag);
    report.after = published();
    return report;
}
"#,
    )
    .unwrap();
    success(jai(&root, &["meta", "build.jai", "--release"]));
    if cfg!(target_os = "linux") {
        use object::elf::{DF_STATIC_TLS, DT_FLAGS};
        use object::read::elf::{Dyn, ElfFile64};

        // A single load can fit in glibc's static TLS surplus. Check the
        // linked image, including allocator and startup, independently of it.
        let bytes = fs::read(root.join("probe.so")).unwrap();
        let image = ElfFile64::<object::Endianness>::parse(bytes.as_slice()).unwrap();
        let endian = image.endian();
        let (entries, _) = image
            .elf_section_table()
            .dynamic(endian, image.data())
            .unwrap()
            .unwrap();
        assert!(
            !entries.iter().any(|entry| {
                entry.tag(endian) == DT_FLAGS && entry.val(endian) & u64::from(DF_STATIC_TLS) != 0
            }),
            "late-loaded library requires static TLS"
        );
    }
    fs::write(
        root.join("host.c"),
        include_str!("../fixtures/context_host.c"),
    )
    .unwrap();
    if cfg!(windows) {
        for mut command in windows_host_commands(|key| std::env::var_os(key)) {
            success(
                command
                    .current_dir(root.path())
                    .output()
                    .unwrap_or_else(|err| panic!("{command:?}: {err}")),
            );
        }
    } else {
        let mut cc = Command::new(jai_test_support::require_host_tool("cc"));
        cc.args(["-std=c11", "-pthread", "-o", "host", "host.c"]);
        if cfg!(target_os = "linux") {
            cc.arg("-ldl");
        }
        success(cc.current_dir(root.path()).output().unwrap());
    }
    success(
        Command::new(root.join(if cfg!(windows) { "host.exe" } else { "host" }))
            .current_dir(root.path())
            .output()
            .unwrap(),
    );
}
