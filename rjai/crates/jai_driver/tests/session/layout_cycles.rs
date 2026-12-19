//! Real module and storage regressions, through the shipped CLI and target pipeline.

use std::fs;
use std::process::{Command, Output};

use jai_test_support::TestRoot;

use super::cli;

struct Source(TestRoot);
impl Source {
    fn new(name: &str, body: &str) -> Self {
        Self(cli::program(name, body, &[]))
    }
    fn jai(&self, action: &str, target: &str) -> Output {
        cli::command(&self.0, &[
            action,
            "main.jai",
            "-target",
            target,
            "-no_color",
            "-quiet",
        ])
        .output()
        .unwrap()
    }
}
fn success(result: Output) -> Output {
    assert!(
        result.status.success(),
        "{}\n{}\n{}",
        result.status,
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    result
}

#[test]
fn linux_epoll_matches_each_target_abi() {
    let source = Source::new(
        "epoll",
        r#"
L :: #import "Linux";
#if CPU == .X64 { SIZE :: 12; ALIGN :: 1; DATA :: 4; }
else { SIZE :: 16; ALIGN :: 8; DATA :: 8; }
#assert size_of(L.epoll_event) == SIZE && align_of(L.epoll_event) == ALIGN;
probe :: () -> s32 {
    pair: [2]L.epoll_event;
    pair[1].data.fd = 17;
    if cast(*u8) *pair[1].data - cast(*u8) *pair[0] != SIZE + DATA return 1;
    if pair[1].data.fd != 17 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
    success(source.jai("run", "linux-x64"));
    success(source.jai("check", "linux-arm64"));
}

#[test]
fn aggregate_assertions_observe_selected_members_and_completed_storage() {
    let source = Source::new(
        "aggregate-assert",
        r#"
Pool :: struct {
    Node :: struct { next: *Node; count: s16; }
    #assert size_of(Node) <= 32;
    #assert size_of(Pool) == LIMIT && align_of(#this) == 8;
    #assert size_of(struct { item: Node; }) == (#insert "LIMIT");
    #if true { LIMIT :: 16; } else { #assert false; }
    tag: u8;
    word: u64;
}
main :: () {}
"#,
    );
    success(source.jai("check", "linux-x64"));
}

#[test]
fn aggregate_assertions_fail_at_the_directive_for_the_demanded_instance() {
    let source = Source::new(
        "aggregate-assert-instance",
        r#"Buffer :: struct(N: int) {
    bytes: [N]u8;
    #assert size_of(#this) <= 4 "too wide";
}
#assert size_of(Buffer(4)) == 4;
#assert size_of(Buffer(5)) == 5;
main :: () {}
"#,
    );
    let result = source.jai("check", "linux-x64");
    assert!(!result.status.success());
    let err = String::from_utf8(result.stderr).unwrap();
    assert_eq!(err.matches("Error:").count(), 1, "{err}");
    assert!(
        err.contains("compile-time assertion failed: too wide"),
        "{err}"
    );
    assert!(err.contains("main.jai:3,5"), "{err}");
}

#[test]
fn packed_relative_string_and_explicit_alignment() {
    let source = Source::new(
        "relative",
        r#"
R :: #import "Relative_Pointers";
Record :: struct { prefix: u8; text: R.Relative_String(s16) #align 1; bytes: [3]u8; }
Whole :: struct { prefix: u8; tag: u64; } #no_padding;
Aligned :: struct { a: u8; b: u32 #align 16; c: u8; }
Wide :: struct(N: int) { a: u8; b: u32; } #align N;
#assert size_of(Wide(1)) == 5 && align_of(Wide(1)) == 1;
#assert size_of(Record)==8 && align_of(Record)==1;
#assert size_of(Whole)==9 && align_of(Whole)==1;
#assert size_of(Aligned)==32 && align_of(Aligned)==16;
#assert size_of(Wide(32))==32 && align_of(Wide(32))==32;
probe :: () -> s32 {
    records: [2]Record;
    p := *records[1];
    p.text.count = 3;
    p.bytes[0] = 97; p.bytes[1] = 98; p.bytes[2] = 99;
    if cast(*u8) p - cast(*u8) *records[0] != 8 return 1;
    if cast(*u8) *p.text - cast(*u8) p != 1 return 2;
    if !R.relative_pointer_set(*p.text.data, *p.bytes[0]) return 3;
    s := R.decode(*p.text);
    if s.count != 3 || s.data != *p.bytes[0] || s != "abc" return 4;
    items: [2]Whole; items[1].tag = 54321;
    if cast(*u8) *items[1].tag - cast(*u8) *items[0] != 10 || items[1].tag != 54321 return 5;
    a: Aligned; if cast(*u8) *a.b - cast(*u8) *a != 16 return 6;
    w: Wide(32); if cast(u64) *w % 32 != 0 return 8; if cast(*u8) *w.b - cast(*u8) *w != 4 return 7;
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 { return probe(); }
"#,
    );
    success(source.jai("run", "linux-x64"));
    success(source.jai("build", "wasm64"));
    let run = success(
        Command::new(std::env::var_os("JAI_WASMTIME").unwrap_or_else(|| "wasmtime".into()))
            .args([
                "run",
                "-Wmemory64=y",
                "-Wunknown-imports-trap=y",
                "--invoke",
                "main",
                "main.wasm",
                "0",
                "0",
            ])
            .current_dir(&source.0)
            .output()
            .unwrap(),
    );
    assert_eq!(run.stdout, b"0\n");
}

#[test]
fn bare_graphics_and_audio_imports_settle() {
    for module in ["GL", "Sound_Player"] {
        let source = Source::new(module, &format!("#import \"{module}\"; main :: () {{}}"));
        success(source.jai("check", "linux-x64"));
    }
}

#[test]
fn conditional_loads_with_independent_conditions() {
    let source = Source::new(
        "siblings",
        "#if OS == .LINUX { #load \"a.jai\"; }\n#if CPU == .X64 { #load \"b.jai\"; }\n#assert A+B == 42; main :: () {}\n",
    );
    fs::write(source.0.join("a.jai"), "A :: 19;").unwrap();
    fs::write(source.0.join("b.jai"), "B :: 23;").unwrap();
    success(source.jai("check", "linux-x64"));
}

#[test]
fn using_global_exposes_its_storage_and_its_static_members() {
    let source = Source::new(
        "using",
        r#"
S :: struct { member: s32; Value :: 7; }
x: S; using x;
main :: () -> s32 { member = Value; if x.member != 7 return 1; return 0; }
"#,
    );
    success(source.jai("run", "linux-x64"));
}

#[test]
fn using_declaration_exposes_the_same_storage_and_respects_file_scope() {
    let source = Source::new(
        "using-declaration",
        r#"
#import,file "api.jai";
#assert !#exists(Table) && !#exists(hidden) && !#exists(offset);
plus :: (a: s32) -> s32 #c_call { return a + 1; }
main :: () -> s32 {
    table.apply = plus;
    score = 41;
    if apply(score) != 42 return 1;
    if table.apply(table.score) != 42 return 2;
    if private_read() != 7 return 3;
    return 0;
}
"#,
    );
    fs::write(
        source.0.join("api.jai"),
        r#"
using table: Table;
private_read :: () -> s32 { offset = 7; return hidden.offset; }
#load "peer.jai";
#scope_module
Table :: struct { score: s32; apply: (a: s32) -> s32 #c_call; }
#scope_file
using hidden: State;
State :: struct { offset: s32; }
"#,
    )
    .unwrap();
    fs::write(
        source.0.join("peer.jai"),
        "#assert !#exists(hidden) && !#exists(offset);",
    )
    .unwrap();
    success(source.jai("run", "linux-x64"));
}

#[test]
fn truly_interdependent_conditionals_still_report_the_cycle() {
    let source = Source::new(
        "cycle",
        "#if A { #load \"b.jai\"; }\n#if B { #load \"a.jai\"; }\nmain :: () {}\n",
    );
    fs::write(source.0.join("a.jai"), "A :: true;").unwrap();
    fs::write(source.0.join("b.jai"), "B :: true;").unwrap();
    let result = source.jai("check", "linux-x64");
    assert!(!result.status.success());
    let err = String::from_utf8(result.stderr).unwrap();
    assert_eq!(err.matches("Error:").count(), 1, "{err}");
    assert_eq!(err.matches("waits for ScopeMutator").count(), 2, "{err}");
}
