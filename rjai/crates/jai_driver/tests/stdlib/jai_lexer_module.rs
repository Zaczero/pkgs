//! Qualify the stock source lexer through a real tool-style peek/eat loop.
#![cfg(target_os = "linux")]

use std::fs;
use std::path::PathBuf;
use std::process::Command;

use jai_test_support::TestRoot;

use super::checked_stdout as run;

const PROBE: &str = r###"
#import "Jai_Lexer";

tokens :: () -> s32 {
    l: Lexer;
    defer set_input_from_string(*l, "");
    set_input_from_string(*l, "/* outer\r\n/*nested*/ end */\r\n α_2 :: #run .[\"a\\\"b\\n\\u03bb\", '\\x41']; //ok");
    t := peek_next_token(*l,, context.allocator);
    if t.type != .BLOCK_COMMENT || t.start != 0 || t.l1 != 2 || t.end != 27 return 1;
    if eat_token(*l).end != t.end return 2;
    t = eat_token(*l);
    if t.ident_value.name != "α_2" || t.l0 != 3 || t.c0 != 2 || t.c1 != 6 || t.start != 30 return 3;
    if eat_token(*l).type != .DOUBLE_COLON || eat_token(*l).type != .DIRECTIVE return 4;
    if eat_token(*l).type != .BEGIN_ARRAY_LITERAL return 5;
    t = eat_token(*l);
    if t.type != .STRING || t.string_value != "a\"b\nλ" return 6;
    if eat_token(*l).text != "," return 7;
    t = eat_token(*l);
    if t.type != .CHARACTER || t.integer_value != 65 return 8;
    if eat_token(*l).text != "]" || eat_token(*l).text != ";" return 9;
    if eat_token(*l).type != .COMMENT || eat_token(*l).type != .END_OF_INPUT return 10;
    set_input_from_string(*l, "#string,cr Custom42\r\n  Custom42not\n\tCustom42; next");
    t = eat_token(*l);
    if t.type != .STRING || t.string_value != "  Custom42not\r\n" || t.l1 != 3 || t.c1 != 10 return 11;
    if eat_token(*l).text != ";" || eat_token(*l).text != "next" return 12;
    set_input_from_string(*l, "0b101_01 0xFE_FF 0o12 1_0.25e+1 0x1.fp2 0h3f800000 1..2 0xFFFF_FFFF_FFFF_FFFF");
    if eat_token(*l).integer_value != 21 || eat_token(*l).integer_value != 0xfeff || eat_token(*l).integer_value != 10 return 13;
    if eat_token(*l).float64_value != 102.5 || eat_token(*l).float64_value != 7.75 || eat_token(*l).float64_value != 1.0 return 14;
    if eat_token(*l).integer_value != 1 || eat_token(*l).type != .RANGE || eat_token(*l).integer_value != 2 return 15;
    if eat_token(*l).integer_value != 0xffffffffffffffff return 16;
    set_input_from_string(*l,"1e-320 4.9406564584124654e-324 0x1.00000000000008p0 0x1.0000000000000801p0");
    bit_patterns := u64.[2024, 1, 0x3ff0000000000000, 0x3ff0000000000001];
    for bits: bit_patterns {
        t = eat_token(*l);
        if t.type != .NUMBER || (cast(*u64)*t.float64_value).* != bits return 27;
    }
    ops := string.["::",":=","==","!=","<=",">=","<<",">>","<<<",">>>","..","->","+=","---","<<<=",">>>=","&&=","||=","===","<<=",">>=",".*",".{",".[","$$",",,","=>"];
    for op: ops {
        set_input_from_string(*l, op);
        t = eat_token(*l);
        if t.type == .ERROR || t.text != op || t.end != op.count return 17;
    }
    set_input_from_string(*l,"@tool:note if `value #  if\ttrue");
    if eat_token(*l).type != .NOTE || eat_token(*l).type != .KEYWORD_IF || eat_token(*l).ident_value.name != "value" return 18;
    if eat_token(*l).ident_value.name != "if" || eat_token(*l).type != .KEYWORD_TRUE return 19;
    set_input_from_string(*l,"@selector(resize:toSize:)) @Range,-7,8,0.5; @tag,y @\"a\\tb\"");
    t = eat_token(*l);
    if t.type != .NOTE || t.ident_value.name != "selector(resize:toSize:)" || eat_token(*l).text != ")" return 30;
    next_token(*l, *t);
    if t.type != .NOTE || t.text != "@Range,-7,8,0.5" || t.ident_value.name != "Range,-7,8,0.5" || l.literal_deferred return 31;
    if eat_token(*l).text != ";" || eat_token(*l).text != "@tag" || eat_token(*l).text != "," || eat_token(*l).text != "y" return 32;
    if eat_token(*l).ident_value.name != "a\tb" return 33;
    bad := string.["/*missing", "\"missing", "'ab'", "0b102", "0xG", "0h123", "1e+", "#string END\nwrong", "\"\\d256\"", "\"\\uD800\"", "\xff"];
    for spelling: bad {
        set_input_from_string(*l, spelling);
        t = eat_token(*l);
        if t.type != .ERROR || !l.reported_error || !t.error || t.start != 0 || t.end == 0 return 20;
        if eat_token(*l).type != .END_OF_INPUT return 21;
    }
    set_input_from_string(*l,"i\\ f name\\   Part");
    if eat_token(*l).type != .KEYWORD_IF || eat_token(*l).ident_value.name != "namePart" return 28;
    l.parse_escape_sequences = false;
    set_input_from_string(*l,"\"a\\tb\"");
    if eat_token(*l).string_value != "a\\tb" return 29;
    set_input_from_string(*l,"/*no*/while");
    if eat_token(*l,true).type != .KEYWORD_WHILE || l.reported_error return 22;
    return 0;
}

scan_library :: (source: string, witness: string) -> bool {
    l: Lexer; set_input_from_string(*l, source);
    defer set_input_from_string(*l, "");
    n := 0; last := 0; found := false;
    while true {
        t := eat_token(*l);
        for i: last..t.start-1 {
            c := source[i]; if c != 32 && (c < 9 || c > 13) return false;
        }
        if t.type == .END_OF_INPUT return found && n > 40 && t.start == source.count;
        if l.reported_error || t.start < last || t.end <= t.start || t.text.data != source.data+t.start return false;
        if t.type == .IDENT && t.ident_value.name == witness found = true;
        last = t.end; n += 1;
    }
}
probe :: () -> s32 {
    basic := tokens(); if basic != 0 return basic;
    if !scan_library(CRC,"crc32") || !scan_library(REMAP,"remap_context") return 23;
    return 0;
}
#if OS == .LINUX && CPU == .X64 {
    RESULT :: #run probe();
    #assert RESULT == 0;
}
main :: () -> s32 {
    #if OS != .WASM {
        l: Lexer;
        if !set_input_from_file(*l,"crc.jai") return 24;
        defer set_input_from_string(*l, "");
        if set_input_from_file(*l,"does-not-exist") return 25;
        if eat_token(*l).text != "#scope_export" return 26;
    }
    return probe();
}
#if OS == .WASM {
    Default :: #import "Default_Allocator";
    #program_export "exercise"
    exercise :: () -> s32 #c_call {
        supplied: #Context; supplied.allocator.proc = Default.allocator_proc;
        push_context supplied { return probe(); }
    }
}
"###;

#[test]
fn lex_stock_sources_and_literals_on_host_and_guest() {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let modules = repo.join("modules").canonicalize().unwrap();
    let cli = PathBuf::from(env!("CARGO_BIN_EXE_jai"));
    let root = TestRoot::new("lexer-module");
    let crc = fs::read_to_string(modules.join("Crc/module.jai")).unwrap();
    let remap = fs::read_to_string(modules.join("Remap_Context/module.jai")).unwrap();
    let source = format!(
        "CRC :: #string ENDCRC\n{crc}\nENDCRC\nREMAP :: #string ENDREMAP\n{remap}\nENDREMAP\n{PROBE}"
    );
    fs::write(root.join("main.jai"), source).unwrap();
    fs::write(root.join("crc.jai"), crc).unwrap();
    for args in [
        &["run", "main.jai"][..],
        &["check", "main.jai", "-target", "linux-arm64"],
        &["build", "main.jai", "-target", "wasm64", "-o", "probe.wasm"],
    ] {
        run(Command::new(&cli)
            .args(args)
            .args(["-j", "1", "-quiet", "-no_color", "-import_dir"])
            .arg(&modules)
            .env("JAI_MODULES_DIR", &modules)
            .current_dir(&root));
    }
    let env = repo.join("crates/jai_driver_test_support/tests/wasm_host/env.wat");
    let result = run(Command::new("wasmtime")
        .args(["run", "-W", "memory64=y", "--preload"])
        .arg(format!("env={}", env.display()))
        .args(["--invoke", "exercise", "probe.wasm"])
        .current_dir(&root));
    assert_eq!(result.trim(), "0");
}
