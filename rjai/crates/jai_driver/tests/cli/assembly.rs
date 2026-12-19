//! Exercise assembly through the installed command, including the target-selected path.
use std::fs;
use std::process::{Command, Output};

use jai_test_support::TestRoot;

fn jai(root: &TestRoot, source: &str, action: &str, args: &[&str]) -> Output {
    fs::write(root.join("main.jai"), source).unwrap();
    Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .args([action, "main.jai", "--no-color", "-quiet"])
        .args(args)
        .output()
        .unwrap()
}
fn success(out: Output) -> Vec<u8> {
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn native_arithmetic_partial_write_and_memory_clobber() {
    let root = TestRoot::new("asm-arithmetic");
    let output = success(jai(
        &root,
        r#"
#import "Basic";
partial_registers :: () -> bool {
  n: s16 = -3;
  flag := false;
  #asm { mov.b n, 2; mov.b flag, 2; }
  return n == -254 && flag;
}
#assert #run partial_registers();
main :: () {
  count := 10;
  #asm { mov tmp:, 17; add count, tmp; }
  partial: u32 = 0x12340000;
  #asm { mov.b partial, 65; }
  pointer := *count;
  #asm { add.q [pointer], 15; }
  print("% % %\n", count, partial, partial_registers());
}
"#,
        "run",
        &[],
    ));
    assert_eq!(output, b"42 305397825 true\n");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn numeric_width_preserves_pinned_scratch_across_regions() {
    let root = TestRoot::new("asm-numeric-width");
    let output = success(jai(
        &root,
        r#"
#import "Basic";
main :: () {
    result: u64 = 0x1200;
    #asm { mov.8 ax: gpr === a, 0xff; }
    #asm { add.8 ax, 2; mov.8 result, ax; }
    print("%\n", result);
}
"#,
        "run",
        &[],
    ));
    assert_eq!(output, b"4609\n"); // 0x1201: low byte wraps, high byte survives.
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn specialized_bit_scan_selects_the_source_type_width() {
    let root = TestRoot::new("asm-bit-scan");
    let source = r#"
#import "Basic";
zeros :: inline (value: $Word) -> u64 {
    result: u64;
    #asm { tzcnt?Word result, value; }
    return result;
}
main :: () {
    print("% % %\n", zeros(cast(u16) 0), zeros(cast(u32) 0), zeros(cast(u64) 0));
}
"#;
    // Only BMI1 guarantees that zero input returns the operand width.
    if std::is_x86_feature_detected!("bmi1") {
        assert_eq!(success(jai(&root, source, "run", &[])), b"16 32 64\n");
    } else {
        success(jai(&root, source, "build", &[]));
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn continued_assembly_names_resolve_local_and_width_type() {
    let root = TestRoot::new("asm-continued-names");
    let output = success(jai(
        &root,
        r#"
#import "Basic";
Width\    _Type :: u8;
main :: () {
    value\    _threshold: u64 = 255;
    result: u64 = 0x1200;
    #asm { mov?Width\    _Type result, value\    _threshold; }
    print("%\n", result);
}
"#,
        "run",
        &["-release"],
    ));
    assert_eq!(output, b"4863\n"); // 0x12ff: the type selects a low-byte write.
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn machine_x64_pause_is_a_spin_hint_at_compile_time_and_runtime() {
    let root = TestRoot::new("asm-pause");
    let source = r#"
#import "Machine_X64";
#run pause();
main :: () { pause(); pause(); }
"#;
    success(jai(&root, source, "build", &["-release", "-o", "spin"]));
    // Distinguish the caller's pair from incidental spin hints in the runtime.
    let assembly = success(
        Command::new(jai_test_support::require_host_tool("objdump"))
            .args(["-d", "--no-addresses", "--no-show-raw-insn"])
            .arg(root.join("spin"))
            .output()
            .unwrap(),
    );
    assert!(String::from_utf8_lossy(&assembly).contains("\tpause\n\tpause\n"));

    let both = r#"#import "Machine_X64"; #import "POSIX"; main :: () { pause(); }"#;
    let out = jai(&root, both, "check", &[]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && err.contains("ambiguous")
            && err.contains("POSIX")
            && err.contains("Machine_X64"),
        "{err}"
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn machine_x64_matches_cpuid_oracle() {
    let root = TestRoot::new("asm-cpuid");
    let cpu = std::arch::x86_64::__cpuid_count(0, 0);
    let output = success(jai(
        &root,
        r#"
#import "Basic";
#import "Machine_X64";
main :: () {
  words: [4]u32;
  cpuid(0,0,*words);
  info := get_cpu_info();
  print("% % % % %\n", words[0],words[1],words[2],words[3],info.feature_leaves[10]);
}
"#,
        "run",
        &[],
    ));
    assert_eq!(
        String::from_utf8(output).unwrap(),
        format!(
            "{} {} {} {} {}\n",
            cpu.eax, cpu.ebx, cpu.ecx, cpu.edx, cpu.eax
        )
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn syscall_scratch_outputs_inherit_architectural_registers() {
    let root = TestRoot::new("asm-syscall");
    // Linux x86-64 getpid; SYSCALL saves the next RIP and flags (bit 1 is set).
    let source = r#"
#import "POSIX";
main :: () -> s32 {
    pid, resume, flags: s64;
    #asm SYSCALL_SYSRET {
        mov.q number: gpr === a, 39;
        syscall continuation:, saved_flags: gpr, number;
        mov.q pid, number;
    }
    #asm { mov.q resume, continuation; mov.q flags, saved_flags; }
    return ifx pid == getpid() && resume > 0 && (flags & 2) != 0 then 0 else 1;
}
"#;
    success(jai(&root, source, "run", &["-release"]));

    for (body, expected) in [
        ("syscall bad: gpr === b, _11, a", "operand 1 must use `rcx`"),
        ("syscall c, _11, number:", "operand 3 must use `rax`"),
        (
            "syscall c, _11, a, arg:",
            "ABI operands require a pinned GPR",
        ),
        (
            "mov.q other: gpr === c, 0; syscall saved:, _11, a",
            "two #asm bindings require the same register",
        ),
    ] {
        let source = format!("main :: () {{ #asm SYSCALL_SYSRET {{ {body}; }} }}");
        let out = jai(&root, &source, "check", &[]);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains(expected),
            "{body}: {err}"
        );
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn architectural_outputs_and_implicit_clobbers() {
    let root = TestRoot::new("asm-hardware");
    let mut source = String::from(
        r#"
#import "Basic";
main :: () {
    lo, hi: u32;
    #asm { lo === a; hi === d; rdtsc lo, hi; }
    assert(lo != 0 || hi != 0);
    keep := lo;
    #asm { cpuid rax, rbx, rcx, rdx; }
    assert(keep == lo);
"#,
    );
    if std::is_x86_feature_detected!("avx") {
        source.push_str("selector: u32; #asm { lo === a; hi === d; selector === c; xgetbv lo, hi, selector; } assert((lo & 6) == 6);\n");
    }
    source.push_str("print(\"ok\\n\"); }");
    assert_eq!(success(jai(&root, &source, "run", &[])), b"ok\n");
}

#[test]
fn only_selected_assembly_requires_x86() {
    let root = TestRoot::new("asm-target");
    for target in ["wasm64", "linux-arm64"] {
        let output = jai(
            &root,
            "main :: () {\n  #asm { rdtsc rax, rdx; }\n}",
            "check",
            &["-target", target],
        );
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success()
                && err.contains("#asm requires an x86-64 target")
                && err.contains("main.jai:2,3"),
            "{target}: {err}"
        );
    }
    success(jai(
        &root,
        "main :: () { #if CPU == .X64 { #asm { rdtsc rax, rdx; } } }",
        "build",
        &["-target", "wasm64", "-o", "guarded.wasm"],
    ));
    assert!(
        fs::read(root.join("guarded.wasm"))
            .unwrap()
            .starts_with(b"\0asm")
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn register_macro_aliases_and_compile_time_execution() {
    let root = TestRoot::new("asm-macro");
    let out = success(jai(
        &root,
        r#"
#import "Basic";
combine :: (left: __reg, right: __reg) #expand { #asm { mov left, 1; add right, left; } }
work :: (x: u64) -> u64 { #asm { mov tmp:, x; } combine(tmp,tmp); #asm { add x,tmp; } return x; }
result :: #run work(10);
main :: () { print("% %\n",result,work(40)); }
"#,
        "run",
        &[],
    ));
    assert_eq!(out, b"12 42\n");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn integer_operands_select_immediates_without_losing_register_inputs() {
    let root = TestRoot::new("asm-integer-operands");
    let source = r#"
#import "Basic";
Mask :: enum u16 { REVERSE :: 0x1b; }
Words :: struct { a, b, c, d: u32; }
select :: ($mask: u8) -> u32 {
    using Mask;
    x: Words = .{11,22,33,44};
    #asm { pshufd x, x, REVERSE; pshufd x, x, mask; }
    return x.a;
}
Amount :: struct { amount: int; }
factor: int : 2;
combine :: (using $cfg: Amount, total: int) -> int
#modify { cfg.amount += 3; return true; } {
    product: int;
    #asm { imul.q product, amount, factor; add.q total, amount; }
    return product + total;
}
result :: #run select(0);
main :: () {
    value : u64 : 8;
    bit: u64;
    #asm { bsr.q bit, value; }
    print("% % % %\n", result, select(255), bit, combine(Amount.{4294967296}, 5));
}
"#;
    assert_eq!(
        success(jai(&root, source, "run", &[])),
        b"44 11 3 12884901902\n"
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn pinned_enum_moves_through_a_general_register() {
    let root = TestRoot::new("asm-pinned-enum");
    let source = r#"
#import "Basic";
Choice :: enum { FIRST :: 31; SECOND :: 0x100000002; }
copy :: (source: Choice) -> int #no_context {
    out: Choice;
    #asm { source === c; mov.q out, source; }
    return cast(int) out;
}
result :: #run copy(.FIRST);
main :: () { print("% %\n", result, copy(.SECOND)); }
"#;
    assert_eq!(success(jai(&root, source, "run", &[])), b"31 4294967298\n");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn xmm_record_bindings_at_compile_time_and_runtime() {
    let root = TestRoot::new("asm-xmm-record");
    let source = r#"
#import "Basic";
Pair :: struct { low, high: u64; }
Block :: union { struct { low, high: u64; }; bytes: [16]u8; }
combine :: (source: Pair) -> u64 {
    block: Block;
    #asm { movdqa block, source; }
    mask: Pair = .{3,5};
    #asm { pxor block, mask; }
    return block.low + 100 * block.high;
}
result :: #run combine(.{1,2});
main :: () { print("% %\n", result, combine(.{4,8})); }
"#;
    assert_eq!(success(jai(&root, source, "run", &[])), b"702 1307\n");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn vector_register_across_regions() {
    let root = TestRoot::new("asm-vector");
    let wide = std::is_x86_feature_detected!("avx");
    let (isa, width) = if wide { ("AVX", "y") } else { ("", "x") };
    let source = format!(
        r#"
#import "Basic";
main :: () {{
    data:=float32.[1,2,3,4,5,6,7,8]; ptr:=data.data;
    #asm {isa} {{ movups.{width} scratch:, [ptr]; }}
    #asm {isa} {{ addps.{width} scratch, scratch{third}; movups.{width} [ptr],scratch; }}
    print("%\n", data);
}}
"#,
        third = if wide { ",scratch" } else { "" }
    );
    assert_eq!(
        success(jai(&root, &source, "run", &["-release"])),
        if wide {
            b"[2, 4, 6, 8, 10, 12, 14, 16]\n".as_slice()
        } else {
            b"[2, 4, 6, 8, 5, 6, 7, 8]\n"
        }
    );
}

#[test]
fn shuffle_immediates_follow_lexical_selection() {
    let root = TestRoot::new("asm-static-immediates");
    fs::create_dir_all(root.join("modules/Masks")).unwrap();
    fs::write(root.join("modules/Masks/module.jai"), "MASK :: 27;").unwrap();
    let source = r#"
Controls :: struct { BROADCAST :: 0; }
WIDE: u128 : 27;
main :: () {
    using Controls;
    x: [2]u64;
    MASK: u8 = 0;
    {
        #import "Masks";
        #asm { pshufd x, x, MASK; pshufd x, x, BROADCAST; pshufd x, x, WIDE; }
    }
}
"#;
    let target = &["-target", "linux-x64"];
    success(jai(&root, source, "check", target));

    fs::create_dir_all(root.join("modules/Other")).unwrap();
    fs::write(root.join("modules/Other/module.jai"), "MASK :: 27;").unwrap();
    let conflict = r#"
#import "Masks";
#import "Other";
main :: () { x: [2]u64; #asm { pshufd x, x, MASK; } }
"#;
    let output = jai(&root, conflict, "check", target);
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && err.contains("ambiguous name `MASK`"),
        "{err}"
    );
}

#[test]
fn invalid_operands_are_source_errors() {
    let root = TestRoot::new("asm-invalid");
    for (body, expected) in [
        ("#asm { add missing,1; }", "unknown #asm binding"),
        (
            "Values :: enum u64 { amount :: 7; } using Values; #asm { amount === c; add.q amount, 1; }",
            "cannot write constant `amount`",
        ),
        (
            "x:[2]u64; mask:u8=1; #asm { pshufd x, x, mask; }",
            "#asm pshufd: invalid instruction operand shape",
        ),
        (
            "x:[2]u64; mask:u16:256; #asm { pshufd x, x, mask; }",
            "#asm pshufd: invalid instruction operand shape",
        ),
        (
            "Packet :: struct { x, y, z: u64; } value: Packet; #asm { pxor value, value; }",
            "unsupported #asm type for `value`",
        ),
        ("v: u64; #asm { tzcnt?Missing v,v; }", "unknown type"),
        (
            "v: u8; #asm { tzcnt?u8 v,v; }",
            "#asm tzcnt.b: invalid instruction operand shape",
        ),
        (
            "v: u64; #asm { v === seventeen; }",
            "unsupported inline assembly fixed register",
        ),
        (
            "#asm { mov.7 t: gpr === a, 42; }",
            "#asm mov.7: invalid instruction operand shape",
        ),
        (
            "#asm { mov.8 t: gpr === a, 42; } #asm { u: gpr === a; add.8 t, u; }",
            "two #asm bindings",
        ),
        ("#asm { a:gpr === d; b:gpr === d; }", "two #asm bindings"),
        (
            "bad :: (x:int) #expand { #asm { add x,1; } } bad(4);",
            "cannot write constant",
        ),
    ] {
        let output = jai(&root, &format!("main :: () {{ {body} }}"), "check", &[
            "-target",
            "linux-x64",
        ]);
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && err.contains(expected) && err.contains("main.jai:1,"),
            "{err}"
        );
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn raw_bytes_reach_native_text_in_order() {
    use object::{Object, ObjectSection};
    let root = TestRoot::new("bytes-native");
    // Distinct x86 NOP encodings, in both bracket forms, in a mixed body.
    let source = r#"
#import "Basic";
FRAME_FIXUP :: u8.[0x66, 0x90];
make_bytes :: () -> []u8 { return u8.[0x0f, 0x1f, 0x00]; }
main :: () {
    BYTES :: #run make_bytes();
    #bytes FRAME_FIXUP;
    #bytes u8.[];
    #bytes BYTES;
    #bytes u8.[0x90];
    #bytes .[0x90, 0x66, 0x90];
    #bytes [0x0f, 0x1f, 0x00, 0x90];
    print("ok");
}
"#;
    success(jai(&root, source, "build", &["-release", "-o", "nops"]));
    let image = fs::read(root.join("nops")).unwrap();
    let elf = object::File::parse(&*image).unwrap();
    let text = elf.section_by_name(".text").unwrap().data().unwrap();
    let expected = [
        0x66, 0x90, 0x0F, 0x1F, 0x00, 0x90, 0x90, 0x66, 0x90, 0x0F, 0x1F, 0x00, 0x90,
    ];
    assert!(text.windows(expected.len()).any(|w| w == expected));
}

#[test]
fn raw_bytes_reject_invalid_elements_targets_and_compile_time_execution() {
    let root = TestRoot::new("bytes-errors");
    for (body, message) in [
        ("#bytes .[];", "at least one byte"),
        ("#bytes 144;", "constant u8 array"),
        ("#bytes u8.[256];", "outside the range of `u8`"),
        ("#bytes u16.[144];", "constant u8 array"),
        ("x :: s8.[1]; #bytes x;", "constant u8 array"),
        ("x := u8.[144]; #bytes x;", "constant u8 array"),
        ("#bytes [256];", "0..255"),
        ("#bytes .[-1];", "0..255"),
        ("x := 144; #bytes .[x];", "constant integers"),
    ] {
        let source = format!("main :: () {{\n {body}\n}}");
        let out = jai(&root, &source, "check", &[]);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains(message) && err.contains("main.jai:2,"),
            "{body}: {err}"
        );
    }
    let source = "main :: () {\n #bytes .[0x90];\n}";
    let wasm = jai(&root, source, "check", &["-target", "wasm64"]);
    let err = String::from_utf8_lossy(&wasm.stderr);
    assert!(
        !wasm.status.success()
            && err.contains("#bytes")
            && err.contains("wasm64")
            && err.contains("main.jai:2,2"),
        "{err}"
    );
    let ctfe = jai(&root, &format!("{source}\n#run main();"), "check", &[]);
    let err = String::from_utf8_lossy(&ctfe.stderr);
    assert!(
        !ctfe.status.success()
            && err.contains("#bytes execution at compile time")
            && err.contains("main.jai:4,"),
        "{err}"
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn scalar_transfer_infers_both_directions_and_zeroes_high_half() {
    let root = TestRoot::new("asm-transfer");
    success(jai(
        &root,
        r#"
main :: () -> s32 {
    n: u64 = 0x8765432112345678;
    pair: [2]u64 = .[1, 2];
    p := *pair;
    out: u64;
    #asm {
        movq tmp:, n;
        movdqu.x [p], tmp;
        movq copy:, tmp;
        mov out, copy;
    }
    if pair[0] != n || pair[1] != 0 || out != n return 1;
    return 0;
}
"#,
        "run",
        &["-release"],
    ));
    let action = if std::is_x86_feature_detected!("avx2") {
        "run"
    } else {
        "build"
    };
    success(jai(
        &root,
        r#"
main :: () -> s32 {
    n := 0x1ab;
    pair: [2]u64;
    p := *pair;
    #asm AVX2 {
        movq seed:, n;
        pbroadcastb.x splat:, seed;
    }
    #asm { movdqu.x [p], splat; }
    if pair[0] != 0xabababababababab || pair[1] != pair[0] return 1;
    return 0;
}
"#,
        action,
        &[],
    ));
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn mixed_register_classes_and_unscaled_address_terms() {
    let root = TestRoot::new("asm-mixed-address");
    let source = r#"
probe :: (start: u64, offset: u64) -> bool {
    seed: [2]u64 = .[0, 0];
    mask: u32;
    address: u64;
    #asm {
        movdqa.x lanes:, seed;
        pcmpeqb.x lanes, lanes;
        pmovmskb.x bitmap:, lanes;
        mov.d mask, bitmap;
        lea.q address, [start + offset - 2];
    }
    return mask == 65535 && address == 119;
}
#assert #run probe(100, 21);
main :: () -> s32 {
    if !probe(100, 21) return 1;
    return 0;
}
"#;
    success(jai(&root, source, "run", &[]));
    for (before, after, mnemonic) in [
        ("bitmap:", "bitmap:vec", "pmovmskb.x"),
        ("start + offset - 2", "start + lanes*2", "lea.q"),
    ] {
        let source = source.replace(before, after);
        let out = jai(&root, &source, "check", &[]);
        let diagnostic = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{diagnostic}");
        assert!(
            diagnostic.contains(&format!(
                "#asm {mnemonic}: invalid instruction operand shape"
            )),
            "{diagnostic}"
        );
    }
}
