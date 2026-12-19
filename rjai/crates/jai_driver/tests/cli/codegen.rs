//! Exercise checked and optimized code through the installed compiler's entry point.
use std::fs;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Output};

use jai_test_support::TestRoot;

const HOST: &str = jai_semantic_model::Target::HOST.name();

fn program(target: &str) -> &'static str {
    if cfg!(windows) && target == HOST {
        "program.exe"
    } else {
        "program"
    }
}

fn build(root: &TestRoot, target: &str, release: bool, source: &str) -> Output {
    fs::write(root.join("case.jai"), source).unwrap();
    let mut c = Command::new(env!("CARGO_BIN_EXE_jai"));
    c.current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .args([
            "build",
            "case.jai",
            "-j",
            "1",
            "-target",
            target,
            "-o",
            program(target),
            "--no-color",
        ]);
    if release {
        c.arg("-release");
    }
    c.output().unwrap()
}

fn matrix(name: &str, source: &str, trap_imports: bool, check: impl Fn(bool, bool, Output)) {
    let root = TestRoot::new(name);
    for wasm in [false, true] {
        for release in [false, true] {
            let target = if wasm { "wasm64" } else { HOST };
            let compiled = build(&root, target, release, source);
            assert!(
                compiled.status.success(),
                "{target} release={release}: {compiled:?}"
            );
            let path = root.join(program(target));
            let out = if wasm {
                Command::new("wasmtime")
                    .args([
                        "run",
                        "-W",
                        "memory64=y",
                        "-W",
                        if trap_imports {
                            "unknown-imports-trap=y"
                        } else {
                            "unknown-imports-default=y"
                        },
                        "--invoke",
                        "main",
                    ])
                    .arg(path)
                    .args(["0", "0"])
                    .output()
            } else {
                Command::new(path).output()
            }
            .unwrap();
            check(wasm, release, out);
        }
    }
}

fn result(wasm: bool, out: &Output, expected: i32) {
    if wasm {
        assert!(out.status.success(), "{out:?}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            expected.to_string(),
            "{out:?}"
        );
    } else {
        assert_eq!(out.status.code(), Some(expected), "{out:?}");
    }
}

#[cfg(not(feature = "static-llvm"))]
#[test]
fn object_only_reports_unavailable_llvm_as_a_setup_error() {
    let root = TestRoot::new("object-llvm-unavailable");
    // Avoid the debug-producer load, which already reported setup errors.
    fs::write(
        root.join("build.jai"),
        r##"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .OBJECT_FILE;
    o.emit_debug_info = .NONE;
    o.os_target = .WINDOWS;
    o.cpu_target = .X64;
    o.output_executable_name = "part.obj";
    set_build_options(o, w);
    add_build_string("#program_export \"answer\" answer :: () -> s32 #c_call { return 31; }", w);
}
"##,
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .env("JAI_LIBLLVM", root.join("missing-provider"))
        .args(["meta", "build.jai", "--no-color"])
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{error}");
    assert!(
        error.contains("cannot load the LLVM library: JAI_LIBLLVM:"),
        "{error}"
    );
    assert!(error.contains("missing-provider"), "{error}");
    assert!(!error.contains("Internal compiler error"), "{error}");
    assert!(!root.join("part.obj").try_exists().unwrap());
}

#[test]
fn nested_bindings_precede_builtin_type_spellings() {
    matrix(
        "nested-builtin",
        r#"Box :: struct ($T: Type) {
    item: Type;
    Type :: enum u16 { A; B; }
    pick :: (x: Type, y: T) -> Type { return x; }
}
Packet :: struct {
    bytes: [W]u8;
    W :: size_of(Type);
    #if true { Type :: u16; }
}
main :: () -> s32 {
    B :: Box(u8);
    x: B;
    x.item = .B;
    if B.pick(x.item, 1) != B.Type.B return 1;
    if size_of(Packet) != 2 return 2;
    { Type :: u16; n: Type; if type_of(n) != u16 return 3; }
    m: Type = u8;
    if m != u8 return 4;
    return 0;
}"#,
        false,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn explicit_no_context_entry_still_returns_through_hosted_startup() {
    matrix(
        "hosted-no-context",
        r#"#import "Basic";
main :: () -> s32 { return 12; }
#entry_point other :: () -> s32 #no_context { return 43; }"#,
        true,
        |wasm, _, out| result(wasm, &out, 43),
    );
}

#[test]
fn wasm_heap_directory_does_not_bind_source_externals() {
    let root = TestRoot::new("wasm-heap-directory");
    let stock =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules/Default_Allocator");
    let copy = root.join("modules/StockCopy");
    fs::create_dir_all(&copy).unwrap();
    for file in ["module.jai", "wasm.jai"] {
        fs::copy(stock.join(file), copy.join(file)).unwrap();
    }
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.os_target = .WASM;
    o.cpu_target = .CUSTOM;
    o.output_executable_name = "heap.ll";
    o.output_type = .LLVM_IR;
    set_build_options(o, w);
    remap_import(w, "*", "Default_Allocator", "StockCopy");
    add_build_file("heap.jai", w);
}
"#,
    )
    .unwrap();
    // Both spellings denote an ordinary, unresolved i64 after native name
    // normalization. Neither may name or replace the allocator's slice.
    for source in [
        r#"#import "Basic";
__jai_wasm_image_blocks: s64 #elsewhere;
#program_export "probe" probe :: () -> s64 #c_call {
    return __jai_wasm_image_blocks;
}
main :: () {
    p := alloc(32);
    free(p);
}
"#,
        r#"#import "Basic";
another: s64 #elsewhere "__jai.wasm.image.blocks";
#program_export "probe" probe :: () -> s64 #c_call {
    return another;
}
main :: () {
    p := alloc(32);
    free(p);
}
"#,
    ] {
        fs::write(root.join("heap.jai"), source).unwrap();
        super::assert_success(&super::jai(&root, &["meta", "build.jai", "-j", "1"]));
        let ir = fs::read_to_string(root.join("heap.ll")).unwrap();
        assert!(ir.contains("@__jai_wasm_image_blocks = external global i64"));
        assert!(
            ir.contains("@__jai.wasm.image.blocks = private constant { i64, ptr } zeroinitializer")
        );
    }
}

#[test]
fn retained_default_arrays_resize_and_release_as_live_allocations() {
    matrix(
        "retained-default-arrays",
        r#"
#import "Basic";
#no_reset samples: [..] s64;
#no_reset spare: [..] s64;
ordinary: [2] s64;
fill :: (a: *[..] s64) {
    array_reserve(a, 4);
    array_add(a, cast(s64) 101);
    array_add(a, cast(s64) 202);
}
#run fill(*samples);
#run fill(*spare);
main :: () -> s32 {
    if samples.allocator.proc != context.allocator.proc return 11;
    a := context.allocator.proc;
    p := samples.data;
    q := spare.data;
    if a(.IS_THIS_YOURS, 0, 0, p, null) != p return 1;
    if a(.IS_THIS_YOURS, 0, 0, p + 1, null) != null return 2;
    if a(.IS_THIS_YOURS, 0, 0, *ordinary, null) != null return 3;
    if a(.RESIZE, 0x7fff_ffff_ffff_ffff, samples.allocated * 8, p, null) != null return 4;
    if a(.IS_THIS_YOURS, 0, 0, p, null) != p || samples[0] != 101 return 5;
    samples[0] = 404;
    wanted := samples.allocated + 1;
    array_reserve(*samples, wanted);
    if samples.allocated < wanted || samples.count != 2 || samples[0] != 404 || samples[1] != 202 return 6;
    if a(.IS_THIS_YOURS, 0, 0, p, null) != null return 7;
    if a(.IS_THIS_YOURS, 0, 0, q, null) != q || spare[0] != 101 return 8;
    array_reset(*spare);
    if spare.data != null || a(.IS_THIS_YOURS, 0, 0, q, null) != null return 9;
    array_add(*spare, cast(s64) 505);
    if spare[0] != 505 return 10;
    array_free(spare);
    array_free(samples);
    return 0;
}
"#,
        true,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn borrowed_any_returns_the_original_address_without_descriptor_spills() {
    let root = TestRoot::new("borrow-any");
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "borrow.ll";
    o.output_type = .LLVM_IR;
    set_build_options(o, w);
    add_build_file("borrow.jai", w);
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("borrow.jai"),
        r#"#program_export "borrow" borrow :: (p: **int) -> Any #no_context #no_debug {
    return p.*;
}
probe :: () -> bool {
    x := 1;
    y := 2;
    p := *x;
    a := borrow(*p);
    if a.type != type_info(*int) return false;
    (cast(**int) a.value_pointer).* = *y;
    return p == *y;
}
#assert #run probe();
"#,
    )
    .unwrap();
    super::assert_success(&super::jai(&root, &["meta", "build.jai", "-j", "1"]));
    let ir = fs::read_to_string(root.join("borrow.ll")).unwrap();
    let symbol = ir
        .lines()
        .find(|line| line.starts_with("@borrow = alias "))
        .unwrap()
        .split_whitespace()
        .last()
        .unwrap();
    let definition = format!("{symbol}(");
    let body = ir
        .split_once(&definition)
        .unwrap()
        .1
        .split_once("\n}")
        .unwrap()
        .0;
    // The pointer parameter may have a home, but the pair needs no scratch storage.
    assert!(
        body.lines()
            .filter(|line| line.contains(" = alloca "))
            .all(|line| line.contains("alloca ptr,")),
        "{body}"
    );
}

#[test]
fn any_preserves_nominal_payloads_and_borrows_mutable_table_entries() {
    let output = super::run_jai(
        r#"
Wrapped :: #type,distinct Any;
wrap :: () -> Wrapped { d: Wrapped; return d; }
tagged :: (item: Any) -> bool { return item.type == type_info(Wrapped); }
TABLE :: int.[10, 20, 30, 40];
change :: (item: Any) { (cast(*int) item.value_pointer).* += 1; }
by_value :: (copy: [4]int, i: int) -> int { change(copy[i]); return copy[i]; }
probe :: (i: int) -> s32 {
    d: Wrapped;
    if !tagged(d) || !tagged(wrap()) return 1;
    copy := TABLE;
    change(copy[i]);
    if by_value(copy, i) != 22 || copy[i] != 21 || TABLE[i] != 20 return 2;
    return 0;
}
#assert #run probe(1) == 0;
main :: () -> s32 { return probe(1); }
"#,
        "any-identity",
    );
    super::assert_success(&output);
}

#[test]
fn void_places_borrow_as_any_without_reading_a_payload() {
    let out = super::run_jai(
        r#"
#import "Basic";
observe :: (p: *void, calls: *int) -> *void { calls.* += 1; return p; }
probe :: () -> s32 {
    marker: void;
    p: *void;
    item: Any = marker;
    if item.type != type_info(void) || item.value_pointer != *marker return 1;
    if item.type.runtime_size != 0 return 2;
    empty := cast(Any) p.*;
    if empty.type != item.type || empty.value_pointer != null return 3;
    calls: int;
    live: Any = observe(*calls, *calls).*;
    if live.value_pointer != *calls || calls != 1 return 4;
    if sprint("% % %", marker, << p, p) != "void void null" return 5;
    missing: Any;
    missing.type = type_info(s32);
    if sprint("%", missing) != "(null value)" return 6;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
        "void-any",
    );
    super::assert_success(&out);
}

#[test]
fn void_markers_are_values_but_effects_are_not() {
    let root = TestRoot::new("void-effects");
    let source = r#"
zero :: () {}
take :: (x: void) {}
generic :: (x: $T) { #assert T == void; }
probe :: (flag: bool) {
    x, y: void;
    ifx flag then { zero(); } else zero();
    #assert type_of(zero()) == void;
    take(ifx flag then x else y);
    generic(ifx flag then y else x);
}
#run probe(true);
main :: () {}
"#;
    fs::write(root.join("main.jai"), source).unwrap();
    super::assert_success(&super::jai(&root, &["check", "main.jai", "--no-color"]));

    for (usage, message) in [
        ("take(zero());", "call returns no values"),
        ("generic(zero());", "call returns no values"),
        ("x = zero();", "call returns no values"),
        ("a := void.[zero()];", "call returns no values"),
        (
            "a := ifx flag then x else zero();",
            "expression produces no value",
        ),
        ("take(ifx flag then x);", "expression produces no value"),
        ("a := #run zero();", "expression produces no value"),
        (
            "i := 1; x = (i += 2);",
            "assignment does not produce a value",
        ),
    ] {
        fs::write(
            root.join("main.jai"),
            source.replace("take(ifx flag then x else y);", usage),
        )
        .unwrap();
        let out = super::jai(&root, &["check", "main.jai", "--no-color"]);
        assert_eq!(out.status.code(), Some(1), "{usage}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(&format!("Error: {message}")),
            "{usage}: {out:?}"
        );
    }
}

#[test]
fn assignment_in_a_condition_suggests_only_applicable_equality() {
    let root = TestRoot::new("assignment-condition");
    let source = r#"zero :: () {}
Point :: struct { x: int; }
main :: () {
    n := 1;
    p, q: Point;
    p = q;
    n += 1;
    zero();
    while outer := n == 1 { continue outer; }
    CONDITION
}
"#;
    let help = "use `==` to compare these values";
    let assignment = "assignment does not produce a value";
    for (usage, message, suggestion) in [
        ("if (n /* comment */ = 1) {}", assignment, true),
        ("if n += 1 {}", assignment, false),
        ("if n = (n += 1) {}", assignment, false),
        ("if p = q {}", assignment, false),
        ("x := (n = 1);", assignment, false),
        ("if zero() {}", "call returns no values", false),
    ] {
        fs::write(root.join("main.jai"), source.replace("CONDITION", usage)).unwrap();
        let out = super::jai(&root, &["check", "-j", "1", "main.jai", "--no-color"]);
        assert_eq!(out.status.code(), Some(1), "{usage}: {out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(stderr.matches("Error:").count(), 1, "{stderr}");
        assert!(stderr.contains(&format!("Error: {message}")), "{stderr}");
        assert_eq!(stderr.contains(help), suggestion, "{stderr}");
        if suggestion {
            assert!(stderr.contains(":10,25: Error:"), "{stderr}");
        }
    }
    fs::write(
        root.join("main.jai"),
        source.replace("CONDITION", "if (n /* comment */ == 1) {}"),
    )
    .unwrap();
    super::assert_success(&super::jai(&root, &[
        "check",
        "-j",
        "1",
        "main.jai",
        "--no-color",
    ]));
}

#[test]
fn vertex_offsets_compute_addresses_without_reading_the_base() {
    matrix(
        "vertex-offsets",
        r#"
Attributes :: struct { color: [4]float32; }
Vertex :: struct { position: [3]float32; using attrs: Attributes; }
offset :: (p: *Vertex) -> s32 {
    if cast(u64) *p.position != 0 return 1;
    if cast(u64) *p.color != 12 return 2;
    if cast(u64) *p.attrs.color[2] != 20 return 3;
    return 0;
}
#assert #run offset(null) == 0;
main :: () -> s32 { return offset(null); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn void_markers_do_not_turn_a_missing_or_expired_payload_into_storage() {
    for (name, body, expected) in [
        (
            "no-result",
            "f :: () {} main :: () { print(\"%\", f()); }",
            "no overload accepts the arguments",
        ),
        (
            "typed-copy",
            "copy :: ($T: Type, p: *void) { item: T = (.*) cast(*T) p; } #run copy(s32, null);",
            "Null pointer check failed",
        ),
        (
            "address-through-pointer-load",
            "Leaf :: struct { x: int; } Row :: struct { link: *Leaf; } #run { r: *Row; p := *r.link.x; }",
            "Null pointer check failed",
        ),
        (
            "address-through-slice-load",
            "Row :: struct { xs: []int; } #run { r: *Row; p := *r.xs[0]; }",
            "Null pointer check failed",
        ),
        (
            "marker-through-null-base",
            "Row :: struct { payload: int; end: void; } #run { row: *Row; item: void = row.end; }",
            "Null pointer check failed",
        ),
        (
            "typed-null",
            "#run { p: *s32; a: Any = p.*; }",
            "Null pointer check failed",
        ),
        (
            "void-null",
            "#run { p: *void; a: Any = p.*; n := (cast(*s32) a.value_pointer).*; }",
            "Null pointer check failed",
        ),
        (
            "expired",
            r#"
borrow :: () -> Any {
    n: s32 = 42;
    p: *void = *n;
    return p.*;
}
#run { a := borrow(); n := (cast(*s32) a.value_pointer).*; }
"#,
            "a memory reference names expired storage",
        ),
    ] {
        let root = TestRoot::new(name);
        fs::write(root.join("main.jai"), format!("#import \"Basic\";\n{body}")).unwrap();
        let out = super::jai(&root, &["check", "main.jai", "--no-color"]);
        assert_eq!(out.status.code(), Some(1), "{name}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(expected),
            "{name}: {out:?}"
        );
    }
}

#[test]
fn aligned_custom_allocations_keep_the_declared_file_arena() {
    let root = TestRoot::new("retained-static-arena");
    let source = r#"
#import "Basic";
Arena :: struct { tag: u8 = 9; bytes: [128]u8; }
first: Arena;
second: Arena;
#no_reset left: *void;
#no_reset right: *void;
#no_reset left_offset: s64;
#no_reset right_offset: s64;

fixed :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    if mode == .ALLOCATE && size <= 128 return data;
    return null;
}
place :: (arena: *Arena) -> *void, s64 {
    owner := Allocator.{fixed, *arena.bytes[0]};
    view, base := NewArray(1, u8, alignment = 128, allocator = owner);
    view[0] = 77;
    return view.data, view.data - cast(*u8) base;
}
#run {
    right, right_offset = place(*second);
    left, left_offset = place(*first);
}
main :: () -> s32 {
    if cast(u64) left % 128 != 0 || cast(u64) right % 128 != 0 return 1;
    if left != cast(*void) *first.bytes[left_offset] return 2;
    if right != cast(*void) *second.bytes[right_offset] return 3;
    if first.bytes[left_offset] != 0 || second.bytes[right_offset] != 0 return 4;
    (cast(*u8) left).* = 42;
    if first.tag != 9 || second.tag != 9 || (cast(*u8) right).* != 0 return 5;
    return cast(s32) first.bytes[left_offset];
}
"#;
    for release in [false, true] {
        let compiled = build(&root, HOST, release, source);
        assert!(compiled.status.success(), "release={release}: {compiled:?}");
        let out = Command::new(root.join(program(HOST))).output().unwrap();
        result(false, &out, 42);
    }
}

#[test]
fn native_initializer_dependencies_follow_selected_storage() {
    let root = TestRoot::new("initializer-dependencies");
    let callbacks = r#"
missing :: #system_library "missing_old_link_input";
old_call :: () -> s32 #foreign missing "old_call";
old :: () -> s32 #no_context { return old_call(); }
Op :: #type () -> s32 #no_context;
"#;
    for (name, source) in [
        (
            "global and field default",
            r#"
Slot :: struct { cb: Op = old; }
#no_reset cells: [1]Slot;
#no_reset op: Op = old;
#run { cells[0].cb = null; op = null; }
main :: () -> s32 {
    if cells[0].cb != null return cells[0].cb();
    if op != null return op();
    return 42;
}
"#,
        ),
        (
            "nested field seed and folded literal",
            r#"
Slot :: struct { cb: Op = old; n: s32 = 42; }
Box :: struct { slot: Slot; }
probe :: (replacement: Op) -> s32 {
    b := Box.{slot.cb = replacement};
    folded := Box.{slot.cb = null};
    if b.slot.cb != null || folded.slot.cb != null return 1;
    if folded.slot.n != 42 return 2;
    return b.slot.n;
}
main :: () -> s32 { return probe(null); }
"#,
        ),
        (
            "placed field seed and folded literal",
            r#"
Slot :: struct { start: void; #overlay(start) cb: Op = old; }
probe :: (replacement: Op) -> s32 {
    b := Slot.{cb = replacement};
    folded := Slot.{cb = null};
    if b.cb != null || folded.cb != null return 1;
    return 42;
}
main :: () -> s32 { return probe(null); }
"#,
        ),
        (
            "array-mixed",
            r#"
answer :: () -> s32 #no_context { return 7; }
Slot :: struct { cb: Op = old; other: Op = answer; n: s32 = 35; }
Box :: struct { slots: [2]Slot; }
probe :: (replacement: Op) -> s32 {
    b := Box.{slots[0].cb = replacement, slots[1] = Slot.{cb = replacement, n = 6}};
    if b.slots[0].cb != null || b.slots[1].cb != null return 1;
    if b.slots[1].n != 6 return 2;
    return b.slots[0].n + b.slots[0].other();
}
main :: () -> s32 { return probe(null); }
"#,
        ),
        (
            "default-overlay-alias",
            r#"
Slot :: struct { cb: Op = old; #overlay(cb) alias: Op = ---; }
probe :: (replacement: Op) -> s32 {
    b := Slot.{alias = replacement};
    if b.cb != null || b.alias != null return 1;
    return 42;
}
main :: () -> s32 { return probe(null); }
"#,
        ),
        (
            "partial-alias",
            r#"
Slot :: struct { word: u64 = 0x0000_002a_0000_0000; #overlay(word) low: u32 = ---; }
probe :: (value: u32) -> s32 {
    b := Slot.{low = value};
    if b.low != value return 1;
    return cast(s32) (b.word >> 32);
}
main :: () -> s32 { return probe(7); }
"#,
        ),
        (
            "untouched descriptor",
            r#"
seed : []Op : .[old];
#no_reset ops: []Op = seed;
answer :: () -> s32 #no_context { return 42; }
#run { seed[0] = answer; }
main :: () -> s32 { return ops[0](); }
"#,
        ),
        (
            "alias of retained descriptor",
            r#"
seed : []Op : .[old];
#no_reset ops: []Op = seed;
#run { ops[0] = null; }
main :: () -> s32 {
    if ops[0] != null || seed[0] != null return 1;
    if *ops[0] != *seed[0] return 2;
    return 42;
}
"#,
        ),
        (
            "compiler data alias",
            r#"
#import "Compiler";
seed : []Op : .[old];
make :: () -> []u8 {
    source: [8]u8;
    (cast(**Op) *source[0]).* = *seed[0];
    seed[0] = null;
    return add_global_data(source, .WRITABLE_NO_RESET);
}
data: []u8 = #run make();
main :: () -> s32 {
    pointer := (cast(**Op) data.data).*;
    if pointer != *seed[0] || pointer.* != null return 1;
    return 42;
}
"#,
        ),
    ] {
        let compiled = build(&root, HOST, false, &format!("{callbacks}{source}"));
        assert!(compiled.status.success(), "{name}: {compiled:?}");
        let out = Command::new(root.join(program(HOST))).output().unwrap();
        result(false, &out, 42);
    }
    for live in [
        r#"
Slot :: struct { cb: Op = old; n: s32 = 42; }
Box :: struct { slots: [2]Slot; }
probe :: (replacement: Op) -> s32 {
    b := Box.{slots[0].cb = replacement};
    return b.slots[1].cb();
}
main :: () -> s32 { return probe(null); }
"#,
        r#"
Slot :: struct { cb: Op = old; #overlay(cb) alias: Op = ---; n: s32; }
probe :: (value: s32) -> s32 {
    b := Slot.{n = value};
    return b.alias();
}
main :: () -> s32 { return probe(0); }
"#,
        r#"
seed : []Op : .[old];
#run { seed[0] = null; }
main :: () -> s32 { return seed[0](); }
"#,
    ] {
        let out = build(&root, HOST, false, &format!("{callbacks}{live}"));
        assert!(!out.status.success());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(if cfg!(windows) {
                "missing_old_link_input.lib"
            } else {
                "-lmissing_old_link_input"
            }),
            "{out:?}"
        );
    }
}

#[test]
fn field_defaults_reach_nested_literals_globals_and_reflected_initializers() {
    let root = TestRoot::new("field-default-used");
    let compiled = build(
        &root,
        HOST,
        false,
        r#"
answer :: () -> s32 #no_context { return 14; }
Op :: #type () -> s32 #no_context;
Slot :: struct { cb: Op = answer; n: s32; }
Box :: struct { slot: Slot; }
box: Box;
probe :: () -> s32 {
    nested := Box.{slot.n = 7};
    if nested.slot.n != 7 return 1;
    empty := Slot.{cb = null};
    info := cast(*Type_Info_Struct) type_info(Slot);
    if info.initializer == null return 2;
    info.initializer(*empty);
    return nested.slot.cb() + empty.cb() + box.slot.cb();
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
    );
    assert!(compiled.status.success(), "{compiled:?}");
    let out = Command::new(root.join(program(HOST))).output().unwrap();
    result(false, &out, 42);
}

#[test]
fn retained_type_without_a_compile_time_descriptor_read() {
    matrix(
        "retained-nominal",
        r#"
Record :: struct { payload: [13]u8; }
#no_reset tag: Type;
#run { tag = Record; }
main :: () -> s32 { if tag == Record return 42; return 1; }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn retained_descriptor_cannot_rebase_an_old_context_layout() {
    let root = TestRoot::new("retained-context-layout");
    let out = build(
        &root,
        "linux-x64",
        false,
        r#"
#no_reset before: *Type_Info_Struct;
#no_reset after: *Type_Info_Struct;
seed :: () -> bool {
    before = cast(*Type_Info_Struct) type_info(#Context);
    return true;
}
#add_context added := #run seed();
#run { if context.added after = cast(*Type_Info_Struct) type_info(#Context); }
main :: () -> s32 {
    if after != cast(*Type_Info_Struct) type_info(#Context) return 1;
    if before == after return 2;
    if before.members.count >= after.members.count return 3;
    return 42;
}
"#,
    );
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("superseded or ambiguous type descriptor"),
        "{out:?}"
    );
}

#[test]
fn retained_types_use_runtime_descriptors() {
    matrix(
        "retained-types",
        r#"
#no_reset tag: Type;
#no_reset tags: [2]Type;
#no_reset meta: *Type_Info;
#no_reset only: *Type_Info;
Record :: struct { payload: [13]u8; }
#run {
    tag = string;
    tags[0] = int;
    tags[1] = string;
    meta = type_info(int);
    only = type_info(Record);
}
probe :: () -> s32 {
    if tag != string || tags[0] != int || tags[1] != string return 1;
    if meta != type_info(int) return 2;
    if only.runtime_size != 13 return 3;
    return 42;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn retained_associated_signatures_keep_their_declaration_and_binders() {
    matrix(
        "retained-associated-signatures",
        r#"
Catalog :: struct {
    left :: (x: s32) -> s32 { return x; }
    right :: (x: s32) -> s32 { return x + 1; }
    identity :: (x: $T) -> T { return x; }
}
#no_reset left: *Type_Info;
#no_reset right: *Type_Info;
#no_reset signature: *Type_Info;
#no_reset binder: *Type_Info;
#run {
    for row: type_info(Catalog).members {
        if row.name == "left" left = row.type;
        if row.name == "right" right = row.type;
        if row.name == "identity" {
            signature = row.type;
            sig := cast(*Type_Info_Procedure) row.type;
            binder = sig.argument_types[0];
        }
    }
}
probe :: () -> s32 {
    if !left || !right || left == right return 1;
    if !signature || !binder || binder.type != .POLYMORPHIC_VARIABLE return 2;
    sig := cast(*Type_Info_Procedure) signature;
    if sig.argument_types[0] != binder || sig.return_types[0] != binder return 3;
    for row: type_info(Catalog).members {
        if row.name == "left" && row.type != left return 4;
        if row.name == "right" && row.type != right return 5;
        if row.name == "identity" && row.type != signature return 6;
    }
    return 42;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn retained_callbacks_select_their_own_global_dependencies() {
    matrix(
        "retained-callbacks",
        r#"
Operand :: struct { n: s32; }
Op :: #type (value: Operand) -> s32;
#no_reset dispatch: [2]Op;
#no_reset bias: s32;
plus :: (value: Operand) -> s32 { return value.n + bias; }
twice :: (value: Operand) -> s32 { return value.n * 2; }
#run { bias = 4; dispatch[0] = plus; dispatch[1] = twice; }
main :: () -> s32 {
    first := Operand.{17};
    next := Operand.{dispatch[0](first)};
    return dispatch[1](next);
}
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn retained_initializers_keep_their_distinct_targets() {
    matrix(
        "retained-initializers",
        r#"
First :: struct { a: s32 = 17; }
Pair :: [2]First;
Second :: struct { a: s32 = 25; }
#no_reset saved: #type (*void) #no_context;
#no_reset reflected: #type (*void) #no_context;
#run {
    saved = initializer_of(Pair);
    info := cast(*Type_Info_Struct) type_info(Second);
    reflected = info.initializer;
}
probe :: () -> s32 {
    y: Second; y.a = 0;
    reflected(*y);
    if y.a != 25 return 1;
    x: Pair; x[0].a = 0; x[1].a = 0;
    saved(*x);
    if x[0].a != 17 return 2;
    return x[1].a + y.a;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn array_truth_folds_only_constant_operands() {
    matrix(
        "array-truth",
        r#"
items :: u8.[0];
view : []u8 : items;
#assert is_constant(!items) && !(!items);
empty : [0]u8 : .[];
empty_view : []u8 : empty;
#assert !empty && !empty_view && empty_view.count == 0;
#assert cast(bool) view;
#if !items || !view { #assert false; }

hits: int;
make :: () -> [1]u8 { hits += 1; return items; }
kind :: ($$flag: bool) => #ifx is_constant(flag) then cast(u16) 42 else cast(u32) 7;
negate :: (unused: bool) => kind(!(#run make()));
cast_flag :: (unused: bool) => kind(cast(bool) (#run make()));
negation :: #code (negate(false));
conversion :: #code (cast_flag(false));
#assert negation.type == u16 && conversion.type == u16;
untouched :: () -> bool { return hits == 0; }
#assert #run untouched();

probe :: () -> s32 {
    if !(items || (#run make())) return 1;
    if !make() || hits != 1 return 2;
    if kind(cast(bool) make()) != 7 || hits != 2 return 3;
    local: [0]u8;
    if local || is_constant(!local) return 4;
    slice := view;
    if !slice || is_constant(!slice) return 5;
    slice.count = 0;
    if slice return 6;
    retained := ifx make() else items;
    if hits != 3 || retained.count != 1 return 7;
    return 42;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn named_aggregate_addresses_escape_local_declarations_and_relocate() {
    matrix(
        "named-address-escape",
        r#"
Range :: struct { lo, hi: int; }
Group :: struct { name: string; short, long: []Range; }
lookup :: () -> *Group {
    #if true {
        start :: Range.{1, 7};
        end :: Range.{8, 15};
        first :: Range.[start];
        last :: Range.[end];
        all :: Group.{"All", first, last};
        return *all;
    }
}
#no_reset saved: *Group;
#run { saved = lookup(); }
intervene :: (seed: int) -> int {
    other := Group.{"Other", Range.[Range.{seed,seed}], Range.[Range.{seed,seed}]};
    return other.short[0].lo;
}
probe :: () -> s32 {
    p := no_inline lookup();
    if no_inline intervene(31) != 31 return 1;
    if p != saved || p.name != "All" return 2;
    if p.short.count != 1 || p.short[0].hi != 7 return 3;
    if p.long.count != 1 || p.long[0].lo != 8 return 4;
    return 42;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn named_aggregate_addresses_share_storage_with_borrows() {
    matrix(
        "named-aggregate-addresses",
        r#"
Card :: struct { serial: int; data: []int; }
Deck :: struct(K: int) { item :: Card.{serial = 7}; }
A :: Card.{7, int.[13, 17]};
B :: Card.{7, int.[13, 17]};
P :: *A;
placed: *Card = P;
get :: () -> *Card { return *A; }
local :: ($key: int) -> *Card { C :: Card.{serial = 7}; return *C; }
values :: int.[13,17];
equal :: int.[13,17];
Holder :: struct { numbers: [2]int; }
zeros :: Holder.{}.numbers;
borrow :: () -> []int { return values; }
visit :: ($key: int) -> int {
    C :: int.[13,17];
    v: []int = C;
    p := *C;
    p.*[0] += 1;
    return v[0];
}
probe :: () -> s32 {
    p := get(); q := *B;
    if placed != p || p != *A || q == p return 1;
    if p.data.count != 2 || p.data[1] != 17 return 2;
    p.serial = 9; p.data[1] = 4;
    if placed.serial != 9 || q.serial != 7 || A.serial != 7 return 3;
    if *p.serial != *placed.serial || p.data.data != A.data.data return 10;
    if A.data[1] != 4 || q.data[1] != 17 return 4;
    if local(1) == local(2) || local(1) != local(1) return 5;
    D :: Deck(1); E :: Deck(2);
    if *D.item == *E.item || *D.item != *D.item return 6;
    a := borrow(); b := *values;
    a[0] = 9;
    if b.*[0] != 9 || values[0] != 13 || b == *equal return 7;
    b.*[1] = 5;
    if a[1] != 5 || visit(1) != 14 || visit(2) != 14 || visit(1) != 15 return 8;
    z := *zeros; v: []int = zeros;
    z.*[1] = 3;
    if v.count != 2 || v[1] != 3 || zeros[1] != 0 return 9;
    return 42;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn named_aggregate_addresses_survive_retained_placements() {
    matrix(
        "retained-aggregate-addresses",
        r#"
values :: s32.[1,2];
#no_reset saved: *[2]s32 = *values;
#run { saved.*[0] = 4; }
#run { a: []s32 = values; a[1] = a[0] + 3; }
main :: () -> s32 {
    a: []s32 = values;
    if saved != *values || values[0] != 1 return 1;
    return a[0]*10 + saved.*[1];
}
"#,
        false,
        |wasm, _, out| result(wasm, &out, 47),
    );
}

#[test]
fn named_aggregate_addresses_do_not_make_values_places() {
    let error = "cannot take the address of a non-addressable value";
    for (source, expected) in [
        ("A : int : 7; main :: () { p := *A; }", error),
        ("main :: () { A :: 7; p := *A; }", error),
        ("A :: \"text\"; main :: () { p := *A; }", error),
        ("A :: int.[1,2]; main :: () { p := *A[0]; }", error),
        ("A :: int.[1,2]; main :: () { i := 1; p := *A[i]; }", error),
        (
            "Card :: struct { serial: int; } A :: Card.{7}; main :: () { p := *A.serial; }",
            error,
        ),
        (
            "get :: () -> [2]int { return int.[1,2]; } main :: () { p := *get()[0]; }",
            error,
        ),
        (
            "Card :: struct { n: int; } A :: Card.{7}; main :: () { A.n = 9; }",
            "assignment target is not writable",
        ),
        (
            "A :: int.[1,2]; P :: *A; bits :: cast(u64) P; main :: () -> u64 { return bits; }",
            "expression is not a compile-time constant",
        ),
    ] {
        let out = super::run_jai(source, "named-aggregate-address-reject");
        assert_eq!(out.status.code(), Some(1), "{source}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(expected),
            "{source}: {out:?}"
        );
    }
}

#[test]
fn constant_view_literals_keep_writable_backing_per_site_and_instance() {
    matrix(
        "constant-view-literals",
        r#"
rows : [2][]s32 : .[.[1,2], .[1,2]];
global_rows : [2][]s32 = .[.[1,2], .[1,2]];
#no_reset saved: []s32 = .[1,2];
#run { saved[0] = 5; }
get :: (i: int) -> []s32 { return rows[i]; }
visit :: ($key: s32) -> s32 {
    left: []s32 = .[1,2];
    right: []s32 = .[1,2];
    left[0] += 1;
    return left[0]*10 + right[0];
}
probe :: () -> s32 {
    a := get(0);
    a[0] = 9;
    if get(1)[0] != 1 || get(0)[0] != 9 || rows[0][0] != 9 return 1;
    copy := global_rows;
    copy[0][0] = 7;
    if global_rows[0][0] != 7 || global_rows[1][0] != 1 || a[0] != 9 return 2;
    if visit(1) != 21 || visit(2) != 21 || visit(1) != 31 return 3;
    if saved[0] != 5 return 4;
    return 42;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn constant_view_borrows_select_declarations_and_published_results() {
    matrix(
        "constant-view-results",
        r#"
A :: s32.[1,2];
B :: s32.[1,2];
fixed :: () -> [2]s32 { return .[1,2]; }
global_bytes: []u8 = .[1,2];
bytes :: () -> []u8 { return global_bytes; }
texts :: () -> []string { return .["a","b"]; }
rows : [4][]s32 : .[A, A, B, #run fixed()];
byte_rows : [2][]u8 : .[#run bytes(), #run bytes()];
text_rows : [2][]string : .[#run texts(), #run texts()];
probe :: () -> s32 {
    values := rows;
    values[0][0] = 4;
    values[3][0] = 5;
    if values[1][0] != 4 || values[2][0] != 1 || rows[3][0] != 5 return 1;
    b := byte_rows;
    b[0][0] = 7;
    if byte_rows[0][0] != 7 || b[1][0] != 1 return 2;
    s := text_rows;
    s[0][0] = "red";
    if text_rows[0][0].count != 3 || s[1][0].count != 1 return 3;
    return 42;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn returned_record_tables_snapshot_live_storage() {
    matrix(
        "returned-record-tables",
        r#"
#import "Basic";
Kind :: enum u8 { Small; Large; }
Row :: struct { key: u16; label: string; kind: Kind; enabled: bool; get: () -> s32; link: *int; weight: int = 19; }
answer :: () -> s32 { return 42; }
source: []Row = .[.{7, "old", .Small, false, null, null, 11}];
fixed :: () -> []Row { return source; }
grow :: (populate: bool) -> []Row {
    rows: [..]Row;
    if populate {
        first: Row;
        first.key = 1;
        first.label = "first";
        array_add(*rows, first);
        array_reserve(*rows, rows.allocated + 1);
        array_add(*rows, Row.{2, "second", .Large, true, answer, null, 23});
    }
    return rows;
}
TABLE :: #run,stallable grow(true);
empty_rows :: #run grow(false);
copy_rows := #run fixed();
probe :: () -> s32 {
    if empty_rows.count != 0 || empty_rows.data != null return 1;
    if TABLE.count != 2 || TABLE[0].get != null return 2;
    if TABLE[1].kind != .Large || !TABLE[1].enabled return 3;
    if TABLE[1].label != "second" || copy_rows[0].label != "old" return 4;
    total := 0;
    for TABLE total += cast(int) it.key;
    if total != 3 return 5;
    shared := copy_rows;
    shared[0].key = 8;
    if source[0].key != 7 || copy_rows[0].key != 8 return 6;
    if TABLE[0].link != null || TABLE[0].weight != 19 || TABLE[1].weight != 23 return 7;
    return TABLE[1].get();
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn returned_record_tables_snapshot_nested_fields() {
    matrix(
        "returned-nested-records",
        r#"
Point :: struct { x: float; y: float; }
Marker :: struct { label: string; position: Point; get: () -> s32; }
Row :: struct { id: u8; first: Marker; last: Marker; }
answer :: () -> s32 { return 42; }
source: []Row = .[.{1, .{"a", .{1.25, 2.5}, null}, .{"b", .{3.5, 4.25}, answer}}];
make :: () -> []Row { return source; }
TABLE :: #run make();
probe :: () -> s32 {
    if TABLE[0].first.position.y != 2.5 || TABLE[0].last.position.x != 3.5 return 1;
    if TABLE[0].first.get != null || TABLE[0].last.label != "b" return 2;
    return TABLE[0].last.get();
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn returned_record_tables_snapshot_file_contents() {
    let root = TestRoot::new("returned-record-file");
    fs::write(root.join("body"), b"lavender").unwrap();
    let out = build(
        &root,
        HOST,
        false,
        r#"
#import "Basic";
#import "File";
Row :: struct { body: string; }
load :: () -> []Row {
    rows: [..]Row;
    body, ok := read_entire_file("body");
    if ok array_add(*rows, Row.{body});
    return rows;
}
TABLE :: #run load();
#assert TABLE.count == 1;
#assert TABLE[0].body == "lavender";
load_bytes :: () -> []u8 {
    body, ok := read_entire_file("body");
    return cast([]u8) body;
}
ByteRow :: struct { body: u8; }
load_rows :: () -> []ByteRow {
    body, ok := read_entire_file("body");
    rows: []ByteRow;
    rows.count = body.count;
    rows.data = cast(*ByteRow) body.data;
    return rows;
}
BYTES :: #run load_bytes();
ROWS :: #run load_rows();
#assert BYTES.count == 8;
#assert BYTES[0] == 108;
#assert BYTES[7] == 114;
#assert ROWS.count == 8;
#assert ROWS[0].body == 108;
#assert ROWS[7].body == 114;
main :: () {}
"#,
    );
    assert!(out.status.success(), "{out:?}");

    let out = super::run_jai(
        r#"
#import "Basic";
ByteRow :: struct { body: u8; }
load :: () -> []ByteRow {
    bytes: []ByteRow;
    bytes.data = cast(*ByteRow) alloc(2);
    bytes.count = 2;
    bytes[0].body = 1;
    return bytes;
}
BYTES :: #run load();
main :: () { print("%", BYTES.count); }
"#,
        "returned-byte-hole",
    );
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr)
                .contains("read of memory that is not initialized"),
        "{out:?}"
    );
}

#[test]
fn returned_byte_views_survive_workspace_wait() {
    let root = TestRoot::new("returned-byte-wait");
    fs::write(root.join("body"), b"lavender").unwrap();
    let out = build(
        &root,
        HOST,
        false,
        r#"
#import "Compiler";
#import "Basic";
#import "File";
Envelope :: struct { tag: int; payload: [2][]u8; }
load :: () -> Envelope {
    body, ok := read_entire_file("body");
    assert(ok);
    prefix := cast([]u8) body;
    prefix.count = 3;
    envelope := Envelope.{42, .[prefix, cast([]u8) body]};
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    compiler_begin_intercept(w);
    add_build_string("main :: () {}", w);
    while true {
        m := compiler_wait_for_message();
        assert(m != null);
        if m.kind != .COMPLETE continue;
        assert((cast(*Message_Complete) m).error_code == 0);
        break;
    }
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
    return envelope;
}
TABLE :: #run load();
main :: () -> s32 {
    parts := TABLE.payload;
    if parts[0].count != 3 || parts[1].count != 8 return 1;
    if parts[0][2] != 118 || parts[1][7] != 114 return 2;
    return cast(s32) TABLE.tag;
}
"#,
    );
    assert!(out.status.success(), "{out:?}");
    let out = Command::new(root.join(program(HOST))).output().unwrap();
    result(false, &out, 42);
}

#[test]
fn returned_byte_views_distinguish_child_file_borrows_from_parent_copies() {
    let root = TestRoot::new("child-file-views");
    fs::write(root.join("child.jai"), "main :: () {}\n").unwrap();
    let source = r#"
#import "Basic";
#import "Compiler";
paths :: () -> []u8, []u8, []u8, []u8 {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, w);
    compiler_begin_intercept(w);
    add_build_file("child.jai", w);
    borrowed: []u8;
    while true {
        m := compiler_wait_for_message();
        assert(m != null && m.workspace == w);
        if m.kind == .COMPLETE {
            assert((cast(*Message_Complete) m).error_code == .NONE);
            break;
        }
        if m.kind != .FILE continue;
        file := cast(*Message_File) m;
        path := file.fully_pathed_filename;
        if path.count < 9 continue;
        suffix := string.{9, path.data + path.count - 9};
        if suffix != "child.jai" continue;
        borrowed = cast([]u8) path;
    }
    assert(borrowed.count >= 9);
    compiler_end_intercept(w);
    // Ending interception leaves the path readable. Only the copies outlive destruction.
    owned := cast([]u8) copy_string(cast(string) borrowed);
    published := add_global_data(borrowed, .WRITABLE);
    endpoint := published;
    endpoint.data += published.count;
    endpoint.count = 0;
    compiler_destroy_workspace(w);
    borrowed.count = 0;
    return owned, published, endpoint, borrowed;
}
COPY, PATH, END, REPLY :: #run paths();
main :: () -> s32 {
    if REPLY.count != 0 || REPLY.data != null return 1;
    if END.count != 0 || END.data != PATH.data + PATH.count return 2;
    if COPY.count < 9 || COPY.count != PATH.count return 3;
    for COPY if it != PATH[it_index] return 4;
    for "child.jai" if it != COPY[COPY.count - 9 + it_index] return 5;
    return 42;
}
"#;
    let out = build(&root, HOST, false, source);
    assert!(out.status.success(), "{out:?}");
    let out = Command::new(root.join(program(HOST))).output().unwrap();
    result(false, &out, 42);

    let stale = source.replace("borrowed.count = 0;", "");
    let out = build(&root, HOST, false, &stale);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && stderr.contains("#run result 4:")
            && stderr.contains("expired storage"),
        "{out:?}"
    );
}

#[test]
fn modify_preserves_c_string_input_identity() {
    let out = super::run_jai(
        r#"
f :: ($p: *u8) -> int #modify { return true; } { return 7; }
left : *u8 : "A";
right : *u8 : "A";
choose :: ($p: *u8, $q: *u8) -> *u8 #modify { p = q; return true; } { return p; }
clear :: ($p: *u8) -> *u8 #modify { p = null; return true; } { return p; }
first :: ($p: *s8) -> s8 #modify { return true; } { return p[0]; }
#assert #run first("A") == 65;
Label :: struct { index: int; names: [2]*u8; }
select :: ($label: Label, $other: *u8) -> *u8 #modify {
    label.index = 1;
    label.names[1] = other;
    return true;
} { return label.names[label.index]; }
last :: ($names: ..*u8) -> *u8 #modify { return true; } { return names[1]; }
touch :: ($p: *u8) -> u8 #modify { p[0] = 66; return true; } { return p[0]; }
Inner :: struct { p: *u8 = "A"; #overlay(p) bits: u64 = ---; }
Outer :: struct { item: Inner; }
get :: ($box: Outer) -> u8 #modify { td := type_info(Inner); return true; } { return box.item.p[0]; }
signed :: ($p: *u8, $q: *s8) -> s8 #modify { q = cast(*s8) p; return true; } { return q[0]; }
main :: () -> s32 {
    if f("A") != 7 return 1;
    p := choose(left, right);
    if p == left || p != right || p[0] != 65 || p[1] != 0 return 2;
    if clear(left) != null return 3;
    if select(Label.{0, .[left, null]}, right) != right return 4;
    if last(left, right) != right return 5;
    if touch("A") != 65 return 6;
    if signed("", "A") != 0 return 7;
    if get(Outer.{}) != 65 return 8;
    return 0;
}
"#,
        "modify-c-string-inputs",
    );
    super::assert_success(&out);
}

#[test]
fn modify_does_not_publish_unrelated_addresses() {
    let address = "cannot use a compile-time address as a `*u8` constant";
    for (body, expected) in [
        (r#"p = "A"; return true;"#, address),
        ("p = s.data; return true;", address),
        ("p += 1; return true;", address),
        ("p += 1; p -= 1; return true;", address),
        ("n: u8 = 65; p = *n; return true;", address),
        ("p = cast(*u8) (cast(u64) p + z); return true;", address),
        (
            "p += 1; return false, \"skip pointer\";",
            "Error: skip pointer",
        ),
    ] {
        let source = format!(
            r#"
f :: ($p: *u8, $z: u64, $s: string) -> int #modify {{ {body} }} {{ return 7; }}
main :: () {{ n := f("A", 0, "A"); }}
"#
        );
        let out = super::run_jai(&source, "modify-pointer-refusal");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains(expected),
            "{body}: {out:?}"
        );
        if expected != address {
            assert!(!err.contains(address), "{out:?}");
        }
    }
    let out = super::run_jai(
        r#"p : *u8 : "A"; get :: () -> *u8 { return p; } x :: #run get(); main :: () { y := x; }"#,
        "run-c-string-pointer",
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && err.contains(address), "{out:?}");
}

#[test]
fn modify_snapshots_only_accepted_byte_views() {
    let root = TestRoot::new("modify-byte-views");
    fs::write(root.join("body"), b"lavender").unwrap();
    let out = build(
        &root,
        HOST,
        false,
        r#"
#import "Basic";
#import "File";
match_body :: ($s: []u8) -> bool #modify {
    body, ok := read_entire_file("body");
    if !ok return false;
    s = cast([]u8) body;
    return true;
} { return s.count == 8 && s[3] == 101; }
#assert #run match_body(u8.[1, 2]);
main :: () {}
"#,
    );
    assert!(out.status.success(), "{out:?}");

    let out = super::run_jai(
        r#"
#import "Basic";
choose :: ($s: []u8) -> int #modify {
    s.data = cast(*u8) alloc(1);
    s.count = 1;
    return false, "skip payload";
} { return 1; }
#assert #run choose(u8.[1, 2]) == 1;
main :: () {}
"#,
        "modify-rejected-byte-view",
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && err.contains("Error: skip payload")
            && !err.contains("not initialized"),
        "{out:?}"
    );
}

#[test]
fn returned_byte_views_preserve_only_valid_empty_compiler_addresses() {
    let ordinary = r#"
#import "Basic";
make :: () -> []u8 {
    owner: [..]u8;
    array_add(*owner, cast(u8) 2);
    view: []u8 = owner;
    view.count = 0;
    array_free(owner);
    return view;
}
EMPTY :: #run make();
main :: () -> s32 { if EMPTY.count != 0 || EMPTY.data != null return 1; return 0; }
"#;
    super::assert_success(&super::run_jai(ordinary, "unused-byte-storage"));
    let expired = super::run_jai(
        &ordinary.replace("view.count = 0;", ""),
        "expired-byte-storage",
    );
    assert!(
        !expired.status.success()
            && String::from_utf8_lossy(&expired.stderr).contains("expired storage"),
        "{expired:?}"
    );

    let source = r#"
#import "Basic";
#import "Compiler";
make :: () -> []u8, []u8, []u8 {
    source: [3]u8 = .[1, 2, 3];
    all := add_global_data(source, .WRITABLE);
    empty := all;
    empty.count = 0;
    empty.data += 3;
    first := all;
    first.data += 1;
    second := all;
    second.data += 1;
    parts: []u8;
    memcpy(*parts.data, *first.data, 4);
    memcpy((cast(*u8) *parts.data) + 4, (cast(*u8) *second.data) + 4, 4);
    return all, empty, parts;
}
ALL, END, PARTS :: #run make();
#run {
    if ALL.data + 3 != END.data compiler_report("lost empty compiler subview");
    if ALL.data + 1 != PARTS.data compiler_report("lost equivalent donors");
}
main :: () {}
"#;
    super::assert_success(&super::run_jai(source, "empty-compiler-end"));
    let invalid = super::run_jai(&source.replace("+= 3;", "+= 4;"), "empty-compiler-outside");
    let stderr = String::from_utf8_lossy(&invalid.stderr);
    assert!(
        !invalid.status.success()
            && stderr.contains("#run result 2:")
            && (stderr.contains("exceeds its allocation")
                || stderr.contains("exceed its originating parent")),
        "{invalid:?}"
    );
}

#[test]
fn returned_byte_views_reject_partial_references() {
    let out = super::run_jai(
        r#"
#import "Basic";
load :: () -> []u8 {
    n := 42;
    bytes: []u8;
    bytes.data = cast(*u8) alloc(8);
    bytes.count = 1;
    (cast(**int) bytes.data).* = *n;
    return bytes;
}
BYTES :: #run load();
#assert BYTES.count == 1;
main :: () {}
"#,
        "returned-byte-fragment",
    );
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr)
                .contains("returned scalar contains reference bytes"),
        "{out:?}"
    );
}

#[test]
fn returned_record_tables_reject_invalid_snapshots() {
    for (field, body, expected) in [
        (
            "*int",
            "rows[0].value = *n;",
            "returned scalar contains reference bytes",
        ),
        (
            "*int",
            "(cast(*u64) *rows[0].value).* = 1;",
            "cannot use a compile-time address",
        ),
        (
            "int",
            "(cast(**int) *rows[0].value).* = *n;",
            "returned scalar contains reference bytes",
        ),
        (
            "string",
            "bytes: [..]u8; array_add(*bytes, cast(u8) 7); rows[0].value.data = bytes.data; rows[0].value.count = 1; array_free(bytes);",
            "expired storage",
        ),
        (
            "Details",
            "bytes: [..]u8; array_add(*bytes, cast(u8) 7); rows[0].value.text.data = bytes.data; rows[0].value.text.count = 1; array_free(bytes);",
            "record 0 field `value`: field `text`: a memory reference names expired storage",
        ),
        (
            "() -> s32",
            "(cast(*Other) *rows[0].value).* = other;",
            "returned procedure signature differs from its checked body",
        ),
        (
            "[]Row",
            "rows[0].value = rows;",
            "unsupported #run record field",
        ),
        ("int", "array_free(owner);", "expired storage"),
        (
            "string",
            "rows[0].value.data = cast(*u8) alloc(1); rows[0].value.count = 1;",
            "read of memory that is not initialized",
        ),
        (
            "string",
            "rows[0].value.count = 1;",
            "returned descriptor lacks retained backing",
        ),
        (
            "() -> s32",
            "(cast(*u64) *rows[0].value).* = 1;",
            "non-null procedure result has no certified body",
        ),
        (
            "string",
            "bytes: [..]u8; array_add(*bytes, cast(u8) 7); rows[0].value.data = bytes.data; rows[0].value.count = 0x7fff_ffff_ffff_ffff;",
            "record 0 field `value`: selected array view bounds exceed its originating parent",
        ),
        (
            "int",
            "rows.count = 0x7fff_ffff_ffff_ffff;",
            "array-view byte extent overflows",
        ),
    ] {
        let out = super::run_jai(
            &format!(
                r#"
#import "Basic";
Details :: struct {{ tag: u8; text: string; }}
Row :: struct {{ value: {field}; }}
n: int;
Other :: #type (x: s32) -> s32;
other :: (x: s32) -> s32 {{ return x; }}
make :: () -> []Row {{
    owner: [..]Row;
    row: Row;
    array_add(*owner, row);
    rows: []Row = owner;
    {body}
    return rows;
}}
TABLE :: #run make();
main :: () {{ print("%", TABLE.count); }}
"#
            ),
            "invalid-returned-record-table",
        );
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains(expected),
            "{body}: {out:?}"
        );
    }
}

#[test]
fn runtime_strings_do_not_implicitly_supply_a_terminator() {
    let out = super::run_jai(
        r#"borrow :: (s: string) -> *u8 { return s; } main :: () { borrow("abc"); }"#,
        "runtime-c-string",
    );
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("cannot convert `string` to `*u8`"),
        "{out:?}"
    );
}

#[test]
fn static_c_strings_keep_their_bytes_and_storage_through_views() {
    matrix(
        "static-c-strings",
        r#"
text :: "A\x00\xFF";
P : *u8 : text;
empty : *s8 : cast(*s8) "";
#assert empty != null;
#assert cast(bool) empty;
#no_reset saved: *u8;
#run { saved = P + 1; }
Item :: struct { name: *s8 = "\xFF"; read: (*u8) -> u8; }
first :: (p: *u8) -> u8 { return p[0]; }
items : []Item = .[.{read = first}, .{name = "AB", read = first}];
labels : [2]*u8 : .[P, "ok"];
slots : []*u8 = .["ok", "ok"];
other : []*u8 = .["ok", "ok"];
baked :: ($p: *u8) -> u8 { return p[1]; }
probe :: (i: int) -> bool {
    if labels[i][1] != 107 || labels[i][2] != 0 return false;
    if empty[0] != 0 || text.count != 3 || P[1] != 0 || P[2] != 255 || P[3] != 0 return false;
    if items[0].name[0] != -1 || items[0].name[1] != 0 || items[i].name[1] != 66 return false;
    if slots[0] == slots[1] return false;
    slots[0] = labels[0];
    if other[0][0] != 111 || items[0].read(slots[0]) != 65 return false;
    key :: "xy";
    a: *s8 = key;
    b: *u8 = key;
    return cast(*u8) a == b && baked("xy") == 121;
}
#assert #run probe(1);
main :: () -> s32 {
    if saved != P + 1 || saved[1] != 255 return 1;
    if !probe(1) return 2;
    return 0;
}
"#,
        false,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn c_string_retention_preserves_aliases_but_resets_independent_bytes() {
    matrix(
        "c-string-retention",
        r#"
key :: "abc";
P : *u8 : key;
Q : *s8 : key;
ordinary : *u8 : "abc";
seed : *u8 : "abc";
#no_reset untouched: *u8 = seed;
#no_reset tail: *u8;
write_bytes :: () -> bool {
    tail = P + 1;
    Q[1] = 88;
    ordinary[1] = 89;
    seed[1] = 90;
    return tail[0] == 88 && P[1] == 88 && ordinary[1] == 89 && seed[1] == 90;
}
#assert #run write_bytes();
main :: () -> s32 {
    if ordinary[1] != 98 return 1;
    if untouched != seed || untouched[1] != 90 return 2;
    if tail != P + 1 || tail[0] != 88 || Q[1] != 88 return 3;
    tail[0] = 33;
    if P[1] != 33 || Q[1] != 33 || ordinary[1] != 98 return 4;
    return 0;
}
"#,
        false,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn grouped_string_constants_keep_broadcast_and_result_identity() {
    super::assert_success(&super::run_jai(
        r#"
pair :: () -> string, string { return "xy", "xy"; }
probe :: () -> s32 {
    key, other :: #run pair();
    a: *s8 = key;
    b: *u8 = key;
    c: *u8 = other;
    a[0] = 81;
    if b[0] != 81 || c[0] != 120 return 1;
    left, right :: "xy";
    p: *u8 = left;
    q: *u8 = left;
    r: *u8 = right;
    p[1] = 33;
    if q[1] != 33 || r[1] != 33 return 2;
    x, y: *u8 = #run pair();
    x[0] = 42;
    if y[0] != 120 return 3;
    x, y = "ab";
    if x != y return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "grouped-c-string",
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn reflected_foreign_callback_needs_no_literal_array() {
    super::assert_success(&super::run_jai(
        r#"
libc :: #system_library "c";
magnitude :: (n: s32) -> s32 #foreign libc "abs";
Op :: #type (n: s32) -> s32 #c_call;
scalar : Op : magnitude;
Token :: struct(T: Type, F: T) { x: int; }
probe :: () -> s32 {
    td := type_info(Token(Op, scalar));
    p := td.specified_parameters[1];
    f := (cast(*Op) (td.constant_storage.data + p.offset_into_constant_storage)).*;
    return f(-23);
}
#assert #run probe() == 23;
main :: () -> s32 { if probe() != 23 return 1; return 0; }
"#,
        "reflected-foreign-scalar",
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn reflected_literal_keeps_its_selected_callback_for_the_next_entry() {
    super::assert_success(&super::run_jai(
        r#"
libc :: #system_library "c";
magnitude :: (n: s32) -> s32 #foreign libc "abs";
Op :: #type (n: s32) -> s32 #c_call;
Item :: struct { name: *u8; call: Op; }
items : []Item : .[.{name = "token", call = magnitude}];
Token :: struct(K: []Item) { x: int; }
observe :: () -> bool {
    td := type_info(Token(items));
    p := td.specified_parameters[0];
    q := (cast(*[]Item) (td.constant_storage.data + p.offset_into_constant_storage)).*;
    return q.data == items.data && q.count == 1 && q[0].name == items[0].name;
}
first :: #run observe();
invoke :: (ready: bool) -> s32 {
    if !ready return 0;
    return items[0].call(-42);
}
#assert #run invoke(first) == 42;
main :: () -> s32 { if invoke(observe()) != 42 return 1; return 0; }
"#,
        "reflected-foreign",
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn reflected_literal_requires_its_callback_before_observation() {
    // Nothing calls the foreign function. Its address must be installed before
    // the descriptor exposes this writable array to another CTFE entry.
    let out = super::run_jai(
        r#"
missing :: #system_library "rjai_missing_descriptor_callback";
source :: (n: s32) -> s32 #foreign missing "read_value";
Op :: #type (n: s32) -> s32 #c_call;
Item :: struct { name: *u8; call: Op; }
items : []Item : .[.{name = "token", call = source}];
Token :: struct(K: []Item) { x: int; }
observe :: () -> bool {
    td := type_info(Token(items));
    p := td.specified_parameters[0];
    q := (cast(*[]Item) (td.constant_storage.data + p.offset_into_constant_storage)).*;
    return q.data == items.data && q.count == 1 && q[0].name == items[0].name;
}
#assert #run observe();
main :: () {}
"#,
        "reflected-missing-callback",
    );
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && error.contains("cannot load host library `rjai_missing_descriptor_callback`"),
        "{out:?}"
    );
}

#[test]
fn reflected_empty_view_uses_its_formal_without_changing_a_fixed_argument() {
    super::assert_success(&super::run_jai(
        r#"
raw : [0]*u8 : .[];
items : []*u8 : raw;
View :: struct(K: []*u8) { x: int; }
Fixed :: struct(K: [0]*u8) { x: int; }
probe :: () -> bool {
    td := type_info(View(items));
    p := td.specified_parameters[0];
    f := type_info(Fixed(raw)).specified_parameters[0];
    if f.type != type_info([0]*u8) || p.type != type_info([]*u8) return false;
    q := (cast(*[]*u8) (td.constant_storage.data + p.offset_into_constant_storage)).*;
    return raw.count == 0 && q.count == 0 && q.data == null && q.data == items.data;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        "reflected-empty-view",
    ));
}

#[test]
fn reflected_constants_share_writable_literal_storage_with_their_issuer() {
    for (name, source) in [
        (
            "reflected-pointer",
            r#"
P : *u8 : "token";
Token :: struct(K: *u8) { x: int; }
alias : *u8 = P;
probe :: () -> bool {
    alias[0] = 65;
    td := type_info(Token(P));
    p := td.specified_parameters[0];
    q := (cast(**u8) (td.constant_storage.data + p.offset_into_constant_storage)).*;
    if q != P || alias != P || q[0] != 65 || q[5] != 0 return false;
    q[0] = 66;
    return P[0] == 66;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        ),
        (
            "reflected-strings",
            r#"
items : []string : .["token"];
Token :: struct(K: []string) { x: int; }
probe :: () -> bool {
    td := type_info(Token(items));
    p := td.specified_parameters[0];
    q := (cast(*[]string) (td.constant_storage.data + p.offset_into_constant_storage)).*;
    if q.count != 1 || q.data != items.data || q[0].data != items[0].data return false;
    q[0].data[0] = 66;
    return items[0].data[0] == 66;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        ),
        (
            "reflected-view",
            r#"
P : *u8 : "token";
items : []*u8 : .[P];
Token :: struct(K: []*u8) { x: int; }
token_type : Type = Token(items);
#no_reset saved: *u8;
probe :: (write: bool) -> bool {
    if token_type != Token(items) return false;
    td := type_info(Token(items));
    p := td.specified_parameters[0];
    q := (cast(*[]*u8) (td.constant_storage.data + p.offset_into_constant_storage)).*;
    if q.count != 1 || q.data != items.data || q[0] != P return false;
    if write { saved = q[0]; saved[0] = 66; }
    return saved == P && q[0][0] == 66;
}
#assert #run probe(true);
main :: () -> s32 { if !probe(false) return 1; return 0; }
"#,
        ),
    ] {
        super::assert_success(&super::run_jai(source, name));
    }
}

#[test]
fn constant_view_retention_keeps_one_allocation_even_for_unobserved_aliases() {
    matrix(
        "constant-view-retention",
        r#"
seed : []s32 : .[1,2];
#no_reset a: []s32 = seed;
#no_reset b: []s32 = seed;
other : []s32 : .[1,2];
#no_reset untouched: []s32 = other;
ordinary: [2]s32 = .[1,2];
#no_reset borrowed: []s32;
#run { b[0] = 4; other[0] = 6; borrowed = ordinary; ordinary[0] = 5; }
main :: () -> s32 {
    if a.data != b.data || a.data != seed.data return 1;
    if borrowed.data != ordinary.data || borrowed[0] != 1 return 2;
    if untouched.data != other.data || untouched[0] != 6 return 3;
    a[1] = 7;
    return b[0]*10 + seed[1];
}
"#,
        false,
        |wasm, _, out| result(wasm, &out, 47),
    );
}

#[test]
fn constant_view_retention_stops_at_the_first_placed_backing() {
    matrix(
        "constant-view-nested-retention",
        r#"
source : s32 = 17;
inner : []*s32 : .[cast(*s32)null];
outer : [][]*s32 : .[inner];
#no_reset target : [][]*s32 = outer;
old : []s32 : .[3];
replacement : []s32 : .[5];
placed : [][]s32 : .[old];
#no_reset redirected : [][]s32 = placed;
#run {
    inner[0] = *source;
    source = 4;
    old[0] = 9;
    placed[0] = replacement;
    replacement[0] = 7;
}
main :: () -> s32 {
    if target[0].data != inner.data || !target[0][0] return 1;
    if redirected[0].data != replacement.data || redirected[0][0] != 7 return 2;
    if old[0] != 3 return 3;
    return target[0][0].*;
}
"#,
        false,
        |wasm, _, out| result(wasm, &out, 17),
    );
}

#[test]
fn void_marker_parameters_preserve_arguments_and_addressable_homes() {
    matrix(
        "void-formal",
        r#"
Entry :: struct { payload: int; end: void; }
step :: (before: int, marker: $T, after: int) -> int {
    #assert T == void;
    erased: Any = marker;
    if erased.value_pointer != *marker || erased.type != type_info(void) return -1;
    return before + after + size_of(T);
}
pass :: (marker: void) -> int { return step(31, marker, 11); }
next :: (calls: *int) -> *void { calls.* += 1; return null; }
copy :: ($T: Type, calls: *int) -> int {
    item: T = (.*) cast(*T) next(calls);
    if *item == null return -2;
    return pass(item);
}
probe :: () -> s32 {
    calls: int;
    if copy(void, *calls) != 42 || calls != 1 return 2;
    if pass(next(*calls).*) != 42 || calls != 2 return 3;
    local: void;
    record: Entry;
    if pass(local) != 42 || pass(record.end) != 42 return 1;
    fn: (void) -> int = pass;
    return cast(s32) fn(local);
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn specialized_void_result_is_an_effect_in_direct_and_baked_calls() {
    let out = super::run_jai(
        r#"
increment :: (p: *s32) { p.* += 1; }
forward :: no_inline ($R: Type, p: *s32) -> R {
    callback: #type (p: *s32) -> R = increment;
    callback(p);
}
probe :: () -> s32 {
    n: s32 = 35;
    forward(void, *n);
    baked :: #bake_arguments forward(R = void);
    baked(*n);
    return n;
}
#assert #run probe() == 37;
main :: () -> s32 { return probe(); }
"#,
        "specialized-void",
    );
    assert_eq!(out.status.code(), Some(37), "{out:?}");
}

#[test]
fn zero_result_overload_evaluates_once_before_cleanup() {
    let out = super::run_jai(
        r#"
Mode :: enum u32 { FAST :: 3; }
change :: (p: *s32, mode: s32) -> void { p.* = p.* * 10 + mode; }
change :: (p: *s32, mode: Mode) -> void {
    defer p.* = p.* * 10 + 7;
    if mode == .FAST return change(p, cast(s32) mode);
    p.* = 9;
}
probe :: () -> s32 {
    n: s32;
    change(*n, Mode.FAST);
    return n;
}
#assert #run probe() == 37;
main :: () -> s32 { return probe(); }
"#,
        "void-forward-direct",
    );
    assert_eq!(out.status.code(), Some(37), "{out:?}");
}

#[test]
fn zero_result_callbacks_check_independently_bound_void_without_deducing_it() {
    let source = r#"
Box :: struct { R :: void; n: s32; }
set :: (p: *s32) { p.* += 7; }
add :: (p: *$T) -> T.R { p.n += 30; }
forward :: ($R: Type, f: #type (p: $T) -> R, p: T) { f(p); }
apply :: (f: #type (p: *Box), p: *Box) { f(p); }
choose :: (x: $T, f: #type (p: T)) { forward(void, f, x); }
choose :: (x: $T, f: #type (p: T) -> $R) { f(x); }
probe :: () -> s32 {
    b: Box;
    choose(*b.n, set);
    apply(add, *b);
    return b.n;
}
#assert #run probe() == 37;
main :: () -> s32 { return probe(); }
"#;
    let out = super::run_jai(source, "callback-void-evidence");
    assert_eq!(out.status.code(), Some(37), "{out:?}");
}

#[test]
fn specialized_void_forwards_callback_or_local_marker() {
    let out = super::run_jai(
        r#"
increment :: (p: *s32) { p.* = p.* * 10 + 3; }
forward :: no_inline (p: *s32, call: bool, $Returns: Type = void) -> Returns {
    defer p.* += 2;
    if call {
        callback: #type (p: *s32) -> Returns = increment;
        return callback(p);
    }
    ret: Returns;
    return ret;
}
probe :: () -> s32 {
    n: s32 = 3;
    forward(*n, true);
    forward(*n, false);
    return n;
}
#assert #run probe() == 37;
main :: () -> s32 { return probe(); }
"#,
        "void-forward-combined",
    );
    assert_eq!(out.status.code(), Some(37), "{out:?}");
}

#[test]
fn empty_return_does_not_discard_values_or_accept_arbitrary_effects() {
    let root = TestRoot::new("void-forward-invalid");
    for expr in ["scalar()", "multi()", "x", "x = 0", "zero(), zero()"] {
        let source = r#"
scalar :: () -> s32 { return 7; }
multi :: () -> void, s32 { v: void; return v, 3; }
zero :: () {}
forward :: () -> void { x: s32; return EXPR; }
main :: () { forward(); }
"#;
        fs::write(root.join("main.jai"), source.replace("EXPR", expr)).unwrap();
        let out = super::jai(&root, &["check", "main.jai", "--no-color"]);
        assert_eq!(out.status.code(), Some(1), "{expr}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr)
                .contains("`forward` returns no values, but `return` supplies"),
            "{expr}: {out:?}"
        );
    }
}

#[test]
fn contextual_void_arrow_checks_its_body_as_a_statement() {
    let source = r#"
apply :: (f: #type (*s32) -> void) -> s32 { n:s32; f(*n); return n; }
set :: (x:*s32) -> bool { x.* = 37; return true; }
main :: () -> s32 { return apply((x) => set(x)); }
"#;
    let out = super::run_jai(source, "effect-callback");
    assert_eq!(out.status.code(), Some(37), "{out:?}");
    let out = super::run_jai(&source.replace("-> bool", "-> bool #must"), "must-callback");
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("marked #must"),
        "{out:?}"
    );
}

#[test]
fn void_arrow_runs_the_call_and_rejects_discarded_results() {
    let out = super::run_jai(
        r#"
record :: (p: *s32) { p.* = p.* * 10 + 3; }
forward :: ($R: Type, p: *s32) -> R #expand => record(p);
probe :: () -> s32 { n: s32; forward(void, *n); return n * 10 + 7; }
#assert #run probe() == 37;
main :: () -> s32 { return probe(); }
"#,
        "void-arrow",
    );
    assert_eq!(out.status.code(), Some(37), "{out:?}");
    for (source, reason) in [
        (
            "scalar :: () -> s32 { return 7; } f :: () -> void => scalar(); main :: () { f(); }",
            "arrow body produces a value",
        ),
        (
            "f :: ($T: Type) -> (x: T = 1) { return; } main :: () { f(void); }",
            "cannot have a result default",
        ),
    ] {
        let out = super::run_jai(source, "invalid-void-result");
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(reason),
            "{out:?}"
        );
    }
}

#[test]
fn void_markers_preserve_result_positions_across_indirect_calls() {
    matrix(
        "void-results",
        r#"
Token :: #type,distinct void;
Callback :: #type (tag: Token, n: s32) -> void, s32, Token, s32;
produce :: no_inline (tag: Token, n: s32) -> void, s32, Token, s32 {
    values: [1]void;
    return values[0], n, tag, n+4;
}
route :: no_inline (f: Callback, tag: Token) -> void, s32, Token, s32 {
    return f(tag, 19);
}
probe :: () -> s32 {
    values: [1]void;
    marker, left, tag, right := route(produce, cast(Token) values[0]);
    #assert type_of(marker) == void;
    #assert type_of(tag) == Token;
    if left != 19 || right != 23 return 1;
    return left + right;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn void_marker_retains_its_address_without_a_storage_default() {
    matrix(
        "void-marker",
        r#"
Entry :: struct {
    id: s64 #align 1;
    length: s32 #align 1;
    bytes: void;
} #no_padding
probe :: (n:s32) -> s32 {
    entry: Entry;
    if entry.id != 0 || entry.length != 0 return 1;
    if size_of(Entry) != 12 || cast(*u8) *entry.bytes != cast(*u8) *entry + 12 return 2;
    constant := Entry.{id = 7};
    runtime := Entry.{length = n};
    if constant.id != 7 || constant.length != 0 || runtime.id != 0 return 3;
    return runtime.length;
}
RESULT :: #run probe(42);
#assert RESULT == 42;
main :: () -> s32 { return probe(42); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn void_marker_rejects_an_explicit_initializer_even_from_a_void_call() {
    let out = super::run_jai(
        "Entry :: struct { length: int; bytes: void; } f :: () {} main :: () { e := Entry.{bytes = f()}; }",
        "void-marker-init",
    );
    assert!(!out.status.success());
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(message.contains("void field marks an address"), "{message}");
}

#[test]
fn widened_arithmetic_counts_only_possible_overflows() {
    let root = TestRoot::new("widened-arithmetic");
    fs::write(
        root.join("widths.jai"),
        r#"
#program_export
limits :: (x: u8, y: s8) -> int {
    centered := cast(int) x - 53;
    fit := cast(s16) x + 32512;
    high := cast(s16) x + 32513;
    product := cast(s16) y * 256;
    negated := cast(s16) y * -256;
    delta := cast(u16) x - 1;
    square := cast(u16) x * cast(u16) x;
    return centered ^ cast(int) fit ^ cast(int) high ^ cast(int) product ^ cast(int) negated ^ cast(int) delta ^ cast(int) square;
}
main :: () {}
"#,
    )
    .unwrap();
    let output = super::jai(&root, &["inspect", "ir", "widths.jai", "limits", "-g"]);
    super::assert_success(&output);
    let ir = String::from_utf8(output.stdout).unwrap();
    // Only high, negated and delta can overflow. Three checks stay inline.
    assert!(!ir.contains("@jai.checked."), "{ir}");
    assert_eq!(
        ir.matches("call void @__arithmetic_overflow(").count(),
        3,
        "{ir}"
    );
    for (op, rhs) in [("sadd", 32513), ("smul", -256), ("usub", 1)] {
        let intrinsic = format!("@llvm.{op}.with.overflow.i16(");
        let operand = format!(", i16 {rhs})");
        assert!(
            ir.lines()
                .any(|line| line.contains(&intrinsic) && line.contains(&operand)),
            "{ir}"
        );
    }
}

#[test]
fn range_steps_do_not_emit_ordinal_overflow_checks() {
    let root = TestRoot::new("range-step-checks");
    fs::write(
        root.join("step.jai"),
        r#"
#program_export
forward :: (a:u64, b:u64) -> u64 {
    x:u64 = 0;
    for a..b x ^= it;
    return x;
}
#program_export
steered :: (a:s32, b:s32) -> s32 {
    x:s32 = 0;
    for a..b { x ^= it; if it == 3 it = 1; }
    return x;
}
#program_export
reverse :: (a:u64, b:u64) -> u64 {
    x:u64 = 0;
    for < a..b x ^= it;
    return x;
}
#program_export
reverse_steered :: (a:u64, b:u64) -> u64 {
    x:u64 = 0;
    for < a..b { x ^= it; if it == 3 it = 1; }
    return x;
}
main :: () {}
"#,
    )
    .unwrap();
    // Wide bounds or repeated rewinds can exhaust a signed ordinal. The
    // unoptimized IR must only step the cursor after checking its endpoint.
    for name in ["forward", "steered", "reverse", "reverse_steered"] {
        let output = super::jai(&root, &["inspect", "ir", "step.jai", name]);
        super::assert_success(&output);
        let ir = String::from_utf8(output.stdout).unwrap();
        assert!(ir.starts_with("define ") && ir.contains(" = phi i"), "{ir}");
        assert!(!ir.contains("call void @__arithmetic_overflow("), "{ir}");
    }
}

#[test]
fn inclusive_ranges_stop_before_stepping_past_the_extremes() {
    matrix(
        "range-endpoints",
        r#"
skip :: no_inline (cursor: *int) { cursor.* += 1; }
visit :: () -> s32 {
    hi: u32 = 0xffffffff;
    lo: s32 = -2147483648;
    n := 0;
    for i: hi-2..hi {
        if i != hi-2+cast(u32)n return 1;
        n += 1;
        continue;
    }
    if n != 3 return 2;
    for < i: lo..lo+2 {
        if i != lo+cast(s32)(n-1) return 3;
        n -= 1;
    }
    if n != 0 return 4;
    for hi..hi-1 return 5;
    for < lo+1..lo return 6;
    top: u64 = 0xffffffffffffffff;
    for top-1..top { n += 1; if it == top continue; }
    for < i: 0..top {
        if i != top - cast(u64)(n - 2) return 15;
        if n == 3 break;
        n += 1;
    }
    if n != 3 return 7;

    trace := 0;
    visits := 0;
    for cursor: 1..5 {
        visits += 1;
        if visits > 4 return 8;
        trace = trace * 10 + cursor;
        if cursor == 2 skip(*cursor);
    }
    if trace != 1245 return 9;
    trace = 0;
    visits = 0;
    for < 1..5 {
        visits += 1;
        if visits > 3 return 10;
        trace = trace * 10 + it;
        defer it -= 1;
        continue;
    }
    if trace != 531 return 11;
    trace = 0;
    visits = 0;
    for 1..3 {
        visits += 1;
        if visits > 4 return 12;
        trace = trace * 10 + it;
        if it == 3 && visits == 3 it = 2;
    }
    if trace != 1233 return 13;
    visits = 0;
    for 1..5 {
        visits += 1;
        if visits != 1 return 14;
        it = 10;
    }
    return 42;
}
ct :: #run visit();
main :: () -> s32 {
    if ct != 42 return ct + 10;
    return visit();
}
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn array_index_writes_steer_fallthrough_and_continue_in_vm_and_native() {
    matrix(
        "array-index-step",
        r#"
bump :: () #expand { `defer { ``i += 1; } }
advance :: () #expand { bump(); }
visit :: () -> s32 {
    values: [5]int = .[1, 2, 3, 4, 5];
    view: []int = values;
    total := 0;
    for view {
        total = 10 * total + it;
        if it == 1 { it_index += 1; continue; }
        it_index += 2;
    }
    if total != 13 return 1;
    total = 0;
    for <* item, i: values {
        total = 10 * total + item.*;
        for k: 0..1 {
            if k == 0 continue;
            i -= 1;
            continue item;
        }
        return 2;
    }
    if total != 531 return 3;
    total = 0;
    for item, i: view {
        total = 10 * total + item;
        advance();
    }
    if total != 135 return 4;
    return 42;
}
ct :: #run visit();
main :: () -> s32 {
    if ct != 42 return ct + 10;
    return visit();
}
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn resizable_iteration_tracks_the_selected_descriptor() {
    let run = super::run_jai(
        r#"#import "Basic";
grow :: (reserve: int) -> int {
    queue: [..]int;
    defer array_free(queue);
    if reserve array_reserve(*queue, reserve);
    array_add(*queue, 0);
    total := 0;
    for value, i: queue {
        total += value + 1;
        if i < 60 {
            defer array_add(*queue, value + 1);
            continue;
        }
    }
    return total;
}
choose :: (calls: *int) -> int { calls.* += 1; return 0; }
visit :: () {
    first := int.[1,2,3];
    second := int.[4,5,6,7];
    headers: [1][..]int;
    a := *headers[0];
    a.data = first.data;
    a.allocated = first.count; a.count = first.count;
    calls, trace: int;
    for *=true, <=true value, i: headers[choose(*calls)] {
        trace = trace * 10 + value.*;
        if i == 2 {
            a.data = second.data;
            a.allocated = second.count; a.count = second.count;
        }
    }
    print("reverse % calls %\n", trace, calls);
    a.count = 2;
    for < value, i: a.* {
        if i >= 2 { print("escaped\n"); break; }
        a.count = second.count;
        i = a.count;
    }
    trace = 0;
    empty: [..]int;
    for value, i: a.* {
        trace = trace * 10 + value;
        if i == 0 { a = *empty; i += 1; continue; }
        headers[0].count = 0;
    }
    print("shrink %\n", trace);
}
mixed :: () {
    first := int.[1,2,3];
    view: []int = first;
    values: [..]int;
    values.data = first.data;
    values.allocated = first.count; values.count = first.count;
    trace := 0;
    for x: view {
        view.count = 0;
        trace = trace * 10 + x;
    }
    for x: values {
        trace = trace * 10 + x;
        if x == 1 { for j: 0..0 { remove x; continue x; } }
    }
    print("mixed %\n", trace);
}
report :: () { print("grow % %\n", grow(128), grow(0)); visit(); mixed(); }
#run { report(); }
main :: () { report(); }
"#,
        "resizable-iteration",
    );
    super::assert_success(&run);
    let expected = b"grow 1891 1891\nreverse 354 calls 1\nshrink 46\nmixed 123132\n";
    assert_eq!(
        run.stdout,
        [expected.as_slice(), expected.as_slice()].concat()
    );
}

#[test]
fn remove_checks_the_original_slot_after_shrink() {
    let run = super::run_jai(
        r#"main :: () {
    data := int.[1,2];
    view: []int = data;
    for value, i: view {
        if i == 1 { view.count = 1; remove value; }
    }
}"#,
        "remove-after-shrink",
    );
    let error = String::from_utf8_lossy(&run.stderr);
    assert!(
        !run.status.success() && error.contains("array index 1 out of bounds (count 1)"),
        "{error}"
    );
}

#[test]
fn narrow_negative_constants_survive_loop_and_branch_optimization() {
    matrix(
        "codegen-negative",
        r#"
H :: #import "Float16"; S :: #import "Sloppy_Math";
f :: (a:u32)->s32 { n:s32 = -14; while (a & 0x400)==0 {a <<= 1; n -= 1;} return n; }
main :: ()->s32 {
    if f(1) != -24 return 1;
    x:=H.float16_to_float32(1);
    if (cast(*u32)*x).* != 0x33800000 return 2;
    if S.min_of_type(s8) == -128 return 42;
    return 3;
}
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn explicit_enum_cast_uses_backing_range_and_keeps_nominal_type() {
    matrix(
        "integer-to-enum",
        r#"
Kind :: enum s32 { Three :: 3; }
Piece :: enum u8 { Pawn :: 1; }
Bits :: enum_flags u16 { A; }
Opcode :: enum u8 { Data :: 200; }
decode :: (p:*Opcode) -> Piece { return cast(Piece) p[2]; }
probe :: (raw:u32, piece:int, high:u32, bit:u8)->s32 {
    if cast(Kind) raw != .Three return 1;
    if cast(Piece) piece != Piece.Pawn return 2;
    mask: Bits = xx bit;
    if cast(u16) mask != 128 return 3;
    if cast(int) cast,trunc(Kind) high != -2147483648 return 4;
    folded :: cast,no_check(Piece) cast(s32) 257;
    if folded != Piece.Pawn return 5;
    codes: [3]Opcode;
    codes[2] = .Data;
    wide: Bits = xx decode(codes.data);
    if cast(u16) wide != 200 return 6;
    if cast,trunc(Piece) wide != cast(Piece) Opcode.Data return 7;
    return 42;
}
RESULT :: #run probe(3, 1, 0x80000000, 128);
#assert RESULT == 42;
main :: ()->s32 { return probe(3, 1, 0x80000000, 128); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
    let out = super::run_jai(
        r#"
Kind :: enum s32 { Three :: 3; }
probe :: (raw:u32)->s32 { return cast(s32) cast(Kind) raw; }
main :: ()->s32 { if probe(0x80000000) == -2147483648 return 42; return 1; }
"#,
        "enum-high-bit",
    );
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("cast bounds check failed: value 2147483648"),
        "{out:?}"
    );
}

#[test]
fn string_cast_borrows_fixed_and_dynamic_byte_arrays() {
    matrix(
        "string-array-borrow",
        r#"
Label :: #type,isa string;
Small_Bytes :: struct { data: [23]u8; }
Entry :: struct { using bytes: Small_Bytes; }
Block :: union {
    words: [2]u64;
    bytes: [16]u8;
}
probe :: () -> s32 {
    block: Block;
    block.bytes[0] = 255;
    text := cast(string) block.bytes;
    if text.data != block.bytes.data || text.count != 16 return 1;
    block.bytes[15] = 90;
    bytes: []u8 = block.bytes;
    if text != cast(string) bytes || text[0] != 255 || text[1] != 0 || text[15] != 90 return 2;
    text.data[2] = 42;
    if block.bytes[2] != 42 return 3;
    dynamic: [..]u8;
    dynamic.data = bytes.data;
    dynamic.count = 3;
    dynamic.allocated = 16;
    entry: Entry;
    fixed_label := cast(Label) entry.data;
    dynamic_label := cast(Label) dynamic;
    #assert type_of(fixed_label) == Label;
    #assert type_of(dynamic_label) == Label;
    short: string = xx dynamic;
    dynamic.count = 0;
    empty := cast(string) dynamic;
    if empty.count != 0 || empty.data != bytes.data return 4;
    if short.count != 3 || short.data != bytes.data return 5;
    no_bytes: [0]u8;
    blank := cast(string) no_bytes;
    if blank.data != null || blank.count != 0 return 6;
    fixed_text: string = fixed_label;
    dynamic_text: string = dynamic_label;
    if fixed_text.data != entry.bytes.data.data || fixed_text.count != 23 return 7;
    if dynamic_text.data != bytes.data || dynamic_text.count != 3 return 8;
    fixed_text.data[22] = dynamic_text.data[2];
    if entry.data[22] != 42 return 9;
    return short[2];
}
RESULT :: #run probe();
#assert RESULT == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn string_cast_requires_explicit_unsigned_bytes() {
    for (source, error) in [
        (
            "Label :: #type,isa string; main :: () { a: [2]u8; s: Label = a; }",
            "cannot convert `[2]u8` to `Label`",
        ),
        (
            "Label :: #type,isa string; main :: () { a: [..]s8; s := cast(Label) a; }",
            "invalid cast",
        ),
        (
            "main :: () { a: [2]u8; s: string = a; }",
            "cannot convert `[2]u8` to `string`",
        ),
        (
            "main :: () { a: [2]s8; s := cast(string) a; }",
            "invalid cast",
        ),
        (
            "main :: () { a: [2]u16; s := cast(string) a; }",
            "invalid cast",
        ),
    ] {
        let out = super::run_jai(source, "string-array-reject");
        assert!(!out.status.success());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(error),
            "{out:?}"
        );
    }
}

#[test]
fn scalar_choice_fits_do_not_narrow_operators_or_change_rank() {
    matrix(
        "scalar-choice-fit",
        r#"
A : u16 : 1;
B : u16 : 2;
choose :: (x: u8)  -> int { return 8; }
choose :: (x: u16) -> int { return 16; }
choose :: (x: Any) -> int { return 99; }
prefer :: (x: u8)  -> int { return -x.(s64); }
prefer :: (x: u32) -> int { return x; }
fallback :: (x: u8)  -> int { return x; }
fallback :: (x: Any) -> int { return 99; }
probe :: (flag: bool) -> bool {
    local := ifx flag then A else B;
    if choose(A) != 16 || choose(local) != 16 || prefer(local) != local return false;
    if choose(ifx flag then cast(u16)1 else cast(u16)2) != 16 return false;
    if choose(ifx flag then A else { ifx !flag then B else A; }) != 16 return false;
    if prefer(ifx flag then A else B) != local return false;
    if fallback(ifx flag then A else B) != local return false;
    x: u8 = 5;
    if choose(ifx flag then x else (#ifx true then A else missing)) != 8 return false;
    if prefer(~(ifx flag then A else B)) != (ifx flag then 65534 else 65533) return false;
    minimum: s8 = -(#ifx true then 64 + 64 else missing);
    selected: u8 = ~(#ifx true then 1 else missing);
    if minimum != -128 || selected != 254 return false;
    signed: u8 = ~(ifx true then cast(s16) -256 else cast(s16) -1);
    negated: u8 = -(ifx true then cast(s16) -255 else cast(s16) -1);
    literal: u8 = ~(ifx flag then 1 else 2);
    if signed != 255 || negated != 255 || literal != (ifx flag then 254 else 253) return false;
    boxed: Any = A;
    if choose(ifx flag then boxed else B) != 99 return false;
    return true;
}
#assert #run probe(true) && probe(false);
main :: () -> s32 { return ifx probe(true) && probe(false) then 0 else 1; }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 0),
    );
    for (name, expr) in [
        ("complement", "~(ifx flag then A else B)"),
        ("untaken", "ifx true then A else cast(u16) 256"),
        (
            "negative-input",
            "~(ifx true then cast(s16) -257 else cast(s16) -1)",
        ),
    ] {
        let output = super::run_jai(
            &format!(
                r#"
A : u16 : 1;
B : u16 : 2;
only :: (v: u8) -> int {{ return v; }}
probe :: (flag: bool) -> int {{ return only({expr}); }}
main :: () {{ probe(true); }}
"#
            ),
            name,
        );
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("cannot convert"),
            "{output:?}"
        );
    }
    let output = super::run_jai(
        "main :: () { x: s8 = -(#ifx true then 129 else missing); }",
        "negative-static",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("`-129` is outside the range of `s8`"),
        "{output:?}"
    );
}

#[test]
fn integer_peers_supply_storage_only_to_fitting_untyped_choices() {
    super::assert_success(&super::run_jai(
        r#"
probe :: (flag: bool, word: u64) -> bool {
    if word != (ifx flag then 1 else 0xffffffffffffffff) return false;
    if (ifx flag then 1 else 0xffffffffffffffff) != word return false;
    if (word & (ifx flag then 1)) != (ifx flag then 1 else 0) return false;
    if word != (ifx flag then { ifx !flag then 2 else 1; } else 0xffffffffffffffff) return false;
    byte: u8 = 2;
    #assert type_of(word + (ifx flag then 1 else 2)) == u64;
    #assert type_of((ifx flag then 1 else 2) + word) == u64;
    #assert type_of((ifx flag then 1 else 2) + 1) == s64;
    #assert type_of(word + (ifx flag then cast(s64) 1 else 2)) == s128;
    #assert type_of((ifx flag then 1 else 256) * byte) == u16;
    #assert type_of(byte + (ifx flag then 256 else -1)) == s16;
    #assert type_of((ifx flag then -1 else 256) + byte) == s16;
    #assert type_of(byte + (#ifx true then (ifx flag then 256 else 1) else missing)) == u16;
    product: u64 = byte * (ifx flag then 1 else 256);
    if product != (ifx flag then 2 else 512) return false;
    return byte < (ifx flag then 256 else 3);
}
check :: () -> bool { return probe(true, 1) && probe(false, 0xffffffffffffffff); }
#assert #run check();
main :: () -> s32 { return ifx check() then 0 else 1; }
"#,
        "integer-peer-choice",
    ));
    for (name, expr) in [
        ("signed-variable", "ifx flag then signed else 1"),
        (
            "signed-constants",
            "ifx flag then cast(s64) 1 else cast(s64) 2",
        ),
        ("negative-arm", "ifx flag then 1 else -1"),
    ] {
        let output = super::run_jai(
            &format!(
                r#"
probe :: (flag: bool, word: u64, signed: s64) -> bool {{ return word == ({expr}); }}
main :: () {{ probe(true, 1, 1); }}
"#
            ),
            name,
        );
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("cannot combine `u64` and `s64`"),
            "{output:?}"
        );
    }
}

#[test]
fn integer_choices_preserve_syntax_hints_and_nested_ranges() {
    super::assert_success(&super::run_jai(
        r#"
mask :: (p: bool, b: u8) -> u64 {
    total: u64 = b + (ifx p then ~0 else 1);
    return total;
}
probe :: (p: bool, q: bool, b: u8, w: u64, s: s64) -> bool {
    total: u64 = b + (ifx p then xx 256 else 1);
    if total != (ifx p then 257 else 2) return false;
    if ((ifx p then w else w) == ~0) != p return false;
    if ((ifx p then w else w) == ((xx 1) + 1)) == p return false;
    nested := b + (ifx p then (ifx q then 1 else 2) else 256);
    retained := b + (ifx (ifx p then 1 else 0) else 2);
    if type_of(retained) != u8 || retained != (ifx p then 2 else 3) return false;
    signed := w + (ifx p then (ifx q then 1 else 2) else s);
    #assert type_of(nested) == u16 && type_of(signed) == s128;
    #assert type_of((ifx p then 1 else 2) & w) == u64;
    raw := (ifx p then -1 else 0) & w;
    if type_of(raw) != s64 || raw != (ifx p then -1 else 0) return false;
    if ((ifx p then (ifx q then 1 else 2) else xx 3) == 3) == p return false;
    #assert type_of((ifx p then 1 else 2) + (ifx q then 3 else 4)) == s64;
    if nested != (ifx p then 2 else 257) return false;
    return signed == (ifx p then 0x10000000000000000 else 1);
}
wrap :: (p: bool, b: u8) -> bool #no_aoc {
    left := cast(u8) (((ifx p then 1 else 2) + b) / 2);
    right := cast(u8) ((b + (ifx p then 1 else 2)) / 2);
    quoted := cast(u8) ((ifx p then "A" else 0) + b);
    if quoted != cast(u8) (b + (ifx p then "A" else 0)) return false;
    return left == 0 && right == 0 && quoted == (ifx p then 64 else 255);
}
check :: () -> bool {
    return mask(true, 0) == 0xffffffffffffffff
        && wrap(true, 255) && wrap(false, 255)
        && probe(true, true, 1, 0xffffffffffffffff, -1)
        && probe(false, false, 1, 2, -1);
}
#assert #run check();
main :: () -> s32 { return ifx check() then 0 else 1; }
"#,
        "integer-choice-context",
    ));
}

#[test]
fn wide_choice_rounds_only_at_the_final_literal_join() {
    super::assert_success(&super::run_jai(
        r#"
visits: int;
tick :: () { visits += 1; }
wide :: (p: bool, q: bool) => ifx p then (ifx q then 0.1 else 0.5) else 1e40;
known :: (p: bool) => ifx p then (ifx true then 0.1 else 0.5) else 1e40;
peer :: (p: bool, q: bool) => ifx p then { tick(); ifx q then 0.1 else 0.5; } else cast(float64) 1.0;
rounded :: (p: bool, q: bool) => ifx p then (ifx q then cast(float32) 0.1 else cast(float32) 0.5) else cast(float64) 1e40;
probe :: () -> s32 {
    visits = 0;
    direct := cast(float64) 0.1;
    if wide(true, true) != direct || known(true) != direct return 1;
    if wide(true, false) != 0.5 || wide(false, true) != cast(float64) 1e40 return 2;
    #assert type_of(peer(true, true)) == float64;
    if peer(true, true) != direct || peer(false, true) != 1.0 || visits != 1 return 3;
    if rounded(true, true) != cast(float64) cast(float32) 0.1 return 4;
    single := cast(float32) (ifx true then 18014399583223809 else 1.0);
    if single != 0h5a800001 return 5;
    s: float32; d: float64;
    s, d = ifx true then { tick(); 18014399583223809; } else 1.0;
    if visits != 2 || s != single || d != cast(float64) 18014399583223809 return 6;
    a: u8; b: u16;
    a, b = ifx true then { tick(); 1; } else 255;
    if visits != 3 || a != 1 || b != 1 return 7;
    x, y := ifx true then cast(float64) 0.1 else 1.0;
    if type_of(x) != float64 || x != direct || y != direct return 8;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "wide-choice-rounding",
    ));
}

#[test]
fn wide_choice_retains_each_consumers_rounding_without_replaying_the_source() {
    super::assert_success(&super::run_jai(
        r#"
retain :: (p: $T) => ifx (ifx p then 0.1 else 0.0) else 1e40;
mixed :: (p: $T, q: bool) => ifx p then (ifx (ifx q then 16777217 else 0) else 0.5) else 1e40;
compare :: (p: $T) => ifx (ifx p then 18014399583223809 else 0.0) > 0h5a800000 else 1e40;
tiny :: (p: $T) => ifx (ifx p then 1e-50 else 0.0) else 1.0;
as_single :: (p: bool) -> float32 { return ifx (ifx p then 1e-50 else 0.0) else 1.0; }
left :: (p: bool) -> float64 { return (ifx p then 16777217 else 0) + 0.0; }
right :: (p: bool) -> float64 { return 0.0 + (ifx p then 16777217 else 0); }
typed :: (p: bool) -> float64 { return (ifx p then 16777217 else 0) + cast(float32) 0.0; }
probe :: (p: bool) -> s32 {
    visits := 0;
    s: float32; d: float64;
    d, s = ifx p then { defer visits += 1; 18014399583223809; } else 0.5;
    if !p {
        if d != 0.5 || s != 0.5 || visits != 0 return 1;
        if tiny(p) != 1.0 || compare(p) != cast(float64) 1e40 return 2;
        return 0;
    }
    if visits != 1 || s != 0h5a800001 || d != cast(float64) 18014399583223809 return 3;
    if compare(p) != d || mixed(p, p) != cast(float64) 16777217 return 4;
    direct := cast(float64) 0.1;
    if retain(p) != direct || cast(float64) (ifx p then 0.1 else 0.0) != direct return 5;
    if cast(float64) cast(float32) (ifx p then 0.1 else 0.0) == direct return 6;
    #if !1e-50 return 7;
    if !1e-50 || tiny(p) != 0.0 || cast(float32) 1e-50 return 8;
    if as_single(p) != 0.0 || as_single(false) != 1.0 return 11;
    if !(ifx p then { visits += 1; 1e-50; } else 0.0) || visits != 2 return 9;
    if left(p) != cast(float64) 16777217 || right(p) != left(p) || typed(p) != 16777216.0 return 10;
    return 0;
}
#assert #run probe(true) == 0;
#assert #run probe(false) == 0;
main :: () -> s32 { return probe(true) + probe(false); }
"#,
        "wide-choice-retained",
    ));
}

#[test]
fn wide_choice_broadcast_validates_every_destination_and_arm() {
    for (body, diagnostic) in [
        (
            "a, b := ifx flag then 1e40 else 1.0;",
            "does not fit the default storage type float32",
        ),
        (
            "a, b := ifx false then 18446744073709551615 else 1;",
            "does not fit the default storage type s64",
        ),
        (
            "a: u8; b: u16; a, b = ifx true then { tick(); 1; } else 256;",
            "not all ifx arms convert to `u8`",
        ),
        (
            "a: float64; b: float32; a, b = ifx false then 1e40 else 1.0;",
            "not all ifx arms convert to `float32`",
        ),
    ] {
        let source =
            format!("tick :: () {{}} f :: (flag: bool) {{ {body} }} main :: () {{ f(false); }}");
        let out = super::run_jai(&source, "wide-choice-broadcast-rejection");
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{out:?}"
        );
    }
}

#[test]
fn wide_choice_storage_does_not_depend_on_the_selected_arm() {
    super::assert_success(&super::run_jai(
        r#"
pick :: (go: bool) -> bool { return go; }
arrow :: (unused: bool) => ifx (#run pick(false)) then 1e40 else 1.0;
word :: (go: bool) => ifx go then 18446744073709551615 else 1;
signed :: (go: bool) => ifx go then -1 else 18446744073709551615;
probe :: () -> bool {
    code :: #code (#run (ifx (#run pick(false)) then 1e40 else 1.0));
    unsigned :: #code (#run (ifx (#run pick(true)) then 1 else 18446744073709551615));
    #assert code.type == float64 && unsigned.type == u64;
    small := #run (ifx (#run pick(false)) then 1e40 else 1.0);
    large := #run (ifx (#run pick(true)) then 1e40 else 1.0);
    one := #run (ifx true then 1 else 18446744073709551615);
    #assert type_of(small) == float64 && type_of(large) == float64;
    #assert type_of(one) == u64 && type_of(arrow(false)) == float64;
    if one != 1 || small != 1.0 || large != cast(float64) 1e40 || arrow(false) != small return false;
    #assert type_of(word(true)) == u64 && type_of(signed(false)) == s128;
    if word(true) != 18446744073709551615 || word(false) != 1 return false;
    if signed(true) != -1 || signed(false) != 18446744073709551615 return false;
    #assert type_of(ifx true then (ifx false then -1 else 2) else 18446744073709551615) == s128;
    #assert type_of(ifx false then 340282366920938463463374607431768211455 else 1.0) == float64;
    #assert type_of(ifx false then 1e40) == float64;
    #assert type_of(ifx true then cast(u16) 37 else cast(u16) 41) == u16;
    bits := cast,force(u64) (ifx true then 1.0 else 1e40);
    normal := #ifx false then 1e40 else 1.0;
    return bits == 0x3ff0000000000000 && type_of(normal) == float32;
}
#assert #run probe();
main :: () -> s32 { return ifx probe() then 0 else 1; }
"#,
        "wide-choice-storage",
    ));
}

#[test]
fn wide_choice_storage_does_not_widen_unannotated_initializers() {
    for (source, diagnostic) in [
        (
            "main :: () { x := ifx false then 1e40 else 1.0; }",
            "does not fit the default storage type float32",
        ),
        (
            "main :: () { x := ifx true then 1 else 18446744073709551615; }",
            "does not fit the default storage type s64",
        ),
        (
            "f :: (go: bool) { x := ifx go then 1.0 else 1e40; } main :: () { f(false); }",
            "does not fit the default storage type float32",
        ),
        (
            "main :: () { x := #run (ifx false then -1 else 340282366920938463463374607431768211455); }",
            "operands do not share a compatible type",
        ),
    ] {
        let out = super::run_jai(source, "wide-choice-rejection");
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{out:?}"
        );
    }
}

#[test]
fn prefixed_literals_keep_fit_and_effects_at_their_consumer() {
    super::assert_success(&super::run_jai(
        r#"
visits: int;
tick :: () { visits += 1; }
get :: (n: int = ifx true then { tick(); 42; } else 0) -> int { return n; }
take :: (n: float64) -> float64 { return n; }
pick :: (n: float32) -> int { return 32; }
pick :: (n: float64) -> int { return 64; }
pick :: (n: Any) -> int { return 99; }
payload :: (n: Any) -> *Type_Info { return n.type; }
branch :: (flag: bool) -> bool {
    visits = 0;
    byte: u8 = ifx flag then { tick(); 255; } else 0;
    word: u64 = ifx flag then { tick(); 0xffffffffffffffff; } else 0;
    fraction := take(ifx flag then { tick(); 0.1; } else 0.5);
    if !flag return visits == 0 && byte == 0 && word == 0 && fraction == 0.5;
    return visits == 3 && byte == 255 && word == 0xffffffffffffffff && fraction == cast(float64) 0.1;
}
probe :: () -> bool {
    if !branch(false) || !branch(true) return false;
    visits = 0;
    if get(9) != 9 || visits != 0 return false;
    if get() != 42 || get() != 42 || visits != 2 return false;
    a: float32;
    b: float64;
    a, b = ifx true then { tick(); 0.1; } else 0.5;
    if visits != 3 || a != cast(float32) 0.1 || b != cast(float64) 0.1 return false;
    c := cast(float64) (ifx true then { tick(); 0.1; } else 0.5);
    if c != b || visits != 4 return false;
    if pick(ifx true then { tick(); 0.5; } else 0.5) != pick(0.5) return false;
    if pick(ifx true then { tick(); 0.1; } else 0.1) != pick(0.1) return false;
    if pick(ifx true then { tick(); cast(float32) 0.1; } else cast(float32) 0.1) != 32 return false;
    if payload(ifx true then { tick(); 42; } else 42) != payload(42) return false;
    if payload(ifx true then { tick(); cast(u8) 42; } else cast(u8) 42) != type_info(u8) return false;
    #if 42 == {
        case (ifx true then 42 else { tick(); 0; }); return visits == 9;
    }
    return false;
}
#assert #run probe();
main :: () -> s32 { return ifx probe() then 0 else 1; }
"#,
        "prefixed-literals",
    ));
}

#[test]
fn prefixed_literals_use_the_consumer_numeric_representation() {
    super::assert_success(&super::run_jai(
        r#"
visits: int;
tick :: () { visits += 1; }
guarded :: (divide: bool) -> int {
    if !divide return 7;
    return 7 / (ifx true then { tick(); 0; } else 1);
}
#assert #run guarded(false) == 7;
Scale :: #type,distinct float32;
scale_bits :: (v: Scale) -> u32 { return (cast(*u32) *v).*; }
wide_bits :: (v: float64) -> u64 { return (cast(*u64) *v).*; }
probe :: () -> s32 {
    visits = 0;
    mixed := cast(float64) (ifx true then { tick(); 1; } else 0.5);
    if mixed != 1.0 || visits != 1 return 1;
    wide := cast,force(u64) (ifx true then { tick(); 1e100; } else 0.5);
    if wide != wide_bits(1e100) || visits != 2 return 2;
    bits := scale_bits(ifx true then { tick(); 1.00000005960464477539062500001; } else 0.5);
    if bits != 0x3f800001 || visits != 3 return 3;
    positive := (ifx true then { tick(); 18446744073709551615; } else 1) > 0;
    diff := (ifx true then { tick(); 18446744073709551615; } else 1) - 1;
    if !positive || diff != 18446744073709551614 || visits != 5 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "prefixed-literal-representation",
    ));
}

#[test]
fn prefixed_literals_do_not_bypass_range_or_constant_checks() {
    for (body, diagnostic) in [
        (
            "n: u8 = ifx true then 0 else { tick(); 256; };",
            "`256` is outside the range of `u8`",
        ),
        (
            "n: u8 = ifx true then { tick(); -1; } else 0;",
            "`-1` is outside the range of `u8`",
        ),
        (
            "n: u8 = ifx true then { tick(); cast(u16) 1; } else cast(u16) 0;",
            "cannot convert `u16` to `u8`",
        ),
        (
            "#if 42 == { case (ifx true then { tick(); 42; } else 0); return; }",
            "case value is not constant",
        ),
    ] {
        let source = format!("visits: int; tick :: () {{ visits += 1; }} main :: () {{ {body} }}");
        let out = super::run_jai(&source, "prefixed-literal-rejection");
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{out:?}"
        );
    }
}

#[test]
fn scalar_choice_converts_at_its_consumer() {
    super::assert_success(&super::run_jai(
        r#"
F :: enum_flags u8 { A; B; }
pick :: (v: F)   -> u8  { return cast(u8) v; }
pick :: (v: u8)  -> u8  { return 0; }
read :: (v: u32) -> u32 { return v; }
read :: (v: u64) -> u32 { return 0; }
f :: (a: u8) -> u8 { return a; }
f :: (a: u16) -> u8 { return 0; }
only :: (v: u8) -> u8 { return v; }
probe :: (flag: bool, a: u16, b: u32, x: u8, bits: F) -> bool {
    v := ifx flag then a else b;
    if read(ifx flag then a else b) != v || read(ifx !flag then b else a) != v return false;
    if read(ifx flag then b else b) != b || read(ifx flag then a else a) != a return false;
    if read(#ifx true then b else unknown) != b return false;
    if read(ifx flag then b) != (ifx flag then b else 0) return false;
    if read(ifx a else b) != a || read(ifx flag then { a; } else b) != v return false;
    if pick(ifx flag then F.A else bits) != (ifx flag then 1 else 2) return false;
    if pick(ifx flag then F.A else 0) != (ifx flag then 1 else 0) return false;
    if pick(ifx flag then 0 else bits) != (ifx flag then 0 else 2) return false;
    packed: Any = ~(ifx flag then F.A else bits);
    if packed.type != type_info(F) || (cast(*u8) packed.value_pointer).* != (ifx flag then 254 else 253) return false;
    widened: u32 = ~(ifx flag then x else x);
    if widened != 254 return false;
    cb: (v: u8) -> u8 = ifx flag then f else only;
    k := only(ifx flag then cast(u32) 1 else cast(u32) 2);
    expected: u8 = ifx flag then 0 else 4;
    if (x << (ifx flag then xx 256 else b)) != expected return false;
    if (x << (ifx flag then 256 else 2)) != expected return false;
    if (x == (ifx flag then xx 256 else b)) != ((ifx flag then xx 256 else b) == x) return false;
    y := x << (ifx flag then a else b);
    x <<= (ifx flag then a else b);
    return y == x && y == (ifx flag then 2 else 4) && cb(k) == (ifx flag then 1 else 2);
}
check :: () -> bool { return probe(true,1,2,1,.B) && probe(false,1,2,1,.B); }
#assert #run check();
main :: () -> s32 { if !check() return 7; return 0; }
"#,
        "scalar-choice",
    ));
    super::assert_success(&super::run_jai(
        r#"
F :: enum_flags u8 { A; B; }
consume :: (v: u8) -> u8 { return 0; }
consume :: (v: Any) -> u8 {
    if v.type != type_info(F) return 0;
    return (cast(*u8) v.value_pointer).*;
}
probe :: (flag: bool, a: F, b: F) -> bool {
    v := ifx flag then a else b;
    return consume(v) == cast(u8) v && consume(ifx flag then a else b) == consume(v);
}
#assert #run probe(true,.A,.B) && probe(false,.A,.B);
main :: () -> s32 { if !probe(true,.A,.B) || !probe(false,.A,.B) return 7; return 0; }
"#,
        "scalar-choice-backing-any",
    ));
    super::assert_success(&super::run_jai(
        r#"
probe :: (x: u8, huge: u64) -> bool {
    v := x << (#ifx true then huge else unavailable);
    x <<= (#ifx false then unavailable else huge);
    return v == 0 && x == 0;
}
#assert #run probe(192,256);
main :: () -> s32 { if !probe(192,256) return 7; return 0; }
"#,
        "scalar-choice-count",
    ));
    let out = super::run_jai(
        "main :: () { a: u32 = 9; b: u8 = ifx true then 1 else a; }",
        "scalar-choice-narrowing",
    );
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("cannot convert `u32` to `u8`"),
        "{out:?}"
    );
}

#[test]
fn byte_cast_converts_the_selected_value_not_the_arms() {
    super::assert_success(&super::run_jai(
        r#"
#import "Basic";
Ink :: enum { DARK :: 17; LIGHT :: 240; }
Pixel :: struct { index: u8; }
append :: (pixels: *[..]Pixel, bright: bool) {
    array_add(pixels, .{index = xx (ifx bright then Ink.LIGHT else Ink.DARK)});
}
pick :: (bright: bool) -> u8 { return cast(u8) (ifx bright then .LIGHT else Ink.DARK); }
main :: () -> s32 {
    pixels: [..]Pixel;
    defer array_free(pixels);
    append(*pixels, false);
    append(*pixels, true);
    if pixels[0].index != 17 || pixels[1].index != 240 return 1;
    if pick(false) != 17 || pick(true) != 240 return 2;
    flag := pixels.count == 2;
    if cast(u8) (ifx flag then "A" else 0) != 65 return 3;
    return 0;
}
#assert cast(u8) (#ifx true then Ink.DARK else unknown) == 17;
#assert cast(u8) (#ifx true then "A" else unknown) == 65;
"#,
        "byte-cast-ifx",
    ));
}

#[test]
fn byte_cast_uses_ordinary_arithmetic_width_and_preserves_string_overloads() {
    super::assert_success(&super::run_jai(
        r#"
Box :: struct { bias: int; }
operator + :: (b: Box, s: string) -> int { return b.bias + s.count; }
operator + :: (s: string, b: Box) -> int { return 2 * s.count + b.bias; }
Named :: "A";
#assert cast(u8) ("A" + 1) == 66;
#assert cast(u8) (1 + "A") == 66;
#assert cast(u8) (66 - "A") == 1;
#assert cast(u8) ("A" + (~1 / 2)) == 192;
#assert cast(u8) (cast(u8) "A" + (~1 / 2)) == 192;
probe :: (word: u16, fraction: float64, box: Box, text: string) -> s32 {
    // The sum is 257. Only the result of the subtraction narrows to a byte.
    if cast(u8) (("A" + word) - 256) != 1 return 1;
    if cast(u8) ((word + "A") - 256) != 1 return 2;
    if cast(u8) (("A" + fraction) * 4 - 260) != 1 return 3;
    if cast(u8) ((fraction + "A") * 4 - 260) != 1 return 4;
    if cast(u8) (box + "A") != 8 return 5;
    if cast(u8) ("A" + box) != 9 return 6;
    if cast(u8) ("ABC" + box) != 13 || cast(u8) (box + "ABC") != 10 return 7;
    if cast(u8) (Named + box) != 9 || cast(u8) (box + text) != 8 return 8;
    if ("A").count != 1 || ("A")[0] != 65 return 9;
    if cast(u8) ((word + 65) - 256) != 1 return 10;
    if cast(u8) ("A" + xx (word - 191)) != 66 return 11;
    return 0;
}
#assert #run probe(192, 0.25, .{7}, "A") == 0;
main :: () -> s32 { return probe(192, 0.25, .{7}, "A"); }
"#,
        "byte-cast-arithmetic-and-overloads",
    ));

    for expression in [r#"256 + "A""#, r#""A" + 256"#] {
        let root = TestRoot::new("byte-cast-arithmetic-overflow");
        fs::write(
            root.join("main.jai"),
            format!("main :: () {{ x :: cast(u8) ({expression}); }}\n"),
        )
        .unwrap();
        let out = super::jai(&root, &["check", "main.jai"]);
        assert!(
            !out.status.success()
                && String::from_utf8_lossy(&out.stderr)
                    .contains("invalid constant cast: arithmetic overflow"),
            "{expression}: {out:?}"
        );
    }
}

#[test]
fn unsigned_cast_sizes_only_its_immediate_complement() {
    matrix(
        "unsigned-complement-cast",
        r#"
Byte :: #type,distinct u8;
Word :: #type,isa u16;
Opcode :: enum u8 { Data :: 1; }
probe :: (x: u8, test: bool, wide: u128) -> s32 {
    if cast(u8) (~1 + 3) != 1 || cast(u8) (3 + ~1) != 1 return 1;
    if cast(u16) (~1 + 3) != 1 || cast(u8) ~(~1 + 3) != 254 return 2;
    if cast(u8) ~1 != 254 || cast(u16) ~1 != 65534 return 9;
    if cast(u64) (~0) != 0xffff_ffff_ffff_ffff return 10;
    if cast(u16) ~cast(u8) 1 != 254 return 11;
    if cast,no_check(u64) ~0 != 0xffff_ffff_ffff_ffff return 15;
    if cast,trunc(u64) ~0 != 0xffff_ffff_ffff_ffff return 16;
    if cast,trunc(u8) ~cast(u16) 256 != 255 return 17;
    if cast,trunc(u8) ~256 != 255 || cast,no_check(s8) 255 != -1 return 18;
    byte: Byte = xx,trunc 257;
    word := cast,no_check(Word) (-1);
    opcode := cast,trunc(Opcode) (0x1_0000_0000_0000_0001 + 256);
    #assert type_of(word) == Word && type_of(opcode) == Opcode;
    if cast(u8) byte != 1 || cast(u16) word != 65535 || opcode != Opcode.Data return 19;
    if cast,trunc(u8) ~wide != 254 return 20;
    MAXIMUM :: 0xffff_ffff_ffff_ffff_ffff_ffff_ffff_ffff;
    #assert cast,trunc(u128) ~0xffff_ffff_ffff_ffff_ffff_ffff_ffff_ffff == 0;
    #assert cast,no_check(s8) ~(MAXIMUM - 1) == 1;
    #assert cast,trunc(Byte) ~MAXIMUM == cast(Byte) 0;
    #assert cast,trunc(Opcode) ~(MAXIMUM - 1) == Opcode.Data;
    #assert cast,trunc(u8) ~"A" == 190;
    if test && cast,trunc(u8) 0xffff_ffff_ffff_ffff_ffff_ffff_ffff_ff01 != 1 return 21;
    typed: Byte = xx,trunc cast(u16) 257;
    if typed != byte return 22;
    via_xx: u16 = xx ~1;
    if via_xx != 65534 return 12;
    a: u8 = ~1;
    b: u16 = ~1;
    if a != 254 || b != 65534 || ~x != 254 return 3;
    if cast(u8) "A" != 65 || cast(u8) ~"A" != 190 return 4;
    if cast(u8) ("A" + 1) != 66 return 5;
    if cast(u8) (ifx test then "A" else 0) != (ifx test then 65 else 0) return 13;
    label: u8 = ifx test then a else 65;
    if label == {
        case "A"; return ifx test then 6 else 0;
        case ~1;  return ifx test then 0 else 7;
        case;    return 14;
    }
    return 8;
}
both :: () -> s32 {
    wide: u128 = 0x1_0000_0000_0000_0101;
    a := probe(1, true, wide);
    if a != 0 return a;
    return probe(1, false, wide);
}
RESULT :: #run both();
#assert RESULT == 0;
main :: () -> s32 { return both(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 0),
    );
    for binding in [
        "value := cast(u8) ~256;",
        "value := cast(u8) 256;",
        "value: u8 = xx 256;",
    ] {
        let source = format!("main :: () {{ {binding} }}");
        let out = super::run_jai(&source, "checked-cast-operand-must-fit");
        assert_eq!(out.status.code(), Some(1), "{binding}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("`256` is outside the range of `u8`"),
            "{binding}: {out:?}"
        );
    }
}

#[test]
fn enum_construction_requires_explicit_conversion_of_typed_values() {
    for (binding, diagnostic) in [
        ("x:u32 = 3; y:Kind = x;", "cannot convert `u32` to `Kind`"),
        ("y:Kind = Other.Three;", "cannot convert `Other` to `Kind`"),
        ("r:Record; y := cast(Kind) r;", "invalid cast"),
        (
            "y:u8 = ifx true then Kind.Three else Kind.Three;",
            "cannot convert `Kind` to `u8`",
        ),
        (
            "y := cast(u8) (ifx true then Kind.Three else Other.Three);",
            "operands do not share a compatible type",
        ),
    ] {
        let source = format!(
            "Kind :: enum s32 {{ Three :: 3; }} Other :: enum s32 {{ Three :: 3; }}
             Record :: struct {{ n:s32; }} main :: () {{ {binding} }}"
        );
        let out = super::run_jai(&source, "enum-implicit");
        assert_eq!(out.status.code(), Some(1), "{binding}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{binding}: {out:?}"
        );
    }
}

#[test]
fn erased_jai_callback_keeps_the_original_target_and_data() {
    matrix(
        "erased-jai-callback",
        r#"
Subscriber :: struct { total: s32; }
Slot :: struct { data: *void; callback: (*void, s32); }
add :: (s: *Subscriber, n: s32) { s.total += n; }
subscribe :: (slot: *Slot, data: *$T, callback: (*T, s32)) {
    slot.data = data;
    slot.callback = cast((*void, s32) -> ()) callback;
}
probe :: () -> s32 {
    s: Subscriber;
    slot: Slot;
    subscribe(*slot, *s, add);
    slot.callback(slot.data, 40);
    slot.callback = xx add;
    slot.callback(slot.data, 2);
    return s.total;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn expanded_procedure_identity_uses_the_specialized_caller() {
    matrix(
        "expanded-identity",
        r#"
one :: (a: $T) -> s32 { return forward(a); }
two :: (a: $T, b: T) -> s32 { return classify(a); }
forward :: (a: $T) -> s32 #expand { return classify(a); }
classify :: (a: $T) -> s32 #expand {
    first :: #procedure_of_call(one(a));
    second :: #procedure_of_call(two(a, a));
    if #this == xx first && type_of(#this) == type_of(first) return 1;
    if xx second == #this && type_of(#this) == type_of(second) return 2;
    return 0;
}
probe :: () -> s32 {
    n: s32;
    p := #procedure_of_call(one(n));
    q := #procedure_of_call(two(n,n));
    if p == cast(type_of(p)) q return -1;
    return one(n) + 10 * two(n,n);
}
#assert #run probe() == 21;
main :: () -> s32 { return probe(); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 21),
    );
}

#[test]
fn erased_jai_callback_requires_an_explicit_abi_preserving_cast() {
    for (binding, diagnostic) in [
        ("p: (*void) = f;", "cannot convert"),
        ("p := cast((*s8) -> ()) f;", "invalid cast"),
        ("p := cast((u64) -> ()) f;", "invalid cast"),
        ("p := cast((*void, s32) -> ()) f;", "invalid cast"),
        ("p := cast((*void) -> s32) f;", "invalid cast"),
        ("p := cast((*void) #no_context) f;", "invalid cast"),
        ("p := cast((*void) #c_call) f;", "invalid cast"),
        ("p := cast((*void, ..Any) -> ()) f;", "invalid cast"),
        (
            "p: (s32); q := p == f;",
            "operands do not share a compatible type",
        ),
        ("p: (s32) = xx f;", "invalid cast"),
        ("p: (s32); q := p < xx f;", "invalid cast"),
        (
            "p: (s32); q := ifx xx f != p else p;",
            "requires an explicit ifx arm",
        ),
    ] {
        let source = format!("main :: () {{ f: (*u8); {binding} }}");
        let out = super::run_jai(&source, "invalid-jai-callback");
        assert_eq!(out.status.code(), Some(1), "{binding}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{binding}: {out:?}"
        );
    }
}

#[test]
fn retyped_foreign_calls_use_the_native_destination_prototype() {
    let root = TestRoot::new("retyped-foreign");
    // Don't require the Windows CRT to export functions provided inline by its headers.
    let declarations = if cfg!(windows) {
        fs::write(
            root.join("peer.c"),
            r"
#include <stdarg.h>
int magnitude(int n) { return n < 0 ? -n : n; }
int uppercase(int n) { return n == 'a' ? 'A' : n; }
int digits(unsigned char *buf, unsigned long long size, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    double n = va_arg(ap, double);
    va_end(ap);
    if (size != 8 || fmt[0] != '%' || n != 42.0) return -1;
    buf[0] = '0' + (int)n / 10;
    buf[1] = '0' + (int)n % 10;
    return 2;
}
",
        )
        .unwrap();
        super::build_abi_peer(&root, "peer.c", &[]);
        r#"
peer :: #library "libpeer.a";
abs :: () #foreign peer "magnitude";
toupper :: (n: s32, args: ..Any) -> s32 #foreign peer "uppercase";
snprintf :: () #foreign peer "digits";
"#
    } else {
        r#"
abs :: () #foreign;
toupper :: (n: s32, args: ..Any) -> s32 #foreign;
snprintf :: () #foreign;
"#
    };
    let source = [
        declarations,
        r#"
Unary :: #type (n: s32) -> s32 #c_call;
Format :: #type (buf: *u8, size: u64, fmt: *u8, args: ..Any) -> s32 #c_call;
identity :: (f: Unary) -> Unary { return f; }
main :: () -> s32 {
    if (cast(Unary) abs)(-42) != 42 return 1;
    if identity(cast(Unary) abs)(-7) != 7 return 2;
    upper: Unary = xx toupper;
    if upper(97) != 65 return 3;
    buf: [8]u8;
    format: Format = xx snprintf;
    x: float32 = 42;
    if format(*buf[0], 8, "%.0f", x) != 2 return 4;
    if buf[0] != 52 || buf[1] != 50 return 5;
    return 0;
}
"#,
    ]
    .concat();
    for release in [false, true] {
        let compiled = build(&root, HOST, release, &source);
        assert!(compiled.status.success(), "release={release}: {compiled:?}");
        result(
            false,
            &Command::new(root.join(program(HOST))).output().unwrap(),
            0,
        );
    }
}

#[test]
fn retyped_foreign_calls_require_explicit_c_prototypes() {
    for (binding, diagnostic) in [
        ("p: Unary = abs;", "cannot convert"),
        ("p := cast((s32) -> s32) abs;", "invalid cast"),
        ("p := cast((s32) -> s32 #no_context) abs;", "invalid cast"),
        ("f: () #no_context; p: Unary = xx f;", "invalid cast"),
    ] {
        let source = format!(
            "abs :: () #foreign; Unary :: #type (s32) -> s32 #c_call; main :: () {{ {binding} }}"
        );
        let out = super::run_jai(&source, "invalid-retyped-foreign");
        assert_eq!(out.status.code(), Some(1), "{binding}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{binding}: {out:?}"
        );
    }
}

#[test]
fn explicit_c_callback_cast_restores_the_original_callable_not_ordinary_data() {
    matrix(
        "erased-c-callback",
        r#"
Operation :: #type (n: s32) -> s32 #c_call;
plus :: (n:s32) -> s32 #c_call { return n+1; }
probe :: (fn: Operation) -> s32 {
    raw := cast(*void) fn;
    p := cast(Operation) cast(*u8) raw;
    return p(41);
}
#assert #run probe(plus) == 42;
main :: () -> s32 { return probe(plus); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
    for (binding, diagnostic) in [
        ("p: Operation = raw;", "cannot convert `*void`"),
        (
            "p := cast(Operation) raw;",
            "a data or Code reference cannot be used as a procedure",
        ),
    ] {
        let source = format!(
            r#"
Operation :: #type () #c_call;
#run {{ n:s32; raw := cast(*void) *n; {binding} p(); }}
main :: () {{}}
"#
        );
        let out = super::run_jai(&source, "invalid-c-callback");
        assert!(!out.status.success());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{out:?}"
        );
    }
}

#[test]
fn erased_c_call_requires_a_native_entry_not_a_vm_code_cell() {
    for (abi, callable) in [("c_call", true), ("no_context", false)] {
        let source = format!(
            r#"
f :: (n:s32) -> s32 #{abi} {{ return n+1; }}
probe :: () -> s32 {{
    bits := cast(u64) cast(*void) f + 16 - 16;
    p := cast((s32) -> s32 #c_call) cast(*void) bits;
    return p(41);
}}
#assert #run probe() == 42;
main :: () {{}}
"#
        );
        let out = super::run_jai(&source, "erased-c-call");
        if callable {
            super::assert_success(&out);
        } else {
            assert_eq!(out.status.code(), Some(1), "{out:?}");
            assert!(
                String::from_utf8_lossy(&out.stderr)
                    .contains("does not name a Jai procedure at compile time"),
                "{out:?}"
            );
        }
    }
}

#[test]
fn procedure_carriers_preserve_the_selected_contextless_body() {
    matrix(
        "procedure-carriers",
        r#"
Callback :: #type (s32) -> s32 #no_context;
add :: (n: s32) -> s32 #no_context { return n + 4; }
sub :: (n: s32) -> s32 #no_context { return n - 2; }
Slot :: struct { data: *void; bits: u64; }
restore :: (f: Callback) -> Callback {
    slot: Slot;
    slot.data = cast(*void) f;
    return cast(Callback) slot.data;
}
invoke :: (f: Callback, n: s32) -> s32 { return f(n); }
read :: (p: *s32) -> s32 #no_context { return p.*; }
selected :: #run restore(add);
probe :: (f: Callback) -> s32 {
    slot: Slot;
    if cast(Callback) slot.bits != null return 1;
    slot.bits = cast(u64) cast(*void) f;
    n := invoke(xx slot.bits, selected(40));
    erased: (*void) -> s32 #no_context = xx read;
    return erased(*n);
}
#assert #run probe(sub) == 42;
main :: () -> s32 { return probe(sub); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn procedure_carriers_require_explicit_casts_and_certified_vm_targets() {
    for (binding, diagnostic) in [
        ("p: Callback = raw;", "cannot convert `*void`"),
        ("p: Callback = bits;", "cannot convert `u64`"),
        ("p := cast(Callback) cast(u32) 1;", "invalid cast"),
        ("p := cast(Callback) *n;", "invalid cast"),
        ("p := cast(() -> ()) raw;", "invalid cast"),
        (
            "p := cast(Callback) raw; p();",
            "requires a certified procedure reference",
        ),
        (
            "p := cast(Callback) bits; p();",
            "requires a certified procedure reference",
        ),
        // The bits name a real VM code cell, but arithmetic dropped the reference.
        (
            "bits = cast(u64) cast(*void) valid; bits += 0; p: Callback = xx bits; p();",
            "requires a certified procedure reference",
        ),
        (
            "p := cast(Callback) cast(*void) wrong; p();",
            "signature differs from its checked body",
        ),
    ] {
        let source = format!(
            r#"
Callback :: #type () #no_context;
valid :: () #no_context {{}}
wrong :: () -> s32 #no_context {{ return 1; }}
#run {{ n: s32; raw := cast(*void) *n; bits: u64 = 123; {binding} }}
main :: () {{}}
"#
        );
        let out = super::run_jai(&source, "invalid-procedure-carrier");
        assert_eq!(out.status.code(), Some(1), "{binding}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{binding}: {out:?}"
        );
    }
}

#[test]
fn distinct_float_casts_use_the_underlying_width_in_run_and_native_code() {
    super::assert_success(&super::run_jai(
        r#"
Distance :: #type,distinct float64;
Scale :: #type,distinct float32;
Count :: #type,distinct s32;
probe :: (x: Distance, n: s32) -> s32 {
    checked := cast(Count) x;
    if cast(s32) checked != -16777217 return 1;
    if cast,no_check(s32) x != -16777217 return 2;
    scale := cast(Scale) n;
    if cast(s32) scale != -13 return 3;
    return 0;
}
#assert #run probe(cast(Distance) -16777217.75, -13) == 0;
main :: () -> s32 { return probe(cast(Distance) -16777217.75, -13); }
"#,
        "distinct-float-casts",
    ));
}

#[test]
fn bool_to_float_is_explicit_in_constants_run_and_native_code() {
    super::assert_success(&super::run_jai(
        r#"
#assert cast(float32) false == 0.0;
#assert cast(float32) true == 1.0;
#assert cast(float64) false == 0.0;
#assert cast(float64) true == 1.0;
probe :: (west: bool, east: bool) -> s32 {
    if west.(float) != 0.0 || east.(float) != 1.0 return 1;
    wide: float64 = xx west;
    if wide != 0.0 || cast(float64) east != 1.0 return 2;
    return 0;
}
#assert #run probe(false, true) == 0;
main :: () -> s32 { return probe(false, true); }
"#,
        "bool-to-float",
    ));
    let out = super::run_jai(
        "main :: () { weight: float = true; }",
        "implicit-bool-to-float",
    );
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr).contains("cannot convert `bool` to `float32`"),
        "{out:?}"
    );
}

#[test]
fn contextual_cast_checks_the_bitwise_result_in_run_and_native_code() {
    super::assert_success(&super::run_jai(
        r#"
Flags :: enum_flags u32 { A; B; }
probe :: (packed: u64, mask: u32, flags: Flags) -> s32 {
    low: u32 = xx packed & 0xffff_ffff;
    high: u32 = xx packed >> 32;
    if low != 0x5678_9abc || high != 0x1234 return 1;
    part: u16 = xx (packed >> 16) & xx mask >> 8;
    if part != 0x5678 return 2;
    flag: bool = xx flags & .B;
    if flag return 3;
    combined: u32 = xx flags | .B;
    if combined != 3 return 4;
    if xx packed >> 32 != high return 5;
    if (cast(u64) low << 32) != 0x5678_9abc_0000_0000 return 6;
    ratio: float = xx packed & 15 / 8;
    if ratio != 1.5 return 7;
    return 0;
}
verify :: () -> s32 { return probe(0x1234_5678_9abc, 0xffff00, .A); }
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        "contextual-cast-bitwise",
    ));
    let out = super::run_jai(
        "extract :: (raw: u32) -> u8 { return xx raw & 0x1ff; }
         main :: () { result := extract(0x323); }",
        "contextual-cast-overflow",
    );
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr).contains("cast bounds check failed: value 291"),
        "{out:?}"
    );
}

#[test]
fn inferred_mutable_initializer_keeps_a_concrete_cast_operand() {
    super::assert_success(&super::run_jai(
        r#"
number :: () -> s16 { return 73; }
global := xx #run number();
Settings :: struct { port := xx cast(u16) 50000; }
read :: (calls: *s64, n: u64) -> s64 { calls.* += 1; return xx n; }
probe :: (n: s64) -> s32 {
    calls: s64;
    rc: = xx read(*calls, xx n);
    if type_of(rc) != s64 || rc != n || calls != 1 return 1;
    if type_of(global) != s16 || global != 73 return 2;
    settings: Settings;
    port := xx settings.port;
    if type_of(port) != u16 || port != 50000 return 3;
    return 0;
}
#assert #run probe(4294967303) == 0;
main :: () -> s32 { return probe(4294967303); }
"#,
        "inferred-initializer-cast",
    ));
    for binding in [
        "v := xx 1;",
        "v := xx null;",
        "v := xx true;",
        "v := xx (1 + 2);",
        "v := xx pair();",
        "v :: xx cast(s16) 1;",
        "v := type_of(xx x);",
        "v := xx xx x;",
    ] {
        let source = format!(
            "pair :: () -> s16, bool {{ return 1, true; }} main :: () {{ x: s16; {binding} }}"
        );
        let out = super::run_jai(&source, "missing-cast-target");
        assert!(
            !out.status.success()
                && String::from_utf8_lossy(&out.stderr).contains("xx requires an expected type"),
            "{binding}: {out:?}"
        );
    }
}

#[test]
fn comparison_supplies_the_other_operands_checked_cast_target() {
    super::assert_success(&super::run_jai(
        r#"
Wide :: struct { high: s64; low: u64; }
operator <= :: (a: Wide, b: s64) -> bool { return !a.high && xx a.low <= b; }
verify :: () -> s32 {
    a := Wide.{0, 7};
    if !(a <= 7) || a <= -1 return 1;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        "comparison-cast",
    ));
    for (condition, diagnostic) in [
        ("xx a <= xx b", "xx requires an expected type"),
        ("a <= b", "operands do not share a compatible type"),
        (
            "xx cast(s16) 256 <= byte",
            "invalid constant cast: arithmetic overflow",
        ),
        ("2 <= xx a", "xx requires an expected type"),
    ] {
        let source = format!("main :: () {{ a: u64; b: s64; byte: u8; result := {condition}; }}");
        let out = super::run_jai(&source, "invalid-comparison-cast");
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{source}: {out:?}"
        );
    }
}

#[test]
fn checked_cast_reports_while_release_and_opt_outs_truncate() {
    matrix(
        "codegen-cast-opt-outs",
        r#"
convert :: (x:s32)->s32 { if cast,trunc(u8)x != 44 return 1; return cast(s32)cast,no_check(u8)x; }
main :: ()->s32 { return convert(300); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 44),
    );
    matrix(
        "codegen-cast",
        r#"
convert :: (x:s32)->s32 {
    return cast(s32)cast(u8)x;
}
main :: ()->s32 { return convert(300); }
"#,
        false,
        |wasm, release, out| {
            if release {
                result(wasm, &out, 44);
            } else if wasm {
                assert!(
                    !out.status.success()
                        && String::from_utf8_lossy(&out.stderr).contains("unreachable"),
                    "{out:?}"
                );
            } else {
                assert!(
                    !out.status.success()
                        && String::from_utf8_lossy(&out.stderr)
                            .contains("cast bounds check failed: value 300"),
                    "{out:?}"
                );
            }
        },
    );
}

#[test]
fn enum_to_primitive_cast_checks_the_backing_value() {
    let source = r#"
Wire :: enum u16 { LARGE :: 300; }
narrow :: (n: Wire) -> u8 { return cast(u8) n; }
"#;
    let native = super::run_jai(
        &format!("{source}main :: () -> s32 {{ return cast(s32) narrow(.LARGE); }}"),
        "native-checked-enum-cast",
    );
    assert!(
        !native.status.success()
            && String::from_utf8_lossy(&native.stderr)
                .contains("cast bounds check failed: value 300"),
        "{native:?}"
    );
    let run = super::run_jai(
        &format!(
            "{source}RESULT :: #run narrow(.LARGE);\n\
             main :: () -> s32 {{ return cast(s32) RESULT; }}"
        ),
        "run-checked-enum-cast",
    );
    assert!(
        !run.status.success()
            && String::from_utf8_lossy(&run.stderr).contains("cast of 300 does not fit u8"),
        "{run:?}"
    );
}

#[test]
fn force_casts_fold_exact_scalar_bits() {
    super::assert_success(&super::run_jai(
        r#"
Events :: enum_flags u32 { EDGE :: 0x80000000; }
MASK :: cast,force(s32) cast(u32) Events.EDGE;
#if MASK != -2147483648 { #assert false; }
#assert cast,force(s32) Events.EDGE == MASK;
#assert cast,no_check(s32) cast(u32) Events.EDGE == MASK;
#assert cast,force(Events) MASK == Events.EDGE;
#assert cast,force(u128) cast(s128) -1 == ~cast(u128) 0;
#assert cast,force(s128) 0xffffffff_ffffffff_ffffffff_ffffffff == -1;
#assert cast,force(u8) cast,force(bool) cast(u8) 2 == 1;
#assert cast,force(u32) cast(float32) -0.0 == 0x80000000;
NAN_BITS :: cast(u32) 0x7f800123;
#assert cast,force(u32) cast,force(float32) NAN_BITS == NAN_BITS;
#assert cast,force(float64) cast(u64) 0x3ff0000000000000 == 1.0;
#assert cast,force(u64) cast(float32) 1.0 == 1;
main :: () {}
"#,
        "force-scalar-constants",
    ));
}

#[test]
fn signed_radix_words_take_the_width_of_typed_constants_and_explicit_casts() {
    super::assert_success(&super::run_jai(
        r#"
HIGH :: 0x8000_0000_0000_0000;
LOW : s64 : HIGH;
NEXT :: cast(s64) (HIGH | 1);
Bits :: struct { MASK : s32 : 0xffff_ffff; }
read :: (v: $T) -> s32 {
    if T != s64 || v != -1152921504606846975 return 1;
    return 0;
}
probe :: () -> s32 {
    if LOW != -9223372036854775808 || NEXT != LOW + 1 return 2;
    if cast(s64) HIGH != LOW || cast(u64) HIGH != 9223372036854775808 return 3;
    if cast(s8) 0x81 != -127 || Bits.MASK != -1 return 4;
    MINIMUM : s16 : 0x8000;
    NARROW:s8, WIDE:s16 : 0xff;
    if MINIMUM != -32768 || NARROW != -1 || WIDE != 255 return 5;
    return read(cast(s64) 0xf000_0000_0000_0001);
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "signed-radix-words",
    ));
}

#[test]
fn equal_size_checked_cast_still_checks_range() {
    let out = super::run_jai(
        "MASK :: cast(s32) cast(u32) 0x80000000; #assert MASK < 0; main :: () {}",
        "checked-signed-constant",
    );
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr)
                .contains("invalid constant cast: arithmetic overflow"),
        "{out:?}"
    );
}

#[test]
fn force_casts_do_not_invent_address_or_object_bits() {
    for declaration in [
        "callback :: () #c_call {} BITS :: cast,force(u64) callback;",
        "slot: s64; BITS :: cast,force(u64) *slot;",
        "Pair :: struct { a, b: u32; } BITS :: cast,force(u64) Pair.{1, 2};",
    ] {
        let out = super::run_jai(
            &format!("{declaration} main :: () {{ x := BITS; }}"),
            "force-nonscalar-constant",
        );
        assert!(
            !out.status.success()
                && String::from_utf8_lossy(&out.stderr)
                    .contains("expression is not a compile-time constant"),
            "{declaration}: {out:?}"
        );
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn force_cast_constants_match_linked_c_scalars() {
    let root = TestRoot::new("force-scalar-c");
    fs::write(
        root.join("peer.c"),
        r#"
#include <signal.h>
#include <stdint.h>
#include <string.h>

int32_t check_handler(void (*value)(int)) { return value == SIG_ERR; }
int32_t check_mask(int32_t value) { return value == INT32_MIN; }
int32_t check_float(float value) {
    uint32_t bits;
    _Static_assert(sizeof bits == sizeof value, "binary32 ABI");
    memcpy(&bits, &value, sizeof bits);
    return bits == UINT32_C(0x80000000);
}
"#,
    )
    .unwrap();
    super::build_abi_peer(&root, "peer.c", &[]);
    let source = r#"
peer :: #library "libpeer.a";
Handler :: #type (signal: s32) #c_call #no_context;
check_handler :: (value: Handler) -> s32 #foreign peer;
check_mask :: (value: s32) -> s32 #foreign peer;
check_float :: (value: float32) -> s32 #foreign peer;

ERR :: cast,force(Handler) cast(s64) -1;
BITS :: cast,force(u64) ERR;
#if BITS != 0xffffffffffffffff { #assert false; }
#assert cast,force(s64) cast,force(*void) ERR == -1;
#assert cast,force(u64) cast(*void) null == 0;
Events :: enum_flags u32 { EDGE :: 0x80000000; }
MASK :: cast,force(s32) Events.EDGE;
NEGATIVE_ZERO :: cast,force(float32) cast(u32) 0x80000000;
#assert cast,force(u32) NEGATIVE_ZERO == 0x80000000;

main :: () -> s32 {
    if check_handler(ERR) != 1 return 1;
    if check_mask(MASK) != 1 return 2;
    if check_float(NEGATIVE_ZERO) != 1 return 3;
    return 0;
}
"#;
    for release in [false, true] {
        super::assert_success(&build(&root, HOST, release, source));
        let out = Command::new(root.join(program(HOST))).output().unwrap();
        result(false, &out, 0);
    }
}

#[test]
fn enum_to_primitive_constant_cast_opt_outs_truncate() {
    for modifier in ["no_check", "trunc"] {
        super::assert_success(&super::run_jai(
            &format!(
                "Wire :: enum u16 {{ LARGE :: 300; }}\n\
                 RESULT :: cast,{modifier}(u8) Wire.LARGE;\n\
                 #assert RESULT == 44;\n\
                 main :: () {{}}"
            ),
            "enum-constant-cast-opt-out",
        ));
    }
}

#[test]
fn native_wide_checks_do_not_report_truncated_operands_as_values() {
    let out = super::run_jai(
        r#"
main :: () {
    a: s128 = 1; a <<= 127;
    b: s128 = -1;
    c := a / b;
    sum := a + a;
    x: u128 = 1; x <<= 64;
    byte := cast(u8) x;
}
"#,
        "wide-operands",
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{out:?}");
    for message in [
        "arithmetic overflow: -170141183460469231731687303715884105728 / -1 (s128); continuing with wrapped result",
        "arithmetic overflow: low 64 bits of operands: 0 + 0 (s128); continuing with wrapped result",
        "cast bounds check failed: value 18446744073709551616 does not fit in `u8`",
    ] {
        assert!(stderr.contains(message), "{out:?}");
    }

    let out = super::run_jai(
        "main :: () { x: s128 = -257; byte := cast(u8) x; }",
        "wide-representable-source",
    );
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr)
                .contains("cast bounds check failed: value -257 does not fit in `u8`"),
        "{out:?}"
    );
}

#[test]
fn native_nonfinite_guard_keeps_the_unchecked_cast_site_without_dwarf() {
    // Inspect the emitted hook rather than executing an unrepresentable cast.
    let root = TestRoot::new("native-cast-site");
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "cast.ll";
    o.output_type = .LLVM_IR;
    o.cast_bounds_check = .NONFATAL;
    set_build_options(o, w);
    add_build_file("cast.jai", w);
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("cast.jai"),
        r#"Count :: #type,distinct s32;
#program_export "convert" convert :: (x: float64) -> Count #c_call #no_debug {
    return
        cast,no_check(Count) x;
}
"#,
    )
    .unwrap();
    super::assert_success(&super::jai(&root, &["meta", "build.jai"]));
    let ir = fs::read_to_string(root.join("cast.ll")).unwrap();
    let file = ir
        .lines()
        .find(|line| line.starts_with('@') && line.contains(r#"cast.jai\00"#))
        .expect("runtime check filename")
        .split_whitespace()
        .next()
        .unwrap();
    let line = jai_runtime_abi::CHECK_SITE_NO_CONTEXT | 4;
    let site = format!("i8 zeroext 1, i64 {line}, ptr {file})");
    assert!(
        ir.lines().any(|line| {
            line.contains("call void @__cast_bounds_check_fail_detailed(") && line.contains(&site)
        }),
        "missing cast guard at {site}"
    );
}

#[test]
fn integer_and_float_intrinsics_execute_in_vm_and_machine_code() {
    matrix(
        "codegen-intrinsics",
        r#"
pc :: (v:u64)->u64 #intrinsic "llvm.ctpop.i64";
lz :: (v:u32, poison:bool)->u32 #intrinsic "llvm.ctlz";
tz :: (v:u16, poison:bool)->u16 #intrinsic "llvm.cttz.i16";
bs :: (v:u32)->u32 #intrinsic "llvm.bswap.i32";
ls :: (a:u8,b:u8,n:u8)->u8 #intrinsic "llvm.fshl";
rs :: (a:u8,b:u8,n:u8)->u8 #intrinsic "llvm.fshr.i8";
sq :: (v:float64)->float64 #intrinsic "llvm.sqrt.f64";
sq :: (v:float32)->float32 #intrinsic "llvm.sqrt";
probe :: (x:u32,z:bool)->s32 {
    if pc(cast(u64)x) != 3 || lz(x,z) != 23 || tz(cast(u16)x,z) != 2 return 1;
    if lz(0,false) != 32 || tz(0,false) != 16 return 2;
    if bs(x) != 0x14010000 return 3;
    if ls(0xab,0xcd,12) != 0xbc || rs(0xab,0xcd,12) != 0xbc return 4;
    if ls(0xab,0xcd,8) != 0xab || rs(0xab,0xcd,8) != 0xcd return 5;
    if sq(cast(float64)(x + 48)) != 18 return 6;
    if sq(cast(float32)2.25) != 1.5 return 7;
    return 42;
}
compile_time :: #run probe(0x114,true);
main :: ()->s32 { if compile_time != 42 return compile_time; return probe(0x114,true); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn stock_breakpoint_reaches_target_and_vm_debugger() {
    matrix(
        "codegen-debug",
        r#"D :: #import "Debug"; main :: () { D.breakpoint(); }"#,
        true,
        |wasm, _, out| {
            if wasm {
                assert!(
                    !out.status.success()
                        && String::from_utf8_lossy(&out.stderr).contains("wasm_debug_break"),
                    "{out:?}"
                );
            } else {
                #[cfg(unix)]
                assert_eq!(out.status.signal(), Some(5), "{out:?}");
                #[cfg(windows)]
                assert_eq!(
                    out.status.code().map(|code| code as u32),
                    Some(0x8000_0003),
                    "{out:?}"
                );
            }
        },
    );
    let root = TestRoot::new("codegen-ctfe-break");
    for target in ["linux-x64", "wasm64"] {
        for source in [
            r#"trap :: () #intrinsic "llvm.debugtrap"; #run trap(); main :: () {}"#,
            r#"R :: #import "Runtime_Support"; #run R.debug_break(); main :: () {}"#,
        ] {
            let out = build(&root, target, false, source);
            assert!(
                !out.status.success()
                    && String::from_utf8_lossy(&out.stderr).contains("no debugger is attached"),
                "{out:?}"
            );
        }
    }
}

#[test]
fn expanded_no_abc_applies_to_the_nested_body_in_vm_and_native() {
    let output = super::run_jai(
        r#"
read :: (v: []u8, i: int) -> u8 #expand #no_abc { return v[i]; }
forward :: (v: []u8, i: int) -> u8 #expand { return read(v, i); }
probe :: () -> s32 {
    bytes: [2]u8 = .[41, 42];
    view: []u8 = bytes;
    view.count = 1;
    if forward(view, 1) != 42 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "expanded-no-abc",
    );
    super::assert_success(&output);
}

#[test]
fn expanded_no_aoc_is_local_to_the_declaration_in_vm_and_native() {
    let output = super::run_jai(
        r#"
register :: (v: *u16) #expand #no_aoc { `defer v.* -= 5; }
reduce :: (v: u16) -> u16 #expand #no_aoc { n := v; n -= 1; return n; }
forward :: (v: u16) -> u16 #expand {
    n := reduce(v);
    n += 2;
    return n;
}
probe :: () -> s32 {
    v: u16;
    #no_aoc { if forward(v) != 1 return 1; }
    if reduce(v - 3) != 65532 return 2;
    { register(*v); }
    if v != 65531 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "expanded-no-aoc",
    );
    // Neither the caller nor reduce suppresses forward's addition. The actual
    // argument to the second reduce still belongs to the caller.
    super::assert_overflow_reports(&output, "u16", &[("65535 + 2", 1), ("0 - 3", 65533)]);
}

#[test]
fn lexical_no_aoc_for_iterator_hooks_and_loop_bodies() {
    let output = super::run_jai(
        r#"
#import "Basic";
Series :: struct { last: int; }
for_expansion :: (s: *Series, body: Code, flags: For_Flags) #expand {
    n: u16;
    for i: 1..s.last {
        `it := i;
        #insert (continue = { n -= 1; continue; }) body;
    }
}
Quiet :: struct { last: int; }
for_expansion :: (s: *Quiet, body: Code, flags: For_Flags) #expand #no_aoc {
    for i: 1..s.last {
        `it := i;
        #insert body;
    }
}
probe :: () -> s32 {
    for Series.{1} { #no_aoc { continue; } }
    v: u16;
    #no_aoc { for Series.{1} { v -= 2; } }
    if v != 65534 return 1;
    v = 0;
    for Quiet.{1} { v -= 3; }
    if v != 65533 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "lexical-no-aoc-loops",
    );
    super::assert_overflow_reports(&output, "u16", &[("0 - 1", 65535), ("0 - 3", 65533)]);
}

#[test]
fn lexical_no_aoc_for_anonymous_procedures_and_defaults() {
    let output = super::run_jai(
        r#"
leave :: () #expand { `return; }
quiet :: () #expand #no_aoc { `return; }
select :: (x: u16) -> (v: u16 = x - 1) #expand #no_aoc { leave(); }
normal :: (x: u16) -> (v: u16 = x - 2) #expand { quiet(); }
argument :: (x: u16, v: u16 = x - 3) -> u16 #no_aoc { return v; }
probe :: () -> s32 {
    v: u16;
    anon := (x: u16) -> u16 #no_aoc { return x - 4; };
    if anon(v) != 65532 return 4;
    if select(v) != 65535 return 1;
    if normal(v) != 65534 return 2;
    if argument(v) != 65533 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "lexical-no-aoc-defaults",
    );
    super::assert_overflow_reports(&output, "u16", &[("0 - 2", 65534)]);
}

#[test]
fn scoped_no_aoc_preserves_outer_checks_in_vm_and_native() {
    let output = super::run_jai(
        r#"
reduce :: (start: u16) -> u16 #expand {
    value := start;
    #no_aoc { value -= 2; }
    return value;
}
probe :: () -> s32 {
    if reduce(0) != 65534 return 1;
    v: u16;
    defer v -= 4;
    #no_aoc {
        #no_aoc { v -= 1; }
        v = v + 1;
    }
    if v != 0 return 2;
    { v -= 3; }
    if v != 65533 return 3;
    v = 0;
    #no_aoc { return 0; }
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "scoped-no-aoc",
    );
    super::assert_overflow_reports(&output, "u16", &[("0 - 3", 65533), ("0 - 4", 65532)]);
}

#[test]
fn native_bounds_report_preserves_the_original_index_and_site() {
    for (ty, input, expected) in [
        ("u64", "~cast(u64) 0", u64::MAX.to_string()),
        ("u128", "cast(u128) 1 << 64", (1_u128 << 64).to_string()),
        ("u128", "~cast(u128) 0", u128::MAX.to_string()),
        ("s128", "cast(s128) 1 << 127", i128::MIN.to_string()),
        ("s128", "-1", "-1".to_owned()),
    ] {
        let source = format!(
            "get_item :: (i: {ty}) -> int {{\n    a: [3]int;\n    return a[i];\n}}\n\
             main :: () {{ result := get_item({input}); }}"
        );
        let out = super::run_jai(&source, "native-index");
        let error = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{source}: {error}");
        assert!(
            error.contains(&format!("array index {expected} out of bounds (count 3)")),
            "{source}: {error}"
        );
        assert!(
            error.contains("main.jai:3\n   = help: valid indices are 0..2"),
            "{source}: {error}"
        );
    }
}

#[test]
fn native_bounds_report_distinguishes_empty_and_invalid_counts() {
    // Call the stock handler directly rather than constructing an invalid view.
    for (count, expected) in [(0, "no index is valid"), (-1, "negative count")] {
        let out = super::run_jai(
            &format!(
                r#"R :: #import "Runtime_Support";
main :: () {{ R.__array_bounds_check_fail(0, {count}, #line, #file); }}"#
            ),
            "native-count",
        );
        let error = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{error}");
        assert!(
            error.contains(expected) && !error.contains("valid indices are"),
            "{error}"
        );
    }
}

#[test]
fn native_null_report_does_not_mislabel_an_explicit_dereference() {
    let out = super::run_jai(
        "read_item :: (p: *int) -> int { return p.*; }\nmain :: () { result := read_item(null); }",
        "native-null",
    );
    let error = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{error}");
    assert!(
        error.contains("null pointer dereference") && !error.contains("on argument"),
        "{error}"
    );
    assert!(
        error.contains("main.jai:1\n   = help: check for null before dereferencing"),
        "{error}"
    );
}

#[test]
fn scoped_no_aoc_keeps_bounds_checks() {
    let output = super::run_jai(
        "main :: () { a: [1]u16; i:=1; #no_aoc { a[i] = 4; } }",
        "scoped-no-aoc-bounds",
    );
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("array index 1 out of bounds (count 1)"),
        "{error}"
    );
}

#[test]
fn scoped_no_abc_borrows_beyond_the_view_in_vm_and_native() {
    let output = super::run_jai(
        r#"
probe :: () -> s32 {
    bytes: [4]u8 = .[65, 0, 66, 0];
    s := cast(string) bytes;
    s.count = 2;
    n: u16;
    #no_abc {
        #no_aoc { n -= 2; }
        for* s it.* = s[it_index * 2];
        n += 3;
    }
    if n != 1 || s[1] != 66 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "scoped-no-abc",
    );
    super::assert_overflow_reports(&output, "u16", &[("65534 + 3", 1)]);
}

#[test]
fn scoped_no_abc_restores_bounds_after_the_block() {
    let output = super::run_jai(
        r#"
main :: () {
    a: [3]u8;
    view: []u8 = a;
    view.count = 1;
    i := 1;
    #no_abc { view[i + 1] = 4; }
    view[i] = 5;
}
"#,
        "scoped-no-abc-restore",
    );
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("array index 1 out of bounds (count 1)"),
        "{error}"
    );
}

#[test]
fn scoped_no_abc_keeps_vm_checks_between_adjacent_locals() {
    for (source, fault) in [
        (
            "#run { a: [1]u8; i := 1; #no_abc { a[i] = 4; } } main :: () {}",
            "a memory reference exceeds its allocation",
        ),
        (
            "#run { before: [8]u8; a: [1]u8; i := -1; #no_abc { before[0] = a[i]; } } main :: () {}",
            "a memory reference precedes its allocation",
        ),
    ] {
        let output = super::run_jai(source, "scoped-no-abc-allocation");
        assert!(!output.status.success(), "{source}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(fault), "{error}");
    }
}

#[test]
fn integer_arithmetic_selects_a_domain_before_evaluation() {
    let out = super::run_jai(
        r#"
Extent :: enum u16 { A :: cast(u8) 2 * 256; }
Width :: enum u8 { A :: size_of(type_of(cast(u8) 2 * 256)); }
#assert cast(u16) Extent.A == 512 && cast(u8) Width.A == 2;
folded :: cast(u8) 255 * 256;
#assert type_of(folded) == u16 && folded == 65280;
probe :: (high: u8, middle: u8, low: u8, signed: s8) -> s32 {
    packed := cast(u64) (high * 256 + middle * 8 + low);
    if packed != 65535 || 256 * high != 65280 return 1;
    if type_of(256 * high) != u16 || type_of(high * 256 + middle * 8 + low) != u16 return 2;
    if type_of(middle * 8) != u8 || type_of(high * 255) != u8 return 3;
    if type_of(signed - 128) != s16 || signed - 128 != -256 return 4;
    if type_of(-1 * high) != s16 || -1 * high != -255 return 5;
    if type_of(65536 - high) != u32 || 65536 - high != 65281 return 6;
    if type_of(high + signed) != s16 || high + signed != 127 return 7;
    if type_of(signed * high) != s16 || signed * high != -32640 return 8;
    two :: cast(s64) 2;
    if type_of(two * high) != s64 || type_of(high * two) != s64 return 9;
    if two * high != 510 || high * two != 510 return 10;
    wider: u64 = (middle + 1) * 8;
    if wider != 0 return 11;
    if false && high * -1 != -2 return 12;
    if false && high * (128 + 128) != 0 return 13;
    if false && 1 / 0 == 0 return 14;
    return 0;
}
#assert #run probe(255, 31, 7, -128) == 0;
main :: () -> s32 { return probe(255, 31, 7, -128); }
"#,
        "integer-literal-arithmetic",
    );
    super::assert_success(&out);
    let reports = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        reports
            .to_ascii_lowercase()
            .matches("arithmetic overflow:")
            .count(),
        2,
        "{reports}"
    );
    for warning in [
        "Warning: arithmetic overflow: 32 * 8 wraps to 0 (`u8`)",
        "runtime warning: arithmetic overflow: 32 * 8 (u8)",
    ] {
        assert!(reports.contains(warning), "{reports}");
    }
}

#[test]
fn fixed_count_fits_the_integer_operand_without_dropping_receiver_effects() {
    let out = super::run_jai(
        r#"
Ring :: struct(T: Type, n: u64) {
    slots: [n]T;
    cursor: u64;
}
advance :: (using r: *Ring($T, $n)) {
    cursor = (cursor + 1) % slots.count;
}
get :: (calls: *int) -> Ring(u8, 3) { calls.* += 1; return .{}; }
Box :: struct { using values: [3]u8; }
Huge :: struct { values: [0xffff_ffff_ffff_ffff]u8; }
#assert Huge.values.count == 0xffff_ffff_ffff_ffff;
probe :: (high: u64, byte: u8) -> s32 {
    ring: Ring(u8, 3);
    ring.cursor = 2;
    advance(*ring);
    if ring.cursor != 0 return 1;
    advance(*ring);
    if ring.cursor != 1 return 2;
    calls := 0;
    wrapped: u64 = high % get(*calls).slots.count;
    if wrapped != 2 || calls != 1 return 3;
    if type_of(ring.slots.count * byte) != u8 return 4;
    large: [256]u8;
    if type_of(byte * large.count) != u16 || large.count * byte != 22016 return 5;
    if type_of(high + cast(s64) large.count) != s128 return 6;
    wider: u64 = byte * ring.slots.count;
    if wider != 2 return 7;
    box: Box;
    pointer := *box.values;
    via_pointer: u64 = high % pointer.count;
    via_using: u64 = high % box.count;
    if via_pointer != 2 || via_using != 2 return 8;
    return 0;
}
#assert #run probe(0xffff_ffff_ffff_fffe, 86) == 0;
main :: () -> s32 { return probe(0xffff_ffff_ffff_fffe, 86); }
"#,
        "fixed-count-arithmetic",
    );
    super::assert_overflow_reports(&out, "u8", &[("86 * 3", 2)]);
}

#[test]
fn fixed_count_fit_does_not_narrow_typed_arithmetic_or_truncate_extents() {
    for (source, diagnostic) in [
        (
            "a: []u8; i: u64; i = i % a.count;",
            "cannot convert `s128` to `u64`",
        ),
        (
            "a: [3]u8; i: u64; i = i % cast(s64) a.count;",
            "cannot convert `s128` to `u64`",
        ),
        (
            "a: [256]u8; i: u8; i = i % a.count;",
            "cannot convert `u16` to `u8`",
        ),
        (
            "a: [0]u8; i: u64; i = i % a.count;",
            "integer modulo by a compile-time constant zero",
        ),
        (
            "a: [3]u8; x :: cast(u8) 86 * a.count;",
            "constant binary expression: arithmetic overflow",
        ),
    ] {
        let out = super::run_jai(&format!("main :: () {{ {source} }}"), "fixed-count-fit");
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{source}: {out:?}"
        );
    }
}

#[test]
fn integer_arithmetic_preserves_fit_checks() {
    for (source, diagnostic) in [
        ("x: u8; y: s8; x += y;", "cannot convert `s8` to `u8`"),
        (
            "x: u128; y: s8; z := x + y;",
            "operands do not share a compatible type",
        ),
        ("x: u8; x = x * 256;", "cannot convert `u16` to `u8`"),
        ("x: u8; x *= 256;", "`256` is outside the range of `u8`"),
        (
            "x: u128; y := x * -1;",
            "operands do not share a compatible type",
        ),
        (
            "x :: cast(u8) 2 * 255;",
            "constant binary expression: arithmetic overflow",
        ),
        (
            "E :: enum u8 { A :: 1; B :: A * 256 - 256; } x := E.B;",
            "integer operand does not fit enum backing type",
        ),
    ] {
        let root = TestRoot::new("integer-literal-fit");
        fs::write(root.join("case.jai"), format!("main :: () {{ {source} }}")).unwrap();
        let out = super::jai(&root, &["check", "case.jai"]);
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{source}: {out:?}"
        );
    }
}

#[test]
fn wide_integer_constants_keep_their_sign_in_folding_run_and_machine_code() {
    matrix(
        "wide-integer-constants",
        r#"
MAX :: ~cast(u128) 0;
TOP :: cast(u128) 1 << 127;
MIN :: cast(s128) 1 << 127;
#assert MAX > 0 && MIN < 0 && MAX > TOP;
#assert MAX == 340282366920938463463374607431768211455;
#assert MIN == -170141183460469231731687303715884105728;
#assert TOP == (1 << 127) && MAX - TOP + 1 == TOP;
#assert TOP == 0x80000000_00000000_00000000_00000000;
#assert MAX == (cast(u128) 0 | cast(s128) -1);
#assert MIN == (cast(s128) -1 & TOP);
#assert MAX / 2 == TOP - 1 && MAX % 2 == 1 && MIN % -1 == 0;
#assert TOP >> 127 == 1 && MIN >> 127 == -1;
#assert MAX >> TOP == 0 && MIN >> MAX == -1;
#assert TOP <<< 1 == 1 && (cast(u128) 1 >>> 1) == TOP;
#assert cast(u128) cast(float64) TOP == TOP;
#assert (MAX - 1) == (TOP - 1) * 2;
#assert 340282366920938463463374607431768211455 + -170141183460469231731687303715884105728 == TOP - 1;
mask :: (zero: u128) -> u128 { return ~zero; }
minimum :: (x: s128) -> s128 { return x << 127; }
returned_unsigned :: #run mask(0);
returned_signed :: #run minimum(1);
#assert returned_unsigned == MAX && returned_unsigned > 0;
#assert returned_signed == MIN && returned_signed < 0;
#assert cast,trunc(s128) MAX == -1 && cast,trunc(u128) cast(s128) -1 == MAX;
literal :: #run 18446744073709551616;
#assert type_of(literal) == s128 && literal == 1 << 64;
pair :: (v: $T, w: T) -> T { return w; }
positive :: (x: float64) -> bool { return x > 0; }
probe :: (a: u128, b: s128) -> s32 {
    if a != mask(0) || a <= 0 || a != ~0 return 1;
    if b != minimum(1) || b >= 0 return 2;
    if a >> 127 != 1 || b >> 127 != -1 return 3;
    if (a & b) != TOP || (b | a) != -1 return 4;
    if a - TOP + 1 != TOP return 5;
    if a >> 170141183460469231731687303715884105728 != 0 return 6;
    if !positive(170141183460469231731687303715884105728) return 7;
    f: float64 = 18446744073709551616;
    if f != cast(float64) literal return 8;
    if pair(1, 340282366920938463463374607431768211455) != MAX return 9;
    if pair(1, -170141183460469231731687303715884105728) != MIN return 10;
    return 0;
}
#assert #run probe(MAX, MIN) == 0;
main :: () -> s32 { return probe(returned_unsigned, returned_signed); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn wide_literal_operands_use_their_own_word_without_widening_storage() {
    let out = super::run_jai(
        r#"
wide :: #run 1e40;
#assert type_of(wide) == float64 && wide == cast(float64) 1e40;
#assert (cast(*void) 15 & ~7) == cast(*void) 8;
#assert (cast(*void) 15 & 0xffffffffffffffff) == cast(*void) 15;
probe :: (n: u8, address: u64) -> s32 {
    if (18446744073709551616 >> n) == 0 return 1;
    if (0xffffffffffffffff >> n) != 0 return 2;
    p := cast(*void) address;
    p &= ~7;
    if cast(u64) p != 8 return 3;
    lo := cast(u128) 1 << 64;
    count := 0;
    for lo..18446744073709551616 { count += 1; }
    if count != 1 return 4;
    f: float32 = 340282356779733661637539395458142568447;
    if f != 0h7f7fffff return 5;
    if cast(float32) 340282366920938463463374607431768211455 != 0h7f800000 return 6;
    if 1e40 == { case 1e40; return 0; }
    return 7;
}
#assert #run probe(64, 15) == 0;
main :: () -> s32 { return probe(64, 15); }
"#,
        "wide-literal-operands",
    );
    super::assert_success(&out);
}

#[test]
fn wide_integer_constants_report_exact_values_and_reject_overflow() {
    for (source, diagnostic) in [
        (
            "#assert ~cast(u128) 0 == 0;",
            "evaluated: 340282366920938463463374607431768211455 == 0",
        ),
        (
            "#assert (cast(s128) 1 << 127) == 0;",
            "evaluated: -170141183460469231731687303715884105728 == 0",
        ),
        (
            "x :: ~cast(u128) 0 + 1;",
            "constant binary expression: arithmetic overflow",
        ),
        (
            "x :: -(cast(s128) 1 << 127);",
            "constant unary expression: arithmetic overflow",
        ),
        (
            "x :: (cast(s128) 1 << 127) / -1;",
            "constant binary expression: arithmetic overflow",
        ),
        (
            "x :: 340282366920938463463374607431768211456;",
            "integer literal exceeds the compiler's 128-bit magnitude limit",
        ),
        ("x :: 0b102;", "invalid binary integer literal"),
        ("x : [18446744073709551616]u8;", "invalid array extent"),
        (
            "x: u64 = 18446744073709551616;",
            "outside the range of `u64`",
        ),
        (
            "x := 18446744073709551616;",
            "does not fit the default storage type s64",
        ),
        (
            "x :: cast(*void) 18446744073709551616;",
            "does not fit a pointer-sized word",
        ),
        ("x: s128 = ~cast(u128) 0;", "cannot convert"),
        (
            "p := cast(*void) 15; q := p & 0x1_0000_0000_0000_00ff;",
            "pointer mask does not fit",
        ),
        (
            "p := cast(*void) 15; p &= (1 << 64);",
            "pointer mask does not fit",
        ),
        (
            "Caps :: enum_flags u128 { A :: 1; B :: 1 << 64; } p :: cast(*void) Caps.A | .B;",
            "pointer mask does not fit",
        ),
        ("for 0..18446744073709551616 {}", "range bound does not fit"),
        ("for 0xffffffffffffffff..0 {}", "range bound does not fit"),
        (
            "x := 1e40;",
            "does not fit the default storage type float32",
        ),
        (
            "f: float32 = 340282356779733661637539395458142568448;",
            "cannot convert integer literal `340282356779733661637539395458142568448` to `float32`",
        ),
        (
            "x: [2]int; y := x[~cast(u128) 0];",
            "array index 340282366920938463463374607431768211455 is out of bounds",
        ),
    ] {
        let root = TestRoot::new("wide-integer-rejections");
        fs::write(root.join("case.jai"), format!("main :: () {{ {source} }}")).unwrap();
        let out = super::jai(&root, &["check", "case.jai"]);
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{source}: {out:?}"
        );
    }
}

#[test]
fn inferred_radix_words_use_the_sign_bit_of_default_storage() {
    let out = super::run_jai(
        r#"
TOP :: 0x8000_0000_0000_0000;
global_word := TOP;
Pair :: struct { first := TOP; second := 0xff; }
probe :: () -> s32 {
    low := TOP;
    copy, other := 0xffff_ffff_ffff_ffff;
    octal, binary := 0o1000000000000000000000, 0b10000000_00000000_00000000_00000000_00000000_00000000_00000000_00000000;
    high: u64 = TOP;
    pair: Pair;
    #assert type_of(low) == s64;
    #assert type_of(pair.second) == s64;
    if low != -9223372036854775808 || pair.first != low || pair.second != 255 return 1;
    if octal != low || binary != low || high != 9223372036854775808 return 2;
    copy &= low;
    if copy != low || other != -1 return 3;
    score: s32 = -9;
    if score > low low = score;
    if low != -9 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 {
    if global_word != -9223372036854775808 return 5;
    return probe();
}
"#,
        "inferred-radix-words",
    );
    super::assert_success(&out);
    assert!(out.stderr.is_empty(), "{out:?}");
}

#[test]
fn signed_radix_words_select_the_sign_bit_in_comparisons_and_masks() {
    let out = super::run_jai(
        r#"
BOUND :: 0xffff_ffff_ffff_ffe0;
FILL :: 0xffff_ffff_ffff_ff00;
#assert cast(s64) -33 < BOUND;
#assert BOUND == cast(s64) -32;
#assert (cast(s8) -1 & 0x80) == -128;
decode :: (c: u8) -> (bool, s64) {
    return true, xx 0xffff_ffff_ffff_ff00 | c;
}
probe :: (value: s64, c: u8) -> s32 {
    if (value >= 0xffff_ffff_ffff_ffe0) != (value >= -32) return 1;
    bound :: BOUND;
    if (bound <= value) != (value >= -32) return 2;
    if value < 0x8000_0000_0000_0000 return 3;
    ok, n := decode(c);
    if !ok || n != cast(s64) c - 256 return 4;
    fill :: FILL;
    alias: s64 = xx c | fill;
    if alias != n return 5;
    bits: s64 = c;
    bits |= FILL;
    if (bits ^ FILL) != c || bits != n return 6;
    unsigned: u64 = FILL;
    if unsigned != 18446744073709551360 return 7;
    count := c & 63;
    high: s64 = FILL >> count;
    if high != cast(s64) -256 >> count return 8;
    if (value & (FILL << count)) != (value & (cast(s64) -256 << count)) return 9;
    return 0;
}
verify :: () -> s32 {
    if probe(-33, 0xff) != 0 return 1;
    if probe(-32, 0xe0) != 0 return 2;
    return probe(0, 0x81);
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        "signed-radix-words",
    );
    super::assert_success(&out);
    assert!(out.stderr.is_empty(), "{out:?}");
}

#[test]
fn signed_radix_words_do_not_truncate_or_change_numeric_conversions() {
    for (body, diagnostic) in [
        (
            "b := n >= decimal;",
            "operands do not share a compatible type",
        ),
        (
            "b := n >= 0x1_ffff_ffff_ffff_ffe0;",
            "operands do not share a compatible type",
        ),
        (
            "b := n == (decimal | 0x01);",
            "operands do not share a compatible type",
        ),
        (
            "n = xx decimal | c;",
            "operands do not share a compatible type",
        ),
        (
            "n = xx 0x1_ffff_ffff_ffff_ff00 | c;",
            "operands do not share a compatible type",
        ),
        ("x := decimal;", "does not fit the default storage type s64"),
        (
            "x := 0x1_8000_0000_0000_0000;",
            "does not fit the default storage type s64",
        ),
        ("x := cast(s8) 0x180;", "outside the range of `s8`"),
        ("x := cast(s8) 128;", "outside the range of `s8`"),
        ("x := cast(s64) (RADIX + 1);", "outside the range of `s64`"),
        ("x: s8 = xx 0x80;", "outside the range of `s8`"),
        ("X : s64 : decimal;", "outside the range of `s64`"),
        (
            "M :: 0x180 & 0x80; X : s8 : M;",
            "outside the range of `s8`",
        ),
        ("x: s64 = RADIX;", "outside the range of `s64`"),
        ("n = RADIX;", "outside the range of `s64`"),
        ("n |= decimal;", "outside the range of `s64`"),
        ("n = decimal >> c;", "shift operand does not fit"),
        (
            "n = 0x1_ffff_ffff_ffff_ffff << c;",
            "shift operand does not fit",
        ),
        ("n = n + RADIX;", "cannot convert `s128` to `s64`"),
    ] {
        let source = format!(
            "DECIMAL :: 18446744073709551584; RADIX :: 0xffff_ffff_ffff_ffe0;
             main :: () {{ n: s64; c: u8; decimal :: DECIMAL; {body} }}"
        );
        let root = TestRoot::new("signed-radix-rejections");
        fs::write(root.join("case.jai"), &source).unwrap();
        let out = super::jai(&root, &["check", "case.jai"]);
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{source}: {out:?}"
        );
    }
}

#[test]
fn complement_uses_unsigned_width_before_folding() {
    let out = super::run_jai(
        r#"
probe :: (word: u64, byte: u8, signed: s8) -> s32 {
    if word != ~0 || ~0 != byte || signed != ~0 return 1;
    if (word & ~1) != 0xfffffffffffffffe || (~1 & byte) != 254 return 2;
    if ~cast(u8) 0 != ~0 || ~0 != ~cast(u8) 0 return 3;
    masked := byte; masked &= ~1;
    if masked != 254 return 4;
    if false && word != ~0 return 5;
    return 0;
}
checked :: #run probe(0xffffffffffffffff, 255, -1);
main :: () -> s32 {
    if checked != 0 return checked;
    return probe(0xffffffffffffffff, 255, -1);
}
"#,
        "complement-width",
    );
    super::assert_success(&out);
}

#[test]
fn complement_does_not_relax_unsigned_fit() {
    for mask in ["-1", "~cast(s8) 0", "~256"] {
        let root = TestRoot::new("complement-fit");
        fs::write(
            root.join("case.jai"),
            format!("main :: () {{ x: u8; b := x != {mask}; }}"),
        )
        .unwrap();
        let out = super::jai(&root, &["check", "case.jai"]);
        assert!(!out.status.success(), "accepted {mask}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("Error:"),
            "{out:?}"
        );
    }
}

#[test]
fn indexed_placement_aliases_a_fixed_array_tail() {
    matrix(
        "indexed-placement",
        r#"
Cell :: struct { left, right: s32; }
Packet :: struct {
    head: s32;
    cells: [3]Cell;
    #overlay(cells[1].right) pair: [2]s32 = ---;
    #place cells[1 + 1].left; last: s32 = ---;
}
#assert size_of(Packet) == 28;
probe :: (input: s32) -> s32 {
    p: Packet;
    p.cells[1].right = input;
    p.pair[1] = 5;
    if p.last != 5 || p.pair[0] != input return 1;
    p.last += 1;
    return p.cells[2].left + p.cells[1].right;
}
#assert #run probe(36) == 42;
main :: () -> s32 { return probe(36); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn placement_requires_an_earlier_field_and_static_in_bounds_indices() {
    let root = TestRoot::new("invalid-placement");
    for (directive, cause) in [
        ("#place 8;", "expected a placement path"),
        ("#overlay(0)", "expected a placement path"),
        ("#place missing;", "earlier field named `missing`"),
        (
            "#overlay(view[0])",
            "indexed placement requires a fixed array",
        ),
        ("#place data[-1];", "out of bounds"),
        ("#overlay(data[3])", "out of bounds"),
        ("#place data[index];", "placement index must be constant"),
        ("#overlay(data[2])", "extends past the end"),
    ] {
        let source = format!(
            "index: int;\nPacket :: struct {{ data: [3]s32; view: []s32;\n{directive} alias: [2]s32 = ---; }}\n#assert size_of(Packet) > 0;\nmain :: () {{}}\n"
        );
        fs::write(root.join("case.jai"), source).unwrap();
        let out = super::jai(&root, &["check", "case.jai"]);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains(cause),
            "{directive}: {out:?}"
        );
        if cause == "expected a placement path" {
            let column = if directive.starts_with("#place") {
                8
            } else {
                9
            };
            assert!(err.contains(&format!("case.jai:3,{column}:")), "{err}");
        }
    }
}

#[test]
fn placed_defaults_share_the_base_storage_in_arrays_and_large_records() {
    matrix(
        "placed-defaults",
        r#"
Pair :: struct { left: s32 = 3; right: s32; }
Small :: struct { base: Pair; #place base.right; value: s32 = 17; }
Buffer :: struct { label: string = "ready"; area: [128]u8; }
Large :: struct { base: Buffer; #place base.area; fields: struct { first: u8 = 8; second: u8 = 14; }; }
EXPLICIT :: Small.{base = Pair.{7, 8}, value = 12};
BASE_ONLY :: Small.{base = Pair.{7, 8}};
copy :: (input: Small) -> Small { return input; }
probe :: (arg: s32) -> s32 {
    explicit := EXPLICIT;
    if EXPLICIT.base.right != 12 || explicit.base.right != 12 return 3;
    if BASE_ONLY.value != 8 return 5;
    runtime := Small.{value = arg};
    if runtime.base.left != 3 || runtime.base.right != arg return 4;
    values: [2]Small;
    block: Large;
    values[0].value += 1;
    small := copy(values[1]);
    if small.base.left != 3 || small.base.right != 17 || values[0].base.right != 18 return 1;
    if block.base.label != "ready" || block.base.area[127] != 0 return 2;
    return small.base.left + small.value + block.base.area[0] + block.base.area[1];
}
#assert #run probe(8) == 42;
main :: () -> s32 { return probe(8); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn uninitialized_field_declarations_do_not_replay_type_defaults() {
    matrix(
        "uninitialized-field-defaults",
        r#"
Pair :: struct { a: s32 = 8; b: s32 = 6; }
Omitted :: struct { value: Pair; }
Skipped :: struct { value: Pair = ---; }
Hidden_Omitted :: struct #type_info_none { value: Pair; }
Hidden_Skipped :: struct #type_info_none { value: Pair = ---; }
Placed_Array :: struct { x: s32 = 7; y: s32 = 3; #place x; pair: [2]s32 = ---; }
Placed_Skipped :: struct { x: s32 = 7; y: s32 = 3; #place x; pair: Pair = ---; }
Placed_Omitted :: struct { x: s32 = 7; y: s32 = 3; #place x; pair: Pair; }
Placed_Set :: struct { x: s32 = 7; y: s32 = 3; #place x; pair: Pair = .{a = 4, b = 2}; }
Overlay_Omitted :: struct { x: s32 = 7; y: s32 = 3; #overlay(x) pair: Pair; }
Overlay_Set :: struct { x: s32 = 7; y: s32 = 3; #overlay(x) pair: Pair = .{a = 4, b = 2}; }
Selection :: union { set: s32 = 4; skipped: Pair = ---; }
placed: Placed_Skipped;
placed_literal :: Placed_Skipped.{};

probe :: () -> s32 {
    arr: Placed_Array;
    if arr.x != 7 || arr.y != 3 return 1;
    skipped: Placed_Skipped;
    if skipped.x != 7 || skipped.y != 3 || placed.x != 7 || placed.y != 3 return 2;
    if placed_literal.x != 7 || placed_literal.y != 3 return 3;
    omitted: Placed_Omitted;
    if omitted.x != 8 || omitted.y != 6 return 4;
    authored: Placed_Set;
    if authored.x != 4 || authored.y != 2 return 5;
    alias: Overlay_Omitted;
    alias_set: Overlay_Set;
    if alias.x != 7 || alias.y != 3 || alias_set.x != 4 || alias_set.y != 2 return 6;
    choice: Selection;
    if choice.set != 4 return 7;

    o := cast(*Type_Info_Struct) type_info(Omitted);
    s := cast(*Type_Info_Struct) type_info(Skipped);
    ho := cast(*Type_Info_Struct) type_info(Hidden_Omitted);
    hs := cast(*Type_Info_Struct) type_info(Hidden_Skipped);
    all :: Struct_Nontextual_Flags.ALL_MEMBERS_UNINITIALIZED;
    if (o.nontextual_flags & all) || (ho.nontextual_flags & all) return 8;
    if !(s.nontextual_flags & all) || !(hs.nontextual_flags & all) return 9;
    if s.initializer != null || hs.initializer != null return 10;
    if initializer_of(Skipped) != null || initializer_of(Hidden_Skipped) != null return 11;
    if o.initializer == null || ho.initializer == null return 12;
    if ho.members.count != 0 || hs.members.count != 0 return 13;
    ordinary: Omitted;
    hidden: Hidden_Omitted;
    hidden.value.a = 0;
    ho.initializer(*hidden);
    if ordinary.value.a != 8 || hidden.value.a != 8 return 14;
    return 42;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn overlay_defaults_distinguish_reflection_flags_from_initializer_values() {
    let root = TestRoot::new("overlay-default");
    let compiled = build(
        &root,
        HOST,
        false,
        r#"
Bare :: struct { start: void; #overlay(start) x: u32; }
Set :: struct { start: void; #overlay(start) x: u32 = 42; }
probe :: () -> s32 {
    bare := cast(*Type_Info_Struct) type_info(Bare);
    filled := cast(*Type_Info_Struct) type_info(Set);
    flag :: Struct_Nontextual_Flags.ALL_MEMBERS_UNINITIALIZED;
    if !(bare.nontextual_flags & flag) return 1;
    if filled.nontextual_flags & flag return 2;
    if filled.initializer == null return 3;
    item: Set;
    if item.x != 42 return 4;
    item.x = 0;
    filled.initializer(*item);
    return cast(s32) item.x;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
    );
    assert!(compiled.status.success(), "{compiled:?}");
    let out = Command::new(root.join(program(HOST))).output().unwrap();
    result(false, &out, 42);
}

#[test]
fn marker_views_cross_jai_and_c_calls_by_value() {
    matrix(
        "marker-value",
        r#"
Words :: struct { start: void; first: u32; #overlay(start) words: [4]u32; }
Page :: struct { start: void; #overlay(start) data: [96]u32; }
#assert size_of(Words) == 16;
#assert size_of(Page) == 384;
step :: (input: Words) -> Words {
    copy := input;
    copy.words[3] += copy.first;
    return copy;
}
step_c :: (input: Words) -> Words #c_call {
    copy := input;
    copy.words[3] += copy.words[1];
    return copy;
}
page_copy :: (input: Page) -> Page { return input; }
probe :: () -> s32 {
    w: Words;
    page: Page;
    if w.words[3] != 0 || page.data[95] != 0 return 1;
    w.first = 19;
    w.words[1] = 3;
    w.words[3] = 20;
    result := step_c(step(w));
    if result.words[0] != 19 || result.words[3] != 42 || w.words[3] != 20 return 2;
    page.data[95] = result.words[3];
    other := page_copy(page);
    page.data[95] = 0;
    return cast(s32) other.data[95];
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn static_cases_select_source_in_bodies_and_aggregate_shapes() {
    matrix(
        "static-cases",
        r#"
Kind :: enum { RAW; PREEMPT; IRQ; }
Lock :: struct (kind := Kind.PREEMPT) { count: int; }
step :: (lock: *Lock) #no_context {
    #if lock.kind == {
        case .PREEMPT; lock.count += 2;
        case .IRQ; lock.count += 4;
    }
}
Box :: struct(T: Type) {
    #if T == { case int; number: T; case string; text: T; case; wrong: Missing; }
}
choose :: ($T: Type) -> s32 {
    #if T == {
        case s64, *s64; amount := factor; factor :: 3;
        case string; amount := 5;
        case; #assert false;
    }
    return cast(s32) amount;
}
probe :: () -> s32 {
    a: Lock; b: Lock(.IRQ); c: Lock(.RAW);
    step(*a); step(*b); step(*c);
    if a.count != 2 || b.count != 4 || c.count != 0 return 1;
    if choose(int) != 3 || choose(*int) != 3 || choose(string) != 5 return 2;
    x: Box(int); y: Box(string); y.text = "ok";
    #if 4 == {
        case 1; undeclared();
        case 3, 4; x.number = 40; #through;
        case 5; x.number += y.text.count;
        case; #assert false;
    }
    return cast(s32) x.number;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn static_cases_require_constant_selectors_and_validate_all_labels() {
    for (source, reason) in [
        (
            "main :: () { x: int; #if x == { case 2; return; } }",
            "expected a compile-time switch selector",
        ),
        (
            "main :: () { #if int == { case int; return; case s64; missing(); } }",
            "duplicate switch case value",
        ),
        (
            "K :: enum { A; B; C; } main :: () { #if #complete K.A == { case .A; return; case .B; missing(); } }",
            "missing cases: .C",
        ),
    ] {
        let root = TestRoot::new("static-case-check");
        fs::write(root.join("case.jai"), source).unwrap();
        let out = super::jai(&root, &["check", "case.jai", "--no-color"]);
        assert!(!out.status.success(), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(reason),
            "{out:?}"
        );
    }
}

#[test]
fn ifx_statement_switch_dispatches_and_leaves_the_outer_else() {
    matrix(
        "ifx-case-statement",
        r#"
Mode :: enum { ON; OFF; }
probe :: (enabled: bool, mode: Mode) -> s32 {
    n: s32;
    if enabled
        ifx mode == {
            case .ON; n += 1;
        }
    else n += 2;
    return n;
}
quoted :: (mode: Mode) -> s32 {
    n: s32;
    #insert #code {
        ifx #complete mode == {
            case .ON; n += 4;
            case .OFF; n += 8;
        }
    };
    return n;
}
main :: () -> s32 {
    if probe(false, .ON) != 2 || probe(true, .OFF) != 0 || probe(true, .ON) != 1 return 1;
    if quoted(.ON) != 4 || quoted(.OFF) != 8 return 2;
    return 0;
}
"#,
        false,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn switch_uses_declared_equality_once_per_reached_label() {
    matrix(
        "marker-case",
        r#"
Words :: struct { start: void; first: u32; #overlay(start) words: [4]u32; #overlay(first) alias: u32; }
selections, comparisons: s32;
choose :: () -> Words {
    selections += 1;
    x: Words;
    x.words[3] = 7;
    return x;
}
operator == :: (a: Words, b: Words) -> bool {
    comparisons += 1;
    return a.alias + a.words[3] == b.alias + b.words[3];
}
probe :: () -> s32 {
    selections = 0;
    comparisons = 0;
    if choose() == {
    case Words.{}; return 1;
    case Words.{first = 7}, Words.{first = 8};
        if selections != 1 || comparisons != 2 return 2;
        return 42;
    case; return 3;
    }
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn switch_cannot_supply_implicit_record_equality() {
    for fields in ["first: u32;", "start: void; #overlay(start) words: [4]u32;"] {
        let root = TestRoot::new("record-case");
        fs::write(
            root.join("case.jai"),
            format!(
                "Record :: struct {{ {fields} }}\n\
                 main :: () {{ x: Record; if x == {{ case Record.{{}}; return; }} }}"
            ),
        )
        .unwrap();
        let out = super::jai(&root, &["check", "case.jai", "--no-color"]);
        assert!(!out.status.success(), "accepted {fields}");
        assert!(
            String::from_utf8_lossy(&out.stderr)
                .contains("case comparison requires a matching `operator ==`"),
            "{out:?}"
        );
    }
}

#[test]
fn run_procedure_result_keeps_its_body_in_calls_and_static_data() {
    matrix(
        "run-procedure-result",
        r#"
Callback :: #type (*s32, s32);
add :: (s: *s32, n: s32) { s.* += n; }
sub :: (s: *s32, n: s32) { s.* -= n; }
choose :: (first: Callback, second: Callback, flag: bool) -> Callback {
    if flag return first;
    return second;
}
selected :: #run choose(sub, add, false);
#assert selected != null;
Hooks :: struct { apply: Callback; }
make :: () -> Hooks { return .{choose(add, sub, false)}; }
hooks: Hooks = #run make();
probe :: () -> s32 {
    total: s32;
    selected(*total, 50);
    hooks.apply(*total, 8);
    return total;
}
#assert #run probe() == 42;
main :: () -> s32 { return probe(); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn run_procedure_result_requires_a_certified_body_and_exact_signature() {
    for (abi, carrier, cause) in [
        (
            "#c_call",
            "cast(*void) *n",
            "non-null procedure result has no certified body",
        ),
        (
            "#c_call",
            "cast(*void) other",
            "returned procedure signature differs from its checked body",
        ),
        (
            "#no_context",
            "cast(u64) 123",
            "non-null procedure result has no certified body",
        ),
        (
            "#no_context",
            "cast(u64) cast(*void) other",
            "returned procedure signature differs from its checked body",
        ),
    ] {
        let source = format!(
            r#"
Callback :: #type (s32) -> s32 {abi};
other :: () -> s32 {abi} {{ return 1; }}
make :: () -> Callback {{ n: s32; raw := {carrier}; return cast(Callback) raw; }}
cb :: #run make();
main :: () -> s32 {{ if cb == null return 0; return 1; }}
"#
        );
        let out = super::run_jai(&source, "invalid-run-procedure");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains(&format!("#run result 1: {cause}")),
            "{stderr}"
        );
    }
}

#[test]
fn long_else_if_chains_keep_scopes_cleanups_and_fallthrough() {
    let source = format!(
        r#"
pick :: (x: int) -> int {{
    {static_arms} {{ base := 20; }}
    {arms} if x == 4999 defer base += 1;
    else #if true {{
        defer base += offset;
        offset :: 2;
    }}
    return base;
}}
main :: () -> s32 {{
    if pick(0) != 0 return 1;
    if pick(4999) != 21 return 2;
    if pick(-1) != 22 return 3;
    return 0;
}}
"#,
        static_arms = "#if false { unavailable(); } else\n".repeat(5000),
        arms = "if x == 0 return 0; else\n".repeat(4999),
    );
    super::assert_success(&super::run_jai(&source, "long-else-if"));
}

#[test]
fn missing_linker_entry_cannot_replace_the_last_executable() {
    let root = TestRoot::new("missing-linker-entry");
    let source = r#"
#import "Compiler";
#run {
    w := compiler_create_workspace("entry");
    options := get_build_options(w);
    options.additional_linker_arguments = .["-eabsent"];
    set_build_options(options, w);
    add_build_string("main :: () {}", w);
}
"#;
    let output = root.join("program");
    fs::write(&output, b"last good output").unwrap();
    let failed = build(&root, "linux-x64", false, source);
    assert!(!failed.status.success(), "{failed:?}");
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("ELF entry address 0x0"),
        "{failed:?}"
    );
    assert_eq!(fs::read(output).unwrap(), b"last good output");
}

#[test]
fn rotations_keep_count_sign_and_width_in_ctfe_and_native_code() {
    matrix(
        "rotation-counts",
        r#"
#assert ((cast(s8) 3) >>> (cast(u64) 257)) == -127;
#assert ((cast(u8) 0x81) <<< (cast(u128) 0x80000000_00000000_00000000_00000001)) == 3;
#assert (1 <<< cast(u8) 8) == 1;
from_literal :: (n:u8) -> int { return 1 <<< n; }
probe :: (x:s8, wide:u64, narrow:u8, count:s32) -> s32 {
    if from_literal(8) != 1 return 7;
    if (x >>> wide) != -127 return 1;
    if (x <<< narrow) != -127 return 2;
    if (x >>> 0) != x || (x <<< 8) != x return 3;
    x >>>= wide;
    if x != -127 return 4;
    x <<<= count;
    if x != 3 return 5;
    if ((cast(u16) 0x8001) <<< narrow) != 0xc000 return 6;
    return 42;
}
#assert #run probe(3, 257, 255, 257) == 42;
main :: () -> s32 { return probe(3, 257, 255, 257); }
"#,
        false,
        |wasm, _, out| result(wasm, &out, 42),
    );
}

#[test]
fn negative_rotation_counts_fail_in_constant_folding_and_run() {
    for (source, message) in [
        (
            "#assert ((cast(s8) 2) <<< -1) == 1;",
            "rotation count `-1` cannot be negative",
        ),
        (
            "rotate :: (x:s8, n:s8) -> s8 { return x <<< n; } #assert #run rotate(84, -1) == 42;",
            "negative rotation count",
        ),
    ] {
        let out = super::run_jai(&format!("{source}\nmain :: () {{}}"), "rotation-negative");
        assert!(!out.status.success(), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(message),
            "{out:?}"
        );
    }
}

#[test]
fn runtime_reports_negative_shift_count_and_invalid_slice() {
    for (source, headline) in [
        (
            "shift :: (s: int) -> int { return 1 << s; }\nmain :: () { n := shift(-1); }",
            "negative shift count -1",
        ),
        (
            "rotate :: (x:u8, n:s64) -> u8 { x >>>= n; return x; }\nmain :: () { n := rotate(3, -256); }",
            "negative shift count -256",
        ),
        (
            r#"R :: #import "Runtime_Support";
main :: () { R.__slice_bounds_check_fail(2, 4, 3, #line, #file); }"#,
            "slice at offset 2 with count 4 out of bounds (array count 3)",
        ),
    ] {
        let out = super::run_jai(source, "runtime-reports-guards");
        let report = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{report}");
        assert!(
            report.starts_with(&format!("runtime error: {headline}\n  --> ")),
            "{report}"
        );
        assert!(report.contains("stack trace:\n  0: "), "{report}");
    }
}

// Exercise a returning debugger hook, including all writes before a guest trap.
fn wasm_failure(source: &str, message: &str, site: &str) {
    let root = TestRoot::new("wasm-check");
    wasm_failure_at(&root, source, message, site, false);
}

fn wasm_failure_at(
    root: &TestRoot,
    source: &str,
    message: &str,
    site: &str,
    release: bool,
) -> String {
    let compiled = build(root, "wasm64", release, source);
    assert!(compiled.status.success(), "{compiled:?}");
    let out = Command::new(std::env::var_os("JAI_WASM_NODE").unwrap_or_else(|| "node".into()))
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/wasm_failure.mjs"
        ))
        .arg(root.join("program"))
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(out.stdout, b"before\n");
    let report = String::from_utf8_lossy(&out.stderr);
    assert!(
        report.contains(message)
            && report
                .lines()
                .any(|line| line.starts_with("  --> ") && line.ends_with(site)),
        "{report}"
    );
    report.into_owned()
}

#[test]
fn wasm_assert_stops_only_when_the_callback_requests_a_break() {
    wasm_failure(
        r#"#import "Basic";
ignore :: (loc: Source_Code_Location, message: string) -> bool { return false; }
main :: () { context.assertion_failed = ignore; assert(false); context.assertion_failed = null;
    print("before\n"); assert(false, "expected two"); print("after\n");
}"#,
        "expected two",
        "case.jai:4:24",
    );
}

#[test]
fn wasm_zero_divisor_reports_the_operation_site_before_trapping() {
    for op in ["/", "%"] {
        wasm_failure(
            &format!(
                r#"#import "Basic";
main :: () {{
    n := 0; print("before\n");
    print("%", 77 {op} n);
}}"#
            ),
            "integer division by zero",
            "case.jai:4",
        );
    }
}

#[test]
fn wasm_expanded_failure_traces_the_invocation() {
    let root = TestRoot::new("wasm-expanded-site");
    fs::write(
        root.join("callee.jai"),
        r#"read :: (n:int) -> int #expand {
    x : [4]int;
    return x[n];
}
outer :: (n:int) -> int #expand {
    return read(n);
}
"#,
    )
    .unwrap();
    let source = r#"#import "Basic";
#load "callee.jai";
#import "Compiler";
#run { o := get_build_options(); o.stack_trace = true; set_build_options(o); }
main :: () {
    print("before\n");
    i := 8; n := outer(i);
}
"#;
    let report = wasm_failure_at(&root, source, "array index 8", "callee.jai:3", false);
    assert!(report.contains("stack trace:\n  0: main ("), "{report}");
    assert!(report.ends_with("case.jai:7)\n"), "{report}");
}

#[test]
fn wasm_integer_fault_sites_do_not_depend_on_dwarf_trace_or_overflow() {
    let root = TestRoot::new("wasm-integer-fault-site");
    for (op, policy, count, message) in [
        ("/", "#no_aoc", 0, "integer division by zero"),
        ("%", "", 0, "integer division by zero"),
        ("<<", "", -1, "negative shift count -1"),
    ] {
        fs::write(
            root.join("ops.jai"),
            format!(
                r#"calculate :: (n: int) -> int #expand {policy} {{
    return
        77 {op} n;
}}
"#
            ),
        )
        .unwrap();
        let source = format!(
            r#"#import "Basic";
#import "Compiler";
#load "ops.jai";
#run {{
    o := get_build_options();
    o.stack_trace = false;
    o.arithmetic_overflow_check = .OFF;
    set_build_options(o);
}}
quiet :: no_inline (n: int) -> int #no_debug {{ return calculate(n); }}
main :: () -> s32 {{ print("before\n"); return cast(s32) quiet({count}); }}
"#
        );
        for release in [false, true] {
            let report = wasm_failure_at(&root, &source, message, "ops.jai:3", release);
            assert!(!report.contains("stack trace:"), "{report}");
        }
    }
}

#[test]
fn wasm_native_modules_point_to_each_import_once() {
    let root = TestRoot::new("wasm-import");
    let source = r#"#import "File";
T :: #import "Thread";
#import "Socket";
#import "Linux";
#import "X11";
D :: #import "Darwin";
#assert false, "independent assertion";
main :: () {}"#;
    let out = build(&root, "wasm64", false, source);
    assert!(!out.status.success());
    let report = String::from_utf8_lossy(&out.stderr);
    for (i, name) in ["File", "Thread", "Socket", "Linux", "X11", "Darwin"]
        .iter()
        .enumerate()
    {
        assert_eq!(
            report
                .matches(&format!("module `{name}` is unavailable on `wasm64`"))
                .count(),
            1,
            "{report}"
        );
        assert!(report.contains(&format!("case.jai:{}", i + 1)), "{report}");
    }
    for (reason, count) in [
        ("requires Linux on x86-64 or AArch64", 2),
        ("requires macOS on x86-64 or AArch64", 1),
        ("requires Windows, Linux or macOS (x86-64 or AArch64)", 3),
    ] {
        assert_eq!(report.matches(reason).count(), count, "{report}");
    }
    assert!(report.contains("independent assertion"), "{report}");
    assert!(!report.contains("POSIX"), "{report}");
}

#[test]
fn windows_reports_unix_and_linux_requirements_at_their_own_imports() {
    let root = TestRoot::new("windows-import");
    let out = build(
        &root,
        "windows-x64",
        false,
        r#"P :: #import "POSIX";
L :: #import "Linux";
main :: () {}"#,
    );
    assert!(!out.status.success());
    let report = String::from_utf8_lossy(&out.stderr);
    for name in ["POSIX", "Linux"] {
        let error = format!("module `{name}` is unavailable on `windows-x86_64`");
        assert_eq!(report.matches(&error).count(), 1, "{report}");
    }
    for reason in [
        "requires Linux or macOS on x86-64 or AArch64",
        "requires Linux on x86-64 or AArch64",
    ] {
        assert_eq!(report.matches(reason).count(), 1, "{report}");
    }
}

#[test]
fn wasm_bounds_failure_reaches_the_host_with_the_bad_index() {
    wasm_failure(
        r#"#import "Basic";
main :: () {
    a: [3]int; i := 3; print("before\n");
    print("%", a[i]);
}"#,
        "index 3",
        "case.jai:4",
    );
}

#[test]
fn zero_sized_pointer_offsets_match_compile_time_execution() {
    matrix(
        "empty-pointer-stride",
        r#"
Marker :: struct {}
probe :: no_inline (base: *u8, n: int) -> s32 {
    p := cast(*[0]u8) base;
    q := cast(*Marker) base;
    w := cast(*[2]u16) base;
    if (p + n) - p != n return 1;
    if base - cast(*u8) (q - n) != n return 2;
    if cast(*u8) (w + n) - base != 4 * n return 3;
    return 0;
}
measure :: () -> s32 {
    storage: [32]u8;
    return probe(*storage[16], 2);
}
#assert #run measure() == 0;
main :: () -> s32 { return measure(); }
"#,
        true,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn loaded_empty_aggregate_keeps_its_call_transport() {
    matrix(
        "empty-aggregate-call",
        r#"
Marker :: struct {}
Callback :: #type (tag: int, state: Marker, tail: int) -> int;
Holder :: struct { callback: Callback; state: Marker; }
check :: no_inline (tag: int, state: Marker, tail: int) -> int { return tag * 10 + tail; }
invoke :: no_inline (holder: *Holder) -> int {
    return holder.callback(2, holder.state, 7);
}
empty_array :: no_inline (state: [0]u8, tail: int) -> int { return state.count + tail; }
main :: () -> s32 {
    holder := Holder.{callback=check};
    if invoke(*holder) != 27 return 1;
    if check(3, holder.state, 8) != 38 return 2;
    data: [0]u8;
    if empty_array(data, 45) != 45 return 3;
    return 0;
}
"#,
        true,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn typed_views_snapshots_and_context_preserve_aliases() {
    matrix(
        "aliasing",
        r#"
#add_context sample: int;
typed :: no_inline (a: *s32, b: *float32) -> s32 #no_context {
    old := a.*;
    b.* = 6;
    return a.* - old;
}
view :: no_inline (a: []u8, b: *u8) -> int #no_context {
    a[0] = 9;
    b.* = 6;
    return a[0];
}
borrow :: no_inline (a: [..]int, b: [..]int) -> int #no_context {
    a.count = 14;
    b.count = 15;
    return a.count;
}
update :: no_inline (p: *int) -> int {
    context.sample = 7;
    p.* = 9;
    return context.sample;
}
main :: () -> s32 {
    x: s32 = 1;
    if typed(*x, cast(*float32) *x) != 0x40bfffff return 1;
    buf := u8.[1,2];
    if view(buf, buf.data) != 6 || buf[0] != 6 return 2;
    array: [..]int;
    if borrow(array, array) != 15 || array.count != 15 return 3;
    if update(*context.sample) != 9 return 4;
    return 0;
}
"#,
        true,
        |wasm, _, out| result(wasm, &out, 0),
    );
}

#[test]
fn output_callback_preserves_stage_stream_and_guest_storage() {
    let source = r#"
#run { send := write_string; send("host", false); }
fresh :: () {
    current: u8 = #char "a";
    write_string(.{1, *current});
}
read_back :: () -> u8 {
    current: u8 = #char "q";
    write_string(.{1, *current});
    return current;
}
main :: () {
    x: u8 = #char "a";
    view: string = .{1, *x};
    write_string("");
    fresh();
    fresh();
    again := read_back();
    write_string(.{1, *again});
    send := write_string;
    send(view, false);
    write_string(view, true);
}
"#;
    let root = TestRoot::new("output-callback");
    for target in [HOST, "wasm64"] {
        let built = build(&root, target, true, source);
        super::assert_success(&built);
        assert_eq!(built.stdout, b"host", "{built:?}");
        let program = root.join(program(target));
        if target == HOST {
            let run = Command::new(program).output().unwrap();
            super::assert_success(&run);
            assert_eq!(run.stdout, b"aaqqa");
            assert_eq!(run.stderr, b"a");
        } else {
            // The import observes every write, including empty ones. Changes
            // to a writable guest buffer are visible to the next call.
            let script = concat!(
                include_str!("../../../jai_driver_test_support/src/native/wasm_browser.js"),
                r#"
const calls = [];
instantiateWasm64(require('fs').readFileSync(process.argv[1]), {
    canvas: { getContext() {} },
    debugBreak() { throw Error('unexpected trap'); },
    write(bytes, err) {
        calls.push([Buffer.from(bytes).toString(), err]);
        if (bytes.length) bytes[0]++;
    },
}).exports.main(0, 0n);
require('assert').deepStrictEqual(calls, [['', false], ['a', false], ['a', false], ['q', false], ['r', false], ['a', false], ['b', true]]);
"#
            );
            let run =
                Command::new(std::env::var_os("JAI_WASM_NODE").unwrap_or_else(|| "node".into()))
                    .args(["-e", script])
                    .arg(program)
                    .output()
                    .unwrap();
            super::assert_success(&run);
        }
    }
}

#[test]
fn release_guards_context_and_keeps_stores_through_formatter_aliases() {
    let source = r#"
#import "Basic";
report :: no_inline () -> int { return print("reading=%\n", 1.25); }
Tick :: struct { code: u8; }
step :: (b: *String_Builder, a: Any, data: *void) -> bool {
    if a.type != type_info(Tick) return false;
    if #compile_time append(b, "host");
    else append(b, (cast(*Tick) a.value_pointer).code);
    cursor := cast(*u8) data;
    cursor.* += 1;
    return true;
}
main :: () -> s32 {
    if report() != 13 return 1;
    context.print_style.default_format_float = .{trailing_width = 1};
    if report() != 12 return 2;
    context.print_style.default_format_float = .{decimal_separator_character = #char ","};
    if report() != 13 return 3;
    state: u8 = #char "A";
    view: string = .{1, *state};
    context.print_style.struct_printer = step;
    context.print_style.struct_printer_data = *state;
    print("%1%2%1%2%1\n", view, Tick.{#char ":"});
    write_string(view);
    if state!=#char "C" return 4;
    return 0;
}
"#;
    let root = TestRoot::new("folding-context");
    for target in [HOST, "wasm64"] {
        let built = build(&root, target, true, source);
        super::assert_success(&built);
        let program = root.join(program(target));
        let out = if target == HOST {
            Command::new(program).output().unwrap()
        } else {
            let script = concat!(
                include_str!("../../../jai_driver_test_support/src/native/wasm_browser.js"),
                r#"
process.exitCode = instantiateWasm64(require('fs').readFileSync(process.argv[1]), {
    canvas: { getContext() {} }, debugBreak() { throw Error('unexpected trap'); },
    write(bytes, err) { (err ? process.stderr : process.stdout).write(Buffer.from(bytes)); },
}).exports.main(0, 0n);
"#
            );
            Command::new(std::env::var_os("JAI_WASM_NODE").unwrap_or_else(|| "node".into()))
                .args(["-e", script])
                .arg(program)
                .output()
                .unwrap()
        };
        super::assert_success(&out);
        assert_eq!(
            out.stdout, b"reading=1.25\nreading=1.3\nreading=1,25\nA:B:C\nC",
            "{target}: {out:?}"
        );
        assert!(out.stderr.is_empty(), "{target}: {out:?}");
    }
}

#[test]
fn run_reads_physical_fields_and_modify_reads_only_active_reasons() {
    let root = TestRoot::new("ctfe-selected-fields");
    let source = r#"
Row :: struct { low: int; high: int; #overlay(low) alias: string = ---; }
make :: () -> Row { row: Row; row.low = -1; row.high = 0; return row; }
RESULT :: #run make();
Meters :: #type,distinct int;
measure :: () -> Meters { return cast(Meters) 43; }
DISTANCE :: #run measure();
accept :: (x: $T) -> T #modify {
    reason: string;
    reason.count = -1;
    return true, reason;
} { return x; }
probe :: () -> s32 { return cast(s32) (RESULT.low + cast(int) DISTANCE); }
#assert #run probe() == 42;
main :: () -> s32 { return accept(probe()); }
"#;
    let check = |source: &str| {
        fs::write(root.join("main.jai"), source).unwrap();
        super::jai(&root, &["check", "main.jai", "--no-color"])
    };
    super::assert_success(&check(source));
    let out = check(&source.replace("return true, reason", "return false, reason"));
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("descriptor count is negative"),
        "{out:?}"
    );
}

#[test]
fn run_checks_the_record_schema_even_for_an_empty_view() {
    let root = TestRoot::new("ctfe-empty-record-view");
    let source = r#"
Details :: struct { data: []int; }
Row :: struct { details: Details; }
make :: () -> []Row { rows: []Row; return rows; }
RESULT :: #run make();
#assert RESULT.count == 0;
main :: () {}
"#;
    fs::write(root.join("main.jai"), source).unwrap();
    let out = super::jai(&root, &["check", "main.jai", "--no-color"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("unsupported #run record field data"),
        "{out:?}"
    );
    fs::write(root.join("main.jai"), source.replace("[]int", "int")).unwrap();
    super::assert_success(&super::jai(&root, &["check", "main.jai", "--no-color"]));
}
