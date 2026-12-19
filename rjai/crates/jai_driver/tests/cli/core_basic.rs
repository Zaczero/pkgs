//! Public callers across the compiler-host, native and linear-memory ABIs.
use std::fs;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Output};

use jai_test_support::TestRoot;

fn ok(out: Output) -> Vec<u8> {
    assert!(
        out.status.success(),
        "{}\n{}\n{}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}
fn jai(root: &TestRoot, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .env("TZ", "America/New_York")
        .args(args)
        .args(["-quiet", "--no-color"])
        .output()
        .unwrap()
}
fn matrix(name: &str, src: &str) {
    let root = TestRoot::new(name);
    fs::write(root.join("app.jai"), src).unwrap();
    ok(jai(&root, &["check", "app.jai", "-target", "linux-arm64"]));
    for flags in [&[][..], &["-release"][..]] {
        let mut args = vec!["run", "app.jai"];
        args.extend_from_slice(flags);
        ok(jai(&root, &args));
        args[0] = "build";
        args.extend(["-target", "wasm64"]);
        ok(jai(&root, &args));
        let out = Command::new("wasmtime")
            .args([
                "run",
                "-W",
                "memory64,unknown-imports-trap",
                "--invoke",
                "main",
            ])
            .arg(root.join("app.wasm"))
            .args(["0", "0"])
            .output()
            .unwrap();
        assert_eq!(ok(out), b"0\n");
    }
}

#[test]
fn ctfe_foreign_read_of_temp_payload_preserves_page_allocator() {
    let root = TestRoot::new("ctfe-temp-page");
    fs::write(
        root.join("app.jai"),
        r#"#import "Basic"()(TEMP_ALLOCATOR_POISON_FREED_MEMORY = true);
#if OS == .WINDOWS {
    C :: #system_library "ucrtbase";
} else {
    C :: #system_library "c";
}
strlen :: (s: *u8) -> u64 #foreign C;

Counter :: struct {
    allocs: s64;
    frees: s64;
    deny: bool;
}

custom_alloc :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, data: *void) -> *void {
    c := cast(*Counter) data;
    if mode == .ALLOCATE && c.deny return null;
    if mode == .ALLOCATE c.allocs += 1;
    if mode == .FREE c.frees += 1;
    return default_allocator_proc(mode, size, old_size, old_memory, null);
}

bootstrap :: (arena: *Temporary_Storage, bytes: []u8) #no_context {
    set_initial_data(arena, bytes.count, bytes.data);
}

exercise :: () -> s64 {
    {
        auto_release_temp();
        p := cast(*u8) talloc(1048576);
        p.* = 0;
        if strlen(p) != 0 return 1;
    }

    base: [64]u8;
    arena: Temporary_Storage;
    c1, c2: Counter;
    arena.overflow_allocator = .{custom_alloc, *c1};
    bootstrap(*arena, base);
    if arena.original_data != base.data || arena.original_size != base.count return 9;
    c := context;
    c.temporary_storage = *arena;
    push_context c {
        storage := cast(*Temporary_Storage_Paged_Alloc) context.temporary_storage;
        first := cast(*u8) talloc(8);
        if !first || first + 16 != base.data + arena.current_page_bytes_occupied return 10;
        first.* = 42;
        base_mark := get_temporary_storage_mark();
        c1.deny = true;
        if talloc(128) || arena.overflow_pages || arena.data != base.data return 11;
        c1.deny = false;

        p1 := cast(*u8) talloc(128);
        if !p1 || c1.allocs != 1 || c1.frees != 0 return 2;
        if arena.overflow_pages.allocator.proc != custom_alloc || arena.overflow_pages.allocator.data != *c1 return 12;
        p1[0] = #char "a";
        p1[1] = #char "b";
        p1[2] = 0;
        if strlen(p1 + 1) != 1 return 3;

        page1_mark := get_temporary_storage_mark();
        tail1 := cast(*u8) talloc(16);
        tail1.* = 0x55;

        storage.overflow_allocator = .{custom_alloc, *c2};
        p2 := cast(*u8) talloc(20000);
        if !p2 || c2.allocs != 1 || c2.frees != 0 return 4;
        p2[0] = #char "x";
        p2[1] = #char "y";
        p2[2] = 0;
        if strlen(p2) != 2 return 5;

        set_temporary_storage_mark(page1_mark);
        if arena.overflow_pages != page1_mark.top_overflow_page || arena.data != p1 return 13;
        if c2.frees != 1 || c1.frees != 0 return 6;
        if tail1.* != 0xdd || p1[0] != #char "a" return 7;

        set_temporary_storage_mark(base_mark);
        if c1.frees != 1 || c2.frees != 1 return 8;
        if arena.data != base.data || arena.size != base.count || first.* != 42 return 14;
        deinit_temporary_storage();
        if context.temporary_storage || first.* != 0xdd || arena.data != base.data return 15;
    }
    return 0;
}

#assert #run exercise() == 0;
main :: () {
    assert(exercise() == 0);
}
"#,
    )
    .unwrap();
    ok(jai(&root, &["run", "app.jai"]));
    ok(jai(&root, &["run", "app.jai", "-release"]));

    // Deliberate native exposure of an allocation containing an Allocator must
    // still reject calling the exposed procedure value at compile time.
    fs::write(
        root.join("exposed.jai"),
        r#"#import "Basic";
#if OS == .WINDOWS {
    C :: #system_library "ucrtbase";
} else {
    C :: #system_library "c";
}
memchr :: (s: *void, c: s32, n: u64) -> *void #foreign C;
Holder :: struct {
    buf: [16]u8;
    owner: Allocator;
}
#run {
    h := New(Holder);
    h.owner = context.default_allocator;
    _ := memchr(h.buf.data, 0, 16);
    _ := h.owner.proc(.CAPS, 0, 0, null, h.owner.data);
}
main :: () {}
"#,
    )
    .unwrap();
    let out = jai(&root, &["check", "exposed.jai", "--no-color"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("does not name a Jai procedure at compile time"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn wasm_basic_eager_check_excludes_native_clocks() {
    let root = TestRoot::new("wasm-basic-eager");
    fs::write(root.join("app.jai"), r#"#import "Basic"; main :: () {}"#).unwrap();
    ok(jai(&root, &[
        "check", "app.jai", "-target", "wasm64", "-no_dce",
    ]));
}

#[test]
fn bool_reads_observe_truth_without_changing_copied_bytes() {
    matrix(
        "bool-bytes",
        r#"
Flag :: struct { flag: bool; }
Wrapped :: struct { items: [2]Flag; bits: [2]bool; }
FLAGS :: Wrapped.{.[.{true}, .{false}], .[true, false]};
forward :: no_inline (x: Wrapped) -> Wrapped #no_context { return x; }
echo_flag :: no_inline (x: Flag) -> Flag #no_context {return x;}
take_flag :: no_inline (x: Flag) -> u8 #no_context {
    p := cast(*u8) *x.flag;
    old := p.*;
    p.* = 0;
    return old;
}
observe :: no_inline (p: *bool) -> bool #no_context { return p.*; }
read :: (raw:u8) -> bool #no_context { return observe(cast(*bool) *raw); }
at :: (flags: []bool, i: int) -> bool #no_context { return flags[i] == true; }
exercise :: (raw:u8) -> bool #no_context {
    if !(read(raw) == true) || read(0) return false;
    if cast(u8) read(raw) != 1 return false;
    x := FLAGS;
    (cast(*u8) *x.items[0].flag).* = raw;
    (cast(*u8) *x.bits[1]).* = raw;
    if take_flag(x.items[0]) != raw || take_flag(echo_flag(x.items[0])) != raw return false;
    y := forward(x);
    if !y.items[0].flag || y.items[1].flag || !y.bits[0] || !y.bits[1] return false;
    if (cast(*u8)*y.items[0].flag).* != raw || (cast(*u8)*y.bits[1]).* != raw return false;
    if !at(y.bits, 1) return false;
    return cast,force(u8) cast,force(bool) raw == 1;
}
#assert #run exercise(2);
#assert #run read(255);
identity :: (x: $T) -> T #modify {
    raw: u8 = 2;
    return (cast(*bool) *raw).*;
} { return x; }
main :: () -> s32 { if !exercise(identity(cast(u8) 2)) return 1; return 0; }
"#,
    );
}

#[test]
fn preload_memcmp_compares_overlapping_unsigned_ranges() {
    matrix(
        "preload-memcmp",
        r#"
compare :: (a: *void, b: *void, count: s64) -> s16 #c_call {
    return memcmp(a, b, count);
}
exercise :: () -> bool #no_context {
    a, b: [514]u8;
    a[512] = 255;
    b[512] = 1;
    b[513] = 255;
    if compare(a.data, b.data, 512) != 0 return false;
    if compare(a.data, b.data, 514) <= 0 || compare(b.data, a.data, 514) >= 0 return false;
    if compare(a.data, a.data + 1, 512) >= 0 return false;
    if memcmp(null, null, 0) != 0 || memcmp(null, null, -1) != 0 return false;
    return true;
}
#assert #run exercise();
main :: () -> s32 { if !exercise() return 1; return 0; }
"#,
    );
}

#[test]
fn direct_entry_memcmp_links_without_a_c_runtime() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("direct-memcmp");
    // Direct entry bypasses C startup, not the hosted allocator's libc imports.
    // Select a freestanding provider so no unrelated call can supply memcmp.
    fs::create_dir(root.join("provider")).unwrap();
    fs::write(
        root.join("provider/Runtime_Support.jai"),
        include_bytes!("../fixtures/coff_efi_runtime_support.jai"),
    )
    .unwrap();
    fs::write(
        root.join("build.jai"),
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.entry_point_name = "worker";
    options.import_path = .["provider"];
    options.additional_linker_arguments = .["-eworker"];
    options.output_executable_name = "image";
    set_build_options(options, w);
    add_build_string(#string END
#program_export
worker :: (a: *void, b: *void, n: s64) -> s16 #c_call { return memcmp(a, b, n); }
END
    , w);
}
"##,
    )
    .unwrap();
    ok(jai(&root, &["build", "build.jai"]));
    let bytes = fs::read(root.join("image")).unwrap();
    let image = object::File::parse(&*bytes).unwrap();
    assert_eq!(
        image.entry(),
        image.symbol_by_name("worker").unwrap().address()
    );
    assert!(image.symbol_by_name("memcmp").is_none());
    assert!(image.imports().unwrap().is_empty());
}

#[test]
fn basic_memcmp_keeps_posix_abi_and_user_overload_ambiguity() {
    let root = TestRoot::new("basic-memcmp");
    fs::write(
        root.join("app.jai"),
        r#"
#import "Basic";
POSIX :: #import "POSIX";
using POSIX;
exercise :: () -> bool {
    a, b: [3]u8;
    a[2] = 255;
    small: u8 = 3;
    medium: u16 = 3;
    large: u32 = 3;
    signed_count: s32 = 3;
    if memcmp(a.data, b.data, signed_count) <= 0 || memcmp(a.data, b.data, 3) <= 0 return false;
    jai_count: s64 = 3;
    order := memcmp(a.data, b.data, small);
    if type_of(order) != s16 || order <= 0 return false;
    if memcmp(a.data, b.data, medium) <= 0 || memcmp(b.data, a.data, large) >= 0 return false;
    if memcmp(a.data, b.data, jai_count) <= 0 || memcmp(null, null, 0) != 0 return false;
    if Basic.memcmp(b.data, a.data, jai_count) >= 0 return false;
    return true;
}
#assert #run exercise();
main :: () -> s32 {
    if !exercise() return 1;
    a, b: [3]u8;
    a[2] = 255;
    count: POSIX.size_t = 3;
    c_order := memcmp(a.data, b.data, count);
    if type_of(c_order) != s32 || c_order <= 0 return 2;
    c_compare: #type (*void, *void, u64) -> s32 #c_call = POSIX.memcmp;
    if c_compare(b.data, a.data, count) >= 0 return 3;
    if POSIX.memcmp(a.data, b.data, count) <= 0 return 4;
    return 0;
}
"#,
    )
    .unwrap();
    ok(jai(&root, &["run", "app.jai"]));

    fs::write(
        root.join("app.jai"),
        r#"
probe :: (a: *void, b: *void, count: s64) -> s16 { return 1; }
probe :: (a: *void, b: *void, count: u64) -> s32 { return 0; }
main :: () -> s32 {
    a, b: [3]u8;
    count: u8 = 3;
    return probe(a.data, b.data, count);
}
"#,
    )
    .unwrap();
    let output = jai(&root, &["check", "app.jai"]);
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && error.contains("call is ambiguous"),
        "{error}"
    );
}

#[test]
fn preload_byte_transfers_preserve_partial_records_and_basic_results() {
    matrix(
        "preload-bytes",
        r#"
copy :: (dest: *u8, source: *u8, size: s64) #c_call { memcpy(dest, source, size); }
transfer :: () -> bool #no_context {
    values: [1025] u8;
    memset(values.data + 1, 73, 511);
    copy(values.data + 513, values.data + 1, 511);
    if values[0] != 0 || values[512] != 0 || values[513] != 73 || values[1023] != 73 || values[1024] != 0 return false;
    memset(null, 0, -1);
    memcpy(null, null, 0);
    Memory :: #import "Memory";
    Memory.copy(null, null, 0);
    Memory.copy(null, null, -1);
    // Shift by a single byte both ways. A forward-only transfer smears
    // the first byte; a backward-only transfer smears the last.
    values[1] = 23;
    Memory.copy(values.data + 2, values.data + 1, 511);
    if values[2] != 23 || values[3] != 73 || values[512] != 73 return false;
    Memory.copy(values.data + 1, values.data + 2, 511);
    if values[1] != 23 || values[2] != 73 || values[511] != 73 return false;
    Record :: struct { flag: u8; address: *u8; }
    original: Record = ---;
    original.address = *values[17];
    copied: Record;
    memcpy(*copied, *original, size_of(Record));
    copied.address.* = 9;
    return values[17] == 9;
}
#assert #run transfer();
main :: () -> s32 {
    if !transfer() return 1;
    B :: #import "Basic";
    src, dst: u8;
    if B.memset(*src, 298, 1) != *src return 2;
    if B.memcpy(*dst, *src, 1) != *dst || dst != 42 return 3;
    return 0;
}
"#,
    );
}

#[test]
fn native_checks_report_the_operation_line_without_dwarf() {
    let root = TestRoot::new("native-check-positions");
    for (expression, message, status) in [
        ("items[i]", "array index", 1),
        ("p.*", "null pointer dereference", 1),
        ("cast(u8) i", "cast bounds check failed", 1),
        ("(i + 9223372036854775807)", "arithmetic overflow", 0),
    ] {
        let source = format!(
            r#"#import "Basic";
probe :: (i: int, p: *int) -> int #no_debug {{
    items: [3]int;
    return 0 +
        {expression};
}}
main :: () {{ print("%\n", probe(300, null)); }}
"#
        );
        fs::write(root.join("app.jai"), &source).unwrap();
        let output = jai(&root, &["run", "app.jai"]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(status), "{error}");
        assert!(
            error.contains(message) && error.contains("app.jai:5"),
            "{error}"
        );
    }
}

#[test]
fn run_can_return_a_callback_before_the_first_context_call() {
    let root = TestRoot::new("cold-callback");
    let source = r#"add :: (x: int, n: int) -> int { return x+n; }
Alias :: #type (int, int) -> int;
f :: #run (cast(Alias) add);
#assert #run f(3, 4) == 7;
main :: () {}
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    ok(jai(&root, &["check", "-j", "1", "app.jai"]));
}

#[test]
fn run_type_probes_check_results_without_activating_values() {
    let root = TestRoot::new("run-type-probes");
    let source = r#"
hits:int;
test :: () -> bool { hits += 1; return true; }
pair :: () -> bool, int { hits += 2; return true, 29; }
width :: () -> int { hits += 4; return 3; }
array :: ($n:int) -> [n]u8 { a:[n]u8; return a; }
read :: (value:bool = #run test()) -> bool { hits += 32; return value; }
nested :: (value:bool = read()) -> bool { hits += 64; return value; }
Packet :: struct { MARKER :: cast(u16) 37; bytes: [3]u8; }
packet_type :: () -> Type { hits += 16; return Packet; }
probe :: (flag:bool) -> bool {
    x := false && ((#run test()) == true);
    skipped := false && nested();
    invocation :: #code (read());
    inserted := true || (#insert invocation);
    y :: false && (array(#run width()).count == 3);
    source :: #code (ifx flag then { first, second := #run pair(); first && second == 29; } else false);
    #assert source.type == bool;
    sized :: #code array(#run width());
    #assert sized.type == [3]u8;
    dormant :: #code (#run read());
    explicit :: #code (#run read(#run test()));
    #assert dormant.type == bool && explicit.type == bool;
    identity :: #code (#run packet_type());
    member :: #code ((cast(Type) (#run packet_type())).MARKER);
    #assert identity.type == Type && member.type == u16;
    return !x && !y && !skipped && inserted && hits == 24;
}
#assert #run probe(true);
main :: () {}
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    ok(jai(&root, &["check", "app.jai"]));
}

#[test]
fn callback_result_uses_the_selected_factory_interface() {
    let root = TestRoot::new("callback-result");
    let source = r#"#import "Basic";
Callback :: #type (x: int, step: int = -1) -> int;
Other :: #type (x: int, delta: int = 4) -> int;
add :: (x: int, amount := 7) -> int { return x + amount; }
get :: () -> Callback { return add; }
Factory :: #type () -> Other;
K : Factory : get;
T : Callback : add;
Box :: struct { n: int; }
operator+ :: (a: Box, b: Box) -> Callback { return add; }
pair :: () -> Callback, int, Other { return add, 1, add; }
make :: ($bias: int) -> #type (x: int, n: int = bias) -> int { return add; }
apply :: ($f: () -> Other) -> int { return f()(3); }
recipe :: () -> int { print("unused\n"); return 0; }
lazy :: () -> #type (x: int, n: int = #run recipe()) -> int { return add; }
unused :: () -> Other { print("unused factory\n"); return add; }
pick :: (value := (#run unused())(3, delta = 4)) -> int { return value; }
main :: () -> s32 {
    f := get();
    if f(3) != 2 || get()(3, step = 5) != 8 || add(3) != 10 return 1;
    left, _, right := pair();
    if left(3) != 2 || right(3) != 7 return 2;
    factory: () -> Other = get;
    if factory()(3) != 7 || apply(get) != 7 return 3;
    if make(6)(3) != 9 || make(8)(3) != 11 return 4;
    bias :: 12;
    local: () -> #type (x: int, n: int = bias) -> int = get;
    if local()(3) != 15 || lazy()(3, 1) != 4 return 5;
    anon := () -> Other { return add; };
    if anon()(3) != 7 return 6;
    box: Box;
    sum := box + box;
    if sum(3) != 2 || sum(3, step = 5) != 8 return 7;
    if K()(3) != 7 || T(3) != 2 || T(3, step = 5) != 8 return 8;
    L : Factory : get;
    C : Callback : add;
    if L()(3) != 7 || L()(3, delta = 5) != 8 || C(3) != 2 return 9;
    detached :: #run (L()(3) + C(3, step = 6));
    if detached != 16 return 10;
    if (cast(Callback) add)(3) != 2 || (cast(Factory) get)()(3) != 7 return 11;
    inferred :: add;
    if inferred(3) != 10 || inferred(3, amount = 5) != 8 return 12;
    delayed : () -> #type (x: int, n: int = #run recipe()) -> (int) : get;
    if delayed()(3, n = 1) != 4 return 13;
    retained := #run get();
    if retained(3) != 2 || retained(3, step = 5) != 8 return 14;
    a, _, b := #run pair();
    if a(3) != 2 || b(3) != 7 return 15;
    bound :: #run make(6);
    again :: #run make(8);
    if again(3) != 11 || bound(3) != 9 return 16;
    selected := #run K();
    if selected(3, delta = 2) != 5 || selected(3) != 7 return 17;
    quiet := #run lazy();
    if quiet(3, n = 1) != 4 return 18;
    Store :: struct { callback := #run get(); }
    store: Store;
    if store.callback(3) != 2 return 19;
    store.callback = (value: int, n: int = 88) -> int { return 100 + value + n; };
    using store;
    copy := callback;
    if copy(3, step = 5) != 108 || callback(3) != 102 return 20;
    casted := #run (cast(Other) add);
    if casted(3) != 7 return 21;
    bare :: #run add;
    if bare(3) != 10 || bare(3, amount=4) != 7 return 22;
    source :: #code pair();
    first, _, third := #run (#insert source);
    if first(3) != 2 || third(3, delta=5) != 8 return 23;
    if pick(42) != 42 return 24;
    return 0;
}
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    assert!(ok(jai(&root, &["run", "app.jai"])).is_empty());
}

#[test]
fn callback_result_respects_explicit_erasure() {
    let root = TestRoot::new("callback-result-erased");
    for (binding, call, message) in [
        ("", "T(3, amount = 5)", "unknown argument `amount`"),
        ("", "K()(3, step = 5)", "unknown argument `step`"),
        (
            "f : Callback : add;",
            "f(3, amount = 5)",
            "unknown argument `amount`",
        ),
        (
            "f : Factory : get;",
            "f()(3, step = 5)",
            "unknown argument `step`",
        ),
        ("f : Pair : add;", "f(3)", "missing argument 2"),
        ("f : Pair : #run get();", "f(3)", "missing argument 2"),
        ("f := #run erased();", "f(3)", "missing argument 2"),
        ("f := #run hidden();", "f(3)", "missing argument 2"),
        ("", "(cast(Pair) add)(3)", "missing argument 2"),
        (
            "",
            "(cast(Callback) add)(3, amount = 5)",
            "unknown argument `amount`",
        ),
        (
            "",
            "(cast(Factory) get)()(3, step = 5)",
            "unknown argument `step`",
        ),
        (
            "f: (int, int) -> int = get();",
            "f(3)",
            "missing argument 2",
        ),
        (
            "f := get();",
            "f(3, amount = 5)",
            "unknown argument `amount`",
        ),
    ] {
        let source = format!(
            r#"
Callback :: #type (x: int, step: int = -1) -> int;
add :: (x: int, amount := 7) -> int {{ return x + amount; }}
get :: () -> Callback {{ return add; }}
Pair :: #type (int, int) -> int;
erased :: () -> Pair {{ return add; }}
hidden : () -> (Pair) : get;
Other :: #type (x: int, delta: int = 4) -> int;
Factory :: #type () -> Other;
K : Factory : get;
T : Callback : add;
main :: () {{ {binding} y := {call}; }}
"#
        );
        fs::write(root.join("app.jai"), source).unwrap();
        let out = jai(&root, &["check", "app.jai"]);
        let error = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{error}");
        assert!(error.contains(message), "{error}");
    }
}

#[test]
fn callback_recipe_follows_modify_input_and_selected_bindings() {
    let root = TestRoot::new("modify-callback-owner");
    let source = r#"#import "Basic";
recipe :: () -> s32 { print("recipe\n"); return 8; }
impl :: (p: s32 = 99) -> s32 { return p; }
amount :: 99;
apply :: ($amount: s32, $f: (x: s32 = #run recipe() + amount) -> s32) -> s32
#modify { if f() != 8 + amount return false; if amount == 5 amount = 6; return true; }
{ return f(); }
main :: () -> s32 {
    if apply(6, impl) != 14 || apply(7, impl) != 15 || apply(6, impl) != 14 return 1;
    if apply(5, impl) != 14 return 2;
    return 0;
}
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    assert_eq!(
        ok(jai(&root, &["run", "app.jai"])),
        b"recipe\nrecipe\nrecipe\n"
    );
}

#[test]
fn inferred_parameter_defers_callback_recipe_until_omission() {
    let root = TestRoot::new("inferred-callback-default");
    let source = r#"#import "Basic";
recipe :: () -> s32 { print("recipe\n"); return 8; }
impl :: (p: s32) -> s32 { return p; }
apply :: ($amount: s32, f: (n: s32 = amount) -> s32, value := f()) -> s32 #expand { return value; }
override :: (f: (n: s32 = #run recipe()) -> s32, value := f()) -> s32 #expand { return value; }
main :: () -> s32 {
    if apply(6, impl) != 6 || apply(7, impl) != 7 return 1;
    if override(impl, 4) != 4 return 2;
    return 0;
}
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    assert!(ok(jai(&root, &["run", "app.jai"])).is_empty());
}

#[test]
fn signature_only_calls_skip_recipes_through_insertions_and_queries() {
    let root = TestRoot::new("signature-only-calls");
    let source = r#"#import "Basic";
recipe :: () -> s32 { print("recipe\n"); return 8; }
inner :: (n: s32 = #run recipe()) -> s32 { return n; }
expanded :: () -> s32 #expand { return #run recipe(); }
q :: #code inner();
outer :: (arg := #insert q) -> s32 { return arg; }
text :: (arg := #insert "expanded()") -> s32 { return arg; }
query :: (f: (n: s32 = #run recipe()) -> s32) -> s32 {
    a: type_of(f());
    b: type_of(expanded());
    return a + b;
}
main :: () -> s32 { return outer(0) + text(0) + query(inner); }
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    assert!(ok(jai(&root, &["run", "app.jai"])).is_empty());
}

#[test]
fn inferred_defaults_check_run_types_without_activating_recipes() {
    let root = TestRoot::new("inferred-run-type");
    let source = r##"#import "Basic";
recipe :: () -> s32 { print("recipe\n"); return 8; }
inner :: (n: s32 = #run recipe()) -> s32 { return n; }
result :: () -> (r := inner()) { return 7; }
direct :: (arg := #run recipe()) -> s32 { return arg; }
inserted :: (arg := #insert "#run recipe()") -> s32 { return arg; }
main :: () -> s32 { return result() - 7 + direct(0) + inserted(0); }
"##;
    fs::write(root.join("app.jai"), source).unwrap();
    assert!(ok(jai(&root, &["run", "app.jai"])).is_empty());

    let live = source.replace("direct(0) + inserted(0)", "direct() + inserted() - 16");
    fs::write(root.join("app.jai"), live).unwrap();
    assert_eq!(ok(jai(&root, &["run", "app.jai"])), b"recipe\nrecipe\n");
}

#[test]
fn callback_recipe_runs_once_per_selected_expansion_signature() {
    let root = TestRoot::new("inline-callback-owner");
    let source = r#"#import "Basic";
recipe :: () -> s32 { print("recipe\n"); return 8; }
impl :: (p: s32 = 99) -> s32 { return p; }
apply :: ($amount: s32, f: (x: s32 = #run recipe() + amount) -> s32) -> s32 #expand { return f(); }
result :: (f: (x: s32 = #run recipe()) -> s32) -> (v: s32 = f()) #expand { return; }
explicit :: (f: (x: s32 = #run recipe()) -> s32) -> s32 #expand { return f(4); }
main :: () -> s32 {
    if apply(6, impl) != 14 || apply(7, impl) != 15 || apply(6, impl) != 14 return 1;
    if result(impl) != 8 || result(impl) != 8 || explicit(impl) != 4 return 2;
    return 0;
}
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    assert_eq!(
        ok(jai(&root, &["run", "app.jai"])),
        b"recipe\nrecipe\nrecipe\n"
    );
}

#[test]
fn ctfe_inline_notes_distinguish_invocations_from_the_same_file() {
    let root = TestRoot::new("inline-ancestry");
    let source = r#"leaf :: (p: *int) -> int #expand { return p.*; }
read :: (arg: *int) -> int #expand { return leaf(arg); }
probe :: () -> int {
    ok := 7;
    first := read(*ok);
    return read(null);
}
observed :: #run probe();
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    let out = jai(&root, &["check", "app.jai", "--diagnostics-jsonl-v1"]);
    assert_eq!(out.status.code(), Some(1));
    let sites: Vec<_> = std::str::from_utf8(&out.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            if row["record_type"] != "diagnostic" || row["message"] != "expanded here" {
                return None;
            }
            let span = &row["range"];
            Some(
                &source[span["start"].as_u64().unwrap() as usize
                    ..span["end"].as_u64().unwrap() as usize],
            )
        })
        .collect();
    assert_eq!(sites, ["leaf(arg)", "read(null)"]);

    // A failing written argument has not entered the expansion yet.
    let source = "read :: (n: int) -> int #expand { return n; }\nprobe :: () -> int { p: *int; return read(p.*); }\nobserved :: #run probe();";
    fs::write(root.join("app.jai"), source).unwrap();
    let out = jai(&root, &["check", "app.jai"]);
    let text = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{text}");
    assert!(
        text.contains("Null pointer check failed") && !text.contains("expanded here"),
        "{text}"
    );
}

#[test]
fn ctfe_assertion_keeps_outer_expansion_and_insertion() {
    let root = TestRoot::new("ctfe-assertion-ancestry");
    let source = r#"#import "Basic";
validate :: (value: int) #expand {
    assert(value != 0);
}
probe :: inline (n: int) {
    #insert "validate(n);";
}
#run probe(0);
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    let output = jai(&root, &["check", "app.jai"]);
    let text = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{text}");
    let mut lines = text.lines();
    for suffix in [
        "app.jai:3,5: Error: assertion failed",
        ":1,1: Note: expanded here",
        "app.jai:6,5: Note: inserted here",
        "app.jai:8,1: Note: called `probe` while evaluating this `#run`",
    ] {
        assert!(lines.any(|line| line.ends_with(suffix)), "{text}");
    }
    assert_eq!(text.matches("Note:").count(), 3, "{text}");
}

#[test]
fn ctfe_fault_after_output_reports_only_live_callers_in_both_formats() {
    let root = TestRoot::new("ctfe-fault-positions");
    let (library, _) = include_str!("../fixtures/pointer_iteration.jai")
        .split_once("observed ::")
        .unwrap();
    let library = library.replace("return *it.value;", "copy := it.*; return *copy.value;");
    fs::write(root.join("probe.jai"), &library).unwrap();
    let source = r#"#import "Basic";
#load "probe.jai";
run_probe :: () -> s32 {
    print("before fault\n");
    return probe();
}
observed :: #run run_probe();
"#;
    fs::write(root.join("app.jai"), source).unwrap();
    let output = jai(&root, &["check", "app.jai"]);
    let text = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{text}");
    assert_eq!(output.stdout, b"before fault\n");
    assert!(text.contains("probe.jai:9,5"), "{text}");
    assert!(
        text.contains("Note: called `probe` here") && text.contains("app.jai:5,12"),
        "{text}"
    );
    assert!(
        text.contains("Note: called `run_probe` while evaluating this `#run`")
            && text.contains("app.jai:7,13"),
        "{text}"
    );
    assert!(!text.contains("called `find`"));

    let output = jai(&root, &["check", "app.jai", "--diagnostics-jsonl-v1"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stderr, b"before fault\n");
    let records: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut diagnostics = records
        .iter()
        .filter(|row| row["record_type"] == "diagnostic");
    let warning = diagnostics.next().expect("missing escape warning");
    assert_eq!(warning["code"], "return_local_address");
    assert_eq!(warning["severity"], "warning");
    assert_eq!(warning["group"], 0);
    let help = diagnostics.next().expect("missing escape advice");
    assert_eq!(help["severity"], "help");
    assert_eq!(help["group"], warning["group"]);
    for (role, message, bytes, snippet) in [
        (
            "primary",
            "a memory reference names expired storage",
            library.as_str(),
            "value.* += 22;",
        ),
        ("related", "called `probe` here", source, "probe()"),
        (
            "related",
            "called `run_probe` while evaluating this `#run`",
            source,
            "#run run_probe()",
        ),
    ] {
        let row = diagnostics.next().expect("missing diagnostic");
        assert_eq!(row["role"], role);
        assert_eq!(row["group"], 1);
        assert_eq!(row["message"], message);
        let file = records
            .iter()
            .find(|f| f["reference"] == row["source_ref"])
            .unwrap();
        assert_eq!(file["bytes"], serde_json::json!(bytes.as_bytes()));
        let span = &row["range"];
        let start = span["start"].as_u64().unwrap() as usize;
        let end = span["end"].as_u64().unwrap() as usize;
        assert_eq!(&bytes[start..end], snippet, "{row}");
    }
    assert!(diagnostics.next().is_none());
}

#[test]
fn ctfe_branches_observe_their_predicate_and_nested_comparisons() {
    let root = TestRoot::new("ctfe-predicate");
    for (statement, expected) in [
        ("if flag return;", "flag"),
        ("while flag return;", "flag"),
        ("if flag && true return;", "flag"),
        ("if ready && flag return;", "ready && flag"),
        ("if (n == 0) == false return;", "(n == 0)"),
    ] {
        let source =
            format!("#run {{ ready := true; n: int = ---; flag: bool = ---; {statement} }}");
        fs::write(root.join("app.jai"), &source).unwrap();
        let output = jai(&root, &["check", "app.jai", "--diagnostics-jsonl-v1"]);
        assert_eq!(output.status.code(), Some(1));
        let primary = serde_json::Deserializer::from_slice(&output.stdout)
            .into_iter::<serde_json::Value>()
            .map(Result::unwrap)
            .find(|row| row["role"] == "primary")
            .unwrap();
        assert_eq!(primary["message"], "read of memory that is not initialized");
        let span = &primary["range"];
        let start = span["start"].as_u64().unwrap() as usize;
        let end = span["end"].as_u64().unwrap() as usize;
        assert_eq!(&source[start..end], expected, "{source}: {primary}");
    }
}

#[test]
fn ctfe_mutual_recursion_keeps_both_ends_and_counts_only_complete_cycles() {
    let root = TestRoot::new("ctfe-mutual-recursion");
    let source = "a :: (n:int,p:*int)->int { if n == 0 return p.*; return b(n-1,p); }
b :: (n:int,p:*int)->int { return a(n-1,p); }
result :: #run a(1000,null);
main :: () {}";
    fs::write(root.join("app.jai"), source).unwrap();
    let messages = [
        "called `a` here",
        "called `b` here (996 calls omitted: 498 × this 2-call sequence)",
        "called `a` here",
        "called `b` here",
        "called `a` while evaluating this `#run`",
    ];
    let output = jai(&root, &["check", "app.jai"]);
    assert_eq!(output.status.code(), Some(1));
    let text = String::from_utf8(output.stderr).unwrap();
    let notes: Vec<_> = text
        .lines()
        .filter_map(|line| line.split_once("Note: ").map(|(_, note)| note))
        .collect();
    assert_eq!(notes, messages);

    let output = jai(&root, &["check", "app.jai", "--diagnostics-jsonl-v1"]);
    assert_eq!(output.status.code(), Some(1));
    let mut notes = serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter::<serde_json::Value>()
        .map(Result::unwrap)
        .filter(|row| row["role"] == "related");
    let a = "a(n-1,p)";
    let b = "b(n-1,p)";
    for (message, snippet) in messages.into_iter().zip([a, b, a, b, "#run a(1000,null)"]) {
        let note = notes.next().unwrap();
        assert_eq!(note["message"], message);
        let span = &note["range"];
        let start = span["start"].as_u64().unwrap() as usize;
        let end = span["end"].as_u64().unwrap() as usize;
        assert_eq!(&source[start..end], snippet);
    }
    assert!(notes.next().is_none());
}

#[test]
fn ctfe_identical_call_text_at_another_site_breaks_the_cycle() {
    let root = TestRoot::new("ctfe-interrupted-recursion");
    let source = "a :: (n:int,p:*int)->int { if n == 0 return p.*; return b(n-1,p); }
b :: (n:int,p:*int)->int {
    if n == 5 return a(n-1,p);
    return a(n-1,p);
}
result :: #run a(10,null);
main :: () {}";
    fs::write(root.join("app.jai"), source).unwrap();
    let output = jai(&root, &["check", "app.jai"]);
    assert_eq!(output.status.code(), Some(1));
    let text = String::from_utf8(output.stderr).unwrap();
    // Two pairs on either side of the distinct call, not five identical pairs.
    assert_eq!(text.matches("Note: called `a` here").count(), 5, "{text}");
    assert!(
        text.contains("app.jai:3,22: Note: called `a` here"),
        "{text}"
    );
    assert!(!text.contains("calls omitted"), "{text}");
}

#[test]
fn ctfe_diagnostics_count_recursive_calls_and_hide_return_storage_offsets() {
    let root = TestRoot::new("ctfe-recursion");
    fs::write(root.join("app.jai"), "step :: (n: int, p: *int) -> int { if n == 0 return p.*; return step(n - 1, p); } result :: #run step(3, null);").unwrap();
    let output = jai(&root, &["check", "app.jai"]);
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("called `step` here (3 consecutive calls)"),
        "{error}"
    );
    fs::write(
        root.join("app.jai"),
        "probe :: () -> int { n: int = ---; return n; } result :: #run probe();",
    )
    .unwrap();
    let output = jai(&root, &["check", "app.jai"]);
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("#run result 1: read of memory that is not initialized"),
        "{error}"
    );
    assert!(!error.contains("representation payload"));
}

#[test]
fn preload_byte_operations_preserve_initialization_and_storage_lifetimes() {
    let root = TestRoot::new("preload-byte-facts");
    for (source, fault) in [
        (
            r#"
#run {
    src: [2]u8 = ---;
    src[0] = 9;
    if memcmp(src.data, src.data, 2) != 0 return;
}
"#,
            "read of memory that is not initialized",
        ),
        (
            r#"
expire :: () -> *u8 { value: u8; return *value; }
#run {
    stale := expire();
    if memcmp(stale, stale, 1) != 0 return;
}
"#,
            "expired storage",
        ),
        (
            r#"
#run {
    src: [2]u8 = ---;
    dst: [2]u8;
    src[0] = 9;
    memcpy(dst.data, src.data, 2);
    if dst[1] == 3 return;
}
"#,
            "read of memory that is not initialized",
        ),
        (
            r#"
expire :: () -> *u8 { value: u8; return *value; }
#run {
    stale := expire();
    p: *u8;
    memcpy(*p, *stale, size_of(*u8));
    p.* = 4;
}
"#,
            "expired storage",
        ),
    ] {
        fs::write(root.join("app.jai"), source).unwrap();
        let output = jai(&root, &["check", "app.jai"]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success() && error.contains(fault), "{error}");
    }
}

#[test]
fn remap_context_matches_primitives_by_representation_across_descriptors() {
    matrix(
        "remap-context-primitives",
        r#"
R :: #import "Remap_Context";
#add_context scale: float;
#add_context enabled: bool;
#add_context title: string;
#add_context kind: Type;
#add_context payload: *void;
#add_context rejected: float = 7.0;
Source :: struct {
    base: Context_Base;
    scale: float;
    enabled: bool;
    title: string;
    kind: Type;
    payload: *void;
    rejected: s32;
}
probe :: () -> s32 {
    // Give the source image its own primitive descriptors, without changing
    // canonical reflection data or taking the descriptor identity shortcut.
    source := (cast(*Type_Info_Struct) type_info(Source)).*;
    fields: [7]Type_Info_Struct_Member;
    primitives: [7]Type_Info;
    opaque := (cast(*Type_Info_Pointer) type_info(*void)).*;
    pointee := opaque.pointer_to.*;
    opaque.pointer_to = *pointee;
    for member, i: source.members {
        fields[i] = member;
        if member.name == "payload" fields[i].type = *opaque;
        else if member.name != "base" && member.name != "rejected" {
            primitives[i] = member.type.*;
            fields[i].type = *primitives[i];
        }
    }
    source.members = fields;
    #assert size_of(Source) <= size_of(#Context);
    storage: #Context;
    src := cast(*Source) *storage;
    src.base = (cast(*Context_Base) *context).*;
    src.base.context_info = *source;
    src.scale = 2.5;
    src.enabled = true;
    src.title = "host";
    src.kind = s32;
    src.payload = *storage;
    src.rejected = 99;
    push_context storage {
        result := R.remap_context();
        if result.rejected != 7.0 return 1;
        if result.scale != 2.5 return 2;
        if !result.enabled return 3;
        if result.title != "host" return 4;
        if result.kind != s32 return 5;
        if result.payload != *storage return 6;
    }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn remap_context_defaults_wide_enums_without_descriptor_identity() {
    matrix(
        "remap-context-wide-enum",
        r#"
R :: #import "Remap_Context";
Guest :: struct { Mode :: enum u128 { ITEM :: 0x10000000000000007; DEFAULT :: 0; } }
// Corresponding enums have exactly the same reflected member names and low words.
// DEFAULT is represented by the same zero in each image.
Wide_Host :: struct { Mode :: enum u128 { ITEM :: 0x20000000000000007; DEFAULT :: 0; } }
Narrow :: enum u64 { ITEM :: 7; DEFAULT :: 0; }
#add_context mode: Guest.Mode = .DEFAULT;
#add_context narrow: Narrow = .DEFAULT;

probe :: () -> s32 {
    c := context;
    c.mode = Guest.Mode.ITEM;
    c.narrow = Narrow.ITEM;
    target := cast(*Type_Info_Struct) type_info(#Context);
    wide := cast(*Type_Info_Enum) type_info(Wide_Host.Mode);
    guest := cast(*Type_Info_Enum) type_info(Guest.Mode);
    if wide == guest || wide.name != guest.name || wide.names.count != 2 || guest.names.count != 2 || wide.values.count != 2 || guest.values.count != 2 return 11;
    for name,i: wide.names if name != guest.names[i] || wide.values[i] != guest.values[i] return 12;
    if cast(u128) Wide_Host.Mode.ITEM == cast(u128) Guest.Mode.ITEM return 13;
    source := target.*;
    fields: [32]Type_Info_Struct_Member;
    if source.members.count > fields.count return 14;
    narrow := (cast(*Type_Info_Enum) type_info(Narrow)).*;
    for member,i: source.members {
        fields[i] = member;
        if member.name == "mode" fields[i].type = wide;
        if member.name == "narrow" fields[i].type = *narrow;
    }
    push_context c {
        same := R.remap_context();
        if same.mode != Guest.Mode.ITEM || same.narrow != Narrow.ITEM return 15;
    }
    source.members.data = fields.data;
    c.context_info = *source;
    (cast(*Wide_Host.Mode) *c.mode).* = Wide_Host.Mode.ITEM;
    push_context c {
        mapped := R.remap_context();
        if mapped.narrow != Narrow.ITEM return 16;
        if cast(u128) mapped.mode == cast(u128) Wide_Host.Mode.ITEM return 1;
        if mapped.mode != Guest.Mode.DEFAULT return 17;
    }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

const CORE: &str = r#"
#import "Basic";
R :: #import "Remap_Context"(false);
#assert size_of(Log_Level)==1 && size_of(Log_Flags)==4 && size_of(Allocator_Mode)==8;
#assert size_of(Operating_System_Tag)==4 && size_of(CPU_Tag)==4 && size_of(Context_Base)==96;
#assert cast(int)Allocator_Mode.STARTUP==3 && cast(int)Allocator_Mode.CAPS==10;
#assert cast(int)Log_Level.VERY_VERBOSE==2 && cast(int)Log_Flags.VERBOSE_ONLY==16 && cast(int)Log_Flags.TOPIC_ONLY==64;
#assert cast(int)Operating_System_Tag.WASM==11 && cast(int)CPU_Tag.X64==3;
Wide :: struct { a:u8 #align 64; }
Body :: struct { slots:[..]int; out:String_Builder; }
Payload :: union { bits:u64; view:string; }
#add_context portable: s64;
#add_context target_only: s32=71;
Source :: struct { base: Context_Base; source_only: s32; portable: s64; }
calls:int;
hook :: (loc:Source_Code_Location,text:string)->bool {
    if context.handling_assertion_failure && text=="test" && loc.line_number!=0 calls+=1;
    assert(false,"nested"); return false;
}
probe :: ()->s32 {
    c:=context; c.assertion_failed=hook;
    push_context c { calls=0; assert(false,"test"); if calls!=1 || context.handling_assertion_failure return 1; }
    trace:=context.stack_trace; r:=R.remap_context();if r.context_info!=context.context_info || r.stack_trace!=trace return 2;
    { R.Remap_Context(); if context.context_info!=r.context_info return 3; }
    storage:#Context;src:=cast(*Source)*storage;src.base=(cast(*Context_Base)*context).*;src.base.context_info=cast(*Type_Info_Struct)type_info(Source);src.portable=37;
    push_context storage {
        remapped:=R.remap_context();if remapped.portable!=37 || remapped.target_only!=71 || remapped.context_info==context.context_info return 19;
        { R.Remap_Context(); if context.portable!=37 || context.target_only!=71 return 20;context.portable=11; }
        if src.portable!=37 return 21;
    }
    b: Body; remember_allocators(*b); if b.slots.allocator.proc!=context.allocator.proc || b.out.allocator.proc!=context.allocator.proc return 4;
    p:=New(Wide);if p==null || (cast(u64)p & 63)!=0 return 5;free(p);
    a:=NewArray(3,Wide);a[1].a=9;array_resize(*a,12);if a[1].a!=9 || (cast(u64)a.data & 63)!=0 return 6;array_free(a);
    dyn:[..]Wide;array_reserve(*dyn,7);array_resize(*dyn,21);if (cast(u64)dyn.data & 63)!=0 return 7;array_reset(*dyn);
    #assert size_of(Temporary_Storage) == 320 && size_of(Temporary_Storage_Paged_Alloc) == 320;
    #assert Overflow_Page == Temporary_Storage.Overflow_Page && size_of(Overflow_Page) == 32;
    local:Temporary_Storage;c.temporary_storage=*local;
    view := cast(*Temporary_Storage_Paged_Alloc) *local;
    if cast(*u8) *view.derived != local.implementation_data.data || local.implementation_data.data != cast(*u8) *local + 64 return 21;
    push_context c {
        x:=talloc(7); y:=talloc(9);
        if (cast(u64)y & 15)!=0 || local.size < 16384 return 8;
        if !#compile_time && x != cast(*u8)local.overflow_pages + size_of(Overflow_Page) return 22;
        deinit_temporary_storage();
        if local.size!=0 || local.data!=null return 9;
        if !#compile_time {
            // A caller can supply a native page with no private header bytes.
            page := cast(*Overflow_Page) alloc(size_of(Overflow_Page) + 16);
            page.* = .{null, context.allocator, 16};
            local.overflow_pages = page;
            local.data = cast(*u8) page + size_of(Overflow_Page);
            local.size = page.size;
            context.temporary_storage = *local;
            sentinel := cast(*u64) talloc(8);
            sentinel.* = 42;
            saved := get_temporary_storage_mark();
            if !talloc(64) return 23;
            set_temporary_storage_mark(saved);
            if local.data != cast(*u8) sentinel || sentinel.* != 42 return 24;
            deinit_temporary_storage();
        }
    }
    v:Payload;v.bits=999; if sprint("pre%post",v)!="pre(untagged union)post" return 10;
    pair:=Wide.{a=7}; if sprint("%",formatStruct(pair))!="{7}" return 11;
    i,valid,tail:=string_to_int("23\r\n");if !valid || i!=23 || tail!="\r\n" return 13;
    f,good,rest:=string_to_float64("0.3!");if !good || rest!="!" || (cast(*u64)*f).*!=0x3fd3333333333333 return 14;
    small,yes,_:=string_to_float("1.000000059604644775390625");if !yes || (cast(*u32)*small).*!=0x3f800000 return 15;
    if !is_print(126) || !is_space(9) || to_upper(cast(u8)97)!=65 || to_lower(65)!=97 || clamp(9,0,4)!=4 || align_forward(33,16)!=48 || copy_temporary_string("hi")!="hi" return 16;
    instant:=milliseconds_to_apollo(-500);m,fits:=to_milliseconds(instant);if !fits || m!= -500 || compare_apollo_times(instant,Apollo_Time.{})!=-1 return 17;
    q,rem,err:=signed_divide_with_remainder(to_s128(cast(s64)-7),to_s128(3));if err || q.low!=0xfffffffffffffffe || rem.low!=1 return 18;
    return 0;
}
#assert #run probe()==0;
main::()->s32{return probe();}
"#;
#[test]
fn min_and_max_reduce_spreads_with_an_initial_value() {
    matrix(
        "extrema-spread",
        r#"
#import "Basic";
probe :: () -> s32 {
    data: [..]int;
    defer array_free(data);
    if min(S64_MAX, ..data) != S64_MAX || max(S64_MIN, ..data) != S64_MIN return 1;
    array_add(*data, 17, -8, 41);
    if min(S64_MAX, ..data) != -8 || max(S64_MIN, ..data) != 41 return 2;
    if min(11, 5, 7) != 5 || max(3, 5, 7) != 7 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn number_formats_follow_the_storage_type_of_nested_variants() {
    matrix(
        "format-variant",
        r#"
#import "Basic";
Speed :: #type,distinct float64;
Limit :: #type,isa Speed;
Weight :: #type,distinct float32;
Batch :: #type,isa Weight;
Handle :: #type,distinct u64;
check :: () -> bool {
    limit: Limit = 0.125;
    total: Batch = 5.75;
    id: Handle = 100;
    return sprint("% % %", formatFloat(limit), formatFloat(total), formatInt(id)) == "0.125 5.75 100"
        && sprint("% %", formatFloat(id), formatFloat("bad")) == "(not a float) (not a float)";
}
#assert #run check();
main :: () -> s32 { if !check() return 1; return 0; }
"#,
    );
}

#[test]
fn oversized_format_indices_stay_missing_without_consuming_arguments() {
    matrix(
        "format-index",
        r#"
#import "Basic";
exercise :: (fmt: string) -> bool {
    context.print_style.log_runtime_errors = false;
    text := tprint(fmt, "a", "b", "c");
    return text == "%(missing)%(missing)abcb%(missing)X%a";
}
check :: () -> bool {
    return exercise("%9223372036854775808%18446744073709551616%%0%000%02%9223372036854775807X\\%%1");
}
#assert #run check();
main :: () -> s32 { if !check() return 1; return 0; }
"#,
    );
}

#[test]
fn struct_formatting_counts_only_members_with_storage() {
    let output = super::run_jai(
        r#"
#import "Basic";
Missing :: struct { t: Type; p: *void; f: #type () -> void; }
Trait :: struct (T: Type) {}
Data :: struct { value: int; }
Row :: struct {
    using #as iface: Trait(#this);
    using #as group: Data;
    marker: void;
    _val: int;
    empty: Trait(int);
}
probe :: () -> s32 {
    missing: Missing;
    if sprint("% | % | % | %", missing.t, missing.p, missing.f, missing)
        != "(null) | null | null | {(null), null, null}" return 4;
    row: Row; row.group.value = 12; row._val = 42;
    if sprint("%", row) != "{{12}, 42}" return 1;
    if sprint("%", formatStruct(row, 2)) != "{{12}, 42}" return 2;
    if sprint("%", formatStruct(row, 1)) != "{group = {12}; _val = 42; }" return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "print-struct-markers",
    );
    super::assert_success(&output);
}

#[test]
fn initialize_applies_defaults_only_to_the_selected_object() {
    let output = super::run_jai(
        r#"
#import "Basic";
Entry :: struct { index: int = 17; }
Batch :: struct { rows: [2]Entry; pending: [..]Entry; }
probe :: () -> s32 {
    batch: Batch = ---;
    batch.rows[0].index = 39;
    batch.rows[1].index = 44;
    batch.pending.count = 2;
    Initialize(*batch.pending);
    if batch.pending.count != 0 || batch.pending.allocated != 0 || batch.pending.data != null return 1;
    if batch.pending.allocator.proc != null || batch.pending.allocator.data != null return 2;
    if batch.rows[0].index != 39 || batch.rows[1].index != 44 return 3;
    remember_allocators(*batch.pending);
    if batch.pending.allocator.proc != context.allocator.proc return 4;
    Initialize(*batch);
    if batch.rows[0].index != 17 || batch.rows[1].index != 17 || batch.pending.allocator.proc != null return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "initialize-storage",
    );
    super::assert_success(&output);
}

#[test]
fn preload_context_and_basic_owners() {
    matrix("basic-core", CORE);
}

const ALLOC: &str = r#"
A :: #import "Default_Allocator";
slots:[8192]*u8;
batch :: (n:int)->s32 {
    for i:0..n-1 {
        p:=cast(*u8) A.allocator_proc(.ALLOCATE,1,0,null,null); if p==null || cast(u64)p%16!=0 return 1;
        p.*=cast,trunc(u8)i;slots[i]=p;
    }
    A.allocator_proc(.STARTUP,0,0,null,null);
    for i:0..n-1 {
        p:=cast(*u8)A.allocator_proc(.RESIZE,19,1,slots[i],null);if p==null || cast(u64)p%16!=0 || p.*!=cast,trunc(u8)i return 2;
        A.allocator_proc(.FREE,0,19,p,null);
    }
    return 0;
}
main::()->s32 { if batch(4096)!=0 || batch(8192)!=0 return 1; return 0; }
"#;
#[test]
fn retained_alignment_survives_first_append_and_growth() {
    matrix(
        "retained-empty-reservation",
        r#"#import "Basic";
Wide :: struct { payload: int = 17 #align 64; }
#no_reset kept: [..] Wide;
#run {
    array_reserve(*kept, 2);
    assert(kept.count == 0 && kept.allocated >= 2 && kept.data != null);
    assert(cast(u64) kept.data % 64 == 0);
}
main :: () -> s32 {
    if kept.count != 0 || kept.allocated < 2 || kept.data == null return 1;
    if cast(u64) kept.data % 64 != 0 return 2;
    array_add(*kept, Wide.{314});
    if kept.count != 1 || kept[0].payload != 314 return 3;
    wanted := kept.allocated + 1;
    array_reserve(*kept, wanted);
    if kept.allocated < wanted || kept.count != 1 || kept[0].payload != 314 return 4;
    if cast(u64) kept.data % 64 != 0 return 5;
    array_reset(*kept);
    if kept.count != 0 || kept.allocated != 0 || kept.data != null return 6;
    return 0;
}
"#,
    );
}

#[test]
fn retained_alignment_survives_table_rehash_and_detach() {
    matrix(
        "retained-table-alignment",
        r#"#import "Basic";
#import "Hash_Table";
Wide :: struct { payload: int #align 64; }
#no_reset table: Table(int, Wide);
#run {
    table_add(*table, 1, Wide.{71});
    table_ensure_space(*table, 32);
    assert(cast(u64) table.entries.data % 64 == 0);
}
main :: () -> s32 {
    if cast(u64) table.entries.data % 64 != 0 return 1;
    found, result := table_find(*table, 1);
    if !found || result.payload != 71 return 2;
    if !table.baked_storage || table.allocator.proc return 3;
    added := table_add(*table, 2, Wide.{72});
    if table.baked_storage || !table.allocator.proc return 4;
    if !added || cast(u64) added % 64 != 0 || added.payload != 72 return 5;
    found, result = table_find(*table, 1);
    if !found || result.payload != 71 return 6;
    deinit(*table);
    return 0;
}
"#,
    );
}

#[test]
fn native_alignment_and_wasm_heap_lifetimes() {
    matrix("basic-alloc", ALLOC);
}

const DEBUGGER: &str = r#"
#import "Basic"()(MEMORY_DEBUGGER=true,VISUALIZE_MEMORY_DEBUGGER=false);
main :: ()->s32 {
    a:=NewArray(4,s64);array_resize(*a,0);
    r:=make_leak_report();return ifx r.is_complete && r.sorted_summaries.count==0 then 0 else 1;
}
"#;
#[test]
fn reports_do_not_retain_a_zero_size_resize() {
    matrix("basic-md", DEBUGGER);
}
#[test]
fn unmapping_allocator_guards_the_aligned_end_after_resize() {
    let root = TestRoot::new("unmapping-overrun");
    fs::write(
        root.join("app.jai"),
        r#"#import "Basic";
U :: #import "Unmapping_Allocator";
main :: () {
    a := U.get_unmapping_allocator();
    p := cast(*u8) alloc(17, a);
    assert((cast(u64) p & 15) == 0);
    p[15] = 9;
    q := cast(*u8) realloc(p, 16, 17, a);
    assert(q && q[15] == 9);
    q[16] = 99;
    print("overrun: %\n", q[16]);
}
"#,
    )
    .unwrap();
    ok(jai(&root, &["build", "app.jai"]));
    let out = Command::new(root.join("app")).output().unwrap();
    let report = String::from_utf8_lossy(&out.stderr);
    #[cfg(target_os = "linux")]
    {
        assert_eq!(out.status.signal(), Some(11), "{out:?}");
        assert!(report.contains("permission denied"));
    }
    #[cfg(target_os = "macos")]
    match out.status.signal() {
        Some(10) => assert!(report.contains("bus error (SIGBUS"), "{report}"),
        Some(11) => assert!(report.contains("permission denied"), "{report}"),
        _ => panic!("{out:?}"),
    }
    #[cfg(windows)]
    {
        assert_eq!(
            out.status.code().map(|code| code as u32),
            Some(0xC000_0005),
            "{out:?}"
        );
        assert!(
            report.contains("(access violation) write at 0x"),
            "{report}"
        );
    }
}

#[test]
fn native_mapping_and_local_time() {
    let root = TestRoot::new("basic-local");
    fs::write(root.join("app.jai"),r#"
#import "Basic"; M::#import "Unmapping_Allocator";
main :: ()->s32 {
    a:=M.get_unmapping_allocator(); p:=cast(*u8)a.proc(.ALLOCATE,1,0,null,null); if p==null return 1;p.*=9;
    q:=cast(*u8)a.proc(.RESIZE,4097,1,p,null); if q==null || q.*!=9 return 2;a.proc(.FREE,0,4097,q,null);
    t:=milliseconds_to_apollo(-500); if !(calendar_to_apollo(to_calendar(t,.LOCAL))==t) return 3;return 0;
}"#).unwrap();
    ok(jai(&root, &["check", "app.jai", "-target", "linux-arm64"]));
    ok(jai(&root, &["run", "app.jai"]));
    ok(jai(&root, &["run", "app.jai", "-release"]));
}
#[test]
#[cfg(unix)]
fn crash_preserves_abrt() {
    let root = TestRoot::new("basic-signal");
    fs::write(root.join("app.jai"),r#"C::#import "Runtime_Support_Crash_Handler";P::#import "POSIX"; main::(){ C.init(); P.raise(P.SIGABRT); }"#).unwrap();
    ok(jai(&root, &["build", "app.jai"]));
    let out = Command::new(root.join("app")).output().unwrap();
    assert_eq!(out.status.signal(), Some(6));
    assert!(
        out.stderr
            .starts_with(b"runtime crash: program aborted (SIGABRT)\nstack trace:\n  0: in main (")
    );
}

#[cfg(target_os = "linux")] // pipe2 and F_SETPIPE_SZ
#[test]
fn short_writes_cannot_succeed_silently() {
    let root = TestRoot::new("short-write");
    fs::write(root.join("app.jai"),"main :: () { bytes:[16384]u8; text:string=.{bytes.count,bytes.data}; write_string(text); }").unwrap();
    ok(jai(&root, &["build", "app.jai"]));
    // One successful short write, then EAGAIN while the read end remains open.
    let out = Command::new("python3")
        .args([
            "-c",
            r#"import os,fcntl,subprocess,sys
r,w=os.pipe2(os.O_NONBLOCK);fcntl.fcntl(w,fcntl.F_SETPIPE_SZ,4096)
p=subprocess.run([sys.argv[1]],stdout=w);os.close(w)
assert len(os.read(r,16384))==4096 and p.returncode==1,p.returncode
"#,
        ])
        .arg(root.join("app"))
        .output()
        .unwrap();
    ok(out);
}

#[test]
fn global_void_marker_has_an_address_and_can_supply_a_table_value() {
    matrix(
        "global-void-marker",
        r#"#import "Basic";
#import "Hash_Table";
Void: void;
probe :: () -> s32 {
    marker: Any = Void;
    if marker.value_pointer == null || marker.value_pointer != *Void return 1;
    if marker.type != type_info(void) return 2;
    set: Table(s64, void);
    defer deinit(*set);
    table_set(*set, 11, Void);
    table_set(*set, 11, Void);
    if set.count != 1 || table_find_pointer(*set, 11) == null return 3;
    if table_find_pointer(*set, 12) != null return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn alternate_linux_runtime_resolves_its_own_hash_seed_library() {
    let root = TestRoot::new("runtime-hash-seed-import");
    fs::write(
        root.join("app.jai"),
        r#"R :: #import "Runtime_Support"(false, true, true);
main :: () { seed := R.runtime_hash_seed(); }"#,
    )
    .unwrap();
    ok(jai(&root, &["check", "app.jai", "-target", "linux-x64"]));
}

#[test]
fn runtime_c_string_view_is_available_without_basic() {
    matrix(
        "runtime-c-string",
        r#"borrow :: (p: *u8) -> bool #no_context {
    view := to_string(c_string = p);
    return view.data == p && view.count == 1 && c_style_strlen(str = p) == 1
        && to_string(null).count == 0;
}
probe :: () -> bool { bytes := u8.[65, 0, 66]; return borrow(bytes.data); }
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
    );
}

#[test]
fn basic_c_string_view_needs_no_context_or_allocation() {
    matrix(
        "basic-c-string",
        r#"#import "Basic";
B :: #import "Basic";
R :: #import "Runtime_Support";
probe :: () -> bool {
    bytes := u8.[65, 0, 66];
    all := to_string(s = bytes.data, length = bytes.count);
    return B.to_string(bytes.data).count == 1 && R.to_string(bytes.data).data == bytes.data
        && B.c_style_strlen(bytes.data) == 1 && all.count == 3 && all[2] == 66;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
    );
}

#[test]
fn basic_loads_borrowed_strings_when_the_runtime_omits_them() {
    let root = TestRoot::new("freestanding-c-string");
    fs::create_dir(root.join("provider")).unwrap();
    fs::write(root.join("provider/Runtime_Support.jai"), r#"#module_parameters(DEFINE_INITIALIZATION: bool);
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
"#).unwrap();
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
R :: #import "Runtime_Support";
#assert !#exists(R.c_style_strlen);
probe :: () -> bool #no_context {
    bytes := u8.[65, 0, 66];
    view := to_string(c_string = bytes.data);
    return view.data == bytes.data && view.count == 1 && c_style_strlen(bytes.data) == 1;
}
#assert #run probe();
main :: () {}
"#,
    )
    .unwrap();
    ok(jai(&root, &[
        "check",
        "main.jai",
        "-import_dir",
        "provider",
    ]));
}

#[test]
fn resizable_header_borrows_preserve_the_owner_across_targets() {
    matrix(
        "array-borrow",
        r#"#import "Basic";
which :: (a: *[..]int) -> int { return 1; }
which :: (a: *[]int) -> int { return 2; }
borrow :: (a: *[..]int) -> *[]int { return a; }
probe :: () -> bool {
    if borrow(null) != null return false;
    owner: [..]int;
    defer array_free(owner);
    for i: 1..4 if i != 2 array_add(*owner, i);
    array_insert_at(*owner, item = 2, index = 1);
    if owner[1] != 2 || owner[2] != 3 return false;
    data := owner.data;
    capacity := owner.allocated;
    header: *[]int = *owner;
    if which(*owner) != 1 || which(header) != 2 return false;
    if pop(*owner) != 4 || header.count != 3 return false;
    if array_ordered_remove_by_value(*owner, 2) != 1 || owner[1] != 3 return false;
    copy := header.*;
    if pop(*copy) != 3 || owner.count != 2 return false;
    if array_unordered_remove_by_value(header, 1) != 1 || owner.count != 1 return false;
    return owner[0] == 3 && owner.data == data && owner.allocated == capacity;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
    );
    let root = TestRoot::new("array-header-mismatch");
    for (from, to) in [
        ("*[2]int", "*[]int"),
        ("*[]int", "*[..]int"),
        ("**[..]int", "**[]int"),
        ("*[..]int", "*[]u8"),
    ] {
        let source = format!("main :: () {{ a: {from}; b: {to} = a; }}");
        fs::write(root.join("app.jai"), &source).unwrap();
        let out = jai(&root, &["check", "app.jai"]);
        let text = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && text.contains("cannot convert"),
            "{source}: {text}"
        );
    }
}

#[test]
fn invalid_array_removal_stops_even_when_the_bounds_handler_returns() {
    let root = TestRoot::new("array-removal-bounds");
    fs::create_dir(root.join("provider")).unwrap();
    fs::write(
        root.join("provider/Runtime_Support.jai"),
        r#"#module_parameters(DEFINE_INITIALIZATION: bool);
#scope_export
failures: int;
__array_bounds_check_fail :: (index: s64, limit: s64, line: s64, file: *u8) #no_context {
    failures += 1;
}
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
"#,
    )
    .unwrap();
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
probe :: () -> bool #no_context {
    values: [2]int;
    values[0] = 4;
    values[1] = 5;
    view: []int = values;
    array_ordered_remove_by_index(*view, view.count);
    array_ordered_remove_by_index(*view, S64_MAX);
    array_unordered_remove_by_index(*view, -1);
    empty: [..]int;
    array_ordered_remove_by_index(*empty, 0);
    array_unordered_remove_by_index(*empty, -1);
    return failures == 5 && empty.count == 0 && view.count == 2 && values[0] == 4 && values[1] == 5;
}
#assert #run probe();
main :: () {}
"#,
    )
    .unwrap();
    ok(jai(&root, &[
        "check",
        "main.jai",
        "-import_dir",
        "provider",
    ]));
}

#[test]
fn replacement_runtime_can_suppress_a_second_stack_trace() {
    let root = TestRoot::new("runtime-trace-opt-out");
    fs::create_dir(root.join("provider")).unwrap();
    fs::write(
        root.join("provider/Runtime_Support.jai"),
        r#"#module_parameters(DEFINE_INITIALIZATION: bool);
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool {
    __runtime_support_disable_stack_trace = true;
    return true;
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("main.jai"),
        r#"probe :: () -> bool {
    if __runtime_support_disable_stack_trace return false;
    runtime_support_assertion_failed(#location, "test");
    return __runtime_support_disable_stack_trace;
}
#assert #run probe();
main :: () {}
"#,
    )
    .unwrap();
    ok(jai(&root, &[
        "check",
        "main.jai",
        "-import_dir",
        "provider",
    ]));
}

#[test]
fn container_failure_paths_do_not_require_hosted_exit() {
    use object::read::elf::{ElfFile64, ProgramHeader};
    let root = TestRoot::new("direct-storage-failure");
    fs::create_dir(root.join("provider")).unwrap();
    let runtime = include_str!("../fixtures/coff_efi_runtime_support.jai");
    fs::write(
        root.join("provider/Runtime_Support.jai"),
        format!("{runtime}\n#scope_export\nContext_Base :: struct {{ stack_trace: *Stack_Trace_Node; allocator: Allocator; }}"),
    ).unwrap();
    fs::write(
        root.join("build.jai"),
        r##"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.entry_point_name = "worker";
    o.additional_linker_arguments = .["-eworker"];
    o.import_path = .["provider"];
    o.output_executable_name = "image";
    set_build_options(o, w);
    add_build_string(#string END
#import "Basic";
#program_export
worker :: (a: *[..]int, n: int) #no_context { push_context { array_resize(a, n); } }
END
    , w);
}
"##,
    )
    .unwrap();
    ok(jai(&root, &["build", "build.jai"]));
    let bytes = fs::read(root.join("image")).unwrap();
    let image = ElfFile64::<object::Endianness>::parse(bytes.as_slice()).unwrap();
    assert!(
        image
            .elf_program_headers()
            .iter()
            .all(|header| header.p_type(image.endian()) != object::elf::PT_INTERP)
    );
}

#[test]
fn expanded_checks_report_the_operation_and_trace_the_invocation() {
    let root = TestRoot::new("expanded-check");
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
    fs::write(
        root.join("nested.jai"),
        r#"#load "callee.jai";
mid :: (i:int) -> int #no_debug {
    push_context context {
        return outer(i);
    }
}
main :: () {
    n := mid(8);
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "nested.jai"]);
    let report = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{report}");
    assert!(report.contains("callee.jai:3\n"), "{report}");
    assert!(report.contains("  0: mid ("), "{report}");
    assert!(report.contains("nested.jai:4)\n  1: main ("), "{report}");
    assert!(report.ends_with("nested.jai:8)\n"), "{report}");

    // A replacement hook can observe both frames. Pushing an ancestor
    // changes the chain, not which frame belongs to the failing procedure.
    fs::write(
        root.join("ancestor.jai"),
        r#"#load "callee.jai";
own: *Stack_Trace_Node;
mid :: (i:int, saved:Context) -> int {
    own = context.stack_trace;
    push_context saved {
        return outer(i);
    }
}
main :: () {
    saved := context;
    z := mid(8, saved);
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("hook.jai"),
        r#"#load "ancestor.jai";
jai_runtime_current_context :: () -> *Context #no_context #foreign;
#program_export "__array_bounds_check_fail"
report :: (n:int, limit:int, line:int, file:*u8) #c_call {
    ctx := jai_runtime_current_context();
    if line == 3 && ctx && ctx.stack_trace == own.next &&
       ctx.stack_trace.line_number == 11 && own.line_number == 6 {
        write_string("matched\n", true);
    }
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "hook.jai"]);
    let report = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && report.starts_with("matched\n"),
        "{report}"
    );
}

#[test]
fn forwarded_assertion_keeps_the_callers_own_location() {
    let root = TestRoot::new("forwarded-assertion");
    fs::write(
        root.join("forward.jai"),
        r#"#import "Basic";
require :: (n:int, loc := #caller_location) {
    assert(n == 5, loc=loc);
}
main :: () {
    require(42);
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "forward.jai"]);
    let report = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{report}");
    assert!(
        report.contains("forward.jai:6:5\nstack trace:\n  0: require ("),
        "{report}"
    );
    assert!(report.contains("forward.jai:3)\n  1: main ("), "{report}");
    assert!(report.contains("forward.jai:6)\n"), "{report}");
}

#[test]
fn returning_overflow_reports_the_expanded_operation_and_invocation() {
    let root = TestRoot::new("expanded-warning");
    let expansion = root.join("over.jai");
    let caller = root.join("outlined.jai");
    fs::write(
        &expansion,
        r#"over :: (n: s8) -> s8 #expand {
    x: s8 = 127;
    // All four additions are checked in the same block.
    x += n;
    x += n;
    x += n;
    x += n;
    return x;
}
outer :: (n: s8) -> s8 #expand { return over(n); }
"#,
    )
    .unwrap();
    fs::write(
        &caller,
        r#"#load "over.jai";
plain :: (n: s8) -> s8 #no_context { return over(n); }
main :: () {
    i: s8 = 1;
    z := outer(i);
    z -= 4;
    z -= i; z -= i; z -= i;
    if z == 124 && plain(i) == -125 write_string("ok\n");
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "outlined.jai", "-overflow=warn", "-q"]);
    // Relative sources are resolved from the child's working directory.
    // Unix getcwd resolves aliases (notably /var -> /private/var on macOS);
    // on Windows canonicalize would instead add a verbatim path prefix.
    #[cfg(unix)]
    let (expansion, caller) = (
        expansion.canonicalize().unwrap(),
        caller.canonicalize().unwrap(),
    );
    let op = expansion.display();
    let app = caller.display();
    let add = "runtime warning: arithmetic overflow: 127 + 1 (s8); continuing with wrapped result";
    let sub = "runtime warning: arithmetic overflow: -125 - 4 (s8); continuing with wrapped result";
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        format!(
            "{add}\n  --> {op}:4\nstack trace:\n  0: main ({app}:5)\n\
         {sub}\n  --> {app}:6\nstack trace:\n  0: main ({app}:6)\n\
         {add}\n  --> {op}:4\n   = note: stack trace unavailable in `#no_context` code\n"
        )
    );
    assert_eq!(ok(out), b"ok\n");

    fs::write(
        &caller,
        r#"#load "over.jai";
// Push the caller’s chain without moving the physical frame.
own: *Stack_Trace_Node;
mid :: (i:s8, saved:Context) -> s8 {
    own = context.stack_trace;
    push_context saved {
        z := outer(i);
        quiet := outer(0);
        if quiet != 127 || own.line_number != 7 return 0;
        return z;
    }
}
main :: () {
    z := mid(1, context);
    if z == -125 write_string("ok\n");
}
jai_runtime_current_context :: () -> *Context #no_context #foreign;
#program_export "__arithmetic_overflow"
report :: (a:int, b:int, code:u16, line:int, file:*u8) #c_call {
    ctx := jai_runtime_current_context();
    if line == 4 && ctx && ctx.stack_trace == own.next &&
       ctx.stack_trace.line_number == 14 && own.line_number == 7 {
        write_string("matched\n", true);
    }
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "outlined.jai", "-overflow=warn", "-q"]);
    assert_eq!(String::from_utf8_lossy(&out.stderr), "matched\n");
    assert_eq!(ok(out), b"ok\n");
}

#[test]
fn runtime_reports_keep_sites_and_callers_in_their_own_files() {
    let root = TestRoot::new("runtime-report-sites");
    fs::write(
        root.join("app.jai"),
        "#load \"leaf.jai\";\nmain :: () {\n    leaf(300.5);\n}",
    )
    .unwrap();
    fs::write(
        root.join("leaf.jai"),
        "leaf :: (n: float) {\n    b := cast(u8) n;\n}",
    )
    .unwrap();
    let out = jai(&root, &["run", "app.jai", "-q"]);
    let report = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        report.starts_with(
            "runtime error: cast bounds check failed: value 300.5 does not fit in `u8`\n  --> "
        ),
        "{report}"
    );
    assert!(
        report.contains("leaf.jai:2\nstack trace:\n  0: leaf ("),
        "{report}"
    );
    assert!(report.contains("leaf.jai:2)\n  1: main ("), "{report}");
    assert!(report.ends_with("app.jai:3)\n"), "{report}");

    fs::write(
        root.join("leaf.jai"),
        "leaf :: (n: float) #no_context {\n    b := cast(u8) n;\n}",
    )
    .unwrap();
    let out = jai(&root, &["run", "app.jai", "-q"]);
    let report = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        report.contains("leaf.jai:2\n   = note: stack trace unavailable"),
        "{report}"
    );
    assert!(!report.contains("main ("), "{report}");
}

#[cfg(target_os = "linux")] // runtime_fault.jai uses prctl(PR_SET_DUMPABLE).
#[test]
fn runtime_reports_preserve_native_memory_faults() {
    let root = TestRoot::new("runtime-memory-faults");
    fs::write(
        root.join("fault.jai"),
        include_str!("../fixtures/runtime_fault.jai"),
    )
    .unwrap();
    for release in [false, true] {
        let mut args = vec!["build", "fault.jai", "-q"];
        if release {
            args.push("-release");
        }
        ok(jai(&root, &args));
        for (mode, address, access) in [
            ("read", "", "read"),
            ("write", "", "write"),
            ("call", "", "execute"),
            ("read", "x", "read"),
            ("write", "x", "write"),
            ("call", "x", "execute"),
            ("dangling-read", "", "read"),
            ("dangling-write", "", "write"),
            ("overrun", "", "write"),
            ("readonly", "", "write"),
            ("stack", "", ""),
            ("free", "", ""),
            ("double", "", ""),
            ("freed", "", ""),
        ] {
            let out = Command::new(root.join("fault"))
                .args([mode, address])
                .output()
                .unwrap();
            let report = String::from_utf8_lossy(&out.stderr);
            let case = format!("{mode} {address} release={release}: {report}");
            if matches!(mode, "free" | "double" | "freed") {
                // The allocator need not unmap a freed block or reject an
                // invalid pointer. A real fault must still be reported.
                if out.status.signal().is_none() {
                    assert!(!matches!(out.status.code(), Some(10..=14)), "{case}");
                    continue;
                }
                assert!(report.contains("runtime crash:"), "{case}");
            } else if !release && address.is_empty() && matches!(mode, "read" | "write") {
                assert_eq!(out.status.code(), Some(1), "{case}");
                assert!(
                    report.starts_with("runtime error: null pointer dereference\n"),
                    "{case}"
                );
            } else {
                assert_eq!(out.status.signal(), Some(11), "{case}");
                let cause = if matches!(mode, "readonly" | "overrun") {
                    "permission denied"
                } else {
                    "address not mapped"
                };
                if mode == "stack" && !release && cfg!(target_arch = "x86_64") {
                    let limit = report
                        .lines()
                        .next()
                        .unwrap()
                        .strip_prefix("runtime crash: stack overflow (SIGSEGV; stack limit ")
                        .and_then(|line| line.strip_suffix(" bytes)"))
                        .and_then(|size| size.parse::<u64>().ok());
                    assert!(limit.is_some_and(|size| size > 0), "{case}");
                } else {
                    assert!(
                        report.starts_with(&format!(
                            "runtime crash: segmentation fault (SIGSEGV: {cause}) at 0x"
                        )),
                        "{case}"
                    );
                }
                if cfg!(target_arch = "x86_64") && !access.is_empty() {
                    assert!(report.contains(&format!(" ({access})")), "{case}");
                }
                if matches!(mode, "read" | "write" | "call") {
                    assert_eq!(
                        report.contains("possible null pointer"),
                        address.is_empty(),
                        "{case}"
                    );
                }
                if mode == "stack" && !release {
                    assert!(
                        report.contains("[repeated 62 times]") && report.contains("truncated"),
                        "{case}"
                    );
                }
            }
            assert_eq!(report.contains("stack trace:"), !release, "{case}");
            assert!(!report.contains('\x1b'), "{case}");
        }
    }
}

#[test]
fn runtime_reports_keep_checked_exports_archivable() {
    let root = TestRoot::new("runtime-report-static");
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .STATIC_LIBRARY;
    o.output_executable_name = "checked.a";
    set_build_options(o, w);
    compiler_add_library_search_directory("unused", w);
    add_build_file("export.jai", w);
}"#,
    )
    .unwrap();
    fs::write(
        root.join("export.jai"),
        "#program_export probe :: (n: int) -> u8 #c_call { return cast(u8) n; }",
    )
    .unwrap();
    ok(jai(&root, &["meta", "build.jai"]));
    assert!(root.join("checked.a").metadata().unwrap().is_file());
}

#[test]
fn debug_pattern_restarts_at_each_declaration() {
    let root = TestRoot::new("debug-pattern");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
queue :: () #expand {
    for i: 1..4 {
        plain: u8 = ---;
        retained: u8 = ---;
        print("% %\n", cast(int) plain, cast(int) retained);
        plain = 1;
        retained = cast(u8) i;
        if i % 2 == 0 `defer print("%\n", retained);
    }
}
main :: () {
    for 0..1 {
        a: [4096]u8 = ---;
        x: u32 = ---;
        print("% % %\n", a[0], a[4095], x);
        a[0] = 3;
        x = 7;
    }
    queue();
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "main.jai", "-q"]);
    assert_eq!(
        ok(out),
        b"170 170 2863311530\n170 170 2863311530\n170 170\n170 170\n170 170\n170 170\n4\n2\n"
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))] // worker_stack.jai uses prctl.
#[test]
fn debug_large_frames_hit_the_worker_stack_guard() {
    let root = TestRoot::new("worker-stack");
    fs::write(
        root.join("worker.jai"),
        include_str!("../fixtures/worker_stack.jai"),
    )
    .unwrap();
    ok(jai(&root, &["build", "worker.jai"]));
    let out = Command::new(root.join("worker")).output().unwrap();
    let report = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.signal(), Some(11), "{report}");
    assert!(report.starts_with("runtime crash: stack overflow (SIGSEGV; stack limit "));
    assert!(
        report.contains(" bytes)\nstack trace:\n  0: in recurse ("),
        "{report}"
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))] // worker_stack.jai uses prctl.
#[test]
fn debug_late_trace_changes_survive_importing_the_handler() {
    let root = TestRoot::new("late-stack-policy");
    let mut source = include_str!("../fixtures/worker_stack.jai").to_owned();
    source.push_str(
        r#"
#import "Compiler";
#run {
    o := get_build_options();
    o.stack_trace = !o.stack_trace;
    set_build_options(o);
}
"#,
    );
    fs::write(root.join("worker.jai"), source).unwrap();
    for (flags, trace) in [(&[][..], false), (&["-release"][..], true)] {
        let mut args = vec!["build", "worker.jai"];
        args.extend_from_slice(flags);
        ok(jai(&root, &args));
        let out = Command::new(root.join("worker")).output().unwrap();
        let report = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.signal(), Some(11), "{report}");
        assert_eq!(report.contains("stack trace:"), trace, "{report}");
        assert_eq!(
            report.starts_with("runtime crash: stack overflow"),
            !trace,
            "{report}"
        );
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))] // worker_stack.jai uses prctl.
#[test]
fn debug_child_trace_policy_selects_the_handler_before_source_admission() {
    let root = TestRoot::new("child-stack-policy");
    fs::write(
        root.join("worker.jai"),
        include_str!("../fixtures/worker_stack.jai").replace("[16384]", "[2048]"),
    )
    .unwrap();
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.stack_trace = !o.stack_trace;
    o.output_executable_name = "child";
    set_build_options(o, w);
    add_build_file("worker.jai", w);
}
"#,
    )
    .unwrap();
    for (flags, trace) in [(&[][..], false), (&["-release"][..], true)] {
        let mut args = vec!["meta", "build.jai"];
        args.extend_from_slice(flags);
        ok(jai(&root, &args));
        let out = Command::new(root.join("child")).output().unwrap();
        let report = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.signal(), Some(11), "{report}");
        assert_eq!(report.contains("stack trace:"), trace, "{report}");
        let expected = if trace {
            "runtime crash: stack overflow (SIGSEGV; stack limit "
        } else {
            "runtime crash: segmentation fault (SIGSEGV:"
        };
        assert!(report.starts_with(expected), "{report}");
    }
}

#[test]
fn overflow_mode_selects_stop_warn_or_wrap() {
    let root = TestRoot::new("overflow-mode");
    let path = root.join("ov.jai");
    fs::write(
        &path,
        r#"#import "Basic";
main :: () {
    n: s32 = 2147483647;
    print("%\n", n + 1);
}
"#,
    )
    .unwrap();
    let op = "arithmetic overflow: 2147483647 + 1 (s32)";
    let site = format!("{}:4", path.display());
    let trace = format!("  --> {site}\nstack trace:\n  0: main ({site})\n");
    let fatal = jai(&root, &["run", "ov.jai", "-overflow=fatal"]);
    assert_eq!(fatal.status.code(), Some(1));
    assert!(fatal.stdout.is_empty());
    assert_eq!(
        fatal.stderr,
        format!("runtime error: {op}\n{trace}").as_bytes()
    );
    let warn = jai(&root, &["run", "ov.jai", "-overflow", "warn"]);
    assert_eq!(
        warn.stderr,
        format!("runtime warning: {op}; continuing with wrapped result\n{trace}").as_bytes()
    );
    assert_eq!(ok(warn), b"-2147483648\n");
    let wrap = jai(&root, &["run", "ov.jai", "-overflow=wrap"]);
    assert!(wrap.stderr.is_empty());
    assert_eq!(ok(wrap), b"-2147483648\n");
}

#[test]
fn debug_pattern_respects_size_and_opt_out_without_disabling_stack_probes() {
    let root = TestRoot::new("debug-stack-policy");
    let build = r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "sample.ll";
    o.output_type = .LLVM_IR;
    set_build_options(o, w);
    add_build_file("export.jai", w);
}
"#;
    fs::write(root.join("build.jai"), build).unwrap();
    fs::write(
        root.join("export.jai"),
        r#"consume :: (data: *u8) #foreign;
#program_export "sample" sample :: () #c_call {
    small: [4096]u8 = ---;
    large: [4097]u8 = ---;
    consume(small.data);
    consume(large.data);
}
"#,
    )
    .unwrap();
    for (flags, fill) in [
        (&[][..], true),
        (&["-no_poison_uninitialized"][..], false),
        (&["-release_debug"][..], false),
        (&["-release"][..], false),
    ] {
        let mut args = vec!["meta", "build.jai"];
        args.extend_from_slice(flags);
        ok(jai(&root, &args));
        let ir = fs::read_to_string(root.join("sample.ll")).unwrap();
        let pattern = if cfg!(target_arch = "aarch64") {
            "store i64 -6148914691236517206"
        } else {
            "i8 -86, i64 4096"
        };
        assert_eq!(ir.matches(pattern).count(), usize::from(fill), "{flags:?}");
        assert!(!ir.contains("i8 -86, i64 4097"), "{flags:?}");
        assert!(ir.contains(r#""probe-stack"="inline-asm""#), "{flags:?}");
    }
    // AArch64 memset.inline used to emit over 1 KiB of straight-line
    // stores per 4 KiB slot. Check the actual cross-compiled function.
    let arm = build
        .replace(".LLVM_IR", ".OBJECT_FILE")
        .replace("sample.ll", "sample.o");
    fs::write(root.join("build.jai"), arm).unwrap();
    ok(jai(&root, &["meta", "build.jai", "-target", "linux-arm64"]));
    use object::{Object, ObjectSymbol};
    let bytes = fs::read(root.join("sample.o")).unwrap();
    let image = object::File::parse(&*bytes).unwrap();
    let size = image.symbol_by_name("sample").unwrap().size();
    assert!((1..512).contains(&size), "sample has {size} bytes of code");
    for policy in [
        "o.stack_trace = false;",
        "set_optimization(*o, .OPTIMIZED);",
    ] {
        let configured = build.replace(
            "set_build_options(o, w);",
            &format!("{policy} set_build_options(o, w);"),
        );
        fs::write(root.join("build.jai"), configured).unwrap();
        ok(jai(&root, &["meta", "build.jai"]));
        let ir = fs::read_to_string(root.join("sample.ll")).unwrap();
        assert!(!ir.contains("i8 -86, i64 4096"), "{policy}");
        assert!(!ir.contains("store i64 -6148914691236517206"), "{policy}");
        assert!(ir.contains("probe-stack"), "{policy}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn hosted_linux_defaults_to_pie_without_changing_workspace_output_type() {
    use object::{Object, ObjectKind};
    let root = TestRoot::new("linux-pie");
    fs::write(
        root.join("link.ld"),
        "SECTIONS { .custom : { *(.custom) } } INSERT AFTER .text;",
    )
    .unwrap();
    for (flags, policy, expected) in [
        (&[][..], "", ObjectKind::Dynamic),
        (&["-no_pie"][..], "", ObjectKind::Executable),
        (
            &[][..],
            r#"o.additional_linker_arguments = .["-no-pie"];"#,
            ObjectKind::Executable,
        ),
        (
            &[][..],
            r#"o.additional_linker_arguments = .["-Tlink.ld"];"#,
            ObjectKind::Executable,
        ),
        (
            &[][..],
            r#"o.additional_linker_arguments = .["--Ttext=0x400000"];"#,
            ObjectKind::Executable,
        ),
        (
            &[][..],
            r#"o.additional_linker_arguments = .["--Tdata", "0x400000"];"#,
            ObjectKind::Executable,
        ),
        (
            &[][..],
            r#"o.additional_linker_arguments = .["--Tbss=0x400000"];"#,
            ObjectKind::Executable,
        ),
        (
            &["-no_pie"][..],
            "o.output_type = .POSITION_INDEPENDENT_EXECUTABLE;",
            ObjectKind::Dynamic,
        ),
    ] {
        fs::write(
            root.join("app.jai"),
            format!(
                r#"#import "Compiler";
#run {{
    o := get_build_options();
    if o.output_type != .EXECUTABLE o.output_type = .NO_OUTPUT;
    {policy}
    set_build_options(o);
}}
main :: () {{}}
"#
            ),
        )
        .unwrap();
        let mut args = vec!["build", "app.jai", "--jobs", "1"];
        args.extend_from_slice(flags);
        ok(jai(&root, &args));
        let app = root.join("app");
        let bytes = fs::read(&app).unwrap();
        assert_eq!(object::File::parse(&*bytes).unwrap().kind(), expected);
        ok(Command::new(&app).output().unwrap());
        fs::remove_file(app).unwrap();
    }
}

#[test]
fn static_library_keeps_private_state_and_strong_exports() {
    check_independent_link(
        "STATIC_LIBRARY",
        if cfg!(windows) { "peer.lib" } else { "peer.a" },
    );
}

#[test]
fn object_keeps_private_state_and_strong_exports() {
    check_independent_link(
        "OBJECT_FILE",
        if cfg!(windows) { "peer.obj" } else { "peer.o" },
    );
}

fn check_independent_link(kind: &str, file: &str) {
    let root = TestRoot::new(kind);
    fs::write(
        root.join("build.jai"),
        format!(
            r#"#import "Compiler";
#run {{
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .{kind};
    o.output_executable_name = "{file}";
    set_build_options(o, w);
    add_build_file("peer.jai", w);
    set_build_options_dc(.{{do_output=false}});
}}
"#
        ),
    )
    .unwrap();
    fs::write(
        root.join("peer.jai"),
        r#"#import "Basic";
value: s32 = 40;
next :: () -> s32 #no_context { value += 1; return value; }
#program_export "peer_next" peer_next :: () -> s32 #c_call { return next(); }
#program_export "shared_api" shared_api :: () -> s32 #c_call { return 5; }
"#,
    )
    .unwrap();
    ok(jai(&root, &["meta", "build.jai"]));

    let mut app = format!(
        r#"#import "Basic";
value: s32 = 10;
next :: () -> s32 #no_context {{ value += 1; return value; }}
peer :: #library "./{file}";
peer_next :: () -> s32 #foreign peer;
main :: () -> s32 {{
    if next() != 11 || peer_next() != 41 return 1;
    if next() != 12 || peer_next() != 42 return 2;
    return 0;
}}
"#
    );
    fs::write(root.join("app.jai"), &app).unwrap();
    ok(jai(&root, &["build", "app.jai"]));
    ok(Command::new(root.join(super::host_executable("app")))
        .current_dir(root.join("."))
        .output()
        .unwrap());

    // Keep peer_next unresolved so the archive member defining shared_api is pulled in.
    app.push_str("#program_export \"shared_api\" another :: () -> s32 #c_call { return 7; }\n");
    fs::write(root.join("app.jai"), app).unwrap();
    let out = jai(&root, &["build", "app.jai"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && err.contains("duplicate symbol") && err.contains("shared_api"),
        "{err}"
    );
}

#[test]
fn run_snapshots_string_views_split_from_file_bytes() {
    let root = TestRoot::new("run-split-file");
    fs::write(root.join("body"), b"lavender").unwrap();
    fs::write(
        root.join("app.jai"),
        r#"
#import "Basic";
#import "File";
#import "String";
load :: () -> []string {
    body, ok := read_entire_file("body");
    assert(ok);
    return split(body, "e");
}
WORDS :: #run load();
#assert WORDS.count == 3;
#assert WORDS[0] == "lav" && WORDS[1] == "nd" && WORDS[2] == "r";
main :: () {}
"#,
    )
    .unwrap();
    ok(jai(&root, &["check", "app.jai"]));
}

#[test]
fn caller_cleanups_keep_live_bindings_and_resume_after_a_replacement_return() {
    matrix(
        "caller-cleanup",
        r#"
#add_context tag: int;
trace: int;
queue :: () #expand {
    for i: 1..3 {
        if i == 3 `return trace;
        local := i;
        p := *local;
        `push_context,defer_pop;
        context.tag = i;
        `defer {
            trace = trace * 100 + context.tag * 10 + p.*;
            if i == 2 `return 77;
        }
        local += 3;
    }
}
work :: () -> int { queue(); return 99; }
probe :: () -> s32 {
    trace = 0;
    context.tag = 8;
    original := *context;
    if work() != 77 return 1;
    if trace != 2514 return 2;
    if context.tag != 8 || original != *context return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn deferred_actions_can_post_to_a_longer_lived_caller() {
    matrix(
        "nested-cleanup",
        r#"
trace: int;
inner :: (stop: int) #expand {
    for i: 1..2 {
        if i == stop ``return 33;
        `defer {
            p := *i;
            ``defer trace = trace * 10 + p.*;
            trace = trace * 10 + i;
            if i == 2 ``return 77;
        }
    }
}
outer :: (stop: int) #expand { inner(stop); `defer trace = trace * 10 + 9; }
work :: (stop: int) -> int { outer(stop); return 99; }
probe :: () -> s32 {
    trace = 0;
    if work(2) != 33 || trace != 11 return 1;
    trace = 0;
    if work(3) != 77 || trace != 21129 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn skipped_reposts_reclaim_their_capture_storage_between_batches() {
    // Sample a non-inlined callee's frame while the far caller is still
    // live. Even one pointer-sized leak per batch exceeds the allowance.
    let root = TestRoot::new("skipped-reposts");
    fs::write(
        root.join("app.jai"),
        r#"
position :: no_inline () -> u64 { anchor: int; return cast(u64) *anchor; }
post :: (total: *int, repost: bool, xs: ..int) #expand {
    ``defer {
        total.* += xs[1];
        if repost ````defer total.* += xs[0];
    }
}
queue :: (total: *int, repost: bool, source: []int) #expand {
    for i: 1..2 post(total, repost, ..source, i);
}
batch :: (total: *int, repost: bool, source: []int) #expand {
    queue(total, repost, source);
}
route :: (total: *int, hit: int) #expand {
    source := int.[7];
    for n: 1..1024 batch(total, n == hit, source);
}
check :: no_inline (hit: int) -> s32 {
    total := 0;
    {
        before := position();
        route(*total, hit);
        after := position();
        if before > after + 4096 || after > before + 4096 return 1;
        if total != 3072 return 2;
    }
    if total != 3072 return 3;
    return 0;
}
main :: () -> s32 { return check(0); }
"#,
    )
    .unwrap();
    ok(jai(&root, &["run", "app.jai"]));
}

#[test]
fn sparse_reposts_preserve_live_aliases_and_pack_order() {
    matrix(
        "sparse-reposts",
        r#"
post :: (near: *int, far: *int, repost: bool, xs: ..int) #expand {
    digit := xs[0];
    p := *digit;
    ``defer {
        near.* = near.* * 10 + xs[1];
        extra := 0;
        if repost && xs[1] == 1 {
            ````defer far.* = far.* * 10 + p.*;
            ````defer far.* = far.* * 10 + xs[0] + extra;
            digit += 4;
            extra = 1;
        }
    }
}
queue :: (near: *int, far: *int, repost: bool, source: []int) #expand {
    for i: 1..2 post(near, far, repost, ..source, i);
}
batch :: (near: *int, far: *int, repost: bool, source: []int) #expand {
    queue(near, far, repost, source);
    source[0] = 9;
}
route :: (near: *int, far: *int, source: []int) #expand {
    for n: 1..4 {
        source[0] = n;
        batch(near, far, n == 1 || n == 4, source);
    }
}
probe :: () -> s32 {
    source := int.[0];
    near := 0;
    far := 0;
    {
        route(*near, *far, source);
        if near != 21212121 || far != 0 || source[0] != 9 return 1;
    }
    if far != 5825 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn exports_follow_the_scope_that_owns_the_binding() {
    matrix(
        "explicit-owners",
        r#"
seed :: (trace: *int) #expand {
    ``x := 7;
    for i: 1..2 `defer trace.* += i;
}
mid :: (trace: *int) #expand { seed(trace); }
outer :: (trace: *int) #expand {
    mid(trace);
    p := *x;
    for j: 1..2 `defer trace.* += p.*;
    x = 9;
}
shared :: (trace: *int) #expand {
    digit := 3;
    for i: 1..2 `defer trace.* += digit;
    ``defer trace.* = trace.* * 10 + digit;
    digit = 4;
}
relay :: (trace: *int) #expand { shared(trace); }
probe :: no_inline () -> s32 {
    trace := 0;
    { outer(*trace); }
    if trace != 21 return 1;
    { relay(*trace); if trace != 29 return 2; }
    if trace != 294 return 3;
    mid(*trace);
    p := *x;
    x += 1;
    if p.* != 8 || trace != 297 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn while_test_exports_bound_storage_across_inner_drains() {
    // Only the last cell is needed after a batch, whether or not its actions ran.
    let root = TestRoot::new("while-export-reuse");
    fs::write(
        root.join("app.jai"),
        r#"
trace: int;
count: int;
step :: (take: bool) -> bool #expand {
    count += 1;
    ```snap := count;
    if take ``defer { trace += snap; snap += 7; }
    return count % 2 == 1;
}
spin :: (take: bool) #expand { while step(take) {} }
relay :: (take: bool) -> bool #expand { spin(take); return count < 2048; }
position :: no_inline () -> u64 { anchor: int; return cast(u64) *anchor; }
probe :: no_inline (take: bool) -> s32 {
    count = 0;
    trace = 0;
    before := position();
    while relay(take) {}
    after := position();
    if before > after + 4096 || after > before + 4096 return 1;
    if snap != (ifx take then 2055 else 2048) return 2;
    if trace != (ifx take then 2098176 else 0) return 3;
    return 0;
}
main :: () -> s32 { if probe(false) != 0 return 4; return probe(true); }
"#,
    )
    .unwrap();
    ok(jai(&root, &["run", "app.jai"]));
}

#[test]
fn while_test_exports_preserve_partial_records_across_drains() {
    matrix(
        "while-partial-export",
        r#"
Pair :: struct { n: int; spare: int; }
count: int;
step :: () -> bool #expand {
    count += 1;
    ```last: Pair = ---;
    last.n = count;
    ``defer last.n += 7;
    return count % 2 == 1;
}
spin :: () #expand { while step() {} }
relay :: () -> bool #expand { spin(); return count < 4; }
probe :: () -> s32 {
    count = 0;
    while relay() {}
    if last.n != 11 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn while_test_exports_keep_each_capture_and_the_last_live_alias() {
    matrix(
        "while-test-exports",
        r#"
trace: int;
count: int;
step :: () -> bool #expand {
    count += 1;
    ``snap := count;
    ``defer trace = trace * 10 + snap;
    return count < 3;
}
spin :: () #expand { while step() {} }
next_digit :: (latest: **int) -> bool #expand {
    count += 1;
    ```digit := count;
    latest.* = *digit;
    ``defer {
        trace = trace * 10 + digit;
        digit += 4;
    }
    return count % 2 == 1;
}
pair :: (latest: **int) #expand { while next_digit(latest) {} }
more :: (latest: **int) -> bool #expand { pair(latest); return count < 4; }
clobber :: no_inline (value: int) -> int {
    pad: [128]int;
    for * pad it.* = value;
    return pad[value % 128];
}
observed: int;
probe :: no_inline () -> s32 {
    trace = 0;
    count = 0;
    { spin(); snap += 1; }
    if trace != 421 return 1;
    trace = 0;
    count = 0;
    latest: *int;
    defer {
        trace += clobber(17);
        observed = latest.*;
    }
    while more(*latest) {}
    if trace != 2143 || digit != 8 return 2;
    digit += 1;
    if latest != *digit || latest.* != 9 return 3;
    return 0;
}
check :: () -> s32 {
    if probe() != 0 return 4;
    if observed != 9 || trace != 2160 return 5;
    return 0;
}
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
    );
}

#[test]
fn braced_exports_keep_distinct_bindings_per_iteration() {
    matrix(
        "braced-exports",
        r#"
trace: int;
seed :: (value: int) #expand { ``digit := value; }
queue :: () #expand {
    for i: 1..2 {
        `one := i;
        seed(i);
        p := *`digit;
        `defer trace = trace * 100 + one * 10 + p.*;
        `digit += 2;
    }
}
probe :: no_inline () -> s32 {
    trace = 0;
    { queue(); }
    if trace != 2413 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn short_circuit_preserves_nested_cleanup_bindings() {
    matrix(
        "short-circuit-repost",
        r#"
post :: (total: *int) -> bool #expand {
    for i:1..2 `defer {
        a := i;
        b := i + 2;
        p := *b;
        ``defer total.* = total.* * 100 + a * 10 + p.*;
    }
    return true;
}
relay :: (total: *int, take: bool) #expand { ok := take && post(total); }
probe :: no_inline (take: bool) -> int {
    total := 0;
    { relay(*total, take); }
    return total;
}
#assert #run (probe(false) == 0 && probe(true) == 1324);
main :: () -> s32 {
    if probe(false) != 0 || probe(true) != 1324 return 1;
    return 0;
}
"#,
    );
}

#[test]
fn caller_defer_cannot_reenter_a_completed_loop_or_expansion() {
    let root = TestRoot::new("expired-control");
    for stmt in ["break", "return"] {
        let source = format!(
            "queue :: () #expand {{ for 1..2 {{ `defer {{ {stmt}; }} }} }}\n\
             main :: () {{ queue(); }}"
        );
        fs::write(root.join("app.jai"), source).unwrap();
        let output = jai(&root, &["check", "app.jai"]);
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("before this caller defer runs"),
            "{output:?}"
        );
    }
}

#[test]
fn override_operands_run_in_order_across_intrinsics_and_host_effects() {
    let root = TestRoot::new("special-call-context");
    fs::write(
        root.join("app.jai"),
        r#"
R :: #import "Runtime_Support";
#add_context tag: int;
#if OS == .WINDOWS C :: #system_library "ucrtbase";
else C :: #system_library "c";
abs :: (n: s32) -> s32 #foreign C;
count_bits :: (value: u8) -> u8 #intrinsic "llvm.ctpop.i8";
mark :: (n: *int, x: int) -> int { n.* = n.* * 10 + x; return x; }
probe :: () -> s32 {
    n: int;
    context.tag = 7;
    if count_bits(cast(u8) mark(*n,1),, tag=mark(*n,2)) != 1 return 1;
    R.write_string("",, tag=mark(*n,3));
    if abs(-7,, tag=mark(*n,4)) != 7 return 2;
    if n != 1234 || context.tag != 7 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    )
    .unwrap();
    ok(jai(&root, &["run", "app.jai"]));
}
