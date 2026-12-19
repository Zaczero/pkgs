//! Language and ABI regressions exercised through clean source compilation and native execution.

use std::fs;

use jai_test_support::TestRoot;

use super::{assert_success, jai, run_jai};

#[test]
fn fixed_arguments_capture_converted_bytes_in_expansion_and_specialization() {
    assert_success(&run_jai(
        r#"
ordinary :: (v: u8) -> u8 { return v; }
expanded :: (v: u8) -> u8 #expand { return v; }
baked :: ($v: u8) -> u8 { return v; }
automatic :: ($$v: u8) -> u8 { return v; }
is_text :: (v: Any) -> bool #expand { return v.type == type_info(string); }
probe :: () -> s32 {
    if ordinary("K") != 75 return 1;
    if expanded("K") != 75 return 2;
    if baked("K") != 75 return 3;
    if automatic("K") != 75 return 4;
    v: u8 = 12;
    if expanded(v) != 12 return 5;
    if !is_text("K") return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "converted-byte-arguments",
    ));
}

#[test]
fn fixed_arguments_capture_the_converted_value_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
MAP_FAILED :: cast(*void) -1;
relay :: (p: *u8) -> *u8 #expand { return p; }
fixed :: ($p: *u8) -> *u8 { return p; }
auto_fixed :: ($$p: *u8) -> *u8 { return p; }
widen :: (x: float32) -> float64 #expand { return cast(float64) x; }
Part :: struct { n: s32; }
Whole :: struct { before: s32; using #as part: Part; }
read :: (p: Part) -> s32 #expand { return p.n; }
read_fixed :: ($p: Part) -> s32 { return p.n; }
is_null :: ($p: *Part) -> bool { return p == null; }
probe :: () -> s32 {
    if relay(MAP_FAILED) != MAP_FAILED return 1;
    if fixed(MAP_FAILED) != MAP_FAILED return 2;
    if auto_fixed(MAP_FAILED) != MAP_FAILED return 3;
    if widen(16777217.0) != 16777216.0 return 4;
    W :: Whole.{11, Part.{27}};
    if read(W) != 27 return 5;
    if read_fixed(W) != 27 return 6;
    if !is_null(cast(*Whole) null) return 7;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "converted-fixed-arguments",
    ));
}

#[test]
fn explicitly_uninitialized_globals_support_writes_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
Record :: struct { index: int = 13; }
record: Record = ---;
ordinary: Record;
index: int = ---;
label: string = ---;
probe :: () -> s32 {
    label = "abc";
    index = label.count;
    record.index = index;
    if ordinary.index != 13 return 1;
    if record.index != 3 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "uninitialized-globals",
    ));
}

#[test]
fn uninitialized_storage_is_not_a_constant_expression() {
    let root = TestRoot::new("uninitialized-constant");
    fs::write(
        root.join("main.jai"),
        "label: string : ---; main :: () -> s32 { return cast(s32) label.count; }",
    )
    .unwrap();
    let output = jai(&root, &["check", "main.jai"]);
    assert!(!output.status.success());
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(
        diagnostic.contains("not a compile-time constant"),
        "{diagnostic}"
    );
}

#[test]
fn distinct_file_scope_types_do_not_convert_through_shared_storage() {
    let output = run_jai(
        r#"
Units :: #type,distinct s64;
Seconds :: #type,distinct s64;
main :: () { a: Units; b: Seconds = a; }
"#,
        "distinct-file-scope",
    );
    assert!(!output.status.success());
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(
        diagnostic.contains("cannot convert `Units` to `Seconds`"),
        "{diagnostic}"
    );
}

#[test]
fn overloaded_values_need_a_signature_before_conversion_to_any() {
    let root = TestRoot::new("any-overload");
    let definitions = r#"
S :: struct { op :: () {} op :: (n:s32) {} }
op :: () {}
op :: (n:s32) {}
sink :: (s:string, x:..Any) {}
sink :: (n:s32, x:..Any) {}
"#;
    for operand in ["S.op", "op", "alias"] {
        let source = format!(r#"{definitions}main :: () {{ alias :: op; sink("", {operand}); }}"#);
        fs::write(root.join("main.jai"), &source).unwrap();
        let output = jai(&root, &["check", "main.jai", "--diagnostics-jsonl-v1"]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let records = serde_json::Deserializer::from_slice(&output.stdout)
            .into_iter::<serde_json::Value>()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        let primary = records.iter().find(|r| r["role"] == "primary").unwrap();
        let start = source.rfind(operand).unwrap();
        assert_eq!(primary["range"]["start"], start, "{records:?}");
        assert_eq!(primary["range"]["end"], start + operand.len());
        assert!(
            primary["message"]
                .as_str()
                .unwrap()
                .contains("`Any` does not specify a procedure signature")
        );
        assert!(records.iter().any(|r| {
            r["message"]
                .as_str()
                .is_some_and(|s| s.contains("intended procedure type"))
        }));
    }
    for (alternatives, expected) in [
        (
            "sink :: (x:Any,n:int) {} sink :: (x:(),n:string) {}",
            "argument 2 cannot convert from `bool` to `string`",
        ),
        (
            "sink :: (x:s32,n:int) {} sink :: (x:u32,n:int) {} sink :: (x:s64,n:int) {} sink :: (x:u64,n:int) {} sink :: (x:Any,n:bool) {}",
            "`Any` does not specify a procedure signature",
        ),
    ] {
        let source = format!(
            "op :: () {{}} op :: (n:s32) {{}} {alternatives} main :: () {{ sink(op,true); }}"
        );
        fs::write(root.join("main.jai"), source).unwrap();
        let output = jai(&root, &["check", "main.jai", "--no-color"]);
        assert_eq!(output.status.code(), Some(1));
        let text = String::from_utf8_lossy(&output.stderr);
        assert!(
            text.contains(expected) && text.contains("`op` is overloaded"),
            "{text}"
        );
    }
    for body in [
        r#"main :: () { f: () = S.op; sink("", f); }"#,
        r#"sink :: (s:string, x:()) {} main :: () { sink("", op); }"#,
    ] {
        fs::write(root.join("main.jai"), format!("{definitions}{body}")).unwrap();
        assert_success(&jai(&root, &["check", "main.jai"]));
    }
}

#[test]
fn qualified_static_overloads_select_in_their_aggregate_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
Kind :: enum u8 { Byte; }
Pixel :: union tag: Kind {
    .Byte,, component: u8;
    Self :: Pixel;
    make :: (x: u8) -> Self { p: Self; p.tag = .Byte; p.component = x; return p; }
    make :: (x: float) -> Self { return inline Self.make(cast(u8)(x * 100)); }
}
Box :: struct(T: Type) {
    read :: (x: u8) -> T { return 1; }
    read :: (x: float) -> T { return 2; }
}
Maker :: struct {
    pick :: (x: u8) -> int { return 1; }
    pick :: (x: float) -> int { return 2; }
}
select :: Maker.pick;
probe :: () -> s32 {
    b: u8 = 7; f: float32 = .5;
    if Pixel.make(b).component != 7 return 1;
    if Pixel.make(f).component != 50 return 2;
    if Pixel.make(.25).component != 25 return 3;
    if Maker.pick(f) != 2 return 4;
    proc: (float) -> int = Maker.pick;
    if proc(f) != 2 return 5;
    if select(f) != 2 return 6;
    if Box(int).read(f) != 2 return 7;
    item: Box(u8);
    if item.read(f) != 2 return 8;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "qualified-static-overloads",
    ));
}

#[test]
fn qualified_static_overloads_reject_ties_and_exclude_enclosing_candidates() {
    let output = run_jai(
        r#"
#scope_file
choose :: (x: float32) {}
#scope_export
Inner :: struct {
    choose :: (x: u8) {}
    choose :: (x: float32) {}
    choose :: (x: float32) {}
}
Bytes :: struct { choose :: (x: u8) {} }
tied :: () { f: float = .25; Inner.choose(f); }
main :: () { f: float = .25; Bytes.choose(f); }
"#,
        "qualified-static-errors",
    );
    assert_eq!(output.status.code(), Some(1));
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(
        diagnostic.contains("call is ambiguous between"),
        "{diagnostic}"
    );
    assert!(
        diagnostic.contains("cannot convert from `float32` to `u8`"),
        "{diagnostic}"
    );
}

#[test]
fn string_literal_addresses_borrow_independent_descriptors() {
    assert_success(&run_jai(
        r#"
consume :: (cursor: *string, other: *string) -> bool {
    if cursor.* != "ab" return false;
    cursor.data += 1;
    cursor.count -= 1;
    return cursor.* == "b" && other.* == "ab";
}
probe :: () -> s32 {
    for 0..1 {
        if !consume(*"ab", *"ab") return 1;
    }
    single: *string = *"x";
    if single.* != "x" return 2;
    bytes: *u8 = "x";
    if bytes.* != 120 return 3;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
        "string-literal-addresses",
    ));
}

#[test]
fn string_literal_addresses_do_not_extend_to_named_strings_or_numbers() {
    for operand in ["TEXT", "42"] {
        let output = run_jai(
            &format!(r#"TEXT :: "ab"; main :: () {{ p := *{operand}; }}"#),
            "non-addressable-constant",
        );
        assert_eq!(output.status.code(), Some(1), "{operand}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("cannot take the address of a non-addressable value"),
            "{operand}: {output:?}"
        );
    }
}

#[test]
fn quoted_strings_construct_variants_without_displacing_exact_overloads() {
    assert_success(&run_jai(
        r#"
Filename :: #type,isa string;
Label :: #type,distinct string;
get_name :: () -> Filename { return "draft"; }
plain :: (name: Filename) -> string { return name; }
select_name :: (name: string) -> s32 { return 0; }
select_name :: (name: Filename) -> s32 { return 1; }
probe :: () -> s32 {
    name: Filename = "local";
    if plain(name) != "local" || plain("arg") != "arg" return 1;
    if plain(get_name()) != "draft" return 2;
    label: Label = "label";
    if cast(string) label != "label" return 3;
    if select_name(name) != 1 || select_name("literal") != 0 return 4;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
        "string-variants",
    ));
}

#[test]
fn variant_array_descriptor_fields_preserve_borrowed_storage() {
    assert_success(&run_jai(
        r#"
Row :: #type,distinct [2]s32;
Slice :: #type,isa []s32;
Buffer :: #type,isa [..]s32;
probe :: () -> s32 {
    row: Row;
    if row.count != 2 return 1;
    row.data[0] = 37;
    view: Slice;
    view.data = row.data;
    view.count = row.count;
    if view.count != 2 || view.data[0] != 37 return 2;
    buffer: Buffer;
    if buffer.capacity != 0 || buffer.count != 0 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "array-variant-fields",
    ));
}

#[test]
fn descriptor_fields_use_the_variant_place_for_calls_and_pointer_writes() {
    assert_success(&run_jai(
        r#"
Catalog :: struct { Title :: #type,isa string; }
NAME : Catalog.Title : "abc";
#assert NAME.count == 3;
get :: ($T: Type) -> T { name: T = "abc"; return name; }
probe :: () -> s32 {
    if cast(u8)get(Catalog.Title).count != 3 return 1;
    name := get(Catalog.Title);
    p := *name;
    p.count = 2;
    if name.count != 2 || name.data[1] != 98 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "variant-descriptor-fields",
    ));
}

#[test]
fn string_variant_construction_does_not_convert_typed_values_or_chain_literals() {
    for (body, expected) in [
        (
            r#"raw := "file"; name: Filename = raw;"#,
            "cannot convert `string` to `Filename`",
        ),
        (
            "name: Filename = RAW;",
            "cannot convert `string` to `Filename`",
        ),
        (
            "other: Path; name: Filename = other;",
            "cannot convert `Path` to `Filename`",
        ),
        (r#"b: Byte = "x";"#, "cannot convert `string` to `Byte`"),
    ] {
        let output = run_jai(
            &format!(
                r#"Filename :: #type,isa string;
                   Path :: #type,isa string;
                   Byte :: #type,distinct u8;
                   RAW : string : "file";
                   main :: () {{ {body} }}"#
            ),
            "string-variant-mismatch",
        );
        assert_eq!(output.status.code(), Some(1), "{body}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{body}: {output:?}"
        );
    }
}

#[test]
fn variant_constants_keep_overlay_storage_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
#import "Math";
Velocity3 :: #type,isa Vector3;
probe :: () -> s32 {
    v: Velocity3 = .{1, 2, 3};
    #assert type_of(v) == Velocity3;
    if v.x != 1 || v.y != 2 || v.z != 3 return 1;
    if v.xy.y != 2 || v.component[2] != 3 return 2;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
        "variant-constant-overlay",
    ));
}

#[test]
fn empty_variant_run_views_materialize_as_descriptors_in_globals_and_bodies() {
    assert_success(&run_jai(
        r#"
Bytes :: #type,isa []u8;
empty :: () -> Bytes { view: Bytes; return view; }
result :: #run empty();
global: Bytes = result;
probe :: () -> s32 {
    a := cast([]u8) result;
    b := cast([]u8) global;
    if a.count != 0 || a.data != null return 1;
    if b.count != 0 || b.data != null return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "run-empty-variant-view",
    ));
}

#[test]
fn packed_fields_and_masked_offsets_group_before_addition() {
    assert_success(&run_jai(
        r#"
#assert 1 << 12 - 1 == 4095;
#assert 8192 + 4097 & 0xfff == 8193;
probe :: (level: int, x: int, r: int, high: u64, low: u64, size: int, offset: int) -> s32 {
    mask := 1 << (12 + level * 9) - 1;
    if mask != 4095 return 1;
    if x - r >> 1 != 90 || x + r >> 1 != 110 return 2;
    packed := high << 32 + low;
    if packed >> 32 != high || packed & 0xffff_ffff != low return 3;
    if size + offset & 0xfff != 8193 return 4;
    if (size + offset) & 0xfff != 1 return 5;
    if 1 << (12 - 1) != 2048 return 6;
    return 0;
}
#assert #run probe(0, 100, 20, 33, 7, 8192, 4097) == 0;
main :: () -> s32 { return probe(0, 100, 20, 33, 7, 8192, 4097); }
"#,
        "shift-mask-grouping",
    ));
}

#[test]
fn integer_subtype_widening_preserves_value_and_overload_preference() {
    assert_success(&run_jai(
        r#"
User_Code :: #type,isa s32;
Index :: #type,isa u16;
Sub :: #type,isa Index;
accept :: (n: s64) -> s64 { return n; }
forward :: (n: User_Code) -> s64 { return n; }
width :: (n: s64) -> s32 { return 64; }
width :: (n: s32) -> s32 { return 32; }
keep :: (n: s64) -> s64 { return n; }
keep :: (n: $T) -> T { return n; }
BAD : User_Code : -1;
WIDE : s64 : BAD;
#assert WIDE == -1;
probe :: (code: User_Code, sub: Sub) -> s32 {
    wide: s64 = code;
    if wide != -2147483648 || forward(code) != wide return 1;
    if accept(code) != wide || accept(sub) != 65535 return 2;
    if width(code) != 32 || width(sub) != 32 return 3;
    if type_of(keep(code)) != User_Code return 4;
    if cast(s16) BAD != -1 return 5;
    return 0;
}
#assert #run probe(-2147483648, 65535) == 0;
main :: () -> s32 { return probe(-2147483648, 65535); }
"#,
        "integer-subtype-widening",
    ));
}

#[test]
fn integer_subtype_widening_requires_an_unbroken_isa_path_and_full_range() {
    for (body, expected) in [
        ("x: s64 = token;", "`Token` to `s64`"),
        ("x: s64 = hidden;", "`Hidden` to `s64`"),
        ("x: Wide = n;", "`Number` to `Wide`"),
        ("x: Wide = raw;", "`s32` to `Wide`"),
        ("x: Number = raw;", "`s32` to `Number`"),
        ("x: s16 = n;", "`Number` to `s16`"),
        ("x: u64 = n;", "`Number` to `u64`"),
        ("x: s16 = SMALL;", "`Number` to `s16`"),
        ("x: float64 = ratio;", "`Ratio` to `float64`"),
    ] {
        let output = run_jai(
            &format!(
                "Number :: #type,isa s32;
                 Wide :: #type,isa s64;
                 Token :: #type,distinct s32;
                 Hidden :: #type,isa Token;
                 Ratio :: #type,isa float32;
                 SMALL : Number : 1;
                 main :: () {{
                     token: Token; hidden: Hidden; n: Number; ratio: Ratio; raw: s32;
                     {body}
                 }}"
            ),
            "integer-subtype-widening-rejection",
        );
        assert_eq!(output.status.code(), Some(1), "{body}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(&format!("cannot convert {expected}")),
            "{body}: {output:?}"
        );
    }
}

#[test]
fn integer_subtype_indices_preserve_conversion_and_bounds() {
    assert_success(&run_jai(
        r#"
File_Id :: #type,isa u32;
Sub :: #type,isa File_Id;
probe :: (id: File_Id, next: Sub) -> s32 {
    values: [3]u8 = .[4, 5, 6];
    info: []u8 = values;
    p := *values[0];
    info[id-1] += 7;
    if values[next] != 12 || p[id-1] != 12 || "abc"[next] != #char "b" return 1;
    return 0;
}
#assert #run probe(2, 1) == 0;
main :: () -> s32 { return probe(2, 1); }
"#,
        "integer-subtype-index",
    ));
    for (definition, diagnostic) in [
        ("#type,isa u32", "array index 3 is out of bounds"),
        ("#type,isa float32", "index must be an integer"),
        ("#type,distinct u32", "index must be an integer"),
        ("#type,isa Token", "index must be an integer"),
    ] {
        let output = run_jai(
            &format!(
                "Token :: #type,distinct u32; Index :: {definition};
             main :: () {{ a: [3]u8; b := a[cast(Index) 3]; }}"
            ),
            "integer-subtype-rejection",
        );
        assert_eq!(output.status.code(), Some(1), "{definition}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{definition}: {output:?}"
        );
    }
}

#[test]
fn zero_stride_elements_share_an_address_without_touching_neighbors() {
    assert_success(&run_jai(
        r#"
Empty :: struct {}
Record :: struct { left: u8; items: [3]Empty; right: u8; }
probe :: (i: int) -> s32 {
    r: Record;
    r.left = 17;
    r.right = 43;
    r.items[i] = r.items[0];
    if *r.items[i] != *r.items[0] return 1;
    if cast(*u8) *r.items[i] != *r.right return 2;
    if r.left != 17 || r.right != 43 return 3;
    return 0;
}
#assert #run probe(2) == 0;
main :: () -> s32 { return probe(2); }
"#,
        "zero-stride-empty",
    ));
}

#[test]
fn zero_stride_void_literal_preserves_count_and_indexed_arguments() {
    assert_success(&run_jai(
        r#"
consume :: (x: void) -> int { return size_of(type_of(x)); }
probe :: (i: int) -> bool {
    x: void;
    items := void.[x, x, x];
    return items.count == 3 && consume(ifx i == 2 then items[1] else items[0]) == 0 && *items[0] == *items[i];
}
#assert #run probe(2);
main :: () -> s32 { if !probe(2) return 1; return 0; }
"#,
        "zero-stride-literal",
    ));
}

#[test]
fn zero_stride_indexing_still_checks_the_element_count() {
    for (entry, expected) in [
        (
            "#assert #run probe(-1); main :: () {}",
            "array index -1 is out of bounds",
        ),
        (
            "main :: () { ok := probe(3); }",
            "array index 3 out of bounds (count 3)",
        ),
    ] {
        let output = run_jai(
            &format!(
                "Empty :: struct {{}}
probe :: (i: int) -> bool {{ x: [3]Empty; return *x[i] == *x[0]; }}
{entry}"
            ),
            "zero-stride-bounds",
        );
        assert!(!output.status.success());
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(diagnostic.contains(expected), "{diagnostic}");
    }
}

#[test]
fn distinct_pointer_null_and_conditions_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
Token :: #type,distinct *u8;
Nested :: #type,distinct Token;
empty :: (t: Token) -> bool { return !t && t == null; }
probe :: () -> s32 {
    t: Token = null;
    if t || !empty(null) || null != t return 1;
    byte: u8;
    t = cast(Token) *byte;
    if !t || empty(t) || t == null return 2;
    copy := t;
    #assert type_of(copy) == Token;
    if !(copy && copy == t) return 3;
    t = null;
    if copy == t || !empty(t) return 4;
    nested: Nested = null;
    if nested || nested != null return 5;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
        "distinct-pointer",
    ));
}

#[test]
fn distinct_pointer_null_does_not_convert_typed_pointers() {
    for (body, expected) in [
        (
            "p: *u8 = null; t: Token = p;",
            "cannot convert `*u8` to `Token`",
        ),
        ("t: Token; p: *u8 = t;", "cannot convert `Token` to `*u8`"),
        (
            "t: Token; o: Other = t;",
            "cannot convert `Token` to `Other`",
        ),
        (
            "t: Token; o: Other; if t == o return;",
            "cannot combine `Token` and `Other`",
        ),
    ] {
        let output = run_jai(
            &format!(
                "Token :: #type,distinct *u8; Other :: #type,distinct *u8;
                 main :: () {{ {body} }}"
            ),
            "distinct-pointer-mismatch",
        );
        assert_eq!(output.status.code(), Some(1), "{body}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{body}: {output:?}"
        );
    }
}

#[test]
fn distinct_fixed_array_indexes_original_storage_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
Triple :: #type,distinct [3]u8;
make :: (i: int) -> Triple {
    result: Triple;
    result[0] = 9;
    result[i] = result[0];
    p: *u8 = *result[i];
    p.* += 7;
    return result;
}
probe :: () -> s32 {
    a := make(2);
    #assert type_of(a) == Triple;
    if a[0] != 9 || a[1] != 0 || a[2] != 16 return 1;
    if make(1)[1] != 16 return 2;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
        "distinct-fixed-array",
    ));
}

#[test]
fn distinct_fixed_array_preserves_bounds_identity_and_temporary_rules() {
    for (body, expected) in [
        ("a: Triple; a[3] = 0;", "array index 3 is out of bounds"),
        (
            "a: Triple; b: Other = a;",
            "cannot convert `Triple` to `Other`",
        ),
        ("make()[0] = 9;", "assignment target is not writable"),
        (
            "p := *make()[0];",
            "cannot take the address of a non-addressable value",
        ),
    ] {
        let output = run_jai(
            &format!(
                "Triple :: #type,distinct [3]u8; Other :: #type,distinct [3]u8;
                 make :: () -> Triple {{ a: Triple; return a; }}
                 main :: () {{ {body} }}"
            ),
            "distinct-fixed-array-mismatch",
        );
        assert_eq!(output.status.code(), Some(1), "{body}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{body}: {output:?}"
        );
    }
}

#[test]
fn distinct_integer_masks_retain_the_variant_in_folding_run_and_native_code() {
    assert_success(&run_jai(
        r#"
Packed :: #type,distinct u16;
Offset :: #type,distinct s8;
#assert (cast(Packed) 0x8001 << 1) == 2;
#assert (~cast(Packed) 1) == 0xfffe;
#assert (cast(Packed) 0x1000 | cast(u16) 0x25) == 0x1025;
#assert cast(s8) (ifx cast(Packed) 0 then cast(Packed) 1) == 0;
probe :: (hi: u8, low: u16, count: u64, offset: Offset) -> s32 {
    word := cast(Packed) (cast(u16) hi << 8) | low;
    mask := cast(u16) 0x1f;
    field := (word >> count) & mask;
    #assert type_of(word) == Packed;
    #assert type_of(word >> count) == Packed;
    #assert type_of(field) == Packed;
    if cast(u16) word != 0x8123 || field != 9 return 1;
    prior := ifx field then field - 1;
    if !prior || 3 * prior + 2 != 26 || prior - prior != 0 return 2;
    word &= ~0xff;
    word |= low;
    word ^= mask;
    if word != 0x813c return 3;
    word >>= 8;
    if word != 0x81 || ~word != 0xff7e return 4;
    if offset >> 1 != -4 || offset >> 256 != -1 return 5;
    return 0;
}
RESULT :: #run probe(0x81, 0x23, 5, -8);
#assert RESULT == 0;
main :: () -> s32 { return probe(0x81, 0x23, 5, -8); }
"#,
        "distinct-integer-masks",
    ));
}

#[test]
fn compound_group_captures_each_old_value_before_the_next_address() {
    assert_success(&run_jai(
        r#"
first :: (a: *u32, trace: *s32) -> *u32 {
    trace.* = trace.* * 10 + 1;
    return a;
}
second :: (a: *u32, b: *u32, trace: *s32) -> *u32 {
    trace.* = trace.* * 10 + 2;
    a.* = 20;
    return b;
}
next :: (a: *u32, b: *u32, trace: *s32) -> u32 {
    trace.* = trace.* * 10 + 3;
    a.* = 30;
    b.* = 40;
    return 1;
}
probe :: () -> s32 {
    a: u32 = 10;
    b: u32 = 2;
    trace: s32;
    first(*a, *trace).*, second(*a, *b, *trace).* += next(*a, *b, *trace);
    if trace != 123 return 1;
    if a != 11 return 2;
    if b != 3 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "compound-group-order",
    ));
}

#[test]
fn compound_group_captures_places_then_evaluates_positional_inputs() {
    assert_success(&run_jai(
        r#"
State :: struct { a: int = 10; b: int = 20; trace: int; }
first :: (s: *State) -> *int { s.trace = 10 * s.trace + 1; return *s.a; }
second :: (s: *State) -> *int { s.trace = 10 * s.trace + 2; s.a = 100; return *s.b; }
input :: (s: *State, tag: s32) -> s32 {
    s.trace = 10 * s.trace + tag;
    if tag == 3 { s.a = 1000; s.b = 2000; }
    if tag == 4 return 7;
    return tag;
}
triple :: (s: *State) -> s32, s32, s32 {
    return input(s, 3), input(s, 5), input(s, 4);
}
probe :: (tuple: bool) -> bool {
    s: State;
    if tuple {
        first(*s).*, _, second(*s).* += input(*s, 3), input(*s, 5), input(*s, 4);
    } else {
        first(*s).*, _, second(*s).* += triple(*s);
    }
    if s.trace != 12354 || s.a != 13 || s.b != 27 return false;
    s.a, s.b += s.b, s.a;
    if s.a != 40 || s.b != 40 return false;
    s.a, s.a += 3, 7;
    if s.a != 47 return false;
    s.trace = 0;
    _, _ += triple(*s);
    return s.trace == 354;
}
verify :: () -> bool { return probe(true) && probe(false); }
#assert #run verify();
main :: () -> s32 { if !verify() return 1; return 0; }
"#,
        "compound-group-positional-order",
    ));
}

#[test]
fn compound_group_applies_positional_operand_rules() {
    assert_success(&run_jai(
        r#"
Count :: enum u64 { WIDE :: 256; }
counts :: () -> Count, u8 { return .WIDE, 2; }
updates :: () -> s32, int { return 7, 11; }
probe :: () -> bool {
    a: u8 = 9;
    b: u16 = 3;
    a, b <<= counts();
    if a != 0 || b != 12 return false;
    a, b <<= 1, 256;
    if a != 0 || b != 0 return false;
    x: s8 = -1;
    y: s16 = -1;
    x, y &= 0xff, 0x7f;
    if x != -1 || y != 127 return false;
    c: int = 30;
    d: int = 50;
    c, d += #run updates();
    return c == 37 && d == 61;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        "compound-group-positional-operands",
    ));
}

#[test]
fn compound_group_accepts_eager_boolean_bitwise_updates() {
    assert_success(&run_jai(
        r#"
scan_delimiters :: (text: string) -> s32 {
    has_colon := false;
    has_comma := false;
    for 0..text.count-1 {
        byte := text.data[it];
        has_colon, has_comma |= byte == #char ":", byte == #char ",";
    }
    return cast(s32) has_colon + 2 * cast(s32) has_comma;
}
verify :: () -> bool {
    return scan_delimiters("a:b") == 1 && scan_delimiters("a,b") == 2
        && scan_delimiters("a:b,c") == 3;
}
#assert #run verify();
main :: () -> s32 { if !verify() return 1; return 0; }
"#,
        "compound-group-boolean-bitwise",
    ));
}

#[test]
fn compound_group_prepares_one_scalar_for_each_builtin_operand_type() {
    assert_success(&run_jai(
        r#"
count :: (calls: *s32) -> u64 { calls.* += 1; return 256; }
mask :: (calls: *s32) -> u32 { calls.* += 1; return 0x80000000; }
probe :: () -> s32 {
    calls: s32;
    narrow: u8 = 9;
    other: u16 = 3;
    narrow, _, other <<= count(*calls);
    if calls != 1 || narrow != 0 || other != 0 return 1;
    signed: s32 = -1;
    unsigned: u32 = 0xffffffff;
    signed, unsigned &= mask(*calls);
    if calls != 2 || signed != -2147483648 || unsigned != 0x80000000 return 2;
    small: s8 = -1;
    wider: s16 = -1;
    small, wider &= 0xff;
    if small != -1 || wider != 255 return 3;
    _, _ &= mask(*calls);
    if calls != 3 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "compound-group-builtin-operands",
    ));
}

#[test]
fn compound_group_preserves_enum_count_width() {
    assert_success(&run_jai(
        r#"
Count :: enum u64 { WIDE :: 256; }
Flags :: enum_flags u8 { POSITION :: 2; }
next :: (calls: *s32, count: Count) -> Count { calls.* += 1; return count; }
probe :: (count: Count, flags: Flags) -> s32 {
    calls: s32;
    narrow: u8 = 9;
    wide: u16 = 3;
    narrow, _, wide <<= next(*calls, count);
    if calls != 1 || narrow != 0 || wide != 0 return 1;
    a: u8 = 9;
    b: u8 = 3;
    position: u8 = flags;
    a, b <<= position;
    if a != 36 || b != 12 return 2;
    return 0;
}
#assert #run probe(Count.WIDE, Flags.POSITION) == 0;
main :: () -> s32 { return probe(Count.WIDE, Flags.POSITION); }
"#,
        "compound-group-enum-counts",
    ));
}

#[test]
fn grouped_conversion_diagnostics_identify_the_result_and_operand() {
    let root = TestRoot::new("grouped-result-diagnostics");
    let definitions = r#"
pair :: () -> int, string { return 7, "name"; }
triple :: () -> int, bool, int { return 7, true, 9; }
"#;
    for (body, operand, message) in [
        (
            "forward :: () -> int, bool { return pair(); } main :: () { a, b := forward(); }",
            "pair()",
            "forwarded result 2: cannot convert `string` to `bool`",
        ),
        (
            "forward :: () -> int, bool { return triple(); } main :: () { a, b := forward(); }",
            "triple()",
            "forwarded call returns 3 results, but this procedure declares 2",
        ),
        (
            "main :: () { a: int; b: bool; a, b = pair(); }",
            "pair()",
            "result 2 for assignment: cannot convert `string` to `bool`",
        ),
        (
            "main :: () { a: int; b: int; c: int; a, b, c = pair(); }",
            "pair()",
            "more assignment targets than call results: 3 targets, 2 results",
        ),
    ] {
        let source = format!("{definitions}{body}");
        fs::write(root.join("main.jai"), &source).unwrap();
        let output = jai(&root, &["check", "main.jai", "--diagnostics-jsonl-v1"]);
        assert_eq!(output.status.code(), Some(1), "{body}: {output:?}");
        let primary = serde_json::Deserializer::from_slice(&output.stdout)
            .into_iter::<serde_json::Value>()
            .map(Result::unwrap)
            .find(|row| row["role"] == "primary")
            .unwrap();
        assert_eq!(primary["message"], message, "{body}: {output:?}");
        let start = source.find(operand).unwrap();
        assert_eq!(primary["range"]["start"], start, "{body}: {output:?}");
        assert_eq!(primary["range"]["end"], start + operand.len());
    }

    fs::write(
        root.join("main.jai"),
        format!(
            "{definitions}\nforward :: () -> int, string {{ return pair(); }}\n\
             main :: () {{ a: int; b: string; a, b = forward(); }}"
        ),
    )
    .unwrap();
    assert_success(&jai(&root, &["check", "main.jai"]));
}

#[test]
fn compound_group_preserves_directional_conversions_and_divisor_diagnostics() {
    for (body, expected) in [
        ("a, a <<= Flag.TWO;", "expected integer operand"),
        (
            "a, b /= 0;",
            "integer division by a compile-time constant zero",
        ),
        (
            "a, b %= 0;",
            "integer modulo by a compile-time constant zero",
        ),
        (
            "a, b /= 1, 0;",
            "integer division by a compile-time constant zero",
        ),
        (
            "a, b += 1, 2, 3;",
            "parallel assignment must have one value per target",
        ),
        (
            "a, b, b += pair();",
            "more assignment targets than call results",
        ),
        ("a, b += required();", "result 3 is marked `#must`"),
        (
            "a, b += next(*calls);",
            "assignment target 1: cannot convert `u32` to `u8`",
        ),
        (
            "a, b &= next(*calls);",
            "assignment target 1: cannot convert `u32` to `u8`",
        ),
    ] {
        let output = run_jai(
            &format!(
                "Flag :: enum_flags u8 {{ TWO :: 2; }}
                 next :: (calls: *s32) -> u32 {{ calls.* += 1; return 2; }}
                 pair :: () -> u8, u32 {{ return 1, 2; }}
                 required :: () -> u8, u32, u32 #must {{ return 1, 2, 3; }}
                 main :: () {{ a: u8 = 4; b: u32 = 8; calls: s32; {body} }}"
            ),
            "compound-group-invalid-operand",
        );
        assert_eq!(output.status.code(), Some(1), "{body}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{body}: {output:?}"
        );
    }
}

#[test]
fn explicit_cast_of_a_sum_accepts_the_exact_underlying_integer() {
    assert_success(&run_jai(
        r#"
Index :: #type,distinct s64;
#assert (cast(s64) 7 + cast(Index) 2).(Index) == 9;
probe :: (page: s64, slot: Index) -> s32 {
    offset := (page * 32 + slot).(Index);
    #assert type_of(offset) == Index;
    if offset != 91 return 1;
    if cast(Index) (slot + page) != -2 return 2;
    return 0;
}
#assert #run probe(3, -5) == 0;
main :: () -> s32 { return probe(3, -5); }
"#,
        "distinct-integer-sum",
    ));
}

#[test]
fn distinct_integer_operations_do_not_admit_other_conversions() {
    for (body, expected) in [
        ("word = bits;", "cannot convert `u16` to `Packed`"),
        ("bits = word;", "cannot convert `Packed` to `u16`"),
        (
            "x := word + bits;",
            "operands do not share a compatible type",
        ),
        (
            "x := bits + word;",
            "operands do not share a compatible type",
        ),
        (
            "x: Packed = bits + word;",
            "operands do not share a compatible type",
        ),
        (
            "x := (bits - word).(Packed);",
            "operands do not share a compatible type",
        ),
        (
            "x := (bits + other).(Packed);",
            "operands do not share a compatible type",
        ),
        (
            "x := (word + other).(Packed);",
            "operands do not share a compatible type",
        ),
        (
            "signed: s16; x := (word + signed).(Packed);",
            "operands do not share a compatible type",
        ),
        (
            "x := (word + wide).(Packed);",
            "operands do not share a compatible type",
        ),
        (
            "x := (bits + word + 1).(Packed);",
            "operands do not share a compatible type",
        ),
        (
            "x := word | other;",
            "operands do not share a compatible type",
        ),
        (
            "x := word & wide;",
            "operands do not share a compatible type",
        ),
        (
            "word |= 65536;",
            "cannot convert integer literal `65536` to `Packed`",
        ),
    ] {
        let output = run_jai(
            &format!(
                "Packed :: #type,distinct u16; Other :: #type,distinct u16;
                 main :: () {{ word: Packed; bits: u16; other: Other; wide: u32; {body} }}"
            ),
            "distinct-integer-mismatch",
        );
        assert_eq!(output.status.code(), Some(1), "{body}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{body}: {output:?}"
        );
    }
}

#[test]
fn dotted_literal_entries_select_storage_and_evaluate_once_in_order() {
    assert_success(&run_jai(
        r#"
Cell :: struct { left := 3; right := 4; rest := 5; }
Row :: struct { cell: Cell = .{rest = 8}; }
Grid :: struct { first: Row; second: Row; }
initial := Grid.{first.cell.left = 7, second.cell.right = 6};
next :: (n: *int) -> int { n.* += 1; return n.*; }
probe :: () -> s32 {
    if initial.first.cell.left != 7 || initial.first.cell.right != 4 return 1;
    if initial.second.cell.right != 6 || initial.second.cell.rest != 8 return 2;
    n: int;
    first: Row;
    g := Grid.{first.cell.right = next(*n), second.cell.left = next(*n), first.cell.left = next(*n)};
    if n != 3 || g.first.cell.right != 1 || g.second.cell.left != 2 || g.first.cell.left != 3 return 3;
    if first.cell.right != 4 || g.first.cell.rest != 8 || g.second.cell.right != 4 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "dotted-literal-entries",
    ));
}

#[test]
fn resizable_array_header_defaults_and_qualified_entries_share_storage() {
    assert_success(&run_jai(
        r#"
#import "Basic";
Batch :: struct { jobs: [..] u16; jobs.allocator = temp; marker: int; }
saved: Batch;
Raw :: struct { jobs: [..]void; jobs.allocator = temp; }
raw: Raw;
next :: (n: *int) -> int { n.* += 1; return n.*; }
choose :: (n: *int) -> Allocator { if next(n) == 1 return .{}; return temp; }
probe :: () -> s32 {
    if raw.jobs.data != null || raw.jobs.allocator.proc != temp.proc return 7;
    if saved.jobs.allocator.proc != temp.proc return 5;
    if saved.jobs.count != 0 || saved.jobs.data != null || saved.jobs.capacity != 0 return 6;
    b: Batch;
    if b.jobs.count != 0 || b.jobs.data != null || b.jobs.allocated != 0 return 1;
    if b.jobs.allocator.proc != temp.proc return 2;
    array_add(*b.jobs, 27);
    if b.jobs[0] != 27 || b.jobs.allocator.proc != temp.proc return 3;
    jobs: int = 7;
    n: int;
    c := Batch.{jobs.allocator = choose(*n), marker = next(*n)};
    if jobs != 7 || n != 2 || c.marker != 2 || c.jobs.allocator.proc != null return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "array-header-defaults",
    ));
}

#[test]
fn nested_array_header_overrides_preserve_inherited_slots() {
    assert_success(&run_jai(
        r#"
#import "Basic";
Arr :: [..]u16;
Core :: struct { jobs: [2]Arr; jobs[0].allocator = temp; jobs[1].allocator = temp; }
Wrap :: struct { using core: Core; core.jobs[0].capacity = 31; }
saved: Wrap;
make :: (cap: int) -> Wrap { return .{ jobs[0].allocated = cap }; }
probe :: () -> s32 {
    if saved.jobs[0].allocator.proc != temp.proc return 1;
    if saved.jobs[0].capacity != 31 || saved.jobs[1].capacity != 0 return 2;
    if saved.jobs[0].data != null || saved.jobs[0].count != 0 return 3;
    c := make(17);
    if c.jobs[0].capacity != 17 || c.jobs[0].allocator.proc != temp.proc return 4;
    if c.jobs[1].allocator.proc != temp.proc || c.jobs[1].capacity != 0 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "nested-array-header-defaults",
    ));
}

#[test]
fn promoted_and_explicit_array_header_paths_cannot_initialize_one_slot_twice() {
    let output = run_jai(
        r#"
#import "Basic";
Core :: struct { jobs: [2][..]u16; }
Wrap :: struct { using core: Core; }
main :: () { c := Wrap.{ jobs[0].capacity = 0, core.jobs[0].allocated = 0 }; }
"#,
        "array-header-duplicate-path",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("field initialized twice"),
        "{output:?}"
    );
}

#[test]
fn indexed_literal_entries_preserve_neighbors_in_constants_run_and_native_code() {
    assert_success(&run_jai(
        r#"
Box :: union {
    struct { low, high: u64; }
    bytes: [16]u8;
}
R :: Box.{bytes[15] = 0xe1};
#assert R.bytes[14] == 0 && R.bytes[15] == 0xe1;
Cell :: struct { left := 4; right := 5; }
Row :: struct { cells: [3]Cell; cells[1].right = 17; }
Grid :: struct { using row: Row; }
G :: Grid.{cells[1].left = 7, row.cells[2].right = 8};
#assert G.cells[1].left == 7 && G.cells[1].right == 17 && G.cells[2].right == 8;
next :: (n: *int) -> int { n.* += 1; return n.*; }
probe :: () -> s32 {
    b := R;
    if b.bytes[14] != 0 || b.bytes[15] != 0xe1 return 1;
    n: int;
    g := Grid.{cells[2].right = next(*n), row.cells[1].left = next(*n), cells[2].left = next(*n)};
    if n != 3 || g.cells[2].right != 1 || g.cells[1].left != 2 || g.cells[2].left != 3 return 2;
    if g.cells[0].left != 4 || g.cells[1].right != 17 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "indexed-literal-entries",
    ));
}

#[test]
fn indexed_literal_entries_select_a_nested_payload_once() {
    assert_success(&run_jai(
        r#"
Box :: union { word: u32 = 0xffffffff; bytes: [4]u8; }
Grid :: struct { rows: [2]Box; }
A :: Grid.{rows[0].bytes[1] = 4};
#assert A.rows[0].bytes[0] == 0 && A.rows[0].bytes[1] == 4;
probe :: (v: u8) -> s32 {
    g := Grid.{rows[0].bytes[1] = v, rows[0].bytes[2] = 8};
    if g.rows[0].bytes[0] != 0 || g.rows[0].bytes[1] != v || g.rows[0].bytes[2] != 8 return 1;
    if g.rows[1].word != 0xffffffff return 2;
    return 0;
}
#assert #run probe(7) == 0;
main :: () -> s32 { return probe(7); }
"#,
        "indexed-literal-union",
    ));
}

#[test]
fn indexed_literal_entries_require_distinct_in_bounds_inline_storage() {
    for (entries, expected) in [
        (
            "items[1] = 2, row.items[0 + 1] = 3",
            "field initialized twice",
        ),
        ("items = .[1, 2], items[1] = 3", "field initialized twice"),
        ("items[2] = 1", "index 2 is out of bounds"),
        ("items[-1] = 1", "index -1 is out of bounds"),
        ("items[i] = 1", "initializer index must be constant"),
        ("view[0] = 1", "element initializers require a fixed array"),
        ("items[0] = 256", "`256` is outside the range of `u8`"),
    ] {
        let output = run_jai(
            &format!(
                "Row :: struct {{ items: [2]u8; }} Grid :: struct {{ using row: Row; view: []u8; }}
                 main :: () {{ i: int; g := Grid.{{{entries}}}; }}"
            ),
            "indexed-literal-error",
        );
        assert_eq!(output.status.code(), Some(1), "{entries}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{entries}: {output:?}"
        );
    }
}

#[test]
fn aggregate_body_defaults_follow_subobjects_in_constants_run_and_native_code() {
    assert_success(&run_jai(
        r#"
Base :: struct { tag: Type; a := 8; b := 9; }
Cell :: struct { value := 5; other := 6; }
Derived :: struct {
    using #as base: Base;
    base.tag = Derived;
    base.a = 11;
    cells: [3]Cell;
    cells[2].other = 19;
    cells[0].value = 17;
}
entries :: (n: int) -> string {
    if n == 4 return "items[3] = 4; items[0] = 1;";
    return "items[1] = 2;";
}
Row :: struct(N: int) {
    items: [N]float;
    #insert #run entries(N);
}
D :: Derived.{b = 13};
#assert D.tag == Derived && D.a == 11 && D.base.b == 13;
#assert D.cells[0].value == 17 && D.cells[1].other == 6 && D.cells[2].other == 19;
R :: Row(4).{};
#assert R.items[0] == 1 && R.items[1] == 0 && R.items[3] == 4;
next :: (n: *int) -> int { n.* += 1; return n.*; }
probe :: () -> s32 {
    d: Derived;
    if d.tag != Derived || d.a != 11 || d.b != 9 return 1;
    if d.cells[0].value != 17 || d.cells[1].value != 5 || d.cells[2].other != 19 return 2;
    n: int;
    partial := Derived.{b = next(*n), a = next(*n)};
    if n != 2 || partial.a != 2 || partial.b != 1 || partial.tag != Derived return 3;
    whole := Derived.{base = .{tag = Base, b = next(*n)}};
    if whole.tag != Base || whole.a != 8 || whole.b != 3 return 4;
    small: Row(2);
    large: Row(4);
    if small.items[0] != 0 || small.items[1] != 2 return 5;
    if large.items[0] != 1 || large.items[2] != 0 || large.items[3] != 4 return 6;
    replaced := Row(4).{items = .[9, 8, 7, 6]};
    if replaced.items[0] != 9 || replaced.items[3] != 6 return 7;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "aggregate-body-defaults",
    ));
}

#[test]
fn aggregate_body_defaults_require_distinct_typed_constant_destinations_and_values() {
    for (assignment, expected) in [
        ("base.a = 1; a = 2;", "field initialized twice"),
        (
            "jobs.allocated = 0; jobs.capacity = 0;",
            "field initialized twice",
        ),
        ("jobs[0] = 4;", "element initializers require a fixed array"),
        ("base.missing = 1;", "unknown initializer field missing"),
        ("items[2] = 1;", "index 2 is out of bounds"),
        ("items[0] = 256;", "`256` is outside the range of `u8`"),
        ("items[i] = 1;", "default index must be constant"),
        ("base.a = produce();", "field default is not constant"),
    ] {
        let output = run_jai(
            &format!(
                "Base :: struct {{ a: int; }} i: int; produce :: () -> int {{ return 4; }}
                 Derived :: struct {{ using base: Base; items: [2]u8; jobs: [..]u16; {assignment} }}
                 main :: () {{ d: Derived; }}"
            ),
            "aggregate-body-default-error",
        );
        assert_eq!(output.status.code(), Some(1), "{assignment}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{assignment}: {output:?}"
        );
    }
}

#[test]
fn embedded_union_keeps_its_reflection_boundary_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
#import "Basic";
Packet :: struct {
    struct { prefix: int; }
    union { number: int; text: string; }
}
probe :: () -> s32 {
    fields := type_info(Packet).members;
    if fields.count != 2 || fields[0].name != "prefix" return 1;
    if fields[1].name != "" || fields[1].offset_in_bytes != size_of(int) return 2;
    child := cast(*Type_Info_Struct) fields[1].type;
    if !(child.textual_flags & .UNION) || child.tagged_union_bindings.count != 0 return 3;
    if child.members.count != 2 || child.members[1].name != "text" return 4;
    packet: Packet;
    packet.prefix = 5;
    packet.number = 10;
    if sprint("%", packet) != "{5, (untagged union)}" return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "embedded-union-reflection",
    ));
}

#[test]
fn anonymous_local_unions_share_one_place_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
next_word :: (n: *int) -> u64 {
    n.* += 1;
    if n.* == 1 return 0x1111111111111111;
    return 0x2222222222222222;
}
fill :: (n: *int) -> [16]u8 {
    union { bytes: [16]u8; words: [2]u64; }
    words[0] = next_word(n);
    words[1] = next_word(n);
    bytes[6] |= 0x40;
    bytes[8] &= 0x0f;
    return bytes;
}
probe :: () -> s32 {
    n: int;
    bytes := fill(*n);
    if n != 2 || bytes[0] != 0x11 || bytes[6] != 0x51 || bytes[8] != 2 || bytes[15] != 0x22 return 1;
    first := 42;
    for 0..1 {
        union { first: u16 = 0x1234; pair: [2]u8; }
        if pair[0] != 0x34 return 2;
        first = 0x5678;
        low := *pair[0];
        low.* += 1;
        if first != 0x5679 return 3;
    }
    if first != 42 return 4;
    #if false { union { bad: Unknown; } }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "anonymous-local-union",
    ));
}

#[test]
fn anonymous_local_union_respects_scope_and_default_selection() {
    for (body, expected) in [
        (
            "{ union { word: u16; bytes: [2]u8; } word = 15; } bytes[0] = 4;",
            "undeclared name bytes",
        ),
        (
            "union { a: u16 = 1; b: u8 = 2; }",
            "competing default payloads `a` and `b`",
        ),
        (
            "union { struct { x: u16; } struct { x: u8; } }",
            "ambiguous promoted field `x`",
        ),
    ] {
        let output = run_jai(
            &format!("main :: () {{ {body} }}"),
            "anonymous-local-union-error",
        );
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{output:?}"
        );
    }
}

#[test]
fn checked_run_preserves_named_record_argument_and_return() {
    assert_success(&run_jai(
        r#"
Triple :: struct { x, y, z: float64; }
shift :: (value: Triple) -> Triple #c_call #no_context {
    return Triple.{value.x + 1.0, value.y + 2.0, value.z + 3.0};
}
result :: #run shift(value = Triple.{z = 11.0, x = 5.0, y = 7.0});
main :: () -> s32 #no_context {
    if result.x != 6.0 return 1;
    if result.y != 9.0 return 2;
    if result.z != 14.0 return 3;
    return 0;
}
"#,
        "checked-run-record-argument",
    ));
}

#[test]
fn retained_global_default_calls_its_selected_procedure() {
    assert_success(&run_jai(
        r#"
add :: (value: s32) -> s32 #no_context { return value + 5; }
scale :: (value: s32) -> s32 #no_context { return value * 3; }

Callbacks :: struct {
    first: (value: s32) -> s32 #no_context = add;
    second: (value: s32) -> s32 #no_context = scale;
}

callbacks: Callbacks;

main :: () -> s32 {
    if callbacks.first(7) != 12 return 1;
    if callbacks.second(7) != 21 return 2;
    return 0;
}
"#,
        "retained-global-callable-default",
    ));
}

#[test]
fn narrow_pointer_offsets_keep_signedness_before_negation_and_scaling() {
    assert_success(&run_jai(
        r#"
probe :: (p: *u8, high: u8, low: s8) -> s32 {
    if p + high != *p[255] return 1;
    if p - high != *p[-255] return 2;
    if p - low != *p[128] return 3;
    if *p[high] != *p[255] return 4;
    if *p[low] != *p[-128] return 5;
    q := p;
    q += high;
    if q != *p[255] return 6;
    q -= high;
    if q != p return 7;
    high32: u32 = 0x80000000;
    if p + high32 != p + 0x80000000 return 8;
    return 0;
}
check :: () -> s32 { return probe(cast(*u8) 0x1000, 255, -128); }
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
        "narrow-pointer-offset",
    ));
}

#[test]
fn conditional_pointer_offsets_infer_their_own_type() {
    assert_success(&run_jai(
        r#"
read_pair :: (a: *$T, b: *T) -> T { return a.* * 10 + b.*; }
probe :: (flag: bool, index: int, step: int) -> bool {
    values: [4]int = .[1, 2, 3, 4];
    offsets: [1]int = .[2];
    p := values.data;
    pair := read_pair(p + ifx flag then offsets[index], p + 1);
    if pair != (ifx flag then 32 else 12) return false;
    if p + 1 - (ifx flag then step) != (ifx flag then p + 2 else p + 1) return false;
    if (p + 3) - (ifx flag then p + 1 else p) != (ifx flag then 2 else 3) return false;
    raw := cast(*u8) 32;
    difference := raw - (ifx flag then null);
    if difference != 32 return false;
    bits := cast(u64) (raw + ifx flag then 0xffff_8000_0000_0000);
    return bits == (ifx flag then 0xffff_8000_0000_0020 else 32);
}
verify :: () -> bool { return probe(true, 0, -1) && probe(false, 1, -1); }
#assert #run verify();
main :: () -> s32 { if !verify() return 1; return 0; }
"#,
        "conditional-pointer-offsets",
    ));
}

#[test]
fn forming_pointer_endpoints_does_not_index_the_destination() {
    assert_success(&run_jai(
        r#"
values: [4]int;
check :: (base: int, delta: int) -> int {
    p := *values[base] + delta;
    return p - *values[0];
}
main :: () -> s32 {
    if check(2, 2) != 4 || check(2, -1) != 1 return 1;
    return 0;
}
"#,
        "pointer-endpoints",
    ));
}

#[test]
fn wide_pointer_arithmetic_separates_address_bits_from_storage_offsets() {
    assert_success(&run_jai(
        r#"
probe :: (delta: u128, limit: s128) -> bool {
    raw := cast(*u32) 0x1000;
    if cast(u64) (raw + delta) != 0x1004 return false;
    value: u8 = 5;
    p := *value;
    q := p + limit;
    return cast(u64) q == cast(u64) p - 1;
}
verify :: () -> bool { return probe(0x40000000000000000000000000000001, 0x7fffffffffffffffffffffffffffffff); }
#assert #run verify();
main :: () -> s32 { if !verify() return 1; return 0; }
"#,
        "pointer-bits",
    ));
    for (expr, expected) in [
        (
            "p := *values[1]; return p[delta];",
            "pointer byte displacement overflows",
        ),
        (
            "return values[delta];",
            "array index 340282366920938463463374607431768211455 is out of bounds",
        ),
    ] {
        let source = format!(
            "probe :: (delta: u128) -> u8 {{ values: [2]u8 = .[11,22]; {expr} }}
#assert #run probe(0xffffffffffffffffffffffffffffffff) == 11;
main :: () {{}}"
        );
        let output = run_jai(&source, "wide-storage-index");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(expected),
            "{error}"
        );
    }
}

#[test]
fn full_width_pointer_offsets_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
OFFSET :: 0xffff_8000_0000_0000;
probe :: (p: *u8) -> s32 {
    q := p + OFFSET;
    if cast(u64) q != 0xffff_8000_0000_0020 return 1;
    p += OFFSET;
    if p != q return 2;
    if cast(u64) (q - OFFSET) != 32 return 3;
    p -= OFFSET;
    if cast(u64) (p + -1) != 31 return 4;
    if *p[OFFSET] != q return 5;
    if cast(u64) (*p[-1]) != 31 return 6;
    return 0;
}
#assert #run probe(cast(*u8) 32) == 0;
main :: () -> s32 { return probe(cast(*u8) 32); }
"#,
        "pointer-offset",
    ));
}

#[test]
fn mixed_void_spreads_count_markers_without_copying_bytes() {
    assert_success(&run_jai(
        r#"
count :: (markers: ..void) -> int { return markers.count; }
probe :: () -> int {
    xs: [2]void;
    return count(..xs, ..xs);
}
#assert #run probe() == 4;
main :: () -> s32 { if probe() != 4 return 1; return 0; }
"#,
        "mixed-void-spreads",
    ));
}

#[test]
fn void_markers_preserve_branch_effects_and_zero_size_through_casts() {
    assert_success(&run_jai(
        r#"
Token :: #type,distinct void;
Row :: struct { markers: [3]void; payload: int; end: void; }
update :: (p: *Row, n: int) -> *Row { p.payload += n; return p; }
consume :: (v: void, n: int) -> int { return n + size_of(type_of(v)); }
choose :: (yes: bool) -> int {
    r: Row;
    v := ifx yes then update(*r, 1).end else update(*r, 2).end;
    token := cast(Token) v;
    r.markers = cast,force([3]void) token;
    m := cast,force(void) r.markers;
    copy := r;
    return consume(m, copy.payload);
}
#assert #run choose(true) == 1;
#assert #run choose(false) == 2;
main :: () -> s32 {
    if choose(true) != 1 || choose(false) != 2 return 1;
    return 0;
}
"#,
        "void-marker-join",
    ));
}

#[test]
fn explicit_bool_to_data_pointer_casts_use_zero_and_one() {
    assert_success(&run_jai(
        r#"
ON :: cast(*void) true;
OFF :: cast(*void) false;
#assert cast(u64) ON == 1;
#assert OFF == null;
sentinel :: (value: bool) -> *void { return cast(*void) value; }
probe :: (value: bool, address: u64) -> bool {
    p := sentinel(value);
    q: *u8 = xx value;
    return cast(u64) p == address && cast(u64) q == address;
}
#assert #run probe(true, 1);
#assert #run probe(false, 0);
main :: () -> s32 {
    if !probe(true, 1) || !probe(false, 0) return 1;
    return 0;
}
"#,
        "bool-to-data-pointer",
    ));
}

#[test]
fn bool_to_pointer_casts_do_not_enable_implicit_or_callback_conversions() {
    for (body, expected) in [
        ("p: *void = flag;", "cannot convert `bool` to `*void`"),
        ("p := cast(Callback) flag;", "invalid cast from `bool`"),
    ] {
        let output = run_jai(
            &format!("Callback :: #type () #c_call; main :: () {{ flag := true; {body} }}"),
            "bool-to-pointer-boundaries",
        );
        assert_eq!(output.status.code(), Some(1), "{body}: {output:?}");
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(diagnostic.contains(expected), "{body}: {diagnostic}");
    }
}

#[test]
fn distinct_pointer_constants_preserve_type_and_address_bits() {
    assert_success(&run_jai(
        r#"
Handle :: #type,distinct *u8;
Bits :: #type,distinct u64;
INVALID :: cast(Handle) 0xffff_ffff_ffff_ffff;
LOW :: cast(Handle) cast(u32) 0xffff_ffff;
NEG :: cast(Handle) cast(s8) -1;
#assert type_of(INVALID) == Handle;
#assert cast(u64) cast(Handle) null == 0;
#assert cast(u64) INVALID == 0xffff_ffff_ffff_ffff;
#assert cast(u64) LOW == 0xffff_ffff;
#assert cast(u64) NEG == cast(u64) INVALID;
#assert cast(u64) cast(Bits) INVALID == 0xffff_ffff_ffff_ffff;
raw: *u8 = cast(*u8) INVALID;
stored: Handle = cast(Handle) cast(*u8) 42;
valid :: (h: Handle) -> bool { return cast(u64) h != 0xffff_ffff_ffff_ffff; }
probe :: (h: Handle) -> s32 {
    if valid(h) return 1;
    if cast(u64) raw != 0xffff_ffff_ffff_ffff return 2;
    if cast(u64) stored != 42 return 3;
    return 0;
}
#assert #run probe(INVALID) == 0;
main :: () -> s32 { return probe(INVALID); }
"#,
        "distinct-pointer-constants",
    ));
}

#[test]
fn void_pointer_masks_preserve_address_bits_in_folding_run_and_native_code() {
    assert_success(&run_jai(
        r#"
Bucket :: struct { base: *void; count: int; }
ADDRESS :: cast(*void) 0xf000_0000_0000_1abc;
#assert cast(u64) (ADDRESS & ~0xfff) == 0xf000_0000_0000_1000;
#assert ADDRESS & 0x3 == null;
probe :: (p: *void) -> s32 {
    b := Bucket.{p & ~0xfff, 1};
    if cast(u64) b.base != 0xf000_0000_0000_1000 return 1;
    if p & 0xfff == null || b.base & 0xfff != null return 2;
    low := p & 0xfff;
    #assert type_of(low) == *void;
    if cast(u64) low != 0xabc return 3;
    word: u64 = 123;
    next: *void = (cast(*u8) *word) + 1;
    start := next & ~7;
    if start != *word return 4;
    if (cast(*u64) start).* != 123 return 5;
    return 0;
}
#assert #run probe(ADDRESS) == 0;
main :: () -> s32 { return probe(ADDRESS); }
"#,
        "void-pointer-mask",
    ));
}

#[test]
fn typed_pointer_masks_displace_bytes_and_update_the_place_once() {
    assert_success(&run_jai(
        r#"
Box :: struct { top: *void; other: u64; }
ADDRESS :: cast(*Box) 0xf000_0000_0000_1abc;
#assert cast(u64) (ADDRESS & ~15) == 0xf000_0000_0000_1ab0;
select :: (p: *Box, hits: *int) -> *Box { hits.* += 1; return p; }
probe :: (p: *Box) -> s32 {
    low := p & 0xffff_ffff;
    #assert type_of(low) == *Box;
    if cast(u64) low != 0x1abc return 1;
    box: Box;
    box.top = p;
    hits := 0;
    select(*box, *hits).top &= ~15;
    if hits != 1 || cast(u64) box.top != 0xf000_0000_0000_1ab0 return 2;
    word: u64 = 123;
    next := cast(*u64) ((cast(*u8) *word) + 1);
    next &= ~7;
    if next != *word || next.* != 123 return 3;
    return 0;
}
#assert #run probe(ADDRESS) == 0;
main :: () -> s32 { return probe(ADDRESS); }
"#,
        "typed-pointer-mask",
    ));
}

#[test]
fn word_pointer_masks_align_expanded_addresses_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
align_up :: (p: *void, alignment: u64) -> *void #expand {
    mask := alignment - 1;
    return (p + mask) & ~mask;
}
ADDRESS :: cast(*u64) 0xf000_0000_0000_1abc;
#assert cast(u64) (ADDRESS & ~cast(u64) 7) == 0xf000_0000_0000_1ab8;
keep :: (calls: *int, mask: u64) -> u64 { calls.* += 1; return mask; }
probe :: (alignment: u64) -> s32 {
    words: [2]u64 = .[11, 22];
    p := cast(*u8) words.data;
    aligned := align_up(p + 1, alignment);
    if aligned != *words[1] || (cast(*u64) aligned).* != 22 return 1;
    calls := 0;
    q := ADDRESS;
    q &= keep(*calls, ~(alignment - 1));
    if calls != 1 || cast(u64) q != 0xf000_0000_0000_1ab8 return 2;
    return 0;
}
#assert #run probe(8) == 0;
main :: () -> s32 { return probe(8); }
"#,
        "word-pointer-mask",
    ));
}

#[test]
fn pointer_masks_keep_the_mathematical_storage_displacement() {
    let output = run_jai(
        r#"
probe :: (delta: u128) -> bool {
    word: u8 = 123;
    p := *word;
    p -= delta;
    p &= 0;
    return p == null;
}
#assert #run probe(0x80000000000000000000000000000000);
main :: () {}
"#,
        "pointer-mask-displacement",
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        error.contains("pointer byte displacement overflows"),
        "{error}"
    );
}

#[test]
fn pointer_masks_do_not_authorize_another_allocation_in_run() {
    // Reaching the exact address of another live allocation must not permit
    // reading it. A raw pointer reconstructed from bits would read 99.
    for mask in ["0", "runtime_mask"] {
        let source = format!(
            r#"
other: u8 = 99;
probe :: (runtime_mask: u64) -> u8 {{
    word: u8 = 123;
    p := *word;
    p &= {mask};
    p += cast(u64) *other;
    return p.*;
}}
#run probe(0);
main :: () {{}}
"#
        );
        let output = run_jai(&source, "pointer-mask-authority");
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(
            diagnostic.contains("Error: a memory reference")
                && diagnostic.contains("its allocation"),
            "{diagnostic}"
        );
    }
}

#[test]
fn pointer_masks_keep_constant_flag_context_without_widening_cast_scope() {
    assert_success(&run_jai(
        r#"
Caps :: enum_flags u32 { A :: 1; B :: 4; C :: 8; }
flags :: () -> *void { return cast(*void) Caps.A | .B | .C; }
#assert cast(u64) (cast(*void) Caps.A | .B | .C) == 13;
probe :: () -> s32 {
    if cast(u64) flags() != 13 return 1;
    if cast(u64) (cast(*u64) 16 + 1) != 24 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "pointer-mask-flags",
    ));
}

#[test]
fn void_pointer_masks_do_not_enable_other_pointer_integer_operations() {
    for expression in [
        "p | 7",
        "p | mask",
        "7 & p",
        "p & cast(u32) 7",
        "p & cast(s64) 7",
        "p & cast(u128) 7",
        "callback & 7",
        "p | Caps.A",
        "cast(*void) Caps.A | Other.B",
    ] {
        let output = run_jai(
            &format!(
                "Caps :: enum_flags {{ A; }} Other :: enum_flags {{ B; }}
                 main :: () {{ p: *void; mask: u64; callback: () -> void; x := {expression}; }}"
            ),
            "pointer-mask-invalid",
        );
        assert_eq!(output.status.code(), Some(1), "{expression}: {output:?}");
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(
            diagnostic.contains("operands do not share a compatible type"),
            "{expression}: {diagnostic}"
        );
    }
}

#[test]
fn data_pointer_ordering_in_run_and_native_code() {
    assert_success(&run_jai(
        r#"
#assert cast(*void) 0xffffffffffffffff > cast(*void) 0;
#assert cast(*u8) 0xffffffffffffffff > cast(*void) 0;
later :: (a: *void, b: *void) -> bool { return a > b; }
probe :: () -> s32 {
    values: [4]u32;
    p := *values[0];
    q := *values[3];
    if !(p < q) || q < p || !(q >= p) || p >= q return 1;
    if !(p <= p) || !(p >= p) || p < p return 2;
    if !later(q, p) || later(p, q) || later(q, q) return 3;
    end: *void = q;
    if !(p < end) || !(end > p) || end < p || p > end return 4;
    if !(end <= q) || !(q >= end) return 5;
    (cast(*u32) end).* = 42;
    if values[3] != 42 return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "pointer-order",
    ));
}

#[test]
fn pointer_ordering_requires_compatible_data_pointers() {
    for (body, message) in [
        (
            "a: *u8; b: *s8; c := a < b;",
            "operands do not share a compatible type",
        ),
        ("a: *void; c := a < null;", "invalid binary operation"),
        (
            "a: () -> void; b: () -> void; c := a < b;",
            "invalid binary operation",
        ),
    ] {
        let output = run_jai(&format!("main :: () {{ {body} }}"), "pointer-order-invalid");
        assert!(!output.status.success());
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(diagnostic.contains(message), "{body}: {diagnostic}");
    }
}

#[test]
fn retained_body_calls_with_pointer_erasure_and_exact_pointer_arguments() {
    assert_success(&run_jai(
        r#"
Holder :: struct { data: *u8; }
read_erased :: (p: *void) -> u8 #no_context { return (cast(*u8) p).*; }
read_exact :: (p: *u8) -> u8 #no_context { return p.*; }
read_holder :: (holder: Holder) -> s32 #no_context {
    if read_erased(holder.data) != 42 return 1;
    if read_exact(holder.data) != 42 return 2;
    return 0;
}
main :: () -> s32 {
    byte: u8 = 42;
    holder: Holder;
    holder.data = *byte;
    return read_holder(holder);
}
"#,
        "retained-pointer-call-conversion",
    ));
}

#[test]
fn aggregate_constants_have_one_initializer_per_selected_instance() {
    assert_success(&run_jai(
        r#"
calls: int;
next :: () -> int { calls += 1; return calls; }
Block :: struct { WIDTH :: #run next(); data: [WIDTH]u8; }
#assert size_of(Block) == Block.WIDTH;
Box :: struct(T: Type) {
    #if size_of(T) == 1 { K :: #run next(); } else { K :: 3; }
    data: [K]u8;
}
#assert size_of(Box(u8)) == Box(u8).K;
#assert size_of(Box(int)) == Box(int).K && Box(int).K == 3;
#assert Block.WIDTH + Box(u8).K == 3;
main :: () {}
"#,
        "aggregate-constant-owner",
    ));
}

#[test]
fn aggregate_array_defaults_keep_disjoint_targets_and_evaluation_order() {
    assert_success(&run_jai(
        r#"
calls: int;
next :: () -> int { calls += 1; return calls; }
Frame :: struct {
    left, right := int.[B,A], u8.[C,D];
    inferred := .[B,A];
    view: []int = .[C,D];
    A :: #run next(); B :: #run next(); C :: 30; D :: 41;
}
probe :: () -> bool {
    v: Frame;
    return size_of(v.left) == 16 && size_of(v.right) == 2 &&
        v.left[0] == 1 && v.left[1] == 2 && v.right[0] == 30 && v.right[1] == 41 &&
        v.inferred[0] == 1 && v.inferred[1] == 2 && v.view[0] == 30 && v.view[1] == 41;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        "aggregate-array-progress",
    ));
}

#[test]
fn aggregate_layout_waits_preserve_effect_order_groups_and_placement() {
    assert_success(&run_jai(
        r#"
// The alignment is resolved before head shadows the outer u64. Resolving
// it again after b waits for K would incorrectly give b byte alignment.
head: u64;
Aligned :: struct {
    tag: u8;
    head, b: u8 = 0, K #align (size_of(head));
    K :: 1;
}
#assert size_of(Aligned) == 24;
calls: int;
next :: () -> int { calls += 1; return calls; }
Frame :: struct {
    A :: #run next();
    first: [A]u8;
    second: [#run next()]u8;
    B :: size_of(second) + (#run next());
    third: [B]u8;
    C :: #run next();
    last: [C]u8;
    first_value, second_value := 1, #run next();
    E :: size_of(second_value);
    #place first_value;
    alias: [E]u8 = ---;
}
#assert size_of(Frame) == 32 && Frame.A == 1 && Frame.B == 5 && Frame.C == 4;
probe :: () -> s32 {
    f: Frame;
    if f.second_value != 5 || f.alias.count != 8 return 1;
    if cast(*u8) *f.first_value != cast(*u8) *f.alias return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "aggregate-layout-progress",
    ));
}

#[test]
fn aggregate_insertions_admit_only_active_declarations_in_their_lexical_scope() {
    assert_success(&run_jai(
        r##"
K :: 8;
Box :: struct(T: Type) {
    #insert "#if K > 4 { flag: int; } bytes: [K]u8; K :: size_of(T);";
}
#assert size_of(Box(u8)) == 1 && Box(u8).K == 1;
#assert size_of(Box(int)) == 16 && Box(int).K == 8;
A :: 11;
src :: #code { N :: A; x: [N]u8; };
Scoped :: struct { A :: 9; #insert src; }
#assert size_of(Scoped) == 11 && Scoped.N == 11;
Selected :: struct { #insert "#if true { K :: 3; } else { K :: missing; } x: [K]u8;"; }
#assert size_of(Selected) == 3 && Selected.K == 3;
Before :: struct { #if ON { data: [WIDTH]u8; } #insert "ON :: true; WIDTH :: 5;"; }
#assert size_of(Before) == 5 && Before.WIDTH == 5;
main :: () {}
"##,
        "aggregate-insertion-scope",
    ));
}

#[test]
fn sibling_field_queries_use_the_declaring_shape_without_an_instance() {
    assert_success(&run_jai(
        r#"
records: [2]u64;
Frame :: struct {
    records: [2] union { low: u16 #align 16; high: u32 #align 16; };
    STRIDE :: size_of(type_of(records[0]));
    next: type_of(records[0]);
    #if true { bytes: [N] u8; }
    N :: BASE + size_of(records[0]);
    BASE :: size_of(records_outer);
}
records_outer: u16;
#assert Frame.STRIDE == 16 && Frame.N == 18;
#assert size_of(Frame.next) == 16;
probe :: () -> s32 { if Frame.STRIDE != 16 return 1; return 0; }
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "sibling-query",
    ));
}

#[test]
fn aggregate_count_runs_use_the_lexical_field_prefix() {
    assert_success(&run_jai(
        r#"
Word :: u32;
prefix: u64;
half :: (n: int) -> int { return (n + 1) / 2; }
Header :: union {
    using data: struct {
        prefix: u32;
        words: [#run half(Table.N) * size_of(Word) + EXTRA] Word;
        EXTRA :: #run size_of(prefix);
    }
}
Table :: struct { N :: 5; }
#assert size_of(Header) == 68;
main :: () {}
"#,
        "aggregate-count-run",
    ));
}

#[test]
fn aggregate_count_runs_may_call_sibling_procedures_in_the_same_instance() {
    assert_success(&run_jai(
        r#"
head: u8;
Block :: struct(T: Type) {
    head: T;
    data: [#run width()]u8;
    width :: () -> int { return size_of(T) + stride(); }
    stride :: () -> int { return size_of(type_of(head)); }
}
#assert size_of(Block(u16)) == 6;
#assert size_of(Block(s64)) == 24;
main :: () {}
"#,
        "aggregate-count-sibling",
    ));
}

#[test]
fn aggregate_count_runs_follow_an_already_waiting_member() {
    // The second assertion requests WIDTH while the first is still resolving
    // Delay. The extent must reach the parked width body through that #run.
    assert_success(&run_jai(
        r#"
Block :: struct(T: Type) {
    head: T;
    delay: [#run first(T)]u8;
    data: [WIDTH]u8;
    WIDTH :: #run width();
    width :: () -> int { return size_of(head); }
}
first :: ($T: Type) -> int { return size_of(Delay(T)); }
Delay :: struct(T: Type) { x: [#run one()] T; }
one :: () -> int { return 1; }
#assert size_of(Block(u16)) == 6;
#assert Block(u16).WIDTH == 2;
main :: () {}
"#,
        "aggregate-count-parked",
    ));
}

#[test]
fn aggregate_count_runs_still_require_the_layout_they_measure() {
    for source in [
        "Loop :: struct { bytes: [#run size_of(Loop)] u8; } main :: () { x: Loop; }",
        r#"
Loop :: struct(T: Type) {
    bytes: [#run width()] u8;
    width :: () -> int { return size_of(Loop(T)); }
}
#assert size_of(Loop(u16)) == 2;
main :: () {}
"#,
    ] {
        let output = run_jai(source, "aggregate-count-cycle");
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let err = String::from_utf8_lossy(&output.stderr);
        assert_eq!(err.matches("Error:").count(), 1, "{err}");
    }
}

#[test]
fn sibling_field_queries_preserve_bounds_and_do_not_supply_storage() {
    for (expr, expected) in [
        (
            "size_of(type_of(items[2]))",
            "array index 2 is out of bounds",
        ),
        ("items[0]", "undeclared name items"),
    ] {
        let output = run_jai(
            &format!(
                "S :: struct {{ items: [2]u16; N :: {expr}; }}
                 #assert S.N == 2; main :: () {{}}"
            ),
            "sibling-query-error",
        );
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{output:?}"
        );
    }
}

#[test]
fn fixed_field_count_needs_no_instance_but_evaluates_value_receivers() {
    assert_success(&run_jai(
        r#"
Record :: struct { blocks: [16] u32; }
get :: (calls: *int) -> Record { calls.* += 1; return .{}; }
probe :: (index: int) -> bool {
    calls := 0;
    count := get(*calls).blocks.count;
    return calls == 1 && count == 16 && index < Record.blocks.count;
}
#assert #run probe(15);
main :: () -> s32 {
    if !probe(15) || probe(16) return 1;
    return 0;
}
"#,
        "fixed-field-count",
    ));
}

#[test]
fn retained_body_borrows_fixed_array_for_view_argument() {
    assert_success(&run_jai(
        r#"
read_view :: (values: []s64) -> s64 #no_context { return values[1]; }
read_array :: (values: *[2]s64) -> s64 #no_context { return read_view(values.*); }
main :: () -> s32 {
    values: [2]s64;
    values[1] = 42;
    if read_array(*values) != 42 return 1;
    return 0;
}
"#,
        "retained-fixed-array-view-argument",
    ));
}

#[test]
fn retained_body_passes_typed_null_to_pointer_and_procedure_formals() {
    assert_success(&run_jai(
        r#"
is_null_pointer :: (value: *u8) -> bool #no_context { return value == null; }
is_null_procedure :: (value: () -> s32 #no_context) -> bool #no_context { return value == null; }
probe :: () -> s32 #no_context {
    if !is_null_pointer(null) return 1;
    if !is_null_procedure(null) return 2;
    return 0;
}
main :: () -> s32 { return probe(); }
"#,
        "retained-null-call-arguments",
    ));
}

#[test]
fn mixed_updates_promote_integer_operands_in_vm_and_native_code() {
    assert_success(&run_jai(
        r#"
factor :: ($expr: Code, $R: Type) -> R #expand {
    return #run -> R { return #insert expr; };
}
probe :: (delta: int) -> s32 {
    size: float64 = 1.5;
    size *= factor(1024 * 1024, int);
    if size != 1572864.0 return 1;
    other: float32 = 3.25;
    size, other += delta;
    if size != 1572862.0 || other != 1.25 return 2;
    other /= delta;
    if other != -0.625 return 3;
    return 0;
}
#assert #run probe(-2) == 0;
main :: () -> s32 { return probe(-2); }
"#,
        "mixed-updates",
    ));
}

#[test]
fn mixed_updates_and_binary_arithmetic_use_the_enum_backing() {
    assert_success(&run_jai(
        r#"
Scale :: enum s8 { Reverse :: -3; }
Code_Point :: enum u8 { High :: 240; }
#assert Code_Point.High / 8.0 == 30.0;
probe :: (scale: Scale, point: Code_Point) -> s32 {
    f: float64 = 1.5;
    if f * scale != -4.5 || point * f != 360.0 return 1;
    f *= scale;
    if f != -4.5 return 2;
    return 0;
}
#assert #run probe(.Reverse, .High) == 0;
main :: () -> s32 { return probe(.Reverse, .High); }
"#,
        "mixed-enum-arithmetic",
    ));
}

#[test]
fn mixed_updates_do_not_relax_assignment_or_result_fit() {
    for (statement, diagnostic) in [
        ("f = n", "cannot convert `s64` to `float64`"),
        (
            "Scale :: enum s8 { Reverse :: -3; } f = Scale.Reverse",
            "cannot convert `Scale` to `float64`",
        ),
        ("n *= f", "cannot convert `float64` to `s64`"),
        ("f &= n", "cannot convert `s64` to `float64`"),
    ] {
        let output = run_jai(
            &format!("main :: () {{ n: int = 2; f: float64 = 1.5; {statement}; }}"),
            "invalid-mixed-update",
        );
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{statement}: {output:?}"
        );
    }
}

#[test]
fn retained_body_passes_runtime_and_constant_numeric_conversions() {
    assert_success(&run_jai(
        r#"
read_wide :: (value: s64) -> s64 #no_context { return value; }
small: s32 : 42;
probe :: (value: s32) -> s32 #no_context {
    if read_wide(value) != 41 return 1;
    if read_wide(small) != 42 return 2;
    return 0;
}
main :: () -> s32 { return probe(41); }
"#,
        "retained-numeric-call-arguments",
    ));
}

#[test]
fn retained_call_and_initializer_prefer_as_to_distinct_using_field() {
    assert_success(&run_jai(
        r#"
Base :: struct { value: s64; }
Derived :: struct { sentinel: s64; #as chosen: Base; using alternative: Base; }
read_base :: (p: *Base) -> s64 #no_context { if p == null return 0; return p.value; }
read_base :: (b: Base) -> s64 #no_context { return -1; }
read_copy :: (b: Base) -> s64 #no_context { return b.value; }
probe :: (p: *Derived) -> s32 #no_context {
    if read_base(p) != 42 return 1;
    selected: *Base = p;
    if selected.value != 42 return 2;
    if read_copy(p) != 42 return 3;
    copy: Base = p;
    selected.value = 7;
    if copy.value != 42 || p.chosen.value != 7 return 4;
    empty: *Derived;
    if read_base(empty) != 0 return 5;
    return 0;
}
check :: () -> s32 {
    d: Derived = .{ sentinel = 91, chosen = .{ value = 42 }, alternative = .{ value = 73 } };
    return probe(*d);
}
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
        "as-before-distinct-using-field",
    ));
}

#[test]
fn pointer_to_record_value_requires_a_unique_embedded_as_path() {
    for (fields, message) in [
        ("using base: Base;", "cannot convert"),
        ("#as base: *Base;", "cannot convert"),
        ("#as a: Base; #as b: Base;", "ambiguous `#as`"),
        ("#as base: Base;", "Null pointer check failed"),
    ] {
        let output = run_jai(
            &format!(
                r#"
Base :: struct {{ count: int; }}
Outer :: struct {{ {fields} }}
read :: (b: Base) -> int {{ return b.count; }}
probe :: () -> int {{ p: *Outer; return read(p); }}
#assert #run probe() == 0;
main :: () {{}}
"#
            ),
            "as-value-invalid",
        );
        assert_eq!(output.status.code(), Some(1), "{fields}: {output:?}");
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(diagnostic.contains(message), "{fields}: {diagnostic}");
    }
}

#[test]
fn null_argument_reports_written_ordinal_and_operand_without_debug_info() {
    let automatic = "Argument 2 is undergoing an automatic dereference";
    let explicit = "cannot dereference a null pointer";
    for (ty, operand, message) in [
        ("Base", "p", automatic),
        ("Outer", "p", automatic),
        ("Base", "p.*", explicit),
    ] {
        let source = format!(
            r#"Base :: struct {{ count: int; }}
Outer :: struct {{ #as base: Base; }}
read :: (b: Base, n: int) -> int {{ return b.count + n; }}
probe :: () -> int #no_debug {{
    p: *{ty};
    return read(
        n = 42,
        b = {operand});
}}
main :: () {{ result := probe(); }}
"#
        );
        let native = run_jai(&source, "null-argument");
        let ctfe = run_jai(
            &format!("{source}#assert #run probe() == 0;"),
            "null-argument-run",
        );
        let native_message = if message == automatic {
            "null pointer dereference on argument 2"
        } else {
            "null pointer dereference\n"
        };
        for (out, site, message) in [
            (native, "main.jai:8\n", native_message),
            (ctfe, "main.jai:8,13", message),
        ] {
            let error = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(1), "{source}: {error}");
            assert!(
                error.contains(message) && error.contains(site),
                "{source}: {error}"
            );
        }
    }
}

#[test]
fn retained_body_c_string_arguments_use_terminated_backing() {
    assert_success(&run_jai(
        r#"
read_pair :: (p: *s8 = "A") -> s32 #no_context {
    if p == null return -1;
    if p[0] != 65 || p[1] != 0 return -2;
    return 42;
}
read_empty :: (p: *u8 = "") -> s32 #no_context {
    if p == null return -1;
    return cast(s32) p[0];
}
probe :: () -> s32 #no_context {
    if read_pair("A") != 42 return 1;
    if read_empty("") != 0 return 2;
    if read_pair() != 42 return 3;
    if read_empty() != 0 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "retained-c-string-arguments",
    ));
}

#[test]
fn inferred_body_local_member_assignment_updates_only_the_selected_storage() {
    assert_success(&run_jai(
        r#"
Pair :: struct { chosen: s32; sibling: s32; }

update :: (original: *Pair) -> s32 {
    copy := original.*;
    copy.chosen = 42;
    if copy.chosen != 42 return 1;
    if copy.sibling != 17 return 2;
    if original.chosen != 5 return 3;
    original.chosen = copy.chosen;
    return 0;
}

main :: () -> s32 {
    original: Pair;
    original.chosen = 5;
    original.sibling = 17;
    result := update(*original);
    if result != 0 return result;
    if original.chosen != 42 return 4;
    if original.sibling != 17 return 5;
    return 0;
}
"#,
        "inferred-body-local-member-assignment",
    ));
}

#[test]
fn null_defaults_to_void_pointer_only_without_a_selected_type() {
    assert_success(&run_jai(
        r#"
is_empty :: (p := null) -> bool { return type_of(p) == *void && p == null; }
probe :: () -> s32 {
    p := null;
    if type_of(p) != *void || !is_empty() return 1;
    value: s32;
    p = *value;
    if is_empty(p) || is_empty(*value) return 2;
    empty :: null;
    callback: () -> s32 = empty;
    if callback != null return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "inferred-null-storage",
    ));
}

#[test]
fn default_inferred_bool_formal_reads_the_runtime_argument() {
    assert_success(&run_jai(
        r#"
classify :: (flag := false) -> s32 {
    score := cast(s32) 21;
    if !flag return score + score;
    return score;
}

main :: () -> s32 {
    if classify() != 42 return 1;
    if classify(flag = true) != 21 return 2;
    return 0;
}
"#,
        "default-inferred-bool-formal",
    ));
}

#[test]
fn signature_arguments_keep_callbacks_and_extents_until_specialization() {
    assert_success(&run_jai(
        r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
new_op :: (x: $A, $proc: (A) -> A = null) -> Op(A, proc) { return .{x}; }
first_op :: (xs: ..$A, $proc: (A) -> A = null) -> Op(A, proc) { return .{xs[0]}; }
inc :: (x: int) -> int { return x+1; }
dec :: (x: int) -> int { return x-1; }
W :: 2;
Row :: struct(M: int) { data: [M]u8; }
wrap :: (v: [$K]u8) -> Row(K) { return .{v}; }
copy_row :: ($W: u32, v: *[3][W]u8) -> [W]u8 { return v.*[0]; }
make :: ($A: Type, $L: int, $M: int, vals: ..$B) -> [L][M]A { z: [L][M]A; return z; }
main :: () -> s32 {
    x: int = 2;
    a: Op(int,inc) = new_op(x, inc);
    b: Op(int,dec) = first_op(x, x, proc=dec);
    c: Op(int,null) = first_op(x);
    d: Op(int,null) = new_op(x);
    v: [3][4]u8 = make(u8, 3, 4, 1, 2);
    v[0][1] = 9;
    row: Row(4) = wrap(copy_row(cast(u32) 4, *v));
    if row.data[1] != 9 return 1;
    if a.data+b.data+c.data+d.data != 8 return 2;
    return 0;
}
"#,
        "signature-values",
    ));
}

#[test]
fn baking_preserves_lexical_bindings_from_removed_patterns() {
    assert_success(&run_jai(
        r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
inc :: (x: int) -> int { return x+1; }
dec :: (x: int) -> int { return x-1; }
cb :: dec;
N :: 99;
apply :: (x: Op($T,$cb), y: [$N]int) -> int { return cb(x.data) + N; }
partial :: #bake_arguments apply(x=Op(int,inc).{41});
closed :: #bake_arguments partial(y=int.[1,2]);
verify :: () -> s32 {
    if apply(Op(int,inc).{41}, int.[1,2]) != 44 return 1;
    if partial(int.[1,2]) != 44 return 2;
    if closed() != 44 return 3;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        "baked-lexical-bindings",
    ));
}

#[test]
fn callback_type_is_checked_after_binding_even_for_null() {
    let source = r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
convert :: ($D: Type, x: $A, $proc: (A) -> A = null) -> Op(D, proc) { return .{}; }
"#;
    assert_success(&run_jai(
        &format!("{source} main :: () {{ x: int = 2; z := convert(int, x); }}"),
        "same-callback",
    ));
    let result = run_jai(
        &format!("{source} main :: () {{ x: int = 2; z := convert(u8, x); }}"),
        "wrong-callback",
    );
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(
        !result.status.success() && error.contains("template argument $proc has type"),
        "{error}"
    );
}

#[test]
fn record_arguments_project_through_isa_before_embedded_fields() {
    assert_success(&run_jai(
        r#"
Bin :: struct(T: Type) { n: T; }
Crate :: struct { padding: s32; using #as bin: Bin(s32); }
Stock :: #type,isa Crate;
Loose :: #type,isa Bin(s32);
read :: (u: Bin) -> u.T { return u.n; }
get :: (u: Bin($T)) -> T { return u.n; }
pick :: (u: Bin(s32)) -> s32 { return 1; }
pick :: (u: Crate) -> s32 { return 2; }
probe :: () -> s32 {
    x: Stock;
    x.n = 37;
    y: Loose;
    y.n = 42;
    if read(x) != 37 || get(x) != 37 return 1;
    if read(y) != 42 || get(y) != 42 return 2;
    if pick(x) != 2 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "variant-record-projection",
    ));
}

#[test]
fn variant_projection_captures_only_the_selected_constant_before_modify() {
    assert_success(&run_jai(
        r#"
target: s32;
Bin :: struct(T: Type) { n: T; }
Crate :: struct { padding: *s32; #as bin: Bin(s32); }
Stock :: #type,isa Crate;
read :: ($T: Type, $$u: Bin(T), $n: s32 = u.n) -> s32 #no_context #modify {
    return n == 37;
} { return n; }
cold: s32 = ifx true then 37 else read(s32, cast(Stock) Crate.{*target, Bin(s32).{37}});
main :: () -> s32 { return cold - 37; }
"#,
        "variant-constant-projection",
    ));
}

#[test]
fn variant_projection_stops_at_distinct_types_pointers_and_binders() {
    let source = r#"
Bin :: struct(T: Type) { n: T; }
Crate :: struct { using #as bin: Bin(s32); }
Stock :: #type,isa Crate;
Locked :: #type,distinct Crate;
"#;
    for (name, formal, actual) in [
        ("distinct", "Bin", "Locked"),
        ("pointer", "*Bin", "*Stock"),
        ("binder", "$U/Bin", "Stock"),
    ] {
        let result = run_jai(
            &format!("{source} read :: (u: {formal}) {{}} main :: () {{ x: {actual}; read(x); }}"),
            &format!("variant-projection-{name}"),
        );
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success()
                && error.contains(&format!("expects `{formal}`, found `{actual}`")),
            "{error}"
        );
    }
}

#[test]
fn bare_templates_preserve_dependent_callback_types() {
    assert_success(&run_jai(
        r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
inc :: (x: int) -> int { return x+1; }
Op_Int :: #bake_arguments Op(E=int);
read :: (x: Op) -> int { return x.data; }
read_int :: (x: Op_Int) -> int { return x.data; }
read_alias :: (x: $T/Op_Int) -> int { return x.data; }
main :: () { a: Op_Int(inc); sum := read(a) + read_int(a) + read_alias(a); }
"#,
        "bare-callback",
    ));
}

#[test]
fn baking_checks_dependent_types_before_removing_parameters() {
    let source = r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
f :: ($D: Type, $cb: (int) -> int, x: Op(D, cb)) {}
partial :: #bake_arguments f(cb=null);
"#;
    assert_success(&run_jai(
        &format!(
            "{source} g :: #bake_arguments partial(D=int,x=Op(int,null).{{1}}); main :: () {{ g(); }}"
        ),
        "matching-baked-slot",
    ));
    for (name, bake) in [
        ("one", "f(D=u8,cb=null,x=Op(u8,null).{1})"),
        ("two", "partial(D=u8,x=Op(u8,null).{1})"),
    ] {
        let result = run_jai(
            &format!("{source} g :: #bake_arguments {bake}; main :: () {{ g(); }}"),
            &format!("incompatible-baked-slot-{name}"),
        );
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success() && error.contains("template argument $cb has type"),
            "{error}"
        );
    }
}

#[test]
fn static_arguments_bind_the_converted_numeric_value() {
    let source = r#"
V :: struct(x: float32) { i: int; }
f :: ($n: float32 = 1.0, a: V(n)) {}
g :: #bake_arguments f(a=V(1.0).{0});
W :: struct(x: float64) { i: int; }
wide :: ($n: float64, a: W(n)) {}
"#;
    assert_success(&run_jai(
        &format!(
            "{source} main :: () {{
                g(); g(1.0); g(cast(float32) 1.0); g(cast(float64) 1.0);
                f(1.0, V(1.0).{{0}}); wide(cast(float32) 1.0, W(1.0).{{0}});
            }}"
        ),
        "converted-static-arguments",
    ));
    let result = run_jai(
        &format!("{source} main :: () {{ g(2.0); }}"),
        "conflicting-converted-static-argument",
    );
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(
        !result.status.success() && error.contains("conflicts with a baked argument"),
        "{error}"
    );
}

#[test]
fn baking_an_aggregate_constrains_its_remaining_callback() {
    let source = r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
inc :: (x: int) -> int { return x+1; }
dec :: (x: int) -> int { return x-1; }
f :: ($cb: (int) -> int = dec, x: Op(int,cb)) {}
g :: #bake_arguments f(x=Op(int,inc).{1});
h :: ($T: Type, $cb: (T) -> T, x: Op(u8,cb)) {}
open :: #bake_arguments h(x=Op(u8,null).{1});
forward :: ($proc: $F) { proc(dec); }
"#;
    assert_success(&run_jai(
        &format!(
            "{source} p :: #bake_arguments open(T=u8);
         complete :: #bake_arguments g(cb=inc);
         main :: () {{ g(inc); p(null); open(u8,null); v: () = complete; v(); }}"
        ),
        "matching-remaining-callback",
    ));
    for (name, body, expected) in [
        ("value", "g(dec);", "conflicts with a baked argument"),
        ("forward", "forward(g);", "conflicts with a baked argument"),
        ("default", "g();", "conflicts with a baked argument"),
        (
            "rebake",
            "q :: #bake_arguments g(cb=dec); q();",
            "inconsistent baked binder",
        ),
        ("type", "open(int,null);", "template argument $cb has type"),
        (
            "retype",
            "q :: #bake_arguments open(T=int); q(null);",
            "template argument $cb has type",
        ),
    ] {
        let result = run_jai(
            &format!("{source} main :: () {{ {body} }}"),
            &format!("remaining-callback-{name}"),
        );
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success() && error.contains(expected),
            "{error}"
        );
    }
}

#[test]
fn baking_a_callback_preserves_open_result_constraints() {
    let source = r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
convert :: ($D: Type, x: $A, $proc: (A) -> A) -> Op(D, proc) { return .{}; }
inc :: (x: int) -> int { return x+1; }
partial :: #bake_arguments convert(proc=inc);
closed :: #bake_arguments convert(D=int,proc=inc);
"#;
    assert_success(&run_jai(
        &format!(
            "{source} main :: () {{ x: int = 2; z: Op(int,inc) = partial(int,x); y: Op(int,inc) = closed(x); }}"
        ),
        "baked-callback",
    ));
    let result = run_jai(
        &format!("{source} main :: () {{ x: int = 2; z := partial(u8, x); }}"),
        "wrong-baked-callback",
    );
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(
        !result.status.success() && error.contains("template argument $proc has type"),
        "{error}"
    );
}

#[test]
fn nested_template_slots_use_the_declared_callback_type() {
    let source = r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
Outer :: struct(A: Type, D: Type, cb: (A) -> A, x: Op(D, cb)) { data: D = x.data; }
"#;
    assert_success(&run_jai(
        &format!("{source} main :: () {{ z: Outer(int, int, null, Op(int,null).{{7}}); }}"),
        "same-nested-slot",
    ));
    let result = run_jai(
        &format!("{source} main :: () {{ z: Outer(int, u8, null, Op(u8,null).{{7}}); }}"),
        "wrong-nested-slot",
    );
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(
        !result.status.success() && error.contains("template argument $cb has type"),
        "{error}"
    );
}

#[test]
fn concrete_callback_references_do_not_bypass_slot_checks() {
    let result = run_jai(
        r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
convert :: ($proc: (int) -> int = null) { z: Op(u8, $proc); }
main :: () { convert(); }
"#,
        "wrong-local-callback",
    );
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(
        !result.status.success() && error.contains("cannot convert"),
        "{error}"
    );
}

#[test]
fn extents_do_not_capture_outer_constants_or_accept_negative_lengths() {
    for (source, reason) in [
        (
            "W :: 3; vec :: (W: int) -> [W]u8 { return .[1,2,3]; } main :: () { z := vec(7); }",
            "array extent requires a compile-time argument",
        ),
        (
            "vec :: (W: int, v: [$W]u8) -> int { return W; } main :: () { v:[4]u8; z := vec(7,v); }",
            "array extent requires a compile-time argument",
        ),
        (
            "f :: ($N:u64, v:[N]u8) {} main :: () { v:[4]u8; f(cast(u64)5, v); }",
            "conflicting compile-time arguments",
        ),
        (
            "vec :: ($N: int) -> [N]int { v: [N]int; return v; } main :: () { z := vec(-1); }",
            "array extent $N must be a nonnegative integer",
        ),
    ] {
        let result = run_jai(source, "invalid-signature-extent");
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success() && error.contains(reason),
            "{error}"
        );
    }
}

#[test]
fn auto_baked_defaults_use_the_declaration_scope_and_earlier_parameters() {
    assert_success(&run_jai(
        r#"
BONUS :: true;
score :: (n: $T, $$add: bool = BONUS, $$step: T = n) -> T {
    out := n;
    if is_constant(add) out += 100;
    if is_constant(step) out += 10;
    if add out += step;
    return out;
}
probe :: () -> s32 {
    BONUS := false;
    n: s32 = 3;
    if score(n) != 106 return 1;
    if score(n, false) != 103 return 2;
    if score(n, BONUS, 2) != 13 return 3;
    if score(n, step = 2) != 115 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "auto-baked-defaults",
    ));
}

#[test]
fn runtime_numeric_prefixes_preserve_the_operand_width() {
    assert_success(&run_jai(
        r#"
negate :: (value: s32) -> s32 { return -(+value); }
complement :: (value: u8) -> u8 { return ~value; }
negate32 :: (value: float32) -> float32 { return -value; }
negate64 :: (value: float64) -> float64 { return -value; }
main :: () -> s32 {
    if negate(19) != -19 return 1;
    if complement(3) != 252 return 2;
    z32 := negate32(0.0);
    z64 := negate64(0.0);
    if (cast(*u32) *z32).* != 0x80000000 return 3;
    if (cast(*u64) *z64).* != 0x8000000000000000 return 4;
    return 0;
}
"#,
        "runtime-numeric-prefixes",
    ));
}

#[test]
fn recursive_block_lambda_uses_its_own_body_in_ctfe_and_native() {
    let run = run_jai(
        r#"
#import "Basic";
record :: (cursor: *int, x: int) {
    cursor.* = cursor.* * 10 + x;
}
countdown :: (start: $T, f: (*int, T)) -> int {
    cursor: int;
    f(*cursor, start);
    return cursor;
}
compile_time :: #run countdown(5, (cursor, x) => {
    record(cursor, x);
    if x > 0 then #this(cursor, x - 1);
});
#assert compile_time == 543210;

main :: () {
    call_with :: (arg: $T, f: (T)) { f(arg); }
    call_with(5, x => {
        print("x is %\n", x);
        if x > 0 then #this(x - 1);
    });
}
"#,
        "recursive-block-lambda",
    );
    assert_success(&run);
    assert_eq!(
        run.stdout,
        b"x is 5\nx is 4\nx is 3\nx is 2\nx is 1\nx is 0\n"
    );
    assert!(run.stderr.is_empty());
}

#[test]
fn local_initializer_cannot_bind_a_call_with_no_results() {
    let root = TestRoot::new("no-result-initializer");
    let source = r#"
#import "Basic";
touch :: () { print("effect once\n"); }
main :: () { value := touch(); }
"#;
    fs::write(root.join("main.jai"), source).unwrap();
    let out = jai(&root, &["check", "main.jai", "--no-color"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let diagnostic = String::from_utf8_lossy(&out.stderr);
    assert!(
        diagnostic.contains("Error: call returns no values"),
        "{diagnostic}"
    );

    let out = run_jai(
        &source.replace("value := touch();", "touch();"),
        "no-result-statement",
    );
    assert_success(&out);
    assert_eq!(out.stdout, b"effect once\n");
    assert!(out.stderr.is_empty());
}

#[test]
fn aggregate_views_promote_filtered_subobjects_without_new_storage() {
    assert_success(&run_jai(
        r#"
Root :: struct { value := 5; }
Alpha :: struct { using typed: Root; left := 6; }
Beta :: struct { using typed: Root; right := 7; }
Bundle :: struct { a: Alpha; b: Beta; }
View :: struct {
    #as using data: Bundle;
    OMIT :: string.["value", "typed"];
    using,except OMIT data.a;
    using,except OMIT data.b;
    using,only(left) data.a;
    left = 20;
}
#assert size_of(View) == size_of(Bundle);
change :: (using x: *View) { right = 21; }
probe :: () -> s32 {
    original: View;
    if original.left != 20 return 1;
    v := View.{left = 16, data.b.value = 9};
    if v.right != 7 || v.data.a.value != 5 || v.b.value != 9 return 2;
    change(*v);
    if v.data.a.left != 16 || v.b.right != 21 return 3;
    if *v.left != *v.data.a.left return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "aggregate-views",
    ));
}

#[test]
fn local_using_projects_the_stored_binding_at_compile_time_and_runtime() {
    assert_success(&run_jai(
        r#"
Box :: struct { value: int; }
get :: (x: *Box, count: *int) -> *Box { count.* += 1; return x; }
probe :: () -> bool {
    first, second: Box;
    count := 0;
    value := 10;
    using first;
    {
        using active := get(*first, *count);
        using active;
        value = 2;
        active = *second;
        value = 3;
        {
            using temp: Box = .{4};
            value += 1;
            if temp.value != 5 return false;
        }
        value += 1;
    }
    value += 1;
    { using a: Box; using b: Box; a.value = b.value; }
    return count == 1 && first.value == 2 && second.value == 4 && value == 11;
}
RESULT :: #run probe();
#assert RESULT;
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        "local-using-place",
    ));
}

#[test]
fn local_using_evaluates_computed_places_once_across_insertions() {
    assert_success(&run_jai(
        r#"
Box :: struct { cursor: int; data: int; }
get :: (box: *Box, calls: *int) -> *Box { calls.* += 1; return box; }
index :: (calls: *int) -> int { calls.* += 1; return 0; }
probe :: (active: bool) -> bool {
    calls := 0;
    boxes: [2]Box;
    if active {
        using get(*boxes[0], *calls);
        if calls != 1 || *cursor != *boxes[0].cursor return false;
        cursor += 2;
        #insert #code { data = cursor + 1; };
        if calls != 1 || boxes[0].data != 3 return false;
    } else if calls != 0 return false;
    { using get(*boxes[1], *calls); }
    if calls != (ifx active then 2 else 1) return false;
    calls = 0;
    #insert "using boxes[index(*calls)];";
    if calls != 1 return false;
    cursor = 7;
    return *cursor == *boxes[0].cursor && boxes[0].cursor == 7 && calls == 1;
}
#assert #run (probe(true) && probe(false));
main :: () -> s32 { if !probe(true) || !probe(false) return 1; return 0; }
"#,
        "computed-using-place",
    ));
}

#[test]
fn local_using_requires_unambiguous_in_scope_storage() {
    for (body, message) in [
        (
            "using a: Box; #if true { using b: Box; } value = 2;",
            "ambiguous promoted field `value`",
        ),
        ("{ using a: Box; } value = 2;", "undeclared name value"),
        (
            "a, b: Box; using *a; using *b; value = 2;",
            "ambiguous promoted field `value`",
        ),
        (
            "using a: Box; nested :: () { value = 2; } nested();",
            "undeclared name value",
        ),
    ] {
        let output = run_jai(
            &format!("Box :: struct {{ value: int; }} main :: () {{ {body} }}"),
            "local-using-error",
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && stderr.contains(message),
            "{stderr}"
        );
    }
}

#[test]
fn prefixed_view_rows_preserve_ragged_constants_in_run_and_native_code() {
    let output = run_jai(
        r#"
rows :: ([]string).[.["a", "bb"], .[], .["ccc"]];
#assert type_of(rows) == [3][]string;
#assert type_of([]s8.[1, 2]) == [2]s8;
score :: (i: int) -> int { return rows[i].count + rows[i][0].count; }
#assert #run score(2) == 4;
main :: () -> s32 {
    if score(0) != 3 || score(2) != 4 return 1;
    if rows[1].count != 0 || rows[1].data != null return 2;
    offsets := []s8.[.[1, 0], .[-1, 0]];
    if offsets[1][0] != -1 return 3;
    return 0;
}
"#,
        "prefixed-view-rows",
    );
    assert_success(&output);
}

#[test]
fn prefixed_view_rows_require_compatible_elements() {
    let output = run_jai(
        "rows :: ([]s32).[.[1], u32.[2]]; main :: () {}",
        "prefixed-view-mismatch",
    );
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && diagnostic.contains("cannot convert `[1]u32` to `[]s32`"),
        "{diagnostic}"
    );
}

#[test]
fn reverse_range_preserves_empty_tail_and_moves_overlapping_slots_backwards() {
    assert_success(&run_jai(
        r#"
shift :: (items: []int, index: int) {
    for < index+1..items.count-1 items[it] = items[it-1];
}
probe :: () -> s32 {
    items := int.[1,2,3,4];
    shift(items, 3);
    shift(items, 0);
    if items[0] != 1 || items[1] != 1 || items[2] != 2 || items[3] != 3 return 1;
    total := 0;
    for <= true n: 1..3 total = total * 10 + n;
    if total != 321 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "reverse-range-shift",
    ));
}

#[test]
fn aggregate_guards_observe_pending_insertions_before_selecting_any_arm() {
    assert_success(&run_jai(
        r#"
ON :: false;
identity :: (flag: bool) -> bool { return flag; }
source :: () -> string { return "ON :: true; WIDTH :: 3;"; }
Direct :: struct {
    #if ON { data: [WIDTH]u8; } else { GHOST :: 8; }
    #insert #run source();
}
Probe :: struct {
    #if #exists(WIDTH) { data: [WIDTH]u8; } else { GHOST :: 8; }
    #insert #run source();
}
Nested :: struct { #if ON { x:u8; } #if true { #insert #run source(); } }
Inactive :: struct { #if ON { x:u8; } #if false { #insert #run source(); } }
Own :: struct { #if !ON { #insert "x:u8;"; } }
#assert Nested.ON && size_of(Nested) == 1;
#assert !#exists(Inactive.ON) && !#exists(Inactive.x);
#assert size_of(Own) == 1;
N :: 2;
make :: (n:int) -> string { if n == 3 return "x:u8;"; return "wrong:int;"; }
Literal :: struct { #insert #run make(N); #insert "N :: 3;"; }
Selected :: struct { #if true { N :: 3; } #insert #run make(N); }
#assert size_of(Literal) == 1 && size_of(Selected) == 1;
// A qualified read of WIDTH is not a prerequisite of provide().
f :: () -> u8 { return 1; }
provide :: () -> string { return "f :: () -> u16 { return 2; }"; }
External :: struct { #insert #run provide(); WIDTH :: size_of(f()); }
#assert External.WIDTH == 2;
Alias :: struct { OK :: ON; #if OK { data: [WIDTH]u8; } #insert #run source(); }
Detached :: struct { #if #run identity(ON) { data: [WIDTH]u8; } #insert #run source(); }
#assert size_of(Direct) == 3 && !#exists(Direct.GHOST);
#assert size_of(Probe) == 3 && !#exists(Probe.GHOST);
#assert size_of(Alias) == 3 && Alias.OK && Alias.ON;
#assert size_of(Detached) == 3 && Detached.ON;
main :: () {}
"#,
        "aggregate-guard-lookup",
    ));
}

#[test]
fn aggregate_generation_preserves_active_effects_and_authored_layout_order() {
    assert_success(&run_jai(
        r#"
ON :: false;
state: int;
wrong :: () -> string { state += 1; return "Z :: 3;"; }
first :: () -> string { state += 1; if state == 1 return "ON :: true; y:u32;"; return "ON :: false;"; }
second :: () -> string { state += 1; if state == 2 return "z:u8;"; return "wrong: int;"; }
S :: struct {
    #if ON { x:u8; } else { #insert #run wrong(); }
    #insert #run first();
    #insert #run second();
}
#assert size_of(S) == 12 && S.ON && !#exists(S.Z);
main :: () {}
"#,
        "aggregate-independent-insertion",
    ));
    assert_success(&run_jai(
        r#"
state: int;
N :: 2;
test :: () -> bool { state += 1; return state == 1; }
first :: () -> string { state += 1; if state == 2 return "x:u8;"; return "wrong: int;"; }
second :: () -> string { state += 1; if state == 3 return "K :: 3; y:u16;"; return "K :: 4; wrong2: int;"; }
S :: struct {
    #if #run test() { N :: 3; #insert #run first(); }
    #insert #run second();
}
#assert S.K == 3;
#assert size_of(S) == 4 && S.N == 3;
main :: () {}
"#,
        "aggregate-ordered-insertion",
    ));
}

#[test]
fn aggregate_guards_run_ready_siblings_before_a_later_required_writer() {
    assert_success(&run_jai(
        r#"
state: int;
first :: () -> string { state += 1; if state == 1 return "x:u8;"; return "wrong:int;"; }
test :: () -> bool { state += 1; return state == 2; }
S :: struct {
    #if ON { z:u8; }
    #insert #run first();
    #if #run test() { ON :: true; } else { ON :: false; }
}
#assert S.ON && size_of(S) == 2;
main :: () {}
"#,
        "aggregate-intervening-insertion",
    ));
    assert_success(&run_jai(
        r#"
state: int;
step :: (n:int) -> bool { state += 1; return state == n; }
child :: () -> string { if step(2) return "x:u8;"; return "wrong:int;"; }
S :: struct {
    #if ON { z:u8; }
    #if #run step(1) { #insert #run child(); }
    #if #run step(3) { ON :: true; } else { ON :: false; }
}
#assert S.ON && size_of(S) == 2;
main :: () {}
"#,
        "aggregate-intervening-child",
    ));
    assert_success(&run_jai(
        r#"
state: int;
N :: 2;
first :: (n:int) -> string { state += 1; if state == 1 && n == 2 return "x:u8;"; return "wrong:int;"; }
test :: () -> bool { state += 1; return state == 2; }
S :: struct {
    #if ON { z:u8; }
    #insert #run first(N);
    #if #run test() { ON :: true; } else { ON :: false; }
}
#assert S.ON && size_of(S) == 2;
main :: () {}
"#,
        "aggregate-intervening-bootstrap",
    ));
}

#[test]
fn aggregate_guards_waking_together_resume_effects_in_authored_order() {
    assert_success(&run_jai(
        r#"
state: int;
test :: (step:int) -> bool { state += 1; return state == step; }
S :: struct {
    #if ON && #run test(1) { x:u8; }
    #if #run test(TWO) { y:u8; }
    #if true { ON :: true; TWO :: 2; }
}
#assert size_of(S) == 2;
main :: () {}
"#,
        "aggregate-simultaneous-wake",
    ));
    assert_success(&run_jai(
        r#"
state: int;
test :: (step:int) -> bool { state += 1; return state == step; }
identity :: (flag:bool) -> bool { return flag; }
S :: struct {
    #if ON && #run test(1) { x:u8; }
    #if #run identity(#run test(TWO)) { y:u8; }
    #if true { ON :: true; TWO :: 2; }
}
#assert size_of(S) == 2;
main :: () {}
"#,
        "aggregate-nested-run-wake",
    ));
    assert_success(&run_jai(
        r#"
state: int;
test :: (step:int) -> bool { state += 1; return state == step; }
source :: () -> string { return "ONE :: 1; THREE :: 3;"; }
S :: struct {
    #if #run test(ONE) { #if #run test(2) { x:u8; } }
    #if #run test(THREE) { y:u8; }
    #insert #run source();
}
#assert size_of(S) == 2;
main :: () {}
"#,
        "aggregate-wake-before-child",
    ));
}

#[test]
fn dependency_cycles_describe_insert_operands_and_specialized_procedures() {
    let root = TestRoot::new("cycle-labels");
    let source = r#"Vec :: struct { x: int; }
source :: (kind: Type) -> string {
    if kind == int return "selected: int;";
    return "selected: bool;";
}
Shape :: struct { position: Vec; #insert #run source(position.x); }
main :: () { shape: Shape; shape.selected = 1; }
"#;
    fs::write(root.join("main.jai"), source).unwrap();
    let result = jai(&root, &["check", "main.jai"]);
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert_eq!(result.status.code(), Some(1), "{stderr}");
    for expected in [
        "main.jai:6,42: Error: semantic dependency cycle",
        "aggregate `#insert` waits for `#insert`",
        "main.jai:6,54: Note: operand of `#insert` waits for aggregate `#insert`",
        "`#insert` waits for operand of `#insert`",
    ] {
        assert!(
            stderr.contains(expected),
            "missing {expected:?} in:\n{stderr}"
        );
    }
    assert!(!stderr.contains("ProcId"), "{stderr}");

    fs::write(
        root.join("main.jai"),
        source.replace("source(position.x)", "source(type_of(position.x))"),
    )
    .unwrap();
    assert_success(&jai(&root, &["check", "main.jai"]));

    fs::write(
        root.join("main.jai"),
        r#"main :: () {}
read :: ($bias: int) -> int { return N + bias; }
N :: #run read(1);
"#,
    )
    .unwrap();
    let result = jai(&root, &["check", "main.jai"]);
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert_eq!(result.status.code(), Some(1), "{stderr}");
    for expected in [
        "semantic dependency cycle",
        "`#run` waits for `read`",
        "`read` waits for `N`",
    ] {
        assert!(
            stderr.contains(expected),
            "missing {expected:?} in:\n{stderr}"
        );
    }
    assert!(!stderr.contains("ProcId"), "{stderr}");
}

#[test]
fn aggregate_generation_rejects_cyclic_inputs_and_changed_bootstrap_callees() {
    for (source, expected) in [
        (
            r#"
make :: (n:int) -> string { return "ON :: true;"; }
S :: struct { #if ON { N :: 3; } #insert #run make(N); }
#assert size_of(S) == 0;
main :: () {}
"#,
            "semantic dependency cycle",
        ),
        (
            r#"
S :: struct { head:u16; #if size_of(head) == 2 { u16 :: u8; } }
main :: () {}
"#,
            "semantic dependency cycle",
        ),
        (
            r#"
make :: (n:int) -> string { return "Word :: u8;"; }
S :: struct { head:Word; #if size_of(head) == 2 { N::3; } #insert #run make(N); }
main :: () {}
"#,
            "semantic dependency cycle",
        ),
        (
            r#"
make :: (n:int) -> string { return "u16 :: u8;"; }
S :: struct { head:u16; #if size_of(head) == 2 { N::3; } #insert #run make(N); }
#assert size_of(S) == 2;
main :: () {}
"#,
            "would change an earlier lookup",
        ),
        (
            r#"
Word :: u16;
make :: (n:int) -> string { return "Word:u8;"; }
S :: struct { #insert #run make(N); #if size_of(Word) == 2 { N::3; } }
#assert size_of(S) == 1;
main :: () {}
"#,
            "admitting field Word would change an earlier lookup",
        ),
        (
            r#"
test :: () -> bool { return true; }
source :: () -> string { return "test :: () -> bool { return false; }"; }
S :: struct { #if #run test() { x:u8; } #insert #run source(); }
#assert size_of(S) == 1;
main :: () {}
"#,
            "would change an earlier lookup",
        ),
    ] {
        let output = run_jai(source, "aggregate-insertion-cycle");
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && diagnostic.contains(expected),
            "{diagnostic}"
        );
    }
}

#[test]
fn aggregate_existence_fallback_waits_for_other_writers_not_its_own_arm() {
    assert_success(&run_jai(
        r#"
Direct :: struct { #if !#exists(N) { N :: 3; } data: [N]u8; }
Inserted :: struct { #if !#exists(N) { #insert "N :: 3;"; } data: [N]u8; }
Alias :: struct { MISSING :: !#exists(N); #if MISSING { N :: 3; } data: [N]u8; }
Sibling :: struct { #if !#exists(N) { N :: 3; } #if true { N :: 5; } data: [N]u8; }
Inactive :: struct { #if !#exists(N) { N :: 3; } #if false { N :: 5; } data: [N]u8; }
source :: () -> string { return "N :: 7;"; }
Generated :: struct { #if !#exists(N) { N :: 3; } #insert #run source(); data: [N]u8; }
#assert size_of(Direct) == 3 && size_of(Inserted) == 3 && size_of(Alias) == 3;
#assert size_of(Sibling) == 5 && size_of(Inactive) == 3 && size_of(Generated) == 7;
main :: () {}
"#,
        "aggregate-existence-fallback",
    ));
    let output = run_jai(
        "S :: struct { #if true { N :: 3; } #if true { N :: 5; } data: [N]u8; }\n#assert size_of(S)==3; main :: () {}",
        "aggregate-duplicate-exact",
    );
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && diagnostic.contains("duplicate struct field `N`"),
        "{diagnostic}"
    );
}

#[test]
fn aggregate_qualified_generators_share_callee_bootstrap_and_conflict_checks() {
    assert_success(&run_jai(
        r#"
S :: struct { make :: () -> string { return "x:u8;"; } #insert #run S.make(); }
Family :: struct {
    make :: () -> string { return "x:u8;"; }
    make :: (n:int) -> string { return "y:int;"; }
    #insert #run Family.make();
}
state: int;
second :: () -> string { state += 1; if state == 2 return "y:u16;"; return "wrong:int;"; }
tick :: () -> bool { state += 1; return state == 1; }
Ordered :: struct {
    // tick reads its file's state, not a potential sibling value of Ordered.
    test :: () -> bool { return tick(); }
    #if #run Ordered.test() { x:u8; }
    #insert #run second();
}
ON :: false;
source :: () -> string { return "ON :: true;"; }
Arg :: struct {
    test :: (flag:bool) -> bool { return flag; }
    #if #run Arg.test(ON) { x:u8; }
    #insert #run source();
}
// An annotation can bootstrap a callee but an argument is a real read.
provide :: () -> string { return "int :: u16;"; }
Argument :: struct {
    test :: (flag: Type) -> bool {return flag == u16;}
    #if #run Argument.test(int) { x:u16; }
    #insert #run provide();
}
#assert size_of(S)==1 && size_of(Family)==1;
#assert size_of(Ordered)==4 && size_of(Arg)==1 && size_of(Argument)==2;
main :: () {}
"#,
        "aggregate-qualified-generator",
    ));
    assert_success(&run_jai(
        r#"
Flag :: bool;
state: int;
tick :: () -> bool { state += 1; return state == 1; }
second :: () -> string { state += 1; if state == 2 return "y:u16;"; return "wrong:int;"; }
Ordered :: struct {
    #insert "test :: () -> Flag { return tick(); }";
    #if #run Ordered.test() { x:u8; }
    #insert #run second();
}
#assert size_of(Ordered) == 4;
main :: () {}
"#,
        "aggregate-callee-alias",
    ));
    let output = run_jai(
        r#"
S :: struct {
    make :: () -> string { return "x:u8; make :: (value:int) -> int { return value; }"; }
    #insert #run S.make();
}
#assert size_of(S)==1;
main :: () {}
"#,
        "aggregate-qualified-conflict",
    );
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && diagnostic.contains("admitting make would change an earlier lookup"),
        "{diagnostic}"
    );
}

#[test]
fn aggregate_guards_query_only_preceding_field_types_without_waiting_for_storage() {
    assert_success(&run_jai(
        r#"
head: u8;
Direct :: struct { head: u16 = 0; #if size_of(type_of(head)) == 2 { x: u8; } }
Later :: struct { #if size_of(type_of(head)) == 1 { x: u8; } head: u16; }
Default :: struct { head: u16 = K; #if size_of(type_of(head)) == 2 { K :: 0; } }
Earlier :: struct { bytes: [K]u8; head: u16; #if size_of(head) == 2 { K :: 3; } }
#assert Default.K == 0 && Earlier.K == 3;
#assert size_of(Direct) == 4 && size_of(Later) == 4;
#assert size_of(Default) == 2 && size_of(Earlier) == 6;
main :: () {}
"#,
        "aggregate-guard-fields",
    ));
}

#[test]
fn aggregate_insertions_query_qualified_fields_before_outer_names() {
    assert_success(&run_jai(
        r#"
Vec :: struct { x: int; read: #type () -> int; }
make :: (t: Type) -> string {
    if t == int return "correct:int;";
    return "wrong:bool;";
}
Direct :: struct { pos: Vec; #insert #run make(type_of(pos.x)); }
Callback :: struct { pos: Vec; #insert #run make(type_of(pos.read())); }
Outer :: struct { x: bool; }
other: Outer;
Later :: struct { #insert #run make(type_of(other.x)); other: Vec; }
main :: () {
    d: Direct; d.correct = 1;
    c: Callback; c.correct = 1;
    l: Later; l.wrong = true;
}
"#,
        "aggregate-insert-field-receivers",
    ));
}

#[test]
fn filtered_storage_using_does_not_wait_for_aliases_of_direct_fields() {
    let root = TestRoot::new("direct-storage-using");
    fs::write(
        root.join("main.jai"),
        r#"
Vec :: struct { x, y: int; }
S :: struct {
    pos: Vec;
    using,only(x) pos;
    #if type_of(x) == int { #insert "correct: int;"; }
}
main :: () { s: S; s.x = 1; s.correct = 1; }
"#,
    )
    .unwrap();
    let output = jai(&root, &["check", "main.jai", "-no_check"]);
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    // This checks the dependency, not whether guards see promoted field types.
    assert!(
        !diagnostic.contains("semantic dependency cycle")
            && (output.status.success()
                || (output.status.code() == Some(1)
                    && diagnostic.contains("main.jai:6,17: Error:"))),
        "{diagnostic}"
    );
}

#[test]
fn filtered_using_waits_for_a_generated_alias_without_a_direct_field() {
    let root = TestRoot::new("generated-module-using");
    fs::write(root.join("Provider.jai"), "x :: 3;\n").unwrap();
    fs::write(
        root.join("main.jai"),
        r#"
P :: #import,file "Provider.jai";
make :: () -> string { return "pos :: P;"; }
S :: struct { using,only(x) pos; #insert #run make(); #if x == 3 { correct: int; } }
main :: () { s: S; s.correct = 1; }
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["check", "main.jai", "-no_check"]));
}

#[test]
fn aggregate_guards_share_selected_field_types_per_instance() {
    assert_success(&run_jai(
        r##"
head: u8;
Block :: struct(T: Type) {
    #if true { #insert "head: [2]T;"; }
    #if size_of(type_of(head[0])) == 2 { X :: 2; } else { X :: 8; }
    #if #run width() == X { ok: u8; }
    width :: () -> int { return size_of(type_of(head[0])); }
}
#assert Block(u16).X == 2 && Block(u64).X == 8;
#assert size_of(Block(u16)) == 6 && size_of(Block(u64)) == 24;
main :: () {}
"##,
        "aggregate-guard-instances",
    ));
}

#[test]
fn aggregate_guards_keep_field_inference_and_sibling_effects_in_order() {
    assert_success(&run_jai(
        r#"
calls: int;
next :: () -> u16 { calls += 1; return xx calls; }
generate :: () -> string { calls += 1; if calls == 2 return "YES :: true;"; return "YES :: false;"; }
S :: struct {
    head := #run next();
    #if size_of(head) == 2 && YES { ok: u8; }
    #insert #run generate();
}
#assert size_of(S) == 4;
main :: () -> s32 { s: S; if s.head != 1 return 1; return 0; }
"#,
        "aggregate-guard-effects",
    ));
}

#[test]
fn aggregate_guards_cannot_rebind_shared_queries_at_the_first_reader() {
    assert_success(&run_jai(
        r##"
head: u8;
Late :: struct { #if WIDTH == 2 { x:u8; } head:u16; WIDTH::size_of(head); }
Early :: struct { WIDTH::size_of(head); head:u16; #if WIDTH == 2 { x:u8; } }
Generated :: struct { #if WIDTH == 2 { x:u8; } head:u16; #insert "WIDTH::size_of(head);"; }
#assert Late.WIDTH == 2 && size_of(Late) == 4;
#assert size_of(Early) == 4 && Early.WIDTH == 2;
#assert size_of(Generated) == 4 && Generated.WIDTH == 2;
Shared :: struct {
    #if #run width() == 2 { a: u8; }
    #if #run size_of(head) == 1 { b: u8; }
    head: u16;
    #if #run width() == 2 { c: u8; }
    #if #run size_of(head) == 2 { d: u8; }
    width :: () -> int { return size_of(head); }
}
#assert #exists(Shared.a) && #exists(Shared.b) && #exists(Shared.c) && #exists(Shared.d);
main :: () {}
"##,
        "aggregate-guard-owners",
    ));
}

#[test]
fn aggregate_guards_allow_outer_field_queries_only_if_generated_text_preserves_them() {
    assert_success(&run_jai(
        r##"
head: u16;
S :: struct {
    #if WIDTH == 2 { #insert "x:u8;"; }
    WIDTH :: size_of(head);
}
T :: struct {
    #if #run width() == 2 { #insert "x:u8;"; }
    width :: () -> int { return size_of(u16); }
}
#assert size_of(S) == 1 && size_of(T) == 1;
main :: () {}
"##,
        "aggregate-guard-outer-field",
    ));
    let output = run_jai(
        r##"
head: u16;
S :: struct {
    #if WIDTH == 2 { #insert "head:u8;"; }
    WIDTH :: size_of(head);
}
#assert size_of(S) == 1;
main :: () {}
"##,
        "aggregate-guard-field-conflict",
    );
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && diagnostic.contains("would change an earlier lookup"),
        "{diagnostic}"
    );
}

#[test]
fn aggregate_named_field_queries_do_not_depend_on_which_member_demands_them() {
    assert_success(&run_jai(
        r#"
head: u8;
Plain :: struct { WIDTH :: size_of(head); head:u16; }
Unrelated :: struct { WIDTH :: size_of(head); head:u16; #if true x:u8; }
Before :: struct { WIDTH :: size_of(head); x:[WIDTH]u8; head:u16; }
After :: struct { WIDTH :: size_of(head); head:u16; x:[WIDTH]u8; }
Selected :: struct { x:[WIDTH]u8; #if true {head:u16;} WIDTH :: size_of(head); }
Helper :: struct { x:[#run width()]u8; head:u16; width::()->int {return size_of(head);} }
Inline :: struct { x:[#run size_of(head)]u8; y:[size_of(head)]u8; head:u16; }
Chain :: struct { x:[WIDTH]u8; base:u16; head:type_of(base); WIDTH :: #run size_of(head); }
#assert Plain.WIDTH == 2 && Unrelated.WIDTH == 2;
#assert Before.WIDTH == 2 && size_of(Before.x) == 2;
#assert After.WIDTH == 2 && size_of(After.x) == 2;
#assert Selected.WIDTH == 2 && size_of(Selected.x) == 2;
#assert size_of(Helper.x) == 2 && size_of(Chain.x) == 2;
#assert size_of(Inline.x) == 1 && size_of(Inline.y) == 1;
main :: () {}
"#,
        "aggregate-named-field-queries",
    ));
}

#[test]
fn aggregate_guards_see_the_checked_discriminator_before_payload_selection() {
    assert_success(&run_jai(
        r#"
tag: u8;
S :: union tag:u16 { 1,, z:u8; #if size_of(tag)==2 { 2,, x:u32; } }
T :: struct { u:union kind:u16 { 1,, z:u8; #if #run size_of(kind)==2 { 2,, x:u32; } } }
#assert size_of(S)==8 && size_of(T)==8;
main :: () {}
"#,
        "aggregate-tag-field-queries",
    ));
}

#[test]
fn aggregate_layout_failure_does_not_abandon_qualified_member_selection() {
    for member in [
        "#if true { K :: 2; }",
        r#"#insert "K :: 2;";"#,
        r##"#if true { #insert "head:u16; #if size_of(head)==2 { K::2; }"; }"##,
    ] {
        let output = run_jai(
            &format!("S :: struct {{ {member} }} #align 3; #assert S.K == 2; main :: () {{}}"),
            "aggregate-invalid-alignment",
        );
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{diagnostic}");
        assert!(
            diagnostic.contains("#align requires a nonzero power of two"),
            "{diagnostic}"
        );
        assert_eq!(diagnostic.matches("Error:").count(), 1, "{diagnostic}");
    }
}

#[test]
fn aggregate_generator_inputs_wait_for_independent_sibling_writers() {
    assert_success(&run_jai(
        r##"
N :: 2;
make :: (n:int) -> string { if n == 3 return "x:u8;"; return "wrong:int;"; }
source :: () -> string { return "N :: 3; M :: 3;"; }
Outer :: struct { #insert #run make(N); #insert #run source(); }
Missing :: struct { #insert #run make(M); #insert #run source(); }
#assert size_of(Outer) == 1 && Outer.N == 3 && size_of(Missing) == 1;
ON :: false;
enable :: () -> string { return "ON :: true;"; }
Mixed :: struct { #if ON { N::3; } #insert #run make(N); #insert #run enable(); }
#assert size_of(Mixed) == 1 && Mixed.N == 3;
Qualified :: struct { #if Qualified.ON { N::3; } #insert #run make(N); #insert #run enable(); }
#assert size_of(Qualified) == 1 && Qualified.N == 3;
field :: () -> string { return "head:u16;"; }
Storage :: struct { #if WIDTH == 2 { N::3; } #insert #run make(N); #insert #run field(); WIDTH::size_of(head); }
Static :: struct { head::cast(u16)1; #if WIDTH == 2 { N::3; } #insert #run make(N); WIDTH::size_of(head); }
#assert size_of(Storage) == 4 && Storage.WIDTH == 2;
#assert size_of(Static) == 1 && Static.WIDTH == 2;
Word :: u16;
Alias :: struct { head: Word; #if size_of(head) == 2 { N::3; } #insert #run make(N); }
Query :: struct { #insert #run make(N); #if size_of(u16) == 2 { N::3; } }
AliasQuery :: struct { #insert #run make(N); #if size_of(Word) == 2 { N::3; } }
shadow :: () -> string { return "u16 :: u8;"; }
Shadow :: struct { head:u16; #if size_of(head) == 1 { N::3; } #insert #run make(N); #insert #run shadow(); }
#assert size_of(Alias) == 4 && size_of(Query) == 1 && size_of(AliasQuery) == 1;
#assert size_of(Shadow) == 2 && Shadow.N == 3;
Chain :: struct { Local :: Word; head:Local; #if size_of(head) == 2 { N::3; } #insert #run make(N); }
test :: (n:int) -> bool { return n == 7; }
Container :: struct {
    u16 :: 7; FLAG :: 7;
    A :: struct { #if #run test(u16) { N::3; } #insert #run make(N); }
    B :: struct { #if #run test(FLAG) { N::3; } #insert #run make(N); }
}
#assert size_of(Chain) == 4 && size_of(Container.A) == 1 && size_of(Container.B) == 1;
K :: 7;
provide :: (k:int) -> string { return "ON::true;"; }
Delayed :: struct { #if ON { N::3; } #insert #run make(N); #insert #run provide(K); }
#assert size_of(Delayed) == 1 && Delayed.N == 3;
seed :: (k:int) -> string { return "NEED::7;"; }
Transitive :: struct {
    #if ON { N::3; }
    #insert #run make(N);
    #insert #run provide(NEED);
    #insert #run seed(K);
}
#assert size_of(Transitive) == 1 && Transitive.N == 3;
other :: (n:int) -> string { return "y:u8;"; }
Parallel :: struct {
    #if ON { N::3; }
    #insert #run make(N);
    #insert #run provide(K);
    #insert #run other(N);
}
First :: struct {
    #if ON { N::3; }
    #insert #run provide(K);
    #insert #run make(N);
    #insert #run other(N);
}
#assert size_of(Parallel) == 2 && Parallel.N == 3 && size_of(First) == 2 && First.N == 3;
prefix: u8;
provide_field :: (k:int) -> string { return "prefix:u16;"; }
Fields :: struct {
    #if WIDTH == 2 { N::3; }
    #insert #run make(N);
    #insert #run provide_field(K);
    #insert #run other(N);
    WIDTH :: size_of(prefix);
}
#assert Fields.WIDTH == 2 && Fields.N == 3;
main :: () {}
"##,
        "aggregate-sibling-input",
    ));
}

#[test]
fn implicit_return_captures_defaults_and_named_results_before_cleanup() {
    let output = run_jai(
        r#"
f :: () -> (int = 7) {}
g :: () -> (result: int) { result = 5; defer result = 0; }
main :: () -> s32 { if f() != 7 || g() != 5 return 1; return 0; }
"#,
        "implicit-results",
    );
    assert_success(&output);
}

#[test]
fn nested_ifx_masks_take_generic_and_choice_peers() {
    assert_success(&run_jai(
        r##"
F :: enum_flags u8 { A; B; C; }
first :: (value: $T, evidence: T) -> T { return value; }
low_byte :: (box: Any) -> int {
    if box.type != type_info(F) return -1;
    return (cast(*u8) box.value_pointer).*;
}
Folded_A :: ~(ifx true then F.A else F.B);
Folded_B :: ~(ifx false then F.A else F.B);
#assert #run low_byte(Folded_A) == 254;
#assert #run low_byte(Folded_B) == 253;
probe :: (outer: bool, inner: bool, bits: F, expected: u8) -> bool {
    generic := first(~(ifx inner then { prefix := 1; .A | .B; } else .C), bits);
    peer := ifx outer then (ifx inner then ~(.A | .B) else .C)
        else (#ifx true then bits else never_resolve_this_arm);
    box: Any = ifx !outer then bits else (ifx inner then ~(.A | .B) else .C);
    return type_of(generic) == F && cast(u8) generic == (ifx inner then 252 else 251)
        && low_byte(generic) == (ifx inner then 252 else 251)
        && type_of(peer) == F && cast(u8) peer == expected && low_byte(box) == expected;
}
check :: () -> bool {
    return probe(true, true, .A, 252) && probe(true, false, .A, 4) && probe(false, true, .A, 1);
}
#assert #run check();
main :: () -> s32 { if !check() return 7; return 0; }
"##,
        "nested-ifx-mask-peers",
    ));
}

fn run_pack_probe(label: &str, source: &str) {
    let root = TestRoot::new(label);
    fs::write(root.join("main.jai"), source).unwrap();
    let args = ["run", "main.jai", "-quiet", "-j", "1"];
    assert_success(&jai(&root, &args));
    assert_success(&jai(&root, &[&args[..], &["-release"]].concat()));
}

#[test]
fn mixed_pack_snapshots_resizable_array_values_at_each_spread() {
    run_pack_probe(
        "mixed-pack-snapshots",
        r#"
#import "Basic";
encode :: no_inline (items: ..int) -> int {
    n := 0;
    for items n = n * 10 + it;
    return n;
}
view :: (a: *[..]int, trace: *int, digit: int) -> []int {
    trace.* = trace.* * 10 + digit;
    return a.*;
}
change :: (a: *[..]int, trace: *int) -> int {
    trace.* = trace.* * 10 + 2;
    a.data[0] = 5;
    a.count = 1;
    return 9;
}
write :: no_inline (items: ..int) { items[0] = 3; }
probe :: () -> s32 {
    a, empty: [..]int;
    array_add(*a, 4, 8);
    defer array_free(a);
    trace := 0;
    // The first occurrence contributes 4,8; the duplicate contributes 5.
    if encode(1, ..view(*a, *trace, 1), change(*a, *trace), ..empty, ..view(*a, *trace, 3)) != 14895 return 1;
    if trace != 123 || a.count != 1 || a[0] != 5 return 2;
    write(..a, 0);
    if a[0] != 5 return 3;
    write(..a);
    if a[0] != 3 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn mixed_any_pack_preserves_shallow_payloads_and_runtime_tags() {
    run_pack_probe(
        "mixed-pack-any",
        r#"
encode :: no_inline (items: ..Any) -> int {
    n := 0;
    for item: items {
        if item.type.type == {
            case .INTEGER;
                if item.type != type_info(int) return -1;
                n = n * 10 + (cast(*int) item.value_pointer).*;
            case .STRING;
                if item.type != type_info(string) return -2;
                n = n * 10 + (cast(*string) item.value_pointer).count;
            case; return -3;
        }
    }
    return n;
}
change :: (slot: *Any, payload: *int, replacement: Any) -> int {
    payload.* = 5;
    slot.* = replacement;
    return 9;
}
probe :: () -> s32 {
    x := 4;
    a: [1]Any = .[x];
    text := "ab";
    replacement: Any = text;
    // A prior scalar call must not prune the string case for later mixed calls.
    if encode(7) != 7 return 1;
    // Snapshot each descriptor, but keep both payloads borrowed from this frame.
    if encode(1, ..a, change(*a[0], *x, replacement), ..a) != 1592 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn mixed_pack_composes_with_expansion_and_nonlocal_return() {
    run_pack_probe(
        "mixed-pack-expansion",
        r#"
mark :: (trace: *int, digit: int) -> int {
    trace.* = trace.* * 10 + digit;
    return digit;
}
spread :: (trace: *int, items: []int) -> []int { mark(trace, 1); return items; }
stop :: (trace: *int, early: bool) -> int #expand {
    if early `return 41;
    return mark(trace, 2);
}
encode :: (head: int, items: ..int, tail: int = 0) -> int #expand {
    n := head;
    for items n = n * 10 + it;
    return n * 10 + tail;
}
ignore :: (items: ..int) #expand {}
probe :: (trace: *int, early: bool) -> int {
    a := int.[5, 8];
    defer mark(trace, 9);
    ignore(mark(trace, 7), ..spread(trace, a));
    return encode(3, tail=mark(trace, 4), ..spread(trace, a), stop(trace, early));
}
verify :: () -> s32 {
    trace := 0;
    if probe(*trace, true) != 41 || trace != 419 return 1;
    trace = 0;
    if probe(*trace, false) != 35824 || trace != 4129 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
    );
}

#[test]
fn constant_callback_array_spreads_into_a_resizable_array() {
    run_pack_probe(
        "callback-array-spread",
        r#"
#import "Basic";

is_even :: (reading: u16) -> bool { return (reading & 1) == 0; }
is_warm :: (reading: u16) -> bool { return reading >= 25; }

main :: () -> s32 {
    defaults :: #type (u16) -> bool.[is_even, is_warm];
    validators: [..](u16) -> bool;
    defer array_free(validators);
    array_add(*validators, ..defaults);
    if validators.count != 2 return 1;
    if !validators[0](14) || validators[1](14) return 2;
    if validators[0](27) || !validators[1](27) return 3;
    return 0;
}
"#,
    );
}

#[test]
fn typed_pointer_array_literal_keeps_the_indexed_pointee() {
    run_pack_probe(
        "pointer-array-literal",
        r#"
main :: () -> s32 {
    Cell :: struct { payload: s64; }
    item: Cell = .{31};
    cell := *item;
    pair := *Cell.[cell, cell];
    second := pair[1];
    if second.payload != 31 return 1;
    second.payload = 47;
    if item.payload != 47 return 2;

    digit: u16 = 51;
    p := *digit;
    scalar := *u16.[p, p][1];
    scalar.* = 62;
    if digit != 62 return 3;
    address: *[2]u16 = *(u16.[3, 5]);
    if address.*[1] != 5 return 4;
    return 0;
}
"#,
    );
}

#[test]
fn mixed_pack_does_not_convert_a_typed_spread_to_any_elementwise() {
    let output = run_jai(
        r#"
count :: (items: ..Any) -> int { return items.count; }
main :: () { a := int.[5, 8]; count(1, ..a); }
"#,
        "mixed-pack-incompatible-element-type",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(
        diagnostic.contains("incompatible variadic argument"),
        "{diagnostic}"
    );
}

#[test]
fn named_tail_resumes_positional_binding_with_or_without_pack_forwarding() {
    run_pack_probe(
        "pack-named-tail",
        r#"
f :: (head: int, xs: ..int, delay: int = 0, kind: int = 0) -> int {
    n := head;
    for xs n = n * 10 + it;
    return n * 100 + delay * 10 + kind;
}
probe :: () -> s32 {
    a := int.[2, 3];
    if f(1, xs = ..a, delay = 4, kind = 5) != 12345 return 1;
    if f(1, xs = ..a, delay = 4, 5) != 12345 return 2;
    if f(1, 2, 3, delay = 4, 5) != 12345 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn mixed_pack_uses_callback_tail_names_and_defaults_in_source_order() {
    run_pack_probe(
        "mixed-pack-callback-tail",
        r#"
Callback :: #type (items: ..int, tens: int = 0, ones: int = 0, offset: int = 7) -> int;
encode :: (xs: ..int, a: int = 0, b: int = 0, c: int = 9) -> int {
    n := 0;
    for xs n = n * 10 + it;
    return n*1000 + a*100 + b*10 + c;
}
get :: () -> Callback { return encode; }
change :: (p: *int) -> int { p.* = 8; return 4; }
probe :: () -> s32 {
    xs: [1]int;
    xs[0] = 2;
    // Snapshot 2 before change writes 8. The callback supplies 7, not encode's 9.
    if get()(1, ..xs, tens = 3, change(*xs[0])) != 12347 return 1;
    if get()(1, tens = 3, 4) != 1347 return 2;
    if get()(1, ones = 4, ..xs, tens = 3) != 18347 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}
