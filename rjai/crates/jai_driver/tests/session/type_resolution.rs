//! Compatibility regressions exercised through the shipped driver. Each
//! source asserts the compile-time result and checks the same path natively.

use super::qualify;

#[test]
fn defaulted_aggregate_is_concrete_at_use() {
    qualify(
        "template",
        r##"
A :: struct (param := "Hello") { count := param.count; }
verify :: () -> s32 {
    a: A;
    b: A(param = "Sailor!");
    if a.param != "Hello" || a.count != 5 return 1;
    if b.param != "Sailor!" || b.count != 7 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn aggregate_pattern_retains_callback_type_for_lambdas_and_null_defaults() {
    qualify(
        "pattern",
        r##"
TBox :: struct(T: Type, apply: (T) -> s32 = null) { value: T; }
get :: (box: TBox($X, $CALLBACK)) -> s32 {
    #if CALLBACK == null return 5;
    return CALLBACK(box.value);
}
Key :: struct { id: s32; }
verify :: () -> s32 {
    explicit := TBox(Key, k => k.id).{value = .{id = 37}};
    implicit: TBox(Key);
    if get(explicit) != 37 || get(implicit) != 5 return 1;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn using_of_member_promotes_fields_through_pointer_members() {
    qualify(
        "using",
        r##"
Date :: struct { year: int = 1979; }
Offset :: struct { using date: *Date; }
Outer :: struct { t: Offset; }
verify :: () -> s32 {
    stamp: Date;
    p := Outer.{t = .{date=*stamp}};
    using p.t;
    if year != 1979 return 1;
    year = 2026;
    if p.t.year != 2026 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn local_using_exposes_constants_without_capturing_runtime_storage() {
    qualify(
        "using-constants",
        r##"
scale :: (t: int) -> int { return t * 10; }
Config :: struct { Step :: #run scale(4); Page :: 0x20_0000; Header :: struct { size: s16; } }
Owner :: struct { config: Config; }
global: Owner;
due :: (using cfg: *Config, now: int) -> bool {
    interval :: () -> int { return Step; }
    return now > interval();
}
verify :: () -> s32 {
    using,only(Page, Header) global.config;
    h: Header = .{32};
    if (Page - h.size) / h.size != 65535 return 1;
    if !due(null,41) || due(null,40) return 2;
    size :: #run Page - 1;
    if size != 0x1f_ffff return 3;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn using_preserves_type_and_value_parameters_of_the_receiver_instance() {
    qualify(
        "using-parameters",
        r##"
Range :: struct(Element: Type, start: Element) {
    unused :: () { deliberately_missing(); }
}
advance :: (using range: *Range) -> range.Element #no_context {
    result := start + 5;
    return result;
}
verify :: () -> s32 {
    a: Range(u16, 400);
    b: Range(u8, 41);
    if advance(*a) != 405 || advance(*b) != 46 return 1;
    using,only(Element, start) a;
    x: Element = start;
    if size_of(Element) != 2 || x != a.start return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn using_exposes_selected_static_procedures_of_the_receiver_instance() {
    qualify(
        "using-static-procedures",
        r##"
plus :: (x: int) -> int { return x + 7; }
Config :: struct (T: Type, proc_arg: (T) -> T) {
    stored: T;
    plain :: (x: T) -> T { return x; }
    #if proc_arg {
        selected :: proc_arg;
    } else {
        selected :: (x: T) -> T { return x + 3; };
    }
}
value :: (using cfg: *Config($T, $F)) -> T {
    return selected(stored);
}
main :: () -> s32 {
    a: Config(int, null) = .{2};
    b: Config(int, plus) = .{2};
    if value(*a) != 5 || value(*b) != 9 return 1;
    return 0;
}
"##,
        &[],
    );
}

#[test]
fn arithmetic_dispatches_nominal_overloads_before_builtin_rules() {
    qualify(
        "operators",
        r##"
Vec :: struct { n: s32; }
operator- :: (a: Vec, b: Vec) -> Vec { return .{n=a.n - b.n}; }
operator+ :: (a: Vec, b: s32) -> Vec #symmetric { return .{n=a.n + b}; }
operator< :: (a: Vec, b: Vec) -> bool { return a.n < b.n; }
verify :: () -> s32 {
    a := Vec.{22}; b := Vec.{7};
    x := 4 + (a - b);
    if x < Vec.{20} && x.n == 19 return 0;
    return 1;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn integer_constants_and_symmetric_float_overloads_preserve_literal_context() {
    qualify(
        "numeric",
        r##"
#import "Basic";
#import "Math";
verify :: () -> s32 {
    k :: 1000000000000000;
    x: u64 = 17;
    if x >= k return 1;
    a := Vector3.{3, 4, 5};
    b := a * 3 + 3 * a;
    if b.x != 18 || b.y != 24 || b.z != 30 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn mutable_anonymous_aggregate_initializer_is_a_type_value() {
    qualify(
        "anonymous",
        r##"
physical: struct { a: int; };
verify :: () -> s32 {
    shape := union { x: int; y: u64; };
    physical.a = 7;
    if physical.a != 7 || shape == type_of(shape) return 1;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn native_type_globals_use_the_canonical_descriptor() {
    qualify(
        "type-global",
        r##"
#import "Basic";
shape := struct { x: int; y: int; z: int; };
Named :: struct { value: s32; }
Holder :: struct { shape: Type; }
holder: Holder = .{Named};

main :: () -> s32 {
    info := cast(*Type_Info_Struct) shape;
    if info.type != .STRUCT || info.members.count != 3 return 1;
    if info.members[2].name != "z" return 2;
    expected := cast(*Type_Info) type_info(Named);
    if cast(*Type_Info) holder.shape != expected return 3;
    shape = Named;
    if cast(*Type_Info) shape != expected return 4;
    return 0;
}
"##,
        &[],
    );
}

#[test]
fn enum_loose_is_the_declared_integer_representation() {
    qualify(
        "loose",
        r##"
Direction :: enum u8 { LEFT :: 2; RIGHT :: 250; }
#assert Direction.loose == u8;
verify :: () -> s32 {
    d: Direction = .RIGHT;
    x: Direction.loose = cast(Direction.loose) d;
    return ifx x == 250 then 0 else 1;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn for_expansion_selector_finds_a_lexical_procedure() {
    qualify(
        "for_local",
        r##"
#import "Basic";
Node :: struct { value: s32; next: *Node; }
verify :: () -> s32 {
    entries: [2] Node;
    entries[0] = .{31, *entries[1]};
    entries[1].value = 11;
    select :: (first: *Node, body: Code, flags: For_Flags) #expand {
        `it := first;
        while it {
            #insert body;
            it = it.next;
        }
    }
    total: s32;
    for :select *entries[0] { total += it.value; }
    return ifx total == 42 then 0 else 1;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn for_expansion_uses_the_baked_selector_and_remaining_defaults() {
    qualify(
        "for_baked",
        r##"
#import "Basic";
Cell :: struct { value: s32; }
Mode :: enum { DOUBLE; PLUS; }
scale :: #bake_arguments step(mode = .DOUBLE);
add :: #bake_arguments step(mode = .PLUS);
step :: (cell: *Cell, body: Code, flags: For_Flags, loc := #caller_location, amount: s32 = 2, mode: Mode) #expand {
    if loc.line_number == 0 return;
    if mode == .DOUBLE cell.value *= amount; else cell.value += amount;
    while true {
        `it := cell.value;
        #insert body;
        break;
    }
}
verify :: () -> s32 {
    cell := Cell.{9};
    for :scale cell {
        for :add cell {
            for :scale cell { cell.value = it + 2; }
        }
    }
    return cell.value;
}
#assert #run verify() == 42;
main :: () -> s32 { return verify() - 42; }
"##,
        &[],
    );
}

#[test]
fn nested_for_expansion_returns_through_each_cleanup_scope() {
    qualify(
        "for_return",
        r##"
#import "Basic";
Trace :: struct { order: s32; }
record :: (trace: *Trace, digit: s32) { trace.order = trace.order * 10 + digit; }
step :: (trace: *Trace, body: Code, flags: For_Flags) #expand {
    defer record(trace, 9);
    while true {
        #insert body;
        break;
    }
}
parse :: (trace: *Trace, stop: bool) -> bool, s32 {
    defer record(trace, 1);
    for :step trace {
        defer record(trace, 2);
        for :step trace {
            defer record(trace, 3);
            for :step trace {
                defer record(trace, 4);
                if stop return false, 42;
            }
        }
    }
    return true, 0;
}
verify :: () -> s32 {
    trace: Trace;
    ok, value := parse(*trace, true);
    if ok || value != 42 || trace.order != 4939291 return 1;
    trace.order = 0;
    ok, value = parse(*trace, false);
    if !ok || value != 0 || trace.order != 4939291 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn any_field_initializes_using_a_runtime_box_not_an_integer_constant() {
    qualify(
        "anyfield",
        r##"
#import "Basic";
Holder :: struct { any: Any; }
verify :: () -> s32 {
    h := Holder.{any=39};
    if h.any.type != type_info(s64) return 1;
    return ifx (cast(*s64) h.any.value_pointer).* == 39 then 0 else 2;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn reflected_initializer_writes_dynamic_variant_storage() {
    qualify(
        "variant",
        r##"
#import "Basic";
T :: struct { a: string = "Anton"; b: int = 37; }
verify :: () -> s32 {
    V :: #type,distinct T;
    out := cast(*V) alloc(size_of(V));
    defer free(out);
    info := cast(*Type_Info_Variant) type_info(V);
    base := cast(*Type_Info_Struct) info.variant_of;
    if !base.initializer return 1;
    base.initializer(out);
    if out.a != "Anton" || out.b != 37 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn imported_nested_foreign_procedure_preserves_default_and_names() {
    qualify(
        "foreign-default",
        r##"
M :: #import,file "ffi.jai";
invoke :: (callback: #type (s32) -> s32 #c_call) -> s32 { return callback(-13); }
#assert #run M.Counter.abs() == 7;
#assert #run invoke(M.Counter.abs) == 13;
main :: () -> s32 { return M.Counter.abs() - M.Counter.abs(amount = -7); }
"##,
        &[(
            "ffi.jai",
            r##"
Lib :: #system_library "libc";
Counter :: struct {
    abs :: (amount: s32 = -7) -> s32 #foreign Lib "abs";
}
"##,
        )],
    );
}

#[test]
fn explicit_type_sets_filter_overloads_after_literal_inference() {
    qualify(
        "explicit-type-sets",
        r##"
f32 :: float32;
f64 :: float64;
kiloBytes :: inline (value: $T/Type.[s16, u16, s32, u32, s64, u64]) -> T #no_context {
    return value << 10;
}
kiloBytes :: inline (value: $T/Type.[f32, f64]) -> T #no_context {
    return value * 1024.0;
}
verify :: () -> s32 {
    size := kiloBytes(64);
    if type_of(size) != s64 || size != 65536 return 1;
    if kiloBytes(1.5) != 1536.0 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"##,
        &[],
    );
}

#[test]
fn baked_projected_literals_use_peer_evidence_and_convert_to_the_selected_member() {
    qualify(
        "baked-projection-mixed",
        r#"
Box :: struct(T: Type) { value: T; }
first :: (x: Box($A).T, y: A) -> A { #assert type_of(x) == A; return x; }
small :: #bake_arguments first(241, cast(u8) 2);
reverse :: #bake_arguments first(y=cast(u8) 2, x=241);
wide :: #bake_arguments first(0xffff_ffff_ffff_ffff, 2);
look :: (x: Box($A).T, y: A, z: A) -> A { return z; }
forward :: #bake_arguments look(z=xx 7, x=241, y=cast(u8) 2);
probe :: () -> s32 {
    if type_of(small()) != u8 || small() != 241 return 1;
    if type_of(reverse()) != u8 || reverse() != 241 return 2;
    if type_of(wide()) != u64 || wide() != 0xffff_ffff_ffff_ffff return 3;
    if type_of(forward()) != u8 || forward() != 7 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    qualify(
        "baked-projection-conversion",
        r#"
Leaf :: struct { T :: u16; }
Box :: struct(T: Type) { using base: Leaf; }
C : s32 : 5;
known :: (seed: $A, x: Box(A).T) -> s32 {
    if A != s32 || type_of(x) != u16 || x != 5 return 1;
    return 0;
}
converted :: #bake_arguments known(x=C, seed=C);
number :: #bake_arguments known(C, 5);
probe :: () -> s32 { return converted() + number(); }
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    super::reject(
        "baked-projection-range",
        r#"
Box :: struct(T: Type) { value: T; }
first :: (x: Box($A).T, y: A) -> A { return x; }
bad :: #bake_arguments first(256, cast(u8) 2);
main :: () { x := bad(); }
"#,
        &[],
        "`256` is outside the range of `u8`",
    );
    super::reject(
        "baked-projection-borrowed-conflict",
        r#"
Leaf :: struct { T :: u16; }
Box :: struct(T: Type) { using base: Leaf; }
C : s32 : 5;
only :: (x: Box($A).T, y: A) -> s32 { return 0; }
conflict :: #bake_arguments only(y=xx 2, x=C);
main :: () -> s32 { return conflict(); }
"#,
        &[],
        "inconsistent baked parameter types",
    );
}
