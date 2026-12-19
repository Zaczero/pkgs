use super::cli;

#[test]
fn union_defaults_require_a_selection_only_for_constructed_storage() {
    let source = cli::program(
        "omitted-union-element",
        r#"
U :: union { x: s32 = 7; y: s32 = 8; }
Row :: struct { a: [2]U; }
main :: () { row := Row.{a[1].y = 5}; }
"#,
        &[],
    );
    let outcome = cli::command(&source, &["check", "main.jai", "-no_color"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&outcome.stderr);
    assert_eq!(outcome.status.code(), Some(1), "{err}");
    assert!(
        err.contains("competing default payloads `x` and `y`"),
        "{err}"
    );
    super::qualify(
        "selected-union-elements",
        r#"
#import "Basic";
U :: union { x: s32 = 7; y: s32 = 8; }
Row :: struct { a: [2]U; }
row := Row.{a[0].x = 4, a[1].y = 5};
Aliased :: struct { item: Row = .{a[0].x = 4, a[1].y = 5}; #overlay(item) view: Row = ---; }
updated := Aliased.{view.a[1].x = 6};
main :: () -> s32 {
    t := cast(*Type_Info_Struct) type_info(U);
    if t.initializer != null return 1;
    if row.a[0].x != 4 || row.a[1].y != 5 return 2;
    if updated.item.a[0].x != 4 || updated.item.a[1].x != 6 return 3;
    return 0;
}
"#,
        &[],
    );
}

#[test]
fn partial_fields_construct_skipped_children_without_resetting_aliases() {
    super::qualify(
        "partial-skipped-children",
        r#"
Pair :: struct { x: s32; y: s32 = 3; }
Box :: struct { q: s32; p: Pair = ---; }
Choice :: union { b: Box; bits: u64; }
Nested :: union { pair: Pair = .{5, 7}; bits: u64 = 0; }
Outer :: union { n: Nested; bits: u64; }
Row :: struct { b: Box = .{q=1}; entries: [2]Box; #overlay(b) view: Box = ---; }
choice := Choice.{b.p.x = 1};
outer := Outer.{n.pair.x = 1};
row := Row.{b.p.x = 1, entries[1].p.x = 1};
probe :: (a: s32) -> s32 {
    c := Choice.{b.p.x = a};
    o := Outer.{n.pair.x = a};
    r := Row.{b.p.x = a, entries[1].p.x = a};
    if c.b.p.y != 3 || o.n.pair.y != 7 return 1;
    if r.b.p.y != 3 || r.entries[1].p.y != 3 || r.b.q != 1 return 2;
    return 0;
}
#assert #run probe(1) == 0;
main :: () -> s32 {
    if choice.b.p.y != 3 || outer.n.pair.y != 7 return 3;
    if row.b.p.y != 3 || row.entries[1].p.y != 3 || row.b.q != 1 return 4;
    return probe(1);
}
"#,
        &[],
    );
}

#[test]
fn placed_specialization_ignores_only_independent_write_order() {
    super::qualify(
        "placed-specialization",
        r#"
Pair :: struct { a: s32; b: s32; }
Row :: struct { x: s32; y: s32; #overlay(x) span: Pair = ---; }
calls: s32;
get :: ($r: Row) -> s32 #modify { calls += 1; return true; } { return r.x; }
probe :: () -> bool {
    a := get(Row.{x = 2, y = 3, span = .{1, 4}});
    b := get(Row.{y = 3, x = 2, span = .{1, 4}});
    c := get(Row.{y = 3, span = .{1, 4}, x = 2});
    return calls == 2 && a == 1 && b == 1 && c == 2;
}
#assert #run probe();
main :: () {}
"#,
        &[],
    );
}

#[test]
fn placed_literal_constants_keep_source_write_order() {
    super::qualify(
        "placed-literal-order",
        r#"
Row :: struct { x: s32; marker: void; #place x; alt: s32 = ---; y: s32; }
Child :: struct { x: s32; y: s32 = 3; }
Outer :: struct { item: Child; #overlay(item) view: Child = ---; tail: s32; }
Wrapper :: struct { i: Outer; }
root := Outer.{view = .{11, 1}, item.x = 2};
nested := Wrapper.{i.view = .{11, 1}, i.item.x = 2};
Parent :: struct { item: Row = .{alt = 7}; }
Payload :: struct { x: s32; y: s32 = 3; }
U :: union { p: Payload; bits: u64; }
Same :: struct { u: U = .{p = .{x = 5, y = 7}}; #overlay(u) raw: u64 = ---; }
Other :: struct { u: U = .{bits = 0}; #overlay(u) raw: u64 = ---; }
Kept :: struct { i: Same = .{raw = 0, u = .{p = .{x = 5, y = 9}}}; }
Choice :: union { p: Payload = .{x = 5, y = 7}; bits: u64 = 0; }
choice := Choice.{p.x = 11};
Cleared :: struct { i: Same = .{u = .{p = .{x = 5, y = 9}}, raw = 0}; }
cleared := Cleared.{i.u.p.x = 11};
kept := Kept.{i.u.p.x = 11};
resume := Same.{u.p.x = 11};
switch_arm := Other.{u.p.x = 11};
same := Same.{raw = 0, u.p.x = 11};
other := Other.{raw = 0, u.p.x = 11};
put :: () -> s32 { return 11; }
reverse := Row.{alt = 1, x = 11, y = 12};
forward := Row.{x = 11, alt = 1, y = 12};
deferred := Row.{alt = 1, x = #run put()};
partial := Outer.{item.x = 2, view = .{11, 1}, item.y = 12};
disjoint := Outer.{tail = 2, item.y = 11, item.x = 1};
inherited := Parent.{item.x = 11};
probe :: (a: s32) -> s32 {
    row := Row.{alt = 1, x = a, y = 12};
    s := Same.{raw = 0, u.p.x = a};
    o := Other.{raw = 0, u.p.x = a};
    kept_r := Kept.{i.u.p.x = a};
    choice_r := Choice.{p.x = a};
    if choice_r.p.y != 7 || choice_r.p.x != a return 14;
    cleared_r := Cleared.{i.u.p.x = a};
    if cleared_r.i.u.p.y != 0 || cleared_r.i.u.p.x != a return 13;
    resume_r := Same.{u.p.x = a};
    switch_r := Other.{u.p.x = a};
    if kept_r.i.u.p.y != 9 || resume_r.u.p.y != 7 || switch_r.u.p.y != 3 return 11;
    if s.u.p.x != a || o.u.p.x != a return 12;
    if s.u.p.y != 0 || o.u.p.y != 0 return 8;
    first := Outer.{view = .{11, 1}, item.x = a};
    inside := Wrapper.{i.view = .{11, 1}, i.item.x = a};
    if first.item.y != 1 || inside.i.item.y != 1 return 9;
    if row.x != a || row.y != 12 return 1;
    p := Outer.{item.x = 2, view = .{a, 1}, item.y = 12};
    if p.item.x != a || p.item.y != 12 return 2;
    return 0;
}
#assert #run probe(11) == 0;
main :: () -> s32 {
    if reverse.x != 11 || forward.x != 1 return 3;
    if deferred.x != 11 || inherited.item.x != 11 return 4;
    if partial.item.x != 11 || partial.item.y != 12 return 5;
    if disjoint.item.y != 11 || disjoint.tail != 2 return 6;
    if Row.{alt = 1, x = 11, y = 12}.x != 11 return 7;
    if choice.p.y != 7 || choice.p.x != 11 return 14;
    if cleared.i.u.p.y != 0 || cleared.i.u.p.x != 11 return 13;
    if kept.i.u.p.y != 9 || resume.u.p.y != 7 || switch_arm.u.p.y != 3 return 11;
    if same.u.p.x != 11 || other.u.p.x != 11 return 12;
    if same.u.p.y != 0 || other.u.p.y != 0 return 8;
    if root.item.x != 2 || root.item.y != 1 return 9;
    if nested.i.item.x != 2 || nested.i.item.y != 1 return 10;
    return probe(11);
}
"#,
        &[],
    );
}

#[test]
fn run_type_results_reach_headers_and_nested_constant_storage() {
    super::qualify(
        "run-type-results",
        r#"
Param :: #run -> Type { return float32; };
command :: (x: Param) -> Param { return x; }
First :: struct { a: int; }
Other :: struct { a: int; }
Record :: struct { types: [2] Type; }
record :: #run -> Record { return .{.{First, Other}}; };
main :: () -> s32 {
    if type_of(command(3.0)) != float32 return 1;
    if record.types[0] != First || record.types[1] != Other return 2;
    return 0;
}
"#,
        &[],
    );
}

#[test]
fn run_type_results_keep_reflected_children_across_workspace_requests() {
    super::qualify(
        "run-type-resume",
        r#"
#import "Compiler";
Fields :: enum u16 { A :: 9; }
select :: () -> Type, int {
    info := cast(*Type_Info_Enum) Fields;
    current := get_current_workspace();
    options := get_build_options(current);
    return get_type(info.internal_type), 5;
}
main :: () -> s32 {
    t, n := #run select();
    if t != u16 || n != 5 return 1;
    return 0;
}
"#,
        &[],
    );
}

#[test]
fn run_type_results_select_closed_template_members_on_first_and_later_uses() {
    super::qualify(
        "run-template-types",
        r#"
#import "Compiler";
Payload :: struct { n := 42; }
Box :: struct(T: Type) {
    item: Payload;
    p: *Payload;
    callback: (*[2]Payload, T) -> bool;
    value: T;
}
first :: () -> Type {
    src := cast(*Type_Info_Struct) Box;
    return get_type(src.members[1].type);
}
second :: () -> Type {
    src := cast(*Type_Info_Struct) Box;
    return get_type(src.members[0].type);
}
third :: () -> Type {
    src := cast(*Type_Info_Struct) Box;
    cb := cast(*Type_Info_Procedure) src.members[2].type;
    return get_type(cb.argument_types[0]);
}
Ptr :: #run first();
Item :: #run second();
Nested :: #run third();
main :: () -> s32 {
    v: Item;
    p: Ptr = *v;
    a: [2]Payload;
    other: Nested = *a;
    if p.n != 42 || other.*[0].n != 42 return 1;
    return 0;
}
"#,
        &[],
    );
}

#[test]
fn run_type_results_reject_numeric_bits() {
    let source = cli::program(
        "run-type-bits",
        "Invalid :: #run -> Type { bits: u64 = 123; return (cast(*Type) *bits).*; };",
        &[],
    );
    let outcome = cli::command(&source, &["check", "main.jai", "-no_color"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&outcome.stderr);
    assert_eq!(outcome.status.code(), Some(1), "{err}");
    assert!(
        err.contains("#run result 1: returned Type has no certified value"),
        "{err}"
    );
}

#[test]
fn run_type_results_feed_another_run_in_a_generic_expansion() {
    super::qualify(
        "run-type-expand",
        r#"
Flags :: enum_flags u16 { A; }
describe :: (info: *Type_Info) -> bool, Type {
    if info.type != .ENUM return false, void;
    e := cast(*Type_Info_Enum) info;
    return true, ifx e.internal_type.runtime_size == 2 then u16 else u64;
}
unsigned :: ($I: Type) -> Type {
    #if I == s32 return u32;
    return I;
}
word :: (x: *$T) -> Type #expand {
    Base :: #run -> Type {
        if (cast(*Type_Info) T).type == .INTEGER return T;
        ok, ty := describe(type_info(T));
        if !ok return void;
        return ty;
    };
    U :: #run unsigned(Base);
    return U;
}
main :: () -> s32 {
    a: s32; b: Flags;
    if word(*a) != u32 return 1;
    if word(*b) != u16 return 2;
    return 0;
}
"#,
        &[],
    );
}

#[test]
fn ctfe_type_globals_keep_their_issuing_descriptor_across_runs() {
    super::qualify(
        "ctfe-type-global",
        r##"
First :: struct { a: s32; }
Second :: struct { b: int; }
Other :: struct { a: s32; }
Wrapper :: struct { member: First; }
wrapped := type_info(Wrapper);
retained := int;
first := First;
second := Second;
cached: *Type_Info;

capture :: () -> bool {
    cached = cast(*Type_Info) first;
    if retained != int || wrapped != type_info(Wrapper) return false;
    return first == First && cached == cast(*Type_Info)type_info(First);
}
inspect :: () -> bool {
    next := cast(*Type_Info_Struct) second;
    old := cast(*Type_Info_Struct) first;
    return first == First && first != Other && retained == int
        && cached == cast(*Type_Info)type_info(First)
        && wrapped.members[0].type == cached
        && cast(u64)cached == cast(u64)type_info(First)
        && old == cast(*Type_Info_Struct)cached
        && old != next && old.members[0].name == "a" && next.members[0].name == "b";
}
#assert #run capture();
#assert #run inspect();
main :: () -> s32 {
    if first != First || second != Second return 1;
    return 0;
}
"##,
        &[],
    );
}

#[test]
fn a_pointer_load_observes_the_later_store_through_an_overlay() {
    super::qualify(
        "pointer-overlay",
        r#"
Cell :: struct { rows: [2]*void; #overlay(rows) pointers: [2]*void = ---; }
read :: () -> int {
    marker: void;
    ready := 42;
    cell: Cell;
    cell.rows[1] = *marker;
    cell.pointers[1] = *ready;
    return (cast(*int) cell.rows[1]).*;
}
#assert #run read() == 42;
main :: () -> s32 { if read() != 42 return 1; return 0; }
"#,
        &[],
    );
}

#[test]
fn returning_a_field_of_a_pointer_iteration_keeps_the_callers_slot() {
    let source = cli::program(
        "pointer-iteration",
        include_str!("../fixtures/pointer_iteration.jai"),
        &[],
    );
    cli::run(&source, &["-no_color"]);
}
