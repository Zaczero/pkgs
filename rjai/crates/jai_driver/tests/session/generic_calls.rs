//! Exercise specialization through the unmodified stock modules and the emitted program.
use super::cli;

fn qualify(name: &str, program: &str, files: &[(&str, &str)], rejection: Option<&str>) {
    match rejection {
        None => super::qualify(name, program, files),
        Some(expected) => super::reject(name, program, files, expected),
    }
}

#[test]
fn open_template_arguments_name_the_default_needed_to_check_them() {
    qualify(
        "explicit-default-types",
        r#"
Ticket :: struct(n: $T, m: $U = n, total: U = m) { value: U = total; }
forward :: ($n: $E) -> Ticket(n, n, total = n) { return .{}; }
fixed :: ($n: $E) -> Ticket(n, cast(s16) 2, total = 37) { return .{}; }
main :: () -> s32 {
    if forward(cast(s32) 19).value != 19 || fixed(true).value != 37 return 1;
    return 0;
}"#,
        &[],
        None,
    );
    for value in ["37", "n"] {
        qualify(
            &format!("skipped-default-{value}"),
            &format!(
                r#"
Ticket :: struct(n: $T, m: $U = n, total: U = m) {{ value: U = total; }}
make :: ($n: $E) -> Ticket(n, total = {value}) {{ return .{{}}; }}
main :: () {{ a := make(cast(s16) 37); }}
"#
            ),
            &[],
            Some("the type of `total` depends on the omitted argument `m`"),
        );
    }
}

#[test]
fn a_later_template_type_pattern_is_in_scope_across_the_signature() {
    qualify(
        "forward-template-type-pattern",
        r#"
Record :: struct(Key: Type, Value: Type) { value: Value; }
read :: (out: *[..] T, record: Record(Value = T, Key = $T), fallback: T) -> T {
    if out.count == 0 return record.value;
    return fallback;
}
main :: () -> s32 {
    small: Record(u8, u8); small.value = 19;
    wide: Record(s32, s32); wide.value = 61;
    bytes: [..] u8;
    ints: [..] s32;
    if read(*bytes, small, 0) != 19 return 1;
    if read(fallback = 0, record = wide, out = *ints) != 61 return 2;
    return 0;
}
"#,
        &[],
        None,
    );
    qualify(
        "forward-template-reference-is-not-the-source",
        r#"
Pair :: struct(L: Type, R: Type) { left: L; right: R; }
Both :: struct { #as small: Pair(s32, u8); #as wide: Pair(s32, s32); }
inspect :: (first: R, pair: *Pair(L, $R), key: $L) {}
main :: () { both: Both; inspect(cast(u8) 1, *both, cast(s32) 2); }
"#,
        &[],
        Some("ambiguous `#as` conversion"),
    );
    qualify(
        "forward-template-undefined-type",
        r#"
Record :: struct(Key: Type, Value: Type) { value: Value; }
read :: (out: *[..] Missing, record: Record($T, T)) {}
main :: () { read(null, Record(u8, u8).{}); }
"#,
        &[],
        Some("unknown type Missing"),
    );
    qualify(
        "forward-template-value-is-not-a-type",
        r#"
Sized :: struct(Count: int) { index: int; }
read :: (out: *[..] N, record: Sized($N)) {}
main :: () { read(null, Sized(8).{}); }
"#,
        &[],
        Some("unknown type N"),
    );
}

#[test]
fn structural_template_patterns_declare_only_their_type_slots() {
    qualify(
        "nested-template-patterns",
        r#"
Box :: struct(Item: Type) { value: Item; }
Holder :: struct(Item: Type) { value: Item; }
nested :: (v: T, b: Holder(Box($T))) -> T { return v; }
Slot :: struct(Tag: int, Item: Type) { value: Item; }
Tagged :: #bake_arguments Slot(Tag = 3);
read :: (v: T, b: Box(Tagged(Item = **$T))) -> T { return v; }
plain :: (b: Box(*T), v: $T) -> T { return v; }
callback :: (v: T, b: Box(#type (T) -> $T)) -> T { return v; }
consume :: (op: (Box(*u16)) -> u16) -> u16 { return op(.{}); }
probe :: (x: $U) -> s32 {
    pair: Holder(Box(u8));
    if nested(40, pair) != 40 return 6;
    tagged: Box(Slot(3, **u8));
    p: Box(*u16);
    fn_box: Box(#type (u8) -> u8);
    if read(41, tagged) != 41 return 1;
    if plain(p, x) != 42 return 2;
    if callback(43, fn_box) != 43 return 3;
    if consume((b: Box(*$V)) -> V { return 44; }) != 44 return 4;
    if consume((b: Box(*$U)) -> U { return 45; }) != 45 return 5;
    return 0;
}
#assert #run probe(cast(u16) 42) == 0;
main :: () -> s32 { return probe(cast(u16) 42); }
"#,
        &[],
        None,
    );
    qualify(
        "nested-template-value-is-not-a-type",
        r#"
Box :: struct(Item: Type) { value: Item; }
Sized :: struct(Count: int) { index: int; }
read :: (v: N, b: Box(Sized($N))) {}
main :: () { b: Box(Sized(8)); read(1, b); }
"#,
        &[],
        Some("unknown type N"),
    );
    qualify(
        "template-pointer-reference-is-not-a-declaration",
        r#"
Box :: struct(Item: Type) { value: Item; }
read :: (v: T, b: Box(*T)) {}
main :: () { b: Box(*u8); read(1, b); }
"#,
        &[],
        Some("unknown type T"),
    );
}

#[test]
fn overloaded_callback_values_wait_for_a_complete_signature() {
    qualify(
        "callback-overload-context",
        r#"
M :: #import,file "operations.jai";
over :: (n:u8) -> int { return 8; }
over :: (n:u16) -> int { return 16; }
family :: over;
apply :: (f:($T)->int, x:T) -> int { return f(x); }
peer :: (f:(T)->int, x:$T) -> int { return f(x); }
fixed :: ($f:($T)->int, x:T) -> int { return f(x); }
small :: () -> u8 { return 1; }
install :: () -> u8 #expand { `over := 11; return 1; }
probe :: () -> s32 {
    local :: over;
    if apply(over, cast(u8) 1) != 8 || peer(over, cast(u16) 1) != 16 return 1;
    if apply(x=small(), f=over) != 8 || apply(local, cast(u16) 1) != 16 return 2;
    if fixed(family, small()) != 8 || apply(M.over, small()) != 18 return 3;
    if fixed(M.family, cast(u16) 1) != 26 return 4;
    {
        result := fixed(over, install());
        if result != 8 || over != 11 return 5;
    }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[(
            "operations.jai",
            r#"
over :: (n:u8) -> int { return 18; }
over :: (n:u16) -> int { return 26; }
family :: over;
"#,
        )],
        None,
    );
    let source = r#"
over :: (n:u8) -> bool { return true; }
over :: (n:u16) -> int { return 16; }
apply :: (f:($T)->int, x:T) -> int { return f(x); }
open :: (f:($T)->$R, x:T) -> R { return f(x); }
"#;
    for (name, body, message) in [
        (
            "wrong-return",
            "apply(over, cast(u8) 1);",
            "no unique over overload",
        ),
        (
            "open-return",
            "n: int = open(over, cast(u16) 1);",
            "missing binding for $R",
        ),
        ("no-context", "p := over;", "`over` is overloaded"),
        (
            "unknown",
            "apply(missing, cast(u8) 1);",
            "undeclared name missing",
        ),
    ] {
        qualify(
            &format!("callback-overload-{name}"),
            &format!("{source} main :: () {{ {body} }}"),
            &[],
            Some(message),
        );
    }
    qualify(
        "callback-nested-invocation",
        r#"
narrow :: (v:u8) -> int { return 8; }
wide :: (v:u16) -> int { return 16; }
Narrow :: #type (u8) -> int;
Wide :: #type (u16) -> int;
pick :: (a:$T, b:u16) -> Narrow { return narrow; }
pick :: (a:u64, b:u64) -> Wide { return wide; }
apply :: (f:($T)->int, x:T) -> int { return f(x); }
main :: () { apply(pick(b=1, a=4294967297), cast(u8) 1); }
"#,
        &[],
        Some("call is ambiguous between 2 overloads"),
    );
}

#[test]
fn callback_patterns_declare_types_for_the_whole_formal_list() {
    qualify(
        "forward-callback-patterns",
        r#"
step :: (n: $U) -> u8 { return cast(u8) (n + 1); }
apply :: (x: T, $op: (A) -> $T, a: $A) -> T { return x + op(a); }
map :: (n: V, op: ($V) -> int) -> int { return op(n); }
double :: (n: s32) -> int { return n * 2; }
probe :: () -> s32 {
    if apply(cast(u8) 3, step, cast(s32) 5) != 9 return 1;
    if map(xx 6, double) != 12 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "callback-name-is-not-a-type",
        "f :: (x: Missing, op: (Missing: int) -> int) {} main :: () { f(1, null); }",
        &[],
        Some("unknown type Missing"),
    );
}

#[test]
fn literal_patterns_distinguish_new_binders_from_enclosing_constants() {
    qualify(
        "literal-patterns",
        r#"
Box :: struct(Item: Type, Count: int) { item: Item; }
consume :: (f: (Box(s16, 3)) -> s16) -> s16 { return f(.{39}); }
pair :: (f: #type ([2]int) -> int) -> int { return f(.[3, 5]); }
invoke :: (f: ((s16) -> s16) -> s16) -> s16 {
    return f((value: s16) -> s16 { return value + 1; });
}
describe :: (f: #type (Box($Item, 3)) -> s16 #no_context) -> Type { return Item; }
probe :: (witness: $T) -> s32 {
    if consume((b: Box($V, $N)) -> V { return b.item + cast(V) N; }) != 42 return 1;
    if invoke((op: ($U) -> U) -> U { return op(41); }) != 42 return 2;
    if describe((b: Box($T, 3)) -> s16 { return b.item; }) != T return 3;
    if pair((v: [$K]int) -> int { return K + v[1]; }) != 7 return 4;
    return 0;
}
#assert #run probe(cast(s16) 0) == 0;
main :: () -> s32 { return probe(cast(s16) 0); }
"#,
        &[],
        None,
    );
    qualify(
        "literal-captured-extent",
        r#"
pair :: (f: #type ([2]int) -> int) -> int { return f(.[3, 5]); }
get :: ($N:int) -> int { return pair((v: [$N]int) -> int { return N + v[1]; }); }
main :: () { get(3); }
"#,
        &[],
        Some("cannot convert from `([3]s64) -> s64` to `([2]s64) -> s64`"),
    );
}

#[test]
fn explicit_type_parameters_own_dependent_operands() {
    qualify(
        "type-owner",
        r#"
T :: string;
Kind :: Type;
Style :: enum { PLAIN; BOLD; }
Box :: struct(Item: Type) { value: Item; }
read :: (x: Box(T), $T: Kind) -> T { return x.value; }
choose :: ($x: T, $T: Type = Style) -> T { return x; }
width :: (x: T, $$T: Type) -> int { return size_of(type_of(x)); }
promote :: ($$T: Type, x: T) -> T #modify { if T != u8 return false; T = u16; return true; } { return x; }
apply :: ($cb: (T) -> int, $T: Type = u8) -> int { return cb(4); }
probe :: () -> bool {
    return read(.{value = 3}, u8) == 3 && choose(.BOLD) == Style.BOLD
        && width(cast(s32) 2, int) == 8 && promote(u8, xx 265) == 265
        && apply((a) => cast(int) a + 3) == 7;
}
#assert #run probe();
main :: () -> s32 { if probe() return 0; return 1; }
"#,
        &[],
        None,
    );
    qualify(
        "type-dependent-runtime",
        r#"
read :: ($$T: Type, x: T) -> Type { return T; }
probe :: (tag: Type) -> Type { return read(tag, cast(u8) 1); }
main :: () { probe(int); }
"#,
        &[],
        Some("pass a constant type for `T`"),
    );
}

#[test]
fn explicit_type_defaults_see_converted_inputs_before_deciding_visibility() {
    qualify(
        "type-publication",
        r#"
flag :: false;
YES :: true;
ticket :: 5;
count: int;
which :: (a:bool) -> Type { count += 1; return ifx a then Code else int; }
expose :: () -> int #expand { `ticket :: 12; return 3; }
get :: ($flag:bool, x:T, $n:int, $T:Type=#run which(flag)) -> int #expand { return n; }
skip :: (x:T, $T:Type) -> int #expand { return 7; }
valid :: (x:u8, $n:int=#run unwanted()) -> int { return n; }
valid :: (x:T, $T:Type=u16, $n:int=#run unwanted()) -> int { return n; }
valid :: (x:bool) -> int { return 3; }
truth :: () -> bool { return true; }
unwanted :: () -> int { count += 100; return 0; }
probe :: () -> bool {
    a := get(x=expose(), n=ticket, flag=YES);
    b := get(false, expose(), ticket);
    return a == 5 && b == 12 && ticket == 12 && skip(missing(1), Code) == 7 && valid(truth()) == 3;
}
check :: () -> bool { return probe() && count == 2; }
#assert #run check();
main :: () -> s32 { if probe() return 0; return 1; }
"#,
        &[],
        None,
    );
    qualify(
        "type-default-circular",
        r#"
ticket :: 5;
n :: 12;
which :: (a:int) -> Type { return ifx a == 5 then Code else int; }
expose :: () -> int #expand { `ticket :: 12; return 3; }
get :: (x:T, $n:int, $T:Type=#run which(n)) -> int #expand { return n; }
main :: () { get(expose(), ticket); }
"#,
        &[],
        Some("cannot resolve the default for `T`"),
    );
}

#[test]
fn contextual_array_literals_use_named_and_specialized_parameter_types() {
    qualify(
        "array-arguments",
        r#"
weight :: (base: int, step := 7, labels: []string = string.["default"], tail := 3) -> int {
    return base + step + labels.count + tail;
}
combined :: (a: []$T, b: []T) -> int { return a.count + b.count; }
probe :: () -> s32 {
    if weight(2, labels = []) != 12 return 1;
    if combined(string.["green"], ["red", "blue"]) != 3 return 2;
    values: [2]int = [4, 9];
    if combined(values, [7]) != 3 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn contextual_bare_braces_store_structs_through_stock_array_add() {
    qualify(
        "bare-brace-storage",
        r#"
#import "Basic";
Pair :: struct { number: int = 17; proc: () -> int; }
Kind :: enum { OTHER; CODEPOINT; }
Event :: struct { kind: Kind; value: int; }
Point :: struct { x: int = 31; y: int = 47; }
Payload :: union { value: int; }
callback :: () -> int { return 53; }
number_of :: (p: Pair) -> int { return p.number; }
empty :: () -> Point { return {}; }
apply :: (body: Code) #expand { #insert body; }
probe :: (number: int, proc: () -> int) -> s32 {
    named: [..] Pair;
    anon: [..] struct { number: int; proc: () -> int; };
    defer array_free(named);
    defer array_free(anon);
    array_add(*named, { number, proc });
    array_add(*anon, { number + 1, proc });
    if named.count != 1 || named[0].number != 79 || named[0].proc() != 53 return 1;
    if anon.count != 1 || anon[0].number != 80 || anon[0].proc() != 53 return 2;

    defaults: Point = {};
    from_return := empty();
    if defaults.x != 31 || defaults.y != 47 || from_return.x != 31 || from_return.y != 47 return 3;
    if number_of({}) != 17 return 4;
    event: Event = { .CODEPOINT, number };
    if event.kind != .CODEPOINT || event.value != 79 return 5;
    point: Point = { y = 2, x = 1, };
    if point.x != 1 || point.y != 2 return 6;
    point = .{ y = 41, x = 13 };
    if point.x != 13 || point.y != 41 return 7;
    payload: Payload = { value = number };
    if payload.value != 79 return 8;

    fixed: [2] int = { 2, 5, };
    slice: [] int = { 7, 11 };
    ordinary := int.[17, 19];
    if fixed[0] != 2 || fixed[1] != 5 || slice.count != 2 || slice[0] != 7 || slice[1] != 11 return 9;
    if ordinary[0] != 17 || ordinary[1] != 19 return 10;
    { event.value += 3; }
    if event.value != 82 return 11;
    apply({ { event.value += 5; } });
    if event.value != 87 return 12;
    return 0;
}
#assert #run probe(79, callback) == 0;
main :: () -> s32 { return probe(79, callback); }
"#,
        &[],
        None,
    );
}

#[test]
fn native_descriptor_handles_more_than_256_template_sources() {
    use std::fmt::Write as _;
    let mut source = String::new();
    for i in 0..257 {
        writeln!(source, "A{i} :: struct(T: Type) {{ x:T; }}").unwrap();
    }
    source.push_str("Root :: struct {\n");
    for i in 0..257 {
        writeln!(source, "v{i}: A{i}(int);").unwrap();
    }
    source.push_str("}\nmain :: () -> s32 { i := type_info(Root); if i.members.count != 257 return 1; return 0; }");
    qualify("wide-descriptor", &source, &[], None);
}

#[test]
fn contextual_bare_braces_preserve_descriptor_aliases() {
    qualify(
        "descriptor-aliases",
        r#"
text :: (p: *u8, n: s32) -> string { return {cast(s64) n, p}; }
view :: (p: *u8, n: int) -> []u8 { return {xx n, p}; }
probe :: () -> s32 {
    bytes: [300]u8;
    s := text(bytes.data, 2);
    v := view(bytes.data, bytes.count);
    named: []u8 = {data = bytes.data, count = 1};
    if s.count != 2 || s.data != bytes.data || v.count != 300 || v.data != bytes.data return 1;
    if named.count != 1 || named.data != bytes.data return 2;
    v[0] = 67;
    if s[0] != 67 || named[0] != 67 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn positional_struct_literals_select_complete_shapes() {
    qualify(
        "positional-struct",
        r#"
#import "Math";
pick :: (p: Vector2) -> s32 { return 2; }
pick :: (p: Vector3) -> s32 { return 3; }
Row :: struct {
    using point: Vector2;
    #overlay(point) alias: Vector2 = ---;
    marker: void;
    id: s32;
}
Options :: struct {
    a: s32;
    #overlay(a) alias: s32 = ---;
    marker: void;
    b: s32;
    c: s32 = 7;
    d: s32;
}
Placed :: struct {
    x, y, z: s32;
    #place x; components: [3]s32 = ---;
    #place x; r, g, b: s32;
    #place y; second: s32 = ---;
    third: s32 = ---;
    tail: s32;
}
Payload :: union { value: s32; bits: u32; }
probe :: (x: float, n: s32) -> s32 {
    if pick(.{x, x}) != 2 || pick(.{x, x, x}) != 3 return 1;
    row := Row.{.{x, x}, n};
    if row.x != x || row.id != n return 2;
    mixed := Options.{n, 4, d = 13};
    if mixed.a != n || mixed.b != 4 || mixed.c != 7 || mixed.d != 13 return 3;
    payload := Payload.{n};
    if payload.value != n return 4;
    v := Placed.{n, 7, 8, 9};
    if v.r != n || v.g != 7 || v.b != 8 || v.third != 8 || v.tail != 9 return 6;
    if v.components[0] != n || v.second != 7 || v.components[2] != 8 return 5;
    return 0;
}
#assert #run probe(1.5, 42) == 0;
main :: () -> s32 { return probe(1.5, 42); }
"#,
        &[],
        None,
    );
}

#[test]
fn positional_struct_arity_is_not_an_overload_preference() {
    let declarations = r#"
Pair :: struct { x, y: int; #overlay(x) alias: int = ---; }
Triple :: struct { x, y: int; z: int = 7; }
Placed :: struct { x: int; #place x; y: int = ---; }
pick :: (p: Triple) {}
pick :: (p: Pair) {}
"#;
    for (name, body, error) in [
        (
            "short",
            "p: Pair = .{1};",
            "too few values for `Pair`: expected 2, found 1",
        ),
        (
            "short-default",
            "t := Triple.{1, 2};",
            "too few values for `Triple`: expected 3, found 2",
        ),
        (
            "extra-placed",
            "p: Placed = {1, 2};",
            "too many values for `Placed`",
        ),
        (
            "extra-alias",
            "p := Pair.{1, 2, 3};",
            "too many values for `Pair`: expected at most 2, found 3",
        ),
        ("ambiguous-empty", "pick(.{});", "ambiguous between"),
        ("ambiguous-named", "pick(.{x = 1});", "ambiguous between"),
    ] {
        qualify(
            name,
            &format!("{declarations} main :: () {{ {body} }}"),
            &[],
            Some(error),
        );
    }
}

#[test]
fn contextual_bare_braces_reject_missing_or_conflicting_context() {
    let declarations = r#"
Pair :: struct { x: int; y: int; }
Other :: struct { x: int; y: int; }
pick :: (p: Pair) {}
pick :: (p: Other) {}
generic :: (x: $T) {}
"#;
    for (name, body, error) in [
        (
            "extra-field",
            "p: Pair = {1, 2, 3};",
            "too many values for `Pair`",
        ),
        (
            "wrong-field-type",
            r#"p: Pair = {1, "two"};"#,
            "cannot convert",
        ),
        (
            "no-context",
            "p := {1, 2};",
            "bare-brace literal needs an expected",
        ),
        (
            "nested-field",
            "xs: []Pair = {{1, 2}, {wrong = 3}};",
            "`Pair` has no field `wrong`",
        ),
        (
            "nested-no-context",
            "p := {{1, null}};",
            "bare-brace literal needs an expected",
        ),
        (
            "wrong-data",
            "p: *u32; s: string = {1, p};",
            "cannot convert",
        ),
        ("wrong-view", "p: *u32; s: []u8 = {1, p};", "cannot convert"),
        (
            "duplicate-count",
            "s: []u8 = {1, count = 2};",
            "field initialized twice",
        ),
        (
            "distinct-string",
            "Text :: #type,distinct string; s: Text = {0, null};",
            "bare-brace literal needs an expected",
        ),
        ("unbound", "generic({1, 2});", "cannot infer"),
        ("ambiguous", "pick({1, 2});", "ambiguous between"),
        (
            "block",
            "p: Pair = { y := 2; y };",
            "a statement block is not an aggregate literal",
        ),
    ] {
        qualify(
            name,
            &format!("{declarations} main :: () {{ {body} }}"),
            &[],
            Some(error),
        );
    }
}

#[test]
fn square_extents_are_values_bound_before_the_element_and_result_types() {
    qualify(
        "inverse",
        r#"
Math :: #import "Math";
square :: (m: [$N][N]int) -> [N]int {return m[0];}
main :: () -> s32 {
    a: [2][2]int; a[0][1] = 9;
    if square(a)[1] != 9 return 1;
    ok, m := Math.inverse(Math.Matrix4_Identity);
    if !ok || m._11 != 1 || m._21 != 0 return 2;
    return 0;
}"#,
        &[],
        None,
    );
    qualify(
        "rectangle",
        "square :: (m:[$N][N]int) {} main :: () { m:[2][3]int; square(m); }",
        &[],
        Some("expects `"),
    );
}

#[test]
fn computed_extents_use_the_declaration_and_converted_arguments() {
    qualify(
        "signature-extent",
        r#"
BIAS :: 2;
left :: 70;
pack :: ($left: int, $right: int) -> [left + right + BIAS]u8 {
    out: [left + right + BIAS]u8;
    out[0] = cast(u8)left;
    return out;
}
partial :: #bake_arguments pack(left = 3);
parity :: ($token: u64) -> [1 + token % 2]u8 { out: [1 + token % 2]u8; return out; }
offset :: ($n: int) -> [n + size_of(u16) + cast(u8)3]u8 { a:[n + 5]u8; return a; }
probe :: () -> s32 {
    BIAS :: 90;
    a := partial(5);
    b := pack(5, 3);
    if type_of(a) != [10]u8 || type_of(b) != [10]u8 || a[0] != 3 || b[0] != 5 return 1;
    if type_of(partial(6)) != [11]u8 return 2;
    if type_of(parity(18446744073709551615)) != [2]u8 return 3;
    if type_of(parity(0)) != [1]u8 return 4;
    if type_of(offset(2)) != [7]u8 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "signature-extent-runtime-shadow",
        "n :: 90; bad :: (n:int) -> [1+n]u8 { out:[91]u8; return out; } main :: () { a := bad(2); }",
        &[],
        Some("array extent requires a compile-time argument"),
    );
    qualify(
        "signature-extent-runtime-type-shadow",
        "n :: 90; bad :: (n:Type) -> [1+n]u8 { out:[91]u8; return out; } main :: () { a := bad(u8); }",
        &[],
        Some("array extent requires a compile-time argument"),
    );
    qualify(
        "signature-extent-unresolved-run",
        "n :: 90; id :: (x:int)->int {return x;} bad :: ($n:int) -> [#run id(n)]u8 { out:[90]u8; return out; } main :: () { a := bad(2); }",
        &[],
        Some("dependent array extent requires integer arithmetic"),
    );
    qualify(
        "signature-extent-overflow",
        "bad :: ($n:u8) -> [n+1]u8 { out:[0]u8; return out; } main :: () { a := bad(255); }",
        &[],
        Some("arithmetic overflow"),
    );
}

#[test]
fn computed_extent_right_operands_follow_the_left_operand_type() {
    qualify(
        "signature-extent-right-hints",
        r#"
cast_one :: ($n: u8) -> [n + xx 1]u8 { a: [3]u8; return a; }
mask :: ($n: u8) -> [n + ~0]u8 { a: [255]u8; return a; }
probe :: () -> s32 {
    if type_of(cast_one(2)) != [3]u8 return 1;
    if type_of(mask(0)) != [255]u8 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "signature-extent-right-mask-overflow",
        "bad :: ($n:u8) -> [(n + ~0) + 1]u8 { out:[0]u8; return out; } main :: () { a := bad(0); }",
        &[],
        Some("arithmetic overflow"),
    );
}

#[test]
fn computed_lengths_constrain_arrays_without_becoming_deductions() {
    qualify(
        "signature-extent-constraint",
        r#"
length :: ($n: int, a, b: [(n+1)*2]$T, c: [$M]T, d: [M]T) -> int {
    return a.count + b.count + M + d.count;
}
count :: (x: [3]u8) -> int { return x.count; }
apply :: ($n: int, fn: ([n+1]u8) -> int, x: [n+1]u8) -> int { return fn(x); }
many :: ($n: int, xs: ..[n+1]u8) -> int { return xs.count + xs[0].count; }
changed :: ($n: int = -2, x: [n+1]u8) -> [n+1]u8 #modify { n = 2; return true; } { return x; }
get :: ($n: int = 2, x: [n+1]u8) -> u8 { return x[2]; }
first :: ($n: int, x: [n+1]$T) -> T { return x[0]; }
id :: (x:int) -> int { return x; }
closed :: ($n: int) -> [#run id(2)]u8 { return .[1,2]; }
probe :: () -> s32 {
    x: [2]u8; y: [3]u8; empty: [0]u8;
    if length(0, x, x, y, y) != 10 return 1;
    if length(-1, empty, empty, x, x) != 4 return 2;
    if apply(2, count, y) != 3 || many(1, x, x) != 4 return 3;
    a := changed(x = .[4,5,6]);
    if type_of(a) != [3]u8 || a[2] != 6 return 4;
    if get(x = .[3,4,5]) != 5 return 5;
    if type_of(first(1,x)) != u8 || type_of(closed(7)) != [2]u8 return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "signature-extent-callback-shadow",
        "bad :: ($n:int, cb:($n:int)->[n+1]u8) {} main :: () { bad(2,null); }",
        &[],
        Some("array extent cannot depend on a callback's own value slot"),
    );
    qualify(
        "signature-extent-bare-shadow",
        "bad :: ($n:int, cb:($n:int)->[n]u8) {} main :: () { bad(2,null); }",
        &[],
        Some("array extent cannot depend on a callback's own value slot"),
    );
    qualify(
        "signature-extent-pack-shadow",
        "n :: 90; bad :: (n: ..int) -> [n+1]u8 { a:[91]u8; return a; } main :: () { a := bad(2); }",
        &[],
        Some("array extent requires an integer, not a variadic argument"),
    );
    qualify(
        "signature-extent-mismatch",
        "bad :: (x: [$M]u8, y: [M+1]$T) {} main :: () { a: [3]u8; bad(a,a); }",
        &[],
        Some("expects `"),
    );
}

#[test]
fn runtime_callback_extents_are_checked_after_modify() {
    qualify(
        "signature-extent-callback-modify",
        r#"
count :: (x: [3]u8) -> int { return x.count; }
pass :: ($n: int, fn: ([n+1]u8) -> $T = (x: [3]u8) -> int { return x.count; }) -> T
#modify { n = 2; return true; } { x: [3]u8; return fn(x); }
#assert #run pass(-2, count) == 3;
#assert #run pass(-2) == 3;
#assert #run pass(2, (x) => x.count) == 3;
main :: () {}
"#,
        &[],
        None,
    );
    for (name, formal) in [
        ("ordinary", "$fn: ([n+1]u8) -> int"),
        ("partial", "$fn: ([n+1]u8) -> $T"),
        ("pack", "$fn: ..([n+1]u8) -> $T"),
    ] {
        qualify(
            &format!("signature-extent-capture-{name}"),
            &format!(
                r#"
count :: (x: [3]u8) -> int {{ return x.count; }}
pass :: ($n: int, {formal}) #modify {{ n = 2; return true; }} {{}}
main :: () {{ pass(-2, count); }}
"#
            ),
            &[],
            Some("array extent must be a nonnegative integer"),
        );
    }
}

#[test]
fn signature_queries_observe_the_same_slice_as_the_variadic_body() {
    qualify(
        "pack-type-query",
        r#"
empty :: (xs: ..$T) -> type_of(xs) { return .[]; }
any_empty :: (xs: ..Any) -> type_of(xs) { return .[]; }
main :: () -> s32 {
    a := empty(cast(s16) 1);
    b := any_empty(true, 3);
    if type_of(a) != []s16 || type_of(b) != []Any return 1;
    if a.count != 0 || b.count != 0 return 2;
    return 0;
}"#,
        &[],
        None,
    );
}

#[test]
fn signature_queries_use_the_unpeeled_formal_and_specialized_namespace() {
    qualify(
        "signature-type-query",
        r#"
Cell :: struct(E: Type) { x: E; }
Defaulted :: struct(E: Type, Item: Type = E) { x: Item; }
get :: (c: Defaulted($T)) -> c.Item { return c.x; }
keep :: (c: Cell) -> type_of(c) { return c; }
second :: (c: *Cell($T), next: type_of(c)) -> type_of(c) { return next; }
choose :: (a: Type, b: Type) -> Type { return b; }
Pick :: struct(A: Type, B: Type) { Result :: #run choose(A, B); }
wrap :: (a: $A, b: $B) -> Cell(Pick(A, B).Result) { return .{b}; }
main :: () -> s32 {
    a := wrap(true, cast(s16) 37);
    b := wrap(false, cast(s32) 90001);
    c := keep(a);
    if type_of(c) != Cell(s16) || c.x != 37 return 1;
    if second(*a, *c) != *c return 2;
    d: Defaulted(s16); d.x = 37;
    if type_of(get(d)) != s16 || get(d) != 37 return 4;
    if type_of(keep(b)) != Cell(s32) || keep(b).x != 90001 return 3;
    return 0;
}"#,
        &[],
        None,
    );
}

#[test]
fn signature_projects_the_selected_template_argument_not_storage() {
    qualify(
        "signature-projection",
        r#"
Node :: struct (Item: Type) { data: Item; }
get :: (node: *$T/Node) -> *T.Item { same: *T = node; return *same.data; }
head :: (node: *Node) -> *node.Item { return get(node); }
Vector :: struct (N: int, Scalar: Type) { x: Scalar; }
dot :: (left: $V/Vector, right: V) -> V.Scalar { return left.x * right.x; }
main :: () -> s32 {
    narrow: Node(u8); wide: Node(s32);
    narrow.data = 13; wide.data = 521;
    p: *u8 = head(*narrow);
    q: *s32 = get(*wide);
    if p.* != 13 || q.* != 521 return 1;
    v: Vector(2, s32); v.x = 7;
    if dot(v, v) != 49 return 2;
    callback: (*Node(s32)) -> *s32 = get;
    if callback(*wide) != q return 3;
    return 0;
}"#,
        &[],
        None,
    );
}

#[test]
fn subtype_constraint_keeps_the_receiver_and_projects_the_embedded_arguments() {
    qualify(
        "template-outer",
        r#"
Access :: struct (Item: Type, read: (Item) -> s32) {}
access :: (o: Outer(s64)) -> s32 { return o.data; }
Layer :: struct { using #as base: Access(Outer(s64), access); }
Outer :: struct (Marker: Type) { data: s32; using #as layer: Layer; }
get :: (x: $T/Access) -> s32 { return x.read(x); }
put :: (x: *$T/Access, value: s32) -> *T.Item { same: *T = x; same.data = value; return same; }
main :: () -> s32 {
    o: Outer(s64);
    p: *Outer(s64) = put(*o, 17);
    if p != *o || get(o) != 17 || get(p) != 17 return 1;
    callback: (*Outer(s64), s32) -> *Outer(s64) = put;
    if callback(*o, 35) != *o || o.data != 35 return 2;
    return 0;
}"#,
        &[],
        None,
    );
    qualify(
        "template-baked",
        r#"
Node :: struct (Item: Type) { data: Item; }
Outer :: struct { using #as inner: Node(s32); }
get :: (x: *$T/Node) -> *T.Item { return *x.data; }
read :: #bake_constants get(T = Outer);
main :: () -> s32 { o: Outer; o.data = 12; return read(*o).* - 12; }"#,
        &[],
        None,
    );
    qualify(
        "template-plain",
        r#"
Node :: struct (Item: Type) { data: Item; }
Outer :: struct { using inner: Node(s32); }
read :: (x: *$T/Node) -> *T.Item { return *x.data; }
main :: () { o: Outer; y := read(*o); }"#,
        &[],
        Some("expects `*"),
    );
}

#[test]
fn baked_numeric_literals_wait_for_typed_references() {
    qualify(
        "baked-literal-reference",
        r#"
first :: (x: $T, y: T) -> T { return x; }
small :: #bake_arguments first(241, cast(u8) 2);
converted :: #bake_arguments first(y = cast(float64) 2, x = 241);
fallback :: #bake_arguments first(y = 2, x = 1.5);
wide :: #bake_arguments first(18446744073709551615, 2);
choose :: (x: $T, y: T, z: T) -> T { return y; }
forward :: #bake_arguments choose(y = 1.5, z = 2);
reverse :: #bake_arguments choose(z = 2, y = 1.5);
probe :: () -> s32 {
    a := small(); b := converted(); c := fallback(); d := wide();
    if type_of(a) != u8 || a != 241 return 1;
    if type_of(b) != float64 || b != 241.0 return 2;
    if type_of(c) != float32 || c != 1.5 return 3;
    if type_of(d) != u64 || d != 18446744073709551615 return 4;
    f := forward(0.0); r := reverse(0.0);
    if type_of(f) != float32 || type_of(r) != float32 || f != 1.5 || r != f return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "baked-literal-range",
        r#"
first :: (x: $T, y: T) -> T { return x; }
f :: #bake_arguments first(256, cast(u8) 2);
main :: () { a := f(); }"#,
        &[],
        Some("`256` is outside the range of `u8`"),
    );
}

#[test]
fn baked_operands_convert_to_the_declaring_type_before_capture() {
    qualify(
        "baked-owner",
        r#"
first :: (x: $T, y: T) -> T {
    #assert type_of(x) == T && type_of(y) == T;
    return x;
}
a :: #bake_arguments first(1, xx 2);
b :: #bake_arguments first(y=xx 2, x=1);
c :: #bake_arguments first(cast(int) 1, cast(u8) 2);
d :: #bake_arguments first(y=cast(u8) 2, x=cast(int) 1);
last :: (x: T, y: $T) -> T { #assert type_of(x) == T; return x; }
e :: #bake_arguments last(cast(u8) 7, cast(u16) 8);
fit :: #bake_arguments last(cast(u16) 7, cast(u8) 8);
partial :: #bake_arguments first(y=cast(u16) 7);
closed :: #bake_arguments partial(x=cast(u8) 8);
group :: (x, y: $T) -> T { #assert type_of(y) == T; return y; }
g :: #bake_arguments group(y=cast(u8) 2, x=cast(u16) 1);
array :: (x: [2]$T, y: T) -> T { #assert type_of(y) == T; return y; }
h :: #bake_arguments array(y=cast(u8) 4, x=u16.[1,2]);
fixed :: ($x: $T, $y: T) -> T { #assert type_of(y) == T; return y; }
i :: #bake_constants fixed(y=cast(u8) 2, x=cast(u16) 1);
mixed :: ($n: int, x: [n]$T, y: T) -> T { #assert type_of(y) == T; return y; }
j :: #bake_arguments mixed(y=cast(u8) 4, x=u16.[1,2], n=2);
probe :: () -> s32 {
    if type_of(a()) != int || a() != 1 || b() != a() return 1;
    if type_of(c()) != int || type_of(d()) != int || c() != d() return 2;
    if type_of(e()) != u16 || e() != 7 || type_of(fit()) != u8 || fit() != 7 return 3;
    if type_of(closed()) != u16 || closed() != 8 return 4;
    if type_of(g()) != u16 || g() != 2 || type_of(h()) != u16 || h() != 4 return 5;
    if type_of(i()) != u16 || i() != 2 return 6;
    if type_of(j()) != u16 || j() != 4 return 7;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "baked-owner-narrowing",
        r#"
first :: (x: $T, y: T) -> T { return x; }
f :: #bake_arguments first(y=cast(u16) 256, x=cast(u8) 1);
main :: () { a := f(); }"#,
        &[],
        Some("cannot convert `u16` to `u8`"),
    );
    qualify(
        "baked-structural-reference",
        r#"
first :: (x: $T, y: [2]T) -> T { return x; }
f :: #bake_arguments first(y=u8.[1,2], x=cast(u16) 1);
main :: () { a := f(); }"#,
        &[],
        Some("inconsistent baked parameter types"),
    );
    qualify(
        "baked-context-without-owner",
        r#"
first :: (x: $T, y: T) -> T { return x; }
f :: #bake_arguments first(y=xx 2);
main :: () { a := f(cast(u8) 1); }"#,
        &[],
        Some("xx requires an expected type"),
    );
}

#[test]
fn baked_arguments_quote_code_formals_at_their_definition() {
    qualify(
        "baked-filter-code",
        r#"
filter :: (n: int, $omit: Code) -> int #expand {
    if #insert,scope() omit return 0;
    return n;
}
all :: #bake_arguments filter(omit=false);
none :: #bake_arguments filter(omit=#code true);
keep :: (x: Code) -> int #expand { return 7; }
skip :: #bake_arguments keep(missing());
probe :: () -> bool { return all(42) == 42 && none(42) == 0 && skip() == 7; }
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn baked_inferred_code_distinguishes_the_producer_from_quoted_operands() {
    qualify(
        "baked-inferred-code",
        r#"
calls: int;
tick :: () -> int { calls += 1; return 3; }
make :: () -> Code { calls += 10; return #code 42; }
first :: (x:$T, y:T) -> int #expand { return 7; }
group :: (x,y:$T) -> int #expand { return 7; }
probe :: () -> bool {
    a :: #bake_arguments first(y=#run tick(), x=#code 42);
    b :: #bake_arguments first(y=missing(), x=#run make());
    c :: #bake_arguments first(x=1, y=#code true);
    d :: #bake_arguments group(y=missing(), x=#code 42);
    return a()+b()+c()+d() == 28 && calls == 10;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn baked_context_waits_for_a_type_not_an_unrelated_value() {
    qualify(
        "baked-context-order",
        r#"
calls:int;
a :: () -> int {calls=calls*10+1;return 5;}
b :: () -> u8 {calls=calls*10+2;return 6;}
first :: (x:$T, y:T) -> int {return x+y;}
explicit :: (x:T, m:int, $T:Type) -> int {return x+m;}
group :: (x,y:$T) -> T {return y;}
inc :: (x:u8) -> u8 { return x+1; }
inc :: (x:u16) -> u16 { return x+2; }
apply :: (x:$T, f:(T)->T) -> T {return f(x);}
callback :: (f:(T)->$R, n:$T) -> R {return f(n);}
pair :: (x:$T, y:T) -> int {return y(2);}
base :: (n:u8) -> u8 {return n;}
take :: ($n:int, x:[n]$T) -> T { return x[0]; }
size :: () -> int { calls=calls*10+3; return 2; }
probe :: () -> bool {
    f :: #bake_arguments first(y=xx (#run b()), x=#run a());
    g :: #bake_arguments explicit(x=#run b(), m=#run a(), T=u16);
    h :: #bake_arguments group(y=.[3,4], x=u16.[1,2]);
    k :: #bake_arguments apply(f=inc, x=cast(u8) 2);
    l :: #bake_arguments callback(f=(x)=>cast(u16) x, n=cast(u8) 3);
    p :: #bake_arguments pair(y=inc, x=base);
    t :: #bake_arguments take(x=u8.[#run b(),2], n=#run size());
    return f()==11 && g()==11 && h()[1]==4 && k()==3 && type_of(l())==u16
        && l()==3 && p()==3 && t()==6 && calls==212123;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn baked_patterns_distinguish_context_from_evidence() {
    qualify(
        "baked-pattern-context",
        r#"
array :: (x: [2]$T, y: T) -> T { return x[0]; }
mixed :: ($n: int, x: [n]$T, y: T) -> T { return x[0]; }
refs :: ($n: int, x: [n]$T, z: [n]T, y: T) -> T { return z[0]; }
a :: #bake_arguments array(y=cast(u8) 4, x=.[xx 1,2]);
b :: #bake_arguments mixed(x=.[xx 1,2], y=cast(u8) 4, n=2);
c :: #bake_arguments mixed(y=cast(u8) 4, x=.[1,2], n=2);
d :: #bake_arguments refs(z=.[xx 3,4], x=u16.[1,2], y=cast(u8) 4, n=2);
e :: #bake_arguments refs(z=.[3,4], n=2, x=u16.[1,2], y=cast(u8) 4);
f :: #bake_arguments mixed(x=.[xx 1,2], y=-4, n=2);
last :: (x: T, y: $T) -> T { return x; }
g :: #bake_arguments last(cast(s16) -128, cast(s8) 1);
probe :: () -> s32 {
    if type_of(a()) != u8 || type_of(b()) != u8 || a() != 1 || b() != 1 return 1;
    if type_of(mixed(y=cast(u8) 4, x=.[1,2], n=2)) != int return 2;
    if type_of(c()) != int || c() != 1 return 3;
    if type_of(d()) != u16 || type_of(e()) != u16 || d() != 3 || e() != 3 return 4;
    if type_of(f()) != int || f() != 1 return 5;
    if type_of(g()) != s8 || g() != -128 return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "baked-pattern-needs-source",
        r#"
array :: (x: [2]$T, y: T) -> T { return x[0]; }
f :: #bake_arguments array(x=.[xx 1,2]);
main :: () { a := f(cast(u8) 1); }"#,
        &[],
        Some("xx requires an expected type"),
    );
    qualify(
        "baked-evidence-order",
        r#"
calls: int;
first :: (x: $T, y: T) -> T { return x; }
a :: () -> int { calls = calls*10+1; return 7; }
b :: () -> u8 { calls = calls*10+2; return 8; }
f :: #bake_arguments first(y=#run b(), x=#run a());
probe :: () -> bool { return type_of(f()) == int && f() == 7 && calls == 21; }
#assert #run probe();
main :: () {}"#,
        &[],
        None,
    );
}

#[test]
fn baking_a_written_type_converts_its_baked_operands() {
    qualify(
        "baked-written-type",
        r#"
f :: ($T: Type, x: T) -> T { #assert type_of(x) == T; return x; }
trailing :: (x: T, $T: Type = u8) -> T { #assert type_of(x) == T; return x; }
positional :: #bake_arguments f(u16, cast(u8) 7);
forward :: #bake_arguments trailing(T=u16, x=cast(u8) 7);
reverse :: #bake_arguments trailing(x=cast(u8) 7, T=u16);
literal :: #bake_arguments trailing(x=257, T=u16);
contextual :: #bake_arguments trailing(x=xx 257, T=u16);
retained :: #bake_arguments trailing(x=cast(u8) 7);
fixed :: ($x:T, $T:Type) -> T { #assert type_of(x) == T; return x; }
structural :: ($x:$T) -> T { #assert type_of(x) == T; return x; }
widen :: #bake_constants fixed(x=cast(u8) 7, T=u16);
implicit :: #bake_constants structural(T=u16, x=xx 257);
probe :: () -> s32 {
    a := positional(); b := forward(); c := reverse();
    d := literal(); e := contextual(); r := retained(T=u8);
    if type_of(a) != u16 || type_of(b) != u16 || type_of(c) != u16 return 1;
    if a != 7 || b != 7 || c != 7 return 2;
    if type_of(d) != u16 || d != 257 || type_of(e) != u16 || e != 257 return 3;
    if type_of(r) != u8 || r != 7 return 4;
    if widen() != 7 || implicit() != 257 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "baked-written-type-range",
        r#"
f :: ($T: Type, x: T) -> T { return x; }
fixed :: #bake_arguments f(x=256, T=u8);
main :: () { x := fixed(); }"#,
        &[],
        Some("`256` is outside the range of `u8`"),
    );
    qualify(
        "baked-omitted-type-conflict",
        r#"
f :: (x: T, $T: Type = u16) -> T { return x; }
fixed :: #bake_arguments f(x=cast(u16) 7);
main :: () { x := fixed(T=u8); }"#,
        &[],
        Some("$T conflicts with a baked argument"),
    );
}

#[test]
fn baking_a_written_type_resolves_structural_and_projected_operands() {
    qualify(
        "baked-written-type-structure-and-projection",
        r#"
Scope :: struct { Item :: u16; }
first :: ($T: Type, x: [2]T) -> T { return x[0]; }
last :: ($n: int, x: [n+1]u8) -> u8 { return x[n]; }
width :: ($n: int, s: Scope) -> [n+size_of(s.Item)]u8 { a:[3]u8; return a; }
item :: ($T: Type, x: T.Item) -> u16 { #assert type_of(x) == u16; return x; }
a :: #bake_arguments first(x=.[19, 20], T=u16);
b :: #bake_arguments item(x=cast(u8) 7, T=Scope);
c :: #bake_arguments last(x=.[19, 20], n=1);
probe :: () -> s32 {
    x := a(); y := b();
    if type_of(x) != u16 || x != 19 || y != 7 return 1;
    s: Scope;
    if c() != 20 || width(1,s).count != 3 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
}

#[test]
fn argument_exports_wait_for_the_inputs_of_a_mixed_projection() {
    let source = r#"
Pair :: struct(L: Type, R: Type) { n: int; }
Inner :: struct { #as b: Pair(u8, Code); }
Outer :: struct { #as a: Pair(s32, int); #as inner: Inner; }
Mid :: struct { #as a: Pair(u8, s32); #as b: Pair(s32, u8); }
ticket :: 5;
expose :: () -> int #expand { `ticket :: 12; return 3; }
read :: (e: $L, x: *Pair(L, $R), y: R, $n: int, v: L) -> int #expand { return n; }
chain :: (e: $L, mid: *Pair(L, $M), x: *Pair(M, $R), y: R, $n: int) -> int #expand { return n; }
restricted :: (e: $L/.[s32,string], x: *Pair(L, $R), y: R, $n: int) -> int #expand { return n; }
defaulted :: ($U: Type, x: *Pair(L, $R), y: R, $n: int, $L: Type=U) -> int #expand { return n; }
"#;
    qualify(
        "mixed-quote",
        &format!(
            "{source}{}",
            r#"
probe :: () -> s32 {
    o: Outer; m: Mid;
    if read(y=expose(), n=ticket, x=*o, e=1, v=cast(u8)1) != 5 return 1;
    if chain(y=expose(), n=ticket, x=*o, mid=*m, e=cast(s32)1) != 5 return 2;
    if defaulted(y=expose(), n=ticket, x=*o, U=u8) != 5 return 3;
    if restricted(y=expose(), n=ticket, x=*o, e=cast(u8)1) != 12 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#
        ),
        &[],
        None,
    );
    qualify(
        "mixed-source-scope",
        &format!(
            "{source}{}",
            r#"
o: Outer;
choose :: cast(s32)1;
emit :: () -> int #expand { `choose :: cast(u8)1; `o: Pair(u8, int); return 1; }
read_after :: (e:$L, x:*Pair(L,$R), w:int, y:R, $n:int) -> int #expand { return n; }
probe :: () -> int { return read_after(y=expose(), x=*o, w=emit(), e=choose, n=ticket); }
#assert #run probe() == 5;
main :: () {}
"#
        ),
        &[],
        None,
    );
    qualify(
        "mixed-cycle",
        &format!(
            "{source}{}",
            r#"
choose :: cast(s32)1;
publish :: () -> int #expand { `choose :: cast(u8)1; `ticket :: 12; return 3; }
main :: () { o: Outer; n:=read(y=publish(), n=ticket, x=*o, e=choose, v=1); }
"#
        ),
        &[],
        Some("circular type dependency"),
    );
}

#[test]
fn mixed_projection_waits_for_typed_references_to_its_input() {
    qualify(
        "mixed-reference-evidence",
        r#"
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
Outer :: struct { #as a: Pair(s32,u8); #as b: Pair(u8,u8); }
get :: (e: $L, x: *Pair(L,$R), values: ..L) -> s32 { return cast(s32)x.x; }
fixed :: (e: $L, x: *Pair(L,$R), value: L) -> s32 { return cast(s32)x.x; }
probe :: () -> s32 {
    o: Outer; o.a.x = 11; o.b.x = 43;
    if get(1, *o, cast(u8) 2) != 43 return 1;
    if fixed(x = *o, value = cast(s32) 2, e = 1) != 11 return 2;
    if get(cast(s32) 1, *o, cast(u8) 2) != 11 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "mixed-reference-ambiguous",
        r#"
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
Outer :: struct { #as a: Pair(u8,s32); #as b: Pair(u8,u8); }
get :: (e: $L, x: *Pair(L,$R), values: ..R) -> s32 { return cast(s32)x.x; }
main :: () -> s32 { o: Outer; return get(cast(u8) 1, *o, cast(u8) 2); }"#,
        &[],
        Some("ambiguous `#as` conversion"),
    );
}

#[test]
fn template_projects_the_unique_embedded_instance_at_a_call() {
    qualify(
        "negative-mixed-pattern",
        r#"
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
Outer :: struct { #as a: Pair(u8,u8); #as b: Pair(u8,s32); }
get :: (e: $L, x: *Pair(L,$R)) -> s32 { return cast(s32)x.x; }
main :: () -> s32 { b: Outer; e: u8; return get(x=*b,e=e); }"#,
        &[],
        Some("ambiguous `#as` conversion"),
    );
    qualify(
        "wrong-mixed-pattern",
        r#"
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
get :: (e: $L, x: *Pair(L,$R)) -> s32 { return cast(s32)x.x; }
main :: () -> s32 {
    e: u8; b: Pair(s32,u8); b.x = 11;
    return get(x=*b,e=e);
}"#,
        &[],
        Some("expects `"),
    );
    qualify(
        "deferred-mixed-pattern",
        r#"
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
Outer :: struct { #as near: Pair(s32,u8); #as far: Pair(u8,u8); }
get :: (e: () -> $L, x: *Pair(L,$R)) -> s32 { return cast(s32)x.x; }
probe :: () -> s32 {
    b: Outer; b.near.x = 11; b.far.x = 43;
    return get(() -> u8 { return 7; }, *b) - 43;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "reverse-mixed-pattern",
        r#"
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
Inner :: struct { #as target: Pair(u8,u8); }
Outer :: struct { #as near: Pair(s32,u8); #as far: Inner; }
get :: (e: $L, x: *Pair(L,$R)) -> s32 { return cast(s32)x.x; }
probe :: () -> s32 {
    e: u8; b: Outer; b.near.x = 11; b.far.target.x = 43;
    return get(x=*b,e=e) - 43;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "previously-bound-projection",
        r#"
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
Outer :: struct { #as b: Pair(u8,u8); #as a: Pair(s32,u8); }
get :: (e: $L, x: *Pair(L,$R)) -> L { return x.x; }
probe :: () -> s32 { e: s32; b: Outer; b.a.x = 43; return get(e,*b) - 43; }
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "explicit-projection",
        r#"
Slot :: struct(Item: Type) { data: Item; }
Wrapper :: struct { marker: int; using #as cell: Slot(s32); }
put :: (x: *Slot($T), v: T) -> *T { x.data = v; return *x.data; }
pick :: (x: *Slot($T)) -> s32 { return 61; }
pick :: (x: *Wrapper) -> s32 { return x.cell.data; }
probe :: () -> s32 {
    w: Wrapper;
    w.marker = 99;
    if put(*w, 7) != *w.cell.data || w.marker != 99 return 53;
    return pick(*w) - 7;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "bare-projection-linked",
        r#"
Link :: struct (Item: Type) { next: *Link(Item); owner: *Item; }
Entry :: struct { marker: int; #as using link: Link(#this); }
connect :: (head: *Link, node: *Link) -> *node.Item {
    head.next = node;
    return node.owner;
}
clear :: (node: *Link) { node.owner = null; }
probe :: () -> s32 {
    entry: Entry;
    entry.marker = 17;
    entry.owner = *entry;
    head: Link(Entry);
    if connect(*head, *entry) != *entry return 1;
    if head.next != *entry.link return 2;
    clear(*entry);
    if entry.owner != null || entry.marker != 17 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "bare-projection-short",
        r#"
Link :: struct (Item: Type) { data: Item; }
Layer :: struct { #as base: Link(s32); }
Outer :: struct { #as deeper: Layer; #as direct: Link(s32); }
read :: (node: Link) -> node.Item { return node.data; }
probe :: () -> s32 {
    x: Outer;
    x.direct.data = 20;
    return read(x) - 20;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "bare-projection-diamond",
        r#"
Link :: struct (Item: Type) { data: Item; }
Layer :: struct { #as base: Link(s32); }
Outer :: struct { #as left: Layer; #as right: Layer; }
clear :: (node: *Link) {}
main :: () { x: Outer; clear(*x); }"#,
        &[],
        Some("ambiguous `#as` conversion"),
    );
    for (name, body, expected) in [
        (
            "plain",
            "clear :: (node: *Link) {} main :: () { x: Plain; clear(*x); }",
            "expects `",
        ),
        (
            "explicit-plain",
            "clear :: (node: *Link($T)) {} main :: () { x: Plain; clear(*x); }",
            "expects `",
        ),
        (
            "explicit-nested",
            "clear :: (node: **Link($T)) {} main :: () { x: *Outer; clear(*x); }",
            "expects `",
        ),
        (
            "callback",
            "clear :: (node: *Link) {} main :: () { f: (*Outer) = clear; }",
            "incompatible callback parameter",
        ),
    ] {
        qualify(
            &format!("bare-projection-{name}"),
            &format!(
                r#"
Link :: struct (Item: Type) {{ data: Item; }}
Plain :: struct {{ using link: Link(s32); }}
Outer :: struct {{ #as link: Link(s32); }}
{body}"#
            ),
            &[],
            Some(expected),
        );
    }
}

#[test]
fn bare_formal_forwards_its_own_value_slot() {
    qualify(
        "bare-forward-result",
        r#"
Row :: struct(E: Type, N: int) { value: E; }
Pick :: struct(L: Type, R: Type) { Result :: R; }
change :: (a: Row, b: Row) -> Row(Pick(a.E, b.E).Result, a.N) { return .{b.value}; }
probe :: () -> s32 {
    x: Row(u8, 3); y: Row(s32, 7); y.value = 37;
    p := change(x, y); q := change(y, x);
    if type_of(p) != Row(s32, 3) || type_of(q) != Row(u8, 7) return 1;
    return p.value;
}
#assert #run probe() == 37;
main :: () -> s32 { return probe() - 37; }
"#,
        &[],
        None,
    );
    qualify(
        "bare-forward-reference",
        r#"
Row :: struct(N: int) { value: s32; }
Cell :: struct(E: Type) { item: E; }
wrap :: (a: Row, b: Row(a.N)) -> Cell(Row(a.N)) { return .{b}; }
addr :: (a: *Row) -> *Row(a.N) { return a; }
main :: () -> s32 {
    x: Row(3); y: Row(3); y.value = 37;
    if addr(*x) != *x return 1;
    p := wrap(b=y, a=x);
    return p.item.value - 37;
}
"#,
        &[],
        None,
    );
    qualify(
        "bare-forward-width",
        r#"
Row :: struct(N: int) {}
Small :: struct(N: u8) {}
change :: (a: Row) -> Small(a.N) { return .{}; }
main :: () { x: Row(3); p := change(x); }
"#,
        &[],
        Some("template parameter N has type `s64`, expected `u8`"),
    );
    qualify(
        "bare-forward-formal",
        r#"
Row :: struct(N: int) {}
change :: (a: Row, b: Row(a.N)) {}
main :: () { x: Row(3); y: Row(4); change(x,y); }
"#,
        &[],
        Some("argument 2 cannot convert from `Row(4)` to `Row(3)`"),
    );
    qualify(
        "bare-forward-runtime",
        r#"
Row :: struct(N: int) { count: int; }
change :: (a: Row) -> Row(a.count) { return .{}; }
main :: () { x: Row(3); p := change(x); }
"#,
        &[],
        Some("`count` is resolved as a member type here"),
    );
}

#[test]
fn result_projects_a_required_type_from_one_bare_formal() {
    qualify(
        "bare-result",
        r#"
Parcel :: struct(Item: Type) { data: Item; }
unpack :: (p: *Parcel) -> Parcel.Item { return p.data; }
probe :: () -> s32 {
    a: Parcel(u8); b: Parcel(s32);
    a.data = 73; b.data = 521;
    x: u8 = unpack(*a); y: s32 = unpack(*b);
    if x != 73 || y != 521 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"#,
        &[],
        None,
    );
    qualify(
        "bare-result-partial-pair",
        r#"
Cell :: struct(Item: Type, Pad: Type) { data: Item; pad: Pad; }
Alias :: #bake_arguments Cell(Item=u8);
unpack :: (a: *Alias, b: *Cell) -> Cell.Item { return b.data; }
probe :: () -> s32 { a: Cell(u8,u8); b: Cell(s32,u8); b.data = 521; return unpack(*a, *b); }
#assert #run probe() == 521;
main :: () -> s32 { if probe() != 521 return 1; return 0; }"#,
        &[],
        None,
    );
    qualify(
        "bare-result-baked",
        r#"
Cell :: struct(Item: Type, Pad: Type) { data: Item; pad: Pad; }
Alias :: #bake_arguments Cell(Item=s32);
unpack :: (a: *Alias) -> Cell.Item { return a.data; }
main :: () { a: Cell(s32,u8); unpack(*a); }"#,
        &[],
        Some("missing template argument Item"),
    );
    qualify(
        "ambiguous-bare-result",
        r#"
Parcel :: struct(Item: Type) { data: Item; }
unpack :: (p: *Parcel, q: *Parcel) -> Parcel.Item { return p.data; }
main :: () { a: Parcel(u8); b: Parcel(s32); unpack(*a, *b); }"#,
        &[],
        Some("ambiguous template receiver"),
    );
}

#[test]
fn template_type_arguments_preserve_signature_projections() {
    let declarations = r#"
Node :: struct (Item: Type) { data: Item; }
Pair :: struct (L: Type, R: Type) { left:L; right:R; }
get :: (x: $X/Node, p: Pair(X.Item, $Y)) -> u8 { return p.left; }
f :: ($op: (A, Pair(u8, s32)) -> u8 = get, a: $A = make()) -> u8 {
    p: Pair(u8, s32); p.left = 7; return op(a,p);
}
"#;
    qualify(
        "projected-type-argument",
        &format!(
            r#"{declarations}
make :: () -> Node(u8) {{ return .{{7}}; }}
probe :: () -> s32 {{
    p: Pair(u8, s32); p.left = 3;
    return get(make(), p) + f() + f(a=make());
}}
#assert #run probe() == 17;
main :: () -> s32 {{ return probe() - 17; }}
"#
        ),
        &[],
        None,
    );
    qualify(
        "projected-type-argument-mismatch",
        &format!(
            r#"{declarations}
make :: () -> Node(s32) {{ return .{{7}}; }}
main :: () {{ v := f(); }}
"#
        ),
        &[],
        Some("incompatible callback parameter or result type"),
    );
    qualify(
        "projected-value-as-type-argument",
        r#"
Count :: struct (N: int) { data: int; }
Box :: struct (T: Type) { data:T; }
get :: (x: $X/Count, p: Box(X.N)) {}
main :: () { x: Count(3); p: Box(int); get(x,p); }"#,
        &[],
        Some("template parameter N is not a type"),
    );
}

#[test]
fn signature_projection_requires_the_declared_template_and_a_type_slot() {
    qualify(
        "wrong-template",
        r#"
Node :: struct (Item: Type) { data: Item; }
Other :: struct (Item: Type) { data: Item; }
get :: (node: *$T/Node) -> *T.Item { return *node.data; }
main :: () { n: Other(s32); p := get(*n); }"#,
        &[],
        Some("expects `*"),
    );
    qualify(
        "value-not-type",
        r#"
Buffer :: struct (N: int) { data: int; }
get :: (b: $T/Buffer) -> T.N { return b.data; }
main :: () { b: Buffer(3); get(b); }"#,
        &[],
        Some("template parameter N is not a type"),
    );
}

#[test]
fn ordinary_specialization_keeps_five_concrete_binders_in_order() {
    qualify(
        "five-concrete-binders",
        r#"
fifth :: (a: $A, b: $B, c: $C, d: $D, e: $E) -> E {
    #assert A == s8 && B == u16 && C == bool && D == string && E == s32;
    return e;
}
main :: () -> s32 {
    a: s8 = 1; b: u16 = 2; e: s32 = 9;
    if fifth(a, b, true, "fourth", e)!=9 return 1;
    return 0;
}
"#,
        &[],
        None,
    );
}

#[test]
fn mutable_procedure_type_alias_keeps_its_own_names_and_defaults() {
    qualify(
        "aliased-procedure",
        r#"
Callback :: #type (seed: s32, value: s32 = 22) -> s32;
Alias :: Callback;
implementation :: (x: s32, y: s32 = 99) -> s32 { return x * 100 + y; }
replacement :: (a: s32, b: s32) -> s32 { return 1000 + a * 100 + b; }
slot: Alias = implementation;
probe :: () -> s32 {
    if slot(5) != 522 || slot(value = 0, seed = 5) != 500 return 1;
    amount :: 17;
    Other :: #type (base: s32, extra: s32 = amount) -> s32;
    other: Other = slot;
    slot = replacement;
    if slot(seed = 6) != 1622 || other(base = 6) != 617 return 2;
    copy := slot;
    copy = other;
    if copy(7) != 722 || other(extra = 1, base = 7) != 701 return 3;
    Local_Alias, Seed, Peer :: Other, 3, Alias;
    nested :: () -> s32 {
        amount :: 34;
        callback: Local_Alias = implementation;
        peer: Peer = implementation;
        if callback(base = Seed) != 317 || peer(seed = Seed) != 322 return 4;
        return 0;
    }
    if nested() != 0 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "aliased-extra-value",
        r#"
Callback :: #type (flag: bool = true) -> bool;
main :: () { U, V :: Callback, Callback, Callback; }
"#,
        &[],
        Some("too many declaration values"),
    );
    qualify(
        "aliased-erased-argument",
        r#"
Callback :: #type (bool) -> bool;
source :: (flag := false) -> bool { return flag; }
main :: () { erased: Callback = source; erased(); }
"#,
        &[],
        Some("missing argument 1"),
    );
}

#[test]
fn callback_fields_use_the_declaration_even_when_the_target_is_known() {
    qualify(
        "callback-fields",
        r#"
provider :: (x: s32 = 99) -> s32 { return x; }
other :: (y: s32 = 55) -> s32 { return y + 100; }
Callback :: #type (n: s32 = 8) -> s32;
Alias :: Callback;
Box :: struct { cb: Alias; }
Outer :: struct { using b: Box; second: (v: s32 = 31) -> s32; }
Global :: struct { global_cb: Alias; }
using global_box := Global.{provider};
frozen :: Box.{provider};
read :: (using $$b: Box) -> bool {
    return cb(n=42) == 42 && cb() == 8 && b.cb() == 8;
}
probe :: () -> s32 {
    if frozen.cb != provider || frozen.cb() != 8 || global_cb() != 8 return 1;
    if !read(frozen) return 2;
    o := Outer.{frozen, provider};
    p := *o;
    if !read(o.b) || o.second() != 31 return 3;
    copy := p.cb;
    p.cb = other;
    if copy() != 8 || p.cb() != 108 || p.cb(n=7) != 107 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "erased-callback-field",
        r#"
provider :: (x: s32 = 99) -> s32 { return x; }
Box :: struct { cb: (s32) -> s32; }
frozen :: Box.{provider};
main :: () -> s32 { return frozen.cb(); }
"#,
        &[],
        Some("missing argument 1"),
    );
}

#[test]
fn typed_callback_formals_keep_the_declared_interface() {
    qualify(
        "typed-callback-formals",
        r#"
Callback :: #type (n: s32 = 8) -> s32;
Other :: #type (n: s32 = 17) -> s32;
Lazy :: #type (arg: s32 = unused()) -> s32;
impl :: (p: s32 = 99) -> s32 { return p; }
ordinary :: (f: Callback = impl) -> s32 { return f(); }
expanded :: (f: Callback = impl) -> s32 #expand { return f(); }
bound :: ($f: Callback) -> s32 { return f(); }
captured :: ($f: Other) -> s32 {
    invoke :: () -> s32 { return f(); }
    return invoke();
}
from_default :: (f: Callback, n := f()) -> s32 { return n; }
explicit :: (f: Lazy) -> s32 { return f(arg = 4); }
apply_global := (f: Other) -> s32 { return f(); }
probe :: () -> s32 {
    slot: Other = impl;
    if ordinary(slot) != 8 || ordinary() != 8 return 1;
    if expanded(slot) != 8 || expanded(impl) != 8 || expanded() != 8 return 2;
    if bound(impl) != 8 || captured(impl) != 17 return 3;
    if from_default(impl) != 8 || explicit(impl) != 4 return 4;
    anonymous := (f: Callback) -> s32 { return f(); };
    if anonymous(impl) != 8 || apply_global(impl) != 17 return 5;
    if slot() != 17 || impl() != 99 return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "erased-callback-formal",
        r#"
Erased :: #type (s32) -> s32;
impl :: (p: s32 = 99) -> s32 { return p; }
expanded :: (f: Erased) -> s32 #expand { return f(); }
main :: () -> s32 { return expanded(impl); }
"#,
        &[],
        Some("missing argument 1"),
    );
}

#[test]
fn context_callback_storage_keeps_its_declared_or_inferred_interface() {
    qualify(
        "context-callback-fields",
        r#"
provider :: (x: s32 = 99) -> s32 { return x; }
other :: (y: s32 = 55) -> s32 { return y + 100; }
Callback :: #type (n: s32 = 8) -> s32;
#add_context assigned: Callback;
#add_context initialized: Callback = provider;
#add_context inferred := provider;
probe :: () -> s32 {
    context.assigned = provider;
    if context.assigned(n=42) != 42 || context.assigned() != 8 return 1;
    if context.initialized != provider || context.initialized() != 8 return 2;
    context.inferred = other;
    if context.inferred() != 199 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "erased-context-callback",
        r#"
provider :: (x: s32 = 99) -> s32 { return x; }
#add_context cb: (s32) -> s32 = provider;
main :: () -> s32 { return context.cb(); }
"#,
        &[],
        Some("missing argument 1"),
    );
}

#[test]
fn inline_callback_interfaces_bind_the_selected_signature_and_scope() {
    qualify(
        "inline-callback-formals",
        r#"
impl :: (p: s32 = 99) -> s32 { return p; }
wide :: (p: s64) -> s64 { return p; }
apply :: (f: (n: s32 = 8) -> s32) -> s32 { return f(); }
expanded :: (f: (n: s32 = 7) -> s32) -> s32 #expand { return f(); }
invoke :: (f: (n: $T) -> T, x: T) -> T { return f(n = x); }
bound :: ($amount: s32, f: (n: s32 = amount) -> s32) -> s32 {
    copy := f;
    return copy();
}
probe :: () -> s32 {
    if apply(impl) != 8 || expanded(impl) != 7 return 1;
    if invoke(impl, cast(s32) 4) != 4 || invoke(wide, cast(s64) 5) != 5 return 2;
    if bound(6, impl) != 6 || bound(7, impl) != 7 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "inline-erased-callback",
        r#"
impl :: (p: s32 = 99) -> s32 { return p; }
apply :: (f: (s32) -> s32) -> s32 #expand { return f(); }
main :: () -> s32 { return apply(impl); }
"#,
        &[],
        Some("missing argument 1"),
    );
}

#[test]
fn template_inputs_do_not_consume_executable_slots() {
    qualify(
        "template-formals",
        r#"
identity :: (x: $T) -> T { return x; }
Provider :: type_of(identity);
apply :: (prefix: int, f: Provider, suffix: int) -> int { return prefix + f(suffix); }
add :: ($bias: int, f: type_of(identity), x: int) -> int { return bias + f(x); }
bound :: #bake_arguments add(bias = 5);
forward :: (f: Provider, x: $A) -> A { return f(x); }
typed :: (f: Provider, $A: Type, x: A) -> A { return f(x); }
selected :: #procedure_of_call(forward(identity, 0));
probe :: () -> s32 {
    if apply(19, identity, 23) != 42 return 1;
    if bound(identity, 37) != 42 || add(5, identity, 37) != 42 return 2;
    sample: (int) -> int = selected;
    inferred: (int) -> int = forward;
    mixed: (int) -> int = typed;
    if sample(7) != 7 || inferred(19) != 19 || mixed(23) != 23 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn arrow_observes_projected_inputs_before_result_inference() {
    qualify(
        "arrow-observes-this",
        r#"
width :: ($bias: int, n: int) => n + bias + size_of(type_of(#this));
arity :: ($bias: int, n: int) => type_info(type_of(#this)).argument_types.count;
observe :: (n: $T) => is_constant(#this);
selected :: #procedure_of_call(width(3, 0));
probe :: () -> s32 {
    if !observe(42) || arity(3, 31) != 1 return 1;
    if selected(31) != 42 || width(3, 31) != 42 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn retained_projected_target_keeps_each_result_interface() {
    qualify(
        "retained-selected-results",
        r#"
Left :: #type (x: int, step: int = -1) -> int;
Right :: #type (x: int, delta: int = 4) -> int;
add :: (x: int, $bias: int, amount: int = 7) -> int { return x + bias + amount; }
selected :: #procedure_of_call(add(0, 3));
pair :: () -> Left, Right { return selected, selected; }
probe :: () -> s32 {
    if selected(3) != 13 return 1;
    left, right := #run pair();
    if left(3) != 5 || right(3) != 10 return 2;
    if left(3, step = 6) != 12 || right(3, delta = 8) != 14 return 3;
    left = #procedure_of_call(add(0, 9));
    if left(3) != 11 || right(3) != 10 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn contextual_callbacks_match_only_runtime_parameters() {
    qualify(
        "callback-runtime-patterns",
        r#"
Unary :: #type (u16) -> u16;
Tagged :: #type (Type, u16) -> u16;
fixed :: ($T: Type, x: T) -> T { return x + 1; }
bound :: #bake_arguments fixed(T = u16);
trailing :: (x: T, $T: Type = u16) -> T { return x; }
retained :: #bake_arguments trailing(x = cast(u8) 7);
with_bias :: (x: T, $T: Type, bias: u8) -> T { return x + bias; }
partial :: #bake_arguments with_bias(x = cast(u8) 7);
choose :: ($$tag: Type, $$T: Type, x: T) -> T #modify { return true; } {
    #if is_constant(tag) return 0;
    if tag == T return x + 2;
    return x + 3;
}
sum :: ($T: Type, items: ..T, bias: s32) -> s32 {
    total := bias;
    for items total += it;
    return total;
}
probe :: () -> bool {
    f: Unary = fixed;
    g: Unary = bound;
    read: () -> u8 = retained;
    plus: (u8) -> u8 = partial;
    h: Tagged = choose;
    add: (items: ..s32, bias: s32) -> s32 = sum;
    return f(20) == 21 && g(20) == 21 && h(u16, 20) == 22 && h(u8, 20) == 23
        && read() == 7 && plus(3) == 10 && add(2, 4, bias = 1) == 7;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    for (name, binder) in [("explicit", "$T"), ("dependent", "$$T")] {
        qualify(
            &format!("callback-extra-{name}"),
            &format!(
                r#"
check :: ({binder}: Type, x: T) -> T {{ return x; }}
main :: () {{ f: (Type, u16) -> u16 = check; }}
"#
            ),
            &[],
            Some("callback cannot expose compile-time parameter `T` as a runtime argument"),
        );
    }
    qualify(
        "callback-missing-capture",
        r#"
shift :: ($bias: s32, x: s32) -> s32 { return bias + x; }
main :: () { f: (s32) -> s32 = shift; }
"#,
        &[],
        Some("expected callback signature does not determine $bias"),
    );
    qualify(
        "callback-unbound-after-bake",
        r#"
shift :: (x: s32, $bias: s32 = 1) -> s32 { return bias + x; }
fixed :: #bake_arguments shift(x = 7);
main :: () { f: () -> s32 = fixed; }
"#,
        &[],
        Some("expected callback signature does not determine $bias"),
    );
}

#[test]
fn baked_and_nested_callback_parameters_keep_their_interfaces() {
    qualify(
        "baked-nested-callback-formals",
        r#"
Callback :: #type (n: s32 = 8) -> s32;
Apply :: #type (f: Callback, value: s32 = f()) -> s32;
impl :: (p: s32 = 99) -> s32 { return p; }
apply :: (f: Callback) -> s32 { return f(); }
use_impl :: #bake_arguments apply(f = impl);
use_value :: (f: Callback, value: s32) -> s32 { return value; }
wrap :: (g: (f: Callback, value: s32 = f()) -> s32) -> s32 { return g(impl); }
outer :: ($f: Callback, g: (n: s32 = f()) -> s32) -> s32 { return g(); }
bound :: ($amount: s32, f: (n: s32 = amount) -> s32) -> s32 { return f(); }
partial :: #bake_arguments bound(f = impl);
select_callback :: ($f: Callback) -> s32 {
    chosen :: #procedure_of_call(f(n = 1));
    return chosen(4);
}
probe :: () -> s32 {
    slot: Apply = use_value;
    if slot(impl) != 8 return 1;
    if use_impl() != 8 return 2;
    if wrap(use_value) != 8 return 3;
    if outer(impl, impl) != 8 return 4;
    if partial(6) != 6 || partial(7) != 7 return 5;
    if select_callback(impl) != 4 return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn typed_baked_expansions_keep_the_selected_body_and_cannot_escape() {
    qualify(
        "typed-baked-selector",
        r#"
#import "Basic";
visit :: (v: *$T, body: Code, flags: For_Flags) #expand {
    #assert T == s32;
    `it := v.* + 1;
    #insert body;
}
cb :: (v: *s32, body: Code, flags: For_Flags) #expand {
    `it := v.* + 9;
    #insert body;
}
other :: (v: *s32, body: Code, flags: For_Flags) #expand {
    `it := v.* + 2;
    #insert body;
}
apply :: (v: s32, $cb: #type (*s32, Code, For_Flags)) -> s32 {
    result: s32;
    for :cb v { result += it; }
    return result;
}
probe :: () -> s32 {
    if apply(40, visit) != 41 return 1;
    if apply(40, other) != 42 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "typed-baked-invoke",
        r#"
Callback :: #type (n: s64) -> s64;
inc :: (x: $T) -> T #expand {
    #assert T == s64;
    return x + 1;
}
offset :: (x: s64, bias: s64) -> s64 #expand { return x + bias; }
baked :: #bake_arguments offset(bias = 1);
same_signature :: (x: s64) -> s64 #expand { return x; }
apply :: ($cb: Callback) -> s64 {
    #assert type_of(cb) == type_of(same_signature);
    v: u8 = 41;
    return cb(n = v);
}
ignore :: ($cb: Callback) {}
probe :: () -> s32 {
    ignore(inc);
    if apply(inc) != 42 return 1;
    if apply(baked) != 42 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "typed-baked-iterator-pointee",
        r#"
#import "Basic";
visit :: (v: *$T, body: Code, flags: For_Flags) #expand { #insert body; }
apply :: ($cb: #type (*s32, Code, For_Flags)) {
    v: u8;
    for :cb v {}
}
main :: () { apply(visit); }
"#,
        &[],
        Some("cannot convert from `*u8` to `*s32`"),
    );
    for (name, receiver) in [
        ("store", "{ p := cb; }"),
        ("return", "-> Callback { return cb; }"),
        ("pass", "{ consume(cb); }"),
    ] {
        qualify(
            &format!("typed-baked-{name}"),
            &format!(
                r#"
Callback :: #type (s32) -> s32;
inc :: (x: $T) -> T #expand {{ return x + 1; }}
consume :: (p: Callback) {{}}
apply :: ($cb: Callback) {receiver}
main :: () {{ apply(inc); }}
"#
            ),
            &[],
            Some("#expand requires a direct call"),
        );
    }
    qualify(
        "typed-baked-modify",
        r#"
inc :: (x: $T) -> T #expand { return x + 1; }
relay :: ($cb: #type (s64) -> s64) #modify { return true; } { cb(1); }
main :: () { relay(inc); }
"#,
        &[],
        Some("#modify requires a stored argument: #expand requires a direct call"),
    );
    qualify(
        "typed-baked-runtime",
        r#"
ex :: (x: s32) #expand {}
relay :: (cb: #type (s32)) {}
main :: () { relay(ex); }
"#,
        &[],
        Some("#expand requires a direct call"),
    );
    qualify(
        "typed-baked-shadow",
        r#"
#import "Basic";
cb :: (v: *s32, body: Code, flags: For_Flags) #expand { #insert body; }
apply :: (v: s32, cb: #type (*s32, Code, For_Flags)) {
    for :cb v {}
}
main :: () { apply(2, null); }
"#,
        &[],
        Some("no applicable for expansion"),
    );
    qualify(
        "typed-baked-wrong-type",
        r#"
ex :: (x: u32) #expand {}
relay :: ($cb: #type (s32)) {}
main :: () { relay(ex); }
"#,
        &[],
        Some("cannot convert from `(u32) #expand` to `(s32)`"),
    );
}

#[test]
fn modify_needs_stored_callbacks_even_when_the_hook_ignores_them() {
    qualify(
        "modify-direct-only",
        r#"
ex :: () #expand {}
relay :: ($F: Type, $f: F) #modify { return true; } { f(); }
main :: () { relay(type_of(ex), ex); }
"#,
        &[],
        Some("#modify requires a stored argument: #expand requires a direct call"),
    );
    qualify(
        "modify-callback-overload",
        r#"
ex :: () -> s32 #expand { return 7; }
alias :: ex;
relay :: ($F: Type, $f: F) -> s32 #modify { return true; } { return 0; }
relay :: ($F: Type, $f: F, bias: s32 = 1) -> s32 { return f() + bias; }
ordinary :: () -> s32 { return 9; }
Callback :: #type () -> s32;
make :: () -> Callback { return ordinary; }
retained :: #run make();
invoke :: ($F: Type, $f: F) -> s32 #modify { return f() == 9; } { return f(); }
probe :: () -> s32 {
    if relay(type_of(alias), alias) != 8 return 1;
    if invoke(Callback, retained) != 9 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn callback_interfaces_survive_partial_default_inference_and_modify() {
    qualify(
        "callback-bake-inference-modify",
        r#"
Callback :: #type (n: s32 = 8) -> s32;
impl :: (p: s32 = 99) -> s32 { return p; }
f :: () -> bool { return false; }
infer :: (f: (x: s32 = 8) -> s32, value: $T = f()) -> T { return value; }
partial :: #bake_arguments infer(f = impl);
named :: ($cb: Callback) -> s32
#modify { if cb() != 8 return false; return true; }
{ return cb(); }
written :: ($cb: (x: s32 = 8) -> s32) -> s32
#modify { if cb() != 8 return false; return true; }
{ return cb(); }
probe :: () -> s32 {
    if infer(impl) != 8 || partial() != 8 return 1;
    if named(impl) != 8 || written(impl) != 8 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn mutable_procedure_arguments_follow_the_interface_not_the_current_target() {
    qualify(
        "mutable-procedure",
        r#"
slot := (n: s32, flag := false) -> s32 { if flag return n + 1; return n; }
replacement :: (n: s32, other := true) -> s32 { if other return n + 11; return n + 10; }
exercise :: () -> s32 {
    if slot(5, flag = true) != 6 || slot(5) != 5 return 1;
    slot = replacement;
    if slot(5) != 15 || slot(flag = true, n = 5) != 16 return 2;
    copy := slot;
    if copy(5) != 15 || copy(5, flag = true) != 16 return 3;
    local := replacement;
    local = (n: s32, enabled: bool) -> s32 { if enabled return n + 2; return n; };
    if local(5) != 7 || local(5, other = false) != 5 return 4;
    typed: (value: s32, toggle: bool = true) -> s32 = slot;
    if typed(5) != 16 || typed(5, toggle = false) != 15 return 5;
    lazy := (n: s32 = unused()) -> s32 { return n; };
    if lazy(n = 0) != 0 return 6;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#,
        &[],
        None,
    );
}

#[test]
fn only_the_invoked_overload_publishes_operand_bindings() {
    qualify(
        "overloaded-operand-bindings",
        r#"
ticket :: 5;
expose :: () -> int #expand { `ticket := 12; return 3; }
plain :: (x: int, y: string) -> int { return -1; }
plain :: (x: int, y: int) -> int { return x * 10 + y; }
inferred :: (x: string, y: string) -> int { return -1; }
inferred :: (x: $T, y: int) -> int { return x * 10 + y; }
probe :: () -> s32 {
    selected := #procedure_of_call(plain(expose(), ticket));
    if ticket != 5 || selected(3, ticket) != 35 return 1;
    {
        prior := plain(ticket, expose());
        if prior + ticket != 65 return 2;
    }
    if ticket != 5 return 3;
    n := inferred(expose(), ticket);
    if n + ticket != 54 return 4;
    return 0;
}
#assert (#run probe()) == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn mutable_procedure_and_direct_call_apply_context_between_actuals_and_defaults() {
    qualify(
        "ordinary-call-order",
        r#"
#add_context number: s32;
trace: s32;
mark :: (n: s32) -> s32 { trace = 10*trace + n; return n; }
calc :: (a: s32, b: s32 = mark(context.number + 1), c: s32 = mark(6)) -> s32 {
    return a*100 + b*10 + c;
}
replacement :: (x: s32, y: s32, z: s32) -> s32 { return 1000 + x*100 + y*10 + z; }
chain :: (x: s32, y: s32, a: s32 = mark(x + context.number), b: s32 = mark(a + y)) -> s32 { return 10*a + b; }
other :: (x: s32, y: s32, c: s32, d: s32) -> s32 { return 100 + 10*c + d; }
pushed :: (n: s32) -> s32 #expand {
    `push_context,defer_pop;
    context.number = n;
    return context.number;
}
with_push :: (x: s32, y: s32 = pushed(x)) -> s32 { return 10*y + context.number; }
escape :: (n: int) -> int #expand { if n == 7 `return 41; return n; }
with_escape :: (n: int, x: int = escape(n)) -> int { return x + 1; }
exercise :: () -> s32 {
    context.number = 1;
    trace = 0;
    if calc(c = mark(2), a = mark(3),, number = mark(4)) != 352 return 1;
    if trace != 2345 || context.number != 1 return 2;
    slot := calc;
    slot = replacement;
    trace = 0;
    if slot(c = mark(2), a = mark(3),, number = mark(4)) != 1352 return 3;
    if trace != 2345 || context.number != 1 return 4;
    trace = 0;
    if slot(mark(3),, number = mark(4)) != 1356 return 5;
    if trace != 3456 || context.number != 1 return 6;
    if slot(0, b = 0, c = 0) != 1000 || trace != 3456 return 7;
    trace = 0;
    if chain(y = mark(1), x = mark(2),, number = mark(3)) != 56 return 8;
    if trace != 12356 || context.number != 1 return 9;
    saved := chain;
    saved = other;
    trace = 0;
    if saved(y = mark(1), x = mark(2), a = 5,, number = mark(3)) != 156 return 10;
    if trace != 1236 || context.number != 1 return 11;
    if with_push(2,, number = 3) != 23 || context.number != 1 return 12;
    if with_escape(7) != 42 || with_escape(5) != 6 return 13;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#,
        &[],
        None,
    );
}

#[test]
fn runtime_pack_elements_supply_reference_evidence() {
    qualify(
        "pack-evidence-pack",
        r#"
pick :: (seed: $T, values: ..T) -> Type { return T; }
probe :: () -> s32 {
    values := s32.[4, 5];
    if pick(3, values = cast(s32) 4) != s32 return 1;
    if pick(3, values = ..values) != s32 return 2;
    if pick(3, 4, cast(s32) 5) != s32 return 3;
    if pick(3, 4) != int return 4;
    if pick(values = cast(s16) 4, seed = cast(s32) 3) != s32 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "pack-evidence-wrong",
        r#"
pick :: (seed: $T, values: ..T) {}
main :: () { values := s16.[4, 5]; pick(cast(s32) 3, ..values); }
"#,
        &[],
        Some("incompatible variadic argument"),
    );
}

#[test]
fn plain_references_consume_an_omitted_owners_type_before_literal_defaulting() {
    qualify(
        "default-consumers",
        r#"
Wide :: u16;
N :: struct { T :: u16; Wide :: u16; }
qualified :: (a: $T = cast(N.T) 1, x: T) -> Type { return T; }
qualified_wide :: (a: $T = cast(N.Wide) 1, x: T) -> Type { return T; }
packed :: (a: $T = cast(u16) 1, xs: ..T) -> Type { return T; }
fixed :: (a: $T = cast(u16) 1, $x: T) -> Type { return T; }
from_prefix :: (n: int, a: $T = cast(Wide) n, x: T) -> Type { return T; }
produce :: () -> Wide { return 2; }
from_call :: (a: $T = produce(), $$x: T) -> Type { return T; }
typed :: (a: $T = cast(int) 1, x: T) -> Type { return T; }
weak :: (a: $T = 1, x: T) -> Type { return T; }
weak_order :: (a: $T = 1, x: T, y: T) -> Type { return T; }
weak_pack :: (a: $T = 1, $xs: ..T) -> Type { return T; }
quoted :: (a: $T = #code 1, $x: T) -> int #expand { return 9; }
shadow :: ($u16: Type, a: $T = cast(u16) 1, x: T) -> Type { return T; }
probe :: () -> s32 {
    u16 :: u32;
    if packed(xs = cast(u8) 4) != Wide return 1;
    if fixed(x = cast(u8) 4) != Wide return 2;
    if from_prefix(3, x = cast(u8) 4) != Wide return 3;
    if from_call(x = cast(u8) 4) != Wide return 4;
    if typed(x = cast(u8) 4) != int return 5;
    if weak(x = cast(u8) 4) != u8 return 6;
    if weak_pack(xs = cast(u8) 4) != u8 return 7;
    if fixed(a = cast(u8) 2, x = cast(u8) 4) != u8 return 8;
    if quoted(x = missing()) != 9 return 9;
    if shadow(u32, x = cast(u8) 4) != u32 return 10;
    if qualified(x = cast(u8) 2) != Wide return 11;
    if qualified_wide(x = cast(u8) 2) != Wide return 12;
    if weak_order(y = cast(u8) 2, x = cast(Wide) 3) != Wide return 13;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "default-consumers-rejection",
        r#"
ticks: int;
unwanted :: () -> u16 { ticks += 1; return 2; }
pick :: ($a: $T = #run unwanted(), x: T, ok: u8) -> int { return 1; }
pick :: (x: $U, ok: bool) -> int { return 2; }
truth :: () -> bool { return true; }
probe :: () -> bool { return pick(x = cast(u8) 4, ok = truth()) == 2 && ticks == 0; }
#assert #run probe();
main :: () -> s32 { if probe() return 0; return 1; }
"#,
        &[],
        None,
    );
}

#[test]
fn omitted_quotes_close_over_incoming_types_but_not_later_static_values() {
    qualify(
        "default-quote-inputs",
        r#"
A :: s32;
n :: cast(s32) 2;
pick :: ($c: Code = #code (cast(A) 1), $A: Type = u16, $B: Type = c.type) -> B { v: B; return v; }
chain :: ($c: Code = #code (cast(A) 1), $B: Type = c.type, $A: Type = u16) -> B { v: B; return v; }
body :: ($c: Code = #code (cast(A) 1), $A: Type = u16) -> Type { return c.type; }
copy :: ($c: Code = #code (cast(A) 1), $d: Code = c, $A: Type = u16) -> Type
    #modify { A = u8; return true; } { return d.type; }
hook :: ($c: Code = #code (cast(A) 1), $A: Type = u16) -> Type #modify { A = u8; return true; } { return c.type; }
prefix :: ($c: Code = #code n, $n: u8 = 3, $A: Type = u16, $B: Type = c.type) -> B { v: B; return v; }
inert :: ($c: Code = #code (cast(missing) 1), $A: Type = u16) -> A { v: A; return v; }
#assert #run body() == u16;
#assert #run body(A=u8) == u8;
#assert #run copy() == u16;
#assert #run copy(#code (cast(A) 1)) == s32;
series :: ($a: Code = #code (cast(A) 0), $b: Code = #code a.type,
           $c: Code = #code b.type, $d: Code = #code (cast(A) 1),
           $e: Code = d, $A: Type = u16) -> bool {
    return a.type == A && b.type == Type && c.type == Type && e.type == A;
}
#assert #run series();
#assert #run series(A=u8);
calls: int;
choose :: ()->bool { calls += 1; return true; }
branch :: ($d: Code = ifx (#run choose()) then #code (cast(A) 1) else #code 1, $A: Type = u16)->Type
    #modify { A = u8; return true; } { return d.type; }
probe :: ()->bool { return branch() == u16 && calls == 1; }
#assert #run probe();
#assert #run hook() == u16;
main :: () {
    #assert type_of(pick()) == u16;
    #assert type_of(pick(A=u8)) == u8;
    #assert type_of(pick(#code (cast(A) 1))) == s32;
    #assert type_of(chain()) == u16;
    #assert type_of(prefix()) == s32;
    #assert type_of(inert()) == u16;
}
"#,
        &[],
        None,
    );
    qualify(
        "default-quote-cycle",
        r#"
A :: s32;
pick :: ($c: Code = #code (cast(A) 1), $A: Type = c.type) -> A { v: A; return v; }
main :: () { result := pick(); }
"#,
        &[],
        Some("cannot infer `$A`: this default needs its type"),
    );
}

#[test]
fn omitted_callback_layout_values_wait_for_the_selected_type() {
    qualify(
        "passive-layout",
        r#"
calls: int;
width :: (n:u8)->int { calls += 1; return n; }
shape :: (op:(int)->$T=(x)=>x+(#run width(size_of(T)+1)))->T { return op(3); }
probe :: ()->bool { return shape() == 12 && calls == 1; }
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "passive-layout-overflow",
        r#"
width :: (n:u8)->int { return n; }
bytes :: (x:int)->[256]u8 { a:[256]u8; return a; }
shape :: (op:(int)->$T=(x)=>bytes(x+(#run width(size_of(T)))))->T { return op(3); }
main :: () { result := shape(); }
"#,
        &[],
        Some("outside the range of `u8`"),
    );
}

#[test]
fn omitted_callback_keeps_consumed_operands_when_another_argument_closes_its_result() {
    qualify(
        "closed-callback-prefix",
        r#"
calls, seen: int;
ticket :: (n:int)->int { calls += 1; return n; }
width :: (value:int, n:int)->int { seen = n; return value; }
pack :: ($length:int, $stride:int, data:int)->[length]u8 {
    r:[length]u8; r[0] = cast(u8)(data + stride); return r;
}
sample :: ($n:int=2,
           f:(int)->$R=(x)=>pack(#run ticket(n), #run width(size_of(R),n), x+n),
           $seed:(int)->R)->R
    #modify { n += 10; return true; } { return f(3); }
probe :: ()->bool {
    r := sample(seed=(i)=>pack(2,2,i));
    return r.count == 2 && r[0] == 17 && seen == 12 && calls == 1;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn omitted_callback_retries_do_not_repeat_earlier_static_operands() {
    qualify(
        "retry-two-types",
        r#"
calls: int;
observe :: (n:int)->int { calls += 1; return n; }
pack :: ($length:int, $rows:int, $cols:int, data:int)->[length]u8 {
    r:[length]u8; r[0] = cast(u8)(data + 10 * rows + cols); return r;
}
sample :: ($n:int=2,
           f:(int)->$R=(x)=>pack(#run observe(n), #run observe(size_of(A)), #run observe(size_of(B)), x+n),
           a:$A=cast(u16) 0, b:$B=cast(u32) 0)->R
    #modify { n += 10; return true; } { return f(3); }
probe :: ()->bool {
    r := sample(); s := sample(4); t := sample();
    return r.count == 2 && s.count == 4 && t.count == 2 && r[0] == 39 && s[0] == 41 && calls == 6;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn default_type_inputs_shadow_globals_in_arrows_and_direct_code_queries() {
    qualify(
        "default-type-shadow",
        r#"
A :: s32;
T :: s32;
pick :: ($B:Type=(#code (cast(A) 1)).type, $A:Type=u16) -> B { v:B; return v; }
shape :: ($x: (int) -> $T = (y) => ifx size_of(T) == 4 then y else y + 1) -> int {
    return x(3);
}
#assert #run shape() == 4;
main :: () {
    #assert type_of(pick()) == u16;
    #assert type_of(pick(A=u8)) == u8;
    #assert type_of(pick()) == u16;
}
"#,
        &[],
        None,
    );
}

#[test]
fn omitted_owner_uses_transitive_type_defaults_before_written_references() {
    qualify(
        "owner-type-default-chain",
        r#"
choose :: (a: $T = cast(A) 1, x: T, $A: Type = B, $B: Type = u16) -> Type { return T; }
cycle :: (a: $T = cast(A) 1, x: T, b: $A = cast(T) 2) -> Type { return A; }
#assert #run choose(x=cast(u8) 2) == u16;
#assert #run choose(x=cast(u8) 2, B=u32) == u32;
#assert #run cycle(x=cast(u16) 3) == u16;
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn variadic_patterns_deduce_from_items_and_spreads_before_conversion() {
    qualify(
        "variadic-patterns",
        r#"
inc :: (i: int) -> int { return i+1; }
apply :: (fs: ..(int) -> $T) -> T { return fs[0](3)+fs[1](5); }
first :: ($fs: ..(int) -> $T) -> T { return fs[0](3); }
rows :: (xs: ..[$N]$T) -> int { return N*10 + size_of(T) + xs.count; }
Pair :: struct(L: Type, R: Type) { value: R; }
read :: (xs: ..*Pair(L, $R), key: $L) -> R { return xs[0].value; }
last :: ($xs: ..$T) -> T { return xs[xs.count-1]; }
empty :: (x: $T, $xs: ..T) -> int { return xs.count; }
settle :: (x: $T, xs: ..*T) -> Type { return T; }
settle_static :: (x: $T, $xs: ..T) -> Type { return T; }
from_default :: (x: $T = cast(u16) 1, $xs: ..T) -> Type { return T; }
syntax :: (x: $T = #code 1, $xs: ..T) -> int #expand { return xs.count; }
quoted :: ($T: Type = Code, $xs: ..T) -> int #expand { return xs.count; }
probe :: () -> s32 {
    if apply(inc, inc) != 10 || first(inc) != 4 return 1;
    grid: [2][3]u16;
    if rows(..grid) != 34 || rows(grid[0]) != 33 return 2;
    pair: Pair(int, u8); pair.value = 42;
    if read(*pair, key = cast(int) 1) != 42 return 3;
    values :: u16.[4, 5];
    if last(1, ..values) != 5 || empty(true) != 0 return 4;
    x: u16;
    if settle(1, *x) != u16 || quoted(xs = missing()) != 1 return 5;
    if settle_static(1, cast(u16) 4) != u16 || settle_static(1, ..values) != u16 return 6;
    if from_default(xs = cast(u8) 4) != u16 || syntax(xs = missing()) != 1 return 7;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    for (name, source, diagnostic) in [
        (
            "variadic-pattern-conflict",
            "f :: (xs: ..[$N]int) {} main :: () { a: [2]int; b: [3]int; f(a, b); }",
            "incompatible variadic argument",
        ),
        (
            "variadic-pattern-restriction",
            "f :: (xs: ..*$T/.[int, string]) {} main :: () { b: bool; f(*b); }",
            "`$T` is `bool`, outside the allowed type set: `s64`, `string`",
        ),
        (
            "variadic-pattern-empty",
            "f :: (xs: ..*$T) {} main :: () { f(); }",
            "missing binding for $T",
        ),
        (
            "variadic-pattern-runtime-spread",
            "f :: ($xs: ..$T) {} main :: () { a: [2]int; f(..a); }",
            "compile-time pack requires constant arguments",
        ),
    ] {
        qualify(name, source, &[], Some(diagnostic));
    }
}

#[test]
fn structural_operands_keep_their_written_scope_while_waiting_for_evidence() {
    qualify(
        "structural-scope",
        r#"
ticket :: u16.[3, 4];
select :: () -> u16 #expand { `ticket :: u16.[7, 8, 9]; return 5; }
provide :: () -> [2]u16 #expand { `key :: cast(u16) 5; return .[3, 4]; }
kind :: () -> Type #expand { `key :: cast(u16) 5; return u16; }
fixed :: (x: [$N]T, selected: $T) -> int { return N * 100 + x[0] * 10 + selected; }
pack :: (xs: ..[$N]T, selected: $T) -> int
    #modify { return T == u16 && N == 2; } { return N * 100 + xs[0][0] * 10 + selected; }
constant :: ($xs: ..[$N]T, selected: $T) -> int { return N * 100 + xs[0][0] * 10 + selected; }
closed :: (xs: ..Type, selected: $T) -> int { if xs[0] != u16 return 0; return 20 + selected; }
staged :: ($xs: ..Type, selected: $T) -> int { return size_of(xs[0]) * 10 + selected; }
wait :: ($x: [$N]T, selected: int, $T: Type = u16) -> int { return N * 100 + x[0] * 10 + selected; }
probe :: () -> s32 {
    { if fixed(provide(), key) != 235 return 1; }
    { if pack(provide(), selected = key) != 235 return 2; }
    { n := constant(ticket, selected = select()); if n != 235 || ticket.count != 3 return 3; }
    { if fixed(selected = select(), x = ticket) != 375 return 4; }
    { if closed(kind(), selected = key) != 25 return 5; }
    { if wait(ticket, select()) != 235 return 6; }
    { key :: 7; if staged((#run kind()), selected = key) != 27 return 7; }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn inferred_callback_results_use_the_written_argument_prefix() {
    qualify(
        "callback-prefix",
        r#"
ticket :: cast(u8) 2;
expose :: () -> int #expand { `ticket :: cast(u16) 12; return 3; }
live :: (x: $X, cb: (int) -> $T) -> T #modify { return true; } { return cb(x); }
quoted :: (x: $X, cb: (int) -> $T) -> T #modify { X = Code; return true; } #expand { return cb(4); }
plain :: (x: $X, cb: (int) -> $T) -> T { return cb(x); }
narrow :: (x: int) -> u16 #expand { return cast(u16) x; }
decide :: (x: $X, cb: (int) -> $T) -> T
#modify { X = int; if T == u16 X = Code; return true; }
#expand { return cb(5); }
probe :: () -> bool {
    { a := live(expose(), (n) => cast(type_of(ticket)) n); #assert type_of(a) == u16; if a != 3 return false; }
    { b := quoted(expose(), (n) => cast(type_of(ticket)) n); #assert type_of(b) == u8; if b != 4 return false; }
    { c := plain(cb = (n) => cast(type_of(ticket)) n, x = expose()); #assert type_of(c) == u8; if c != 3 return false; }
    { d := live(expose(), (n: int) -> type_of(ticket) { return xx n; }); #assert type_of(d) == u16; if d != 3 return false; }
    e := decide(expose(), (ticket) => narrow(ticket));
    #assert type_of(ticket) == u8;
    if e != 5 return false;
    return true;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "callback-prefix-cycle",
        r#"
ticket :: cast(u8) 2;
expose :: () -> int #expand { `ticket :: cast(u16) 12; return 3; }
decide :: (x: $X, cb: (int) -> $T) -> T
#modify { X = int; if T == u16 X = Code; return true; }
#expand { return cb(5); }
main :: () { n := decide(expose(), (x) => cast(type_of(ticket)) x); }
"#,
        &[],
        Some("circular #modify dependency: argument 2 may read `ticket` from argument 1"),
    );
}

#[test]
fn argument_exports_distinguish_detached_occurrences_across_overloads() {
    qualify(
        "trial-captures",
        r#"
ticket :: cast(u8) 2;
expose :: () -> int #expand { `ticket :: cast(u16) 12; return 3; }
live :: (x: Code, value: $T, pad := false) -> T #expand { return value; }
live :: (x: int, value: $T) -> T { return value; }
quoted :: (x: int, q: Code, pad := false) -> int #expand { return #insert q; }
quoted :: (x: Code, q: Code) -> int #expand { return #insert q; }
apply :: (x: int, f: (int)->$T, pad := false) -> T { return f(x); }
apply :: (x: Code, f: (int)->$T) -> T #expand { return f(7); }
bytes :: (x: int, $n: int) -> [n]u8 { a: [n]u8; a[0] = cast(u8) x; return a; }
read :: (x: $T) -> T { return x; }
calls: int;
tick :: () -> int { calls += 1; return 4; }
use :: (x: Code, $n: int, pad := false) -> int #expand { return n; }
use :: (x: int, $n: int) -> int { return n; }
probe :: () -> bool {
    { a := live(expose(), #run read(ticket)); #assert type_of(a) == u16; if a != 12 return false; }
    { b := live(expose(), (struct { item: type_of(ticket); }).{7}); #assert type_of(b.item) == u16; }
    { if quoted(expose(), #code (ticket)) != 2 return false; }
    { c := apply(expose(), (y) => cast(type_of(ticket)) y); #assert type_of(c) == u8; if c != 7 return false; }
    { a := apply(expose(), (y) => bytes(y + cast(int) ticket, #run tick()));
      if a.count != 4 || a[0] != 9 return false; }
    { b := apply(expose(), (y) => bytes(y, #run read(ticket)));
      if b.count != 2 || b[0] != 7 return false; }
    return use(expose(), #run tick()) == 4 && calls == 2;
}
#assert #run probe();
replays: int;
check :: (x: int, $n: int) -> bool { return x == 3 && n == 12 && replays == 1; }
once :: (n: int) -> int { replays += 1; return n; }
test_assert :: () { #assert check(expose(), #run once(ticket)); }
main :: () { test_assert(); }
"#,
        &[],
        None,
    );
}

#[test]
fn omitted_callback_retains_only_the_sites_consumed_during_inference() {
    qualify(
        "consumed-callback-inputs",
        r#"
calls: int;
tick :: (n:int)->int { calls += 1; return n; }
pack :: (data:int, $length:int)->[length]u8 {
    result: [length]u8; result[0] = cast(u8) data; return result;
}
get :: ($n:int=2, f:(int)->$T=(x)=>pack(x + (#run tick(n)), #run tick(n)))->T
#modify { n += 10; return true; } { return f(3); }
tag :: (x:int, $token:int)->int { return x+token; }
normalized :: ($n:int=2, f:(int)->$T=(x)=>tag(x, #run tick(n)))->T
#modify { n = 12; return true; } { return f(3); }
probe :: ()->bool {
    a := get(); b := get(4); c := get();
    return a.count == 2 && b.count == 4 && c.count == 2
        && a[0] == 15 && b[0] == 17 && c[0] == 15
        && normalized() == 5 && normalized(4) == 7 && normalized() == 5
        && calls == 6;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn omitted_callback_inputs_follow_the_selected_nested_producer() {
    qualify(
        "nested-callback-inputs",
        r##"
calls: int;
tick :: (n:int)->int { calls += 1; return n; }
pack :: (data:int, $length:int)->[length]u8 {
    result: [length]u8; result[0] = cast(u8)data; return result;
}
publish :: ($n:int, data:int)->int #expand { `extent :: #run tick(n); return data; }
wrap :: (x:$T)->T { return x; }
expanded :: ($n:int=2, f:(int)->$T=(x)=>pack(publish(n, x+n), extent))->T
#modify { n += 10; return true; } { return f(3); }
nested :: ($n:int=2, f:(int)->$T=(x)=>wrap(wrap(wrap(#run pack(n+3, #run tick(n))))))->T
#modify { n += 10; return true; } { return f(3); }
inserted :: ($n:int=2, f:(int)->$T=(x)=>(#insert "pack(x+n, #run tick(n))"))->T
#modify { n += 10; return true; } { return f(3); }
tag :: (x:int, $$width:int)->int #modify { return true; } { return x+width; }
deferred :: ($n:=2, f:(int)->$T=(x)=>tag(x+n, (#insert "#run tick(n)")))->T
#modify { n += 10; return true; } { return f(3); }
probe :: ()->bool {
    a := expanded(); b := nested(); c := inserted();
    return a.count == 2 && b.count == 2 && c.count == 2
        && a[0] == 15 && b[0] == 15 && c[0] == 15 && deferred() == 17 && calls == 4;
}
#assert #run probe();
main :: () {}
"##,
        &[],
        None,
    );
}

#[test]
fn omitted_callback_resumes_consumed_values_not_losing_trials_or_lookups() {
    qualify(
        "selected-default-inputs",
        r#"
ticket :: 2;
expose :: ()->int #expand { `ticket :: 12; return 3; }
tick :: (n:int)->int {return n;}
pack :: (x:int, $n:int)->[n]u8 {r:[n]u8; r[0]=cast(u8)x;return r;}
choose :: ($K:Type, a:K, f:(int)->$R)->R #expand {return f(3);}
get :: ($K:Type=Code, f:(int)->$T=(x)=>choose(K, expose(), (y)=>pack(y+ticket, #run tick(ticket))))->T
#modify {K=int;return true;} {return f(0);}
pick :: (x:$X, $n:int, pad:=false)->int {return 100+x+n;}
pick :: (x:$X, n:int)->int {return x+n;}
other :: ($n:=2, f:(int)->$T=(x)=>pick(x, #run tick(n)))->T
#modify {n+=10;return true;} {return f(3);}
probe :: ()->bool {
    // The chosen extent is fixed; the ordinary ticket sees expose's declaration.
    a := get();
    // Only the losing pick overload needed its second argument as a constant.
    return a.count == 2 && a[0] == 15 && other() == 15;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn inferred_callback_rematch_keeps_the_literal_and_its_body() {
    qualify(
        "inferred-arrow-occurrence",
        r#"
calls: int;
tick :: () -> int { calls += 1; return 4; }
bytes :: (x: int, $n: int) -> [n]u8 { a: [n]u8; a[0] = cast(u8) x; return a; }
get :: (f: (int) -> $T) -> T { return f(3); }
pack :: ($fs: ..(int) -> $T) -> T { return fs[0](3); }
auto :: ($$f: (int) -> $T) -> T { return f(3); }
retarget :: (f: (int) -> $T) -> T #modify { T = u8; return true; } { return f(10); }
probe :: () -> bool {
    v := get((x) => (struct { value: int; }).{value=x});
    a := get((x) => bytes(x, #run tick()));
    b := pack((x) => x + (#run tick()));
    c := auto((x) => x + (#run tick()));
    return v.value == 3 && a.count == 4 && a[0] == 3 && b == 7 && c == 7 && calls == 3
        && retarget((x) => 42) == 42;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn delayed_publication_uses_the_flag_before_a_later_shadow() {
    qualify(
        "structural-flag",
        r#"
hide :: true;
ticket :: 5;
provide :: () -> int #expand { `ticket :: 8; return 3; }
flip :: () -> int #expand { `hide :: false; return 2; }
relay :: () -> int #expand { `proof :: `ticket; return 1; }
read :: (x: $X, $flag: bool, y: $Y, r: $R, $later: bool, $b: int) -> int
#modify {
    if flag X = Code;
    return !later && b == 5, "relay must see the outer ticket";
} #expand { return b; }
probe :: () -> int { return read(provide(), hide, flip(), relay(), hide, proof); }
#assert #run probe() == 5;
main :: () -> s32 { if probe() != 5 return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn deferred_runtime_shapes_do_not_evaluate_rejected_values() {
    qualify(
        "deferred-runtime-shape",
        r#"
calls: int;
tick :: () -> u16 { calls += 1; return 3; }
rejected :: () -> u16 { calls += 100; return 3; }
array_of :: (item: u16) -> [2]u16 { return .[item, 4]; }
choose :: (x: [$N]T, $T: Type = u16) -> int
    #modify { return N != 2; } { return x[0] + x[1] + 1; }
choose :: (x: Code) -> int #expand { return 7; }
keep :: (xs: ..[$N]T, $T: Type = u16) -> int
    #modify { return N == 2 && T == u16; } { return xs[0][0] + xs[0][1] + 1; }
probe :: () -> bool {
    return choose(array_of(#run rejected())) == 7 && keep(array_of(#run tick())) == 8 && calls == 1;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn baked_aggregate_uses_the_named_formal_after_a_pack() {
    qualify(
        "pack-evidence-bare",
        r#"
Box :: struct { payload: s32; }
pick :: (seed: $T, values: ..T, selected: T = seed) -> T {
    if values.count != 0 return values[0];
    return selected;
}
selected :: #bake_arguments pick(selected = .{19}, Box.{11});
probe :: () -> s32 {
    if pick(selected = .{19}, Box.{11}).payload != 19 return 1;
    if selected().payload != 19 return 2;
    if selected(values = .{23}).payload != 23 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "pack-evidence-missing",
        r#"
pick :: (seed: $T, values: ..T, selected: T = seed) -> T { return selected; }
selected :: #bake_arguments pick(selected = .{19});
main :: () {}
"#,
        &[],
        Some("aggregate literal needs an aggregate expected type"),
    );
}

#[test]
fn baking_fixed_arguments_preserves_variadic_calls() {
    qualify(
        "variadic-bake-stock",
        r#"
String :: #import "String";
dots :: #bake_arguments String.join(separator = ".");
main :: () -> s32 {
    text, ok := dots("red", "blue");
    if !ok || text != "red.blue" return 1;
    surrounded, valid := dots(after_last = true, "one", before_first = true);
    if !valid || surrounded != ".one." return 2;
    return 0;
}
"#,
        &[],
        None,
    );
    qualify(
        "variadic-bake-typed-full",
        r#"
sum :: (seed: $T, values: ..T, offset: T = seed) -> T {
    result := seed + offset;
    for values result += it;
    return result;
}
plus :: #bake_arguments sum(cast(s32) 3);
fixed :: #bake_arguments sum(offset = cast(s32) 0, cast(s32) 3);
probe :: () -> s32 {
    if plus(4, 5) != 15 return 1;
    if plus(4, offset = 2, 5) != 14 return 2;
    callback: (..s32) -> s32 = fixed;
    if callback(4, 5) != 12 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "variadic-bake-negative",
        r#"
f :: (values: ..int, n := 0) -> int { return n; }
g :: #bake_arguments f(3);
main :: () { g(); }
"#,
        &[],
        Some("cannot bake a variadic pack"),
    );
}

#[test]
fn baking_pack_element_binders_leaves_the_pack_for_the_call() {
    qualify(
        "variadic-bake-element-binders",
        r#"
types :: ($xs: ..$T) -> bool { return T == Type && xs.count == 2 && xs[0] == u16 && xs[1] == bool; }
rows :: ($xs: ..[$N]$T) -> int {
    #if xs.count == 0 {
        return N*100;
    } else {
        return N*100 + xs.count*10 + cast(int) xs[0][0];
    }
}
runtime_rows :: (xs: ..[$N]$T) -> int { return N*100 + xs.count*10 + cast(int) xs[0][0]; }
kind :: #bake_constants types(Type);
partial :: #bake_constants rows(T=u16);
full :: #bake_constants rows(T=u16, 3);
live :: #bake_constants runtime_rows(N=cast(u8) 3, T=u16);
row :: u16.[1, 2, 3];
other :: u16.[7, 2, 3];
first :: #procedure_of_call(full(row));
second :: #procedure_of_call(full(other));
probe :: () -> s32 {
    if !kind(u16, bool) return 1;
    if partial(u16.[4, 5]) != 214 || partial(row) != 311 return 2;
    if full() != 300 || full(row) != 311 return 3;
    a: () -> int = first;
    b: () -> int = second;
    if a() != 311 || b() != 317 return 4;
    r: (..[3]u16) -> int = live;
    value := row;
    value[0] += 1;
    if r(value) != 312 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    let rows = "rows :: ($xs: ..[$N]$T) -> int { return N + xs.count; }";
    for (name, body, diagnostic) in [
        (
            "whole-named",
            "g :: #bake_constants rows(xs=u16.[1,2,3], T=u16, N=3); main :: () { g(); }",
            "cannot bake a variadic pack",
        ),
        (
            "whole-positional",
            "g :: #bake_constants rows(3, u16, u16); main :: () { g(); }",
            "too many baked arguments",
        ),
        (
            "whole-arguments",
            "g :: #bake_arguments rows(xs=u16.[1,2,3]); main :: () { g(); }",
            "this procedure cannot be partially specialized",
        ),
        (
            "negative-extent",
            "g :: #bake_constants rows(T=u16, N=-1); main :: () { g(); }",
            "array extent $N must be a nonnegative integer",
        ),
        (
            "inconsistent-extent",
            "g :: #bake_constants rows(T=u16, N=3); main :: () { g(u16.[1,2]); }",
            "incompatible variadic argument",
        ),
        (
            "callback-pack",
            "g :: #bake_constants rows(T=u16, N=3); main :: () { p: (..[3]u16) -> int = g; }",
            "callback cannot expose compile-time parameter `xs` as a runtime argument",
        ),
    ] {
        qualify(
            &format!("variadic-bake-{name}"),
            &format!("{rows}\n{body}"),
            &[],
            Some(diagnostic),
        );
    }
}

#[test]
fn runtime_defaults_share_converted_earlier_arguments_in_native_and_ctfe_calls() {
    qualify(
        "default-inputs",
        r#"
#import,file "provider.jai";
probe :: () -> s32 {
    trace = 0;
    current := 19;
    seed := 97;
    owner_of :: 99;
    n := 17;
    if get(other = mark(1, *current), current = mark(2, *n)) != *n return 1;
    if trace != 123 return 2;
    if get(*n, *current, owner = null) != null || trace != 123 return 3;
    callback := get;
    if callback(*current, *n) != *current || trace != 1233 return 4;
    if total(cast(s8) 3) != 9 || total(3, 10) != 13 return 5;
    if choose(*n) != *n || choose(true) != true return 6;
    if expand_only(5) != 12 return 7;
    partial :: #bake_arguments total(seed = 4);
    if partial() != 12 || partial(7) != 11 return 8;
    twice := (a: int, b := a * 2) -> int { return b; };
    if twice(7) != 14 return 9;
    if infer(37) != 37 return 10;
    slot: (seed: int, value: int = seed + 17) -> int = twice;
    if slot(5) != 22 return 11;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[(
            "provider.jai",
            r#"
trace: int;
mark :: (digit: int, p: *int) -> *int #no_context { trace = trace * 10 + digit; return p; }
get :: (current: *int, other: *int, owner: *int = owner_of(current)) -> *int #no_context { return owner; }
total :: (seed: int, twice := seed * 2, result := seed + twice) -> int { return result; }
expand_only :: (seed: int, a: int = seed + 1, b: int = a * 2) -> int #expand { return b; }
choose :: (value: $T, fallback: T = value) -> T { return fallback; }
infer :: (seed: int, value: $T = seed) -> T { return value; }
#scope_file
seed :: false;
owner_of :: (p: *int) -> *int #no_context { return mark(3, p); }
"#,
        )],
        None,
    );
}

#[test]
fn expansion_defaults_only_require_context_for_live_recipes() {
    qualify(
        "expansion-default-context",
        r#"
#add_context n: s32;
plus :: (x: s32) -> s32 #expand { return x + 1; }
alias :: plus;
read :: (seed: s32, value: s32 = alias(seed)) -> s32 #no_context { return value; }
first :: (seed: s32, spare: s32 = context.n) -> s32 #expand { return seed; }
wrap :: (seed: s32, value: s32 = first(seed)) -> s32 #no_context { return value; }
last :: (seed: s32, a: s32 = context.n, b: s32 = a + seed) -> s32 #expand { return b; }
probe :: () -> s32 #no_context {
    if read(6) != 7 return 1;
    if first(8) != 8 || wrap(9) != 9 return 2;
    if last(5, b = 11) != 11 return 3;
    push_context { context.n = 3; if last(5) != 8 return 4; }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 #no_context { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn expansion_type_queries_do_not_demand_actuals() {
    qualify(
        "expansion-type-queries",
        r#"
#add_context n: s32;
count: s32;
tick :: () -> s32 { count += 1; return 0; }
only_type :: (unused: s32 = context.n) -> s32 #expand { x: type_of(unused); return x; }
width :: (unused: s32 = tick(), n: int = size_of(type_of(unused))) -> int #expand { return n; }
pure :: () -> s32 #no_context { return only_type(); }
branch :: (take: bool, value: s32 = tick()) -> s32 #expand {
    x: type_of(value);
    if take return value;
    return x;
}
probe :: () -> s32 {
    if pure() != 0 || only_type(tick()) != 0 || count != 0 return 1;
    if width() != 4 || count != 0 return 3;
    if branch(false) != 0 || count != 1 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn expansion_defaults_respect_lexically_supplied_context() {
    qualify(
        "scoped-expansion-context",
        r#"
#add_context n: s32;
next :: (x: s32) -> s32 { return x + context.n; }
more :: (x: s32, extra: s32 = context.n) -> s32 #expand { return next(x) + extra; }
plus :: (x: s32) -> s32 #expand {
    saved: type_of(next(x));
    supplied: #Context; supplied.n = 1;
    push_context supplied {
        saved = next(x);
        push_context {
            context.n = 2;
            saved = more(saved);
        }
        return saved + context.n;
    }
}
read :: (seed: s32, value: s32 = plus(seed)) -> s32 #no_context { return value; }
probe :: () -> s32 #no_context { return read(6) - 12; }
#assert #run probe() == 0;
main :: () -> s32 #no_context { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn expansion_defaults_ignore_context_reads_in_rejected_overloads() {
    // The string trial checks read_n() as an ordinary value. Only the Code
    // overload wins, and it does not insert the quoted call.
    qualify(
        "expansion-default-rollback",
        r#"
read_n :: () -> s32 { return 100; }
keep :: (n: string, value: s32) -> s32 #expand { return 0; }
keep :: (n: Code, value: s32) -> s32 #expand { return value; }
read :: (seed: s32, value: s32 = keep(read_n(), seed)) -> s32 #no_context { return value; }
main :: () -> s32 #no_context { return read(6)-6; }
"#,
        &[],
        None,
    );
}

#[test]
fn modify_entry_supplies_context_to_selected_calls() {
    qualify(
        "modify-entry-context",
        r#"
#add_context n: s32;
check :: () -> bool { context.n = 3; return context.n == 3; }
identity :: (x: $T) -> T #modify { return check(); } { return x; }
main :: () -> s32 { return identity(cast(s32) 5) - 5; }
"#,
        &[],
        None,
    );
}

#[test]
fn expansion_defaults_preserve_calls_overrides_and_transitive_context_reads() {
    for (name, body) in [
        ("ordinary", "return ordinary(x);"),
        ("override", "return pure(x,, n = 3);"),
        ("binding", "return x + context.n;"),
        ("push-source", "push_context context { return x; }"),
        ("transitive", "return last(x);"),
    ] {
        qualify(
            name,
            &format!(
                r#"
#add_context n: s32;
ordinary :: (x: s32) -> s32 {{ return x + 1; }}
pure :: (x: s32) -> s32 #expand {{ return x + 1; }}
last :: (seed: s32, a: s32 = context.n, b: s32 = a + seed) -> s32 #expand {{ return b; }}
plus :: (x: s32) -> s32 #expand {{ {body} }}
read :: (seed: s32, value: s32 = plus(seed)) -> s32 #no_context {{ return value; }}
main :: () -> s32 #no_context {{ return read(6); }}
"#
            ),
            &[],
            Some("this default argument requires an active Context"),
        );
    }
    qualify(
        "live-default-context",
        r#"
#add_context n: s32;
last :: (seed: s32, a: s32 = context.n, b: s32 = a + seed) -> s32 #expand { return b; }
main :: () -> s32 #no_context { return last(6); }
"#,
        &[],
        Some("this default argument requires an active Context"),
    );
    qualify(
        "checked-unused-default",
        r#"
first :: (seed: s32, unused: s32 = missing_name) -> s32 #expand { return seed; }
main :: () -> s32 #no_context { return first(6); }
"#,
        &[],
        Some("undeclared name missing_name"),
    );
    qualify(
        "checked-skipped-default",
        r#"
ready :: (limit: int = missing_limit) -> bool { return limit > 0; }
main :: () { skipped := false && ready(); }
"#,
        &[],
        Some("undeclared name missing_limit"),
    );
}

#[test]
fn borrowed_defaults_share_caller_storage_through_the_call() {
    qualify(
        "default-backing",
        r#"
identity :: (p: *int) -> *int { return p; }
peek :: (p: *int) -> int { return p.*; }
read :: (seed: int, item: Any = seed, p: *int = *seed, q: *int = *seed,
         r: *int = identity(*seed), b := peek(*seed)) -> int {
    if item.value_pointer != p || p != q || q != r || b != seed return -1;
    return (cast(*int) item.value_pointer).*;
}
Config :: struct { step: int; }
adjust :: (using $cfg: Config, seed: int, $bias: int, total: int = step + seed + bias,
           item: Any = seed, p: *int = identity(*seed)) -> int
#modify { bias += 3; return true; } {
    if item.value_pointer != p || p.* != seed return -1;
    return total;
}
second :: (seed: [2]int, view: []int = seed) -> int { return view[1]; }
base: int = 36;
temporaries :: (item: Any = base + 1, view: []int = int.[17, base + 1]) -> bool {
    return (cast(*int) item.value_pointer).* == 37 && view[1] == 37;
}
Value :: struct { n: int; }
copy :: (using item: Value, result := n) -> int { return result; }
probe :: () -> s32 {
    seed := 37;
    pair := int.[17, 37];
    if read(seed, seed, *seed, *seed, *seed, seed) != 37 || read(seed) != 37 return 1;
    if second(pair, pair) != 37 || second(pair) != 37 return 2;
    if !temporaries() || copy(.{37}) != 37 return 3;
    if adjust(Config.{7}, seed, 2) != 49 return 4;
    selected := #procedure_of_call(adjust(Config.{7}, 0, 2));
    if selected(seed) != 49 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn mutable_procedure_binds_the_named_middle_pack_in_its_body() {
    qualify(
        "mutable-middle-pack",
        r#"
probe :: () -> s32 {
    middle := (x: int, items: ..int, add := false) -> int {
        if add return x + items[1];
        return x;
    };
    pack := int.[1, 2];
    if middle(8, ..pack, true) != 10 return 1;
    if middle(8, ..pack) != 8 return 2;
    if middle(8, 1, 2, add = true) != 10 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn mutable_procedure_does_not_invent_or_skip_parameter_checks() {
    qualify(
        "erased-argument-name",
        r#"
source :: (flag := false) -> bool { return flag; }
main :: () { erased: (bool) -> bool = source; erased(flag = true); }
"#,
        &[],
        Some("unknown argument `flag`"),
    );
    qualify(
        "erased-argument-default",
        r#"
source :: (flag := false) -> bool { return flag; }
erased: (bool) -> bool = source;
main :: () { erased(); }
"#,
        &[],
        Some("missing argument 1"),
    );
    qualify(
        "invalid-argument-default",
        r#"
slot := (flag: bool = not_declared()) -> bool { return flag; }
main :: () { slot(); }
"#,
        &[],
        Some("not_declared"),
    );
}

#[test]
fn defaults_are_checked_in_each_selected_instance() {
    qualify(
        "normalize",
        r#"
Math :: #import "Math";
main :: () -> s32 {
    a: Math.Vector2; a.x=2;
    b: Math.Vector3;
    if Math.normalize(a).x != 1 || Math.normalize(b).z != 0 return 1;
    b.y=7; zero: Math.Vector3;
    if Math.normalize(zero, fallback=b).y != 7 return 2;
    return 0;
}"#,
        &[],
        None,
    );
}

#[test]
fn type_pack_preserves_member_identity_order_and_layout() {
    qualify(
        "union",
        r#"
#import "Tagged_Union";
main :: () -> s32 {
    value: Tagged_Union(int,string);
    reversed: Tagged_Union(string,int);
    if value.bytes.count != size_of(string) || value.types.count != 2 return 1;
    if value.types[0]!=int || value.types[1]!=string || reversed.types[0]!=string return 2;
    if type_of(value)==type_of(reversed) return 3;
    return 0;
}"#,
        &[],
        None,
    );
}

#[test]
fn signature_type_packs_substitute_before_selecting_the_instance() {
    qualify(
        "projected-type-components",
        r#"
Pack :: struct(ts: ..Type) { k: int; }
Wrap :: struct(T: Type) { k: int; }
Packs :: struct { #as fixed: Pack([2]s32); #as view: Pack([]u8); }
Wraps :: struct { #as fixed: Wrap([2]s32); #as view: Wrap([]u8); }
packed :: (p: *Pack([]$T)) -> Type { return T; }
wrapped :: (p: *Wrap([]$T)) -> Type { return T; }
slice :: (p: []$T) -> Type { return T; }
header :: (p: *[]$T) -> Type { return T; }
Headers :: struct { #as array: Pack(*[..]s32); #as view: Pack(*[]u8); }
nested :: (p: *Pack(*[]$T)) -> Type { return T; }
probe :: () -> s32 {
    ps: Packs; ws: Wraps; a: [2]s32; d: [..]s32; hs: Headers;
    if packed(*ps) != u8 return 1;
    if wrapped(*ws) != u8 return 2;
    if slice(a) != s32 return 3;
    if header(*d) != s32 return 4;
    if nested(*hs) != u8 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "projected-callback-results",
        r#"
Pack :: struct(ts: ..Type) { k: int; }
first :: () -> int #must, bool { return 1, true; }
both :: () -> int, bool #must { return 1, true; }
Choices :: struct {
    #as wrong: Pack(s32, type_of(both));
    #as right: Pack(u8, type_of(first));
}
item :: (p: *Pack($T, type_of(first))) -> Type { return T; }
probe :: () -> bool {
    choices: Choices;
    return item(*choices) == u8;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "projected-computed-components",
        r#"
Box :: struct(T: Type) #modify { return T == int, "expected int"; } { v: T; }
Pack :: struct(ts: ..Type) { k: int; }
Pair :: struct(A: Type, B: Type) { k: int; }
Packs :: struct { #as wrong: Pack(s32, u8); #as right: Pack(u16, Box(int)); }
Pairs :: struct { #as wrong: Pair(s32, u8); #as right: Pair(u16, Box(int)); }
Receiver :: struct { #as box: Box(int); }
packed :: (x: $T, p: *Pack($U, Box(T))) -> Type
#modify { T = int; return true; } { return U; }
paired :: (x: $T, p: *Pair($U, Box(T))) -> Type
#modify { T = int; return true; } { return U; }
observe :: ($T: Type, p: *Box(T)) -> Type
#modify { T = int; return true; } { return type_of(p); }
probe :: () -> s32 {
    ps: Packs; pairs: Pairs; r: Receiver;
    x: s32 = 1;
    if packed(x, *ps) != u16 return 1;
    if paired(x, *pairs) != u16 return 2;
    if observe(s32, *r) != *Box(int) return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "repeated-type-pack",
        r#"
Pack :: struct(ts: ..Type) { k: int; }
Choices :: struct {
    #as short: Pack(u8);
    #as long: Pack(u8, u8, u8);
    #as mixed: Pack(u8, u16);
    #as same: Pack(u16, u16);
}
item :: (p: *Pack($T, $T)) -> Type { return T; }
probe :: () -> s32 {
    direct: Pack(u8, u8);
    choices: Choices;
    if item(*direct) != u8 return 1;
    if item(*choices) != u16 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "signature-type-pack",
        r#"
Pack :: struct(items: ..Type) { v: int; }
Wrap :: struct(Item: Type) { x: int; }
read :: (v: T, p: *Pack(u8, Wrap(*$T), T)) -> T { return v; }
formal :: ($n: int, p: *Pack([n+1]u8, string)) -> Type { return type_of(p); }
inspect :: ($n: int, p: *Pack([n+1]$T, T)) -> Type { return type_of(p); }
partial :: #bake_arguments inspect(n = 2);
probe :: () -> s32 {
    nested: Pack(u8, Wrap(*s32), s32);
    if read(42, *nested) != 42 return 1;
    if formal(2, null) != *Pack([3]u8, string) return 2;
    if formal(3, null) != *Pack([4]u8, string) return 3;
    bytes: Pack([3]u8, u8);
    if partial(*bytes) != type_of(*bytes) return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "modified-type-pack",
        r#"
Flip :: struct(items: ..Type) #modify {
    if items[0] == u8 { items[0] = u16; } else { items[0] = u8; }
    return true;
} { x: int; }
observed :: (p: *Flip($T)) -> Type { return T; }
computed :: ($T: Type, p: *Flip(T)) -> Type { return type_of(p); }
probe :: () -> s32 {
    item: Flip(u8);
    if observed(*item) != u16 return 1;
    if computed(u8, null) != type_of(*item) return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn template_packs_use_the_bound_element_type() {
    qualify(
        "dependent-template-pack",
        r#"
Arr :: struct(T: Type, K: ..T) { x := K[0]; }
Defaulted :: struct(T: Type = u16, K: ..T) { x := K[0]; }
Cell :: struct(T: Type, x: T) { value := x; }
probe :: () -> s32 {
    a: Arr(int,5);
    b: Arr(Type,s32);
    c: Defaulted(K = 5);
    d: Cell(Type,s32);
    if a.x != 5 || b.x != s32 || d.value != s32 return 1;
    if type_of(c.x) != u16 || c.x != 5 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "dependent-template-pack-runtime",
        r#"
Arr :: struct(T: Type, K: ..T) { x := K[0]; }
main :: () { n := 5; a: Arr(int,n); }
"#,
        &[],
        Some("template argument is not constant"),
    );
}

#[test]
fn modify_projects_fixed_and_packed_template_values() {
    qualify(
        "modify-dependent-template-pack",
        r#"
Arr :: struct(T: Type, K: ..T) #modify { K[0] += 1; T=u8; return true; } { x := K[0]; }
Empty :: struct(T: Type, K: ..T) #modify { return K.count==0; } { x := K.count; }
Both :: struct(T: Type, first: T = "A", K: ..T)
#modify { first = "B"; K[0] = "C"; T = u8; return true; }
{ a := first; b := K[0]; }
probe :: () -> s32 {
    a: Arr(int,5);
    e: Empty(int);
    b: Both(string, K = "X");
    if type_of(a.x) != u8 || a.x != 6 || e.x != 0 return 1;
    if type_of(b.a) != u8 || type_of(b.b) != u8 || b.a != 66 || b.b != 67 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn symbolic_extents_share_descriptors_without_sharing_evaluations() {
    qualify(
        "reflected-parameter-extent-identity",
        r#"
calls := 0;
width :: () -> int { calls += 1; return 1; }
Wrap :: struct(T: Type) { x: int; }
A :: struct(n: int, p: *[n+(#run width())]u8, q := p, r: *Wrap([n+(#run width())]u8).T,
            s: *[n+2]u8, f: (xs: ..[n+1]u8) -> int) { x: int; }
probe :: () -> bool {
    info := cast(*Type_Info_Struct) A;
    if info == null || info.parameters.count != 6 return false;
    p := info.parameters[1].type;
    if p == null || p != info.parameters[2].type || p != info.parameters[3].type return false;
    return p != info.parameters[4].type && calls == 2;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn applied_parameter_type_packs_preserve_source_shape_and_checked_instances() {
    qualify(
        "reflected-parameter-type-packs",
        r#"
Pack :: struct(ts: ..Type) { k: int; }
A :: struct(n: int, p: *Pack([n+1]u8)) { v: int; }
Payload :: struct { y: s32; }
B :: struct(n: int, p: *Pack([n+1]u8, Payload, [n+1]u8)) { v: int; }
probe :: () -> s32 {
    first := type_info(A(2, null));
    second := type_info(A(3, null));
    if first.specified_parameters[1].type != type_info(*Pack([3]u8)) return 1;
    if second.specified_parameters[1].type != type_info(*Pack([4]u8)) return 2;
    if first.polymorph_source_struct != second.polymorph_source_struct return 3;
    mixed := type_info(B(2, null));
    if mixed.specified_parameters[1].type != type_info(*Pack([3]u8, Payload, [3]u8)) return 4;
    pointer := cast(*Type_Info_Pointer) mixed.polymorph_source_struct.parameters[1].type;
    source := cast(*Type_Info_Struct) pointer.pointer_to;
    if source.parameters.count != 1 || source.parameters[0].type != type_info([3]Type) return 5;
    if source.specified_parameters.count != 0 || source.constant_storage.count != 0 return 6;
    if source.polymorph_source_struct.parameters[0].type != type_info([]Type) return 7;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_template_defers_names_produced_by_instance_insertions() {
    qualify(
        "generated-annotation-through-reflection",
        r#"
Box :: struct($Enabled: bool) {
    #insert #run,stallable -> string {
        if Enabled return "Field_Type :: s32;";
        return "Field_Type :: u8;";
    };
    known: s16;
    value: Field_Type;
}
Wide :: #run Box(true);
Narrow :: #run Box(false);
main :: () -> s32 {
    a: Wide;
    b: Narrow;
    a.value = 300;
    b.value = 37;
    if Wide == Narrow return 1;
    if type_of(a.known) != s16 || type_of(b.known) != s16 return 2;
    if type_of(a.value) != s32 || type_of(b.value) != u8 return 3;
    return ifx a.value == 300 && b.value == 37 then 0 else 4;
}
"#,
        &[],
        None,
    );
    qualify(
        "generated-nested-aggregate-through-reflection",
        r#"
Use :: #import,file "generated.jai";
Payload :: struct { value: s32; }
#poke_name Use Payload;
Bread :: struct { using #as base: Use.Sum(.{"Payload_Tag", Payload}); }
#poke_name Use Bread;
main :: () -> s32 {
    Food :: Use.Sum(.{"Bread_Tag", #run Bread});
    f: Food;
    p: Payload;
    p.value = 37;
    f.bread_tag.payload_tag = cast(Bread.Payload_Tag) p;
    return ifx f.bread_tag.payload_tag.value == 37 then 0 else 1;
}
"#,
        &[(
            "generated.jai",
            r#"
Str :: #import "String";
#import "Basic";
Tag :: struct { name: string; type: Type; }
Sum :: struct ($_variants: ..Tag) {
    #insert #run,stallable -> string {
        return tprint("%1 :: #type,isa %2; _Bytes :: union { %3: %1; }; _Tag :: enum u8 { %1 :: 0; } _value_types :: Type.[%1];",
            _variants[0].name, _variants[0].type, Str.to_lower_copy(_variants[0].name));
    };
    using _bytes: _Bytes;
    _tag: _Tag;
}
"#,
        )],
        None,
    );
    qualify(
        "generated-annotation-missing-in-concrete-instance",
        r#"
Box :: struct($Enabled: bool) {
    #insert #run,stallable -> string {
        if Enabled return "Field_Type :: s32;";
        return "Another_Type :: u8;";
    };
    value: Field_Type;
}
Missing :: #run Box(false);
main :: () { a: Missing; }
"#,
        &[],
        Some("unknown type Field_Type"),
    );
}

#[test]
fn bare_source_type_pack_reaches_substituted_element_descriptors() {
    // Neither a concrete instance nor a matching Type literal roots the second element.
    qualify(
        "bare-source-type-pack",
        r#"
Pack :: struct(ts: ..Type) { k: int; }
Mid :: struct(T: Type, U: Type) { nested: Pack(T, *[37]T); }
Outer :: struct(V: Type) { mid: Mid(u8, V); }
probe :: () -> s32 {
    outer := cast(*Type_Info_Struct) Outer;
    mid := cast(*Type_Info_Struct) outer.members[0].type;
    closed := cast(*Type_Info_Struct) mid.members[0].type;
    if closed.parameters.count != 0 || closed.specified_parameters.count != 1 return 1;
    ts := closed.specified_parameters[0];
    if closed.runtime_size != -1 || ts.offset_into_constant_storage != 0 return 2;
    if closed.constant_storage.count != 2 * size_of(Type) return 3;
    row := cast(*Type_Info_Array) ts.type;
    if row.type != .ARRAY || row.array_count != 2 || row.element_type != type_info(Type) return 4;
    entries := cast(*Type) (closed.constant_storage.data + ts.offset_into_constant_storage);
    if entries[0] != u8 return 5;
    second := cast(*Type_Info) entries[1];
    if second == null || second.type != .POINTER return 6;
    array := cast(*Type_Info_Array) (cast(*Type_Info_Pointer) second).pointer_to;
    if array.type != .ARRAY || array.array_count != 37 || array.element_type != type_info(u8) return 7;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn applied_parameter_extents_use_the_checked_instance_type() {
    qualify(
        "reflected-parameter-extents",
        r#"
#import "Compiler";
BIAS :: 1;
Packet :: struct(n: int, data: *[n+BIAS]u8, f: ([n+size_of(u8)]u8) -> int) { x: int; }
Wrap :: struct(T: Type) { x: int; }
Nested :: struct(n: int, p: *Wrap(Wrap(*[n+1]u8))) { x: int; }
read :: (x: [3]u8) -> int { return x.count; }
pointer :: () -> Type {
    BIAS :: 4;
    nested := type_info(Nested(2, null));
    if nested.specified_parameters.count != 2 return void;
    if nested.specified_parameters[1].type != type_info(*Wrap(Wrap(*[3]u8))) return void;
    info := type_info(Packet(2, null, read));
    if info == null || info.specified_parameters.count != 3 return void;
    if info.specified_parameters[2].type != type_info(type_of(read)) return void;
    source := info.polymorph_source_struct;
    if source == null || source.parameters.count != 3 return void;
    p := cast(*Type_Info_Pointer) source.parameters[1].type;
    if p == null || p.type != .POINTER return void;
    a := cast(*Type_Info_Array) p.pointer_to;
    if a == null || a.type != .ARRAY || a.array_count != -1 return void;
    return get_type(info.specified_parameters[1].type);
}
Recovered :: #run pointer();
#assert Recovered == *[3]u8;
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_template_packs_retain_concrete_extent_and_relocations() {
    qualify(
        "template-pack-descriptors",
        r#"
Arr :: struct(K: ..int) { x: int; }
Types :: struct(prefix: u8, K: ..Type) { x: int; }
Payload :: struct { y: s32; }
check :: () -> s32 {
    singleton := type_info(Arr(5));
    p := singleton.specified_parameters[0];
    if p.type != type_info([1]int) || singleton.constant_storage.count != size_of(int) return 1;
    if (cast(*int) (singleton.constant_storage.data + p.offset_into_constant_storage)).* != 5 return 2;
    many := type_info(Arr(5, 6, 8));
    m := many.specified_parameters[0];
    if m.type != type_info([3]int) return 3;
    v := cast(*int) (many.constant_storage.data + m.offset_into_constant_storage);
    if v[0] != 5 || v[1] != 6 || v[2] != 8 return 4;
    empty := type_info(Arr());
    if empty.constant_storage.count != 0 || empty.specified_parameters[0].type != type_info([0]int) return 5;
    if empty.polymorph_source_struct != many.polymorph_source_struct return 6;
    if many.polymorph_source_struct.parameters[0].type != type_info([]int) return 9;
    types := type_info(Types(1, Payload, string));
    t := types.specified_parameters[1];
    if t.type != type_info([2]Type) || t.offset_into_constant_storage != align_of(Type) return 7;
    entries := cast(*Type) (types.constant_storage.data + t.offset_into_constant_storage);
    if entries[0] != Payload || entries[1] != string return 8;
    return 0;
}
#assert #run check() == 0;
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
        &[],
        None,
    );
}

#[test]
fn static_descriptor_queries_follow_the_constant_not_the_builtin_spelling() {
    qualify(
        "descriptor-queries",
        r#"
#add_context token: int;
Maker :: struct {
    pick :: (x: u8) -> int { return 1; }
    pick :: (x: float) -> int { return 2; }
}
Pair :: struct {
    struct { a: s32; Hidden :: 1; b: s32; }
    choose :: Maker.pick;
    union { x: s32; y: s32; }
}
Callback :: #type (s32,s32) -> s64;
C :: type_info(Callback);
measure :: (value: *$T) -> s64 {
    info :: type_info(T);
    alias :: info;
    #if alias.type == .STRUCT {
        #assert info.members.count == 5;
        runtime := info;
        if runtime.members.count != info.members.count return -1;
        if runtime.members[2].name != "choose" || runtime.members[3].name != "choose" return -2;
        if runtime.members[2].type == runtime.members[3].type return -3;
        return info.members[1].offset_in_bytes;
    } else #if info.type == .ARRAY {
        return alias.array_count;
    } else {
        #assert alias.signed;
        return info.runtime_size;
    }
}
main :: () -> s32 {
    #assert C.argument_types.count == 2 && C.return_types.count == 1;
    ctx :: type_info(#Context);
    runtime := ctx;
    if ctx.members.count != runtime.members.count return 2;
    pair: Pair; array: [3]u8; number: s16;
    if measure(*pair) != 4 || measure(*array) != 3 || measure(*number) != 2 return 1;
    return 0;
}
"#,
        &[],
        None,
    );
    qualify(
        "runtime-descriptor",
        "main :: () { info := type_info(s64); #if info.type == .INTEGER {} }",
        &[],
        Some("expected a compile-time condition"),
    );
}

#[test]
fn descriptor_casts_preserve_static_identity_but_not_lookalike_fields() {
    qualify(
        "enum-descriptor-cast",
        r#"
Mode :: enum { FAST; SLOW; }
require_enum :: ($E: Type) -> s32 {
    #assert E.(*Type_Info).type == .ENUM;
    info :: cast(*Type_Info_Enum) E;
    #assert info.names.count == 2;
    #assert (cast(*Type_Info) info) == E.(*Type_Info);
    actual := type_info(E);
    if info != actual return 1;
    if E.(*Type_Info) == cast(*Type_Info) 1 return 2;
    return 0;
}
main :: () -> s32 { return require_enum(Mode); }
"#,
        &[],
        None,
    );
    qualify(
        "non-enum-descriptor-cast",
        r#"
require_enum :: ($E: Type) { #assert E.(*Type_Info).type == .ENUM; }
main :: () { require_enum(s32); }
"#,
        &[],
        Some("compile-time assertion failed"),
    );
    qualify(
        "unrelated-descriptor-view",
        r#"
Other :: struct { padding: s64; type: Type_Info_Tag; }
main :: () {
    raw : *void : type_info(s32);
    view : *Other : raw;
    #assert view.type == .INTEGER;
}
"#,
        &[],
        Some("expected a compile-time condition"),
    );
}

#[test]
fn issued_descriptors_recover_exact_types_in_hooks_ctfe_and_native_calls() {
    qualify(
        "descriptor-types",
        r#"
#import "Compiler";
Left :: struct { n: int; }
Right :: struct { n: int; }
Box :: struct { item: Left; }
unwrap :: (box: $T) -> $R #modify {
    info := cast(*Type_Info_Struct) T;
    R = get_type(info.members[0].type);
    return true;
} { return box.item; }
exercise :: () -> s32 {
    info := type_info(Box);
    if get_type(info) != Box || get_type(type_info(u32)) != u32 return 1;
    child := get_type(info.members[0].type);
    if child != Left || child == Right return 2;
    box: Box;
    box.item.n = 17;
    item := unwrap(box);
    if type_of(item) != Left || item.n != 17 return 3;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#,
        &[],
        None,
    );
}

#[test]
fn modify_recovers_an_enum_backing_type_without_a_matching_type_literal() {
    qualify(
        "enum-backing",
        r#"
#import "Compiler";
Fields :: enum u16 { A :: 9; }
raw :: (v: $V) -> $R #modify {
    info := cast(*Type_Info_Enum) V;
    R = get_type(info.internal_type);
    return true;
} { return cast(R) v; }
main :: () -> s32 {
    a := raw(Fields.A);
    if type_of(a) != u16 || a != 9 return 1;
    return 0;
}
"#,
        &[],
        None,
    );
}

#[test]
fn descriptor_cast_rejects_unissued_and_unrelated_pointers() {
    qualify(
        "not-descriptor",
        "main :: () { n: int; t := cast(Type) *n; }",
        &[],
        Some("invalid cast"),
    );
    for (name, body) in [
        ("null-descriptor", "return get_type(null) == u32;"),
        (
            "local-descriptor",
            "info: Type_Info; return get_type(*info) == u32;",
        ),
        (
            "descriptor-bits",
            "ptr := cast(*Type_Info) type_info(u32); bits := cast(u64) ptr; bits += 0; return get_type(cast(*Type_Info) bits) == u32;",
        ),
    ] {
        qualify(
            name,
            &format!(
                r#"#import "Compiler"; probe :: () -> bool {{ {body} }} #assert #run probe(); main :: () {{}}"#
            ),
            &[],
            Some("Type cast requires an issued Type_Info descriptor"),
        );
    }
}

#[test]
fn modify_forwards_a_type_and_preserves_a_rejection_reason() {
    let declarations = r#"
validate :: ($T: Type) -> bool, string #no_context {return T == int,"must be int";}
Box :: struct($T: Type) #modify {return validate(T);} {v:T;}
"#;
    qualify(
        "forward",
        &format!(
            "{declarations} main :: () -> s32 {{ b:Box(int); b.v=6; return cast(s32)(b.v-6); }}"
        ),
        &[],
        None,
    );
    qualify(
        "rejection",
        &format!("{declarations} main :: () {{ b:Box(string); }}"),
        &[],
        Some("must be int"),
    );
}

#[test]
fn dependent_aggregate_hooks_decide_the_completed_candidate() {
    let declarations = r#"
Box :: struct($T: Type) #modify { return T == int, "must be int"; } { v: T; }
make :: ($T: Type) -> Box(T) { return .{}; }
"#;
    qualify(
        "dependent-aggregate-reason",
        &format!("{declarations} main :: () {{ x := make(string); }}"),
        &[],
        Some("must be int"),
    );
    // Both overloads are generic. The one without a default wins only when
    // its result type can actually be formed.
    let fallback = "make :: ($T: Type, n: int = 7) -> int { return n; }";
    qualify(
        "dependent-aggregate-overload",
        &format!(
            "{declarations} {fallback}
            main :: () -> s32 {{
                box := make(int);
                if type_of(box) != Box(int) || make(string) != 7 return 1;
                return 0;
            }}"
        ),
        &[],
        None,
    );
    qualify(
        "dependent-aggregate-hook-error",
        &format!(
            "Box :: struct($T: Type) #modify {{ return missing_predicate; }} {{ v: T; }}
            make :: ($T: Type) -> Box(T) {{ return .{{}}; }}
            {fallback}
            main :: () {{ x := make(string); }}"
        ),
        &[],
        Some("undeclared name missing_predicate"),
    );
    qualify(
        "dependent-aggregate-member",
        r#"
Outer :: struct { Inner :: struct(V: Type = string) #modify { return false; } {} }
make :: ($T: Type) -> T.Inner { return .{}; }
make :: ($T: Type, n: int = 7) -> int { return n; }
#assert #run make(Outer) == 7;
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn dependent_aggregate_patterns_observe_outputs_but_applications_compute_them() {
    qualify(
        "dependent-aggregate-patterns",
        r#"
Box :: struct($N: int) #modify { N += 1; return true; } { n := N; }
step :: (source: Box($n)) -> Box(n) { return .{}; }
take :: (a: Box($n), b: Box(n)) -> int { return n + b.n; }
probe :: () -> bool {
    x: Box(2);
    // The structural pattern binds 3, not 2. A new Box(3) stores 4.
    return step(x).n == 4 && take(x, Box(3).{}) == 7;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn dependent_aggregate_observers_wait_for_the_completed_procedure() {
    qualify(
        "dependent-aggregate-generator",
        r#"
Outer :: struct { Inner :: struct(V: Type = string) #modify { return false; } {} }
Good :: struct { Inner :: struct { n: int; } }
Scalar :: struct { Inner :: u8; }
item :: 7;
ignore :: ($A: Type, a: A, $n: int) -> int #modify { return true; } #expand { return n; }
skip :: ($T: Type, item: T.Inner, $n: int = #insert #run {
    #if false { if item.V == string return "0"; }
    if ignore(Code, item.missing(), 1) == 1 return "1";
    return "0";
}) -> int #modify { T = Good; return true; } { return n; }
read :: ($T: Type, item: T.Inner, $n: int = #insert #run {
    if item == 7 return "2";
    return "0";
}) -> int #modify { T = Good; return true; } { return n; }
probe :: () -> bool {
    x: Good.Inner;
    return skip(Outer, x) == 1 && read(Scalar, x) == 2;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "dependent-aggregate-argument-reason",
        r#"
Box :: struct(T: Type) #modify { return T == int, "expected int"; } { v:T; }
read :: ($T: Type = string, p: (Box(T)) -> $U) -> U { return p(.{}); }
main :: () { read(p = (b: Box(int)) -> u8 {return 7;}); }
"#,
        &[],
        Some("Error: expected int"),
    );
    qualify(
        "dependent-aggregate-observers",
        r#"
calls: int;
Box :: struct(T: Type) #modify { calls+=1; return T==int, "expected int"; } { v:T; }
Pair :: struct(A: Type, B: Type) { a:A; b:B; }
read :: ($T: Type = string, p: (Box(T)) -> $U) -> U
#modify { T = int; return true; } { return p(.{}); }
Record :: struct { b: u8; }
other: Record;
get :: (x: $T, y: Pair($U, Box(T)), b: *[2]Box(T), $V: Type = #run type_of(other.b)) -> U
#modify { T = int; return V == u8; } { return y.a; }
get_bound :: (x: $T, witness: $U, y: Pair(U, Box(T))) -> U
#modify { T = int; return true; } { return y.a; }
probe :: () -> bool {
    x: s32 = 1;
    y: Pair(u8,Box(int));
    items: [2]Box(int);
    y.a = 42;
    return get(x, y, *items) == 42 && get_bound(x, y.a, y) == 42
        && read(p = (b: Box(int)) -> u8 {return 7;}) == 7 && calls == 1;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn dependent_aggregate_result_uses_the_same_rewritten_instance_as_a_direct_application() {
    qualify(
        "dependent-aggregate-rewrite",
        r#"
Box :: struct($T: Type) #modify { T = int; return true; } { v: T; }
make :: ($T: Type) -> Box(T) { return .{}; }
main :: () {
    x := make(string);
    #assert type_of(x) == Box(string);
    #assert type_of(x.v) == int;
}
"#,
        &[],
        None,
    );
}

#[test]
fn modify_rejection_without_a_reason_leaves_the_concrete_overload_viable() {
    qualify(
        "predicate",
        r#"#import,file "M.jai"; main :: () -> s32 {n:u64; return cast(s32) f(n);}"#,
        &[(
            "M.jai",
            r#"
f :: (n:u64) -> u64 {return n;}
f :: (n:$T) -> u64 #modify {return T == s64;} {return f(cast(u64) n);}
"#,
        )],
        None,
    );
}

#[test]
fn omitted_generic_default_supplies_type_before_modify_and_uses_its_result() {
    qualify(
        "modify-default",
        r#"
#import "Compiler";
Fields :: enum u16 { A :: 9; }
read_slot :: (v: $V, field: $F, base: $R = 0, $loc := #caller_location, $call := #caller_code) -> R #modify {
    if R != s64 return false;
    F = V;
    info := cast(*Type_Info_Enum) F;
    R = get_type(info.internal_type);
    return true;
} { return base + cast(R) field; }
read_slot :: (v: string) -> bool { return false; }
probe :: () -> s32 {
    v: Fields;
    a := read_slot(v, .A);
    if type_of(a) != u16 || a != 9 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "modify-invalid-default",
        "f :: (x: $T = true) #modify { T=s64; return true; } {} main :: () { f(); }",
        &[],
        Some("cannot convert `bool` to `s64`"),
    );
}

#[test]
fn static_defaults_use_the_selected_defining_prefix() {
    qualify(
        "static-default-dependent",
        r#"
Op :: struct(E: Type, action: (E) -> E) { data: E; }
new_op :: (x: $A, $proc: (A) -> A, $again: (A) -> A = proc) -> Op(A,$again) { return .{x}; }
inc :: (x: int) -> int { return x+1; }
dec :: (x: int) -> int { return x-1; }
make :: ($n: int, $m: int = n) -> [$m]int { v: [m]int; return v; }
choose :: ($n: int, $m: int = n, $p: int = m + 1) -> int { return p; }
fixed :: #bake_arguments choose(n=5);
probe :: () -> s32 {
    n :: 88;
    proc :: false;
    x: int = 2;
    a: Op(int,inc) = new_op(x, inc);
    b: Op(int,dec) = new_op(x, dec);
    z: [3]int = make(3);
    w: [5]int = make(5);
    if choose(4) != 5 || choose(7) != 8 || choose(4,8) != 9 return 1;
    if fixed() != 6 || fixed(10) != 11 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "static-default-earlier",
        r#"
f :: ($cb: (int) -> int, $next: (int) -> $T = cb) -> T { return next(3); }
inc :: (x: int) -> int { return x+1; }
#assert #run f(inc) == 4;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "static-default-run",
        r#"
f :: ($n: int, $m: int = #run n + 1) -> int { return m; }
#assert #run f(2) == 3;
#assert #run f(5) == 6;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "static-default-supplied-runtime",
        r#"
choose :: (n: int, $m: int = n) -> int { return m; }
#assert #run choose(5, 0) == 0;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "static-default-shadow",
        r#"
n :: 99;
choose :: ($n: int, $m: int = n) -> int { return m; }
#assert #run choose(5) == 5;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "static-default-runtime",
        r#"
n :: 99;
choose :: (n: int, $m: int = n) -> int { return m; }
main :: () { v := choose(5); }
"#,
        &[],
        Some("compile-time parameter requires a constant default"),
    );
}

#[test]
fn omitted_type_arguments_obey_nested_restrictions() {
    qualify(
        "static-default-missing",
        r#"
Required :: struct { amount: int; }
Missing :: struct {}
Present :: struct { amount: int; }
choose :: ($T: Type = Missing) -> (($T/interface Required) -> int) { return null; }
main :: () { f := choose(); }
"#,
        &[],
        Some("does not satisfy interface"),
    );
    qualify(
        "static-default-supplied",
        r#"
Required :: struct { amount: int; }
Missing :: struct {}
Present :: struct { amount: int; }
choose :: ($T: Type = Missing) -> (($T/interface Required) -> int) { return null; }
main :: () { f := choose(Missing); }
"#,
        &[],
        Some("does not satisfy interface"),
    );
    qualify(
        "static-default-dependent-type",
        r#"
Required :: struct { amount: int; }
Missing :: struct {}
Present :: struct { amount: int; }
choose :: ($A: Type, $T: Type = A) -> (($T/interface Required) -> int) { return null; }
main :: () { f := choose(Present); g := choose(Missing,Present); }
"#,
        &[],
        None,
    );
}

#[test]
fn static_default_activations_follow_the_incoming_prefix() {
    qualify(
        "default-anonymous-type",
        r#"
read :: ($n: int, $T: Type = struct { v := #run n; }) -> int {
    x: T;
    return x.v;
}
probe :: () -> bool { return read(1) == 1 && read(2) == 2 && read(1) == 1; }
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "default-run-later-type",
        r#"
A :: u16;
Byte :: u8;
match_type :: ($w: int = #run size_of(A), $B: Type = #run A, $C: Type = A, $A: Type = int) -> bool {
    return w == size_of(A) && B == A && C == A;
}
probe :: () -> bool {
    A :: u64;
    return match_type(A=Byte) && match_type(A=s32) && match_type(A=Byte);
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "default-run-auto-runtime-shadow",
        r#"
n :: 99;
f :: ($$n: u8, $m: int = #run (n + size_of(type_of(n)))) -> int { return m; }
probe :: (x: u8) -> bool {
    n :: 44;
    return f(x) == 100 && f(3) == 4 && f(x) == 100;
}
#assert #run probe(2);
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "default-auto",
        r#"
f :: ($n: int, $$m: int = #run n + 1) -> int { return m; }
#assert #run f(2) == 3;
#assert #run f(5) == 6;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "default-auto-reversed",
        r#"
f :: ($n: int, $$m: int = #run n + 1) -> int { return m; }
#assert #run f(5) == 6;
#assert #run f(2) == 3;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "default-auto-effect-two",
        r#"
count: int;
tick :: (n: int) -> int { count += 1; return n + 1; }
f :: ($n: int, $$m: int = #run tick(n), $p: int = m) -> int { return p; }
probe :: () -> bool { return f(2) == 3 && f(2) == 3 && f(5) == 6 && count == 2; }
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "default-auto-fold-input",
        r#"
f :: ($n: int, $$m: $T = #run n + 1) -> T { return m; }
#assert #run f(2) == 3;
#assert #run f(5) == 6;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "default-auto-generic",
        r#"
f :: ($A: Type, $$m: $T = #run cast(A) 2) -> T { return m; }
probe :: () -> bool { a := f(s32); b := f(u8); return type_of(a) == s32 && type_of(b) == u8; }
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "default-runtime-generic",
        r#"
f :: ($A: Type, m: $T = #run cast(A) 2) -> T { return m; }
probe :: () -> bool { a := f(s32); b := f(u8); return type_of(a) == s32 && type_of(b) == u8; }
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn automatic_parameters_take_their_own_selected_slot() {
    qualify(
        "automatic-slots",
        r#"
outer :: ($a: int) -> bool {
    add :: ($$a: int, n: int = a + 1) -> int #modify { return true; } { return a + n; }
    expand :: ($$a: int) -> int #expand { return a; }
    read :: (xs: [$n]u8, $$n: int) -> int { return n; }
    data: [2]u8;
    v := 10;
    callback := #procedure_of_call(add(v));
    return add(v) == 21 && callback(7) == 15 && expand(v) == 10
        && read(data, v) == 10 && add(3) == 7;
}
#assert #run outer(5);
main :: () -> s32 { if !outer(5) return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn expansions_observe_modified_captures_and_runtime_constants() {
    qualify(
        "modified-expansion",
        r#"
get :: ($n: int, $$m: int, $T: Type, x: int) -> int
#modify { n += 3; m *= 2; T = u16; return true; }
#expand { if !is_constant(x) return 0; return n * 100 + m * 10 + size_of(T); }
probe :: () -> int { return get(4, 2, u8, 8); }
#assert #run probe() == 742;
main :: () -> s32 { if probe() != 742 return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn modify_converts_published_constants_to_the_final_signature() {
    qualify(
        "modify-captured-values",
        r#"
recipes: int;
hooks: int;
recipe :: () -> string { recipes += 1; return "A"; }
byte :: ($T: Type, $$x: T = #run recipe()) -> T #modify {
    hooks += 1;
    x = "B";
    T = u8;
    return true;
} { return x; }
small :: ($T: Type, $x: T) -> T #modify { x += 1; T = u8; return true; } { return x; }
wide :: ($T: Type, $$x: T) -> T #modify { T = float64; return true; } { return x; }
pack :: ($T: Type, $items: ..T) -> int #modify {
    #if items.count > 0 items[0] = "C";
    T = u8;
    return true;
} {
    result := 0;
    for items result = result * 100 + it;
    return result;
}
tick :: () -> int { return 7; }
real :: ($T: Type, x: T) -> int #modify { T = int; return true; } { return x; }
probe :: () -> bool {
    return byte(string) == 66 && byte(string) == 66 && small(int, 12) == 13
        && wide(float32, 1.5) == 1.5 && pack(string, "A", "B") == 6766
        && pack(string) == 0 && real(Code, tick()) == 7;
}
effects :: () -> bool { return probe() && recipes == 1 && hooks == 1; }
#assert #run effects();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "modify-output-dependency",
        r#"
calls: int;
Box :: struct(T: Type) { Value :: T; }
// Resolving Box(u8).Value can wait after the hook has returned.
pick :: ($T: Type, $x: Box(T).Value = 12) -> bool #modify {
    calls += 1;
    T = u8;
    return true;
} { return type_of(x) == u8 && x == 12; }
probe :: () -> bool { return pick(int) && pick(int) && calls == 1; }
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn modify_rematches_written_captures_at_their_incoming_types() {
    qualify(
        "modify-incoming-captures",
        r#"
hits: int;
mark :: (n: u8) -> u8 { hits = hits * 10 + n; return n; }
fixed :: ($T: Type, $x: T, n: T = x) -> T #modify { x = "A"; T = u8; return true; } { return n; }
mixed :: ($T: Type, a: T, $$x: T, b: T) -> int #modify {
    x = 7; T = u8; return true;
} { return a + x + b; }
pack :: ($T: Type, $xs: ..T) -> int #modify {
    xs[0] = 8; xs[1] = 9; T = u8; return true;
} { return xs[0] + xs[1]; }
plain :: ($T: Type, x: T) -> int #modify { T = u8; return true; } { return x; }
expanded :: ($T: Type, $$x: T) -> int #modify { x = 9; T = u8; return true; } #expand { return x; }
probe :: () -> bool {
    hits = 0;
    selected :: #procedure_of_call(fixed(string, "AB"));
    if fixed(string, "AB") != 65 || selected() != 65 || selected(4) != 4 return false;
    if expanded(int, 32767) != 9 return false;
    if mixed(b = mark(2), x = ifx ~255 else mark(4), T = u16, a = mark(1)) != 10 return false;
    if hits != 21 return false;
    if pack(u16, 300, .. .[ifx ~255 else mark(5)]) != 17 || hits != 21 return false;
    return plain(u16, ifx ~255 else mark(3)) == 3 && hits == 213;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "modify-incoming-required",
        r#"
pick :: ($T: Type, $x: T) -> int #modify { x = 7; T = u16; return true; } { return x; }
main :: () { n := pick(u8, 300); }
"#,
        &[],
        Some("`300` is outside the range of `u8`"),
    );
}

#[test]
fn modify_ranks_and_retains_the_callers_conversion_not_the_replacement() {
    qualify(
        "modify-incoming-rank",
        r#"
hooks: int;
check :: ($x: $T) -> bool #modify { hooks += 1; x = 7; T = u8; return true; } {
    return type_of(x) == u8 && x == 7;
}
rank :: ($T: Type, $x: T) -> int #modify { x = 7; T = u8; return true; } { return x; }
rank :: ($T: Type, x: u8) -> int { return 8; }
literal :: ($x: $T) -> int #modify { x = 7; T = u8; return true; } { return x; }
literal :: ($x: int) -> int { return 9; }
probe :: () -> bool {
    // Both calls select the same (u8, 7) specialization, not the same caller conversion.
    a := ifx check(300) else 0;
    b := ifx check(cast(s32) 400) else 0;
    return a == 300 && type_of(a) == int && b == 400 && type_of(b) == s32
        && rank(int, cast(int) 1) == 7 && literal(1) == 9;
}
#assert #run (probe() && hooks == 2);
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn modify_rejects_incompatible_captures_before_body_use() {
    for (name, binder) in [("modify-quoted-static", "$"), ("modify-quoted-auto", "$$")] {
        qualify(
            name,
            &format!(
                r#"
tick :: () -> int {{ return 3; }}
f :: ($T: Type, {binder}x: T) #modify {{ T = int; return true; }} {{}}
main :: () {{ f(Code, tick()); }}
"#
            ),
            &[],
            Some("#modify cannot convert `x`"),
        );
    }
    qualify(
        "modify-written-overflow",
        r#"
f :: ($T: Type, $x: T) #modify { x = 300; T = u8; return true; } {}
main :: () { f(int, 12); }
"#,
        &[],
        Some("#modify cannot convert `x`"),
    );
    qualify(
        "modify-capture-overflow",
        r#"
f :: ($T: Type, $$x: T = 12) #modify { x = 300; T = u8; return true; } {}
main :: () { f(int); }
"#,
        &[],
        Some("#modify cannot convert `x`"),
    );
    qualify(
        "modify-pack-overflow",
        r#"
f :: ($T: Type, $items: ..T) #modify { items[1] = 300; T = u8; return true; } {}
main :: () { f(int, 12, 13); }
"#,
        &[],
        Some("#modify cannot convert `items[1]`"),
    );
}

#[test]
fn modify_preserves_the_baked_mask_of_type_valued_optional_parameters() {
    qualify(
        "modify-type-autobake-mask",
        r#"
mask :: ($$A: Type, $$B: Type = u16) -> int #modify { return true; } {
    #if is_constant(A) {
        #if is_constant(B) return 3;
        return 1;
    } else {
        #if is_constant(B) return 2;
        return 0;
    }
}
probe :: (U: Type) -> bool {
    return mask(U, U) == 0 && mask(u8, U) == 1 && mask(U) == 2 && mask(u8) == 3;
}
#assert #run probe(u16);
main :: () -> s32 { if !probe(u16) return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn modify_publishes_a_rewritten_baked_type_after_a_code_metadata_wait() {
    qualify(
        "modify-type-autobake-resume",
        r#"
#import "Compiler";
Callback :: #type (u16) -> s32;
callback :: (tag: u16) -> s32 { return cast(s32) tag; }
witness :: () -> Callback { return callback; }
rewrite :: ($$T: Type, $source: Code, $n: int, $$U: Type) -> bool #modify {
    // Quoted calls expose concrete callback results without executing the call.
    T = get_type(compiler_get_nodes(source).type);
    n += 3;
    U = u8;
    return true;
} {
    #if !is_constant(T) return false;
    #if is_constant(U) return false;
    return T == Callback && n == 7 && U == u32;
}
probe :: (U: Type) -> bool { return rewrite(u16, witness(), 4, U); }
#assert #run probe(u32);
main :: () -> s32 { if !probe(u32) return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn placement_only_operands_do_not_enter_capture_rows() {
    let source = r#"
target: s32;
Pointer :: *s32;
Box :: struct($T: Type) #modify { return T == int, "must be int"; } { p: Pointer; v: T; }
read :: ($T: Type, $$x: Box(T)) -> s32 #no_context #modify {
    T = int; return true;
} { return 1; }
"#;
    qualify(
        "placement-auto-modify",
        &format!(
            "{source}{}",
            r#"
Tag :: struct($T: Type) { n: T; }
Cell :: struct { p: Pointer; using #as tag: Tag(s32); }
project :: ($T: Type, $$x: Tag(T), $n: s32 = x.n) -> s32 #no_context #modify {
    return n == 29;
} { return n; }
inner :: (items: []Pointer) -> s32 #no_context #expand {
    #assert !is_constant(items);
    return items[0].*;
}
outer :: (items: []Pointer) -> s32 #no_context #expand {
    #assert !is_constant(items);
    return inner(items);
}
cold: s32 = ifx true then 7 else read(string, Box(int).{*target, 42});
clean: s32 = ifx true then 7 else project(s32, Cell.{*target, Tag(s32).{29}});
view: s32 = ifx true then 7 else outer(Pointer.[*target]);
main :: () -> s32 { return cold + clean + view - 21; }
"#
        ),
        &[],
        None,
    );
    qualify(
        "placement-auto-null",
        &format!(
            "{source}{}",
            r#"
cold: s32 = ifx true then 7 else read(string, Box(int).{null, 42});
main :: () -> s32 { return cold - 7; }
"#
        ),
        &[],
        Some("must be int"),
    );
}

#[test]
fn mixed_auto_capture_requires_a_unique_clean_projection() {
    let source = r#"
target: s32;
incoming_calls: int;
Tag :: struct($T: Type) #modify {
    if T == string {
        incoming_calls += 1;
        T = s32;
    }
    return true;
} { p: *s32; n: T; }
"#;
    for (name, caller) in [
        (
            "placement-shadowed-clean",
            r#"
Layer :: struct { #as nested: Tag(s32); }
Cell :: struct { #as near: Tag(s32); #as layer: Layer; }
read :: ($T: Type, $$x: Tag(T)) -> s32 #no_context #modify {
    T = s32;
    return x == Cell && incoming_calls == 0, "shadowed clean value must not run the incoming hook";
} { return x.n; }
cold: s32 = ifx true then 7 else read(string, Cell.{Tag(s32).{*target, 41}, Layer.{Tag(s32).{null, 29}}});
main :: () -> s32 { return cold - 7; }
"#,
        ),
        (
            "placement-rewrite-to-clean",
            r#"
Cell :: struct { p: *s32; #as clean: Tag(s32); }
read :: ($T: Type, $$x: Tag(T), $n: s32 = x.n) -> s32 #no_context #modify {
    T = s32;
    return n == 29 && incoming_calls == 1, "incoming hook must produce the capture exactly once";
} { return n; }
cold: s32 = ifx true then 7 else read(string, Cell.{*target, Tag(s32).{null, 29}});
main :: () -> s32 { return cold - 7; }
"#,
        ),
        (
            "placement-ambiguous-with-alternate",
            r#"
Cell :: struct {
    #as left: Tag(s32);
    #as right: Tag(s32);
    #as alternate: Tag(u16);
    #as selected: Tag(u8);
}
read :: ($T: Type, $$x: Tag(T)) -> s32 #no_context #modify {
    T = u8;
    return x == Cell && incoming_calls == 1, "hook must run when a unique clean outcome is possible, but ambiguity is not a capture";
} { return cast(s32) x.n; }
cold: s32 = ifx true then 7 else read(string, Cell.{
    Tag(s32).{null, 11}, Tag(s32).{null, 29}, Tag(u16).{null, 32}, Tag(u8).{*target, 41},
});
main :: () -> s32 { return cold - 7; }
"#,
        ),
    ] {
        qualify(name, &format!("{source}{caller}"), &[], None);
    }
    let direct = r#"
target: s32;
Tag :: struct { n: s32; }
Alt :: struct { p: *s32; }
Cell :: struct { #as left: Tag; #as right: Tag; #as selected: Alt; }
read :: ($T: Type, $$x: T) -> s32 #no_context #modify {
    T = Alt;
    return x == Cell;
} { return 7; }
cold: s32 = ifx true then 7 else read(Tag, Cell.{Tag.{11}, Tag.{29}, Alt.{*target}});
main :: () -> s32 { return cold - 7; }
"#;
    qualify("placement-direct", direct, &[], None);
    qualify(
        "placement-direct-ambiguous",
        &direct.replace("T = Alt;", "T = Tag;"),
        &[],
        Some("ambiguous `#as` conversion"),
    );
}

#[test]
fn runtime_auto_capture_does_not_instantiate_the_incoming_destination() {
    let source = r#"
calls: int;
Box :: struct($T: Type) #modify { calls += 1; return T == int, "must be int"; } { v:T; }
make :: () -> Box(int) { return .{42}; }
read :: ($T: Type = string, $$x: Box(T) = make()) -> int #modify {
    T = int;
    return true;
} { return x.v; }
"#;
    qualify(
        "modify-auto-runtime-application",
        &format!(
            "{source}{}",
            r#"
probe :: () -> bool {
    b := make();
    return read(string, b) == 42 && read(x=b) == 42 && read(string) == 42 && calls == 1;
}
#assert #run probe();
main :: () {}
"#
        ),
        &[],
        None,
    );
    qualify(
        "modify-auto-constant-application",
        &format!("{source} main :: () {{ read(string, Box(int).{{42}}); }}"),
        &[],
        Some("must be int"),
    );
}

#[test]
fn modify_checks_automatic_choices_at_the_selected_destination() {
    qualify(
        "modify-auto-runtime-choice",
        r#"
positional_calls, reversed_calls, default_calls: int;
positional :: () -> bool { positional_calls += 1; return true; }
reversed :: () -> bool { reversed_calls += 1; return true; }
omitted :: () -> bool { default_calls += 1; return true; }
widen :: ($T: Type = u8, $$x: T) -> T #modify {
    if T != u8 return false;
    T = u16;
    return true;
} { return x; }
probe :: (p: u16) -> bool {
    a := widen(u8, ifx (#run positional()) then p else cast(u16) 2);
    b := widen(x = ifx (#run reversed()) then p else cast(u16) 2, T = u8);
    c := widen(x = ifx (#run omitted()) then p else cast(u16) 2);
    return a == 300 && b == 300 && c == 300 &&
        positional_calls == 1 && reversed_calls == 1 && default_calls == 1;
}
#assert #run probe(cast(u16) 300);
main :: () {}
"#,
        &[],
        None,
    );
    // The chosen constant fits. The unselected runtime arm must still
    // fit the incoming u8, not the rewritten u16.
    qualify(
        "modify-auto-captured-choice",
        r#"
choose :: () -> bool { return false; }
widen :: ($T: Type, $$x: T) -> T #modify { T = u16; return true; } { return x; }
probe :: (p: u16) -> u16 {
    return widen(u8, ifx (#run choose()) then p else cast(u16) 2);
}
#assert #run probe(cast(u16) 300) == 2;
main :: () {}
"#,
        &[],
        Some("cannot convert `u16` to `u8`"),
    );
}

#[test]
fn modify_observes_runtime_choices_when_the_provisional_destination_fails() {
    qualify(
        "modify-auto-choice-observation",
        r#"
selectors: int;
choose :: () -> bool { selectors += 1; return true; }
same :: ($T: Type, c: bool, p: u16, q: u16, $$x: T = ifx c then p else q) -> T #modify {
    if x != u16 return false;
    T = u16;
    return true;
} { return x; }
mixed :: ($T: Type, c: bool, p: s16, q: u16, $$x: T = ifx c then p else q) -> T #modify {
    // Keep an already viable destination, even when a narrower join exists.
    if T == int && x != int return false;
    if T == u8 && x != s32 return false;
    T = s32;
    return true;
} { return x; }
probe :: (c: bool, p: s16, q: u16, r: u16) -> bool {
    a := same(string, c, q, r, ifx c then q else r);
    b := mixed(u8, c, p, q, ifx c then p else q);
    d := mixed(int, c, p, q, ifx (#run choose()) then p else q);
    return a == same(string, c, q, r) && b == mixed(u8, c, p, q)
        && d == p && (ifx c then a == q && b == p else a == r && b == q);
}
#assert #run (probe(true, -45, 500, 400) && probe(false, -45, 500, 400) && selectors == 1);
main :: () {}
"#,
        &[],
        None,
    );
    // Neither peer fits the other. The selected constant fits u16, but a
    // capture still requires the unselected runtime s16 arm to fit too.
    qualify(
        "modify-auto-choice-captured",
        r#"
read :: ($T: Type, $$x: T) #modify { T = s32; return true; } {}
probe :: (p: s16) { read(u16, ifx true then cast(u16) 50000 else p); }
main :: () { probe(-1); }
"#,
        &[],
        Some("cannot convert `s16` to `u16`"),
    );
    qualify(
        "modify-auto-choice-incoherent",
        r#"
read :: ($T: Type, $$x: T) #modify { T = int; return true; } {}
probe :: (c: bool, p: s16, q: string) { read(u8, ifx c then p else q); }
main :: () { probe(true, 1, ""); }
"#,
        &[],
        Some("cannot convert `s16` to `u8`"),
    );
}

#[test]
fn projected_automatic_choices_request_only_discriminating_selectors() {
    qualify(
        "modify-auto-projected-choice",
        r#"
producer_calls, selector_calls: int;
choose :: () -> bool { return true; }
inactive :: () -> u16 { producer_calls += 1; return 301; }
unneeded :: () -> bool { selector_calls += 1; return true; }
widen :: ($T: Type, $$x: T) -> T #modify { T = u16; return true; } { return x; }
forward :: (p: u16) => widen(u8, ifx (#run choose()) then
    (ifx (#run choose()) then p else (#run inactive()))
    else cast(u16) 2);
peers :: (p: u16, q: u16) => widen(u8, ifx (#run unneeded()) then p else q);
first :: #code (forward(cast(u16) 300));
second :: #code (peers(cast(u16) 300, cast(u16) 301));
observe :: ($A: Type, $B: Type) -> bool {
    return A == u16 && B == u16 && producer_calls == 0 && selector_calls == 0;
}
#assert #run observe(first.type, second.type);
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn modify_sees_the_operand_type_of_runtime_automatic_arguments() {
    qualify(
        "modify-runtime-auto",
        r#"
input: s32 = 7;
N :: cast(s32) 19;
boxed :: ($T: Type, $$x: T = N) -> T #modify {
    if x != s32 return false;
    T = int;
    return true;
} { return x; }
read :: ($T: Type, $$x: T = input) -> T #modify {
    if x != s32 return false;
    T = int;
    return true;
} {
    #if is_constant(x) return -1;
    return x;
}
probe :: () -> bool {
    input: s32 = 12;
    return read(bool) == 7 && read(x = input, T = bool) == 12
        && read(int) == 7 && read(int, input) == 12
        && boxed(Any) == 19 && boxed(Any, N) == 19;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "modify-runtime-auto-fallback",
        r#"
pick :: ($T: Type, $$x: T) -> int #modify { T = int; return true; } { return x; }
pick :: (tag: Type, x: Any) -> int { return -1; }
probe :: () -> bool {
    n: int = 12;
    flag := true;
    return pick(bool, n) == 12 && pick(bool, flag) == -1 && pick(bool, 12) == -1;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "modify-runtime-auto-invalid-actual",
        r#"
read :: ($T: Type, $$x: T) #modify { T = bool; return true; } {}
main :: () { n: int = 7; read(string, n); }
"#,
        &[],
        Some("argument 2 cannot convert from `s64` to `bool`"),
    );
    qualify(
        "modify-runtime-auto-invalid-default",
        r#"
input: int = 7;
read :: ($T: Type, $$x: T = input) #modify { T = bool; return true; } {}
main :: () { read(string); }
"#,
        &[],
        Some("cannot convert `s64` to `bool`"),
    );
}

#[test]
fn runtime_defaults_resume_without_repeating_static_effects() {
    qualify(
        "default-inferred-identity",
        r#"
calls: int;
tick :: (n: int) -> int { calls += 1; return n; }
// The field belongs to the inferred type. The runtime default itself
// runs in the selected signature; an automatic input folds before it.
runtime :: ($n: int, x: $T = (struct { v := #run tick(n); w: int; }).{w = #run tick(n+2)}) -> int
#modify { n += 10; return true; } { return x.v * 10 + x.w; }
automatic :: ($n: int, arg: int, $$x: $T = (struct { v := #run tick(n); w: int; }).{w = arg + (#run tick(n+2))}) -> int
#modify { n += 10; return true; } { return x.v * 10 + x.w; }
captured :: ($x: $T = 5) -> T { return x; }
probe :: () -> bool {
    return runtime(1) == 23 && runtime(1) == 23 && automatic(1,2) == 15 &&
        automatic(1,7) == 20 && captured() == 5 && type_of(captured()) == type_of(captured(5));
}
#assert #run (probe() && calls == 4);
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "default-auto-mixed",
        r#"
count: int;
tick :: () -> s32 { count += 1; return 8; }
f :: (x: s32, $$m: s32 = x + (#run tick())) -> s32 { return m; }
probe :: () -> bool { return f(1) == 9 && f(2) == 10 && count == 1; }
#assert #run probe();
main :: () -> s32 { return f(1) - 9; }
"#,
        &[],
        None,
    );
    qualify(
        "default-auto-mixed-modify",
        r#"
count: int;
tick :: () -> s32 { count += 1; return 8; }
f :: (x: s32, $$m: s32 = x + (#run tick())) -> s32 #modify { return true; } { return m; }
probe :: () -> bool { return f(1) == 9 && f(2) == 10 && count == 1; }
#assert #run probe();
main :: () -> s32 { return f(1) - 9; }
"#,
        &[],
        None,
    );
    qualify(
        "default-auto-stage",
        r#"
f :: ($$flag: bool = #compile_time) -> int { if is_constant(flag) return 7; if flag return 1; return 0; }
#assert #run f() == 1;
main :: () -> s32 { return cast(s32) f(); }
"#,
        &[],
        None,
    );
}

#[test]
fn static_arguments_pull_only_their_pending_type_evidence() {
    qualify(
        "default-static-owner",
        r#"
f :: ($$x: T = 1, z: $U = #run (cast(s32) x + 3), y: $T = cast(u8) 2, p: U = 0) -> s32 {
    #assert T == u8;
    #assert U == s32;
    return cast(s32) x + cast(s32) y + z + p;
}
probe :: () -> s32 { return f() + f(p=xx 4) + f(x=xx 1, p=xx 4); }
#assert #run probe() == 29;
main :: () -> s32 { return probe() - 29; }
"#,
        &[],
        None,
    );
    qualify(
        "default-static-callback",
        r#"
read :: (a: $A) -> u8 { return cast(u8) (a + 2); }
f :: ($$x: T = 1, $op: (A) -> $T = read, a: $A = cast(s32) 5) -> T {
    #assert A == s32;
    #assert T == u8;
    return x + op(a);
}
#assert #run f() == 8;
#assert #run f(op=read) == 8;
#assert #run f(op=(n) => cast(u8) (n + 2)) == 8;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "default-static-baked-group",
        r#"
read_pair :: ($bias: s32, $$seed: T = 1, blocker: $B = #run (cast(s32) seed + 3), left, right: $T = cast(u8) 2) -> s32 {
    return bias + cast(s32) seed + blocker + cast(s32) left * 10 + cast(s32) right;
}
shifted :: #bake_arguments read_pair(bias=7);
#assert #run shifted(left=xx 3) == 44;
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn partial_callbacks_supply_evidence_before_consuming_other_defaults() {
    qualify(
        "callback-evidence-direction",
        r#"
known :: (n: s32) -> int { return 1; }
sink :: (n: $X) -> int { return 2; }
f :: ($op: (A) -> int = known, a: $A = xx 0, cb: (A) -> int) -> int {
    #assert A == s32;
    return op(a) + cb(a);
}
#assert #run f(cb=sink) == 3;
#assert #run f(cb=sink, a=cast(s32) 0) == 3;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "callback-deferred-observers",
        r#"
f :: ($$x: T = 1, y: $T = xx 0, z: $A = #run (cast(s32) x + 3), cb: (A) -> T, op: (s32) -> T) -> int {
    #assert A == s32;
    #assert T == u8;
    return cast(int) cb(z) + cast(int) op(1);
}
#assert #run f(cb=(n) => cast(u8) n, op=(n) => cast(u8) n) == 5;
#assert #run f(op=(n) => cast(u8) n, cb=(n) => cast(u8) n) == 5;
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn omitted_callback_literals_supply_evidence_after_their_inputs() {
    qualify(
        "callback-literal-defaults",
        r#"
read :: (op: (A) -> $T = (n) => cast(u8) n, v: $A = cast(s32) 3) -> T {
    #assert A == s32;
    return op(v);
}
auto_read :: ($$op: (int) -> $T = (n) => n + 4) -> T { return op(3); }
typed :: ($$op: (int) -> $T = (n: int) -> bool { return n == 3; }) -> T { return op(3); }
plain :: (op: $T = () -> int { return 11; }) -> int { return op(); }
Callback :: #type (int) -> int;
hooked :: (op: $T = (n) => n + 1) -> int #modify {
    T = Callback;
    return true;
} { return op(4); }
#assert type_of(read()) == u8;
#assert #run read() == 3;
#assert #run read(op = (n) => n == 3);
#assert #run auto_read() == 7;
#assert #run typed();
#assert #run plain() == 11;
#assert #run hooked() == 5;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "detached-default-needs-context",
        "f :: (op: $T = (x) => x) {} main :: () { f(); }",
        &[],
        Some("missing binding for $T"),
    );
}

#[test]
fn forward_callback_sees_converted_intervening_constants() {
    qualify(
        "callback-forward-static-prefix",
        r#"
width :: (n: u8) -> int { return cast(int) n; }
bytes :: (x: int, $length: int) -> [length]u8 {
    a: [length]u8;
    a[0] = cast(u8) x;
    return a;
}
get :: ($a: *T = null, $n: u8 = 5, $op: (int) -> $T = (x) => bytes(x, #run width(n))) -> int {
    result := op(3);
    return size_of(type_of(result));
}
#assert #run get() == 5;
#assert #run get(n = 7) == 7;
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn current_callback_result_precedes_a_later_owner_default() {
    qualify(
        "current-callback-result",
        r#"
read :: (a: $X) -> u8 { return cast(u8) a; }
f :: ($op: (A) -> T = read, a: $A = cast(s32) 2, z: $T = 1) -> T {
    #assert A == s32;
    #assert T == u8;
    return op(a);
}
#assert #run f() == 2;
#assert #run f(op=read) == 2;
#assert #run f(op=read, a=cast(s32) 2) == 2;
#assert #run f(op=read, z=cast(u8) 1) == 2;
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn contextual_arrow_result_waits_for_an_independent_provider() {
    let declaration = r#"
f :: ($$x: T = 1, y: $T = xx 0, cb: (s32) -> T, op: (s32) -> T) -> T {
    #assert T == u8;
    return x + cb(2) + op(3);
}
main :: () {}
"#;
    qualify(
        "arrow-result-evidence",
        &format!(
            "{declaration}\n\
             #assert #run f(cb=(n) => xx n, op=(n) => cast(u8) n) == 6;\n\
             #assert #run f(op=(n) => cast(u8) n, cb=(n) => xx n) == 6;\n\
             #assert #run f(cb=(n:$U) => xx n, op=(n:$V) => cast(u8) n) == 6;\n\
             #assert #run f(op=(n:$V) => cast(u8) n, cb=(n:$U) => xx n) == 6;"
        ),
        &[],
        None,
    );
    qualify(
        "arrow-result-body-error",
        &format!(
            "{declaration}\n\
             #assert #run f(cb=(n) => xx missing, op=(n) => cast(u8) n) == 6;"
        ),
        &[],
        Some("undeclared name missing"),
    );
}

#[test]
fn written_callback_signatures_settle_open_references_before_literal_fallback() {
    qualify(
        "callback-reference-evidence",
        r#"
pick :: (n: $T, cb: (int) -> T) -> T { return n; }
invoke :: (n: $T, cb: #type (int) -> T #no_context) -> T { return cb(41) + n; }
known :: (x: int) -> u8 { return cast(u8) x; }
probe :: () -> bool {
    #assert type_of(pick(1, known)) == u8;
    #assert type_of(pick(1, (x: int) -> u8 { return cast(u8) x; })) == u8;
    #assert type_of(pick(1, (x) => cast(u8) x)) == int;
    result := invoke(cb = (x: int) -> u8 { return cast(u8) x; }, n = 1);
    #assert type_of(result) == u8;
    return result == 42;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "callback-reference-typed-owner",
        r#"
pick :: (n: $T, cb: (int) -> T) -> T { return n; }
main :: () { pick(cb = (x: int) -> u8 { return cast(u8) x; }, n = cast(u16) 1); }
"#,
        &[],
        Some("cannot convert from `(s64) -> u8` to `(s64) -> u16`"),
    );
}

#[test]
fn generic_arrow_literals_take_contextual_results_but_names_do_not() {
    qualify(
        "generic-arrow-destination",
        r#"
apply :: (f: (s32) -> $R, n: R) -> R { return f(37) + n; }
probe :: () -> u8 {
    small: (s32) -> u8 = (x: $T) => xx x;
    c: #type (s32) -> u8 #c_call = (x: $T) => xx x;
    return apply((x: $U) => xx x, small(3)) + c(2);
}
#assert #run probe() == 42;
main :: () -> s32 { if probe() != 42 return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "named-arrow-no-destination",
        r#"
small :: (x: $T) => xx x;
main :: () { f: (s32) -> u8 = small; }
"#,
        &[],
        Some("xx requires an expected type"),
    );
}

#[test]
fn contextual_arrow_results_use_typed_peers_before_body_admission() {
    qualify(
        "callback-literals",
        r#"
Style :: enum_flags { A; B; }
Pair :: struct { left, right: s32; }
match :: (a:(s32)->$T, b:(s32)->T) -> bool { return a(1) == b(2); }
fields :: (a:(s32)->$T, b:(s32)->T) -> bool { return a(1).left == b(2).right; }
empty :: (a:$T, b:T) -> bool { return a.count == b.count; }
#assert #run match(a=(n)=>.A | .B, b=(n)=>Style.A | Style.B);
#assert #run match(b=(n)=>Style.A, a=(n)=>ifx n==1 then .A else .B);
#assert #run fields(a=(n)=>.{left=n}, b=(n)=>Pair.{right=n-1});
#assert #run empty(.[], s32.[]);
same :: (x:$T, y:T) -> bool { return x==y; }
fixed :: #bake_arguments same(x=xx 3, y=cast(u8)3);
probe :: (n:s32) -> bool {
    arr := ifx n==1 then .[.A,.B] else Style.[Style.B,Style.A];
    return fixed() && arr[0]==Style.A && same(ifx n==1 then .A else xx n, Style.A)
        && same(ifx n==1 then .B, Style.B) && same((xx n) | cast(u8)2, cast(u8)3);
}
#assert #run probe(1);
main :: () -> s32 { if !probe(1) return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "callback-missing-member",
        r#"
Style :: enum { A; B; }
f :: (a:(s32)->$T, b:(s32)->T) -> bool { return a(1) == b(2); }
#assert #run f(a=(n)=>.MISSING, b=(n)=>Style.A);
main :: () {}
"#,
        &[],
        Some("unknown enum member MISSING"),
    );
}

#[test]
fn callback_projection_constraints_wait_for_their_owner() {
    let declarations = r#"
Node :: struct (Item: Type) { data: Item; }
get :: (x: $X/Node, p: (X.Item) -> $Y) -> u8 { return x.data; }
inner :: (n:u8) -> s32 { return 1; }
read :: (n:s32)->u8 { return 7; }
f :: ($op: (A, (u8) -> s32) -> u8 = get, a: $A = make()) -> u8 { return op(a,inner); }
g :: ($op: ($U) -> A.Item = read, a: $A = make()) -> u8 { return op(1); }
h :: (op: (s32) -> A.Item, a: $A = make()) -> u8 { return op(1); }
"#;
    qualify(
        "projected-callback-owner",
        &format!(
            r#"{declarations}
make :: () -> Node(u8) {{ return .{{7}}; }}
probe :: () -> s32 {{ return f() + g() + g(read) + h(read); }}
#assert #run probe() == 28;
main :: () -> s32 {{ return probe() - 28; }}
"#
        ),
        &[],
        None,
    );
    qualify(
        "projected-callback-mismatch",
        &format!(
            r#"{declarations}
make :: () -> Node(s32) {{ return .{{7}}; }}
main :: () {{ v := f(); }}
"#
        ),
        &[],
        Some("incompatible callback parameter or result type"),
    );
}

#[test]
fn deferred_callbacks_wake_their_consumers_not_just_static_formals() {
    qualify(
        "callback-evidence-chain",
        r#"
chain :: (left: $A=xx 0, right: $B=xx 0, third: $C=xx 0, a:(B)->A, b:(C)->B, c:(int)->C) -> int {
    #assert A == u32 && B == u16 && C == u8;
    return cast(int) a(b(c(1)));
}
sink :: (n: $X) -> int { return 7; }
combine :: (first: (s32) -> $T, second: (s32) -> T, early: T, take: (T) -> int) -> int {
    #assert T == u8;
    return cast(int) first(3) + cast(int) second(4) + take(early);
}
probe :: () -> int {
    return chain(a=(x) => cast(u32) x+1, b=(y) => cast(u16) y+1, c=(z) => cast(u8) z)
         + combine(early=xx 9, take=sink, first=(n) => (xx n), second=(n) => cast(u8) n)
         + combine(second=(n) => cast(u8) n, first=(n) => xx n, take=sink, early=xx 9);
}
#assert #run probe() == 31;
main :: () -> s32 { return cast(s32) probe() - 31; }
"#,
        &[],
        None,
    );
}

#[test]
fn modify_trials_rank_defaults_only_once() {
    qualify(
        "default-count-after-modify",
        r#"
f :: (a:s32=1) -> int #modify {return true;} {return 1;}
f :: (a:s16=1, b:s16=2) -> int {return 2;}
#assert #run f() == 1;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "default-tie-after-modify",
        r#"
f :: (x:s32, a:s32=1) -> int #modify {return true;} {return 1;}
f :: (x:s32, a:s16=1) -> int {return 2;}
main :: () { n := f(1); }
"#,
        &[],
        Some("call is ambiguous between 2 overloads"),
    );
}

#[test]
fn argument_exports_follow_source_order_not_inference_or_formal_order() {
    qualify(
        "ordered-argument-exports",
        r#"
ticket :: 5;
expose :: () -> int #expand { `ticket := 12; return 3; }
consume :: (x: int, y: $T) -> int { return x * 10 + y; }
paired :: (x: T, y: $T) -> int { return x * 10 + y; }
plain :: (x: int, y: int) -> int { return x * 10 + y; }
probe :: () -> s32 {
    { n := consume(ticket, expose()); if n != 53 || ticket != 12 return 1; }
    { n := consume(expose(), ticket); if n != 42 || ticket != 12 return 2; }
    { n := paired(expose(), ticket); if n != 42 || ticket != 12 return 3; }
    { n := plain(y=ticket, x=expose()); if n != 35 || ticket != 12 return 4; }
    { n := paired(y=expose(), x=ticket); if n != 123 || ticket != 12 return 5; }
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn argument_exports_supply_later_evidence_not_earlier_static_inputs() {
    qualify(
        "lexical-evidence",
        r#"
expose :: () -> int #expand { `ticket :: 12; return 3; }
consume :: (x: int, y: $U) -> int { return x * 10 + y; }
paired :: (x: T, y: $T) -> int { return x * 10 + y; }
with_cast :: (x: T, y: $T, z: $U) -> int { return x * 10 + y + z; }
guide :: (x: $T, y: T) -> int { return x * 10 + y; }
probe :: () -> s32 {
    { n := consume(expose()+2, ticket); if n+ticket != 74 return 1; }
    { n := paired(expose(), ticket+2); if n+ticket != 56 return 2; }
    { n := with_cast(xx expose(), 1, ticket); if n+ticket != 55 return 3; }
    { n := guide(y=expose(), x=ticket); if n+ticket != 135 return 4; }
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "static-before-export",
        r#"
ticket :: 5;
expose :: () -> int #expand { `ticket :: 12; return 3; }
consume :: ($x: T, y: $T) -> int { return x * 10 + y; }
probe :: () -> s32 { n := consume(ticket, expose()); return cast(s32)(n+ticket)-65; }
#assert #run probe()==0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn argument_exports_follow_transitive_caller_lookups_but_not_quotations() {
    qualify(
        "lexical-chain",
        r#"
ticket :: 5;
receipt :: 8;
first :: () -> int #expand { `ticket :: 12; return 3; }
second :: ($x:int) -> int #expand { `stamp :: x + 1; return x; }
third :: () -> int #expand { `receipt :: `stamp + 1; return 4; }
read_ticket :: () -> int #expand { `receipt :: `ticket; return 3; }
next :: () -> int { return 7; }
install :: () -> int #expand {
    `ticket :: 12;
    `next :: () -> int #expand { `extra :: 4; return 3; }
    return 3;
}
use_installed :: ($A:Type,a:A,c:A,$n:int,$v:int) -> int #modify {return true;} #expand {return n+v;}
skip :: ($A:Type,$B:Type,$hide:bool,a:A,b:int,c:B,$n:int) -> int
    #modify {if hide A=Code; if n==5 B=Code; return true;} #expand {return n;}
take :: (a:T, b:T, c:T, $n:int, $T:Type=int) -> int { return n; }
choose :: ($T:Type, a:T, b:T, c:T, $n:int) -> int #modify {return true;} #expand {return n;}
probe_type :: (x:$T, y:$U, $n:int) -> int #modify {if U==int T=Code; return true;} #expand {return n;}
probe :: () -> s32 {
    { if take(first(), second(ticket), third(), receipt) != 14 return 1; }
    { if choose(int, first(), second(ticket), third(), receipt) != 14 return 2; }
    { if choose(Code, first(), second(ticket), third(), receipt) != 8 return 3; }
    { if probe_type(first(), read_ticket(), receipt) != 5 return 4; }
    { if use_installed(int, install(), next(), ticket, extra) != 16 return 5; }
    { if skip(int, int, true, install(), read_ticket(), next(), receipt) != 5 return 6; }
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "lexical-late-publisher",
        r#"
ticket :: 5;
provide :: () -> [2]u16 #expand { `key :: `ticket; return .[3,4]; }
select :: () -> u16 #expand { `ticket :: 9; return 5; }
relay :: () -> int #expand { `proof :: `key; return 1; }
shape :: (x: [2]u16, selected: $T, r: $R, $a: int, $b: int) -> int
#modify { return a == 9 && b == 5; } { return a*10+b; }
probe :: () -> int { return shape(provide(),select(),relay(),ticket,proof); }
#assert #run probe()==95;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "lexical-cycle",
        r#"
ticket :: 5;
receipt :: 8;
first :: () -> int #expand { `ticket :: 12; return 3; }
second :: ($x:int) -> int #expand { `receipt :: x; return x; }
choose :: ($U:Type, a:$T, b:U, $n:int) -> int
    #modify { if n==8 T=Code; return true; } #expand { return n; }
main :: () { n := choose(int, first(), second(ticket), receipt); }
"#,
        &[],
        Some("circular #modify dependency: argument 3 may read `ticket` from argument 2"),
    );
}

#[test]
fn argument_exports_distinguish_caller_depths() {
    qualify(
        "lexical-ancestor",
        r#"
proof :: 7;
provide :: () -> [2]u16 #expand { ``proof :: 5; return .[3,4]; }
read_proof :: () -> int #expand { `seen :: ``proof; return 1; }
shape :: (x: [$N]T, r: int, selected: $T, $b: int) -> int
#modify { return N == 2 && T == u16; }
{ return N*100 + cast(int) x[1]*10 + cast(int) selected + r + b; }
outer :: () -> int #expand { return shape(provide(), read_proof(), cast(u16) 5, seen); }
probe :: () -> int { return outer(); }
#assert #run probe()==251;
main :: () {}
"#,
        &[],
        None,
    );
    // The global can decide quotation only when the possible writer
    // targets a different frame from the static input.
    let preamble = r#"
proof :: 7;
provide :: () -> int #expand { ``proof :: 5; #assert false; return 1; }
choose :: (x:$T, $n:int) -> int #modify { if n==7 T=Code; return true; } #expand { return n; }
"#;
    qualify(
        "lexical-distinct-depth",
        &format!(
            r#"{preamble}
outer :: () -> int #expand {{ return choose(provide(), proof); }}
probe :: () -> int {{ return outer(); }}
#assert #run probe()==7;
main :: () {{}}
"#
        ),
        &[],
        None,
    );
    qualify(
        "lexical-ancestor-cycle",
        &format!(
            r#"{preamble}
outer :: () -> int #expand {{ return choose(provide(), `proof); }}
main :: () {{ n := outer(); }}
"#
        ),
        &[],
        Some("circular #modify dependency: argument 2 may read `proof` from argument 1"),
    );
}

#[test]
fn argument_exports_precede_forward_type_and_hook_flag_lookups() {
    qualify(
        "lexical-prefix",
        r#"
hide :: false;
Kind :: int;
receipt :: 8;
first :: () -> int #expand { `hide :: true; `Kind :: Code; return 3; }
second :: () -> int #expand { `receipt :: 23; return 4; }
take :: ($A:Type,a:A,b:T,$n:int,$T:Type) -> int #expand { return n; }
guarded :: ($A:Type,a:A,b:$T,$n:int,$q:bool) -> int
    #modify { if q { if n!=8 return false; T=Code; } return true; } #expand { return n; }
probe :: () -> s32 {
    { if take(int,first(),second(),receipt,Kind)!=8 return 1; }
    { if guarded(int,first(),second(),receipt,hide)!=8 return 2; }
    { if guarded(Code,first(),second(),receipt,hide)!=23 return 3; }
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 {return probe();}
"#,
        &[],
        None,
    );
}

#[test]
fn forward_type_peers_see_intervening_publications() {
    qualify(
        "peer-after-shadow",
        r#"
Kind :: int;
receipt :: 8;
publish :: () -> int #expand { `receipt :: 23; #assert false; return 4; }
install :: () -> int #expand { `Kind :: Code; return 3; }
take :: (x: T, y: int, $n: int, $T: Type) -> int #expand { return n; }
probe :: () -> int { return take(publish(), install(), receipt, Kind); }
#assert #run probe() == 8;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "peer-before-and-after-shadow",
        r#"
Kind :: Code;
receipt :: 8;
publish :: () -> int #expand { `receipt :: 23; return 4; }
install :: () -> int #expand { `Kind :: int; return 3; }
take :: (x: T, y: int, $n: int, $T: Type) -> int #expand { return n; }
probe :: () -> s32 {
    { if take(publish(), install(), receipt, Kind) != 23 return 1; }
    { if take(x=publish(), T=Kind, y=install(), n=receipt) != 8 return 2; }
    return 0;
}
#assert #run probe() == 0;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "structural-observer-read",
        r#"
publish :: () -> u16 #expand { `row :: u16.[3, 4]; return 5; }
take :: (x: T, y: []T, $T: Type) -> int { return y[0]; }
probe :: () -> int { return take(publish(), row, u16); }
#assert #run probe() == 3;
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn forward_type_peers_use_the_callee_installed_by_an_intervening_expansion() {
    let prefix = r#"
Kind :: int;
receipt :: 8;
publish :: () -> int #expand { `receipt :: 23; #assert false; return 4; }
make :: (label: string) -> int { return 0; }
take :: (x: T, y: int, z: int, $n: int, $T: Type) -> int #expand {
    #assert T == Code && n == 8;
    return n;
}
main :: () { result := take(publish(), install(), make(), receipt, Kind); }
"#;
    for (name, read, error) in [
        ("installed-writer", "", None),
        (
            "installed-reader",
            "if `receipt == 8 {}",
            Some("circular type dependency"),
        ),
    ] {
        let install = format!(
            "install :: () -> int #expand {{ `make :: () -> int #expand {{ {read} `Kind :: Code; return 2; }} return 3; }}"
        );
        qualify(name, &format!("{prefix}{install}"), &[], error);
    }
}

#[test]
fn shared_type_peers_cross_independent_qualified_calls() {
    qualify(
        "qualified-peer-batch",
        r#"
Kind :: Code;
a :: 7;
b :: 8;
first :: () -> int #expand { `a :: 2; return 0; }
second :: () -> int #expand { `b :: 3; return 0; }
S :: struct {
    ordinary :: () -> int { return 1; }
    stamp :: () -> int #expand { `extra :: 4; return 0; }
    install :: () -> int #expand { `Kind :: int; return 0; }
}
take :: (x:T, y:T, z:int, w:int, k:int, $m:int, $n:int, $T:Type) -> int #expand {
    return m*10+n+z;
}
probe :: () -> int {
    return take(first(),second(),S.ordinary(),S.stamp(),S.install(),a,b,Kind) + extra;
}
#assert #run probe() == 28;
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "qualified-peer-cycle",
        r#"
S :: struct { install :: () -> int #expand { `Kind :: ifx `receipt == 8 then int else Code; return 2; } }
Kind :: int;
receipt :: 8;
publish :: () -> int #expand { `receipt :: 23; #assert false; return 4; }
take :: (x:T, y:int, $n:int, $T:Type) -> int #expand { return n+y; }
probe :: () -> int { return take(publish(), S.install(), receipt, Kind); }
#assert #run probe() > 0;
main :: () {}
"#,
        &[],
        Some("circular type dependency"),
    );
}

#[test]
fn argument_exports_do_not_activate_quoted_expansions() {
    qualify(
        "quoted-expansion",
        r#"
trace: int;
tick :: () -> int { trace+=1; return 3; }
expose :: () -> int #expand { `ticket :: 12; return #run tick(); }
keep :: (x:T, y:$T) -> int #expand { return 7; }
rewrite :: (x:$T) -> int #modify { T=Code; return true; } #expand { return 9; }
give :: () -> Code { return #code 42; }
probe :: () -> s32 {
    if keep(missing(), #code 42) != 7 return 1;
    if keep(missing(), give()) != 7 return 2;
    if rewrite(expose()) != 9 return 3;
    if trace != 0 return 4;
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn argument_exports_wait_for_typed_evidence_before_treating_syntax_as_values() {
    qualify(
        "literal-before-quotation",
        r#"
ticket :: 5;
expose :: () -> int #expand { `ticket :: 12; #assert false; return 3; }
keep :: (a, b: $T, c: T, $n: int) -> int #expand { return n; }
omitted :: (seed: $T = #code 1, a: T = #code 2, b: T = #code 3) -> int #expand { return 7; }
probe :: () -> bool {
    if keep(c=expose(), b=#code 42, a=1, n=ticket) != 5 return false;
    if keep(a=1, b=#code 42, c=missing(), n=ticket) != 5 return false;
    if keep(c=missing(), a=1, b=#code 42, n=ticket) != 5 return false;
    return omitted(b=missing(), a=cast(s32) 1) == 7;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn modify_output_only_quotations_are_not_inputs() {
    qualify(
        "output-quotation",
        r#"
rows: int;
reads: int;
work: int;
produce :: () -> int { work += 1; return 3; }
real :: ($value: int) -> int #modify { work += 2; return true; } {return value;}
keep :: (x: $T, $row: int) -> int #modify { rows += 1; T = Code; return rows < 3; } #expand {return row;}
watch :: (x: $T) -> int #modify {
    if T == bool reads += 10; else reads += 1;
    T=Code;
    return true;
} #expand {return 1;}
pack :: (xs: ..$T) -> int #modify {T=Code; return true;} #expand {return 1;}
width :: (x:$T, $n:int=size_of(T)) -> int #modify {T=Code; return true;} #expand {return n;}
probe :: () -> int {
    sum := keep(3,3) + keep(true,3) + keep(missing(),3) + keep(real(#run produce()),4);
    sum += watch(1) + watch(true) + watch(9);
    sum += pack() + pack(missing(), true);
    sum += width(cast(u16) 3) + width(true) + width(missing(), 2);
    return sum;
}
verify :: () -> bool { return probe() == 23 && rows == 2 && reads == 11 && work == 0; }
#assert #run verify();
main :: () -> s32 { return cast(s32) probe()-23; }
"#,
        &[],
        None,
    );
    qualify(
        "output-quotation-rejection",
        r#"
choose :: (x:$T) -> int #modify { T=Code; return false, "declined quotation"; } #expand {return 1;}
main :: () { n := choose(missing()); }
"#,
        &[],
        Some("Error: declined quotation"),
    );
}

#[test]
fn modify_circular_quotation_reports_both_inputs_and_can_be_made_explicit() {
    let preamble = r#"
ticket :: 5;
expose :: () -> int #expand { `ticket :: 12; return 3; }
"#;
    for (name, operand, test) in [
        ("two-answers", "expose()", 5),
        ("no-answer", "xx expose()", 12),
    ] {
        let source = format!(
            r#"{preamble}
choose :: (x:$T, $n:int) -> int #modify {{ T=int; if n=={test} T=Code; return true; }} #expand {{return n;}}
main :: () {{ n := choose({operand}, ticket); }}
"#
        );
        let dir = cli::program(name, &source, &[]);
        let output = cli::command(&dir, &["check", "main.jai", "-no_color"])
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success()
                && err.matches(": Error:").count() == 1
                && err.contains(
                    "circular #modify dependency: argument 2 may read `ticket` from argument 1"
                )
                && err.contains("#modify needs `n`")
                && err.contains("before the call")
                && err.contains("#code"),
            "{err}"
        );
    }
    qualify(
        "quotation-rejection",
        &format!(
            r#"{preamble}
hide :: true;
choose :: (x:$T, $flag:bool, $n:int) -> int #modify {{
    if flag T=Code;
    if n!=5 return false, "published a quotation";
    return false, "rejected with outer ticket";
}} #expand {{return n;}}
main :: () {{ n := choose(expose(), hide, ticket); }}
"#
        ),
        &[],
        Some("Error: rejected with outer ticket"),
    );
    qualify(
        "quotation-disputed-rejection",
        &format!(
            r#"{preamble}
choose :: (x:$T, $n:int) -> int #modify {{
    if n==5 {{ T=Code; return false; }}
    return false;
}} #expand {{return n;}}
main :: () {{ n := choose(expose(), ticket); }}
"#
        ),
        &[],
        Some("circular #modify dependency: argument 2 may read `ticket` from argument 1"),
    );
    qualify(
        "quotation-input",
        r#"
active :: false;
ticket :: 5;
expose :: () -> int #expand { `active :: true; `ticket :: 12; return 3; }
choose :: (x:$T, $flag:bool, $n:int) -> int #modify { if flag T=Code; return true; } #expand {return n;}
main :: () { n := choose(expose(), active, ticket); }
"#,
        &[],
        Some("circular #modify dependency: argument 2 may read `active` from argument 1"),
    );
    qualify(
        "quotation-scope",
        &format!(
            r#"{preamble}
choose :: (x:$T, $n:int) -> int #modify {{ if n==5 T=Code; return true; }} #expand {{return n;}}
active :: (x:$T, $n:int) -> int #modify {{ T=int; return true; }} #expand {{return n;}}
probe :: () -> s32 {{
    {{ base :: ticket; n:=choose(expose(),base); if n+ticket!=10 return 1; }}
    {{ n:=choose(#code expose(),ticket); if n+ticket!=10 return 2; }}
    {{ n:=active(xx expose(),ticket); if n+ticket!=24 return 3; }}
    return 0;
}}
#assert #run probe()==0;
main :: () -> s32 {{return probe();}}
"#
        ),
        &[],
        None,
    );
}

#[test]
fn empty_calls_do_not_activate_dominated_generic_defaults() {
    qualify(
        "empty-overload-defaults",
        r#"
M :: #import,file "functions.jai";
#assert #run M.probe();
main :: () {}
"#,
        &[(
            "functions.jai",
            r#"
trace: int;
selected_ticks: int;
selected_tick :: () -> u8 { selected_ticks += 1; return 3; }
tick :: () -> u8 { trace = trace * 10 + 1; return 9; }
measure :: () -> int { trace = trace * 10 + 2; return 3; }
f :: ($$x: T = #run tick(), y: $T = cast(u8) 2) -> int { return 7; }
f :: (a: [#run measure()]s32 = .[1,2,3]) -> int { return 5; }
g :: (a: ..int) -> int { return 5; }
g :: ($$x: u8 = #run tick()) -> int { return 7; }
prefer :: ($$x: u8 = #run tick()) -> int { return 7; }
prefer :: () -> int #modify { return true; } { return 5; }
h :: () -> int #modify { return false; } { return 5; }
h :: ($$x: u8 = #run selected_tick()) -> int { return 7; }
probe :: () -> bool {
    selected :: #procedure_of_call g();
    return f() == 5 && selected() == 5 && g() == 5 && prefer() == 5 && trace == 2
        && h() == 7 && selected_ticks == 1;
}
"#,
        )],
        None,
    );
}

#[test]
fn omitted_binder_infers_in_declaration_scope_without_running_the_default() {
    qualify(
        "default-type-scope",
        r#"
count: int;
value :: () -> u8 { count += 1; return 43; }
pick :: (x: $T = value()) -> T { return x; }
probe :: () -> s32 {
    value :: 5;
    x := pick();
    if type_of(x) != u8 || x != 43 || count != 1 return 1;
    y := pick(x = true);
    if type_of(y) != bool || !y || count != 1 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "default-type-cycle",
        r#"#import,file "default.jai"; main :: () { pick(); }"#,
        &[("default.jai", "pick :: (x: $T = pick()) -> T { return x; }")],
        Some("cyclic default type inference"),
    );
}

#[test]
fn modify_finishes_the_signature_before_checking_contextual_actuals() {
    let declarations = r#"
convert :: (a: $T) -> T #modify { T=s64; return true; } {return a;}
second :: (a: $T, b: T) -> T #modify { T=s64; return true; } {return b;}
"#;
    qualify(
        "modify-context",
        &format!(
            "{declarations} main :: () -> s32 {{
                a: s8 = 1; b: s16 = 2; c: u32 = 3; d: s64 = 4; e: bool = true;
                if convert(a)!=1 || convert(b)!=2 || convert(c)!=3 || convert(d)!=4 return 1;
                if type_of(convert(xx e))!=s64 || convert(xx e)!=1 return 2;
                if second(a, xx 512)!=512 return 3;
                return 0;
            }}"
        ),
        &[],
        None,
    );
    qualify(
        "modify-no-implicit-bool",
        &format!("{declarations} main :: () {{ b: bool = true; convert(b); }}"),
        &[],
        Some("cannot convert from `bool` to `s64`"),
    );
    qualify(
        "modify-missing-context",
        "f :: (x: $T) #modify {return true;} {} main :: () { f(xx 1); }",
        &[],
        Some("missing binding for $T after #modify"),
    );
    qualify(
        "no-hook-context",
        "f :: (x: $T) {} main :: () { f(xx 1); }",
        &[],
        Some("cannot infer"),
    );
    qualify(
        "modify-filter-context",
        r#"
f :: (x: $T) -> s64 #modify {return false;} {return 1;}
f :: (x: s64) -> s64 {return x;}
main :: () -> s32 { if f(xx 7)!=7 return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn inline_type_sets_filter_overloads_after_literal_inference() {
    qualify(
        "sets-select",
        r#"
Gate :: enum { TIMER; }
pick :: (x: $T/.[int, Gate]) -> T { return x; }
pick :: (x: $T/.[[]u8, string]) -> int { return x.count; }
main :: () -> s32 {
    if type_of(pick(3)) != int || pick(3) != 3 return 1;
    if type_of(pick(Gate.TIMER)) != Gate return 2;
    bytes: []u8;
    if pick(bytes) != 0 || pick("abc") != 3 return 3;
    return 0;
}
"#,
        &[],
        None,
    );
    qualify(
        "sets-overlap",
        r#"
f :: (a: $T/.[int, string]) {}
f :: (a: $U/.[bool, int]) {}
main :: () { f(3); }
"#,
        &[],
        Some("call is ambiguous"),
    );
}

#[test]
fn enum_mask_waits_for_typed_evidence_at_a_plain_reference() {
    qualify(
        "enum-mask-type-evidence",
        r#"
Access :: enum_flags u8 { READ; WRITE; }
bounded :: (x: $T/.[int, Access]) -> T { return x; }
rewritten :: (x: $T) -> T #modify { T = Access; return true; } { return x; }
Other :: enum_flags u8 { READ :: 4; WRITE :: 8; }
mask :: (value: $T = ~(.READ | .WRITE), evidence: $U) -> T
#modify { T = Access; return U == Other; } { return value; }
route :: (value: $T, evidence: T) -> s32 #modify { return T == Access; } {
    return 1000 + cast(s32) value;
}
route :: (value: $T, evidence: T) -> s32 #modify { return T == Other; } {
    return 2000 + cast(s32) value;
}
probe :: (a: $T, b: T) -> s32 {
    #if T == Access return cast(s32) a + cast(s32) b;
    else return -1;
}
verify :: (x: Access) -> s32 {
    if probe(.WRITE, x) != 3 return 1;
    if probe(~(Access.READ | .WRITE), .READ) != 253 return 2;
    if probe(x, ~(.READ | .WRITE)) != 253 return 3;
    if probe(~(.READ | .WRITE), x) != 253 return 4;
    if probe(b = x, a = ~.WRITE) != 254 return 5;
    if probe(.READ | .WRITE, x) != 4 return 6;
    if bounded(~.READ) != 254 return 7;
    if rewritten(~.WRITE) != 253 return 8;
    result := mask(evidence = Other.READ);
    if type_of(result) != Access || cast(s32) result != 252 return 9;
    if route(evidence = Access.READ, value = ~(.READ | .WRITE)) != 1252 return 10;
    if route(evidence = Other.READ, value = ~(.READ | .WRITE)) != 2243 return 11;
    return 0;
}
#assert #run verify(Access.READ) == 0;
main :: () -> s32 { return verify(Access.READ); }
"#,
        &[],
        None,
    );
}

#[test]
fn type_sets_supply_only_a_unique_enum_context_for_dot_members() {
    let declarations = r#"
Pixel :: union { value: u32; }
Shade :: enum u8 { DARK :: 235; }
Other :: enum { DARK; }
Vector :: struct { r,g,b: float; }
Colors :: Type.[Pixel, Shade, Vector];
rect :: (buffer: *Pixel, x: int, y: int, w: int, h: int, color: $T/Colors) -> T { return color; }
intersect :: (a: $T/.[Other, Shade], b: $T/.[Shade, int]) -> T { return a; }
pair :: (a: $T/.[int, Shade], b: T) {}
choose :: (a: $T/.[Shade, Other]) {}
plain :: (a: $T) {}
"#;
    qualify(
        "sets-enum",
        &format!(
            "{declarations} main :: () -> s32 {{
            p: Pixel; x := 0; y := 0;
            c := rect(*p, x, y - 2, 5, 1, .DARK);
            if type_of(c) != Shade || c != Shade.DARK return 1;
            if type_of(intersect(.DARK, .DARK)) != Shade return 2;
            return 0;
        }}"
        ),
        &[],
        None,
    );
    for (name, body, error) in [
        ("ambiguous", "choose(.DARK);", "ambiguous enum context"),
        ("unbound", "plain(.DARK);", "cannot infer"),
        (
            "unknown",
            "pair(.MISSING, .DARK);",
            "unknown enum member MISSING",
        ),
        (
            "typed",
            "n: int; pair(.DARK, n);",
            "enum member requires a nominal enum type",
        ),
    ] {
        qualify(
            &format!("sets-enum-{name}"),
            &format!("{declarations} main :: () {{ {body} }}"),
            &[],
            Some(error),
        );
    }
}

#[test]
fn type_sets_select_exact_or_unique_numeric_widening_before_modify() {
    qualify(
        "sets-widen",
        r#"
Gate :: enum { TIMER; }
get :: (x: $T/.[int, Gate]) -> T { return x; }
member :: (x: $T/.[int, u64, u32]) -> T { return x; }
Allowed :: Type.[int, s64];
filtered :: (x: $T/Allowed) -> T #modify { return T==int; } {return x;}
intersect :: (a: $T/.[int, u64], b: $T/.[int, string]) -> T {return a+b;}
main :: () -> s32 {
    i: u32 = 0xffff_ffff;
    if type_of(get(i)) != int || get(i) != 4294967295 return 1;
    if type_of(member(i)) != u32 return 2;
    if filtered(i) != 4294967295 return 3;
    if intersect(i,i) != 8589934590 return 4;
    return 0;
}
"#,
        &[],
        None,
    );
    qualify(
        "sets-ambiguous-widening",
        "f :: (x: $T/.[u64, int]) {} main :: () { x: u32; f(x); }",
        &[],
        Some("ambiguous widening to the formal's type set"),
    );
    qualify(
        "sets-bound",
        "f :: (x: $T/.[int, u32], y: T) {} main :: () { x: u32; y: int; f(x,y); }",
        &[],
        Some("cannot convert from `s64` to `u32`"),
    );
}

#[test]
fn type_sets_preserve_literal_defaults_and_rank_the_real_argument_conversion() {
    qualify(
        "sets-rank",
        r#"
scale :: (x: $T/.[s16, u16, s32, u32, s64, u64]) -> T { return x << 10; }
scale :: (x: $T/.[float32, float64]) -> T { return x * 1024.0; }
which :: (x: $T/.[s8, s16, s32, s64, float32, float64]) -> int { return 1; }
which :: (x: $U/.[u8, u16, u32, u64]) -> int { return 2; }
capacity :: #run scale(64);
main :: () -> s32 {
    i: u32 = 3;
    if which(i) != 2 return 1;
    if type_of(capacity) != s64 || capacity != 65536 return 2;
    if type_of(scale(1.0)) != float32 return 3;
    return 0;
}
"#,
        &[],
        None,
    );
}

#[test]
fn local_templates_apply_defaults_at_each_use() {
    qualify(
        "local-template",
        r#"read :: ($Outer: Type) -> bool {
    N :: 7;
    Packet :: struct(T: Type = Outer) { value: T = N; next: *Packet(T); }
    a := Packet.{};
    b: Packet(Outer);
    a.next = *b;
    return type_of(a.value) == Outer && a.next.value == N;
}
#assert #run read(u8) && read(u16);
main :: () -> s32 {
    Packet :: struct(T: Type = u8) { data: []T = .[3, 5]; }
    small := Packet.{};
    wide := Packet(u16).{};
    if type_of(small.data[1]) != u8 || type_of(wide.data[1]) != u16 return 1;
    if small.data[1] != 5 || wide.data[0] != 3 return 2;
    if !read(u8) || !read(u16) return 3;
    return 0;
}"#,
        &[],
        None,
    );
    qualify(
        "local-template-required",
        "main :: () {\n    Packet :: struct(T: Type) { x: T; }\n    p := Packet.{};\n}",
        &[],
        Some("main.jai:3,10: Error: missing template argument T"),
    );
    qualify(
        "anonymous-template",
        "main :: () {\n    p: struct(T: Type) { x: T; };\n}",
        &[],
        Some("main.jai:2,8: Error: anonymous aggregate cannot have an unbound parameter list"),
    );
}

#[test]
fn array_formals_retain_element_defaults_and_explicit_restrictions() {
    let source = r#"
Box :: struct(T: Type = int) { item: T; }
Allowed: []Type : .[int, string];
count_boxes :: (items: []Box) -> int { return items.count; }
count :: (items: []$T/Allowed) -> int { return items.count + 1; }
"#;
    qualify(
        "sets-view",
        &format!(
            "{source} main :: () -> s32 {{
            if count_boxes(.[]) != 0 || count(int.[1,2]) != 3 return 1;
            return 0;
        }}"
        ),
        &[],
        None,
    );
    qualify(
        "sets-view-reject",
        &format!("{source} main :: () {{ b: []bool; count(b); }}"),
        &[],
        Some("outside the allowed type set"),
    );
}

#[test]
fn interface_restrictions_filter_before_overload_selection() {
    qualify(
        "interface-members",
        r#"
Marked :: struct { Enabled :: true; }
Sized :: struct { amount: int; }
Key :: struct { Enabled :: true; }
Measure :: struct { amount: int = 7; }
Box :: struct { other: bool; using data: Measure; }
score :: (x: *$T/interface Sized) -> int { return x.amount; }
score :: (x: *$T/interface Marked) -> int { return 11; }
verify :: () -> s32 {
    a: Box; b: Key;
    if score(*a) != 7 || score(*b) != 11 return 1;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        &[],
        None,
    );
    for (name, fields, use_site) in [
        ("absent", "", "f(a);"),
        (
            "type",
            "amount: bool; Enabled :: true;",
            "cb: (A) = f; cb(a);",
        ),
        ("storage", "amount: int; Enabled: bool;", "f(a);"),
        (
            "marker",
            "amount: int;",
            "b :: #bake_constants f(T=A); b(a);",
        ),
    ] {
        qualify(
            &format!("interface-{name}"),
            &format!(
                r#"
Required :: struct {{ amount: int; Enabled :: true; }}
A :: struct {{ {fields} }}
f :: (x: $T/interface Required) {{}}
main :: () {{ a: A; {use_site} }}
"#
            ),
            &[],
            Some("does not satisfy interface"),
        );
    }
}

#[test]
fn nested_signature_restrictions_follow_the_enclosing_binder() {
    qualify(
        "restricted-callback-parameter",
        r#"
Required :: struct { amount: int; }
Missing :: struct {}
consume :: (cb: ($T/interface Required) -> int) {}
bad :: (value: Missing) -> int { return 0; }
main :: () { consume(bad); }
"#,
        &[],
        Some("does not satisfy interface"),
    );
    qualify(
        "restricted-callback-result",
        r#"
Required :: struct { amount: int; }
Missing :: struct {}
choose :: (value: $T, cb: (T) -> int) -> (($T/interface Required) -> int) { return cb; }
bad :: (value: Missing) -> int { return 0; }
main :: () { value: Missing; out := choose(value, bad); }
"#,
        &[],
        Some("does not satisfy interface"),
    );
    qualify(
        "matching-restricted-callback",
        r#"
Required :: struct { amount: int; }
Present :: struct { amount: int; }
consume :: (cb: ($T/interface Required) -> int) {}
good :: (value: Present) -> int { return value.amount; }
main :: () { consume(good); }
"#,
        &[],
        None,
    );
}

#[test]
fn type_sets_filter_each_source_of_specialization_evidence() {
    for (name, source) in [
        (
            "direct",
            "f :: (x: $T/.[int, string]) {} main :: () { f(true); }",
        ),
        (
            "narrow-constant",
            "f :: (x: $T/.[u8]) {} main :: () { f(cast(u32) 1); }",
        ),
        (
            "element",
            "f :: (x: []$T/.[int, string]) {} main :: () { b: []bool; f(b); }",
        ),
        (
            "element-widen",
            "f :: (x: []$T/.[int, string]) {} main :: () { b: []u32; f(b); }",
        ),
        (
            "modify-only",
            "f :: (x: $T/.[int]) #modify { T=u32; return true; } {} main :: () { f(xx 1); }",
        ),
        (
            "callback",
            "f :: (x: $T/.[int, string]) {} main :: () { cb: (bool) = f; cb(true); }",
        ),
        (
            "callback-widen",
            "f :: (x: $T/.[int, string]) {} main :: () { cb: (u32) = f; cb(1); }",
        ),
        (
            "bake",
            "Allowed :: Type.[int, string]; f :: (x: $T/Allowed) {} b :: #bake_constants f(T=bool); main :: () { b(true); }",
        ),
        (
            "bake-widen",
            "Allowed :: Type.[int, string]; f :: (x: $T/Allowed) {} b :: #bake_constants f(T=u32); main :: () { b(1); }",
        ),
    ] {
        qualify(
            &format!("sets-{name}"),
            source,
            &[],
            Some("outside the allowed type set"),
        );
    }
    qualify(
        "sets-not-a-type",
        "f :: (x: $T/.[int, 1]) {} main :: () { f(3); }",
        &[],
        Some("cannot convert integer literal `1` to `Type`"),
    );
}

#[test]
fn modify_does_not_bypass_a_type_set_for_a_contextual_actual() {
    let declarations = r#"
Allowed :: Type.[u8];
Broader :: Type.[u8, s64];
accept :: (a: $T/Allowed) -> T #modify { T=u8; return true; } {return a;}
reject :: (a: $T/Broader, b: $T/Allowed) -> T #modify { T=s64; return true; } {return a;}
"#;
    qualify(
        "modify-context-in-set",
        &format!("{declarations} main :: () -> s32 {{ if accept(xx 7)!=7 return 1; return 0; }}"),
        &[],
        None,
    );
    qualify(
        "modify-context-outside-set",
        &format!("{declarations} main :: () {{ reject(xx 7, xx 7); }}"),
        &[],
        Some("outside the allowed type set"),
    );
}

#[test]
fn modify_produces_a_result_type_from_an_input_type() {
    qualify(
        "modify-result",
        r#"
sum :: (a: [] $T) -> $R #modify {
    R=T;
    ti := cast(*Type_Info) T;
    if ti.type == .INTEGER {
        info := cast(*Type_Info_Integer) T;
        if info.runtime_size < 4 { if info.signed R=s32; else R=u32; }
    }
    return true;
} {
    total: R = 0;
    for a total += it;
    return total;
}
main :: () -> s32 {
    small := u8.[1,4,9,16,25,36,49,64,81];
    signed := s8.[-5,1];
    if type_of(sum(small))!=u32 || sum(small)!=285 return 1;
    if type_of(sum(signed))!=s32 || sum(signed)!=-4 return 2;
    return 0;
}
"#,
        &[],
        None,
    );
    qualify(
        "modify-missing-result",
        "f :: () -> $R #modify {return true;} {return 1;} main :: () { f(); }",
        &[],
        Some("missing binding for $R after #modify"),
    );
}

#[test]
fn qualified_encoder_alias_uses_the_targets_default() {
    qualify(
        "alias",
        r#"Encoder :: #import "Base64_Encode";
main :: () -> s32 { if Encoder.base64_encode("f") != "Zg==" return 1; return 0; }"#,
        &[],
        None,
    );
}

#[test]
fn program_parameter_imports_share_one_qualified_setting() {
    qualify(
        "parameter-default",
        r#"M :: #import,file "M.jai"; main :: () -> s32 { if M.VALUE!=17 return 1; return 0; }"#,
        &[(
            "M.jai",
            "#scope_file; base :: 17; #scope_export; #module_parameters()(VALUE := base);",
        )],
        None,
    );
    qualify(
        "getrect",
        r#"
Basic :: #import "Basic";
Types :: struct {Window_Type :: int; Font :: int; Font_Effects :: int; Texture :: int;}
GR :: #import "GetRect"(Type_Indicator = Types);
Same :: #import "GetRect"()(Type_Indicator=Types);
main :: () -> s32 {
    r: Same.Rect = GR.get_rect(0,0,20,20);
    if Basic.MEMORY_DEBUGGER || r.w != 20 return 1;
    return 0;
}"#,
        &[],
        None,
    );
}

#[test]
fn shared_intro_sort_accepts_keys_and_comparisons_through_both_imports() {
    qualify(
        "sort-imports",
        r#"
#import "Basic";
#import "Sort";
#import "IntroSort";
#import "String";
S :: #import "Sort";
main :: () -> s32 {
    names: [..]string;
    defer array_free(names);
    array_add(*names, "pear");
    array_add(*names, "apple");
    intro_sort(names, compare_strings);
    if names[0] != "apple" return 1;
    view := S.intro_sort(names, comparator = (s: string) -> int { return s.count; });
    if view.data != names.data || names[0] != "pear" return 2;
    S.intro_sort(names, callback = (a, b) => b.count - a.count);
    if names[0] != "apple" return 3;
    return 0;
}"#,
        &[],
        None,
    );
}

#[test]
fn introsort_forwards_a_template_until_its_concrete_invocation() {
    qualify(
        "intro",
        r#"
Sort :: #import "IntroSort";
Rec :: struct {index:int;}
main :: () -> s32 {
    rows:[2]Rec; rows[0].index=99; rows[1].index=15;
    Sort.intro_sort(rows,(a:$T,b:T)->int {return a.index-b.index;});
    if rows[0].index!=15 || rows[1].index!=99 return 1;
    Sort.intro_sort(rows,(a:$T,b:T)->int {return b.index-a.index;});
    if rows[0].index!=99 return 2;
    return 0;
}"#,
        &[],
        None,
    );
}

#[test]
fn constant_callback_and_its_inferred_type_reach_the_nested_body() {
    qualify(
        "callback-nested",
        r#"
apply :: ($callback: (param: $T), data: T) {
    entry :: (arg: T) { inline callback(arg); }
    entry(data);
}
exercise :: () -> s32 {
    State :: struct { x: s32; }
    increment :: (s: *State) { s.x += 1; }
    double :: (s: *State) { s.x *= 2; }
    s: State; s.x = 2;
    apply(increment, *s);
    apply(double, *s);
    return s.x;
}
#assert #run exercise() == 6;
main :: () -> s32 { return exercise() - 6; }
"#,
        &[],
        None,
    );
    qualify(
        "callback-nonconstant",
        r#"
apply :: ($callback: (param: $T), data: T) { callback(data); }
caller :: (f: (s32)) { apply(f, 1); }
main :: () {}
"#,
        &[],
        Some("compile-time parameter requires a constant"),
    );
    qualify(
        "callback-conflict",
        r#"
apply :: ($callback: (param: $T), data: T) { callback(data); }
f :: (n: s32) {}
main :: () { apply(f, "bad"); }
"#,
        &[],
        Some("argument 2 cannot convert from `string` to `s32`"),
    );
}

#[test]
fn callback_default_and_call_supply_each_others_missing_types() {
    qualify(
        "callback-default-forwarded",
        r#"
width :: (ctx: *void, left: *$A, right: *$B) -> int { return size_of(A) * 10 + size_of(B); }
offset :: (ctx: *int, left: *u8, right: *u32) -> int { return ctx.* + left.* + right.*; }
probe :: inline (items: []$T, key: $V, $op: (*$D, *V, *T) -> int = width, data: *D = null) -> int {
    return probe(items, *key, op, data);
}
probe :: (items: []$T, key: $V, $op: (*$D, V, *T) -> int, data: *D = null) -> int {
    return op(data, key, *items[0]);
}
exercise :: () -> s32 {
    width :: false;
    wide := u32.[5];
    narrow := u8.[9];
    seed: int = 2;
    if probe(wide, cast(u8) 1) != 14 return 1;
    if probe(narrow, cast(u16) 1) != 21 return 2;
    if probe(wide, cast(u8) 1, offset, *seed) != 8 return 3;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#,
        &[],
        None,
    );
    qualify(
        "callback-template",
        r#"
fallback :: (data: *void, x: *$U) -> int { return size_of(U); }
pick :: (x: $T, $op: (*$D, *T) -> int = fallback) -> int {
    #assert D == void;
    return op(null, *x);
}
fixed :: (x: $T, $op: (*void, *T) -> int = fallback) -> int { return op(null, *x); }
main :: () -> s32 {
    if pick(cast(u16) 1, fallback) != 2 return 1;
    if fixed(cast(u32) 1) != 4 return 2;
    return 0;
}
"#,
        &[],
        None,
    );
    qualify(
        "callback-default-undetermined",
        r#"
fallback :: (ctx: *$X, value: *$U) -> int { return size_of(U); }
use :: (value: $T, $func: (*$D, *T) -> int = fallback, data: *D = null) -> int {
    return func(data, *value);
}
main :: () -> int { return use(cast(u16) 3); }
"#,
        &[],
        Some("expected callback signature does not determine $X"),
    );
}

#[test]
fn callback_literals_inherit_only_the_selected_abi() {
    qualify(
        "callback-literal-abi",
        r#"
C :: #type (s32) -> s32 #c_call;
Plain :: #type (s32) -> s32 #no_context;
invoke :: (f: C, tag: bool) -> s32 { return f(40); }
invoke :: (f: Plain, tag: string) -> s32 { return f(41); }
invoke :: (f: (s32) -> s32, tag: s32) -> s32 { return f(42); }
normal :: (x: s32) -> s32 { return x; }
accept :: (f: #type (x: s32, xs: ..Any) #c_call) -> bool { return false; }
accept :: (f: #type (x: s32, xs: ..s32, y: s32)) -> bool { return f != null; }
probe :: () -> s32 {
    if invoke((x: $T) -> T { return x + 2; }, true) != 42 return 1;
    if invoke((x: $T) -> T { return x + 1; }, "") != 42 return 2;
    if invoke((x: $T) -> T { return normal(x); }, 0) != 42 return 3;
    fixed: C = (x: $T) -> T #c_call { return x; };
    if fixed(42) != 42 return 4;
    if !accept((x: $T, xs: ..s32, y: T) {}) return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    for (name, literal, error) in [
        (
            "explicit",
            "(x: $T) -> T #c_call { return x; }",
            "callback signature does not match",
        ),
        ("named", "normal", "callback signature does not match"),
        (
            "context",
            "(x: $T) -> T { return normal(x); }",
            "this call requires an active Context",
        ),
    ] {
        qualify(
            &format!("callback-abi-{name}"),
            &format!(
                r#"
normal :: (x: $T) -> T {{ return x; }}
use :: (f: #type (s32) -> s32 #no_context) -> s32 {{ return f(42); }}
main :: () -> s32 {{ return use({literal}); }}
"#
            ),
            &[],
            Some(error),
        );
    }
}

#[test]
fn callback_abi_trials_share_header_effects() {
    qualify(
        "callback-literal-abi-effects",
        r#"
widths: int;
hooks: int;
width :: () -> int { widths += 1; return 1; }
check :: () -> bool { hooks += 1; return true; }
choose :: (f: #type (s32, *[1]u8) -> s32 #no_context, tag: Any) -> s32 { return -1; }
choose :: (f: (s32, *[1]u8) -> s32, tag: bool) -> s32 { return f(42, null); }
normal :: (x: s32) -> s32 { return x; }
probe :: () -> s32 {
    return choose((x: $T, a: *[#run width()]u8) -> T #modify { return check(); } {
        return normal(x);
    }, true);
}
once :: () -> bool { return probe() == 42 && widths == 1 && hooks == 1; }
#assert #run once();
main :: () -> s32 { return probe() - 42; }
"#,
        &[],
        None,
    );
}

#[test]
fn arrow_specialization_keeps_the_lexical_and_call_bindings() {
    qualify(
        "arrow-bindings",
        r#"
count: int;
tick :: () -> int { count += 1; return 1; }
step :: (n: $T, $amount: int) -> int { return cast(int) n + amount; }
probe :: () -> int {
    bias :: 1;
    add :: (n: $T, $delta: int) => step(n, delta + bias) + (#run tick());
    return add(cast(u16) 38, 2) + add(cast(u16) 39, 2);
}
once :: () -> bool { return probe() == 85 && count == 1; }
#assert #run once();
apply :: (f: #type (s32) -> s32 #c_call) -> s32 { return f(40); }
widen :: (n: $T) -> int => cast(int) n;
plus_count :: (x: $T, args: ..u16) => args.count + widen(x);
main :: () -> s32 {
    if apply((x: $T) => x + 2) != 42 return 1;
    if plus_count(cast(u16) 40, 4, 5) != 42 return 2;
    return cast(s32) probe() - 85;
}
"#,
        &[],
        None,
    );
}

#[test]
fn projected_force_casts_supply_typed_mandatory_captures() {
    qualify(
        "arrow-projected-force-cast",
        r#"
BITS :: cast(u32) 0x3fc00000;
VALUE :: cast,force(float32) BITS;
calls: int;
seed :: () -> u32 { calls += 1; return BITS; }

select :: ($value: float32, $width: int = cast(int) (value * 2)) -> [width]u8
#modify {
    return value == 1.5 && width == 3;
} {
    data: [width]u8;
    return data;
}
read :: (unused: bool) => select(cast,force(float32) (#run seed()));
query :: #code (read(false));
observe :: ($T: Type) -> bool { return T == [3]u8 && calls == 1; }
#assert #run observe(query.type);

main :: () -> s32 {
    active := select(VALUE);
    projected := read(true);
    #assert type_of(active) == type_of(projected);
    return cast(s32) (projected.count - 3);
}
"#,
        &[],
        None,
    );
}

#[test]
fn projected_arrows_request_only_the_fits_that_decide_the_call() {
    qualify(
        "arrow-projected-fits",
        r#"
calls: int;
seed :: () -> u16 {calls += 1; return 7;}
other :: () -> int {calls += 100; return 42;}
word :: () -> string {calls += 1000; return "a";}

exact :: ($$a: u8, b: u8) -> int { return a + b; }
exact :: (a: u16, b: string) -> bool { return true; }
choose :: (x: u8, y: int) -> u8 {return x;}
choose :: (x: Any, y: int) -> int {return y;}
width :: (x: float64) -> int {return 1;}
width :: (x: float32) -> bool {return true;}
pack :: (x: $T, y: ..u8) -> bool {return true;}
pack :: (x: bool, y: u16) -> int {return y;}

fragment :: #code (cast(u32) (#run seed()) + 1);
read :: (p: bool) => choose(y = #run other(), x = #insert fragment);
skip :: (p: bool) => exact(ifx p then (#run seed()) else cast(u16) 2, #run word());
wide :: (p: bool) => width(-((#run seed()) + 0.5) + 1.0);
direct :: (p: bool) => pack(p, #run seed());
first :: #code (read(true));
second :: #code (skip(true));
third :: #code (wide(true));
fourth :: #code (direct(true));
observe :: ($A: Type, $B: Type, $C: Type, $D: Type) -> bool {
    return A == u8 && B == bool && C == bool && D == int && calls == 1;
}
#assert #run observe(first.type, second.type, third.type, fourth.type);
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn projected_arrows_distinguish_automatic_captures_from_runtime_aggregates() {
    qualify(
        "arrow-automatic-captures",
        r#"
calls: int;
seed :: () -> u16 {calls += 1; return 3;}
choose :: () -> bool {calls += 10; return true;}
Pair :: struct {peer, value: int;}
items :: () -> [2]Pair {calls += 100; return .[.{1,2}, .{3,4}];}
extent :: ($$n: Pair, $m: int = n.value * 10 + n.peer) -> [m]u8 {
    data: [m]u8; return data;
}
kind :: ($$n: Pair) => #ifx is_constant(n) then cast(u16) n.value else cast(u32) n.peer;
closed :: ($$n: int, step: int = #run seed()) -> int {return n + step;}
select :: ($$flag: bool) => #ifx is_constant(flag) then cast(u16) 2 else cast(u32) 3;

capture :: (x: int) => extent(Pair.{value = #run seed(), peer = ifx (#run choose()) then 1 else x});
mixed :: (x: int) => kind(Pair.{value = #run seed(), peer = ifx (#run choose()) then x else 1});
fixed :: (x: int) => closed(#run seed());
element :: (x: int) => extent(Pair.{peer = (#run items())[1].value, value = (#run items()).count});
short :: (x: bool) => select((#run choose()) || x);
first :: #code (capture(42));
second :: #code (mixed(42));
third :: #code (fixed(42));
fourth :: #code (element(42));
fifth :: #code (short(false));
observe :: ($A: Type, $B: Type, $C: Type, $D: Type, $E: Type) -> bool {
    return A == [31]u8 && B == u32 && C == int && D == [24]u8 && E == u16 && calls == 131;
}
#assert #run observe(first.type, second.type, third.type, fourth.type, fifth.type);
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn projected_arrow_defaults_use_only_the_selected_automatic_prefix() {
    qualify(
        "arrow-selected-defaults",
        r#"
calls: int;
seed :: () -> int {calls += 100; return 3;}
small :: () -> u16 {calls += 1; return 7;}
read :: ($$n: int, step: int = n) -> int {return step;}
read :: ($$n: Any, step: int = #run missing_name()) -> bool {return false;}
query :: () -> u16 #expand {return ifx is_constant(`n) then cast(u16) 7 else cast(u16) 256;}
add :: ($$n: int, $$k: int, a: u8 = #run query(), b: u8 = #run small()) -> int {
    return n * 10 + k + a + b;
}
peek :: (p: bool) => read(#run seed());
use :: (p: bool) => add(k = 2, n = 1);
first :: #code (peek(false));
second :: #code (use(false));
observe :: ($A: Type, $B: Type) -> bool {
    return A == int && B == int && use(true) == 26 && calls == 1;
}
#assert #run observe(first.type, second.type);
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn inferred_arrow_names_and_aliases_observe_one_result_type() {
    qualify(
        "arrow-result-identity",
        r#"
calls: int;
width :: () -> int { calls += 1; return 3; }
seed :: () -> u16 { calls += 10; return 42; }
make :: ($n: int, value: u16 = #run seed()) -> [n]u16 {
    data: [n]u16; data[0] = value; return data;
}
get :: (ready: bool) => make(n = #run width());
alias :: get;
apply :: (f: (bool) -> $T) -> T { return f(true); }
query :: #code (#run apply(alias));
observe :: ($T: Type) -> bool { return T == [3]u16 && calls == 1; }
#assert #run observe(query.type);
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "arrow-global-identity",
        r#"
calls: int;
width :: () -> int { calls += 1; return 3; }
make :: ($n: int) -> [n]u8 { data: [n]u8; data[0] = 42; return data; }
slot := (ready: bool) => make(n = #run width());
query :: #code (slot(true));
observe :: ($T: Type) -> bool {
    row: T = slot(true);
    return row[0] == 42 && calls == 1;
}
#assert #run observe(query.type);
main :: () -> s32 { if slot(true)[0] == 42 return 0; return 1; }
"#,
        &[],
        None,
    );
    qualify(
        "arrow-expansion-result",
        "get :: (x: $T) #expand => x; q :: #code (get(true)); #assert q.type == bool; main :: () {}",
        &[],
        Some("an expansion needs an explicit result type"),
    );
}

#[test]
fn named_generic_arrow_probes_share_inputs_without_activating_values() {
    qualify(
        "named-arrow-projection",
        r#"
widths, seeds, defaults: int;
width :: () -> int { widths += 1; return 3; }
seed :: () -> u8 { seeds += 1; return 37; }
fallback :: () -> u8 { defaults += 1; return 5; }
make :: ($n: int, x: u8, y: u8 = #run fallback()) -> [n]u8 {
    data: [n]u8; data[0] = x + y; return data;
}
arrow :: (flag: $T) => make(#run width(), #run seed());
apply :: (f: (bool) -> $R) -> R { return f(true); }
probe :: () -> bool {
    direct :: #code (arrow(cast(u8) 1));
    callback :: #code (#run apply(arrow));
    #assert direct.type == [3]u8 && callback.type == [3]u8;
    return widths == 2 && seeds == 0 && defaults == 0;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "named-arrow-activation",
        r#"
hits: int;
seed :: () -> int { hits += 1; return 42; }
read :: (x: int = #run seed()) -> int { return x; }
arrow :: (flag: $T) => read();
apply :: (f: (bool) -> $R) -> R { return f(true); }
probe :: () -> bool {
    callback :: #code (#run apply(arrow));
    #assert callback.type == int;
    return apply(arrow) == 42 && arrow(true) == 42 && hits == 1;
}
#assert #run probe();
main :: () -> s32 { return cast(s32) apply(arrow) - 42; }
"#,
        &[],
        None,
    );
}

#[test]
fn named_arrows_specialize_before_callback_result_matching() {
    qualify(
        "named-arrow-positive",
        r#"
match :: (v: u8) -> bool { return v == 42; }
match :: (v: u16) -> bool { return v == 300; }
apply :: (f: (u8) -> bool) -> bool { return f(42) && !f(41); }
apply :: (f: (u8) -> int) -> bool { return false; }
map :: (f: ($T) -> $R, x: T) -> R { return f(x); }
main :: () -> s32 {
    same :: (b) => match(b);
    if !apply(same) return 1;
    wide: (u16) -> bool = same;
    if !wide(300) || wide(42) return 2;
    if !map(same, cast(u8) 42) return 3;
    return 0;
}
"#,
        &[],
        None,
    );
    qualify(
        "named-arrow-wrong",
        r#"
main :: () {
    same :: (b) => b == 42;
    f: (u8) -> int = same;
}
"#,
        &[],
        Some("cannot convert"),
    );
    qualify(
        "named-arrow-capture",
        r#"
main :: () {
    a: u8 = 2;
    same :: (b) => b == a;
    f: (u8) -> bool = same;
}
"#,
        &[],
        Some("undeclared name a"),
    );
}

#[test]
fn one_forwarded_callback_accepts_distinct_concrete_types_and_a_typed_context() {
    qualify(
        "multi-callback",
        r#"
apply :: (f: $Procedure) -> s32 { a:u8=2; b:u32=38; return cast(s32)(f(a)+f(b)); }
typed :: (f:(u16)->int) -> int { return f(4); }
plus_one :: (x:$Item) -> int { return cast(int)x + 1; }
main :: () -> s32 { if typed(plus_one) != 5 return 1; return apply(plus_one)-42; }
"#,
        &[],
        None,
    );
}

#[test]
fn argument_exports_keep_delayed_names_in_their_original_scope() {
    qualify(
        "quote-before-shadow",
        r#"
keep :: (a:T, b:T, n:int, m:int=0, seed:$T=a) -> int #expand { return n+m; }
shadow :: () -> int #expand { `source :: 3; return 42; }
source :: #code true;
probe :: () -> int {
    return keep(a=source, n=shadow(), b=missing(), m=0);
}
helper :: (quoted: Code) -> int #expand {
    return keep(quoted, missing(), 21) + keep(b=missing(), a=quoted, n=21);
}
#assert #run probe() == 42;
main :: () -> s32 { if helper(#code 1) != 42 return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn equal_evidence_follows_declaration_order_not_named_argument_order() {
    qualify(
        "declared-evidence",
        r#"
choose :: (a, b: $T) -> T { return a; }
peers :: (seed: $T, a: T, b: T) -> T { return a; }
omitted :: (seed: $T = 1, a: T = 1, b: T = 1) -> T { return a; }
pack :: (seed: $T, items: ..T, tail: T) -> T { return items[0]; }
expose :: () -> u8 #expand { `ticket := 12; return 3; }
probe :: () -> s32 {
    wide: int = 5; small: u8 = 3;
    if type_of(choose(b=small, a=wide)) != int return 1;
    if type_of(choose(b=small, a=1)) != u8 return 2;
    if type_of(peers(1, b=small, a=wide)) != int return 3;
    if type_of(pack(1, tail=small, items=wide)) != int return 4;
    if type_of(omitted(b=small, a=wide)) != int return 5;
    n := choose(b=expose(), a=ticket);
    if n != 12 || ticket != 12 || type_of(n) != int return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    for (name, args) in [
        ("forward", "a=small, b=wide"),
        ("reverse", "b=wide, a=small"),
    ] {
        qualify(
            name,
            &format!(
                "choose :: (a, b: $T) {{}} main :: () {{ small: u8; wide: int; choose({args}); }}"
            ),
            &[],
            Some("argument `b` cannot convert from `s64` to `u8`"),
        );
    }
}

#[test]
fn type_evidence_comes_from_the_dollar_annotation_in_either_order() {
    let declarations = r#"
from_array :: (arr: [..]$T, value: T) -> T { return value; }
from_value :: (arr: [..]T, value: $T) -> T { return value; }
"#;
    qualify(
        "mirror",
        &format!(
            r#"{declarations}
choose :: (first: T, second: $T) -> T {{ return first; }}
main :: () -> s32 {{
    nums: [..]int;
    n: int = 42;
    if from_array(nums, n) != 42 || from_value(nums, n) != 42 return 1;
    if from_array(value = 42, arr = nums) != 42 return 2;
    byte: u8 = 5;
    if choose(byte, n) != 5 || type_of(choose(byte, n)) != int return 3;
    return 0;
}}"#
        ),
        &[],
        None,
    );
    for (name, error) in [
        (
            "from_array",
            "argument 2 cannot convert from `string` to `s64`",
        ),
        (
            "from_value",
            "argument 1 cannot convert from `[..]s64` to `[..]string`",
        ),
    ] {
        qualify(
            name,
            &format!(r#"{declarations} main :: () {{ nums: [..]int; {name}(nums, "bad"); }}"#),
            &[],
            Some(error),
        );
    }
    qualify(
        "value-formal",
        "f :: (x: N, $N: int) {} main :: () { f(1, 2); }",
        &[],
        Some("unknown type N"),
    );
}

#[test]
fn concrete_any_prefix_beats_inference_without_displacing_a_fixed_conversion() {
    qualify(
        "any-prefix",
        r#"
Kind :: enum { NONE; INVALID; }
report :: (code: $T, fmt: string, values: ..Any, skip := 1) -> int {
    n: s64 = xx code;
    return n + skip;
}
report :: (fmt: string, values: ..Any) -> int { return 10 + values.count; }
report :: (fmt: string, p: *u8) -> int { return 20; }
consume :: (values: ..Any) -> int { return 30; }
consume :: (code: $T, fmt: string, values: ..Any) -> int { return 40; }
choose :: (fmt: string, values: ..Any) -> int { return 50; }
choose :: (x: T, y: $T, values: ..Any) -> int { return 60; }
probe :: (arg: string) -> s32 {
    if report("%", arg) != 11 return 1;
    if report("% %", arg, arg) != 12 return 2;
    if report(Kind.INVALID, "%", arg) != 2 return 3;
    if report(cast(s32) 5, "%", arg, skip = 4) != 9 return 4;
    if report("%", "literal") != 20 return 5;
    if consume("%", arg) != 40 return 6;
    if choose("key", arg) != 60 return 7;
    return 0;
}
#assert #run probe("word") == 0;
main :: () -> s32 { return probe("word"); }
"#,
        &[],
        None,
    );
}

#[test]
fn floating_overloads_preserve_literal_precision_without_changing_defaults() {
    qualify(
        "literal-precision",
        r#"
#import "Math";
pick :: (v: float32) -> float32 { return v; }
pick :: (v: float64) -> float64 { return v; }
identity :: (v: $T) -> T { return v; }
probe :: () -> s32 {
    stored := -12582912.2;
    #assert type_of(stored) == float32;
    #assert type_of(identity(-12582912.2)) == float32;
    #assert type_of(floor(-12582912.2)) == float64;
    #assert type_of(pick(0.5)) == float32;
    #assert type_of(pick(0.1)) == float64;
    #assert type_of(pick(16777217)) == float64;
    #assert type_of(pow(stored, 0.1)) == float32;
    #assert type_of(pow(1.0, 0.1)) == float64;
    if floor(-12582912.2) != -12582913.0 return 1;
    if floor(stored) != -12582912.0 return 2;
    if floor(cast(float32) -12582912.2) != -12582912.0 return 3;
    if floor(cast(float64) -12582912.2) != -12582913.0 return 4;
    if pick(16777217) != 16777217.0 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "literal-precision-crossed",
        r#"
f :: (x: float64, y: float32) {}
f :: (x: float32, y: float64) {}
main :: () { f(0.1, 0.2); }
"#,
        &[],
        Some("call is ambiguous"),
    );
}

#[test]
fn mixed_arithmetic_preserves_its_default_width_between_equivalent_float_overloads() {
    qualify(
        "mixed-arithmetic-width",
        r#"
choose :: (value: float32) -> s32 { return 32; }
choose :: (value: float64) -> s32 { return 64; }
wide_only :: (value: float64) -> float64 { return value; }
concrete :: (value: float64) -> s32 { return 64; }
concrete :: (value: $T) -> s32 { return 0; }
probe :: (count: int, single: float32, wide: float64) -> s32 {
    natural := count / 3.0;
    #assert type_of(natural) == float32;
    if choose(count / 0.1) != 32 return 1;
    if choose(-(count / 3.0 + 1.0) * 0.25) != 32 return 2;
    if choose(count / 3.0 + single) != 32 return 3;
    if choose(count / 3.0 + wide) != 64 return 4;
    if choose(0.1) != 64 || choose(0.25) != 32 return 5;
    precise := wide_only(count / 3.0);
    if precise == cast(float64) natural || precise != wide / 3.0 return 6;
    if concrete(count / 0.1) != 64 return 7;
    return 0;
}
#assert #run probe(1, 0.5, 1.0) == 0;
main :: () -> s32 { return probe(1, 0.5, 1.0); }
"#,
        &[],
        None,
    );
}

#[test]
fn typed_float_literals_narrow_only_when_exact() {
    qualify(
        "literal-narrowing",
        r#"
pick :: (v: float32) -> float32 { return v; }
pick :: (v: float64) -> float64 { return v; }
probe :: () -> s32 {
    x: float32 = 0h3ff0_0000_0000_0000;
    z: float32 = 0h8000_0000_0000_0000;
    #assert type_of(pick(0h3ff0_0000_0000_0000)) == float64;
    if x != 1.0 return 1;
    if (cast(*u32) *z).* != 0x80000000 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    for value in ["0h3ff0000000000001", "0h7ff8000000000000", "runtime"] {
        qualify(
            "inexact-narrowing",
            &format!("main :: () {{ runtime:float64; x:float32 = {value}; }}"),
            &[],
            Some("cannot convert `float64` to `float32`"),
        );
    }
}

#[test]
fn explicit_float_bits_and_decimal_rounding_survive_specialization() {
    qualify(
        "float-bits",
        r#"
f :: (v: $T) -> T { return v; }
bits32 :: (v: float32) -> u32 { return (cast(*u32) *v).*; }
bits64 :: (v: float64) -> u64 { return (cast(*u64) *v).*; }
a :: #run f(0h7f80_1234);
b :: #run f(0h7ff0_1234_5678_9abc);
probe :: () -> s32 {
    #assert type_of(f(0h0001)) == float32;
    #assert type_of(f(0h7f80_1234)) == float32;
    #assert type_of(f(0h3ff0_0000_0000_0000)) == float64;
    if bits32(a) != 0x7f801234 return 1;
    if bits64(b) != 0x7ff0123456789abc return 2;
    if bits32(f(0hff80_0000)) != 0xff800000 return 3;
    if bits64(f(0h7ff0_0000_0000_0000)) != 0x7ff0000000000000 return 4;
    if bits32(f(0h8000_0000)) != 0x80000000 return 5;
    if bits64(f(0h8000_0000_0000_0000)) != 0x8000000000000000 return 6;
    if bits32(f(0h0001)) != 1 return 7;
    if bits32(f(1.00000005960464477539062500001)) != 0x3f800001 return 8;
    if bits32(f(3.40282356779733661637539395458142568447e38)) != 0x7f7fffff return 9;
    if bits32(f(1.0 / 0.0)) != 0x7f800000 return 10;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "decimal-overflow",
        "f :: (x: $T) {} main :: () { f(1e400); }",
        &[],
        Some("decimal floating-point literal exceeds float64 range"),
    );
}

#[test]
fn numeric_binders_choose_a_domain_for_all_untyped_arguments() {
    qualify(
        "literal-domain",
        r#"
identity :: (v: $T) -> T { return v; }
pair :: (v: $T, w: T) -> T { return w; }
wide :: (v: $T, w: T) -> T #modify { return T == u64 || T == float64; } { return w; }
omitted :: (v: $T = 0xffff_ffff_ffff_ffff) -> T { return v; }
probe :: () -> s32 {
    #assert type_of(identity(1)) == s64;
    #assert type_of(identity(cast(s8) -37)) == s8;
    #assert type_of(identity(-9223372036854775808)) == s64;
    #assert type_of(identity(9223372036854775807)) == s64;
    #assert type_of(identity(9223372036854775808)) == u64;
    #assert type_of(identity(0.1)) == float32;
    #assert type_of(identity(1e-100)) == float32;
    #assert type_of(identity(1e40)) == float64;
    #assert type_of(pair(w=0xffff_ffff_ffff_ffff, v=1)) == u64;
    #assert type_of(pair(1e40, 1.0)) == float64;
    #assert type_of(pair(1, cast(s8) 2)) == s8;
    if wide(1, 0xffff_ffff_ffff_ffff) != 0xffff_ffff_ffff_ffff return 1;
    if wide(1.0, -1e40) != -1e40 return 2;
    if omitted() != 0xffff_ffff_ffff_ffff return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "literal-conflict",
        "pair :: (v: $T, w: T) {} main :: () { pair(-1, 0xffff_ffff_ffff_ffff); }",
        &[],
        Some("outside the range of `u64`"),
    );
    qualify(
        "literal-bound",
        "pair :: (v: $T, w: T) {} main :: () { pair(1e40, cast(float32) 1); }",
        &[],
        Some("cannot convert from floating-point literal"),
    );
}

#[test]
fn literal_fallback_is_not_a_contextual_fit_after_specialization() {
    qualify(
        "literal-rank",
        r#"
M :: #import,file "M.jai";
pick :: (v: u64) -> u64 { return v; }
pick :: (v: $T) -> T { return v; }
pair :: (a: $T, b: T) -> T { return a; }
pair :: (a: u64, b: u64) -> u64 { return a; }
rewrite :: (a: $T) -> T #modify { T = u8; return true; } { return a; }
rewrite :: (a: u16) -> u16 { return a; }
numeric :: (v: $T) -> T { return v; }
numeric :: (v: float64) -> float64 { return v; }
numeric :: (v: Any) -> Any { return v; }
Box :: struct { a: u8; }
operator+ :: (b: Box, n: $T) -> T #symmetric { return n; }
operator+ :: (b: Box, n: u64) -> u64 #symmetric { return n; }
main :: () -> s32 {
    positive := pick(4294967297);
    #assert type_of(positive) == u64;
    #assert type_of(pick(cast(s64) 4294967297)) == s64;
    #assert type_of(M.pick(v=4294967297)) == u64;
    #assert type_of(M.pick(1)) == u16;
    #assert type_of(pair(b=1, a=4294967297)) == u64;
    #assert type_of(pair(b=cast(u8) 2, a=1)) == u8;
    #assert type_of(rewrite(1)) == u8;
    #assert type_of(numeric(1.0)) == float64;
    #assert type_of(numeric(cast(float32) 1.0)) == float32;
    #assert type_of(numeric(4294967297)) == s64;
    b: Box;
    #assert type_of(4294967297 + b) == u64;
    if positive != 4294967297 return 1;
    return 0;
}
"#,
        &[(
            "M.jai",
            r#"
Word :: u64;
pick :: (v: $T) -> T #modify { return T == s64; } { return v; }
pick :: (v: Word) -> Word { return v; }
pick :: (v: u16) -> u16 { return v; }
"#,
        )],
        None,
    );
}

#[test]
fn contextual_integer_fit_beats_defaulting_despite_lossless_widening() {
    qualify(
        "literal-widening",
        r#"
align :: (alignment: $T, value: $V) -> V { return value; }
align :: (alignment: int, value: int) -> int { return (value + alignment - 1) & -alignment; }
align :: (alignment: $T, value: u16) -> u16 { return value; }
other :: (a: $T, b: u16) -> u16 { return b; }
other :: (a: int, b: int) -> int { return b; }
other :: (a: $T, b: $V) -> V { return b; }
probe :: () -> s32 {
    n: u32 = 17;
    small: u8 = 17;
    #assert type_of(align(64, small)) == int;
    #assert type_of(other(64, small)) == int;
    size := align(64, n * size_of(u64));
    #assert type_of(size) == int;
    #assert type_of(align(value=n, alignment=64)) == int;
    #assert type_of(align(cast(int) 64, n)) == u32;
    if size != 192 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "literal-not-widening",
        r#"
pick :: (a: $T, b: $V) {}
pick :: (a: int, b: int) {}
main :: () { pick(64, cast(u64) 17); }
"#,
        &[],
        Some("call is ambiguous"),
    );
    qualify(
        "literal-crossed-third",
        r#"
pick :: (a: $T, b: $V) -> V { return b; }
pick :: (a: u64, b: u64) -> u64 { return a; }
pick :: (a: $T, b: u16) -> u16 { return b; }
main :: () { x := pick(b=1, a=4294967297); }
"#,
        &[],
        Some("call is ambiguous"),
    );
}

#[test]
fn inference_boundary_between_contextual_syntax_and_nested_calls() {
    qualify(
        "literal-context",
        r#"
Action :: enum { START; STOP; }
Mode :: enum_flags { FAST; SLOW; }
Batch :: struct { what: Action; }
check :: (m: Mode) -> bool { return m == (Mode.FAST | Mode.SLOW); }
route :: (up: bool, bit: int) -> bool {
    out: [1]Batch;
    out[0] = .{what = ifx up then .START else .STOP};
    mask: u8 = ifx up then 0 else 255;
    mask |= 1 << bit;
    return out[0].what == .START && check(.FAST | .SLOW) && mask == 4;
}
#assert #run route(true, 2);
main :: () -> s32 { if !route(true, 2) return 1; return 0; }
"#,
        &[],
        None,
    );
    qualify(
        "result-cannot-select-a-weaker-match",
        r#"
pick :: (n: u8) -> bool { return true; }
pick :: (n: u16) -> string { return "large"; }
main :: () { label: string = pick(12); }
"#,
        &[],
        Some("cannot convert `bool` to `string`"),
    );
    qualify(
        "result-cannot-break-a-tie",
        r#"
pick :: (a: $T, b: u16) -> u16 { return b; }
pick :: (a: u64, b: u64) -> u64 { return a; }
take :: (value: u16) {}
main :: () { take(pick(b=1, a=4294967297)); }
"#,
        &[],
        Some("call is ambiguous"),
    );
}

#[test]
fn literal_fallback_competes_at_the_supplied_argument_position() {
    qualify(
        "literal-crossed",
        r#"
pick :: (a: $T, b: u16) -> u16 { return b; }
pick :: (a: u64, b: u64) -> u64 { return a; }
main :: () { x := pick(b=1, a=4294967297); }
"#,
        &[],
        Some("call is ambiguous"),
    );
}

#[test]
fn supplied_callback_owners_precede_literal_fallback() {
    qualify(
        "literal-callback-owner",
        r#"
chain :: ($x: T, $op: (A) -> $T, $get: (int) -> $A) -> Type { return T; }
chain_pack :: ($x: T, $op: (A) -> $T, $gets: ..(int) -> $A) -> Type { return T; }
ordinary :: (x: T, $op: (A) -> $T, $get: (int) -> $A) -> Type { return type_of(x); }
automatic :: ($$x: T, $op: (A) -> $T, $get: (int) -> $A) -> Type { return type_of(x); }
fixed :: ($x: T, $op: (int) -> $T) -> bool { return T == u16 && x == op(1); }
pack :: ($x: T, $ops: ..(int) -> $T) -> bool { return T == u16 && x == ops[0](1); }
blocked :: ($x: T, $op: (int) -> $T) -> bool { return T == int && x == op(1); }
grouped :: ($x: T, $y: T, $op: (int) -> $T) -> bool {
    return T == u64 && x == op(1) && y == 0xffff_ffff_ffff_ffff;
}
optional :: ($ignored: int = 0, $x: T, $op: (int) -> $T) -> bool {
    return ignored == 0 && T == u16 && x == op(1);
}
hooked :: ($x: T, op: (int) -> $T) -> bool #modify { return T == u16; } {
    return x == op(1);
}
#assert #run chain(1, (a) => cast(u16) a, (i) => cast(u8) i) == u16;
#assert #run chain(1, (a) => cast(u16) a, (i:int) -> u8 { return cast(u8) i; }) == u16;
#assert #run chain(1, (a) => xx a, (i) => cast(u8) i) == int;
#assert #run chain_pack(1, (a) => cast(u16) a, (i) => cast(u8) i, (i) => cast(u8) (i+1)) == u16;
#assert #run ordinary(1, (a) => cast(u16) a, (i) => cast(u8) i) == u16;
#assert #run automatic(1, (a) => cast(u16) a, (i) => cast(u8) i) == u16;
#assert #run fixed(1, (a) => cast(u16) a);
#assert #run fixed(1, (a: int) -> u16 { return cast(u16) a; });
#assert #run pack(1, (a) => cast(u16) a);
#assert #run pack(1, (a: int) -> u16 { return cast(u16) a; });
#assert #run blocked(1, (a) => xx a);
#assert #run grouped(1, 0xffff_ffff_ffff_ffff, (a) => xx a);
#assert #run optional(x=1, op=(a) => cast(u16) a);
#assert #run hooked(1, (a) => cast(u16) a);
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "literal-callback-fit-before-unrelated-default",
        r#"
f :: ($x: T, $op: (int) -> $T, $unrelated: int = #run missing_name()) {}
main :: () { f(65536, (a) => cast(u16) a); }
"#,
        &[],
        Some("`65536` is outside the range of `u16`"),
    );
    qualify(
        "literal-callback-after-independent-conversion",
        r#"
f :: ($c: Code = #code T, $bad: u8, $x: T, $op: (int) -> $T) {}
main :: () { f(bad=256, x=1, op=(a) => missing_name(a)); }
"#,
        &[],
        Some("`256` is outside the range of `u8`"),
    );
}

#[test]
fn unrelated_default_does_not_delay_a_closed_argument() {
    for (name, value, expected) in [
        (
            "closed-before-provider",
            256,
            "`256` is outside the range of `u8`",
        ),
        (
            "closed-allows-provider",
            255,
            "undeclared name missing_name",
        ),
    ] {
        qualify(
            name,
            &format!(
                r#"
f :: (bad:u8, $x:T, $op:(int)->$T, a:$A=2, y:A) {{}}
main :: () {{ f({value}, 1, (i)=>missing_name(i), y=3); }}
"#
            ),
            &[],
            Some(expected),
        );
    }
}

#[test]
fn untyped_binder_uses_concrete_evidence_before_literal_defaulting() {
    qualify(
        "literal-evidence",
        r#"
#import "Basic";
rev :: (a: T, b: $T) -> T { return a; }
probe :: () -> s32 {
    i := max(1, cast(s32) 7);
    if i != 7 || type_of(i) != s32 return 1;
    f := max(1.0, cast(float64) 2.5);
    if f != 2.5 || type_of(f) != float64 return 2;
    g := rev(cast(float64) 2.5, 1.0);
    if g != 2.5 || type_of(g) != float64 return 3;
    k := max(b=cast(s32) 7, a=1);
    if k != 7 || type_of(k) != s32 return 4;
    return 0;
}
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn bare_template_descriptor_keeps_symbolic_members_without_layout() {
    qualify(
        "source-template",
        r#"
HT :: #import "Hash_Table";
exercise :: () -> s32 {
    src := cast(*Type_Info_Struct) HT.Table;
    if src.type != .STRUCT || src.runtime_size != -1 return 1;
    if src.parameters.count != 6 || src.members.count != 8 return 2;
    if src.members[7].offset_in_bytes != -1 return 3;
    entries := cast(*Type_Info_Array) src.members[7].type;
    item := cast(*Type_Info_Struct) entries.element_type;
    if item.members.count != 3 || item.members[1].type.type != .POLYMORPHIC_VARIABLE return 4;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#,
        &[],
        None,
    );
}

#[test]
fn template_instance_descriptor_shares_the_source_across_uses() {
    qualify(
        "source-template-instance",
        r#"
HT :: #import "Hash_Table";
Table :: struct(K: Type, V: Type) { key: K; value: V; }
probe :: (x: $T) -> bool #expand {
    match :: #run type_info(T).polymorph_source_struct == cast(*Type_Info_Struct) HT.Table;
    return match;
}
exercise :: () -> s32 {
    actual: HT.Table(int, string);
    other: Table(int, string);
    if !probe(actual) || probe(other) return 1;
    src := cast(*Type_Info_Struct) HT.Table;
    if src.type != .STRUCT || src.runtime_size != -1 return 2;
    if src.parameters.count != 6 || src.members.count != 8 return 3;
    second := type_info(HT.Table(string, int));
    if second.polymorph_source_struct != src return 4;
    if second.specified_parameters.count != 6 return 5;
    callback := cast(*Type_Info_Procedure) second.specified_parameters[2].type;
    if callback.argument_types[0] != type_info(string) return 6;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_callbacks_keep_exact_targets_across_descriptor_and_global_storage() {
    qualify(
        "source-template-callbacks",
        r#"
F :: #type (int) -> int;
Box :: struct(cb: F) { x: int; }
plus :: (x: int) -> int { return x + 1; }
minus :: (x: int) -> int { return x - 1; }
first: F = plus;
probe :: () -> bool {
    a := type_info(Box(plus));
    b := type_info(Box(minus));
    f := (cast(*F)(a.constant_storage.data + a.specified_parameters[0].offset_into_constant_storage)).*;
    g := (cast(*F)(b.constant_storage.data + b.specified_parameters[0].offset_into_constant_storage)).*;
    return first(4) == 5 && f(4) == 5 && g(4) == 3;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        &[],
        None,
    );
}

#[test]
fn template_helpers_cannot_resolve_instance_fields_in_an_outer_scope() {
    qualify(
        "template-helper-fields",
        r#"
#import "Compiler";
head: u8;
Block :: struct(T: Type) {
    width :: () -> int { return stride(); }
    stride :: () -> int {
        if size_of(type_of(head)) == 1 { zero := 0; return 100 / zero; }
        return size_of(type_of(head));
    }
    #if true { head: T; }
    data: [#run width()]u8;
}
consumer :: (p: Block(u16)) -> int #must { return p.data.count; }
inspect :: ($c: Code) -> Type { return get_type(compiler_get_nodes(c).type); }
#assert #run inspect(consumer) == type_of(consumer);
probe :: () -> s32 {
    a := type_info(Block(u16));
    b := type_info(Block(s64));
    if a.members.count != 4 || b.members.count != 4 return 1;
    if a.members[0].name != "width" || b.members[1].name != "stride" return 6;
    if a.members[3].type.runtime_size != 2 || b.members[3].type.runtime_size != 8 return 2;
    src := cast(*Type_Info_Struct) Block;
    if src != a.polymorph_source_struct || src != b.polymorph_source_struct return 3;
    if !(src.status_flags & .INCOMPLETE) || src.members.count != 1 return 4;
    if src.members[0].name != "head" || src.members[0].type.type != .POLYMORPHIC_VARIABLE return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    // The local query is complete; neither a detached operand nor a sibling
    // procedure can use the declaration checker's known field types.
    qualify(
        "template-direct-fields",
        r#"
four :: () -> int { return 4; }
Block :: struct(T: Type) {
    head: u16;
    direct: [size_of(type_of(head)) + (#run four())]u8;
    detached: [#run size_of(type_of(head))]u8;
    indirect: [#run width()]u8;
    width :: () -> int { return size_of(type_of(head)); }
}
probe :: () -> bool {
    info := type_info(Block(int));
    src := info.polymorph_source_struct;
    return info.members.count == 5 && info.members[3].type.runtime_size == 2 &&
        src.members.count == 2 && src.members[1].name == "direct" && src.members[1].type.runtime_size == 6;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn unbraced_template_members_keep_instance_dependencies_after_insertion() {
    for (name, outer, selection) in [
        ("selected", "", "#if true WIDTH :: size_of(type_of(head));"),
        (
            "inserted",
            "head: u8;",
            r##"#insert "#if true WIDTH :: size_of(type_of(head));";"##,
        ),
    ] {
        qualify(
            name,
            &format!(
                r#"
{outer}
Block :: struct(T: Type) {{
    head: T;
    {selection}
    data: [WIDTH]u8;
}}
probe :: () -> bool {{
    info := type_info(Block(u16));
    src := info.polymorph_source_struct;
    return info.members.count == 3 && info.members[1].name == "WIDTH" &&
        info.members[2].type.runtime_size == 2 &&
        src.members.count == 1 && src.members[0].name == "head" && src.status_flags & .INCOMPLETE;
}}
#assert #run probe();
main :: () {{}}
"#
            ),
            &[],
            None,
        );
    }
}

#[test]
fn template_source_defers_dependent_values_before_running_effects() {
    qualify(
        "template-dependent",
        r#"
// Looking up N outside the instance would run checked(-1).
N :: -1;
Limits :: struct { N :: 5; }
Payload :: struct(K: int) { data: [K]u8; }
checked :: (n: int) -> int {
    if n < 0 { zero := 0; return 1 / zero; }
    return n + 2;
}
Box :: struct(T: Type, N: int) {
    bytes: [size_of(T)]u8;
    nested: Payload(N+1);
    from_run: [#run checked(N)]u8;
    closed: [Limits.N]u8;
    direct: Payload(N);
}
exercise :: () -> s32 {
    info := type_info(Box(int, 3));
    if info.members.count != 5 return 1;
    if info.members[0].type.runtime_size != size_of(int) return 2;
    if info.members[1].type.runtime_size != 4 || info.members[2].type.runtime_size != 5 return 3;
    source := info.polymorph_source_struct;
    if source != cast(*Type_Info_Struct) Box || !(source.status_flags & .INCOMPLETE) return 4;
    if source.members.count != 2 || source.members[0].type.runtime_size != 5 return 5;
    if source.members[1].name != "direct" return 6;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#,
        &[],
        None,
    );
    qualify(
        "template-generated",
        r##"
Box :: struct(T: Type) {
    #insert "#if T == int { selected: bool; } bytes: [size_of(T)]u8; closed: u16;";
    total :: size_of(T);
    #if total > 2 { more: u8; }
    #insert -> string {
        if size_of(T) == 8 return "wide: u64;";
        return "";
    }
    copy: type_of(wide);
}
probe :: () -> bool {
    info := type_info(Box(int));
    src := info.polymorph_source_struct;
    return info.members.count == 7 && src.members.count == 1 && src.members[0].name == "closed";
}
#assert #run probe();
main :: () {}
"##,
        &[],
        None,
    );
    qualify(
        "template-effect-order",
        r#"
explode :: () -> int { zero := 0; return 100 / zero; }
Pair :: struct(A: int, B: int) { item: int; }
Pack :: struct(K: ..int) { item: int; }
Box :: struct(N: int) {
    first: Pair(#run explode(), N+1);
    second: Pack(#run explode(), N);
    third: [#run explode()][size_of([N]int)]u8;
}
probe :: () -> bool {
    src := cast(*Type_Info_Struct) Box;
    return src.members.count == 0 && src.status_flags & .INCOMPLETE;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "template-dependent-error",
        r#"
Box :: struct(N: int) { bytes: [N-1]u8; }
probe :: () -> bool { info := type_info(Box(0)); return info.members.count == 1; }
#assert #run probe();
main :: () {}
"#,
        &[],
        Some("array extent must be a nonnegative constant"),
    );
}

#[test]
fn reflected_partial_arrays_keep_their_declaration_extent_owner() {
    qualify(
        "template-nested-extents",
        r#"
Inner :: struct(U: Type, K: int) { data: [K]U; words: [(K+3)/4]U; }
Outer :: struct(T: Type, N: int) { inner: Inner(T, N); fixed: Inner(T, 5); }
probe :: () -> s32 {
    actual := type_info(Outer(u16, 9));
    src := actual.polymorph_source_struct;
    open := cast(*Type_Info_Struct) src.members[0].type;
    fixed := cast(*Type_Info_Struct) src.members[1].type;
    if open == fixed || open.polymorph_source_struct != fixed.polymorph_source_struct return 1;
    if open.parameters.count != 2 || fixed.specified_parameters.count != 1 return 2;
    data := cast(*Type_Info_Array) open.members[0].type;
    words := cast(*Type_Info_Array) open.members[1].type;
    if data.array_count != -1 || words.array_count != -1 || data.element_type != words.element_type return 3;
    if open.members[0].offset_in_bytes != -1 || fixed.runtime_size != -1 return 4;
    if actual.members[0].type != type_info(Inner(u16, 9)) return 5;
    concrete := cast(*Type_Info_Struct) actual.members[0].type;
    if concrete.members[0].type != type_info([9]u16) || concrete.members[1].type != type_info([3]u16) return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn inferred_template_views_preserve_storage_at_the_argument_site() {
    qualify(
        "template-view-storage",
        r#"
Backing :: u16.[19, 513, 7];
View : []u16 : Backing;
Table :: struct(items: []$T = Backing) { payload: []T = items; }
probe :: () -> s32 {
    a: Table();
    b: Table(Backing);
    if type_of(a) != type_of(b) || type_of(a.payload) != []u16 return 1;
    if a.payload.count != 3 || a.payload.data != View.data return 2;
    b.payload[1] = 1001;
    n := View[1];
    View[1] = 513;
    if n != 1001 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn inferred_template_defaults_wait_for_the_concrete_prefix() {
    qualify(
        "template-deferred-defaults",
        r#"
#no_reset hits: s32;
issue :: (n: s16) -> s16 { hits += 1; return n+1; }
Ticket :: struct(n: s16, m: $U = #run issue(n)) { value: U = m; }
make :: ($n: s16) -> Ticket(n) { return .{}; }
read :: (t: Ticket($n)) -> s32 { return cast(s32) n; }
select :: (t: Ticket($n)) -> s32 { return 1; }
select :: (t: $A) -> s32 { return -1; }
main :: () -> s32 {
    a := make(36);
    b: Ticket(36);
    other: Ticket(36, cast(s64) 37);
    if type_of(a) != type_of(b) || a.value != 37 return 1;
    if read(a) != 36 || select(other) != -1 return 2;
    if hits != 1 return 3;
    return 0;
}
"#,
        &[],
        None,
    );
}

#[test]
fn inferred_template_types_follow_values_through_defaults_aliases_and_hooks() {
    qualify(
        "inferred-template-prefix",
        r#"
Stamp :: struct(mark: $T, copy: $U = mark, total: U = copy) {
    a: T = mark;
    b: U = total;
}
Small :: #bake_arguments Stamp(mark = cast(s16) 18);
make :: ($n: $E) -> Stamp(n) { return .{}; }
adjust :: struct(mark: $E) #modify {
    if type_of(mark) != E return false;
    mark += 1;
    return true;
} { value: E = mark; }
main :: () -> s32 {
    a := make(cast(s16) 18);
    b := make(cast(s64) 18);
    c: Small(copy = cast(s64) 19, total = 19);
    d: adjust(cast(s16) 18);
    if type_of(a) != Stamp(cast(s16) 18, cast(s16) 18, 18) return 1;
    if type_of(a) == type_of(b) || type_of(a.b) != s16 || type_of(b.b) != s64 return 2;
    if type_of(c.a) != s16 || type_of(c.b) != s64 || c.b != 19 return 3;
    if type_of(d.value) != s16 || d.value != 19 return 4;
    return 0;
}
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_inferred_constant_types_preserve_application_identity() {
    qualify(
        "template-inferred-constant-types",
        r#"
Inner :: struct(U: Type, K: $S) { data: S; }
Outer :: struct(T: Type) {
    narrow: Inner(T, cast(s16) 18);
    wide: Inner(T, cast(s64) 18);
    view: []Inner(T, cast(s16) 18);
}
probe :: () -> s32 {
    bare := cast(*Type_Info_Struct) Inner;
    if bare.parameters.count != 2 || bare.specified_parameters.count != 0 return 1;
    if bare.parameters[1].name != "K" || bare.parameters[1].type != bare.members[0].type return 2;
    if bare.members[0].type.type != .POLYMORPHIC_VARIABLE || bare.constant_storage.count != 0 return 3;

    actual := type_info(Outer(int));
    source := actual.polymorph_source_struct;
    narrow := cast(*Type_Info_Struct) source.members[0].type;
    wide := cast(*Type_Info_Struct) source.members[1].type;
    if narrow == wide || narrow.polymorph_source_struct != bare || wide.polymorph_source_struct != bare return 4;
    if narrow.parameters.count != 1 || narrow.specified_parameters.count != 1 return 5;
    if wide.parameters.count != 1 || wide.specified_parameters.count != 1 return 6;
    a := narrow.specified_parameters[0];
    b := wide.specified_parameters[0];
    if a.name != "K" || a.type != type_info(s16) || narrow.members[0].type != a.type return 7;
    if b.name != "K" || b.type != type_info(s64) || wide.members[0].type != b.type return 8;
    if a.offset_into_constant_storage < 0 || b.offset_into_constant_storage < 0 return 9;
    if (cast(*s16)(narrow.constant_storage.data + a.offset_into_constant_storage)).* != 18 return 10;
    if (cast(*s64)(wide.constant_storage.data + b.offset_into_constant_storage)).* != 18 return 11;
    view := cast(*Type_Info_Array) source.members[2].type;
    if view.element_type != narrow || view.runtime_size != size_of([]s16) return 12;

    first := cast(*Type_Info_Struct) actual.members[0].type;
    second := cast(*Type_Info_Struct) actual.members[1].type;
    if first != type_info(Inner(int, cast(s16) 18)) || second != type_info(Inner(int, cast(s64) 18)) return 13;
    if first == second || first.polymorph_source_struct != bare || second.polymorph_source_struct != bare return 14;
    if first.parameters.count != 0 || first.specified_parameters.count != 2 return 15;
    if second.parameters.count != 0 || second.specified_parameters.count != 2 return 16;
    if first.specified_parameters[1].type != a.type || first.members[0].type != a.type return 17;
    if second.specified_parameters[1].type != b.type || second.members[0].type != b.type return 18;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_callback_keeps_distinct_binders_owned_by_one_formal() {
    qualify(
        "template-inferred-callback-types",
        r#"
Callback :: struct(read: ($A, A) -> $R) { input: A; output: R; }
F :: #type (s16, s16) -> s64;
combine :: (x: s16, y: s16) -> s64 { return cast(s64) x + cast(s64) y; }
probe :: () -> s32 {
    bare := cast(*Type_Info_Struct) Callback;
    if bare.parameters.count != 1 || bare.specified_parameters.count != 0 return 1;
    if bare.parameters[0].name != "read" return 2;
    signature := cast(*Type_Info_Procedure) bare.parameters[0].type;
    if signature.argument_types.count != 2 || signature.return_types.count != 1 return 3;
    input := signature.argument_types[0];
    output := signature.return_types[0];
    if input.type != .POLYMORPHIC_VARIABLE || output.type != .POLYMORPHIC_VARIABLE return 4;
    if input == output || input != signature.argument_types[1] return 5;
    if bare.members[0].type != input || bare.members[1].type != output return 6;

    actual := type_info(Callback(combine));
    if actual.polymorph_source_struct != bare return 7;
    if actual.parameters.count != 0 || actual.specified_parameters.count != 1 return 8;
    read := actual.specified_parameters[0];
    if read.type != type_info(F) || read.offset_into_constant_storage < 0 return 9;
    if actual.members[0].type != type_info(s16) || actual.members[1].type != type_info(s64) return 10;
    f := (cast(*F)(actual.constant_storage.data + read.offset_into_constant_storage)).*;
    if f(14, 4) != 18 return 11;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_source_arguments_do_not_select_an_instance_layout() {
    qualify(
        "template-closed-source",
        r#"
Inner :: struct(U: Type) { #if U == u16 { many: [5]u16; } data: u8; }
Middle :: struct(T: Type, N: int) { buf: [N]T; rows: [2]Inner(T); item: Inner(T); }
Outer :: struct(M: int) { value: Middle(u16, M); }
probe :: () -> s32 {
    src := cast(*Type_Info_Struct) Outer;
    middle := cast(*Type_Info_Struct) src.members[0].type;
    rows := cast(*Type_Info_Array) middle.members[1].type;
    item := cast(*Type_Info_Struct) middle.members[2].type;
    if item.runtime_size != -1 || item.alignment != -1 return 1;
    if item.parameters.count != 0 || item.specified_parameters.count != 1 return 2;
    if item.members.count != 1 || item.members[0].offset_in_bytes != -1 return 3;
    if !(item.status_flags & .INCOMPLETE) || !(item.nontextual_flags & .NOT_INSTANTIABLE) return 4;
    if rows.runtime_size != -1 || rows.array_count != 2 || rows.element_type != item return 5;
    actual := type_info(Outer(9));
    value := cast(*Type_Info_Struct) actual.members[0].type;
    if value.members[2].type != type_info(Inner(u16)) || value.members[2].type.runtime_size != 12 return 6;
    if value.members[1].type != type_info([2]Inner(u16)) || value.members[1].type.runtime_size != 24 return 7;
    if actual.polymorph_source_struct != src return 8;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_recursive_arguments_are_bound_simultaneously() {
    qualify(
        "template-recursive-arguments",
        r#"
Merge :: struct(A: Type, B: Type, K: int) { data: [K]A; other: B; next: *Merge(B, u16, K); }
Swap :: struct(A: Type, B: Type) { first: A; second: B; next: *Swap(B, A); }
next :: (info: *Type_Info_Struct) -> *Type_Info_Struct {
    return cast(*Type_Info_Struct) (cast(*Type_Info_Pointer) info.members[2].type).pointer_to;
}
probe :: () -> s32 {
    actual := type_info(Merge(u8, u32, 5));
    if next(actual).members[0].type != type_info([5]u32) return 1;
    src := actual.polymorph_source_struct;
    first := next(src);
    if first.parameters.count != 2 || first.specified_parameters.count != 1 return 2;
    if (cast(*Type_Info_Array)first.members[0].type).element_type != src.members[1].type return 3;
    if first.members[1].type != type_info(u16) return 4;
    second := next(first);
    if (cast(*Type_Info_Array)second.members[0].type).element_type != type_info(u16) return 5;
    if next(second) != second return 6;
    swap := type_info(Swap(u8, u16)).polymorph_source_struct;
    flipped := next(swap);
    if flipped.members[0].type != swap.members[1].type || flipped.members[1].type != swap.members[0].type return 7;
    if next(next(flipped)) != flipped return 8;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "template-value-formal",
        r#"
Inner :: struct(T: Type, K: T) { data:T; }
Outer :: struct(N: u16) { i:Inner(u16,N); }
probe :: () -> s32 {
    i := cast(*Type_Info_Struct) type_info(Outer(3)).polymorph_source_struct.members[0].type;
    if i.parameters.count != 1 || i.specified_parameters.count != 1 return 1;
    if i.parameters[0].type != type_info(u16) || i.members[0].type != type_info(u16) return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_value_arguments_preserve_nested_and_recursive_identity() {
    qualify(
        "template-forwarded-values",
        r#"
Leaf :: struct(E: Type, Z: int) { data: [Z]E; }
Mid :: struct(A: Type, K: int) { nested: Leaf(A,K); link: *Mid(A,K); }
Outer :: struct(T: Type) { first: Mid(T,5); second: Mid(T,7); }
probe :: () -> s32 {
    src := type_info(Outer(u8)).polymorph_source_struct;
    a := cast(*Type_Info_Struct) src.members[0].type;
    b := cast(*Type_Info_Struct) src.members[1].type;
    if a == b || a.members[0].type == b.members[0].type return 1;
    leaf := cast(*Type_Info_Struct) a.members[0].type;
    if leaf.parameters.count != 1 || leaf.specified_parameters.count != 1 return 2;
    if (cast(*Type_Info_Pointer) a.members[1].type).pointer_to != a return 3;
    if (cast(*Type_Info_Pointer) b.members[1].type).pointer_to != b return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_view_headers_do_not_require_storage_for_source_elements() {
    qualify(
        "template-view-headers",
        r#"
Inner :: struct(U: Type) { data: U; }
Middle :: struct(T: Type, N: int) { view: []Inner(T); pointers: [2]*Inner(T); items: [..]Inner(T); }
Outer :: struct(M: int) { value: Middle(u16, M); }
probe :: () -> s32 {
    src := cast(*Type_Info_Struct) Outer;
    middle := cast(*Type_Info_Struct) src.members[0].type;
    view := cast(*Type_Info_Array) middle.members[0].type;
    pointers := cast(*Type_Info_Array) middle.members[1].type;
    items := cast(*Type_Info_Array) middle.members[2].type;
    if view.runtime_size != size_of([]u16) || pointers.runtime_size != size_of([2]*u16) return 1;
    if view.element_type != items.element_type || (cast(*Type_Info_Pointer)pointers.element_type).pointer_to != items.element_type return 2;
    inner := cast(*Type_Info_Struct) view.element_type;
    if inner.runtime_size != -1 || inner.members[0].type != type_info(u16) return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn reflected_forwarded_values_wait_for_a_storage_type() {
    qualify(
        "template-value-storage",
        r#"
Inner :: struct(T: Type, K: T) { data: T; }
Mid :: struct(A: Type, N: int) { inner: Inner(A, N); }
Outer :: struct(B: Type) { five: Mid(B, 5); seven: Mid(B, 7); }
probe :: () -> s32 {
    actual := type_info(Outer(int));
    src := actual.polymorph_source_struct;
    five := cast(*Type_Info_Struct) src.members[0].type;
    seven := cast(*Type_Info_Struct) src.members[1].type;
    if five.members[0].type == seven.members[0].type return 1;
    inner := cast(*Type_Info_Struct) five.members[0].type;
    if inner.parameters.count != 2 || inner.specified_parameters.count != 0 return 2;
    if inner.parameters[1].type != inner.members[0].type || inner.constant_storage.count != 0 return 3;
    concrete := cast(*Type_Info_Struct) (cast(*Type_Info_Struct)actual.members[0].type).members[0].type;
    if concrete != type_info(Inner(int, 5)) || concrete.specified_parameters.count != 2 return 4;
    k := concrete.specified_parameters[1];
    if k.type != type_info(int) || k.offset_into_constant_storage < 0 return 5;
    if (cast(*int)(concrete.constant_storage.data + k.offset_into_constant_storage)).* != 5 return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn bare_template_descriptor_does_not_apply_defaults_or_create_storage() {
    qualify(
        "source-template-lazy",
        r#"
Unbound :: struct(T: Type, c: int = missing_default) { item: T; #assert false; }
Defaulted :: struct(T: Type = int) { item: T; }
Storage :: struct(T: Type) { #if T == int { n: int; } }
Bits :: struct(T: Type, N: int, M: int) {
    words: [(N+63)/64]u64;
    grid: [N][M]T;
    ptr: *[N]u8;
    count := 0;
    #if true { always: u16; }
    #if T == int { only_int: T; } else { other: T; }
    #if N < 128 { small: bool; }
}
exercise :: () -> s32 {
    first := type_info(Bits(int,64,2));
    other := type_info(Bits(u8,128,3));
    if first.members.count != 7 || other.members.count != 6 return 3;
    source := first.polymorph_source_struct;
    if source != other.polymorph_source_struct || source.members.count != 5 return 4;
    if source.members[0].offset_in_bytes != -1 return 5;
    if source.members[4].type != type_info(u16) || source.members[3].type != type_info(int) return 6;
    ptr := cast(*Type_Info_Pointer) source.members[2].type;
    if (cast(*Type_Info_Array)ptr.pointer_to).array_count != -1 return 7;
    if source != cast(*Type_Info_Struct) Bits return 8;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 {
    src := cast(*Type_Info_Struct) Unbound;
    if src.members.count != 1 || src.parameters.count != 2 return 1;
    if cast(*Type_Info_Struct) Defaulted != type_info(Defaulted(int)) return 2;
    instance: Storage(int);
    if exercise() != 0 return 9;
    instance.n = 7;
    return cast(s32) instance.n - 7;
}
"#,
        &[],
        None,
    );
    for (name, body) in [
        ("storage", "x: Box;"),
        ("application", "x: Box();"),
        ("size", "n := size_of(Box);"),
        ("cast", "x := cast(*void) Box;"),
    ] {
        qualify(
            &format!("template-{name}"),
            &format!("Box :: struct(T: Type) {{ item: T; }} main :: () {{ {body} }}"),
            &[],
            Some("missing template argument T"),
        );
    }
}

#[test]
fn modify_publication_uses_independent_peers_flags_and_defaults() {
    qualify(
        "publication-inputs",
        r#"
ticket :: true;
active :: false;
expose :: () -> int #expand { `ticket :: 12; return 3; }
self_typed :: (x:T, y:$T, z:$U) -> int #modify {return U==int;} #expand {return z;}
quoted :: (x:T, $b:bool, y:$T=#code 42) -> bool #modify {return true;} #expand {return b;}
pass :: (x:T, $b:int, y:$T=42) -> int #modify {return true;} #expand {return b;}
choose :: (x:$T, $b:int, $quote:bool=false) -> int #modify {if quote T=Code; return true;} #expand {return b;}
prior :: ($quote:bool, x:$T, $b:int) -> int #modify {if quote T=Code; return true;} #expand {return b;}
probe :: () -> s32 {
    { n:=self_typed(expose(),11,ticket); if n+ticket!=24 return 1; }
    { n:=self_typed(xx expose(),11,ticket); if n+ticket!=24 return 2; }
    { n:=quoted(xx expose(),ticket); if !n || !ticket return 3; }
    { n:=pass(xx expose(),ticket); if n+ticket!=24 return 4; }
    { n:=choose(expose(),ticket); if n+ticket!=24 return 5; }
    { n:=choose(expose(),ticket,active); if n+ticket!=24 return 6; }
    { flag :: false; n:=prior(flag,expose(),ticket); if n+ticket!=24 return 7; }
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
}

#[test]
fn projected_entries_prove_applicability_without_ranking_fields() {
    qualify(
        "projected-entries",
        r#"
calls: int;
seed :: () -> u16 {calls += 100; return 7;}
word :: () -> string {calls += 1000; return "a";}
large :: () -> u16 {calls += 1; return 256;}
text :: () -> string {calls += 10; return "ab";}
Byte :: struct {n: u8;}
Word :: struct {n: string;}
items :: (xs: [1]u8, y: u8) -> int {return 1;}
items :: (xs: [1]u16, y: string) -> bool {return true;}
record :: (x: Byte, y: u8) -> int {return 1;}
record :: (x: Word, y: string) -> bool {return true;}
pair :: (xs: []u8, y: u8) -> int {return 1;}
pair :: (xs: []u16, y: string) -> bool {return true;}
fit :: (x: [1]u8) -> int {return 1;}
fit :: (x: [1]u16) -> bool {return true;}
letter :: (x: Byte) -> int {return 1;}
letter :: (x: Word) -> bool {return true;}

fragment :: #code (.[#run seed()]);
wrapped :: #code (#insert fragment);
skip :: (p: bool) => items(#insert wrapped, #run word());
arms :: (p: bool) => record(.{n = ifx p then (#run word()) else (#run word())}, #run word());
array :: (p: bool) => pair({#run seed(), 1}, #run word());
needed :: (p: bool) => fit(.[ifx p then (#run large()) else cast(u16) 2]);
multiple :: (p: bool) => letter(.{n = ifx p then "a" else (#run text())});
a :: #code (skip(true));
b :: #code (arms(true));
c :: #code (array(false));
d :: #code (needed(false));
e :: #code (multiple(true));
observe :: ($A: Type, $B: Type, $C: Type, $D: Type, $E: Type) -> bool {
    return A == bool && B == bool && C == bool && D == bool && E == bool && calls == 11;
}
#assert #run observe(a.type, b.type, c.type, d.type, e.type);
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "projected-entry-capture",
        r#"
calls: int;
word :: () -> string {calls += 1; return "a";}
Byte :: struct {n: u8;}
read :: ($$x: Byte, y: u8 = x.n) -> int {return y;}
read :: (x: Any, y: u8 = 0) -> bool {return false;}
fragment :: #code (Byte.{n = #run word()});
inspect :: (p: bool) => read(#insert fragment);
code :: #code (inspect(true));
observe :: ($T: Type) -> bool {return T == int && calls == 1;}
#assert #run observe(code.type);
main :: () -> s32 {return cast(s32) inspect(false) - 97;}
"#,
        &[],
        None,
    );
}

#[test]
fn projected_slice_pairs_rank_only_after_their_written_prerequisites() {
    qualify(
        "projected-slice-pairs",
        r#"
trace: int;
second :: (n:u16) -> u16 { trace=trace*10+2; return n; }
Pair :: struct { n:u16; s:string; }
pick :: (x:[]u8) -> int { return 1; }
pick :: (x:Pair, extra:int=0) -> bool { return true; }
lose :: (x:[]u8, extra:int=0) -> int { return 1; }
lose :: (x:Pair) -> bool { return true; }
small :: (p:bool) => pick({#run second(7), "a"});
large :: (p:bool) => pick({#run second(256), "a"});
unused :: (p:bool) => lose({#run second(7), "a"});
a :: #code (small(true));
b :: #code (large(true));
c :: #code (unused(true));
d :: #code (lose({#run second(7), "a"}));
observe :: ($A:Type,$B:Type,$C:Type,$D:Type) -> bool {
    return A==bool && B==int && C==bool && D==bool && trace==22;
}
#assert #run observe(a.type,b.type,c.type,d.type);
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "projected-slice-order",
        r#"
trace: int;
first :: () -> u16 { trace=trace*10+1; return 7; }
second :: () -> u16 { trace=trace*10+2; return 256; }
ordered :: (x:[]u8, y:u8) -> int { return 1; }
ordered :: (x:[]u8, y:bool) -> bool { return true; }
inspect :: (p:bool) => ordered(y=#run first(), x={#run second(), "a"});
a :: #code (inspect(true));
observe :: ($A:Type) -> bool { return A==int && trace==12; }
#assert #run observe(a.type);
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn projected_slice_retries_keep_only_consumed_callback_inputs() {
    qualify(
        "slice-callback-retry",
        r#"
calls: int;
tick :: (n:int) -> u16 {calls += 1; return cast(u16)n;}
count :: (x:[]u8) -> int {return x.count;}
positional :: ($n:int=256, f:(int)->$T=(x)=>count({#run tick(n), "a"})) -> T
    #modify {n=7; return true;} {return f(3);}
named :: ($n:int=256, f:(int)->$T=(x)=>count({count=#run tick(n), data="a"})) -> T
    #modify {n=7; return true;} {return f(3);}
probe :: () -> bool {
    return positional()==256 && named()==7 && calls==2;
}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn projected_entries_preserve_rank_inputs_and_discard_replaced_backing() {
    qualify(
        "projected-callback-overload",
        r#"
calls: int;
tick :: (n:int)->u16 {calls+=1; return cast(u16)n;}
pick :: (x:[1]u8)->bool {return true;}
pick :: (x:[1]u16,y:int=0)->int {return x[0];}
array :: ($n:int=256,f:(int)->$T=(x)=>pick(.[#run tick(n)]))->T
    #modify {n=7;return true;} {return f(3);}
Pair :: struct {n:u16; s:string;}
select :: (x:[]u8)->int {return 1;}
select :: (x:Pair,y:int=0)->bool {return true;}
pair :: ($n:int=7,f:(int)->$T=(x)=>select({#run tick(n),"a"}))->T
    #modify {n=256;return true;} {return f(3);}
probe :: ()->bool {return array()==256 && pair() && calls==2;}
#assert #run probe();
main :: () {}
"#,
        &[],
        None,
    );
    qualify(
        "projected-nested-descriptor",
        r#"
Wrap :: struct {xs: []u8;}
large :: ()->u16 {return 256;}
read :: ($$x: Wrap, y:int=x.xs.count)->int {return y;}
read :: (x:Any, y:int=0)->bool {return false;}
inspect :: (p:bool)=>read(Wrap.{xs={#run large(),"a"}});
code :: #code (inspect(true));
#assert code.type == int;
main :: () {}
"#,
        &[],
        None,
    );
}

#[test]
fn qualified_type_slots_check_the_selected_member_before_choosing_an_embedding() {
    let selection = r#"
Box :: struct(T: Type) { x: T; }
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
get :: (e: $L, x: *Pair(Box(L).T,$R), values: ..R) -> s32 { return cast(s32)x.x; }
main :: () -> s32 { o: Outer; return get(cast(u8) 1, *o, cast(u8) 2); }
"#;
    for (name, other, rejection) in [
        ("unique", "", None),
        (
            "ambiguous",
            "#as b: Pair(u8,u8);",
            Some("ambiguous `#as` conversion"),
        ),
    ] {
        qualify(
            &format!("projected-pack-{name}"),
            &format!("{selection}\nOuter :: struct {{ #as a: Pair(u8,s32); {other} }}"),
            &[],
            rejection,
        );
    }
    qualify(
        "projected-path",
        r#"
Box :: struct(T: Type) { n: T; }
Leaf :: struct { T :: u8; }
Shadow :: struct(T: Type) { using base: Leaf; }
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
Outer :: struct { #as a: Pair(s32,s16); #as b: Pair(u8,u8); }
Inner :: struct { #as target: Pair(u8,u8); }
Deep :: struct { #as a: Pair(s32,s16); #as b: Inner; }
get :: (e: $L, x: Pair(Box(L).T,$R)) -> s32 {
    if R != u8 return 1;
    return cast(s32)x.x;
}
shadow :: (e: $L, x: *Pair(Shadow(L).T,$R)) -> s32 {
    if L != s32 || R != u8 return 1;
    return cast(s32)x.x;
}
probe :: () -> s32 {
    e: u8; b: Outer; b.a.x = 11; b.b.x = 43;
    d: Deep; d.a.x = 11; d.b.target.x = 37;
    if get(x=b,e=e) != 43 || get(e,d) != 37 return 1;
    if shadow(b.a.x,*b) != 43 || shadow(x=*d,e=d.a.x) != 37 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        None,
    );
    qualify(
        "projected-ambiguity",
        r#"
Box :: struct(T: Type) { n: T; }
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
Both :: struct { #as a: Pair(u8,s16); #as b: Pair(u8,u8); }
get :: (e: $L, x: Pair(Box(L).T,$R)) {}
main :: () { e: u8; b: Both; get(e,b); }
"#,
        &[],
        Some("ambiguous `#as` conversion"),
    );
}

#[test]
fn qualified_type_slots_distinguish_evidence_from_conversion() {
    qualify(
        "projected-static-context",
        r#"
Style :: enum { PLAIN; BOLD; }
Box :: struct(T: Type) { x: T; }
choose :: (seed: $A, $item: Box(A).T) -> A { return item; }
#assert #run choose(Style.PLAIN,.BOLD) == Style.BOLD;
main :: () {}
"#,
        &[],
        None,
    );
    let source = r#"
Leaf :: struct { T :: u16; }
Box :: struct(T: Type) { using base: Leaf; }
C : s32 : 5;
only :: ($item: Box($A).T) -> s32 { return 37; }
"#;
    qualify(
        "projected-constant-conflict",
        &format!("{source}\nmain :: () -> s32 {{ return only(C); }}"),
        &[],
        Some("argument `item` expects"),
    );
    qualify(
        "projected-constant-conversion",
        &format!(
            "{source}{}",
            r#"
known :: (seed: $A, $item: Box(A).T) -> s32 {
    if A != s32 || type_of(item) != u16 || item != 5 return 1;
    return 37;
}
main :: () -> s32 {
    if only(cast(u16)5) != 37 return 1;
    return known(C,C) - 37;
}
"#
        ),
        &[],
        None,
    );
}

#[test]
fn qualified_type_slots_ignore_promoted_storage_and_value_constants() {
    qualify(
        "projected-type-fallback",
        r#"
Storage :: struct { T: u8; }
Values :: struct { T :: 19; }
Types :: struct { T :: u16; }
Plain :: struct(T: Type) { using a: Storage; using b: Values; }
Selected :: struct(T: Type) { using a: Storage; using b: Values; using c: Types; }
plain :: (p: Plain) -> p.T { return 5; }
selected :: (p: Selected) -> p.T { return 5; }
main :: () -> s32 {
    x: Plain(s32); y: Selected(s32);
    if Plain(s32).T != s32 || x.T != s32 || type_of(plain(x)) != s32 return 1;
    if Selected(s32).T != u16 || y.T != u16 || type_of(selected(y)) != u16 return 2;
    return 0;
}
"#,
        &[],
        None,
    );
}

#[test]
fn projected_routes_do_not_instantiate_structurally_rejected_signatures() {
    qualify(
        "projected-path-activation",
        r#"
#no_reset activations: s32;
Box :: struct(T: Type) {
    #insert #run -> string { activations += 1; return "n: T;"; };
}
Pair :: struct(L: Type, R: Type) { x: L; y: R; }
Outer :: struct { #as a: Pair(s32,s16); #as b: Pair(u8,u8); }
pick :: (x: Pair(Box($L).T,$R), flag: *$B) -> s32 { return 1; }
pick :: (x: Outer, flag: bool) -> s32 { return 37; }
main :: () -> s32 {
    x: Outer;
    if pick(x,true) != 37 return 1;
    return activations;
}
"#,
        &[],
        None,
    );
}
