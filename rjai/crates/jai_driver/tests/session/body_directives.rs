//! Body semantics witnessed at the shipped compiler's call boundary.

use super::qualify;

#[test]
fn mixed_result_slots_stay_separate_while_input_names_group() {
    qualify(
        "mixed-result-slots",
        r#"
Offset :: s64;
window :: (text: string, Offset, length: s64, $check := true) -> (string, bytes: s64) {
    return text, Offset + length;
}
probe :: () -> s32 {
    source := "hello";
    first := window(source, 1, 2);
    if first.count != 5 return 1;
    whole, end := window(source, 2, 2);
    if whole.count != 5 || end != 4 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn named_results_are_mutable_slots_not_the_last_shadowing_bindings() {
    qualify(
        "named-results",
        r#"
Point :: struct { x: s32 = 3; }
get :: (n: s32) -> (p: Point, bias: s32) {
    p.x += n;
    { bias: s32 = 42; p.x += bias; }
    if n == 1 return;
    bias = 12;
    return .{ x = 1 };
}
probe :: () -> s32 {
    a, b := get(1);
    if a.x != 46 || b != 0 return 1;
    a, b = get(2);
    if a.x != 1 || b != 12 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn local_expand_return_uses_lexical_results_and_runs_sibling_cleanups() {
    qualify(
        "local-expand-return",
        r#"
Token :: struct { value: s32; }
record :: (log: *s32, digit: s32) { log.* = log.* * 10 + digit; }
read :: (stop: bool, log: *s32) -> Token, ok := false {
    defer record(log, 1);
    item :: () -> u8 #expand {
        defer record(log, 3);
        if stop `return Token.{41};
        return 7;
    }
    pair :: () -> s8 #expand {
        defer record(log, 2);
        return cast(s8) item() + 1;
    }
    n := pair();
    return Token.{n}, true;
}
verify :: () -> s32 {
    log: s32;
    t, ok := read(true, *log);
    if ok || t.value != 41 || log != 321 return 1;
    log = 0;
    t, ok = read(false, *log);
    if !ok || t.value != 8 || log != 321 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        &[],
    );
}

#[test]
fn expansion_context_overrides_follow_live_actuals_and_unwind_before_caller_defers() {
    qualify(
        "expand-context-override",
        r#"
#import "Basic";
#add_context number: s32;
trace: s32;
mark :: (n: s32) -> s32 { trace = 10*trace + n; return n; }
ordinary :: (a: s32, b: s32 = mark(context.number + 1)) -> s32 {
    return a*100 + b*10 + context.number;
}
expanded :: (a: s32, unused: s32, b: s32 = mark(context.number + 1)) -> s32 #expand {
    return a*100 + b*10 + context.number;
}
escape :: () -> s32 #expand {
    defer mark(context.number);
    `return context.number;
}
outer :: () -> s32 {
    defer mark(context.number);
    return 100 + escape(,, number = mark(5));
}
hook :: (loc: Source_Code_Location, message: string) -> bool {
    mark(context.number);
    return false;
}
step :: (n: s32, body: Code, flags: For_Flags) #expand {
    `it := n;
    #insert body;
}
exercise :: () -> s32 {
    context.number = 1;
    trace = 0;
    if ordinary(mark(context.number + 1),, number = mark(3)) != 243 return 1;
    if trace != 234 || context.number != 1 return 2;
    trace = 0;
    if expanded(mark(context.number + 1), mark(9),, number = mark(3)) != 243 return 3;
    if trace != 234 || context.number != 1 return 4;
    trace = 0;
    if outer() != 5 || trace != 551 || context.number != 1 return 5;
    trace = 0;
    for :step ordinary(0, 0,, number = mark(7)) { mark(it + context.number); }
    if trace != 78 || context.number != 1 return 6;
    trace = 0;
    assert(mark(2) == 2, "%", mark(9),, number = mark(3));
    if trace != 23 || context.number != 1 return 7;
    trace = 0;
    assert(mark(2) != 2, "%", mark(9),, number = mark(3), assertion_failed = hook);
    if trace != 2933 || context.number != 1 return 8;
    trace = 0;
    assert(true, "%", mark(9));
    assert(true, "%", mark(9),, number = mark(3));
    if trace != 3 || context.number != 1 return 9;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#,
        &[],
    );
}

#[test]
fn nonlocal_return_defaults_keep_the_target_expansions_argument_live() {
    qualify(
        "expand-result-owner",
        r#"
leave :: () #expand { `return; }
ignore :: (unused: s32) #expand { `return; }
select :: (x: s32) -> (v: s32 = x) #expand { leave(); }
second :: (x: s32) -> (v: s32 = x) #expand { ignore(mark(9)); }
trace: s32;
mark :: (n: s32) -> s32 { trace = trace * 10 + n; return n; }
probe :: () -> s32 {
    trace = 0;
    if select(mark(7)) != 7 return 1;
    if second(mark(3)) != 3 return 2;
    if trace != 73 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn nested_expand_return_stops_at_its_enclosing_expansion_even_with_matching_types() {
    qualify(
        "nested-expand-return",
        r#"
external :: (stop: bool) -> s32 #expand { if stop `return 20; return 0; }
outer :: (stop: bool) -> s32 #expand {
    first :: () -> s32 #expand { if stop `return 12; return 0; }
    second :: () -> s32 #expand { return first() + 1; }
    return second() + 2;
}
wrapper :: (stop: bool) -> s32 #expand { return external(stop) + 1; }
probe :: (stop: bool) -> s32 { return outer(stop) + wrapper(stop); }
#assert #run probe(true) == 32;
main :: () -> s32 { return probe(true) - 32; }
"#,
        &[],
    );
}

#[test]
fn unconditional_expand_return_skips_remaining_operands_but_not_sibling_paths() {
    qualify(
        "expand-no-fallthrough",
        r#"
mark :: (log: *s32, digit: s32) -> s32 { log.* = log.* * 10 + digit; return digit; }
probe :: (log: *s32, stop: bool) -> s32 {
    defer mark(log, 1);
    escape :: () -> s32 #expand {
        defer mark(log, 3);
        `return 41;
    }
    wrapper :: () -> s32 #expand {
        defer mark(log, 2);
        return mark(log, 4) + escape() + mark(log, 5);
    }
    result := ifx stop then wrapper() else mark(log, 6);
    return result + 1;
}
verify :: () -> s32 {
    log: s32;
    if probe(*log, true) != 41 || log != 4321 return 1;
    log = 0;
    if probe(*log, false) != 7 || log != 61 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        &[],
    );
}

#[test]
fn terminating_arguments_do_not_demand_calls_in_unreachable_native_code() {
    qualify(
        "expand-unreached-call",
        r#"
#import "Compiler";
#add_context number: s32;
stop :: (n: s32) -> s32 #expand { `return n; }
stop_message :: () -> string #expand { `return 3; }
report :: () -> s32 { compiler_report(stop_message()); return 0; }
not_native :: (n: s32) -> s32 { compiler_report("never reached"); return n; }
override :: () -> s32 { return not_native(0,, number = stop(9)); }
probe :: (flag: bool) -> s32 {
    return not_native(ifx flag then stop(17) else stop(41)) + not_native(0);
}
verify :: () -> s32 {
    if report() != 3 || override() != 9 return 1;
    if probe(true) != 17 || probe(false) != 41 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        &[],
    );
}

#[test]
fn print_color_runs_the_unquoted_call_in_the_callers_scope() {
    qualify(
        "print-color",
        r#"
C :: #import "Print_Color";
record :: (count: *s32) { count.* += 1; }
forward :: (body: Code) #expand { C.with_console_color(.RED, body); }
hits: s32;
cmd :: #code { record(*hits); };
main :: () -> s32 {
    count: s32;
    C.with_console_color(.RED, record(*count), .BOLD);
    forward(cmd);
    if hits != 1 return 2;
    return count - 1;
}
"#,
        &[],
    );
}

#[test]
fn bare_code_splices_twice_using_the_captured_local_not_the_macro_local() {
    qualify(
        "bare-code-capture",
        r#"
step :: (p: *s32) { p.* = p.* * 10 + 3; }
apply :: (code: Code) #expand {
    n: s32 = 200;
    #insert code;
    #insert code;
    if n != 200 `return -1;
}
probe :: () -> s32 {
    n: s32 = 1;
    code :: #code step(*n);
    apply(code);
    return n;
}
#assert #run probe() == 133;
main :: () -> s32 { return probe() - 133; }
"#,
        &[],
    );
}

#[test]
fn code_keeps_the_quoted_lvalues_through_shadows_and_generators() {
    qualify(
        "code-lexical-place",
        r#"
Box :: struct { n: s32; }
probe :: () -> s32 {
    n: s32 = 10;
    p: Box; p.n = 7;
    q :: #code n;
    m :: #code p.n;
    body :: #code {
        delta: q.type = p.n;
        n += delta;
        { n: s32 = 1; p.n += n; }
    };
    {
        n: s32 = 20;
        p: Box; p.n = 99;
        (#insert q) += 1;
        #insert -> Code { return body; }
        (#insert #run -> Code { return m; }) += 2;
        if n != 20 || p.n != 99 return 1;
        (#insert,scope() q) += 2;
        if n != 22 return 2;
    }
    if n != 18 || p.n != 10 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn a_quoted_global_beats_a_later_local_but_a_free_operand_can_bind() {
    qualify(
        "code-global",
        r#"
n: s32 = 10;
K :: 5;
V :: struct { n :: 7; }
read :: () -> s32 { return 11; }
probe :: () -> s32 {
    q :: #code n;
    total :: #code K + V.n + read() + extra;
    {
        n: s32 = 20;
        K :: 2;
        V :: struct { n :: 42; }
        read :: () -> s32 { return 66; }
        extra: s32 = 3;
        (#insert q) += 2;
        if n != 20 || (#insert total) != 26 return 1;
    }
    return n - 12;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn a_graft_can_update_two_different_locals_with_the_same_spelling() {
    qualify(
        "code-grafted-locals",
        r#"
#import "Compiler";
combine :: (a: Code, b: Code) -> Code {
    root := cast(*Code_Binary_Operator) compiler_get_nodes(a);
    root.right = compiler_get_nodes(b);
    return compiler_get_code(cast(*Code_Node)root);
}
step :: (p: *s32) -> s32 { p.* += 2; return p.*; }
main :: () -> s32 {
    n: s32 = 1;
    q :: #code (step(*n) + 2);
    {
        n: s32 = 1;
        b :: #code step(*n);
        if (#insert #run combine(q, b)) != 6 || n != 3 return 1;
    }
    return n - 3;
}
"#,
        &[],
    );
}

#[test]
fn scoped_bare_code_resolves_the_macros_local_operands() {
    qualify(
        "bare-code-insertion-scope",
        r#"
eval :: (compare: Code) -> s32 #expand {
    a: s32 = 3;
    b: s32 = 4;
    if (#insert,scope() compare) return 7;
    return 0;
}
main :: () -> s32 {
    a: s32 = 15;
    return eval(#code (a < b)) - 7;
}
"#,
        &[],
    );
}

#[test]
fn variadic_global_callables_preserve_pack_slots_in_ctfe_and_native_code() {
    qualify(
        "variadic-globals",
        r#"
value :: (x: int, items: ..int) -> int { return x + items.count; }
slot := value;
middle := (x: int, items: ..int, add := false) -> int { if add return x + 1; return x; }
probe :: () -> s32 {
    pack := int.[1, 2];
    if slot(3, 5) != 4 return 1;
    if middle(8, ..pack, true) != 9 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn positional_enum_follows_named_argument_after_any_pack() {
    qualify(
        "named-after-any-pack",
        r#"
Kind :: enum { NONE; INFO; }
emit :: inline (text: string, values: ..Any, delay: float64 = 10, kind := Kind.NONE) -> int {
    if kind != .INFO || delay != 15 return -1;
    return values.count;
}
probe :: () -> s32 {
    if emit("empty", delay = 15, .INFO) != 0 return 1;
    if emit("% %", 3, true, delay = 15, .INFO) != 2 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn expanded_middle_pack_preserves_named_and_defaulted_trailing_values() {
    qualify(
        "expand-middle-pack",
        r#"
combine :: (a: s32, items: ..s32, tail: s32 = 3) -> s32 #expand {
    sum := a * 100 + tail;
    for items sum += it * 10;
    return sum;
}
count: s32;
called :: (n: s32) -> s32 { count += 1; return n; }
last :: (a: s32, items: ..s32, tail: s32 = a + 1) -> s32 #expand { return tail; }
probe :: (v: s32) -> s32 {
    count = 0;
    if last(called(v), called(9)) != v + 1 || count != 1 return -1;
    return combine(v, 2, 4, tail=v+6) + combine(v, 2);
}
#assert #run probe(1) == 290;
main :: () -> s32 { return probe(1) - 290; }
"#,
        &[],
    );
}

#[test]
fn modify_filters_the_code_pack_and_passes_it_to_the_selected_generator() {
    qualify(
        "modify-code-pack",
        r#"
encode :: (builder: *int, a: [] $T) { builder.* += a.count; }
encode :: (builder: *int, $items: .. Code)
#modify { return items.count > 1; }
{
    builder.* += items.count;
    builder.* += #insert #run -> Code {
        result := #code 0;
        for item: items result = item;
        return result;
    };
}
probe :: () -> s32 {
    sum := 0;
    encode(*sum, u8.[1,2,3]);
    encode(*sum, 3, true, 6);
    encode(*sum, "ignored", 4);
    return xx sum - 18;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn print_vars_style_code_pack_indexes_and_forwards_unevaluated_syntax() {
    qualify(
        "code-pack",
        r#"
apply_pair :: ($args: ..Code) #expand {
    #assert args.count == 2;
    #insert args[1];
    #insert args[0];
}
forward :: ($args: ..Code) #expand { apply_pair(..args); }
record :: (p: *s32, d: s32) { p.* = p.* * 10 + d; }
main :: () -> s32 {
    n: s32;
    forward(record(*n, 1), record(*n, 2));
    return n - 21;
}
"#,
        &[],
    );
}

#[test]
fn hash_table_transfers_clean_up_the_inserted_body_before_the_loop_edge() {
    qualify(
        "table-transfers",
        r#"
#import "Hash_Table";
probe :: () -> s32 {
    t: Table(int, int);
    defer deinit(*t);
    for 1..4 table_add(*t, it, it);
    visited := 0; cleaned := 0; emitted := 0;
    for t {
        visited += 1;
        defer cleaned += 1;
        if visited == 1 continue;
        for 0..1 { break; }
        emitted += 1;
        if visited == 3 break;
    }
    if visited != 3 || cleaned != 3 || emitted != 2 return 1;
    return 0;
}
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn int128_signed_and_unsigned_divide_dispatch_the_authored_operators() {
    qualify(
        "int128-div-rem",
        r#"
#import "Basic";
probe :: () -> s32 {
    q, r, bad := unsigned_divide_with_remainder(U128.{7,0}, U128.{3,0});
    if bad || q.low != 2 || r.low != 1 return 1;
    s, t, err := signed_divide_with_remainder(S128.{0xfffffffffffffff9,-1}, S128.{3,0});
    if err || s.high != -1 || s.low != 0xfffffffffffffffe || t.low != 1 return 2;
    q, r, bad = unsigned_divide_with_remainder(q, U128.{});
    if !bad return 3;
    return 0;
}
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn map_failed_is_an_absolute_pointer_not_a_guest_address() {
    qualify(
        "map-failed",
        r#"
#import "Basic";
P :: #import "POSIX";
U :: #import "Unmapping_Allocator";
#assert P.MAP_FAILED != null;
#assert cast(u64) cast(*u8) P.MAP_FAILED == 0xffffffffffffffff;
main :: () -> s32 {
    if cast(u64) P.MAP_FAILED != 0xffffffffffffffff return 1;
    allocator := U.get_unmapping_allocator();
    p := alloc(8, allocator);
    if p == null return 2;
    free(p, allocator);
    return 0;
}
"#,
        &[],
    );
}

#[test]
fn pthread_once_accepts_contextless_c_callbacks_without_repeating_the_flag() {
    qualify(
        "pthread-once",
        r#"
P :: #import "POSIX";
hits: s32;
init :: () #c_call { hits += 1; }
main :: () -> s32 {
    once: P.pthread_once_t = P.PTHREAD_ONCE_INIT;
    if P.pthread_once(*once, init) != 0 return 1;
    if P.pthread_once(*once, init) != 0 return 2;
    return hits - 1;
}
"#,
        &[],
    );
}

#[test]
fn detached_scopes_preserve_promoted_overlays_of_constant_receivers() {
    qualify(
        "quoted-constant-overlay",
        r#"
Config :: struct { raw: int; #overlay(raw) step: int; }
step :: 99;
make :: (using $cfg: Config) -> Code { return #code (step + cfg.step); }
expression :: #run make(Config.{raw = 7});
read :: (using $cfg: Config) -> int #modify { cfg.raw += 3; return true; } {
    nested :: () -> int { return step; }
    return nested() + (#run step);
}
probe :: () -> int { return (#insert expression) + read(Config.{7}); }
#assert #run probe() == 34;
main :: () -> s32 { if probe() != 34 return 1; return 0; }
"#,
        &[],
    );
    super::reject(
        "quoted-constant-overlay-write",
        r#"
Config :: struct { raw: int; #overlay(raw) step: int; }
make :: (using $cfg: Config) -> Code { return #code { step = 2; }; }
statement :: #run make(Config.{raw = 7});
main :: () { #insert statement; }
"#,
        &[],
        "assignment target is not writable",
    );
}

#[test]
fn inserted_procedure_values_retain_the_selected_body_in_the_consumer() {
    qualify(
        "inserted-callback",
        r#"
Callback :: #type (n: s32) -> s32;
Dispatch :: struct { selected: Callback; }
advance :: (n: s32) -> s32 { return n + 5; }
make :: (using $table: Dispatch) -> Code { return #code (selected); }
expression :: #run make(Dispatch.{advance});
probe :: () -> s32 {
    callback: Callback = #insert expression;
    return callback(37);
}
#assert #run probe() == 42;
main :: () -> s32 { return probe() - 42; }
"#,
        &[],
    );
}

#[test]
fn promoted_expansion_constants_use_the_selected_value_without_a_home() {
    qualify(
        "expanded-using-constant",
        r#"
Config :: struct { step: int; enabled: bool; }
trace: int;
mark :: (n: int) -> int { trace = trace * 10 + n; return n; }
read :: (head: int, items: ..int, using $cfg: Config, dead: int, total: int = step + head + mark(3)) -> int
#modify { cfg.step += 3; cfg.enabled = true; return true; } #expand {
    #if enabled return total + step + items[0];
    else return dead;
}
probe :: () -> s32 {
    trace = 0;
    n := read(items = mark(2), dead = mark(9), cfg = Config.{7, false}, head = mark(1));
    if n != 26 || trace != 213 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    super::reject(
        "expanded-using-write",
        r#"
Config :: struct { step: int; }
write :: (using $cfg: Config) #expand { step = 9; }
main :: () { write(Config.{7}); }
"#,
        &[],
        "assignment target is not writable",
    );
}

#[test]
fn expansion_arguments_follow_live_storage_in_written_order() {
    qualify(
        "expand-export-demand",
        r#"
#add_context n: int;
trace: int;
mark :: (n: int) -> int { trace = trace * 10 + n; return n; }
expose :: () -> int #expand { `group : [] int; return mark(1); }
keep :: (x: T, y: []$T) -> int #expand { return 7; }
provide :: () -> int #expand { `number := mark(2); return 5; }
ignore :: (x: int) -> int #expand { return 7; }
first :: (x: int, y: int) -> int #expand { return x; }
none :: (xs: ..int) -> int #expand { return 7; }
forward :: (x: int = context.n) -> int #expand { return ignore(x); }
recipe :: (x: int, y: int = ignore(x)) -> int #expand { return y; }
pure :: () -> int #no_context { return forward() + recipe(context.n); }
probe :: () -> s32 {
    trace = 0;
    n := keep(expose(), group);
    if n + group.count != 7 || trace != 1 return 1;
    {
        a := first(y = provide(), x = mark(number + 1));
        if a != 3 || trace != 123 return 2;
    }
    {
        b := none(provide(), number);
        if b != 7 || size_of(type_of(number)) != 8 || trace != 123 return 3;
    }
    {
        c := ignore(ignore(provide()) + mark(4));
        if c + number != 9 || trace != 12324 return 4;
    }
    trace = 0;
    if pure() != 14 || recipe(mark(9)) != 7 || trace != 0 return 5;
    {
        d := forward(provide());
        if d != 7 || trace != 0 return 6;
    }
    {
        e := forward(provide());
        if e + number != 9 || trace != 2 return 7;
    }
    {
        f := none(mark(9), provide());
        if f + number != 9 || trace != 22 return 8;
    }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn spliced_storage_keeps_its_original_argument_live() {
    qualify(
        "spliced-storage",
        r##"
trace: int;
expose :: () -> int #expand { trace += 1; `v := 42; return 5; }
ignore :: (x: int) -> int #expand { return 7; }
probe :: () -> s32 {
    trace = 0;
    #insert "#insert \"n := ignore(expose());\";";
    p := *v;
    if n + p.* != 49 || trace != 1 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"##,
        &[],
    );
}

#[test]
fn insert_replacement_operands_follow_their_selected_expansions() {
    qualify(
        "replacement-arguments",
        r#"
trace: int;
tick :: () -> int { trace += 1; return 5; }
ignore :: (x: int) -> int #expand { return 7; }
consume :: (x: int) -> int #expand { trace += x; return x; }
relay :: (x: int, y: int, body: Code) #expand {
    #insert (break={ n := ignore(x); m := consume(y); }, continue={ k := consume(x); }) body;
}
probe :: () -> s32 {
    trace = 0;
    for i: 1..1 { relay(tick(), tick(), #code { break; }); }
    if trace != 6 return 1;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn conditional_exports_require_a_dominating_initializer_only_for_live_storage() {
    qualify(
        "conditional-export",
        r#"
#import "Basic";
trace: int;
expose :: () -> bool #expand { trace += 1; `v := 42; `k :: 6; return true; }
provide :: () -> int #expand { trace += 1; `v := 42; return 5; }
ignore :: (x: int) -> int #expand { return 7; }
condition :: (flag: bool) -> int {
    n := flag || expose();
    return trace + k + size_of(type_of(v)) + ignore(v);
}
pass :: (flag: bool) -> int {
    assert(flag, "%", expose());
    return trace + k + size_of(type_of(v));
}
paired :: (flag: bool) -> int { return ifx flag then provide()+v+trace else trace; }
probe :: () -> s32 {
    trace = 0;
    if condition(true) != 21 || pass(true) != 14 return 1;
    if paired(false) != 0 || paired(true) != 48 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    for (name, statement) in [
        ("short", "n := flag && expose(); return v;"),
        ("short-static", "n := false && expose(); return v;"),
        ("arm", "n := ifx flag then true else expose(); return v;"),
        ("address", "n := flag || expose(); p := *v; return p.*;"),
        (
            "splice",
            r#"#insert "n := flag && expose();"; p := *v; return 7;"#,
        ),
        ("details", "assert(flag, \"%\", expose()); return v;"),
    ] {
        let source = format!(
            r#"
#import "Basic";
expose :: () -> bool #expand {{ `v := 42; return true; }}
probe :: (flag: bool) -> int {{ {statement} }}
main :: () -> s32 {{ return cast(s32) probe(true); }}
"#
        );
        super::reject(
            name,
            &source,
            &[],
            "initialized by an expansion that may be skipped",
        );
    }
}

#[test]
fn expansion_exports_follow_constant_guards_and_checked_returns() {
    qualify(
        "selected-export",
        r#"
trace: int;
tick :: () -> int { trace += 1; return 3; }
use :: (x: int) -> int #expand { if false return x; return 7; }
expose :: () -> bool #expand { if false return false; `v := 42; return true; }
produce :: () -> int #expand { trace += 10; `v := 42; return 3; }
ignore :: (x: int) -> int #expand { return 7; }
read :: (b: bool) -> int #expand { if b return `v; return 5; }
probe :: () -> s32 {
    trace = 0;
    { n := true && expose(); if !n || v != 42 return 1; }
    { n := false || expose(); if !n || v != 42 return 2; }
    { n := ifx 1 then expose() else false; if !n || v != 42 return 3; }
    { n := false && expose(); if n || (ifx false then v else 5) != 5 return 4; }
    // Ordinary if still checks the formal and selects the written actual.
    if use(tick()) != 7 || trace != 1 return 5;
    // In contrast a leaf's dead read of exported storage is not a formal.
    { n := ignore(produce()); if read(false) != 5 || trace != 1 return 6; }
    { n := ignore(produce()); if read(true) != 42 || trace != 11 return 7; }
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    let dir = super::cli::program(
        "early-export",
        r#"
expose :: (flag:bool) -> int #expand { if flag return 0; `v:=42; return 5; }
read :: (p:*int) -> int { return p.*; }
probe :: (flag:bool) -> int { n:=expose(flag); return n+read(*v); }
main :: () -> s32 { return xx probe(false); }
"#,
        &[],
    );
    let output = super::cli::command(&dir, &["check", "main.jai", "-no_color"])
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && error.contains("return before initializing the local")
            && error.contains("the expansion declares the local here")
            && error.contains("before the early return"),
        "{error}"
    );
    super::reject(
        "always-early",
        r#"
expose :: () -> int #expand { if true return 8; `v := 42; return 5; }
ignore :: (x: int) -> int #expand { return 7; }
main :: () { n := ignore(expose()); x := n + v; }
"#,
        &[],
        "return before initializing the local",
    );
}

#[test]
fn assertion_expansions_test_the_condition_before_details_even_when_named_last() {
    qualify(
        "assertion-order",
        r#"
#import "Basic";
condition :: (flag:bool) -> bool #expand { ``v:=42; return flag; }
detail :: () -> string #expand { `return 9; }
local :: () -> string #expand { `answer:=42; return "detail"; }
hook :: (loc:Source_Code_Location,msg:string) -> bool { return false; }
expose :: (flag:bool) -> int #expand {
    assert(message=detail(), passed=true,, assertion_failed=hook);
    assert(message=detail(), passed=condition(flag),, assertion_failed=hook);
    return 5;
}
read :: (flag:bool) -> int { n:=expose(flag); return n + v; }
probe :: () -> s32 {
    if read(true)!=47 || read(false)!=51 return 1;
    assert(false,local(),, assertion_failed=hook);
    if answer!=42 return 2;
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 {return probe();}
"#,
        &[],
    );
}
