//! Load the stock modules through the CLI; check the same pure-Jai operations in #run and native code.
#![cfg(target_os = "linux")]

use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;

use jai_test_support::TestRoot;

use super::cli;

fn run(dir: &Path, source: &str) {
    fs::write(dir.join("main.jai"), source).expect("write stdlib fixture");
    cli::run(dir, &["--jobs", "1", "-quiet", "--color", "never"]);
}

#[test]
fn integer_prefix_parser_keeps_a_borrowed_suffix() {
    run(
        &TestRoot::new("parse"),
        r#"
Basic :: #import "Basic";
String :: #import "String";
probe :: () -> s32 {
    text := "-42!";
    value, ok, suffix := Basic.to_integer(text);
    if !ok || value != -42 || suffix != "!" || suffix.data != text.data + 3 return 1;
    value, ok, suffix = String.to_integer("ff!", base = 16);
    if !ok || value != 255 || suffix != "!" return 2;
    token := " \t+1011!";
    value, ok = String.parse_int(*token, base = 2);
    if !ok || value != 11 || token != "!" return 3;
    token = " 9223372036854775808!";
    value, ok = String.parse_int(*token);
    if ok || value != 0 || token != "9223372036854775808!" return 4;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn ascii_alnum_includes_underscore() {
    run(
        &TestRoot::new("alnum"),
        r#"
Basic :: #import "Basic";
String :: #import "String";
probe :: () -> s32 {
    byte_underscore: u8 = #char "_";
    int_underscore: int = #char "_";
    if !Basic.is_alnum(byte_underscore) || !String.is_alnum(byte_underscore) return 1;
    if !Basic.is_alnum(int_underscore) || !String.is_alnum(int_underscore) return 1;
    if !Basic.is_alnum(#char "A") || !Basic.is_alnum(#char "z") || !Basic.is_alnum(#char "9") return 2;
    if Basic.is_alnum(255) || String.is_alnum(-1) || Basic.is_alnum(351) return 3;
    if Basic.is_alnum(#char ".") || String.is_alnum(#char "-") || Basic.is_alnum(#char " ") return 3;
    if Basic.is_alpha(#char "9") || Basic.is_alpha(byte_underscore) || String.is_digit(int_underscore) return 3;
    byte: u8 = #char "0";
    if !Basic.is_digit(byte) || !String.is_digit(57) return 4;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn ascii_predicates_as_callbacks() {
    run(
        &TestRoot::new("pred"),
        r#"
#import "Basic";
S :: #import "String";
apply :: (b: u8, test: (c: u8) -> bool) -> bool { return test(b); }
probe :: () -> s32 {
    if !apply(32, is_space) || apply(65, S.is_space) return 1;
    if !apply(65, is_alpha) || !apply(48, S.is_alnum) return 2;
    if apply(31, S.is_print) || !apply(48, is_digit) return 3;
    wide: (c: int) -> bool = is_space;
    if !wide(9) || wide(288) || is_space(288) || is_space(-1) return 4;
    if !is_space(32) || !is_alpha(#char "a") || is_alnum(255) || !is_print(32) return 5;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn break_by_spaces_borrows_the_remainder() {
    run(
        &TestRoot::new("words"),
        r#"
#import "String";
probe :: () -> s32 {
    line := "\t item  \t a  b c";
    word, rest := break_by_spaces(line);
    if word != "item" || rest != "a  b c" return 1;
    if word.data != line.data + 2 || rest.data != line.data + 10 return 2;
    word, rest = break_by_spaces("a=b");
    if word != "a=b" || rest.count return 3;
    word, rest = break_by_spaces(" \t\r\n");
    if word.count || rest.count return 4;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn aligned_arrays_free_the_allocator_base() {
    run(
        &TestRoot::new("aligned"),
        r#"
#import "Basic";
Entry :: struct { value: int = 17; }
Wide :: struct { value: int = 29 #align 64; }
Storage :: struct {
    bytes: [256]u8;
    base: *u8;
    calls: s64;
    freed_base: bool;
}
misaligned_owner :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, ptr: *void) -> *void {
    state := cast(*Storage) ptr;
    if mode == .ALLOCATE {
        state.calls += 1;
        if size > state.bytes.count - 1 return null;
        state.base = state.bytes.data;
        if cast(u64) state.base % 2 == 0 state.base += 1;
        return state.base;
    }
    if mode == .FREE state.freed_base = memory == cast(*void) state.base;
    return null;
}
probe :: () -> s32 {
    state: Storage;
    owner := Allocator.{misaligned_owner, *state};
    items, base := NewArray(4, Entry, alignment = 64, allocator = owner);
    if base != cast(*void) state.base || items.data == cast(*Entry) base return 1;
    if items.count != 4 || cast(u64) items.data % 64 != 0 return 2;
    if items[0].value != 17 || items[3].value != 17 return 3;
    free(base, owner);
    if !state.freed_base return 4;
    invalid, invalid_base := NewArray(4, Entry, alignment = 24, allocator = owner);
    if invalid.count != 0 || invalid_base != null return 5;
    over, over_base := NewArray(S64_MAX, Entry, alignment = 64, allocator = owner);
    if over.count != 0 || over_base != null || state.calls != 1 return 6;
    normal := NewArray(4, Entry);
    defer array_free(normal);
    if normal.count != 4 || normal[3].value != 17 return 7;
    // A byte allocator need not align an int. Request natural alignment
    // explicitly, and release the original pointer rather than the view.
    state.freed_base = false;
    natural, raw := NewArray(1, Entry, alignment = -1, allocator = owner);
    if !natural.data || cast(u64) natural.data % align_of(Entry) != 0 return 8;
    if natural[0].value != 17 return 9;
    free(raw, owner);
    if !state.freed_base return 10;
    state.freed_base = false;
    wide := NewArray(2, Wide, allocator = owner);
    if !wide.data || cast(u64) wide.data % 64 != 0 || wide[1].value != 29 return 11;
    free(wide.data, owner);
    if !state.freed_base return 12;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn default_new_array_exposes_the_owner_base_without_requiring_it() {
    run(
        &TestRoot::new("array-owner-base"),
        r#"
Basic :: #import "Basic";
Entry :: struct { value: int = 17; }
Wide :: struct { value: int = 29 #align 64; }
Empty :: struct {}
Storage :: struct {
    bytes: [256]u8 #align 64;
    base: *u8;
    allocated, released, requested: s64;
    wrong_free: bool;
}
owner_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    state := cast(*Storage) data;
    if mode == .ALLOCATE {
        state.allocated += 1;
        state.requested = size;
        if size > state.bytes.count - 16 return null;
        // Satisfies ordinary alignment but guarantees that Wide moves.
        state.base = state.bytes.data + 16;
        state.base.* = 165;
        return state.base;
    }
    if mode == .FREE {
        state.released += 1;
        if memory != cast(*void) state.base state.wrong_free = true;
    }
    return null;
}
Pair :: struct { view: []Entry; base: *void; }
selected :: #procedure_of_call(Basic.NewArray(2, Entry, true));
probe :: () -> s32 {
    state: Storage;
    owner := Allocator.{owner_proc, *state};
    pair: Pair;
    ctx := context;
    ctx.allocator = owner;
    push_context ctx {
        // Same typed assignment and argument list as a channel caller.
        pair.view, pair.base = Basic.NewArray(2, Entry, true);
    }
    if pair.view.count != 2 || pair.view[1].value != 17 return 1;
    if pair.base != cast(*void) state.base || cast(*void) pair.view.data != pair.base return 2;
    if state.allocated != 1 || state.requested != 2 * size_of(Entry) return 3;
    Basic.free(pair.base, owner);

    one: []Entry = Basic.NewArray(2, Entry, false, allocator = owner);
    if one.count != 2 || cast(*u8) one.data != state.base || (cast(*u8) one.data).* != 165 return 4;
    if state.allocated != 2 || state.requested != 2 * size_of(Entry) return 5;
    Basic.free(one.data, owner);

    two, raw := selected(2, true, owner);
    if two.count != 2 || two[0].value != 17 || raw != cast(*void) state.base return 6;
    Basic.free(raw, owner);

    wide, wide_base := Basic.NewArray(2, Wide, allocator = owner);
    if wide.count != 2 || cast(u64) wide.data % 64 != 0 || wide[1].value != 29 return 7;
    if wide_base != cast(*void) state.base || wide_base == cast(*void) wide.data return 8;
    if state.requested != 2 * size_of(Wide) + 63 + size_of(*void) return 9;
    Basic.free(wide_base, owner);
    typed := Basic.NewArray(2, Wide, allocator = owner);
    if typed.count != 2 || typed[0].value != 29 return 10;
    Basic.free(typed.data, owner);

    empty_type, anchor := Basic.NewArray(3, Empty, false, allocator = owner);
    if empty_type.count != 3 || !anchor || anchor != cast(*void) state.base return 11;
    if cast(*void) empty_type.data != anchor || state.requested != 1 return 12;
    Basic.free(anchor, owner);
    if state.allocated != 6 || state.released != 6 || state.wrong_free return 13;

    nothing, null_base := Basic.NewArray(0, Entry, allocator = owner);
    if nothing.count != 0 || nothing.data != null || null_base != null return 14;
    nothing, null_base = Basic.NewArray(-1, Entry, allocator = owner);
    if nothing.count != 0 || nothing.data != null || null_base != null return 15;
    nothing, null_base = Basic.NewArray(Basic.S64_MAX, Entry, allocator = owner);
    if nothing.count != 0 || nothing.data != null || null_base != null return 16;
    too_wide, null_wide := Basic.NewArray(Basic.S64_MAX / size_of(Wide), Wide, allocator = owner);
    if too_wide.count != 0 || too_wide.data != null || null_wide != null || state.allocated != 6 return 17;
    failed, failed_base := Basic.NewArray(256, Entry, allocator = owner);
    if failed.count != 0 || failed.data != null || failed_base != null return 18;
    if state.allocated != 7 || state.released != 6 || state.wrong_free return 19;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn array_reset_releases_owned_slice_and_clears_header() {
    run(
        &TestRoot::new("array-reset"),
        r#"
#import "Basic";
State :: struct { released: int; }
tracking :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    s := cast(*State) data;
    if mode == .FREE s.released += 1;
    backing := context.default_allocator;
    return backing.proc(mode, size, old_size, memory, backing.data);
}
probe :: () -> s32 {
    state: State;
    ctx := context;
    ctx.allocator = .{tracking, *state};
    push_context ctx {
        a := NewArray(4, u8);
        if a.count != 4 || a.data == null return 1;
        array_reset(*a);
        if a.count != 0 || a.data != null || state.released != 1 return 2;
        array_reset(*a);
        if state.released != 1 return 3;
        d: [..]u8;
        array_add(*d, 7);
        array_reset(*d);
        if d.count != 0 || d.data != null || d.allocated != 0 || state.released != 2 return 4;
    }
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn builder_flattens_into_the_selected_allocator() {
    run(
        &TestRoot::new("builder"),
        r#"
#import "Basic";
Owner :: struct { size: s64; }
owner_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, ptr: *void) -> *void {
    owner := cast(*Owner) ptr;
    if mode == .ALLOCATE {
        owner.size = size;
        return alloc(size);
    }
    if mode == .FREE {
        owner.size = 0;
        free(old_memory);
    }
    return null;
}
probe :: () -> s32 {
    state: Owner;
    owner := Allocator.{proc = owner_proc, data = *state};
    builder: String_Builder;
    append(*builder, "note");
    text := builder_to_string(*builder, allocator = owner, extra_bytes_to_prepend = 1, do_reset = false);
    if text.count != 5 || state.size != 5 || builder_string_length(*builder) != 4 return 1;
    text[0] = #char "a";
    if text != "anote" return 2;
    free(text.data, owner);
    if state.size != 0 return 3;
    old := builder_to_string(*builder);
    defer free(old.data);
    if old != "note" || builder_string_length(*builder) != 0 return 4;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn caps_query_returns_flags_and_provider_name() {
    run(
        &TestRoot::new("caps"),
        r#"
#import "Basic";
Owner :: struct { called: bool; }
owner_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, output: *void, ptr: *void) -> *void {
    if mode != .CAPS return null;
    owner := cast(*Owner) ptr;
    owner.called = true;
    (cast(*string) output).* = "Example";
    return cast(*void) cast(u64) Allocator_Caps.FREE;
}
probe :: () -> s32 {
    owner: Owner;
    caps, name := get_capabilities(Allocator.{owner_proc, *owner});
    if !owner.called || caps != .FREE || name != "Example" return 1;
    caps, name = get_capabilities(.{});
    if caps != .NONE || name.count != 0 return 2;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn sort_and_string_share_one_comparator() {
    run(
        &TestRoot::new("sort"),
        r#"
#import "Basic";
#import "Sort";
#import "String";
Sort :: #import "Sort";
String :: #import "String";
probe :: () -> s32 {
    values := string.["ab", "b", "a", "", "a"];
    quick_sort(values, compare_strings);
    if values[0] != "" || values[1] != "a" || values[2] != "a" || values[3] != "ab" || values[4] != "b" return 1;
    if Sort.compare_strings("a", "ab") != -1 || String.compare_strings("ab", "a") != 1 return 2;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn random_float_range_uses_both_state_forms() {
    run(
        &TestRoot::new("random"),
        r#"
#import "Basic";
#import "Random";
probe :: () -> s32 {
    state: Random_State;
    random_seed(*state, 42);
    sample: float = random_get_within_range(*state, -2.0, 3.0);
    if sample < -2 || sample > 3 return 1;
    ambient: float = random_get_within_range(4, 4);
    if ambient != 4 return 2;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn signed_seed_retains_both_words_and_the_clock_type_keeps_its_operators() {
    run(
        &TestRoot::new("signed_seed"),
        r#"
Basic :: #import "Basic";
#import "Random";
#assert Basic.Apollo_Time != Basic.S128;
#assert size_of(Basic.Apollo_Time) == 16 && align_of(Basic.Apollo_Time) == align_of(Basic.S128);
START :: Basic.Apollo_Time.{42, -1};
probe :: () -> s32 {
    value := cast(Basic.S128) START;
    if value.low != 42 || value.high != -1 return 1;
    roundtrip := cast(Basic.Apollo_Time) value;
    if roundtrip.low != 42 || roundtrip.high != -1 return 2;
    state: Random_State;
    random_seed(*state, value);
    if state.low != 42 || state.high != 0xffffffffffffffff return 3;
    random_seed(value);
    if random_get() != random_get(*state) return 4;
    random_seed(*state, Basic.S128.{});
    if !state.low && !state.high return 5;
    t := Basic.seconds_to_apollo(2) - Basic.seconds_to_apollo(1);
    if t.low != 1000000000000000 || t.high != 0 return 6;
    t += t;
    if t != Basic.seconds_to_apollo(2) return 7;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 {
    state: Random_State;
    random_seed(*state, cast(Basic.S128) Basic.current_time_consensus());
    return probe();
}
"#,
    );
}

#[test]
fn apollo_epoch_and_invalid_time_are_typed_constants() {
    run(
        &TestRoot::new("apollo"),
        r#"
#import "Basic";
#assert type_of(APOLLO_TIME_INVALID) == Apollo_Time;
#assert type_of(APOLLO_TIME_FOR_JAN_1_1970) == Apollo_Time;
lookup :: () -> success: bool, time := APOLLO_TIME_INVALID { return false; }
parse :: () -> Apollo_Time, is_utc := false { return APOLLO_TIME_INVALID; }
NTP_EPOCH : Apollo_Time : #run calendar_to_apollo(.{year = 1900});
probe :: () -> s32 {
    interval :: #run seconds_to_apollo(10);
    #assert type_of(interval) == Apollo_Time;
    if NTP_EPOCH.low != 6_197_634_036_160_823_296 || NTP_EPOCH.high != -118981 return 11;
    if interval != Apollo_Time.{10_000_000_000_000_000, 0} return 12;

    ok, missing := lookup();
    if ok || missing.high != S64_MIN || missing.low != 0 return 1;
    parsed, utc := parse();
    if utc || parsed != missing return 2;

    unix :: APOLLO_TIME_FOR_JAN_1_1970;
    if unix != seconds_to_apollo(14_182_941) return 3;
    epoch := to_calendar(unix, .UTC);
    if epoch.year != 1970 || epoch.month_starting_at_0 != 0 || epoch.day_of_month_starting_at_0 != 0 return 4;
    if epoch.hour != 0 || epoch.minute != 0 || epoch.second != 0 || epoch.millisecond != 0 return 5;
    origin := to_calendar(Apollo_Time.{}, .UTC);
    if origin.year != 1969 || origin.month_starting_at_0 != 6 || origin.day_of_month_starting_at_0 != 19 return 6;
    if origin.hour != 20 || origin.minute != 17 || origin.second != 39 || origin.millisecond != 0 return 7;
    before := to_calendar(unix - milliseconds_to_apollo(1), .UTC);
    if before.year != 1969 || before.second != 59 || before.millisecond != 999 return 8;
    for -1..1 {
        t := milliseconds_to_apollo(it);
        if calendar_to_apollo(to_calendar(t, .UTC)) != t return 9;
        if calendar_to_apollo(to_calendar(unix + t, .UTC)) != unix + t return 10;
    }
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn file_modtime_uses_the_apollo_epoch_and_preserves_nanoseconds() {
    use std::time::{Duration, UNIX_EPOCH};

    let fixture = TestRoot::new("apollo-file");
    let origin = UNIX_EPOCH - Duration::from_secs(14_182_941);
    let tick = Duration::from_nanos(1);
    for (name, time) in [
        ("before", origin - tick),
        ("zero", origin),
        ("after", origin + tick),
        ("unix", UNIX_EPOCH),
    ] {
        fs::File::create(fixture.join(name))
            .unwrap()
            .set_modified(time)
            .unwrap();
    }
    run(
        &fixture,
        r#"
#import "Basic";
#import "File";
check_time :: (path: string, expected: Apollo_Time) -> bool {
    t, _, ok := file_modtime_and_size(path);
    return ok && t == expected;
}
main :: () -> s32 {
    if !check_time("before", nanoseconds_to_apollo(-1)) return 1;
    if !check_time("zero", Apollo_Time.{}) return 2;
    if !check_time("after", Apollo_Time.{1_000_000, 0}) return 3;
    if !check_time("unix", APOLLO_TIME_FOR_JAN_1_1970) return 4;
    return 0;
}
"#,
    );
}

#[test]
fn apollo_conversions_report_range_not_exactness() {
    run(
        &TestRoot::new("apollo-units"),
        r#"
#import "Basic";
probe :: () -> s32 {
    seconds, ok := to_seconds(milliseconds_to_apollo(-1500));
    if !ok || seconds != -1 return 1;
    millis, ok_ms := to_milliseconds(microseconds_to_apollo(1500), true);
    if !ok_ms || millis != 2 return 2;
    micros, ok_us := to_microseconds(nanoseconds_to_apollo(-1500), true);
    if !ok_us || micros != -1 return 3;
    if to_seconds(milliseconds_to_apollo(-1501), true) != -2 return 4;
    if to_nanoseconds(Apollo_Time.{1_499_999, 0}, true) != 1 return 5;

    lo := nanoseconds_to_apollo(S64_MIN);
    hi := nanoseconds_to_apollo(S64_MAX);
    half :: Apollo_Time.{500_000, 0};
    tick :: Apollo_Time.{1, 0};
    min_ns, min_ok := to_nanoseconds(lo - half, true);
    if !min_ok || min_ns != S64_MIN return 6;
    max_ns, max_ok := to_nanoseconds(hi + half);
    if !max_ok || max_ns != S64_MAX return 7;
    _, fits_hi := to_nanoseconds(hi + half, true);
    _, fits_lo := to_nanoseconds(lo - half - tick, true);
    if fits_hi || fits_lo return 8;
    _, too_large := to_seconds(seconds_to_apollo(S64_MAX) + seconds_to_apollo(1));
    _, too_small := to_seconds(seconds_to_apollo(S64_MIN) - seconds_to_apollo(1));
    _, invalid := to_seconds(APOLLO_TIME_INVALID);
    if too_large || too_small || invalid return 9;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn apollo_operators_carry_and_borrow_between_words() {
    run(
        &TestRoot::new("apollo_ops"),
        r#"
Basic :: #import "Basic";
probe :: () -> s32 {
    a := Basic.Apollo_Time.{low = 0xffffffffffffffff, high = 0};
    b := Basic.Apollo_Time.{low = 2, high = 0};
    c := Basic.Apollo_Time.{low = 1, high = 1};
    if !Basic.operator ==(Basic.operator +(a, b), c) return 1;
    if !Basic.operator ==(Basic.operator -(c, b), a) return 2;
    if !Basic.operator <(a, c) return 3;
    if Basic.operator ==(c, a) return 4;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn apollo_scaling_keeps_the_time_type_and_both_words() {
    run(
        &TestRoot::new("apollo_scale"),
        r#"
#import "Basic";
probe :: () -> s32 {
    time := Apollo_Time.{1_000_000, 0};
    time *= 1_000_000_000_000_000;
    if time != seconds_to_apollo(1_000_000) return 1;
    time += Apollo_Time.{1, 0};
    time /= cast(s64) -4;
    if time != seconds_to_apollo(-250_000) return 2;

    tick :: Apollo_Time.{2_000_000_000, 0};
    fraction: u32 = 0xffff_ffff;
    total: Apollo_Time;
    total += tick * fraction;
    offset := (total + tick) / 2;
    us, fits := to_microseconds(offset);
    if !fits || us != 4_294_967_296 return 3;
    back := cast(s64) -2 * offset;
    #assert type_of(back) == Apollo_Time;
    if back + total + tick != Apollo_Time.{} return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn pools_follow_basics_program_wide_memory_debugger() {
    let body = r#"
P :: #import "Pool";
F :: #import "Flat_Pool";
probe :: () -> s32 {
    pool: P.Pool;
    flat: F.Flat_Pool;
    p := cast(*int) P.get(*pool, 8);
    f := cast(*int) F.get(*flat, 8);
    if p == null || f == null return 1;
    p.* = 17;
    f.* = 29;
    if p.* != 17 || f.* != 29 return 2;
    pool_block := pool.first_block;
    flat_block := flat.first_block;
    P.reset(*pool);
    F.reset(*flat);
    if pool.first_block != pool_block || flat.first_block != flat_block return 3;
    P.release(*pool);
    F.fini(*flat);
    if pool.first_block || flat.first_block return 4;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#;
    for (name, flags) in [
        (
            "pools-default",
            "#import \"Basic\";\n#assert !Basic.MEMORY_DEBUGGER_ENABLED;",
        ),
        (
            "pools-tracked",
            "#import \"Basic\"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);\n#assert Basic.MEMORY_DEBUGGER_ENABLED;",
        ),
    ] {
        run(&TestRoot::new(name), &format!("Basic :: {flags}{body}"));
    }
}

#[test]
fn recursive_file_walk_visits_a_directory_identity_only_once() {
    let fixture = TestRoot::new("file-walk");
    fs::create_dir_all(fixture.join("tree/child")).expect("create directory tree");
    fs::write(fixture.join("tree/child/marker.txt"), b"content").expect("write marker");
    symlink("..", fixture.join("tree/child/loop")).expect("link to parent");
    symlink("child", fixture.join("tree/child_alias")).expect("link to child");
    run(
        &fixture,
        r#"
#import "Basic";
#import "File_Utilities";
count_marker :: (info: *File_Visit_Info, count: *s64) {
    if info.short_name == "marker.txt" count.* += 1;
}
main :: () -> s32 {
    count: s64;
    if !visit_files("tree", true, *count, count_marker, follow_directory_symlinks = true) return 1;
    if count != 1 return 2;
    return 0;
}
"#,
    );
}
