//! Stock stdlib operations exercised through the same source in CTFE and a native executable.

use super::cli;

fn qualify(name: &str, body: &str) {
    cli::run(&cli::program(name, body, &[]), &["-no_color"]);
}

#[test]
fn flag_formatting_preserves_type_and_every_bit() {
    qualify(
        "flag-formatting",
        r#"
#import "Basic";
Access :: enum_flags u8 { WRITE :: 2; READ :: 1; ALIAS :: READ; BOTH :: READ | WRITE; EXECUTE :: 4; }
Signed :: enum_flags s8 { READ :: 1; }
Wide :: enum_flags u64 { READ :: 1; HIGH :: 0x8000_0000_0000_0000; }
Mixed128 :: enum_flags u128 { NONE :: 0; A :: 1; HI :: 1 << 64; }
Signed128 :: enum_flags s128 { A :: 1; }
Tag :: enum s8 { NEG :: -1; }
Padded :: enum_flags u8 { LOW; _; _; TOP :: 128; }
Tag128 :: enum s128 { ZERO :: 0; NEG_HI :: -(1 << 64); }
MIXED :: Access.READ | 8;
#assert type_of(MIXED) == Access;
#assert type_of(~Signed.READ) == Signed;

inspect :: (want: *Type_Info, expected: string, values: ..Any) -> bool {
    for values if it.type != want return false;
    return tprint("[%] [%] [%]", ..values) == expected;
}
run :: (a, b: Access, s: Signed, w: Wide, h: Mixed128, sh: Signed128) -> s32 {
    if !inspect(type_info(Access), "[WRITE | READ | 128] [READ] [WRITE | 128]", a | b, a & b, a ^ b) return 1;
    if !inspect(type_info(Access), "[READ | 8] [WRITE | EXECUTE | 248] [BOTH]", MIXED, ~a, Access.BOTH) return 2;
    if !inspect(type_info(Signed), "[READ] [254] [READ | 254]", s, ~s, s | ~s) return 3;
    if !inspect(type_info(Wide), "[HIGH] [READ | 9223372036854775806] [READ | HIGH | 9223372036854775806]", w, ~w, w | ~w) return 4;
    if !inspect(type_info(Mixed128), "[18446744073709551616] [18446744073709551617] [340282366920938463463374607431768211454]", h, Mixed128.A | h, ~Mixed128.A) return 5;
    if tprint("%", ~sh) != "340282366920938463463374607431768211454" return 6;
    if tprint("% %", Tag.NEG, cast(Tag) -2) != "NEG -2" return 7;
    if tprint("% %", a & cast(Access) 0, a ^ a) != "0 0" return 8;
    if tprint("%", Tag128.NEG_HI) != "-18446744073709551616" return 9;
    if tprint("% %", cast(Padded) 2, cast(Padded) 0x87) != "2 LOW | TOP | 6" return 10;
    return 0;
}
#assert #run run(.READ, 0x83, .READ, .HIGH, .HI, .A) == 0;
main :: () -> s32 { return run(.READ, 0x83, .READ, .HIGH, .HI, .A); }
"#,
    );
}

#[test]
fn field_lookup_and_formatting_distinguish_constants_from_instance_storage() {
    qualify(
        "reflected-instance-fields",
        r#"
#import "Basic";
M :: #import "Math";
Pair :: struct {
    LIMIT :: 100;
    a: int;
    Element :: int;
    b: int;
    first :: (p: Pair) -> int { return p.a; }
}
Choice :: union kind: u8 = 1 {
    1,, narrow: u8;
    LIMIT :: 100;
    2,, wide: u32;
}
probe :: () -> s32 {
    info := type_info(Pair);
    constants := 0;
    for member: info.members {
        if !(member.flags & .CONSTANT) continue;
        constants += 1;
        found, position := get_field(info, member.name);
        if found != null || position != 0 return 1;
    }
    if constants != 3 return 2;
    field, offset := get_field(info, "b");
    if !field || offset != size_of(int) return 3;
    pair := Pair.{7, 9};
    if tprint("%", formatStruct(pair, 2)) != "{7, 9}" return 4;
    choice := Choice.{kind=2, wide=300};
    if tprint("%", choice) != "{2, 300}" return 5;

    // Math uses a reflected bool constant to recognize a matrix, then
    // reads the instance through its overlaid coefficient array.
    matrix := M.Matrix2.{_11=1, _12=2, _21=3, _22=4};
    expected := tprint("(%, %), (%, %)", matrix._11, matrix._12, matrix._21, matrix._22);
    c := context;
    c.print_style.struct_printer = M.math_struct_printer;
    push_context c {
        if tprint("%", matrix) != expected return 6;
    }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn variant_printer_sees_the_nominal_type_before_falling_back() {
    qualify(
        "variant-printer",
        r#"
#import "Basic";
Escaped :: #type,isa string;
Other :: #type,distinct int;
Pair :: struct { a, b: int; }
printer :: (builder: *String_Builder, item: Any, data: *void) -> bool {
    calls := cast(*int) data;
    calls.* += 1;
    if item.type == type_info(Pair) {
        if calls.* == 8 && (builder.initialized || builder.subsequent_buffer_size != -1) return false;
        // The printer sees the default tail once, then its own edits.
        last := builder.initial_bytes.count - 1;
        if builder.initial_bytes[last] == 0 append(builder, "pair");
        else append(builder, "again");
        builder.initial_bytes[last] = 1;
        return true;
    }
    if item.type == type_info(*Pair) {
        append(builder, "pointer");
        return true;
    }
    if item.type == type_info(FormatInt) {
        append(builder, "override");
        return true;
    }
    if item.type != type_info(Escaped) return false;
    if (cast(*string) item.value_pointer).* != "text" return false;
    if context.print_style.state_flags & .INSIDE_DATA_STRUCTURE_PRINTING append(builder, "nested");
    else append(builder, "custom");
    return true;
}
probe :: () -> s32 {
    calls := 0;
    c := context;
    c.print_style.struct_printer = printer;
    c.print_style.struct_printer_data = *calls;
    push_context c {
        value := cast(Escaped) "text";
        if tprint("%", value) != "custom" || calls != 1 return 1;
        if tprint("%", Escaped.[value]) != "[nested]" || calls != 2 return 2;
        if tprint("%", cast(Other) 42) != "42" || calls != 3 return 3;
        if tprint("%", "text") != "text" || calls != 3 return 4;
        if tprint("%", formatInt(27)) != "override" || calls != 4 return 5;
        pair := Pair.{3, 5};
        if tprint("%", formatStruct(pair)) != "{3, 5}" || calls != 5 return 6;
        if tprint("%", *pair) != "pointer" || calls != 6 return 7;
        if tprint("%", formatStruct(*pair)) != "{3, 5}" || calls != 7 return 8;
        if tprint("%", cast(*int) null) != "null" || calls != 7 return 9;
        if tprint("%", pair) != "pair" || calls != 8 return 10;
        if tprint("%", formatStruct(cast(*Pair) null)) != "(not a struct)" || calls != 9 return 11;
        if tprint("% % %", 3, pair, pair) != "3 pair again" return 12;
        builder: String_Builder;
        builder.initial_bytes[builder.initial_bytes.count - 1] = 1;
        if !print_to_builder(*builder, "%", pair) || builder_to_string(*builder,, allocator = temporary_allocator) != "again" return 13;
    }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn builder_reservations_bound_advances_to_the_exposed_space() {
    qualify(
        "builder-reservation",
        r#"
#import "Basic"()(ENABLE_ASSERT = true);
failures: int;
resume :: (loc: Source_Code_Location, message: string) -> bool {
    failures += 1;
    return false;
}
main :: () -> s32 {
    context.assertion_failed = resume;
    b: String_Builder;
    append(*b, "a");
    if !ensure_contiguous_space(*b, 2) return 1;
    if ensure_contiguous_space_and_return_available_range(*b, get_current_buffer(*b).allocated + 1).count || b.failed return 2;
    advance_through_ensured_space(*b, 2);
    if failures != 0 return 3;
    advance_through_ensured_space(*b, 1);
    if failures != 1 return 4;

    if !ensure_contiguous_space(*b, 0) return 5;
    advance_through_ensured_space(*b, 0);
    if failures != 1 return 6;
    advance_through_ensured_space(*b, 1);
    if failures != 2 return 7;

    tail := ensure_contiguous_space_and_return_available_range(*b, 1);
    if tail.count <= 1 return 8;
    advance_through_ensured_space(*b, tail.count);
    if failures != 2 || ensure_contiguous_space(*b, 0) || b.failed return 9;
    return 0;
}
"#,
    );
}

#[test]
fn copying_text_input_colors_preserves_layout_and_timing() {
    qualify(
        "text-input-colors",
        r#"
B :: #import "Basic";
Types :: struct { Window_Type :: int; Font :: int; Font_Effects :: int; Texture :: int; }
G :: #import "GetRect"()(Type_Indicator = Types);
main :: () {
    src, dest: G.Text_Input_Theme;
    src.text_color.x = .25;
    src.text_color_over.y = .5;
    src.text_color_pressed.z = .75;
    src.frame_color.w = .5;
    src.cursor_color.x = .125;
    dest.press_duration = 2;
    dest.text_insert_margin = 8;
    G.copy_text_input_colors(src, *dest);
    B.assert(dest.button_theme.text_color.x == .25 && dest.text_color_over.y == .5 && dest.text_color_pressed.z == .75);
    B.assert(dest.frame_color.w == .5 && dest.cursor_color.x == .125);
    B.assert(dest.press_duration == 2 && dest.text_insert_margin == 8);
}
"#,
    );
}

#[test]
fn struct_type_spelling_uses_reflected_parameters() {
    qualify(
        "struct-type-spelling",
        r#"
#import "Basic";
Point :: struct { x: int; }
Slot :: struct (T: Type, N: int) { data: [N] T; }
probe :: () -> s32 {
    if type_to_string(Point) != "Point" return 1;
    if type_to_string(Slot(Point, 3)) != "Slot(T=Point, N=3)" return 2;

    info := (cast(*Type_Info_Struct) type_info(Point)).*;
    info.name = "";
    if type_to_string(*info.info) != "(anonymous struct)" return 3;
    info.textual_flags = .UNION;
    if type_to_string(*info.info) != "(anonymous union)" return 4;

    slot := (cast(*Type_Info_Struct) type_info(Slot(Point, 3))).*;
    params := Type_Info_Struct_Member.[slot.specified_parameters[0], slot.specified_parameters[1]];
    params[0].offset_into_constant_storage = -1;
    slot.specified_parameters = params;
    if type_to_string(*slot.info) != "Slot(T=, N=3)" return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn integer_format_uses_the_representation_of_a_variant_chain() {
    qualify(
        "format-int-variant",
        r#"
#import "Basic";
probe :: () -> s32 {
    Units :: #type,distinct s64;
    Pixels :: #type,isa Units;
    amount: Pixels = 42;
    builder: String_Builder;
    print_integer(*builder, FormatInt.{value=amount, base=2});
    if builder_to_string(*builder) != "101010" return 1;
    if sprint("%", FormatInt.{value=amount, base=16}) != "2a" return 2;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn addressable_any_borrows_the_selected_storage() {
    qualify(
        "any-place",
        r#"
#import "Basic";
Record :: struct { number: s64; }
write :: (output: Any) {
    (cast(*Record) output.value_pointer).number = 42;
}
probe :: () -> s32 {
    records: [2]Record;
    calls: s64;
    write(records[1]);
    if records[1].number != 42 || records[0].number != 0 return 1;
    ref: Any = records[calls];
    write(ref);
    if records[0].number != 42 return 2;
    (cast(*s64) (cast(Any) records[0].number).value_pointer).* = 7;
    if records[0].number != 7 return 3;
    temp: Any = records[0].number + 1;
    if (cast(*s64) temp.value_pointer).* != 8 return 4;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn type_valued_tag_bindings_hold_relocated_descriptors() {
    qualify(
        "type-tag-descriptors",
        r#"
#import "Basic";
Uninstantiated_Tag :: struct { only: bool; }
Tagged :: union kind: Type = u16 {
    u16,, narrow: s8;
    s32,, wide: u8;
    Uninstantiated_Tag,, other: u8;
}
probe :: () -> s32 {
    info := type_info(Tagged);
    if info.tagged_union_bindings.count != 3 return 1;
    tag1: Type = u16;
    tag2: Type = s32;
    wide_index: s64;
    find_wide :: (info: *Type_Info_Struct) -> bool, s64 {
        for info.tagged_union_bindings if it.member_index == 2 return true, it.member_index;
        return false, 0;
    }
    { ok:, wide_index = find_wide(info); if !ok return 2; }
    if wide_index != 2 return 3;
    for info.tagged_union_bindings {
        if it.member_index == 1 {
            if it.constant_value != (cast(*u64) *tag1).* return 4;
        } else if it.member_index == wide_index {
            if it.constant_value != (cast(*u64) *tag2).* return 5;
        } else if it.member_index != 3 || !it.constant_value return 6;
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
fn force_casts_and_pointer_projections_use_concrete_storage() {
    qualify(
        "force-and-variant-storage",
        r#"
#import "Basic";
probe :: () -> s32 {
    Invalid :: struct { e: enum{}; }
    bad := Invalid.{e=xx,force 9};
    if cast(s64) bad.e != 9 return 1;
    Base :: struct { value: s64 = 27; }
    V :: #type,distinct Base;
    Outer :: struct { v: *V; }
    v: V;
    o := Outer.{v=*v};
    if o.v.value != 27 return 2;
    o.v.value = 42;
    if v.value != 42 return 3;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn aggregate_constants_preserve_selected_union_payloads_and_overlay_writes() {
    qualify(
        "aggregate-literal-storage",
        r#"
#import "Basic";
K :: enum { A; B; }
U :: union kind: K = .B {
    .A,, a: u32;
    .B,, b: string = "default";
}
Owner :: struct {
    using payload: U; @serialize:default
    code: s32; @"caption\nline"
    gain: float; @Range,-7,8,0.5;
}
Overlay :: struct { a,b,c,d:u8; #overlay (a) all:u32; }
BYTES :: Overlay.{all=4346721};
probe :: () -> s32 {
    u := U.{kind=.A, a=42};
    if u.kind != .A || u.a != 42 return 1;
    if sprint("%", u) != "{A, 42}" return 5;
    default: U;
    if default.kind != .B || default.b != "default" return 2;
    bytes := BYTES;
    if bytes.a != 97 || bytes.b != 83 || bytes.c != 66 || bytes.d != 0 return 3;
    if bytes.all != 4346721 || BYTES.a != 97 return 4;
    info := type_info(Owner);
    if info.members[0].notes.count != 1 || info.members[0].notes[0] != "serialize:default" return 6;
    if info.members[1].notes.count != 1 || info.members[1].notes[0] != "caption\nline" return 7;
    if info.members[2].notes.count != 1 || info.members[2].notes[0] != "Range,-7,8,0.5" return 8;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn void_marker_overlay_reserves_the_full_view_in_arrays_and_reflection() {
    qualify(
        "marker-overlay",
        r#"
Page :: struct {
    start: void;
    #overlay(start) using _: struct { offset: [128]u8; data: [64]u32; }
    used: u64;
    _: [0x100]u8;
}
#assert size_of(Page) == 384;
probe :: () -> s32 {
    pages: [2]Page;
    pages[1].used = 42;
    pages[0].data[63] = 123;
    if pages[0].data[63] != 123 || pages[1].used != 42 return 1;
    if type_info(Page).runtime_size != 384 return 2;
    if type_info(Page).members[2].offset_in_bytes != 0 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn using_overlay_promotes_named_and_anonymous_views_of_the_same_storage() {
    qualify(
        "using-overlay",
        r#"
View :: struct { item: u32; }
Record :: struct {
    head: u32;
    start: void;
    #scope_file
    hidden: u32 = 9;
    #scope_export
    #overlay(hidden) using view: View;
    #overlay(start) using _: struct { alt: u32; }
    #overlay(start) using _: struct { other: u32; }
    tail: u32;
}
#assert size_of(Record) == 12;
probe :: () -> s32 {
    r: Record;
    if r.item != 9 return 1;
    info := type_info(Record);
    if info.members[4].name != "_" || info.members[5].name != "_" return 4;
    r.tail = 7;
    r.item = 42;
    if r.view.item != 42 || r.alt != 42 return 2;
    r.other = 13;
    if r.hidden != 13 || r.tail != 7 || r.head != 0 return 3;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn case_dispatch_does_not_consume_the_outer_if_else() {
    qualify(
        "else-after-case",
        r#"
choose :: (signed: bool, size: int) -> s32 {
    out: s32;
    if signed if size == { case 1; out = 1; }
    else if size == { case 1; out = 2; }
    return out;
}
probe :: () -> s32 {
    if choose(true, 1) != 1 return 1;
    if choose(false, 1) != 2 return 2;
    if choose(false, 3) != 0 return 3;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn scan2_matches_input_before_publishing_typed_captures() {
    qualify(
        "scan2",
        r#"
#import "String";
Mode :: enum s8 { stop :: -1; start :: 1; }
probe :: () -> s32 {
    n: int;
    if !scan2("Syscall(40)", "Syscall(%)", *n) || n != 40 return 1;
    if scan2("Syscall(%)", "Syscall(40)", *n) return 2;
    if !scan2("pause", "pause") || scan2("paused", "pause") return 3;
    x, y: float; z: float64;
    if !scan2("v -1.5 0.25 1e2", "v % % %", *x, *y, *z) || x != -1.5 || y != 0.25 || z != 100 return 4;
    a: u8; b: s32;
    if !scan2("f 255//-9", "f %//%", *a, *b) || a != 255 || b != -9 return 5;
    if scan2("f 256//1", "f %//%", *a, *b) || a != 255 return 6;
    if scan2("f 1//-8!", "f %//%", *a, *b) || a != 255 || b != -9 return 7;
    name: string;
    if !scan2("name(Jane Smith)", "name(%)", *name) || name != "Jane Smith" return 8;
    if !scan2("42%", "%\\%", *n) || n != 42 return 9;
    if scan2("!", "%", *n) || scan2("9", "%", n) || scan2("9", "%", cast(*int)null) return 10;
    if scan2("9", "%") || scan2("9", "%", *n, *a) || n != 42 return 11;
    if !scan2("-9223372036854775808", "%", *n) || n != -9223372036854775808 return 12;
    if !scan2("1,2,3,4,5,6,7,8,9,10", "%,%,%,%,%,%,%,%,%,%", *n,*n,*n,*n,*n,*n,*n,*n,*n,*n) || n != 10 return 13;
    mode := Mode.start; enabled := false;
    if !scan2("stop true", "% %", *mode, *enabled) || mode != .stop || !enabled return 14;
    if scan2("start maybe", "% %", *mode, *enabled) || mode != .stop return 15;
    if scan2("unknown", "%", *mode) || mode != .stop return 16;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn string_search_distinguishes_named_byte_and_substring_arguments() {
    qualify(
        "search-names",
        include_str!("../../../../modules/String/tests/search_names.jai"),
    );
}

#[test]
fn line_split_preserves_borrowed_pieces_and_unsplit_suffix() {
    qualify(
        "line-split",
        r#"
#import "Basic";
#import "String";

check :: (input: string, limit: int, skip_empty: bool, expected: []string, offsets: []int) -> bool {
    parts := line_split(input, max_results = limit, skip_empty = skip_empty);
    defer array_free(parts);
    if parts.count != expected.count return false;
    if parts.count == 0 return parts.data == null;
    for i: 0..parts.count-1 {
        base := input.data;
        if offsets[i] > 0 base += offsets[i];
        if parts[i] != expected[i] || parts[i].data != base return false;
    }
    return true;
}

Split_Allocator :: struct {
    upstream: Allocator;
    byte: *u8;
    replacement: u8;
    first_bytes: int;
    resizes: int;
}

split_allocator :: (mode: Allocator_Mode, size: int, old_size: int, memory: *void, data: *void) -> *void {
    state := cast(*Split_Allocator) data;
    if mode == .RESIZE {
        if state.resizes == 0 {
            state.first_bytes = size;
            state.byte.* = state.replacement;
        }
        state.resizes += 1;
    }
    return state.upstream.proc(mode, size, old_size, memory, state.upstream.data);
}

check_allocator :: () -> bool {
    bytes := u8.[65, 120, 66];
    input: string = .{bytes.count, bytes.data};
    state := Split_Allocator.{upstream = context.allocator, byte = bytes.data + 1};
    push_allocator(split_allocator, *state);

    // The first allocation can change bytes between counting and filling.
    // More descriptors need checked growth; fewer must not publish unwritten slots.
    state.replacement = 10;
    if !check(input, 0, true, string.["A", "B"], int.[0, 2]) return false;
    if state.resizes != 2 || state.first_bytes != size_of(string) return false;
    state.replacement = 120;
    state.resizes = 0;
    if !check(input, 0, true, string.["AxB"], int.[0]) return false;
    return state.resizes == 1 && state.first_bytes == 2 * size_of(string);
}

probe :: () -> s32 {
    empty_strings: []string;
    empty_offsets: []int;
    // Negative signed limits are unbounded. Empty views keep the input base;
    // nonempty views borrow their exact offsets. A bare CR is not a delimiter.
    if !check("\r\nA\r\n\nB\r", -9223372036854775808, false,
              string.["", "A", "", "B\r"], int.[0, 2, 0, 6]) return 1;
    if !check("A\r\n", 0, false, string.["A", ""], int.[0, 0]) return 2;
    if !check("A\r\n", 2, true, string.["A"], int.[0]) return 3;
    if !check("\r\n\n", 0, true, empty_strings, empty_offsets) return 4;
    if !check("", 1, true, empty_strings, empty_offsets) return 5;
    if !check("", 0, false, string.[""], int.[0]) return 6;
    // Once the last slot is reached, even leading blank lines and CRLFs
    // in the remainder are retained verbatim.
    if !check("\nA\r\n\r\nB\n", 2, true,
              string.["A", "\r\nB\n"], int.[1, 4]) return 7;
    if !check("\r\nX", 1, true, string.["\r\nX"], int.[0]) return 8;
    if !check_allocator() return 9;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn scan2_rejects_enums_wider_than_the_reflected_value_before_publishing() {
    qualify(
        "scan2_enum_width",
        r#"
#import "String";
Wide_Mode :: enum u128 { OLD :: (1 << 100) + 1; NEXT :: (1 << 101) + 7; }
Word_Mode :: enum u64 { OLD :: 0; _; NEXT :: 0x8000000000000007; }
probe :: () -> s32 {
    n := 42;
    wide := Wide_Mode.OLD;
    if scan2("3/NEXT", "%/%", *n, *wide) return 17;
    if n != 42 || wide != .OLD return 18;
    word := Word_Mode.OLD;
    if scan2("3/_", "%/%", *n, *word) || n != 42 || word != .OLD return 20;
    if !scan2("3/NEXT", "%/%", *n, *word) || n != 3 || word != .NEXT return 19;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn basic_and_string_share_integer_parsing() {
    qualify(
        "integer",
        r#"
#import "Basic";
#import "String";
String :: #import "String";
probe :: () -> s32 {
    // The helper imports only Basic. The imports at program scope also
    // exercise one canonical overload identity and the qualified String API.
    signed, ok := string_to_int("-9223372036854775808");
    if !ok || signed != -9223372036854775808 return 1;
    number, valid := string_to_int("31x");
    if !valid || number != 31 return 2;
    hex, hex_ok, tail := String.string_to_int("Ff;", base = 16);
    if !hex_ok || hex != 255 || tail != ";" return 3;
    top, top_ok, rest := string_to_int("18446744073709551615!", T = u64);
    if !top_ok || top != 18446744073709551615 || rest != "!" return 4;
    _, overflow_ok, overflow_tail := string_to_int("256", 10, u8);
    if overflow_ok || overflow_tail != "256" return 5;
    cursor := "  -128;";
    parsed, cursor_ok := parse_int(*cursor, s8);
    if !cursor_ok || parsed != -128 || cursor != ";" return 6;
    prefixed, prefix_ok, prefix_tail := to_integer("+10!");
    if !prefix_ok || prefixed != 10 || prefix_tail != "!" return 7;
    expression := "-1]";
    index:, found:, expression = string_to_int(expression);
    if !found || index != -1 || expression != "]" return 8;
    token := " \t- 42;";
    decimal: (string) -> int, bool, string = string_to_int;
    n, parsed_ok, suffix := decimal(token);
    if !parsed_ok || n != -42 || suffix != ";" || suffix.data != token.data + 6 return 9;
    radix: (string, int) -> int, bool, string = String.string_to_int;
    full := "42";
    n, parsed_ok, suffix = radix(full, 10);
    if !parsed_ok || n != 42 || suffix.count || suffix.data != full.data + 2 return 10;
    for bad: string.["x31", "- ", "\n5", "9223372036854775808!"] {
        n, parsed_ok, suffix = string_to_int(bad);
        if parsed_ok || n || suffix != bad return 11;
    }
    high, high_ok, high_rest := string_to_int("340282366920938463463374607431768211455;", T = u128);
    if !high_ok || high != ~cast(u128) 0 || high_rest != ";" return 12;
    low, low_ok := string_to_int("-170141183460469231731687303715884105728", T = s128);
    if !low_ok || low != (cast(s128) 1 << 127) return 13;
    too_large := "340282366920938463463374607431768211456";
    _, fits, rejected := string_to_int(too_large, T = u128);
    if fits || rejected != too_large return 14;
    _, unsigned_ok, original := string_to_int("+42", T = u8);
    if unsigned_ok || original != "+42" return 15;
    return 0;
}
result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"#,
    );
    qualify(
        "basic-only-integer",
        r#"
#import "Basic";
probe :: () -> s32 {
    value, ok, remainder := string_to_int("002f", base = 16);
    if !ok || value != 47 || remainder.count != 0 return 1;
    return 0;
}
result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn float_prefix_exposes_status_first_and_preserves_suffix() {
    qualify(
        "float",
        r#"
#import "String";
B :: #import "Basic";
bits :: (value: float64) -> u64 { p := cast(*u64) *value; return p.*; }
probe :: () -> s32 {
    status, decimal, tail := string_to_float64_new(" \t-1.25E+2;");
    if !status || decimal != -125.0 || tail != ";" return 1;
    small_ok, small, small_tail := string_to_float64_new("+.5e-1");
    if !small_ok || small != 0.05 || small_tail.count != 0 return 2;
    prefix_ok, prefix, malformed := string_to_float64_new("2e+q");
    if !prefix_ok || prefix != 2.0 || malformed != "e+q" return 3;
    invalid, _, original := string_to_float64_new(" +.");
    if invalid || original != " +." return 4;
    _, _, empty := string_to_float64_new("");
    if empty.count != 0 return 5;
    negative_ok, negative := string_to_float64_new("-0");
    if !negative_ok || bits(negative) != 0x8000000000000000 return 6;
    inf_ok, inf, inf_tail := string_to_float64_new("+inf!");
    if !inf_ok || bits(inf) != 0x7ff0000000000000 || inf_tail != "!" return 7;
    ninf_ok, ninf := string_to_float64_new("-inf");
    if !ninf_ok || bits(ninf) != 0xfff0000000000000 return 8;
    nan_ok, nan, nan_tail := string_to_float64_new("-nan!");
    if !nan_ok || (bits(nan) & 0xfff8000000000000) != 0xfff8000000000000 || nan_tail != "!" return 9;
    huge_ok, huge, huge_tail := string_to_float64_new("526e411");
    if !huge_ok || bits(huge) != 0x7ff0000000000000 || huge_tail.count != 0 return 10;
    neg_ok, neg, neg_tail := string_to_float64_new(" -526e411K");
    if !neg_ok || bits(neg) != 0xfff0000000000000 || neg_tail != "K" return 11;
    rounded_ok, rounded, rounded_tail := string_to_float64_new("1.7976931348623159e308!");
    if !rounded_ok || bits(rounded) != 0x7ff0000000000000 || rounded_tail != "!" return 12;
    finite_ok, finite := string_to_float64_new("1.7976931348623158e308");
    if !finite_ok || bits(finite) != 0x7fefffffffffffff return 13;
    _, ok64, rest64 := B.string_to_float64(" -526e411K");
    if ok64 || rest64 != " -526e411K" return 14;
    _, ok32, rest32 := B.string_to_float("9e99!");
    if ok32 || rest32 != "9e99!" return 15;
    return 0;
}
result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn heap_releases_backing_storage_to_the_captured_parent() {
    qualify(
        "heap",
        r#"
#import "Basic";
Parent :: struct {
    live: int;
    fail: bool;
}
parent_proc :: (mode: Allocator_Mode, size: int, old_size: int, memory: *void, data: *void) -> *void {
    parent := cast(*Parent) data;
    if mode == .ALLOCATE {
        if parent.fail return null;
        result := default_allocator_proc(.ALLOCATE, size, 0, null, null);
        if result != null parent.live += 1;
        return result;
    }
    if mode == .FREE {
        default_allocator_proc(.FREE, 0, 0, memory, null);
        parent.live -= 1;
    }
    return null;
}
probe :: () -> s32 {
    default_heap := create_heap(context.allocator);
    if default_heap.proc == null || alloc(8, default_heap) == null return 12;
    destroy_heap(default_heap);

    parent: Parent;
    allocator := Allocator.{proc = parent_proc, data = *parent};
    parent.fail = true;
    failed := create_heap(allocator);
    if failed.proc != null return 1;
    destroy_heap(failed);
    parent.fail = false;
    heap := create_heap(allocator);
    if heap.proc == null || parent.live != 1 return 2;
    a := cast(*int) alloc(8, heap);
    b := alloc(32, heap);
    if a == null || b == null || parent.live != 3 return 3;
    a.* = 42;
    if heap.proc(.IS_THIS_YOURS, 0, 0, a, heap.data) != a return 4;
    if heap.proc(.IS_THIS_YOURS, 0, 0, *parent, heap.data) != null return 5;
    parent.fail = true;
    if realloc(a, 16, 8, heap) != null || a.* != 42 || parent.live != 3 return 6;
    parent.fail = false;
    new_a := cast(*int) realloc(a, 16, 8, heap);
    if new_a == null || new_a.* != 42 || parent.live != 3 return 7;
    free(b, heap);
    if parent.live != 2 return 8;
    heap.proc(.STARTUP, 0, 0, null, heap.data);
    if parent.live != 2 || new_a.* != 42 return 9;
    free(new_a, heap);
    if alloc(8, heap) == null || alloc(16, heap) == null || parent.live != 3 return 10;
    destroy_heap(heap);
    if parent.live != 0 return 11;
    return 0;
}
result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn reflection_enum_descriptors_reject_unsupported_storage_widths() {
    qualify(
        "reflection-raw",
        r#"
Reflection :: #import "Reflection";

Wide :: enum u128 { INITIAL :: (1 << 100) + 1; NEXT :: (1 << 101) + 7; }
Mode :: enum u64 { INITIAL :: 0; NEXT :: 0x8000000000000007; }
Signed :: enum s8 { INITIAL :: 0; NEGATIVE :: -7; }

probe :: () -> s32 {
    Padded :: enum u8 { A; _; _; B :: 2; }
    padding := cast(*Type_Info_Enum) type_info(Padded);
    _, bound := Reflection.enum_name_to_value(padding, "_");
    if bound || Reflection.enum_value_to_name(padding, 1) != "" return 11;
    if Reflection.enum_value_to_name(padding, 2) != "B" return 12;
    mode_info := cast(*Type_Info_Enum) type_info(Mode);
    word, found := Reflection.enum_name_to_value(mode_info, "NEXT");
    if !found || cast,no_check(u64) word != 0x8000000000000007 return 1;
    if Reflection.enum_value_to_name(mode_info, word) != "NEXT" return 2;
    missed, exists := Reflection.enum_name_to_value(mode_info, "next");
    if exists || missed != 0 || Reflection.enum_value_to_name(mode_info, 7) != "" return 3;
    mode := Mode.INITIAL;
    Reflection.set_enum_value(*mode, mode_info, word);
    if mode != .NEXT || Reflection.get_enum_value(*mode, mode_info) != word return 4;

    signed_info := cast(*Type_Info_Enum) type_info(Signed);
    negative, negative_found := Reflection.enum_name_to_value(signed_info, "NEGATIVE");
    if !negative_found || negative != -7 || Reflection.enum_value_to_name(signed_info, -7) != "NEGATIVE" return 5;
    signed := Signed.INITIAL;
    Reflection.set_enum_value(*signed, signed_info, negative);
    if signed != .NEGATIVE || Reflection.get_enum_value(*signed, signed_info) != -7 return 6;

    wide_info := cast(*Type_Info_Enum) type_info(Wide);
    wide := Wide.INITIAL;
    if wide_info.runtime_size != 16 || wide_info.names.count != 2 || wide_info.values.count != 2 return 7;
    typed, typed_found := Reflection.enum_name_to_value(Wide, "NEXT");
    if typed_found || cast(u128) typed != 0 || Reflection.enum_value_to_name(Wide.NEXT) != "" return 9;
    typed_word, word_found := Reflection.enum_name_to_value(Mode, "NEXT");
    if !word_found || typed_word != Mode.NEXT || Reflection.enum_value_to_name(typed_word) != "NEXT" return 10;
    truncated, wide_found := Reflection.enum_name_to_value(wide_info, "NEXT");
    false_name := Reflection.enum_value_to_name(wide_info, 7);
    low := Reflection.get_enum_value(*wide, wide_info);
    Reflection.set_enum_value(*wide, wide_info, 7);
    failures: s32;
    if wide_found || truncated != 0 failures |= 0x10;
    if false_name != "" failures |= 0x20;
    if low != 0 failures |= 0x40;
    if wide != .INITIAL failures |= 0x80;

    synthetic := mode_info.*;
    if Reflection.get_enum_value(*mode, *synthetic) != word return 8;
    synthetic.runtime_size = 3;
    malformed, malformed_found := Reflection.enum_name_to_value(*synthetic, "NEXT");
    if malformed_found || malformed != 0 || Reflection.enum_value_to_name(*synthetic, word) != "" failures |= 0x100;
    if Reflection.get_enum_value(*mode, *synthetic) != 0 failures |= 0x200;
    Reflection.set_enum_value(*mode, *synthetic, 0);
    if mode != .NEXT failures |= 0x400;
    return failures;
}

result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn reflection_parsing_checks_enum_width_before_consuming_input() {
    qualify(
        "reflection-application",
        r#"
#import "Reflection";

Mode :: enum u64 { INITIAL :: 0; NEXT :: 0x8000000000000007; }
Wide :: enum u128 { INITIAL :: (1 << 100) + 1; NEXT :: (1 << 101) + 7; }
Settings :: struct { mode: Mode; wide: Wide = .INITIAL; }

probe :: () -> s32 {
    settings: Settings;
    mode := Any.{type_info(Mode), *settings.mode};
    text := "NEXT rest";
    if !set_value_from_string(mode, *text) || settings.mode != .NEXT || text != " rest" return 1;
    wide := Any.{type_info(Wide), *settings.wide};
    text = "NEXT rest";
    if set_value_from_string(wide, *text) || settings.wide != .INITIAL || text != "NEXT rest" return 2;
    text = "7 rest";
    if set_value_from_string(wide, *text) || settings.wide != .INITIAL || text != "7 rest" return 3;
    info := cast(*Type_Info_Enum) type_info(Mode);
    synthetic := info.*;
    synthetic.runtime_size = 3;
    wrong := Any.{*synthetic, *settings.mode};
    if set_value_from_string(wrong, *text) || settings.mode != .NEXT || text != "7 rest" return 4;
    return 0;
}

result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn reflection_sets_scalar_values_from_a_string_cursor() {
    qualify(
        "reflection-parse",
        r#"
#import "Reflection";
Mode :: enum u8 { LEFT :: 2; RIGHT :: 254; }
probe :: () -> s32 {
    component: u8;
    argument := Any.{type_info(u8), *component};
    arg := *argument;
    tail := "255 127 0";
    if !set_value_from_string(arg.*, *tail) || component != 255 || tail != " 127 0" return 1;
    tail = "256 rest";
    if set_value_from_string(arg.*, *tail) || component != 255 || tail != " rest" return 2;

    index: s64;
    period: float32;
    delay: float64;
    tail = "-7 0.125 1.5e+1;";
    if !set_value_from_string(Any.{type_info(s64), *index}, *tail) || index != -7 return 3;
    if !set_value_from_string(Any.{type_info(float32), *period}, *tail) || period != 0.125 return 4;
    if !set_value_from_string(Any.{type_info(float64), *delay}, *tail) || delay != 15.0 || tail != ";" return 5;

    name: string;
    flag: bool;
    tail = "\"two words\"true;";
    bytes := tail.data;
    if !set_value_from_string(Any.{type_info(string), *name}, *tail) return 6;
    if name != "two words" || name.data != bytes + 1 return 7;
    if !set_value_from_string(Any.{type_info(bool), *flag}, *tail) || !flag || tail != ";" return 8;
    if !set_value_from_string(Any.{type_info(bool), *flag}, "false") || flag return 9;
    if set_value_from_string(Any.{type_info(string), *name}, "bare") || name != "two words" return 10;

    tail = "\"unfinished";
    if set_value_from_string(Any.{type_info(string), *name}, *tail) return 11;
    if name != "two words" || tail != "unfinished" return 12;

    mode: Mode;
    setting := Any.{type_info(Mode), *mode};
    if !set_value_from_string(setting, "RIGHT") || mode != .RIGHT return 13;
    tail = "17 unknown";
    if !set_value_from_string(setting, *tail) || cast(u8) mode != 17 || tail != " unknown" return 14;
    if set_value_from_string(setting, *tail) || cast(u8) mode != 17 || tail.count != 0 return 15;
    tail = "256 RIGHT";
    if set_value_from_string(setting, *tail) || cast(u8) mode != 17 || tail != " RIGHT" return 16;
    if !set_value_from_string(setting, *tail) || mode != .RIGHT return 17;

    wide: s128 = 1 << 64;
    if !set_value_from_string(Any.{type_info(s128), *wide}, "-7") || wide != -7 return 18;
    positive: u128 = 1 << 64;
    unsigned := Any.{type_info(u128), *positive};
    if !set_value_from_string(unsigned, "7") || positive != 7 return 19;
    tail = "-1 next";
    if set_value_from_string(unsigned, *tail) || positive != 7 || tail != " next" return 20;
    tail = "9223372036854775808";
    if set_value_from_string(unsigned, *tail) || positive != 7 || tail != "9223372036854775808" return 21;
    tail = "\"a\\\"tail";
    if !set_value_from_string(Any.{type_info(string), *name}, *tail) || name != "a\\" || tail != "tail" return 22;
    Wide_Mode :: enum u128 { OFF; ON; }
    state := Wide_Mode.OFF;
    tail = "ON next";
    if set_value_from_string(Any.{type_info(Wide_Mode), *state}, *tail) || state != .OFF || tail != "ON next" return 23;
    return 0;
}
result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn reflection_upcasts_and_checked_integer_store_preserve_layout() {
    qualify(
        "reflection",
        r#"
Reflection :: #import "Reflection";
count_size :: (info: *Type_Info, kind: Type_Info_Tag) -> int {
    if info.type != kind return -1;
    return info.runtime_size;
}
probe :: () -> s32 {
    a := type_info([4]u16);
    s := type_info(string);
    i := type_info(u8);
    if count_size(a, .ARRAY) != size_of([4]u16) return 1;
    if count_size(s, .STRING) != size_of(string) return 2;
    if count_size(i, .INTEGER) != size_of(u8) return 3;
    slot: u8 = 8;
    val: s64 = 255;
    ok, lo, hi := Reflection.range_check_and_store(val, i, *slot);
    if !ok || lo != 0 || hi != 255 || slot != 255 return 4;
    val = 256;
    overflow, _, _ := Reflection.range_check_and_store(val, i, *slot);
    if overflow || slot != 255 return 5;
    full: u64 = 1;
    val = -1;
    signed_to_unsigned, min, max := Reflection.range_check_and_store(val, type_info(u64), *full);
    if signed_to_unsigned || min != 0 || max != 9223372036854775807 || full != 1 return 6;
    biggest: u64 = 18446744073709551615;
    fit, ulo, uhi := Reflection.range_check_and_store(biggest, type_info(u64), *full);
    if !fit || ulo != 0 || uhi != biggest || full != biggest return 7;
    narrow: s8;
    val = -128;
    fits, lower, upper := Reflection.range_check_and_store(val, type_info(s8), *narrow);
    if !fits || lower != -128 || upper != 127 || narrow != -128 return 8;
    wide: s128 = -1;
    stored, low128, high128 := Reflection.range_check_and_store(biggest, type_info(s128), *wide);
    if !stored || low128 != 0 || high128 != biggest || wide != cast(s128) biggest return 9;
    return 0;
}
result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn basic_peek_accepts_borrowed_array_views() {
    qualify(
        "peek",
        r#"
#import "Basic";
Token :: struct { loc: int; }
probe :: () -> s32 {
    values: [2]Token;
    values[0].loc = 7;
    values[1].loc = 19;
    view: []Token = values;
    if peek(view).loc != 19 || peek(values).loc != 19 return 1;
    peek_pointer(view).loc = 23;
    if values[1].loc != 23 return 2;
    resizable: [..]Token;
    resizable.data = view.data;
    resizable.count = view.count;
    if peek(resizable).loc != 23 || peek_pointer(resizable).loc != 23 return 3;
    return 0;
}
result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"#,
    );
}

#[test]
fn text_file_handler_can_consume_physical_lines_from_a_string() {
    qualify(
        "line-cursor",
        r##"
Text :: #import "Text_File_Handler";
probe :: () -> s32 {
    source := "# comment \r\n\n  final\r";
    first, ok1 := Text.consume_next_line(*source);
    if !ok1 || first != "# comment " return 1;
    blank, ok2 := Text.consume_next_line(*source);
    if !ok2 || blank.count != 0 return 2;
    final, ok3 := Text.consume_next_line(*source);
    if !ok3 || final != "  final\r" || source.count != 0 return 3;
    _, ok4 := Text.consume_next_line(*source);
    if ok4 return 4;
    handler: Text.Text_File_Handler;
    Text.start_from_memory(*handler, "fixture", "", "[7]\r\n\n text #comment\r\n");
    content, found := Text.consume_next_line(*handler);
    if !found || content != " text" || handler.version != 7 || handler.line_number != 3 return 5;
    return 0;
}
result :: #run probe();
#assert result == 0;
main :: () -> s32 { return probe(); }
"##,
    );
}

#[test]
fn file_and_text_file_handler_can_be_imported_together() {
    qualify(
        "file-and-text-handler",
        r#"
#import "File";
#import "Text_File_Handler";

Input :: struct { file: File; }
main :: () -> s32 {
    path :: "sample.txt";
    if !write_entire_file(path, "[7]\nvalue\n") return 1;
    input: Input;
    opened: bool;
    input.file, opened = file_open(path);
    if !opened return 2;
    file_close(*input.file);

    reader: Text_File_Handler;
    if !start_file(*reader, "sample", path) return 3;
    defer deinit(*reader);
    line, found := consume_next_line(*reader);
    if !found || line != "value" || reader.version != 7 return 4;
    return 0;
}
"#,
    );
}
