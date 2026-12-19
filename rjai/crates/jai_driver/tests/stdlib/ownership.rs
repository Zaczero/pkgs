//! Public stdlib operations whose ownership or cost changes across a call boundary.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use super::cli;

fn qualify(name: &str, body: &str) {
    cli::run(&cli::program(name, body, &[]), &[
        "-j",
        "1",
        "-no_color",
        "-quiet",
    ]);
}

#[test]
fn command_line_arguments_allocate_once_and_free_through_the_original_context() {
    let root = cli::program(
        "command-line-ownership",
        r#"#import "Basic";
State :: struct { requests, releases: int; }
tracking :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    state := cast(*State) data;
    if mode == .ALLOCATE || mode == .RESIZE state.requests += 1;
    if mode == .FREE state.releases += 1;
    backing := context.default_allocator;
    return backing.proc(mode, size, old_size, memory, backing.data);
}
probe :: () {
    state: State;
    ctx := context;
    ctx.allocator = .{tracking, *state};
    args: [..]string;
    push_context ctx { args = get_command_line_arguments(); }
    if !#compile_time {
        assert(args.count == 9 && args[8] == "last");
        assert(args[8].data == __command_line_arguments[8]);
    }
    array_free(args);
    assert(state.requests == 1 && state.releases == 1);
}
#run probe();
main :: () { probe(); }
"#,
        &[],
    );
    cli::run(&root, &[
        "-j", "1", "-quiet", "--", "a", "b", "c", "d", "e", "f", "g", "last",
    ]);
}

#[test]
fn shared_decimal_prefix_and_space_survive_joint_import() {
    qualify(
        "shared-decimal-prefix",
        r#"#import "Basic";
#import "String";
S :: #import "String";
probe :: () -> bool {
    value, ok, suffix := string_to_float64("  .0001e311!");
    if !ok || value != 1e307 || suffix != "!" || !is_space(32) return false;
    _, ok, suffix = S.string_to_float64("  +x");
    return !ok && suffix == "  +x" && S.is_space(10);
}
#assert #run probe();
main :: () { assert(probe()); }
"#,
    );
}

#[test]
fn c_string_copies_keep_all_bytes_and_use_the_selected_allocator() {
    qualify(
        "c-string-copies",
        r#"#import "Basic";
reject :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    return null;
}
main :: () {
    empty: string;
    owned := to_c_string(empty);
    defer free(owned);
    assert(owned && owned[0] == 0);
    text := "a\0b";
    copy := to_c_string(text);
    defer free(copy);
    assert(copy && copy != text.data && to_string(copy, text.count) == text && copy[text.count] == 0);

    saved := context.allocator;
    context.allocator = .{reject, null};
    temporary := temp_c_string(text);
    blank := temp_c_string(empty);
    refused := to_c_string(text);
    context.allocator = saved;
    assert(refused == null);
    assert(temporary && to_string(temporary, text.count) == text && temporary[text.count] == 0);
    assert(blank && blank[0] == 0);
}
"#,
    );
}

#[test]
fn print_releases_only_its_own_overflow() {
    qualify(
        "print-owned-overflow",
        r#"#import "Basic";
Item :: struct { value: int; }
saved: string;
printer :: (builder: *String_Builder, item: Any, data: *void) -> bool {
    saved = tprint("saved:%", 42);
    print("nested\n");
    append(builder, saved);
    return true;
}
main :: () {
    block: [8192]u8;
    memset(block.data, 65, block.count);
    text: string = .{block.count, block.data};
    before := get_temporary_storage_mark();
    assert(print("%", text) == text.count);
    assert(get_temporary_storage_mark().total_bytes_occupied == before.total_bytes_occupied);
    context.print_style.struct_printer = printer;
    item: Item;
    assert(print("%%\%", text, item) == text.count + "saved:42%".count);
    assert(tprint("%", "overwrites rewound memory") != saved && saved == "saved:42");
}
"#,
    );
}

#[test]
fn resizing_clears_dirty_bit_padding_without_replacing_a_word() {
    qualify(
        "bit-array-grow",
        r#"#import "Basic";
A :: #import "Bit_Array";
main :: () {
    bits := A.make_bit_array(60); defer A.deinit(*bits);
    bits.slots[0] = -1;
    address := bits.slots.data; epoch := bits.generation;
    assert(A.resize_bit_array(*bits, 63));
    assert(bits.slots.data == address && bits.generation != epoch && A.count_set_bits(*bits) == 60);
    assert(A.resize_bit_array(*bits, 33) && A.resize_bit_array(*bits, 67));
    assert(A.count_set_bits(*bits) == 33);
}
"#,
    );
}

#[test]
fn rewind_inside_a_run_discards_only_incomplete_allocations() {
    qualify(
        "flat-pool-rewind",
        r#"#import "Basic";
F :: #import "Flat_Pool";
yours :: (pool: *F.Flat_Pool, p: *u8) -> bool {
    return F.flat_pool_allocator_proc(.IS_THIS_YOURS, 0, 0, p, pool) != null;
}
main :: () {
    pool: F.Flat_Pool; assert(F.init(*pool)); defer F.fini(*pool);
    p := cast(*u8)F.get(*pool, 8); for 1..11 F.get(*pool, 8);
    pool.current_point = p+19;
    assert(yours(*pool, p+8) && !yours(*pool, p+16));
    assert(F.get(*pool, 4, 1) == p+19);
    assert(!yours(*pool, p+18) && yours(*pool, p+19));
}
"#,
    );
}

#[test]
fn table_miss_hashes_once_and_a_tombstone_does_not_hide_a_hit() {
    qualify(
        "table-insert-probe",
        r#"#import "Basic";
T :: #import "Hash_Table";
hashes: int;
collide :: (key: int) -> u32 { hashes += 1; return 42; }
main :: () {
    t: T.Table(int, int, collide); defer T.deinit(*t);
    T.table_set(*t, 1, 10); hashes = 0;
    T.table_set(*t, 2, 20); assert(hashes == 1);
    T.table_remove(*t, 1);
    value, added := T.find_or_add(*t, 2); assert(!added && value.* == 20);
    value, added = T.find_or_add(*t, 3); assert(added && t.slots_filled == 2);
}
"#,
    );
}

#[test]
fn ordered_removal_shortens_only_the_supplied_header() {
    qualify(
        "ordered-removal",
        r#"#import "Basic";
Item :: struct { id: int; }
Queue :: struct { items: []Item; }
probe :: () -> bool {
    owner: [..]Item;
    defer array_free(owner);
    for id: 1..5 array_add(*owner, Item.{id});
    storage := owner.data;
    capacity := owner.allocated;
    array_ordered_remove_by_index(*owner, 0);
    if owner.count != 4 || owner.data != storage || owner.allocated != capacity return false;

    q: Queue;
    q.items = owner;
    array_ordered_remove_by_index(*q.items, 1);
    if q.items.count != 3 || owner.count != 4 || q.items.data != storage return false;
    if owner[0].id != 2 || owner[1].id != 4 || owner[2].id != 5 return false;
    array_ordered_remove_by_index(*q.items, 2);
    array_ordered_remove_by_index(*q.items, 0);
    if q.items.count != 1 || q.items[0].id != 4 return false;
    array_ordered_remove_by_index(*q.items, 0);
    return q.items.count == 0 && q.items.data == storage && owner.count == 4;
}
#assert #run probe();
main :: () { assert(probe()); }
"#,
    );
}
