//! Installed-module contracts; results are observed by the consumer, not by inspecting Jai source.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fs;
use std::path::PathBuf;
use std::process::Command;

use jai_test_support::TestRoot;

use super::{checked, cli};

struct Fixture {
    dir: TestRoot,
}
impl Fixture {
    fn new(name: &str, source: &str) -> Self {
        Self {
            dir: cli::program(name, source, &[]),
        }
    }
    fn compiler(&self, action: &str, target: &str) -> Command {
        cli::command(&self.dir, &[
            action,
            "main.jai",
            "-j",
            "1",
            "-quiet",
            "-no_color",
            "-target",
            target,
        ])
    }
    fn build(&self, target: &str, release: bool) -> PathBuf {
        let exe = self.dir.join("image");
        let mut build = self.compiler("build", target);
        build.arg("-o").arg(&exe);
        if target == "wasm64" {
            build.arg("-import_dir").arg(self.dir.join("deny"));
        }
        if release {
            build.arg("-release");
        }
        checked(&mut build);
        exe
    }
    fn matrix(&self) {
        for name in ["POSIX", "Linux"] {
            let module = self.dir.join("deny").join(name);
            fs::create_dir_all(&module).unwrap();
            fs::write(
                module.join("module.jai"),
                "#assert false, \"unexpected host import\";\n",
            )
            .unwrap();
        }
        checked(&mut self.compiler("check", "linux-arm64"));
        for release in [false, true] {
            checked(&mut Command::new(self.build("linux-x64", release)));
            let exe = self.build("wasm64", release);
            let out = checked(
                Command::new("wasmtime")
                    .args(["run", "-W", "unknown-imports-trap=y", "--invoke", "main"])
                    .arg(exe)
                    .args(["0", "0"]),
            );
            assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "0");
        }
    }
}

#[test]
fn borrowed_bit_slots_preserve_backing_and_bounds() {
    Fixture::new(
        "borrowed_bit_slots_preserve_backing_and_bounds",
        r#"#import "Bit_Array";
probe :: () -> s32 {
    raw: [3]s64; raw[0] = 1; raw[1] = -1; raw[2] = 99;
    p: *void = raw.data;
    b: Bit_Array;
    b.slots.data = p;
    b.count = 65;
    b.slots.count = 3;
    if !b[0] || !b[64] || b[65] || count_set_bits(*b) != 2 return 1;
    b[63] = true;
    if !b[63] || raw[0] >= 0 || toggle_bit(*b, 65) return 2;
    if resize_bit_array(*b, 128) || init_bit_array(*b, 10) || deinit(*b) return 3;
    if !reset(*b) || raw[0] != 0 || raw[1] != -2 || raw[2] != 99 return 4;
    visited := 0;
    for value: *b { visited += 1; b.slots.count = 1; }
    if visited != 1 || set_bit(*b, 64) || reset(*b) || bit_array_mask_unused_bits(*b) || raw[1] != -2 return 5;
    b.slots.data = null; b.count = 1;
    if get_bit(*b, 0) || resize_bit_array(*b, 1) return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    )
    .matrix();
}

#[test]
fn bucket_slot_coordinates_and_retained_locators() {
    Fixture::new(
        "bucket_slot_coordinates_and_retained_locators",
        r#"#import "Basic";
#import "Bucket_Array";
add :: (array: *Bucket_Array) -> *array.type, Bucket_Locator {
    locator, item := bucket_array_add(array, {});
    return item, locator;
}
Item :: struct { value: int = 17; }
probe :: () -> s32 {
    a: Bucket_Array(Item, 256); defer uninit(*a);
    first, loc := add(*a);
    copy := loc;
    if first.value != 17 || bucket_array_find_pointer(*a, copy) != first return 1;
    bucket := a.all_buckets[loc.bucket_index];
    if !bucket.occupied[0] || bucket.occupied[1] || bucket.occupied[64] return 2;
    zero: Bucket_Locator; memset(*zero, 0, size_of(Bucket_Locator));
    _, invalid := find_and_occupy_empty_slot(cast(*Bucket_Array(Item,256))null);
    for bad: Bucket_Locator.[.{}, zero, invalid, .{bucket_index=0}, .{slot_index=0},
                             .{bucket_index=0, slot_index=256}] {
        if bucket_array_find_pointer(*a, bad) return 3;
        bucket_array_remove(*a, bad);
    }
    if a.count != 1 return 4;
    for i:1..64 add(*a);
    if !bucket.occupied[63] || !bucket.occupied[64] || bucket.occupied[65] return 5;
    wrong := loc; wrong.slot_index = 64;
    bucket_array_remove(*a, wrong);
    pos: Bucket_Locator;
    pos.bucket_index = 0;
    pos.slot_index = 0;
    if bucket_array_find_pointer(*a, pos) != first return 6;
    bucket_array_remove(*a, pos);
    if a.count != 64 || bucket.occupied[0] || !bucket.occupied[1] || !bucket.occupied[64] return 7;
    next, _ := add(*a);
    bucket_array_remove(*a, copy);
    if next != first || bucket_array_find_pointer(*a, loc) || !bucket.occupied[0] return 8;
    bucket_array_reset(*a);
    p, _ := add(*a);
    bucket_array_remove(*a, loc);
    if a.count != 1 || bucket_array_find_pointer(*a, pos) != p return 9;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    )
    .matrix();
}

#[test]
fn table_equality_and_borrowed_pointer_keys() {
    Fixture::new(
        "table_keys",
        r#"#import "Basic";
#import "Hash_Table"(COUNT_COLLISIONS = true);
#import "Math";
Real :: #type,distinct float32;
Key :: struct {
    id: int; extra: int;
    table_hash_mode :: (T: Type) -> bool { return true; }
    table_hash_key :: (key: Key) -> Key { return key; }
}
Derived :: #type,isa Vector2;
operator == :: (a: Derived, b: Derived) -> bool { return a.x == b.x; }
operator == :: (a: Key, b: Key) -> bool { return a.id == b.id; }
probe :: () -> s32 {
    values: Table(Key, int); defer deinit(*values);
    if init_keyed(*values) return 1;
    table_set(*values, .{2, 4}, 42);
    expand(*values);
    ok, n := table_find(*values, .{2, 99});
    if !ok || n != 42 return 2;
    numbers: Table(Real, int); defer deinit(*numbers);
    table_set(*numbers, cast(Real)(-0.0), 42);
    if !table_contains(*numbers, cast(Real)0.0) return 3;
    grid: Table(Vector2, int); defer deinit(*grid);
    for i: 0..63 table_set(*grid, .{0.0, cast(float)i}, i);
    if grid.find_collisions >= 64 * 63 / 2 return 8;
    for i: 0..63 {
        found, value := table_find(*grid, .{-0.0, cast(float)i});
        if !found || value != i return 9;
    }
    aliases: Table(Derived, int); defer deinit(*aliases);
    if init_keyed(*aliases) return 10;
    table_set(*aliases, .{1, 2}, 42);
    expand(*aliases);
    if !table_contains(*aliases, .{1, 3}) return 11;
    return 0;
}
RESULT :: #run probe(); #assert RESULT == 0;
#no_reset key: int = 72;
#no_reset baked: Table(*int, int);
#run { table_set(*baked, *key, 42); }
lookup :: (t: Table(*int, int)) -> bool {
    scratch := context;
    scratch.allocator = temp;
    push_context scratch {
        ok, n := table_find(*t, *key);
        return ok && n == 42 && t.entries.data == baked.entries.data;
    }
}
main :: () -> s32 {
    defer deinit(*baked);
    copy := baked; defer deinit(*copy);
    if !lookup(copy) || !table_contains(*baked, *key) return 4;
    all := table_find_multiple(*baked, *key);
    if all.count != 1 || all[0] != 42 || baked.entries.data != copy.entries.data return 5;
    table_set(*copy, *key, 43);
    if copy.count != 1 return 6;
    table_ensure_space(*baked, 0);
    ok, n := table_find(*baked, *key);
    if baked.baked_storage || !ok || n != 42 return 7;
    return probe();
}
"#,
    )
    .matrix();
}

#[test]
fn baked_vector_keys_keep_equality_and_original_bits() {
    let fixture = Fixture::new(
        "baked_vector_keys",
        r#"#import "Basic";
#import "Hash_Table";
#import "Math";

Grid :: Table(Vector2, int, LOAD_FACTOR_PERCENT = 50);
#no_reset grid: Grid;

negative_zero :: () -> float {
    bits: u32 = 0x80000000;
    return (cast(*float)*bits).*;
}

cell :: (i: int, negative_edges: bool) -> Vector2 {
    x: float = cast(float)(i / 8);
    y: float = cast(float)(i % 8);
    if negative_edges {
        if x == 0 x = negative_zero();
        if y == 0 y = negative_zero();
    }
    return .{x, y};
}

#run {
    for i: 0..62 table_set(*grid, cell(i, true), i + 1);
    assert(grid.count == 63 && grid.allocated == 128);
}

bits_of :: (x: float) -> u32 { return (cast(*u32)*x).*; }

origin_kept :: (t: *Grid) -> bool {
    for * t.entries {
        if it.hash >= 2 && it.key == Vector2.{0, 0} {
            return bits_of(it.key.x) == 0x80000000 && bits_of(it.key.y) == 0x80000000;
        }
    }
    return false;
}

matching_cells :: (t: *Grid, overwrite: int = 1) -> int {
    matches := 0;
    for i: 0..62 {
        ok, v := table_find(t, cell(i, false));
        if ok && v == (ifx i == 0 then overwrite else i + 1) matches += 1;
    }
    return matches;
}

unique_hashes :: (t: *Grid) -> int {
    unique := 0;
    for * entry, index: t.entries {
        if entry.hash < 2 continue;
        earlier := false;
        for j: 0..index-1 {
            if t.entries[j].hash == entry.hash { earlier = true; break; }
        }
        if !earlier unique += 1;
    }
    return unique;
}

main :: () -> s32 {
    before := grid.entries.data;
    matches := matching_cells(*grid);
    distinct := unique_hashes(*grid);
    sign := origin_kept(*grid);
    print("baked: matches=% hashes=% origin_sign=% capacity=%\n", matches, distinct, sign, grid.allocated);
    if !grid.baked_storage || grid.entries.data != before || grid.count != 63 || !sign return 1;
    if matches != 63 || distinct < 60 return 2;

    overwrite := grid; defer deinit(*overwrite);
    table_set(*overwrite, cell(0, false), 101);
    if overwrite.baked_storage || overwrite.entries.data == before || overwrite.count != 63 || overwrite.allocated != 128 return 3;
    if !origin_kept(*overwrite) || matching_cells(*overwrite, 101) != 63 return 4;

    prepared := grid; defer deinit(*prepared);
    table_ensure_space(*prepared, 0);
    if prepared.baked_storage || prepared.entries.data == before || prepared.allocated != 128 return 5;
    value, added := find_or_add(*prepared, cell(0, false));
    if added || value.* != 1 return 6;
    value.* = 202;
    table_set(*prepared, .{7, 7}, 303);  // Cross the load limit after the overwrite.
    if prepared.count != 64 || prepared.allocated != 256 return 7;
    ok, extra := table_find(*prepared, .{7, 7});
    if !ok || extra != 303 || matching_cells(*prepared, 202) != 63 || !origin_kept(*prepared) || unique_hashes(*prepared) < 60 return 8;
    if !grid.baked_storage || grid.entries.data != before || matching_cells(*grid) != 63 || !origin_kept(*grid) return 9;
    print("overwrite kept capacity %; prepare + mutation grew to %; original unchanged\n", overwrite.allocated, prepared.allocated);
    return 0;
}
"#,
    );
    for release in [false, true] {
        checked(&mut Command::new(fixture.build("linux-x64", release)));
    }
}

#[test]
fn hash_equality_iteration_and_tree_rebuild() {
    let fixture = Fixture::new(
        "values",
        r#"
H :: #import "Hash"; T :: #import "Hash_Table"; A :: #import "Bit_Array"; B :: #import "Bucket_Array"; R :: #import "Relative_Pointers"; Tree :: #import "Treemap";
Key :: struct { id:int; unused:int; }
eq :: (a: Key, b: Key) -> bool { return a.id == b.id; }
probe :: () -> s32 {
    if H.FNV_64_OFFSET_BIAS != 14695981039346656037 || H.fnv1a_hash("abc".data,3) != 0xe71fa2190541574b || H.fnv("abc".data, 3) != 0x1a47e90b || H.djb2_hash("abc") != 193409669 || H.sdbm_hash("abc".data,3) != 807794786 return 1;
    Kind :: enum u8 { ITEM :: 42; }
    if H.get_hash(42) != 0x992b907f || H.get_hash(cast(u8) 255) != 0x0f291697 return 17;
    if H.get_hash(-1) != 0xbdb6ee35 || H.get_hash(cast(s8) -7) != 0xfa25e1a8 return 18;
    if H.get_hash(cast(u64) 0x100000000) != 0x235c1425 return 19;
    if H.get_hash(cast(u128) 42) == H.get_hash((cast(u128) 1 << 64) | 42) return 23;
    if H.get_hash(42, 0) != 0xf519f86e || H.get_hash(42, h=0xdeadbeef) != 0x0bc5f528 return 20;
    if H.get_hash(Kind.ITEM) != 0x992b907f || H.get_hash(cast(*u8) null) != 0xa4119810 return 21;
    if H.get_hash("abc") != 0xf173e0ab || H.get_hash("abc", 0xdeadbeef) != 0x4ade6361 return 22;
    t:T.Table(float32,int); T.table_set(*t, -0.0,12); ok,v:=T.table_find(*t,0.0); if !ok || v != 12 return 2; T.deinit(*t);
    wide:T.Table(float64,int); T.table_set(*wide,-0.0,14); ok,v=T.table_find(*wide,0.0); if !ok || v!=14 return 3; T.deinit(*wide);
    custom:T.Table(Key,int,given_compare_function=eq); T.table_set(*custom,.{2,4},42); ok,v=T.table_find(*custom,.{2,99}); if !ok || v!=42 return 4; T.deinit(*custom);
    bits:=A.make_bit_array(65); for <x,i:*bits { A.set_bit_to(*bits,i, i%3==0); } if A.count_set_bits(*bits)!=22 return 5;
    order_ok:=true; next:=64; for <x,i:*bits { if i!=next || x!=(i%3==0) order_ok=false; next-=1; } if !order_ok || next != -1 return 7;
    A.clear_all_bits(*bits); if A.count_set_bits(*bits)!=0 return 8; A.deinit(*bits);
    bucket:B.Bucket_Array(int,2); for i:1..8 B.bucket_array_add(*bucket,i);
    n:=8; for <x:*bucket { if x!=n order_ok=false; n-=1; } if !order_ok || n!=0 || bucket.unfull_buckets.count!=0 return 10;
    ptr,loc:=B.find_and_occupy_empty_slot(*bucket); ptr.*=75; if bucket.all_buckets[loc.bucket_index].data[loc.slot_index]!=75 return 11;
    B.bucket_array_remove(*bucket,loc); ptr2,loc2:=B.find_and_occupy_empty_slot(*bucket,false); if ptr2!=ptr || ptr2.*!=75 || B.bucket_array_find_pointer(*bucket,loc)!=null return 12; B.uninit(*bucket);
    tree:Tree.Treemap; root:=Tree.add_node(*tree,"root"); d:=Tree.init_treemap_display(*tree);
    for i:0..10 { child:=Tree.add_node(*tree,"leaf",root); child.size=1; }
    Tree.recompute_if_dirty(*d,.{110,10}); if d.nodes.count!=12 return 13;
    for i:1..11 { if d.nodes[i].parent!=d.nodes.data || d.nodes[0].children[i-1]!=*d.nodes[i] || d.nodes[i].size.x*d.nodes[i].size.y != 100 return 14; }
    Tree.deinit_treemap_display(*d); Tree.deinit_treemap(*tree);
    Blob :: struct { view:R.Relative_String(u64); bytes:[3]u8; }
    blob:Blob; blob.bytes = .[97,98,99]; blob.view.count=3; if !R.write_relative_pointer(u64,*blob.view.data,blob.bytes.data) return 15;
    copy:=blob; if R.decode(*copy.view)!="abc" return 16;
    return 0;
}
RESULT :: #run probe(); #assert RESULT==0;
main :: () -> s32 { return probe(); }
"#,
    );
    fixture.matrix();
}

#[test]
fn contiguous_images_segmented_pools_and_size_classes() {
    let fixture = Fixture::new(
        "pools",
        r#"
P :: #import "Pool"; F :: #import "Flat_Pool"; M :: #import "rpmalloc";
probe :: () -> s32 {
    if !M.rpmalloc_initialize() return 1;
    defer M.rpmalloc_finalize();
    p:P.Pool; P.set_allocators(*p, M.rpmalloc_allocator); p.memblock_size=64;
    a:=cast(*u8)P.get(*p,48,64); b:=cast(*u8)P.get(*p,500,256); if !a || !b || cast(u64)b%256 != 0 return 2;
    a[0]=9; b[499]=8; if a[0]!=9 || b[499]!=8 return 3; P.reset(*p); if !P.get(*p,19) return 4; P.fini(*p);
    f:F.Flat_Pool; if !F.init(*f,100000) return 5; first:=cast(*u8)F.get(*f,70001,1); second:=cast(*u8)F.get(*f,32,1); if first!=f.memory_base || second!=first+70001 return 6;
    first[70000]=31; second[0]=55; if first[70000]!=31 || second[0]!=55 return 7;
    f.current_point=second; if F.get(*f,40,1)!=second || F.get(*f,100000)!=null return 8; F.reset(*f); if !F.get(*f,8) return 9; F.fini(*f);
    for n: int.[1,65,1234,32000] {
        raw:=cast(*u8)M.rpmalloc_aligned_alloc(256,n); if !raw || cast(u64)raw%256!=0 return 10;
        if !M.rpmalloc_allocator_proc(.IS_THIS_YOURS,0,0,raw,null) || M.rpmalloc_allocator_proc(.IS_THIS_YOURS,0,0,raw+1,null) return 11;
        raw[n-1]=37; grown:=cast(*u8)M.rpmalloc_realloc(raw,n+32); if !grown || grown[n-1]!=37 return 12;
        M.rpmalloc_free(grown); if M.rpmalloc_allocator_proc(.IS_THIS_YOURS,0,0,grown,null) return 13;
    }
    return 0;
}
RESULT :: #run probe(); #assert RESULT==0;
main :: () -> s32 { return probe(); }
"#,
    );
    fixture.matrix();
}

#[test]
fn pool_reset_reuses_backing_and_teardown_returns_it_to_its_owner() {
    let fixture = Fixture::new(
        "pool-lifetimes",
        r#"
Basic :: #import "Basic";
P :: #import "Pool";
F :: #import "Flat_Pool";
Backing :: #import "Default_Allocator";

Counts :: struct { live, calls, last_size: int; fail: bool; }
tracking :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    c := cast(*Counts)data;
    if mode == .ALLOCATE || mode == .RESIZE || mode == .FREE c.calls += 1;
    if mode == .ALLOCATE {
        c.last_size = size;
        if c.fail return null;
    }
    result := Backing.allocator_proc(mode, size, old_size, old, null);
    if (mode == .ALLOCATE || mode == .RESIZE) && !old && result c.live += 1;
    if mode == .FREE && old c.live -= 1;
    return result;
}

owns :: (a: Allocator, memory: *void) -> bool {
    return a.proc(.IS_THIS_YOURS, 0, 0, memory, a.data) != null;
}

probe :: () -> s32 {
    left, right: Counts;
    one := Allocator.{tracking, *left};
    two := Allocator.{tracking, *right};
    pool: P.Pool;
    flat: F.Flat_Pool;
    defer P.release(*pool);
    defer F.fini(*flat);
    p := Allocator.{P.pool_allocator_proc, *pool};
    f := Allocator.{F.flat_pool_allocator_proc, *flat};
    for a: Allocator.[p, f] {
        caps, name := Basic.get_capabilities(a);
        if !(caps & .IS_THIS_YOURS) || (caps & .FREE) || !name || owns(a, null) return 1;
    }

    if pool.oversized_size != 6554 return 20;
    P.set_allocators(*pool, one);
    pool.memblock_size = 64;
    pool.overwrite_memory = true;
    small := cast(*u8)P.get(*pool, 48, 8);
    large := cast(*u8)P.get(*pool, 520, 64);
    if !small || !large || left.live != 2 || !owns(p, small) || !owns(p, large) || owns(p, small+1) return 2;
    small[47] = 17;
    large[519] = 29;
    calls := left.calls;
    P.reset(*pool);
    P.reset(*pool);
    if left.calls != calls || owns(p, small) || owns(p, large) return 3;
    if p.proc(.RESIZE, 8, 48, small, p.data) return 4;
    // A formerly second block fits this request; the skipped block stays reusable.
    next_large := cast(*u8)P.get(*pool, 520, 64);
    next_small := cast(*u8)P.get(*pool, 48, 8);
    if next_large != large || next_small != small || left.calls != calls return 5;
    if next_large[519] || next_small[47] || !owns(p, next_large) || !owns(p, next_small) return 6;
    P.reset(*pool);
    if !P.get(*pool, 520, 64) return 7;
    P.set_allocators(*pool, two); // Both the active block and the spare go back to one.
    if left.live || pool.first_block || !P.get(*pool, 8) || right.live != 1 return 8;
    p.proc(.SHUTDOWN, 0, 0, null, p.data);
    if right.live || pool.first_block return 9;

    // Configure before selecting the allocator. Padding must not push a
    // 127-byte payload over the threshold; 128 bypasses even a roomy block.
    pool.memblock_size = 1024;
    pool.oversized_size = 128;
    pool.alignment = 64;
    P.set_allocators(*pool, one);
    below := cast(*u8)P.get(*pool, 127);
    left_in_block := pool.bytes_left;
    if !below || left_in_block < 128 || left.live != 1 || pool.memblock_size != 1024 return 21;
    edge := cast(*u8)p.proc(.ALLOCATE, 128, 0, null, p.data);
    if !edge || cast(u64)edge % 64 || left.live != 2 || left.last_size >= 1024 return 22;
    below[126] = 37;
    edge[127] = 91;
    left.fail = true;
    calls = left.calls;
    if p.proc(.RESIZE, 129, 128, edge, p.data) || P.get(*pool, Basic.S64_MAX) return 23;
    if left.calls != calls + 1 || !owns(p, edge) || owns(p, edge+1) || !owns(p, below) return 24;
    left.fail = false;
    above := cast(*u8)p.proc(.RESIZE, 129, 128, edge, p.data);
    if !above || above[127] != 91 || below[126] != 37 || left.live != 3 || !owns(p, above) return 25;
    if pool.bytes_left != left_in_block || !P.get(*pool, 1) || left.live != 3 return 26;
    P.reset(*pool);
    if left.live != 1 || owns(p, edge) || owns(p, above) || P.get(*pool, 127) != below return 27;
    if !P.get(*pool, 128) || left.live != 2 return 28;
    P.set_allocators(*pool, two);
    if left.live || right.live return 29;

    if !F.init(*flat, 100003, one) || flat.bytes_left != 100003 return 10;
    start := cast(*u8)F.get(*flat, 70001, 1);
    end := cast(*u8)F.get(*flat, 31, 1);
    if !start || !end || !owns(f, start) || !owns(f, end) || owns(f, start+1) || owns(f, *left) return 11;
    start[70000] = 61;
    end[30] = 82;
    committed := flat.committed;
    calls = left.calls;
    F.reset(*flat, overwrite_memory = true);
    F.reset(*flat);
    if left.calls != calls || flat.memory_base != start || flat.current_point != start return 12;
    if flat.committed != committed || flat.current_pos || flat.bytes_left != 100003 return 13;
    if owns(f, start) || owns(f, end) || f.proc(.RESIZE, 8, 31, end, f.data) return 14;
    next_start := cast(*u8)F.get(*flat, 70001, 1);
    next_end := cast(*u8)F.get(*flat, 31, 1);
    if next_start != start || next_end != end || left.calls != calls return 15;
    if next_start[70000] || next_end[30] || !owns(f, next_end) return 16;
    if !F.init(*flat, 4096, two) || left.live || owns(f, start) || flat.bytes_left != 4096 return 17;
    if !F.get(*flat, 8) || !right.live return 18;
    f.proc(.SHUTDOWN, 0, 0, null, f.data);
    if right.live || flat.memory_base || flat.committed || flat.bytes_left return 19;
    return 0;
}

RESULT :: #run probe(); #assert RESULT == 0;
main :: () -> s32 { return probe(); }
"#,
    );
    fixture.matrix();
}

#[test]
fn captured_allocator_survives_context_switch() {
    let fixture = Fixture::new(
        "owner",
        r#"
B :: #import "Bucket_Array"; T :: #import "Treemap";
Backing :: #import "Default_Allocator";
Counts :: struct { live, calls:int; }
tracking :: (mode:Allocator_Mode, size:s64, old_size:s64, old:*void, data:*void) -> *void {
    c:=cast(*Counts)data;
    p:=Backing.allocator_proc(mode,size,old_size,old,null);
    if mode==.ALLOCATE || mode==.RESIZE || mode==.FREE c.calls+=1;
    if (mode==.ALLOCATE || mode==.RESIZE) && !old && p c.live+=1;
    if mode==.FREE && old c.live-=1;
    return p;
}
Item :: struct { n:int=37; }
probe :: () -> s32 {
    c,d:Counts; one:=context; one.allocator=.{tracking,*c}; two:=context; two.allocator=.{tracking,*d};
    H :: #import "Hash_Table";
    table: H.Table(int, Item);
    arr:B.Bucket_Array(Item,4); tree:T.Treemap; display:T.Treemap_Display;
    push_context one {
        H.table_add(*table, 2, .{});
        p,loc:=B.find_and_occupy_empty_slot(*arr); if p.n!=37 return 1;
        root:=T.add_node(*tree,"r"); T.add_node(*tree,"c",root); display=T.init_treemap_display(*tree);
    }
    push_context two {
        H.table_reset(*table);
        for i:1..23 B.bucket_array_add(*arr,Item.{i});
        T.deinit_treemap_display(*display); T.deinit_treemap(*tree); B.bucket_array_reset(*arr);
    }
    if c.live!=0 || c.calls==0 || d.calls!=0 return 2; return 0;
}
RESULT :: #run probe(); #assert RESULT==0;
main :: () -> s32 { return probe(); }
"#,
    );
    fixture.matrix();
}

#[test]
fn table_reset_releases_the_backing_unless_explicitly_retained() {
    Fixture::new(
        "table-reset",
        r#"
#import "Basic";
#import "Hash_Table";
P :: #import "Pool";
probe :: () -> s32 {
    pool: P.Pool;
    P.set_allocators(*pool);
    defer P.release(*pool);
    t: Table(string, int);
    for i: 1..3 {
        push_allocator(P.pool_allocator_proc, *pool);
        table_add(*t, "item", i);
        slots := t.entries;
        table_reset_keeping_memory(*t);
        if t.count || t.slots_filled || t.entries.data != slots.data || t.allocated != slots.count return 1;
        if table_contains(*t, "item") return 2;
        table_add(*t, "other", i);
        table_reset(*t);
        if t.count || t.slots_filled || t.allocated || t.entries.count || t.entries.data return 3;
        P.release(*pool);
    }
    deinit(*t);
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    )
    .matrix();
}

#[test]
fn explicit_keyed_table_rejects_missing_entropy() {
    let fixture = Fixture::new(
        "keyed",
        r#"
H :: #import "Hash_Table";
main :: () -> s32 {
    t: H.Table(string, int);
    ok := H.init_keyed(*t);
    #if OS == .WASM { if ok return 1; } else if !ok return 2;
    key := t.hash_key;
    H.table_set(*t, "old", 27);
    H.table_reset(*t);
    if t.keyed != ok || key[0] != t.hash_key[0] || key[1] != t.hash_key[1] return 4;
    H.table_set(*t, "a", 32);
    found, v := H.table_find(*t, "a");
    H.deinit(*t);
    if !found || v != 32 return 3;
    if t.keyed || t.hash_key[0] || t.hash_key[1] return 5;
    return 0;
}
"#,
    );
    fixture.matrix();
}

#[test]
fn bulk_insert_populates_each_bucket_once() {
    let fixture = Fixture::new(
        "bulk",
        r#"
B :: #import "Bucket_Array";
main :: () -> s32 {
    a:B.Bucket_Array(int,64);
    for i:0..65535 B.bucket_array_add(*a,i);
    if a.all_buckets.count!=1024 || a.unfull_buckets.count!=0 return 1;
    sum:=0; for x:*a sum+=x; B.uninit(*a); if sum!=2147450880 return 2; return 0;
}
"#,
    );
    fixture.matrix();
}

#[test]
fn cross_thread_free_after_cache_handoff() {
    let fixture = Fixture::new(
        "threaded",
        r#"
M :: #import "rpmalloc"; T :: #import "Thread";
worker :: (t:*T.Thread) -> s64 {
    if !M.rpmalloc_thread_initialize() return 1;
    defer M.rpmalloc_thread_finalize(); M.rpmalloc_free(t.data);
    for i:1..300 { p:=cast(*u8)M.rpmalloc_alloc(i); if !p return 2; p[i-1]=33; M.rpmalloc_free(p); }
    t.data=M.rpmalloc_aligned_alloc(64,6000); if !t.data return 3;
    return 0;
}
main :: () -> s32 {
    if !M.rpmalloc_initialize() return 1; defer M.rpmalloc_finalize();
    ts:[2]T.Thread; for *ts { if !T.thread_init(it,worker) return 2; it.data=M.rpmalloc_alloc(32); if !T.thread_start(it) return 3; }
    for *ts { if !T.thread_is_done(it,-1) || it.return_value!=0 return 4; M.rpmalloc_free(it.data); T.thread_deinit(it); } return 0;
}
"#,
    );
    checked(&mut fixture.compiler("check", "linux-arm64"));
    for release in [false, true] {
        checked(&mut Command::new(fixture.build("linux-x64", release)));
    }
}

#[test]
fn packed_bits_reject_pointer_iteration() {
    let fixture = Fixture::new(
        "reject",
        r#"
B :: #import "Bit_Array"; main :: () { b:B.Bit_Array; for *x:*b { dummy:=x; } }
"#,
    );
    let out = fixture.compiler("check", "linux-x64").output().unwrap();
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr).contains("compile-time assertion failed")
    );
}

#[test]
fn baked_table_reset_separates_release_and_reuse() {
    let fixture = Fixture::new(
        "baked-reset",
        r#"#import "Basic";
#import "Hash_Table";

#no_reset key: int = 72;
#no_reset decoy: int = 99;
hash_calls: int;
hash_key :: (key: *int) -> u32 {
    if !#compile_time hash_calls += 1;
    return cast,trunc(u32) key.*;
}
#no_reset baked: Table(*int, int, given_hash_function = hash_key);
#run { table_set(*baked, *key, 211); table_set(*baked, *decoy, 263); }

Counts :: struct { allocate, release: int; }
counted :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    counts := cast(*Counts) data;
    if mode == .ALLOCATE counts.allocate += 1;
    if mode == .FREE counts.release += 1;
    backing := context.default_allocator;
    return backing.proc(mode, size, old_size, memory, backing.data);
}

main :: () -> s32 {
    original := baked.entries.data;
    capacity := baked.allocated;
    for keep: bool.[false, true] {
        copy := baked;
        counts: Counts;
        ctx := context;
        ctx.allocator = .{counted, *counts};
        hash_calls = 0;
        push_context ctx {
            if keep table_reset_keeping_memory(*copy);
            else table_reset(*copy);
        }
        if hash_calls != 0 || counts.release != 0 return 1;
        if copy.baked_storage || copy.count != 0 || copy.slots_filled != 0 return 2;
        if keep {
            if copy.entries.data == null || copy.entries.data == original || copy.allocated != capacity || counts.allocate != 1 return 3;
        } else {
            if copy.entries.data != null || copy.allocated != 0 || counts.allocate != 0 return 4;
        }
        old, _ := table_find(*copy, *decoy);
        if old return 5;
        push_context ctx { table_set(*copy, *key, 57); }
        found, value := table_find(*copy, *key);
        if !found || value != 57 || counts.allocate != 1 return 6;
        deinit(*copy);
        if counts.release != 1 return 7;
        if !baked.baked_storage || baked.entries.data != original || baked.count != 2 return 8;
        first, a := table_find(*baked, *key);
        second, b := table_find(*baked, *decoy);
        if !first || !second || a != 211 || b != 263 return 9;
    }
    return 0;
}
"#,
    );
    for release in [false, true] {
        checked(&mut Command::new(fixture.build("linux-x64", release)));
    }
}

#[test]
fn baked_tables_do_not_retain_pointers_in_inactive_slots() {
    let fixture = Fixture::new(
        "ctfe-reset",
        r#"#import "Basic";
#import "Hash_Table";

#no_reset durable: int = 72;
#no_reset baked: Table(*int, *int, given_hash_function = hash_key);
hash_key :: (key: *int) -> u32 { return 17; }

populate :: () {
    transient_key := 5;
    transient_value := 129;
    table_set(*baked, *transient_key, *transient_value);
    found, value := table_find(*baked, *transient_key);
    assert(found && value.* == 129);
    for i: 1..4 table_add(*baked, *transient_key, *transient_value);
    capacity := baked.allocated;
    table_reset_keeping_memory(*baked);
    assert(baked.allocated == capacity && baked.count == 0);
    // Two more transient entries collide with the durable entry. Removal
    // must keep its probe chain but neither of the temporary references.
    other := 7;
    table_set(*baked, *transient_key, *transient_value);
    table_set(*baked, *other, *transient_value);
    table_set(*baked, *durable, *durable);
    removed, prior := table_remove(*baked, *transient_key);
    assert(removed && prior.* == 129);
    for value, key: *baked {
        if key == *other { assert(value.* == 129); remove value; }
    }
    still_present, retained := table_find(*baked, *durable);
    assert(still_present && retained == *durable && baked.count == 1);
}
#run populate();

main :: () -> s32 {
    found, value := table_find(*baked, *durable);
    if baked.count != 1 || !found || value != *durable || value.* != 72 return 1;
    return 0;
}
"#,
    );
    for release in [false, true] {
        checked(&mut Command::new(fixture.build("linux-x64", release)));
    }
}

#[test]
fn baked_type_keys_keep_identity() {
    check_baked_key_identity(
        "baked_type_keys",
        r#"Key :: Type;
Baked_First :: struct { payload: int; }
First :: Baked_First;
Second :: #type,distinct int;
"#,
    );
}

#[test]
fn baked_procedure_keys_keep_identity() {
    check_baked_key_identity(
        "baked_procedure_keys",
        r#"Key :: #type () -> int;
Baked_First :: () -> int { return 53; }
First :: Baked_First;
Second :: () -> int { return 53; }
"#,
    );
}

fn check_baked_key_identity(name: &str, key_declarations: &str) {
    let source = [
        "#import \"Basic\";\n#import \"Hash_Table\";\n",
        key_declarations,
        r#"
#no_reset baked: Table(Key, int);
#run { table_set(*baked, Baked_First, 41); table_set(*baked, Second, 57); }

has_identities :: (t: *Table(Key, int)) -> bool {
    // Inspect slots directly: table iteration detaches, and lookup tests hashing too.
    first, second := 0, 0;
    for t.entries {
        if it.value == 41 && it.key == First first += 1;
        if it.value == 57 && it.key == Second second += 1;
    }
    return t.count == 2 && first == 1 && second == 1;
}

has_values :: (t: *Table(Key, int), expected_first: int) -> bool {
    found_first, first := table_find(t, First);
    found_second, second := table_find(t, Second);
    return found_first && first == expected_first && found_second && second == 57;
}

main :: () -> s32 {
    backing := baked.entries.data;
    if !baked.baked_storage || !has_identities(*baked) return 1;
    if !has_values(*baked, 41) || !baked.baked_storage || baked.entries.data != backing return 2;

    copy := baked; defer deinit(*copy);
    table_ensure_space(*copy, 0);
    if copy.baked_storage || copy.entries.data == backing || !has_identities(*copy) return 3;
    if !has_values(*copy, 41) return 4;
    table_set(*copy, First, 43);
    if copy.count != 2 || !has_values(*copy, 43) return 5;
    if !baked.baked_storage || baked.entries.data != backing || !has_identities(*baked) return 6;
    if !has_values(*baked, 41) return 7;
    return 0;
}
"#,
    ]
    .concat();
    let fixture = Fixture::new(name, &source);
    for release in [false, true] {
        checked(&mut Command::new(fixture.build("linux-x64", release)));
    }
}

#[test]
fn relative_string_rejects_unrepresentable_length() {
    use std::os::unix::process::ExitStatusExt;
    for enabled in [true, false] {
        let source = format!(
            r#"
B :: #import "Basic"()(ENABLE_ASSERT = {enabled});
R :: #import "Relative_Pointers";
main :: () -> s32 {{ r:R.Relative_String(u64); r.count=0xffffffffffffffff; r.data.offset=1; s:=R.decode(*r); if s.count!=0 return 31; return 0; }}
"#
        );
        let fixture = Fixture::new("high", &source);
        for release in [false, true] {
            let out = Command::new(fixture.build("linux-x64", release))
                .output()
                .unwrap();
            if enabled {
                assert_eq!(out.status.signal(), Some(5), "{out:?}");
                assert!(
                    String::from_utf8_lossy(&out.stderr)
                        .contains("Relative_String count does not fit s64"),
                    "{out:?}"
                );
            } else {
                assert!(out.status.success(), "{out:?}");
            }
        }
    }
}
