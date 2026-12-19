#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
F :: #import "Flat_Pool";
retained :: (bytes: s64) -> bool {
    r := make_leak_report();
    defer deinit(*r);
    if !r.is_complete || r.marked_as_non_leak_bytes != bytes return false;
    return bytes != 0 || r.sorted_summaries.count == 0;
}
main :: () -> s32 {
    owner := context.allocator;
    raw := owner.proc(.ALLOCATE, 8, 0, null, owner.data);
    if !raw return 1;
    this_allocation_is_not_a_leak(raw);
    free(raw);
    heap := create_heap();
    block := heap.proc(.ALLOCATE, 8, 0, null, heap.data);
    if !block return 11;
    free(block, heap);
    destroy_heap(heap);
    if !retained(0) return 2;

    // Both Basic and direct hook users can resize a shortened view.
    values := NewArray(4, s64);
    pop(*values);
    array_resize(*values, 5);
    r := make_leak_report();
    defer deinit(*r);
    if !r.is_complete || r.sorted_summaries.count != 1 || r.sorted_summaries[0].bytes != 40 return 3;
    next := owner.proc(.RESIZE, 48, 24, values.data, owner.data);
    if !next return 4;
    _check_realloc(owner, values.data, 24, next, 48);
    free(next);
    if !retained(0) return 5;

    provider := Allocator.{proc = staging_allocator};
    p := realloc(null, 8, 0, provider);
    if !p || p != staged return 6;
    live := make_leak_report();
    defer deinit(*live);
    if !live.is_complete || live.sorted_summaries.count != 1 return 7;
    summary := live.sorted_summaries[0];
    if summary.allocator_proc != staging_allocator || summary.count != 1 || summary.bytes != 8 return 8;
    free(p, provider);
    if observed_complete || staged || !retained(0) return 9;

    mark_staged = true;
    p = realloc(null, 8, 0, provider);
    if !p || p != staged || !retained(8) return 10;
    free(p, provider);
    if observed_complete || staged || !retained(0) return 11;
    return 0;
}

// A lazy allocator can prepare its first block during CAPS. Its result
// belongs to the provider, not the allocator it called to stage the block.
staged: *void;
observed_complete, mark_staged: bool;
staging_allocator :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    if mode == .CAPS {
        report := make_leak_report();
        if report.is_complete observed_complete = true;
        deinit(*report);
        if !staged {
            staged = alloc(8);
            if mark_staged this_allocation_is_not_a_leak(staged);
        }
        scratch := alloc(32);
        free(scratch);
        return cast(*void) Allocator_Caps.FREE;
    }
    if mode == .ALLOCATE && size == 8 return staged;
    if mode == .FREE { free(old); staged = null; }
    return null;
}

// #run uses Flat_Pool's portable allocator-backed region. The first
// allocation shares its address with the tracked backing block.
portable_pool :: () -> s32 {
    flat: F.Flat_Pool;
    if !F.init(*flat, 256) return 1;
    bulk := Allocator.{proc = F.flat_pool_allocator_proc, data = *flat};
    this_allocation_is_not_a_leak(flat.memory_base);
    p := alloc(8, bulk);
    if !p || p != flat.memory_base return 2;
    free(p, bulk);
    if !retained(256) return 3;
    F.reset(*flat);
    q := alloc(8, bulk);
    if q != flat.memory_base || !realloc(q, 16, 8, bulk) return 4;
    if !retained(256) return 5;
    F.fini(*flat);
    if !retained(0) return 6;
    return 0;
}
#assert #run portable_pool() == 0;
