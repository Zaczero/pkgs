#import "Basic"()(MEMORY_DEBUGGER = true);
P :: #import "Pool";
mark: bool;
extent: s64;
forward :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    if mode == .ALLOCATE {
        extent = size;
        block := alloc(size + 16, context.default_allocator);
        if mark this_allocation_is_not_a_leak(block);
        return block;
    }
    if mode == .FREE free(memory, context.default_allocator);
    if mode == .CAPS return cast(*void) Allocator_Caps.FREE;
    return null;
}
main :: () -> s32 {
    pool: P.Pool;
    P.set_allocators(*pool, .{forward, null});
    for i: 0..1 {
        mark = i == 1;
        if !P.get(*pool, 8) return 1;
        live := make_leak_report();
        defer deinit(*live);
        if !live.is_complete return 2;
        if mark {
            if live.marked_as_non_leak_allocations != 1 || live.sorted_summaries.count != 0 return 3;
        } else {
            if live.sorted_summaries.count != 1 return 4;
            s := live.sorted_summaries[0];
            if s.count != 1 || s.bytes != extent || s.allocator_proc != P.pool_allocator_proc return 5;
        }
        P.release(*pool);
        done := make_leak_report();
        defer deinit(*done);
        if !done.is_complete || done.sorted_summaries.count != 0 || done.marked_as_non_leak_allocations != 0 return 6;
    }
    p := alloc(8);
    if !p || basic_allocator_resize(context.allocator, p, 0, 8) return 7;
    done := make_leak_report();
    defer deinit(*done);
    if !done.is_complete || done.sorted_summaries.count != 0 return 8;
    return 0;
}
