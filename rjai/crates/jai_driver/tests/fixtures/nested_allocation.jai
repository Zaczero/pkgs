#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);

child, sibling: *void;
resizing: bool;

// The parent adopts the child's extra allocation, not the child's result.
// Both results outlive the callbacks. A failed resize must preserve each owner.
inner :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    if mode == .ALLOCATE sibling = alloc(32);
    if mode == .RESIZE {
        // Re-enter with the same allocator. The inner resize borrows the outer
        // resize's record; its exemption must survive both failed attempts.
        if resizing {
            this_allocation_is_not_a_leak(memory);
            return null;
        }
        resizing = true;
        defer resizing = false;
        return realloc(memory, size, old_size, .{inner, null});
    }
    return context.allocator.proc(mode, size, old_size, memory, context.allocator.data);
}
outer :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    if mode == .ALLOCATE {
        child = alloc(16, .{inner, null});
        return sibling;
    }
    if mode == .RESIZE return null;
    return context.allocator.proc(mode, size, old_size, memory, context.allocator.data);
}
main :: () -> s32 {
    parent := alloc(32, .{outer, null});
    if !parent || !child return 1;
    if realloc(child, 64, 16, .{inner, null}) return 2;
    if realloc(parent, 64, 32, .{outer, null}) return 3;
    report := make_leak_report();
    defer deinit(*report);
    if !report.is_complete || report.sorted_summaries.count != 1 return 4;
    if report.marked_as_non_leak_allocations != 1 || report.marked_as_non_leak_bytes != 16 return 5;
    summary := report.sorted_summaries[0];
    if summary.count != 1 || summary.bytes != 32 || summary.allocator_proc != outer return 6;
    free(child, .{inner, null});
    free(parent, .{outer, null});
    done := make_leak_report();
    defer deinit(*done);
    if !done.is_complete || done.sorted_summaries.count != 0 return 7;
    if done.marked_as_non_leak_allocations != 0 return 8;

    owner := Allocator.{proc = forwarding};
    mark_result = true;
    p := alloc(8, owner);
    if !p || !one_marked(8) return 9;
    if realloc(p, 64, 8, owner) || !one_marked(8) return 10;
    mark_result = false;
    p = realloc(p, 16, 8, owner);
    if !p || !one_marked(16) return 11;
    free(p, owner);

    q := alloc(8, owner);
    if q != p return 12;
    reused := make_leak_report();
    defer deinit(*reused);
    if !reused.is_complete || reused.marked_as_non_leak_allocations != 0 return 13;
    if reused.sorted_summaries.count != 1 || reused.sorted_summaries[0].allocator_proc != forwarding return 14;
    mark_result = true;
    q = realloc(q, 16, 8, owner);
    if !q || !one_marked(16) return 15;
    free(q, owner);
    return 0;
}

one_marked :: (bytes: s64) -> bool {
    r := make_leak_report();
    defer deinit(*r);
    return r.is_complete && r.sorted_summaries.count == 0
        && r.marked_as_non_leak_allocations == 1 && r.marked_as_non_leak_bytes == bytes;
}

// Reuse one address across calls and even within a single callback.
slot: [2]u64;
fixed :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    if mode == .CAPS return cast(*void) Allocator_Caps.FREE;
    if (mode == .ALLOCATE || mode == .RESIZE) && size <= size_of(slot) return slot.data;
    return null;
}
mark_result: bool;
forwarding :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    backing := Allocator.{proc = fixed};
    if mode == .CAPS return cast(*void) Allocator_Caps.FREE;
    if mode == .FREE free(memory, backing);
    result: *void;
    if mode == .ALLOCATE {
        result = alloc(size, backing);
        if !mark_result {
            this_allocation_is_not_a_leak(result);
            free(result, backing);
            return alloc(size, backing);
        }
    }
    if mode == .RESIZE result = realloc(memory, size, old_size, backing);
    if mark_result this_allocation_is_not_a_leak(result);
    return result;
}
