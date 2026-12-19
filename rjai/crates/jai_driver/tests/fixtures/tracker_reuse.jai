#import "Basic"()(MEMORY_DEBUGGER = true);

// Raw resize always moves. A separate provider can immediately reuse the
// old address, including inside the direct notification's CAPS callback.
old_slot: u64;
new_slot: [2]u64;
saved: *void;
reuse :: enum { BEFORE; DURING; UNTRACKED; }
stage: reuse;
other :: (mode: Allocator_Mode, size: s64, old_size: s64, p: *void, data: *void) -> *void {
    if mode == .CAPS return cast(*void) Allocator_Caps.FREE;
    if mode == .ALLOCATE return *old_slot;
    return null;
}
raw :: (mode: Allocator_Mode, size: s64, old_size: s64, p: *void, data: *void) -> *void {
    if mode == .CAPS {
        if !saved {
            saved = ifx stage == .UNTRACKED then other(.ALLOCATE, 8, 0, null, null)
                                             else alloc(8, .{other, null});
            this_allocation_is_not_a_leak(saved);
        }
        return cast(*void) Allocator_Caps.FREE;
    }
    if mode == .ALLOCATE return *old_slot;
    if mode == .RESIZE {
        saved = null;
        if stage == .UNTRACKED Memory_Debugger.check_realloc(.{raw, null}, p, 8, new_slot.data, 16);
        return new_slot.data;
    }
    return null;
}
main :: () -> s32 {
    a := Allocator.{raw, null};
    modes: [3]reuse = .[.BEFORE, .DURING, .UNTRACKED];
    for mode: modes {
        stage = mode;
        saved = *old_slot;
        p := ifx mode == .BEFORE then raw(.ALLOCATE, 8, 0, null, null) else alloc(8, a);
        q: *void;
        if mode == .UNTRACKED {
            // The direct hook borrows an outer prior. A mark of the old
            // address must not fall through to the outer operation either.
            q = realloc(p, 16, 8, a);
        } else {
            q = raw(.RESIZE, 16, 8, p, null);
            if mode == .BEFORE {
                saved = alloc(8, .{other, null});
                this_allocation_is_not_a_leak(saved);
            }
            Memory_Debugger.check_realloc(a, p, 8, q, 16);
        }
        if saved != p return 1;
        r := make_leak_report();
        defer deinit(*r);
        if !r.is_complete return 2;
        if r.marked_as_non_leak_bytes != (ifx mode == .UNTRACKED then 0 else 8) return 3;
        if r.sorted_summaries.count != 1 || r.sorted_summaries[0].bytes != 16 return 4;
        free(q, a);
        if mode != .UNTRACKED free(saved, .{other, null});
    }
    return 0;
}
