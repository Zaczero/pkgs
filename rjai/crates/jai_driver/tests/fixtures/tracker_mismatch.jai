#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
// Both callbacks only observe the request. No mismatched operation
// reaches a real allocator, and failed resizes keep the slot live.
slot: [8]u64;
mock :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    if mode == .CAPS return cast(*void) Allocator_Caps.FREE;
    if mode == .ALLOCATE return slot.data;
    if mode == .RESIZE write_string("resize callback\n", true);
    if mode == .FREE write_string("free callback\n", true);
    return null;
}
other :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    return mock(mode, size, old_size, old, data);
}
make_block :: (owner: Allocator) -> *void { return alloc(8, owner); }
main :: () -> s32 {
    a, b: int;
    owner := Allocator.{proc = mock, data = *a};
    p := make_block(owner);
    if !p || realloc(p, 16, 9, owner) return 1;
    r := make_leak_report();
    defer deinit(*r);
    if !r.is_complete return 2;
    if realloc(p, 16, 8, .{proc = other, data = *a}) return 3;
    free(p, .{proc = mock, data = *b});
    return 0;
}
