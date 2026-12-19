// Hierarchical elapsed-time profiling. One Profiler belongs to one thread;
// pass a separate instance to instrument another thread or independent job.
#scope_module
#import "Basic";
#scope_export
#if OS != .WASM #load "plugin.jai";

Zone :: struct {
    name: string;
    parent := -1;
    first_child := -1;
    next_sibling := -1;
    depth: int;
    inclusive_ns, self_ns, calls: int; // Last completed frame (zero if idle).
    ema_inclusive_ns, ema_self_ns, ema_calls: float64;
    frame_inclusive_ns, frame_self_ns, frame_calls: int; // Pending frame.
}
Profile_Zone :: Zone;
Profile_Block :: struct {
    zone: int;
    start_ns, child_ns: int;
}
Profiler :: struct {
    // Nanoseconds, nondecreasing. Required on targets without a native clock.
    clock: #type () -> s64;
    zones: [..] Zone;
    stack: [..] Profile_Block;
    first_root := -1;
    frames: int;
    allocator: Allocator; // Captured at first zone; owns the copied names.
}

default_profiler: Profiler;

// Names need only survive the call. Nested/recursive calls with the same name
// but different parents get distinct nodes. Balance each begin with an end.
begin_zone :: (name: string, p: *Profiler = *default_profiler) {
    parent := -1;
    if p.stack.count parent = p.stack[p.stack.count-1].zone;
    node := ifx parent < 0 then p.first_root else p.zones[parent].first_child;
    previous := -1;
    while node >= 0 && p.zones[node].name != name {
        previous = node;
        node = p.zones[node].next_sibling;
    }
    if node < 0 {
        if !p.allocator.proc p.allocator = context.allocator;
        node = p.zones.count;
        z: Zone;
        z.name = copy_string(name, p.allocator);
        z.parent = parent;
        z.depth = p.stack.count;
        array_add(*p.zones, z);
        if previous >= 0 p.zones[previous].next_sibling = node;
        else if parent >= 0 p.zones[parent].first_child = node;
        else p.first_root = node;
    }
    start := sample(p);
    array_add(*p.stack, Profile_Block.{zone = node, start_ns = start});
}

end_zone :: (p: *Profiler = *default_profiler) {
    stop := sample(p);
    assert(p.stack.count > 0);
    block := p.stack[p.stack.count-1];
    p.stack.count -= 1;
    elapsed := stop - block.start_ns;
    assert(elapsed >= block.child_ns);
    p.zones[block.zone].frame_inclusive_ns += elapsed;
    p.zones[block.zone].frame_self_ns += elapsed - block.child_ns;
    p.zones[block.zone].frame_calls += 1;
    if p.stack.count p.stack[p.stack.count-1].child_ns += elapsed;
}

// The body is inside the defer's scope, including early exits.
scoped_zone :: (name: string, p: *Profiler, body: Code) #expand {
    begin_zone(name, p);
    defer end_zone(p);
    #insert body;
}
profile_block :: (name: string, body: Code) #expand {
    begin_zone(name);
    defer end_zone();
    #insert body;
}

// Publish one completed frame. No zones may be open. The first frame seeds
// the EMA; later frames (including idle ones) have weight alpha in [0,1].
update :: (p: *Profiler = *default_profiler, alpha: float64 = 0.1) {
    assert(!p.stack.count && alpha >= 0 && alpha <= 1);
    weight := ifx p.frames == 0 then 1.0 else alpha;
    for * z: p.zones {
        z.inclusive_ns = z.frame_inclusive_ns;
        z.self_ns = z.frame_self_ns;
        z.calls = z.frame_calls;
        z.ema_inclusive_ns += weight * (cast(float64) z.inclusive_ns - z.ema_inclusive_ns);
        z.ema_self_ns += weight * (cast(float64) z.self_ns - z.ema_self_ns);
        z.ema_calls += weight * (cast(float64) z.calls - z.ema_calls);
        z.frame_inclusive_ns = 0; z.frame_self_ns = 0; z.frame_calls = 0;
    }
    p.frames += 1;
}

// Borrowed until the next profiler mutation. Parent/child links index the view.
get_report :: (p: *Profiler = *default_profiler) -> [] Zone { return p.zones; }

// Return an owning string in context.allocator; the caller frees its data.
create_report :: (p: *Profiler = *default_profiler) -> string {
    b: String_Builder;
    defer free_buffers(*b);
    append(*b, "zone: inclusive ns | self ns | calls\n");
    node := p.first_root;
    while node >= 0 {
        z := p.zones[node];
        for 0..z.depth-1 append(*b, "  ");
        print_to_builder(*b, "%: % | % | %\n", z.name, z.inclusive_ns, z.self_ns, z.calls);
        if z.first_child >= 0 { node = z.first_child; continue; }
        while node >= 0 && p.zones[node].next_sibling < 0 node = p.zones[node].parent;
        if node >= 0 node = p.zones[node].next_sibling;
    }
    return builder_to_string(*b);
}

print_report :: (p: *Profiler = *default_profiler) {
    report := create_report(p);
    defer free(report.data);
    print("%", report);
}

// Release all accumulated paths/history; preserve the clock for reuse.
reset :: (p: *Profiler = *default_profiler) {
    assert(!p.stack.count);
    for p.zones free(it.name.data, p.allocator);
    array_free(p.zones); array_free(p.stack);
    clock := p.clock;
    p.* = .{};
    p.clock = clock;
}

#scope_file
sample :: (p: *Profiler) -> int {
    if p.clock return p.clock();
    #if OS != .WASM return to_nanoseconds(current_time_monotonic());
    else {
        // Missing a clock is a caller error, not a stream of zero samples.
        return p.clock();
    }
}
