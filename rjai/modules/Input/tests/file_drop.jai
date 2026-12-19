// Exercise the provider handoff without opening a native window.
#load "../module.jai";

Drop_Test_Heap :: struct {
    backing: Allocator;
    live: int;
}

track_drop :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, data: *void) -> *void {
    heap := cast(*Drop_Test_Heap) data;
    result := heap.backing.proc(mode, size, old_size, old_memory, heap.backing.data);
    if mode == .ALLOCATE && result heap.live += 1;
    if mode == .FREE && old_memory heap.live -= 1;
    return result;
}

#if OS == .WINDOWS {
    FIRST :: "C:\\two words";
    SECOND :: "C:\\雪";
} else {
    FIRST :: "/two words";
    SECOND :: "/雪";
}

main :: () {
    window := cast(Window_Type) 17;
    injected: Event;
    injected.type = .DRAG_AND_DROP_FILES;
    array_add(*injected.files, FIRST);
    defer array_free(injected.files);
    array_add(*events_this_frame, injected);
    array_reserve(*events_this_frame, 3);

    heap: Drop_Test_Heap;
    heap.backing = context.allocator;
    pump := context;
    pump.allocator = .{track_drop, *heap};
    source := copy_string(FIRST);
    paths := string.[source, SECOND];
    push_context pump {
        ok := publish_file_drop(window, paths);
        assert(ok);
        paths[1] = "";
        ok = publish_file_drop(window, paths);
        assert(!ok);
        paths[1] = FIRST;
        ok = publish_file_drop(window, paths);
        assert(ok);
    }
    source.data[0] = 33;
    free(source);
    assert(heap.live == 2 && events_this_frame.count == 3);
    drop := events_this_frame[1];
    assert(drop.type == .DRAG_AND_DROP_FILES && drop.window == window);
    assert(drop.files.count == 2 && drop.files[0] == FIRST && drop.files[1] == SECOND);
    assert(events_this_frame[2].files[1] == FIRST);
    retained := copy_string(drop.files[1]);
    defer free(retained);
    // Consumer removes one event before the next snapshot.
    events_this_frame.count -= 1;
    begin_frame();
    assert(heap.live == 0 && events_this_frame.count == 0);
    assert(retained == SECOND && injected.files[0] == FIRST);

    push_context pump {
        paths[0] = SECOND;
        ok := publish_file_drop(window, paths);
        assert(ok);
    }
    assert(heap.live == 1);
    release_input_frame_storage();
    release_input_frame_storage();
    assert(heap.live == 0 && events_this_frame.data == null);
}
