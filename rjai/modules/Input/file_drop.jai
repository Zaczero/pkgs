// Native file-drop payloads belong to the snapshot, not to individual Event
// copies. Never recover an owner from the public, editable event array.
#scope_file
File_Drop_Block :: struct {
    next: *File_Drop_Block;
    owner: Allocator;
}
frame_file_drops: *File_Drop_Block;

#scope_module
// Providers pass borrowed decoded absolute paths without NUL for this call only.
// A false result publishes nothing. Event queue growth follows Basic.array_add.
publish_file_drop :: (window: Window_Type, paths: []string) -> bool {
    // One allocation: owner header, aligned string descriptors, packed bytes.
    #assert align_of(File_Drop_Block) >= align_of(string);
    if paths.count <= 0 || !paths.data return false;
    if paths.count > (S64_MAX - size_of(File_Drop_Block)) / size_of(string) return false;
    bytes := size_of(File_Drop_Block) + paths.count * size_of(string);
    for path: paths {
        if path.count <= 0 || !path.data || path.count > S64_MAX - bytes return false;
        bytes += path.count;
    }

    owner := context.allocator;
    block := cast(*File_Drop_Block) alloc(bytes, owner);
    if !block return false;
    block.owner = owner;
    block.next = frame_file_drops;
    files := cast(*string) (block + 1);
    cursor := cast(*u8) (files + paths.count);
    for path, i: paths {
        memcpy(cursor, path.data, path.count);
        files[i].count = path.count;
        files[i].data = cursor;
        cursor += path.count;
    }

    event: Event;
    event.type = .DRAG_AND_DROP_FILES;
    event.window = window;
    event.files.count = paths.count;
    event.files.allocated = paths.count;
    event.files.data = files;
    array_add(*events_this_frame, event);
    frame_file_drops = block;
    return true;
}

release_file_drops :: () {
    while frame_file_drops {
        block := frame_file_drops;
        frame_file_drops = block.next;
        free(block, block.owner);
    }
}
