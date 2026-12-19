// Win32 traversal and regular-file copies. Enumerate the very handle used for
// identity, not a second wildcard search by name. Children are opened by path;
// as on Unix, the trees must remain stable during a copy.
#scope_file
#import "Basic";
#import "File";
#import "String";
W :: #import "Windows";
Utf :: #import "Windows_Utf8";
Tables :: #import "Hash_Table";
kernel32 :: #system_library "kernel32";
GetFileInformationByHandleEx :: (file: W.HANDLE, kind: s32, buffer: *void, bytes: u32) -> W.BOOL #foreign kernel32;
FileFullDirectoryInfo :: 14;
FileIdInfo :: 18;
#assert size_of(Directory_Identity) == 24;

FILE_FULL_DIR_INFO :: struct {
    NextEntryOffset, FileIndex: u32;
    CreationTime, LastAccessTime, LastWriteTime, ChangeTime: s64;
    EndOfFile, AllocationSize: s64;
    FileAttributes, FileNameLength, EaSize: u32;
    FileName: [1] u16;
}
#assert size_of(FILE_FULL_DIR_INFO) == 72;

fail :: (error: u32) -> bool {
    W.SetLastError(error);
    return false;
}

release :: (data: *void) {
    error := W.GetLastError();
    free(data);
    W.SetLastError(error);
}

// Unlike open_file_descriptor with temporary storage, a deep walk needs to
// release each conversion before moving to the next sibling.
open_path :: (path: string, access: u32, disposition: u32, flags: u32) -> W.HANDLE {
    name, ok := Utf.utf8_to_wide(path);
    if !ok return null;
    defer release(name);
    return open_wide_file_descriptor(name, access, disposition, flags);
}

identity :: (fd: W.HANDLE, id: *Directory_Identity) -> bool {
    return GetFileInformationByHandleEx(fd, FileIdInfo, id, size_of(Directory_Identity)) != .FALSE;
}

attributes :: (path: string) -> u32, bool {
    fd := open_path(path, 0, W.OPEN_EXISTING, W.FILE_FLAG_BACKUP_SEMANTICS);
    if fd == null return 0, false;
    info: W.BY_HANDLE_FILE_INFORMATION;
    ok := W.GetFileInformationByHandle(fd, *info) != .FALSE;
    return info.dwFileAttributes, close_file_descriptor(fd, ok);
}

#scope_export
is_directory :: (path: string) -> bool {
    flags, ok := attributes(path);
    return ok && (flags & W.FILE_ATTRIBUTE_DIRECTORY) != 0;
}

// Follow links. As on Unix, copy contents, not timestamps or permissions.
// A write failure may leave partial output.
copy_file :: (source: string, destination: string, allocator := context.allocator) -> bool {
    push_allocator(allocator);
    return copy_regular(source, destination, null);
}

#scope_file
// Recursive copies also reject collisions between source names (including
// case and 8.3 aliases) that resolve to the same output handle identity.
claim_output :: (outputs: *Directory_Set, id: Directory_Identity) -> bool {
    _, added := Tables.find_or_add(outputs, id);
    if !added return fail(W.ERROR_ALREADY_EXISTS);
    return true;
}

copy_regular :: (source: string, destination: string, outputs: *Directory_Set) -> bool {
    flags: u32;
    if outputs flags = W.FILE_FLAG_OPEN_REPARSE_POINT;
    input := open_path(source, W.GENERIC_READ, W.OPEN_EXISTING, flags);
    if input == null return false;
    ok := copy_to_path(input, destination, flags, outputs);
    return close_file_descriptor(input, ok);
}

copy_to_path :: (input: W.HANDLE, destination: string, flags: u32, outputs: *Directory_Set) -> bool {
    src: Directory_Identity;
    if !regular_identity(input, *src, false) return false;
    // OPEN_ALWAYS never truncates an existing file. Check both identities and
    // link count before changing the length through this same output handle.
    output := open_path(destination, W.GENERIC_WRITE | W.FILE_READ_ATTRIBUTES, W.OPEN_ALWAYS, flags);
    if output == null return false;
    ok := copy_contents(input, output, src, outputs);
    return close_file_descriptor(output, ok);
}

regular_identity :: (fd: W.HANDLE, id: *Directory_Identity, single_link: bool) -> bool {
    info: W.BY_HANDLE_FILE_INFORMATION;
    if W.GetFileInformationByHandle(fd, *info) == .FALSE return false;
    if (info.dwFileAttributes & (W.FILE_ATTRIBUTE_DIRECTORY | W.FILE_ATTRIBUTE_REPARSE_POINT)) != 0 return fail(W.ERROR_ACCESS_DENIED);
    if single_link && info.nNumberOfLinks != 1 return fail(W.ERROR_ACCESS_DENIED);
    return identity(fd, id);
}

copy_contents :: (input: W.HANDLE, output: W.HANDLE, src: Directory_Identity, outputs: *Directory_Set) -> bool {
    dst: Directory_Identity;
    if !regular_identity(output, *dst, outputs != null) return false;
    if same_directory(src, dst) return fail(W.ERROR_INVALID_PARAMETER);
    if outputs && !claim_output(outputs, dst) return false;
    if W.SetEndOfFile(output) == .FALSE return false;
    block: [32768] u8 = ---;
    while true {
        got := read_from_descriptor(input, block.data, block.count);
        if got <= 0 return got == 0;
        if !write_all_to_descriptor(output, block.data, got) return false;
    }
}

// NextEntryOffset chains eight-byte aligned records. A zero offset ends a
// batch, not the directory. FileNameLength counts bytes without a terminator.
Scan :: struct {
    batch: *u8;
    next: *FILE_FULL_DIR_INFO;
}
BATCH_BYTES :: 16384;
// Caller owns the name; the record is borrowed until the next scan.
next_entry :: (scan: *Scan, fd: W.HANDLE) -> string, *FILE_FULL_DIR_INFO, bool {
    while true {
        entry := scan.next;
        if !entry {
            if GetFileInformationByHandleEx(fd, FileFullDirectoryInfo, scan.batch, BATCH_BYTES) == .FALSE {
                return "", null, W.GetLastError() == W.ERROR_NO_MORE_FILES;
            }
            entry = cast(*FILE_FULL_DIR_INFO) scan.batch;
        }
        scan.next = null;
        if entry.NextEntryOffset != 0 scan.next = cast(*FILE_FULL_DIR_INFO) ((cast(*u8) entry) + entry.NextEntryOffset);
        name, ok := Utf.wide_to_utf8(entry.FileName.data, cast(s32) (entry.FileNameLength / 2));
        if !ok return "", null, false;
        if name != "." && name != ".." return name, entry, true;
        free(name);
    }
}

// Join one enumerated component without normalizing the caller's prefix.
// This also runs on a Windows compiler host with a non-Windows target.
child_separator :: (parent: string) -> string {
    last := parent[parent.count - 1]; // already opened, hence nonempty
    if last == #char "\\" || (parent.count == 2 && last == #char ":") return "";
    // Only the exact extended-length prefix disables slash parsing.
    if parent.count >= 4 && parent[0] == #char "\\" && parent[1] == #char "\\"
        && parent[2] == #char "?" && parent[3] == #char "\\" return "\\";
    if last == #char "/" return "";
    if parent.count >= 4 && slash(parent[0]) && slash(parent[1]) && slash(parent[3])
        && (parent[2] == #char "." || parent[2] == #char "?") return "\\";
    for < parent {
        if it == #char "/" return "/";
        if it == #char "\\" break;
    }
    return "\\";
}

slash :: (byte: u8) -> bool {
    return byte == #char "/" || byte == #char "\\";
}

child_path :: (parent: string, separator: string, name: string) -> string {
    result, ok := join(parent, separator, name);
    if !ok W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
    return result;
}

#scope_module
walk_directory :: (path: string, recursive: bool, selection: Selection, proc: $Visitor, data: $Data, visited: *Directory_Set, allocation_failed: *bool) -> bool {
    fd := open_path(path, W.FILE_LIST_DIRECTORY | W.FILE_READ_ATTRIBUTES, W.OPEN_EXISTING, W.FILE_FLAG_BACKUP_SEMANTICS);
    if fd == null return false;
    ok: bool = visit_entries(fd, path, recursive, selection, proc, data, visited, allocation_failed);
    return close_file_descriptor(fd, ok);
}

#scope_file
visit_entries :: (fd: W.HANDLE, path: string, recursive: bool, selection: Selection, proc: $Visitor, data: $Data, visited: *Directory_Set, allocation_failed: *bool) -> bool {
    id: Directory_Identity;
    if !identity(fd, *id) return false;
    _, added := Tables.find_or_add(visited, id);
    if !added return true;
    scan: Scan;
    scan.batch = cast(*u8) alloc(BATCH_BYTES);
    if !scan.batch return fail(W.ERROR_NOT_ENOUGH_MEMORY);
    defer release(scan.batch);
    separator := child_separator(path);
    while true {
        name, entry, ok := next_entry(*scan, fd);
        if !name return ok;
        flags := entry.FileAttributes;
        defer release(name.data);
        full := child_path(path, separator, name);
        if !full return false;
        defer release(full.data);
        visit := File_Visit_Info.{short_name = name, full_name = full};
        visit.is_symlink = (flags & W.FILE_ATTRIBUTE_REPARSE_POINT) != 0;
        if visit.is_symlink {
            if selection.follow_directory_symlinks {
                target, found := attributes(full);
                if !found {
                    error := W.GetLastError();
                    visit.had_error = true;
                    proc(*visit, data);
                    return fail(error);
                }
                visit.is_directory = (target & W.FILE_ATTRIBUTE_DIRECTORY) != 0;
            }
        } else {
            visit.is_directory = (flags & W.FILE_ATTRIBUTE_DIRECTORY) != 0;
            visit.is_regular = !visit.is_directory;
        }
        visit.descend_into_directory = recursive && visit.is_directory;
        wanted := (visit.is_symlink && selection.symlinks) || (!visit.is_symlink &&
            ((visit.is_directory && selection.directories) || (visit.is_regular && selection.files)));
        if wanted {
            if !selection.names_only {
                visit.modification_time = file_time_to_apollo(cast,no_check(u64) entry.LastWriteTime);
            }
            proc(*visit, data);
            if allocation_failed.* || visit.had_error return false;
        }
        if visit.descend_into_directory {
            nested: bool = walk_directory(full, recursive, selection, proc, data, visited, allocation_failed);
            if !nested return false;
        }
    }
}

#scope_export
// Merge regular files and directories. Skip reparse points in the source;
// refuse reparse roots, reparse destinations, multiply linked output files
// and equal or nested roots. Requires stable trees without mount aliases.
// A failure may leave created directories and partially copied files.
copy_directory :: (source: string, destination: string, allocator := context.allocator) -> bool {
    push_allocator(allocator);
    input := open_directory(source, W.FILE_LIST_DIRECTORY);
    if input == null return false;
    ok := copy_tree(input, destination);
    return close_file_descriptor(input, ok);
}

#scope_file
open_directory :: (path: string, access: u32) -> W.HANDLE {
    fd := open_path(path, access | W.FILE_READ_ATTRIBUTES, W.OPEN_EXISTING,
        W.FILE_FLAG_BACKUP_SEMANTICS | W.FILE_FLAG_OPEN_REPARSE_POINT);
    if fd == null return null;
    info: W.BY_HANDLE_FILE_INFORMATION;
    if W.GetFileInformationByHandle(fd, *info) != .FALSE {
        if (info.dwFileAttributes & (W.FILE_ATTRIBUTE_DIRECTORY | W.FILE_ATTRIBUTE_REPARSE_POINT)) == W.FILE_ATTRIBUTE_DIRECTORY return fd;
        W.SetLastError(W.ERROR_ACCESS_DENIED);
    }
    close_file_descriptor(fd, false);
    return null;
}

// A final path keeps the verbatim prefix: appending a child must not change
// unusual names (e.g. trailing dots) through Win32 lexical processing.
final_path :: (fd: W.HANDLE) -> string {
    capacity := W.GetFinalPathNameByHandleW(fd, null, 0, 0);
    if capacity == 0 return "";
    buffer := cast(*u16) alloc(cast(s64) capacity * size_of(u16));
    if !buffer { W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY); return ""; }
    defer release(buffer);
    count := W.GetFinalPathNameByHandleW(fd, buffer, capacity, 0);
    if count == 0 return "";
    if count >= capacity { W.SetLastError(W.ERROR_INSUFFICIENT_BUFFER); return ""; }
    path, ok := Utf.wide_to_utf8(buffer, cast(s32) count);
    if !ok return "";
    return path;
}

// Compare opened identities rather than folding input path case or trusting
// drive letters. Include the volume root, retaining its trailing backslash.
outside :: (path: string, other: Directory_Identity) -> bool {
    volume := path_volume_name(path);
    if !volume return fail(W.ERROR_INVALID_NAME);
    end := path.count;
    while end > volume.count + 1 {
        while end > volume.count && path[end-1] != #char "\\" end -= 1;
        if end <= volume.count return fail(W.ERROR_INVALID_NAME);
        if end > volume.count + 1 end -= 1;
        parent := open_directory(slice(path, 0, end), 0);
        if parent == null return false;
        id: Directory_Identity;
        if !close_file_descriptor(parent, identity(parent, *id)) return false;
        if same_directory(id, other) return fail(W.ERROR_INVALID_PARAMETER);
    }
    return true;
}

copy_tree :: (input: W.HANDLE, destination: string) -> bool {
    source := final_path(input);
    if !source return false;
    defer release(source.data);
    if !make_directory_if_it_does_not_exist(destination, recursive = true) return false;
    output := open_directory(destination, 0);
    if output == null return false;
    outputs: Directory_Set;
    defer release_visited(*outputs);
    ok := copy_roots(input, source, output, *outputs);
    return close_file_descriptor(output, ok);
}

copy_roots :: (input: W.HANDLE, source: string, output: W.HANDLE, outputs: *Directory_Set) -> bool {
    destination := final_path(output);
    if !destination return false;
    defer release(destination.data);
    src, dst: Directory_Identity;
    if !identity(input, *src) || !identity(output, *dst) return false;
    if same_directory(src, dst) return fail(W.ERROR_INVALID_PARAMETER);
    if !outside(source, dst) || !outside(destination, src) return false;
    if !claim_output(outputs, dst) return false;
    return copy_children(input, source, destination, outputs);
}

copy_subdirectory :: (source: string, destination: string, outputs: *Directory_Set) -> bool {
    wide, ok := Utf.utf8_to_wide(destination);
    if !ok return false;
    defer release(wide);
    if W.CreateDirectoryW(wide, null) == .FALSE && W.GetLastError() != W.ERROR_ALREADY_EXISTS return false;
    output := open_directory(destination, 0);
    if output == null return false;
    id: Directory_Identity;
    if !close_file_descriptor(output, identity(output, *id)) return false;
    if !claim_output(outputs, id) return false;
    input := open_directory(source, W.FILE_LIST_DIRECTORY);
    if input == null return false;
    copied := copy_children(input, source, destination, outputs);
    return close_file_descriptor(input, copied);
}

copy_children :: (input: W.HANDLE, source: string, destination: string, outputs: *Directory_Set) -> bool {
    scan: Scan;
    scan.batch = cast(*u8) alloc(BATCH_BYTES);
    if !scan.batch return fail(W.ERROR_NOT_ENOUGH_MEMORY);
    defer release(scan.batch);
    from_separator := child_separator(source);
    to_separator := child_separator(destination);
    while true {
        name, entry, ok := next_entry(*scan, input);
        if !name return ok;
        flags := entry.FileAttributes;
        defer release(name.data);
        if (flags & W.FILE_ATTRIBUTE_REPARSE_POINT) != 0 continue;
        from := child_path(source, from_separator, name);
        if !from return false;
        defer release(from.data);
        to := child_path(destination, to_separator, name);
        if !to return false;
        defer release(to.data);
        if (flags & W.FILE_ATTRIBUTE_DIRECTORY) != 0 {
            if !copy_subdirectory(from, to, outputs) return false;
        } else if !copy_regular(from, to, outputs) return false;
    }
}
