// A recursive ReadDirectoryChangesW subscription covers a whole tree. Keep
// directory IDs even for overlapping roots so a replacement or a retargeted
// junction cannot silently move an explicit registration out of coverage.
#scope_file
#import "Basic";
H :: #import "Hash_Table";
S :: #import "String";
W :: #import "Windows";
Utf :: #import "Windows_Utf8";

kernel32 :: #system_library "kernel32";
FILE_ID_INFO :: struct { volume, low, high: u64; }
FileIdInfo :: 18;
GetFileInformationByHandleEx :: (file: W.HANDLE, kind: s32, info: *FILE_ID_INFO, bytes: u32) -> W.BOOL #foreign kernel32;
VOLUME_NAME_NT :: 2;
ERROR_IO_INCOMPLETE :: 996;
ERROR_NOTIFY_ENUM_DIR :: 1022;
ERROR_NOT_FOUND :: 1168;
ERROR_DIRECTORY :: 267;
BUFFER_BYTES :: 65536; // Also the maximum supported over the network.
NOTIFY_MASK :: W.FILE_NOTIFY_CHANGE_FILE_NAME | W.FILE_NOTIFY_CHANGE_DIR_NAME | W.FILE_NOTIFY_CHANGE_ATTRIBUTES | W.FILE_NOTIFY_CHANGE_SIZE | W.FILE_NOTIFY_CHANGE_LAST_WRITE | W.FILE_NOTIFY_CHANGE_CREATION;

// Neither OVERLAPPED nor its buffer may move during a read. Only pointers
// to roots live in the resizable array. A handle has exactly one operation,
// so GetOverlappedResult can wait on it directly without an event handle.
Registered_Root :: struct {
    path: string;
    wide: *u16;
    handle: W.HANDLE;
    id: FILE_ID_INFO;
    canonical: [] u16;
    length: int; // Zero while the root is missing or failed.
    request: W.OVERLAPPED;
    buffer: *u8;
    reading: bool;
    removed: bool;
    retry: bool; // Coverage loss already reported on a previous poll.
}

#scope_module
Watch_State :: struct {
    allocator: Allocator;
    events_to_watch: File_Change_Events;
    merge_window_seconds: float64;
    watch_recursively: bool;
    pending: [..] Pending_Change;
    pending_scans: int;
    pending_by_path: H.Table(string, s64);
    retry_at: Apollo_Time;
    dispatching: bool;

    roots: [..] *Registered_Root;
    retry_delay_ms: s64 = FIRST_RETRY_MS;
    rescan_needed: bool;
    cookie: u32;
}

stop_watching :: (state: *Watch_State) {
    for state.roots destroy_root(it);
    array_free(state.roots);
}

register_directories :: (state: *Watch_State, directories: [] string) -> bool {
    failure: u32;
    for directories {
        root: *Registered_Root;
        for existing: state.roots if existing.path == it { root = existing; break; }
        fresh := !root;
        if fresh {
            name, ok := Utf.utf8_to_wide(it);
            if !ok { failure = W.GetLastError(); continue; }
            root = New(Registered_Root);
            if !root {
                free(name);
                failure = W.ERROR_NOT_ENOUGH_MEMORY;
                continue;
            }
            root.path = copy_string(it);
            root.wide = name;
            if it.count && !root.path {
                destroy_root(root);
                failure = W.ERROR_NOT_ENOUGH_MEMORY;
                continue;
            }
        }
        error := refresh(root);
        if error {
            failure = error;
            if fresh destroy_root(root);
            else state.rescan_needed = true;
            continue;
        }
        if fresh array_add(*state.roots, root);
    }
    error := subscribe(state);
    if error failure = error;
    if failure W.SetLastError(failure);
    return !failure;
}

retry_pending :: (state: *Watch_State) -> bool {
    for state.roots if !it.length return true;
    return false;
}

poll_directories :: (state: *Watch_State, now: Apollo_Time) {
    // The directory itself generates no notification. Check before decoding
    // queued names: stale writes must not be attributed to a replacement.
    for state.roots {
        missing := !it.length;
        if missing && now < state.retry_at continue;
        refresh(it);
        if it.removed {
            it.removed = false;
            state.rescan_needed = true;
            path := copy_string(it.path);
            if !queue_change(state, path, .REMOVED, 0, now) free(path);
        }
    }
    subscribe(state);
    for state.roots {
        if it.reading drain(state, it, now);
        // Report transitions, not every failed attempt to reestablish a
        // subscription (a path can open but not support notifications).
        missing := !it.length;
        if missing != it.retry state.rescan_needed = true;
        it.retry = missing;
    }
    if state.rescan_needed {
        state.rescan_needed = false;
        queue_change(state, "", .RESCAN, 0, now);
    }
    if !retry_pending(state) {
        state.retry_delay_ms = FIRST_RETRY_MS;
        state.retry_at = .{};
    } else if state.retry_at <= now {
        state.retry_at = current_time_monotonic() + milliseconds_to_apollo(state.retry_delay_ms);
        state.retry_delay_ms = min(state.retry_delay_ms * 2, MAX_RETRY_MS);
    }
}

#scope_file

destroy_root :: (root: *Registered_Root) {
    release_directory(root);
    array_free(root.canonical);
    free(root.wide);
    free(root.path);
    free(root);
}

release_directory :: (root: *Registered_Root) {
    if root.reading {
        // Cancellation races normal completion. Even ERROR_NOT_FOUND is
        // not permission to release the request until completion is joined.
        if W.CancelIoEx(root.handle, *root.request) == .FALSE {
            error := W.GetLastError();
            if error != ERROR_NOT_FOUND log_error("File_Watcher: CancelIoEx failed (%)", error);
        }
        bytes: u32;
        W.GetOverlappedResult(root.handle, *root.request, *bytes, .TRUE);
        root.reading = false;
    }
    if root.handle != null W.CloseHandle(root.handle);
    root.handle = null;
    free(root.buffer);
    root.buffer = null;
}

same_directory :: (a: FILE_ID_INFO, b: FILE_ID_INFO) -> bool {
    return a.volume == b.volume && a.low == b.low && a.high == b.high;
}

// Compare normalized NT paths, not case-folded caller spellings. Reuse the
// wide buffer on each poll, including when a symlink target moves in place.
identify :: (root: *Registered_Root, handle: W.HANDLE, id: *FILE_ID_INFO) -> u32 {
    info: W.BY_HANDLE_FILE_INFORMATION;
    if W.GetFileInformationByHandle(handle, *info) == .FALSE return W.GetLastError();
    if !(info.dwFileAttributes & W.FILE_ATTRIBUTE_DIRECTORY) return ERROR_DIRECTORY;
    if GetFileInformationByHandleEx(handle, FileIdInfo, id, size_of(FILE_ID_INFO)) == .FALSE return W.GetLastError();
    if !root.canonical.data {
        root.canonical = NewArray(256, u16, false);
        if !root.canonical.data return W.ERROR_NOT_ENOUGH_MEMORY;
    }
    while true {
        n := W.GetFinalPathNameByHandleW(handle, root.canonical.data, cast(u32) root.canonical.count, VOLUME_NAME_NT);
        if !n return W.GetLastError();
        if cast(int) n < root.canonical.count {
            root.length = cast(int) n;
            return 0;
        }
        array_free(root.canonical);
        root.canonical = NewArray(cast(int) n + 1, u16, false);
        if !root.canonical.data return W.ERROR_NOT_ENOUGH_MEMORY;
    }
}

refresh :: (root: *Registered_Root) -> u32 {
    share: u32 = W.FILE_SHARE_READ | W.FILE_SHARE_WRITE | W.FILE_SHARE_DELETE;
    handle := W.CreateFileW(root.wide, W.FILE_LIST_DIRECTORY | W.FILE_READ_ATTRIBUTES, share, null,
                            W.OPEN_EXISTING, W.FILE_FLAG_BACKUP_SEMANTICS | W.FILE_FLAG_OVERLAPPED, null);
    known := root.length != 0;
    id: FILE_ID_INFO;
    error: u32;
    if handle == W.INVALID_HANDLE_VALUE error = W.GetLastError();
    else error = identify(root, handle, *id);
    if !error && root.handle != null && same_directory(root.id, id) {
        W.CloseHandle(handle);
        return 0;
    }
    // Access errors mean loss of coverage, not proof of deletion.
    if known && ((!error && !same_directory(root.id, id)) || error == W.ERROR_FILE_NOT_FOUND ||
                 error == W.ERROR_PATH_NOT_FOUND || error == ERROR_DIRECTORY) root.removed = true;
    if root.handle != null release_directory(root);
    if error {
        root.length = 0;
        if handle != W.INVALID_HANDLE_VALUE W.CloseHandle(handle);
        return error;
    }
    root.handle = handle;
    root.id = id;
    return 0;
}

covered :: (state: *Watch_State, root: *Registered_Root, index: int) -> bool {
    for state.roots {
        if !it.length || root == it continue;
        if same_directory(it.id, root.id) {
            if it_index < index return true;
            continue;
        }
        if !state.watch_recursively || it.length >= root.length continue;
        if it.canonical[it.length-1] != #char "\\" && root.canonical[it.length] != #char "\\" continue;
        if !memcmp(it.canonical.data, root.canonical.data, it.length * size_of(u16)) return true;
    }
    return false;
}

subscribe :: (state: *Watch_State) -> u32 {
    failure: u32;
    for state.roots {
        if it.handle == null continue;
        if covered(state, it, it_index) {
            // Retaining a handle below another root can block a rename
            // of the outer directory. Reopen by path on the next poll.
            if it.reading state.rescan_needed = true;
            release_directory(it);
            continue;
        }
        if it.reading continue;
        it.buffer = cast(*u8) alloc(BUFFER_BYTES);
        error := begin_read(it, state.watch_recursively);
        if error {
            failure = error;
            release_directory(it);
            it.length = 0;
        }
    }
    return failure;
}

begin_read :: (root: *Registered_Root, recursive: bool) -> u32 {
    if !root.buffer return W.ERROR_NOT_ENOUGH_MEMORY;
    root.request = .{};
    subtree := ifx recursive then W.BOOL.TRUE else W.BOOL.FALSE;
    if W.ReadDirectoryChangesW(root.handle, root.buffer, BUFFER_BYTES, subtree, NOTIFY_MASK, null, *root.request, null) == .FALSE {
        error := W.GetLastError();
        if error != W.ERROR_IO_PENDING return error;
    }
    root.reading = true;
    return 0;
}

// Windows buffers subsequent changes on the handle between reads. Drain
// through the first pending operation, not just the first completed buffer.
drain :: (state: *Watch_State, root: *Registered_Root, now: Apollo_Time) {
    while true {
        bytes: u32;
        error: u32;
        if W.GetOverlappedResult(root.handle, *root.request, *bytes, .FALSE) == .FALSE {
            error = W.GetLastError();
            if error == ERROR_IO_INCOMPLETE return;
        }
        root.reading = false;
        overflow := error == ERROR_NOTIFY_ENUM_DIR || (!error && !bytes);
        if overflow {
            queue_change(state, "", .OVERFLOW | .RESCAN, 0, now);
            error = 0;
        } else if !error {
            if bytes > BUFFER_BYTES || !decode(state, root, cast(int) bytes, now) state.rescan_needed = true;
        }
        if !error error = begin_read(root, state.watch_recursively);
        if error {
            // Some providers report enumeration loss when reissuing the
            // read rather than on completion. Retire this handle and retry.
            if error == ERROR_NOTIFY_ENUM_DIR queue_change(state, "", .OVERFLOW | .RESCAN, 0, now);
            log_error("File_Watcher: read on % failed (%)", root.path, error);
            release_directory(root);
            root.length = 0;
            return;
        }
        if overflow return;
    }
}

// FILE_NOTIFY_INFORMATION has a variable, counted UTF-16 tail. Don't use
// sizeof(struct) as the header length: it includes FileName[1] and padding.
decode :: (state: *Watch_State, root: *Registered_Root, bytes: int, now: Apollo_Time) -> bool {
    HEADER :: 3 * size_of(u32);
    offset := 0;
    rename_cookie: u32;
    while true {
        left := bytes - offset;
        if left < HEADER return false;
        record := cast(*W.FILE_NOTIFY_INFORMATION) (root.buffer + offset);
        count := cast(int) record.FileNameLength;
        next := cast(int) record.NextEntryOffset;
        if !count || (count & 1) || count > left - HEADER return false;
        if next && ((next & 3) || next < HEADER + count || next > left - HEADER) return false;
        name, valid := Utf.wide_to_utf8(cast(*u16) (root.buffer + offset + HEADER), cast(s32) (count / 2));
        if !valid return false;
        defer free(name);
        if S.contains(name, cast(u8) 0) return false;
        S.path_overwrite_separators(name);
        path := S.path_join(root.path, name);
        if !path return false;

        // Only adjacent halves form a pair. Never infer a rename across
        // lost records or unrelated operations on another handle.
        action := record.Action;
        if rename_cookie && action != W.FILE_ACTION_RENAMED_NEW_NAME {
            state.rescan_needed = true;
            rename_cookie = 0;
        }
        events: File_Change_Events;
        cookie: u32;
        if action == W.FILE_ACTION_ADDED {
            events = .ADDED;
            // A whole populated directory moved in from outside may arrive
            // as a single add, with no records for its children.
            if state.watch_recursively {
                wide, ok := Utf.utf8_to_wide(path);
                if ok {
                    attributes := W.GetFileAttributesW(wide);
                    if attributes & W.FILE_ATTRIBUTE_DIRECTORY state.rescan_needed = true;
                    free(wide);
                } else state.rescan_needed = true;
            }
        } else if action == W.FILE_ACTION_REMOVED events = .REMOVED;
        else if action == W.FILE_ACTION_MODIFIED events = .MODIFIED;
        else if action == W.FILE_ACTION_RENAMED_OLD_NAME {
            if state.cookie == 0xffff_ffff state.cookie = 0;
            state.cookie += 1;
            rename_cookie = state.cookie;
            cookie = rename_cookie;
            events = .MOVED | .MOVED_FROM;
        } else if action == W.FILE_ACTION_RENAMED_NEW_NAME {
            if !rename_cookie state.rescan_needed = true;
            cookie = rename_cookie;
            rename_cookie = 0;
            events = .MOVED | .MOVED_TO;
        } else state.rescan_needed = true;
        if !queue_change(state, path, events, cookie, now) free(path);
        if !next return !rename_cookie;
        offset += next;
    }
}
