// FSEvents delivers file notifications asynchronously. process_changes polls
// already delivered batches; a zero merge window doesn't flush the daemon.
// A serial dispatch queue owns the native inbox; no Jai context, watcher
// pointer or user storage crosses to a framework thread.
#scope_file
#import "Basic";
P :: #import "Darwin";
H :: #import "Hash_Table";
#import "String";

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

    queue: *void;
    path_key, file_id_key: *void;
    roots: [..] Root;
    retry_delay_ms: int = FIRST_RETRY_MS;
    next_cookie: u32;
    rescan: bool;
}

start_watching :: (state: *Watch_State) -> bool {
    // FSEvents.h defines kFSEventStreamEventExtendedDataPathKey and
    // kFSEventStreamEventExtendedFileIDKey as string constants, not exported
    // globals. Only the polling thread uses these two owned CFStrings.
    state.path_key = P.CFStringCreateWithFileSystemRepresentation(null, "path");
    if !state.path_key return false;
    defer if !state.queue P.CFRelease(state.path_key);
    state.file_id_key = P.CFStringCreateWithFileSystemRepresentation(null, "fileID");
    if !state.file_id_key return false;
    defer if !state.queue P.CFRelease(state.file_id_key);
    state.queue = dispatch_queue_create("File_Watcher", null);
    return state.queue != null;
}

stop_watching :: (state: *Watch_State) {
    for *state.roots {
        stop_stream(it);
        free(it.path);
    }
    array_free(state.roots);
    P.dispatch_release(state.queue);
    P.CFRelease(state.file_id_key);
    P.CFRelease(state.path_key);
}

register_directories :: (state: *Watch_State, directories: [] string) -> bool {
    success := true;
    for path: directories {
        if !path || contains(path, cast(u8) 0) { success = false; continue; }
        root: *Root;
        for *state.roots if it.path == path { root = it; break; }
        if root {
            if root.stream && current_root(root) continue;
            stop_stream(root);
            state.rescan = true;
            if !start_stream(state, root, true) success = false;
            continue;
        }
        fresh: Root;
        fresh.path = to_string(to_c_string(path), path.count);
        if !start_stream(state, *fresh, true) {
            free(fresh.path);
            success = false;
            continue;
        }
        array_add(*state.roots, fresh);
    }
    return success;
}

retry_pending :: (state: *Watch_State) -> bool {
    for state.roots if !it.stream return true;
    return false;
}

poll_directories :: (state: *Watch_State, now: Apollo_Time) {
    retry := now >= state.retry_at;
    for *root: state.roots {
        if !root.stream {
            if retry && start_stream(state, root) state.rescan = true;
            continue;
        }
        batch := Drain.{inbox = root.inbox};
        dispatch_sync_f(state.queue, *batch, drain);
        defer {
            if batch.paths P.CFRelease(batch.paths);
            if batch.flags P.CFRelease(batch.flags);
        }
        if batch.overflow queue_change(state, "", .OVERFLOW | .RESCAN, 0, now);
        valid := current_root(root);
        if batch.paths && !consume(state, root, *batch, now, valid) valid = false;
        if !valid {
            info: P.stat_t;
            if P.stat(root.path.data, *info) != 0 && P.errno() == P.ENOENT notify(state, root.path, .REMOVED, 0, now);
            stop_stream(root);
            state.rescan = true;
            start_stream(state, root);
        }
    }
    if state.rescan {
        queue_change(state, "", .RESCAN, 0, now);
        state.rescan = false;
        state.retry_delay_ms = FIRST_RETRY_MS;
    }
    if !retry_pending(state) state.retry_at = .{};
    else if retry {
        state.retry_at = current_time_monotonic() + milliseconds_to_apollo(state.retry_delay_ms);
        state.retry_delay_ms = min(state.retry_delay_ms * 2, MAX_RETRY_MS);
    }
}

#scope_file
Root :: struct {
    path, absolute: string; // Owned, NUL-terminated. Keep the caller's spelling for callbacks.
    device: s32;
    inode: u64;
    stream: P.FSEventStreamRef;
    inbox: *void;
}

current_root :: (root: *Root) -> bool {
    info: P.stat_t;
    if P.stat(root.path.data, *info) != 0 || info.st_dev != root.device || info.st_ino != root.inode return false;
    // The target may have moved while a symlink was retargeted to follow it.
    return P.stat(root.absolute.data, *info) == 0 && info.st_dev == root.device && info.st_ino == root.inode;
}

stop_stream :: (root: *Root) {
    if !root.stream return;
    P.FSEventStreamStop(root.stream);
    P.FSEventStreamInvalidate(root.stream);
    P.FSEventStreamRelease(root.stream);
    P.CFRelease(root.inbox);
    P.free(root.absolute.data);
    root.stream = null;
    root.inbox = null;
    root.absolute = "";
}

start_stream :: (state: *Watch_State, root: *Root, explicit := false) -> bool {
    info: P.stat_t;
    if P.stat(root.path.data, *info) != 0 {
        if explicit log_error("File_Watcher: stat %: %", root.path, to_string(P.strerror(P.errno())));
        return false;
    }
    if !P.S_ISDIR(info.st_mode) {
        if explicit log_error("File_Watcher: % is not a directory", root.path);
        return false;
    }
    resolved := P.realpath(root.path.data, null);
    if !resolved {
        if explicit log_error("File_Watcher: realpath %: %", root.path, to_string(P.strerror(P.errno())));
        return false;
    }
    defer if explicit && !root.stream log_error("File_Watcher: cannot start FSEvents on %", root.path);
    defer if !root.stream P.free(resolved);
    path := P.CFStringCreateWithFileSystemRepresentation(null, resolved);
    if !path return false;
    defer P.CFRelease(path);
    locations := CFArrayCreateMutable(null, 0, *P.kCFTypeArrayCallBacks);
    if !locations return false;
    defer P.CFRelease(locations);
    CFArrayAppendValue(locations, path);
    inbox := CFArrayCreateMutable(null, 0, *P.kCFTypeArrayCallBacks);
    if !inbox return false;
    defer if !root.stream P.CFRelease(inbox);
    if !reset_inbox(inbox) return false;
    options :: P.kFSEventStreamCreateFlagUseCFTypes |
        P.kFSEventStreamCreateFlagNoDefer |
        P.kFSEventStreamCreateFlagWatchRoot |
        P.kFSEventStreamCreateFlagFileEvents |
        P.kFSEventStreamCreateFlagUseExtendedData;
    config := P.FSEventStreamContext.{info = inbox, retain = retain_info, release = release_info};
    stream := P.FSEventStreamCreate(null, receive, *config, locations, P.kFSEventStreamEventIdSinceNow, 0.01, options);
    if !stream return false;
    P.FSEventStreamSetDispatchQueue(stream, state.queue);
    if !P.FSEventStreamStart(stream) {
        P.FSEventStreamInvalidate(stream);
        P.FSEventStreamRelease(stream);
        return false;
    }
    root.stream = stream;
    root.inbox = inbox;
    root.absolute = to_string(resolved);
    root.device = info.st_dev;
    root.inode = info.st_ino;
    return true;
}

// The stream and the caller hold independent CF references. The stream may
// release its context after stop_stream returns. All retained event objects
// then die with the inbox, even when no further poll will take ownership.
retain_info :: (info: *void) -> *void #c_call { return P.CFRetain(info); }
release_info :: (info: *void) #c_call { P.CFRelease(info); }

reset_inbox :: (inbox: *void) -> bool #no_context {
    paths := CFArrayCreateMutable(null, 0, *P.kCFTypeArrayCallBacks);
    if !paths return false;
    flags := CFDataCreateMutable(null, 0);
    if !flags { P.CFRelease(paths); return false; }
    CFArraySetValueAtIndex(inbox, 0, paths);
    CFArraySetValueAtIndex(inbox, 1, flags);
    P.CFRelease(paths);
    P.CFRelease(flags);
    return true;
}

#scope_module
// Bound backlog even if the application stops polling. One extra flag word
// latches overflow until the poll takes the preceding complete batches.
MAX_BUFFERED_EVENTS :: 65536;
receive :: (stream: *void, inbox: *void, count: u64, dictionaries: *void, masks: *u32, ids: *u64) #c_call {
    paths := CFArrayGetValueAtIndex(inbox, 0);
    flags := CFArrayGetValueAtIndex(inbox, 1);
    n := CFArrayGetCount(paths);
    if CFDataGetLength(flags) != n * 4 return;
    if count > cast(u64)(MAX_BUFFERED_EVENTS - n) {
        overflow: u32 = P.kFSEventStreamEventFlagUserDropped;
        CFDataAppendBytes(flags, cast(*u8) *overflow, 4);
        return;
    }
    CFArrayAppendArray(paths, dictionaries, .{0, cast(s64) count});
    CFDataAppendBytes(flags, cast(*u8) masks, cast(s64) count * 4);
}

Drain :: struct { inbox, paths, flags: *void; overflow: bool; }
#scope_file
drain :: (batch: *Drain) #c_call {
    flags := CFArrayGetValueAtIndex(batch.inbox, 1);
    if !CFDataGetLength(flags) return;
    batch.paths = P.CFRetain(CFArrayGetValueAtIndex(batch.inbox, 0));
    batch.flags = P.CFRetain(flags);
    batch.overflow = CFDataGetLength(flags) != CFArrayGetCount(batch.paths) * 4;
    if !reset_inbox(batch.inbox) {
        CFArrayRemoveAllValues(batch.paths);
        CFDataSetLength(batch.flags, 0);
        P.CFRelease(batch.paths);
        P.CFRelease(batch.flags);
        batch.paths = null;
        batch.flags = null;
        batch.overflow = true;
    }
}

// Component boundaries matter: /src is not an ancestor of /src2. Nested
// streams continue following independently registered roots after displacement,
// but only the outermost covering stream reports any particular descendant.
relative_name :: (base: string, path: string) -> bool, string {
    if path == base return true, "";
    if !begins_with(path, base) return false, "";
    offset := base.count;
    if base != "/" {
        if path[offset] != #char "/" return false, "";
        offset += 1;
    }
    return true, slice(path, offset, path.count - offset);
}

primary_stream :: (state: *Watch_State, root: *Root) -> bool {
    earlier := true;
    for *other: state.roots {
        if other == root { earlier = false; continue; }
        if !other.stream continue;
        if earlier && other.absolute == root.absolute return false;
        if state.watch_recursively && other.absolute.count < root.absolute.count {
            inside, suffix := relative_name(other.absolute, root.absolute);
            if inside return false;
        }
    }
    return true;
}

notify :: (state: *Watch_State, path: string, events: File_Change_Events, cookie: u32, now: Apollo_Time) {
    if !(events & state.events_to_watch) return;
    owned := copy_string(path);
    if !queue_change(state, owned, events, cookie, now) free(owned);
}

consume :: (state: *Watch_State, root: *Root, batch: *Drain, now: Apollo_Time, valid: bool) -> bool {
    report := valid && primary_stream(state, root);
    restart := false;
    Move :: struct { path: string; events: File_Change_Events; }
    moves: H.Table(u64, Move);
    defer H.deinit(*moves);
    flags := cast(*u32) CFDataGetBytePtr(batch.flags);
    for i: 0..CFArrayGetCount(batch.paths)-1 {
        mask := flags[i];
        DROPPED :: P.kFSEventStreamEventFlagUserDropped |
            P.kFSEventStreamEventFlagKernelDropped;
        if mask & DROPPED queue_change(state, "", .OVERFLOW | .RESCAN, 0, now);
        RESCAN_REQUIRED :: P.kFSEventStreamEventFlagMustScanSubDirs |
            P.kFSEventStreamEventFlagEventIdsWrapped |
            P.kFSEventStreamEventFlagMount |
            P.kFSEventStreamEventFlagUnmount;
        if mask & RESCAN_REQUIRED state.rescan = true;
        if mask & P.kFSEventStreamEventFlagRootChanged {
            restart = true;
            state.rescan = true;
            continue;
        }
        if !report continue;
        dictionary := CFArrayGetValueAtIndex(batch.paths, i);
        name := CFDictionaryGetValue(dictionary, state.path_key);
        if !name { state.rescan = true; continue; }
        bytes: [1024] u8 = ---;
        // Compare with realpath in UTF-8. CFStringGetFileSystemRepresentation
        // decomposes accents even on normalization-preserving APFS.
        if !P.CFStringGetCString(name, bytes.data, bytes.count, P.kCFStringEncodingUTF8) {
            state.rescan = true;
            continue;
        }
        absolute := to_string(bytes.data);
        inside, tail := relative_name(root.absolute, absolute);
        if !inside { state.rescan = true; continue; }
        if !state.watch_recursively && contains(tail, cast(u8) #char "/") continue;
        path := root.path;
        if tail {
            if path[path.count-1] == #char "/" path = sprint("%1%2", path, tail);
            else path = sprint("%1/%2", path, tail);
        }
        defer if tail free(path);
        events: File_Change_Events;
        if mask & P.kFSEventStreamEventFlagItemCreated events |= .ADDED;
        if mask & P.kFSEventStreamEventFlagItemRemoved events |= .REMOVED;
        MODIFICATIONS :: P.kFSEventStreamEventFlagItemModified |
            P.kFSEventStreamEventFlagItemInodeMetaMod |
            P.kFSEventStreamEventFlagItemFinderInfoMod |
            P.kFSEventStreamEventFlagItemChangeOwner |
            P.kFSEventStreamEventFlagItemXattrMod;
        if mask & MODIFICATIONS events |= .MODIFIED;
        if (mask & P.kFSEventStreamEventFlagItemCreated) && (mask & P.kFSEventStreamEventFlagItemRemoved) state.rescan = true;
        notify(state, path, events, 0, now);
        if !(mask & P.kFSEventStreamEventFlagItemRenamed) continue;

        // FSEvents provides no move cookie or direction. Match only a source
        // and destination with the same extended file ID in this drain. Never
        // assume consecutive notifications represent one rename. A directory
        // could have left and reentered the tree with unobserved edits.
        if (mask & P.kFSEventStreamEventFlagItemIsDir) && state.watch_recursively state.rescan = true;
        number := CFDictionaryGetValue(dictionary, state.file_id_key);
        inode: u64;
        if !number || !CFNumberGetValue(number, SINT64_TYPE, *inode) || !inode {
            notify(state, path, .MOVED, 0, now);
            state.rescan = true;
            continue;
        }
        info: P.stat_t;
        status := P.lstat(bytes.data, *info);
        if status != 0 && P.errno() != P.ENOENT && P.errno() != P.ENOTDIR {
            notify(state, path, .MOVED, 0, now);
            state.rescan = true;
            continue;
        }
        direction: File_Change_Events = .MOVED | .MOVED_FROM;
        if status == 0 && info.st_ino == inode direction = .MOVED | .MOVED_TO;
        found, other := H.table_remove(*moves, inode);
        if !found {
            H.table_set(*moves, inode, Move.{copy_string(path), direction});
            continue;
        }
        defer free(other.path);
        if other.events == direction || path == other.path {
            notify(state, path, direction, 0, now);
            notify(state, other.path, other.events, 0, now);
            state.rescan = true;
            continue;
        }
        if state.next_cookie == 0xffffffff state.next_cookie = 0;
        state.next_cookie += 1;
        source := ifx direction & .MOVED_FROM then path else other.path;
        destination := ifx direction & .MOVED_TO then path else other.path;
        notify(state, source, .MOVED | .MOVED_FROM, state.next_cookie, now);
        notify(state, destination, .MOVED | .MOVED_TO, state.next_cookie, now);
    }
    for *moves {
        notify(state, it.path, it.events, 0, now);
        free(it.path);
        state.rescan = true;
    }
    return !restart;
}

// Additional CoreFoundation collection and libSystem dispatch operations.
System :: #system_library "System";
CF :: #system_library "CoreFoundation.framework";
SINT64_TYPE :: 4;
dispatch_queue_create :: (label: *u8, attributes: *void) -> *void #foreign System;
#scope_module
dispatch_sync_f :: (queue: *void, data: *Drain, work: #type (batch: *Drain) #c_call) #foreign System;
#scope_file
CFRange :: struct { location, length: s64; }
CFArrayCreateMutable :: (allocator: *void, capacity: s64, callbacks: *P.CFArrayCallBacks) -> *void #foreign CF;
CFArraySetValueAtIndex :: (array: *void, index: s64, value: *void) #foreign CF;
CFArrayAppendValue :: (array: *void, value: *void) #foreign CF;
CFArrayAppendArray :: (array: *void, source: *void, range: CFRange) #foreign CF;
CFArrayRemoveAllValues :: (array: *void) #foreign CF;
CFArrayGetValueAtIndex :: (array: *void, index: s64) -> *void #foreign CF;
CFArrayGetCount :: (array: *void) -> s64 #foreign CF;
CFDataCreateMutable :: (allocator: *void, capacity: s64) -> *void #foreign CF;
CFDataGetLength :: (data: *void) -> s64 #foreign CF;
CFDataSetLength :: (data: *void, length: s64) #foreign CF;
CFDataGetBytePtr :: (data: *void) -> *u8 #foreign CF;
CFDataAppendBytes :: (data: *void, bytes: *u8, length: s64) #foreign CF;
CFDictionaryGetValue :: (dictionary: *void, key: *void) -> *void #foreign CF;
CFNumberGetValue :: (number: *void, kind: s64, result: *void) -> u8 #foreign CF;
