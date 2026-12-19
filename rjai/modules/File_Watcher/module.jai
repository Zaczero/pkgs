// Native directory change notification. Recursive watchers include new
// subdirectories. process_changes polls without waiting for new events,
// merges repeated changes to one path within merge_window_seconds and calls
// the callback once per change after that window has passed. The change and
// its path are valid only for the duration of the call.
//
// Paired rename notifications arrive as MOVED_FROM and MOVED_TO changes carrying
// the same move_cookie; a directory renamed within the watched tree stays
// watched under its new name. Every supplied root is a path, retried if it
// disappears even when it overlaps another root. Overlapping roots share
// watches, and callbacks use the outer tree's names for its descendants.
// A child reached through a symlink is not watched unless supplied as a root.
// Keep the process working directory unchanged while any registered root is
// relative. Use absolute roots if the working directory can change.
//
// Events use names reconstructed from the watches, not a filesystem snapshot.
// Root paths are checked at each poll. If an unwatched ancestor or symlink
// makes a root path stop naming its watched directory and then restores it
// between polls, events can still use the registered name without a RESCAN.
// On detected coverage loss or ambiguity, including a populated subtree
// discovered after its contents changed, refresh from disk: a pathless RESCAN
// is delivered even through event filters. Queue overflow adds OVERFLOW.
// Recovering coverage also reports RESCAN, even when other roots are still
// incomplete. An unsuccessful timed retry is not another loss. Include
// MOVED_TO to catch editors that save by renaming a new file over the original.
// Win32 pairs adjacent rename halves within one native batch. Expect RESCAN
// for unmatched halves, unrepresentable UTF-16 names and directory arrivals
// that may have brought an entire populated subtree into coverage. Windows
// roots require FILE_LIST_DIRECTORY, file IDs and normalized handle names.

#import "Basic";

#scope_file

H :: #import "Hash_Table";

#scope_export

File_Change_Events :: enum_flags u32 {
    NONE       :: 0;
    ADDED      :: 1;
    MODIFIED   :: 2;
    REMOVED    :: 4;
    MOVED      :: 8;
    MOVED_FROM :: 16;
    MOVED_TO   :: 32;
    OVERFLOW   :: 64;
    RESCAN     :: 128;
    ALL_EVENTS :: ADDED | MODIFIED | REMOVED | MOVED | MOVED_FROM | MOVED_TO | OVERFLOW | RESCAN;
}

File_Change :: struct {
    full_path: string;
    events: File_Change_Events;
    time_of_last_change: Apollo_Time;
    // Shared by the MOVED_FROM and MOVED_TO halves of one rename; zero otherwise.
    move_cookie: u32;
}

File_Watcher :: struct (User_Data: Type = void) {
    // Keep the watcher address stable and its init allocator alive through
    // deinit and any enclosing process_changes call, even if a callback
    // deinitializes it. Value-shaped deinit borrows the owner. Serialize
    // operations on this watcher; a poll from its callback is a no-op.
    owner: *File_Watcher(User_Data);
    generation: u64;
    callback: (watcher: *File_Watcher(User_Data), change: *File_Change, user_data: *User_Data);
    user_data: *User_Data;
    state: Watch_State;
}

init :: (watcher: *File_Watcher($User_Data), callback: (watcher: *File_Watcher(User_Data), change: *File_Change, user_data: *User_Data), user_data: *User_Data = null, events_to_watch := File_Change_Events.ALL_EVENTS, merge_window_seconds: float64 = 0.1, watch_recursively := true) -> bool {
    if !watcher || watcher.owner || watcher.state.dispatching || !callback || merge_window_seconds < 0 || events_to_watch == .NONE return false;

    generation := watcher.generation + 1;
    watcher.* = .{};
    watcher.owner = watcher;
    watcher.generation = generation;
    watcher.callback = callback;
    watcher.user_data = user_data;
    watcher.state.allocator = context.allocator;
    watcher.state.events_to_watch = events_to_watch;
    watcher.state.merge_window_seconds = merge_window_seconds;
    watcher.state.watch_recursively = watch_recursively;
    // Win32 allocates subscriptions per registered root, not per instance.
    #if OS != .WINDOWS {
        if !start_watching(*watcher.state) {
            watcher.owner = null;
            return false;
        }
    }
    return true;
}

// Stops watching and drops all undelivered changes. A callback that calls
// deinit can still read its current change until it returns. A value-shaped
// call borrows the original owner's storage, which must still be live; a copy
// from an earlier initialization cannot stop a later one at that address.
deinit :: (watcher: File_Watcher($User_Data)) {
    if watcher.owner && watcher.owner.generation == watcher.generation deinit(watcher.owner);
}

deinit :: (watcher: *File_Watcher($User_Data)) {
    if !watcher || watcher.owner != watcher return;
    state := *watcher.state;
    push_allocator(state.allocator);
    stop_watching(state);
    for state.pending free(it.full_path);
    array_free(state.pending);
    active := state.dispatching;
    generation := watcher.generation;
    watcher.* = .{};
    watcher.generation = generation;
    state.dispatching = active;
}

// With watch_recursively, also watches descendants not reached via symlinks.
// False can leave partial coverage, including within a single subtree. Retry
// explicit registration after restoring access, and refresh state from disk
// if the caller needs to recover changes it could not observe.
add_directories :: (watcher: *File_Watcher($User_Data), directories: ..string) -> bool {
    state := *watcher.state;
    if watcher.owner != watcher return false;
    push_allocator(state.allocator);
    return register_directories(state, directories);
}

// Reads what happened since the last call and delivers every change whose merge
// window has passed. If `needs_wait`, call again after at most `wait_seconds`
// (zero if already due) for a pending merge or coverage retry. This is not a
// wait for new kernel events; keep polling to detect new changes.
process_changes :: (watcher: *File_Watcher($User_Data)) -> changed: bool, needs_wait: bool, wait_seconds: float64 {
    state := *watcher.state;
    if watcher.owner != watcher || state.dispatching return false, false, 0;
    state.dispatching = true;
    defer state.dispatching = false;
    push_allocator(state.allocator);

    now := current_time_monotonic();
    poll_directories(state, now);
    // The drain borrows pending paths and indices. Discard both before
    // compaction or dispatch can move rows or free their strings.
    state.pending_scans = 0;
    if state.pending_by_path.allocated H.deinit(*state.pending_by_path);
    if state.pending.count || retry_pending(state) now = current_time_monotonic();

    // Take the due changes out of the watcher before calling back, so a
    // callback may deinit it.
    due: [..] Pending_Change;
    needs_wait := false;
    wait_seconds: float64;
    waiting := 0;
    for state.pending {
        remaining := state.merge_window_seconds - to_float64_seconds(now - it.received_at);
        if remaining <= 0 {
            array_add(*due, it);
            continue;
        }
        if !needs_wait || remaining < wait_seconds wait_seconds = remaining;
        needs_wait = true;
        state.pending[waiting] = it;
        waiting += 1;
    }
    state.pending.count = waiting;

    allocator := state.allocator;
    changed := due.count > 0;
    for due {
        change := File_Change.{full_path = it.full_path, events = it.events, time_of_last_change = it.received_at, move_cookie = it.move_cookie};
        if watcher.owner watcher.callback(watcher, *change, watcher.user_data);
        free(it.full_path, allocator);
    }
    array_free(due);
    if !watcher.owner return changed, false, 0;
    if retry_pending(state) {
        remaining := to_float64_seconds(state.retry_at - now);
        if !needs_wait || remaining < wait_seconds wait_seconds = remaining;
        needs_wait = true;
    }
    if needs_wait {
        wait_seconds -= to_float64_seconds(current_time_monotonic() - now);
        if wait_seconds < 0 wait_seconds = 0;
    }
    return changed, needs_wait, wait_seconds;
}

#if OS == .WINDOWS && (CPU == .X64 || CPU == .ARM64) {
    #load "windows.jai";
} else #if OS == .MACOS && (CPU == .X64 || CPU == .ARM64) {
    #load "darwin.jai";
} else #if OS == .LINUX && (CPU == .X64 || CPU == .ARM64) {
    #load "linux.jai";
} else {
    #load "../POSIX/requires_native.jai";
}

#scope_module

FIRST_RETRY_MS :: 100;
MAX_RETRY_MS :: 1000;

Pending_Change :: struct {
    full_path: string;
    events: File_Change_Events;
    move_cookie: u32;
    received_at: Apollo_Time;
}

// Takes ownership of `path` when it returns true.
queue_change :: (state: *Watch_State, path: string, events: File_Change_Events, move_cookie: u32, now: Apollo_Time) -> bool {
    lost := events & (.OVERFLOW | .RESCAN);
    events = (events & state.events_to_watch) | lost;
    if !events return false;

    if !move_cookie {
        index: s64 = -1;
        // A single edit while a burst is waiting shouldn't reindex the burst.
        if state.pending.count < 256 || state.pending_scans < 16 {
            state.pending_scans += 1;
            for < state.pending if !it.move_cookie && it.full_path == path {
                index = it_index;
                break;
            }
        } else {
            // Only the latest occurrence can merge: another was appended
            // only after the previous window expired.
            if !state.pending_by_path.allocated {
                H.table_ensure_space(*state.pending_by_path, state.pending.count);
                for state.pending if !it.move_cookie H.table_set(*state.pending_by_path, it.full_path, it_index);
            }
            found, slot := H.table_find(*state.pending_by_path, path);
            if found index = slot;
        }
        if index >= 0 {
            previous := *state.pending[index];
            if to_float64_seconds(now - previous.received_at) <= state.merge_window_seconds {
                previous.events |= events;
                previous.received_at = now;
                free(path);
                return true;
            }
        }
        if state.pending_by_path.allocated H.table_set(*state.pending_by_path, path, state.pending.count);
    }
    array_add(*state.pending, .{path, events, move_cookie, now});
    return true;
}
