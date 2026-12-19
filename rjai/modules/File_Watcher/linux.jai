// Linux inotify: maintain the descriptor graph for all registered trees.
#scope_file
#import "Basic";
Basic :: #import "Basic";
H :: #import "Hash_Table";
#import "POSIX";
#import "String";

#scope_module

start_watching :: (state: *Watch_State) -> bool {
    inotify := inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
    if inotify < 0 {
        log_system_error("cannot create an inotify instance");
        return false;
    }
    state.inotify = inotify;
    return true;
}

stop_watching :: (state: *Watch_State) {
    close(state.inotify);
    for *state.directories free(it.name);
    for state.roots free(it.path);
    array_free(state.moves);
    array_free(state.retry_roots);
    H.deinit(*state.directories);
    array_free(state.roots);
}

register_directories :: (state: *Watch_State, directories: [] string) -> bool {
    if state.coverage == .INVALID return false;
    all_added := true;
    for directories {
        if contains(it, cast(u8) 0) || !is_directory(it, follow_link = true) {
            log_error("File_Watcher: \"%\" is not a directory.", it);
            all_added = false;
            continue;
        }
        registered := false;
        for root: state.roots if root.path == it { registered = true; break; }
        if !registered array_add(*state.roots, .{path = to_string(to_c_string(it), it.count)});
        if !add_tree(state, it) all_added = false;
    }
    return all_added;
}

poll_directories :: (state: *Watch_State, now: Apollo_Time) {
    if state.coverage != .INVALID {
        check_roots(state);
        read_events(state, now);
    }
    if state.rescan_needed {
        state.rescan_needed = false;
        rebuild(state, now);
        queue_change(state, "", .RESCAN, 0, now);
    } else if retry_pending(state) && now >= state.retry_at {
        if retry_coverage(state, now) queue_change(state, "", .RESCAN, 0, now);
        if state.coverage != .ACTIVE {
            // A denied child can require another walk of its supplied root.
            state.retry_delay_ms = min(state.retry_delay_ms * 2, MAX_RETRY_MS);
        }
    }
    if state.coverage == .ACTIVE state.retry_delay_ms = FIRST_RETRY_MS;
    if !retry_pending(state) state.retry_at = .{};
    else if state.retry_at <= now {
        state.retry_at = current_time_monotonic() + milliseconds_to_apollo(state.retry_delay_ms);
    }
}

Watch_State :: struct {
    inotify: s32 = -1;
    allocator: Allocator;
    events_to_watch: File_Change_Events;
    merge_window_seconds: float64;
    watch_recursively: bool;

    roots: [..] Registered_Root;
    directories: H.Table(s32, Watched_Directory); // Keyed by wd in the current inotify instance.
    pending: [..] Pending_Change;
    pending_scans: int;
    pending_by_path: H.Table(string, s64);
    rescan_needed: bool;
    coverage: Coverage;
    retry_roots: [..] string; // Borrowed from roots until covered again.
    retry_at: Apollo_Time;
    retry_delay_ms: s64 = FIRST_RETRY_MS;
    dispatching: bool;
    moves: [..] Pending_Move;
}

// A failed retry is not another loss. Signal recovery only when coverage
// returns. While a root is absent, check only that path, not the whole tree.
retry_pending :: (state: *Watch_State) -> bool {
    return state.coverage != .ACTIVE || state.retry_roots.count != 0;
}

#scope_file

// A partial walk can still deliver events for covered directories. A
// failed instance replacement leaves the old queue unusable until retry.
Coverage :: enum { ACTIVE; PARTIAL; INVALID; }

Registered_Root :: struct {
    path: string; // Owned, NUL-terminated for allocation-free polling.
    descriptor: s32 = -1; // Set for every covered root, including nested roots.
}

Pending_Move :: struct { cookie: u32; descriptor: s32; }

// Retain the descriptor until MOVED_TO, IN_IGNORED or rebuild, but don't
// resolve it or any descendant through a name it no longer owns.
DETACHED :: -2;
DISPLACED :: -3; // Former root: only its own move or deletion remains meaningful.

Watched_Directory :: struct {
    parent: s32; // -1 for a root. Child paths follow the parent's wd across renames.
    name: string; // A single component, or the supplied path for a root.
}

WATCH_MASK :: IN_CREATE | IN_MODIFY | IN_ATTRIB | IN_CLOSE_WRITE | IN_DELETE | IN_DELETE_SELF | IN_MOVED_FROM | IN_MOVED_TO | IN_MOVE_SELF | IN_ONLYDIR;

log_system_error :: (what: string) {
    log_error("File_Watcher: %: %", what, to_string(strerror(errno())));
}

is_directory :: (path: string, follow_link: bool) -> bool {
    c_path := to_c_string(path);
    defer Basic.free(c_path);
    info: stat_t;
    result := ifx follow_link then stat(c_path, *info) else lstat(c_path, *info);
    return result == 0 && S_ISDIR(info.st_mode);
}

join_path :: (directory: string, name: string) -> string {
    if directory && directory[directory.count - 1] == #char "/" return sprint("%1%2", directory, name);
    return sprint("%1/%2", directory, name);
}

// Watches `root` and, when recursive, every directory below it that is not
// reached through a symbolic link.
add_tree :: (state: *Watch_State, root: string, parent: s32 = -1, populated: *bool = null) -> bool {
    all_added := true;
    Candidate :: struct { path: string; parent: s32; }
    queue: [..] Candidate;
    array_add(*queue, .{copy_string(root), parent});
    // Directories found below one are appended while the queue is walked.
    next := 0;
    while next < queue.count {
        candidate := queue[next];
        path := candidate.path;
        next += 1;
        defer free(path);
        wd, walk, vanished := watch_directory(state, path, candidate.parent, populated != null);
        // A generated directory can already be gone by the time we poll.
        if vanished continue;
        if wd < 0 {
            all_added = false;
            continue;
        }
        if !walk || !state.watch_recursively continue;

        c_path := to_c_string(path);
        directory := opendir(c_path);
        Basic.free(c_path);
        if !directory {
            log_system_error(tprint("cannot list \"%\"", path));
            all_added = false;
            continue;
        }
        while true {
            __errno_location().* = 0;
            entry := readdir(directory);
            if !entry { if errno() != 0 all_added = false; break; }
            name := to_string(entry.d_name.data);
            if name == "." || name == ".." continue;
            if populated populated.* = true;
            if entry.d_type == DT_DIR {
                array_add(*queue, .{join_path(path, name), wd});
            } else if entry.d_type == DT_UNKNOWN {
                child := join_path(path, name);
                if is_directory(child, follow_link = false) array_add(*queue, .{child, wd});
                else free(child);
            }
        }
        closedir(directory);
    }
    array_free(queue);
    return all_added;
}

// Pointers into the table are used only until its next insertion or rebuild.
find_directory :: (state: *Watch_State, descriptor: s32) -> *Watched_Directory {
    return H.table_find_pointer(*state.directories, descriptor);
}

find_child :: (state: *Watch_State, parent: s32, name: string) -> (*Watched_Directory, s32) {
    for * *state.directories if it.parent == parent && it.name == name return it, it_index;
    return null, -1;
}

// When an existing root is discovered under another root, its children
// should follow the new parent. A bind mount can alias an ancestor instead.
can_attach :: (state: *Watch_State, descriptor: s32, parent: s32) -> bool {
    current := parent;
    while current >= 0 {
        if current == descriptor return false;
        node := find_directory(state, current);
        if !node return false;
        current = node.parent;
    }
    return current == -1;
}

watch_directory :: (state: *Watch_State, path: string, parent: s32, arriving: bool) -> wd: s32, walk: bool, vanished: bool {
    c_path := to_c_string(path);
    mask: u32 = WATCH_MASK;
    if parent >= 0 mask |= IN_DONT_FOLLOW;
    descriptor := inotify_add_watch(state.inotify, c_path, mask);
    defer Basic.free(c_path);
    if descriptor < 0 {
        error := errno();
        if parent >= 0 && (error == ENOENT || error == ENOTDIR || error == ELOOP) return -1, false, true;
        log_error("File_Watcher: cannot watch \"%\": %", path, to_string(strerror(error)));
        return -1, false, false;
    }
    // Only '/' separates Linux components. A backslash is part of the name.
    component := path;
    if parent >= 0 for < path if it == #char "/" {
        component = slice(path, it_index + 1, path.count - it_index - 1);
        break;
    }
    existing, added := H.find_or_add(*state.directories, descriptor);
    if parent < 0 for *root: state.roots if root.path == path {
        // The caller can re-register a replaced root before polling.
        if root.descriptor >= 0 && root.descriptor != descriptor invalidate_root(state, root, true);
        root.descriptor = descriptor;
        break;
    }
    if !added {
        attach := existing.parent == -1 && parent >= 0 && can_attach(state, descriptor, parent);
        if attach {
            free(existing.name);
            existing.name = copy_string(component);
            existing.parent = parent;
        } else if arriving && (existing.parent != parent || existing.name != component) {
            // We may have scanned the replacement while handling an earlier
            // CREATE. Don't trust a conflicting edge from that scan.
            if existing.parent != DISPLACED existing.parent = DETACHED;
            state.rescan_needed = true;
        }
        // An existing watch doesn't imply the prior walk succeeded. On
        // explicit registration revisit the tree, not aliases or cycles.
        same_edge := existing.parent == parent && existing.name == component;
        return descriptor, !arriving && (parent < 0 || same_edge), false;
    }
    existing.* = .{parent, copy_string(component)};
    return descriptor, true, false;
}

// Removing an open directory can delay DELETE_SELF until its last fd closes,
// with no event at all when its name is reused. Re-adding an existing watch
// returns its wd; check only supplied roots, never their recursive contents.
check_roots :: (state: *Watch_State) {
    for state.roots {
        if it.descriptor < 0 continue;
        current := inotify_add_watch(state.inotify, it.path.data, WATCH_MASK);
        if current == it.descriptor continue;
        // Renaming an ancestor need not generate MOVE_SELF. Quarantine
        // this root before interpreting queued names from its former tree.
        removed := current >= 0 || errno() == ENOENT || errno() == ENOTDIR;
        invalidate_root(state, *it, removed);
    }
}

invalidate_root :: (state: *Watch_State, root: *Registered_Root, removed: bool) {
    old := find_directory(state, root.descriptor);
    if old && old.parent == -1 && old.name == root.path old.parent = ifx removed then DISPLACED else DETACHED;
    state.rescan_needed = true;
}

read_events :: (state: *Watch_State, now: Apollo_Time) {
    // Word-sized elements keep every record aligned for inotify_event.
    buffer: [2048] u64;
    bytes := cast(*u8) buffer.data;
    while true {
        count := read(state.inotify, bytes, size_of(type_of(buffer)));
        if count < 0 && errno() == EINTR continue;
        if count <= 0 {
            if count < 0 && errno() != EAGAIN {
                log_system_error("cannot read inotify events");
                state.rescan_needed = true;
            }
            // Reconcile unmatched moves against the tree, not an arbitrary
            // kernel read boundary. Clear them only after rebuilding coverage.
            if state.moves.count state.rescan_needed = true;
            return;
        }
        offset := 0;
        while offset < count {
            event := cast(*inotify_event) (bytes + offset);
            if event.mask & IN_Q_OVERFLOW {
                // Lost records may have changed any wd-to-path mapping.
                state.rescan_needed = true;
                queue_change(state, "", .OVERFLOW | .RESCAN, 0, now);
                return;
            }
            name := ifx event.len then to_string(cast(*u8) (event + 1)) else "";
            handle_event(state, event, name, now);
            offset += size_of(inotify_event) + event.len;
        }
    }
}

handle_event :: (state: *Watch_State, event: *inotify_event, name: string, now: Apollo_Time) {
    // The kernel dropped this watch: the directory was deleted or unmounted.
    if event.mask & IN_IGNORED {
        found, removed := H.table_remove(*state.directories, event.wd);
        if found free(removed.name);
        return;
    }

    directory := find_directory(state, event.wd);
    // An event already queued when its watch was removed.
    if !directory return;
    if directory.parent == DETACHED return;
    if directory.parent == DISPLACED && !(event.mask & (IN_MOVE_SELF | IN_DELETE_SELF)) return;
    path := event_path(state, directory, name);
    if !path { state.rescan_needed = true; return; }
    is_root := directory.parent < 0;
    if is_root && event.mask & (IN_MOVE_SELF | IN_DELETE_SELF | IN_UNMOUNT) {
        directory.parent = DETACHED;
        state.rescan_needed = true;
    }
    if state.watch_recursively && event.mask & IN_ISDIR {
        if event.mask & (IN_MOVED_FROM | IN_DELETE) {
            // An open directory fd can delay IN_IGNORED past name reuse.
            child, wd := find_child(state, event.wd, name);
            if child {
                child.parent = DETACHED;
                if event.mask & IN_MOVED_FROM array_add(*state.moves, .{event.cookie, wd});
            }
        } else if event.mask & (IN_MOVED_TO | IN_CREATE) {
            arrived(state, event, name, path, now);
        }
    }

    // A directory's own deletion or move is reported by its parent, unless
    // the directory is a root.
    events: File_Change_Events;
    if event.mask & IN_CREATE                                 events |= .ADDED;
    if event.mask & (IN_MODIFY | IN_ATTRIB | IN_CLOSE_WRITE)  events |= .MODIFIED;
    if event.mask & IN_DELETE || (is_root && event.mask & IN_DELETE_SELF)  events |= .REMOVED;
    if event.mask & IN_MOVED_FROM                             events |= .MOVED | .MOVED_FROM;
    if event.mask & IN_MOVED_TO                               events |= .MOVED | .MOVED_TO;
    if is_root && event.mask & IN_MOVE_SELF                   events |= .MOVED;
    if !queue_change(state, path, events, event.cookie, now) free(path);
}

arrived :: (state: *Watch_State, event: *inotify_event, name: string, path: string, now: Apollo_Time) {
    // An occupied destination might be an overwrite or one half of an
    // exchange. Don't guess which inode owns subsequent descendant events.
    occupant := find_child(state, event.wd, name);
    if occupant {
        occupant.parent = DETACHED;
        state.rescan_needed = true;
        return;
    }
    if event.mask & IN_MOVED_TO for state.moves {
        if it.cookie != event.cookie continue;
        child := find_directory(state, it.descriptor);
        if child {
            if !can_attach(state, it.descriptor, event.wd) {
                state.rescan_needed = true;
                return;
            }
            free(child.name);
            child.name = copy_string(name);
            child.parent = event.wd;
            remove it;
            return;
        }
        break;
    }
    populated := false;
    if !add_tree(state, path, event.wd, *populated) state.rescan_needed = true;
    if populated queue_change(state, "", .RESCAN, 0, now);
}

// Materialize one event path from the wd-parent chain. A rename changes only
// the moved node; all descendants automatically follow without prefix edits.
event_path :: (state: *Watch_State, directory: *Watched_Directory, leaf: string) -> string {
    parts: [..] string;
    defer array_free(parts);
    if leaf array_add(*parts, leaf);
    node := directory;
    size := leaf.count;
    while true {
        array_add(*parts, node.name);
        size += node.name.count + 1;
        if node.parent == DETACHED || (node.parent == DISPLACED && node != directory) return "";
        if node.parent < 0 break;
        node = find_directory(state, node.parent);
        if !node || parts.count > state.directories.count + 1 return "";
    }
    result: string;
    result.data = alloc(size);
    if !result.data return "";
    for < parts {
        if result.count && result.data[result.count-1] != #char "/" {
            result.data[result.count] = #char "/";
            result.count += 1;
        }
        memcpy(result.data + result.count, it.data, it.count);
        result.count += it.count;
    }
    return result;
}

retry_coverage :: (state: *Watch_State, now: Apollo_Time) -> bool {
    if state.coverage == .INVALID {
        rebuild(state, now);
        return state.coverage != .INVALID;
    }
    // Extend live coverage without dropping queued events on healthy paths.
    // A recovering root must notify even when another walk is still failing.
    before := state.directories.count;
    state.coverage = .ACTIVE;
    recovered := false;
    for state.retry_roots {
        if !is_directory(it, follow_link = true) continue;
        if !add_tree(state, it) {
            state.coverage = .PARTIAL;
            continue;
        }
        recovered = true;
        remove it;
    }
    return recovered || state.directories.count > before;
}

// A fresh inotify instance gives the rebuilt graph its own event namespace:
// stale/ignored records from removed watches cannot identify new directories.
rebuild :: (state: *Watch_State, now: Apollo_Time) {
    for *state.directories {
        // If neither MOVE_SELF nor DELETE_SELF identified the displacement,
        // the name vanished silently. Transfer it to the removal notification.
        if it.parent == DISPLACED && queue_change(state, it.name, .REMOVED, 0, now) continue;
        free(it.name);
    }
    H.table_reset_keeping_memory(*state.directories);
    state.moves.count = 0;
    state.retry_roots.count = 0;
    for *state.roots it.descriptor = -1;

    fresh := inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
    if fresh < 0 {
        state.coverage = .INVALID;
        return;
    }
    close(state.inotify);
    state.inotify = fresh;
    state.coverage = .ACTIVE;
    for state.roots {
        if is_directory(it.path, follow_link = true) {
            if add_tree(state, it.path) continue;
            state.coverage = .PARTIAL;
        }
        array_add(*state.retry_roots, it.path);
    }
}
