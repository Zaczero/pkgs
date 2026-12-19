// Run on a local NTFS volume, from a fresh working directory:
// jai run windows_events.jai
#import "Basic";
W :: #import "File_Watcher";
F :: #import "File";
Win :: #import "Windows";

kernel32 :: #system_library "kernel32";
GetCurrentProcess :: () -> Win.HANDLE #foreign kernel32;
GetProcessHandleCount :: (process: Win.HANDLE, count: *u32) -> Win.BOOL #foreign kernel32;

require :: (ok: bool, loc := #caller_location) {
    if !ok {
        print("File_Watcher check failed at % (Win32 %)\n", loc.line_number, Win.GetLastError());
        exit(1);
    }
}

watcher: W.File_Watcher;
Change :: struct { path: string; events: W.File_Change_Events; cookie: u32; }
changes: [..] Change;
stop: bool;

observe :: (w: *W.File_Watcher(void), change: *W.File_Change, user: *void) {
    array_add(*changes, .{copy_string(change.full_path), change.events, change.move_cookie});
    if stop && (change.events & .MOVED_FROM) {
        stop = false;
        changed, later, seconds := W.process_changes(w);
        require(!changed && !later && seconds == 0);
        W.deinit(w.*);
        require(change.full_path == changes[changes.count-1].path);
    }
}

clear :: () {
    for changes free(it.path);
    changes.count = 0;
}

observed :: (path: string, events: W.File_Change_Events) -> bool {
    for changes if it.path == path && (it.events & events) == events return true;
    return false;
}

await_change :: (path: string, events: W.File_Change_Events) {
    for 0..199 {
        W.process_changes(*watcher);
        if observed(path, events) return;
        sleep_milliseconds(10);
    }
    print("Missing % on %\n", events, path);
    require(false);
}

handles :: () -> u32 {
    count: u32;
    require(GetProcessHandleCount(GetCurrentProcess(), *count) != .FALSE);
    return count;
}

main :: () {
    root :: "watch 中";
    nested :: "watch 中/sub";
    a :: "watch 中/sub/a🙂.jai";
    b :: "watch 中/sub/é.jai";
    require(!F.file_exists(root));
    require(F.make_directory_if_it_does_not_exist(nested, recursive = true));
    require(W.init(*watcher, observe, merge_window_seconds = 0));
    require(!W.init(*watcher, observe));
    require(!W.add_directories(*watcher, "watch 中\0ignored"));
    require(Win.GetLastError() == Win.ERROR_INVALID_NAME);
    require(W.add_directories(*watcher, nested, root, root));
    require(F.write_entire_file(a, "hi"));
    await_change(a, .ADDED);
    clear();
    require(F.file_move(a, b));
    await_change(b, .MOVED_TO);
    from, to: u32;
    for changes {
        if it.path == a && (it.events & .MOVED_FROM) { require(!from); from = it.cookie; }
        if it.path == b && (it.events & .MOVED_TO) { require(!to); to = it.cookie; }
    }
    require(from && from == to);
    clear();

    // Both paths get fresh identities before the poll. The old subscription
    // must not deliver queued writes under the replacement's name.
    require(F.file_move(root, "old"));
    require(F.write_entire_file("old/sub/stale", "outside"));
    require(F.make_directory_if_it_does_not_exist(nested, recursive = true));
    await_change("", .RESCAN);
    require(!observed("watch 中/sub/stale", .ADDED));
    clear();
    require(F.write_entire_file(a, "replacement"));
    await_change(a, .ADDED);
    clear();
    stale := watcher;
    stop = true;
    require(F.file_move(a, b));
    await_change(a, .MOVED_FROM);
    require(!stop && !observed(b, .MOVED_TO));
    clear();

    require(W.init(*watcher, observe, events_to_watch = W.File_Change_Events.ADDED, merge_window_seconds = 0));
    W.deinit(stale);
    require(W.add_directories(*watcher, root));
    // Leave the first completion unread, then exceed the kernel queue with
    // distinct name records. Both loss flags must bypass the ADDED filter.
    for 0..1499 {
        require(F.file_move(b, a));
        require(F.file_move(a, b));
    }
    await_change("", .OVERFLOW | .RESCAN);
    clear();
    require(F.write_entire_file(a, "after overflow"));
    await_change(a, .ADDED);
    clear();
    W.deinit(*watcher);

    require(W.init(*watcher, observe, events_to_watch = W.File_Change_Events.MODIFIED, merge_window_seconds = 0));
    require(W.add_directories(*watcher, root));
    require(F.file_move(root, "away"));
    changed, later, seconds := W.process_changes(*watcher);
    require(changed && later && seconds >= 0);
    require(changes.count == 1 && observed("", .RESCAN));
    clear();
    sleep_milliseconds(120);
    W.process_changes(*watcher);
    require(!changes.count); // A failed retry isn't another loss.
    require(F.file_move("away", root));
    await_change("", .RESCAN);
    clear();
    require(F.write_entire_file(a, "observed after recovery"));
    await_change(a, .MODIFIED);
    clear();
    W.deinit(*watcher);

    before := handles();
    for 0..31 {
        require(W.init(*watcher, observe));
        require(W.add_directories(*watcher, root));
        W.deinit(*watcher); // Outstanding operation: cancel, join, close.
    }
    require(handles() == before);
    array_free(changes);
    print("Windows File_Watcher OK\n");
}
