// Run in a private empty directory. Drive the real bound on the same serial
// queue as FSEvents rather than depending on a machine-specific flood rate.
#load "../module.jai";

inject :: (batch: *Drain) #c_call {
    // Over-capacity admission must not read the untrusted payload.
    receive(null, batch.inbox, MAX_BUFFERED_EVENTS + 1, null, null, null);
}

received: int;
observe :: (watcher: *File_Watcher(void), change: *File_Change, user: *void) {
    if change.events != (.OVERFLOW | .RESCAN) || change.full_path || change.move_cookie exit(1);
    received += 1;
}

main :: () {
    watcher: File_Watcher;
    if !init(*watcher, observe, events_to_watch = File_Change_Events.MODIFIED, merge_window_seconds = 0) exit(2);
    defer deinit(*watcher);
    if !add_directories(*watcher, ".") exit(3);
    batch := Drain.{inbox = watcher.state.roots[0].inbox};
    for i: 1..2 {
        dispatch_sync_f(watcher.state.queue, *batch, inject);
        changed, later, seconds := process_changes(*watcher);
        if !changed || later || seconds != 0 || received != i exit(4);
        process_changes(*watcher);
        if received != i exit(5);
    }
}
