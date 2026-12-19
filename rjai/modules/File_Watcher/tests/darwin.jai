// Run on macOS from an empty writable directory. Never assume a write has
// already reached the FSEvents daemon when process_changes first runs.
#import "Basic";
P :: #import "Darwin";
W :: #import "File_Watcher";

require :: (ok: bool, loc := #caller_location) {
    if !ok { print("check failed: %\n", loc.line_number); exit(1); }
}
watcher: W.File_Watcher;
rescans, calls: int;
retire: bool;
seen: W.File_Change_Events;
from_cookie, to_cookie: u32;

observe :: (w: *W.File_Watcher(void), change: *W.File_Change, user: *void) {
    calls += 1;
    if change.events & .RESCAN {
        require(!change.full_path && !change.move_cookie);
        rescans += 1;
        return;
    }
    if change.full_path == "trée/sub/a\\b" {
        seen |= change.events;
        if change.events & .MOVED_FROM from_cookie = change.move_cookie;
    }
    if change.full_path == "trée/sub/new" && (change.events & .MOVED_TO) to_cookie = change.move_cookie;
    if retire {
        require(change.events == .MODIFIED);
        changed, later, seconds := W.process_changes(w);
        require(!changed && !later && seconds == 0);
        W.deinit(w.*);
        require(change.full_path == "trée/sub/a\\b");
    }
}

write_file :: () {
    fd := P.open("trée/sub/a\\b", P.O_WRONLY | P.O_CREAT | P.O_TRUNC, cast(s32) 0o600);
    require(fd >= 0);
    data := "data";
    require(P.write(fd, data.data, 4) == 4);
    require(P.close(fd) == 0);
}

await_events :: (events: W.File_Change_Events) {
    deadline := current_time_monotonic() + milliseconds_to_apollo(5000);
    while current_time_monotonic() < deadline {
        W.process_changes(*watcher);
        if (seen & events) == events return;
        sleep_milliseconds(10);
    }
    require(false);
}

main :: () {
    // Exercise a precomposed root even when the working directory is ASCII.
    require(P.mkdir("trée", 0o700) == 0);
    require(P.mkdir("trée/sub", 0o700) == 0);
    require(W.init(*watcher, observe, merge_window_seconds = 0));
    require(!W.init(*watcher, observe));
    require(W.add_directories(*watcher, "trée", "trée/sub"));
    // Retiring another watcher must not invalidate either dictionary key
    // needed for subsequent path delivery and rename pairing.
    another: W.File_Watcher;
    require(W.init(*another, observe));
    W.deinit(*another);
    stale := watcher;
    write_file();
    await_events(.ADDED);
    seen = .NONE;
    write_file();
    await_events(.MODIFIED);
    require(P.rename("trée/sub/a\\b", "trée/sub/new") == 0);
    await_events(.MOVED_FROM);
    require(from_cookie && from_cookie == to_cookie);
    W.deinit(*watcher);

    require(W.init(*watcher, observe, events_to_watch = W.File_Change_Events.MODIFIED, merge_window_seconds = 0));
    W.deinit(stale);
    require(W.add_directories(*watcher, "trée"));
    require(P.rename("trée", "away") == 0);
    rescans = 0;
    changed, later, seconds := W.process_changes(*watcher);
    require(changed && later && rescans == 1);
    require(P.rename("away", "trée") == 0);
    sleep_milliseconds(cast(s64)(seconds * 1000) + 2);
    W.process_changes(*watcher);
    require(rescans == 2);
    calls = 0;
    seen = .NONE;
    retire = true;
    write_file();
    await_events(.MODIFIED);
    W.process_changes(*watcher);
    require(calls == 1);
    require(P.unlink("trée/sub/new") == 0);
    require(P.unlink("trée/sub/a\\b") == 0);
    require(P.rmdir("trée/sub") == 0);
    require(P.rmdir("trée") == 0);
}
