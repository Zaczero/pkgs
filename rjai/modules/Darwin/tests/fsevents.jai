// Run on macOS in a fresh writable local directory. No AppKit or GUI session.
#import "Basic";
M :: #import "macos";
P :: #import "POSIX";
Platform :: #import "Platform";

#assert size_of(M.FSEventStreamContext) == 40;
#assert size_of(M.CFArrayCallBacks) == 40;
#assert size_of(M.FSEventStreamEventFlags) == 4;
#assert size_of(M.FSEventStreamEventId) == 8;
#assert M.kFSEventStreamEventFlagChangeOwner == M.kFSEventStreamEventFlagItemChangeOwner;

// Exercise both kinds of borrowed framework data without starting a stream.
#if Platform.HOST_OS == .MACOS {
    check_cf_data :: () -> bool {
        mode := M.kCFRunLoopDefaultMode;
        callbacks := *M.kCFTypeArrayCallBacks;
        if !mode || !callbacks || !callbacks.retain || !callbacks.release return false;
        modes := M.CFArrayCreate(null, cast(**void) *mode, 1, callbacks);
        if !modes return false;
        M.CFRelease(modes);
        return true;
    }
    #assert #run check_cf_data();
}

Observation :: struct {
    expected: *u8;
    stream: M.FSEventStreamRef;
    calls: int;
    found: bool;
}

observe :: (stream: M.FSEventStreamRef, info: *void, count: u64, paths: *void, flags: *M.FSEventStreamEventFlags, ids: *M.FSEventStreamEventId) #c_call {
    state := cast(*Observation) info;
    state.calls += 1;
    if stream != state.stream || !count return;
    names := cast(**u8) paths;
    for i: 0..count-1 {
        if !ids[i] || !(flags[i] & M.kFSEventStreamEventFlagItemCreated) continue;
        name := names[i];
        n := 0;
        while name[n] && name[n] == state.expected[n] n += 1;
        if !name[n] && !state.expected[n] state.found = true;
    }
}

watch :: (state: *Observation) -> s32 {
    root := P.realpath(".", null);
    if !root return 1;
    defer P.free(root);
    bytes := to_string(root);
    path: M.CFStringRef = M.CFStringCreateWithBytes(null, bytes.data, bytes.count, .UTF8, false);
    if !path return 2;
    paths: M.CFArrayRef = M.CFArrayCreate(null, cast(**void) *path, 1, *M.kCFTypeArrayCallBacks);
    M.CFRelease(path);
    if !paths return 3;
    defer M.CFRelease(paths);

    config := M.FSEventStreamContext.{info = state};
    stream := M.FSEventStreamCreate(null, observe, *config, paths, M.kFSEventStreamEventIdSinceNow, 0.01, M.kFSEventStreamCreateFlagFileEvents);
    if !stream return 4;
    state.stream = stream;
    defer M.FSEventStreamRelease(stream);
    M.FSEventStreamScheduleWithRunLoop(stream, M.CFRunLoopGetCurrent(), M.kCFRunLoopDefaultMode);
    defer M.FSEventStreamInvalidate(stream);
    if !M.FSEventStreamStart(stream) return 5;
    defer M.FSEventStreamStop(stream);

    fd := P.open("change.txt", P.O_WRONLY | P.O_CREAT | P.O_EXCL, cast(s32) 0o600);
    if fd < 0 return 6;
    defer P.unlink("change.txt");
    content := "watch";
    wrote := P.write(fd, content.data, 5);
    if P.close(fd) != 0 || wrote != 5 return 7;
    state.expected = P.realpath("change.txt", null);
    if !state.expected return 8;
    deadline := current_time_monotonic() + milliseconds_to_apollo(5000);
    while current_time_monotonic() < deadline {
        M.CFRunLoopRunInMode(M.kCFRunLoopDefaultMode, 0.05, true);
        if state.found return 0;
    }
    return 9;
}

main :: () -> s32 {
    state: Observation;
    defer if state.expected P.free(state.expected);
    result := watch(*state);
    if result != 0 return result;
    before := state.calls;
    // The unlink and teardown have run. Service any remaining run-loop work.
    M.CFRunLoopRunInMode(M.kCFRunLoopDefaultMode, 0.2, false);
    if state.calls != before return 10;
    return 0;
}
