#import "Thread";
P :: #import "POSIX";
recurse :: (n: int) {
    frame: [16384]u8 = ---;
    if n > 0 recurse(n - 1);
    P.write(1, frame.data, 0);
}
work :: (t: *Thread) -> s64 { recurse(100000); return 0; }
main :: () {
    // Exercise native signal delivery without enqueuing a host core dump.
    PR_SET_DUMPABLE :: 4;
    P.prctl(PR_SET_DUMPABLE, cast(u64) 0);
    t: Thread;
    if !thread_init(*t, work) return;
    if !thread_start(*t) return;
    thread_deinit(*t);
}
