#import "Basic";
P :: #import "POSIX";

// Keep the frame live across recursion even under optimization.
recurse :: (n: int) {
    frame: [2048]u8 = ---;
    if n > 0 recurse(n - 1);
    P.write(1, frame.data, 0);
}

main :: () -> s32 {
    // Exercise native signal delivery without enqueuing a host core dump.
    PR_SET_DUMPABLE :: 4;
    P.prctl(PR_SET_DUMPABLE, cast(u64) 0);
    args := get_command_line_arguments();
    mode := args[1];
    // Take the offset at runtime so the optimizer can't remove null accesses.
    offset := args[2].count;
    p := cast(*u8) (offset * 65536);
    if mode == "read" return p.*;
    if mode == "write" { p.* = 1; return 0; }
    if mode == "call" { f := cast(#type () #c_call) cast(*void) p; f(); return 0; }
    if mode == "stack" { recurse(1000000); return 0; }
    if mode == "free" {
        local: int;
        free(*local);
        return 0;
    }
    if mode == "double" || mode == "freed" {
        size := ifx mode == "freed" then 16*1024*1024 else 32;
        p = cast(*u8) alloc(size);
        if !p return 10;
        free(p);
        if mode == "double" { free(p); return 0; }
        return p.*;
    }
    page := cast(u64) P.getpagesize();
    raw := P.mmap(null, 2*page, P.PROT_READ | P.PROT_WRITE, P.MAP_PRIVATE | P.MAP_ANONYMOUS, -1, 0);
    if raw == P.MAP_FAILED return 11;
    p = cast(*u8) raw;
    if mode == "dangling-read" || mode == "dangling-write" {
        if P.munmap(raw, 2*page) != 0 return 12;
        if mode == "dangling-read" return p.*;
    } else if mode == "readonly" {
        if P.mprotect(raw, page, P.PROT_READ) != 0 return 13;
    } else {
        if P.mprotect(p + page, page, P.PROT_NONE) != 0 return 14;
        p[page] = 1;
        return 0;
    }
    p.* = 1;
    return 0;
}
