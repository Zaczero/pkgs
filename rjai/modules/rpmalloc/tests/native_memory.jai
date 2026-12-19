// Run on a native target. Exit 0 requires real incremental commit, a guard
// boundary after resize and distinct caches for threads alive together.
#import "Basic";
F :: #import "Flat_Pool";
U :: #import "Unmapping_Allocator";
M :: #import "rpmalloc";
T :: #import "Thread";

worker :: (thread: *T.Thread) -> s64 {
    if !M.rpmalloc_thread_initialize() return 1;
    defer M.rpmalloc_thread_finalize();
    p := cast(*u8)M.rpmalloc_alloc(32);
    if !p return 2;
    p[31] = 81;
    M.rpmalloc_free(thread.data);
    thread.data = p;
    return 0;
}

main :: () -> s32 {
    pool: F.Flat_Pool;
    pool.memblock_size = 1;
    if !F.init(*pool, 131073) return 1;
    defer F.fini(*pool);
    page := pool.page_size;
    if page <= 0 || pool.committed != 0 return 2;
    start := cast(*u8)F.get(*pool, page, 1);
    if !start || pool.committed != page return 3;
    start[page-1] = 71;
    tail := cast(*u8)F.get(*pool, pool.bytes_left, 1);
    if tail != start+page || F.get(*pool, 1) return 4;
    tail[131072-page] = 93;
    if start[page-1] != 71 return 5;
    F.reset(*pool, true);
    if pool.memory_base[131072] != 0 return 6;

    a := U.get_unmapping_allocator();
    p := cast(*u8)alloc(17, a);
    if !p return 7;
    p[16] = 11;
    q := cast(*u8)realloc(p, page+1, 17, a);
    if !q || q[16] != 11 || cast(u64)(q+page+16) % cast(u64)page != 0 return 8;
    q[page] = 12;
    free(q, a);

    for 1..2 {
        if !M.rpmalloc_initialize() return 9;
        defer M.rpmalloc_finalize();
        thread: T.Thread;
        if !T.thread_init(*thread, worker) return 10;
        thread.data = M.rpmalloc_aligned_alloc(64, 131073);
        if !thread.data return 11;
        // A shared cache would hand this vacant slot to the worker.
        vacant := M.rpmalloc_alloc(32);
        if !vacant return 12;
        address := cast(u64)vacant;
        M.rpmalloc_free(vacant);
        if !T.thread_start(*thread) || !T.thread_is_done(*thread, -1) return 13;
        if thread.return_value != 0 || cast(u64)thread.data == address return 14;
        if (cast(*u8)thread.data)[31] != 81 return 15;
        M.rpmalloc_free(thread.data);
        T.thread_deinit(*thread);
    }
    return 0;
}
