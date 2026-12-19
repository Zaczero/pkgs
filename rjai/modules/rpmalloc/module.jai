// A size-classed heap with private per-thread span caches. Small frees return
// slots to their owning cache (also when freed by another thread); large
// allocations release their mapping immediately. Call finalize after joining
// every allocating thread; it releases even outstanding blocks and all caches.
#scope_file;
Basic :: #import "Basic";
Backing :: #import "Default_Allocator";
NATIVE :: OS == .LINUX || OS == .MACOS || OS == .WINDOWS;
#if NATIVE {
    VM :: #import,file "../Flat_Pool/virtual_memory.jai";
    A :: #import "Atomics";
    // Publish the TLS index under registry_lock on first use. Zero can be a
    // valid index. The index is immutable until all callers have quiesced.
    key_ready: u32;
    #if OS == .WINDOWS {
        W :: #import "Windows";
        kernel32 :: #system_library "kernel32";
        Mutex :: struct { ptr: *void; } // SRWLOCK_INIT
        AcquireSRWLockExclusive :: (mutex: *Mutex) #foreign kernel32;
        ReleaseSRWLockExclusive :: (mutex: *Mutex) #foreign kernel32;
        TlsAlloc :: () -> u32 #foreign kernel32;
        TlsFree :: (index: u32) -> s32 #foreign kernel32;
        TlsGetValue :: (index: u32) -> *void #foreign kernel32;
        TlsSetValue :: (index: u32, value: *void) -> s32 #foreign kernel32;
        TLS_OUT_OF_INDEXES :: 0xffff_ffff;
        key: u32;
        create_key :: () -> bool { key = TlsAlloc(); return key != TLS_OUT_OF_INDEXES; }
        delete_key :: () -> bool { return TlsFree(key) != 0; }
        current_heap :: () -> *Heap {
            // A valid index always succeeds, but also clears last-error.
            saved := W.GetLastError();
            value := TlsGetValue(key);
            W.SetLastError(saved);
            return cast(*Heap)value;
        }
        set_heap :: (heap: *Heap) -> bool { return TlsSetValue(key, heap) != 0; }
    } else {
        P :: #import "POSIX";
        Mutex :: P.pthread_mutex_t;
        key: P.pthread_key_t;
        create_key :: () -> bool { return P.pthread_key_create(*key, null) == 0; }
        delete_key :: () -> bool { return P.pthread_key_delete(key) == 0; }
        current_heap :: () -> *Heap { return cast(*Heap)P.pthread_getspecific(key); }
        set_heap :: (heap: *Heap) -> bool { return P.pthread_setspecific(key, heap) == 0; }
    }
} else { Mutex :: u8; }

CLASSES :: 9; // 64 through 16384 byte slots (including prefix and alignment).
SPAN_BYTES :: 65536;
Header :: struct { span: *Span; size: int; }
Slot :: struct { next: *Slot; span: *Span; live: *void; }
Span :: struct {
    owner: *Heap;
    next, prev: *Span;
    bytes, stride, used: int;
    base: *u8;
    class: int;
}
Heap :: struct {
    mutex: Mutex;
    next: *Heap;
    spans: *Span;
    current: [CLASSES]*Span;
    vacant: [CLASSES]*Slot;
    idle: bool;
}
heaps: *Heap;
#if OS == .MACOS {
    registry_lock: Mutex = P.PTHREAD_MUTEX_INITIALIZER;
} else { registry_lock: Mutex; }
single: *Heap;

lock :: (m: *Mutex) {
    #if NATIVE { if !#compile_time {
        #if OS == .WINDOWS AcquireSRWLockExclusive(m);
        else P.pthread_mutex_lock(m);
    } }
}
unlock :: (m: *Mutex) {
    #if NATIVE { if !#compile_time {
        #if OS == .WINDOWS ReleaseSRWLockExclusive(m);
        else P.pthread_mutex_unlock(m);
    } }
}
acquire :: (bytes: int) -> *u8 {
    #if NATIVE {
        if !#compile_time return cast(*u8)VM.reserve(cast(u64)bytes, true);
    }
    return cast(*u8)Backing.allocator_proc(.ALLOCATE, bytes, 0, null, null);
}
release :: (p: *void, bytes: int) {
    #if NATIVE { if !#compile_time { VM.release(p, cast(u64)bytes); return; } }
    Backing.allocator_proc(.FREE, 0, bytes, p, null);
}
thread_heap :: () -> *Heap {
    #if NATIVE {
        if !#compile_time {
            if A.atomic_read(*key_ready) != 0 {
                cached := current_heap();
                if cached return cached;
            }
        } else if single return single;
    } else if single return single;
    lock(*registry_lock);
    defer unlock(*registry_lock);
    #if NATIVE { if !#compile_time && key_ready == 0 {
        if !create_key() return null;
        A.atomic_write(*key_ready, cast(u32)1);
    } }
    heap := heaps;
    while heap && !heap.idle heap = heap.next;
    if !heap {
        heap = cast(*Heap)acquire(size_of(Heap));
        if !heap return null;
        Basic.memset(heap, 0, size_of(Heap));
        #if OS == .MACOS { if !#compile_time {
            if P.pthread_mutex_init(*heap.mutex, null) != 0 {
                release(heap, size_of(Heap));
                return null;
            }
        } }
        heap.next = heaps;
        heaps = heap;
    }
    heap.idle = false;
    #if NATIVE {
        if !#compile_time {
            if !set_heap(heap) { heap.idle = true; return null; }
            return heap;
        }
    }
    single = heap;
    return heap;
}

new_span :: (heap: *Heap, bytes: int, stride: int, class: int) -> *Span {
    span := cast(*Span)acquire(bytes);
    if !span return null;
    span.* = .{owner=heap, next=heap.spans, bytes=bytes, stride=stride, class=class};
    span.base = cast(*u8)span + size_of(Span);
    if heap.spans heap.spans.prev = span;
    heap.spans = span;
    return span;
}
#scope_export;
rpmalloc_initialize :: () -> bool { return thread_heap() != null; }
rpmalloc_thread_initialize :: () -> bool { return thread_heap() != null; }
rpmalloc_thread_finalize :: () {
    lock(*registry_lock);
    defer unlock(*registry_lock);
    heap := single;
    #if NATIVE { if !#compile_time {
        if !key_ready return;
        heap = current_heap();
        if !heap || !set_heap(null) return;
    } }
    if !heap return;
    heap.idle = true;
    if single == heap single = null;
}

rpmalloc_finalize :: () {
    // No concurrent calls or live consumers beyond this point.
    #if NATIVE { if !#compile_time && key_ready {
        // Never unmap heaps still reachable through an installed TLS key.
        if !delete_key() return;
        key_ready = 0;
    } }
    single = null;
    while heaps {
        heap := heaps;
        heaps = heap.next;
        while heap.spans {
            span := heap.spans;
            heap.spans = span.next;
            release(span, span.bytes);
        }
        #if OS == .MACOS { if !#compile_time P.pthread_mutex_destroy(*heap.mutex); }
        release(heap, size_of(Heap));
    }
}

rpmalloc_aligned_alloc :: (alignment: int, size: int) -> *void {
    if size <= 0 || alignment <= 0 || (alignment & (alignment-1)) != 0 return null;
    if alignment < 16 alignment = 16;
    if size > 0x7fff_ffff_ffff_ffff - alignment - size_of(Header) - size_of(Slot) - size_of(Span) return null;
    need := size + size_of(Header) + size_of(Slot) + alignment-1;
    heap := thread_heap();
    if !heap return null;
    lock(*heap.mutex);
    defer unlock(*heap.mutex);
    class := 0; stride := 64;
    while stride < need && class < CLASSES { stride *= 2; class += 1; }
    slot: *u8;
    span: *Span;
    if class == CLASSES {
        span = new_span(heap, need + size_of(Span), need, class);
        if !span return null;
        slot = span.base;
        span.used = need;
    } else {
        vacant := heap.vacant[class];
        if vacant {
            span = vacant.span;
            heap.vacant[class] = vacant.next;
            slot = cast(*u8)vacant;
        } else {
            span = heap.current[class];
            if !span || span.used + stride > SPAN_BYTES-size_of(Span) {
                span = new_span(heap, SPAN_BYTES, stride, class);
                if !span return null;
                heap.current[class] = span;
            }
            slot = span.base + span.used;
            span.used += stride;
        }
    }
    addr := (cast(u64)slot + size_of(Slot) + size_of(Header) + cast(u64)(alignment-1)) & ~cast(u64)(alignment-1);
    header := cast(*Header)(addr-size_of(Header));
    header.* = .{span, size};
    record := cast(*Slot)slot;
    record.span = span;
    record.live = cast(*void)addr;
    return cast(*void)addr;
}
rpmalloc_alloc :: (size: int) -> *void { return rpmalloc_aligned_alloc(16, size); }
rpmalloc_free :: (memory: *void) {
    if !memory return;
    h := cast(*Header)(cast(*u8)memory-size_of(Header));
    span := h.span;
    heap := span.owner;
    lock(*heap.mutex);
    defer unlock(*heap.mutex);
    if span.class == CLASSES {
        if span.prev span.prev.next = span.next; else heap.spans = span.next;
        if span.next span.next.prev = span.prev;
        release(span, span.bytes);
    } else {
        index := (cast(*u8)memory-1-span.base)/span.stride;
        slot := cast(*Slot)(span.base + index*span.stride);
        slot.live = null;
        slot.next = heap.vacant[span.class];
        heap.vacant[span.class] = slot;
    }
}
rpmalloc_realloc :: (old: *void, size: int) -> *void {
    if !old return rpmalloc_alloc(size);
    if size == 0 { rpmalloc_free(old); return null; }
    if size < 0 return null;
    h := cast(*Header)(cast(*u8)old-size_of(Header));
    if size <= h.size { h.size = size; return old; }
    fresh := rpmalloc_alloc(size);
    if fresh { Basic.memcpy(fresh, old, h.size); rpmalloc_free(old); }
    return fresh;
}

rpmalloc_allocator :: Allocator.{proc = rpmalloc_allocator_proc};
rpmalloc_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    if mode == .ALLOCATE return rpmalloc_alloc(size);
    if mode == .RESIZE return rpmalloc_realloc(old, size);
    if mode == .FREE rpmalloc_free(old);
    if mode == .STARTUP || mode == .THREAD_START rpmalloc_thread_initialize();
    if mode == .THREAD_STOP rpmalloc_thread_finalize();
    if mode == .SHUTDOWN rpmalloc_finalize();
    if mode == .CAPS {
        if old { name := cast(*string)old; name.* = "rpmalloc"; }
        return cast(*void)(Allocator_Caps.FREE | .MULTIPLE_THREADS | .IS_THIS_YOURS | .HINT_I_AM_A_GENERAL_HEAP_ALLOCATOR);
    }
    if mode == .IS_THIS_YOURS && old {
        // Test a mapping before touching it: queries may name unrelated memory.
        lock(*registry_lock);
        defer unlock(*registry_lock);
        heap := heaps;
        while heap {
            lock(*heap.mutex);
            span := heap.spans;
            while span {
                addr := cast(u64)old;
                if addr >= cast(u64)span.base && addr-cast(u64)span.base < cast(u64)span.used {
                    index := (addr-cast(u64)span.base)/cast(u64)span.stride;
                    slot := cast(*Slot)(span.base + cast(int)index*span.stride);
                    owned := slot.live == old;
                    unlock(*heap.mutex);
                    if owned return cast(*void)1;
                    return null;
                }
                span = span.next;
            }
            unlock(*heap.mutex);
            heap = heap.next;
        }
    }
    return null;
}
