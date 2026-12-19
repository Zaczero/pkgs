// Contiguous image builder. A successful get never moves earlier bytes.
// init selects a hard byte limit; native targets commit pages on demand, while the
// portable provider allocates the extent once. Rewind current_point within
// the used prefix to discard later allocations. reset rewinds and invalidates
// allocations without releasing storage; fini releases it.
#scope_file;
Basic :: #import "Basic";
NATIVE_VM :: OS == .LINUX || OS == .MACOS || OS == .WINDOWS;
#if NATIVE_VM { VM :: #import,file "virtual_memory.jai"; }
// A single arbitrary-sized allocation costs two words. Coalesce contiguous
// equal-sized allocations when both stride and count fit the packed form.
// A positive s64 size leaves the top bit available to distinguish a run.
Allocation_Run :: struct { start: *u8; shape: u64; }
RUN_FLAG :: cast(u64)1 << 63;
RUN_STRIDE_BITS :: 32;
RUN_STRIDE_MASK :: (cast(u64)1 << RUN_STRIDE_BITS) - 1;
MAX_RUN_COUNT :: cast(int)((RUN_FLAG - 1) >> RUN_STRIDE_BITS);
DEFAULT_RESERVE_BYTES :: 1024*1024;
run_extent :: (run: Allocation_Run) -> stride: int, count: int {
    if !(run.shape & RUN_FLAG) return cast(int)run.shape, 1;
    return cast(int)(run.shape & RUN_STRIDE_MASK), cast(int)((run.shape & ~RUN_FLAG) >> RUN_STRIDE_BITS);
}
run_shape :: (stride: int, count: int) -> u64 {
    if count == 1 return cast(u64)stride;
    return RUN_FLAG | (cast(u64)count << RUN_STRIDE_BITS) | cast(u64)stride;
}
#scope_export;
FLAT_POOL_DEFAULT_BLOCK_SIZE :: 65536;
FLAT_POOL_DEFAULT_ALIGNMENT :: 8;
FLAT_POOL_ALLOCATOR_NAME :: "Flat_Pool";
Flat_Pool :: struct {
    memory_base: *u8;
    #overlay(memory_base) first_block: *void;
    #overlay(memory_base) current_block: *u8;
    current_point: *u8;
    reserve_size: int = DEFAULT_RESERVE_BYTES;
    memblock_size: int = FLAT_POOL_DEFAULT_BLOCK_SIZE;
    alignment: int = FLAT_POOL_DEFAULT_ALIGNMENT;
    current_pos, bytes_left, committed, page_size: int;
    allocations: [..]Allocation_Run;
    backing: Allocator;
}

init :: (pool: *Flat_Pool, reserve := DEFAULT_RESERVE_BYTES, backing: Allocator = .{}) -> bool {
    if !pool || reserve <= 0 return false;
    fini(pool);
    pool.reserve_size = reserve;
    pool.backing = backing;
    return open_region(pool);
}

get :: (pool: *Flat_Pool, size: int, alignment: int = 0) -> *void {
    if !pool || size <= 0 || size > pool.reserve_size return null;
    if alignment == 0 alignment = pool.alignment;
    if alignment <= 0 || (alignment & (alignment-1)) != 0 return null;
    if !pool.memory_base && !open_region(pool) return null;
    used := pool.current_point - pool.memory_base;
    if used < 0 || used > pool.committed return null;
    mask := cast(u64)(alignment-1);
    padding := cast(int)((alignment - cast(int)(cast(u64)pool.current_point & mask)) & (alignment-1));
    if padding > pool.reserve_size-used || size > pool.reserve_size-used-padding return null;
    extent := used+padding+size;
    #if NATIVE_VM {
        if pool.page_size && extent > pool.committed {
            // Amortize protection changes but never step beyond the mapping.
            chunk := Basic.max(pool.memblock_size, pool.page_size);
            want := pool.committed + Basic.min(chunk, pool.reserve_size-pool.committed);
            want = Basic.max(want, extent);
            if want > Basic.S64_MAX-(pool.page_size-1) return null;
            end := ((want+pool.page_size-1)/pool.page_size)*pool.page_size;
            if !VM.commit(pool.memory_base+pool.committed, cast(u64)(end-pool.committed)) return null;
            pool.committed = end;
        }
    }
    // External cursor rewinds discard records as well as payloads.
    start := pool.current_point+padding;
    extend_run := false;
    while pool.allocations.count {
        run := *pool.allocations[pool.allocations.count-1];
        stride, count := run_extent(run.*);
        complete := count;
        if cast(u64)(run.start+stride*count) > cast(u64)pool.current_point {
            complete = (pool.current_point-run.start) / stride;
        }
        if complete <= 0 { pool.allocations.count -= 1; continue; }
        if complete < count run.shape = run_shape(stride, complete);
        if size == stride && stride <= cast(int)RUN_STRIDE_MASK && complete < MAX_RUN_COUNT && run.start+complete*stride == start {
            run.shape = run_shape(stride, complete+1);
            extend_run = true;
        }
        break;
    }
    if !extend_run Basic.array_add(*pool.allocations, Allocation_Run.{start, cast(u64)size});
    pool.current_point = pool.memory_base+extent;
    pool.current_pos = extent;
    pool.bytes_left = pool.reserve_size-extent;
    return start;
}

// Optionally clear the accessible bytes without committing new pages. Old
// pointers no longer designate allocations, even if get reuses their address.
reset :: (pool: *Flat_Pool, overwrite_memory := false) {
    if !pool || !pool.memory_base return;
    if overwrite_memory Basic.memset(pool.memory_base, 0, Basic.min(pool.committed, pool.reserve_size));
    Basic.array_reset_keeping_memory(*pool.allocations);
    pool.current_point = pool.memory_base;
    pool.current_pos = 0;
    pool.bytes_left = pool.reserve_size;
}

fini :: (pool: *Flat_Pool) {
    if !pool return;
    Basic.array_reset(*pool.allocations);
    pool.allocations.allocator = .{};
    if !pool.memory_base return;
    #if NATIVE_VM {
        if pool.page_size VM.release(pool.memory_base, cast(u64)pool.reserve_size);
        else Basic.free(pool.memory_base, pool.backing);
    } else Basic.free(pool.memory_base, pool.backing);
    pool.memory_base = null;
    pool.current_point = null;
    pool.committed = 0;
    pool.current_pos = 0;
    pool.bytes_left = 0;
    pool.page_size = 0;
}

flat_pool_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    pool := cast(*Flat_Pool)data;
    if !pool return null;
    if mode == .ALLOCATE return get(pool, size);
    if mode == .SHUTDOWN { fini(pool); return null; }
    if mode == .CAPS {
        if old { name := cast(*string)old; name.* = FLAT_POOL_ALLOCATOR_NAME; }
        return cast(*void)(Allocator_Caps.HINT_I_AM_A_FAST_BUMP_ALLOCATOR | .IS_THIS_YOURS);
    }
    if mode == .IS_THIS_YOURS || mode == .RESIZE {
        if !old && mode == .RESIZE && old_size == 0 return get(pool, size);
        lo := 0; hi := pool.allocations.count;
        while lo < hi {
            mid := lo+(hi-lo)/2;
            record := pool.allocations[mid];
            stride, count := run_extent(record);
            if cast(u64)(record.start+stride*count) <= cast(u64)old lo = mid+1;
            else if cast(u64)record.start > cast(u64)old hi = mid;
            else {
                start := cast(*u8)old;
                if (start-record.start) % stride != 0 || cast(u64)(start+stride) > cast(u64)pool.current_point return null;
                if mode == .IS_THIS_YOURS return cast(*void)1;
                if old_size < 0 || old_size > stride return null;
                result := get(pool, size);
                if result Basic.memcpy(result, old, Basic.min(size, old_size));
                return result;
            }
        }
    }
    return null;
}
#scope_file;
open_region :: (pool: *Flat_Pool) -> bool {
    if pool.reserve_size <= 0 return false;
    if !pool.backing.proc pool.backing = context.default_allocator;
    pool.allocations.allocator = pool.backing;
    #if NATIVE_VM {
        if !#compile_time {
            page := VM.page_size();
            if page <= 0 return false;
            raw := VM.reserve(cast(u64)pool.reserve_size);
            if !raw return false;
            pool.memory_base = cast(*u8)raw;
            pool.page_size = page;
            pool.current_point = pool.memory_base;
            pool.bytes_left = pool.reserve_size;
            return true;
        }
    }
    pool.memory_base = cast(*u8)Basic.alloc(pool.reserve_size, pool.backing);
    pool.current_point = pool.memory_base;
    if !pool.memory_base return false;
    pool.committed = pool.reserve_size;
    pool.bytes_left = pool.reserve_size;
    return true;
}
