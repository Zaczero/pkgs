// Segmented bump allocator. reset invalidates all allocations, freeing
// oversized blocks and retaining ordinary ones for reuse. release frees both.
#scope_file;
Basic :: #import "Basic";
#scope_export;

POOL_DEFAULT_BLOCK_SIZE :: 65536;
POOL_OVERSIZED_SIZE_DEFAULT :: 6554;
POOL_DEFAULT_ALIGNMENT :: 8;
POOL_ALLOCATOR_NAME :: "Pool";

#scope_file;

// Each allocation carries its exact returned pointer and requested size. The
// records live in the same blocks as the payload, so ownership queries do not
// need to treat unused block bytes as allocated memory.
Pool_Allocation :: struct {
    next: *Pool_Allocation;
    memory: *u8;
    size: int;
}

Pool_Block :: struct {
    next: *Pool_Block;
    capacity: int; // Bytes following this header, including alignment slack.
}

pool_header_size :: size_of(Pool_Block);
pool_allocation_header_size :: size_of(Pool_Allocation);

pool_checked_add :: (left: int, right: int) -> int #no_context #no_aoc {
    if left < 0 || right < 0 return -1;
    if left > Basic.S64_MAX - right return -1;
    return left + right;
}

pool_valid_alignment :: (alignment: int) -> bool #no_context #no_aoc {
    if alignment <= 0 return false;
    value := cast(u64) alignment;
    return (value & (value - 1)) == 0;
}

pool_align_offset :: (offset: int, alignment: int) -> int #no_context #no_aoc {
    if offset < 0 || !pool_valid_alignment(alignment) return -1;
    remainder := offset % alignment;
    if remainder == 0 return offset;
    return pool_checked_add(offset, alignment - remainder);
}

pool_alignment_padding :: (start: *u8, alignment: int) -> int #no_context #no_aoc {
    if alignment <= POOL_DEFAULT_ALIGNMENT return 0;
    address := cast(u64) start;
    remainder := cast(int) (address & cast(u64) (alignment - 1));
    return (alignment - remainder) & (alignment - 1);
}

pool_find_owned_allocation :: (pool: *Pool, memory: *void) -> *Pool_Allocation #no_context #no_aoc {
    if pool == null || memory == null return null;
    allocation := cast(*Pool_Allocation) pool.first_allocation;
    while allocation != null {
        if allocation.memory == cast(*u8) memory return allocation;
        allocation = allocation.next;
    }
    return null;
}

pool_copy_bytes :: (destination: *u8, source: *u8, count: s64) #no_context #no_aoc {
    if destination == null || source == null || count <= 0 return;
    index: s64 = 0;
    while index < count {
        destination[index] = source[index];
        index += 1;
    }
}

pool_resize_source_is_valid :: (pool: *Pool, memory: *void, old_size: s64) -> bool #no_context #no_aoc {
    if old_size < 0 return false;
    if memory == null return old_size == 0;
    allocation := pool_find_owned_allocation(pool, memory);
    if allocation == null return false;
    return old_size <= allocation.size;
}

#scope_export;

Pool :: struct {
    memblock_size: int = POOL_DEFAULT_BLOCK_SIZE;
    // Requests of this many bytes or more use dedicated blocks. Compare the
    // payload size before alignment or bookkeeping, even if it would fit.
    oversized_size: int = POOL_OVERSIZED_SIZE_DEFAULT;
    alignment: int = POOL_DEFAULT_ALIGNMENT;
    bytes_left: int = 0;
    current_block: *u8 = null;
    current_pos: int = 0;
    current_alignment: int = 0;
    block_allocator: Allocator;
    first_block: *void = null;
    first_allocation: *void = null;
    overwrite_memory: bool;
    // Blocks through this one are active; the suffix is available for reuse.
    current_pool_block: *Pool_Block;
    out_of_band_allocations: *Pool_Block;
}

// The five-argument Allocator_Proc ABI carries no alignment. The callback
// uses `pool.alignment`; direct get(pool, size, alignment) supports one-off
// over-aligned requests.
pool_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory_pointer: *void, proc_data: *void) -> *void #no_aoc {
    pool := cast(*Pool) proc_data;
    if pool == null return null;
    if mode == .ALLOCATE return get(pool, size, pool.alignment);
    if mode == .RESIZE {
        if size <= 0 || !pool_resize_source_is_valid(pool, old_memory_pointer, old_size) return null;
        result := get(pool, size, pool.alignment);
        if result == null return null;
        copy_count := old_size;
        if copy_count > size copy_count = size;
        if old_memory_pointer != null pool_copy_bytes(result, cast(*u8) old_memory_pointer, copy_count);
        return result;
    }
    if mode == .SHUTDOWN {
        release(pool);
        return null;
    }
    if mode == .IS_THIS_YOURS {
        if pool_find_owned_allocation(pool, old_memory_pointer) != null return cast(*void) 1;
        return null;
    }
    if mode == .CAPS {
        if old_memory_pointer != null {
            name := cast(*string) old_memory_pointer;
            name.* = POOL_ALLOCATOR_NAME;
        }
        return cast(*void) (Allocator_Caps.HINT_I_AM_A_FAST_BUMP_ALLOCATOR | .IS_THIS_YOURS);
    }
    // Individual free and heap/thread lifecycle modes are unsupported.
    return null;
}

set_allocators :: (pool: *Pool, block_allocator := context.allocator) {
    if pool == null return;
    release(pool);
    pool.block_allocator = block_allocator;
}

// Optionally clear live payloads before invalidating them. Block headers
// remain intact, and no old allocation can be queried or resized after reset.
reset :: (pool: *Pool) {
    if pool == null return;
    if pool.overwrite_memory {
        allocation := cast(*Pool_Allocation) pool.first_allocation;
        while allocation {
            Basic.memset(allocation.memory, 0, allocation.size);
            allocation = allocation.next;
        }
    }
    pool.first_allocation = null;
    pool.current_pool_block = null;
    pool.current_block = null;
    pool.current_pos = 0;
    pool.bytes_left = 0;
    pool.current_alignment = 0;
    // The allocation records themselves live in the blocks. Invalidate the
    // whole chain before returning any storage to the backing allocator.
    oversized := pool.out_of_band_allocations;
    pool.out_of_band_allocations = null;
    pool_free_blocks(pool, oversized);
}

release :: (pool: *Pool) {
    if !pool return;
    reset(pool);
    blocks := cast(*Pool_Block) pool.first_block;
    pool.first_block = null;
    pool_free_blocks(pool, blocks);
}

fini :: (pool: *Pool) { release(pool); }

get :: (pool: *Pool, size: int, alignment: int = 0) -> *void #no_aoc {
    if pool == null || size <= 0 return null;
    requested_alignment := alignment;
    if requested_alignment == 0 {
        requested_alignment = pool.alignment;
        if requested_alignment == 0 requested_alignment = POOL_DEFAULT_ALIGNMENT;
    }
    if !pool_valid_alignment(requested_alignment) || pool.memblock_size <= 0 return null;

    if pool.current_block == null {
        if pool.current_pos != 0 || pool.bytes_left != 0 return null;
    } else if pool.current_alignment <= 0 || pool.current_pos < 0 || pool.bytes_left < 0 {
        return null;
    }

    if size >= pool.oversized_size {
        // Don't consume or replace the active bump block, even when this is
        // the first allocation after reset. One record and its aligned payload
        // are the only users of this block.
        minimum := pool_checked_add(pool_allocation_header_size, size);
        block := pool_allocate_block(pool, pool_checked_add(minimum, requested_alignment - 1));
        if !block return null;
        record := cast(*u8) block + pool_header_size;
        payload := record + pool_allocation_header_size;
        payload += pool_alignment_padding(payload, requested_alignment);
        block.next = pool.out_of_band_allocations;
        pool.out_of_band_allocations = block;
        return pool_record_allocation(pool, record, payload, size);
    }

    if pool.current_block != null && requested_alignment <= pool.current_alignment {
        aligned_record := pool_align_offset(pool.current_pos, POOL_DEFAULT_ALIGNMENT);
        record_end := pool_checked_add(aligned_record, pool_allocation_header_size);
        aligned_payload := pool_align_offset(record_end, requested_alignment);
        end := pool_checked_add(aligned_payload, size);
        block_end := pool_checked_add(pool.current_pos, pool.bytes_left);
        if aligned_record >= 0 && record_end >= 0 && aligned_payload >= 0 && end >= 0 && block_end >= 0 && end <= block_end {
            return pool_place_allocation(pool, size, aligned_record, aligned_payload, end, block_end);
        }
    }

    aligned_payload := pool_align_offset(pool_allocation_header_size, requested_alignment);
    minimum := pool_checked_add(aligned_payload, size);
    if minimum < 0 return null;

    first := cast(*Pool_Block) pool.first_block;
    slot := *first;
    if pool.current_pool_block slot = *pool.current_pool_block.next;
    // Take the first spare block that fits without discarding smaller blocks
    // a later request could use. Keep the chosen block at the active boundary.
    link := slot;
    block: *Pool_Block;
    padding: int;
    while link.* {
        candidate := link.*;
        padding = pool_alignment_padding(cast(*u8) candidate + pool_header_size, requested_alignment);
        if minimum <= candidate.capacity - padding {
            block = candidate;
            link.* = candidate.next;
            break;
        }
        link = *candidate.next;
    }
    if !block {
        capacity := pool_checked_add(Basic.max(pool.memblock_size, minimum), requested_alignment - 1);
        block = pool_allocate_block(pool, capacity);
        if !block return null;
        padding = pool_alignment_padding(cast(*u8) block + pool_header_size, requested_alignment);
    }
    block.next = slot.*;
    slot.* = block;
    pool.first_block = first;
    pool.current_pool_block = block;
    pool.current_block = cast(*u8) block + pool_header_size + padding;
    pool.current_alignment = requested_alignment;
    return pool_place_allocation(pool, size, 0, aligned_payload, minimum, block.capacity - padding);
}

#scope_file;

pool_free_blocks :: (pool: *Pool, first: *Pool_Block) {
    block := first;
    while block {
        next := block.next;
        #if Basic.MEMORY_DEBUGGER_ENABLED {
            backing_operation: Basic.Allocation_Operation;
            Basic._begin_allocator_backing_free(
                *backing_operation,
                .{proc = pool_allocator_proc, data = pool},
                block,
            );
            pool.block_allocator.proc(.FREE, 0, 0, block, pool.block_allocator.data);
            Basic._finish_allocator_backing_free(*backing_operation);
        } else {
            pool.block_allocator.proc(.FREE, 0, 0, block, pool.block_allocator.data);
        }
        block = next;
    }
}

pool_allocate_block :: (pool: *Pool, capacity: int) -> *Pool_Block {
    total := pool_checked_add(pool_header_size, capacity);
    if total <= 0 return null;
    backing := pool.block_allocator;
    if !backing.proc backing = context.default_allocator;
    block: *Pool_Block;
    #if Basic.MEMORY_DEBUGGER_ENABLED {
        backing_operation: Basic.Allocation_Operation;
        Basic._begin_allocator_backing_alloc(
            *backing_operation,
            .{proc = pool_allocator_proc, data = pool},
            total,
        );
        block = cast(*Pool_Block) backing.proc(.ALLOCATE, total, 0, null, backing.data);
        Basic._finish_allocator_backing_alloc(*backing_operation, block, total);
    } else {
        block = cast(*Pool_Block) backing.proc(.ALLOCATE, total, 0, null, backing.data);
    }
    if block {
        pool.block_allocator = backing;
        block.capacity = capacity;
    }
    return block;
}

pool_place_allocation :: (pool: *Pool, size: int, record_offset: int, payload_offset: int, end: int, block_end: int) -> *void #no_context #no_aoc {
    pool.current_pos = end;
    pool.bytes_left = block_end - end;
    return pool_record_allocation(pool, pool.current_block + record_offset, pool.current_block + payload_offset, size);
}

pool_record_allocation :: (pool: *Pool, header: *u8, payload: *u8, size: int) -> *void #no_context #no_aoc {
    record := cast(*Pool_Allocation) header;
    record.next = cast(*Pool_Allocation) pool.first_allocation;
    record.memory = payload;
    record.size = size;
    pool.first_allocation = cast(*void) record;
    return cast(*void) payload;
}
