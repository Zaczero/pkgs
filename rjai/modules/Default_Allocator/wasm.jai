// A segregated free-list heap in linear memory supplies the default
// allocator when a program does not remap Default_Allocator. Blocks are 16-byte
// aligned; memory.grow failure returns null without changing heap ownership.
// A custom final wasm linker selecting this allocator must link the matching
// wasm_heap_single.ll or wasm_heap_shared.ll provider from this module. Compile
// with llc -mtriple=wasm64-unknown-unknown -filetype=obj; for the shared
// provider add -mattr=+atomics,+bulk-memory. It shares this heap's lock.
#scope_module;

wasm_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64,
    old_memory: *void, allocator_data: *void) -> *void {
    if #compile_time {
        return jai_runtime_default_allocator_proc(
            mode, size, old_size, old_memory, allocator_data);
    }
    if mode == .CAPS {
        return cast(*void) cast(u64) (Allocator_Caps.FREE |
            .IS_THIS_YOURS | .HINT_I_AM_A_GENERAL_HEAP_ALLOCATOR);
    }
    return heap_call(mode, size, old_size, old_memory);
}

// A C caller has no Jai Context. Both ABIs share the same lock, metadata and
// failure-atomic resize. A negative old size asks the heap for its extent.
#program_export "__jai_c_malloc" __jai_c_malloc :: (size: u64) -> *void #c_call {
    if size > 0x7fff_ffff_ffff_ffff return null;
    return heap_call(.ALLOCATE, ifx size == 0 then 1 else cast(s64) size, 0, null);
}
#program_export "__jai_c_calloc" __jai_c_calloc :: (count: u64, size: u64) -> *void #c_call {
    if count != 0 && size > 0x7fff_ffff_ffff_ffff / count return null;
    bytes := count * size;
    result := cast(*u8) __jai_c_malloc(bytes);
    if result != null { for i: 0..cast(s64) bytes-1 result[i] = 0; }
    return result;
}
#program_export "__jai_c_realloc" __jai_c_realloc :: (ptr: *void, size: u64) -> *void #c_call {
    if ptr == null return __jai_c_malloc(size);
    if size > 0x7fff_ffff_ffff_ffff return null;
    return heap_call(.RESIZE, cast(s64) size, -1, ptr);
}
#program_export "__jai_c_free" __jai_c_free :: (ptr: *void) #c_call {
    heap_call(.FREE, 0, 0, ptr);
}

heap_call :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void) -> *void #no_context {
    invalid := false;
    __jai_wasm_heap_lock();
    result := wasm_heap_operation(mode, size, old_size, old_memory, *invalid);
    __jai_wasm_heap_unlock();
    if invalid llvm_trap();
    return result;
}

// All heap metadata and block transitions are protected by the runtime's
// shared-profile lock. Invalid operations trap after releasing it.
wasm_heap_operation :: (mode: Allocator_Mode, size: s64, old_size: s64,
    old_memory: *void, invalid: *bool) -> *void #no_context #no_aoc {
    image: *Image_Block;
    if old_memory != null && cast(u64) old_memory < cast(u64) *__heap_base &&
        (mode == .IS_THIS_YOURS || mode == .FREE || mode == .RESIZE) {
        image = live_image_block(cast(u64) old_memory);
        if mode == .IS_THIS_YOURS return ifx image != null then old_memory else null;
        if image == null { invalid.* = true; return null; }
    }
    if mode == .IS_THIS_YOURS {
        // Unlike FREE/RESIZE, a query accepts arbitrary (even interior)
        // addresses. Walk real headers rather than trusting payload bytes.
        address := cast(u64) old_memory;
        if address < heap_start + HEADER || address >= heap_end return null;
        block := cast(*Heap_Block) heap_start;
        while cast(u64) block + HEADER < address block = heap_next(block);
        if cast(u64) block + HEADER == address && !block.free return old_memory;
        return null;
    }
    if mode == .DESTROY_HEAP { heap_clear(); return null; }
    if mode != .ALLOCATE && mode != .RESIZE && mode != .FREE return null;
    old: *Heap_Block;
    if mode != .ALLOCATE && old_memory != null && image == null {
        address := cast(u64) old_memory;
        if address < heap_start + HEADER || address >= heap_end || (address & 15) != 0 {
            invalid.* = true;
            return null;
        }
        old = cast(*Heap_Block) (address - HEADER);
        if old.free || old.self != old { invalid.* = true; return null; }
    }
    if mode == .FREE || size <= 0 {
        if image != null image.extent = 0;
        if old != null heap_release(old);
        return null;
    }
    if size > 0x7fff_ffff_ffff_ff00 return null;
    needed := (cast(u64) size + 15) & ~cast(u64) 15;
    if old != null && old.capacity >= needed return old_memory;
    // Round requests up to a size class; bin heads then always fit, even
    // after combining differently sized blocks. Four classes per doubling.
    bin := heap_bin(needed);
    if heap_class_min(bin) < needed bin += 1;
    needed = heap_class_min(bin);
    // A tail block can extend into unused linear memory without moving its prefix.
    resizing_tail := old != null && old == tail_block;
    if resizing_tail && heap_extend(cast(u64) old, needed) {
        old.capacity = needed;
        return old_memory;
    }
    selected := first_occupied_bin(bin);
    block: *Heap_Block;
    if selected < free_heads.count {
        block = free_heads[selected];
        heap_unlink(block);
        if block.capacity >= needed + HEADER + 16 {
            original := block.capacity;
            block.capacity = needed;
            rest := heap_next(block);
            rest.capacity = original - needed - HEADER;
            rest.previous = block;
            heap_next(rest).previous = rest; // free list blocks never reach the tail
            heap_insert(rest);
        }
    } else {
        if resizing_tail return null; // Growth failed and there is no hole to move into.
        if heap_end == 0 {
            heap_start = (cast(u64) *__heap_base + 15) & ~cast(u64) 15;
            heap_end = heap_start;
        }
        block = cast(*Heap_Block) heap_end;
        if !heap_extend(heap_end, needed) return null;
        block.previous = tail_block;
        block.capacity = needed;
        tail_block = block;
    }
    block.free = false;
    block.self = block;
    data := cast(*u8) block + HEADER;
    if old != null || image != null {
        extent := old_size;
        if image != null extent = image.extent;
        else if extent < 0 extent = cast(s64) old.capacity;
        count := ifx extent < size then extent else size;
        for i: 0..count-1 data[i] = (cast(*u8) old_memory)[i];
        if image != null image.extent = 0;
        else heap_release(old);
    }
    return cast(*void) data;
}

wasm_heap_reset :: () {
    if #compile_time { heap_clear(); return; }
    __jai_wasm_heap_lock();
    heap_clear();
    __jai_wasm_heap_unlock();
}

#scope_file;

// Compiler-owned slice in linear memory: live or
// retired DefaultIssued rows ordered by final address. The image bytes
// never enter the free lists. Zeroing an extent retires all aliases only
// after a successful copy or explicit release, under the same heap lock.
__jai_wasm_image_blocks: []Image_Block #elsewhere;
Image_Block :: struct { base: *void; extent: s64; }
live_image_block :: (address: u64) -> *Image_Block #no_context #no_aoc {
    rows := __jai_wasm_image_blocks.data;
    lo: s64;
    hi := __jai_wasm_image_blocks.count;
    while lo < hi {
        mid := (lo + hi) / 2;
        if cast(u64) rows[mid].base < address lo = mid + 1;
        else if cast(u64) rows[mid].base > address hi = mid;
        else return ifx rows[mid].extent > 0 then rows + mid else null;
    }
    return null;
}

Heap_Block :: struct {
    capacity: u64;
    previous: *Heap_Block; // physical predecessor, independent of free-list order
    left: *Heap_Block;
    right: *Heap_Block;
    self: *Heap_Block;
    free: bool;
}
HEADER :: size_of(Heap_Block);
#assert HEADER % 16 == 0;
heap_start: u64;
heap_end: u64;
tail_block: *Heap_Block;
HEAP_BIN_COUNT :: 240;
free_heads: [HEAP_BIN_COUNT]*Heap_Block;
occupied: [(HEAP_BIN_COUNT+63)/64]u64;
count_trailing_zeros :: (value: u64, zero_is_poison: bool) -> u64 #no_context #intrinsic "llvm.cttz.i64";
count_leading_zeros :: (value: u64, zero_is_poison: bool) -> u64 #no_context #intrinsic "llvm.ctlz.i64";
__heap_base: void #elsewhere;
wasm_memory_size :: (memory_index: s32) -> u64
    #no_context #intrinsic "llvm.wasm.memory.size.i64";
wasm_memory_grow :: (memory_index: s32, pages: u64) -> u64
    #no_context #intrinsic "llvm.wasm.memory.grow.i64";

llvm_trap :: () #no_context #intrinsic "llvm.trap";
__jai_wasm_heap_lock :: () #no_context #foreign;
__jai_wasm_heap_unlock :: () #no_context #foreign;

heap_clear :: () #no_context {
    heap_end = 0;
    tail_block = null;
    for *free_heads it.* = null;
    for *occupied it.* = 0;
}

// Commit the new end only after growing the backing memory succeeds.
heap_extend :: (start: u64, capacity: u64) -> bool #no_context #no_aoc {
    end := start + HEADER + capacity;
    if end < start return false;
    required := (end >> 16) + cast(u64)((end & 65535) != 0);
    pages := wasm_memory_size(0);
    if required > pages && wasm_memory_grow(0, required-pages) == 0xffff_ffff_ffff_ffff return false;
    heap_end = end;
    return true;
}

first_occupied_bin :: (bin: int) -> int #no_context {
    word := bin / 64;
    bits := occupied[word] & (~cast(u64)0 << (bin % 64));
    while bits == 0 {
        word += 1;
        if word == occupied.count return free_heads.count;
        bits = occupied[word];
    }
    return word*64 + cast(int)count_trailing_zeros(bits, true);
}

heap_next :: (block: *Heap_Block) -> *Heap_Block #no_context #no_aoc {
    return cast(*Heap_Block) (cast(u64) block + HEADER + block.capacity);
}

heap_bin :: (capacity: u64) -> int #no_context {
    units := capacity >> 4;
    if units < 4 return cast(int) units - 1;
    level := 61 - cast(int)count_leading_zeros(units, true);
    return level * 4 + cast(int)(units >> level) - 1;
}

heap_class_min :: (bin: int) -> u64 #no_context {
    if bin < 3 return cast(u64)(bin+1) << 4;
    return cast(u64)(4 + (bin-3)%4) << (4 + (bin-3)/4);
}

heap_insert :: (block: *Heap_Block) #no_context {
    bin := heap_bin(block.capacity);
    block.self = null;
    block.free = true;
    block.left = null;
    block.right = free_heads[bin];
    if block.right != null block.right.left = block;
    free_heads[bin] = block;
    occupied[bin/64] |= cast(u64)1 << (bin%64);
}

heap_unlink :: (block: *Heap_Block) #no_context {
    if block.left != null block.left.right = block.right;
    else {
        bin := heap_bin(block.capacity);
        free_heads[bin] = block.right;
        if !block.right occupied[bin/64] &= ~(cast(u64)1 << (bin%64));
    }
    if block.right != null block.right.left = block.left;
}

heap_release :: (block: *Heap_Block) #no_context #no_aoc {
    block.self = null;
    next := heap_next(block);
    if cast(u64) next < heap_end && next.free {
        heap_unlink(next);
        block.capacity += HEADER + next.capacity;
    }
    if block.previous != null && block.previous.free {
        before := block.previous;
        heap_unlink(before);
        before.capacity += HEADER + block.capacity;
        block = before;
    }
    after := heap_next(block);
    if cast(u64) after == heap_end {
        heap_end = cast(u64) block;
        tail_block = block.previous;
    } else {
        after.previous = block;
        heap_insert(block);
    }
}
