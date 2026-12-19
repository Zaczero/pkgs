// A child allocator whose outstanding allocations can be released together.
#scope_export;

// The parent must outlive the heap and support individual frees. The result
// is uniquely owned even though Allocator is copyable. Synchronize all use of
// a heap externally; after destroy, every copy and outstanding pointer expires.
// A null proc signals failure to create the heap.
create_heap :: (parent: Allocator = .{}) -> Allocator {
    owner := ifx parent.proc then parent else context.allocator;
    heap := New(Heap_State, allocator = owner);
    if heap == null return .{};
    heap.parent = owner;
    child := Allocator.{proc = heap_allocator_proc, data = heap};
    #if MEMORY_DEBUGGER Memory_Debugger.check_create_heap(child);
    return child;
}

// Release all outstanding allocations and the heap itself. Only pass a heap
// returned by create_heap; a null allocator (failed creation) is safe to pass.
destroy_heap :: (allocator: Allocator) {
    if allocator.proc == null return;
    allocator.proc(.DESTROY_HEAP, 0, 0, null, allocator.data);
}

#scope_file;

Heap_State :: struct {
    parent: Allocator;
    head: *Heap_Block;
}

// Preserve 16-byte payload alignment when the parent provides it.
Heap_Block :: struct {
    previous: *Heap_Block;
    next: *Heap_Block;
    size: s64;
    _padding: s64;
}
#assert size_of(Heap_Block) % 16 == 0;

heap_block_payload :: (block: *Heap_Block) -> *void {
    return cast(*void) (block + 1);
}

heap_allocate :: (heap: *Heap_State, size: s64) -> *void {
    if size <= 0 || size > S64_MAX - size_of(Heap_Block) return null;
    block := cast(*Heap_Block) alloc(size + size_of(Heap_Block), heap.parent);
    if block == null return null;
    block.previous = null;
    block.next = heap.head;
    block.size = size;
    if heap.head != null heap.head.previous = block;
    heap.head = block;
    return heap_block_payload(block);
}

heap_free :: (heap: *Heap_State, block: *Heap_Block) {
    if block.previous != null block.previous.next = block.next;
    else heap.head = block.next;
    if block.next != null block.next.previous = block.previous;
    free(block, heap.parent);
}

#scope_module;

heap_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, data: *void) -> *void {
    heap := cast(*Heap_State) data;
    if mode == .ALLOCATE return heap_allocate(heap, size);
    if mode == .FREE || mode == .RESIZE {
        if old_memory == null {
            if mode == .RESIZE return heap_allocate(heap, size);
            return null;
        }
        // FREE and RESIZE require an exact live allocation of this heap.
        block := cast(*Heap_Block) old_memory - 1;
        if mode == .FREE || size <= 0 {
            heap_free(heap, block);
            return null;
        }
        result := heap_allocate(heap, size);
        if result == null return null;
        count := ifx size < block.size then size else block.size;
        memcpy(result, old_memory, count);
        heap_free(heap, block);
        return result;
    }
    if mode == .IS_THIS_YOURS {
        block := heap.head;
        while block != null {
            if heap_block_payload(block) == old_memory return old_memory;
            block = block.next;
        }
        return null;
    }
    if mode == .CAPS {
        if old_memory != null {
            name := cast(*string) old_memory;
            name.* = "Basic heap";
        }
        caps := Allocator_Caps.FREE | .ACTUALLY_RESIZE | .HINT_I_AM_A_GENERAL_HEAP_ALLOCATOR | .IS_THIS_YOURS;
        return cast(*void) cast(u64) caps;
    }
    if mode == .DESTROY_HEAP {
        #if MEMORY_DEBUGGER Memory_Debugger.check_destroy_heap(.{proc = heap_allocator_proc, data = heap});
        block := heap.head;
        heap.head = null;
        while block != null {
            next := block.next;
            free(block, heap.parent);
            block = next;
        }
        free(heap, heap.parent);
    }
    return null;
}
