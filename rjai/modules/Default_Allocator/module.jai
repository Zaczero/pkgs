#scope_export;

#if OS == .WASM {
    #load "wasm.jai";
    allocator_proc :: wasm_allocator_proc;
} else {
    allocator_proc :: default_allocator_proc;
}

// Called in a post-fork child before any operation that may touch inherited
// allocator bookkeeping. A freestanding image drops its record of the parent's
// blocks, which the OS reclaims when the child exits; libc's heap keeps none.
unsafe_reset :: () {
    #if OS == .WASM {
        wasm_heap_reset();
    } else {
        jai_runtime_default_allocator_reset();
    }
}
