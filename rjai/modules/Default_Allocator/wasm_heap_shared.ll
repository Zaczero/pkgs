; Private heap synchronization for a wasm64 shared-memory final link.
@__jai_wasm_heap_mutex = internal global i32 0, align 4

define void @__jai_wasm_heap_lock() {
entry:
  br label %acquire
acquire:
  %attempt = cmpxchg ptr @__jai_wasm_heap_mutex, i32 0, i32 1 acquire monotonic
  %won = extractvalue { i32, i1 } %attempt, 1
  br i1 %won, label %done, label %acquire
done:
  ret void
}

define void @__jai_wasm_heap_unlock() {
entry:
  store atomic i32 0, ptr @__jai_wasm_heap_mutex release, align 4
  ret void
}
