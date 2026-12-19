;; Output and exit host provider for an imported memory.
;; WASI is a host-side output adapter, never an import of the Jai target module.
(module
  (import "wasi_snapshot_preview1" "fd_write"
    (func $fd_write (param i32 i32 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "proc_exit"
    (func $proc_exit (param i32)))
  (memory (export "memory") i64 4)
  (func (export "exit") (param $status i32)
    (call $proc_exit (local.get $status))
    unreachable)
  (func (export "wasm_debug_break"))
  (func (export "wasm_write_string")
    (param $count i64) (param $data i64) (param $error i32)
    (if (i64.gt_u (local.get $data) (i64.const 262144)) (then unreachable))
    (if (i64.gt_u (local.get $count) (i64.const 262144)) (then unreachable))
    (i32.store (i64.const 0) (i32.wrap_i64 (local.get $data)))
    (i32.store (i64.const 4) (i32.wrap_i64 (local.get $count)))
    (if (call $fd_write
          (i32.add (i32.const 1) (local.get $error))
          (i32.const 0) (i32.const 1) (i32.const 8))
      (then unreachable)))
)
