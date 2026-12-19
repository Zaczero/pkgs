;; Shared memory for the external heap-provider fixture.
(module
  (memory (export "memory") i64 4 8 shared)
)
