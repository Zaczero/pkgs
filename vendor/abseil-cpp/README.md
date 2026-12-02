# Abseil build source

The source archive is upstream Abseil LTS `20260817.0` from
`abseil/abseil-cpp`, SHA-256
`f7e05179df39c45434cad433f5783840bb3788ef322976f9138bc6b72b3a107d`.
Its Apache-2.0 licence and notices are retained inside the archive.

`native/spherical-sys` compiles the Abseil targets required by S2 with the same
C++ standard and target configuration, then statically links them into gometry.
