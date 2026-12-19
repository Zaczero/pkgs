# Freestanding C provider support

The wasm64 producer expects LLVM Clang and llvm-ar (select them with
`CC_wasm64_unknown_unknown` and `AR_wasm64_unknown_unknown`). Its small
`sysroot` is also the SDK for the FreeType binding generator. No WASI libc,
filesystem, host allocator or host math functions are used. The four `__jai_c_*`
entry points belong to the guest Default_Allocator. The FreeType validator uses
LLVM's native Wasm exception-based SjLj lowering. Use LLVM 23 and enable the
exception-handling proposal in the guest engine.

`math/` is the required binary64 subset of musl 1.2.6 from
`https://musl.libc.org/releases/musl-1.2.6.tar.gz` (SHA-256
`d585fd3b613c66151fc3249e8ed44f77020cb5e6c1e635a616d3f9f82460512a`).
The math sources, libm.h and generic fp_arch.h are upstream; COPYRIGHT includes
the upstream notice and the per-file notices for binary redistribution;
features.h and endian.h supply local build definitions. Per-file notices are
retained in source. Each independently selectable archive carries the same
support objects as lazy archive members and the distribution carries its notice.

## Fixtures

The tone fixture is an original 0.25-second mono 500 Hz sine encoded with
libvorbis at 8000 Hz. The font license is adjacent to `Vera.ttf`.
