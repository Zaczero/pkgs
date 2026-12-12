# macOS release wheels

On a release tag, Linux generates Rust machine code for the tagged package’s
Mac wheels. Intel and Apple Silicon Macs still run Cargo and Maturin to build
the native libraries, link against the SDK, repair and test the wheels.
Test-only dependencies and source builds keep their ordinary profile. No Apple
SDK is needed on Linux.

Each Linux job supplies one Mac job with an object per interpreter. Keep
`release-dist` at fat LTO and one codegen unit. The compiler uses a single
allocator arena; on Arm it also disables LLVM’s machine outliner to reduce peak
memory. Neither setting changes the application allocator.

When changing native dependencies, run the graph check from the repository
root with the workspace toolchain. For example:

```sh
python3 .github/scripts/apple_rust.py check h2corn
```

This inspects both Apple targets and ABI modes without compiling. Review the
dependency’s build script before changing `native_overrides` in
[apple_rust.py](apple_rust.py): Linux needs the same Rust bindings,
configuration and symbols as the Mac, but must defer compiling C, C++ and
assembly to the native host.

The jobs check the source revision, compiler, lockfile, Python ABI and object
digests before linking. The Mac job uses a fresh target directory because
Cargo does not fingerprint the supplied object. The nightly compiler must
still invoke the native linker under `-Zno-codegen`. A link map proves the
Python entry points came from the supplied object. The repaired wheel must
retain the linked image UUID and pass the [native checks](apple_link.py).

On failure, inspect the first affected job. Never substitute an object from
another run. If a compiler change breaks this handoff, revert the CI change
in Git and qualify a fresh build. Before any new release attempt, reconcile
the tag and package index; never replace a published version or mix artifacts
across runs.
