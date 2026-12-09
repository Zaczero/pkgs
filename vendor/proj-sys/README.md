# Low-level bindings for PROJ v9.9.x

This vendored tree is a path fork of `proj-sys` 0.27.0. Its fork-specific
change replaces upstream system/dynamic libtiff and pkg-config linking with
statically linked vendored libtiff and zlib.

The libtiff source is the full upstream `v4.7.2` tree at commit
`d01a94be176f5f6a87f7ee1c0b32e65416aa2b4d`, recorded in
`../libtiff/libtiff.pin`. Initialize it before building from a fresh
checkout:

```sh
git submodule update --init vendor/libtiff/source
```

The bundled build verifies the pinned PROJ 9.9.0 archive and applies the
reviewed exact-meaning CRS edits by unique source anchors. A changed archive,
version, or upstream source layout fails the build instead of silently
changing CRS axis, unit, datum, or conversion semantics.

Builds do not fetch source or transformation grids from the network. The
`tiff` feature enables user-supplied PROJ GeoTIFF transformation grids; it is
not a gometry raster API.

Gometry's bundled target also contains a private 9.9.0 context constructor. It
starts from PROJ's native defaults instead of cloning the process default, so
the gometry CRS layer does not need a per-context `proj.ini`. The constructor
is deliberately unavailable to system/pkg-config builds.

**This is a
[`*-sys`](https://doc.rust-lang.org/cargo/reference/build-scripts.html#-sys-packages)
crate; you shouldn't use its API directly.** See the
[`proj`](https://github.com/georust/proj) crate for general use.

A guide to PROJ functions can be found here:
https://proj.org/development/reference/functions.html. 

By default, the crate will search for an acceptable existing `libproj`
installation on your system using
[pkg-config](https://www.freedesktop.org/wiki/Software/pkg-config/). 

If an acceptable installation is not found, proj-sys will attempt to build
libproj from source bundled in the crate.

## Features

- `bundled_proj` - forces building libproj from source even if an acceptable
  version could be found on your system. It also enables bundled SQLite and
  builds `libproj` **without** its native network functionality; you will have
  to implement your own set of callbacks if you wish to make use of them (see
  the [`proj`](https://crates.io/crates/proj) crate for an example).
- `tiff` - enables PROJ TIFF support and links the path dependency's statically
  bundled libtiff and zlib. No system libtiff is used, and builds do not fetch
  source or transformation grids from the network.

## Regenerating bundled bindings

`src/lib.rs` selects separate pregenerated layouts for native targets and wasm32.
Use the `proj.h` from the pinned bundled archive, not an installed system header.
Match `generate_bindings` in `build.rs` (including `--blocklist-type max_align_t`)
and retain bindgen's ABI layout assertions. For `src/bundled_bindings_wasm32.rs`,
pass `--target=wasm32-unknown-emscripten` and the matching Emscripten sysroot
after bindgen's `--` so Clang computes the target layout. A normal Wasm build
uses the checked-in result and does not require host libclang.

When checking this fork in isolation for Gometry, enable `bundled_proj,tiff`.
The former selects bundled SQLite in `Cargo.toml`; do not rely on an unrelated
workspace member to enable it.

## License

Licensed under either of

 * Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
 * MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
