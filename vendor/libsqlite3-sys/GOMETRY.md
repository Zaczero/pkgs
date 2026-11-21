# Gometry SQLite build integration

This is the `libsqlite3-sys` 0.38.2 crates.io source, including its original
license and all supported source-build branches. See the prior registry
entry in Cargo.lock at `b6c0c751a` for its checksum. Gometry adds a
prebuilt static-install branch to the existing bundled build script; it
retains the same bundled bindings and forwards include and library metadata
on both routes. The intended upstream exit is an equivalent supported
admission and metadata hook that can run at this dependency boundary.

The vendored source is authoritative for notices. The source distribution
includes this crate's `LICENSE`, and `gometry/native-licenses.toml` selects
its SQLite blessing from `sqlite3/sqlite3.h`. A private native catalog may
retain the license as producer provenance; the build script does not use
that copy for package notices. The producer receipt verifies the copied
license bytes before the catalog is created.
