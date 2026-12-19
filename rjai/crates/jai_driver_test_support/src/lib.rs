#![forbid(unsafe_code)]
//! Driver test fixtures, source closures, and native execution.

pub mod native;
#[cfg(test)]
mod shipped;

use jai_base::{FileId, UnitFingerprint, UnitId, UnitInstanceFingerprint, UnitOwner};

/// Native integration tests require the LLVM lowering and linker tools.
pub fn require_native_toolchain() {
    jai_test_support::require_llvm_tools(&["ld.lld"]);
}

pub fn standalone_owner(file: FileId) -> UnitOwner {
    jai_test_support::standalone_owner_from_fingerprints(
        UnitId(0),
        file,
        UnitFingerprint::physical(
            &format!("/test/{}.jai", file.0),
            "debug",
            "x86_64-linux",
            "user",
        ),
        UnitInstanceFingerprint::standalone(
            &format!("/test/{}.jai", file.0),
            "debug",
            "x86_64-linux",
            "user",
        ),
    )
}
