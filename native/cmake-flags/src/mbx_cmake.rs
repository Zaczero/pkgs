//! The explicit-driver CMake dispatch contract of the private worker's mbx.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use gometry_native_install::Identity;

// Private ABI from mbx 1.30.0 session/{cmake,shims}.rs. Replace this
// coupling if mbx exposes a supported immutable dispatch interface.
const ABI: &str = "mbx-cmake-explicit-1.30.0-v1";
const PROGRAMS: &str = "MBX_CMAKE_PROGRAMS";
const DISPATCH: &str = "mbx-cmake-cmake";

/// Immutable dispatch metadata emitted by the qualified project Nix package.
pub struct MbxCmakeDeclaration {
    executable: PathBuf,
    installation: String,
}

impl MbxCmakeDeclaration {
    /// Unknown implementations or malformed pins do not admit managed CMake.
    pub fn parse(text: &str) -> Option<Self> {
        let mut fields = text.strip_suffix('\n')?.split('\n');
        if fields.next()? != ABI {
            return None;
        }
        let executable = PathBuf::from(fields.next()?);
        let installation = fields.next()?;
        if fields.next().is_some()
            || !executable.starts_with("/nix/store")
            || executable.canonicalize().ok()? != executable
            || !executable.is_file()
            || installation.len() != 64
            || !installation
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return None;
        }
        Some(Self {
            executable,
            installation: installation.to_owned(),
        })
    }

    fn shim(&self, cargo_build: &Path) -> PathBuf {
        cargo_build
            .join(".mbx-shims/native")
            .join(&self.installation)
            .join(DISPATCH)
    }
}

/// A verified dispatch that never executes a writable build-directory path.
pub struct MbxCmake {
    executable: PathBuf,
    invocation: PathBuf,
    cmake: PathBuf,
    program_map: String,
}

impl MbxCmake {
    /// Validate the installed mbx's precise explicit-driver handoff. `requested`
    /// and `cargo_build` come from the matching worker request; `declared` is
    /// the compiler recipe's immutable CMake pin. `drivers` includes any ASM
    /// selection as well as C and C++. A rewrite/launcher request is stock.
    pub fn bind(
        mbx: &MbxCmakeDeclaration,
        requested: &Path,
        declared: &Path,
        cargo_build: &Path,
        invocation: &Path,
        programs: &OsStr,
        compilers: &OsStr,
        drivers: [&Path; 3],
    ) -> Option<Self> {
        if requested != declared
            || !requested.starts_with("/nix/store")
            || requested.canonicalize().ok()?.as_path() != requested
            || !requested.is_file()
            || !cargo_build.is_absolute()
            || invocation != mbx.shim(cargo_build)
            || fs::read_link(invocation).ok()? != mbx.executable
        {
            return None;
        }
        let programs: BTreeMap<String, PathBuf> = serde_json::from_str(programs.to_str()?).ok()?;
        let compilers: BTreeMap<String, PathBuf> =
            serde_json::from_str(compilers.to_str()?).ok()?;
        if programs.get(DISPATCH)?.as_path() != requested
            || drivers.into_iter().any(|path| {
                !path.starts_with("/nix/store")
                    || !path
                        .canonicalize()
                        .is_ok_and(|p| p.starts_with("/nix/store"))
                    || path
                        .to_str()
                        .is_none_or(|text| compilers.contains_key(text))
            })
        {
            return None;
        }
        // mbx only selects the entry by argv[0], and no selected compiler
        // matches a rewrite key. Close both maps instead of forwarding a
        // general environment or the session socket to native commands.
        let program_map = serde_json::to_string(&BTreeMap::from([(DISPATCH, requested)])).ok()?;
        Some(Self {
            executable: mbx.executable.clone(),
            invocation: invocation.to_owned(),
            cmake: requested.to_owned(),
            program_map,
        })
    }

    /// Apply the stock dispatch name with an immutable execution endpoint.
    pub fn configure(&self, config: &mut cmake::Config) {
        config.native_cmake_dispatch(&self.executable, &self.invocation, [(
            PROGRAMS,
            self.program_map.as_str(),
        )]);
    }

    /// Bind the executable/adapter, not per-invocation routing data.
    pub fn record(&self, key: &mut Identity) {
        key.add(ABI.as_bytes());
        key.add(self.executable.as_os_str().as_encoded_bytes());
        key.add(self.cmake.as_os_str().as_encoded_bytes());
        key.add(include_bytes!("mbx_cmake.rs"));
    }
}
