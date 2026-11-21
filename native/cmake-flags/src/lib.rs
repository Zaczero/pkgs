//! Compiler flags shared by the workspace's CMake-built native dependencies.

use std::env;
use std::error::Error;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use gometry_native_install::{Environment, Identity};

#[cfg(target_os = "linux")]
mod mbx_cmake;
#[cfg(target_os = "linux")]
pub use mbx_cmake::{MbxCmake, MbxCmakeDeclaration};

/// Qualified compiler environment and generator shared by the managed CMake owners.
pub struct ManagedCmake {
    environment: Environment,
    #[cfg(target_os = "linux")]
    dispatch: MbxCmake,
    git: PathBuf,
    make: PathBuf,
    recipe: CmakeRecipe,
}

/// The native source/path contracts supported by the private managed profile.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CmakeRecipe {
    /// Debug-free native units with the exact Cargo canonical remap table.
    CargoMappedDev,
    /// S2's ordinary debug dev unit with its CMake-owned source/build mappings.
    SphericalDev,
}

/// Portable recipe identity plus the checked scope of its path remapping.
pub struct PortableInstall {
    identity: Identity,
    cargo_build: Option<PathBuf>,
}

impl PortableInstall {
    /// Add crate-owned logical source and installed dependency contents.
    pub const fn identity(&mut self) -> &mut Identity {
        &mut self.identity
    }

    /// Bind an actual dependency path as seen through this recipe's remaps.
    /// Only a real child of the verified Cargo build root may become a mapped
    /// suffix. An already canonical immutable dependency retains its full
    /// store path. The owner must also bind the file or directory contents.
    pub fn dependency_path(&mut self, role: &str, path: &Path) -> Option<()> {
        if !path.is_absolute()
            || path
                .components()
                .any(|part| matches!(part, Component::ParentDir))
        {
            return None;
        }
        let canonical = path.canonicalize().ok()?;
        let mapped = if let Some((root, suffix)) = self.cargo_build.as_ref().and_then(|root| {
            path.strip_prefix(root)
                .ok()
                .filter(|suffix| !suffix.as_os_str().is_empty())
                .map(|suffix| (root, suffix))
        }) {
            if root.canonicalize().ok()?.join(suffix) != canonical {
                return None;
            }
            Path::new("/cargo/build-dir").join(suffix)
        } else if canonical == path && canonical.starts_with("/nix/store") {
            canonical
        } else {
            return None;
        };
        self.identity.add(role.as_bytes());
        self.identity.add(mapped.as_os_str().as_encoded_bytes());
        Some(())
    }

    /// Finish the portable identity after recording owner-specific inputs.
    pub fn finish(self) -> String {
        self.identity.finish()
    }
}

impl ManagedCmake {
    /// Verify the request and exact immutable C/C++ tools before CMake probes them.
    pub fn discover() -> Option<Self> {
        Self::discover_for(&[])
    }

    /// Accept owner-verified dependency metadata without forwarding it to tools.
    pub fn discover_for(metadata: &[&str]) -> Option<Self> {
        Self::discover_recipe(CmakeRecipe::CargoMappedDev, metadata)
    }

    /// Select one closed recipe without changing Cargo profile defaults.
    pub fn discover_recipe(recipe: CmakeRecipe, metadata: &[&str]) -> Option<Self> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (recipe, metadata);
            None
        }
        #[cfg(target_os = "linux")]
        {
            let policy = match recipe {
                CmakeRecipe::CargoMappedDev => Environment::discover_for(metadata),
                CmakeRecipe::SphericalDev => {
                    if !env::var_os("CARGO_TRIM_PATHS_REMAP").is_some_and(|value| value.is_empty())
                        || env::var("CARGO_TRIM_PATHS_SCOPE").as_deref() != Ok("none")
                    {
                        return None;
                    }
                    Environment::discover_spherical_for(metadata)
                },
            }?;
            if !policy.selects("CC", "cc")
                || !policy.selects("CXX", "c++")
                || !policy.selects("AR", "ar")
                || !policy.selects("RANLIB", "ranlib")
            {
                return None;
            }
            println!("cargo:rerun-if-env-changed=CMAKE");
            let (cmake, mbx) = policy.cmake_declaration()?;
            let adapter = MbxCmakeDeclaration::parse(&mbx)?;
            let cc = Path::new(policy.native_setting("CC")?);
            let cxx = Path::new(policy.native_setting("CXX")?);
            // Vendored cmake-rs uses the C compiler for both C and ASM.
            let dispatch = MbxCmake::bind(
                &adapter,
                policy.requested_cmake()?,
                Path::new(cmake.strip_suffix('\n')?),
                policy.cargo_build_dir(),
                Path::new(&env::var_os("CMAKE")?),
                &env::var_os("MBX_CMAKE_PROGRAMS")?,
                &env::var_os("MBX_CMAKE_COMPILERS")?,
                [cc, cxx, cc],
            )?;
            let git = policy.executable("git")?;
            let make = policy.executable("make")?;
            Some(Self {
                environment: policy,
                dispatch,
                git,
                make,
                recipe,
            })
        }
    }

    /// Use the qualified environment for every native subprocess, not Rust.
    pub fn configure(&self, config: &mut cmake::Config) {
        config
            .generator("Unix Makefiles")
            .define("CMAKE_MAKE_PROGRAM", &self.make)
            .define("GIT_EXECUTABLE", &self.git)
            .native_env_snapshot(self.environment.native_env());
        #[cfg(target_os = "linux")]
        self.dispatch.configure(config);
    }

    /// Derive the common, local CMake recipe part. The owner must bind its
    /// source, tool-affecting definitions, profile overrides and actual DEP
    /// paths/bytes. Checkout-dependent remaps here are intentionally exact:
    /// this identity admits local CMake state, not portable catalog objects.
    pub fn source_identity(&self, recipe: &str) -> Identity {
        let mut key = self.common_identity(recipe);
        for name in [
            "CARGO_TRIM_PATHS_REMAP",
            "CARGO_ENCODED_RUSTFLAGS",
            "PROFILE",
            "DEBUG",
            "OPT_LEVEL",
        ] {
            key.add(env::var_os(name).unwrap_or_default().as_encoded_bytes());
        }
        key
    }
    /// Resolve a generated-source tool through this recipe's immutable PATH.
    /// The caller must pin it in CMake and bind the path in its recipe identity.
    pub fn executable(&self, name: &str) -> Option<PathBuf> {
        self.environment.executable(name)
    }

    /// The owner's Git verification shares the exact native tool and environment.
    pub fn git_command(&self) -> Command {
        self.environment.native_command(&self.git)
    }

    fn common_identity(&self, recipe: &str) -> Identity {
        let mut key = self.environment.identity(recipe);
        key.add(include_bytes!("lib.rs"));
        key.add(include_bytes!("../../../vendor/cmake-rs/cmake/src/lib.rs"));
        #[cfg(target_os = "linux")]
        self.dispatch.record(&mut key);
        key.add(b"Unix Makefiles");
        key.add(match self.recipe {
            CmakeRecipe::CargoMappedDev => b"cargo-mapped-dev",
            CmakeRecipe::SphericalDev => b"spherical-cmake-mapped-dev",
        });
        key.add(self.make.as_os_str().as_encoded_bytes());
        key.add(self.git.as_os_str().as_encoded_bytes());
        key
    }

    /// Form a portable install key only for a declared recipe with the exact
    /// canonical Cargo remap layout. Owners bind the complete native inputs
    /// and qualify the artifact (including debug/source paths) before declaring
    /// that recipe. This does not rewrite arbitrary flags or dependency paths.
    pub fn portable_identity(&self, recipe: &str) -> Option<PortableInstall> {
        let workspace = PathBuf::from(env::var_os("MBX_WORKSPACE_ROOT")?);
        let cargo_build = self.environment.cargo_build_dir().to_owned();
        let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR")?);
        let out = PathBuf::from(env::var_os("OUT_DIR")?);
        let manifest_in_workspace = manifest.starts_with(&workspace);
        let out_in_cargo_build = out.starts_with(&cargo_build) && out != cargo_build;
        if !manifest_in_workspace || !out_in_cargo_build {
            return None;
        }
        if !self.environment.admits_portable_recipe(recipe) {
            return None;
        }
        let mut key = self.common_identity(recipe);
        if self.recipe == CmakeRecipe::CargoMappedDev {
            let remap = env::var_os("CARGO_TRIM_PATHS_REMAP")?;
            let maps = env::split_paths(&remap).collect::<Vec<_>>();
            let [source, build, rust] = maps.as_slice() else {
                return None;
            };
            let source = source.to_str()?.split_once('=')?;
            let build = build.to_str()?.split_once('=')?;
            let (rust, destination) = rust.to_str()?.split_once('=')?;
            if !workspace.is_absolute()
                || !cargo_build.is_absolute()
                || Path::new(source.0) != workspace
                || source.1 != "."
                || Path::new(build.0) != cargo_build
                || build.1 != "/cargo/build-dir"
                || !Path::new(rust).starts_with("/nix/store")
                || !rust.ends_with("/lib/rustlib/src/rust")
                || !destination.strip_prefix("/rustc/").is_some_and(|hash| {
                    hash.len() == 40 && hash.bytes().all(|b| b.is_ascii_hexdigit())
                })
            {
                return None;
            }
            key.add(b"workspace=.;cargo-build=/cargo/build-dir");
            key.add(rust.as_bytes());
            key.add(destination.as_bytes());
        } else {
            key.add(b"spherical-owned-source-and-binary-maps");
        }
        for name in ["CARGO_ENCODED_RUSTFLAGS", "PROFILE", "DEBUG", "OPT_LEVEL"] {
            key.add(env::var_os(name).unwrap_or_default().as_encoded_bytes());
        }
        Some(PortableInstall {
            identity: key,
            cargo_build: (self.recipe == CmakeRecipe::CargoMappedDev).then_some(cargo_build),
        })
    }
}

/// Give every object CMake compiles the canonical paths Cargo gives rustc.
///
/// Under `trim-paths`, Cargo hands build scripts the source and build
/// directory remaps it applies to rustc. C and C++ objects embed `__FILE__`
/// and debug paths just as Rust objects do, so with the same mapping the
/// archives two checkouts produce are identical, and the compiler cache can
/// share them.
pub fn configure_path_remapping(config: &mut cmake::Config) {
    if env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
        return;
    }
    if let Some(remap) = env::var_os("CARGO_TRIM_PATHS_REMAP") {
        for pair in env::split_paths(&remap).filter(|pair| !pair.as_os_str().is_empty()) {
            add_file_prefix_map(config, pair.display());
        }
    }
}

/// Reconfigure from the current compiler and native build inputs.
pub fn configure_fresh_build(config: &mut cmake::Config) {
    // cmake-rs records its CMake and compiler environment reads as build inputs.
    // Clear CMake's cache as well so a rerun uses the newly selected tools.
    config.configure_arg("--fresh");
}

pub fn add_file_prefix_map<M: std::fmt::Display>(config: &mut cmake::Config, mapping: M) {
    let flag = format!("-ffile-prefix-map={mapping}");
    config.cflag(&flag).cxxflag(&flag);
}

/// Apply the release flags the workspace declares through
/// `GOMETRY_RELEASE_CFLAGS` and `GOMETRY_RELEASE_CXXFLAGS`, unless the caller
/// set the ambient variables cmake-rs reads itself.
pub fn configure_release_native_flags(config: &mut cmake::Config) -> Result<(), Box<dyn Error>> {
    if let Some(flags) = release_native_flags("CFLAGS")?
        && env::var_os("CFLAGS").is_none()
        && !flags.is_empty()
    {
        config.cflag(&flags);
    }
    if let Some(flags) = release_native_flags("CXXFLAGS")?
        && env::var_os("CXXFLAGS").is_none()
        && !flags.is_empty()
    {
        config.cxxflag(&flags);
    }
    Ok(())
}

fn release_native_flags(name: &str) -> Result<Option<String>, Box<dyn Error>> {
    let declared_name = format!("GOMETRY_RELEASE_{name}");
    println!("cargo:rerun-if-env-changed={declared_name}");
    let target_suffix = env::var("TARGET").unwrap_or_default().replace('-', "_");
    let target_name = format!("{name}_{target_suffix}");
    let Some(declared) = env::var_os(&declared_name) else {
        return Ok(None);
    };
    let declared = declared.to_string_lossy().into_owned();
    for ambient_name in [name.to_owned(), target_name] {
        if let Some(ambient) = env::var_os(&ambient_name) {
            let ambient = ambient.to_string_lossy();
            if ambient != declared {
                return Err(format!(
                    "release native flags disagree: {declared_name}={declared:?}, \
                     {ambient_name}={ambient:?}"
                )
                .into());
            }
        }
    }
    Ok(Some(declared))
}
