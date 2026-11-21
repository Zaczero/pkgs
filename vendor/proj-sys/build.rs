#[cfg(not(feature = "nobuild"))]
#[path = "../../patches/proj/apply.rs"]
mod proj_patches;

#[cfg(not(feature = "nobuild"))]
use std::env;
#[cfg(not(feature = "nobuild"))]
use std::fs::{self, File};
#[cfg(not(feature = "nobuild"))]
use std::path::{Path, PathBuf};

#[cfg(not(feature = "nobuild"))]
use flate2::read::GzDecoder;
#[cfg(not(feature = "nobuild"))]
use gometry_native_install::{Environment, Identity, SourceState, watch_catalog, write_receipt};
#[cfg(not(feature = "nobuild"))]
use proj_patches::MINIMUM_PROJ_VERSION;
#[cfg(not(feature = "nobuild"))]
use tar::Archive;

#[cfg(not(feature = "nobuild"))]
const PROJ_ARCHIVE_SIZE: usize = 6_048_023;
#[cfg(not(feature = "nobuild"))]
const PROJ_ARCHIVE_FNV1A64: u64 = 0xCB0ADD31BCB48CC1;
#[cfg(not(feature = "nobuild"))]
const PROJ_SOURCE_OVERRIDES: [(&str, &str); 3] = [
    ("aea.cpp", "src/projections/aea.cpp"),
    ("merc.cpp", "src/projections/merc.cpp"),
    ("gometry_proj_context.cpp", "src/gometry_proj_context.cpp"),
];

#[cfg(feature = "nobuild")]
fn main() {} // Skip the build script on docs.rs

#[cfg(not(feature = "nobuild"))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=build.rs");
    let workspace_root = PathBuf::from(
        env::var_os("CARGO_MANIFEST_DIR").expect("Cargo provides CARGO_MANIFEST_DIR"),
    )
    .join("../..")
    .canonicalize()?;
    let proj_archive =
        workspace_root.join(format!("vendor/proj/proj-{MINIMUM_PROJ_VERSION}.tar.gz"));
    let patch_dir = workspace_root.join(format!("patches/proj/{MINIMUM_PROJ_VERSION}"));
    println!("cargo:rerun-if-changed={}", proj_archive.display());
    println!(
        "cargo:rerun-if-changed={}",
        workspace_root.join("patches/proj/apply.rs").display()
    );
    for &(source, _) in &PROJ_SOURCE_OVERRIDES {
        println!(
            "cargo:rerun-if-changed={}",
            patch_dir.join(source).display()
        );
    }
    let include_path = if cfg!(feature = "bundled_proj") {
        eprintln!("feature flags specified source build");
        build_from_source(&proj_archive, &patch_dir)?
    } else {
        pkg_config::Config::new()
            .atleast_version(MINIMUM_PROJ_VERSION)
            .probe("proj")
            .map(|pk| {
                eprintln!(
                    "found acceptable libproj already installed at: {:?}",
                    pk.link_paths
                );
                if cfg!(feature = "network") {
                    // Generally, system proj installations have been built with tiff support
                    // allowing for network grid interaction. If this proves to be untrue
                    // could we try to determine some kind of runtime check and fall back
                    // to building from source?
                    eprintln!(
                        "assuming existing system libproj installation has network (tiff) support"
                    );
                }
                if let Ok(val) = &env::var("_PROJ_SYS_TEST_EXPECT_BUILD_FROM_SRC")
                    && val != "0"
                {
                    panic!(
                        "for testing purposes: existing package was found, but should not have been"
                    );
                }

                // Tell cargo to tell rustc to link the system proj
                // shared library.
                for path in &pk.link_paths {
                    println!("cargo:rustc-link-search=native={}", path.display());
                }
                println!("cargo:rustc-link-lib=proj");

                pk.include_paths
                    .into_iter()
                    .next()
                    .expect("pkg-config reported a PROJ include directory")
            })
            .or_else(|err| {
                eprintln!("pkg-config unable to find existing libproj installation: {err}");
                build_from_source(&proj_archive, &patch_dir)
            })?
    };

    #[cfg(feature = "buildtime_bindgen")]
    generate_bindings(include_path)?;
    #[cfg(not(feature = "buildtime_bindgen"))]
    drop(include_path);

    Ok(())
}

#[cfg(feature = "buildtime_bindgen")]
fn generate_bindings(include_path: std::path::PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    // The bindgen::Builder is the main entry point
    // to bindgen, and lets you build up options for
    // the resulting bindings.
    // If you update the configuration here you also
    // need to update the corresponding bindgen command in
    // `gometry/AGENTS.md`
    let bindings = bindgen::Builder::default()
        .clang_arg(format!("-I{}", include_path.to_string_lossy()))
        .size_t_is_usize(true)
        .blocklist_type("max_align_t")
        // The input header we would like to generate
        // bindings for.
        .header("wrapper.h")
        // Finish the builder and generate the bindings.
        .generate()
        // Unwrap the Result and panic on failure.
        .expect("Unable to generate bindings");

    // Write the bindings to the $OUT_DIR/bindings.rs file.
    let out_path = PathBuf::from(env::var("OUT_DIR").unwrap());
    bindings.write_to_file(out_path.join("bindings.rs"))?;

    Ok(())
}

/// The actual upstream static-library selections consumed by bundled PROJ.
/// Keep configure inputs and emitted link paths together: an immutable PROJ
/// install must not substitute a separate copy of the dependency graph.
#[cfg(not(feature = "nobuild"))]
struct BundledInputs {
    sqlite_include: Option<PathBuf>,
    sqlite_archive: Option<PathBuf>,
    tiff: Option<TiffInputs>,
}

#[cfg(not(feature = "nobuild"))]
struct TiffInputs {
    include: PathBuf,
    archive: PathBuf,
    zlib_archive: PathBuf,
}

#[cfg(not(feature = "nobuild"))]
impl BundledInputs {
    fn from_cargo() -> Self {
        let sqlite_include = env::var_os("DEP_SQLITE3_INCLUDE").map(PathBuf::from);
        let sqlite_archive = env::var_os("DEP_SQLITE3_LIB_DIR").map(|dir| {
            let archive = if env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
                "sqlite3.lib"
            } else {
                "libsqlite3.a"
            };
            PathBuf::from(dir).join(archive)
        });
        let tiff = cfg!(feature = "tiff").then(|| TiffInputs {
            include: PathBuf::from(
                env::var_os("DEP_TIFF_INCLUDE").expect("bundled libtiff include path"),
            ),
            archive: PathBuf::from(
                env::var_os("DEP_TIFF_LIBRARY").expect("bundled libtiff archive path"),
            ),
            zlib_archive: PathBuf::from(
                env::var_os("DEP_TIFF_Z_LIBRARY").expect("bundled zlib archive path"),
            ),
        });
        Self {
            sqlite_include,
            sqlite_archive,
            tiff,
        }
    }

    fn record_native_inputs(&self, key: &mut Identity) -> std::io::Result<()> {
        let required = |path: Option<&Path>| {
            path.map(Path::to_owned)
                .ok_or_else(|| std::io::Error::other("missing bundled SQLite input"))
        };
        let include = required(self.sqlite_include.as_deref())?;
        key.add(b"sqlite include");
        key.tree(&include)?;
        key.file("sqlite archive", &required(self.sqlite_archive.as_deref())?)?;
        if let Some(tiff) = &self.tiff {
            key.add(b"tiff include");
            key.tree(&tiff.include)?;
            key.file("tiff archive", &tiff.archive)?;
            key.file("tiff zlib archive", &tiff.zlib_archive)?;
        } else {
            key.add(b"no tiff");
        }
        Ok(())
    }

    fn configure(&self, config: &mut cmake::Config) {
        // Unbundled SQLite may be discovered by CMake. When bundled SQLite
        // advertises its metadata, configure against that very archive.
        if let Some(include) = &self.sqlite_include {
            config.define("SQLite3_INCLUDE_DIR", include);
        }
        if let Some(archive) = &self.sqlite_archive {
            config.define("SQLite3_LIBRARY", archive);
        }
        if let Some(tiff) = &self.tiff {
            eprintln!("enabling statically linked tiff support");
            config.define("ENABLE_TIFF", "ON");
            config.define("TIFF_INCLUDE_DIR", &tiff.include);
            config.define("TIFF_LIBRARY", &tiff.archive);
        } else {
            eprintln!("disabling tiff support");
            config.define("ENABLE_TIFF", "OFF");
        }
    }

    fn emit_tiff_link_metadata(&self) {
        if let Some(tiff) = &self.tiff {
            println!(
                "cargo:rustc-link-search=native={}",
                tiff.archive
                    .parent()
                    .expect("libtiff archive directory")
                    .display()
            );
            println!("cargo:rustc-link-lib=static=tiff");
            println!(
                "cargo:rustc-link-search=native={}",
                tiff.zlib_archive
                    .parent()
                    .expect("zlib archive directory")
                    .display()
            );
            println!("cargo:rustc-link-lib=static=z");
        }
    }
}

/// Completeness contract for the private static installation. Runtime data
/// required by Gometry is embedded in libproj; it is not a second catalog input.
#[cfg(not(feature = "nobuild"))]
const PROJ_HEADERS: &[&str] = &[
    "geodesic.h",
    "proj.h",
    "proj_experimental.h",
    "proj_constants.h",
    "proj_symbol_rename.h",
    "projapps_lib.h",
    "proj/util.hpp",
    "proj/metadata.hpp",
    "proj/common.hpp",
    "proj/coordinates.hpp",
    "proj/crs.hpp",
    "proj/datum.hpp",
    "proj/coordinatesystem.hpp",
    "proj/coordinateoperation.hpp",
    "proj/io.hpp",
    "proj/nn.hpp",
];

#[cfg(not(feature = "nobuild"))]
fn record_proj_recipe(key: &mut Identity, archive: &Path, patches: &Path) -> std::io::Result<()> {
    key.add(include_bytes!("Cargo.toml"));
    key.add(include_bytes!("build.rs"));
    key.add(include_bytes!("../../patches/proj/apply.rs"));
    key.file("proj source archive", archive)?;
    key.tree(patches)
}

#[cfg(not(feature = "nobuild"))]
fn proj_portable_identity(
    policy: &cmake_flags::ManagedCmake,
    dependencies: &BundledInputs,
    content: &str,
    sqlite_program: &Path,
) -> Option<String> {
    if !cfg!(feature = "bundled_proj") {
        return None;
    }
    let mut key = policy.portable_identity("proj")?;
    key.dependency_path("sqlite database generator", sqlite_program)?;
    key.dependency_path("sqlite include", dependencies.sqlite_include.as_deref()?)?;
    key.dependency_path("sqlite archive", dependencies.sqlite_archive.as_deref()?)?;
    if let Some(tiff) = &dependencies.tiff {
        key.dependency_path("tiff include", &tiff.include)?;
        key.dependency_path("tiff archive", &tiff.archive)?;
        key.dependency_path("tiff zlib archive", &tiff.zlib_archive)?;
    }
    key.identity().add(content.as_bytes());
    Some(key.finish())
}

#[cfg(not(feature = "nobuild"))]
fn emit_proj_link(libdir: &Path, name: &str, dependencies: &BundledInputs) {
    println!("cargo:rustc-link-search=native={}", libdir.display());
    println!("cargo:rustc-link-lib=static={name}");
    dependencies.emit_tiff_link_metadata();
}

// returns the path of "include" for the built proj
#[cfg(not(feature = "nobuild"))]
fn build_from_source(
    archive_path: &Path,
    patch_dir: &Path,
) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
    eprintln!("building libproj from source");
    println!("cargo:rustc-cfg=bundled_build");
    if let Ok(val) = &env::var("_PROJ_SYS_TEST_EXPECT_BUILD_FROM_SRC")
        && val == "0"
    {
        panic!("for testing purposes: package was building from source but should not have been");
    }

    let out_path = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo provides OUT_DIR"));
    let receipt = out_path.join("gometry-native-identity");
    watch_catalog();
    gometry_native_install::invalidate_receipt(&receipt)?;
    let dependencies = BundledInputs::from_cargo();
    let managed = cmake_flags::ManagedCmake::discover_for(&[
        "CARGO_FEATURE_BUNDLED_PROJ",
        "CARGO_FEATURE_TIFF",
        "DEP_SQLITE3_INCLUDE",
        "DEP_SQLITE3_LIB_DIR",
        "DEP_SQLITE3_PREBUILT_IDENTITY",
        "DEP_TIFF_INCLUDE",
        "DEP_TIFF_LIBRARY",
        "DEP_TIFF_PREBUILT_IDENTITY",
        "DEP_TIFF_ROOT",
        "DEP_TIFF_Z_LIBRARY",
    ]);
    // CMake uses the CLI to generate proj.db; its inputs differ from the
    // SQLite archive that PROJ and rustc link. Pin both independently.
    let managed = managed.and_then(|policy| {
        let sqlite_program = policy.executable("sqlite3")?;
        Some((policy, sqlite_program))
    });
    verify_pinned_proj_archive(archive_path)?;
    let content = managed.as_ref().and_then(|_| {
        let mut key = Identity::new("proj-recipe-content");
        record_proj_recipe(&mut key, archive_path, patch_dir).ok()?;
        dependencies.record_native_inputs(&mut key).ok()?;
        Some(key.finish())
    });
    let install_identity = managed.as_ref().and_then(|(policy, sqlite_program)| {
        proj_portable_identity(policy, &dependencies, content.as_deref()?, sqlite_program)
    });
    if let Some(identity) = &install_identity
        && let Some(root) = Environment::select("proj", identity)
    {
        let include = root.join("include");
        let libdir = root.join("lib");
        if libdir.join("libproj.a").is_file()
            && root.join("COPYING").is_file()
            && PROJ_HEADERS.iter().all(|name| include.join(name).is_file())
        {
            println!("cargo:prebuilt_identity={}", identity.trim_end());
            emit_proj_link(&libdir, "proj", &dependencies);
            return Ok(include);
        }
        println!("cargo:warning=Gometry PROJ install is incomplete; rebuilding bundled PROJ");
    }
    let state_identity = managed.as_ref().and_then(|(policy, sqlite_program)| {
        let mut identity = policy.source_identity("proj-source-state");
        identity.add(sqlite_program.as_os_str().as_encoded_bytes());
        identity.add(content.as_deref()?.as_bytes());
        for path in dependencies
            .sqlite_include
            .iter()
            .chain(dependencies.sqlite_archive.iter())
        {
            identity.add(path.as_os_str().as_encoded_bytes());
        }
        if let Some(tiff) = &dependencies.tiff {
            for path in [&tiff.include, &tiff.archive, &tiff.zlib_archive] {
                identity.add(path.as_os_str().as_encoded_bytes());
            }
        }
        Some(identity.finish())
    });
    let owned = SourceState::prepare(&out_path, state_identity.as_deref())?;
    let source_root = owned.root().join("PROJSRC/proj");
    let source_dir = source_root.join(format!("proj-{MINIMUM_PROJ_VERSION}"));
    if !owned.is_compatible() {
        let tar_gz = File::open(archive_path)?;
        let tar = GzDecoder::new(tar_gz);
        let mut archive = Archive::new(tar);
        archive.unpack(&source_root)?;
        for &(source, destination) in &PROJ_SOURCE_OVERRIDES {
            let patch_path = patch_dir.join(source);
            if !patch_path.is_file() {
                return Err(format!(
                    "bundled PROJ {MINIMUM_PROJ_VERSION} requires a reviewed source override at {}",
                    patch_path.display()
                )
                .into());
            }
            fs::copy(patch_path, source_dir.join(destination))?;
        }
        proj_patches::apply_pinned_semantic_patches(&source_dir)?;
        let source_list = source_dir.join("src/lib_proj.cmake");
        let source_list_contents = fs::read_to_string(&source_list)?;
        let source_list_marker = "  ctx.cpp\n";
        let source_list_replacement = "  ctx.cpp\n  gometry_proj_context.cpp\n";
        if source_list_contents.matches(source_list_marker).count() != 1 {
            return Err(format!(
                "bundled PROJ {MINIMUM_PROJ_VERSION} source list has an unexpected ctx.cpp entry"
            )
            .into());
        }
        fs::write(
            source_list,
            source_list_contents.replacen(source_list_marker, source_list_replacement, 1),
        )?;
    }
    let mut config = cmake::Config::new(&source_dir);
    config.out_dir(owned.root());
    if let Some((policy, sqlite_program)) = &managed {
        eprintln!("Gometry PROJ native recipe: managed source");
        policy.configure(&mut config);
        config.define("EXE_SQLITE3", sqlite_program);
    } else {
        eprintln!("Gometry PROJ native recipe: stock source");
    }
    if owned.is_compatible() {
        config.always_configure(false);
    } else {
        eprintln!("Gometry PROJ native state: fresh owned source/build/install");
        cmake_flags::configure_fresh_build(&mut config);
    }
    config.define("BUILD_SHARED_LIBS", "OFF");
    config.define("BUILD_TESTING", "OFF");
    config.define("BUILD_CCT", "OFF");
    config.define("BUILD_CS2CS", "OFF");
    config.define("BUILD_GEOD", "OFF");
    config.define("BUILD_GIE", "OFF");
    config.define("BUILD_PROJ", "OFF");
    config.define("BUILD_PROJINFO", "OFF");
    config.define("BUILD_PROJSYNC", "OFF");
    config.define("ENABLE_CURL", "OFF");
    // CMake invokes the native compilers itself, so pass Cargo's canonical
    // source/build remaps through to the C and C++ objects it produces.
    configure_path_remapping(&mut config, dependencies.sqlite_include.as_deref());
    // The static build embeds PROJ's resources. Do not retain the temporary
    // install prefix as a dead filesystem fallback in the extension.
    config.define("EMBED_PROJ_DATA_PATH", "OFF");

    dependencies.configure(&mut config);

    if cfg!(target_env = "msvc") {
        // rust links the release MVSC runtime
        // also for debug builds. If we let
        // cmake choose debug/release builds
        // based on the underlying cargo build
        // version that results in linker errors
        config.profile("Release");
    }
    cmake_flags::configure_release_native_flags(&mut config)?;

    let proj = config.build();
    // GNUInstallDirs selects the target's archive directory (for example lib,
    // lib64, or a multiarch path). Use this install's manifest, not a probe
    // of stale files or build-tree copies from earlier configurations.
    let manifest = fs::read_to_string(proj.join("build/install_manifest.txt"))?;
    let (archive, name) = manifest
        .lines()
        .map(Path::new)
        .find_map(|path| match path.file_name()?.to_str()? {
            "libproj.a" | "proj.lib" => Some((path, "proj")),
            "proj_d.lib" => Some((path, "proj_d")),
            _ => None,
        })
        .ok_or("bundled PROJ install manifest contains no static PROJ archive")?;
    let libdir = archive.parent().ok_or("missing PROJ archive directory")?;
    let include = proj.join("include");
    if let Some(identity) = &install_identity {
        let license = source_dir.join("COPYING");
        let headers = PROJ_HEADERS
            .iter()
            .map(|name| (format!("include/{name}"), include.join(name)));
        let headers: Vec<_> = headers.collect();
        let mut files = vec![("lib/libproj.a", archive), ("COPYING", license.as_path())];
        files.extend(
            headers
                .iter()
                .map(|(name, path)| (name.as_str(), path.as_path())),
        );
        write_receipt(&receipt, identity, &files)?;
    }
    owned.finish()?;
    emit_proj_link(libdir, name, &dependencies);
    Ok(include)
}

#[cfg(not(feature = "nobuild"))]
fn verify_pinned_proj_archive(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let bytes = fs::read(path)?;
    if bytes.len() != PROJ_ARCHIVE_SIZE {
        return Err(format!(
            "bundled PROJ {MINIMUM_PROJ_VERSION} archive size changed: expected {}, got {}",
            PROJ_ARCHIVE_SIZE,
            bytes.len()
        )
        .into());
    }
    let hash = bytes.iter().fold(0xCBF29CE484222325_u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100000001B3)
    });
    if hash != PROJ_ARCHIVE_FNV1A64 {
        return Err(format!(
            "bundled PROJ {MINIMUM_PROJ_VERSION} archive hash changed: expected {PROJ_ARCHIVE_FNV1A64:016x}, got {hash:016x}"
        )
        .into());
    }
    Ok(())
}

#[cfg(not(feature = "nobuild"))]
fn configure_path_remapping(config: &mut cmake::Config, sqlite_include: Option<&Path>) {
    cmake_flags::configure_path_remapping(config);
    if env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
        return;
    }
    if let Some(sqlite_include) = sqlite_include {
        cmake_flags::add_file_prefix_map(
            config,
            format!("{}=/cargo/libsqlite3", sqlite_include.display()),
        );
    }
}
