//! Build pinned libtiff and export the static-library graph used by bundled PROJ.

use std::collections::BTreeSet;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs, io};

use cmake_flags::ManagedCmake;
use gometry_native_install::{Environment, Identity, SourceState, watch_catalog, write_receipt};

const LIBTIFF_VERSION: &str = "4.7.2";
const LIBTIFF_COMMIT: &str = "d01a94be176f5f6a87f7ee1c0b32e65416aa2b4d";
const PUBLIC_HEADERS: [&str; 4] = ["tiffio.h", "tiff.h", "tiffconf.h", "tiffvers.h"];
const ZLIB_ROOT: &str = "DEP_Z_ROOT";
const ZLIB_INCLUDE: &str = "DEP_Z_INCLUDE";
const CATALOG_COMPONENT: &str = "tiff";
const CATALOG_ARCHIVE: &str = "lib/libtiff.a";
const CATALOG_NOTICE: &str = "LICENSE.libtiff";

type BuildResult<T = ()> = Result<T, Box<dyn Error>>;

fn main() -> BuildResult {
    let manifest_dir = PathBuf::from(
        env::var_os("CARGO_MANIFEST_DIR").expect("Cargo provides CARGO_MANIFEST_DIR"),
    );
    let workspace_root = manifest_dir
        .ancestors()
        .nth(2)
        .ok_or("libtiff crate is not under the workspace's native directory")?;
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo provides OUT_DIR"));
    let libtiff = workspace_root.join("vendor/libtiff/source");
    let pin = workspace_root.join("vendor/libtiff/libtiff.pin");
    let license = libtiff.join("LICENSE.md");
    let receipt = out_dir.join("gometry-native-identity");
    println!("cargo:rerun-if-changed={}", libtiff.display());
    println!("cargo:rerun-if-changed={}", pin.display());
    watch_catalog();
    gometry_native_install::invalidate_receipt(&receipt)?;

    let msvc = env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc");
    let zlib = Zlib::from_cargo(msvc)?;
    let managed = ManagedCmake::discover_for(&[ZLIB_ROOT, ZLIB_INCLUDE])
        .filter(|_| zlib.agrees_with_cargo_include());
    verify_pinned_source(&libtiff, &pin, managed.as_ref())?;
    let mut config = configure(&libtiff, &zlib)?;

    let mut install_identity = None;
    let mut state_identity = None;
    if let Some(policy) = &managed
        && let Ok(content) = input_identity(&libtiff, &pin, &license, &zlib)
    {
        let mut key = policy.source_identity("tiff-source-state");
        key.add(content.as_bytes());
        for path in [&libtiff, &zlib.root] {
            key.add(path.as_os_str().as_encoded_bytes());
        }
        state_identity = Some(key.finish());

        install_identity = portable_identity(policy, &zlib, &content);
        if let Some(identity) = &install_identity
            && let Some(root) = Environment::select(CATALOG_COMPONENT, identity)
        {
            if let Some(install) = TiffInstall::from_catalog(&root) {
                println!("cargo:root={}", root.display());
                println!("cargo:prebuilt_identity={}", identity.trim_end());
                install.emit(&zlib.library);
                return Ok(());
            }
            println!(
                "cargo:warning=Gometry TIFF install is incomplete; rebuilding bundled libtiff"
            );
        }
    }

    let owned = SourceState::prepare(&out_dir, state_identity.as_deref())?;
    config.out_dir(owned.root());
    if let Some(policy) = &managed {
        eprintln!("Gometry TIFF native recipe: managed source");
        policy.configure(&mut config);
    } else {
        eprintln!("Gometry TIFF native recipe: stock source");
    }
    if owned.is_compatible() {
        config.always_configure(false);
    } else {
        eprintln!("Gometry TIFF native state: fresh owned build/install");
        cmake_flags::configure_fresh_build(&mut config);
    }
    let archive_name = if msvc { "tiff.lib" } else { "libtiff.a" };
    let install = TiffInstall::from_manifest(&config.build(), archive_name)?;
    if let Some(identity) = install_identity {
        install.write_receipt(&receipt, &identity, &license)?;
    }
    owned.finish()?;
    install.emit(&zlib.library);
    Ok(())
}

/// The actual stock zlib installation chosen by the upstream Cargo unit.
struct Zlib {
    root: PathBuf,
    include: PathBuf,
    library: PathBuf,
}

impl Zlib {
    fn from_cargo(msvc: bool) -> BuildResult<Self> {
        let root = PathBuf::from(
            env::var_os(ZLIB_ROOT).ok_or("libz-sys must provide its bundled zlib root")?,
        );
        let include = root.join("include");
        let library = root.join(if msvc { "lib/z.lib" } else { "lib/libz.a" });
        for path in [&include, &library] {
            println!("cargo:rerun-if-changed={}", path.display());
        }
        for file in [
            include.join("zlib.h"),
            include.join("zconf.h"),
            library.clone(),
        ] {
            if !file.is_file() {
                return Err(format!("libz-sys did not install {}", file.display()).into());
            }
        }
        Ok(Self {
            root,
            include,
            library,
        })
    }

    /// The stock provider declares the same include directory under both keys.
    fn agrees_with_cargo_include(&self) -> bool {
        env::var_os(ZLIB_INCLUDE).is_some_and(|path| Path::new(&path) == self.include)
    }
}

/// Configure the same TIFF targets and zlib files in every source mode.
fn configure(source: &Path, zlib: &Zlib) -> BuildResult<cmake::Config> {
    let mut config = cmake::Config::new(source);
    config
        .profile("Release")
        .define("BUILD_SHARED_LIBS", "OFF")
        .define("CMAKE_POSITION_INDEPENDENT_CODE", "ON")
        .define("tiff-tools", "OFF")
        .define("tiff-tests", "OFF")
        .define("tiff-contrib", "OFF")
        .define("tiff-docs", "OFF")
        .define("tiff-deprecated", "OFF")
        .define("tiff-cxx", "OFF")
        .define("zlib", "ON")
        .define("deflate", "OFF")
        .define("jpeg", "OFF")
        .define("jbig", "OFF")
        .define("lerc", "OFF")
        .define("lzma", "OFF")
        .define("zstd", "OFF")
        .define("webp", "OFF")
        .define("ZLIB_ROOT", &zlib.root)
        .define("ZLIB_LIBRARY", &zlib.library)
        .define("ZLIB_INCLUDE_DIR", &zlib.include);
    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        config.define("CMAKE_REQUIRED_LIBRARIES", "m");
    }
    cmake_flags::configure_path_remapping(&mut config);
    cmake_flags::configure_release_native_flags(&mut config)?;
    Ok(config)
}

/// Bind build inputs shared by owned mutable state and the immutable recipe.
fn input_identity(source: &Path, pin: &Path, license: &Path, zlib: &Zlib) -> io::Result<String> {
    let mut key = Identity::new("tiff-inputs");
    key.add(include_bytes!("build.rs"));
    key.add(include_bytes!("Cargo.toml"));
    key.file("libtiff.pin", pin)?;
    key.file("upstream license", license)?;
    for name in [
        "CMakeLists.txt",
        "configure.ac",
        "VERSION",
        "RELEASE-DATE",
        "libtiff-4.pc.in",
        "placeholder.h",
        "build/CMakeLists.txt",
    ] {
        key.file(name, &source.join(name))?;
    }
    for tree in ["cmake", "libtiff", "port"] {
        key.add(tree.as_bytes());
        key.tree(&source.join(tree))?;
    }
    key.file("stock zlib archive", &zlib.library)?;
    key.add(b"stock zlib include tree");
    key.tree(&zlib.include)?;
    Ok(key.finish())
}

/// Admit only the canonical mapped Cargo-output layout for the zlib headers.
fn portable_identity(policy: &ManagedCmake, zlib: &Zlib, content: &str) -> Option<String> {
    let mut key = policy.portable_identity(CATALOG_COMPONENT)?;
    key.identity().add(content.as_bytes());
    key.dependency_path("stock zlib root", &zlib.root)?;
    key.dependency_path("stock zlib include", &zlib.include)?;
    key.dependency_path("stock zlib archive", &zlib.library)?;
    Some(key.finish())
}

/// One installed libtiff archive and its matching public headers.
struct TiffInstall {
    include: PathBuf,
    library: PathBuf,
}

impl TiffInstall {
    /// Verify the normalized immutable layout before emitting Cargo metadata.
    fn from_catalog(root: &Path) -> Option<Self> {
        let include = root.join("include");
        let library = root.join(CATALOG_ARCHIVE);
        (library.is_file()
            && root.join(CATALOG_NOTICE).is_file()
            && PUBLIC_HEADERS
                .iter()
                .all(|name| include.join(name).is_file()))
        .then_some(Self { include, library })
    }

    /// Resolve this CMake invocation's outputs, not leftovers in the prefix.
    fn from_manifest(prefix: &Path, archive_name: &str) -> BuildResult<Self> {
        let manifest_path = prefix.join("build/install_manifest.txt");
        let manifest = fs::read_to_string(&manifest_path)
            .map_err(|error| format!("cannot read {}: {error}", manifest_path.display()))?;
        let installed: BTreeSet<_> = manifest.lines().map(Path::new).collect();
        let unique_file = |name: &str| -> BuildResult<&Path> {
            let mut paths = installed
                .iter()
                .copied()
                .filter(|path| path.file_name().is_some_and(|file| file == name));
            if let Some(path) = paths.next()
                && paths.next().is_none()
                && path.is_absolute()
                && path.is_file()
            {
                return Ok(path);
            }
            Err(format!(
                "{} does not identify one installed {name}",
                manifest_path.display()
            )
            .into())
        };
        let include = unique_file(PUBLIC_HEADERS[0])?
            .parent()
            .expect("absolute header path has a directory");
        for name in PUBLIC_HEADERS {
            let header = include.join(name);
            if !installed.contains(header.as_path()) || !header.is_file() {
                return Err(
                    format!("libtiff did not install public header {}", header.display()).into(),
                );
            }
        }
        Ok(Self {
            include: include.to_owned(),
            library: unique_file(archive_name)?.to_owned(),
        })
    }

    /// Export the TIFF install and the actual bundled zlib selected for it.
    fn emit(&self, zlib_library: &Path) {
        let lib_dir = self.library.parent().expect("archive has a directory");
        println!("cargo:rustc-link-search=native={}", lib_dir.display());
        println!("cargo:rustc-link-lib=static=tiff");
        println!("cargo:include={}", self.include.display());
        println!("cargo:library={}", self.library.display());
        println!("cargo:z_library={}", zlib_library.display());
    }

    /// Certify actual manifest outputs; the producer stages only these files.
    fn write_receipt(&self, receipt: &Path, identity: &str, license: &Path) -> io::Result<()> {
        let headers =
            PUBLIC_HEADERS.map(|name| (format!("include/{name}"), self.include.join(name)));
        let mut files = vec![
            (CATALOG_ARCHIVE, self.library.as_path()),
            (CATALOG_NOTICE, license),
        ];
        files.extend(
            headers
                .iter()
                .map(|(name, path)| (name.as_str(), path.as_path())),
        );
        write_receipt(receipt, identity, &files)
    }
}

fn verify_pinned_source(
    source: &Path,
    pin_path: &Path,
    managed: Option<&ManagedCmake>,
) -> BuildResult {
    let cmake = source.join("CMakeLists.txt");
    let version = source.join("VERSION");
    let hint = "run `git submodule update --init vendor/libtiff/source`";
    if !cmake.is_file() || !version.is_file() {
        return Err(format!(
            "libtiff source is not initialized (missing CMakeLists.txt or VERSION); {hint}"
        )
        .into());
    }
    let expected_pin = format!(
        "url = https://gitlab.com/libtiff/libtiff.git\ncommit = {LIBTIFF_COMMIT}\ntag = v{LIBTIFF_VERSION}\nversion = {LIBTIFF_VERSION}\n"
    );
    let pin = fs::read_to_string(pin_path)
        .map_err(|error| format!("cannot read libtiff.pin: {error}"))?;
    if pin != expected_pin {
        return Err("libtiff.pin does not describe the pinned libtiff source".into());
    }
    let actual_version = fs::read_to_string(version)
        .map_err(|error| format!("cannot read libtiff VERSION: {error}"))?;
    if actual_version.trim() != LIBTIFF_VERSION {
        return Err(format!(
            "unsupported libtiff VERSION {:?}; expected {LIBTIFF_VERSION}",
            actual_version.trim()
        )
        .into());
    }
    let cmake_text = fs::read_to_string(cmake)
        .map_err(|error| format!("cannot read libtiff CMakeLists.txt: {error}"))?;
    if !cmake_text.contains("add_subdirectory(build)") {
        return Err(
            format!("libtiff CMakeLists.txt is not the unmodified upstream build; {hint}").into(),
        );
    }
    if !source.join(".git").exists() {
        return Ok(());
    }
    let git = |args: &[&str]| {
        managed
            .map_or_else(|| Command::new("git"), ManagedCmake::git_command)
            .arg("-C")
            .arg(source)
            .args(args)
            .output()
            .map_err(|error| format!("cannot inspect libtiff submodule: {error}"))
    };
    let head = git(&["rev-parse", "HEAD"])?;
    if !head.status.success() || String::from_utf8_lossy(&head.stdout).trim() != LIBTIFF_COMMIT {
        return Err(format!("libtiff submodule is not pinned to {LIBTIFF_COMMIT}").into());
    }
    if !git(&["diff", "--exit-code"])?.status.success()
        || !git(&["diff", "--cached", "--exit-code"])?.status.success()
    {
        return Err(
            "libtiff submodule has tracked changes; restore the pinned upstream tree".into(),
        );
    }
    let status = git(&["status", "--porcelain", "--untracked-files=all"])?;
    if !status.status.success() || !status.stdout.is_empty() {
        return Err(
            "libtiff submodule has untracked files; restore the pinned upstream tree".into(),
        );
    }
    Ok(())
}
