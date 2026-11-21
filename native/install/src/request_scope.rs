//! Out-of-band freshness and authorization for one worker's native recipe.
//!
//! Cargo and mbx can both skip this build script. The watch on the stable
//! selection file makes a previous managed result stale without the worker
//! selection, even if a copied Cargo `[env]` repeats the old request string.
//! The worker record supplies checkout-specific roots only when actually read.

use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::{env, fs};

pub(super) const REQUEST: &str = "GOMETRY_NATIVE_REQUEST";
const WORKER_SCOPE: &str = "/tmp/gometry-native-v1";

pub(super) struct RequestScope {
    /// Cargo's final artifact directory, whose implicit dev loader prefix is checked.
    pub target: PathBuf,
    /// Cargo's separately selected intermediate build directory.
    pub build: PathBuf,
    /// The immutable CMake executable selected before mbx rewrites tool dispatch.
    pub cmake: Option<PathBuf>,
    /// Whether ordinary native inputs are replaced by the sealed child recipe.
    pub ordinary: bool,
    /// Ordinary shell output proved by the request provider, if present.
    pub shell_out: Option<PathBuf>,
}

impl RequestScope {
    /// Report the input that distinguishes stock and managed results to both caches.
    pub(super) fn discover() -> Option<Self> {
        println!("cargo:rerun-if-env-changed={REQUEST}");
        let request = env::var(REQUEST).ok()?;
        if request.len() != 64 || !request.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        let remote = Path::new(WORKER_SCOPE).join(&request);
        #[cfg(target_os = "linux")]
        let local = {
            use std::os::unix::fs::MetadataExt as _;
            let uid = fs::metadata("/proc/self").ok()?.uid();
            PathBuf::from(format!("/run/user/{uid}/gometry-native-v1")).join(&request)
        };
        let directories = [
            #[cfg(target_os = "linux")]
            local,
            remote,
        ];
        let scope = directories.into_iter().find_map(|directory| {
            let selection = directory.join("selected");
            let scope = Self::read(&directory, &selection, &request)?;
            println!("cargo:rerun-if-changed={}", selection.display());
            Some(scope)
        });
        if scope.is_none() {
            // A nonprovider request that copied a managed stamp must not
            // publish under that stamp, or become Fresh when the worker is
            // selected again. The Cargo manifest is a file, never a directory.
            println!("cargo:rerun-if-changed=Cargo.toml/gometry-reserved-request");
        }
        scope
    }

    /// Track wrapper and loader controls that stock recipes can observe even
    /// though cc-rs and CMake do not declare the enclosing Nix environment.
    pub(super) fn watch_stock_inputs() {
        for name in [
            "LIBRARY_PATH",
            "CMAKE_PREFIX_PATH",
            "CMAKE_INCLUDE_PATH",
            "CMAKE_LIBRARY_PATH",
            "LD_AUDIT",
            "LD_LIBRARY_PATH",
            "LD_PRELOAD",
            "NIX_CFLAGS_COMPILE",
            "NIX_ENFORCE_NO_NATIVE",
            "NIX_ENFORCE_PURITY",
            "NIX_HARDENING_ENABLE",
            "NIX_LDFLAGS",
            "NIX_LD_LIBRARY_PATH",
        ] {
            println!("cargo:rerun-if-env-changed={name}");
        }
    }

    fn read(directory: &Path, selection: &Path, request: &str) -> Option<Self> {
        if read_record(selection, 64)? != request {
            return None;
        }
        let record = read_record(&directory.join("scope"), 16 * 1024)?;
        let mut fields = record.split('\0');
        let issuer = fields.next()?.parse().ok()?;
        let target = PathBuf::from(fields.next()?);
        let build = PathBuf::from(fields.next()?);
        let cmake = match fields.next()? {
            "" => None,
            path => Some(PathBuf::from(path)),
        };
        let ordinary = match fields.next()? {
            "0" => false,
            "1" => true,
            _ => return None,
        };
        let shell_out = match fields.next()? {
            "" => None,
            path => Some(PathBuf::from(path)),
        };
        if fields.next().is_some()
            || !target.is_absolute()
            || !build.is_absolute()
            || cmake
                .as_ref()
                .is_some_and(|path| !path.starts_with("/nix/store"))
        {
            return None;
        }
        directly_selected_cargo(issuer).then_some(Self {
            target,
            build,
            cmake,
            ordinary,
            shell_out,
        })
    }
}

fn read_record(path: &Path, limit: usize) -> Option<String> {
    let metadata = fs::symlink_metadata(path).ok()?;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return None;
    }
    let file = fs::File::open(path).ok()?;
    let mut record = String::new();
    file.take(limit.saturating_add(1) as u64)
        .read_to_string(&mut record)
        .ok()?;
    (record.len() <= limit).then_some(record)
}

/// A raw Cargo subprocess of a build script is not the selected Cargo job.
/// This check is only necessary for a managed worker record; on other hosts or
/// an unrecognized process chain, leave native compilation in stock mode.
fn directly_selected_cargo(issuer: u32) -> bool {
    fn parent(pid: u32) -> Option<u32> {
        fs::read_to_string(format!("/proc/{pid}/status"))
            .ok()?
            .lines()
            .find_map(|line| line.strip_prefix("PPid:"))?
            .trim()
            .parse()
            .ok()
    }

    let Some(cargo) = env::var_os("CARGO").and_then(|path| fs::canonicalize(path).ok()) else {
        return false;
    };
    let mut pid = std::process::id();
    while let Some(ancestor) = parent(pid).filter(|p| *p != 0 && *p != issuer) {
        if fs::read_link(format!("/proc/{ancestor}/exe")).as_ref().ok() == Some(&cargo) {
            return parent(ancestor) == Some(issuer);
        }
        pid = ancestor;
    }
    false
}
