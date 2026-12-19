//! Where a linker tool comes from: an explicit path, an environment override,
//! or `PATH`.

use std::cell::LazyCell;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use crate::{LinkError, ToolSearchSource};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ToolResolution {
    Explicit(PathBuf),
    Resolved(PathBuf),
    Missing {
        tool: String,
        searched: Vec<PathBuf>,
        source: ToolSearchSource,
    },
    InspectionFailed {
        path: PathBuf,
        error: LinkError,
    },
}

/// Look up LLVM tools for one linker selection. Only query llvm-config if a
/// bare tool is missing, and share each version's answer across the tools.
pub(crate) fn llvm_discovery(
    path: &[PathBuf],
) -> impl FnMut(&str, &'static str, Option<OsString>) -> ToolResolution {
    // Linkers consume object files, not the libLLVM API: keep 18 and 19
    // available even though the shared library loader needs LLVM 20+.
    let bindirs = ["-23", "-22", "-21", "-20", "-19", "-18", ""]
        .map(|suffix| (suffix, LazyCell::new(move || llvm_bindir(path, suffix))));
    move |tool, variable, explicit| {
        if explicit.is_some() {
            return ToolResolution::discover(tool, variable, explicit, path);
        }
        let bare = path.iter().map(|dir| dir.join(tool));
        let fallbacks = bindirs.iter().flat_map(|(suffix, bindir)| {
            // Bare tools were checked first; bare llvm-config comes last.
            let name = format!("{tool}{suffix}");
            let versioned = if suffix.is_empty() { &[][..] } else { path };
            versioned.iter().map(move |dir| dir.join(&name)).chain(
                std::iter::once_with(move || bindir.as_ref().map(|dir| dir.join(tool))).flatten(),
            )
        });
        ToolResolution::search(tool, ToolSearchSource::Host, bare.chain(fallbacks))
    }
}

fn llvm_bindir(path: &[PathBuf], suffix: &str) -> Option<PathBuf> {
    let name = format!("llvm-config{suffix}");
    let config = ToolResolution::discover(&name, "PATH", None, path)
        .resolve()
        .ok()?;
    // Never let Command search the process PATH instead of the captured one.
    let output = std::process::Command::new(std::path::absolute(config).ok()?)
        .arg("--bindir")
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let directory = bindir_path(&output.stdout)?;
    directory.is_absolute().then_some(directory)
}

#[cfg(unix)]
fn bindir_path(bytes: &[u8]) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    let bytes = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    Some(PathBuf::from(OsString::from_vec(bytes.to_vec())))
}

#[cfg(windows)]
fn bindir_path(bytes: &[u8]) -> Option<PathBuf> {
    // LLVM emits its Windows paths as UTF-8. Invalid tool output is not a
    // candidate path, and trailing spaces are path data, not line delimiters.
    let bytes = bytes
        .strip_suffix(b"\r\n")
        .or_else(|| bytes.strip_suffix(b"\n"))
        .unwrap_or(bytes);
    std::str::from_utf8(bytes).ok().map(PathBuf::from)
}

#[cfg(unix)]
fn executable_candidates(path: PathBuf) -> [PathBuf; 1] {
    [path]
}

#[cfg(windows)]
fn executable_candidates(path: PathBuf) -> impl Iterator<Item = PathBuf> {
    let has_executable_suffix = path
        .extension()
        .and_then(std::ffi::OsStr::to_str)
        .is_some_and(|ext| {
            ["exe", "com", "cmd", "bat"]
                .iter()
                .any(|suffix| ext.eq_ignore_ascii_case(suffix))
        });
    let exe = (!has_executable_suffix).then(|| {
        let mut executable = path.as_os_str().to_os_string();
        executable.push(".exe");
        PathBuf::from(executable)
    });
    exe.into_iter().chain(std::iter::once(path))
}

impl ToolResolution {
    /// Only desktop downloads declare external tools. A setup-installed copy or
    /// symlink (even a broken one) takes precedence. Never silently substitute a
    /// different tool for a missing file in a self-contained distribution.
    pub(crate) fn installed(bin: &Path, name: &str, external: &str, path: &[PathBuf]) -> Self {
        let file = bin.join(name);
        let mut local = Self::fixed(name, file.clone(), ToolSearchSource::Distribution);
        let Self::Missing { source, .. } = &mut local else {
            return local;
        };
        let Some(root) = bin.parent() else {
            return local;
        };
        let marker = root.join("lib/jai/external-llvm");
        match crate::path_is_file(&marker) {
            Ok(false) => return local,
            Err(error) => {
                return Self::InspectionFailed {
                    path: marker,
                    error,
                };
            },
            Ok(true) => (),
        }
        match std::fs::symlink_metadata(&file) {
            Ok(_) => {
                *source = ToolSearchSource::DistributionBinEntry;
                return local;
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(_) => return local,
        }
        // Use the same host multicall executable as optional setup, not four
        // separate linker drivers. Don't search the caller's working directory.
        let bins = path.iter().filter(|dir| dir.is_absolute()).cloned();
        #[cfg(windows)]
        let bins = bins.chain(
            ["ProgramFiles", "ProgramW6432"]
                .into_iter()
                .filter_map(std::env::var_os)
                .map(PathBuf::from)
                .filter(|dir| dir.is_absolute())
                .map(|dir| dir.join("LLVM/bin")),
        );
        #[cfg(target_os = "macos")]
        let bins = bins.chain([PathBuf::from(if external == "llvm-ar" {
            "/usr/local/opt/llvm/bin"
        } else {
            "/usr/local/opt/lld/bin"
        })]);
        Self::search(
            external,
            ToolSearchSource::DistributionExternal,
            bins.map(|dir| dir.join(external)),
        )
    }

    /// Inspect one path without PATH lookup.
    pub(crate) fn fixed(tool: &str, path: PathBuf, source: ToolSearchSource) -> Self {
        Self::search(tool, source, [path])
    }

    pub(crate) fn discover(
        tool: &str,
        environment_variable: &'static str,
        environment_override: Option<OsString>,
        path: &[PathBuf],
    ) -> Self {
        // A configured command replaces discovery; a missing override never
        // silently falls through to another linker.
        if let Some(candidate) = environment_override.map(PathBuf::from) {
            let source = ToolSearchSource::EnvironmentOverride {
                variable: environment_variable,
                command: candidate.clone(),
            };
            if candidate.components().count() > 1 {
                return Self::fixed(tool, candidate, source);
            }
            return Self::search(tool, source, path.iter().map(|dir| dir.join(&candidate)));
        }
        Self::search(
            tool,
            ToolSearchSource::Host,
            path.iter().map(|dir| dir.join(tool)),
        )
    }

    fn search(
        tool: &str,
        source: ToolSearchSource,
        candidates: impl IntoIterator<Item = PathBuf>,
    ) -> Self {
        let mut searched = Vec::new();
        for path in candidates.into_iter().flat_map(executable_candidates) {
            match crate::path_is_file(&path) {
                Ok(true) => {
                    // An empty PATH entry denotes the current directory. Keep
                    // Command from searching the process PATH a second time.
                    let path = if path.components().count() == 1 {
                        Path::new(".").join(path)
                    } else {
                        path
                    };
                    return Self::Resolved(path);
                },
                Ok(false) => searched.push(path),
                Err(error) => return Self::InspectionFailed { path, error },
            }
        }
        Self::Missing {
            tool: tool.into(),
            searched,
            source,
        }
    }

    pub(crate) fn resolve(&self) -> Result<PathBuf, LinkError> {
        match self {
            Self::Explicit(path) | Self::Resolved(path) => Ok(path.clone()),
            Self::Missing {
                tool,
                searched,
                source,
            } => Err(LinkError::ToolNotFound {
                tool: tool.clone(),
                searched: searched.clone(),
                source: source.clone(),
            }),
            Self::InspectionFailed { error, .. } => Err(error.clone()),
        }
    }

    pub(crate) fn display_path(&self) -> &Path {
        match self {
            Self::Explicit(path) | Self::Resolved(path) => path,
            Self::InspectionFailed { path, .. } => path,
            Self::Missing {
                tool,
                searched,
                source,
            } => searched.first().map_or_else(
                || match source {
                    ToolSearchSource::EnvironmentOverride { command, .. } => command.as_path(),
                    _ => Path::new(tool),
                },
                PathBuf::as_path,
            ),
        }
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn llvm_tool_discovery_appends_exe_without_replacing_driver_suffix() {
        let root = jai_test_support::TestRoot::new("windows-llvm-executable");
        let executable = root.join("ld.lld.exe");
        std::fs::write(&executable, []).unwrap();
        let path = [executable.parent().unwrap().to_path_buf()];
        let mut discover = llvm_discovery(&path);
        assert_eq!(
            discover("ld.lld", "JAI_LLD", None).resolve().unwrap(),
            executable
        );
        assert_eq!(
            ToolResolution::fixed("ld.lld", root.join("ld.lld"), ToolSearchSource::Host)
                .resolve()
                .unwrap(),
            executable
        );
        assert!(
            discover("ld.lld", "JAI_LLD", Some("missing.exe".into()))
                .resolve()
                .is_err()
        );
    }

    #[test]
    fn llvm_config_output_preserves_unicode_and_significant_whitespace() {
        assert_eq!(
            bindir_path("C:\\LLVM 新 \r\n".as_bytes()),
            Some(PathBuf::from("C:\\LLVM 新 "))
        );
        assert!(bindir_path(b"C:\\\xff\n").is_none());
    }
}
