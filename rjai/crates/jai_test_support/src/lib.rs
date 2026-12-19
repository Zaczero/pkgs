#![forbid(unsafe_code)]
pub mod corpus_provenance;
mod test_root;
mod worker_cap;

use std::path::{Path, PathBuf};
use std::{env, fmt};

use jai_base::{
    FileId, ModuleRootFingerprint, UnitFingerprint, UnitId, UnitInstanceFingerprint, UnitOwner,
};
pub use test_root::{KEEP_FAILED_ROOTS, TestRoot};
pub use worker_cap::{reserved_worker_cap, reserved_worker_cap_from};

/// The owner of a standalone user unit whose unit id equals its file id, for
/// tests that build semantic files without a prepared workspace.
pub fn standalone_owner(file: FileId) -> UnitOwner {
    let path = format!("standalone/{}", file.0);
    standalone_owner_from_fingerprints(
        UnitId(file.0),
        file,
        UnitFingerprint::physical(&path, "test", "test", "user"),
        UnitInstanceFingerprint::standalone(&path, "test", "test", "user"),
    )
}

/// Construct a standalone test owner from its source identities.
pub fn standalone_owner_from_fingerprints(
    unit: UnitId,
    file: FileId,
    physical_fingerprint: UnitFingerprint,
    instance_fingerprint: UnitInstanceFingerprint,
) -> UnitOwner {
    UnitOwner {
        unit,
        file,
        physical_fingerprint,
        instance_fingerprint,
        module_root_fingerprint: ModuleRootFingerprint::from_instance(instance_fingerprint),
    }
}

/// Admit the exact bytes used by a hand-built source-backed fixture.
pub fn source_context(
    owner: &UnitOwner,
    path: &str,
    bytes: &[u8],
) -> std::sync::Arc<jai_base::SourceCoordinateContext> {
    let source = jai_base::SourceFile {
        id: owner.file,
        path: path.into(),
        kind: jai_base::SourceKind::Physical,
        revision: jai_base::SourceRevision(1),
        source: std::sync::Arc::from(bytes),
        lines: jai_base::LineIndex::new(bytes),
        origin: None,
    };
    std::sync::Arc::new(
        jai_base::SourceAdmissionProjection::identity(std::sync::Arc::new(source), &[])
            .unwrap()
            .bind(owner)
            .unwrap(),
    )
}

/// A standalone file has no Runtime_Support, so it gets the declaration of
/// `write_string` that module makes, appended so the file's own spans hold.
pub fn with_write_string(source: &[u8]) -> Vec<u8> {
    let mut source = source.to_vec();
    source.extend_from_slice(
        b"\nwrite_string :: (s: string, to_standard_error := false) #no_context #compiler;\n",
    );
    source
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolError {
    capability: String,
    detail: String,
}

impl fmt::Display for ToolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "required native capability `{}` is unavailable; {}",
            self.capability, self.detail
        )
    }
}

impl std::error::Error for ToolError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalToolError {
    tool: String,
    searched: Vec<PathBuf>,
}

impl fmt::Display for ExternalToolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let searched = if self.searched.is_empty() {
            "<PATH is empty>".to_owned()
        } else {
            self.searched
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        write!(
            formatter,
            "external executable `{}` is unavailable; searched: {searched}",
            self.tool
        )
    }
}

impl std::error::Error for ExternalToolError {}

pub fn resolve_llvm_tool(tool: &str) -> Result<PathBuf, ToolError> {
    let variable = match tool {
        "clang" => "JAI_CLANG",
        "clang++" => "JAI_CLANGXX",
        "ld.lld" => "JAI_LLD",
        "llvm-ar" => "JAI_LLVM_AR",
        "llvm-dwarfdump" => "JAI_LLVM_DWARFDUMP",
        "llvm-nm" => "JAI_LLVM_NM",
        "llvm-readelf" => "JAI_LLVM_READELF",
        "lld-link" => "JAI_LLD_LINK",
        _ => {
            return Err(error(
                tool,
                "tool is not a declared LLVM command-line capability",
            ));
        },
    };
    resolve_tool(variable, tool)
}

pub fn require_llvm_tool(tool: &str) -> PathBuf {
    resolve_llvm_tool(tool).unwrap_or_else(|error| panic!("{error}"))
}

/// Clang for explicitly targeted fixtures that need no host headers or CRT.
/// `JAI_TEST_CROSS_CLANG` selects a multi-target driver independently of the
/// host wrapper. Without it, honor ordinary `JAI_CLANG` and PATH discovery.
pub fn require_cross_clang() -> PathBuf {
    if env::var_os("JAI_TEST_CROSS_CLANG").is_some() {
        resolve_tool("JAI_TEST_CROSS_CLANG", "clang").unwrap_or_else(|error| panic!("{error}"))
    } else {
        require_llvm_tool("clang")
    }
}

pub fn require_llvm_tools(tools: &[&str]) {
    for tool in tools {
        require_llvm_tool(tool);
    }
}

pub fn resolve_host_tool(tool: &str) -> Result<PathBuf, ToolError> {
    match tool {
        "cc" => resolve_tool("CC", "cc"),
        "c++" | "cxx" => resolve_tool("CXX", "c++"),
        "ar" => resolve_tool("AR", "ar"),
        "nm" => resolve_tool("JAI_NM", "nm"),
        "objdump" => resolve_tool("JAI_OBJDUMP", "objdump"),
        "readelf" => resolve_tool("JAI_READELF", "readelf"),
        "cmake" => resolve_tool("JAI_CMAKE", "cmake"),
        "python3" => resolve_external_tool("python3")
            .map_err(|failure| error("python3", format!("install `python3` on PATH; {failure}"))),
        _ => Err(error(
            tool,
            "tool is not a declared host command-line capability",
        )),
    }
}

pub fn require_host_tool(tool: &str) -> PathBuf {
    resolve_host_tool(tool).unwrap_or_else(|error| panic!("{error}"))
}

pub fn require_host_tools(tools: &[&str]) {
    for tool in tools {
        require_host_tool(tool);
    }
}

pub fn resolve_external_tool(tool: impl AsRef<Path>) -> Result<PathBuf, ExternalToolError> {
    let paths = env::var_os("PATH")
        .map(|value| env::split_paths(&value).collect::<Vec<_>>())
        .unwrap_or_default();
    resolve_external_tool_in_paths(tool, paths)
}

pub fn resolve_external_tool_in_paths<I, P>(
    tool: impl AsRef<Path>,
    paths: I,
) -> Result<PathBuf, ExternalToolError>
where
    I: IntoIterator<Item = P>,
    P: Into<PathBuf>,
{
    let tool_path = tool.as_ref();
    let mut searched = Vec::new();
    let mut inspect = |candidate: PathBuf| {
        // As in jai_link, prefer ld.lld.exe to ld.lld (never ld.exe).
        // Do not infer a batch script from PATHEXT.
        #[cfg(windows)]
        if !candidate
            .extension()
            .and_then(std::ffi::OsStr::to_str)
            .is_some_and(|ext| {
                ["exe", "com", "cmd", "bat"]
                    .iter()
                    .any(|suffix| ext.eq_ignore_ascii_case(suffix))
            })
        {
            let mut exe = candidate.clone();
            exe.as_mut_os_string().push(".exe");
            if is_executable(&exe) {
                return Some(exe);
            }
            searched.push(exe);
        }
        if is_executable(&candidate) {
            return Some(candidate);
        }
        searched.push(candidate);
        None
    };
    let found = if tool_path.is_absolute() || tool_path.components().count() > 1 {
        inspect(tool_path.to_owned())
    } else {
        paths.into_iter().map(Into::into).find_map(|dir: PathBuf| {
            // Avoid returning a bare name for an empty PATH component: Command
            // would search the process PATH instead of using the file in cwd.
            if dir.as_os_str().is_empty() {
                inspect(Path::new(".").join(tool_path))
            } else {
                inspect(dir.join(tool_path))
            }
        })
    };
    if let Some(path) = found {
        return Ok(path);
    }
    Err(ExternalToolError {
        tool: tool_path.display().to_string(),
        searched,
    })
}

fn resolve_tool(variable: &str, tool: &str) -> Result<PathBuf, ToolError> {
    if let Some(value) = env::var_os(variable) {
        let path = PathBuf::from(value);
        return resolve_external_tool(&path).map_err(|failure| {
            error(
                tool,
                format!(
                    "{variable} selects `{}` but it is not executable; {failure}",
                    path.display()
                ),
            )
        });
    }
    resolve_external_tool(tool).map_err(|failure| {
        error(
            tool,
            format!("install `{tool}` on PATH or set {variable}; {failure}"),
        )
    })
}

fn error(capability: impl Into<String>, detail: impl Into<String>) -> ToolError {
    ToolError {
        capability: capability.into(),
        detail: detail.into(),
    }
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .is_ok_and(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file())
}

/// The libtest path of a test function in the calling module, for re-running
/// that one test in a child process with `--exact`. A spelled-out path goes
/// stale when the test moves, and the child then matches nothing, runs zero
/// tests and exits successfully, so the parent passes without testing
/// anything. Naming the function makes a rename fail to compile, and taking
/// the module from `module_path!()` makes the path follow a move.
#[macro_export]
macro_rules! child_test_path {
    ($test:ident) => {{
        let _: fn() = $test;
        $crate::test_path_in_module(module_path!(), stringify!($test))
    }};
}

/// `test` within `module` as libtest names it: the module path without its
/// leading crate segment.
#[doc(hidden)]
pub fn test_path_in_module(module: &str, test: &str) -> String {
    match module.split_once("::") {
        Some((_, path)) => format!("{path}::{test}"),
        None => test.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;

    #[cfg(unix)]
    fn write_script(path: &Path, output: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, format!("#!/bin/sh\nprintf '%s\\n' '{output}'\n")).unwrap();
        let mut permissions = std::fs::metadata(path).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(path, permissions).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn external_process_tools_use_only_the_supplied_search_paths() {
        let root = TestRoot::new("external-tool");
        let probe = root.join("probe");
        write_script(&probe, "external");
        assert_eq!(
            resolve_external_tool_in_paths("probe", [root.to_path_buf()]),
            Ok(probe)
        );
    }

    #[cfg(windows)]
    #[test]
    fn dotted_windows_tool_uses_supplied_paths_and_explicit_names() {
        let root = TestRoot::new("windows-tools");
        let bin = root.join("LLVM 新");
        std::fs::create_dir(&bin).unwrap();
        for name in [
            "ld.exe",
            "ld.lld",
            "ld.lld.exe",
            "clang.exe",
            "clangxx.EXE",
            "clangxx.EXE.exe",
            "missing.cmd",
        ] {
            std::fs::write(bin.join(name), []).unwrap();
        }
        for (name, expected) in [
            ("ld.lld", "ld.lld.exe"),
            ("clang", "clang.exe"),
            ("clangxx.EXE", "clangxx.EXE"),
        ] {
            assert_eq!(
                resolve_external_tool_in_paths(name, [root.path(), &bin]),
                Ok(bin.join(expected))
            );
        }
        assert_eq!(
            resolve_external_tool_in_paths(bin.join("ld.lld"), [root.path()]),
            Ok(bin.join("ld.lld.exe"))
        );
        assert!(resolve_external_tool_in_paths(root.join("clang"), [&bin]).is_err());
        assert!(resolve_external_tool_in_paths("missing", [&bin]).is_err());
    }

    #[test]
    fn empty_path_component_selects_cwd_only_when_supplied() {
        if env::var_os("JAI_TEST_TOOL_CWD_CHILD").is_some() {
            assert!(resolve_external_tool_in_paths("probe", ["other"]).is_err());
            let expected = Path::new(".").join(format!("probe{}", env::consts::EXE_SUFFIX));
            assert_eq!(
                resolve_external_tool_in_paths("probe", ["other", ""]),
                Ok(expected)
            );
            println!("cwd probe resolved");
            return;
        }
        let root = TestRoot::new("tool-cwd");
        #[cfg(windows)]
        std::fs::write(root.join("probe.exe"), []).unwrap();
        #[cfg(unix)]
        write_script(&root.join("probe"), "cwd");
        let output = Command::new(env::current_exe().unwrap())
            .current_dir(root.path())
            .args([
                "--exact",
                &child_test_path!(empty_path_component_selects_cwd_only_when_supplied),
                "--nocapture",
            ])
            .env("JAI_TEST_TOOL_CWD_CHILD", "1")
            .output()
            .unwrap();
        assert!(
            output.status.success()
                && String::from_utf8_lossy(&output.stdout).contains("cwd probe resolved"),
            "{output:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn python3_is_a_declared_host_test_tool() {
        resolve_host_tool("python3").expect("stage-dist uses the declared Python host tool");
    }

    #[test]
    fn cross_clang_does_not_replace_the_host_compiler() {
        let exe = env::current_exe().unwrap();
        if env::var_os("JAI_TEST_CROSS_CLANG_CHILD").is_some() {
            assert_eq!(require_cross_clang(), exe);
            assert!(resolve_llvm_tool("clang").is_err());
            println!("independent clang selection");
            return;
        }
        let root = TestRoot::new("cross-clang");
        let output = Command::new(&exe)
            .args([
                "--exact",
                &child_test_path!(cross_clang_does_not_replace_the_host_compiler),
                "--nocapture",
            ])
            .env("JAI_TEST_CROSS_CLANG_CHILD", "1")
            .env("JAI_CLANG", root.join("missing"))
            .env("JAI_TEST_CROSS_CLANG", &exe)
            .output()
            .unwrap();
        assert!(
            output.status.success()
                && String::from_utf8_lossy(&output.stdout).contains("independent clang selection"),
            "{output:?}"
        );
    }

    #[test]
    fn missing_path_tool_names_its_override() {
        if env::var_os("JAI_TEST_TOOL_OVERRIDE_CHILD").is_some() {
            panic!(
                "{}",
                resolve_tool("JAI_TEST_TOOL_OVERRIDE", "definitely-missing-tool").unwrap_err()
            );
        }
        let output = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                &child_test_path!(missing_path_tool_names_its_override),
                "--nocapture",
            ])
            .env("JAI_TEST_TOOL_OVERRIDE_CHILD", "1")
            .env("JAI_TEST_TOOL_OVERRIDE", "/definitely/missing/tool")
            .output()
            .unwrap();
        assert!(
            !output.status.success(),
            "missing override unexpectedly resolved"
        );
        let diagnostics = String::from_utf8_lossy(&output.stderr);
        assert!(
            diagnostics.contains("JAI_TEST_TOOL_OVERRIDE"),
            "diagnostic: {diagnostics}"
        );
        let error = resolve_tool("JAI_TEST_MISSING_TOOL", "definitely-missing-tool")
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("JAI_TEST_MISSING_TOOL"),
            "diagnostic: {error}"
        );
        assert!(
            error.contains("definitely-missing-tool"),
            "diagnostic: {error}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn missing_tool_reports_the_exact_attempted_path() {
        use std::os::unix::ffi::OsStringExt;

        let root = TestRoot::new("missing-tool");
        let probe = root.join(std::ffi::OsString::from_vec(b"probe-\xff".to_vec()));
        let failure = resolve_external_tool_in_paths(&probe, [root.path()]).unwrap_err();
        assert_eq!(failure.searched, [probe]);
    }

    // APFS rejects invalid UTF-8 at file creation. For a successful lookup
    // use Linux tmpfs, which can represent these byte strings as filenames.
    #[cfg(target_os = "linux")]
    #[test]
    fn non_utf8_override_path_is_preserved() {
        use std::os::unix::ffi::OsStringExt;

        if env::var_os("JAI_TEST_NON_UTF8_OVERRIDE_CHILD").is_some() {
            let expected = PathBuf::from(env::var_os("JAI_TEST_NON_UTF8_OVERRIDE").unwrap());
            assert_eq!(
                resolve_tool("JAI_TEST_NON_UTF8_OVERRIDE", "probe").unwrap(),
                expected
            );
            println!("resolved byte path");
            return;
        }
        let root = TestRoot::new_in(Path::new("/dev/shm"), "non-utf8-override");
        let probe = root.join(std::ffi::OsString::from_vec(b"probe-\xff".to_vec()));
        write_script(&probe, "external");
        let output = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                &child_test_path!(non_utf8_override_path_is_preserved),
                "--nocapture",
            ])
            .env("JAI_TEST_NON_UTF8_OVERRIDE_CHILD", "1")
            .env("JAI_TEST_NON_UTF8_OVERRIDE", &probe)
            .output()
            .unwrap();
        assert!(
            output.status.success()
                && String::from_utf8_lossy(&output.stdout).contains("resolved byte path"),
            "{output:?}"
        );
    }
}
