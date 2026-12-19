//! Memory64 execution through the installed Node and Wasmtime hosts.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

use super::run_command_builder_with_timeout;

#[derive(Clone, Copy, Debug)]
pub enum ExecutionHost {
    Node,
    Wasmtime,
}

/// Linear-memory ownership selected by the linked module and its host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WasmHostMemory {
    /// The module defines and exports its own linear memory.
    ModuleOwned,
    /// The module imports a non-shared host memory with this initial size.
    Imported {
        /// Initial linear-memory pages supplied by the host.
        initial_pages: u64,
    },
    /// The module imports one shared host memory with matching limits.
    Shared {
        /// Initial shared-memory pages supplied by the host.
        initial_pages: u64,
        /// Maximum shared-memory pages, required by shared memory.
        maximum_pages: u64,
    },
}

/// Describes the imports supplied by a wasm host rather than by the executable.
pub struct WasmHostImports<'a> {
    /// Memory contract selected for this module. Node constructs imported
    /// memory; Wasmtime's selected preload must provide the matching memory.
    pub memory: WasmHostMemory,
    /// Wasmtime's CLI supplies custom imports through a separately
    /// loaded WebAssembly provider. Its `memory` export backs an explicit
    /// guest memory import.
    pub wasmtime_preload: Option<&'a Path>,
}

impl ExecutionHost {
    pub fn program(self) -> PathBuf {
        let (variable, default) = match self {
            Self::Node => ("JAI_WASM_NODE", "node"),
            Self::Wasmtime => ("JAI_WASMTIME", "wasmtime"),
        };
        std::env::var_os(variable)
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(default))
    }

    pub fn require(self) -> Result<PathBuf, String> {
        let program = self.program();
        self.check_program(&program)?;
        Ok(program)
    }

    fn check_program(self, program: &Path) -> Result<(), String> {
        let mut command = Command::new(program);
        command.arg("--version");
        let output = run_command_builder_with_timeout(
            &mut command,
            Duration::from_secs(10),
            "wasm-host-version",
        )
        .map_err(|error| self.prerequisite(format!("{}: {error}", program.display())))?;
        if !output.status.success() {
            return Err(self.prerequisite(format!(
                "{} --version failed: {}",
                program.display(),
                String::from_utf8_lossy(&output.stderr)
            )));
        }
        let version = String::from_utf8_lossy(&output.stdout);
        if matches!(self, Self::Node) && !node_supports_memory64(&version) {
            return Err(self.prerequisite(format!(
                "{} reports {}",
                program.display(),
                version.trim()
            )));
        }
        Ok(())
    }

    fn prerequisite(self, detail: String) -> String {
        let (host, variable) = match self {
            Self::Node => ("Node.js 24 or newer", "JAI_WASM_NODE"),
            Self::Wasmtime => ("Wasmtime with Memory64 support", "JAI_WASMTIME"),
        };
        format!(
            "wasm host {host} is required: {detail}. Install it on PATH or set {variable} \
             to its executable path."
        )
    }

    /// Invoke an export whose parameters and single result are signed i64.
    /// Both hosts append the decimal result and a newline to guest stdout.
    pub fn run_i64_export(
        self,
        module: &Path,
        export: &str,
        arguments: &[i64],
        imports: &WasmHostImports<'_>,
        root: &Path,
    ) -> Result<Output, String> {
        let program = self.require()?;
        let mut command = Command::new(program);
        match self {
            Self::Node => {
                let runner = root.join("wasm-host.mjs");
                std::fs::write(&runner, include_str!("wasm_host.mjs"))
                    .map_err(|error| error.to_string())?;
                command.arg(runner).arg(module).arg(export);
                let (memory_mode, initial_pages, maximum_pages) = match imports.memory {
                    WasmHostMemory::ModuleOwned => ("owned", 0, 0),
                    WasmHostMemory::Imported { initial_pages } => ("imported", initial_pages, 0),
                    WasmHostMemory::Shared {
                        initial_pages,
                        maximum_pages,
                    } => ("shared", initial_pages, maximum_pages),
                };
                command
                    .arg(memory_mode)
                    .arg(initial_pages.to_string())
                    .arg(maximum_pages.to_string());
            },
            Self::Wasmtime => {
                command.args(["run", "--wasm", "memory64"]);
                if matches!(imports.memory, WasmHostMemory::Shared { .. }) {
                    command.args(["--wasm", "threads,shared-memory"]);
                }
                if let Some(provider) = imports.wasmtime_preload {
                    let mut preload = std::ffi::OsString::from("env=");
                    preload.push(provider);
                    command.arg("--preload").arg(preload);
                }
                command.arg("--invoke").arg(export).arg(module);
            },
        }
        command.args(arguments.iter().map(i64::to_string));
        let output = run_command_builder_with_timeout(
            &mut command,
            Duration::from_secs(20),
            "wasm-execution",
        )
        .map_err(|error| error.to_string())?;
        if !output.status.success() {
            return Err(format!(
                "{self:?} could not execute {export}: {}\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        Ok(output)
    }
}

fn node_supports_memory64(version: &str) -> bool {
    version
        .trim()
        .strip_prefix('v')
        .and_then(|version| version.split('.').next())
        .and_then(|major| major.parse::<u32>().ok())
        .is_some_and(|major| major >= 24)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_memory64_requires_version_24_or_newer() {
        assert!(node_supports_memory64("v24.21.0\n"));
        assert!(node_supports_memory64("v25.0.0"));
        assert!(!node_supports_memory64("v23.11.0"));
        assert!(!node_supports_memory64("not a node version"));
    }

    #[test]
    fn missing_wasm_hosts_explain_installation_and_override() {
        let root = jai_test_support::TestRoot::new("missing-wasm-hosts");
        for (host, requirement, variable) in [
            (ExecutionHost::Node, "Node.js 24 or newer", "JAI_WASM_NODE"),
            (
                ExecutionHost::Wasmtime,
                "Wasmtime with Memory64 support",
                "JAI_WASMTIME",
            ),
        ] {
            let error = host.check_program(&root.join("absent")).unwrap_err();
            assert!(error.contains(requirement), "{error}");
            assert!(error.contains("Install it on PATH"), "{error}");
            assert!(error.contains(variable), "{error}");
        }
    }
}
