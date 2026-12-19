//! The provider recipes consume GNU-driver command lines, even for MSVC targets.
use jai_module_libraries::ProviderAbi;

// Both the compiler probe and the actual compile/link must select the same
// thin slice. Leave SDK and deployment target selection to the driver.
pub fn macos_arch(abi: ProviderAbi) -> Option<&'static str> {
    match abi {
        ProviderAbi::MacosX86_64 => Some("x86_64"),
        ProviderAbi::MacosAarch64 => Some("arm64"),
        _ => None,
    }
}

pub const WINDOWS_ARM64_LIB: &str = "JAI_WINDOWS_ARM64_LIB";

// Set LIB on the target tools, never on Cargo or host generators. CMake
// needs the same environment for its configure probes and Ninja builds.
pub fn target_command(tool: &std::path::Path, abi: ProviderAbi) -> std::process::Command {
    let mut command = std::process::Command::new(tool);
    if abi == ProviderAbi::WindowsAarch64Msvc
        && let Some(lib) = std::env::var_os(WINDOWS_ARM64_LIB)
    {
        command.env("LIB", lib);
    }
    command
}

pub fn compiler_command(cc: &std::path::Path, abi: ProviderAbi) -> std::process::Command {
    let mut command = target_command(cc, abi);
    if let Some(arch) = macos_arch(abi) {
        command.args(["-arch", arch]);
    }
    if abi == ProviderAbi::WindowsAarch64Msvc {
        command.arg("--target=aarch64-pc-windows-msvc");
    }
    command
}

pub struct Tool {
    pub variables: Vec<String>,
    pub default: &'static str,
}

pub struct ProviderTools {
    pub compiler: Tool,
    pub archiver: Tool,
}

impl ProviderTools {
    pub fn for_target(abi: ProviderAbi, target: &str) -> Self {
        // cc-rs on MSVC uses cl/clang-cl and lib/llvm-lib. Those are different
        // interfaces, not alternate spellings of clang and llvm-ar. Never infer
        // sibling executables or reinterpret a wrapper's name.
        if abi.is_msvc() {
            return Self {
                compiler: Tool {
                    variables: vec!["JAI_CLANG".into()],
                    default: "clang",
                },
                archiver: Tool {
                    variables: vec!["JAI_LLVM_AR".into()],
                    default: "llvm-ar",
                },
            };
        }
        let tool = |name: &str, default| Tool {
            variables: vec![
                format!("{name}_{target}"),
                format!("{name}_{}", target.replace('-', "_")),
                name.into(),
            ],
            default,
        };
        let (cc, ar) = match abi {
            ProviderAbi::Wasm64 => ("clang", "llvm-ar"),
            // Generator Clang distributions can inject private LC_RPATH entries.
            ProviderAbi::MacosX86_64 | ProviderAbi::MacosAarch64 => ("/usr/bin/cc", "llvm-ar"),
            _ => ("cc", "ar"),
        };
        let mut tools = Self {
            compiler: tool("CC", cc),
            archiver: tool("AR", ar),
        };
        if macos_arch(abi).is_some() {
            tools.archiver.variables.push("JAI_LLVM_AR".into());
        }
        tools
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn darwin_provider_compiler_is_independent_of_generator_clang() {
        for (abi, target) in [
            (ProviderAbi::MacosX86_64, "x86_64-apple-darwin"),
            (ProviderAbi::MacosAarch64, "aarch64-apple-darwin"),
        ] {
            let tools = ProviderTools::for_target(abi, target);
            let key = target.replace('-', "_");
            assert_eq!(tools.compiler.variables, [
                format!("CC_{target}"),
                format!("CC_{key}"),
                "CC".to_owned()
            ]);
            assert_eq!(tools.compiler.default, "/usr/bin/cc");
            assert_eq!(tools.archiver.variables, [
                format!("AR_{target}"),
                format!("AR_{key}"),
                "AR".to_owned(),
                "JAI_LLVM_AR".to_owned()
            ]);
            assert_eq!(tools.archiver.default, "llvm-ar");
        }
    }

    #[test]
    fn msvc_provider_tools_have_their_own_driver_interface() {
        let tools =
            ProviderTools::for_target(ProviderAbi::WindowsX86_64Msvc, "x86_64-pc-windows-msvc");
        assert_eq!(tools.compiler.variables, ["JAI_CLANG"]);
        assert_eq!(tools.archiver.variables, ["JAI_LLVM_AR"]);
        assert_eq!(
            (tools.compiler.default, tools.archiver.default),
            ("clang", "llvm-ar")
        );
        let guest = ProviderTools::for_target(ProviderAbi::Wasm64, "wasm64-unknown-unknown");
        assert_eq!(guest.compiler.variables, [
            "CC_wasm64-unknown-unknown",
            "CC_wasm64_unknown_unknown",
            "CC"
        ]);
        assert_eq!(guest.archiver.variables, [
            "AR_wasm64-unknown-unknown",
            "AR_wasm64_unknown_unknown",
            "AR"
        ]);
    }
}
