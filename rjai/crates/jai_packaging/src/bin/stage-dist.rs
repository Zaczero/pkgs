#![forbid(unsafe_code)]
use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut arguments = Vec::new();
    let mut targets = jai_packaging::ProviderTargetOptions::default();
    let mut input = std::env::args_os().skip(1);
    while let Some(argument) = input.next() {
        if argument == "--require-catalog-provider-targets" {
            targets.require_catalog_targets = true;
        } else if argument == "--provider-sysroot" {
            let Some(abi) = input.next() else {
                eprintln!("stage-dist: --provider-sysroot requires an ABI and a directory");
                return ExitCode::from(2);
            };
            let Some(path) = input.next() else {
                eprintln!("stage-dist: --provider-sysroot requires an ABI and a directory");
                return ExitCode::from(2);
            };
            let abi = match abi.to_str() {
                Some("linux-x86_64-gnu") => jai_module_libraries::ProviderAbi::LinuxX86_64Gnu,
                Some("linux-aarch64-gnu") => jai_module_libraries::ProviderAbi::LinuxAarch64Gnu,
                Some("aarch64-freestanding") => {
                    jai_module_libraries::ProviderAbi::Aarch64Freestanding
                },
                Some("windows-x86_64-msvc") => jai_module_libraries::ProviderAbi::WindowsX86_64Msvc,
                Some("windows-aarch64-msvc") => {
                    jai_module_libraries::ProviderAbi::WindowsAarch64Msvc
                },
                Some("macos-x86_64") => jai_module_libraries::ProviderAbi::MacosX86_64,
                Some("macos-aarch64") => jai_module_libraries::ProviderAbi::MacosAarch64,
                Some("wasm64") => jai_module_libraries::ProviderAbi::Wasm64,
                _ => {
                    eprintln!("stage-dist: unknown provider ABI {}", abi.to_string_lossy());
                    return ExitCode::from(2);
                },
            };
            if targets.sysroots.insert(abi, PathBuf::from(path)).is_some() {
                eprintln!("stage-dist: duplicate sysroot for {}", abi.canonical_name());
                return ExitCode::from(2);
            }
        } else if argument
            .to_str()
            .is_some_and(|value| value.starts_with("--"))
        {
            eprintln!("stage-dist: unknown option {}", argument.to_string_lossy());
            return ExitCode::from(2);
        } else {
            arguments.push(PathBuf::from(argument));
        }
    }
    if !(2..=4).contains(&arguments.len()) {
        eprintln!(
            "usage: stage-dist <dist> <jai> [lld] [archive] [--provider-sysroot ABI DIR] [--require-catalog-provider-targets]"
        );
        return ExitCode::from(2);
    }
    match jai_packaging::stage_distribution_with_options(
        &arguments[0],
        &arguments[1],
        arguments.get(2).map(|path| path.as_path()),
        arguments.get(3).map(|path| path.as_path()),
        &targets,
    ) {
        Ok(_) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("stage-dist: {error}");
            ExitCode::FAILURE
        },
    }
}
