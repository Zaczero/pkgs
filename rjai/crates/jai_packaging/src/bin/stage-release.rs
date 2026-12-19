//! Explicit producer entry point for the private release qualification path.
#![forbid(unsafe_code)]

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("stage-release: Linux host required");
    std::process::ExitCode::FAILURE
}

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    linux::main()
}

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::BTreeMap;
    use std::ffi::OsString;
    use std::path::PathBuf;
    use std::process::ExitCode;

    use jai_module_libraries::ProviderAbi;
    use jai_packaging::{
        ReleaseArtifact, ReleaseBuild, ReleaseCandidate, stage_hosted_release_candidate,
        stage_release_candidate,
    };

    const HELP: &str = "\
Usage: stage-release <fresh-tree> <fresh.tar.xz> [options]

Required (all input paths absolute):
  --compiler PATH SHA256       Static compiler from the guarded Cargo build
  --runtime PATH SHA256        Static runtime from that same build
  --foreign-support PATH SHA256
  --i128-builtins PATH SHA256
  --llvm-root DIR              Authenticated, extracted stock LLVM release
  --clang-notice FILE
  --llvm-notice FILE
  --notices DIR                Same-build notices and covered sources
  --lld FILE                   Stock multicall LLD executable
  --llvm-ar FILE               Stock archiver executable
  --aarch64-runtime DIR        x64 hosts only: target runtime from setup-aarch64
  --receipt FILE               Native provider build receipt (repeatable)
  --provider-sysroot ABI DIR   Producer SDK with matching contents (repeatable)
  --host-cc FILE               Host SDK C compiler for generator linking
  --python FILE
  --readelf FILE
  --scratch DIR                Existing private scratch parent

Optional: --epoch SECONDS (default: 0).
  --hosted-providers          x64 qualification only: omit wasm64 providers.
ARM64 hosts require Linux ARM64 and wasm64 providers and linux-arm64.sha256
from the authenticated extraction in --llvm-root. No cross runtime is needed.
This only stages a candidate; it neither runs Cargo nor publishes a release.
";

    pub(super) fn main() -> ExitCode {
        let arguments = std::env::args_os().skip(1).collect::<Vec<_>>();
        if matches!(arguments.as_slice(), [option] if option == "--help" || option == "-h") {
            print!("{HELP}");
            return ExitCode::SUCCESS;
        }
        let (destination, archive, inputs, hosted_only) = match parse(arguments) {
            Ok(value) => value,
            Err(error) => {
                eprintln!("stage-release: {error}; see --help");
                return ExitCode::from(2);
            },
        };
        let stage = if hosted_only {
            stage_hosted_release_candidate
        } else {
            stage_release_candidate
        };
        match stage(&inputs, &destination, Some(&archive)) {
            Ok(path) => {
                println!("{}", path.display());
                ExitCode::SUCCESS
            },
            Err(error) => {
                eprintln!("stage-release: {error}");
                ExitCode::FAILURE
            },
        }
    }

    fn parse(
        arguments: Vec<OsString>,
    ) -> Result<(PathBuf, PathBuf, ReleaseCandidate, bool), String> {
        let mut arguments = arguments.into_iter();
        let destination = PathBuf::from(arguments.next().ok_or("missing fresh tree path")?);
        let archive = PathBuf::from(arguments.next().ok_or("missing fresh archive path")?);
        let mut paths = BTreeMap::new();
        let mut artifacts = BTreeMap::new();
        let mut provider_receipts = Vec::new();
        let mut provider_sysroots = BTreeMap::new();
        let mut epoch = None;
        let mut hosted_only = false;
        while let Some(option) = arguments.next() {
            let flag = option.to_str().ok_or("option name is not UTF-8")?;
            let mut value = || {
                arguments
                    .next()
                    .ok_or_else(|| format!("missing value for {flag}"))
            };
            match flag {
                "--compiler" | "--runtime" | "--foreign-support" | "--i128-builtins" => {
                    let path = PathBuf::from(value()?);
                    let digest = value()?;
                    let sha256 = parse_sha256(digest.as_encoded_bytes())
                        .ok_or_else(|| format!("invalid SHA-256 for {flag}"))?;
                    if artifacts
                        .insert(option.clone(), ReleaseArtifact { path, sha256 })
                        .is_some()
                    {
                        return Err(format!("repeated option {flag}"));
                    }
                },
                "--llvm-root" | "--clang-notice" | "--llvm-notice" | "--lld" | "--llvm-ar"
                | "--notices" | "--aarch64-runtime" | "--host-cc" | "--python" | "--readelf"
                | "--scratch" => {
                    let path = PathBuf::from(value()?);
                    if paths.insert(option.clone(), path).is_some() {
                        return Err(format!("repeated option {flag}"));
                    }
                },
                "--receipt" => provider_receipts.push(PathBuf::from(value()?)),
                "--provider-sysroot" => {
                    let abi_name = value()?;
                    let abi = match abi_name.to_str() {
                        Some("linux-x86_64-gnu") => ProviderAbi::LinuxX86_64Gnu,
                        Some("linux-aarch64-gnu") => ProviderAbi::LinuxAarch64Gnu,
                        Some("aarch64-freestanding") => ProviderAbi::Aarch64Freestanding,
                        Some("wasm64") => ProviderAbi::Wasm64,
                        _ => return Err(format!("unrecognized provider ABI {abi_name:?}")),
                    };
                    if provider_sysroots
                        .insert(abi, PathBuf::from(value()?))
                        .is_some()
                    {
                        return Err(format!("repeated sysroot for {}", abi.canonical_name()));
                    }
                },
                "--epoch" if epoch.is_none() => {
                    epoch = Some(
                        value()?
                            .to_str()
                            .and_then(|v| v.parse().ok())
                            .ok_or("invalid --epoch")?,
                    );
                },
                "--epoch" => return Err("repeated option --epoch".into()),
                "--hosted-providers" if !hosted_only => hosted_only = true,
                "--hosted-providers" => return Err("repeated option --hosted-providers".into()),
                _ => return Err(format!("unrecognized option {flag}")),
            }
        }
        if provider_receipts.is_empty() {
            return Err("at least one --receipt is required".into());
        }
        let aarch64_runtime = paths.remove(std::ffi::OsStr::new("--aarch64-runtime"));
        let mut path = |flag| {
            paths
                .remove(std::ffi::OsStr::new(flag))
                .ok_or_else(|| format!("missing {flag}"))
        };
        let mut artifact = |flag| {
            artifacts
                .remove(std::ffi::OsStr::new(flag))
                .ok_or_else(|| format!("missing {flag}"))
        };
        let inputs = ReleaseCandidate {
            build: ReleaseBuild {
                compiler: artifact("--compiler")?,
                runtime: artifact("--runtime")?,
                foreign_support: artifact("--foreign-support")?,
                i128_builtins: artifact("--i128-builtins")?,
            },
            python: path("--python")?,
            host_cc: path("--host-cc")?,
            llvm_root: path("--llvm-root")?,
            clang_notice: path("--clang-notice")?,
            llvm_notice: path("--llvm-notice")?,
            notices: path("--notices")?,
            aarch64_runtime,
            lld: path("--lld")?,
            llvm_ar: path("--llvm-ar")?,
            readelf: path("--readelf")?,
            provider_receipts,
            provider_sysroots,
            scratch_parent: path("--scratch")?,
            source_date_epoch: epoch.unwrap_or_default(),
        };
        Ok((destination, archive, inputs, hosted_only))
    }

    fn parse_sha256(bytes: &[u8]) -> Option<[u8; 32]> {
        let mut digest = [0; 32];
        let bytes: &[u8; 64] = bytes.try_into().ok()?;
        for (pair, byte) in bytes.as_chunks::<2>().0.iter().zip(&mut digest) {
            *byte = ((pair[0] as char).to_digit(16)? as u8) << 4
                | (pair[1] as char).to_digit(16)? as u8;
        }
        Some(digest)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn producer_requires_exact_digests_and_unambiguous_sysroots() {
            assert_eq!(parse_sha256(b"aB".repeat(32).as_slice()), Some([0xAB; 32]));
            assert!(parse_sha256(b"ab".repeat(31).as_slice()).is_none());
            assert!(parse_sha256(b"gb".repeat(32).as_slice()).is_none());
            let arguments =
                "tree tree.tar.xz --provider-sysroot wasm64 /sdk1 --provider-sysroot wasm64 /sdk2";
            let error = parse(arguments.split_whitespace().map(OsString::from).collect()).err();
            assert_eq!(error.as_deref(), Some("repeated sysroot for wasm64"));
        }
    }
}
