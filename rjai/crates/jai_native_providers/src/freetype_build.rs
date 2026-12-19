use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

use jai_module_libraries::ProviderAbi;

pub fn cmake_path(key: &str, path: &Path) -> OsString {
    let mut definition = OsString::from(format!("-D{key}:FILEPATH="));
    definition.push(path);
    definition
}

pub fn configure(
    cmake: &Path,
    source: &Path,
    build: &Path,
    cc: &Path,
    ar: &Path,
    shared: bool,
    abi: ProviderAbi,
    arguments: &[String],
) -> Command {
    let sysroot = concat!(env!("CARGO_MANIFEST_DIR"), "/wasm64/sysroot");
    #[cfg(windows)]
    let sysroot = &sysroot.replace('\\', "/");
    let mut command = crate::provider_tools::target_command(cmake, abi);
    command
        .arg("-S")
        .arg(source)
        .arg("-B")
        .arg(build)
        .arg(cmake_path("CMAKE_C_COMPILER", cc))
        .arg(cmake_path("CMAKE_AR", ar))
        .args(arguments.iter().map(|argument| {
            argument
                .replace("{ON|OFF}", if shared { "ON" } else { "OFF" })
                .replace("<guest-sysroot>", sysroot)
        }));
    if let Some(arch) = crate::provider_tools::macos_arch(abi) {
        command.arg(format!("-DCMAKE_OSX_ARCHITECTURES={arch}"));
    }
    command
}

pub fn configured_header(build: &Path, name: &str) -> PathBuf {
    build.join("include/freetype/config").join(name)
}

pub fn require_equal_headers(static_build: &Path, shared_build: &Path) -> Result<(), String> {
    for name in ["ftconfig.h", "ftoption.h"] {
        let static_header = configured_header(static_build, name);
        let shared_header = configured_header(shared_build, name);
        let read = |path: &Path| {
            std::fs::read(path).map_err(|error| {
                format!(
                    "cannot read FreeType configuration {}: {error}",
                    path.display()
                )
            })
        };
        if read(&static_header)? != read(&shared_header)? {
            return Err(format!(
                "FreeType static/shared configuration differs: {} and {}",
                static_header.display(),
                shared_header.display()
            ));
        }
    }
    Ok(())
}

pub fn copy_artifact(source: &Path, destination: &Path) -> Result<(), String> {
    std::fs::copy(source, destination)
        .map(|_| ())
        .map_err(|error| {
            format!(
                "cannot publish FreeType artifact {} as {}: {error}",
                source.display(),
                destination.display()
            )
        })
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests {
    use jai_module_libraries::freetype_configure_arguments;

    use super::*;

    #[test]
    fn darwin_driver_and_cmake_select_one_matching_slice() {
        for (abi, arch) in [
            (ProviderAbi::MacosAarch64, "arm64"),
            (ProviderAbi::MacosX86_64, "x86_64"),
        ] {
            let cc = Path::new("clang");
            let driver = crate::provider_tools::compiler_command(cc, abi);
            assert!(
                driver
                    .get_args()
                    .map(|arg| arg.to_str().unwrap())
                    .eq(["-arch", arch])
            );
            for shared in [false, true] {
                let command = configure(
                    Path::new("cmake"),
                    Path::new("source"),
                    Path::new("build"),
                    cc,
                    Path::new("llvm-ar"),
                    shared,
                    abi,
                    &freetype_configure_arguments(abi, "aarch64-apple-darwin"),
                );
                let slices = command
                    .get_args()
                    .filter_map(|arg| arg.to_str()?.strip_prefix("-DCMAKE_OSX_ARCHITECTURES="));
                assert!(slices.eq([arch]));
            }
        }
    }

    #[test]
    fn windows_arm64_cross_build_uses_the_same_target_for_clang_and_cmake() {
        let abi = ProviderAbi::WindowsAarch64Msvc;
        let driver = crate::provider_tools::compiler_command(Path::new("clang"), abi);
        assert!(driver.get_args().eq(["--target=aarch64-pc-windows-msvc"]));
        let args = freetype_configure_arguments(abi, "x86_64-pc-windows-msvc");
        let cmake = configure(
            Path::new("cmake"),
            Path::new("source"),
            Path::new("build"),
            Path::new("clang"),
            Path::new("llvm-ar"),
            true,
            abi,
            &args,
        );
        let lib_override = |command: &Command| {
            command
                .get_envs()
                .find(|(key, _)| *key == "LIB")
                .map(|(_, value)| value.unwrap().to_owned())
        };
        let arm_lib = std::env::var_os("JAI_WINDOWS_ARM64_LIB");
        assert_eq!(lib_override(&driver), arm_lib);
        assert_eq!(lib_override(&cmake), arm_lib);
        let host = crate::provider_tools::compiler_command(
            Path::new("clang"),
            ProviderAbi::WindowsX86_64Msvc,
        );
        assert_eq!(lib_override(&host), None);
        assert!(
            args.iter()
                .any(|arg| arg == "-DCMAKE_C_COMPILER_TARGET=aarch64-pc-windows-msvc")
        );
    }

    #[test]
    fn static_and_shared_configure_commands_have_one_feature_policy() {
        let arguments = |shared| {
            configure(
                Path::new("cmake"),
                Path::new("source"),
                Path::new("build"),
                Path::new("/tools/cc"),
                Path::new("/tools/ar"),
                shared,
                ProviderAbi::LinuxX86_64Gnu,
                &freetype_configure_arguments(
                    ProviderAbi::LinuxX86_64Gnu,
                    "x86_64-unknown-linux-gnu",
                ),
            )
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect::<Vec<_>>()
        };
        let static_args = arguments(false);
        let shared_args = arguments(true);
        let differences = static_args
            .iter()
            .zip(&shared_args)
            .filter(|(left, right)| left != right)
            .collect::<Vec<_>>();
        assert_eq!(differences, [(
            &"-DBUILD_SHARED_LIBS=OFF".to_owned(),
            &"-DBUILD_SHARED_LIBS=ON".to_owned()
        )]);
        for flag in [
            "-DFT_DISABLE_ZLIB=ON",
            "-DFT_DISABLE_BZIP2=ON",
            "-DFT_DISABLE_PNG=ON",
            "-DFT_DISABLE_HARFBUZZ=ON",
            "-DFT_DISABLE_BROTLI=ON",
            "-DFT_DYNAMIC_HARFBUZZ=OFF",
            "-DCMAKE_POSITION_INDEPENDENT_CODE=ON",
        ] {
            assert!(static_args.iter().any(|arg| arg == flag), "missing {flag}");
        }
    }

    #[test]
    fn native_configurations_use_platform_generators_and_keep_spaced_paths_intact() {
        for (abi, generator) in [
            (ProviderAbi::WindowsX86_64Msvc, "Ninja"),
            (ProviderAbi::WindowsAarch64Msvc, "Ninja"),
            (ProviderAbi::MacosX86_64, "Unix Makefiles"),
            (ProviderAbi::MacosAarch64, "Unix Makefiles"),
        ] {
            let command = configure(
                Path::new("cmake"),
                Path::new("source"),
                Path::new("build"),
                Path::new("tools λ/clang"),
                Path::new("tools λ/llvm-ar"),
                true,
                abi,
                &freetype_configure_arguments(abi, "x86_64-unknown-linux-gnu"),
            );
            let args = command
                .get_args()
                .map(|arg| arg.to_str().unwrap())
                .collect::<Vec<_>>();
            assert!(args.contains(&"-DCMAKE_C_COMPILER:FILEPATH=tools λ/clang"));
            assert!(args.contains(&"-DCMAKE_AR:FILEPATH=tools λ/llvm-ar"));
            assert!(args.windows(2).any(|pair| pair == ["-G", generator]));
            assert!(args.contains(&"-DCMAKE_BUILD_TYPE=Release"));
            assert_eq!(
                args.contains(&"-DCMAKE_TRY_COMPILE_CONFIGURATION=Release"),
                abi.is_msvc()
            );
            assert!(!args.iter().any(|arg| arg.contains("-Wl,-z,")));
        }
    }

    #[test]
    fn wasm_configuration_uses_a_static_cross_compilation_probe() {
        for (host, generator) in [
            ("x86_64-pc-windows-msvc", "Ninja"),
            ("aarch64-pc-windows-msvc", "Ninja"),
            ("x86_64-apple-darwin", "Unix Makefiles"),
            ("x86_64-unknown-linux-gnu", "Unix Makefiles"),
        ] {
            let command = configure(
                Path::new("cmake"),
                Path::new("source"),
                Path::new("build"),
                Path::new("/tools/wasm-cc"),
                Path::new("/tools/ar"),
                false,
                ProviderAbi::Wasm64,
                &freetype_configure_arguments(ProviderAbi::Wasm64, host),
            );
            let args = command
                .get_args()
                .map(|arg| arg.to_string_lossy())
                .collect::<Vec<_>>();
            assert!(args.windows(2).any(|pair| pair == ["-G", generator]));
            assert!(
                args.iter()
                    .any(|arg| arg == "-DCMAKE_C_COMPILER_TARGET=wasm64-unknown-unknown")
            );
            assert!(args.iter().any(|arg| arg == "-DBUILD_SHARED_LIBS=OFF"));
            assert!(args.iter().any(|arg| arg == "-DCMAKE_SYSTEM_NAME=Generic"));
            assert!(
                args.iter()
                    .any(|arg| arg == "-DCMAKE_TRY_COMPILE_TARGET_TYPE=STATIC_LIBRARY")
            );
        }
    }

    #[test]
    fn missing_artifact_reports_source_and_destination_without_fallback() {
        let root =
            std::env::temp_dir().join(format!("freetype-missing-artifact-{}", std::process::id()));
        let source = root.join("absent.a");
        let destination = root.join("published.a");
        let error = copy_artifact(&source, &destination).unwrap_err();
        assert!(error.contains("absent.a"));
        assert!(error.contains("published.a"));
        assert!(!destination.exists());
    }

    #[test]
    fn paired_configuration_rejects_drift_and_missing_headers() {
        let root =
            std::env::temp_dir().join(format!("freetype-config-pair-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                std::fs::remove_dir_all(&self.0).unwrap();
            }
        }
        let _cleanup = Cleanup(root.clone());
        let static_build = root.join("static");
        let shared_build = root.join("shared");
        for build in [&static_build, &shared_build] {
            for name in ["ftconfig.h", "ftoption.h"] {
                let header = configured_header(build, name);
                std::fs::create_dir_all(header.parent().unwrap()).unwrap();
                std::fs::write(header, b"same selected configuration").unwrap();
            }
        }
        require_equal_headers(&static_build, &shared_build).unwrap();
        let shared_options = configured_header(&shared_build, "ftoption.h");
        std::fs::write(&shared_options, b"different selected configuration").unwrap();
        let error = require_equal_headers(&static_build, &shared_build).unwrap_err();
        assert!(error.contains("static/shared configuration differs"));
        assert!(error.contains("ftoption.h"));
        std::fs::write(&shared_options, b"same selected configuration").unwrap();
        require_equal_headers(&static_build, &shared_build).unwrap();
        std::fs::remove_file(&shared_options).unwrap();
        let error = require_equal_headers(&static_build, &shared_build).unwrap_err();
        assert!(error.contains("cannot read FreeType configuration"));
        assert!(error.contains("ftoption.h"));
    }
}

#[cfg(all(test, unix))]
mod sysroot_tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use jai_module_libraries::freetype_sysroot_identity;

    #[test]
    fn producer_sysroot_identity_survives_relocated_symlink_referents() {
        let root = tempfile::tempdir().unwrap();
        let make_sdk = |name| {
            let prefix = root.path().join(name);
            let sdk = prefix.join("sdk");
            let headers = prefix.join("headers");
            fs::create_dir_all(&sdk).unwrap();
            fs::create_dir(&headers).unwrap();
            fs::write(headers.join("target.h"), b"original bytes").unwrap();
            symlink(headers, sdk.join("include")).unwrap();
            symlink("missing", sdk.join("unavailable")).unwrap();
            sdk
        };
        let first = make_sdk("build");
        let relocated = make_sdk("stage");
        assert_eq!(
            freetype_sysroot_identity(&first).unwrap(),
            freetype_sysroot_identity(&relocated).unwrap()
        );
    }

    #[test]
    fn sysroot_identity_records_a_local_include_alias_without_recursing() {
        let root = tempfile::tempdir().unwrap();
        let sdk = root.path();
        let include = sdk.join("include");
        fs::create_dir(&include).unwrap();
        let header = include.join("target.h");
        fs::write(&header, b"1").unwrap();
        let original = freetype_sysroot_identity(sdk).unwrap();
        symlink(".", include.join("nested")).unwrap();
        let aliased = freetype_sysroot_identity(sdk).unwrap();
        assert_ne!(original, aliased);
        fs::write(&header, b"2").unwrap();
        assert_ne!(aliased, freetype_sysroot_identity(sdk).unwrap());
        symlink("..", include.join("parent")).unwrap();
        assert!(freetype_sysroot_identity(sdk).is_err());
    }

    #[test]
    fn producer_sysroot_identity_covers_the_contents_of_linked_headers() {
        let root = tempfile::tempdir().unwrap();
        let sdk = root.path().join("sdk");
        fs::create_dir(&sdk).unwrap();
        let header = root.path().join("target.h");
        fs::write(&header, b"original bytes").unwrap();
        symlink(&header, sdk.join("target.h")).unwrap();
        let original = freetype_sysroot_identity(&sdk).unwrap();
        fs::write(&header, b"modified bytes").unwrap();
        assert_ne!(original, freetype_sysroot_identity(&sdk).unwrap());
    }
}
