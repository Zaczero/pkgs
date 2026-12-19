//! Select the hosted ARM64 C inputs for one link or guest launch. GCC answers
//! location queries only; the compiler's LLD still links the program.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use super::{
    Aarch64Environment, Aarch64Sysroot, LinkControl, LinkError, ToolResolution,
    invoke_captured_tool,
};

const PREFIX: &str = "JAI_AARCH64_CROSS_PREFIX";
const HELP: &str = "install gcc-aarch64-linux-gnu libc6-dev-arm64-cross (Debian/Ubuntu), gcc-aarch64-linux-gnu plus a glibc sysroot (Fedora), aarch64-linux-gnu-gcc (Arch) or cross-aarch64-linux-gnu (Void), or set JAI_AARCH64_CROSS_PREFIX (e.g. /opt/bin/aarch64-linux-gnu-)";

pub(super) enum Source {
    Staged(Aarch64Sysroot),
    Cross(PathBuf),
    Absent(PathBuf),
}

impl Source {
    pub(super) fn discover(environment: &Aarch64Environment) -> Result<Self, LinkError> {
        let prefix = std::env::var_os(PREFIX);
        if prefix.is_none()
            && let Some(sdk) = environment
                .staged_c_sysroot()
                .map_err(LinkError::TargetRuntimeEnvironment)?
        {
            return Ok(Self::Staged(sdk));
        }
        let path = std::env::var_os("PATH")
            .map(|value| std::env::split_paths(&value).collect::<Vec<_>>())
            .unwrap_or_default();
        Self::cross(prefix, &path)
    }

    fn cross(prefix: Option<OsString>, path: &[PathBuf]) -> Result<Self, LinkError> {
        let mut name = prefix.unwrap_or_else(|| "aarch64-linux-gnu-".into());
        name.push("gcc");
        match ToolResolution::discover("aarch64-linux-gnu-gcc", PREFIX, Some(name.clone()), path)
            .resolve()
        {
            Ok(cc) => Ok(Self::Cross(cc)),
            Err(LinkError::ToolNotFound { .. }) => Ok(Self::Absent(name.into())),
            Err(error) => Err(error),
        }
    }

    pub(super) fn resolve(self, control: LinkControl<'_>) -> Result<Aarch64Sysroot, LinkError> {
        match self {
            Self::Staged(sdk) => Ok(sdk),
            Self::Cross(cc) => probe(&cc, control),
            Self::Absent(cc) => Err(unavailable(&cc)),
        }
    }
}

fn unavailable(cc: &Path) -> LinkError {
    LinkError::Target(format!(
        "Linux ARM64 cross toolchain: cannot run `{}`; {HELP}",
        cc.display()
    ))
}

fn probe(cc: &Path, mut control: LinkControl<'_>) -> Result<Aarch64Sysroot, LinkError> {
    let incomplete = |reason: &str| {
        LinkError::Target(format!(
            "Linux ARM64 cross toolchain `{}`: {reason}; {HELP}",
            cc.display()
        ))
    };
    let mut query = |argument: &str| {
        invoke_captured_tool(cc, &[argument.into()], control.reborrow(), |output| {
            if !output.status.success() {
                return Err(incomplete(&format!("GCC query `{argument}` failed")));
            }
            super::compiler_output(output.stdout)
        })
        .map_err(|error| match error {
            LinkError::Spawn { .. } => unavailable(cc),
            other => other,
        })
    };
    let machine = query("-dumpmachine")?;
    let triple = machine.as_encoded_bytes();
    if !triple.starts_with(b"aarch64-") || !triple.ends_with(b"-linux-gnu") {
        return Err(incomplete("expected an AArch64 GNU/Linux GCC"));
    }
    // Debian reports `/` and its libc.so script already uses absolute cross
    // paths. Rebasing those paths under the QEMU guest prefix breaks the link.
    let mut root = PathBuf::from(query("-print-sysroot")?);
    if root.as_os_str().is_empty() {
        root = PathBuf::from("/");
    } else if !root.is_absolute() {
        return Err(incomplete("expected an absolute GCC sysroot"));
    }
    let mut directory = |name: &str, missing: &str| {
        let path = PathBuf::from(query(&format!("-print-file-name={name}"))?);
        // GCC echoes the requested basename on a miss, not a local file.
        if !path.is_absolute() || !crate::path_is_file(&path)? {
            return Err(incomplete(missing));
        }
        std::fs::canonicalize(path.parent().expect("absolute file"))
            .map_err(|error| incomplete(&format!("cannot locate {name}: {error}")))
    };
    let libc_directory = directory("crt1.o", "missing glibc startup object crt1.o")?;
    let guest = guest_prefix(&root, &libc_directory)?;
    if !crate::path_is_file(&guest.join("include/features.h"))?
        && !crate::path_is_file(&guest.join("usr/include/features.h"))?
    {
        return Err(incomplete("missing glibc development headers (features.h)"));
    }
    let gcc_directory = directory("libgcc.a", "missing GCC runtime libgcc.a")?;
    for name in [
        "Scrt1.o",
        "crti.o",
        "crtn.o",
        "libc.so",
        "libc_nonshared.a",
        "libm.so",
        "libdl.a",
        "libpthread.a",
    ] {
        if !crate::path_is_file(&libc_directory.join(name))? {
            return Err(incomplete(&format!(
                "missing glibc development file {name}"
            )));
        }
    }
    if !crate::path_is_file(&gcc_directory.join("libgcc_eh.a"))? {
        return Err(incomplete("missing GCC runtime libgcc_eh.a"));
    }
    let sysroot = Aarch64Sysroot {
        root,
        libc_directory,
        gcc_directory,
    };
    let loader = guest.join("lib/ld-linux-aarch64.so.1");
    let libc = if crate::path_is_file(&sysroot.libc_directory.join("libc.so.6"))? {
        sysroot.libc_directory.join("libc.so.6")
    } else {
        guest.join("lib/libc.so.6")
    };
    sysroot
        .validate_elf(&loader, &libc)
        .map_err(|reason| incomplete(&reason))?;
    Ok(sysroot)
}

fn guest_prefix(root: &Path, libc_directory: &Path) -> Result<PathBuf, LinkError> {
    if root != Path::new("/") {
        return Ok(root.to_owned());
    }
    libc_directory
        .parent()
        .filter(|dir| *dir != Path::new("/") && *dir != Path::new("/usr"))
        .map(Path::to_owned)
        .ok_or_else(|| {
            LinkError::Target(format!(
                "Linux ARM64 cross toolchain: expected a target glibc directory; {HELP}"
            ))
        })
}

pub(crate) fn guest_root(
    distribution: &jai_base::CompilerDistribution,
) -> Result<PathBuf, LinkError> {
    let environment =
        Aarch64Environment::resolve(distribution).map_err(LinkError::TargetRuntimeEnvironment)?;
    let sdk = Source::discover(&environment)?.resolve(LinkControl::default())?;
    guest_prefix(&sdk.root, &sdk.libc_directory)
}

#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    use jai_semantic_model::{FrozenTarget, Target};

    use super::*;
    use crate::c_toolchain::TargetCInputs;
    use crate::execution::tests::arm_image;

    fn driver(path: &Path) {
        fs::write(
            path,
            r#"#!/bin/sh
base=${0%/*}
case "$1" in
    -dumpmachine) echo aarch64-linux-gnu ;;
    -print-sysroot) echo / ;;
    -print-file-name=crt1.o) echo "$base/guest/lib/crt1.o" ;;
    -print-file-name=libgcc.a) echo "$base/gcc/libgcc.a" ;;
    *) exit 2 ;;
esac
"#,
        )
        .unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn installed_arm_cross_toolchain() {
        const HOME: &str = "JAI_TEST_CROSS_HOME";
        if let Some(home) = std::env::var_os(HOME) {
            let home = fs::canonicalize(home).unwrap();
            let home = home.as_path();
            let distribution = jai_base::CompilerDistribution::installed(home).unwrap();
            let environment = Aarch64Environment::resolve(&distribution).unwrap();
            let discover = || {
                TargetCInputs::for_target(
                    &FrozenTarget::of(Target::LinuxArm64),
                    Some(&environment),
                    &mut LinkControl::default(),
                )
            };
            let missing = || discover().err().expect("missing cross inputs").message();
            if std::env::var_os(PREFIX).is_some() {
                // A missing override must not fall through to the working PATH.
                assert!(missing().contains("custom-gcc"));
                driver(&home.join("custom-gcc"));
            }
            let inputs = discover().unwrap();
            assert_eq!(inputs.target_sysroot(), None);
            assert_eq!(
                inputs.file("crt1.o", LinkControl::default()).unwrap(),
                home.join("guest/lib/crt1.o")
            );
            assert_eq!(
                inputs.file("libgcc.a", LinkControl::default()).unwrap(),
                home.join("gcc/libgcc.a")
            );
            assert_eq!(guest_root(&distribution).unwrap(), home.join("guest"));
            if std::env::var_os(PREFIX).is_none() {
                fs::remove_file(home.join("guest/include/features.h")).unwrap();
                assert!(missing().contains("glibc development headers"));
                fs::remove_file(home.join("guest/lib/crt1.o")).unwrap();
                assert!(missing().contains("glibc startup object crt1.o"));
                fs::remove_file(home.join("aarch64-linux-gnu-gcc")).unwrap();
                let error = missing();
                for expected in [
                    "Linux ARM64 cross toolchain",
                    "aarch64-linux-gnu-gcc",
                    "libc6-dev-arm64-cross",
                    "Fedora",
                    "Arch",
                    "Void",
                    PREFIX,
                ] {
                    assert!(error.contains(expected), "{error}");
                }
            }
            return;
        }
        let root = jai_test_support::TestRoot::new("installed-arm-cross");
        for dir in [
            "bin",
            "modules/Preload",
            "guest/include",
            "guest/lib",
            "gcc",
        ] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        for name in [
            "modules/Preload/module.jai",
            "guest/include/features.h",
            "gcc/libgcc.a",
            "gcc/libgcc_eh.a",
        ] {
            fs::write(root.join(name), b"").unwrap();
        }
        for name in [
            "crt1.o",
            "crti.o",
            "crtn.o",
            "Scrt1.o",
            "libc.so",
            "libc.so.6",
            "libc_nonshared.a",
            "libm.so",
            "libpthread.a",
            "libdl.a",
            "ld-linux-aarch64.so.1",
        ] {
            arm_image(&root.join("guest/lib").join(name), None);
        }
        let target = root.join("lib/jai").join(crate::AARCH64_LINUX_TRIPLE);
        fs::create_dir_all(&target).unwrap();
        for name in [
            "libjai_runtime.a",
            "libjai_foreign_support.a",
            "libjai_i128_builtins.a",
        ] {
            fs::write(target.join(name), b"fixture").unwrap();
        }
        let receipt = format!(
            "target={}\n\
             source_hash_xxh3=1111111111111111\n\
             runtime_source_identity={}\n\
             runtime_archive_identity={}\n\
             runtime=libjai_runtime.a\n\
             foreign_support=libjai_foreign_support.a\n\
             i128_builtins=libjai_i128_builtins.a\n",
            crate::AARCH64_LINUX_TRIPLE,
            "a".repeat(64),
            "0".repeat(64),
        );
        fs::write(target.join("runtime.receipt"), receipt).unwrap();
        driver(&root.join("aarch64-linux-gnu-gcc"));
        let mut child = Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                &jai_test_support::child_test_path!(installed_arm_cross_toolchain),
            ])
            .env(HOME, root.path())
            .env("PATH", root.path())
            .env_remove("JAI_AARCH64_SYSROOT");
        assert!(
            child
                .env(PREFIX, root.join("custom-"))
                .status()
                .unwrap()
                .success()
        );
        assert!(child.env_remove(PREFIX).status().unwrap().success());
    }
}
