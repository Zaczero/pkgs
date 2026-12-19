//! Link Linux x86-64 GNU from a foreign host. Use a single relocatable SDK:
//! neither a host C driver nor a guest execution prefix describes these files.

use std::ffi::OsString;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use object::elf;
use object::read::elf::FileHeader;

use super::{LinkControl, LinkError};

pub(super) const VARIABLE: &str = "JAI_LINUX_X64_SYSROOT";

#[derive(Debug)]
pub(super) struct Sysroot {
    pub(super) root: PathBuf,
    libc: PathBuf,
    gcc: PathBuf,
}

impl Sysroot {
    pub(super) fn discover(
        value: Option<OsString>,
        control: &LinkControl<'_>,
    ) -> Result<Self, LinkError> {
        let root = value.map(PathBuf::from).filter(|path| path.is_absolute()).ok_or_else(|| {
            LinkError::Target(format!("Linux x64 cross link: set {VARIABLE} to an absolute x86_64-linux-gnu sysroot with glibc development files and GCC runtime archives"))
        })?;
        let canonical = fs::canonicalize(&root).map_err(|error| invalid(&root, error))?;
        if canonical.parent().is_none() {
            return Err(invalid(
                &root,
                "expected a separate Linux SDK, not a filesystem root",
            ));
        }
        // Keep the user's spelling for LLD. In particular canonicalize on
        // Windows introduces a verbatim prefix, but glibc linker scripts append
        // absolute POSIX names to --sysroot. The SDK must be self-contained;
        // materialize distro symlinks or make them relative within the SDK.
        let require = |path: &Path| {
            control.check_admission()?;
            let resolved = fs::canonicalize(path).map_err(|error| invalid(path, error))?;
            if !resolved.starts_with(&canonical) {
                return Err(invalid(path, "link points outside the Linux SDK"));
            }
            if !crate::path_is_file(path)? {
                return Err(invalid(path, "expected a regular file"));
            }
            Ok(())
        };
        let loader = root.join("lib64/ld-linux-x86-64.so.2");
        require(&loader)?;
        check_elf(&loader, elf::ET_DYN)?;
        let libc = locate(&root, "libc.so")?;
        let shared = locate(&root, "libc.so.6")?.join("libc.so.6");
        require(&shared)?;
        check_elf(&shared, elf::ET_DYN)?;
        for name in ["crt1.o", "Scrt1.o", "crti.o", "crtn.o"] {
            let path = libc.join(name);
            require(&path)?;
            check_elf(&path, elf::ET_REL)?;
        }
        // libc.so and libm.so can be GNU scripts, not ELF images. LLD owns
        // parsing and rebasing their inputs under --sysroot.
        for name in [
            "libc.so",
            "libc_nonshared.a",
            "libm.so",
            "libdl.a",
            "libpthread.a",
        ] {
            require(&libc.join(name))?;
        }
        let parent = root.join("usr/lib/gcc/x86_64-linux-gnu");
        let mut gcc = None;
        for entry in fs::read_dir(&parent).map_err(|error| invalid(&parent, error))? {
            let path = entry.map_err(|error| invalid(&parent, error))?.path();
            if fs::metadata(&path)
                .map_err(|error| invalid(&path, error))?
                .is_dir()
                && gcc.replace(path).is_some()
            {
                return Err(invalid(&parent, "expected a single GCC version directory"));
            }
        }
        let gcc = gcc.ok_or_else(|| invalid(&parent, "missing GCC version directory"))?;
        // LLD owns archive member selection; do not load or scan entire GCC
        // archives while looking up their search directory.
        for name in ["libgcc.a", "libgcc_eh.a"] {
            require(&gcc.join(name))?;
        }
        Ok(Self { root, libc, gcc })
    }

    pub(super) fn file(&self, name: &str) -> PathBuf {
        match name {
            "libgcc.a" | "libgcc_eh.a" => self.gcc.join(name),
            _ => self.libc.join(name),
        }
    }
}

fn locate(root: &Path, name: &str) -> Result<PathBuf, LinkError> {
    const DIRECTORIES: [&str; 6] = [
        "usr/lib/x86_64-linux-gnu",
        "lib/x86_64-linux-gnu",
        "usr/lib64",
        "lib64",
        "usr/lib",
        "lib",
    ];
    for directory in DIRECTORIES {
        let path = root.join(directory);
        if crate::path_is_file(&path.join(name))? {
            return Ok(path);
        }
    }
    Err(invalid(
        root,
        format!("missing {name}; searched {}", DIRECTORIES.join(", ")),
    ))
}

fn check_elf(path: &Path, kind: u16) -> Result<(), LinkError> {
    type Header = elf::FileHeader64<object::Endianness>;
    #[repr(align(8))]
    struct Buffer([u8; size_of::<Header>()]);
    let mut bytes = Buffer([0; size_of::<Header>()]);
    fs::File::open(path)
        .and_then(|mut file| file.read_exact(&mut bytes.0))
        .map_err(|error| invalid(path, error))?;
    let header = Header::parse(bytes.0.as_slice()).map_err(|error| invalid(path, error))?;
    let endian = header.endian().map_err(|error| invalid(path, error))?;
    if endian != object::Endianness::Little
        || header.e_machine(endian) != elf::EM_X86_64
        || header.e_type(endian) != kind
    {
        return Err(invalid(
            path,
            if kind == elf::ET_REL {
                "expected an x86-64 ELF startup object"
            } else {
                "expected an x86-64 ELF shared library"
            },
        ));
    }
    Ok(())
}

fn invalid(path: &Path, reason: impl std::fmt::Display) -> LinkError {
    LinkError::Target(format!(
        "Linux x64 cross link: invalid {VARIABLE} input {}: {reason}",
        path.display()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::c_toolchain::{CInputSource, TargetCInputs};

    fn image(kind: u16, machine: u16) -> [u8; 64] {
        let mut bytes = [0; 64];
        bytes[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
        bytes[16..18].copy_from_slice(&kind.to_le_bytes());
        bytes[18..20].copy_from_slice(&machine.to_le_bytes());
        bytes[20..24].copy_from_slice(&1u32.to_le_bytes());
        bytes[52..54].copy_from_slice(&64u16.to_le_bytes());
        bytes
    }

    #[test]
    fn explicit_sdk_supplies_only_target_directories_and_checks_machine() {
        let temp = jai_test_support::TestRoot::new("linux-x64-sdk");
        let root = temp.join("Linux SDK ü");
        let libc = root.join("usr/lib/x86_64-linux-gnu");
        let gcc = root.join("usr/lib/gcc/x86_64-linux-gnu/13");
        let shared = root.join("lib/x86_64-linux-gnu");
        for path in [&libc, &gcc, &shared, &root.join("lib64")] {
            fs::create_dir_all(path).unwrap();
        }
        let loader = root.join("lib64/ld-linux-x86-64.so.2");
        let so = shared.join("libc.so.6");
        for path in [&loader, &so] {
            fs::write(path, image(elf::ET_DYN, elf::EM_X86_64)).unwrap();
        }
        for name in ["crt1.o", "Scrt1.o", "crti.o", "crtn.o"] {
            fs::write(libc.join(name), image(elf::ET_REL, elf::EM_X86_64)).unwrap();
        }
        fs::write(
            libc.join("libc.so"),
            "GROUP ( /lib/x86_64-linux-gnu/libc.so.6 )",
        )
        .unwrap();
        fs::write(libc.join("libm.so"), "GROUP ( libm.so.6 )").unwrap();
        for name in ["libc_nonshared.a", "libdl.a", "libpthread.a"] {
            fs::write(libc.join(name), b"!<arch>\n").unwrap();
        }
        for name in ["libgcc.a", "libgcc_eh.a"] {
            fs::write(gcc.join(name), b"!<arch>\n").unwrap();
        }
        let discover =
            || Sysroot::discover(Some(root.clone().into_os_string()), &LinkControl::default());
        let inputs = TargetCInputs(CInputSource::LinuxX64(discover().unwrap()));
        assert_eq!(inputs.target_sysroot(), Some(root.as_path()));
        assert_eq!(
            inputs.file("Scrt1.o", LinkControl::default()).unwrap(),
            libc.join("Scrt1.o")
        );
        for (named, expected) in [(true, [&libc, &gcc]), (false, [&gcc, &libc])] {
            let dirs = inputs
                .runtime_directories(
                    named,
                    jai_base::WorkerCap::single(),
                    &mut LinkControl::default(),
                )
                .unwrap();
            assert_eq!(dirs, expected.map(Clone::clone));
        }
        for (path, kind) in [
            (loader, elf::ET_DYN),
            (so, elf::ET_DYN),
            (libc.join("Scrt1.o"), elf::ET_REL),
        ] {
            fs::write(&path, image(kind, elf::EM_AARCH64)).unwrap();
            let message = discover().unwrap_err().message();
            assert!(
                message.contains("x86-64") && message.contains(&path.display().to_string()),
                "{message}"
            );
            fs::write(path, image(kind, elf::EM_X86_64)).unwrap();
        }
        #[cfg(unix)]
        {
            let archive = gcc.join("libgcc.a");
            fs::rename(&archive, temp.join("outside.a")).unwrap();
            std::os::unix::fs::symlink(temp.join("outside.a"), &archive).unwrap();
            assert!(
                discover()
                    .unwrap_err()
                    .message()
                    .contains("outside the Linux SDK")
            );
            fs::remove_file(&archive).unwrap();
            fs::rename(temp.join("outside.a"), &archive).unwrap();
        }
        fs::remove_file(gcc.join("libgcc_eh.a")).unwrap();
        assert!(discover().unwrap_err().message().contains("libgcc_eh.a"));
    }

    #[test]
    fn no_implicit_sysroot() {
        for value in [None, Some("".into()), Some("relative".into())] {
            let error = Sysroot::discover(value, &LinkControl::default()).unwrap_err();
            assert!(error.message().contains(VARIABLE));
        }
    }
}
