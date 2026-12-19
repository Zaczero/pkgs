//! Execute linked images natively, or Linux ARM64 via QEMU on Linux x64.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

use jai_base::DistributionLayout;
use jai_semantic_model::Target;
use object::read::elf::{FileHeader, ProgramHeader};
use object::read::macho::{FatArch, MachHeader, MachOFatFile};
use object::{FileKind, LittleEndian, ReadRef, macho};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionHost {
    Native,
    QemuAarch64 {
        executable: PathBuf,
        /// Static images do not require a target loader or C library.
        sysroot: Option<PathBuf>,
    },
}

/// Inputs to target execution discovery, captured without changing the host
/// compiler's environment.
#[derive(Clone, Debug)]
pub struct ExecutionOptions {
    pub qemu_aarch64: Option<OsString>,
    pub aarch64_sysroot: Option<PathBuf>,
    pub path: Vec<PathBuf>,
    pub managed_qemu: Option<PathBuf>,
    pub managed_sysroot: PathBuf,
}

impl ExecutionOptions {
    pub fn capture() -> Self {
        Self {
            qemu_aarch64: std::env::var_os("JAI_QEMU_AARCH64"),
            aarch64_sysroot: std::env::var_os("JAI_AARCH64_SYSROOT").map(PathBuf::from),
            path: std::env::var_os("PATH")
                .map(|path| std::env::split_paths(&path).collect())
                .unwrap_or_default(),
            managed_qemu: None,
            managed_sysroot: PathBuf::new(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ExecutionError {
    #[error("cannot execute {}: {message}", path.display())]
    Image { path: PathBuf, message: String },
    #[error("cannot execute {} output on {}; use a host for that target", target.name(), Target::HOST.name())]
    Unsupported { target: Target },
    #[error(
        "built linux-arm64 output `{}`, but {message}; {} or set `JAI_QEMU_AARCH64` to its executable path",
        program.display(),
        if *layout == DistributionLayout::Installed { "install qemu-aarch64" } else { "install qemu-aarch64 (qemu-user) or run tools/setup-aarch64.sh" },
    )]
    Runner {
        program: PathBuf,
        layout: DistributionLayout,
        searched: Vec<PathBuf>,
        message: String,
    },
    #[error(
        "built linux-arm64 output {}, but cannot execute it with sysroot {}: {message}; {}set JAI_AARCH64_SYSROOT to a complete AArch64 sysroot",
        program.display(), path.display(),
        if *layout == DistributionLayout::Installed { "" } else { "run `python3 tools/setup_source.py --aarch64`, tools/setup-aarch64.sh or " },
    )]
    Sysroot {
        program: PathBuf,
        layout: DistributionLayout,
        path: PathBuf,
        message: String,
    },
    #[error("built linux-arm64 output {}, but cannot execute it: {message}", program.display())]
    RuntimeEnvironment { program: PathBuf, message: String },
}

pub fn execution_command(
    program: &Path,
    distribution: &jai_base::CompilerDistribution,
) -> Result<Command, ExecutionError> {
    Ok(ExecutionHost::resolve_for_distribution(program, distribution)?.command(program))
}

impl ExecutionHost {
    pub fn resolve_for_distribution(
        program: &Path,
        distribution: &jai_base::CompilerDistribution,
    ) -> Result<Self, ExecutionError> {
        Self::resolve(program, None, distribution)
    }

    /// Check the published target as well as the image: a custom linker can
    /// produce a valid executable for a different platform than requested.
    pub fn resolve_published(
        program: &Path,
        target: Target,
        distribution: &jai_base::CompilerDistribution,
    ) -> Result<Self, ExecutionError> {
        Self::resolve(program, Some(target), distribution)
    }

    fn resolve(
        program: &Path,
        expected: Option<Target>,
        distribution: &jai_base::CompilerDistribution,
    ) -> Result<Self, ExecutionError> {
        Self::resolve_image(program, expected, distribution.layout(), |hosted| {
            let mut options = ExecutionOptions::capture();
            options.managed_qemu = crate::Aarch64Environment::managed_qemu_for(distribution);
            if hosted && options.aarch64_sysroot.is_none() {
                options.managed_sysroot = crate::c_toolchain::aarch64::guest_root(distribution)
                    .map_err(|error| ExecutionError::RuntimeEnvironment {
                        program: program.to_owned(),
                        message: error.message(),
                    })?;
            }
            Ok(options)
        })
    }

    pub fn resolve_with(
        program: &Path,
        options: &ExecutionOptions,
    ) -> Result<Self, ExecutionError> {
        Self::resolve_image(program, None, DistributionLayout::Development, |_| {
            Ok(options.clone())
        })
    }

    fn resolve_image(
        program: &Path,
        expected: Option<Target>,
        layout: DistributionLayout,
        options: impl FnOnce(bool) -> Result<ExecutionOptions, ExecutionError>,
    ) -> Result<Self, ExecutionError> {
        let file = std::fs::File::open(program).map_err(|error| ExecutionError::Image {
            path: program.to_owned(),
            message: error.to_string(),
        })?;
        let cache = object::read::ReadCache::new(file);
        let fail = |message| ExecutionError::Image {
            path: program.to_owned(),
            message,
        };
        let image = inspect(&cache, expected.unwrap_or(Target::HOST))
            .map_err(|error| fail(error.to_string()))?;
        if let Some(expected) = expected
            && expected != image.target
        {
            return Err(fail(format!(
                "expected {} output, found {}",
                expected.name(),
                image.target.name()
            )));
        }
        if image.target == Target::HOST {
            // Command interprets batch filenames via cmd, even for an image
            // whose headers we have identified as PE.
            #[cfg(windows)]
            if program.extension().is_some_and(|ext| {
                ext.eq_ignore_ascii_case(std::ffi::OsStr::new("bat"))
                    || ext.eq_ignore_ascii_case(std::ffi::OsStr::new("cmd"))
            }) {
                return Err(fail(
                    "cannot launch a PE executable with a batch file extension".into(),
                ));
            }
            return Ok(Self::Native);
        }
        #[cfg(target_os = "linux")]
        if image.target == Target::LinuxArm64 && Target::HOST == Target::LinuxX64 {
            use std::os::unix::ffi::OsStrExt;
            let interpreter = image
                .interpreter
                .map(|path| Path::new(std::ffi::OsStr::from_bytes(path)));
            let options = options(interpreter.is_some())?;
            let executable = resolve_runner(program, layout, &options)?;
            let sysroot = interpreter
                .map(|interpreter| resolve_sysroot(program, layout, &options, interpreter))
                .transpose()?;
            return Ok(Self::QemuAarch64 {
                executable,
                sysroot,
            });
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (layout, options, image.interpreter);
        Err(ExecutionError::Unsupported {
            target: image.target,
        })
    }
}

impl ExecutionHost {
    /// Construct the child only. Stream policy, deadlines and reaping belong
    /// to the caller's existing process lifecycle owner.
    pub fn command(&self, program: &Path) -> Command {
        // A bare filename was inspected relative to this directory, not
        // searched on PATH. It must not be interpreted as a QEMU option either.
        let local;
        let program: &Path = if program.parent() == Some(Path::new("")) {
            local = Path::new(".").join(program);
            &local
        } else {
            program
        };
        match self {
            Self::Native => Command::new(program),
            Self::QemuAarch64 {
                executable,
                sysroot,
            } => {
                let mut command = Command::new(executable);
                if let Some(sysroot) = sysroot {
                    command.arg("-L").arg(sysroot);
                    // QEMU's -E/-U modify the guest environment, not the host
                    // loader environment QEMU itself needs.
                    command.args([
                        "-E",
                        "LD_LIBRARY_PATH=/lib:/usr/lib:/lib64:/usr/lib64",
                        "-U",
                        "LD_PRELOAD",
                    ]);
                }
                command.arg(program);
                command
            },
        }
    }
}

// Inspect just the headers needed to choose a host. Loading, relocations and
// code signing remain the OS loader's job, not a second link validation pass.
struct Image<'a> {
    target: Target,
    interpreter: Option<&'a [u8]>,
}

type Inspection<T> = Result<T, Box<dyn std::error::Error>>;
type ImageFile = object::read::ReadCache<std::fs::File>;

fn inspect(file: &ImageFile, preferred: Target) -> Inspection<Image<'_>> {
    let target = match FileKind::parse(file)? {
        FileKind::Elf64 => return linux_image(file),
        FileKind::Pe64 => windows_image(file)?,
        FileKind::MachO64 => macos_image(file, None)?,
        FileKind::MachOFat32 => universal_image::<macho::FatArch32>(file, preferred)?,
        FileKind::MachOFat64 => universal_image::<macho::FatArch64>(file, preferred)?,
        kind => {
            return Err(
                format!("expected a 64-bit ELF, PE or Mach-O executable, found {kind:?}").into(),
            );
        },
    };
    Ok(Image {
        target,
        interpreter: None,
    })
}

fn linux_image(file: &ImageFile) -> Inspection<Image<'_>> {
    use object::elf;
    let header = elf::FileHeader64::<LittleEndian>::parse(file)?;
    let endian = header.endian()?;
    if header.e_ehsize(endian) as usize != std::mem::size_of_val(header)
        || header.e_version(endian) != u32::from(elf::EV_CURRENT)
        || !matches!(
            header.e_ident().os_abi,
            elf::ELFOSABI_NONE | elf::ELFOSABI_LINUX
        )
        || !matches!(header.e_type(endian), elf::ET_EXEC | elf::ET_DYN)
    {
        return Err("expected a Linux ELF executable".into());
    }
    let target = match header.e_machine(endian) {
        elf::EM_X86_64 => Target::LinuxX64,
        elf::EM_AARCH64 => Target::LinuxArm64,
        machine => return Err(format!("unsupported ELF machine {machine}").into()),
    };
    let mut interpreter = None;
    let mut executable = false;
    let len = file.len().map_err(|_| "cannot determine ELF size")?;
    for segment in header.program_headers(endian, file)? {
        if segment.p_type(endian) == elf::PT_LOAD && segment.p_flags(endian) & elf::PF_X != 0 {
            let (offset, size) = segment.file_range(endian);
            if offset.checked_add(size).is_none_or(|end| end > len) {
                return Err("truncated executable ELF segment".into());
            }
            executable |= header
                .e_entry(endian)
                .checked_sub(segment.p_vaddr(endian))
                .is_some_and(|entry| entry < size);
        }
        if let Some(path) = segment.interpreter(endian, file)?
            && (path.is_empty() || interpreter.replace(path).is_some())
        {
            return Err("empty or duplicate ELF interpreter".into());
        }
    }
    if header.e_entry(endian) == 0 || !executable {
        return Err("ELF entry point is not in an executable segment".into());
    }
    Ok(Image {
        target,
        interpreter,
    })
}

fn windows_image(file: &ImageFile) -> Inspection<Target> {
    use object::pe;
    use object::read::pe::{ImageNtHeaders, ImageOptionalHeader};
    let mut offset = pe::ImageDosHeader::parse(file)?.nt_headers_offset().into();
    let (nt, _) = pe::ImageNtHeaders64::parse(file, &mut offset)?;
    let coff = nt.file_header();
    let target = match coff.machine.get(LittleEndian) {
        pe::IMAGE_FILE_MACHINE_AMD64 => Target::WindowsX64,
        pe::IMAGE_FILE_MACHINE_ARM64 => Target::WindowsArm64,
        machine => return Err(format!("unsupported PE machine {machine:#x}").into()),
    };
    let flags = coff.characteristics.get(LittleEndian);
    let optional = nt.optional_header();
    if flags & (pe::IMAGE_FILE_DLL | pe::IMAGE_FILE_EXECUTABLE_IMAGE)
        != pe::IMAGE_FILE_EXECUTABLE_IMAGE
        || !matches!(
            optional.subsystem(),
            pe::IMAGE_SUBSYSTEM_WINDOWS_GUI | pe::IMAGE_SUBSYSTEM_WINDOWS_CUI
        )
    {
        return Err("expected a Windows PE executable".into());
    }
    let entry = optional.address_of_entry_point();
    let len = file.len().map_err(|_| "cannot determine PE size")?;
    if entry == 0
        || !nt.sections(file, offset)?.iter().any(|section| {
            let size = section.size_of_raw_data.get(LittleEndian);
            section.characteristics.get(LittleEndian) & pe::IMAGE_SCN_MEM_EXECUTE != 0
                && entry
                    .checked_sub(section.virtual_address.get(LittleEndian))
                    .is_some_and(|rva| rva < size)
                && u64::from(section.pointer_to_raw_data.get(LittleEndian)) + u64::from(size) <= len
        })
    {
        return Err("PE entry point is not in an executable section".into());
    }
    Ok(target)
}

fn universal_image<F: FatArch>(file: &ImageFile, preferred: Target) -> Inspection<Target> {
    let fat = MachOFatFile::<F>::parse(file)?;
    let cpu = match preferred {
        Target::MacosArm64 => macho::CPU_TYPE_ARM64,
        Target::MacosX64 => macho::CPU_TYPE_X86_64,
        _ => return Err("macOS universal executable requires a macOS target and host".into()),
    };
    let slice = fat
        .arches()
        .iter()
        .find(|arch| arch.cputype() == cpu)
        .ok_or_else(|| format!("universal executable has no {} slice", preferred.name()))?;
    let (offset, size) = slice.file_range();
    let len = file
        .len()
        .map_err(|_| "cannot determine universal binary size")?;
    if offset.checked_add(size).is_none_or(|end| end > len) {
        return Err("invalid universal executable slice range".into());
    }
    macos_image(file.range(offset, size), Some((cpu, slice.cpusubtype())))
}

fn macos_image<'a>(data: impl ReadRef<'a>, slice: Option<(u32, u32)>) -> Inspection<Target> {
    let header = macho::MachHeader64::<LittleEndian>::parse(data, 0)?;
    let endian = header.endian()?;
    let cpu = header.cputype(endian);
    if slice.is_some_and(|arch| arch != (cpu, header.cpusubtype(endian))) {
        return Err("Mach-O header disagrees with universal slice architecture".into());
    }
    if header.filetype(endian) != macho::MH_EXECUTE {
        return Err("expected a Mach-O executable".into());
    }
    let target = match cpu {
        macho::CPU_TYPE_X86_64 => Target::MacosX64,
        macho::CPU_TYPE_ARM64 => Target::MacosArm64,
        _ => return Err(format!("unsupported Mach-O CPU {cpu:#x}").into()),
    };
    let mut macos = false;
    let mut entry = false;
    for command in header.load_commands(endian, data, 0)? {
        let command = command?;
        match command.cmd() {
            macho::LC_BUILD_VERSION => {
                let version = command.data::<macho::BuildVersionCommand<LittleEndian>>()?;
                if version.platform.get(endian) != macho::PLATFORM_MACOS {
                    return Err("Mach-O executable is not for macOS".into());
                }
                macos = true;
            },
            macho::LC_VERSION_MIN_MACOSX => {
                command.data::<macho::VersionMinCommand<LittleEndian>>()?;
                macos = true;
            },
            macho::LC_VERSION_MIN_IPHONEOS
            | macho::LC_VERSION_MIN_TVOS
            | macho::LC_VERSION_MIN_WATCHOS => {
                return Err("Mach-O executable is not for macOS".into());
            },
            macho::LC_MAIN => {
                let main = command.data::<macho::EntryPointCommand<LittleEndian>>()?;
                let len = data.len().map_err(|_| "cannot determine Mach-O size")?;
                entry = (1..len).contains(&main.entryoff.get(endian));
            },
            macho::LC_UNIXTHREAD => {
                entry = command
                    .unix_thread()?
                    .is_some_and(|(_, state)| !state.is_empty())
            },
            _ => (),
        }
    }
    if !macos || !entry {
        return Err("expected a macOS Mach-O executable with an entry point".into());
    }
    Ok(target)
}

#[cfg(target_os = "linux")]
fn resolve_runner(
    program: &Path,
    layout: DistributionLayout,
    options: &ExecutionOptions,
) -> Result<PathBuf, ExecutionError> {
    let fail = |searched, message| ExecutionError::Runner {
        program: program.to_owned(),
        layout,
        searched,
        message,
    };
    let candidates = if let Some(executable) = &options.qemu_aarch64 {
        let executable = PathBuf::from(executable);
        if executable.components().count() > 1 {
            vec![executable]
        } else {
            if options.path.is_empty() {
                return Err(fail(
                    vec![executable],
                    "configured runner cannot be found because PATH is empty".into(),
                ));
            }
            options
                .path
                .iter()
                .map(|path| path.join(&executable))
                .collect()
        }
    } else {
        options
            .path
            .iter()
            .map(|path| path.join("qemu-aarch64"))
            .chain(options.managed_qemu.iter().cloned())
            .collect()
    };
    for candidate in &candidates {
        let Some(metadata) =
            jai_base::if_present(std::fs::metadata(candidate)).map_err(|error| {
                fail(
                    vec![candidate.clone()],
                    format!("cannot use `{}`: {error}", candidate.display()),
                )
            })?
        else {
            continue;
        };
        if metadata.is_file() {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o111 == 0 {
                return Err(fail(
                    vec![candidate.clone()],
                    format!(
                        "selected runner is not executable: `{}`",
                        candidate.display()
                    ),
                ));
            }
            return std::fs::canonicalize(candidate).map_err(|error| {
                fail(
                    vec![candidate.clone()],
                    format!("cannot use `{}`: {error}", candidate.display()),
                )
            });
        }
    }
    let message = if let Some(executable) = &options.qemu_aarch64 {
        format!(
            "configured runner `{}` was not found",
            Path::new(executable).display()
        )
    } else {
        "`qemu-aarch64` was not found on `PATH`".into()
    };
    Err(fail(candidates, message))
}

#[cfg(target_os = "linux")]
fn resolve_sysroot(
    program: &Path,
    layout: DistributionLayout,
    options: &ExecutionOptions,
    interpreter: &Path,
) -> Result<PathBuf, ExecutionError> {
    let sysroot = options
        .aarch64_sysroot
        .clone()
        .unwrap_or_else(|| options.managed_sysroot.clone());
    let fail = |message| ExecutionError::Sysroot {
        program: program.to_owned(),
        layout,
        path: sysroot.clone(),
        message,
    };
    let relative = interpreter.strip_prefix("/").map_err(|_| {
        fail(format!(
            "ELF interpreter is not absolute: {}",
            interpreter.display()
        ))
    })?;
    if relative
        .components()
        .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        return Err(fail(format!(
            "invalid ELF interpreter path: {}",
            interpreter.display()
        )));
    }
    validate_arm_library(&sysroot.join(relative)).map_err(fail)?;
    if interpreter
        .file_name()
        .is_some_and(|name| name == "ld-linux-aarch64.so.1")
    {
        let mut libc = None;
        for directory in ["lib", "usr/lib", "lib64", "usr/lib64"] {
            let path = sysroot.join(directory).join("libc.so.6");
            if jai_base::if_present(std::fs::metadata(&path))
                .map_err(|error| fail(format!("cannot inspect {}: {error}", path.display())))?
                .is_some_and(|metadata| metadata.is_file())
            {
                libc = Some(path);
                break;
            }
        }
        let libc = libc.ok_or_else(|| fail("target libc.so.6 is missing".into()))?;
        validate_arm_library(&libc).map_err(fail)?;
    }
    // -L paths must survive a caller changing the child's working directory.
    std::fs::canonicalize(&sysroot).map_err(|error| fail(error.to_string()))
}

#[cfg(any(test, target_os = "linux"))]
fn validate_arm_library(path: &Path) -> Result<(), String> {
    use object::read::elf::ElfFile64;
    use object::{Architecture, Object};
    let file = std::fs::File::open(path)
        .map_err(|error| format!("cannot read target library {}: {error}", path.display()))?;
    let cache = object::read::ReadCache::new(file);
    let image = ElfFile64::<object::Endianness, _>::parse(&cache)
        .map_err(|error| format!("invalid target library {}: {error}", path.display()))?;
    if image.architecture() != Architecture::Aarch64 {
        return Err(format!(
            "target library {} is {:?}, expected AArch64",
            path.display(),
            image.architecture()
        ));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn options(root: &Path) -> ExecutionOptions {
        ExecutionOptions {
            qemu_aarch64: None,
            aarch64_sysroot: None,
            path: Vec::new(),
            managed_qemu: Some(root.join("bin/qemu-aarch64")),
            managed_sysroot: root.join("sysroot"),
        }
    }

    // ELF64 little-endian ET_EXEC; these fixtures pin ELF architecture and
    // interpreter admission, not an executable instruction stream.
    pub(crate) fn arm_image(path: &Path, interpreter: Option<&str>) {
        let mut bytes = vec![0; 64];
        bytes[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
        bytes[16..18].copy_from_slice(&2u16.to_le_bytes());
        bytes[18..20].copy_from_slice(&183u16.to_le_bytes());
        bytes[20..24].copy_from_slice(&1u32.to_le_bytes());
        bytes[52..54].copy_from_slice(&64u16.to_le_bytes());
        bytes[54..56].copy_from_slice(&56u16.to_le_bytes());
        bytes[58..60].copy_from_slice(&64u16.to_le_bytes());
        bytes[24..32].copy_from_slice(&0x400000u64.to_le_bytes());
        bytes[32..40].copy_from_slice(&64u64.to_le_bytes());
        bytes[56..58].copy_from_slice(&1u16.to_le_bytes());
        bytes.resize(120, 0);
        bytes[64..68].copy_from_slice(&object::elf::PT_LOAD.to_le_bytes());
        bytes[68..72].copy_from_slice(&object::elf::PF_X.to_le_bytes());
        bytes[80..88].copy_from_slice(&0x400000u64.to_le_bytes());
        bytes[96..104].copy_from_slice(&120u64.to_le_bytes());
        bytes[104..112].copy_from_slice(&120u64.to_le_bytes());
        if let Some(interpreter) = interpreter {
            bytes[56..58].copy_from_slice(&2u16.to_le_bytes());
            bytes.resize(176, 0);
            bytes[120..124].copy_from_slice(&object::elf::PT_INTERP.to_le_bytes());
            bytes[128..136].copy_from_slice(&176u64.to_le_bytes());
            bytes[152..160].copy_from_slice(&((interpreter.len() + 1) as u64).to_le_bytes());
            bytes.extend_from_slice(interpreter.as_bytes());
            bytes.push(0);
        }
        std::fs::write(path, bytes).unwrap();
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    use std::os::unix::fs::PermissionsExt;

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn runner(root: &Path) -> PathBuf {
        let bin = root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let runner = bin.join("qemu-aarch64");
        std::fs::write(&runner, b"#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&runner, std::fs::Permissions::from_mode(0o755)).unwrap();
        runner
    }

    #[test]
    fn arm_library_requires_the_declared_program_headers() {
        let root = jai_test_support::TestRoot::new("arm-truncated-library");
        let library = root.join("libc.so.6");
        arm_image(&library, Some("/lib/ld-linux-aarch64.so.1"));
        validate_arm_library(&library).unwrap();
        // Keep the correct machine but truncate before the first program header.
        std::fs::File::options()
            .write(true)
            .open(&library)
            .unwrap()
            .set_len(64)
            .unwrap();
        let error = validate_arm_library(&library).unwrap_err();
        assert!(error.contains("invalid target library"), "{error}");
    }

    #[test]
    fn native_execution_does_not_discover_target_environment() {
        let program = std::env::current_exe().unwrap();
        let root = jai_test_support::TestRoot::new("native-execution-isolation");
        let mut options = options(root.path());
        options.qemu_aarch64 = Some(root.join("missing-qemu").into_os_string());
        options.aarch64_sysroot = Some(root.join("missing-sysroot"));
        let host = ExecutionHost::resolve_with(&program, &options).unwrap();
        assert_eq!(host, ExecutionHost::Native);
        let command = host.command(&program);
        assert_eq!(command.get_program(), program.as_os_str());
        assert_eq!(command.get_args().count(), 0);
        assert_eq!(command.get_envs().count(), 0);
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn static_arm_image_requires_runner_but_not_sysroot() {
        let root = jai_test_support::TestRoot::new("static-arm-execution");
        let program = root.join("program with spaces");
        arm_image(&program, None);
        let runner = runner(root.path());
        let mut options = options(root.path());
        options.managed_qemu = Some(runner.clone());
        options.aarch64_sysroot = Some(root.join("absent"));
        let host = ExecutionHost::resolve_with(&program, &options).unwrap();
        let mut command = host.command(&program);
        command.arg("argument with spaces");
        assert_eq!(command.get_program(), runner.as_os_str());
        assert_eq!(command.get_args().collect::<Vec<_>>(), [
            program.as_os_str(),
            std::ffi::OsStr::new("argument with spaces")
        ]);
        assert_eq!(command.get_envs().count(), 0);
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn installed_static_arm_command_needs_only_a_runner() {
        // Isolate the public command's environment without mutating other tests.
        const CHILD: &str = "JAI_TEST_STATIC_ARM_HOME";
        if let Some(home) = std::env::var_os(CHILD) {
            let home = Path::new(&home);
            let distribution = jai_base::CompilerDistribution::installed(home).unwrap();
            let program = home.join("static program");
            let mut command = execution_command(&program, &distribution).unwrap();
            assert_eq!(command.get_program(), home.join("bin/qemu-aarch64"));
            assert_eq!(
                command.get_args().collect::<Vec<_>>(),
                [program.as_os_str()]
            );
            assert!(command.status().unwrap().success());
            std::fs::remove_file(command.get_program()).unwrap();
            let error = execution_command(&program, &distribution)
                .unwrap_err()
                .to_string();
            for expected in [
                "linux-arm64",
                &program.display().to_string(),
                "install qemu-aarch64",
                "JAI_QEMU_AARCH64",
            ] {
                assert!(error.contains(expected), "{error}");
            }
            assert!(!error.contains("tools/setup-aarch64.sh"), "{error}");
            return;
        }
        let root = jai_test_support::TestRoot::new("installed-static-arm");
        std::fs::create_dir_all(root.join("modules/Preload")).unwrap();
        std::fs::write(root.join("modules/Preload/module.jai"), b"").unwrap();
        arm_image(&root.join("static program"), None);
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &jai_test_support::child_test_path!(
                    installed_static_arm_command_needs_only_a_runner
                ),
            ])
            .env(CHILD, root.path())
            .env("JAI_QEMU_AARCH64", runner(root.path()))
            .env("JAI_AARCH64_SYSROOT", root.join("absent"))
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn runner_diagnostic_does_not_dump_path() {
        let mut options = options(Path::new("/absent"));
        options.path = vec!["/private/search/root".into(), "/another/root".into()];
        let error = resolve_runner(Path::new("app"), DistributionLayout::Installed, &options)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("`PATH`") && !error.contains("/private/search/root"),
            "{error}"
        );
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn explicit_missing_runner_never_falls_back_to_sdk() {
        let root = jai_test_support::TestRoot::new("missing-arm-runner");
        let program = root.join("program");
        arm_image(&program, None);
        runner(root.path());
        let mut options = options(root.path());
        let missing = root.join("absent-runner");
        options.qemu_aarch64 = Some(missing.clone().into_os_string());
        let error = ExecutionHost::resolve_with(&program, &options).unwrap_err();
        assert!(
            matches!(&error, ExecutionError::Runner { searched, .. } if searched == &[missing])
        );
        assert!(error.to_string().contains("JAI_QEMU_AARCH64"), "{error}");
        assert!(
            error.to_string().contains("tools/setup-aarch64.sh"),
            "{error}"
        );
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn selected_nonexecutable_runner_is_an_environment_error() {
        let root = jai_test_support::TestRoot::new("nonexecutable-arm-runner");
        let program = root.join("program");
        arm_image(&program, None);
        let selected = runner(root.path());
        std::fs::set_permissions(&selected, std::fs::Permissions::from_mode(0o644)).unwrap();
        let mut options = options(root.path());
        options.managed_qemu = Some(selected.clone());
        let error = ExecutionHost::resolve_with(&program, &options).unwrap_err();
        assert!(matches!(&error, ExecutionError::Runner { .. }));
        assert!(error.to_string().contains("not executable"), "{error}");
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn hosted_arm_image_rejects_missing_or_host_architecture_loader() {
        let root = jai_test_support::TestRoot::new("arm-loader-admission");
        let program = root.join("program");
        arm_image(&program, Some("/lib/ld-linux-aarch64.so.1"));
        runner(root.path());
        let options = options(root.path());
        let error = ExecutionHost::resolve_with(&program, &options).unwrap_err();
        assert!(
            error.to_string().contains("ld-linux-aarch64.so.1"),
            "{error}"
        );
        assert!(error.to_string().contains("JAI_AARCH64_SYSROOT"), "{error}");
        std::fs::create_dir_all(root.join("sysroot/lib")).unwrap();
        std::fs::copy(
            std::env::current_exe().unwrap(),
            root.join("sysroot/lib/ld-linux-aarch64.so.1"),
        )
        .unwrap();
        let error = ExecutionHost::resolve_with(&program, &options).unwrap_err();
        assert!(error.to_string().contains("expected AArch64"), "{error}");
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn hosted_command_keeps_target_library_paths_in_guest_arguments() {
        let root = jai_test_support::TestRoot::new("arm-guest-environment");
        let program = root.join("program");
        arm_image(&program, Some("/lib/ld-linux-aarch64.so.1"));
        runner(root.path());
        std::fs::create_dir_all(root.join("sysroot/lib")).unwrap();
        arm_image(&root.join("sysroot/lib/ld-linux-aarch64.so.1"), None);
        arm_image(&root.join("sysroot/lib/libc.so.6"), None);
        let options = options(root.path());
        let host = ExecutionHost::resolve_with(&program, &options).unwrap();
        let command = host.command(&program);
        let args = command.get_args().collect::<Vec<_>>();
        assert_eq!(args[0], "-L");
        assert_eq!(
            args[1],
            std::fs::canonicalize(root.join("sysroot")).unwrap()
        );
        assert_eq!(args[2], "-E");
        assert_eq!(args[3], "LD_LIBRARY_PATH=/lib:/usr/lib:/lib64:/usr/lib64");
        assert_eq!(args[4], "-U");
        assert_eq!(args[5], "LD_PRELOAD");
        assert_eq!(args[6], program.as_os_str());
        assert_eq!(command.get_envs().count(), 0);
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn explicit_sysroot_never_falls_back_and_requires_target_libc() {
        let root = jai_test_support::TestRoot::new("arm-explicit-sysroot");
        let program = root.join("program");
        arm_image(&program, Some("/lib/ld-linux-aarch64.so.1"));
        runner(root.path());
        std::fs::create_dir_all(root.join("sysroot/lib")).unwrap();
        arm_image(&root.join("sysroot/lib/ld-linux-aarch64.so.1"), None);
        arm_image(&root.join("sysroot/lib/libc.so.6"), None);
        let mut options = options(root.path());
        let sysroot = root.join("explicit-sysroot");
        options.aarch64_sysroot = Some(sysroot.clone());
        let error = ExecutionHost::resolve_with(&program, &options).unwrap_err();
        assert!(matches!(&error, ExecutionError::Sysroot { path, .. } if path == &sysroot));
        assert!(
            error.to_string().contains("cannot read target library"),
            "{error}"
        );
        std::fs::create_dir_all(sysroot.join("lib")).unwrap();
        arm_image(&sysroot.join("lib/ld-linux-aarch64.so.1"), None);
        let error = ExecutionHost::resolve_with(&program, &options).unwrap_err();
        assert!(
            error.to_string().contains("libc.so.6 is missing"),
            "{error}"
        );
        std::fs::copy(
            std::env::current_exe().unwrap(),
            sysroot.join("lib/libc.so.6"),
        )
        .unwrap();
        let error = ExecutionHost::resolve_with(&program, &options).unwrap_err();
        assert!(error.to_string().contains("expected AArch64"), "{error}");
    }

    #[test]
    fn bare_native_name_is_not_a_path_search() {
        let command = ExecutionHost::Native.command(Path::new("program.exe"));
        assert_eq!(
            command.get_program(),
            Path::new(".").join("program.exe").as_os_str()
        );
    }

    #[test]
    fn custom_linker_must_produce_the_published_target() {
        let program = std::env::current_exe().unwrap();
        let wrong = if Target::HOST == Target::WindowsX64 {
            Target::LinuxX64
        } else {
            Target::WindowsX64
        };
        let error = ExecutionHost::resolve_image(
            &program,
            Some(wrong),
            DistributionLayout::Development,
            |_| panic!("must not discover a runner"),
        )
        .unwrap_err();
        assert!(error.to_string().contains(wrong.name()), "{error}");
    }

    fn resolve_fixture(
        path: &Path,
        bytes: &[u8],
        target: Target,
    ) -> Result<ExecutionHost, ExecutionError> {
        std::fs::write(path, bytes).unwrap();
        ExecutionHost::resolve_image(path, Some(target), DistributionLayout::Development, |_| {
            panic!("must not discover a runner")
        })
    }

    fn check_native_only(path: &Path, bytes: &[u8], target: Target) {
        let result = resolve_fixture(path, bytes, target);
        if target == Target::HOST {
            assert_eq!(result.unwrap(), ExecutionHost::Native);
        } else {
            assert!(
                matches!(result, Err(ExecutionError::Unsupported { target: found }) if target == found),
                "{result:?}"
            );
        }
    }

    #[test]
    fn linux_image_requires_linux_not_merely_the_same_cpu() {
        let root = jai_test_support::TestRoot::new("linux-execution");
        let path = root.join("program.exe");
        arm_image(&path, None);
        let mut bytes = std::fs::read(&path).unwrap();
        // Only Linux x64 can resolve this image via the QEMU runner.
        if Target::HOST != Target::LinuxX64 {
            check_native_only(&path, &bytes, Target::LinuxArm64);
        }
        bytes[18..20].copy_from_slice(&object::elf::EM_X86_64.to_le_bytes());
        check_native_only(&path, &bytes, Target::LinuxX64);
        bytes[16..18].copy_from_slice(&object::elf::ET_REL.to_le_bytes());
        assert!(matches!(
            resolve_fixture(&path, &bytes, Target::LinuxX64),
            Err(ExecutionError::Image { .. })
        ));
    }

    #[test]
    fn pe_requires_an_executable_not_a_dll_or_truncated_section() {
        use object::pe;
        let root = jai_test_support::TestRoot::new("pe-execution");
        let path = root.join("program");
        let mut bytes = [0u8; 513];
        bytes[..2].copy_from_slice(b"MZ");
        bytes[60] = 64;
        bytes[64..68].copy_from_slice(b"PE\0\0");
        bytes[68..70].copy_from_slice(&pe::IMAGE_FILE_MACHINE_AMD64.to_le_bytes());
        bytes[70] = 1; // One section, PE32+ with 16 data directories.
        bytes[84] = 240;
        bytes[86..88].copy_from_slice(&pe::IMAGE_FILE_EXECUTABLE_IMAGE.to_le_bytes());
        bytes[88..90].copy_from_slice(&pe::IMAGE_NT_OPTIONAL_HDR64_MAGIC.to_le_bytes());
        bytes[104..108].copy_from_slice(&4096u32.to_le_bytes());
        bytes[156..158].copy_from_slice(&pe::IMAGE_SUBSYSTEM_WINDOWS_CUI.to_le_bytes());
        bytes[196] = 16;
        bytes[340..344].copy_from_slice(&4096u32.to_le_bytes());
        bytes[344] = 1;
        bytes[348..352].copy_from_slice(&512u32.to_le_bytes());
        bytes[364..368].copy_from_slice(&pe::IMAGE_SCN_MEM_EXECUTE.to_le_bytes());
        check_native_only(&path, &bytes, Target::WindowsX64);
        bytes[68..70].copy_from_slice(&pe::IMAGE_FILE_MACHINE_ARM64.to_le_bytes());
        check_native_only(&path, &bytes, Target::WindowsArm64);
        bytes[68..70].copy_from_slice(&pe::IMAGE_FILE_MACHINE_AMD64.to_le_bytes());
        assert!(matches!(
            resolve_fixture(&path, &bytes[..512], Target::WindowsX64),
            Err(ExecutionError::Image { .. })
        ));
        bytes[86..88]
            .copy_from_slice(&(pe::IMAGE_FILE_EXECUTABLE_IMAGE | pe::IMAGE_FILE_DLL).to_le_bytes());
        assert!(matches!(
            resolve_fixture(&path, &bytes, Target::WindowsX64),
            Err(ExecutionError::Image { .. })
        ));
    }

    #[test]
    fn macos_needs_a_matching_executable_slice_and_platform() {
        let root = jai_test_support::TestRoot::new("mach-execution");
        let path = root.join("program");
        let mut fat = vec![0u8; 12288];
        fat[..4].copy_from_slice(&macho::FAT_MAGIC.to_be_bytes());
        fat[4..8].copy_from_slice(&2u32.to_be_bytes());
        for (index, cpu, target) in [
            (0usize, macho::CPU_TYPE_ARM64, Target::MacosArm64),
            (1, macho::CPU_TYPE_X86_64, Target::MacosX64),
        ] {
            let arch = 8 + index * 20;
            let start = 4096 * (index + 1);
            fat[arch..arch + 4].copy_from_slice(&cpu.to_be_bytes());
            fat[arch + 8..arch + 12].copy_from_slice(&(start as u32).to_be_bytes());
            fat[arch + 12..arch + 16].copy_from_slice(&4096u32.to_be_bytes());
            let words = [
                macho::MH_MAGIC_64,
                cpu,
                0,
                macho::MH_EXECUTE,
                2,
                48,
                0,
                0,
                macho::LC_BUILD_VERSION,
                24,
                macho::PLATFORM_MACOS,
                0,
                0,
                0,
                macho::LC_MAIN,
                24,
                80,
                0,
                0,
                0,
            ];
            for (dst, word) in fat[start..].as_chunks_mut::<4>().0.iter_mut().zip(words) {
                dst.copy_from_slice(&word.to_le_bytes());
            }
            check_native_only(&path, &fat[start..start + 4096], target);
        }
        check_native_only(&path, &fat, Target::MacosArm64);
        check_native_only(&path, &fat, Target::MacosX64);
        let invalid = |data: &[u8]| {
            assert!(matches!(
                resolve_fixture(&path, data, Target::MacosX64),
                Err(ExecutionError::Image { .. })
            ))
        };
        invalid(&fat[..12287]);
        fat[8192 + 40..8192 + 44].copy_from_slice(&macho::PLATFORM_IOS.to_le_bytes());
        invalid(&fat);
        fat[8192 + 40..8192 + 44].copy_from_slice(&macho::PLATFORM_MACOS.to_le_bytes());
        fat[8192 + 4..8192 + 8].copy_from_slice(&macho::CPU_TYPE_ARM64.to_le_bytes());
        invalid(&fat);
    }
}
