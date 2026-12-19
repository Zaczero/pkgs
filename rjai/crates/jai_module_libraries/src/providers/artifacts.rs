use super::*;

/// Validate native bytes with the shared safe object reader.
///
/// `None` is returned for archives; shared objects return their inspected
/// loader profile for comparison with the typed configuration record.
pub fn validate_native_artifact(
    bytes: &[u8],
    kind: ArtifactKind,
    abi: ProviderAbi,
    path: &Path,
) -> Result<Option<LoaderProfile>, ProviderError> {
    if !abi.supports_shared_objects() && kind == ArtifactKind::SharedObject {
        return Err(object_error(
            path,
            "freestanding providers must be static archives",
        ));
    }
    match kind {
        ArtifactKind::SharedObject => {
            let file = object::File::parse(bytes).map_err(|error| object_error(path, error))?;
            validate_object(&file, kind, abi, ProviderUse::HostLoad, path)
        },
        ArtifactKind::StaticArchive => {
            let archive = object::read::archive::ArchiveFile::parse(bytes)
                .map_err(|error| object_error(path, error))?;
            if archive.is_thin() {
                return Err(ProviderError {
                    context: ProviderErrorContext {
                        abi: Some(abi),
                        origin: Some(path.to_owned()),
                        ..ProviderErrorContext::default()
                    },
                    cause: Box::new(ProviderFailure::ObjectShape {
                        path: path.to_owned(),
                        reason: "thin archives depend on external member pathnames".into(),
                    }),
                    cleanup: Vec::new(),
                });
            }
            let mut members = 0usize;
            for member in archive.members() {
                let member = member.map_err(|error| object_error(path, error))?;
                let contents = member
                    .data(bytes)
                    .map_err(|error| object_error(path, error))?;
                let file =
                    object::File::parse(contents).map_err(|error| object_error(path, error))?;
                validate_object(&file, kind, abi, ProviderUse::TargetLink(abi), path)?;
                members += 1;
            }
            if members == 0 {
                return Err(ProviderError {
                    context: ProviderErrorContext {
                        abi: Some(abi),
                        origin: Some(path.to_owned()),
                        ..ProviderErrorContext::default()
                    },
                    cause: Box::new(ProviderFailure::ObjectShape {
                        path: path.to_owned(),
                        reason: "archive has no relocatable object members".into(),
                    }),
                    cleanup: Vec::new(),
                });
            }
            Ok(None)
        },
    }
}

pub(super) fn object_error(path: &Path, error: impl fmt::Display) -> ProviderError {
    ProviderError {
        context: ProviderErrorContext {
            origin: Some(path.to_owned()),
            ..ProviderErrorContext::default()
        },
        cause: Box::new(ProviderFailure::ObjectShape {
            path: path.to_owned(),
            reason: error.to_string(),
        }),
        cleanup: Vec::new(),
    }
}

/// Check CPU and container separately. A PE executable, a COFF import member,
/// and a COFF object may name the same machine; they are not interchangeable.
fn validate_object(
    file: &object::File<'_>,
    kind: ArtifactKind,
    abi: ProviderAbi,
    usage: ProviderUse,
    path: &Path,
) -> Result<Option<LoaderProfile>, ProviderError> {
    use object::{Architecture, BinaryFormat, Object, ObjectKind, ObjectSection};
    let (format, architecture) = match abi {
        ProviderAbi::LinuxX86_64Gnu => (BinaryFormat::Elf, Architecture::X86_64),
        ProviderAbi::LinuxAarch64Gnu | ProviderAbi::Aarch64Freestanding => {
            (BinaryFormat::Elf, Architecture::Aarch64)
        },
        ProviderAbi::WindowsX86_64Msvc | ProviderAbi::WindowsAarch64Msvc => (
            match kind {
                ArtifactKind::StaticArchive => BinaryFormat::Coff,
                ArtifactKind::SharedObject => BinaryFormat::Pe,
            },
            if abi == ProviderAbi::WindowsAarch64Msvc {
                Architecture::Aarch64
            } else {
                Architecture::X86_64
            },
        ),
        ProviderAbi::MacosX86_64 => (BinaryFormat::MachO, Architecture::X86_64),
        ProviderAbi::MacosAarch64 => (BinaryFormat::MachO, Architecture::Aarch64),
        ProviderAbi::Wasm64 => (BinaryFormat::Wasm, Architecture::Wasm64),
    };
    let expected_kind = match kind {
        // The object reader reports Unknown for Wasm. Require the linking
        // custom section below to distinguish objects from final modules.
        ArtifactKind::StaticArchive if abi == ProviderAbi::Wasm64 => ObjectKind::Unknown,
        ArtifactKind::StaticArchive => ObjectKind::Relocatable,
        ArtifactKind::SharedObject => ObjectKind::Dynamic,
    };
    // The COFF header itself is always 32-bit, even with 64-bit code.
    let header64 = format != BinaryFormat::Coff;
    // object reports both native ARM64 and the x64-compatible ARM64EC
    // calling convention as Aarch64. The latter is not a native provider.
    if abi == ProviderAbi::WindowsAarch64Msvc && file.sub_architecture().is_some() {
        return Err(object_error(
            path,
            "expected native ARM64, not a hybrid ABI",
        ));
    }
    if file.format() != format
        || file.is_64() != header64
        || !file.is_little_endian()
        || file.architecture() != architecture
        || file.kind() != expected_kind
    {
        let mut error = object_error(
            path,
            format!(
                "found {:?}/{:?}/{:?}/64-bit={}, little-endian={}, expected {format:?}/{architecture:?}/{expected_kind:?}/64-bit={header64}/little-endian=true",
                file.format(),
                file.architecture(),
                file.kind(),
                file.is_64(),
                file.is_little_endian()
            ),
        );
        error.context.abi = Some(abi);
        error.context.usage = Some(usage);
        return Err(error);
    }
    match file {
        object::File::Coff(_) | object::File::CoffBig(_) => {
            // Short import members fail File::parse. Long-form import
            // libraries contain ordinary COFF members building the IAT.
            for section in file.sections() {
                let name = section
                    .name_bytes()
                    .map_err(|error| object_error(path, error))?;
                if name.starts_with(b".idata$") || name == b".idata" {
                    return Err(object_error(
                        path,
                        "expected a static archive, not a COFF import library",
                    ));
                }
            }
            Ok(None)
        },
        object::File::MachO64(macho) => inspect_macho(macho, kind, path),
        object::File::Pe64(pe) => inspect_pe_loader_profile(pe, path).map(Some),
        object::File::Elf64(elf) if kind == ArtifactKind::SharedObject => {
            inspect_elf_loader_profile(elf, path).map(|profile| Some(LoaderProfile::Elf(profile)))
        },
        object::File::Wasm(_) if file.section_by_name("linking").is_none() => Err(object_error(
            path,
            "wasm archive member lacks a linking section",
        )),
        _ if kind == ArtifactKind::StaticArchive => Ok(None),
        _ => Err(object_error(path, "unsupported shared object format")),
    }
}

fn inspect_pe_loader_profile(
    pe: &object::read::pe::PeFile64<'_>,
    path: &Path,
) -> Result<LoaderProfile, ProviderError> {
    use object::pe::{IMAGE_DIRECTORY_ENTRY_BOUND_IMPORT, IMAGE_DIRECTORY_ENTRY_DELAY_IMPORT};
    let invalid = |e| object_error(path, e);
    let directories = pe.data_directories();
    if directories
        .get(IMAGE_DIRECTORY_ENTRY_DELAY_IMPORT)
        .is_some()
        || directories
            .get(IMAGE_DIRECTORY_ENTRY_BOUND_IMPORT)
            .is_some()
    {
        return Err(loader_contract_error(
            path,
            "imports",
            "delayed or bound imports",
        ));
    }
    let exports = pe
        .export_table()
        .map_err(invalid)?
        .ok_or_else(|| object_error(path, "provider DLL has no export directory"))?
        .exports()
        .map_err(invalid)?;
    if !exports.iter().any(|export| export.name.is_some())
        || exports.iter().any(|export| export.target.is_forward())
    {
        return Err(loader_contract_error(
            path,
            "exports",
            "expected named exports and no forwarders",
        ));
    }
    // Read descriptors, not just imported symbols: ordinal-only DLLs are
    // dependencies too. The C providers require only system and CRT imports.
    let mut imports = Vec::new();
    if let Some(table) = pe.import_table().map_err(invalid)? {
        for entry in table.descriptors().map_err(invalid)? {
            let descriptor = entry.map_err(invalid)?;
            let bytes = table
                .name(descriptor.name.get(object::LittleEndian))
                .map_err(invalid)?;
            let name = std::str::from_utf8(bytes).map_err(|e| object_error(path, e))?;
            let lower = name.to_ascii_lowercase();
            if !(matches!(
                lower.as_str(),
                "kernel32.dll"
                    | "ucrtbase.dll"
                    | "msvcrt.dll"
                    | "vcruntime140.dll"
                    | "vcruntime140_1.dll"
            ) || (lower.starts_with("api-ms-win-crt-")
                && lower.ends_with(".dll")
                && lower[..lower.len() - 4]
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')))
            {
                return Err(loader_contract_error(path, "import", name));
            }
            imports.push(name.to_owned());
        }
    }
    Ok(LoaderProfile::Pe { imports })
}

/// The same Mach-O CPU types occur on multiple Apple platforms. Check the
/// platform command of every member as well as that of the final dylib.
fn inspect_macho(
    file: &object::read::macho::MachOFile64<'_>,
    kind: ArtifactKind,
    path: &Path,
) -> Result<Option<LoaderProfile>, ProviderError> {
    use object::macho::*;
    use object::read::macho::{LoadCommandVariant, MachHeader};
    let invalid = |e| object_error(path, e);
    let endian = file.endian();
    let header = file.macho_header();
    let subtype = header.cpusubtype(endian) & !CPU_SUBTYPE_LIB64;
    if !matches!(
        (header.cputype(endian), subtype),
        (CPU_TYPE_X86_64, CPU_SUBTYPE_X86_64_ALL) | (CPU_TYPE_ARM64, CPU_SUBTYPE_ARM64_ALL)
    ) {
        return Err(object_error(
            path,
            "expected baseline x86_64 or arm64 Mach-O",
        ));
    }
    let mut minimum_macos = None;
    let mut install_name = None;
    let mut needed = Vec::new();
    for command in file.macho_load_commands().map_err(invalid)? {
        let command = command.map_err(invalid)?;
        let version = match command.variant().map_err(invalid)? {
            LoadCommandVariant::BuildVersion(version)
                if version.platform.get(endian) == PLATFORM_MACOS =>
            {
                version.minos.get(endian)
            },
            LoadCommandVariant::VersionMin(version) if command.cmd() == LC_VERSION_MIN_MACOSX => {
                version.version.get(endian)
            },
            LoadCommandVariant::BuildVersion(_) | LoadCommandVariant::VersionMin(_) => {
                return Err(object_error(path, "expected macOS platform"));
            },
            LoadCommandVariant::IdDylib(id) | LoadCommandVariant::Dylib(id) => {
                let bytes = command.string(endian, id.dylib.name).map_err(invalid)?;
                let name = std::str::from_utf8(bytes).map_err(|e| object_error(path, e))?;
                match command.cmd() {
                    LC_ID_DYLIB
                        if install_name.is_none()
                            && name.strip_prefix("@rpath/").is_some_and(|basename| {
                                !basename.contains('/') && basename.ends_with(".dylib")
                            }) =>
                    {
                        install_name = Some(name.to_owned())
                    },
                    LC_LOAD_DYLIB
                        if name == "/usr/lib/libSystem.B.dylib"
                            && command
                                .dylib_use_flags(endian, id)
                                .map_err(invalid)?
                                .unwrap_or_default()
                                == 0 =>
                    {
                        needed.push(name.to_owned())
                    },
                    _ => return Err(loader_contract_error(path, "dylib", name)),
                }
                continue;
            },
            LoadCommandVariant::Rpath(_)
            | LoadCommandVariant::DyldEnvironment(_)
            | LoadCommandVariant::PreboundDylib(_)
            | LoadCommandVariant::LoadDylinker(_)
            | LoadCommandVariant::IdDylinker(_) => {
                return Err(loader_contract_error(
                    path,
                    "load command",
                    &format!("{:#x}", command.cmd()),
                ));
            },
            _ => continue,
        };
        if version == 0 || minimum_macos.replace(version).is_some() {
            return Err(object_error(
                path,
                "invalid or duplicate macOS platform command",
            ));
        }
    }
    let minimum_macos =
        minimum_macos.ok_or_else(|| object_error(path, "missing macOS platform command"))?;
    match (kind, install_name) {
        (ArtifactKind::StaticArchive, None) if needed.is_empty() => Ok(None),
        (ArtifactKind::SharedObject, Some(install_name)) => Ok(Some(LoaderProfile::MachO {
            install_name,
            needed,
            minimum_macos,
        })),
        _ => Err(object_error(
            path,
            "Mach-O dylib commands do not match artifact kind",
        )),
    }
}

/// Admission reads sections, while the loader follows virtual addresses. Require
/// the dynamic table and the string/symbol bytes we inspect to have one view.
fn verify_loader_view(
    elf: &object::read::elf::ElfFile64<'_>,
    dynamic: &object::read::elf::DynamicTable<'_, object::elf::FileHeader64<object::Endianness>>,
    path: &Path,
) -> Result<(), ProviderError> {
    use object::elf::*;
    use object::read::elf::{ProgramHeader, SectionHeader};
    let endian = elf.endian();
    let sections = elf.elf_section_table();
    let segments = elf.elf_program_headers();
    let one_section = |kind, name| {
        let mut candidates = sections.iter().filter(|s| s.sh_type(endian) == kind);
        candidates
            .next()
            .filter(|_| candidates.next().is_none())
            .ok_or_else(|| loader_contract_error(path, name, "expected one section"))
    };
    let dynamic_section = one_section(SHT_DYNAMIC, "SHT_DYNAMIC")?;
    let mut candidates = segments.iter().filter(|p| p.p_type(endian) == PT_DYNAMIC);
    let segment = candidates
        .next()
        .filter(|_| candidates.next().is_none())
        .ok_or_else(|| loader_contract_error(path, "PT_DYNAMIC", "expected one segment"))?;
    if dynamic_section.file_range(endian) != Some(segment.file_range(endian))
        || dynamic_section.sh_addr(endian) != segment.p_vaddr(endian)
        || segment.p_memsz(endian) != segment.p_filesz(endian)
    {
        return Err(loader_contract_error(
            path,
            "PT_DYNAMIC",
            "does not match SHT_DYNAMIC",
        ));
    }
    let strings = sections
        .section(dynamic_section.link(endian))
        .map_err(|e| object_error(path, e))?;
    let symbols = one_section(SHT_DYNSYM, "SHT_DYNSYM")?;
    if strings.sh_type(endian) != SHT_STRTAB || symbols.link(endian) != dynamic_section.link(endian)
    {
        return Err(loader_contract_error(
            path,
            "SHT_STRTAB",
            "dynamic sections disagree on string table",
        ));
    }
    for (tag, expected) in [
        (DT_STRTAB, strings.sh_addr(endian)),
        (DT_STRSZ, strings.sh_size(endian)),
        (DT_SYMTAB, symbols.sh_addr(endian)),
        (DT_SYMENT, size_of::<Sym64<object::Endianness>>() as u64),
    ] {
        let mut values = dynamic.iter().filter(|d| d.tag == tag);
        if values.next().map(|d| d.val) != Some(expected) || values.next().is_some() {
            return Err(loader_contract_error(
                path,
                &format!("tag {tag:#x}"),
                "does not match linked section",
            ));
        }
    }
    for section in [dynamic_section, strings, symbols] {
        let address = section.sh_addr(endian);
        let end = address
            .checked_add(section.sh_size(endian))
            .ok_or_else(|| object_error(path, "invalid section extent"))?;
        let mut loads = segments.iter().filter(|p| {
            p.p_type(endian) == PT_LOAD
                && p.p_vaddr(endian) < end
                && p.p_vaddr(endian).saturating_add(p.p_memsz(endian)) > address
        });
        let mapped = loads.next().is_some_and(|p| {
            address.checked_sub(p.p_vaddr(endian)).is_some_and(|delta| {
                p.p_offset(endian).checked_add(delta) == Some(section.sh_offset(endian))
                    && delta
                        .checked_add(section.sh_size(endian))
                        .is_some_and(|end| end <= p.p_filesz(endian) && end <= p.p_memsz(endian))
            })
        });
        if !mapped || loads.next().is_some() {
            return Err(loader_contract_error(
                path,
                "PT_LOAD",
                "dynamic metadata does not have a unique matching mapping",
            ));
        }
    }
    if dynamic.iter().count() == dynamic.len() {
        return Err(loader_contract_error(
            path,
            "DT_NULL",
            "unterminated dynamic table",
        ));
    }
    Ok(())
}

fn inspect_elf_loader_profile(
    elf: &object::read::elf::ElfFile64<'_>,
    path: &Path,
) -> Result<ElfLoaderProfile, ProviderError> {
    let dynamic = elf
        .elf_dynamic_table()
        .map_err(|error| object_error(path, error))?;
    if dynamic.is_empty() {
        return Err(loader_contract_error(
            path,
            "SHT_DYNAMIC",
            "shared object has no inspectable dynamic table",
        ));
    }
    verify_loader_view(elf, &dynamic, path)?;
    use object::{Object, ObjectSymbol, SymbolFlags};
    if elf.dynamic_symbols().any(|symbol| matches!(symbol.flags(), SymbolFlags::Elf { st_info, .. } if st_info >> 4 == object::elf::STB_GNU_UNIQUE)) {
        return Err(loader_contract_error(path, "STB_GNU_UNIQUE", "implicit residency is not admitted"));
    }
    let mut needed = Vec::new();
    let mut soname = None;
    let mut rpath = Vec::new();
    let mut runpath = Vec::new();
    let mut dynamic_flags = Vec::new();
    for entry in dynamic.iter() {
        match entry.tag {
            object::elf::DT_NEEDED => {
                let value = elf_dynamic_string(&dynamic, entry, path)?;
                require_soname(&value, "DT_NEEDED", path)?;
                needed.push(value);
            },
            object::elf::DT_SONAME => {
                let value = elf_dynamic_string(&dynamic, entry, path)?;
                require_soname(&value, "DT_SONAME", path)?;
                if soname.replace(value).is_some() {
                    return Err(loader_contract_error(path, "DT_SONAME", "duplicate tag"));
                }
            },
            object::elf::DT_RPATH => {
                rpath.extend(loader_search_paths(
                    &elf_dynamic_string(&dynamic, entry, path)?,
                    "DT_RPATH",
                    path,
                )?);
            },
            object::elf::DT_RUNPATH => {
                let value = elf_dynamic_string(&dynamic, entry, path)?;
                runpath.extend(loader_search_paths(&value, "DT_RUNPATH", path)?);
            },
            object::elf::DT_FILTER
            | object::elf::DT_AUXILIARY
            | object::elf::DT_AUDIT
            | object::elf::DT_DEPAUDIT => {
                let value = elf_dynamic_string(&dynamic, entry, path)?;
                return Err(loader_contract_error(
                    path,
                    &format!("tag {:#x}", entry.tag),
                    &value,
                ));
            },
            object::elf::DT_FLAGS => {
                let unsupported = entry.val & !u64::from(object::elf::DF_STATIC_TLS);
                if unsupported != 0 {
                    return Err(loader_contract_error(
                        path,
                        "DT_FLAGS",
                        &format!("unsupported flags {unsupported:#x}"),
                    ));
                }
                dynamic_flags.push((entry.tag, entry.val));
            },
            object::elf::DT_FLAGS_1 => {
                if entry.val != 0 {
                    return Err(loader_contract_error(
                        path,
                        "DT_FLAGS_1",
                        &format!("unsupported flags {:#x}", entry.val),
                    ));
                }
                dynamic_flags.push((entry.tag, entry.val));
            },
            object::elf::DT_BIND_NOW | object::elf::DT_TEXTREL => {
                return Err(loader_contract_error(
                    path,
                    &format!("tag {:#x}", entry.tag),
                    "unsupported loader behavior",
                ));
            },
            object::elf::DT_SYMBOLIC => {
                return Err(loader_contract_error(
                    path,
                    "DT_SYMBOLIC",
                    "symbolic lookup changes the existing loader scope",
                ));
            },
            object::elf::DT_PLTRELSZ
            | object::elf::DT_PLTGOT
            | object::elf::DT_HASH
            | object::elf::DT_STRTAB
            | object::elf::DT_SYMTAB
            | object::elf::DT_RELA
            | object::elf::DT_RELASZ
            | object::elf::DT_RELAENT
            | object::elf::DT_STRSZ
            | object::elf::DT_SYMENT
            | object::elf::DT_INIT
            | object::elf::DT_FINI
            | object::elf::DT_REL
            | object::elf::DT_RELSZ
            | object::elf::DT_RELENT
            | object::elf::DT_PLTREL
            | object::elf::DT_DEBUG
            | object::elf::DT_JMPREL
            | object::elf::DT_INIT_ARRAY
            | object::elf::DT_FINI_ARRAY
            | object::elf::DT_INIT_ARRAYSZ
            | object::elf::DT_FINI_ARRAYSZ
            | object::elf::DT_SYMTAB_SHNDX
            | object::elf::DT_RELRSZ
            | object::elf::DT_RELR
            | object::elf::DT_RELRENT
            | object::elf::DT_GNU_HASH
            | object::elf::DT_TLSDESC_PLT
            | object::elf::DT_TLSDESC_GOT
            | object::elf::DT_VERSYM
            | object::elf::DT_RELACOUNT
            | object::elf::DT_RELCOUNT
            | object::elf::DT_VERDEF
            | object::elf::DT_VERDEFNUM
            | object::elf::DT_VERNEED
            | object::elf::DT_VERNEEDNUM => {},
            _ => {
                return Err(loader_contract_error(
                    path,
                    &format!("tag {:#x}", entry.tag),
                    "unsupported dynamic tag",
                ));
            },
        }
    }
    Ok(ElfLoaderProfile {
        needed,
        soname,
        rpath,
        runpath,
        dynamic_flags,
    })
}

pub(super) fn elf_dynamic_string<'data, Elf, R>(
    table: &object::read::elf::DynamicTable<'data, Elf, R>,
    entry: object::read::elf::Dynamic,
    path: &Path,
) -> Result<String, ProviderError>
where
    Elf: object::read::elf::FileHeader,
    R: object::read::ReadRef<'data>,
{
    let bytes = table
        .string(entry)
        .map_err(|error| object_error(path, error))?;
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|error| {
            loader_contract_error(path, &format!("tag {:#x}", entry.tag), &error.to_string())
        })
}

pub(super) fn require_soname(value: &str, tag: &str, path: &Path) -> Result<(), ProviderError> {
    if value.is_empty() || value.contains('/') || value.contains('$') {
        return Err(loader_contract_error(path, tag, value));
    }
    Ok(())
}

pub(super) fn loader_search_paths(
    value: &str,
    tag: &str,
    path: &Path,
) -> Result<Vec<String>, ProviderError> {
    let mut entries = Vec::new();
    for entry in value.split(':') {
        if entry.is_empty()
            // These are ELF paths, including when admitted on a Windows host.
            || !entry.starts_with('/')
            || entry.contains("$ORIGIN")
            || entry.contains("${ORIGIN}")
        {
            return Err(loader_contract_error(path, tag, entry));
        }
        entries.push(entry.to_owned());
    }
    Ok(entries)
}

pub(super) fn loader_contract_error(path: &Path, tag: &str, value: &str) -> ProviderError {
    ProviderError {
        context: ProviderErrorContext {
            origin: Some(path.to_owned()),
            ..ProviderErrorContext::default()
        },
        cause: Box::new(ProviderFailure::UnsupportedLoaderContract {
            tag: tag.to_owned(),
            value: value.to_owned(),
        }),
        cleanup: Vec::new(),
    }
}

pub(super) fn kind_name(kind: ArtifactKind) -> &'static str {
    match kind {
        ArtifactKind::StaticArchive => "static archive",
        ArtifactKind::SharedObject => "shared object",
    }
}
