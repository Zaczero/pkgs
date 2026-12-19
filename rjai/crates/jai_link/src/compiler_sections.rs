//! Publication contract for named Compiler data: input objects carry sections;
//! final images must also map the required storage source with the selected access.

mod zero_fill;

use std::collections::{BTreeMap, BTreeSet};

use jai_semantic_model::{
    NativeCompilerGlobal, NativeDataFlags, NativeSection, ObjectFormat, TargetCpu, TargetSpec,
};
use object::read::elf::{ProgramHeader as _, SectionHeader as _};
use object::{Object, ObjectKind, ObjectSection, SectionFlags};

use crate::{LinkError, OutputKind};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompilerSections(BTreeMap<String, RequiredSection>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RequiredSection {
    section: NativeSection,
    size: u64,
    align: u64,
}

fn invalid(reason: impl ToString) -> LinkError {
    LinkError::Driver {
        operation: "validate Compiler data sections",
        message: reason.to_string(),
    }
}

/// Validate the actual file being published, independently of its suffix.
pub(super) fn validate_native_kind(
    file: &object::File<'_>,
    kind: OutputKind,
    target: &TargetSpec,
) -> Result<object::BinaryFormat, String> {
    let architecture = match target.cpu() {
        TargetCpu::X64 => object::Architecture::X86_64,
        TargetCpu::Arm64 => object::Architecture::Aarch64,
        _ => return Err("unsupported native target".into()),
    };
    let binary_format = match target.object_format() {
        ObjectFormat::Elf => object::BinaryFormat::Elf,
        ObjectFormat::MachO => object::BinaryFormat::MachO,
        ObjectFormat::Coff if kind != OutputKind::Relocatable => object::BinaryFormat::Pe,
        ObjectFormat::Coff => object::BinaryFormat::Coff,
        _ => return Err("unsupported native object format".into()),
    };
    let expected = match kind {
        OutputKind::Relocatable => ObjectKind::Relocatable,
        OutputKind::Executable => ObjectKind::Executable,
        OutputKind::PositionIndependentExecutable if binary_format != object::BinaryFormat::Elf => {
            ObjectKind::Executable
        },
        OutputKind::PositionIndependentExecutable | OutputKind::SharedLibrary => {
            ObjectKind::Dynamic
        },
        _ => return Err("expected an object or linked image".into()),
    };
    if file.architecture() != architecture
        || file.format() != binary_format
        || !file.is_little_endian()
        || file.kind() != expected
    {
        return Err(format!(
            "expected {architecture:?} {binary_format:?} {kind:?}"
        ));
    }
    Ok(binary_format)
}

impl CompilerSections {
    /// Freeze supported declarations, even those with no globals. Each resident
    /// global contributes its resident extent. A zero-fill carrier also retains
    /// the distinct address of each empty allocation and interior alignment.
    pub fn from_inputs(
        sections: &BTreeMap<String, NativeSection>,
        globals: &BTreeMap<String, NativeCompilerGlobal>,
    ) -> Result<Self, LinkError> {
        if sections.is_empty() {
            return Ok(Self::default());
        }
        let mut selected = BTreeMap::new();
        for (name, &section) in sections {
            if name.is_empty() || name.contains('\0') {
                return Err(invalid("section names must be nonempty and NUL-free"));
            }
            selected.insert(name.clone(), RequiredSection {
                section,
                size: 0,
                align: 1,
            });
        }
        for global in globals.values() {
            let Some(name) = global.placement.segment_name() else {
                continue;
            };
            let Some(required) = selected.get_mut(name) else {
                return Err(invalid(format!("undeclared section {name:?}")));
            };
            if required.section != global.placement.section() {
                return Err(invalid(format!("conflicting flags for {name:?}")));
            }
            required.size = if required.section.is_zero_fill() {
                required.align = required.align.max(global.alignment);
                global.zero_fill_range(required.size).map(|range| range.end)
            } else {
                required.size.checked_add(global.logical_size)
            }
            .ok_or_else(|| invalid(format!("section {name:?} extent overflows")))?;
        }
        Ok(Self(selected))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// LLD normally folds input names such as `.text.extra` into `.text`.
    /// OVERWRITE_SECTIONS retains normal orphan ordering and load addresses;
    /// do not use KEEP here to change reachability of unrelated input objects.
    pub(super) fn default_script(&self) -> Result<Option<String>, LinkError> {
        use std::fmt::Write as _;

        use jai_semantic_model::ElfSectionPlacement;
        let mut script = String::new();
        for (name, required) in &self.0 {
            let access = required.section.flags();
            match ElfSectionPlacement::for_default_link(name, access) {
                ElfSectionPlacement::Orphan => continue,
                ElfSectionPlacement::ExactRule => {},
                ElfSectionPlacement::Unsupported => {
                    return Err(invalid(format!(
                        "default ELF link cannot preserve {access:?} section {name:?}"
                    )));
                },
            }
            if script.is_empty() {
                script.push_str("OVERWRITE_SECTIONS {\n");
            }
            // The input selector is a glob even inside a quoted token on LLD 23.
            let mut pattern = String::new();
            for ch in name.chars() {
                if matches!(ch, '\\' | '?' | '*' | '[' | ']' | '{' | '}') {
                    pattern.push('\\');
                }
                pattern.push(ch);
            }
            writeln!(script, "  \"{name}\" : {{ *(\"{pattern}\") }}").expect("write to String");
        }
        if script.is_empty() {
            Ok(None)
        } else {
            script.push_str("}\n");
            Ok(Some(script))
        }
    }

    /// Check the bytes being published, not the output filename or an input
    /// fragment. A custom linker owns its image layout, not its obligations.
    pub fn validate(
        &self,
        bytes: &[u8],
        kind: OutputKind,
        target: &TargetSpec,
    ) -> Result<(), LinkError> {
        if self.is_empty() {
            return Ok(());
        }
        let mut found = BTreeMap::new();
        if kind == OutputKind::StaticArchive {
            let archive = object::read::archive::ArchiveFile::parse(bytes).map_err(invalid)?;
            for member in archive.members() {
                let member = member.map_err(invalid)?;
                self.check_object(
                    member.data(bytes).map_err(invalid)?,
                    OutputKind::Relocatable,
                    target,
                    &mut found,
                )?;
            }
        } else {
            self.check_object(bytes, kind, target, &mut found)?;
        }
        for (name, required) in &self.0 {
            let minimum = required.size;
            let Some(&size) = found.get(name.as_str()) else {
                return Err(invalid(format!(
                    "missing required section {name:?} in {kind:?}"
                )));
            };
            if size < minimum {
                return Err(invalid(format!(
                    "section {name:?} needs at least {minimum} bytes in {kind:?}"
                )));
            }
        }
        Ok(())
    }

    fn check_object<'a>(
        &'a self,
        bytes: &[u8],
        kind: OutputKind,
        target: &TargetSpec,
        found: &mut BTreeMap<&'a str, u64>,
    ) -> Result<(), LinkError> {
        let file = object::File::parse(bytes).map_err(invalid)?;
        let binary_format = validate_native_kind(&file, kind, target).map_err(invalid)?;
        let callbacks = match &file {
            object::File::Elf64(elf) if kind != OutputKind::Relocatable => {
                loader_callbacks(elf, target.link_page_size())?
            },
            _ => Vec::new(),
        };
        let mut in_file = BTreeSet::new();
        let mut zero_ranges = Vec::new();
        for section in file.sections() {
            let Ok(name) = std::str::from_utf8(section.name_bytes().map_err(invalid)?) else {
                continue;
            };
            let Some((name, required)) = self.0.get_key_value(name) else {
                continue;
            };
            if !in_file.insert(name) {
                return Err(invalid(format!("ambiguous section {name:?}")));
            }
            let flags = required.section.flags();
            let (access, permissions_match) = match section.flags() {
                SectionFlags::MachO { flags: attrs } => {
                    use object::macho::*;
                    let storage = if required.section.is_zero_fill() {
                        S_ZEROFILL
                    } else {
                        S_REGULAR
                    };
                    (
                        0,
                        attrs & (SECTION_TYPE | S_ATTR_DEBUG) == storage
                            && section.segment_name().map_err(invalid)?
                                == Some(flags.macho_segment()),
                    )
                },
                raw => section_permissions(raw, flags),
            };
            if !permissions_match {
                return Err(invalid(format!(
                    "section {name:?} does not have {flags:?} permissions"
                )));
            }
            let size = section.size();
            let offset = if required.section.is_zero_fill() {
                if section.file_range().is_some()
                    || !section.data().map_err(invalid)?.is_empty()
                    || section.relocations().next().is_some()
                {
                    return Err(invalid(format!(
                        "section {name:?} must have zero-fill storage without initializer bytes or relocations"
                    )));
                }
                // PE and Mach-O need a one-byte zero-fill anchor for declarations
                // without allocations; ELF can retain a truly empty section.
                let expected_size = if binary_format == object::BinaryFormat::Elf {
                    required.size
                } else {
                    required.size.max(1)
                };
                if (kind == OutputKind::Relocatable && size != expected_size)
                    || (required.size == 0 && size != expected_size)
                {
                    return Err(invalid(format!(
                        "section {name:?} does not preserve the requested zero-fill extent"
                    )));
                }
                if !section.align().is_power_of_two()
                    || section.align() < required.align
                    || !section.address().is_multiple_of(required.align)
                {
                    return Err(invalid(format!(
                        "section {name:?} does not preserve zero-fill allocation alignment"
                    )));
                }
                None
            } else {
                let Some((offset, length)) = section.file_range() else {
                    return Err(invalid(format!(
                        "section {name:?} is not initialized file data"
                    )));
                };
                if offset
                    .checked_add(length)
                    .is_none_or(|end| end > bytes.len() as u64)
                    || size != length
                    || section.data().map_err(invalid)?.len() as u64 != size
                {
                    return Err(invalid(format!(
                        "invalid initialized extent of section {name:?}"
                    )));
                }
                Some(offset)
            };
            if let object::File::Elf64(elf) = &file {
                let sh = elf.section_by_index(section.index()).map_err(invalid)?;
                let expected_kind = if required.section.is_zero_fill() {
                    object::elf::SHT_NOBITS
                } else {
                    object::elf::SHT_PROGBITS
                };
                if sh.elf_section_header().sh_type(elf.endian()) != expected_kind {
                    return Err(invalid(format!(
                        "section {name:?} has the wrong ELF storage type"
                    )));
                }
                // A zero-size declaration has no byte whose page can be tested.
                // LLD can omit an entire zero-size LOAD but retains the section.
                if kind != OutputKind::Relocatable && size != 0 {
                    let address = section.address();
                    let end = address
                        .checked_add(size)
                        .ok_or_else(|| invalid("section address overflow"))?;
                    if required.section.is_zero_fill() {
                        zero_ranges.push(address..end);
                    }
                    if callbacks.iter().any(|r| r.start < end && address < r.end) {
                        return Err(invalid(format!(
                            "section {name:?} is used for loader callbacks"
                        )));
                    }
                    check_mapping(
                        elf,
                        bytes.len() as u64,
                        section.address(),
                        offset,
                        size,
                        Some(access),
                        target.link_page_size(),
                    )
                    .map_err(|why| invalid(format!("section {name:?}: {why}")))?;
                }
            } else {
                match &file {
                    object::File::MachO64(macho) if kind != OutputKind::Relocatable => {
                        check_macho(macho, flags, section.address(), size, offset)
                            .map_err(|why| invalid(format!("section {name:?}: {why}")))?;
                    },
                    object::File::Pe64(pe) => {
                        check_pe(pe, section.index(), required.section.is_zero_fill())
                            .map_err(|why| invalid(format!("section {name:?}: {why}")))?;
                    },
                    object::File::Coff(_) | object::File::CoffBig(_) | object::File::MachO64(_)
                        if kind == OutputKind::Relocatable => {},
                    _ => return Err(invalid("expected a 64-bit object or linked image")),
                }
            }
            if required.section.is_zero_fill() && found.contains_key(name.as_str()) {
                return Err(invalid(format!(
                    "ambiguous zero-fill carrier {name:?} across archive members"
                )));
            }
            let total = found.entry(name.as_str()).or_default();
            *total = total
                .checked_add(size)
                .ok_or_else(|| invalid(format!("resident extent of {name:?} overflows")))?;
        }
        if !zero_ranges.is_empty()
            && let object::File::Elf64(elf) = &file
        {
            zero_fill::check_initialization(elf, &zero_ranges, target.link_page_size())
                .map_err(invalid)?;
        }
        Ok(())
    }
}

fn check_macho(
    file: &object::read::macho::MachOFile64<'_>,
    flags: NativeDataFlags,
    address: u64,
    size: u64,
    offset: Option<u64>,
) -> Result<(), &'static str> {
    use object::macho::*;
    use object::{ObjectSegment as _, SegmentFlags};
    let end = address.checked_add(size).ok_or("address overflow")?;
    let mut mapped = false;
    for segment in file.segments() {
        let base = segment.address();
        let limit = base.checked_add(segment.size()).ok_or("segment overflow")?;
        if end <= base || address >= limit {
            continue;
        }
        if mapped
            || address < base
            || end > limit
            || segment.name().ok().flatten() != Some(flags.macho_segment())
        {
            return Err("invalid Mach-O mapping");
        }
        let SegmentFlags::MachO {
            flags: attrs,
            initprot,
            ..
        } = segment.flags()
        else {
            return Err("missing Mach-O protections");
        };
        // dyld seals __DATA_CONST after applying fixups.
        let access = if attrs & SG_READ_ONLY != 0 {
            initprot & !VM_PROT_WRITE
        } else {
            initprot
        };
        let expected = match flags {
            NativeDataFlags::ReadOnly => VM_PROT_READ,
            NativeDataFlags::Writable => VM_PROT_READ | VM_PROT_WRITE,
            NativeDataFlags::Executable => VM_PROT_READ | VM_PROT_EXECUTE,
        };
        if access != expected {
            return Err("wrong Mach-O segment access");
        }
        let (start, length) = segment.file_range();
        let delta = address - base;
        let data = segment.data().map_err(|_| "invalid Mach-O segment data")?;
        if let Some(offset) = offset {
            if start.checked_add(delta) != Some(offset) || end - base > length {
                return Err("wrong Mach-O backing range");
            }
        } else if delta < length
            && data[delta as usize..(end - base).min(length) as usize]
                .iter()
                .any(|&byte| byte != 0)
        {
            // File pages are rounded up and may cover the head of S_ZEROFILL.
            return Err("nonzero Mach-O segment padding covers zero-fill");
        }
        mapped = true;
    }
    if !mapped {
        return Err("missing Mach-O mapping");
    }
    Ok(())
}

fn check_pe(
    file: &object::read::pe::PeFile64<'_>,
    index: object::SectionIndex,
    zero: bool,
) -> Result<(), &'static str> {
    use object::LittleEndian as LE;
    use object::pe::*;
    use object::read::pe::{ImageNtHeaders as _, ImageOptionalHeader as _};
    let header = file.nt_headers().optional_header();
    let section = file
        .section_by_index(index)
        .map_err(|_| "missing PE section")?;
    let raw = section.pe_section();
    let start = u64::from(raw.virtual_address.get(LE));
    let end = start + section.size();
    if section.size() == 0
        || !section.align().is_power_of_two()
        || section.align() < 4096
        || !start.is_multiple_of(section.align())
        || start < u64::from(header.size_of_headers())
        || end > u64::from(header.size_of_image())
    {
        return Err("invalid PE mapping");
    }
    let characteristics = raw.characteristics.get(LE);
    if (characteristics & IMAGE_SCN_CNT_UNINITIALIZED_DATA != 0) != zero
        || (zero && raw.size_of_raw_data.get(LE) != 0)
        || (!zero && raw.pointer_to_raw_data.get(LE) < header.size_of_headers())
    {
        return Err("wrong PE storage type");
    }
    for other in file.sections().filter(|s| s.index() != index) {
        let base = u64::from(other.pe_section().virtual_address.get(LE));
        if base < end && base + other.size() > start {
            return Err("overlapping PE sections");
        }
    }
    let directories = file.data_directories();
    for (kind, entry) in directories.enumerate() {
        if kind == IMAGE_DIRECTORY_ENTRY_SECURITY {
            continue;
        } // file offset, not RVA
        let base = u64::from(entry.virtual_address.get(LE));
        if base < end && base + u64::from(entry.size.get(LE)) > start {
            return Err("PE loader directory in Compiler data");
        }
    }
    if zero
        && let Some(blocks) = directories
            .relocation_blocks(file.data(), &file.section_table())
            .map_err(|_| "invalid PE relocations")?
    {
        for block in blocks {
            for relocation in block.map_err(|_| "invalid PE relocation block")? {
                let base = u64::from(relocation.virtual_address);
                if relocation.typ != IMAGE_REL_BASED_ABSOLUTE && base < end && base + 8 > start {
                    return Err("PE relocation modifies zero-fill");
                }
            }
        }
    }
    Ok(())
}

fn section_permissions(raw: SectionFlags, flags: NativeDataFlags) -> (u32, bool) {
    let writable = flags == NativeDataFlags::Writable;
    let executable = flags == NativeDataFlags::Executable;
    let expected_permissions = object::elf::PF_R
        | if writable { object::elf::PF_W } else { 0 }
        | if executable { object::elf::PF_X } else { 0 };
    let permissions_match = match raw {
        SectionFlags::Elf { sh_flags } => {
            let f = u64::from;
            sh_flags & f(object::elf::SHF_ALLOC) != 0
                && sh_flags & f(object::elf::SHF_TLS | object::elf::SHF_COMPRESSED) == 0
                && (sh_flags & f(object::elf::SHF_WRITE) != 0) == writable
                && (sh_flags & f(object::elf::SHF_EXECINSTR) != 0) == executable
        },
        SectionFlags::Coff { characteristics: f } => {
            f & (object::pe::IMAGE_SCN_MEM_DISCARDABLE | object::pe::IMAGE_SCN_LNK_REMOVE) == 0
                && f & object::pe::IMAGE_SCN_MEM_READ != 0
                && (f & object::pe::IMAGE_SCN_MEM_WRITE != 0) == writable
                && (f & object::pe::IMAGE_SCN_MEM_EXECUTE != 0) == executable
        },
        _ => false,
    };
    (expected_permissions, permissions_match)
}

/// SHT_PROGBITS alone does not prevent an external linker from installing
/// the requested bytes as dynamic constructor/destructor tables. Read the
/// program header actually consumed by the loader, not a section spelling.
fn loader_callbacks(
    file: &object::read::elf::ElfFile64<'_>,
    page: u64,
) -> Result<Vec<std::ops::Range<u64>>, LinkError> {
    use object::elf::*;
    use object::read::elf::Dyn as _;
    let endian = file.endian();
    let mut ranges = Vec::new();
    for ph in file.elf_program_headers() {
        let Some(entries) = ph.dynamic(endian, file.data()).map_err(invalid)? else {
            continue;
        };
        check_mapping(
            file,
            file.data().len() as u64,
            ph.p_vaddr(endian),
            Some(ph.p_offset(endian)),
            ph.p_filesz(endian),
            None,
            page,
        )
        .map_err(invalid)?;
        let mut tags = BTreeMap::new();
        let mut terminated = false;
        for entry in entries {
            let tag = entry.tag(endian);
            if tag == DT_NULL {
                terminated = true;
                break;
            }
            if matches!(
                tag,
                DT_INIT
                    | DT_FINI
                    | DT_PREINIT_ARRAY
                    | DT_PREINIT_ARRAYSZ
                    | DT_INIT_ARRAY
                    | DT_INIT_ARRAYSZ
                    | DT_FINI_ARRAY
                    | DT_FINI_ARRAYSZ
            ) && tags.insert(tag, entry.val(endian)).is_some()
            {
                return Err(invalid("duplicate dynamic callback tag"));
            }
        }
        if !terminated {
            return Err(invalid("unterminated dynamic table"));
        }
        for tag in [DT_INIT, DT_FINI] {
            if let Some(&start) = tags.get(&tag)
                && start != 0
            {
                ranges.push(
                    start
                        ..start
                            .checked_add(1)
                            .ok_or_else(|| invalid("callback address overflow"))?,
                );
            }
        }
        for (ptr, len) in [
            (DT_PREINIT_ARRAY, DT_PREINIT_ARRAYSZ),
            (DT_INIT_ARRAY, DT_INIT_ARRAYSZ),
            (DT_FINI_ARRAY, DT_FINI_ARRAYSZ),
        ] {
            match (tags.get(&ptr), tags.get(&len)) {
                (Some(&start), Some(&size)) if size != 0 => ranges.push(
                    start
                        ..start
                            .checked_add(size)
                            .ok_or_else(|| invalid("callback array address overflow"))?,
                ),
                (None, None) | (Some(_), Some(_)) => (),
                _ => return Err(invalid("incomplete dynamic callback array")),
            }
        }
    }
    Ok(ranges)
}

/// The loader maps in program-header order. Walk header/page boundaries, not
/// every page of a potentially large section. Check the effective file mapping
/// as well as permissions: a later LOAD can replace a page with other bytes.
fn check_mapping(
    file: &object::read::elf::ElfFile64<'_>,
    file_len: u64,
    start: u64,
    file_start: Option<u64>,
    size: u64,
    permissions: Option<u32>,
    page: u64,
) -> Result<(), &'static str> {
    use object::elf::{PF_R, PF_W, PF_X, PT_GNU_RELRO, PT_LOAD};
    let mask = page - 1;
    let endian = file.endian();
    let end = start.checked_add(size).ok_or("address overflow")?;
    let mut cursor = start;
    while cursor < end {
        let mut next = end;
        let mut load = None;
        let mut protected = false;
        for header in file.elf_program_headers() {
            let va = header.p_vaddr(endian);
            let mem = header.p_memsz(endian);
            let t = header.p_type(endian);
            if mem == 0 || !matches!(t, PT_LOAD | PT_GNU_RELRO) {
                continue;
            }
            let pages = jai_runtime_abi::mapping::touched_pages(va, mem, page)
                .map_err(|_| "invalid segment page extent")?;
            let (low, high) = (pages.start, pages.end);
            if low > cursor {
                next = next.min(low);
            } else if high > cursor {
                next = next.min(high);
                if t == PT_GNU_RELRO {
                    protected = true;
                } else {
                    load = Some(header);
                }
            }
        }
        let load = load.ok_or("unmapped section extent")?;
        let va = load.p_vaddr(endian);
        let off = load.p_offset(endian);
        let len = load.p_filesz(endian);
        if len > load.p_memsz(endian)
            || off.checked_add(len).is_none_or(|v| v > file_len)
            || (va & mask) != (off & mask)
            || va > cursor
        {
            return Err("invalid LOAD for section extent");
        }
        let file_end = va.checked_add(len).ok_or("file mapping overflow")?;
        match file_start {
            Some(file_start)
                if file_end < next
                    || off.checked_add(cursor - va) != file_start.checked_add(cursor - start) =>
            {
                return Err("LOAD does not map the section's initialized file bytes");
            },
            None if file_end > cursor
                || va
                    .checked_add(load.p_memsz(endian))
                    .is_none_or(|limit| limit < next) =>
            {
                return Err("LOAD does not supply the section from its zero-fill memory tail");
            },
            _ => (),
        }
        let access = load.p_flags(endian) & (PF_R | PF_W | PF_X);
        // Require actual LOAD permissions from entry. RELRO is never evidence
        // that initially writable memory meets a read-only contract. Conversely
        // no portable W/X promise may rely on a loader ignoring a partial tail.
        if access & PF_R == 0 || permissions.is_some_and(|required| access != required) {
            return Err("LOAD permissions do not match the requested access");
        }
        if protected && permissions.is_some_and(|required| required != PF_R) {
            return Err("requested access intersects a GNU_RELRO page");
        }
        cursor = next;
    }
    Ok(())
}
