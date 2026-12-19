//! Validate loader writes to the zero-fill ranges selected in a linked ELF.

use std::collections::BTreeMap;

use object::read::elf::{ProgramHeader as _, SectionHeader as _};
use object::{Object, ObjectSection};

use super::check_mapping;

const REL_SIZE: u64 = size_of::<object::elf::Rel64<object::Endianness>>() as u64;
const RELA_SIZE: u64 = size_of::<object::elf::Rela64<object::Endianness>>() as u64;
const RELR_SIZE: u64 = size_of::<object::elf::Relr64<object::Endianness>>() as u64;
const SYM_SIZE: u64 = size_of::<object::elf::Sym64<object::Endianness>>() as u64;

/// Bind the object reader's relocation sections to the tables actually
/// selected by the loader. Neither an unreferenced section nor a section
/// header pointing at unrelated bytes witnesses the loader's writes.
fn check_relocation_table(
    file: &object::read::elf::ElfFile64<'_>,
    kind: u32,
    start: u64,
    size: u64,
    page: u64,
) -> Result<(), &'static str> {
    use object::elf::*;
    let endian = file.endian();
    let stride = match kind {
        SHT_REL => REL_SIZE,
        SHT_RELA => RELA_SIZE,
        SHT_RELR => RELR_SIZE,
        _ => return Err("unsupported dynamic relocation format"),
    };
    if !size.is_multiple_of(stride) {
        return Err("incomplete dynamic relocation record");
    }
    let mut at = start;
    let end = start
        .checked_add(size)
        .ok_or("dynamic relocation table overflow")?;
    while at < end {
        let header = file
            .elf_section_table()
            .iter()
            .find(|h| {
                h.sh_type(endian) == kind
                    && (kind == SHT_RELR
                        || h.link(endian) == file.elf_dynamic_symbol_table().section())
                    && h.sh_addr(endian) <= at
                    && at - h.sh_addr(endian) < h.sh_size(endian)
            })
            .ok_or("mapped dynamic relocations lack their readable relocation section")?;
        let base = header.sh_addr(endian);
        let delta = at - base;
        let take = (header.sh_size(endian) - delta).min(end - at);
        if !delta.is_multiple_of(stride)
            || !take.is_multiple_of(stride)
            || header.sh_entsize(endian) != stride
        {
            return Err("invalid dynamic relocation section stride");
        }
        let readable = match kind {
            SHT_REL => header.rel(endian, file.data()).map(|r| r.is_some()),
            SHT_RELA => header.rela(endian, file.data()).map(|r| r.is_some()),
            SHT_RELR => header.relr(endian, file.data()).map(|r| r.is_some()),
            _ => unreachable!(),
        };
        if !matches!(readable, Ok(true)) {
            return Err("unreadable dynamic relocation records");
        }
        let offset = header
            .sh_offset(endian)
            .checked_add(delta)
            .ok_or("relocation file offset overflow")?;
        check_mapping(
            file,
            file.data().len() as u64,
            at,
            Some(offset),
            take,
            None,
            page,
        )?;
        at += take;
    }
    Ok(())
}

/// NOBITS describes storage before dynamic relocation. Incoming references
/// are fine; loader writes *into* this range would defeat the initializer.
pub(super) fn check_initialization(
    file: &object::read::elf::ElfFile64<'_>,
    ranges: &[std::ops::Range<u64>],
    page: u64,
) -> Result<(), &'static str> {
    use object::elf::*;
    use object::read::elf::Dyn as _;
    use object::{ObjectSymbol as _, ObjectSymbolTable as _};
    let overlaps = |site: u64, length: u64| {
        length != 0
            && ranges.iter().any(|r| {
                site < r.end && site.checked_add(length).is_none_or(|limit| r.start < limit)
            })
    };
    let endian = file.endian();
    let mut tags = BTreeMap::new();
    for ph in file.elf_program_headers() {
        let Some(dynamic) = ph
            .dynamic(endian, file.data())
            .map_err(|_| "invalid dynamic table")?
        else {
            continue;
        };
        for entry in dynamic {
            match entry.d_tag(endian) {
                DT_NULL => break,
                DT_ANDROID_REL | DT_ANDROID_RELA | DT_ANDROID_RELR => {
                    return Err("cannot validate packed Android relocations for zero-fill data");
                },
                tag @ (DT_RELA | DT_REL | DT_RELR | DT_JMPREL | DT_PLTREL | DT_PLTRELSZ
                | DT_RELASZ | DT_RELAENT | DT_RELSZ | DT_RELENT | DT_RELRSZ | DT_RELRENT
                | DT_SYMTAB | DT_SYMENT) => {
                    if tags.insert(tag, entry.val(endian)).is_some() {
                        return Err("duplicate dynamic relocation metadata");
                    }
                },
                _ => (),
            }
        }
    }
    for (tag, len, kind, ent, stride) in [
        (DT_REL, DT_RELSZ, SHT_REL, DT_RELENT, REL_SIZE),
        (DT_RELA, DT_RELASZ, SHT_RELA, DT_RELAENT, RELA_SIZE),
        (DT_RELR, DT_RELRSZ, SHT_RELR, DT_RELRENT, RELR_SIZE),
    ] {
        match (tags.get(&tag), tags.get(&len)) {
            (Some(start), Some(size)) => {
                if tags.get(&ent) != Some(&stride) {
                    return Err("invalid dynamic table entry size");
                }
                check_relocation_table(file, kind, *start, *size, page)?;
            },
            (None, None) => (),
            _ => return Err("incomplete dynamic relocation table"),
        }
    }
    match (
        tags.get(&DT_JMPREL),
        tags.get(&DT_PLTRELSZ),
        tags.get(&DT_PLTREL),
    ) {
        (Some(start), Some(size), Some(&encoding)) => {
            let kind = if encoding == DT_RELA as u64 {
                SHT_RELA
            } else if encoding == DT_REL as u64 {
                SHT_REL
            } else {
                return Err("unrecognized PLT relocation format");
            };
            check_relocation_table(file, kind, *start, *size, page)?;
        },
        (None, None, None) => (),
        _ => return Err("incomplete dynamic PLT relocation table"),
    }
    let mut checked_copy_table = false;
    for (site, relocation) in file.dynamic_relocations().into_iter().flatten() {
        let object::RelocationFlags::Elf { r_type } = relocation.flags() else {
            return Err("unknown dynamic relocation");
        };
        let width = match (file.architecture(), r_type) {
            (_, 0) => continue,
            (object::Architecture::X86_64, R_X86_64_COPY)
            | (object::Architecture::Aarch64, R_AARCH64_COPY) => {
                let object::RelocationTarget::Symbol(index) = relocation.target() else {
                    return Err("invalid copy relocation");
                };
                if !checked_copy_table {
                    let table = file
                        .section_by_index(file.elf_dynamic_symbol_table().section())
                        .map_err(|_| "invalid copy symbol table")?;
                    if tags.get(&DT_SYMTAB) != Some(&table.address())
                        || tags.get(&DT_SYMENT) != Some(&SYM_SIZE)
                    {
                        return Err("copy relocation does not use the inspected symbol table");
                    }
                    let (offset, size) = table
                        .file_range()
                        .ok_or("copy relocation symbols lack file backing")?;
                    check_mapping(
                        file,
                        file.data().len() as u64,
                        table.address(),
                        Some(offset),
                        size,
                        None,
                        page,
                    )?;
                    checked_copy_table = true;
                }
                file.dynamic_symbol_table()
                    .ok_or("missing dynamic symbol table")?
                    .symbol_by_index(index)
                    .map_err(|_| "invalid dynamic symbol")?
                    .size()
            },
            (object::Architecture::X86_64, R_X86_64_TLSDESC)
            | (object::Architecture::Aarch64, R_AARCH64_TLSDESC) => 16,
            _ if relocation.size() == 0 => 8,
            _ => u64::from(relocation.size().div_ceil(8)),
        };
        if overlaps(site, width) {
            return Err("dynamic relocation writes zero-fill data");
        }
    }
    for header in file.elf_section_table().iter() {
        if let Some(mut sites) = header
            .relr(endian, file.data())
            .map_err(|_| "invalid RELR table")?
            && sites.any(|site| overlaps(site, 8))
        {
            return Err("relative relocation writes zero-fill data");
        }
    }
    Ok(())
}
