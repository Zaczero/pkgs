//! Keep Rust builtins' DWARF 4 ranges with their code during ELF section GC.
//! LLD tombstones a dead low_pc, but unrelocated range offsets can wrap around
//! that base. For a single text owner, SHF_LINK_ORDER drops both or neither.

use object::read::archive::{ArchiveFile, ArchiveKind};
use object::read::elf::{FileHeader, Rela, SectionHeader, SectionTable};
use object::{LittleEndian as LE, SectionIndex, elf, pod, read};

use crate::LinkError;

type Header = elf::FileHeader64<LE>;
type Section = elf::SectionHeader64<LE>;

/// Return the number of changed members. Walk the archive before
/// touching any bytes; unknown member layouts pass through unchanged.
pub(crate) fn associate_builtins(archive: &mut [u8]) -> Result<usize, LinkError> {
    let invalid = |error: read::Error| LinkError::Driver {
        operation: "read Rust runtime archive",
        message: error.to_string(),
    };
    let file = ArchiveFile::parse(&*archive).map_err(invalid)?;
    if file.is_thin() || !matches!(file.kind(), ArchiveKind::Gnu | ArchiveKind::Gnu64) {
        return Ok(0);
    }
    let mut edits = Vec::new();
    for member in file.members() {
        let member = member.map_err(invalid)?;
        let data = member.data(&*archive).map_err(invalid)?;
        if is_builtin(member.name())
            && let Some(headers) = linked_headers(data)
        {
            edits.push((member.file_range().0 as usize, headers));
        }
    }
    let changed = edits.len();
    for (base, headers) in edits {
        for (offset, header) in headers {
            let start = base + offset;
            archive[start..start + size_of::<Section>()].copy_from_slice(pod::bytes_of(&header));
        }
    }
    Ok(changed)
}

fn is_builtin(name: &[u8]) -> bool {
    let Some((hash, unit)) = str::from_utf8(name)
        .ok()
        .and_then(|name| name.strip_prefix("compiler_builtins-"))
        .and_then(|name| name.split_once('.'))
    else {
        return false;
    };
    !hash.is_empty() && unit.starts_with("compiler_builtins.") && unit.ends_with(".rcgu.o")
}

fn linked_headers(data: &[u8]) -> Option<[(usize, Section); 4]> {
    let file = Header::parse(data).ok()?;
    if !file.is_little_endian()
        || file.e_type(LE) != elf::ET_REL
        || !matches!(file.e_machine(LE), elf::EM_AARCH64 | elf::EM_X86_64)
        || file.e_shoff(LE) < size_of::<Header>() as u64
    {
        return None;
    }
    let sections = file.sections(LE, data).ok()?;
    let mut text = None;
    let mut info = None;
    let mut aranges = None;
    let mut line = None;
    let mut ranges = None;
    for (index, section) in sections.enumerate().skip(1) {
        // LLVM puts the header table after all section payloads.
        if let Some((offset, size)) = section.file_range(LE)
            && offset.checked_add(size)? > file.e_shoff(LE)
        {
            return None;
        }
        let flags = section.sh_flags(LE);
        if flags & u64::from(elf::SHF_EXECINSTR) != 0 && section.sh_size(LE) != 0 {
            if flags != u64::from(elf::SHF_ALLOC | elf::SHF_EXECINSTR)
                || section.sh_type(LE) != elf::SHT_PROGBITS
                || text.is_some()
            {
                return None;
            }
            text = Some(index);
        }
        let slot = match sections.section_name(LE, section).ok()? {
            b".debug_info" => &mut info,
            b".debug_aranges" => &mut aranges,
            b".debug_line" => &mut line,
            b".debug_ranges" => &mut ranges,
            b".debug_str" | b".debug_abbrev" => continue,
            name if name.starts_with(b".debug_") => return None,
            _ => continue,
        };
        if section.sh_type(LE) != elf::SHT_PROGBITS
            || flags != 0
            || section.sh_link(LE) != 0
            || section.sh_size(LE) == 0
            || slot.is_some()
        {
            return None;
        }
        *slot = Some((index, *section));
    }
    let text = text?;
    let [info, aranges, line, ranges] = [info?, aranges?, line?, ranges?];
    dwarf4_units(info.1.data(LE, data).ok()?)?;
    local_relocations(data, &sections, text, [info.0, aranges.0, line.0])?;
    Some([info, aranges, line, ranges].map(|(index, mut header)| {
        header.sh_flags.set(LE, u64::from(elf::SHF_LINK_ORDER));
        header.sh_link.set(LE, text.0 as u32);
        (
            file.e_shoff(LE) as usize + index.0 * size_of::<Section>(),
            header,
        )
    }))
}

// Several DWARF32 units can share the same text section. Only inspect their
// framing and version; no DIEs, address fields or range offsets are rewritten.
fn dwarf4_units(data: &[u8]) -> Option<()> {
    let mut units = read::Bytes(data);
    while !units.is_empty() {
        let length = units.read::<object::U32<LE>>().ok()?.get(LE);
        if !(7..0xFFFF_FFF0).contains(&length) {
            return None;
        }
        let mut unit = units.read_bytes(length as usize).ok()?;
        if unit.read::<object::U16<LE>>().ok()?.get(LE) != 4 {
            return None;
        }
    }
    Some(())
}

// Use sh_info and sh_link, not relocation section names. Each of info,
// aranges and line must reference text locally; ranges must be relative.
fn local_relocations<'data>(
    data: &'data [u8],
    sections: &SectionTable<'data, Header>,
    text: SectionIndex,
    owners: [SectionIndex; 3],
) -> Option<()> {
    let mut references_text = [false; 3];
    let name = |index| {
        sections
            .section_name(LE, sections.section(index).ok()?)
            .ok()
    };
    for section in sections.iter() {
        match section.sh_type(LE) {
            elf::SHT_RELA => (),
            elf::SHT_REL | elf::SHT_CREL | elf::SHT_RELR => return None,
            _ => continue,
        }
        let target = section.info_link(LE);
        if !name(target)?.starts_with(b".debug_") {
            continue;
        }
        let slot = owners.iter().position(|&index| index == target)?;
        let (relocations, link) = section.rela(LE, data).ok()??;
        let symtab = sections.section(link).ok()?;
        if section.sh_entsize(LE) != size_of::<elf::Rela64<LE>>() as u64
            || symtab.sh_type(LE) != elf::SHT_SYMTAB
            || symtab.sh_entsize(LE) != size_of::<elf::Sym64<LE>>() as u64
        {
            return None;
        }
        let symbols = sections.symbol_table_by_index(LE, data, link).ok()?;
        for relocation in relocations {
            let index = relocation.symbol(LE, false)?;
            let symbol = symbols.symbol(index).ok()?;
            if symbol.st_bind() != elf::STB_LOCAL {
                return None;
            }
            let source = symbols.symbol_section(LE, symbol, index).ok()??;
            if source == text {
                references_text[slot] = true;
            } else if !name(source)?.starts_with(b".debug_") {
                return None;
            }
        }
    }
    references_text.into_iter().all(|found| found).then_some(())
}
