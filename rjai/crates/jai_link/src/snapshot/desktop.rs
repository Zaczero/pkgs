//! Check the retained block graph while the compiler's relocations still identify
//! its backing. The final image may already use packed dyld chained fixups.

use object::{macho, pe};

use super::SnapshotPublicationError::Section as Invalid;
use super::*;

/// Count published directories (zero or one per compiler object), not rows.
pub(super) fn contribution(file: &object::File<'_>) -> Result<usize, SnapshotPublicationError> {
    if file.kind() != object::ObjectKind::Relocatable {
        return Err(Invalid("expected a relocatable block contribution"));
    }
    let mut found = false;
    for slot in file.sections() {
        let name = checked_name(&slot)?;
        let valid = match slot.flags() {
            SectionFlags::Coff { characteristics } if format::is_coff_block_section(name) => {
                // A writable contribution can land in a second PE section of
                // the same name, outside the runtime's $A..$Z bounds.
                name == format::COFF_BLOCK_SECTION
                    && characteristics & !pe::IMAGE_SCN_ALIGN_MASK
                        == format::COFF_BLOCK_CHARACTERISTICS
            },
            SectionFlags::MachO { flags } if name == format::MACHO_BLOCK_BASE => {
                slot.segment_name().map_err(object_error)? == Some("__DATA")
                    && flags == macho::S_ATTR_NO_DEAD_STRIP
            },
            _ => continue,
        };
        if found
            || !matches!(
                (file.format(), file.architecture()),
                (
                    BinaryFormat::Coff | BinaryFormat::MachO,
                    Architecture::X86_64 | Architecture::Aarch64
                )
            )
            || !file.is_little_endian()
            || !valid
            || slot.align() != 8
            || slot.size() != 8
            || slot.relocations().count() != 1
        {
            return Err(Invalid(
                "expected a unique retained block slot with runtime section attributes",
            ));
        }
        found = true;
        let (directory, offset) = metadata(file, &slot, 0, 8, 0)?;
        if !matches!(storage(&directory)?, Storage::Constant) {
            return Err(Invalid("block directory is not constant data"));
        }
        let count = word(section_data_range(&directory, offset, 16)?);
        let length = count
            .checked_mul(16)
            .filter(|n| *n != 0)
            .ok_or(Invalid("invalid block count"))?;
        let (rows, start) = metadata(file, &directory, offset, 16, 8)?;
        if !matches!(storage(&rows)?, Storage::Writable) {
            return Err(Invalid("block rows are not initialized writable data"));
        }
        let bytes = section_data_range(&rows, start, length)?;
        validate_rows(file, &rows, start, bytes)?;
    }
    Ok(usize::from(found))
}

fn checked_name<'data>(
    section: &impl ObjectSection<'data>,
) -> Result<&'data str, SnapshotPublicationError> {
    // Unrelated COFF names need not be UTF-8. All reserved names are ASCII.
    let raw = section.name_bytes().map_err(object_error)?;
    if raw.starts_with(format::NOTE_SECTION_PREFIX.as_bytes())
        || raw == format::RETIREMENT_SECTION.as_bytes()
    {
        return Err(Invalid("snapshot notes require ELF"));
    }
    match std::str::from_utf8(raw) {
        Ok(name) => Ok(name),
        Err(_)
            if raw.split(|&byte| byte == b'$').next()
                == Some(format::COFF_BLOCK_BASE.as_bytes()) =>
        {
            Err(Invalid("invalid retained block section suffix"))
        },
        Err(_) => Ok(""),
    }
}

pub(super) fn validate_count(
    count: usize,
    expected: &[Requirement],
) -> Result<(), SnapshotPublicationError> {
    if let Some(missing) = expected.get(count) {
        return Err(SnapshotPublicationError::MissingContribution(*missing));
    }
    if count > expected.len() {
        return Err(Invalid("unexpected retained block directory"));
    }
    Ok(())
}

/// The link can extract additional contributors from external archives. Check
/// the lower bound in *one* section: on PE, different characteristics create
/// disjoint identically named sections outside the runtime sentinel range.
/// Do not interpret loaded addresses here: dyld can encode chained fixups.
pub(super) fn validate_image(
    bytes: &[u8],
    kind: crate::OutputKind,
    target: &TargetSpec,
    expected: &[Requirement],
) -> Result<(), SnapshotPublicationError> {
    let file = object::File::parse(bytes).map_err(object_error)?;
    crate::compiler_sections::validate_native_kind(&file, kind, target)
        .map_err(SnapshotPublicationError::Object)?;
    let mut count = None;
    for section in file.sections() {
        let name = checked_name(&section)?;
        let valid = match section.flags() {
            SectionFlags::Coff { characteristics } if format::is_coff_block_section(name) => {
                name == format::COFF_BLOCK_BASE
                    && characteristics == format::COFF_BLOCK_CHARACTERISTICS
            },
            SectionFlags::MachO { flags } if name == format::MACHO_BLOCK_BASE => {
                section.segment_name().map_err(object_error)? == Some("__DATA")
                    && flags & (macho::SECTION_TYPE | macho::S_ATTR_DEBUG) == macho::S_REGULAR
            },
            _ => continue,
        };
        if count.is_some()
            || !valid
            || section.align() < format::WORD_BYTES
            || !section.address().is_multiple_of(format::WORD_BYTES)
            || !section.size().is_multiple_of(format::WORD_BYTES)
        {
            return Err(Invalid("invalid or split retained block section"));
        }
        // Use VirtualSize, not the file-aligned raw size of a PE section.
        let slots = section_data_range(&section, 0, section.size())?;
        count = Some(
            slots
                .as_chunks::<8>()
                .0
                .iter()
                .filter(|s| u64::from_le_bytes(**s) != 0)
                .count(),
        );
    }
    if let Some(missing) = expected.get(count.unwrap_or(0)) {
        return Err(SnapshotPublicationError::MissingContribution(*missing));
    }
    Ok(())
}

enum Storage {
    Constant,
    Writable,
    ZeroFill,
}

fn storage(section: &object::Section<'_, '_>) -> Result<Storage, SnapshotPublicationError> {
    match section.flags() {
        SectionFlags::Coff { characteristics } => {
            let flags = characteristics
                & !(pe::IMAGE_SCN_ALIGN_MASK
                    | pe::IMAGE_SCN_LNK_COMDAT
                    | pe::IMAGE_SCN_LNK_NRELOC_OVFL);
            let data = pe::IMAGE_SCN_MEM_READ | pe::IMAGE_SCN_CNT_INITIALIZED_DATA;
            if flags == data {
                return Ok(Storage::Constant);
            }
            if flags == data | pe::IMAGE_SCN_MEM_WRITE {
                return Ok(Storage::Writable);
            }
            if flags
                == pe::IMAGE_SCN_CNT_UNINITIALIZED_DATA
                    | pe::IMAGE_SCN_MEM_READ
                    | pe::IMAGE_SCN_MEM_WRITE
            {
                return Ok(Storage::ZeroFill);
            }
        },
        // LLVM emits relocated constants in __DATA,__const, not __TEXT.
        SectionFlags::MachO { flags }
            if section.segment_name().map_err(object_error)? == Some("__DATA") =>
        {
            match (section_name(section)?, flags & macho::SECTION_TYPE) {
                ("__const", macho::S_REGULAR) => return Ok(Storage::Constant),
                ("__data", macho::S_REGULAR) => return Ok(Storage::Writable),
                ("__bss" | "__common", macho::S_ZEROFILL) => return Ok(Storage::ZeroFill),
                _ => {},
            }
        },
        _ => {},
    }
    Err(Invalid("invalid block storage section"))
}

fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().expect("complete block field"))
}

// All compiler pointers here use an in-place addend. Scan only once even
// when the rows share .data with a large, relocation-rich payload.
fn pointers(
    section: &object::Section<'_, '_>,
    start: u64,
    length: u64,
    mut visit: impl FnMut(u64, RelocationTarget) -> Result<(), SnapshotPublicationError>,
) -> Result<(), SnapshotPublicationError> {
    let end = start
        .checked_add(length)
        .ok_or(Invalid("block metadata range overflow"))?;
    for (offset, relocation) in section.relocations() {
        if offset >= end
            || offset.saturating_add(u64::from(relocation.size()).div_ceil(8).max(1)) <= start
        {
            continue;
        }
        if offset < start
            || relocation.kind() != RelocationKind::Absolute
            || relocation.size() != 64
            || relocation.subtractor().is_some()
            || !relocation.has_implicit_addend()
            || relocation.addend() != 0
        {
            return Err(Invalid("invalid block pointer relocation"));
        }
        visit(offset - start, relocation.target())?;
    }
    Ok(())
}

fn resolve<'data, 'file>(
    file: &'file object::File<'data>,
    target: RelocationTarget,
    raw: u64,
) -> Result<(object::Section<'data, 'file>, u64), SnapshotPublicationError> {
    // Non-external Mach-O relocations encode the original object address,
    // whereas symbol relocations store just the displacement from the symbol.
    let addend = if let RelocationTarget::Section(index) = target {
        raw.checked_sub(
            file.section_by_index(index)
                .map_err(object_error)?
                .address(),
        )
        .ok_or(Invalid("block address precedes section"))?
    } else {
        raw
    };
    let resolved = resolve_object_target(
        file,
        0,
        target,
        i64::try_from(addend).map_err(object_error)?,
    )?;
    if resolved.weak {
        return Err(Invalid("weak block pointer target"));
    }
    let (_, index, offset) = location_section(resolved.location)?;
    Ok((file.section_by_index(index).map_err(object_error)?, offset))
}

fn metadata<'data, 'file>(
    file: &'file object::File<'data>,
    source: &object::Section<'_, '_>,
    start: u64,
    length: u64,
    field: u64,
) -> Result<(object::Section<'data, 'file>, u64), SnapshotPublicationError> {
    let mut target = None;
    pointers(source, start, length, |offset, pointer| {
        if offset != field || target.replace(pointer).is_some() {
            return Err(Invalid("unexpected block metadata relocation"));
        }
        Ok(())
    })?;
    let target = target.ok_or(Invalid("missing block metadata pointer"))?;
    if let RelocationTarget::Symbol(index) = target
        && !file
            .symbol_by_index(index)
            .map_err(object_error)?
            .is_local()
    {
        return Err(Invalid("nonlocal block metadata"));
    }
    let raw = word(section_data_range(source, start + field, 8)?);
    let (section, offset) = resolve(file, target, raw)?;
    if section.align() < 8 || !offset.is_multiple_of(8) {
        return Err(Invalid("misaligned block metadata"));
    }
    Ok((section, offset))
}

fn validate_rows(
    file: &object::File<'_>,
    rows: &object::Section<'_, '_>,
    start: u64,
    bytes: &[u8],
) -> Result<(), SnapshotPublicationError> {
    // LLVM uses one unsplit carrier. COFF and Mach-O commonly enumerate
    // relocations in opposite orders; mark fields, then walk in runtime order.
    let mut seen = vec![false; bytes.len() / 16];
    let mut carrier = None;
    pointers(rows, start, bytes.len() as u64, |offset, target| {
        if !offset.is_multiple_of(16) || std::mem::replace(&mut seen[offset as usize / 16], true) {
            return Err(Invalid("unexpected block row relocation"));
        }
        if carrier
            .replace(target)
            .is_some_and(|previous| previous != target)
        {
            return Err(Invalid("block bases do not reference one carrier"));
        }
        Ok(())
    })?;
    let target = carrier.ok_or(Invalid("missing block carrier"))?;
    let (payload, first) = resolve(file, target, word(bytes))?;
    if matches!(storage(&payload)?, Storage::Constant) {
        return Err(Invalid("block payload is not writable"));
    }
    let mut previous_end = 0;
    for (row, present) in bytes.as_chunks::<16>().0.iter().zip(seen) {
        if !present {
            return Err(Invalid("missing block base relocation"));
        }
        let base = word(row)
            .checked_sub(word(bytes))
            .and_then(|delta| first.checked_add(delta))
            .ok_or(Invalid("invalid block base displacement"))?;
        let extent = word(&row[8..]);
        let end = base
            .checked_add(extent)
            .ok_or(Invalid("block extent overflow"))?;
        if extent == 0
            || extent > i64::MAX as u64
            || base < previous_end
            || end > payload.size()
            || (payload.index() == rows.index() && base < start + bytes.len() as u64 && end > start)
        {
            return Err(Invalid("unordered, overlapping or out-of-range block"));
        }
        previous_end = end;
    }
    Ok(())
}
