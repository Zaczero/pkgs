use super::*;

pub(super) fn object_error(error: impl fmt::Debug) -> SnapshotPublicationError {
    SnapshotPublicationError::Object(format!("{error:?}"))
}

pub(super) fn section_name<'data, S: ObjectSection<'data>>(
    section: &S,
) -> Result<&'data str, SnapshotPublicationError> {
    section.name().map_err(object_error)
}

pub(super) fn elf_section_flags<'data, S: ObjectSection<'data>>(
    section: &S,
) -> Result<u64, SnapshotPublicationError> {
    match section.flags() {
        SectionFlags::Elf { sh_flags } => Ok(sh_flags),
        _ => Err(SnapshotPublicationError::Section(
            "snapshot metadata is not in an ELF section",
        )),
    }
}

pub(super) fn validate_note_section<'data, S: ObjectSection<'data>>(
    section: &S,
) -> Result<(), SnapshotPublicationError> {
    let flags = elf_section_flags(section)?;
    let required = object::elf::SHF_ALLOC as u64 | object::elf::SHF_GNU_RETAIN as u64;
    let forbidden = object::elf::SHF_WRITE as u64
        | object::elf::SHF_EXECINSTR as u64
        | object::elf::SHF_TLS as u64
        | object::elf::SHF_GROUP as u64
        | object::elf::SHF_MERGE as u64;
    if section.kind() != SectionKind::Note
        || flags & required != required
        || flags & forbidden != 0
        || section.align() < format::NOTE_ALIGNMENT as u64
    {
        return Err(SnapshotPublicationError::Section(
            "RJAI note must be allocated, retained, read-only SHT_NOTE",
        ));
    }
    Ok(())
}

pub(super) fn validate_data_section<'data, S: ObjectSection<'data>>(
    section: &S,
    expected_name: &'static str,
    minimum_alignment: u64,
) -> Result<(), SnapshotPublicationError> {
    if section_name(section)? != expected_name {
        return Err(SnapshotPublicationError::Section(expected_name));
    }
    let flags = elf_section_flags(section)?;
    let required = object::elf::SHF_ALLOC as u64 | object::elf::SHF_WRITE as u64;
    let forbidden = object::elf::SHF_EXECINSTR as u64
        | object::elf::SHF_TLS as u64
        | object::elf::SHF_GROUP as u64
        | object::elf::SHF_MERGE as u64;
    if section.kind() != SectionKind::Data
        || flags & required != required
        || flags & forbidden != 0
        || section.align() < minimum_alignment
    {
        return Err(SnapshotPublicationError::Section(expected_name));
    }
    Ok(())
}

pub(super) fn resolve_object_target(
    file: &object::File<'_>,
    member: u32,
    target: RelocationTarget,
    addend: i64,
) -> Result<ResolvedObjectTarget, SnapshotPublicationError> {
    let (section, base_offset, weak) = match target {
        RelocationTarget::Symbol(index) => {
            let symbol = file.symbol_by_index(index).map_err(object_error)?;
            let section_index = symbol
                .section_index()
                .ok_or(SnapshotPublicationError::Section(
                    "snapshot relocation target is undefined",
                ))?;
            let section = file.section_by_index(section_index).map_err(object_error)?;
            let offset = symbol.address().checked_sub(section.address()).ok_or(
                SnapshotPublicationError::Section("snapshot target precedes its section"),
            )?;
            (section_index, offset, symbol.is_weak())
        },
        RelocationTarget::Section(section) => (section, 0, false),
        _ => {
            return Err(SnapshotPublicationError::Section(
                "snapshot relocation target is not a section symbol",
            ));
        },
    };
    let offset = u64::try_from(i128::from(base_offset) + i128::from(addend))
        .map_err(|_| SnapshotPublicationError::Section("snapshot target offset overflows"))?;
    Ok(ResolvedObjectTarget {
        location: Location::Object {
            member,
            section,
            offset,
        },
        weak,
    })
}

pub(super) fn is_relative_64_relocation(
    architecture: Architecture,
    relocation: &Relocation,
) -> bool {
    match (architecture, relocation.flags()) {
        (
            Architecture::X86_64,
            RelocationFlags::Elf {
                r_type: object::elf::R_X86_64_PC64,
            },
        )
        | (
            Architecture::Aarch64,
            RelocationFlags::Elf {
                r_type: object::elf::R_AARCH64_PREL64,
            },
        ) => true,
        _ => relocation.kind() == RelocationKind::Relative && relocation.size() == 64,
    }
}

pub(super) fn object_relative_relocation(
    file: &object::File<'_>,
    member: u32,
    source_section: SectionIndex,
    field_offset: u64,
    fragment: u32,
    field_name: &'static str,
) -> Result<ResolvedObjectTarget, SnapshotPublicationError> {
    let section = file
        .section_by_index(source_section)
        .map_err(object_error)?;
    let data = section.data().map_err(object_error)?;
    let field_end = field_offset
        .checked_add(8)
        .ok_or(SnapshotPublicationError::Relocation {
            field: field_name,
            fragment,
        })?;
    let start =
        usize::try_from(field_offset).map_err(|_| SnapshotPublicationError::Relocation {
            field: field_name,
            fragment,
        })?;
    let end = usize::try_from(field_end).map_err(|_| SnapshotPublicationError::Relocation {
        field: field_name,
        fragment,
    })?;
    if data
        .get(start..end)
        .is_none_or(|bytes| bytes.iter().any(|byte| *byte != 0))
    {
        return Err(SnapshotPublicationError::Relocation {
            field: field_name,
            fragment,
        });
    }

    let mut found = None;
    for (offset, relocation) in section.relocations() {
        let relocation_bytes = u64::from(relocation.size().max(8).div_ceil(8));
        let relocation_end =
            offset
                .checked_add(relocation_bytes)
                .ok_or(SnapshotPublicationError::Relocation {
                    field: field_name,
                    fragment,
                })?;
        if offset >= field_end || relocation_end <= field_offset {
            continue;
        }
        if offset != field_offset
            || !is_relative_64_relocation(file.architecture(), &relocation)
            || relocation.has_implicit_addend()
            || relocation.subtractor().is_some()
            || found.is_some()
        {
            return Err(SnapshotPublicationError::Relocation {
                field: field_name,
                fragment,
            });
        }
        found = Some(
            resolve_object_target(file, member, relocation.target(), relocation.addend()).map_err(
                |_| SnapshotPublicationError::Relocation {
                    field: field_name,
                    fragment,
                },
            )?,
        );
    }
    found.ok_or(SnapshotPublicationError::Relocation {
        field: field_name,
        fragment,
    })
}

pub(super) fn validate_note_suffix(
    name: &str,
    descriptor: &Descriptor,
) -> Result<(), SnapshotPublicationError> {
    let suffix =
        name.strip_prefix(format::NOTE_SECTION_PREFIX)
            .ok_or(SnapshotPublicationError::Section(
                "RJAI record is outside a retained snapshot note section",
            ))?;
    if suffix != descriptor.fragment_index().to_string() {
        return Err(SnapshotPublicationError::FragmentSet(
            *descriptor.requirement(),
        ));
    }
    Ok(())
}

pub(super) fn location_section(
    location: Location,
) -> Result<(u32, SectionIndex, u64), SnapshotPublicationError> {
    match location {
        Location::Object {
            member,
            section,
            offset,
        } => Ok((member, section, offset)),
        Location::Image(_) => Err(SnapshotPublicationError::Section(
            "object relocation resolved to an image address",
        )),
    }
}

pub(super) fn section_data_range<'data, S: ObjectSection<'data>>(
    section: &S,
    offset: u64,
    size: u64,
) -> Result<&'data [u8], SnapshotPublicationError> {
    let bytes = section
        .data_range(
            section
                .address()
                .checked_add(offset)
                .ok_or(SnapshotPublicationError::Section(
                    "snapshot section range overflows",
                ))?,
            size,
        )
        .map_err(object_error)?
        .ok_or(SnapshotPublicationError::Section(
            "snapshot backing extends past its section",
        ))?;
    if u64::try_from(bytes.len()).ok() != Some(size) {
        return Err(SnapshotPublicationError::Section(
            "snapshot backing has a truncated file extent",
        ));
    }
    Ok(bytes)
}

fn collect_object_records(
    file: &object::File<'_>,
    member: u32,
) -> Result<Vec<Record>, SnapshotPublicationError> {
    let has_snapshot_section = file.sections().any(|section| {
        section.name().is_ok_and(|name| {
            name.starts_with(format::NOTE_SECTION_PREFIX) || name == format::RETIREMENT_SECTION
        })
    });
    if file.format() != BinaryFormat::Elf {
        if has_snapshot_section {
            return Err(SnapshotPublicationError::Section(
                "snapshot metadata requires a supported ELF object",
            ));
        }
        return Ok(Vec::new());
    }
    if !file.is_64()
        || file.endianness() != Endianness::Little
        || !matches!(
            file.architecture(),
            Architecture::X86_64 | Architecture::Aarch64
        )
    {
        if has_snapshot_section {
            return Err(SnapshotPublicationError::Section(
                "snapshot metadata requires supported 64-bit little-endian ELF",
            ));
        }
        return Ok(Vec::new());
    }

    let mut records = Vec::new();
    for section in file.sections() {
        let name = section_name(&section)?;
        if name == format::PAYLOAD_SECTION {
            validate_data_section(&section, format::PAYLOAD_SECTION, format::WORD_BYTES)?;
            continue;
        }
        if name == format::RETIREMENT_SECTION {
            validate_data_section(&section, format::RETIREMENT_SECTION, format::WORD_BYTES)?;
            continue;
        }
        let is_snapshot_note = name.starts_with(format::NOTE_SECTION_PREFIX);
        if is_snapshot_note {
            validate_note_section(&section)?;
        } else if section.kind() != SectionKind::Note {
            continue;
        }

        let note_data = section.data().map_err(object_error)?;
        if note_data.is_empty() {
            if is_snapshot_note {
                return Err(SnapshotPublicationError::Section(
                    "RJAI snapshot note section is empty",
                ));
            }
            continue;
        }
        let note_size = u64::try_from(note_data.len())
            .map_err(|_| SnapshotPublicationError::Object("note extent overflows".into()))?;
        let base = note_data.as_ptr() as u64;
        let segments = [Segment::load(0, note_size, note_size, PROGRAM_READ)
            .map_err(SnapshotPublicationError::Mapping)?];
        // The parser borrows this immutable object-file buffer. Its section
        // flags are checked separately against the ELF publication contract.
        let mapping = EffectiveMapping::new(base, 4096, &segments)
            .map_err(SnapshotPublicationError::Mapping)?;
        let segment = mapping
            .readable_file_range(base, note_size)
            .map_err(SnapshotPublicationError::Mapping)?;
        let mut notes =
            Notes::from_bytes(segment, note_data).map_err(SnapshotPublicationError::Format)?;
        let mut found = 0usize;
        for parsed in &mut notes {
            let note = parsed.map_err(SnapshotPublicationError::Format)?;
            if !is_snapshot_note {
                return Err(SnapshotPublicationError::Section(
                    "RJAI record is outside a retained snapshot note section",
                ));
            }
            found += 1;
            if found != 1 {
                return Err(SnapshotPublicationError::Section(
                    "snapshot note section contains multiple RJAI records",
                ));
            }
            let descriptor = note.descriptor();
            validate_note_suffix(name, descriptor)?;
            let note_offset =
                note.address()
                    .checked_sub(base)
                    .ok_or(SnapshotPublicationError::Section(
                        "snapshot note precedes its section",
                    ))?;
            let note_location = Location::Object {
                member,
                section: section.index(),
                offset: note_offset,
            };

            let payload_field = note_offset
                .checked_add((format::NOTE_HEADER_BYTES + format::PAYLOAD_REL_OFFSET) as u64)
                .ok_or(SnapshotPublicationError::Relocation {
                    field: "payload-relative",
                    fragment: descriptor.fragment_index(),
                })?;
            let payload_target = object_relative_relocation(
                file,
                member,
                section.index(),
                payload_field,
                descriptor.fragment_index(),
                "payload-relative",
            )?;
            let payload = payload_target.location;
            let (payload_member, payload_section_index, payload_offset) =
                location_section(payload)?;
            let payload_section = file
                .section_by_index(payload_section_index)
                .map_err(object_error)?;
            validate_data_section(
                &payload_section,
                format::PAYLOAD_SECTION,
                format::WORD_BYTES,
            )?;
            if payload_member != member || payload_target.weak {
                return Err(SnapshotPublicationError::Section(
                    "payload backing is weak or shorter than physical P",
                ));
            }
            section_data_range(
                &payload_section,
                payload_offset,
                descriptor.physical_bytes(),
            )?;

            let retirement_field = note_offset
                .checked_add((format::NOTE_HEADER_BYTES + format::RETIREMENT_REL_OFFSET) as u64)
                .ok_or(SnapshotPublicationError::Relocation {
                    field: "retirement-relative",
                    fragment: descriptor.fragment_index(),
                })?;
            let retirement_target = object_relative_relocation(
                file,
                member,
                section.index(),
                retirement_field,
                descriptor.fragment_index(),
                "retirement-relative",
            )?;
            let bitmap = retirement_target.location;
            let (bitmap_member, bitmap_section_index, bitmap_offset) = location_section(bitmap)?;
            let bitmap_section = file
                .section_by_index(bitmap_section_index)
                .map_err(object_error)?;
            validate_data_section(
                &bitmap_section,
                format::RETIREMENT_SECTION,
                format::WORD_BYTES,
            )?;
            if bitmap_member != member || retirement_target.weak {
                return Err(SnapshotPublicationError::Section(
                    "retirement backing is weak or has the wrong extent",
                ));
            }
            if section_data_range(
                &bitmap_section,
                bitmap_offset,
                descriptor.retirement_bytes(),
            )?
            .iter()
            .any(|byte| *byte != 0)
            {
                return Err(SnapshotPublicationError::Section(
                    "retirement words are not zero-initialized",
                ));
            }

            let tail_offset = payload_offset
                .checked_add(
                    descriptor
                        .tail_field(descriptor.fragment_index())
                        .map_err(SnapshotPublicationError::Format)?,
                )
                .ok_or(SnapshotPublicationError::Relocation {
                    field: "payload-to-note retention",
                    fragment: descriptor.fragment_index(),
                })?;
            let tail_target = object_relative_relocation(
                file,
                member,
                payload_section_index,
                tail_offset,
                descriptor.fragment_index(),
                "payload-to-note retention",
            )?;
            if tail_target.location != note_location || tail_target.weak {
                return Err(SnapshotPublicationError::Relocation {
                    field: "payload-to-note retention",
                    fragment: descriptor.fragment_index(),
                });
            }

            records.push(Record::from_note(&note, note_location, payload, bitmap)?);
        }
        if is_snapshot_note && found != 1 {
            return Err(SnapshotPublicationError::Section(
                "snapshot note section lacks its RJAI fragment",
            ));
        }
    }
    Ok(records)
}

/// Validate one producer-emitted object before publication. Even an empty
/// expectation rejects unrequested records. WebAssembly owns its directory
/// in linear memory and does not participate in this native protocol.
pub fn validate_snapshot_object(
    bytes: &[u8],
    expected: &[Requirement],
) -> Result<(), SnapshotPublicationError> {
    if bytes.starts_with(b"\0asm") {
        return require_no_snapshot(
            &TargetSpec::of(jai_semantic_model::Target::Wasm64),
            expected,
        );
    }
    let file = object::File::parse(bytes).map_err(object_error)?;
    if matches!(file.format(), BinaryFormat::Coff | BinaryFormat::MachO) {
        return desktop::validate_count(desktop::contribution(&file)?, expected);
    }
    validate_records(collect_object_records(&file, 0)?, expected)
}

pub(super) fn validate_snapshot_archive(
    bytes: &[u8],
    target: &TargetSpec,
    expected: &[Requirement],
) -> Result<(), SnapshotPublicationError> {
    let archive = object::read::archive::ArchiveFile::parse(bytes).map_err(object_error)?;
    let mut records = Vec::new();
    let mut directories = 0;
    let mut object_member = 0u32;
    for member in archive.members() {
        let member = member.map_err(object_error)?;
        let name = member.name();
        if name.starts_with(b"/") || name.starts_with(b"__.SYMDEF") {
            continue;
        }
        let member_bytes = member.data(bytes).map_err(object_error)?;
        let file = object::File::parse(member_bytes).map_err(object_error)?;
        if target.object_format() == ObjectFormat::Elf {
            records.extend(collect_object_records(&file, object_member)?);
        } else {
            crate::compiler_sections::validate_native_kind(
                &file,
                crate::OutputKind::Relocatable,
                target,
            )
            .map_err(SnapshotPublicationError::Object)?;
            directories += desktop::contribution(&file)?;
        }
        object_member = object_member.checked_add(1).ok_or_else(|| {
            SnapshotPublicationError::Object("archive member count overflows".into())
        })?;
    }
    if target.object_format() == ObjectFormat::Elf {
        validate_records(records, expected)
    } else {
        desktop::validate_count(directories, expected)
    }
}
