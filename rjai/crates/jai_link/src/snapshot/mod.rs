//! Publication validation for retained allocations in native objects and images.

use std::cmp::Ordering;
use std::fmt;
use std::ops::Range;

use jai_base::DiagnosticArgument;
use jai_runtime_abi::mapping::{
    EffectiveMapping, MappingError, PROGRAM_READ, PROGRAM_WRITE, Segment,
};
use jai_runtime_abi::snapshot::{
    self as format, Descriptor, FormatError, ImmutableNote, Notes, Requirement, Row, ranges_overlap,
};
use jai_semantic_model::{ObjectFormat, TargetCpu, TargetSpec};
use object::elf::{PT_GNU_RELRO, PT_LOAD, PT_NOTE};
use object::read::elf::{FileHeader as _, ProgramHeader as _};
use object::read::{Object, ObjectSection, ObjectSymbol};
use object::{
    Architecture, BinaryFormat, Endianness, Relocation, RelocationFlags, RelocationKind,
    RelocationTarget, SectionFlags, SectionIndex, SectionKind,
};
mod contributions;
mod desktop;
use contributions::*;
#[path = "object.rs"]
mod object_validation;
pub use object_validation::validate_snapshot_object;
use object_validation::*;

const ELF64_PROGRAM_HEADER_BYTES: usize =
    std::mem::size_of::<object::elf::ProgramHeader64<Endianness>>();

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SnapshotPublicationError {
    #[error("invalid snapshot object: {0}")]
    Object(String),
    #[error(
        "ELF entry address {0:#x} is not in executable file data; check the linker entry symbol and script"
    )]
    InvalidEntry(u64),
    #[error("invalid snapshot ELF: {0}")]
    Elf(String),
    #[error("invalid snapshot record: {0:?}")]
    Format(FormatError),
    #[error("invalid effective mapping: {0:?}")]
    Mapping(MappingError),
    #[error("invalid snapshot section: {0}")]
    Section(&'static str),
    #[error("snapshot fragment {fragment} has an invalid {field} relocation")]
    Relocation { field: &'static str, fragment: u32 },
    #[error("snapshot contribution {:02x?} is missing", .0.fingerprint)]
    MissingContribution(Requirement),
    #[error("unexpected snapshot contribution {:02x?}", .0.fingerprint)]
    UnexpectedContribution(Requirement),
    #[error("snapshot contribution {:02x?} has an incomplete or contradictory fragment set", .0.fingerprint)]
    FragmentSet(Requirement),
    #[error("snapshot contribution {:02x?} does not have distinct physical backing", .0.fingerprint)]
    DuplicateBacking(Requirement),
    #[error(
        "snapshot contribution {fingerprint:02x?} has a wrong tail value for fragment {fragment}"
    )]
    TailValue {
        fingerprint: [u8; 32],
        fragment: u32,
    },
    #[error(
        "snapshot contribution {fingerprint:02x?} has a dynamic metadata relocation for fragment {fragment}"
    )]
    DynamicMetadataRelocation {
        fingerprint: [u8; 32],
        fragment: u32,
    },
    #[error(
        "target '{target}' has no default-snapshot fault owner for contribution {fingerprint:02x?}"
    )]
    UnsupportedTarget {
        target: TargetSpec,
        fingerprint: [u8; 32],
    },
}

impl SnapshotPublicationError {
    pub fn arguments(&self) -> Vec<DiagnosticArgument> {
        match self {
            Self::MissingContribution(requirement)
            | Self::UnexpectedContribution(requirement)
            | Self::FragmentSet(requirement)
            | Self::DuplicateBacking(requirement) => vec![DiagnosticArgument::text(
                fingerprint_text(requirement.fingerprint),
            )],
            Self::TailValue {
                fingerprint,
                fragment,
            }
            | Self::DynamicMetadataRelocation {
                fingerprint,
                fragment,
            } => vec![
                DiagnosticArgument::text(fingerprint_text(*fingerprint)),
                DiagnosticArgument::count(u64::from(*fragment)),
            ],
            Self::UnsupportedTarget {
                target,
                fingerprint,
            } => vec![
                DiagnosticArgument::name(target.to_string()),
                DiagnosticArgument::text(fingerprint_text(*fingerprint)),
            ],
            Self::InvalidEntry(address) => vec![DiagnosticArgument::count(*address)],
            Self::Object(message) | Self::Elf(message) => {
                vec![DiagnosticArgument::text(message.clone())]
            },
            Self::Format(error) => vec![DiagnosticArgument::text(format!("{error:?}"))],
            Self::Mapping(error) => vec![DiagnosticArgument::text(format!("{error:?}"))],
            Self::Section(message) => vec![DiagnosticArgument::text(*message)],
            Self::Relocation { field, fragment } => vec![
                DiagnosticArgument::name(*field),
                DiagnosticArgument::count(u64::from(*fragment)),
            ],
        }
    }
}

fn fingerprint_text(fingerprint: [u8; 32]) -> String {
    fingerprint
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Location {
    Object {
        member: u32,
        section: SectionIndex,
        offset: u64,
    },
    Image(u64),
}

impl Location {
    fn overlaps(self, self_bytes: u64, other: Self, other_bytes: u64) -> Result<bool, FormatError> {
        match (self, other) {
            (
                Self::Object {
                    member: left_member,
                    section: left_section,
                    offset: left,
                },
                Self::Object {
                    member: right_member,
                    section: right_section,
                    offset: right,
                },
            ) if left_member == right_member && left_section == right_section => {
                ranges_overlap(left, self_bytes, right, other_bytes)
            },
            (Self::Image(left), Self::Image(right)) => {
                ranges_overlap(left, self_bytes, right, other_bytes)
            },
            _ => Ok(false),
        }
    }
}

fn compare_locations(left: Location, right: Location) -> Ordering {
    match (left, right) {
        (
            Location::Object {
                member: left_member,
                section: left_section,
                offset: left_offset,
            },
            Location::Object {
                member: right_member,
                section: right_section,
                offset: right_offset,
            },
        ) => (left_member, left_section.0, left_offset).cmp(&(
            right_member,
            right_section.0,
            right_offset,
        )),
        (Location::Image(left), Location::Image(right)) => left.cmp(&right),
        (Location::Object { .. }, Location::Image(_)) => Ordering::Less,
        (Location::Image(_), Location::Object { .. }) => Ordering::Greater,
    }
}

#[derive(Clone)]
struct Record {
    descriptor: Descriptor,
    note: Location,
    payload: Location,
    bitmap: Location,
    merge_rows: Box<[Row]>,
}

impl Record {
    fn from_note(
        source: &ImmutableNote<'_>,
        note: Location,
        payload: Location,
        bitmap: Location,
    ) -> Result<Self, SnapshotPublicationError> {
        let descriptor = *source.descriptor();
        // Validate every row now. Only a split payload needs the decoded
        // rows again for overlap checks across fragments or archive members.
        let merge_rows = if descriptor.fragment_count() == 1 {
            source
                .rows()
                .try_for_each(|row| row.map(|_| ()))
                .map_err(SnapshotPublicationError::Format)?;
            Box::default()
        } else {
            source
                .rows()
                .collect::<Result<_, _>>()
                .map_err(SnapshotPublicationError::Format)?
        };
        Ok(Self {
            descriptor,
            note,
            payload,
            bitmap,
            merge_rows,
        })
    }
}

struct ResolvedObjectTarget {
    location: Location,
    weak: bool,
}

#[derive(Clone, Copy)]
struct ProgramHeader {
    kind: u32,
    flags: u32,
    offset: u64,
    virtual_address: u64,
    file_bytes: u64,
    memory_bytes: u64,
}

fn snapshot_program_headers(
    file: &object::read::elf::ElfFile64<Endianness>,
    bytes: &[u8],
) -> Result<Vec<ProgramHeader>, SnapshotPublicationError> {
    let endian = file.endian();
    let headers = file.elf_program_headers();
    if headers.is_empty() {
        // The object reader returns early for a missing table or zero entries.
        // Keep snapshot admission's stricter empty-table checks at this boundary.
        let header = file.elf_header();
        let entry_bytes = header.e_phentsize(endian);
        if usize::from(entry_bytes) < ELF64_PROGRAM_HEADER_BYTES {
            return Err(SnapshotPublicationError::Elf(
                "ELF program-header entry is shorter than ELF64".into(),
            ));
        }
        let entry_count = header.phnum(endian, bytes).map_err(|_| {
            SnapshotPublicationError::Elf(
                "extended ELF program-header count has no valid section header".into(),
            )
        })?;
        let program_offset = usize::try_from(header.e_phoff(endian))
            .map_err(|_| SnapshotPublicationError::Elf("program-header offset overflows".into()))?;
        let entry_bytes = usize::from(entry_bytes);
        let entries_bytes = entry_count.checked_mul(entry_bytes).ok_or_else(|| {
            SnapshotPublicationError::Elf("program-header table overflows".into())
        })?;
        let end = program_offset.checked_add(entries_bytes).ok_or_else(|| {
            SnapshotPublicationError::Elf("program-header table overflows".into())
        })?;
        if end > bytes.len() {
            return Err(SnapshotPublicationError::Elf(
                "truncated ELF program-header table".into(),
            ));
        }
        if entry_count != 0 && program_offset == 0 {
            return Err(SnapshotPublicationError::Elf(
                "ELF program-header table is missing".into(),
            ));
        }
        return Ok(Vec::new());
    }

    Ok(headers
        .iter()
        .map(|header| program_header(header, endian))
        .collect())
}

fn program_header(
    header: &object::elf::ProgramHeader64<Endianness>,
    endian: Endianness,
) -> ProgramHeader {
    ProgramHeader {
        kind: header.p_type(endian),
        flags: header.p_flags(endian),
        offset: header.p_offset(endian),
        virtual_address: header.p_vaddr(endian),
        file_bytes: header.p_filesz(endian),
        memory_bytes: header.p_memsz(endian),
    }
}

fn load_file_offset(
    headers: &[ProgramHeader],
    address: u64,
    size: u64,
    required_flags: u32,
) -> Result<Option<u64>, SnapshotPublicationError> {
    let address_end = address
        .checked_add(size)
        .ok_or(SnapshotPublicationError::Format(FormatError::Overflow))?;
    let mut result = None;
    for load in headers.iter().filter(|header| header.kind == PT_LOAD) {
        if load.flags & required_flags != required_flags {
            continue;
        }
        let load_address_end = load
            .virtual_address
            .checked_add(load.file_bytes)
            .ok_or(SnapshotPublicationError::Format(FormatError::Overflow))?;
        if address >= load.virtual_address && address_end <= load_address_end {
            let file_offset = load
                .offset
                .checked_add(address - load.virtual_address)
                .ok_or(SnapshotPublicationError::Format(FormatError::Overflow))?;
            if result.is_some_and(|existing| existing != file_offset) {
                return Err(SnapshotPublicationError::Section(
                    "snapshot address has ambiguous file-backed LOAD mappings",
                ));
            }
            result = Some(file_offset);
        }
    }
    Ok(result)
}

fn load_contains_file_range(
    headers: &[ProgramHeader],
    address: u64,
    file_offset: u64,
    size: u64,
    required_flags: u32,
) -> Result<bool, SnapshotPublicationError> {
    Ok(load_file_offset(headers, address, size, required_flags)? == Some(file_offset))
}

fn mapped_file_range<'a>(
    bytes: &'a [u8],
    headers: &[ProgramHeader],
    address: u64,
    size: u64,
    required_flags: u32,
) -> Result<&'a [u8], SnapshotPublicationError> {
    let offset = load_file_offset(headers, address, size, required_flags)?.ok_or(
        SnapshotPublicationError::Mapping(MappingError::NotFileBacked),
    )?;
    final_file_range(bytes, offset, size)
}

fn final_file_range(
    bytes: &[u8],
    offset: u64,
    size: u64,
) -> Result<&[u8], SnapshotPublicationError> {
    let start = usize::try_from(offset)
        .map_err(|_| SnapshotPublicationError::Elf("file offset overflows".into()))?;
    let len = usize::try_from(size)
        .map_err(|_| SnapshotPublicationError::Elf("file extent overflows".into()))?;
    let end = start
        .checked_add(len)
        .ok_or_else(|| SnapshotPublicationError::Elf("file extent overflows".into()))?;
    bytes
        .get(start..end)
        .ok_or_else(|| SnapshotPublicationError::Elf("file range is truncated".into()))
}

fn final_file_notes(
    bytes: &[u8],
    header: ProgramHeader,
    program_headers: &[ProgramHeader],
    mapping: &EffectiveMapping<'_, [Segment]>,
    records: &mut Vec<Record>,
) -> Result<(), SnapshotPublicationError> {
    if header.file_bytes > header.memory_bytes {
        return Err(SnapshotPublicationError::Elf(
            "PT_NOTE file extent exceeds its memory extent".into(),
        ));
    }
    // Keep virtual coverage errors ahead of file-offset and file-range errors.
    let segment = mapping
        .readable_file_range(header.virtual_address, header.file_bytes)
        .map_err(SnapshotPublicationError::Mapping)?;
    if !load_contains_file_range(
        program_headers,
        header.virtual_address,
        header.offset,
        header.file_bytes,
        PROGRAM_READ,
    )? {
        return Err(SnapshotPublicationError::Mapping(
            MappingError::NotFileBacked,
        ));
    }
    let note_bytes = final_file_range(bytes, header.offset, header.file_bytes)?;
    for note in Notes::from_bytes(segment, note_bytes).map_err(final_note_error)? {
        let note = note.map_err(final_note_error)?;
        let note_address = note.address();
        let payload = note
            .payload_address()
            .map_err(SnapshotPublicationError::Format)?;
        let bitmap = note
            .retirement_address()
            .map_err(SnapshotPublicationError::Format)?;
        records.push(Record::from_note(
            &note,
            Location::Image(note_address),
            Location::Image(payload),
            Location::Image(bitmap),
        )?);
    }
    Ok(())
}

fn final_note_error(error: FormatError) -> SnapshotPublicationError {
    match error {
        FormatError::WritableEnvelope | FormatError::WritableRecord => {
            SnapshotPublicationError::Mapping(MappingError::PossiblyWritable)
        },
        FormatError::Mapping(error) => SnapshotPublicationError::Mapping(error),
        error => SnapshotPublicationError::Format(error),
    }
}

fn validate_no_dynamic_metadata_relocations(
    file: &object::File<'_>,
    records: &[Record],
) -> Result<(), SnapshotPublicationError> {
    if records.is_empty() {
        return Ok(());
    }
    for (address, relocation) in file.dynamic_relocations().into_iter().flatten() {
        let relocation_bytes = u64::from(relocation.size().max(8).div_ceil(8));
        for record in records {
            let requirement = *record.descriptor.requirement();
            let fragment = record.descriptor.fragment_index();
            let tail = match record.payload {
                Location::Image(payload) => payload
                    .checked_add(
                        record
                            .descriptor
                            .tail_field(fragment)
                            .map_err(SnapshotPublicationError::Format)?,
                    )
                    .ok_or(SnapshotPublicationError::Format(FormatError::Overflow))?,
                Location::Object { .. } => {
                    return Err(SnapshotPublicationError::Section(
                        "final image contains an object-relative snapshot location",
                    ));
                },
            };
            let protected_ranges = [
                (record.note, record.descriptor.note_bytes()),
                (record.bitmap, record.descriptor.retirement_bytes()),
                (Location::Image(tail), format::WORD_BYTES),
            ];
            for (start, size) in protected_ranges {
                if start
                    .overlaps(size, Location::Image(address), relocation_bytes)
                    .map_err(SnapshotPublicationError::Format)?
                {
                    return Err(SnapshotPublicationError::DynamicMetadataRelocation {
                        fingerprint: requirement.fingerprint,
                        fragment,
                    });
                }
            }
        }
    }
    Ok(())
}

/// Validate final ELF note admission, effective LOAD/RELRO permissions,
/// backing extents, retirement storage, and resolved payload-tail retention
/// relocations against the exact producer requirements.
fn validate_linked_elf(
    bytes: &[u8],
    output_kind: crate::OutputKind,
    target: &TargetSpec,
    expected: &[Requirement],
) -> Result<(), SnapshotPublicationError> {
    let file = object::File::parse(bytes).map_err(object_error)?;
    if file.format() != BinaryFormat::Elf
        || !file.is_64()
        || file.endianness() != Endianness::Little
    {
        return Err(SnapshotPublicationError::Elf(
            "snapshot publication requires ELF64 little-endian".into(),
        ));
    }
    let expected_architecture = match target.cpu() {
        TargetCpu::X64 => Architecture::X86_64,
        TargetCpu::Arm64 => Architecture::Aarch64,
        TargetCpu::Wasm64 => Architecture::Wasm64,
    };
    if target.object_format() != ObjectFormat::Elf || file.architecture() != expected_architecture {
        let fingerprint = expected
            .first()
            .map_or([0; 32], |requirement| requirement.fingerprint);
        return Err(SnapshotPublicationError::UnsupportedTarget {
            target: *target,
            fingerprint,
        });
    }
    if !target.has_native_snapshot_fault_owner()
        && let Some(requirement) = expected.first()
    {
        return Err(SnapshotPublicationError::UnsupportedTarget {
            target: *target,
            fingerprint: requirement.fingerprint,
        });
    }

    let elf_file = match &file {
        object::File::Elf64(file) => file,
        _ => {
            return Err(SnapshotPublicationError::Elf(
                "snapshot publication requires ELF64 little-endian".into(),
            ));
        },
    };
    let program_headers = snapshot_program_headers(elf_file, bytes)?;
    // A missing -e symbol can be only a linker warning. Check the actual
    // image, including stripped PIEs and scripts that place code at zero.
    if matches!(
        output_kind,
        crate::OutputKind::Executable | crate::OutputKind::PositionIndependentExecutable
    ) {
        let entry = file.entry();
        if !load_file_offset(&program_headers, entry, 1, object::elf::PF_X)?
            .is_some_and(|offset| offset < bytes.len() as u64)
        {
            return Err(SnapshotPublicationError::InvalidEntry(entry));
        }
    }
    let mut segments = Vec::new();
    let mut note_headers = Vec::new();
    for header in &program_headers {
        match header.kind {
            PT_LOAD => {
                segments.push(
                    Segment::load(
                        header.virtual_address,
                        header.file_bytes,
                        header.memory_bytes,
                        header.flags,
                    )
                    .map_err(SnapshotPublicationError::Mapping)?,
                );
            },
            PT_GNU_RELRO => segments.push(
                Segment::gnu_relro(header.virtual_address, header.memory_bytes)
                    .map_err(SnapshotPublicationError::Mapping)?,
            ),
            PT_NOTE => note_headers.push(*header),
            _ => {},
        }
    }
    let mapping = EffectiveMapping::new(0, target.link_page_size(), segments.as_slice())
        .map_err(SnapshotPublicationError::Mapping)?;
    let mut records = Vec::new();
    for header in note_headers {
        final_file_notes(bytes, header, &program_headers, &mapping, &mut records)?;
    }
    validate_no_dynamic_metadata_relocations(&file, &records)?;

    for record in &records {
        let requirement = *record.descriptor.requirement();
        let Location::Image(payload) = record.payload else {
            unreachable!("final note parser produces image addresses")
        };
        let Location::Image(bitmap) = record.bitmap else {
            unreachable!("final note parser produces image addresses")
        };
        if !mapping
            .file_backed(
                payload,
                requirement.physical_bytes,
                PROGRAM_READ | PROGRAM_WRITE,
            )
            .map_err(SnapshotPublicationError::Mapping)?
            || !mapping
                .definitely_writable(payload, requirement.physical_bytes)
                .map_err(SnapshotPublicationError::Mapping)?
        {
            return Err(SnapshotPublicationError::Mapping(
                MappingError::NotDefinitelyWritable,
            ));
        }
        let payload_data = mapped_file_range(
            bytes,
            &program_headers,
            payload,
            requirement.physical_bytes,
            PROGRAM_READ | PROGRAM_WRITE,
        )?;
        let retirement_bytes = record.descriptor.retirement_bytes();
        if !mapping
            .file_backed(bitmap, retirement_bytes, PROGRAM_READ | PROGRAM_WRITE)
            .map_err(SnapshotPublicationError::Mapping)?
            || !mapping
                .definitely_writable(bitmap, retirement_bytes)
                .map_err(SnapshotPublicationError::Mapping)?
        {
            return Err(SnapshotPublicationError::Mapping(
                MappingError::NotDefinitelyWritable,
            ));
        }
        let bitmap_data = mapped_file_range(
            bytes,
            &program_headers,
            bitmap,
            retirement_bytes,
            PROGRAM_READ | PROGRAM_WRITE,
        )?;
        if bitmap_data.iter().any(|byte| *byte != 0) {
            return Err(SnapshotPublicationError::Section(
                "retirement words are not zero-initialized",
            ));
        }

        let tail_field = record
            .descriptor
            .tail_field(record.descriptor.fragment_index())
            .map_err(SnapshotPublicationError::Format)?;
        let tail_start = usize::try_from(tail_field)
            .map_err(|_| SnapshotPublicationError::Section("payload tail offset overflows"))?;
        let tail_end = tail_start
            .checked_add(8)
            .ok_or(SnapshotPublicationError::Section(
                "payload tail extent overflows",
            ))?;
        let tail =
            payload_data
                .get(tail_start..tail_end)
                .ok_or(SnapshotPublicationError::Section(
                    "payload tail extends past physical P",
                ))?;
        let actual = i64::from_le_bytes(tail.try_into().unwrap());
        let field_address = payload
            .checked_add(tail_field)
            .ok_or(SnapshotPublicationError::Format(FormatError::Overflow))?;
        let Location::Image(note_address) = record.note else {
            unreachable!("final note parser produces image addresses")
        };
        let expected_relative = format::relative_reference(field_address, note_address)
            .map_err(SnapshotPublicationError::Format)?;
        if actual != expected_relative {
            return Err(SnapshotPublicationError::TailValue {
                fingerprint: requirement.fingerprint,
                fragment: record.descriptor.fragment_index(),
            });
        }
    }

    validate_records(records, expected)
}

pub fn validate_snapshot_artifact(
    bytes: &[u8],
    output_kind: crate::OutputKind,
    target: &TargetSpec,
    expected: &[Requirement],
) -> Result<(), SnapshotPublicationError> {
    if target.object_format() == ObjectFormat::Wasm {
        return require_no_snapshot(target, expected);
    }
    if !target.has_runtime_provider() {
        require_no_snapshot(target, expected)?;
    }
    match output_kind {
        crate::OutputKind::StaticArchive => validate_snapshot_archive(bytes, target, expected),
        crate::OutputKind::Relocatable => validate_snapshot_object(bytes, expected),
        crate::OutputKind::Executable
        | crate::OutputKind::PositionIndependentExecutable
        | crate::OutputKind::SharedLibrary => {
            if target.object_format() == ObjectFormat::Elf {
                validate_linked_elf(bytes, output_kind, target, expected)
            } else {
                desktop::validate_image(bytes, output_kind, target, expected)
            }
        },
        crate::OutputKind::LlvmBitcode | crate::OutputKind::LlvmIr | crate::OutputKind::NoLink => {
            Err(SnapshotPublicationError::Section(
                "snapshot publication requires a native object or image",
            ))
        },
    }
}

fn require_no_snapshot(
    target: &TargetSpec,
    expected: &[Requirement],
) -> Result<(), SnapshotPublicationError> {
    if let Some(requirement) = expected.first() {
        return Err(SnapshotPublicationError::UnsupportedTarget {
            target: *target,
            fingerprint: requirement.fingerprint,
        });
    }
    Ok(())
}

struct Contribution {
    requirement: Requirement,
    payload: Location,
    records: Range<usize>,
}
