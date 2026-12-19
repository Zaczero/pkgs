//! Allocation ownership for program images.
//!
//! Windows and Darwin use linker-delimited slots, one per contributing
//! object. Each non-null slot points to an immutable `(count, rows)` pair.
//! Each row is a `(base, extent)` pair of words, in increasing address order.
//! Its mutable extent becomes zero on retirement; storage remains mapped for
//! the image lifetime. These directories carry no ELF notes or payload tails.
//!
//! ELF snapshot directory and physical payload format:
//!
//! Relative references are signed differences from the address of their own
//! field. Logical allocations never include native padding or retention words.
//! Payload-tail words are publication-time linker retention edges only. Object
//! publication validates their section coupling and relocations; final
//! publication validates their resolved note-relative values and
//! discoverability. Runtime classification never reads, follows, hashes, or
//! authenticates through them. Runtime authority comes from admitted immutable
//! note records and admitted retirement storage under the valid-artifact
//! contract.
//! Runtime fragment completeness detects a missing fragment only when a record
//! of that group survives discovery. Complete metadata erasure is invalid;
//! reached non-heap image use refuses ownership, and independently retained
//! publication requirements enforce known contributions. Allocation rows
//! exclude `[T,P)`.
//! The classifier's only mutable-memory access is the atomic bitmap; positive
//! resize reads/copies logical payload bytes under the caller's mapping/data
//! lifetime contract.
//! Default allocations use image-backed lifetime metadata.

use core::mem::offset_of;
use core::num::NonZeroU64;

use crate::mapping::{
    EffectiveMapping, ImmutableBytes, MappingError, ReadableFileRange, SegmentSource,
};

// Derive the LLVM section specifiers, C sentinel bounds and publication
// checks from the same private linker section names.
macro_rules! block_sections {
    ($coff:literal, $macho:literal) => {
        pub const COFF_BLOCK_BASE: &str = $coff;
        pub const COFF_BLOCK_SECTION: &str = concat!($coff, "$M");
        pub const MACHO_BLOCK_BASE: &str = $macho;
        pub const MACHO_BLOCK_SECTION: &str = concat!("__DATA,", $macho, ",regular,no_dead_strip");
    };
}
block_sections!(".jaib1", "__jai_blocks1");
// IMAGE_SCN_CNT_INITIALIZED_DATA | IMAGE_SCN_MEM_READ, excluding object alignment.
pub const COFF_BLOCK_CHARACTERISTICS: u32 = 0x4000_0040;

pub fn is_coff_block_section(name: &str) -> bool {
    name.split('$').next() == Some(COFF_BLOCK_BASE)
}

pub const VERSION: u32 = 1;
pub const NOTE_OWNER: &[u8; 5] = b"RJAI\0";
pub const NOTE_TYPE: u32 = 1;
pub const PAYLOAD_SECTION: &str = ".data.rjai.snapshot";
pub const NOTE_SECTION_PREFIX: &str = ".note.rjai.snapshot.";
pub const RETIREMENT_SECTION: &str = ".data.rjai.snapshot.retired";

// Wire fields have alignment one and are always little-endian. Copying their
// bytes needs neither an aligned input nor a cast from arbitrary memory.
macro_rules! wire_record {
    ($name:ident { $($field:ident: $width:expr),+ $(,)? }) => {
        #[repr(C)]
        struct $name {
            $($field: [u8; $width]),+
        }

        impl $name {
            fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
                let bytes = bytes.get(..size_of::<Self>()).ok_or(FormatError::Truncated)?;
                Ok(Self {
                    $($field: *bytes[offset_of!(Self, $field)..].first_chunk::<$width>().unwrap()),+
                })
            }

            fn encode(self) -> [u8; size_of::<Self>()] {
                let mut bytes = [0; size_of::<Self>()];
                $(
                    let start = offset_of!(Self, $field);
                    bytes[start..start + $width].copy_from_slice(&self.$field);
                )+
                bytes
            }
        }
    };
}

wire_record!(DescriptorWire {
    version: 4,
    fragment_index: 4,
    fragment_count: 4,
    row_count: 4,
    fingerprint: 32,
    payload_rel: 8,
    logical_bytes: 8,
    physical_bytes: 8,
    retirement_rel: 8,
    retirement_bytes: 8,
});
wire_record!(RowWire {
    offset: 8,
    extent: 8
});
wire_record!(EnvelopeWire {
    names_bytes: 4,
    descriptor_bytes: 4,
    note_type: 4
});

const ENVELOPE_BYTES: usize = size_of::<EnvelopeWire>();
pub const NOTE_ALIGNMENT: usize = 4;
pub const NOTE_HEADER_BYTES: usize =
    ENVELOPE_BYTES + NOTE_OWNER.len().next_multiple_of(NOTE_ALIGNMENT);
pub const DESCRIPTOR_BYTES: usize = size_of::<DescriptorWire>();
pub const ROW_BYTES: usize = size_of::<RowWire>();
pub const WORD_BYTES: u64 = 8;
pub const FINGERPRINT_OFFSET: usize = offset_of!(DescriptorWire, fingerprint);
pub const PAYLOAD_REL_OFFSET: usize = offset_of!(DescriptorWire, payload_rel);
pub const LOGICAL_BYTES_OFFSET: usize = offset_of!(DescriptorWire, logical_bytes);
pub const PHYSICAL_BYTES_OFFSET: usize = offset_of!(DescriptorWire, physical_bytes);
pub const RETIREMENT_REL_OFFSET: usize = offset_of!(DescriptorWire, retirement_rel);
pub const RETIREMENT_BYTES_OFFSET: usize = offset_of!(DescriptorWire, retirement_bytes);
pub const MAX_ROWS_PER_FRAGMENT: u32 = (u32::MAX - DESCRIPTOR_BYTES as u32) / ROW_BYTES as u32;

#[cfg(test)]
std::thread_local!(static ROW_DECODE_COUNT: core::cell::Cell<usize> = const { core::cell::Cell::new(0) });

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatError {
    Overflow,
    Alignment,
    Truncated,
    Version,
    Reserved,
    Fragment,
    Extent,
    Retirement,
    Owner,
    WritableEnvelope,
    WritableRecord,
    Mapping(MappingError),
}

/// Producer-issued publication expectation. Equal labels are not deduplicated:
/// each expectation requires its own physical backing and retirement storage.
/// On COFF and Mach-O a requirement denotes one unsplit directory. Its
/// fingerprint identifies the producer in diagnostics, not a loaded symbol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Requirement {
    pub fingerprint: [u8; 32],
    pub fragment_count: u32,
    pub logical_bytes: u64,
    pub physical_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PhysicalLayout {
    logical_bytes: u64,
    tail_offset: u64,
    physical_bytes: u64,
    alignment: u64,
    fragment_count: u32,
}

impl PhysicalLayout {
    pub fn new(logical_bytes: u64, alignment: u64, row_count: u64) -> Result<Self, FormatError> {
        if alignment == 0 || !alignment.is_power_of_two() {
            return Err(FormatError::Alignment);
        }
        let fragments = row_count / u64::from(MAX_ROWS_PER_FRAGMENT)
            + u64::from(!row_count.is_multiple_of(u64::from(MAX_ROWS_PER_FRAGMENT)));
        let fragment_count = u32::try_from(fragments).map_err(|_| FormatError::Overflow)?;
        let tail_offset = logical_bytes
            .checked_add(WORD_BYTES - 1)
            .ok_or(FormatError::Overflow)?
            & !(WORD_BYTES - 1);
        let physical_bytes = fragments
            .checked_mul(WORD_BYTES)
            .and_then(|tail| tail_offset.checked_add(tail))
            .ok_or(FormatError::Overflow)?;
        Ok(Self {
            logical_bytes,
            tail_offset,
            physical_bytes,
            alignment: alignment.max(WORD_BYTES),
            fragment_count,
        })
    }

    pub fn logical_bytes(self) -> u64 {
        self.logical_bytes
    }

    pub fn tail_offset(self) -> u64 {
        self.tail_offset
    }

    pub fn physical_bytes(self) -> u64 {
        self.physical_bytes
    }

    pub fn alignment(self) -> u64 {
        self.alignment
    }

    pub fn with_minimum_alignment(mut self, alignment: u64) -> Result<Self, FormatError> {
        if alignment == 0 || !alignment.is_power_of_two() {
            return Err(FormatError::Alignment);
        }
        self.alignment = self.alignment.max(alignment);
        Ok(self)
    }

    pub fn fragment_count(self) -> u32 {
        self.fragment_count
    }

    pub fn tail_field(self, index: u32) -> Result<u64, FormatError> {
        if index >= self.fragment_count {
            return Err(FormatError::Fragment);
        }
        self.tail_offset
            .checked_add(u64::from(index) * WORD_BYTES)
            .ok_or(FormatError::Overflow)
    }
}

pub fn retirement_bytes(row_count: u32) -> u64 {
    u64::from(row_count).div_ceil(64) * WORD_BYTES
}

pub fn relative_reference(field: u64, target: u64) -> Result<i64, FormatError> {
    i64::try_from(i128::from(target) - i128::from(field)).map_err(|_| FormatError::Overflow)
}

pub fn resolve_relative(field: u64, relative: i64) -> Result<u64, FormatError> {
    field
        .checked_add_signed(relative)
        .ok_or(FormatError::Overflow)
}

/// Compare two nonempty byte ranges within the same image or object section.
pub fn ranges_overlap(
    left: u64,
    left_bytes: u64,
    right: u64,
    right_bytes: u64,
) -> Result<bool, FormatError> {
    let left_end = left.checked_add(left_bytes).ok_or(FormatError::Overflow)?;
    let right_end = right
        .checked_add(right_bytes)
        .ok_or(FormatError::Overflow)?;
    Ok(left < right_end && right < left_end)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DescriptorFields {
    requirement: Requirement,
    fragment_index: u32,
    row_count: u32,
    payload_rel: i64,
    retirement_rel: i64,
    retirement_bytes: u64,
}

/// A descriptor decoded from bytes whose complete note was admitted immutable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Descriptor {
    fields: DescriptorFields,
}

/// A checked producer descriptor. Its relative fields are zero placeholders
/// for the object writer's actual relative relocations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProducerDescriptor {
    fields: DescriptorFields,
}

pub struct DescriptorBuilder {
    fields: DescriptorFields,
}

impl DescriptorBuilder {
    pub fn new(
        fragment_index: u32,
        fragment_count: u32,
        row_count: u32,
        fingerprint: [u8; 32],
        logical_bytes: u64,
        physical_bytes: u64,
        retirement_bytes: u64,
    ) -> Self {
        Self {
            fields: DescriptorFields {
                requirement: Requirement {
                    fingerprint,
                    fragment_count,
                    logical_bytes,
                    physical_bytes,
                },
                fragment_index,
                row_count,
                payload_rel: 0,
                retirement_rel: 0,
                retirement_bytes,
            },
        }
    }

    pub fn build(self) -> Result<ProducerDescriptor, FormatError> {
        validate_descriptor_fields(&self.fields)?;
        Ok(ProducerDescriptor {
            fields: self.fields,
        })
    }
}

fn validate_descriptor_fields(fields: &DescriptorFields) -> Result<(), FormatError> {
    if fields.requirement.fragment_count == 0
        || fields.fragment_index >= fields.requirement.fragment_count
        || fields.row_count == 0
        || fields.row_count > MAX_ROWS_PER_FRAGMENT
    {
        return Err(FormatError::Fragment);
    }
    if fields.retirement_bytes != retirement_bytes(fields.row_count) {
        return Err(FormatError::Retirement);
    }
    let tail = fields
        .requirement
        .logical_bytes
        .checked_add(WORD_BYTES - 1)
        .ok_or(FormatError::Overflow)?
        & !(WORD_BYTES - 1);
    let physical = tail
        .checked_add(u64::from(fields.requirement.fragment_count) * WORD_BYTES)
        .ok_or(FormatError::Overflow)?;
    if fields.requirement.physical_bytes != physical {
        return Err(FormatError::Extent);
    }
    Ok(())
}

impl ProducerDescriptor {
    pub fn fragment_index(&self) -> u32 {
        self.fields.fragment_index
    }

    pub fn fragment_count(&self) -> u32 {
        self.fields.requirement.fragment_count
    }

    pub fn row_count(&self) -> u32 {
        self.fields.row_count
    }

    pub fn retirement_bytes(&self) -> u64 {
        self.fields.retirement_bytes
    }

    pub fn encode(self) -> [u8; DESCRIPTOR_BYTES] {
        encode_descriptor(self.fields)
    }
}

impl Descriptor {
    pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let wire = DescriptorWire::decode(bytes)?;
        if u32::from_le_bytes(wire.version) != VERSION {
            return Err(FormatError::Version);
        }
        let fields = DescriptorFields {
            requirement: Requirement {
                fingerprint: wire.fingerprint,
                fragment_count: u32::from_le_bytes(wire.fragment_count),
                logical_bytes: u64::from_le_bytes(wire.logical_bytes),
                physical_bytes: u64::from_le_bytes(wire.physical_bytes),
            },
            fragment_index: u32::from_le_bytes(wire.fragment_index),
            row_count: u32::from_le_bytes(wire.row_count),
            payload_rel: i64::from_le_bytes(wire.payload_rel),
            retirement_rel: i64::from_le_bytes(wire.retirement_rel),
            retirement_bytes: u64::from_le_bytes(wire.retirement_bytes),
        };
        validate_descriptor_fields(&fields)?;
        Ok(Self { fields })
    }

    pub fn fragment_index(&self) -> u32 {
        self.fields.fragment_index
    }

    pub fn fragment_count(&self) -> u32 {
        self.fields.requirement.fragment_count
    }

    pub fn row_count(&self) -> u32 {
        self.fields.row_count
    }

    /// The fields that all fragments of one backing allocation must share.
    pub fn requirement(&self) -> &Requirement {
        &self.fields.requirement
    }

    pub fn payload_rel(&self) -> i64 {
        self.fields.payload_rel
    }

    pub fn logical_bytes(&self) -> u64 {
        self.fields.requirement.logical_bytes
    }

    pub fn physical_bytes(&self) -> u64 {
        self.fields.requirement.physical_bytes
    }

    pub fn retirement_rel(&self) -> i64 {
        self.fields.retirement_rel
    }

    pub fn retirement_bytes(&self) -> u64 {
        self.fields.retirement_bytes
    }

    pub fn tail_field(&self, index: u32) -> Result<u64, FormatError> {
        PhysicalLayout::new(
            self.fields.requirement.logical_bytes,
            WORD_BYTES,
            u64::from(self.fields.requirement.fragment_count - 1)
                * u64::from(MAX_ROWS_PER_FRAGMENT)
                + 1,
        )?
        .tail_field(index)
    }

    /// Full encoded record size, including its envelope and owner name.
    pub fn note_bytes(&self) -> u64 {
        NOTE_HEADER_BYTES as u64 + u64::from(descriptor_bytes(self.row_count()))
    }
}

fn encode_descriptor(fields: DescriptorFields) -> [u8; DESCRIPTOR_BYTES] {
    DescriptorWire {
        version: VERSION.to_le_bytes(),
        fragment_index: fields.fragment_index.to_le_bytes(),
        fragment_count: fields.requirement.fragment_count.to_le_bytes(),
        row_count: fields.row_count.to_le_bytes(),
        fingerprint: fields.requirement.fingerprint,
        payload_rel: fields.payload_rel.to_le_bytes(),
        logical_bytes: fields.requirement.logical_bytes.to_le_bytes(),
        physical_bytes: fields.requirement.physical_bytes.to_le_bytes(),
        retirement_rel: fields.retirement_rel.to_le_bytes(),
        retirement_bytes: fields.retirement_bytes.to_le_bytes(),
    }
    .encode()
}

// Both the producer and the reader admit at most MAX_ROWS_PER_FRAGMENT.
fn descriptor_bytes(row_count: u32) -> u32 {
    DESCRIPTOR_BYTES as u32 + row_count * ROW_BYTES as u32
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Row {
    offset: u64,
    extent: NonZeroU64,
}

impl Row {
    pub fn new(offset: u64, extent: u64, logical_bytes: u64) -> Result<Self, FormatError> {
        let extent = NonZeroU64::new(extent).ok_or(FormatError::Extent)?;
        if offset
            .checked_add(extent.get())
            .is_none_or(|end| end > logical_bytes)
        {
            return Err(FormatError::Extent);
        }
        Ok(Self { offset, extent })
    }

    pub fn offset(self) -> u64 {
        self.offset
    }

    pub fn extent(self) -> u64 {
        self.extent.get()
    }

    // Construction proves a nonempty interval within the logical payload.
    fn end(self) -> u64 {
        self.offset + self.extent.get()
    }

    pub fn encode(self) -> [u8; ROW_BYTES] {
        RowWire {
            offset: self.offset.to_le_bytes(),
            extent: self.extent.get().to_le_bytes(),
        }
        .encode()
    }

    fn decode(bytes: &[u8; ROW_BYTES], logical_bytes: u64) -> Result<Self, FormatError> {
        #[cfg(test)]
        ROW_DECODE_COUNT.update(|count| count + 1);
        let wire = RowWire::decode(bytes)?;
        Self::new(
            u64::from_le_bytes(wire.offset),
            u64::from_le_bytes(wire.extent),
            logical_bytes,
        )
    }
}

/// Compare sorted fragments without allocating or decoding a stationary row
/// twice. This is a prefix query; validate each complete fragment separately.
pub fn row_streams_overlap(
    mut left: impl Iterator<Item = Result<Row, FormatError>>,
    mut right: impl Iterator<Item = Result<Row, FormatError>>,
) -> Result<bool, FormatError> {
    let mut a = left.next().transpose()?;
    let mut b = right.next().transpose()?;
    while let (Some(x), Some(y)) = (a, b) {
        if x.end() <= y.offset {
            a = left.next().transpose()?;
        } else if y.end() <= x.offset {
            b = right.next().transpose()?;
        } else {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn note_header(row_count: u32) -> Result<[u8; NOTE_HEADER_BYTES], FormatError> {
    if row_count == 0 || row_count > MAX_ROWS_PER_FRAGMENT {
        return Err(FormatError::Fragment);
    }
    let mut header = [0; NOTE_HEADER_BYTES];
    header[..ENVELOPE_BYTES].copy_from_slice(
        &EnvelopeWire {
            names_bytes: (NOTE_OWNER.len() as u32).to_le_bytes(),
            descriptor_bytes: descriptor_bytes(row_count).to_le_bytes(),
            note_type: NOTE_TYPE.to_le_bytes(),
        }
        .encode(),
    );
    header[ENVELOPE_BYTES..ENVELOPE_BYTES + NOTE_OWNER.len()].copy_from_slice(NOTE_OWNER);
    Ok(header)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct NoteEnvelope {
    names_bytes: u32,
    descriptor_bytes: u32,
    note_type: u32,
}

impl NoteEnvelope {
    fn decode(header: &[u8]) -> Result<Self, FormatError> {
        let wire = EnvelopeWire::decode(header)?;
        Ok(Self {
            names_bytes: u32::from_le_bytes(wire.names_bytes),
            descriptor_bytes: u32::from_le_bytes(wire.descriptor_bytes),
            note_type: u32::from_le_bytes(wire.note_type),
        })
    }

    // Widen before padding. Even two maximum-length u32 fields and the
    // header fit in u64, including on a host with narrower addresses.
    fn envelope_bytes(self) -> u64 {
        ENVELOPE_BYTES as u64 + u64::from(self.names_bytes).next_multiple_of(NOTE_ALIGNMENT as u64)
    }

    fn total_bytes(self) -> u64 {
        self.envelope_bytes()
            + u64::from(self.descriptor_bytes).next_multiple_of(NOTE_ALIGNMENT as u64)
    }

    fn is_snapshot_candidate(self) -> bool {
        self.names_bytes as usize == NOTE_OWNER.len() && self.note_type == NOTE_TYPE
    }
}

/// An RJAI record whose envelope and descriptor agree with an immutable byte
/// admission. Keep the descriptive address, not the file buffer's pointer.
/// Individual row checks are lazy; the group owns cross-fragment checks.
pub struct ImmutableNote<'a> {
    address: u64,
    descriptor: Descriptor,
    rows: &'a [[u8; ROW_BYTES]],
}

impl<'a> ImmutableNote<'a> {
    // The cursor matched the owner and record type and admitted the entire
    // record. Check the owner padding before decoding its descriptor.
    fn decode(envelope: NoteEnvelope, bytes: ImmutableBytes<'a>) -> Result<Self, FormatError> {
        let data = bytes.as_slice();
        if data
            .get(ENVELOPE_BYTES + NOTE_OWNER.len()..NOTE_HEADER_BYTES)
            .is_none_or(|padding| padding.iter().any(|byte| *byte != 0))
        {
            return Err(FormatError::Owner);
        }
        let (fields, tail) = data
            .get(NOTE_HEADER_BYTES..)
            .and_then(|data| data.split_first_chunk::<DESCRIPTOR_BYTES>())
            .ok_or(FormatError::Truncated)?;
        let descriptor = Descriptor::decode(fields)?;
        // The envelope total rounds up to note alignment. An unpadded
        // descriptor length one byte short can have the same total.
        if descriptor_bytes(descriptor.row_count()) != envelope.descriptor_bytes {
            return Err(FormatError::Truncated);
        }
        let (rows, padding) = tail.as_chunks::<ROW_BYTES>();
        debug_assert!(padding.is_empty());
        debug_assert_eq!(rows.len(), descriptor.row_count() as usize);
        Ok(Self {
            address: bytes.address(),
            descriptor,
            rows,
        })
    }

    pub fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    fn resolve_field(&self, field: usize, delta: i64) -> Result<u64, FormatError> {
        let address = self
            .address
            .checked_add((NOTE_HEADER_BYTES + field) as u64)
            .ok_or(FormatError::Overflow)?;
        resolve_relative(address, delta)
    }

    /// Resolve the payload in a linked image. In a relocatable object the
    /// relocation, not the placeholder field, identifies the backing section.
    pub fn payload_address(&self) -> Result<u64, FormatError> {
        self.resolve_field(PAYLOAD_REL_OFFSET, self.descriptor.payload_rel())
    }

    /// Resolve the retirement bitmap in a linked image, without accessing it.
    pub fn retirement_address(&self) -> Result<u64, FormatError> {
        self.resolve_field(RETIREMENT_REL_OFFSET, self.descriptor.retirement_rel())
    }

    pub fn address(&self) -> u64 {
        self.address
    }

    /// Validate the complete fragment and locate the row and retirement bit
    /// covering this payload-relative offset. A match never hides a later error.
    pub fn row_containing(&self, offset: u64) -> Result<Option<(u32, Row)>, FormatError> {
        let mut found = None;
        for (index, row) in (0u32..).zip(self.rows()) {
            let row = row?;
            if (row.offset..row.end()).contains(&offset) {
                found = Some((index, row));
            }
        }
        Ok(found)
    }

    /// Consume to the end to validate the entire fragment. A positive extent
    /// makes each valid successor strictly later than its predecessor.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = Result<Row, FormatError>> + '_ {
        let mut previous_end = 0;
        let logical_bytes = self.descriptor.logical_bytes();
        self.rows.iter().map(move |bytes| {
            let row = Row::decode(bytes, logical_bytes)?;
            if row.offset < previous_end {
                return Err(FormatError::Extent);
            }
            previous_end = row.end();
            Ok(row)
        })
    }
}

enum NoteStorage<'a> {
    Mapped,
    Borrowed(&'a [u8]),
}

/// A checked note walker over mapped memory or a file buffer. Read each header
/// only after proving its bytes immutable. Skip unrelated descriptor bodies
/// by checked length without borrowing them. The first error ends the walk.
pub struct Notes<'m, 's, S: SegmentSource + ?Sized> {
    segment: ReadableFileRange<'m, 's, S>,
    cursor: u64,
    storage: NoteStorage<'m>,
}

impl<'m, 's, S: SegmentSource + ?Sized> Notes<'m, 's, S> {
    /// Walk notes in actual process memory described by `mapping`.
    ///
    /// ```compile_fail,E0133
    /// use jai_runtime_abi::mapping::{EffectiveMapping, Segment};
    /// use jai_runtime_abi::snapshot::Notes;
    /// fn walk(mapping: &EffectiveMapping<'_, [Segment]>, address: u64) {
    ///     let _ = Notes::new(mapping, address, 128);
    /// }
    /// ```
    ///
    /// # Safety
    /// The mapping source must stay fixed and describe the actual permissions
    /// throughout `'m`. Each range admitted as immutable must name initialized,
    /// readable process memory that is never written during that borrow,
    /// and each borrowed range must belong to one allocation and satisfy Rust's
    /// slice size and address requirements. Each allocation's provenance must
    /// have been exposed for the addresses used. Synthetic segment records
    /// alone do not establish these memory-custody obligations.
    pub unsafe fn new(
        mapping: &'m EffectiveMapping<'s, S>,
        segment_start: u64,
        segment_bytes: u64,
    ) -> Result<Self, FormatError> {
        let segment = mapping
            .readable_file_range(segment_start, segment_bytes)
            .map_err(FormatError::Mapping)?;
        Ok(Self {
            cursor: segment.start(),
            segment,
            storage: NoteStorage::Mapped,
        })
    }

    /// Walk the file bytes of a readable segment. The segment supplies the
    /// descriptive addresses; never dereference them as process addresses.
    pub fn from_bytes(
        segment: ReadableFileRange<'m, 's, S>,
        bytes: &'m [u8],
    ) -> Result<Self, FormatError> {
        if u64::try_from(bytes.len()).map_err(|_| FormatError::Overflow)?
            != segment.end() - segment.start()
        {
            return Err(FormatError::Truncated);
        }
        Ok(Self {
            cursor: segment.start(),
            segment,
            storage: NoteStorage::Borrowed(bytes),
        })
    }

    fn next_record(&mut self) -> Result<Option<ImmutableNote<'m>>, FormatError> {
        while self.cursor < self.segment.end() {
            let start = self.cursor;
            let remaining = self.segment.end() - start;
            if remaining < ENVELOPE_BYTES as u64 {
                return Err(FormatError::Truncated);
            }
            let header =
                self.admit_range(start, ENVELOPE_BYTES as u64, FormatError::WritableEnvelope)?;
            let envelope = NoteEnvelope::decode(header.as_slice())?;
            let envelope_bytes = envelope.envelope_bytes();
            if envelope_bytes > remaining {
                return Err(FormatError::Truncated);
            }
            let envelope_data =
                self.admit_range(start, envelope_bytes, FormatError::WritableEnvelope)?;
            let envelope_slice = envelope_data.as_slice();
            let candidate = envelope.is_snapshot_candidate()
                && envelope_slice.get(ENVELOPE_BYTES..ENVELOPE_BYTES + NOTE_OWNER.len())
                    == Some(NOTE_OWNER.as_slice());
            let record_bytes = envelope.total_bytes();
            if record_bytes > remaining {
                return Err(FormatError::Truncated);
            }
            self.cursor = start + record_bytes;
            if !candidate {
                continue;
            }
            let bytes = self.admit_range(start, record_bytes, FormatError::WritableRecord)?;
            return ImmutableNote::decode(envelope, bytes).map(Some);
        }
        Ok(None)
    }

    fn admit_range(
        &self,
        address: u64,
        bytes: u64,
        writable_error: FormatError,
    ) -> Result<ImmutableBytes<'m>, FormatError> {
        let size = usize::try_from(bytes).map_err(|_| FormatError::Overflow)?;
        let admitted = match &self.storage {
            NoteStorage::Mapped => {
                // SAFETY: construction establishes readable, initialized storage
                // and custody for 'm. Admission checks permissions and bounds.
                unsafe { self.segment.admit_immutable_ptr(address, size) }
            },
            NoteStorage::Borrowed(bytes) => {
                let bytes = *bytes;
                let offset = address
                    .checked_sub(self.segment.start())
                    .and_then(|offset| usize::try_from(offset).ok())
                    .ok_or(FormatError::Overflow)?;
                let end = offset.checked_add(size).ok_or(FormatError::Overflow)?;
                let data = bytes.get(offset..end).ok_or(FormatError::Truncated)?;
                self.segment.admit_immutable_bytes(address, data)
            },
        };
        admitted.map_err(|error| match error {
            MappingError::PossiblyWritable => writable_error,
            other => FormatError::Mapping(other),
        })
    }
}

impl<'m, 's, S: SegmentSource + ?Sized> Iterator for Notes<'m, 's, S> {
    type Item = Result<ImmutableNote<'m>, FormatError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_record() {
            Ok(Some(note)) => Some(Ok(note)),
            Ok(None) => None,
            Err(error) => {
                self.cursor = self.segment.end();
                Some(Err(error))
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::vec;
    use std::vec::Vec;

    use super::*;
    use crate::mapping::{EffectiveMapping, PROGRAM_READ, PROGRAM_WRITE, Segment};

    fn valid_note() -> Vec<u8> {
        let mut bytes = Vec::from(note_header(1).unwrap());
        let layout = PhysicalLayout::new(8, 8, 1).unwrap();
        bytes.extend_from_slice(
            &DescriptorBuilder::new(
                0,
                1,
                1,
                [0x5A; 32],
                layout.logical_bytes(),
                layout.physical_bytes(),
                retirement_bytes(1),
            )
            .build()
            .unwrap()
            .encode(),
        );
        bytes.extend_from_slice(&Row::new(0, 8, 8).unwrap().encode());
        bytes
    }

    fn read_only_mapping(bytes: &[u8]) -> (u64, [Segment; 1], u64) {
        let address = bytes.as_ptr() as u64;
        let size = bytes.len() as u64;
        (
            address,
            [Segment::load(0, size, size, PROGRAM_READ).unwrap()],
            size,
        )
    }

    #[test]
    fn physical_layout_checks_alignment_and_zero_row_tail() {
        let empty = PhysicalLayout::new(13, 1, 0).unwrap();
        assert_eq!(empty.tail_offset(), 16);
        assert_eq!(empty.physical_bytes(), 16);
        assert_eq!(empty.fragment_count(), 0);
        assert_eq!(empty.tail_field(0), Err(FormatError::Fragment));
        assert_eq!(PhysicalLayout::new(13, 3, 1), Err(FormatError::Alignment));
        let linked = PhysicalLayout::new(13, 16, 1).unwrap();
        assert_eq!(linked.tail_field(0), Ok(16));
        assert_eq!(linked.physical_bytes(), 24);
        assert_eq!(linked.alignment(), 16);
        assert_eq!(
            PhysicalLayout::new(u64::MAX, 8, 1),
            Err(FormatError::Overflow)
        );
    }

    #[test]
    fn producer_builders_prove_descriptor_and_row_invariants() {
        assert!(
            DescriptorBuilder::new(0, 1, 0, [0; 32], 8, 16, 0)
                .build()
                .is_err()
        );
        assert!(
            DescriptorBuilder::new(1, 1, 1, [0; 32], 8, 16, 8)
                .build()
                .is_err()
        );
        assert!(
            DescriptorBuilder::new(0, 1, 1, [0; 32], 8, 24, 8)
                .build()
                .is_err()
        );
        assert!(Row::new(8, 1, 8).is_err());
        assert!(Row::new(0, 0, 8).is_err());
    }

    #[test]
    fn borrowed_note_cursor_uses_file_bytes_at_descriptive_addresses() {
        let mut bytes = valid_note();
        let address = 0x1000;
        let size = bytes.len() as u64;
        let segments = [Segment::load(0, size, size, PROGRAM_READ).unwrap()];
        let mapping = EffectiveMapping::new(address, 4096, &segments).unwrap();
        let mut notes =
            Notes::from_bytes(mapping.readable_file_range(address, size).unwrap(), &bytes).unwrap();
        let note = notes.next().unwrap().unwrap();
        assert_eq!(note.descriptor().requirement().fingerprint, [0x5A; 32]);
        assert_eq!(note.address(), address);
        assert_eq!(note.descriptor().note_bytes(), size);
        assert_eq!(note.rows().next().unwrap().unwrap().extent(), 8);
        assert!(notes.next().is_none());

        // Same aligned total, but a truncated last row in the envelope.
        bytes[offset_of!(EnvelopeWire, descriptor_bytes)] -= 1;
        let mut notes =
            Notes::from_bytes(mapping.readable_file_range(address, size).unwrap(), &bytes).unwrap();
        assert!(matches!(notes.next(), Some(Err(FormatError::Truncated))));
        assert!(notes.next().is_none());
    }

    #[test]
    fn note_cursor_admits_only_complete_immutable_records() {
        let mut bytes = valid_note();
        {
            let (base, segments, size) = read_only_mapping(&bytes);
            let mapping = EffectiveMapping::new(base, 4096, &segments).unwrap();
            // SAFETY: bytes owns the initialized note and is not modified while borrowed.
            let mut cursor = unsafe { Notes::new(&mapping, base, size) }.unwrap();
            let note = cursor.next().unwrap().unwrap();
            assert_eq!(note.descriptor().requirement().fingerprint, [0x5A; 32]);
            let row = note.rows().next().unwrap().unwrap();
            assert_eq!(row.offset(), 0);
            assert_eq!(row.extent(), 8);
            assert!(cursor.next().is_none());
        }

        bytes[NOTE_HEADER_BYTES + DESCRIPTOR_BYTES + 8..NOTE_HEADER_BYTES + DESCRIPTOR_BYTES + 16]
            .copy_from_slice(&u64::MAX.to_le_bytes());
        let (base, segments, size) = read_only_mapping(&bytes);
        let mapping = EffectiveMapping::new(base, 4096, &segments).unwrap();
        // SAFETY: bytes owns the initialized note and is not modified while borrowed.
        let note = unsafe { Notes::new(&mapping, base, size) }
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(note.rows().next(), Some(Err(FormatError::Extent)));
    }

    #[test]
    fn mutable_unknown_note_body_is_skipped_while_rjai_is_admitted() {
        let mut bytes = vec![0; 3 * 4096];
        let base = bytes.as_ptr() as u64;
        let base_page_offset = (base & 4095) as usize;
        let start = (4096 - ((base_page_offset + NOTE_HEADER_BYTES) & 4095)) & 4095;
        bytes[start..start + 4].copy_from_slice(&5u32.to_le_bytes());
        bytes[start + 4..start + 8].copy_from_slice(&4096u32.to_le_bytes());
        bytes[start + 8..start + 12].copy_from_slice(&NOTE_TYPE.to_le_bytes());
        bytes[start + 12..start + 17].copy_from_slice(b"OTHER");
        bytes[start + 17..start + NOTE_HEADER_BYTES].fill(0);
        let body_address = base + start as u64 + NOTE_HEADER_BYTES as u64;
        let rjai_start = start + NOTE_HEADER_BYTES + 4096;
        let rjai = valid_note();
        bytes[rjai_start..rjai_start + rjai.len()].copy_from_slice(&rjai);
        let segment_start = base + start as u64;
        let segment_bytes = (NOTE_HEADER_BYTES + 4096 + rjai.len()) as u64;
        let writable_offset = (body_address & !4095) - base;
        let segments = [
            Segment::load(0, bytes.len() as u64, bytes.len() as u64, PROGRAM_READ).unwrap(),
            Segment::load(writable_offset, 4096, 4096, PROGRAM_READ | PROGRAM_WRITE).unwrap(),
        ];
        let mapping = EffectiveMapping::new(base, 4096, &segments).unwrap();
        assert!(mapping.possibly_writable(body_address, 8).unwrap());
        // SAFETY: bytes owns the full initialized segment and remains unchanged.
        let mut cursor = unsafe { Notes::new(&mapping, segment_start, segment_bytes) }.unwrap();
        let note = cursor.next().unwrap().unwrap();
        assert_eq!(note.descriptor().requirement().fingerprint, [0x5A; 32]);
        assert!(cursor.next().is_none());

        // The same pages are not skippable when the writable body belongs
        // to an RJAI note, even if its entire envelope is read-only.
        bytes[start + ENVELOPE_BYTES..start + ENVELOPE_BYTES + NOTE_OWNER.len()]
            .copy_from_slice(NOTE_OWNER);
        let segment = mapping
            .readable_file_range(segment_start, segment_bytes)
            .unwrap();
        let mut cursor =
            Notes::from_bytes(segment, &bytes[start..start + segment_bytes as usize]).unwrap();
        assert!(matches!(
            cursor.next(),
            Some(Err(FormatError::WritableRecord))
        ));
        assert!(cursor.next().is_none());
    }

    #[test]
    fn writable_rjai_envelope_has_a_named_refusal() {
        let bytes = valid_note();
        let base = bytes.as_ptr() as u64;
        let size = bytes.len() as u64;
        let segments = [Segment::load(0, size, size, PROGRAM_READ | PROGRAM_WRITE).unwrap()];
        let mapping = EffectiveMapping::new(base, 4096, &segments).unwrap();
        assert!(matches!(
            // SAFETY: bytes owns the initialized segment and remains unchanged.
            unsafe { Notes::new(&mapping, base, size) }.unwrap().next(),
            Some(Err(FormatError::WritableEnvelope))
        ));
    }

    #[test]
    fn compact_descriptor_and_row_round_trip_use_owner_offsets() {
        let producer = DescriptorBuilder::new(1, 2, 3, [0x5A; 32], 24, 40, 8)
            .build()
            .unwrap();
        let encoded = producer.encode();
        // A v1 producer is compared with the literal wire contract, not just
        // our own decoder: shared offset errors would survive a round trip.
        assert_eq!(
            note_header(3).unwrap(),
            *b"\x05\0\0\0\x88\0\0\0\x01\0\0\0RJAI\0\0\0\0"
        );
        let mut golden = [0; 88];
        golden[..16].copy_from_slice(b"\x01\0\0\0\x01\0\0\0\x02\0\0\0\x03\0\0\0");
        golden[16..48].fill(0x5A);
        golden[56] = 24;
        golden[64] = 40;
        golden[80] = 8;
        assert_eq!(encoded, golden);
        assert_eq!((PAYLOAD_REL_OFFSET, RETIREMENT_REL_OFFSET), (48, 72));
        assert_eq!(encoded.len(), DESCRIPTOR_BYTES);
        let descriptor = Descriptor::decode(&encoded).unwrap();
        assert_eq!(descriptor.fragment_index(), 1);
        assert_eq!(descriptor.fragment_count(), 2);
        assert_eq!(descriptor.row_count(), 3);
        assert_eq!(descriptor.requirement().fingerprint, [0x5A; 32]);
        assert_eq!(descriptor.logical_bytes(), 24);
        assert_eq!(descriptor.physical_bytes(), 40);
        let row = Row::new(7, 9, 24).unwrap().encode();
        assert_eq!(row, *b"\x07\0\0\0\0\0\0\0\x09\0\0\0\0\0\0\0");
        assert_eq!(Row::decode(&row, 24).unwrap().extent(), 9);
        assert_eq!(
            &encoded[PAYLOAD_REL_OFFSET..PAYLOAD_REL_OFFSET + 8],
            &0i64.to_le_bytes()
        );
        assert_eq!(
            &encoded[RETIREMENT_REL_OFFSET..RETIREMENT_REL_OFFSET + 8],
            &0i64.to_le_bytes()
        );
    }

    #[test]
    fn merge_keeps_the_stationary_row_until_the_first_overlap() {
        let left = [
            Row::new(0, 4, 12),
            Row::new(4, 4, 12),
            Row::new(8, 4, 12),
            Err(FormatError::Truncated),
        ];
        let right = [Row::new(9, 3, 12), Err(FormatError::Truncated)];
        assert_eq!(
            row_streams_overlap(left.into_iter(), right.into_iter()),
            Ok(true)
        );
        assert_eq!(
            row_streams_overlap(right.into_iter(), left.into_iter()),
            Ok(true)
        );
    }

    #[test]
    fn ten_thousand_rows_are_validated_in_one_linear_pass() {
        let row_count = 10_000u32;
        let logical_bytes = u64::from(row_count);
        let layout = PhysicalLayout::new(logical_bytes, 8, u64::from(row_count)).unwrap();
        let descriptor = DescriptorBuilder::new(
            0,
            1,
            row_count,
            [0; 32],
            logical_bytes,
            layout.physical_bytes(),
            retirement_bytes(row_count),
        )
        .build()
        .unwrap();
        let mut bytes = Vec::from(note_header(row_count).unwrap());
        bytes.extend_from_slice(&descriptor.encode());
        for offset in 0..u64::from(row_count) {
            bytes.extend_from_slice(&Row::new(offset, 1, logical_bytes).unwrap().encode());
        }
        let (base, segments, size) = read_only_mapping(&bytes);
        let mapping = EffectiveMapping::new(base, 4096, &segments).unwrap();
        // SAFETY: bytes owns the initialized note and remains unchanged.
        let mut cursor = unsafe { Notes::new(&mapping, base, size) }.unwrap();
        let note = cursor.next().unwrap().unwrap();
        ROW_DECODE_COUNT.set(0);
        let (index, row) = note.row_containing(5000).unwrap().unwrap();
        assert_eq!((index, row.offset(), row.extent()), (5000, 5000, 1));
        assert_eq!(ROW_DECODE_COUNT.get(), row_count as usize);
    }
}
