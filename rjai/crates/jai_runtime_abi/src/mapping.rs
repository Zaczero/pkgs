//! GNU ELF effective-mapping admission shared by runtime and linker.
//!
//! LOAD permissions are page-granular. For GNU loader immutability evidence,
//! count only whole protected pages up to `ALIGN_DOWN(end)`. For a definite
//! write guarantee exclude every page touched by RELRO, including its tail.

use core::marker::PhantomData;
use core::sync::atomic::{AtomicU64, Ordering};

pub const PROGRAM_READ: u32 = 4;
pub const PROGRAM_WRITE: u32 = 2;
pub const WORD_BYTES: u64 = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MappingError {
    InvalidPageSize,
    InvalidLoad,
    Overflow,
    PossiblyWritable,
    NotDefinitelyWritable,
    NotFileBacked,
    MisalignedBitmap,
    OutOfBounds,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Segment {
    virtual_address: u64,
    memory_bytes: u64,
    kind: SegmentKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SegmentKind {
    Load { file_bytes: u64, flags: u32 },
    GnuRelro,
}

impl Segment {
    pub fn load(
        virtual_address: u64,
        file_bytes: u64,
        memory_bytes: u64,
        flags: u32,
    ) -> Result<Self, MappingError> {
        if file_bytes > memory_bytes || virtual_address.checked_add(memory_bytes).is_none() {
            return Err(MappingError::InvalidLoad);
        }
        Ok(Self {
            virtual_address,
            memory_bytes,
            kind: SegmentKind::Load { file_bytes, flags },
        })
    }

    pub fn gnu_relro(virtual_address: u64, memory_bytes: u64) -> Result<Self, MappingError> {
        if virtual_address.checked_add(memory_bytes).is_none() {
            return Err(MappingError::Overflow);
        }
        Ok(Self {
            virtual_address,
            memory_bytes,
            kind: SegmentKind::GnuRelro,
        })
    }
}

/// A no-allocation view over program-header-like scalar records.
/// Keep length and records stable for the lifetime of an `EffectiveMapping`
/// and its derived views. A changing source invalidates the mapping evidence.
pub trait SegmentSource {
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn segment(&self, index: usize) -> Result<Option<Segment>, MappingError>;
}

impl SegmentSource for [Segment] {
    fn len(&self) -> usize {
        <[Segment]>::len(self)
    }

    fn segment(&self, index: usize) -> Result<Option<Segment>, MappingError> {
        Ok(self.get(index).copied())
    }
}

impl<const N: usize> SegmentSource for [Segment; N] {
    fn len(&self) -> usize {
        N
    }

    fn segment(&self, index: usize) -> Result<Option<Segment>, MappingError> {
        Ok(self.get(index).copied())
    }
}

#[derive(Clone, Copy)]
struct Range {
    start: u64,
    end: u64,
}

impl Range {
    fn new(start: u64, size: u64) -> Result<Self, MappingError> {
        if size == 0 {
            return Err(MappingError::OutOfBounds);
        }
        Ok(Self {
            start,
            end: start.checked_add(size).ok_or(MappingError::Overflow)?,
        })
    }

    fn contains(self, other: Self) -> bool {
        other.start >= self.start && other.end <= self.end
    }

    fn intersects(self, other: Self) -> bool {
        self.start < other.end && other.start < self.end
    }
}

/// Outward-rounded address range of pages touched by nonempty bytes. A caller
/// excluding possible protection must include an unaligned final page, even
/// if the particular loader's RELRO change would stop before that page.
pub fn touched_pages(
    start: u64,
    size: u64,
    page_size: u64,
) -> Result<core::ops::Range<u64>, MappingError> {
    if !page_size.is_power_of_two() {
        return Err(MappingError::InvalidPageSize);
    }
    let range = Range::new(start, size)?;
    Ok((range.start & !(page_size - 1))
        ..range
            .end
            .checked_next_multiple_of(page_size)
            .ok_or(MappingError::Overflow)?)
}

/// Mapping evidence for one loader image. The mapping source and every token
/// derived from it are operation-local and cannot outlive this borrow.
pub struct EffectiveMapping<'a, S: SegmentSource + ?Sized> {
    load_bias: u64,
    page_size: u64,
    segments: &'a S,
}

impl<'a, S: SegmentSource + ?Sized> EffectiveMapping<'a, S> {
    pub fn new(load_bias: u64, page_size: u64, segments: &'a S) -> Result<Self, MappingError> {
        if page_size == 0 || !page_size.is_power_of_two() {
            return Err(MappingError::InvalidPageSize);
        }
        let mapping = Self {
            load_bias,
            page_size,
            segments,
        };
        for index in 0..segments.len() {
            if let Some(segment) = segments.segment(index)? {
                load_bias
                    .checked_add(segment.virtual_address)
                    .and_then(|start| start.checked_add(segment.memory_bytes))
                    .ok_or(MappingError::Overflow)?;
            }
        }
        Ok(mapping)
    }

    fn absolute_interval(&self, virtual_address: u64, size: u64) -> Result<Range, MappingError> {
        Range::new(
            self.load_bias
                .checked_add(virtual_address)
                .ok_or(MappingError::Overflow)?,
            size,
        )
    }

    pub fn contains(&self, address: u64, size: u64) -> Result<bool, MappingError> {
        self.has_load_cover(Range::new(address, size)?, 0, false)
    }

    fn page_span(&self, range: Range) -> Result<Range, MappingError> {
        let pages = touched_pages(range.start, range.end - range.start, self.page_size)?;
        Ok(Range {
            start: pages.start,
            end: pages.end,
        })
    }

    fn relro_pages(&self, segment: Segment) -> Result<Option<Range>, MappingError> {
        let Segment {
            virtual_address,
            memory_bytes,
            kind: SegmentKind::GnuRelro,
        } = segment
        else {
            return Ok(None);
        };
        if memory_bytes == 0 {
            return Ok(None);
        }
        let range = self.absolute_interval(virtual_address, memory_bytes)?;
        let mask = self.page_size - 1;
        Ok(Some(Range {
            start: range.start & !mask,
            end: range.end & !mask,
        }))
    }

    fn relro_pages_outward(&self, segment: Segment) -> Result<Option<Range>, MappingError> {
        let Segment {
            virtual_address,
            memory_bytes,
            kind: SegmentKind::GnuRelro,
        } = segment
        else {
            return Ok(None);
        };
        if memory_bytes == 0 {
            return Ok(None);
        }
        let range = self.absolute_interval(virtual_address, memory_bytes)?;
        Ok(Some(self.page_span(range)?))
    }

    fn relro_covers_pages(&self, candidate: Range) -> Result<bool, MappingError> {
        let mut cursor = candidate.start;
        while cursor < candidate.end {
            let mut covered_end = cursor;
            for index in 0..self.segments.len() {
                if let Some(segment) = self.segments.segment(index)?
                    && let Some(protected) = self.relro_pages(segment)?
                    && protected.start <= cursor
                    && protected.end > covered_end
                {
                    covered_end = protected.end.min(candidate.end);
                }
            }
            if covered_end == cursor {
                return Ok(false);
            }
            cursor = covered_end;
        }
        Ok(true)
    }

    fn pages_intersect_relro(&self, range: Range) -> Result<bool, MappingError> {
        let pages = self.page_span(range)?;
        for index in 0..self.segments.len() {
            if let Some(segment) = self.segments.segment(index)?
                && let Some(protected) = self.relro_pages_outward(segment)?
                && pages.intersects(protected)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether any page touched by this range may be writable after RELRO.
    pub fn possibly_writable(&self, address: u64, size: u64) -> Result<bool, MappingError> {
        let requested = Range::new(address, size)?;
        let requested_pages = self.page_span(requested)?;
        for index in 0..self.segments.len() {
            let Some(Segment {
                virtual_address,
                memory_bytes,
                kind: SegmentKind::Load { flags, .. },
            }) = self.segments.segment(index)?
            else {
                continue;
            };
            if flags & PROGRAM_WRITE == 0 || memory_bytes == 0 {
                continue;
            }
            let load_pages =
                self.page_span(self.absolute_interval(virtual_address, memory_bytes)?)?;
            let overlap = Range {
                start: load_pages.start.max(requested_pages.start),
                end: load_pages.end.min(requested_pages.end),
            };
            if overlap.start < overlap.end && !self.relro_covers_pages(overlap)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether one LOAD provides the literal file-backed range with all flags.
    pub fn file_backed(
        &self,
        address: u64,
        size: u64,
        required_flags: u32,
    ) -> Result<bool, MappingError> {
        self.file_covers(Range::new(address, size)?, required_flags)
    }

    fn file_covers(&self, range: Range, flags: u32) -> Result<bool, MappingError> {
        Ok(self.load_permissions_cover_pages(range, flags)?
            && self.has_load_cover(range, flags, true)?)
    }

    /// Prove literal coverage and effective page permissions for the entire
    /// range. Do not borrow the memory: individual records may have different
    /// owners or include bytes that can still be written.
    pub fn readable_file_range(
        &self,
        address: u64,
        size: u64,
    ) -> Result<ReadableFileRange<'_, 'a, S>, MappingError> {
        let range = Range::new(address, size)?;
        if !self.file_covers(range, PROGRAM_READ)? {
            return Err(MappingError::NotFileBacked);
        }
        // If a whole-range proof is unavailable, check just the pages of
        // each requested subrange. Unrelated note bodies can be writable.
        let check_writes = match self.possibly_writable(address, size) {
            Ok(false) => None,
            _ => Some(self),
        };
        Ok(ReadableFileRange {
            range,
            check_writes,
        })
    }

    /// Whether one PF_W LOAD literally contains the bytes, the last LOAD of
    /// every touched page is writable, and none of those pages intersects RELRO.
    pub fn definitely_writable(&self, address: u64, size: u64) -> Result<bool, MappingError> {
        let requested = Range::new(address, size)?;
        if !self.has_load_cover(requested, PROGRAM_WRITE, false)?
            || self.pages_intersect_relro(requested)?
        {
            return Ok(false);
        }
        self.load_permissions_cover_pages(requested, PROGRAM_WRITE)
    }

    fn load_permissions_cover_pages(
        &self,
        requested: Range,
        required_flags: u32,
    ) -> Result<bool, MappingError> {
        // As in glibc's _dl_map_segments, later LOAD mappings replace
        // whole pages. Walk segment boundaries rather than every payload page.
        let pages = self.page_span(requested)?;
        let mut cursor = pages.start;
        while cursor < pages.end {
            let mut last_flags = None;
            let mut next_boundary = pages.end;
            for index in 0..self.segments.len() {
                let Some(Segment {
                    virtual_address,
                    memory_bytes,
                    kind: SegmentKind::Load { flags, .. },
                }) = self.segments.segment(index)?
                else {
                    continue;
                };
                if memory_bytes == 0 {
                    continue;
                }
                let load_pages =
                    self.page_span(self.absolute_interval(virtual_address, memory_bytes)?)?;
                if load_pages.start > cursor {
                    next_boundary = next_boundary.min(load_pages.start);
                } else if load_pages.end > cursor {
                    last_flags = Some(flags);
                    next_boundary = next_boundary.min(load_pages.end);
                }
            }
            if last_flags.is_none_or(|flags| flags & required_flags != required_flags) {
                return Ok(false);
            }
            cursor = next_boundary;
        }
        Ok(true)
    }

    fn has_load_cover(
        &self,
        requested: Range,
        required_flags: u32,
        file_backed: bool,
    ) -> Result<bool, MappingError> {
        for index in 0..self.segments.len() {
            if let Some(Segment {
                virtual_address,
                memory_bytes,
                kind: SegmentKind::Load { flags, file_bytes },
            }) = self.segments.segment(index)?
                && flags & required_flags == required_flags
            {
                let size = if file_backed {
                    file_bytes
                } else {
                    memory_bytes
                };
                if size == 0 {
                    continue;
                }
                if self
                    .absolute_interval(virtual_address, size)?
                    .contains(requested)
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Admit an aligned retirement bitmap only when every byte is definitely
    /// writable under the target's effective mapping and RELRO intervals.
    ///
    /// Mapping descriptions alone cannot establish raw-memory custody.
    ///
    /// ```compile_fail,E0133
    /// use jai_runtime_abi::mapping::{EffectiveMapping, Segment};
    /// fn admit(mapping: &EffectiveMapping<'_, [Segment]>, address: u64) {
    ///     let _ = mapping.admit_bitmap(address, 8);
    /// }
    /// ```
    ///
    /// # Safety
    /// `address` must name initialized memory that remains readable and writable
    /// for the borrow of `self`. Every admitted word must permit aligned
    /// `AtomicU64` access, with no overlapping non-atomic accesses during that
    /// borrow. The storage's provenance must have been exposed for this address,
    /// and the mapping description must reflect its actual memory permissions.
    pub unsafe fn admit_bitmap<'m>(
        &'m self,
        address: u64,
        size: u64,
    ) -> Result<AdmittedBitmap<'m>, MappingError> {
        if !address.is_multiple_of(WORD_BYTES) || size == 0 || !size.is_multiple_of(WORD_BYTES) {
            return Err(MappingError::MisalignedBitmap);
        }
        if !self.definitely_writable(address, size)? {
            return Err(MappingError::NotDefinitelyWritable);
        }
        Ok(AdmittedBitmap {
            address: usize::try_from(address).map_err(|_| MappingError::Overflow)?,
            bytes: usize::try_from(size).map_err(|_| MappingError::Overflow)?,
            _mapping: PhantomData,
        })
    }
}

/// Mapping evidence only. A borrow also requires custody of the actual bytes.
pub struct ReadableFileRange<'m, 's, S: SegmentSource + ?Sized> {
    range: Range,
    check_writes: Option<&'m EffectiveMapping<'s, S>>,
}

impl<'m, S: SegmentSource + ?Sized> ReadableFileRange<'m, '_, S> {
    pub(crate) fn start(&self) -> u64 {
        self.range.start
    }

    pub(crate) fn end(&self) -> u64 {
        self.range.end
    }

    fn check_immutable(&self, address: u64, size: usize) -> Result<(), MappingError> {
        let size = u64::try_from(size).map_err(|_| MappingError::Overflow)?;
        if !self.range.contains(Range::new(address, size)?) {
            return Err(MappingError::OutOfBounds);
        }
        if let Some(mapping) = self.check_writes
            && mapping.possibly_writable(address, size)?
        {
            return Err(MappingError::PossiblyWritable);
        }
        Ok(())
    }

    pub(crate) fn admit_immutable_bytes(
        &self,
        address: u64,
        bytes: &'m [u8],
    ) -> Result<ImmutableBytes<'m>, MappingError> {
        self.check_immutable(address, bytes.len())?;
        Ok(ImmutableBytes { bytes, address })
    }

    /// # Safety
    /// If this range is admitted as immutable, `address` must name `size`
    /// initialized bytes in a single allocation with exposed provenance,
    /// valid for a shared slice throughout `'m`.
    /// A description of loader permissions alone is not memory custody.
    pub(crate) unsafe fn admit_immutable_ptr(
        &self,
        address: u64,
        size: usize,
    ) -> Result<ImmutableBytes<'m>, MappingError> {
        self.check_immutable(address, size)?;
        let pointer = usize::try_from(address).map_err(|_| MappingError::Overflow)?;
        // SAFETY: the caller guarantees a live, initialized, immutable
        // single-allocation range with exposed provenance for this borrow;
        // admission also checks the described mapping and address conversion.
        let bytes = unsafe { core::slice::from_raw_parts(pointer as *const u8, size) };
        Ok(ImmutableBytes { bytes, address })
    }
}

/// Shared bytes within an admitted, immutable file range.
pub(crate) struct ImmutableBytes<'a> {
    bytes: &'a [u8],
    address: u64,
}

impl<'a> ImmutableBytes<'a> {
    pub fn as_slice(&self) -> &'a [u8] {
        self.bytes
    }

    pub fn address(&self) -> u64 {
        self.address
    }
}

/// Atomic access capability; construction requires a DEFINITELY_WRITABLE proof.
pub struct AdmittedBitmap<'a> {
    address: usize,
    bytes: usize,
    _mapping: PhantomData<&'a ()>,
}

impl AdmittedBitmap<'_> {
    fn word(&self, index: usize) -> Result<&AtomicU64, MappingError> {
        let offset = index
            .checked_mul(WORD_BYTES as usize)
            .ok_or(MappingError::Overflow)?;
        if offset
            .checked_add(WORD_BYTES as usize)
            .is_none_or(|end| end > self.bytes)
        {
            return Err(MappingError::OutOfBounds);
        }
        let pointer = self
            .address
            .checked_add(offset)
            .ok_or(MappingError::Overflow)? as *const AtomicU64;
        // SAFETY: admission requires exposed provenance, live initialized
        // atomic storage and no non-atomic overlap for the capability's
        // lifetime; alignment and this word's bounds were checked above.
        Ok(unsafe { &*pointer })
    }

    pub fn load_word(&self, index: usize) -> Result<u64, MappingError> {
        Ok(self.word(index)?.load(Ordering::Acquire))
    }

    pub fn fetch_or(&self, index: usize, mask: u64) -> Result<u64, MappingError> {
        Ok(self.word(index)?.fetch_or(mask, Ordering::AcqRel))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adjacent_read_only_and_writable_loads_share_effective_page_permissions() {
        let segments = [
            Segment::load(0x1000, 0x80, 0x80, PROGRAM_READ).unwrap(),
            Segment::load(0x1080, 0x80, 0x80, PROGRAM_READ | PROGRAM_WRITE).unwrap(),
        ];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        assert!(mapping.possibly_writable(0x1040, 8).unwrap());
        let region = mapping.readable_file_range(0x1040, 8).unwrap();
        assert_eq!(
            region.check_immutable(0x1040, 8),
            Err(MappingError::PossiblyWritable)
        );
    }

    #[test]
    fn immutable_subranges_cannot_extend_the_file_proof() {
        let segments = [Segment::load(0x1000, 0x200, 0x300, PROGRAM_READ).unwrap()];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        let region = mapping.readable_file_range(0x1100, 0x80).unwrap();
        assert_eq!(region.check_immutable(0x1100, 0x80), Ok(()));
        assert_eq!(
            region.check_immutable(0x10FF, 2),
            Err(MappingError::OutOfBounds)
        );
        assert_eq!(
            region.check_immutable(0x117F, 2),
            Err(MappingError::OutOfBounds)
        );
        assert!(matches!(
            mapping.readable_file_range(0x1100, 0x101),
            Err(MappingError::NotFileBacked)
        ));
    }

    #[test]
    fn relro_page_is_not_definitely_writable() {
        let segments = [
            Segment::load(0x1000, 0x3000, 0x3000, PROGRAM_READ | PROGRAM_WRITE).unwrap(),
            Segment::gnu_relro(0x1800, 0x1000).unwrap(),
        ];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        assert!(!mapping.definitely_writable(0x1100, 8).unwrap());
        assert!(!mapping.possibly_writable(0x1100, 8).unwrap());
        assert!(mapping.possibly_writable(0x2100, 8).unwrap());
        assert!(!mapping.definitely_writable(0x2100, 8).unwrap());
    }

    #[test]
    fn outward_relro_range_rejects_boundary_bitmap_page() {
        let segments = [
            Segment::load(0x1000, 0x3000, 0x3000, PROGRAM_READ | PROGRAM_WRITE).unwrap(),
            Segment::gnu_relro(0x1800, 0x900).unwrap(),
        ];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        assert!(!mapping.definitely_writable(0x2100, 8).unwrap());
        assert!(mapping.possibly_writable(0x2100, 8).unwrap());
    }

    #[test]
    fn later_inaccessible_load_revokes_readable_note_admission() {
        let segments = [
            Segment::load(0x1000, 0x400, 0x400, PROGRAM_READ).unwrap(),
            Segment::load(0x1800, 0x100, 0x100, 0).unwrap(),
            Segment::load(0x3000, 0x100, 0x100, PROGRAM_READ).unwrap(),
        ];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        assert!(mapping.contains(0x1200, 8).unwrap());
        assert!(!mapping.file_backed(0x1200, 8, PROGRAM_READ).unwrap());
        assert!(matches!(
            mapping.readable_file_range(0x1200, 8),
            Err(MappingError::NotFileBacked)
        ));
    }

    #[test]
    fn later_readonly_load_overrides_writable_page_permissions() {
        let segments = [
            Segment::load(0x1000, 0x400, 0x400, PROGRAM_READ | PROGRAM_WRITE).unwrap(),
            Segment::load(0x1800, 0x100, 0x100, PROGRAM_READ).unwrap(),
            Segment::load(0x3000, 0x100, 0x100, PROGRAM_READ).unwrap(),
        ];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        assert!(!mapping.definitely_writable(0x1200, 8).unwrap());
    }

    #[test]
    fn later_writable_load_preserves_writability_over_readonly_pages() {
        let segments = [
            Segment::load(0x1000, 0x400, 0x400, PROGRAM_READ).unwrap(),
            Segment::load(0x1800, 0x100, 0x100, PROGRAM_READ | PROGRAM_WRITE).unwrap(),
            Segment::load(0x3000, 0x100, 0x100, PROGRAM_READ).unwrap(),
        ];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        assert!(mapping.definitely_writable(0x1800, 8).unwrap());
    }

    #[test]
    fn writable_span_cannot_cross_a_later_readonly_page_override() {
        let segments = [
            Segment::load(0x1000, 0x3000, 0x3000, PROGRAM_READ | PROGRAM_WRITE).unwrap(),
            Segment::load(0x2800, 0x100, 0x100, PROGRAM_READ).unwrap(),
            Segment::load(0x5000, 0x100, 0x100, PROGRAM_READ).unwrap(),
        ];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        assert!(mapping.definitely_writable(0x1800, 8).unwrap());
        assert!(!mapping.definitely_writable(0x1800, 0x1000).unwrap());
        assert!(mapping.definitely_writable(0x3800, 8).unwrap());
    }

    #[test]
    fn final_writable_load_restores_an_overridden_page_in_a_span() {
        let segments = [
            Segment::load(0x1000, 0x3000, 0x3000, PROGRAM_READ | PROGRAM_WRITE).unwrap(),
            Segment::load(0x2400, 0x100, 0x100, PROGRAM_READ).unwrap(),
            Segment::load(0x2800, 0x100, 0x100, PROGRAM_READ | PROGRAM_WRITE).unwrap(),
            Segment::load(0x5000, 0x100, 0x100, PROGRAM_READ).unwrap(),
        ];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        assert!(mapping.definitely_writable(0x1800, 0x2000).unwrap());
    }

    #[test]
    fn only_admitted_bitmap_exposes_atomic_retirement() {
        let word = AtomicU64::new(0);
        let address = (&word as *const AtomicU64) as u64;
        let segments = [Segment::load(
            address,
            WORD_BYTES,
            WORD_BYTES,
            PROGRAM_READ | PROGRAM_WRITE,
        )
        .unwrap()];
        let mapping = EffectiveMapping::new(0, 0x1000, &segments).unwrap();
        // SAFETY: the initialized atomic outlives the bitmap, and all accesses
        // to its storage are atomic.
        let bitmap = unsafe { mapping.admit_bitmap(address, WORD_BYTES) }.unwrap();
        assert_eq!(bitmap.fetch_or(0, 1).unwrap(), 0);
        assert_eq!(bitmap.load_word(0).unwrap(), 1);
        assert_eq!(bitmap.fetch_or(1, 1), Err(MappingError::OutOfBounds));
    }

    #[test]
    fn mapping_rejects_invalid_page_size() {
        let segments = [Segment::load(0x1000, 8, 8, PROGRAM_READ).unwrap()];
        assert!(matches!(
            EffectiveMapping::new(0, 0, &segments),
            Err(MappingError::InvalidPageSize)
        ));
        assert!(matches!(
            EffectiveMapping::new(0, 3000, &segments),
            Err(MappingError::InvalidPageSize)
        ));
    }
}
