//! GNU Linux snapshot admission. Keep every borrow and bitmap capability
//! inside one loader callback. Only the scalar classification escapes.
//! Payload-tail links are never read here; link publication owns them.

use jai_runtime_abi::mapping::{
    AdmittedBitmap, EffectiveMapping, MappingError, PROGRAM_READ, PROGRAM_WRITE, Segment,
    SegmentSource,
};
use jai_runtime_abi::snapshot::{
    FormatError, ImmutableNote, Notes, ranges_overlap, row_streams_overlap,
};

use crate::allocator_failure::Refusal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Classification {
    OutsideImages,
    Live { extent: usize },
    Refused(Refusal),
}

#[derive(Clone, Copy)]
pub(crate) enum Action {
    Inspect,
    Retire { expected_extent: Option<usize> },
}

struct ProgramHeaders<'a> {
    headers: &'a [libc::Elf64_Phdr],
}

impl SegmentSource for ProgramHeaders<'_> {
    fn len(&self) -> usize {
        self.headers.len()
    }

    fn segment(&self, index: usize) -> Result<Option<Segment>, MappingError> {
        let Some(header) = self.headers.get(index) else {
            return Ok(None);
        };
        match header.p_type {
            libc::PT_LOAD => Segment::load(
                header.p_vaddr,
                header.p_filesz,
                header.p_memsz,
                header.p_flags,
            )
            .map(Some),
            libc::PT_GNU_RELRO => Segment::gnu_relro(header.p_vaddr, header.p_memsz).map(Some),
            _ => Ok(None),
        }
    }
}

/// An immutable record and its resolved image-relative references. Neither
/// the payload nor the bitmap is borrowed merely by resolving its address.
struct Record<'m> {
    note: ImmutableNote<'m>,
    payload: u64,
    bitmap: u64,
}

fn visit_notes<'m, 's, S, F>(
    mapping: &'m EffectiveMapping<'s, S>,
    load_bias: u64,
    headers: &[libc::Elf64_Phdr],
    mut visit: F,
) -> Result<(), FormatError>
where
    S: SegmentSource + ?Sized,
    F: FnMut(Record<'m>) -> Result<(), FormatError>,
{
    for header in headers
        .iter()
        .filter(|header| header.p_type == libc::PT_NOTE)
    {
        if header.p_filesz > header.p_memsz {
            return Err(FormatError::Extent);
        }
        let start = load_bias
            .checked_add(header.p_vaddr)
            .ok_or(FormatError::Overflow)?;
        // SAFETY: callers retain the loader mapping (or owned test arena) for
        // this walk. EffectiveMapping admits only immutable note ranges.
        let mut notes = unsafe { Notes::new(mapping, start, header.p_filesz) }?;
        for note in &mut notes {
            let note = note?;
            visit(Record {
                payload: note.payload_address()?,
                bitmap: note.retirement_address()?,
                note,
            })?;
        }
    }
    Ok(())
}

fn admit_bitmap<'m, 's, S: SegmentSource + ?Sized>(
    mapping: &'m EffectiveMapping<'s, S>,
    address: u64,
    bytes: u64,
) -> Result<AdmittedBitmap<'m>, FormatError> {
    #[cfg(test)]
    tests::BITMAP_ADMISSIONS.update(|n| n + 1);
    // SAFETY: callers retain the loader mapping (or initialized test arena).
    // Admitted bitmap words are accessed only atomically while it is retained.
    unsafe { mapping.admit_bitmap(address, bytes) }.map_err(|error| match error {
        MappingError::NotDefinitelyWritable
        | MappingError::MisalignedBitmap
        | MappingError::OutOfBounds => FormatError::Retirement,
        other => FormatError::Mapping(other),
    })
}

impl Record<'_> {
    /// A valid fragment index occurs exactly once. Check every other record,
    /// even when its payload does not contain the queried pointer.
    fn validate_peers<S: SegmentSource + ?Sized>(
        &self,
        mapping: &EffectiveMapping<'_, S>,
        load_bias: u64,
        headers: &[libc::Elf64_Phdr],
    ) -> Result<(), FormatError> {
        let note = &self.note;
        let note_descriptor = note.descriptor();
        let requirement = note_descriptor.requirement();
        let physical_bytes = requirement.physical_bytes;
        let payload = self.payload;
        let note_bitmap = self.bitmap;
        let bitmap_bytes = note_descriptor.retirement_bytes();
        let note_address = note.address();
        let note_bytes = note_descriptor.note_bytes();
        let mut same_fragment = 0u32;
        visit_notes(mapping, load_bias, headers, |record| {
            let other = &record.note;
            let other_payload = record.payload;
            let other_bitmap = record.bitmap;
            if other.address() == note_address {
                // The same immutable note can be presented by two headers.
                // Count both occurrences without readmitting their bitmap.
                same_fragment = same_fragment.checked_add(1).ok_or(FormatError::Overflow)?;
                return Ok(());
            }
            let other_descriptor = other.descriptor();
            let other_bitmap_bytes = other_descriptor.retirement_bytes();
            let _other_admitted_bitmap = admit_bitmap(mapping, other_bitmap, other_bitmap_bytes)?;
            let other_note_address = other.address();
            let other_note_bytes = other_descriptor.note_bytes();
            if other_payload != payload
                && ranges_overlap(
                    payload,
                    physical_bytes,
                    other_payload,
                    other_descriptor.physical_bytes(),
                )?
            {
                return Err(FormatError::Extent);
            }
            if ranges_overlap(
                note_bitmap,
                bitmap_bytes,
                other_note_address,
                other_note_bytes,
            )? || ranges_overlap(
                note_bitmap,
                bitmap_bytes,
                other_payload,
                other_descriptor.physical_bytes(),
            )? || ranges_overlap(note_bitmap, bitmap_bytes, other_bitmap, other_bitmap_bytes)?
                || ranges_overlap(other_bitmap, other_bitmap_bytes, note_address, note_bytes)?
                || ranges_overlap(other_bitmap, other_bitmap_bytes, payload, physical_bytes)?
                || ranges_overlap(
                    other_payload,
                    other_descriptor.physical_bytes(),
                    note_address,
                    note_bytes,
                )?
                || ranges_overlap(
                    other_note_address,
                    other_note_bytes,
                    payload,
                    physical_bytes,
                )?
            {
                return Err(FormatError::Retirement);
            }
            if other_payload == payload {
                if other_descriptor.requirement() != requirement {
                    return Err(FormatError::Fragment);
                }
                if other_descriptor.fragment_index() == note_descriptor.fragment_index() {
                    same_fragment = same_fragment.checked_add(1).ok_or(FormatError::Overflow)?;
                } else if note_descriptor.fragment_index() < other_descriptor.fragment_index()
                    && row_streams_overlap(note.rows(), other.rows())?
                {
                    return Err(FormatError::Extent);
                }
            }
            Ok(())
        })?;
        if same_fragment != 1 {
            return Err(FormatError::Fragment);
        }
        Ok(())
    }
}

fn classify_image<S: SegmentSource + ?Sized>(
    mapping: &EffectiveMapping<'_, S>,
    load_bias: u64,
    headers: &[libc::Elf64_Phdr],
    pointer: u64,
    action: Action,
) -> Result<Classification, FormatError> {
    let mut candidate: Option<Record<'_>> = None;
    // Count all RJAI records, not just matching payloads. A fragment count of
    // one does not rule out conflicting records elsewhere in this image.
    let mut records = 0u32;
    visit_notes(mapping, load_bias, headers, |record| {
        records = records.saturating_add(1);
        let end = record
            .payload
            .checked_add(record.note.descriptor().physical_bytes())
            .ok_or(FormatError::Overflow)?;
        if (record.payload..end).contains(&pointer) {
            if candidate
                .as_ref()
                .is_some_and(|existing| existing.payload != record.payload)
            {
                return Err(FormatError::Extent);
            }
            candidate = Some(record);
        }
        Ok(())
    })?;
    let Some(candidate) = candidate else {
        return Ok(Classification::Refused(Refusal::ImageStorageNotOwned));
    };
    let offset = pointer - candidate.payload;
    let payload = candidate.payload;
    let requirement = candidate.note.descriptor().requirement();
    let physical_bytes = requirement.physical_bytes;
    if !mapping
        .file_backed(payload, physical_bytes, PROGRAM_READ | PROGRAM_WRITE)
        .map_err(FormatError::Mapping)?
    {
        return Err(FormatError::Extent);
    }
    let mut record_count = 0u32;
    let mut selected = None;
    let mut result = if offset < requirement.logical_bytes {
        Classification::Refused(Refusal::ImageStorageNotOwned)
    } else {
        Classification::Refused(Refusal::InteriorOrPadding)
    };

    let mut validate = |record: &Record<'_>| {
        let note = &record.note;
        let note_descriptor = note.descriptor();
        let note_bitmap = record.bitmap;
        let bitmap_bytes = note_descriptor.retirement_bytes();
        let bitmap = admit_bitmap(mapping, note_bitmap, bitmap_bytes)?;
        let note_address = note.address();
        let note_bytes = note_descriptor.note_bytes();
        if ranges_overlap(
            payload,
            note_descriptor.physical_bytes(),
            note_address,
            note_bytes,
        )? || ranges_overlap(
            payload,
            note_descriptor.physical_bytes(),
            note_bitmap,
            bitmap_bytes,
        )? || ranges_overlap(note_bitmap, bitmap_bytes, note_address, note_bytes)?
        {
            return Err(FormatError::Retirement);
        }
        if note_descriptor.requirement() != requirement {
            return Err(FormatError::Fragment);
        }
        record_count = record_count.checked_add(1).ok_or(FormatError::Overflow)?;

        if let Some((index, row)) = note.row_containing(offset)? {
            result = Classification::Refused(Refusal::InteriorOrPadding);
            if offset == row.offset() {
                if selected.is_some() {
                    return Err(FormatError::Extent);
                }
                selected = Some((bitmap, index, row.extent() as usize));
            }
        }

        Ok(())
    };
    if records == 1 {
        validate(&candidate)?;
    } else {
        visit_notes(mapping, load_bias, headers, |record| {
            if record.payload == payload {
                validate(&record)?;
                record.validate_peers(mapping, load_bias, headers)?;
            }
            Ok(())
        })?;
    }
    if record_count != requirement.fragment_count {
        return Err(FormatError::Fragment);
    }
    // Defer all retirement state access until the entire group is valid.
    if let Some((bitmap, row_index, extent)) = selected {
        let word_index = (row_index / 64) as usize;
        let mask = 1u64 << (row_index % 64);
        if bitmap.load_word(word_index).map_err(FormatError::Mapping)? & mask != 0 {
            return Ok(Classification::Refused(Refusal::RetiredAllocation));
        }
        if let Action::Retire { expected_extent } = action {
            if expected_extent.is_some_and(|expected| expected != extent) {
                return Ok(Classification::Refused(Refusal::ResizeCommitRefused));
            }
            if bitmap
                .fetch_or(word_index, mask)
                .map_err(FormatError::Mapping)?
                & mask
                != 0
            {
                return Ok(Classification::Refused(Refusal::RetiredAllocation));
            }
        }
        return Ok(Classification::Live { extent });
    }
    Ok(result)
}

/// Inspect one image while the loader holds its program-header view live.
///
/// # Safety
///
/// The loader must provide a valid `dl_phdr_info` and live program-header
/// array for the callback. `data` must point to the exclusively borrowed
/// `Request` passed to `dl_iterate_phdr`.
unsafe extern "C" fn callback(
    info: *mut libc::dl_phdr_info,
    _: usize,
    data: *mut libc::c_void,
) -> libc::c_int {
    // SAFETY: the loader supplies `info` for this callback invocation.
    let info = unsafe { &*info };
    // SAFETY: `classify` passes its exclusively borrowed request to the
    // synchronous loader traversal and does not access it during the call.
    let request = unsafe { &mut *data.cast::<Request>() };
    // `from_raw_parts` requires a non-null pointer even for an empty slice, and
    // an object without program headers cannot contain the queried address.
    if info.dlpi_phdr.is_null() || info.dlpi_phnum == 0 {
        return 0;
    }
    // SAFETY: the loader owns this non-null array of `dlpi_phnum` initialized
    // headers and keeps it live for the callback.
    let headers = unsafe { core::slice::from_raw_parts(info.dlpi_phdr, info.dlpi_phnum as usize) };
    let source = ProgramHeaders { headers };
    let load_bias = info.dlpi_addr;
    let mapping = match EffectiveMapping::new(load_bias, request.page_size, &source) {
        Ok(mapping) => mapping,
        Err(error) => {
            request.result =
                Classification::Refused(Refusal::MalformedDirectory(FormatError::Mapping(error)));
            return 1;
        },
    };
    match mapping.contains(request.pointer as u64, 1) {
        Ok(false) => return 0,
        Err(error) => {
            request.result =
                Classification::Refused(Refusal::MalformedDirectory(FormatError::Mapping(error)));
            return 1;
        },
        Ok(true) => {},
    }
    request.result = classify_image(
        &mapping,
        load_bias,
        headers,
        request.pointer as u64,
        request.action,
    )
    .unwrap_or_else(|error| Classification::Refused(Refusal::MalformedDirectory(error)));
    1
}

struct Request {
    pointer: usize,
    action: Action,
    page_size: u64,
    result: Classification,
}

pub(crate) fn runtime_page_size() -> Result<u64, MappingError> {
    // SAFETY: `_SC_PAGESIZE` is a valid sysconf query with no pointer arguments.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if size <= 0 {
        return Err(MappingError::InvalidPageSize);
    }
    let size = u64::try_from(size).map_err(|_| MappingError::InvalidPageSize)?;
    if !size.is_power_of_two() {
        return Err(MappingError::InvalidPageSize);
    }
    Ok(size)
}

pub(crate) fn classify(pointer: *mut u8, action: Action, page_size: u64) -> Classification {
    let mut request = Request {
        pointer: pointer as usize,
        action,
        page_size,
        result: Classification::OutsideImages,
    };
    // SAFETY: traversal is synchronous; the callback's request pointer remains
    // live and exclusively borrowed until `dl_iterate_phdr` returns.
    unsafe { libc::dl_iterate_phdr(Some(callback), (&mut request as *mut Request).cast()) };
    request.result
}

#[cfg(test)]
mod tests {
    use std::cell::UnsafeCell;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
    use std::vec::Vec;

    use jai_runtime_abi::mapping::{PROGRAM_READ, PROGRAM_WRITE};
    use jai_runtime_abi::snapshot::{self as format, DescriptorBuilder, Row};

    use super::*;

    std::thread_local!(pub(super) static BITMAP_ADMISSIONS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) });

    const PAGE: usize = 4096;
    const TEST_ARENA_PAGES: usize = 64;

    #[repr(C, align(4096))]
    struct TestArena([u8; TEST_ARENA_PAGES * PAGE]);

    #[derive(Clone)]
    struct FragmentSpec {
        payload_offset: u64,
        bitmap_slot: usize,
        fragment_index: u32,
        fragment_count: u32,
        fingerprint: [u8; 32],
        rows: Vec<(u64, u64)>,
        relro_bitmap: bool,
    }

    struct Fixture {
        _arena: Box<UnsafeCell<TestArena>>,
        headers: Vec<libc::Elf64_Phdr>,
        payload: u64,
        bitmaps: Vec<u64>,
    }

    impl Fixture {
        fn retirement_word(&self, index: usize) -> u64 {
            // SAFETY: the arena owns initialized, aligned bitmap words, and
            // every access to those words after construction is atomic.
            unsafe { &*(self.bitmaps[index] as *const AtomicU64) }.load(Ordering::Acquire)
        }
    }

    fn phdr(
        kind: u32,
        address: u64,
        file_bytes: u64,
        memory_bytes: u64,
        flags: u32,
    ) -> libc::Elf64_Phdr {
        libc::Elf64_Phdr {
            p_type: kind,
            p_flags: flags,
            p_offset: 0,
            p_vaddr: address,
            p_paddr: address,
            p_filesz: file_bytes,
            p_memsz: memory_bytes,
            p_align: PAGE as u64,
        }
    }

    fn align_page(bytes: u64) -> u64 {
        (bytes + PAGE as u64 - 1) & !(PAGE as u64 - 1)
    }

    fn set_word(bytes: &mut [u8], offset: usize, value: i64) {
        bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
    }

    fn fixture(
        logical_bytes: u64,
        fragments: Vec<FragmentSpec>,
        tail_override: Option<i64>,
    ) -> Fixture {
        let mut storage = Box::new(UnsafeCell::new(TestArena([0; TEST_ARENA_PAGES * PAGE])));
        let arena = storage.get_mut();
        let base = arena.0.as_mut_ptr() as u64;
        let tail_offset = logical_bytes.checked_add(7).unwrap() & !7;
        let mut payload_end = 0u64;
        let mut max_bitmap_slot = 0usize;
        for fragment in &fragments {
            let physical_bytes = tail_offset + u64::from(fragment.fragment_count) * 8;
            payload_end = payload_end.max(fragment.payload_offset + physical_bytes);
            max_bitmap_slot = max_bitmap_slot.max(fragment.bitmap_slot);
        }
        if fragments.is_empty() {
            payload_end = logical_bytes;
        }
        let payload_pages = align_page(payload_end.max(1)) / PAGE as u64;
        let bitmap_page = payload_pages + 1;
        let bitmap_pages = if fragments.is_empty() {
            0
        } else {
            (max_bitmap_slot + 1) as u64
        };
        let note_page = bitmap_page + bitmap_pages + 1;
        let note_address = base + note_page * PAGE as u64;
        let mut note_bytes = Vec::new();
        let mut bitmap_addresses = Vec::new();

        for fragment in &fragments {
            let row_count = fragment.rows.len() as u32;
            let descriptor = DescriptorBuilder::new(
                fragment.fragment_index,
                fragment.fragment_count,
                row_count,
                fragment.fingerprint,
                logical_bytes,
                tail_offset + u64::from(fragment.fragment_count) * 8,
                format::retirement_bytes(row_count),
            )
            .build()
            .unwrap();
            let record_offset = note_bytes.len();
            note_bytes.extend_from_slice(&format::note_header(row_count).unwrap());
            note_bytes.extend_from_slice(&descriptor.encode());
            for (offset, extent) in &fragment.rows {
                note_bytes.extend_from_slice(
                    &Row::new(*offset, *extent, logical_bytes).unwrap().encode(),
                );
            }
            let record_address = note_address + record_offset as u64;
            let payload_address = base + fragment.payload_offset;
            let bitmap_address =
                base + bitmap_page * PAGE as u64 + fragment.bitmap_slot as u64 * PAGE as u64;
            let payload_field =
                record_address + (format::NOTE_HEADER_BYTES + format::PAYLOAD_REL_OFFSET) as u64;
            let bitmap_field =
                record_address + (format::NOTE_HEADER_BYTES + format::RETIREMENT_REL_OFFSET) as u64;
            let payload_relative =
                format::relative_reference(payload_field, payload_address).unwrap();
            let bitmap_relative = format::relative_reference(bitmap_field, bitmap_address).unwrap();
            let descriptor_start = record_offset + format::NOTE_HEADER_BYTES;
            set_word(
                &mut note_bytes,
                descriptor_start + format::PAYLOAD_REL_OFFSET,
                payload_relative,
            );
            set_word(
                &mut note_bytes,
                descriptor_start + format::RETIREMENT_REL_OFFSET,
                bitmap_relative,
            );
            let retention_word =
                fragment.payload_offset + tail_offset + u64::from(fragment.fragment_index) * 8;
            let tail_relative =
                format::relative_reference(base + retention_word, record_address).unwrap();
            let tail_value = tail_override.unwrap_or(tail_relative);
            set_word(&mut arena.0, retention_word as usize, tail_value);
            bitmap_addresses.push(if fragment.relro_bitmap {
                bitmap_address | (1 << 63)
            } else {
                bitmap_address
            });
        }
        let note_pages = align_page(note_bytes.len() as u64) / PAGE as u64;
        let note_load_pages = note_pages.max(1);
        let note_memory_offset = (note_page * PAGE as u64) as usize;
        arena.0[note_memory_offset..note_memory_offset + note_bytes.len()]
            .copy_from_slice(&note_bytes);

        let mut headers = Vec::new();
        if payload_end != 0 {
            let payload_load_bytes = align_page(payload_end);
            headers.push(phdr(
                libc::PT_LOAD,
                base,
                payload_load_bytes,
                payload_load_bytes,
                PROGRAM_READ | PROGRAM_WRITE,
            ));
        }
        for bitmap in &bitmap_addresses {
            let relro = bitmap & (1 << 63) != 0;
            let address = bitmap & !(1 << 63);
            headers.push(phdr(
                libc::PT_LOAD,
                address,
                0,
                PAGE as u64,
                PROGRAM_READ | PROGRAM_WRITE,
            ));
            if relro {
                headers.push(phdr(libc::PT_GNU_RELRO, address, 0, PAGE as u64, 0));
            }
        }
        if !note_bytes.is_empty() {
            headers.push(phdr(
                libc::PT_LOAD,
                note_address,
                note_load_pages * PAGE as u64,
                note_load_pages * PAGE as u64,
                PROGRAM_READ,
            ));
            headers.push(phdr(
                libc::PT_NOTE,
                note_address,
                note_bytes.len() as u64,
                note_load_pages * PAGE as u64,
                PROGRAM_READ,
            ));
        }
        Fixture {
            _arena: storage,
            headers,
            payload: base,
            bitmaps: bitmap_addresses
                .iter()
                .map(|address| address & !(1 << 63))
                .collect(),
        }
    }

    fn classify_fixture(
        fixture: &Fixture,
        pointer: u64,
        action: Action,
    ) -> Result<Classification, FormatError> {
        let source = ProgramHeaders {
            headers: &fixture.headers,
        };
        let mapping =
            EffectiveMapping::new(0, PAGE as u64, &source).map_err(FormatError::Mapping)?;
        classify_image(&mapping, 0, &fixture.headers, pointer, action)
    }

    fn fragment(
        index: u32,
        count: u32,
        bitmap_slot: usize,
        fingerprint: [u8; 32],
        rows: &[(u64, u64)],
    ) -> FragmentSpec {
        FragmentSpec {
            payload_offset: 0,
            bitmap_slot,
            fragment_index: index,
            fragment_count: count,
            fingerprint,
            rows: rows.to_vec(),
            relro_bitmap: false,
        }
    }

    #[test]
    fn payload_tail_corruption_does_not_change_query_free_or_resize_commit() {
        let one = vec![fragment(0, 1, 0, [1; 32], &[(0, 8)])];
        for action in [
            Action::Inspect,
            Action::Retire {
                expected_extent: None,
            },
            Action::Retire {
                expected_extent: Some(8),
            },
        ] {
            let ordinary = fixture(13, one.clone(), None);
            let corrupt = fixture(13, one.clone(), Some(i64::MIN));
            assert_eq!(
                classify_fixture(&ordinary, ordinary.payload, action).unwrap(),
                classify_fixture(&corrupt, corrupt.payload, action).unwrap()
            );
        }

        let concurrent = fixture(13, one, None);
        let tail = (concurrent.payload + 16) as usize;
        let source = ProgramHeaders {
            headers: &concurrent.headers,
        };
        let mapping = EffectiveMapping::new(0, PAGE as u64, &source).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                // SAFETY: the page-aligned fixture owns initialized bytes at
                // this aligned tail word in UnsafeCell; during the scoped
                // thread's lifetime this word is accessed only atomically.
                let word = unsafe { &*(tail as *const AtomicI64) };
                for value in 0..10_000 {
                    word.store(value, Ordering::Relaxed);
                }
            });
            for _ in 0..100 {
                assert_eq!(
                    classify_image(
                        &mapping,
                        0,
                        &concurrent.headers,
                        concurrent.payload,
                        Action::Inspect,
                    )
                    .unwrap(),
                    Classification::Live { extent: 8 }
                );
            }
        });
    }

    #[test]
    fn distinct_rows_retire_independently_and_double_release_refuses() {
        let rows = [(0, 4), (8, 4)];
        let image = fixture(16, vec![fragment(0, 1, 0, [2; 32], &rows)], None);
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Retire {
                expected_extent: None
            })
            .unwrap(),
            Classification::Live { extent: 4 }
        );
        assert_eq!(
            classify_fixture(&image, image.payload + 8, Action::Retire {
                expected_extent: None
            })
            .unwrap(),
            Classification::Live { extent: 4 }
        );
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Retire {
                expected_extent: None
            })
            .unwrap(),
            Classification::Refused(Refusal::RetiredAllocation)
        );
    }

    #[test]
    fn concurrent_retirement_of_one_allocation_has_exactly_one_winner() {
        let image = fixture(16, vec![fragment(0, 1, 0, [18; 32], &[(0, 8)])], None);
        let headers = &image.headers;
        let payload = image.payload;
        let source = ProgramHeaders { headers };
        let mapping = EffectiveMapping::new(0, PAGE as u64, &source).unwrap();
        let start = Barrier::new(8);
        let results = std::thread::scope(|scope| {
            let handles = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        classify_image(&mapping, 0, headers, payload, Action::Retire {
                            expected_extent: None,
                        })
                        .unwrap()
                    })
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(
            results
                .iter()
                .filter(|result| **result == Classification::Live { extent: 8 })
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| {
                    **result == Classification::Refused(Refusal::RetiredAllocation)
                })
                .count(),
            7
        );
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Inspect).unwrap(),
            Classification::Refused(Refusal::RetiredAllocation)
        );
    }

    #[test]
    fn concurrent_retirement_preserves_distinct_rows_in_one_bitmap_word() {
        let rows = (0..8).map(|index| (index * 8, 8)).collect::<Vec<_>>();
        let image = fixture(64, vec![fragment(0, 1, 0, [19; 32], &rows)], None);
        let headers = &image.headers;
        let payload = image.payload;
        let source = ProgramHeaders { headers };
        let mapping = EffectiveMapping::new(0, PAGE as u64, &source).unwrap();
        let start = Barrier::new(8);
        std::thread::scope(|scope| {
            let handles = rows
                .iter()
                .map(|(offset, _)| {
                    let mapping = &mapping;
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        assert_eq!(
                            classify_image(mapping, 0, headers, payload + offset, Action::Retire {
                                expected_extent: Some(8),
                            },)
                            .unwrap(),
                            Classification::Live { extent: 8 }
                        );
                    })
                })
                .collect::<Vec<_>>();
            for handle in handles {
                handle.join().unwrap();
            }
        });
        for (offset, _) in rows {
            assert_eq!(
                classify_fixture(&image, image.payload + offset, Action::Inspect).unwrap(),
                Classification::Refused(Refusal::RetiredAllocation)
            );
        }
    }

    #[test]
    fn zero_record_image_refuses_query_ownership() {
        let image = fixture(13, Vec::new(), None);
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Inspect).unwrap(),
            Classification::Refused(Refusal::ImageStorageNotOwned)
        );
    }

    #[test]
    fn two_headers_for_the_same_record_refuse_retirement() {
        let mut image = fixture(13, vec![fragment(0, 1, 0, [1; 32], &[(0, 8)])], None);
        let note = *image
            .headers
            .iter()
            .find(|h| h.p_type == libc::PT_NOTE)
            .unwrap();
        image.headers.push(note);
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Retire {
                expected_extent: None
            }),
            Err(FormatError::Fragment)
        );
        assert_eq!(image.retirement_word(0), 0);
    }

    #[test]
    fn surviving_groups_reject_duplicate_inconsistent_partial_and_overlapping_records() {
        let duplicate = fixture(
            32,
            vec![
                fragment(0, 2, 0, [3; 32], &[(0, 8)]),
                fragment(0, 2, 1, [3; 32], &[(16, 8)]),
            ],
            None,
        );
        assert_eq!(
            classify_fixture(&duplicate, duplicate.payload, Action::Inspect),
            Err(FormatError::Fragment)
        );

        let inconsistent = fixture(
            32,
            vec![
                fragment(0, 2, 0, [4; 32], &[(0, 8)]),
                fragment(1, 2, 1, [5; 32], &[(16, 8)]),
            ],
            None,
        );
        assert_eq!(
            classify_fixture(&inconsistent, inconsistent.payload, Action::Inspect),
            Err(FormatError::Fragment)
        );

        let partial = fixture(32, vec![fragment(0, 2, 0, [6; 32], &[(0, 8)])], None);
        assert_eq!(
            classify_fixture(&partial, partial.payload, Action::Inspect),
            Err(FormatError::Fragment)
        );

        let overlapping_rows = fixture(
            32,
            vec![
                fragment(0, 2, 0, [7; 32], &[(0, 4), (4, 4), (8, 4)]),
                fragment(1, 2, 1, [7; 32], &[(9, 3)]),
            ],
            None,
        );
        assert_eq!(
            classify_fixture(&overlapping_rows, overlapping_rows.payload, Action::Inspect),
            Err(FormatError::Extent)
        );

        let overlapping_bitmaps = fixture(
            32,
            vec![
                fragment(0, 2, 0, [8; 32], &[(0, 8)]),
                fragment(1, 2, 0, [8; 32], &[(16, 8)]),
            ],
            None,
        );
        assert_eq!(
            classify_fixture(
                &overlapping_bitmaps,
                overlapping_bitmaps.payload,
                Action::Inspect
            ),
            Err(FormatError::Retirement)
        );
    }

    #[test]
    fn overlapping_payload_backings_are_rejected() {
        let mut second = fragment(0, 1, 1, [12; 32], &[(0, 8)]);
        second.payload_offset = 8;
        let image = fixture(
            13,
            vec![fragment(0, 1, 0, [11; 32], &[(0, 8)]), second],
            None,
        );
        assert_eq!(
            classify_fixture(&image, image.payload + 8, Action::Inspect),
            Err(FormatError::Extent)
        );
        // Only the first backing contains the query. The other still conflicts.
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Retire {
                expected_extent: None
            }),
            Err(FormatError::Extent)
        );
        assert_eq!(image.retirement_word(0), 0);
    }

    #[test]
    fn inaccessible_load_override_refuses_before_reading_notes() {
        let mut image = fixture(13, vec![fragment(0, 1, 0, [21; 32], &[(0, 8)])], None);
        let note = image
            .headers
            .iter()
            .find(|header| header.p_type == libc::PT_NOTE)
            .unwrap()
            .p_vaddr;
        image
            .headers
            .push(phdr(libc::PT_LOAD, note + 0x800, 0x100, 0x100, 0));
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Inspect),
            Err(FormatError::Mapping(MappingError::NotFileBacked))
        );
        assert_eq!(image.retirement_word(0), 0);
    }

    #[test]
    fn readonly_load_override_refuses_before_retirement_access() {
        let mut image = fixture(13, vec![fragment(0, 1, 0, [20; 32], &[(0, 8)])], None);
        let bitmap = image.bitmaps[0];
        let after_bitmap = image
            .headers
            .iter()
            .position(|header| header.p_type == libc::PT_LOAD && header.p_vaddr == bitmap)
            .unwrap()
            + 1;
        image.headers.insert(
            after_bitmap,
            phdr(libc::PT_LOAD, bitmap + 0x800, 0x100, 0x100, PROGRAM_READ),
        );
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Retire {
                expected_extent: None,
            },),
            Err(FormatError::Retirement)
        );
        assert_eq!(image.retirement_word(0), 0);
    }

    #[test]
    fn relro_bitmap_refuses_before_retirement_access() {
        let mut spec = fragment(0, 1, 0, [9; 32], &[(0, 8)]);
        spec.relro_bitmap = true;
        let image = fixture(13, vec![spec], None);
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Retire {
                expected_extent: None
            }),
            Err(FormatError::Retirement)
        );
        assert_eq!(image.retirement_word(0), 0);
    }

    #[test]
    fn interleaved_fragments_can_touch_at_their_boundaries() {
        let left = [(0, 4), (4, 4), (8, 4), (12, 4), (24, 4)];
        let right = [(16, 8), (28, 4)];
        let image = fixture(
            32,
            vec![
                fragment(0, 2, 0, [3; 32], &left),
                fragment(1, 2, 1, [3; 32], &right),
            ],
            None,
        );
        assert_eq!(
            classify_fixture(&image, image.payload + 16, Action::Inspect).unwrap(),
            Classification::Live { extent: 8 }
        );
    }

    #[test]
    fn one_record_admits_its_bitmap_once_per_operation() {
        let rows: Vec<_> = (0..65).map(|offset| (offset, 1)).collect();
        let image = fixture(65, vec![fragment(0, 1, 0, [4; 32], &rows)], None);
        // Row 64 and row zero use the same bit in different words.
        for action in [Action::Inspect, Action::Retire {
            expected_extent: Some(1),
        }] {
            BITMAP_ADMISSIONS.set(0);
            assert_eq!(
                classify_fixture(&image, image.payload + 64, action),
                Ok(Classification::Live { extent: 1 })
            );
            assert_eq!(BITMAP_ADMISSIONS.get(), 1);
        }
        assert_eq!(image.retirement_word(0), 0);
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Inspect),
            Ok(Classification::Live { extent: 1 })
        );
        assert_eq!(
            classify_fixture(&image, image.payload + 64, Action::Inspect),
            Ok(Classification::Refused(Refusal::RetiredAllocation))
        );
    }

    #[test]
    fn matching_a_row_does_not_skip_the_rest_of_the_fragment() {
        let rows = [(0, 4), (8, 8), (12, 4)];
        let image = fixture(16, vec![fragment(0, 1, 0, [4; 32], &rows)], None);
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Retire {
                expected_extent: None
            }),
            Err(FormatError::Extent)
        );
        assert_eq!(image.retirement_word(0), 0);
    }

    #[test]
    fn resize_commit_refusal_preserves_bitmap_and_cause() {
        let image = fixture(13, vec![fragment(0, 1, 0, [17; 32], &[(0, 8)])], None);
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Retire {
                expected_extent: Some(7),
            }),
            Ok(Classification::Refused(Refusal::ResizeCommitRefused))
        );
        assert_eq!(
            classify_fixture(&image, image.payload, Action::Inspect).unwrap(),
            Classification::Live { extent: 8 }
        );
        assert_eq!(image.retirement_word(0), 0);
    }
}
