use std::ops::Range;

use jai_memory::{InitializationState, Representation};

use crate::machine::decode::{Kind, Slot};
use crate::machine::memory::{StorageReference, representation_fault as failure};
use crate::machine::{Fault, ReferenceInterpretation};

/// A borrowed byte lane with no metadata to transport. Unknown bytes (including
/// padding), native-origin bytes and even partial references take the rich path.
pub(super) fn plain_bytes(
    value: &Representation<ReferenceInterpretation>,
    range: Range<usize>,
) -> Result<Option<&[u8]>, Fault> {
    value.plain_bytes(range).map_err(failure)
}

type Store = jai_memory::WordStore<ReferenceInterpretation>;

/// Only frames that leave the shared bump need their own store. Depth, not
/// base, identifies a frame: consecutive empty frames can share a base.
struct Materialized {
    depth: usize,
    store: Store,
}

/// The slot image of each frame has exactly one owner. Ordinary frames each
/// have their own sparse metadata. Compact calls use successive ranges on
/// a shared bump until the first operation that can introduce rich facts.
#[derive(Default)]
pub(in crate::machine) struct FrameSlots {
    depth: usize,
    /// Logical end across both compact and separately owned slots.
    end: usize,
    materialized: Vec<Materialized>,
    compact: Store,
    spare: Vec<Store>,
}

impl FrameSlots {
    pub(super) fn enter(&mut self, size: usize, materialized: bool) -> Result<usize, Fault> {
        let base = self.end;
        let end = base
            .checked_add(size)
            .ok_or_else(|| Fault::new("compile-time slot area overflow"))?;
        let depth = self.depth + 1;
        if materialized {
            let mut store = self.spare.pop().unwrap_or_default();
            store
                .append(size, crate::machine::bytecode::register_extent(size))
                .map_err(failure)?;
            self.materialized.push(Materialized { depth, store });
        } else {
            self.compact.append(size, true).map_err(failure)?;
        }
        self.depth = depth;
        self.end = end;
        Ok(base)
    }

    pub(super) fn is_materialized(&self) -> bool {
        self.materialized
            .last()
            .is_some_and(|frame| frame.depth == self.depth)
    }

    pub(super) fn materialize(&mut self, size: usize) {
        if self.is_materialized() {
            return;
        }
        let mut store = self.spare.pop().unwrap_or_default();
        self.compact.pop_plain(size, Some(&mut store));
        self.materialized.push(Materialized {
            depth: self.depth,
            store,
        });
    }

    pub(super) fn leave(&mut self, size: usize) {
        if self.is_materialized() {
            let mut store = self.materialized.pop().expect("materialized frame").store;
            if self.spare.len() < 8 {
                store.clear();
                self.spare.push(store);
            }
        } else {
            self.compact.pop_plain(size, None);
        }
        self.depth -= 1;
        self.end -= size;
    }

    /// Transfer low lanes already admitted by CallDirect. The push may have
    /// grown the bump, so borrow the caller again using its current range.
    pub(super) fn pass_words(
        &mut self,
        source_size: usize,
        target_size: usize,
        arguments: &[(u16, u8)],
        parameters: &[(Slot, Kind)],
    ) {
        let target = (self.compact.len() - target_size) / 8;
        let mut caller = self
            .materialized
            .last_mut()
            .filter(|frame| frame.depth == self.depth - 1)
            .map(|frame| frame.store.window());
        let mut stack = self.compact.window();
        for (&(arg, len), &(slot, kind)) in arguments.iter().zip(parameters) {
            let i = usize::from(arg);
            let bits = match &mut caller {
                Some(caller) => caller.read_word(i, len),
                None => stack.read_word(target - source_size / 8 + i, len),
            }
            .expect("validated direct argument");
            stack.write_word(
                target + slot as usize / 8,
                crate::machine::bytecode::extend(kind, bits),
            );
        }
    }

    pub(super) fn pass_arguments(
        &mut self,
        arguments: &[(Slot, u32)],
        parameters: &[(Slot, Kind)],
    ) -> Result<(), Fault> {
        let (source, target) = match self.materialized.as_mut_slice() {
            [.., source, target]
                if target.depth == self.depth && source.depth == self.depth - 1 =>
            {
                (source, target)
            },
            _ => {
                return Err(Fault::new(
                    "ordinary calls require materialized caller and callee slots",
                ));
            },
        };
        let source = source.store.window();
        let mut target = SlotWindow::materialized(&mut target.store);
        for (&(slot, size), &(dst, kind)) in arguments.iter().zip(parameters) {
            let start = slot as usize;
            let range = start..start + size as usize;
            if size == kind.slot_size() && size == kind.size() {
                let destination = target.range(dst, size as usize)?;
                drop(
                    target
                        .storage
                        .destination(destination)
                        .map_err(failure)?
                        .replace_window(&source, range)
                        .map_err(failure)?,
                );
            } else if size == kind.size()
                && size <= 16
                && let Some(bytes) = source.plain_bytes(range.clone()).map_err(failure)?
            {
                target.put_plain(dst, kind, bytes)?;
            } else {
                target.put(dst, kind, &source.project(range).map_err(failure)?)?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn root(&self) -> Option<&Store> {
        self.materialized
            .first()
            .filter(|frame| frame.depth == 1)
            .map(|frame| &frame.store)
    }

    #[cfg(test)]
    pub(in crate::machine) fn materialized_depths(&self) -> impl Iterator<Item = usize> + '_ {
        self.materialized.iter().map(|frame| frame.depth)
    }

    pub(super) fn registers(&mut self, size: usize) -> SlotWindow<'_> {
        if let Some(frame) = self
            .materialized
            .last_mut()
            .filter(|frame| frame.depth == self.depth)
        {
            SlotWindow::materialized(&mut frame.store)
        } else {
            let end = self.compact.len();
            SlotWindow {
                range: end - size..end,
                storage: self.compact.window(),
                compact: true,
            }
        }
    }

    pub(in crate::machine) fn window(
        &mut self,
        range: Range<usize>,
    ) -> Result<SlotWindow<'_>, Fault> {
        let Some(Materialized { store: value, .. }) = self
            .materialized
            .last_mut()
            .filter(|frame| frame.depth == self.depth)
        else {
            return Err(Fault::new("no materialized slots for this frame"));
        };
        if range.end != self.end || range.end.checked_sub(range.start) != Some(value.len()) {
            return Err(Fault::new(
                "slot window does not belong to the active frame",
            ));
        }
        Ok(SlotWindow::materialized(value))
    }
}

pub(in crate::machine) struct SlotWindow<'a> {
    storage: jai_memory::WordWindow<'a, ReferenceInterpretation>,
    range: Range<usize>,
    pub(in crate::machine) compact: bool,
}

pub(in crate::machine) struct PreparedSlotWrite {
    range: Range<usize>,
    value: Representation<ReferenceInterpretation>,
}

pub(in crate::machine) struct PreparedSlotCommit<'a> {
    edit: jai_memory::PreparedRepresentationEdit<'a, ReferenceInterpretation>,
}

impl PreparedSlotCommit<'_> {
    pub(in crate::machine) fn commit(self) {
        drop(self.edit.commit());
    }
}

impl<'a> SlotWindow<'a> {
    fn materialized(store: &'a mut Store) -> Self {
        Self {
            range: 0..store.len(),
            storage: store.window(),
            compact: false,
        }
    }

    pub(in crate::machine) fn move_target(&self, reg: u16) -> bool {
        self.storage
            .plain_target(self.range.start / 8 + usize::from(reg))
            || self.storage_word(reg).is_some()
    }

    pub(in crate::machine) fn storage_word(&self, reg: u16) -> Option<&StorageReference> {
        let start = self.range.start + usize::from(reg) * 8;
        match self.storage.cell_reference(start..start + 8)? {
            ReferenceInterpretation::Storage(storage) => Some(storage),
            _ => None,
        }
    }

    pub(in crate::machine) fn pointer_word(
        &self,
        reg: u16,
    ) -> Option<jai_memory::ReferenceWord<ReferenceInterpretation>> {
        self.storage_word(reg)?;
        let start = self.range.start + usize::from(reg) * 8;
        self.storage.reference_word(start..start + 8)
    }

    pub(in crate::machine) fn read_word(&self, reg: u16, len: u8) -> Option<u64> {
        self.storage
            .read_word(self.range.start / 8 + usize::from(reg), len)
    }
    pub(in crate::machine) fn write_word(&mut self, reg: u16, bits: u64) {
        self.storage
            .write_word(self.range.start / 8 + usize::from(reg), bits);
    }

    #[cfg(test)]
    pub(in crate::machine) fn new(
        storage: &'a mut Representation<ReferenceInterpretation>,
        range: Range<usize>,
    ) -> Result<Self, Fault> {
        if range.start > range.end || range.end > storage.len() {
            return Err(Fault::new("a frame's slot window exceeds its activation"));
        }
        Ok(Self {
            storage: jai_memory::WordWindow::sparse(storage),
            range,
            compact: false,
        })
    }

    fn range(&self, slot: Slot, length: usize) -> Result<Range<usize>, Fault> {
        let start = self
            .range
            .start
            .checked_add(slot as usize)
            .ok_or_else(|| Fault::new("a slot offset overflows"))?;
        let end = start
            .checked_add(length)
            .filter(|end| *end <= self.range.end)
            .ok_or_else(|| Fault::new("a slot value exceeds its frame"))?;
        Ok(start..end)
    }

    pub(in crate::machine) fn bytes(&self, slot: Slot, length: usize) -> Result<&[u8], Fault> {
        let range = self.range(slot, length)?;
        self.storage.initialized_bytes(range).map_err(failure)
    }

    pub(in crate::machine) fn native_aggregate_bytes(
        &self,
        slot: Slot,
        size: usize,
        padding: jai_ffi::PaddingRanges<'_>,
    ) -> Result<Vec<u8>, Fault> {
        let base = self.range(slot, size)?.start;
        crate::machine::foreign_values::marshal_aggregate(size, padding, |payload| {
            self.storage
                .initialized_bytes(base + payload.start..base + payload.end)
        })
    }

    pub(in crate::machine) fn plain_bytes(
        &self,
        slot: Slot,
        length: usize,
    ) -> Result<Option<&[u8]>, Fault> {
        self.storage
            .plain_bytes(self.range(slot, length)?)
            .map_err(failure)
    }

    pub(super) fn has_foreign_origin(&self, slot: Slot, len: usize) -> Result<bool, Fault> {
        self.storage
            .has_foreign_origin(self.range(slot, len)?)
            .map_err(failure)
    }

    pub(super) fn is_foreign_origin(&self, slot: Slot, len: usize) -> Result<bool, Fault> {
        self.storage
            .is_foreign_origin(self.range(slot, len)?)
            .map_err(failure)
    }

    /// Store a checked inline scalar without building a detached representation.
    pub(super) fn put_plain(&mut self, slot: Slot, kind: Kind, bytes: &[u8]) -> Result<(), Fault> {
        let fill = match kind {
            Kind::Bool => return self.write(slot, &u64::from(bytes[0] != 0).to_le_bytes()),
            Kind::Int(width)
                if width.signed && bytes.last().is_some_and(|byte| byte & 0x80 != 0) =>
            {
                0xFF
            },
            _ => 0,
        };
        let mut word = [fill; 16];
        word[..bytes.len()].copy_from_slice(bytes);
        self.write(slot, &word[..kind.slot_size() as usize])
    }

    pub(in crate::machine) fn with_source<T>(
        &self,
        slot: Slot,
        len: usize,
        apply: impl FnOnce(
            &jai_memory::WordWindow<'_, ReferenceInterpretation>,
            Range<usize>,
        ) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        apply(&self.storage, self.range(slot, len)?)
    }

    /// Compare descriptor fields in place, retaining original error offsets
    /// and allowing both storage references to stay borrowed together.
    pub(super) fn fields(
        &mut self,
        left: Slot,
        right: Slot,
    ) -> Result<(&Representation<ReferenceInterpretation>, usize, usize), Fault> {
        let left = self.range(left, 8)?;
        let right = self.range(right, 8)?;
        self.storage.promote(&left).map_err(failure)?;
        self.storage.promote(&right).map_err(failure)?;
        Ok((
            self.storage.rich(left.clone()).expect("promoted fields"),
            left.start,
            right.start,
        ))
    }

    pub(in crate::machine) fn destination(
        &mut self,
        slot: Slot,
        len: usize,
    ) -> Result<jai_memory::WordDestination<'_, ReferenceInterpretation>, Fault> {
        self.storage
            .destination(self.range(slot, len)?)
            .map_err(failure)
    }

    pub(in crate::machine) fn representation(
        &self,
        slot: Slot,
        length: usize,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.storage
            .project(self.range(slot, length)?)
            .map_err(failure)
    }

    fn observe_reference(
        &self,
        slot: Slot,
    ) -> Result<jai_memory::ReferenceObservation<'_, ReferenceInterpretation>, Fault> {
        use jai_memory::ReferenceObservation::*;
        let range = self.range(slot, 8)?;
        if let Some(reference) = self.storage.cell_reference(range.clone()) {
            return Ok(Complete(reference));
        }
        if let Some(value) = self.storage.rich(range.clone()) {
            return crate::machine::memory::interpreted_reference(value, range).map_err(failure);
        }
        // A plain lane or a cut cell cannot complete this pointer. Preserve
        // initialization errors in the frame's original coordinates.
        self.storage
            .initialized_bytes(range.clone())
            .map_err(failure)?;
        if range.start.is_multiple_of(8) {
            return Ok(Absent);
        }
        let value = self.storage.project(range).map_err(failure)?;
        Ok(
            match crate::machine::memory::interpreted_reference(&value, 0..8).map_err(failure)? {
                Complete(_) => unreachable!("plain or clipped pointer lane"),
                Absent => Absent,
                Incomplete => Incomplete,
                Mixed => Mixed,
            },
        )
    }

    /// Integer arithmetic observes complete address words. Reading an integer
    /// does not require mixed or partial lanes to constitute a valid pointer.
    pub(super) fn carries_address(&self, slot: Slot) -> Result<bool, Fault> {
        Ok(matches!(
            self.observe_reference(slot)?,
            jai_memory::ReferenceObservation::Complete(_)
        ))
    }

    pub(in crate::machine) fn interpretation(
        &self,
        slot: Slot,
    ) -> Result<Option<&ReferenceInterpretation>, Fault> {
        match self.observe_reference(slot)? {
            jai_memory::ReferenceObservation::Complete(reference) => Ok(Some(reference)),
            jai_memory::ReferenceObservation::Absent => Ok(None),
            jai_memory::ReferenceObservation::Incomplete
            | jai_memory::ReferenceObservation::Mixed => Err(Fault::new(
                "a pointer contains an incomplete or mixed storage reference",
            )),
        }
    }

    pub(in crate::machine) fn write_reference(
        &mut self,
        slot: Slot,
        reference: StorageReference,
    ) -> Result<(), Fault> {
        let address = reference.address();
        self.write_interpretation(slot, address, ReferenceInterpretation::Storage(reference))
    }

    pub(in crate::machine) fn write_interpretation(
        &mut self,
        slot: Slot,
        address: u64,
        interpretation: ReferenceInterpretation,
    ) -> Result<(), Fault> {
        let range = self.range(slot, 8)?;
        drop(
            self.storage
                .destination(range)
                .map_err(failure)?
                .write_reference(&address.to_le_bytes(), interpretation)
                .map_err(|refused| failure(refused.error))?,
        );
        Ok(())
    }

    pub(in crate::machine) fn fill_initialized(
        &mut self,
        slot: Slot,
        size: usize,
        byte: u8,
    ) -> Result<(), Fault> {
        let range = self.range(slot, size)?;
        drop(
            self.storage
                .destination(range)
                .map_err(failure)?
                .fill_initialized(byte)
                .map_err(failure)?,
        );
        Ok(())
    }

    pub(in crate::machine) fn write(&mut self, slot: Slot, bytes: &[u8]) -> Result<(), Fault> {
        self.replace_bytes(slot, bytes).map(drop)
    }

    /// When a memory window is held, displaced owners must outlive its lock.
    pub(in crate::machine) fn replace_bytes(
        &mut self,
        slot: Slot,
        bytes: &[u8],
    ) -> Result<jai_memory::RetiredRepresentationReferences<ReferenceInterpretation>, Fault> {
        let range = self.range(slot, bytes.len())?;
        self.storage
            .write_initialized(range, bytes)
            .map_err(failure)
    }

    pub(in crate::machine) fn write_representation(
        &mut self,
        slot: Slot,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let destination = self.range(slot, value.len())?;
        drop(
            self.storage
                .destination(destination)
                .map_err(failure)?
                .replace(value, 0..value.len())
                .map_err(failure)?,
        );
        Ok(())
    }

    pub(in crate::machine) fn put(
        &mut self,
        slot: Slot,
        kind: Kind,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let size = kind.size() as usize;
        if value.len() == size
            && size <= 16
            && let Some(bytes) = plain_bytes(value, 0..size)?
        {
            return self.put_plain(slot, kind, bytes);
        }
        // A whole-word or aligned aggregate already has its complete slot
        // representation; only a shorter payload needs sign/padding synthesis.
        if value.len() == size && size == kind.slot_size() as usize {
            return self.write_representation(slot, value);
        }
        let write = self.prepare_put(slot, kind, value)?;
        let retired = self
            .storage
            .destination(write.range)
            .map_err(failure)?
            .replace(&write.value, 0..write.value.len())
            .map_err(failure)?;
        drop(retired);
        Ok(())
    }

    pub(in crate::machine) fn put_observed(
        &mut self,
        slot: Slot,
        kind: Kind,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        if value.len() != kind.size() as usize {
            return Err(Fault::new("a binder observation has the wrong extent"));
        }
        if kind == Kind::Bool {
            return self.put(slot, kind, value);
        }
        let mut padded =
            Representation::uninitialized(kind.slot_size() as usize).map_err(failure)?;
        drop(
            padded
                .replace(0..value.len(), value, 0..value.len())
                .map_err(failure)?,
        );
        let destination = self.range(slot, kind.slot_size() as usize)?;
        drop(
            self.storage
                .destination(destination)
                .map_err(failure)?
                .replace(&padded, 0..padded.len())
                .map_err(failure)?,
        );
        Ok(())
    }

    pub(in crate::machine) fn prepare_put(
        &self,
        slot: Slot,
        kind: Kind,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<PreparedSlotWrite, Fault> {
        if value.len() != kind.size() as usize {
            return Err(Fault::new(
                "a result representation has the wrong slot extent",
            ));
        }
        let slot_size = kind.slot_size() as usize;
        // A typed bool slot contains a truth value, not a byte view. Don't
        // observe an unwritten lane just to transport it (including on resume).
        if kind == Kind::Bool
            && value.initialization_state(0..1).map_err(failure)?
                == InitializationState::Initialized
        {
            let byte = value.initialized_bytes(0..1).map_err(failure)?[0];
            return Ok(PreparedSlotWrite {
                range: self.range(slot, slot_size)?,
                value: Representation::initialized(&u64::from(byte != 0).to_le_bytes())
                    .map_err(failure)?,
            });
        }
        let mut padded = Representation::uninitialized(slot_size).map_err(failure)?;
        drop(
            padded
                .replace(0..value.len(), value, 0..value.len())
                .map_err(failure)?,
        );
        let padding = slot_size - value.len();
        if padding != 0 {
            let fill = match kind {
                Kind::Int(width) if width.signed => {
                    let sign = value.len() - 1..value.len();
                    // Slot transport must not observe an unwritten payload just
                    // to extend its sign. Unknown sign leaves extension unknown.
                    if value.initialization_state(sign.clone()).map_err(failure)?
                        == InitializationState::Initialized
                    {
                        let byte = value.initialized_bytes(sign).map_err(failure)?[0];
                        Some(if byte & 0x80 != 0 { 0xFF } else { 0 })
                    } else {
                        None
                    }
                },
                _ => Some(0),
            };
            if let Some(fill) = fill {
                drop(
                    padded
                        .write_initialized(value.len()..slot_size, &[fill; 7][..padding])
                        .map_err(failure)?,
                );
            }
        }
        let destination = self.range(slot, slot_size)?;
        Ok(PreparedSlotWrite {
            range: destination,
            value: padded,
        })
    }

    pub(in crate::machine) fn prepare_commit(
        &mut self,
        writes: &[PreparedSlotWrite],
        moves: &[(Slot, Slot, u32)],
    ) -> Result<PreparedSlotCommit<'_>, Fault> {
        let mut replacements = Vec::new();
        jai_memory::metadata_allocation(replacements.try_reserve(writes.len()));
        replacements.extend(
            writes
                .iter()
                .map(|write| (write.range.clone(), &write.value)),
        );
        let mut parallel_moves = Vec::new();
        jai_memory::metadata_allocation(parallel_moves.try_reserve(moves.len()));
        for (source, destination, size) in moves {
            parallel_moves.push((
                self.range(*source, *size as usize)?,
                self.range(*destination, *size as usize)?,
            ));
        }
        let edit = self
            .storage
            .prepare_replace_and_parallel_move(&replacements, &parallel_moves)
            .map_err(failure)?;
        Ok(PreparedSlotCommit { edit })
    }

    pub(in crate::machine) fn copy(
        &mut self,
        source: Slot,
        destination: Slot,
        size: u32,
    ) -> Result<(), Fault> {
        let source = self.range(source, size as usize)?;
        let destination = self.range(destination, size as usize)?;
        let retired = self
            .storage
            .copy_within(source, destination)
            .map_err(failure)?;
        drop(retired);
        Ok(())
    }

    pub(in crate::machine) fn parallel_moves(
        &mut self,
        moves: &[(Slot, Slot, u32)],
    ) -> Result<(), Fault> {
        if moves.is_empty() {
            return Ok(());
        }
        if let &[(source, destination, size)] = moves {
            return self.copy(source, destination, size);
        }
        let ranges = moves
            .iter()
            .map(|(source, destination, size)| {
                Ok((
                    self.range(*source, *size as usize)?,
                    self.range(*destination, *size as usize)?,
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let retired = self.storage.parallel_move(&ranges).map_err(failure)?;
        drop(retired);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine::decode::Width;

    #[test]
    fn empty_compact_frames_do_not_expose_a_materialized_ancestor() {
        let mut slots = FrameSlots::default();
        slots.enter(0, true).unwrap();
        slots.enter(0, false).unwrap();
        assert!(slots.window(0..0).is_err());
        slots.enter(8, false).unwrap();
        slots.registers(8).write_word(0, 17);
        slots.materialize(8);
        assert!(slots.pass_arguments(&[], &[]).is_err());
        assert_eq!(slots.window(0..8).unwrap().read_word(0, 8), Some(17));
        slots.leave(8);
        assert!(slots.window(0..0).is_err());
        slots.leave(0);
        slots.window(0..0).unwrap();
    }

    #[test]
    fn bool_slots_canonicalize_initialized_bytes_without_changing_storage() {
        let mut arena = FrameSlots::default();
        arena.enter(8, true).unwrap();
        let mut slots = arena.registers(8);
        let unknown = Representation::uninitialized(1).unwrap();
        slots.put(0, Kind::Bool, &unknown).unwrap();
        assert!(slots.bytes(0, 1).is_err());
        for raw in [
            Representation::initialized(&[2]),
            Representation::foreign_bytes(&[2]),
        ] {
            let raw = raw.unwrap();
            slots.put(0, Kind::Bool, &raw).unwrap();
            assert_eq!(slots.bytes(0, 8).unwrap(), &1u64.to_le_bytes());
            slots.put(0, Kind::Bytes(1), &raw).unwrap();
            assert_eq!(slots.bytes(0, 1).unwrap(), &[2]);
        }
    }

    #[test]
    fn signed_slot_transport_preserves_unknown_payload_and_extends_only_known_signs() {
        for bits in [8, 16, 32, 64] {
            let kind = Kind::Int(Width { bits, signed: true });
            let size = kind.size() as usize;
            let slot_size = kind.slot_size() as usize;
            let mut value = Representation::uninitialized(size).unwrap();
            let mut storage = Representation::uninitialized(slot_size).unwrap();
            SlotWindow::new(&mut storage, 0..slot_size)
                .unwrap()
                .put(0, kind, &value)
                .unwrap();
            assert_eq!(
                storage.initialization_state(0..slot_size).unwrap(),
                InitializationState::Uninitialized,
                "{bits}-bit unknown payload must remain unknown"
            );
            for sign in [0x7F, 0x80] {
                drop(value.write_initialized(size - 1..size, &[sign]).unwrap());
                SlotWindow::new(&mut storage, 0..slot_size)
                    .unwrap()
                    .put(0, kind, &value)
                    .unwrap();
                if size > 1 {
                    assert_eq!(
                        storage.initialization_state(0..size - 1).unwrap(),
                        InitializationState::Uninitialized,
                        "{bits}-bit transport must retain unwritten lower bytes"
                    );
                }
                let fill = if sign == 0x80 { 0xFF } else { 0 };
                assert_eq!(
                    storage.initialized_bytes(size..slot_size).unwrap(),
                    vec![fill; slot_size - size],
                    "{bits}-bit extension must follow the known sign"
                );
            }
        }
    }

    #[test]
    fn partial_moves_stop_at_unknown_lanes_and_preserve_untouched_references() {
        let mut arena = FrameSlots::default();
        arena.enter(40, true).unwrap();
        let mut slots = arena.registers(40);
        slots
            .write_interpretation(24, 1, ReferenceInterpretation::NativePointer)
            .unwrap();
        slots.write_word(0, 17);
        slots.write(8, &[0x34, 0x12]).unwrap();
        slots.write_word(2, 23);
        slots.write_word(4, 45);
        assert_eq!(slots.bytes(0, 8).unwrap(), &17_u64.to_le_bytes());
        assert_eq!(slots.bytes(8, 2).unwrap(), &[0x34, 0x12]);
        assert!(slots.bytes(10, 1).is_err());
        assert_eq!(slots.bytes(16, 8).unwrap(), &23_u64.to_le_bytes());
        assert!(matches!(
            slots.interpretation(24).unwrap(),
            Some(ReferenceInterpretation::NativePointer)
        ));
        assert_eq!(slots.bytes(32, 8).unwrap(), &45_u64.to_le_bytes());
    }

    #[test]
    fn register_overwrite_preserves_clipped_references_and_unknown_coordinates() {
        let mut frames = FrameSlots::default();
        frames.enter(32, true).unwrap();
        let mut slots = frames.registers(32);
        slots
            .write_interpretation(4, 1, ReferenceInterpretation::NativePointer)
            .unwrap();
        assert!(matches!(
            slots.interpretation(4).unwrap(),
            Some(ReferenceInterpretation::NativePointer)
        ));
        slots.write_word(0, 0);
        assert!(slots.interpretation(4).is_err());
        slots.write_word(1, 0);
        assert!(slots.interpretation(4).unwrap().is_none());
        slots.write(16, &[0x34, 0x12]).unwrap();
        assert!(
            matches!(slots.interpretation(12),Err(fault) if fault.message == "read of memory that is not initialized")
        );
    }
}
