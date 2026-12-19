//! Activation-owned, non-addressable local bytes. A mixed frame gives escaping
//! places their own guest arena prefix. Both partitions remain charged to the
//! guest stack; sibling activations reuse the private backing after return.

use std::ops::Range;

use jai_memory::{Representation, lanes};

use super::slot_window::plain_bytes;
use super::{Fault, Kind, ReferenceInterpretation, Slot, SlotWindow};
use crate::machine::decode::{Recipe, Root};
use crate::machine::memory::representation_fault as fault;

/// Bump-owned by one activation; the scratch capacity is reused by sibling
/// calls. Frames start on an initialization word so one frame never clears
/// another frame's bits when it returns.
#[derive(Default)]
pub(super) struct FrameArena {
    bytes: Vec<u8>,
    initialized: Vec<u64>,
}

impl FrameArena {
    pub(super) fn retire(&mut self, frame: FrameMemory) {
        self.bytes.truncate(frame.base);
        self.initialized.truncate(frame.base / 64);
    }
}

/// The private frame is flat until a representation carrying independent
/// provenance or unknown lanes is stored; promotion retains those facts.
pub(super) struct FrameMemory {
    base: usize,
    size: usize,
    rich: Option<Box<Representation<ReferenceInterpretation>>>,
}

const _: () = assert!(size_of::<FrameMemory>() <= 3 * size_of::<usize>());

pub(in crate::machine) struct FlatFrame<'a> {
    bytes: &'a mut [u8],
    initialized: &'a mut [u64],
}

impl FlatFrame<'_> {
    fn project(
        &self,
        range: Range<usize>,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        let mut value = Representation::uninitialized(range.len()).map_err(fault)?;
        for part in lanes::parts(self.initialized, range.clone()) {
            let start = part.start - range.start;
            drop(
                value
                    .write_initialized(start..start + part.len(), &self.bytes[part])
                    .map_err(fault)?,
            );
        }
        Ok(value)
    }

    pub(in crate::machine) fn len(&self) -> usize {
        self.bytes.len()
    }

    pub(in crate::machine) fn load_word(&self, range: Range<usize>) -> Option<u64> {
        if !lanes::covers(self.initialized, range.clone()) {
            return None;
        }
        let bytes = &self.bytes[range];
        Some(match bytes {
            [b] => u64::from(*b),
            b if b.len() == 2 => u64::from(u16::from_le_bytes(b.try_into().ok()?)),
            b if b.len() == 4 => u64::from(u32::from_le_bytes(b.try_into().ok()?)),
            b => u64::from_le_bytes(b.try_into().ok()?),
        })
    }

    pub(in crate::machine) fn store_word(&mut self, range: Range<usize>, value: u64) {
        match &mut self.bytes[range.clone()] {
            [b] => *b = value as u8,
            b if b.len() == 2 => b.copy_from_slice(&(value as u16).to_le_bytes()),
            b if b.len() == 4 => b.copy_from_slice(&(value as u32).to_le_bytes()),
            b => b.copy_from_slice(&value.to_le_bytes()),
        }
        lanes::assign(self.initialized, range, true);
    }

    fn write(&mut self, range: Range<usize>, value: &[u8]) {
        self.bytes[range.clone()].copy_from_slice(value);
        lanes::assign(self.initialized, range, true);
    }

    pub(in crate::machine) fn clear(&mut self, range: Range<usize>) {
        self.bytes[range.clone()].fill(0);
        lanes::assign(self.initialized, range, true);
    }
}

impl FrameMemory {
    pub(super) fn new(arena: &mut FrameArena, size: u64) -> Result<Self, Fault> {
        let size = usize::try_from(size).map_err(|_| Fault::new("compile-time stack overflow"))?;
        let base = arena.bytes.len();
        let end = base
            .checked_add(size)
            .and_then(|end| end.checked_next_multiple_of(64))
            .ok_or_else(|| Fault::new("compile-time stack overflow"))?;
        arena.bytes.resize(end, 0);
        arena.initialized.resize(end / 64, 0);
        Ok(Self {
            base,
            size,
            rich: None,
        })
    }

    fn flat_unchecked<'a>(&self, arena: &'a mut FrameArena) -> FlatFrame<'a> {
        FlatFrame {
            bytes: &mut arena.bytes[self.base..self.base + self.size],
            initialized: &mut arena.initialized
                [self.base / 64..self.base / 64 + self.size.div_ceil(64)],
        }
    }

    pub(super) fn flat<'a>(&self, arena: &'a mut FrameArena) -> Option<FlatFrame<'a>> {
        self.rich.is_none().then(|| self.flat_unchecked(arena))
    }

    pub(super) fn range(
        &self,
        recipe: &Recipe,
        slots: &SlotWindow<'_>,
        size: usize,
    ) -> Result<Option<Range<usize>>, Fault> {
        let Root::Private(allocation) = recipe.root else {
            return Ok(None);
        };
        let offset = super::place::private_displacement(recipe, slots)?;
        allocation.range(offset, size, self.size).map(Some)
    }

    /// Return a rich value only when a direct write would lose metadata.
    pub(super) fn load(
        &self,
        arena: &mut FrameArena,
        range: Range<usize>,
        slots: &mut SlotWindow<'_>,
        slot: Slot,
        kind: Kind,
    ) -> Result<Option<Representation<ReferenceInterpretation>>, Fault> {
        if let Some(frame) = &self.rich {
            if range.len() <= 16
                && let Some(bytes) = plain_bytes(frame, range.clone())?
            {
                slots.put_plain(slot, kind, bytes)?;
                return Ok(None);
            }
            return frame.project(range).map(Some).map_err(fault);
        }
        let frame = self.flat_unchecked(arena);
        if range.len() <= 16 && lanes::covers(frame.initialized, range.clone()) {
            slots.put_plain(slot, kind, &frame.bytes[range])?;
            return Ok(None);
        }
        frame.project(range).map(Some)
    }

    pub(super) fn store(
        &mut self,
        arena: &mut FrameArena,
        range: Range<usize>,
        slots: &SlotWindow<'_>,
        slot: Slot,
    ) -> Result<(), Fault> {
        let size = range.len();
        if let Some(bytes) = slots.plain_bytes(slot, size)? {
            if let Some(frame) = &mut self.rich {
                drop(frame.write_initialized(range, bytes).map_err(fault)?);
            } else {
                self.flat_unchecked(arena).write(range, bytes);
            }
            return Ok(());
        }
        let source = slots.representation(slot, size)?;
        if self.rich.is_none() {
            self.rich = Some(Box::new(self.flat_unchecked(arena).project(0..self.size)?));
        }
        let frame = self.rich.as_mut().expect("rich store promoted the frame");
        drop(frame.replace(range, &source, 0..size).map_err(fault)?);
        Ok(())
    }

    pub(super) fn clear(
        &mut self,
        arena: &mut FrameArena,
        range: Range<usize>,
    ) -> Result<(), Fault> {
        if let Some(frame) = &mut self.rich {
            drop(frame.fill_initialized(range, 0).map_err(fault)?);
        } else {
            self.flat_unchecked(arena).clear(range);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine::decode::{PrivateAllocation, Step, Width};

    #[test]
    fn private_frame_preserves_unknown_lanes_and_pointer_interpretations() {
        let mut arena = FrameArena::default();
        let mut frame = FrameMemory::new(&mut arena, 8).unwrap();
        let mut registers = Representation::uninitialized(16).unwrap();
        let mut slots = SlotWindow::new(&mut registers, 0..16).unwrap();
        let unknown = frame
            .load(&mut arena, 0..8, &mut slots, 8, Kind::Pointer)
            .unwrap()
            .unwrap();
        assert!(unknown.initialized_bytes(0..8).is_err());

        slots
            .write_interpretation(0, 7, ReferenceInterpretation::NativePointer)
            .unwrap();
        frame.store(&mut arena, 0..8, &slots, 0).unwrap();
        let pointer = frame
            .load(&mut arena, 0..8, &mut slots, 8, Kind::Pointer)
            .unwrap()
            .unwrap();
        slots.put(8, Kind::Pointer, &pointer).unwrap();
        assert!(matches!(
            slots.interpretation(8).unwrap(),
            Some(ReferenceInterpretation::NativePointer)
        ));

        frame.clear(&mut arena, 0..8).unwrap();
        assert!(
            frame
                .load(&mut arena, 0..8, &mut slots, 8, Kind::Pointer)
                .unwrap()
                .is_none()
        );
        assert_eq!(slots.bytes(8, 8).unwrap(), &[0; 8]);
        assert!(slots.interpretation(8).unwrap().is_none());
    }

    #[test]
    fn private_index_access_checks_the_original_live_extent() {
        let mut arena = FrameArena::default();
        // Both bad indices fall inside the frame but outside this stack root.
        let frame = FrameMemory::new(&mut arena, 32).unwrap();
        let mut registers = Representation::uninitialized(8).unwrap();
        let mut slots = SlotWindow::new(&mut registers, 0..8).unwrap();
        let recipe = Recipe {
            root: Root::Private(PrivateAllocation {
                offset: 8,
                size: 16,
            }),
            steps: vec![Step::DeclaredExtent(16), Step::Offset(8), Step::Index {
                index: 0,
                width: Width {
                    bits: 64,
                    signed: true,
                },
                stride: 8,
            }],
            native_layout: None,
        };
        for (index, message) in [
            (-2_i64, "precedes its allocation"),
            (1, "exceeds its allocation"),
        ] {
            slots.write(0, &index.to_le_bytes()).unwrap();
            assert!(
                frame
                    .range(&recipe, &slots, 8)
                    .unwrap_err()
                    .message
                    .contains(message)
            );
        }
        // A negative displacement from an interior field can still be valid.
        slots.write(0, &(-1_i64).to_le_bytes()).unwrap();
        assert_eq!(frame.range(&recipe, &slots, 8).unwrap(), Some(8..16));
    }
}
