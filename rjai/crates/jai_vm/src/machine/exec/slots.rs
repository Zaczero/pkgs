//! How values sit in a frame's slots, which every op reads and writes, and
//! the parallel moves that carry block arguments.

use jai_memory::Representation;

use super::SlotWindow;
use super::arithmetic::wrap;
use crate::machine::Fault;
use crate::machine::decode::{Kind, Slot, Width};

pub(super) fn apply_moves(
    slots: &mut SlotWindow<'_>,
    moves: &[(Slot, Slot, u32)],
) -> Result<(), Fault> {
    slots.parallel_moves(moves)
}

pub(super) fn read_u64(slots: &SlotWindow<'_>, slot: Slot) -> Result<u64, Fault> {
    Ok(u64::from_le_bytes(
        slots.bytes(slot, 8)?.try_into().expect("8-byte slot"),
    ))
}

pub(super) fn strings_equal(
    slots: &mut SlotWindow<'_>,
    lhs: Slot,
    rhs: Slot,
    layout: crate::machine::decode::DescriptorLayout,
    memory: &crate::machine::memory::Memory,
    authorized: impl Fn(crate::machine::ActivationIdentity) -> bool,
) -> Result<bool, crate::machine::binder_inputs::ReadInterrupt> {
    use crate::machine::constants::descriptor_extent;
    let (value, left, right) = slots.fields(lhs + layout.count, rhs + layout.count)?;
    let count = |offset| {
        descriptor_extent(value, offset)
            .map_err(crate::machine::constants::DescriptorExtentError::into_fault)
    };
    let left = count(left)?;
    let right = count(right)?;
    // Like native equality, do not even interpret the data fields unless
    // the lengths require a byte comparison.
    if left != right || left == 0 {
        return Ok(left == right);
    }
    let size = usize::try_from(left).map_err(|_| Fault::new("string length is not addressable"))?;
    Ok(compare_bytes(
        slots,
        lhs + layout.data,
        rhs + layout.data,
        size,
        memory,
        authorized,
    )?
    .is_eq())
}

pub(super) fn compare_bytes(
    slots: &mut SlotWindow<'_>,
    lhs: Slot,
    rhs: Slot,
    size: usize,
    memory: &crate::machine::memory::Memory,
    authorized: impl Fn(crate::machine::ActivationIdentity) -> bool,
) -> Result<std::cmp::Ordering, crate::machine::binder_inputs::ReadInterrupt> {
    use crate::machine::constants::DataPointerSlot;
    if size == 0 {
        return Ok(std::cmp::Ordering::Equal);
    }
    let (value, a, b) = slots.fields(lhs, rhs)?;
    // SAFETY: String and byte comparisons require initialized bytes;
    // native backing retains the program's lifetime and synchronization
    // obligations. The memory transaction checks managed reads.
    unsafe {
        memory.compare_bytes(
            DataPointerSlot::decode(value, a)?,
            DataPointerSlot::decode(value, b)?,
            size,
            authorized,
        )
    }
}

pub(super) fn write_u64(slots: &mut SlotWindow<'_>, slot: Slot, value: u64) -> Result<(), Fault> {
    slots.write(slot, &value.to_le_bytes())
}

pub(super) fn read_f64(slots: &SlotWindow<'_>, slot: Slot) -> Result<f64, Fault> {
    Ok(f64::from_bits(read_u64(slots, slot)?))
}

pub(super) fn read_f32(slots: &SlotWindow<'_>, slot: Slot) -> Result<f32, Fault> {
    Ok(f32::from_bits(u32::from_le_bytes(
        slots.bytes(slot, 4)?.try_into().expect("4-byte slot"),
    )))
}

/// Integers up to 64 bits sit sign- or zero-extended in one word; 128-bit
/// integers take two.
pub(super) fn read_int(slots: &SlotWindow<'_>, slot: Slot, width: Width) -> Result<i128, Fault> {
    let size = usize::from(width.bits / 8);
    let bytes = slots.bytes(slot, size)?;
    let fill = if width.signed && bytes.last().is_some_and(|byte| byte & 0x80 != 0) {
        0xFF
    } else {
        0
    };
    let mut value = [fill; 16];
    value[..size].copy_from_slice(bytes);
    Ok(i128::from_le_bytes(value))
}

pub(in crate::machine) fn put_foreign_slot(
    slots: &mut SlotWindow<'_>,
    slot: Slot,
    kind: Kind,
    bytes: &[u8],
) -> Result<(), Fault> {
    let size = kind.size() as usize;
    if bytes.len() < size {
        return Err(Fault::new("a scalar/constant slot input is truncated"));
    }
    let mut value = Representation::foreign_bytes(&bytes[..size])
        .map_err(|error| Fault::new(error.to_string()))?;
    if matches!(kind, Kind::Pointer) {
        let address = u64::from_le_bytes(bytes[..8].try_into().expect("pointer width"));
        if address != 0 {
            drop(
                value
                    .write_reference(
                        0..8,
                        &bytes[..8],
                        crate::machine::ReferenceInterpretation::NativePointer,
                    )
                    .map_err(|refused| Fault::new(refused.error.to_string()))?,
            );
        }
    }
    slots.put(slot, kind, &value)
}

pub(super) fn write_int(
    slots: &mut SlotWindow<'_>,
    slot: Slot,
    width: Width,
    value: i128,
) -> Result<(), Fault> {
    let value = wrap(value, width);
    if width.bits <= 64 {
        // `wrap` already sign- or zero-extended the result to the slot width.
        write_u64(slots, slot, value as u64)
    } else {
        slots.write(slot, &value.to_le_bytes())
    }
}

#[cfg(test)]
mod tests {
    use jai_memory::Arena;

    use super::*;
    use crate::machine::binder_inputs::ReadInterrupt;
    use crate::machine::decode::DescriptorLayout;
    use crate::machine::memory::Memory;

    const STRING: DescriptorLayout = DescriptorLayout { count: 0, data: 8 };

    #[test]
    fn string_equality_needs_data_only_for_matching_positive_counts() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let mut frame = Representation::uninitialized(32).unwrap();
        let mut slots = SlotWindow::new(&mut frame, 0..32).unwrap();
        write_u64(&mut slots, 0, 0).unwrap();
        write_u64(&mut slots, 16, 0).unwrap();
        assert!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false).unwrap());
        write_u64(&mut slots, 16, i64::MAX as u64).unwrap();
        assert!(!strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false).unwrap());
        write_u64(&mut slots, 0, i64::MAX as u64).unwrap();
        assert!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false).is_err());
        write_u64(&mut slots, 16, u64::MAX).unwrap();
        assert!(
            matches!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false), Err(ReadInterrupt::Fault(fault)) if fault.message == "descriptor count is negative")
        );
    }

    #[test]
    fn string_equality_checks_both_original_ranges_even_for_identical_addresses() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let old = memory.allocate(3, 1).unwrap();
        memory.free(old.address).unwrap();
        let live = memory.allocate(3, 1).unwrap();
        assert_eq!(old.address, live.address);
        memory.write(live.address, b"abc").unwrap();
        let mut frame = Representation::initialized(&[0; 32]).unwrap();
        let mut slots = SlotWindow::new(&mut frame, 0..32).unwrap();
        write_u64(&mut slots, 0, 3).unwrap();
        write_u64(&mut slots, 16, 3).unwrap();
        slots.write_reference(8, live.reference.clone()).unwrap();
        slots.write_reference(24, old.reference).unwrap();
        assert!(
            matches!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false), Err(ReadInterrupt::Fault(fault)) if fault.message.contains("expired storage"))
        );
        slots.write_reference(24, live.reference.clone()).unwrap();
        assert!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false).unwrap());
        memory
            .write_reference(&live.reference, &Representation::uninitialized(3).unwrap())
            .unwrap();
        assert!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false).is_err());
        memory.write(live.address, b"abc").unwrap();
        write_u64(&mut slots, 0, 4).unwrap();
        write_u64(&mut slots, 16, 4).unwrap();
        assert!(
            matches!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false), Err(ReadInterrupt::Fault(fault)) if fault.message.contains("exceeds its allocation"))
        );
    }

    #[test]
    fn native_string_equality_checks_admission_and_the_last_partial_chunk() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let live = memory.allocate(513, 1).unwrap();
        let external = [0u8; 513];
        memory.write(live.address, &external).unwrap();
        let mut frame = Representation::initialized(&[0; 32]).unwrap();
        let mut slots = SlotWindow::new(&mut frame, 0..32).unwrap();
        write_u64(&mut slots, 0, 513).unwrap();
        write_u64(&mut slots, 16, 513).unwrap();
        slots.write_reference(8, live.reference).unwrap();
        write_u64(&mut slots, 24, external.as_ptr() as u64).unwrap();
        assert!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false).is_err());
        memory.mark_foreign();
        assert!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false).unwrap());
        memory.write(live.address + 512, &[1]).unwrap();
        assert!(!strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false).unwrap());
        write_u64(&mut slots, 24, 0).unwrap();
        assert!(strings_equal(&mut slots, 0, 16, STRING, &memory, |_| false).is_err());
    }
}
