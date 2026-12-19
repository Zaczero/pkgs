//! Bidirectional byte mapping between source objects and the native bridge frame.
//! Each SysV register carries one eightbyte (including both lanes of an SSE pair);
//! a spilled direct value shares one stack object across all of its pieces.
//! Each ARM64 floating-point member has its own V register.

use std::ops::Range;

use jai_abi::{AbiPhysicalRegister, DirectTransport, ParameterTransport, TypedAbiLocation};

pub(crate) enum FrameBytes {
    Integer(usize, usize),
    Vector(usize, usize),
    Stack(usize),
}

impl FrameBytes {
    pub(crate) fn address(self, integer: &[u64], vector: &[u64], stack: *const u8) -> *const u8 {
        match self {
            Self::Integer(i, n) => (&raw const integer[i]).cast::<u8>().wrapping_add(n),
            Self::Vector(i, n) => (&raw const vector[i]).cast::<u8>().wrapping_add(n),
            Self::Stack(n) => stack.wrapping_add(n),
        }
    }

    pub(crate) fn destination<'a>(
        self,
        size: usize,
        integer: &'a mut [u64],
        vector: &'a mut [u64],
        stack: &'a mut [u8],
    ) -> &'a mut [u8] {
        let (word, offset) = match self {
            Self::Integer(i, n) => (&mut integer[i], n),
            Self::Vector(i, n) => (&mut vector[i], n),
            Self::Stack(n) => return &mut stack[n..n + size],
        };
        // SAFETY: every byte of this exclusively borrowed u64 is writable.
        let bytes = unsafe { &mut *(std::ptr::from_mut(word).cast::<[u8; 8]>()) };
        &mut bytes[offset..offset + size]
    }
}

pub(crate) fn caller_copy_pointer(copy: &jai_abi::IndirectTransport) -> FrameBytes {
    assert_eq!(copy.purpose(), jai_abi::IndirectPurpose::CCallerCopy);
    match copy.pointer() {
        TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(i)) => {
            FrameBytes::Integer(usize::from(i.index()), 0)
        },
        TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(i)) => {
            FrameBytes::Integer(usize::from(i.index()), 0)
        },
        TypedAbiLocation::Stack(slot) => FrameBytes::Stack(slot.offset().get() as usize),
        _ => unreachable!("prepared caller copy has no pointer slot"),
    }
}

pub(crate) fn direct(direct: &DirectTransport, mut visit: impl FnMut(Range<usize>, FrameBytes)) {
    for piece in direct.pieces() {
        let lane =
            direct.shape().sysv_float_lane(piece.path()).unwrap_or(0) as usize * size_of::<f32>();
        for fragment in piece.source_fragments() {
            let range = fragment.source();
            let start = range.offset().get() as usize;
            let offset = fragment.carrier_offset().get() as usize;
            let bytes = match piece.location() {
                TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(i)) => {
                    FrameBytes::Integer(usize::from(i.index()), offset)
                },
                TypedAbiLocation::Register(AbiPhysicalRegister::SysVXmm(i)) => {
                    FrameBytes::Vector(usize::from(i.index()), lane + offset)
                },
                TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(i)) => {
                    FrameBytes::Integer(usize::from(i.index()), offset)
                },
                TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64V(i)) => {
                    FrameBytes::Vector(usize::from(i.index()), offset)
                },
                TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(i)) => {
                    FrameBytes::Integer(usize::from(i.index()), offset)
                },
                TypedAbiLocation::Register(AbiPhysicalRegister::Win64Xmm(i)) => {
                    // A Win64 __int128 return occupies both words of XMM0.
                    // The frame's two return words hold those lanes (unlike
                    // SysV, which uses the low words of XMM0 and XMM1).
                    let mut offset = offset;
                    let mut src = start;
                    while src < range.end() as usize {
                        let end = (src + 8 - offset % 8).min(range.end() as usize);
                        visit(
                            src..end,
                            FrameBytes::Vector(usize::from(i.index()) + offset / 8, offset % 8),
                        );
                        offset += end - src;
                        src = end;
                    }
                    continue;
                },
                TypedAbiLocation::Stack(slot) => {
                    // A whole spill shares a slot rooted at source byte zero.
                    // A Windows ARM64 variadic pair starting in X7 spills
                    // only its second carrier: byte eight is at SP, not SP+8.
                    let in_slot = match direct.pieces()[0].location() {
                        TypedAbiLocation::Register(_) => offset,
                        _ => start,
                    };
                    FrameBytes::Stack(slot.offset().get() as usize + in_slot)
                },
                _ => unreachable!("prepared host C piece has a native location"),
            };
            visit(start..range.end() as usize, bytes);
        }
    }
}

pub(crate) fn argument(
    transport: &ParameterTransport,
    mut visit: impl FnMut(Range<usize>, FrameBytes),
) {
    match transport {
        ParameterTransport::Ignore => {},
        ParameterTransport::Direct(value) => direct(value, visit),
        ParameterTransport::ByValStack(value) => {
            for range in value.transfers() {
                let offset = range.offset().get() as usize;
                visit(
                    offset..range.end() as usize,
                    FrameBytes::Stack(value.stack().offset().get() as usize + offset),
                );
            }
        },
        ParameterTransport::Indirect(_) => unreachable!("caller copies are handled separately"),
    }
}

pub(crate) fn sret(plan: &jai_abi::CanonicalAbiPlan) -> Option<usize> {
    let jai_abi::ReturnTransport::Indirect(result) = plan.return_transport() else {
        return None;
    };
    match result.pointer() {
        TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(i)) => Some(i.index() as usize),
        TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(i)) => Some(i.index() as usize),
        TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(i)) => Some(i.index() as usize),
        _ => unreachable!("native hidden result pointer"),
    }
}

#[cfg(test)]
mod tests;
