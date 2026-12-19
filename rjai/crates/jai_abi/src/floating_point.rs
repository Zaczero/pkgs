//! Native floating-point state exchanged at compiler execution boundaries.

use std::mem::offset_of;

/// The long-mode FXSAVE image, including x87 status and initialized spare lanes.
#[repr(C, align(16))]
#[derive(Clone, Copy, Debug)]
pub struct X86FpSnapshot {
    x87_control: u16,
    x87_status: u16,
    x87_tag: u16,
    x87_opcode: u16,
    instruction_pointer: u64,
    data_pointer: u64,
    mxcsr: u32,
    mxcsr_mask: u32,
    st_mm: [[u8; 16]; 8],
    xmm: [[u8; 16]; 16],
    reserved: [u8; 96],
}

impl X86FpSnapshot {
    pub const MXCSR_OFFSET: usize = offset_of!(Self, mxcsr);
    pub const X87_CONTROL_OFFSET: usize = offset_of!(Self, x87_control);
    pub const ORDINARY_MXCSR: u32 = 0x1F80;

    pub const fn ordinary(mxcsr_mask: u32) -> Self {
        Self {
            x87_control: 0x037F,
            x87_status: 0,
            x87_tag: 0,
            x87_opcode: 0,
            instruction_pointer: 0,
            data_pointer: 0,
            mxcsr: Self::ORDINARY_MXCSR,
            mxcsr_mask,
            st_mm: [[0; 16]; 8],
            xmm: [[0; 16]; 16],
            reserved: [0; 96],
        }
    }

    pub const fn mxcsr(&self) -> u32 {
        self.mxcsr
    }

    pub const fn mxcsr_mask(&self) -> u32 {
        self.mxcsr_mask
    }

    pub const fn x87_control(&self) -> u16 {
        self.x87_control
    }

    pub const fn x87_status(&self) -> u16 {
        self.x87_status
    }

    pub const fn controls_are_ordinary(&self) -> bool {
        // Precision selection is independent of binary32/binary64 SSE arithmetic.
        self.mxcsr & 0xFFC0 == Self::ORDINARY_MXCSR && self.x87_control & 0x0C3F == 0x003F
    }
}

/// AArch64 control and status registers retain their architectural width.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Aarch64FpSnapshot {
    fpcr: u64,
    fpsr: u64,
}

impl Aarch64FpSnapshot {
    pub const FPCR_OFFSET: usize = offset_of!(Self, fpcr);
    pub const FPSR_OFFSET: usize = offset_of!(Self, fpsr);

    pub const fn ordinary() -> Self {
        Self { fpcr: 0, fpsr: 0 }
    }

    pub const fn fpcr(&self) -> u64 {
        self.fpcr
    }

    pub const fn fpsr(&self) -> u64 {
        self.fpsr
    }

    pub const fn controls_are_ordinary(&self) -> bool {
        // AH/FIZ/NEP, exception enables, rounding and flush-to-zero.
        self.fpcr & 0x01C0_9F07 == 0
    }
}

#[cfg(test)]
mod tests {
    use std::mem::{align_of, size_of};

    use super::*;

    #[test]
    fn native_state_images_match_the_hardware_transfer_layouts() {
        assert_eq!(size_of::<X86FpSnapshot>(), 512);
        assert_eq!(align_of::<X86FpSnapshot>(), 16);
        assert_eq!(X86FpSnapshot::MXCSR_OFFSET, 24);
        assert_eq!(X86FpSnapshot::X87_CONTROL_OFFSET, 0);
        assert_eq!(size_of::<Aarch64FpSnapshot>(), 16);
        assert_eq!(Aarch64FpSnapshot::FPCR_OFFSET, 0);
        assert_eq!(Aarch64FpSnapshot::FPSR_OFFSET, 8);
    }
}
