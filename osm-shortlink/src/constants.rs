//! Coordinate scaling and byte admission generated from the typed encoding alphabet.

use std::ascii::Char;

// 64 characters encode six interleaved coordinate bits.
pub(crate) const CHARSET: &[Char; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_~"
        .as_ascii()
        .unwrap();

pub(crate) const X_SCALE: f64 = ((u32::MAX as f64) + 1.0) / 360.0;
pub(crate) const Y_SCALE: f64 = ((u32::MAX as f64) + 1.0) / 180.0;
pub(crate) const X_SCALE_INV: f64 = 360.0 / (u32::MAX as f64 + 1.0);
pub(crate) const Y_SCALE_INV: f64 = 180.0 / (u32::MAX as f64 + 1.0);

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct DecodeByte(u8);

pub(crate) enum DecodeSymbol {
    Invalid,
    Offset,
    Packed(u8),
}

impl DecodeByte {
    const INVALID: Self = Self(0xFF);
    const OFFSET: Self = Self(0xFE);

    pub(crate) const fn decode(self) -> DecodeSymbol {
        match self.0 {
            0xFF => DecodeSymbol::Invalid,
            0xFE => DecodeSymbol::Offset,
            packed => DecodeSymbol::Packed(packed),
        }
    }
}

// LUT mapping ASCII byte -> packed (x_chunk | (y_chunk << 3)), or a sentinel.
pub(crate) const DECODE_LUT: [DecodeByte; 256] = {
    let mut lut = [DecodeByte::INVALID; 256];
    *lut.get_mut(b'-' as usize).unwrap() = DecodeByte::OFFSET;
    *lut.get_mut(b'=' as usize).unwrap() = DecodeByte::OFFSET;

    let mut i = 0;
    while let Some(&byte) = CHARSET.get(i) {
        let t = i as u32;
        let x_chunk = (((t >> 1) & 1) | (((t >> 3) & 1) << 1) | (((t >> 5) & 1) << 2)) as u8;
        let y_chunk = ((t & 1) | (((t >> 2) & 1) << 1) | (((t >> 4) & 1) << 2)) as u8;
        let packed = x_chunk | (y_chunk << 3);

        *lut.get_mut(byte.to_u8() as usize)
            .expect("alphabet byte fits lookup table") = DecodeByte(packed);
        i += 1;
    }

    // Resolve '@' for backwards compatibility.
    *lut.get_mut(b'@' as usize).unwrap() = *lut.get(b'~' as usize).unwrap();
    lut
};
