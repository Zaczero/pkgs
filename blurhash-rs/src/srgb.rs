//! Generated sRGB transfer tables and bounded channel lookup.

use std::simd::Simd;
use std::simd::num::SimdFloat as _;

use crate::color::{LANES, V4};

include!(concat!(env!("OUT_DIR"), "/srgb_tables.rs"));

const LAST_INDEX: u16 = {
    let last = LINEAR_TO_SRGB_U8.len().strict_sub(1);
    assert!(last <= u16::MAX as usize);
    last as u16
};

#[inline]
pub(crate) const fn srgb_u8_to_linear(v: u8) -> f32 {
    SRGB_U8_TO_LINEAR
        .get(v as usize)
        .copied()
        .expect("every byte has an sRGB lookup entry")
}

#[inline]
pub(crate) fn linear_to_srgb_u8(v: f32) -> u8 {
    // Saturate before widening: NaN and negatives map to the black endpoint,
    // and the white endpoint fits in u16. Keep the half-step before truncation.
    let idx = (v * f32::from(LAST_INDEX) + 0.5) as u16;
    lookup_index(usize::from(idx.min(LAST_INDEX)))
}

pub(crate) fn linear_to_srgb_quad(v: V4) -> [u8; LANES] {
    const { assert!(LINEAR_TO_SRGB_U8.len().is_power_of_two()) };
    let last = V4::splat(f32::from(LAST_INDEX));
    // Keep the scalar multiply and half-step addition separate. Clamp after
    // both, with max first so NaN selects the black endpoint.
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "these floating-point operations quantize into the bounded lookup table"
    )]
    let scaled = v * last + V4::splat(0.5);
    let bounded = scaled.simd_max(V4::splat(0.0)).simd_min(last);
    // SAFETY: simd_max replaces NaN and negatives with zero. simd_min
    // caps even +infinity at a u16 value, exactly representable in f32 and i32.
    let indices = unsafe { bounded.to_int_unchecked::<i32>() };
    // Masking the already bounded indices makes the table extent visible
    // to the compiler before extracting lanes for the four byte loads.
    let [a, b, c, d] = (indices & Simd::splat(i32::from(LAST_INDEX))).to_array();
    [
        lookup_index(a as usize),
        lookup_index(b as usize),
        lookup_index(c as usize),
        lookup_index(d as usize),
    ]
}

const fn lookup_index(idx: usize) -> u8 {
    LINEAR_TO_SRGB_U8
        .get(idx)
        .copied()
        .expect("clamped index fits the nonempty sRGB table")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_channels_saturate_and_match_the_scalar_half_step() {
        let endpoints = [f32::NAN, f32::NEG_INFINITY, -0.0, f32::INFINITY];
        assert_eq!(endpoints.map(linear_to_srgb_u8), [0, 0, 0, 255]);
        // Adjacent bins at this threshold have distinct sRGB bytes.
        let half = 1.5 / f32::from(LAST_INDEX);
        for channels in [
            endpoints,
            [f32::from_bits(1), -f32::from_bits(1), -f32::NAN, 0.0],
            [f32::MIN, -1.0, 1.0, f32::MAX],
            [-0.25 / f32::from(LAST_INDEX), -0.0, 0.0, 1.0],
            [half.next_down(), half, half.next_up(), 1.0_f32.next_down()],
            [0.0, 0.003_130_8, 0.5, 0.75],
        ] {
            assert_eq!(
                linear_to_srgb_quad(V4::from_array(channels)),
                channels.map(linear_to_srgb_u8)
            );
        }
    }
}
