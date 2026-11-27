//! Generated sRGB transfer tables and bounded channel lookup.

include!(concat!(env!("OUT_DIR"), "/srgb_tables.rs"));

#[inline]
pub(crate) const fn srgb_u8_to_linear(v: u8) -> f32 {
    SRGB_U8_TO_LINEAR
        .get(v as usize)
        .copied()
        .expect("every byte has an sRGB lookup entry")
}

#[inline]
pub(crate) fn linear_to_srgb_u8(v: f32) -> u8 {
    const LAST_INDEX: usize = LINEAR_TO_SRGB_U8
        .len()
        .checked_sub(1)
        .expect("nonempty sRGB table");

    #[expect(
        clippy::neg_cmp_op_on_partial_ord,
        reason = "negated comparison maps nonpositive and NaN inputs to zero in one branch"
    )]
    if !(v > 0.0) {
        return 0;
    }
    if v >= 1.0 {
        return 255;
    }

    // Dense LUT avoids per-channel powf(); differs from exact sRGB by at most 1 level.
    let idx = (v * LAST_INDEX as f32 + 0.5) as usize;
    LINEAR_TO_SRGB_U8
        .get(idx.min(LAST_INDEX))
        .copied()
        .expect("clamped index fits the nonempty sRGB table")
}
