//! BlurHash field admission, component decoding and RGB reconstruction.

use std::hint::unlikely;
use std::mem::MaybeUninit;
use std::num::{NonZeroU8, NonZeroUsize};
use std::simd::num::SimdFloat as _;

use crate::color::{
    BLUE, ComponentVectors, GREEN, LANES, MAX_COMPONENTS, RED, V4, component_vectors, row_vectors,
};
use crate::errors::BlurhashError;
use crate::{RgbDimensions, base83, cos, srgb};

const AC_QUANT_LEVELS: usize = 19;
const MAX_COMPONENTS_U8: u8 = MAX_COMPONENTS as u8;
const MAX_SIZE_FLAG: u8 = MAX_COMPONENTS_U8 * MAX_COMPONENTS_U8;
const MAX_DC_VALUE: u32 = 0x00FF_FFFF;
const AC_QUANT_LEVELS_U32: u32 = AC_QUANT_LEVELS as u32;
const AC_QUANT_LEVELS_SQUARED: u32 = AC_QUANT_LEVELS_U32 * AC_QUANT_LEVELS_U32;
const AC_VALUE_LIMIT: u32 = AC_QUANT_LEVELS_SQUARED * AC_QUANT_LEVELS_U32;

const AC_DECODE_SCALE: [f32; AC_QUANT_LEVELS] = {
    let mut table = [0.0; AC_QUANT_LEVELS];
    let mut quant = 0_usize;
    while let Some(slot) = table.get_mut(quant) {
        let scaled = (quant as f32 - 9.0) / 9.0;
        *slot = if scaled < 0.0 {
            -(scaled * scaled)
        } else {
            scaled * scaled
        };
        quant = quant
            .checked_add(1)
            .expect("quantization table cursor fits usize");
    }
    table
};

pub(crate) struct DecodeLayout {
    pub(crate) num_x: NonZeroU8,
    pub(crate) num_y: NonZeroU8,
    num_components: u8,
    max_value: f32,
    punch: f64,
}

/// Fully validated BlurHash ready for infallible RGB rendering.
pub(crate) struct DecodedHash {
    layout: DecodeLayout,
    colors: ComponentVectors,
}

impl DecodedHash {
    pub(crate) const fn num_x(&self) -> NonZeroU8 {
        self.layout.num_x
    }

    pub(crate) const fn num_y(&self) -> NonZeroU8 {
        self.layout.num_y
    }

    pub(crate) fn is_flat(&self) -> bool {
        self.layout.num_components == 1 || self.layout.punch == 0.0
    }

    /// Renders every RGB byte into `out_pixels` after validation has already succeeded.
    pub(crate) fn render_rgb_into(
        &self,
        dimensions: &RgbDimensions,
        out_pixels: &mut [MaybeUninit<u8>],
    ) -> Result<(), BlurhashError> {
        validate_output_buffer(dimensions.rgb_len(), out_pixels)?;
        if self.is_flat() {
            let rgb = self.colors.each_ref().map(|channel| {
                srgb::linear_to_srgb_u8(
                    *channel
                        .first()
                        .expect("the component grid includes DC")
                        .as_array()
                        .first()
                        .expect("a component vector includes its first lane"),
                )
            });
            let (pixels, []) = out_pixels.as_chunks_mut::<3>() else {
                unreachable!("the output buffer contains whole RGB pixels")
            };
            pixels.fill(rgb.map(MaybeUninit::new));
            return Ok(());
        }
        #[expect(
            clippy::float_cmp,
            reason = "exact unit contrast preserves the original DC accumulation order"
        )]
        if self.layout.punch == 1.0 {
            render_pixels::<false>(
                dimensions.width(),
                dimensions.height(),
                out_pixels,
                &self.layout,
                &self.colors,
                [0.0; 3],
            );
        } else {
            let mut colors = self.colors;
            let mut dc = [0.0; 3];
            for (channel, dc) in colors.iter_mut().zip(&mut dc) {
                let constant = channel
                    .first_mut()
                    .expect("the component grid includes DC")
                    .as_mut_array()
                    .first_mut()
                    .expect("a component vector includes its first lane");
                *dc = *constant;
                *constant = 0.0;
            }
            render_pixels::<true>(
                dimensions.width(),
                dimensions.height(),
                out_pixels,
                &self.layout,
                &colors,
                dc,
            );
        }
        Ok(())
    }
}

/// Fully parses and validates `bytes` and `punch` before any output pixel allocation.
pub(crate) fn decode_hash(bytes: &[u8], punch: f64) -> Result<DecodedHash, BlurhashError> {
    let layout = decode_layout(bytes, punch)?;
    let colors = decode_component_vectors(bytes, &layout)?;
    Ok(DecodedHash { layout, colors })
}

pub(crate) fn decode_layout(bytes: &[u8], punch: f64) -> Result<DecodeLayout, BlurhashError> {
    if !punch.is_finite() || punch < 0.0 {
        return Err(BlurhashError::InvalidPunch);
    }
    if unlikely(bytes.len() < 6) {
        return Err(BlurhashError::BlurhashLengthMismatch {
            expected: 6,
            got: bytes.len(),
        });
    }

    let Some(&[size_byte, max_value_byte]) = bytes.first_chunk::<2>() else {
        return Err(BlurhashError::BlurhashMalformed { index: 0 });
    };
    let Some(size_flag) = base83::decode_byte(size_byte) else {
        return Err(BlurhashError::BlurhashMalformed { index: 0 });
    };
    if unlikely(size_flag >= MAX_SIZE_FLAG) {
        return Err(BlurhashError::BlurhashMalformed { index: 0 });
    }
    let num_y = NonZeroU8::new(
        (size_flag / MAX_COMPONENTS_U8)
            .checked_add(1)
            .expect("base83 size fits u8"),
    )
    .expect("component count is positive");
    let num_x = NonZeroU8::new(
        (size_flag % MAX_COMPONENTS_U8)
            .checked_add(1)
            .expect("base83 size fits u8"),
    )
    .expect("component count is positive");
    let num_components = num_x
        .get()
        .checked_mul(num_y.get())
        .expect("base83 component grid fits u8");
    let expected_len = usize::from(num_components)
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(4))
        .expect("base83 field count fits usize");

    if unlikely(bytes.len() != expected_len) {
        return Err(BlurhashError::BlurhashLengthMismatch {
            expected: expected_len,
            got: bytes.len(),
        });
    }

    let Some(quantised_max_value) = base83::decode_byte(max_value_byte) else {
        return Err(BlurhashError::BlurhashMalformed { index: 1 });
    };
    let quantised_max_value = f32::from(quantised_max_value);
    let max_value = (quantised_max_value + 1.0) / 166.0;

    Ok(DecodeLayout {
        num_x,
        num_y,
        num_components,
        max_value,
        punch,
    })
}

const fn validate_output_buffer(
    expected_len: usize,
    out_pixels: &[MaybeUninit<u8>],
) -> Result<(), BlurhashError> {
    if out_pixels.len() != expected_len {
        return Err(BlurhashError::InvalidRGBBufferLength {
            expected: expected_len,
            got: out_pixels.len(),
        });
    }
    Ok(())
}

fn decode_component_vectors(
    bytes: &[u8],
    layout: &DecodeLayout,
) -> Result<ComponentVectors, BlurhashError> {
    let mut colors = component_vectors();
    let Some((&[_, _, dc0, dc1, dc2, dc3], ac_bytes)) = bytes.split_first_chunk::<6>() else {
        unreachable!("layout validation ensures a six-character header")
    };
    let Some(dc_value) = base83::decode_array(&[dc0, dc1, dc2, dc3]) else {
        return Err(BlurhashError::BlurhashMalformed { index: 2 });
    };
    if unlikely(dc_value > MAX_DC_VALUE) {
        return Err(BlurhashError::BlurhashMalformed { index: 2 });
    }
    set_component(
        &mut colors[RED],
        0,
        0,
        srgb::srgb_u8_to_linear((dc_value >> 16) as u8),
    );
    set_component(
        &mut colors[GREEN],
        0,
        0,
        srgb::srgb_u8_to_linear(((dc_value >> 8) & 255) as u8),
    );
    set_component(
        &mut colors[BLUE],
        0,
        0,
        srgb::srgb_u8_to_linear((dc_value & 255) as u8),
    );

    let (ac_pairs, []) = ac_bytes.as_chunks::<2>() else {
        unreachable!("layout validation ensures every AC component has two characters")
    };
    let num_x = NonZeroUsize::from(layout.num_x);
    let blocks = num_x.get().div_ceil(LANES);
    for (ac_index, value_bytes) in ac_pairs.iter().enumerate() {
        let idx = ac_index
            .checked_add(1)
            .expect("component index fits admitted hash");
        let start = idx
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(4))
            .expect("component offset fits admitted hash");
        let Some(value) = base83::decode_array(value_bytes) else {
            return Err(BlurhashError::BlurhashMalformed { index: start });
        };
        if unlikely(value >= AC_VALUE_LIMIT) {
            return Err(BlurhashError::BlurhashMalformed { index: start });
        }

        let quant_r = (value / AC_QUANT_LEVELS_SQUARED) as usize;
        let quant_g = ((value / AC_QUANT_LEVELS_U32) % AC_QUANT_LEVELS_U32) as usize;
        let quant_b = (value % AC_QUANT_LEVELS_U32) as usize;

        let i = idx % num_x;
        let slot = (idx / num_x)
            .checked_mul(blocks)
            .and_then(|base| base.checked_add(i / LANES))
            .expect("component slot fits admitted grid");
        let lane = i % LANES;

        let (r, g, b) = (
            decode_scale(quant_r) * layout.max_value,
            decode_scale(quant_g) * layout.max_value,
            decode_scale(quant_b) * layout.max_value,
        );

        set_component(&mut colors[RED], slot, lane, r);
        set_component(&mut colors[GREEN], slot, lane, g);
        set_component(&mut colors[BLUE], slot, lane, b);
    }

    Ok(colors)
}

const fn decode_scale(quant: usize) -> f32 {
    AC_DECODE_SCALE
        .get(quant)
        .copied()
        .expect("validated AC quantization fits the scale table")
}

fn set_component(channel: &mut [V4], slot: usize, lane: usize, value: f32) {
    let Some(value_slot) = channel
        .get_mut(slot)
        .and_then(|vector| vector.as_mut_array().get_mut(lane))
    else {
        unreachable!("validated component coordinates fit fixed vector storage")
    };
    *value_slot = value;
}

fn render_pixels<const SCALE_AC: bool>(
    width: usize,
    height: usize,
    out_pixels: &mut [MaybeUninit<u8>],
    layout: &DecodeLayout,
    colors: &ComponentVectors,
    dc: [f32; 3],
) {
    let blocks = NonZeroUsize::from(layout.num_x).get().div_ceil(LANES);
    match blocks {
        1 => {
            render_pixels_with_blocks::<1, SCALE_AC>(width, height, out_pixels, layout, colors, dc);
        },
        2 => {
            render_pixels_with_blocks::<2, SCALE_AC>(width, height, out_pixels, layout, colors, dc);
        },
        3 => {
            render_pixels_with_blocks::<3, SCALE_AC>(width, height, out_pixels, layout, colors, dc);
        },
        _ => unreachable!("component counts are decoded from one base83 size byte"),
    }
}

fn render_pixels_with_blocks<const BLOCKS: usize, const SCALE_AC: bool>(
    width: usize,
    height: usize,
    out_pixels: &mut [MaybeUninit<u8>],
    layout: &DecodeLayout,
    colors: &ComponentVectors,
    dc: [f32; 3],
) {
    let num_x = NonZeroUsize::from(layout.num_x).get();
    let num_y = NonZeroUsize::from(layout.num_y).get();
    debug_assert_eq!(num_x.div_ceil(LANES), BLOCKS);

    let cos_y = cos::cos_axis_cached(height, num_y);
    let cos_y_rows = cos_y.chunks_exact(num_y);
    assert_eq!(cos_y_rows.len(), height);
    let cos_x_simd = cos::cos_axis_simd_cached(width, num_x);
    let (cos_x_pixels, []) = cos_x_simd.as_chunks::<BLOCKS>() else {
        unreachable!("cosine cache rows are generated with the selected block count")
    };
    assert_eq!(cos_x_pixels.len(), width);
    let zero = V4::splat(0.0);

    // Separable basis:
    //
    //   pixel[x,y] = sum_i cos_x[x,i] * (sum_j colors[i,j] * cos_y[y,j])
    for (cos_y_row, out_row) in cos_y_rows
        .zip(out_pixels.chunks_exact_mut(width.checked_mul(3).expect("RGB row size was admitted")))
    {
        let mut row = row_vectors();
        #[expect(
            clippy::arithmetic_side_effects,
            reason = "this accumulates the separable BlurHash cosine basis"
        )]
        for (target, source) in row.iter_mut().zip(colors) {
            for (source_chunk, &cos_y_value) in source.as_chunks::<BLOCKS>().0.iter().zip(cos_y_row)
            {
                let cos_y_vector = V4::splat(cos_y_value);
                for (target, &source) in target.iter_mut().zip(source_chunk) {
                    *target += source * cos_y_vector;
                }
            }
        }

        let (pixels, []) = out_row.as_chunks_mut::<3>() else {
            unreachable!("output rows are validated to contain whole pixels")
        };
        let (cos_x_pixels, pixels) = if BLOCKS == 1 && !SCALE_AC {
            let (basis_quads, basis_tail) = cos_x_pixels.as_chunks::<LANES>();
            let (pixel_quads, pixel_tail) = pixels.as_chunks_mut::<LANES>();
            for (basis, out) in basis_quads.iter().zip(pixel_quads) {
                let [a, b, c, d] = basis
                    .each_ref()
                    .map(|pixel| *pixel.first().expect("the cosine basis includes one block"));
                // Transpose from one pixel per vector to one component per vector.
                let (ac_lo, ac_hi) = a.interleave(c);
                let (bd_lo, bd_hi) = b.interleave(d);
                let (_, x1) = ac_lo.interleave(bd_lo);
                let (x2, x3) = ac_hi.interleave(bd_hi);
                let [r, g, b] = row.map(|[channel, ..]| {
                    let [c0, c1, c2, c3] = channel.to_array().map(V4::splat);
                    // The first basis column is cos(0) = 1. Keep component order;
                    // dropping the initial +0 can only change a zero's sign.
                    #[expect(
                        clippy::arithmetic_side_effects,
                        reason = "this reduces one cosine block in component order"
                    )]
                    let values = c0 + x1 * c1 + x2 * c2 + x3 * c3;
                    srgb::linear_to_srgb_quad(values)
                });
                for (pixel, (r, (g, b))) in
                    out.iter_mut().zip(r.into_iter().zip(g.into_iter().zip(b)))
                {
                    *pixel = [r, g, b].map(MaybeUninit::new);
                }
            }
            (basis_tail, pixel_tail)
        } else {
            (cos_x_pixels, pixels)
        };
        for (cos_x_pixel, pixel) in cos_x_pixels.iter().zip(pixels) {
            let mut acc_r = zero;
            let mut acc_g = zero;
            let mut acc_b = zero;
            let [red, green, blue] = &row;
            #[expect(
                clippy::arithmetic_side_effects,
                reason = "this reduces the separable BlurHash cosine basis into one pixel"
            )]
            for (((&red, &green), &blue), &basis_x) in
                red.iter().zip(green).zip(blue).zip(cos_x_pixel)
            {
                acc_r += red * basis_x;
                acc_g += green * basis_x;
                acc_b += blue * basis_x;
            }

            let mut r = acc_r.reduce_sum();
            let mut g = acc_g.reduce_sum();
            let mut b = acc_b.reduce_sum();
            if SCALE_AC {
                // Scale after the bounded AC sum so finite binary64 punch
                // values cannot overflow coefficients or erase the DC term.
                let scale = |value, dc| {
                    (f64::from(value) * layout.punch + f64::from(dc)).clamp(0.0, 1.0) as f32
                };
                let [dc_r, dc_g, dc_b] = dc;
                r = scale(r, dc_r);
                g = scale(g, dc_g);
                b = scale(b, dc_b);
            }
            *pixel = to_srgb_pixel([r, g, b]);
        }
    }
}

fn to_srgb_pixel(rgb: [f32; 3]) -> [MaybeUninit<u8>; 3] {
    rgb.map(|channel| MaybeUninit::new(srgb::linear_to_srgb_u8(channel)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_rgb_byte_is_initialized_before_publication() {
        // Red DC and neutral AC: the answer is known for any grid or contrast.
        for hash in [
            "00TI:j",
            "10TI:jfQ",
            "40TI:jfQfQfQfQ",
            "80TI:jfQfQfQfQfQfQfQfQ",
        ] {
            for punch in [0.0, 1.0, 0.5] {
                let decoded = decode_hash(hash.as_bytes(), punch).unwrap();
                for width in [3, 4, 5] {
                    let dims = RgbDimensions::new(width, 3).unwrap();
                    let mut buf = vec![MaybeUninit::uninit(); dims.rgb_len()];
                    decoded.render_rgb_into(&dims, &mut buf).unwrap();
                    // SAFETY: success promises every RGB byte is initialized. Under
                    // Miri this covers a tail alone, a whole quad and both together.
                    let rgb = unsafe { buf.assume_init_ref() };
                    assert_eq!(rgb, [255, 0, 0].repeat(width * 3));
                }
            }
        }
    }

    #[test]
    fn packed_and_tail_pixels_keep_basis_order_across_rows() {
        let dims = RgbDimensions::new(7, 2).unwrap();
        let decoded = decode_hash(b"LEHV6nWB2yk8pyo0adR*.7kCMdnj", 1.0).unwrap();
        let mut buf = vec![MaybeUninit::uninit(); dims.rgb_len()];
        decoded.render_rgb_into(&dims, &mut buf).unwrap();
        // SAFETY: successful rendering initializes both complete RGB rows.
        let rgb = unsafe { buf.assume_init_ref() };
        assert_eq!(rgb, [
            135, 164, 177, 146, 167, 177, 166, 175, 176, 180, 179, 173, 179, 178, 171, 164, 173,
            173, 146, 168, 178, 120, 148, 162, 129, 142, 154, 145, 131, 133, 157, 124, 111, 156,
            128, 111, 146, 138, 134, 132, 145, 157,
        ]);
    }

    #[test]
    fn rejects_reserved_size_flags_and_out_of_range_dc() {
        // Base83 digits 81 ('}') and 82 ('~') would encode 10 vertical components.
        assert!(matches!(
            decode_hash(b"}000000000000000000000000", 1.0),
            Err(BlurhashError::BlurhashMalformed { index: 0 })
        ));
        assert!(matches!(
            decode_hash(b"~000000000000000000000000", 1.0),
            Err(BlurhashError::BlurhashMalformed { index: 0 })
        ));
        assert!(matches!(
            decode_hash(b"00~~~~", 1.0),
            Err(BlurhashError::BlurhashMalformed { index: 2 })
        ));
    }
}
