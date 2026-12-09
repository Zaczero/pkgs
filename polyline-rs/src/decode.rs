//! Signed wire-varint admission and checked coordinate reconstruction.

use std::hint::cold_path;

use crate::constants::{ASCII_OFFSET, CHUNK_BITS, CHUNK_MASK, CONTINUATION_BIT, precision_scale};
use crate::errors::PolylineError;
use crate::zigzag::zigzag_decode;

const MAX_CHUNK: u8 = CHUNK_MASK | CONTINUATION_BIT;
const MAX_SHIFT: u32 = u32::BITS - 2;
const MAX_INITIAL_CAPACITY: usize = 1 << 16;

fn decode_next_value(bytes: &[u8], pos: &mut usize) -> Result<i32, PolylineError> {
    let start = *pos;
    let mut value = 0_u32;
    let mut shift = 0_u32;

    while shift < u32::BITS {
        let index = *pos;
        let Some(&byte) = bytes.get(index) else {
            cold_path();
            return Err(PolylineError::UnterminatedPolylineValue { index: start });
        };
        *pos = index.checked_add(1).expect("byte cursor fits slice length");

        let Some(b) = byte
            .checked_sub(ASCII_OFFSET)
            .filter(|&chunk| chunk <= MAX_CHUNK)
        else {
            cold_path();
            return Err(PolylineError::InvalidPolylineByte { index, byte });
        };

        if shift == MAX_SHIFT && b > 0b11 {
            cold_path();
            return Err(PolylineError::PolylineValueOverflow { index: start });
        }

        value |= u32::from(b & CHUNK_MASK) << shift;

        if (b & CONTINUATION_BIT) == 0 {
            return Ok(zigzag_decode(value));
        }

        shift = shift
            .checked_add(CHUNK_BITS)
            .expect("shift advances by five up to 35");
    }

    cold_path();
    Err(PolylineError::PolylineValueOverflow { index: start })
}

pub(crate) fn decode<const LATLON: bool>(
    line: &str,
    precision: i32,
) -> Result<Vec<(f64, f64)>, PolylineError> {
    let scale =
        precision_scale(precision).ok_or(PolylineError::PrecisionOutOfRange { precision })?;

    let bytes = line.trim().as_bytes();
    let mut pos = 0_usize;
    let mut last_lat = 0_i32;
    let mut last_lon = 0_i32;
    // Cap speculative upfront capacity so huge malformed strings fail without over-allocating.
    let mut out = Vec::with_capacity((bytes.len() / 6).min(MAX_INITIAL_CAPACITY));

    while pos < bytes.len() {
        let coord_index = pos;
        let dlat = decode_next_value(bytes, &mut pos)?;
        let dlon = decode_next_value(bytes, &mut pos).map_err(|error| {
            if let PolylineError::UnterminatedPolylineValue { .. } = error {
                PolylineError::IncompletePolylineCoordinate { index: coord_index }
            } else {
                error
            }
        })?;
        let Some(next_lat) = last_lat.checked_add(dlat) else {
            cold_path();
            return Err(PolylineError::CoordinateOverflow { index: coord_index });
        };
        let Some(next_lon) = last_lon.checked_add(dlon) else {
            cold_path();
            return Err(PolylineError::CoordinateOverflow { index: coord_index });
        };
        last_lat = next_lat;
        last_lon = next_lon;

        let lat = f64::from(last_lat) * scale.inverse_scale;
        let lon = f64::from(last_lon) * scale.inverse_scale;
        out.push(if LATLON { (lat, lon) } else { (lon, lat) });
    }

    Ok(out)
}
