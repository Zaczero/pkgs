//! Stateful coordinate encoding into a type-guaranteed ASCII character stream.

use std::ascii::Char;

use crate::constants::{ASCII_OFFSET, CHUNK_BITS, CHUNK_MASK, CONTINUATION_BIT, PrecisionScale};
use crate::errors::{Coordinate, PolylineError};
use crate::zigzag::zigzag_encode;

const MAX_INITIAL_BYTES: usize = 1 << 16;

/// Admits the protocol's ASCII offset without a dependent alphabet-table load.
#[inline]
const fn encode_chunk(chunk: u8) -> Char {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "masked six-bit chunk (0..=63) plus ASCII_OFFSET (63) is at most 126"
    )]
    let byte = (chunk & 0x3F) + ASCII_OFFSET;
    Char::from_u8(byte).expect("six-bit Polyline chunks encode as ASCII")
}

fn encode_value(out: &mut Vec<Char>, delta: i32) {
    let mut value = zigzag_encode(delta);
    while value >= u32::from(CONTINUATION_BIT) {
        let chunk = ((value as u8) & CHUNK_MASK) | CONTINUATION_BIT;
        out.push(encode_chunk(chunk));
        value >>= CHUNK_BITS;
    }
    out.push(encode_chunk(value as u8));
}

fn encode_coordinate(
    out: &mut Vec<Char>,
    coordinate_value: f64,
    scale: f64,
    previous: i32,
    index: usize,
    coordinate: Coordinate,
) -> Result<i32, PolylineError> {
    let scaled = coordinate_value * scale;
    // `f64::round` preserves this codec's half-away-from-zero rule.
    let rounded = scaled.round();
    if !rounded.is_finite() || rounded < f64::from(i32::MIN) || rounded > f64::from(i32::MAX) {
        return Err(PolylineError::CoordinateOutOfRange { index, coordinate });
    }

    let current = rounded as i32;
    let delta = current
        .checked_sub(previous)
        .ok_or(PolylineError::CoordinateDeltaOutOfRange { index, coordinate })?;
    encode_value(out, delta);
    Ok(current)
}

pub(crate) struct Encoder {
    out: Vec<Char>,
    scale: f64,
    last_lat: i32,
    last_lon: i32,
}

impl Encoder {
    pub(crate) fn new(scale: &PrecisionScale, point_hint: usize) -> Self {
        // A provider can report many more points than it yields. Only grow beyond
        // the initial estimate as we emit chunks.
        let capacity = point_hint.saturating_mul(12).min(MAX_INITIAL_BYTES);
        Self {
            out: Vec::with_capacity(capacity),
            scale: scale.scale,
            last_lat: 0,
            last_lon: 0,
        }
    }

    pub(crate) fn push<const LATLON: bool>(
        &mut self,
        (first, second): (f64, f64),
        index: usize,
    ) -> Result<(), PolylineError> {
        let (lat_f, lon_f) = if LATLON {
            (first, second)
        } else {
            (second, first)
        };

        self.last_lat = encode_coordinate(
            &mut self.out,
            lat_f,
            self.scale,
            self.last_lat,
            index,
            Coordinate::Latitude,
        )?;
        self.last_lon = encode_coordinate(
            &mut self.out,
            lon_f,
            self.scale,
            self.last_lon,
            index,
            Coordinate::Longitude,
        )?;
        Ok(())
    }

    pub(crate) fn finish(self) -> Vec<Char> {
        self.out
    }
}
