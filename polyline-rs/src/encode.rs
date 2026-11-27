//! Stateful coordinate encoding into a type-guaranteed ASCII character stream.

use std::ascii::Char;

use crate::constants::{ASCII_OFFSET, CHUNK_BITS, CHUNK_MASK, CONTINUATION_BIT, PrecisionScale};
use crate::errors::{Coordinate, PolylineError};
use crate::zigzag::zigzag_encode;

const ZERO_CHAR: Char = Char::from_u8(ASCII_OFFSET).expect("polyline ASCII offset is valid ASCII");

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
    let mut buf = [ZERO_CHAR; 7];
    let mut len = 0_usize;
    while value >= u32::from(CONTINUATION_BIT) {
        let chunk = ((value as u8) & CHUNK_MASK) | CONTINUATION_BIT;
        *buf.get_mut(len)
            .expect("32-bit zigzag value fits in 7 five-bit chunks") = encode_chunk(chunk);
        len = len
            .checked_add(1)
            .expect("encoded chunk count fits within 7");
        value >>= CHUNK_BITS;
    }
    *buf.get_mut(len)
        .expect("32-bit zigzag value fits in 7 five-bit chunks") = encode_chunk(value as u8);
    len = len
        .checked_add(1)
        .expect("encoded chunk count fits within 7");
    out.extend_from_slice(buf.get(..len).expect("encoded chunk count is at most 7"));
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
    pub(crate) fn new(scale: &PrecisionScale, capacity: usize) -> Self {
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
