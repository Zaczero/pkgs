use crate::geographic::lonlat::{MAX_LATITUDE, MIN_LATITUDE};
use crate::geometry::numerics::product::exact_power_of_two;
use crate::py::errors;
use crate::py::functions::location_codes::PyResult;

const SHORTLINK_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_~";
const SHORTLINK_INVALID: u8 = 0xFF;
const SHORTLINK_PADDING: u8 = 0xFE;
/// Lookup table mapping each byte to either `x3 | (y3 << 3)` (0..64),
/// `SHORTLINK_PADDING` (`-`), or `SHORTLINK_INVALID`. Legacy `@` aliases `~`.
const SHORTLINK_ALPHABET_VALUE: [u8; 256] = build_shortlink_alphabet_lut();
pub(super) const SHORTLINK_MAX_ZOOM: u8 = 22;
const SHORTLINK_ZOOM_BIAS: u8 = 8;
const SHORTLINK_MAX_DATA_BITS: u8 = SHORTLINK_MAX_ZOOM + SHORTLINK_ZOOM_BIAS;

#[expect(
    clippy::indexing_slicing,
    reason = "the const loop bounds the alphabet index and u8 bounds the 256-entry LUT; slice::get/get_mut require nightly const_index"
)]
const fn build_shortlink_alphabet_lut() -> [u8; 256] {
    let mut values = [SHORTLINK_INVALID; 256];
    values[b'-' as usize] = SHORTLINK_PADDING;
    let mut index = 0_usize;
    while index < SHORTLINK_ALPHABET.len() {
        let byte = SHORTLINK_ALPHABET[index];
        let t = index as u32;
        let x3 = (((t >> 1) & 1) | (((t >> 3) & 1) << 1) | (((t >> 5) & 1) << 2)) as u8;
        let y3 = ((t & 1) | (((t >> 2) & 1) << 1) | (((t >> 4) & 1) << 2)) as u8;
        values[byte as usize] = x3 | (y3 << 3);
        index = index.wrapping_add(1);
    }
    values[b'@' as usize] = values[b'~' as usize];
    values
}

/// OSM `short_link.rb` `encode`: 32-bit scaled coordinates interleaved
/// x-first into a Morton code, six bits per character, `-` padding for
/// partial zoom levels. `zoom` is boundary-validated to `0..=22`.
///
/// Latitude is clamped after boundary admission, then scaled directly into
/// the unsigned lattice. A direct float-to-``u32`` cast saturates the north
/// endpoint (and its rounded predecessor) at ``u32::MAX`` instead of wrapping
/// through a signed intermediate to the south pole.
pub(super) fn shortlink_encode(lon: f64, lat: f64, zoom: u8) -> String {
    let x = ((lon + 180.0) * exact_power_of_two(32) / 360.0) as i64 as u32;
    let lat = lat.clamp(MIN_LATITUDE, MAX_LATITUDE);
    let scale = exact_power_of_two(32) / 180.0;
    let y = (lat * scale - MIN_LATITUDE * scale) as u32;
    // Ruby interleaves x into the higher bit of each pair.
    let code = crate::curves::morton_interleave(y, x);
    let bits = usize::from(zoom).wrapping_add(usize::from(SHORTLINK_ZOOM_BIAS));
    let digits = bits.div_ceil(3);
    let dashes = bits % 3;
    // `zoom <= 22` -> `bits <= 30` -> at most 10 digits + 2 padding dashes = 12 bytes.
    let mut buf = [b'-'; 12];
    for (index, slot) in buf
        .get_mut(..digits)
        .expect("shortlink digits fit 12-byte stack buffer")
        .iter_mut()
        .enumerate()
    {
        let shift = 58_usize.wrapping_sub(6_usize.wrapping_mul(index));
        let digit = ((code >> shift) & 0x3F) as usize;
        *slot = *SHORTLINK_ALPHABET
            .get(digit)
            .expect("Morton digit is bounded by the shortlink alphabet");
    }
    let len = digits.wrapping_add(dashes);
    std::str::from_utf8(
        buf.get(..len)
            .expect("shortlink output fits 12-byte stack buffer"),
    )
    .expect("shortlink output is ASCII")
    .to_owned()
}

/// OSM `short_link.rb` `decode`, with the legacy ``@`` spelling of ``~``.
pub(super) fn shortlink_decode(code: &str) -> PyResult<(f64, f64, u8)> {
    let mut x = 0_u64;
    let mut y = 0_u64;
    let mut data_characters = 0_usize;
    let mut padding_mod_3 = 0_u8;
    for (pos, byte) in code.bytes().enumerate() {
        let entry = *SHORTLINK_ALPHABET_VALUE
            .get(usize::from(byte))
            .expect("u8 bytes fit the 256-entry shortlink table");
        match entry {
            packed if packed < 64 => {
                x = (x << 3) | u64::from(packed & 0x07);
                y = (y << 3) | u64::from(packed >> 3);
                // A valid string has at most isize::MAX bytes, so its scalar
                // character count cannot overflow usize.
                data_characters = data_characters.wrapping_add(1);
            },
            SHORTLINK_PADDING => {
                padding_mod_3 = padding_mod_3.wrapping_add(2) % 3;
            },
            _ => {
                let ch = code
                    .get(pos..)
                    .and_then(|tail| tail.chars().next())
                    .unwrap_or_else(|| char::from(byte));
                return Err(errors::parse_error(
                    format!("invalid OSM shortlink character {ch:?}"),
                    crate::error::ParseFormat::OsmShortlink,
                ));
            },
        }
    }
    if data_characters == 0 {
        return Err(errors::parse_error(
            "empty OSM shortlink",
            crate::error::ParseFormat::OsmShortlink,
        ));
    }
    if data_characters > usize::from(SHORTLINK_MAX_DATA_BITS / 3) {
        // 10 data characters max: zoom tops out at 22 (z = chars * 3).
        return Err(errors::parse_error(
            "OSM shortlink is too long",
            crate::error::ParseFormat::OsmShortlink,
        ));
    }
    let z = u8::try_from(data_characters)
        .expect("admitted shortlink length fits u8")
        .wrapping_mul(3);
    // Zoom is implied by the code length: 3 bits per character minus the
    // `-` padding. Encode always emits at least 3 characters (zoom 0), so a
    // shorter code cannot name a real zoom level — reject it rather than
    // underflowing the decoded zoom.
    let zoom = i16::from(z)
        .wrapping_sub(i16::from(SHORTLINK_ZOOM_BIAS))
        .wrapping_sub(i16::from(padding_mod_3));
    let Ok(zoom) = u8::try_from(zoom) else {
        return Err(errors::parse_error(
            "OSM shortlink is too short",
            crate::error::ParseFormat::OsmShortlink,
        ));
    };
    let shift = u32::from(32_u8.wrapping_sub(z));
    let x = x.wrapping_shl(shift);
    let y = y.wrapping_shl(shift);
    Ok((
        (x as f64) * 360.0 / exact_power_of_two(32) - 180.0,
        (y as f64) * 180.0 / exact_power_of_two(32) - 90.0,
        zoom,
    ))
}
