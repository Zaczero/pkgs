//! HPACK Huffman coding with checked output admission and initialized-byte publication.

mod table;

use std::mem::MaybeUninit;

use bytes::{BufMut as _, BytesMut};

use crate::hpack::DecoderError;
use crate::hpack::huffman::table::{DECODE_TABLE, ENCODE_TABLE, MAX_CODE_BITS};

const MAYBE_EOS: u8 = 1;
const DECODED: u8 = 2;
const ERROR: u8 = 4;
const MIN_CODE_BITS: usize = 5;
const ENCODE_CODE_MASK: u64 = u32::MAX as u64;
const ENCODE_LENGTH_SHIFT: u32 = u32::BITS;

// Compile-time soundness proofs for the unchecked table lookups and raw output
// cursors below:
// 1. Every RFC 7541 code in `ENCODE_TABLE` has width in `MIN_CODE_BITS..=MAX_CODE_BITS`
//    (`5..=30`), guaranteeing both the `bits_left` accumulator bounds in
//    `encode_with_len` and the minimum 5-bit-per-symbol bound.
// 2. Every non-error path through `DECODE_TABLE` from state `0` satisfies
//    `5 * emitted - 4 * nibbles <= 0` (Bellman-Ford upper bound `excess[s] <= 0`),
//    proving that `2 * src.len()` nibbles can never emit more than
//    `floor(8 * src.len() / 5) <= capacity` symbols.
#[expect(
    clippy::indexing_slicing,
    reason = "compile-time table verification over fixed-size arrays"
)]
const _: () = {
    assert!(DECODE_TABLE.len() == 256);
    assert!(ENCODE_TABLE.len() >= 256);

    let mut i = 0;
    while i < ENCODE_TABLE.len() {
        let len = (ENCODE_TABLE[i] >> ENCODE_LENGTH_SHIFT) as usize;
        assert!(len >= MIN_CODE_BITS && len <= MAX_CODE_BITS);
        i += 1;
    }

    let mut excess = [i32::MIN; 256];
    excess[0] = 0;
    let mut changed = true;
    while changed {
        changed = false;
        let mut state = 0;
        while state < 256 {
            let cur = excess[state];
            if cur != i32::MIN {
                let mut nibble = 0;
                while nibble < 16 {
                    let entry = DecodeEntry(DECODE_TABLE[state][nibble]);
                    let flags = entry.flags();
                    if flags & ERROR == 0 {
                        let delta = if flags & DECODED != 0 { 1 } else { -4 };
                        let candidate = cur + delta;
                        assert!(candidate <= 0);
                        let next = entry.next() as usize;
                        if candidate > excess[next] {
                            excess[next] = candidate;
                            changed = true;
                        }
                    }
                    nibble += 1;
                }
            }
            state += 1;
        }
    }
};

#[derive(Clone, Copy)]
struct DecodeEntry(u32);

impl DecodeEntry {
    #[inline]
    const fn next(self) -> u8 {
        (self.0 & 0xFF) as u8
    }

    #[inline]
    const fn symbol(self) -> u8 {
        (self.0 >> 8) as u8
    }

    #[inline]
    const fn flags(self) -> u8 {
        (self.0 >> 16) as u8
    }
}

pub(crate) fn decode(src: &[u8], buf: &mut BytesMut) -> Result<BytesMut, DecoderError> {
    let mut state = 0_u8;
    let mut maybe_eos = true;

    // Divide before multiplying: the bit count can overflow even when its
    // decoded-byte bound fits. The final partial group needs at most eight bytes.
    let groups = src.len() / MIN_CODE_BITS;
    let tail = (src.len() % MIN_CODE_BITS)
        .checked_mul(8)
        .expect("partial code group fits usize")
        .div_ceil(MIN_CODE_BITS);
    let capacity = groups
        .checked_mul(8)
        .and_then(|bytes| bytes.checked_add(tail))
        .expect("Huffman bound for an admitted slice fits usize");
    // Reserve one extra sentinel slot so branchless writes into `*out` remain
    // strictly in-bounds even when `out` has already reached `start + capacity`.
    let reserve_len = capacity
        .checked_add(1)
        .expect("Huffman bound plus branchless sentinel fits usize");
    buf.reserve(reserve_len);

    // Derive a single raw write cursor from the full spare-capacity slice so
    // its provenance covers all `>= capacity + 1` bytes and stores do not
    // force LLVM to reload `BytesMut`'s header fields on every nibble.
    let start = buf.spare_capacity_mut().as_mut_ptr();
    let mut out = start;

    for &byte in src {
        let entry = decode_entry(state, byte >> 4);
        let flags = entry.flags();
        if flags & ERROR != 0 {
            return Err(DecoderError::InvalidHuffmanCode);
        }
        // SAFETY: The compile-time `DECODE_TABLE` proof guarantees that across
        // all `2 * src.len()` nibbles at most `floor(8 * src.len() / 5) <= capacity`
        // transitions set `DECODED`. Because `buf.reserve(capacity + 1)` gives
        // `start` exclusive write provenance over at least `capacity + 1` bytes,
        // `out` is always within `start..=start.add(capacity)`, so writing one
        // `MaybeUninit<u8>` at `out` and advancing by `0` or `1` stays strictly
        // in-bounds of the spare-capacity allocation.
        unsafe {
            out.write(MaybeUninit::new(entry.symbol()));
            out = out.add(usize::from((flags & DECODED) != 0));
        }
        state = entry.next();

        let entry = decode_entry(state, byte & 0x0F);
        let flags = entry.flags();
        if flags & ERROR != 0 {
            return Err(DecoderError::InvalidHuffmanCode);
        }
        // SAFETY: Same bound and provenance argument as the high nibble above.
        unsafe {
            out.write(MaybeUninit::new(entry.symbol()));
            out = out.add(usize::from((flags & DECODED) != 0));
        }
        state = entry.next();
        maybe_eos = flags & MAYBE_EOS != 0;
    }

    if state != 0 && !maybe_eos {
        return Err(DecoderError::InvalidHuffmanCode);
    }

    // SAFETY: `start` and `out` point into the same `buf` spare-capacity
    // allocation and `out >= start` because `out` only advances forward.
    let decoded_len = unsafe { out.offset_from_unsigned(start) };
    debug_assert!(decoded_len <= capacity);
    // SAFETY: Every byte in `0..decoded_len` was initialized via `out.write`
    // immediately before `out` advanced past it, and `decoded_len <= capacity`
    // is within `buf`'s reserved spare capacity.
    unsafe {
        buf.advance_mut(decoded_len);
    }

    Ok(buf.split())
}

#[inline]
const fn decode_entry(state: u8, nibble: u8) -> DecodeEntry {
    // SAFETY: `DECODE_TABLE` has shape `[[u32; 16]; 256]`; `state as usize` is
    // in `0..256` and `(nibble & 0x0F) as usize` is in `0..16`.
    let raw = unsafe {
        *DECODE_TABLE
            .get_unchecked(state as usize)
            .get_unchecked((nibble & 0x0F) as usize)
    };
    DecodeEntry(raw)
}

pub(crate) fn encoded_len(src: &[u8]) -> usize {
    // Each chunk's bit count fits usize; the complete count fits u128 because
    // a slice has at most isize::MAX bytes and each code fits MAX_CODE_BITS.
    let bit_len = src
        .chunks(usize::MAX / MAX_CODE_BITS)
        .map(|chunk| {
            chunk
                .iter()
                .map(|&byte| (encode_entry(byte) >> ENCODE_LENGTH_SHIFT) as usize)
                .sum::<usize>() as u128
        })
        .sum::<u128>();
    usize::try_from(bit_len.div_ceil(8)).expect("Huffman encoded byte length fits usize")
}

#[cfg(test)]
pub(crate) fn encode(src: &[u8], dst: &mut BytesMut) {
    // SAFETY: `encoded_len(src)` is the exact Huffman byte length of `src`.
    unsafe {
        encode_with_len(src, encoded_len(src), dst);
    }
}

/// Encode `src` into `dst` using a caller-computed `encoded_len`.
///
/// # Safety
///
/// `encoded_len` must be at least `encoded_len(src)` (specifically equal to
/// [`encoded_len`]) so the reserved spare capacity covers every byte emitted by
/// `src`.
pub(crate) unsafe fn encode_with_len(src: &[u8], encoded_len: usize, dst: &mut BytesMut) {
    dst.reserve(encoded_len);
    let start = dst.spare_capacity_mut().as_mut_ptr();
    let mut out = start;

    let mut bits: u64 = 0;
    // Loop invariant: `bits_left` is in `33..=40` at the top of every iteration.
    let mut bits_left = 40_u32;

    for &byte in src {
        let packed = encode_entry(byte);
        let code_bits = (packed >> ENCODE_LENGTH_SHIFT) as u32;
        let code = packed & ENCODE_CODE_MASK;
        // `bits_left` is in `33..=40` and `code_bits` is in `5..=30` (proved in
        // const above), so the difference is always in `3..=35`.
        bits_left = bits_left.wrapping_sub(code_bits);
        bits |= code << bits_left;

        while bits_left <= 32 {
            // SAFETY: Caller guarantees `encoded_len >= encoded_len(src)`, and
            // `dst.reserve(encoded_len)` gives `start` exclusive write
            // provenance over at least `encoded_len` bytes. Every emitted byte
            // consumes 8 of the total bits counted by `encoded_len(src)`, so
            // `out` stays strictly within `start..start.add(encoded_len)`.
            unsafe {
                out.write(MaybeUninit::new((bits >> 32) as u8));
                out = out.add(1);
            }
            bits <<= 8;
            // `bits_left <= 32`, so adding 8 stays in `11..=40`.
            bits_left = bits_left.wrapping_add(8);
        }
    }

    if bits_left != 40 {
        // `bits_left` is in `33..=39`, so `1_u64 << bits_left` is nonzero and
        // subtracting 1 sets the low `bits_left` EOS padding bits to 1.
        bits |= (1_u64 << bits_left).wrapping_sub(1);
        // SAFETY: A nonzero trailing bit remainder (`bits_left != 40`) accounts
        // for the final `div_ceil(8)` byte in `encoded_len(src)`, so `out` is
        // at `start.add(encoded_len - 1)` and writing plus advancing by 1 stays
        // within the reserved spare-capacity allocation.
        unsafe {
            out.write(MaybeUninit::new((bits >> 32) as u8));
            out = out.add(1);
        }
    }

    // SAFETY: `start` and `out` point into the same `dst` spare-capacity
    // allocation with `out >= start`.
    let written = unsafe { out.offset_from_unsigned(start) };
    debug_assert_eq!(written, encoded_len);
    // SAFETY: Exactly `written` bytes in `0..written` were initialized into
    // `dst`'s reserved spare capacity.
    unsafe {
        dst.advance_mut(written);
    }
}

#[inline]
const fn encode_entry(byte: u8) -> u64 {
    // SAFETY: `ENCODE_TABLE` has 257 entries (asserted `>= 256` in const above),
    // so every `u8` index `0..=255` is strictly in-bounds.
    unsafe { *ENCODE_TABLE.get_unchecked(byte as usize) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_bytes(src: &[u8]) -> Result<BytesMut, DecoderError> {
        let mut buf = BytesMut::new();
        decode(src, &mut buf)
    }

    #[test]
    fn decode_single_byte() {
        assert_eq!("o", decode_bytes(&[0b0011_1111]).unwrap());
        assert_eq!("0", decode_bytes(&[7]).unwrap());
        assert_eq!("A", decode_bytes(&[(0x21 << 2) + 3]).unwrap());
    }

    #[test]
    fn single_char_multi_byte() {
        assert_eq!("#", decode_bytes(&[255, 160 + 15]).unwrap());
        assert_eq!("$", decode_bytes(&[255, 200 + 7]).unwrap());
        assert_eq!("\x0a", decode_bytes(&[255, 255, 255, 240 + 3]).unwrap());
    }

    #[test]
    fn multi_char() {
        assert_eq!("!0", decode_bytes(&[254, 1]).unwrap());
        assert_eq!(" !", decode_bytes(&[0b0101_0011, 0b1111_1000]).unwrap());
    }

    #[test]
    fn encoded_length_matches_actual_output() {
        let all_bytes: Vec<u8> = (u8::MIN..=u8::MAX).collect();
        for data in [&b""[..], &b"custom-key"[..], all_bytes.as_slice()] {
            let mut dst = BytesMut::new();
            encode(data, &mut dst);

            assert_eq!(encoded_len(data), dst.len());
        }
    }

    #[test]
    fn decode_reserve_bound_matches_shortest_code() {
        assert_eq!(
            ENCODE_TABLE
                .iter()
                .map(|packed| (packed >> ENCODE_LENGTH_SHIFT) as usize)
                .min()
                .unwrap(),
            MIN_CODE_BITS
        );
    }

    #[test]
    fn encode_with_len_matches_encode() {
        let data = b"custom-header-value";
        let mut encoded = BytesMut::new();
        let mut encoded_with_len = BytesMut::new();

        encode(data, &mut encoded);
        // SAFETY: `encoded_len(data)` is the exact Huffman byte length of `data`.
        unsafe {
            encode_with_len(data, encoded_len(data), &mut encoded_with_len);
        }

        assert_eq!(encoded, encoded_with_len);
    }

    #[test]
    fn encode_decode_round_trip() {
        const DATA: &[&[u8]] = &[
            b"hello world",
            b":method",
            b":scheme",
            b":authority",
            b"yahoo.co.jp",
            b"GET",
            b"http",
            b":path",
            b"/images/top/sp2/cmn/logo-ns-130528.png",
            b"example.com",
            b"hpack-test",
            b"xxxxxxx1",
            b"Mozilla/5.0 (Macintosh; Intel Mac OS X 10.8; rv:16.0) Gecko/20100101 Firefox/16.0",
            b"accept",
            b"Accept",
            b"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            b"cookie",
            b"B=76j09a189a6h4&b=3&s=0b",
            b"TE",
            b"\0",
            b"\0\0\0",
            b"\0\x01\x02\x03\x04\x05",
            b"\xFF\xF8",
        ];

        for sample in DATA {
            let mut dst = BytesMut::with_capacity(sample.len());
            encode(sample, &mut dst);
            let decoded = decode_bytes(&dst).unwrap();
            assert_eq!(&decoded[..], *sample);
        }
    }

    #[test]
    fn decode_exact_max_density_bound_and_empty() {
        assert_eq!(&decode_bytes(&[]).unwrap()[..], b"");

        // Eight consecutive 5-bit '0' codes (0b00000) pack into exactly 5 bytes,
        // exercising the exact `MIN_CODE_BITS` output bound (`capacity == 8`).
        assert_eq!(&decode_bytes(&[0, 0, 0, 0, 0]).unwrap()[..], b"00000000");

        let mut encoded = BytesMut::new();
        encode(b"00000000", &mut encoded);
        assert_eq!(&encoded[..], &[0, 0, 0, 0, 0]);
        assert_eq!(&decode_bytes(&encoded).unwrap()[..], b"00000000");
    }

    #[test]
    fn decode_rejects_invalid_codes_and_padding_without_advancing_buffer() {
        for invalid in [
            // All-ones 4-byte EOS sequence is forbidden on the wire.
            &[0xFF, 0xFF, 0xFF, 0xFF][..],
            // Non-1 padding bits after a 5-bit '0' code.
            &[0b0000_0000][..],
            // Overlong (>7 bit) all-ones padding.
            &[0xFF][..],
        ] {
            let mut buf = BytesMut::with_capacity(16);
            assert_eq!(
                decode(invalid, &mut buf),
                Err(DecoderError::InvalidHuffmanCode)
            );
            assert!(buf.is_empty());
        }
    }
}
