//! HPACK Huffman coding with checked output admission and initialized-byte publication.

mod table;

use bytes::{BufMut as _, BytesMut};

use crate::hpack::DecoderError;
use crate::hpack::huffman::table::{DECODE_TABLE, ENCODE_TABLE, MAX_CODE_BITS};

const MAYBE_EOS: u8 = 1;
const DECODED: u8 = 2;
const ERROR: u8 = 4;
const MIN_CODE_BITS: usize = 5;
const ENCODE_CODE_MASK: u64 = u32::MAX as u64;
const ENCODE_LENGTH_SHIFT: u32 = u32::BITS;

#[derive(Clone, Copy)]
struct DecodeEntry(u32);

impl DecodeEntry {
    const fn next(self) -> usize {
        (self.0 & 0xFF) as usize
    }

    const fn symbol(self) -> u8 {
        (self.0 >> 8) as u8
    }

    const fn flags(self) -> u8 {
        (self.0 >> 16) as u8
    }
}

pub(crate) fn decode(src: &[u8], buf: &mut BytesMut) -> Result<BytesMut, DecoderError> {
    let mut state = 0_usize;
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
    buf.reserve(capacity);

    // Borrow the spare capacity once. Taking it per symbol rebuilds the slice
    // from ptr/len/cap, and because the store lands in the same heap buffer the
    // optimizer cannot prove it does not alias the `BytesMut` header -- so all
    // three reload on every decoded symbol, twice per input byte.
    let mut spare = buf.spare_capacity_mut().iter_mut();
    let spare_len = spare.len();
    let result = (|| {
        for &byte in src {
            let entry = decode_entry(state, byte >> 4);
            let flags = entry.flags();
            if flags & ERROR != 0 {
                return Err(DecoderError::InvalidHuffmanCode);
            }
            if flags & DECODED != 0 {
                // The reserve bound leaves one uninitialized byte for every decoded symbol.
                spare
                    .next()
                    .expect("reserved Huffman output bound")
                    .write(entry.symbol());
            }
            state = entry.next();

            let entry = decode_entry(state, byte & 0x0F);
            let flags = entry.flags();
            if flags & ERROR != 0 {
                return Err(DecoderError::InvalidHuffmanCode);
            }
            if flags & DECODED != 0 {
                // The reserve bound leaves one uninitialized byte for every decoded symbol.
                spare
                    .next()
                    .expect("reserved Huffman output bound")
                    .write(entry.symbol());
            }
            state = entry.next();
            maybe_eos = flags & MAYBE_EOS != 0;
        }

        if state != 0 && !maybe_eos {
            return Err(DecoderError::InvalidHuffmanCode);
        }
        Ok(())
    })();

    let decoded_len = spare_len
        .checked_sub(spare.len())
        .expect("spare cursor only advances");
    // SAFETY: `decoded_len` never exceeds the `MIN_CODE_BITS` reserve bound,
    // and every counted byte was written into the corresponding spare slot.
    unsafe {
        buf.advance_mut(decoded_len);
    }
    result?;

    Ok(buf.split())
}

fn decode_entry(state: usize, nibble: u8) -> DecodeEntry {
    DecodeEntry(
        *DECODE_TABLE
            .get(state)
            .and_then(|row| row.get(usize::from(nibble)))
            .expect("Huffman state and nibble fit the generated transition table"),
    )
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
    encode_with_len(src, encoded_len(src), dst);
}

pub(crate) fn encode_with_len(src: &[u8], encoded_len: usize, dst: &mut BytesMut) {
    dst.reserve(encoded_len);
    let mut spare = dst.spare_capacity_mut().iter_mut();
    let spare_len = spare.len();

    let mut bits: u64 = 0;
    let mut bits_left = 40_usize;

    for &byte in src {
        let packed = encode_entry(byte);
        let code_bits = (packed >> ENCODE_LENGTH_SHIFT) as usize;
        let code = packed & ENCODE_CODE_MASK;
        bits_left = bits_left
            .checked_sub(code_bits)
            .expect("code fits the bit accumulator");
        bits |= code << bits_left;

        while bits_left <= 32 {
            spare
                .next()
                .expect("reserved Huffman output bound")
                .write((bits >> 32) as u8);
            bits <<= 8;
            bits_left = bits_left
                .checked_add(8)
                .expect("emitted byte restores accumulator space");
        }
    }

    if bits_left != 40 {
        bits |= (1_u64 << bits_left)
            .checked_sub(1)
            .expect("nonempty Huffman padding mask");
        spare
            .next()
            .expect("reserved Huffman output bound")
            .write((bits >> 32) as u8);
    }

    let written = spare_len
        .checked_sub(spare.len())
        .expect("spare cursor only advances");
    debug_assert_eq!(written, encoded_len);
    // SAFETY: `written` bytes were written into `dst`'s reserved spare capacity.
    unsafe {
        dst.advance_mut(written);
    }
}

fn encode_entry(byte: u8) -> u64 {
    *ENCODE_TABLE
        .get(usize::from(byte))
        .expect("every byte has a Huffman encoding")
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
        encode_with_len(data, encoded_len(data), &mut encoded_with_len);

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
}
