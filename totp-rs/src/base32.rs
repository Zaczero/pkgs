use std::hint::cold_path;

use crate::errors::TotpError;
use crate::secret::{DecodedSecret, INLINE_SECRET_CAPACITY};

#[derive(Clone, Copy)]
#[repr(transparent)]
struct DecodedByte(u8);

enum Base32Token {
    Digit(u8),
    Ignore,
    Invalid,
}

impl DecodedByte {
    const INVALID: Self = Self(0xFF);
    const IGNORE: Self = Self(0xFE);

    const fn decode(self) -> Base32Token {
        match self.0 {
            0xFF => Base32Token::Invalid,
            0xFE => Base32Token::Ignore,
            digit => Base32Token::Digit(digit),
        }
    }
}

const DECODE_LUT: [DecodedByte; 256] = {
    let mut lut = [DecodedByte::INVALID; 256];
    let mut index = 0;
    while let Some(slot) = lut.get_mut(index) {
        *slot = match index as u8 {
            byte @ b'A'..=b'Z' => DecodedByte(byte - b'A'),
            byte @ b'a'..=b'z' => DecodedByte(byte - b'a'),
            byte @ b'2'..=b'7' => DecodedByte(byte - b'2' + 26),
            b'\t'..=b'\r' | b' ' | b'=' => DecodedByte::IGNORE,
            _ => DecodedByte::INVALID,
        };
        index += 1;
    }

    lut
};

#[cold]
#[inline(never)]
fn decode_base32_spill(
    bytes: &[u8],
    next_index: usize,
    prefix: &[u8; INLINE_SECRET_CAPACITY],
    overflow_byte: u8,
    mut acc: u32,
    mut bits: u8,
) -> Result<Vec<u8>, TotpError> {
    let remaining = bytes
        .get(next_index..)
        .expect("spill cursor lies within the Base32 input");
    let tail = (remaining.len() % 8)
        .checked_mul(5)
        .expect("seven trailing digits fit usize")
        / 8;
    let remaining_capacity = (remaining.len() / 8)
        .checked_mul(5)
        .and_then(|whole| whole.checked_add(tail))
        .expect("base32 output is no longer than its input");
    let capacity = INLINE_SECRET_CAPACITY
        .checked_add(1)
        .and_then(|len| len.checked_add(remaining_capacity))
        .expect("base32 output capacity fits usize");

    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(prefix);
    out.push(overflow_byte);

    for (offset, &b) in remaining.iter().enumerate() {
        let entry = DECODE_LUT
            .get(b as usize)
            .copied()
            .expect("every byte has a lookup entry");
        let digit = match entry.decode() {
            Base32Token::Digit(digit) => digit,
            Base32Token::Ignore => continue,
            Base32Token::Invalid => {
                cold_path();
                let index = next_index
                    .checked_add(offset)
                    .expect("byte index fits input length");
                return Err(TotpError::InvalidSecretChar { index });
            },
        };

        acc = (acc << 5) | u32::from(digit);
        bits = bits
            .checked_add(5)
            .expect("a base32 remainder has fewer than eight bits");

        if bits >= 8 {
            bits = bits.checked_sub(8).expect("a complete byte is available");
            // Older emitted bits stay above `bits + 8`, so `as u8` discards them
            // and subsequent `acc << 5` shifts them out of `u32`.
            out.push((acc >> bits) as u8);
        }
    }

    Ok(out)
}

pub(crate) fn decode_base32_secret(encoded: &str) -> Result<DecodedSecret<'static>, TotpError> {
    let bytes = encoded.as_bytes();
    let mut buf = [0_u8; INLINE_SECRET_CAPACITY];
    let mut len = 0_usize;
    let mut acc = 0_u32;
    let mut bits = 0_u8;

    for (index, &b) in bytes.iter().enumerate() {
        let entry = DECODE_LUT
            .get(b as usize)
            .copied()
            .expect("every byte has a lookup entry");
        let digit = match entry.decode() {
            Base32Token::Digit(digit) => digit,
            Base32Token::Ignore => continue,
            Base32Token::Invalid => {
                cold_path();
                return Err(TotpError::InvalidSecretChar { index });
            },
        };

        acc = (acc << 5) | u32::from(digit);
        bits = bits
            .checked_add(5)
            .expect("a base32 remainder has fewer than eight bits");

        if bits >= 8 {
            bits = bits.checked_sub(8).expect("a complete byte is available");
            // Older emitted bits stay above `bits + 8`, so `as u8` discards them
            // and subsequent `acc << 5` shifts them out of `u32`.
            let byte = (acc >> bits) as u8;
            if let Some(slot) = buf.get_mut(len) {
                *slot = byte;
                len = len.checked_add(1).expect("inline secret length fits usize");
            } else {
                let next_index = index.checked_add(1).expect("byte index fits input length");
                return decode_base32_spill(bytes, next_index, &buf, byte, acc, bits)
                    .map(DecodedSecret::Owned);
            }
        }
    }

    Ok(DecodedSecret::Inline {
        buf,
        len: len as u8,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_capacity_covers_padded_512_bit_secret() {
        // 64 zero bytes encode to 103 'A' digits plus 1 '=' pad (104 bytes).
        let encoded = format!("{}=", "A".repeat(103));
        let decoded = decode_base32_secret(&encoded).expect("valid 512-bit secret");
        assert!(matches!(decoded, DecodedSecret::Inline { len: 64, .. }));
        assert_eq!(decoded.as_ref(), &[0_u8; 64]);
    }

    #[test]
    fn secret_over_512_bits_spills_and_preserves_error_index() {
        // 65 zero bytes encode to 104 'A' digits.
        let encoded = "A".repeat(104);
        let decoded = decode_base32_secret(&encoded).expect("valid 520-bit secret");
        assert!(matches!(decoded, DecodedSecret::Owned(_)));
        assert_eq!(decoded.as_ref(), &[0_u8; 65]);

        let invalid = format!("{}!", "A".repeat(104));
        assert!(matches!(
            decode_base32_secret(&invalid),
            Err(TotpError::InvalidSecretChar { index: 104 })
        ));
    }
}
