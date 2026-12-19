//! FNV-1a, 64-bit: the fast, stable, non-cryptographic fingerprint used for
//! identities that only need to tell inputs apart within one build.

use std::fmt;

const OFFSET: u64 = 0xCBF2_9CE4_8422_2325;
const PRIME: u64 = 0x0000_0100_0000_01B3;

#[derive(Clone, Copy, Debug)]
pub struct Fnv64(u64);

impl Default for Fnv64 {
    fn default() -> Self {
        Self::new()
    }
}

impl Fnv64 {
    pub const fn new() -> Self {
        Self(OFFSET)
    }

    /// Mix in each byte.
    pub fn bytes(&mut self, bytes: &[u8]) -> &mut Self {
        for byte in bytes {
            self.word(u64::from(*byte));
        }
        self
    }

    /// Mix in a whole value in one step, rather than its bytes.
    pub fn word(&mut self, value: u64) -> &mut Self {
        self.0 = (self.0 ^ value).wrapping_mul(PRIME);
        self
    }

    pub fn finish(&self) -> u64 {
        self.0
    }
}

/// The FNV-1a fingerprint of `bytes`.
pub fn fnv1a(bytes: &[u8]) -> u64 {
    Fnv64::new().bytes(bytes).finish()
}

/// Lowercase hex digits for bytes, written straight into the destination.
///
/// Digests are almost always interpolated into a longer name, so the digits
/// themselves never need storage of their own. The natural
/// `map(|byte| format!("{byte:02x}")).collect()` instead allocates a `String`
/// per byte to build a `String` that the caller then copies again.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Hex<'a>(&'a [u8]);

impl<'a> Hex<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }
}

impl fmt::Display for Hex<'_> {
    /// Written as indexed loops rather than iterator chains. An optimized
    /// build emits the same code either way, measurably so; an unoptimized
    /// one does not, and the tests and the edit cycle run unoptimized.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let mut digits = [0_u8; 64];
        for chunk in self.0.chunks(digits.len() / 2) {
            let mut index = 0;
            while index < chunk.len() {
                let byte = chunk[index];
                digits[index * 2] = DIGITS[usize::from(byte >> 4)];
                digits[index * 2 + 1] = DIGITS[usize::from(byte & 0xF)];
                index += 1;
            }
            let text = str::from_utf8(&digits[..chunk.len() * 2]).expect("hex digits are ascii");
            formatter.write_str(text)?;
        }
        Ok(())
    }
}

impl fmt::Debug for Hex<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}
