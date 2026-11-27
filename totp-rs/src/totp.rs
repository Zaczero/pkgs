use std::num::NonZeroU32;

use hmac::digest::{FixedOutputReset, KeyInit, Output};
use hmac::{Hmac, HmacReset, Mac};
use sha1::Sha1;
use sha2::{Sha256, Sha512};
use subtle::ConstantTimeEq as _;

use crate::algorithm::Algorithm;

#[inline]
fn dynamic_truncate<const N: usize>(digest: &[u8; N]) -> u32 {
    const {
        assert!(N >= 20, "HMAC digests for TOTP are at least 20 bytes");
    }
    // RFC 4226 section 5.3: the offset is the low nibble of the final byte, so
    // it selects four bytes that lie inside any digest of at least 20 -- which
    // the const assertion proves statically for LLVM.
    let &last = digest
        .last()
        .expect("const assertion guarantees a nonempty digest");
    let offset = usize::from(last & 0x0F);
    let window = digest
        .get(offset..)
        .and_then(<[u8]>::first_chunk::<4>)
        .expect("const assertion guarantees every dynamic-truncation window");
    u32::from_be_bytes(*window) & 0x7FFF_FFFF
}

fn totp_code_with<const N: usize, M>(
    secret: &[u8],
    counter_bytes: [u8; 8],
    modulus: NonZeroU32,
) -> u32
where
    M: Mac + KeyInit,
    Output<M>: Into<[u8; N]>,
{
    let mut mac = <M as KeyInit>::new_from_slice(secret).expect("HMAC accepts any key size");
    mac.update(&counter_bytes);
    let digest: [u8; N] = mac.finalize().into_bytes().into();
    let truncated = dynamic_truncate(&digest);
    truncated % modulus
}

pub(crate) fn totp_code(
    secret: &[u8],
    counter: i64,
    modulus: NonZeroU32,
    algorithm: Algorithm,
) -> u32 {
    let counter_bytes = counter.to_be_bytes();
    match algorithm {
        Algorithm::Sha1 => totp_code_with::<20, Hmac<Sha1>>(secret, counter_bytes, modulus),
        Algorithm::Sha256 => totp_code_with::<32, Hmac<Sha256>>(secret, counter_bytes, modulus),
        Algorithm::Sha512 => totp_code_with::<64, Hmac<Sha512>>(secret, counter_bytes, modulus),
    }
}

fn totp_code_with_reset<const N: usize, M>(mac: &mut M, counter: i64, modulus: NonZeroU32) -> u32
where
    M: Mac + FixedOutputReset,
    Output<M>: Into<[u8; N]>,
{
    Mac::update(mac, &counter.to_be_bytes());
    let digest: [u8; N] = mac.finalize_reset().into_bytes().into();
    let truncated = dynamic_truncate(&digest);
    truncated % modulus
}

fn verify_with_mac<const N: usize, M>(
    mut mac: M,
    counter: i64,
    window: u8,
    modulus: NonZeroU32,
    code: u32,
) -> bool
where
    M: Mac + FixedOutputReset,
    Output<M>: Into<[u8; N]>,
{
    let mut matches = |candidate: i64| -> bool {
        bool::from(totp_code_with_reset::<N, _>(&mut mac, candidate, modulus).ct_eq(&code))
    };

    if matches(counter) {
        return true;
    }

    for offset in 1..=i64::from(window) {
        if counter.checked_sub(offset).is_some_and(&mut matches) {
            return true;
        }
        if counter.checked_add(offset).is_some_and(&mut matches) {
            return true;
        }
    }

    false
}

pub(crate) fn verify(
    secret: &[u8],
    counter: i64,
    window: u8,
    modulus: NonZeroU32,
    code: u32,
    algorithm: Algorithm,
) -> bool {
    match algorithm {
        Algorithm::Sha1 => verify_with_mac::<20, _>(
            <HmacReset<Sha1> as KeyInit>::new_from_slice(secret)
                .expect("HMAC accepts any key size"),
            counter,
            window,
            modulus,
            code,
        ),
        Algorithm::Sha256 => verify_with_mac::<32, _>(
            <HmacReset<Sha256> as KeyInit>::new_from_slice(secret)
                .expect("HMAC accepts any key size"),
            counter,
            window,
            modulus,
            code,
        ),
        Algorithm::Sha512 => verify_with_mac::<64, _>(
            <HmacReset<Sha512> as KeyInit>::new_from_slice(secret)
                .expect("HMAC accepts any key size"),
            counter,
            window,
            modulus,
            code,
        ),
    }
}

#[cfg(kani)]
mod proofs {
    use super::dynamic_truncate;

    fn verify_truncation<const N: usize>(digest: &[u8; N]) {
        let offset = usize::from(digest[N - 1] % 16);
        let window = digest[offset..offset + 4]
            .iter()
            .fold(0_u64, |value, &byte| value * 256 + u64::from(byte));
        assert_eq!(u64::from(dynamic_truncate(digest)), window % (1_u64 << 31));
    }

    #[kani::proof]
    #[kani::unwind(65)]
    fn dynamic_truncation_matches_the_unsigned_big_endian_window() {
        match kani::any::<u8>() % 3 {
            0 => verify_truncation(&kani::any::<[u8; 20]>()),
            1 => verify_truncation(&kani::any::<[u8; 32]>()),
            _ => verify_truncation(&kani::any::<[u8; 64]>()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::dynamic_truncate;

    #[test]
    fn dynamic_truncation_selects_offset_zero_and_fifteen() {
        let mut digest = [0_u8; 20];
        digest[..4].copy_from_slice(&[0x81, 0x23, 0x45, 0x67]);
        assert_eq!(dynamic_truncate(&digest), 0x0123_4567);

        digest[15..19].copy_from_slice(&[0xFE, 0xDC, 0xBA, 0x98]);
        digest[19] = 15;
        assert_eq!(dynamic_truncate(&digest), 0x7EDC_BA98);
    }
}
