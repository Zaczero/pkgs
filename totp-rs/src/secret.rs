use crate::base32::decode_base32_secret;
use crate::errors::TotpError;

pub(crate) const INLINE_SECRET_CAPACITY: usize = 64;

pub(crate) enum DecodedSecret<'a> {
    Borrowed(&'a [u8]),
    Inline {
        buf: [u8; INLINE_SECRET_CAPACITY],
        len: u8,
    },
    Owned(Vec<u8>),
}

impl AsRef<[u8]> for DecodedSecret<'_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Inline { buf, len } => buf
                .get(..usize::from(*len))
                .expect("inline secret length fits the inline buffer"),
            Self::Owned(bytes) => bytes,
        }
    }
}

pub(crate) enum Secret<'a> {
    Raw(&'a [u8]),
    Owned(Vec<u8>),
    Base32(&'a str),
}

impl<'a> Secret<'a> {
    pub(crate) fn decode(self) -> Result<DecodedSecret<'a>, TotpError> {
        match self {
            Self::Raw(bytes) => Ok(DecodedSecret::Borrowed(bytes)),
            Self::Owned(bytes) => Ok(DecodedSecret::Owned(bytes)),
            Self::Base32(text) => decode_base32_secret(text),
        }
    }
}
