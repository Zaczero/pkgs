//! PostgreSQL hardware addresses. Binary input to macaddr8 also accepts EUI-48, expanded by the server.
use crate::failure::Failure;

#[derive(Clone, Copy)]
pub(crate) enum Mac {
    Eui48,
    Eui64,
}
impl Mac {
    pub(crate) const fn width(self) -> u8 {
        match self {
            Self::Eui48 => 6,
            Self::Eui64 => 8,
        }
    }
    pub(crate) const fn accepts(self, len: usize) -> bool {
        len == 6 || len == self.width() as usize
    }
    pub(crate) const fn check_input(self, bytes: &[u8]) -> Result<(), Failure> {
        if self.accepts(bytes.len()) {
            Ok(())
        } else {
            Err(Failure::Encoding(
                "MAC address width does not match PostgreSQL destination",
            ))
        }
    }
    pub(crate) fn decode_text(self, text: &str) -> Result<Vec<u8>, Failure> {
        let invalid = || Failure::Decoding("invalid PostgreSQL MAC address text");
        let mut bytes = Vec::with_capacity(self.width().into());
        for octet in text.split(':') {
            if octet.len() != 2 {
                return Err(invalid());
            }
            bytes.push(u8::from_str_radix(octet, 16).map_err(|_| invalid())?);
        }
        if bytes.len() != usize::from(self.width()) {
            return Err(invalid());
        }
        Ok(bytes)
    }
}
