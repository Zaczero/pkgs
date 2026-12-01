//! A PostgreSQL tuple identifier is a physical block number and offset, not a stable row key.
use std::fmt;

use pyo3::prelude::*;

use crate::failure::Failure;

#[derive(Clone, Copy, IntoPyObject)]
pub(crate) struct Tid(pub(crate) u32, pub(crate) u16);
impl Tid {
    pub(crate) fn bind(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        let (block, offset) = value.extract::<(u32, u16)>().map_err(|_| {
            Failure::Encoding("tid requires a (uint32 block, uint16 offset) tuple")
                .python(false, false)
        })?;
        Ok(Self(block, offset))
    }
    pub(crate) const fn wire(self) -> [u8; 6] {
        let [a, b, c, d] = self.0.to_be_bytes();
        let [e, f] = self.1.to_be_bytes();
        [a, b, c, d, e, f]
    }
    pub(crate) const fn unpack(bytes: &[u8]) -> Result<Self, Failure> {
        let &[a, b, c, d, e, f] = bytes else {
            return Err(Failure::Protocol("invalid PostgreSQL tid width"));
        };
        Ok(Self(
            u32::from_be_bytes([a, b, c, d]),
            u16::from_be_bytes([e, f]),
        ))
    }
    pub(crate) fn parse(s: &str) -> Result<Self, Failure> {
        let bad = || Failure::Decoding("invalid PostgreSQL tid text");
        let (b, o) = s
            .strip_prefix('(')
            .and_then(|s| s.strip_suffix(')'))
            .and_then(|s| s.split_once(','))
            .ok_or_else(bad)?;
        Ok(Self(
            b.parse().map_err(|_| bad())?,
            o.parse().map_err(|_| bad())?,
        ))
    }
}
impl fmt::Display for Tid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "({},{})", self.0, self.1)
    }
}
