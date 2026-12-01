//! A resolved scalar's database OID and codec selection travel together. Extension OIDs are database-local, never codec tags.

use crate::rows::{Codec, bbox};
#[derive(Clone, Copy)]
pub(crate) enum Extension {
    Hstore,
    Sparse,
    Dense(crate::pgvector::Precision),
    BoundingBox(bbox::Kind),
}
impl Extension {
    pub(crate) const fn codec(self) -> Codec {
        match self {
            Self::Dense(k) => Codec::Dense(k),
            Self::Sparse => Codec::Sparse,
            Self::Hstore => Codec::Hstore,
            Self::BoundingBox(k) => Codec::BoundingBox(k),
        }
    }
}
#[derive(Clone, Copy)]
pub(crate) struct Scalar {
    pub(crate) oid: u32,
    pub(crate) extension: Option<Extension>,
}
impl Scalar {
    pub(crate) const fn codec(self) -> Option<Codec> {
        match self.extension {
            Some(ext) => Some(ext.codec()),
            None => Codec::from_oid(self.oid),
        }
    }
}
