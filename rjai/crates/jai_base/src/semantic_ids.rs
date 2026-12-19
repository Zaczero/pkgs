use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TypeId(pub u32);

/// Reserved in TypeId and interner-backed ConstId payloads by detached builders.
pub const PRIVATE_SEMANTIC_RECORD_BIT: u32 = 1 << (u32::BITS - 1);

impl TypeId {
    pub const fn is_private(self) -> bool {
        self.0 & PRIVATE_SEMANTIC_RECORD_BIT != 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstId {
    /// Slot in a `ConstantInterner`.
    Interned(u32),
    /// Slot in the process-published Type_Info image constant graph.
    PublishedImage(u32),
}

impl ConstId {
    pub const fn is_private(self) -> bool {
        matches!(self, Self::Interned(index) if index & PRIVATE_SEMANTIC_RECORD_BIT != 0)
    }

    /// The slot within this identity kind, not a complete ConstId.
    pub const fn payload(self) -> u32 {
        match self {
            Self::Interned(index) | Self::PublishedImage(index) => index,
        }
    }

    pub const fn interned_index(self) -> Option<u32> {
        match self {
            Self::Interned(index) => Some(index),
            Self::PublishedImage(_) => None,
        }
    }

    pub const fn published_image_index(self) -> Option<u32> {
        match self {
            Self::Interned(_) => None,
            Self::PublishedImage(index) => Some(index),
        }
    }
}

impl std::fmt::Display for ConstId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Interned(index) => write!(formatter, "{index}"),
            Self::PublishedImage(index) => write!(formatter, "published image constant {index}"),
        }
    }
}
