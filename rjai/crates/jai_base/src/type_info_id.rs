use serde::{Deserialize, Serialize};

/// Identity of one interned or process-published Type_Info record.
///
/// Interned ids address records in a `TypeInfoStore`; published-image ids
/// address records owned by the process-wide Type_Info image registry. This
/// shared identity lives below CodeTree and semantic-model storage so both can
/// name it without a dependency from CodeTree back to the semantic model.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TypeInfoId {
    Interned(u32),
    PublishedImage(u32),
}

impl TypeInfoId {
    const ROOT_PREFIX: &str = "__jai_type_info_";

    /// Root symbol shared by image lowering, VM placement and native emission.
    pub fn image_symbol(self) -> String {
        let prefix = Self::ROOT_PREFIX;
        match self {
            Self::Interned(index) => format!("{prefix}{index}"),
            Self::PublishedImage(index) => format!("{prefix}image_{index}"),
        }
    }

    /// Only interned roots can name descriptors in a frozen native image.
    pub fn from_native_image_symbol(symbol: &str) -> Option<Self> {
        let digits = symbol.strip_prefix(Self::ROOT_PREFIX)?;
        // Parsing u32 alone also accepts signs and leading zeros. Those
        // names must not confer descriptor identity or immutable storage.
        if digits.starts_with('+') || (digits.len() > 1 && digits.starts_with('0')) {
            return None;
        }
        Some(Self::Interned(digits.parse().ok()?))
    }

    /// The slot within this identity kind, not a complete TypeInfoId.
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

    pub const fn is_published_image(self) -> bool {
        matches!(self, Self::PublishedImage(_))
    }
}

impl std::fmt::Display for TypeInfoId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Interned(index) => write!(formatter, "{index}"),
            Self::PublishedImage(index) => write!(formatter, "published image {index}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_roots_exclude_published_images_and_backings() {
        let id = TypeInfoId::Interned(u32::MAX);
        let root = id.image_symbol();
        assert_eq!(root, "__jai_type_info_4294967295");
        assert_eq!(TypeInfoId::from_native_image_symbol(&root), Some(id));
        let zero = TypeInfoId::Interned(0);
        assert_eq!(
            TypeInfoId::from_native_image_symbol(&zero.image_symbol()),
            Some(zero)
        );
        for name in [
            "__jai_type_info_00",
            "__jai_type_info_+0",
            "__jai_type_info_01",
        ] {
            assert_eq!(TypeInfoId::from_native_image_symbol(name), None);
        }
        let published = TypeInfoId::PublishedImage(u32::MAX).image_symbol();
        assert_eq!(published, "__jai_type_info_image_4294967295");
        assert_eq!(TypeInfoId::from_native_image_symbol(&published), None);
        assert_eq!(
            TypeInfoId::from_native_image_symbol(&format!("{root}.name")),
            None
        );
    }
}
