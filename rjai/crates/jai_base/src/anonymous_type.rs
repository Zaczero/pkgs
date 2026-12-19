//! Identity of anonymous aggregate and enum types before semantic construction.

use crate::UnitFingerprint;

/// The parser-owned location of an anonymous aggregate type. Declaration
/// fingerprints survive trivia-only rebuilds; structural fingerprints and
/// ordinals cover type expressions which do not have a declaration owner yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AnonymousTypeSyntaxIdentity {
    Declaration { fingerprint: [u8; 32] },
    TypeExpression { fingerprint: [u8; 32], ordinal: u32 },
}

/// Stable identity for an anonymous aggregate or enum before semantic type
/// construction. The owner distinguishes equal source in separate units.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AnonymousTypeIdentity {
    pub owner: UnitFingerprint,
    pub lexical_owner: [u8; 32],
    pub syntax: AnonymousTypeSyntaxIdentity,
}

pub fn structural_fingerprint(bytes: &[u8]) -> [u8; 32] {
    *blake3::hash(bytes).as_bytes()
}

impl AnonymousTypeIdentity {
    pub const fn declaration(owner: UnitFingerprint, fingerprint: [u8; 32]) -> Self {
        Self {
            owner,
            lexical_owner: [0; 32],
            syntax: AnonymousTypeSyntaxIdentity::Declaration { fingerprint },
        }
    }

    pub const fn type_expression(
        owner: UnitFingerprint,
        lexical_owner: [u8; 32],
        fingerprint: [u8; 32],
        ordinal: u32,
    ) -> Self {
        Self {
            owner,
            lexical_owner,
            syntax: AnonymousTypeSyntaxIdentity::TypeExpression {
                fingerprint,
                ordinal,
            },
        }
    }
}
