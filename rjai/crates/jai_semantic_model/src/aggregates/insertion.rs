//! Insertion provenance retains the actual source-issued operation, separately
//! from a generated aggregate's nominal definition.

use jai_base::TextRange;

use super::AggregateSourceId;
use crate::GenerationOperationIdentity;

/// The insertion that introduced a member.
///
/// HIR-backed insertion retains its exact issued operation. Token-only record
/// construction has an aggregate source but no issued HIR operation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AggregateInsertionOrigin {
    Operation {
        operation: GenerationOperationIdentity,
        /// Physical-source fingerprint used for diagnostics, never equality authority.
        fingerprint: u64,
        range: TextRange,
    },
    TokenSource(AggregateSourceId),
}

impl AggregateInsertionOrigin {
    /// The authored insertion range, retained independently of operation identity.
    pub fn range(&self) -> TextRange {
        match self {
            Self::Operation { range, .. } => *range,
            Self::TokenSource(source) => source.range,
        }
    }

    /// The actual source operation, absent for token-only record construction.
    pub fn operation(&self) -> Option<&GenerationOperationIdentity> {
        match self {
            Self::Operation { operation, .. } => Some(operation),
            Self::TokenSource(_) => None,
        }
    }
}
