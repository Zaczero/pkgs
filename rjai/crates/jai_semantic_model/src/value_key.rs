use std::fmt;
use std::num::NonZeroU64;

use jai_base::TicketSource;

static NEXT_ALLOCATION_IDENTITY: TicketSource = TicketSource::new();
static NEXT_ORIGINAL_RESULT_IDENTITY: TicketSource = TicketSource::new();

mod normalized;
mod references;
mod specialization;
pub use normalized::{NormalizedValueKey, ValueKeyDomain};
pub use references::{CodeReferenceKey, CodeReferenceKind, ForeignProcedureKey, ReferenceValueKey};
pub use specialization::NormalizedSpecialization;

#[cfg(test)]
mod tests;

/// Process-local identity of one actual storage lifetime, not an artifact name.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AllocationIdentity(NonZeroU64);

/// One promised backing object owns this move-only birth capability.
/// Borrowing its identity grants neither memory access nor another birth.
///
/// ```compile_fail,E0382
/// use jai_semantic_model::AllocationReservation;
/// let reservation = AllocationReservation::fresh().unwrap();
/// let first_lifetime = reservation.into_identity();
/// let second_lifetime = reservation.into_identity();
/// ```
#[derive(Debug)]
pub struct AllocationReservation(AllocationIdentity);

impl AllocationReservation {
    pub fn fresh() -> Result<Self, AllocationIdentityExhausted> {
        AllocationIdentity::fresh().map(Self)
    }

    pub fn identity(&self) -> AllocationIdentity {
        self.0
    }

    /// The memory owner consumes the promise when it creates the lifetime.
    pub fn into_identity(self) -> AllocationIdentity {
        self.0
    }
}

/// An original initializer group or job execution issues this local
/// custody identity at construction. It is not an allocation lifetime.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OriginalResultIdentity(NonZeroU64);

impl OriginalResultIdentity {
    pub fn fresh() -> Result<Self, OriginalResultIdentityExhausted> {
        NEXT_ORIGINAL_RESULT_IDENTITY
            .try_issue()
            .map(Self)
            .ok_or(OriginalResultIdentityExhausted)
    }
}

impl fmt::Debug for OriginalResultIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("OriginalResultIdentity(<opaque>)")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("original result identity space exhausted")]
pub struct OriginalResultIdentityExhausted;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("allocation identity space exhausted")]
pub struct AllocationIdentityExhausted;

impl fmt::Debug for AllocationIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AllocationIdentity(<opaque>)")
    }
}

impl AllocationIdentity {
    /// The storage owner reserves an identity before committing a new lifetime.
    /// `Ord` reflects strictly increasing reservation order, not commit order:
    /// a later ticket cannot name storage that was live at an earlier ticket.
    pub fn fresh() -> Result<Self, AllocationIdentityExhausted> {
        NEXT_ALLOCATION_IDENTITY
            .try_issue()
            .map(Self)
            .ok_or(AllocationIdentityExhausted)
    }
}

/// Specialization observes lifetime and displacement, not address reuse.
/// This key grants no access to the allocation and does not retain its storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AllocationReferenceKey {
    pub allocation: AllocationIdentity,
    pub displacement: i128,
    pub view_origin: Option<ArrayViewOriginKey>,
}

/// The extent of the typed array projection that issued a pointer.
/// Like an allocation key, this inert witness grants no memory access.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ArrayViewOriginKey {
    Interval {
        start: i128,
        element_size: u64,
        length: u64,
    },
    /// Ordinary pointer use remains valid; this path cannot certify a subview.
    OutsideParent,
}

/// A reference object's original width and its inert interpretation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StorageKeyReference<R> {
    pub interpretation: R,
    pub width: usize,
}

/// Ordered storage coverage. Reference groups preserve the original correlation
/// partition even when two groups have equal interpretations.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StorageKeyRun {
    Bytes(Vec<u8>),
    Uninitialized(usize),
    Reference {
        group: usize,
        source: usize,
        length: usize,
        initialized: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageValueKeyError {
    EmptyRun,
    InvalidReference,
    ExtentOverflow,
    Range,
}

/// Copied padding, initializedness and reference correlations remain
/// specialization-relevant. This inert key carries no live memory authority.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StorageValueKey<R> {
    runs: Box<[StorageKeyRun]>,
    references: Box<[StorageKeyReference<R>]>,
}

impl<R: Clone> StorageValueKey<R> {
    /// Project immutable copied storage without reading uninitialized bytes or
    /// joining independent original reference objects.
    pub fn project(&self, range: std::ops::Range<usize>) -> Result<Self, StorageValueKeyError> {
        if range.start > range.end || range.end > self.extent() {
            return Err(StorageValueKeyError::Range);
        }
        let mut projected = Vec::new();
        let mut cursor = 0;
        for run in &self.runs {
            if cursor >= range.end {
                break;
            }
            let end = cursor + run.len();
            let start = cursor.max(range.start);
            let selected_end = end.min(range.end);
            if start < selected_end {
                let length = selected_end - start;
                projected.push(match run {
                    StorageKeyRun::Bytes(bytes) => {
                        StorageKeyRun::Bytes(bytes[start - cursor..selected_end - cursor].to_vec())
                    },
                    StorageKeyRun::Uninitialized(_) => StorageKeyRun::Uninitialized(length),
                    StorageKeyRun::Reference {
                        group,
                        source,
                        initialized,
                        ..
                    } => StorageKeyRun::Reference {
                        group: *group,
                        source: source + start - cursor,
                        length,
                        initialized: *initialized,
                    },
                });
            }
            cursor = end;
        }
        Self::new(projected, self.references())
    }

    /// Canonicalize segmentation and group numbers without merging independent
    /// reference objects whose interpretations happen to compare equal.
    pub fn new(
        runs: impl IntoIterator<Item = StorageKeyRun>,
        references: &[StorageKeyReference<R>],
    ) -> Result<Self, StorageValueKeyError> {
        let mut canonical = Vec::new();
        let mut groups = Vec::new();
        let mut remap = vec![None; references.len()];
        let mut extent = 0usize;
        for run in runs {
            let run = match run {
                StorageKeyRun::Reference {
                    group,
                    source,
                    length,
                    initialized,
                } => {
                    let reference = references
                        .get(group)
                        .ok_or(StorageValueKeyError::InvalidReference)?;
                    if source
                        .checked_add(length)
                        .is_none_or(|end| end > reference.width)
                    {
                        return Err(StorageValueKeyError::InvalidReference);
                    }
                    let group = *remap[group].get_or_insert_with(|| {
                        let index = groups.len();
                        groups.push(reference.clone());
                        index
                    });
                    StorageKeyRun::Reference {
                        group,
                        source,
                        length,
                        initialized,
                    }
                },
                run => run,
            };
            let length = run.len();
            if length == 0 {
                return Err(StorageValueKeyError::EmptyRun);
            }
            extent = extent
                .checked_add(length)
                .ok_or(StorageValueKeyError::ExtentOverflow)?;
            match (canonical.last_mut(), run) {
                (Some(StorageKeyRun::Bytes(previous)), StorageKeyRun::Bytes(bytes)) => {
                    previous.extend_from_slice(&bytes);
                },
                (
                    Some(StorageKeyRun::Uninitialized(previous)),
                    StorageKeyRun::Uninitialized(length),
                ) => *previous += length,
                (
                    Some(StorageKeyRun::Reference {
                        group: previous_group,
                        source: previous_source,
                        length: previous_length,
                        initialized: previous_initialized,
                    }),
                    StorageKeyRun::Reference {
                        group,
                        source,
                        length,
                        initialized,
                    },
                ) if *previous_group == group
                    && *previous_source + *previous_length == source
                    && *previous_initialized == initialized =>
                {
                    *previous_length += length;
                },
                (_, run) => canonical.push(run),
            }
        }
        Ok(Self {
            runs: canonical.into_boxed_slice(),
            references: groups.into_boxed_slice(),
        })
    }
}

impl<R> StorageValueKey<R> {
    pub fn extent(&self) -> usize {
        self.runs.iter().map(StorageKeyRun::len).sum()
    }

    pub fn runs(&self) -> &[StorageKeyRun] {
        &self.runs
    }

    pub fn references(&self) -> &[StorageKeyReference<R>] {
        &self.references
    }

    pub fn try_map_references<S, E>(
        &self,
        mut map: impl FnMut(&R) -> Result<S, E>,
    ) -> Result<StorageValueKey<S>, E> {
        self.try_map_reference_groups(|_, reference| map(reference))
    }

    /// Project each distinct reference object with its canonical group selector.
    ///
    /// The selector indexes this value's `references`; it does not identify an
    /// object outside the retained storage that produced this key.
    ///
    /// # Errors
    ///
    /// Returns the first refusal from `map` without changing this value.
    pub fn try_map_reference_groups<S, E>(
        &self,
        mut map: impl FnMut(usize, &R) -> Result<S, E>,
    ) -> Result<StorageValueKey<S>, E> {
        let references = self
            .references
            .iter()
            .enumerate()
            .map(|(group, reference)| {
                Ok(StorageKeyReference {
                    interpretation: map(group, &reference.interpretation)?,
                    width: reference.width,
                })
            })
            .collect::<Result<Box<[_]>, E>>()?;
        Ok(StorageValueKey {
            runs: self.runs.clone(),
            references,
        })
    }
}

impl StorageKeyRun {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Uninitialized(length) | Self::Reference { length, .. } => *length,
        }
    }
}
