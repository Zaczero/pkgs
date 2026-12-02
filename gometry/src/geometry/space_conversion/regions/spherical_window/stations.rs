//! Ordered execution stations for already settled spherical window contacts.
//!
//! Repair only a loss of numerical order. The original root supplies all
//! comparisons and remains the sole evidence for incidence or field ownership.

use crate::error::Result;
use crate::geometry::ExactRational;

/// A representative and consecutive aliases of one exact station.
pub(super) struct StationGroup<'a, T> {
    /// The earliest occurrence, used to compare the whole group.
    pub(super) first: &'a mut T,
    /// Remaining occurrences at the same exact station, in encounter order.
    pub(super) aliases: &'a mut [T],
}

/// The unconsumed suffix of a station row already sorted by exact identity.
pub(super) struct StationGroups<'a, T>(&'a mut [T]);

impl<'a, T> StationGroups<'a, T> {
    /// Lend consecutive groups of equal stations from the sorted row.
    pub(super) const fn new(row: &'a mut [T]) -> Self {
        Self(row)
    }

    /// Compare against the first occurrence in each group. The next group's
    /// loan is disjoint from all previous groups; comparison failure consumes
    /// the rest of the traversal.
    pub(super) fn next(
        &mut self,
        mut same: impl FnMut(&T, &T) -> Result<bool>,
    ) -> Result<Option<StationGroup<'a, T>>> {
        let Some((first, tail)) = std::mem::take(&mut self.0).split_first_mut() else {
            return Ok(None);
        };
        let mut equal = 0_usize;
        for candidate in &*tail {
            if !same(first, candidate)? {
                break;
            }
            // The equal prefix cannot exceed the admitted tail.
            equal = equal.wrapping_add(1);
        }
        let (aliases, next) = tail.split_at_mut(equal);
        self.0 = next;
        Ok(Some(StationGroup { first, aliases }))
    }
}

/// One actual root and its execution station. The scalar station may be
/// separated for execution, but cannot change the root's incidence.
pub(super) struct StationNomination<R> {
    /// Authoritative contact and any caller-owned data that follows it.
    pub(super) root: R,
    /// A nominated parameter to be separated strictly inside the carrier clock.
    /// Separation moves this candidate, not the authoritative root.
    pub(super) station: ExactRational,
}

/// Separate execution stations only when independent nominations lose cut order.
///
/// The receipts have already established distinct, increasing strict roots on
/// one computational carrier. Rational separators use only their comparison
/// capability; no nominated point establishes incidence or publication identity.
pub(super) fn separate_nominations<R>(
    nominations: &mut [StationNomination<R>],
    compare: impl Fn(&R, &ExactRational) -> Result<std::cmp::Ordering>,
) -> Result<bool> {
    let mut ordered = true;
    if let Some(first) = nominations.first() {
        ordered &= first.station.try_cmp(&ExactRational::zero())?.is_gt();
    }
    if let Some(last) = nominations.last() {
        ordered &= last.station.try_cmp(&ExactRational::one())?.is_lt();
    }
    for [first, last] in nominations.array_windows::<2>() {
        ordered &= first.station.try_cmp(&last.station)?.is_lt();
    }
    if ordered {
        return Ok(false);
    }
    let mut separators = Vec::with_capacity(nominations.len().saturating_add(1));
    separators.push(ExactRational::zero());
    for [first, last] in nominations.array_windows::<2>() {
        let mut lower = ExactRational::zero();
        let mut upper = ExactRational::one();
        loop {
            let middle = lower.try_midpoint(&upper)?;
            if !compare(&first.root, &middle)?.is_lt() {
                lower = middle;
            } else if !compare(&last.root, &middle)?.is_gt() {
                upper = middle;
            } else {
                separators.push(middle);
                break;
            }
        }
    }
    separators.push(ExactRational::one());
    for (StationNomination { root, station }, [lower, upper]) in
        nominations.iter_mut().zip(separators.array_windows::<2>())
    {
        if station.try_cmp(lower)?.is_gt() && station.try_cmp(upper)?.is_lt() {
            continue;
        }
        let (mut lower, mut upper) = (lower.clone(), upper.clone());
        loop {
            let middle = lower.try_midpoint(&upper)?;
            match compare(root, &middle)? {
                std::cmp::Ordering::Less => upper = middle,
                std::cmp::Ordering::Equal => {
                    *station = middle;
                    break;
                },
                std::cmp::Ordering::Greater => lower = middle,
            }
            let low = lower.round()?;
            let high = upper.round()?;
            if low.next_up() >= high {
                *station = lower.try_midpoint(&upper)?;
                break;
            }
        }
    }
    Ok(true)
}
