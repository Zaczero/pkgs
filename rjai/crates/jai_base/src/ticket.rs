//! Checked one-based atomic ticket issuance for independent compiler domains.

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};

/// One-based, unit-stride, relaxed checked `u64` ticket issuer.
///
/// Each `TicketSource` owns an independent issuance domain; callers wrap the
/// returned `NonZeroU64` in their own typed identity. `u64::MAX` is reserved as
/// the exhausted sentinel (the last issued ticket is `u64::MAX - 1`), so
/// exhaustion never wraps or resets on subsequent attempts.
#[repr(transparent)]
#[derive(Debug)]
pub struct TicketSource(AtomicU64);

impl TicketSource {
    #[inline]
    pub const fn new() -> Self {
        Self(AtomicU64::new(1))
    }

    #[cfg(test)]
    const fn starting_at(next: u64) -> Self {
        Self(AtomicU64::new(next))
    }

    /// Issue the next strictly increasing nonzero ticket, or `None` once the
    /// domain is exhausted.
    #[inline]
    pub fn try_issue(&self) -> Option<NonZeroU64> {
        let issued = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .ok()?;
        NonZeroU64::new(issued)
    }
}

impl Default for TicketSource {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::num::NonZeroU64;

    use super::TicketSource;

    #[test]
    fn issues_sequential_nonzero_tickets() {
        let source = TicketSource::new();
        assert_eq!(source.try_issue(), NonZeroU64::new(1));
        assert_eq!(source.try_issue(), NonZeroU64::new(2));
        assert_eq!(source.try_issue(), NonZeroU64::new(3));
    }

    #[test]
    fn exhaustion_never_wraps_or_resets() {
        let source = TicketSource::starting_at(u64::MAX - 1);
        assert_eq!(source.try_issue(), NonZeroU64::new(u64::MAX - 1));
        assert_eq!(source.try_issue(), None);
        assert_eq!(source.try_issue(), None);
    }

    #[test]
    fn concurrent_issuance_is_unique_and_contiguous() {
        let source = TicketSource::new();
        let all: Vec<u64> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        (0..250)
                            .map(|_| source.try_issue().expect("ticket available").get())
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|handle| handle.join().unwrap())
                .collect()
        });
        assert_eq!(all.len(), 1000);
        let unique: BTreeSet<u64> = all.into_iter().collect();
        assert_eq!(unique.len(), 1000);
        assert_eq!(unique.first().copied(), Some(1));
        assert_eq!(unique.last().copied(), Some(1000));
    }
}
