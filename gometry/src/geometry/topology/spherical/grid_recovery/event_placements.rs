//! Original-event placement state for the joint spherical route.
//!
//! Sparse exact directions are separate from the site column scanned when
//! grouping or routing events. Both columns address original occurrences;
//! grouping equal physical sites does not transfer an event's direction.

use super::OccurrenceLedger;
use crate::geometry::{ExactDyadic, Point, same_point};

type Ray = [ExactDyadic; 3];

/// The current literal and optional exact field nomination of each event.
pub(super) struct EventPlacements {
    sites: Vec<Option<Point>>,
    rays: Vec<Option<Ray>>,
}

impl EventPlacements {
    /// Reserve one placement for each named event, including unbound events.
    pub(super) fn new(ledger: &OccurrenceLedger<'_>) -> Self {
        let count = ledger.event_count();
        Self {
            sites: vec![None; count],
            rays: std::iter::repeat_with(|| None).take(count).collect(),
        }
    }

    /// Bind an actual endpoint or point to its own event. A conflicting pin
    /// leaves the prior placement intact and disqualifies this joint drawing.
    #[expect(
        clippy::indexing_slicing,
        reason = "event IDs address the original atlas that sized this placement bank"
    )]
    pub(super) fn bind_literal(&mut self, id: u32, site: Point) -> bool {
        let slot = &mut self.sites[id as usize];
        if slot.is_some_and(|previous| !same_point(previous, site)) {
            return false;
        }
        *slot = Some(site);
        true
    }

    /// Order interior nomination work by the original atlas, not by site.
    pub(super) fn rows_mut(
        &mut self,
    ) -> impl Iterator<Item = (&mut Option<Point>, &mut Option<Ray>)> {
        self.sites.iter_mut().zip(&mut self.rays)
    }

    /// Literal images in original event order for later physical grouping.
    pub(super) const fn sites(&self) -> &[Option<Point>] {
        self.sites.as_slice()
    }

    /// Read the literal image of one event from its own word.
    #[expect(
        clippy::indexing_slicing,
        reason = "whole words and point roots name admitted original event IDs"
    )]
    pub(super) fn site(&self, id: u32) -> Option<Point> {
        self.sites[id as usize]
    }

    /// Read the event's own nominated field direction, if one was needed.
    #[expect(
        clippy::indexing_slicing,
        reason = "the direction column has the same admitted event census as the sites"
    )]
    pub(super) fn ray(&self, id: u32) -> Option<&Ray> {
        self.rays[id as usize].as_ref()
    }
}
