//! Whole-edge event words and inverse memberships for spherical grid recovery.

use super::Owners;
use crate::error::Result;
use crate::geometry::topology::spherical::graph::original::events::{EventWord, OriginalEvents};
use crate::geometry::topology::spherical::graph::{SourceFragment, SourceSection};
use crate::work::Work;

/// Original edge and point ordinals name distinct ranges of one admitted atlas.
/// Event owners retain all visits (including repeated visits) in edge order.
pub(super) struct OccurrenceLedger<'a> {
    edges: &'a [EventWord],
    points: &'a [EventWord],
    owners: Vec<Owners>,
    interior: Vec<bool>,
}

impl<'a> OccurrenceLedger<'a> {
    /// Lend the original words if each edge is whole and each point has one root.
    /// Conditioned fragments need a different proof; their clocks are not whole.
    #[expect(
        clippy::indexing_slicing,
        reason = "the original atlas issues every visit within its own dense event domain"
    )]
    pub(super) fn prepare(
        events: &'a OriginalEvents,
        edges: usize,
        points: usize,
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        work.charge_product_into_error(edges, 2)?;
        work.charge_product_into_error(events.events().len(), 2)?;
        work.charge_product_into_error(points, 1)?;
        let Some((edges, roots)) = events.words().split_at_checked(edges) else {
            return Ok(None);
        };
        for (source, word) in edges.iter().enumerate() {
            work.charge_into_error(1)?;
            if !matches!(word.source(), SourceFragment::Edge {
                source: id,
                section: SourceSection::Whole,
            } if id == source)
                || word.visits().is_empty()
            {
                return Ok(None);
            }
        }
        if roots.len() != points {
            return Ok(None);
        }
        for (source, word) in roots.iter().enumerate() {
            work.charge_into_error(1)?;
            if !matches!(word.source(), SourceFragment::Point { source: id } if id == source)
                || !matches!(word.visits(), [_])
            {
                return Ok(None);
            }
        }
        let mut owners = vec![Owners::new(); events.events().len()];
        let mut interior = vec![false; owners.len()];
        for (source, word) in edges.iter().enumerate() {
            let visits = word.visits();
            work.charge_product_into_error(visits.len(), 1)?;
            match visits {
                [only] => owners[*only as usize].push(source),
                [first, inner @ .., last] => {
                    owners[*first as usize].push(source);
                    for &id in inner {
                        owners[id as usize].push(source);
                        interior[id as usize] = true;
                    }
                    owners[*last as usize].push(source);
                },
                [] => unreachable!("whole source words have at least one visit"),
            }
        }
        Ok(Some(Self {
            edges,
            points: roots,
            owners,
            interior,
        }))
    }

    /// Ordered whole-edge words, in original edge ordinal order.
    pub(super) const fn edge_words(&self) -> &'a [EventWord] {
        self.edges
    }

    /// A word addressed by its original edge ordinal, not a fragment ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "the edge ordinal belongs to this whole-edge inventory"
    )]
    pub(super) const fn edge_word(&self, source: usize) -> &'a EventWord {
        &self.edges[source]
    }

    /// Point event IDs in original point-record order.
    pub(super) fn roots(&self) -> impl ExactSizeIterator<Item = u32> + 'a {
        self.points.iter().map(|word| word.ends()[0])
    }

    /// The event ID of one admitted original point ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "the point ordinal belongs to this point inventory"
    )]
    pub(super) fn root(&self, source: usize) -> u32 {
        self.points[source].ends()[0]
    }

    /// Number of original events, including those with no edge occurrence.
    pub(super) const fn event_count(&self) -> usize {
        self.owners.len()
    }

    /// Owner occurrences of this atlas's named event.
    #[expect(
        clippy::indexing_slicing,
        reason = "the event ID belongs to the atlas used to build the inverse rows"
    )]
    pub(super) fn owners(&self, id: usize) -> &[usize] {
        &self.owners[id]
    }

    /// Original edges incident to the event, once per edge in source order.
    /// Use `owners` when the consuming proof needs visit multiplicity.
    pub(super) fn distinct_owners(&self, id: usize) -> impl Iterator<Item = usize> + '_ {
        self.owners(id)
            .chunk_by(|a, b| a == b)
            .filter_map(|group| group.first().copied())
    }

    /// Whether any directed word has an interior occurrence at the event.
    pub(super) fn event_interiors(&self) -> impl Iterator<Item = (&[usize], bool)> {
        self.owners
            .iter()
            .map(Vec::as_slice)
            .zip(self.interior.iter().copied())
    }

    /// Owners that do not bind this event as an endpoint of their word.
    /// Unlike the aggregate interior mark, this is per original edge.
    pub(super) fn interior_owners(&self, id: usize) -> impl Iterator<Item = usize> + '_ {
        self.owners(id)
            .iter()
            .copied()
            .filter(move |&source| !self.edge_word(source).ends().contains(&(id as u32)))
    }
}
