//! Retained witnesses for exact Chart intervals contracted to one site.
//!
//! The contact proofs issue sorted source links and terminal wires. The
//! contraction owner matches later pieces and transfers independently retained
//! donor clocks without admitting new geometry.

use super::super::QuotientNodeId;
use super::{
    ChartGridFieldChoices, ChartPieceId, ExactChartPiece, ExactChartPoint, ExactSourceRange,
    ResourceError, Result, SourceEdgeId, Work,
};
use crate::collections::try_partition_point;

/// Original zero-support atoms, ordered by directed source and clock.
/// A cut of one of these atoms still has the same contraction authority.
#[derive(Default)]
pub(in crate::geometry::topology) struct ContractedIntervals {
    links: Vec<ContractedInterval>,
    terminals: Vec<(QuotientNodeId, SourceEdgeId)>,
    /// A single connected unicyclic cluster needs a sewn lost-face proof.
    confined_cycle: bool,
    fields: super::ChartGridFieldChoices,
}

/// One original interval and its only admitted literal image.
pub(super) struct ContractedInterval {
    pub source: SourceEdgeId,
    pub range: ExactSourceRange,
    pub site: ExactChartPoint,
}

impl ContractedIntervals {
    /// Retain the contact proof's directed source/clock and terminal/node order.
    pub(super) const fn from_admitted(
        links: Vec<ContractedInterval>,
        terminals: Vec<(QuotientNodeId, SourceEdgeId)>,
        confined_cycle: bool,
        fields: ChartGridFieldChoices,
    ) -> Self {
        Self {
            links,
            terminals,
            confined_cycle,
            fields,
        }
    }

    /// Borrow the terminal roster in settled original-node order.
    pub(super) fn terminals(&self) -> &[(QuotientNodeId, SourceEdgeId)] {
        &self.terminals
    }

    /// Find the independently surviving wire at this original terminal.
    #[expect(
        clippy::indexing_slicing,
        reason = "the binary search returns an ordinal in the same terminal roster"
    )]
    pub(in crate::geometry::topology) fn wire_at(
        &self,
        node: QuotientNodeId,
        work: &mut impl Work,
    ) -> Result<Option<SourceEdgeId>> {
        if self.terminals.is_empty() {
            return Ok(None);
        }
        work.charge_into_error(u64::from(self.terminals.len().ilog2()).wrapping_add(1))?;
        Ok(self
            .terminals
            .binary_search_by_key(&node, |&(site, _)| site)
            .ok()
            .map(|index| self.terminals[index].1))
    }

    /// Publish the original donor clock choices for the retained literal sites.
    pub(super) fn retain_fields(
        &self,
        into: &mut ChartGridFieldChoices,
        work: &mut impl Work,
    ) -> Result<()> {
        for (site, donor, clock) in &self.fields.entries {
            work.charge_into_error(1)?;
            into.entries
                .push((*site, *donor, clock.try_clone_with_work(work)?));
        }
        Ok(())
    }

    pub(in crate::geometry::topology) const fn is_empty(&self) -> bool {
        self.links.is_empty()
    }
    pub(in crate::geometry::topology) const fn needs_lost_face(&self) -> bool {
        self.confined_cycle
    }
    const fn len(&self) -> usize {
        self.links.len()
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = &ContractedInterval> {
        self.links.iter()
    }

    /// Find the contracted atom containing a positive directed subrange.
    pub(in crate::geometry::topology) fn covers(
        &self,
        source: SourceEdgeId,
        range: &ExactSourceRange,
        work: &mut impl Work,
    ) -> Result<bool> {
        Ok(self.covering(source, range, work)?.is_some())
    }

    pub(super) fn remove_zero_pieces(
        &self,
        pieces: Vec<ExactChartPiece>,
        work: &mut impl Work,
    ) -> Result<Option<Vec<ExactChartPiece>>> {
        if self.is_empty() {
            return Ok(Some(pieces));
        }
        let mut surviving = Vec::new();
        for mut piece in pieces {
            if let Some(removed) = self.covering(piece.source_edge, &piece.source_range, work)? {
                if !piece
                    .source_range
                    .start
                    .try_eq_with_work(&removed.range.start, work)?
                    || !piece
                        .source_range
                        .end
                        .try_eq_with_work(&removed.range.end, work)?
                    || !piece.start.try_eq_with_work(&removed.site, work)?
                    || !piece.end.try_eq_with_work(&removed.site, work)?
                {
                    return Ok(None);
                }
            } else {
                if piece.start.try_eq_with_work(&piece.end, work)? {
                    return Ok(None);
                }
                piece.id = ChartPieceId(
                    u32::try_from(surviving.len()).map_err(|_| ResourceError::SizeOverflow)?,
                );
                surviving.push(piece);
            }
        }
        Ok(Some(surviving))
    }

    fn covering(
        &self,
        source: SourceEdgeId,
        range: &ExactSourceRange,
        work: &mut impl Work,
    ) -> Result<Option<&ContractedInterval>> {
        let lo = try_partition_point(&self.links, |item| {
            work.charge_into_error(1)?;
            Ok(item.source < source
                || (item.source == source
                    && !item
                        .range
                        .end
                        .try_cmp_with_work(&range.start, work)?
                        .is_gt()))
        })?;
        let Some(item) = self.links.get(lo) else {
            return Ok(None);
        };
        if item.source != source
            || item
                .range
                .start
                .try_cmp_with_work(&range.start, work)?
                .is_gt()
            || item.range.end.try_cmp_with_work(&range.end, work)?.is_lt()
        {
            return Ok(None);
        }
        Ok(Some(item))
    }

    /// Test whether this authored edge owns any contracted interval.
    pub(super) fn has_source(&self, source: SourceEdgeId, work: &mut impl Work) -> Result<bool> {
        if self.is_empty() {
            return Ok(false);
        }
        work.charge_product_into_error((self.len().ilog2() as usize).wrapping_add(1), 1)?;
        Ok(self
            .links
            .binary_search_by_key(&source, |item| item.source)
            .is_ok())
    }
}
