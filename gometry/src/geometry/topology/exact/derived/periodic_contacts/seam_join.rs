//! Exact original-owner continuity across a computational seam join.
//! The join extends each owner's clock map but never supplies a fixed pin.

use super::super::super::{ChartPort, ExactChartAtom, ExactSpanOwner, QuotientNodeId};
use super::{ExactRational, PeriodicMovedSource, Result, Work};

/// Other outer port and matched directed owners of a verified seam join.
pub(super) struct PeriodicCodecPeer<'a> {
    pub(super) outer: &'a ChartPort,
    pub(super) owners: &'a [ExactSpanOwner],
}

impl PeriodicMovedSource {
    /// Find the other signed slice of this original occurrence bundle.
    /// A computational join can continue the clock map, never supply a pin.
    pub(super) fn codec_peer(
        &self,
        atom: &ExactChartAtom,
        join_at_end: bool,
        [cut, outer]: [&ChartPort; 2],
        work: &mut impl Work,
    ) -> Result<Option<PeriodicCodecPeer<'_>>> {
        let mut peer = None;
        for candidate in &self.original.atoms {
            work.charge_into_error(1)?;
            let [a, b] = candidate.ports;
            for (at_end, [port, other]) in [(false, [a, b]), (true, [b, a])] {
                let port = self.original.port(port);
                if port.node == cut.node
                    && port.id != cut.id
                    && peer.replace((candidate, at_end, port, other)).is_some()
                {
                    return Ok(None);
                }
            }
        }
        let Some((peer, peer_at_end, opposite, other)) = peer else {
            return Ok(None);
        };
        let other = self.original.port(other);
        if self.is_codec_join(other.node) || atom.owners.len() != peer.owners.len() {
            return Ok(None);
        }
        let first_width = cut.point.x.try_subtract_with_work(&outer.point.x, work)?;
        let second_width = other
            .point
            .x
            .try_subtract_with_work(&opposite.point.x, work)?;
        let direction = first_width.try_cmp_with_work(&ExactRational::zero(), work)?;
        if direction.is_eq()
            || second_width.try_cmp_with_work(&ExactRational::zero(), work)? != direction
        {
            return Ok(None);
        }
        for (left, right) in atom.owners.iter().zip(&peer.owners) {
            work.charge_into_error(1)?;
            let forward = join_at_end != left.reversed;
            let peer_forward = peer_at_end == right.reversed;
            if left.source_edge != right.source_edge
                || forward != peer_forward
                || right.lift.checked_sub(left.lift) != Some(if direction.is_gt() { 1 } else { -1 })
            {
                return Ok(None);
            }
            let (a, b, c, d) = if forward {
                (
                    &left.source_range.start,
                    &left.source_range.end,
                    &right.source_range.start,
                    &right.source_range.end,
                )
            } else {
                (
                    &left.source_range.end,
                    &left.source_range.start,
                    &right.source_range.end,
                    &right.source_range.start,
                )
            };
            if !b.try_eq_with_work(c, work)?
                || !b
                    .try_subtract_with_work(a, work)?
                    .try_product_with_work(&second_width, work)?
                    .try_eq_with_work(
                        &d.try_subtract_with_work(c, work)?
                            .try_product_with_work(&first_width, work)?,
                        work,
                    )?
            {
                return Ok(None);
            }
        }
        Ok(Some(PeriodicCodecPeer {
            outer: other,
            owners: &peer.owners,
        }))
    }

    /// Whether an original node only joins the two signed seam slices.
    #[expect(
        clippy::indexing_slicing,
        reason = "codec flags are copied from the admission of this original chart's physical nodes"
    )]
    pub(super) fn is_codec_join(&self, node: QuotientNodeId) -> bool {
        self.codec_joins[node.0 as usize]
    }
}
