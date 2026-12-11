//! Necessary open-host test for the private seam gap of a longitude-monotone rim.

use std::cmp::Ordering;

use super::{
    ExactChartPoint, ExactGeographicChartInventory, ExactQuotientKey, ExactRational, PeriodicGap,
    PeriodicMovedSource, PeriodicVisits, Result, SourceEdgeId, SourceEdgeKind, Work,
};

/// The two sides of a one-turn longitude graph are distinguished by the
/// strict height order at the seam. Neither the cut nor a visit grants a
/// contact with a point that was originally isolated.
pub(super) struct SeamHost<'a> {
    gap: PeriodicGap,
    pins: [&'a ExactChartPoint; 2],
    cut: &'a ExactRational,
    point: &'a ExactRational,
    side: Ordering,
}

impl<'a> SeamHost<'a> {
    /// A single unpartitioned private gap with a single detached seam point.
    /// Other domains keep the unrestricted native reviewer.
    pub(super) fn prepare(
        sources: &'a ExactGeographicChartInventory,
        prepared: &'a PeriodicMovedSource,
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        let ([gap], [port], [point]) = (
            prepared.strict_pin_gaps.as_slice(),
            prepared.original.source_point_ports.as_ref(),
            prepared.geometry.points.as_slice(),
        ) else {
            return Ok(None);
        };
        if !sources.lines.is_empty()
            || prepared.clustered
            || !prepared.contracted.is_empty()
            || !prepared.mandatory_point_stations.is_empty()
            || !prepared
                .edges
                .required_stations(SourceEdgeId(gap.source as u32))
                .is_empty()
        {
            return Ok(None);
        }
        let old = &prepared.original;
        let node = old.port(*port).node;
        let ExactQuotientKey::Seam(original_y) = &old.node(node).key else {
            return Ok(None);
        };
        for atom in &old.atoms {
            work.charge_into_error(1)?;
            if atom.ports.iter().any(|&port| old.port(port).node == node) {
                return Ok(None);
            }
        }
        if !sources.periodic_contact_rim_is_meridian_monotone(prepared, gap.source, work)? {
            return Ok(None);
        }
        let half = sources.frame.longitude().half_period();
        let west = ExactRational::from_f64(-half);
        let east = ExactRational::from_f64(half);
        let SourceEdgeKind::Ring { ring, .. } =
            sources.active_edge(SourceEdgeId(gap.source as u32)).kind
        else {
            return Ok(None);
        };
        // Only this gap may change; verify every other carrier of *this*
        // separating ring is an unchanged word strictly inside the sheet.
        // Another ring cannot connect the two sides of this graph.
        for source in sources.active_ring(ring).source_edges.clone() {
            work.charge_into_error(1)?;
            if source == gap.source {
                continue;
            }
            let source_id = SourceEdgeId(source as u32);
            let piece = prepared.edges.base_piece(source_id);
            if !prepared.edges.required_stations(source_id).is_empty() {
                return Ok(None);
            }
            for x in [&piece.start.x, &piece.end.x] {
                if !x.try_cmp_with_work(&west, work)?.is_gt()
                    || !x.try_cmp_with_work(&east, work)?.is_lt()
                {
                    return Ok(None);
                }
            }
        }
        // Preparation admits at most two signed ingress pieces per source. A
        // nonterminal end is the exact codec crossing, in the first pin's lift.
        for piece in &sources.pieces {
            work.charge_into_error(1)?;
            if piece.source_edge.0 as usize != gap.source || piece.source_range.end.is_one() {
                continue;
            }
            let side = original_y.try_cmp_with_work(&piece.end.y, work)?;
            let pins = prepared.edges.base_piece(SourceEdgeId(gap.source as u32));
            let cut = &piece.end.x;
            if !cut.try_eq_with_work(&east, work)? && !cut.try_eq_with_work(&west, work)? {
                continue;
            }
            let width = pins.end.x.try_subtract_with_work(&pins.start.x, work)?;
            let period = sources.frame.longitude().period();
            if !width
                .try_cmp_with_work(&ExactRational::from_f64(period), work)?
                .is_lt()
                || !width
                    .try_cmp_with_work(&ExactRational::from_f64(-period), work)?
                    .is_gt()
            {
                continue;
            }
            let a = pins.start.x.try_cmp_with_work(cut, work)?;
            let b = pins.end.x.try_cmp_with_work(cut, work)?;
            if !side.is_eq() && !a.is_eq() && !b.is_eq() && a != b {
                // Signed station preparation verifies both seam aliases are
                // fixed literals when the original has a real seam point.
                return Ok(Some(Self {
                    gap: *gap,
                    pins: [&pins.start, &pins.end],
                    cut,
                    point: &point.y,
                    side,
                }));
            }
        }
        Ok(None)
    }

    /// Check only a necessary condition on the same ordered word. A
    /// passing word still needs its complete clock, fan and face receipts.
    pub(super) fn permits(&self, visits: &PeriodicVisits, work: &mut impl Work) -> Result<bool> {
        // The private strict roster supplies only the named gap. If a future
        // roster includes other slots, leave those words to the native review.
        for visit in visits {
            work.charge_into_error(1)?;
            if visit.gap != self.gap {
                return Ok(true);
            }
        }
        self.permits_sites(visits.iter().map(|visit| &visit.mark.site), work)
    }

    fn permits_sites<'p>(
        &'p self,
        sites: impl Iterator<Item = &'p ExactChartPoint>,
        work: &mut impl Work,
    ) -> Result<bool> {
        let [mut previous, end] = self.pins;
        let direction = previous.x.try_cmp_with_work(&end.x, work)?;
        let mut crossing = None;
        for next in sites.chain([end]) {
            work.charge_into_error(1)?;
            if previous.x.try_cmp_with_work(&next.x, work)? != direction {
                // A vertical, fold-back or recrossing word needs the general
                // review, even when its first crossing is on the wrong side.
                return Ok(true);
            }
            if crossing.is_none() && next.x.try_cmp_with_work(self.cut, work)? != direction {
                crossing = Some([previous, next]);
            }
            previous = next;
        }
        let chord = crossing.expect("the fixed outer pins strictly bracket the seam");
        let height = ExactGeographicChartInventory::paired_height_at(chord, self.cut, work)?;
        Ok(self.point.try_cmp_with_work(&height, work)? == self.side)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::topology::grid_recovery::GridWork;

    #[test]
    fn chart_grid_strict_seam_host_excludes_only_proved_wrong_side() {
        let point = |(x, y)| {
            ExactChartPoint::from_rationals(ExactRational::from_f64(x), ExactRational::from_f64(y))
        };
        let [start, end] = [(170., 80.), (270., 75.)].map(point);
        let cut = ExactRational::from_f64(180.);
        let mut work = GridWork::new("strict seam host", 100_000);
        for reverse in [false, true] {
            for (ordinate, side, knots, expected) in [
                // The original point above the rim must remain above.
                (79.5, Ordering::Greater, &[][..], false),
                (79.5, Ordering::Greater, &[(171., 80.)], false),
                (79.5, Ordering::Greater, &[(185., 79.)], true),
                (82., Ordering::Greater, &[(171., 80.)], true),
                // Formerly exterior on the other side of the separating rim.
                (79.5, Ordering::Less, &[(171., 80.)], true),
                (79.5, Ordering::Less, &[(185., 79.)], false),
                // Even with a wrong first crossing, abstain on vertical or
                // fold-back words rather than judging a later crossing by it.
                (79.5, Ordering::Greater, &[(180., 80.), (180., 79.)], true),
                (79.5, Ordering::Greater, &[(181., 80.), (179., 79.)], true),
            ] {
                let ordinate = ExactRational::from_f64(ordinate);
                let host = SeamHost {
                    gap: PeriodicGap { source: 0, at: 0 },
                    pins: if reverse {
                        [&end, &start]
                    } else {
                        [&start, &end]
                    },
                    cut: &cut,
                    point: &ordinate,
                    side,
                };
                let mut sites: Vec<_> = knots.iter().copied().map(point).collect();
                if reverse {
                    sites.reverse();
                }
                assert_eq!(
                    host.permits_sites(sites.iter(), &mut work).unwrap(),
                    expected
                );
            }
        }
    }
}
