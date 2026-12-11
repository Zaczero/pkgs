//! A necessary isolated-host side on a strictly longitude-monotone full turn.
//! This witness can postpone a native review, never authorize a station or a descendant.

use super::super::SourceEdgeKind;
use super::{
    ExactChartPoint, ExactRational, HostRetry, PeriodicMovedSource, PeriodicVisits, Result,
    SourceEdgeId, Work,
};
use crate::geometry::exact_point::exact_orientation_with_work;
use crate::geometry::numerics::product::ExactSign;

#[derive(Clone, Copy)]
pub(super) struct CapHost(ExactSign);

impl CapHost {
    /// Both independent point positions and this edge must be on their native sheet.
    /// The prepared noncontracted edge directions agree with the original directions.
    /// A valid staged word preserves each strict direction, including across seam splits;
    /// a single turn of such edges has exactly one rim passage at the interior longitude.
    pub(super) fn for_source(
        retry: &HostRetry<'_>,
        source: SourceEdgeId,
        ordinal: usize,
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        let HostRetry {
            prepared,
            inventory,
            allow_shared,
            ..
        } = *retry;
        if allow_shared
            || !prepared.contracted.is_empty()
            || prepared.clustered
            || !prepared.mandatory_point_stations.is_empty()
            || !inventory.lines.is_empty()
        {
            return Ok(None);
        }
        let SourceEdgeKind::Ring { ring, .. } = inventory.active_edge(source).kind else {
            return Ok(None);
        };
        let ring = inventory.active_ring(ring);
        let pole = inventory
            .frame
            .chart_pole_latitude(crate::geographic::ChartPole::North)
            .abs();
        if !matches!(ring.summary.chart_turn, -1 | 1)
            || ring.summary.north.get().abs() >= pole
            || ring.summary.south.get().abs() >= pole
        {
            return Ok(None);
        }
        let piece = prepared.edges.base_piece(source);
        let point = prepared
            .geometry
            .points
            .get(ordinal)
            .expect("isolated native host ordinal names a positioned point");
        let Some(port) = prepared.original.source_point_ports.get(ordinal) else {
            return Ok(None);
        };
        let original = &prepared.original.port(*port).point;
        let [a, b] = prepared.edges.signed_endpoints(source);
        let direction = piece.start.x.try_cmp_with_work(&piece.end.x, work)?;
        if direction.is_eq()
            || a.x.try_cmp_with_work(&original.x, work)? != direction
            || original.x.try_cmp_with_work(&b.x, work)? != direction
            || piece.start.x.try_cmp_with_work(&point.x, work)? != direction
            || point.x.try_cmp_with_work(&piece.end.x, work)? != direction
        {
            return Ok(None);
        }
        let bound = ExactRational::from_f64(pole);
        let lower = ExactRational::from_f64(-pole);
        for edge in ring.source_edges.clone() {
            work.charge_into_error(1)?;
            let p = prepared.edges.base_piece(SourceEdgeId(edge as u32));
            if p.start.x.try_cmp_with_work(&p.end.x, work)? != direction
                || !p.start.y.try_cmp_with_work(&lower, work)?.is_gt()
                || !p.start.y.try_cmp_with_work(&bound, work)?.is_lt()
            {
                return Ok(None);
            }
        }
        let side = exact_orientation_with_work(a, b, original, work)?;
        Ok((side != ExactSign::Zero).then_some(Self(side)))
    }

    /// Use the actual ordered word, including previous visits in the edited gap.
    /// A word that backtracks cannot pass staging. A side match still needs full review.
    pub(super) fn misses(
        self,
        prepared: &PeriodicMovedSource,
        source: usize,
        ordinal: usize,
        visits: &PeriodicVisits,
        work: &mut impl Work,
    ) -> Result<bool> {
        let point = prepared
            .geometry
            .points
            .get(ordinal)
            .expect("witness was made on this positioned point bank");
        let source_id = SourceEdgeId(source as u32);
        let p = prepared.edges.base_piece(source_id);
        let mut previous = &p.start;
        work.charge_product_into_error(visits.len(), 1)?;
        let mut visits = visits.iter().filter(|v| v.gap.source == source).peekable();
        for (gap, next) in prepared
            .edges
            .required_stations(source_id)
            .iter()
            .map(|s| &s.site)
            .chain(std::iter::once(&p.end))
            .enumerate()
        {
            work.charge_into_error(1)?;
            while let Some(visit) = visits.next_if(|v| v.gap.at == gap) {
                work.charge_into_error(1)?;
                if let Some(side) = side_at(previous, &visit.mark.site, point, work)? {
                    return Ok(side != self.0);
                }
                previous = &visit.mark.site;
            }
            if let Some(side) = side_at(previous, next, point, work)? {
                return Ok(side != self.0);
            }
            previous = next;
        }
        Ok(false)
    }
}

fn side_at(
    a: &ExactChartPoint,
    b: &ExactChartPoint,
    p: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<Option<ExactSign>> {
    let start = a.x.try_cmp_with_work(&p.x, work)?;
    let end = b.x.try_cmp_with_work(&p.x, work)?;
    if start == end {
        return Ok(None);
    }
    Ok(Some(exact_orientation_with_work(a, b, p, work)?))
}
