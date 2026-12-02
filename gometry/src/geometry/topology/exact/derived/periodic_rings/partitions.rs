//! Stage source-owned stations and certify the resulting clock/port partitions.
//!
//! A signed seam visit records how its physical node is reached and which port
//! resumes the original route. Zero-support intervals still carry their clock
//! partition, but never emit a native dart.

use super::super::super::{
    ChartPieceId, ChartPortId, ExactChartPiece, ExactChartPoint, ExactGeographicChartInventory,
    ExactRational, ExactSourceRange, NodedExactChart, SourceEdgeId, SourceEdgeKind,
};
use super::{ContractedIntervals, PeriodicStation, PeriodicStationKind, SeamStationAuthority};
use crate::collections::try_binary_search_by;
use crate::error::{ResourceError, Result};
use crate::geometry::segments::ordering;
use crate::work::Work;

/// One directed interval in an original source's proposed clock partition.
/// A collapsed interval retains the same port at both ends.
#[derive(Clone, Copy)]
struct PartitionLink<'a> {
    range: &'a ExactSourceRange,
    ports: [ChartPortId; 2],
}

/// Coverage of one source clock, kept inline until a second interval arrives.
enum SourcePartition<'a> {
    Missing,
    One(PartitionLink<'a>),
    Split(Vec<PartitionLink<'a>>),
}

impl<'a> SourcePartition<'a> {
    /// Add a drawn or zero-support interval to its issuing source's partition.
    #[expect(
        clippy::indexing_slicing,
        reason = "the partition census covers the source edges that issued both interval kinds"
    )]
    fn record(
        partitions: &mut [Self],
        source: SourceEdgeId,
        interval: PartitionLink<'a>,
        work: &mut impl Work,
    ) -> Result<()> {
        let partition = &mut partitions[source.0 as usize];
        match partition {
            Self::Missing => *partition = Self::One(interval),
            Self::One(first) => {
                work.charge_into_error(2)?;
                *partition = Self::Split(vec![*first, interval]);
            },
            Self::Split(intervals) => intervals.push(interval),
        }
        Ok(())
    }
}

/// Count explicit original point records at each port of the drawn chart.
struct PortRootCounts(Vec<usize>);

impl PortRootCounts {
    #[expect(
        clippy::indexing_slicing,
        reason = "original point occurrences name ports from the same issued chart"
    )]
    fn collect(chart: &NodedExactChart, work: &mut impl Work) -> Result<Self> {
        work.charge_product_into_error(chart.ports.len(), 1)?;
        let mut counts = vec![0_usize; chart.ports.len()];
        for port in &chart.source_point_ports {
            work.charge_into_error(1)?;
            let count = &mut counts[port.0 as usize];
            *count = count.wrapping_add(1);
        }
        Ok(Self(counts))
    }

    /// Number of original records converging on this exact port, not its seam twin.
    #[expect(
        clippy::indexing_slicing,
        reason = "the admitted port ID belongs to the chart that sizes this count bank"
    )]
    fn at(&self, port: ChartPortId) -> usize {
        self.0[port.0 as usize]
    }
}

impl ExactGeographicChartInventory {
    /// Supply original clock intervals directly to the native noder. A
    /// required station may bend the literal route but cannot invert its
    /// longitude order. The general signed reviewer can certify vertical
    /// sublinks of bounded rings; strict longitude words cannot use them.
    pub(in crate::geometry::topology::exact::derived) fn stage_periodic_stations(
        &self,
        pieces: Vec<ExactChartPiece>,
        stations: &[Vec<PeriodicStation>],
        review_bounded_sublinks: bool,
        contracted: &ContractedIntervals,
        work: &mut impl Work,
    ) -> Result<Option<Vec<ExactChartPiece>>> {
        if stations.is_empty() {
            return Ok(Some(pieces));
        }
        let mut routed = Vec::new();
        work.charge_product_into_error(pieces.len(), 1)?;
        for (mut piece, required) in pieces.into_iter().zip(stations) {
            const fn ordinate(p: &ExactChartPoint, vertical: bool) -> &ExactRational {
                if vertical { &p.y } else { &p.x }
            }

            work.charge_into_error(1)?;
            let vertical = piece.start.x.try_eq_with_work(&piece.end.x, work)?;
            let forward = ordinate(&piece.start, vertical)
                .try_cmp_with_work(ordinate(&piece.end, vertical), work)?;
            let allow_flat_longitude = review_bounded_sublinks
                && !vertical
                && matches!(
                    self.active_edge(piece.source_edge).kind,
                    SourceEdgeKind::Ring { ring, .. }
                        if self.active_ring(ring).summary.chart_turn == 0,
                );
            let latitude_forward = if allow_flat_longitude {
                piece.start.y.try_cmp_with_work(&piece.end.y, work)?
            } else {
                std::cmp::Ordering::Equal
            };
            let follows =
                |a: &ExactChartPoint, b: &ExactChartPoint, work: &mut _| -> Result<bool> {
                    let order =
                        ordinate(a, vertical).try_cmp_with_work(ordinate(b, vertical), work)?;
                    Ok(order == forward
                        || (order.is_eq()
                            && allow_flat_longitude
                            && !latitude_forward.is_eq()
                            && a.y.try_cmp_with_work(&b.y, work)? == latitude_forward))
                };
            let mut lo = ExactRational::zero();
            for station in required {
                work.charge_into_error(1)?;
                let site = &station.site;
                let repeated =
                    !contracted.is_empty() && piece.start.try_eq_with_work(site, work)?;
                let repeated_end =
                    !contracted.is_empty() && site.try_eq_with_work(&piece.end, work)?;
                if (!repeated && !follows(&piece.start, site, work)?)
                    || (!repeated_end && !follows(site, &piece.end, work)?)
                {
                    return Ok(None);
                }
                let start = std::mem::replace(&mut piece.start, site.try_clone_with_work(work)?);
                let clock = station.clock.try_clone_with_work(work)?;
                let range = ExactSourceRange {
                    start: lo,
                    end: clock.try_clone_with_work(work)?,
                };
                routed.push(ExactChartPiece {
                    id: ChartPieceId(
                        u32::try_from(routed.len()).map_err(|_| ResourceError::SizeOverflow)?,
                    ),
                    source_edge: piece.source_edge,
                    start,
                    end: site.try_clone_with_work(work)?,
                    source_range: range,
                    lift: piece.lift,
                });
                lo = clock;
            }
            piece.id =
                ChartPieceId(u32::try_from(routed.len()).map_err(|_| ResourceError::SizeOverflow)?);
            piece.source_range.start = lo;
            routed.push(piece);
        }
        Ok(Some(routed))
    }

    /// Verify that each realized partition visits exactly the staged
    /// original stations in order. Any extra drawn visit is a different
    /// contact rule, not evidence of original incidence.
    pub(in crate::geometry::topology::exact::derived) fn certify_periodic_grid_partitions<
        W: Work,
    >(
        &self,
        chart: &NodedExactChart,
        stations: &[Vec<PeriodicStation>],
        allow_shared: bool,
        contracted: &ContractedIntervals,
        extra: &mut impl FnMut(SourceEdgeId, ChartPortId, &mut W) -> Result<bool>,
        work: &mut W,
    ) -> Result<Option<Vec<bool>>> {
        work.charge_product_into_error(self.edges.len(), 1)?;
        let mut partitions = std::iter::repeat_with(|| SourcePartition::Missing)
            .take(self.edges.len())
            .collect::<Vec<_>>();
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            if atom.owners.is_empty() || (!allow_shared && atom.owners.len() != 1) {
                return Ok(None);
            }
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let mut ports = atom.ports;
                if owner.reversed {
                    ports.reverse();
                }
                SourcePartition::record(
                    &mut partitions,
                    owner.source_edge,
                    PartitionLink {
                        range: &owner.source_range,
                        ports,
                    },
                    work,
                )?;
            }
        }
        // Zero-support intervals participate in the same clock/port
        // partition as real atoms. They never become native darts.
        for interval in contracted.iter() {
            work.charge_into_error(1)?;
            let Some(found) = try_binary_search_by(&chart.ports, |port| {
                work.charge_into_error(1)?;
                port.point.compare_lex_with_work(&interval.site, work)
            })?
            else {
                return Ok(None);
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "the port search returns only ordinals in this chart's port bank"
            )]
            let port = chart.ports[found].id;
            SourcePartition::record(
                &mut partitions,
                interval.source,
                PartitionLink {
                    range: &interval.range,
                    ports: [port, port],
                },
                work,
            )?;
        }
        let mut roots_by_port = None;
        let mut seam_nodes = Vec::new();
        for (source, partition) in partitions.into_iter().enumerate() {
            work.charge_into_error(1)?;
            let required = stations.get(source).map_or(&[][..], |row| row.as_slice());
            let [from, to] = chart.edge_ports(SourceEdgeId(source as u32));
            let mut intervals = match partition {
                SourcePartition::Missing => return Ok(None),
                SourcePartition::One(PartitionLink { range, ports }) => {
                    if !required.is_empty()
                        || !range.start.is_zero()
                        || !range.end.is_one()
                        || ports != [from, to]
                    {
                        return Ok(None);
                    }
                    continue;
                },
                SourcePartition::Split(intervals) => intervals,
            };
            // A populated partition was issued by a u32 source edge reference.
            let source = SourceEdgeId(source as u32);
            ordering::try_sort_by_with_work(&mut intervals, work, |a, b, work| {
                a.range.start.try_cmp_with_work(&b.range.start, work)
            })?;
            if roots_by_port.is_none() {
                roots_by_port = Some(PortRootCounts::collect(chart, work)?);
            }
            let counts = roots_by_port
                .as_ref()
                .expect("marked split has root counts");
            let mut port = from;
            let zero = ExactRational::zero();
            let one = ExactRational::one();
            let mut start = &zero;
            let mut remaining = required;
            for PartitionLink {
                range,
                ports: [a, b],
            } in intervals
            {
                work.charge_into_error(1)?;
                let upcoming = remaining.split_first();
                let clock = &range.end;
                let order = if let Some((station, _)) = upcoming {
                    let order = clock.try_cmp_with_work(&station.clock, work)?;
                    if order.is_gt() {
                        return Ok(None);
                    }
                    order
                } else {
                    clock.try_cmp_with_work(&one, work)?
                };
                let (end, site, resume) = if let Some((station, tail)) =
                    upcoming.filter(|_| order.is_eq())
                {
                    remaining = tail;
                    let site = b;
                    if !chart
                        .port(site)
                        .point
                        .try_eq_with_work(&station.site, work)?
                    {
                        return Ok(None);
                    }
                    match &station.kind {
                        PeriodicStationKind::Retained { roots } => {
                            if counts.at(site) != *roots {
                                return Ok(None);
                            }
                            (&station.clock, site, site)
                        },
                        PeriodicStationKind::RetainedSeam { .. } => return Ok(None),
                        PeriodicStationKind::SignedSeam { resume, authority } => {
                            let node = chart.node(chart.port(site).node);
                            let [a, b] = chart.ports_at(node.id) else {
                                return Ok(None);
                            };
                            let other = if *a == site { *b } else { *a };
                            let actual = counts
                                .at(site)
                                .checked_add(counts.at(other))
                                .ok_or(ResourceError::SizeOverflow)?;
                            let expected = match authority {
                                SeamStationAuthority::EncodingOnly => 0,
                                SeamStationAuthority::Retained(count) => *count,
                            };
                            if actual != expected
                                || !chart.port(other).point.try_eq_with_work(resume, work)?
                            {
                                return Ok(None);
                            }
                            if matches!(authority, SeamStationAuthority::EncodingOnly) {
                                if seam_nodes.is_empty() {
                                    work.charge_product_into_error(chart.nodes.len(), 1)?;
                                    seam_nodes.resize(chart.nodes.len(), false);
                                }
                                #[expect(
                                    clippy::indexing_slicing,
                                    reason = "only physical nodes issued by the same chart receive encoding flags"
                                )]
                                let encoding = &mut seam_nodes[node.id.0 as usize];
                                *encoding = true;
                            }
                            (&station.clock, site, other)
                        },
                    }
                } else if order.is_lt() && extra(source, b, work)? {
                    (clock, b, b)
                } else {
                    (&one, to, to)
                };
                if a != port
                    || b != site
                    || !range.start.try_eq_with_work(start, work)?
                    || !range.end.try_eq_with_work(end, work)?
                {
                    return Ok(None);
                }
                port = resume;
                start = end;
            }
            let complete_word = remaining.is_empty() && start.is_one();
            if !complete_word || port != to {
                return Ok(None);
            }
        }
        Ok(Some(seam_nodes))
    }
}
