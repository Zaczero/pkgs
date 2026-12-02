//! Grid words for periodic rings and proof of the corresponding open bands.
//!
//! These routes keep original meridian clocks and seam stations through noding.
//! The interval and partition checks also qualify the ring drawings proposed
//! by periodic contact recovery. Selection and coordinate publication stay
//! with the assembled quotient.

use std::cmp::Ordering;

use super::super::{
    ChartNoder, ChartPieceId, ExactChartPiece, ExactChartPoint, ExactGeographicChartInventory,
    ExactRational, ExactSourceRange, NodedExactChart, ProofNodingGrowth, SourceEdgeId,
    SourceLineId, source_chart_point,
};
use super::{
    ContractedIntervals, DetachedPeriodicEdge, PeriodicRouteProof, PeriodicStation,
    PeriodicStationKind, ProxyGeometry, SeamStationAuthority, periodic_seam_literals,
};
use crate::collections::try_partition_point;
use crate::error::{ResourceError, Result};
use crate::geographic::ChartPole;
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::segments::ordering;
use crate::geometry::{Point, same_topological_coordinate};
use crate::work::Work;

mod partitions;
mod words;

/// Original line roles in the periodic route search. The same row records whether
/// the line leaves its meridian and whether any of its occurrences meets a ring.
struct PeriodicLineRoles(Vec<u8>);

impl PeriodicLineRoles {
    const ORDINARY: u8 = 1;
    const RING_CONTACT: u8 = 2;

    fn new(line_count: usize) -> Self {
        Self(vec![0; line_count])
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "a line ID is issued by the source inventory that sized these rows"
    )]
    fn role(&self, line: SourceLineId) -> u8 {
        self.0[line.0 as usize]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "a line ID is issued by the source inventory that sized these rows"
    )]
    fn include(&mut self, line: SourceLineId, flag: u8) {
        self.0[line.0 as usize] |= flag;
    }

    fn ordinary(&self, line: SourceLineId) -> bool {
        self.role(line) & Self::ORDINARY != 0
    }

    fn has_ordinary(&self) -> bool {
        self.0.iter().any(|&role| role & Self::ORDINARY != 0)
    }

    fn touches_ring(&self, line: SourceLineId) -> bool {
        self.role(line) & Self::RING_CONTACT != 0
    }
}

/// Original carriers whose periodic run is forced onto a common literal boundary.
struct ForcedCarriers(Vec<bool>);

impl ForcedCarriers {
    #[expect(
        clippy::indexing_slicing,
        reason = "paired runs and their atoms use this original edge census"
    )]
    fn contains(&self, carrier: SourceEdgeId) -> bool {
        self.0[carrier.0 as usize]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the run's retained carrier belongs to this original edge census"
    )]
    fn include(&mut self, carrier: SourceEdgeId) {
        self.0[carrier.0 as usize] = true;
    }
}

/// The station word of an original carrier admitted to this periodic route.
#[expect(
    clippy::indexing_slicing,
    reason = "the route stages one station row per original source edge"
)]
const fn station_row(
    stations: &mut [Vec<PeriodicStation>],
    carrier: SourceEdgeId,
) -> &mut Vec<PeriodicStation> {
    &mut stations[carrier.0 as usize]
}

/// Source-backed station words and the areal bands that remain between them.
struct PairedPinPartition {
    stations: Vec<Vec<PeriodicStation>>,
    forced: ForcedCarriers,
    surviving_bands: usize,
}

/// Ordered original-clock evidence: a strict open side or a point contact.
enum PeriodicContactMark {
    Below,
    Contact(ExactRational),
    Above,
}

impl PeriodicContactMark {
    const fn order(&self) -> Ordering {
        match self {
            Self::Below => Ordering::Less,
            Self::Contact(_) => Ordering::Equal,
            Self::Above => Ordering::Greater,
        }
    }
}

/// Mandatory drawn stations and line rows requiring a separate open host receipt.
struct RequiredStationWords {
    stations: Vec<Vec<PeriodicStation>>,
    detached: Vec<SourceLineId>,
}

impl ExactGeographicChartInventory {
    /// Prepare one north-cap boundary or two strictly separated,
    /// longitude-monotone north-cap boundaries. Each carrier may have an
    /// encoding-only signed-seam split, distinct from retained stations.
    pub(in crate::geometry::topology) fn direct_grid_periodic_rings(
        &self,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Option<(NodedExactChart, Vec<bool>, PeriodicRouteProof)>> {
        if !matches!(self.rings.len(), 1 | 2) {
            return Ok(None);
        }
        // A meridian can cross one occupied periodic component: a cap
        // or an explicit belt. Its original contacts determine the
        // visited sides, independent of collection packaging or row.
        if !self.lines.is_empty() && self.polygons.len() != 1 {
            return Ok(None);
        }
        work.charge_product_into_error(self.lines.len(), 1)?;
        let has_polyline = self.lines.iter().any(|line| line.source_edges.len() > 1);
        // This path owns a pair of original caps or their one explicit
        // two-boundary result, not arbitrary full-turn polygon layouts.
        for polygon in &self.polygons {
            work.charge_into_error(1)?;
            if polygon.is_full()
                || (polygon.rings.len() == 2
                    && self
                        .polygon_rings(polygon)
                        .iter()
                        .any(|r| r.interior.is_none()))
            {
                return Ok(None);
            }
        }
        let mut latitude = [[[f64::INFINITY, f64::NEG_INFINITY]; 2]; 2];
        for ring in &self.rings {
            work.charge_into_error(1)?;
            if !matches!(ring.summary.chart_turn, -1 | 1)
                || ring.summary.bounded_pole() != Some(ChartPole::North)
            {
                return Ok(None);
            }
        }
        let snap = |p: &ExactChartPoint, work: &mut _| -> Result<_> {
            Ok(Point::new_raw_xy(
                grid.axis_literal_with_work(0, &p.x, work)?,
                grid.axis_literal_with_work(1, &p.y, work)?,
            ))
        };
        work.charge_product_into_error(self.edges.len(), 2)?;
        let mut endpoints = Vec::with_capacity(self.edges.len());
        let mut pieces = Vec::with_capacity(self.edges.len());
        let mut base_lifts = Vec::new();
        work.charge_product_into_error(self.lines.len(), 1)?;
        let mut line_roles = PeriodicLineRoles::new(self.lines.len());
        let mut fixed_longitudes = self.lines.is_empty() && self.source_catalog.points.is_empty();
        let native_period = self.frame.longitude().period();
        let half = self.frame.longitude().half_period();
        let pole = self.frame.chart_pole_latitude(ChartPole::North);
        let period = ExactRational::from_f64(native_period);
        for (index, source_pieces) in self
            .pieces
            .chunk_by(|a, b| a.source_edge == b.source_edge)
            .enumerate()
        {
            work.charge_into_error(1)?;
            let (Some(first), Some(last)) = (source_pieces.first(), source_pieces.last()) else {
                return Ok(None);
            };
            if first.source_edge.0 as usize != index
                || !first.source_range.start.is_zero()
                || !last.source_range.end.is_one()
                || source_pieces.len() > 2
            {
                return Ok(None);
            }
            let sheet = last
                .lift
                .checked_sub(first.lift)
                .ok_or(ResourceError::SizeOverflow)?;
            if source_pieces.len() == 2 && !matches!(sheet, -1 | 1) {
                return Ok(None);
            }
            let (original_start, original_end) = (&first.start, &last.end);
            let [a, b] = [snap(original_start, work)?, snap(original_end, work)?];
            if let super::super::SourceEdgeKind::Line { line } =
                self.active_edge(SourceEdgeId(index as u32)).kind
            {
                let shift = ExactRational::from_f64(native_period * sheet as f64);
                let orig_end = original_end.x.try_add_with_work(&shift, work)?;
                let drawn_end = ExactRational::from_f64(b.x).try_add_with_work(&shift, work)?;
                let direction = original_start.x.try_cmp_with_work(&orig_end, work)?;
                let start = ExactRational::from_f64(a.x);
                let exact_half = ExactRational::from_f64(half);
                let short = |left: &ExactRational, right: &ExactRational, work: &mut _| {
                    let delta = if direction.is_gt() {
                        left.try_subtract_with_work(right, work)?
                    } else {
                        right.try_subtract_with_work(left, work)?
                    };
                    delta
                        .try_cmp_with_work(&exact_half, work)
                        .map(std::cmp::Ordering::is_lt)
                };
                for (original, site) in [(original_start, a), (original_end, b)] {
                    let old = original.x.round_with_work(work)?;
                    if old.abs() > half
                        || site.x.abs() > half
                        || ((self.frame.is_literal_seam(old) || self.frame.is_literal_seam(site.x))
                            && (direction.is_eq()
                                || !same_topological_coordinate(old, site.x)
                                || !periodic_seam_literals(grid, self.frame, work)?))
                        || site.y.abs() >= pole
                        || original.y.round_with_work(work)?.abs() >= pole
                    {
                        return Ok(None);
                    }
                }
                if start.try_cmp_with_work(&drawn_end, work)? != direction
                    || !short(&original_start.x, &orig_end, work)?
                    || !short(&start, &drawn_end, work)?
                    || (direction.is_eq() && same_topological_coordinate(a.y, b.y))
                {
                    return Ok(None);
                }
                if !direction.is_eq() {
                    line_roles.include(line, PeriodicLineRoles::ORDINARY);
                }
            } else {
                let super::super::SourceEdgeKind::Ring { ring, .. } =
                    self.active_edge(SourceEdgeId(index as u32)).kind
                else {
                    return Ok(None);
                };
                let turn = self.active_ring(ring).summary.chart_turn;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "admission restricts the original roster to at most two rings"
                )]
                let ring_latitudes = &mut latitude[ring.0 as usize];
                let lift = ExactRational::from_f64(native_period * sheet as f64);
                let end = original_end.x.try_add_with_work(&lift, work)?;
                let order = original_start.x.try_cmp_with_work(&end, work)?;
                if order.is_eq() || order.is_lt() != (turn > 0) {
                    return Ok(None);
                }
                for (original, site) in [(original_start, a), (original_end, b)] {
                    if site.y <= 0.0 || site.y >= pole || site.x.abs() > half {
                        return Ok(None);
                    }
                    for (range, y) in ring_latitudes
                        .iter_mut()
                        .zip([original.y.round_with_work(work)?, site.y])
                    {
                        *range = [range[0].min(y), range[1].max(y)];
                    }
                    let old_x = original.x.round_with_work(work)?;
                    if fixed_longitudes {
                        fixed_longitudes = original
                            .x
                            .try_eq_with_work(&ExactRational::from_f64(site.x), work)?;
                    }
                    if (self.frame.is_literal_seam(old_x) || self.frame.is_literal_seam(site.x))
                        && !same_topological_coordinate(old_x, site.x)
                    {
                        return Ok(None);
                    }
                }
                let delta = (b.x + native_period * sheet as f64 - a.x) * turn as f64;
                if !(0.0 < delta && delta < half) {
                    return Ok(None);
                }
            }
            let [start, mut end] = [a, b].map(|p| source_chart_point(self.frame, p));
            endpoints.push([
                start.try_clone_with_work(work)?,
                end.try_clone_with_work(work)?,
            ]);
            work.charge_into_error(1)?;
            base_lifts.push(first.lift);
            if sheet != 0 {
                end.x = end.x.try_add_with_work(
                    &period.try_product_with_work(&ExactRational::from_f64(sheet as f64), work)?,
                    work,
                )?;
            }
            pieces.push(ExactChartPiece {
                id: ChartPieceId(u32::try_from(index).map_err(|_| ResourceError::SizeOverflow)?),
                source_edge: first.source_edge,
                start,
                end,
                source_range: ExactSourceRange {
                    start: ExactRational::zero(),
                    end: ExactRational::one(),
                },
                lift: first.lift,
            });
        }
        if pieces.len() != self.edges.len() {
            return Ok(None);
        }
        let [
            [first_original, first_drawn],
            [second_original, second_drawn],
        ] = latitude;
        let envelope_lower = |[[first_low, first_high], [second_low, second_high]]: [[f64; 2];
                                  2]| {
            if first_high < second_low {
                Some(0)
            } else {
                (second_high < first_low).then_some(1)
            }
        };
        let lower = if self.rings.len() == 2 {
            if let Some(lower) = envelope_lower([first_original, second_original]) {
                lower
            } else if let Some(lower) = self.pointwise_periodic_lower(&self.pieces, work)? {
                lower
            } else {
                return Ok(None);
            }
        } else {
            0
        };
        work.charge_product_into_error(self.source_catalog.points.len(), 1)?;
        let mut points = Vec::with_capacity(self.source_catalog.points.len());
        for (index, root) in self.source_catalog.points.iter().enumerate() {
            work.charge_into_error(1)?;
            let orig = root.point;
            let p = source_chart_point(self.frame, orig);
            let site = Point::new_raw_xy(
                grid.axis_literal_with_work(0, &p.x, work)?,
                self.chart_grid_point_latitude(index, grid, work)?,
            );
            if site.x.abs() > half
                || site.y.abs() > pole
                || self.frame.chart_pole_at(orig.y) != self.frame.chart_pole_at(site.y)
            {
                return Ok(None);
            }
            points.push(source_chart_point(self.frame, site));
        }
        let geometry = ProxyGeometry { endpoints, points };
        let Some(RequiredStationWords {
            mut stations,
            detached,
        }) = self.periodic_required_stations(
            &geometry,
            &base_lifts,
            lower,
            &mut line_roles,
            grid,
            work,
        )?
        else {
            return Ok(None);
        };
        // A paired pin route is considered only after original strict
        // periodic order was certified above. It must independently
        // supply every open interval between the common authored pins.
        let partition = if self.rings.len() == 2
            && detached.is_empty()
            && stations.iter().all(Vec::is_empty)
            && (self.pieces.len() == self.edges.len() || geometry.points.is_empty())
        {
            self.periodic_paired_pin_stations(&pieces, &geometry.points, lower, grid, work)?
        } else {
            None
        };
        let (forced, surviving_bands) = if let Some(PairedPinPartition {
            stations: pins,
            forced,
            surviving_bands: bands,
        }) = partition
        {
            stations = pins;
            (Some(forced), bands)
        } else {
            (None, 0)
        };
        let paired = if forced.is_none() {
            self.paired_meridian_ranges(grid, &stations, work)?
        } else {
            None
        };
        let empty_contractions = ContractedIntervals::default();
        let contracted = paired
            .as_ref()
            .map_or(&empty_contractions, |proof| &proof.contracted);
        let Some(pieces) =
            self.stage_periodic_stations(pieces, &stations, false, contracted, work)?
        else {
            return Ok(None);
        };
        let pieces = if self.pieces.len() == self.edges.len() {
            pieces
        } else {
            let Some(split) = self.split_periodic_signed_seam(pieces, &mut stations, grid, work)?
            else {
                return Ok(None);
            };
            split
        };
        let Some(pieces) = contracted.remove_zero_pieces(pieces, work)? else {
            return Ok(None);
        };
        // Required sites stay within the literal endpoint latitude range
        // by monotone axis snapping, so a disjoint envelope still proves
        // the final route. Otherwise test the actual staged words, not the
        // original snapped chords: a mandatory bend can close the gap.
        let needs_shared_proof = forced.is_none()
            && self.rings.len() == 2
            && envelope_lower([first_drawn, second_drawn]) != Some(lower)
            && self.pointwise_periodic_lower(&pieces, work)? != Some(lower);
        if needs_shared_proof && !fixed_longitudes {
            return Ok(None);
        }
        if let Some(forced) = &forced {
            let expected = if lower == 0 {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            };
            if !self.for_each_periodic_height_interval(
                &pieces,
                |sources, a, b, _| {
                    // Affine heights cannot cross in an open cell when their
                    // endpoints have the same weak order and one is strict.
                    Ok((a.is_eq() || a == expected)
                        && (b.is_eq() || b == expected)
                        && (!(a.is_eq() && b.is_eq())
                            || sources.iter().all(|source| forced.contains(*source))))
                },
                work,
            )? {
                return Ok(None);
            }
        }
        let detached = if forced.is_none()
            && (has_polyline
                || !geometry.points.is_empty()
                || !detached.is_empty()
                || line_roles.has_ordinary())
        {
            let Some(hosts) = self.certify_periodic_hosts(
                &pieces,
                &geometry,
                &detached,
                &line_roles,
                &mut stations,
                work,
            )?
            else {
                // A detached point that switches sides can still try the moved family.
                return Ok(None);
            };
            hosts
        } else {
            Vec::new()
        };
        let mut chart = ChartNoder {
            frame: self.frame,
            pieces: &pieces,
            source: &geometry,
        }
        .node_with_work(&mut ProofNodingGrowth, work)?;
        if needs_shared_proof {
            // These are the minimal mandatory words, with no retained
            // marks or optional knots. Their signed longitude was unchanged;
            // cuts used by the sweep install no station of their own.
            let Some((synthetic, surviving_bands)) =
                self.certify_confined_parallel(&geometry.endpoints, &pieces, &chart, work)?
            else {
                return Ok(None);
            };
            if !self.bind_forced_parallel_fields(&mut chart, &synthetic, None, None, grid, work)? {
                return Ok(None);
            }
            return Ok(Some((
                chart,
                synthetic,
                PeriodicRouteProof::ForcedParallel { surviving_bands },
            )));
        }
        let Some(seam_splits) = self.certify_periodic_grid_partitions(
            &chart,
            &stations,
            forced.is_some() || has_polyline || paired.is_some(),
            contracted,
            &mut |_, _, _| Ok(false),
            work,
        )?
        else {
            return Ok(None);
        };
        if let Some(forced) = &forced {
            for atom in &chart.atoms {
                work.charge_into_error(1)?;
                if atom.owners.len() > 1
                    && (atom.owners.len() != 2
                        || !atom
                            .owners
                            .iter()
                            .all(|owner| forced.contains(owner.source_edge)))
                {
                    return Ok(None);
                }
            }
        }
        if has_polyline {
            for atom in &chart.atoms {
                work.charge_product_into_error(atom.owners.len(), 1)?;
                if let Some((first, rest)) = atom.owners.split_first()
                    && !rest.is_empty()
                {
                    let kind = self.active_edge(first.source_edge).kind;
                    if !matches!(kind, super::super::SourceEdgeKind::Line {line} if !line_roles.ordinary(line))
                        || rest
                            .iter()
                            .any(|owner| self.active_edge(owner.source_edge).kind != kind)
                    {
                        return Ok(None);
                    }
                }
            }
        }
        let proof = if let Some(paired) = paired {
            PeriodicRouteProof::PairedMeridians(Box::new(paired))
        } else if forced.is_some() {
            PeriodicRouteProof::PairedPartition { surviving_bands }
        } else {
            let mut connected_ordinary = false;
            for line in &self.lines {
                work.charge_product_into_error(detached.len().max(1).ilog2() as usize + 1, 1)?;
                let first = self
                    .active_edge(SourceEdgeId(line.source_edges.start as u32))
                    .id;
                connected_ordinary |= line_roles.ordinary(line.id)
                    && detached
                        .binary_search_by_key(&first, |edge| edge.source)
                        .is_err();
            }
            PeriodicRouteProof::StrictOrder {
                detached,
                connected_ordinary,
            }
        };
        Ok(Some((chart, seam_splits, proof)))
    }

    /// Prepare alternating source-backed stations inside a common
    /// longitudinal partition. Equal literals are admitted only at paired
    /// original endpoints; this is not a general noninjective image table.
    fn periodic_paired_pin_stations<W: Work>(
        &self,
        pieces: &[ExactChartPiece],
        points: &[ExactChartPoint],
        lower: usize,
        grid: PlanarGrid,
        work: &mut W,
    ) -> Result<Option<PairedPinPartition>> {
        let mut rows = [Vec::new(), Vec::new()];
        let half = self.frame.longitude().half_period();
        let period = self.frame.longitude().period();
        for (piece, source) in pieces
            .iter()
            .zip(self.pieces.chunk_by(|a, b| a.source_edge == b.source_edge))
        {
            work.charge_into_error(1)?;
            let super::super::SourceEdgeKind::Ring { ring, .. } =
                self.active_edge(piece.source_edge).kind
            else {
                return Ok(None);
            };
            let first = source
                .first()
                .expect("each source chunk has at least one piece");
            let last = source
                .last()
                .expect("each source chunk has at least one piece");
            let forward = piece.start.x.try_cmp_with_work(&piece.end.x, work)?.is_lt();
            let [west, east] = if forward {
                [&piece.start, &piece.end]
            } else {
                [&piece.end, &piece.start]
            };
            let shift = if west
                .x
                .try_cmp_with_work(&ExactRational::from_f64(-half), work)?
                .is_lt()
            {
                period
            } else {
                0.
            };
            let translate =
                |p: &ExactChartPoint, shift: f64, work: &mut W| -> Result<ExactChartPoint> {
                    Ok(ExactChartPoint::from_rationals(
                        p.x.try_add_with_work(&ExactRational::from_f64(shift), work)?,
                        p.y.try_clone_with_work(work)?,
                    ))
                };
            let ends = [translate(west, shift, work)?, translate(east, shift, work)?];
            let start = translate(&first.start, shift, work)?;
            let sheet = last
                .lift
                .checked_sub(first.lift)
                .ok_or(ResourceError::SizeOverflow)?;
            let end = translate(&last.end, shift + period * sheet as f64, work)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "this route admits exactly two original rings before collecting their pieces"
            )]
            let row = &mut rows[ring.0 as usize];
            row.push((
                ends,
                ExactChartPiece {
                    id: piece.id,
                    source_edge: piece.source_edge,
                    start,
                    end,
                    source_range: ExactSourceRange {
                        start: ExactRational::zero(),
                        end: ExactRational::one(),
                    },
                    lift: piece.lift,
                },
                shift,
            ));
        }
        for row in &mut rows {
            ordering::try_sort_by_with_work(row, work, |a, b, work| {
                a.0[0].x.try_cmp_with_work(&b.0[0].x, work)
            })?;
        }
        let [left_row, right_row] = &rows;
        if left_row.len() != right_row.len() || left_row.is_empty() {
            return Ok(None);
        }
        let half = self.frame.longitude().half_period();
        if !periodic_seam_literals(grid, self.frame, work)? {
            return Ok(None);
        }
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let axis_site = grid.axis_literal_with_work(1, &zero, work)?;
        work.charge_product_into_error(self.edges.len(), 1)?;
        let mut stations = std::iter::repeat_with(Vec::new)
            .take(self.edges.len())
            .collect::<Vec<_>>();
        work.charge_product_into_error(self.edges.len(), 1)?;
        let mut forced = ForcedCarriers(vec![false; self.edges.len()]);
        let mut bands = 0_usize;
        // The final height sweep proves disjoint signed interiors. Count
        // each input point once per interval, not once per carrier.
        let mut covered_points = 0_usize;
        for (left, right) in left_row.iter().zip(right_row) {
            work.charge_into_error(1)?;
            for (left, right) in left.0.iter().zip(&right.0) {
                if !left.try_eq_with_work(right, work)? {
                    return Ok(None);
                }
            }
            // Whole-edge admission assigns one original piece to each source ID.
            // Keep that original beside the snapped row throughout pin search.
            let originals = [&left.1, &right.1];
            let mut in_interval = Vec::new();
            for (ordinal, point) in points.iter().enumerate() {
                work.charge_into_error(1)?;
                if left.0[0].x.try_cmp_with_work(&point.x, work)?.is_lt()
                    && point.x.try_cmp_with_work(&left.0[1].x, work)?.is_lt()
                {
                    in_interval.push((ordinal, point));
                }
            }
            // Identical literal endpoints on a constant latitude confine
            // both original intervals by affine monotonicity. Retain the
            // shared interval, and bind only these unavoidable point sites.
            if left.0[0].y.try_eq_with_work(&left.0[1].y, work)? {
                let mut on_run = Vec::new();
                for (_, point) in in_interval {
                    work.charge_into_error(1)?;
                    if !left.0[0].y.try_eq_with_work(&point.y, work)? {
                        return Ok(None);
                    }
                    on_run.push(point);
                }
                ordering::try_sort_by_with_work(&mut on_run, work, |a, b, work| {
                    a.x.try_cmp_with_work(&b.x, work)
                })?;
                for original in originals {
                    let source = original.source_edge;
                    forced.include(source);
                    let stations = station_row(&mut stations, source);
                    let [a, b] = [&original.start, &original.end];
                    let mut pending = on_run.iter().copied().peekable();
                    while let Some(site) = pending.next() {
                        work.charge_into_error(1)?;
                        let mut roots = 1_usize;
                        while let Some(next) = pending.peek()
                            && site.x.try_eq_with_work(&next.x, work)?
                        {
                            pending.next();
                            roots = roots.wrapping_add(1);
                        }
                        let xy = crate::geometry::XY::new(
                            site.x.round_with_work(work)?,
                            site.y.round_with_work(work)?,
                        );
                        let Some([lo, hi]) = grid.literal_interval_on_exact_carrier(
                            [[&a.x, &a.y], [&b.x, &b.y]],
                            [&zero, &one],
                            xy,
                            work,
                        )?
                        else {
                            return Ok(None);
                        };
                        // The original longitudinal parameter
                        // at this longitude is preferred if inside the cell.
                        let projected = site
                            .x
                            .try_subtract_with_work(&a.x, work)?
                            .try_quotient_with_work(
                                &b.x.try_subtract_with_work(&a.x, work)?,
                                work,
                            )?;
                        let clock = if projected.try_cmp_with_work(&lo.value, work)?.is_gt()
                            && projected.try_cmp_with_work(&hi.value, work)?.is_lt()
                        {
                            projected
                        } else {
                            lo.value.try_midpoint_with_work(&hi.value, work)?
                        };
                        if clock.is_zero() || clock.is_one() {
                            return Ok(None);
                        }
                        stations.push(PeriodicStation {
                            site: site.try_clone_with_work(work)?,
                            clock,
                            kind: PeriodicStationKind::Retained { roots },
                        });
                    }
                    ordering::try_sort_by_with_work(stations, work, |a, b, work| {
                        a.clock.try_cmp_with_work(&b.clock, work)
                    })?;
                }
                covered_points = covered_points
                    .checked_add(on_run.len())
                    .ok_or(ResourceError::SizeOverflow)?;
                continue;
            }
            // A detached point may stay detached on a separated band, but
            // only if the same original side of *both* carriers survives.
            // Pair coverage and the full height audit are still required.
            let mut hosts = Vec::new();
            for (ordinal, site) in in_interval {
                work.charge_into_error(1)?;
                let original = source_chart_point(
                    self.frame,
                    self.source_catalog.admitted_point_record(ordinal).point,
                );
                let mut sides = [std::cmp::Ordering::Equal; 2];
                for (side, p) in sides.iter_mut().zip(originals) {
                    let [a, b] = if p.start.x.try_cmp_with_work(&p.end.x, work)?.is_lt() {
                        [&p.start, &p.end]
                    } else {
                        [&p.end, &p.start]
                    };
                    if !a.x.try_cmp_with_work(&original.x, work)?.is_lt()
                        || !original.x.try_cmp_with_work(&b.x, work)?.is_lt()
                    {
                        return Ok(None);
                    }
                    *side = original.y.try_cmp_with_work(
                        &Self::paired_height_at([a, b], &original.x, work)?,
                        work,
                    )?;
                    if side.is_eq() {
                        return Ok(None);
                    }
                }
                hosts.push((site, sides));
            }
            let center = left.0[0].x.try_midpoint_with_work(&left.0[1].x, work)?;
            let center = grid.axis_literal_with_work(0, &center, work)?;
            let at = |x: f64, work: &mut W| -> Result<Option<[PeriodicStation; 2]>> {
                let exact_x = ExactRational::from_f64(x);
                if self.frame.is_literal_seam(x)
                    || !left.0[0].x.try_cmp_with_work(&exact_x, work)?.is_lt()
                    || !exact_x.try_cmp_with_work(&left.0[1].x, work)?.is_lt()
                {
                    return Ok(None);
                }
                let sheet = if x > half { period } else { 0. };
                let signed_x = x - sheet;
                let offset = ExactRational::from_f64(sheet);
                let mut selected = [None, None];
                for (index, (original, selected)) in
                    originals.into_iter().zip(&mut selected).enumerate()
                {
                    let [a, b] = [&original.start, &original.end];
                    let ax = a.x.try_subtract_with_work(&offset, work)?;
                    let bx = b.x.try_subtract_with_work(&offset, work)?;
                    let Some([lo, hi]) = grid.literal_interval_on_exact_carrier(
                        [[&ax, &zero], [&bx, &zero]],
                        [&zero, &one],
                        crate::geometry::XY::new(signed_x, axis_site),
                        work,
                    )?
                    else {
                        return Ok(None);
                    };
                    let center = lo.value.try_midpoint_with_work(&hi.value, work)?;
                    let clock = if (index == lower) == a.y.try_cmp_with_work(&b.y, work)?.is_lt() {
                        lo.value.try_midpoint_with_work(&center, work)?
                    } else {
                        center.try_midpoint_with_work(&hi.value, work)?
                    };
                    let point =
                        super::super::interpolate_exact_segment_with_work(a, b, &clock, work)?;
                    let y = grid.axis_literal_with_work(1, &point.y, work)?;
                    let Some([lo, hi]) = grid.literal_interval_on_exact_carrier(
                        [[&ax, &a.y], [&bx, &b.y]],
                        [&zero, &one],
                        crate::geometry::XY::new(signed_x, y),
                        work,
                    )?
                    else {
                        return Ok(None);
                    };
                    let clock = lo.value.try_midpoint_with_work(&hi.value, work)?;
                    if clock.is_zero() || clock.is_one() {
                        return Ok(None);
                    }
                    work.charge_into_error(1)?;
                    *selected = Some((y, PeriodicStation {
                        site: ExactChartPoint::from_rationals(
                            ExactRational::from_f64(x),
                            ExactRational::from_f64(y),
                        ),
                        clock,
                        kind: PeriodicStationKind::Retained { roots: 0 },
                    }));
                }
                let [(first_y, first), (second_y, second)] =
                    selected.map(|s| s.expect("two independent sampled stations"));
                let (low, high) = if lower == 0 {
                    (first_y, second_y)
                } else {
                    (second_y, first_y)
                };
                if low >= high {
                    return Ok(None);
                }
                let selected = [first, second];
                for (site, sides) in &hosts {
                    for ((interval, bend), side) in [left.0.each_ref(), right.0.each_ref()]
                        .into_iter()
                        .zip(&selected)
                        .zip(sides)
                    {
                        work.charge_into_error(1)?;
                        let endpoints = if site.x.try_cmp_with_work(&bend.site.x, work)?.is_lt() {
                            [interval[0], &bend.site]
                        } else {
                            [&bend.site, interval[1]]
                        };
                        let height = Self::paired_height_at(endpoints, &site.x, work)?;
                        if site.y.try_cmp_with_work(&height, work)? != *side {
                            return Ok(None);
                        }
                    }
                }
                Ok(Some(selected))
            };
            let mut candidate = at(center, work)?;
            if candidate.is_none() {
                let [original, _] = originals;
                let [a, b] = if original
                    .start
                    .x
                    .try_cmp_with_work(&original.end.x, work)?
                    .is_lt()
                {
                    [&original.start.x, &original.end.x]
                } else {
                    [&original.end.x, &original.start.x]
                };
                let carrier = [[a, &zero], [b, &zero]];
                let mut site = grid.literal_at_exact_carrier(carrier, &zero, false, work)?;
                while let Some((next, _)) =
                    grid.next_literal_on_exact_carrier(carrier, [&zero, &one], site, work)?
                {
                    site = next;
                    let x = site.point().x;
                    if !same_topological_coordinate(x, center)
                        && let Some(pair) = at(x, work)?
                    {
                        candidate = Some(pair);
                        break;
                    }
                }
            }
            let Some(candidate) = candidate else {
                return Ok(None);
            };
            bands = bands.wrapping_add(1); // Each admitted longitude interval offers at most one band.
            covered_points = covered_points
                .checked_add(hosts.len())
                .ok_or(ResourceError::SizeOverflow)?;
            for ((original, mut station), shift) in
                originals.into_iter().zip(candidate).zip([left.2, right.2])
            {
                station.site.x = station
                    .site
                    .x
                    .try_subtract_with_work(&ExactRational::from_f64(shift), work)?;
                station_row(&mut stations, original.source_edge).push(station);
            }
        }
        Ok(
            (bands != 0 && covered_points == points.len()).then_some(PairedPinPartition {
                stations,
                forced,
                surviving_bands: bands,
            }),
        )
    }

    /// Split the final routed geometry, never the quantizer input. A
    /// synthetic seam station inherits the route interval's exact clock.
    pub(super) fn split_periodic_signed_seam(
        &self,
        pieces: Vec<ExactChartPiece>,
        stations: &mut Vec<Vec<PeriodicStation>>,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Option<Vec<ExactChartPiece>>> {
        let half = self.frame.longitude().half_period();
        let west = ExactRational::from_f64(-half);
        let east = ExactRational::from_f64(half);
        if stations.is_empty() {
            work.charge_product_into_error(self.edges.len(), 1)?;
            stations.resize_with(self.edges.len(), Vec::new);
        }
        let mut result = Vec::new();
        let mut pieces = pieces.into_iter().peekable();
        let mut prior_source = None;
        let mut sheet = 0_i64;
        let mut station_index = 0_usize;
        while let Some(mut piece) = pieces.next() {
            work.charge_into_error(1)?;
            let source = piece.source_edge;
            if Some(source) != prior_source {
                prior_source = Some(source);
                sheet = 0;
                station_index = 0;
            }
            let row = station_row(stations, source);
            let adjust = |x: &ExactRational, sheet: i64, work: &mut _| {
                x.try_subtract_with_work(
                    &ExactRational::from_f64(self.frame.longitude().period() * sheet as f64),
                    work,
                )
            };
            let mut following_sheet = sheet;
            if sheet != 0 {
                piece.start.x = adjust(&piece.start.x, sheet, work)?;
                piece.end.x = adjust(&piece.end.x, sheet, work)?;
                piece.lift = piece
                    .lift
                    .checked_add(sheet)
                    .ok_or(ResourceError::SizeOverflow)?;
            } else {
                // A required endpoint on the seam belongs to both ports
                // only if the next directed link actually exits the sheet.
                let east_order = piece.end.x.try_cmp_with_work(&east, work)?;
                let west_order = piece.end.x.try_cmp_with_work(&west, work)?;
                let through_endpoint = (east_order.is_eq() || west_order.is_eq())
                    && if let Some(next) = pieces
                        .peek()
                        .filter(|next| next.source_edge == piece.source_edge)
                    {
                        if east_order.is_eq() {
                            next.end.x.try_cmp_with_work(&east, work)?.is_gt()
                        } else {
                            next.end.x.try_cmp_with_work(&west, work)?.is_lt()
                        }
                    } else {
                        false
                    };
                if through_endpoint {
                    let Some(mark) = row.get_mut(station_index) else {
                        return Ok(None);
                    };
                    let roots = match mark.kind {
                        PeriodicStationKind::Retained { roots } if roots != 0 => roots,
                        PeriodicStationKind::RetainedSeam { roots } => roots,
                        PeriodicStationKind::Retained { .. }
                        | PeriodicStationKind::SignedSeam { .. } => return Ok(None),
                    };
                    if !periodic_seam_literals(grid, self.frame, work)? {
                        return Ok(None);
                    }
                    let (opposite, change) = if east_order.is_eq() {
                        (&west, 1)
                    } else {
                        (&east, -1)
                    };
                    mark.kind = PeriodicStationKind::SignedSeam {
                        resume: ExactChartPoint::from_rationals(
                            opposite.try_clone_with_work(work)?,
                            mark.site.y.try_clone_with_work(work)?,
                        ),
                        authority: SeamStationAuthority::Retained(roots),
                    };
                    following_sheet = change;
                } else if east_order.is_gt() || west_order.is_lt() {
                    let (cut, change) = if east_order.is_gt() {
                        (&east, 1)
                    } else {
                        (&west, -1)
                    };
                    let t = cut
                        .try_subtract_with_work(&piece.start.x, work)?
                        .try_quotient_with_work(
                            &piece.end.x.try_subtract_with_work(&piece.start.x, work)?,
                            work,
                        )?;
                    if t.is_zero()
                        || t.is_one()
                        || !super::super::in_unit_interval_with_work(&t, work)?
                    {
                        return Ok(None);
                    }
                    let at = super::super::interpolate_exact_segment_with_work(
                        &piece.start,
                        &piece.end,
                        &t,
                        work,
                    )?;
                    let resume = ExactChartPoint::from_rationals(
                        adjust(cut, change, work)?,
                        at.y.try_clone_with_work(work)?,
                    );
                    let clock = piece.source_range.compose_with_work(&t, &t, work)?.start;
                    let first = ExactChartPiece {
                        id: ChartPieceId(
                            u32::try_from(result.len()).map_err(|_| ResourceError::SizeOverflow)?,
                        ),
                        source_edge: piece.source_edge,
                        start: piece.start,
                        end: at.try_clone_with_work(work)?,
                        source_range: ExactSourceRange {
                            start: piece.source_range.start,
                            end: clock.try_clone_with_work(work)?,
                        },
                        lift: piece.lift,
                    };
                    work.charge_into_error(1)?;
                    result.push(first);
                    piece.start = resume.try_clone_with_work(work)?;
                    piece.end.x = adjust(&piece.end.x, change, work)?;
                    piece.source_range.start = clock.try_clone_with_work(work)?;
                    piece.lift = piece
                        .lift
                        .checked_add(change)
                        .ok_or(ResourceError::SizeOverflow)?;
                    // Only one signed-seam crossing per admitted carrier.
                    // The insert moves only its remaining station suffix.
                    #[expect(
                        clippy::arithmetic_side_effects,
                        reason = "the cursor lies within its admitted station word and insertion adds one row item"
                    )]
                    let shifted = row.len() - station_index + 1;
                    work.charge_product_into_error(shifted, 1)?;
                    row.insert(station_index, PeriodicStation {
                        site: at,
                        clock,
                        kind: PeriodicStationKind::SignedSeam {
                            resume,
                            authority: SeamStationAuthority::EncodingOnly,
                        },
                    });
                    station_index = station_index.wrapping_add(1);
                    sheet = change;
                    following_sheet = change;
                }
            }
            if !piece.source_range.end.is_one() {
                let Some(mark) = row.get_mut(station_index) else {
                    return Ok(None);
                };
                if sheet != 0 {
                    mark.site.x = adjust(&mark.site.x, sheet, work)?;
                }
                station_index = station_index.wrapping_add(1);
            }
            piece.id =
                ChartPieceId(u32::try_from(result.len()).map_err(|_| ResourceError::SizeOverflow)?);
            result.push(piece);
            sheet = following_sheet;
        }
        Ok(Some(result))
    }

    /// Compare each original point and detached meridian against every
    /// monotone ring after staging. Incidence alone cannot detect a
    /// detached component moving into a different open face.
    fn certify_periodic_hosts<W: Work>(
        &self,
        drawn: &[ExactChartPiece],
        geometry: &ProxyGeometry,
        detached: &[SourceLineId],
        line_roles: &PeriodicLineRoles,
        stations: &mut [Vec<PeriodicStation>],
        work: &mut W,
    ) -> Result<Option<Vec<DetachedPeriodicEdge>>> {
        let (Some(before), Some(after)) = (
            self.periodic_host_words(&self.pieces, work)?,
            self.periodic_host_words(drawn, work)?,
        ) else {
            return Ok(None);
        };
        let side = |word: &[[&ExactChartPoint; 2]], point: &ExactChartPoint, work: &mut W| {
            let lo = try_partition_point(word, |piece| {
                Ok(piece[1].x.try_cmp_with_work(&point.x, work)?.is_lt())
            })?;
            let Some(&piece) = word.get(lo) else {
                return Ok(None);
            };
            if point.x.try_cmp_with_work(&piece[0].x, work)?.is_lt() {
                return Ok(None);
            }
            let y = Self::paired_height_at(piece, &point.x, work)?;
            point.y.try_cmp_with_work(&y, work).map(Some)
        };
        for (root, point) in self.source_catalog.points.iter().zip(&geometry.points) {
            work.charge_into_error(1)?;
            let original = source_chart_point(self.frame, root.point);
            for (before, after) in before.iter().zip(&after) {
                let Some(original_side) = side(before, &original, work)? else {
                    return Ok(None);
                };
                if side(after, point, work)? != Some(original_side) {
                    return Ok(None);
                }
            }
        }
        work.charge_product_into_error(detached.len(), 1)?;
        let mut hosts = Vec::with_capacity(detached.len());
        for line in &self.lines {
            work.charge_into_error(1)?;
            let detached = detached.binary_search(&line.id).is_ok();
            let ordinary = line_roles.ordinary(line.id);
            if !detached && !ordinary && line.source_edges.len() == 1 {
                continue;
            }
            let mut line_band = None;
            for index in line.source_edges.clone() {
                let source = self.active_edge(SourceEdgeId(index as u32)).id;
                work.charge_into_error(1)?;
                let mut band = 0_usize;
                let mut attached = false;
                if detached {
                    // Both host-word tables contain one word per ring, in ring order.
                    for ((original, routed), rim) in before.iter().zip(&after).zip(&self.rings) {
                        let Some(old) =
                            Self::periodic_edge_side(&self.pieces, source, original, work)?
                        else {
                            return Ok(None);
                        };
                        if Self::periodic_edge_side(drawn, source, routed, work)? != Some(old) {
                            if self.rings.len() == 2
                                && !attached
                                && line.source_edges.len() == 1
                                && self.certify_fixed_belt_terminal(
                                    drawn, geometry, source, rim, routed, old, work,
                                )?
                            {
                                attached = true;
                            } else if !old.is_gt()
                                || self.rings.len() != 1
                                || line.source_edges.len() != 1
                                || !self.retain_forced_periodic_line_touch(
                                    drawn,
                                    geometry,
                                    source,
                                    routed,
                                    station_row(stations, source),
                                    work,
                                )?
                            {
                                return Ok(None);
                            } else {
                                attached = true;
                            }
                        }
                        band = band.wrapping_add(usize::from(old.is_gt()));
                    }
                } else if ordinary {
                    for (before, after) in before.iter().zip(&after) {
                        let Some(original) =
                            Self::periodic_contact_profile(&self.pieces, source, before, work)?
                        else {
                            return Ok(None);
                        };
                        let Some(routed) =
                            Self::periodic_contact_profile(drawn, source, after, work)?
                        else {
                            return Ok(None);
                        };
                        if original.len() != routed.len() {
                            return Ok(None);
                        }
                        for (before, after) in original.iter().zip(&routed) {
                            work.charge_into_error(1)?;
                            match (before, after) {
                                (PeriodicContactMark::Below, PeriodicContactMark::Below)
                                | (PeriodicContactMark::Above, PeriodicContactMark::Above) => {},
                                (
                                    PeriodicContactMark::Contact(a),
                                    PeriodicContactMark::Contact(b),
                                ) if a.try_eq_with_work(b, work)? => {},
                                _ => return Ok(None),
                            }
                        }
                    }
                } else {
                    let original = self
                        .source_edge_points(source)
                        .map(|point| source_chart_point(self.frame, point));
                    let [start, end] = geometry.edge_endpoints(source.0 as usize);
                    for (before, after) in before.iter().zip(&after) {
                        let (Some(a), Some(b)) = (
                            side(before, &original[0], work)?,
                            side(before, &original[1], work)?,
                        ) else {
                            return Ok(None);
                        };
                        if side(after, start, work)? != Some(a)
                            || side(after, end, work)? != Some(b)
                        {
                            return Ok(None);
                        }
                    }
                }
                // Between the two rims is the occupied belt. This receipt
                // is only for a leaf approaching it from an exterior band.
                if attached && self.rings.len() == 2 && band == 1 {
                    return Ok(None);
                }
                if detached && !attached {
                    if line_band
                        .replace(band)
                        .is_some_and(|previous| previous != band)
                    {
                        return Ok(None);
                    }
                    hosts.push(DetachedPeriodicEdge {
                        source,
                        line: line.id,
                        band,
                    });
                }
            }
        }
        Ok(Some(hosts))
    }

    /// An independently pinned leaf may gain an endpoint contact on an
    /// unchanged authored belt rim, but no positive interval or other side.
    fn certify_fixed_belt_terminal<W: Work>(
        &self,
        drawn: &[ExactChartPiece],
        geometry: &ProxyGeometry,
        source: SourceEdgeId,
        rim: &super::super::ExactSourceRing,
        word: &[[&ExactChartPoint; 2]],
        old: std::cmp::Ordering,
        work: &mut W,
    ) -> Result<bool> {
        use PeriodicContactMark::Contact;
        let Some(profile) = Self::periodic_contact_profile(drawn, source, word, work)? else {
            return Ok(false);
        };
        let target = match profile.as_slice() {
            [Contact(t), side] if t.is_zero() && !old.is_eq() && side.order() == old => {
                let [start, _] = geometry.edge_endpoints(source.0 as usize);
                start
            },
            [side, Contact(t)] if t.is_one() && !old.is_eq() && side.order() == old => {
                let [_, end] = geometry.edge_endpoints(source.0 as usize);
                end
            },
            _ => return Ok(false),
        };
        let half = self.frame.longitude().half_period();
        if target.x.round_with_work(work)?.abs() >= half {
            return Ok(false);
        }
        // The original authored rim record and the wire endpoint are both
        // mandatory. Compare exact source and drawn literals, not a visit.
        for edge in rim.source_edges.clone() {
            work.charge_into_error(1)?;
            for (p, q) in self
                .source_edge_points(self.active_edge(SourceEdgeId(edge as u32)).id)
                .into_iter()
                .zip(geometry.edge_endpoints(edge))
            {
                if q.try_eq_with_work(target, work)?
                    && source_chart_point(self.frame, p).try_eq_with_work(target, work)?
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// A complete north-hosted line can touch a fixed authored seam peak
    /// only if its entire visit domain lies on that latitude. The seam
    /// station is retained at the line's own original longitude clock.
    fn retain_forced_periodic_line_touch<W: Work>(
        &self,
        drawn: &[ExactChartPiece],
        geometry: &ProxyGeometry,
        source: SourceEdgeId,
        rim: &[[&ExactChartPoint; 2]],
        stations: &mut [PeriodicStation],
        work: &mut W,
    ) -> Result<bool> {
        use PeriodicContactMark::{Above, Contact};
        let [ring, ..] = self.rings.as_slice() else {
            unreachable!("a forced periodic line touch requires an original ring");
        };
        let left = super::super::chart_left_surface_side(self.frame);
        if ring.hole
            || ring
                .interior
                .is_some_and(|side| (side == left) != (ring.summary.chart_turn > 0))
        {
            return Ok(false);
        }
        let [station] = stations else {
            return Ok(false);
        };
        let PeriodicStationKind::SignedSeam { authority, .. } = &mut station.kind else {
            return Ok(false);
        };
        if !matches!(authority, SeamStationAuthority::EncodingOnly) {
            return Ok(false);
        }
        for endpoint in geometry.edge_endpoints(source.0 as usize) {
            if !endpoint.y.try_eq_with_work(&station.site.y, work)? {
                return Ok(false);
            }
        }
        let Some(profile) = Self::periodic_contact_profile(drawn, source, rim, work)? else {
            return Ok(false);
        };
        let [Above, Contact(clock), Above] = profile.as_slice() else {
            return Ok(false);
        };
        if !clock.try_eq_with_work(&station.clock, work)? {
            return Ok(false);
        }
        let mut original_clock = false;
        for piece in &self.pieces {
            work.charge_into_error(1)?;
            if piece.source_edge == source
                && piece.end.x.try_eq_with_work(&station.site.x, work)?
                && piece.source_range.end.try_eq_with_work(clock, work)?
            {
                original_clock = true;
                break;
            }
        }
        if !original_clock {
            return Ok(false);
        }
        for index in ring.source_edges.clone() {
            work.charge_into_error(1)?;
            for (old, new) in self
                .source_edge_points(self.active_edge(SourceEdgeId(index as u32)).id)
                .iter()
                .zip(geometry.edge_endpoints(index))
            {
                if self.frame.is_literal_seam(old.x)
                    && new.y.try_eq_with_work(&station.site.y, work)?
                {
                    *authority = SeamStationAuthority::Retained(0);
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Open-band receipts for complete signed paths, independent of the
    /// chosen computational cut. A constant band ordinal is authoritative
    /// only when the ring order is strict around the whole turn.
    pub(super) fn periodic_detached_bands<W: Work>(
        &self,
        pieces: &[ExactChartPiece],
        members: &[super::super::SourceLineId],
        work: &mut W,
    ) -> Result<Option<Vec<DetachedPeriodicEdge>>> {
        if members.is_empty() {
            return Ok(Some(Vec::new()));
        }
        if self.rings.len() != 1
            && (self.rings.len() != 2 || self.pointwise_periodic_lower(pieces, work)?.is_none())
        {
            return Ok(None);
        }
        let Some(words) = self.periodic_host_words(pieces, work)? else {
            return Ok(None);
        };
        let mut bands = Vec::new();
        for &member in members {
            let mut same = None;
            for index in self.active_line(member).source_edges.clone() {
                work.charge_into_error(1)?;
                let source = self.active_edge(SourceEdgeId(index as u32)).id;
                let mut band = 0_usize;
                for word in &words {
                    let Some(side) = Self::periodic_edge_side(pieces, source, word, work)? else {
                        return Ok(None);
                    };
                    band = band.wrapping_add(usize::from(side.is_gt()));
                }
                if same.replace(band).is_some_and(|previous| previous != band) {
                    return Ok(None);
                }
                bands.push(DetachedPeriodicEdge {
                    source,
                    line: member,
                    band,
                });
            }
        }
        Ok(Some(bands))
    }

    /// Intersect each signed piece's longitude extent with the ring word.
    /// On each common interval the height difference is affine. Both
    /// endpoint germs must have the same strict side, including at the
    /// signed join and at every interior authored ring breakpoint.
    fn periodic_edge_side<W: Work>(
        pieces: &[ExactChartPiece],
        source: SourceEdgeId,
        word: &[[&ExactChartPoint; 2]],
        work: &mut W,
    ) -> Result<Option<std::cmp::Ordering>> {
        let mut side = None;
        let covered = Self::periodic_edge_heights(
            pieces,
            source,
            word,
            |_, _, deltas, _, work| {
                for delta in deltas {
                    let sign = delta.try_cmp_with_work(&ExactRational::zero(), work)?;
                    if sign.is_eq() || side.replace(sign).is_some_and(|old| old != sign) {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            work,
        )?;
        Ok(if covered { side } else { None })
    }

    /// Read the ordered open-side and exact contact-clock word. Refine the
    /// same affine intervals as the detached proof, inserting an exact root
    /// only where the two endpoint signs differ. Coincident spans are not
    /// transverse contacts and have no authority here.
    fn periodic_contact_profile<W: Work>(
        pieces: &[ExactChartPiece],
        source: SourceEdgeId,
        word: &[[&ExactChartPoint; 2]],
        work: &mut W,
    ) -> Result<Option<Vec<PeriodicContactMark>>> {
        let mut marks = Vec::new();
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let covered = Self::periodic_edge_heights(
            pieces,
            source,
            word,
            |piece, [first_x, last_x], [a, b], direction, work| {
                let [first_sign, last_sign] = [
                    a.try_cmp_with_work(&zero, work)?,
                    b.try_cmp_with_work(&zero, work)?,
                ];
                if first_sign.is_eq() && last_sign.is_eq() {
                    return Ok(false);
                }
                let parameter = |vertical: &ExactRational, x: &ExactRational, work: &mut W| {
                    if direction.is_eq() {
                        return vertical.try_clone_with_work(work);
                    }
                    x.try_subtract_with_work(&piece.start.x, work)?
                        .try_quotient_with_work(
                            &piece.end.x.try_subtract_with_work(&piece.start.x, work)?,
                            work,
                        )
                };
                let [ta, tb] = [
                    parameter(&zero, first_x, work)?,
                    parameter(&one, last_x, work)?,
                ];
                let mut add = |t: &ExactRational, sign, work: &mut W| -> Result<()> {
                    work.charge_into_error(1)?;
                    marks.push((
                        piece.source_range.compose_with_work(t, t, work)?.start,
                        sign,
                    ));
                    Ok(())
                };
                add(&ta, first_sign, work)?;
                if !first_sign.is_eq() && !last_sign.is_eq() && first_sign != last_sign {
                    let t = ta.try_add_with_work(
                        &tb.try_subtract_with_work(&ta, work)?
                            .try_product_with_work(
                                &a.try_quotient_with_work(
                                    &a.try_subtract_with_work(&b, work)?,
                                    work,
                                )?,
                                work,
                            )?,
                        work,
                    )?;
                    add(&t, Ordering::Equal, work)?;
                }
                add(&tb, last_sign, work)?;
                Ok(true)
            },
            work,
        )?;
        if !covered {
            return Ok(None);
        }
        ordering::try_sort_by_with_work(&mut marks, work, |a, b, work| {
            a.0.try_cmp_with_work(&b.0, work)
        })?;
        let mut profile = Vec::new();
        let mut previous: Option<(&ExactRational, Ordering)> = None;
        for (clock, sign) in &marks {
            work.charge_into_error(1)?;
            if let Some((p, old)) = previous
                && p.try_eq_with_work(clock, work)?
            {
                if old != *sign {
                    return Ok(None);
                }
                continue;
            }
            previous = Some((clock, *sign));
            if profile
                .last()
                .is_some_and(|mark: &PeriodicContactMark| mark.order() == *sign)
            {
                if sign.is_eq() {
                    return Ok(None);
                }
                continue;
            }
            profile.push(match sign {
                Ordering::Less => PeriodicContactMark::Below,
                Ordering::Equal => PeriodicContactMark::Contact(clock.try_clone_with_work(work)?),
                Ordering::Greater => PeriodicContactMark::Above,
            });
        }
        Ok(Some(profile))
    }

    fn periodic_edge_heights<W: Work>(
        pieces: &[ExactChartPiece],
        source: SourceEdgeId,
        word: &[[&ExactChartPoint; 2]],
        mut visit: impl FnMut(
            &ExactChartPiece,
            [&ExactRational; 2],
            [ExactRational; 2],
            std::cmp::Ordering,
            &mut W,
        ) -> Result<bool>,
        work: &mut W,
    ) -> Result<bool> {
        work.charge_product_into_error(pieces.len().max(1).ilog2() as usize + 1, 1)?;
        let start = pieces.partition_point(|piece| piece.source_edge < source);
        let mut found = false;
        for piece in pieces
            .iter()
            .skip(start)
            .take_while(|piece| piece.source_edge == source)
        {
            work.charge_into_error(1)?;
            let order = piece.start.x.try_cmp_with_work(&piece.end.x, work)?;
            let [a, b] = if order.is_gt() {
                [&piece.end, &piece.start]
            } else {
                [&piece.start, &piece.end]
            };
            let mut lo = try_partition_point(word, |piece| {
                Ok(piece[1].x.try_cmp_with_work(&a.x, work)?.is_lt())
            })?;
            found = true;
            let mut cursor = &a.x;
            loop {
                work.charge_into_error(1)?;
                let Some(&ring) = word.get(lo) else {
                    return Ok(false);
                };
                if ring[0].x.try_cmp_with_work(cursor, work)?.is_gt() {
                    return Ok(false);
                }
                let done = ring[1].x.try_cmp_with_work(&b.x, work)?.is_ge();
                let end = if done { &b.x } else { &ring[1].x };
                if order.is_eq() || !cursor.try_eq_with_work(end, work)? {
                    let diff = |endpoint: &ExactChartPoint, x, work: &mut W| {
                        let h = Self::paired_height_at(ring, x, work)?;
                        let y = if order.is_eq() {
                            endpoint.y.try_clone_with_work(work)?
                        } else {
                            Self::paired_height_at([a, b], x, work)?
                        };
                        y.try_subtract_with_work(&h, work)
                    };
                    let deltas = [diff(a, cursor, work)?, diff(b, end, work)?];
                    if !visit(piece, [cursor, end], deltas, order, work)? {
                        return Ok(false);
                    }
                }
                if done {
                    break;
                }
                cursor = end;
                lo = lo.wrapping_add(1);
            }
        }
        Ok(found)
    }

    /// Find original point and transverse line incidences once. Retained
    /// endpoints are not routed as extra stations.
    fn periodic_required_stations(
        &self,
        geometry: &ProxyGeometry,
        base_lifts: &[i64],
        lower: usize,
        line_roles: &mut PeriodicLineRoles,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Option<RequiredStationWords>> {
        struct MeridianContacts<'a> {
            piece: &'a ExactChartPiece,
            clocks: [Option<ExactRational>; 2],
            touched: bool,
        }

        use crate::geometry::{Bounds, for_each_overlapping_bounds_cross_pair_with_work};
        let mut stations = Vec::new();
        let mut detached = Vec::new();
        if self.source_catalog.points.is_empty() && self.lines.is_empty() {
            return Ok(Some(RequiredStationWords { stations, detached }));
        }
        let xy = |p: &ExactChartPoint, work: &mut _| -> Result<[f64; 2]> {
            Ok([p.x.round_with_work(work)?, p.y.round_with_work(work)?])
        };
        // Whole-edge admission means these are the authored binary64
        // endpoints, not rounded bounds around constructed intersections.
        work.charge_product_into_error(self.pieces.len(), 3)?;
        let mut carriers = Vec::with_capacity(self.pieces.len());
        let mut candidates: Vec<Vec<PeriodicStation>> = std::iter::repeat_with(Vec::new)
            .take(self.edges.len())
            .collect();
        work.charge_product_into_error(self.source_catalog.points.len(), 2)?;
        let mut marks = Vec::with_capacity(self.source_catalog.points.len());
        let mut mark_bounds = Vec::with_capacity(self.source_catalog.points.len());
        for piece in &self.pieces {
            work.charge_into_error(1)?;
            let [x, y] = xy(&piece.start, work)?;
            let [u, v] = xy(&piece.end, work)?;
            carriers.push(Bounds::new_raw(
                x.min(u).next_down(),
                y.min(v).next_down(),
                x.max(u).next_up(),
                y.max(v).next_up(),
            ));
        }
        for root in &self.source_catalog.points {
            work.charge_into_error(1)?;
            let p = source_chart_point(self.frame, root.point);
            let [x, y] = xy(&p, work)?;
            marks.push(p);
            mark_bounds.push(Bounds::new_raw(x, y, x, y));
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "base lifts are prepared in original source-edge order"
        )]
        let base_lift = |source: SourceEdgeId| base_lifts[source.0 as usize];
        let std::ops::ControlFlow::Continue(()) = for_each_overlapping_bounds_cross_pair_with_work(
            &carriers,
            &mark_bounds,
            work,
            |source, root, work| {
                work.charge_into_error(1)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the carrier bounds were collected from these exact original pieces"
                )]
                let piece = &self.pieces[source];
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the mark bounds and authored point column share the source root order"
                )]
                let p = &marks[root];
                if super::super::point_on_exact_segment_with_work(
                    p,
                    &piece.start,
                    &piece.end,
                    work,
                )? {
                    let local = super::super::parameter_on_exact_segment_with_work(
                        p,
                        &piece.start,
                        &piece.end,
                        work,
                    )?;
                    let clock = piece
                        .source_range
                        .compose_with_work(&local, &local, work)?
                        .start;
                    if !clock.is_zero() && !clock.is_one() {
                        work.charge_into_error(1)?;
                        let edge = piece.source_edge;
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "snapped and authored point columns retain the same original roots"
                        )]
                        let site = &geometry.points[root];
                        let mut site = site.try_clone_with_work(work)?;
                        let sheet = piece
                            .lift
                            .checked_sub(base_lift(edge))
                            .ok_or(ResourceError::SizeOverflow)?;
                        if sheet != 0 {
                            site.x = site.x.try_add_with_work(
                                &ExactRational::from_f64(
                                    self.frame.longitude().period() * sheet as f64,
                                ),
                                work,
                            )?;
                        }
                        station_row(&mut candidates, edge).push(PeriodicStation {
                            site,
                            clock,
                            kind: if self.frame.is_literal_seam(p.x.round_with_work(work)?) {
                                PeriodicStationKind::RetainedSeam { roots: 1 }
                            } else {
                                PeriodicStationKind::Retained { roots: 1 }
                            },
                        });
                    }
                }
                Ok(std::ops::ControlFlow::<std::convert::Infallible>::Continue(
                    (),
                ))
            },
        )?;
        let mut lines = Vec::new();
        if !self.lines.is_empty() {
            let mut ring_pieces = Vec::new();
            let mut ring_bounds = Vec::new();
            let mut line_bounds = Vec::new();
            work.charge_product_into_error(carriers.len(), 2)?;
            for (piece, bounds) in self.pieces.iter().zip(carriers) {
                work.charge_into_error(1)?;
                match self.active_edge(piece.source_edge).kind {
                    super::super::SourceEdgeKind::Line { .. } => {
                        lines.push(MeridianContacts {
                            piece,
                            clocks: [None, None],
                            touched: false,
                        });
                        line_bounds.push(bounds);
                    },
                    super::super::SourceEdgeKind::Ring { .. } => {
                        ring_pieces.push(piece);
                        ring_bounds.push(bounds);
                    },
                }
            }
            let status = for_each_overlapping_bounds_cross_pair_with_work(
                &ring_bounds,
                &line_bounds,
                work,
                |ring_slot, line_slot, work| {
                    work.charge_into_error(1)?;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "ring bounds are an exact parallel column to these original ring pieces"
                    )]
                    let piece = ring_pieces[ring_slot];
                    let source = piece.source_edge;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "line bounds and meridian contact rows were admitted together"
                    )]
                    let MeridianContacts {
                        piece: carrier,
                        clocks: crossings,
                        touched,
                    } = &mut lines[line_slot];
                    let line = carrier.source_edge;
                    let super::super::SourceEdgeKind::Line { line: member } =
                        self.active_edge(line).kind
                    else {
                        unreachable!("original line owner")
                    };
                    let ordinary = line_roles.ordinary(member);
                    let super::super::SourceEdgeKind::Ring { ring, .. } =
                        self.active_edge(source).kind
                    else {
                        unreachable!("ring-side sweep input");
                    };
                    let mut valid = true;
                    super::super::exact_segment_contacts(
                        [&piece.start, &piece.end],
                        [&carrier.start, &carrier.end],
                        work,
                        |contact, t, u, work| {
                            let point = match &contact {
                                super::super::ContactPoint::Endpoint(p) => *p,
                                super::super::ContactPoint::Constructed(p) => p,
                            };
                            let site = source_chart_point(
                                self.frame,
                                Point::new_raw_xy(
                                    grid.axis_literal_with_work(0, &point.x, work)?,
                                    grid.axis_literal_with_work(1, &point.y, work)?,
                                ),
                            );
                            *touched = true;
                            let seam = if ordinary {
                                let x = point.x.round_with_work(work)?;
                                let literal = site.x.round_with_work(work)?;
                                let literal_seam = self.frame.is_literal_seam(literal);
                                if literal_seam || self.frame.is_literal_seam(x) {
                                    let true_seam = literal_seam
                                        && point.x.try_eq_with_work(&site.x, work)?
                                        && periodic_seam_literals(grid, self.frame, work)?;
                                    if !true_seam {
                                        valid = false;
                                        return Ok(());
                                    }
                                    true
                                } else {
                                    false
                                }
                            } else {
                                false
                            };
                            if !ordinary {
                                #[expect(
                                    clippy::indexing_slicing,
                                    reason = "periodic admission restricts the original ring roster to two entries"
                                )]
                                let slot = &mut crossings[ring.0 as usize];
                                if let Some(prior) = slot {
                                    valid &= prior.try_eq_with_work(&u, work)?;
                                } else {
                                    *slot = Some(u.try_clone_with_work(work)?);
                                }
                            }
                            let t = piece.source_range.compose_with_work(&t, &t, work)?.start;
                            let u = carrier.source_range.compose_with_work(&u, &u, work)?.start;
                            for (original, clock) in [(piece, t), (*carrier, u)] {
                                let edge = original.source_edge;
                                if clock.is_zero() || clock.is_one() {
                                    let [start, end] = geometry.edge_endpoints(edge.0 as usize);
                                    let expected = if clock.is_one() { end } else { start };
                                    valid &= expected.try_eq_with_work(&site, work)?;
                                } else {
                                    work.charge_into_error(1)?;
                                    let mut stationed = site.try_clone_with_work(work)?;
                                    let sheet = original
                                        .lift
                                        .checked_sub(base_lift(edge))
                                        .ok_or(ResourceError::SizeOverflow)?;
                                    if sheet != 0 {
                                        stationed.x = stationed.x.try_add_with_work(
                                            &ExactRational::from_f64(
                                                self.frame.longitude().period() * sheet as f64,
                                            ),
                                            work,
                                        )?;
                                    }
                                    station_row(&mut candidates, edge).push(PeriodicStation {
                                        site: stationed,
                                        clock,
                                        kind: if seam {
                                            PeriodicStationKind::RetainedSeam { roots: 0 }
                                        } else {
                                            PeriodicStationKind::Retained { roots: 0 }
                                        },
                                    });
                                }
                            }
                            Ok(())
                        },
                    )?;
                    Ok(if valid {
                        std::ops::ControlFlow::Continue(())
                    } else {
                        std::ops::ControlFlow::Break(())
                    })
                },
            )?;
            if status.is_break() {
                return Ok(None);
            }
        }
        work.charge_product_into_error(self.lines.len(), 1)?;
        for MeridianContacts {
            piece: carrier,
            clocks: crossings,
            touched,
        } in lines
        {
            work.charge_into_error(1)?;
            let line = carrier.source_edge.0 as usize;
            let super::super::SourceEdgeKind::Line { line: member } =
                self.active_edge(SourceEdgeId(line as u32)).kind
            else {
                unreachable!("meridian contact owner")
            };
            if line_roles.ordinary(member) {
                if touched {
                    line_roles.include(member, PeriodicLineRoles::RING_CONTACT);
                }
                continue;
            }
            let [start, end] = geometry.edge_endpoints(line);
            if carrier.start.y.try_cmp_with_work(&carrier.end.y, work)?
                != start.y.try_cmp_with_work(&end.y, work)?
            {
                return Ok(None);
            }
            if crossings.iter().all(Option::is_none) {
                continue;
            }
            line_roles.include(member, PeriodicLineRoles::RING_CONTACT);
            if self.active_line(member).source_edges.len() > 1 {
                continue;
            }
            if self.rings.len() == 1 {
                // The ring is one strict longitude-monotone full turn.
                // It separates both native pole germs and has exactly one
                // intersection height on this meridian. A preserved
                // directed crossing (including an endpoint) fixes its
                // two sides without the belt's two-contact requirement.
                let draw = geometry.edge_endpoints(line);
                if !matches!(crossings, [Some(_), None])
                    || carrier.start.y.try_cmp_with_work(&carrier.end.y, work)?
                        != draw[0].y.try_cmp_with_work(&draw[1].y, work)?
                {
                    return Ok(None);
                }
                continue;
            }
            match &crossings {
                [Some(a), Some(b)] => {
                    if a.try_eq_with_work(b, work)? {
                        return Ok(None);
                    }
                },
                [Some(clock), None] | [None, Some(clock)] => {
                    // A single original boundary contact must be a terminal
                    // port leaving the belt on its exterior side, both
                    // before and after snapping.
                    let ring = usize::from(crossings[0].is_none());
                    if !clock.is_zero() && !clock.is_one() {
                        return Ok(None);
                    }
                    let contact_first = clock.is_zero();
                    let draw = geometry.edge_endpoints(line);
                    let outward = |order: std::cmp::Ordering| {
                        !order.is_eq() && (order.is_lt() == ((ring == lower) != contact_first))
                    };
                    if !outward(carrier.start.y.try_cmp_with_work(&carrier.end.y, work)?)
                        || !outward(draw[0].y.try_cmp_with_work(&draw[1].y, work)?)
                    {
                        return Ok(None);
                    }
                },
                [None, None] => return Ok(None),
            }
        }
        for line in &self.lines {
            work.charge_into_error(1)?;
            if !line_roles.touches_ring(line.id) {
                detached.push(line.id);
            }
            if !line_roles.ordinary(line.id) {
                self.periodic_meridian_overlap_stations(
                    line,
                    geometry,
                    grid,
                    &mut candidates,
                    work,
                )?;
            }
        }
        for mut row in candidates {
            work.charge_into_error(1)?;
            ordering::try_sort_by_with_work(&mut row, work, |a, b, work| {
                a.clock.try_cmp_with_work(&b.clock, work)
            })?;
            let mut unique: Vec<PeriodicStation> = Vec::new();
            for station in row {
                work.charge_into_error(1)?;
                if let Some(prior) = unique.last_mut()
                    && prior.clock.try_eq_with_work(&station.clock, work)?
                {
                    if !prior.site.try_eq_with_work(&station.site, work)? {
                        return Ok(None);
                    }
                    // The two signed pieces of one through-contact can
                    // independently report it. Their lifted site and original
                    // clock must agree; only actual input roots contribute to
                    // the root count, not either seam spelling.
                    match (&mut prior.kind, station.kind) {
                        (
                            PeriodicStationKind::Retained { roots: a },
                            PeriodicStationKind::Retained { roots: b },
                        )
                        | (
                            PeriodicStationKind::RetainedSeam { roots: a },
                            PeriodicStationKind::RetainedSeam { roots: b },
                        ) => *a = a.wrapping_add(b),
                        _ => return Ok(None),
                    }
                } else {
                    unique.push(station);
                }
            }
            stations.push(unique);
        }
        Ok(Some(RequiredStationWords { stations, detached }))
    }

    /// A retraced meridian has independent original directed occurrences.
    /// Partition each occurrence at every contained authored latitude of
    /// the same line. Monotone quantization cannot create a positive overlap
    /// between disjoint original latitude intervals.
    fn periodic_meridian_overlap_stations<W: Work>(
        &self,
        line: &super::super::ExactSourceLine,
        geometry: &ProxyGeometry,
        grid: PlanarGrid,
        stations: &mut [Vec<PeriodicStation>],
        work: &mut W,
    ) -> Result<()> {
        if line.source_edges.len() < 2 {
            return Ok(());
        }
        let original = |edge: usize| {
            self.source_edge_points(self.active_edge(SourceEdgeId(edge as u32)).id)
                .map(|p| source_chart_point(self.frame, p))
        };
        let mut latitudes = Vec::new();
        for edge in line.source_edges.clone() {
            work.charge_into_error(1)?;
            let [a, b] = original(edge);
            latitudes.push(a.y);
            if edge.wrapping_add(1) == line.source_edges.end {
                latitudes.push(b.y);
            }
        }
        ordering::try_sort_by_with_work(&mut latitudes, work, |a, b, work| {
            a.try_cmp_with_work(b, work)
        })?;
        for edge in line.source_edges.clone() {
            work.charge_into_error(1)?;
            let [a, b] = original(edge);
            let [low, high] = if a.y.try_cmp_with_work(&b.y, work)?.is_lt() {
                [&a.y, &b.y]
            } else {
                [&b.y, &a.y]
            };
            let lo = try_partition_point(&latitudes, |latitude| {
                Ok(latitude.try_cmp_with_work(low, work)?.is_le())
            })?;
            for y in latitudes.iter().skip(lo) {
                if !y.try_cmp_with_work(high, work)?.is_lt() {
                    break;
                }
                work.charge_into_error(1)?;
                let clock = y
                    .try_subtract_with_work(&a.y, work)?
                    .try_quotient_with_work(&b.y.try_subtract_with_work(&a.y, work)?, work)?;
                station_row(stations, SourceEdgeId(edge as u32)).push(PeriodicStation {
                    site: ExactChartPoint::from_rationals(
                        geometry.edge_endpoints(edge)[0]
                            .x
                            .try_clone_with_work(work)?,
                        ExactRational::from_f64(grid.axis_literal_with_work(1, y, work)?),
                    ),
                    clock,
                    kind: PeriodicStationKind::Retained { roots: 0 },
                });
            }
        }
        Ok(())
    }
}
