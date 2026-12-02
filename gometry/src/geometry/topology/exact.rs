//! Original-source geographic chart inventory and exact noding.
//!
//! Binary64 coordinates and the frame period are admitted values, not rounded
//! construction results. Chart cuts and contacts retain exact source
//! parameters; their binary64 coordinates are derived witnesses only.

use std::cmp::Ordering;
use std::ops::Range;

use crate::collections::csr::CsrRows;
use crate::error::Result;
use crate::geographic::{
    GeographicFrame, Latitude, RetainedChartDisplacement, RingDomain, RingSummary, SeamIdentity,
};
#[cfg(test)]
use crate::geometry::XY;
use crate::geometry::exact_point::exact_orientation_with_work;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::sources::SourceCatalog;
use crate::geometry::tessellation::exact::{CompactLimbs, ExactDyadic, ExactRational};
use crate::geometry::types::SurfaceSide;
use crate::geometry::{GeometryErrorKind, Point, RingKind};
use crate::work::{Unmetered, Work};

mod collect;
mod derived;
pub(super) use derived::{
    ContractedIntervals, DeferredPeriodicHosts, DetachedPeriodicEdge, GridRowSlab,
    IndependentPeriodicStation, MandatoryPointStation, PairedMeridians, PeriodicGridRoute,
    PeriodicGroups, PeriodicHostReview, PeriodicMovedSource, PeriodicRetryStart,
    PeriodicRouteProof, SharedWord, SignedGridEncoding,
};
pub(in crate::geometry::topology) use derived::{grid_link_reads_as, node_derived_pieces};
mod events;
pub(in crate::geometry::topology) use events::{ContactPoint, exact_segment_contacts};
mod fallible_avl;
mod keys;
mod node;
mod noding;
use noding::{ChartNoder, ChartNodingSource, NodingGrowth, ProofNodingGrowth};
mod refine;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct SourceRowId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct SourcePolygonId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct SourceRingId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct SourceLineId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct SourceEdgeId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct ChartPieceId(pub u32);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::geometry) struct ExactChartPoint {
    pub(in crate::geometry) x: ExactRational,
    pub(in crate::geometry) y: ExactRational,
}

#[expect(
    clippy::arithmetic_side_effects,
    reason = "HeapSize reports capacities of already-allocated dyadic limbs"
)]
pub(super) const fn dyadic_heap_bytes(value: &ExactDyadic) -> usize {
    match &value.limbs {
        CompactLimbs::Inline { .. } => 0,
        CompactLimbs::Heap(limbs) => limbs.capacity() * std::mem::size_of::<u64>(),
    }
}

#[expect(
    clippy::arithmetic_side_effects,
    reason = "HeapSize sums the two already-owned rational limbs"
)]
pub(super) const fn rational_heap_bytes(value: &ExactRational) -> usize {
    let (numerator, denominator) = value.parts();
    dyadic_heap_bytes(numerator) + dyadic_heap_bytes(denominator)
}

const fn quotient_key_heap_bytes(value: &ExactQuotientKey) -> usize {
    match value {
        ExactQuotientKey::Coordinate(point) => point.heap_bytes(),
        ExactQuotientKey::Seam(latitude) => rational_heap_bytes(latitude),
        ExactQuotientKey::NorthPole | ExactQuotientKey::SouthPole => 0,
    }
}

impl ExactChartPoint {
    #[cfg(test)]
    fn from_xy(point: XY) -> Self {
        Self {
            x: ExactRational::from_f64(point.x),
            y: ExactRational::from_f64(point.y),
        }
    }

    fn from_dyadics(x: ExactDyadic, y: ExactDyadic) -> Self {
        Self {
            x: ExactRational::from_dyadic(x),
            y: ExactRational::from_dyadic(y),
        }
    }

    pub(in crate::geometry) const fn from_rationals(x: ExactRational, y: ExactRational) -> Self {
        Self { x, y }
    }

    pub(in crate::geometry) fn try_clone_with_work(&self, work: &mut impl Work) -> Result<Self> {
        Ok(Self {
            x: self.x.try_clone_with_work(work)?,
            y: self.y.try_clone_with_work(work)?,
        })
    }

    pub(in crate::geometry) fn same_position(&self, other: &Self) -> Result<bool> {
        Ok(self.x.try_cmp(&other.x)?.is_eq() && self.y.try_cmp(&other.y)?.is_eq())
    }

    pub(in crate::geometry) fn try_eq_with_work(
        &self,
        other: &Self,
        work: &mut impl Work,
    ) -> Result<bool> {
        Ok(self.x.try_eq_with_work(&other.x, work)? && self.y.try_eq_with_work(&other.y, work)?)
    }

    pub(in crate::geometry) fn compare_lex(&self, other: &Self) -> Result<Ordering> {
        let mut work = Unmetered;
        self.compare_lex_with_work(other, &mut work)
    }

    pub(in crate::geometry) fn compare_lex_with_work(
        &self,
        other: &Self,
        work: &mut impl Work,
    ) -> Result<Ordering> {
        let x = self.x.try_cmp_with_work(&other.x, work)?;
        Ok(if x.is_eq() {
            self.y.try_cmp_with_work(&other.y, work)?
        } else {
            x
        })
    }

    pub(in crate::geometry) fn outward_bounds(&self) -> Result<[f64; 4]> {
        self.outward_bounds_with_work(&mut Unmetered)
    }

    pub(in crate::geometry) fn outward_bounds_with_work(
        &self,
        work: &mut impl Work,
    ) -> Result<[f64; 4]> {
        let (min_x, max_x) = self.x.outward_bounds_with_work(work)?;
        let (min_y, max_y) = self.y.outward_bounds_with_work(work)?;
        Ok([min_x, min_y, max_x, max_y])
    }

    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize sums the two already-owned chart-coordinate rationals"
    )]
    pub(super) const fn heap_bytes(&self) -> usize {
        rational_heap_bytes(&self.x) + rational_heap_bytes(&self.y)
    }
}

pub(super) fn quotient_key(
    frame: GeographicFrame,
    point: &ExactChartPoint,
) -> Result<ExactQuotientKey> {
    let mut work = Unmetered;
    quotient_key_with_work(frame, point, &mut work)
}

pub(super) fn quotient_key_with_work(
    frame: GeographicFrame,
    point: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<ExactQuotientKey> {
    let north =
        ExactRational::from_f64(frame.chart_pole_latitude(crate::geographic::ChartPole::North));
    let south =
        ExactRational::from_f64(frame.chart_pole_latitude(crate::geographic::ChartPole::South));
    if point.y.try_cmp_with_work(&north, work)?.is_eq() {
        return Ok(ExactQuotientKey::NorthPole);
    }
    if point.y.try_cmp_with_work(&south, work)?.is_eq() {
        return Ok(ExactQuotientKey::SouthPole);
    }
    let half = ExactRational::from_f64(frame.longitude().half_period());
    if point.x.try_cmp_with_work(&half, work)?.is_eq()
        || point
            .x
            .try_cmp_with_work(
                &half.try_subtract_with_work(
                    &ExactRational::from_f64(frame.longitude().period()),
                    work,
                )?,
                work,
            )?
            .is_eq()
    {
        return Ok(ExactQuotientKey::Seam(point.y.try_clone_with_work(work)?));
    }
    Ok(ExactQuotientKey::Coordinate(
        point.try_clone_with_work(work)?,
    ))
}

pub(super) fn compare_quotient_keys(
    left: &ExactQuotientKey,
    right: &ExactQuotientKey,
) -> Result<Ordering> {
    let mut work = Unmetered;
    compare_quotient_keys_with_work(left, right, &mut work)
}

pub(super) fn compare_quotient_keys_with_work(
    left: &ExactQuotientKey,
    right: &ExactQuotientKey,
    work: &mut impl Work,
) -> Result<Ordering> {
    use ExactQuotientKey::{Coordinate, NorthPole, Seam, SouthPole};
    let rank = |key: &ExactQuotientKey| match key {
        Coordinate(_) => 0_u8,
        Seam(_) => 1,
        NorthPole => 2,
        SouthPole => 3,
    };
    let rank_order = rank(left).cmp(&rank(right));
    if !rank_order.is_eq() {
        return Ok(rank_order);
    }
    match (left, right) {
        (Coordinate(left), Coordinate(right)) => left.compare_lex_with_work(right, work),
        (Seam(left), Seam(right)) => left.try_cmp_with_work(right, work),
        (NorthPole, NorthPole) | (SouthPole, SouthPole) => Ok(Ordering::Equal),
        _ => unreachable!("equal quotient-key ranks have the same variant"),
    }
}

pub(super) fn source_chart_point(frame: GeographicFrame, point: Point) -> ExactChartPoint {
    let canonical = frame
        .longitude()
        .canonicalize(point.x)
        .expect("source longitude was admitted");
    ExactChartPoint::from_dyadics(
        ExactDyadic::from_f64(seam_start_spelling(frame.longitude(), point.x, canonical)),
        ExactDyadic::from_f64(Latitude::from_admitted(frame, point.y).get()),
    )
}

/// Physical side represented by native chart-left for this axis basis.
pub(in crate::geometry::topology) const fn chart_left_surface_side(
    frame: GeographicFrame,
) -> SurfaceSide {
    let axes = frame.orientation();
    if axes.longitude_east() == axes.latitude_north() {
        SurfaceSide::Left
    } else {
        SurfaceSide::Right
    }
}

pub(in crate::geometry) fn vector_difference_with_work(
    start: &ExactChartPoint,
    end: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<(ExactRational, ExactRational)> {
    Ok((
        end.x.try_subtract_with_work(&start.x, work)?,
        end.y.try_subtract_with_work(&start.y, work)?,
    ))
}

pub(in crate::geometry) fn vector_cross_with_work(
    left: &(ExactRational, ExactRational),
    right: &(ExactRational, ExactRational),
    work: &mut impl Work,
) -> Result<ExactRational> {
    left.0
        .try_product_with_work(&right.1, work)?
        .try_subtract_with_work(&left.1.try_product_with_work(&right.0, work)?, work)
}

pub(in crate::geometry) fn point_on_exact_segment(
    point: &ExactChartPoint,
    start: &ExactChartPoint,
    end: &ExactChartPoint,
) -> Result<bool> {
    let mut work = Unmetered;
    point_on_exact_segment_with_work(point, start, end, &mut work)
}

pub(in crate::geometry) fn point_on_exact_segment_with_work(
    point: &ExactChartPoint,
    start: &ExactChartPoint,
    end: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<bool> {
    if exact_orientation_with_work(start, end, point, work)? != ExactSign::Zero {
        return Ok(false);
    }
    within_segment_bounds_with_work(point, start, end, work)
}

/// Closed bounding-box test after the caller has established exact collinearity.
pub(in crate::geometry) fn within_segment_bounds_with_work(
    point: &ExactChartPoint,
    start: &ExactChartPoint,
    end: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<bool> {
    if let (Some(px), Some(py), Some(ax), Some(ay), Some(bx), Some(by)) = (
        point.x.as_exact_f64(),
        point.y.as_exact_f64(),
        start.x.as_exact_f64(),
        start.y.as_exact_f64(),
        end.x.as_exact_f64(),
        end.y.as_exact_f64(),
    ) {
        work.charge_into_error(1)?;
        return Ok(px >= ax.min(bx) && px <= ax.max(bx) && py >= ay.min(by) && py <= ay.max(by));
    }
    let (min_x, max_x) = if start.x.try_cmp_with_work(&end.x, work)?.is_le() {
        (&start.x, &end.x)
    } else {
        (&end.x, &start.x)
    };
    let (min_y, max_y) = if start.y.try_cmp_with_work(&end.y, work)?.is_le() {
        (&start.y, &end.y)
    } else {
        (&end.y, &start.y)
    };
    Ok(point.x.try_cmp_with_work(min_x, work)?.is_ge()
        && point.x.try_cmp_with_work(max_x, work)?.is_le()
        && point.y.try_cmp_with_work(min_y, work)?.is_ge()
        && point.y.try_cmp_with_work(max_y, work)?.is_le())
}

pub(super) fn parameter_on_exact_segment(
    point: &ExactChartPoint,
    start: &ExactChartPoint,
    end: &ExactChartPoint,
) -> Result<ExactRational> {
    parameter_on_exact_segment_with_work(point, start, end, &mut Unmetered)
}

fn parameter_on_exact_segment_with_work(
    point: &ExactChartPoint,
    start: &ExactChartPoint,
    end: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<ExactRational> {
    if !start.x.try_cmp_with_work(&end.x, work)?.is_eq() {
        return point
            .x
            .try_subtract_with_work(&start.x, work)?
            .try_quotient_with_work(&end.x.try_subtract_with_work(&start.x, work)?, work);
    }
    if !start.y.try_cmp_with_work(&end.y, work)?.is_eq() {
        return point
            .y
            .try_subtract_with_work(&start.y, work)?
            .try_quotient_with_work(&end.y.try_subtract_with_work(&start.y, work)?, work);
    }
    Err(
        GeometryErrorKind::Invalid("a point parameter requires a nondegenerate exact span".into())
            .into(),
    )
}

pub(super) fn interpolate_exact_segment_with_work(
    start: &ExactChartPoint,
    end: &ExactChartPoint,
    parameter: &ExactRational,
    work: &mut impl Work,
) -> Result<ExactChartPoint> {
    let (dx, dy) = vector_difference_with_work(start, end, work)?;
    Ok(ExactChartPoint::from_rationals(
        start
            .x
            .try_add_with_work(&dx.try_product_with_work(parameter, work)?, work)?,
        start
            .y
            .try_add_with_work(&dy.try_product_with_work(parameter, work)?, work)?,
    ))
}

pub(in crate::geometry) fn in_unit_interval_with_work(
    parameter: &ExactRational,
    work: &mut impl Work,
) -> Result<bool> {
    Ok(parameter.sign() != ExactSign::Negative
        && parameter
            .try_cmp_with_work(&ExactRational::one(), work)?
            .is_le())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ExactSourceRange {
    pub start: ExactRational,
    pub end: ExactRational,
}

impl ExactSourceRange {
    /// Whether this interval retains the full clock of its source carrier.
    pub(super) fn is_whole(&self) -> bool {
        self.start.is_zero() && self.end.is_one()
    }

    pub(super) fn compose_with_work(
        &self,
        local_start: &ExactRational,
        local_end: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Self> {
        let width = self.end.try_subtract_with_work(&self.start, work)?;
        Ok(Self {
            start: self
                .start
                .try_add_with_work(&width.try_product_with_work(local_start, work)?, work)?,
            end: self
                .start
                .try_add_with_work(&width.try_product_with_work(local_end, work)?, work)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SourceEdgeKind {
    Line {
        line: SourceLineId,
    },
    Ring {
        polygon: SourcePolygonId,
        ring: SourceRingId,
        hole: bool,
        kind: RingKind,
    },
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ExactSourceEdge {
    /// Stable chart-graph edge ID.
    pub id: SourceEdgeId,
    /// Source-catalog path identity; original coordinates stay in that owner.
    pub path: usize,
    /// Retained periodic longitude branch for the source edge.
    longitude: RetainedChartDisplacement,
    /// Operand row that owns this edge.
    pub row: SourceRowId,
    /// Line or polygon-boundary interpretation used by chart topology.
    pub kind: SourceEdgeKind,
}

impl ExactSourceEdge {
    pub(super) const fn retained_longitude(&self) -> RetainedChartDisplacement {
        self.longitude
    }
}

#[derive(Clone, Debug)]
pub(super) struct ExactChartPiece {
    pub id: ChartPieceId,
    pub source_edge: SourceEdgeId,
    pub start: ExactChartPoint,
    pub end: ExactChartPoint,
    pub source_range: ExactSourceRange,
    /// Periods from this chart piece to the source ring's continuous lift.
    pub lift: i64,
}

#[derive(Clone, Debug)]
struct CutEvent {
    piece: ChartPieceId,
    parameter: ExactRational,
    point: ExactChartPoint,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct ChartPortId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct QuotientNodeId(pub u32);

#[derive(Clone, Debug)]
pub(super) struct ChartPort {
    pub id: ChartPortId,
    pub point: ExactChartPoint,
    pub node: QuotientNodeId,
}

#[derive(Clone, Debug)]
pub(super) struct QuotientNode {
    pub id: QuotientNodeId,
    pub key: ExactQuotientKey,
}

#[derive(Clone, Debug)]
pub(super) enum ExactQuotientKey {
    Coordinate(ExactChartPoint),
    Seam(ExactRational),
    NorthPole,
    SouthPole,
}

#[derive(Clone, Debug)]
pub(super) struct ExactSpanOwner {
    pub source_edge: SourceEdgeId,
    pub source_range: ExactSourceRange,
    pub reversed: bool,
    pub lift: i64,
}

#[derive(Clone, Debug)]
pub(super) struct ExactChartAtom {
    pub ports: [ChartPortId; 2],
    pub owners: Box<[ExactSpanOwner]>,
}

/// An axis-forced attachment on the candidate wire partition. These
/// rational bounds locate drawn incidences, not original field samples.
#[derive(Debug)]
pub(super) struct ForcedWireInterval {
    pub source: SourceEdgeId,
    pub range: ExactSourceRange,
}

impl ForcedWireInterval {
    pub(super) fn covers(
        intervals: &[Self],
        source: SourceEdgeId,
        range: &ExactSourceRange,
        work: &mut impl Work,
    ) -> Result<bool> {
        for interval in intervals {
            work.charge_into_error(1)?;
            if interval.source == source
                && !range
                    .start
                    .try_cmp_with_work(&interval.range.start, work)?
                    .is_lt()
                && !range
                    .end
                    .try_cmp_with_work(&interval.range.end, work)?
                    .is_gt()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn starts_at(
        intervals: &[Self],
        source: SourceEdgeId,
        clock: &ExactRational,
        forward: bool,
        work: &mut impl Work,
    ) -> Result<bool> {
        for interval in intervals {
            work.charge_into_error(1)?;
            if interval.source == source
                && clock.try_eq_with_work(
                    if forward {
                        &interval.range.start
                    } else {
                        &interval.range.end
                    },
                    work,
                )?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Original occurrences whose polar hosts require one native comparison.
#[derive(Debug)]
pub(super) struct PolarGridStation {
    pub pole: crate::geographic::ChartPole,
    /// At most one incident meridian; scalar transfers add no dart.
    pub line: Option<PolarLineStation>,
    /// Stored point ordinals in source order, independently pinned to the same pole.
    pub points: Vec<usize>,
    /// Rows with a forced surviving boundary at this physical pole.
    pub forced_rows: Vec<SourceRowId>,
}

/// A meridian station forwarded for native pole fan and host review.
#[derive(Clone, Copy, Debug)]
pub(super) struct PolarLineStation {
    pub source: SourceEdgeId,
    /// Source endpoint ordinal (clock zero or one), independent of the pole node.
    pub end: bool,
    pub kind: PolarLineStationKind,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum PolarLineStationKind {
    Authored,
    Approached(crate::geometry::XY),
}

#[derive(Debug)]
pub(super) struct NodedExactChart {
    /// Field-only choices from original events, not drawn link boundaries.
    pub grid_field_choices: derived::ChartGridFieldChoices,
    /// Verified attached slices of originally private wires.
    pub grid_forced_wires: Vec<ForcedWireInterval>,
    pub grid_polar_station: Option<PolarGridStation>,
    /// Whole original links on an axis-confined principal path whose signed
    /// word must be encoded only if the native selection retains it.
    pub grid_fixed_axial_sources: Vec<SourceEdgeId>,
    pub ports: Box<[ChartPort]>,
    pub nodes: Box<[QuotientNode]>,
    node_ports: CsrRows<ChartPortId>,
    pub atoms: Box<[ExactChartAtom]>,
    pub source_edge_ports: Box<[[ChartPortId; 2]]>,
    pub source_point_ports: Box<[ChartPortId]>,
}

impl NodedExactChart {
    /// Resolve a spelling-specific port issued by this chart, not another drawing.
    #[expect(
        clippy::indexing_slicing,
        reason = "noding issues dense port IDs for this immutable port table"
    )]
    pub(super) fn port(&self, id: ChartPortId) -> &ChartPort {
        &self.ports[id.0 as usize]
    }

    /// Directed endpoint spellings of an input edge to this noding operation.
    /// The edge ordinal belongs to this chart's input, not another drawing or a field donor.
    #[expect(
        clippy::indexing_slicing,
        reason = "noding issues both endpoint ports for every admitted input edge"
    )]
    pub(super) fn edge_ports(&self, source: SourceEdgeId) -> [ChartPortId; 2] {
        self.source_edge_ports[source.0 as usize]
    }

    /// All coordinate ports of one physical node, in chart membership order.
    pub(super) fn ports_at(&self, id: QuotientNodeId) -> &[ChartPortId] {
        self.node_ports.row(id.0 as usize)
    }

    /// Deterministic first port; every physical node was issued from a nonempty group.
    pub(super) fn first_port_at(&self, id: QuotientNodeId) -> ChartPortId {
        self.ports_at(id)
            .first()
            .copied()
            .expect("each physical chart node has a port")
    }

    /// Physical nodes with their port rows from the same admitted chart.
    pub(super) fn nodes_with_ports(&self) -> impl Iterator<Item = (&QuotientNode, &[ChartPortId])> {
        self.nodes.iter().zip(self.node_ports.rows())
    }

    /// Membership rows used when transferring the exact chart into a cut graph.
    pub(super) const fn port_memberships(&self) -> &CsrRows<ChartPortId> {
        &self.node_ports
    }

    /// Resolve a physical quotient node issued by this chart.
    #[expect(
        clippy::indexing_slicing,
        reason = "noding assigns node IDs in the immutable node table's order"
    )]
    pub(super) fn node(&self, id: QuotientNodeId) -> &QuotientNode {
        &self.nodes[id.0 as usize]
    }
}

struct AtomOccurrence {
    start: ExactChartPoint,
    end: ExactChartPoint,
    source_edge: SourceEdgeId,
    source_range: ExactSourceRange,
    lift: i64,
}

struct AvlNode<T> {
    value: T,
    left: Option<usize>,
    right: Option<usize>,
    height: usize,
}

pub(super) struct FallibleAvl<T> {
    nodes: Vec<AvlNode<T>>,
    root: Option<usize>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ExactLineBoundary {
    pub row: SourceRowId,
    pub line: SourceLineId,
    pub edge: SourceEdgeId,
    pub at_end: bool,
}

#[derive(Clone, Debug)]
pub(super) struct ExactSourceLine {
    pub id: SourceLineId,
    pub row: SourceRowId,
    pub source_edges: Range<usize>,
}

#[derive(Clone, Debug)]
pub(super) struct ExactSourceRing {
    pub id: SourceRingId,
    pub polygon: SourcePolygonId,
    pub hole: bool,
    /// Polygon-interior side of the original stored traversal; None retains
    /// coordinate-plane shell/hole interpretation.
    pub interior: Option<SurfaceSide>,
    pub kind: RingKind,
    pub summary: RingSummary,
    pub source_edges: Range<usize>,
}

impl ExactSourceRing {
    /// Full-longitude traversals and explicit axis bands can enclose spherical
    /// area even when their longitude/latitude projection has zero shoelace.
    pub(super) const fn has_areal_winding(&self) -> bool {
        !matches!(self.summary.domain, RingDomain::SeamOnly)
            && (matches!(self.kind, RingKind::Winding)
                || self.summary.chart_turn != 0
                || self.summary.exact_axis_band)
    }
}

/// Active boundary fragments of one original polygon, partitioned by
/// certified occupied cycle in the active region inventory.
/// A reversed boundary contribution never reverses the original edge clock.
#[derive(Debug)]
struct GridReturnProjection {
    original_edge_count: usize,
    edges: Box<[GridReturnEdge]>,
    /// Original winding-cancelled intervals, retained only for measured
    /// publication at an independently established original site.
    cancelled: Box<[GridReturnFieldEdge]>,
}

#[derive(Debug)]
struct GridReturnFieldEdge {
    /// Original edge request alias, shared with any surviving fragments.
    root: SourceEdgeId,
    intervals: Vec<GridReturnClip>,
}

#[derive(Debug)]
struct GridReturnEdge {
    original: usize,
    /// Active alias used to request this original root, independent of fragment.
    donor: SourceEdgeId,
    reversed: bool,
    clip: Option<GridReturnClip>,
}

#[derive(Debug)]
struct GridReturnClip {
    endpoints: [Point; 2],
    range: ExactSourceRange,
}

impl ExactGeographicChartInventory {
    /// Resolve an edge of this chart's active topology. Donor aliases and
    /// original catalog roots are separate domains, not active edge indices.
    #[expect(
        clippy::indexing_slicing,
        reason = "active edge IDs index the chart inventory that issued them"
    )]
    pub(super) fn active_edge(&self, edge: SourceEdgeId) -> &ExactSourceEdge {
        &self.edges[edge.0 as usize]
    }

    /// Ring in the active chart inventory, not a source catalogue path ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "active ring IDs are issued in this inventory's ring order"
    )]
    pub(super) fn active_ring(&self, ring: SourceRingId) -> &ExactSourceRing {
        &self.rings[ring.0 as usize]
    }

    /// Line in the active chart inventory, not a source catalogue path ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "active line IDs are issued in this inventory's line order"
    )]
    pub(super) fn active_line(&self, line: SourceLineId) -> &ExactSourceLine {
        &self.lines[line.0 as usize]
    }

    /// Owning row of an active polygon in this chart's inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "active polygon IDs index the chart inventory that issued them"
    )]
    pub(super) fn polygon_row(&self, polygon: SourcePolygonId) -> SourceRowId {
        self.polygons[polygon.0 as usize].row
    }

    /// The active rings of one polygon, in its retained member order.
    #[expect(
        clippy::indexing_slicing,
        reason = "active polygon ring ranges are recorded while appending their rings to this inventory"
    )]
    pub(super) fn polygon_rings(&self, polygon: &ExactSourcePolygon) -> &[ExactSourceRing] {
        &self.rings[polygon.rings.clone()]
    }

    /// The optional shared-return record for an active chart edge.
    #[expect(
        clippy::indexing_slicing,
        reason = "shared-return projection publishes one record per active edge"
    )]
    fn grid_edge_projection(&self, edge: SourceEdgeId) -> Option<&GridReturnEdge> {
        self.grid_return_projection
            .as_ref()
            .map(|projection| &projection.edges[edge.0 as usize])
    }

    /// Translate a drawing's edge, point, or passive field request into the
    /// original catalog. Shared-return field-only edge aliases follow all
    /// active edges and point roots. Original path ordinals never change.
    fn original_grid_root_index(&self, active: usize) -> Option<usize> {
        if let Some(projection) = &self.grid_return_projection {
            if let Some(edge) = projection.edges.get(active) {
                return Some(edge.original);
            }
            // Roots after the edge fragments are the original points, then
            // aliases into the original edge namespace (no new field donors).
            let trailing = active.wrapping_sub(projection.edges.len());
            return trailing
                .checked_sub(self.source_catalog.points.len())
                .map_or_else(
                    || projection.original_edge_count.checked_add(trailing),
                    Some,
                );
        }
        let Some(edges) = &self.retained_grid_edges else {
            return Some(active);
        };
        edges.get(active).copied().or_else(|| {
            // A miss is at or beyond the complete active edge range. Restore
            // the original point-root offset without narrowing an unknown ID.
            self.source_catalog
                .edge_count()
                .checked_add(active.wrapping_sub(edges.len()))
        })
    }

    /// The active regions are occupied components of one original polygon,
    /// not independently authored polygon members or Boolean operands.
    pub(super) const fn has_projected_grid_components(&self) -> bool {
        self.grid_return_projection.is_some()
    }

    /// Original-root vote identity in the active request namespace. Distinct
    /// geometric fragments of a root must produce the same request root, but
    /// their exact original clock remains a separate request value.
    pub(super) fn grid_donor_edge(&self, active: SourceEdgeId) -> SourceEdgeId {
        self.grid_edge_projection(active)
            .map_or(active, |projection| projection.donor)
    }

    /// Whether this source edge contributes against its original clock direction.
    pub(super) fn grid_boundary_reversed(&self, active: SourceEdgeId) -> bool {
        self.grid_edge_projection(active)
            .is_some_and(|projection| projection.reversed)
    }

    /// Geometry exposed to the grid cursor, whose affine parameter runs
    /// over only the retained interval. The root catalog stays original.
    fn chart_grid_edge_points(&self, active: SourceEdgeId) -> [Point; 2] {
        self.grid_edge_projection(active)
            .and_then(|projection| projection.clip.as_ref())
            .map_or_else(|| self.source_edge_points(active), |clip| clip.endpoints)
    }

    /// Return a grid word's local clock interval to the original occurrence.
    pub(super) fn original_grid_range(
        &self,
        active: SourceEdgeId,
        local: &ExactSourceRange,
        work: &mut impl Work,
    ) -> Result<ExactSourceRange> {
        if let Some(clip) = self
            .grid_edge_projection(active)
            .and_then(|projection| projection.clip.as_ref())
        {
            clip.range.compose_with_work(&local.start, &local.end, work)
        } else {
            Ok(ExactSourceRange {
                start: local.start.try_clone_with_work(work)?,
                end: local.end.try_clone_with_work(work)?,
            })
        }
    }

    /// A retained cut endpoint is an original edge clock, not a stored vertex.
    pub(super) fn original_grid_endpoints(
        &self,
        active: SourceEdgeId,
        work: &mut impl Work,
    ) -> Result<ExactSourceRange> {
        self.original_grid_range(
            active,
            &ExactSourceRange {
                start: ExactRational::zero(),
                end: ExactRational::one(),
            },
            work,
        )
    }

    /// Read an original edge from the shared path owner; chart incidence stores
    /// only edge identity and transformed chart fragments.
    pub(super) fn source_edge_points(&self, source: SourceEdgeId) -> [Point; 2] {
        let edge = self.active_edge(source);
        let original = self
            .original_grid_root_index(source.0 as usize)
            .expect("an admitted active edge retains its original ordinal");
        self.source_catalog
            .paths
            .get(edge.path)
            .expect("chart source path belongs to the shared catalog")
            .edge_points(original)
    }
}

#[derive(Clone, Debug)]
pub(super) struct ExactSourcePolygon {
    pub row: SourceRowId,
    /// Declared fields of this member, even where its boundary cannot donate.
    pub axes: crate::geometry::CoordinateAxes,
    /// Stored boundary records of this nonempty polygon. A boundary-free
    /// polygon is Full; typed Empty components have no polygon record.
    pub rings: Range<usize>,
}

impl ExactSourcePolygon {
    /// Whether this present areal source occupies the entire surface without
    /// stored boundaries.
    pub(super) fn is_full(&self) -> bool {
        self.rings.is_empty()
    }
}

/// All source identities needed by predicates and Q are captured before any
/// chart cut, noding, or binary64 emission witness is constructed.
#[derive(Debug)]
pub(super) struct ExactGeographicChartInventory {
    pub frame: GeographicFrame,
    pub row_count: usize,
    /// Authoritative original coordinates, identities and occurrence weights.
    pub source_catalog: SourceCatalog,
    /// Preflight literals of independent point roots in the active grid, if prepared.
    grid_point_latitudes: Vec<Option<f64>>,
    pub edges: Vec<ExactSourceEdge>,
    /// Active edge IDs mapped to original catalog IDs after hole retirement.
    retained_grid_edges: Option<Vec<usize>>,
    grid_return_projection: Option<GridReturnProjection>,
    pub pieces: Vec<ExactChartPiece>,
    pub lines: Vec<ExactSourceLine>,
    pub rings: Vec<ExactSourceRing>,
    pub polygons: Vec<ExactSourcePolygon>,
    pub line_boundaries: Vec<ExactLineBoundary>,
}

impl crate::heap_size::HeapSize for ExactGeographicChartInventory {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize estimates retained bytes from already-allocated inventory buffers"
    )]
    fn heap_bytes(&self) -> usize {
        self.edges.capacity() * std::mem::size_of::<ExactSourceEdge>()
            + self.grid_point_latitudes.capacity() * std::mem::size_of::<Option<f64>>()
            + self.pieces.capacity() * std::mem::size_of::<ExactChartPiece>()
            + self
                .pieces
                .iter()
                .map(|piece| {
                    piece.start.heap_bytes()
                        + piece.end.heap_bytes()
                        + piece.source_range.heap_bytes()
                })
                .sum::<usize>()
            + self.lines.capacity() * std::mem::size_of::<ExactSourceLine>()
            + self.rings.capacity() * std::mem::size_of::<ExactSourceRing>()
            + self.polygons.capacity() * std::mem::size_of::<ExactSourcePolygon>()
            + self.line_boundaries.capacity() * std::mem::size_of::<ExactLineBoundary>()
            + self.source_catalog.heap_bytes()
    }
}

impl ExactSourceRange {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize sums the two rational parameters owned by this range"
    )]
    pub(super) const fn heap_bytes(&self) -> usize {
        rational_heap_bytes(&self.start) + rational_heap_bytes(&self.end)
    }
}

impl crate::heap_size::HeapSize for NodedExactChart {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize estimates retained bytes from already-allocated exact chart buffers"
    )]
    fn heap_bytes(&self) -> usize {
        self.grid_forced_wires
            .iter()
            .map(|wire| std::mem::size_of::<ForcedWireInterval>() + wire.range.heap_bytes())
            .sum::<usize>()
            + self.grid_fixed_axial_sources.len() * std::mem::size_of::<SourceEdgeId>()
            + self.ports.len() * std::mem::size_of::<ChartPort>()
            + self
                .ports
                .iter()
                .map(|port| port.point.heap_bytes())
                .sum::<usize>()
            + self.nodes.len() * std::mem::size_of::<QuotientNode>()
            + self
                .nodes
                .iter()
                .map(|node| quotient_key_heap_bytes(&node.key))
                .sum::<usize>()
            + self.node_ports.buffer_bytes()
            + self.atoms.len() * std::mem::size_of::<ExactChartAtom>()
            + self
                .atoms
                .iter()
                .map(|atom| {
                    atom.owners.len() * std::mem::size_of::<ExactSpanOwner>()
                        + atom
                            .owners
                            .iter()
                            .map(|owner| owner.source_range.heap_bytes())
                            .sum::<usize>()
                })
                .sum::<usize>()
            + self.source_edge_ports.len() * std::mem::size_of::<[ChartPortId; 2]>()
            + self.source_point_ports.len() * std::mem::size_of::<ChartPortId>()
            + self.grid_field_choices.heap_bytes()
    }
}

pub(super) struct LocalLongitudeEdge {
    pub(super) start_x: f64,
    pub(super) start_turn_adjust: i64,
    retained: RetainedChartDisplacement,
}

impl LocalLongitudeEdge {
    pub(super) fn delta_x(&self, period: f64) -> Result<ExactDyadic> {
        let [start, end] = self.retained.endpoints();
        let period_delta = ExactDyadic::from_f64(period)
            .try_product(&ExactDyadic::from_i64(self.retained.periods()))?;
        ExactDyadic::from_f64(end.get())
            .try_subtract_ref(&ExactDyadic::from_f64(start.get()))?
            .try_add(period_delta)
    }
}

pub(super) fn local_longitude_edge(
    frame: GeographicFrame,
    from: f64,
    retained: RetainedChartDisplacement,
) -> LocalLongitudeEdge {
    let axis = frame.longitude();
    let canonical_start = retained.endpoints()[0];
    let start_x = seam_start_spelling(axis, from, canonical_start);
    let start_turn_adjust = i64::from(start_x.to_bits() != canonical_start.get().to_bits());
    LocalLongitudeEdge {
        start_x,
        start_turn_adjust,
        retained,
    }
}

fn seam_start_spelling(
    axis: crate::geographic::PeriodicAxis,
    source: f64,
    canonical: crate::geographic::CanonicalLongitude,
) -> f64 {
    let identity = canonical.identity(axis);
    if identity == SeamIdentity::Seam && source.is_sign_positive() {
        axis.half_period()
    } else {
        canonical.get()
    }
}

#[cfg(test)]
mod tests;
