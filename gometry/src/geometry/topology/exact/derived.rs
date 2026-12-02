//! Prescribed chart proxies on the original exact contact/quotient noder.
//!
//! The caller supplies continuous pieces in the canonical native chart strip.
//! Bindings describe original intervals outside this geometry-only boundary.
//! No original source inventory, path, polygon or field record is manufactured.

use std::cmp::Ordering;

use super::{
    ChartNoder, ChartNodingSource, ChartPieceId, ChartPortId, ExactChartAtom, ExactChartPiece,
    ExactChartPoint, ExactGeographicChartInventory, ExactQuotientKey, ExactRational,
    ExactSourceRange, NodedExactChart, PolarLineStationKind, ProofNodingGrowth, QuotientNode,
    SourceEdgeId, source_chart_point,
};
use crate::error::{ResourceError, Result};
use crate::geographic::{ChartPole, GeographicFrame};
use crate::geometry::constructive::{self, PlanarGrid};
use crate::geometry::ordinates::GridCrossingKey;
use crate::geometry::segments::ordering;
use crate::geometry::topology::grid_retry::{CursorStep, RetryFrontier, Review};
use crate::geometry::{Point, PointKey, XY, same_topological_coordinate};
use crate::work::{Unmetered, Work};

mod periodic_contacts;
mod periodic_contractions;
mod periodic_groups;
mod periodic_rings;
mod rim_retirement;
mod shared_return;
pub(in crate::geometry::topology) use periodic_contacts::{
    DeferredPeriodicHosts, DetachedPeriodicEdge, IndependentPeriodicStation, MandatoryPointStation,
    PairedMeridians, PeriodicGridRoute, PeriodicHostReview, PeriodicMovedSource,
    PeriodicRetryStart, PeriodicRouteProof, SharedWord,
};
pub(in crate::geometry::topology) use periodic_contractions::ContractedIntervals;
pub(in crate::geometry::topology) use periodic_groups::PeriodicGroups;

/// Owned comparison geometry; dense input ordinals index separate caller labels.
struct ProxyGeometry {
    endpoints: Vec<[ExactChartPoint; 2]>,
    /// Constant proxies are point constraints, not invented original points.
    points: Vec<ExactChartPoint>,
}

impl ProxyGeometry {
    /// Own endpoint spellings in this proxy's admitted edge order.
    #[expect(
        clippy::indexing_slicing,
        reason = "source edge and span-owner ordinals name an admitted endpoint row of this proxy"
    )]
    fn edge_endpoints(&self, source: usize) -> &[ExactChartPoint; 2] {
        &self.endpoints[source]
    }
}

impl ChartNodingSource for ProxyGeometry {
    fn edge_count(&self) -> usize {
        self.endpoints.len()
    }

    fn edge_points(&self, edge: SourceEdgeId) -> [ExactChartPoint; 2] {
        self.edge_endpoints(edge.0 as usize).clone()
    }

    fn point_count(&self) -> usize {
        self.points.len()
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "noding enumerates the proxy's point_count and uses those point ordinals"
    )]
    fn point(&self, point: usize) -> ExactChartPoint {
        self.points[point].clone()
    }
}

/// A literal station and its directed parameter on the original Chart edge.
pub(in crate::geometry::topology) struct ChartGridStation {
    pub point: Point,
    pub clock: ExactRational,
}

/// Completeness of a fixed signed publication domain, not geometric
/// compatibility of the original operation.
pub(in crate::geometry::topology) enum SignedGridEncoding {
    Unsupported,
    Exhausted,
    Visits(Vec<ChartGridStation>),
}

/// Compare the actual written endpoint spellings with ordinary ingress.
/// Canonicalization alone cannot settle an exact half turn.
pub(in crate::geometry::topology) fn grid_link_reads_as(
    frame: GeographicFrame,
    native: [&ExactRational; 2],
    literal: [Point; 2],
    work: &mut impl Work,
) -> Result<bool> {
    let axis = frame.longitude();
    work.charge_into_error(1)?;
    // A binary64 result strictly below the representable half period
    // cannot round an exact distance on or above that boundary down.
    // This shortcut is only for the actual, unchanged principal ports.
    let half = axis.half_period();
    if (literal[1].x - literal[0].x).abs() < half
        && literal.iter().all(|p| p.x.abs() < half)
        && native[0].try_eq_with_work(&ExactRational::from_f64(literal[0].x), work)?
        && native[1].try_eq_with_work(&ExactRational::from_f64(literal[1].x), work)?
    {
        return Ok(true);
    }
    let connection = axis
        .chart_connection(literal[0].x, literal[1].x)
        .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
    let delta = ExactRational::from_f64(connection.end.get())
        .try_subtract_with_work(&ExactRational::from_f64(connection.start.get()), work)?;
    let delta = if connection.source_lift == 0 {
        delta
    } else {
        delta.try_add_with_work(
            &ExactRational::from_f64(axis.period() * f64::from(connection.source_lift)),
            work,
        )?
    };
    native[1]
        .try_subtract_with_work(native[0], work)?
        .try_eq_with_work(&delta, work)
}

/// One station, in original directed order. A periodic encoding split
/// connects the two signed ports but is not a source coordinate record.
struct PeriodicStation {
    site: ExactChartPoint,
    clock: ExactRational,
    kind: PeriodicStationKind,
}

enum PeriodicStationKind {
    Retained {
        roots: usize,
    },
    /// A genuine physical station on this original carrier's seam crossing.
    RetainedSeam {
        roots: usize,
    },
    SignedSeam {
        resume: ExactChartPoint,
        authority: SeamStationAuthority,
    },
}

enum SeamStationAuthority {
    EncodingOnly,
    Retained(usize),
}

/// Both signed inverse windows must retain the physical seam. A single
/// canonical spelling is sufficient for publication, not for routing.
fn periodic_seam_literals(
    grid: PlanarGrid,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<bool> {
    let half = frame.longitude().half_period();
    for literal in [-half, half] {
        let snapped = grid.axis_literal_with_work(0, &ExactRational::from_f64(literal), work)?;
        if !same_topological_coordinate(snapped, literal) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A stored point or authored wire station's literal visits a movable
/// rim, but the old station had no rim incidence. The original inverse
/// interval locates recourse, not contact or field rights.
pub(in crate::geometry::topology) struct LocatedGridPin {
    source: usize,
    bounds: [ExactRational; 2],
    /// The peer's own authored endpoint, if no independent point is involved.
    wire: Option<(usize, Point)>,
}

/// One of the original rim's stored pins is inverse-backed on the wire.
struct RimPinOnWire {
    rim: usize,
    wire: usize,
    site: Point,
}

/// Reciprocal authored endpoint visits bound a common candidate link. This
/// gives the existing chord separator a candidate, not authority to keep
/// that chord or to publish an unreviewed contact.
fn reciprocal_grid_chord(
    drawing: &NodedExactChart,
    words: &[Vec<ChartGridStation>],
    pin: &LocatedGridPin,
    counterparts: &[RimPinOnWire],
    work: &mut impl Work,
) -> Result<bool> {
    let Some((wire, from)) = pin.wire else {
        return Ok(false);
    };
    let same = crate::geometry::same_point;
    for other in counterparts {
        work.charge_into_error(1)?;
        if (other.rim, other.wire) != (pin.source, wire) || same(other.site, from) {
            continue;
        }
        for atom in &drawing.atoms {
            work.charge_into_error(1)?;
            let [a, b] = &atom.owners[..] else {
                continue;
            };
            let a_src = a.source_edge.0 as usize;
            let b_src = b.source_edge.0 as usize;
            if (a_src, b_src) != (pin.source, wire) && (b_src, a_src) != (pin.source, wire) {
                continue;
            }
            let mut matched = true;
            for owner in [a, b] {
                let word = candidate_word(words, owner.source_edge);
                let Some(link) = grid_owner_link(word, owner, work)? else {
                    matched = false;
                    break;
                };
                let [a, b] = link.stations.each_ref().map(|station| station.point);
                if !((same(a, from) && same(b, other.site))
                    || (same(b, from) && same(a, other.site)))
                {
                    matched = false;
                    break;
                }
            }
            if matched {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// An authored incidence before deduplication by literal and occurrence.
struct ChartGridEvent {
    original: ExactChartPoint,
    site: Point,
    /// A point root has no line clock; its donor stays in the inventory.
    line: Option<(usize, ExactRational)>,
}

/// Sparse field overrides where more than one generated clock from the same
/// original edge mapped to one literal. Topology keeps every station.
#[derive(Debug, Default)]
pub(in crate::geometry::topology) struct ChartGridFieldChoices {
    entries: Vec<(PointKey, SourceEdgeId, ExactRational)>,
}

impl ChartGridFieldChoices {
    /// Retained allocation and any wide exact crossing parameters.
    pub(super) fn heap_bytes(&self) -> usize {
        self.entries
            .capacity()
            .saturating_mul(std::mem::size_of::<(PointKey, SourceEdgeId, ExactRational)>())
            .saturating_add(
                self.entries
                    .iter()
                    .map(|entry| super::rational_heap_bytes(&entry.2))
                    .sum(),
            )
    }

    /// Original edge and retained parameter, sorted by edge at the literal.
    pub(in crate::geometry::topology) fn at(
        &self,
        site: PointKey,
        work: &mut impl Work,
    ) -> Result<&[(PointKey, SourceEdgeId, ExactRational)]> {
        if !self.entries.is_empty() {
            work.charge_product_into_error(self.entries.len().bit_width() as usize, 2)?;
        }
        let (_, tail) = self
            .entries
            .split_at(self.entries.partition_point(|entry| entry.0 < site));
        let (matching, _) = tail.split_at(tail.partition_point(|entry| entry.0 == site));
        Ok(matching)
    }
}

/// The pins of an original edge word after endpoint admission.
fn grid_word_pins(word: &[ChartGridStation]) -> [Point; 2] {
    let [first, .., last] = word else {
        unreachable!("admitted chart grid words retain both authored endpoints");
    };
    [first.point, last.point]
}

/// An axis that monotone source quantization does not allow a link to leave.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ForcedGridAxis {
    Horizontal,
    Vertical,
}

/// Distinct pins with equal transverse literals force an axial carrier.
const fn forced_grid_axis([a, b]: [Point; 2]) -> Option<ForcedGridAxis> {
    match [
        same_topological_coordinate(a.x, b.x),
        same_topological_coordinate(a.y, b.y),
    ] {
        [false, true] => Some(ForcedGridAxis::Horizontal),
        [true, false] => Some(ForcedGridAxis::Vertical),
        [true, true] | [false, false] => None,
    }
}

/// Exact, directed inverse cursor. The ordinary repair uses its short
/// prefix; the exceptional joint search retains a resumable cursor.
struct AnchoredGridCursor {
    edge: crate::geometry::Segment,
    from: crate::geometry::XY,
    to: crate::geometry::XY,
    limits: [ExactRational; 2],
    reversed: bool,
}

impl AnchoredGridCursor {
    fn new(
        mut edge: crate::geometry::Segment,
        [a, b]: [&ChartGridStation; 2],
        reversed: bool,
        work: &mut impl Work,
    ) -> Result<Self> {
        let (from, to, limits) = if reversed {
            std::mem::swap(&mut edge.start, &mut edge.end);
            let one = ExactRational::one();
            (b.point, a.point, [
                one.try_subtract_with_work(&b.clock, work)?,
                one.try_subtract_with_work(&a.clock, work)?,
            ])
        } else {
            (a.point, b.point, [
                a.clock.try_clone_with_work(work)?,
                b.clock.try_clone_with_work(work)?,
            ])
        };
        Ok(Self {
            edge,
            from: from.into(),
            to: to.into(),
            limits,
            reversed,
        })
    }

    /// Advance exactly one visited literal. Even a skipped clock advances
    /// the cursor, and callers decide whether to retain another visit.
    fn step(
        &mut self,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<CursorStep<ChartGridStation>> {
        work.charge_into_error(1)?;
        let [a, b] = &self.limits;
        let Some((next, [lo, hi])) =
            grid.next_literal_with_work(self.edge, [a, b], self.from, work)?
        else {
            return Ok(CursorStep::Drained);
        };
        if next == self.to {
            return Ok(CursorStep::Drained);
        }
        self.from = next;
        let clock = lo.value.try_midpoint_with_work(&hi.value, work)?;
        if !clock.try_cmp_with_work(a, work)?.is_gt() || !clock.try_cmp_with_work(b, work)?.is_lt()
        {
            return Ok(CursorStep::Yield);
        }
        let clock = if self.reversed {
            ExactRational::one().try_subtract_with_work(&clock, work)?
        } else {
            clock
        };
        Ok(CursorStep::Proposal(ChartGridStation {
            point: next.point(),
            clock,
        }))
    }
}

/// Try an occurrence-exclusive interior knot for the common fast repair.
fn separate_anchored_grid_link(
    grid: PlanarGrid,
    carriers: &[crate::geometry::Segment],
    source: usize,
    ends: [&ChartGridStation; 2],
    reversed: bool,
    work: &mut impl Work,
) -> Result<Option<ChartGridStation>> {
    let zero = ExactRational::zero();
    let one = ExactRational::one();
    #[expect(
        clippy::indexing_slicing,
        reason = "source names the active carrier being separated from this roster"
    )]
    let carrier = carriers[source];
    let mut cursor = AnchoredGridCursor::new(carrier, ends, reversed, work)?;
    'sites: for _ in 0..4 {
        let station = match cursor.step(grid, work)? {
            CursorStep::Proposal(station) => station,
            CursorStep::Yield => continue,
            CursorStep::Drained => break,
        };
        for (other, &carrier) in carriers.iter().enumerate() {
            work.charge_into_error(1)?;
            if other != source
                && grid
                    .literal_interval_with_work(carrier, [&zero, &one], station.point.into(), work)?
                    .is_some()
            {
                continue 'sites;
            }
        }
        return Ok(Some(station));
    }
    Ok(None)
}

/// Geometry lift only. Quantization always consumes signed longitudes.
fn grid_x_needs_lift(x: f64, west: &ExactRational, work: &mut impl Work) -> Result<bool> {
    ExactRational::from_f64(x)
        .try_cmp_with_work(west, work)
        .map(Ordering::is_lt)
}

/// Count only the incidences that can distinguish a signed seam join.
#[derive(Clone, Copy)]
#[repr(u8)]
enum JoinIncidence {
    Zero,
    One,
    Two,
    /// An authored station, or at least three covering incidences.
    Excluded,
}

/// Encoding-join candidates in native node order. The caller still verifies
/// continuation of the directed original intervals at any nominated join.
struct SignedSeamNodes<'a> {
    chart: &'a NodedExactChart,
    incidence: Vec<JoinIncidence>,
}

impl<'a> SignedSeamNodes<'a> {
    fn new(chart: &'a NodedExactChart, work: &mut impl Work) -> Result<Self> {
        work.charge_product_into_error(chart.nodes.len(), 3)?;
        let mut this = Self {
            chart,
            incidence: vec![JoinIncidence::Zero; chart.nodes.len()],
        };
        for &port in chart
            .source_edge_ports
            .iter()
            .flatten()
            .chain(&chart.source_point_ports)
        {
            work.charge_into_error(1)?;
            *this.incidence_at(port) = JoinIncidence::Excluded;
        }
        Ok(this)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "a port in this chart names a node in its aligned incidence column"
    )]
    fn incidence_at(&mut self, port: ChartPortId) -> &mut JoinIncidence {
        let node = self.chart.port(port).node;
        &mut self.incidence[node.0 as usize]
    }

    fn add(&mut self, port: ChartPortId) {
        let position = self.incidence_at(port);
        *position = match *position {
            JoinIncidence::Zero => JoinIncidence::One,
            JoinIncidence::One => JoinIncidence::Two,
            JoinIncidence::Two | JoinIncidence::Excluded => JoinIncidence::Excluded,
        };
    }

    fn classified(&self) -> impl ExactSizeIterator<Item = (&QuotientNode, bool)> + '_ {
        self.chart
            .nodes
            .iter()
            .zip(&self.incidence)
            .map(|(node, incidence)| {
                let join = matches!(node.key, ExactQuotientKey::Seam(_))
                    && matches!(incidence, JoinIncidence::Two);
                (node, join)
            })
    }
}

/// Identify unmarked signed seam joins even on atoms with multiple owners.
fn signed_grid_codec_joins(chart: &NodedExactChart, work: &mut impl Work) -> Result<Vec<bool>> {
    let mut candidates = SignedSeamNodes::new(chart, work)?;
    for atom in &chart.atoms {
        for port in atom.ports {
            work.charge_into_error(1)?;
            candidates.add(port);
        }
    }
    Ok(candidates.classified().map(|(_, join)| join).collect())
}

/// Snap a native authored contact in its signed longitude sheet.
fn wrapped_authored_grid_site(
    grid: PlanarGrid,
    point: &ExactChartPoint,
    west: &ExactRational,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<Option<Point>> {
    let signed_half = frame.longitude().half_period();
    let half = ExactRational::from_f64(signed_half);
    let side = point.x.try_cmp_with_work(&half, work)?;
    let negative;
    let x = if side.is_lt() {
        &point.x
    } else {
        negative = point
            .x
            .try_subtract_with_work(&ExactRational::from_f64(frame.longitude().period()), work)?;
        &negative
    };
    let literal = grid.axis_literal_with_work(0, x, work)?;
    if side.is_eq() {
        if !same_topological_coordinate(literal, -signed_half)
            || !same_topological_coordinate(
                grid.axis_literal_with_work(0, &half, work)?,
                signed_half,
            )
        {
            return Ok(None);
        }
    } else if literal.abs() >= signed_half
        || grid_x_needs_lift(literal, west, work)? == side.is_lt()
    {
        return Ok(None);
    }
    Ok(Some(Point::new_raw_xy(
        literal,
        grid.axis_literal_with_work(1, &point.y, work)?,
    )))
}

/// A non-seam literal on a directed source in the alternate strip has one
/// signed inverse sheet. A seam-only singleton is not an authored mark.
#[expect(
    clippy::large_enum_variant,
    reason = "a strict contact retains three exact rationals without a separate allocation"
)]
enum WrappedGridClock {
    Absent,
    Witness {
        clock: ExactRational,
        bounds: [ExactRational; 2],
    },
    SeamOnly,
}

/// One directed inverse window. The exact seam clock splits work but is
/// not itself a station; literals and inverse arithmetic stay signed.
struct SignedGridSheet {
    coordinates: [[ExactRational; 2]; 2],
    limits: [ExactRational; 2],
    site: crate::geometry::XY,
    // The first site of the second sheet has not been examined yet.
    consider_start: bool,
    lifted: bool,
}

struct WrappedGridCursor {
    sheets: std::collections::VecDeque<SignedGridSheet>,
    to: crate::geometry::XY,
    reversed: bool,
    frame: GeographicFrame,
}

impl WrappedGridCursor {
    fn new(
        grid: PlanarGrid,
        [p, q]: &[ExactChartPoint; 2],
        [a, b]: [&ChartGridStation; 2],
        reversed: bool,
        west: &ExactRational,
        frame: GeographicFrame,
        work: &mut impl Work,
    ) -> Result<Self> {
        let sheets = std::collections::VecDeque::new();
        let ((a, b), (p, q)) = if reversed {
            ((b, a), (q, p))
        } else {
            ((a, b), (p, q))
        };
        let mut result = Self {
            sheets,
            to: b.point.into(),
            reversed,
            frame,
        };
        let signed_half = frame.longitude().half_period();
        if [a, b]
            .iter()
            .any(|visit| frame.is_literal_seam(visit.point.x))
        {
            return Ok(result);
        }
        let orient = |clock: &ExactRational, work: &mut _| {
            if reversed {
                ExactRational::one().try_subtract_with_work(clock, work)
            } else {
                clock.try_clone_with_work(work)
            }
        };
        let start = orient(&a.clock, work)?;
        let end = orient(&b.clock, work)?;
        let half = ExactRational::from_f64(signed_half);
        let mut lifted = [false; 2];
        for ((sheet, limit), station) in lifted.iter_mut().zip([&start, &end]).zip([a, b]) {
            let at = super::interpolate_exact_segment_with_work(p, q, limit, work)?;
            let side = at.x.try_cmp_with_work(&half, work)?;
            if side.is_eq() || side.is_gt() != grid_x_needs_lift(station.point.x, west, work)? {
                return Ok(result);
            }
            *sheet = side.is_gt();
        }
        let seam;
        let windows = if lifted[0] == lifted[1] {
            [Some(([&start, &end], lifted[0], false)), None]
        } else {
            seam = half
                .try_subtract_with_work(&p.x, work)?
                .try_quotient_with_work(&q.x.try_subtract_with_work(&p.x, work)?, work)?;
            [
                Some(([&start, &seam], lifted[0], false)),
                Some(([&seam, &end], lifted[1], true)),
            ]
        };
        for (limits, lifted, consider_start) in windows.into_iter().flatten() {
            work.charge_into_error(1)?;
            let signed = |point: &ExactChartPoint, work: &mut _| -> Result<_> {
                Ok([
                    if lifted {
                        point.x.try_subtract_with_work(
                            &ExactRational::from_f64(frame.longitude().period()),
                            work,
                        )?
                    } else {
                        point.x.try_clone_with_work(work)?
                    },
                    point.y.try_clone_with_work(work)?,
                ])
            };
            let coordinates = [signed(p, work)?, signed(q, work)?];
            let carrier = [&coordinates[0], &coordinates[1]].map(|point| [&point[0], &point[1]]);
            let site = if consider_start {
                grid.literal_at_exact_carrier(carrier, limits[0], true, work)?
            } else {
                a.point.into()
            };
            result.sheets.push_back(SignedGridSheet {
                coordinates,
                limits: [
                    limits[0].try_clone_with_work(work)?,
                    limits[1].try_clone_with_work(work)?,
                ],
                site,
                consider_start,
                lifted,
            });
        }
        Ok(result)
    }

    fn step(
        &mut self,
        grid: PlanarGrid,
        west: &ExactRational,
        work: &mut impl Work,
    ) -> Result<CursorStep<ChartGridStation>> {
        let Some(sheet) = self.sheets.front_mut() else {
            return Ok(CursorStep::Drained);
        };
        work.charge_into_error(1)?;
        let carrier = [&sheet.coordinates[0], &sheet.coordinates[1]].map(|p| [&p[0], &p[1]]);
        let limits = [&sheet.limits[0], &sheet.limits[1]];
        let interval = if std::mem::take(&mut sheet.consider_start) {
            grid.literal_interval_on_exact_carrier(carrier, limits, sheet.site, work)?
        } else {
            let Some((next, walls)) =
                grid.next_literal_on_exact_carrier(carrier, limits, sheet.site, work)?
            else {
                self.sheets.pop_front();
                return Ok(CursorStep::Yield);
            };
            sheet.site = next;
            Some(walls)
        };
        let mut knot = None;
        let point = sheet.site.point();
        if let Some([lo, hi]) = interval
            && sheet.site != self.to
            && point.x.abs() < self.frame.longitude().half_period()
            && point.y.abs() < self.frame.chart_pole_latitude(ChartPole::North)
            && grid_x_needs_lift(point.x, west, work)? == sheet.lifted
        {
            let t = lo.value.try_midpoint_with_work(&hi.value, work)?;
            if t.try_cmp_with_work(limits[0], work)?.is_gt()
                && t.try_cmp_with_work(limits[1], work)?.is_lt()
            {
                let clock = if self.reversed {
                    ExactRational::one().try_subtract_with_work(&t, work)?
                } else {
                    t
                };
                knot = Some(ChartGridStation { point, clock });
            }
        }
        Ok(knot.map_or(CursorStep::Yield, CursorStep::Proposal))
    }
}

/// Keep the existing field-bearing acceleration bounded. XY recovery
/// instead retains the same cursor in the operation's joint frontier.
fn separate_wrapped_grid_link(
    grid: PlanarGrid,
    carriers: &[[ExactChartPoint; 2]],
    source: usize,
    ends: [&ChartGridStation; 2],
    reversed: bool,
    west: &ExactRational,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<Option<ChartGridStation>> {
    #[expect(
        clippy::indexing_slicing,
        reason = "source names the active carrier being separated from this lift"
    )]
    let carrier = &carriers[source];
    let mut cursor = WrappedGridCursor::new(grid, carrier, ends, reversed, west, frame, work)?;
    while !cursor.sheets.is_empty() {
        let count = cursor.sheets.len();
        let prefix = if cursor
            .sheets
            .front()
            .is_some_and(|sheet| sheet.consider_start)
        {
            5
        } else {
            4
        };
        'sites: for _ in 0..prefix {
            let candidate = cursor.step(grid, west, work)?;
            if cursor.sheets.len() != count {
                break;
            }
            let CursorStep::Proposal(knot) = candidate else {
                continue;
            };
            if knot.point.x.abs() <= frame.longitude().half_period() / 2.0 {
                continue;
            }
            for (other, edge) in carriers.iter().enumerate() {
                work.charge_into_error(1)?;
                if other != source
                    && !matches!(
                        wrapped_grid_clock(grid, edge, knot.point, west, frame, work)?,
                        WrappedGridClock::Absent
                    )
                {
                    continue 'sites;
                }
            }
            return Ok(Some(knot));
        }
        if cursor.sheets.len() == count {
            cursor.sheets.pop_front();
        }
    }
    Ok(None)
}

fn wrapped_grid_clock(
    grid: PlanarGrid,
    [a, b]: &[ExactChartPoint; 2],
    site: Point,
    west: &ExactRational,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<WrappedGridClock> {
    let signed_half = frame.longitude().half_period();
    let half = ExactRational::from_f64(signed_half);
    let start_side = a.x.try_cmp_with_work(&half, work)?;
    let end_side = b.x.try_cmp_with_work(&half, work)?;
    // A seam endpoint has only the interior sheet of its carrier. An
    // entire seam carrier has support in both signed inverse windows.
    let starts_positive = start_side.is_lt() || (start_side.is_eq() && end_side.is_lt());
    let ends_positive = end_side.is_lt() || (end_side.is_eq() && start_side.is_lt());
    let positive_sheet = if frame.is_literal_seam(site.x) {
        site.x.is_sign_positive()
    } else {
        !grid_x_needs_lift(site.x, west, work)?
    };
    let zero = ExactRational::zero();
    let one = ExactRational::one();
    let seam;
    let limits = if starts_positive == ends_positive {
        if starts_positive != positive_sheet && !(start_side.is_eq() && end_side.is_eq()) {
            return Ok(WrappedGridClock::Absent);
        }
        [&zero, &one]
    } else {
        seam = half
            .try_subtract_with_work(&a.x, work)?
            .try_quotient_with_work(&b.x.try_subtract_with_work(&a.x, work)?, work)?;
        if starts_positive == positive_sheet {
            [&zero, &seam]
        } else {
            [&seam, &one]
        }
    };
    let signed;
    let x = if positive_sheet {
        [&a.x, &b.x]
    } else {
        let period = ExactRational::from_f64(frame.longitude().period());
        signed = [
            a.x.try_subtract_with_work(&period, work)?,
            b.x.try_subtract_with_work(&period, work)?,
        ];
        [&signed[0], &signed[1]]
    };
    let Some([lo, hi]) = grid.literal_interval_on_exact_carrier(
        [[x[0], &a.y], [x[1], &b.y]],
        limits,
        site.into(),
        work,
    )?
    else {
        return Ok(WrappedGridClock::Absent);
    };
    let clock = lo.value.try_midpoint_with_work(&hi.value, work)?;
    if starts_positive != ends_positive {
        let at = super::interpolate_exact_segment_with_work(a, b, &clock, work)?;
        if at.x.try_eq_with_work(&half, work)? {
            return Ok(WrappedGridClock::SeamOnly);
        }
    }
    Ok(WrappedGridClock::Witness {
        clock,
        bounds: [lo.value, hi.value],
    })
}

/// A review of one noded drawing, borrowing the evidence for any retry.
#[derive(Clone, Copy)]
enum ChartGridAudit<'chart> {
    Invalid(&'chart NodedExactChart),
    Sound,
    Shared {
        atom: &'chart ExactChartAtom,
        authored: usize,
        conflicts: usize,
    },
}

/// One candidate word for an edge admitted by this operation's source census.
#[expect(
    clippy::indexing_slicing,
    reason = "candidate words retain the issuing edge census in its original order"
)]
fn candidate_word(words: &[Vec<ChartGridStation>], source: SourceEdgeId) -> &[ChartGridStation] {
    &words[source.0 as usize]
}

/// Require every drawn contact to be an expected literal with all owner
/// links already split at the corresponding original stations.
fn audit_grid_chart<'chart>(
    drawing: &'chart NodedExactChart,
    words: &[Vec<ChartGridStation>],
    inverse_only: &[(usize, ExactRational)],
    ports: usize,
    links: usize,
    work: &mut impl Work,
) -> Result<ChartGridAudit<'chart>> {
    if drawing.ports.len() != ports {
        return Ok(ChartGridAudit::Invalid(drawing));
    }
    let mut realized = 0_usize;
    let mut conflict = None;
    let mut conflicts = 0_usize;
    for atom in &drawing.atoms {
        work.charge_into_error(1)?;
        realized = realized
            .checked_add(atom.owners.len())
            .ok_or(ResourceError::SizeOverflow)?;
        if atom.owners.len() < 2 || inverse_only.is_empty() {
            continue;
        }
        let mut forced = true;
        let mut authored = 0_usize;
        for owner in &atom.owners {
            work.charge_into_error(1)?;
            let word = candidate_word(words, owner.source_edge);
            forced &= forced_grid_axis(grid_word_pins(word)).is_some();
            let mut inverse = false;
            for (source, clock) in inverse_only {
                work.charge_into_error(1)?;
                if *source == owner.source_edge.0 as usize
                    && (clock.try_eq_with_work(&owner.source_range.start, work)?
                        || clock.try_eq_with_work(&owner.source_range.end, work)?)
                {
                    inverse = true;
                    break;
                }
            }
            // Once per occurrence in this admitted owner slice.
            authored = authored.wrapping_add(usize::from(!inverse));
        }
        // When all owners have forced axes, these axes coincide on
        // the nonconstant shared atom. Otherwise every owner must
        // have the two authored endpoints of the original run.
        if !forced && authored != atom.owners.len() {
            // At most one conflict per admitted atom.
            conflicts = conflicts.wrapping_add(1);
            conflict.get_or_insert((atom, authored));
        }
    }
    if realized != links {
        return Ok(ChartGridAudit::Invalid(drawing));
    }
    Ok(match conflict {
        Some((atom, authored)) => ChartGridAudit::Shared {
            atom,
            authored,
            conflicts,
        },
        None => ChartGridAudit::Sound,
    })
}

/// A matched directed window and the ordinal of its first station.
struct GridWordLink<'a> {
    stations: &'a [ChartGridStation; 2],
    start: usize,
}

fn grid_owner_link<'a>(
    word: &'a [ChartGridStation],
    owner: &super::ExactSpanOwner,
    work: &mut impl Work,
) -> Result<Option<GridWordLink<'a>>> {
    for (index, stations @ [a, b]) in word.array_windows().enumerate() {
        work.charge_into_error(1)?;
        if a.clock.try_eq_with_work(&owner.source_range.start, work)?
            && b.clock.try_eq_with_work(&owner.source_range.end, work)?
        {
            return Ok(Some(GridWordLink {
                stations,
                start: index,
            }));
        }
    }
    Ok(None)
}

/// A link index is meaningful only in its immutable candidate word.
#[derive(Clone, Copy, Eq, PartialEq)]
struct ChartGridLink {
    source: SourceEdgeId,
    insertion: usize,
}

struct ChartGridBranch {
    words: Vec<Vec<ChartGridStation>>,
    inverse_only: Vec<(usize, ExactRational)>,
    ports: usize,
    links: usize,
}

impl ChartGridBranch {
    /// Fork one branch, preserving every other original occurrence/clock.
    fn insert(
        &self,
        link: ChartGridLink,
        knot: ChartGridStation,
        marks: &[Point],
        work: &mut impl Work,
    ) -> Result<Self> {
        let mut known = false;
        for point in marks
            .iter()
            .copied()
            .chain(self.words.iter().flatten().map(|s| s.point))
        {
            work.charge_into_error(1)?;
            if crate::geometry::same_point(point, knot.point) {
                known = true;
                break;
            }
        }
        work.charge_product_into_error(self.words.len(), 1)?;
        let mut words = Vec::with_capacity(self.words.len());
        for (source, word) in self.words.iter().enumerate() {
            let extra = usize::from(source == link.source.0 as usize);
            let capacity = word
                .len()
                .checked_add(extra)
                .ok_or(ResourceError::SizeOverflow)?;
            work.charge_product_into_error(capacity, 1)?;
            let mut copy = Vec::with_capacity(capacity);
            for station in word {
                copy.push(ChartGridStation {
                    point: station.point,
                    clock: station.clock.try_clone_with_work(work)?,
                });
            }
            words.push(copy);
        }
        let inverses = self
            .inverse_only
            .len()
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_product_into_error(inverses, 1)?;
        let mut inverse_only = Vec::with_capacity(inverses);
        for (source, clock) in &self.inverse_only {
            inverse_only.push((*source, clock.try_clone_with_work(work)?));
        }
        inverse_only.push((
            link.source.0 as usize,
            knot.clock.try_clone_with_work(work)?,
        ));
        #[expect(
            clippy::indexing_slicing,
            reason = "the conflict link and copied words retain the same source census"
        )]
        let word = &mut words[link.source.0 as usize];
        word.insert(link.insertion, knot);
        Ok(Self {
            words,
            inverse_only,
            ports: self
                .ports
                .checked_add(usize::from(!known))
                .ok_or(ResourceError::SizeOverflow)?,
            links: self
                .links
                .checked_add(1)
                .ok_or(ResourceError::SizeOverflow)?,
        })
    }
}

#[derive(Clone, Copy)]
enum GridCarriers<'a> {
    Principal(&'a [crate::geometry::Segment]),
    Wrapped {
        points: &'a [[ExactChartPoint; 2]],
        west: &'a ExactRational,
    },
}

enum JointGridCursor {
    Principal(AnchoredGridCursor),
    Wrapped(WrappedGridCursor),
}

struct ChartGridChoice {
    parent: std::rc::Rc<ChartGridBranch>,
    link: ChartGridLink,
    cursor: JointGridCursor,
}

/// Locate a native fragment in the word's directed source interval. An
/// interior fragment is evidence of an unplanned subdivision, not an
/// exclusion of that source occurrence or of the other incident links.
fn grid_fragment_link<'a>(
    word: &'a [ChartGridStation],
    owner: &super::ExactSpanOwner,
    work: &mut impl Work,
) -> Result<Option<(GridWordLink<'a>, bool)>> {
    for (index, stations @ [a, b]) in word.array_windows().enumerate() {
        work.charge_into_error(1)?;
        if crate::geometry::same_point(a.point, b.point) {
            continue;
        }
        let lo = a.clock.try_cmp_with_work(&owner.source_range.start, work)?;
        let hi = b.clock.try_cmp_with_work(&owner.source_range.end, work)?;
        if !lo.is_gt() && !hi.is_lt() {
            return Ok(Some((
                GridWordLink {
                    stations,
                    start: index,
                },
                !(lo.is_eq() && hi.is_eq()),
            )));
        }
    }
    Ok(None)
}

fn chart_grid_cross(
    a: &ExactChartPoint,
    b: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<ExactRational> {
    work.charge_into_error(1)?;
    a.x.try_product_with_work(&b.y, work)?
        .try_subtract_with_work(&a.y.try_product_with_work(&b.x, work)?, work)
}

/// Whole rows whose original and snapped latitude envelopes overlap.
/// Separate slabs are strictly disjoint, so their selected parts compose
/// without changing contact, multiplicity, or the operation's row order.
pub(in crate::geometry::topology) struct GridRowSlab {
    /// Inclusive lower and upper native Chart latitudes.
    pub(in crate::geometry::topology) latitude: [f64; 2],
    /// Original logical rows retained in this slab.
    pub(in crate::geometry::topology) rows: Vec<usize>,
}

/// Original and drawn longitude envelopes and the poles visited by one region.
#[derive(Default)]
struct GridRegionExtent {
    longitudes: [Option<[ExactRational; 2]>; 2],
    poles: u8,
}

impl GridRegionExtent {
    const fn visit_pole(&mut self, pole: ChartPole) {
        self.poles |= match pole {
            ChartPole::South => 1,
            ChartPole::North => 2,
        };
    }

    fn include(
        &mut self,
        original: &ExactRational,
        drawn: &ExactRational,
        work: &mut impl Work,
    ) -> Result<()> {
        for (bounds, x) in self.longitudes.iter_mut().zip([original, drawn]) {
            if let Some([lo, hi]) = bounds {
                if x.try_cmp_with_work(lo, work)?.is_lt() {
                    *lo = x.try_clone_with_work(work)?;
                } else if x.try_cmp_with_work(hi, work)?.is_gt() {
                    *hi = x.try_clone_with_work(work)?;
                }
            } else {
                *bounds = Some([x.try_clone_with_work(work)?, x.try_clone_with_work(work)?]);
            }
        }
        Ok(())
    }
}

/// The directed edge column of an admitted original ring in its Chart lift.
#[expect(
    clippy::indexing_slicing,
    reason = "ring ranges address the original edge roster that supplied this lift"
)]
fn chart_ring_edges<'a>(
    original: &'a [[ExactChartPoint; 2]],
    ring: &super::ExactSourceRing,
) -> &'a [[ExactChartPoint; 2]] {
    &original[ring.source_edges.clone()]
}

fn strictly_inside(
    point: &ExactChartPoint,
    cycle: &[[ExactChartPoint; 2]],
    work: &mut impl Work,
) -> Result<bool> {
    let mut inside = false;
    for [start, end] in cycle {
        work.charge_into_error(1)?;
        let a = start.y.try_cmp_with_work(&point.y, work)?.is_gt();
        let b = end.y.try_cmp_with_work(&point.y, work)?.is_gt();
        if a != b {
            let edge = super::vector_difference_with_work(start, end, work)?;
            let ray = super::vector_difference_with_work(start, point, work)?;
            if super::vector_cross_with_work(&edge, &ray, work)?.sign()
                == if b {
                    super::ExactSign::Positive
                } else {
                    super::ExactSign::Negative
                }
            {
                inside = !inside;
            }
        }
    }
    Ok(inside)
}

impl ExactGeographicChartInventory {
    /// Project a point's Chart latitude, reusing the stored slot when the
    /// admitted Chart direction did not fold an exterior pole neighbor.
    fn chart_grid_point_latitude(
        &self,
        index: usize,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<f64> {
        let raw = self.source_catalog.admitted_point_record(index).point.y;
        let latitude = crate::geographic::Latitude::from_admitted(self.frame, raw).get();
        if same_topological_coordinate(raw, latitude)
            && let Some(Some(literal)) = self.grid_point_latitudes.get(index)
        {
            return Ok(*literal);
        }
        grid.axis_literal_with_work(1, &ExactRational::from_f64(latitude), work)
    }

    /// Reuse the admitted latitude without re-quantizing it in each drawing.
    fn snap_grid_point(
        &self,
        index: usize,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Point> {
        let point = self.source_catalog.admitted_point_record(index).point;
        if let Some(Some(latitude)) = self.grid_point_latitudes.get(index) {
            return grid.point_with_grid_latitude(point, *latitude, work);
        }
        let xy = grid.stored_site_with_work(point.xy(), work)?;
        Ok(point.with_xy_raw(xy.x, xy.y))
    }

    fn lifted_grid_chart_point(
        &self,
        point: Point,
        west: &ExactRational,
        work: &mut impl Work,
    ) -> Result<ExactChartPoint> {
        let mut exact = source_chart_point(self.frame, point);
        if grid_x_needs_lift(point.x, west, work)? {
            exact.x = exact.x.try_add_with_work(
                &ExactRational::from_f64(self.frame.longitude().period()),
                work,
            )?;
        }
        Ok(exact)
    }

    /// For two original ring edges of one member, only their consecutive
    /// authored endpoint may be a contact.
    fn grid_ordered_ring_contact(
        &self,
        left: usize,
        right: usize,
        t: &ExactRational,
        u: &ExactRational,
    ) -> bool {
        let [left_id, right_id] = [left, right].map(|edge| SourceEdgeId(edge as u32));
        let [
            super::SourceEdgeKind::Ring { ring: a, .. },
            super::SourceEdgeKind::Ring { ring: b, .. },
        ] = [left_id, right_id].map(|edge| self.active_edge(edge).kind)
        else {
            return false;
        };
        if a != b {
            return false;
        }
        let range = &self.active_ring(a).source_edges;
        let roles = |id, clock: &ExactRational| {
            if self.grid_boundary_reversed(id) {
                (clock.is_one(), clock.is_zero())
            } else {
                (clock.is_zero(), clock.is_one())
            }
        };
        let (left_start, left_end) = roles(left_id, t);
        let (right_start, right_end) = roles(right_id, u);
        // The adjacent slots (including the closing slot) are in this ring's range.
        (right == left.wrapping_add(1) && left_end && right_start)
            || (left == range.start
                && right.wrapping_add(1) == range.end
                && left_start
                && right_end)
    }

    /// Admit the supported original region layout after exact boundary
    /// contacts have established simplicity and within-region disjointness.
    /// Its directed winding signs are independent of the candidate word.
    fn original_grid_region_sides(
        &self,
        original: &[[ExactChartPoint; 2]],
        work: &mut impl Work,
    ) -> Result<Option<Vec<super::ExactSign>>> {
        work.charge_product_into_error(self.rings.len(), 1)?;
        let mut sides = Vec::with_capacity(self.rings.len());
        for ring in &self.rings {
            let mut area = ExactRational::zero();
            for (source, [a, b]) in ring
                .source_edges
                .clone()
                .zip(chart_ring_edges(original, ring))
            {
                let term = if self.grid_boundary_reversed(SourceEdgeId(source as u32)) {
                    chart_grid_cross(b, a, work)?
                } else {
                    chart_grid_cross(a, b, work)?
                };
                area = area.try_add_with_work(&term, work)?;
            }
            if area.is_zero() {
                return Ok(None);
            }
            sides.push(area.sign());
        }
        // Contacts have already established disjoint simple boundaries.
        // One witness vertex detects strict nesting between a pair.
        let inside =
            |inner: &super::ExactSourceRing, outer: &super::ExactSourceRing, work: &mut _| {
                let [point, _] = chart_ring_edges(original, inner)
                    .first()
                    .expect("an admitted rim has edges");
                strictly_inside(point, chart_ring_edges(original, outer), work)
            };
        for polygon in &self.polygons {
            let rings = self.polygon_rings(polygon);
            let Some(first) = rings.first() else { continue };
            let bounded = if first.interior.is_some() {
                // Classify the selected disks, not the storage positions.
                // With disjoint simple rings, a nonredundant connected
                // selection can have at most one selected bounded disk.
                let chart_left = super::chart_left_surface_side(self.frame);
                let mut bounded = None;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "area signs are recorded once for every ring in this inventory's order"
                )]
                let signs = &sides[polygon.rings.clone()];
                for (ring, sign) in rings.iter().zip(signs) {
                    work.charge_into_error(1)?;
                    let Some(side) = ring.interior else {
                        return Ok(None);
                    };
                    let left_is_bounded = *sign == super::ExactSign::Positive;
                    if (side == chart_left) == left_is_bounded && bounded.replace(ring).is_some() {
                        return Ok(None);
                    }
                }
                bounded
            } else {
                Some(first)
            };
            let is_exclusion =
                |ring: &super::ExactSourceRing| bounded.is_none_or(|bounded| ring.id != bounded.id);
            for (i, ring) in rings.iter().enumerate() {
                if !is_exclusion(ring) {
                    continue;
                }
                if let Some(shell) = bounded
                    && !inside(ring, shell, work)?
                {
                    return Ok(None);
                }
                for other in rings.iter().take(i).filter(|other| is_exclusion(other)) {
                    if inside(ring, other, work)? || inside(other, ring, work)? {
                        return Ok(None);
                    }
                }
            }
        }
        Ok(Some(sides))
    }

    /// Certify that every positive common atom of two touching polar
    /// envelopes has one genuine original meridian on each side. Snapped
    /// endpoint equality alone says nothing about either original carrier.
    fn grid_polar_meridian_supported(
        &self,
        drawing: &NodedExactChart,
        original: &[[ExactChartPoint; 2]],
        pair: [usize; 2],
        meridian: &ExactRational,
        west: Option<&ExactRational>,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<bool> {
        let [south_pole, pole] = [ChartPole::South, ChartPole::North]
            .map(|pole| ExactRational::from_f64(self.frame.chart_pole_latitude(pole)));
        let mut reaches_pole = false;
        for atom in &drawing.atoms {
            work.charge_into_error(1)?;
            let [left_id, right_id] = pair;
            let mut left = None;
            let mut right = None;
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let super::SourceEdgeKind::Ring { polygon, .. } =
                    self.active_edge(owner.source_edge).kind
                else {
                    continue;
                };
                let slot = if polygon.0 as usize == left_id {
                    &mut left
                } else if polygon.0 as usize == right_id {
                    &mut right
                } else {
                    continue;
                };
                if slot.replace(owner).is_some() {
                    return Ok(false);
                }
            }
            let [Some(left), Some(right)] = [left, right] else {
                continue;
            };
            let [a, b] = atom.ports.map(|port| &drawing.port(port).point);
            if a.y.try_eq_with_work(&b.y, work)? {
                // The proof may contain a zero-extent gauge transition;
                // it must never count as the positive common interval.
                if a.y.try_eq_with_work(&pole, work)? || a.y.try_eq_with_work(&south_pole, work)? {
                    continue;
                }
                return Ok(false);
            }
            if !a.x.try_eq_with_work(meridian, work)? || !b.x.try_eq_with_work(meridian, work)? {
                return Ok(false);
            }
            let mut overlap: Option<[ExactRational; 2]> = None;
            for owner in [left, right] {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the atom names an original edge in this lifted source column"
                )]
                let [u, v] = &original[owner.source_edge.0 as usize];
                // Quantize the original signed coordinate, never the
                // lifted abscissa (the lattice need not repeat by a turn).
                let [start, end] = self.chart_grid_edge_points(owner.source_edge);
                if !u.x.try_eq_with_work(&v.x, work)?
                    && (self
                        .active_edge(owner.source_edge)
                        .retained_longitude()
                        .periods()
                        != 0
                        || start.x.abs() >= self.frame.longitude().half_period()
                        || end.x.abs() >= self.frame.longitude().half_period())
                {
                    return Ok(false);
                }
                // Both ends of the original affine approach must be in
                // one signed inverse cell. Convexity confines every
                // nonpolar visit; the pole gauge alone proves nothing.
                for endpoint in [start, end] {
                    let x =
                        grid.axis_literal_with_work(0, &ExactRational::from_f64(endpoint.x), work)?;
                    let site = if let Some(west) = west {
                        self.lifted_grid_chart_point(Point::new_raw_xy(x, endpoint.y), west, work)?
                    } else {
                        source_chart_point(self.frame, Point::new_raw_xy(x, endpoint.y))
                    };
                    if !site.x.try_eq_with_work(meridian, work)? {
                        return Ok(false);
                    }
                }
                if !owner
                    .source_range
                    .start
                    .try_cmp_with_work(&owner.source_range.end, work)?
                    .is_lt()
                {
                    return Ok(false);
                }
                // The directed owner range refers to this original
                // approach; verify each station at its exact original
                // latitude before certifying the entire between-site run.
                let mut latitudes = [ExactRational::zero(), ExactRational::zero()];
                let endpoints = if owner.reversed { [b, a] } else { [a, b] };
                for ((clock, site), latitude) in
                    [&owner.source_range.start, &owner.source_range.end]
                        .into_iter()
                        .zip(endpoints)
                        .zip(&mut latitudes)
                {
                    let at = super::interpolate_exact_segment_with_work(u, v, clock, work)?;
                    let literal = grid.axis_literal_with_work(1, &at.y, work)?;
                    if !site
                        .y
                        .try_eq_with_work(&ExactRational::from_f64(literal), work)?
                    {
                        return Ok(false);
                    }
                    *latitude = at.y;
                }
                let [u, v] = latitudes;
                let [lo, hi] = if u.try_cmp_with_work(&v, work)?.is_lt() {
                    [u, v]
                } else {
                    [v, u]
                };
                overlap = Some(if let Some([low, high]) = overlap {
                    [
                        if lo.try_cmp_with_work(&low, work)?.is_gt() {
                            lo
                        } else {
                            low
                        },
                        if hi.try_cmp_with_work(&high, work)?.is_lt() {
                            hi
                        } else {
                            high
                        },
                    ]
                } else {
                    [lo, hi]
                });
            }
            let [lo, hi] = overlap.expect("two original owners");
            if !lo.try_cmp_with_work(&hi, work)?.is_lt() {
                return Ok(false);
            }
            for endpoint in [a, b] {
                reaches_pole |= endpoint.y.try_eq_with_work(&pole, work)?
                    || endpoint.y.try_eq_with_work(&south_pole, work)?;
            }
        }
        Ok(reaches_pole)
    }

    /// Certify the candidate incidence and directed winding independently
    /// for each original occupied region. Native hosting is checked later.
    fn grid_regions_survive(
        &self,
        sides: &[super::ExactSign],
        drawing: &NodedExactChart,
        work: &mut impl Work,
    ) -> Result<bool> {
        // Count degree only at realized (port, polygon) incidences; an
        // unrelated polygon owns no storage at this port.
        work.charge_product_into_error(self.polygons.len(), 1)?;
        let mut last_atom = vec![None; self.polygons.len()];
        let mut incidences = Vec::new();
        work.charge_product_into_error(self.rings.len(), 2)?;
        let mut drawn_area = vec![ExactRational::zero(); self.rings.len()];
        for (index, atom) in drawing.atoms.iter().enumerate() {
            work.charge_into_error(1)?;
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let super::SourceEdgeKind::Ring { polygon, ring, .. } =
                    self.active_edge(owner.source_edge).kind
                else {
                    continue;
                };
                let polygon = polygon.0 as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "active ring owners name polygons in the enrolled inventory"
                )]
                let seen = &mut last_atom[polygon];
                if seen.replace(index) == Some(index) {
                    return Ok(false);
                }
                let [a, b] = atom.ports;
                work.charge_into_error(2)?;
                incidences.extend([(a, polygon), (b, polygon)]);
                let (a, b) = if owner.reversed == self.grid_boundary_reversed(owner.source_edge) {
                    (a, b)
                } else {
                    (b, a)
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the source owner names a ring in the active winding column"
                )]
                let area = &mut drawn_area[ring.0 as usize];
                *area = area.try_add_with_work(
                    &chart_grid_cross(&drawing.port(a).point, &drawing.port(b).point, work)?,
                    work,
                )?;
            }
        }
        ordering::try_sort_by_with_work(&mut incidences, work, |a, b, _| Ok(a.cmp(b)))?;
        work.charge_product_into_error(incidences.len(), 1)?;
        Ok(incidences
            .chunk_by(|a, b| a == b)
            .all(|pair| pair.len() == 2)
            && sides
                .iter()
                .zip(&drawn_area)
                .all(|(side, drawn)| *side == drawn.sign()))
    }

    /// Certify direct closed-strip words anchored at original marks.
    /// A shared link must be bounded by the same two original marks on all
    /// of its straight carriers. Exact inverse eligibility can add point
    /// participants. An inverse-only shared link separately needs axis
    /// confinement on every participating source.
    /// Adjacent authored clocks may coalesce. With fields, the two stored
    /// endpoints of a collapsed edge remain separate records. Competing
    /// generated clocks are ranked independently of the drawing.
    #[cfg(test)]
    pub(in crate::geometry::topology) fn direct_grid_anchored_words(
        &self,
        size: (f64, f64),
        origin: (f64, f64),
        axes: crate::geometry::CoordinateAxes,
        work: &mut impl Work,
    ) -> Result<Option<NodedExactChart>> {
        Ok(self
            .find_grid_anchored_words(size, origin, axes, false, None, |_, _| Ok(Some(())), work)?
            .map(|(chart, ())| chart))
    }

    pub(in crate::geometry::topology) fn find_grid_anchored_words<T, W: Work>(
        &self,
        size: (f64, f64),
        origin: (f64, f64),
        axes: crate::geometry::CoordinateAxes,
        alternate: bool,
        located_pins: Option<&mut Vec<LocatedGridPin>>,
        certify: impl FnMut(&NodedExactChart, &mut W) -> Result<Option<T>>,
        work: &mut W,
    ) -> Result<Option<(NodedExactChart, T)>> {
        self.find_grid_words_in_cut(
            size,
            origin,
            axes,
            alternate.then_some(&ExactRational::zero()),
            located_pins,
            certify,
            work,
        )
    }

    /// Strictly separated latitude envelopes of whole logical rows. Only
    /// ordinary bounded, nonpolar areas admit a latitude envelope. Winding
    /// line carriers have no areal interior restriction.
    pub(in crate::geometry::topology) fn grid_row_slabs(
        &self,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Option<Vec<GridRowSlab>>> {
        if self.row_count < 2
            || self.has_projected_grid_components()
            || self.retained_grid_edges.is_some()
        {
            return Ok(None);
        }
        let pole = self.frame.chart_pole_latitude(ChartPole::North);
        for polygon in &self.polygons {
            work.charge_into_error(1)?;
            if polygon.is_full() {
                return Ok(None);
            }
        }
        for ring in &self.rings {
            work.charge_into_error(1)?;
            if ring.summary.chart_turn != 0 || ring.interior.is_some() {
                return Ok(None);
            }
        }
        work.charge_product_into_error(self.row_count, 2)?;
        let mut bounds = vec![[f64::INFINITY, f64::NEG_INFINITY]; self.row_count];
        #[expect(
            clippy::indexing_slicing,
            reason = "edge and point rows share the source inventory's row domain"
        )]
        let mut include = |row: usize, p: Point, work: &mut _| -> Result<bool> {
            let snapped = grid.axis_literal_with_work(1, &ExactRational::from_f64(p.y), work)?;
            if snapped.abs() >= pole || p.y.abs() >= pole {
                return Ok(false);
            }
            let [lo, hi] = &mut bounds[row];
            *lo = lo.min(p.y).min(snapped);
            *hi = hi.max(p.y).max(snapped);
            Ok(true)
        };
        for edge in &self.edges {
            work.charge_into_error(1)?;
            for p in self.source_edge_points(edge.id) {
                if !include(edge.row.0 as usize, p, work)? {
                    return Ok(None);
                }
            }
        }
        for point in &self.source_catalog.points {
            work.charge_into_error(1)?;
            if !include(point.row, point.point, work)? {
                return Ok(None);
            }
        }
        let mut ordered = bounds
            .into_iter()
            .enumerate()
            .filter(|(_, [lo, hi])| lo <= hi)
            .collect::<Vec<_>>();
        ordering::try_sort_by_with_work(&mut ordered, work, |a, b, _| {
            Ok(a.1[0].total_cmp(&b.1[0]))
        })?;
        let mut slabs: Vec<GridRowSlab> = Vec::new();
        for (row, [lo, hi]) in ordered {
            work.charge_into_error(1)?;
            if let Some(GridRowSlab {
                latitude: [_, top],
                rows,
            }) = slabs.last_mut()
                && lo <= *top
            {
                *top = top.max(hi);
                rows.push(row);
            } else {
                slabs.push(GridRowSlab {
                    latitude: [lo, hi],
                    rows: vec![row],
                });
            }
        }
        Ok((slabs.len() > 1).then_some(slabs))
    }

    /// The signed member verifier needs either zero winding, an original
    /// bounded pole, or an explicit occupied side of one complete turn.
    fn admits_grid_winding(ring: &super::ExactSourceRing) -> bool {
        ring.summary.chart_turn == 0
            || (matches!(ring.summary.chart_turn, -1 | 1)
                && (ring.interior.is_some() || ring.summary.bounded_pole().is_some()))
    }

    /// The unchanged-grid certificate admits only original signed carriers
    /// and real contacts already on the lattice. A two-incidence codec
    /// seam may be omitted later only by directed interval continuation.
    pub(in crate::geometry::topology) fn aligned_grid_chart(
        &self,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Option<(NodedExactChart, Vec<bool>)>> {
        if self.has_projected_grid_components() || self.retained_grid_edges.is_some() {
            return Ok(None);
        }
        let half = self.frame.longitude().half_period();
        let period = self.frame.longitude().period();
        let pole = self.frame.chart_pole_latitude(ChartPole::North);
        for ring in &self.rings {
            work.charge_into_error(1)?;
            // A nonpolar single turn may use this exact original drawing.
            // Implicit winding sides must select a known pole; the native
            // member proof selects each bounded or periodic interior.
            if !Self::admits_grid_winding(ring) {
                return Ok(None);
            }
        }
        let aligned = |axis, rational: &ExactRational, work: &mut _| {
            rational.try_eq_with_work(
                &ExactRational::from_f64(grid.axis_literal_with_work(axis, rational, work)?),
                work,
            )
        };
        let endpoint = |p: Point, work: &mut _| -> Result<bool> {
            let xy = source_chart_point(self.frame, p);
            Ok(p.y.abs() < pole && aligned(0, &xy.x, work)? && aligned(1, &xy.y, work)?)
        };
        for edge in &self.edges {
            work.charge_into_error(1)?;
            let [a, b] = self.source_edge_points(edge.id);
            let local = super::local_longitude_edge(self.frame, a.x, edge.retained_longitude());
            let delta = ExactRational::from_dyadic(local.delta_x(period)?);
            if !delta
                .try_cmp_with_work(&ExactRational::from_f64(-half), work)?
                .is_gt()
                || !delta
                    .try_cmp_with_work(&ExactRational::from_f64(half), work)?
                    .is_lt()
                || !endpoint(a, work)?
                || !endpoint(b, work)?
            {
                return Ok(None);
            }
        }
        for point in &self.source_catalog.points {
            work.charge_into_error(1)?;
            if !endpoint(point.point, work)? {
                return Ok(None);
            }
        }
        let chart = ChartNoder {
            frame: self.frame,
            pieces: &self.pieces,
            source: self,
        }
        .node_with_work(&mut ProofNodingGrowth, work)?;
        let synthetic = signed_grid_codec_joins(&chart, work)?;
        for (node, &omit) in chart.nodes.iter().zip(&synthetic) {
            work.charge_into_error(1)?;
            if !omit
                && !match &node.key {
                    ExactQuotientKey::Coordinate(point) => {
                        aligned(0, &point.x, work)? && aligned(1, &point.y, work)?
                    },
                    ExactQuotientKey::Seam(y) => {
                        periodic_seam_literals(grid, self.frame, work)? && aligned(1, y, work)?
                    },
                    ExactQuotientKey::NorthPole | ExactQuotientKey::SouthPole => false,
                }
            {
                return Ok(None);
            }
        }
        Ok(Some((chart, synthetic)))
    }

    /// A surviving, unprojected shell with nonzero axis-confined links
    /// cannot route around a required pole. For each original affine edge,
    /// monotone quantization traps every legal visit on the same axis,
    /// between the same pins. The admitted principal span has no alternate
    /// branch. Thus an occupied shell certified on this word occupies the
    /// same side and has the same closure in every eligible word.
    fn grid_forced_pole_rows(
        &self,
        words: &[Vec<ChartGridStation>],
        pole: ChartPole,
        work: &mut impl Work,
    ) -> Result<Vec<super::SourceRowId>> {
        if self.has_projected_grid_components() || self.retained_grid_edges.is_some() {
            return Ok(Vec::new());
        }
        let y = self.frame.chart_pole_latitude(pole);
        let mut rows = Vec::new();
        for polygon in &self.polygons {
            work.charge_into_error(1)?;
            let [ring] = self.polygon_rings(polygon) else {
                continue;
            };
            if ring.hole || ring.summary.chart_turn != 0 {
                continue;
            }
            let mut fixed = true;
            let mut meridian = false;
            for source in ring.source_edges.clone() {
                work.charge_into_error(1)?;
                let [a, b] = grid_word_pins(candidate_word(words, SourceEdgeId(source as u32)));
                let Some(axis) = forced_grid_axis([a, b]) else {
                    fixed = false;
                    break;
                };
                meridian |= axis == ForcedGridAxis::Vertical
                    && (same_topological_coordinate(a.y, y) || same_topological_coordinate(b.y, y));
                // Equal pins can retire the original occurrence, so
                // abstain even when that partial word looks axis-aligned.
                if crate::geometry::same_point(a, b) {
                    fixed = false;
                    break;
                }
            }
            if fixed && meridian {
                work.charge_into_error(1)?;
                rows.push(polygon.row);
            }
        }
        ordering::try_sort_with_work(&mut rows, work)?;
        work.charge_product_into_error(rows.len(), 1)?;
        rows.dedup();
        Ok(rows)
    }

    /// Original incidence in the same edge-free strip as the anchored
    /// polar word. The producer has already checked each retained lift.
    pub(in crate::geometry::topology) fn grid_polar_original(
        &self,
        west: &ExactRational,
        work: &mut impl Work,
    ) -> Result<NodedExactChart> {
        if west.try_eq_with_work(
            &ExactRational::from_f64(-self.frame.longitude().half_period()),
            work,
        )? {
            return ChartNoder {
                frame: self.frame,
                pieces: &self.pieces,
                source: self,
            }
            .node_with_work(&mut ProofNodingGrowth, work);
        }
        // Use the original endpoints, not the signed codec subdivisions.
        // This is the same lift used by the anchored construction; clocks
        // and authored pole gauges continue to belong to their sources.
        let mut words = Vec::new();
        for edge in &self.edges {
            work.charge_into_error(1)?;
            let [a, b] = self.chart_grid_edge_points(edge.id);
            words.push(vec![
                ChartGridStation {
                    point: a,
                    clock: ExactRational::zero(),
                },
                ChartGridStation {
                    point: b,
                    clock: ExactRational::one(),
                },
            ]);
        }
        let mut roots = Vec::new();
        for root in &self.source_catalog.points {
            work.charge_into_error(1)?;
            roots.push(root.point);
        }
        self.node_grid_words_with_chart(
            &words,
            &roots,
            |point, work| self.lifted_grid_chart_point(point, west, work),
            work,
        )
    }

    /// Try a topology consumer on each locally sound drawing. A declined
    /// candidate retains sibling cursors; an error aborts the operation.
    /// The periodic cut fixes a continuous lift for direct and repaired words.
    pub(in crate::geometry::topology) fn find_grid_words_in_cut<T, W: Work>(
        &self,
        size: (f64, f64),
        origin: (f64, f64),
        axes: crate::geometry::CoordinateAxes,
        west: Option<&ExactRational>,
        mut located_pins: Option<&mut Vec<LocatedGridPin>>,
        mut certify: impl FnMut(&NodedExactChart, &mut W) -> Result<Option<T>>,
        work: &mut W,
    ) -> Result<Option<(NodedExactChart, T)>> {
        use super::PolarGridStation;

        let alternate = west.is_some();
        // The ordinary proof uses native coordinates without rescaling.
        // The cut and signed sheets use the same native angular frame.
        let half = self.frame.longitude().half_period();
        let pole = self.frame.chart_pole_latitude(ChartPole::North);
        if alternate && self.polygons.is_empty() && self.pieces.len() <= self.edges.len() {
            return Ok(None);
        }
        let count = self.edges.len();
        if !alternate && self.pieces.len() != count {
            return Ok(None);
        }
        let has_regions = !self.polygons.is_empty();
        if has_regions {
            for polygon in &self.polygons {
                work.charge_product_into_error(polygon.rings.len(), 1)?;
                if !self
                    .polygon_rings(polygon)
                    .iter()
                    .enumerate()
                    .all(|(i, ring)| {
                        ring.hole == (i != 0)
                            && (!alternate || ring.summary.chart_turn == 0)
                            && ring.source_edges.len() >= 3
                    })
                {
                    return Ok(None);
                }
            }
        }
        // Pole authority belongs to the authored carrier, not to the
        // operation's mixture of dimensions. Bounded single-ring sectors
        // and standalone meridians keep their existing proofs.
        let standalone_meridian = !alternate && !has_regions && self.edges.len() == 1;
        let mut has_pole = false;
        let mut polar_line = None;
        let inside = |p: Point| {
            p.y.abs() <= pole
                && if alternate {
                    p.x.abs() <= half
                } else {
                    p.x.abs() < half
                }
        };
        let exact = |p, work: &mut _| {
            west.map_or_else(
                || Ok(source_chart_point(self.frame, p)),
                |west| self.lifted_grid_chart_point(p, west, work),
            )
        };
        let edge_kind = |source: usize| self.active_edge(SourceEdgeId(source as u32)).kind;
        let grid = PlanarGrid::new(size, origin);
        // In this lift both signed aliases have one physical coordinate.
        // Keep the authored spelling until both inverse literals are proved.
        let canonical_seam = |p: Point| {
            if same_topological_coordinate(p.x, half) {
                Point::new_raw_xy(-half, p.y)
            } else {
                p
            }
        };
        work.charge_product_into_error(count, 5)?;
        let mut carriers = Vec::with_capacity(count);
        let mut points = Vec::with_capacity(count);
        let mut events =
            Vec::with_capacity(count.checked_mul(2).ok_or(ResourceError::SizeOverflow)?);
        let mut words = std::iter::repeat_with(Vec::new)
            .take(count)
            .collect::<Vec<_>>();
        // In a periodic lift, each endpoint below the cut shifts one
        // period. Its endpoint shift difference must equal the retained
        // directed displacement of the source edge.
        work.charge_product_into_error(self.polygons.len(), 2)?;
        let mut regions = std::iter::repeat_with(GridRegionExtent::default)
            .take(self.polygons.len())
            .collect::<Vec<_>>();
        for (source, edge) in self.edges.iter().enumerate() {
            let original = self.chart_grid_edge_points(edge.id);
            let [a, b] = original;
            let polygon = match edge.kind {
                super::SourceEdgeKind::Ring { polygon, .. } => Some(polygon.0 as usize),
                super::SourceEdgeKind::Line { .. } => None,
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "this edge's polygon ID belongs to the same inventory that sized the extent rows"
            )]
            let mut extent = polygon.map(|id| (&self.polygons[id], &mut regions[id]));
            let principal_source_too_wide = if alternate {
                false
            } else {
                let rounded = (a.x - b.x).abs();
                if same_topological_coordinate(rounded, half) {
                    let [lo, hi] = [a.x.min(b.x), a.x.max(b.x)].map(ExactRational::from_f64);
                    hi.try_subtract_with_work(&lo, work)?
                        .try_cmp_with_work(&ExactRational::from_f64(half), work)?
                        .is_ge()
                } else {
                    rounded > half
                }
            };
            if !inside(a)
                || !inside(b)
                || (polygon.is_some() && crate::geometry::same_point(a, b))
                || principal_source_too_wide
                || (alternate
                    && polygon.is_none()
                    && (self.frame.is_literal_seam(a.x) != self.frame.is_literal_seam(b.x)))
            {
                return Ok(None);
            }
            for (end, point) in [(false, a), (true, b)] {
                if let Some(pole) = self.frame.chart_pole_at(point.y) {
                    if let Some((polygon, extent)) = &mut extent {
                        if polygon.rings.len() != 1 {
                            return Ok(None);
                        }
                        extent.visit_pole(pole);
                    } else if forced_grid_axis([a, b]) != Some(ForcedGridAxis::Vertical) {
                        return Ok(None);
                    } else if !standalone_meridian {
                        if !has_regions
                            || self.frame.is_pole_latitude(a.y) && self.frame.is_pole_latitude(b.y)
                            || polar_line.is_some()
                        {
                            return Ok(None);
                        }
                        polar_line = Some((pole, super::PolarLineStation {
                            source: edge.id,
                            end,
                            kind: PolarLineStationKind::Authored,
                        }));
                    }
                }
            }
            if let Some(west) = west {
                let shift = |p: Point, work: &mut W| {
                    grid_x_needs_lift(canonical_seam(p).x, west, work).map(i64::from)
                };
                if [a, b]
                    .into_iter()
                    .try_fold(false, |at_cut, p| -> Result<bool> {
                        Ok(at_cut || ExactRational::from_f64(p.x).try_eq_with_work(west, work)?)
                    })?
                    // Each endpoint shifts either zero or one period.
                    || shift(b, work)?.wrapping_sub(shift(a, work)?)
                        != edge.retained_longitude().periods()
                {
                    return Ok(None);
                }
            }
            carriers.push(crate::geometry::Segment {
                start: a.into(),
                end: b.into(),
            });
            let endpoints = [exact(a, work)?, exact(b, work)?];
            for ((p, original), clock) in original
                .into_iter()
                .zip(&endpoints)
                .zip([ExactRational::zero(), ExactRational::one()])
            {
                let site = constructive::snap_point_to_grid_with_work(p, size, origin, work)?;
                if !inside(site) {
                    return Ok(None);
                }
                let site_pole = self.frame.chart_pole_at(site.y);
                if site_pole != self.frame.chart_pole_at(p.y) {
                    let Some(approached) = site_pole else {
                        return Ok(None);
                    };
                    if !has_regions
                        || polygon.is_some()
                        || polar_line.is_some()
                        || p.y.abs() >= pole
                        || !same_topological_coordinate(a.x, b.x)
                        || (alternate && !same_topological_coordinate(site.x, p.x))
                        || same_topological_coordinate(a.y, b.y)
                    {
                        return Ok(None);
                    }
                    polar_line = Some((approached, super::PolarLineStation {
                        source: edge.id,
                        end: clock.is_one(),
                        kind: PolarLineStationKind::Approached(site.xy()),
                    }));
                }
                has_pole |= site_pole.is_some();
                let site = if let Some(west) = west {
                    if self.frame.is_literal_seam(p.x) {
                        if !same_topological_coordinate(site.x, p.x)
                            || !periodic_seam_literals(grid, self.frame, work)?
                        {
                            return Ok(None);
                        }
                        canonical_seam(site)
                    } else {
                        if self.frame.is_literal_seam(site.x)
                            || grid_x_needs_lift(site.x, west, work)?
                                != grid_x_needs_lift(p.x, west, work)?
                        {
                            return Ok(None);
                        }
                        site
                    }
                } else {
                    site
                };
                if let Some((_, extent)) = &mut extent {
                    let drawn = exact(site, work)?;
                    extent.include(&original.x, &drawn.x, work)?;
                }
                events.push(ChartGridEvent {
                    original: original.try_clone_with_work(work)?,
                    site,
                    line: Some((source, clock)),
                });
            }
            points.push(endpoints);
        }
        let mut forced_polar_wire = None;
        if let Some((_, line)) = polar_line
            && let PolarLineStationKind::Approached(site) = line.kind
        {
            let [a, b] = self.chart_grid_edge_points(line.source);
            let base = if line.end { a } else { b };
            if !same_topological_coordinate(base.x, site.x) {
                // A moved longitude needs a complete independently confined rim.
                let ([ring], [source_line]) = (self.rings.as_slice(), self.lines.as_slice()) else {
                    return Ok(None);
                };
                if alternate
                    || self.polygons.len() != 1
                    || source_line.source_edges.len() != 1
                    || !self.source_catalog.points.is_empty()
                {
                    return Ok(None);
                }
                let base_site =
                    constructive::snap_point_to_grid_with_work(base, size, origin, work)?;
                if !same_topological_coordinate(base_site.x, site.x) || base_site.y.abs() >= pole {
                    return Ok(None);
                }
                let mut rim = None;
                for (index, endpoints) in ring
                    .source_edges
                    .clone()
                    .zip(chart_ring_edges(&points, ring))
                {
                    work.charge_into_error(1)?;
                    let id = SourceEdgeId(index as u32);
                    let [p, q] = self.chart_grid_edge_points(id);
                    if same_topological_coordinate(p.x, site.x)
                        && same_topological_coordinate(q.x, site.x)
                        && (same_topological_coordinate(p.y, site.y)
                            || same_topological_coordinate(q.y, site.y))
                        && base_site.y > p.y.min(q.y)
                        && base_site.y < p.y.max(q.y)
                        && rim.replace((index, endpoints)).is_some()
                    {
                        return Ok(None);
                    }
                }
                let Some((rim, [u, v])) = rim else {
                    return Ok(None);
                };
                let latitude = ExactRational::from_f64(base_site.y);
                let clock = latitude
                    .try_subtract_with_work(&u.y, work)?
                    .try_quotient_with_work(&v.y.try_subtract_with_work(&u.y, work)?, work)?;
                let original = super::interpolate_exact_segment_with_work(u, v, &clock, work)?;
                work.charge_into_error(1)?;
                events.push(ChartGridEvent {
                    original,
                    site: base_site,
                    line: Some((rim, clock)),
                });
                forced_polar_wire = Some(super::ForcedWireInterval {
                    source: line.source,
                    range: ExactSourceRange {
                        start: ExactRational::zero(),
                        end: ExactRational::one(),
                    },
                });
            }
        }
        let half_bound = ExactRational::from_f64(half);
        for extent in &regions {
            work.charge_into_error(1)?;
            if !alternate || (extent.poles != 0 && self.polygons.len() > 1) {
                for [lo, hi] in extent.longitudes.iter().flatten() {
                    work.charge_into_error(1)?;
                    if !hi
                        .try_subtract_with_work(lo, work)?
                        .try_cmp_with_work(&half_bound, work)?
                        .is_lt()
                    {
                        return Ok(None);
                    }
                }
            }
        }
        let carriers_by_source = || self.edges.iter().zip(&points).enumerate();
        for (left, (left_edge, [a, b])) in carriers_by_source() {
            for (right, (right_edge, [c, d])) in carriers_by_source().skip(left.wrapping_add(1)) {
                work.charge_into_error(1)?;
                let mut outside = false;
                super::exact_segment_contacts([a, b], [c, d], work, |contact, t, u, work| {
                    if let (
                        super::SourceEdgeKind::Ring { polygon: first, .. },
                        super::SourceEdgeKind::Ring {
                            polygon: second, ..
                        },
                    ) = (left_edge.kind, right_edge.kind)
                        && first == second
                        && !self.grid_ordered_ring_contact(left, right, &t, &u)
                    {
                        outside = true;
                        return Ok(());
                    }
                    let point = match &contact {
                        super::ContactPoint::Endpoint(p) => *p,
                        super::ContactPoint::Constructed(p) => p,
                    };
                    let site = if let Some(west) = west {
                        let Some(site) =
                            wrapped_authored_grid_site(grid, point, west, self.frame, work)?
                        else {
                            outside = true;
                            return Ok(());
                        };
                        site
                    } else {
                        Point::new_raw_xy(
                            grid.axis_literal_with_work(0, &point.x, work)?,
                            grid.axis_literal_with_work(1, &point.y, work)?,
                        )
                    };
                    if !inside(site) {
                        outside = true;
                        return Ok(());
                    }
                    work.charge_into_error(2)?;
                    for (source, clock) in [(left, t), (right, u)] {
                        events.push(ChartGridEvent {
                            original: point.try_clone_with_work(work)?,
                            site,
                            line: Some((source, clock)),
                        });
                    }
                    Ok(())
                })?;
                if outside {
                    return Ok(None);
                }
            }
        }
        let Some(sides) = self.original_grid_region_sides(&points, work)? else {
            return Ok(None);
        };
        let mut polar_contacts = Vec::new();
        if has_pole && self.polygons.len() > 1 {
            // The original bounded sectors must be strictly disjoint in
            // longitude. Drawn envelopes may touch, but only a proved
            // positive common meridian can admit such a touching pair.
            let chart_left = super::chart_left_surface_side(self.frame);
            for (i, (polygon, extent)) in self.polygons.iter().zip(&regions).enumerate() {
                work.charge_into_error(1)?;
                if extent.poles == 0 {
                    continue;
                }
                let ring = self
                    .polygon_rings(polygon)
                    .first()
                    .expect("authored poles belong to a single-ring region");
                if let Some(side) = ring.interior {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "there is one original winding sign per active ring"
                    )]
                    let winding = sides[polygon.rings.start];
                    if (side == chart_left) != (winding == super::ExactSign::Positive) {
                        return Ok(None);
                    }
                }
                let [Some([lo, hi]), Some([drawn_lo, drawn_hi])] = &extent.longitudes else {
                    return Ok(None);
                };
                for (j, other) in regions.iter().take(i).enumerate() {
                    work.charge_into_error(1)?;
                    if extent.poles & other.poles == 0 {
                        continue;
                    }
                    let [Some([a, b]), Some([drawn_a, drawn_b])] = &other.longitudes else {
                        return Ok(None);
                    };
                    if !hi.try_cmp_with_work(a, work)?.is_lt()
                        && !b.try_cmp_with_work(lo, work)?.is_lt()
                    {
                        return Ok(None);
                    }
                    let left = drawn_hi.try_cmp_with_work(drawn_a, work)?;
                    let right = drawn_b.try_cmp_with_work(drawn_lo, work)?;
                    if left.is_gt() && right.is_gt() {
                        return Ok(None);
                    }
                    if left.is_eq() || right.is_eq() {
                        work.charge_into_error(1)?;
                        polar_contacts
                            .push(([i, j], if left.is_eq() { drawn_hi } else { drawn_lo }));
                    }
                }
            }
        }
        // A new terminal gauge can split a representation-only polar
        // closure. Stage that cut in the word, not in the donor events.
        if let Some((
            _,
            super::PolarLineStation {
                kind: PolarLineStationKind::Approached(site),
                ..
            },
        )) = polar_line
        {
            let at = exact(site.point(), work)?;
            for ((edge, [a, b]), word) in self.edges.iter().zip(&points).zip(&mut words) {
                work.charge_into_error(1)?;
                if !matches!(edge.kind, super::SourceEdgeKind::Ring { .. })
                    || !a.y.try_eq_with_work(&at.y, work)?
                    || !b.y.try_eq_with_work(&at.y, work)?
                {
                    continue;
                }
                // This slot has an unchanged authored gauge interval;
                // the split has no physical extent or field authority.
                let [p, q] = self.chart_grid_edge_points(edge.id);
                let d = b.x.try_subtract_with_work(&a.x, work)?;
                if d.is_zero() {
                    continue;
                }
                let t =
                    at.x.try_subtract_with_work(&a.x, work)?
                        .try_quotient_with_work(&d, work)?;
                if !t.is_zero() && !t.is_one() && super::in_unit_interval_with_work(&t, work)? {
                    if constructive::snap_point_to_grid_with_work(p, size, origin, work)?.xy()
                        != p.xy()
                        || constructive::snap_point_to_grid_with_work(q, size, origin, work)?.xy()
                            != q.xy()
                    {
                        return Ok(None);
                    }
                    work.charge_into_error(1)?;
                    word.push(ChartGridStation {
                        point: site.point(),
                        clock: t,
                    });
                }
            }
        }
        let mut polar_station = polar_line.map(|(pole, line)| PolarGridStation {
            pole,
            line: Some(line),
            points: Vec::new(),
            forced_rows: Vec::new(),
        });
        let point_count = self.source_catalog.points.len();
        work.charge_product_into_error(point_count, 2)?;
        let mut marks = Vec::with_capacity(point_count);
        for (index, root) in self.source_catalog.points.iter().enumerate() {
            work.charge_into_error(1)?;
            let raw = root.point;
            if !inside(raw) {
                return Ok(None);
            }
            let site = self.snap_grid_point(index, grid, work)?;
            if !inside(site) {
                return Ok(None);
            }
            let site_pole = self.frame.chart_pole_at(site.y);
            let raw_pole = self.frame.chart_pole_at(raw.y);
            if site_pole != raw_pole {
                let Some(approached) = site_pole else {
                    return Ok(None);
                };
                if (alternate && (polar_line.is_some() || point_count != 1))
                    || !has_regions
                    || raw.y.abs() >= pole
                {
                    return Ok(None);
                }
                work.charge_into_error(1)?;
                let station = polar_station.get_or_insert_with(|| PolarGridStation {
                    pole: approached,
                    line: None,
                    points: Vec::new(),
                    forced_rows: Vec::new(),
                });
                if station.pole != approached
                    || station
                        .line
                        .is_some_and(|line| matches!(line.kind, PolarLineStationKind::Authored))
                {
                    return Ok(None);
                }
                station.points.push(index);
            }
            let mut requires_original_rim = false;
            if let Some(west) = west {
                if ExactRational::from_f64(raw.x).try_eq_with_work(west, work)?
                    || ExactRational::from_f64(site.x).try_eq_with_work(west, work)?
                    || grid_x_needs_lift(raw.x, west, work)?
                        != grid_x_needs_lift(site.x, west, work)?
                {
                    return Ok(None);
                }
                if self.frame.is_literal_seam(site.x) {
                    let other = Point::new_raw_xy(-site.x, site.y);
                    let check =
                        constructive::snap_point_to_grid_with_work(other, size, origin, work)?;
                    if !crate::geometry::same_point(check, other) {
                        if !same_topological_coordinate(raw.x, -half)
                            || !same_topological_coordinate(site.x, -half)
                            || !has_regions
                        {
                            return Ok(None);
                        }
                        requires_original_rim = true;
                    }
                } else if self.frame.is_literal_seam(raw.x) {
                    // The stored point owns this literal, not the unused
                    // codec cut. Require an independently established rim
                    // occurrence in this lift before using it as a pin.
                    requires_original_rim = true;
                }
            }
            // The alternative strip has one interior seam coordinate. The
            // root itself keeps its original signed spelling in the catalog.
            let site = if alternate {
                canonical_seam(site)
            } else {
                site
            };
            let original = exact(raw, work)?;
            // An isolated pole record votes at the physical node. Its
            // longitude is not a station on an incident carrier or gauge.
            has_pole |= site_pole.is_some();
            let mut original_rim_incidence = false;
            if raw_pole.is_none() {
                for (source, (edge, [a, b])) in self.edges.iter().zip(&points).enumerate() {
                    work.charge_into_error(1)?;
                    if super::point_on_exact_segment_with_work(&original, a, b, work)? {
                        original_rim_incidence |= requires_original_rim
                            && matches!(edge.kind, super::SourceEdgeKind::Ring { .. });
                        work.charge_into_error(1)?;
                        let clock =
                            super::parameter_on_exact_segment_with_work(&original, a, b, work)?;
                        events.push(ChartGridEvent {
                            original: original.try_clone_with_work(work)?,
                            site,
                            line: Some((source, clock)),
                        });
                    }
                }
            }
            // A true rim incidence is staged once in this common lift;
            // the two adjacent short links both read back through the
            // stored point's literal. A cut fragment or a snapped-only
            // association cannot supply the original clock here.
            if requires_original_rim && !original_rim_incidence {
                return Ok(None);
            }
            marks.push(site);
            events.push(ChartGridEvent {
                original,
                site,
                line: None,
            });
        }
        ordering::try_sort_by_with_work(&mut events, work, |a, b, work| {
            // Native point identity equates both encodings of zero. Line
            // incidences sort before standalone point markers at the site.
            let index =
                |e: &ChartGridEvent| e.line.as_ref().map_or(usize::MAX, |(source, _)| *source);
            let order = (a.site.x, a.site.y)
                .partial_cmp(&(b.site.x, b.site.y))
                .expect("finite literals")
                .then(index(a).cmp(&index(b)));
            if let (Some((_, a)), Some((_, b))) = (&a.line, &b.line)
                && order.is_eq()
            {
                a.try_cmp_with_work(b, work)
            } else {
                Ok(order)
            }
        })?;
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        work.charge_product_into_error(events.len(), 1)?;
        let mut ports = 0_usize;
        let mut inverse_only = Vec::new();
        let mut has_coalesced_events = false;
        let mut field_choices = ChartGridFieldChoices::default();
        let mut rim_pins_on_wire = Vec::new();
        for group in events.chunk_by(|a, b| crate::geometry::same_point(a.site, b.site)) {
            let [mark, ..] = group else {
                continue;
            };
            // Each group accounts for at most one of the admitted event rows.
            ports = ports.wrapping_add(1);
            // In the common cut both original seam approaches meet at
            // +half, even when a stored site moves off that meridian.
            let seam_anchor = alternate
                && mark.line.is_some()
                && (self.frame.is_literal_seam(mark.site.x)
                    || mark.original.x.try_eq_with_work(&half_bound, work)?);
            // Only a known original zero-dimensional station can locate
            // strict host recovery. A generated crossing, rim incidence,
            // or coalesced image needs its own authority.
            let mut strict_host_pin = has_regions && !has_pole && located_pins.is_some();
            let mut wire_pin = mark.line.as_ref().map(|(source, _)| *source);
            // A scalar at a mandatory line crossing's image does not give
            // either line its original clock, even on the signed seam.
            let mut distinct_scalar = false;
            let mut backing_pair = false;
            let mut coalesced = false;
            for event in group {
                work.charge_into_error(1)?;
                if let Some((source, clock)) = &event.line {
                    strict_host_pin &=
                        matches!(edge_kind(*source), super::SourceEdgeKind::Line { .. })
                            && (clock.is_zero() || clock.is_one());
                }
                if event.line.as_ref().map(|(source, _)| *source) != wire_pin {
                    wire_pin = None;
                }
                if !seam_anchor && event.line.is_none() {
                    continue;
                }
                if !mark
                    .original
                    .compare_lex_with_work(&event.original, work)?
                    .is_eq()
                {
                    if event.line.is_none() {
                        distinct_scalar |= seam_anchor;
                        continue;
                    }
                    // Distinct carrier contacts still need their own proof.
                    if seam_anchor {
                        return Ok(None);
                    }
                    coalesced = true;
                    strict_host_pin = false;
                    break;
                }
                if seam_anchor
                    && !backing_pair
                    && !has_regions
                    && !has_pole
                    && let (Some((left, t)), Some((right, u))) = (&mark.line, &event.line)
                {
                    backing_pair |=
                        left != right && !t.is_zero() && !t.is_one() && !u.is_zero() && !u.is_one();
                }
            }
            // Sorted groups store the carrier occurrences before scalar marks.
            if distinct_scalar && !backing_pair {
                return Ok(None);
            }
            // A moved seam event need not sort first at a coincident
            // image. Do not let an unrelated first event make its original
            // incidence check depend on the traversal or owner order.
            if alternate && coalesced {
                for event in group {
                    work.charge_into_error(1)?;
                    if event.original.x.try_eq_with_work(&half_bound, work)? {
                        return Ok(None);
                    }
                }
            }
            has_coalesced_events |= coalesced;
            let mut site_fields = Vec::new();
            let mut pending = group.iter().peekable();
            let candidates = self
                .edges
                .iter()
                .zip(&points)
                .zip(&carriers)
                .zip(&mut words);
            for (source, (((edge, points), &carrier), word)) in candidates.enumerate() {
                work.charge_into_error(1)?;
                let Some(event) = pending.next_if(|event| {
                    event
                        .line
                        .as_ref()
                        .is_some_and(|(owner, _)| *owner == source)
                }) else {
                    if self.frame.is_pole_latitude(mark.site.y) {
                        continue;
                    }
                    let visit = if let Some(west) = west {
                        if self.frame.is_literal_seam(mark.site.x) {
                            // An authored seam event on one carrier need
                            // not occur on every other boundary edge. On
                            // both signed sheets prove absence before
                            // skipping an unrelated carrier. Inverse-only
                            // seam participation remains unresolved.
                            for x in [-half, half] {
                                let alias = Point::new_raw_xy(x, mark.site.y);
                                if !matches!(
                                    wrapped_grid_clock(
                                        grid, points, alias, west, self.frame, work
                                    )?,
                                    WrappedGridClock::Absent
                                ) {
                                    return Ok(None);
                                }
                            }
                            None
                        } else {
                            match wrapped_grid_clock(
                                grid, points, mark.site, west, self.frame, work,
                            )? {
                                WrappedGridClock::Absent => None,
                                WrappedGridClock::Witness { .. } if seam_anchor => return Ok(None),
                                WrappedGridClock::Witness { clock, bounds } => {
                                    Some((clock, bounds))
                                },
                                WrappedGridClock::SeamOnly => return Ok(None),
                            }
                        }
                    } else {
                        match grid.literal_interval_with_work(
                            carrier,
                            [&zero, &one],
                            mark.site.into(),
                            work,
                        )? {
                            Some([lo, hi]) => {
                                let clock = lo.value.try_midpoint_with_work(&hi.value, work)?;
                                Some((clock, [lo.value, hi.value]))
                            },
                            None => None,
                        }
                    };
                    if let Some((clock, bounds)) = visit {
                        if strict_host_pin
                            && matches!(edge.kind, super::SourceEdgeKind::Ring { .. })
                        {
                            let [a, b] = [carrier.start, carrier.end].map(XY::point);
                            let a =
                                constructive::snap_point_to_grid_with_work(a, size, origin, work)?;
                            let b =
                                constructive::snap_point_to_grid_with_work(b, size, origin, work)?;
                            // A fixed axial rim cannot avoid an on-chord
                            // point by adding a subdivision. The lifted cut
                            // changes neither these pins nor their clocks.
                            if !same_topological_coordinate(a.x, b.x)
                                && !same_topological_coordinate(a.y, b.y)
                            {
                                if let Some(pins) = located_pins.as_deref_mut() {
                                    work.charge_into_error(1)?;
                                    pins.push(LocatedGridPin {
                                        source,
                                        bounds,
                                        wire: wire_pin.map(|wire| (wire, mark.site)),
                                    });
                                }
                                if wire_pin.is_none() {
                                    continue;
                                }
                            }
                        }
                        if located_pins.is_some()
                            && has_regions
                            && !has_pole
                            && !coalesced
                            && matches!(edge.kind, super::SourceEdgeKind::Line { .. })
                        {
                            for event in group {
                                work.charge_into_error(1)?;
                                if let Some((rim, clock)) = &event.line
                                    && matches!(edge_kind(*rim), super::SourceEdgeKind::Ring { .. })
                                    && (clock.is_zero() || clock.is_one())
                                {
                                    work.charge_into_error(1)?;
                                    rim_pins_on_wire.push(RimPinOnWire {
                                        rim: *rim,
                                        wire: source,
                                        site: mark.site,
                                    });
                                }
                            }
                        }
                        work.charge_into_error(2)?;
                        inverse_only.push((source, clock.try_clone_with_work(work)?));
                        word.push(ChartGridStation {
                            point: mark.site,
                            clock,
                        });
                    }
                    continue;
                };
                let mut earlier = None;
                let mut stored = false;
                let mut ranked = None;
                let first = event;
                for event in std::iter::once(first).chain(std::iter::from_fn(|| {
                    pending.next_if(|event| {
                        event
                            .line
                            .as_ref()
                            .is_some_and(|(owner, _)| *owner == source)
                    })
                })) {
                    work.charge_into_error(1)?;
                    let (_, clock) = event.line.as_ref().expect("matched line incidence");
                    if let Some(prior) = earlier {
                        if clock.try_eq_with_work(prior, work)? {
                            continue;
                        }
                        if axes != crate::geometry::CoordinateAxes::XY && !stored && !clock.is_one()
                        {
                            let (literal, chosen, score) = if let Some(ranked) = &mut ranked {
                                ranked
                            } else {
                                let literal = exact(event.site, work)?;
                                let score = GridCrossingKey::new(
                                    [&first.original.x, &first.original.y],
                                    [&literal.x, &literal.y],
                                    work,
                                )?;
                                ranked.insert((literal, prior, score))
                            };
                            let candidate = GridCrossingKey::new(
                                [&event.original.x, &event.original.y],
                                [&literal.x, &literal.y],
                                work,
                            )?;
                            if candidate.compare(score, work)?.is_lt() {
                                *chosen = clock;
                                *score = candidate;
                            }
                        }
                    }
                    stored |= clock.is_zero() || clock.is_one();
                    earlier = Some(clock);
                    work.charge_into_error(1)?;
                    word.push(ChartGridStation {
                        point: event.site,
                        clock: clock.try_clone_with_work(work)?,
                    });
                    if coalesced {
                        work.charge_into_error(1)?;
                        inverse_only.push((source, clock.try_clone_with_work(work)?));
                    }
                }
                if let Some((_, chosen, _)) = ranked.filter(|_| !stored) {
                    work.charge_into_error(1)?;
                    site_fields.push((
                        PointKey::new(mark.site),
                        self.grid_donor_edge(edge.id),
                        self.original_grid_range(
                            edge.id,
                            &ExactSourceRange {
                                start: chosen.try_clone_with_work(work)?,
                                end: chosen.try_clone_with_work(work)?,
                            },
                            work,
                        )?
                        .start,
                    ));
                }
            }
            if let Some(projection) = &self.grid_return_projection
                && !projection.cancelled.is_empty()
            {
                self.bind_cancelled_return_fields(
                    &projection.cancelled,
                    mark.site,
                    group,
                    &mut site_fields,
                    work,
                )?;
            }
            field_choices.entries.extend(site_fields);
        }
        if let Some(pins) = located_pins.as_deref()
            && !pins.is_empty()
        {
            if rim_pins_on_wire.is_empty() {
                return Ok(None);
            }
            work.charge_product_into_error(pins.len(), 1)?;
            if pins.iter().any(|pin| pin.wire.is_none()) {
                return Ok(None);
            }
        }
        ordering::try_sort_by_with_work(&mut field_choices.entries, work, |a, b, _| {
            Ok((a.0, a.1.0).cmp(&(b.0, b.1.0)))
        })?;
        let mut links = 0_usize;
        let mut fixed_axial_sources = Vec::new();
        let principal_path = !alternate && !has_pole && !has_regions && self.lines.len() == 1;
        for (edge, word) in self.edges.iter().zip(&mut words) {
            ordering::try_sort_by_with_work(word, work, |a, b, work| {
                a.clock.try_cmp_with_work(&b.clock, work)
            })?;
            let [first, .., last] = word.as_slice() else {
                return Ok(None);
            };
            if !first.clock.is_zero() || !last.clock.is_one() {
                return Ok(None);
            }
            // Equal snapped endpoints force the entire source edge into
            // one literal (both grid axes are monotone). Omit its zero link
            // below, but leave the whole-region certificate to decide whether
            // its original occupied piece and directed side survived.
            let fixed_line = !alternate && !has_pole && !has_regions && count == 1;
            let pins @ [start_pin, end_pin] = [first.point, last.point];
            let fixed_axial_line =
                fixed_line && forced_grid_axis(pins) == Some(ForcedGridAxis::Horizontal);
            let mut fixed_oblique_line = false;
            if fixed_line
                && !fixed_axial_line
                && let [start, end] = word.as_slice()
                && let [carrier] = carriers.as_slice()
                && self.pieces.len() == 1
                && (start_pin.x - end_pin.x).abs() >= half
            {
                // Monotone latitude bounds every original visit and its
                // affine links. Separate stored marks cannot constrain the
                // choice between a literal subdivision and the native chord.
                let [lo, hi] = [start_pin.y.min(end_pin.y), start_pin.y.max(end_pin.y)];
                work.charge_product_into_error(marks.len(), 1)?;
                if marks.iter().all(|p| p.y < lo || p.y > hi) {
                    fixed_oblique_line = true;
                    let [x_lo, x_hi] = [start_pin.x.min(end_pin.x), start_pin.x.max(end_pin.x)];
                    // No cursor is needed when the next publication is the
                    // opposite pin. Selection can still suppress the link.
                    if grid
                        .axis_neighbor_with_work(0, x_lo, true, work)?
                        .is_some_and(|x| x < x_hi)
                    {
                        let mut cursor = AnchoredGridCursor::new(
                            *carrier,
                            [start, end],
                            start_pin.x > end_pin.x,
                            work,
                        )?;
                        loop {
                            let knot = match cursor.step(grid, work)? {
                                CursorStep::Proposal(knot) => knot,
                                CursorStep::Yield => continue,
                                CursorStep::Drained => break,
                            };
                            if knot.point.x <= x_lo || knot.point.x >= x_hi {
                                continue;
                            }
                            let [start_x, knot_x, end_x] =
                                [start_pin.x, knot.point.x, end_pin.x].map(ExactRational::from_f64);
                            if grid_link_reads_as(
                                self.frame,
                                [&start_x, &knot_x],
                                [start_pin, knot.point],
                                work,
                            )? && grid_link_reads_as(
                                self.frame,
                                [&knot_x, &end_x],
                                [knot.point, end_pin],
                                work,
                            )? {
                                work.charge_into_error(1)?;
                                word.insert(1, knot);
                                ports = ports.wrapping_add(1);
                                break;
                            }
                        }
                    }
                }
            }
            for [a, b] in word.array_windows() {
                work.charge_into_error(1)?;
                let too_wide = if alternate {
                    let a = exact(a.point, work)?.x;
                    let b = exact(b.point, work)?.x;
                    let span = a.try_subtract_with_work(&b, work)?;
                    let bound = ExactRational::from_f64(half);
                    span.try_cmp_with_work(&bound, work)?.is_ge()
                        || span
                            .try_cmp_with_work(&ExactRational::from_f64(-half), work)?
                            .is_le()
                } else {
                    (a.point.x - b.point.x).abs() >= half
                };
                if !a.clock.try_cmp_with_work(&b.clock, work)?.is_lt() {
                    return Ok(None);
                }
                // A fixed native word may be admitted without a public
                // encoding if selection never asks to write its branch.
                if too_wide && !(fixed_axial_line || fixed_oblique_line) {
                    if !principal_path
                        || word.len() != 2
                        || forced_grid_axis(pins) != Some(ForcedGridAxis::Horizontal)
                    {
                        return Ok(None);
                    }
                    work.charge_into_error(1)?;
                    fixed_axial_sources.push(edge.id);
                }
                // Each admitted link has a distinct start slot in the live word columns.
                links =
                    links.wrapping_add(usize::from(!crate::geometry::same_point(a.point, b.point)));
            }
        }
        // Every original source of this path is confined by both endpoint
        // cells to one noncollapsed row or column. Optional visits can
        // only subdivide these supports, not change incidence or make the
        // particular wide interval disappear.
        if !fixed_axial_sources.is_empty() {
            for word in &words {
                work.charge_into_error(1)?;
                let [first, last] = word.as_slice() else {
                    return Ok(None);
                };
                if forced_grid_axis([first.point, last.point]).is_none() {
                    return Ok(None);
                }
            }
        }
        // Dropping a degenerate edge from the drawing leaves its two
        // source ports available to the field owner. Only do so within a
        // surviving original line member; an entirely vanished member
        // cannot leave its ports behind as support or donors.
        for line in &self.lines {
            let mut survives = false;
            #[expect(
                clippy::indexing_slicing,
                reason = "the active line's source range names the word column assembled in active edge order"
            )]
            let line_words = &words[line.source_edges.clone()];
            for word in line_words {
                work.charge_into_error(1)?;
                let [a, b] = grid_word_pins(word);
                survives |= !crate::geometry::same_point(a, b);
            }
            if !survives {
                return Ok(None);
            }
        }
        // Each noncollapsed word link contributes one owner per native
        // subdivision. The same source cannot retrace: both snap axes are
        // monotone along its ordered original stations. Counting owners,
        // not atoms, therefore detects any splitting, even when a contact
        // is at another word's existing port. A remaining shared atom has
        // the same original location at each end on every owner unless an
        // endpoint was added by inverse eligibility alone. The authored
        // endpoints bound an original shared interval; the added points do
        // not establish such an interval.
        // Keep the fast repair only while the native conflict count strictly
        // decreases. Stalled repair is not evidence against other words.
        if has_regions || has_pole || axes == crate::geometry::CoordinateAxes::XY {
            let mut drawing = self.node_grid_words_with_chart(&words, &marks, exact, work)?;
            let audit = audit_grid_chart(&drawing, &words, &inverse_only, ports, links, work)?;
            if let Some(pins) = located_pins.as_deref()
                && !pins.is_empty()
            {
                if !matches!(audit, ChartGridAudit::Shared { .. }) {
                    return Ok(None);
                }
                for pin in pins {
                    work.charge_into_error(1)?;
                    if !reciprocal_grid_chord(&drawing, &words, pin, &rim_pins_on_wire, work)? {
                        return Ok(None);
                    }
                }
            }
            if matches!(audit, ChartGridAudit::Sound) {
                for &(pair, longitude) in &polar_contacts {
                    work.charge_into_error(1)?;
                    if !self.grid_polar_meridian_supported(
                        &drawing, &points, pair, longitude, west, grid, work,
                    )? {
                        return Ok(None);
                    }
                }
                return if !has_regions || self.grid_regions_survive(&sides, &drawing, work)? {
                    if let Some(station) = &mut polar_station {
                        let fixed = match station.line {
                            None => true,
                            Some(line) => {
                                work.charge_into_error(1)?;
                                let source = line.source.0 as usize;
                                let pins = grid_word_pins(candidate_word(&words, line.source));
                                let terminal = matches!(self.active_edge(line.source).kind,
                                super::SourceEdgeKind::Line { line: id } if {
                                    let range = &self.active_line(id).source_edges;
                                    if line.end { source.wrapping_add(1) == range.end } else { source == range.start }
                                });
                                // An authored terminal cannot retire when its original
                                // meridian is trapped between distinct mandatory pins.
                                matches!(line.kind, PolarLineStationKind::Approached(_))
                                    && terminal
                                    && forced_grid_axis(pins) == Some(ForcedGridAxis::Vertical)
                                    && {
                                        let [first, last] = pins;
                                        let terminal = if line.end { last } else { first };
                                        self.frame.chart_pole_at(terminal.y) == Some(station.pole)
                                    }
                            },
                        };
                        if fixed {
                            station.forced_rows =
                                self.grid_forced_pole_rows(&words, station.pole, work)?;
                        }
                        if (station.points.len() > 1
                            || station.line.is_some() && !station.points.is_empty())
                            && station.forced_rows.is_empty()
                        {
                            return Ok(None);
                        }
                    }
                    drawing.grid_field_choices = field_choices;
                    if let Some(receipt) = forced_polar_wire {
                        work.charge_into_error(1)?;
                        drawing.grid_forced_wires.push(receipt);
                    }
                    drawing.grid_polar_station = polar_station;
                    drawing.grid_fixed_axial_sources = fixed_axial_sources;
                    Ok(certify(&drawing, work)?.map(|proof| (drawing, proof)))
                } else {
                    // The current face proof returns no directed conflict
                    // for a contact-sound drawing that loses original area.
                    Ok(None)
                };
            }
            // The bounded pole path certifies direct words only. Ordinary
            // optional cursors do not own changes to that physical fan.
            if has_pole || !fixed_axial_sources.is_empty() {
                return Ok(None);
            }
            let state = ChartGridBranch {
                words,
                inverse_only,
                ports,
                links,
            };
            let carriers = west.map_or(GridCarriers::Principal(&carriers), |west| {
                GridCarriers::Wrapped {
                    points: &points,
                    west,
                }
            });
            let mut pending = RetryFrontier::new();
            self.queue_grid_choices(grid, carriers, state, audit, &mut pending, work)?;
            // The seeded cursors retain source intervals, not the rejected drawing.
            drop(drawing);
            return Ok(self
                .search_grid_words(grid, carriers, &sides, &marks, pending, certify, work)?
                .map(|(mut drawing, proof)| {
                    // Retry inserts stations at original cursor clocks; it never
                    // moves the previously ranked original events between sites.
                    drawing.grid_field_choices = field_choices;
                    (drawing, proof)
                }));
        }
        let mut previous_conflicts = None;
        loop {
            let mut drawing = self.node_grid_words_with_chart(&words, &marks, exact, work)?;
            let (atom, authored, conflicts) =
                match audit_grid_chart(&drawing, &words, &inverse_only, ports, links, work)? {
                    ChartGridAudit::Invalid(_) => return Ok(None),
                    ChartGridAudit::Sound => {
                        drawing.grid_field_choices = field_choices;
                        drawing.grid_fixed_axial_sources = fixed_axial_sources;
                        return Ok(certify(&drawing, work)?.map(|proof| (drawing, proof)));
                    },
                    ChartGridAudit::Shared {
                        atom,
                        authored,
                        conflicts,
                    } => (atom, authored, conflicts),
                };
            // This move separates nonaxial owners. Two authored owners of
            // the conflicted atom certify a run and would have to move together.
            if !fixed_axial_sources.is_empty()
                || previous_conflicts.is_some_and(|prior| conflicts >= prior)
                || authored >= 2
                || has_coalesced_events
            {
                return Ok(None);
            }
            previous_conflicts = Some(conflicts);
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let source = owner.source_edge.0 as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "atom owners identify the candidate's enrolled active source words"
                )]
                let word = &mut words[source];
                if forced_grid_axis(grid_word_pins(word)).is_some() {
                    continue;
                }
                let Some(GridWordLink {
                    stations: [a, b],
                    start,
                }) = grid_owner_link(word, owner, work)?
                else {
                    return Ok(None);
                };
                let knot = if let Some(west) = west {
                    separate_wrapped_grid_link(
                        grid,
                        &points,
                        source,
                        [a, b],
                        owner.reversed,
                        west,
                        self.frame,
                        work,
                    )?
                } else {
                    separate_anchored_grid_link(
                        grid,
                        &carriers,
                        source,
                        [a, b],
                        owner.reversed,
                        work,
                    )?
                };
                let Some(knot) = knot else {
                    return Ok(None);
                };
                // The directed interval contains two adjacent stations in this word.
                work.charge_product_into_error(word.len().wrapping_sub(start), 1)?;
                word.insert(start.wrapping_add(1), knot);
                // An inserted station adds one port and splits exactly one link.
                links = links.wrapping_add(1);
                ports = ports.wrapping_add(1);
            }
        }
    }

    /// Schedule exact inverse cursors for links named by one native conflict.
    /// Candidates with no attributable conflict remain unresolved; this is
    /// constructive search, not a full finite-language incompatibility test.
    fn queue_grid_choices<W: Work>(
        &self,
        grid: PlanarGrid,
        carriers: GridCarriers<'_>,
        branch: ChartGridBranch,
        audit: ChartGridAudit<'_>,
        pending: &mut RetryFrontier<ChartGridChoice>,
        work: &mut W,
    ) -> Result<()> {
        if matches!(audit, ChartGridAudit::Sound) {
            return Ok(());
        }
        let parent = std::rc::Rc::new(branch);
        let mut links = Vec::new();
        let mut append = |owner: &super::ExactSpanOwner, work: &mut W| -> Result<()> {
            let source = owner.source_edge;
            if let Some((window, _)) =
                grid_fragment_link(candidate_word(&parent.words, source), owner, work)?
            {
                work.charge_into_error(1)?;
                links.push((
                    ChartGridLink {
                        source,
                        insertion: window.start.wrapping_add(1),
                    },
                    window.stations,
                ));
            }
            Ok(())
        };
        match audit {
            ChartGridAudit::Sound => return Ok(()),
            ChartGridAudit::Shared { atom, .. } => {
                for owner in &atom.owners {
                    work.charge_into_error(1)?;
                    append(owner, work)?;
                }
            },
            ChartGridAudit::Invalid(drawing) => {
                // A split native fragment names the unplanned contact's
                // neighboring ports. Include the links on all incident
                // carriers, including the unsplit side of a T contact.
                let mut affected = None;
                'find: for atom in &drawing.atoms {
                    work.charge_into_error(1)?;
                    for owner in &atom.owners {
                        work.charge_into_error(1)?;
                        if grid_fragment_link(
                            candidate_word(&parent.words, owner.source_edge),
                            owner,
                            work,
                        )?
                        .is_some_and(|(_, split)| split)
                        {
                            affected = Some(atom.ports);
                            break 'find;
                        }
                    }
                }
                let Some(affected) = affected else {
                    return Ok(());
                };
                for atom in &drawing.atoms {
                    work.charge_into_error(1)?;
                    if atom.ports.iter().any(|port| affected.contains(port)) {
                        for owner in &atom.owners {
                            work.charge_into_error(1)?;
                            append(owner, work)?;
                        }
                    }
                }
            },
        }
        if links.is_empty() {
            return Ok(());
        }
        // Order by physical link then original physical carrier. Authored
        // direction and row permutation do not choose the first alternative.
        let ordered = |a: (f64, f64), b: (f64, f64)| if a <= b { (a, b) } else { (b, a) };
        let key = |(link, stations): &(ChartGridLink, &[ChartGridStation; 2])| {
            let [a, b] = stations.each_ref().map(|station| station.point);
            let [c, d] = self.source_edge_points(link.source);
            (
                ordered((a.x, a.y), (b.x, b.y)),
                ordered((c.x, c.y), (d.x, d.y)),
            )
        };
        ordering::try_sort_by_with_work(&mut links, work, |a, b, _| {
            Ok(key(a).partial_cmp(&key(b)).expect("finite Chart link keys"))
        })?;
        work.charge_product_into_error(links.len(), 1)?;
        // Equal geometry may belong to different original occurrences;
        // deduplicate only exact candidate-local link identity.
        let mut seen = std::collections::BTreeSet::new();
        for (link, [a, b]) in links {
            work.charge_into_error(1)?;
            // Charge a tree height bound before ordered insertion/search.
            let height = seen.len().wrapping_add(1).ilog2().wrapping_add(1);
            work.charge_product_into_error(height as usize, 2)?;
            if !seen.insert((link.source, link.insertion)) {
                continue;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the two carrier models and the candidate words share the source-edge census"
            )]
            let cursor = match carriers {
                GridCarriers::Principal(carriers) => {
                    let reverse = (a.point.x, a.point.y) > (b.point.x, b.point.y);
                    JointGridCursor::Principal(AnchoredGridCursor::new(
                        carriers[link.source.0 as usize],
                        [a, b],
                        reverse,
                        work,
                    )?)
                },
                GridCarriers::Wrapped { points, west } => {
                    let a_site = self.lifted_grid_chart_point(a.point, west, work)?;
                    let b_site = self.lifted_grid_chart_point(b.point, west, work)?;
                    let reversed = a_site.compare_lex_with_work(&b_site, work)?.is_gt();
                    JointGridCursor::Wrapped(WrappedGridCursor::new(
                        grid,
                        &points[link.source.0 as usize],
                        [a, b],
                        reversed,
                        west,
                        self.frame,
                        work,
                    )?)
                },
            };
            pending.push(
                ChartGridChoice {
                    parent: std::rc::Rc::clone(&parent),
                    link,
                    cursor,
                },
                work,
            )?;
        }
        Ok(())
    }

    /// On the exceptional path, alternate one cursor step per retained
    /// choice. A failed child does not drain or overwrite its siblings.
    fn search_grid_words<T, W: Work>(
        &self,
        grid: PlanarGrid,
        carriers: GridCarriers<'_>,
        sides: &[super::ExactSign],
        marks: &[Point],
        mut pending: RetryFrontier<ChartGridChoice>,
        mut certify: impl FnMut(&NodedExactChart, &mut W) -> Result<Option<T>>,
        work: &mut W,
    ) -> Result<Option<(NodedExactChart, T)>> {
        pending.resolve(
            work,
            |choice, work| match (&mut choice.cursor, carriers) {
                (JointGridCursor::Principal(cursor), GridCarriers::Principal(_)) => {
                    cursor.step(grid, work)
                },
                (JointGridCursor::Wrapped(cursor), GridCarriers::Wrapped { west, .. }) => {
                    cursor.step(grid, west, work)
                },
                _ => unreachable!("frontier cursors share the operation cut"),
            },
            |choice| (std::rc::Rc::clone(&choice.parent), choice.link),
            |((parent, link), knot), pending, work| {
                if let GridCarriers::Wrapped { points, west } = carriers {
                    let mut exclusive = true;
                    for (other, edge) in points.iter().enumerate() {
                        work.charge_into_error(1)?;
                        if other != link.source.0 as usize
                            && !matches!(
                                wrapped_grid_clock(grid, edge, knot.point, west, self.frame, work)?,
                                WrappedGridClock::Absent
                            )
                        {
                            exclusive = false;
                            break;
                        }
                    }
                    if !exclusive {
                        return Ok(Review::Decline);
                    }
                }
                work.charge_into_error(1)?;
                let candidate = parent.insert(link, knot, marks, work)?;
                let drawing = self.node_grid_words_with_chart(
                    &candidate.words,
                    marks,
                    |point, work| match carriers {
                        GridCarriers::Principal(_) => Ok(source_chart_point(self.frame, point)),
                        GridCarriers::Wrapped { west, .. } => {
                            self.lifted_grid_chart_point(point, west, work)
                        },
                    },
                    work,
                )?;
                let audit = audit_grid_chart(
                    &drawing,
                    &candidate.words,
                    &candidate.inverse_only,
                    candidate.ports,
                    candidate.links,
                    work,
                )?;
                if matches!(audit, ChartGridAudit::Sound) {
                    if (self.polygons.is_empty()
                        || self.grid_regions_survive(sides, &drawing, work)?)
                        && let Some(proof) = certify(&drawing, work)?
                    {
                        return Ok(Review::Accept((drawing, proof)));
                    }
                    // No directed conflict yet names descendants of a
                    // contact-sound areal decline. Keep siblings live.
                    return Ok(Review::Decline);
                }
                self.queue_grid_choices(grid, carriers, candidate, audit, pending, work)?;
                Ok(Review::Decline)
            },
        )
    }

    /// Route a closed-strip pair from its original contact boundary events.
    pub(in crate::geometry::topology) fn direct_grid_pair(
        &self,
        size: (f64, f64),
        origin: (f64, f64),
        work: &mut impl Work,
    ) -> Result<Option<NodedExactChart>> {
        const fn own_clock(
            [first, second]: &[ExactRational; 2],
            own_first: bool,
        ) -> &ExactRational {
            if own_first { first } else { second }
        }
        if self.frame != GeographicFrame::crs84()
            || self.edges.len() != 2
            || self.pieces.len() != 2
            || self.lines.len() != 2
            || !self.polygons.is_empty()
            || !self.source_catalog.points.is_empty()
        {
            return Ok(None);
        }
        let inside = |p: Point| p.x.abs() < 180.0 && p.y.abs() < 90.0;
        let raw = [0, 1].map(|id| self.source_edge_points(SourceEdgeId(id)));
        let mut pins = raw;
        for edge in &mut pins {
            work.charge_into_error(1)?;
            let [a, b] = *edge;
            if ![a, b].into_iter().all(inside) || (a.x - b.x).abs() >= 180.0 {
                return Ok(None);
            }
            for pin in edge.iter_mut() {
                *pin = constructive::snap_point_to_grid_with_work(*pin, size, origin, work)?;
                if !inside(*pin) {
                    return Ok(None);
                }
            }
            let [a, b] = *edge;
            if (a.x - b.x).abs() >= 180.0 {
                return Ok(None);
            }
        }
        let [[a, b], [c, d]] = raw.map(|edge| edge.map(|p| source_chart_point(self.frame, p)));
        let grid = PlanarGrid::new(size, origin);
        work.charge_into_error(2)?;
        let mut events = Vec::with_capacity(2);
        super::exact_segment_contacts([&a, &b], [&c, &d], work, |contact, t, u, work| {
            let point = match &contact {
                super::ContactPoint::Endpoint(point) => *point,
                super::ContactPoint::Constructed(point) => point,
            };
            let site = Point::new_raw_xy(
                grid.axis_literal_with_work(0, &point.x, work)?,
                grid.axis_literal_with_work(1, &point.y, work)?,
            );
            work.charge_into_error(1)?;
            events.push((site, [t, u]));
            Ok(())
        })?;
        if events.len() > 2 || events.iter().any(|(site, _)| !inside(*site)) {
            return Ok(None);
        }
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        if events.is_empty() {
            // Monotone quantization confines a carrier to the same literal
            // axis as both endpoint images. No optional knot can leave it.
            for axis in [ForcedGridAxis::Horizontal, ForcedGridAxis::Vertical] {
                work.charge_into_error(1)?;
                let horizontal = axis == ForcedGridAxis::Horizontal;
                let along = |p: Point| if horizontal { p.x } else { p.y };
                let across = |p: Point| if horizontal { p.y } else { p.x };
                let [[first, ..], ..] = pins;
                let fixed = across(first);
                if !pins.iter().all(|&pair @ [first, _]| {
                    forced_grid_axis(pair) == Some(axis)
                        && same_topological_coordinate(across(first), fixed)
                }) {
                    continue;
                }
                let [[a, b], [c, d]] = pins.map(|edge| edge.map(along));
                let lo = a.min(b).max(c.min(d));
                let hi = a.max(b).min(c.max(d));
                if lo >= hi {
                    continue;
                }
                for coordinate in [lo, hi] {
                    let site = if horizontal {
                        Point::new_raw_xy(coordinate, fixed)
                    } else {
                        Point::new_raw_xy(fixed, coordinate)
                    };
                    let mut clocks = [ExactRational::zero(), ExactRational::zero()];
                    for ((clock, [start, end]), original) in clocks.iter_mut().zip(pins).zip(raw) {
                        work.charge_into_error(1)?;
                        if crate::geometry::same_point(site, start) {
                            continue;
                        }
                        if crate::geometry::same_point(site, end) {
                            *clock = ExactRational::one();
                            continue;
                        }
                        let [start, end] = original;
                        let carrier = crate::geometry::Segment {
                            start: start.into(),
                            end: end.into(),
                        };
                        let Some([lo, hi]) = grid.literal_interval_with_work(
                            carrier,
                            [&zero, &one],
                            site.into(),
                            work,
                        )?
                        else {
                            return Ok(None);
                        };
                        *clock = lo.value.try_midpoint_with_work(&hi.value, work)?;
                    }
                    work.charge_into_error(1)?;
                    events.push((site, clocks));
                }
                break;
            }
        }
        let [left @ [a, b], right] = pins;
        if events.is_empty()
            && !crate::geometry::same_point(a, b)
            && left
                .into_iter()
                .all(|a| right.into_iter().any(|b| crate::geometry::same_point(a, b)))
        {
            // The two pins must remain common, but they do not prove a
            // shared interior. Try a bounded cursor prefix for each carrier;
            // absence of a certified alternative here is not a negative.
            return self.separate_grid_pair(grid, raw, pins, work);
        }
        // For each member, pair its mandatory pins with the opposite original
        // carrier and that carrier's pins, in original source order.
        let against = || pins.into_iter().zip(raw.into_iter().zip(pins).rev());
        let checked_pins = events.is_empty();
        if checked_pins {
            // Each obligatory endpoint may invite a visit by the other
            // original carrier. A single certified site is a contact, not
            // an interval; several such sites need interval authority.
            for (first, (endpoints, ([start, end], [foreign_start, foreign_end]))) in
                [true, false].into_iter().zip(against())
            {
                let carrier = crate::geometry::Segment {
                    start: start.into(),
                    end: end.into(),
                };
                for (at_end, site) in [false, true].into_iter().zip(endpoints) {
                    work.charge_into_error(1)?;
                    if events
                        .iter()
                        .any(|(known, _)| crate::geometry::same_point(*known, site))
                    {
                        continue;
                    }
                    let Some([lo, hi]) =
                        grid.literal_interval_with_work(carrier, [&zero, &one], site.into(), work)?
                    else {
                        continue;
                    };
                    if !events.is_empty() {
                        return Ok(None);
                    }
                    let own = if at_end {
                        ExactRational::one()
                    } else {
                        ExactRational::zero()
                    };
                    let foreign = if crate::geometry::same_point(site, foreign_start) {
                        ExactRational::zero()
                    } else if crate::geometry::same_point(site, foreign_end) {
                        ExactRational::one()
                    } else {
                        lo.value.try_midpoint_with_work(&hi.value, work)?
                    };
                    work.charge_into_error(1)?;
                    let clocks = if first {
                        [own, foreign]
                    } else {
                        [foreign, own]
                    };
                    events.push((site, clocks));
                }
            }
        }
        let shared = if let [(first, _), (last, _)] = events.as_slice() {
            if crate::geometry::same_point(*first, *last) {
                return Ok(None);
            }
            Some([*first, *last].map(|p| source_chart_point(self.frame, p)))
        } else {
            None
        };
        work.charge_into_error(10)?;
        let mut words = [Vec::new(), Vec::new()];
        let sides = [true, false].into_iter().zip(against());
        for ((first, ([a, b], ([start, end], _))), word) in sides.zip(&mut words) {
            work.charge_into_error(1)?;
            if crate::geometry::same_point(a, b) {
                return Ok(None);
            }
            let carrier = crate::geometry::Segment {
                start: start.into(),
                end: end.into(),
            };
            for (at_end, pin) in [false, true].into_iter().zip([a, b]) {
                work.charge_into_error(1)?;
                let promised = events.iter().any(|(site, clocks)| {
                    crate::geometry::same_point(pin, *site)
                        && if at_end {
                            own_clock(clocks, first).is_one()
                        } else {
                            own_clock(clocks, first).is_zero()
                        }
                });
                if !checked_pins
                    && !promised
                    && grid
                        .literal_interval_with_work(carrier, [&zero, &one], pin.into(), work)?
                        .is_some()
                {
                    return Ok(None);
                }
            }
            *word = Vec::with_capacity(4);
            word.push(ChartGridStation {
                point: a,
                clock: ExactRational::zero(),
            });
            for (site, clocks) in &events {
                let clock = own_clock(clocks, first);
                if clock.is_zero() || clock.is_one() {
                    let authored = if clock.is_zero() { a } else { b };
                    if !crate::geometry::same_point(authored, *site) {
                        return Ok(None);
                    }
                } else {
                    if [a, b].into_iter().any(|pin| {
                        crate::geometry::same_point(pin, *site) || (pin.x - site.x).abs() >= 180.0
                    }) {
                        return Ok(None);
                    }
                    word.push(ChartGridStation {
                        point: *site,
                        clock: clock.try_clone_with_work(work)?,
                    });
                }
            }
            word.push(ChartGridStation {
                point: b,
                clock: ExactRational::one(),
            });
            ordering::try_sort_by_with_work(word, work, |a, b, work| {
                a.clock.try_cmp_with_work(&b.clock, work)
            })?;
            for [before, after] in word.array_windows() {
                work.charge_into_error(1)?;
                if crate::geometry::same_point(before.point, after.point)
                    || (before.point.x - after.point.x).abs() >= 180.0
                    || !before.clock.try_cmp_with_work(&after.clock, work)?.is_lt()
                {
                    return Ok(None);
                }
            }
        }
        let links = words
            .iter()
            .map(|word| word.array_windows::<2>().len())
            .sum::<usize>();
        // Two nonempty words contribute one more port than link each.
        // The at-most-two recorded contacts identify one pair apiece.
        let expected_ports = links.wrapping_add(2).wrapping_sub(events.len());
        let chart = self.node_grid_words(&words, &[], work)?;
        // Only the independently authorized common link may have two owners.
        if chart.ports.len() != expected_ports
            || chart.atoms.len() != links.wrapping_sub(usize::from(shared.is_some()))
        {
            return Ok(None);
        }
        let mut found_shared = false;
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            match atom.owners.as_ref() {
                [_] => {},
                [left, right] if left.source_edge != right.source_edge && !found_shared => {
                    let Some([a, b]) = &shared else {
                        return Ok(None);
                    };
                    let [x, y] = atom.ports.map(|id| &chart.port(id).point);
                    let same = |a: &ExactChartPoint, b: &ExactChartPoint, work: &mut _| {
                        Ok::<_, crate::error::Error>(a.compare_lex_with_work(b, work)?.is_eq())
                    };
                    if !((same(x, a, work)? && same(y, b, work)?)
                        || (same(x, b, work)? && same(y, a, work)?))
                    {
                        return Ok(None);
                    }
                    found_shared = true;
                },
                _ => return Ok(None),
            }
        }
        Ok((found_shared == shared.is_some()).then_some(chart))
    }

    /// Try one independently eligible interior knot on each occurrence.
    fn separate_grid_pair(
        &self,
        grid: PlanarGrid,
        raw: [[Point; 2]; 2],
        pins: [[Point; 2]; 2],
        work: &mut impl Work,
    ) -> Result<Option<NodedExactChart>> {
        work.charge_into_error(8)?;
        let carriers = raw.map(|[a, b]| crate::geometry::Segment {
            start: a.into(),
            end: b.into(),
        });
        let mut words = [Vec::new(), Vec::new()];
        for (source, ([start, end], word)) in pins.into_iter().zip(&mut words).enumerate() {
            let reverse = (start.x, start.y) > (end.x, end.y);
            let a = ChartGridStation {
                point: start,
                clock: ExactRational::zero(),
            };
            let b = ChartGridStation {
                point: end,
                clock: ExactRational::one(),
            };
            let Some(knot) =
                separate_anchored_grid_link(grid, &carriers, source, [&a, &b], reverse, work)?
            else {
                return Ok(None);
            };
            *word = vec![a, knot, b];
        }
        self.grid_unshared_drawing(&words, 4, 4, work)
    }

    /// Realize prescribed stations with no extra contact sites or shared links.
    fn grid_unshared_drawing(
        &self,
        words: &[Vec<ChartGridStation>],
        ports: usize,
        links: usize,
        work: &mut impl Work,
    ) -> Result<Option<NodedExactChart>> {
        let drawing = self.node_grid_words(words, &[], work)?;
        work.charge_product_into_error(drawing.atoms.len(), 1)?;
        Ok((drawing.ports.len() == ports
            && drawing.atoms.len() == links
            && drawing.atoms.iter().all(|atom| atom.owners.len() == 1))
        .then_some(drawing))
    }

    /// Classify a fixed selected principal link's encoding. Axial sources
    /// may subdivide without changing support; oblique links only prove a
    /// missing longitude separator here. A bend requires earlier review.
    pub(in crate::geometry::topology) fn fixed_grid_publication_word<W: Work>(
        &self,
        grid: PlanarGrid,
        source: SourceEdgeId,
        ends: [(Point, &ExactRational); 2],
        mut writable: impl FnMut([Point; 2], &mut W) -> Result<bool>,
        work: &mut W,
    ) -> Result<SignedGridEncoding> {
        if self.has_projected_grid_components()
            || self.active_edge(source).retained_longitude().periods() != 0
        {
            return Ok(SignedGridEncoding::Unsupported);
        }
        let half = self.frame.longitude().half_period();
        let pole = self.frame.chart_pole_latitude(ChartPole::North);
        let [start, end] = self.source_edge_points(source);
        if [start, end]
            .into_iter()
            .chain(ends.map(|(p, _)| p))
            .any(|p| p.x.abs() >= half || p.y.abs() >= pole)
            || !ends[0].1.try_cmp_with_work(ends[1].1, work)?.is_lt()
        {
            return Ok(SignedGridEncoding::Unsupported);
        }
        let edge = crate::geometry::Segment {
            start: start.into(),
            end: end.into(),
        };
        // Verify the native anchors in the source clock domain, so cursor
        // termination cannot mean that its initial literal was ineligible.
        let uv = [start, end].map(|p| source_chart_point(self.frame, p));
        let carrier = [&uv[0], &uv[1]].map(|p| [&p.x, &p.y]);
        for (point, clock) in ends {
            if grid.literal_at_exact_carrier(carrier, clock, false, work)? != point.into() {
                return Ok(SignedGridEncoding::Unsupported);
            }
        }
        if forced_grid_axis(ends.map(|(p, _)| p)) != Some(ForcedGridAxis::Horizontal) {
            // For the complete source interval the strict principal pins
            // bound every source-backed longitude. Repeating either X at
            // other valid latitudes does not bridge a gap over half a turn;
            // changing endpoint spellings cannot change a unique minor arc.
            let [a, b] = ends.map(|(point, _)| point.x);
            let (lo, hi) = (a.min(b), a.max(b));
            let span = ExactRational::from_f64(hi)
                .try_subtract_with_work(&ExactRational::from_f64(lo), work)?;
            return Ok(
                if ends[0].1.is_zero()
                    && ends[1].1.is_one()
                    && span
                        .try_cmp_with_work(&ExactRational::from_f64(half), work)?
                        .is_gt()
                    && grid.axis_neighbor_with_work(0, lo, true, work)? == Some(hi)
                {
                    SignedGridEncoding::Exhausted
                } else {
                    SignedGridEncoding::Unsupported
                },
            );
        }
        let [a, b] = ends;
        let a = ChartGridStation {
            point: a.0,
            clock: a.1.try_clone_with_work(work)?,
        };
        let b = ChartGridStation {
            point: b.0,
            clock: b.1.try_clone_with_work(work)?,
        };
        let reversed = a.point.x > b.point.x;
        let mut cursor = AnchoredGridCursor::new(edge, [&a, &b], reversed, work)?;
        let [left, right] = if reversed {
            [b.point, a.point]
        } else {
            [a.point, b.point]
        };
        let mut visits = Vec::new();
        let mut last = left;
        loop {
            let knot = match cursor.step(grid, work)? {
                CursorStep::Proposal(knot) => knot,
                CursorStep::Yield => return Ok(SignedGridEncoding::Unsupported),
                CursorStep::Drained => break,
            };
            let p = knot.point;
            if !(last.x < p.x && p.x < right.x && same_topological_coordinate(p.y, left.y)) {
                return Ok(SignedGridEncoding::Unsupported);
            }
            // The common two-link encoding need not materialize the rest
            // of the domain; both links already have exact readback.
            if writable([left, p], work)? && writable([p, right], work)? {
                work.charge_into_error(1)?;
                return Ok(SignedGridEncoding::Visits(vec![knot]));
            }
            // Strict principal spellings are owned by the inverse cell.
            // Their exact half-turn ties read in the direction of the raw
            // subtraction. Hence an unwritable consecutive gap is strictly
            // wider than half and cannot be bridged by skipping, repeating,
            // repartitioning, or spellings of these same physical sites.
            if !writable([last, p], work)? {
                return Ok(SignedGridEncoding::Exhausted);
            }
            work.charge_into_error(1)?;
            visits.push(knot);
            last = p;
        }
        if !writable([last, right], work)? {
            return Ok(SignedGridEncoding::Exhausted);
        }
        Ok(SignedGridEncoding::Visits(visits))
    }

    /// Verify the direct nonpolar, nonwrapping word for one line and several independent point roots.
    /// Missing authority (including a needed detour) is not incompatibility.
    pub(in crate::geometry::topology) fn direct_grid_marked_line(
        &self,
        size: (f64, f64),
        origin: (f64, f64),
        work: &mut impl Work,
    ) -> Result<Option<NodedExactChart>> {
        if self.frame != GeographicFrame::crs84()
            || self.edges.len() != 1
            || self.pieces.len() != 1
            || self.lines.len() != 1
            || !self.polygons.is_empty()
            || self.source_catalog.points.is_empty()
        {
            return Ok(None);
        }
        work.charge_into_error(1)?;
        let original = self.source_edge_points(SourceEdgeId(0));
        let [original_start, original_end] = original;
        let snap =
            |p, work: &mut _| constructive::snap_point_to_grid_with_work(p, size, origin, work);
        let [start, end] = [snap(original_start, work)?, snap(original_end, work)?];
        let ends = [start, end];
        if original
            .into_iter()
            .chain(ends)
            .any(|p| p.x.abs() >= 180.0 || p.y.abs() >= 90.0)
            || (original_start.x - original_end.x).abs() >= 180.0
            || (start.x - end.x).abs() >= 180.0
            || crate::geometry::same_point(start, end)
        {
            return Ok(None);
        }
        let grid = PlanarGrid::new(size, origin);
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let carrier = crate::geometry::Segment {
            start: original_start.into(),
            end: original_end.into(),
        };
        let [a, b] = original.map(|point| source_chart_point(self.frame, point));
        let count = self.source_catalog.points.len();
        work.charge_product_into_error(count, 3)?;
        let mut marks = Vec::with_capacity(count);
        // A mark key identifies a literal site, not an original point root.
        // Keep every root in marks, but route the line through each site once.
        let mut visits = std::collections::BTreeMap::<PointKey, (ChartGridStation, bool)>::new();
        let mut expected = Vec::with_capacity(count);
        for (index, root) in self.source_catalog.points.iter().enumerate() {
            use std::collections::btree_map::Entry;

            work.charge_into_error(1)?;
            let raw = root.point;
            let mark = self.snap_grid_point(index, grid, work)?;
            if [raw, mark]
                .into_iter()
                .any(|p| p.x.abs() >= 180.0 || p.y.abs() >= 90.0)
            {
                return Ok(None);
            }
            marks.push(mark);
            let walls =
                grid.literal_interval_with_work(carrier, [&zero, &one], mark.into(), work)?;
            expected.push(walls.is_some());
            let at_end = ends
                .into_iter()
                .any(|p| crate::geometry::same_point(p, mark));
            let Some([lo, hi]) = walls.filter(|_| !at_end) else {
                continue;
            };
            let authored = source_chart_point(self.frame, raw);
            let original_contact =
                super::point_on_exact_segment_with_work(&authored, &a, &b, work)?;
            let clock = if original_contact {
                super::parameter_on_exact_segment_with_work(&authored, &a, &b, work)?
            } else {
                lo.value.try_midpoint_with_work(&hi.value, work)?
            };
            work.charge_into_error(u64::from(visits.len().max(1).ilog2()) + 1)?;
            match visits.entry(PointKey::new(mark)) {
                Entry::Occupied(mut entry) => {
                    let (station, was_authored) = entry.get_mut();
                    if original_contact
                        && *was_authored
                        && !station.clock.try_eq_with_work(&clock, work)?
                    {
                        return Ok(None);
                    }
                    if original_contact && !*was_authored {
                        station.clock = clock;
                        *was_authored = true;
                    }
                },
                Entry::Vacant(entry) => {
                    entry.insert((ChartGridStation { point: mark, clock }, original_contact));
                },
            }
        }
        // One admitted station per interior mark, plus the two mandatory ends.
        let stations = visits.len().wrapping_add(2);
        work.charge_product_into_error(stations, 1)?;
        let mut word = Vec::with_capacity(stations);
        word.push(ChartGridStation {
            point: start,
            clock: zero,
        });
        word.extend(visits.into_values().map(|(station, _)| station));
        word.push(ChartGridStation {
            point: end,
            clock: one,
        });
        ordering::try_sort_by_with_work(&mut word, work, |l, r, work| {
            l.clock.try_cmp_with_work(&r.clock, work)
        })?;
        for [before, after] in word.array_windows() {
            work.charge_into_error(1)?;
            if !before.clock.try_cmp_with_work(&after.clock, work)?.is_lt() {
                return Ok(None);
            }
        }
        let sections = word.array_windows::<2>().len();
        let chart = self.node_grid_words(&[word], &marks, work)?;
        if chart.atoms.len() != sections {
            return Ok(None);
        }
        work.charge_product_into_error(chart.ports.len(), 1)?;
        let mut incident = vec![false; chart.ports.len()];
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            if atom.owners.len() != 1 {
                return Ok(None);
            }
            for port in atom.ports {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the chart issues atom ports in its own port census"
                )]
                let covered = &mut incident[port.0 as usize];
                *covered = true;
            }
        }
        for (&port, expected) in chart.source_point_ports.iter().zip(expected) {
            work.charge_into_error(1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "the chart admits original point ports into this same census"
            )]
            let covered = incident[port.0 as usize];
            if covered != expected {
                return Ok(None);
            }
        }
        Ok(Some(chart))
    }

    /// Node a proposed one-lift drawing with original edge and point ordinals.
    /// The caller must separately verify its contacts. Original field records
    /// stay in the inventory; only drawn ports and source ranges come from here.
    pub(in crate::geometry::topology) fn node_grid_words(
        &self,
        words: &[Vec<ChartGridStation>],
        marks: &[Point],
        work: &mut impl Work,
    ) -> Result<NodedExactChart> {
        self.node_grid_words_with_chart(
            words,
            marks,
            |point, _| Ok(source_chart_point(self.frame, point)),
            work,
        )
    }

    fn node_grid_words_with_chart<W: Work>(
        &self,
        words: &[Vec<ChartGridStation>],
        marks: &[Point],
        chart_point: impl Fn(Point, &mut W) -> Result<ExactChartPoint>,
        work: &mut W,
    ) -> Result<NodedExactChart> {
        debug_assert_eq!(words.len(), self.edges.len());
        debug_assert_eq!(marks.len(), self.source_catalog.points.len());
        work.charge_product_into_error(words.len(), 1)?;
        work.charge_product_into_error(marks.len(), 1)?;
        let mut endpoints = Vec::with_capacity(words.len());
        let mut pieces = Vec::new();
        for (edge, word) in words.iter().enumerate() {
            let first = word.first().expect("admitted Chart grid word");
            let last = word.last().expect("admitted Chart grid word");
            endpoints.push([
                chart_point(first.point, work)?,
                chart_point(last.point, work)?,
            ]);
            for [start, end] in word.array_windows() {
                work.charge_into_error(1)?;
                if crate::geometry::same_point(start.point, end.point) {
                    continue;
                }
                pieces.push(ExactChartPiece {
                    id: ChartPieceId(
                        u32::try_from(pieces.len()).map_err(|_| ResourceError::SizeOverflow)?,
                    ),
                    source_edge: SourceEdgeId(
                        u32::try_from(edge).map_err(|_| ResourceError::SizeOverflow)?,
                    ),
                    start: chart_point(start.point, work)?,
                    end: chart_point(end.point, work)?,
                    source_range: ExactSourceRange {
                        start: start.clock.try_clone_with_work(work)?,
                        end: end.clock.try_clone_with_work(work)?,
                    },
                    lift: 0,
                });
            }
        }
        let source = ProxyGeometry {
            endpoints,
            points: marks
                .iter()
                .copied()
                .map(|mark| chart_point(mark, work))
                .collect::<Result<_>>()?,
        };
        ChartNoder {
            frame: self.frame,
            pieces: &pieces,
            source: &source,
        }
        .node_with_work(&mut ProofNodingGrowth, work)
    }
}

/// Discover contacts among caller-prescribed native chart pieces.
///
/// Endpoints retain exact native coordinates. Each input is a continuous piece
/// already partitioned at the caller's known representation cuts and lies in
/// the canonical chart strip. Opposite seam ports and pole identity are joined
/// by the same noder as original construction. Native input indices returned in
/// span ownership address `B`, not original catalog roots.
///
/// Comparisons are proof work; their temporary contact growth is not a feature
/// publication allowance. Structural native index overflow remains an error.
pub(in crate::geometry::topology) fn node_derived_pieces<B>(
    frame: GeographicFrame,
    inputs: Vec<([ExactChartPoint; 2], B)>,
) -> Result<(NodedExactChart, Vec<B>)> {
    u32::try_from(inputs.len()).map_err(|_| ResourceError::SizeOverflow)?;
    let mut endpoints = Vec::with_capacity(inputs.len());
    let mut bindings = Vec::with_capacity(inputs.len());
    let mut pieces = Vec::with_capacity(inputs.len());
    let mut points = Vec::new();
    for (input, (pair, binding)) in inputs.into_iter().enumerate() {
        if pair[0].same_position(&pair[1])? {
            points.push(pair[0].clone());
        } else {
            pieces.push(ExactChartPiece {
                id: ChartPieceId(
                    u32::try_from(pieces.len()).map_err(|_| ResourceError::SizeOverflow)?,
                ),
                source_edge: SourceEdgeId(
                    u32::try_from(input).map_err(|_| ResourceError::SizeOverflow)?,
                ),
                start: pair[0].clone(),
                end: pair[1].clone(),
                source_range: ExactSourceRange {
                    start: ExactRational::zero(),
                    end: ExactRational::one(),
                },
                // Every proxy is already a continuous native chart piece.
                // Original longitude lifts remain in the caller's binding.
                lift: 0,
            });
        }
        endpoints.push(pair);
        bindings.push(binding);
    }
    let source = ProxyGeometry { endpoints, points };
    let noder = ChartNoder {
        frame,
        pieces: &pieces,
        source: &source,
    };
    let drawing = noder.node_with_work(&mut ProofNodingGrowth, &mut Unmetered)?;
    Ok((drawing, bindings))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::topology::grid_recovery::GridWork;

    fn points(pair: [[f64; 2]; 2]) -> [ExactChartPoint; 2] {
        pair.map(|[x, y]| source_chart_point(GeographicFrame::crs84(), Point::new_raw_xy(x, y)))
    }

    #[test]
    fn periodic_grid_split_carries_original_clock_not_drawn_parameter() {
        let frame = GeographicFrame::crs84();
        let forward = "POLYGON((0 70,90 75,180 80,-90 75,0 70))";
        let reverse = "POLYGON((0 70,-90 75,180 80,90 75,0 70))";
        let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
        for (wkt, numerator, edge) in [(forward, 129.0, 0), (reverse, 191.0, 3)] {
            let shapes =
                [wkt, "POINT(36.28125 72.015625)"].map(|wkt| crate::io::parse_wkt(wkt).unwrap());
            let inputs =
                crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
            let mut work = GridWork::new("Chart original split clock", 500_000);
            let sources = ExactGeographicChartInventory::collect_grid_nonareal_views(
                frame,
                inputs.views().iter().copied(),
                grid,
                &mut work,
            )
            .unwrap();
            let (chart, ..) = sources
                .direct_grid_periodic_rings(grid, &mut work)
                .unwrap()
                .unwrap();
            let clock = ExactRational::from_f64(numerator)
                .try_quotient(&ExactRational::from_f64(320.0))
                .unwrap();
            let intervals = chart
                .atoms
                .iter()
                .flat_map(|a| a.owners.iter())
                .filter(|owner| owner.source_edge.0 == edge)
                .map(|owner| &owner.source_range)
                .collect::<Vec<_>>();
            assert_eq!(intervals.len(), 2);
            assert!(
                intervals
                    .iter()
                    .any(|range| range.start.is_zero() && range.end == clock)
            );
            assert!(
                intervals
                    .iter()
                    .any(|range| range.start == clock && range.end.is_one())
            );
        }
    }

    #[test]
    fn wrapped_grid_cursor_resumes_on_the_signed_lattice_after_the_seam() {
        let grid = PlanarGrid::new((7.0, 1.0), (-180.0, 0.0));
        let west = ExactRational::from_f64(-80.0);
        let carrier = [[176.75, 0.25], [188.25, 11.75]].map(|[x, y]| ExactChartPoint {
            x: ExactRational::from_f64(x),
            y: ExactRational::from_f64(y),
        });
        let first = ChartGridStation {
            point: Point::new_raw_xy(177.0, 0.0),
            clock: ExactRational::zero(),
        };
        let last = ChartGridStation {
            point: Point::new_raw_xy(-173.0, 12.0),
            clock: ExactRational::one(),
        };
        let mut work = GridWork::new("Chart signed inverse cursor", 50_000);
        let mut cursor = WrappedGridCursor::new(
            grid,
            &carrier,
            [&first, &last],
            false,
            &west,
            GeographicFrame::crs84(),
            &mut work,
        )
        .unwrap();
        let mut before = false;
        let mut after = false;
        let mut prior = ExactRational::zero();
        loop {
            let knot = match cursor.step(grid, &west, &mut work).unwrap() {
                CursorStep::Proposal(knot) => knot,
                CursorStep::Yield => continue,
                CursorStep::Drained => break,
            };
            assert!(knot.clock.try_cmp(&prior).unwrap().is_gt());
            let source = super::super::interpolate_exact_segment_with_work(
                &carrier[0],
                &carrier[1],
                &knot.clock,
                &mut work,
            )
            .unwrap();
            let x = if knot.point.x < 0.0 {
                after = true;
                assert_eq!(
                    knot.point.x, -173.0,
                    "not the lifted-grid longitude minus 360"
                );
                source
                    .x
                    .try_subtract_with_work(&ExactRational::from_f64(360.0), &mut work)
                    .unwrap()
            } else {
                before = true;
                source.x
            };
            assert_ne!(knot.point.x.abs(), 180.0);
            assert_eq!(
                grid.axis_literal_with_work(0, &x, &mut work).unwrap(),
                knot.point.x
            );
            assert_eq!(
                grid.axis_literal_with_work(1, &source.y, &mut work)
                    .unwrap(),
                knot.point.y
            );
            prior = knot.clock;
        }
        assert!(before && after, "must advance both signed sheets");
    }

    #[test]
    fn chart_grid_inserts_an_inverse_witness_without_reinserting_original_ports() {
        let frame = GeographicFrame::crs84();
        let rows = [
            crate::io::parse_wkt("LINESTRING Z(0 0.25 10,2 1.25 30)").unwrap(),
            crate::io::parse_wkt("POINT Z(1 1 50)").unwrap(),
        ];
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, rows.iter()).unwrap();
        let sources = ExactGeographicChartInventory::collect(&inputs).unwrap();
        let mut work = GridWork::new("Chart source interval", 100_000);
        let drawing = sources
            .direct_grid_marked_line((1.0, 1.0), (0.0, 0.0), &mut work)
            .unwrap()
            .unwrap();
        assert_eq!(drawing.ports.len(), 3);
        assert_eq!(drawing.atoms.len(), 2);
        assert_eq!(sources.source_edge_points(SourceEdgeId(0))[0].y, 0.25);
        for atom in &drawing.atoms {
            assert!(atom.ports.contains(&drawing.source_point_ports[0]));
            let [owner] = atom.owners.as_ref() else {
                panic!("expected one original occurrence");
            };
            assert_eq!(owner.source_edge, SourceEdgeId(0));
            let midpoint = ExactRational::from_f64(0.5);
            assert!(owner.source_range.start == midpoint || owner.source_range.end == midpoint);
        }
        let mut low = GridWork::new("Chart source interval", 1);
        assert!(matches!(
            sources
                .direct_grid_marked_line((1.0, 1.0), (0.0, 0.0), &mut low)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
            )
        ));
    }

    #[test]
    fn derived_constant_proxy_subdivides_an_incident_chart_interval() {
        let label = String::from("original native interval");
        let (chart, bindings) = node_derived_pieces(GeographicFrame::crs84(), vec![
            (points([[0.0, 0.0], [10.0, 0.0]]), label.as_str()),
            (points([[3.0, 0.0], [3.0, 0.0]]), label.as_str()),
        ])
        .unwrap();
        let point = chart.source_edge_ports[1][0];
        assert_eq!(point, chart.source_edge_ports[1][1]);
        let node = chart.port(point).node;
        assert_eq!(
            chart
                .atoms
                .iter()
                .filter(|atom| { atom.ports.iter().any(|&port| chart.port(port).node == node) })
                .count(),
            2
        );
        assert_eq!(bindings, [label.as_str(), label.as_str()]);
    }

    #[test]
    fn derived_opposite_seam_pieces_share_native_contact_identity() {
        let (chart, _) = node_derived_pieces(GeographicFrame::crs84(), vec![
            (points([[180.0, -10.0], [180.0, 10.0]]), ()),
            (points([[-180.0, -5.0], [-180.0, 5.0]]), ()),
        ])
        .unwrap();
        assert_eq!(chart.nodes.len(), 4);
        for &port in &chart.source_edge_ports[1] {
            let node = chart.port(port).node;
            let source = chart.node(node);
            assert!(chart.ports_at(source.id).iter().any(|port| {
                chart
                    .port(*port)
                    .point
                    .x
                    .try_cmp(&ExactRational::from_f64(180.0))
                    .unwrap()
                    .is_eq()
            }));
        }
    }

    #[test]
    fn derived_pole_ports_keep_one_physical_node_without_gauge_merging() {
        let (chart, _) = node_derived_pieces(GeographicFrame::crs84(), vec![
            (points([[0.0, 80.0], [0.0, 90.0]]), ()),
            (points([[30.0, 80.0], [30.0, 90.0]]), ()),
        ])
        .unwrap();
        let &[[_, a], [_, b]] = chart.source_edge_ports.as_ref() else {
            panic!("expected two source edges in the pole fixture");
        };
        assert_ne!(a, b);
        assert_eq!(chart.port(a).node, chart.port(b).node);
    }
}
