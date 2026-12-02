//! Transport pre-cleanup occupied-piece identities without admitting dead marks.
//!
//! Source occurrence clocks project live parts onto certified routed links.
//! An axial collapsed ring can still separate source pieces; its quantized
//! boundary is proof-only, never a mark, a field request, or published support.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use super::piece_support::{LayoutSupport, PieceSupport};
use super::rim_admission::{FixedHole, RimEvidence};
use super::{
    CellWall, DirectedOccurrence, DrawingConflict, ExactPartition, ExactRational,
    ExactSourceInventory, Nomination, OriginalSupport, PlanarGrid, Result, RetainedDrawing,
    SourcePiece, Unmetered, Visit, XY, along,
};
use crate::collections::{iter_in_direction, try_partition_point};
use crate::geometry::graph::CellTopology;
#[cfg(test)]
use crate::geometry::graph::forward_dart;
use crate::geometry::overlay::exact_partition::derived::DerivedPlanarDrawing;
use crate::geometry::segments::contact::point_on_segment;
use crate::geometry::segments::ordering::try_sort_by;

mod dead_chains;
mod junctions;
mod readmitted_hosts;
mod sewn_hosts;
use junctions::JunctionLayouts;
pub(super) use readmitted_hosts::ReadmittedHosts;
use sewn_hosts::{SewnDart, SewnHostRoster};

type Position = [ExactRational; 2];

/// A fixed or free Cartesian axis in a proof-only placement.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum ProofAxis {
    X,
    Y,
}

impl ProofAxis {
    const ALL: [Self; 2] = [Self::X, Self::Y];

    const fn sole_fixed(fixed: [bool; 2]) -> Option<Self> {
        match fixed {
            [true, false] => Some(Self::X),
            [false, true] => Some(Self::Y),
            [true, true] | [false, false] => None,
        }
    }

    const fn other(self) -> Self {
        match self {
            Self::X => Self::Y,
            Self::Y => Self::X,
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::X => 0,
            Self::Y => 1,
        }
    }

    const fn at<T>(self, [x, y]: &[T; 2]) -> &T {
        match self {
            Self::X => x,
            Self::Y => y,
        }
    }

    const fn at_mut<T>(self, [x, y]: &mut [T; 2]) -> &mut T {
        match self {
            Self::X => x,
            Self::Y => y,
        }
    }

    const fn ordinate(self, site: XY) -> f64 {
        match self {
            Self::X => site.x,
            Self::Y => site.y,
        }
    }
}

/// An indispensable original occupied sector closes through one wholly
/// confined excluded contour. Its two distinct live clips must meet in
/// this cell; this receipt supplies neither a native mark nor a stroke.
pub(super) struct ConfinedPort {
    pub(super) site: XY,
    pub(super) clips: [(usize, ExactRational); 2],
}

/// Walk clockwise departures by continuing along each twin's left face.
fn point_fan(cells: &impl CellTopology, first: u32) -> impl Iterator<Item = u32> {
    std::iter::successors(Some(first), move |&dart| {
        let next = cells.successor(dart ^ 1);
        (next != first).then_some(next)
    })
}

/// Initial admission alone freezes these roles. This predicate is only
/// supplied to original-inventory reviews, never to a speculative trial.
pub(super) fn premark_confined_owner(
    source: &ExactSourceInventory,
    active: &[bool],
    evidence: &RimEvidence,
    polygon: usize,
) -> bool {
    let rings = source.polygon_rings_at(polygon);
    !rings.is_empty()
        && evidence.confined(rings.start)
        && super::member_ring_roles(active, rings)
            .iter()
            .all(|&live| !live)
}

pub(super) struct CleanedAncestry {
    pieces: Vec<Piece>,
    /// Original polygon member of each proof piece, in the stable piece namespace.
    polygons: Vec<usize>,
    /// Source-qualified continuations across vanished excluded faces.
    caps: BTreeMap<usize, Vec<Arc>>,
    anchors: BTreeMap<u32, Anchor>,
    /// Nodes of surviving occurrences or explicit marks are never contracted.
    protected: BTreeSet<u32>,
    /// Live cuts from a nonzero dead chain, with no surviving source event.
    relative_cuts: Option<BTreeSet<u32>>,
    /// Live ports at inactive two-axis junctions. The dead port is literal.
    junction_cuts: BTreeSet<u32>,
    /// Original pieces confined to an axis under every admitted attachment.
    axially_confined: Vec<bool>,
    grid: PlanarGrid,
}

struct Piece {
    arcs: Vec<Arc>,
    /// Relative chains of removed boundaries after proof-only subdivisions.
    conserved: Option<Vec<DeadArc>>,
    /// Original live ranges joined across cuts owned only by dead boundaries.
    continued: Option<Vec<Arc>>,
}

#[derive(Clone, Copy)]
struct DeadArc {
    nodes: [u32; 2],
    direction: [Ordering; 2],
    /// Quantized coordinate fixed by the original removed support.
    collapse_axis: Option<ProofAxis>,
}

struct Arc {
    nodes: [u32; 2],
    collapse_axis: Option<ProofAxis>,
    live: Vec<(usize, [ExactRational; 2])>,
    /// Original coordinate directions check ordering on a proof-only separator.
    direction: [Ordering; 2],
}

/// One candidate arc and its admitted monotone joins. Buried cap arcs may
/// only participate in a continuation, never form a stand-alone chain.
struct LiveJoin<'a> {
    arc: &'a Arc,
    next: usize,
    incoming: bool,
}

impl<'a> LiveJoin<'a> {
    const END: usize = usize::MAX;

    const fn new(arc: &'a Arc) -> Self {
        Self {
            arc,
            next: Self::END,
            incoming: false,
        }
    }

    /// Resolve an ordinal issued by an endpoint incidence in these same rows.
    #[expect(
        clippy::indexing_slicing,
        reason = "joins only store positions of arcs in the fixed live row domain"
    )]
    const fn at(rows: &[Self], id: usize) -> &Self {
        &rows[id]
    }

    /// Link the sole arrival and departure at a previously admitted node.
    #[expect(
        clippy::indexing_slicing,
        reason = "both ordinals come from the current endpoint incidence"
    )]
    const fn connect(rows: &mut [Self], from: usize, to: usize) {
        rows[from].next = to;
        rows[to].incoming = true;
    }
}

impl Piece {
    fn live(&self, conserved: bool) -> impl Iterator<Item = &Arc> {
        self.continued
            .as_deref()
            .filter(|_| conserved)
            .unwrap_or(&self.arcs)
            .iter()
            .filter(|arc| !arc.live.is_empty())
    }

    fn dead(&self, conserved: bool) -> impl Iterator<Item = DeadArc> {
        let (original, reduced) = self
            .conserved
            .as_deref()
            .filter(|_| conserved)
            .map_or((self.arcs.as_slice(), &[][..]), |reduced| {
                (&[][..], reduced)
            });
        original
            .iter()
            .filter(|arc| arc.live.is_empty())
            .map(|arc| DeadArc {
                nodes: arc.nodes,
                direction: arc.direction,
                collapse_axis: arc.collapse_axis,
            })
            .chain(reduced.iter().copied())
    }

    /// Sole arriving and departing arcs at each unbranched endpoint, in node order.
    fn unbranched_joins(arcs: impl Iterator<Item = [u32; 2]>) -> ArcJoins {
        let mut incidence = BTreeMap::<u32, [EndpointUse; 2]>::new();
        for (arc, [start, end]) in arcs.enumerate() {
            let [departures, _] = incidence.entry(start).or_default();
            departures.include(arc);
            let [_, arrivals] = incidence.entry(end).or_default();
            arrivals.include(arc);
        }
        ArcJoins(incidence.into_iter())
    }

    /// An inactive-only cut cannot put a new placement requirement on a
    /// continuous original live range. Join its exact intervals but retain
    /// every real visit and every surviving separator attachment.
    fn continue_live(
        &mut self,
        retained_dead: &BTreeSet<u32>,
        caps: &[Arc],
        active_mark: &impl Fn(usize, &ExactRational) -> Result<bool>,
    ) -> Result<()> {
        let mut live = self.live(false).map(LiveJoin::new).collect::<Vec<_>>();
        let first_cap = live.len();
        live.extend(caps.iter().map(LiveJoin::new));
        let joins = Self::unbranched_joins(live.iter().map(|row| row.arc.nodes));
        let mut joined = false;
        for (node, [a, b]) in joins {
            let before = &LiveJoin::at(&live, a).arc.live;
            let after = &LiveJoin::at(&live, b).arc.live;
            if retained_dead.contains(&node) || before.len() != after.len() {
                continue;
            }
            let resumes = |(root, [start, join]): &(usize, [ExactRational; 2]),
                           (next_root, [joined, end]): &(usize, [ExactRational; 2])|
             -> Result<bool> {
                if root != next_root || !join.try_cmp(joined)?.is_eq() {
                    return Ok(false);
                }
                let direction = start.try_cmp(join)?;
                Ok(!direction.is_eq()
                    && direction == joined.try_cmp(end)?
                    && !active_mark(*root, join)?)
            };
            if before.iter().zip(after).try_fold(true, |ok, (a, b)| {
                if ok { resumes(a, b) } else { Ok(false) }
            })? {
                LiveJoin::connect(&mut live, a, b);
                joined = true;
            }
        }
        if !joined
            || live
                .iter()
                .skip(first_cap)
                .any(|row| !row.incoming || row.next == LiveJoin::END)
        {
            // A buried interval authorizes a join, never a free-standing
            // proof fragment. Projection checks that the joins completed.
            return Ok(());
        }
        let mut continued = Vec::new();
        for first in live.iter().filter(|row| !row.incoming) {
            let first_arc = first.arc;
            let mut tail = first;
            while tail.next != LiveJoin::END {
                tail = LiveJoin::at(&live, tail.next);
            }
            let last = tail.arc;
            continued.push(Arc {
                nodes: [first_arc.nodes[0], last.nodes[1]],
                collapse_axis: None,
                live: first_arc
                    .live
                    .iter()
                    .zip(&last.live)
                    .map(|((root, [start, _]), (_, [_, end]))| {
                        (*root, [start.clone(), end.clone()])
                    })
                    .collect(),
                direction: first_arc.direction,
            });
        }
        // A joined run is strictly monotone on one original root clock,
        // so every live arc has exactly one start; no cycles can be omitted.
        self.continued = Some(continued);
        Ok(())
    }
}

/// Consuming endpoint incidence releases the arc bank before joins are applied.
struct ArcJoins(std::collections::btree_map::IntoIter<u32, [EndpointUse; 2]>);

impl Iterator for ArcJoins {
    type Item = (u32, [usize; 2]);

    fn next(&mut self) -> Option<Self::Item> {
        self.0.find_map(|(node, [departures, arrivals])| {
            let (EndpointUse::One(before), EndpointUse::One(after)) = (arrivals, departures) else {
                return None;
            };
            Some((node, [before, after]))
        })
    }
}

/// Only uniqueness, not the identities of additional branches, admits a continuation.
#[derive(Default)]
enum EndpointUse {
    #[default]
    Empty,
    One(usize),
    Branched,
}

impl EndpointUse {
    const fn include(&mut self, arc: usize) {
        *self = match self {
            Self::Empty => Self::One(arc),
            Self::One(_) | Self::Branched => Self::Branched,
        };
    }
}

struct Anchor {
    literal: XY,
    fixed: [bool; 2],
}

/// The exact interval on each coordinate. An anchor slides along at most one
/// axis; a live noncollinear attachment or two fixed axes give a single point.
type Domain = [[CellWall; 2]; 2];

const fn closed(value: ExactRational) -> CellWall {
    CellWall {
        value,
        closed: true,
    }
}

fn pin(point: Position) -> Domain {
    point.map(|value| [closed(value.clone()), closed(value)])
}

fn tightens(wall: &CellWall, bound: &CellWall, inward: Ordering) -> Result<bool> {
    let order = bound.value.try_cmp(&wall.value)?;
    Ok(order == inward || (order.is_eq() && wall.closed && !bound.closed))
}

fn has_point([lo, hi]: &[CellWall; 2]) -> Result<bool> {
    Ok(match lo.value.try_cmp(&hi.value)? {
        Ordering::Less => true,
        Ordering::Equal => lo.closed && hi.closed,
        Ordering::Greater => false,
    })
}

fn intersect_axis(here: &mut [CellWall; 2], bounds: &[CellWall; 2]) -> Result<bool> {
    for ((wall, bound), inward) in here
        .iter_mut()
        .zip(bounds)
        .zip([Ordering::Greater, Ordering::Less])
    {
        if tightens(wall, bound, inward)? {
            wall.clone_from(bound);
        }
    }
    has_point(here)
}

/// Crossing two axial domains can only yield a common point, not an arbitrary
/// projection onto either axis.
fn intersect(domain: &mut Domain, other: &Domain) -> Result<bool> {
    for (here, bounds) in domain.iter_mut().zip(other) {
        if !intersect_axis(here, bounds)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// An interval wall in order propagation, not a coordinate axis.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum WallSide {
    Lower,
    Upper,
}

impl WallSide {
    const ALL: [Self; 2] = [Self::Lower, Self::Upper];

    const fn inward(self) -> Ordering {
        match self {
            Self::Lower => Ordering::Greater,
            Self::Upper => Ordering::Less,
        }
    }

    const fn at(self, [lower, upper]: &[CellWall; 2]) -> &CellWall {
        match self {
            Self::Lower => lower,
            Self::Upper => upper,
        }
    }

    const fn at_mut(self, [lower, upper]: &mut [CellWall; 2]) -> &mut CellWall {
        match self {
            Self::Lower => lower,
            Self::Upper => upper,
        }
    }
}

/// The two original anchor domains whose tightened walls contradict.
#[derive(Debug)]
struct OrderConflict<K>([K; 2]);

/// Only a split original node has a separate dead junction position.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ProofPort {
    Live(u32),
    Junction(u32),
}

impl ProofPort {
    const fn node(self) -> u32 {
        match self {
            Self::Live(node) | Self::Junction(node) => node,
        }
    }
}

/// Choose one exact position per anchor under all nonstrict coordinate orders.
/// Each constraint propagates its lower wall forward and upper wall backward.
/// Updates only copy input walls, including stricter open ties. At the fixed
/// point both endpoint values are ordered, so all interval midpoints obey the
/// same orders simultaneously. A singleton is feasible only if closed.
fn solve_domains<K: Copy + Ord>(
    mut domains: BTreeMap<K, Domain>,
    orders: &[(K, K, ProofAxis)],
) -> Result<std::result::Result<BTreeMap<K, Position>, OrderConflict<K>>> {
    // Only tightened walls have an origin other than their own anchor.
    let mut origins = BTreeMap::new();
    let origin = |origins: &BTreeMap<_, _>, node, axis, side| {
        origins.get(&(node, axis, side)).copied().unwrap_or(node)
    };
    loop {
        let mut changed = false;
        for &(from, to, axis) in orders {
            for (side, src, dst) in [(WallSide::Lower, from, to), (WallSide::Upper, to, from)] {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "orders name endpoints already registered in the domain census"
                )]
                let (source, target) = (&domains[&src], &domains[&dst]);
                let bound = side.at(axis.at(source));
                if tightens(side.at(axis.at(target)), bound, side.inward())? {
                    let bound = bound.clone();
                    let from = origin(&origins, src, axis, side);
                    let target = axis.at_mut(domains.get_mut(&dst).expect("registered anchor"));
                    *side.at_mut(target) = bound;
                    origins.insert((dst, axis, side), from);
                    if !has_point(target)? {
                        return Ok(Err(OrderConflict(
                            WallSide::ALL.map(|side| origin(&origins, dst, axis, side)),
                        )));
                    }
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }
    let middle = |[lo, hi]: [CellWall; 2]| {
        if lo.value.try_cmp(&hi.value)?.is_eq() {
            Ok(lo.value)
        } else {
            lo.value
                .try_add(&hi.value)?
                .try_product(&ExactRational::from_f64(0.5))
        }
    };
    domains
        .into_iter()
        .map(|(node, [x, y])| Ok((node, [middle(x)?, middle(y)?])))
        .collect::<Result<_>>()
        .map(Ok)
}

/// A true source event has literal ownership. An unmarked relative axis cut
/// transports a piece boundary only within the actual ordered live link.
#[derive(Clone, Copy, Eq, PartialEq)]
enum AttachmentDomain {
    OwnedCell,
    RelativeAxis(ProofAxis),
}

/// The admitted anchor visit and its successor in the same source word.
/// At the final authored knot there is no successor to lend.
#[derive(Clone, Copy)]
struct AnchorLink<'a> {
    ordinal: usize,
    start: &'a Visit,
    end: Option<&'a Visit>,
}

struct AnchorUse<'a> {
    link: AnchorLink<'a>,
    domain: Domain,
}

fn exact(p: XY) -> Position {
    [ExactRational::from_f64(p.x), ExactRational::from_f64(p.y)]
}

fn equal([ax, ay]: &Position, [bx, by]: &Position) -> Result<bool> {
    Ok(ax.try_cmp(bx)?.is_eq() && ay.try_cmp(by)?.is_eq())
}

/// First visit at or after an exact clock and the adjacent slices of that word.
/// `at` need not be equal to the query; a clock after the last visit has no neighborhood.
struct ClockNeighborhood<'a> {
    earlier: &'a [Visit],
    at: &'a Visit,
    later: &'a [Visit],
}

impl<'a> ClockNeighborhood<'a> {
    fn find(word: &'a [Visit], clock: &ExactRational) -> Result<Option<Self>> {
        let index = try_partition_point(word, |visit| Ok(visit.parameter.try_cmp(clock)?.is_lt()))?;
        let (earlier, from_clock) = word.split_at(index);
        Ok(from_clock
            .split_first()
            .map(|(at, later)| Self { earlier, at, later }))
    }
}

fn nominate(
    root: usize,
    word: &[Visit],
    clock: &ExactRational,
    relative_axis: bool,
    out: &mut Vec<Nomination>,
) -> Result<()> {
    let Some(ClockNeighborhood { earlier, at, later }) = ClockNeighborhood::find(word, clock)?
    else {
        return Ok(());
    };
    let outgoing = if at.parameter.try_cmp(clock)?.is_eq() {
        later.first().map(|next| [at, next])
    } else {
        None
    };
    let incoming = earlier.last().map(|previous| [previous, at]);
    for [a, b] in [incoming, outgoing].into_iter().flatten() {
        if let Some(occurrence) = DirectedOccurrence::between(root, a, b) {
            out.push(Nomination {
                occurrence,
                clock: Some(clock.clone()),
                relative_axis,
            });
        }
    }
    Ok(())
}

impl Anchor {
    /// Resolve the original anchor required by a retained proof occurrence.
    fn at(anchors: &BTreeMap<u32, Self>, node: u32) -> &Self {
        &anchors[&node]
    }

    /// An anchor constrained to one collapse line may move along that line.
    fn slide_axis(&self) -> Option<ProofAxis> {
        ProofAxis::sole_fixed(self.fixed).map(ProofAxis::other)
    }

    /// The literal ordinate that cannot move in a proof attachment.
    fn pinned_ordinate(&self, axis: ProofAxis) -> Option<f64> {
        (self.slide_axis() != Some(axis)).then_some(axis.ordinate(self.literal))
    }

    /// The native literal stays fixed across the collapse line. Along it a
    /// dormant anchor may move only inside its authored literal cell.
    fn proof_domain(&self, grid: PlanarGrid) -> Result<Option<Domain>> {
        let mut domain = pin(exact(self.literal));
        if let Some(axis) = self.slide_axis() {
            let site = axis.ordinate(self.literal);
            let Some(walls) =
                grid.literal_axis_walls_with_work(axis.index(), site, &mut Unmetered)?
            else {
                return Ok(None);
            };
            *axis.at_mut(&mut domain) = walls;
        }
        Ok(Some(domain))
    }

    /// The authored clock first chooses a link or pins its actual knot.
    /// A collinear proof axis supplies the entire clipped closed interval.
    fn domain<'a>(
        &self,
        word: &'a [Visit],
        clock: &ExactRational,
        grid: PlanarGrid,
        authority: AttachmentDomain,
    ) -> Result<Option<AnchorUse<'a>>> {
        let Some(ClockNeighborhood {
            earlier,
            at: after,
            later: following,
        }) = ClockNeighborhood::find(word, clock)?
        else {
            return Ok(None);
        };
        let at_site = |site, link| AnchorUse {
            link,
            domain: pin(exact(site)),
        };
        if after.parameter.try_cmp(clock)?.is_eq() {
            return Ok((after.site == self.literal).then(|| {
                at_site(after.site, AnchorLink {
                    ordinal: earlier.len(),
                    start: after,
                    end: following.first(),
                })
            }));
        }
        let Some((before, prefix)) = earlier.split_last() else {
            return Ok(None);
        };
        let link = AnchorLink {
            ordinal: prefix.len(),
            start: before,
            end: Some(after),
        };
        if before.site == after.site {
            return Ok((before.site == self.literal).then(|| at_site(before.site, link)));
        }
        let free = match authority {
            AttachmentDomain::OwnedCell => self.slide_axis(),
            AttachmentDomain::RelativeAxis(axis) => Some(axis.other()),
        };
        let Some(other) = free else {
            return Ok(point_on_segment(self.literal, before.site, after.site)
                .then(|| at_site(self.literal, link)));
        };
        let axis = other.other();
        let a = exact(before.site);
        let b = exact(after.site);
        let literal = exact(self.literal);
        let d = axis.at(&b).try_subtract(axis.at(&a))?;
        if d.is_zero() {
            if !axis.at(&literal).try_cmp(axis.at(&a))?.is_eq() {
                return Ok(None);
            }
            let mut domain = pin(literal);
            let (a, b) = (other.at(&a), other.at(&b));
            let line = if a.try_cmp(b)?.is_gt() {
                [b, a]
            } else {
                [a, b]
            };
            let line = line.map(|value| closed(value.clone()));
            *other.at_mut(&mut domain) = line;
            if authority == AttachmentDomain::OwnedCell {
                // This closure is proof-only. Source-station admission
                // still uses the quantizer's actual half-open ownership.
                let site = other.ordinate(self.literal);
                let Some(bounds) = grid.proof_axis_bounds(other.index(), site)? else {
                    return Ok(None);
                };
                if !intersect_axis(other.at_mut(&mut domain), &bounds.map(closed))? {
                    return Ok(None);
                }
            }
            return Ok(Some(AnchorUse { link, domain }));
        }
        let t = axis
            .at(&literal)
            .try_subtract(axis.at(&a))?
            .try_quotient(&d)?;
        if t.try_cmp(&ExactRational::zero())?.is_lt() || t.try_cmp(&ExactRational::one())?.is_gt() {
            return Ok(None);
        }
        let mut point = literal;
        let a = other.at(&a);
        let b = other.at(&b);
        *other.at_mut(&mut point) = a.try_add(&b.try_subtract(a)?.try_product(&t)?)?;
        let admitted = matches!(authority, AttachmentDomain::RelativeAxis(_))
            || grid.proof_cell_contains(self.literal, &point)?;
        Ok(admitted.then(|| AnchorUse {
            link,
            domain: pin(point),
        }))
    }
}

/// Current admitted visit word of an original root.
#[expect(
    clippy::indexing_slicing,
    reason = "the original occurrence's root ordinal identifies its admitted visit word"
)]
fn root_visits(routes: &[Vec<Visit>], root: usize) -> &[Visit] {
    &routes[root]
}

/// One projected occurrence's location in its original root's admitted visit word.
#[derive(Clone, Copy)]
struct RouteStation {
    /// Lower visit or exact knot from which to advance.
    visit: usize,
    /// True when the attachment is exactly on this visit's site.
    on_knot: bool,
}

impl RouteStation {
    /// Visit bounds strictly between oriented attachments on the same word.
    #[expect(
        clippy::indexing_slicing,
        reason = "both station ordinals identify actual visits in this original root word"
    )]
    fn interior(self, end: Self, word: &[Visit]) -> &[Visit] {
        let first = self.visit.wrapping_add(1);
        let end = end.visit.wrapping_add(usize::from(!end.on_knot)).max(first);
        &word[first..end]
    }
}

impl CleanedAncestry {
    /// Frozen piece in the proof recipe's original piece namespace.
    #[expect(
        clippy::indexing_slicing,
        reason = "piece identities are issued by this frozen ancestry and keep their original ordinal"
    )]
    fn piece(&self, id: usize) -> &Piece {
        &self.pieces[id]
    }

    /// Freeze directed original occurrences; do not retain the original topology.
    pub(super) fn new(
        source: &ExactSourceInventory,
        original: &ExactPartition<'_>,
        pieces: &[SourcePiece],
        live_roots: &[bool],
        active_rings: &[bool],
        evidence: Option<&RimEvidence>,
        grid: PlanarGrid,
    ) -> Result<Self> {
        let mut mapped = Vec::with_capacity(pieces.len());
        let polygons = pieces.iter().map(|piece| piece.polygon).collect();
        let mut anchors = BTreeMap::new();
        #[expect(
            clippy::indexing_slicing,
            reason = "every original span owner names a root in the live-root column"
        )]
        let root_is_live = |root: usize| live_roots[root];
        for piece in pieces {
            // An axial/collapsed shell proves absence for its whole member.
            // Its dependent holes need no separator map (in particular a
            // nonaxial hole cannot obstruct another source's valid drawing).
            if !super::ring_is_live(active_rings, source.polygon_rings_at(piece.polygon).start) {
                mapped.push(Piece {
                    arcs: Vec::new(),
                    conserved: None,
                    continued: None,
                });
                continue;
            }
            let mut arcs = Vec::with_capacity(piece.boundary.len());
            for &(atom, reversed) in &piece.boundary {
                let owners = original.owners(atom);
                let role = source
                    .member_ring_uses(owners, piece.polygon)
                    .map(|(ring, _)| evidence.map_or(FixedHole::Retained, |rims| rims.hole(ring)))
                    .find(|&role| role != FixedHole::Retained);
                if role == Some(FixedHole::Cancelled) {
                    continue;
                }
                let span = original.span_at(atom);
                let mut nodes = [span.start, span.end];
                if reversed {
                    nodes.swap(0, 1);
                }
                let mut live = owners
                    .iter()
                    .map(|&(root, _)| root as usize)
                    .filter(|&root| root_is_live(root) && role != Some(FixedHole::Separator))
                    .map(|root| {
                        let edge = *source.source_segment_at(root);
                        Ok((root, [
                            along(edge, original, nodes[0])?,
                            along(edge, original, nodes[1])?,
                        ]))
                    })
                    .collect::<Result<Vec<_>>>()?;
                live.sort_unstable_by_key(|(root, _)| *root);
                let mut anchor_point = |node: super::NodeId| -> Result<Position> {
                    let point = original.rational_xy(node)?;
                    if let std::collections::btree_map::Entry::Vacant(entry) = anchors.entry(node.0)
                    {
                        let [x, y] = &point;
                        entry.insert(Anchor {
                            literal: grid.exact_site([x, y])?.0,
                            fixed: [false; 2],
                        });
                    }
                    Ok(point)
                };
                let [start, end] = nodes;
                let points = [anchor_point(start)?, anchor_point(end)?];
                let mut collapse_axis = None;
                if live.is_empty() {
                    let mut fixed = [false; 2];
                    for &(owner, _) in owners {
                        if let Some(ring) = source.source_ring_at(owner as usize) {
                            let axes = evidence.map_or([false; 2], |rims| rims.axes(ring as usize));
                            for (fixed, axis) in fixed.iter_mut().zip(axes) {
                                *fixed |= axis;
                            }
                        }
                    }
                    // A surviving member's dead contributing boundary is
                    // confined by its own dropped axial hole. A collinear
                    // original ring has no occupied side and a dependent
                    // hole of a dead shell was already discharged above.
                    // A fixed nonaxial separator uses its fixed atom image,
                    // never a live co-carrier or an invented off-cell visit.
                    if role == Some(FixedHole::Separator) || fixed == [false; 2] {
                        fixed = [true; 2];
                    }
                    if let Some(axis) = ProofAxis::sole_fixed(fixed) {
                        let ordinate = |node: super::NodeId| {
                            axis.ordinate(Anchor::at(&anchors, node.0).literal)
                        };
                        let [first, last] = nodes;
                        if crate::geometry::same_topological_coordinate(
                            ordinate(first),
                            ordinate(last),
                        ) {
                            collapse_axis = Some(axis);
                        }
                    }
                    for node in nodes {
                        let anchor = anchors.get_mut(&node.0).expect("frozen anchor");
                        for (anchor, fixed) in anchor.fixed.iter_mut().zip(fixed) {
                            *anchor |= fixed;
                        }
                    }
                }
                let [[ax, ay], [bx, by]] = points;
                let direction = [ax.try_cmp(&bx)?, ay.try_cmp(&by)?];
                arcs.push(Arc {
                    nodes: nodes.map(|node| node.0),
                    collapse_axis,
                    live,
                    direction,
                });
            }
            mapped.push(Piece {
                arcs,
                conserved: None,
                continued: None,
            });
        }
        // Compute this only after every incident dead arc has constrained its
        // anchors. Between two attachments, the live word is monotone on
        // each coordinate, so it cannot leave a line containing both ends.
        // A dead arc is the chord between its anchors and has the same bound.
        let axially_confined = mapped
            .iter()
            .map(|piece| {
                let Some(first) = piece.arcs.first() else {
                    return true; // A dead shell contributes no boundary.
                };
                ProofAxis::ALL.into_iter().any(|axis| {
                    let Some(value) = Anchor::at(&anchors, first.nodes[0]).pinned_ordinate(axis)
                    else {
                        return false;
                    };
                    piece.arcs.iter().all(|arc| {
                        arc.nodes.iter().all(|node| {
                            Anchor::at(&anchors, *node).pinned_ordinate(axis) == Some(value)
                        })
                    })
                })
            })
            .collect();
        let mut protected = original
            .point_nodes
            .iter()
            .map(|node| node.0)
            .filter(|node| anchors.contains_key(node))
            .collect::<BTreeSet<_>>();
        for (i, span) in original.spans.iter().enumerate() {
            let nodes = [span.start.0, span.end.0];
            if nodes.iter().any(|node| anchors.contains_key(node))
                && original
                    .owners(i)
                    .iter()
                    .any(|&(root, _)| root_is_live(root as usize))
            {
                protected.extend(nodes.into_iter().filter(|node| anchors.contains_key(node)));
            }
        }
        Ok(Self {
            pieces: mapped,
            polygons,
            caps: BTreeMap::new(),
            anchors,
            protected,
            relative_cuts: None,
            junction_cuts: BTreeSet::new(),
            axially_confined,
            grid,
        })
    }

    /// Qualify the full two-sided source component, not an unfinished
    /// placement. The caller supplies the existing fixed positive germ proof
    /// for an original boundary atom of the indispensable piece.
    pub(super) fn required_confined_port(
        &self,
        source: &ExactSourceInventory,
        full: &ExactPartition<'_>,
        drawing: &RetainedDrawing,
        pieces: [&SourcePiece; 2],
        shell: u32,
        rim: u32,
        words: &[super::LineWord],
        retired: impl Fn(usize) -> bool,
        indispensable: impl Fn(&SourcePiece) -> Result<bool>,
    ) -> Result<Option<ConfinedPort>> {
        let Some(hosts) = SewnHostRoster::new(full, drawing) else {
            return Ok(None);
        };
        let mut hole = None;
        let mut site = None;
        let mut contour = BTreeSet::new();
        let mut confined = BTreeSet::new();
        let mut collar_atoms = BTreeSet::new();
        let mut trace_side = |piece: &SourcePiece| -> Result<_> {
            let mut ambient = None;
            let mut turns = BTreeMap::<u32, i32>::new();
            let mut live = Vec::new();
            for &(atom, reversed) in &piece.boundary {
                let dart = hosts.dart(atom, reversed);
                let [(root, _)] = full.owners(atom) else {
                    return Ok(None);
                };
                let root = *root as usize;
                let span = full.span_at(atom);
                let [a, b] = if reversed {
                    [span.end, span.start]
                } else {
                    [span.start, span.end]
                };
                match source.source_ring_at(root) {
                    Some(ring) if ring == shell => live.push((atom, dart, a, b, root)),
                    Some(ring) if ring == rim => {
                        let [outside, inside] = hosts.sides(dart);
                        if inside == 0
                            || inside == outside
                            || hole.replace(inside).is_some_and(|old| old != inside)
                            || ambient.replace(outside).is_some_and(|old| old != outside)
                            || !contour.insert(dart.twin())
                        {
                            return Ok(None);
                        }
                        for node in [a, b] {
                            let Some(anchor) = self.anchors.get(&node.0) else {
                                return Ok(None);
                            };
                            if anchor.fixed != [true; 2]
                                || site
                                    .replace(anchor.literal)
                                    .is_some_and(|old| old != anchor.literal)
                            {
                                return Ok(None);
                            }
                            confined.insert(node.0);
                        }
                        for (node, direction) in [(a, 1), (b, -1)] {
                            let count = turns.entry(node.0).or_default();
                            *count = count.wrapping_add(direction);
                        }
                    },
                    _ => return Ok(None),
                }
            }
            let Some(ambient) = ambient else {
                return Ok(None);
            };
            let mut cut = Vec::new();
            for (atom, dart, a, b, root) in live {
                for (node, sign, opposite) in [(a, 1, -1), (b, -1, 1)] {
                    let Some(&turn) = turns.get(&node.0) else {
                        continue;
                    };
                    if turn != opposite || hosts.sides(dart) != [ambient, 0] {
                        return Ok(None);
                    }
                    collar_atoms.insert(atom);
                    cut.push((node, root, sign));
                }
            }
            let [(a, ar, asign), (b, br, bsign)] = cut.as_slice() else {
                return Ok(None);
            };
            if a == b
                || ar == br
                || asign == bsign
                || turns.values().filter(|&&count| count != 0).count() != 2
            {
                return Ok(None);
            }
            Ok(Some((ambient, [(*a, *ar), (*b, *br)])))
        };
        let [first, second] = pieces;
        let Some((first_sector, mut first_collar)) = trace_side(first)? else {
            return Ok(None);
        };
        let Some((second_sector, mut second_collar)) = trace_side(second)? else {
            return Ok(None);
        };
        let (Some(hole), Some(site)) = (hole, site) else {
            return Ok(None);
        };
        if first_sector == second_sector || hosts.has_explicit_point_in(&confined) {
            return Ok(None);
        }
        let Some(closed) = hosts.close_face(
            source,
            words,
            self.grid,
            hole,
            contour.clone(),
            site,
            |_| None,
            retired,
        )?
        else {
            return Ok(None);
        };
        // Every incident span is covered by an oriented rim, an exact
        // live collar, or a fully charged original hosted wire.
        if full.spans.iter().enumerate().any(|(i, span)| {
            let dart = hosts.dart(i, false);
            [span.start, span.end]
                .iter()
                .any(|node| confined.contains(&node.0))
                && !contour.contains(&dart)
                && !contour.contains(&dart.twin())
                && !collar_atoms.contains(&i)
                && !closed.extras.contains(&i)
        }) {
            return Ok(None);
        }
        // Both boundary slices terminate at the same two exact cuts, with
        // no further live departure inside the removed component.
        first_collar.sort_unstable_by_key(|(node, root)| (node.0, *root));
        second_collar.sort_unstable_by_key(|(node, root)| (node.0, *root));
        if first_collar != second_collar || (!indispensable(first)? && !indispensable(second)?) {
            return Ok(None);
        }
        if self.grid.proof_axis_bounds(0, site.x)?.is_none()
            || self.grid.proof_axis_bounds(1, site.y)?.is_none()
        {
            return Ok(None);
        }
        let [(a, ar), (b, br)] = first_collar;
        Ok(Some(ConfinedPort {
            site,
            clips: [
                (ar, along(*source.source_segment_at(ar), full, a)?),
                (br, along(*source.source_segment_at(br), full, b)?),
            ],
        }))
    }

    /// Remove a connected set of complete zero-image excluded contours at
    /// one unmarked cut on a surviving root. This is a proof recipe only;
    /// both original source collars must belong to the same ambient side.
    pub(super) fn confined_tangent_faces(
        &mut self,
        source: &ExactSourceInventory,
        original: &super::OriginalAdmission<'_>,
        pieces: &[SourcePiece],
        words: &[super::LineWord],
        active: &[bool],
    ) -> Result<bool> {
        let Some(rims) = &original.rims else {
            return Ok(false);
        };
        let evidence = &rims.evidence;
        if !evidence.has_inactive_confined_rim(active) {
            return Ok(false);
        }
        let full = &original.full;
        let Some(hosts) = SewnHostRoster::new(full, original.drawing()?) else {
            return Ok(false);
        };
        let faces = |atom, reversed| hosts.sides(hosts.dart(atom, reversed));
        // The inactive rim is still a separator in this proof recipe; only
        // independently absent whole owners may change the surrounding host.
        let absent = (0..source.polygon_count())
            .map(|polygon| premark_confined_owner(source, active, evidence, polygon))
            .collect::<Vec<_>>();
        #[expect(
            clippy::indexing_slicing,
            reason = "the source polygon lookup and absent column share the full member roster"
        )]
        let withdrawn = |root: usize| {
            matches!(super::LineWord::at(words, root), super::LineWord::Dropped)
                && source
                    .polygon_for_edge(root)
                    .is_some_and(|polygon| absent[polygon])
        };
        let quotient = std::cell::OnceCell::new();
        let same_host = |a: u32, b: u32| {
            a == b || {
                let classes = quotient.get_or_init(|| hosts.effective_hosts(withdrawn));
                classes.class(a) == classes.class(b)
            }
        };
        let mut edits = Vec::new();
        for (id, original) in pieces.iter().enumerate() {
            let rings = source.polygon_rings_at(original.polygon);
            if !super::ring_is_live(active, rings.start) {
                continue;
            }
            let boundary: BTreeMap<_, _> = original.boundary.iter().copied().collect();
            // Source selection emits at most one occupied-side dart per
            // physical atom. Do not discard multiplicity if that changes.
            if boundary.len() != original.boundary.len() {
                continue;
            }
            let mut caps = Vec::new();
            let mut pending = BTreeMap::new();
            for (&atom, &reversed) in &boundary {
                let [(root, _)] = full.owners(atom) else {
                    continue;
                };
                let Some(ring) = source.source_ring_at(*root as usize).map(|r| r as usize) else {
                    continue;
                };
                if rings.contains(&ring)
                    && !super::ring_is_live(active, ring)
                    && evidence.confined(ring)
                {
                    pending.insert(atom, reversed);
                }
            }
            let mut remove = BTreeSet::new();
            'component: while let Some((first, reversed)) = pending.pop_first() {
                let mut component = vec![(first, reversed)];
                let mut nodes = BTreeSet::new();
                let mut incident = BTreeSet::new();
                let mut cursor = 0_usize;
                while let Some(&(atom, _)) = component.get(cursor) {
                    cursor = cursor.wrapping_add(1);
                    for node in hosts.atom_sites(atom) {
                        if nodes.insert(node) {
                            for dart in hosts.incident_darts(node) {
                                let neighbor = hosts.atom(dart);
                                incident.insert(neighbor);
                                if let Some(reversed) = pending.remove(&neighbor) {
                                    component.push((neighbor, reversed));
                                }
                            }
                        }
                    }
                }
                let [ambient, _] = faces(first, reversed);
                let literal = Anchor::at(&self.anchors, full.span_at(first).start.0).literal;
                let mut contours = BTreeMap::<u32, BTreeSet<SewnDart>>::new();
                for &(atom, reversed) in &component {
                    let [left, hole] = faces(atom, reversed);
                    let span = full.span_at(atom);
                    if left != ambient
                        || hole == ambient
                        || [span.start, span.end].iter().any(|node| {
                            hosts.has_explicit_point(*node)
                                || Anchor::at(&self.anchors, node.0).literal != literal
                        })
                    {
                        continue 'component;
                    }
                    contours
                        .entry(hole)
                        .or_default()
                        .insert(hosts.dart(atom, !reversed));
                    incident.remove(&atom);
                }
                let mut cap = Vec::new();
                for (hole, contour) in contours {
                    let Some(closed) = hosts.close_face(
                        source,
                        words,
                        self.grid,
                        hole,
                        contour,
                        literal,
                        |dart| {
                            let atom = hosts.atom(dart);
                            if boundary.contains_key(&atom) {
                                return None;
                            }
                            // A buried range is usable only if an inactive same-
                            // member rim and exactly one live shell root own it.
                            let mut live_root = None;
                            let mut inactive = false;
                            for &(root, _) in full.owners(atom) {
                                let root = root as usize;
                                if withdrawn(root) {
                                    continue;
                                }
                                let ring = source.source_ring_at(root)? as usize;
                                if !rings.contains(&ring) {
                                    return None;
                                }
                                if !super::ring_is_live(active, ring) && evidence.confined(ring) {
                                    inactive = true;
                                } else if ring != rings.start
                                    || !matches!(
                                        super::LineWord::at(words, root),
                                        super::LineWord::Spans(_)
                                    )
                                    || live_root.replace(root).is_some()
                                {
                                    return None;
                                }
                            }
                            live_root.filter(|_| inactive)
                        },
                        withdrawn,
                    )?
                    else {
                        continue 'component;
                    };
                    cap.extend(closed.continuations);
                    for atom in closed.extras {
                        incident.remove(&atom);
                    }
                }
                let mut external = Vec::new();
                for atom in incident {
                    if full
                        .owners(atom)
                        .iter()
                        .all(|&(root, _)| withdrawn(root as usize))
                        && hosts.confined_atom(atom, self.grid, literal)?
                    {
                        continue;
                    }
                    external.push(atom);
                }
                let [a, b] = external.as_slice() else {
                    continue;
                };
                let (a, b) = (*a, *b);
                let (Some(&ar), Some(&br)) = (boundary.get(&a), boundary.get(&b)) else {
                    continue;
                };
                let oriented = |atom, reverse| hosts.ends(hosts.dart(atom, reverse));
                let [left, background] = faces(a, ar);
                let [other_left, other_background] = faces(b, br);
                if !same_host(left, ambient)
                    || same_host(background, ambient)
                    || !same_host(other_left, ambient)
                    || !same_host(other_background, background)
                    || component.iter().any(|&(atom, reversed)| {
                        let [_, excluded] = faces(atom, reversed);
                        same_host(excluded, background)
                    })
                {
                    continue;
                }
                let live_root = |atom| {
                    let mut owners = full
                        .owners(atom)
                        .iter()
                        .map(|&(root, _)| root as usize)
                        .filter(|&root| !withdrawn(root));
                    let (Some(root), None) = (owners.next(), owners.next()) else {
                        return None;
                    };
                    Some(root)
                };
                let Some(root) = live_root(a) else {
                    continue;
                };
                if live_root(b) != Some(root) {
                    continue;
                }
                let super::LineWord::Spans(uses) = super::LineWord::at(words, root) else {
                    continue;
                };
                let x = hosts.range(source, hosts.dart(a, ar), root)?;
                let y = hosts.range(source, hosts.dart(b, br), root)?;
                let mut by_start = BTreeMap::new();
                for interval in cap {
                    if interval.root != root
                        || !same_host(interval.hosts[1], background)
                        || by_start.insert(interval.ends[0].0, interval).is_some()
                    {
                        continue 'component;
                    }
                }
                let mut joins = None;
                for (before, after) in [(&x, &y), (&y, &x)] {
                    let start = before.ends[1];
                    let end = after.ends[0];
                    let mut node = start;
                    for _ in 0..by_start.len() {
                        let Some(next) = by_start.get(&node.0) else {
                            break;
                        };
                        node = next.ends[1];
                    }
                    if node != end || (start == end) != by_start.is_empty() {
                        continue;
                    }
                    let lo = &before.clocks[1];
                    let hi = &after.clocks[0];
                    let direction = before.clocks[0].try_cmp(lo)?;
                    if direction.is_eq() || hi.try_cmp(&after.clocks[1])? != direction {
                        continue;
                    }
                    if start != end {
                        let mut node = start;
                        for _ in 0..by_start.len() {
                            let Some(next) = by_start.get(&node.0) else {
                                continue 'component;
                            };
                            if next.clocks[0].try_cmp(&next.clocks[1])? != direction {
                                continue 'component;
                            }
                            node = next.ends[1];
                        }
                    }
                    let mut interior = false;
                    for use_ in uses {
                        let [lower, upper] = use_.root_limits();
                        if lower.try_cmp(lo)?.is_lt()
                            && lo.try_cmp(upper)?.is_lt()
                            && lower.try_cmp(hi)?.is_lt()
                            && hi.try_cmp(upper)?.is_lt()
                        {
                            interior = true;
                            break;
                        }
                    }
                    if interior {
                        joins = Some(([start, end], [lo.clone(), hi.clone()]));
                        break;
                    }
                }
                let Some((nodes, clocks)) = joins else {
                    continue;
                };
                if nodes[0] != nodes[1] {
                    caps.push(Arc {
                        nodes: nodes.map(|n| n.0),
                        collapse_axis: None,
                        live: vec![(root, clocks)],
                        direction: [Ordering::Equal; 2],
                    });
                }
                remove.extend(
                    component
                        .into_iter()
                        .map(|(atom, reversed)| oriented(atom, reversed).map(|n| n.0)),
                );
            }
            if !remove.is_empty() {
                let mut removed = 0_usize;
                let kept: Vec<_> = self
                    .piece(id)
                    .dead(true)
                    .filter(|arc| {
                        let remove = remove.contains(&arc.nodes);
                        removed = removed.wrapping_add(usize::from(remove));
                        !remove
                    })
                    .collect();
                if removed == remove.len() {
                    edits.push((id, kept, caps));
                }
            }
        }
        // Discovery never mutates the projection inputs. Commit only complete
        // per-piece edits after all independently eligible faces are covered.
        let prepared = !edits.is_empty();
        for (piece, kept, caps) in edits {
            #[expect(
                clippy::indexing_slicing,
                reason = "qualified edits refer to exactly this frozen piece column"
            )]
            let recipe = &mut self.pieces[piece];
            recipe.conserved = Some(kept);
            if !caps.is_empty() {
                self.caps.insert(piece, caps);
            }
        }
        Ok(prepared)
    }

    /// Roll back an unsuccessful speculative first conserved projection.
    /// The ordered arcs and original anchors were never changed.
    pub(super) fn clear_conserved(&mut self) {
        self.caps.clear();
        self.relative_cuts = None;
        self.junction_cuts.clear();
        for piece in &mut self.pieces {
            piece.conserved = None;
            piece.continued = None;
        }
    }

    /// Prepare alternate proof words only when ordered recourse did not finish.
    pub(super) fn prepare_conserved(
        &mut self,
        active_mark: impl Fn(usize, &ExactRational) -> Result<bool>,
    ) -> Result<()> {
        if self.relative_cuts.is_some() {
            return Ok(());
        }
        for piece in &mut self.pieces {
            piece.conserve_dead(&self.anchors, &self.protected);
        }
        let retained_dead = self
            .pieces
            .iter()
            .flat_map(|piece| piece.dead(true))
            .flat_map(|arc| arc.nodes)
            .collect();
        for (id, piece) in self.pieces.iter_mut().enumerate() {
            let caps = self.caps.get(&id).map_or_default(Vec::as_slice);
            piece.continue_live(&retained_dead, caps, &active_mark)?;
        }
        // A relative cut has actual live source intervals and a remaining
        // original piece boundary on one fixed collapse line. An authored
        // live/point event, another collapse axis, or an unidentified dead
        // arc retains the stronger literal-ownership obligation.
        let mut cuts = retained_dead;
        let mut axes = BTreeMap::<u32, Option<[bool; 2]>>::new();
        for arc in self.pieces.iter().flat_map(|piece| piece.dead(true)) {
            for node in arc.nodes {
                let seen = axes.entry(node).or_insert(Some([false; 2]));
                if let Some(axis) = arc.collapse_axis {
                    if let Some(seen) = seen {
                        *axis.at_mut(seen) = true;
                    }
                } else {
                    *seen = None;
                }
                if Anchor::at(&self.anchors, node)
                    .slide_axis()
                    .map(ProofAxis::other)
                    != arc.collapse_axis
                    || arc.collapse_axis.is_none()
                {
                    cuts.remove(&node);
                }
            }
        }
        let mut live = BTreeSet::new();
        let mut marked = BTreeSet::new();
        for arc in self.pieces.iter().flat_map(|piece| piece.live(true)) {
            for (root, clocks) in &arc.live {
                for (node, clock) in arc.nodes.into_iter().zip(clocks) {
                    if axes.contains_key(&node) {
                        live.insert(node);
                        if active_mark(*root, clock)? {
                            marked.insert(node);
                        }
                    }
                }
            }
        }
        cuts.retain(|node| live.contains(node) && !marked.contains(node));
        self.relative_cuts = Some(cuts);
        self.junction_cuts = axes
            .into_iter()
            .filter_map(|(node, axes)| {
                (axes == Some([true; 2]) && live.contains(&node) && !marked.contains(&node))
                    .then_some(node)
            })
            .collect();
        Ok(())
    }

    /// Authored source clocks that can change a proof attachment's bracket.
    pub(super) fn clocks(&self) -> impl Iterator<Item = (usize, &ExactRational)> {
        self.pieces
            .iter()
            .flat_map(|piece| &piece.arcs)
            .flat_map(|arc| &arc.live)
            .flat_map(|(root, clocks)| clocks.iter().map(|clock| (*root, clock)))
    }

    /// Reciprocal trials reuse zero current only from complete, pinned live
    /// boundary arcs, not from a cleaned proof transfer or a moved port.
    pub(super) fn has_pinned_live_boundary(&self, id: usize) -> bool {
        self.caps.is_empty()
            && self.piece(id).arcs.iter().all(|arc| {
                !arc.live.is_empty()
                    && arc.nodes.iter().all(|node| {
                        Anchor::at(&self.anchors, *node).slide_axis().is_none()
                            && !self.junction_cuts.contains(node)
                    })
            })
    }

    /// A lost piece can have a fixed zero current on several carriers, not
    /// just a single collapse axis. Use immutable root clips and mandatory
    /// native marks, never recovery visits or proof placement, to bound it.
    pub(super) fn fixed_zero_piece(
        &self,
        source: &ExactSourceInventory,
        routes: &[Vec<Visit>],
        id: usize,
    ) -> Result<bool> {
        if !self.caps.is_empty()
            || self
                .pieces
                .iter()
                .any(|piece| piece.dead(false).any(|arc| arc.collapse_axis.is_some()))
        {
            // Relative or split ports may change the projected current.
            return Ok(false);
        }
        let piece = self.piece(id);
        let mut strokes = Vec::new();
        for arc in &piece.arcs {
            let [a, b] = arc.nodes.map(|node| Anchor::at(&self.anchors, node));
            if a.slide_axis().is_some() || b.slide_axis().is_some() {
                return Ok(false);
            }
            let (a, b) = (a.literal, b.literal);
            let [(root, clocks)] = arc.live.as_slice() else {
                if arc.live.is_empty() && a == b {
                    continue;
                }
                return Ok(false);
            };
            // The clip must stay fixed even if a different proof can
            // continue across a dead-only subdivision. Its endpoint sites
            // must have independent native marks on this original root.
            if [a, b].iter().any(|&site| {
                !root_visits(routes, *root).iter().any(|visit| {
                    visit.site == site && matches!(visit.event, Some(super::ContactId::Mark(_)))
                })
            }) {
                return Ok(false);
            }
            if a == b {
                continue;
            }
            let carrier = *source.source_segment_at(*root);
            let limits = super::ordered(clocks)?;
            let reversed = clocks[0].try_cmp(&clocks[1])?.is_gt();
            let inside = |site: XY| {
                (a.x.min(b.x)..=a.x.max(b.x)).contains(&site.x)
                    && (a.y.min(b.y)..=a.y.max(b.y)).contains(&site.y)
            };
            let mut cursor = a;
            for visit in iter_in_direction(root_visits(routes, *root).iter(), !reversed) {
                let site = visit.site;
                if !matches!(visit.event, Some(super::ContactId::Mark(_)))
                    || site == a
                    || site == b
                    || site == cursor
                    || !inside(site)
                {
                    continue;
                }
                // A distinct literal between the two pinned endpoint
                // literals has its entire preimage in the source clip,
                // independently of which exact clocks the visits use.
                if !super::fixed_link(self.grid, carrier, limits, [cursor, site])? {
                    return Ok(false);
                }
                strokes.push(super::Segment {
                    start: cursor,
                    end: site,
                });
                cursor = site;
            }
            if !super::fixed_link(self.grid, carrier, limits, [cursor, b])? {
                return Ok(false);
            }
            strokes.push(super::Segment {
                start: cursor,
                end: b,
            });
        }
        super::current_cancels(strokes)
    }

    /// Review every represented attachment against the very same native
    /// drawing. Settle support and mark authority separately: a ceiling
    /// closes support competition, but another layout can still supply a
    /// stronger zero-chain/readmission proof for that same mask.
    pub(super) fn review_candidate(
        &self,
        routes: &[Vec<Visit>],
        conserved: bool,
        source: &ExactSourceInventory,
        drawing: &RetainedDrawing,
        support: &OriginalSupport,
        authorize: impl Fn(&PieceSupport) -> Result<super::CleanedPublication>,
    ) -> Result<Option<DrawingConflict>> {
        let mut evidence = LayoutSupport::default();
        let mut vacant = BTreeMap::new();
        let mut layouts = (conserved && !self.junction_cuts.is_empty())
            .then(|| JunctionLayouts::after_unsplit(&self.junction_cuts));
        let mut review = |layout: &BTreeMap<u32, ProofAxis>,
                          mut layouts: Option<&mut JunctionLayouts>|
         -> Result<_> {
            let reference = match self.project(routes, conserved, layout, |node| {
                if let Some(layouts) = layouts.as_deref_mut() {
                    layouts.reject(node);
                }
            })? {
                Ok(reference) => reference,
                Err(nominations) => return Ok(Err(nominations)),
            };
            let Some(report) = reference.conflict(source, drawing, support)? else {
                return Ok(Err(Vec::new()));
            };
            match authorize(&report)? {
                super::CleanedPublication::Native => return Ok(Ok(None)),
                super::CleanedPublication::Readmit(retired) => {
                    return Ok(Ok(Some(DrawingConflict::WithdrawPolygons(retired))));
                },
                super::CleanedPublication::Paired(trials) => {
                    return Ok(Ok(Some(DrawingConflict::PairedLossProfiles(trials))));
                },
                super::CleanedPublication::Pending => {},
            }
            evidence.record(report, |id| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the report is classified over these same original proof pieces"
                )]
                let (confined, polygon) = (self.axially_confined[id], self.polygons[id]);
                confined
                    || *vacant.entry(polygon).or_insert_with_key(|&polygon| {
                        let occupied = support.polygons.support(
                            &support.rows,
                            polygon,
                            source.polygon_operand_at(polygon) as usize,
                        );
                        (0..drawing.cells.face_count()).all(|face| !occupied.face(face as u32))
                    })
            });
            Ok(Err(Vec::new()))
        };
        let original = match review(&BTreeMap::new(), layouts.as_mut())? {
            Ok(authorized) => return Ok(authorized),
            Err(nominations) => nominations,
        };
        if let Some(mut layouts) = layouts {
            while let Some(splits) = layouts.advance() {
                if let Ok(authorized) = review(&splits, Some(&mut layouts))? {
                    return Ok(authorized);
                }
            }
        }
        Ok(Some(match evidence {
            LayoutSupport::NoWitness if original.is_empty() => DrawingConflict::Uncertified,
            LayoutSupport::NoWitness => DrawingConflict::Unfinished(original),
            evidence @ (LayoutSupport::Open(_) | LayoutSupport::Ceiling(_)) => {
                DrawingConflict::LayoutLoss {
                    evidence,
                    nominations: original,
                }
            },
        }))
    }

    /// Reconcile identity and order across all attachments before forming any
    /// proof chain. Two source clocks may map to the same point, never invert.
    /// The rejection callback names only attachment failures independent of
    /// every other junction's choice on these fixed routes.
    fn project<F: FnMut(u32)>(
        &self,
        routes: &[Vec<Visit>],
        conserved: bool,
        splits: &BTreeMap<u32, ProofAxis>,
        mut reject_attachment: F,
    ) -> Result<std::result::Result<Reference<'_>, Vec<Nomination>>> {
        if conserved
            && self
                .caps
                .iter()
                .any(|(&id, caps)| !caps.is_empty() && self.piece(id).continued.is_none())
        {
            return Ok(Err(Vec::new()));
        }
        let mut by_root = BTreeMap::<usize, Vec<(&ExactRational, u32)>>::new();
        for piece in &self.pieces {
            for arc in piece.live(conserved) {
                for (root, clocks) in &arc.live {
                    by_root
                        .entry(*root)
                        .or_default()
                        .extend(clocks.iter().zip(arc.nodes));
                }
            }
        }
        let junction = |node| {
            if splits.contains_key(&node) {
                ProofPort::Junction(node)
            } else {
                ProofPort::Live(node)
            }
        };
        let mut domains = BTreeMap::<ProofPort, Domain>::new();
        let mut uses = BTreeMap::new();
        let mut orders = Vec::new();
        let mut pending = Vec::new();
        let mut failed = false;
        for (root, mut nominations) in by_root {
            try_sort_by(&mut nominations, |(a, _), (b, _)| a.try_cmp(b))?;
            let word = root_visits(routes, root);
            let mut last: Option<(ProofPort, usize)> = None;
            for (clock, node) in nominations {
                use std::collections::btree_map::Entry;

                if uses.contains_key(&(root, node)) {
                    continue;
                }
                let anchor = Anchor::at(&self.anchors, node);
                let authority = if conserved {
                    splits
                        .get(&node)
                        .copied()
                        .or_else(|| {
                            self.relative_cuts
                                .as_ref()
                                .filter(|cuts| cuts.contains(&node))
                                .and_then(|_| anchor.slide_axis().map(ProofAxis::other))
                        })
                        .map_or(AttachmentDomain::OwnedCell, AttachmentDomain::RelativeAxis)
                } else {
                    AttachmentDomain::OwnedCell
                };
                let Some(binding) = anchor.domain(word, clock, self.grid, authority)? else {
                    let mut relative_axis = false;
                    if authority == AttachmentDomain::OwnedCell {
                        for axis in ProofAxis::ALL
                            .into_iter()
                            .filter(|&axis| *axis.at(&anchor.fixed))
                        {
                            relative_axis |= anchor
                                .domain(
                                    word,
                                    clock,
                                    self.grid,
                                    AttachmentDomain::RelativeAxis(axis),
                                )?
                                .is_some();
                        }
                    }
                    nominate(root, word, clock, relative_axis, &mut pending)?;
                    reject_attachment(node);
                    failed = true;
                    continue;
                };
                let port = ProofPort::Live(node);
                match domains.entry(port) {
                    Entry::Occupied(mut entry) => {
                        if !intersect(entry.get_mut(), &binding.domain)? {
                            nominate(root, word, clock, false, &mut pending)?;
                            reject_attachment(node);
                            failed = true;
                        }
                    },
                    Entry::Vacant(entry) => {
                        entry.insert(binding.domain);
                    },
                }
                if let Some((previous, link)) = last
                    && link == binding.link.ordinal
                    && let Some(after) = binding.link.end
                {
                    let before = binding.link.start;
                    let axis = if crate::geometry::same_topological_coordinate(
                        before.site.x,
                        after.site.x,
                    ) {
                        ProofAxis::Y
                    } else {
                        ProofAxis::X
                    };
                    let a = exact(before.site);
                    let b = exact(after.site);
                    if axis.at(&a).try_cmp(axis.at(&b))?.is_gt() {
                        orders.push((port, previous, axis));
                    } else {
                        orders.push((previous, port, axis));
                    }
                }
                last = Some((port, binding.link.ordinal));
                uses.insert((root, node), (binding.link, clock, word));
            }
        }
        if failed {
            return Ok(Err(pending));
        }
        for piece in &self.pieces {
            for arc in piece.dead(conserved) {
                let [a, b] = arc.nodes.map(junction);
                for port in [a, b] {
                    if let std::collections::btree_map::Entry::Vacant(entry) = domains.entry(port) {
                        // Proof-only vertices retained in this chain still
                        // need one simultaneous placement in their cells.
                        let Some(domain) =
                            Anchor::at(&self.anchors, port.node()).proof_domain(self.grid)?
                        else {
                            return Ok(Err(Vec::new()));
                        };
                        entry.insert(domain);
                    }
                }
                for (axis, direction) in ProofAxis::ALL.into_iter().zip(arc.direction) {
                    if !direction.is_gt() {
                        orders.push((a, b, axis));
                    }
                    if !direction.is_lt() {
                        orders.push((b, a, axis));
                    }
                }
            }
        }
        let points = match solve_domains(domains, &orders)? {
            Ok(points) => points,
            Err(OrderConflict(anchors)) => {
                // A failed order is a conflict in this drawing, not proof of
                // loss. Nominate links at the originating pins, even when the
                // conflicting bounds meet several dormant vertices away.
                for ((root, node), (_, clock, word)) in uses {
                    if anchors.iter().any(|port| port.node() == node) {
                        nominate(root, word, clock, false, &mut pending)?;
                    }
                }
                return Ok(Err(pending));
            },
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "a successful assignment contains each admitted live or separate junction port"
        )]
        let solved = |port: ProofPort| &points[&port];
        let mut by_occurrence = BTreeMap::new();
        for ((root, node), (link, ..)) in uses {
            let p = solved(ProofPort::Live(node));
            let at_start = equal(p, &exact(link.start.site))?;
            by_occurrence.insert(
                (root, node),
                if !at_start
                    && let Some(end) = link.end
                    && equal(p, &exact(end.site))?
                {
                    RouteStation {
                        visit: link.ordinal.strict_add(1),
                        on_knot: true,
                    }
                } else {
                    RouteStation {
                        visit: link.ordinal,
                        on_knot: at_start,
                    }
                },
            );
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "each live original contributor supplied both occurrence attachments to this proof"
        )]
        let station = |root: usize, node: u32| by_occurrence[&(root, node)];
        let mut segments = Vec::new();
        let mut transfers = Vec::new();
        for (piece, recipe) in self.pieces.iter().enumerate() {
            for arc in recipe.live(conserved) {
                let [start, end] = arc.nodes.map(|node| solved(ProofPort::Live(node)).clone());
                for (side, (node, live)) in arc.nodes.into_iter().zip([&start, &end]).enumerate() {
                    if let ProofPort::Junction(_) = junction(node) {
                        let dead = solved(junction(node));
                        if !equal(live, dead)? {
                            let ends = if side == 0 {
                                [dead, live]
                            } else {
                                [live, dead]
                            };
                            transfers.push((ends.map(Clone::clone), piece));
                        }
                    }
                }
                let mut agreed: Option<Vec<Position>> = None;
                for (root, [start_clock, end_clock]) in &arc.live {
                    let reverse = start_clock.try_cmp(end_clock)?.is_gt();
                    let [a, b] = arc.nodes;
                    let [an, bn] = if reverse { [b, a] } else { [a, b] };
                    let visits =
                        station(*root, an).interior(station(*root, bn), root_visits(routes, *root));
                    let mut word = vec![start.clone()];
                    for next in iter_in_direction(visits.iter(), !reverse)
                        .map(|visit| exact(visit.site))
                        .chain(std::iter::once(end.clone()))
                    {
                        if !equal(
                            word.last().expect("source interval starts at its anchor"),
                            &next,
                        )? {
                            word.push(next);
                        }
                    }
                    if let Some(before) = &agreed {
                        if word.len() != before.len() {
                            return Ok(Err(Vec::new()));
                        }
                        for (a, b) in word.iter().zip(before) {
                            if !equal(a, b)? {
                                return Ok(Err(Vec::new()));
                            }
                        }
                    } else {
                        agreed = Some(word);
                    }
                }
                if let Some(word) = agreed {
                    segments.extend(
                        word.array_windows::<2>()
                            .map(|edge| ((*edge).clone(), piece)),
                    );
                }
            }
            for arc in recipe.dead(conserved) {
                let [start, end] = arc.nodes.map(|node| solved(junction(node)).clone());
                for ((start, end), direction) in start.iter().zip(&end).zip(arc.direction) {
                    let order = start.try_cmp(end)?;
                    if !order.is_eq() && order != direction {
                        return Ok(Err(Vec::new()));
                    }
                }
                if !equal(&start, &end)? {
                    segments.push(([start, end], piece));
                }
            }
        }
        Ok(Ok(Reference {
            segments,
            transfers,
            polygons: &self.polygons,
            axially_confined: &self.axially_confined,
        }))
    }
}

#[cfg(test)]
impl CleanedAncestry {
    pub(super) fn assert_competing_split_support(
        &self,
        routes: &[Vec<Visit>],
        source: &ExactSourceInventory,
        drawing: &RetainedDrawing,
        support: &OriginalSupport,
        live: usize,
        dead: usize,
    ) {
        let live_piece = |confined| {
            self.polygons
                .iter()
                .zip(&self.axially_confined)
                .position(|(&polygon, &axial)| polygon == live && axial == confined)
                .unwrap()
        };
        let confined = live_piece(true);
        let lost = self
            .polygons
            .iter()
            .position(|&polygon| polygon == dead)
            .unwrap();
        let live_witness = live_piece(false);
        let splits = self
            .junction_cuts
            .iter()
            .map(|&node| (node, ProofAxis::X))
            .collect();
        let projected = || {
            self.project(routes, true, &splits, |_| {})
                .unwrap()
                .unwrap()
        };
        assert!(
            self.project(routes, true, &BTreeMap::new(), |_| {})
                .unwrap()
                .map_or(true, |layout| layout
                    .conflict(source, drawing, support)
                    .unwrap()
                    .is_none())
        );
        projected()
            .conflict(source, drawing, support)
            .unwrap()
            .unwrap()
            .assert_exceptions(&[confined], &[lost]);
        let mut wrong_polygons = self.polygons.clone();
        let host = &mut wrong_polygons[live_witness];
        *host = dead;
        let wrong_host = Reference {
            polygons: &wrong_polygons,
            ..projected()
        };
        assert!(
            wrong_host
                .conflict(source, drawing, support)
                .unwrap()
                .is_none()
        );
        let mut wrong_label = projected();
        for (_, id) in wrong_label
            .segments
            .iter_mut()
            .chain(&mut wrong_label.transfers)
        {
            if *id == confined {
                *id = live_witness;
            } else if *id == live_witness {
                *id = confined;
            }
        }
        assert!(
            wrong_label
                .conflict(source, drawing, support)
                .unwrap()
                .is_none()
        );

        // Withhold the independent mark certificate to isolate the exact
        // support decision on this same native partition. It attains the
        // bound but remains ineligible for publication or lossy replay.
        let result = self
            .review_candidate(routes, true, source, drawing, support, |_| {
                Ok(super::CleanedPublication::Pending)
            })
            .unwrap();
        let Some(DrawingConflict::LayoutLoss {
            evidence: LayoutSupport::Ceiling(witness),
            ..
        }) = result
        else {
            panic!("expected bounded support without mark authority: {result:?}");
        };
        witness.assert_exceptions(&[confined], &[lost]);
    }

    pub(super) fn assert_cross_axis_collar(&self, routes: &[Vec<Visit>], right_root: usize) {
        let splits = self
            .junction_cuts
            .iter()
            .map(|&node| (node, ProofAxis::X))
            .collect();
        let reference = self
            .project(routes, true, &splits, |_| {})
            .unwrap()
            .unwrap();
        let right = self
            .pieces
            .iter()
            .position(|piece| {
                piece
                    .live(true)
                    .any(|arc| arc.live.iter().any(|(root, _)| *root == right_root))
            })
            .unwrap();
        let absent = self
            .axially_confined
            .iter()
            .position(|&confined| confined)
            .unwrap();
        let left = (0..3).find(|&id| id != absent && id != right).unwrap();
        assert_eq!(reference.polygons, [reference.polygons[0]; 3]);
        let junction = exact(XY::new(1.0, 0.0));
        let exit = exact(XY::new(1.0, 1.5));
        assert!(reference.transfers.iter().any(|([a, b], piece)| {
            *piece == absent && equal(a, &exit).unwrap() && equal(b, &junction).unwrap()
        }));
        // Measure the pieces on the actual straight native shell, not the
        // exterior area of the proof collar and not just the output union.
        let shell = [(0.0, 0.0), (2.0, 3.0), (2.0, 5.0), (0.0, 2.0), (0.0, 0.0)]
            .map(|(x, y)| exact(XY::new(x, y)));
        let proof = DerivedPlanarDrawing::build_exact(
            reference
                .segments
                .into_iter()
                .chain(reference.transfers)
                .chain(shell.array_windows::<2>().map(|edge| (edge.clone(), 3)))
                .collect(),
            "cross-axis label oracle",
        )
        .unwrap();
        let cells = proof.cells();
        let conflict = super::piece_support::classify(
            cells,
            std::iter::repeat_n(0, 3),
            4,
            |span| {
                proof
                    .span_uses(span)
                    .iter()
                    .map(|binding| {
                        (
                            *proof.binding(binding.input),
                            if binding.reversed { -1 } else { 1 },
                        )
                    })
                    .collect()
            },
            |winds, _, face| winds.value(3, face) == -1,
            |winds| {
                let absence = super::piece_support::certify_transferred_pieces(
                    winds,
                    3,
                    (0..3).map(|piece| (piece, piece == absent)),
                )
                .unwrap();
                assert_eq!(absence, [absent]);
                let mut doubled = [0.0; 3];
                for span in 0..cells.span_count() {
                    let [a, b] = cells.span_nodes(span).map(|node| proof.witness(node));
                    let cross = a.x * b.y - a.y * b.x;
                    let dart = forward_dart(span);
                    for (boundary, sign) in [(dart, 1.0), (dart ^ 1, -1.0)] {
                        let face = cells.left_face(boundary);
                        if winds.value(3, face) == -1 {
                            for (piece, sum) in doubled.iter_mut().enumerate() {
                                if winds.value(piece, face) == -1 {
                                    *sum += sign * cross;
                                }
                            }
                        }
                    }
                }
                assert_eq!([doubled[absent], doubled[left], doubled[right]], [
                    0.0, 4.0, 4.0
                ]);
                Some(super::piece_support::TransferSupport {
                    members: [0].into(),
                    absent: absence,
                })
            },
            |_| false,
            |_, _| {},
        )
        .unwrap()
        .unwrap();
        conflict.assert_exceptions(&[absent], &[]);
    }

    /// Check that the actual proof assigns the same divider to two distinct
    /// original piece labels, with occupied-left orientation on both sides.
    pub(super) fn assert_opposed_separator(
        &self,
        routes: &[Vec<Visit>],
        left_root: usize,
        ends: [XY; 2],
    ) {
        let reference = self
            .project(routes, true, &BTreeMap::new(), |_| {})
            .unwrap()
            .unwrap();
        assert_eq!(reference.polygons.len(), 2);
        assert_eq!(reference.polygons[0], reference.polygons[1]);
        assert!(reference.axially_confined.iter().all(|value| !value));
        let left = self
            .pieces
            .iter()
            .position(|piece| {
                piece
                    .live(true)
                    .any(|arc| arc.live.iter().any(|(root, _)| *root == left_root))
            })
            .unwrap();
        let right = left ^ 1;
        let ends = ends.map(exact);
        let mut strokes = Vec::new();
        for (edge, piece) in &reference.segments {
            if equal(&edge[0], &ends[0]).unwrap() && equal(&edge[1], &ends[1]).unwrap() {
                strokes.push((*piece, false));
            } else if equal(&edge[0], &ends[1]).unwrap() && equal(&edge[1], &ends[0]).unwrap() {
                strokes.push((*piece, true));
            }
        }
        strokes.sort_unstable();
        let mut expected = [(left, false), (right, true)];
        expected.sort_unstable();
        assert_eq!(strokes, expected);
    }
}

/// Proof-only boundary chains. A collapsed separator may occur in opposite
/// directions in two chains even when both selected pieces share one native face.
pub(super) struct Reference<'a> {
    segments: Vec<([Position; 2], usize)>,
    /// Source-junction transfers, validated on the same exact proof cells.
    transfers: Vec<([Position; 2], usize)>,
    /// Borrow original member IDs instead of rebuilding them for each projection.
    polygons: &'a [usize],
    axially_confined: &'a [bool],
}

impl Reference<'_> {
    /// Check this candidate against the original-piece survival bound before
    /// Boolean selection. Other clock strata cannot lend a proof or fields.
    pub(super) fn conflict(
        self,
        source: &ExactSourceInventory,
        drawing: &RetainedDrawing,
        support: &OriginalSupport,
    ) -> Result<Option<super::piece_support::PieceSupport>> {
        let polygons = self.polygons;
        let count = polygons.len();
        #[expect(
            clippy::indexing_slicing,
            reason = "proof segments and transfer bindings retain labels in the original piece order"
        )]
        let member_of = |piece: usize| polygons[piece];
        let native = &drawing.cells;
        let transferred = self
            .transfers
            .iter()
            .map(|&(_, piece)| member_of(piece))
            .collect::<BTreeSet<_>>();
        let mut inputs = self
            .segments
            .into_iter()
            .map(|(ends, piece)| (ends, (piece, 1_i64, false)))
            .chain(
                self.transfers
                    .into_iter()
                    .map(|(ends, piece)| (ends, (piece, 1_i64, true))),
            )
            .collect::<Vec<_>>();
        // Transfer selected native member membership, not a snapped source
        // shell or hole, across the temporary proof subdivision.
        let mut members = polygons
            .iter()
            .map(|&polygon| (polygon, 0))
            .collect::<BTreeMap<_, _>>();
        // The native-member lanes follow the original-piece lanes in sorted
        // member order. There cannot be more members than allocated pieces.
        let lane_count = count.wrapping_add(members.len());
        for (lane, id) in (count..lane_count).zip(members.values_mut()) {
            *id = lane;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "member proof lanes are enrolled for every polygon in the piece roster"
        )]
        let member_lane = |polygon: usize| members[&polygon];
        let confinement = self.axially_confined;
        #[expect(
            clippy::indexing_slicing,
            reason = "the confinement column has one entry per original proof piece"
        )]
        let is_confined = |piece: usize| confinement[piece];
        for (&polygon, &id) in &members {
            let occupied = support.polygons.support(
                &support.rows,
                polygon,
                source.polygon_operand_at(polygon) as usize,
            );
            for span in 0..native.span_count() {
                let dart = (span as u32).wrapping_mul(2);
                let l = occupied.face(native.left_face(dart));
                let r = occupied.face(native.left_face(dart ^ 1));
                if l != r {
                    let ends = native
                        .span_nodes(span)
                        .map(|node| native.graph.site_xy(node));
                    inputs.push((ends.map(exact), (id, if l { 1_i64 } else { -1_i64 }, false)));
                }
            }
        }
        if inputs.is_empty() {
            return Ok(Some(super::piece_support::PieceSupport::zero_chains(
                count,
                is_confined,
            )));
        }
        let proof = DerivedPlanarDrawing::build_exact(inputs, "source piece ancestry")?;
        let cells = proof.cells();
        super::piece_support::classify(
            cells,
            self.polygons.iter().copied(),
            lane_count,
            |span| {
                proof
                    .span_uses(span)
                    .iter()
                    .map(|binding| {
                        let &(id, delta, _) = proof.binding(binding.input);
                        (
                            id,
                            if binding.reversed {
                                delta.wrapping_neg()
                            } else {
                                delta
                            },
                        )
                    })
                    .collect()
            },
            |winds, polygon, face| winds.value(member_lane(polygon), face) == -1,
            |winds| {
                if transferred.is_empty() {
                    return Some(super::piece_support::TransferSupport::default());
                }
                // A transfer is bookkeeping on inactive support only.
                // Check its subspans after exact noding against the same
                // native member that receives the labelled winding.
                for span in 0..cells.span_count() {
                    let dart = (span as u32).wrapping_mul(2);
                    let faces = [cells.left_face(dart), cells.left_face(dart ^ 1)];
                    for binding in proof.span_uses(span) {
                        let &(id, _, transfer) = proof.binding(binding.input);
                        if transfer
                            && faces
                                .iter()
                                .any(|&face| winds.value(member_lane(member_of(id)), face) != 0)
                        {
                            return None;
                        }
                    }
                }
                let mut absent = Vec::new();
                for &polygon in &transferred {
                    absent.extend(super::piece_support::certify_transferred_pieces(
                        winds,
                        member_lane(polygon),
                        polygons
                            .iter()
                            .zip(self.axially_confined)
                            .enumerate()
                            .filter_map(|(piece, (&owner, &confined))| {
                                (owner == polygon).then_some((piece, confined))
                            }),
                    )?);
                }
                Some(super::piece_support::TransferSupport {
                    members: transferred,
                    absent,
                })
            },
            is_confined,
            |_, _| {},
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_keep_node_order_without_selecting_a_branch() {
        let arcs = [[8, 9], [1, 2], [7, 8], [2, 3], [2, 4], [4, 5]];
        let joins = Piece::unbranched_joins(arcs.into_iter());
        assert!(joins.eq([(4, [4, 5]), (8, [2, 0])]));
    }

    #[test]
    fn collinear_proof_anchor_intersects_and_solves_closed_domains() {
        let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
        let edge = crate::geometry::Segment {
            start: XY::new(1.0, 0.0),
            end: XY::new(1.0, 2.0),
        };
        let visits = [ExactRational::zero(), ExactRational::one()]
            .map(|t| Visit::on_source(edge, t, grid).unwrap());
        let anchor = Anchor {
            literal: XY::new(1.0, 1.0),
            fixed: [true, false],
        };
        let mid = anchor
            .domain(
                &visits,
                &ExactRational::from_f64(0.5),
                grid,
                AttachmentDomain::OwnedCell,
            )
            .unwrap()
            .unwrap();
        assert!(mid.domain[1][0].closed && mid.domain[1][1].closed);
        let at_upper_wall = pin(exact(XY::new(1.0, 1.5)));
        let points = solve_domains(
            BTreeMap::from([(0, mid.domain), (1, at_upper_wall.clone())]),
            &[(1, 0, ProofAxis::Y)],
        )
        .unwrap()
        .unwrap();
        assert!(equal(&points[&0], &exact(XY::new(1.0, 1.5))).unwrap());

        let dormant = anchor.proof_domain(grid).unwrap().unwrap();
        assert!(dormant[1][0].closed && !dormant[1][1].closed);
        solve_domains(BTreeMap::from([(0, dormant), (1, at_upper_wall)]), &[(
            1,
            0,
            ProofAxis::Y,
        )])
        .unwrap()
        .unwrap_err();
    }

    #[test]
    fn relative_axis_cut_cannot_cross_an_intervening_protected_visit() {
        let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
        let edge = crate::geometry::Segment {
            start: XY::new(0.0, 0.0),
            end: XY::new(2.0, 8.0),
        };
        let visits = [0.0, 0.25, 0.375, 0.625, 1.0]
            .map(|t| Visit::on_source(edge, ExactRational::from_f64(t), grid).unwrap());
        let cut = Anchor {
            literal: XY::new(1.0, 3.0),
            fixed: [true, false],
        };
        let binding = cut
            .domain(
                &visits,
                &ExactRational::from_f64(5.0 / 16.0),
                grid,
                AttachmentDomain::RelativeAxis(ProofAxis::X),
            )
            .unwrap()
            .unwrap();
        assert_eq!(binding.link.end.unwrap().site, XY::new(1.0, 3.0));
        // The root also traverses (1,4), but only AFTER the protected
        // (1,3) visit. An earlier relative cut cannot use that support.
        let predecessor = pin(exact(XY::new(1.0, 4.0)));
        solve_domains(BTreeMap::from([(0, predecessor), (1, binding.domain)]), &[
            (0, 1, ProofAxis::Y),
        ])
        .unwrap()
        .unwrap_err();
    }

    #[test]
    fn dormant_anchors_must_satisfy_the_whole_order_chain() {
        let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
        let anchor = Anchor {
            literal: XY::new(1.0, 1.0),
            fixed: [true, false],
        };
        let dormant = anchor.proof_domain(grid).unwrap().unwrap();
        let domains = BTreeMap::from([
            (0, pin(exact(XY::new(1.0, 1.25)))),
            (1, dormant.clone()),
            (2, dormant),
            (3, pin(exact(XY::new(1.0, 1.125)))),
        ]);
        let orders = [
            (0, 1, ProofAxis::Y),
            (1, 2, ProofAxis::Y),
            (2, 3, ProofAxis::Y),
        ];
        for order in orders {
            solve_domains(domains.clone(), &[order]).unwrap().unwrap();
        }
        let OrderConflict(anchors) = solve_domains(domains, &orders).unwrap().unwrap_err();
        assert_eq!(anchors, [0, 3]);
    }
}
