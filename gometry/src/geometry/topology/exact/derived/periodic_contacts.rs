//! Original-to-grid periodic station groups and their directed route receipts.

use super::super::{
    ExactChartAtom, ExactQuotientKey, QuotientNodeId, SourceEdgeKind,
    compare_quotient_keys_with_work, quotient_key_with_work,
};
use super::periodic_contractions::{ContractedInterval, ContractedIntervals};
use super::{
    ChartNoder, ChartPieceId, CursorStep, ExactChartPiece, ExactChartPoint,
    ExactGeographicChartInventory, ExactRational, ExactSourceRange, JointGridCursor,
    NodedExactChart, PeriodicStation, PeriodicStationKind, ProofNodingGrowth, ProxyGeometry,
    ResourceError, Result, Review, SourceEdgeId, Work, periodic_seam_literals, source_chart_point,
};
use crate::collections::{try_binary_search_by, try_partition_point};
use crate::geometry::constructive::{self, PlanarGrid};
use crate::geometry::same_topological_coordinate;
use crate::geometry::segments::ordering;

mod forced_fields;
mod hosts;
mod original_facts;
mod seam_join;
mod strict_seam_host;
pub(in crate::geometry::topology) use hosts::{
    DeferredPeriodicHosts, PeriodicHostReview, PeriodicRetryStart,
};
use original_facts::{
    AuthoredWireStations, OriginalNodeDegrees, OriginalPointCounts, StationAliases, StationImages,
    VisitBackings,
};

/// An original edge of a detached line, proved to stay in the
/// same open periodic band over its entire original and routed interval.
#[derive(PartialEq, Eq)]
pub(in crate::geometry::topology) struct DetachedPeriodicEdge {
    pub source: SourceEdgeId,
    pub line: super::super::SourceLineId,
    pub band: usize,
}

/// Two private original meridians whose positive ranges must coincide.
pub(in crate::geometry::topology) struct PairedMeridians {
    pub original: NodedExactChart,
    pub wires: [SourceEdgeId; 2],
    pub contracted: ContractedIntervals,
}

/// Evidence required before using a periodic route for selection.
pub(in crate::geometry::topology) enum PeriodicRouteProof {
    StrictOrder {
        detached: Vec<DetachedPeriodicEdge>,
        connected_ordinary: bool,
    },
    /// Original ordered caps with paired pins and positive open bands.
    PairedPartition {
        surviving_bands: usize,
    },
    /// All independently occupied single-turn caps share one forced parallel.
    ForcedParallel {
        surviving_bands: usize,
    },
    Grouped(super::PeriodicGroups),
    PairedMeridians(Box<PairedMeridians>),
    Unchanged {
        detached: Vec<DetachedPeriodicEdge>,
    },
    Moved {
        prepared: Box<PeriodicMovedSource>,
        /// Candidate source-node ordinals for real original stations.
        stations: Vec<Option<QuotientNodeId>>,
        /// Newly shared runs with component-wise inverse authority.
        forced: bool,
    },
}

/// One candidate's ready drawing or the original-owned repair it still needs.
#[expect(
    clippy::large_enum_variant,
    reason = "the routed chart is consumed directly by candidate admission, not held in a candidate table or separately boxed before its proof is read"
)]
pub(in crate::geometry::topology) enum PeriodicGridRoute {
    Ready {
        chart: NodedExactChart,
        synthetic: Vec<bool>,
        proof: PeriodicRouteProof,
    },
    /// Mandatory horizontal carriers share a positive-length atom. The
    /// separate shared-run quotient certificate is not implemented here.
    ForcedShared,
    /// The fixed station word is insufficient; review joint source-backed visits.
    JointWords(Box<PeriodicMovedSource>),
    /// An initial shared atom names the original carriers that can repair it.
    Shared {
        prepared: Box<PeriodicMovedSource>,
        targets: Vec<SourceEdgeId>,
    },
    /// Newly shared source intervals that are not confined to their drawn chord.
    CompoundShared {
        prepared: Box<PeriodicMovedSource>,
        conflict: CompoundSharedConflict,
    },
}

#[derive(Default)]
enum InitialShared {
    #[default]
    None,
    Forced,
    Parallel(NodedExactChart, Vec<bool>, usize),
    Grouped(NodedExactChart, Vec<bool>, super::PeriodicGroups),
    Retry(Vec<SourceEdgeId>),
    Compound(CompoundSharedConflict),
    IncidentalPins(Vec<PeriodicGap>),
}

/// Stable original source pairs still sharing an incidental drawn run.
/// Intermediate drawings publish nothing; only a strict subset earns a
/// descendant that retains the existing optional visits.
pub(in crate::geometry::topology) struct CompoundSharedConflict {
    pairs: Vec<(SourceEdgeId, SourceEdgeId)>,
    targets: Vec<SourceEdgeId>,
}

impl CompoundSharedConflict {
    fn strictly_reduces(&self, previous: &Self, work: &mut impl Work) -> Result<bool> {
        if self.pairs.is_empty() || self.pairs.len() >= previous.pairs.len() {
            return Ok(false);
        }
        work.charge_product_into_error(
            self.pairs.len(),
            previous.pairs.len().ilog2() as usize + 1,
        )?;
        Ok(self
            .pairs
            .iter()
            .all(|pair| previous.pairs.binary_search(pair).is_ok()))
    }
}

/// An independent point pinned to original support, subject to native review.
#[derive(Clone, Copy)]
pub(in crate::geometry::topology) enum MandatoryPointStation {
    Crossing {
        node: QuotientNodeId,
        seam: bool,
    },
    /// Distinct stored point pinned to the surviving end of a private wire.
    WireTerminal {
        node: QuotientNodeId,
        source: SourceEdgeId,
        at_end: bool,
        other: QuotientNodeId,
    },
    ConfinedFace(QuotientNodeId),
    /// A detached scalar whose surviving open host borders a contracted path.
    ConfinedPath(QuotientNodeId),
    /// Candidate visit of a detached root, not a crossing or lost face.
    BackedVisit {
        point: QuotientNodeId,
        owners: [Option<SourceEdgeId>; 2],
    },
}

impl MandatoryPointStation {
    pub(in crate::geometry::topology) const fn anchor(self) -> QuotientNodeId {
        match self {
            Self::Crossing { node, .. }
            | Self::WireTerminal { node, .. }
            | Self::ConfinedFace(node)
            | Self::ConfinedPath(node)
            | Self::BackedVisit { point: node, .. } => node,
        }
    }
    /// These receipts compose with strict recovery without changing area or the wire fan.
    pub(in crate::geometry::topology) const fn is_wire_terminal(self) -> bool {
        matches!(self, Self::WireTerminal { .. })
    }
}

/// A live private wire and an independently confined rim support the same
/// positive axis interval. Their old terminal and rim node are still distinct.
struct ForcedWireJoin {
    terminal: QuotientNodeId,
    rim_node: QuotientNodeId,
    wire: SourceEdgeId,
    rim: SourceEdgeId,
}

/// Keep wire lookup and image publication in their independent original orders.
fn remove_wire_terminals(
    joins: &mut [ForcedWireJoin],
    images: &mut Vec<StationImage>,
    work: &mut impl Work,
) -> Result<bool> {
    if joins.is_empty() {
        return Ok(true);
    }
    ordering::try_sort_by_with_work(joins, work, |a, b, _| Ok(a.wire.cmp(&b.wire)))?;
    for [a, b] in joins.array_windows() {
        work.charge_into_error(1)?;
        if a.wire == b.wire && a.rim != b.rim {
            return Ok(false);
        }
    }
    work.charge_product_into_error(joins.len(), 1)?;
    let mut terminals: Vec<_> = joins.iter().map(|join| join.terminal).collect();
    ordering::try_sort_with_work(&mut terminals, work)?;
    work.charge_product_into_error(images.len(), terminals.len().ilog2() as usize + 1)?;
    images.retain(|(_, node)| terminals.binary_search(node).is_err());
    Ok(true)
}

/// Lazily built original atom fans for positive wire attachments only.
/// Rows retain the original atom references in native order, including repeated
/// uses at a single node. Their ports resolve against the same immutable chart.
struct WireJoinCandidates<'a> {
    chart: &'a NodedExactChart,
    by_node: Option<Vec<Vec<&'a ExactChartAtom>>>,
}

impl<'a> WireJoinCandidates<'a> {
    /// The two candidate fans, without constructing an index on the ordinary path.
    #[expect(
        clippy::indexing_slicing,
        reason = "both requested nodes and every atom port belong to this chart's dense node domain"
    )]
    fn fans(
        &mut self,
        [a, b]: [QuotientNodeId; 2],
        work: &mut impl Work,
    ) -> Result<[&[&'a ExactChartAtom]; 2]> {
        let rows = match &mut self.by_node {
            Some(rows) => rows,
            empty @ None => {
                let mut rows = Vec::new();
                work.charge_product_into_error(self.chart.nodes.len(), 1)?;
                rows.resize_with(self.chart.nodes.len(), Vec::new);
                for atom in &self.chart.atoms {
                    work.charge_into_error(2)?;
                    for id in atom.ports {
                        rows[self.chart.port(id).node.0 as usize].push(atom);
                    }
                }
                empty.insert(rows)
            },
        };
        Ok([&rows[a.0 as usize], &rows[b.0 as usize]])
    }
}

/// Parallel dense columns in original SourceEdgeId order. Retry piece IDs never
/// address this inventory. Admit a complete row, then edit only its station word.
#[derive(Default)]
struct OriginalEdges {
    pieces: Vec<ExactChartPiece>,
    signed: Vec<[ExactChartPoint; 2]>,
    stations: Vec<Vec<PeriodicStation>>,
}
impl OriginalEdges {
    fn push(&mut self, piece: ExactChartPiece, signed: [ExactChartPoint; 2]) -> bool {
        if piece.source_edge.0 as usize != self.pieces.len() {
            return false;
        }
        self.pieces.push(piece);
        self.signed.push(signed);
        self.stations.push(Vec::new());
        true
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "source IDs name admitted rows of all three columns"
    )]
    fn edit_word(&mut self, source: SourceEdgeId) -> (&ExactChartPiece, &mut Vec<PeriodicStation>) {
        let row = source.0 as usize;
        (&self.pieces[row], &mut self.stations[row])
    }
    /// Required visits retain the complete directed clock column, in source order.
    #[expect(
        clippy::indexing_slicing,
        reason = "required station rows cover the original edge inventory"
    )]
    fn required_stations(&self, source: SourceEdgeId) -> &[PeriodicStation] {
        &self.stations[source.0 as usize]
    }

    /// Original signed ingress ports, before snap or relocation.
    #[expect(
        clippy::indexing_slicing,
        reason = "signed endpoints are staged once per original edge"
    )]
    fn signed_endpoints(&self, source: SourceEdgeId) -> &[ExactChartPoint; 2] {
        &self.signed[source.0 as usize]
    }

    /// Base piece of the prepared word, before any optional visit splits it.
    #[expect(
        clippy::indexing_slicing,
        reason = "base pieces are in original source order, not retry-piece order"
    )]
    fn base_piece(&self, source: SourceEdgeId) -> &ExactChartPiece {
        &self.pieces[source.0 as usize]
    }
}

/// Operation-owned original station ledger. Retrying a route must not
/// rediscover original contacts or resnap the required sites.
pub(in crate::geometry::topology) struct PeriodicMovedSource {
    pub original: NodedExactChart,
    pub detached: Vec<DetachedPeriodicEdge>,
    pub contracted: ContractedIntervals,
    /// Independent point ordinals whose only possible literal is a pinned
    /// original station. The native consumer must certify closed membership.
    pub mandatory_point_stations: Vec<Option<MandatoryPointStation>>,
    /// Original rim edge whose fixed latitude and full turn force the independent point contact.
    pub fixed_parallel_owner: Option<SourceEdgeId>,
    detached_members: Vec<super::super::SourceLineId>,
    /// Required physical images sorted by exact key, retaining all original IDs.
    images: Vec<StationImage>,
    clustered: bool,
    forced_wire_joins: Vec<ForcedWireJoin>,
    edges: OriginalEdges,
    geometry: ProxyGeometry,
    /// Source-backed subdivision vertices needed to encode wide principal ring links.
    encoding_sites: Vec<ExactQuotientKey>,
    principal_word_sources: Vec<usize>,
    /// Private full-turn cap words whose original and visited latitude hulls are disjoint.
    pub separated_cap_words: bool,
    codec_joins: Vec<bool>,
    strict_pin_gaps: Vec<PeriodicGap>,
    review_unedited_pins: bool,
}

/// One realized drawing and the original station images proved against it.
struct RealizedPeriodicMove {
    chart: NodedExactChart,
    synthetic: Vec<bool>,
    stations: Vec<Option<QuotientNodeId>>,
}

/// One original quotient node and its proposed physical grid image.
type StationImage = (ExactQuotientKey, QuotientNodeId);

/// Extrema of changed point longitudes, in the unforced shared reviewer only.
/// No private continuation can reach any positioned point in this scope.
pub(in crate::geometry::topology) struct UnrepairableHostExtremes([f64; 2]);

impl PeriodicMovedSource {
    /// For an unforced two-pole shared-seed review, collect the extremes of
    /// the already-wrong open hosts, only if no private source can reach any
    /// point. Native bundle correspondence must precede host continuations:
    /// a drawn singleton then implies a singleton on that same original source.
    pub(in crate::geometry::topology) fn unrepairable_host_extremes(
        &self,
        sources: &ExactGeographicChartInventory,
        mut changed: impl FnMut(usize) -> Option<bool>,
        work: &mut impl Work,
    ) -> Result<Option<UnrepairableHostExtremes>> {
        let [ring] = sources.rings.as_slice() else {
            return Ok(None);
        };
        if self.geometry.points.is_empty()
            || sources.lines.is_empty()
            || self.clustered
            || !self.contracted.is_empty()
            || !self.mandatory_point_stations.is_empty()
            || !self.forced_wire_joins.is_empty()
            || !self.principal_word_sources.is_empty()
            || !sources.periodic_contact_rim_is_meridian_monotone(
                self,
                ring.source_edges.start,
                work,
            )?
        {
            return Ok(None);
        }
        let half = sources.frame.longitude().half_period();
        let mut all = [f64::INFINITY, f64::NEG_INFINITY];
        let mut wrong = all;
        for (i, p) in self.geometry.points.iter().enumerate() {
            work.charge_into_error(1)?;
            let Some(changed) = changed(i) else {
                return Ok(None);
            };
            // Every positioned point is a binary64 grid literal.
            let x = p.x.round_with_work(work)?;
            if x.abs() >= half {
                return Ok(None);
            }
            all = [all[0].min(x), all[1].max(x)];
            if changed {
                wrong = [wrong[0].min(x), wrong[1].max(x)];
            }
        }
        if wrong[0] > wrong[1] {
            return Ok(None);
        }
        // Stay in a single sheet. Staging enforces that all successful visits
        // stay between the fixed gap pins (also on bounded or vertical sublinks).
        for (p, [_, end]) in self.edges.pieces.iter().zip(&self.geometry.endpoints) {
            work.charge_into_error(1)?;
            if !p.end.x.try_eq_with_work(&end.x, work)? {
                return Ok(None);
            }
        }
        for atom in &self.original.atoms {
            work.charge_into_error(1)?;
            if let [owner] = atom.owners.as_ref() {
                let p = self.edges.base_piece(owner.source_edge);
                let a = p.start.x.round_with_work(work)?;
                let b = p.end.x.round_with_work(work)?;
                // The *whole* carrier is a conservative longitude bound even
                // if another original atom on that source is edited.
                if a.min(b) <= all[1] && a.max(b) >= all[0] {
                    return Ok(None);
                }
            }
        }
        Ok(Some(UnrepairableHostExtremes(wrong)))
    }

    /// Locate an original station by the first equal floor-midpoint probe.
    /// A shared physical key grants no other original incidence or ownership.
    #[expect(
        clippy::indexing_slicing,
        reason = "the search returns only offsets in this exact image bank"
    )]
    fn original_station(
        &self,
        key: &ExactQuotientKey,
        work: &mut impl Work,
    ) -> Result<Option<QuotientNodeId>> {
        let index = try_binary_search_by(&self.images, |(image, _)| {
            work.charge_into_error(1)?;
            compare_quotient_keys_with_work(image, key, work)
        })?;
        Ok(index.map(|i| self.images[i].1))
    }
}

/// The original geometric families carried by a physical periodic node.
#[derive(Clone, Copy, PartialEq, Eq)]
struct PeriodicNodeSupport(u8);

impl PeriodicNodeSupport {
    const NO_EDGE: Self = Self(0);
    const WIRE: Self = Self(1);
    const RIM: Self = Self(2);
    const MIXED: Self = Self(Self::WIRE.0 | Self::RIM.0);

    const fn include(&mut self, family: Self) {
        self.0 |= family.0;
    }
}

/// Node support and the chart that issued those node IDs and port spellings.
struct PeriodicNodeSupports<'a> {
    chart: &'a NodedExactChart,
    by_node: Vec<PeriodicNodeSupport>,
}

impl PeriodicNodeSupports<'_> {
    /// Read node support in this same drawing's physical node domain.
    #[expect(
        clippy::indexing_slicing,
        reason = "the node support bank covers every node of its issuing chart"
    )]
    fn at_node(&self, id: QuotientNodeId) -> PeriodicNodeSupport {
        self.by_node[id.0 as usize]
    }

    /// Whether either endpoint belongs to a node with both wire and rim support.
    fn touches_mixed(&self, atom: &ExactChartAtom) -> bool {
        atom.ports
            .into_iter()
            .any(|port| self.at_node(self.chart.port(port).node) == PeriodicNodeSupport::MIXED)
    }
}

/// One directed slot between adjacent required original stations.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct PeriodicGap {
    source: usize,
    at: usize,
}

/// Issue every directed station window, including the two source endpoints.
/// The ordinal is the gap in the source's required word, not a visit ordinal.
fn directed_station_windows<T: Copy>(
    [start, end]: [T; 2],
    stations: impl Iterator<Item = T>,
) -> impl Iterator<Item = (usize, [T; 2])> {
    let mut previous = start;
    stations
        .chain(std::iter::once(end))
        .map(move |next| [std::mem::replace(&mut previous, next), next])
        .enumerate()
}

/// An original occurrence in a directed gap between required stations.
/// `key` addresses the proposed native event, not the original occurrence.
/// Sibling visits of one original atom share its parameter by owner maps.
pub(in crate::geometry::topology) struct PeriodicVisit {
    gap: PeriodicGap,
    mark: PeriodicStation,
    key: ExactQuotientKey,
    contact: Option<BackedVisit>,
}

/// The required original node, its independent point roots (zero for a
/// wire station), and the distinct source occurrences visiting its image.
#[derive(Clone, Copy)]
struct BackedVisit {
    anchor: QuotientNodeId,
    roots: usize,
    owners: [Option<SourceEdgeId>; 2],
}

impl PeriodicVisit {
    /// Insert before the required station at this original gap's successor.
    /// Replay later gaps first so a visit never shifts an earlier gap's slot.
    fn insert_into(
        &self,
        stations: &mut [Vec<PeriodicStation>],
        work: &mut impl Work,
    ) -> Result<()> {
        #[expect(
            clippy::indexing_slicing,
            reason = "the visit and the cloned station rows share the prepared original source order"
        )]
        let row = &mut stations[self.gap.source];
        // A gap can be at the end but cannot exceed the original row; later
        // insertions only grow the tail. Count the inserted entry as well.
        let moves = row.len().wrapping_sub(self.gap.at).wrapping_add(1);
        work.charge_product_into_error(moves, 1)?;
        row.insert(self.gap.at, PeriodicStation {
            site: self.mark.site.try_clone_with_work(work)?,
            clock: self.mark.clock.try_clone_with_work(work)?,
            kind: PeriodicStationKind::Retained {
                roots: self.contact.map_or(0, |v| v.roots),
            },
        });
        Ok(())
    }

    pub(in crate::geometry::topology) const fn source_clock(
        &self,
    ) -> (SourceEdgeId, &ExactRational) {
        (SourceEdgeId(self.gap.source as u32), &self.mark.clock)
    }

    pub(in crate::geometry::topology) fn realized_node(
        &self,
        chart: &NodedExactChart,
        work: &mut impl Work,
    ) -> Result<Option<QuotientNodeId>> {
        for node in &chart.nodes {
            work.charge_into_error(1)?;
            if compare_quotient_keys_with_work(&self.key, &node.key, work)?.is_eq() {
                return Ok(Some(node.id));
            }
        }
        Ok(None)
    }

    pub(in crate::geometry::topology) fn backed_station(
        &self,
    ) -> Option<(MandatoryPointStation, bool)> {
        self.contact.map(|visit| {
            (
                MandatoryPointStation::BackedVisit {
                    point: visit.anchor,
                    owners: visit.owners,
                },
                visit.roots == 0,
            )
        })
    }
}

/// Two independent original intervals propose one native event. Their
/// directed brackets and clocks are not identified by the shared address.
pub(in crate::geometry::topology) struct IndependentPeriodicStation<'a> {
    pub rim: &'a PeriodicVisit,
    pub wire: &'a PeriodicVisit,
}

type PeriodicVisits = Vec<std::rc::Rc<PeriodicVisit>>;

/// One exact original atomic visit variable, shared only among its owners.
struct PeriodicAtomCursor<'a> {
    carrier: [[&'a ExactRational; 2]; 2],
    slots: Vec<PeriodicOwnerSlot<'a>>,
    site: crate::geometry::XY,
    end: crate::geometry::XY,
    sewn: bool,
    blocks_strict: bool,
    allows_contact: bool,
}

/// A directed contributor and the slot admitted against its actual outer pins.
struct PeriodicOwnerSlot<'a> {
    owner: &'a super::super::ExactSpanOwner,
    at: usize,
    shift: ExactRational,
    pins: [&'a ExactChartPoint; 2],
}

/// Schedule unlike obligations together before exhausting larger words.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PeriodicWordRole {
    Shared,
    Wide,
    Ordinary,
    Wire,
}

/// Arrival order among discovered visit groups, unrelated to any source clock.
#[derive(Clone, Copy)]
#[repr(transparent)]
struct VisitOrdinal(usize);

/// All owner visits generated at one cell of one original atom.
struct PeriodicVisitGroup {
    original_atom: usize,
    visits: PeriodicVisits,
    role: PeriodicWordRole,
}

impl PeriodicVisitGroup {
    /// Each admitted cursor visits its nonempty original owner list in order.
    #[expect(
        clippy::indexing_slicing,
        reason = "each original atom has an owner and successful steps emit one visit per admitted owner"
    )]
    fn first_visit(visits: &PeriodicVisits) -> &PeriodicVisit {
        &visits[0]
    }

    fn representative(&self) -> &PeriodicVisit {
        Self::first_visit(&self.visits)
    }

    fn record_backed_atom(&self, atoms: &mut Vec<usize>, work: &mut impl Work) -> Result<()> {
        if self.representative().contact.is_some() {
            work.charge_into_error(1)?;
            atoms.push(self.original_atom);
        }
        Ok(())
    }
}

/// A blocked interval proves one encounter, not two stations on that atom.
/// The sorted IDs also form the lookup key for the fully proved blocked set.
fn distinct_backed_atoms(atoms: &mut [usize], work: &mut impl Work) -> Result<bool> {
    if atoms.len() < 2 {
        return Ok(true);
    }
    ordering::try_sort_with_work(atoms, work)?;
    work.charge_product_into_error(atoms.len(), 1)?;
    Ok(!atoms.array_windows().any(|[a, b]| a == b))
}

/// An append-only discovery roster; only arrived ordinals may resolve a group.
#[derive(Default)]
struct PeriodicVisitRoster(Vec<PeriodicVisitGroup>);

impl PeriodicVisitRoster {
    fn push(&mut self, group: PeriodicVisitGroup) -> VisitOrdinal {
        let ordinal = VisitOrdinal(self.0.len());
        self.0.push(group);
        ordinal
    }

    const fn len(&self) -> usize {
        self.0.len()
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "singletons and seed pairs are issued from arrived groups; subset cursors issue only below the arrived length, and the roster only grows"
    )]
    fn select<'a>(&'a self, word: &[VisitOrdinal]) -> impl Iterator<Item = &'a PeriodicVisitGroup> {
        word.iter().map(move |ordinal| &self.0[ordinal.0])
    }
}

/// Stage one paired native-event proposal per private wide source. This is
/// scheduling only: neither an absent match nor an ambiguous roster excludes
/// any word. The native reviewer still proves each contact independently.
/// The seed has one slot for each required source, in the same order.
#[expect(
    clippy::indexing_slicing,
    reason = "priming sizes the seed from the same required sources searched here"
)]
fn extend_independent_station_seed(
    roster: &PeriodicVisitRoster,
    required: &[usize],
    seed: &mut [Option<[VisitOrdinal; 2]>],
    work: &mut impl Work,
) -> Result<bool> {
    let Some((candidate, prior_groups)) = roster.0.split_last() else {
        return Ok(false);
    };
    let last = VisitOrdinal(prior_groups.len());
    let peer = match candidate.role {
        PeriodicWordRole::Wide => PeriodicWordRole::Wire,
        PeriodicWordRole::Wire => PeriodicWordRole::Wide,
        PeriodicWordRole::Shared | PeriodicWordRole::Ordinary => return Ok(false),
    };
    let [visit] = candidate.visits.as_slice() else {
        return Ok(false);
    };
    let mut changed = false;
    for (i, prior) in prior_groups.iter().enumerate() {
        work.charge_into_error(1)?;
        if prior.role != peer {
            continue;
        }
        let [other] = prior.visits.as_slice() else {
            continue;
        };
        if visit.contact.is_some()
            || other.contact.is_some()
            || !compare_quotient_keys_with_work(&visit.key, &other.key, work)?.is_eq()
        {
            continue;
        }
        let i = VisitOrdinal(i);
        let (rim, wire, source) = if peer == PeriodicWordRole::Wire {
            (last, i, visit.gap.source)
        } else {
            (i, last, other.gap.source)
        };
        work.charge_into_error(u64::from(required.len().max(1).ilog2()) + 1)?;
        if let Ok(slot) = required.binary_search(&source) {
            let entry = &mut seed[slot];
            if entry.is_none() {
                *entry = Some([rim, wire]);
                changed = true;
            }
        }
    }
    Ok(changed)
}

/// A finite bundle word decision, scoped to the claimed source atom.
pub(in crate::geometry::topology) enum SharedWord<T> {
    Accepted(T),
    /// A verified contact awaiting the matching blocked-interval proof.
    /// Prefer an eligible candidate with no new closed membership.
    Deferred {
        value: T,
        gains_membership: usize,
    },
    /// The represented word contradicts the native incidence/host proof.
    Rejected,
    /// This branch has no complete certificate or is outside the class.
    Unsupported,
}

/// Review pairs independently of the stream of larger words.
#[derive(Clone, Copy)]
enum PeriodicSubsetLane {
    Pairs,
    Larger,
}

impl PeriodicSubsetLane {
    /// Number of visits before the greatest visit in the first word.
    const fn first_prefix_len(self) -> usize {
        match self {
            Self::Pairs => 1,
            Self::Larger => 2,
        }
    }
}

/// Stream subsets of the arrived roster by their greatest visit index.
/// Each cursor holds only its next word; discovering more visits cannot
/// invalidate it or require replay. Pairs have a separate lane so a dense
/// prefix of larger words cannot postpone every later pair.
struct PeriodicWordSubsets {
    last: usize,
    lane: PeriodicSubsetLane,
    prefix: Vec<VisitOrdinal>,
}

impl PeriodicWordSubsets {
    const fn new(lane: PeriodicSubsetLane) -> Self {
        Self {
            last: lane.first_prefix_len(),
            lane,
            prefix: Vec::new(),
        }
    }

    /// Write the next arrived word, or leave the cursor parked at an index
    /// that discovery has not supplied yet.
    fn step(
        &mut self,
        arrived: usize,
        word: &mut Vec<VisitOrdinal>,
        work: &mut impl Work,
    ) -> Result<bool> {
        if self.last >= arrived {
            return Ok(false);
        }
        if self.prefix.is_empty() {
            let first_prefix_len = self.lane.first_prefix_len();
            work.charge_product_into_error(first_prefix_len, 1)?;
            self.prefix.extend((0..first_prefix_len).map(VisitOrdinal));
        }
        let word_len = self.prefix.len().wrapping_add(1);
        work.charge_product_into_error(word_len, 1)?;
        word.clear();
        word.extend_from_slice(&self.prefix);
        word.push(VisitOrdinal(self.last));
        if !advance_periodic_word_subset(&mut self.prefix, self.last, work)? {
            if matches!(self.lane, PeriodicSubsetLane::Larger) && self.prefix.len() < self.last {
                work.charge_product_into_error(word_len, 1)?;
                self.prefix.clear();
                self.prefix.extend((0..word_len).map(VisitOrdinal));
            } else {
                // This step started at a visit strictly below `arrived`.
                self.last = self.last.wrapping_add(1);
                self.prefix.clear();
            }
        }
        Ok(true)
    }
}

/// Advance the prefix of a fixed-cardinality subset without revisiting words.
/// It has at most `count` slots, holding strictly increasing ordinals below `count`.
fn advance_periodic_word_subset(
    indices: &mut [VisitOrdinal],
    count: usize,
    work: &mut impl Work,
) -> Result<bool> {
    for ((i, &index), ceiling) in indices.iter().enumerate().rev().zip((0..count).rev()) {
        work.charge_into_error(1)?;
        if index.0 < ceiling {
            // The ordinal of the pivot came from this slice. Split there to
            // rewrite the actual suffix in forward order after the carry.
            let (_, [pivot, suffix @ ..]) = indices.split_at_mut(i) else {
                unreachable!("pivot comes from this slice")
            };
            // The ceiling reserves one distinct visit per following slot.
            pivot.0 = pivot.0.wrapping_add(1);
            let mut next = pivot.0;
            for following in suffix {
                work.charge_into_error(1)?;
                next = next.wrapping_add(1);
                *following = VisitOrdinal(next);
            }
            return Ok(true);
        }
    }
    Ok(false)
}

fn forced_atom_has_wire(
    atom: &super::super::ExactChartAtom,
    wires: Option<&[super::super::ForcedWireInterval]>,
    work: &mut impl Work,
) -> Result<bool> {
    let Some(wires) = wires else {
        return Ok(true);
    };
    for owner in &atom.owners {
        work.charge_into_error(1)?;
        if super::super::ForcedWireInterval::covers(
            wires,
            owner.source_edge,
            &owner.source_range,
            work,
        )? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn has_new_shared_runs(
    original: &NodedExactChart,
    chart: &NodedExactChart,
    work: &mut impl Work,
) -> Result<bool> {
    work.charge_product_into_error(original.atoms.len(), 1)?;
    work.charge_product_into_error(chart.atoms.len(), 1)?;
    Ok(original.atoms.iter().all(|a| a.owners.len() == 1)
        && chart.atoms.iter().any(|a| a.owners.len() > 1))
}

impl ExactGeographicChartInventory {
    /// The unchanged original drawing is itself a candidate certificate: exact
    /// equality transports every occurrence, rotation and host, including
    /// proper crossings that an ordered-band proof cannot represent.
    pub(in crate::geometry::topology) fn contact_grid_periodic_rings(
        &self,
        grid: PlanarGrid,
        axes: crate::geometry::CoordinateAxes,
        work: &mut impl Work,
    ) -> Result<Option<PeriodicGridRoute>> {
        let pole = self
            .frame
            .chart_pole_latitude(crate::geographic::ChartPole::North);
        if self.rings.is_empty()
            || self.has_projected_grid_components()
            || self.retained_grid_edges.is_some()
        {
            return Ok(None);
        }
        let mut prior = None;
        let marked_belt = self.lines.is_empty()
            && !self.source_catalog.points.is_empty()
            && self.polygons.len() == 1
            && self.rings.len() == 2;
        for polygon in &self.polygons {
            work.charge_into_error(1)?;
            if (polygon.rings.len() != 1 && !marked_belt) || prior == Some(polygon.row) {
                return Ok(None);
            }
            prior = Some(polygon.row);
        }
        for ring in &self.rings {
            work.charge_into_error(1)?;
            if (ring.hole && !(marked_belt && ring.interior.is_some()))
                || !matches!(ring.summary.chart_turn, -1 | 1)
                || ring.summary.bounded_pole().is_none()
                || ring.summary.south.get() <= -pole
                || ring.summary.north.get() >= pole
            {
                return Ok(None);
            }
        }
        let literal = |axis, value: &ExactRational, work: &mut _| -> Result<bool> {
            value.try_eq_with_work(
                &ExactRational::from_f64(grid.axis_literal_with_work(axis, value, work)?),
                work,
            )
        };
        let aligned = |point: &ExactChartPoint, work: &mut _| -> Result<bool> {
            Ok(literal(0, &point.x, work)? && literal(1, &point.y, work)?)
        };
        let mut unchanged = true;
        for edge in &self.edges {
            work.charge_into_error(1)?;
            for point in self.source_edge_points(edge.id) {
                unchanged &= aligned(&source_chart_point(self.frame, point), work)?;
            }
        }
        for (index, root) in self.source_catalog.points.iter().enumerate() {
            work.charge_into_error(1)?;
            if root.point.y.abs() >= pole {
                return Ok(None);
            }
            let point = source_chart_point(self.frame, root.point);
            unchanged &= literal(0, &point.x, work)?
                && same_topological_coordinate(
                    root.point.y,
                    self.chart_grid_point_latitude(index, grid, work)?,
                );
        }
        for piece in &self.pieces {
            work.charge_into_error(1)?;
            if let SourceEdgeKind::Ring { ring, .. } = self.active_edge(piece.source_edge).kind {
                let order = piece.start.x.try_cmp_with_work(&piece.end.x, work)?;
                if order.is_eq() || order.is_lt() != (self.active_ring(ring).summary.chart_turn > 0)
                {
                    return Ok(None);
                }
            } else {
                // The moved word still requires a directed longitude axis.
                // Vertical routes keep their direct original-contact proof.
                if piece.start.x.try_eq_with_work(&piece.end.x, work)?
                    || piece.start.y.round_with_work(work)?.abs() >= pole
                    || piece.end.y.round_with_work(work)?.abs() >= pole
                {
                    return Ok(None);
                }
            }
        }
        let chart = ChartNoder {
            frame: self.frame,
            pieces: &self.pieces,
            source: self,
        }
        .node_with_work(&mut ProofNodingGrowth, work)?;
        let detached_members = if self.lines.is_empty() {
            Vec::new()
        } else {
            self.mixed_periodic_detached_members(&chart, work)?
        };
        let Some(detached) = self.periodic_detached_bands(&self.pieces, &detached_members, work)?
        else {
            return Ok(None);
        };
        let mut joins = super::SignedSeamNodes::new(&chart, work)?;
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            if atom.owners.len() != 1 {
                return Ok(None);
            }
            for port in atom.ports {
                joins.add(port);
            }
        }
        let mut synthetic = Vec::with_capacity(chart.nodes.len());
        for (node, omit) in joins.classified() {
            work.charge_into_error(1)?;
            // A two-incidence seam with no retained original station is an
            // encoding join, not a way to publish a constructed point.
            if !omit {
                unchanged &= match &node.key {
                    ExactQuotientKey::Coordinate(point) => aligned(point, work)?,
                    ExactQuotientKey::Seam(y) => {
                        periodic_seam_literals(grid, self.frame, work)? && literal(1, y, work)?
                    },
                    ExactQuotientKey::NorthPole | ExactQuotientKey::SouthPole => return Ok(None),
                };
            }
            synthetic.push(omit);
        }
        drop(joins);
        if unchanged {
            return Ok(Some(PeriodicGridRoute::Ready {
                chart,
                synthetic,
                proof: PeriodicRouteProof::Unchanged { detached },
            }));
        }
        self.move_periodic_contacts(
            chart,
            &synthetic,
            grid,
            axes,
            (detached, detached_members),
            work,
        )
    }

    /// Force the snapped site of each original physical station onto every
    /// incident carrier, retaining that carrier's original directed clock.
    fn move_periodic_contacts(
        &self,
        original: NodedExactChart,
        synthetic_original: &[bool],
        grid: PlanarGrid,
        axes: crate::geometry::CoordinateAxes,
        hosts: (Vec<DetachedPeriodicEdge>, Vec<super::super::SourceLineId>),
        work: &mut impl Work,
    ) -> Result<Option<PeriodicGridRoute>> {
        let Some(mut prepared) = self.prepare_signed_station_move(
            original,
            synthetic_original,
            grid,
            self.lines.is_empty(),
            false,
            false,
            hosts,
            work,
        )?
        else {
            return Ok(None);
        };
        if !prepared.principal_word_sources.is_empty() {
            return Ok(Some(PeriodicGridRoute::JointWords(prepared)));
        }
        let visit = self.fixed_parallel_point_visit(&prepared, grid, work)?;
        let mut shared = InitialShared::None;
        let Some(RealizedPeriodicMove {
            chart,
            synthetic,
            stations,
        }) = self.realize_periodic_move(
            &prepared,
            visit.as_slice(),
            grid,
            Some(&mut shared),
            false,
            false,
            work,
        )?
        else {
            return Ok(match shared {
                InitialShared::None
                | InitialShared::Compound(_)
                | InitialShared::IncidentalPins(_) => None,
                InitialShared::Grouped(chart, synthetic, groups) => {
                    Some(PeriodicGridRoute::Ready {
                        chart,
                        synthetic,
                        proof: PeriodicRouteProof::Grouped(groups),
                    })
                },
                InitialShared::Forced => Some(PeriodicGridRoute::ForcedShared),
                InitialShared::Parallel(mut chart, synthetic, surviving_bands) => {
                    if axes != crate::geometry::CoordinateAxes::XY
                        && !self.bind_forced_parallel_fields(
                            &mut chart, &synthetic, None, None, grid, work,
                        )?
                    {
                        return Ok(None);
                    }
                    Some(PeriodicGridRoute::Ready {
                        chart,
                        synthetic,
                        proof: PeriodicRouteProof::ForcedParallel { surviving_bands },
                    })
                },
                InitialShared::Retry(targets) => {
                    Some(PeriodicGridRoute::Shared { prepared, targets })
                },
            });
        };
        if let Some(visit) = visit {
            prepared.fixed_parallel_owner = Some(visit.source_clock().0);
            prepared
                .mandatory_point_stations
                .push(visit.backed_station().map(|(station, _)| station));
        }
        Ok(Some(PeriodicGridRoute::Ready {
            chart,
            synthetic,
            proof: PeriodicRouteProof::Moved {
                prepared,
                stations,
                forced: false,
            },
        }))
    }

    /// A one-turn rim confined to a single latitude covers every longitude,
    /// independent of optional stations and of the signed spelling of its cut.
    fn fixed_parallel_point_visit(
        &self,
        prepared: &PeriodicMovedSource,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Option<std::rc::Rc<PeriodicVisit>>> {
        let [port] = &prepared.original.source_point_ports[..] else {
            return Ok(None);
        };
        if !self.lines.is_empty()
            || prepared.clustered
            || !prepared.mandatory_point_stations.is_empty()
            || !prepared.contracted.is_empty()
        {
            return Ok(None);
        }
        let port = prepared.original.port(*port);
        let [site] = &prepared.geometry.points[..] else {
            return Ok(None);
        };
        let key = quotient_key_with_work(self.frame, site, work)?;
        if !matches!(key, ExactQuotientKey::Coordinate(_)) {
            return Ok(None);
        }
        let mut result = None;
        let y = site.y.round_with_work(work)?;
        for ring in &self.rings {
            work.charge_into_error(1)?;
            let latitude = ExactRational::from_f64(ring.summary.south.get());
            if ring.summary.chart_turn.abs() != 1
                || ring.summary.south != ring.summary.north
                || port.point.y.try_eq_with_work(&latitude, work)?
                || !same_topological_coordinate(grid.axis_literal_with_work(1, &latitude, work)?, y)
            {
                continue;
            }
            for source in ring.source_edges.clone() {
                work.charge_into_error(1)?;
                let [a, b] = prepared.edges.signed_endpoints(SourceEdgeId(source as u32));
                // Only a single ordinary affine sheet can supply this clock.
                let piece = prepared.edges.base_piece(SourceEdgeId(source as u32));
                if !piece.start.x.try_eq_with_work(
                    &ExactRational::from_f64(grid.axis_literal_with_work(0, &a.x, work)?),
                    work,
                )? || !piece.end.x.try_eq_with_work(
                    &ExactRational::from_f64(grid.axis_literal_with_work(0, &b.x, work)?),
                    work,
                )? {
                    continue;
                }
                let delta = b.x.try_subtract_with_work(&a.x, work)?;
                if delta.is_zero() {
                    continue;
                }
                let clock = site
                    .x
                    .try_subtract_with_work(&a.x, work)?
                    .try_quotient_with_work(&delta, work)?;
                if !clock
                    .try_cmp_with_work(&ExactRational::zero(), work)?
                    .is_gt()
                    || !clock
                        .try_cmp_with_work(&ExactRational::one(), work)?
                        .is_lt()
                {
                    continue;
                }
                let mut at = 0_usize;
                let mut coincident = false;
                for mark in prepared
                    .edges
                    .required_stations(SourceEdgeId(source as u32))
                {
                    work.charge_into_error(1)?;
                    match mark.clock.try_cmp_with_work(&clock, work)? {
                        std::cmp::Ordering::Less => at = at.wrapping_add(1),
                        std::cmp::Ordering::Equal => {
                            coincident = true;
                            break;
                        },
                        std::cmp::Ordering::Greater => break,
                    }
                }
                if coincident || result.is_some() {
                    return Ok(None);
                }
                result = Some((source, at, clock));
            }
        }
        let Some((source, at, clock)) = result else {
            return Ok(None);
        };
        Ok(Some(std::rc::Rc::new(PeriodicVisit {
            gap: PeriodicGap { source, at },
            mark: PeriodicStation {
                site: site.try_clone_with_work(work)?,
                clock,
                kind: PeriodicStationKind::Retained { roots: 1 },
            },
            key,
            contact: Some(BackedVisit {
                anchor: port.node,
                roots: 1,
                owners: [Some(SourceEdgeId(source as u32)), None],
            }),
        })))
    }

    /// The same original station ledger serves full-turn and compound
    /// signed-piece drawings. The consumer supplies its own face proof.
    fn prepare_signed_station_move(
        &self,
        original: NodedExactChart,
        synthetic_original: &[bool],
        grid: PlanarGrid,
        allow_clusters: bool,
        contract_bounded_links: bool,
        locate_wire_terminals: bool,
        (detached, detached_members): (Vec<DetachedPeriodicEdge>, Vec<super::super::SourceLineId>),
        work: &mut impl Work,
    ) -> Result<Option<Box<PeriodicMovedSource>>> {
        let snap = |p: &ExactChartPoint, work: &mut _| -> Result<ExactChartPoint> {
            Ok(ExactChartPoint::from_rationals(
                ExactRational::from_f64(grid.axis_literal_with_work(0, &p.x, work)?),
                ExactRational::from_f64(grid.axis_literal_with_work(1, &p.y, work)?),
            ))
        };
        let half = self.frame.longitude().half_period();
        let pole = self
            .frame
            .chart_pole_latitude(crate::geographic::ChartPole::North);
        let west = ExactRational::from_f64(-half);
        let east = ExactRational::from_f64(half);
        work.charge_product_into_error(original.nodes.len(), 1)?;
        let mut point_counts = OriginalPointCounts::new(original.nodes.len());
        work.charge_product_into_error(original.source_point_ports.len(), 1)?;
        let mut points = Vec::with_capacity(original.source_point_ports.len());
        for (index, &port) in original.source_point_ports.iter().enumerate() {
            work.charge_into_error(1)?;
            let port = original.port(port);
            point_counts.add(port.node, 1);
            points.push(ExactChartPoint::from_rationals(
                ExactRational::from_f64(grid.axis_literal_with_work(0, &port.point.x, work)?),
                ExactRational::from_f64(self.chart_grid_point_latitude(index, grid, work)?),
            ));
        }
        debug_assert_eq!(synthetic_original.len(), original.nodes.len());
        #[expect(
            clippy::indexing_slicing,
            reason = "only nodes issued by this original chart index its encoding-only mask"
        )]
        let is_encoding_join = |node: QuotientNodeId| synthetic_original[node.0 as usize];
        let mut images = Vec::new();
        for (node, &encoding) in original.nodes.iter().zip(synthetic_original) {
            work.charge_into_error(1)?;
            if encoding {
                continue;
            }
            let site = match &node.key {
                ExactQuotientKey::Coordinate(p) => {
                    let site = snap(p, work)?;
                    if !site.x.try_cmp_with_work(&west, work)?.is_gt()
                        || !site.x.try_cmp_with_work(&east, work)?.is_lt()
                    {
                        return Ok(None);
                    }
                    site
                },
                ExactQuotientKey::Seam(y) => {
                    let p = ExactChartPoint::from_rationals(
                        west.try_clone_with_work(work)?,
                        y.try_clone_with_work(work)?,
                    );
                    let site = snap(&p, work)?;
                    if !periodic_seam_literals(grid, self.frame, work)? {
                        return Ok(None);
                    }
                    site
                },
                ExactQuotientKey::NorthPole | ExactQuotientKey::SouthPole => return Ok(None),
            };
            if site.y.round_with_work(work)?.abs() >= pole {
                return Ok(None);
            }
            images.push((quotient_key_with_work(self.frame, &site, work)?, node.id));
        }
        ordering::try_sort_by_with_work(&mut images, work, |a, b, work| {
            compare_quotient_keys_with_work(&a.0, &b.0, work)
        })?;
        let mut forced_wire_joins = Vec::new();
        let mut join_candidates = WireJoinCandidates {
            chart: &original,
            by_node: None,
        };
        let mut clustered = false;
        let mut clustered_roots = 0_usize;
        let mut marked_degrees = None;
        let mut blocks = Vec::new();
        let mut remaining = images.as_slice();
        while let Some(((key, _), tail)) = remaining.split_first() {
            let mut next = tail;
            while let Some(((candidate, _), rest)) = next.split_first() {
                if !compare_quotient_keys_with_work(key, candidate, work)?.is_eq() {
                    break;
                }
                next = rest;
            }
            // The first unequal candidate stays at the head of the next group.
            let (block, _) = remaining.split_at(remaining.len().wrapping_sub(next.len()));
            remaining = next;
            if let [_, _, ..] = block {
                if allow_clusters
                    && (points.is_empty()
                        || block.len() == 2 && matches!(key, ExactQuotientKey::Coordinate(_)))
                {
                    if !points.is_empty() {
                        let degrees = if let Some(degrees) = &marked_degrees {
                            degrees
                        } else {
                            work.charge_product_into_error(original.nodes.len(), 1)?;
                            marked_degrees.insert(OriginalNodeDegrees::measure(&original, work)?)
                        };
                        for (_, node) in block {
                            work.charge_into_error(1)?;
                            if degrees.at(*node) != 2 {
                                return Ok(None);
                            }
                            clustered_roots = clustered_roots.wrapping_add(point_counts.at(*node));
                        }
                    }
                    clustered = true;
                } else if contract_bounded_links {
                    // A proved positive wire join is not a contraction.
                    // Both old nodes retain separate incidence ledgers.
                    if !allow_clusters
                        && !self.lines.is_empty()
                        && let [(ExactQuotientKey::Coordinate(_), a), (_, b)] = block
                        && point_counts.at(*a) == 0
                        && point_counts.at(*b) == 0
                        && let Some(join) =
                            self.forced_wire_join([*a, *b], &mut join_candidates, &snap, work)?
                    {
                        work.charge_into_error(1)?;
                        forced_wire_joins.push(join);
                    } else {
                        blocks.push(block);
                    }
                } else {
                    return Ok(None);
                }
            }
        }
        drop(join_candidates);
        // This clustered proof has no authority over detached marked hosts.
        if clustered && clustered_roots != points.len() {
            return Ok(None);
        }
        // Disconnected point roots are not tree vertices. Keep their
        // original ordinals, but let a genuine required station supply the
        // physical image, subject to native incidence and membership review.
        let mut aliases = StationAliases::default();
        if !blocks.is_empty() && !points.is_empty() {
            work.charge_product_into_error(original.nodes.len(), 2)?;
            aliases = StationAliases::new(original.nodes.len());
            let degree = OriginalNodeDegrees::measure(&original, work)?;
            // Read terminal identity from the authored boundary ports, not
            // from the snapped group or a degree-one intersection alone.
            let mut terminals = Vec::new();
            if locate_wire_terminals {
                work.charge_product_into_error(original.nodes.len(), 1)?;
                terminals.resize(original.nodes.len(), None);
                for boundary in &self.line_boundaries {
                    work.charge_into_error(1)?;
                    let source = boundary.edge;
                    let [a, b] = original.edge_ports(source).map(|id| original.port(id));
                    let (end, other) = if boundary.at_end { (b, a) } else { (a, b) };
                    if degree.at(end.node) != 1
                        || self.active_edge(source).retained_longitude().periods() != 0
                        || !matches!(original.node(end.node).key, ExactQuotientKey::Coordinate(_))
                        || !matches!(
                            original.node(other.node).key,
                            ExactQuotientKey::Coordinate(_)
                        )
                    {
                        continue;
                    }
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the terminal slot is keyed by a port's original quotient node"
                    )]
                    let terminal = &mut terminals[end.node.0 as usize];
                    *terminal = Some((source, boundary.at_end, other));
                }
            }
            let mut trees = Vec::new();
            for block in blocks {
                work.charge_product_into_error(block.len(), 1)?;
                let mut anchor = None;
                let (site, _) = block.first().expect("admitted shared station block");
                let seam = matches!(site, ExactQuotientKey::Seam(_));
                let mut suitable = seam || matches!(site, ExactQuotientKey::Coordinate(_));
                for (_, node) in block {
                    let id = node.0 as usize;
                    match degree.at(*node) {
                        0 if point_counts.at(*node) != 0 => {},
                        4 if anchor.is_none()
                            && (!seam
                                || matches!(
                                    original.node(*node).key,
                                    ExactQuotientKey::Seam(_)
                                )) =>
                        {
                            anchor = Some(MandatoryPointStation::Crossing { node: *node, seam });
                        },
                        1 if !seam && anchor.is_none() => {
                            if let Some(Some((source, at_end, other))) = terminals.get(id).copied()
                            {
                                let other_node = other.node;
                                let other = snap(&other.point, work)?;
                                let other_key = quotient_key_with_work(self.frame, &other, work)?;
                                if matches!(other_key, ExactQuotientKey::Coordinate(_))
                                    && !compare_quotient_keys_with_work(site, &other_key, work)?
                                        .is_eq()
                                {
                                    anchor = Some(MandatoryPointStation::WireTerminal {
                                        node: *node,
                                        source,
                                        at_end,
                                        other: other_node,
                                    });
                                } else {
                                    suitable = false;
                                }
                            } else {
                                suitable = false;
                            }
                        },
                        _ => suitable = false,
                    }
                }
                if suitable && let Some(anchor) = anchor {
                    work.charge_product_into_error(block.len(), 1)?;
                    for (_, node) in block {
                        if *node != anchor.anchor() {
                            aliases.record(*node, anchor);
                            let roots = point_counts.at(*node);
                            point_counts.add(anchor.anchor(), roots);
                        }
                    }
                } else {
                    trees.push(block);
                }
            }
            blocks = trees;
        }
        let contracted = if blocks.is_empty() {
            ContractedIntervals::default()
        } else {
            let Some(contracted) = self.confined_station_clusters(
                &original,
                &blocks,
                &point_counts,
                &mut aliases,
                &snap,
                work,
            )?
            else {
                return Ok(None);
            };
            contracted
        };
        // The directed partition checks the point census at the literal
        // port, while the later mapping still verifies each original root.
        for &block in &blocks {
            let mut total = 0_usize;
            for (_, node) in block {
                work.charge_into_error(1)?;
                total = total.wrapping_add(point_counts.at(*node));
            }
            for (_, node) in block {
                work.charge_into_error(1)?;
                point_counts.set(*node, total);
            }
        }
        let mut mandatory_point_stations = Vec::new();
        if !aliases.is_empty() {
            work.charge_product_into_error(original.source_point_ports.len(), 1)?;
            let mut any = false;
            for port in &original.source_point_ports {
                let anchor = aliases.at(original.port(*port).node);
                any |= anchor.is_some();
                mandatory_point_stations.push(anchor);
            }
            if any {
                work.charge_product_into_error(images.len(), 1)?;
                images.retain(|(_, id)| aliases.at(*id).is_none());
            } else {
                mandatory_point_stations.clear();
            }
        }
        // Block ranges address the original ordered image census. Remove
        // attached terminals only after those ranges have been consumed.
        if !remove_wire_terminals(&mut forced_wire_joins, &mut images, work)? {
            return Ok(None);
        }
        work.charge_product_into_error(self.edges.len(), 4)?;
        let mut edges = OriginalEdges::default();
        let mut endpoints = Vec::new();
        let full_turn_rim = |source: usize| {
            matches!(self.active_edge(SourceEdgeId(source as u32)).kind,
            SourceEdgeKind::Ring { ring, .. } if self.active_ring(ring).summary.chart_turn.abs() == 1)
        };
        let mut wide_axial = Vec::new();
        let mut principal_word_sources = Vec::new();
        for (i, row) in self
            .pieces
            .chunk_by(|a, b| a.source_edge == b.source_edge)
            .enumerate()
        {
            work.charge_into_error(1)?;
            let first = row.first().expect("nonempty source carrier");
            let last = row.last().expect("nonempty source carrier");
            if first.source_edge.0 as usize != i
                || row.len() > 2
                || !first.source_range.start.is_zero()
                || !last.source_range.end.is_one()
            {
                return Ok(None);
            }
            let sheet = last
                .lift
                .checked_sub(first.lift)
                .ok_or(ResourceError::SizeOverflow)?;
            if !(-1..=1).contains(&sheet) {
                return Ok(None);
            }
            let signed = [
                first.start.try_clone_with_work(work)?,
                last.end.try_clone_with_work(work)?,
            ];
            let start = snap(&first.start, work)?;
            let mut end = snap(&last.end, work)?;
            for (old, new) in [(&first.start, &start), (&last.end, &end)] {
                if self.frame.is_literal_seam(old.x.round_with_work(work)?)
                    && !old.x.try_eq_with_work(&new.x, work)?
                {
                    return Ok(None);
                }
            }
            endpoints.push([
                start.try_clone_with_work(work)?,
                end.try_clone_with_work(work)?,
            ]);
            end.x = end.x.try_add_with_work(
                &ExactRational::from_f64(self.frame.longitude().period() * sheet as f64),
                work,
            )?;
            let directed = first.start.x.try_cmp_with_work(&first.end.x, work)?;
            let collapsed = !contracted.is_empty()
                && start.try_eq_with_work(&end, work)?
                && contracted.has_source(first.source_edge, work)?;
            let dx = end.x.try_subtract_with_work(&start.x, work)?;
            let wide = dx.try_cmp_with_work(&east, work)?.is_ge()
                || dx.try_cmp_with_work(&west, work)?.is_le();
            work.charge_product_into_error(contracted.terminals().len(), 1)?;
            let contracted_wire_axis = matches!(
                self.active_edge(SourceEdgeId(i as u32)).kind,
                SourceEdgeKind::Line { .. }
            ) && dx.is_zero()
                && (contracted.has_source(first.source_edge, work)?
                    || contracted
                        .terminals()
                        .iter()
                        .any(|&(_, edge)| edge == first.source_edge))
                && !start.y.try_eq_with_work(&end.y, work)?;
            if (collapsed && row.len() != 1)
                || (!collapsed
                    && !contracted_wire_axis
                    && start.x.try_cmp_with_work(&end.x, work)? != directed)
            {
                return Ok(None);
            }
            if wide {
                if row.len() != 1
                    || !(full_turn_rim(i)
                        || matches!(
                            self.active_edge(SourceEdgeId(i as u32)).kind,
                            SourceEdgeKind::Line { .. }
                        ))
                    || !start.x.try_cmp_with_work(&west, work)?.is_gt()
                    || !start.x.try_cmp_with_work(&east, work)?.is_lt()
                    || !end.x.try_cmp_with_work(&west, work)?.is_gt()
                    || !end.x.try_cmp_with_work(&east, work)?.is_lt()
                {
                    return Ok(None);
                }
                work.charge_into_error(1)?;
                if start.y.try_eq_with_work(&end.y, work)?
                    && self.lines.is_empty()
                    && self.rings.len() == 1
                    && self.polygons.len() == 1
                {
                    wide_axial.push(i);
                } else {
                    // The principal word class retains the existing full-turn
                    // ring and requires uncontracted source intervals.
                    if !contracted.is_empty() || clustered {
                        return Ok(None);
                    }
                    principal_word_sources.push(i);
                }
            }
            if !edges.push(
                ExactChartPiece {
                    id: ChartPieceId(u32::try_from(i).map_err(|_| ResourceError::SizeOverflow)?),
                    source_edge: first.source_edge,
                    start,
                    end,
                    source_range: ExactSourceRange {
                        start: ExactRational::zero(),
                        end: ExactRational::one(),
                    },
                    lift: first.lift,
                },
                signed,
            ) {
                return Ok(None);
            }
        }
        if edges.pieces.len() != self.edges.len() {
            return Ok(None);
        }
        // Opposite bounded caps can retain private principal words in one
        // native diagram. Their entire original and visited rim hulls are
        // separated; this admits words, not contacts or new occupied sides.
        let separated_cap_words = !principal_word_sources.is_empty()
            && !self.lines.is_empty()
            && self.separated_periodic_cap_words(grid, work)?;
        // Outside the private principal scope a wide source must be covered
        // by original shared intervals with real end pins. Noding exactly
        // partitions each nondegenerate original piece between consecutive
        // cuts; a transverse event can split that cover without ending it.
        // The staged stations below take each owner's directed cut clock.
        let require_shared_rim =
            (self.rings.len() != 1 || self.polygons.len() != 1) && !separated_cap_words;
        let needs_cover = |source: usize| require_shared_rim || !full_turn_rim(source);
        work.charge_product_into_error(principal_word_sources.len(), 1)?;
        if principal_word_sources.iter().copied().any(needs_cover) {
            work.charge_product_into_error(edges.pieces.len(), 1)?;
            let mut coverage = vec![None; edges.pieces.len()];
            for atom in &original.atoms {
                // One charge per owner plus the atom itself.
                work.charge_product_into_error(atom.owners.len().wrapping_add(1), 2)?;
                let shared = atom.owners.len() > 1
                    && atom
                        .owners
                        .iter()
                        .any(|owner| full_turn_rim(owner.source_edge.0 as usize))
                    && atom
                        .ports
                        .iter()
                        .all(|&port| !is_encoding_join(original.port(port).node));
                for owner in &atom.owners {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "every original atom owner was enrolled by the base source-piece inventory"
                    )]
                    let covered = &mut coverage[owner.source_edge.0 as usize];
                    *covered = Some(covered.unwrap_or(true) && shared);
                }
            }
            work.charge_product_into_error(principal_word_sources.len(), 1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "principal words name the enrolled source-piece rows"
            )]
            let covered = |source: usize| coverage[source] == Some(true);
            if !principal_word_sources
                .iter()
                .copied()
                .filter(|&source| needs_cover(source))
                .all(covered)
            {
                return Ok(None);
            }
        }
        // Each internal clock occurs at the directed end of exactly one atom.
        for atom in &original.atoms {
            work.charge_into_error(1)?;
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                if owner.source_range.end.is_one() {
                    continue;
                }
                let [first, last] = atom.ports;
                let port = original.port(if owner.reversed { first } else { last });
                if is_encoding_join(port.node) {
                    continue;
                }
                let at_seam = matches!(original.node(port.node).key, ExactQuotientKey::Seam(_));
                let mut site = snap(&port.point, work)?;
                let (piece, word) = edges.edit_word(owner.source_edge);
                let sheet = owner
                    .lift
                    .checked_sub(piece.lift)
                    .ok_or(ResourceError::SizeOverflow)?;
                site.x = site.x.try_add_with_work(
                    &ExactRational::from_f64(self.frame.longitude().period() * sheet as f64),
                    work,
                )?;
                word.push(PeriodicStation {
                    site,
                    clock: owner.source_range.end.try_clone_with_work(work)?,
                    kind: if at_seam {
                        PeriodicStationKind::RetainedSeam {
                            roots: point_counts.at(port.node),
                        }
                    } else {
                        PeriodicStationKind::Retained {
                            roots: point_counts.at(port.node),
                        }
                    },
                });
            }
        }
        for row in &mut edges.stations {
            work.charge_into_error(1)?;
            ordering::try_sort_by_with_work(row, work, |a, b, work| {
                a.clock.try_cmp_with_work(&b.clock, work)
            })?;
        }
        let mut encoding_sites = Vec::new();
        let (zero, one) = (ExactRational::zero(), ExactRational::one());
        for source in wide_axial {
            let (piece, word) = edges.edit_word(SourceEdgeId(source as u32));
            let mut added = Vec::new();
            for (_, [(a, start_clock), (b, end_clock)]) in directed_station_windows(
                [(&piece.start, &zero), (&piece.end, &one)],
                word.iter().map(|s| (&s.site, &s.clock)),
            ) {
                work.charge_into_error(1)?;
                let literal = |p: &ExactChartPoint, work: &mut _| -> Result<_> {
                    Ok(crate::geometry::Point::new_raw_xy(
                        p.x.round_with_work(work)?,
                        p.y.round_with_work(work)?,
                    ))
                };
                let points = [literal(a, work)?, literal(b, work)?];
                if super::grid_link_reads_as(self.frame, [&a.x, &b.x], points, work)? {
                    continue;
                }
                let result = self.fixed_grid_publication_word(
                    grid,
                    piece.source_edge,
                    [(points[0], start_clock), (points[1], end_clock)],
                    |pair, work| {
                        let x = pair.map(|p| ExactRational::from_f64(p.x));
                        super::grid_link_reads_as(self.frame, [&x[0], &x[1]], pair, work)
                    },
                    work,
                )?;
                let super::SignedGridEncoding::Visits(visits) = result else {
                    return Ok(None);
                };
                for visit in visits {
                    work.charge_into_error(1)?;
                    let site = source_chart_point(self.frame, visit.point);
                    let key = quotient_key_with_work(self.frame, &site, work)?;
                    for prior in images.iter().map(|(k, _)| k).chain(&encoding_sites) {
                        work.charge_into_error(1)?;
                        if compare_quotient_keys_with_work(prior, &key, work)?.is_eq() {
                            return Ok(None);
                        }
                    }
                    encoding_sites.push(key);
                    added.push(PeriodicStation {
                        site,
                        clock: visit.clock,
                        kind: PeriodicStationKind::Retained { roots: 0 },
                    });
                }
            }
            word.extend(added);
            ordering::try_sort_by_with_work(word, work, |a, b, work| {
                a.clock.try_cmp_with_work(&b.clock, work)
            })?;
        }
        work.charge_product_into_error(synthetic_original.len(), 1)?;
        Ok(Some(Box::new(PeriodicMovedSource {
            original,
            detached,
            contracted,
            mandatory_point_stations,
            fixed_parallel_owner: None,
            detached_members,
            images,
            clustered,
            forced_wire_joins,
            edges,
            geometry: ProxyGeometry { endpoints, points },
            encoding_sites,
            principal_word_sources,
            separated_cap_words,
            codec_joins: synthetic_original.to_vec(),
            strict_pin_gaps: Vec::new(),
            review_unedited_pins: false,
        })))
    }

    /// The complete nearest-literal visit domains of both affine original
    /// atoms are confined to one meridian. Distinct immutable endpoints
    /// force the full wire interval, not just an overlap of chosen chords.
    fn forced_wire_join<W: Work>(
        &self,
        [a, b]: [QuotientNodeId; 2],
        candidates: &mut WireJoinCandidates<'_>,
        snap: &impl Fn(&ExactChartPoint, &mut W) -> Result<ExactChartPoint>,
        work: &mut W,
    ) -> Result<Option<ForcedWireJoin>> {
        let chart = candidates.chart;
        let [a_fan, b_fan] = candidates.fans([a, b], work)?;
        for ((terminal, terminal_fan), (rim_node, rim_fan)) in
            [((a, a_fan), (b, b_fan)), ((b, b_fan), (a, a_fan))]
        {
            let [leaf] = terminal_fan else {
                continue;
            };
            let [wire] = &leaf.owners[..] else {
                continue;
            };
            if !wire.source_range.is_whole()
                || !matches!(
                    self.active_edge(wire.source_edge).kind,
                    SourceEdgeKind::Line { .. }
                )
            {
                continue;
            }
            let [a, b] = leaf.ports.map(|id| chart.port(id));
            if ![a, b]
                .iter()
                .all(|p| matches!(chart.node(p.node).key, ExactQuotientKey::Coordinate(_)))
            {
                continue;
            }
            let a = snap(&a.point, work)?;
            let b = snap(&b.point, work)?;
            if !a.x.try_eq_with_work(&b.x, work)? || !a.y.try_cmp_with_work(&b.y, work)?.is_lt() {
                continue;
            }
            let mut proved = None;
            for atom in rim_fan {
                work.charge_into_error(1)?;
                let [rim] = &atom.owners[..] else {
                    continue;
                };
                if !matches!(
                    self.active_edge(rim.source_edge).kind,
                    SourceEdgeKind::Ring { .. }
                ) {
                    continue;
                }
                let [c, d] = atom.ports.map(|id| chart.port(id));
                if ![c, d]
                    .iter()
                    .all(|p| matches!(chart.node(p.node).key, ExactQuotientKey::Coordinate(_)))
                {
                    continue;
                }
                let c = snap(&c.point, work)?;
                let d = snap(&d.point, work)?;
                if c.x.try_eq_with_work(&a.x, work)?
                    && d.x.try_eq_with_work(&a.x, work)?
                    && !c.y.try_cmp_with_work(&a.y, work)?.is_gt()
                    && !d.y.try_cmp_with_work(&b.y, work)?.is_lt()
                {
                    if proved.is_some() {
                        return Ok(None);
                    }
                    proved = Some(ForcedWireJoin {
                        terminal,
                        rim_node,
                        wire: wire.source_edge,
                        rim: rim.source_edge,
                    });
                }
            }
            if proved.is_some() {
                return Ok(proved);
            }
        }
        Ok(None)
    }

    pub(super) fn paired_meridian_ranges<W: Work>(
        &self,
        grid: PlanarGrid,
        required: &[Vec<PeriodicStation>],
        work: &mut W,
    ) -> Result<Option<PairedMeridians>> {
        if self.rings.len() != 2 || self.lines.len() != 2 || !self.source_catalog.points.is_empty()
        {
            return Ok(None);
        }
        let [a, b] = &self.lines[..] else {
            unreachable!()
        };
        if a.source_edges.len() != 1 || b.source_edges.len() != 1 {
            return Ok(None);
        }
        let [first_wire, second_wire] =
            [a, b].map(|line| self.active_edge(SourceEdgeId(line.source_edges.start as u32)));
        if first_wire.row != second_wire.row {
            return Ok(None);
        }
        let literal = |p: &ExactChartPoint, work: &mut W| -> Result<ExactChartPoint> {
            Ok(source_chart_point(
                self.frame,
                crate::geometry::Point::new_raw_xy(
                    grid.axis_literal_with_work(0, &p.x, work)?,
                    grid.axis_literal_with_work(1, &p.y, work)?,
                ),
            ))
        };
        let [p, q] = self
            .source_edge_points(first_wire.id)
            .map(|p| source_chart_point(self.frame, p));
        let [r, t] = self
            .source_edge_points(second_wire.id)
            .map(|p| source_chart_point(self.frame, p));
        if !p.x.try_eq_with_work(&q.x, work)?
            || !r.x.try_eq_with_work(&t.x, work)?
            || p.x.try_eq_with_work(&r.x, work)?
        {
            return Ok(None);
        }
        let [a, b, c, d] = [
            literal(&p, work)?,
            literal(&q, work)?,
            literal(&r, work)?,
            literal(&t, work)?,
        ];
        if a.try_eq_with_work(&b, work)?
            || !((a.try_eq_with_work(&c, work)? && b.try_eq_with_work(&d, work)?)
                || (a.try_eq_with_work(&d, work)? && b.try_eq_with_work(&c, work)?))
        {
            return Ok(None);
        }
        let original = ChartNoder {
            frame: self.frame,
            pieces: &self.pieces,
            source: self,
        }
        .node_with_work(&mut ProofNodingGrowth, work)?;
        let wires = [first_wire.id, second_wire.id];
        let mut links = Vec::new();
        let mut seen = [0_usize; 2];
        for atom in &original.atoms {
            work.charge_into_error(1)?;
            let [owner] = &atom.owners[..] else {
                return Ok(None);
            };
            if let Some((_, count)) = wires
                .into_iter()
                .zip(&mut seen)
                .find(|(wire, _)| *wire == owner.source_edge)
            {
                // Each native atom contributes at most once.
                *count = count.wrapping_add(1);
                continue;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "original atom owners name an active edge with an admitted mark row"
            )]
            let marks = &required[owner.source_edge.0 as usize];
            if marks.is_empty() {
                continue;
            }
            let [a, b] = atom.ports;
            let [p, q] =
                if owner.reversed { [b, a] } else { [a, b] }.map(|id| &original.port(id).point);
            let site = literal(p, work)?;
            if !site.try_eq_with_work(&literal(q, work)?, work)? {
                continue;
            }
            let start = &owner.source_range.start;
            let end = &owner.source_range.end;
            let authored = [start.is_zero(), end.is_one()];
            let mut backed = authored;
            for ((clock, authored), admitted) in
                [start, end].into_iter().zip(authored).zip(&mut backed)
            {
                if authored {
                    continue;
                }
                for mark in marks {
                    work.charge_into_error(1)?;
                    if clock.try_eq_with_work(&mark.clock, work)?
                        && site.try_eq_with_work(&mark.site, work)?
                    {
                        *admitted = true;
                        break;
                    }
                }
            }
            // Both ends must be backed and at least one must be a required station.
            if backed != [true; 2] || authored == [true; 2] {
                continue;
            }
            links.push(ContractedInterval {
                source: owner.source_edge,
                range: ExactSourceRange {
                    start: owner.source_range.start.try_clone_with_work(work)?,
                    end: owner.source_range.end.try_clone_with_work(work)?,
                },
                site,
            });
        }
        let [first, second] = links.as_mut_slice() else {
            return Ok(None);
        };
        if seen != [3; 2]
            || !matches!((self.active_edge(first.source).kind, self.active_edge(second.source).kind), (SourceEdgeKind::Ring { ring: a, .. }, SourceEdgeKind::Ring { ring: b, .. }) if a != b)
        {
            return Ok(None);
        }
        if first.source > second.source {
            std::mem::swap(first, second);
        }
        Ok(Some(PairedMeridians {
            original,
            wires,
            contracted: ContractedIntervals::from_admitted(
                links,
                Vec::new(),
                false,
                super::ChartGridFieldChoices::default(),
            ),
        }))
    }

    /// Sufficient separation for private signed words in different occupied
    /// cap members. Quantization is monotone, so no original-backed rim
    /// visit or link can leave its hemisphere in this scope.
    fn separated_periodic_cap_words(&self, grid: PlanarGrid, work: &mut impl Work) -> Result<bool> {
        use crate::geographic::ChartPole;
        if self.rings.len() != 2 || self.polygons.len() != 2 {
            return Ok(false);
        }
        let mut hemispheres = [false; 2];
        for ring in &self.rings {
            work.charge_into_error(1)?;
            if ring.hole || ring.interior.is_some() || ring.summary.chart_turn.abs() != 1 {
                return Ok(false);
            }
            let (north, nearest_equator) = match ring.summary.bounded_pole() {
                Some(ChartPole::North) => (true, ring.summary.south.get()),
                Some(ChartPole::South) => (false, ring.summary.north.get()),
                None => return Ok(false),
            };
            let snapped =
                grid.axis_literal_with_work(1, &ExactRational::from_f64(nearest_equator), work)?;
            let crosses_equator = if north {
                nearest_equator.min(snapped) <= 0.
            } else {
                nearest_equator.max(snapped) >= 0.
            };
            if crosses_equator {
                return Ok(false);
            }
            let [south_cap, north_cap] = &mut hemispheres;
            if std::mem::replace(if north { north_cap } else { south_cap }, true) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Certify private original ring atoms confined to their common literal.
    /// Connectivity and rank select the supported cluster class; the native
    /// sewn verifier owns exterior rotation and any loss of an open face.
    fn confined_station_clusters<W: Work>(
        &self,
        original: &NodedExactChart,
        blocks: &[&[StationImage]],
        point_counts: &OriginalPointCounts,
        aliases: &mut StationAliases,
        snap: &impl Fn(&ExactChartPoint, &mut W) -> Result<ExactChartPoint>,
        work: &mut W,
    ) -> Result<Option<ContractedIntervals>> {
        const CONFINED: u8 = 1;
        const OUTSIDE: u8 = 2;
        struct Station {
            block: usize,
            neighbors: Vec<QuotientNodeId>,
            visited: bool,
        }
        // Dense by original node ID; only nodes in admitted blocks have a station.
        struct Stations(Vec<Option<Station>>);
        impl Stations {
            #[expect(
                clippy::indexing_slicing,
                reason = "block members and atom endpoints name admitted original nodes"
            )]
            fn get(&self, node: QuotientNodeId) -> Option<&Station> {
                self.0[node.0 as usize].as_ref()
            }

            #[expect(
                clippy::indexing_slicing,
                reason = "block members and atom endpoints name admitted original nodes"
            )]
            fn slot(&mut self, node: QuotientNodeId) -> &mut Option<Station> {
                &mut self.0[node.0 as usize]
            }
        }
        work.charge_product_into_error(original.nodes.len(), 1)?;
        work.charge_product_into_error(blocks.len(), 2)?;
        let mut stations = Stations(
            std::iter::repeat_with(|| None)
                .take(original.nodes.len())
                .collect(),
        );
        let mut links_in_block = vec![0_usize; blocks.len()];
        let mut exterior = vec![false; blocks.len()];
        for (block, &stations_in_block) in blocks.iter().enumerate() {
            for (_, node) in stations_in_block {
                work.charge_into_error(1)?;
                if !matches!(original.node(*node).key, ExactQuotientKey::Coordinate(_)) {
                    return Ok(None);
                }
                *stations.slot(*node) = Some(Station {
                    block,
                    neighbors: Vec::new(),
                    visited: false,
                });
            }
        }
        let mut links = Vec::new();
        let mut terminals = Vec::new();
        let mut field_events = Vec::new();
        work.charge_product_into_error(self.rings.len(), 1)?;
        let mut ring_support = vec![0_u8; self.rings.len()];
        #[expect(
            clippy::indexing_slicing,
            reason = "ring uses address the active source-ring census"
        )]
        let mut note_ring = |ring: super::super::SourceRingId, support| {
            ring_support[ring.0 as usize] |= support;
        };
        for atom in &original.atoms {
            work.charge_into_error(1)?;
            let [a, b] = atom.ports.map(|p| original.port(p).node);
            let groups = [a, b].map(|node| stations.get(node).map(|station| station.block));
            if groups == [None, None] {
                for owner in &atom.owners {
                    work.charge_into_error(1)?;
                    if let SourceEdgeKind::Ring { ring, .. } =
                        self.active_edge(owner.source_edge).kind
                    {
                        note_ring(ring, OUTSIDE);
                    }
                }
                continue;
            }
            let mut ring = None;
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                if let SourceEdgeKind::Ring { ring: id, .. } =
                    self.active_edge(owner.source_edge).kind
                    && ring.replace(id).is_some()
                {
                    return Ok(None);
                }
            }
            let Some(ring) = ring else {
                let [owner] = atom.owners.as_ref() else {
                    return Ok(None);
                };
                let SourceEdgeKind::Line { line } = self.active_edge(owner.source_edge).kind else {
                    return Ok(None);
                };
                if self.active_line(line).source_edges.len() != 1 || !owner.source_range.is_whole()
                {
                    return Ok(None);
                }
                let terminal = match groups {
                    [Some(_), None] => a,
                    [None, Some(_)] => b,
                    _ => return Ok(None),
                };
                let [p, q] = atom.ports.map(|id| &original.port(id).point);
                let p = snap(p, work)?;
                let q = snap(q, work)?;
                if !p.x.try_eq_with_work(&q.x, work)? || p.y.try_eq_with_work(&q.y, work)? {
                    return Ok(None);
                }
                work.charge_into_error(1)?;
                terminals.push((terminal, owner.source_edge));
                continue;
            };
            if let [Some(left), Some(right)] = groups
                && left == right
            {
                // In one non-seam lift the affine axes remain in the shared
                // inverse cell over this exact original atom, not its parent.
                if a == b {
                    return Ok(None);
                }
                note_ring(ring, CONFINED);
                work.charge_into_error(3)?;
                // Each atom contributes at most one link to its block.
                #[expect(
                    clippy::indexing_slicing,
                    reason = "station block IDs address the staged block summaries and images"
                )]
                let (count, block) = (&mut links_in_block[left], blocks[left]);
                *count = count.wrapping_add(1);
                for (node, neighbor) in [(a, b), (b, a)] {
                    stations
                        .slot(node)
                        .as_mut()
                        .expect("block endpoint")
                        .neighbors
                        .push(neighbor);
                }
                let (key, _) = block.first().expect("admitted shared station block");
                let ExactQuotientKey::Coordinate(site) = key else {
                    return Ok(None);
                };
                // Compare the actual affine atom endpoints in their signed
                // port chart, not the parent ring's winding or endpoint pins.
                // A quantizer cell is convex in this single lift.
                let literal = crate::geometry::PointKey::new(crate::geometry::Point::new_raw_xy(
                    site.x.round_with_work(work)?,
                    site.y.round_with_work(work)?,
                ));
                for id in atom.ports {
                    if !snap(&original.port(id).point, work)?.try_eq_with_work(site, work)? {
                        return Ok(None);
                    }
                }
                for owner in &atom.owners {
                    work.charge_into_error(1)?;
                    let [start, end] = atom.ports;
                    let ports = if owner.reversed {
                        [end, start]
                    } else {
                        [start, end]
                    };
                    let range =
                        self.original_grid_range(owner.source_edge, &owner.source_range, work)?;
                    for (port, clock) in ports.into_iter().zip([&range.start, &range.end]) {
                        let position = &original.port(port).point;
                        if !clock.is_zero() && !clock.is_one() {
                            work.charge_into_error(1)?;
                            field_events.push((
                                literal,
                                self.grid_donor_edge(owner.source_edge),
                                clock.try_clone_with_work(work)?,
                                super::GridCrossingKey::new(
                                    [&position.x, &position.y],
                                    [&site.x, &site.y],
                                    work,
                                )?,
                            ));
                        }
                    }
                    links.push(ContractedInterval {
                        source: owner.source_edge,
                        range,
                        site: site.try_clone_with_work(work)?,
                    });
                }
            } else {
                note_ring(ring, OUTSIDE);
                for block in groups.into_iter().flatten() {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "stations carry the admitted block ID"
                    )]
                    let external = &mut exterior[block];
                    *external = true;
                }
            }
        }
        work.charge_product_into_error(ring_support.len(), 1)?;
        // Whole rings and their hosts require a different withdrawal proof.
        if ring_support.contains(&CONFINED) {
            return Ok(None);
        }
        ordering::try_sort_by_with_work(&mut terminals, work, |a, b, _| Ok(a.0.cmp(&b.0)))?;
        let mut pending = Vec::new();
        let mut confined_cycle = false;
        for ((&block, &link_count), &has_exterior) in
            blocks.iter().zip(&links_in_block).zip(&exterior)
        {
            work.charge_into_error(1)?;
            if !has_exterior {
                return Ok(None);
            }
            let mut anchor = None;
            let mut isolated = Vec::new();
            let mut has_terminal = false;
            let mut connected = 0_usize;
            for &(_, node) in block {
                work.charge_into_error(1)?;
                if stations
                    .get(node)
                    .expect("block station")
                    .neighbors
                    .is_empty()
                {
                    if !terminals.is_empty() {
                        work.charge_into_error(u64::from(terminals.len().ilog2()) + 1)?;
                        if terminals
                            .binary_search_by_key(&node, |entry| entry.0)
                            .is_ok()
                        {
                            has_terminal = true;
                            continue;
                        }
                    }
                    if point_counts.at(node) == 0 {
                        return Ok(None);
                    }
                    isolated.push(node);
                } else {
                    // Only neighbors in this block can contribute to its rank.
                    connected = connected.wrapping_add(1);
                    anchor.get_or_insert(node);
                }
            }
            let Some(anchor) = anchor else {
                return Ok(None);
            };
            let path = link_count.checked_add(1) == Some(connected);
            match link_count {
                _ if path => {},
                n if n == connected && !confined_cycle && !has_terminal => {
                    confined_cycle = true;
                },
                _ => return Ok(None),
            }
            for node in isolated {
                work.charge_into_error(1)?;
                aliases.record(
                    node,
                    if path {
                        MandatoryPointStation::ConfinedPath(anchor)
                    } else {
                        MandatoryPointStation::ConfinedFace(anchor)
                    },
                );
            }
            let mut reached = 0_usize;
            pending.push(anchor);
            while let Some(node) = pending.pop() {
                work.charge_into_error(1)?;
                let station = stations
                    .slot(node)
                    .as_mut()
                    .expect("tree node stays in its block");
                if std::mem::replace(&mut station.visited, true) {
                    continue;
                }
                // A station contributes on its first visit only.
                reached = reached.wrapping_add(1);
                work.charge_product_into_error(station.neighbors.len(), 1)?;
                pending.extend(&station.neighbors);
            }
            // Rank alone could hide a disconnected loop beside an open path.
            if reached != connected {
                return Ok(None);
            }
        }
        ordering::try_sort_by_with_work(&mut links, work, |a, b, work| {
            if a.source == b.source {
                a.range.start.try_cmp_with_work(&b.range.start, work)
            } else {
                Ok(a.source.cmp(&b.source))
            }
        })?;
        ordering::try_sort_by_with_work(&mut field_events, work, |a, b, _| {
            Ok((a.0, a.1).cmp(&(b.0, b.1)))
        })?;
        let mut fields = super::ChartGridFieldChoices::default();
        for group in field_events.chunk_by(|a, b| (a.0, a.1) == (b.0, b.1)) {
            let [first, tail @ ..] = group else {
                continue;
            };
            let mut winner = first;
            for event in tail {
                work.charge_into_error(1)?;
                if event.3.compare(&winner.3, work)?.is_lt() {
                    winner = event;
                }
            }
            work.charge_into_error(1)?;
            fields
                .entries
                .push((winner.0, winner.1, winner.2.try_clone_with_work(work)?));
        }
        Ok(Some(ContractedIntervals::from_admitted(
            links,
            terminals,
            confined_cycle,
            fields,
        )))
    }

    /// Preserve every real station and its original directed clock for a
    /// nonpolar areal drawing, including mixed winding. Shared runs retain
    /// each owner's independent partition for the native embedding review.
    /// Without a seam, only named incidental pin gaps trigger this recovery;
    /// an ordinary-strip decline is not permission for unrelated recourse.
    pub(in crate::geometry::topology) fn moved_signed_grid_chart(
        &self,
        grid: PlanarGrid,
        uses_seam: bool,
        located: &[super::LocatedGridPin],
        work: &mut impl Work,
    ) -> Result<Option<PeriodicGridRoute>> {
        if self.polygons.is_empty()
            || (!uses_seam && self.lines.is_empty() && self.source_catalog.points.is_empty())
            || self.has_projected_grid_components()
            || self.retained_grid_edges.is_some()
        {
            return Ok(None);
        }
        let pole = self
            .frame
            .chart_pole_latitude(crate::geographic::ChartPole::North);
        for ring in &self.rings {
            work.charge_into_error(1)?;
            if !Self::admits_grid_winding(ring)
                || ring.summary.south.get() <= -pole
                || ring.summary.north.get() >= pole
            {
                return Ok(None);
            }
        }
        let original = ChartNoder {
            frame: self.frame,
            pieces: &self.pieces,
            source: self,
        }
        .node_with_work(&mut ProofNodingGrowth, work)?;
        let synthetic = super::signed_grid_codec_joins(&original, work)?;
        let Some(mut prepared) = self.prepare_signed_station_move(
            original,
            &synthetic,
            grid,
            false,
            true,
            !located.is_empty(),
            (Vec::new(), Vec::new()),
            work,
        )?
        else {
            return Ok(None);
        };
        if !located.is_empty() {
            work.charge_product_into_error(prepared.mandatory_point_stations.len(), 1)?;
            if !prepared.principal_word_sources.is_empty()
                || prepared.clustered
                || !prepared.contracted.is_empty()
                || prepared
                    .mandatory_point_stations
                    .iter()
                    .flatten()
                    .any(|station| !station.is_wire_terminal())
            {
                return Ok(None);
            }
            let zero = ExactRational::zero();
            let one = ExactRational::one();
            let mut gaps = Vec::new();
            for pin in located {
                work.charge_into_error(1)?;
                let mut found = false;
                for (at, [prev, next]) in directed_station_windows(
                    [&zero, &one],
                    prepared
                        .edges
                        .required_stations(SourceEdgeId(pin.source as u32))
                        .iter()
                        .map(|mark| &mark.clock),
                ) {
                    work.charge_into_error(1)?;
                    if !pin.bounds[0].try_cmp_with_work(prev, work)?.is_lt()
                        && !pin.bounds[1].try_cmp_with_work(next, work)?.is_gt()
                    {
                        work.charge_into_error(1)?;
                        gaps.push(PeriodicGap {
                            source: pin.source,
                            at,
                        });
                        found = true;
                        break;
                    }
                }
                if !found {
                    return Ok(None);
                }
            }
            ordering::try_sort_with_work(&mut gaps, work)?;
            work.charge_product_into_error(gaps.len(), 1)?;
            gaps.dedup();
            prepared.strict_pin_gaps = gaps;
            prepared.review_unedited_pins = true;
            return Ok(Some(PeriodicGridRoute::JointWords(prepared)));
        }
        if !prepared.principal_word_sources.is_empty() {
            return Ok(uses_seam.then_some(PeriodicGridRoute::JointWords(prepared)));
        }
        let mut conflict = InitialShared::None;
        let Some(RealizedPeriodicMove {
            chart,
            synthetic,
            stations,
        }) = self.realize_periodic_move(
            &prepared,
            &[],
            grid,
            Some(&mut conflict),
            true,
            false,
            work,
        )?
        else {
            return Ok(match conflict {
                InitialShared::Compound(conflict) if uses_seam => {
                    Some(PeriodicGridRoute::CompoundShared { prepared, conflict })
                },
                InitialShared::IncidentalPins(gaps) => {
                    prepared.strict_pin_gaps = gaps;
                    Some(PeriodicGridRoute::JointWords(prepared))
                },
                InitialShared::None
                | InitialShared::Forced
                | InitialShared::Parallel(..)
                | InitialShared::Grouped(..)
                | InitialShared::Retry(_)
                | InitialShared::Compound(_) => None,
            });
        };
        if !uses_seam {
            return Ok(None);
        }
        let forced = prepared.contracted.is_empty()
            && has_new_shared_runs(&prepared.original, &chart, work)?;
        Ok(Some(PeriodicGridRoute::Ready {
            chart,
            synthetic,
            proof: PeriodicRouteProof::Moved {
                prepared,
                stations,
                forced,
            },
        }))
    }

    fn realize_periodic_move<W: Work>(
        &self,
        prepared: &PeriodicMovedSource,
        optional: &[std::rc::Rc<PeriodicVisit>],
        grid: PlanarGrid,
        mut shared: Option<&mut InitialShared>,
        allow_shared: bool,
        independent_sites: bool,
        work: &mut W,
    ) -> Result<Option<RealizedPeriodicMove>> {
        let (original, images, geometry) =
            (&prepared.original, &prepared.images, &prepared.geometry);
        let mut pieces = Vec::new();
        for piece in &prepared.edges.pieces {
            work.charge_into_error(1)?;
            pieces.push(ExactChartPiece {
                id: piece.id,
                source_edge: piece.source_edge,
                start: piece.start.try_clone_with_work(work)?,
                end: piece.end.try_clone_with_work(work)?,
                source_range: ExactSourceRange {
                    start: ExactRational::zero(),
                    end: ExactRational::one(),
                },
                lift: piece.lift,
            });
        }
        let mut stations = Vec::new();
        for row in &prepared.edges.stations {
            work.charge_into_error(1)?;
            let mut copy = Vec::new();
            for mark in row {
                work.charge_into_error(1)?;
                let kind = match mark.kind {
                    PeriodicStationKind::Retained { roots } => {
                        PeriodicStationKind::Retained { roots }
                    },
                    PeriodicStationKind::RetainedSeam { roots } => {
                        PeriodicStationKind::RetainedSeam { roots }
                    },
                    PeriodicStationKind::SignedSeam { .. } => {
                        unreachable!("prepared stations precede seam encoding")
                    },
                };
                copy.push(PeriodicStation {
                    site: mark.site.try_clone_with_work(work)?,
                    clock: mark.clock.try_clone_with_work(work)?,
                    kind,
                });
            }
            stations.push(copy);
        }
        // Descending required link indices keep every insertion local to its
        // original slot, regardless of which phase discovered the visit.
        for visit in optional.iter().rev() {
            visit.insert_into(&mut stations, work)?;
        }
        let Some(pieces) = self.stage_periodic_stations(
            pieces,
            &stations,
            allow_shared,
            &prepared.contracted,
            work,
        )?
        else {
            return Ok(None);
        };
        let Some(pieces) = self.split_periodic_signed_seam(pieces, &mut stations, grid, work)?
        else {
            return Ok(None);
        };
        let Some(pieces) = prepared.contracted.remove_zero_pieces(pieces, work)? else {
            return Ok(None);
        };
        let noder = ChartNoder {
            frame: self.frame,
            pieces: &pieces,
            source: geometry,
        };
        let mut chart = if !prepared.strict_pin_gaps.is_empty()
            && shared.is_none()
            && !allow_shared
            && !independent_sites
            && !prepared.clustered
            && prepared.contracted.is_empty()
            && prepared.forced_wire_joins.is_empty()
        {
            // Every required/optional station and signed seam split is now a
            // piece endpoint. This strict word allows no extra partition port;
            // refining an interior clock would only make its verifier decline.
            let Some(chart) = noder.node_prescribed_partitions(work)? else {
                return Ok(None);
            };
            chart
        } else {
            noder.node_with_work(&mut ProofNodingGrowth, work)?
        };
        // Contraction never authorizes a *new* bundle. The native signed
        // verifier checks that any surviving bundle already existed at
        // exactly these directed original clocks.
        let may_force_shared = allow_shared && prepared.contracted.is_empty();
        if prepared.clustered {
            let Some(groups) =
                self.certify_periodic_groups(original, &chart, images, &geometry.endpoints, work)?
            else {
                return Ok(None);
            };
            let Some(synthetic) = self
                .certify_compound_forced_runs(prepared, &mut chart, &stations, None, grid, work)?
            else {
                return Ok(None);
            };
            if let Some(shared) = shared {
                *shared = InitialShared::Grouped(chart, synthetic, groups);
            }
            return Ok(None);
        }
        if !allow_shared
            && prepared.contracted.is_empty()
            && let Some(shared) = shared.as_deref_mut()
        {
            for atom in &chart.atoms {
                work.charge_into_error(1)?;
                if atom.owners.len() < 2 {
                    continue;
                }
                let mut targets = Vec::new();
                let mut forced = None;
                for owner in &atom.owners {
                    work.charge_into_error(1)?;
                    let edge = owner.source_edge;
                    let [start, end] = geometry.edge_endpoints(edge.0 as usize);
                    // These are the quantized original endpoints, not the
                    // ends of the shared atom. Monotone affine quantization
                    // traps every source-backed visit at this latitude. The
                    // continuous monotone word between fixed endpoint lifts
                    // then covers this same atom without any optional visit.
                    if start.y.try_eq_with_work(&end.y, work)? {
                        if forced.is_some_and(|prior| prior != edge) {
                            *shared = if let Some((synthetic, surviving_bands)) =
                                self.certify_forced_parallel(prepared, &pieces, &chart, work)?
                            {
                                InitialShared::Parallel(chart, synthetic, surviving_bands)
                            } else {
                                InitialShared::Forced
                            };
                            return Ok(None);
                        }
                        forced = Some(edge);
                    } else {
                        targets.push(edge);
                    }
                }
                ordering::try_sort_with_work(&mut targets, work)?;
                work.charge_product_into_error(targets.len(), 1)?;
                targets.dedup();
                *shared = InitialShared::Retry(targets);
                return Ok(None);
            }
        }
        // An existing original bundle does not remove authority to attach
        // a different, originally private wire. Do not send this proof to
        // heuristic retry consumers which do not consume the receipt.
        let added = if allow_shared && shared.is_some() && !prepared.forced_wire_joins.is_empty() {
            if prepared.contracted.needs_lost_face() {
                return Ok(None);
            }
            self.originally_private_forced_wires(prepared, &chart, work)?
        } else if may_force_shared && shared.is_some() {
            work.charge_product_into_error(original.atoms.len(), 1)?;
            if original.atoms.iter().any(|a| a.owners.len() > 1) {
                self.originally_private_forced_wires(prepared, &chart, work)?
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };
        if !prepared.forced_wire_joins.is_empty() && added.is_empty() {
            return Ok(None);
        }
        let synthetic = if prepared.forced_wire_joins.is_empty()
            && may_force_shared
            && has_new_shared_runs(original, &chart, work)?
        {
            let Some(synthetic) = self
                .certify_compound_forced_runs(prepared, &mut chart, &stations, None, grid, work)?
            else {
                if let Some(conflict) = shared {
                    let (manifest, extras) =
                        self.compound_shared_conflict(geometry, &chart, work)?;
                    if !manifest.pairs.is_empty()
                        && self
                            .certify_periodic_grid_partitions(
                                &chart,
                                &stations,
                                true,
                                &ContractedIntervals::default(),
                                &mut |edge, port, work: &mut W| {
                                    work.charge_product_into_error(
                                        extras.len().ilog2() as usize + 1,
                                        1,
                                    )?;
                                    Ok(extras.binary_search(&(edge.0, port.0)).is_ok())
                                },
                                work,
                            )?
                            .is_some()
                    {
                        *conflict = InitialShared::Compound(manifest);
                    }
                }
                return Ok(None);
            };
            synthetic
        } else if !added.is_empty() {
            let Some(synthetic) = self.certify_compound_forced_runs(
                prepared,
                &mut chart,
                &stations,
                Some(&added),
                grid,
                work,
            )?
            else {
                return Ok(None);
            };
            chart.grid_forced_wires = added;
            synthetic
        } else {
            let Some(synthetic) = self.certify_periodic_grid_partitions(
                &chart,
                &stations,
                allow_shared,
                &prepared.contracted,
                &mut |_, _, _| Ok(false),
                work,
            )?
            else {
                if let Some(conflict) = shared {
                    let targets = if self.lines.is_empty() {
                        Vec::new()
                    } else {
                        self.mixed_periodic_contact_conflicts(prepared, &chart, work)?
                    };
                    if !targets.is_empty() {
                        *conflict = InitialShared::Retry(targets);
                    } else if allow_shared
                        && prepared.contracted.is_empty()
                        && !prepared.clustered
                        && prepared.mandatory_point_stations.is_empty()
                        && (!self.lines.is_empty() || !chart.source_point_ports.is_empty())
                    {
                        let gaps = self.incidental_pin_gaps(prepared, &chart, work)?;
                        if !gaps.is_empty() {
                            *conflict = InitialShared::IncidentalPins(gaps);
                        }
                    }
                }
                return Ok(None);
            };
            synthetic
        };
        // Strict latitude-band separation is a fast proof, not authority
        // over a backed point encounter. The paired consumer must check
        // the original host of every surviving span in the native graph.
        if !prepared.detached.is_empty() && !independent_sites && chart.grid_forced_wires.is_empty()
        {
            if self.rings.len() == 2
                && self.pointwise_periodic_lower(&self.pieces, work)?
                    != self.pointwise_periodic_lower(&pieces, work)?
            {
                return Ok(None);
            }
            let Some(detached) =
                self.periodic_detached_bands(&pieces, &prepared.detached_members, work)?
            else {
                return Ok(None);
            };
            work.charge_product_into_error(detached.len(), 1)?;
            if detached != prepared.detached {
                return Ok(None);
            }
        }
        // The ordered partition certifies all occurrences, not just the site
        // census. Match the now-proved distinct physical groups by exact key.
        let mut actual = Vec::new();
        for node in &chart.nodes {
            work.charge_into_error(1)?;
            if synthetic.get(node.id.0 as usize).copied().unwrap_or(false) {
                continue;
            }
            let mut is_optional = false;
            for key in optional
                .iter()
                .filter(|v| v.contact.is_none())
                .map(|v| &v.key)
                .chain(&prepared.encoding_sites)
            {
                work.charge_into_error(1)?;
                if compare_quotient_keys_with_work(key, &node.key, work)?.is_eq() {
                    is_optional = true;
                    break;
                }
            }
            if !is_optional {
                actual.push(node);
            }
        }
        if prepared.contracted.is_empty() && actual.len() != images.len() {
            return Ok(None);
        }
        ordering::try_sort_by_with_work(&mut actual, work, |a, b, work| {
            compare_quotient_keys_with_work(&a.key, &b.key, work)
        })?;
        work.charge_product_into_error(original.nodes.len(), 1)?;
        let mut mapping = StationImages::new(original.nodes.len());
        if prepared.contracted.is_empty() {
            for (node, (key, original)) in actual.into_iter().zip(images) {
                if !compare_quotient_keys_with_work(&node.key, key, work)?.is_eq() {
                    return Ok(None);
                }
                mapping.record(*original, node.id);
            }
        } else {
            let mut images = images.iter().peekable();
            for node in actual {
                let Some((key, original)) = images.next() else {
                    return Ok(None);
                };
                if !compare_quotient_keys_with_work(&node.key, key, work)?.is_eq() {
                    return Ok(None);
                }
                mapping.record(*original, node.id);
                while let Some((key, original)) = images.peek()
                    && compare_quotient_keys_with_work(&node.key, key, work)?.is_eq()
                {
                    mapping.record(*original, node.id);
                    images.next();
                }
            }
            if images.next().is_some() {
                return Ok(None);
            }
        }
        for join in &prepared.forced_wire_joins {
            work.charge_into_error(1)?;
            let Some(node) = mapping.at(join.rim_node) else {
                return Ok(None);
            };
            mapping.record(join.terminal, node);
        }
        // Root ordinals survive even where several authored points share a
        // physical station. No root may switch to another group.
        for (ordinal, (&a, &b)) in original
            .source_point_ports
            .iter()
            .zip(&chart.source_point_ports)
            .enumerate()
        {
            work.charge_into_error(1)?;
            let (a, b) = (original.port(a), chart.port(b));
            let anchor = prepared
                .mandatory_point_stations
                .get(ordinal)
                .copied()
                .flatten()
                .map_or(a.node, MandatoryPointStation::anchor);
            if mapping.at(anchor) != Some(b.node)
                || (matches!(original.node(a.node).key, ExactQuotientKey::Seam(_))
                    && !a.point.x.try_eq_with_work(&b.point.x, work)?)
            {
                return Ok(None);
            }
        }
        prepared
            .contracted
            .retain_fields(&mut chart.grid_field_choices, work)?;
        Ok(Some(RealizedPeriodicMove {
            chart,
            synthetic,
            stations: mapping.into_rows(),
        }))
    }

    /// Accumulate occupied edge-family support in each node's issuing chart.
    #[expect(
        clippy::indexing_slicing,
        reason = "each atom port resolves to a physical node of the chart that sized the support bank"
    )]
    fn periodic_node_supports<'a, W: Work>(
        &self,
        chart: &'a NodedExactChart,
        work: &mut W,
    ) -> Result<PeriodicNodeSupports<'a>> {
        work.charge_product_into_error(chart.nodes.len(), 1)?;
        let mut by_node = vec![PeriodicNodeSupport::NO_EDGE; chart.nodes.len()];
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let family = match self.active_edge(owner.source_edge).kind {
                    SourceEdgeKind::Line { .. } => PeriodicNodeSupport::WIRE,
                    SourceEdgeKind::Ring { .. } => PeriodicNodeSupport::RIM,
                };
                for port in atom.ports {
                    by_node[chart.port(port).node.0 as usize].include(family);
                }
            }
        }
        Ok(PeriodicNodeSupports { chart, by_node })
    }

    /// Paths with no original mixed incidence need a complete open-band
    /// receipt; an attached path is instead reviewed by directed face sides.
    fn mixed_periodic_detached_members(
        &self,
        chart: &NodedExactChart,
        work: &mut impl Work,
    ) -> Result<Vec<super::super::SourceLineId>> {
        let mixed = self.periodic_node_supports(chart, work)?;
        work.charge_product_into_error(self.lines.len(), 1)?;
        let mut attached = vec![false; self.lines.len()];
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            if mixed.touches_mixed(atom) {
                for owner in &atom.owners {
                    work.charge_into_error(1)?;
                    if let SourceEdgeKind::Line { line } = self.active_edge(owner.source_edge).kind
                    {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "active line edges carry original line ordinals in this chart inventory"
                        )]
                        let present = &mut attached[line.0 as usize];
                        *present = true;
                    }
                }
            }
        }
        work.charge_product_into_error(self.lines.len(), 1)?;
        Ok(self
            .lines
            .iter()
            .zip(attached)
            .filter_map(|(line, attached)| (!attached).then_some(line.id))
            .collect())
    }

    /// An unplanned mixed node gives the existing reversible frontier a
    /// concrete set of original carriers to repair. A mere failure to
    /// certify the complete partition does not justify speculative retries.
    fn mixed_periodic_contact_conflicts<W: Work>(
        &self,
        prepared: &PeriodicMovedSource,
        chart: &NodedExactChart,
        work: &mut W,
    ) -> Result<Vec<SourceEdgeId>> {
        let mut mixed = self.periodic_node_supports(chart, work)?;
        for (node, support) in chart.nodes.iter().zip(&mut mixed.by_node) {
            work.charge_into_error(1)?;
            if *support != PeriodicNodeSupport::MIXED {
                continue;
            }
            let lo = try_partition_point(&prepared.images, |(existing, _)| {
                Ok(compare_quotient_keys_with_work(existing, &node.key, work)?.is_lt())
            })?;
            if let Some((key, _)) = prepared.images.get(lo)
                && compare_quotient_keys_with_work(key, &node.key, work)?.is_eq()
            {
                *support = PeriodicNodeSupport::NO_EDGE;
            }
        }
        let mut targets = Vec::new();
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            if mixed.touches_mixed(atom) {
                work.charge_product_into_error(atom.owners.len(), 1)?;
                targets.extend(atom.owners.iter().map(|owner| owner.source_edge));
            }
        }
        ordering::try_sort_with_work(&mut targets, work)?;
        work.charge_product_into_error(targets.len(), 1)?;
        targets.dedup();
        Ok(targets)
    }

    /// A fixed point or wire station with no original rim incidence needs
    /// an edit to each rim slot that reaches it in the mandatory drawing.
    /// A genuine incidence elsewhere on the wire does not change this
    /// obligation. Keep its partition and verify all contacts natively.
    fn incidental_pin_gaps(
        &self,
        prepared: &PeriodicMovedSource,
        drawn: &NodedExactChart,
        work: &mut impl Work,
    ) -> Result<Vec<PeriodicGap>> {
        let old_support = self.periodic_node_supports(&prepared.original, work)?;
        let new_support = self.periodic_node_supports(drawn, work)?;
        work.charge_product_into_error(drawn.nodes.len(), 1)?;
        let mut contacts = vec![false; drawn.nodes.len()];
        for ((node, &support), contact) in drawn
            .nodes
            .iter()
            .zip(&new_support.by_node)
            .zip(&mut contacts)
        {
            work.charge_into_error(1)?;
            if support != PeriodicNodeSupport::MIXED
                || !matches!(node.key, ExactQuotientKey::Coordinate(_))
            {
                continue;
            }
            if let Some(old) = prepared.original_station(&node.key, work)? {
                *contact = old_support.at_node(old) == PeriodicNodeSupport::WIRE;
            }
        }
        debug_assert_eq!(
            prepared.original.source_point_ports.len(),
            drawn.source_point_ports.len()
        );
        for (&old_port, &new_port) in prepared
            .original
            .source_point_ports
            .iter()
            .zip(&drawn.source_point_ports)
        {
            work.charge_into_error(1)?;
            let old = prepared.original.port(old_port).node;
            let new = drawn.port(new_port).node;
            if old_support.at_node(old) == PeriodicNodeSupport::NO_EDGE
                && new_support.at_node(new) == PeriodicNodeSupport::RIM
                && matches!(
                    drawn.node(new).key,
                    ExactQuotientKey::Coordinate(_) | ExactQuotientKey::Seam(_)
                )
            {
                // The same authored point ordinal still owns its fixed
                // image. The drawn cut identifies a gap, never a donor.
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the new point port names a node in this drawn quotient"
                )]
                let contact = &mut contacts[new.0 as usize];
                *contact = true;
            }
        }
        let mut gaps = Vec::new();
        for atom in &drawn.atoms {
            work.charge_into_error(1)?;
            for (side, port) in atom.ports.into_iter().enumerate() {
                let node = drawn.port(port).node;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "drawn ports use the same quotient node census as the contact mask"
                )]
                let contact = contacts[node.0 as usize];
                if !contact {
                    continue;
                }
                for owner in &atom.owners {
                    work.charge_into_error(1)?;
                    let source = owner.source_edge.0 as usize;
                    let wire = matches!(
                        self.active_edge(owner.source_edge).kind,
                        SourceEdgeKind::Line { .. }
                    );
                    let clock = if (side == 0) == owner.reversed {
                        &owner.source_range.end
                    } else {
                        &owner.source_range.start
                    };
                    let mut fixed = clock.is_zero() || clock.is_one();
                    let mut at = prepared
                        .edges
                        .required_stations(SourceEdgeId(source as u32))
                        .len();
                    if !fixed {
                        for (index, mark) in prepared
                            .edges
                            .required_stations(SourceEdgeId(source as u32))
                            .iter()
                            .enumerate()
                        {
                            work.charge_into_error(1)?;
                            match clock.try_cmp_with_work(&mark.clock, work)? {
                                std::cmp::Ordering::Equal => {
                                    fixed = true;
                                    break;
                                },
                                std::cmp::Ordering::Less => {
                                    at = index;
                                    break;
                                },
                                std::cmp::Ordering::Greater => {},
                            }
                        }
                    }
                    if fixed && wire {
                        continue;
                    }
                    if fixed || wire {
                        // This proof neither moves an authored rim station
                        // nor repairs an unplanned open wire intersection.
                        return Ok(Vec::new());
                    }
                    work.charge_into_error(1)?;
                    gaps.push(PeriodicGap { source, at });
                }
            }
        }
        ordering::try_sort_with_work(&mut gaps, work)?;
        work.charge_product_into_error(gaps.len(), 1)?;
        gaps.dedup();
        Ok(gaps)
    }

    /// Inventory unconfined shared intervals by owner identity, not atom
    /// ordinals or node positions, which change on every rebuild.
    fn compound_shared_conflict(
        &self,
        geometry: &ProxyGeometry,
        chart: &NodedExactChart,
        work: &mut impl Work,
    ) -> Result<(CompoundSharedConflict, Vec<(u32, u32)>)> {
        let (mut pairs, mut targets, mut extras) = (Vec::new(), Vec::new(), Vec::new());
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            if atom.owners.len() < 2 {
                continue;
            }
            let [a, b] = atom.ports.map(|p| &chart.port(p).point);
            let horizontal = a.y.try_eq_with_work(&b.y, work)?;
            let vertical = a.x.try_eq_with_work(&b.x, work)?;
            let mut sources = Vec::new();
            work.charge_product_into_error(atom.owners.len(), 1)?;
            for owner in &atom.owners {
                let [a, b] = geometry.edge_endpoints(owner.source_edge.0 as usize);
                let movable = !(horizontal && a.y.try_eq_with_work(&b.y, work)?
                    || vertical && a.x.try_eq_with_work(&b.x, work)?);
                sources.push((owner.source_edge, movable));
                if movable {
                    targets.push(owner.source_edge);
                }
            }
            let prior = pairs.len();
            let mut remaining = sources.as_slice();
            while let Some((&(a, am), tail)) = remaining.split_first() {
                remaining = tail;
                for &(b, bm) in tail {
                    work.charge_into_error(1)?;
                    if am || bm {
                        pairs.push((a.min(b), a.max(b)));
                    }
                }
            }
            if pairs.len() != prior {
                work.charge_product_into_error(sources.len(), 2)?;
                for (source, _) in sources {
                    extras.extend(atom.ports.map(|port| (source.0, port.0)));
                }
            }
        }
        ordering::try_sort_with_work(&mut pairs, work)?;
        ordering::try_sort_with_work(&mut targets, work)?;
        work.charge_product_into_error(pairs.len(), 1)?;
        work.charge_product_into_error(targets.len(), 1)?;
        pairs.dedup();
        targets.dedup();
        ordering::try_sort_with_work(&mut extras, work)?;
        Ok((CompoundSharedConflict { pairs, targets }, extras))
    }

    /// A whole original private wire can add a separately certified run
    /// without granting relabelling permission to any original bundle.
    fn originally_private_forced_wires(
        &self,
        prepared: &PeriodicMovedSource,
        chart: &NodedExactChart,
        work: &mut impl Work,
    ) -> Result<Vec<super::super::ForcedWireInterval>> {
        work.charge_product_into_error(self.edges.len(), 1)?;
        let mut private = vec![false; self.edges.len()];
        for atom in &prepared.original.atoms {
            work.charge_into_error(1)?;
            if let [owner] = &atom.owners[..]
                && owner.source_range.is_whole()
                && matches!(
                    self.active_edge(owner.source_edge).kind,
                    SourceEdgeKind::Line { .. }
                )
            {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "original owner edge IDs address the admitted active edge census"
                )]
                let private_owner = &mut private[owner.source_edge.0 as usize];
                *private_owner = true;
            }
        }
        let mut added = Vec::new();
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            if atom.owners.len() > 1 {
                for owner in &atom.owners {
                    work.charge_into_error(1)?;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "drawn ownership retains original active edge IDs"
                    )]
                    let private_owner = private[owner.source_edge.0 as usize];
                    if private_owner {
                        added.push(super::super::ForcedWireInterval {
                            source: owner.source_edge,
                            range: ExactSourceRange {
                                start: owner.source_range.start.try_clone_with_work(work)?,
                                end: owner.source_range.end.try_clone_with_work(work)?,
                            },
                        });
                    }
                }
            }
        }
        Ok(added)
    }

    /// New common axis intervals may introduce visits at a foreign participant's
    /// station, but only into a complete originally confined route. Each
    /// positive shared atom must be forced for every owner, not just one.
    fn certify_compound_forced_runs<W: Work>(
        &self,
        prepared: &PeriodicMovedSource,
        chart: &mut NodedExactChart,
        stations: &[Vec<PeriodicStation>],
        wires: Option<&[super::super::ForcedWireInterval]>,
        grid: PlanarGrid,
        work: &mut W,
    ) -> Result<Option<Vec<bool>>> {
        let mut extras = Vec::new();
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            // A meridian attachment carries its exact original owner pair;
            // it neither changes the axis of neighboring atoms nor grants
            // them cover. Every positive span of that wire must be shared
            // with the certified rim. The existing parallel path still
            // requires confinement of each of its original owners below.
            let mut meridian = false;
            for owner in &atom.owners {
                if prepared.forced_wire_joins.is_empty() {
                    break;
                }
                work.charge_into_error(u64::from(prepared.forced_wire_joins.len().ilog2()) + 1)?;
                if let Ok(i) = prepared
                    .forced_wire_joins
                    .binary_search_by_key(&owner.source_edge, |join| join.wire)
                {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the sorted join inventory issued this successful search index"
                    )]
                    let join = &prepared.forced_wire_joins[i];
                    if atom.owners.len() != 2
                        || !atom.owners.iter().any(|peer| peer.source_edge == join.rim)
                    {
                        return Ok(None);
                    }
                    meridian = true;
                }
            }
            if atom.owners.len() < 2 || !forced_atom_has_wire(atom, wires, work)? {
                continue;
            }
            let [a, b] = atom.ports.map(|p| &chart.port(p).point);
            let ordinate: fn(&ExactChartPoint) -> &ExactRational =
                if meridian { |p| &p.x } else { |p| &p.y };
            if !ordinate(a).try_eq_with_work(ordinate(b), work)? {
                return Ok(None);
            }
            let mut rings = 0_usize;
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let id = owner.source_edge.0 as usize;
                rings = rings.wrapping_add(usize::from(matches!(
                    self.active_edge(owner.source_edge).kind,
                    SourceEdgeKind::Ring { .. }
                )));
                let [u, v] = prepared.geometry.edge_endpoints(id);
                if !ordinate(u).try_eq_with_work(ordinate(a), work)?
                    || !ordinate(v).try_eq_with_work(ordinate(a), work)?
                {
                    return Ok(None);
                }
                for p in atom.ports {
                    extras.push((owner.source_edge.0, p.0));
                }
            }
            if if prepared.clustered {
                rings != atom.owners.len()
            } else {
                rings != 1
            } {
                return Ok(None);
            }
        }
        if extras.is_empty() && !prepared.clustered {
            return Ok(None);
        }
        ordering::try_sort_with_work(&mut extras, work)?;
        let Some(mut synthetic) = self.certify_periodic_grid_partitions(
            chart,
            stations,
            true,
            &prepared.contracted,
            &mut |edge, port, work: &mut W| {
                work.charge_product_into_error(extras.len().ilog2() as usize + 1, 1)?;
                Ok(extras.binary_search(&(edge.0, port.0)).is_ok())
            },
            work,
        )?
        else {
            return Ok(None);
        };
        if prepared.clustered {
            work.charge_product_into_error(chart.nodes.len(), 1)?;
            synthetic.resize(chart.nodes.len(), false);
            let mut image_cursor = 0_usize;
            let mut nodes = chart.nodes.iter().collect::<Vec<_>>();
            ordering::try_sort_by_with_work(&mut nodes, work, |a, b, work| {
                compare_quotient_keys_with_work(&a.key, &b.key, work)
            })?;
            for node in nodes {
                work.charge_into_error(1)?;
                let mut real = false;
                while let Some((key, _)) = prepared.images.get(image_cursor) {
                    match compare_quotient_keys_with_work(key, &node.key, work)? {
                        std::cmp::Ordering::Less => return Ok(None),
                        std::cmp::Ordering::Equal => {
                            image_cursor = image_cursor.wrapping_add(1);
                            real = true;
                        },
                        std::cmp::Ordering::Greater => break,
                    }
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "sorted nodes retain original ordinals in this drawn quotient census"
                )]
                let flag = &mut synthetic[node.id.0 as usize];
                if real {
                    *flag = false;
                } else if !*flag {
                    return Ok(None);
                }
            }
            if image_cursor != prepared.images.len() {
                return Ok(None);
            }
        }
        // Validate signed inverse authority and bind independent original
        // clocks. Existing required station clocks always take precedence.
        if !self.bind_forced_parallel_fields(
            chart,
            &synthetic,
            Some(stations),
            wires,
            grid,
            work,
        )? {
            return Ok(None);
        }
        Ok(Some(synthetic))
    }

    /// Admit shared parallels only where both original carriers are forced
    /// onto the same grid latitude. For partial support the complete ordered
    /// words also certify exactly which open longitude bands survive.
    fn certify_forced_parallel(
        &self,
        prepared: &PeriodicMovedSource,
        pieces: &[ExactChartPiece],
        chart: &NodedExactChart,
        work: &mut impl Work,
    ) -> Result<Option<(Vec<bool>, usize)>> {
        // Equal signed x is what makes the directed parameters of all
        // subdivisions exact original clocks, even at foreign stations.
        for (signed, drawn) in prepared
            .edges
            .signed
            .iter()
            .zip(&prepared.geometry.endpoints)
        {
            work.charge_into_error(1)?;
            for (original, drawn) in signed.iter().zip(drawn) {
                if !original.x.try_eq_with_work(&drawn.x, work)? {
                    return Ok(None);
                }
            }
        }
        self.certify_confined_parallel(&prepared.geometry.endpoints, pieces, chart, work)
    }

    /// Review the entire periodic refinement, including unequal authored
    /// partitions. Callers establish unchanged longitude on each original
    /// affine carrier so noded subdivisions keep exact directed clocks.
    pub(super) fn certify_confined_parallel(
        &self,
        endpoints: &[[ExactChartPoint; 2]],
        pieces: &[ExactChartPiece],
        chart: &NodedExactChart,
        work: &mut impl Work,
    ) -> Result<Option<(Vec<bool>, usize)>> {
        let chart_left = super::super::chart_left_surface_side(self.frame);
        if self.rings.len() < 2 || !chart.source_point_ports.is_empty() {
            return Ok(None);
        }
        let mut original_latitudes = Vec::new();
        let mut north_side = None;
        let mut flat = true;
        for ring in &self.rings {
            work.charge_into_error(1)?;
            let selected_north = ring.interior.map_or_else(
                || ring.summary.bounded_pole() == Some(crate::geographic::ChartPole::North),
                |side| (side == chart_left) == (ring.summary.chart_turn > 0),
            );
            if north_side
                .replace(selected_north)
                .is_some_and(|prior| prior != selected_north)
            {
                return Ok(None);
            }
            let y = ring.summary.south.get();
            flat &= same_topological_coordinate(y, ring.summary.north.get());
            original_latitudes.push(y);
        }
        let forced = |source: SourceEdgeId, work: &mut _| {
            #[expect(
                clippy::indexing_slicing,
                reason = "the original source edge names its own admitted endpoint pair"
            )]
            let [a, b] = &endpoints[source.0 as usize];
            a.y.try_eq_with_work(&b.y, work)
        };
        let surviving_bands = if flat {
            ordering::try_sort_by_with_work(&mut original_latitudes, work, |a, b, _| {
                Ok(a.total_cmp(b))
            })?;
            work.charge_product_into_error(original_latitudes.len(), 1)?;
            if original_latitudes
                .array_windows()
                .any(|&[a, b]| same_topological_coordinate(a, b))
            {
                return Ok(None);
            }
            0
        } else {
            if self.rings.len() != 2 {
                return Ok(None);
            }
            let Some(lower) = self.pointwise_periodic_lower(&self.pieces, work)? else {
                return Ok(None);
            };
            let ordered = if lower == 0 {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            };
            let mut first = None;
            let mut previous: Option<bool> = None;
            let mut bands = 0_usize;
            // A zero-height breakpoint is legal only as the closure of a
            // positive-length forced interval, never as an isolated touch.
            let mut first_begin = None;
            let mut last_end = None;
            let complete = self.for_each_periodic_height_interval(
                pieces,
                |sources, begin, end, work| {
                    if (!begin.is_eq() && begin != ordered) || (!end.is_eq() && end != ordered) {
                        return Ok(false);
                    }
                    let shared = begin.is_eq() && end.is_eq();
                    if shared && (!forced(sources[0], work)? || !forced(sources[1], work)?) {
                        return Ok(false);
                    }
                    if let Some(prior) = previous {
                        if begin.is_eq() && !prior && !shared {
                            return Ok(false);
                        }
                        if prior && !shared {
                            bands = bands.wrapping_add(1);
                        }
                    } else {
                        first = Some(shared);
                        first_begin = Some(begin);
                    }
                    previous = Some(shared);
                    last_end = Some(end);
                    Ok(true)
                },
                work,
            )?;
            let (Some(first), Some(last)) = (first, previous) else {
                return Ok(None);
            };
            if !complete
                || first_begin != last_end
                || (first_begin.is_some_and(std::cmp::Ordering::is_eq) && !first && !last)
            {
                return Ok(None);
            }
            bands = bands.wrapping_add(usize::from(last && !first));
            if bands == 0 {
                return Ok(None);
            }
            bands
        };
        work.charge_product_into_error(self.edges.len(), 1)?;
        let mut intervals = std::iter::repeat_with(Vec::new)
            .take(self.edges.len())
            .collect::<Vec<_>>();
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            if atom.owners.is_empty()
                || (surviving_bands == 0 && atom.owners.len() != self.rings.len())
            {
                return Ok(None);
            }
            let mut previous_ring = None;
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let source = owner.source_edge.0 as usize;
                let SourceEdgeKind::Ring { ring, .. } =
                    self.active_edge(SourceEdgeId(source as u32)).kind
                else {
                    return Ok(None);
                };
                if previous_ring
                    .replace(ring)
                    .is_some_and(|prior| prior >= ring)
                    || (atom.owners.len() > 1 && !forced(owner.source_edge, work)?)
                {
                    return Ok(None);
                }
                let [a, b] = if owner.reversed {
                    [atom.ports[1], atom.ports[0]]
                } else {
                    atom.ports
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "interval ownership is aligned with the original active edge census"
                )]
                let intervals = &mut intervals[source];
                intervals.push((&owner.source_range, a, b));
            }
        }
        for (source, row) in intervals.iter_mut().enumerate() {
            work.charge_into_error(1)?;
            let [from, to] = chart.edge_ports(SourceEdgeId(source as u32));
            let zero = ExactRational::zero();
            let mut clock = &zero;
            let mut port = from;
            ordering::try_sort_by_with_work(row, work, |a, b, work| {
                a.0.start.try_cmp_with_work(&b.0.start, work)
            })?;
            for &(range, a, b) in row.iter() {
                work.charge_into_error(1)?;
                let before = chart.port(port);
                let after = chart.port(a);
                if before.node != after.node
                    || !clock.try_eq_with_work(&range.start, work)?
                    || !range.start.try_cmp_with_work(&range.end, work)?.is_lt()
                {
                    return Ok(None);
                }
                clock = &range.end;
                port = b;
            }
            if !clock.is_one() || port != to {
                return Ok(None);
            }
        }
        work.charge_product_into_error(chart.nodes.len(), 1)?;
        let mut synthetic = vec![true; chart.nodes.len()];
        for port in chart.source_edge_ports.iter().flatten() {
            work.charge_into_error(1)?;
            let node = chart.port(*port).node;
            #[expect(
                clippy::indexing_slicing,
                reason = "source endpoint images name nodes in this chart's native census"
            )]
            let generated = &mut synthetic[node.0 as usize];
            *generated = false;
        }
        Ok(Some((synthetic, surviving_bands)))
    }

    /// Stream backed visit words over the prepared original atoms. Joint
    /// review opens independently pinned private gaps as well as shared atoms;
    /// shared-seed review leaves private edits to its continuation. A shared
    /// visit transports one physical parameter through each directed owner range.
    /// A drained roster is not a verdict on unrepresented aliases or clocks.
    /// In joint mode the reviewer must defer or decline words with a backed
    /// contact. Two groups backed by the same original atom cannot qualify,
    /// so the search may skip the reviewer for those words. A shared reviewer
    /// may supply `unrepairable_host_extremes` only if it treats an unchanged
    /// wrong pole host without a private target as unsupported (not rejected).
    pub(in crate::geometry::topology) fn search_finite_periodic_words<T, W: Work>(
        &self,
        prepared: &PeriodicMovedSource,
        grid: PlanarGrid,
        joint: bool,
        mut unrepairable_host_extremes: Option<UnrepairableHostExtremes>,
        mut review: impl FnMut(
            NodedExactChart,
            Vec<bool>,
            Vec<Option<QuotientNodeId>>,
            &[std::rc::Rc<PeriodicVisit>],
            &[IndependentPeriodicStation<'_>],
            &mut W,
        ) -> Result<SharedWord<T>>,
        work: &mut W,
    ) -> Result<SharedWord<T>> {
        let principal = !prepared.principal_word_sources.is_empty();
        let private_contact = self.rings.len() == 1 && self.polygons.len() == 1;
        let shared_contact = self.rings.len() == 2 && self.polygons.len() == 2;
        let mut backings = VisitBackings::default();
        if principal
            && (private_contact || shared_contact)
            && self.lines.is_empty()
            && prepared.contracted.is_empty()
            && prepared.mandatory_point_stations.is_empty()
            && !prepared.clustered
            && !prepared.original.source_point_ports.is_empty()
        {
            work.charge_product_into_error(prepared.original.nodes.len(), 1)?;
            let mut roots = OriginalPointCounts::new(prepared.original.nodes.len());
            for &port in &prepared.original.source_point_ports {
                work.charge_into_error(1)?;
                roots.add(prepared.original.port(port).node, 1);
            }
            for atom in &prepared.original.atoms {
                work.charge_into_error(1)?;
                for port in atom.ports {
                    roots.set(prepared.original.port(port).node, 0);
                }
            }
            backings.points = Some(roots);
        }
        if principal
            && (private_contact || joint && prepared.separated_cap_words)
            && !self.lines.is_empty()
            && prepared.contracted.is_empty()
            && !prepared.clustered
            && prepared.mandatory_point_stations.is_empty()
        {
            work.charge_product_into_error(prepared.original.nodes.len(), 1)?;
            let mut wires = AuthoredWireStations::new(prepared.original.nodes.len());
            for port in &prepared.original.source_point_ports {
                work.charge_into_error(1)?;
                wires.observe(prepared.original.port(*port).node, false);
            }
            // Every germ must originate at an authored line station; a
            // crossing, source-point root or ring germ is not a wire-only fan.
            // The native verifier decides whether the entire fan has one host.
            for atom in &prepared.original.atoms {
                work.charge_into_error(1)?;
                for (side, port) in atom.ports.into_iter().enumerate() {
                    let node = prepared.original.port(port).node;
                    let authored_wire = matches!(&atom.owners[..], [owner]
                        if matches!(self.active_edge(owner.source_edge).kind, SourceEdgeKind::Line { .. })
                            && if (side == 0) == owner.reversed { owner.source_range.end.is_one() } else { owner.source_range.start.is_zero() });
                    wires.observe(node, authored_wire);
                }
            }
            backings.wires = Some(wires);
        }
        // A complete blocked cursor proves that some encounter on its own
        // original atom is unavoidable. It does not force a particular site.
        let mut blocked_atoms = std::collections::BTreeSet::new();
        let mut needed_atoms = [None; 2];
        let mut cursors = std::collections::VecDeque::new();
        let mut ordinary = std::collections::VecDeque::new();
        let mut unsupported = false;
        let mut shared = false;
        let independent = principal
            && (private_contact || joint && prepared.separated_cap_words)
            && !self.lines.is_empty()
            && prepared.contracted.is_empty()
            && !prepared.clustered
            && prepared.mandatory_point_stations.is_empty();
        let strict_gaps = &prepared.strict_pin_gaps;
        for (original_atom, atom) in prepared.original.atoms.iter().enumerate() {
            work.charge_product_into_error(atom.owners.len().wrapping_add(1), 1)?;
            let owners = atom.owners.as_ref();
            let private = matches!(owners, [_]);
            if !strict_gaps.is_empty() {
                work.charge_product_into_error(
                    atom.owners.len(),
                    strict_gaps.len().ilog2() as usize + 1,
                )?;
                if !atom.owners.iter().any(|owner| {
                    let source = owner.source_edge.0 as usize;
                    strict_gaps
                        .get(strict_gaps.partition_point(|gap| gap.source < source))
                        .is_some_and(|gap| gap.source == source)
                }) {
                    continue;
                }
            }
            let role = if let [owner] = owners {
                if independent
                    && matches!(
                        self.active_edge(owner.source_edge).kind,
                        SourceEdgeKind::Line { .. }
                    )
                    && owner.source_range.is_whole()
                {
                    PeriodicWordRole::Wire
                } else if !joint {
                    continue;
                } else {
                    let source = owner.source_edge.0 as usize;
                    work.charge_product_into_error(
                        prepared.principal_word_sources.len().max(1).ilog2() as usize + 1,
                        1,
                    )?;
                    if prepared
                        .principal_word_sources
                        .binary_search(&source)
                        .is_ok()
                    {
                        PeriodicWordRole::Wide
                    } else if !principal
                        || matches!(
                            self.active_edge(owner.source_edge).kind,
                            SourceEdgeKind::Ring { .. }
                        )
                    {
                        PeriodicWordRole::Ordinary
                    } else {
                        continue;
                    }
                }
            } else {
                PeriodicWordRole::Shared
            };
            shared |= !private;
            match self.open_periodic_atom_visits(prepared, atom, grid, work)? {
                Some(mut cursor) => {
                    if !strict_gaps.is_empty() {
                        // A located obstruction is for a source/slot, not
                        // one owner's role. An originally shared atom opens
                        // only if one of its verified directed slots is named.
                        work.charge_product_into_error(
                            atom.owners.len(),
                            strict_gaps.len().ilog2() as usize + 1,
                        )?;
                        if !cursor.slots.iter().any(|slot| {
                            strict_gaps
                                .binary_search(&PeriodicGap {
                                    source: slot.owner.source_edge.0 as usize,
                                    at: slot.at,
                                })
                                .is_ok()
                        }) {
                            continue;
                        }
                    }
                    let contact_scope = if private {
                        private_contact || joint && prepared.separated_cap_words
                    } else {
                        shared_contact && atom.owners.len() == 2
                    };
                    // Ordinary gaps extend the strict embedding roster,
                    // not the authority for a newly coalesced station.
                    if role == PeriodicWordRole::Ordinary {
                        let half = self.frame.longitude().half_period();
                        if cursor.sewn && prepared.strict_pin_gaps.is_empty() {
                            unsupported = true;
                            continue;
                        }
                        let [slot] = cursor.slots.as_slice() else {
                            unreachable!("an ordinary cursor represents one admitted owner")
                        };
                        let [a, b] = slot.pins;
                        if cursor.site == cursor.end || a.y.try_eq_with_work(&b.y, work)? {
                            // Subdivision on the same affine-level chord
                            // cannot move a strict host off the boundary.
                            continue;
                        }
                        let dx = b.x.try_subtract_with_work(&a.x, work)?;
                        // The atom cursor proves these are the real pins,
                        // in one lift across both slices of a codec join.
                        // All intermediate longitudes remain between them,
                        // so every written pair preserves this short branch.
                        if !dx
                            .try_cmp_with_work(&ExactRational::from_f64(-half), work)?
                            .is_gt()
                            || !dx
                                .try_cmp_with_work(&ExactRational::from_f64(half), work)?
                                .is_lt()
                        {
                            unsupported = true;
                            continue;
                        }
                        work.charge_into_error(1)?;
                        ordinary.push_back((original_atom, cursor, role));
                        continue;
                    }
                    // Before stepping, these are the fixed snapped pins of every
                    // owner slot. Only a unique atom may stand for the edit at
                    // a failed meridian. A sewn slice has different outer pins.
                    if let Some(UnrepairableHostExtremes(xs)) = &unrepairable_host_extremes {
                        work.charge_into_error(2)?;
                        let (a, b) = (cursor.site.x, cursor.end.x);
                        let ambiguous = cursor.sewn
                            || needed_atoms.iter_mut().zip(xs).any(|(slot, &x)| {
                                a.min(b) <= x
                                    && x <= a.max(b)
                                    && slot.replace(original_atom).is_some()
                            });
                        if ambiguous {
                            unrepairable_host_extremes = None;
                        }
                    }
                    cursor.allows_contact =
                        strict_gaps.is_empty() && contact_scope && backings.is_enabled();
                    if cursor.allows_contact {
                        let owner = owners
                            .first()
                            .expect("contact scope has original ownership");
                        let piece = prepared.edges.base_piece(owner.source_edge);
                        let half = self.frame.longitude().half_period();
                        // This whole original interval survives on a single principal
                        // sheet, between two immutable ordinary (non-seam) pins.
                        // The chart has a unique shorter branch away from the half-turn
                        // tie, regardless of endpoint aliases. Repeated endpoint sites
                        // contribute no extent; a seam cut cannot split this interior
                        // branch and multipart encoding cannot create additional sites.
                        let dx = piece.end.x.try_subtract_with_work(&piece.start.x, work)?;
                        let strictly_wide = dx
                            .try_cmp_with_work(&ExactRational::from_f64(half), work)?
                            .is_gt()
                            || dx
                                .try_cmp_with_work(&ExactRational::from_f64(-half), work)?
                                .is_lt();
                        cursor.blocks_strict = strictly_wide
                            && atom.owners.iter().all(|o| o.source_range.is_whole())
                            && cursor.site.x.abs() < half
                            && cursor.end.x.abs() < half
                            && !same_topological_coordinate(cursor.site.y, cursor.end.y)
                            && !super::grid_link_reads_as(
                                self.frame,
                                [&piece.start.x, &piece.end.x],
                                if owner.reversed {
                                    [cursor.end.point(), cursor.site.point()]
                                } else {
                                    [cursor.site.point(), cursor.end.point()]
                                },
                                work,
                            )?;
                    }
                    work.charge_into_error(1)?;
                    cursors.push_back((original_atom, cursor, role));
                },
                None => unsupported = true,
            }
        }
        if !joint && !shared {
            return Ok(SharedWord::Unsupported);
        }
        // For multiple private publication gaps, try a complete paired word
        // before spending native reviews on unrelated partial subsets. The
        // original discovery order and ordinary recourse remain available.
        let mut priming = independent
            && prepared.separated_cap_words
            && prepared.principal_word_sources.len() > 1;
        let mut paired_seed = Vec::new();
        if priming {
            work.charge_product_into_error(prepared.principal_word_sources.len(), 1)?;
            paired_seed.resize(prepared.principal_word_sources.len(), None);
        } else {
            work.charge_product_into_error(ordinary.len(), 1)?;
            cursors.append(&mut ordinary);
        }
        let seam_host = if joint && !shared && !principal && !strict_gaps.is_empty() {
            strict_seam_host::SeamHost::prepare(self, prepared, work)?
        } else {
            None
        };
        let mut roster = PeriodicVisitRoster::default();
        let mut optional = Vec::new();
        // Rank only independently certified contact drawings. Coordinate order
        // does not depend on row ordinals or authored traversal direction.
        let mut deferred = std::collections::BTreeMap::<
            Vec<usize>,
            ((usize, usize, Vec<crate::geometry::PointKey>), T),
        >::new();
        let mut evaluate = |word: &[VisitOrdinal],
                            roster: &PeriodicVisitRoster,
                            work: &mut W|
         -> Result<SharedWord<T>> {
            let required = if word.is_empty() && prepared.review_unedited_pins {
                // Dropping the proposed point knot can itself preserve
                // the original host. Do not require a substitute visit.
                &[][..]
            } else {
                strict_gaps.as_slice()
            };
            for gap in required {
                let mut supplied = false;
                for group in roster.select(word) {
                    let visits = &group.visits;
                    work.charge_product_into_error(visits.len().wrapping_add(1), 1)?;
                    if visits.iter().any(|visit| visit.gap == *gap) {
                        supplied = true;
                        break;
                    }
                }
                if !supplied {
                    return Ok(SharedWord::Rejected);
                }
            }
            work.charge_product_into_error(optional.len(), 1)?;
            optional.clear();
            let mut physical = Vec::new();
            let mut obligations = Vec::new();
            for group in roster.select(word) {
                work.charge_product_into_error(group.visits.len().wrapping_add(1), 1)?;
                optional.extend(group.visits.iter().cloned());
                if joint {
                    group.record_backed_atom(&mut obligations, work)?;
                }
                physical.push(group);
            }
            ordering::try_sort_by_with_work(&mut physical, work, |a, b, work| {
                compare_quotient_keys_with_work(
                    &a.representative().key,
                    &b.representative().key,
                    work,
                )
            })?;
            let mut coincident = Vec::new();
            let mut previous_paired = false;
            for &[a, b] in physical.array_windows() {
                if !compare_quotient_keys_with_work(
                    &a.representative().key,
                    &b.representative().key,
                    work,
                )?
                .is_eq()
                {
                    previous_paired = false;
                    continue;
                }
                // A third independent occurrence cannot borrow either pair's
                // authority. Multi-owner atoms remain coupled roster items.
                let ([left], [right]) = (a.visits.as_slice(), b.visits.as_slice()) else {
                    return Ok(SharedWord::Unsupported);
                };
                if previous_paired
                    || !matches!(
                        (a.role, b.role),
                        (PeriodicWordRole::Wide, PeriodicWordRole::Wire)
                            | (PeriodicWordRole::Wire, PeriodicWordRole::Wide)
                    )
                    || left.contact.is_some()
                    || right.contact.is_some()
                {
                    return Ok(SharedWord::Unsupported);
                }
                let (rim, wire) = if a.role == PeriodicWordRole::Wire {
                    (right, left)
                } else {
                    (left, right)
                };
                work.charge_into_error(1)?;
                coincident.push(IndependentPeriodicStation { rim, wire });
                previous_paired = true;
            }
            ordering::try_sort_by_with_work(&mut optional, work, |a, b, work| {
                let link = a.gap.cmp(&b.gap);
                if link.is_eq() {
                    a.mark.clock.try_cmp_with_work(&b.mark.clock, work)
                } else {
                    Ok(link)
                }
            })?;
            if let Some(host) = &seam_host
                && !host.permits(&optional, work)?
            {
                return Ok(SharedWord::Rejected);
            }
            if !self.periodic_private_words_read_back(prepared, &optional, work)? {
                return Ok(SharedWord::Rejected);
            }
            // A joint backed drawing can only be deferred, never accepted outright.
            // Its original-atom key must be admissible before realizing the chart.
            // Shared-seed reviewers have their own continuations; do not prune them.
            if joint && !distinct_backed_atoms(&mut obligations, work)? {
                return Ok(SharedWord::Unsupported);
            }
            if unrepairable_host_extremes.is_some() {
                for atom in needed_atoms.iter().flatten() {
                    work.charge_product_into_error(word.len(), 1)?;
                    if !roster
                        .select(word)
                        .any(|group| group.original_atom == *atom)
                    {
                        return Ok(SharedWord::Unsupported);
                    }
                }
            }
            if let Some(RealizedPeriodicMove {
                chart,
                synthetic,
                stations: mapping,
            }) = self.realize_periodic_move(
                prepared,
                &optional,
                grid,
                None,
                shared,
                !coincident.is_empty(),
                work,
            )? {
                match review(chart, synthetic, mapping, &optional, &coincident, work)? {
                    SharedWord::Deferred {
                        value,
                        gains_membership,
                    } => {
                        let mut keys = Vec::new();
                        for group in roster.select(word) {
                            work.charge_into_error(1)?;
                            let visit = group.representative();
                            if !joint {
                                group.record_backed_atom(&mut obligations, work)?;
                            }
                            let ExactQuotientKey::Coordinate(p) = &visit.key else {
                                return Ok(SharedWord::Unsupported);
                            };
                            let xy = crate::geometry::XY::new(
                                p.x.round_with_work(work)?,
                                p.y.round_with_work(work)?,
                            );
                            keys.push(crate::geometry::PointKey::new(xy));
                        }
                        if obligations.is_empty()
                            || (!joint && !distinct_backed_atoms(&mut obligations, work)?)
                        {
                            return Ok(SharedWord::Unsupported);
                        }
                        ordering::try_sort_with_work(&mut keys, work)?;
                        work.charge_product_into_error(keys.len(), 1)?;
                        let rank = (gains_membership, keys.len(), keys);
                        work.charge_product_into_error(
                            obligations.len().wrapping_add(1),
                            deferred.len().max(1).ilog2() as usize + 1,
                        )?;
                        match deferred.entry(obligations) {
                            std::collections::btree_map::Entry::Vacant(entry) => {
                                entry.insert((rank, value));
                            },
                            std::collections::btree_map::Entry::Occupied(mut entry)
                                if rank < entry.get().0 =>
                            {
                                entry.insert((rank, value));
                            },
                            std::collections::btree_map::Entry::Occupied(_) => {},
                        }
                        Ok(SharedWord::Rejected)
                    },
                    answer @ (SharedWord::Accepted(_)
                    | SharedWord::Rejected
                    | SharedWord::Unsupported) => Ok(answer),
                }
            } else {
                Ok(SharedWord::Unsupported)
            }
        };
        if principal || prepared.review_unedited_pins {
            match evaluate(&[], &roster, work)? {
                SharedWord::Accepted(v) => return Ok(SharedWord::Accepted(v)),
                SharedWord::Unsupported => unsupported = true,
                SharedWord::Rejected | SharedWord::Deferred { .. } => {},
            }
        }
        // Share turns between discovery and review. Single visits are still
        // reviewed as they arrive. Pair and larger-word cursors consume the
        // same roster without waiting for unrelated atoms to reach their ends.
        let mut pairs = PeriodicWordSubsets::new(PeriodicSubsetLane::Pairs);
        let mut larger = PeriodicWordSubsets::new(PeriodicSubsetLane::Larger);
        let mut pair_turn = true;
        let mut chosen = Vec::new();
        loop {
            if priming && cursors.is_empty() {
                priming = false;
                work.charge_product_into_error(ordinary.len(), 1)?;
                cursors.append(&mut ordinary);
            }
            let discovered = if let Some((original_atom, mut cursor, role)) = cursors.pop_front() {
                work.charge_into_error(1)?;
                let step =
                    self.step_periodic_atom_visit(prepared, &mut cursor, &backings, grid, work)?;
                if matches!(step, CursorStep::Drained) {
                    // A decline before the terminal pinned cell is not
                    // exhaustion. An unmarked site never proves necessity.
                    if cursor.blocks_strict && cursor.site == cursor.end {
                        work.charge_into_error(u64::from(blocked_atoms.len().max(1).ilog2()) + 1)?;
                        blocked_atoms.insert(original_atom);
                    }
                    unsupported |= cursor.site != cursor.end;
                } else {
                    cursor.blocks_strict &= matches!(&step, CursorStep::Proposal(visits)
                        if PeriodicVisitGroup::first_visit(visits).contact.is_some());
                    work.charge_into_error(1)?;
                    cursors.push_back((original_atom, cursor, role));
                    if let CursorStep::Proposal(visits) = step {
                        work.charge_into_error(1)?;
                        let last = roster.push(PeriodicVisitGroup {
                            original_atom,
                            visits,
                            role,
                        });
                        if priming {
                            if extend_independent_station_seed(
                                &roster,
                                &prepared.principal_word_sources,
                                &mut paired_seed,
                                work,
                            )? {
                                work.charge_product_into_error(paired_seed.len(), 2)?;
                                if paired_seed.iter().all(Option::is_some) {
                                    chosen.clear();
                                    chosen.extend(paired_seed.iter().flatten().flatten().copied());
                                    match evaluate(&chosen, &roster, work)? {
                                        SharedWord::Accepted(v) => {
                                            return Ok(SharedWord::Accepted(v));
                                        },
                                        SharedWord::Unsupported => unsupported = true,
                                        SharedWord::Rejected | SharedWord::Deferred { .. } => {},
                                    }
                                }
                            }
                            // Several wide links require multiple visits; a
                            // singleton cannot publish those immutable gaps.
                            continue;
                        }
                        match evaluate(&[last], &roster, work)? {
                            SharedWord::Accepted(v) => return Ok(SharedWord::Accepted(v)),
                            SharedWord::Unsupported => unsupported = true,
                            SharedWord::Rejected | SharedWord::Deferred { .. } => {},
                        }
                    } else {
                        unsupported = true;
                    }
                }
                true
            } else {
                false
            };
            if priming {
                continue;
            }
            let [first, second] = if pair_turn {
                [&mut pairs, &mut larger]
            } else {
                [&mut larger, &mut pairs]
            };
            pair_turn = !pair_turn;
            if first.step(roster.len(), &mut chosen, work)?
                || second.step(roster.len(), &mut chosen, work)?
            {
                match evaluate(&chosen, &roster, work)? {
                    SharedWord::Accepted(v) => return Ok(SharedWord::Accepted(v)),
                    SharedWord::Unsupported => unsupported = true,
                    SharedWord::Rejected | SharedWord::Deferred { .. } => {},
                }
            } else if !discovered {
                break;
            }
        }
        if !deferred.is_empty() {
            work.charge_product_into_error(blocked_atoms.len(), 1)?;
            let proved = blocked_atoms.into_iter().collect::<Vec<_>>();
            work.charge_product_into_error(
                proved.len().wrapping_add(1),
                (deferred.len().ilog2() as usize).wrapping_add(1),
            )?;
            if let Some((_, value)) = deferred.remove(proved.as_slice()) {
                return Ok(SharedWord::Accepted(value));
            }
            unsupported = true;
        }
        Ok(if unsupported {
            SharedWord::Unsupported
        } else {
            SharedWord::Rejected
        })
    }

    /// The projected contact obstruction needs a one-turn longitude graph,
    /// in both the original signed rim and the immutable prepared word.
    pub(in crate::geometry::topology) fn periodic_contact_rim_is_meridian_monotone(
        &self,
        prepared: &PeriodicMovedSource,
        rim_source: usize,
        work: &mut impl Work,
    ) -> Result<bool> {
        // The lower-envelope test uses a unique rim latitude at this
        // meridian. One turn alone does not make the rim a longitude graph.
        let SourceEdgeKind::Ring { ring, .. } =
            self.active_edge(SourceEdgeId(rim_source as u32)).kind
        else {
            return Ok(false);
        };
        let ring = self.active_ring(ring);
        let direction = if ring.summary.chart_turn == 1 {
            std::cmp::Ordering::Less
        } else if ring.summary.chart_turn == -1 {
            std::cmp::Ordering::Greater
        } else {
            return Ok(false);
        };
        // Check signed source pieces independently of the snapped endpoint
        // lifts. A representation cut does not reverse the original germ.
        for piece in &self.pieces {
            work.charge_into_error(1)?;
            if ring.source_edges.contains(&(piece.source_edge.0 as usize))
                && piece.start.x.try_cmp_with_work(&piece.end.x, work)? != direction
            {
                return Ok(false);
            }
        }
        for source in ring.source_edges.clone() {
            work.charge_into_error(1)?;
            let piece = prepared.edges.base_piece(SourceEdgeId(source as u32));
            if piece.start.x.try_cmp_with_work(&piece.end.x, work)? != direction {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Prove this common visit unavoidable in the pinned principal scope.
    /// `exterior_point` supplies native original area membership, not merely
    /// a station with the same key. No statement is made about other domains.
    pub(in crate::geometry::topology) fn independent_periodic_contact_is_needed<W: Work>(
        &self,
        prepared: &PeriodicMovedSource,
        grid: PlanarGrid,
        IndependentPeriodicStation { rim, wire }: &IndependentPeriodicStation<'_>,
        north: bool,
        mut exterior_point: impl FnMut(QuotientNodeId, &mut W) -> Result<bool>,
        work: &mut W,
    ) -> Result<bool> {
        if !self.periodic_contact_rim_is_meridian_monotone(prepared, rim.gap.source, work)? {
            return Ok(false);
        }
        let half = self.frame.longitude().half_period();
        let mut chords = Vec::new();
        let x = &rim.mark.site.x;
        let y = &rim.mark.site.y;
        for (is_rim, visit) in [(true, rim), (false, wire)] {
            let mut source = None;
            for atom in &prepared.original.atoms {
                work.charge_into_error(1)?;
                if let [owner] = &atom.owners[..]
                    && owner.source_edge.0 as usize == visit.gap.source
                    && owner.source_range.is_whole()
                {
                    source = Some(atom);
                    break;
                }
            }
            let Some(atom) = source else {
                return Ok(false);
            };
            let [a, b] = atom.ports.map(|id| prepared.original.port(id));
            if [a, b].into_iter().any(|port| {
                !matches!(
                    prepared.original.node(port.node).key,
                    ExactQuotientKey::Coordinate(_)
                )
            }) {
                return Ok(false);
            }
            let Some(mut cursor) = self.open_periodic_atom_visits(prepared, atom, grid, work)?
            else {
                return Ok(false);
            };
            let piece = prepared
                .edges
                .base_piece(SourceEdgeId(visit.gap.source as u32));
            if cursor.site.x.abs() >= half || cursor.end.x.abs() >= half {
                return Ok(false);
            }
            let west = ExactRational::from_f64(-half);
            let east = ExactRational::from_f64(half);
            for px in [&piece.start.x, &piece.end.x] {
                if !px.try_cmp_with_work(&west, work)?.is_gt()
                    || !px.try_cmp_with_work(&east, work)?.is_lt()
                {
                    return Ok(false);
                }
            }
            let width = piece.end.x.try_subtract_with_work(&piece.start.x, work)?;
            let wide = width.try_cmp_with_work(&west, work)?.is_lt()
                || width.try_cmp_with_work(&east, work)?.is_gt();
            if wide != is_rim {
                return Ok(false);
            }
            let (first, last) = if cursor.site.x < cursor.end.x {
                (cursor.site.x, cursor.end.x)
            } else {
                (cursor.end.x, cursor.site.x)
            };
            if !x
                .try_cmp_with_work(&ExactRational::from_f64(first), work)?
                .is_gt()
                || !x
                    .try_cmp_with_work(&ExactRational::from_f64(last), work)?
                    .is_lt()
            {
                return Ok(false);
            }
            if !is_rim {
                chords.push(cursor.site);
            }
            while cursor.site != cursor.end {
                work.charge_into_error(1)?;
                let Some((site, _)) = self.next_periodic_cursor_literal(&mut cursor, grid, work)?
                else {
                    return Ok(false);
                };
                if !is_rim {
                    chords.push(site);
                    continue;
                }
                if site == cursor.end {
                    break;
                }
                let key = quotient_key_with_work(
                    self.frame,
                    &source_chart_point(self.frame, site.point()),
                    work,
                )?;
                if compare_quotient_keys_with_work(&visit.key, &key, work)?.is_eq() {
                    continue;
                }
                let mut found = false;
                for (p, id) in &prepared.images {
                    work.charge_into_error(1)?;
                    if compare_quotient_keys_with_work(p, &key, work)?.is_eq() {
                        found = exterior_point(*id, work)?;
                        break;
                    }
                }
                if !found {
                    return Ok(false);
                }
            }
        }
        // No original-backed chord in the wire's immutable principal
        // interval can reach strictly farther into the occupied cap here.
        let poleward = if north {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Less
        };
        let mut remaining = chords.as_slice();
        while let Some((a, tail)) = remaining.split_first() {
            remaining = tail;
            work.charge_into_error(1)?;
            for b in tail {
                work.charge_into_error(1)?;
                let (a, b) = if a.x <= b.x { (a, b) } else { (b, a) };
                let ax = ExactRational::from_f64(a.x);
                let bx = ExactRational::from_f64(b.x);
                if x.try_cmp_with_work(&ax, work)?.is_lt()
                    || x.try_cmp_with_work(&bx, work)?.is_gt()
                {
                    continue;
                }
                let ay = ExactRational::from_f64(a.y);
                let by = ExactRational::from_f64(b.y);
                if same_topological_coordinate(a.x, b.x) {
                    if [
                        ay.try_cmp_with_work(y, work)?,
                        by.try_cmp_with_work(y, work)?,
                    ]
                    .contains(&poleward)
                    {
                        return Ok(false);
                    }
                } else {
                    let delta = bx.try_subtract_with_work(&ax, work)?;
                    let u = x.try_subtract_with_work(&ax, work)?;
                    let rise = by.try_subtract_with_work(&ay, work)?;
                    if u.try_product_with_work(&rise, work)?.try_cmp_with_work(
                        &y.try_subtract_with_work(&ay, work)?
                            .try_product_with_work(&delta, work)?,
                        work,
                    )? == poleward
                    {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    /// Reject a wrong-width or non-monotone word before building a new Q.
    fn periodic_private_words_read_back<W: Work>(
        &self,
        prepared: &PeriodicMovedSource,
        optional: &PeriodicVisits,
        work: &mut W,
    ) -> Result<bool> {
        let reads =
            |a: &ExactChartPoint, b: &ExactChartPoint, direction, work: &mut W| -> Result<bool> {
                if a.x.try_cmp_with_work(&b.x, work)? != direction {
                    return Ok(false);
                }
                let a_xy = crate::geometry::Point::new_raw_xy(
                    a.x.round_with_work(work)?,
                    a.y.round_with_work(work)?,
                );
                let b_xy = crate::geometry::Point::new_raw_xy(
                    b.x.round_with_work(work)?,
                    b.y.round_with_work(work)?,
                );
                super::grid_link_reads_as(self.frame, [&a.x, &b.x], [a_xy, b_xy], work)
            };
        for &source in &prepared.principal_word_sources {
            let piece = prepared.edges.base_piece(SourceEdgeId(source as u32));
            let direction = piece.start.x.try_cmp_with_work(&piece.end.x, work)?;
            for (at, [mut previous, next]) in directed_station_windows(
                [&piece.start, &piece.end],
                prepared
                    .edges
                    .required_stations(SourceEdgeId(source as u32))
                    .iter()
                    .map(|s| &s.site),
            ) {
                work.charge_into_error(1)?;
                let gap = PeriodicGap { source, at };
                for visit in optional {
                    work.charge_into_error(1)?;
                    if visit.gap == gap {
                        if !reads(previous, &visit.mark.site, direction, work)? {
                            return Ok(false);
                        }
                        previous = &visit.mark.site;
                    }
                }
                if !reads(previous, next, direction, work)? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// One atom contributes an independently ordered set of optional
    /// physical visits. All owners transport each visit through their own
    /// directed subrange; the fixed end stations belong to preparation.
    fn open_periodic_atom_visits<'a>(
        &self,
        prepared: &'a PeriodicMovedSource,
        atom: &'a super::super::ExactChartAtom,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Option<PeriodicAtomCursor<'a>>> {
        let private = matches!(atom.owners.as_ref(), [_]);
        let [a, b] = atom.ports.map(|id| prepared.original.port(id));
        let mut seam = false;
        let mut codec = None;
        for (at_end, [port, outer]) in [(false, [a, b]), (true, [b, a])] {
            match &prepared.original.node(port.node).key {
                ExactQuotientKey::Coordinate(_) => {},
                ExactQuotientKey::Seam(_) => {
                    seam = true;
                    if prepared.is_codec_join(port.node)
                        && codec.replace((at_end, [port, outer])).is_some()
                    {
                        return Ok(None);
                    }
                },
                ExactQuotientKey::NorthPole | ExactQuotientKey::SouthPole => return Ok(None),
            }
        }
        if seam && !periodic_seam_literals(grid, self.frame, work)? {
            return Ok(None);
        }
        let mut peer_owners = if let Some((at_end, ports)) = codec {
            let Some(peer) = prepared.codec_peer(atom, at_end, ports, work)? else {
                return Ok(None);
            };
            Some((at_end, peer.outer, peer.owners.iter()))
        } else {
            None
        };
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let carrier = [[&a.point.x, &a.point.y], [&b.point.x, &b.point.y]];
        let mut site = grid.literal_at_exact_carrier(carrier, &zero, false, work)?;
        let end = grid.literal_at_exact_carrier(carrier, &one, false, work)?;
        if site == end {
            return Ok(None);
        }
        // Real outer pins identify the required slot. A codec slice's
        // interior visit still uses the original signed atom's clock map.
        let mut slots = Vec::new();
        let mut needs_encoding_visit = false;
        for owner in &atom.owners {
            work.charge_into_error(1)?;
            let source = owner.source_edge.0 as usize;
            let piece = prepared.edges.base_piece(SourceEdgeId(source as u32));
            let sheet = owner
                .lift
                .checked_sub(piece.lift)
                .ok_or(ResourceError::SizeOverflow)?;
            if !(-1..=1).contains(&sheet) {
                return Ok(None);
            }
            let shift = ExactRational::from_f64(self.frame.longitude().period() * sheet as f64);
            let mut signed = [site, end];
            let mut sheets = [sheet; 2];
            let mut range = [&owner.source_range.start, &owner.source_range.end];
            if let Some((join_at_end, other, owners)) = &mut peer_owners {
                let opposite = owners
                    .next()
                    .expect("sewn peer proved each directed owner in order");
                let carrier = [[&other.point.x, &other.point.y]; 2];
                let literal = grid.literal_at_exact_carrier(carrier, &zero, false, work)?;
                let peer_sheet = opposite
                    .lift
                    .checked_sub(piece.lift)
                    .ok_or(ResourceError::SizeOverflow)?;
                if !(-1..=1).contains(&peer_sheet) {
                    return Ok(None);
                }
                if *join_at_end {
                    (signed[1], sheets[1]) = (literal, peer_sheet);
                } else {
                    (signed[0], sheets[0]) = (literal, peer_sheet);
                }
                if *join_at_end == owner.reversed {
                    range[0] = &opposite.source_range.start;
                } else {
                    range[1] = &opposite.source_range.end;
                }
            }
            if owner.reversed {
                signed.reverse();
                sheets.reverse();
            }
            let row = prepared
                .edges
                .required_stations(SourceEdgeId(source as u32));
            let mut slot = None;
            for (at, [lo, hi]) in directed_station_windows(
                [(&zero, &piece.start), (&one, &piece.end)],
                row.iter().map(|s| (&s.clock, &s.site)),
            ) {
                work.charge_into_error(1)?;
                if lo.0.try_eq_with_work(range[0], work)?
                    && hi.0.try_eq_with_work(range[1], work)?
                {
                    slot = Some((at, [lo.1, hi.1]));
                    break;
                }
            }
            let Some((at, [from, to])) = slot else {
                return Ok(None);
            };
            for ((actual, expected), sheet) in [from, to].into_iter().zip(signed).zip(sheets) {
                let x = ExactRational::from_f64(expected.x).try_add_with_work(
                    &ExactRational::from_f64(self.frame.longitude().period() * sheet as f64),
                    work,
                )?;
                if !actual.x.try_eq_with_work(&x, work)?
                    || !actual
                        .y
                        .try_eq_with_work(&ExactRational::from_f64(expected.y), work)?
                {
                    return Ok(None);
                }
            }
            if !private
                && same_topological_coordinate(site.y, end.y)
                && !needs_encoding_visit
                && !prepared.principal_word_sources.is_empty()
            {
                work.charge_product_into_error(
                    prepared.principal_word_sources.len().ilog2() as usize + 1,
                    1,
                )?;
                if prepared
                    .principal_word_sources
                    .binary_search(&source)
                    .is_ok()
                {
                    needs_encoding_visit = !super::grid_link_reads_as(
                        self.frame,
                        [&from.x, &to.x],
                        signed.map(crate::geometry::XY::point),
                        work,
                    )?;
                }
            }
            slots.push(PeriodicOwnerSlot {
                owner,
                at,
                shift,
                pins: [from, to],
            });
        }
        // An affine coordinate whose endpoints quantize to the same
        // ordinate stays there throughout the original preimage. Every
        // legal word on an axial atom therefore covers the same directed
        // chord as the failed mandatory word. Subdivision can change
        // field samples, but cannot repair the already rejected host.
        // The same geometry can still need subdivision for ordinary Chart
        // ingress: dropping these sites would lose the original branch.
        if same_topological_coordinate(site.x, end.x)
            || (same_topological_coordinate(site.y, end.y) && !private && !needs_encoding_visit)
        {
            site = end;
        }
        Ok(Some(PeriodicAtomCursor {
            carrier,
            slots,
            site,
            end,
            sewn: peer_owners.is_some(),
            blocks_strict: false,
            allows_contact: false,
        }))
    }

    /// Advance one exact cell or wall on the original signed atom.
    fn next_periodic_cursor_literal(
        &self,
        cursor: &mut PeriodicAtomCursor<'_>,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Option<(crate::geometry::XY, [constructive::CellWall; 2])>> {
        let next = grid.next_literal_on_exact_carrier(
            cursor.carrier,
            [&ExactRational::zero(), &ExactRational::one()],
            cursor.site,
            work,
        )?;
        if let Some((site, _)) = &next {
            cursor.site = *site;
        }
        Ok(next)
    }

    /// Yield on unsupported strata without draining the atom.
    fn step_periodic_atom_visit(
        &self,
        prepared: &PeriodicMovedSource,
        cursor: &mut PeriodicAtomCursor<'_>,
        backings: &VisitBackings,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<CursorStep<PeriodicVisits>> {
        if cursor.site == cursor.end {
            return Ok(CursorStep::Drained);
        }
        let (zero, one) = (ExactRational::zero(), ExactRational::one());
        let Some((next, [lo, hi])) = self.next_periodic_cursor_literal(cursor, grid, work)? else {
            return Ok(CursorStep::Drained);
        };
        if next == cursor.end {
            return Ok(CursorStep::Drained);
        }
        work.charge_into_error(1)?;
        let p = source_chart_point(self.frame, next.point());
        let key = quotient_key_with_work(self.frame, &p, work)?;
        if !matches!(key, ExactQuotientKey::Coordinate(_)) {
            return Ok(CursorStep::Yield);
        }
        let t = lo.value.try_midpoint_with_work(&hi.value, work)?;
        if !t.try_cmp_with_work(&zero, work)?.is_gt() || !t.try_cmp_with_work(&one, work)?.is_lt() {
            return Ok(CursorStep::Yield);
        }
        let occupied = prepared.original_station(&key, work)?;
        // A collision needs a named original station and a separate visit.
        // The native verifier owns the resulting fan and closed membership.
        let contact = if let Some(node) = occupied {
            if !cursor.allows_contact {
                return Ok(CursorStep::Yield);
            }
            let Some(roots) = backings.at(node) else {
                return Ok(CursorStep::Yield);
            };
            Some(BackedVisit {
                anchor: node,
                roots,
                owners: [
                    cursor.slots.first().map(|slot| slot.owner.source_edge),
                    cursor.slots.get(1).map(|slot| slot.owner.source_edge),
                ],
            })
        } else {
            None
        };
        let opposite = one.try_subtract_with_work(&t, work)?;
        let mut group = Vec::new();
        for PeriodicOwnerSlot {
            owner, at, shift, ..
        } in &cursor.slots
        {
            work.charge_into_error(1)?;
            let u = if owner.reversed { &opposite } else { &t };
            let clock = owner.source_range.compose_with_work(u, u, work)?.start;
            let lifted = ExactChartPoint::from_rationals(
                p.x.try_add_with_work(shift, work)?,
                p.y.try_clone_with_work(work)?,
            );
            group.push(std::rc::Rc::new(PeriodicVisit {
                gap: PeriodicGap {
                    source: owner.source_edge.0 as usize,
                    at: *at,
                },
                mark: PeriodicStation {
                    site: lifted,
                    clock,
                    kind: PeriodicStationKind::Retained { roots: 0 },
                },
                key: quotient_key_with_work(self.frame, &p, work)?,
                contact,
            }));
        }
        Ok(CursorStep::Proposal(group))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::{GeographicFrame, GeographicInputs};
    use crate::geometry::topology::grid_recovery::GridWork;
    use crate::io::parse_wkt;

    #[test]
    fn wire_terminals_leave_untreated_images_in_order() {
        let join = |wire, terminal| ForcedWireJoin {
            terminal: QuotientNodeId(terminal),
            rim_node: QuotientNodeId(8),
            wire: SourceEdgeId(wire),
            rim: SourceEdgeId(8),
        };
        let mut joins = [join(3, 0), join(1, 2)];
        let mut images = [4, 2, 3, 0, 1]
            .map(|node| (ExactQuotientKey::NorthPole, QuotientNodeId(node)))
            .to_vec();
        let mut work = GridWork::new("terminal membership", 1000);
        assert!(remove_wire_terminals(&mut joins, &mut images, &mut work).unwrap());
        assert!(images.iter().map(|(_, node)| node.0).eq([4, 3, 1]));
        assert!(joins.iter().map(|join| join.wire.0).eq([1, 3]));
    }

    #[test]
    fn chart_grid_subset_prefix_enumerates_four_position_pairs_in_order() {
        let mut pair = [VisitOrdinal(0), VisitOrdinal(1)];
        let mut work = GridWork::new("Chart four-position subset prefix", 100);
        for expected in [[0, 2], [0, 3], [1, 2], [1, 3], [2, 3]] {
            assert!(advance_periodic_word_subset(&mut pair, 4, &mut work).unwrap());
            assert_eq!(pair.map(|ordinal| ordinal.0), expected);
        }
        assert!(!advance_periodic_word_subset(&mut pair, 4, &mut work).unwrap());
    }

    #[test]
    fn chart_grid_subset_stream_resumes_without_replaying_words() {
        let mut pairs = PeriodicWordSubsets::new(PeriodicSubsetLane::Pairs);
        let mut larger = PeriodicWordSubsets::new(PeriodicSubsetLane::Larger);
        let mut word = Vec::new();
        let mut work = GridWork::new("Chart growing roster", 10_000);
        let mut next = |cursor: &mut PeriodicWordSubsets, arrived, expected: Option<&[usize]>| {
            assert_eq!(
                cursor.step(arrived, &mut word, &mut work).unwrap(),
                expected.is_some()
            );
            if let Some(expected) = expected {
                assert!(
                    word.iter()
                        .map(|ordinal| ordinal.0)
                        .eq(expected.iter().copied())
                );
            }
        };
        next(&mut pairs, 1, None);
        next(&mut pairs, 2, Some(&[0, 1]));
        next(&mut pairs, 2, None);
        next(&mut larger, 2, None);
        next(&mut larger, 3, Some(&[0, 1, 2]));
        next(&mut larger, 3, None);
        next(&mut pairs, 3, Some(&[0, 2]));
        next(&mut pairs, 4, Some(&[1, 2]));
        for expected in [[0, 3], [1, 3], [2, 3]] {
            next(&mut pairs, 4, Some(&expected));
        }
        next(&mut pairs, 4, None);
        for expected in [&[0, 1, 3][..], &[0, 2, 3], &[1, 2, 3], &[0, 1, 2, 3]] {
            next(&mut larger, 4, Some(expected));
        }
        next(&mut larger, 4, None);
    }

    #[test]
    fn chart_grid_seam_slices_use_the_same_outer_pins_in_source_order() {
        let frame = GeographicFrame::crs84();
        let grid = PlanarGrid::new((1., 1.), (-180., 0.));
        for wkt in [
            "POLYGON((170 0,-170 12,-170 30,170 30,170 0))",
            "POLYGON((170 0,170 30,-170 30,-170 12,170 0))",
        ] {
            let shape = parse_wkt(wkt).unwrap();
            let inputs = GeographicInputs::try_from_shapes(frame, std::iter::once(&shape)).unwrap();
            let mut work = GridWork::new("Chart seam join outer pins", 500_000);
            let sources = ExactGeographicChartInventory::collect_grid_nonareal_views(
                frame,
                inputs.views().iter().copied(),
                grid,
                &mut work,
            )
            .unwrap();
            let original = ChartNoder {
                frame,
                pieces: &sources.pieces,
                source: &sources,
            }
            .node_with_work(&mut ProofNodingGrowth, &mut work)
            .unwrap();
            let synthetic = super::super::signed_grid_codec_joins(&original, &mut work).unwrap();
            let prepared = sources
                .prepare_signed_station_move(
                    original,
                    &synthetic,
                    grid,
                    false,
                    false,
                    false,
                    (Vec::new(), Vec::new()),
                    &mut work,
                )
                .unwrap()
                .expect("the fixed original pins stay distinct on the selected grid");
            let mut slices = 0;
            for atom in &prepared.original.atoms {
                let [a, b] = atom.ports.map(|port| prepared.original.port(port));
                if a.point.y == b.point.y
                    || !(prepared.is_codec_join(a.node) || prepared.is_codec_join(b.node))
                {
                    continue;
                }
                let cursor = sources
                    .open_periodic_atom_visits(&prepared, atom, grid, &mut work)
                    .unwrap()
                    .expect("a computational seam cut continues the original visit");
                assert!(cursor.sewn);
                let [slot] = cursor.slots.as_slice() else {
                    panic!("the seam slices have one original owner each");
                };
                assert_eq!(slot.at, 0);
                let piece = prepared.edges.base_piece(slot.owner.source_edge);
                assert_eq!(slot.pins, [&piece.start, &piece.end]);
                slices += 1;
            }
            assert_eq!(slices, 2, "both seam banks must be exercised: {wkt}");
        }
    }

    #[test]
    fn chart_grid_optional_site_proof_requires_a_meridian_monotone_rim() {
        let frame = GeographicFrame::crs84();
        let grid = PlanarGrid::new((72., 1.), (-180., 0.));
        for (ring, expected) in [
            ("POLYGON((-80 70,80 75,180 64,-80 70))", true),
            ("POLYGON((-80 70,80 75,70 68,120 66,180 64,-80 70))", false),
        ] {
            let shapes = [ring, "LINESTRING(-12 85,118 85)"].map(|wkt| parse_wkt(wkt).unwrap());
            let inputs = GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
            let mut work = GridWork::new("Chart optional-site rim premise", 500_000);
            let sources = ExactGeographicChartInventory::collect_grid_nonareal_views(
                frame,
                inputs.views().iter().copied(),
                grid,
                &mut work,
            )
            .unwrap();
            let Some(PeriodicGridRoute::JointWords(prepared)) = sources
                .moved_signed_grid_chart(grid, true, &[], &mut work)
                .unwrap()
            else {
                panic!("both single-turn rims must reach mixed principal admission: {ring}");
            };
            let source = prepared.principal_word_sources[0];
            let spent = work.spent();
            assert_eq!(
                sources
                    .periodic_contact_rim_is_meridian_monotone(&prepared, source, &mut work)
                    .unwrap(),
                expected
            );
            assert!(work.spent() > spent);
            assert!(matches!(
                sources
                    .periodic_contact_rim_is_meridian_monotone(
                        &prepared,
                        source,
                        &mut GridWork::new("Chart rim premise debit", 0)
                    )
                    .unwrap_err()
                    .kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
                )
            ));
        }
    }
}
