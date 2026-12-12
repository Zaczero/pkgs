//! Exact selection of an occurrence-bearing Cartesian grid drawing.
//!
//! This handoff admits source-ordered routes with literal on-grid sites. The
//! source inventory stays authoritative for row labels and original fields.
//! Validating the emitted drawing is separate from discovering eligible visits.

use super::retained::RetainedDrawing;
use crate::geometry::segments::{contact, ordering};
use crate::geometry::sources::SourcePathKind;

mod ancestry;
use ancestry::CleanedAncestry;

use super::{ExactPartition, ExactRational, ExactSourceInventory, ExpansionBudget, NodeId, Result};
#[cfg(test)]
use crate::collections::collection_hash_state;
#[cfg(test)]
use crate::geometry::constructive::PlanarCellContact;
use crate::geometry::constructive::{CellWall, PlanarGrid};
mod clock_word;
mod current;
mod drawing;
mod finite_word;
mod pair_trials;
mod piece_support;
mod rim_admission;
use clock_word::{ClockRows, ClockWord, KnotClock};
use current::current_cancels;
pub(in crate::geometry::overlay::exact_partition) use drawing::{MemberSupport, RoutedSelection};
use drawing::{canonical_link, select_routed};
use pair_trials::PairTrials;
use rim_admission::{FixedHole, InitialRings, ResolvedRings, RimEvidence};

use crate::geometry::embedding_completion::rounding::{RoundedCells, SiteStripIndex};
use crate::geometry::graph::support::OriginalSupport;
use crate::geometry::graph::{ArealLayout, CellTopology as _};
use crate::geometry::overlay::noding::{SegmentProvenance, dedup_undirected_segments_sourced};
use crate::geometry::{
    Bounds, CoordinateAxes, OverlayOp, PointKey, Segment, Shape, SourceArcContext, XY,
};
use crate::work::Unmetered;

/// Visit every original occurrence on one forward native span without
/// coalescing duplicates or changing their source order.
#[expect(
    clippy::indexing_slicing,
    reason = "rounded bindings index this exact partition and its span receipts name admitted source carrier rows"
)]
fn native_span_occurrences<'a>(
    cells: &'a RoundedCells,
    span: usize,
    partition: &'a ExactPartition<'_>,
    uses: &'a [Vec<(usize, bool)>],
) -> impl Iterator<Item = (usize, bool)> + 'a {
    cells.span_inputs(span).iter().flat_map(move |binding| {
        uses[partition.span_at(binding.input).unique as usize]
            .iter()
            .map(move |&(atom, reversed)| (atom, reversed ^ binding.reversed))
    })
}

/// A literal site and its exact original occurrence parameter, not a projection
/// of the site onto a rounded chord. The caller owns source-cell admission.
struct Visit {
    site: XY,
    parameter: ExactRational,
    /// A retained original event, not a nominated visit of the literal.
    retained: bool,
    event: Option<ContactId>,
    next_link: Option<DrawnLinkUse>,
}

/// Identity assigned by the source contact owner, never inferred from XY.
/// In the original-crossing control this is the original partition node ID.
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
enum ContactId {
    Mark(PointKey),
    Atom(usize, PointKey),
    /// Only the arm and its matching wall visit, identified by arm atom.
    Detour(usize),
}

impl Visit {
    /// Form a literal site by evaluating the original affine record at the
    /// exact event or visit parameter before applying the held quantizer.
    fn on_source(carrier: Segment, parameter: ExactRational, grid: PlanarGrid) -> Result<Self> {
        let (site, _) = grid.source_site(carrier, &parameter, false)?;
        Ok(Self {
            site,
            parameter,
            retained: true,
            event: None,
            next_link: None,
        })
    }
}

/// Candidate-local route ID, independent of how many original roots use it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct DrawnLink {
    atom: usize,
    offset: usize,
}

/// Direction of one original root's use of a canonical atom link.
#[derive(Clone, Copy)]
struct DrawnLinkUse {
    link: DrawnLink,
    reversed: bool,
}

/// One directed original root's support for a candidate link. The bracket
/// follows the original root, not the canonical atom or literal XY order.
#[derive(Clone, Debug)]
struct DirectedOccurrence {
    root: usize,
    link: DrawnLink,
    bracket: [ExactRational; 2],
}

impl DirectedOccurrence {
    fn between(root: usize, a: &Visit, b: &Visit) -> Option<Self> {
        Some(Self {
            root,
            link: a.next_link?.link,
            bracket: [a.parameter.clone(), b.parameter.clone()],
        })
    }
}

/// Unfinished evidence nominates work but is not a learned exclusion.
#[derive(Debug)]
struct Nomination {
    occurrence: DirectedOccurrence,
    clock: Option<ExactRational>,
    /// The clock-bracket link already meets the collapse axis outside the
    /// owned cell. A relative proof may avoid changing this native word.
    relative_axis: bool,
}

/// An unsupported contact found in the actual drawing, prior to selection.
/// This is a candidate rejection; it never establishes lattice incompatibility.
#[derive(Debug)]
enum DrawingConflict {
    Uncertified,
    /// The uniquely bound direct original-piece fan cannot compose in this word.
    OpposedFan,
    /// A complete pair of original opposed interval sides contradicts the native sides.
    OpposedInterval,
    UnboundContact,
    Unfinished(Vec<Nomination>),
    UnbackedRun(Vec<Nomination>),
    /// All coincident link pairs in a standalone cleanup drawing.
    Pinches(Vec<[DrawnLink; 2]>),
    UnsupportedContact,
    ContactCut(Vec<DrawnLink>),
    AreaLoss(AreaLoss),
    /// Completed support without permission to publish the native marks.
    LayoutLoss {
        evidence: piece_support::LayoutSupport,
        nominations: Vec<Nomination>,
    },
    /// These certified empty members need survivor-only mark admission.
    WithdrawPolygons(Retirement),
    /// Each pair excludes coexistence; choose one omission per pair,
    /// with the preferred omission first. No trial may waive another loss.
    PairedLossProfiles(PairTrials),
}

impl DrawingConflict {
    const fn needs_authority(&self) -> bool {
        matches!(
            self,
            Self::Uncertified | Self::Unfinished(_) | Self::Pinches(_) | Self::LayoutLoss { .. }
        )
    }
}

/// Keep exact active roles separate from the per-candidate drawn edges.
#[expect(
    clippy::indexing_slicing,
    reason = "only original ring ordinals from the mask's source catalogue are used"
)]
const fn ring_is_live(active: &[bool], ring: usize) -> bool {
    active[ring]
}

/// Borrow one member's shell and hole roles in source order, including no rims.
#[expect(
    clippy::indexing_slicing,
    reason = "polygon ring ranges and their activity mask share the admitted inventory"
)]
fn member_ring_roles<'a>(active: &'a [bool], rings: &std::ops::Range<usize>) -> &'a [bool] {
    &active[rings.clone()]
}

/// Borrow the same member's roles for an admission or withdrawal transition.
#[expect(
    clippy::indexing_slicing,
    reason = "polygon ring ranges and their activity mask share the admitted inventory"
)]
fn member_ring_roles_mut<'a>(
    active: &'a mut [bool],
    rings: &std::ops::Range<usize>,
) -> &'a mut [bool] {
    &mut active[rings.clone()]
}

struct MemberRoutes {
    live_roots: Vec<bool>,
    boundaries: Vec<(u32, PointKey)>,
}

impl MemberRoutes {
    fn admit(
        source: &ExactSourceInventory,
        grid: PlanarGrid,
        active_rings: &[bool],
    ) -> Result<Self> {
        use crate::geometry::Coordinates as _;
        let mut live_roots = vec![false; source.source_segments.len()];
        let mut boundaries = Vec::new();
        for path in &source.source_catalog.paths {
            let (row, endpoint_odd) = match path.kind {
                SourcePathKind::Line { row, endpoint_odd } => (row, endpoint_odd),
                SourcePathKind::Ring { .. } => {
                    if source
                        .source_rings
                        .get(path.edges.start)
                        .copied()
                        .flatten()
                        .is_some_and(|ring| ring_is_live(active_rings, ring as usize))
                    {
                        Self::admit_roots(&mut live_roots, &path.edges);
                    }
                    continue;
                },
            };
            let mut vertices = path.coordinates.iter_coords();
            let Some(first) = vertices.next() else {
                continue;
            };
            let first = grid.stored_site(first.xy())?;
            let mut last = first;
            let mut live = false;
            for point in vertices {
                last = grid.stored_site(point.xy())?;
                live |= last != first;
            }
            if live {
                Self::admit_roots(&mut live_roots, &path.edges);
                if endpoint_odd && first != last {
                    boundaries.extend([
                        (row as u32, PointKey::new(first)),
                        (row as u32, PointKey::new(last)),
                    ]);
                }
            }
        }
        Ok(Self {
            live_roots,
            boundaries,
        })
    }

    /// A source path's roots enter the native subdivision as one directed run.
    #[expect(
        clippy::indexing_slicing,
        reason = "a source path range addresses the owning original segment catalogue"
    )]
    fn admit_roots(live: &mut [bool], roots: &std::ops::Range<usize>) {
        live[roots.clone()].fill(true);
    }

    fn original_carriers(
        &self,
        source: &ExactSourceInventory,
    ) -> Result<(Vec<Segment>, SegmentProvenance)> {
        debug_assert_eq!(source.source_segments.len(), self.live_roots.len());
        let (root_ids, carriers): (Vec<_>, Vec<_>) = source
            .source_segments
            .iter()
            .copied()
            .enumerate()
            .zip(&self.live_roots)
            .filter_map(|(root, &live)| live.then_some(root))
            .unzip();
        let (unique, uses) = dedup_undirected_segments_sourced(carriers)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "dedup issued IDs in the same dense filtered carrier order as these source roots"
        )]
        let original_root = |id: u32| root_ids[id as usize] as u32;
        let uses = uses.try_remap_sources(|id| Ok(original_root(id)))?;
        Ok((unique, uses))
    }
}

/// One marked original atom is routed once, including on overlap, and lent to
/// every original participant in its own direction and clock interval.
struct Atom {
    carrier: Segment,
    interval: [ExactRational; 2],
    knots: Vec<Knot>,
}

impl Atom {
    /// Resolve an occurrence from the unchanged atom order of this candidate.
    #[expect(
        clippy::indexing_slicing,
        reason = "live root uses and piece evidence carry atom ordinals in this roster"
    )]
    const fn at(atoms: &[Self], id: usize) -> &Self {
        &atoms[id]
    }

    /// End knots remain present through every candidate insertion and rollback.
    fn ends(&self) -> [&Knot; 2] {
        let [first, .., last] = self.knots.as_slice() else {
            unreachable!("a marked atom retains both original endpoint knots");
        };
        [first, last]
    }

    /// The link incident to a stored endpoint. Every atom retains two knots.
    const fn endpoint_link_offset(&self, from_start: bool) -> usize {
        if from_start {
            0
        } else {
            self.knots.len().wrapping_sub(2)
        }
    }

    /// Whether this link departs an authored endpoint at the given literal,
    /// and in which stored direction. A coincident pair prefers its start.
    fn original_departure(&self, offset: usize, site: XY) -> Option<bool> {
        let matches =
            |knot: &Knot| knot.site == site && matches!(knot.source, KnotSource::Original(_));
        let [first, last] = self.ends();
        if offset == self.endpoint_link_offset(true) && matches(first) {
            Some(true)
        } else if offset == self.endpoint_link_offset(false) && matches(last) {
            Some(false)
        } else {
            None
        }
    }

    /// An adjacent pair named by this drawing's zero-based link offset.
    fn link(&self, offset: usize) -> &[Knot; 2] {
        self.knots
            .array_windows::<2>()
            .nth(offset)
            .expect("the drawing issued an adjacent knot pair for this offset")
    }
}

#[derive(Clone)]
struct Knot {
    site: XY,
    clock: KnotClock,
    source: KnotSource,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum KnotSource {
    Original(NodeId),
    ForeignMark,
    Recovery,
    PairedRecovery(usize),
}

impl Knot {
    const fn mandatory(&self) -> bool {
        matches!(
            self.source,
            KnotSource::Original(_) | KnotSource::ForeignMark
        )
    }

    fn contact(&self, atom: usize) -> ContactId {
        let key = PointKey::new(self.site);
        match self.source {
            KnotSource::Original(node) => {
                debug_assert_ne!(node.0, u32::MAX);
                ContactId::Mark(key)
            },
            KnotSource::ForeignMark => ContactId::Mark(key),
            KnotSource::Recovery => ContactId::Atom(atom, key),
            KnotSource::PairedRecovery(arm) => ContactId::Detour(arm),
        }
    }
}

/// One source root's use of an admitted exact partition atom.
struct RootSpanUse {
    atom: usize,
    /// Source-root clocks at the atom's canonical start and end.
    atom_clocks: [ExactRational; 2],
    /// Partition provenance: true when the source root traverses the atom backward.
    reverse: bool,
}

impl RootSpanUse {
    /// Increasing limits in the source root's clock, independent of atom direction.
    const fn root_limits(&self) -> [&ExactRational; 2] {
        let [start, end] = &self.atom_clocks;
        if self.reverse {
            [end, start]
        } else {
            [start, end]
        }
    }

    /// Read a source root clock at a fraction in the atom's direction.
    fn root_clock(&self, fraction: &ExactRational) -> Result<ExactRational> {
        transport(&self.atom_clocks, fraction)
    }

    /// Express a root clock in this use's atom direction, without sorting its ends.
    fn atom_fraction(&self, clock: &ExactRational) -> Result<ExactRational> {
        let [start, end] = &self.atom_clocks;
        clock
            .try_subtract(start)?
            .try_quotient(&end.try_subtract(start)?)
    }
}

/// Reconstructed support per original root. A constant root on a surviving
/// member keeps its source values but has no independent point membership.
enum LineWord {
    Dropped,
    Constant(XY),
    Spans(Vec<RootSpanUse>),
}

impl LineWord {
    /// The complete route (or explicit absence) of an admitted original root.
    #[expect(
        clippy::indexing_slicing,
        reason = "route words are enrolled in their original source occurrence order"
    )]
    const fn at(words: &[Self], root: usize) -> &Self {
        &words[root]
    }
}

/// An originally occupied connected region: a complete directed boundary
/// (including its holes) in the original atom namespace.
struct SourcePiece {
    polygon: usize,
    boundary: Vec<(usize, bool)>,
}

/// Original occupied components, with local sector receipts in the same ID
/// namespace as their signed boundaries. Native candidates only borrow this.
#[derive(Default)]
struct SourceLayout {
    pieces: Vec<SourcePiece>,
    rooted_fans: Vec<piece_support::RootedFan>,
}

/// Walk the source layout in polygon order without copying its pieces or IDs.
struct PieceGroups<'a> {
    remaining: &'a [SourcePiece],
    next: usize,
}

impl<'a> PieceGroups<'a> {
    /// Consume the pieces of the next polygon, even if it has none. IDs are
    /// the original layout ordinals and do not rebase after a withdrawal.
    fn take(&mut self, polygon: usize) -> (std::ops::Range<usize>, &'a [SourcePiece]) {
        let count = self
            .remaining
            .iter()
            .take_while(|piece| piece.polygon == polygon)
            .count();
        let (group, remaining) = self.remaining.split_at(count);
        self.remaining = remaining;
        let first = self.next;
        // The cumulative length never exceeds the admitted piece slice.
        self.next = first.wrapping_add(count);
        (first..self.next, group)
    }
}

fn prepare_original_drawing(partition: &ExactPartition<'_>) -> Result<RetainedDrawing> {
    #[cfg(test)]
    ORIGINAL_DRAWINGS.update(|count| count.wrapping_add(1));
    RetainedDrawing::build_exact_source(partition)
}

fn source_layout(
    source: &ExactSourceInventory,
    partition: &ExactPartition<'_>,
    drawing: &RetainedDrawing,
) -> Result<SourceLayout> {
    if source.polygon_count() == 0 {
        return Ok(SourceLayout::default());
    }
    let (support, _) = drawing.routed_support(
        source,
        partition,
        MemberSupport {
            point_rows: &[],
            boundaries: &[],
        },
        &vec![false; source.ring_count()],
        &mut Unmetered,
    )?;
    let mut original = SourceLayout::default();
    for (polygon, layout) in support
        .polygons
        .areal_layouts(
            &drawing.cells,
            &support.rows,
            source.source_catalog.polygons.iter().map(|p| p.row),
        )
        .into_iter()
        .enumerate()
    {
        let ArealLayout::Boundaries(walks) = layout.areal else {
            continue;
        };
        let mut components = std::collections::BTreeMap::new();
        for (component, walk) in &walks {
            let index = *components.entry(*component).or_insert_with(|| {
                let index = original.pieces.len();
                original.pieces.push(SourcePiece {
                    polygon,
                    boundary: Vec::new(),
                });
                index
            });
            #[expect(
                clippy::indexing_slicing,
                reason = "the component index names a piece appended to this layout"
            )]
            let boundary = &mut original.pieces[index].boundary;
            for &dart in walk.darts() {
                let [binding] = drawing.cells.span_inputs((dart / 2) as usize) else {
                    return Err(crate::geometry::GeometryErrorKind::message(
                        "ambiguous original component boundary carrier",
                    ));
                };
                boundary.push((binding.input, binding.reversed ^ (dart % 2 != 0)));
            }
        }
        piece_support::RootedFan::collect(
            drawing,
            partition,
            &walks,
            &components,
            &mut original.rooted_fans,
        );
    }
    Ok(original)
}

/// A certified drawing's missing source pieces. Candidates for improving it
/// need not change any particular link unless a missing winding is zero.
#[derive(Debug)]
struct AreaLoss {
    missing: Vec<usize>,
    zero_windings_only: bool,
}

/// Existing mark/publication authority for an individual completed layout.
enum CleanedPublication {
    Native,
    Paired(PairTrials),
    Readmit(Retirement),
    Pending,
}

/// Which per-piece certificate may admit this drawing.
#[derive(Clone, Copy, Eq, PartialEq)]
enum PieceReview {
    /// Strict placement, without shared-link search or member readmission.
    Standalone,
    /// Attempt strict placement of every dormant proof vertex.
    Ordered,
    /// Also use equivalent relative chains on collapsed axes.
    Conserved,
    /// Replay a previously reviewed best candidate with provably no better word.
    CertifiedLoss,
}

/// Which restoration domain the caller has proved for a completed zero loss.
#[derive(Clone, Copy)]
enum RetirementProof {
    /// Every missing piece has fixed zero current in the original live profile.
    FixedOriginal,
    /// Zero winding in a cleaned proof; independent stability is still needed.
    Cleaned,
}

/// A whole-member reduction and the original-label obligations of its witness.
#[derive(Debug)]
struct Retirement {
    members: Vec<usize>,
    waivers: ReadmissionWaivers,
}

/// Only sorted original piece IDs explicitly covered by the proof may be
/// lost. Seeded proofs also account for absences confined to proof layouts.
#[derive(Debug)]
struct ReadmissionWaivers {
    absent: Vec<usize>,
    scope: WaiverScope,
}

#[derive(Debug)]
enum WaiverScope {
    Settlement,
    Complete {
        /// Previously unwitnessed whole members eligible for a new proof.
        conditional: Vec<usize>,
    },
}

struct Readmission<'source> {
    original: std::rc::Rc<OriginalAdmission<'source>>,
    obligations: ReadmissionObligations,
    hosts: Option<ancestry::ReadmittedHosts>,
}

enum ReadmissionObligations {
    Certified(ReadmissionWaivers),
    /// A trial must witness exactly the complement of these sorted original
    /// piece IDs before Boolean selection. Never authorizes further loss.
    ExactMaskTrial {
        absent: Vec<usize>,
        /// Whole owners already independently proved zero by the seed producer.
        seed: Vec<usize>,
    },
    /// Independently absent original owners; may produce a scoped refinement.
    SeededMaskTrial {
        absent: Vec<usize>,
    },
}

/// Only the proof producer may issue a retirement; replay checks all of
/// its label obligations against a newly admitted native witness.
enum PiecePhase<'source> {
    Ordinary,
    Eligible(std::rc::Rc<OriginalAdmission<'source>>),
    Cleaned(
        CleanedAncestry,
        Option<std::rc::Rc<OriginalAdmission<'source>>>,
    ),
    Readmitted(CleanedAncestry, Readmission<'source>),
}

impl<'source> PiecePhase<'source> {
    const fn original(&self) -> Option<&std::rc::Rc<OriginalAdmission<'source>>> {
        match self {
            Self::Eligible(original) | Self::Cleaned(_, Some(original)) => Some(original),
            Self::Readmitted(_, readmission) => Some(&readmission.original),
            Self::Ordinary | Self::Cleaned(_, None) => None,
        }
    }

    const fn ancestry(&self) -> Option<&CleanedAncestry> {
        match self {
            Self::Cleaned(ancestry, _) | Self::Readmitted(ancestry, _) => Some(ancestry),
            Self::Ordinary | Self::Eligible(_) => None,
        }
    }

    const fn ancestry_mut(&mut self) -> Option<&mut CleanedAncestry> {
        match self {
            Self::Cleaned(ancestry, _) | Self::Readmitted(ancestry, _) => Some(ancestry),
            Self::Ordinary | Self::Eligible(_) => None,
        }
    }
}

/// Immutable original incidence and originally frozen inactive rim roles.
struct OriginalAdmission<'source> {
    full: ExactPartition<'source>,
    rims: Option<InactiveRims>,
    /// Lazily proved against the original inventory, not a trial drawing.
    independent_zero: std::cell::RefCell<std::collections::BTreeMap<usize, bool>>,
    /// Shared original namespace, never populated with reduced or native cells.
    drawing: std::cell::OnceCell<RetainedDrawing>,
}

impl OriginalAdmission<'_> {
    fn drawing(&self) -> Result<&RetainedDrawing> {
        self.drawing
            .get_or_try_init(|| prepare_original_drawing(&self.full))
    }

    /// The label cannot acquire area while its whole original member is
    /// live, regardless of other owner choices. Omission of the member
    /// itself also excludes the label. The caller checks whole-ring liveness
    /// (including that all owner-authored marks remain available).
    fn excludes_label(
        &self,
        source: &ExactSourceInventory,
        grid: PlanarGrid,
        id: usize,
        piece: &SourcePiece,
        own: &std::collections::BTreeSet<PointKey>,
    ) -> Result<bool> {
        if let Some(&excluded) = self.independent_zero.borrow().get(&id) {
            return Ok(excluded);
        }
        let excluded = self.fixed_original_label(source, grid, piece, own, |_| true)?;
        self.independent_zero.borrow_mut().insert(id, excluded);
        Ok(excluded)
    }

    fn fixed_original_label(
        &self,
        source: &ExactSourceInventory,
        grid: PlanarGrid,
        piece: &SourcePiece,
        own: &std::collections::BTreeSet<PointKey>,
        live: impl Fn(usize) -> bool,
    ) -> Result<bool> {
        let mut marks = own.clone();
        for point in &source.source_catalog.points {
            marks.insert(PointKey::new(grid.stored_site(point.point.xy())?));
        }
        let mut strokes = Vec::new();
        for &(atom, reverse) in &piece.boundary {
            let span = self.full.span_at(atom);
            let nodes = [span.start, span.end];
            let mut sites = [
                quantized_source_site(grid, &self.full, nodes[0])?,
                quantized_source_site(grid, &self.full, nodes[1])?,
            ];
            let owner = |root: usize| {
                source
                    .source_ring_at(root)
                    .map(|ring| ring as usize)
                    .filter(|&ring| source.polygon_for_ring(ring) as usize == piece.polygon)
            };
            let Some(carrier) = self.full.owners(atom).iter().find_map(|&(root, _)| {
                owner(root as usize)
                    .filter(|&ring| live(ring))
                    .map(|_| *source.source_segment_at(root as usize))
            }) else {
                // A confined dormant owner interval contributes no proof
                // stroke and cannot lend either endpoint as a live mark.
                if sites[0] == sites[1]
                    && self
                        .full
                        .owners(atom)
                        .iter()
                        .any(|&(root, _)| owner(root as usize).is_some_and(|ring| !live(ring)))
                {
                    continue;
                }
                return Ok(false);
            };
            // The proof needs a compulsory literal, not a compulsory cut.
            // If a foreign root removes the exact cut, this mark still hits
            // the same connected inverse fibre of the surviving owner root.
            // This is no authority to retain the cut itself or its fields.
            if sites
                .iter()
                .any(|&site| !marks.contains(&PointKey::new(site)))
            {
                return Ok(false);
            }
            let mut limits = [
                along(carrier, &self.full, nodes[0])?,
                along(carrier, &self.full, nodes[1])?,
            ];
            // Order the mandatory visits along this root; reverse the
            // resulting strokes only to match the original piece dart.
            let backwards = limits[0].try_cmp(&limits[1])?.is_gt();
            if backwards {
                sites.swap(0, 1);
                limits.swap(0, 1);
            }
            let [start, end] = sites;
            if start == end {
                continue;
            }
            let mut stations = Vec::new();
            for key in &marks {
                let site = XY::new(f64::from_bits(key.x), f64::from_bits(key.y));
                if site == start || site == end {
                    continue;
                }
                if let Some(walls) =
                    grid.literal_interval(carrier, [&limits[0], &limits[1]], site)?
                {
                    stations.push((KnotClock::Interval(walls), site));
                }
            }
            ordering::try_sort_by(&mut stations, |a, b| a.0.compare_start(&b.0))?;
            let mut previous = start;
            for next in stations
                .into_iter()
                .map(|(_, site)| site)
                .chain(std::iter::once(end))
            {
                if !fixed_link(grid, carrier, [&limits[0], &limits[1]], [previous, next])? {
                    return Ok(false);
                }
                let (start, end) = if reverse ^ backwards {
                    (next, previous)
                } else {
                    (previous, next)
                };
                strokes.push(Segment { start, end });
                previous = next;
            }
        }
        current_cancels(strokes)
    }
}

/// Evidence from initial ring admission that still governs source withdrawal.
struct InactiveRims {
    can_retire: bool,
    evidence: RimEvidence,
}

/// Initial exact cells and the ring evidence admitted against this inventory.
struct PreparedSource<'source> {
    full: ExactPartition<'source>,
    drawing: Option<RetainedDrawing>,
    evidence: RimEvidence,
}

/// Original admission is loaned until its completed proof decides ownership.
enum AdmissionSource<'admission, 'source> {
    /// A one-use source owner, transferred only when the admitted plan retains it.
    Initial(&'admission mut Option<PreparedSource<'source>>),
    Reduced(Readmission<'source>),
}

impl<'source> AdmissionSource<'_, 'source> {
    /// The original ring proof, never recomputed in a trial withdrawal.
    fn rim_evidence(&self) -> Option<&RimEvidence> {
        match self {
            Self::Initial(prepared) => prepared.as_ref().map(|source| &source.evidence),
            Self::Reduced(readmission) => readmission
                .original
                .rims
                .as_ref()
                .map(|rims| &rims.evidence),
        }
    }

    fn subdivision(&self) -> Option<&ExactPartition<'source>> {
        match self {
            Self::Initial(prepared) => prepared.as_ref().map(|source| &source.full),
            Self::Reduced(readmission) => Some(&readmission.original.full),
        }
    }
}

struct Plan<'source> {
    grid: PlanarGrid,
    atoms: Vec<Atom>,
    words: Vec<LineWord>,
    boundaries: Vec<(u32, PointKey)>,
    active_rings: Vec<bool>,
    layout: Option<std::rc::Rc<SourceLayout>>,
    phase: PiecePhase<'source>,
    opposed_sides: piece_support::OpposedSides,
    critical: Vec<Vec<ExactRational>>,
    points: Vec<XY>,
}

/// A lazy insertion on a contiguous link in the drawing held by a decision.
/// All indices belong to that drawing, restored before the cursor is resumed.
struct LinkCursor {
    atom: usize,
    after: usize,
    site: XY,
    end: XY,
    forward: bool,
}

#[cfg(test)]
std::thread_local! {
    static INITIAL_WORD_ASSESSMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static LITERAL_STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static ORIGINAL_DRAWINGS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static HOST_BOUND_READMISSIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Clone, Copy)]
struct Placement {
    atom: usize,
    index: usize,
}

impl Placement {
    /// Insert between the adjacent knots admitted by the current drawing.
    fn apply(self, plan: &mut Plan<'_>, knot: Knot) {
        plan.atom_mut(self.atom).knots.insert(self.index, knot);
    }

    /// Undo this insertion after its descendants have been unwound.
    fn undo(self, plan: &mut Plan<'_>) {
        plan.atom_mut(self.atom).knots.remove(self.index);
    }
}

struct Decision {
    links: std::vec::IntoIter<LinkCursor>,
    current: Option<LinkCursor>,
    restore_len: usize,
    nominated: std::vec::IntoIter<(Placement, Knot)>,
}

impl Decision {
    fn advance(&mut self, plan: &Plan) -> Result<Option<(Placement, Knot)>> {
        if let Some(nominated) = self.nominated.next() {
            return Ok(Some(nominated));
        }
        loop {
            if self.current.is_none() {
                self.current = self.links.next();
            }
            let Some(cursor) = self.current.as_mut() else {
                return Ok(None);
            };
            if let Some(knot) = cursor.advance(plan)? {
                return Ok(Some((
                    Placement {
                        atom: cursor.atom,
                        index: cursor.after,
                    },
                    knot,
                )));
            }
            self.current = None;
        }
    }
}

/// A recourse cursor starts in carrier-clock order or at a specified end of
/// the stored word. Stored order can run either way along the carrier clock.
#[derive(Clone, Copy)]
enum LinkTraversal {
    IncreasingClock,
    StoredWord { forward: bool },
}

impl LinkCursor {
    fn new(plan: &Plan, atom: usize, offset: usize) -> Result<Self> {
        Self::directed(
            plan.atom(atom),
            atom,
            offset,
            LinkTraversal::IncreasingClock,
        )
    }

    /// The finite carry ranks bits in atom-word order. A descending atom
    /// starts at the high source clock rather than buffering to reverse.
    fn in_word_order(plan: &Plan, atom: usize, offset: usize) -> Result<Self> {
        Self::directed(plan.atom(atom), atom, offset, LinkTraversal::StoredWord {
            forward: true,
        })
    }

    /// Traverse the endpoint's actual adjacent link, not a caller-selected offset.
    fn at_endpoint(plan: &Plan, atom: usize, from_start: bool) -> Result<Self> {
        let owner = plan.atom(atom);
        let offset = owner.endpoint_link_offset(from_start);
        Self::directed(owner, atom, offset, LinkTraversal::StoredWord {
            forward: from_start,
        })
    }

    fn directed(
        owner: &Atom,
        atom: usize,
        offset: usize,
        traversal: LinkTraversal,
    ) -> Result<Self> {
        let [a, b] = owner.link(offset);
        let [first, last] = &owner.interval;
        let increasing = first.try_cmp(last)?.is_lt();
        let (word_forward, forward) = match traversal {
            LinkTraversal::IncreasingClock => (increasing, true),
            LinkTraversal::StoredWord { forward } => (forward, increasing == forward),
        };
        let (site, end) = if word_forward {
            (a.site, b.site)
        } else {
            (b.site, a.site)
        };
        Ok(Self {
            atom,
            after: offset.wrapping_add(1),
            site,
            end,
            forward,
        })
    }

    fn advance(&mut self, plan: &Plan) -> Result<Option<Knot>> {
        if self.site == self.end {
            return Ok(None);
        }
        let owner = plan.atom(self.atom);
        let limits = ordered(&owner.interval)?;
        #[cfg(test)]
        LITERAL_STEPS.update(|count| count.wrapping_add(1));
        let next = if self.forward {
            plan.grid.next_literal(owner.carrier, limits, self.site)?
        } else {
            plan.grid
                .previous_literal(owner.carrier, limits, self.site)?
        };
        let Some((site, walls)) = next else {
            return Ok(None);
        };
        self.site = site;
        if site == self.end {
            return Ok(None);
        }
        Ok(Some(Knot {
            site,
            clock: KnotClock::from_carrier(&owner.interval, walls)?,
            source: KnotSource::Recovery,
        }))
    }
}

/// Quantize the exact source event, including generated cuts on a cell wall.
fn quantized_source_site(
    grid: PlanarGrid,
    partition: &ExactPartition<'_>,
    node: NodeId,
) -> Result<XY> {
    if partition.is_exact_xy(node) {
        let site = partition.nearest_xy(node);
        let snapped = grid.stored_site(site)?;
        return Ok(XY::new(
            if snapped.x == 0.0 { 0.0 } else { snapped.x },
            if snapped.y == 0.0 { 0.0 } else { snapped.y },
        ));
    }
    let point = partition.exact(node)?;
    let [x, y, w] = point.as_ref();
    let xy = [
        ExactRational::new(x.clone(), w.clone())?,
        ExactRational::new(y.clone(), w.clone())?,
    ];
    grid.exact_site([&xy[0], &xy[1]]).map(|(site, _)| site)
}

fn along(carrier: Segment, partition: &ExactPartition<'_>, node: NodeId) -> Result<ExactRational> {
    partition.source_parameter(carrier)(node)
}

fn ordered(w: &[ExactRational; 2]) -> Result<[&ExactRational; 2]> {
    Ok(if w[0].try_cmp(&w[1])?.is_gt() {
        [&w[1], &w[0]]
    } else {
        [&w[0], &w[1]]
    })
}

fn transport([a, b]: &[ExactRational; 2], t: &ExactRational) -> Result<ExactRational> {
    a.try_add(&b.try_subtract(a)?.try_product(t)?)
}

#[derive(Debug)]
pub(in crate::geometry::overlay) enum Unresolved {
    Recourse,
    Authority,
    Incompatible,
}

type Candidate<T> = Result<std::result::Result<T, Unresolved>>;

type Model = crate::crs::GeodesicMetric;

/// A common ordinate of two admitted literal grid sites.
/// A constant link shares both axes; use X consistently in that case.
#[derive(Clone, Copy)]
enum LiteralAxis {
    X(f64),
    Y(f64),
}

impl LiteralAxis {
    /// Find a shared exact line without reconstructing a coordinate identity key.
    #[expect(
        clippy::float_cmp,
        reason = "admitted literal coordinates require exact numeric equality, including signed zero"
    )]
    const fn common(a: XY, b: XY) -> Option<Self> {
        if a.x == b.x {
            Some(Self::X(a.x))
        } else if a.y == b.y {
            Some(Self::Y(a.y))
        } else {
            None
        }
    }

    /// Test incidence with this exact line, not a neighborhood of it.
    #[expect(
        clippy::float_cmp,
        reason = "a nearby literal does not lie on this exact line"
    )]
    const fn contains(self, site: XY) -> bool {
        match self {
            Self::X(x) => site.x == x,
            Self::Y(y) => site.y == y,
        }
    }
}

fn grid_collinear(a: XY, b: XY, c: XY) -> bool {
    use crate::geometry::numerics::product::ExactSign;
    use crate::geometry::segments::stored_orientation_sign;
    stored_orientation_sign(a.x, a.y, b.x, b.y, c.x, c.y) == ExactSign::Zero
}

/// Every optional subdivision preserves the directed chord if its published
/// image is axial, or if the next distinct literal is already its endpoint.
/// Both sites must be admitted on this carrier in the given order. The bounds
/// may enclose a wider atom: next_literal starts at the first site's exact
/// inverse-cell exit. Its immediate successor being the second site excludes
/// intermediate literals in every owned sub-bracket, by monotonicity.
fn fixed_link(
    grid: PlanarGrid,
    carrier: Segment,
    [first, last]: [&ExactRational; 2],
    [start, end]: [XY; 2],
) -> Result<bool> {
    if LiteralAxis::common(start, end).is_some() {
        return Ok(true);
    }
    #[cfg(test)]
    LITERAL_STEPS.update(|count| count.wrapping_add(1));
    let (limits, start, end) = if first.try_cmp(last)?.is_gt() {
        ([last, first], end, start)
    } else {
        ([first, last], start, end)
    };
    Ok(grid
        .next_literal(carrier, limits, start)?
        .is_some_and(|(next, _)| next == end))
}

/// Certify every original edge stays on the line of its endpoint sites,
/// in constant work per edge apart from exact arithmetic. Other sources
/// may subdivide the trace but cannot add off-line visits.
impl<'source> Plan<'source> {
    /// Resolve an original atom ordinal issued by the source-word inventory.
    /// Candidate search changes its knots but never the atom row or order.
    fn atom(&self, id: usize) -> &Atom {
        Atom::at(&self.atoms, id)
    }

    /// Edit the word of an admitted atom without invalidating its identity.
    #[expect(
        clippy::indexing_slicing,
        reason = "candidate placements name an admitted plan atom"
    )]
    fn atom_mut(&mut self, id: usize) -> &mut Atom {
        &mut self.atoms[id]
    }

    fn build(
        source: &'source ExactSourceInventory,
        grid: PlanarGrid,
        operation: OverlayOp,
    ) -> Candidate<Self> {
        let point_xy = source
            .source_catalog
            .points
            .iter()
            .map(|p| p.point.xy())
            .collect::<Vec<_>>();
        let mut budget = ExpansionBudget::new(operation.name(), "original grid events");
        let full = if source.polygon_count() == 0 {
            None
        } else {
            Some(super::partition_unique_segments::<false>(
                &source.unique,
                &source.provenance,
                &point_xy,
                &mut budget,
            )?)
        };
        let drawing = full.as_ref().map(prepare_original_drawing).transpose()?;
        let layout = match (&full, &drawing) {
            (Some(full), Some(drawing)) => source_layout(source, full, drawing)?,
            _ => SourceLayout::default(),
        };
        let ResolvedRings {
            active_rings,
            evidence,
            keep_shell_roster,
        } = InitialRings::inspect(source, grid)?.resolve(
            source,
            grid,
            full.as_ref(),
            &layout.pieces,
        )?;
        let drawing = if keep_shell_roster { drawing } else { None };
        let mut prepared = full.map(|full| PreparedSource {
            full,
            drawing,
            evidence,
        });
        Self::admit(
            source,
            grid,
            &point_xy,
            AdmissionSource::Initial(&mut prepared),
            (!layout.pieces.is_empty()).then(|| std::rc::Rc::new(layout)),
            active_rings,
            &mut budget,
        )
    }

    fn admit(
        source: &ExactSourceInventory,
        grid: PlanarGrid,
        point_xy: &[XY],
        admission: AdmissionSource<'_, 'source>,
        layout: Option<std::rc::Rc<SourceLayout>>,
        active_rings: Vec<bool>,
        budget: &mut ExpansionBudget,
    ) -> Candidate<Self> {
        let full = admission.subdivision();
        let members = MemberRoutes::admit(source, grid, &active_rings)?;
        let mut cleaned_ancestry = None;
        let filtered;
        let replacement;
        let original = if members.live_roots.iter().all(|live| *live) {
            if let Some(full) = full {
                full
            } else {
                replacement = super::partition_unique_segments::<false>(
                    &source.unique,
                    &source.provenance,
                    point_xy,
                    budget,
                )?;
                &replacement
            }
        } else {
            if let (Some(full), Some(layout)) = (full, layout.as_deref()) {
                cleaned_ancestry = Some(CleanedAncestry::new(
                    source,
                    full,
                    &layout.pieces,
                    &members.live_roots,
                    &active_rings,
                    admission.rim_evidence(),
                    grid,
                )?);
            }
            filtered = members.original_carriers(source)?;
            replacement = super::partition_unique_segments::<false>(
                &filtered.0,
                &filtered.1,
                point_xy,
                budget,
            )?;
            &replacement
        };
        let sites = (0..original.node_count())
            .map(|id| quantized_source_site(grid, original, NodeId(id as u32)))
            .collect::<Result<Vec<_>>>()?;
        let mut unique_sites = sites.clone();
        unique_sites.sort_unstable_by(|a, b| {
            let ax = if a.x == 0.0 { 0.0 } else { a.x };
            let bx = if b.x == 0.0 { 0.0 } else { b.x };
            let ay = if a.y == 0.0 { 0.0 } else { a.y };
            let by = if b.y == 0.0 { 0.0 } else { b.y };
            ax.total_cmp(&bx).then_with(|| ay.total_cmp(&by))
        });
        unique_sites.dedup_by(|a, b| PointKey::new(*a) == PointKey::new(*b));
        let site_strips = (unique_sites.len() > 256).then(|| SiteStripIndex::build(&unique_sites));
        #[expect(
            clippy::indexing_slicing,
            reason = "partition nodes address the quantized sites in canonical node order"
        )]
        let snapped_site = |node: NodeId| sites[node.0 as usize];
        let points: Vec<_> = original
            .point_nodes
            .iter()
            .copied()
            .map(snapped_site)
            .collect();
        let mut atoms = Vec::with_capacity(original.spans.len());
        for (index, span) in original.spans.iter().enumerate() {
            let [a, b] = [span.start, span.end].map(snapped_site);
            let &(root, _) = original
                .owners(index)
                .first()
                .expect("each original span has an owner");
            let carrier = canonical_link(*source.source_segment_at(root as usize));
            let project = original.source_parameter(carrier);
            let interval = [project(span.start)?, project(span.end)?];

            let [start, end] = &interval;
            let bounds = if end.try_cmp(start)?.is_lt() {
                [end, start]
            } else {
                [start, end]
            };
            let min_x = a.x.min(b.x);
            let max_x = a.x.max(b.x);
            let min_y = a.y.min(b.y);
            let max_y = a.y.max(b.y);
            let mut knots = Vec::with_capacity(2);
            knots.push(Knot {
                site: a,
                clock: KnotClock::Fixed(ExactRational::zero()),
                source: KnotSource::Original(span.start),
            });
            // Monotone quantizer images cannot leave the snapped-endpoint box.
            // `unique_sites` holds each marked literal once, so no per-span dedup set is needed.
            let mut visit_site = |site: XY| -> Result<()> {
                if site == a || site == b {
                    return Ok(());
                }
                if let Some(walls) = grid.literal_interval(carrier, bounds, site)? {
                    budget.add(1)?;
                    knots.push(Knot {
                        site,
                        clock: KnotClock::from_carrier(&interval, walls)?,
                        source: KnotSource::ForeignMark,
                    });
                }
                Ok(())
            };
            if let Some(strips) = &site_strips {
                strips
                    .try_for_each_in_box(min_x, max_x, min_y, max_y, |site, _| visit_site(site))?;
            } else {
                let first = unique_sites.partition_point(|pt| pt.x < min_x);
                for &site in unique_sites.get(first..).unwrap_or_default() {
                    if site.x > max_x {
                        break;
                    }
                    if site.y >= min_y && site.y <= max_y {
                        visit_site(site)?;
                    }
                }
            }
            if let Some(interior) = knots.get_mut(1..)
                && interior.len() > 1
            {
                ordering::try_sort_by(interior, |a, b| a.clock.compare_start(&b.clock))?;
            }
            knots.push(Knot {
                site: b,
                clock: KnotClock::Fixed(ExactRational::one()),
                source: KnotSource::Original(span.end),
            });
            atoms.push(Atom {
                carrier,
                interval,
                knots,
            });
        }
        let mut words = Vec::with_capacity(source.source_segments.len());
        for ((&carrier, spans), live) in source
            .source_segments
            .iter()
            .zip(original.source_span_views(&source.source_segments)?)
            .zip(members.live_roots)
        {
            if !live {
                words.push(LineWord::Dropped);
                continue;
            }
            if carrier.start == carrier.end {
                words.push(LineWord::Constant(carrier.start));
                continue;
            }
            let mut word = Vec::<RootSpanUse>::with_capacity(spans.len());
            let project = original.source_parameter(carrier);
            for (atom, reverse) in spans {
                let span = *original.span_at(atom as usize);
                let [entry, exit] = if reverse {
                    [span.end, span.start]
                } else {
                    [span.start, span.end]
                };
                // The source span view has already proved contiguous travel
                // in this root's own clock. Its preceding exit is the same
                // original node, not just a coincident encoded site.
                let entry_clock = match word.last() {
                    Some(previous) => {
                        let [_, exit_clock] = previous.root_limits();
                        exit_clock.clone()
                    },
                    None => project(entry)?,
                };
                let exit_clock = project(exit)?;
                let atom_clocks = if reverse {
                    [exit_clock, entry_clock]
                } else {
                    [entry_clock, exit_clock]
                };
                word.push(RootSpanUse {
                    atom: atom as usize,
                    atom_clocks,
                    reverse,
                });
            }
            words.push(LineWord::Spans(word));
        }
        let opposed_sides = match (full, layout.as_deref()) {
            (Some(full), Some(layout)) if source.polygon_count() > 1 => {
                piece_support::OpposedSides::admit(
                    source,
                    full,
                    &layout.pieces,
                    &words,
                    cleaned_ancestry.as_ref().map(|_| atoms.as_slice()),
                )?
            },
            _ => piece_support::OpposedSides::default(),
        };
        let mut critical = Vec::new();
        if let Some(ancestry) = &cleaned_ancestry {
            critical.resize_with(atoms.len(), Vec::new);
            for (root, clock) in ancestry.clocks() {
                let LineWord::Spans(uses) = LineWord::at(&words, root) else {
                    continue;
                };
                for use_ in uses {
                    let [lo, hi] = use_.root_limits();
                    if lo.try_cmp(clock)?.is_lt() && clock.try_cmp(hi)?.is_lt() {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "each admitted line use identifies an original atom that sized the clock rows"
                        )]
                        let clocks = &mut critical[use_.atom];
                        clocks.push(use_.atom_fraction(clock)?);
                        break;
                    }
                }
            }
            for clocks in &mut critical {
                ordering::try_sort_by(clocks, ExactRational::try_cmp)?;
            }
        }
        // No recipient can inherit a station from the only polygon if
        // every other input is an isolated point. Empty/cleaned source
        // proofs cannot request ordinary readmission either.
        let can_inherit_marks = source.polygon_count() > 1
            || source
                .source_catalog
                .paths
                .iter()
                .any(|path| matches!(path.kind, SourcePathKind::Line { .. }));
        let can_retire_cleaned = can_inherit_marks
            && !points.is_empty()
            && source.polygon_ring_ranges.iter().any(|rings| {
                member_ring_roles(&active_rings, rings)
                    .iter()
                    .all(|&active| active)
            });
        let phase = match (admission, cleaned_ancestry) {
            (AdmissionSource::Initial(prepared), Some(ancestry)) => PiecePhase::Cleaned(
                ancestry,
                prepared
                    .take()
                    .filter(|source| {
                        can_retire_cleaned
                            || source.evidence.has_inactive_confined_rim(&active_rings)
                    })
                    .map(
                        |PreparedSource {
                             full,
                             drawing,
                             evidence,
                         }| {
                            std::rc::Rc::new(OriginalAdmission {
                                full,
                                rims: Some(InactiveRims {
                                    can_retire: can_retire_cleaned,
                                    evidence,
                                }),
                                independent_zero: std::cell::RefCell::default(),
                                drawing: drawing
                                    .map_or_else(Default::default, std::cell::OnceCell::from),
                            })
                        },
                    ),
            ),
            (AdmissionSource::Initial(prepared), None) => {
                if layout.is_some()
                    && can_inherit_marks
                    && let Some(PreparedSource { full, .. }) = prepared.take()
                {
                    PiecePhase::Eligible(std::rc::Rc::new(OriginalAdmission {
                        full,
                        rims: None,
                        independent_zero: std::cell::RefCell::default(),
                        drawing: std::cell::OnceCell::default(),
                    }))
                } else {
                    PiecePhase::Ordinary
                }
            },
            (AdmissionSource::Reduced(mut readmission), Some(recipe)) => {
                // The direct binding applies only if withdrawal is whole-member;
                // dormant rings still need the existing ancestry transport.
                if source.polygon_ring_ranges.iter().all(|rings| {
                    member_ring_roles(&active_rings, rings)
                        .split_first()
                        .is_none_or(|(&live, rest)| rest.iter().all(|&ring| ring == live))
                }) {
                    let full = &readmission.original.full;
                    let original = readmission.original.drawing()?;
                    readmission.hosts = ancestry::ReadmittedHosts::admit(
                        source,
                        full,
                        original,
                        &words,
                        atoms.len(),
                        &active_rings,
                        &layout
                            .as_ref()
                            .expect("readmission has original pieces")
                            .pieces,
                    )?;
                }
                PiecePhase::Readmitted(recipe, readmission)
            },
            (AdmissionSource::Reduced(..), None) => {
                unreachable!("proved withdrawal removed live roots")
            },
        };
        Ok(Ok(Self {
            grid,
            atoms,
            words,
            boundaries: members.boundaries,
            active_rings,
            layout,
            phase,
            opposed_sides,
            critical,
            points,
        }))
    }

    fn pieces(&self) -> &[SourcePiece] {
        self.layout.as_deref().map_or(&[], |layout| &layout.pieces)
    }

    /// Resolve an issued piece label within this plan's original layout.
    #[expect(
        clippy::indexing_slicing,
        reason = "piece labels originate from the layout retained by this plan"
    )]
    fn piece(&self, id: usize) -> &SourcePiece {
        &self.pieces()[id]
    }

    /// Traverse the original pieces once across all polygon ordinals.
    fn piece_groups(&self) -> PieceGroups<'_> {
        PieceGroups {
            remaining: self.pieces(),
            next: 0,
        }
    }

    const fn cleaned_ancestry(&self) -> Option<&CleanedAncestry> {
        self.phase.ancestry()
    }

    fn draw(
        &self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
    ) -> Result<std::result::Result<Shape, DrawingConflict>> {
        self.draw_review(source, operation, axes, PieceReview::Ordered)
    }

    fn draw_review(
        &self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        review: PieceReview,
    ) -> Result<std::result::Result<Shape, DrawingConflict>> {
        let mut words = ClockWord::new(&self.atoms, &self.critical)?;
        words.rank(|atom, knot| self.interval_key(atom, knot.saturating_sub(1)))?;
        let mut trusted_loss: Option<AreaLoss> = None;
        let mut unfinished = Vec::new();
        let mut unknown = false;
        while let Some(clocks) = words.advance()? {
            match self.draw_with_clocks(source, operation, axes, review, clocks)? {
                Ok(shape) => return Ok(Ok(shape)),
                Err(DrawingConflict::AreaLoss(loss)) => {
                    if trusted_loss.as_ref().is_none_or(|previous| {
                        previous.missing.len() > loss.missing.len()
                            && loss
                                .missing
                                .iter()
                                .all(|id| previous.missing.binary_search(id).is_ok())
                    }) {
                        trusted_loss = Some(loss);
                    }
                },
                Err(DrawingConflict::Unfinished(items)) => unfinished.extend(items),
                Err(DrawingConflict::LayoutLoss { nominations, .. }) => {
                    unfinished.extend(nominations);
                    unknown = true;
                },
                Err(DrawingConflict::Uncertified) => unknown = true,
                Err(failure) => return Ok(Err(failure)),
            }
        }
        if !unfinished.is_empty() {
            return Ok(Err(DrawingConflict::Unfinished(unfinished)));
        }
        if unknown {
            return Ok(Err(DrawingConflict::Uncertified));
        }
        Ok(Err(trusted_loss.map_or(
            DrawingConflict::Uncertified,
            DrawingConflict::AreaLoss,
        )))
    }

    /// Realize one selected native visit per structural knot at its source clock.
    fn routed_visits(&self, clocks: &ClockRows) -> Result<Vec<Vec<Visit>>> {
        self.words
            .iter()
            .map(|entry| {
                let uses = match entry {
                    LineWord::Dropped => return Ok(Vec::new()),
                    LineWord::Constant(site) => {
                        return [ExactRational::zero(), ExactRational::one()]
                            .map(|t| {
                                let mut visit = Visit::on_source(
                                    Segment {
                                        start: *site,
                                        end: *site,
                                    },
                                    t,
                                    self.grid,
                                )?;
                                visit.event = Some(ContactId::Mark(PointKey::new(visit.site)));
                                Ok(visit)
                            })
                            .into_iter()
                            .collect::<Result<Vec<_>>>();
                    },
                    LineWord::Spans(uses) => uses,
                };
                let mut word = Vec::<Visit>::new();
                for occurrence in uses {
                    let knots = &self.atom(occurrence.atom).knots;
                    let clocks = clocks.for_atom(occurrence.atom);
                    debug_assert_eq!(knots.len(), clocks.len());
                    let mut stations = knots.iter().zip(clocks).enumerate();
                    let mut at_join = !word.is_empty();
                    while let Some((index, (knot, clock))) = if occurrence.reverse {
                        stations.next_back()
                    } else {
                        stations.next()
                    } {
                        let offset = if occurrence.reverse {
                            index.checked_sub(1)
                        } else {
                            (stations.len() != 0).then_some(index)
                        };
                        let next_link = offset.map(|offset| DrawnLinkUse {
                            link: DrawnLink {
                                atom: occurrence.atom,
                                offset,
                            },
                            reversed: occurrence.reverse,
                        });
                        if std::mem::take(&mut at_join)
                            && let Some(previous) = word.last_mut()
                        {
                            previous.next_link = next_link;
                            continue;
                        }
                        word.push(Visit {
                            site: knot.site,
                            parameter: occurrence.root_clock(clock)?,
                            retained: matches!(knot.source, KnotSource::Original(_)),
                            event: Some(knot.contact(occurrence.atom)),
                            next_link,
                        });
                    }
                }
                Ok(word)
            })
            .collect()
    }

    fn draw_with_clocks(
        &self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        review: PieceReview,
        clocks: &ClockRows,
    ) -> Result<std::result::Result<Shape, DrawingConflict>> {
        let words = self.routed_visits(clocks)?;
        // Both ordinary and split ancestry consume the same realized visits
        // and native candidate. Neither changes the partition or field votes.
        let drawing = select_routed::<Model>(
            source,
            &words,
            &self
                .points
                .iter()
                .map(|&site| (site, Some(ContactId::Mark(PointKey::new(site)))))
                .collect::<Vec<_>>(),
            operation,
            axes,
            &self.boundaries,
            &self.active_rings,
            &SourceArcContext::cartesian(),
            // Proving a forced shared stroke may walk its entire literal
            // interval. Standalone cleanup only accepts separated strokes.
            (review != PieceReview::Standalone)
                .then_some(|atom, link| self.forces_link(atom, link, clocks.for_atom(atom))),
            |drawing, support, partition, uses| {
                if review == PieceReview::CertifiedLoss {
                    Ok(None)
                } else {
                    match self
                        .opposed_sides
                        .review(source, drawing, support, partition, uses)
                    {
                        piece_support::OpposedSideReview::Excluded => {
                            return Ok(Some(DrawingConflict::OpposedInterval));
                        },
                        piece_support::OpposedSideReview::Unsupported => {
                            return Ok(Some(DrawingConflict::Uncertified));
                        },
                        piece_support::OpposedSideReview::Clear => {},
                    }
                    if let PiecePhase::Readmitted(_, state) = &self.phase
                        && let Some(hosts) = &state.hosts
                        && let Some(report) =
                            hosts.report(source, drawing, support, partition, uses, &words)?
                        && matches!(
                            self.settle_cleaned_loss(source, drawing, support, &report, &words)?,
                            CleanedPublication::Native
                        )
                    {
                        #[cfg(test)]
                        HOST_BOUND_READMISSIONS.update(|count| count.wrapping_add(1));
                        return Ok(None);
                    }
                    let Some(ancestry) = self.cleaned_ancestry() else {
                        return self.area_loss(source, drawing, support, partition, uses);
                    };
                    ancestry.review_candidate(
                        &words,
                        review == PieceReview::Conserved,
                        source,
                        drawing,
                        support,
                        |loss| self.settle_cleaned_loss(source, drawing, support, loss, &words),
                    )
                }
            },
        )?;
        if review == PieceReview::Standalone {
            return Ok(drawing);
        }
        match drawing {
            Err(DrawingConflict::WithdrawPolygons(retired)) => self.readmit(
                source,
                operation,
                axes,
                &retired.members,
                ReadmissionObligations::Certified(retired.waivers),
            ),
            Err(DrawingConflict::PairedLossProfiles(trials)) => {
                if matches!(self.phase, PiecePhase::Readmitted(..)) {
                    return Ok(Err(DrawingConflict::PairedLossProfiles(trials)));
                }
                Ok(self
                    .readmit_pair_trials(source, operation, axes, &[], &trials)?
                    .ok_or(DrawingConflict::Uncertified))
            },
            other => Ok(other),
        }
    }

    /// Rebuild native contacts, hosts and original donors in one reduced
    /// inventory. The obligations decide whether that drawing may publish.
    fn readmit(
        &self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        members: &[usize],
        obligations: ReadmissionObligations,
    ) -> Result<std::result::Result<Shape, DrawingConflict>> {
        self.readmit_native(source, operation, axes, members, obligations, |_| Ok(None))
            .map(|out| out.map_err(|_| DrawingConflict::Uncertified))
    }

    /// Preserve frozen roles. Only seeded zero-supplier proof can account
    /// for a dormant hole here, and only if it is independently confined.
    fn zero_supplier_roles(
        &self,
        rings: &std::ops::Range<usize>,
        original: &OriginalAdmission<'_>,
    ) -> bool {
        let [true, active_holes @ ..] = member_ring_roles(&self.active_rings, rings) else {
            return false;
        };
        rings
            .clone()
            .skip(1)
            .zip(active_holes)
            .all(|(ring, &active)| {
                active
                    || original
                        .rims
                        .as_ref()
                        .is_some_and(|rims| rims.evidence.confined(ring))
            })
    }

    fn readmit_native(
        &self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        members: &[usize],
        obligations: ReadmissionObligations,
        refine: impl FnMut(PairTrials) -> Result<Option<Shape>>,
    ) -> Candidate<Shape> {
        let original = self
            .phase
            .original()
            .expect("withdrawal has original evidence");
        // Source cleanup fixes partial ring roles before admitting marks.
        // Later profiles switch whole owners off; every ring of a surviving
        // owner keeps its initial role. Native winding loss filters support
        // and fields, but never rebuilds the mark inventory without that ring.
        let mut active = self.active_rings.clone();
        if members.is_empty() {
            return Ok(Err(Unresolved::Authority));
        }
        for &polygon in members {
            let range = source.polygon_rings_at(polygon);
            let rings = member_ring_roles_mut(&mut active, range);
            if rings.is_empty() {
                return Ok(Err(Unresolved::Authority));
            }
            if rings.iter().any(|&ring| !ring) {
                let allows_dormant = match &obligations {
                    ReadmissionObligations::SeededMaskTrial { .. } => true,
                    ReadmissionObligations::ExactMaskTrial { seed, .. } => seed.contains(&polygon),
                    ReadmissionObligations::Certified(_) => false,
                };
                if !allows_dormant || !self.zero_supplier_roles(range, original) {
                    return Ok(Err(Unresolved::Authority));
                }
            }
            rings.fill(false);
        }
        let point_xy = source
            .source_catalog
            .points
            .iter()
            .map(|p| p.point.xy())
            .collect::<Vec<_>>();
        let mut budget = ExpansionBudget::new(operation.name(), "surviving grid events");
        // Reuse exact incidence, labels and preexisting cleanup roles.
        let Ok(plan) = Self::admit(
            source,
            self.grid,
            &point_xy,
            AdmissionSource::Reduced(Readmission {
                original: std::rc::Rc::clone(original),
                obligations,
                hosts: None,
            }),
            self.layout.clone(),
            active,
            &mut budget,
        )?
        else {
            return Ok(Err(Unresolved::Authority));
        };
        overlay_plan(plan, source, operation, axes, refine)
    }

    /// Settle a completed cleaned proof's residual loss, regardless of
    /// whether it was built with one port or a coupled split-port assignment.
    fn settle_cleaned_loss(
        &self,
        source: &ExactSourceInventory,
        drawing: &RetainedDrawing,
        support: &OriginalSupport,
        report: &piece_support::PieceSupport,
        routes: &[Vec<Visit>],
    ) -> Result<CleanedPublication> {
        let loss = report.settlement_loss();
        match &self.phase {
            PiecePhase::Readmitted(_, state) => {
                let waivers = match &state.obligations {
                    ReadmissionObligations::Certified(waivers) => waivers,
                    ReadmissionObligations::SeededMaskTrial { absent } => {
                        if absent.iter().all(|&id| report.misses(id)) {
                            if !report.has_missing_outside(absent)
                                && loss.as_ref().is_none_or(|loss| loss.zero_windings_only)
                            {
                                return Ok(CleanedPublication::Native);
                            }
                            if let Some(loss) = &loss
                                && loss.zero_windings_only
                                && !report.has_missing_outside(&loss.missing)
                            {
                                let remaining = loss
                                    .missing
                                    .iter()
                                    .copied()
                                    .filter(|id| absent.binary_search(id).is_err())
                                    .collect::<Vec<_>>();
                                if self.fixed_losses_disjoint(source, absent, &remaining)?
                                    && let Some(trials) = self.paired_loss_profiles(
                                        source,
                                        &state.original,
                                        drawing,
                                        support,
                                        &remaining,
                                        absent,
                                        true,
                                    )?
                                {
                                    return Ok(CleanedPublication::Paired(trials));
                                }
                            }
                        }
                        return Ok(CleanedPublication::Pending);
                    },
                    ReadmissionObligations::ExactMaskTrial { absent, .. } => {
                        return Ok(
                            if absent.iter().all(|&id| report.misses(id))
                                && !report.has_missing_outside(absent)
                                && loss.as_ref().is_none_or(|loss| loss.zero_windings_only)
                            {
                                CleanedPublication::Native
                            } else {
                                CleanedPublication::Pending
                            },
                        );
                    },
                };
                let settled = loss.as_ref().is_none_or(|loss| {
                    loss.zero_windings_only
                        && loss
                            .missing
                            .iter()
                            .all(|id| waivers.absent.binary_search(id).is_ok())
                });
                let complete = match &waivers.scope {
                    WaiverScope::Settlement => true,
                    WaiverScope::Complete { .. } => !report.has_missing_outside(&waivers.absent),
                };
                if settled && complete {
                    return Ok(CleanedPublication::Native);
                }
                if let WaiverScope::Complete { conditional } = &waivers.scope
                    && !conditional.is_empty()
                    && let Some(loss) = &loss
                    && loss.zero_windings_only
                    && let Some(retired) = self.follow_restoration(
                        source,
                        drawing,
                        support,
                        loss,
                        report,
                        &state.original,
                        &waivers.absent,
                        conditional,
                    )?
                {
                    return Ok(CleanedPublication::Readmit(retired));
                }
            },
            _ if loss.is_none() => return Ok(CleanedPublication::Native),
            PiecePhase::Cleaned(ancestry, Some(original)) => {
                if let Some(loss) = &loss
                    && loss.zero_windings_only
                    && !report.has_missing_outside(&loss.missing)
                {
                    // Every witnessed polygon must remain live in any strict
                    // improvement. A wholly missing owner, however, may drop
                    // its marks; certify retained losses independently of it.
                    #[derive(Eq, PartialEq)]
                    enum MemberEvidence {
                        /// Neither a surviving piece nor a nominated trial accounts for this member.
                        Unwitnessed,
                        /// Some positive source-piece support survives in the candidate.
                        Witnessed,
                        /// A proposed withdrawal still needs to prove its losses independently.
                        Conditional,
                    }
                    struct MemberReview {
                        /// A separate original-only proof already accounts for the member's loss.
                        premarked: bool,
                        evidence: MemberEvidence,
                    }
                    let mut owners = (0..source.polygon_count())
                        .map(|polygon| MemberReview {
                            premarked: self.premark_confined_owner(source, polygon),
                            evidence: MemberEvidence::Unwitnessed,
                        })
                        .collect::<Vec<_>>();
                    for (id, piece) in self.pieces().iter().enumerate() {
                        if !report.misses(id) {
                            #[expect(
                                clippy::indexing_slicing,
                                reason = "original pieces label members in the source roster"
                            )]
                            let owner = &mut owners[piece.polygon];
                            owner.evidence = MemberEvidence::Witnessed;
                        }
                    }
                    let mut fixed = Vec::new();
                    let mut conditional = Vec::new();
                    let mut complete = true;
                    for &id in &loss.missing {
                        let polygon = self.piece(id).polygon;
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "lost original pieces label members in the same source roster"
                        )]
                        let owner = &mut owners[polygon];
                        if owner.premarked {
                            continue;
                        }
                        if owner.evidence != MemberEvidence::Witnessed {
                            owner.evidence = MemberEvidence::Conditional;
                            conditional.push(id);
                        } else if ancestry.fixed_zero_piece(source, routes, id)? {
                            fixed.push(id);
                        } else {
                            complete = false;
                            break;
                        }
                    }
                    if complete {
                        if conditional.is_empty()
                            && owners.iter().all(|owner| {
                                owner.evidence == MemberEvidence::Witnessed || owner.premarked
                            })
                        {
                            return Ok(CleanedPublication::Native);
                        }
                        // A premarked loss is not itself a conditional trial owner.
                        let every_owner_accounted = owners
                            .iter()
                            .all(|owner| owner.evidence != MemberEvidence::Unwitnessed);
                        if every_owner_accounted
                            && !fixed.is_empty()
                            && self.fixed_losses_disjoint(source, &fixed, &conditional)?
                            && let Some(trials) = self.paired_loss_profiles(
                                source,
                                original,
                                drawing,
                                support,
                                &conditional,
                                &fixed,
                                true,
                            )?
                        {
                            return Ok(CleanedPublication::Paired(trials));
                        }
                    }
                }
                if original.rims.as_ref().is_some_and(|rims| rims.can_retire)
                    && let Some(loss) = &loss
                    && loss.zero_windings_only
                    && let Some(retired) = self.retirement_subset(
                        source,
                        &original.full,
                        drawing,
                        support,
                        loss,
                        RetirementProof::Cleaned,
                    )?
                {
                    return Ok(CleanedPublication::Readmit(retired));
                }
            },
            PiecePhase::Ordinary | PiecePhase::Eligible(_) | PiecePhase::Cleaned(..) => {},
        }
        Ok(CleanedPublication::Pending)
    }

    /// Finish an independently seeded reduction. The one remaining new
    /// loss must be a whole conditional member. Every other live member
    /// needs a positive witness, so restoring the target fixes this profile.
    /// Previously required labels are never eligible for a new waiver.
    fn follow_restoration(
        &self,
        source: &ExactSourceInventory,
        drawing: &RetainedDrawing,
        support: &OriginalSupport,
        loss: &AreaLoss,
        report: &piece_support::PieceSupport,
        original: &OriginalAdmission<'_>,
        absent: &[usize],
        conditional: &[usize],
    ) -> Result<Option<Retirement>> {
        let mut new = loss
            .missing
            .iter()
            .copied()
            .filter(|id| absent.binary_search(id).is_err());
        let Some(first) = new.next() else {
            return Ok(None);
        };
        let member = self.piece(first).polygon;
        if !conditional.contains(&member) || new.any(|id| self.piece(id).polygon != member) {
            return Ok(None);
        }
        let occupied = support.polygons.support(
            &support.rows,
            member,
            source.polygon_operand_at(member) as usize,
        );
        if (0..drawing.cells.face_count()).any(|face| occupied.face(face as u32)) {
            return Ok(None);
        }
        let mut pieces = self.piece_groups();
        for (polygon, rings) in source.polygon_ring_ranges.iter().enumerate() {
            let (mut ids, group) = pieces.take(polygon);
            // This continuation originates only in an ordinary, all-live
            // plan. A disabled original member has an independent receipt.
            if rings.is_empty() {
                return Ok(None);
            }
            if member_ring_roles(&self.active_rings, rings)
                .iter()
                .all(|&active| !active)
            {
                continue;
            }
            if !member_ring_roles(&self.active_rings, rings)
                .iter()
                .all(|&active| active)
            {
                return Ok(None);
            }
            if polygon == member {
                for (id, piece) in ids.zip(group) {
                    if loss.missing.binary_search(&id).is_err() {
                        return Ok(None);
                    }
                    for &(atom_id, _) in &piece.boundary {
                        // Both exact boundaries must still be native knots
                        // of the same active original root bracket. Then
                        // projected piece arcs follow these very chains.
                        let Some(atom) = self.live_retirement_atom(
                            source,
                            &original.full,
                            piece,
                            atom_id,
                            None,
                        )?
                        else {
                            return Ok(None);
                        };
                        if !self.atom_chain_is_fixed(atom)? {
                            return Ok(None);
                        }
                    }
                }
            } else if !ids.any(|id| !report.misses(id)) {
                return Ok(None);
            }
        }
        let mut absent = absent.to_vec();
        absent.extend_from_slice(&loss.missing);
        absent.sort_unstable();
        absent.dedup();
        if report.has_missing_outside(&absent) {
            return Ok(None);
        }
        Ok(Some(Retirement {
            members: vec![member],
            waivers: ReadmissionWaivers {
                absent,
                scope: WaiverScope::Complete {
                    conditional: Vec::new(),
                },
            },
        }))
    }

    fn area_loss(
        &self,
        source: &ExactSourceInventory,
        drawing: &RetainedDrawing,
        support: &OriginalSupport,
        partition: &ExactPartition<'_>,
        uses: &[Vec<(usize, bool)>],
    ) -> Result<Option<DrawingConflict>> {
        if self.pieces().is_empty() {
            return Ok(None);
        }
        // Without cleanup attachments, each carried coefficient is fixed by
        // the pre-cleanup piece boundary and the directed atom word. Changing
        // clocks without changing approved occurrence-labelled words cannot
        // change this certificate. An unlabelled XY drawing alone does not
        // determine those coefficients.
        let cells = &drawing.cells;
        let mut marks = vec![Vec::new(); self.atoms.len()];
        for (id, piece) in self.pieces().iter().enumerate() {
            for &(atom, reverse) in &piece.boundary {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "original boundaries refer to atoms in the current proof census"
                )]
                let uses = &mut marks[atom];
                uses.push((id, reverse));
            }
        }
        let members = self.pieces().iter().map(|piece| piece.polygon);
        let piece_count = members.len();
        let mut opposed_fan = false;
        let report = piece_support::classify(
            cells,
            members,
            piece_count,
            |span| {
                let mut out = Vec::new();
                for (original, reverse) in native_span_occurrences(cells, span, partition, uses) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the native span occurrence retains an original proof atom ordinal"
                    )]
                    let owners = &marks[original];
                    for &(piece, boundary_reverse) in owners {
                        out.push((piece, if reverse ^ boundary_reverse { -1 } else { 1 }));
                    }
                }
                out
            },
            |_, polygon, face| {
                support
                    .polygons
                    .support(
                        &support.rows,
                        polygon,
                        source.polygon_operand_at(polygon) as usize,
                    )
                    .face(face)
            },
            |_| Some(piece_support::TransferSupport::default()),
            |_| false,
            |winds, shared_only| {
                let Some(layout) = &self.layout else {
                    return;
                };
                opposed_fan = layout.rooted_fans.iter().any(|fan| {
                    let [a, b] = fan.pieces;
                    if !shared_only(a) && !shared_only(b) {
                        return false;
                    }
                    let Some(face) = fan.nests(&self.atoms, drawing, partition, uses) else {
                        return false;
                    };
                    let polygon = self.piece(a).polygon;
                    winds.value(a, face) != 0
                        && winds.value(a, face) == winds.value(b, face)
                        && support
                            .polygons
                            .support(
                                &support.rows,
                                polygon,
                                source.polygon_operand_at(polygon) as usize,
                            )
                            .face(face)
                });
            },
        )?;
        let Some(report) = report else {
            return Ok(Some(if opposed_fan {
                DrawingConflict::OpposedFan
            } else {
                DrawingConflict::Uncertified
            }));
        };
        let conflict = report.settlement_loss().map(DrawingConflict::AreaLoss);
        if let Some(DrawingConflict::AreaLoss(loss)) = &conflict
            && loss.zero_windings_only
        {
            for &id in &loss.missing {
                if !self.piece_chain_is_fixed(id)? {
                    return Ok(conflict);
                }
            }
            if let PiecePhase::Eligible(original) = &self.phase {
                if let Some(retired) = self.retirement_subset(
                    source,
                    &original.full,
                    drawing,
                    support,
                    loss,
                    RetirementProof::FixedOriginal,
                )? {
                    return Ok(Some(DrawingConflict::WithdrawPolygons(retired)));
                }
                if let Some(trials) = self.paired_loss_profiles(
                    source,
                    original,
                    drawing,
                    support,
                    &loss.missing,
                    &[],
                    false,
                )? {
                    return Ok(Some(DrawingConflict::PairedLossProfiles(trials)));
                }
            }
            return Ok(None);
        }
        Ok(conflict)
    }

    /// A sufficient mark and original-incidence independence proof. The
    /// monotone published endpoint boxes cover all visits of each raw root;
    /// disjoint boxes also separate its original inverse cells.
    fn fixed_losses_disjoint(
        &self,
        source: &ExactSourceInventory,
        fixed: &[usize],
        conditional: &[usize],
    ) -> Result<bool> {
        use std::collections::BTreeSet;
        let owners = |ids: &[usize]| {
            ids.iter()
                .map(|&id| self.piece(id).polygon)
                .collect::<BTreeSet<_>>()
        };
        let fixed = owners(fixed);
        let conditional = owners(conditional);
        let mut bounds = std::collections::BTreeMap::<usize, Bounds>::new();
        for (&ring, segment) in source.source_rings.iter().zip(&source.source_segments) {
            let Some(ring) = ring else { continue };
            let polygon = source.polygon_for_ring(ring as usize) as usize;
            if !fixed.contains(&polygon) && !conditional.contains(&polygon) {
                continue;
            }
            let a = self.grid.stored_site(segment.start)?;
            let b = self.grid.stored_site(segment.end)?;
            let edge = Bounds::new_raw(a.x.min(b.x), a.y.min(b.y), a.x.max(b.x), a.y.max(b.y));
            bounds
                .entry(polygon)
                .and_modify(|bounds| bounds.include_bounds(edge))
                .or_insert(edge);
        }
        // Compare whole-member envelopes, not just their boundary edges:
        // nested polygons can have disjoint edges but share host authority.
        Ok(!conditional.is_empty()
            && fixed.iter().all(|id| {
                bounds.get(id).is_some_and(|a| {
                    conditional.iter().all(|other| {
                        bounds.get(other).is_some_and(|b| {
                            a.maxx() < b.minx()
                                || b.maxx() < a.minx()
                                || a.maxy() < b.miny()
                                || b.maxy() < a.miny()
                        })
                    })
                })
            }))
    }

    /// Use only a completed labelled loss review. For cleaned ancestry the
    /// retired member must still be wholly live and its own boundary atoms
    /// must resolve to intact original roots in the filtered mark inventory.
    fn retirement_subset(
        &self,
        source: &ExactSourceInventory,
        full: &ExactPartition<'_>,
        drawing: &RetainedDrawing,
        support: &OriginalSupport,
        loss: &AreaLoss,
        proof: RetirementProof,
    ) -> Result<Option<Retirement>> {
        let mut members = Vec::new();
        for (polygon, rings) in source.polygon_ring_ranges.iter().enumerate() {
            if !member_ring_roles(&self.active_rings, rings)
                .iter()
                .all(|&active| active)
            {
                continue;
            }
            let mut pieces = self
                .pieces()
                .iter()
                .enumerate()
                .filter(|(_, p)| p.polygon == polygon)
                .peekable();
            if pieces.peek().is_none()
                || !pieces.all(|(id, _)| loss.missing.binary_search(&id).is_ok())
            {
                continue;
            }
            let member = support.polygons.support(
                &support.rows,
                polygon,
                source.polygon_operand_at(polygon) as usize,
            );
            if (0..drawing.cells.face_count()).all(|face| !member.face(face as u32)) {
                members.push(polygon);
            }
        }
        // A partial loss cannot withdraw a member. Do not recheck fixed
        // gaps or build port evidence unless readmission could remove one.
        if members.is_empty() {
            return Ok(None);
        }
        let fixed_restoring_member = if matches!(proof, RetirementProof::FixedOriginal)
            && self.restoring_profile_is_fixed(source, loss, &members)
        {
            members.first().copied()
        } else {
            None
        };
        let cleaned = matches!(proof, RetirementProof::Cleaned);
        let ports = if cleaned {
            self.surviving_ports(
                source,
                full,
                loss.missing
                    .iter()
                    .flat_map(|&id| self.piece(id).boundary.iter().map(|&(atom, _)| atom)),
            )
        } else {
            std::collections::BTreeSet::new()
        };
        // A retiring member always brings its own authored stations back
        // in a restoring profile. Other polygons can appear or disappear;
        // do not borrow their marks, even at sites on this member's carrier.
        let mut restoring_marks = std::collections::BTreeMap::new();
        let mut conditional = std::collections::BTreeSet::new();
        for &id in &loss.missing {
            let piece = self.piece(id);
            // Restoring this member requires the same active profile; its
            // fixed original proof suffices. Missing pieces of retained
            // members can instead restore in the *reduced* profile, so their
            // independent stability obligation remains below.
            if Some(piece.polygon) == fixed_restoring_member || conditional.contains(&piece.polygon)
            {
                continue;
            }
            if !ring_is_live(
                &self.active_rings,
                source.polygon_rings_at(piece.polygon).start,
            ) {
                continue;
            }
            let own = if !cleaned && members.binary_search(&piece.polygon).is_ok() {
                use std::collections::btree_map::Entry;
                let sites = match restoring_marks.entry(piece.polygon) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        entry.insert(self.authored_mark_sites(source, piece.polygon)?)
                    },
                };
                Some(&*sites)
            } else {
                None
            };
            // A partial loss in any retained member keeps the old, stronger
            // stability check; it cannot borrow a retiring member's marks.
            if !self.piece_chain_stable_on_points(source, full, piece, cleaned, &ports, own)? {
                if own.is_none() {
                    return Ok(None);
                }
                conditional.insert(piece.polygon);
            }
        }
        if conditional.is_empty() {
            return Ok(Some(Retirement {
                members,
                waivers: ReadmissionWaivers {
                    absent: loss.missing.clone(),
                    scope: WaiverScope::Settlement,
                },
            }));
        }
        // Omit only members with an independent negative. A failed member
        // neither lends a mark to those proofs nor inherits their loss
        // permission: reduced selection must independently witness it.
        members.retain(|id| !conditional.contains(id));
        if members.is_empty() {
            return Ok(None);
        }
        let absent = loss
            .missing
            .iter()
            .copied()
            .filter(|&id| !conditional.contains(&self.piece(id).polygon))
            .collect();
        Ok(Some(Retirement {
            members,
            waivers: ReadmissionWaivers {
                absent,
                scope: WaiverScope::Complete {
                    conditional: conditional.into_iter().collect(),
                },
            },
        }))
    }

    /// A strict improvement must restore the one retired member and retain
    /// every witnessed survivor label. If every other original member is
    /// required, that query has only the original live profile. Ring roles
    /// are frozen before word search and readmission can drop only whole
    /// members; the independent points and line roots do not change either.
    /// Missing survivor labels must separately be fixed under omission;
    /// this does not prove reduced admission can witness the survivors.
    fn restoring_profile_is_fixed(
        &self,
        source: &ExactSourceInventory,
        loss: &AreaLoss,
        members: &[usize],
    ) -> bool {
        let [retiring] = members else { return false };
        // source_layout emits each member's occupied components together, in
        // original polygon order. Absence from the complete ordinary loss
        // means a positive open witness, not merely nonzero native winding.
        let mut pieces = self.piece_groups();
        for (polygon, rings) in source.polygon_ring_ranges.iter().enumerate() {
            let (mut ids, _) = pieces.take(polygon);
            if polygon != *retiring
                && (!ids.any(|id| loss.missing.binary_search(&id).is_err())
                    || rings.is_empty()
                    || !member_ring_roles(&self.active_rings, rings)
                        .iter()
                        .all(|&active| active))
            {
                // No irrelevance proof: an unwitnessed, empty, or shell-less member
                // is not accounted for by this survivor-mask argument.
                return false;
            }
        }
        pieces.remaining.is_empty()
    }

    /// Mandatory marks supplied by the member itself while all its rings are
    /// live. XY keys name the quantizer marks, not exact incidence or donors.
    fn authored_mark_sites(
        &self,
        source: &ExactSourceInventory,
        polygon: usize,
    ) -> Result<std::collections::BTreeSet<PointKey>> {
        use crate::geometry::Coordinates as _;
        let catalog = &source.source_catalog;
        catalog
            .polygon_paths(polygon)
            .iter()
            .flat_map(|path| path.coordinates.iter_coords())
            .map(|point| self.grid.stored_site(point.xy()).map(PointKey::new))
            .collect()
    }

    /// Prove a missing piece has the same directed chain in every word.
    /// With zero current winding this rules out gaining any occupied area.
    fn piece_chain_is_fixed(&self, piece: usize) -> Result<bool> {
        for &(id, _) in &self.piece(piece).boundary {
            if !self.atom_chain_is_fixed(self.atom(id))? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn atom_chain_is_fixed(&self, atom: &Atom) -> Result<bool> {
        let mandatory = atom.knots.iter().filter(|knot| knot.mandatory());
        for (a, b) in mandatory.clone().zip(mandatory.skip(1)) {
            if !fixed_link(self.grid, atom.carrier, atom.interval.each_ref(), [
                a.site, b.site,
            ])? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Establish persistence only for exact nodes questioned by the completed
    /// loss proof. Existing incidence supplies both original roots at a
    /// generated crossing; a collapsed or retiring root cannot contribute.
    fn surviving_ports(
        &self,
        source: &ExactSourceInventory,
        full: &ExactPartition<'_>,
        atoms: impl Iterator<Item = usize>,
    ) -> std::collections::BTreeSet<u32> {
        use crate::geometry::segments::contact::{Contact, segment_contact_exact};
        let mut pending = atoms
            .flat_map(|id| {
                let span = full.span_at(id);
                [span.start, span.end].map(|node| (node.0, None))
            })
            .collect::<std::collections::BTreeMap<u32, Option<usize>>>();
        let mut retained = std::collections::BTreeSet::new();
        for node in &full.point_nodes {
            if pending.remove(&node.0).is_some() {
                retained.insert(node.0);
            }
        }
        for (id, span) in full.spans.iter().enumerate() {
            for node in [span.start, span.end] {
                let Some(first) = pending.get_mut(&node.0) else {
                    continue;
                };
                let key = full.stored_key(node.0 as usize);
                for &(root, _) in full.owners(id) {
                    let root = root as usize;
                    if source.source_ring_at(root).is_some()
                        || matches!(LineWord::at(&self.words, root), LineWord::Dropped)
                    {
                        continue;
                    }
                    let carrier = *source.source_segment_at(root);
                    let endpoint = key.is_some_and(|key| {
                        [carrier.start, carrier.end]
                            .into_iter()
                            .any(|xy| PointKey::new(xy) == key)
                    });
                    // Both roots are incident to this very exact node. A
                    // proper crossing is unique, and overlaps alone cannot
                    // preserve a cut. One reference root suffices: if all
                    // incident interiors are collinear with it, none cross.
                    let crossing = first.is_some_and(|other| {
                        other != root
                            && segment_contact_exact(*source.source_segment_at(other), carrier)
                                == Contact::Cross
                    });
                    if endpoint || crossing {
                        retained.insert(node.0);
                        pending.remove(&node.0);
                        break;
                    }
                    first.get_or_insert(root);
                }
            }
            if pending.is_empty() {
                break;
            }
        }
        retained
    }

    /// Locate the same directed root interval in the filtered source word.
    /// Matching a live bracket alone proves the current profile. If checking
    /// persistence across omission, both ends also need independent authority.
    fn live_retirement_atom(
        &self,
        source: &ExactSourceInventory,
        full: &ExactPartition<'_>,
        piece: &SourcePiece,
        id: usize,
        ports: Option<&std::collections::BTreeSet<u32>>,
    ) -> Result<Option<&Atom>> {
        let span = full.span_at(id);
        let nodes = [span.start, span.end];
        let keys = nodes.map(|node| full.stored_key(node.0 as usize));
        for &(root, _) in full.owners(id) {
            let root = root as usize;
            if source.polygon_for_edge(root) != Some(piece.polygon) {
                continue;
            }
            let carrier = *source.source_segment_at(root);
            let ends = [carrier.start, carrier.end].map(PointKey::new);
            let mut authorized = true;
            for (node, key) in nodes.into_iter().zip(keys).filter(|_| ports.is_some()) {
                if ports.is_some_and(|ports| ports.contains(&node.0))
                    || key.is_some_and(|key| ends.contains(&key))
                {
                    continue;
                }
                // Do not grant authority to this source port. If an exact
                // root prefix or suffix is confined to its own endpoint
                // literal, that prefix/suffix has zero directed image and
                // the subchain's fixed proof does not depend on the cut.
                let [x, y] = full.rational_xy(node)?;
                let site = self.grid.exact_site([&x, &y])?.0;
                if self.grid.stored_site(carrier.start)? != site
                    && self.grid.stored_site(carrier.end)? != site
                {
                    authorized = false;
                    break;
                }
            }
            if !authorized {
                continue;
            }
            let LineWord::Spans(uses) = LineWord::at(&self.words, root) else {
                continue;
            };
            // `RootSpanUse::atom_clocks` is in original-root clocks at these exact
            // source span endpoints, not representative inverse-cell clocks.
            let interval = [
                along(carrier, full, span.start)?,
                along(carrier, full, span.end)?,
            ];
            let limits = ordered(&interval)?;
            for use_ in uses {
                if use_.root_limits() == limits {
                    return Ok(Some(self.atom(use_.atom)));
                }
            }
        }
        Ok(None)
    }

    /// Both exact endpoints persist independently of a different polygon.
    fn piece_owns_span_ends(
        &self,
        source: &ExactSourceInventory,
        full: &ExactPartition<'_>,
        piece: &SourcePiece,
        atom: usize,
    ) -> bool {
        let span = full.span_at(atom);
        [span.start, span.end].into_iter().all(|node| {
            let Some(key) = full.stored_key(node.0 as usize) else {
                return false;
            };
            full.owners(atom).iter().any(|&(root, _)| {
                let root = root as usize;
                source.polygon_for_edge(root) == Some(piece.polygon)
                    && [
                        source.source_segment_at(root).start,
                        source.source_segment_at(root).end,
                    ]
                    .into_iter()
                    .any(|xy| PointKey::new(xy) == key)
            })
        })
    }

    /// Removing unowned foreign knots cannot change this directed chain:
    /// each skipped knot lies on the fixed chord between independently
    /// anchored destinations, in the existing monotone source order.
    /// An optional authored set belongs to the original member being restored,
    /// never another polygon. Exact span endpoints are still checked separately.
    fn piece_chain_stable_on_points(
        &self,
        source: &ExactSourceInventory,
        full: &ExactPartition<'_>,
        piece: &SourcePiece,
        cleaned: bool,
        ports: &std::collections::BTreeSet<u32>,
        authored: Option<&std::collections::BTreeSet<PointKey>>,
    ) -> Result<bool> {
        for &(id, _) in &piece.boundary {
            let atom = if cleaned {
                let Some(atom) = self.live_retirement_atom(source, full, piece, id, Some(ports))?
                else {
                    return Ok(false);
                };
                atom
            } else {
                self.atom(id)
            };
            if !cleaned
                && source.polygon_count() > 1
                && !self.piece_owns_span_ends(source, full, piece, id)
            {
                return Ok(false);
            }
            let Some((anchor, mut tail)) = atom.knots.split_first() else {
                continue;
            };
            let mut start = anchor.site;
            let owns = |knot: &Knot| match knot.source {
                KnotSource::Original(_) => true,
                KnotSource::ForeignMark => {
                    self.points.contains(&knot.site)
                        || authored.is_some_and(|own| own.contains(&PointKey::new(knot.site)))
                },
                KnotSource::Recovery | KnotSource::PairedRecovery(_) => false,
            };
            while let Some(index) = tail.iter().position(owns) {
                let (skipped, [knot, rest @ ..]) = tail.split_at(index) else {
                    unreachable!("the next owned knot is in the same tail");
                };
                if !fixed_link(self.grid, atom.carrier, atom.interval.each_ref(), [
                    start, knot.site,
                ])? || skipped
                    .iter()
                    .any(|middle| !grid_collinear(start, knot.site, middle.site))
                {
                    return Ok(false);
                }
                start = knot.site;
                tail = rest;
            }
        }
        Ok(true)
    }

    fn forces_link(&self, index: usize, link: Segment, clocks: &[ExactRational]) -> Result<bool> {
        let atom = self.atom(index);
        debug_assert_eq!(atom.knots.len(), clocks.len());
        let mut matching = atom
            .knots
            .array_windows::<2>()
            .zip(clocks.array_windows::<2>())
            .filter(|([a, b], _)| {
                (a.site == link.start && b.site == link.end)
                    || (a.site == link.end && b.site == link.start)
            });
        let Some(([a, b], [first, last])) = matching.next() else {
            return Ok(false);
        };
        // A private recovery cannot license an accidental overlap. A paired
        // visit binds the contact but still needs this occurrence's proof.
        if matching.next().is_some()
            || matches!(a.source, KnotSource::Recovery)
            || matches!(b.source, KnotSource::Recovery)
        {
            return Ok(false);
        }
        let lo = transport(&atom.interval, first)?;
        let hi = transport(&atom.interval, last)?;
        self.grid
            .forces_link(atom.carrier, [&lo, &hi], [a.site, b.site])
    }

    /// Two arms of one rim retrace an unbacked chord. If there is exactly
    /// one intermediate literal across both arms, every resolution in this
    /// inventory must use it. When it lies inside an axial link at the
    /// original crossing, that link cannot move aside. Try the two visits
    /// together, without promoting either to a mandatory mark.
    fn forced_tip_detour(
        &self,
        source: &ExactSourceInventory,
        work: &[Nomination],
    ) -> Result<Option<[(Placement, Knot); 2]>> {
        if self.cleaned_ancestry().is_some() {
            return Ok(None);
        }
        // A line or a neighboring rim can carry the same arm. Each
        // occurrence contributes field votes, not another choice of route.
        let mut atoms = work.iter().map(|item| item.occurrence.link.atom);
        let Some(left) = atoms.next() else {
            return Ok(None);
        };
        let Some(right) = atoms.find(|&id| id != left) else {
            return Ok(None);
        };
        if atoms.any(|id| id != left && id != right) {
            return Ok(None);
        }
        let rings = |atom| {
            work.iter().filter_map(move |item| {
                let occurrence = &item.occurrence;
                if occurrence.link.atom != atom {
                    return None;
                }
                source.source_ring_at(occurrence.root)
            })
        };
        let owners = rings(left).collect::<std::collections::BTreeSet<_>>();
        if !rings(right).any(|ring| owners.contains(&ring)) {
            return Ok(None);
        }
        if self.atom(left).knots.len() != 2 || self.atom(right).knots.len() != 2 {
            return Ok(None);
        }
        let mut left = LinkCursor::new(self, left, 0)?;
        let mut right = LinkCursor::new(self, right, 0)?;
        let (mut arm, fixed, mut knot) = match (left.advance(self)?, right.advance(self)?) {
            (Some(knot), None) => (left, right.atom, knot),
            (None, Some(knot)) => (right, left.atom, knot),
            _ => return Ok(None),
        };
        if arm.advance(self)?.is_some() {
            return Ok(None);
        }
        knot.source = KnotSource::PairedRecovery(arm.atom);
        // Both whole atoms have original endpoints. Require an exact common
        // tip and bind the other end of the moving arm to the wall.
        let fixed_ends = self.atom(fixed).ends().map(|end| end.source);
        let [a, b] = self.atom(arm.atom).ends().map(|end| end.source);
        let crossing = match (fixed_ends.contains(&a), fixed_ends.contains(&b)) {
            (true, false) => b,
            (false, true) => a,
            _ => return Ok(None),
        };
        let mut wall = None;
        for (atom, route) in self.atoms.iter().enumerate() {
            let [start, end] = route.ends();
            if start.source != crossing && end.source != crossing {
                continue;
            }
            let offset = route.endpoint_link_offset(start.source == crossing);
            let [a, b] = route.link(offset);
            if LiteralAxis::common(a.site, b.site).is_none()
                || knot.site == a.site
                || knot.site == b.site
                || !contact::point_on_segment(knot.site, a.site, b.site)
            {
                continue;
            }
            // The current link may start or end at a previous trial
            // station. Only its original marked span can force a wall.
            let from_start = start.source == crossing;
            let mut marks = route.knots.iter().filter(|knot| knot.mandatory());
            let ends = if from_start {
                [marks.next(), marks.next()]
            } else {
                [marks.next_back(), marks.next_back()]
            };
            let [Some(first), Some(last)] = ends else {
                unreachable!("both original atom endpoints are mandatory");
            };
            if LiteralAxis::common(first.site, last.site).is_none() || wall.is_some() {
                return Ok(None);
            }
            let Some(walls) =
                self.grid
                    .literal_interval(route.carrier, ordered(&route.interval)?, knot.site)?
            else {
                return Ok(None);
            };
            let station = Knot {
                site: knot.site,
                clock: KnotClock::from_carrier(&route.interval, walls)?,
                source: knot.source,
            };
            wall = Some((
                Placement {
                    atom,
                    index: offset.wrapping_add(1),
                },
                station,
            ));
        }
        let turn = Placement {
            atom: arm.atom,
            index: arm.after,
        };
        Ok(wall.map(|other| [(turn, knot), other]))
    }

    /// A local capacity negative for an initial unbacked run. Count only
    /// distinct original atoms whose first destinations are exclusive; a
    /// potentially backed overlap is not subject to this count.
    fn departure_shortage(
        &self,
        source: &ExactSourceInventory,
        work: &[Nomination],
    ) -> Result<Option<(std::collections::BTreeSet<usize>, bool)>> {
        use std::collections::{BTreeMap, BTreeSet};

        if work.len() < 3 {
            return Ok(None);
        }
        let mut contenders = BTreeMap::new();
        for item in work {
            let link = item.occurrence.link;
            contenders.insert(link.atom, link.offset);
        }
        if contenders.len() < 3 {
            return Ok(None);
        }
        let mut ring_uses = BTreeMap::<usize, bool>::new();
        let mut shadows = BTreeSet::new();
        for (word, ring) in self.words.iter().zip(&source.source_rings) {
            let LineWord::Spans(uses) = word else {
                continue;
            };
            for use_ in uses {
                if ring.is_some() {
                    ring_uses
                        .entry(use_.atom)
                        .and_modify(|unique| *unique = false)
                        .or_insert(true);
                } else {
                    let [a, b] = self.atom(use_.atom).ends().map(|knot| knot.site);
                    if a != b && LiteralAxis::common(a, b).is_some() {
                        shadows.insert(use_.atom);
                    }
                }
            }
        }
        let (&seed, &offset) = contenders.first_key_value().expect("nonempty contenders");
        for knot in self.atom(seed).link(offset) {
            let KnotSource::Original(_) = knot.source else {
                continue;
            };
            let start = knot.site;
            let mut destinations = BTreeSet::new();
            let mut count = 0_usize;
            for (&id, &offset) in &contenders {
                let atom = self.atom(id);
                // Authored source endpoints at one lattice site share the
                // native Mark identity even when their exact nodes differ.
                let Some(from_start) = atom.original_departure(offset, start) else {
                    continue;
                };
                let mut cursor = LinkCursor::at_endpoint(self, id, from_start)?;
                // With no intermediate literal the endpoint link might be
                // independently backed. Leave that contender unconstrained.
                let Some(mut next) = cursor.advance(self)? else {
                    continue;
                };
                if self.grid.synchronizes_axes(atom.carrier) {
                    continue;
                }
                let mut complete = false;
                let mut off_chord = false;
                let mut available = Vec::new();
                // Recognition only: a larger fan vocabulary continues in
                // the unchanged word search. No product work limit.
                for _ in 0..contenders.len() {
                    let blocked = shadows.iter().any(|&shadow| {
                        if shadow == id {
                            return false;
                        }
                        let [first, last] = self.atom(shadow).ends();
                        contact::point_on_segment(next.site, first.site, last.site)
                    });
                    off_chord |= !grid_collinear(start, cursor.end, next.site);
                    if !blocked {
                        available.push(PointKey::new(next.site));
                    }
                    if let Some(knot) = cursor.advance(self)? {
                        next = knot;
                    } else {
                        complete = true;
                        break;
                    }
                }
                if !complete {
                    count = 0;
                    break;
                }
                // Only an intervening off-chord literal rules out forced
                // overlap. Its entire preimage is between the endpoint
                // clocks, so no clock choice can bypass the obstruction.
                if !off_chord {
                    continue;
                }
                debug_assert_ne!(cursor.end, start);
                destinations.extend(available);
                destinations.insert(PointKey::new(cursor.end));
                count = count.wrapping_add(1);
                if destinations.len() >= contenders.len() {
                    break;
                }
            }
            if count > destinations.len() {
                // One live ring and no alternate polygon inventory. Prove
                // that its winding cannot disappear in any word before
                // excluding the operation, not just this admitted profile.
                let fixed = self.active_rings == [true]
                    && self.cleaned_ancestry().is_none()
                    && work
                        .iter()
                        .all(|item| source.source_ring_at(item.occurrence.root).is_some())
                    && self.has_private_ring_germ(&ring_uses, |_| true)?;
                return Ok(Some((contenders.into_keys().collect(), fixed)));
            }
        }
        Ok(None)
    }

    /// At an isolated two-use literal, a persistent axial germ and a
    /// necessarily off-axis germ cannot cancel. Other original atoms are
    /// excluded by their monotone endpoint boxes, so the ring has nonzero
    /// directed current under every admissible word.
    fn has_private_ring_germ(
        &self,
        uses: &std::collections::BTreeMap<usize, bool>,
        eligible: impl Fn(usize) -> bool,
    ) -> Result<bool> {
        let ends = |id: usize| self.atom(id).ends().map(|knot| knot.site);
        for (&axis_id, &unique) in uses {
            if !unique || !eligible(axis_id) {
                continue;
            }
            let [a, b] = ends(axis_id);
            if a == b {
                continue;
            }
            let Some(axis) = LiteralAxis::common(a, b) else {
                continue;
            };
            for site in [a, b] {
                let mut other = None;
                for (&id, &unique) in uses {
                    if id == axis_id {
                        continue;
                    }
                    let [lo, hi] = ends(id);
                    if !(lo.x.min(hi.x)..=lo.x.max(hi.x)).contains(&site.x)
                        || !(lo.y.min(hi.y)..=lo.y.max(hi.y)).contains(&site.y)
                    {
                        continue;
                    }
                    if !unique || other.is_some() || lo == hi || (site != lo && site != hi) {
                        other = None;
                        break;
                    }
                    other = Some((id, site == lo));
                }
                let Some((id, from_start)) = other else {
                    continue;
                };
                let mut cursor = LinkCursor::at_endpoint(self, id, from_start)?;
                if cursor.end != site
                    && !axis.contains(cursor.advance(self)?.map_or(cursor.end, |k| k.site))
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// A pre-mark withdrawal whose entire original shell is confined to
    /// one literal. A trial omission alone does not supply this receipt.
    fn premark_confined_owner(&self, source: &ExactSourceInventory, polygon: usize) -> bool {
        let PiecePhase::Cleaned(_, Some(original)) = &self.phase else {
            return false;
        };
        original.rims.as_ref().is_some_and(|rims| {
            ancestry::premark_confined_owner(source, &self.active_rings, &rims.evidence, polygon)
        })
    }

    /// Every original polygon has a fixed private germ on its live shell,
    /// even if another polygon is hypothetically omitted. An unsplit whole
    /// root uses only its own authored endpoint box; neither subdivision
    /// clocks nor another member's marks can authorize this profile.
    fn fixed_shell_profile(&self, source: &ExactSourceInventory) -> Result<bool> {
        use std::collections::BTreeMap;
        let mut shells = vec![BTreeMap::new(); source.polygon_count()];
        for (polygon, rings) in source.polygon_ring_ranges.iter().enumerate() {
            if self.premark_confined_owner(source, polygon) {
                continue;
            }
            let [true, holes @ ..] = member_ring_roles(&self.active_rings, rings) else {
                return Ok(false);
            };
            if holes.iter().any(|&active| active) {
                return Ok(false);
            }
        }
        for (word, ring) in self.words.iter().zip(&source.source_rings) {
            let Some(ring) = ring.map(|id| id as usize) else {
                continue;
            };
            let polygon = source.polygon_for_ring(ring) as usize;
            if ring != source.polygon_rings_at(polygon).start
                || self.premark_confined_owner(source, polygon)
            {
                continue;
            }
            let LineWord::Spans(uses) = word else {
                return Ok(false);
            };
            let [use_] = uses.as_slice() else {
                return Ok(false);
            };
            let [lo, hi] = use_.root_limits();
            if !lo.is_zero() || !hi.is_one() {
                return Ok(false);
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "each ring's original polygon names this shell census"
            )]
            let shell = &mut shells[polygon];
            shell
                .entry(use_.atom)
                .and_modify(|unique| *unique = false)
                .or_insert(true);
        }
        let mut live = false;
        let mut pieces = self.piece_groups();
        for (polygon, uses) in shells.iter().enumerate() {
            let (ids, _) = pieces.take(polygon);
            if self.premark_confined_owner(source, polygon) {
                continue;
            }
            live = true;
            if ids.is_empty() || !self.has_private_ring_germ(uses, |_| true)? {
                return Ok(false);
            }
        }
        Ok(live)
    }

    /// Remove independently zero whole owners implicated in native rejection.
    /// The footprint selects work only. Neither contact failure nor omitted
    /// labels in a trial can authorize retirement.
    fn readmit_zero_suppliers(
        &self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        rejected: &std::collections::BTreeSet<usize>,
    ) -> Result<Option<Shape>> {
        use std::collections::BTreeSet;
        if rejected.is_empty() || matches!(self.phase, PiecePhase::Readmitted(..)) {
            return Ok(None);
        }
        let Some(original) = self.phase.original() else {
            return Ok(None);
        };
        let affected_marks = rejected
            .iter()
            .flat_map(|&atom| &self.atom(atom).knots)
            .filter(|knot| matches!(knot.source, KnotSource::ForeignMark))
            .map(|knot| PointKey::new(knot.site))
            .collect::<BTreeSet<_>>();
        let direct = self
            .words
            .iter()
            .zip(&source.source_rings)
            .filter_map(|(word, &ring)| {
                let ring = ring?;
                let LineWord::Spans(uses) = word else {
                    return None;
                };
                uses.iter()
                    .any(|use_| rejected.contains(&use_.atom))
                    .then_some(source.polygon_for_ring(ring as usize) as usize)
            })
            .collect::<BTreeSet<_>>();
        let mut members = Vec::new();
        let mut absent = Vec::new();
        let mut labels = self.piece_groups();
        for (polygon, rings) in source.polygon_ring_ranges.iter().enumerate() {
            let (ids, group) = labels.take(polygon);
            if self.premark_confined_owner(source, polygon) {
                absent.extend(ids);
                continue;
            }
            if ids.is_empty()
                || rings.is_empty()
                || !self.zero_supplier_roles(rings, original)
                || (!direct.contains(&polygon) && affected_marks.is_empty())
            {
                continue;
            }
            let wholly_live = member_ring_roles(&self.active_rings, rings)
                .iter()
                .all(|&live| live);
            let marks = if wholly_live {
                self.authored_mark_sites(source, polygon)?
            } else {
                use crate::geometry::Coordinates as _;
                source
                    .source_catalog
                    .polygon_paths(polygon)
                    .iter()
                    .zip(rings.clone())
                    .filter(|(_, ring)| ring_is_live(&self.active_rings, *ring))
                    .flat_map(|(path, _)| path.coordinates.iter_coords())
                    .map(|point| self.grid.stored_site(point.xy()).map(PointKey::new))
                    .collect::<Result<_>>()?
            };
            if !direct.contains(&polygon) && marks.is_disjoint(&affected_marks) {
                continue;
            }
            let mut zero = true;
            for (id, piece) in ids.clone().zip(group) {
                let excluded = if wholly_live {
                    original.excludes_label(source, self.grid, id, piece, &marks)?
                } else {
                    original.fixed_original_label(source, self.grid, piece, &marks, |ring| {
                        ring_is_live(&self.active_rings, ring)
                    })?
                };
                if !excluded {
                    zero = false;
                    break;
                }
            }
            if zero {
                members.push(polygon);
                absent.extend(ids);
            }
        }
        if members.is_empty() {
            return Ok(None);
        }
        Ok(self
            .readmit_native(
                source,
                operation,
                axes,
                &members,
                ReadmissionObligations::SeededMaskTrial { absent },
                |trials| self.readmit_pair_trials(source, operation, axes, &members, &trials),
            )?
            .ok())
    }

    /// Upgrade a finite native-word negative only when no original member
    /// can leave this inventory and remove its compulsory marks. A reduced
    /// trial, even if exhausted, cannot establish the original scope.
    fn original_inventory_closed(&self, source: &ExactSourceInventory) -> Result<bool> {
        if matches!(self.phase, PiecePhase::Readmitted(..)) {
            return Ok(false);
        }
        // Initial roles are frozen by pre-mark source proofs. With no live
        // polygon left, only independently admitted lines/points can vote.
        if !self.active_rings.iter().any(|&ring| ring) {
            return Ok(true);
        }
        self.fixed_shell_profile(source)
    }

    /// Collect covered source obligations only on the finite fallback.
    fn confined_ports(&self, source: &ExactSourceInventory) -> Result<Vec<ancestry::ConfinedPort>> {
        use std::collections::{BTreeMap, BTreeSet};
        let PiecePhase::Cleaned(ancestry, Some(original)) = &self.phase else {
            return Ok(Vec::new());
        };
        let Some(rims) = &original.rims else {
            return Ok(Vec::new());
        };
        if source.polygon_count() != 1 && !self.fixed_shell_profile(source)? {
            return Ok(Vec::new());
        }
        let mut ports = Vec::new();
        let mut pieces = self.piece_groups();
        for (polygon, rings) in source.polygon_ring_ranges.iter().enumerate() {
            let (_, group) = pieces.take(polygon);
            if member_ring_roles(&self.active_rings, rings) != [true, false] {
                continue;
            }
            let shell = rings.start;
            let rim = shell.wrapping_add(1);
            if !rims.evidence.confined(rim) || rims.evidence.hole(rim) != FixedHole::Retained {
                continue;
            }
            let [left, right] = group else {
                continue;
            };
            let mut ring_uses = BTreeMap::new();
            for (root, word) in self.words.iter().enumerate() {
                if source.source_ring_at(root) != Some(shell as u32) {
                    continue;
                }
                if let LineWord::Spans(uses) = word {
                    for use_ in uses {
                        ring_uses
                            .entry(use_.atom)
                            .and_modify(|unique| *unique = false)
                            .or_insert(true);
                    }
                }
            }
            let drawing = original.drawing()?;
            let port = ancestry.required_confined_port(
                source,
                &original.full,
                drawing,
                [left, right],
                shell as u32,
                rim as u32,
                &self.words,
                |root| {
                    source
                        .polygon_for_edge(root)
                        .is_some_and(|polygon| self.premark_confined_owner(source, polygon))
                },
                |piece| {
                    let mut eligible = BTreeSet::new();
                    for &(atom, _) in &piece.boundary {
                        let [(root, _)] = original.full.owners(atom) else {
                            continue;
                        };
                        let root = *root as usize;
                        if source.source_ring_at(root) != Some(shell as u32) {
                            continue;
                        }
                        let span = original.full.span_at(atom);
                        let edge = *source.source_segment_at(root);
                        let interval = [
                            along(edge, &original.full, span.start)?,
                            along(edge, &original.full, span.end)?,
                        ];
                        let LineWord::Spans(uses) = LineWord::at(&self.words, root) else {
                            continue;
                        };
                        let limits = ordered(&interval)?;
                        for use_ in uses {
                            if limits == use_.root_limits() {
                                eligible.insert(use_.atom);
                            }
                        }
                    }
                    self.has_private_ring_germ(&ring_uses, |atom| eligible.contains(&atom))
                },
            )?;
            if let Some(port) = port {
                ports.push(port);
            }
        }
        Ok(ports)
    }

    /// A closed overapproximation of the support at each original cut, over
    /// every admissible clock in this word. Inconclusive crosses/overlaps are
    /// left to ordinary exact drawing review, never used as a negative.
    fn separates_confined_port(&self, port: &ancestry::ConfinedPort) -> Result<bool> {
        use crate::geometry::segments::contact::{Contact, segment_contact_exact};
        let clip = |(root, clock): &(usize, ExactRational)| -> Result<Vec<Segment>> {
            let mut support = Vec::new();
            let LineWord::Spans(uses) = LineWord::at(&self.words, *root) else {
                return Ok(support);
            };
            for use_ in uses {
                let [lo, hi] = use_.root_limits();
                if lo.try_cmp(clock)?.is_gt() || hi.try_cmp(clock)?.is_lt() {
                    continue;
                }
                let t = use_.atom_fraction(clock)?;
                for [a, b] in self.atom(use_.atom).knots.array_windows::<2>() {
                    if !a.clock.start().try_cmp(&t)?.is_gt()
                        && !b.clock.last().0.try_cmp(&t)?.is_lt()
                    {
                        support.push(Segment {
                            start: a.site,
                            end: b.site,
                        });
                    }
                }
            }
            Ok(support)
        };
        let left = clip(&port.clips[0])?;
        let right = clip(&port.clips[1])?;
        // No receipt for missing/reduced root incidence.
        if left.is_empty() || right.is_empty() {
            return Ok(false);
        }
        for a in left {
            for &b in &right {
                // Degenerate links are not covered by the segment predicate.
                if a.start == a.end || b.start == b.end {
                    return Ok(false);
                }
                match segment_contact_exact(a, b) {
                    Contact::Disjoint => {},
                    Contact::Touch(at) => {
                        let point = at.point(a, b);
                        let point = [point.x, point.y].map(ExactRational::from_f64);
                        if self.grid.proof_cell_contains(port.site, &point)? {
                            return Ok(false);
                        }
                    },
                    Contact::Cross | Contact::Collinear => return Ok(false),
                }
            }
        }
        Ok(true)
    }

    /// Search insertions forced by actual cuts. A conforming extension of a
    /// fixed cut must move that link. A paired cut admits moving either
    /// link; a station needn't clear the cut all by itself. Undo precisely the
    /// applied edit on return to a sibling drawing.
    ///
    /// Unfinished overlap or attachment names optional work. Its descendants
    /// may certify a drawing, but exhausting them cannot prove absence or
    /// validate a lossy sibling while relevant authority is still missing.
    fn reconsider(
        &mut self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        conflict: DrawingConflict,
        refine: &mut impl FnMut(PairTrials) -> Result<Option<Shape>>,
    ) -> Candidate<Shape> {
        let mut authority_missing = false;
        let mut stack = Vec::new();
        let mut placed: Vec<Placement> = Vec::new();
        let mut trial = Some(conflict);
        loop {
            let mut paired = None;
            if let Some(conflict) = trial.take() {
                authority_missing |= conflict.needs_authority();
                if let DrawingConflict::UnbackedRun(work) = &conflict {
                    paired = self.forced_tip_detour(source, work)?;
                }
                if let Some(next) = self.decision(conflict, placed.len())? {
                    stack.push(next);
                }
            }
            if let Some(pair) = paired {
                // The two visits have independent clocks but form one edit.
                for (placement, knot) in pair {
                    placement.apply(self, knot);
                    placed.push(placement);
                }
            } else {
                // Restore the exact word that issued the cursors, including
                // when a child had no decisions or edited the same wall.
                let keep = stack.last().map_or(0, |decision| decision.restore_len);
                for placement in placed.drain(keep..).rev() {
                    placement.undo(self);
                }
                let Some(decision) = stack.last_mut() else {
                    break;
                };
                let Some((placement, knot)) = decision.advance(self)? else {
                    stack.pop();
                    continue;
                };
                placement.apply(self, knot);
                placed.push(placement);
            }
            match self.draw(source, operation, axes)? {
                Ok(shape) => return Ok(Ok(shape)),
                Err(DrawingConflict::PairedLossProfiles(trials)) => {
                    if let Some(shape) = refine(trials)? {
                        return Ok(Ok(shape));
                    }
                    trial = Some(DrawingConflict::Uncertified);
                },
                Err(conflict) => trial = Some(conflict),
            }
        }
        if authority_missing {
            return Ok(Err(Unresolved::Authority));
        }
        Ok(Err(Unresolved::Recourse))
    }

    fn interval_key(&self, id: usize, index: usize) -> Result<[ExactRational; 4]> {
        let atom = self.atom(id);
        let xy = |fraction: &ExactRational| -> Result<[ExactRational; 2]> {
            let t = transport(&atom.interval, fraction)?;
            let axis = |a, b| {
                let a = ExactRational::from_f64(a);
                a.try_add(
                    &ExactRational::from_f64(b)
                        .try_subtract(&a)?
                        .try_product(&t)?,
                )
            };
            Ok([
                axis(atom.carrier.start.x, atom.carrier.end.x)?,
                axis(atom.carrier.start.y, atom.carrier.end.y)?,
            ])
        };
        let [a, b] = atom.link(index);
        let [x, y] = xy(&a.clock.centre()?)?;
        let [u, v] = xy(&b.clock.centre()?)?;
        if x.try_cmp(&u)?.then(y.try_cmp(&v)?).is_gt() {
            Ok([u, v, x, y])
        } else {
            Ok([x, y, u, v])
        }
    }

    /// Convert an exact authored occurrence clock into a normal optional visit.
    /// It has the same accountability as cursor-generated visits, never a mark.
    fn nominated_knot(&self, nomination: &Nomination) -> Result<Option<(Placement, Knot)>> {
        let Some(clock) = &nomination.clock else {
            return Ok(None);
        };
        let use_ = &nomination.occurrence;
        let [lo, hi] = &use_.bracket;
        if !lo.try_cmp(clock)?.is_lt() || !clock.try_cmp(hi)?.is_lt() {
            return Ok(None);
        }
        let LineWord::Spans(uses) = LineWord::at(&self.words, use_.root) else {
            return Ok(None);
        };
        let Some(occurrence) = uses.iter().find(|entry| entry.atom == use_.link.atom) else {
            return Ok(None);
        };
        let fraction = occurrence.atom_fraction(clock)?;
        let atom = self.atom(use_.link.atom);
        let [a, b] = atom.link(use_.link.offset);
        let carrier_clock = transport(&atom.interval, &fraction)?;
        let (site, _) = self.grid.source_site(atom.carrier, &carrier_clock, false)?;
        if site == a.site || site == b.site {
            return Ok(None);
        }
        Ok(Some((
            Placement {
                atom: use_.link.atom,
                index: use_.link.offset.wrapping_add(1),
            },
            Knot {
                site,
                clock: KnotClock::from_carrier(
                    &atom.interval,
                    self.grid
                        .literal_interval(atom.carrier, ordered(&atom.interval)?, site)?
                        .expect("authored witness has an inverse interval"),
                )?,
                source: KnotSource::Recovery,
            },
        )))
    }

    fn decision(&self, conflict: DrawingConflict, restore_len: usize) -> Result<Option<Decision>> {
        let mut participants = Vec::new();
        let mut nominations = Vec::new();
        match conflict {
            DrawingConflict::ContactCut(links) => {
                // Subdividing an axial chord cannot move it off the cut:
                // each coordinate is monotone. A new station at the cut
                // would be private to this atom (Recovery), so it cannot
                // bind a point or another atom there either. Still try
                // every movable participant of a paired cut.
                participants.extend(links.into_iter().filter_map(|link| {
                    let [a, b] = self.atom(link.atom).link(link.offset);
                    LiteralAxis::common(a.site, b.site)
                        .is_none()
                        .then_some((link.atom, link.offset))
                }));
            },
            DrawingConflict::Unfinished(unfinished)
            | DrawingConflict::UnbackedRun(unfinished)
            | DrawingConflict::LayoutLoss {
                nominations: unfinished,
                ..
            } => {
                for item in unfinished {
                    let link = item.occurrence.link;
                    participants.push((link.atom, link.offset));
                    if let Some((placement, knot)) = self.nominated_knot(&item)? {
                        nominations.push((
                            self.interval_key(link.atom, link.offset)?,
                            placement,
                            knot,
                        ));
                    }
                }
            },
            DrawingConflict::AreaLoss(loss) => {
                let mut relevant = vec![
                    !loss.zero_windings_only
                        || self.cleaned_ancestry().is_some();
                    self.atoms.len()
                ];
                if loss.zero_windings_only && self.cleaned_ancestry().is_none() {
                    for id in loss.missing {
                        for &(atom, _) in &self.piece(id).boundary {
                            #[expect(
                                clippy::indexing_slicing,
                                reason = "each piece boundary atom was issued by the corresponding active drawing"
                            )]
                            let selected = &mut relevant[atom];
                            *selected = true;
                        }
                    }
                }
                for (atom, (route, selected)) in self.atoms.iter().zip(relevant).enumerate() {
                    if !selected {
                        continue;
                    }
                    // Monotone axis images confine all subdivisions of an axial
                    // chord to the same directed support. They cannot change any
                    // occupied winding.
                    participants.extend(route.knots.array_windows::<2>().enumerate().filter_map(
                        |(i, [a, b])| {
                            LiteralAxis::common(a.site, b.site)
                                .is_none()
                                .then_some((atom, i))
                        },
                    ));
                }
            },
            DrawingConflict::WithdrawPolygons(_)
            | DrawingConflict::Pinches(_)
            | DrawingConflict::PairedLossProfiles(_)
            | DrawingConflict::Uncertified
            | DrawingConflict::OpposedFan
            | DrawingConflict::OpposedInterval
            | DrawingConflict::UnboundContact
            | DrawingConflict::UnsupportedContact => return Ok(None),
        }
        participants.sort_unstable();
        participants.dedup();
        ordering::try_sort_by(&mut nominations, |(a, pa, ka), (b, pb, kb)| {
            for (x, y) in a.iter().zip(b) {
                let order = x.try_cmp(y)?;
                if !order.is_eq() {
                    return Ok(order);
                }
            }
            if pa.atom == pb.atom {
                return ka.clock.compare_start(&kb.clock);
            }
            Ok(std::cmp::Ordering::Equal)
        })?;
        Ok(Some(Decision {
            links: self.ranked_links(&participants)?.into_iter(),
            current: None,
            restore_len,
            nominated: nominations
                .into_iter()
                .map(|(_, p, k)| (p, k))
                .collect::<Vec<_>>()
                .into_iter(),
        }))
    }

    /// Rank competing departures by the original interval, not storage order.
    fn ranked_links(&self, participants: &[(usize, usize)]) -> Result<Vec<LinkCursor>> {
        let mut links = Vec::new();
        let mut ranked = participants
            .iter()
            .map(|&(atom, i)| {
                let interval = self.interval_key(atom, i)?;
                Ok((interval, atom, i))
            })
            .collect::<Result<Vec<_>>>()?;
        ordering::try_sort_by(&mut ranked, |(a, ..), (b, ..)| {
            for (x, y) in a.iter().zip(b) {
                let order = x.try_cmp(y)?;
                if !order.is_eq() {
                    return Ok(order);
                }
            }
            Ok(std::cmp::Ordering::Equal)
        })?;
        for (_, atom, i) in ranked {
            links.push(LinkCursor::new(self, atom, i)?);
        }
        Ok(links)
    }
}

/// Internal operation on an original Cartesian operand set, before any Boolean
/// selection. Unresolved is not an incompatibility, work limit, or Empty.
#[cfg(test)]
fn overlay(
    operands: &[&Shape],
    grid: PlanarGrid,
    operation: OverlayOp,
    axes: CoordinateAxes,
) -> Candidate<Shape> {
    let source = ExactSourceInventory::from_shapes(operands)?;
    overlay_inventory(&source, grid, operation, axes)
}

/// Offer standalone Cartesian cleanup the original marked drawing. Separate
/// disjoint pinches in parallel: try the first literal from either end of
/// either link, in the same ranked order at every pinch. Each of at most
/// four complete proposals must satisfy the original face and contact proofs;
/// never enumerate intervening cells or combinations of local choices.
pub(in crate::geometry) fn snap_polygon(source: &Shape, grid: PlanarGrid) -> Result<Option<Shape>> {
    use std::collections::BTreeSet;

    let source = ExactSourceInventory::from_shapes(&[source])?;
    let Ok(mut plan) = Plan::build(&source, grid, OverlayOp::Union)? else {
        return Ok(None);
    };
    // Standalone cleanup has no mandate to reconsider withdrawn ring roles.
    if plan.active_rings.contains(&false) {
        return Ok(None);
    }
    let draw = |plan: &Plan<'_>| {
        let mut word = ClockWord::new(&plan.atoms, &plan.critical)?;
        let Some(clocks) = word.advance()? else {
            return Ok(Err(DrawingConflict::Uncertified));
        };
        plan.draw_with_clocks(
            &source,
            OverlayOp::Union,
            CoordinateAxes::XY,
            PieceReview::Standalone,
            clocks,
        )
    };
    let pinches = match draw(&plan)? {
        Ok(shape) => return Ok(Some(shape)),
        Err(DrawingConflict::Pinches(pairs)) => pairs,
        Err(_) => return Ok(None),
    };
    let mut participants = BTreeSet::new();
    let mut trials = [const { Vec::new() }; 4];
    for &pair in &pinches {
        // Two edits on the same atom would invalidate the link offsets.
        if pair.iter().any(|link| !participants.insert(link.atom)) {
            return Ok(None);
        }
        let links = plan.ranked_links(&pair.map(|link| (link.atom, link.offset)))?;
        let departures = links.into_iter().flat_map(|link| {
            let reverse = LinkCursor {
                site: link.end,
                end: link.site,
                forward: !link.forward,
                ..link
            };
            [link, reverse]
        });
        for (trial, cursor) in trials.iter_mut().zip(departures) {
            trial.push(cursor);
        }
    }
    for trial in trials {
        let mut applied = Vec::with_capacity(trial.len());
        for mut cursor in trial {
            let Some(knot) = cursor.advance(&plan)? else {
                break;
            };
            let placement = Placement {
                atom: cursor.atom,
                index: cursor.after,
            };
            placement.apply(&mut plan, knot);
            applied.push(placement);
        }
        if applied.len() == pinches.len()
            && let Ok(shape) = draw(&plan)?
        {
            return Ok(Some(shape));
        }
        for placement in applied {
            placement.undo(&mut plan);
        }
    }
    Ok(None)
}

pub(in crate::geometry::overlay) fn overlay_inventory(
    source: &ExactSourceInventory,
    grid: PlanarGrid,
    operation: OverlayOp,
    axes: CoordinateAxes,
) -> Candidate<Shape> {
    let plan = match Plan::build(source, grid, operation)? {
        Ok(plan) => plan,
        Err(incomplete) => return Ok(Err(incomplete)),
    };
    overlay_plan(plan, source, operation, axes, |_| Ok(None))
}

fn overlay_plan(
    mut plan: Plan<'_>,
    source: &ExactSourceInventory,
    operation: OverlayOp,
    axes: CoordinateAxes,
    mut refine: impl FnMut(PairTrials) -> Result<Option<Shape>>,
) -> Candidate<Shape> {
    fn try_profile(
        candidate: std::result::Result<Shape, DrawingConflict>,
        refine: &mut impl FnMut(PairTrials) -> Result<Option<Shape>>,
    ) -> Result<std::result::Result<Shape, DrawingConflict>> {
        Ok(match candidate {
            Err(DrawingConflict::PairedLossProfiles(trials)) => {
                refine(trials)?.ok_or(DrawingConflict::Uncertified)
            },
            other => other,
        })
    }
    match try_profile(plan.draw(source, operation, axes)?, &mut refine)? {
        Ok(shape) => Ok(Ok(shape)),
        Err(conflict) => {
            let early_rejected = if let DrawingConflict::UnbackedRun(work) = &conflict
                && let Some((rejected, fixed)) = plan.departure_shortage(source, work)?
            {
                if fixed || plan.original_inventory_closed(source)? {
                    return Ok(Err(Unresolved::Incompatible));
                }
                if let Some(shape) =
                    plan.readmit_zero_suppliers(source, operation, axes, &rejected)?
                {
                    return Ok(Ok(shape));
                }
                // Later rejected words may nominate a different joint
                // withdrawal, even with fewer suppliers. Skip only a retry
                // of the same footprint.
                Some(rejected)
            } else {
                None
            };
            let tangent = matches!(&conflict, DrawingConflict::Unfinished(_))
                && if let PiecePhase::Cleaned(ancestry, Some(original)) = &mut plan.phase
                    && let Some(layout) = &plan.layout
                {
                    ancestry.confined_tangent_faces(
                        source,
                        original,
                        &layout.pieces,
                        &plan.words,
                        &plan.active_rings,
                    )?
                } else {
                    false
                };
            // Try the exact joined proof on the current word before asking
            // native recourse to insert a station that proof may not need.
            let relative = matches!(&conflict, DrawingConflict::Unfinished(work) if work.iter().any(|item| item.relative_axis));
            if tangent {
                plan.prepare_conserved()?;
                if let Ok(shape) = try_profile(
                    plan.draw_review(source, operation, axes, PieceReview::Conserved)?,
                    &mut refine,
                )? {
                    return Ok(Ok(shape));
                }
                if let Some(ancestry) = plan.phase.ancestry_mut() {
                    ancestry.clear_conserved();
                }
            }
            if relative {
                plan.prepare_conserved()?;
                if let Ok(shape) = try_profile(
                    plan.draw_review(source, operation, axes, PieceReview::Conserved)?,
                    &mut refine,
                )? {
                    return Ok(Ok(shape));
                }
            }
            if let Ok(shape) = plan.reconsider(source, operation, axes, conflict, &mut refine)? {
                Ok(Ok(shape))
            } else {
                let ports = plan.confined_ports(source)?;
                Ok(
                    match plan.finite_words(source, operation, axes, &ports, &mut refine)? {
                        Ok(shape) => Ok(shape),
                        // The source port producer requires the sole indispensable
                        // shell, or separately establishes the fixed live roster.
                        Err(finite_word::InventoryFailure::NoWord(_))
                            if !ports.is_empty() || plan.original_inventory_closed(source)? =>
                        {
                            Err(Unresolved::Incompatible)
                        },
                        Err(finite_word::InventoryFailure::NoWord(rejected)) => {
                            if early_rejected.as_ref() == Some(&rejected) {
                                Err(Unresolved::Authority)
                            } else {
                                plan.readmit_zero_suppliers(source, operation, axes, &rejected)?
                                    .ok_or(Unresolved::Authority)
                            }
                        },
                        Err(finite_word::InventoryFailure::Unfinished) => {
                            Err(Unresolved::Authority)
                        },
                    },
                )
            }
        },
    }
}

#[cfg(test)]
mod tests;
