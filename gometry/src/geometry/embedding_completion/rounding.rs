//! Side-constrained rounding of an admitted straight-line arrangement.
//!
//! Existing vertices map to their nearest binary64 sites. Each shared atom
//! follows a monotone funnel constrained by the original side of nearby
//! vertices; encoded collinear contacts then split its path. Contributor IDs
//! survive coalescing, while face selection and source values stay with callers.
//! The construction follows Milenkovic, Shortest Path Geometric Rounding,
//! Algorithmica 27 (2000), section 4.5.

use std::collections::VecDeque;
use std::ops::Range;

use rstar::primitives::GeomWithData;
use rstar::{AABB, Envelope as _, SelectionFunction};

use crate::collections::csr::{CsrBuilder, CsrRows};
use crate::error::Result;
use crate::geometry::graph::{RayAxis, RayPoints, RayPointsWithWork};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::segments::stored_orientation_sign;
use crate::geometry::{BulkRTree, ExactDyadic, GeometryErrorKind, XY};
use crate::work::Work;

mod cells;
mod sites;
pub(in crate::geometry) use sites::{LiftedChartSites, LongitudeLift};
use sites::{LongitudeLifts, SiteCoordinates};
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(in crate::geometry) use cells::RoundedRegions;
pub(in crate::geometry) use cells::{KnownPlanarCells, PlanarInputCells, RoundedCells};

/// One input atom's directed contribution to an encoded atom.
pub(in crate::geometry) struct RoundedUse {
    /// Ordinal in the admitted original atom iterator.
    pub(in crate::geometry) input: usize,
    /// Original traversal opposes the encoded atom's endpoint order.
    pub(in crate::geometry) reversed: bool,
}

impl RayPoints for RoundedGraph {
    fn rounded(&self, node: u32) -> XY {
        self.coordinates().rounded(node)
    }

    fn compare_axis(&self, left: u32, right: u32, axis: RayAxis) -> Result<std::cmp::Ordering> {
        self.coordinates().compare(left, right, axis)
    }

    fn orientation(&self, a: u32, b: u32, c: u32) -> Result<ExactSign> {
        self.coordinates().orientation(a, b, c)
    }
}

impl RayPointsWithWork for RoundedGraph {
    fn compare_axis_with_work<W: Work>(
        &self,
        a: u32,
        b: u32,
        axis: RayAxis,
        work: &mut W,
    ) -> Result<std::cmp::Ordering> {
        work.charge_into_error(1)?;
        self.compare_axis(a, b, axis)
    }

    fn orientation_with_work<W: Work>(
        &self,
        a: u32,
        b: u32,
        c: u32,
        work: &mut W,
    ) -> Result<ExactSign> {
        work.charge_into_error(1)?;
        self.orientation(a, b, c)
    }
}

/// A unique encoded span, or a collapsed point when its endpoint IDs agree.
pub(in crate::geometry) struct RoundedAtom {
    /// Increasing canonical site IDs; equal IDs denote a point.
    pub(in crate::geometry) ends: [u32; 2],
    /// Contributors in the owning graph's shared use table.
    uses: Range<usize>,
}

/// Directed canonical atom in the reverse map from an original route.
/// A low-bit direction keeps each departure the size of the old use ordinal.
#[derive(Clone, Copy)]
#[repr(transparent)]
struct AtomDeparture(usize);

impl AtomDeparture {
    /// Encode a current atom ordinal; the nonzero-size atom bank bounds it.
    const fn new(atom: usize, reversed: bool) -> Self {
        Self(atom.wrapping_mul(2) | reversed as usize)
    }

    /// Canonical atom and whether original traversal runs against it.
    const fn parts(self) -> (usize, bool) {
        (self.0 / 2, self.0 & 1 != 0)
    }
}

/// Canonical encoded incidence and actual images of all admitted input nodes.
pub(in crate::geometry) struct RoundedGraph {
    /// Finite site witnesses in canonical coordinate order.
    ///
    /// Encoded assignments have unique coordinates. The private source-only
    /// importer keeps exact identities and builds incidence with its separate
    /// exact coordinate view, even when these nearest witnesses coincide.
    pub(in crate::geometry) sites: Vec<XY>,
    /// Exact chart lifts of the encoded native sites; absent for Cartesian work.
    lifts: Option<LongitudeLifts>,
    /// Actual site image of each original arrangement node.
    pub(in crate::geometry) node_images: Vec<u32>,
    /// Source arrangement node representing each site, not an attribute record.
    pub(in crate::geometry) representatives: Vec<u32>,
    /// Inverse actual-image index into admitted arrangement nodes.
    original_nodes: CsrRows<u32>,
    /// Unique encoded spans and collapsed point atoms.
    pub(in crate::geometry) atoms: Vec<RoundedAtom>,
    /// Original atom contributors grouped by encoded atom.
    uses: Vec<RoundedUse>,
    /// Directed canonical atoms for each original input in source traversal order.
    input_departures: CsrRows<AtomDeparture>,
}

type IndexedNode = GeomWithData<[f64; 2], u32>;

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Side {
    Left,
    Right,
}

struct Constraint {
    projection: ExactDyadic,
    cross: ExactDyadic,
    site: u32,
    side: Side,
}

impl RoundedGraph {
    /// Image of one admitted arrangement node in this canonical site namespace.
    #[expect(
        clippy::indexing_slicing,
        reason = "source node IDs index the exact input roster used to build this graph"
    )]
    pub(in crate::geometry) fn node_image(&self, node: u32) -> u32 {
        self.node_images[node as usize]
    }

    /// Written XY of a canonical site, without applying a chart lift.
    #[expect(
        clippy::indexing_slicing,
        reason = "encoded site IDs address this admitted site column"
    )]
    pub(in crate::geometry) fn site_xy(&self, site: u32) -> XY {
        self.sites[site as usize]
    }

    /// Original arrangement representative of the canonical site, not a field donor.
    #[expect(
        clippy::indexing_slicing,
        reason = "representatives are issued alongside the canonical sites"
    )]
    pub(in crate::geometry) fn representative(&self, site: u32) -> u32 {
        self.representatives[site as usize]
    }

    /// Encoded atom in this graph's canonical span and point roster.
    #[expect(
        clippy::indexing_slicing,
        reason = "reverse routes and incidence issue IDs in this same atom table"
    )]
    pub(in crate::geometry) fn atom(&self, atom: usize) -> &RoundedAtom {
        &self.atoms[atom]
    }

    /// Lend all contributions to an atom owned by this encoded graph.
    #[expect(
        clippy::indexing_slicing,
        reason = "atom ranges are published with the contiguous contribution column"
    )]
    pub(in crate::geometry) fn atom_uses(&self, atom: &RoundedAtom) -> &[RoundedUse] {
        &self.uses[atom.uses.clone()]
    }

    /// First contribution recorded for this atom, not a proof of exclusive ownership.
    #[expect(
        clippy::indexing_slicing,
        reason = "every atom is published from a nonempty group of contributions"
    )]
    pub(in crate::geometry) fn first_atom_use(&self, atom: &RoundedAtom) -> &RoundedUse {
        &self.uses[atom.uses.start]
    }

    /// Exact period count of a chart site's stored native longitude.
    pub(in crate::geometry) fn longitude_turn(&self, site: u32) -> u8 {
        self.coordinates()
            .longitude_lift(site)
            .map_or(0, |(lift, _)| lift.turns())
    }

    /// Exact chart position of an already-encoded native site.
    pub(in crate::geometry) fn exact_site(&self, site: u32) -> Result<[ExactDyadic; 2]> {
        let coordinates = self.coordinates();
        Ok([
            coordinates.coordinate(site, RayAxis::X)?,
            coordinates.coordinate(site, RayAxis::Y)?,
        ])
    }

    fn coordinates(&self) -> SiteCoordinates<'_> {
        SiteCoordinates {
            native: &self.sites,
            lifts: self
                .lifts
                .as_ref()
                .map(|lifts| (lifts.east.as_slice(), lifts.period)),
        }
    }

    /// Contributions to the collapsed atom at this canonical site, if present.
    pub(in crate::geometry) fn point_atom_inputs(&self, site: u32) -> Option<&[RoundedUse]> {
        let atom = self
            .atoms
            .binary_search_by_key(&[site, site], |atom| atom.ends)
            .ok()?;
        Some(self.atom_uses(self.atom(atom)))
    }

    /// Admitted arrangement nodes whose actual image is this encoded site.
    ///
    /// Arrangement nodes are not attribute records. Only a producer's original
    /// endpoint bindings may turn these image aliases into literal preferences.
    pub(in crate::geometry) fn original_nodes(&self, site: u32) -> &[u32] {
        self.original_nodes.row(site as usize)
    }

    /// Encoded path of one original atom, in its original endpoint order.
    ///
    /// A collapsed atom yields its one site twice. These are canonical graph
    /// references, not another rounded coordinate path or another source trace.
    /// Either endpoint can be read without traversing the intervening path.
    pub(in crate::geometry) fn input_nodes(
        &self,
        input: usize,
    ) -> impl DoubleEndedIterator<Item = u32> + '_ {
        let departures = self.input_departures.row(input);
        departures
            .first()
            .map(|&departure| self.departure_endpoint(departure, false))
            .into_iter()
            .chain(
                departures
                    .iter()
                    .map(move |&departure| self.departure_endpoint(departure, true)),
            )
    }

    /// Encoded atom IDs and traversal reversals in one input's source order.
    ///
    /// A collapsed input retains its point atom. Returned IDs belong to this
    /// graph; source interval and output selection remain with the consumer.
    pub(in crate::geometry) fn input_atoms(
        &self,
        input: usize,
    ) -> impl DoubleEndedIterator<Item = (usize, bool)> + '_ {
        self.input_departures
            .row(input)
            .iter()
            .map(|&departure| departure.parts())
    }

    /// Read one node of a departure issued by this graph in original travel order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the reverse route names admitted canonical atoms"
    )]
    fn departure_endpoint(&self, departure: AtomDeparture, arrival: bool) -> u32 {
        let (atom, reversed) = departure.parts();
        let [first, last] = self.atoms[atom].ends;
        if arrival ^ reversed { last } else { first }
    }

    /// Round unique, properly noded input atoms once.
    ///
    /// Node IDs have already been admitted to u32. `edges` is the arrangement's
    /// undirected atom inventory, rather than independently simplified output
    /// chords. Isolated input nodes remain available through `node_images`;
    /// the caller decides which point cells are selected.
    pub(in crate::geometry) fn build(
        points: &(impl RayPointsWithWork + ?Sized),
        node_count: usize,
        edges: impl ExactSizeIterator<Item = [u32; 2]>,
        operation: &'static str,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::build_encoded(points, node_count, edges, None, operation, work)
    }

    /// Route encoded native longitudes through their exact one-period chart lifts.
    ///
    /// Native sites have already been rounded once. The exact source chart and
    /// the encoded-site columns share the original node ordinal domain.
    /// Like `build`, this requires properly noded inputs. Structural guards must
    /// share prescribed contact nodes and split uses with source atoms before
    /// encoding; this router does not discover missing proper intersections.
    /// Literal mapped-candidate admission must not call this constructor.
    pub(in crate::geometry) fn build_lifted(
        sites: LiftedChartSites,
        edges: impl ExactSizeIterator<Item = [u32; 2]>,
        operation: &'static str,
        work: &mut impl Work,
    ) -> Result<Self> {
        let (points, native, lifts) = sites.prepare(work)?;
        Self::build_encoded(
            &points,
            native.len(),
            edges,
            Some(SiteCoordinates {
                native: &native,
                lifts: Some((&lifts.east, lifts.period)),
            }),
            operation,
            work,
        )
    }

    fn build_encoded(
        points: &(impl RayPointsWithWork + ?Sized),
        node_count: usize,
        edges: impl ExactSizeIterator<Item = [u32; 2]>,
        encoding: Option<SiteCoordinates<'_>>,
        operation: &'static str,
        work: &mut impl Work,
    ) -> Result<Self> {
        let native = |node: u32| {
            encoding.map_or_else(|| points.rounded(node), |encoding| encoding.native(node))
        };
        let rounded =
            |node| encoding.map_or_else(|| points.rounded(node), |encoding| encoding.rounded(node));
        let mut nodes: Vec<u32>;
        let mut sites: Vec<XY>;
        let mut lifts: Option<LongitudeLifts>;
        let mut representatives: Vec<u32>;
        let mut original_nodes: CsrBuilder<u32, usize>;
        let mut node_images = vec![0; node_count];
        if let Some(encoding) = encoding {
            nodes = (0..node_count)
                .map(|node| u32::try_from(node).expect("admitted graph node IDs"))
                .collect::<Vec<_>>();
            for &node in &nodes {
                work.charge_into_error(1)?;
                let point = rounded(node);
                if !point.x.is_finite() || !point.y.is_finite() {
                    return Err(GeometryErrorKind::unrepresentable_output(operation));
                }
            }
            let mut encoded_groups = vec![false; node_count];
            try_sort_by(&mut nodes, |&a, &b| {
                Ok(encoding
                    .compare(a, b, RayAxis::X)?
                    .then(encoding.compare(a, b, RayAxis::Y)?))
            })?;
            for &[a, b] in nodes.array_windows::<2>() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "each sorted node names a slot in its aligned group column"
                )]
                let same = &mut encoded_groups[b as usize];
                *same = encoding.compare(a, b, RayAxis::X)?.is_eq()
                    && encoding.compare(a, b, RayAxis::Y)?.is_eq();
            }
            let groups = || {
                nodes.chunk_by(|&_a, &b| {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the right endpoint is a sorted node in the same aligned group column"
                    )]
                    encoded_groups[b as usize]
                })
            };
            let site_count = groups().count();
            sites = Vec::with_capacity(site_count);
            lifts = Some(LongitudeLifts {
                period: encoding.lifts.expect("lifted encoding supplies a period").1,
                east: Vec::with_capacity(site_count),
            });
            representatives = Vec::with_capacity(site_count);
            original_nodes = CsrBuilder::<_, usize>::with_capacity(0, site_count);
            for group in groups() {
                let site =
                    u32::try_from(sites.len()).expect("sites are a subset of admitted nodes");
                let representative = *group.iter().min().expect("site groups are nonempty");
                sites.push(native(representative));
                if let Some(lifts) = &mut lifts {
                    let (turn, _) = encoding
                        .longitude_lift(representative)
                        .expect("lifted encoding supplies node turns");
                    lifts.east.push(turn);
                }
                representatives.push(representative);
                original_nodes.push_end(original_nodes.last_end().wrapping_add(group.len()))?;
                for &node in group {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "every member of this group is an admitted input node"
                    )]
                    let image = &mut node_images[node as usize];
                    *image = site;
                }
            }
            *original_nodes.values_mut() = nodes;
        } else {
            // Unlifted Cartesian path: materialize normalized (x, y, node) once
            // during the finiteness check so sorting and grouping never chase
            // `points.rounded(node)` through `PointArena`.
            let mut keyed = Vec::with_capacity(node_count);
            for node in 0..node_count {
                work.charge_into_error(1)?;
                let id = u32::try_from(node).expect("admitted graph node IDs");
                let point = points.rounded(id);
                if !point.x.is_finite() || !point.y.is_finite() {
                    return Err(GeometryErrorKind::unrepresentable_output(operation));
                }
                let x = if point.x == 0.0 { 0.0 } else { point.x };
                let y = if point.y == 0.0 { 0.0 } else { point.y };
                keyed.push((x, y, id));
            }
            keyed.sort_unstable_by(|a, b| {
                a.0.total_cmp(&b.0)
                    .then_with(|| a.1.total_cmp(&b.1))
                    .then_with(|| a.2.cmp(&b.2))
            });
            #[expect(
                clippy::float_cmp,
                reason = "keyed coordinates are finite with signed zero already normalized"
            )]
            let same_key = |a: &(f64, f64, u32), b: &(f64, f64, u32)| a.0 == b.0 && a.1 == b.1;
            let site_count = keyed.chunk_by(same_key).count();
            sites = Vec::with_capacity(site_count);
            lifts = None;
            representatives = Vec::with_capacity(site_count);
            original_nodes = CsrBuilder::<_, usize>::with_capacity(node_count, site_count);
            for group in keyed.chunk_by(same_key) {
                let site =
                    u32::try_from(sites.len()).expect("sites are a subset of admitted nodes");
                let &(_, _, representative) = group.first().expect("non-empty site group");
                for &(_, _, node) in group {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "every member of this group is an admitted input node"
                    )]
                    let image = &mut node_images[node as usize];
                    *image = site;
                }
                sites.push(points.rounded(representative));
                representatives.push(representative);
                original_nodes
                    .values_mut()
                    .extend(group.iter().map(|&(_, _, id)| id));
                let end = original_nodes.values_mut().len();
                original_nodes.push_end(end)?;
            }
        }
        let original_nodes = original_nodes.finish_rows()?;
        // Unlifted graphs already have `sites` sorted by `(x, y)`:
        // - `<= 256` sites: binary-search `sites` directly by X.
        // - `> 256` sites: build a 1-level vertical-strip index (each x-strip
        //   sorted by Y), avoiding `rstar::BulkRTree` and `SelectionIterator`.
        // Lifted geographic charts retain `BulkRTree` over lifted points.
        let (index, strips) = if encoding.is_some() {
            (
                Some(BulkRTree::<IndexedNode>::bulk_load_with_params(
                    (0..node_count)
                        .map(|node| {
                            let id = u32::try_from(node).expect("admitted graph node ID");
                            let point = rounded(id);
                            GeomWithData::new([point.x, point.y], id)
                        })
                        .collect(),
                )),
                None,
            )
        } else if sites.len() > 256 {
            (None, Some(SiteStripIndex::build(&sites)))
        } else {
            (None, None)
        };
        let mut routed = Vec::with_capacity(edges.len());
        let mut input_departures = CsrBuilder::<_, usize>::with_capacity(edges.len(), edges.len());
        let mut constraints = Vec::new();
        let mut path = Vec::new();
        let mut left = VecDeque::new();
        let mut right = VecDeque::new();
        let mut cuts = Vec::new();
        let coordinates = SiteCoordinates {
            native: &sites,
            lifts: lifts
                .as_ref()
                .map(|lifts| (lifts.east.as_slice(), lifts.period)),
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "input edges and the query index use IDs of the same admitted nodes"
        )]
        let site_at = |node: u32| node_images[node as usize];
        for (input, edge) in edges.enumerate() {
            work.charge_into_error(1)?;
            let [start, end] = edge.map(site_at);
            if start == end {
                let order = routed.len();
                routed.push((
                    [start, start],
                    RoundedUse {
                        input,
                        reversed: false,
                    },
                    order,
                ));
                input_departures.push_end(routed.len())?;
                continue;
            }
            constraints.clear();
            cuts.clear();
            let a = coordinates.rounded(start);
            let b = coordinates.rounded(end);
            let axis = std::cell::OnceCell::new();
            let mut visit_candidate = |node: u32, site: u32, x: f64, y: f64| -> Result<()> {
                work.charge_into_error(1)?;
                // All nodes with the same encoded endpoint have projection
                // zero or length. They cannot constrain the open segment.
                if site == start || site == end {
                    return Ok(());
                }
                // For literal sites the corridor already contains every
                // collinear site in the closed chord box. Save those cuts
                // for the straight path; a reroute needs its own segment query.
                if encoding.is_none()
                    && constraints.is_empty()
                    && stored_orientation_sign(a.x, a.y, b.x, b.y, x, y) == ExactSign::Zero
                {
                    cuts.push(site);
                }
                let (direction, length) = axis.get_or_try_init(|| -> Result<_> {
                    let [x, y] = coordinates.difference(start, end)?;
                    let length = x.try_product(&x)?.try_add(y.try_product(&y)?)?;
                    Ok(([x, y], length))
                })?;
                let offset = coordinates.difference(start, site)?;
                let position = offset[0]
                    .try_product(&direction[0])?
                    .try_add(offset[1].try_product(&direction[1])?)?;
                if position.sign() != ExactSign::Positive || position.cmp(length).is_ge() {
                    return Ok(());
                }
                let side = match points.orientation_with_work(edge[0], edge[1], node, work)? {
                    ExactSign::Positive => Side::Left,
                    ExactSign::Negative => Side::Right,
                    ExactSign::Zero => return Ok(()),
                };
                constraints.push(Constraint {
                    projection: position,
                    cross: direction[0]
                        .try_product(&offset[1])?
                        .try_subtract(direction[1].try_product(&offset[0])?)?,
                    site,
                    side,
                });
                Ok(())
            };
            if let Some(index) = &index {
                let chord = NearChord::new(a, b);
                chord.try_for_each_nomination(index, encoding.is_none(), |candidate| {
                    let node = candidate.data;
                    let site = site_at(node);
                    let [x, y] = *candidate.geom();
                    visit_candidate(node, site, x, y)
                })?;
            } else if let Some(strips) = &strips {
                let min_x = a.x.min(b.x);
                let max_x = a.x.max(b.x);
                let min_y = a.y.min(b.y);
                let max_y = a.y.max(b.y);
                let mut chord = None;
                strips.try_for_each_in_box(min_x, max_x, min_y, max_y, |pt, site| {
                    if site == start || site == end {
                        return Ok(());
                    }
                    let chord = chord.get_or_insert_with(|| NearChord::new(a, b));
                    if !chord.intersects_point(pt.x, pt.y) {
                        return Ok(());
                    }
                    for &node in original_nodes.row(site as usize) {
                        visit_candidate(node, site, pt.x, pt.y)?;
                    }
                    Ok(())
                })?;
            } else {
                let min_x = a.x.min(b.x);
                let max_x = a.x.max(b.x);
                let min_y = a.y.min(b.y);
                let max_y = a.y.max(b.y);
                // `sites` is already sorted by `(x, y)`, so `start` and `end`
                // directly bracket the X interval up to equal-X ties.
                let (mut first, mut last) = (start.min(end) as usize, start.max(end) as usize);
                #[expect(
                    clippy::float_cmp,
                    clippy::indexing_slicing,
                    reason = "sites is sorted by finite normalized x; first > 0 and last + 1 < sites.len() bound accesses"
                )]
                {
                    while first > 0 && sites[first.wrapping_sub(1)].x == min_x {
                        first = first.wrapping_sub(1);
                    }
                    while last.wrapping_add(1) < sites.len()
                        && sites[last.wrapping_add(1)].x == max_x
                    {
                        last = last.wrapping_add(1);
                    }
                }
                let mut chord = None;
                for (offset, pt) in sites
                    .get(first..=last)
                    .unwrap_or_default()
                    .iter()
                    .enumerate()
                {
                    if pt.y < min_y || pt.y > max_y {
                        continue;
                    }
                    let site = first.wrapping_add(offset) as u32;
                    if site == start || site == end {
                        continue;
                    }
                    let chord = chord.get_or_insert_with(|| NearChord::new(a, b));
                    if !chord.intersects_point(pt.x, pt.y) {
                        continue;
                    }
                    for &node in original_nodes.row(site as usize) {
                        visit_candidate(node, site, pt.x, pt.y)?;
                    }
                }
            }
            // Fast path: unlifted edge with no funnel constraints and no
            // collinear cuts emits its single chord directly without touching
            // `path` or `cuts` scratch vectors.
            if encoding.is_none() && constraints.is_empty() && cuts.is_empty() {
                let order = routed.len();
                routed.push((
                    [start.min(end), start.max(end)],
                    RoundedUse {
                        input,
                        reversed: start > end,
                    },
                    order,
                ));
                input_departures.push_end(routed.len())?;
                continue;
            }
            path.clear();
            path.push(start);
            if !constraints.is_empty() {
                constraints.sort_unstable_by(|a, b| {
                    a.projection.cmp(&b.projection).then(a.side.cmp(&b.side))
                });
                left.clear();
                right.clear();
                left.push_back(start);
                right.push_back(start);
                for group in constraints
                    .chunk_by(|a, b| a.projection.cmp(&b.projection).is_eq() && a.side == b.side)
                {
                    // The tight constraint is a signed extremum, not the smallest
                    // absolute distance: rounding can put a Left site below AB.
                    let tight = group
                        .iter()
                        .min_by(|a, b| {
                            let order = a.cross.cmp(&b.cross);
                            if a.side == Side::Left {
                                order
                            } else {
                                order.reverse()
                            }
                        })
                        .expect("constraint groups are nonempty");
                    tighten(
                        tight.site,
                        tight.side,
                        coordinates,
                        &mut path,
                        &mut left,
                        &mut right,
                    )?;
                }
                tighten(
                    end,
                    Side::Left,
                    coordinates,
                    &mut path,
                    &mut left,
                    &mut right,
                )?;
                tighten(
                    end,
                    Side::Right,
                    coordinates,
                    &mut path,
                    &mut left,
                    &mut right,
                )?;
            }
            // Tightening records only vertices advanced past the apex. The
            // common terminal can remain visible without an apex advance.
            if path.last() != Some(&end) {
                path.push(end);
            }
            for &[from, to] in path.array_windows() {
                if from == to {
                    continue;
                }
                if encoding.is_some() || !constraints.is_empty() {
                    let [a, b] = [from, to].map(|site| coordinates.rounded(site));
                    cuts.clear();
                    if let Some(index) = &index {
                        for node in index.locate_in_envelope_intersecting(envelope(a, b)) {
                            work.charge_into_error(1)?;
                            let site = site_at(node.data);
                            if site != from
                                && site != to
                                && coordinates.on_segment(site, from, to)?
                            {
                                cuts.push(site);
                            }
                        }
                    } else if let Some(strips) = &strips {
                        let min_x = a.x.min(b.x);
                        let max_x = a.x.max(b.x);
                        let min_y = a.y.min(b.y);
                        let max_y = a.y.max(b.y);
                        strips.try_for_each_in_box(min_x, max_x, min_y, max_y, |_, site| {
                            work.charge_into_error(1)?;
                            if site != from
                                && site != to
                                && coordinates.on_segment(site, from, to)?
                            {
                                cuts.push(site);
                            }
                            Ok(())
                        })?;
                    } else {
                        let min_x = a.x.min(b.x);
                        let max_x = a.x.max(b.x);
                        let min_y = a.y.min(b.y);
                        let max_y = a.y.max(b.y);
                        let first = sites.partition_point(|pt| pt.x < min_x);
                        for (offset, pt) in
                            sites.get(first..).unwrap_or_default().iter().enumerate()
                        {
                            if pt.x > max_x {
                                break;
                            }
                            if pt.y < min_y || pt.y > max_y {
                                continue;
                            }
                            work.charge_into_error(1)?;
                            let site = first.wrapping_add(offset) as u32;
                            if site != from
                                && site != to
                                && coordinates.on_segment(site, from, to)?
                            {
                                cuts.push(site);
                            }
                        }
                    }
                }
                let interior = !cuts.is_empty();
                cuts.extend([from, to]);
                if interior {
                    let axis = if coordinates.compare(from, to, RayAxis::X)?.is_eq() {
                        RayAxis::Y
                    } else {
                        RayAxis::X
                    };
                    let reverse = coordinates.compare(from, to, axis)?.is_gt();
                    try_sort_by(&mut cuts, |&a, &b| {
                        let order = coordinates.compare(a, b, axis)?;
                        Ok(if reverse { order.reverse() } else { order })
                    })?;
                    cuts.dedup();
                }
                for &[a, b] in cuts.array_windows() {
                    let order = routed.len();
                    routed.push((
                        [a.min(b), a.max(b)],
                        RoundedUse {
                            input,
                            reversed: a > b,
                        },
                        order,
                    ));
                }
            }
            input_departures.push_end(routed.len())?;
        }
        routed.sort_unstable_by_key(|(ends, source, _)| (*ends, source.input, source.reversed));
        let mut atoms = Vec::with_capacity(routed.len());
        let mut uses = Vec::with_capacity(routed.len());
        let departures = input_departures.values_mut();
        departures.resize(routed.len(), AtomDeparture::new(0, false));
        for group in routed.chunk_by(|a, b| a.0 == b.0) {
            let &(ends, ..) = group.first().expect("nonempty routed atom group");
            let atom = atoms.len();
            let start = uses.len();
            for (_, source, order) in group {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the route ordinal was issued before grouping, and every route has a departure slot"
                )]
                let departure = &mut departures[*order];
                *departure = AtomDeparture::new(atom, source.reversed);
                uses.push(RoundedUse {
                    input: source.input,
                    reversed: source.reversed,
                });
            }
            atoms.push(RoundedAtom {
                ends,
                uses: start..uses.len(),
            });
        }
        Ok(Self {
            sites,
            lifts,
            node_images,
            representatives,
            original_nodes,
            atoms,
            uses,
            input_departures: input_departures.finish_rows()?,
        })
    }
}

fn tighten(
    point: u32,
    side: Side,
    sites: SiteCoordinates<'_>,
    path: &mut Vec<u32>,
    left: &mut VecDeque<u32>,
    right: &mut VecDeque<u32>,
) -> Result<()> {
    let (chain, other) = if side == Side::Left {
        (left, right)
    } else {
        (right, left)
    };
    let blocked = |a, b| -> Result<bool> {
        let sign = sites.orientation(a, b, point)?;
        Ok(if side == Side::Left {
            sign != ExactSign::Positive
        } else {
            sign != ExactSign::Negative
        })
    };
    while chain.len() > 1
        && blocked(
            chain[chain.len().wrapping_sub(2)],
            chain[chain.len().wrapping_sub(1)],
        )?
    {
        chain.pop_back();
    }
    chain.push_back(point);
    if chain.len() == 2 && other.len() > 1 {
        while other.len() > 1 && blocked(other[0], other[1])? {
            other.pop_front();
            chain.pop_front();
            let next = other[0];
            chain.push_front(next);
            if path.last() != Some(&next) {
                path.push(next);
            }
        }
        other.push_back(point);
    }
    Ok(())
}

/// 2D point index built over already x-sorted `sites`.
///
/// Uses a flat CSR 2D uniform grid (O(N) counting-sort build, O(1) cell lookup
/// with zero binary searches) whenever the bounding box has positive finite
/// extent on both axes, falling back to 1-level vertical strips for degenerate
/// or overflow-prone coordinate spans.
pub(in crate::geometry) enum SiteStripIndex {
    Grid {
        min_x: f64,
        min_y: f64,
        inv_dx: f64,
        inv_dy: f64,
        nx: usize,
        ny: usize,
        starts: Vec<u32>,
        xs: Vec<f64>,
        ys: Vec<f64>,
        ids: Vec<u32>,
    },
    Strips {
        strips: Vec<(f64, f64, f64, f64, usize, usize)>,
        ys: Vec<f64>,
        xs: Vec<f64>,
        ids: Vec<u32>,
    },
}

impl SiteStripIndex {
    #[inline]
    fn grid_cell(coord: f64, min: f64, inv_step: f64, count: usize) -> usize {
        let t = (coord - min) * inv_step;
        if t.partial_cmp(&0.0).is_some_and(|ord| !ord.is_lt()) {
            let max = count.wrapping_sub(1);
            if t >= max as f64 { max } else { t as usize }
        } else {
            0
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "sites is non-empty when building a spatial index, and grid CSR offsets are sized from nx * ny + 1"
    )]
    pub(in crate::geometry) fn build(sites: &[XY]) -> Self {
        let n = sites.len();
        if n > 0 {
            let min_x = sites[0].x;
            let max_x = sites[n.wrapping_sub(1)].x;
            let mut min_y = f64::INFINITY;
            let mut max_y = f64::NEG_INFINITY;
            for pt in sites {
                min_y = min_y.min(pt.y);
                max_y = max_y.max(pt.y);
            }
            let span_x = max_x - min_x;
            let span_y = max_y - min_y;
            if span_x > 0.0 && span_x.is_finite() && span_y > 0.0 && span_y.is_finite() {
                let target_cells = (n / 3).clamp(16, 1 << 14) as f64;
                let aspect = (span_x / span_y).clamp(0.0625, 16.0);
                let nx = ((target_cells * aspect).sqrt().round() as usize).clamp(4, 192);
                let ny = ((target_cells / aspect).sqrt().round() as usize).clamp(4, 192);
                let inv_dx = nx as f64 / span_x;
                let inv_dy = ny as f64 / span_y;
                if inv_dx.is_finite() && inv_dx > 0.0 && inv_dy.is_finite() && inv_dy > 0.0 {
                    let cell_count = nx.wrapping_mul(ny);
                    let mut starts = vec![0_u32; cell_count.wrapping_add(1)];
                    for pt in sites {
                        let cx = Self::grid_cell(pt.x, min_x, inv_dx, nx);
                        let cy = Self::grid_cell(pt.y, min_y, inv_dy, ny);
                        let next = cy.wrapping_mul(nx).wrapping_add(cx).wrapping_add(1);
                        starts[next] = starts[next].wrapping_add(1);
                    }
                    for cell in 0..cell_count {
                        let next = cell.wrapping_add(1);
                        starts[next] = starts[next].wrapping_add(starts[cell]);
                    }
                    let mut cursor = starts[..cell_count].to_vec();
                    let mut xs = vec![0.0_f64; n];
                    let mut ys = vec![0.0_f64; n];
                    let mut ids = vec![0_u32; n];
                    for (id, pt) in sites.iter().enumerate() {
                        let cx = Self::grid_cell(pt.x, min_x, inv_dx, nx);
                        let cy = Self::grid_cell(pt.y, min_y, inv_dy, ny);
                        let cell = cy.wrapping_mul(nx).wrapping_add(cx);
                        let slot = cursor[cell] as usize;
                        cursor[cell] = cursor[cell].wrapping_add(1);
                        xs[slot] = pt.x;
                        ys[slot] = pt.y;
                        ids[slot] = id as u32;
                    }
                    return Self::Grid {
                        min_x,
                        min_y,
                        inv_dx,
                        inv_dy,
                        nx,
                        ny,
                        starts,
                        xs,
                        ys,
                        ids,
                    };
                }
            }
        }

        let strip_len = (n.isqrt() / 2).clamp(24, 64);
        let mut entries: Vec<(XY, u32)> = sites
            .iter()
            .enumerate()
            .map(|(i, &pt)| (pt, i as u32))
            .collect();
        let mut strips = Vec::with_capacity(n.div_ceil(strip_len));
        let mut start = 0_usize;
        while start < n {
            let end = start.wrapping_add(strip_len).min(n);
            let slice = &mut entries[start..end];
            let min_x = slice[0].0.x;
            let max_x = slice[slice.len().wrapping_sub(1)].0.x;
            slice.sort_unstable_by(|a, b| a.0.y.total_cmp(&b.0.y));
            let min_y = slice[0].0.y;
            let max_y = slice[slice.len().wrapping_sub(1)].0.y;
            strips.push((min_x, max_x, min_y, max_y, start, end));
            start = end;
        }
        let mut ys = Vec::with_capacity(n);
        let mut xs = Vec::with_capacity(n);
        let mut ids = Vec::with_capacity(n);
        for (pt, id) in entries {
            ys.push(pt.y);
            xs.push(pt.x);
            ids.push(id);
        }
        Self::Strips {
            strips,
            ys,
            xs,
            ids,
        }
    }

    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "grid cell coordinates are clamped to 0..nx and 0..ny, and CSR ranges bound xs/ys/ids"
    )]
    pub(in crate::geometry) fn try_for_each_in_box(
        &self,
        min_x: f64,
        max_x: f64,
        min_y: f64,
        max_y: f64,
        mut visit: impl FnMut(XY, u32) -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::Grid {
                min_x: g_min_x,
                min_y: g_min_y,
                inv_dx,
                inv_dy,
                nx,
                ny,
                starts,
                xs,
                ys,
                ids,
            } => {
                // IEEE 754 subtraction and positive scaling are monotone, so
                // every site in [min_x, max_x] x [min_y, max_y] maps into
                // [cx0, cx1] x [cy0, cy1].
                let cx0 = Self::grid_cell(min_x, *g_min_x, *inv_dx, *nx);
                let cx1 = Self::grid_cell(max_x, *g_min_x, *inv_dx, *nx);
                let cy0 = Self::grid_cell(min_y, *g_min_y, *inv_dy, *ny);
                let cy1 = Self::grid_cell(max_y, *g_min_y, *inv_dy, *ny);
                for cy in cy0..=cy1 {
                    let row_base = cy.wrapping_mul(*nx);
                    let start = starts[row_base.wrapping_add(cx0)] as usize;
                    let end = starts[row_base.wrapping_add(cx1).wrapping_add(1)] as usize;
                    for slot in start..end {
                        let x = xs[slot];
                        let y = ys[slot];
                        if x >= min_x && x <= max_x && y >= min_y && y <= max_y {
                            visit(XY::new(x, y), ids[slot])?;
                        }
                    }
                }
                Ok(())
            },
            Self::Strips {
                strips,
                ys,
                xs,
                ids,
            } => {
                let first_strip = strips.partition_point(|&(_, smax_x, ..)| smax_x < min_x);
                for &(smin_x, _smax_x, smin_y, smax_y, start, end) in
                    strips.get(first_strip..).unwrap_or_default()
                {
                    if smin_x > max_x {
                        break;
                    }
                    if smax_y < min_y || smin_y > max_y {
                        continue;
                    }
                    let ys = ys.get(start..end).unwrap_or_default();
                    let xs = xs.get(start..end).unwrap_or_default();
                    let ids = ids.get(start..end).unwrap_or_default();
                    let first_y = ys.partition_point(|&y| y < min_y);
                    for ((&y, &x), &site) in ys
                        .get(first_y..)
                        .unwrap_or_default()
                        .iter()
                        .zip(xs.get(first_y..).unwrap_or_default())
                        .zip(ids.get(first_y..).unwrap_or_default())
                    {
                        if y > max_y {
                            break;
                        }
                        if x >= min_x && x <= max_x {
                            visit(XY::new(x, y), site)?;
                        }
                    }
                }
                Ok(())
            },
        }
    }
}

fn envelope(a: XY, b: XY) -> AABB<[f64; 2]> {
    AABB::from_corners([a.x.min(b.x), a.y.min(b.y)], [a.x.max(b.x), a.y.max(b.y)])
}

/// A lattice-width corridor filter, never a snapping or equality decision.
struct NearChord {
    a: XY,
    b: XY,
    bounds: AABB<[f64; 2]>,
    margin: f64,
}

impl NearChord {
    fn new(a: XY, b: XY) -> Self {
        let magnitude = a.x.abs().max(a.y.abs()).max(b.x.abs()).max(b.y.abs());
        let up = magnitude.next_up();
        let step = if up.is_finite() {
            up - magnitude
        } else {
            magnitude - magnitude.next_down()
        };
        // Source and site displacement plus the shortest path's lattice-cell
        // deviation fit in four maximum adjacent steps over this endpoint box.
        Self {
            a,
            b,
            bounds: envelope(a, b),
            margin: 4.0 * step,
        }
    }

    /// Visit the same corridor leaves, avoiding exact parent tests for a sparse
    /// chord box. Probe at most one minimum-sized tree node's worth of leaves;
    /// a single extra hit discards the probe before visiting anything and uses the
    /// existing corridor traversal. The lifted, metered route does not probe.
    fn try_for_each_nomination(
        self,
        index: &BulkRTree<IndexedNode>,
        probe_box: bool,
        visit: impl FnMut(&IndexedNode) -> Result<()>,
    ) -> Result<()> {
        if probe_box {
            const PROBE_LEAVES: usize =
                <crate::geometry::BulkParams as rstar::RTreeParams>::MIN_SIZE;
            let mut candidates = [None; PROBE_LEAVES];
            let mut entries = index.locate_in_envelope_intersecting(self.bounds);
            for slot in &mut candidates {
                *slot = entries.next();
                if slot.is_none() {
                    break;
                }
            }
            if entries.next().is_none() {
                // Expanded parent boxes enclose expanded leaf boxes. Skipping
                // parent corridor tests cannot lose or admit a nomination;
                // the same exact leaf test remains authoritative.
                return candidates
                    .into_iter()
                    .flatten()
                    .filter(|leaf| self.should_unpack_leaf(leaf))
                    .try_for_each(visit);
            }
        }
        index
            .locate_with_selection_function(self)
            .try_for_each(visit)
    }

    /// Fast certified rejection for a single candidate point before the exact
    /// 4-corner sign check: if the float cross product exceeds the corridor
    /// margin plus binary64 error bound, all four corners share the same sign.
    fn intersects_point(&self, x: f64, y: f64) -> bool {
        let dx = self.b.x - self.a.x;
        let dy = self.b.y - self.a.y;
        let px = x - self.a.x;
        let py = y - self.a.y;
        let p1 = dx * py;
        let p2 = dy * px;
        let cross = (p1 - p2).abs();
        let err = (p1.abs() + p2.abs()) * (16.0 * f64::EPSILON);
        let corridor = (dx.abs() + dy.abs()) * (2.0 * self.margin);
        let threshold = err + corridor;
        if threshold.is_finite() && cross.is_finite() && cross > threshold {
            return false;
        }
        self.intersects(&AABB::from_point([x, y]))
    }

    fn intersects(&self, bounds: &AABB<[f64; 2]>) -> bool {
        if !self.bounds.intersects(bounds) {
            return false;
        }
        let low = bounds
            .lower()
            .map(|value| (value - self.margin).next_down());
        let high = bounds.upper().map(|value| (value + self.margin).next_up());
        if low.iter().chain(&high).any(|value| !value.is_finite()) {
            return true;
        }
        let corners = [[low[0], low[1]], [low[0], high[1]], [high[0], low[1]], [
            high[0], high[1],
        ]];
        let mut sign = None;
        for [x, y] in corners {
            let next = stored_orientation_sign(self.a.x, self.a.y, self.b.x, self.b.y, x, y);
            if next == ExactSign::Zero || sign.is_some_and(|sign| sign != next) {
                return true;
            }
            sign = Some(next);
        }
        false
    }
}

impl SelectionFunction<IndexedNode> for NearChord {
    fn should_unpack_parent(&self, envelope: &AABB<[f64; 2]>) -> bool {
        self.intersects(envelope)
    }

    fn should_unpack_leaf(&self, leaf: &IndexedNode) -> bool {
        self.intersects(&AABB::from_point(*leaf.geom()))
    }
}
