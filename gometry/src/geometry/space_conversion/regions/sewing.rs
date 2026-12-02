//! Known-incidence sewing of source fibers, without choosing geometric matches.
//!
//! Owners name node fibers, opposite boundary darts and collapsed source spans.
//! This operation retains directed source uses, inherits native face successors
//! and closes explicitly introduced caps. Coordinates, sampler selection,
//! original field eligibility and continuity qualification remain with owners.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::ops::ControlFlow;

use crate::collections::csr::CsrRows;
use crate::error::{ResourceError, Result};
use crate::geometry::GeometryErrorKind;
use crate::geometry::graph::{CellTopology, DartIncidence};
use crate::geometry::topology::ExactChartPoint;

/// Meaning of one input span's left side before named fibers are identified.
#[derive(Clone, Copy)]
pub(super) enum SourceSide {
    /// A retained source face, whose successor comes from the native source.
    Native(u32),
    /// An introduced cap with one declared departure per boundary node.
    Cap(u32),
    /// A side discarded by the owner's prescribed quotient.
    Omitted,
}

/// One conditioned native span, in its input node and paired-dart namespaces.
pub(super) struct SourceSpan {
    /// Input node IDs; the separate node image names their prescribed fibers.
    pub(super) nodes: [u32; 2],
    /// Left sides of the forward and reverse input dart.
    pub(super) sides: [SourceSide; 2],
    /// The owner qualifies the WHOLE span as one collapsed physical fiber.
    pub(super) collapsed: bool,
}

/// A retained directed source use of one sewn span.
#[derive(Clone, Copy)]
pub(super) struct SourceUse {
    /// Input span, independently of any original-root or recipient namespace.
    pub(super) span: usize,
    /// Whether its forward direction opposes the sewn forward direction.
    pub(super) reversed: bool,
}

/// A surviving input's forward dart in the canonical sewn namespace.
/// Store the already admitted dart plus one; zero is reserved for no image.
#[derive(Clone, Copy)]
pub(super) struct SewnSpanImage(NonZeroU32);

impl SewnSpanImage {
    fn new(span: usize, reversed: bool) -> Self {
        // The original paired dart count passed Fibers::new's u32 admission.
        // Sewing only removes or coalesces inputs, so even the last image dart
        // is strictly below u32::MAX.
        let dart = (span as u32).wrapping_mul(2) | u32::from(reversed);
        Self(NonZeroU32::new(dart.wrapping_add(1)).expect("admitted sewn dart"))
    }

    /// The canonical span, independently of the input's direction.
    pub(super) const fn span(self) -> usize {
        (self.0.get().wrapping_sub(1) / 2) as usize
    }

    /// Whether the input's forward direction opposes the image's.
    pub(super) const fn reversed(self) -> bool {
        self.0.get() & 1 == 0
    }
}

/// One sewn span in the canonical paired-dart namespace.
pub(super) struct SewnSpan {
    /// Sewn node IDs in the forward direction.
    pub(super) nodes: [u32; 2],
    /// Native or explicitly introduced left face of each directed side.
    pub(super) faces: [u32; 2],
}

/// Complete source incidence after explicit fiber identifications.
pub(super) struct SewnCells {
    spans: Vec<SewnSpan>,
    /// Directed inputs grouped in their corresponding sewn span order.
    uses: CsrRows<SourceUse>,
    /// Original input span count, including physically collapsed inputs.
    input_span_count: usize,
    successors: Vec<u32>,
    incidence: DartIncidence,
    hosts: Vec<(u32, u32)>,
    faces: usize,
    /// Owner-named input side identifications, retained for source restriction.
    pairs: Vec<[u32; 2]>,
}

/// Who supplies the departure after one sewn directed edge.
#[derive(Clone, Copy)]
enum Producer {
    Source(u32),
    Cap,
}

/// Transient resolution of native successors through removed boundary sides.
#[derive(Clone, Copy)]
enum Route {
    /// During staging, the successor still needs to be read from this input dart.
    NeedsSuccessor(u32),
    /// Follow the next input dart through the staged routes.
    Unresolved(u32),
    /// This dart is on the current path; retain its original successor.
    Visiting(u32),
    /// The canonical sewn departure, in the output dart namespace.
    Resolved(u32),
}

/// One optional partner per admitted input departure. Zero means no partner.
struct PortalPartners(Vec<Option<NonZeroU32>>);

impl PortalPartners {
    fn new(dart_count: usize) -> Self {
        Self(vec![None; dart_count])
    }

    /// A previously paired side rejects the new pair in original input order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the pairs name departures in this admitted input domain"
    )]
    fn identify(&mut self, [first, second]: [u32; 2]) -> bool {
        let encode = |id: u32| NonZeroU32::new(id.wrapping_add(1)).expect("admitted input dart");
        self.0[first as usize].replace(encode(second)).is_none()
            && self.0[second as usize].replace(encode(first)).is_none()
    }

    /// Forward/reverse partners in input span order, not sewn output order.
    fn span_rows(&self) -> impl ExactSizeIterator<Item = [Option<u32>; 2]> + '_ {
        self.0
            .as_chunks::<2>()
            .0
            .iter()
            .map(|row| row.map(|partner| partner.map(|id| id.get().wrapping_sub(1))))
    }
}

/// Orient a span's paired records in the direction of its named dart.
const fn dart_order<T: Copy>([first, last]: [T; 2], dart: u32) -> [T; 2] {
    if dart & 1 == 0 {
        [first, last]
    } else {
        [last, first]
    }
}

#[expect(
    clippy::indexing_slicing,
    reason = "paired dart ordinals address the issuing span bank"
)]
const fn supporting_span<T>(spans: &[T], dart: u32) -> &T {
    &spans[(dart / 2) as usize]
}

#[expect(
    clippy::indexing_slicing,
    reason = "the source ordinal is issued by the topology that sized this image table"
)]
const fn read_image(images: &[u32], input: u32) -> u32 {
    images[input as usize]
}

/// Dense invocation-local fibers; rank bounds every uncompressed parent path.
struct Fibers {
    parent: Vec<u32>,
    rank: Vec<u8>,
}

impl Fibers {
    fn new(count: usize) -> Result<Self> {
        u32::try_from(count).map_err(|_| ResourceError::SizeOverflow)?;
        Ok(Self {
            parent: (0..count).map(|index| index as u32).collect(),
            rank: vec![0; count],
        })
    }

    /// Follow and then compress this fiber's parent chain.
    #[expect(
        clippy::indexing_slicing,
        reason = "every parent is a node of the forest's admitted u32 domain"
    )]
    fn root(&mut self, value: u32) -> u32 {
        let mut root = value;
        loop {
            let parent = self.parent[root as usize];
            if parent == root {
                break;
            }
            root = parent;
        }
        let mut next = value;
        while next != root {
            next = std::mem::replace(&mut self.parent[next as usize], root);
        }
        root
    }

    /// Join two fibers without changing their eventual first-input image order.
    #[expect(
        clippy::indexing_slicing,
        reason = "root IDs belong to both columns of the same forest"
    )]
    fn identify(&mut self, first: u32, second: u32) {
        let first = self.root(first);
        let second = self.root(second);
        if first == second {
            return;
        }
        let [first_rank, second_rank] = [first, second].map(|root| self.rank[root as usize]);
        let (parent, child) = if first_rank < second_rank {
            (second, first)
        } else {
            (first, second)
        };
        self.parent[child as usize] = parent;
        if first_rank == second_rank {
            // A u32-indexed forest has rank at most 32.
            self.rank[parent as usize] = first_rank.wrapping_add(1);
        }
    }
}

/// Identify only the named native node pairs, retaining first-input group order.
///
/// Coordinates never nominate a pair here. The returned compact input-to-image
/// map can also group each owner's distinct sampler and original-field payloads.
pub(super) fn node_fibers(count: usize, pairs: &[[u32; 2]]) -> Result<Vec<u32>> {
    let mut fibers = Fibers::new(count)?;
    for &[first, second] in pairs {
        fibers.identify(first, second);
    }
    let mut assigned = vec![None; count];
    let mut next = 0_u32;
    let mut images = Vec::with_capacity(count);
    for input in 0..count {
        let root = fibers.root(input as u32);
        #[expect(
            clippy::indexing_slicing,
            reason = "the forest was admitted at the length of the image column"
        )]
        let slot = &mut assigned[root as usize];
        let image = *slot.get_or_insert_with(|| {
            let result = next;
            next = next.wrapping_add(1);
            result
        });
        images.push(image);
    }
    Ok(images)
}

impl SewnCells {
    /// Whether the shared exterior contains more than one boundary walk.
    pub(super) fn has_multiple_exterior_walks(&self) -> bool {
        let mut seen = vec![false; self.successors.len()];
        let mut first_walk = false;
        for start in 0..self.successors.len() {
            #[expect(
                clippy::indexing_slicing,
                reason = "the seen column covers every sewn departure"
            )]
            let visited = seen[start];
            if visited || self.left_face(start as u32) != 0 {
                continue;
            }
            if std::mem::replace(&mut first_walk, true) {
                return true;
            }
            let mut dart = start as u32;
            loop {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "sewn successors stay in the same departure column"
                )]
                let visited = &mut seen[dart as usize];
                if std::mem::replace(visited, true) {
                    break;
                }
                dart = self.successor(dart);
            }
        }
        false
    }

    /// Separate bounded gaps from the shared exterior of Cartesian pieces.
    ///
    /// Reconstruct only when the exact supplied embedding has the same nodes,
    /// spans and rotations. Native bounded faces retain their IDs; newly found
    /// complement faces have no piece ancestor. An incompatible embedding is
    /// left unchanged for the existing incidence checks to reject.
    pub(super) fn separate_cartesian_exterior(
        &mut self,
        points: Vec<ExactChartPoint>,
        work: &mut impl crate::work::Work,
    ) -> Result<()> {
        use crate::geometry::embedding_completion::rounding::{
            KnownPlanarCells, PlanarInputCells as _,
        };

        let edges = self.spans.iter().map(|span| span.nodes).collect::<Vec<_>>();
        let ControlFlow::Continue(known) = KnownPlanarCells::from_exact(&points, &edges, work)?
        else {
            return Ok(());
        };
        drop(points);
        if known.node_count() != self.node_count() || known.span_count() != self.span_count() {
            return Ok(());
        }
        // The sewn constructor admits both darts of every span in u32.
        // The reconstruction has the same span count, so encode pairs once.
        let mut known_to_sewn = Vec::with_capacity(self.span_count());
        let mut sewn_to_known = vec![[u32::MAX; 2]; self.span_count()];
        for span in 0..known.span_count() {
            let [input] = known.input_uses(span) else {
                return Ok(());
            };
            let Some(pair) = sewn_to_known.get_mut(input.input) else {
                return Ok(());
            };
            let reverse = u32::from(input.reversed);
            let sewn = (input.input as u32).wrapping_mul(2) ^ reverse;
            let dart = (span as u32).wrapping_mul(2) ^ reverse;
            known_to_sewn.push([sewn, sewn ^ 1]);
            *pair = [dart, dart ^ 1];
        }
        let known_to_sewn = known_to_sewn.as_flattened();
        let directed = sewn_to_known.as_flattened();
        if directed.contains(&u32::MAX)
            || known_to_sewn.iter().enumerate().any(|(dart, &sewn)| {
                read_image(known_to_sewn, known.successor(dart as u32)) != self.successor(sewn)
            })
        {
            return Ok(());
        }
        let mut face_ids = vec![None; known.face_count()];
        let mut native_faces = vec![None; self.faces];
        *face_ids.first_mut().expect("known exterior face") = Some(0);
        *native_faces.first_mut().expect("sewn exterior face") = Some(0);
        for (dart, &known_dart) in directed.iter().enumerate() {
            let old = self.left_face(dart as u32) as usize;
            let face = known.left_face(known_dart) as usize;
            if old == 0 {
                continue;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "a directed pair binds faces in their issuing topology columns"
            )]
            let (image, preimage) = (&mut face_ids[face], &mut native_faces[old]);
            if image.is_some_and(|id| id != old as u32) || preimage.is_some_and(|id| id != face) {
                return Ok(());
            }
            *image = Some(old as u32);
            *preimage = Some(face);
        }
        if native_faces.iter().any(Option::is_none) {
            return Ok(());
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the forward face map is enrolled from the reconstructed topology"
        )]
        let mapped_face = |id: u32| face_ids[id as usize];
        for (dart, &known_dart) in directed.iter().enumerate() {
            let old = self.left_face(dart as u32);
            if old == 0 && mapped_face(known.left_face(known_dart)).is_some_and(|id| id != 0) {
                return Ok(());
            }
        }
        let mut known_hosts = Vec::with_capacity(self.hosts.len());
        for (known_node, known_face) in known.isolated_hosts() {
            let node = read_image(known.input_node_ordinals(), known_node);
            let Ok(index) = self.hosts.binary_search_by_key(&node, |&(node, _)| node) else {
                return Ok(());
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "the successful host search issued this slot in the unchanged host table"
            )]
            let (_, old) = self.hosts[index];
            let image = mapped_face(known_face);
            if old != 0 && image != Some(old) || old == 0 && image.is_some_and(|id| id != 0) {
                return Ok(());
            }
            known_hosts.push((index, known_face));
        }
        if known_hosts.len() != self.hosts.len() {
            return Ok(());
        }
        let mut next = u32::try_from(self.faces).map_err(|_| ResourceError::SizeOverflow)?;
        for face in &mut face_ids {
            if face.is_none() {
                *face = Some(next);
                next = next.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
            }
        }
        let ids = face_ids.into_iter().map(Option::unwrap).collect::<Vec<_>>();
        for (span, pair) in self.spans.iter_mut().zip(sewn_to_known) {
            span.faces = pair.map(|dart| read_image(&ids, known.left_face(dart)));
        }
        for (index, known_face) in known_hosts {
            #[expect(
                clippy::indexing_slicing,
                reason = "these indexes came from successful searches in the unchanged host table"
            )]
            let (_, face) = &mut self.hosts[index];
            *face = read_image(&ids, known_face);
        }
        self.faces = next as usize;
        Ok(())
    }

    /// Sew named opposite boundary darts over an already aligned source graph.
    ///
    /// `nodes` is a compact, surjective input-node image. A dart pair names
    /// opposite boundary directions: first-start matches second-end. The paired
    /// virtual sides are removed, while their opposite native sides survive.
    /// Equal endpoint images alone NEVER identify spans or collapse a curve.
    ///
    /// Input side labels already use final face IDs. `successor` describes the
    /// conditioned input graph, including any owner's source-only subdivision.
    /// `hosts` uses input node IDs and final face meanings. An omitted host is
    /// valid only if sewing makes that node incident to a surviving span.
    /// The result keeps all
    /// uncollapsed directed uses for independent sampler/field dispatch.
    ///
    /// Returns an error for incompatible named incidence, an unpaired side, a
    /// branched cap or a source successor that cannot reach a surviving side.
    pub(super) fn build(
        nodes: &[u32],
        spans: &[SourceSpan],
        pairs: &[[u32; 2]],
        faces: usize,
        successor: impl Fn(u32) -> u32,
        hosts: impl IntoIterator<Item = (u32, SourceSide)>,
    ) -> Result<Self> {
        let dart_count = spans
            .len()
            .checked_mul(2)
            .ok_or(ResourceError::SizeOverflow)?;
        let mut fibers = Fibers::new(dart_count)?;
        let mut portals = PortalPartners::new(dart_count);
        for &pair in pairs {
            let [first, second] = pair;
            let a = supporting_span(spans, first);
            let b = supporting_span(spans, second);
            if a.collapsed || b.collapsed {
                return Err(failure("a collapsed source fiber has a paired span side"));
            }
            let a_nodes = dart_order(a.nodes.map(|node| read_image(nodes, node)), first);
            let [b_start, b_end] = dart_order(b.nodes.map(|node| read_image(nodes, node)), second);
            let [a_side, _] = dart_order(a.sides, first);
            let [b_side, _] = dart_order(b.sides, second);
            if !matches!(a_side, SourceSide::Omitted) || !matches!(b_side, SourceSide::Omitted) {
                return Err(failure("source sewing would remove a retained face side"));
            }
            if a_nodes != [b_end, b_start] {
                return Err(failure(
                    "named source fibers have unaligned endpoint incidence",
                ));
            }
            if !portals.identify(pair) {
                return Err(failure(
                    "a source boundary side has more than one sewing partner",
                ));
            }
            fibers.identify(first, second ^ 1);
            fibers.identify(first ^ 1, second);
        }
        let mut root_images = vec![None; dart_count];
        let mut routes = Vec::with_capacity(dart_count);
        let mut sewn = Vec::<SewnSpan>::with_capacity(spans.len());
        let mut producers = Vec::<[Option<Producer>; 2]>::with_capacity(spans.len());
        let mut source_uses = Vec::with_capacity(spans.len());
        // Portal records were allocated as exactly two sides per input span.
        for (input, (span, portal)) in spans.iter().zip(portals.span_rows()).enumerate() {
            let input_dart = (input as u32).wrapping_mul(2);
            let input_darts = [input_dart, input_dart ^ 1];
            let image_nodes = span.nodes.map(|node| read_image(nodes, node));
            if span.collapsed {
                if image_nodes[0] != image_nodes[1] {
                    return Err(failure(
                        "a declared collapsed fiber has distinct image nodes",
                    ));
                }
                routes.extend(input_darts.map(Route::NeedsSuccessor));
                continue;
            }
            let forward_root = fibers.root(input_dart);
            let reverse_root = fibers.root(input_dart ^ 1);
            if forward_root == reverse_root {
                return Err(failure(
                    "source sewing reverses a positive span onto itself",
                ));
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the fiber roots address this departure image table"
            )]
            let forward_slot = &mut root_images[forward_root as usize];
            let forward = if let Some(image) = *forward_slot {
                image
            } else {
                let mut canonical = image_nodes;
                canonical.sort_unstable();
                let index = u32::try_from(sewn.len()).map_err(|_| ResourceError::SizeOverflow)?;
                let image = index.wrapping_mul(2) ^ u32::from(image_nodes != canonical);
                *forward_slot = Some(image);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the opposite fiber root belongs to the same departure roster"
                )]
                let reverse_slot = &mut root_images[reverse_root as usize];
                *reverse_slot = Some(image ^ 1);
                sewn.push(SewnSpan {
                    nodes: canonical,
                    faces: [u32::MAX; 2],
                });
                producers.push([None; 2]);
                image
            };
            let image_span = (forward / 2) as usize;
            if dart_order(supporting_span(&sewn, forward).nodes, forward) != image_nodes {
                return Err(failure("paired source span directions disagree"));
            }
            source_uses.push((image_span, SourceUse {
                span: input,
                reversed: forward & 1 != 0,
            }));
            for (side, ((source_side, partner), input_side)) in span
                .sides
                .into_iter()
                .zip(portal)
                .zip(input_darts)
                .enumerate()
            {
                if let Some(partner) = partner {
                    routes.push(Route::NeedsSuccessor(partner));
                    continue;
                }
                let departure = forward ^ side as u32;
                routes.push(Route::Resolved(departure));
                let (face, producer) = match source_side {
                    SourceSide::Native(face) => (face, Producer::Source(input_side)),
                    SourceSide::Cap(face) => (face, Producer::Cap),
                    SourceSide::Omitted => continue,
                };
                debug_assert!((face as usize) < faces);
                let side = (departure & 1) as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the admitted departure names a sewn span and its low bit chooses one of the two sides"
                )]
                let target = &mut sewn[image_span].faces[side];
                if *target != u32::MAX && *target != face {
                    return Err(failure(
                        "source fibers disagree on a retained face ancestor",
                    ));
                }
                *target = face;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "producer columns are paired with the two admitted sewn span sides"
                )]
                let receipt = &mut producers[image_span][side];
                if let Some(previous) = *receipt
                    && matches!(previous, Producer::Cap) != matches!(producer, Producer::Cap)
                {
                    return Err(failure("a source face is both inherited and introduced"));
                }
                *receipt = Some(producer);
            }
        }
        drop(root_images);
        drop(portals);
        drop(fibers);
        if sewn.iter().any(|span| span.faces.contains(&u32::MAX)) {
            return Err(failure("source sewing left an unpaired span side"));
        }
        // Inputs were appended in their original span order. Stable grouping
        // retains that order, including oppositely directed uses of a span.
        let uses = CsrRows::group_admitted(sewn.len(), source_uses.iter().copied(), SourceUse {
            span: 0,
            reversed: false,
        });
        drop(source_uses);
        let mut cap_departures = BTreeMap::new();
        for (index, (span, sides)) in sewn.iter().zip(&producers).enumerate() {
            let departures = span.faces.into_iter().zip(span.nodes);
            for (side, (departure, producer)) in departures.zip(sides).enumerate() {
                if matches!(producer, Some(Producer::Cap))
                    && cap_departures
                        .insert(departure, (index as u32).wrapping_mul(2) ^ side as u32)
                        .is_some()
                {
                    return Err(failure("an introduced source cap has a branched boundary"));
                }
            }
        }
        // Read native departures in original dart order, after validating the cap
        // departures, then resolve paths in the same table that staged them.
        for route in &mut routes {
            if let Route::NeedsSuccessor(input) = *route {
                *route = Route::Unresolved(successor(input));
            }
        }
        let mut successors = Vec::with_capacity(sewn.len().wrapping_mul(2));
        for (span, sides) in sewn.iter().zip(producers) {
            let [a, b] = span.nodes;
            let arrivals = span.faces.into_iter().zip([b, a]);
            for ((face, arrival), producer) in arrivals.zip(sides) {
                let next = match producer.expect("every retained side has a producer") {
                    Producer::Source(input) => resolve(successor(input), &mut routes)?,
                    Producer::Cap => *cap_departures
                        .get(&(face, arrival))
                        .ok_or_else(|| failure("an introduced source cap does not close"))?,
                };
                let next_span = supporting_span(&sewn, next);
                let [next_face, _] = dart_order(next_span.faces, next);
                let [departure, _] = dart_order(next_span.nodes, next);
                if next_face != face || departure != arrival {
                    return Err(failure(
                        "source sewing changed a successor's face or arrival",
                    ));
                }
                successors.push(next);
            }
        }
        drop(routes);
        drop(cap_departures);
        let node_count = nodes
            .iter()
            .copied()
            .max()
            .map_or(0, |node| (node as usize).wrapping_add(1));
        let incidence = DartIncidence::from_spans(node_count, &sewn, |span| span.nodes)?;
        let mut image_hosts = Vec::new();
        for (node, side) in hosts {
            let node = read_image(nodes, node);
            if incidence.outgoing(node).is_empty() {
                let face = match side {
                    SourceSide::Native(face) | SourceSide::Cap(face) => face,
                    SourceSide::Omitted => {
                        return Err(failure(
                            "an isolated source node has no surviving host face",
                        ));
                    },
                };
                image_hosts.push((node, face));
            }
        }
        image_hosts.sort_unstable();
        image_hosts.dedup();
        Ok(Self {
            spans: sewn,
            uses,
            input_span_count: spans.len(),
            successors,
            incidence,
            hosts: image_hosts,
            faces,
            pairs: pairs.to_vec(),
        })
    }

    /// Native span incidence, independently of source sampler/field payloads.
    /// Index directed images by original input span, leaving collapsed inputs
    /// without a positive span image. Retained use counts cannot index this bank.
    #[expect(
        clippy::indexing_slicing,
        reason = "input ordinals are issued by enumerating the same original span bank"
    )]
    pub(super) fn input_span_images(&self) -> Vec<Option<SewnSpanImage>> {
        let mut images = vec![None; self.input_span_count];
        for (span, uses) in self.uses.rows().enumerate() {
            for input in uses {
                images[input.span] = Some(SewnSpanImage::new(span, input.reversed));
            }
        }
        images
    }

    /// Lend sewn spans and their source uses in sewn span ID order.
    pub(super) fn span_incidence(&self) -> impl Iterator<Item = (&SewnSpan, &[SourceUse])> {
        self.spans.iter().zip(self.uses.rows())
    }

    /// All incident input spans, retaining each independent source-use binding.
    pub(super) fn span_uses(&self, span: usize) -> &[SourceUse] {
        self.uses.row(span)
    }

    /// Actual opposite input sides; equality of face labels cannot recover them.
    pub(super) fn paired_sides(&self) -> &[[u32; 2]] {
        &self.pairs
    }
}

/// Resolve each visited input once, retaining its trail in the route column.
#[expect(
    clippy::indexing_slicing,
    reason = "every input successor is issued by the conditioned paired-dart domain"
)]
fn resolve(mut first: u32, routes: &mut [Route]) -> Result<u32> {
    let mut next = first;
    let result = loop {
        let state = &mut routes[next as usize];
        match *state {
            Route::Resolved(dart) => break dart,
            Route::NeedsSuccessor(_) => unreachable!("all native successors were read"),
            Route::Visiting(_) => {
                return Err(failure("a source face has no surviving sewn departure"));
            },
            Route::Unresolved(follow) => {
                *state = Route::Visiting(follow);
                next = follow;
            },
        }
    };
    while first != next {
        let state = &mut routes[first as usize];
        let Route::Visiting(follow) = *state else {
            unreachable!("the successful walk retained each of its successors")
        };
        *state = Route::Resolved(result);
        first = follow;
    }
    Ok(result)
}

fn failure(detail: &'static str) -> crate::error::Error {
    GeometryErrorKind::message(detail)
}

impl CellTopology for SewnCells {
    fn node_count(&self) -> usize {
        self.incidence.node_count()
    }
    fn span_count(&self) -> usize {
        self.spans.len()
    }
    fn face_count(&self) -> usize {
        self.faces
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "cell topology issues dense sewn span ordinals"
    )]
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.spans[span].nodes
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "cell topology issues dense sewn span ordinals"
    )]
    fn span_faces(&self, span: usize) -> [u32; 2] {
        self.spans[span].faces
    }
    fn left_face(&self, dart: u32) -> u32 {
        let [left, _] = dart_order(supporting_span(&self.spans, dart).faces, dart);
        left
    }
    fn successor(&self, dart: u32) -> u32 {
        read_image(&self.successors, dart)
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.incidence.outgoing(node).iter().copied()
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.hosts.iter().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collections::csr::CsrBuilder;
    use crate::geometry::graph::{ArealLayout, CellSelection, selected_layout};

    #[test]
    fn removed_successors_share_a_live_departure_after_resolution() {
        let mut routes = [
            Route::Unresolved(1),
            Route::Unresolved(2),
            Route::Resolved(17),
            Route::Unresolved(1),
        ];
        assert_eq!(resolve(0, &mut routes).unwrap(), 17);
        assert_eq!(resolve(3, &mut routes).unwrap(), 17);
        assert!(
            routes
                .iter()
                .all(|route| matches!(route, Route::Resolved(17)))
        );
    }

    #[test]
    fn a_closed_removed_successor_chain_is_not_a_departure() {
        let mut routes = [Route::Unresolved(1), Route::Unresolved(0)];
        let failure =
            resolve(0, &mut routes).expect_err("the removed cycle cannot supply a departure");
        assert!(
            matches!(failure.kind(), crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(detail))
            if detail.as_ref() == "a source face has no surviving sewn departure")
        );
    }

    #[test]
    fn sewn_ring_separates_its_hole_from_infinity_without_changing_native_faces() {
        use crate::geometry::ExactRational;
        use crate::geometry::embedding_completion::rounding::{
            KnownPlanarCells, PlanarInputCells as _,
        };
        use crate::geometry::topology::ExactChartPoint;
        use crate::work::Unmetered;

        let mut points = (0..4)
            .flat_map(|y| {
                (0..4).map(move |x| ExactChartPoint {
                    x: ExactRational::from_f64(f64::from(x)),
                    y: ExactRational::from_f64(f64::from(y)),
                })
            })
            .collect::<Vec<_>>();
        for (x, y) in [(1.5, 1.5), (-1.0, -1.0), (0.5, 0.5)] {
            points.push(ExactChartPoint {
                x: ExactRational::from_f64(x),
                y: ExactRational::from_f64(y),
            });
        }
        let mut edges = Vec::new();
        let mut bottom_hole = 0;
        for y in 0..4 {
            for x in 0..4 {
                let node = y * 4 + x;
                if x < 3 {
                    if (x, y) == (1, 1) {
                        bottom_hole = edges.len();
                    }
                    edges.push([node, node + 1]);
                }
                if y < 3 {
                    edges.push([node, node + 4]);
                }
            }
        }
        let ControlFlow::Continue(known) =
            KnownPlanarCells::from_exact(&points, &edges, &mut Unmetered).unwrap()
        else {
            panic!("the grid has known incidence")
        };
        let hole_dart = (0..known.span_count())
            .find_map(|span| {
                let [input] = known.input_uses(span) else {
                    return None;
                };
                (input.input == bottom_hole)
                    .then_some((span as u32 * 2) ^ u32::from(input.reversed))
            })
            .unwrap();
        let hole = known.left_face(hole_dart);
        assert_ne!(hole, 0);
        let old_face = |face: u32| match face.cmp(&hole) {
            std::cmp::Ordering::Equal => 0,
            std::cmp::Ordering::Greater => face.wrapping_sub(1),
            std::cmp::Ordering::Less => face,
        };
        let mut uses =
            CsrBuilder::<_, usize>::with_capacity(known.span_count(), known.span_count());
        for span in 0..known.span_count() {
            uses.push_row([SourceUse {
                span,
                reversed: false,
            }])
            .unwrap();
        }
        let spans: Vec<_> = (0..known.span_count())
            .map(|span| SewnSpan {
                nodes: known.span_nodes(span),
                faces: [span as u32 * 2, span as u32 * 2 + 1]
                    .map(|dart| old_face(known.left_face(dart))),
            })
            .collect();
        let incidence =
            DartIncidence::from_spans(known.node_count(), &spans, |span| span.nodes).unwrap();
        let mut cells = SewnCells {
            spans,
            uses: uses.finish_rows().unwrap(),
            input_span_count: known.span_count(),
            successors: (0..known.span_count() as u32 * 2)
                .map(|dart| known.successor(dart))
                .collect(),
            incidence,
            hosts: known
                .isolated_hosts()
                .map(|(node, face)| (node, old_face(face)))
                .collect(),
            faces: known.face_count() - 1,
            pairs: Vec::new(),
        };
        let ordered = known
            .input_node_ordinals()
            .iter()
            .map(|&node| points[node as usize].clone())
            .collect::<Vec<_>>();
        let old_count = cells.face_count();
        assert!(cells.has_multiple_exterior_walks());
        let mut crossed = ordered.clone();
        crossed.swap(0, 1);
        cells
            .separate_cartesian_exterior(crossed, &mut Unmetered)
            .unwrap();
        assert_eq!(
            cells.face_count(),
            old_count,
            "incompatible incidence cannot relabel faces"
        );
        assert_eq!(cells.left_face(hole_dart), 0);
        cells
            .separate_cartesian_exterior(ordered, &mut Unmetered)
            .unwrap();
        assert_eq!(cells.face_count(), old_count + 1);
        assert_eq!(cells.left_face(hole_dart), old_count as u32);
        for (node, face) in known.isolated_hosts() {
            let actual = cells
                .isolated_hosts()
                .find(|&(site, _)| site == node)
                .unwrap()
                .1;
            assert_eq!(
                actual,
                if face == hole {
                    old_count as u32
                } else {
                    old_face(face)
                }
            );
        }
        assert_eq!(
            cells.left_face(hole_dart ^ 1),
            old_face(known.left_face(hole_dart ^ 1))
        );
        for dart in 0..known.span_count() as u32 * 2 {
            if known.left_face(dart) == 0 {
                assert_eq!(cells.left_face(dart), 0, "infinity stays exterior");
            } else if known.left_face(dart) != hole {
                assert_eq!(cells.left_face(dart), old_face(known.left_face(dart)));
            }
        }
    }

    #[test]
    fn adjacent_native_cells_sew_both_span_sides_and_the_outer_face_walk() {
        let nodes = node_fibers(8, &[[1, 4], [2, 7]]).unwrap();
        let mut spans = Vec::new();
        for (base, face) in [(0_u32, 1_u32), (4, 2)] {
            for edge in 0..4 {
                spans.push(SourceSpan {
                    nodes: [base + edge, base + (edge + 1) % 4],
                    sides: [SourceSide::Native(face), SourceSide::Native(0)],
                    collapsed: false,
                });
            }
        }
        spans[1].sides[1] = SourceSide::Omitted;
        spans[7].sides[1] = SourceSide::Omitted;
        let cells = SewnCells::build(
            &nodes,
            &spans,
            &[[3, 15]],
            3,
            |dart| {
                let square = dart / 8 * 8;
                square + (dart % 8 + if dart & 1 == 0 { 2 } else { 6 }) % 8
            },
            [],
        )
        .unwrap();
        assert_eq!(cells.node_count(), 6);
        assert_eq!(cells.span_count(), 7);
        let (seam, (span, uses)) = cells
            .span_incidence()
            .enumerate()
            .find(|(_, (_, uses))| uses.len() == 2)
            .expect("one named shared span");
        assert_eq!(
            uses.iter()
                .map(|item| (item.span, item.reversed))
                .collect::<Vec<_>>(),
            [(1, false), (7, true)]
        );
        assert!(std::ptr::eq(uses, cells.span_uses(seam)));
        let mut faces = span.faces;
        faces.sort_unstable();
        assert_eq!(faces, [1, 2], "the virtual exterior sides are removed");
        let exterior = (0..cells.span_count() as u32 * 2)
            .find(|&dart| cells.left_face(dart) == 0)
            .unwrap();
        let mut next = exterior;
        let mut length = 0;
        loop {
            assert_eq!(cells.left_face(next), 0);
            next = cells.successor(next);
            length += 1;
            if next == exterior {
                break;
            }
            assert!(length <= 6, "the joined exterior is one six-edge walk");
        }
        assert_eq!(length, 6);
        let layout = selected_layout(&cells, &CellSelection {
            faces: vec![false, true, true],
            spans: vec![false; cells.span_count()],
            nodes: vec![false; cells.node_count()],
        });
        let ArealLayout::Boundaries(walks) = layout.areal else {
            panic!("two adjacent selected native faces form a bounded region");
        };
        assert_eq!(walks.len(), 1, "the C0 wall is internal to the union");
    }

    #[test]
    fn endpoint_fibers_do_not_identify_parallel_curves_or_collapse_positive_faces() {
        let parallel = [
            SourceSpan {
                nodes: [0, 1],
                sides: [SourceSide::Native(0); 2],
                collapsed: false,
            },
            SourceSpan {
                nodes: [0, 1],
                sides: [SourceSide::Native(0); 2],
                collapsed: false,
            },
        ];
        let cells = SewnCells::build(&[0, 1], &parallel, &[], 1, |dart| dart ^ 1, []).unwrap();
        assert_eq!(cells.span_count(), 2);
        assert_eq!(cells.incident_darts(0).count(), 2);
        let loop_span = [SourceSpan {
            nodes: [0, 1],
            sides: [SourceSide::Native(0), SourceSide::Native(1)],
            collapsed: false,
        }];
        let cells = SewnCells::build(&[0, 0], &loop_span, &[], 2, |dart| dart, []).unwrap();
        assert_eq!(cells.span_count(), 1);
        assert_eq!(cells.face_count(), 2);
        assert_ne!(cells.left_face(0), cells.left_face(1));
    }

    #[test]
    fn a_declared_cap_closes_in_reverse_without_borrowing_a_native_face_successor() {
        let spans = (0..4)
            .map(|edge| SourceSpan {
                nodes: [edge, (edge + 1) % 4],
                sides: [SourceSide::Native(0), SourceSide::Cap(1)],
                collapsed: false,
            })
            .collect::<Vec<_>>();
        let cells = SewnCells::build(
            &[0, 1, 2, 3],
            &spans,
            &[],
            2,
            |dart| {
                assert_eq!(dart & 1, 0, "only native sides inherit this successor");
                (dart + 2) % 8
            },
            [],
        )
        .unwrap();
        let start = (0..8).find(|&dart| cells.left_face(dart) == 1).unwrap();
        let mut next = start;
        for _ in 0..4 {
            assert_eq!(cells.left_face(next), 1);
            next = cells.successor(next);
        }
        assert_eq!(next, start);
    }
}
