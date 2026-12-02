//! Original contact settlement and ordered input-fragment event words.
//!
//! This prerequisite precedes face construction. One original support catalogue
//! supplies contact predicates, event identity and carrier order. Native image
//! coordinates participate only in the shared input-conditioning policy, never
//! in contact admission. The existing graph remains the execution path until
//! its geometric consumers can accept these event locations.

#[cfg(test)]
use std::cmp::Ordering;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use super::super::{SourceFragment, SourceSection, prepare_inputs};
use super::index;
use crate::error::{ResourceError, Result};
use crate::geographic::spherical_angles::predicates::{Direction, OriginalDirection, Predicates};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::sources::SourceCatalog;
use crate::geometry::topology::spherical::atoms::NativeAtoms;
use crate::geometry::{GeometryErrorKind, Point};
use crate::work::{Unmetered, Work};

/// A bounded construction recipe, never a published coordinate interpreted as
/// an original record. Expansion belongs to the original predicate owner.
#[derive(Clone, Copy)]
enum Recipe {
    Site(usize),
    Half(usize),
    Crossing {
        supports: [usize; 2],
        negative: bool,
    },
}

/// One root's bounded original stations, followed by newly found contacts.
#[derive(Default)]
struct RootContactWord {
    recipes: Vec<usize>,
    structural_len: usize,
}

impl RootContactWord {
    /// Record an authored endpoint or exact conditioning station before noding.
    fn push_structural(&mut self, recipe: usize) {
        self.recipes.push(recipe);
        self.structural_len = self.recipes.len();
    }

    /// Borrow only the fixed prefix; later discoveries do not seed new probes.
    #[expect(
        clippy::indexing_slicing,
        reason = "structural length was recorded from this append-only word"
    )]
    fn structural(&self) -> &[usize] {
        &self.recipes[..self.structural_len]
    }
}

/// Why an original location exists, independently of its image or representative
/// recipe. All roles survive true-location equivalence, including multiway
/// crossings and separate authored records at the same true location.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::geometry) enum EventOrigin {
    /// Stored endpoint of an original edge ordinal, not a generated vertex.
    Endpoint { source: usize, end: bool },
    /// Point-root ordinal in the borrowed catalogue. Its original record may be
    /// an explicit point or a collapsed path vertex; the catalogue owns that role.
    Point { source: usize },
    /// True halfway location of this original edge, with no new value ID.
    Conditioning { source: usize },
    /// Certified proper crossing of these original edge ordinals.
    Crossing { sources: [usize; 2] },
}

/// One occurrence before exact location grouping. A representative adopts the
/// recipe, while every occurrence contributes its own origin in source order.
struct PendingEvent {
    recipe: Recipe,
    origin: EventOrigin,
}

/// One true location; coincident published images do not identify events.
pub(in crate::geometry) struct Event {
    recipe: Recipe,
    origins: Vec<EventOrigin>,
}

impl Event {
    /// Construction roles, not independent support or field-eligibility grants.
    pub(in crate::geometry) fn origins(&self) -> &[EventOrigin] {
        &self.origins
    }
}

/// Group exact locations using the first sorted recipe as representative.
/// Restore the origins in their original occurrence order, including aliases
/// that skipped the expensive sort because their written record was shared.
fn settle_locations<'events, W: Work>(
    pending: Vec<PendingEvent>,
    first_site: &[Option<usize>],
    predicates: &Predicates,
    direction: impl Fn(Recipe) -> Direction<'events>,
    work: &mut W,
) -> Result<(Vec<Event>, Vec<u32>)> {
    // Exact projective sorting provides one authority for equality, including
    // independent pair recipes of a multiway crossing. Image keys never enter.
    let keys = pending
        .iter()
        .enumerate()
        .filter_map(|(index, event)| {
            #[expect(
                clippy::indexing_slicing,
                reason = "site recipes only name interned written records"
            )]
            let duplicate =
                matches!(event.recipe, Recipe::Site(record) if first_site[record] != Some(index));
            (!duplicate).then(|| (index, direction(event.recipe).projective_order()))
        })
        .collect::<Vec<_>>();
    let mut indices = (0..keys.len()).collect::<Vec<_>>();
    #[expect(
        clippy::indexing_slicing,
        reason = "sorting compares only issued key positions, which retain their pending occurrence IDs"
    )]
    let compare = |a: usize, b: usize, work: &mut _| {
        let (a, a_key) = &keys[a];
        let (b, b_key) = &keys[b];
        predicates.compare_projective_order_with_work(
            direction(pending[*a].recipe),
            direction(pending[*b].recipe),
            [a_key.as_ref(), b_key.as_ref()],
            work,
        )
    };
    try_sort_by_with_work(&mut indices, work, |&a, &b, work| compare(a, b, work))?;
    let mut events: Vec<Event> = Vec::new();
    let mut event_ids = vec![0; pending.len()];
    let mut representative = None;
    for position in indices {
        #[expect(
            clippy::indexing_slicing,
            reason = "the sort permutes offsets in this exact key bank"
        )]
        let index = keys[position].0;
        let id = if let Some((first, id)) = representative
            && compare(first, position, work)?.is_eq()
        {
            id
        } else {
            let id = u32::try_from(events.len()).map_err(|_| ResourceError::SizeOverflow)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "each sorting key retains its original pending row"
            )]
            let recipe = pending[index].recipe;
            events.push(Event {
                recipe,
                origins: Vec::new(),
            });
            representative = Some((position, id));
            id
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "the event ID column was sized for all pending occurrence rows"
        )]
        {
            event_ids[index] = id;
        }
    }
    // Restore stable source-occurrence order, including repeated roles at
    // one written site and differently written sites the exact sort equated.
    for (index, PendingEvent { recipe, origin }) in pending.into_iter().enumerate() {
        #[expect(
            clippy::indexing_slicing,
            reason = "written site records and aligned event IDs were issued by this pending occurrence bank"
        )]
        let id = match recipe {
            Recipe::Site(record) => {
                let representative = first_site[record].expect("each written site has a recipe");
                let id = event_ids[representative];
                event_ids[index] = id;
                id
            },
            Recipe::Half(_) | Recipe::Crossing { .. } => event_ids[index],
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "settlement assigned each restored event ID in this exact location order"
        )]
        events[id as usize].origins.push(origin);
    }
    Ok((events, event_ids))
}

/// Directed visits of one actual input fragment, in original carrier order.
/// A one-visit word is a point occurrence; it has no chosen angular clock.
pub(in crate::geometry) struct EventWord {
    /// Original ownership independent of the literal carrier root.
    source: SourceFragment,
    /// Geometric root indexing the exact angular supports.
    root: usize,
    /// Event IDs in this authority, not native or published image node IDs.
    visits: Vec<u32>,
    /// Position of the first visit in the complete original carrier word.
    #[cfg(test)]
    first: usize,
}

impl EventWord {
    /// Original root and angular interval represented by this input fragment.
    pub(in crate::geometry) const fn source(&self) -> SourceFragment {
        self.source
    }

    /// Directed closed visits, with one entry for a constant fragment.
    pub(in crate::geometry) fn visits(&self) -> &[u32] {
        &self.visits
    }

    /// Directed visits strictly between the endpoints. A point or an unsplit
    /// edge has no interior visits.
    pub(in crate::geometry::topology::spherical) const fn interior_visits(&self) -> &[u32] {
        match self.visits.as_slice() {
            [_, interior @ .., _] => interior,
            [] | [_] => &[],
        }
    }

    /// Directed endpoints of this input fragment, including constant inputs.
    pub(in crate::geometry::topology::spherical) fn ends(&self) -> [u32; 2] {
        let (&first, tail) = self
            .visits
            .split_first()
            .expect("admitted input has a visit");
        [first, tail.last().copied().unwrap_or(first)]
    }
}

/// One directed atom occurrence; its fragment retains source and interval
/// custody even when several occurrences share the same physical atom.
pub(in crate::geometry) struct EventOccurrence {
    /// Directed semantic event identities; equal ends denote a point use.
    pub(in crate::geometry) endpoints: [u32; 2],
    /// Actual first-input fragment ordinal, including its original interval.
    pub(in crate::geometry) fragment: u32,
}

impl EventOccurrence {
    /// Borrow the input occurrence retained by this directed use.
    pub(in crate::geometry::topology::spherical) const fn inputs(&self) -> &[u32] {
        std::slice::from_ref(&self.fragment)
    }
}

/// Interned written directions and the original supports built from them.
struct DirectionBank {
    records: Vec<OriginalDirection>,
    /// Original edges followed by original point roots. Point pairs are equal.
    supports: Vec<[usize; 2]>,
}

impl DirectionBank {
    /// Resolve the written record installed when its support was admitted.
    #[expect(
        clippy::indexing_slicing,
        reason = "support pairs and site recipes name records interned in this bank"
    )]
    fn record(&self, index: usize) -> &OriginalDirection {
        &self.records[index]
    }

    /// Ordered record IDs belonging to one enrolled original support.
    #[expect(
        clippy::indexing_slicing,
        reason = "root ordinals are issued by this support roster"
    )]
    fn pair(&self, root: usize) -> [usize; 2] {
        self.supports[root]
    }

    fn endpoints(&self, records: [usize; 2]) -> [&OriginalDirection; 2] {
        records.map(|index| self.record(index))
    }

    /// Expand only the retained original recipe; snapped coordinates are not inputs.
    fn direction(&self, recipe: Recipe) -> Direction<'_> {
        match recipe {
            Recipe::Site(record) => Direction::Original(self.record(record)),
            Recipe::Half(source) => Direction::Half(self.endpoints(self.pair(source))),
            Recipe::Crossing { supports, negative } => Direction::Crossing {
                supports: supports.map(|source| self.endpoints(self.pair(source))),
                negative,
            },
        }
    }
}

/// Original-event authority. Source ordinals name its construction catalogue;
/// all data needed for geometric predicates is owned here.
pub(in crate::geometry) struct OriginalEvents {
    predicates: Predicates,
    directions: DirectionBank,
    events: Vec<Event>,
    words: Vec<EventWord>,
    occurrences: Vec<EventOccurrence>,
    atoms: NativeAtoms,

    routed: Option<RoutedRecords>,
}

/// Literal link and original angular stations in a routed candidate.
pub(in crate::geometry::topology::spherical) struct RoutedLink {
    pub(in crate::geometry::topology::spherical) source: usize,
    pub(in crate::geometry::topology::spherical) points: [Point; 2],
    pub(in crate::geometry::topology::spherical) stations:
        [Option<super::super::super::grid_recovery::SourceStation>; 2],
    pub(in crate::geometry::topology::spherical) parameters: [crate::geometry::ExactRational; 2],
}

/// Certified positive-grid support for an original polygon ordinal.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::geometry::topology::spherical) enum RoutedPolygon {
    Boundary,
    Empty,
    Full,
}

struct RoutedRecords {
    literal: Vec<Point>,
    links: Vec<RoutedLink>,
    polygons: Vec<RoutedPolygon>,
    field_clocks: BTreeMap<(u32, usize), crate::geometry::ExactRational>,
}

/// Borrow a routed event graph together with its own oriented link records.
/// Links occupy the edge-word prefix, in graph word order.
#[derive(Clone, Copy)]
pub(in crate::geometry::topology::spherical) struct RoutedEventView<'a> {
    graph: &'a OriginalEvents,
    records: &'a RoutedRecords,
}

impl<'a> RoutedEventView<'a> {
    /// The event graph that owns these records.
    pub(in crate::geometry::topology::spherical) const fn graph(self) -> &'a OriginalEvents {
        self.graph
    }

    /// Candidate links in routed edge-word order.
    pub(in crate::geometry::topology::spherical) fn links(self) -> &'a [RoutedLink] {
        &self.records.links
    }

    /// The link named by a routed endpoint or crossing origin. Its ordinal
    /// belongs to this drawing, not to the original source catalog.
    #[expect(
        clippy::indexing_slicing,
        reason = "routed origins carry a link ordinal issued by these link records"
    )]
    pub(in crate::geometry::topology::spherical) fn link_at(
        self,
        ordinal: usize,
    ) -> &'a RoutedLink {
        &self.records.links[ordinal]
    }

    /// Each edge word paired with the link that issued it, in drawing order.
    pub(in crate::geometry::topology::spherical) fn edge_words(
        self,
    ) -> impl ExactSizeIterator<Item = (&'a EventWord, &'a RoutedLink)> {
        self.graph.words.iter().zip(&self.records.links)
    }

    /// Independent point words, after the routed edge-word prefix.
    pub(in crate::geometry::topology::spherical) fn point_words(self) -> &'a [EventWord] {
        self.graph.words.split_at(self.records.links.len()).1
    }
}

impl OriginalEvents {
    /// Settle the admitted catalogue's actual input fragments without invoking
    /// S2 construction or manufacturing source records for generated contacts.
    pub(in crate::geometry) fn build(sources: &SourceCatalog) -> Result<Self> {
        Self::build_with_work(sources, &mut Unmetered)
    }

    /// Settle original events, debiting each pair nomination and generated
    /// contact before retaining or processing it. The account here bounds
    /// event amplification, not the internal arithmetic in each predicate.
    pub(in crate::geometry::topology::spherical) fn build_with_work(
        sources: &SourceCatalog,
        work: &mut impl Work,
    ) -> Result<Self> {
        let inputs = prepare_inputs(sources)?;
        Self::settle(
            sources.spherical_frame(),
            sources.edges(),
            sources.points.iter().map(|point| point.point),
            &inputs.fragments,
            work,
        )
    }

    pub(in crate::geometry::topology::spherical) fn build_routed(
        frame: crate::geographic::GeographicFrame,
        links: Vec<RoutedLink>,
        points: &[Point],
        work: &mut impl Work,
    ) -> Result<Self> {
        use super::super::SourceSection::Whole;
        work.charge_product_into_error(links.len(), 1)?;
        work.charge_product_into_error(points.len(), 1)?;
        let fragments = (0..links.len())
            .map(|source| SourceFragment::Edge {
                source,
                section: Whole,
            })
            .chain((0..points.len()).map(|source| SourceFragment::Point { source }))
            .collect::<Vec<_>>();
        let mut event_word = Self::settle(
            frame,
            links.iter().map(|link| link.points),
            points.iter().copied(),
            &fragments,
            work,
        )?;
        // Record slots are interned by the same literal XY key in settle. Site
        // origins, unlike crossing or conditioning recipes, name these slots.
        let directions = &event_word.directions;
        work.charge_product_into_error(directions.records.len(), 1)?;
        let mut literal = vec![Point::new_raw_xy(0.0, 0.0); directions.records.len()];
        let positions = links
            .iter()
            .map(|link| link.points)
            .chain(points.iter().map(|point| [*point; 2]));
        for (&support, positions) in directions.supports.iter().zip(positions) {
            for (record, point) in support.into_iter().zip(positions) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "settlement interned each support record within the literal column's domain"
                )]
                let bound = &mut literal[record];
                *bound = point;
            }
        }
        // Construction emitted one whole edge word per routed link before the
        // independent point suffix. Only its provenance changes here.
        for (word, link) in event_word.words.iter_mut().zip(&links) {
            word.source = SourceFragment::Edge {
                source: link.source,
                section: Whole,
            };
        }
        event_word.routed = Some(RoutedRecords {
            literal,
            links,
            polygons: Vec::new(),
            field_clocks: BTreeMap::new(),
        });
        Ok(event_word)
    }

    fn settle(
        frame: crate::geographic::GeographicFrame,
        edges: impl Iterator<Item = [Point; 2]>,
        points: impl Iterator<Item = Point>,
        fragments: &[SourceFragment],
        work: &mut impl Work,
    ) -> Result<Self> {
        let predicates = Predicates::new()?;
        let mut records = Vec::new();
        let mut supports = Vec::new();
        let edge_count;
        {
            // The same written XY in this frame has one directional expression.
            // Keep every use in `supports`; only the expression is shared.
            let mut written = BTreeMap::new();
            let mut intern = |point: crate::geometry::Point| -> Result<usize> {
                match written.entry([point.x.to_bits(), point.y.to_bits()]) {
                    Entry::Occupied(entry) => Ok(*entry.get()),
                    Entry::Vacant(entry) => {
                        let record = records.len();
                        records.push(predicates.original_with_work(frame, point, work)?);
                        entry.insert(record);
                        Ok(record)
                    },
                }
            };
            for [a, b] in edges {
                supports.push([intern(a)?, intern(b)?]);
            }
            edge_count = supports.len();
            for point in points {
                supports.push([intern(point)?; 2]);
            }
        }
        let directions = DirectionBank { records, supports };
        let direction = |recipe| directions.direction(recipe);
        let ends = |indices| directions.endpoints(indices).map(Direction::Original);
        let supports = &directions.supports;
        let mut pending = Vec::new();
        let mut first_site = vec![None; directions.records.len()];
        let mut contacts = Vec::with_capacity(supports.len());
        contacts.resize_with(supports.len(), RootContactWord::default);
        let mut half_recipes = vec![None; edge_count];
        for (source, (endpoints, word)) in supports.iter().zip(&mut contacts).enumerate() {
            let point = source >= edge_count;
            for (end, &record) in endpoints.iter().enumerate().take(if point { 1 } else { 2 }) {
                let id = pending.len();
                #[expect(
                    clippy::indexing_slicing,
                    reason = "source endpoint records are interned in the bank that sized this column"
                )]
                first_site[record].get_or_insert(id);
                word.push_structural(id);
                let origin = if point {
                    EventOrigin::Point {
                        source: source.wrapping_sub(edge_count),
                    }
                } else {
                    EventOrigin::Endpoint {
                        source,
                        end: end != 0,
                    }
                };
                pending.push(PendingEvent {
                    recipe: Recipe::Site(record),
                    origin,
                });
            }
        }
        for fragment in fragments {
            if let SourceFragment::Edge {
                source,
                section: SourceSection::FirstHalf,
            } = *fragment
            {
                let half = pending.len();
                #[expect(
                    clippy::indexing_slicing,
                    reason = "conditioned fragments name actual edge roots in the same support bank"
                )]
                {
                    half_recipes[source] = Some(half);
                    contacts[source].push_structural(half);
                }
                pending.push(PendingEvent {
                    recipe: Recipe::Half(source),
                    origin: EventOrigin::Conditioning { source },
                });
            }
        }
        // Each nominated pair tests only its original endpoint/halfway prefixes,
        // never contacts found during another pair's visit.
        work.charge_product_into_error(supports.len(), 1)?;
        let candidate_supports = supports
            .iter()
            .map(|&endpoints| directions.endpoints(endpoints))
            .collect::<Vec<_>>();
        let nominations = index::candidates_for(&predicates, &candidate_supports, work)?;
        let mut pairs = BTreeSet::new();
        for first in &nominations {
            for last in nominations.locate_in_envelope_intersecting(first.envelope) {
                // Repeated periodic copies still cost a nomination. Debit
                // before set lookup/insertion so failed work cannot retain a
                // quadratic candidate set and only then refuse it.
                work.charge_into_error(1)?;
                if first.edge < last.edge {
                    pairs.insert([first.edge, last.edge]);
                }
            }
        }
        for [a, b] in pairs {
            work.charge_into_error(1)?;
            let [first_records, last_records] = [a, b].map(|root| directions.pair(root));
            let first @ [start_a, end_a] = ends(first_records);
            let last @ [start_b, end_b] = ends(last_records);
            let shared = first_records
                .iter()
                .any(|record| last_records.contains(record));
            // Nomination admits only increasing pairs, so the two words are distinct.
            let (earlier, later) = contacts.split_at_mut(b);
            #[expect(
                clippy::indexing_slicing,
                reason = "nominations issue increasing pairs from this root roster"
            )]
            let first_word = &mut earlier[a];
            let last_word = later
                .first_mut()
                .expect("nomination names an admitted root");
            let mut relay = |from: &RootContactWord,
                             to: &mut RootContactWord,
                             records: [usize; 2],
                             [start, end]: [Direction<'_>; 2]|
             -> Result<()> {
                for &index in from.structural() {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "bounded contact prefixes retain issued pending occurrence IDs"
                    )]
                    let recipe = pending[index].recipe;
                    // The receiver already has this written site. Settlement
                    // still restores all of its independent source occurrences.
                    if let Recipe::Site(record) = recipe
                        && records.contains(&record)
                    {
                        continue;
                    }
                    work.charge_into_error(1)?;
                    if predicates.on_minor_arc_with_work(start, end, direction(recipe), work)? {
                        work.charge_into_error(1)?;
                        to.recipes.push(index);
                    }
                }
                Ok(())
            };
            relay(first_word, last_word, last_records, last)?;
            relay(last_word, first_word, first_records, first)?;
            // A shared endpoint gives a zero orientation, ruling out strict
            // crossing but not collinear overlap or an additional visit.
            if !shared {
                let crossing =
                    predicates.proper_crossing_with_work(start_a, end_a, start_b, end_b, work)?;
                if crossing == 0 {
                    continue;
                }
                // For N = start_a × end_a, the constructed ray is
                // start_b (N·end_b) − end_b (N·start_b). The proper-crossing
                // signs already certify both minor arcs: negate precisely when
                // those two coefficients are negative (positive crossing).
                let recipe = Recipe::Crossing {
                    supports: [a, b],
                    negative: crossing > 0,
                };
                work.charge_into_error(4)?;
                let event = pending.len();
                pending.push(PendingEvent {
                    recipe,
                    origin: EventOrigin::Crossing { sources: [a, b] },
                });
                first_word.recipes.push(event);
                last_word.recipes.push(event);
            }
        }
        let (events, event_ids) =
            settle_locations(pending, &first_site, &predicates, direction, work)?;
        drop(first_site);
        // Reuse each edge slot: recipe indices become visit positions as
        // the corresponding root words finish sorting.
        let mut midpoint_slots = half_recipes;
        #[expect(
            clippy::indexing_slicing,
            reason = "root contact occurrences use the aligned settlement ID column"
        )]
        let event_id = |pending: usize| event_ids[pending];
        let mut root_words = Vec::with_capacity(contacts.len());
        for (source, (contact, &endpoints)) in contacts.into_iter().zip(supports).enumerate() {
            // The contact list starts with the two authored endpoint uses.
            // After settlement, a two-event edge has no interior event to sort.
            let authored = (source < edge_count).then(|| {
                contact
                    .recipes
                    .first_chunk::<2>()
                    .expect("edge word starts with its two original endpoints")
                    .map(event_id)
            });
            let mut word = contact
                .recipes
                .into_iter()
                .map(event_id)
                .collect::<Vec<_>>();
            word.sort_unstable();
            word.dedup();
            let endpoints = ends(endpoints);
            if word.len() > 1 {
                if predicates.plane_is_zero_with_work(endpoints[0], endpoints[1], work)? {
                    return Err(GeometryErrorKind::message(
                        "original antipodal endpoints do not define a minor carrier",
                    ));
                }
                let interior = if let Some([start, end]) = authored
                    && start != end
                {
                    // Every contact was admitted on this closed minor arc. Its authored
                    // ends are therefore extrema even if their projective IDs sort in
                    // the opposite order. A single crossing needs no angular comparison.
                    let start_slot = word
                        .binary_search(&start)
                        .expect("authored start is in the contact word");
                    let end_slot = word
                        .binary_search(&end)
                        .expect("authored end is in the contact word");
                    let last = word.len().wrapping_sub(1);
                    word.swap(0, start_slot);
                    word.swap(last, if end_slot == 0 { start_slot } else { end_slot });
                    let [_, interior @ .., _] = word.as_mut_slice() else {
                        unreachable!("distinct endpoint IDs")
                    };
                    interior
                } else {
                    word.as_mut_slice()
                };
                if interior.len() > 1 {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the word holds event IDs issued by this settlement"
                    )]
                    let event_direction = |event: u32| direction(events[event as usize].recipe);
                    try_sort_by_with_work(interior, work, |&a, &b, work| {
                        predicates.compare_carrier_positions_with_work(
                            endpoints,
                            event_direction(a),
                            event_direction(b),
                            work,
                        )
                    })?;
                }
            }
            if let Some(slot) = midpoint_slots.get_mut(source)
                && let Some(recipe) = *slot
            {
                let event = event_id(recipe);
                *slot = Some(
                    word.iter()
                        .position(|&visit| visit == event)
                        .expect("halfway event belongs to its original carrier"),
                );
            }
            root_words.push(word);
        }
        let mut words = Vec::with_capacity(fragments.len());
        for &source in fragments {
            let (root, section) = match source {
                SourceFragment::Edge { source, section } => (source, Some(section)),
                // The point index is bounded by the suffix appended after edges.
                SourceFragment::Point { source } => (edge_count.wrapping_add(source), None),
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "the fragments' original roots address the same ordered support roster"
            )]
            let visits = &root_words[root];
            #[expect(
                clippy::indexing_slicing,
                reason = "only conditioned edge roots request their enrolled midpoint"
            )]
            let middle =
                || midpoint_slots[root].expect("conditioned root has a settled halfway visit");
            let (first, visits) = match section {
                Some(SourceSection::FirstHalf) => (0, visits.split_at(middle().wrapping_add(1)).0),
                Some(SourceSection::SecondHalf) => {
                    let first = middle();
                    (first, visits.split_at(first).1)
                },
                Some(SourceSection::Whole) | None => (0, visits.as_slice()),
            };
            #[cfg(not(test))]
            let _ = first;
            words.push(EventWord {
                source,
                root,
                visits: visits.to_vec(),
                #[cfg(test)]
                first,
            });
        }
        let mut occurrences = Vec::new();
        for (fragment, word) in words.iter().enumerate() {
            let fragment = u32::try_from(fragment).map_err(|_| ResourceError::SizeOverflow)?;
            if let [point] = word.visits.as_slice() {
                occurrences.push(EventOccurrence {
                    endpoints: [*point; 2],
                    fragment,
                });
            } else {
                for &endpoints in word.visits.array_windows::<2>() {
                    occurrences.push(EventOccurrence {
                        endpoints,
                        fragment,
                    });
                }
            }
        }
        work.charge_product_into_error(occurrences.len(), 2)?;
        let edges = occurrences
            .iter()
            .map(|occurrence| occurrence.endpoints)
            .collect::<Vec<_>>();
        let atoms = NativeAtoms::from_known_with_work(&edges, &vec![0; edges.len()], work)?;
        Ok(Self {
            predicates,
            directions,
            events,
            words,
            occurrences,
            atoms,

            routed: None,
        })
    }

    /// The same original predicate authority that certified these event words.
    pub(in crate::geometry) const fn predicates(&self) -> &Predicates {
        &self.predicates
    }

    /// Canonical true locations and their complete construction roles.
    pub(in crate::geometry) fn events(&self) -> &[Event] {
        &self.events
    }

    /// Canonical event with an ID issued by this exact event bank.
    /// A routed event ID does not name an event of its original atlas.
    #[expect(
        clippy::indexing_slicing,
        reason = "the bank issues contiguous event IDs in canonical storage order"
    )]
    pub(in crate::geometry) fn event_at_id(&self, id: u32) -> &Event {
        &self.events[id as usize]
    }

    /// Actual input-fragment order, shared with the unchanged graph preparation.
    pub(in crate::geometry) fn words(&self) -> &[EventWord] {
        &self.words
    }

    /// Word issued for one actual input fragment, not an original carrier ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "fragment IDs index the admitted input-word column of this bank"
    )]
    pub(in crate::geometry::topology::spherical) fn fragment_word(
        &self,
        fragment: u32,
    ) -> &EventWord {
        &self.words[fragment as usize]
    }

    /// Ordered segment/point uses, retaining fragment provenance.
    pub(in crate::geometry) fn occurrences(&self) -> &[EventOccurrence] {
        &self.occurrences
    }

    /// A directed segment or point occurrence issued by this event bank.
    #[expect(
        clippy::indexing_slicing,
        reason = "atom-use IDs index the original or routed occurrence bank that issued them"
    )]
    pub(in crate::geometry::topology::spherical) fn occurrence_at_id(
        &self,
        id: u32,
    ) -> &EventOccurrence {
        &self.occurrences[id as usize]
    }

    /// Lend a directed occurrence with the actual input word that issued it.
    /// The occurrence keeps native event endpoints; the word keeps the original
    /// source section and fragment clock. Neither may come from another atlas.
    pub(in crate::geometry::topology::spherical) fn occurrence_with_word(
        &self,
        id: u32,
    ) -> (&EventOccurrence, &EventWord) {
        let occurrence = self.occurrence_at_id(id);
        (occurrence, self.fragment_word(occurrence.fragment))
    }

    /// Existing physical-atom assembly over these settled semantic endpoints.
    pub(in crate::geometry::topology::spherical) const fn atoms(&self) -> &NativeAtoms {
        &self.atoms
    }

    /// Borrow exact event geometry for ordering/hosting, not image publication.
    pub(in crate::geometry) fn direction(&self, event: u32) -> Direction<'_> {
        self.directions.direction(self.event_at_id(event).recipe)
    }

    /// Geometric root supplying this atom's representative support plane.
    pub(in crate::geometry::topology::spherical) fn carrier_root(
        &self,
        atom: usize,
    ) -> Option<usize> {
        use crate::geometry::topology::spherical::atoms::AtomGeometry;
        let record = self.atoms.atom(atom);
        if matches!(record.geometry, AtomGeometry::Point(_)) {
            return None;
        }
        let &occurrence = self
            .atoms
            .occurrences(record)
            .first()
            .expect("each native atom retains a contributor");
        Some(self.occurrence_with_word(occurrence).1.root)
    }

    /// Exact angular geometry of this atom, independent of its source semantics.
    pub(in crate::geometry::topology::spherical) fn carrier_support(
        &self,
        atom: usize,
    ) -> Option<[&OriginalDirection; 2]> {
        Some(self.edge_support(self.carrier_root(atom)?))
    }

    /// Attach the area certificate to the very drawing it governs. Dead
    /// rims have no routed links; their entries retain the original polygon IDs.
    pub(in crate::geometry::topology::spherical) fn with_routed_polygons(
        mut self,
        polygons: Vec<RoutedPolygon>,
    ) -> Self {
        self.routed.as_mut().expect("routed event word").polygons = polygons;
        self
    }

    pub(in crate::geometry::topology::spherical) fn routed_polygons(&self) -> &[RoutedPolygon] {
        self.routed
            .as_ref()
            .map_or(&[], |records| records.polygons.as_slice())
    }

    /// Borrow the issued drawing and its records; ordinary input has no drawing.
    pub(in crate::geometry::topology::spherical) fn routed_view(
        &self,
    ) -> Option<RoutedEventView<'_>> {
        self.routed.as_ref().map(|records| RoutedEventView {
            graph: self,
            records,
        })
    }

    pub(in crate::geometry::topology::spherical) fn routed_xy(
        &self,
        node: u32,
    ) -> Option<Result<[f64; 2]>> {
        let routed = self.routed.as_ref()?;
        Some(match self.event_at_id(node).recipe {
            Recipe::Site(record) => {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "routed site recipes address records paired with this literal column"
                )]
                let point = routed.literal[record];
                Ok([point.x, point.y])
            },
            Recipe::Half(_) | Recipe::Crossing { .. } => Err(GeometryErrorKind::message(
                "routed angular event has no certified literal site",
            )),
        })
    }

    /// A certified zero-length drawing of one *whole* original edge has
    /// two authored field owners at its sole native node, not one clock.
    pub(in crate::geometry::topology::spherical) fn routed_collapsed_edge(
        &self,
        node: u32,
        fragment: u32,
    ) -> bool {
        let Some(routed) = self.routed_view() else {
            return false;
        };
        let word = self.fragment_word(fragment);
        if !matches!(word.source, SourceFragment::Edge { .. }) || word.visits() != [node] {
            return false;
        }
        let link = routed.link_at(word.root);
        crate::geometry::same_point(link.points[0], link.points[1])
            && link.parameters[0].is_zero()
            && link.parameters[1].is_one()
    }

    pub(in crate::geometry::topology::spherical) fn routed_field_parameter(
        &self,
        node: u32,
        fragment: u32,
    ) -> Option<&crate::geometry::ExactRational> {
        let routed = self.routed_view()?;
        let word = self.fragment_word(fragment);
        let SourceFragment::Edge { .. } = word.source else {
            return None;
        };
        if let Some(clock) = routed.records.field_clocks.get(&(node, word.root)) {
            return Some(clock);
        }
        word.ends()
            .into_iter()
            .zip(&routed.link_at(word.root).parameters)
            .find_map(|(end, parameter)| (end == node).then_some(parameter))
    }

    /// Bind certified original field clocks independently of link bounds.
    /// Keys name a native node and routed link ordinal on this exact drawing.
    pub(in crate::geometry::topology::spherical) fn retain_field_clocks(
        &mut self,
        clocks: BTreeMap<(u32, usize), crate::geometry::ExactRational>,
    ) {
        self.routed
            .as_mut()
            .expect("routed field clocks")
            .field_clocks = clocks;
    }

    pub(in crate::geometry::topology::spherical) const fn has_routed_records(&self) -> bool {
        self.routed.is_some()
    }

    /// Exact endpoint directions of an original edge in this catalogue.
    pub(in crate::geometry::topology::spherical) fn edge_support(
        &self,
        source: usize,
    ) -> [&OriginalDirection; 2] {
        self.directions.endpoints(self.directions.pair(source))
    }

    /// Lend ordered locations without exporting a fabricated rational parameter.
    #[cfg(test)]
    pub(in crate::geometry) fn locations(
        &self,
        fragment: usize,
    ) -> impl Iterator<Item = CarrierLocation<'_>> {
        (0..self.words[fragment].visits.len()).map(move |visit| CarrierLocation {
            owner: self,
            fragment,
            visit,
        })
    }

    /// Endpoints in actual input order; no coordinate-image identity is used.
    pub(in crate::geometry::topology::spherical) fn input_ends(&self, fragment: u32) -> [u32; 2] {
        self.fragment_word(fragment).ends()
    }

    /// The single source fragment contributing to this directed occurrence.
    pub(in crate::geometry::topology::spherical) fn occurrence_fragments(
        &self,
        occurrence: u32,
    ) -> impl Iterator<Item = SourceFragment> + '_ {
        std::iter::once(self.occurrence_with_word(occurrence).1.source())
    }

    /// Original endpoint visits, omitting any conditioning split on the edge.
    pub(in crate::geometry::topology::spherical) fn original_edge_endpoints(
        &self,
        edge: usize,
    ) -> [u32; 2] {
        let first = self.words.partition_point(
            |word| matches!(word.source(), SourceFragment::Edge { source, .. } if source < edge),
        );
        let (_, group) = self.words.split_at(first);
        let count = group.partition_point(
            |word| matches!(word.source(), SourceFragment::Edge { source, .. } if source == edge),
        );
        let (words, _) = group.split_at(count);
        [
            words.first().expect("admitted original edge").ends()[0],
            words.last().expect("admitted original edge").ends()[1],
        ]
    }

    /// Original point words in catalogue order, after every edge fragment.
    pub(in crate::geometry::topology::spherical) fn original_point_words(&self) -> &[EventWord] {
        let first = self
            .words
            .partition_point(|word| matches!(word.source(), SourceFragment::Edge { .. }));
        self.words.split_at(first).1
    }

    /// Sole endpoint of an independent original point root, if present.
    pub(in crate::geometry::topology::spherical) fn original_point_endpoint(
        &self,
        source: usize,
    ) -> Option<u32> {
        let word = self.original_point_words().get(source)?;
        match word.source() {
            SourceFragment::Point { source: found } if found == source => {
                word.visits().first().copied()
            },
            SourceFragment::Point { .. } | SourceFragment::Edge { .. } => None,
        }
    }
}

/// Owner-lent station on an actual input fragment. Order was established by
/// positive projective ratios; original clock and record binding remain separate.
#[cfg(test)]
pub(in crate::geometry) struct CarrierLocation<'owner> {
    owner: &'owner OriginalEvents,
    fragment: usize,
    visit: usize,
}

#[cfg(test)]
impl CarrierLocation<'_> {
    /// Semantic identity in the borrowing event authority.
    pub(in crate::geometry) fn event(&self) -> u32 {
        self.owner.words[self.fragment].visits[self.visit]
    }

    /// Original source binding, independent of the event representative's scale.
    pub(in crate::geometry) fn source(&self) -> SourceFragment {
        self.owner.words[self.fragment].source
    }

    /// Compare positions of this same owner's original root, across conditioning
    /// halves if needed. No event scaling or rounded projection changes the rank.
    pub(in crate::geometry) fn compare(&self, other: &Self) -> Result<Ordering> {
        let root = |source| match source {
            SourceFragment::Edge { source, .. } => (false, source),
            SourceFragment::Point { source } => (true, source),
        };
        if !std::ptr::eq(self.owner, other.owner) || root(self.source()) != root(other.source()) {
            return Err(GeometryErrorKind::message(
                "carrier locations belong to different original supports",
            ));
        }
        let ordinal = |location: &Self| {
            location.owner.words[location.fragment]
                .first
                .wrapping_add(location.visit)
        };
        Ok(ordinal(self).cmp(&ordinal(other)))
    }

    /// Exact known angular clock at a nonconstant fragment endpoint. Interior
    /// stations deliberately return no clock; a projective ratio is not an angle.
    /// A constant original edge retains its whole interval, not an invented zero.
    pub(in crate::geometry) fn endpoint_clock(&self) -> Option<f64> {
        let word = &self.owner.words[self.fragment];
        let SourceFragment::Edge { section, .. } = word.source else {
            return None;
        };
        if word.visits.len() == 1 {
            return None;
        }
        if self.visit == 0 {
            Some(section.interval()[0])
        } else if self.visit == word.visits.len().wrapping_sub(1) {
            Some(section.interval()[1])
        } else {
            None
        }
    }
}

crate::heapless!(EventOrigin, EventOccurrence, RoutedPolygon);

impl crate::HeapSize for Event {
    fn heap_bytes(&self) -> usize {
        self.origins.heap_bytes()
    }
}

impl crate::HeapSize for EventWord {
    fn heap_bytes(&self) -> usize {
        self.visits.heap_bytes()
    }
}

impl crate::HeapSize for DirectionBank {
    fn heap_bytes(&self) -> usize {
        self.records
            .heap_bytes()
            .saturating_add(self.supports.heap_bytes())
    }
}

impl crate::HeapSize for RoutedRecords {
    fn heap_bytes(&self) -> usize {
        let clocks = self.field_clocks.values().fold(0_usize, |total, value| {
            total
                .saturating_add(size_of::<((u32, usize), crate::geometry::ExactRational)>())
                .saturating_add(value.heap_bytes())
        });
        self.literal
            .heap_bytes()
            .saturating_add(self.links.heap_bytes())
            .saturating_add(self.polygons.heap_bytes())
            .saturating_add(clocks)
    }
}

impl crate::HeapSize for RoutedLink {
    fn heap_bytes(&self) -> usize {
        self.stations
            .heap_bytes()
            .saturating_add(self.parameters.heap_bytes())
    }
}

impl crate::HeapSize for OriginalEvents {
    fn heap_bytes(&self) -> usize {
        self.predicates
            .heap_bytes()
            .saturating_add(self.directions.heap_bytes())
            .saturating_add(self.events.heap_bytes())
            .saturating_add(self.words.heap_bytes())
            .saturating_add(self.occurrences.heap_bytes())
            .saturating_add(self.atoms.heap_bytes())
            .saturating_add(self.routed.heap_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::{AngularFactor, GeographicFrame};
    use crate::geometry::topology::spherical::atoms::AtomGeometry;
    use crate::geometry::topology::spherical::publication;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordinateAxes, LineSeq, Polygon, Shape, TopologyDomain};

    fn sources(wkt: &str) -> SourceCatalog {
        let shape = crate::io::parse_wkt(wkt).unwrap();
        SourceCatalog::collect(
            TopologyDomain::Spherical(GeographicFrame::crs84()),
            std::iter::once(&shape),
            CoordinateAxes::XY,
        )
        .unwrap()
    }

    #[test]
    fn routed_view_pairs_issued_links_with_their_graph_only() {
        let ordinary = OriginalEvents::build(&sources("LINESTRING(0 0,1 0)")).unwrap();
        assert!(ordinary.routed_view().is_none());
        assert!(ordinary.original_point_words().is_empty());
        assert!(
            ordinary
                .words()
                .iter()
                .all(|word| word.interior_visits().is_empty())
        );

        let points = [Point::new_raw_xy(2.0, 0.0), Point::new_raw_xy(3.0, 0.0)];
        let source = 7;
        let drawing = OriginalEvents::build_routed(
            GeographicFrame::crs84(),
            vec![RoutedLink {
                source,
                points,
                stations: [None, None],
                parameters: [0.0, 1.0].map(crate::geometry::ExactRational::from_f64),
            }],
            &[Point::new_raw_xy(2.5, 0.0)],
            &mut Unmetered,
        )
        .unwrap();
        let routed = drawing.routed_view().expect("the drawing has issued links");
        let mut edges = routed.edge_words();
        assert_eq!(edges.len(), 1);
        let (edge, link) = edges.next().unwrap();
        assert!(std::ptr::eq(routed.link_at(0), link));
        assert!(edges.next().is_none());
        let [point] = routed.point_words() else {
            panic!("expected one independent routed point");
        };
        assert!(
            matches!(edge.source(), SourceFragment::Edge { source: owner, .. } if owner == link.source && owner == source)
        );
        assert!(matches!(point.source(), SourceFragment::Point {
            source: 0
        }));
        assert_eq!(edge.interior_visits(), point.visits());
        assert!(point.interior_visits().is_empty());
    }

    #[test]
    fn overlapping_candidate_envelopes_refuse_small_work_allowance() {
        use crate::error::ErrorKind;
        use crate::geometry::embedding_search::account::EvaluationBudget;

        // Distinct latitude levels have disjoint parallel minor-arc profiles
        // but overlapping conservative nomination envelopes.
        let source = sources(
            "MULTILINESTRING((-45 1,45 1),(-45 2,45 2),\
            (-45 3,45 3),(-45 4,45 4),(-45 5,45 5),(-45 6,45 6))",
        );
        let operation = "spherical event nomination test";
        let mut small = EvaluationBudget::with_remaining_ticks_for_test(operation, 0, 6).unwrap();
        let error = OriginalEvents::build_with_work(&source, &mut small)
            .err()
            .unwrap();
        assert!(matches!(
            error.kind(),
            ErrorKind::Geometry(GeometryErrorKind::ExactEmbeddingSearchLimit { .. })
        ));
        let mut funded = EvaluationBudget::new(operation, 0).unwrap();
        let events = OriginalEvents::build_with_work(&source, &mut funded).unwrap();
        assert!(funded.spent_ticks_for_test() > 6);
        assert_eq!(events.words().len(), 6);
        assert!(events.words().iter().all(|word| word.visits().len() == 2));
    }

    #[test]
    fn grid_witnesses_change_contacts_in_original_angular_predicates() {
        use crate::geometry::snap_point_to_grid;

        let frame = GeographicFrame::crs84();
        let predicates = Predicates::new().unwrap();
        let point = |x, y| Point::new_raw_xy(x, y);
        let angle = |point| predicates.original(frame, point).unwrap();
        let carrier = [point(-101.0, 1.55), point(68.0, -1.45)];
        let [source_a, source_b] = carrier.map(angle);
        let half = Direction::Half([&source_a, &source_b]);
        let meridian = Direction::FixedPlaneCut {
            support: [&source_a, &source_b],
            plane: [0.0, 1.0, 0.0],
            negative: false,
        };
        let [a, b] = [&source_a, &source_b].map(Direction::Original);
        let meridian = if predicates.on_minor_arc(a, b, meridian).unwrap() {
            meridian
        } else {
            Direction::FixedPlaneCut {
                support: [&source_a, &source_b],
                plane: [0.0, 1.0, 0.0],
                negative: true,
            }
        };
        assert!(predicates.on_minor_arc(a, b, meridian).unwrap());
        assert_eq!(
            predicates
                .compare_carrier_positions([a, b], half, meridian)
                .unwrap(),
            Ordering::Less
        );
        let nominal = |direction| {
            frame
                .point_from_spherical_direction(
                    predicates.approximate_direction(direction).unwrap(),
                )
                .unwrap()
        };
        let snap = |point| snap_point_to_grid(point, (45.0, 1.0), (0.0, 0.0)).unwrap();
        let [start, end] = carrier.map(snap);
        let [early, late] = [half, meridian].map(|witness| snap(nominal(witness)));
        assert_eq!([early.x, early.y], [0.0, 1.0]);
        assert_eq!([late.x, late.y], [0.0, 0.0]);

        let [pole, equator] = [point(0.0, 90.0), point(45.0, 0.0)];
        let contacts = |start, end, obstacle| {
            let [a, b, obstacle] = [start, end, obstacle].map(angle);
            predicates
                .on_minor_arc(
                    Direction::Original(&a),
                    Direction::Original(&b),
                    Direction::Original(&obstacle),
                )
                .unwrap()
        };
        assert!(contacts(start, end, pole));
        assert!(!contacts(start, early, pole) && !contacts(early, end, pole));
        assert!(contacts(early, end, equator));
        for obstacle in [pole, equator] {
            assert!(!contacts(start, late, obstacle) && !contacts(late, end, obstacle));
        }

        // A represented direction alone is not sufficient if re-encoding a
        // written record moves this exact incidence. Report both authorities.
        let rays = [early, end, equator]
            .map(|point| Direction::Native(publication::site(frame, point).unwrap().ray));
        eprintln!(
            "native-ray Q incidence: {}",
            predicates.on_minor_arc(rays[0], rays[1], rays[2]).unwrap()
        );
    }

    #[test]
    fn shifted_chart_grid_resolves_the_exact_written_coordinate_at_the_half_slot() {
        let frame = GeographicFrame::crs84();
        for (x, expected_x) in [
            (1.5_f64.next_down(), 1.0),
            (1.5, 2.0),
            (1.5_f64.next_up(), 2.0),
        ] {
            let shape = Shape::Point(Point::new_raw_xy(x, 2.0));
            let sources = SourceCatalog::collect(
                TopologyDomain::Chart(frame),
                std::iter::once(&shape),
                CoordinateAxes::XY,
            )
            .unwrap();
            // Rounded subtraction used to erase the below-wall distinction.
            let snapped = crate::geometry::snap_point_to_grid(
                sources.points[0].point,
                (1.0, 1.0),
                (-1.0, 0.0),
            )
            .unwrap();
            assert_eq!([snapped.x, snapped.y], [expected_x, 2.0]);
        }
    }

    #[rstest::rstest]
    #[case::alone(None, &[])]
    #[case::crossing(Some("MULTILINESTRING((-100 0,-80 0),(-90 -10,-90 10))"), &[3, 3])]
    #[case::point(Some("GEOMETRYCOLLECTION(LINESTRING(-100 0,-80 0),POINT(-90 0))"), &[3, 1])]
    #[case::shared_run(Some("MULTILINESTRING((-100 0,-80 0),(-95 0,-85 0))"), &[4, 2])]
    fn near_join_words_retain_only_original_contacts(
        #[case] additional: Option<&str>,
        #[case] counts: &[usize],
    ) {
        let Shape::Polygon(triangle) =
            crate::io::parse_wkt("POLYGON((45 9.999999999999998,45 10,0 11,45 9.999999999999998))")
                .unwrap()
        else {
            panic!("triangle");
        };
        let mut shapes = vec![Shape::Polygon(Polygon::surface(
            SurfaceRing::new(triangle.shell().unwrap().clone(), SurfaceSide::Left),
            Vec::new(),
        ))];
        if let Some(additional) = additional {
            shapes.push(crate::io::parse_wkt(additional).unwrap());
        }
        let sources = SourceCatalog::collect(
            TopologyDomain::Spherical(GeographicFrame::crs84()),
            shapes.iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let events = OriginalEvents::build(&sources).unwrap();
        assert!(super::super::ring_is_simple(
            &events,
            &sources.paths[0],
            &mut vec![false; events.events().len()],
        ));
        drop(sources);
        assert_eq!(events.words().len(), counts.len().checked_add(3).unwrap());
        for word in &events.words()[..3] {
            assert_eq!(
                word.visits().len(),
                2,
                "nonincident retained point cannot split this edge"
            );
        }
        for (word, &count) in events.words()[3..].iter().zip(counts) {
            assert_eq!(
                word.visits().len(),
                count,
                "independent genuine contacts survive"
            );
        }
    }

    #[rstest::rstest]
    #[case::publication_collision(
        "GEOMETRYCOLLECTION(MULTILINESTRING((-20 -10,30 25),(-15 30,25 -20)),POINT(3.754687237396271 8.161572021160993))"
    )]
    #[case::retained_key_collision(
        "GEOMETRYCOLLECTION(MULTILINESTRING((37 11,53 29),(35 27,58 13)),POINT(45.518113074987625 21.290920248978672))"
    )]
    fn published_crossing_xy_is_a_distinct_authored_event(#[case] wkt: &str) {
        let sources = sources(wkt);
        let events = OriginalEvents::build(&sources).unwrap();
        let [a, b, point] = events.words() else {
            panic!("two carriers and one point");
        };
        assert_eq!([a.visits.len(), b.visits.len(), point.visits.len()], [
            3, 3, 1
        ]);
        let crossing = a.visits[1];
        assert_eq!(crossing, b.visits[1]);
        assert_ne!(crossing, point.visits[0]);
        for word in [a, b] {
            assert!(!word.visits.contains(&point.visits[0]));
        }
        assert_eq!(events.event_at_id(crossing).origins(), [
            EventOrigin::Crossing { sources: [0, 1] },
        ]);
        assert_eq!(events.event_at_id(point.visits[0]).origins(), [
            EventOrigin::Point { source: 0 },
        ]);
        assert_eq!(events.events().len(), 6);
    }

    #[test]
    fn coincident_image_does_not_identify_original_events() {
        let sources = sources("GEOMETRYCOLLECTION(POINT(0 0),POINT(1e-322 0))");
        let images = sources
            .points
            .iter()
            .map(|point| {
                publication::site(sources.spherical_frame(), point.point)
                    .unwrap()
                    .ray
            })
            .collect::<Vec<_>>();
        assert_eq!(
            images[0], images[1],
            "fixture must exercise an actual image alias"
        );
        let events = OriginalEvents::build(&sources).unwrap();
        assert_eq!(events.events().len(), 2);
        assert_ne!(events.words()[0].visits, events.words()[1].visits);
        assert!(
            !events
                .predicates()
                .same_direction(
                    events.direction(events.words()[0].visits[0]),
                    events.direction(events.words()[1].visits[0]),
                )
                .unwrap()
        );
    }

    #[rstest::rstest]
    #[case::equatorial_near_miss(
        "GEOMETRYCOLLECTION(LINESTRING(-10 0,10 0),POINT(0 1e-14))",
        false
    )]
    #[case::near_join(
        "GEOMETRYCOLLECTION(LINESTRING(0 11,45 9.999999999999998),POINT(45 10))",
        false
    )]
    #[case::pole("GEOMETRYCOLLECTION(LINESTRING(30 70,-150 80),POINT(0 90))", true)]
    #[case::meridian("GEOMETRYCOLLECTION(LINESTRING(37 0,37 60),POINT(37 30))", true)]
    #[case::opposite_branch("GEOMETRYCOLLECTION(LINESTRING(37 0,37 60),POINT(217 30))", false)]
    #[case::equator("GEOMETRYCOLLECTION(LINESTRING(-10 0,10 0),POINT(0 0))", true)]
    #[case::endpoint("GEOMETRYCOLLECTION(LINESTRING(-10 0,10 0),POINT(-10 0))", true)]
    fn point_words_use_original_incidence(#[case] wkt: &str, #[case] incident: bool) {
        let sources = sources(wkt);
        let events = OriginalEvents::build(&sources).unwrap();
        let [line, point] = events.words() else {
            panic!("line and point");
        };
        assert_eq!(point.visits.len(), 1);
        assert_eq!(line.visits.contains(&point.visits[0]), incident);
        assert!(matches!(point.source(), SourceFragment::Point {
            source: 0
        }));
    }

    #[test]
    fn a_true_t_join_retains_endpoint_role_and_interior_clock_absence() {
        let sources = sources("MULTILINESTRING((-10 0,10 0),(0 0,0 10))");
        let events = OriginalEvents::build(&sources).unwrap();
        let [carrier, branch] = events.words() else {
            panic!("T join");
        };
        assert_eq!(carrier.visits.len(), 3);
        assert_eq!(branch.visits.len(), 2);
        let joint = carrier.visits[1];
        assert_eq!(joint, branch.visits[0]);
        assert_eq!(events.event_at_id(joint).origins(), [
            EventOrigin::Endpoint {
                source: 1,
                end: false
            },
        ]);
        assert_eq!(events.locations(0).nth(1).unwrap().endpoint_clock(), None);
        assert_eq!(
            events.locations(1).next().unwrap().endpoint_clock(),
            Some(0.0)
        );
    }

    #[test]
    fn reversal_multiway_and_shared_occurrences_use_one_true_location() {
        let sources = sources(
            "MULTILINESTRING((-30 0,30 0),(30 0,-30 0),(0 -30,0 30),(-20 -20,20 20),(-10 0,10 0))",
        );
        let events = OriginalEvents::build(&sources).unwrap();
        let words = events.words();
        let [forward, reverse, transverse, ..] = words else {
            panic!("expected the forward, reverse and transverse words");
        };
        assert_eq!(forward.visits.len(), 5);
        assert_eq!(
            reverse.visits,
            forward.visits.iter().copied().rev().collect::<Vec<_>>()
        );
        let &[_, center, ..] = transverse.visits() else {
            panic!("expected a center visit on the transverse word");
        };
        for word in words {
            assert!(word.visits.contains(&center));
        }
        let crossings = events
            .event_at_id(center)
            .origins()
            .iter()
            .filter(|origin| matches!(origin, EventOrigin::Crossing { .. }))
            .count();
        assert_eq!(
            crossings, 7,
            "all non-collinear participant pairs share the same event"
        );
        let mut shared = 0;
        for atom in events.atoms().atoms() {
            if let AtomGeometry::Span(_) = atom.geometry {
                let occurrences = events.atoms().occurrences(atom);
                if occurrences.len() == 3 {
                    let fragments = occurrences
                        .iter()
                        .map(|&occurrence| events.occurrence_at_id(occurrence).fragment)
                        .collect::<BTreeSet<_>>();
                    assert_eq!(fragments, BTreeSet::from([0, 1, 4]));
                    shared += 1;
                }
            }
        }
        assert_eq!(shared, 2);
    }

    #[test]
    fn actual_conditioned_fragments_keep_halfway_clock_and_original_root() {
        let unit = AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let points = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(std::f64::consts::PI, 0.0),
        ];
        let shape = Shape::LineString(LineSeq::segment(points[0], points[1]).unwrap());
        let sources = SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            std::iter::once(&shape),
            CoordinateAxes::XY,
        )
        .unwrap();
        let events = OriginalEvents::build(&sources).unwrap();
        assert!(matches!(events.words(), [
            EventWord {
                source: SourceFragment::Edge {
                    source: 0,
                    section: SourceSection::FirstHalf
                },
                ..
            },
            EventWord {
                source: SourceFragment::Edge {
                    source: 0,
                    section: SourceSection::SecondHalf
                },
                ..
            },
        ]));
        let a = events.locations(0).collect::<Vec<_>>();
        let b = events.locations(1).collect::<Vec<_>>();
        let [a_start, a_end] = a.as_slice() else {
            panic!("expected two locations for carrier A, got {}", a.len());
        };
        let [b_start, b_end] = b.as_slice() else {
            panic!("expected two locations for carrier B, got {}", b.len());
        };
        assert_eq!(events.input_ends(0), [a_start.event(), a_end.event()]);
        assert_eq!(events.input_ends(1), [b_start.event(), b_end.event()]);
        assert_eq!(a_end.event(), b_start.event());
        assert_eq!(a_end.compare(b_start).unwrap(), Ordering::Equal);
        assert_eq!(a_start.compare(b_end).unwrap(), Ordering::Less);
        assert_eq!(
            a.iter()
                .map(CarrierLocation::endpoint_clock)
                .collect::<Vec<_>>(),
            [Some(0.0), Some(0.5)]
        );
        assert_eq!(
            b.iter()
                .map(CarrierLocation::endpoint_clock)
                .collect::<Vec<_>>(),
            [Some(0.5), Some(1.0)]
        );
        assert_eq!(events.event_at_id(a[1].event()).origins(), [
            EventOrigin::Conditioning { source: 0 },
        ]);
        assert_eq!(sources.edges().next().unwrap(), points);
    }

    #[test]
    fn generated_carrier_stations_do_not_claim_angular_clocks() {
        let sources = sources("MULTILINESTRING((-30 0,30 0),(0 -10,0 10))");
        let events = OriginalEvents::build(&sources).unwrap();
        let stations = events.locations(0).collect::<Vec<_>>();
        assert_eq!(stations[1].endpoint_clock(), None);
        assert_eq!(stations[0].compare(&stations[2]).unwrap(), Ordering::Less);
        stations[1]
            .compare(&events.locations(1).nth(1).unwrap())
            .unwrap_err();
    }

    #[test]
    fn true_halfway_point_keeps_its_authored_and_conditioning_roles() {
        let unit = AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let endpoints = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(std::f64::consts::PI, 0.0),
        ];
        let shapes = [
            Shape::LineString(LineSeq::segment(endpoints[0], endpoints[1]).unwrap()),
            Shape::Point(Point::new_raw_xy(std::f64::consts::FRAC_PI_2, 0.0)),
        ];
        let sources = SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            shapes.iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let events = OriginalEvents::build(&sources).unwrap();
        let half = events.words()[2].visits[0];
        assert_eq!(events.words()[0].visits.last(), Some(&half));
        assert_eq!(events.words()[1].visits.first(), Some(&half));
        let roles = events.event_at_id(half).origins();
        assert!(roles.contains(&EventOrigin::Point { source: 0 }));
        assert!(roles.contains(&EventOrigin::Conditioning { source: 0 }));
        assert_eq!(roles.len(), 2);
    }

    #[test]
    fn constant_carrier_retains_both_endpoint_roles_without_choosing_a_clock() {
        let sources = sources("LINESTRING(37 30,37 30)");
        let events = OriginalEvents::build(&sources).unwrap();
        assert_eq!(events.words().len(), 1);
        assert_eq!(events.words()[0].visits.len(), 1);
        let station = events.locations(0).next().unwrap();
        assert_eq!(station.endpoint_clock(), None);
        assert_eq!(events.event_at_id(station.event()).origins(), [
            EventOrigin::Endpoint {
                source: 0,
                end: false
            },
            EventOrigin::Endpoint {
                source: 0,
                end: true
            },
        ]);
        assert_eq!(events.occurrences().len(), 1);
        assert_eq!(events.occurrences()[0].endpoints, [station.event(); 2]);
    }
}
