//! Project forced meridional shell excursions out of the original embedding.
//!
//! Exact interior chords close the residual shell in the proof atlas only.
//! They contract in the native host comparison and cannot publish links,
//! stations, or donors. Retained routes always use original edge IDs.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use super::{Carrier, Lattice, OriginalEvents, RoutedLink, literal_events};
use crate::error::Result;
use crate::geographic::spherical_angles::predicates::Direction;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::topology::spherical::atoms::AtomGeometry;
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::topology::spherical::decomposition::original::{
    HostReview, HostTransport, NodeImageSlots, OriginalAtlas, SectorRetirement,
};
use crate::geometry::topology::spherical::emission::projected_field_parameter_with_work;
use crate::geometry::topology::spherical::graph::original::events::EventOrigin;
use crate::geometry::topology::spherical::graph::original::ring_is_simple;
use crate::geometry::topology::spherical::validity::admit_simple_original_polygons;
use crate::geometry::{ExactRational, Point, same_point, same_topological_coordinate};
use crate::work::Work;

const fn link(source: usize, points: [Point; 2]) -> RoutedLink {
    RoutedLink {
        source,
        points,
        stations: [None, None],
        parameters: [ExactRational::zero(), ExactRational::one()],
    }
}

struct LossInterval {
    sources: Range<usize>,
    cut: [Point; 2],
    ring: usize,
}

#[derive(Clone, Copy)]
enum InteriorStation {
    Transverse([usize; 2]),
    Authored { carrier_record: usize },
}

impl InteriorStation {
    const fn image_scope(self) -> Option<usize> {
        match self {
            Self::Transverse(_) => None,
            Self::Authored { carrier_record } => Some(carrier_record),
        }
    }
}

/// Nominate disjoint maximal runs that return to their mandatory bases.
/// A nested return is part of its enclosing forced run; crossing intervals
/// have no established joint projection.
fn nomination(
    sources: &SourceCatalog,
    grid: &Lattice,
    work: &mut impl Work,
) -> Result<Option<Vec<LossInterval>>> {
    let mut result: Vec<LossInterval> = Vec::new();
    let mut ring = 0_usize;
    for path in &sources.paths {
        work.charge_into_error(1)?;
        let SourcePathKind::Ring { polygon, hole, .. } = path.kind else {
            continue;
        };
        let column = ring;
        ring = ring.wrapping_add(1);
        if hole || sources.polygon_paths(polygon).len() != 1 {
            continue;
        }
        let mut meridian = None;
        let mut bases = BTreeMap::<u64, (usize, Point)>::new();

        for source in path.edges.clone() {
            work.charge_into_error(1)?;
            let [a, b] = path.edge_points(source);
            let first = grid.snap(a, work)?;
            let last = grid.snap(b, work)?;
            let confined = same_topological_coordinate(first.x, last.x)
                && [a, b, first, last]
                    .into_iter()
                    .all(|p| grid.ordinary_area_pin(p))
                && grid.admits_crossing_span([a, b])
                && matches!(Carrier::in_frame(sources.spherical_frame(), [a,b], work)?, Some(c) if c.confined_to_meridian(grid, first.x, work)?);
            if !confined || meridian != Some(first.x) {
                bases.clear();
                meridian = confined.then_some(first.x);
            }
            if !confined {
                continue;
            }
            work.charge_product_into_error(2, bases.len().bit_width() as usize + 1)?;
            let key = |y: f64| if y == 0. { 0 } else { y.to_bits() };
            bases.entry(key(first.y)).or_insert((source, a));
            if let Some(&(start, base)) = bases.get(&key(last.y))
                && !same_point(base, b)
                && start < source
            {
                let interval = start..source.wrapping_add(1);
                while let Some(prior) = result.last() {
                    work.charge_into_error(1)?;
                    if prior.sources.end <= interval.start {
                        break;
                    }
                    if prior.sources.start < interval.start {
                        return Ok(None);
                    }
                    result.pop();
                }
                result.push(LossInterval {
                    sources: interval,
                    cut: [base, b],
                    ring: column,
                });
            }
        }
    }
    Ok(Some(result))
}

/// Compare a source-backed residual sector to the native drawing. None means
/// the proof did not settle the drawing, not that the grid is incompatible.
pub(super) fn project(
    sources: &SourceCatalog,
    grid: &Lattice,
    work: &mut impl Work,
) -> Result<Option<OriginalAtlas>> {
    let Some(losses) = nomination(sources, grid, work)? else {
        return Ok(None);
    };
    if losses.is_empty() {
        return Ok(None);
    }
    let frame = sources.spherical_frame();
    let full = OriginalAtlas::build(sources, work)?;
    work.charge_product_into_error(full.events().events().len(), 1)?;
    let mut visited = vec![false; full.events().events().len()];
    for path in &sources.paths {
        work.charge_into_error((path.edges.len() as u64).wrapping_add(1))?;
        if matches!(path.kind, SourcePathKind::Ring { .. })
            && !ring_is_simple(full.events(), path, &mut visited)
        {
            return Ok(None);
        }
    }
    let Some(winding) = admit_simple_original_polygons(sources, &full, work)? else {
        return Ok(None);
    };
    let predicates = full.events().predicates();
    work.charge_product_into_error(
        sources
            .edge_count()
            .wrapping_add(sources.points.len())
            .wrapping_add(losses.len()),
        1,
    )?;
    let raw_points = sources.points.iter().map(|p| p.point).collect::<Vec<_>>();
    // Node the whole cut set against original support and each other before
    // assigning selected sides. A cut with no interior event or shared span
    // has the same original face along its open interval.
    let mut probe = sources
        .edges()
        .enumerate()
        .map(|(source, points)| link(source, points))
        .collect::<Vec<_>>();
    let first_cut = probe.len();
    probe.extend(
        losses
            .iter()
            .enumerate()
            .map(|(offset, loss)| link(first_cut.wrapping_add(offset), loss.cut)),
    );
    let probe = OriginalEvents::build_routed(frame, probe, &raw_points, work)?;
    let mut cut_atoms = BTreeSet::new();
    let mut cut_directions = Vec::with_capacity(losses.len());
    for (offset, loss) in losses.iter().enumerate() {
        work.charge_into_error(1)?;
        let cut_id = first_cut.wrapping_add(offset);
        #[expect(
            clippy::indexing_slicing,
            reason = "one edge word is issued per probe link, with the appended cut links in loss order"
        )]
        let cut = &probe.words()[cut_id];
        let &[a, b] = cut.visits() else {
            return Ok(None);
        };
        let mut key = [a, b];
        key.sort_unstable();
        charge_lookup(cut_atoms.len(), work)?;
        if !cut_atoms.insert(key) {
            return Ok(None);
        }
        let path_id = sources.admitted_edge_path(loss.sources.start).0;
        for node in [a, b] {
            for origin in probe.event_at_id(node).origins() {
                work.charge_into_error(1)?;
                let EventOrigin::Endpoint { source, .. } = *origin else {
                    return Ok(None);
                };
                if source != cut_id
                    && sources
                        .original_edge_path(source)
                        .is_none_or(|(path, _)| path != path_id)
                {
                    return Ok(None);
                }
            }
        }
        let [a, b] = loss.cut;
        cut_directions.push([
            predicates.original_with_work(frame, a, work)?,
            predicates.original_with_work(frame, b, work)?,
        ]);
    }
    work.charge_product_into_error(cut_directions.len(), 1)?;
    let germs = cut_directions
        .iter()
        .map(|[a, b]| Direction::Half([a, b]))
        .collect::<Vec<_>>();
    for (loss, germ) in losses
        .iter()
        .zip(full.computational_face_germs_with_work(&germs, work)?)
    {
        work.charge_into_error(1)?;
        if !winding.selects(loss.ring, full.semantic_face(germ)) {
            return Ok(None);
        }
    }
    for atom in probe.atoms().atoms() {
        work.charge_into_error(1)?;
        if let AtomGeometry::Span(nodes) = atom.geometry {
            charge_lookup(cut_atoms.len(), work)?;
            if cut_atoms.contains(&nodes) && probe.atoms().occurrences(atom).len() != 1 {
                return Ok(None);
            }
        }
    }

    let mut proof_links = Vec::new();
    let mut image_ends = Vec::new();
    let mut loss_iter = losses.iter().peekable();
    for (source, raw) in sources.edges().enumerate() {
        work.charge_into_error(1)?;
        if let Some(loss) = loss_iter
            .peek()
            .filter(|loss| loss.sources.contains(&source))
        {
            if source == loss.sources.start {
                // Borrow this retired ordinal for proof winding only. The
                // corresponding word has no native or publication link.
                proof_links.push(link(source, loss.cut));
                image_ends.push(None);
            }
            if source.wrapping_add(1) == loss.sources.end {
                loss_iter.next();
            }
            continue;
        }
        let drawn = [grid.snap(raw[0], work)?, grid.snap(raw[1], work)?];
        if same_point(drawn[0], drawn[1])
            || !raw
                .into_iter()
                .chain(drawn)
                .all(|p| grid.ordinary_area_pin(p))
            || !grid.admits_crossing_span(drawn)
        {
            return Ok(None);
        }
        proof_links.push(link(source, raw));
        image_ends.push(Some(drawn));
    }
    let drawn_points = raw_points
        .iter()
        .map(|&p| grid.snap(p, work))
        .collect::<Result<Vec<_>>>()?;
    let proof = OriginalAtlas::from_events(
        OriginalEvents::build_routed(frame, proof_links, &raw_points, work)?,
        work,
    )?;
    let routed = proof
        .events()
        .routed_view()
        .expect("projected original words");
    let proof_events = routed.graph();
    let (drawn_links, ports, contracted) = {
        let mut links = Vec::new();
        let mut ports = Vec::new();
        let mut contracted = BTreeSet::new();
        let predicates = proof_events.predicates();
        let mut images = BTreeMap::new();
        debug_assert_eq!(routed.edge_words().len(), image_ends.len());
        for (word_index, ((word, original), &ends)) in
            routed.edge_words().zip(&image_ends).enumerate()
        {
            work.charge_into_error(1)?;
            let visits = word.visits();
            let Some(ends) = ends else {
                let &[a, b] = visits else {
                    return Ok(None);
                };
                let mut ends = [a, b];
                ends.sort_unstable();
                charge_lookup(contracted.len(), work)?;
                if !contracted.insert(ends) {
                    return Ok(None);
                }
                continue;
            };
            let [first, rest @ .., last] = visits else {
                return Ok(None);
            };
            let raw = original.points;
            let mut previous = (*first, ends[0], ExactRational::zero());
            for (id, endpoint) in rest
                .iter()
                .copied()
                .map(|id| (id, false))
                .chain([(*last, true)])
            {
                work.charge_into_error(1)?;
                let (site, clock) = if endpoint {
                    (ends[1], ExactRational::one())
                } else {
                    let ray = proof_events.direction(id);
                    let event = proof_events.event_at_id(id);
                    // Transverse owners are the exact crossing pair. Authored
                    // owners come from all original endpoint/root incidences;
                    // the current ordered proof word supplies the carrier.
                    let station = match event.origins() {
                        &[EventOrigin::Crossing { sources: pair }]
                            if pair.contains(&word_index)
                                && pair.iter().all(|&index| {
                                    image_ends.get(index).is_some_and(Option::is_some)
                                }) =>
                        {
                            InteriorStation::Transverse(pair)
                        },
                        _ => InteriorStation::Authored {
                            carrier_record: sources.admitted_edge_path(original.source).1.record,
                        },
                    };
                    let key = (id, station.image_scope());
                    charge_lookup(images.len(), work)?;
                    let (site, ray) = match images.entry(key) {
                        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            let admitted = match station {
                                InteriorStation::Transverse(pair) => {
                                    super::crossing::transverse_image(
                                        grid,
                                        predicates,
                                        ray,
                                        frame.longitude().half_period(),
                                        pair.map(|index| routed.link_at(index).points),
                                        work,
                                    )?
                                },
                                InteriorStation::Authored { carrier_record } => {
                                    let Some(site) = super::anchors::authored_anchor_site(
                                        event.origins(),
                                        |index, end| {
                                            let link = routed.links().get(index)?;
                                            #[expect(
                                                clippy::indexing_slicing,
                                                reason = "routed links and optional endpoint images were emitted together"
                                            )]
                                            let [first, last] = image_ends[index]?;
                                            let (vertex, arity) = super::anchors::stored_anchor(
                                                sources,
                                                link.source,
                                                end,
                                            );
                                            Some((vertex, arity, if end { last } else { first }))
                                        },
                                        |source| drawn_points.get(source).copied(),
                                        carrier_record,
                                        work,
                                    )?
                                    else {
                                        return Ok(None);
                                    };
                                    super::crossing::anchored_interior_image(
                                        grid, predicates, ray, site, work,
                                    )?
                                },
                            };
                            let Some(image) = admitted else {
                                return Ok(None);
                            };
                            entry.insert(image)
                        },
                    };
                    let ray = &*ray;
                    let clock = projected_field_parameter_with_work(
                        frame,
                        raw,
                        [0., 1.],
                        || Ok(ray),
                        work,
                    )?;
                    (*site, clock)
                };
                let (before, start, from) = previous;
                if same_point(start, site)
                    || !from.try_cmp_with_work(&clock, work)?.is_lt()
                    || !grid.admits_crossing_span([start, site])
                {
                    return Ok(None);
                }
                ports.push([before, id]);
                links.push(RoutedLink {
                    source: original.source,
                    points: [start, site],
                    stations: [None, None],
                    parameters: [from, clock.try_clone_with_work(work)?],
                });
                previous = (id, site, clock);
            }
        }
        (links, ports, contracted)
    };
    if !raw_points
        .iter()
        .chain(&drawn_points)
        .copied()
        .all(|point| grid.ordinary_area_pin(point))
    {
        return Ok(None);
    }
    let native = OriginalEvents::build_routed(frame, drawn_links, &drawn_points, work)?;
    if !literal_events(&native, work)? {
        return Ok(None);
    }
    work.charge_product_into_error(proof_events.events().len(), 1)?;
    let mut nodes = NodeImageSlots::new(proof_events.events().len());
    let mut bind = |before: u32, after| {
        nodes
            .replace(before as usize, after)
            .is_none_or(|old| old == after)
    };
    let native_view = native.routed_view().expect("native projection is routed");
    for ([a, b], (word, _)) in ports.iter().copied().zip(native_view.edge_words()) {
        work.charge_into_error(1)?;
        let &[p, q] = word.visits() else {
            return Ok(None);
        };
        if !bind(a, p) || !bind(b, q) {
            return Ok(None);
        }
    }
    for (a, b) in routed.point_words().iter().zip(native_view.point_words()) {
        work.charge_into_error(1)?;
        if !bind(a.ends()[0], b.ends()[0]) {
            return Ok(None);
        }
    }
    let Some(nodes) = nodes.finish() else {
        return Ok(None);
    };
    // Distinct base pairs are the only permitted noninjective node images.
    let mut omitted = BTreeSet::new();
    let mut representatives = BTreeSet::new();
    for &[a, b] in &contracted {
        work.charge_into_error(1)?;
        charge_lookup(omitted.len().wrapping_add(representatives.len()), work)?;
        if omitted.contains(&a)
            || representatives.contains(&b)
            || !representatives.insert(a)
            || !omitted.insert(b)
            || nodes.image(a) != nodes.image(b)
        {
            return Ok(None);
        }
    }
    let mut unique = BTreeSet::new();
    for (id, image) in nodes.iter().enumerate() {
        charge_lookup(omitted.len().wrapping_add(unique.len()), work)?;
        if !omitted.contains(&(id as u32)) && !unique.insert(image) {
            return Ok(None);
        }
    }
    let native = OriginalAtlas::from_events(native, work)?;
    if !matches!(
        proof.review_hosts(
            &native,
            &HostTransport {
                nodes: &nodes,
                contracted: &contracted,
                sectors: &SectorRetirement::default(),
                folded: &BTreeSet::new(),
                anchored_folds: &BTreeMap::new(),
                refined: &BTreeMap::new(),
                attachments: &BTreeMap::new(),
                shared_children: &BTreeMap::new(),
                boundary_wire: None,
                sewn: None,
            },
            work,
        )?,
        HostReview::Preserved
    ) {
        return Ok(None);
    }
    Ok(Some(native))
}
