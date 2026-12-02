//! Connected transverse embeddings with one original-backed station per crossing.
//!
//! Original words give the directed partitions and original clocks. The
//! routed fan must preserve the order of those labelled departures.
//! The native route audit excludes all extra contacts.
//! The sewn atlas verifies global face correspondence and point hosts.

use std::collections::{BTreeMap, BTreeSet};

use super::super::LinePin;
use super::anchors::{AnchorVisits, authored_anchor_site, observe_owner, stored_anchor};
use super::boundary_wire::{BoundaryWireCandidate, boundary_wire_candidate};
use super::{Lattice, OriginalEvents, RoutedLink};
use crate::collections::directed_components::DirectedComponents;
use crate::error::{ErrorKind, Result};
use crate::geographic::spherical_angles::predicates::{Direction, Predicates};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering;
use crate::geometry::sources::{OriginalSourceVertex, SourceCatalog, SourcePathKind};
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::topology::spherical::decomposition::original::{
    AttachmentHost, HostDisagreement, HostSide, OriginalAtlas, SectorRetirement,
};
use crate::geometry::topology::spherical::emission::projected_field_parameter_with_work;
use crate::geometry::topology::spherical::graph::SourceFragment;
use crate::geometry::topology::spherical::graph::original::events::{EventOrigin, RoutedEventView};
use crate::geometry::topology::spherical::graph::original::ring_is_simple;
use crate::geometry::topology::spherical::grid_cells::EventCell;
use crate::geometry::types::SurfaceSide;
use crate::geometry::{
    ExactRational, GeometryErrorKind, Point, PointKey, same_point, same_topological_coordinate,
};
use crate::work::Work;

mod aliases;
mod review;
mod source_images;
mod word_routes;
use aliases::OriginalAliases;
use review::{DrawingEvidence, EmbeddingJoin, EmbeddingReview, OriginalEmbedding, SharedChildren};
use source_images::{SiteAdmission, SourceImages, pin_at};

/// An exact transverse ray may supply a literal and a field-clock ray only
/// after it is certified in the common principal lift of both carriers.
pub(super) fn transverse_image(
    grid: &Lattice,
    predicates: &Predicates,
    ray: Direction<'_>,
    half: f64,
    edges: impl IntoIterator<Item = [Point; 2]> + Clone,
    work: &mut impl Work,
) -> Result<Option<(Point, [crate::geometry::ExactDyadic; 3])>> {
    let Some(mut site) = grid.nominate_event_site(ray, work)? else {
        return Ok(None);
    };
    if !grid.ordinary_area_pin(site) {
        return Ok(None);
    }
    let frame = grid.frame();
    let held = !super::super::super::grid_cells::native_window_axes(frame);
    let mut lift = [-half, half];
    for edge in edges.clone() {
        work.charge_into_error(1)?;
        let [x, y] = edge.map(|p| p.x);
        let window = if held {
            if !super::super::super::grid_cells::open_native_sites(frame, &edge, work)? {
                return Ok(None);
            }
            [x.min(y), x.max(y)]
        } else if (x - y).abs() < half {
            [x.min(y), x.max(y)]
        } else {
            // A literal only nominates a signed window. The original event
            // must be strictly on that side of the physical seam before
            // event_cell can rely on the carrier's longitude bounds.
            let frame = grid.frame();
            if frame != crate::geographic::GeographicFrame::crs84() || site.x == 0. {
                return Ok(None);
            }
            let Some(carrier) = super::Carrier::in_frame(frame, edge, work)? else {
                return Ok(None);
            };
            if !carrier.wraps() {
                return Ok(None);
            }
            let seam = predicates.original_with_work(frame, Point::new_raw_xy(half, 0.), work)?;
            let expected = if site.x > 0. {
                ExactSign::Negative
            } else {
                ExactSign::Positive
            };
            if predicates.strict_meridian_side(&seam, ray, work)? != Some(expected) {
                return Ok(None);
            }
            carrier.window_for(site.x)
        };
        lift = [lift[0].max(window[0]), lift[1].min(window[1])];
    }
    if held {
        let Some(owned) = grid.open_event_longitude_image(predicates, ray, lift, site, work)?
        else {
            return Ok(None);
        };
        site = owned;
    } else if grid.event_cell(predicates, ray, lift, site, work)? != EventCell::Certified {
        if let Some(owned) = grid.axis_crossing_site(predicates, ray, edges.clone(), work)? {
            site = owned;
        } else {
            for edge in edges {
                if !super::super::super::grid_cells::open_native_sites(frame, &edge, work)? {
                    return Ok(None);
                }
            }
            let Some(owned) = grid.open_event_longitude_image(predicates, ray, lift, site, work)?
            else {
                return Ok(None);
            };
            site = owned;
        }
    }
    Ok(predicates
        .fixed_event_nomination(ray, work)?
        .map(|ray| (site, ray)))
}

/// Admit a physical cut crossing only for two already authorized wrapped
/// line carriers. A cut hit supplies neither an event nor a source clock.
fn physical_seam_crossing_image(
    grid: &Lattice,
    predicates: &Predicates,
    ray: Direction<'_>,
    edges: [[Point; 2]; 2],
    work: &mut impl Work,
) -> Result<Option<(Point, [crate::geometry::ExactDyadic; 3])>> {
    let frame = grid.frame();
    if frame != crate::geographic::GeographicFrame::crs84() {
        return Ok(None);
    }
    let half = frame.longitude().half_period();
    if edges.iter().any(|[a, b]| (a.x - b.x).abs() <= half) {
        return Ok(None);
    }
    let Some(site) = grid.nominate_event_site(ray, work)? else {
        return Ok(None);
    };
    if !frame.is_literal_seam(site.x) || !grid.certifies_seam_event(ray, site, work)? {
        return Ok(None);
    }
    let seam = predicates.original_with_work(frame, Point::new_raw_xy(half, 0.), work)?;
    let seam = Direction::Original(&seam);
    if predicates.orientation_with_work(Direction::Native([0., 0., 1.]), seam, ray, work)?
        != ExactSign::Zero
        || predicates.dot_with_work(seam, ray, work)? != ExactSign::Positive
    {
        return Ok(None);
    }
    for edge in edges {
        if !matches!(super::Carrier::in_frame(frame,edge,work)?,Some(carrier) if carrier.wraps()) {
            return Ok(None);
        }
    }
    let Some(site) = super::super::canonical_seam_site(frame, grid, site, work)? else {
        return Ok(None);
    };
    Ok(predicates
        .fixed_event_nomination(ray, work)?
        .map(|ray| (site, ray)))
}

/// Reuse the mandatory literal of an admitted stored or explicit anchor,
/// but derive the field-clock ray from the exact original event.
pub(super) fn anchored_interior_image(
    grid: &Lattice,
    predicates: &Predicates,
    ray: Direction<'_>,
    site: Point,
    work: &mut impl Work,
) -> Result<Option<(Point, [crate::geometry::ExactDyadic; 3])>> {
    if !grid.ordinary_area_pin(site) {
        return Ok(None);
    }
    Ok(predicates
        .fixed_event_nomination(ray, work)?
        .map(|ray| (site, ray)))
}

/// Choose one of the two directed endpoint slots from its original end flag.
const fn endpoint([start, finish]: [Point; 2], end: bool) -> Point {
    if end { finish } else { start }
}

enum Station {
    Stored,
    Detached,
    AnchoredInterior {
        source: usize,
        ray: [crate::geometry::ExactDyadic; 3],
    },
    SharedInterior {
        ray: [crate::geometry::ExactDyadic; 3],
    },
    Crossing {
        ray: [crate::geometry::ExactDyadic; 3],
    },
}

/// The literal site and source authority of an original event's image.
struct EventImage {
    site: Point,
    station: Station,
}

/// Image and station rows for one original event bank.
///
/// Rows are complete and in bank order. A later contraction can give two
/// events the same literal site without merging their rows or rekeying them
/// by a routed node ID.
struct OriginalImages(Vec<EventImage>);

impl OriginalImages {
    const fn len(&self) -> usize {
        self.0.len()
    }

    fn rows(&self) -> std::slice::Iter<'_, EventImage> {
        self.0.iter()
    }

    /// Resolve an event ordinal issued by the original graph or its ledger.
    #[expect(
        clippy::indexing_slicing,
        reason = "original event words and roots name an admitted image row in the original bank"
    )]
    fn by_event(&self, id: usize) -> &EventImage {
        &self.0[id]
    }
}

/// Result of the bounded spherical boundary-crossing proof for this drawing.
#[expect(
    clippy::large_enum_variant,
    reason = "a single accepted atlas moves directly into publication; refusal states are never stored in a collection of these outcomes"
)]
pub(super) enum Certification {
    Ready(OriginalAtlas),
    /// A mandatory authored ring endpoint has no legal latitude literal.
    Incompatible,
    /// A mandatory same-site rim needs a face-retirement proof.
    BoundaryQuotient,
    /// The ordinary transverse certificate does not settle this drawing.
    Unresolved,
}

pub(super) fn certify<W: Work>(
    sources: &SourceCatalog,
    grid: &Lattice,
    pins: Option<&[LinePin]>,
    latitudes: &[Option<f64>],
    displaced_roots: &BTreeSet<usize>,
    work: &mut W,
) -> Result<Certification> {
    use super::super::{JointSearch, Participation, SharedAxis, clone_links, repair_joint_links};

    let unknown = Ok(Certification::Unresolved);
    let frame = sources.spherical_frame();
    let half = frame.longitude().half_period();
    let mut has_holes = false;
    for polygon in &sources.polygons {
        work.charge_into_error(1)?;
        has_holes |= polygon.paths.len() > 1;
    }
    let mut has_live_lines = false;
    for path in &sources.paths {
        work.charge_into_error(1)?;
        match path.kind {
            SourcePathKind::Ring {
                interior: Some(_), ..
            } => {},
            // Ordinary stored bends already name two endpoint occurrences
            // in the same path. Genuine line crossings likewise keep
            // distinct edge occurrences, even within one stored path.
            SourcePathKind::Line { .. } => has_live_lines |= !path.edges.is_empty(),
            SourcePathKind::Ring { .. } => return unknown,
        }
    }
    let (source_images, mut turns, has_confinement) =
        match source_images::admit(sources, grid, pins, latitudes, work)? {
            SiteAdmission::Ready {
                images,
                turns,
                has_confinement,
            } => (images, turns, has_confinement),
            SiteAdmission::Incompatible => return Ok(Certification::Incompatible),
            SiteAdmission::BoundaryQuotient => return Ok(Certification::BoundaryQuotient),
            SiteAdmission::Unresolved => return unknown,
        };
    let edges = source_images.edges();
    let point_sites = source_images.point_sites();
    let original = match OriginalEvents::build_with_work(sources, work) {
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
            ) =>
        {
            return unknown;
        },
        other => other?,
    };
    if original.words().len().checked_sub(edges.len()) != Some(point_sites.len()) {
        return unknown;
    }
    work.charge_product_into_error(original.occurrences().len(), 2)?;
    work.charge_product_into_error(original.events().len(), 3)?;
    let mut visited = vec![false; original.events().len()];
    for path in &sources.paths {
        work.charge_into_error(1)?;
        if matches!(path.kind, SourcePathKind::Ring { .. })
            && !ring_is_simple(&original, path, &mut visited)
        {
            return unknown;
        }
    }
    let Some(ledger) =
        super::super::OccurrenceLedger::prepare(&original, edges.len(), point_sites.len(), work)?
    else {
        return unknown;
    };
    // Reuse the original occurrence inventory; an origin recipe alone
    // does not enumerate every carrier at a concurrent event.
    let words = ledger.edge_words();
    let interior_owners = |id: usize| ledger.interior_owners(id);
    let turn_atoms = if turns.len() > 1 {
        Some(super::super::SharedRouteAtoms::new(&original, work)?)
    } else {
        None
    };
    let mut shared_turn_siblings = BTreeSet::new();
    let mut contracted = BTreeSet::new();
    let mut folded = BTreeSet::new();
    let mut anchored_folds = BTreeMap::new();
    let mut classes = if has_confinement || !turns.is_empty() {
        work.charge_product_into_error(original.events().len(), 1)?;
        let mut components = DirectedComponents::new(original.events().len());
        // A confined pin was issued by line admission, and only original
        // lines can turn. The area selector issues one pin per surviving edge.
        let pins = pins.expect("confinement and live line turns require issued pins");
        debug_assert_eq!(pins.len(), sources.edge_count());
        for ((source, path), pin) in sources.edge_paths().zip(pins) {
            work.charge_into_error(1)?;
            let [start_pin, end_pin] = pin.ends();
            let turn = !matches!(pin, LinePin::Confined(_)) && same_point(start_pin, end_pin);
            if !turn && !matches!(pin, LinePin::Confined(_)) {
                continue;
            }
            let word = ledger.edge_word(source);
            let (a, b, tip) = match *word.visits() {
                [a, b] => (a, b, None),
                [a, tip, b] if turn && interior_owners(tip as usize).eq([source]) => {
                    let origins = original.event_at_id(tip).origins();
                    work.charge_product_into_error(origins.len(), 1)?;
                    if origins.is_empty()
                        || !origins
                            .iter()
                            .all(|o| matches!(o, EventOrigin::Point { .. }))
                    {
                        return unknown;
                    }
                    (a, b, Some(tip))
                },
                _ => return unknown,
            };
            let mut ends = [a, b];
            ends.sort_unstable();
            let owners = if let Some(shared) = &turn_atoms
                && turn
                && tip.is_none()
            {
                shared.owners(ends, work)?
            } else {
                None
            };
            for (i, id) in [a, b].into_iter().enumerate() {
                if interior_owners(id as usize).next().is_some() {
                    return unknown;
                }
                let neighbor = if i == 0 {
                    source.checked_sub(1)
                } else {
                    source.checked_add(1)
                }
                .filter(|neighbor| path.edges.contains(neighbor));
                for role in original.event_at_id(id).origins() {
                    work.charge_into_error(1)?;
                    match *role {
                        EventOrigin::Endpoint { source: owner, end } if turn => {
                            if source == owner && end == (i == 1) {
                                continue;
                            }
                            let shares_interval = if let Some(owners) = owners {
                                work.charge_product_into_error(owners.len(), 1)?;
                                let [lo, hi] = ends;
                                owners.iter().any(|&(participant, forward)| {
                                    owner == participant
                                        && id == if forward == end { hi } else { lo }
                                })
                            } else {
                                false
                            };
                            if shares_interval {
                                let pin = pin_at(pins, owner);
                                let [first, last] = pin.ends();
                                if !same_point(first, last)
                                    || matches!(pin, LinePin::Confined(_))
                                    || ledger.edge_word(owner).visits().len() != 2
                                {
                                    return unknown;
                                }
                                continue;
                            }
                            if Some(owner) != neighbor || end != (i == 0) {
                                return unknown;
                            }
                            let [first, last] = pin_at(pins, owner).ends();
                            if same_point(first, last) {
                                return unknown;
                            }
                        },
                        EventOrigin::Endpoint { source: owner, .. }
                            if path.edges.contains(&owner) => {},
                        EventOrigin::Point { .. } if !turn => {},
                        EventOrigin::Endpoint { .. }
                        | EventOrigin::Point { .. }
                        | EventOrigin::Conditioning { .. }
                        | EventOrigin::Crossing { .. } => return unknown,
                    }
                }
            }
            if turn {
                charge_lookup(folded.len(), work)?;
                if let Some(tip) = tip {
                    // These are distinct exact source atoms meeting at an
                    // authored mark, not an optional station on one atom.
                    for (side, endpoint) in [a, b].into_iter().enumerate() {
                        let mut atom = [endpoint, tip];
                        atom.sort_unstable();
                        charge_lookup(anchored_folds.len(), work)?;
                        if anchored_folds.insert(atom, (tip, side == 0)).is_some() {
                            return unknown;
                        }
                    }
                } else if !folded.insert(ends) {
                    if owners.is_none() {
                        return unknown;
                    }
                    charge_lookup(shared_turn_siblings.len(), work)?;
                    shared_turn_siblings.insert(source);
                    continue;
                }
            } else {
                charge_lookup(contracted.len(), work)?;
                if !contracted.insert(ends) {
                    return unknown;
                }
            }
            if !components.join_charging_rewrites(a as usize, b as usize, work)? {
                return unknown;
            }
        }
        OriginalAliases::from_components(components, work)?
    } else {
        OriginalAliases::default()
    };
    // Distinct stored owners may meet here only through an actual common
    // original atom ending at their respective vertices. A grid collision
    // or an unrelated crossing never makes a stored record eligible.
    let mut shared_ends: BTreeMap<u32, Vec<BTreeSet<OriginalSourceVertex>>> = BTreeMap::new();
    let atoms = original.atoms();
    for atom in atoms.atoms() {
        work.charge_into_error(1)?;
        let super::super::super::atoms::AtomGeometry::Span(ends) = atom.geometry else {
            continue;
        };
        let uses = atoms.occurrences(atom);
        if uses.len() < 2 {
            continue;
        }
        let mut at_ends = [BTreeSet::new(), BTreeSet::new()];
        for &occurrence in uses {
            work.charge_into_error(1)?;
            let (_, word) = original.occurrence_with_word(occurrence);
            let SourceFragment::Edge { source, .. } = word.source() else {
                continue;
            };
            let (_, path) = sources.admitted_edge_path(source);
            let [first, last] = word.ends();
            for (id, owners) in ends.into_iter().zip(&mut at_ends) {
                if id == first || id == last {
                    charge_lookup(owners.len(), work)?;
                    owners.insert(OriginalSourceVertex {
                        record: path.record,
                        vertex: path.endpoint_vertex(source, id == last),
                    });
                }
            }
        }
        for (id, owners) in ends.into_iter().zip(at_ends) {
            if owners.len() > 1 {
                charge_lookup(shared_ends.len(), work)?;
                shared_ends.entry(id).or_default().push(owners);
            }
        }
    }
    let mut images = Vec::with_capacity(original.events().len());
    let mut seen = BTreeMap::new();
    let mut collisions = Vec::new();
    let frame = sources.spherical_frame();
    let predicates = original.predicates();
    let mut incident = Vec::new();
    for (id, event) in original.events().iter().enumerate() {
        work.charge_into_error(1)?;
        let mut stored: Option<(OriginalSourceVertex, Point, AnchorVisits)> = None;
        let mut other_stored = BTreeMap::new();
        let mut crossing = false;
        incident.clear();
        work.charge_product_into_error(ledger.owners(id).len(), 1)?;
        incident.extend(interior_owners(id));
        let mut root_site = None;
        for &role in event.origins() {
            work.charge_into_error(1)?;
            match role {
                EventOrigin::Point { source } => {
                    let site = source_images.point(source);
                    if root_site.is_some_and(|before| !same_point(before, site)) {
                        return unknown;
                    }
                    root_site = Some(site);
                },
                EventOrigin::Endpoint { source, end } => {
                    let (owner, arity) = stored_anchor(sources, source, end);
                    let site = endpoint(source_images.snapped(source), end);
                    if let Some((prior, literal, visits)) = &mut stored {
                        if !same_point(*literal, site) {
                            return unknown;
                        }
                        if *prior == owner {
                            if !visits.observe(arity) {
                                return unknown;
                            }
                        } else {
                            charge_lookup(other_stored.len(), work)?;
                            if !observe_owner(&mut other_stored, owner, arity) {
                                return unknown;
                            }
                        }
                    } else {
                        stored = Some((owner, site, AnchorVisits::first(arity)));
                    }
                },
                EventOrigin::Conditioning { .. } => return unknown,
                EventOrigin::Crossing { sources } => {
                    for source in sources {
                        charge_lookup(incident.len(), work)?;
                        if incident.binary_search(&source).is_err() {
                            return unknown;
                        }
                    }
                    crossing = true;
                },
            }
        }
        if !other_stored.is_empty() {
            work.charge_product_into_error(other_stored.len(), 1)?;
            let Some((primary, _, visits)) = stored else {
                return unknown;
            };
            if crossing
                || !incident.is_empty()
                || !visits.is_complete()
                || !other_stored
                    .values()
                    .copied()
                    .all(AnchorVisits::is_complete)
            {
                return unknown;
            }
            // The two authored ends of a returning line already share
            // this exact original event. Neither needs a shared rim atom
            // to justify its departure, and neither becomes a rim owner.
            let returning_ends = visits.is_terminal()
                && other_stored.len() == 1
                && other_stored
                    .iter()
                    .all(|(owner, visits)| owner.record == primary.record && visits.is_terminal());
            if !returning_ends {
                let Some(atoms) = shared_ends.get(&(id as u32)) else {
                    return unknown;
                };
                let mut jointly_backed = false;
                for owners in atoms {
                    work.charge_product_into_error(
                        other_stored.len().wrapping_add(1),
                        (owners.len().bit_width() as usize).wrapping_add(1),
                    )?;
                    // A shared atom anchors its actual owners, not every
                    // other stored occurrence at this exact original node.
                    // Those departures still need their own endpoint arity and
                    // the complete native owner/fan comparison below.
                    if std::iter::once(&primary)
                        .chain(other_stored.keys())
                        .filter(|owner| owners.contains(owner))
                        .nth(1)
                        .is_some()
                    {
                        jointly_backed = true;
                        break;
                    }
                }
                if !jointly_backed {
                    return unknown;
                }
            }
        }
        let (site, station) = match (stored, crossing, incident.as_slice()) {
            (None, false, []) => {
                let Some(site) = root_site else {
                    return unknown;
                };
                (site, Station::Detached)
            },
            (Some((_, site, visits)), false, []) if visits.is_complete() => (site, Station::Stored),
            (_, false, &[source]) => {
                let interior_record = sources.admitted_edge_path(source).1.record;
                let Some(site) = authored_anchor_site(
                    event.origins(),
                    |owner, end| {
                        let (vertex, arity) = stored_anchor(sources, owner, end);
                        Some((vertex, arity, endpoint(source_images.snapped(owner), end)))
                    },
                    |root| point_sites.get(root).copied(),
                    interior_record,
                    work,
                )?
                else {
                    return unknown;
                };
                let Some((site, ray)) = anchored_interior_image(
                    grid,
                    predicates,
                    original.direction(id as u32),
                    site,
                    work,
                )?
                else {
                    return unknown;
                };
                (site, Station::AnchoredInterior { source, ray })
            },
            (None, false, incident) if incident.len() > 1 => {
                let Some(site) = root_site else {
                    return unknown;
                };
                // A Point can bind an existing shared station, not create
                // a shared run out of several unrelated source germs.
                let mut sides = None;
                for &source in incident {
                    let (_, path) = sources.admitted_edge_path(source);
                    if !matches!(path.kind, SourcePathKind::Line { .. }) {
                        return unknown;
                    }
                    let mut adjacent = None;
                    for &[previous, middle, next] in
                        ledger.edge_word(source).visits().array_windows()
                    {
                        work.charge_into_error(1)?;
                        if middle as usize == id {
                            let mut pair = [previous, next];
                            pair.sort_unstable();
                            adjacent = Some(pair);
                            break;
                        }
                    }
                    let Some(pair) = adjacent else {
                        return unknown;
                    };
                    if sides.replace(pair).is_some_and(|previous| previous != pair) {
                        return unknown;
                    }
                }
                let Some((site, ray)) = anchored_interior_image(
                    grid,
                    predicates,
                    original.direction(id as u32),
                    site,
                    work,
                )?
                else {
                    return unknown;
                };
                (site, Station::SharedInterior { ray })
            },
            (None, true, incident) if incident.len() >= 2 => {
                let mut paths = BTreeSet::new();
                let mut all_lines = true;
                for &source in incident {
                    charge_lookup(paths.len(), work)?;
                    let (id, path) = sources.admitted_edge_path(source);
                    let line = matches!(path.kind, SourcePathKind::Line { .. });
                    all_lines &= line;
                    if !paths.insert(id) && !line {
                        return unknown;
                    }
                }
                let event_ray = original.direction(id as u32);
                let mut image = transverse_image(
                    grid,
                    predicates,
                    event_ray,
                    half,
                    incident.iter().map(|&source| source_images.edge(source)),
                    work,
                )?;
                if image.is_none()
                    && let &[a, b] = incident
                    && all_lines
                {
                    image = physical_seam_crossing_image(
                        grid,
                        predicates,
                        event_ray,
                        [source_images.edge(a), source_images.edge(b)],
                        work,
                    )?;
                }
                let Some((site, ray)) = image else {
                    return unknown;
                };
                (site, Station::Crossing { ray })
            },
            _ => return unknown,
        };
        if root_site.is_some_and(|root| !same_point(root, site)) {
            return unknown;
        }
        charge_lookup(seen.len(), work)?;
        let class = classes.representative(id);
        if *seen.entry(PointKey::new(site)).or_insert(class) != class {
            work.charge_into_error(1)?;
            collisions.push(id);
        }
        images.push(EventImage { site, station });
    }
    let images = OriginalImages(images);
    // A matching pair of complete, forced intervals authorizes only
    // their two drawn end identifications. Original event IDs, words and
    // endpoint clocks remain independent.
    let mut sewn = None;
    'nominate: {
        if let &[a, b] = collisions.as_slice()
            && !classes.is_materialized()
        {
            let [a, b] = [images.by_event(a).site, images.by_event(b).site];
            if same_topological_coordinate(a.x, b.x) {
                break 'nominate;
            }
            let pins = if a.x < b.x { [a, b] } else { [b, a] };
            let mut pair = Vec::new();
            let mut has_rim = false;
            for (source, (edge, word)) in edges.iter().zip(words).enumerate() {
                work.charge_into_error(1)?;
                let &[x, y] = word.visits() else {
                    continue;
                };
                let [u, v] = [x, y].map(|id| images.by_event(id as usize).site);
                let (ends, ends_sites) = if u.x > v.x {
                    ([y, x], [v, u])
                } else {
                    ([x, y], [u, v])
                };
                if !ends_sites
                    .into_iter()
                    .zip(pins)
                    .all(|(a, b)| same_point(a, b))
                {
                    continue;
                }
                let Some(carrier) = super::Carrier::in_frame(frame, *edge, work)? else {
                    break 'nominate;
                };
                if !carrier.forces_equatorial_span(grid, pins, work)? {
                    break 'nominate;
                }
                let (_, path) = sources.admitted_edge_path(source);
                has_rim |= matches!(path.kind, SourcePathKind::Ring { .. });
                if pair.len() == 2 {
                    break 'nominate;
                }
                work.charge_into_error(1)?;
                pair.push(ends);
            }
            if let &[first, second] = pair.as_slice()
                && has_rim
                && first.into_iter().zip(second).all(|(r, w)| r != w)
            {
                let mut aliases = [(0, 0, 0); 2];
                for (alias, (r, w)) in aliases.iter_mut().zip(first.into_iter().zip(second)) {
                    let key = PointKey::new(images.by_event(r as usize).site);
                    charge_lookup(seen.len(), work)?;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "all admitted event literal keys have the first-event representative"
                    )]
                    let rep = seen[&key];
                    if rep != r as usize && rep != w as usize {
                        break 'nominate;
                    }
                    *alias = (r, w, rep);
                }
                classes.materialize_identity(images.len(), work)?;
                for (r, w, rep) in aliases {
                    classes.rebind(r as usize, rep);
                    classes.rebind(w as usize, rep);
                }
                sewn = Some([first, second]);
                collisions.clear();
            }
        }
    }
    let mut contact_contractions = BTreeSet::new();
    let mut crossing_contractions = BTreeSet::new();
    let mut forced_apices = BTreeMap::new();
    let mut contact_donors = BTreeMap::new();
    let mut glued = BTreeSet::new();
    let mut meridian_column = None;
    let mut hosted_roots = BTreeSet::new();
    if !collisions.is_empty() {
        let joined = classes.contact_exclusions(images.len(), work)?;
        // A common literal only nominates a run. The original directed
        // word must own every member consecutively before we contract it.
        let mut runs = BTreeMap::<usize, Vec<u32>>::new();
        for id in collisions {
            let site = images.by_event(id).site;
            charge_lookup(seen.len(), work)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "a collision was recorded only after its literal's representative was seen"
            )]
            let prior = seen[&PointKey::new(site)];
            if !joined.disjoint_pair(prior, id) || !grid.ordinary_area_pin(site) {
                return unknown;
            }
            charge_lookup(runs.len(), work)?;
            work.charge_into_error(2)?;
            runs.entry(prior)
                .or_insert_with(|| vec![prior as u32])
                .push(id as u32);
        }
        for (prior, members) in runs {
            let site = images.by_event(prior).site;
            work.charge_product_into_error(members.len(), 1)?;
            // A single authored ring corner between two proper crossings
            // can close a mandatory one-cell fringe. Other mixed roots keep
            // the ordinary contact rules.
            let apex = if !has_live_lines && members.len() == 3 {
                let mut stored = members
                    .iter()
                    .copied()
                    .filter(|&id| matches!(images.by_event(id as usize).station, Station::Stored));
                let tip = stored.next();
                tip.filter(|_| {
                    stored.next().is_none()
                        && members
                            .iter()
                            .filter(|&&id| {
                                matches!(
                                    images.by_event(id as usize).station,
                                    Station::Crossing { .. }
                                )
                            })
                            .count()
                            == 2
                })
            } else {
                None
            };
            if apex.is_some()
                || members.iter().all(|&id| {
                    matches!(
                        images.by_event(id as usize).station,
                        Station::Crossing { .. } | Station::Detached
                    )
                }) && members.iter().any(|&id| {
                    matches!(
                        images.by_event(id as usize).station,
                        Station::Crossing { .. }
                    )
                })
            {
                // Detached roots can only be nominated here. The original
                // face owner must discharge each before any drawing review.
                work.charge_product_into_error(members.len(), 2)?;
                let crossings = members
                    .iter()
                    .copied()
                    .filter(|&id| {
                        matches!(
                            images.by_event(id as usize).station,
                            Station::Crossing { .. }
                        )
                    })
                    .collect::<Vec<_>>();
                if crossings.len() < 2 {
                    return unknown;
                }
                let Some(cluster) = closed_contact_word(
                    frame,
                    grid,
                    &original,
                    &ledger,
                    &source_images,
                    &images,
                    site,
                    if apex.is_some() { &members } else { &crossings },
                    apex,
                    work,
                )?
                else {
                    return unknown;
                };
                if let Some(tip) = apex {
                    charge_lookup(forced_apices.len(), work)?;
                    work.charge_product_into_error(cluster.intervals.len(), 1)?;
                    forced_apices.insert(tip, cluster.intervals.clone());
                }
                for pair in cluster.intervals {
                    charge_lookup(
                        contact_contractions
                            .len()
                            .wrapping_add(crossing_contractions.len())
                            .wrapping_add(contracted.len()),
                        work,
                    )?;
                    contact_contractions.insert(pair);
                    crossing_contractions.insert(pair);
                    contracted.insert(pair);
                }
                if !super::super::merge_source_site_clocks(
                    &cluster.donors,
                    &mut contact_donors,
                    work,
                )? {
                    return unknown;
                }
                for member in members {
                    charge_lookup(glued.len(), work)?;
                    classes.rebind(member as usize, prior);
                    glued.insert(member as usize);
                    if matches!(images.by_event(member as usize).station, Station::Detached) {
                        if displaced_attachment_root(&original, member, displaced_roots, work)? {
                            return unknown;
                        }
                        charge_lookup(hosted_roots.len(), work)?;
                        hosted_roots.insert(member);
                    }
                }
                continue;
            }
            if members
                .iter()
                .all(|&id| matches!(images.by_event(id as usize).station, Station::Stored))
            {
                let mut paired = false;
                if forced_meridian_endpoint_owners(
                    frame,
                    grid,
                    &original,
                    &source_images,
                    &images,
                    &members,
                    work,
                )?
                .is_some()
                {
                    paired = true;
                } else if let &[a, b] = members.as_slice() {
                    for &source in ledger.owners(a as usize) {
                        work.charge_into_error(1)?;
                        let &[lo, hi] = ledger.edge_word(source).visits() else {
                            continue;
                        };
                        if [lo.min(hi), lo.max(hi)] != [a.min(b), a.max(b)] {
                            continue;
                        }
                        let Some(carrier) =
                            super::Carrier::in_frame(frame, source_images.edge(source), work)?
                        else {
                            continue;
                        };
                        if carrier.fixed_meridian().is_some()
                            && carrier.confined_to_site(grid, site, work)?
                        {
                            charge_lookup(
                                contracted.len().wrapping_add(contact_contractions.len()),
                                work,
                            )?;
                            contracted.insert([a.min(b), a.max(b)]);
                            contact_contractions.insert([a.min(b), a.max(b)]);
                            paired = true;
                            break;
                        }
                    }
                }
                if paired {
                    if meridian_column
                        .replace(site.x)
                        .is_some_and(|x| !same_topological_coordinate(x, site.x))
                    {
                        return unknown;
                    }
                    for member in members {
                        work.charge_into_error(1)?;
                        classes.rebind(member as usize, prior);
                    }
                    continue;
                }
            }
            let Station::AnchoredInterior { source, .. } = &images.by_event(prior).station else {
                return unknown;
            };
            let source = *source;
            for &member in &members {
                work.charge_into_error(1)?;
                if !matches!(images.by_event(member as usize).station, Station::AnchoredInterior { source: owner, .. } if owner == source)
                {
                    return unknown;
                }
            }
            let word = ledger.edge_word(source).visits();
            let mut start = None;
            for (i, event) in word.iter().enumerate() {
                charge_lookup(members.len(), work)?;
                if members.binary_search(event).is_ok() {
                    start = Some(i);
                    break;
                }
            }
            let Some(run) = start.and_then(|i| word.get(i..)?.get(..members.len())) else {
                return unknown;
            };
            for event in run {
                charge_lookup(members.len(), work)?;
                if members.binary_search(event).is_err() {
                    return unknown;
                }
            }
            let &[first, .., last] = run else {
                return unknown;
            };
            let directed = [first, last];
            let authored = |event: u32, work: &mut W| -> Result<Option<Point>> {
                for origin in original.event_at_id(event).origins() {
                    work.charge_into_error(1)?;
                    match *origin {
                        EventOrigin::Endpoint { source, end } => {
                            return Ok(Some(endpoint(source_images.edge(source), end)));
                        },
                        EventOrigin::Point { source } => {
                            return Ok(Some(sources.admitted_point_record(source).point));
                        },
                        EventOrigin::Conditioning { .. } | EventOrigin::Crossing { .. } => {},
                    }
                }
                Ok(None)
            };
            let (Some(a), Some(b)) = (authored(first, work)?, authored(last, work)?) else {
                return unknown;
            };
            let Some(carrier) = super::Carrier::in_frame(frame, source_images.edge(source), work)?
            else {
                return unknown;
            };
            if carrier.wraps()
                || !super::super::confined_authored_interval(
                    frame,
                    grid,
                    &carrier,
                    site,
                    [a, b],
                    directed.map(|event| {
                        super::super::VisitLimit::Direction(original.direction(event))
                    }),
                    work,
                )?
            {
                return unknown;
            }
            let winner = super::super::closest_original_contact(
                &original,
                frame,
                site,
                run.iter().copied(),
                work,
            )?;
            let Station::AnchoredInterior { ray, .. } = &images.by_event(winner as usize).station
            else {
                unreachable!()
            };
            let clock = projected_field_parameter_with_work(
                frame,
                source_images.edge(source),
                [0., 1.],
                || Ok(ray),
                work,
            )?;
            charge_lookup(contact_donors.len(), work)?;
            contact_donors.insert((source, PointKey::new(site)), clock);
            for &pair in run.array_windows::<2>() {
                let mut pair = pair;
                pair.sort_unstable();
                charge_lookup(contact_contractions.len(), work)?;
                contact_contractions.insert(pair);
                charge_lookup(contracted.len(), work)?;
                contracted.insert(pair);
            }
            work.charge_product_into_error(members.len(), 1)?;
            for id in members {
                classes.rebind(id as usize, prior);
            }
        }
    }
    if !shared_turn_siblings.is_empty() {
        work.charge_product_into_error(
            turns.len(),
            (shared_turn_siblings.len().bit_width() as usize).wrapping_add(1),
        )?;
        turns.retain(|source| !shared_turn_siblings.contains(source));
    }
    // A genuine mark already partitions the directed word into both
    // trips. Its image must leave the common endpoint cell.
    if !anchored_folds.is_empty() {
        let mut pending = Vec::new();
        for &source in &turns {
            work.charge_into_error(1)?;
            match ledger.edge_word(source).visits() {
                &[a, tip, b] => {
                    if !same_point(
                        images.by_event(a as usize).site,
                        images.by_event(b as usize).site,
                    ) || same_point(
                        images.by_event(a as usize).site,
                        images.by_event(tip as usize).site,
                    ) {
                        return unknown;
                    }
                },
                _ => pending.push(source),
            }
        }
        turns = pending;
    }
    let Some(mut links) = word_routes::prepare(
        frame,
        &original,
        &ledger,
        edges,
        &images,
        &contact_contractions,
        &glued,
        work,
    )?
    else {
        return unknown;
    };
    work.charge_product_into_error(original.words().len(), 8)?;
    let before = OriginalAtlas::from_events(original, work)?;
    let Some(sectors) = super::quotient::closed_contact_sectors(
        sources,
        &before,
        grid,
        &hosted_roots,
        &crossing_contractions,
        &forced_apices,
        |id| images.by_event(id as usize).site,
        work,
    )?
    else {
        return unknown;
    };
    let attachment_route = AttachmentRoute {
        grid,
        before: &before,
        source_images: &source_images,
        images: &images,
        sectors: &sectors,
        displaced_roots,
    };
    let mut induced_hosts = BTreeMap::new();
    // An unfilled turn is skipped by line preparation at its own link.
    // It does not suspend the original visit obligations of other links.
    if has_live_lines
        && !prepare_line_attachments(
            sources,
            &attachment_route,
            &mut links,
            &mut induced_hosts,
            work,
        )?
    {
        return unknown;
    }
    if !turns.is_empty() {
        prepare_required_turn_tips(
            sources,
            &attachment_route,
            &mut links,
            &mut turns,
            &mut induced_hosts,
            work,
        )?;
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "routed source ordinals address the complete original edge words before any splitting"
    )]
    let complete_word = |source: usize| before.events().words()[source].visits().len() == 2;
    // A contained rim can meet the interior of another rim without
    // coalescing any authored endpoints. Nominate only a positive overlap
    // between complete fixed-meridian visits; the atlas must still prove
    // their sides and the two successor joins.
    if meridian_column.is_none()
        && sewn.is_none()
        && !has_live_lines
        && !has_holes
        && sources.polygons.len() > 1
        && turns.is_empty()
        && induced_hosts.is_empty()
    {
        let mut intervals = Vec::new();
        for link in &links {
            work.charge_into_error(1)?;
            let [a, b] = link.points;
            if !same_topological_coordinate(a.x, b.x)
                || same_topological_coordinate(a.y, b.y)
                || !complete_word(link.source)
            {
                continue;
            }
            if let Some(carrier) =
                super::Carrier::in_frame(frame, source_images.edge(link.source), work)?
                && carrier.fixed_meridian_support(grid, link.points, work)?
            {
                intervals.push((a.x, a.y.min(b.y), a.y.max(b.y)));
            }
        }
        ordering::try_sort_by_with_work(&mut intervals, work, |a, b, _| {
            Ok(a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)))
        })?;
        let mut prior: Option<(f64, f64)> = None;
        for (column, lo, hi) in intervals {
            work.charge_into_error(1)?;
            let max = if let Some((x, end)) = prior
                && same_topological_coordinate(x, column)
            {
                if lo < end {
                    if meridian_column.is_some_and(|x| !same_topological_coordinate(x, column)) {
                        meridian_column = None;
                        break;
                    }
                    meridian_column = Some(column);
                }
                hi.max(end)
            } else {
                hi
            };
            prior = Some((column, max));
        }
    }
    let mut equatorial_children = None;
    if meridian_column.is_none()
        && sewn.is_none()
        && !has_live_lines
        && !has_holes
        && sources.polygons.len() == 2
        && turns.is_empty()
        && induced_hosts.is_empty()
    {
        let mut row = Vec::new();
        for link in &links {
            work.charge_into_error(1)?;
            let [a, b] = link.points;
            if a.y == 0. && b.y == 0. && !same_topological_coordinate(a.x, b.x) {
                if row.len() == 2 {
                    row.clear();
                    break;
                }
                row.push(link);
            }
        }
        if let &[a, b] = row.as_slice() {
            let ordered = |link: &RoutedLink| {
                let [first, last] = link.points;
                if first.x > last.x {
                    [last, first]
                } else {
                    [first, last]
                }
            };
            for (outer, inner) in [(a, b), (b, a)] {
                let [lo, hi] = ordered(outer);
                let [start, end] = ordered(inner);
                if !(lo.x < start.x
                    && end.x < hi.x
                    && complete_word(outer.source)
                    && complete_word(inner.source))
                {
                    continue;
                }
                work.charge_product_into_error(2, 1)?;
                if let (Some(outer_carrier), Some(inner_carrier)) = (
                    super::Carrier::in_frame(frame, source_images.edge(outer.source), work)?,
                    super::Carrier::in_frame(frame, source_images.edge(inner.source), work)?,
                ) {
                    // Prepare on a copy of only the two nominated links.
                    // Failed support or knot proof leaves the old drawing intact.
                    let pair = vec![
                        (super::super::clone_link(outer, work)?, &outer_carrier),
                        (super::super::clone_link(inner, work)?, &inner_carrier),
                    ];
                    equatorial_children = super::super::subdivide_shared_axis(
                        SharedAxis::Equator,
                        before.events(),
                        grid,
                        pair,
                        work,
                    )?;
                }
            }
        }
    }
    let mut shared_children = BTreeMap::new();
    let axis = meridian_column
        .map(SharedAxis::Meridian)
        .or_else(|| equatorial_children.as_ref().map(|_| SharedAxis::Equator));
    if let Some(axis) = axis {
        if sewn.is_some() || !induced_hosts.is_empty() || !turns.is_empty() {
            return unknown;
        }
        let mut carriers = Vec::new();
        if meridian_column.is_some() {
            for &edge in edges {
                work.charge_into_error(1)?;
                carriers.push(super::Carrier::in_frame(frame, edge, work)?);
            }
        }
        let mut shared_links = Vec::new();
        let mut outside = Vec::new();
        for link in links {
            work.charge_into_error(1)?;
            let [first, last] = link.points;
            if !same_topological_coordinate(axis.along(first), axis.along(last))
                && link.points.iter().all(|&p| axis.contains(p))
            {
                if equatorial_children.is_some() {
                    continue;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "meridian carriers were prepared in original routed-source order"
                )]
                let candidate = &carriers[link.source];
                let Some(carrier) = candidate.as_ref() else {
                    return unknown;
                };
                shared_links.push((link, carrier));
            } else {
                outside.push(link);
            }
        }
        let children = if let Some(children) = equatorial_children {
            children
        } else if let Some(children) =
            super::super::subdivide_shared_axis(axis, before.events(), grid, shared_links, work)?
        {
            children
        } else {
            return unknown;
        };
        let Some(children_with_parents) = shared_axis_parents(&children, work)? else {
            return unknown;
        };
        shared_children = children_with_parents;
        outside.extend(children);
        ordering::try_sort_by_with_work(&mut outside, work, |a, b, work| {
            let order = a.source.cmp(&b.source);
            if order.is_eq() {
                a.parameters[0].try_cmp_with_work(&b.parameters[0], work)
            } else {
                Ok(order)
            }
        })?;
        links = outside;
    }
    let candidate = match OriginalEvents::build_routed(frame, links, point_sites, work) {
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
            ) =>
        {
            return unknown;
        },
        other => other?,
    };
    let admission = if has_holes {
        let Some(admitted) = super::admit_simple_original_polygons(sources, &before, work)? else {
            return unknown;
        };
        Some(admitted)
    } else {
        None
    };
    let original_embedding = OriginalEmbedding {
        atlas: &before,
        sites: &seen,
        aliases: &classes,
        contracted: &contracted,
        sectors: &sectors,
        folded: &folded,
        anchored_folds: &anchored_folds,
    };
    let review = |candidate,
                  refinements: &BTreeMap<[u32; 2], Vec<PointKey>>,
                  mut attachments: RimAttachments,
                  induced_hosts: &BTreeMap<PointKey, AttachmentHost>,
                  fold_clocks: &super::super::SourceSiteClocks,
                  work: &mut _| {
        if !fold_clocks.is_empty()
            && !super::super::merge_source_site_clocks(fold_clocks, &mut attachments.clocks, work)?
        {
            return Ok(EmbeddingReview::Unresolved);
        }
        let clocks = if attachments.clocks.is_empty() {
            &contact_donors
        } else {
            if !super::super::merge_source_site_clocks(
                &contact_donors,
                &mut attachments.clocks,
                work,
            )? {
                return Ok(EmbeddingReview::Unresolved);
            }
            &attachments.clocks
        };
        let candidate = super::super::bind_joint_run_donors(candidate, clocks, work)?;
        original_embedding.review(
            candidate,
            DrawingEvidence {
                refinements,
                induced_hosts,
                attachments,
                shared_children: &shared_children,
                join: sewn.map_or(EmbeddingJoin::Ordinary, EmbeddingJoin::Sewn),
            },
            work,
        )
    };
    // Re-attribute every rejected drawing against the same original atlas,
    // including a loss of an occupied piece after an earlier edit.
    let mut original_labels = None;
    let mut diagnose = |candidate: OriginalEvents,
                        retry,
                        induced_hosts: &BTreeMap<PointKey, AttachmentHost>,
                        fold_clocks: &super::super::SourceSiteClocks,
                        work: &mut W|
     -> Result<DrawingReview> {
        let drawn = candidate
            .routed_view()
            .expect("candidate was built from routed links");
        let knots = if retry || !induced_hosts.is_empty() || !shared_children.is_empty() {
            let Some(knots) = refinement_literals(drawn.links(), work)? else {
                return Ok(DrawingReview::Blocked);
            };
            knots
        } else {
            BTreeMap::new()
        };
        if !native_words_match(drawn, pins, work)? {
            if !retry
                && let Some(admission) = &admission
                && let Some(attachments) = forced_rim_attachments(
                    sources, grid, &before, admission, drawn, &seen, pins, work,
                )?
            {
                return Ok(
                    match review(
                        candidate,
                        &knots,
                        attachments,
                        induced_hosts,
                        fold_clocks,
                        work,
                    )? {
                        EmbeddingReview::Accepted(atlas) => DrawingReview::Accepted(atlas),
                        EmbeddingReview::HostDisagreement(..) | EmbeddingReview::Unresolved => {
                            DrawingReview::Blocked
                        },
                    },
                );
            }
            let mut conflicts = native_conflicts(
                sources,
                &source_images,
                grid,
                drawn,
                pins,
                has_live_lines,
                work,
            )?;
            if !conflicts.is_empty() || has_live_lines {
                return Ok(DrawingReview::Rejected(candidate, conflicts));
            }
            let nominations = super::loss::retraced_shell_links(sources, drawn, work)?;
            if nominations.is_empty() {
                return Ok(DrawingReview::Rejected(candidate, conflicts));
            }
            let lost = OriginalAtlas::from_events(candidate, work)?;
            let original_labels = match &mut original_labels {
                Some(labels) => labels,
                slot @ None => slot.insert(super::loss::shell_labels(sources, &before, work)?),
            };
            let lost_labels = super::loss::shell_labels(sources, &lost, work)?;
            conflicts = super::loss::lost_shell_conflicts(
                &nominations,
                original_labels,
                &lost_labels,
                lost.events()
                    .routed_view()
                    .expect("atlas retained its routed candidate"),
                work,
            )?;
            return Ok(DrawingReview::Lost(lost, conflicts));
        }
        // A clean word is only a candidate. Even without contact stations,
        // disconnected rims can change their face hosts. Let the same native
        // atlas comparison certify (or reject) either drawing.
        Ok(
            match review(
                candidate,
                &knots,
                RimAttachments::default(),
                induced_hosts,
                fold_clocks,
                work,
            )? {
                EmbeddingReview::Accepted(atlas) => DrawingReview::Accepted(atlas),
                EmbeddingReview::HostDisagreement(drawn, discrepancy) => {
                    if !retry
                        && shared_children.is_empty()
                        && induced_hosts.is_empty()
                        && let Some(BoundaryWireCandidate {
                            trial,
                            key,
                            rim,
                            wire,
                        }) = boundary_wire_candidate(sources, grid, &before, &drawn, work)?
                        && let trial_view = trial
                            .routed_view()
                            .expect("candidate built from routed links")
                        && native_words_match(trial_view, pins, work)?
                        && let Some(refined) = refinement_literals(trial_view.links(), work)?
                        && let EmbeddingReview::Accepted(atlas) = original_embedding.review(
                            trial,
                            DrawingEvidence {
                                refinements: &refined,
                                induced_hosts,
                                attachments: RimAttachments::default(),
                                shared_children: &BTreeMap::from([(
                                    key,
                                    BTreeSet::from([rim, wire]),
                                )]),
                                join: EmbeddingJoin::BoundaryWire(wire),
                            },
                            work,
                        )?
                    {
                        return Ok(DrawingReview::Accepted(atlas));
                    }
                    // Accumulate only independent, original-keyed claims on
                    // this recourse candidate. Native re-review either accepts
                    // the complete drawing or identifies the next original
                    // host. On denial, ordinary retry still sees its parent.
                    if induced_hosts.is_empty() {
                        let mut claims = ClosureClaims::new();
                        let mut pending = None;
                        loop {
                            let (current, problem) = pending
                                .as_ref()
                                .map_or((&drawn, &discrepancy), |(atlas, fault)| (atlas, fault));
                            let Some((closure, ends, claim)) = closure_rim_candidate(
                                sources,
                                grid,
                                &before,
                                current,
                                problem,
                                point_sites,
                                work,
                            )?
                            else {
                                break;
                            };
                            charge_lookup(claims.len(), work)?;
                            work.charge_product_into_error(claims.len(), 1)?;
                            if claims.contains_key(&ends)
                                || claims.values().any(|prior| {
                                    prior.root == claim.root || prior.site == claim.site
                                })
                            {
                                break;
                            }
                            claims.insert(ends, claim);
                            let closure_view = closure
                                .routed_view()
                                .expect("closure is built from its routed links");
                            let Some(receipts) =
                                closure_receipts(&before, closure_view, &claims, work)?
                            else {
                                break;
                            };
                            match review(
                                closure,
                                &knots,
                                receipts,
                                induced_hosts,
                                fold_clocks,
                                work,
                            )? {
                                EmbeddingReview::Accepted(atlas) => {
                                    return Ok(DrawingReview::Accepted(atlas));
                                },
                                EmbeddingReview::HostDisagreement(atlas, fault) => {
                                    pending = Some((atlas, fault));
                                },
                                EmbeddingReview::Unresolved => break,
                            }
                        }
                    }
                    let conflicts =
                        super::host::nominate(sources, grid, &before, &drawn, discrepancy, work)?;
                    DrawingReview::Lost(drawn, conflicts)
                },
                EmbeddingReview::Unresolved => DrawingReview::Blocked,
            },
        )
    };
    let no_clocks = BTreeMap::new();
    let (initial, conflicts) = if turns.is_empty() {
        match diagnose(candidate, false, &induced_hosts, &no_clocks, work)? {
            DrawingReview::Accepted(atlas) => return Ok(Certification::Ready(atlas)),
            DrawingReview::Rejected(drawn, conflicts) if !conflicts.is_empty() => (
                clone_links(drawn.routed_view().expect("routed drawing").links(), work)?,
                conflicts,
            ),
            DrawingReview::Lost(drawn, conflicts) if !conflicts.is_empty() => (
                clone_links(
                    drawn
                        .events()
                        .routed_view()
                        .expect("routed drawing")
                        .links(),
                    work,
                )?,
                conflicts,
            ),
            DrawingReview::Rejected(..) | DrawingReview::Lost(..) | DrawingReview::Blocked => {
                return unknown;
            },
        }
    } else {
        (
            clone_links(
                candidate.routed_view().expect("routed drawing").links(),
                work,
            )?,
            Vec::new(),
        )
    };
    work.charge_product_into_error(edges.len(), 1)?;
    let mut carriers = Vec::with_capacity(edges.len());
    for &edge in edges {
        let Some(carrier) = super::Carrier::in_frame(frame, edge, work)? else {
            return unknown;
        };
        carriers.push(carrier);
    }
    match repair_joint_links(
        frame,
        grid,
        &carriers,
        &initial,
        before.events(),
        &conflicts,
        &turns,
        super::super::JointSupport::Rings {
            shared_atoms: turn_atoms.as_ref(),
            reserved_sites: &seen,
        },
        |raw, work| {
            let mut links = clone_links(raw, work)?;
            let prepared = prepare_realized_folds(
                frame,
                &attachment_route,
                &carriers,
                &turns,
                &mut links,
                &induced_hosts,
                work,
            )?;
            if !prepared.hosts.is_empty() {
                let candidate = OriginalEvents::build_routed(frame, links, point_sites, work)?;
                for (key, host) in prepared.hosts {
                    charge_lookup(induced_hosts.len(), work)?;
                    induced_hosts.insert(key, host);
                }
                let result = diagnose(candidate, true, &induced_hosts, &prepared.clocks, work)?;
                for &(_, key) in prepared.clocks.keys() {
                    charge_lookup(induced_hosts.len(), work)?;
                    induced_hosts.remove(&key);
                }
                if let DrawingReview::Accepted(atlas) = result {
                    return Ok(Ok(atlas));
                }
                // Prepared child ordinals do not locate retry conflicts in
                // the scheduler's parent. Diagnose that parent unchanged.
                // This cannot publish the raw fold: every prepared mark is
                // an explicit Point strictly inside both raw meridian links.
                // Native settlement adds it to both words, so the raw retry
                // fails the two-visit audit before embedding review.
                links = clone_links(raw, work)?;
            }
            let candidate = OriginalEvents::build_routed(frame, links, point_sites, work)?;
            Ok(
                match diagnose(candidate, true, &induced_hosts, &no_clocks, work)? {
                    DrawingReview::Accepted(atlas) => Ok(atlas),
                    DrawingReview::Rejected(_, conflicts) | DrawingReview::Lost(_, conflicts)
                        if !conflicts.is_empty() =>
                    {
                        Err(Participation::Located(conflicts))
                    },
                    DrawingReview::Rejected(..)
                    | DrawingReview::Lost(..)
                    | DrawingReview::Blocked => Err(Participation::Unresolved),
                },
            )
        },
        work,
    )? {
        JointSearch::Found(atlas, _) => Ok(Certification::Ready(atlas)),
        JointSearch::CoveredNoSplit
        | JointSearch::Unsupported
        | JointSearch::Unlocated
        | JointSearch::Unproved => unknown,
    }
}

/// Collect common literal children from complete, ordered original intervals.
/// A suffix without an original end leaves the parent unresolved; it cannot
/// contribute incidence to the native review.
fn shared_axis_parents(
    children: &[RoutedLink],
    work: &mut impl Work,
) -> Result<Option<SharedChildren<PointKey>>> {
    use super::super::SourceStation::Event;

    let mut shared = SharedChildren::new();
    let mut pending = children;
    let mut count = 0_usize;
    for link in children {
        work.charge_into_error(1)?;
        // The count cannot exceed the length of the borrowed suffix.
        count = count.wrapping_add(1);
        let [_, Some(Event(last))] = &link.stations else {
            continue;
        };
        let (group, rest) = pending.split_at(count);
        let first = group
            .first()
            .expect("a closed interval includes its last link");
        let [Some(Event(first)), _] = &first.stations else {
            return Ok(None);
        };
        let parent = [(*first).min(*last), (*first).max(*last)];
        for child in group {
            let [a, b] = child.points;
            charge_lookup(shared.len(), work)?;
            let parents = shared.entry(super::super::span_key(a, b)).or_default();
            charge_lookup(parents.len(), work)?;
            parents.insert(parent);
        }
        pending = rest;
        count = 0;
    }
    if !pending.is_empty() {
        return Ok(None);
    }
    work.charge_product_into_error(shared.len(), 1)?;
    shared.retain(|_, parents| parents.len() > 1);
    Ok((!shared.is_empty()).then_some(shared))
}

enum DrawingReview {
    Accepted(OriginalAtlas),
    Rejected(OriginalEvents, Vec<super::super::LinkConflict>),
    Lost(OriginalAtlas, Vec<super::super::LinkConflict>),
    Blocked,
}

/// Extra visits identify a bad link by ordinal without granting an original
/// incidence or inventing a location for a nonliteral native event.
fn native_conflicts<W: Work>(
    sources: &SourceCatalog,
    source_images: &SourceImages,
    grid: &Lattice,
    drawn: RoutedEventView<'_>,
    pins: Option<&[LinePin]>,
    mixed: bool,
    work: &mut W,
) -> Result<Vec<super::super::LinkConflict>> {
    let candidate = drawn.graph();
    let frame = sources.spherical_frame();
    let can_change_support =
        |original: [Point; 2], drawn: [Point; 2], work: &mut W| -> Result<bool> {
            // The inverse of an equatorial span can add only equatorial knots.
            // On a nonwrapping minor link, longitude order then preserves the
            // entire drawn support. This excludes an edit, not the operation.
            if frame.longitude().unit().recognized_period().is_none()
                || original.iter().chain(&drawn).any(|p| p.y != 0.)
            {
                return Ok(true);
            }
            for [a, b] in [original, drawn] {
                if !super::super::longitude_half_turn_order(frame, a.x, b.x, work)?.is_lt() {
                    return Ok(true);
                }
            }
            Ok(false)
        };
    // A native extra visit to an independent point names a mandatory
    // position, no matter which kinds of operands supplied the links. Only
    // reconsider the word carrying the visit; the point itself cannot move.
    let owner = |link: usize| match sources
        .admitted_edge_path(drawn.link_at(link).source)
        .1
        .kind
    {
        SourcePathKind::Ring { polygon, hole, .. } => Some((polygon, hole)),
        SourcePathKind::Line { .. } => None,
    };
    let same_region = |a, b| match (owner(a), owner(b)) {
        (Some((a, a_hole)), Some((b, b_hole))) => a == b && a_hole != b_hole,
        _ => false,
    };
    let mut conflicts = Vec::new();
    let has_points = !drawn.point_words().is_empty();
    for (link, (word, route)) in drawn.edge_words().enumerate() {
        work.charge_into_error(1)?;
        let confined =
            pins.is_some_and(|p| matches!(pin_at(p, route.source), LinePin::Confined(_)));
        let visits = word.visits();
        if confined || visits.len() <= 2 {
            continue;
        }
        let raw = source_images.edge(route.source);
        if !can_change_support(raw, route.points, work)? {
            continue;
        }
        if mixed && !has_points {
            conflicts.push(super::super::LinkConflict { link, site: None });
            continue;
        }
        let mut implicated = mixed;
        let mut focus = None::<Point>;
        for &id in word.interior_visits() {
            work.charge_into_error(1)?;
            for origin in candidate.event_at_id(id).origins() {
                work.charge_into_error(1)?;
                match *origin {
                    EventOrigin::Point { .. } => {
                        let Some(Ok([x, y])) = candidate.routed_xy(id) else {
                            continue;
                        };
                        let site = Point::new_raw_xy(x, y);
                        if focus.is_none_or(|old| (x, y) < (old.x, old.y)) {
                            focus = Some(site);
                        }
                    },
                    EventOrigin::Endpoint { source, .. } if !implicated => {
                        implicated = same_region(link, source);
                    },
                    EventOrigin::Crossing { sources: [a, b] } if !implicated => {
                        implicated = (link == a || link == b) && same_region(a, b);
                    },
                    EventOrigin::Endpoint { .. }
                    | EventOrigin::Conditioning { .. }
                    | EventOrigin::Crossing { .. } => {},
                }
            }
        }
        if let Some(site) = focus
            && route
                .points
                .iter()
                .all(|p| same_topological_coordinate(p.x, site.x))
            && let Some(carrier) = super::Carrier::in_frame(frame, raw, work)?
            && carrier.confined_to_meridian(grid, site.x, work)?
        {
            // Subdivision cannot remove this contact. This filters
            // this candidate edit only; it is not a terminal verdict.
            continue;
        }
        if implicated || focus.is_some() {
            conflicts.push(super::super::LinkConflict { link, site: focus });
        }
    }
    Ok(conflicts)
}

/// A retired face may relinquish a point's areal membership, but it cannot
/// establish the common original host required to attach it to a live line.
fn displaced_attachment_root(
    events: &OriginalEvents,
    node: u32,
    displaced: &BTreeSet<usize>,
    work: &mut impl Work,
) -> Result<bool> {
    if displaced.is_empty() {
        return Ok(false);
    }
    for origin in events.event_at_id(node).origins() {
        charge_lookup(displaced.len(), work)?;
        if matches!(origin, EventOrigin::Point { source } if displaced.contains(source)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Induction never spends a root already bound by a closed sector or one
/// whose pre-retirement host did not prove the new incidence.
fn unavailable_attachment_root(
    events: &OriginalEvents,
    node: u32,
    sectors: &SectorRetirement,
    displaced: &BTreeSet<usize>,
    work: &mut impl Work,
) -> Result<bool> {
    if !sectors.roots.is_empty() {
        charge_lookup(sectors.roots.len(), work)?;
        if sectors.roots.contains_key(&node) {
            return Ok(true);
        }
    }
    if !sectors.incident_roots.is_empty() {
        charge_lookup(sectors.incident_roots.len(), work)?;
        if sectors.incident_roots.contains_key(&node) {
            return Ok(true);
        }
    }
    displaced_attachment_root(events, node, displaced, work)
}

/// Original host authority and grid images shared by attachment attempts on one route.
struct AttachmentRoute<'a> {
    grid: &'a Lattice,
    /// The same original atlas that issued the host and event IDs.
    before: &'a OriginalAtlas,
    /// Actual authored source carriers, separate from their grid images.
    source_images: &'a SourceImages,
    images: &'a OriginalImages,
    /// The face sectors proved to retire during this candidate drawing.
    sectors: &'a SectorRetirement,
    /// Original roots already accounted for by a separate relocation.
    displaced_roots: &'a BTreeSet<usize>,
}

/// Realize a pending fold at its already qualified midpoint when that
/// literal also binds an isolated Point in the original face. Otherwise
/// leave the turn to its existing retry owner without releasing any pins.
fn prepare_required_turn_tips<W: Work>(
    sources: &SourceCatalog,
    &AttachmentRoute {
        grid,
        before,
        source_images,
        images,
        sectors,
        displaced_roots,
    }: &AttachmentRoute<'_>,
    links: &mut Vec<RoutedLink>,
    turns: &mut Vec<usize>,
    hosts: &mut BTreeMap<PointKey, AttachmentHost>,
    work: &mut W,
) -> Result<()> {
    use super::super::{JointEdit, SourceStation, Visit, split_joint_link};
    use crate::geographic::spherical_angles::predicates::ArcContact;
    if before.semantic.point_hosts.is_empty() {
        return Ok(());
    }
    let original = before.events();
    let frame = sources.spherical_frame();
    let predicates = original.predicates();
    let mut pending = Vec::new();
    for source in std::mem::take(turns) {
        work.charge_into_error(1)?;
        let mut prepare = || -> Result<Option<(JointEdit, AttachmentHost)>> {
            let Some((index, link)) = super::super::first_source_link(links, source, work)? else {
                return Ok(None);
            };
            let [
                Some(lo @ SourceStation::Event(a)),
                Some(hi @ SourceStation::Event(b)),
            ] = &link.stations
            else {
                return Ok(None);
            };
            let mut ends = [*a, *b];
            ends.sort_unstable();
            let Some(face) = before.line_attachment_face(ends, work)? else {
                return Ok(None);
            };
            let Some(carrier) = super::Carrier::in_frame(frame, source_images.edge(source), work)?
            else {
                return Ok(None);
            };
            let site = grid.snap(carrier.midpoint_proposal()?, work)?;
            let [first, _] = link.points;
            if !same_topological_coordinate(site.x, first.x)
                || same_point(site, first)
                || !grid.ordinary_area_pin(site)
                || !carrier.confined_to_meridian(grid, site.x, work)?
            {
                return Ok(None);
            }
            let mut found = false;
            for root in &before.semantic.point_hosts {
                work.charge_into_error(1)?;
                if unavailable_attachment_root(original, root.node, sectors, displaced_roots, work)?
                {
                    continue;
                }
                if root.face == face && same_point(images.by_event(root.node as usize).site, site) {
                    found = true;
                    break;
                }
            }
            if !found {
                return Ok(None);
            }
            charge_lookup(hosts.len(), work)?;
            if hosts.contains_key(&PointKey::new(site)) {
                return Ok(None);
            }
            // A writable tip is also a literal station within the span's
            // original latitude range, not just a row reached by rounding.
            let latitude = predicates.original_with_work(frame, site, work)?;
            let arc = [original.direction(*a), original.direction(*b)];
            if !predicates
                .parallel_wall_contacts_with_work(arc, latitude.site().latitude(), work)?
                .is_some_and(|hits| {
                    hits.iter()
                        .any(|(_, contact)| matches!(contact, ArcContact::Interior))
                })
            {
                return Ok(None);
            }
            let Visit::Exact(station) = bounded_attachment_visit(
                frame,
                grid,
                &carrier,
                source_images.edge(source),
                site,
                [lo, hi],
                original,
                &mut None,
                work,
            )?
            else {
                return Ok(None);
            };
            Ok(Some((
                JointEdit {
                    index,
                    site,
                    clock: station.fraction,
                    station: SourceStation::Wall(station),
                },
                AttachmentHost::Fold { face, ends },
            )))
        };
        if let Some((edit, receipt)) = prepare()? {
            let key = PointKey::new(edit.site);
            split_joint_link(links, &edit, work)?;
            hosts.insert(key, receipt);
        } else {
            pending.push(source);
        }
    }
    *turns = pending;
    Ok(())
}

/// Receipts for fold edits actually installed in the candidate. Empty is
/// not an exclusion proof: a source-backed seed can still fail the paired
/// word checks. The raw native audit rejects any unlisted Point on its links,
/// even when preparation could not qualify that incidence.
#[derive(Default)]
struct PreparedFolds {
    hosts: BTreeMap<PointKey, AttachmentHost>,
    clocks: super::super::SourceSiteClocks,
}

/// Directed source intervals and one original field vote per edge at a
/// collapsed cluster. The atlas, not this word, owns any erased face.
struct ClosedContactWord {
    intervals: BTreeSet<[u32; 2]>,
    donors: super::super::SourceSiteClocks,
}

/// Check a stored-only endpoint alias group for an independently forced
/// meridian column. This certifies the departures, not the node merge:
/// the common subdivision must still account for every directed use.
fn forced_meridian_endpoint_owners(
    frame: crate::geographic::GeographicFrame,
    grid: &Lattice,
    original: &OriginalEvents,
    sources: &SourceImages,
    images: &OriginalImages,
    members: &[u32],
    work: &mut impl Work,
) -> Result<Option<BTreeSet<usize>>> {
    let Some(&first) = members.first() else {
        return Ok(None);
    };
    let site = images.by_event(first as usize).site;
    let mut owners = BTreeSet::new();
    for &id in members {
        work.charge_into_error(1)?;
        let EventImage { site: pin, station } = images.by_event(id as usize);
        if !same_point(*pin, site) || !matches!(station, Station::Stored) {
            return Ok(None);
        }
        let origins = original.event_at_id(id).origins();
        if origins.is_empty() {
            return Ok(None);
        }
        for &origin in origins {
            work.charge_into_error(1)?;
            let EventOrigin::Endpoint { source, end } = origin else {
                return Ok(None);
            };
            if !same_point(endpoint(sources.snapped(source), end), site) {
                return Ok(None);
            }
            let Some(carrier) = super::Carrier::in_frame(frame, sources.edge(source), work)? else {
                return Ok(None);
            };
            if !carrier.fixed_meridian_support(grid, sources.snapped(source), work)? {
                return Ok(None);
            }
            charge_lookup(owners.len(), work)?;
            if !owners.insert(source) {
                return Ok(None);
            }
        }
    }
    Ok((owners.len() > 1).then_some(owners))
}

fn closed_contact_word(
    frame: crate::geographic::GeographicFrame,
    grid: &Lattice,
    original: &OriginalEvents,
    ledger: &super::super::OccurrenceLedger<'_>,
    source_images: &SourceImages,
    images: &OriginalImages,
    site: Point,
    members: &[u32],
    apex: Option<u32>,
    work: &mut impl Work,
) -> Result<Option<ClosedContactWord>> {
    use super::super::{VisitLimit, confined_original_interval};
    let mut sources = BTreeSet::new();
    for &id in members {
        for origin in original.event_at_id(id).origins() {
            work.charge_into_error(1)?;
            // Authored and stored roots have their own incidence obligations.
            if if apex == Some(id) {
                !matches!(origin, EventOrigin::Endpoint { .. })
            } else {
                !matches!(origin, EventOrigin::Crossing { .. })
            } {
                return Ok(None);
            }
        }
        for &source in ledger.owners(id as usize) {
            charge_lookup(sources.len(), work)?;
            sources.insert(source);
        }
    }
    if apex.is_some() && sources.len() != 3 {
        return Ok(None);
    }
    let mut intervals = BTreeSet::new();
    let mut donors = BTreeMap::new();
    let mut adjacency = BTreeMap::<u32, Vec<u32>>::new();
    for source in sources {
        let word = ledger.edge_word(source).visits();
        let mut run = None::<std::ops::Range<usize>>;
        for (i, node) in word.iter().enumerate() {
            charge_lookup(members.len(), work)?;
            if members.binary_search(node).is_ok() {
                match &mut run {
                    None => run = Some(i..i.wrapping_add(1)),
                    Some(run) if run.end == i => run.end = i.wrapping_add(1),
                    _ => return Ok(None),
                }
            }
        }
        let Some(run) = run else {
            return Ok(None);
        };
        if (run.start == 0 && apex != word.first().copied())
            || (run.end == word.len() && apex != word.last().copied())
        {
            return Ok(None);
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the contiguous range was issued by enumerating this same word"
        )]
        let run = &word[run];
        if run.len() < 2 {
            continue;
        }
        let edge = source_images.edge(source);
        let Some(carrier) = super::Carrier::in_frame(frame, edge, work)? else {
            return Ok(None);
        };
        if carrier.wraps() {
            return Ok(None);
        }
        // `run` is a slice of this whole source's directed word, never an
        // order reconstructed from field clocks or from the cluster's IDs.
        // Ordinary stored/crossing images already own their exact cell,
        // including its wall ties. If both coordinates are monotone, every
        // interval between those images stays in that same affine cell.
        work.charge_product_into_error(run.len(), 1)?;
        let owned_run = edge.into_iter().all(|p| grid.ordinary_area_pin(p))
            && run.iter().all(|&id| {
                let image = images.by_event(id as usize);
                same_point(image.site, site)
                    && matches!(image.station, Station::Stored | Station::Crossing { .. })
            })
            && carrier.monotone_cell_walls(grid, site, work)?.is_some();
        for &[a, b] in run.array_windows() {
            if !owned_run
                && !confined_original_interval(
                    grid,
                    &carrier,
                    site,
                    [a, b].map(|id| VisitLimit::Direction(original.direction(id))),
                    work,
                )?
            {
                return Ok(None);
            }
            let mut key = [a, b];
            key.sort_unstable();
            charge_lookup(intervals.len(), work)?;
            // Shared originals have a separate owner and cannot vanish here.
            if !intervals.insert(key) {
                return Ok(None);
            }
            for (a, b) in [(a, b), (b, a)] {
                charge_lookup(adjacency.len(), work)?;
                adjacency.entry(a).or_default().push(b);
            }
        }
        // On either tip leg the surviving link starts at its crossing,
        // but the stored corner keeps its normal vertex precedence.
        if apex.is_some_and(|tip| run.contains(&tip)) {
            continue;
        }
        let winner = super::super::closest_original_contact(
            original,
            frame,
            site,
            run.iter().copied(),
            work,
        )?;
        let Station::Crossing { ray } = &images.by_event(winner as usize).station else {
            unreachable!()
        };
        let clock = projected_field_parameter_with_work(frame, edge, [0., 1.], || Ok(ray), work)?;
        charge_lookup(donors.len(), work)?;
        donors.insert((source, PointKey::new(site)), clock);
    }
    let seed = *members
        .first()
        .expect("an admitted contact cluster has members");
    let mut pending = vec![seed];
    let mut visited = 0_usize;
    while let Some(node) = pending.pop() {
        charge_lookup(adjacency.len(), work)?;
        if let Some(neighbors) = adjacency.remove(&node) {
            // Removing the row ensures each original cluster node counts once.
            visited = visited.wrapping_add(1);
            work.charge_product_into_error(neighbors.len(), 1)?;
            pending.extend(neighbors);
        }
    }
    Ok(
        (visited == members.len() && (apex.is_none() || intervals.len() == 3))
            .then_some(ClosedContactWord { intervals, donors }),
    )
}

/// Finish the scheduler's newly realized ordinary meridian excursions.
/// Ordinary unaffected links and the existing receipts are left alone.
fn prepare_realized_folds(
    frame: crate::geographic::GeographicFrame,
    &AttachmentRoute {
        grid,
        before,
        source_images,
        images,
        sectors,
        displaced_roots,
    }: &AttachmentRoute<'_>,
    carriers: &[super::Carrier],
    turns: &[usize],
    links: &mut Vec<RoutedLink>,
    existing: &BTreeMap<PointKey, AttachmentHost>,
    work: &mut impl Work,
) -> Result<PreparedFolds> {
    use super::super::{
        InducedStation, JointEdit, SourceStation, Visit, meridian_return, split_joint_link,
    };
    let mut prepared = PreparedFolds::default();
    if before.semantic.point_hosts.is_empty() {
        return Ok(prepared);
    }
    let original = before.events();
    for &source in turns.iter().rev() {
        charge_lookup(links.len(), work)?;
        let index = links.partition_point(|link| link.source < source);
        let Some([out, back, remaining @ ..]) = links.get(index..) else {
            continue;
        };
        if out.source != source
            || back.source != source
            || remaining.first().is_some_and(|link| link.source == source)
        {
            continue;
        }
        let (
            [
                Some(lo @ SourceStation::Event(a)),
                Some(SourceStation::Wall(tip_clock)),
            ],
            [
                Some(SourceStation::Wall(_)),
                Some(hi @ SourceStation::Event(b)),
            ],
        ) = (&out.stations, &back.stations)
        else {
            continue;
        };
        let [base, tip] = out.points;
        let [back_tip, back_base] = back.points;
        if !same_topological_coordinate(base.x, tip.x)
            || !same_point(base, back_base)
            || !same_point(tip, back_tip)
        {
            continue;
        }
        let mut ends = [*a, *b];
        ends.sort_unstable();
        let Some(face) = before.line_attachment_face(ends, work)? else {
            continue;
        };
        let mut induced = Vec::new();
        let mut extent = None;
        #[expect(
            clippy::indexing_slicing,
            reason = "realized folds retain the original source ordinals used for carrier preparation"
        )]
        let carrier = &carriers[source];
        let edge = source_images.edge(source);
        for root in &before.semantic.point_hosts {
            work.charge_into_error(1)?;
            let site = images.by_event(root.node as usize).site;
            if root.face != face
                || !same_topological_coordinate(site.x, base.x)
                || !(base.y.min(tip.y) < site.y && site.y < base.y.max(tip.y))
                || unavailable_attachment_root(original, root.node, sectors, displaced_roots, work)?
            {
                continue;
            }
            let key = PointKey::new(site);
            charge_lookup(existing.len().wrapping_add(prepared.hosts.len()), work)?;
            if existing.contains_key(&key) || prepared.hosts.contains_key(&key) {
                continue;
            }
            if let Visit::Exact(station) = bounded_attachment_visit(
                frame,
                grid,
                carrier,
                edge,
                site,
                [lo, hi],
                original,
                &mut extent,
                work,
            )? {
                work.charge_into_error(1)?;
                induced.push((site, InducedStation::Wall(station)));
            }
        }
        if induced.is_empty() {
            continue;
        }
        work.charge_into_error(1)?;
        induced.push((tip, InducedStation::Wall(tip_clock.clone())));
        ordering::try_sort_by_with_work(&mut induced, work, |a, b, w| {
            a.1.compare(&b.1, carrier, w)
        })?;
        let Some(route) = meridian_return::prepare(
            frame,
            edge,
            carrier,
            grid,
            base,
            [*a, *b].map(|id| original.direction(id)),
            &induced,
            true,
            work,
        )?
        else {
            continue;
        };
        let middle = route.visits.len() / 2;
        work.charge_product_into_error(route.visits.len(), 1)?;
        let (approach, rest) = route.visits.split_at(middle);
        let [crest, return_leg @ ..] = rest else {
            continue;
        };
        if approach.len().wrapping_add(1) != induced.len()
            || !same_point(crest.0, tip)
            || !approach
                .iter()
                .map(|v| PointKey::new(v.0))
                .eq(return_leg.iter().rev().map(|v| PointKey::new(v.0)))
        {
            continue;
        }
        for (i, (site, visit)) in route.visits.into_iter().enumerate().rev() {
            if i == middle {
                continue;
            }
            split_joint_link(
                links,
                &JointEdit {
                    index: index.wrapping_add(usize::from(i > middle)),
                    site,
                    clock: visit.fraction(),
                    station: visit.source_station(),
                },
                work,
            )?;
        }
        for (site, clock) in route.donors {
            let key = PointKey::new(site);
            charge_lookup(
                prepared.hosts.len().wrapping_add(prepared.clocks.len()),
                work,
            )?;
            prepared
                .hosts
                .insert(key, AttachmentHost::Fold { face, ends });
            prepared.clocks.insert((source, key), clock);
        }
    }
    Ok(prepared)
}

/// Insert source-backed visits before allowing a clean drawing to publish.
/// Each original atom must carry every directed owner. Independent atoms
/// may nominate the same root only in its original face; the atlas reviews
/// their exact native fan and rejects any change in the original faces.
fn prepare_line_attachments<W: Work>(
    sources: &SourceCatalog,
    &AttachmentRoute {
        grid,
        before: original,
        source_images,
        images,
        sectors,
        displaced_roots,
    }: &AttachmentRoute<'_>,
    links: &mut Vec<RoutedLink>,
    hosts: &mut BTreeMap<PointKey, AttachmentHost>,
    work: &mut W,
) -> Result<bool> {
    use super::super::{InducedStation, JointEdit, SourceStation, Visit, split_joint_link};
    if original.semantic.point_hosts.is_empty() {
        return Ok(true);
    }
    let frame = sources.spherical_frame();
    let events = original.events();
    let no_displaced = BTreeSet::new();
    for index in (0..links.len()).rev() {
        work.charge_into_error(1)?;
        // Edits have only split later entries, so this original ordinal is unchanged.
        #[expect(
            clippy::indexing_slicing,
            reason = "reverse traversal retains every unprocessed link at its original slot"
        )]
        let link = &links[index];
        let (_, path) = sources.admitted_edge_path(link.source);
        let [
            Some(lo @ SourceStation::Event(a)),
            Some(hi @ SourceStation::Event(b)),
        ] = &link.stations
        else {
            continue;
        };
        if !matches!(path.kind, SourcePathKind::Line { .. })
            || same_point(link.points[0], link.points[1])
        {
            continue;
        }
        let mut ends = [*a, *b];
        ends.sort_unstable();
        let Some(face) = original.line_attachment_face(ends, work)? else {
            continue;
        };
        let Some(carrier) = super::Carrier::in_frame(frame, source_images.edge(link.source), work)?
        else {
            continue;
        };
        if !source_images
            .edge(link.source)
            .into_iter()
            .all(|p| grid.ordinary_area_pin(p))
        {
            continue;
        }
        let forced_meridian = carrier.fixed_meridian_support(grid, link.points, work)?;
        let mut visits = Vec::new();
        let mut extent = None;
        for root in &original.semantic.point_hosts {
            work.charge_into_error(1)?;
            if root.face != face {
                continue;
            }
            let site = images.by_event(root.node as usize).site;
            let [start, end] = link.points;
            let forced = forced_meridian
                && same_topological_coordinate(site.x, start.x)
                && start.y.min(end.y) < site.y
                && site.y < start.y.max(end.y);
            // A retired hole cannot supply a contact. The live meridian
            // does so independently when every lawful word covers the root pin.
            if unavailable_attachment_root(
                events,
                root.node,
                sectors,
                if forced {
                    &no_displaced
                } else {
                    displaced_roots
                },
                work,
            )? {
                continue;
            }
            let station = if forced {
                let Some(station) = carrier.meridian_knot_sample(
                    grid,
                    site,
                    [lo.limit(events), hi.limit(events)],
                    work,
                )?
                else {
                    return Ok(false);
                };
                station
            } else {
                match bounded_attachment_visit(
                    frame,
                    grid,
                    &carrier,
                    source_images.edge(link.source),
                    site,
                    [lo, hi],
                    events,
                    &mut extent,
                    work,
                )? {
                    Visit::Exact(station) => station,
                    Visit::Excluded => continue,
                    Visit::Witness(_) | Visit::Unresolved => return Ok(false),
                }
            };
            charge_lookup(hosts.len(), work)?;
            let host = hosts
                .entry(PointKey::new(site))
                .or_insert_with(|| AttachmentHost::Line {
                    face,
                    spans: BTreeSet::new(),
                });
            let AttachmentHost::Line { face: prior, spans } = host else {
                return Ok(false);
            };
            if *prior != face {
                return Ok(false);
            }
            charge_lookup(spans.len(), work)?;
            spans.insert(ends);
            work.charge_into_error(1)?;
            visits.push((site, InducedStation::Wall(station)));
        }
        ordering::try_sort_by_with_work(&mut visits, work, |a, b, w| {
            a.1.compare(&b.1, &carrier, w)
        })?;
        if carrier.wraps() && !visits.is_empty() {
            // The literal word must advance on the source's single signed
            // lift; the native atlas alone only sees physical incidence.
            let mut previous = link.points[0];
            for next in visits.iter().map(|(site, _)| *site).chain([link.points[1]]) {
                if !carrier.admits_link([previous, next], work)? {
                    return Ok(false);
                }
                previous = next;
            }
        }
        for (offset, (site, station)) in visits.into_iter().enumerate() {
            let clock = station.fraction();
            split_joint_link(
                links,
                &JointEdit {
                    index: index.wrapping_add(offset),
                    site,
                    clock,
                    station: station.source_station(),
                },
                work,
            )?;
        }
    }
    Ok(true)
}

/// Qualify a literal strictly within the live original link. Cheap
/// proposals precede the exact fallback and never certify exclusion
/// outside their authority. Returned witnesses carry exact ray order.
fn bounded_attachment_visit(
    frame: crate::geographic::GeographicFrame,
    grid: &Lattice,
    carrier: &super::Carrier,
    edge: [Point; 2],
    site: Point,
    bounds: [&super::super::SourceStation; 2],
    events: &OriginalEvents,
    extent: &mut Option<super::super::DirectedExtent>,
    work: &mut impl Work,
) -> Result<super::super::Visit> {
    use super::super::{Visit, angular_fraction, edge_extent, exact_edit_is_inside, visit_site};
    let cheap = match visit_site(frame, carrier, grid, site, work)? {
        Visit::Excluded => return Ok(Visit::Excluded),
        Visit::Witness(t) if 0. < t && t < 1. => {
            let extent = match *extent {
                Some(extent) => extent,
                None => *extent.insert(edge_extent(frame, edge, work)?),
            };
            let Some(fraction) = angular_fraction(extent, t) else {
                return Ok(Visit::Unresolved);
            };
            Some(carrier.exact_probe(t, fraction, work)?)
        },
        Visit::Exact(station) => Some(station),
        Visit::Witness(_) | Visit::Unresolved => None,
    };
    if let Some(station) = cheap
        && exact_edit_is_inside(bounds, &station, events, carrier, work)?
    {
        return Ok(Visit::Exact(station));
    }
    let limits = bounds.map(|b| b.limit(events));
    let exact = if carrier.wraps() {
        carrier.exact_interior_visit(grid, site, limits, work)?
    } else {
        carrier.exact_visit_between(grid, site, limits, work)?
    };
    Ok(match exact {
        Visit::Exact(station) if exact_edit_is_inside(bounds, &station, events, carrier, work)? => {
            Visit::Exact(station)
        },
        Visit::Excluded => Visit::Excluded,
        Visit::Witness(_) | Visit::Exact(_) | Visit::Unresolved => Visit::Unresolved,
    })
}

/// Recover the original atom's directed word from the planner's retained
/// links. Its exact event ends, not rounded fields, bound every edit.
fn refinement_literals(
    links: &[RoutedLink],
    work: &mut impl Work,
) -> Result<Option<BTreeMap<[u32; 2], Vec<PointKey>>>> {
    use super::super::SourceStation;
    let mut refined: BTreeMap<_, Vec<_>> = BTreeMap::new();
    let mut head = None;
    let mut knots = Vec::new();
    for link in links {
        work.charge_into_error(1)?;
        match (&link.stations, head) {
            ([Some(SourceStation::Event(_)), Some(SourceStation::Event(_))], None) => {},
            ([Some(SourceStation::Event(id)), Some(SourceStation::Wall(_))], None) => {
                head = Some((link.source, *id));
                knots.push(PointKey::new(link.points[1]));
            },
            ([Some(SourceStation::Wall(_)), Some(SourceStation::Wall(_))], Some((source, _)))
                if source == link.source =>
            {
                knots.push(PointKey::new(link.points[1]));
            },
            (
                [
                    Some(SourceStation::Wall(_)),
                    Some(SourceStation::Event(end)),
                ],
                Some((source, start)),
            ) if source == link.source => {
                let mut ends = [start, *end];
                if start > *end {
                    ends.reverse();
                    knots.reverse();
                }
                charge_lookup(refined.len(), work)?;
                let chain = std::mem::take(&mut knots);
                match refined.entry(ends) {
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(chain);
                    },
                    std::collections::btree_map::Entry::Occupied(entry) => {
                        work.charge_product_into_error(chain.len(), 1)?;
                        if entry.get() != &chain {
                            return Ok(None);
                        }
                    },
                }
                head = None;
            },
            _ => return Ok(None),
        }
    }
    Ok(head.is_none().then_some(refined))
}

#[derive(Default)]
struct RimAttachments {
    chains: BTreeMap<[u32; 2], Vec<u32>>,
    hosts: BTreeMap<u32, AttachmentHost>,
    clocks: super::super::SourceSiteClocks,
}

/// Stable authority for one isolated root against a directed original rim.
/// Native event IDs are rebound after every joint edit, never carried between drawings.
struct ClosureClaim {
    root: u32,
    face: u32,
    departure: usize,
    source: usize,
    site: PointKey,
    clock: ExactRational,
}
type ClosureClaims = BTreeMap<[u32; 2], ClosureClaim>;

fn closure_receipts(
    before: &OriginalAtlas,
    candidate: RoutedEventView<'_>,
    claims: &ClosureClaims,
    work: &mut impl Work,
) -> Result<Option<RimAttachments>> {
    let points = candidate.point_words();
    let mut receipts = RimAttachments::default();
    for (&ends, claim) in claims {
        let mut attached = None;
        for origin in before.events().event_at_id(claim.root).origins() {
            work.charge_into_error(1)?;
            let EventOrigin::Point { source } = *origin else {
                return Ok(None);
            };
            let Some(word) = points.get(source) else {
                return Ok(None);
            };
            let &[node] = word.visits() else {
                return Ok(None);
            };
            if attached.replace(node).is_some_and(|prior| prior != node) {
                return Ok(None);
            }
        }
        let Some(node) = attached else {
            return Ok(None);
        };
        work.charge_into_error(3)?;
        receipts.chains.insert(ends, vec![node]);
        if receipts
            .hosts
            .insert(node, AttachmentHost::Rim {
                face: claim.face,
                root: claim.root,
                departure: claim.departure,
            })
            .is_some()
        {
            return Ok(None);
        }
        receipts.clocks.insert(
            (claim.source, claim.site),
            claim.clock.try_clone_with_work(work)?,
        );
    }
    Ok(Some(receipts))
}

/// Keep closed membership only after a complete envelope excludes the
/// original strict host. This is not the invariant-meridian proof below:
/// the knot is optional geometrically but needed for retained membership.
fn closure_rim_candidate<W: Work>(
    sources: &SourceCatalog,
    grid: &Lattice,
    before: &OriginalAtlas,
    drawn: &OriginalAtlas,
    discrepancy: &HostDisagreement,
    point_sites: &[Point],
    work: &mut W,
) -> Result<Option<(OriginalEvents, [u32; 2], ClosureClaim)>> {
    use super::super::{
        JointEdit, SourceStation, clone_links, exact_edit_is_inside, split_joint_link,
    };
    use crate::geometry::topology::spherical::grid_cells::Visit;
    let HostDisagreement::Point {
        root,
        face,
        node,
        links: implicated,
    } = discrepancy
    else {
        return Ok(None);
    };
    let Some(Ok([x, y])) = drawn.events().routed_xy(*node) else {
        return Ok(None);
    };
    let site = Point::new_raw_xy(x, y);
    let links = drawn
        .events()
        .routed_view()
        .expect("native drawing")
        .links();
    for &(
        index,
        HostSide {
            original: departure,
            ..
        },
    ) in implicated
    {
        work.charge_into_error(1)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "the host disagreement records the implicated link's ordinal in this routed view"
        )]
        let link = &links[index];
        let (_, path) = sources
            .original_edge_path(link.source)
            .expect("original link");
        let SourcePathKind::Ring {
            polygon,
            hole: false,
            interior: Some(side),
            ..
        } = path.kind
        else {
            continue;
        };
        if sources.polygon_paths(polygon).len() != 1
            || before.semantic.dart_at(departure).face != *face
        {
            continue;
        }
        let [
            Some(lo @ SourceStation::Event(a)),
            Some(hi @ SourceStation::Event(b)),
        ] = &link.stations
        else {
            continue;
        };
        if before
            .directed_span([*a, *b], work)?
            .map(|dart| dart ^ usize::from(side == SurfaceSide::Right))
            != Some(departure)
        {
            continue;
        }
        if !super::host::loses_strict_host(grid, path, site, work)? {
            continue;
        }
        let raw = path.edge_points(link.source);
        let Some(carrier) = super::Carrier::in_frame(grid.frame(), raw, work)? else {
            continue;
        };
        // Canonical physical direction makes an inverse-only witness
        // independent of the original ring's stored traversal.
        let bounds = [lo.limit(before.events()), hi.limit(before.events())];
        let frame = grid.frame();
        let by_longitude =
            ((raw[1].x - raw[0].x) * frame.longitude_orientation_sign()).partial_cmp(&0.);
        let reverse = by_longitude == Some(std::cmp::Ordering::Less)
            || by_longitude == Some(std::cmp::Ordering::Equal)
                && (raw[1].y - raw[0].y) * frame.latitude_orientation_sign() < 0.;
        let canonical;
        let (walk, bounds, ordered_raw) = if reverse {
            let Some(other) = super::Carrier::in_frame(grid.frame(), [raw[1], raw[0]], work)?
            else {
                continue;
            };
            canonical = other;
            (&canonical, [bounds[1], bounds[0]], [raw[1], raw[0]])
        } else {
            (&carrier, bounds, raw)
        };
        // A bounded positive probe can supply the retained ray without
        // enumerating visits. An unqualified probe never proves absence.
        let mut accepted = None;
        if let Some(t) = walk.strict_inner_probe(grid, site, [0., 1.], work)?
            && let Some(fraction) = super::super::angular_fraction(
                super::super::edge_extent(grid.frame(), ordered_raw, work)?,
                t,
            )
        {
            let mut visit = walk.exact_probe(t, fraction, work)?;
            if reverse {
                visit.fraction = 1. - visit.fraction;
            }
            if exact_edit_is_inside([lo, hi], &visit, before.events(), &carrier, work)? {
                accepted = Some(visit);
            }
        }
        let visit = if let Some(visit) = accepted {
            visit
        } else {
            let Visit::Exact(mut visit) = walk.exact_visit_between(grid, site, bounds, work)?
            else {
                continue;
            };
            if reverse {
                visit.fraction = 1. - visit.fraction;
            }
            if !exact_edit_is_inside([lo, hi], &visit, before.events(), &carrier, work)? {
                continue;
            }
            visit
        };
        let fraction = visit.fraction;
        let mut routes = clone_links(links, work)?;
        split_joint_link(
            &mut routes,
            &JointEdit {
                index,
                site,
                clock: fraction,
                station: SourceStation::Wall(visit),
            },
            work,
        )?;
        let candidate = OriginalEvents::build_routed(grid.frame(), routes, point_sites, work)?;
        let drawn = candidate
            .routed_view()
            .expect("candidate was built from routed links");
        if !native_words_match(drawn, None, work)? {
            continue;
        }
        let mut ends = [*a, *b];
        ends.sort_unstable();
        return Ok(Some((candidate, ends, ClosureClaim {
            root: *root,
            face: *face,
            departure,
            source: link.source,
            site: PointKey::new(site),
            clock: ExactRational::from_f64(fraction),
        })));
    }
    Ok(None)
}

/// Admit additional visits only through an original, invariant meridian. Both
/// authored ends and all optional inverse visits stay on it, so the drawn rim
/// must cover the literal. Independently prove that the original edge owns
/// that latitude and that the detached point occupied this member's interior.
fn forced_rim_attachments<W: Work>(
    sources: &SourceCatalog,
    grid: &Lattice,
    before: &OriginalAtlas,
    admission: &super::AdmittedPolygonWinding,
    drawn: RoutedEventView<'_>,
    seen: &BTreeMap<PointKey, usize>,
    pins: Option<&[LinePin]>,
    work: &mut W,
) -> Result<Option<RimAttachments>> {
    use super::super::SourceStation;
    let frame = grid.frame();
    let mut attachments = RimAttachments::default();
    let candidate = drawn.graph();
    let mut hosts = BTreeMap::new();
    for host in &before.semantic.point_hosts {
        charge_lookup(hosts.len(), work)?;
        hosts.insert(host.node as usize, host.face);
    }
    for (word, link) in drawn.edge_words() {
        work.charge_into_error(1)?;
        let confined = pins.is_some_and(|p| matches!(pin_at(p, link.source), LinePin::Confined(_)));
        if word.visits().len() == if confined { 1 } else { 2 } {
            continue;
        }
        let [Some(SourceStation::Event(a)), Some(SourceStation::Event(b))] = &link.stations else {
            return Ok(None);
        };
        if confined
            || word.visits().len() < 3
            || !link.parameters[0].is_zero()
            || !link.parameters[1].is_one()
        {
            return Ok(None);
        }
        let (_, path) = sources.admitted_edge_path(link.source);
        let SourcePathKind::Ring {
            polygon,
            interior: Some(side),
            ..
        } = path.kind
        else {
            return Ok(None);
        };
        let [start, end] = path.edge_points(link.source);
        if !same_topological_coordinate(start.x, end.x)
            || link
                .points
                .iter()
                .any(|p| !same_topological_coordinate(p.x, start.x))
        {
            return Ok(None);
        }
        if frame != crate::geographic::GeographicFrame::crs84()
            && !grid.certifies_open_native_link([start, end], link.points, work)?
        {
            return Ok(None);
        }
        let Some(dart) = before.directed_span([*a, *b], work)? else {
            return Ok(None);
        };
        let departure = dart ^ usize::from(side == SurfaceSide::Right);
        let original_start = ExactRational::from_f64(start.y);
        let length =
            ExactRational::from_f64(end.y).try_subtract_with_work(&original_start, work)?;
        let mut chain = Vec::new();
        for &node in word.interior_visits() {
            work.charge_into_error(1)?;
            let roles = candidate.event_at_id(node).origins();
            work.charge_product_into_error(roles.len(), 1)?;
            if roles.is_empty()
                || !roles
                    .iter()
                    .all(|role| matches!(role, EventOrigin::Point { .. }))
            {
                return Ok(None);
            }
            let Some(Ok([x, y])) = candidate.routed_xy(node) else {
                return Ok(None);
            };
            let site = Point::new_raw_xy(x, y);
            if !same_topological_coordinate(x, start.x)
                || y <= start.y.min(end.y)
                || y >= start.y.max(end.y)
                || !same_point(grid.snap(site, work)?, site)
            {
                return Ok(None);
            }
            charge_lookup(seen.len(), work)?;
            let Some(&original_node) = seen.get(&PointKey::new(site)) else {
                return Ok(None);
            };
            charge_lookup(hosts.len(), work)?;
            let Some(&face) = hosts.get(&original_node) else {
                return Ok(None);
            };
            if before.semantic.dart_at(departure).face != face
                || !admission.occupies(polygon, face, work)?
            {
                return Ok(None);
            }
            let clock = ExactRational::from_f64(y)
                .try_subtract_with_work(&original_start, work)?
                .try_quotient_with_work(&length, work)?;
            charge_lookup(attachments.hosts.len(), work)?;
            if attachments
                .hosts
                .insert(node, AttachmentHost::Rim {
                    face,
                    root: original_node as u32,
                    departure,
                })
                .is_some()
            {
                return Ok(None);
            }
            charge_lookup(attachments.clocks.len(), work)?;
            attachments
                .clocks
                .insert((link.source, PointKey::new(site)), clock);
            chain.push(node);
        }
        let mut ends = [*a, *b];
        if ends[1] < ends[0] {
            ends.reverse();
            chain.reverse();
        }
        charge_lookup(attachments.chains.len(), work)?;
        if attachments.chains.insert(ends, chain).is_some() {
            return Ok(None);
        }
    }
    for point in drawn.point_words() {
        work.charge_into_error(1)?;
        if point.visits().len() != 1 {
            return Ok(None);
        }
    }
    Ok((!attachments.hosts.is_empty()).then_some(attachments))
}

fn native_words_match(
    drawn: RoutedEventView<'_>,
    pins: Option<&[LinePin]>,
    work: &mut impl Work,
) -> Result<bool> {
    for (word, link) in drawn.edge_words() {
        work.charge_into_error(1)?;
        let expected =
            if pins.is_some_and(|p| matches!(pin_at(p, link.source), LinePin::Confined(_))) {
                1
            } else {
                2
            };
        if word.visits().len() != expected {
            return Ok(false);
        }
    }
    for point in drawn.point_words() {
        work.charge_into_error(1)?;
        if point.visits().len() != 1 {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests;
