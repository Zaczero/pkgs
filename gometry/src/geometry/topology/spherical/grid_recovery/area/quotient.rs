//! Certification of a confined original face with no surviving incidence.
//!
//! Delete only its exclusive boundary. The connected occupied host and its
//! remaining native supports are reconstructed and checked by the ordinary
//! atlas, not inferred from the Boolean result.

use std::ops::Range;

use super::{Carrier, Lattice, OriginalEvents};
use crate::error::Result;
use crate::geographic::spherical_angles::predicates::Direction;
use crate::geometry::sources::{BoundaryRetirement, SourceCatalog, SourcePathKind, SourcePolygon};
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::topology::spherical::decomposition::original::{
    OriginalAtlas, SectorRetirement,
};
use crate::geometry::topology::spherical::graph::SourceFragment;
use crate::geometry::topology::spherical::graph::original::events::EventOrigin;
use crate::geometry::topology::spherical::validity::admit_simple_original_polygons;
use crate::geometry::topology::spherical::world::world_dart;
use crate::geometry::{same_point, same_topological_coordinate};
use crate::work::Work;

/// Geometric proof that a ring cannot bound an open drawn face. A whole
/// member may use a common domain only after every rim has its own proof.
#[derive(Clone, Copy)]
enum CollapseDomain {
    Site(crate::geometry::Point),
    Meridian(f64),
}

impl CollapseDomain {
    fn matches(self, other: Self) -> bool {
        match (self, other) {
            (Self::Site(a), Self::Site(b)) => same_point(a, b),
            (Self::Meridian(a), Self::Meridian(b)) => same_topological_coordinate(a, b),
            _ => false,
        }
    }

    /// Enclose both certified images without adding a longitude or branch.
    fn join(self, other: Self) -> Option<Self> {
        let longitude = |domain| match domain {
            Self::Site(site) => site.x,
            Self::Meridian(x) => x,
        };
        if self.matches(other) {
            Some(self)
        } else if same_topological_coordinate(longitude(self), longitude(other)) {
            Some(Self::Meridian(longitude(self)))
        } else {
            None
        }
    }

    fn admits(self, pin: crate::geometry::Point) -> bool {
        match self {
            Self::Site(site) => same_point(site, pin),
            Self::Meridian(longitude) => same_topological_coordinate(pin.x, longitude),
        }
    }
}

/// Which original rings the geometric nomination may retire. An isolated
/// hole retains its polygon, because the shell and its other holes stay live.
#[derive(Clone, Copy)]
enum RetirementTarget<'source> {
    Member(&'source SourcePolygon),
    Hole {
        index: usize,
        member: &'source SourcePolygon,
    },
}

impl RetirementTarget<'_> {
    fn paths(self) -> Range<usize> {
        match self {
            Self::Member(member) => member.paths.clone(),
            Self::Hole { index, .. } => index..index.wrapping_add(1),
        }
    }
}

/// A nonempty set of original rims proved confined in one drawn domain.
struct NominatedRetirement<'source> {
    target: RetirementTarget<'source>,
    /// Winding column of the target's first rim, in original ring order.
    first_column: usize,
    domain: CollapseDomain,
}

/// One nominated rim's original outside label and its observed bounded face.
struct RimSide {
    outside_selected: bool,
    bounded_face: Option<u32>,
}

/// Authorization for one locally certified boundary, before dependency review.
struct RimProof {
    boundary: BoundaryRetirement,
    displaced: Vec<usize>,
}

/// A nomination's own proof and the candidates whose proofs require it.
#[derive(Default)]
struct RimReview {
    proof: Option<RimProof>,
    required_by: Vec<usize>,
}

/// Withdraw any proof that depended on a failed nomination. A mutually proved
/// cohort stays live unless some member depends on a failed proof.
#[expect(
    clippy::indexing_slicing,
    reason = "the queue and reverse dependencies refer to rows of this same review batch"
)]
fn withdraw_failed_retirements(reviews: &mut [RimReview], work: &mut impl Work) -> Result<()> {
    work.charge_product_into_error(reviews.len(), 1)?;
    let mut blocked = reviews
        .iter()
        .enumerate()
        .filter_map(|(id, review)| review.proof.is_none().then_some(id))
        .collect::<Vec<_>>();
    while let Some(id) = blocked.pop() {
        work.charge_into_error(1)?;
        for dependent in std::mem::take(&mut reviews[id].required_by) {
            work.charge_into_error(1)?;
            if reviews[dependent].proof.take().is_some() {
                blocked.push(dependent);
            }
        }
    }
    Ok(())
}

/// Original authorization that survives retirement and re-admission.
#[derive(Default)]
pub(super) struct Retirement {
    pub(super) paths: Vec<BoundaryRetirement>,
    /// Point root ordinals originally hosted by a face that disappears.
    pub(super) displaced_roots: std::collections::BTreeSet<usize>,
}

/// Certify an isolated excluded face or a whole member whose rims all
/// contract in a common proved domain. Every proof uses the original
/// embedding, before any of the nominated boundaries is retired.
pub(super) fn confined_boundary_faces<W: Work>(
    sources: &SourceCatalog,
    grid: &Lattice,
    work: &mut W,
) -> Result<Retirement> {
    let frame = sources.spherical_frame();
    work.charge_product_into_error(sources.paths.len(), 1)?;
    let mut candidates = vec![None; sources.paths.len()];
    let mut ring = 0_usize;
    for (candidate, path) in candidates.iter_mut().zip(&sources.paths) {
        let SourcePathKind::Ring { .. } = path.kind else {
            continue;
        };
        let column = ring;
        // Each original path contributes at most one winding column.
        ring = ring.wrapping_add(1);
        if path.edges.is_empty() {
            continue;
        }
        let site = grid.snap(path.edge_endpoint(path.edges.start, false), work)?;
        if !grid.ordinary_area_pin(site) {
            continue;
        }
        let mut one_site = grid.open_cell_outer_bounds(site, work)?.is_some();
        let mut one_meridian = true;
        for source in path.edges.clone() {
            let edge = path.edge_points(source);
            let [_, authored_end] = edge;
            let end = grid.snap(authored_end, work)?;
            if !edge.into_iter().all(|p| grid.ordinary_area_pin(p))
                || !grid.ordinary_area_pin(end)
                || !grid.admits_crossing_span(edge)
                || !same_topological_coordinate(end.x, site.x)
            {
                one_site = false;
                one_meridian = false;
                break;
            }
            let Some(carrier) = Carrier::in_frame(frame, edge, work)? else {
                one_site = false;
                one_meridian = false;
                break;
            };
            one_site =
                one_site && same_point(end, site) && carrier.confined_to_site(grid, site, work)?;
            one_meridian = one_meridian && carrier.confined_to_meridian(grid, site.x, work)?;
            if !one_site && !one_meridian {
                break;
            }
        }
        if one_site {
            *candidate = Some((CollapseDomain::Site(site), column));
        } else if one_meridian {
            *candidate = Some((CollapseDomain::Meridian(site.x), column));
        }
    }
    let mut nominations = Vec::new();
    for polygon in &sources.polygons {
        work.charge_into_error(1)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "every original polygon range addresses the same path nomination column"
        )]
        let member_candidates = &candidates[polygon.paths.clone()];
        let [shell, holes @ ..] = member_candidates else {
            continue;
        };
        work.charge_product_into_error(polygon.paths.len(), 1)?;
        let member = shell.and_then(|(shell_domain, column)| {
            let domain = holes.iter().try_fold(shell_domain, |domain, candidate| {
                domain.join((*candidate)?.0)
            })?;
            Some((domain, column))
        });
        if let Some((domain, column)) = member {
            nominations.push(NominatedRetirement {
                target: RetirementTarget::Member(polygon),
                first_column: column,
                domain,
            });
        } else {
            for (index, &candidate) in polygon.paths.clone().skip(1).zip(holes) {
                if let Some((domain, column)) = candidate {
                    nominations.push(NominatedRetirement {
                        target: RetirementTarget::Hole {
                            index,
                            member: polygon,
                        },
                        first_column: column,
                        domain,
                    });
                }
            }
        }
    }
    if nominations.is_empty() {
        return Ok(Retirement::default());
    }
    let events = OriginalEvents::build_with_work(sources, work)?;
    let atlas = OriginalAtlas::from_events(events, work)?;
    let Some(winding) = admit_simple_original_polygons(sources, &atlas, work)? else {
        return Ok(Retirement::default());
    };
    let events = atlas.events();
    let world = &atlas.semantic;
    // Every rim is compact in a proper nonpolar chart strip; the connected
    // exterior of that strip reaches the pole without crossing the rim.
    // This proof-only germ supplies one original outside label per ring,
    // regardless of ring nesting or an unrelated carrier meeting the pole.
    let chart =
        atlas.computational_face_germs_with_work(&[Direction::Native([0., 0., 1.])], work)?;
    let pole = atlas.semantic_face(*chart.first().expect("one face germ per pole probe"));
    let selected = |column: usize, face| winding.selects(column, face);
    // Shared rim owners can disappear only in one closed retirement cohort.
    // A foreign support with no same-cell nomination is never erasable here.
    work.charge_product_into_error(sources.paths.len(), 1)?;
    let mut owner = vec![None; sources.paths.len()];
    work.charge_product_into_error(nominations.len(), 2)?;
    let mut reviews = std::iter::repeat_with(RimReview::default)
        .take(nominations.len())
        .collect::<Vec<_>>();
    for (id, nomination) in nominations.iter().enumerate() {
        let paths = nomination.target.paths();
        work.charge_product_into_error(paths.len(), 1)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "the nomination names paths in the original path roster"
        )]
        let members = &mut owner[paths];
        members.fill(Some(id));
    }
    'candidate: for (
        id,
        &NominatedRetirement {
            target,
            first_column,
            domain: site,
        },
    ) in nominations.iter().enumerate()
    {
        let paths = target.paths();
        let member = matches!(target, RetirementTarget::Member(_));
        #[expect(
            clippy::indexing_slicing,
            reason = "the retirement target retains its catalogue path range"
        )]
        let original_rims = &sources.paths[paths.clone()];
        let [first, remaining @ ..] = original_rims else {
            unreachable!("a nomination always names at least one original ring");
        };
        let last = remaining.last().unwrap_or(first);
        let edges = first.edges.start..last.edges.end;
        work.charge_product_into_error(paths.len(), 2)?;
        // This interval lies within the admitted original winding columns.
        let last_column = first_column.wrapping_add(paths.len());
        let mut rims = (first_column..last_column)
            .map(|column| RimSide {
                outside_selected: selected(column, pole),
                bounded_face: None,
            })
            .collect::<Vec<_>>();
        // A hole column selects its excluded side; a standalone hole may
        // disappear only if that side is bounded, not the polar background.
        let first_outside = rims
            .first()
            .expect("every nomination has a winding column")
            .outside_selected;
        if !member && first_outside {
            continue;
        }
        let mut require_owner = |source, work: &mut W| -> Result<bool> {
            if edges.contains(&source) {
                return Ok(true);
            }
            charge_lookup(sources.paths.len(), work)?;
            let (path, _) = sources.admitted_edge_path(source);
            #[expect(
                clippy::indexing_slicing,
                reason = "the original edge path identifies its nomination slot in the catalogue"
            )]
            let nominated = owner[path];
            let Some(dependency) = nominated else {
                return Ok(false);
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "the path owner was enrolled in both aligned nomination and review rows"
            )]
            let (other, review) = (&nominations[dependency], &mut reviews[dependency]);
            if !site.matches(other.domain) {
                return Ok(false);
            }
            review.required_by.push(id);
            Ok(true)
        };
        let occurrence_source = |id| {
            let (_, word) = events.occurrence_with_word(id);
            match word.source() {
                SourceFragment::Edge { source, .. } => Some(source),
                SourceFragment::Point { .. } => None,
            }
        };
        let nominated_source = |id| occurrence_source(id).filter(|source| edges.contains(source));
        let mut shared_nodes = std::collections::BTreeSet::new();
        let mut surviving_lines = std::collections::BTreeSet::new();
        let mut split_faces = false;
        let mut hole_neighbor = None;
        let mut same_hole_neighbor = true;
        let mut incident_hole_neighbors = Vec::new();
        for (span, &atom) in world.span_atoms().iter().enumerate() {
            let uses = events
                .atoms()
                .occurrences(events.atoms().atom(atom as usize));
            // The extra tick accompanies one allocated use list.
            work.charge_product_into_error(uses.len().wrapping_add(1), 1)?;
            let Some(source) = uses.iter().copied().find_map(nominated_source) else {
                continue;
            };
            for &use_id in uses {
                let Some(source) = occurrence_source(use_id) else {
                    continue 'candidate;
                };
                charge_lookup(sources.paths.len(), work)?;
                if sources
                    .original_edge_path(source)
                    .is_some_and(|(_, path)| matches!(path.kind, SourcePathKind::Line { .. }))
                {
                    charge_lookup(surviving_lines.len(), work)?;
                    surviving_lines.insert(source);
                    for node in world.span_nodes(events.atoms(), span) {
                        charge_lookup(shared_nodes.len(), work)?;
                        shared_nodes.insert(node);
                    }
                    continue;
                }
                if !require_owner(source, work)? {
                    continue 'candidate;
                }
            }
            charge_lookup(sources.paths.len(), work)?;
            let Some((path, _)) = sources.original_edge_path(source) else {
                continue 'candidate;
            };
            // A nominated source is in this nonempty contiguous path range.
            let offset = path.wrapping_sub(paths.start);
            #[expect(
                clippy::indexing_slicing,
                reason = "one rim row was enrolled for each path of the current nomination"
            )]
            let rim = &mut rims[offset];
            let column = first_column.wrapping_add(offset);
            let faces = world.span_departures(span).each_ref().map(|dart| dart.face);
            let differs = faces.map(|face| selected(column, face) != rim.outside_selected);
            let [face, neighbor] = match differs {
                [true, false] => faces,
                [false, true] => [faces[1], faces[0]],
                _ => continue 'candidate,
            };
            if !member {
                same_hole_neighbor &= *hole_neighbor.get_or_insert(neighbor) == neighbor;
                incident_hole_neighbors.push(neighbor);
            }
            split_faces |= rim
                .bounded_face
                .replace(face)
                .is_some_and(|previous| face != previous);
        }
        // A stored line endpoint can accompany a withdrawn rim only at a
        // node of an exact shared original atom. Adjacent authored edges at
        // that same node keep their original identity and clocks as well.
        let admit_shared_endpoint = |node,
                                     source,
                                     lines: &mut std::collections::BTreeSet<usize>,
                                     work: &mut W|
         -> Result<bool> {
            charge_lookup(shared_nodes.len(), work)?;
            if !shared_nodes.contains(&node) {
                return Ok(false);
            }
            charge_lookup(sources.paths.len(), work)?;
            if !sources
                .original_edge_path(source)
                .is_some_and(|(_, path)| matches!(path.kind, SourcePathKind::Line { .. }))
            {
                return Ok(false);
            }
            charge_lookup(lines.len(), work)?;
            lines.insert(source);
            Ok(true)
        };
        for source in edges.clone() {
            work.charge_into_error(1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "the unprojected atlas starts with one whole word per original edge"
            )]
            let word = &events.words()[source];
            let visits = word.visits();
            let [a, rest @ .., b] = visits else {
                continue 'candidate;
            };
            for &node in [a, b] {
                for origin in events.event_at_id(node).origins() {
                    work.charge_into_error(1)?;
                    let EventOrigin::Endpoint { source, .. } = *origin else {
                        continue 'candidate;
                    };
                    if admit_shared_endpoint(node, source, &mut surviving_lines, work)? {
                        continue;
                    }
                    if !require_owner(source, work)? {
                        continue 'candidate;
                    }
                }
            }
            for &node in rest {
                work.charge_into_error(1)?;
                charge_lookup(shared_nodes.len(), work)?;
                if shared_nodes.contains(&node) {
                    for origin in events.event_at_id(node).origins() {
                        work.charge_into_error(1)?;
                        let EventOrigin::Endpoint { source, .. } = *origin else {
                            continue 'candidate;
                        };
                        if !admit_shared_endpoint(node, source, &mut surviving_lines, work)?
                            && !require_owner(source, work)?
                        {
                            continue 'candidate;
                        }
                    }
                    continue;
                }
                // A transverse event of a line and a necessarily absent rim
                // supplies no station after retirement. The surviving line
                // keeps its original word and is checked again against the
                // remaining arrangement.
                let &[EventOrigin::Crossing { sources: pair }] = events.event_at_id(node).origins()
                else {
                    continue 'candidate;
                };
                let line = match pair {
                    [a, b] if a == source => b,
                    [a, b] if b == source => a,
                    _ => continue 'candidate,
                };
                charge_lookup(sources.paths.len(), work)?;
                if !sources
                    .original_edge_path(line)
                    .is_some_and(|(_, path)| matches!(path.kind, SourcePathKind::Line { .. }))
                {
                    continue 'candidate;
                }
                charge_lookup(surviving_lines.len(), work)?;
                surviving_lines.insert(line);
            }
        }
        if split_faces && surviving_lines.is_empty() {
            continue;
        }
        if rims.iter().any(|rim| rim.bounded_face.is_none()) {
            continue;
        }
        // Keep distinct original atomic faces even when their aggregate
        // member label matches the background (e.g. a nested excluded hole).
        // A transverse line may subdivide the bounded side into several
        // atomic faces, including cells that do not touch the rim. Audit
        // all of them with the same original labels, not just the faces
        // that have a rim dart. Ordinary exclusive candidates need no scan.
        let mut vanished = if surviving_lines.is_empty() {
            rims.iter()
                .filter_map(|rim| rim.bounded_face)
                .collect::<Vec<_>>()
        } else {
            work.charge_product_into_error(world.face_count(), paths.len().wrapping_add(1))?;
            (0..world.face_count() as u32)
                .filter(|&face| {
                    (first_column..last_column)
                        .zip(&rims)
                        .any(|(column, rim)| selected(column, face) != rim.outside_selected)
                })
                .collect()
        };
        work.charge_product_into_error(vanished.len(), vanished.len().bit_width() as usize + 1)?;
        vanished.sort_unstable();
        let steps = u64::from(vanished.len().bit_width()) + 1;
        for (&atom, darts) in world.span_atoms().iter().zip(world.span_darts()) {
            // There are two faces and the lookup depth is bounded by the index width.
            work.charge_into_error(steps.wrapping_mul(2))?;
            let inside = darts
                .each_ref()
                .map(|dart| vanished.binary_search(&dart.face).is_ok());
            if inside[0] || inside[1] {
                let uses = events
                    .atoms()
                    .occurrences(events.atoms().atom(atom as usize));
                work.charge_product_into_error(uses.len(), 1)?;
                if !uses
                    .iter()
                    .copied()
                    .any(|id| nominated_source(id).is_some())
                {
                    for &use_id in uses {
                        charge_lookup(surviving_lines.len(), work)?;
                        let Some(source) = occurrence_source(use_id) else {
                            continue 'candidate;
                        };
                        if surviving_lines.contains(&source) {
                            continue;
                        }
                        // A line entirely hosted by a member that becomes
                        // constant has no remaining host obligation to that
                        // member. The original line and its clocks stay live.
                        // A boundary contact still needs its separate event
                        // proof, and other polygon carriers remain a veto.
                        if !member || inside != [true; 2] {
                            continue 'candidate;
                        }
                        charge_lookup(sources.paths.len(), work)?;
                        if !sources.original_edge_path(source).is_some_and(|(_, path)| {
                            matches!(path.kind, SourcePathKind::Line { .. })
                        }) {
                            continue 'candidate;
                        }
                    }
                }
            }
        }
        let hole_fill = if let RetirementTarget::Hole { index, member } = target {
            let rims = &member.paths;
            // Member rims occupy consecutive winding columns, shell first.
            let shell = first_column.wrapping_sub(index.wrapping_sub(rims.start));
            let holes = shell.wrapping_add(1)..shell.wrapping_add(rims.len());
            Some(move |face, work: &mut W| -> Result<bool> {
                work.charge_product_into_error(rims.len(), 1)?;
                Ok(selected(shell, face)
                    && !holes
                        .clone()
                        .any(|column| column != first_column && selected(column, face)))
            })
        } else {
            None
        };
        // Line darts may split the hole and its neighbor into several faces.
        // Whatever their atomic hosts, both sides must carry the same occupied
        // member label when just this hole is removed. The line still separates
        // any of its own faces in the ordinary post-retirement comparison.
        if let Some(filled) = &hole_fill
            && !surviving_lines.is_empty()
        {
            for &face in vanished.iter().chain(&incident_hole_neighbors) {
                if !filled(face, work)? {
                    continue 'candidate;
                }
            }
        }
        let mut displaced = Vec::new();
        for point in &world.point_hosts {
            work.charge_into_error(steps)?;
            if vanished.binary_search(&point.face).is_err() {
                continue;
            }
            // Every boundary of a member nomination is confined and retires
            // together, so its constant label cannot leave a boundary host.
            // The original point is still subject to the surviving embedding.
            if let Some(filled) = &hole_fill
                && surviving_lines.is_empty()
            {
                let Some(neighbor) = hole_neighbor.filter(|_| same_hole_neighbor) else {
                    continue 'candidate;
                };
                if !filled(point.face, work)? || !filled(neighbor, work)? {
                    continue 'candidate;
                }
            }
            for origin in events.event_at_id(point.node).origins() {
                work.charge_into_error(1)?;
                let EventOrigin::Point { source } = *origin else {
                    continue 'candidate;
                };
                if !site.admits(grid.snap(sources.admitted_point_record(source).point, work)?) {
                    continue 'candidate;
                }
                work.charge_into_error(1)?;
                displaced.push(source);
            }
        }
        work.charge_product_into_error(rims.len(), 1)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "the current nomination ID indexes the aligned review rows"
        )]
        let review = &mut reviews[id];
        review.proof = Some(RimProof {
            boundary: if member {
                BoundaryRetirement::Member {
                    paths,
                    outside_selected: first_outside
                        && !rims.iter().skip(1).any(|rim| rim.outside_selected),
                }
            } else {
                BoundaryRetirement::Hole(paths.start)
            },
            displaced,
        });
    }
    withdraw_failed_retirements(&mut reviews, work)?;
    let mut admitted = Retirement::default();
    for RimProof {
        boundary,
        displaced,
    } in reviews.into_iter().filter_map(|review| review.proof)
    {
        work.charge_into_error(1)?;
        admitted.paths.push(boundary);
        for source in displaced {
            charge_lookup(admitted.displaced_roots.len(), work)?;
            admitted.displaced_roots.insert(source);
        }
    }
    Ok(admitted)
}

/// A closed contact word may erase an atomic disk, not an original polygon
/// member. All its directed boundary darts must belong to the certified
/// contraction, and the surviving atlas must still transport every other
/// face, collar dart and root. This proof has no authority over a candidate
/// face that merely happens to share a winding or an empty host inventory.
pub(super) fn closed_contact_sectors(
    sources: &SourceCatalog,
    atlas: &OriginalAtlas,
    grid: &Lattice,
    nominated_roots: &std::collections::BTreeSet<u32>,
    intervals: &std::collections::BTreeSet<[u32; 2]>,
    forced_apices: &std::collections::BTreeMap<u32, std::collections::BTreeSet<[u32; 2]>>,
    image: impl Fn(u32) -> crate::geometry::Point,
    work: &mut impl Work,
) -> Result<Option<SectorRetirement>> {
    use std::collections::{BTreeMap, BTreeSet};

    use crate::geometry::numerics::product::ExactSign;
    use crate::geometry::topology::spherical::decomposition::original::{
        ErasedSectorRoot, IncidentSectorRoot,
    };
    let mut erased = SectorRetirement::default();
    if intervals.is_empty() {
        return Ok(nominated_roots.is_empty().then_some(erased));
    }
    let world = &atlas.semantic;
    let events = atlas.events();
    let mut boundaries = BTreeMap::<u32, BTreeSet<usize>>::new();
    let mut retained = BTreeSet::new();
    let mut cluster_nodes = BTreeSet::new();
    for span in 0..world.span_atoms().len() {
        let mut ends = world.span_nodes(events.atoms(), span);
        ends.sort_unstable();
        charge_lookup(intervals.len(), work)?;
        let omit = intervals.contains(&ends);
        if omit && !nominated_roots.is_empty() {
            for node in ends {
                charge_lookup(cluster_nodes.len(), work)?;
                cluster_nodes.insert(node);
            }
        }
        for (reversed, departure) in [false, true].into_iter().zip(world.span_departures(span)) {
            let dart = world_dart(span, reversed);
            let face = departure.face;
            if omit {
                charge_lookup(boundaries.len(), work)?;
                let ring = boundaries.entry(face).or_default();
                charge_lookup(ring.len(), work)?;
                ring.insert(dart);
            } else {
                charge_lookup(retained.len(), work)?;
                retained.insert(face);
            }
        }
    }
    for face in &retained {
        charge_lookup(boundaries.len(), work)?;
        boundaries.remove(face);
    }
    if boundaries.is_empty() && nominated_roots.is_empty() {
        return Ok(Some(erased));
    }
    let mut hosts = BTreeMap::<u32, Vec<u32>>::new();
    for point in &world.point_hosts {
        charge_lookup(boundaries.len(), work)?;
        if boundaries.contains_key(&point.face) {
            charge_lookup(hosts.len(), work)?;
            hosts.entry(point.face).or_default().push(point.node);
        }
    }
    let owns_point = |node: u32, site, work: &mut _| -> Result<bool> {
        let origins = events.event_at_id(node).origins();
        if origins.is_empty() {
            return Ok(false);
        }
        for origin in origins {
            Work::charge_into_error(work, 1)?;
            let EventOrigin::Point { source } = *origin else {
                return Ok(false);
            };
            let record = sources.admitted_point_record(source).point;
            if !grid.ordinary_area_pin(record) || !same_point(site, grid.snap(record, work)?) {
                return Ok(false);
            }
        }
        Ok(true)
    };
    let Some(winding) = admit_simple_original_polygons(sources, atlas, work)? else {
        return Ok(None);
    };
    let predicates = events.predicates();
    for (face, mut boundary) in boundaries {
        let first = *boundary.first().expect("nonempty omitted boundary");
        let start = |dart| world.departure_nodes(events.atoms(), dart)[0];
        let site = image(start(first));
        let center = predicates.original_with_work(sources.spherical_frame(), site, work)?;
        let mut walk = Vec::new();
        let mut nodes = BTreeSet::new();
        let mut neighbor = BTreeSet::new();
        let mut next = first;
        loop {
            charge_lookup(boundary.len(), work)?;
            if !boundary.remove(&next) {
                break;
            }
            let node = start(next);
            charge_lookup(nodes.len(), work)?;
            if !nodes.insert(node)
                || !same_point(site, image(node))
                || predicates.dot_with_work(
                    Direction::Original(&center),
                    events.direction(node),
                    work,
                )? != ExactSign::Positive
            {
                return Ok(None);
            }
            work.charge_into_error(1)?;
            walk.push(node);
            let opposite = world.dart_at(next ^ 1).face;
            charge_lookup(retained.len().wrapping_add(neighbor.len()), work)?;
            if retained.contains(&opposite) {
                neighbor.insert(opposite);
            }
            next = world.dart_at(next).next as usize;
        }
        if next != first || !boundary.is_empty() || walk.len() < 3 {
            return Ok(None);
        }
        // In the common open hemisphere, strict left-side support proves
        // this single cycle bounds the compact disk, not its complement.
        let cycle = || {
            let nodes = walk.iter().copied().enumerate();
            nodes.clone().zip(nodes.cycle().skip(1))
        };
        for ((i, a), (j, b)) in cycle() {
            for (k, &c) in walk.iter().enumerate() {
                work.charge_into_error(1)?;
                if k != i
                    && k != j
                    && predicates.orientation_with_work(
                        events.direction(a),
                        events.direction(b),
                        events.direction(c),
                        work,
                    )? != ExactSign::Positive
                {
                    return Ok(None);
                }
            }
        }
        // Match each original polygon member, not the aggregate result.
        // Native transport still checks every distinct surviving sector
        // and the two directed sides of its remaining ring supports.
        let mut continued = false;
        'neighbors: for adjacent in neighbor {
            for polygon in 0..sources.polygons.len() {
                if winding.occupies(polygon, face, work)?
                    != winding.occupies(polygon, adjacent, work)?
                {
                    continue 'neighbors;
                }
            }
            continued = true;
            break;
        }
        if !continued {
            // A verified authored-tip cycle admits only one grid site.
            // Match its complete boundary, not merely a common literal.
            // No independent point host may disappear with this exception.
            if forced_apices.is_empty() || walk.len() != 3 || hosts.contains_key(&face) {
                return Ok(None);
            }
            let mut matched = false;
            for &tip in &walk {
                charge_lookup(forced_apices.len(), work)?;
                let Some(proof) = forced_apices.get(&tip) else {
                    continue;
                };
                let mut complete = true;
                for ((_, a), (_, b)) in cycle() {
                    charge_lookup(proof.len(), work)?;
                    complete &= proof.contains(&[a.min(b), a.max(b)]);
                }
                matched |= complete;
            }
            if !matched {
                return Ok(None);
            }
        }
        charge_lookup(hosts.len(), work)?;
        if let Some(roots) = hosts.remove(&face) {
            for node in roots {
                charge_lookup(nominated_roots.len(), work)?;
                if !nominated_roots.contains(&node) || !same_point(site, image(node)) {
                    return Ok(None);
                }
                if !owns_point(node, site, work)? {
                    return Ok(None);
                }
                charge_lookup(erased.roots.len(), work)?;
                erased.roots.insert(node, ErasedSectorRoot {
                    face,
                    anchor: *walk.first().expect("the certified boundary is nonempty"),
                });
            }
        }
        charge_lookup(erased.faces.len(), work)?;
        erased.faces.insert(face);
    }
    if erased.roots.len() != nominated_roots.len() {
        // Name actual source-side collars, not an equal winding or an
        // unrelated node on the face. The native owner resolves each dart
        // to its final child and tests the transported face at that node.
        let mut collars = BTreeMap::new();
        for (dart, info) in world.darts().iter().enumerate() {
            charge_lookup(erased.faces.len().wrapping_add(cluster_nodes.len()), work)?;
            if erased.faces.contains(&info.face) {
                continue;
            }
            let ends @ [node, _] = world.departure_nodes(events.atoms(), dart);
            if !cluster_nodes.contains(&node) {
                continue;
            }
            let mut key = ends;
            key.sort_unstable();
            charge_lookup(intervals.len().wrapping_add(collars.len()), work)?;
            if intervals.contains(&key) {
                continue;
            }
            collars
                .entry((info.face, crate::geometry::PointKey::new(image(node))))
                .or_insert(dart);
        }
        for host in &world.point_hosts {
            charge_lookup(nominated_roots.len().wrapping_add(erased.roots.len()), work)?;
            if !nominated_roots.contains(&host.node) || erased.roots.contains_key(&host.node) {
                continue;
            }
            let site = image(host.node);
            charge_lookup(collars.len(), work)?;
            let Some(&departure) = collars.get(&(host.face, crate::geometry::PointKey::new(site)))
            else {
                return Ok(None);
            };
            if !owns_point(host.node, site, work)? {
                return Ok(None);
            }
            charge_lookup(erased.incident_roots.len(), work)?;
            erased.incident_roots.insert(host.node, IncidentSectorRoot {
                face: host.face,
                departure,
            });
        }
    }
    // Both disjoint maps contribute only original nominated roots.
    let accounted = erased.roots.len().wrapping_add(erased.incident_roots.len());
    Ok((accounted == nominated_roots.len()).then_some(erased))
}

#[cfg(test)]
mod tests {
    use super::{BoundaryRetirement, RimProof, RimReview, withdraw_failed_retirements};
    use crate::geometry::test_support::RecordingWork;

    #[test]
    fn failed_rim_withdraws_dependents_without_rejecting_an_independent_cohort() {
        let proof = |index| {
            Some(RimProof {
                boundary: BoundaryRetirement::Hole(index),
                displaced: Vec::new(),
            })
        };
        let mut reviews = [
            RimReview {
                proof: None,
                required_by: vec![1, 1],
            },
            RimReview {
                proof: proof(1),
                required_by: vec![2],
            },
            RimReview {
                proof: proof(2),
                required_by: vec![1],
            },
            RimReview {
                proof: proof(3),
                required_by: vec![4],
            },
            RimReview {
                proof: proof(4),
                required_by: vec![3],
            },
        ];
        let mut work = RecordingWork::with_remaining("retirement review", 12).unwrap();
        withdraw_failed_retirements(&mut reviews, &mut work).unwrap();
        assert_eq!(work.accepted, [5, 1, 1, 1, 1, 1, 1, 1]);
        let remaining = reviews
            .into_iter()
            .filter_map(|review| review.proof)
            .map(|proof| {
                let BoundaryRetirement::Hole(index) = proof.boundary else {
                    panic!("fixture supplied holes")
                };
                index
            })
            .collect::<Vec<_>>();
        assert_eq!(remaining, [3, 4]);
    }
}
