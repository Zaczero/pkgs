//! Validate a proposed grid drawing before publishing it through the exact partition.
//!
//! Admits directed routes, binds original contacts and field donors, and checks
//! the drawn incidence before handing the certified support to overlay selection.

use super::super::embedding::EmbeddingDomain;
use super::super::retained::RetainedDrawing;
use super::super::{
    ExactPartition, ExactRational, ExactSourceInventory, ExpansionBudget, NodeId,
    partition_unique_segments,
};
use super::{
    ContactId, DirectedOccurrence, DrawingConflict, DrawnLinkUse, Nomination, Visit, along,
};
use crate::collections::collection_hash_state;
use crate::error::{ResourceError, Result};
use crate::geometry::graph::support::OriginalSupport;
use crate::geometry::ordinates::{GridCrossingKey, RootId, RootRequest};
use crate::geometry::overlay::noding::dedup_undirected_segments_sourced;
use crate::geometry::segments::contact;
use crate::geometry::{
    ChartMetric, CoordinateAxes, GeometryErrorKind, HashMap, OverlayOp, PointKey, Segment, Shape,
    SourceArcContext, XY,
};
use crate::work::Unmetered;

/// Field requests that agree on one literal site and its original event.
pub(super) struct SiteRequests {
    event: Option<ContactId>,
    requests: Vec<(RootRequest, bool)>,
}

impl SiteRequests {
    /// Keep literal endpoint records. For generated contributions from one
    /// root, a retained original event outranks an inverse-only station.
    fn settle(self, site: XY, segments: &[Segment]) -> Result<Vec<RootRequest>> {
        let mut request = self.requests;
        request.sort_unstable_by_key(|(request, _)| request.root().index());
        let mut fields = Vec::new();
        let mut pending = request.into_iter().peekable();
        while let Some((first, original)) = pending.next() {
            let root = first.root();
            if pending.peek().is_none_or(|(next, _)| next.root() != root) {
                fields.push(first);
                continue;
            }
            let work = &mut Unmetered;
            #[expect(
                clippy::indexing_slicing,
                reason = "isolated roots bind once; repeated root requests name an admitted original segment"
            )]
            let edge = segments[root.index()];
            let group = std::iter::from_fn(|| pending.next_if(|(next, _)| next.root() == root));
            let [literal_x, literal_y] = [site.x, site.y].map(ExactRational::from_f64);
            let score = |request: &RootRequest, work: &mut Unmetered| {
                let position = |start, end, work: &mut Unmetered| {
                    let start = ExactRational::from_f64(start);
                    let end = ExactRational::from_f64(end);
                    start.try_add_with_work(
                        &end.try_subtract_with_work(&start, work)?
                            .try_product_with_work(request.parameter(), work)?,
                        work,
                    )
                };
                let x = position(edge.start.x, edge.end.x, work)?;
                let y = position(edge.start.y, edge.end.y, work)?;
                GridCrossingKey::new([&x, &y], [&literal_x, &literal_y], work)
            };
            let mut generated: Option<(RootRequest, bool)> = None;
            let mut stored = false;
            for (request, retained) in std::iter::once((first, original)).chain(group) {
                if request.parameter().is_zero() || request.parameter().is_one() {
                    stored = true;
                    fields.push(request);
                } else if !stored {
                    if let Some((before, before_retained)) = &generated {
                        // A straight carrier's inverse cell is one interval:
                        // distinct inverse-only stations require an intervening
                        // original mark at the same literal.
                        if retained
                            && (!*before_retained
                                || score(&request, work)?
                                    .compare(&score(before, work)?, work)?
                                    .is_lt())
                        {
                            generated = Some((request, retained));
                        }
                    } else {
                        generated = Some((request, retained));
                    }
                }
            }
            if !stored && let Some((request, _)) = generated {
                fields.push(request);
            }
        }
        Ok(fields)
    }
}

/// The producer decides which occurrence contacts must agree. This table
/// prevents an admitted event splitting across sites or unrelated visits
/// silently acquiring a shared node. It does not decide source-cell admission.
struct ContactSites {
    by_site: HashMap<PointKey, SiteRequests>,
    by_event: HashMap<ContactId, PointKey>,
}

impl ContactSites {
    fn bind(
        &mut self,
        site: XY,
        event: Option<ContactId>,
        request: RootRequest,
        retained: bool,
    ) -> std::result::Result<(), DrawingConflict> {
        use std::collections::hash_map::Entry;
        let site = PointKey::new(site);
        if let Some(event) = event {
            match self.by_event.entry(event) {
                Entry::Vacant(slot) => {
                    slot.insert(site);
                },
                Entry::Occupied(slot) if *slot.get() == site => {},
                Entry::Occupied(_) => return Err(DrawingConflict::UnboundContact),
            }
        }
        match self.by_site.entry(site) {
            Entry::Vacant(slot) => {
                slot.insert(SiteRequests {
                    event,
                    requests: vec![(request, retained)],
                });
            },
            Entry::Occupied(mut slot) if event.is_some() && slot.get().event == event => {
                slot.get_mut().requests.push((request, retained));
            },
            Entry::Occupied(_) => return Err(DrawingConflict::UnboundContact),
        }
        Ok(())
    }
}

/// One nonzero input link, borrowing its actual directed source visits.
/// Deduplication ordinals refer to this row, not to a second route index.
struct CandidateLink<'a> {
    root: u32,
    visits: &'a [Visit; 2],
}

impl CandidateLink<'_> {
    fn segment(&self) -> Segment {
        let [start, end] = self.visits.each_ref().map(|visit| visit.site);
        Segment { start, end }
    }

    const fn next_link(&self) -> Option<DrawnLinkUse> {
        let [start, _] = self.visits;
        start.next_link
    }

    fn occurrence(&self) -> Option<DirectedOccurrence> {
        let [start, end] = self.visits;
        DirectedOccurrence::between(self.root as usize, start, end)
    }
}

/// A cut attributed to a fixed operand point or to another drawn link. A
/// paired cut rules out coexistence, not either link in isolation.
#[derive(Clone, Copy, Debug)]
pub(super) enum CutCause {
    Point(XY),
    Link(Segment),
}

#[cfg(test)]
impl CutCause {
    pub(super) fn clears(self, link: Segment) -> bool {
        use crate::geometry::segments::contact::{Contact, segment_contact_exact};
        let other = match self {
            Self::Point(site) => Segment {
                start: site,
                end: site,
            },
            Self::Link(other) => other,
        };
        match segment_contact_exact(link, other) {
            Contact::Disjoint => true,
            Contact::Touch(endpoint) => {
                let p = endpoint.point(link, other);
                [link.start, link.end].contains(&p) && [other.start, other.end].contains(&p)
            },
            Contact::Cross | Contact::Collinear => false,
        }
    }
}

pub(super) fn canonical_link(mut link: Segment) -> Segment {
    if (link.start.x, link.start.y) > (link.end.x, link.end.y) {
        std::mem::swap(&mut link.start, &mut link.end);
    }
    link
}

pub(super) const fn link_key(link: Segment) -> [f64; 4] {
    [link.start.x, link.start.y, link.end.x, link.end.y]
}

/// Literal directed link identity. All sites are finite, and signed zeros
/// identify the same XY position.
fn same_link(a: Segment, b: Segment) -> bool {
    a.start == b.start && a.end == b.end
}

fn least_other_link(links: impl Iterator<Item = Segment>, link: Segment) -> Option<Segment> {
    links
        .map(canonical_link)
        .filter(|&other| !same_link(other, link))
        .min_by(|a, b| {
            link_key(*a)
                .partial_cmp(&link_key(*b))
                .expect("finite drawn sites")
        })
}

#[cfg(test)]
pub(super) fn authorize_drawn_contacts(
    partition: &ExactPartition<'_>,
    visits: HashMap<PointKey, SiteRequests>,
) -> Result<std::result::Result<Vec<SiteRequests>, ContactRejection>> {
    authorize_contacts_with(
        partition,
        visits,
        |span| std::iter::once(partition.unique[partition.span_at(span).unique as usize]),
        partition.unique.iter().copied(),
    )
}

/// A rejection tied to the literal proposed drawing, before attribution to a route.
#[derive(Debug)]
pub(super) enum ContactRejection {
    Uncertified,
    Unsupported,
    Cut { link: Segment, cause: CutCause },
}

fn authorize_contacts_with<'a, L: Iterator<Item = Segment> + 'a>(
    partition: &'a ExactPartition<'_>,
    mut visits: HashMap<PointKey, SiteRequests>,
    contributors: impl Fn(usize) -> L,
    input_links: impl Iterator<Item = Segment>,
) -> Result<std::result::Result<Vec<SiteRequests>, ContactRejection>> {
    let mut first: Option<(Segment, ExactRational, NodeId)> = None;
    for (id, span) in partition.spans.iter().enumerate() {
        for link in contributors(id).map(canonical_link) {
            if first
                .as_ref()
                .is_some_and(|(before, ..)| link_key(*before) < link_key(link))
            {
                continue;
            }
            for node in [span.start, span.end] {
                let stored = partition.stored_key(node.0 as usize);
                if ![
                    Some(PointKey::new(link.start)),
                    Some(PointKey::new(link.end)),
                ]
                .contains(&stored)
                {
                    let fraction = along(link, partition, node)?;
                    if let Some((before, previous, _)) = &first
                        && same_link(*before, link)
                        && !fraction.try_cmp(previous)?.is_lt()
                    {
                        continue;
                    }
                    first = Some((link, fraction, node));
                }
            }
        }
    }
    if let Some((link, _, node)) = first {
        let point = partition.nearest_xy(node);
        let cause = if partition.point_nodes.contains(&node) {
            Some(CutCause::Point(point))
        } else if partition.stored_key(node.0 as usize).is_some() {
            // Canonical atoms retain one unique representative. A fully
            // absorbed partial overlap may have no atom represented by the
            // shorter link; consult the drawn input links, not the representatives.
            least_other_link(
                input_links
                    .filter(|other| contact::point_on_segment(point, other.start, other.end)),
                link,
            )
            .map(CutCause::Link)
        } else {
            least_other_link(
                partition
                    .spans
                    .iter()
                    .enumerate()
                    .filter(|(_, span)| span.start == node || span.end == node)
                    .flat_map(|(id, _)| contributors(id)),
                link,
            )
            .map(CutCause::Link)
        };
        return Ok(Err(cause.map_or(ContactRejection::Unsupported, |cause| {
            ContactRejection::Cut { link, cause }
        })));
    }
    let mut fields = Vec::with_capacity(partition.node_count());
    for node in 0..partition.node_count() {
        let Some(key) = partition.stored_key(node) else {
            return Ok(Err(ContactRejection::Uncertified));
        };
        let Some(site) = visits.remove(&key) else {
            return Ok(Err(ContactRejection::Uncertified));
        };
        fields.push(site);
    }
    Ok(Ok(fields))
}

/// Select with the ordinary exact cell owner, using a single admitted native
/// routed partition. The caller must already have admitted grid sites and
/// directed visits; this function validates actual drawn contacts, not the
/// planner's source-cell or face-preservation proofs.
///
/// The admitted member view supplies line and polygon ownership. Input carries
/// every required event; an optional unbound visit cannot share a literal site.
/// A coincident link needs original overlap or independently forced support
/// from every original atom. Matching endpoint events alone is insufficient.
/// Without a shared-link prover, report every pair that needs separation
/// instead of accepting any coincidence between different atoms.
/// Polygon faces are selected only by the original shell-minus-hole program.
pub(super) fn select_routed<M: ChartMetric>(
    source: &ExactSourceInventory,
    routes: &[Vec<Visit>],
    isolated: &[(XY, Option<ContactId>)],
    operation: OverlayOp,
    axes: CoordinateAxes,
    boundaries: &[(u32, PointKey)],
    active_rings: &[bool],
    context: &SourceArcContext<'_, '_, M>,
    mut forces_link: Option<impl FnMut(usize, Segment) -> Result<bool>>,
    preserve: impl FnOnce(
        &RetainedDrawing,
        &OriginalSupport,
        &ExactPartition<'_>,
        &[Vec<(usize, bool)>],
    ) -> Result<Option<DrawingConflict>>,
) -> Result<std::result::Result<Shape, DrawingConflict>> {
    if source.source_catalog.edge_count() != source.source_segments.len()
        || routes.len() != source.source_segments.len()
        || isolated.len() != source.source_catalog.points.len()
    {
        return Err(GeometryErrorKind::message(
            "unqualified Cartesian grid line/point inventory",
        ));
    }
    let hash = collection_hash_state()?.clone();
    let mut contacts = ContactSites {
        by_site: HashMap::with_hasher(hash.clone()),
        by_event: HashMap::with_hasher(hash),
    };
    let mut budget = ExpansionBudget::new(operation.name(), "joint grid partition");
    let mut links = Vec::new();
    let mut point_images = Vec::with_capacity(isolated.len());
    for (source_id, word) in routes.iter().enumerate() {
        if word.is_empty() {
            continue;
        }
        let root =
            RootId::from_index(u32::try_from(source_id).map_err(|_| ResourceError::SizeOverflow)?);
        let (Some(first), Some(last)) = (word.first(), word.last()) else {
            return Ok(Err(DrawingConflict::Uncertified));
        };
        budget.add(word.len().saturating_sub(2))?;
        if !first.parameter.is_zero() || !last.parameter.is_one() {
            return Ok(Err(DrawingConflict::Uncertified));
        }
        for visits @ [a, b] in word.array_windows::<2>() {
            if !a.parameter.try_cmp(&b.parameter)?.is_lt() {
                return Ok(Err(DrawingConflict::Uncertified));
            }
            if a.site == b.site {
                continue;
            }
            links.push(CandidateLink {
                root: root.index() as u32,
                visits,
            });
        }
        for visit in word {
            let request =
                RootRequest::new_with_work(root, visit.parameter.clone(), &mut Unmetered)?;
            if let Err(conflict) = contacts.bind(visit.site, visit.event, request, visit.retained) {
                return Ok(Err(conflict));
            }
        }
    }
    for (index, &(point, event)) in isolated.iter().enumerate() {
        let root = source
            .source_catalog
            .edge_count()
            .checked_add(index)
            .and_then(|id| u32::try_from(id).ok())
            .ok_or(ResourceError::SizeOverflow)?;
        let request = RootRequest::new_with_work(
            RootId::from_index(root),
            ExactRational::zero(),
            &mut Unmetered,
        )?;
        if let Err(conflict) = contacts.bind(point, event, request, true) {
            return Ok(Err(conflict));
        }
        point_images.push(point);
    }
    let segments = || links.iter().map(CandidateLink::segment);
    let (unique, provenance_input) = dedup_undirected_segments_sourced(segments())?;
    let input_link = |id: u32| {
        links
            .get(id as usize)
            .expect("partition provenance names an admitted input link")
    };
    let next_link = |id| input_link(id).next_link();
    let mut first_unbacked = None;
    let mut pinches = Vec::new();
    let mut atom_uses = Vec::with_capacity(unique.len());
    for (&segment, group) in unique.iter().zip(provenance_input.iter()) {
        if let [first, _, ..] = group {
            let original = next_link(first.0).map(|use_| use_.link.atom);
            if original.is_none()
                || group
                    .iter()
                    .any(|&(link, _)| next_link(link).map(|use_| use_.link.atom) != original)
            {
                let Some(forces_link) = forces_link.as_mut() else {
                    let [(a, _), (b, _)] = group else {
                        return Ok(Err(DrawingConflict::Uncertified));
                    };
                    let (Some(a), Some(b)) = (next_link(*a), next_link(*b)) else {
                        return Ok(Err(DrawingConflict::Uncertified));
                    };
                    pinches.push([a.link, b.link]);
                    continue;
                };
                for &(link, _) in group {
                    let Some(atom) = next_link(link).map(|use_| use_.link.atom) else {
                        return Ok(Err(DrawingConflict::Uncertified));
                    };
                    if !forces_link(atom, segment)? {
                        let chord = canonical_link(segment);
                        if first_unbacked
                            .as_ref()
                            .is_none_or(|(earlier, _)| link_key(chord) < link_key(*earlier))
                        {
                            first_unbacked = Some((chord, group));
                        }
                        break;
                    }
                }
            }
        }
        // Count each original atom in its own direction, once. Root
        // occurrences (and their separate field votes) remain below.
        let mut bindings = group
            .iter()
            .filter_map(|&(link, rev)| {
                next_link(link).map(|use_| (use_.link.atom, rev ^ use_.reversed))
            })
            .collect::<Vec<_>>();
        bindings.sort_unstable();
        bindings.dedup();
        atom_uses.push(bindings);
    }
    if !pinches.is_empty() {
        return Ok(Err(DrawingConflict::Pinches(pinches)));
    }
    if let Some((_, group)) = first_unbacked {
        return Ok(Err(DrawingConflict::UnbackedRun(
            group
                .iter()
                .filter_map(|&(id, _)| {
                    input_link(id).occurrence().map(|occurrence| Nomination {
                        occurrence,
                        clock: None,
                        relative_axis: false,
                    })
                })
                .collect(),
        )));
    }
    let mut partition =
        partition_unique_segments::<false>(&unique, &provenance_input, &point_images, &mut budget)?;
    let contacts = match authorize_contacts_with(
        &partition,
        contacts.by_site,
        |span| {
            partition
                .owners(span)
                .iter()
                .map(|&(link, _)| input_link(link).segment())
        },
        segments(),
    )? {
        Ok(fields) => fields,
        Err(ContactRejection::Cut { link, cause }) => {
            let other = match cause {
                CutCause::Point(point) => {
                    debug_assert!(point != link.start && point != link.end);
                    None
                },
                CutCause::Link(link) => Some(link),
            };
            let mut affected = unique
                .iter()
                .zip(provenance_input.iter())
                .filter(|(segment, _)| {
                    let chord = canonical_link(**segment);
                    same_link(chord, link) || other.is_some_and(|other| same_link(chord, other))
                })
                .flat_map(|(_, group)| {
                    group
                        .iter()
                        .filter_map(|&(id, _)| next_link(id).map(|use_| use_.link))
                })
                .collect::<Vec<_>>();
            affected.sort_unstable();
            affected.dedup();
            if affected.is_empty() {
                return Ok(Err(DrawingConflict::UnsupportedContact));
            }
            return Ok(Err(DrawingConflict::ContactCut(affected)));
        },
        Err(ContactRejection::Uncertified) => return Ok(Err(DrawingConflict::Uncertified)),
        Err(ContactRejection::Unsupported) => return Ok(Err(DrawingConflict::UnsupportedContact)),
    };
    partition.provenance = partition
        .provenance
        .try_remap_sources(|link| Ok(input_link(link).root))?;
    let point_rows = source
        .source_catalog
        .points
        .iter()
        .map(|point| point.row as u32)
        .collect::<Vec<_>>();
    let partition = source.finish_partition(partition, EmbeddingDomain::Plane);
    let drawing = RetainedDrawing::build(&partition, operation.name(), &mut budget)?;
    let (support, vanished) = drawing.routed_support(
        source,
        &partition,
        MemberSupport {
            point_rows: &point_rows,
            boundaries,
        },
        active_rings,
        &mut Unmetered,
    )?;
    if let Some(conflict) = preserve(&drawing, &support, &partition, &atom_uses)? {
        return Ok(Err(conflict));
    }
    let mut fields = if axes == CoordinateAxes::XY {
        Vec::new()
    } else {
        contacts
            .into_iter()
            .enumerate()
            .map(|(node, site)| {
                site.settle(
                    partition.nearest_xy(NodeId(node as u32)),
                    &source.source_segments,
                )
            })
            .collect::<Result<Vec<_>>>()?
    };
    if source.polygon_count() != 0 {
        let images = &drawing.cells.graph.node_images;
        debug_assert!(fields.is_empty() || fields.len() == images.len());
        for (requests, &site) in fields.iter_mut().zip(images) {
            requests.retain(|request| {
                let Some(ring) = source
                    .source_rings
                    .get(request.root().index())
                    .copied()
                    .flatten()
                else {
                    return true;
                };
                if vanished.binary_search(&(ring as usize)).is_ok() {
                    return false;
                }
                let polygon = source.polygon_for_ring(ring as usize) as usize;
                let row = source.polygon_operand_at(polygon) as usize;
                support
                    .polygons
                    .support(&support.rows, polygon, row)
                    .node(site as usize)
            });
        }
    }
    source
        .select_overlay_shape(
            &partition,
            operation,
            axes,
            false,
            context,
            &mut budget,
            Some(RoutedSelection {
                fields,
                drawing,
                support,
            }),
        )
        .map(Ok)
}

/// Membership at published endpoints belongs to surviving original members,
/// not zero-length carriers or even-degree reconstructed junctions.
#[derive(Clone, Copy)]
pub(in crate::geometry::overlay::exact_partition) struct MemberSupport<'a> {
    pub(in crate::geometry::overlay::exact_partition) point_rows: &'a [u32],
    pub(in crate::geometry::overlay::exact_partition) boundaries: &'a [(u32, PointKey)],
}

/// Certified drawing, original membership, and surviving field donors for overlay selection.
pub(in crate::geometry::overlay::exact_partition) struct RoutedSelection {
    pub(in crate::geometry::overlay::exact_partition) fields: Vec<Vec<RootRequest>>,
    pub(in crate::geometry::overlay::exact_partition) drawing: RetainedDrawing,
    pub(in crate::geometry::overlay::exact_partition) support: OriginalSupport,
}
