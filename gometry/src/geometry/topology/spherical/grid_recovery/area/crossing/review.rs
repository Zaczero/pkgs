//! Bind a reviewed native drawing to the unchanged original spherical atlas.
//!
//! Review associates candidate nodes, refinements and shared children with
//! original identities before asking the atlas to compare hosts. It does not
//! choose candidate coordinates, resolve an edit or pick a retry.

use std::collections::{BTreeMap, BTreeSet};

use super::{OriginalAliases, RimAttachments};
use crate::error::{ResourceError, Result};
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::topology::spherical::decomposition::original::{
    AttachmentHost, HostDisagreement, HostReview, HostTransport, NodeImageSlots, OriginalAtlas,
    SectorRetirement,
};
use crate::geometry::topology::spherical::graph::{OriginalEvents, SourceFragment};
use crate::geometry::{Point, PointKey};
use crate::work::Work;

/// The original identities and contractions shared by every drawing attempt.
pub(super) struct OriginalEmbedding<'a> {
    pub(super) atlas: &'a OriginalAtlas,
    /// Original representative of each admitted literal site.
    pub(super) sites: &'a BTreeMap<PointKey, usize>,
    /// Original event identities and their authorized identifications.
    pub(super) aliases: &'a OriginalAliases,
    pub(super) contracted: &'a BTreeSet<[u32; 2]>,
    pub(super) sectors: &'a SectorRetirement,
    pub(super) folded: &'a BTreeSet<[u32; 2]>,
    pub(super) anchored_folds: &'a BTreeMap<[u32; 2], (u32, bool)>,
}

/// Candidate shared children keyed by drawn ends, with their original parents.
pub(super) type SharedChildren<K> = BTreeMap<[K; 2], BTreeSet<[u32; 2]>>;

/// Evidence from this drawing alone; cannot be reused for another retry.
pub(super) struct DrawingEvidence<'a> {
    pub(super) refinements: &'a BTreeMap<[u32; 2], Vec<PointKey>>,
    pub(super) induced_hosts: &'a BTreeMap<PointKey, AttachmentHost>,
    pub(super) attachments: RimAttachments,
    pub(super) shared_children: &'a SharedChildren<PointKey>,
    pub(super) join: EmbeddingJoin,
}

/// Additional correspondence certified by this drawing's special review path.
pub(super) enum EmbeddingJoin {
    Ordinary,
    Sewn([[u32; 2]; 2]),
    BoundaryWire([u32; 2]),
}

/// Result of binding a candidate drawing to the original atlas.
pub(super) enum EmbeddingReview {
    Accepted(OriginalAtlas),
    HostDisagreement(OriginalAtlas, HostDisagreement),
    Unresolved,
}

/// Rebind certified shared children after ordinary noding. Every endpoint
/// must have exactly one native event; neither native aliases nor a missing
/// event may be repaired by guessing a correspondence here.
fn bind_shared_children(
    candidate: &OriginalEvents,
    children: &SharedChildren<PointKey>,
    work: &mut impl Work,
) -> Result<Option<SharedChildren<u32>>> {
    if children.is_empty() {
        return Ok(Some(BTreeMap::new()));
    }
    let mut endpoints = BTreeMap::new();
    for child in children.keys() {
        for &site in child {
            charge_lookup(endpoints.len(), work)?;
            endpoints.entry(site).or_insert(None);
        }
    }
    for id in 0..candidate.events().len() {
        charge_lookup(endpoints.len(), work)?;
        let Some(Ok([x, y])) = candidate.routed_xy(id as u32) else {
            return Ok(None);
        };
        if let Some(slot) = endpoints.get_mut(&PointKey::new(Point::new_raw_xy(x, y)))
            && slot.replace(id as u32).is_some()
        {
            return Ok(None);
        }
    }
    let mut native = BTreeMap::new();
    for (child, parents) in children {
        charge_lookup(endpoints.len(), work)?;
        charge_lookup(endpoints.len(), work)?;
        let [Some(a), Some(b)] = child.map(|site| {
            *endpoints
                .get(&site)
                .expect("each shared child endpoint was enrolled")
        }) else {
            return Ok(None);
        };
        if a == b || parents.len() < 2 {
            return Ok(None);
        }
        work.charge_product_into_error(parents.len(), 1)?;
        charge_lookup(native.len(), work)?;
        if native
            .insert([a.min(b), a.max(b)], parents.clone())
            .is_some()
        {
            return Ok(None);
        }
    }
    Ok(Some(native))
}

impl OriginalEmbedding<'_> {
    /// Compare a drawing whose link words already passed their native visit audit.
    pub(super) fn review(
        &self,
        candidate: OriginalEvents,
        DrawingEvidence {
            refinements,
            induced_hosts,
            mut attachments,
            shared_children,
            join,
        }: DrawingEvidence<'_>,
        work: &mut impl Work,
    ) -> Result<EmbeddingReview> {
        let Self {
            atlas: before,
            sites: seen,
            aliases: classes,
            contracted,
            sectors,
            folded,
            anchored_folds,
        } = *self;
        let (boundary_wire, sewn) = match join {
            EmbeddingJoin::Ordinary => (None, None),
            EmbeddingJoin::Sewn(ends) => (None, Some(ends)),
            EmbeddingJoin::BoundaryWire(ends) => (Some(ends), None),
        };
        let original = before.events();
        let mut shared_sites = BTreeSet::new();
        for (child, parents) in shared_children {
            for &parent in parents {
                for &site in child {
                    charge_lookup(shared_sites.len(), work)?;
                    shared_sites.insert((parent, site));
                }
            }
        }
        let mut reused = 0_usize;
        let mut knots = BTreeMap::new();
        for (ends, chain) in refinements {
            for &site in chain {
                let census = seen
                    .len()
                    .checked_add(knots.len())
                    .ok_or(ResourceError::SizeOverflow)?;
                charge_lookup(census, work)?;
                if let Some(AttachmentHost::Line { spans, .. }) = induced_hosts.get(&site) {
                    charge_lookup(spans.len(), work)?;
                    if !spans.contains(ends) {
                        return Ok(EmbeddingReview::Unresolved);
                    }
                    // The named chains share one final node, not a span. The
                    // atlas checks multiplicity and the native fan at that node.
                    knots.entry(site).or_insert(None);
                } else if let Some(AttachmentHost::Fold { ends: required, .. }) =
                    induced_hosts.get(&site)
                {
                    charge_lookup(folded.len(), work)?;
                    if required != ends || !folded.contains(ends) {
                        return Ok(EmbeddingReview::Unresolved);
                    }
                    // A folded word may name one native station on both passes.
                    // The atlas checks the exact mirrored chain and both uses.
                    knots.entry(site).or_insert(None);
                } else if !shared_sites.is_empty() && {
                    charge_lookup(shared_sites.len(), work)?;
                    shared_sites.contains(&(*ends, site))
                } {
                    if let std::collections::btree_map::Entry::Vacant(entry) = knots.entry(site) {
                        charge_lookup(seen.len(), work)?;
                        // Only newly inserted knots contribute to this count.
                        reused = reused.wrapping_add(usize::from(seen.contains_key(&site)));
                        entry.insert(None);
                    }
                } else if seen.contains_key(&site) || knots.insert(site, None).is_some() {
                    return Ok(EmbeddingReview::Unresolved);
                }
            }
        }
        let issued = candidate
            .events()
            .len()
            .checked_add(induced_hosts.len())
            .and_then(|count| count.checked_add(reused))
            .ok_or(ResourceError::SizeOverflow)?;
        let expected = seen
            .len()
            .checked_add(knots.len())
            .ok_or(ResourceError::SizeOverflow)?;
        if issued != expected || !super::super::literal_events(&candidate, work)? {
            return Ok(EmbeddingReview::Unresolved);
        }
        let event_count = original.events().len();
        work.charge_product_into_error(event_count, 1)?;
        let mut nodes = NodeImageSlots::new(event_count);
        for id in 0..candidate.events().len() {
            charge_lookup(seen.len(), work)?;
            let Some(Ok([x, y])) = candidate.routed_xy(id as u32) else {
                return Ok(EmbeddingReview::Unresolved);
            };
            let key = PointKey::new(Point::new_raw_xy(x, y));
            if let Some(receipt) = induced_hosts.get(&key) {
                let census = attachments
                    .hosts
                    .len()
                    .checked_add(knots.len())
                    .ok_or(ResourceError::SizeOverflow)?;
                charge_lookup(census, work)?;
                let receipt = match receipt {
                    AttachmentHost::Line { face, spans } => {
                        work.charge_product_into_error(spans.len(), 1)?;
                        AttachmentHost::Line {
                            face: *face,
                            spans: spans.clone(),
                        }
                    },
                    AttachmentHost::Fold { face, ends } => AttachmentHost::Fold {
                        face: *face,
                        ends: *ends,
                    },
                    AttachmentHost::Rim { .. } => return Ok(EmbeddingReview::Unresolved),
                };
                if knots
                    .get_mut(&key)
                    .is_none_or(|node| node.replace(id as u32).is_some())
                    || attachments.hosts.insert(id as u32, receipt).is_some()
                {
                    return Ok(EmbeddingReview::Unresolved);
                }
            }
            let Some(&source) = seen.get(&key) else {
                if let Some(node) = knots.get_mut(&key)
                    && node.replace(id as u32).is_none()
                {
                    continue;
                }
                return Ok(EmbeddingReview::Unresolved);
            };
            if !shared_sites.is_empty() && !induced_hosts.contains_key(&key) {
                charge_lookup(knots.len(), work)?;
                if let Some(slot) = knots.get_mut(&key) {
                    *slot = Some(id as u32);
                }
            }
            if nodes.replace(source, id as u32).is_some() {
                return Ok(EmbeddingReview::Unresolved);
            }
        }
        work.charge_product_into_error(nodes.len(), 1)?;
        let nodes = classes.bind_nodes(nodes);
        let Some(nodes) = nodes else {
            return Ok(EmbeddingReview::Unresolved);
        };
        let original_points = original.original_point_words();
        let candidate_points = candidate
            .routed_view()
            .expect("review requires a routed drawing")
            .point_words();
        if original_points.len() != candidate_points.len() {
            return Ok(EmbeddingReview::Unresolved);
        }
        for (source, (before, after)) in original_points.iter().zip(candidate_points).enumerate() {
            work.charge_into_error(1)?;
            if !matches!(before.source(), SourceFragment::Point { source: owner } if source == owner)
                || !matches!(after.source(), SourceFragment::Point { source: owner } if source == owner)
                || nodes.image(before.ends()[0]) != after.ends()[0]
            {
                return Ok(EmbeddingReview::Unresolved);
            }
        }
        work.charge_product_into_error(candidate.words().len(), 8)?;
        let Some(shared_children) = bind_shared_children(&candidate, shared_children, work)? else {
            return Ok(EmbeddingReview::Unresolved);
        };
        let after = OriginalAtlas::from_events(candidate, work)?;
        let mut refined = BTreeMap::new();
        for (&ends, chain) in refinements {
            work.charge_product_into_error(chain.len(), knots.len().bit_width() as usize + 1)?;
            let Some(chain) = chain
                .iter()
                .map(|site| knots.get(site).copied().flatten())
                .collect::<Option<Vec<_>>>()
            else {
                return Ok(EmbeddingReview::Unresolved);
            };
            charge_lookup(refined.len(), work)?;
            refined.insert(ends, chain);
        }
        for (ends, chain) in attachments.chains {
            charge_lookup(refined.len(), work)?;
            if refined.insert(ends, chain).is_some() {
                return Ok(EmbeddingReview::Unresolved);
            }
        }
        match before.review_hosts(
            &after,
            &HostTransport {
                nodes: &nodes,
                contracted,
                sectors,
                folded,
                anchored_folds,
                refined: &refined,
                attachments: &attachments.hosts,
                shared_children: &shared_children,
                boundary_wire,
                sewn,
            },
            work,
        )? {
            HostReview::Preserved => {},
            HostReview::Unresolved => return Ok(EmbeddingReview::Unresolved),
            HostReview::Disagreement(disagreement) => {
                return Ok(EmbeddingReview::HostDisagreement(after, disagreement));
            },
        }
        Ok(EmbeddingReview::Accepted(after))
    }
}
