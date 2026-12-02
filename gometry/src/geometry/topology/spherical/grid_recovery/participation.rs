//! Check routed station and shared-link participation against original authority.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    OriginalEvents, Owners, Point, Result, SiteOwners, SourceFragment, Work, charge_lookup,
};
use crate::geometry::topology::spherical::atoms::AtomGeometry;
use crate::geometry::topology::spherical::graph::original::events::RoutedEventView;

/// Exact authorized common links and their distinct original edge owners.
pub(super) type SharedSpans = BTreeMap<[crate::geometry::PointKey; 2], Owners>;

/// Canonical identity of one unordered pair of literal sites.
pub(super) fn span_key(a: Point, b: Point) -> [crate::geometry::PointKey; 2] {
    let mut keys = [a, b].map(crate::geometry::PointKey::new);
    keys.sort_unstable();
    keys
}

/// A shared station does not license the link to the next station.
pub(super) fn shared_spans(
    events: &OriginalEvents,
    mut literal: impl FnMut(u32) -> Option<Point>,
    work: &mut impl Work,
) -> Result<Option<SharedSpans>> {
    let mut result = SharedSpans::new();
    for atom in events.atoms().atoms() {
        work.charge_into_error(1)?;
        let AtomGeometry::Span([a, b]) = atom.geometry else {
            continue;
        };
        let occurrences = events.atoms().occurrences(atom);
        if occurrences.len() < 2 {
            continue;
        }
        let mut owners = BTreeSet::new();
        for &usage in occurrences {
            let (_, word) = events.occurrence_with_word(usage);
            if let SourceFragment::Edge { source, .. } = word.source() {
                charge_lookup(owners.len(), work)?;
                owners.insert(source);
            }
        }
        if owners.len() < 2 {
            continue;
        }
        let (Some(a), Some(b)) = (literal(a), literal(b)) else {
            return Ok(None);
        };
        let key = span_key(a, b);
        if key[0] == key[1] {
            continue;
        }
        charge_lookup(result.len(), work)?;
        work.charge_product_into_error(owners.len(), 1)?;
        if result.insert(key, owners.into_iter().collect()).is_some() {
            return Ok(None);
        }
    }
    Ok(Some(result))
}

/// Native station admission and run admission are separate. When words
/// already contain precisely their pins, an extra shared atom names whole
/// editable links, not an original incidence or a new publication station.
pub(super) fn joint_participation(
    drawing: RoutedEventView<'_>,
    common_sites: &SiteOwners,
    point_masks: &[Owners],
    expected: &SharedSpans,
    work: &mut impl Work,
) -> Result<Participation> {
    let events = drawing.graph();
    let stations = participation(events, common_sites, point_masks, work)?;
    if !matches!(stations, Participation::Accepted) {
        return Ok(stations);
    }
    let Some(drawn) = shared_spans(
        events,
        |id| {
            let [x, y] = events.routed_xy(id)?.ok()?;
            Some(Point::new_raw_xy(x, y))
        },
        work,
    )?
    else {
        return Ok(Participation::Unresolved);
    };
    work.charge_product_into_error(expected.len(), 1)?;
    for owners in expected.values() {
        work.charge_product_into_error(owners.len(), 1)?;
    }
    if &drawn == expected {
        return Ok(Participation::Accepted);
    }
    let mut conflicts = Vec::new();
    for (index, link) in drawing.links().iter().enumerate() {
        work.charge_into_error(1)?;
        let key = span_key(link.points[0], link.points[1]);
        charge_lookup(drawn.len(), work)?;
        if !drawn.contains_key(&key) {
            continue;
        }
        charge_lookup(expected.len(), work)?;
        if let Some(owners) = expected.get(&key) {
            charge_lookup(owners.len(), work)?;
            if owners.binary_search(&link.source).is_ok() {
                continue;
            }
        }
        let focus = link
            .points
            .into_iter()
            .find(|p| crate::geometry::PointKey::new(*p) == key[0]);
        conflicts.push(LinkConflict {
            link: index,
            site: focus,
        });
    }
    Ok(if conflicts.is_empty() {
        Participation::Unresolved
    } else {
        Participation::Located(conflicts)
    })
}

/// A defect of a candidate link, not a missing original station. An exact
/// drawn crossing need not have a literal XY; the original interval alone
/// can nominate alternate knots for that link.
#[derive(Clone, Copy)]
pub(super) struct LinkConflict {
    /// Ordinal of the candidate link, not an original source edge.
    pub(super) link: usize,
    /// Literal at which the native conflict was found, when available.
    pub(super) site: Option<Point>,
}

/// A clean drawing can be selected. A located conflict nominates links to
/// reconsider; it grants no incidence, span or publication authority.
pub(super) enum Participation {
    Accepted,
    Located(Vec<LinkConflict>),
    Unresolved,
}

pub(super) fn direct_participation(
    events: &OriginalEvents,
    common_sites: &SiteOwners,
    point_masks: &[Owners],
    work: &mut impl Work,
) -> Result<bool> {
    Ok(matches!(
        participation(events, common_sites, point_masks, work)?,
        Participation::Accepted
    ))
}

/// Actual original edge participants at each event of the candidate drawing.
struct StationMasks(Vec<BTreeSet<usize>>);

impl StationMasks {
    /// Record one admitted routed edge incidence, charging before insertion.
    #[expect(
        clippy::indexing_slicing,
        reason = "the routed word's node ID belongs to the event bank that sized these masks"
    )]
    fn record(&mut self, node: u32, source: usize, work: &mut impl Work) -> Result<()> {
        let row = &mut self.0[node as usize];
        charge_lookup(row.len(), work)?;
        row.insert(source);
        Ok(())
    }

    /// Edge participants at this routed node, excluding independent points.
    #[expect(
        clippy::indexing_slicing,
        reason = "each routed point occurrence names a node in the same event bank"
    )]
    fn at(&self, node: u32) -> &BTreeSet<usize> {
        &self.0[node as usize]
    }
}

/// Each link must have just its pins; shared station and point masks must
/// match the certified original ownership. Link words retain input order.
fn participation(
    events: &OriginalEvents,
    common_sites: &SiteOwners,
    point_masks: &[Owners],
    work: &mut impl Work,
) -> Result<Participation> {
    // Each trial link must have just its pins. Accumulate actual source
    // participation per native node before checking all point root words.
    work.charge_product_into_error(events.events().len(), 1)?;
    let mut masks = StationMasks(vec![BTreeSet::new(); events.events().len()]);
    let mut conflicts = Vec::new();
    for (link, word) in events.words().iter().enumerate() {
        work.charge_into_error(1)?;
        if let SourceFragment::Edge { source, .. } = word.source() {
            let visits = word.visits();
            if let &[node] = visits
                && events.routed_collapsed_edge(node, link as u32)
            {
                masks.record(node, source, work)?;
                continue;
            }
            let [first, interior @ .., last] = visits else {
                return Ok(Participation::Unresolved);
            };
            if first == last {
                return Ok(Participation::Unresolved);
            }
            for &node in [first, last] {
                masks.record(node, source, work)?;
            }
            for &node in interior {
                work.charge_into_error(1)?;
                let site = events
                    .routed_xy(node)
                    .and_then(Result::ok)
                    .map(|[x, y]| Point::new_raw_xy(x, y));
                conflicts.push(LinkConflict { link, site });
            }
        }
    }
    let mut common = 0_usize;
    for (index, mask) in masks.0.iter().enumerate() {
        work.charge_into_error(1)?;
        if mask.len() > 1 {
            let Some(Ok([x, y])) = events.routed_xy(index as u32) else {
                return Ok(Participation::Unresolved);
            };
            charge_lookup(common_sites.len(), work)?;
            work.charge_product_into_error(mask.len(), 1)?;
            if !common_sites
                .get(&crate::geometry::PointKey::new(Point::new_raw_xy(x, y)))
                .is_some_and(|expected| mask.iter().eq(expected))
            {
                return Ok(Participation::Unresolved);
            }
            common = common.wrapping_add(1);
        }
    }
    if common != common_sites.len() {
        return Ok(Participation::Unresolved);
    }
    for word in events.words() {
        work.charge_into_error(1)?;
        if let SourceFragment::Point { source } = word.source() {
            let &[node] = word.visits() else {
                return Ok(Participation::Unresolved);
            };
            let actual = masks.at(node);
            work.charge_product_into_error(actual.len(), 1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "point masks are indexed in the original point-occurrence order used by routed point words"
            )]
            let expected = &point_masks[source];
            if !actual.iter().eq(expected) {
                return Ok(Participation::Unresolved);
            }
        }
    }
    Ok(if conflicts.is_empty() {
        Participation::Accepted
    } else {
        Participation::Located(conflicts)
    })
}
