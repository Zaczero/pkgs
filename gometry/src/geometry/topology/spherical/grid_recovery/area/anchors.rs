//! Authored endpoint participation in spherical recovery stations.
//!
//! The original vertex, not its drawn site, owns endpoint participation.
//! Explicit point roots remain independent of stored endpoint visits.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use crate::error::Result;
use crate::geometry::sources::{OriginalSourceVertex, SourceCatalog, SourcePathKind};
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::topology::spherical::graph::original::events::EventOrigin;
use crate::geometry::{Point, same_point};
use crate::work::Work;

/// Expected original edge-end incidences at a stored vertex.
#[derive(Clone, Copy)]
pub(super) enum AnchorArity {
    /// One outgoing or incoming edge at the end of an open path.
    Terminal,
    /// Two incidences at a through vertex or ring closure.
    Through,
}

/// Completion state after a stored owner has contributed at least one end.
#[derive(Clone, Copy)]
pub(super) enum AnchorVisits {
    /// One of the two expected incidences has arrived.
    AwaitingSecond,
    /// The sole incidence of an open endpoint has arrived.
    Terminal,
    /// Both incidences of a through vertex have arrived.
    Through,
}

impl AnchorVisits {
    /// Admit the first visit and remember whether its original vertex needs another.
    pub(super) const fn first(arity: AnchorArity) -> Self {
        match arity {
            AnchorArity::Terminal => Self::Terminal,
            AnchorArity::Through => Self::AwaitingSecond,
        }
    }

    /// Consume the remaining visit, rejecting excess or conflicting arity.
    pub(super) const fn observe(&mut self, arity: AnchorArity) -> bool {
        if matches!((*self, arity), (Self::AwaitingSecond, AnchorArity::Through)) {
            *self = Self::Through;
            true
        } else {
            false
        }
    }

    /// Whether all expected incidences from the stored vertex are present.
    pub(super) const fn is_complete(self) -> bool {
        !matches!(self, Self::AwaitingSecond)
    }

    /// Whether this owner contributes only one departure from the station.
    pub(super) const fn is_terminal(self) -> bool {
        matches!(self, Self::Terminal)
    }
}

/// Record a visit in the original owner namespace. The caller owns metering.
pub(super) fn observe_owner(
    owners: &mut BTreeMap<OriginalSourceVertex, AnchorVisits>,
    owner: OriginalSourceVertex,
    arity: AnchorArity,
) -> bool {
    match owners.entry(owner) {
        Entry::Vacant(entry) => {
            entry.insert(AnchorVisits::first(arity));
            true
        },
        Entry::Occupied(mut entry) => entry.get_mut().observe(arity),
    }
}

/// Resolve a stored occurrence's original record and endpoint arity.
pub(super) fn stored_anchor(
    sources: &SourceCatalog,
    source: usize,
    end: bool,
) -> (OriginalSourceVertex, AnchorArity) {
    let (_, path) = sources.admitted_edge_path(source);
    let vertex = path.endpoint_vertex(source, end);
    // Admission of a source edge establishes at least two coordinate records.
    let terminal = matches!(path.kind, SourcePathKind::Line { .. })
        && (vertex == 0 || vertex == path.vertex_count().wrapping_sub(1));
    (
        OriginalSourceVertex {
            record: path.record,
            vertex,
        },
        if terminal {
            AnchorArity::Terminal
        } else {
            AnchorArity::Through
        },
    )
}

/// Lend an original-backed literal only when all endpoint owners complete at
/// the same site. An interior carrier cannot supply its own anchor.
pub(super) fn authored_anchor_site<S, P, W>(
    origins: &[EventOrigin],
    mut stored: S,
    mut root: P,
    interior_record: usize,
    work: &mut W,
) -> Result<Option<Point>>
where
    S: FnMut(usize, bool) -> Option<(OriginalSourceVertex, AnchorArity, Point)>,
    P: FnMut(usize) -> Option<Point>,
    W: Work,
{
    let mut site = None;
    let mut owners = BTreeMap::new();
    for &origin in origins {
        work.charge_into_error(1)?;
        let literal = match origin {
            EventOrigin::Endpoint { source, end } => {
                let Some((vertex, arity, literal)) = stored(source, end) else {
                    return Ok(None);
                };
                if vertex.record == interior_record {
                    return Ok(None);
                }
                charge_lookup(owners.len(), work)?;
                if !observe_owner(&mut owners, vertex, arity) {
                    return Ok(None);
                }
                literal
            },
            EventOrigin::Point { source } => {
                let Some(literal) = root(source) else {
                    return Ok(None);
                };
                literal
            },
            EventOrigin::Conditioning { .. } | EventOrigin::Crossing { .. } => return Ok(None),
        };
        if site.is_some_and(|other| !same_point(literal, other)) {
            return Ok(None);
        }
        site = Some(literal);
    }
    work.charge_product_into_error(owners.len(), 1)?;
    if !owners.values().copied().all(AnchorVisits::is_complete) {
        return Ok(None);
    }
    Ok(site)
}

#[cfg(test)]
mod tests {
    use super::{AnchorArity, EventOrigin, OriginalSourceVertex, authored_anchor_site};
    use crate::geometry::{Point, same_point};
    use crate::work::Unmetered;

    #[test]
    fn through_anchor_requires_both_visits_from_its_original_owner() {
        let first = EventOrigin::Endpoint {
            source: 1,
            end: true,
        };
        let second = EventOrigin::Endpoint {
            source: 2,
            end: false,
        };
        let independent = EventOrigin::Endpoint {
            source: 3,
            end: true,
        };
        let site = Point::new_raw_xy(1., 2.);
        let certify = |origins: &[EventOrigin], interior_record| {
            authored_anchor_site(
                origins,
                |source, _| {
                    Some((
                        OriginalSourceVertex {
                            record: if source == 3 { 4 } else { 2 },
                            vertex: 1,
                        },
                        AnchorArity::Through,
                        site,
                    ))
                },
                |_| None,
                interior_record,
                &mut Unmetered,
            )
            .unwrap()
        };
        assert!(certify(&[first, second], 9).is_some_and(|anchor| same_point(anchor, site)));
        assert!(certify(&[first], 9).is_none());
        assert!(certify(&[first, independent], 9).is_none());
        assert!(certify(&[first, second, first], 9).is_none());
        assert!(certify(&[first, second], 2).is_none());
    }
}
