//! Original-support sweep checks and live shortcut contacts for affine coarsening.
//!
//! Original vertices remain a conservative sweep constraint. Only changed
//! shortcuts need mutable indexing; merging unchanged collinear source support
//! leaves both lazy original indexes and the live index empty.

use super::{
    AABB, BulkRTree, ChordIndex, Orientation, PointKey, Segment, XY, orientation, same_point,
    segment_contact_exact, undirected_segment_edge_key,
};

#[cfg(test)]
#[path = "guarded_scratch_tests.rs"]
mod tests;

/// The topology guard behind chain simplification: indexes every original
/// segment and vertex once; a removal is safe when the shortcut crosses no
/// other segment and no foreign vertex lies inside the swept triangle.
/// Original linework can conservatively veto an erased segment. Accepted
/// shortcuts additionally remain indexed until their next replacement, so two
/// different chains cannot collapse onto the same newly constructed chord.
pub(in crate::geometry) struct TopologyGuard<'a> {
    segments: &'a [Segment],
    // Both trees build LAZILY on the first probe: exact-collinear removals
    // (the dominant case on digitized/gridded inputs) are accepted without
    // probing, so an all-collinear pass never pays either bulk load.
    segment_index: std::cell::OnceCell<ChordIndex>,
    vertex_cloud: std::cell::Cell<Vec<[f64; 2]>>,
    vertex_tree: std::cell::OnceCell<BulkRTree<[f64; 2]>>,
    /// Only changed live geometry needs mutable storage; unchanged collinear
    /// coarsening never initializes this allocating tree.
    shortcuts: Option<rstar::RTree<Shortcut>>,
}

/// Changed live geometry. Equality identifies its undirected geometric edge.
#[derive(Clone, Copy)]
struct Shortcut(Segment);

impl PartialEq for Shortcut {
    fn eq(&self, other: &Self) -> bool {
        undirected_segment_edge_key(self.0) == undirected_segment_edge_key(other.0)
    }
}

impl rstar::RTreeObject for Shortcut {
    type Envelope = AABB<[f64; 2]>;

    fn envelope(&self) -> Self::Envelope {
        let Segment { start, end } = self.0;
        AABB::from_corners([start.x.min(end.x), start.y.min(end.y)], [
            start.x.max(end.x),
            start.y.max(end.y),
        ])
    }
}

impl<'a> TopologyGuard<'a> {
    /// Wrap the original segments and the vertex cloud they span.
    ///
    /// `vertex_cloud` is the guard's required XY index payload, gathered by
    /// walking original carriers once. Construction does not allocate.
    pub(in crate::geometry) const fn new(
        segments: &'a [Segment],
        vertex_cloud: Vec<[f64; 2]>,
    ) -> Self {
        Self {
            segments,
            segment_index: std::cell::OnceCell::new(),
            vertex_cloud: std::cell::Cell::new(vertex_cloud),
            vertex_tree: std::cell::OnceCell::new(),
            shortcuts: None,
        }
    }

    fn segment_index(&self) -> &ChordIndex {
        self.segment_index
            .get_or_init(|| ChordIndex::build(self.segments))
    }

    fn vertex_tree(&self) -> &BulkRTree<[f64; 2]> {
        self.vertex_tree
            .get_or_init(|| BulkRTree::bulk_load_with_params(self.vertex_cloud.take()))
    }

    /// Admit and commit a replacement after all metric and protection checks.
    ///
    /// `false` leaves the live interaction index unchanged. `true` removes the
    /// two old shortcut uses and publishes their replacement atomically with
    /// respect to the caller's sequential coarsening walk.
    /// `chain_edges` contains sorted undirected source-edge keys. An empty
    /// slice uses the scalar simplifier's local-endpoint exemption instead.
    pub(in crate::geometry) fn try_remove(
        &mut self,
        prev: XY,
        vertex: XY,
        next: XY,
        chain_edges: &[(PointKey, PointKey)],
    ) -> bool {
        use rstar::RTreeObject as _;

        let unchanged = collinear_subpath(prev, vertex, next);
        if unchanged && self.shortcuts.is_none() {
            return true;
        }
        if !unchanged && !self.original_removal_is_safe(prev, vertex, next, chain_edges) {
            return false;
        }
        let old = [
            Shortcut(Segment {
                start: prev,
                end: vertex,
            }),
            Shortcut(Segment {
                start: vertex,
                end: next,
            }),
        ];
        let replacement = Shortcut(Segment {
            start: prev,
            end: next,
        });
        if !unchanged
            && self.shortcuts.as_ref().is_some_and(|shortcuts| {
                shortcuts
                    .locate_in_envelope_intersecting(replacement.envelope())
                    .any(|other| {
                        !old.contains(other) && !contact_preserves_endpoints(replacement.0, other.0)
                    })
            })
        {
            return false;
        }
        let (removed_first, removed_second) =
            self.shortcuts.as_mut().map_or((false, false), |shortcuts| {
                (
                    shortcuts.remove(&old[0]).is_some(),
                    shortcuts.remove(&old[1]).is_some(),
                )
            });
        if !unchanged || removed_first || removed_second {
            self.shortcuts
                .get_or_insert_with(rstar::RTree::new)
                .insert(replacement);
        }
        true
    }

    fn original_removal_is_safe(
        &self,
        prev: XY,
        vertex: XY,
        next: XY,
        chain_edges: &[(PointKey, PointKey)],
    ) -> bool {
        // The contact guard and the swept-region guard below are separate:
        // the first preserves the embedding against linework contacts, while
        // the second preserves the ownership of vertices inside the region
        // between the old two-edge path and this shortcut.
        let shortcut = Segment {
            start: prev,
            end: next,
        };
        let no_contact = self.segment_index().all_candidates(shortcut, |entry| {
            let chain_segment = if chain_edges.is_empty() {
                // The public scalar simplifier has no shared-chain
                // provenance. Preserve its established local-endpoint
                // exemption; coverage callers always provide the exact
                // source segment view above.
                [entry.segment.start, entry.segment.end]
                    .into_iter()
                    .any(|point| {
                        same_point(point, prev)
                            || same_point(point, vertex)
                            || same_point(point, next)
                    })
            } else {
                chain_edges
                    .binary_search(&undirected_segment_edge_key(entry.segment))
                    .is_ok()
            };
            if chain_segment {
                return true;
            }
            contact_preserves_endpoints(shortcut, entry.segment)
        });
        if !no_contact {
            return false;
        }
        // No foreign vertex inside or on the swept triangle. On the
        // original valid linework, a segment entering this region would have
        // to cross one of its two original sides (already an invalid source
        // contact) or have an endpoint in the region. Thus these two guards
        // preserve swept-region ownership. Newly constructed chord contacts
        // are checked separately against the current shortcut index.
        let (min_x, max_x) = (
            prev.x.min(vertex.x).min(next.x),
            prev.x.max(vertex.x).max(next.x),
        );
        let (min_y, max_y) = (
            prev.y.min(vertex.y).min(next.y),
            prev.y.max(vertex.y).max(next.y),
        );
        let inside = self
            .vertex_tree()
            .locate_in_envelope_intersecting(AABB::from_corners([min_x, min_y], [max_x, max_y]))
            .any(|coords| {
                let point = XY::new(coords[0], coords[1]);
                !(same_point(point, prev) || same_point(point, vertex) || same_point(point, next))
                    && point_in_triangle(point, prev, vertex, next)
            });
        !inside
    }
}

fn point_in_triangle(point: XY, a: XY, b: XY, c: XY) -> bool {
    let oab = orientation(a, b, point);
    let obc = orientation(b, c, point);
    let oca = orientation(c, a, point);
    let clockwise = [oab, obc, oca]
        .iter()
        .all(|&o| o != Orientation::CounterClockwise);
    let counter = [oab, obc, oca].iter().all(|&o| o != Orientation::Clockwise);
    clockwise || counter
}

/// Exactly collinear local coarsening preserves the complete current support.
fn collinear_subpath(prev: XY, vertex: XY, next: XY) -> bool {
    orientation(prev, vertex, next) == Orientation::Collinear
        && vertex.x >= prev.x.min(next.x)
        && vertex.x <= prev.x.max(next.x)
        && vertex.y >= prev.y.min(next.y)
        && vertex.y <= prev.y.max(next.y)
}

/// Existing endpoint contacts survive; crossings and positive-length overlap do not.
fn contact_preserves_endpoints(shortcut: Segment, other: Segment) -> bool {
    match segment_contact_exact(shortcut, other) {
        crate::geometry::Contact::Disjoint => true,
        crate::geometry::Contact::Cross => false,
        crate::geometry::Contact::Touch(endpoint) => {
            let point = endpoint.point(shortcut, other);
            same_point(point, shortcut.start) || same_point(point, shortcut.end)
        },
        contact @ crate::geometry::Contact::Collinear => {
            let span = contact
                .shared_span(shortcut, other)
                .expect("collinear contact has a shared span");
            same_point(span.start, span.end)
                && (same_point(span.start, shortcut.start) || same_point(span.start, shortcut.end))
        },
    }
}
