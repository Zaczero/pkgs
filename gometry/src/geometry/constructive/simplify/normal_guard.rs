//! Transient shortcut interactions over one canonical normal-sphere construction.
//!
//! The source owner lends native node directions. This index tracks only live
//! curve support and explicit constrained points; it never nodes curves or
//! assigns polygon membership. Accepted replacements update the same index.

use rstar::{AABB, RTree, RTreeObject};

use crate::error::Result;
use crate::geometry::ExactDyadic;
use crate::geometry::interval::Interval;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::tessellation::exact::incidence::determinant3;

#[cfg(test)]
mod tests;

/// One live indexed arc; identity belongs to its creating guard.
#[derive(Clone, PartialEq)]
pub(in crate::geometry) struct GuardEdge {
    id: usize,
    nodes: [u32; 2],
    envelope: AABB<[f64; 3]>,
}

impl GuardEdge {
    /// Canonical endpoint identities, independent of index allocation.
    pub(in crate::geometry) const fn nodes(&self) -> [u32; 2] {
        self.nodes
    }
}

impl RTreeObject for GuardEdge {
    type Envelope = AABB<[f64; 3]>;

    fn envelope(&self) -> Self::Envelope {
        self.envelope
    }
}

/// An explicit point remains constrained even when incident curves are removed.
struct GuardPoint {
    node: u32,
    envelope: AABB<[f64; 3]>,
}

impl RTreeObject for GuardPoint {
    type Envelope = AABB<[f64; 3]>;

    fn envelope(&self) -> Self::Envelope {
        self.envelope
    }
}

/// Whole-geometry interaction state, borrowing its canonical direction provider.
///
/// Existing arcs must be nondegenerate admitted minor arcs. Node identities,
/// edge tokens and constrained points all belong to that same source owner.
pub(in crate::geometry) struct NormalShortcutGuard<N> {
    node: N,
    edges: RTree<GuardEdge>,
    points: RTree<GuardPoint>,
    next_edge: usize,
}

impl<N: Fn(u32) -> [f64; 3]> NormalShortcutGuard<N> {
    /// Index original live arcs and return their removal tokens in input order.
    ///
    /// Tokens remain valid until their arc is replaced. The direction provider
    /// must remain immutable and preserve the canonical node namespace.
    pub(in crate::geometry) fn new(
        node: N,
        edges: impl IntoIterator<Item = [u32; 2]>,
        points: impl IntoIterator<Item = u32>,
    ) -> (Self, Vec<GuardEdge>) {
        let entries: Vec<_> = edges
            .into_iter()
            .enumerate()
            .map(|(id, nodes)| GuardEdge {
                id,
                nodes,
                envelope: arc_envelope(nodes.map(&node)),
            })
            .collect();
        let points = points
            .into_iter()
            .map(|id| {
                let direction = unit_intervals(node(id));
                GuardPoint {
                    node: id,
                    envelope: AABB::from_corners(
                        direction.map(Interval::lower),
                        direction.map(Interval::upper),
                    ),
                }
            })
            .collect();
        let guard = Self {
            node,
            edges: RTree::bulk_load(entries.clone()),
            points: RTree::bulk_load(points),
            next_edge: entries.len(),
        };
        (guard, entries)
    }

    /// Whether a canonical site belongs to this admitted closed minor arc.
    pub(in crate::geometry) fn on_arc(&self, point: u32, endpoints: [u32; 2]) -> Result<bool> {
        on_arc((self.node)(point), endpoints.map(&self.node))
    }

    /// Replace a two-arc chain by its endpoint shortcut if its sweep is clear.
    ///
    /// `removed` lends the two live edge bundles for `before -> middle` and
    /// `middle -> after`, including previous shortcuts and computational splits.
    /// Shared arcs with contributors outside the window must be pinned by the
    /// caller, never included here.
    ///
    /// A noncollinear sweep must contain no unaffected support except retained
    /// endpoint contacts. This preserves crossings, connectivity, containment,
    /// endpoint fan order and selected side by a local deformation. A collinear
    /// minor subpath has identical support and needs no empty-sweep test.
    /// Rejection leaves the index unchanged; success retires all supplied tokens
    /// and returns the sole replacement token.
    pub(in crate::geometry) fn try_replace(
        &mut self,
        nodes: [u32; 3],
        removed: [&[GuardEdge]; 2],
    ) -> Result<Option<GuardEdge>> {
        let [before, _, after] = nodes;
        if before == after {
            return Ok(None);
        }
        let triangle = nodes.map(&self.node);
        let [a, b, c] = triangle;
        let ac = ExactDyadic::cross3(&exact(a), &exact(c))?;
        if ac.iter().all(ExactDyadic::is_zero) {
            // Coincident and antipodal endpoints cannot define this shortcut.
            return Ok(None);
        }
        let sign = orientation(a, b, c)?;
        if sign == ExactSign::Zero {
            if !on_arc(b, [a, c])? {
                return Ok(None);
            }
        } else {
            let envelope = triangle_envelope(triangle, sign)?;
            for point in self.points.locate_in_envelope_intersecting(envelope) {
                if point.node != before
                    && point.node != after
                    && in_triangle((self.node)(point.node), triangle, sign)?
                {
                    return Ok(None);
                }
            }
            for edge in self.edges.locate_in_envelope_intersecting(envelope) {
                if !removed.into_iter().flatten().any(|old| old.id == edge.id)
                    && obstructs(
                        nodes,
                        triangle,
                        sign,
                        edge.nodes,
                        edge.nodes.map(&self.node),
                    )?
                {
                    return Ok(None);
                }
            }
        }
        Ok(Some(self.replace_live_edges(
            [before, after],
            [a, c],
            removed,
        )))
    }

    /// Commit an already accepted shortcut; only live tokens can reach here.
    fn replace_live_edges(
        &mut self,
        nodes: [u32; 2],
        rays: [[f64; 3]; 2],
        removed: [&[GuardEdge]; 2],
    ) -> GuardEdge {
        let replacement = GuardEdge {
            id: self.next_edge,
            nodes,
            envelope: arc_envelope(rays),
        };
        for edge in removed.into_iter().flatten() {
            assert!(
                self.edges.remove(edge).is_some(),
                "replacement tokens belong to this guard's live window"
            );
        }
        self.edges.insert(replacement.clone());
        self.next_edge = self.next_edge.wrapping_add(1);
        replacement
    }
}

/// Exact represented-direction orientation; no symbolic collinearity perturbation.
fn orientation(a: [f64; 3], b: [f64; 3], c: [f64; 3]) -> Result<ExactSign> {
    determinant3(&exact(a), &exact(b), &exact(c)).map(|value| value.sign())
}

fn exact(point: [f64; 3]) -> [ExactDyadic; 3] {
    point.map(ExactDyadic::from_f64)
}

fn dot(a: &[ExactDyadic; 3], b: &[ExactDyadic; 3]) -> Result<ExactDyadic> {
    let [ax, ay, az] = a;
    let [bx, by, bz] = b;
    ax.try_product(bx)?
        .try_add(ay.try_product(by)?)?
        .try_add(az.try_product(bz)?)
}

/// Closed minor-arc membership from plane incidence and oriented cross products.
pub(in crate::geometry) fn on_arc(point: [f64; 3], [a, b]: [[f64; 3]; 2]) -> Result<bool> {
    if orientation(a, b, point)? != ExactSign::Zero {
        return Ok(false);
    }
    let [a, b, point] = [a, b, point].map(exact);
    let axis = ExactDyadic::cross3(&a, &b)?;
    Ok(
        dot(&axis, &ExactDyadic::cross3(&a, &point)?)?.sign() != ExactSign::Negative
            && dot(&axis, &ExactDyadic::cross3(&point, &b)?)?.sign() != ExactSign::Negative,
    )
}

/// Order projected directions within one admitted directed minor arc.
///
/// Callers retain source-site incidence separately from an unqualified angular
/// inverse. A zero result does not authenticate two different model spellings;
/// publication must resolve or reject an indistinguishable pair.
pub(in crate::geometry) fn compare_on_arc(
    [a, b]: [[f64; 3]; 2],
    [first, second]: [[f64; 3]; 2],
) -> Result<std::cmp::Ordering> {
    let direction = ExactDyadic::cross3(&exact(a), &exact(b))?;
    Ok(
        match dot(
            &direction,
            &ExactDyadic::cross3(&exact(first), &exact(second))?,
        )?
        .sign()
        {
            ExactSign::Negative => std::cmp::Ordering::Greater,
            ExactSign::Zero => std::cmp::Ordering::Equal,
            ExactSign::Positive => std::cmp::Ordering::Less,
        },
    )
}

fn in_triangle(point: [f64; 3], [a, b, c]: [[f64; 3]; 3], sign: ExactSign) -> Result<bool> {
    for [start, end] in [[a, b], [b, c], [c, a]] {
        let side = orientation(start, end, point)?;
        if side != ExactSign::Zero && side != sign {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Interior crossings must occur at the same one of two antipodal plane meets.
fn proper_crossing([a, b]: [[f64; 3]; 2], [c, d]: [[f64; 3]; 2]) -> Result<bool> {
    let abc = orientation(a, b, c)?;
    if abc == ExactSign::Zero {
        return Ok(false);
    }
    Ok(
        orientation(b, a, d)? == abc
            && orientation(c, d, b)? == abc
            && orientation(d, c, a)? == abc,
    )
}

fn obstructs(
    [before, middle, after]: [u32; 3],
    triangle: [[f64; 3]; 3],
    sign: ExactSign,
    endpoints: [u32; 2],
    edge: [[f64; 3]; 2],
) -> Result<bool> {
    // An already-existing endpoint chord would acquire coincident support.
    if endpoints == [before, after] || endpoints == [after, before] {
        return Ok(true);
    }
    for (node, point) in endpoints.into_iter().zip(edge) {
        if node != before && node != after && in_triangle(point, triangle, sign)? {
            return Ok(true);
        }
    }
    for (node, point) in [before, middle, after].into_iter().zip(triangle) {
        if (node == middle || !endpoints.contains(&node)) && on_arc(point, edge)? {
            return Ok(true);
        }
    }
    let [a, b, c] = triangle;
    for side in [[a, b], [b, c], [c, a]] {
        if proper_crossing(side, edge)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Normalize only the candidate enclosure; exact predicates retain original rays.
fn unit_intervals(direction: [f64; 3]) -> [Interval; 3] {
    let values = direction.map(Interval::exact);
    let norm = values
        .into_iter()
        .fold(Interval::exact(0.0), |sum, value| sum.add(value.mul(value)))
        .sqrt();
    values.map(|value| value.div(norm))
}

/// A minor circular arc is in the ball with its unit endpoints as diameter.
/// The outward L1 half-chord bounds that ball's Euclidean radius.
pub(in crate::geometry) fn arc_envelope([a, b]: [[f64; 3]; 2]) -> AABB<[f64; 3]> {
    let a = unit_intervals(a);
    let b = unit_intervals(b);
    let radius = a
        .into_iter()
        .zip(b)
        .fold(Interval::exact(0.0), |sum, (a, b)| {
            sum.add(Interval::exact(a.sub(b).abs_upper()))
        })
        .mul(Interval::exact(0.5))
        .upper();
    let [ax, ay, az] = a;
    let [bx, by, bz] = b;
    let center = [ax.add(bx), ay.add(by), az.add(bz)].map(|value| value.mul(Interval::exact(0.5)));
    AABB::from_corners(
        center.map(|value| value.sub(Interval::exact(radius)).lower()),
        center.map(|value| value.add(Interval::exact(radius)).upper()),
    )
}

/// Coordinate extrema occur on an edge or at an included signed coordinate axis.
fn triangle_envelope(triangle: [[f64; 3]; 3], sign: ExactSign) -> Result<AABB<[f64; 3]>> {
    let [a, b, c] = triangle;
    let mut low = [f64::INFINITY; 3];
    let mut high = [f64::NEG_INFINITY; 3];
    for edge in [[a, b], [b, c], [c, a]] {
        let bounds = arc_envelope(edge);
        for (axis, (low, high)) in low.iter_mut().zip(&mut high).enumerate() {
            *low = low.min(*bounds.lower().get(axis).expect("three native axes"));
            *high = high.max(*bounds.upper().get(axis).expect("three native axes"));
        }
    }
    let axes = [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]];
    for ((low, high), axis) in low.iter_mut().zip(&mut high).zip(axes) {
        for value in [-1.0, 1.0] {
            let direction = axis.map(|component| component * value);
            if in_triangle(direction, triangle, sign)? {
                *low = low.min(value);
                *high = high.max(value);
            }
        }
    }
    Ok(AABB::from_corners(low, high))
}
