//! Representation-independent directed boundary runs for spherical scores.
//!
//! Degree-two subdivisions on one represented great circle disappear before
//! integration or tie-key construction. Branches remain endpoints; an entire
//! great circle retains its oriented plane rather than an arbitrary start.

#[cfg(test)]
use std::cmp::Ordering;

use crate::error::Result;
use crate::geometry::ExactDyadic;
#[cfg(test)]
use crate::geometry::ExactRational;

/// A maximal directed great-circle run with selected support on its left.
pub(super) struct BoundaryRun {
    /// Equal endpoints denote a complete oriented great circle.
    pub(super) ends: [u32; 2],
    /// First edge ordinal in the supplied boundary, retaining its source carrier.
    pub(super) first: usize,
}

/// A geometric ordering key, independent of node labels and subdivision.
#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
#[cfg(test)]
pub(super) enum BoundaryKey {
    Circle(PlaneKey),
    Arc {
        plane: PlaneKey,
        endpoints: [[u64; 3]; 2],
    },
}

/// Boundary-free Full remains distinct from boundary-free Empty at score ties.
#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
#[cfg(test)]
pub(super) struct SelectionKey {
    pub(super) full: bool,
    pub(super) boundary: Vec<BoundaryKey>,
}

/// Scale-free oriented plane from binary64 ray products.
#[derive(Debug, Eq, PartialEq)]
#[cfg(test)]
pub(super) struct PlaneKey([ExactRational; 3]);

#[cfg(test)]
impl Ord for PlaneKey {
    fn cmp(&self, other: &Self) -> Ordering {
        for (left, right) in self.0.iter().zip(&other.0) {
            // Products and ratios of binary64 components have bounded
            // exponents. Their comparisons cannot exhaust the i64 exponent
            // domain; unmetered arithmetic has no work-refusal path.
            let order = left
                .try_cmp(right)
                .expect("binary64 plane ratio comparison");
            if !order.is_eq() {
                return order;
            }
        }
        Ordering::Equal
    }
}

#[cfg(test)]
impl PartialOrd for PlaneKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Clone, Copy)]
enum Link {
    Absent,
    Single(usize),
    Branch,
}

impl Link {
    const fn insert(&mut self, edge: usize) {
        *self = match *self {
            Self::Absent => Self::Single(edge),
            Self::Single(_) | Self::Branch => Self::Branch,
        };
    }
}

/// Coalesce one selected boundary without crossing a branch or reversing travel.
///
/// Edges have distinct endpoint directions and occur once. Scratch is indexed
/// only by their endpoints, even when the containing graph has many other sites.
#[cfg(test)]
pub(super) fn boundary_runs(
    edges: &[[u32; 2]],
    ray: impl Fn(u32) -> [f64; 3],
) -> Result<Vec<BoundaryRun>> {
    boundary_runs_with(edges, |a, b, c| {
        continues_great_circle(ray(a), ray(b), ray(c))
    })
}

/// Coalesce using the geometry owner's exact forward-continuation predicate.
pub(super) fn boundary_runs_with(
    edges: &[[u32; 2]],
    continues: impl Fn(u32, u32, u32) -> Result<bool>,
) -> Result<Vec<BoundaryRun>> {
    let mut nodes = edges.iter().flatten().copied().collect::<Vec<_>>();
    nodes.sort_unstable();
    nodes.dedup();
    let edges = edges
        .iter()
        .map(|edge| {
            edge.map(|node| {
                u32::try_from(nodes.binary_search(&node).expect("boundary node"))
                    .expect("admitted nodes")
            })
        })
        .collect::<Vec<_>>();
    #[expect(
        clippy::indexing_slicing,
        reason = "dense boundary node IDs were assigned from this original-node census"
    )]
    let original = |node: u32| nodes[node as usize];
    let mut runs = local_boundary_runs(nodes.len(), &edges, |a, b, c| {
        continues(original(a), original(b), original(c))
    })?;
    for run in &mut runs {
        run.ends = run.ends.map(original);
    }
    Ok(runs)
}

fn local_boundary_runs(
    node_count: usize,
    edges: &[[u32; 2]],
    continues: impl Fn(u32, u32, u32) -> Result<bool>,
) -> Result<Vec<BoundaryRun>> {
    let mut links = vec![[Link::Absent; 2]; node_count];
    for (edge, &[a, b]) in edges.iter().enumerate() {
        for (node, incoming) in [(a, false), (b, true)] {
            #[expect(
                clippy::indexing_slicing,
                reason = "local edges retain endpoints in the admitted dense boundary node census"
            )]
            let [arrival, departure] = &mut links[node as usize];
            let slot = if incoming { arrival } else { departure };
            slot.insert(edge);
        }
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "the boundary incidence census uses this edge column's enumerated ordinals"
    )]
    let edge_at = |edge: usize| edges[edge];
    // Reuse the departure slot for the admitted next edge. A branch, corner
    // or genuine endpoint has no successor in its current great-circle run.
    for [arrival, departure] in &mut links {
        let continued =
            if let (Link::Single(incoming), Link::Single(outgoing)) = (*arrival, *departure) {
                let [a, b] = edge_at(incoming);
                let [_, c] = edge_at(outgoing);
                continues(a, b, c)?
            } else {
                false
            };
        if !continued {
            *departure = Link::Absent;
        }
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "every run asks for the successor of an admitted dense boundary endpoint"
    )]
    let next_edge = |node: u32| match links[node as usize][1] {
        Link::Single(edge) => Some(edge),
        Link::Absent | Link::Branch => None,
    };
    let mut visited = vec![false; edges.len()];
    let mut runs = Vec::with_capacity(edges.len());
    // Start open runs at their geometric corners. Remaining components are
    // entire great circles and intentionally have no distinguished start.
    for cycles in [false, true] {
        for (edge, &[a, _]) in edges.iter().enumerate() {
            #[expect(
                clippy::indexing_slicing,
                reason = "the seed edge is enumerated from the same visited edge census"
            )]
            let already_visited = visited[edge];
            if already_visited || (!cycles && next_edge(a).is_some()) {
                continue;
            }
            let mut current = edge;
            let end = loop {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "a run advances only on edges from its own enumerated incidence links"
                )]
                let flag = &mut visited[current];
                *flag = true;
                let [_, b] = edge_at(current);
                let Some(next) = next_edge(b) else {
                    break b;
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the linked successor names an edge in this run's visited column"
                )]
                let already_visited = visited[next];
                if already_visited {
                    debug_assert_eq!(next, edge, "boundary runs close only at their seed");
                    break b;
                }
                current = next;
            };
            runs.push(BoundaryRun {
                ends: [a, end],
                first: edge,
            });
        }
    }
    Ok(runs)
}

#[cfg(test)]
impl BoundaryRun {
    pub(super) fn key(
        &self,
        edges: &[[u32; 2]],
        ray: impl Fn(u32) -> [f64; 3],
    ) -> Result<BoundaryKey> {
        let [a, b] = edges[self.first].map(&ray);
        let normal = normal(a, b)?;
        let scale = normal
            .iter()
            .max_by(|a, b| a.cmp_magnitude(b))
            .expect("a three-dimensional normal")
            .clone()
            .abs();
        debug_assert!(!scale.is_zero(), "a boundary edge has a supporting plane");
        let [x, y, z] = normal;
        let plane = PlaneKey([
            ExactRational::new(x, scale.clone())?,
            ExactRational::new(y, scale.clone())?,
            ExactRational::new(z, scale)?,
        ]);
        Ok(if self.ends[0] == self.ends[1] {
            BoundaryKey::Circle(plane)
        } else {
            BoundaryKey::Arc {
                plane,
                endpoints: self.ends.map(|node| ray(node).map(ordered)),
            }
        })
    }
}

#[cfg(test)]
fn ordered(value: f64) -> u64 {
    let bits = if value == 0.0 { 0 } else { value.to_bits() };
    if bits >> 63 == 0 {
        bits ^ (1_u64 << 63)
    } else {
        !bits
    }
}

/// Ordered input pairs for the three components of a directed plane normal.
const fn normal_inputs([ax, ay, az]: [f64; 3], [bx, by, bz]: [f64; 3]) -> [[[f64; 2]; 2]; 3] {
    [[[ay, az], [by, bz]], [[az, ax], [bz, bx]], [[ax, ay], [
        bx, by,
    ]]]
}

fn normal_component([[ai, aj], [bi, bj]]: [[f64; 2]; 2]) -> Result<ExactDyadic> {
    ExactDyadic::from_f64(ai)
        .try_product(&ExactDyadic::from_f64(bj))?
        .try_subtract(ExactDyadic::from_f64(aj).try_product(&ExactDyadic::from_f64(bi))?)
}

fn normal(a: [f64; 3], b: [f64; 3]) -> Result<[ExactDyadic; 3]> {
    let [x, y, z] = normal_inputs(a, b);
    Ok([
        normal_component(x)?,
        normal_component(y)?,
        normal_component(z)?,
    ])
}

pub(super) fn continues_great_circle(a: [f64; 3], b: [f64; 3], c: [f64; 3]) -> Result<bool> {
    let normal = normal(a, b)?;
    let mut determinant = ExactDyadic::zero();
    for (component, coordinate) in normal.iter().zip(c) {
        determinant =
            determinant.try_add(component.try_product(&ExactDyadic::from_f64(coordinate))?)?;
    }
    if !determinant.is_zero() {
        return Ok(false);
    }
    let (plane, input) = normal
        .iter()
        .zip(normal_inputs(b, c))
        .find(|(component, _)| !component.is_zero())
        .expect("a boundary edge has distinct non-antipodal directions");
    Ok(plane.sign() == normal_component(input)?.sign())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(rays: &[[f64; 3]], edges: &[[u32; 2]]) -> Vec<BoundaryKey> {
        let ray = |node: u32| rays[node as usize];
        let mut keys = boundary_runs(edges, ray)
            .unwrap()
            .iter()
            .map(|run| run.key(edges, ray).unwrap())
            .collect::<Vec<_>>();
        keys.sort_unstable();
        keys
    }

    #[test]
    fn straight_runs_ignore_subdivision_and_retain_direction() {
        let rays = [[1.0, 0.0, 0.0], [2.0, 1.0, 0.0], [1.0, 2.0, 0.0], [
            0.0, 1.0, 0.0,
        ]];
        let simple = keys(&rays, &[[0, 3]]);
        assert_eq!(simple, keys(&rays, &[[0, 1], [1, 2], [2, 3]]));
        assert_ne!(simple, keys(&rays, &[[3, 2], [2, 1], [1, 0]]));
    }

    #[test]
    fn entire_great_circle_has_no_selected_start_vertex() {
        let rays = [
            [1.0, 0.0, 0.0],
            [0.0, 1.0, 0.0],
            [-1.0, 0.0, 0.0],
            [0.0, -1.0, 0.0],
            [1.0, 1.0, 0.0],
        ];
        let simple = keys(&rays, &[[0, 1], [1, 2], [2, 3], [3, 0]]);
        assert_eq!(simple.len(), 1);
        assert!(matches!(simple[0], BoundaryKey::Circle(_)));
        assert_eq!(
            simple,
            keys(&rays, &[[2, 3], [0, 4], [3, 0], [4, 1], [1, 2]])
        );
        assert_ne!(simple, keys(&rays, &[[1, 0], [2, 1], [3, 2], [0, 3]]));
    }

    #[test]
    fn a_represented_bend_is_not_a_collinear_subdivision() {
        let rays = [[0.5, 0.0, 0.0], [0.5, 0.5, 0.0], [
            0.0,
            0.5,
            f64::from_bits(1),
        ]];
        assert_eq!(keys(&rays, &[[0, 1], [1, 2]]).len(), 2);
    }
}
