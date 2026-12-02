//! Constraint walks and edge recovery shared by admitted planar mesh views.
//!
//! The mesh owns slot mutations and constraint flags. A source owner handles
//! any intermediate collinear site and its parameter before recovering the
//! remaining chain; canonical graph consumers normally supply atomic spans.

use std::collections::VecDeque;

use super::{EMPTY, FaceId, FaceSide, HalfedgeId, Mesh, MeshCoordinates};
use crate::error::Result;
use crate::geometry::GeometryErrorKind;
use crate::geometry::numerics::product::ExactSign;

/// A crossed diagonal's slot proposal and stable endpoint identity.
pub(in crate::geometry::tessellation::delaunay) struct CrossedEdge {
    slot: HalfedgeId,
    sites: (usize, usize),
}

/// Constraint prefix ending at the target or the first intermediate site.
pub(in crate::geometry::tessellation::delaunay) struct ConstraintPath {
    pub(in crate::geometry::tessellation::delaunay) end_site: usize,
    pub(in crate::geometry::tessellation::delaunay) crossing: Vec<CrossedEdge>,
}

impl Mesh {
    /// Select the bounded support enclosed by already composed boundary spans.
    ///
    /// Crossing one marked boundary toggles support. Source winding and hole
    /// composition must happen before this owner; it consumes actual region
    /// boundaries rather than reinterpreting original rings.
    pub(in crate::geometry::tessellation::delaunay) fn constraint_inside_faces(
        &self,
        constrained: &[bool],
    ) -> Vec<bool> {
        let count = self.triangle_count();
        let mut labels = vec![None; count];
        let mut queue = VecDeque::with_capacity(count);
        for edge in self.edge_ids() {
            let face = edge.face();
            if self.twin(edge) == EMPTY
                && self.alive(face)
                && let Some(label) = unlabelled_face(&mut labels, face)
            {
                let inside = Self::side_value(constrained, edge);
                *label = Some(inside);
                queue.push_back((face, inside));
            }
        }
        while let Some((face, inside)) = queue.pop_front() {
            for side in FaceSide::ALL {
                let edge = HalfedgeId::in_face(face, side);
                let twin = self.twin(edge);
                if twin == EMPTY {
                    continue;
                }
                let neighbor = HalfedgeId::from_index(twin).face();
                if let Some(label) = unlabelled_face(&mut labels, neighbor) {
                    let inside = inside ^ Self::side_value(constrained, edge);
                    *label = Some(inside);
                    queue.push_back((neighbor, inside));
                }
            }
        }
        labels
            .into_iter()
            .map(|inside| inside.unwrap_or(false))
            .collect()
    }

    /// Walk a segment without crossing a previously fixed boundary.
    pub(in crate::geometry::tessellation::delaunay) fn constraint_path<C: MeshCoordinates>(
        &self,
        coordinates: &C,
        constrained: &[bool],
        u: usize,
        v: usize,
    ) -> Result<ConstraintPath> {
        if self.edge_slot(u, v).is_some() {
            return Ok(ConstraintPath {
                end_site: v,
                crossing: Vec::new(),
            });
        }
        let (pu, pv) = (coordinates.query(u), coordinates.query(v));
        let mut start = None;
        for edge in self.outgoing(u) {
            let a = self.edge_end(edge);
            let b = self.edge_apex(edge);
            let (qa, qb) = (coordinates.query(a), coordinates.query(b));
            let sa = coordinates.orient([pu, qa, pv])?;
            let sb = coordinates.orient([pu, qb, pv])?;
            for (site, query, sign) in [(a, qa, sa), (b, qb, sb)] {
                if sign == ExactSign::Zero && between(coordinates, pu, pv, query) {
                    return Ok(ConstraintPath {
                        end_site: site,
                        crossing: Vec::new(),
                    });
                }
            }
            if sa == ExactSign::Positive && sb == ExactSign::Negative {
                start = Some(edge.next());
                break;
            }
        }
        let Some(mut edge) = start else {
            return Err(GeometryErrorKind::triangulation(
                "constraint walk could not leave its start vertex",
            ));
        };
        let mut crossing = Vec::new();
        loop {
            if Self::side_value(constrained, edge) {
                return Err(GeometryErrorKind::triangulation(
                    "constrained triangulation boundaries cross",
                ));
            }
            let twin = self.twin(edge);
            let at_exterior = twin == EMPTY;
            if at_exterior || crossing.len() == self.triangle_count() {
                return Err(GeometryErrorKind::triangulation(
                    "constraint walk left the triangulation",
                ));
            }
            let (a, b) = self.edge_vertices(edge);
            crossing.push(CrossedEdge {
                slot: edge,
                sites: ordered(a, b),
            });
            let twin = HalfedgeId::from_index(twin);
            let apex = self.edge_apex(twin);
            if apex == v {
                return Ok(ConstraintPath {
                    end_site: v,
                    crossing,
                });
            }
            let query = coordinates.query(apex);
            let sign = coordinates.orient([pu, pv, query])?;
            if sign == ExactSign::Zero {
                if !between(coordinates, pu, pv, query) {
                    return Err(GeometryErrorKind::triangulation(
                        "constraint walk met a collinear vertex outside the constraint",
                    ));
                }
                return Ok(ConstraintPath {
                    end_site: apex,
                    crossing,
                });
            }
            edge = if sign == ExactSign::Positive {
                twin.next()
            } else {
                twin.prev()
            };
        }
    }

    /// Recover one walked prefix and mark its resulting edge on both sides.
    ///
    /// Deferred nonconvex quads are reconsidered after a successful flip.
    /// A full pass with no possible correction terminates as a malformed or
    /// inconsistent embedding, rather than spinning on an unchanged queue.
    pub(in crate::geometry::tessellation::delaunay) fn recover_constraint_path<
        C: MeshCoordinates,
    >(
        &mut self,
        coordinates: &C,
        constrained: &mut [bool],
        u: usize,
        v: usize,
        crossing: Vec<CrossedEdge>,
        legalization: &mut Vec<HalfedgeId>,
    ) -> Result<()> {
        let (pu, pv) = (coordinates.query(u), coordinates.query(v));
        let mut crossing = VecDeque::from(crossing);
        let mut deferred = 0_usize;
        while let Some(candidate) = crossing.pop_back() {
            let (start, end) = self.edge_vertices(candidate.slot);
            let edge = if ordered(start, end) == candidate.sites {
                Some(candidate.slot)
            } else {
                self.edge_slot(candidate.sites.0, candidate.sites.1)
            };
            let Some(edge) = edge else {
                continue;
            };
            if Self::side_value(constrained, edge) {
                return Err(GeometryErrorKind::triangulation(
                    "constrained triangulation boundaries cross",
                ));
            }
            let twin = self.twin(edge);
            if twin == EMPTY {
                return Err(GeometryErrorKind::triangulation(
                    "constraint walk left the triangulation",
                ));
            }
            let twin = HalfedgeId::from_index(twin);
            let (a, b) = self.edge_vertices(edge);
            let (c, d) = (self.edge_apex(edge), self.edge_apex(twin));
            let (qa, qb, qc, qd) = (
                coordinates.query(a),
                coordinates.query(b),
                coordinates.query(c),
                coordinates.query(d),
            );
            let convex = opposite(
                coordinates.orient([qc, qd, qa])?,
                coordinates.orient([qc, qd, qb])?,
            ) && opposite(
                coordinates.orient([qa, qb, qc])?,
                coordinates.orient([qa, qb, qd])?,
            );
            if !convex {
                crossing.push_front(CrossedEdge {
                    slot: edge,
                    sites: candidate.sites,
                });
                deferred = deferred.saturating_add(1);
                if deferred >= crossing.len() {
                    return Err(GeometryErrorKind::triangulation(
                        "constraint insertion has no embedded correction",
                    ));
                }
                continue;
            }
            deferred = 0;
            let diagonal = self.flip_carrying(edge, constrained, false);
            let twin = HalfedgeId::from_index(self.twin(diagonal));
            legalization.extend([
                diagonal,
                diagonal.next(),
                diagonal.prev(),
                twin,
                twin.next(),
                twin.prev(),
            ]);
            let (a, b) = self.edge_vertices(diagonal);
            let (qa, qb) = (coordinates.query(a), coordinates.query(b));
            if opposite(
                coordinates.orient([pu, pv, qa])?,
                coordinates.orient([pu, pv, qb])?,
            ) && opposite(
                coordinates.orient([qa, qb, pu])?,
                coordinates.orient([qa, qb, pv])?,
            ) {
                crossing.push_front(CrossedEdge {
                    slot: diagonal,
                    sites: ordered(a, b),
                });
            }
        }
        let Some(edge) = self.edge_slot(u, v) else {
            return Err(GeometryErrorKind::triangulation(
                "constraint insertion did not produce an edge",
            ));
        };
        constrain_side(constrained, edge);
        let twin = self.twin(edge);
        if twin != EMPTY {
            constrain_side(constrained, HalfedgeId::from_index(twin));
        }
        Ok(())
    }
}

/// Borrow an unvisited face in the current mesh's occupancy pass.
#[expect(
    clippy::indexing_slicing,
    reason = "face identities address the mesh that sized the label bank"
)]
fn unlabelled_face(labels: &mut [Option<bool>], face: FaceId) -> Option<&mut Option<bool>> {
    let label = &mut labels[face.index()];
    label.is_none().then_some(label)
}

/// Mark a halfedge issued by the same mesh as the constraint flags.
#[expect(
    clippy::indexing_slicing,
    reason = "the recovered edge and its existing twin address this mesh's constraint flags"
)]
const fn constrain_side(constrained: &mut [bool], side: HalfedgeId) {
    constrained[side.index()] = true;
}

fn between<C: MeshCoordinates>(coordinates: &C, a: C::Query, b: C::Query, point: C::Query) -> bool {
    let (low, high) = if coordinates.compare(a, b).is_le() {
        (a, b)
    } else {
        (b, a)
    };
    coordinates.compare(low, point).is_le() && coordinates.compare(point, high).is_le()
}

const fn ordered(a: usize, b: usize) -> (usize, usize) {
    if a < b { (a, b) } else { (b, a) }
}

fn opposite(a: ExactSign, b: ExactSign) -> bool {
    a != ExactSign::Zero && b != ExactSign::Zero && a != b
}
