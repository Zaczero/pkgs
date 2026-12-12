//! Tessellation outputs from `Shape`: Delaunay/constrained triangulation,
//! ear-cut polygon triangles, Voronoi polygons/edges, and linework
//! polygonization.

mod circumcenter;
mod delaunay;
pub(crate) use delaunay::exact_delaunay::{EMPTY, Triangulation, next_halfedge, prev_halfedge};
mod cdt_publication;
mod earcut;
mod earcut_bridges;
mod earcut_sweep;
pub(in crate::geometry) mod exact;
mod full_surface;
mod mesh_publication;
mod prepared_mesh;
mod sampling;
mod shape;
pub(crate) mod spherical_sites;
mod spherical_voronoi;
pub(crate) use spherical_voronoi::ArcTarget as VoronoiArcTarget;
mod voronoi;
mod voronoi_dcel;
mod voronoi_receipt;
pub(crate) use cdt_publication::{
    CdtGroupsDrawingWriter, PreparedCdtDrawing, prepare_geographic_subdivision_drawing,
    prepare_physical_cdt_drawing, publish_cdt_array,
};
pub(in crate::geometry) use delaunay::subdivide_chart_region;
pub(crate) use delaunay::{
    ConstrainedMeshPlan, SelectedSphericalHullMesh, SphericalConformingHullMesh,
    constrained_spherical_hull_mesh, original_spherical_subdivision_mesh,
    prepare_known_constraint_plan, spherical_conforming_hull_mesh,
};
#[cfg(test)]
pub(in crate::geometry) use mesh_publication::mesh_publication_array_receipt;
pub(crate) use mesh_publication::{finish_mesh_publication_array, finish_mesh_publication_groups};
pub(crate) use prepared_mesh::{
    MeshEdgeRole, MeshProducer, MeshSiteLocation, MeshUseId, PreparedMeshBoundaryUse,
    PreparedMeshFace, PreparedMeshPublication, PreparedMeshSite,
};
pub(in crate::geometry) use voronoi_receipt::{
    VoronoiCellReceipt, VoronoiDiagramReceipt, VoronoiRingEdgeRole, VoronoiSiteReceipt,
};

crate::tokens::token_enum! {
    /// A planar polygon mesh with corners drawn only from the input rings.
    pub(crate) enum TriangleMeshMethod("triangle mesh method", param = "method") {
        /// Use Earcut for one hole-free Polygon, constrained Delaunay otherwise.
        Auto = "auto",
        Earcut = "earcut",
        Constrained = "constrained",
    }
}

/// A constrained mesh halfedge's source span and its direction on that span.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DirectedSourceSpan {
    /// Ordinal in the source owner that supplied this mesh constraint.
    pub(crate) span: usize,
    /// Whether traversal follows that span's canonical direction.
    pub(crate) forward: bool,
}

impl DirectedSourceSpan {
    /// Keep the source identity while lending it to the opposite halfedge.
    pub(crate) const fn reversed(self) -> Self {
        Self {
            span: self.span,
            forward: !self.forward,
        }
    }

    /// Assign the complete binding once; later nominations must agree with it.
    pub(crate) fn bind(self, edges: &mut [Option<Self>], edge: usize) -> crate::error::Result<()> {
        use crate::geometry::GeometryErrorKind;

        let slot = edges.get_mut(edge).ok_or_else(|| {
            GeometryErrorKind::triangulation("source span names an absent mesh halfedge")
        })?;
        if let Some(previous) = *slot {
            if previous.span != self.span {
                return Err(GeometryErrorKind::triangulation(
                    "mesh halfedge has conflicting source-span ancestry",
                ));
            }
            if previous.forward != self.forward {
                return Err(GeometryErrorKind::triangulation(
                    "mesh halfedge has conflicting source directions",
                ));
            }
        }
        *slot = Some(self);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RingOwner {
    polygon: usize,
    ring: usize,
}

impl RingOwner {
    pub(crate) const fn new(polygon: usize, ring: usize) -> Self {
        Self { polygon, ring }
    }

    const fn is_shell(self) -> bool {
        self.ring == 0
    }
}

#[derive(Clone, Copy)]
pub(super) enum RingPairIntersection {
    ShellHole,
    HoleHole,
}

pub(super) fn ring_pair_intersection_error(
    intersection: RingPairIntersection,
) -> crate::error::Error {
    match intersection {
        RingPairIntersection::ShellHole => crate::geometry::GeometryErrorKind::triangulation(
            "polygon hole touches or crosses the shell",
        ),
        RingPairIntersection::HoleHole => {
            crate::geometry::GeometryErrorKind::triangulation("polygon holes touch or cross")
        },
    }
}

pub(super) fn overlapping_rings_error(left: RingOwner, right: RingOwner) -> crate::error::Error {
    if left.polygon == right.polygon {
        if left.ring == right.ring {
            return crate::geometry::GeometryErrorKind::triangulation(if left.is_shell() {
                "polygon shell overlaps itself"
            } else {
                "polygon hole overlaps itself"
            });
        }
        return ring_pair_intersection_error(if left.is_shell() == right.is_shell() {
            RingPairIntersection::HoleHole
        } else {
            RingPairIntersection::ShellHole
        });
    }
    crate::geometry::GeometryErrorKind::triangulation(if left.is_shell() && right.is_shell() {
        "polygon shells touch or overlap"
    } else {
        "polygon boundaries touch or overlap"
    })
}

pub(crate) use delaunay::CdtRefinement;
use delaunay::{CertifiedDelaunay, CertifiedPrimalEdge, Site, certified_delaunay};
pub(crate) use earcut::{
    EarcutCornerId, EarcutOccurrenceId, EarcutSiteId, EarcutTriangle, earcut_polygon_with,
    earcut_polygon_with_ids, point_in_ccw_triangle, try_triangle_shape,
};
pub(crate) use sampling::{
    GeographicSampleSegment, PreparedSampling, SampleDraw, SampleOccurrenceId, SampleRecipe,
    SampleSupport, SamplingMetric, collect_sample_atoms, collect_sample_triangles,
    publish_sampling_array, publish_sampling_groups, row_sample_seed, sample_weighted, uniform_f64,
    weight_scale,
};
use voronoi::{DelaunayComplex, delaunay_complex};

#[cfg(test)]
#[path = "tessellation/tests/support.rs"]
mod test_support;

#[cfg(test)]
mod tests;
