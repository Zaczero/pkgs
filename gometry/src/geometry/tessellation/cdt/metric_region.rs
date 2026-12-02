//! Literal Planar regions measured on a selected geographic surface.
//!
//! The raw CDT owns source sites, constraint intervals and split certificates.
//! Physical correction reuses its halfedges without Euclidean re-legalization.
//! Selected faces survive local mutations explicitly; outside faces remain
//! available for conforming boundary splits and final source-chain validation.

use std::collections::HashSet;
use std::hash::BuildHasherDefault;

use super::super::exact_delaunay::{
    EMPTY, FaceId, FaceSide, HalfedgeId, Located, LocationOutcome, Mesh, MeshCoordinates as _,
};
use super::super::region::{RegionMesh, complete_legalization, legalize_with, refine_region};
use super::super::region_metric::{DiskLocation, SurfaceDisk, SurfaceMetric};
use super::super::{ConstrainedSourcePlan, constrained_source_plan};
use super::{
    CdtQuery, ConstrainedMesh, ConstrainedMeshPlan, ConstraintIndex, ConstraintPiece,
    NodeProvenance, RefinementConstruction, ordered,
};
use crate::collections::IndexHasher;
use crate::crs::GeodesicMetric;
use crate::error::{ErrorKind, ResourceError, Result};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::tessellation::RingOwner;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CdtRefinement, ChartMetric as _, CoordSeq, ExactDyadic, ExactRational, ExpansionBudget,
    GeometryErrorKind, Point, Polygon, Polygonal, Ring, Shape, XY,
};

/// One literal-coordinate incumbent, including source proof and selected faces.
#[derive(Clone)]
struct PlanarMetricRegion {
    cdt: ConstrainedMesh,
    vertices: Vec<Point>,
    /// Original geographic interpretation; literal geometry IDs stay distinct.
    frame: crate::geographic::GeographicFrame,
    selected: HashSet<FaceId, BuildHasherDefault<IndexHasher>>,
    /// Built once on the first boundary-split proposal, then updated locally.
    circles: Option<ConstraintIndex>,
}

/// Prepare a literal Planar polygon's physical-metric incumbent without charging
/// output. The common raw plan publisher charges its actual final rings once.
pub(in crate::geometry::tessellation) fn prepare_planar_metric_region(
    shape: &Shape,
    metric: &GeodesicMetric,
    refinement: CdtRefinement,
    budget: &ExpansionBudget,
) -> Result<Option<ConstrainedMeshPlan>> {
    let mut rings = Vec::new();
    match shape
        .polygonal()
        .ok_or(GeometryErrorKind::PolygonRequired)?
    {
        Polygonal::Polygon(polygon) => rings.extend(
            polygon
                .rings()
                .enumerate()
                .map(|(ring, value)| (RingOwner::new(0, ring), value)),
        ),
        Polygonal::MultiPolygon(polygons) => {
            for (polygon, value) in polygons.iter().enumerate() {
                rings.extend(
                    value
                        .rings()
                        .enumerate()
                        .map(|(ring, value)| (RingOwner::new(polygon, ring), value)),
                );
            }
        },
        Polygonal::Empty => return Ok(None),
    }
    let source = constrained_source_plan(&rings)?;
    drop(rings);
    let ConstrainedSourcePlan {
        vertices,
        sources,
        source_rings,
        coordinates,
    } = source;
    for point in &vertices {
        metric
            .frame
            .to_geodesic_point(*point)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    }
    let Some(mut cdt) =
        ConstrainedMesh::build_with_sources(&vertices, &sources, source_rings, coordinates)?
    else {
        return Err(GeometryErrorKind::triangulation(
            "constrained triangulation needs three non-collinear vertices",
        ));
    };
    drop(sources);
    let inside = cdt.inside_faces();
    let mut selected = HashSet::with_capacity_and_hasher(
        inside.iter().filter(|selected| **selected).count(),
        BuildHasherDefault::default(),
    );
    selected.extend(cdt.mesh.face_ids().filter(|face| {
        if !cdt.mesh.alive(*face) {
            return false;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "inside labels are in the face census of this exact mesh"
        )]
        let selected = inside[face.index()];
        selected
    }));
    drop(inside);
    cdt.mesh = cdt.mesh.into_surface();
    let mut region = PlanarMetricRegion {
        cdt,
        vertices,
        frame: metric.frame,
        selected,
        circles: None,
    };
    let metric = SurfaceMetric::new(metric);
    if !complete_legalization(&mut region, &metric, budget)? {
        return Err(GeometryErrorKind::triangulation(
            "literal Planar mesh could not resolve a complete metric-legal initial subdivision",
        ));
    }
    refine_region(&mut region, &metric, refinement, budget)?;
    let PlanarMetricRegion {
        cdt,
        vertices,
        selected,
        circles,
        ..
    } = region;
    drop((selected, circles));
    cdt.finish_plan(vertices, refinement.active()).map(Some)
}

impl PlanarMetricRegion {
    /// Literal coordinates of a site issued by this region's mesh.
    #[expect(
        clippy::indexing_slicing,
        reason = "mesh sites index the aligned coordinate census"
    )]
    fn vertex(&self, site: usize) -> Point {
        self.vertices[site]
    }

    fn triangle(&self, face: FaceId) -> [Point; 3] {
        self.cdt.mesh.triangle(face).map(|site| self.vertex(site))
    }

    fn drawing_growth_fits(&self, faces: usize, budget: &ExpansionBudget) -> Result<bool> {
        // Literal Planar triangle publication has exactly three corners and
        // closure, independently of the geographic metric measuring it.
        let records = self
            .selected
            .len()
            .checked_add(faces)
            .and_then(|faces| faces.checked_mul(4))
            .ok_or(ResourceError::SizeOverflow)?;
        Ok(records <= budget.remaining())
    }

    fn centroid(&self, face: FaceId) -> Result<Point> {
        let [a, b, c] = self.triangle(face);
        let mean = |a, b, c| {
            let sum = ExactDyadic::from_f64(a)
                .try_add(ExactDyadic::from_f64(b))?
                .try_add(ExactDyadic::from_f64(c))?;
            ExactRational::new(sum, ExactDyadic::from_f64(3.0))?.round()
        };
        Ok(Point::new_raw_xy(
            mean(a.x, b.x, c.x)?,
            mean(a.y, b.y, c.y)?,
        ))
    }

    fn insert_in_face(
        &mut self,
        face: FaceId,
        point: Point,
        provenance: NodeProvenance,
        budget: &ExpansionBudget,
    ) -> Result<bool> {
        if !self.drawing_growth_fits(2, budget)? {
            return Ok(false);
        }
        let corners = self.cdt.mesh.triangle(face);
        let query = self.cdt.coordinates.point_query(point.xy());
        for [a, b] in [[corners[0], corners[1]], [corners[1], corners[2]], [
            corners[2], corners[0],
        ]] {
            if self
                .cdt
                .coordinates
                .orient([CdtQuery::Site(a), CdtQuery::Site(b), query])?
                != ExactSign::Positive
            {
                return Ok(false);
            }
        }
        self.selected.reserve(2);
        let site = self.push_site(point.xy(), provenance);
        let children =
            self.cdt
                .mesh
                .split_face_carrying(face, site, &mut self.cdt.constrained, [false; 3]);
        self.selected.extend(children);
        Ok(true)
    }

    fn push_site(&mut self, point: XY, provenance: NodeProvenance) -> usize {
        self.vertices.reserve(1);
        self.cdt.coordinates.reserve_generated();
        self.cdt.provenance.reserve(1);
        let site = self.cdt.coordinates.push_generated(point);
        debug_assert_eq!(site, self.vertices.len());
        self.vertices.push(Point::new_raw_xy(point.x, point.y));
        self.cdt.provenance.push(provenance);
        site
    }

    /// Admit all incident children and retain the raw CDT's root-parameter proof.
    /// The model-owned split never invokes the Euclidean cavity legalizer.
    fn split_edge(&mut self, edge: HalfedgeId, budget: &ExpansionBudget) -> Result<bool> {
        let twin = self.cdt.mesh.twin(edge);
        let parents = [
            Some(edge.face()),
            (twin != EMPTY).then(|| HalfedgeId::from_index(twin).face()),
        ];
        let selected = parents.map(|face| face.is_some_and(|face| self.selected.contains(&face)));
        if !self.drawing_growth_fits(
            selected.into_iter().filter(|selected| *selected).count(),
            budget,
        )? {
            return Ok(false);
        }
        if self.circles.is_none() {
            self.circles = Some(ConstraintIndex::new(
                &self.cdt.constraint_pieces,
                &self.cdt.coordinates,
            )?);
        }
        let prepared = match self.cdt.prepare_split(
            self.circles.as_ref().expect("prepared boundary index"),
            edge,
        ) {
            Ok(prepared) => prepared,
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::Geometry(GeometryErrorKind::UnrepresentableOutput { .. })
                ) =>
            {
                return Ok(false);
            },
            Err(error) => return Err(error),
        };
        // A rounded midpoint can bend either side. Positive children on both
        // incident triangles establish the same complete local planar cover.
        let query = self.cdt.coordinates.point_query(prepared.candidate);
        for edge in [
            Some(edge),
            (twin != EMPTY).then(|| HalfedgeId::from_index(twin)),
        ]
        .into_iter()
        .flatten()
        {
            let [a, b, c] = [
                self.cdt.mesh.edge_start(edge),
                self.cdt.mesh.edge_end(edge),
                self.cdt.mesh.edge_apex(edge),
            ];
            for triple in [[CdtQuery::Site(a), query, CdtQuery::Site(c)], [
                query,
                CdtQuery::Site(b),
                CdtQuery::Site(c),
            ]] {
                if self.cdt.coordinates.orient(triple)? != ExactSign::Positive {
                    return Ok(false);
                }
            }
        }
        let endpoints = self.cdt.mesh.edge_vertices(edge);
        let provenance = if prepared.constraint.is_some() {
            NodeProvenance::ConstraintSplit {
                certificate: self.cdt.split_certificates.len(),
            }
        } else {
            NodeProvenance::InteriorRefinement {
                parent_face: edge.face().index(),
                parent_sites: self.cdt.mesh.triangle(edge.face()),
                construction: RefinementConstruction::EdgeMidpoint(endpoints.into()),
            }
        };
        self.selected
            .reserve(selected.into_iter().filter(|selected| *selected).count());
        if let Some(split) = &prepared.constraint {
            self.cdt.constraint_pieces.reserve(2);
            self.cdt.split_certificates.reserve(1);
            self.circles
                .as_mut()
                .expect("prepared boundary index")
                .remove(&self.cdt.coordinates, &split.piece)?;
        }
        let site = self.push_site(prepared.candidate, provenance);
        let children =
            self.cdt
                .mesh
                .split_surface_edge_carrying(edge, site, &mut self.cdt.constrained, false);
        for (children, selected) in children.into_iter().zip(selected) {
            if selected {
                self.selected
                    .extend(children.expect("selected parent has children"));
            }
        }
        if let Some(split) = prepared.constraint {
            let piece = split.piece;
            let parameter = split.certificate.parameter.clone();
            self.cdt.split_certificates.push(split.certificate);
            let mut cursor = self
                .cdt
                .constraint_pieces
                .remove(ordered(piece.start_site, piece.end_site))
                .expect("split owns the admitted source piece");
            for piece in [
                ConstraintPiece {
                    constraint: piece.constraint,
                    start_site: piece.start_site,
                    end_site: site,
                    lo: piece.lo,
                    hi: parameter.clone(),
                },
                ConstraintPiece {
                    constraint: piece.constraint,
                    start_site: site,
                    end_site: piece.end_site,
                    lo: parameter,
                    hi: piece.hi,
                },
            ] {
                self.circles
                    .as_mut()
                    .expect("prepared boundary index")
                    .insert(&self.cdt.coordinates, piece.start_site, piece.end_site)?;
                self.cdt.constraint_pieces.record(piece, &mut cursor);
            }
        }
        Ok(true)
    }
}

impl RegionMesh for PlanarMetricRegion {
    type FaceState = [usize; 3];

    fn topology(&self) -> &Mesh {
        &self.cdt.mesh
    }
    fn is_selected(&self, face: FaceId) -> bool {
        self.selected.contains(&face)
    }
    fn face_state(&self, face: FaceId) -> Self::FaceState {
        self.cdt.mesh.triangle(face)
    }
    fn is_boundary(&self, edge: HalfedgeId) -> bool {
        Mesh::side_value(&self.cdt.constrained, edge)
    }

    fn legalize(&mut self, metric: &SurfaceMetric<'_>) -> Result<Option<[FaceId; 2]>> {
        let coordinates = &self.cdt.coordinates;
        let selected = &self.selected;
        legalize_with(
            metric,
            &self.vertices,
            &mut self.cdt.mesh,
            &mut self.cdt.constrained,
            |face| selected.contains(&face),
            |constrained| constrained,
            |_, new, _| {
                for face in new {
                    if coordinates.orient(face.map(CdtQuery::Site))? != ExactSign::Positive {
                        return Ok(None);
                    }
                }
                Ok(Some(false))
            },
        )
    }

    fn split_center(&mut self, face: FaceId, budget: &ExpansionBudget) -> Result<bool> {
        let corners = self
            .cdt
            .mesh
            .triangle(face)
            .map(|site| (site, self.vertex(site)));
        let [a, b, c] = corners;
        let [a_key, b_key, c_key] =
            corners.map(|(_, point)| self.frame.quotient_vertex(point.x, point.y));
        let alias = if a_key == b_key {
            Some(([a, b], c))
        } else if a_key == c_key {
            Some(([a, c], b))
        } else if b_key == c_key {
            Some(([b, c], a))
        } else {
            None
        };
        if let Some(([first, second], other)) = alias {
            // A centroid across literal longitude turns can stay inside the
            // same bad physical disk under repeated subdivision. Split the
            // shorter literal side to the distinct support instead, retaining
            // its actual source interval and conforming opposite face.
            let extent = |(_, corner): (usize, Point)| {
                ExactDyadic::from_f64(corner.x)
                    .try_subtract(ExactDyadic::from_f64(other.1.x))
                    .map(ExactDyadic::abs)
            };
            let corner = if extent(first)?.cmp_magnitude(&extent(second)?).is_le() {
                first
            } else {
                second
            };
            let pair = ordered(corner.0, other.0);
            let edge = FaceSide::ALL
                .into_iter()
                .map(|side| HalfedgeId::in_face(face, side))
                .find(|&edge| {
                    let (a, b) = self.cdt.mesh.edge_vertices(edge);
                    ordered(a, b) == pair
                })
                .expect("the selected face owns its requested side");
            return self.split_edge(edge, budget);
        }
        self.insert_in_face(
            face,
            self.centroid(face)?,
            NodeProvenance::InteriorRefinement {
                parent_face: face.index(),
                parent_sites: self.cdt.mesh.triangle(face),
                construction: RefinementConstruction::Centroid,
            },
            budget,
        )
    }

    fn improve_angle(
        &mut self,
        face: FaceId,
        metric: &SurfaceMetric<'_>,
        budget: &ExpansionBudget,
    ) -> Result<bool> {
        let Some(disk) = SurfaceDisk::through(metric, self.triangle(face))? else {
            return Ok(false);
        };
        let mut point = disk.native_center()?;
        point.x = metric
            .selected()
            .frame
            .longitude()
            .nearest_longitude_alias(self.centroid(face)?.x, point.x)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        for side in FaceSide::ALL {
            let edge = HalfedgeId::in_face(face, side);
            if !self.is_boundary(edge) {
                continue;
            }
            let (a, b) = self.cdt.mesh.edge_vertices(edge);
            let (a, b) = (self.vertex(a), self.vertex(b));
            if let Some(disk) = SurfaceDisk::through(metric, [a, b, a])?
                && disk.locate(point)? == Some(DiskLocation::Inside)
            {
                return self.split_edge(edge, budget);
            }
        }
        let provenance = NodeProvenance::InteriorRefinement {
            parent_face: face.index(),
            parent_sites: self.cdt.mesh.triangle(face),
            construction: RefinementConstruction::MetricCircumcenter,
        };
        match self.cdt.mesh.locate_bounded(
            &self.cdt.coordinates,
            face,
            self.cdt.coordinates.point_query(point.xy()),
            &self.cdt.constrained,
        )? {
            LocationOutcome::Located(Located::Inside(face)) => {
                self.insert_in_face(face, point, provenance, budget)
            },
            LocationOutcome::Located(Located::OnEdge(edge)) | LocationOutcome::Blocked(edge) => {
                self.split_edge(edge, budget)
            },
            LocationOutcome::Located(Located::OnVertex | Located::Outside(_)) => Ok(false),
        }
    }

    fn face_area(&self, face: FaceId, metric: &GeodesicMetric) -> Result<Option<f64>> {
        let [a, b, c] = self.triangle(face);
        let shell = Ring::try_from_closed(CoordSeq::try_from_points(&[
            a.to_xy(),
            b.to_xy(),
            c.to_xy(),
            a.to_xy(),
        ])?)?;
        let polygon = Polygon::surface(SurfaceRing::new(shell, SurfaceSide::Left), Vec::new());
        let area = crate::crs::planar_geographic_shape_area(
            metric,
            &Shape::Polygon(polygon),
            metric.frame,
        )?;
        // Refinement is optional when the selected metric cannot publish a
        // finite nonnegative magnitude; this is not an orientation test.
        Ok(crate::NonNegative::try_new("face area", area)
            .ok()
            .map(crate::NonNegative::get))
    }

    fn face_angles(&self, face: FaceId, metric: &GeodesicMetric) -> Result<Option<[f64; 3]>> {
        let [a, b, c] = self.triangle(face);
        let mut angles = [0.0; 3];
        for (angle, [point, previous, next]) in
            angles.iter_mut().zip([[a, c, b], [b, a, c], [c, b, a]])
        {
            let incoming = [previous, point];
            let reverse_outgoing = [next, point];
            // Both paths end at the same literal corner and use its same
            // east/north basis, including its retained longitude at a pole.
            // Reversing both incoming vectors leaves their unsigned angle.
            let (Some(first), Some(second)) = (
                metric.literal_path_end_tangent(
                    crate::geographic::PlanarGeographicPath::from_admitted(metric.frame, &incoming),
                )?,
                metric.literal_path_end_tangent(
                    crate::geographic::PlanarGeographicPath::from_admitted(
                        metric.frame,
                        &reverse_outgoing,
                    ),
                )?,
            ) else {
                return Ok(None);
            };
            let cross = first[0] * second[1] - first[1] * second[0];
            let dot = first[0] * second[0] + first[1] * second[1];
            let measured = cross.abs().atan2(dot);
            if !measured.is_finite() {
                return Ok(None);
            }
            *angle = measured;
        }
        Ok(Some(angles))
    }

    fn drawing_count(&self) -> Result<usize> {
        self.selected
            .len()
            .checked_mul(4)
            .ok_or_else(|| ResourceError::SizeOverflow.into())
    }
}
