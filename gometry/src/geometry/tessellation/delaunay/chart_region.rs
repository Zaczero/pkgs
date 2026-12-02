//! Metric-legal Chart regions over retained native curves and shared Mesh.
//!
//! Q owns selected source support. Every flip and center insertion preserves its
//! existing local footprint, while actual incident ports own polar drawing and
//! tangent evaluation. Publication charges the final encoded records once.

use super::super::full_surface::angle_between_tangents;
use super::chart_geometry::{NativeEdge, NativeEdgeRef, NativeFace, NativePoint};
use super::chart_seed::{ChartCurveUse, ChartCurves, SeededChartRegion};
use super::exact_delaunay::{FaceId, FaceSide, HalfedgeId, Mesh};
use super::region::{
    RegionMesh, RegionMeshMethod, complete_legalization, legalize_with, refine_region,
};
use super::region_metric::{SurfaceDisk, SurfaceMetric};
use crate::crs::GeodesicMetric;
use crate::error::{ResourceError, Result};
use crate::geographic::PlanarGeographicPath;
#[cfg(test)]
use crate::geometry::Coordinates as _;
use crate::geometry::constructive::append_bounded_subdivision_residual;
use crate::geometry::graph::ArealLayout;
use crate::geometry::tessellation::exact::PointInCycle;
use crate::geometry::topology::SelectedChartComplex;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    ChartMetric, CoordSeq, CoordinateAxes, ExactDyadic, ExactRational, ExpansionBudget,
    GeographicAreaCurve, GeometryErrorKind, Point, Polygon, Ring, Shape, ShapeCountQuery,
    SourceArcContext, TopologyDomain,
};

/// Subdivide selected Chart support for which a written-coordinate rectangle
/// is not a valid enclosing chart. Build one connected mesh and publish each
/// face using its own original-field eligibility.
pub(in crate::geometry) fn subdivide_chart_region<M: ChartMetric>(
    source: &Shape,
    frame: crate::geographic::GeographicFrame,
    max_vertices: usize,
    drop_collapsed: bool,
    context: &SourceArcContext<'_, '_, M>,
    budget: &mut ExpansionBudget,
) -> Result<Vec<Shape>> {
    let complex = SelectedChartComplex::build(source, frame)?;
    let drop_collapsed =
        drop_collapsed && matches!(source, Shape::Polygon(_) | Shape::MultiPolygon(_));
    let layout = complex.conversion_layout();
    let mut drawing = match layout.areal {
        ArealLayout::Empty => Vec::new(),
        ArealLayout::Full => {
            return Ok(vec![Shape::Polygon(Polygon::full())]);
        },
        ArealLayout::Boundaries(_) => {
            let seed = SeededChartRegion::build(&complex)?;
            let records = seed.source_records(source.axes(), context)?;
            seed.drawing(records.as_deref())?
        },
    };
    let face_count = drawing.len();
    if !drop_collapsed {
        let residual = complex.subdivision_residual(layout, source.axes(), context)?;
        append_bounded_subdivision_residual(residual, max_vertices, &mut drawing)?;
    }
    let mut counts = ShapeCountQuery::default();
    if drawing
        .iter()
        .any(|part| !counts.coordinates_at_most(part, max_vertices))
    {
        return Err(GeometryErrorKind::unrepresentable_output("subdivide"));
    }
    complex.admit_chart_subdivision(source, &drawing, face_count, drop_collapsed, budget)?;
    Ok(drawing)
}

/// Mesh one admitted polygonal row, using the original source context for Z/M.
/// A constrained result requires a complete metric-legal incumbent; optional
/// refinement retains it when a geometric proposal or its final drawing cannot fit.
pub(in crate::geometry::tessellation) fn chart_region_mesh(
    shape: &Shape,
    method: RegionMeshMethod<'_>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    budget: &mut ExpansionBudget,
) -> Result<Vec<Shape>> {
    shape
        .polygonal()
        .ok_or(GeometryErrorKind::PolygonRequired)?;
    let TopologyDomain::Chart(frame) = context.domain() else {
        return Err(GeometryErrorKind::triangulation(
            "Chart mesh requires its original Chart context",
        ));
    };
    let complex = SelectedChartComplex::build(shape, frame)?;
    let mut mesh = SeededChartRegion::build(&complex)?;
    budget.check_additional(mesh.drawing_count()?)?;
    let refined = if let RegionMeshMethod::Constrained { metric, refinement } = method {
        let metric = SurfaceMetric::new(metric);
        if !complete_legalization(&mut mesh, &metric, budget)? {
            return Err(GeometryErrorKind::triangulation(
                "Chart mesh could not resolve a complete metric-legal initial subdivision",
            ));
        }
        refine_region(&mut mesh, &metric, refinement, budget)?;
        refinement.active()
    } else {
        false
    };
    let records = if refined {
        None
    } else {
        mesh.source_records(shape.axes(), context)?
    };
    let drawing = mesh.drawing(records.as_deref())?;
    if mesh.retired_ports {
        complex.admit_retired_mesh(shape, &drawing)?;
    }
    let count = ShapeCountQuery::default().coordinates_for_shapes(&drawing)?;
    budget.add(count)?;
    Ok(drawing)
}

impl SeededChartRegion<'_> {
    fn source_records<M: ChartMetric>(
        &self,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Option<Vec<Point>>> {
        if axes == CoordinateAxes::XY {
            return Ok(None);
        }
        let nodes = self
            .world_nodes
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let mut source = self
            .complex
            .resolve_sites(&nodes, axes, context)?
            .into_iter();
        Ok(Some(
            self.world_nodes
                .iter()
                .zip(&self.vertices)
                .map(|(node, point)| {
                    if node.is_some() {
                        source.next().expect("aligned original Chart records")
                    } else {
                        point.to_xy()
                    }
                })
                .collect(),
        ))
    }

    fn face_sides(&self, face: FaceId) -> [ChartCurveUse; 3] {
        FaceSide::ALL.map(|side| Mesh::side_value(&self.sides, HalfedgeId::in_face(face, side)))
    }

    fn native_face(&self, face: FaceId) -> Result<Option<NativeFace>> {
        NativeFace::from_mesh(
            self.complex,
            &self.curves,
            self.mesh.triangle(face),
            self.face_sides(face),
        )
    }

    fn face_edges(&self, face: FaceId) -> [NativeEdgeRef<'_>; 3] {
        let [a, b, c] = self.mesh.triangle(face);
        let [ab, bc, ca] = self.face_sides(face);
        [
            self.curves.end_refs(ab, a),
            self.curves.end_refs(bc, b),
            self.curves.end_refs(ca, c),
        ]
    }

    fn drawing(&self, records: Option<&[Point]>) -> Result<Vec<Shape>> {
        let records = records.unwrap_or(&self.vertices);
        let mut drawing = Vec::with_capacity(self.mesh.triangle_count());
        for face in self.mesh.face_ids().filter(|face| self.mesh.alive(*face)) {
            let [a, b, c, _] =
                super::selected_triangle_points(records, self.mesh.triangle(face), false);
            drawing.push(Shape::Polygon(polygon(&drawing_points(
                self.complex,
                &self.face_edges(face),
                Some([a, b, c]),
            )?)?));
        }
        Ok(drawing)
    }

    fn insert_center(
        &mut self,
        face: FaceId,
        point: Point,
        center: NativePoint,
        native: &NativeFace,
        budget: &ExpansionBudget,
    ) -> Result<bool> {
        if native.locate(&center)? != PointInCycle::Inside {
            return Ok(false);
        }
        let first = native.corner(self.complex, FaceSide::First)?;
        let second = native.corner(self.complex, FaceSide::Second)?;
        let third = native.corner(self.complex, FaceSide::Third)?;
        let spokes = [[first, center.clone()], [second, center.clone()], [
            third, center,
        ]];
        let half = ExactDyadic::from_f64(self.complex.frame().longitude().half_period());
        for spoke in &spokes {
            if spoke[0][0]
                .clone()
                .try_subtract(spoke[1][0].clone())?
                .abs()
                .cmp(&half)
                .is_ge()
                || !native.preserves_boundary(spoke.each_ref(), None)?
                || native.midpoint_location(spoke.each_ref())? != PointInCycle::Inside
            {
                return Ok(false);
            }
        }
        let mut new_count = 0_usize;
        let [first, second, third] = spokes.each_ref();
        for (boundary, [from, to]) in native
            .edges
            .iter()
            .zip([[first, second], [second, third], [third, first]])
        {
            let [start, center] = from;
            let edges = [boundary.clone(), to.clone(), [
                center.clone(),
                start.clone(),
            ]];
            // The first spoke runs next-corner -> center, the last the reverse
            // of current-corner -> center.
            if NativeFace::from_placed(self.complex, edges.clone())?.is_none() {
                return Ok(false);
            }
            new_count = new_count
                .checked_add(
                    drawing_points(
                        self.complex,
                        &edges.each_ref().map(NativeEdge::each_ref),
                        None,
                    )?
                    .len(),
                )
                .ok_or(ResourceError::SizeOverflow)?;
        }
        let old_count = drawing_points(
            self.complex,
            &native.edges.each_ref().map(NativeEdge::each_ref),
            None,
        )?
        .len();
        let count = self
            .drawing_count()?
            .wrapping_sub(old_count)
            .checked_add(new_count)
            .ok_or(ResourceError::SizeOverflow)?;
        if count > budget.remaining() {
            return Ok(false);
        }
        let site = self.vertices.len();
        let [a, b, c] = self.mesh.triangle(face);
        let [first, second, third] = spokes;
        let [first, second, third] = [(a, first), (b, second), (c, third)]
            .map(|(corner, bank)| self.curves.intern([corner, site], bank, None));
        let spokes = [first?, second?, third?];
        self.vertices.push(point.to_xy());
        self.world_nodes.push(None);
        self.mesh
            .split_face_carrying(face, site, &mut self.sides, spokes);
        Ok(true)
    }
}

impl RegionMesh for SeededChartRegion<'_> {
    type FaceState = ([usize; 3], [ChartCurveUse; 3]);

    fn topology(&self) -> &Mesh {
        &self.mesh
    }
    fn is_selected(&self, face: FaceId) -> bool {
        self.mesh.alive(face)
    }
    fn face_state(&self, face: FaceId) -> Self::FaceState {
        (self.mesh.triangle(face), self.face_sides(face))
    }
    fn is_boundary(&self, edge: HalfedgeId) -> bool {
        #[expect(
            clippy::indexing_slicing,
            reason = "the mesh and its aligned curve-use column share the queried halfedge"
        )]
        let side = self.sides[edge.index()];
        self.curves.is_constraint(side, self.complex)
    }
    fn legalize(&mut self, metric: &SurfaceMetric<'_>) -> Result<Option<[FaceId; 2]>> {
        // Only generated, unconstrained curves can be added during this call.
        let fixed = self.curves.constraint_flags(self.complex);
        let complex = self.complex;
        let curves = &mut self.curves;
        legalize_with(
            metric,
            &self.vertices,
            &mut self.mesh,
            &mut self.sides,
            |_| true,
            |side| fixed.get(side.curve).is_some_and(|fixed| *fixed),
            |old, new, sides| admit_flip(complex, curves, old, new, sides),
        )
    }
    fn split_center(&mut self, face: FaceId, budget: &ExpansionBudget) -> Result<bool> {
        let Some(native) = self.native_face(face)? else {
            return Ok(false);
        };
        for (point, center) in native.center_proposals(self.complex)? {
            if self.insert_center(face, point, center, &native, budget)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn improve_angle(
        &mut self,
        face: FaceId,
        metric: &SurfaceMetric<'_>,
        budget: &ExpansionBudget,
    ) -> Result<bool> {
        let Some(native) = self.native_face(face)? else {
            return Ok(false);
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "a live mesh face issues indices in the owner's co-published vertex column"
        )]
        let triangle = self.mesh.triangle(face).map(|site| self.vertices[site]);
        if let Some(disk) = SurfaceDisk::through(metric, triangle)? {
            let point = disk.native_center()?;
            let period = ExactDyadic::from_f64(self.complex.frame().longitude().period());
            for turn in [-1.0, 0.0, 1.0] {
                let center = [
                    ExactDyadic::from_f64(point.x)
                        .try_add(period.try_product(&ExactDyadic::from_f64(turn))?)?,
                    ExactDyadic::from_f64(point.y),
                ];
                if self.insert_center(face, point, center, &native, budget)? {
                    return Ok(true);
                }
            }
        }
        self.split_center(face, budget)
    }
    fn face_area(&self, face: FaceId, metric: &GeodesicMetric) -> Result<Option<f64>> {
        let polygon = polygon(&drawing_points(self.complex, &self.face_edges(face), None)?)?;
        let area = crate::geometry::geographic_polygon_area(
            metric,
            &polygon,
            self.complex.frame(),
            GeographicAreaCurve::Chart,
        )?;
        // Refinement is optional when the selected metric cannot publish a
        // finite nonnegative magnitude; this is not an orientation test.
        Ok(crate::NonNegative::try_new("face area", area)
            .ok()
            .map(crate::NonNegative::get))
    }
    fn face_angles(&self, face: FaceId, metric: &GeodesicMetric) -> Result<Option<[f64; 3]>> {
        let [ab, bc, ca] = self.face_edges(face);
        let mut angles = [0.0; 3];
        for (angle, (incoming, [start, end])) in
            angles.iter_mut().zip([(ca, ab), (ab, bc), (bc, ca)])
        {
            let (Some(a), Some(b)) = (
                end_tangent(self.complex, metric, incoming)?,
                end_tangent(self.complex, metric, [end, start])?,
            ) else {
                return Ok(None);
            };
            *angle = angle_between_tangents(a, b);
        }
        Ok(Some(angles))
    }
    fn drawing_count(&self) -> Result<usize> {
        self.mesh
            .face_ids()
            .filter(|face| self.mesh.alive(*face))
            .try_fold(0_usize, |count, face| {
                count
                    .checked_add(drawing_points(self.complex, &self.face_edges(face), None)?.len())
                    .ok_or_else(|| ResourceError::SizeOverflow.into())
            })
    }
}

fn admit_flip(
    complex: &SelectedChartComplex,
    curves: &mut ChartCurves,
    old: [[usize; 3]; 2],
    new: [[usize; 3]; 2],
    sides: [[ChartCurveUse; 3]; 2],
) -> Result<Option<ChartCurveUse>> {
    let [a, d, c] = new[0];
    let b = new[1][0];
    if [a, b, c].contains(&d) || a == b || a == c || b == c {
        return Ok(None);
    }
    let side_at = |[a, b, c]: [usize; 3], start, end| {
        FaceSide::ALL
            .into_iter()
            .zip([[a, b], [b, c], [c, a]])
            .find_map(|(side, edge)| (edge == [start, end]).then_some(side))
    };
    let shared = [
        side_at(old[0], a, b).expect("left shared curve"),
        side_at(old[1], b, a).expect("right shared curve"),
    ];
    if shared[0].cycle_from(sides[0])[0] != shared[1].cycle_from(sides[1])[0] {
        return Ok(None);
    }
    let (Some(left), Some(mut right)) = (
        NativeFace::from_mesh(complex, curves, old[0], sides[0])?,
        NativeFace::from_mesh(complex, curves, old[1], sides[1])?,
    ) else {
        return Ok(None);
    };
    let [left_shared, _, _] = shared[0].cycle_from(left.edges.each_ref());
    let [right_shared, _, _] = shared[1].cycle_from(right.edges.each_ref());
    let shift = left_shared[0][0]
        .clone()
        .try_subtract(right_shared[1][0].clone())?;
    let mut right_corner = right.corner(
        complex,
        FaceSide::ALL
            .into_iter()
            .zip(old[1])
            .find_map(|(side, site)| (site == d).then_some(side))
            .expect("right apex"),
    )?;
    right_corner[0] = right_corner[0].clone().try_add(shift.clone())?;
    right.translate(&shift)?;
    let segment = [
        left.corner(
            complex,
            FaceSide::ALL
                .into_iter()
                .zip(old[0])
                .find_map(|(side, site)| (site == c).then_some(side))
                .expect("left apex"),
        )?,
        right_corner,
    ];
    let half = ExactDyadic::from_f64(complex.frame().longitude().half_period());
    if segment[0][0]
        .clone()
        .try_subtract(segment[1][0].clone())?
        .abs()
        .cmp(&half)
        .is_ge()
        || !left.preserves_boundary(segment.each_ref(), Some(shared[0]))?
        || !right.preserves_boundary(segment.each_ref(), Some(shared[1]))?
    {
        return Ok(None);
    }
    let locations = [
        left.midpoint_location(segment.each_ref())?,
        right.midpoint_location(segment.each_ref())?,
    ];
    if !locations.contains(&PointInCycle::Inside) && locations != [PointInCycle::Boundary; 2] {
        return Ok(None);
    }
    for [first, second, third] in new {
        let edge = |[start, end]: [usize; 2]| -> NativeEdge {
            if start == c && end == d {
                return segment.clone();
            }
            if start == d && end == c {
                return [segment[1].clone(), segment[0].clone()];
            }
            for (sites, native) in old.into_iter().zip([&left, &right]) {
                if let Some(side) = side_at(sites, start, end) {
                    let [edge, _, _] = side.cycle_from(native.edges.each_ref());
                    return edge.clone();
                }
            }
            unreachable!("replacement faces carry their four original outer curves")
        };
        if NativeFace::from_placed(
            complex,
            [[first, second], [second, third], [third, first]].map(edge),
        )?
        .is_none()
        {
            return Ok(None);
        }
    }
    Ok(Some(curves.intern([c, d], segment, None)?))
}

fn polygon(points: &[Point]) -> Result<Polygon> {
    let shell = Ring::try_from_closed(CoordSeq::try_from_points(points)?)?;
    Ok(Polygon::surface(
        SurfaceRing::new(shell, SurfaceSide::Left),
        Vec::new(),
    ))
}

/// Render retained endpoints before coalescing identical adjacent records.
/// Source curves are preconditioned below a half-turn, and new diagonals keep
/// that bound. No rounded midpoint may bend a retained straight chart curve.
/// Pole connectors retain both incident longitudes.
fn drawing_points(
    complex: &SelectedChartComplex,
    edges: &[NativeEdgeRef<'_>; 3],
    records: Option<[Point; 3]>,
) -> Result<Vec<Point>> {
    let mut points: Vec<Point> = Vec::with_capacity(7);
    let mut push = |point: Point| {
        if points.last().is_none_or(|previous| {
            previous.x.to_bits() != point.x.to_bits() || previous.y.to_bits() != point.y.to_bits()
        }) {
            points.push(point);
        }
    };
    let [a, b, c] = records.map_or([None; 3], |points| points.map(Some));
    for (edge, records) in edges.iter().zip([[a, b], [b, c], [c, a]]) {
        for (&point, record) in edge.iter().zip(records) {
            let native = complex.native_record(point)?;
            push(record.map_or(native, |point| point.with_xy_raw(native.x, native.y)));
        }
    }
    let first = *points.first().expect("three retained face curves");
    if points.last().is_none_or(|last| {
        last.x.to_bits() != first.x.to_bits() || last.y.to_bits() != first.y.to_bits()
    }) {
        points.push(first);
    }
    Ok(points)
}

/// Longitude translation does not change the local east/north tangent. Its
/// retained exact displacement is rounded once before the shared normalized-rate
/// leaf; the actual endpoint spelling supplies the global basis, including poles.
fn end_tangent(
    complex: &SelectedChartComplex,
    metric: &GeodesicMetric,
    [start, end]: NativeEdgeRef<'_>,
) -> Result<Option<[f64; 3]>> {
    let delta = end[0].try_subtract_ref(&start[0])?;
    let delta = ExactRational::from_dyadic(delta).round()?;
    let start = complex.native_record(start)?;
    let end = complex.native_record(end)?;
    let local = [
        Point::new_raw_xy(0.0, start.y),
        Point::new_raw_xy(delta, end.y),
    ];
    let Some([east, north]) = metric
        .literal_path_end_tangent(PlanarGeographicPath::from_admitted(complex.frame(), &local))?
    else {
        return Ok(None);
    };
    let end = complex
        .frame()
        .to_geodesic_point(end)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    let (sin_lon, cos_lon) = end.x.to_radians().sin_cos();
    let (sin_lat, cos_lat) = end.y.to_radians().sin_cos();
    Ok(Some([
        -east * sin_lon - north * sin_lat * cos_lon,
        east * cos_lon - north * sin_lat * sin_lon,
        north * cos_lat,
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::ScalarGeographicView;
    use crate::geometry::topology::ExactGeographicTopology;
    use crate::geometry::{CdtRefinement, MultiPolygon};

    fn sphere() -> GeodesicMetric {
        let model = crate::crs::metric_model(Some("+proj=longlat +R=1 +type=crs")).unwrap();
        GeodesicMetric::from_model(&model).unwrap()
    }

    fn ring(coordinates: &[(f64, f64)]) -> Ring {
        let mut points = coordinates
            .iter()
            .map(|&(x, y)| Point::new_raw_xy(x, y))
            .collect::<Vec<_>>();
        points.push(points[0]);
        Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap()
    }

    fn union(drawing: &[Shape]) -> Shape {
        Shape::MultiPolygon(
            MultiPolygon::from_dense(
                drawing
                    .iter()
                    .map(|shape| {
                        let Shape::Polygon(polygon) = shape else {
                            panic!("mesh polygon")
                        };
                        polygon.clone()
                    })
                    .collect(),
            )
            .unwrap(),
        )
    }

    fn assert_coverage(source: &Shape, drawing: &[Shape], metric: &GeodesicMetric) {
        let result = union(drawing);
        let topology = ExactGeographicTopology::from_views(
            metric.frame,
            [
                ScalarGeographicView::previously_admitted(metric.frame, source),
                ScalarGeographicView::previously_admitted(metric.frame, &result),
            ]
            .into_iter(),
        )
        .unwrap();
        assert!(topology.relate_pair().unwrap().is_equal_topo());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ metric resolution")]
    fn chart_mesh_preserves_complement_across_nonwritable_boundary_ports() {
        let metric = sphere();
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                ring(&[
                    (-10.0, 10.0),
                    (-8.0, 12.0),
                    (-5.0, 11.0),
                    (-2.0, 12.0),
                    (2.0, 11.0),
                    (5.0, 10.0),
                    (5.0, 0.0),
                    (2.0, -2.0),
                    (-2.0, -1.0),
                    (-5.0, -2.0),
                    (-8.0, -1.0),
                    (-10.0, 0.0),
                ]),
                SurfaceSide::Left,
            ),
            Vec::new(),
        ));
        let context = SourceArcContext::new(TopologyDomain::Chart(metric.frame), None);
        for method in [RegionMeshMethod::Earcut, RegionMeshMethod::Constrained {
            metric: &metric,
            refinement: CdtRefinement::Off,
        }] {
            let mut budget = ExpansionBudget::new("triangulate", "method");
            let before = budget.remaining();
            let drawing = chart_region_mesh(&source, method, &context, &mut budget).unwrap();
            assert_coverage(&source, &drawing, &metric);
            assert_eq!(
                before - budget.remaining(),
                ShapeCountQuery::default()
                    .coordinates_for_shapes(&drawing)
                    .unwrap()
            );
        }
    }

    #[rstest::rstest]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ metric resolution")]
    #[case::bounded(&[(17.0, 5.0), (33.0, 5.0), (33.0, 11.0), (17.0, 11.0)], None, false)]
    #[case::seam_hole(
        &[(170.0, -10.0), (-170.0, -10.0), (-170.0, 10.0), (170.0, 10.0)],
        Some(&[(175.0, -2.0), (-175.0, -2.0), (-175.0, 2.0), (175.0, 2.0)][..]), false
    )]
    #[case::complement(&[(17.0, 5.0), (33.0, 5.0), (33.0, 11.0), (17.0, 11.0)], None, true)]
    #[case::south_cap(&[(0.0, -80.0), (90.0, -80.0), (180.0, -80.0), (-90.0, -80.0)], None, true)]
    #[case::south_cap_hole(
        &[(0.0, -80.0), (90.0, -80.0), (180.0, -80.0), (-90.0, -80.0)],
        Some(&[(90.0, -84.0), (110.0, -84.0), (110.0, -82.0), (90.0, -82.0)][..]), true
    )]
    #[case::pole_lens(&[(10.0, 80.0), (20.0, 90.0), (0.0, 90.0)], None, false)]
    fn chart_methods_preserve_selected_curve_support(
        #[case] shell: &[(f64, f64)],
        #[case] hole: Option<&[(f64, f64)]>,
        #[case] complement: bool,
    ) {
        let metric = sphere();
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                ring(shell),
                if complement {
                    SurfaceSide::Right
                } else {
                    SurfaceSide::Left
                },
            ),
            hole.into_iter()
                .map(|coordinates| SurfaceRing::new(ring(coordinates), SurfaceSide::Right))
                .collect(),
        ));
        let context = SourceArcContext::new(TopologyDomain::Chart(metric.frame), None);
        for method in [RegionMeshMethod::Earcut, RegionMeshMethod::Constrained {
            metric: &metric,
            refinement: CdtRefinement::Off,
        }] {
            let mut budget = ExpansionBudget::new("triangulate", "method");
            let before = budget.remaining();
            let drawing = chart_region_mesh(&source, method, &context, &mut budget).unwrap();
            assert!(!drawing.is_empty());
            assert_coverage(&source, &drawing, &metric);
            let records = ShapeCountQuery::default()
                .coordinates_for_shapes(&drawing)
                .unwrap();
            assert_eq!(before.wrapping_sub(budget.remaining()), records);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ metric resolution")]
    fn chart_pole_lens_retains_area_between_parallel_endpoint_curves() {
        let metric = sphere();
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                ring(&[(10.0, 80.0), (20.0, 90.0), (0.0, 90.0)]),
                SurfaceSide::Left,
            ),
            Vec::new(),
        ));
        let context = SourceArcContext::new(TopologyDomain::Chart(metric.frame), None);
        let mut budget = ExpansionBudget::new("triangulate", "method");
        let drawing = chart_region_mesh(
            &source,
            RegionMeshMethod::Constrained {
                metric: &metric,
                refinement: CdtRefinement::Off,
            },
            &context,
            &mut budget,
        )
        .unwrap();
        let measured = drawing
            .iter()
            .map(|shape| {
                let Shape::Polygon(polygon) = shape else {
                    panic!("mesh polygon")
                };
                crate::geometry::geographic_polygon_area(
                    &metric,
                    polygon,
                    metric.frame,
                    GeographicAreaCurve::Chart,
                )
                .unwrap()
            })
            .sum::<f64>();
        // Integrate the native lens width 2t against cos(80° + t).
        let height = 10.0_f64.to_radians();
        let expected = 2.0 * (height - height.sin());
        assert!((measured - expected).abs() <= expected * 1e-10);
        let mut counts = ShapeCountQuery::default();
        assert!(
            drawing
                .iter()
                .any(|shape| counts.coordinates(shape).unwrap() >= 5)
        );
        assert_coverage(&source, &drawing, &metric);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ metric resolution")]
    fn chart_world_band_keeps_both_closed_latitude_boundaries() {
        let metric = sphere();
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                ring(&[
                    (0.0, 20.0),
                    (120.0, 20.0),
                    (240.0, 20.0),
                    (360.0, 20.0),
                    (360.0, 10.0),
                    (240.0, 10.0),
                    (120.0, 10.0),
                    (0.0, 10.0),
                ]),
                SurfaceSide::Right,
            ),
            Vec::new(),
        ));
        let context = SourceArcContext::new(TopologyDomain::Chart(metric.frame), None);
        for method in [RegionMeshMethod::Earcut, RegionMeshMethod::Constrained {
            metric: &metric,
            refinement: CdtRefinement::Off,
        }] {
            let mut budget = ExpansionBudget::new("triangulate", "method");
            let drawing = chart_region_mesh(&source, method, &context, &mut budget).unwrap();
            assert_coverage(&source, &drawing, &metric);
            let area = drawing
                .iter()
                .map(|shape| {
                    let Shape::Polygon(polygon) = shape else {
                        panic!("mesh polygon")
                    };
                    crate::geometry::geographic_polygon_area(
                        &metric,
                        polygon,
                        metric.frame,
                        GeographicAreaCurve::Chart,
                    )
                    .unwrap()
                })
                .sum::<f64>();
            let expected =
                std::f64::consts::TAU * (20.0_f64.to_radians().sin() - 10.0_f64.to_radians().sin());
            assert!((area - expected).abs() <= expected * 1e-10);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ metric resolution")]
    fn chart_mesh_keeps_adjacent_native_sites_after_lifted_locality_rounding() {
        let metric = sphere();
        let next = 0.2_f64.next_up();
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                ring(&[
                    (170.0, 0.0),
                    (-170.0, 0.0),
                    (-100.0, 0.0),
                    (0.2, 0.0),
                    (next, 0.0),
                    (next, 1.0),
                    (0.2, 1.0),
                    (-100.0, 1.0),
                    (-170.0, 1.0),
                    (170.0, 1.0),
                ]),
                SurfaceSide::Left,
            ),
            Vec::new(),
        ));
        let context = SourceArcContext::new(TopologyDomain::Chart(metric.frame), None);
        let mut budget = ExpansionBudget::new("triangulate", "method");
        let drawing =
            chart_region_mesh(&source, RegionMeshMethod::Earcut, &context, &mut budget).unwrap();
        for x in [0.2_f64, next] {
            assert!(
                drawing.iter().any(|shape| {
                    let Shape::Polygon(polygon) = shape else {
                        panic!("mesh polygon")
                    };
                    polygon
                        .shell()
                        .unwrap()
                        .coords()
                        .iter_coords()
                        .any(|point| {
                            point.x.to_bits() == x.to_bits()
                                && point.y.to_bits() == 0.0_f64.to_bits()
                        })
                }),
                "the two original native sites must not become one rounded lifted coordinate"
            );
        }
        assert_coverage(&source, &drawing, &metric);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ metric resolution")]
    fn chart_mesh_boundary_records_use_original_ellipsoidal_arclength() {
        use crate::geometry::{MOrdinate, ZOrdinate};
        let model =
            crate::crs::metric_model(Some("+proj=longlat +a=7000000 +rf=150 +type=crs")).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let point = |x, y, z, m| Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m)));
        let a = point(10.0, 5.0, 0.0, 0.0);
        let b = point(70.0, 65.0, 100.0, 1000.0);
        let c = point(80.0, 5.0, 1.0, 10.0);
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                Ring::try_from_closed(CoordSeq::try_from_points(&[a, c, b, a]).unwrap()).unwrap(),
                SurfaceSide::Left,
            ),
            Vec::new(),
        ));
        let accesses = std::sync::atomic::AtomicUsize::new(0);
        let metric_access = || {
            accesses.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(&metric)
        };
        let context =
            SourceArcContext::new(TopologyDomain::Chart(metric.frame), Some(&metric_access));
        let mut budget = ExpansionBudget::new("triangulate", "method");
        let drawing =
            chart_region_mesh(&source, RegionMeshMethod::Earcut, &context, &mut budget).unwrap();
        // The cut-phased meridian at 45° meets A->B at native parameter 7/12.
        // Compare against that original CRS curve, independently of meshing.
        let edge = metric.chart_edge(a, b).unwrap();
        let fraction = metric
            .chart_edge_arclength_fraction(&edge, 7.0 / 12.0, None)
            .unwrap();
        assert!((fraction - 7.0 / 12.0).abs() > 1e-4);
        let records = drawing
            .iter()
            .flat_map(|shape| {
                let Shape::Polygon(polygon) = shape else {
                    panic!("mesh polygon")
                };
                polygon.shell().unwrap().coords().iter_coords()
            })
            .filter(|point| {
                point.x.to_bits() == 45.0_f64.to_bits() && point.y.to_bits() == 40.0_f64.to_bits()
            })
            .collect::<Vec<_>>();
        assert!(!records.is_empty());
        for record in records {
            assert!((record.z().unwrap() - 100.0 * fraction).abs() <= 2e-8);
            assert!((record.m().unwrap() - 1000.0 * fraction).abs() <= 2e-7);
        }
        assert!(accesses.load(std::sync::atomic::Ordering::Relaxed) > 0);
        accesses.store(0, std::sync::atomic::Ordering::Relaxed);
        let xy = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                Ring::try_from_closed(
                    CoordSeq::try_from_points(&[a.to_xy(), c.to_xy(), b.to_xy(), a.to_xy()])
                        .unwrap(),
                )
                .unwrap(),
                SurfaceSide::Left,
            ),
            Vec::new(),
        ));
        let xy_context =
            SourceArcContext::new(TopologyDomain::Chart(metric.frame), Some(&metric_access));
        let mut xy_budget = ExpansionBudget::new("triangulate", "method");
        let xy_drawing =
            chart_region_mesh(&xy, RegionMeshMethod::Earcut, &xy_context, &mut xy_budget).unwrap();
        assert_eq!(accesses.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert_coverage(&xy, &xy_drawing, &metric);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ metric resolution")]
    fn chart_full_area_frontier_admits_one_actual_polar_drawing() {
        let selected = sphere();
        let source = Shape::Polygon(Polygon::full());
        let complex = SelectedChartComplex::build(&source, selected.frame).unwrap();
        let mut mesh = SeededChartRegion::build(&complex).unwrap();
        let metric = SurfaceMetric::new(&selected);
        let mut budget = ExpansionBudget::new("triangulate", "max_area");
        assert!(complete_legalization(&mut mesh, &metric, &budget).unwrap());
        let before = mesh.mesh.triangle_count();
        let sorted_areas = |mesh: &SeededChartRegion<'_>| {
            let mut areas = mesh
                .faces()
                .map(|face| mesh.face_area(face, &selected).unwrap().unwrap())
                .collect::<Vec<_>>();
            areas.sort_unstable_by(|a, b| b.total_cmp(a));
            areas
        };
        let original_areas = sorted_areas(&mesh);
        assert_eq!(original_areas[0], original_areas[1]);
        let initial = mesh.drawing_count().unwrap();
        // A polar face has five records; its center fan has fourteen, not
        // three four-record rings. Leave room for exactly that nine-record gain.
        let available = initial.wrapping_add(9);
        budget
            .add(budget.remaining().wrapping_sub(available))
            .unwrap();
        refine_region(
            &mut mesh,
            &metric,
            CdtRefinement::On {
                min_angle: None,
                max_area: Some(crate::Positive::try_new("max_area", 0.01).unwrap()),
            },
            &budget,
        )
        .unwrap();
        assert_eq!(mesh.mesh.triangle_count(), before.wrapping_add(2));
        assert!(mesh.drawing_count().unwrap() <= available);
        let refined_areas = sorted_areas(&mesh);
        assert!(refined_areas[0] <= original_areas[0]);
        assert!(refined_areas[1] < original_areas[1]);
        let drawing = mesh.drawing(None).unwrap();
        assert_coverage(&source, &drawing, &selected);
        let area = drawing
            .iter()
            .map(|shape| {
                let Shape::Polygon(polygon) = shape else {
                    panic!("mesh polygon")
                };
                crate::geometry::geographic_polygon_area(
                    &selected,
                    polygon,
                    selected.frame,
                    GeographicAreaCurve::Chart,
                )
                .unwrap()
            })
            .sum::<f64>();
        assert!((area - 4.0 * std::f64::consts::PI).abs() <= 1e-10);
    }
}
