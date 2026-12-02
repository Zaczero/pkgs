//! Model-preserving initial faces for boundary-free full-surface meshing.
//!
//! The eight octants provide a closed, conforming seed. Refinement and
//! selected-metric Delaunay legality belong to the region-mesh owner; this
//! module does not claim that a seed satisfies requested quality targets.

use crate::error::Result;
use crate::geographic::{GeodeticPole, GeographicFrame, NormalArc};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    ChartMetric, ExpansionBudget, GeometryErrorKind, Point, Polygon, Ring, Shape, TopologyDomain,
};

impl Shape {
    /// Publish an unrefined full-surface region subdivision, when applicable.
    ///
    /// Full has no stored boundary, so an ear-cut of its coordinates would
    /// produce an empty mesh. A polygonal union containing Full is Full too.
    /// The octants retain Chart versus Spherical edge interpretation, and
    /// each Chart pole is published in its incident meridians' spellings.
    ///
    /// This operation makes no constrained-Delaunay or quality claim. The
    /// caller routes other polygonal regions to their own region mesher.
    pub(crate) fn full_surface_triangles_in_domain_budgeted(
        &self,
        domain: TopologyDomain,
        budget: &mut ExpansionBudget,
    ) -> Result<Option<Vec<Self>>> {
        let full = contains_full(self);
        if !full {
            return Ok(None);
        }
        // Eight octants each publish three corners and a closing point.
        // Chart faces publish a second spelling of their single pole corner.
        let coordinates = match domain {
            TopologyDomain::Chart(_) => 8 * 5,
            TopologyDomain::Spherical(_) => 8 * 4,
            TopologyDomain::Cartesian => {
                return Err(GeometryErrorKind::FullRequiresGeographicSpace.into());
            },
        };
        budget.check_additional(coordinates)?;
        let faces = FullSurfaceMesh::octahedron(domain)?.polygons()?;
        budget.add(coordinates)?;
        Ok(Some(faces))
    }
}

/// A polygonal member with explicit Full selects the complete row region.
pub(super) fn contains_full(shape: &Shape) -> bool {
    match shape {
        Shape::Polygon(polygon) => polygon.is_full(),
        Shape::MultiPolygon(polygons) => polygons.iter().any(Polygon::is_full),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)
        | crate::geometry::Shape::Extended(_) => false,
    }
}

/// A conforming Full-surface seed or one of its uniform refinements.
///
/// Vertices have one physical identity even at a pole. Chart publication
/// supplies each incident meridian's own polar longitude spelling.
#[derive(Clone)]
pub(super) struct FullSurfaceMesh {
    domain: TopologyDomain,
    vertices: Vec<Point>,
    faces: Vec<[usize; 3]>,
}

impl FullSurfaceMesh {
    /// Regular spherical alternatives for high-angle Full requests. Their
    /// represented faces still undergo selected-metric legalization and quality
    /// evaluation; the ideal polyhedron is not a publication certificate.
    pub(super) fn regular_spherical(domain: TopologyDomain, tetrahedron: bool) -> Result<Self> {
        let TopologyDomain::Spherical(frame) = domain else {
            return Err(GeometryErrorKind::triangulation(
                "regular radial Full templates require spherical edge interpretation",
            ));
        };
        let rays = if tetrahedron {
            vec![[1.0, 1.0, 1.0], [1.0, -1.0, -1.0], [-1.0, 1.0, -1.0], [
                -1.0, -1.0, 1.0,
            ]]
        } else {
            let phi = 1.0_f64.midpoint(5.0_f64.sqrt());
            let mut rays = Vec::with_capacity(12);
            for first in [-1.0, 1.0] {
                for second in [-phi, phi] {
                    rays.extend([[0.0, first, second], [first, second, 0.0], [
                        second, 0.0, first,
                    ]]);
                }
            }
            rays
        };
        let records = rays
            .into_iter()
            .map(|[x, y, z]| {
                frame
                    .point_from_geodesic(Point::new_raw_xy(
                        y.atan2(x).to_degrees(),
                        z.atan2(x.hypot(y)).to_degrees(),
                    ))
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))
            })
            .collect::<Result<Vec<_>>>()?;
        let sites = super::spherical_sites::SphericalSiteMesh::build(frame, &records)?;
        let faces = sites.solid_faces().map(|(_, face)| face).collect();
        Self::from_parts(
            domain,
            sites.sites.into_iter().map(|site| site.record).collect(),
            faces,
        )
    }

    /// Transfer the seed to the shared mutable halfedge owner.
    pub(super) fn into_parts(self) -> (TopologyDomain, Vec<Point>, Vec<[usize; 3]>) {
        (self.domain, self.vertices, self.faces)
    }

    /// Adopt faces whose complete incidence and model embedding the region
    /// owner has preserved. This value owns measurement and final realization.
    pub(super) fn from_parts(
        domain: TopologyDomain,
        vertices: Vec<Point>,
        faces: Vec<[usize; 3]>,
    ) -> Result<Self> {
        if matches!(domain, TopologyDomain::Cartesian) {
            return Err(GeometryErrorKind::FullRequiresGeographicSpace.into());
        }
        Ok(Self {
            domain,
            vertices,
            faces,
        })
    }

    /// Construct the eight oriented octants of an admitted geographic Full.
    pub(super) fn octahedron(domain: TopologyDomain) -> Result<Self> {
        let frame = match domain {
            TopologyDomain::Cartesian => {
                return Err(GeometryErrorKind::FullRequiresGeographicSpace.into());
            },
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        };
        let native = |longitude, latitude| {
            frame
                .point_from_geodesic(Point::new_raw_xy(longitude, latitude))
                .map_err(|error| GeometryErrorKind::message(error.to_string()))
        };
        let mut vertices = Vec::with_capacity(6);
        for longitude in [-180.0, -90.0, 0.0, 90.0] {
            vertices.push(native(longitude, 0.0)?);
        }
        for (latitude, pole) in [(90.0, GeodeticPole::North), (-90.0, GeodeticPole::South)] {
            let point = native(0.0, latitude)?;
            vertices.push(point.with_xy_raw(point.x, frame.native_latitude_pole(pole)));
        }
        let mut faces = Vec::with_capacity(8);
        for (first, second) in [(0, 1), (1, 2), (2, 3), (3, 0)] {
            faces.push([first, second, 4]);
            faces.push([second, first, 5]);
        }
        Ok(Self {
            domain,
            vertices,
            faces,
        })
    }

    /// Build a uniform candidate if its face count fits the caller's budget.
    ///
    /// Shared edges acquire one midpoint before any face is subdivided. The
    /// current mesh remains available if evaluation or subsequent legality
    /// checks decline the candidate.
    pub(super) fn subdivided(&self, maximum_faces: usize) -> Result<Option<Self>> {
        let Some(face_count) = self.faces.len().checked_mul(4) else {
            return Ok(None);
        };
        if face_count > maximum_faces {
            return Ok(None);
        }
        let mut vertices = self.vertices.clone();
        let mut edges = crate::collections::try_hash_map::<(usize, usize), usize>()?;
        edges.reserve(self.faces.len().saturating_mul(3) / 2);
        let mut faces = Vec::with_capacity(face_count);
        for &[a, b, c] in &self.faces {
            let ab = self.midpoint(a, b, &mut vertices, &mut edges)?;
            let bc = self.midpoint(b, c, &mut vertices, &mut edges)?;
            let ca = self.midpoint(c, a, &mut vertices, &mut edges)?;
            faces.extend([[a, ab, ca], [ab, b, bc], [ca, bc, c], [ab, bc, ca]]);
        }
        Ok(Some(Self {
            domain: self.domain,
            vertices,
            faces,
        }))
    }

    fn midpoint(
        &self,
        first: usize,
        second: usize,
        vertices: &mut Vec<Point>,
        edges: &mut crate::collections::HashMap<(usize, usize), usize>,
    ) -> Result<usize> {
        let key = if first < second {
            (first, second)
        } else {
            (second, first)
        };
        if let Some(&midpoint) = edges.get(&key) {
            return Ok(midpoint);
        }
        let mut start = *vertices
            .get(first)
            .expect("mesh faces reference their vertices");
        let mut end = *vertices
            .get(second)
            .expect("mesh faces reference their vertices");
        let midpoint = match self.domain {
            TopologyDomain::Chart(frame) => {
                // A pole has one physical vertex and a distinct longitude
                // spelling on each incident chart meridian.
                if is_pole(frame, start) {
                    start = start.with_xy_raw(end.x, start.y);
                }
                if is_pole(frame, end) {
                    end = end.with_xy_raw(start.x, end.y);
                }
                let edge = crate::crs::ChartEdge::new(start, end, frame)?;
                let point = edge.chart_position(0.5)?;
                frame
                    .canonical_computed_point(point)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?
            },
            TopologyDomain::Spherical(frame) => NormalArc::from_admitted(frame, &[start, end])?
                .ok_or_else(|| GeometryErrorKind::message("Full mesh has a collapsed edge"))?
                .point_at_parameter(frame, [start, end], 0.5)?,
            TopologyDomain::Cartesian => {
                unreachable!("Full mesh admission requires geographic Space")
            },
        };
        let index = vertices.len();
        vertices.push(midpoint);
        edges.insert(key, index);
        Ok(index)
    }

    /// Materialize selected faces for region-mesh validation or publication.
    pub(super) fn polygons(&self) -> Result<Vec<Shape>> {
        self.faces.iter().map(|&face| self.polygon(face)).collect()
    }

    /// Smallest physical corner angle in radians, or `None` for a collapsed
    /// candidate edge. The preceding mesh remains available when refinement
    /// produces such a candidate.
    pub(super) fn minimum_angle(&self, metric: &impl ChartMetric) -> Result<Option<f64>> {
        let mut minimum = std::f64::consts::PI;
        for &[a, b, c] in &self.faces {
            let points =
                [a, b, c].map(|index| *self.vertices.get(index).expect("mesh face vertex"));
            let Some(angle) = triangle_minimum_angle(self.domain, points, metric)? else {
                return Ok(None);
            };
            minimum = minimum.min(angle);
        }
        Ok(Some(minimum))
    }

    /// Largest face area in square metres, or `None` if a candidate's
    /// physical area cannot be represented reliably enough for refinement.
    pub(super) fn maximum_area(&self, metric: &impl ChartMetric) -> Result<Option<f64>> {
        let mut maximum = 0.0_f64;
        for &face in &self.faces {
            let points = face.map(|site| *self.vertices.get(site).expect("mesh face vertex"));
            let Some(area) = triangle_area(self.domain, points, metric)? else {
                return Ok(None);
            };
            maximum = maximum.max(area);
        }
        Ok(Some(maximum))
    }

    fn polygon(&self, face: [usize; 3]) -> Result<Shape> {
        let points = face.map(|site| *self.vertices.get(site).expect("mesh face vertex"));
        Ok(Shape::Polygon(surface_triangle(self.domain, points)?))
    }
}

/// Smallest angle between retained incident-side tangents, in radians.
///
/// The three inputs are logical corners; pole ports and side samples never
/// enter this computation as additional corners.
pub(super) fn triangle_minimum_angle(
    domain: TopologyDomain,
    points: [Point; 3],
    metric: &impl ChartMetric,
) -> Result<Option<f64>> {
    Ok(triangle_angles(domain, points, metric)?
        .map(|angles| angles.into_iter().fold(std::f64::consts::PI, f64::min)))
}

/// Physical angles at the three logical corners, in input order and radians.
pub(super) fn triangle_angles(
    domain: TopologyDomain,
    [a, b, c]: [Point; 3],
    metric: &impl ChartMetric,
) -> Result<Option<[f64; 3]>> {
    let mut angles = [0.0; 3];
    for (angle, (previous, corner, next)) in
        angles.iter_mut().zip([(c, a, b), (a, b, c), (b, c, a)])
    {
        let Some(incoming) = edge_tangent(domain, metric, previous, corner, false)? else {
            return Ok(None);
        };
        let Some(outgoing) = edge_tangent(domain, metric, corner, next, true)? else {
            return Ok(None);
        };
        *angle = angle_between_tangents(incoming.map(|value| -value), outgoing);
    }
    Ok(Some(angles))
}

/// Interior angle in radians between tangent directions in the same basis.
pub(super) fn angle_between_tangents([ax, ay, az]: [f64; 3], [bx, by, bz]: [f64; 3]) -> f64 {
    let [x, y, z] = [ay * bz - az * by, az * bx - ax * bz, ax * by - ay * bx];
    let dot = ax * bx + ay * by + az * bz;
    x.hypot(y).hypot(z).atan2(dot)
}

/// Whole selected triangle area in square metres. Spherical consumers admit
/// minor left triangles before using the boundary-integral magnitude.
pub(super) fn triangle_area(
    domain: TopologyDomain,
    points: [Point; 3],
    metric: &impl ChartMetric,
) -> Result<Option<f64>> {
    let polygon = surface_triangle(domain, points)?;
    let area = match domain {
        TopologyDomain::Chart(frame) => crate::geometry::geographic_polygon_area(
            metric,
            &polygon,
            frame,
            crate::geometry::GeographicAreaCurve::Chart,
        )?,
        TopologyDomain::Spherical(frame) => {
            let ring = polygon.shell().expect("a triangle has a shell");
            let receipt = crate::geometry::normal_ring_signed_area(
                metric,
                ring,
                frame,
                &mut crate::work::Unmetered,
            )?;
            let surface = receipt.surface_area(&mut crate::work::Unmetered)?;
            let magnitude = receipt.signed.abs();
            if magnitude.cmp(&surface).is_gt() {
                return Ok(None);
            }
            let complement = surface.try_subtract_ref(&magnitude)?;
            let area = if magnitude.cmp(&complement).is_le() {
                magnitude
            } else {
                complement
            };
            crate::geometry::round_geographic_area(&area)?
        },
        TopologyDomain::Cartesian => unreachable!("surface triangle domain"),
    };
    // Refinement is optional when the selected metric cannot publish a
    // finite nonnegative magnitude; this is not an orientation test.
    Ok(crate::NonNegative::try_new("face area", area)
        .ok()
        .map(crate::NonNegative::get))
}

/// Unit physical tangent in Greenwich Cartesian coordinates. At a pole,
/// the two incident meridians use different east/north bases, so compare
/// their Cartesian directions rather than their azimuths.
// An exactly zero physical speed denotes a collapsed candidate edge.
fn edge_tangent(
    domain: TopologyDomain,
    metric: &impl ChartMetric,
    mut start: Point,
    mut end: Point,
    at_start: bool,
) -> Result<Option<[f64; 3]>> {
    let frame = match domain {
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        TopologyDomain::Cartesian => unreachable!("surface triangle domain"),
    };
    let parameter = if at_start { 0.0 } else { 1.0 };
    let (point, differential) = match domain {
        TopologyDomain::Chart(frame) => {
            if is_pole(frame, start) {
                start = start.with_xy_raw(end.x, start.y);
            }
            if is_pole(frame, end) {
                end = end.with_xy_raw(start.x, end.y);
            }
            let edge = crate::crs::ChartEdge::new(start, end, frame)?;
            let point = if at_start { start } else { end };
            (point, metric.chart_edge_differential(&edge, parameter))
        },
        TopologyDomain::Spherical(frame) => {
            let Some(arc) = NormalArc::from_admitted(frame, &[start, end])? else {
                return Ok(None);
            };
            // The metric's azimuth uses the normal basis's longitude. A source
            // sample can retain a different spelling at the same physical pole.
            let ([x, y, z], _) = arc.differential_at_parameter(parameter)?;
            let reference = frame
                .point_from_geodesic(Point::new_raw_xy(
                    y.atan2(x).to_degrees(),
                    z.atan2(x.hypot(y)).to_degrees(),
                ))
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
            (reference, metric.normal_arc_differential(&arc, parameter)?)
        },
        TopologyDomain::Cartesian => {
            unreachable!("Full mesh admission requires geographic Space")
        },
    };
    if differential.speed == 0.0 {
        return Ok(None);
    }
    let point = frame
        .to_geodesic_point(point)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    let (sin_lon, cos_lon) = point.x.to_radians().sin_cos();
    let (sin_lat, cos_lat) = point.y.to_radians().sin_cos();
    let (east, north) = differential.azimuth.sin_cos();
    Ok(Some([
        -east * sin_lon - north * sin_lat * cos_lon,
        east * cos_lon - north * sin_lat * sin_lon,
        north * cos_lat,
    ]))
}

/// Realize one logical triangle, including the two incident Chart pole ports.
pub(in crate::geometry::tessellation) fn surface_triangle(
    domain: TopologyDomain,
    points: [Point; 3],
) -> Result<Polygon> {
    let frame = match domain {
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        TopologyDomain::Cartesian => {
            return Err(GeometryErrorKind::FullRequiresGeographicSpace.into());
        },
    };
    let mut vertices = Vec::with_capacity(5);
    let [a, b, c] = points;
    for (point, previous, next) in [(a, c, b), (b, a, c), (c, b, a)] {
        if matches!(domain, TopologyDomain::Chart(_)) && is_pole(frame, point) {
            vertices.push(point.with_xy_raw(previous.x, point.y));
            vertices.push(point.with_xy_raw(next.x, point.y));
        } else {
            vertices.push(point);
        }
    }
    vertices.push(*vertices.first().expect("a mesh face has corners"));
    let shell = Ring::try_from_closed(crate::geometry::CoordSeq::try_from_points(&vertices)?)?;
    Ok(Polygon::surface(
        SurfaceRing::new(shell, SurfaceSide::Left),
        Vec::new(),
    ))
}

#[expect(
    clippy::float_cmp,
    reason = "seed poles are constructed with exact admitted pole values"
)]
fn is_pole(frame: GeographicFrame, point: Point) -> bool {
    point.y == frame.native_latitude_pole(GeodeticPole::North)
        || point.y == frame.native_latitude_pole(GeodeticPole::South)
}

#[cfg(test)]
mod tests {
    use geographiclib_rs::Geodesic;

    use super::*;
    use crate::crs::EllipsoidMetric;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::{
        ExactRational, GeographicAreaCurve, geographic_polygon_area, normal_ring_signed_area,
    };
    use crate::work::Unmetered;

    #[test]
    fn triangle_quality_area_survives_a_nonfinite_whole_surface() {
        let sphere = Geodesic::new(1.0e160, 0.0);
        let frame = GeographicFrame::crs84();
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        assert!(!metric.chart_surface_area().is_finite());
        let points = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(1.0e-160, 0.0),
            Point::new_raw_xy(0.0, 1.0e-160),
        ];
        // In this shrinking-angle limit, radius times angular extent is one
        // degree in metres; curvature corrections are below binary64 range.
        let expected = 0.5 * 1.0_f64.to_radians().powi(2);
        for domain in [
            TopologyDomain::Chart(frame),
            TopologyDomain::Spherical(frame),
        ] {
            let area = triangle_area(domain, points, &metric).unwrap().unwrap();
            assert!((area / expected - 1.0).abs() < 1.0e-8);
        }
    }

    #[test]
    fn a_rounded_zero_triangle_area_is_a_meaningful_quality_result() {
        let sphere = Geodesic::new(1.0e-200, 0.0);
        let frame = GeographicFrame::crs84();
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let points = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(1.0, 0.0),
            Point::new_raw_xy(0.0, 1.0),
        ];
        for domain in [
            TopologyDomain::Chart(frame),
            TopologyDomain::Spherical(frame),
        ] {
            assert_eq!(triangle_area(domain, points, &metric).unwrap(), Some(0.0));
        }
    }

    #[test]
    fn full_region_subdivision_publishes_complete_model_specific_octants() {
        let full = Shape::Polygon(Polygon::full());
        let frame = GeographicFrame::crs84();
        for (domain, coordinates) in [
            (TopologyDomain::Chart(frame), 40),
            (TopologyDomain::Spherical(frame), 32),
        ] {
            let mut budget = ExpansionBudget::new("triangulate", "method");
            let faces = full
                .full_surface_triangles_in_domain_budgeted(domain, &mut budget)
                .unwrap()
                .unwrap();
            assert_eq!(faces.len(), 8);
            assert_eq!(budget.used(), coordinates);
            assert!(faces.iter().all(|face| {
                matches!(face, Shape::Polygon(polygon)
                    if polygon.ring_interior(0) == Some(SurfaceSide::Left))
            }));
        }
        let mut budget = ExpansionBudget::new("triangulate", "method");
        assert!(
            Shape::Point(Point::new_raw_xy(0.0, 0.0))
                .full_surface_triangles_in_domain_budgeted(
                    TopologyDomain::Spherical(frame),
                    &mut budget,
                )
                .unwrap()
                .is_none()
        );
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn multipolygon_with_full_subdivides_its_occupied_surface_once() {
        use crate::geometry::{CoordinateAxes, MultiMember, MultiPolygon};

        let Shape::Polygon(bounded) =
            crate::io::parse_wkt("POLYGON ((0 0, 1 0, 0 1, 0 0))").unwrap()
        else {
            unreachable!();
        };
        let source = Shape::MultiPolygon(
            MultiPolygon::try_new(CoordinateAxes::XY, vec![
                MultiMember::Value(bounded),
                MultiMember::Empty,
                MultiMember::Value(Polygon::full()),
            ])
            .unwrap(),
        );
        let mut budget = ExpansionBudget::new("triangulate", "method");
        let faces = source
            .full_surface_triangles_in_domain_budgeted(
                TopologyDomain::Spherical(GeographicFrame::crs84()),
                &mut budget,
            )
            .unwrap()
            .unwrap();
        assert_eq!(faces.len(), 8);
        assert_eq!(budget.used(), 32);
    }

    #[test]
    fn octant_seed_preserves_both_geographic_edge_models() {
        let sphere = Geodesic::new(1.0, 0.0);
        let surface = 4.0 * std::f64::consts::PI;
        let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.0).unwrap();
        let reversed = GeographicFrame::try_new_with_orientation(
            grad,
            grad,
            0.25,
            GeographicAxisOrientation::from_axis_directions(false, false),
        )
        .unwrap();
        for frame in [GeographicFrame::crs84(), reversed] {
            let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
            for domain in [
                TopologyDomain::Chart(frame),
                TopologyDomain::Spherical(frame),
            ] {
                let mesh = FullSurfaceMesh::octahedron(domain).unwrap();
                let angle = mesh.minimum_angle(&metric).unwrap().unwrap();
                approx::assert_abs_diff_eq!(angle, std::f64::consts::FRAC_PI_2, epsilon = 1.0e-12);
                let area = mesh.maximum_area(&metric).unwrap().unwrap();
                approx::assert_abs_diff_eq!(area, std::f64::consts::FRAC_PI_2, epsilon = 1.0e-12);
                assert!(mesh.subdivided(31).unwrap().is_none());
                let refined = mesh.subdivided(32).unwrap().unwrap();
                let refined_angle = refined.minimum_angle(&metric).unwrap().unwrap();
                assert!(refined_angle > 0.0 && refined_angle <= angle);
                let refined_area = refined.maximum_area(&metric).unwrap().unwrap();
                assert!(refined_area > 0.0 && refined_area < area);
                let mut incidence = std::collections::BTreeMap::new();
                for &[a, b, c] in &refined.faces {
                    for (start, end) in [(a, b), (b, c), (c, a)] {
                        let count = incidence
                            .entry((start.min(end), start.max(end)))
                            .or_insert(0_usize);
                        *count = count.wrapping_add(1);
                    }
                }
                assert!(incidence.values().all(|&count| count == 2));
                for (mesh, count) in [(&mesh, 8), (&refined, 32)] {
                    let faces = mesh.polygons().unwrap();
                    assert_eq!(faces.len(), count);
                    let mut total = 0.0;
                    for face in faces {
                        let Shape::Polygon(polygon) = face else {
                            panic!("a Full mesh face is a polygon");
                        };
                        assert_eq!(polygon.ring_interior(0), Some(SurfaceSide::Left));
                        let area = match domain {
                            TopologyDomain::Chart(_) => geographic_polygon_area(
                                &metric,
                                &polygon,
                                frame,
                                GeographicAreaCurve::Chart,
                            )
                            .unwrap(),
                            TopologyDomain::Spherical(_) => {
                                let ring = polygon.shell().unwrap();
                                let receipt =
                                    normal_ring_signed_area(&metric, ring, frame, &mut Unmetered)
                                        .unwrap();
                                ExactRational::from_dyadic(receipt.signed)
                                    .round()
                                    .unwrap()
                                    .rem_euclid(surface)
                            },
                            TopologyDomain::Cartesian => unreachable!("geographic test domains"),
                        };
                        assert!(area > 0.0);
                        if count == 8 {
                            approx::assert_relative_eq!(
                                area,
                                std::f64::consts::FRAC_PI_2,
                                max_relative = 1e-13
                            );
                        }
                        total += area;
                    }
                    approx::assert_relative_eq!(total, surface, max_relative = 1e-13);
                }
            }
        }
    }
}
