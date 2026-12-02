//! Spherical Voronoi incidence derived from the shared supporting-site mesh.
//!
//! The complete supporting complex, including its non-solid faces, supplies
//! Voronoi events. Coplanar supporting faces form one event; their triangulation
//! diagonals do not become Voronoi edges. Geometry publication and clipping
//! remain consumers of this incidence.

use super::spherical_sites::SphericalSiteMesh;
use crate::collections::UnionFind;
use crate::crs::SphereRadius;
use crate::error::{ErrorKind, Result};
use crate::geographic::{GeodeticPole, GeographicFrame, stereographic_source_coordinates};
use crate::geometry::{
    ExactDyadic, Point, Shape, SphericalDiagram, SphericalDiagramPiece, TopologyDomain, round_ratio,
};
use crate::work::Unmetered;

/// A diagram's source-conditioned site incidence before shared publication.
pub(crate) enum SphericalVoronoiIncidence {
    /// There are no distinct geographic sites.
    Empty,
    /// One site owns the complete surface.
    Single(SphericalSiteMesh),
    /// Two sites share one complete great-circle bisector.
    Pair {
        /// Shared canonical sites and their first source ordinals.
        mesh: SphericalSiteMesh,
        /// Native frame used by this source-conditioned normal.
        frame: GeographicFrame,
        /// Pole-minus-other bisector normal in the first site's local basis.
        normal: [ExactDyadic; 3],
    },
    /// Event graph dual to all supporting faces, not just solid mesh faces.
    Complex {
        /// Shared canonical sites and supporting face/halfedge identities.
        mesh: SphericalSiteMesh,
        /// One source-conditioned outward center per coplanar event fan.
        events: Vec<Point>,
        /// One edge for each non-cocircular paired supporting side.
        edges: Vec<SphericalVoronoiEdge>,
    },
}

/// One oriented dual edge and the incident sites on its left and right.
///
/// Antipodal endpoints identify a semicircle only together with the supporting
/// incidence; consumers must retain that incidence when constructing its arc.
pub(crate) struct SphericalVoronoiEdge {
    /// Distinct event IDs in traversal order.
    pub(crate) events: [usize; 2],
    /// Site IDs on the left and right of that directed dual edge.
    pub(crate) sites: [usize; 2],
    /// Interior direction encoded before near-opposite events lose their bisector.
    waypoint: Option<Waypoint>,
}

/// A required branch or a dispensable improvement to an already directed arc.
#[derive(Clone, Copy)]
enum Waypoint {
    /// Opposite endpoints alone do not determine a side.
    Semicircle(Point),
    /// Numerical conditioning for a dual arc with a determined branch.
    Conditioning(Point),
}

/// One attempted encoding of the labelled dual before arrangement admission.
#[derive(Default)]
struct EncodedDual {
    vertices: Vec<Point>,
    pieces: Vec<SphericalDiagramPiece>,
    sites: Vec<Point>,
    /// This encoding contains an optional improvement and can be retried without it.
    conditioned: bool,
}

impl EncodedDual {
    /// Consume temporary coordinate staging at the arrangement boundary.
    fn admit(
        self,
        clip: Option<&Shape>,
        domain: TopologyDomain,
    ) -> Result<Option<SphericalDiagram>> {
        SphericalDiagram::build(&self.vertices, &self.pieces, &self.sites, clip, domain)
    }
}

/// Accuracy target for realizing the spherical dual, in unit-sphere radians.
#[derive(Clone, Copy)]
pub(crate) struct ArcTarget(f64);

impl ArcTarget {
    /// Resolve metres against the selected radius; zero uses the numerical floor.
    pub(crate) fn new(tolerance: Option<crate::NonNegative>, radius: SphereRadius) -> Self {
        const AUTOMATIC_METRES: f64 = 0.1;
        Self(tolerance.map_or(AUTOMATIC_METRES, crate::NonNegative::get) / radius.get())
    }

    /// Detect amplification of endpoint encoding noise across a long arc.
    fn needs_waypoint(self, [ax, ay, az]: [f64; 3], [bx, by, bz]: [f64; 3]) -> bool {
        // This is a refinement trigger, not a certified error bound. Each
        // endpoint is rounded through a local frame and two native angles.
        // Their error at mid-arc scales as 1 / cos(span / 2), which is
        // 2 / |a+b| for unit directions. Do not use acos near opposition.
        const ENCODING_ROUNDOFF: f64 = 16.0 * f64::EPSILON;
        const USEFUL_FLOOR: f64 = 8.0 * ENCODING_ROUNDOFF;
        if ax * bx + ay * by + az * bz >= 0.0 {
            return false;
        }
        let half_sum = ((ax + bx).powi(2) + (ay + by).powi(2) + (az + bz).powi(2)).sqrt() * 0.5;
        let target = self.0.clamp(USEFUL_FLOOR, 1.0);
        half_sum * target < ENCODING_ROUNDOFF
    }
}

fn unit([x, y, z]: [f64; 3]) -> [f64; 3] {
    let length = (x * x + y * y + z * z).sqrt();
    [x / length, y / length, z / length]
}

impl SphericalVoronoiIncidence {
    /// Construct the full-surface dual without reinterpreting source sites.
    ///
    /// `records` have already been admitted in `frame`. Exact geographic
    /// aliases are coalesced by the shared site mesh, which retains each site's
    /// first source ordinal. This stage does not publish or clip geometry.
    pub(crate) fn build(
        frame: GeographicFrame,
        records: &[Point],
        target: ArcTarget,
    ) -> Result<Self> {
        let mesh = SphericalSiteMesh::build(frame, records)?;
        match mesh.sites.len() {
            0 => Ok(Self::Empty),
            1 => Ok(Self::Single(mesh)),
            2 => {
                let pole = mesh.sites.first().expect("two admitted sites").record;
                let other = mesh.sites.get(1).expect("two admitted sites").record;
                let [x, y, w] = stereographic_source_coordinates(frame, pole, other)?;
                Ok(Self::Pair {
                    mesh,
                    frame,
                    normal: [x.neg(), y.neg(), w],
                })
            },
            _ => {
                let mut fans = UnionFind::new(mesh.faces.len());
                for (slot, (&twin, &cocircular)) in
                    mesh.halfedges.iter().zip(&mesh.cocircular).enumerate()
                {
                    if cocircular && slot < twin {
                        let _ = fans.union(slot / 3, twin / 3);
                    }
                }
                let mut roots = vec![None; mesh.faces.len()];
                let mut face_events = Vec::with_capacity(mesh.faces.len());
                let mut events = Vec::new();
                let mut directions = Vec::new();
                for face in 0..mesh.faces.len() {
                    let root = fans.find_with_work(face, &mut Unmetered)?;
                    let event = roots.get_mut(root).expect("fan root belongs to the mesh");
                    let index = if let Some(index) = *event {
                        index
                    } else {
                        let index = events.len();
                        let direction = SphericalSiteMesh::direction_components(
                            &mesh.supporting_direction(face)?,
                        )?;
                        events.push(mesh.encode_direction(direction)?);
                        directions.push(unit(direction));
                        *event = Some(index);
                        index
                    };
                    face_events.push(index);
                }
                let mut edges = Vec::with_capacity(mesh.halfedges.len() / 2);
                for (slot, &twin) in mesh.halfedges.iter().enumerate() {
                    if slot >= twin {
                        continue;
                    }
                    let first = *face_events.get(slot / 3).expect("admitted face");
                    let second = *face_events.get(twin / 3).expect("admitted twin face");
                    if first == second {
                        continue;
                    }
                    let [a, b, c] = *mesh.faces.get(slot / 3).expect("admitted face");
                    let [from, to] = match slot % 3 {
                        0 => [a, b],
                        1 => [b, c],
                        2 => [c, a],
                        _ => unreachable!("a triangular face has three sides"),
                    };
                    let third = match slot % 3 {
                        0 => c,
                        1 => a,
                        2 => b,
                        _ => unreachable!("a triangular face has three sides"),
                    };
                    let waypoint = if events.len() == 2 {
                        Some(Waypoint::Semicircle(semicircle_waypoint(
                            frame, &mesh, from, to, third,
                        )?))
                    } else if target.needs_waypoint(
                        *directions.get(first).expect("first event direction"),
                        *directions.get(second).expect("second event direction"),
                    ) {
                        conditioned_waypoint(&mesh, slot / 3, from, to)
                            .ok()
                            .map(Waypoint::Conditioning)
                    } else {
                        None
                    };
                    edges.push(SphericalVoronoiEdge {
                        events: [first, second],
                        sites: [to, from],
                        waypoint,
                    });
                }
                Ok(Self::Complex {
                    mesh,
                    events,
                    edges,
                })
            },
        }
    }

    /// Canonical site IDs in the order of their first source occurrences.
    pub(crate) fn source_order(&self) -> Vec<usize> {
        let mesh = match self {
            Self::Empty => return Vec::new(),
            Self::Single(mesh) | Self::Pair { mesh, .. } | Self::Complex { mesh, .. } => mesh,
        };
        let mut order = (0..mesh.sites.len()).collect::<Vec<_>>();
        order.sort_unstable_by_key(|&site| {
            mesh.sites
                .get(site)
                .expect("ordered site belongs to the mesh")
                .source_ordinal
        });
        order
    }

    /// Publish the complete dual through the shared spherical arrangement.
    pub(crate) fn publish<M: crate::geometry::ChartMetric>(
        &self,
        clip: Option<&Shape>,
        context: &crate::geometry::SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Shape>> {
        SphericalDiagram::cells(self.admit(clip, context.domain())?, context)
    }

    /// Publish clipped internal interfaces from the same complete dual.
    pub(crate) fn publish_edges<M: crate::geometry::ChartMetric>(
        &self,
        clip: Option<&Shape>,
        context: &crate::geometry::SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        SphericalDiagram::edges(self.admit(clip, context.domain())?, context)
    }

    /// Try the improved representation once. If its geometric admission or
    /// resource accounting fails, retain the ordinary result only if that
    /// representation independently passes the same complete qualification.
    /// This happens before choosing emitted cells or edges. Each encoding has
    /// its own representation limits; a retry discards staging and performs
    /// at most one additional arrangement build, not a new site construction.
    fn admit(
        &self,
        clip: Option<&Shape>,
        domain: TopologyDomain,
    ) -> Result<Option<SphericalDiagram>> {
        let encoding = self.encode(true)?;
        let conditioned = encoding.conditioned;
        match encoding.admit(clip, domain) {
            Err(error)
                if conditioned
                    && matches!(
                        error.kind(),
                        ErrorKind::Geometry(_) | ErrorKind::Resource(_)
                    ) =>
            {
                self.encode(false)?.admit(clip, domain)
            },
            result => result,
        }
    }

    /// Remap sites to source order, adding required and selected optional waypoints.
    fn encode(&self, condition: bool) -> Result<EncodedDual> {
        let order = self.source_order();
        let mesh = match self {
            Self::Empty => return Ok(EncodedDual::default()),
            Self::Single(mesh) | Self::Pair { mesh, .. } | Self::Complex { mesh, .. } => mesh,
        };
        let mut recipients = vec![0; order.len()];
        let mut sites = Vec::with_capacity(order.len());
        for (row, &site) in order.iter().enumerate() {
            *recipients.get_mut(site).expect("ordered canonical site") = row;
            sites.push(mesh.sites.get(site).expect("ordered canonical site").record);
        }
        let recipient = |site: usize| *recipients.get(site).expect("edge's canonical site");
        let mut conditioned = false;
        let (vertices, pieces) = match self {
            Self::Empty => unreachable!("empty diagrams return before site remapping"),
            Self::Single(_) => (Vec::new(), Vec::new()),
            Self::Pair { .. } => {
                let vertices = self
                    .pair_boundary()?
                    .expect("a two-site incidence has a full bisector")
                    .to_vec();
                let pieces = [[0, 1], [1, 2], [2, 3], [3, 0]]
                    .into_iter()
                    .map(|vertices| SphericalDiagramPiece {
                        vertices,
                        recipients: [recipient(0), recipient(1)],
                    })
                    .collect();
                (vertices, pieces)
            },
            Self::Complex { events, edges, .. } => {
                let mut vertices = events.clone();
                let mut pieces = Vec::with_capacity(edges.len().saturating_mul(2));
                for edge in edges {
                    let recipients = edge.sites.map(recipient);
                    let waypoint = match edge.waypoint {
                        Some(Waypoint::Semicircle(point)) => Some(point),
                        Some(Waypoint::Conditioning(point)) if condition => {
                            conditioned = true;
                            Some(point)
                        },
                        Some(Waypoint::Conditioning(_)) | None => None,
                    };
                    if let Some(waypoint) = waypoint {
                        let middle = vertices.len();
                        vertices.push(waypoint);
                        pieces.push(SphericalDiagramPiece {
                            vertices: [edge.events[0], middle],
                            recipients,
                        });
                        pieces.push(SphericalDiagramPiece {
                            vertices: [middle, edge.events[1]],
                            recipients,
                        });
                    } else {
                        pieces.push(SphericalDiagramPiece {
                            vertices: edge.events,
                            recipients,
                        });
                    }
                }
                (vertices, pieces)
            },
        };
        Ok(EncodedDual {
            vertices,
            pieces,
            sites,
            conditioned,
        })
    }

    /// Four ordered quadrants of the complete two-site bisector, if present.
    ///
    /// The first canonical site's hemisphere lies on the left. These candidate
    /// coordinates still require the shared publication's incidence checks.
    pub(crate) fn pair_boundary(&self) -> Result<Option<[Point; 4]>> {
        let Self::Pair {
            mesh,
            frame,
            normal,
        } = self
        else {
            return Ok(None);
        };
        let pole = mesh.sites.first().expect("two admitted sites").record;
        let [x, y, z] = normal;
        let axis = if x.cmp_magnitude(y).is_le() && x.cmp_magnitude(z).is_le() {
            [ExactDyadic::one(), ExactDyadic::zero(), ExactDyadic::zero()]
        } else if y.cmp_magnitude(z).is_le() {
            [ExactDyadic::zero(), ExactDyadic::one(), ExactDyadic::zero()]
        } else {
            [ExactDyadic::zero(), ExactDyadic::zero(), ExactDyadic::one()]
        };
        let first = ExactDyadic::cross3(normal, &axis)?;
        let second = ExactDyadic::cross3(normal, &first)?;
        let reverse =
            |[a, b, c]: &[ExactDyadic; 3]| [a.clone().neg(), b.clone().neg(), c.clone().neg()];
        Ok(Some([
            local_direction_point(*frame, pole, &first)?,
            local_direction_point(*frame, pole, &second)?,
            local_direction_point(*frame, pole, &reverse(&first))?,
            local_direction_point(*frame, pole, &reverse(&second))?,
        ]))
    }
}

impl Shape {
    /// Construct and publish spherical Voronoi cells in first-source order.
    ///
    /// `clip` is an admitted spherical polygonal restriction. The shared
    /// publication owner qualifies the complete dual before applying it.
    pub(crate) fn spherical_voronoi_cells<M: crate::geometry::ChartMetric>(
        &self,
        target: ArcTarget,
        clip: Option<&Self>,
        context: &crate::geometry::SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Self>> {
        self.spherical_voronoi_incidence(target, context)?
            .publish(clip, context)
    }

    /// Construct and publish clipped internal spherical Voronoi interfaces.
    pub(crate) fn spherical_voronoi_edges<M: crate::geometry::ChartMetric>(
        &self,
        target: ArcTarget,
        clip: Option<&Self>,
        context: &crate::geometry::SourceArcContext<'_, '_, M>,
    ) -> Result<Self> {
        self.spherical_voronoi_incidence(target, context)?
            .publish_edges(clip, context)
    }

    fn spherical_voronoi_incidence<M: crate::geometry::ChartMetric>(
        &self,
        target: ArcTarget,
        context: &crate::geometry::SourceArcContext<'_, '_, M>,
    ) -> Result<SphericalVoronoiIncidence> {
        let crate::geometry::TopologyDomain::Spherical(frame) = context.domain() else {
            return Err(crate::geometry::GeometryErrorKind::voronoi(
                "spherical Voronoi construction requires a spherical Space",
            ));
        };
        crate::crs::ensure_geographic_domain_in_frame(frame, self)?;
        let mut records = Vec::new();
        self.try_for_each_point(|point| -> Result<()> {
            records.push(point);
            Ok(())
        })?;
        SphericalVoronoiIncidence::build(frame, &records, target)
    }
}

/// A correctly directed quarter turn for a non-antipodal dual edge exceeding
/// 90° of angular span. Its supporting directions have not been encoded as
/// coordinate records. Failure to represent this optional improvement leaves
/// the ordinary endpoint encoding available for full qualification.
fn conditioned_waypoint(
    mesh: &SphericalSiteMesh,
    face: usize,
    from: usize,
    to: usize,
) -> Result<Point> {
    let start = mesh.supporting_direction(face)?;
    // Looking along the outward radius, the left site lies towards `to`.
    let bisector = mesh.site_difference(to, from)?;
    let waypoint = ExactDyadic::cross3(&bisector, &start)?;
    mesh.encode_direction(SphericalSiteMesh::direction_components(&waypoint)?)
}

/// Choose the source-conditioned semicircle between two opposite events.
///
/// Exact source-conditioned bisector normals select the midpoint on the side
/// nearest the edge's two sites. The resulting coordinate remains subject to
/// shared diagram publication's incidence checks.
fn semicircle_waypoint(
    frame: GeographicFrame,
    mesh: &SphericalSiteMesh,
    from: usize,
    to: usize,
    third: usize,
) -> Result<Point> {
    let site = |index: usize| mesh.sites.get(index).expect("supporting site").record;
    let pole = site(from);
    let bisector = |other| {
        let [x, y, w] = stereographic_source_coordinates(frame, pole, other)?;
        Ok::<_, crate::error::Error>([x.neg(), y.neg(), w])
    };
    let normal = bisector(site(to))?;
    let other = bisector(site(third))?;
    let midpoint = ExactDyadic::cross3(&ExactDyadic::cross3(&normal, &other)?, &normal)?;
    local_direction_point(frame, pole, &midpoint)
}

/// Publish a candidate direction in the local east/north/outward basis.
fn local_direction_point(
    frame: GeographicFrame,
    pole: Point,
    direction: &[ExactDyadic; 3],
) -> Result<Point> {
    let (longitude, latitude) = frame
        .to_geodesic_xy(pole.x, pole.y)
        .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
    let (sin_lon, cos_lon) = longitude.to_radians().sin_cos();
    let (sin_lat, cos_lat) = if GeodeticPole::at_degrees(latitude).is_some() {
        (latitude.signum(), 0.0)
    } else {
        latitude.to_radians().sin_cos()
    };
    let east = [-sin_lon, cos_lon, 0.0];
    let north = [-sin_lat * cos_lon, -sin_lat * sin_lon, cos_lat];
    let outward = [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat];
    let scale = direction
        .iter()
        .map(|component| component.clone().abs())
        .max_by(ExactDyadic::cmp)
        .expect("three midpoint components");
    let mut local = [0.0; 3];
    for (output, component) in local.iter_mut().zip(direction) {
        *output = round_ratio(component, &scale)?;
    }
    let [x, y, z] = local;
    let [east_x, east_y, east_z] = east;
    let [north_x, north_y, north_z] = north;
    let [out_x, out_y, out_z] = outward;
    let world = [
        x * east_x + y * north_x + z * out_x,
        x * east_y + y * north_y + z * out_y,
        x * east_z + y * north_z + z * out_z,
    ];
    let [x, y, z] = world;
    frame
        .point_from_geodesic(Point::new_raw_xy(
            y.atan2(x).to_degrees(),
            z.atan2(x.hypot(y)).to_degrees(),
        ))
        .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn published_cells_follow_first_source_order() {
        let frame = GeographicFrame::crs84();
        let source = Shape::narrow_points(crate::geometry::CoordinateAxes::XY, vec![
            Point::new_raw_xy(90.0, 0.0),
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(450.0, 0.0),
        ])
        .unwrap();
        let context: crate::geometry::SourceArcContext<'_, '_> =
            crate::geometry::SourceArcContext::new(
                crate::geometry::TopologyDomain::Spherical(frame),
                None,
            );
        let cells = source
            .spherical_voronoi_cells(ArcTarget(0.0), None, &context)
            .unwrap();
        assert_eq!(cells.len(), 2);
        for (cell, site) in cells
            .iter()
            .zip([Point::new_raw_xy(90.0, 0.0), Point::new_raw_xy(0.0, 0.0)])
        {
            assert!(
                !crate::geometry::spherical_relate(cell, &Shape::Point(site), frame)
                    .unwrap()
                    .is_disjoint()
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn published_pair_edges_lie_on_the_site_bisector() {
        let frame = GeographicFrame::crs84();
        let context: crate::geometry::SourceArcContext<'_, '_> =
            crate::geometry::SourceArcContext::new(
                crate::geometry::TopologyDomain::Spherical(frame),
                None,
            );
        let source = Shape::narrow_points(crate::geometry::CoordinateAxes::XY, vec![
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(90.0, 0.0),
        ])
        .unwrap();
        let edges = source
            .spherical_voronoi_edges(ArcTarget(0.0), None, &context)
            .unwrap();
        assert!(!edges.is_empty());
        edges
            .try_for_each_point(|point| -> Result<()> {
                let longitude = point.x.to_radians();
                let latitude = point.y.to_radians();
                let (sin_lon, cos_lon) = longitude.sin_cos();
                assert!((latitude.cos() * (cos_lon - sin_lon)).abs() < 1e-12);
                Ok(())
            })
            .unwrap();

        let single = Shape::Point(Point::new_raw_xy(0.0, 0.0));
        assert!(
            single
                .spherical_voronoi_edges(ArcTarget(0.0), None, &context)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn unpublishable_conditioning_retains_the_unmodified_dual() {
        let frame = GeographicFrame::crs84();
        let domain = TopologyDomain::Spherical(frame);
        let context: crate::geometry::SourceArcContext<'_, '_> =
            crate::geometry::SourceArcContext::new(domain, None);
        let records = [(-60.0, 0.0), (60.0, 0.0), (0.0, 70.0), (180.0, -25.0)]
            .map(|(x, y)| Point::new_raw_xy(x, y));
        let mut dual = SphericalVoronoiIncidence::build(frame, &records, ArcTarget(1.0)).unwrap();
        let cells = dual.publish(None, &context).unwrap();
        let interfaces = dual.publish_edges(None, &context).unwrap();
        let SphericalVoronoiIncidence::Complex { events, edges, .. } = &mut dual else {
            panic!("four non-coplanar sites have a supporting complex");
        };
        let edge = edges.first_mut().unwrap();
        assert!(edge.waypoint.is_none());
        // Model loss of an optional waypoint by rounding it onto its event.
        edge.waypoint = Some(Waypoint::Conditioning(events[edge.events[0]]));
        let encoding = dual.encode(true).unwrap();
        assert!(encoding.conditioned);
        assert!(encoding.admit(None, domain).is_err());
        assert_eq!(dual.publish(None, &context).unwrap(), cells);
        assert_eq!(dual.publish_edges(None, &context).unwrap(), interfaces);
    }

    #[test]
    fn aliases_keep_one_first_source_site() {
        let frame = GeographicFrame::crs84();
        let records = [
            Point::new_raw_axes(
                0.0,
                0.0,
                crate::geometry::ZOrdinate(Some(7.0)),
                crate::geometry::MOrdinate(Some(11.0)),
            ),
            Point::new_raw_axes(
                360.0,
                0.0,
                crate::geometry::ZOrdinate(Some(8.0)),
                crate::geometry::MOrdinate(Some(12.0)),
            ),
        ];
        let SphericalVoronoiIncidence::Single(mesh) =
            SphericalVoronoiIncidence::build(frame, &records, ArcTarget(0.0)).unwrap()
        else {
            panic!("longitude aliases represent one site");
        };
        let site = mesh.sites.first().unwrap();
        assert_eq!(site.source_ordinal, 0);
        assert_eq!(site.record.z(), Some(7.0));
        assert_eq!(site.record.m(), Some(11.0));
    }

    #[test]
    fn presentation_uses_first_source_order_not_canonical_site_order() {
        let frame = GeographicFrame::crs84();
        let records = [
            Point::new_raw_xy(90.0, 0.0),
            Point::new_raw_xy(-90.0, 0.0),
            Point::new_raw_xy(0.0, 20.0),
        ];
        let diagram = SphericalVoronoiIncidence::build(frame, &records, ArcTarget(0.0)).unwrap();
        let order = diagram.source_order();
        let SphericalVoronoiIncidence::Complex { mesh, .. } = &diagram else {
            panic!("three distinct sites require a supporting complex");
        };
        let ordinals = order
            .into_iter()
            .map(|site| mesh.sites[site].source_ordinal)
            .collect::<Vec<_>>();
        assert_eq!(ordinals, [0, 1, 2]);
    }

    #[test]
    fn adjacent_source_sites_keep_a_nonzero_pair_bisector() {
        let frame = GeographicFrame::crs84();
        let records = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(f64::from_bits(1), 0.0),
        ];
        let diagram = SphericalVoronoiIncidence::build(frame, &records, ArcTarget(0.0)).unwrap();
        let boundary = diagram.pair_boundary().unwrap().unwrap();
        let SphericalVoronoiIncidence::Pair { normal, .. } = &diagram else {
            panic!("distinct source sites require a two-cell diagram");
        };
        assert!(!normal.first().unwrap().is_zero());
        for (&start, &end) in boundary.iter().zip(boundary.iter().cycle().skip(1)) {
            assert!(
                crate::geographic::NormalArc::from_admitted(frame, &[start, end])
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[test]
    fn two_site_boundary_keeps_the_first_site_on_the_left() {
        let frame = GeographicFrame::crs84();
        let records = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 0.0)];
        let diagram = SphericalVoronoiIncidence::build(frame, &records, ArcTarget(0.0)).unwrap();
        let boundary = diagram.pair_boundary().unwrap().unwrap();
        let SphericalVoronoiIncidence::Pair { mesh, .. } = &diagram else {
            panic!("two distinct sites require a bisector");
        };
        let first = mesh.sites.first().unwrap().record;
        let ray = |point: Point| {
            let (sin_lon, cos_lon) = point.x.to_radians().sin_cos();
            let (sin_lat, cos_lat) = point.y.to_radians().sin_cos();
            [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat]
        };
        let first = ray(first);
        for (&start, &end) in boundary.iter().zip(boundary.iter().cycle().skip(1)) {
            let [ax, ay, az] = ray(start);
            let [bx, by, bz] = ray(end);
            let normal = [ay * bz - az * by, az * bx - ax * bz, ax * by - ay * bx];
            assert!(
                normal
                    .into_iter()
                    .zip(first)
                    .map(|(a, b)| a * b)
                    .sum::<f64>()
                    > 0.0
            );
        }
    }

    #[test]
    fn cocircular_fan_diagonals_do_not_create_dual_edges() {
        let frame = GeographicFrame::crs84();
        let records = [
            Point::new_raw_xy(0.0, 30.0),
            Point::new_raw_xy(90.0, 30.0),
            Point::new_raw_xy(180.0, 30.0),
            Point::new_raw_xy(-90.0, 30.0),
        ];
        let diagram = SphericalVoronoiIncidence::build(frame, &records, ArcTarget(0.0)).unwrap();
        let SphericalVoronoiIncidence::Complex {
            mesh,
            events,
            edges,
        } = diagram
        else {
            panic!("four sites require a supporting complex");
        };
        assert_eq!(mesh.sites.len(), 4);
        assert_eq!(events.len(), 2);
        assert_eq!(edges.len(), 4);
        assert!(edges.iter().all(|edge| {
            let [first, second] = edge.events;
            first != second
        }));
        for site in 0..mesh.sites.len() {
            assert_eq!(
                edges
                    .iter()
                    .filter(|edge| edge.sites.contains(&site))
                    .count(),
                2
            );
        }
    }

    #[test]
    fn three_sites_keep_three_edges_between_antipodal_events() {
        let frame = GeographicFrame::crs84();
        let records = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(90.0, 0.0),
            Point::new_raw_xy(180.0, 0.0),
        ];
        let diagram = SphericalVoronoiIncidence::build(frame, &records, ArcTarget(0.0)).unwrap();
        let SphericalVoronoiIncidence::Complex {
            mesh,
            events,
            edges,
        } = diagram
        else {
            panic!("three great-circle sites still have a full diagram");
        };
        assert_eq!(events.len(), 2);
        assert_eq!(edges.len(), 3);
        for edge in edges {
            let Some(Waypoint::Semicircle(waypoint)) = edge.waypoint else {
                panic!("opposite events need a semicircle");
            };
            let (sin_lon, cos_lon) = waypoint.x.to_radians().sin_cos();
            let (sin_lat, cos_lat) = waypoint.y.to_radians().sin_cos();
            let ray = [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat];
            let dot_site = |site: Point| {
                let (sin_lon, cos_lon) = site.x.to_radians().sin_cos();
                let (sin_lat, cos_lat) = site.y.to_radians().sin_cos();
                ray.into_iter()
                    .zip([cos_lat * cos_lon, cos_lat * sin_lon, sin_lat])
                    .map(|(a, b)| a * b)
                    .sum::<f64>()
            };
            let [left, right] = edge.sites.map(|site| dot_site(mesh.sites[site].record));
            approx::assert_abs_diff_eq!(left, right, epsilon = 1e-12);
            assert!(
                mesh.sites
                    .iter()
                    .all(|site| dot_site(site.record) <= left + 1e-12)
            );
        }
    }

    #[test]
    fn directed_dual_edges_name_their_left_and_right_sites() {
        let frame = GeographicFrame::crs84();
        let records = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(90.0, 10.0),
            Point::new_raw_xy(-80.0, -20.0),
            Point::new_raw_xy(170.0, 45.0),
        ];
        let SphericalVoronoiIncidence::Complex {
            mesh,
            events,
            edges,
        } = SphericalVoronoiIncidence::build(frame, &records, ArcTarget(0.0)).unwrap()
        else {
            panic!("four sites require a supporting complex");
        };
        let ray = |point: Point| {
            let (sin_lon, cos_lon) = point.x.to_radians().sin_cos();
            let (sin_lat, cos_lat) = point.y.to_radians().sin_cos();
            [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat]
        };
        for edge in edges {
            let [[ax, ay, az], [bx, by, bz]] = edge.events.map(|event| ray(events[event]));
            let normal = [ay * bz - az * by, az * bx - ax * bz, ax * by - ay * bx];
            let [left, right] = edge.sites.map(|site| ray(mesh.sites[site].record));
            let signed =
                |point: [f64; 3]| normal.iter().zip(point).map(|(a, b)| a * b).sum::<f64>();
            assert!(signed(left) > 0.0);
            assert!(signed(right) < 0.0);
        }
    }
}
