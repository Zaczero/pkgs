//! Small, strictly convex selected shells. In a common open hemisphere, minor
//! arcs project to straight segments. Intersect their supporting half-spaces
//! using original angular directions; no rounded intersection becomes an edge.

use super::decomposition::AXES;
use super::direct::{MeridianWedge, admit_point};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::cube_basis::{CubeBasis, SignedAxis};
use crate::geographic::spherical_angles::predicates::{
    Direction, OriginalDirection, Predicates, bounded_direction_enclosure, cross_filter,
    crs84_direction_enclosure, dot_filter,
};
use crate::geometry::interval::Interval;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::types::{PolygonRegion, SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeqBuilder, CoordinateAxes, GeometryKind, Loc, Point, Polygon, Ring, Shape,
};
use crate::work::Unmetered;

const MAX_CORNERS: usize = 16;

struct Vertex {
    xy: Point,
    ray: OriginalDirection,
}

/// The selected interior is on the left of every edge, not its complement.
/// The vertex limit bounds the quadratic convexity proof, not accepted inputs.
pub(super) struct ConvexShell {
    vertices: Vec<Vertex>,
    planes: Vec<[Interval; 3]>,
    wedge: MeridianWedge,
    predicates: Predicates,
}

impl crate::HeapSize for ConvexShell {
    fn heap_bytes(&self) -> usize {
        self.vertices
            .capacity()
            .saturating_mul(size_of::<Vertex>())
            .saturating_add(
                self.planes
                    .capacity()
                    .saturating_mul(size_of::<[Interval; 3]>()),
            )
            .saturating_add(
                self.vertices
                    .iter()
                    .map(|v| v.ray.heap_bytes())
                    .fold(0, usize::saturating_add),
            )
            .saturating_add(self.predicates.heap_bytes())
    }
}

#[derive(Clone, Copy)]
struct Edge<'a> {
    a: &'a Vertex,
    b: &'a Vertex,
}

impl<'a> Edge<'a> {
    const fn rays(self) -> [&'a OriginalDirection; 2] {
        [&self.a.ray, &self.b.ray]
    }
}

/// Every nonincident vertex must be strictly on the occupied side. In an open
/// hemisphere this excludes repeats, stars, retraces and opposite (large) sides.
fn inward_planes<T>(
    vertices: &[T],
    ray: impl Fn(&T) -> [Interval; 3] + Copy,
) -> impl Iterator<Item = Option<[Interval; 3]>> {
    vertices
        .iter()
        .zip(vertices.iter().cycle().skip(1))
        .enumerate()
        .map(move |(i, (a, b))| {
            let normal = cross_filter(ray(a), ray(b));
            vertices
                .iter()
                .cycle()
                .skip(i.wrapping_add(2))
                .take(vertices.len().wrapping_sub(2))
                .all(|v| dot_filter(normal, ray(v)).lower() > 0.0)
                .then_some(normal)
        })
}

impl ConvexShell {
    pub(super) fn prepare(shape: &Shape, frame: GeographicFrame) -> Result<Option<Self>> {
        let Shape::Polygon(polygon) = shape else {
            return Ok(None);
        };
        let PolygonRegion::Surface { shell, holes } = &polygon.region else {
            return Ok(None);
        };
        let coords = shell.ring.coords();
        if !holes.is_empty()
            || !(Ring::MIN_VERTICES_CLOSED..=MAX_CORNERS + 1).contains(&coords.len())
        {
            return Ok(None);
        }
        let Some(wedge) = MeridianWedge::from_shape(frame, shape) else {
            return Ok(None);
        };
        let predicates = Predicates::new()?;
        let mut vertices = coords
            .points()
            .take(coords.len().wrapping_sub(1))
            .map(|xy| {
                Ok(Vertex {
                    xy,
                    ray: predicates.original(frame, xy)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if shell.interior == SurfaceSide::Right {
            vertices.reverse();
        }
        let Some(planes) = inward_planes(&vertices, |v| v.ray.enclosure()).collect() else {
            return Ok(None);
        };
        Ok(Some(Self {
            vertices,
            planes,
            wedge,
            predicates,
        }))
    }

    fn edges(&self) -> impl Iterator<Item = Edge<'_>> {
        self.vertices
            .iter()
            .zip(self.vertices.iter().cycle().skip(1))
            .map(|(a, b)| Edge { a, b })
    }

    pub(super) fn location(&self, point: Point) -> Result<Loc> {
        let frame = GeographicFrame::crs84();
        if self.wedge.outside(point) {
            return Ok(Loc::Exterior);
        }
        let mut query = None;
        let enclosure = if point.x.abs() <= 180.0 && point.y.abs() <= 90.0 {
            bounded_direction_enclosure::<2>(point, &mut Unmetered)?
        } else {
            admit_point(frame, point)?;
            query
                .insert(self.predicates.original(frame, point)?)
                .enclosure()
        };
        let mut loc = Loc::Interior;
        for (&plane, edge) in self.planes.iter().zip(self.edges()) {
            let side = dot_filter(plane, enclosure);
            if side.upper() < 0.0 {
                return Ok(Loc::Exterior);
            }
            if side.lower() <= 0.0 {
                let ray = if let Some(q) = &query {
                    q
                } else {
                    query.insert(self.predicates.original(frame, point)?)
                };
                match self.predicates.orientation(
                    Direction::Original(&edge.a.ray),
                    Direction::Original(&edge.b.ray),
                    Direction::Original(ray),
                )? {
                    ExactSign::Negative => return Ok(Loc::Exterior),
                    ExactSign::Zero => loc = Loc::Boundary,
                    ExactSign::Positive => {},
                }
            }
        }
        Ok(loc)
    }
}

#[derive(Clone, Copy)]
struct Corner<'a> {
    ray: Direction<'a>,
    authored: Option<Point>,
    /// Original carrier arriving at this corner in the clipped walk.
    incoming: Edge<'a>,
}

/// Intersect the two *supporting great circles*, not necessarily their finite
/// edges. The transition between opposite half-space signs is on the current
/// segment and hence in the common positive-depth chart. Depth chooses between
/// the antipodes. Adjacent clip planes meet at their shared authored vertex.
fn cut<'a>(
    segment: Edge<'a>,
    wall: Edge<'a>,
    depth: SignedAxis,
    incoming: Edge<'a>,
) -> Option<Corner<'a>> {
    for a in [segment.a, segment.b] {
        for b in [wall.a, wall.b] {
            if std::ptr::eq(a, b) {
                return Some(Corner {
                    ray: Direction::Original(&a.ray),
                    authored: Some(a.xy),
                    incoming,
                });
            }
        }
    }
    let supports = [segment.rays(), wall.rays()];
    let candidate = Direction::Crossing {
        supports,
        negative: false,
    };
    let w = *depth.select(&candidate.enclosure());
    if w.contains_zero() {
        return None;
    }
    Some(Corner {
        ray: Direction::Crossing {
            supports,
            negative: (w.upper() < 0.0) != depth.is_negative(),
        },
        authored: None,
        incoming,
    })
}

/// Strict crossings and separated inputs only. Any uncertain sign or exact
/// incidence delegates the whole operation before publishing a vertex.
pub(super) fn intersection(
    left: &Shape,
    right: &Shape,
    frame: GeographicFrame,
) -> Result<Option<Shape>> {
    let Some(a) = ConvexShell::prepare(left, frame)? else {
        return Ok(None);
    };
    let Some(b) = ConvexShell::prepare(right, frame)? else {
        return Ok(None);
    };
    // One chart for every intermediate clipped polygon (not necessarily one
    // cube face). Homogeneous depth remains positive along each minor segment.
    let Some(depth) = AXES.map(CubeBasis::depth).into_iter().find(|depth| {
        a.vertices.iter().chain(&b.vertices).all(|v| {
            let w = *depth.select(&v.ray.enclosure());
            if depth.is_negative() {
                w.upper() < 0.0
            } else {
                w.lower() > 0.0
            }
        })
    }) else {
        return Ok(None);
    };
    let mut current: Vec<_> = a
        .edges()
        .map(|edge| Corner {
            ray: Direction::Original(&edge.b.ray),
            authored: Some(edge.b.xy),
            incoming: edge,
        })
        .collect();
    let mut next = Vec::with_capacity(a.vertices.len().saturating_add(b.vertices.len()));
    for (wall, &plane) in b.edges().zip(&b.planes) {
        let side = |corner: &Corner<'_>| {
            let side = dot_filter(plane, corner.ray.enclosure());
            if side.lower() > 0.0 {
                Some(true)
            } else if side.upper() < 0.0 {
                Some(false)
            } else {
                None
            }
        };
        let Some(mut inside) = current.last().and_then(side) else {
            return Ok(None);
        };
        for &v in &current {
            let Some(end_inside) = side(&v) else {
                return Ok(None);
            };
            if inside != end_inside {
                let incoming = if inside { v.incoming } else { wall };
                let Some(at) = cut(v.incoming, wall, depth, incoming) else {
                    return Ok(None);
                };
                next.push(at);
            }
            if end_inside {
                next.push(v);
            }
            inside = end_inside;
        }
        if next.is_empty() {
            return Ok(Some(Shape::typed_empty(
                GeometryKind::Polygon,
                CoordinateAxes::XY,
            )));
        }
        std::mem::swap(&mut current, &mut next);
        next.clear();
    }
    let mut builder =
        CoordSeqBuilder::with_capacity(CoordinateAxes::XY, current.len().wrapping_add(1));
    let generated = current.iter().any(|v| v.authored.is_none());
    let mut published = Vec::with_capacity(if generated { current.len() } else { 0 });
    let mut first = None;
    for vertex in current {
        let p = match vertex.authored {
            Some(p) => p,
            None => frame
                .point_from_spherical_direction(a.predicates.approximate_direction(vertex.ray)?)?,
        };
        let p = frame
            .canonical_computed_point(p)
            .map_err(|e| crate::geometry::GeometryErrorKind::message(e.to_string()))?;
        if generated {
            // Angular publication can identify two distinct nearby events.
            // Re-admit the published loop, not the pre-rounding event directions.
            published.push(crs84_direction_enclosure(p, &mut Unmetered)?);
        }
        first.get_or_insert(p);
        builder.push(p);
    }
    if generated && inward_planes(&published, |&ray| ray).any(|plane| plane.is_none()) {
        return Ok(None);
    }
    builder.push(first.expect("nonempty convex intersection"));
    let shell = SurfaceRing::new(Ring::try_from_closed(builder.finish()?)?, SurfaceSide::Left);
    Ok(Some(Shape::Polygon(Polygon::surface(shell, Vec::new()))))
}
