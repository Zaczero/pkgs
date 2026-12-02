//! PostGIS geography ring admission from a polygon-owned exterior reference.
//!
//! One reference is derived from each source polygon boundary envelope and
//! selects both its shell and holes. Admission preserves the complete stored
//! coordinate records and rejects references that cannot distinguish the
//! selected side of every boundary.

use std::collections::BTreeMap;

use crate::error::Result;
use crate::geographic::{GeographicFrame, NormalArc};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    Coordinates as _, ExactRational, GeometryErrorKind, Point, Polygon, Ring, Shape, ShapeOwnerKey,
};

/// Select PostGIS geography's ring sides using one exterior reference per
/// polygon component.
pub(crate) fn admit_postgis_geography_shape(
    shape: &Shape,
    frame: GeographicFrame,
) -> Result<Shape> {
    PostgisGeographyAdmission {
        frame,
        collections: BTreeMap::new(),
    }
    .admit(shape)
}

/// Encode an already selected PostGIS-geography value when some existing
/// boundary ordering and role assignment preserves its filled region.
pub(crate) fn postgis_geography_writer_shape(
    shape: &Shape,
    frame: GeographicFrame,
) -> Result<Shape> {
    fn visit(
        shape: &Shape,
        frame: GeographicFrame,
        collections: &mut BTreeMap<ShapeOwnerKey, Shape>,
    ) -> Result<Shape> {
        match shape {
            Shape::Polygon(polygon) => Ok(Shape::Polygon(postgis_writer_polygon(polygon, frame)?)),
            Shape::MultiPolygon(polygons) => Ok(Shape::MultiPolygon(
                polygons.with_values(
                    polygons
                        .iter()
                        .map(|polygon| postgis_writer_polygon(polygon, frame))
                        .collect::<Result<Vec<_>>>()?,
                ),
            )),
            Shape::GeometryCollection(collection) => {
                let owner = collection
                    .members_are_shared()
                    .then(|| ShapeOwnerKey::new(collection.as_slice()));
                if let Some(output) = owner.and_then(|owner| collections.get(&owner)) {
                    return Ok(output.clone());
                }
                let output = Shape::GeometryCollection(
                    collection.try_map_members(|member| visit(member, frame, collections))?,
                );
                if let Some(owner) = owner {
                    collections.insert(owner, output.clone());
                }
                Ok(output)
            },
            Shape::Point(_)
            | Shape::LineString(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Empty(..) => Ok(shape.clone()),
            crate::geometry::Shape::Extended(extended) => Err(
                crate::geometry::GeometryErrorKind::planar_only(extended.kind()),
            ),
        }
    }

    visit(shape, frame, &mut BTreeMap::new())
}

struct PostgisGeographyAdmission {
    frame: GeographicFrame,
    collections: BTreeMap<ShapeOwnerKey, Shape>,
}

impl PostgisGeographyAdmission {
    fn admit(&mut self, shape: &Shape) -> Result<Shape> {
        match shape {
            Shape::Polygon(polygon) => Ok(Shape::Polygon(self.admit_polygon(polygon)?)),
            Shape::MultiPolygon(polygons) => Ok(Shape::MultiPolygon(
                polygons.with_values(
                    polygons
                        .iter()
                        .map(|polygon| self.admit_polygon(polygon))
                        .collect::<Result<Vec<_>>>()?,
                ),
            )),
            Shape::GeometryCollection(collection) => {
                let owner = collection
                    .members_are_shared()
                    .then(|| ShapeOwnerKey::new(collection.as_slice()));
                if let Some(admitted) = owner.and_then(|owner| self.collections.get(&owner)) {
                    return Ok(admitted.clone());
                }
                let admitted = Shape::GeometryCollection(
                    collection.try_map_members(|member| self.admit(member))?,
                );
                if let Some(owner) = owner {
                    self.collections.insert(owner, admitted.clone());
                }
                Ok(admitted)
            },
            Shape::Point(_)
            | Shape::LineString(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Empty(..) => Ok(shape.clone()),
            crate::geometry::Shape::Extended(extended) => Err(
                crate::geometry::GeometryErrorKind::planar_only(extended.kind()),
            ),
        }
    }

    fn admit_polygon(&self, polygon: &Polygon) -> Result<Polygon> {
        if polygon.is_full() {
            return Err(GeometryErrorKind::FullRequiresGeographicSpace.into());
        }
        if polygon.is_surface() {
            return Err(GeometryErrorKind::message(
                "PostGIS geography source admission requires coordinate-only polygon rings",
            ));
        }
        let rings = polygon.rings().collect::<Vec<_>>();
        let Some(shell) = rings.first() else {
            return Ok(polygon.clone());
        };
        let reference = exterior_reference(&rings, shell, self.frame)?;
        postgis_polygon_with_reference(&rings, (*shell).clone(), reference, self.frame)
    }
}

fn postgis_writer_polygon(polygon: &Polygon, frame: GeographicFrame) -> Result<Polygon> {
    if polygon.is_full() {
        return Err(GeometryErrorKind::UnsupportedFullEncoding { format: "WKB/WKT" }.into());
    }
    if !polygon.is_surface() {
        return Err(GeometryErrorKind::message(
            "convention='postgis_geography' requires Spherical polygon regions",
        ));
    }
    let rings = polygon.rings().cloned().collect::<Vec<_>>();
    let Some(_) = rings.first() else {
        return Ok(polygon.clone());
    };
    let original = Shape::Polygon(polygon.clone());
    let bounds = geocentric_bounds(&rings.iter().collect::<Vec<_>>(), frame)?;
    let proper_reference = outside_unit_box(bounds);
    for (root, ring) in rings.iter().enumerate() {
        if let Some(reference) = proper_reference {
            let candidate = polygon_with_reference(&rings, root, ring.clone(), reference, frame)?;
            if postgis_candidate_matches(&candidate, &original, frame)? {
                return Ok(rotate_polygon_root(&rings, root, ring.clone()));
            }
            continue;
        }
        let vertex_count = ring.coords().coord_count().saturating_sub(1);
        for start in 0..vertex_count {
            for reverse in [false, true] {
                let Some(reference) = first_edge_reference(ring, start, reverse, frame)? else {
                    continue;
                };
                let reference = point_from_normal(reference, frame)?;
                let Some(candidate) =
                    try_polygon_with_reference(&rings, root, ring.clone(), reference, frame)?
                else {
                    continue;
                };
                if postgis_candidate_matches(&candidate, &original, frame)? {
                    let root_ring = rotate_ring(ring, start, reverse)?;
                    return Ok(rotate_polygon_root(&rings, root, root_ring));
                }
            }
        }
    }
    Err(GeometryErrorKind::message(
        "the selected polygon region cannot be encoded by the PostGIS geography convention",
    ))
}

/// Compare the selected support, then check that a matching wire candidate
/// also satisfies the reader's complete component admission.
fn postgis_candidate_matches(
    candidate: &Shape,
    original: &Shape,
    frame: GeographicFrame,
) -> Result<bool> {
    Ok(
        crate::geometry::spherical_relate(candidate, original, frame)?.is_equal_topo()
            && postgis_component_valid(candidate, frame)?,
    )
}

/// Publish the qualifying shell and keep the other stored rings in order.
fn rotate_polygon_root(rings: &[Ring], root: usize, root_ring: Ring) -> Polygon {
    let mut holes = Vec::with_capacity(rings.len().wrapping_sub(1));
    holes.extend(
        rings
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != root)
            .map(|(_, ring)| ring.clone()),
    );
    Polygon::new(root_ring, holes)
}

fn rotate_ring(ring: &Ring, start: usize, reverse: bool) -> Result<Ring> {
    let count = ring.coords().coord_count().saturating_sub(1);
    if count == 0 || start >= count {
        return Err(GeometryErrorKind::Invalid(
            "PostGIS geography writer received an empty polygon ring".into(),
        )
        .into());
    }
    let mut rows = Vec::with_capacity(ring.coords().coord_count());
    for offset in 0..count {
        let index = if reverse {
            if offset <= start {
                start.wrapping_sub(offset)
            } else {
                count.wrapping_sub(offset.wrapping_sub(start))
            }
        } else {
            let remaining = count.wrapping_sub(start);
            if offset < remaining {
                start.wrapping_add(offset)
            } else {
                offset.wrapping_sub(remaining)
            }
        };
        rows.push(index);
    }
    rows.push(
        *rows
            .first()
            .expect("a polygon ring has a starting coordinate"),
    );
    Ring::try_from_closed(ring.coords().select_rows(&rows)?)
}

fn polygon_with_reference(
    rings: &[Ring],
    root: usize,
    root_ring: Ring,
    reference: [f64; 3],
    frame: GeographicFrame,
) -> Result<Shape> {
    let reference = point_from_normal(reference, frame)?;
    let Some(polygon) = try_polygon_with_reference(rings, root, root_ring, reference, frame)?
    else {
        return Err(GeometryErrorKind::Invalid(
            "PostGIS geography exterior reference does not resolve every ring".into(),
        )
        .into());
    };
    Ok(polygon)
}

fn try_polygon_with_reference(
    rings: &[Ring],
    root: usize,
    root_ring: Ring,
    reference: Point,
    frame: GeographicFrame,
) -> Result<Option<Shape>> {
    let reference = Shape::Point(reference);
    let Some(shell_side) = try_side_excluding_reference(&root_ring, &reference, frame)? else {
        return Ok(None);
    };
    let shell = SurfaceRing::new(root_ring, shell_side);
    let mut holes = Vec::with_capacity(rings.len().wrapping_sub(1));
    for (index, ring) in rings.iter().enumerate() {
        if index == root {
            continue;
        }
        let Some(region_side) = try_side_excluding_reference(ring, &reference, frame)? else {
            return Ok(None);
        };
        holes.push(SurfaceRing::new(ring.clone(), region_side.reversed()));
    }
    Ok(Some(Shape::Polygon(Polygon::surface(shell, holes))))
}

fn postgis_polygon_with_reference(
    rings: &[&Ring],
    shell: Ring,
    reference: Point,
    frame: GeographicFrame,
) -> Result<Polygon> {
    let owned = rings.iter().map(|ring| (*ring).clone()).collect::<Vec<_>>();
    let Some(candidate @ Shape::Polygon(_)) =
        try_polygon_with_reference(&owned, 0, shell, reference, frame)?
    else {
        return Err(GeometryErrorKind::Invalid(
            "PostGIS geography exterior reference does not resolve every ring".into(),
        )
        .into());
    };
    if !postgis_component_valid(&candidate, frame)? {
        return Err(GeometryErrorKind::Invalid(
            "PostGIS geography requires a valid shell and hole region".into(),
        )
        .into());
    }
    let Shape::Polygon(polygon) = candidate else {
        unreachable!("component admission constructed a polygon");
    };
    Ok(polygon)
}

/// The shared exterior identifies ring sides; it does not establish that the
/// resulting exclusions lie inside the filled shell.
fn postgis_component_valid(candidate: &Shape, frame: GeographicFrame) -> Result<bool> {
    Ok(crate::geometry::spherical_validity(candidate, frame)?.is_none())
}

fn try_side_excluding_reference(
    ring: &Ring,
    reference: &Shape,
    frame: GeographicFrame,
) -> Result<Option<SurfaceSide>> {
    let left = ring_surface_shape(ring, SurfaceSide::Left);
    let right = ring_surface_shape(ring, SurfaceSide::Right);
    let left_relation = crate::geometry::spherical_relate(&left, reference, frame)?;
    let right_relation = crate::geometry::spherical_relate(&right, reference, frame)?;
    let left_contains = left_relation.is_covers();
    let right_contains = right_relation.is_covers();
    // A boundary reference is covered by both closed sides; a strict reference
    // belongs to exactly one.
    if left_contains == right_contains {
        return Ok(None);
    }
    Ok(Some(if left_contains {
        SurfaceSide::Right
    } else {
        SurfaceSide::Left
    }))
}

fn ring_surface_shape(ring: &Ring, side: SurfaceSide) -> Shape {
    Shape::Polygon(Polygon::surface(
        SurfaceRing::new(ring.clone(), side),
        Vec::new(),
    ))
}

#[derive(Clone, Copy)]
struct UnitBox {
    low: [f64; 3],
    high: [f64; 3],
}

impl UnitBox {
    const fn new(point: [f64; 3]) -> Self {
        Self {
            low: point,
            high: point,
        }
    }

    fn include(&mut self, point: [f64; 3]) {
        for ((low, high), value) in self.low.iter_mut().zip(self.high.iter_mut()).zip(point) {
            *low = (*low).min(value);
            *high = (*high).max(value);
        }
    }

    fn contains(&self, point: [f64; 3]) -> bool {
        self.low
            .into_iter()
            .zip(self.high)
            .zip(point)
            .all(|((low, high), value)| low <= value && value <= high)
    }

    /// Apply PostGIS's polygon-box pole expansion order: Z, Y, then X.
    fn include_enclosed_poles(&mut self) {
        let [mut x_low, mut y_low, mut z_low] = self.low;
        let [mut x_high, mut y_high, mut z_high] = self.high;
        if x_low < 0.0 && x_high > 0.0 && y_low < 0.0 && y_high > 0.0 {
            if z_low > 0.0 {
                z_high = 1.0;
            } else if z_high < 0.0 {
                z_low = -1.0;
            } else {
                z_low = -1.0;
                z_high = 1.0;
            }
        }
        if x_low < 0.0 && x_high > 0.0 && z_low < 0.0 && z_high > 0.0 {
            if y_low > 0.0 {
                y_high = 1.0;
            } else if y_high < 0.0 {
                y_low = -1.0;
            } else {
                y_low = -1.0;
                y_high = 1.0;
            }
        }
        if y_low < 0.0 && y_high > 0.0 && z_low < 0.0 && z_high > 0.0 {
            if x_low > 0.0 {
                x_high = 1.0;
            } else if x_high < 0.0 {
                x_low = -1.0;
            } else {
                x_low = -1.0;
                x_high = 1.0;
            }
        }
        self.low = [x_low, y_low, z_low];
        self.high = [x_high, y_high, z_high];
    }
}

fn exterior_reference(rings: &[&Ring], shell: &Ring, frame: GeographicFrame) -> Result<Point> {
    let bounds = geocentric_bounds(rings, frame)?;
    let reference = match outside_unit_box(bounds) {
        Some(reference) => Some(reference),
        None => first_edge_reference(shell, 0, false, frame)?,
    };
    let Some(reference) = reference else {
        return Err(GeometryErrorKind::Invalid(
            "PostGIS geography could not establish a finite exterior reference".into(),
        )
        .into());
    };
    point_from_normal(reference, frame)
}

fn geocentric_bounds(rings: &[&Ring], frame: GeographicFrame) -> Result<UnitBox> {
    let mut bounds: Option<UnitBox> = None;
    for ring in rings {
        let mut previous = None;
        for point in ring.coords().iter_coords() {
            let direction = normal_direction(frame, point)?;
            if let Some(bounds) = &mut bounds {
                bounds.include(direction);
            } else {
                bounds = Some(UnitBox::new(direction));
            }
            if let Some(start) = previous
                && let Some(arc) = NormalArc::from_admitted(frame, &[start, point])?
            {
                include_arc_extrema(&mut bounds, &arc)?;
            }
            previous = Some(point);
        }
    }
    let Some(mut bounds) = bounds else {
        return Err(GeometryErrorKind::Invalid(
            "PostGIS geography cannot select a region from an empty ring".into(),
        )
        .into());
    };
    bounds.include_enclosed_poles();
    Ok(bounds)
}

fn first_edge_reference(
    shell: &Ring,
    start: usize,
    reverse: bool,
    frame: GeographicFrame,
) -> Result<Option<[f64; 3]>> {
    let coordinates = shell.coords();
    let count = coordinates.coord_count().saturating_sub(1);
    let start_point = coordinates.nth_coord(start);
    let end_index = if reverse {
        if start == 0 {
            count.wrapping_sub(1)
        } else {
            start.wrapping_sub(1)
        }
    } else if start.wrapping_add(1) == count {
        0
    } else {
        start.wrapping_add(1)
    };
    let start = normal_direction(frame, start_point)?;
    let end = normal_direction(frame, coordinates.nth_coord(end_index))?;
    Ok(postgis_first_edge_reference(start, end))
}

fn point_from_normal(reference: [f64; 3], frame: GeographicFrame) -> Result<Point> {
    let [x, y, z] = reference;
    let longitude = y.atan2(x).to_degrees();
    let latitude = z.atan2(x.hypot(y)).to_degrees();
    let (longitude, latitude) = frame
        .xy_from_geodesic_unwrapped(longitude, latitude)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    Ok(Point::new_raw_xy(longitude, latitude))
}

fn normal_direction(frame: GeographicFrame, point: Point) -> Result<[f64; 3]> {
    let (longitude, latitude) = frame
        .to_geodesic_xy(point.x, point.y)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    let (longitude_sine, longitude_cosine) = longitude.to_radians().sin_cos();
    let (latitude_sine, latitude_cosine) = latitude.to_radians().sin_cos();
    Ok([
        latitude_cosine * longitude_cosine,
        latitude_cosine * longitude_sine,
        latitude_sine,
    ])
}

fn include_arc_extrema(bounds: &mut Option<UnitBox>, arc: &NormalArc) -> Result<()> {
    let angle = ExactRational::from_dyadic(arc.angle().clone()).round()?;
    let half_angle = angle * 0.5;
    let (midpoint, tangent) = arc.differential(0.0);
    for (midpoint, tangent) in midpoint.into_iter().zip(tangent) {
        let critical = tangent.atan2(midpoint);
        for candidate in [
            critical - std::f64::consts::PI,
            critical,
            critical + std::f64::consts::PI,
        ] {
            if (-half_angle..=half_angle).contains(&candidate) {
                let point = arc.differential(candidate).0;
                if let Some(bounds) = bounds {
                    bounds.include(point);
                } else {
                    *bounds = Some(UnitBox::new(point));
                }
            }
        }
    }
    Ok(())
}

fn outside_unit_box(bounds: UnitBox) -> Option<[f64; 3]> {
    // Match PostGIS's one-arc-minute geocentric-box growth and corner order.
    let mut growth = std::f64::consts::PI / 180.0 / 60.0;
    #[expect(
        clippy::while_float,
        reason = "exact binary doubling with the native angular stopping rule preserves PostGIS compatibility"
    )]
    while growth < std::f64::consts::PI {
        let mut expanded = bounds;
        for ((low, high), (bound_low, bound_high)) in expanded
            .low
            .iter_mut()
            .zip(expanded.high.iter_mut())
            .zip(bounds.low.into_iter().zip(bounds.high))
        {
            if *low > -1.0 {
                *low = bound_low - growth;
            }
            if *high < 1.0 {
                *high = bound_high + growth;
            }
        }
        let [xmin, ymin, zmin] = expanded.low;
        let [xmax, ymax, zmax] = expanded.high;
        let corners = [
            [xmin, ymin, zmin],
            [xmin, ymax, zmin],
            [xmin, ymin, zmax],
            [xmax, ymin, zmin],
            [xmax, ymax, zmin],
            [xmax, ymin, zmax],
            [xmin, ymax, zmax],
            [xmax, ymax, zmax],
        ];
        for corner in corners {
            let Some(point) = normalize(corner) else {
                continue;
            };
            if !bounds.contains(point) {
                return Some(point);
            }
        }
        growth *= 2.0;
    }
    None
}

fn postgis_first_edge_reference(start: [f64; 3], end: [f64; 3]) -> Option<[f64; 3]> {
    let midpoint = normalize(add(start, end))?;
    let normal = normalize(cross(start, end))?;
    // PostGIS nudges the first-edge midpoint opposite its normalized normal.
    let [midpoint_x, midpoint_y, midpoint_z] = midpoint;
    let [normal_x, normal_y, normal_z] = normal;
    normalize([
        midpoint_x - 0.2 * normal_x,
        midpoint_y - 0.2 * normal_y,
        midpoint_z - 0.2 * normal_z,
    ])
}

fn add(left: [f64; 3], right: [f64; 3]) -> [f64; 3] {
    let [left_x, left_y, left_z] = left;
    let [right_x, right_y, right_z] = right;
    [left_x + right_x, left_y + right_y, left_z + right_z]
}

fn cross(left: [f64; 3], right: [f64; 3]) -> [f64; 3] {
    let [left_x, left_y, left_z] = left;
    let [right_x, right_y, right_z] = right;
    [
        left_y * right_z - left_z * right_y,
        left_z * right_x - left_x * right_z,
        left_x * right_y - left_y * right_x,
    ]
}

fn normalize(point: [f64; 3]) -> Option<[f64; 3]> {
    let [x, y, z] = point;
    let length = x.hypot(y).hypot(z);
    if !length.is_finite() || length <= 0.0 {
        return None;
    }
    Some([x / length, y / length, z / length])
}
