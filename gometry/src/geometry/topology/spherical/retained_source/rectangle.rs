//! Closed CRS84 rectangles against the original spherical source. Rounded rays
//! cannot recover adjacent angular records; use them only as interval bounds
//! and settle ambiguous contacts with the same walls as prescribed windows.

use std::cmp::Ordering;

use rstar::{AABB, RTreeObject};

use super::{
    AtlasBound, Bounds, CellTopology as _, GeographicFrame, Interval, OriginalCell, Point, Result,
    RetainedSphericalSource, Shape, SpanNominations, WindowBand,
};
use crate::geographic::spherical_angles::predicates::{cross_filter, crs84_direction_enclosure};
use crate::geometry::graph::ArealLayout;
use crate::geometry::numerics::product::two_sum;
use crate::geometry::{BulkRTree, ExactGeographicRectangleLocation as Location};
use crate::work::Unmetered;

/// The selected boundary, residual lines and isolated sites share one index.
pub(crate) struct SphericalRectangleSource {
    source: RetainedSphericalSource,
    index: BulkRTree<Feature>,
    has_area: bool,
}

/// Per-operation face-location scratch for that same source.
pub(crate) struct SphericalRectangleQuery<'a> {
    owner: &'a SphericalRectangleSource,
    spans: SpanNominations,
}

type Ray = [Interval; 3];

struct Feature {
    nodes: [u32; 2],
    ends: [Ray; 2],
    bounds: AABB<[f64; 3]>,
}

impl RTreeObject for Feature {
    type Envelope = AABB<[f64; 3]>;
    fn envelope(&self) -> Self::Envelope {
        self.bounds
    }
}

const fn hull(a: Interval, b: Interval) -> Interval {
    Interval::from_bounds(a.lower().min(b.lower()), a.upper().max(b.upper()))
}

fn unit([x, y, z]: Ray) -> Ray {
    let norm = x.mul(x).add(y.mul(y)).add(z.mul(z)).sqrt();
    [x, y, z].map(|axis| {
        let component = axis.div(norm);
        Interval::from_bounds(component.lower().max(-1.0), component.upper().min(1.0))
    })
}

fn envelope(ray: Ray) -> AABB<[f64; 3]> {
    AABB::from_corners(ray.map(Interval::lower), ray.map(Interval::upper))
}

// The full minor arc consists of the normalized positive combinations of
// its endpoints. A box including the origin merely declines to prune.
fn arc_box([[x, y, z], [u, v, w]]: [Ray; 2]) -> Ray {
    unit([hull(x, u), hull(y, v), hull(z, w)])
}

impl SphericalRectangleSource {
    pub(crate) fn build(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        let source = RetainedSphericalSource::build(std::slice::from_ref(shape), frame, None)?;
        let layout = source.selected_layout();
        let mut features = Vec::new();
        let mut include = |nodes: [u32; 2]| {
            let events = source.cells.atlas.events();
            let ends = nodes.map(|node| unit(events.direction(node).enclosure()));
            features.push(Feature {
                nodes,
                ends,
                bounds: envelope(arc_box(ends)),
            });
        };
        let boundaries = match &layout.areal {
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Full | ArealLayout::Empty => &[],
        };
        for walk in boundaries.iter().map(|(_, walk)| walk).chain(&layout.lines) {
            for &dart in walk.darts() {
                include(source.span_nodes((dart / 2) as usize));
            }
        }
        for node in layout.points {
            include([node, node]);
        }
        Ok(Self {
            source,
            index: BulkRTree::bulk_load_with_params(features),
            has_area: !matches!(layout.areal, ArealLayout::Empty),
        })
    }

    pub(crate) fn query(&self) -> SphericalRectangleQuery<'_> {
        SphericalRectangleQuery {
            owner: self,
            spans: SpanNominations::default(),
        }
    }
}

/// One bank bounded by consecutive quadrant axes or requested sides. Sine
/// and cosine are monotone between such axes, giving a Cartesian enclosure.
struct Bank {
    bounds: AABB<[f64; 3]>,
    meridians: [Ray; 2],
    heights: [Interval; 2],
}

impl Bank {
    fn new(bounds: Bounds) -> Result<Self> {
        let direction = |x, y| crs84_direction_enclosure(Point::new_raw_xy(x, y), &mut Unmetered);
        let west = direction(bounds.minx(), 0.0)?;
        let east = direction(bounds.maxx(), 0.0)?;
        let south = direction(0.0, bounds.miny())?;
        let north = direction(0.0, bounds.maxy())?;
        let mut radius = hull(south[0], north[0]);
        if bounds.miny() <= 0.0 && bounds.maxy() >= 0.0 {
            radius = hull(radius, Interval::exact(1.0));
        }
        Ok(Self {
            bounds: envelope([
                hull(west[0], east[0]).mul(radius),
                hull(west[1], east[1]).mul(radius),
                hull(south[2], north[2]),
            ]),
            meridians: [west, east],
            heights: [south[2], north[2]],
        })
    }

    // A minor arc is the normalization of a positive affine interpolation.
    // Clip its parameter against the two linear meridian half-planes before
    // testing latitude. Only strict intervals or original angles decide.
    fn filter(
        &self,
        source: &RetainedSphericalSource,
        feature: &Feature,
        bounds: Bounds,
    ) -> Option<Location> {
        let ends = feature.ends;
        let [west, east] = self.meridians;
        let [first, last] = ends;
        let mut start = Interval::exact(0.0);
        let mut end = Interval::exact(1.0);
        for (wall, normal, reverse) in [
            (bounds.minx(), west, false),
            (bounds.maxx(), east.map(Interval::neg), true),
        ] {
            let [a, b] = ends.map(|ray| cross_filter(normal, ray)[2]);
            // Recover only strict endpoint order or an exact tie. A sign
            // never substitutes for the magnitude used by interpolation.
            let side = |value: Interval, node| {
                if value.contains_zero() {
                    let point = source.literal(node)?;
                    let sign = meridian_side(point, wall);
                    Some(if reverse { sign.reverse() } else { sign })
                } else {
                    Some(value.lower().total_cmp(&0.0))
                }
            };
            let [i, j] = feature.nodes;
            let (left, right) = (side(a, i)?, side(b, j)?);
            if left.is_eq() && right.is_eq() {
                return None;
            }
            if left.is_lt() && right.is_lt() {
                return Some(Location::Outside);
            }
            if left.is_lt() {
                if right.is_eq() {
                    return source.axis_contact([j, j], bounds);
                }
                start = start.max(a.div(a.sub(b)));
            } else if right.is_lt() {
                if left.is_eq() {
                    return source.axis_contact([i, i], bounds);
                }
                end = end.neg().max(a.div(a.sub(b)).neg()).neg();
            }
        }
        if start.lower() > end.upper() {
            return Some(Location::Outside);
        }
        if start.upper() >= end.lower() {
            return None;
        }
        let clipped = [start, end].map(|t| {
            let s = Interval::exact(1.0).sub(t);
            let [ax, ay, az] = first;
            let [bx, by, bz] = last;
            [
                ax.mul(s).add(bx.mul(t)),
                ay.mul(s).add(by.mul(t)),
                az.mul(s).add(bz.mul(t)),
            ]
        });
        let [a, b] = clipped.map(|ray| unit(ray)[2]);
        let [south, north] = self.heights;
        // Continuity gives a strict hit, even when both clipped endpoints
        // lie outside on opposite sides of the latitude band.
        if a.lower().max(b.lower()) > south.upper() && a.upper().min(b.upper()) < north.lower() {
            return Some(Location::Interior);
        }
        // A clipped endpoint retains its authored latitude only if it
        // is the unchanged original station. This also separates adjacent
        // input floats when their sine enclosures overlap.
        let [i, j] = feature.nodes;
        let same_side = |height: Interval, node, unchanged| {
            if unchanged && let Some(point) = source.literal(node) {
                return (point.y > bounds.maxy(), point.y < bounds.miny());
            }
            (
                height.lower() > north.upper(),
                height.upper() < south.lower(),
            )
        };
        let (first_above, first_below) = same_side(a, i, start.finite_singleton() == Some(0.0));
        let (last_above, last_below) = same_side(b, j, end.finite_singleton() == Some(1.0));
        let above = first_above && last_above;
        let below = first_below && last_below;
        // A polar cap in its own hemisphere is geodesically convex. For
        // the opposite cap first exclude a turning point on the subarc:
        // (normal cross ray).z has the sign of the latitude derivative.
        if above && north.lower() >= 0.0 || below && south.upper() <= 0.0 {
            return Some(Location::Outside);
        }
        if above || below {
            let normal = cross_filter(first, last);
            let [da, db] = clipped.map(|ray| cross_filter(normal, ray)[2]);
            if !hull(da, db).contains_zero() || self.beyond_carrier(normal) {
                return Some(Location::Outside);
            }
        }
        None
    }

    // Project the polar axis onto the great-circle plane. Everywhere on
    // that circle z² <= (nx² + ny²) / |n|², irrespective of where the
    // clipped arc turns. A tie or an unresolved normal proves nothing.
    fn beyond_carrier(&self, [x, y, z]: Ray) -> bool {
        let [south, north] = self.heights;
        let gap = south.lower().max(-north.upper());
        if gap <= 0.0 {
            return false;
        }
        let gap = Interval::exact(gap);
        let horizontal = x.mul(x).add(y.mul(y));
        let norm2 = horizontal.add(z.mul(z));
        horizontal.upper() < gap.mul(gap).mul(norm2).lower()
    }
}

impl SphericalRectangleQuery<'_> {
    pub(crate) const fn has_area(&self) -> bool {
        self.owner.has_area
    }

    /// Closed membership, including selected spans and nodes.
    pub(crate) fn covers_point(&mut self, point: Point) -> Result<bool> {
        let source = &self.owner.source;
        let support = source.row_support().scope(None);
        let cells = source.cells.atlas.locate_points(
            GeographicFrame::crs84(),
            &[point],
            &mut self.spans,
        )?;
        Ok(
            match cells.into_iter().next().expect("one point was located") {
                OriginalCell::Face(face) => support.face(face),
                OriginalCell::Span(span) => support.span(span),
                OriginalCell::Node(node) => support.node(node as usize),
            },
        )
    }

    /// A positive-area rectangle is covered iff every bank is covered. For
    /// degenerate windows only the Outside / closed-contact distinction applies.
    pub(crate) fn classify(&mut self, bounds: Bounds) -> Result<Location> {
        if !(-180.0 <= bounds.minx()
            && bounds.minx() <= bounds.maxx()
            && bounds.maxx() <= 180.0
            && -90.0 <= bounds.miny()
            && bounds.miny() <= bounds.maxy()
            && bounds.maxy() <= 90.0)
        {
            return Err(crate::geometry::GeometryErrorKind::InvalidRectangle.into());
        }
        let mut result = None;
        for (bank, _) in RetainedSphericalSource::banks_in_frame(GeographicFrame::crs84(), bounds) {
            let relation = self.classify_bank(bank)?;
            if relation == Location::Boundary || result.is_some_and(|prior| prior != relation) {
                return Ok(Location::Boundary);
            }
            result = Some(relation);
        }
        Ok(result.expect("an admitted rectangle has at least one longitude bank"))
    }

    fn classify_bank(&mut self, bounds: Bounds) -> Result<Location> {
        let bank = Bank::new(bounds)?;
        let source = &self.owner.source;
        let mut exact = None;
        let mut touch = false;
        for feature in self
            .owner
            .index
            .locate_in_envelope_intersecting(bank.bounds)
        {
            let location = if let Some(result) = bank
                .filter(source, feature, bounds)
                .or_else(|| source.axis_contact(feature.nodes, bounds))
            {
                result
            } else {
                if exact.is_none() {
                    exact = Some(WindowBand::in_frame(
                        source,
                        GeographicFrame::crs84(),
                        bounds,
                    )?);
                }
                source.feature_in_bank(
                    feature.nodes,
                    exact.as_ref().expect("prepared above"),
                    bounds,
                    self.has_area(),
                )?
            };
            match location {
                Location::Outside => {},
                // Exposed boundaries and residual features in the open bank
                // both disprove coverage. No selected face absorbs them.
                Location::Interior => return Ok(Location::Boundary),
                Location::Boundary if !self.has_area() => return Ok(Location::Boundary),
                Location::Boundary => touch = true,
            }
        }
        // No exposed feature enters the connected interior. Its occupancy is
        // constant; an occupied bank includes its entire closure.
        if self.has_area()
            && self.covers_point(Point::new_raw_xy(
                bounds.minx().midpoint(bounds.maxx()),
                bounds.miny().midpoint(bounds.maxy()),
            ))?
        {
            return Ok(
                if bounds.minx() < bounds.maxx() && bounds.miny() < bounds.maxy() {
                    Location::Interior
                } else {
                    Location::Boundary
                },
            );
        }
        Ok(if touch {
            Location::Boundary
        } else {
            Location::Outside
        })
    }
}

// Sign of sin(point.x - wall) in principal degrees. The addition
// residual disambiguates a rounded half turn from its two neighbours.
fn meridian_side(point: Point, wall: f64) -> Ordering {
    if point.y.abs() >= 90.0 {
        return Ordering::Equal;
    }
    let (delta, tail) = two_sum(point.x, -wall);
    let signed = match delta.abs().total_cmp(&180.0) {
        Ordering::Less => delta,
        Ordering::Equal => -tail,
        Ordering::Greater => -delta,
    };
    if signed == 0.0 {
        Ordering::Equal
    } else {
        signed.total_cmp(&0.0)
    }
}

impl RetainedSphericalSource {
    fn literal(&self, node: u32) -> Option<Point> {
        if self.sources().spherical_frame() != GeographicFrame::crs84() {
            return None;
        }
        self.cells
            .authored_node_point(node)
            .filter(|p| p.x.abs() < 180.0 && p.y.abs() <= 90.0)
    }

    // A literal forward meridian or short equatorial arc has an exact
    // angular interval. Handle these frequent side coincidences without
    // constructing any roots. Wrapped and generated sites keep their walls.
    fn axis_contact(&self, nodes: [u32; 2], bounds: Bounds) -> Option<Location> {
        let [Some(a), Some(b)] = nodes.map(|node| self.literal(node)) else {
            return None;
        };
        let south = a.y.min(b.y);
        let north = a.y.max(b.y);
        let (west, east) = if a.y.abs() >= 90.0 {
            (b.x, b.x)
        } else if b.y.abs() >= 90.0 || super::same_topological_coordinate(a.x, b.x) {
            (a.x, a.x)
        } else if a.y == 0.0 && b.y == 0.0 && (a.x - b.x).abs() < 180.0 {
            (a.x.min(b.x), a.x.max(b.x))
        } else {
            return None;
        };
        let at_pole =
            north >= 90.0 && bounds.maxy() >= 90.0 || south <= -90.0 && bounds.miny() <= -90.0;
        Some(
            if west < bounds.maxx()
                && east > bounds.minx()
                && south < bounds.maxy()
                && north > bounds.miny()
                && bounds.minx() < bounds.maxx()
                && bounds.miny() < bounds.maxy()
            {
                Location::Interior
            } else if at_pole
                || west <= bounds.maxx()
                    && east >= bounds.minx()
                    && south <= bounds.maxy()
                    && north >= bounds.miny()
            {
                Location::Boundary
            } else {
                Location::Outside
            },
        )
    }

    fn feature_in_bank(
        &self,
        nodes: [u32; 2],
        band: &WindowBand,
        bounds: Bounds,
        has_area: bool,
    ) -> Result<Location> {
        let [first, last] = nodes;
        for node in nodes {
            match self.band_membership(band, &AtlasBound::Port(node), None)? {
                Some(0) => return Ok(Location::Interior),
                Some(_) if first == last || !has_area => return Ok(Location::Boundary),
                None if first == last => return Ok(Location::Outside),
                _ => {},
            }
        }
        let contacts = self.carrier_band_contacts(nodes, band, None)?;
        if contacts.points.is_empty() {
            return Ok(Location::Outside);
        }
        // Between consecutive contacts the longitude stays in this convex
        // wedge. A shared meridian confines the entire subarc to that side.
        // Latitude can leave and return only through the same parallel; the
        // minor arc joining equal latitudes bows toward their nearer pole.
        if bounds.minx() < bounds.maxx() && bounds.miny() < bounds.maxy() {
            for [(_, a), (_, b)] in contacts.points.array_windows() {
                let shared = a & b;
                if shared & 0b0101 == 0
                    && (shared & 2 == 0 || bounds.miny() > 0.0)
                    && (shared & 8 == 0 || bounds.maxy() < 0.0)
                {
                    return Ok(Location::Interior);
                }
            }
        }
        Ok(Location::Boundary)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parallel_beyond_great_circle_excludes_only_the_disjoint_cap() {
        let frame = GeographicFrame::crs84();
        // The turning latitude has magnitude atan(sqrt(6)), about 67.79°.
        let north = crate::io::parse_wkt("LINESTRING (-45 60, 45 60)").unwrap();
        let south = crate::io::parse_wkt("LINESTRING (-45 -60, 45 -60)").unwrap();
        let classify = |source: &Shape, bottom, top| {
            SphericalRectangleSource::build(source, frame)
                .unwrap()
                .query()
                .classify(Bounds::new_raw(-10.0, bottom, 10.0, top))
                .unwrap()
        };
        assert_eq!(classify(&north, 67.8, 70.0), Location::Outside);
        assert_eq!(classify(&north, 67.7, 70.0), Location::Boundary);
        assert_eq!(classify(&south, -70.0, -67.8), Location::Outside);
        assert_eq!(classify(&south, -70.0, -67.7), Location::Boundary);
    }

    #[test]
    fn degenerate_meridian_never_includes_its_antipodal_branch() {
        let frame = GeographicFrame::crs84();
        let seam = crate::io::parse_wkt("LINESTRING (179 10, -179 10)").unwrap();
        let source = SphericalRectangleSource::build(&seam, frame).unwrap();
        let mut query = source.query();
        assert_eq!(
            query
                .classify(Bounds::new_raw(0.0, 9.0, 0.0, 11.0))
                .unwrap(),
            Location::Outside
        );
        assert_eq!(
            query
                .classify(Bounds::new_raw(-180.0, 9.0, -180.0, 11.0))
                .unwrap(),
            Location::Boundary
        );
        assert_eq!(
            query
                .classify(Bounds::new_raw(180.0, 9.0, 180.0, 11.0))
                .unwrap(),
            Location::Boundary
        );
        // Both neighbouring differences round to -180 degrees, yet only
        // the central angle is on the wall's opposite meridian.
        assert_eq!(
            meridian_side(Point::new_raw_xy((-45.0_f64).next_down(), 10.0), 135.0),
            Ordering::Greater
        );
        assert_eq!(
            meridian_side(Point::new_raw_xy(-45.0, 10.0), 135.0),
            Ordering::Equal
        );
        assert_eq!(
            meridian_side(Point::new_raw_xy((-45.0_f64).next_up(), 10.0), 135.0),
            Ordering::Less
        );
    }

    #[test]
    fn degenerate_rectangle_contacts_follow_the_original_arc() {
        let frame = GeographicFrame::crs84();
        let arc = crate::io::parse_wkt("LINESTRING (-45 30, 45 30)").unwrap();
        let source = SphericalRectangleSource::build(&arc, frame).unwrap();
        let mut query = source.query();
        // At Greenwich the arc is north of its endpoints, between 38 and 40 degrees.
        assert_eq!(
            query
                .classify(Bounds::new_raw(0.0, 38.0, 0.0, 40.0))
                .unwrap(),
            Location::Boundary
        );
        assert_eq!(
            query
                .classify(Bounds::new_raw(-10.0, 30.0, 10.0, 30.0))
                .unwrap(),
            Location::Outside
        );
        let polar = crate::io::parse_wkt("LINESTRING (-90 30, 90 30)").unwrap();
        let source = SphericalRectangleSource::build(&polar, frame).unwrap();
        assert_eq!(
            source
                .query()
                .classify(Bounds::new_raw(-120.0, 90.0, -100.0, 90.0))
                .unwrap(),
            Location::Boundary
        );
    }
}
