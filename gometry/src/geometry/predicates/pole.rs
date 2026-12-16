//! Chart pole membership and conservative coordinate-shortcut facts.
//!
//! Selected areal support belongs to the quotient topology; compact ring
//! summaries are used only for traversal and bounded-ring questions.

use crate::collections::HashMap;
use crate::error::Result;
use crate::geographic::lonlat::geographic_admission_error;
use crate::geographic::{
    ChartPole, GeographicFrame, GeographicRing, RingSummary, RingTurn, ScalarGeographicView,
    SeamIdentity,
};
use crate::geometry::area::lifted_ring_area_sign;
use crate::geometry::{
    ExactGeographicTopology, Loc, Point, Ring, Shape, ShapeOwnerKey, VisibleXYKey,
};

fn ring_summary_in_frame(ring: &Ring, frame: GeographicFrame) -> Option<RingSummary> {
    RingSummary::try_new(frame, &GeographicRing::from_ring(ring)).ok()
}

fn summary_encloses_pole(summary: &RingSummary, pole: ChartPole) -> bool {
    summary.bounded_pole() == Some(pole)
}

#[derive(Default)]
struct PoleMemo {
    rings: HashMap<VisibleXYKey, Option<RingSummary>>,
    polar_ring: HashMap<ShapeOwnerKey, bool>,
}

impl PoleMemo {
    fn ring_summary(&mut self, ring: &Ring, frame: GeographicFrame) -> Option<RingSummary> {
        if let Some(key) = ring.coords().shared_xy_key() {
            if let Some(&summary) = self.rings.get(&key) {
                return summary;
            }
            let summary = ring_summary_in_frame(ring, frame);
            self.rings.insert(key, summary);
            summary
        } else {
            ring_summary_in_frame(ring, frame)
        }
    }

    fn ring_encloses_pole(&mut self, ring: &Ring, frame: GeographicFrame, pole: ChartPole) -> bool {
        let Some(summary) = self.ring_summary(ring, frame) else {
            return false;
        };
        summary_encloses_pole(&summary, pole)
    }

    fn ring_has_full_turn(&mut self, ring: &Ring, frame: GeographicFrame) -> bool {
        self.ring_summary(ring, frame)
            .is_some_and(|summary| matches!(summary.turn(), RingTurn::Full(_)))
    }

    fn shape_has_polar_ring(&mut self, shape: &Shape, frame: GeographicFrame) -> bool {
        if let Shape::GeometryCollection(parts) = shape {
            let owner = parts
                .members_are_shared()
                .then(|| ShapeOwnerKey::new(parts.as_slice()));
            if let Some(&has_polar_ring) =
                owner.as_ref().and_then(|owner| self.polar_ring.get(owner))
            {
                return has_polar_ring;
            }
            let has_polar_ring = parts
                .iter()
                .any(|part| self.shape_has_polar_ring(part, frame));
            if let Some(owner) = owner {
                self.polar_ring.insert(owner, has_polar_ring);
            }
            return has_polar_ring;
        }
        match shape {
            Shape::Polygon(polygon) => polygon
                .rings()
                .any(|ring| self.ring_has_full_turn(ring, frame)),
            Shape::MultiPolygon(polygons) => polygons.iter().any(|polygon| {
                polygon
                    .rings()
                    .any(|ring| self.ring_has_full_turn(ring, frame))
            }),
            Shape::GeometryCollection(_) => unreachable!("handled above"),
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Empty(..)
            | crate::geometry::Shape::Extended(_) => false,
        }
    }
}

/// Whether a ring encloses the selected native-chart pole through full-longitude winding.
pub(crate) fn ring_encloses_pole(ring: &Ring, pole: ChartPole) -> bool {
    ring_encloses_pole_in_frame(ring, GeographicFrame::crs84(), pole)
}

#[cfg(test)]
pub(crate) fn ring_bounded_pole(ring: &Ring, frame: GeographicFrame) -> Option<ChartPole> {
    ring_summary_in_frame(ring, frame).and_then(|summary| summary.bounded_pole())
}

fn ring_encloses_pole_in_frame(ring: &Ring, frame: GeographicFrame, pole: ChartPole) -> bool {
    PoleMemo::default().ring_encloses_pole(ring, frame, pole)
}

impl crate::geometry::Polygon {
    /// Interior support at [native south, native north] for an admitted directed
    /// Chart polygon. Include selected longitude sectors missing from its edges.
    pub(crate) fn chart_envelope_poles(
        &self,
        frame: GeographicFrame,
        intervals: &mut Vec<crate::geographic::CircularInterval>,
    ) -> Result<[bool; 2]> {
        let mut selected = [true, true];
        let positive_side = crate::geometry::geographic_rectangle_side(frame);
        for (index, ring) in self.rings().enumerate() {
            let coords = ring.coords();
            let lift = lifted_ring_area_sign(frame, coords.xs(), coords.ys(), true)?;
            if lift.south.chart_pole(frame).is_some() || lift.north.chart_pole(frame).is_some() {
                // Pole gauges collapse on the quotient. Their drawn longitude
                // steps cannot determine membership of the opposite pole.
                let shape = Shape::Polygon(self.clone());
                let view = ScalarGeographicView::previously_admitted(frame, &shape);
                let topology =
                    ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))?;
                let south = topology
                    .locate_point(Point::new_raw_xy(0.0, -frame.pole()))?
                    .area;
                let north = topology
                    .locate_point(Point::new_raw_xy(0.0, frame.pole()))?
                    .area;
                // A meridian missing every physical edge is wholly in or out
                // between the poles. If neither pole is interior it can be in
                // only when both are boundary; then either pole fan suffices.
                if south == Loc::Boundary && north == Loc::Boundary {
                    topology.include_north_sectors(intervals)?;
                }
                return Ok([south == Loc::Interior, north == Loc::Interior]);
            }
            // Every boundary retains the polygon side, including holes. A
            // winding cycle separates the poles; a closed lift has both on
            // its exterior. Intersect these choices within each polygon.
            let left = self.ring_interior(index) == Some(positive_side);
            if lift.chart_turn == 0 {
                let sign = lift.orientation.expect("requested the lifted orientation");
                if sign == 0 || (sign > 0) == left {
                    return Ok([false, false]);
                }
            } else {
                let north = (lift.chart_turn > 0) == left;
                selected[0] &= !north;
                selected[1] &= north;
            }
        }
        Ok(selected)
    }
}

/// Whether selected chart areal support contains the native pole in its interior.
///
/// Directed shells, opposite-side hole exclusion and Full use the quotient
/// membership owner. Source-region admission errors propagate to the caller.
pub(crate) fn shape_encloses_pole_in_frame(
    shape: &Shape,
    frame: GeographicFrame,
    pole: ChartPole,
) -> Result<bool> {
    if matches!(shape, Shape::Polygon(polygon) if polygon.is_full()) {
        return Ok(true);
    }
    let view = ScalarGeographicView::try_new(frame, shape)
        .map_err(|error| geographic_admission_error(&error))?;
    // Query the complete union: touching member sectors can jointly enclose
    // a pole even when no member contains it in its own interior.
    let topology = ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))?;
    let point = Point::new_raw_xy(0.0, frame.chart_pole_latitude(pole));
    Ok(matches!(topology.locate_point(point)?.area, Loc::Interior))
}

pub(crate) fn shape_has_polar_ring_in_frame(shape: &Shape, frame: GeographicFrame) -> bool {
    PoleMemo::default().shape_has_polar_ring(shape, frame)
}

/// Space-aware pole detection for geographic callers whose native latitude
/// unit is not degrees. Invalid coordinates fail open so a bounds shortcut
/// cannot hide the admission error owned by the exact predicate kernel.
pub(crate) fn shape_reaches_geographic_pole_in_frame(
    shape: &Shape,
    frame: GeographicFrame,
) -> bool {
    let Ok(view) = ScalarGeographicView::try_new(frame, shape) else {
        return true;
    };
    view.any_first_xy_coordinate(|coordinate| coordinate.identity(frame) == SeamIdentity::Pole)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::Polygon;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    fn shell(wkt: &str) -> Ring {
        let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
            panic!("polygon fixture")
        };
        polygon.shell().unwrap().clone()
    }

    fn poles(polygon: Polygon) -> [bool; 2] {
        let shape = Shape::Polygon(polygon);
        [ChartPole::North, ChartPole::South].map(|pole| {
            shape_encloses_pole_in_frame(&shape, GeographicFrame::crs84(), pole).unwrap()
        })
    }

    #[test]
    fn full_and_directed_ordinary_complements_have_selected_pole_membership() {
        assert_eq!(poles(Polygon::full()), [true, true]);
        let ring = shell("POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))");
        let small = Polygon::surface(
            SurfaceRing::new(ring.clone(), SurfaceSide::Left),
            Vec::new(),
        );
        let large = Polygon::surface(SurfaceRing::new(ring, SurfaceSide::Right), Vec::new());
        assert_eq!(poles(small.clone()), [false, false]);
        assert_eq!(poles(large.clone()), [true, true]);
        assert_eq!(poles(small.reverse().unwrap()), [false, false]);
        assert_eq!(poles(large.reverse().unwrap()), [true, true]);
    }

    #[test]
    fn directed_polar_turn_does_not_reselect_the_bounded_hemisphere() {
        let ring = shell("POLYGON((-135 -70,-45 -70,45 -70,135 -70,-135 -70))");
        assert_eq!(
            poles(Polygon::surface(
                SurfaceRing::new(ring.clone(), SurfaceSide::Left),
                Vec::new()
            )),
            [true, false]
        );
        assert_eq!(
            poles(Polygon::surface(
                SurfaceRing::new(ring, SurfaceSide::Right),
                Vec::new()
            )),
            [false, true]
        );
    }

    #[test]
    fn hole_excludes_the_opposite_of_its_stored_polygon_interior_side() {
        let outer = shell("POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))");
        let hole = shell("POLYGON((-135 70,-45 70,45 70,135 70,-135 70))");
        let polygon = |side| {
            Polygon::surface(SurfaceRing::new(outer.clone(), SurfaceSide::Right), vec![
                SurfaceRing::new(hole.clone(), side),
            ])
        };
        assert_eq!(poles(polygon(SurfaceSide::Left)), [true, false]);
        assert_eq!(poles(polygon(SurfaceSide::Right)), [false, true]);
    }

    #[test]
    fn union_of_polar_boundary_sectors_encloses_the_pole() {
        let members = [
            "POLYGON((-180 70,0 70,0 90,-180 90,-180 70))",
            "POLYGON((0 70,180 70,180 90,0 90,0 70))",
        ]
        .map(|wkt| {
            let polygon =
                Polygon::surface(SurfaceRing::new(shell(wkt), SurfaceSide::Left), Vec::new());
            assert_eq!(poles(polygon.clone()), [false, false]);
            Shape::Polygon(polygon)
        });
        let union = Shape::geometry_collection(Vec::from(members)).unwrap();
        assert!(
            shape_encloses_pole_in_frame(&union, GeographicFrame::crs84(), ChartPole::North,)
                .unwrap()
        );
        assert!(
            !shape_encloses_pole_in_frame(&union, GeographicFrame::crs84(), ChartPole::South,)
                .unwrap()
        );
    }
}
