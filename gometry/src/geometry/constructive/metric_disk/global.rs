//! Global round disks from their selected-surface distance field.
//!
//! Rectangles partition the native geographic parameter domain. Complete
//! metric covers classify them without following a post-cut exponential
//! wavefront. Derived drawings remove internal interfaces before publication;
//! only accepted complete geometry spends final coordinate credit.

use super::{DiskAccuracy, DiskPolicy, DiskRadius};
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::clearance::{ClearanceObjective as _, ClearanceSampleBounds};
use crate::geometry::distance::CirclePointTarget;
use crate::geometry::space::GeometryModel;
use crate::geometry::{
    ChartMetric as _, ExpansionBudget, GeodesicMetric as _, GeometryErrorKind, Point, Shape,
};

mod drawing;

/// A closed native-coordinate rectangle, with source branches held by its bounds.
#[derive(Clone, Copy)]
pub(super) struct GeographicCell {
    pub(super) longitude: [f64; 2],
    pub(super) latitude: [f64; 2],
}

/// One fixed-center field evaluation and complete cell distance-field variation.
struct SampledCell {
    cell: GeographicCell,
    sample: ClearanceSampleBounds,
    /// Longitude and latitude field-variation contributions, in working metres.
    axes: [f64; 2],
}

/// A complete accepted image and the raster scale that produced it.
struct Candidate {
    shape: Shape,
    resolution: f64,
}

/// Complete distance-field classification; uncertainty remains refinable.
#[derive(Clone, Copy, Eq, PartialEq)]
enum CellSide {
    Inside,
    Outside,
    Mixed,
}

impl GeographicCell {
    const fn center(self) -> Point {
        Point::new_raw_xy(
            self.longitude[0].midpoint(self.longitude[1]),
            self.latitude[0].midpoint(self.latitude[1]),
        )
    }

    /// Positive native traversal; pole/seam equivalence belongs to the drawing.
    pub(super) const fn corners(self) -> [Point; 4] {
        let [west, east] = self.longitude;
        let [south, north] = self.latitude;
        [
            Point::new_raw_xy(west, south),
            Point::new_raw_xy(east, south),
            Point::new_raw_xy(east, north),
            Point::new_raw_xy(west, north),
        ]
    }

    fn contains(self, point: Point) -> bool {
        self.longitude[0] <= point.x
            && point.x <= self.longitude[1]
            && self.latitude[0] <= point.y
            && point.y <= self.latitude[1]
    }

    fn split(self, preferred: usize) -> Option<[Self; 2]> {
        for axis in [preferred, preferred ^ 1] {
            let bounds = if axis == 0 {
                self.longitude
            } else {
                self.latitude
            };
            let middle = bounds[0].midpoint(bounds[1]);
            if middle <= bounds[0] || middle >= bounds[1] {
                continue;
            }
            let mut children = [self; 2];
            if axis == 0 {
                children[0].longitude[1] = middle;
                children[1].longitude[0] = middle;
            } else {
                children[0].latitude[1] = middle;
                children[1].latitude[0] = middle;
            }
            return Some(children);
        }
        None
    }
}

impl SampledCell {
    fn new(
        cell: GeographicCell,
        target: &mut CirclePointTarget<'_>,
        work: &mut ExpansionBudget,
    ) -> Result<Self> {
        let center = cell.center();
        let metric = target.metric;
        let mut longitude = 0.0_f64;
        // Rotation about the measuring surface's axis fixes a polar target.
        // Every site can therefore move to this cell's center meridian without
        // changing its distance to that target. Paying for the parallel motion
        // would refine an invariant field into an unnecessary two-dimensional mesh.
        let polar = crate::geographic::Latitude::from_admitted(metric.frame, target.point.y)
            .chart_pole(metric.frame)
            .is_some();
        if !polar {
            for endpoint in cell.longitude {
                let delta = crate::geometry::ExactDyadic::from_f64(endpoint)
                    .try_subtract(crate::geometry::ExactDyadic::from_f64(center.x))?
                    .abs();
                let global = crate::geometry::round_nonnegative_distance(
                    delta
                        .try_product(&crate::geometry::ExactDyadic::from_f64(
                            metric.frame.longitude().radians_per_unit(),
                        ))?
                        .try_product(&crate::geometry::ExactDyadic::from_f64(metric.geodesic.a))?,
                )?
                .next_up();
                let edge = crate::crs::ChartEdge::new(
                    center,
                    Point::new_raw_xy(endpoint, center.y),
                    metric.frame,
                )?;
                // The cover follows the parallel at the cell center, then a
                // meridian. The stable chart differential owns N(phi)*cos(phi) and
                // retained angular rates; a*dλ is only the coefficient fallback.
                let speed = metric.chart_edge_differential(&edge, 0.5).speed;
                let bound = if center.y.abs() >= metric.frame.pole() {
                    0.0
                } else if speed.is_finite() && speed > 0.0 {
                    (speed + metric.point_distance_policy(speed).backend_floor())
                        .next_up()
                        .min(global)
                } else {
                    global
                };
                longitude = longitude.max(bound);
            }
        }
        // Otherwise a parallel at the center followed by a meridian reaches
        // every site within this sum. The polar case needs only the meridian:
        // rotation preserves the field, not the cell's geometric diameter.
        let mut latitude = 0.0_f64;
        let mut meridian = CirclePointTarget {
            metric,
            point: center,
        };
        for endpoint in cell.latitude {
            let point = Point::new_raw_xy(center.x, endpoint);
            latitude = latitude.max(meridian.evaluate(point, None, work)?.bounds.upper);
        }
        let sample = target.evaluate(center, None, work)?.bounds;
        Ok(Self {
            cell,
            sample,
            axes: [longitude, latitude],
        })
    }

    /// Complete distance-field variation about the sampled center value.
    fn radius(&self) -> f64 {
        (self.axes[0] + self.axes[1]).next_up()
    }

    /// Field uncertainty over this complete cell.
    ///
    /// A mixed cell's upper distance is at most the threshold plus twice its
    /// cover radius and the point owner's bound width. Conversely, moving that
    /// far inward along a minimizing radial geodesic reaches an inside cell.
    /// Thus this controls point-ball raster error even at a cut locus; a general
    /// implicit field would require a separate inverse-conditioning argument.
    fn uncertainty(&self) -> f64 {
        let width = (self.sample.upper - self.sample.lower).next_up();
        (2.0 * self.radius() + width).next_up()
    }

    fn side(&self, threshold: f64) -> CellSide {
        if (self.sample.upper + self.radius()).next_up() <= threshold {
            CellSide::Inside
        } else if (self.sample.lower - self.radius()).next_down() > threshold {
            CellSide::Outside
        } else {
            CellSide::Mixed
        }
    }
}

/// Realize a positive finite disk without restricting it to a normal domain.
///
/// Values are normalized only for evaluation, not for retained-radius state.
/// A complete side-correct candidate survives optional work exhaustion. Full
/// is published only when the original threshold covers every complete cell.
pub(super) fn realize(
    center: Point,
    radius: DiskRadius,
    metric: &GeodesicMetric,
    model: GeometryModel,
    accuracy: DiskAccuracy,
    policy: DiskPolicy,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let working = metric.unit_surface();
    let value = radius.scaled(1.0);
    if value <= 0.0 || !value.is_finite() {
        return Err(GeometryErrorKind::unrepresentable_output("metric disk"));
    }
    let displayed = DiskRadius::from_parts(value, 0)?;
    let full_threshold = if displayed.compare(radius).is_gt() {
        value.next_down()
    } else {
        value
    };
    let radius_roundoff = crate::geometry::round_nonnegative_distance(
        radius
            .temporary_dyadic()
            .try_subtract(displayed.temporary_dyadic())?
            .abs(),
    )?;
    let mut objective = CirclePointTarget {
        metric: &working,
        point: center,
    };
    let image_center = if matches!(model, GeometryModel::Planar) {
        center
    } else {
        Point::new_raw_xy(
            working
                .frame
                .longitude()
                .canonicalize(center.x)
                .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
                .get(),
            center.y,
        )
    };
    let mut cells = roots(center, &working, model)?
        .into_iter()
        .map(|cell| SampledCell::new(cell, &mut objective, budget))
        .collect::<Result<Vec<_>>>()?;
    let mut margin = 0.0;
    let mut best: Option<Candidate> = None;
    let mut outside = value;
    loop {
        let threshold = match policy {
            DiskPolicy::Inscribed => (value - margin).next_down().max(0.0),
            DiskPolicy::Enclosing => (value + margin).next_up(),
        };
        let target = positional_target(&cells, threshold, radius, metric, accuracy)?;
        let maximum = cells
            .iter()
            .filter(|cell| cell.side(threshold) == CellSide::Mixed)
            .map(SampledCell::radius)
            .fold(0.0_f64, f64::max);
        outside = cells
            .iter()
            .fold(outside, |lower, cell| lower.max(cell.sample.lower));
        let mut accepted = false;
        let selected: Vec<_> = cells
            .iter()
            .filter(|cell| match policy {
                DiskPolicy::Inscribed => cell.side(threshold) == CellSide::Inside,
                DiskPolicy::Enclosing => cell.side(threshold) != CellSide::Outside,
            })
            .map(|cell| cell.cell)
            .collect();
        let proved_full = cells
            .iter()
            .all(|cell| cell.side(full_threshold) == CellSide::Inside);
        let proper = selected.len() != cells.len()
            && selected.iter().any(|cell| cell.contains(image_center));
        if proved_full || proper {
            let proposal = drawing::publish(
                &selected,
                center,
                &working,
                model,
                proved_full,
                target * 0.25,
                budget,
            )?;
            if let Some(proposal) = proposal {
                let count = coordinate_count(&proposal.shape);
                if budget.check_additional(count).is_ok() {
                    let reserve = best
                        .as_ref()
                        .map_or(count, |best| count.max(coordinate_count(&best.shape)));
                    let violation = drawing::side_violation(
                        &proposal.shape,
                        center,
                        radius,
                        &working,
                        model,
                        policy,
                        target,
                        reserve,
                        budget,
                    )?;
                    if violation == 0.0 {
                        let uncertainty = cells
                            .iter()
                            .filter(|cell| cell.side(threshold) == CellSide::Mixed)
                            .map(SampledCell::uncertainty)
                            .fold(0.0_f64, f64::max);
                        let shift = (threshold - value).abs().next_up();
                        let resolution = if proved_full {
                            0.0
                        } else {
                            (uncertainty + shift + radius_roundoff + proposal.deviation).next_up()
                        };
                        if best
                            .as_ref()
                            .is_none_or(|best| resolution < best.resolution)
                        {
                            best = Some(Candidate {
                                shape: proposal.shape,
                                resolution,
                            });
                        }
                        accepted = true;
                    } else if violation.is_finite() {
                        let proposed = (margin + 2.0 * violation).next_up();
                        margin = match policy {
                            DiskPolicy::Inscribed => proposed.min(value * 0.5),
                            // A known exterior witness must stay exterior:
                            // approximation cannot erase a proper excluded cap.
                            DiskPolicy::Enclosing => proposed.min((outside - value).max(0.0) * 0.5),
                        };
                    }
                }
            }
        }
        if best.as_ref().is_some_and(|best| best.resolution <= target) {
            break;
        }
        let reserve = best
            .as_ref()
            .map_or(4, |best| coordinate_count(&best.shape));
        let width = if accepted {
            (maximum * 0.5).max(target * 0.25)
        } else {
            maximum * 0.5
        };
        let progress = budget.with_reserved(reserve, |work| {
            refine(&mut cells, threshold, width, &mut objective, work)
        })?;
        if !progress {
            break;
        }
        if accepted {
            // The accepted image remains available while a finer mesh retries
            // a smaller mapping allowance against the unchanged original ball.
            margin *= 0.5;
        }
    }
    let Some(best) = best else {
        return Err(GeometryErrorKind::message(
            "metric disk could not resolve the required one-sided native publication",
        ));
    };
    budget.add(coordinate_count(&best.shape))?;
    Ok(best.shape)
}

fn roots(
    center: Point,
    metric: &GeodesicMetric,
    model: GeometryModel,
) -> Result<Vec<GeographicCell>> {
    let half = metric.frame.longitude().half_period();
    let origin = if matches!(model, GeometryModel::Planar) {
        center.x
    } else {
        0.0
    };
    let longitude = [origin - half, origin + half];
    if !longitude[0].is_finite() || !longitude[1].is_finite() || longitude[0] >= longitude[1] {
        return Err(GeometryErrorKind::unrepresentable_output("metric disk"));
    }
    let middle = longitude[0].midpoint(longitude[1]);
    let knots = [
        longitude[0],
        longitude[0].midpoint(middle),
        middle,
        middle.midpoint(longitude[1]),
        longitude[1],
    ];
    let pole = metric.frame.pole();
    let mut result = Vec::with_capacity(8);
    for longitude in knots.array_windows::<2>() {
        for latitude in [[-pole, 0.0], [0.0, pole]] {
            result.push(GeographicCell {
                longitude: *longitude,
                latitude,
            });
        }
    }
    Ok(result)
}

/// Estimate automatic boundary scale from the active distance-field front.
///
/// Field variation pads its sample-center spread. This accuracy scale supplies
/// neither a geometric cell enclosure nor source-domain admission.
fn positional_target(
    cells: &[SampledCell],
    threshold: f64,
    radius: DiskRadius,
    metric: &GeodesicMetric,
    accuracy: DiskAccuracy,
) -> Result<f64> {
    if !matches!(accuracy, DiskAccuracy::Circle) {
        return accuracy.working_tolerance(radius, radius, metric.geodesic.a, 1.0);
    }
    let mut mixed = cells
        .iter()
        .filter(|cell| cell.side(threshold) == CellSide::Mixed);
    let scale = mixed.next().map_or_else(
        || radius.scaled(1.0),
        |first| {
            let anchor = first.cell.center();
            let working = metric.unit_surface();
            (0.5 * mixed.fold(first.radius(), |extent, cell| {
                extent.max(working.segment_length(anchor, cell.cell.center()) + cell.radius())
            }))
            .min(radius.scaled(1.0))
            .max(0.0)
        },
    );
    let boundary = DiskRadius::from_parts(scale, 0)?;
    accuracy.working_tolerance(radius, boundary, metric.geodesic.a, 1.0)
}

fn refine(
    cells: &mut Vec<SampledCell>,
    threshold: f64,
    width: f64,
    objective: &mut CirclePointTarget<'_>,
    work: &mut ExpansionBudget,
) -> Result<bool> {
    let mut next = Vec::with_capacity(cells.len());
    let mut progress = false;
    for cell in std::mem::take(cells) {
        if cell.side(threshold) == CellSide::Mixed
            && cell.radius() >= width
            && work.remaining() >= 2
            && let Some(children) = cell.cell.split(usize::from(cell.axes[1] > cell.axes[0]))
        {
            work.add(2)?;
            for child in children {
                next.push(SampledCell::new(child, objective, work)?);
            }
            progress = true;
        } else {
            next.push(cell);
        }
    }
    *cells = next;
    Ok(progress)
}

fn coordinate_count(shape: &Shape) -> usize {
    let mut count = 0_usize;
    shape.for_each_point(|_| count = count.saturating_add(1));
    count
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::ScalarGeographicView;
    use crate::geometry::topology::ExactGeographicTopology;

    #[rstest::rstest]
    #[case::polar_target(Point::new_raw_xy(0.0, 90.0), true)]
    #[case::opposite_polar_target(Point::new_raw_xy(0.0, -90.0), true)]
    #[case::ordinary_near_pole(Point::new_raw_xy(0.0, 90.0_f64.next_down()), false)]
    #[case::ordinary_target(Point::new_raw_xy(0.0, 0.0), false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn polar_cell_field_cover_keeps_only_actual_distance_variation(
        #[case] point: Point,
        #[case] polar: bool,
    ) {
        let metric =
            GeodesicMetric::from_model(&crate::crs::metric_model(Some("OGC:CRS84")).unwrap())
                .unwrap()
                .unit_surface();
        let cell = GeographicCell {
            longitude: [-180.0, -90.0],
            latitude: [-89.92, -89.90],
        };
        let mut target = CirclePointTarget {
            metric: &metric,
            point,
        };
        let cell = SampledCell::new(
            cell,
            &mut target,
            &mut ExpansionBudget::new("metric disk", "tolerance"),
        )
        .unwrap();
        let pole_distance =
            metric.segment_length(cell.cell.center(), Point::new_raw_xy(0.0, -90.0));
        // At this near-polar latitude a 45-degree parallel step is shorter
        // than the meridian to the pole. An equatorial a*dλ cover is not.
        assert!(cell.axes[0] < pole_distance);
        if polar {
            assert_eq!(cell.axes[0], 0.0);
        } else {
            assert!(cell.axes[0] > 0.0);
        }
        assert!(cell.axes[1] > 0.0);
        for corner in cell.cell.corners() {
            let distance = metric.segment_length(point, corner);
            assert!(distance >= cell.sample.lower - cell.radius());
            assert!(distance <= cell.sample.upper + cell.radius());
            if !polar {
                assert!(metric.segment_length(cell.cell.center(), corner) <= cell.radius());
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn near_full_polar_disk_reaches_circle_boundary_scale_quality() {
        let metric =
            GeodesicMetric::from_model(&crate::crs::metric_model(Some("OGC:CRS84")).unwrap())
                .unwrap();
        let north = Point::new_raw_xy(0.0, 90.0);
        let south = Point::new_raw_xy(0.0, -90.0);
        let cap = 10_000.0;
        let radius = DiskRadius::from_ratio(
            metric.segment_length(north, south) - cap,
            metric.geodesic.a,
            DiskPolicy::Inscribed,
        )
        .unwrap();
        let mut work = ExpansionBudget::new("circle.to_polygon", "tolerance");
        let shape = realize(
            north,
            radius,
            &metric,
            GeometryModel::Chart,
            DiskAccuracy::Circle,
            DiskPolicy::Inscribed,
            &mut work,
        )
        .unwrap();
        let Shape::Polygon(polygon) = &shape else {
            panic!("a proper polar disk must retain a Polygon");
        };
        assert!(!polygon.is_full());
        let view = ScalarGeographicView::try_new(metric.frame, &shape).unwrap();
        let topology =
            ExactGeographicTopology::from_views(metric.frame, std::iter::once(view)).unwrap();
        assert_eq!(
            topology.locate_point(north).unwrap().area,
            crate::geometry::Loc::Interior
        );
        assert_eq!(
            topology.locate_point(south).unwrap().area,
            crate::geometry::Loc::Exterior
        );
        let target = cap * (1.0 - (std::f64::consts::PI / 64.0).cos());
        // The chart cell boundary consists of parallels and meridians. Distance
        // from the pole is constant on a parallel and monotone on a meridian,
        // so endpoint errors bound the complete returned boundary here.
        for point in polygon.rings().flat_map(|ring| ring.coords().iter()) {
            let error = (metric.segment_length(south, point) - cap).abs();
            assert!(
                error <= target,
                "boundary error {error} exceeds {target} metres"
            );
        }
    }
}
