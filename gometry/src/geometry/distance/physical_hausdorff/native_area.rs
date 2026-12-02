//! Conservative source-cell covers of already-selected native face walks.
//!
//! These contours come from the source complex's selected faces, including its
//! computational patch interfaces. No raw ring winding, source noding or face
//! selection is performed here. Point membership belongs to the canonical
//! complex's query product, including periodic preimages and pole identity.

use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geometry::exact_point::exact_orientation_with_work;
use crate::geometry::interval::PI_UPPER;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{ExactRational, Point};
use crate::work::Unmetered;

/// Native rectangle enclosing a selected face or one of its search cells.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct NativeAreaBounds {
    pub(super) x: [f64; 2],
    pub(super) y: [f64; 2],
}

impl NativeAreaBounds {
    /// Native-coordinate proposal rectangle enclosing the stored source bounds.
    pub(in crate::geometry::distance) const fn from_bounds(
        bounds: crate::geometry::Bounds,
    ) -> Self {
        Self {
            x: [bounds.minx(), bounds.maxx()],
            y: [bounds.miny(), bounds.maxy()],
        }
    }

    pub(super) fn from_exact_endpoints(points: [[ExactRational; 2]; 2]) -> Result<Self> {
        let [start, end] = points;
        let [x0, y0] = [outward(&start[0])?, outward(&start[1])?];
        let [x1, y1] = [outward(&end[0])?, outward(&end[1])?];
        Ok(Self {
            x: [x0[0].min(x1[0]), x0[1].max(x1[1])],
            y: [y0[0].min(y1[0]), y0[1].max(y1[1])],
        })
    }

    pub(in crate::geometry::distance) const fn center(self) -> Point {
        Point::new_raw_xy(
            f64::midpoint(self.x[0], self.x[1]),
            f64::midpoint(self.y[0], self.y[1]),
        )
    }

    /// A physical cover about the evaluated native midpoint. Angular widths
    /// remain exact until the current measuring surface has scaled them.
    pub(in crate::geometry::distance) fn physical_radius(
        self,
        metric: &crate::crs::GeodesicMetric,
    ) -> Result<f64> {
        let frame = metric.frame;
        let center = self.center();
        let reach = |bounds: [f64; 2], center: f64, factor: f64| -> Result<ExactRational> {
            let center = ExactRational::from_f64(center);
            let left = center.try_subtract(&ExactRational::from_f64(bounds[0]))?;
            let right = ExactRational::from_f64(bounds[1]).try_subtract(&center)?;
            let extent = if left.try_cmp(&right)?.is_lt() {
                right
            } else {
                left
            };
            extent.try_product(&ExactRational::from_f64(factor))
        };
        let longitude = reach(self.x, center.x, frame.longitude().radians_per_unit())?;
        let latitude = reach(self.y, center.y, frame.latitude_radians_per_unit())?;
        // A meridian followed by a parallel supplies a route. Taking a shorter
        // physical longitude alias does not edit the literal source rectangle.
        let nearest_equator = if self.y[0] <= 0.0 && self.y[1] >= 0.0 {
            0.0
        } else {
            self.y[0].abs().min(self.y[1].abs())
        };
        let cosine = if nearest_equator >= frame.pole().abs() {
            0.0
        } else {
            ((nearest_equator * frame.latitude_radians_per_unit()).cos() + 4.0 * f64::EPSILON)
                .min(1.0)
        };
        let pi = ExactRational::from_f64(PI_UPPER);
        let longitude = if longitude.try_cmp(&pi)?.is_gt() {
            pi.clone()
        } else {
            longitude
        };
        let angle = latitude.try_add(&longitude.try_product(&ExactRational::from_f64(cosine))?)?;
        let angle = if angle.try_cmp(&pi)?.is_gt() {
            pi
        } else {
            angle
        };
        metric.exact_normal_displacement_upper(&angle)
    }

    /// Bound spherical distance from a point to every position in this rectangle.
    ///
    /// The straight longitude/latitude path has angular speed at most the
    /// Euclidean norm of its two coordinate rates. Retain both rates and the
    /// sphere radius exactly until the final square root, including when the
    /// angular extent itself is below binary64 range.
    pub(in crate::geometry::distance) fn spherical_distance_upper(
        self,
        metric: &crate::crs::GeodesicMetric,
        point: Point,
    ) -> Result<Option<f64>> {
        let Some(radius) = metric.spherical_radius() else {
            return Ok(None);
        };
        let longitude_unit = metric.frame.longitude().radians_per_unit().next_up();
        let latitude_unit = metric.frame.latitude_radians_per_unit().next_up();
        if !longitude_unit.is_finite() || !latitude_unit.is_finite() {
            return Ok(None);
        }
        let reach = |bounds: [f64; 2], coordinate: f64, unit: f64| -> Result<ExactRational> {
            let point = ExactRational::from_f64(coordinate);
            let zero = ExactRational::zero();
            let absolute = |value: ExactRational| {
                if value.sign() == ExactSign::Negative {
                    zero.try_subtract(&value)
                } else {
                    Ok(value)
                }
            };
            let first = absolute(ExactRational::from_f64(bounds[0]).try_subtract(&point)?)?;
            let last = absolute(ExactRational::from_f64(bounds[1]).try_subtract(&point)?)?;
            let extent = if first.try_cmp(&last)?.is_gt() {
                first
            } else {
                last
            };
            extent
                .try_product(&ExactRational::from_f64(unit))?
                .try_product(&ExactRational::from_f64(radius.get()))
        };
        let longitude = reach(self.x, point.x, longitude_unit)?;
        let latitude = reach(self.y, point.y, latitude_unit)?;
        let squared = longitude.try_square()?.try_add(&latitude.try_square()?)?;
        match squared.round_sqrt() {
            Ok(value) if value.is_finite() => Ok(Some(value.next_up())),
            Ok(_) => Ok(None),
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::ExactCoordinateOutOfRange
                    )
                ) =>
            {
                Ok(None)
            },
            Err(error) => Err(error),
        }
    }

    pub(in crate::geometry::distance) fn split(
        self,
        frame: GeographicFrame,
    ) -> Result<Option<[Self; 2]>> {
        let longitude = (self.x[1] - self.x[0]) * frame.longitude().radians_per_unit();
        let latitude = (self.y[1] - self.y[0]) * frame.latitude_radians_per_unit();
        let longitude_first = if longitude.total_cmp(&latitude).is_eq() {
            let exact_width = |bounds: [f64; 2], factor: f64| {
                ExactRational::from_f64(bounds[1])
                    .try_subtract(&ExactRational::from_f64(bounds[0]))?
                    .try_product(&ExactRational::from_f64(factor))
            };
            exact_width(self.x, frame.longitude().radians_per_unit())?
                .try_cmp(&exact_width(self.y, frame.latitude_radians_per_unit())?)?
                .is_gt()
        } else {
            longitude > latitude
        };
        let split_axis = |longitude: bool| {
            let mut children = [self; 2];
            let bounds = if longitude { self.x } else { self.y };
            let middle = f64::midpoint(bounds[0], bounds[1]);
            if !(middle > bounds[0] && middle < bounds[1]) {
                return None;
            }
            if longitude {
                children[0].x[1] = middle;
                children[1].x[0] = middle;
            } else {
                children[0].y[1] = middle;
                children[1].y[0] = middle;
            }
            Some(children)
        };
        Ok(split_axis(longitude_first).or_else(|| split_axis(!longitude_first)))
    }
}

/// Selected bounded native face contours, with their original exact positions.
///
/// Shells, holes and computational patch interfaces have already been composed
/// by the canonical owner. These edges nominate cells; they never decide point
/// membership or reclassify a selected face.
pub(super) struct NativeArea {
    edges: Vec<NativeCoverEdge>,
    pub(super) bounds: NativeAreaBounds,
}

struct NativeCoverEdge {
    points: [[ExactRational; 2]; 2],
    /// Canonical occupied/unoccupied interface, rather than a patch cut.
    boundary: bool,
}

impl NativeArea {
    /// Cover a native selection queried by its canonical owner.
    ///
    /// The cover rectangle is not additional boundary linework. Only the
    /// supplied physical interfaces nominate ambiguous cells; transparent cover
    /// guards must not keep empty cells alive along a whole world window.
    pub(super) fn from_edges_and_bounds(
        edges: Vec<[[ExactRational; 2]; 2]>,
        bounds: crate::geometry::Bounds,
    ) -> Self {
        Self {
            edges: edges
                .into_iter()
                .map(|points| NativeCoverEdge {
                    points,
                    boundary: true,
                })
                .collect(),
            bounds: NativeAreaBounds {
                x: [bounds.minx(), bounds.maxx()],
                y: [bounds.miny(), bounds.maxy()],
            },
        }
    }

    pub(super) fn from_cycles(
        cycles: impl IntoIterator<Item = Vec<[ExactRational; 2]>>,
    ) -> Result<Option<Self>> {
        Self::from_marked_cycles(
            cycles
                .into_iter()
                .map(|cycle| cycle.into_iter().map(|point| (point, true)).collect()),
        )
    }

    /// Side flags are supplied by the canonical face-selection owner.
    pub(super) fn from_marked_cycles(
        cycles: impl IntoIterator<Item = Vec<([ExactRational; 2], bool)>>,
    ) -> Result<Option<Self>> {
        let mut edges = Vec::new();
        let mut bounds: Option<NativeAreaBounds> = None;
        for cycle in cycles {
            if cycle.is_empty() {
                continue;
            }
            edges.reserve(cycle.len());
            for (point, _) in &cycle {
                let x = outward(&point[0])?;
                let y = outward(&point[1])?;
                bounds =
                    Some(
                        bounds.map_or(NativeAreaBounds { x, y }, |previous| NativeAreaBounds {
                            x: [previous.x[0].min(x[0]), previous.x[1].max(x[1])],
                            y: [previous.y[0].min(y[0]), previous.y[1].max(y[1])],
                        }),
                    );
            }
            for (start, end) in cycle
                .iter()
                .zip(cycle.iter().cycle().skip(1))
                .take(cycle.len())
            {
                edges.push(NativeCoverEdge {
                    points: [start.0.clone(), end.0.clone()],
                    boundary: start.1,
                });
            }
        }
        Ok(bounds.map(|bounds| Self { edges, bounds }))
    }

    /// Conservative source-cell admission from the same selected contours.
    ///
    /// A boundary-free rectangle has its center's selected face. Closed contour
    /// intersections remain eligible, including touches at a cell edge or corner.
    pub(super) fn may_intersect(
        &self,
        bounds: NativeAreaBounds,
        selected_center: bool,
    ) -> Result<bool> {
        use crate::geometry::topology::ExactChartPoint;

        if selected_center {
            return Ok(true);
        }
        let x = bounds.x.map(ExactRational::from_f64);
        let y = bounds.y.map(ExactRational::from_f64);
        for edge in &self.edges {
            let [start, end] = &edge.points;
            let (x0, x1) = ordered(&start[0], &end[0])?;
            let (y0, y1) = ordered(&start[1], &end[1])?;
            if x0.try_cmp(&x[1])?.is_gt()
                || x1.try_cmp(&x[0])?.is_lt()
                || y0.try_cmp(&y[1])?.is_gt()
                || y1.try_cmp(&y[0])?.is_lt()
            {
                continue;
            }
            // The segment and rectangle overlap in both coordinate axes.
            // The segment's supporting line is the remaining separating axis.
            let [min_x, max_x] = &x;
            let [min_y, max_y] = &y;
            let (high_x, low_x) = if end[1].try_cmp(&start[1])?.is_gt() {
                (min_x, max_x)
            } else {
                (max_x, min_x)
            };
            let (high_y, low_y) = if end[0].try_cmp(&start[0])?.is_gt() {
                (max_y, min_y)
            } else {
                (min_y, max_y)
            };
            let first = ExactChartPoint::from_rationals(start[0].clone(), start[1].clone());
            let last = ExactChartPoint::from_rationals(end[0].clone(), end[1].clone());
            let high = ExactChartPoint::from_rationals(high_x.clone(), high_y.clone());
            let low = ExactChartPoint::from_rationals(low_x.clone(), low_y.clone());
            let mut work = Unmetered;
            let high_side = exact_orientation_with_work(&first, &last, &high, &mut work)?;
            let low_side = exact_orientation_with_work(&first, &last, &low, &mut work)?;
            if high_side != ExactSign::Negative && low_side != ExactSign::Positive {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Nominate physical boundary images meeting a native query rectangle.
    ///
    /// False establishes absence of an occupied/unoccupied interface, not
    /// membership. The caller separately asks its canonical area query.
    pub(super) fn boundary_may_intersect(
        &self,
        bounds: NativeAreaBounds,
        frame: GeographicFrame,
    ) -> Result<bool> {
        let rectangle_y = bounds.y.map(ExactRational::from_f64);
        let rectangle_x = bounds.x.map(ExactRational::from_f64);
        for edge in self.edges.iter().filter(|edge| edge.boundary) {
            let [start, end] = &edge.points;
            let (y0, y1) = ordered(&start[1], &end[1])?;
            if y0.try_cmp(&rectangle_y[1])?.is_gt() || y1.try_cmp(&rectangle_y[0])?.is_lt() {
                continue;
            }
            let (x0, x1) = ordered(&start[0], &end[0])?;
            let low = rectangle_x[0].try_subtract(x1)?;
            let high = rectangle_x[1].try_subtract(x0)?;
            let (residual, _) = split_rational_native_site_with_work(
                &low,
                frame.longitude().period(),
                frame.longitude().half_period(),
                &mut Unmetered,
            )?;
            let offset = if residual.try_cmp(&ExactRational::zero())?.is_le() {
                ExactRational::zero().try_subtract(&residual)?
            } else {
                ExactRational::from_f64(frame.longitude().period()).try_subtract(&residual)?
            };
            if low.try_add(&offset)?.try_cmp(&high)?.is_le() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn ordered<'a>(
    left: &'a ExactRational,
    right: &'a ExactRational,
) -> Result<(&'a ExactRational, &'a ExactRational)> {
    Ok(if left.try_cmp(right)?.is_le() {
        (left, right)
    } else {
        (right, left)
    })
}

fn outward(value: &ExactRational) -> Result<[f64; 2]> {
    let rounded = value.round()?;
    let comparison = ExactRational::from_f64(rounded).try_cmp(value)?;
    Ok([
        if comparison.is_gt() {
            rounded.next_down()
        } else {
            rounded
        },
        if comparison.is_lt() {
            rounded.next_up()
        } else {
            rounded
        },
    ])
}

#[cfg(test)]
mod tests {
    use super::{ExactRational, NativeArea, NativeAreaBounds};
    use crate::geometry::distance::physical_point::point_distance;

    #[test]
    fn spherical_rectangle_distance_covers_tiny_and_oblique_positions() {
        use crate::geographic::GeographicFrame;
        use crate::geometry::Point;

        let frame = GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("sphere", frame, 1e308, 0.0, None).unwrap();
        let width = f64::from_bits(80);
        let cases = [
            (
                NativeAreaBounds {
                    x: [0.0, width],
                    y: [0.0, width],
                },
                Point::new_raw_xy(width * 0.5, width * 0.5),
            ),
            (
                NativeAreaBounds {
                    x: [10.0, 10.5],
                    y: [60.0, 60.25],
                },
                Point::new_raw_xy(9.5, 60.1),
            ),
        ];
        for (bounds, center) in cases {
            let upper = bounds
                .spherical_distance_upper(&metric, center)
                .unwrap()
                .unwrap();
            for x in [
                bounds.x[0],
                f64::midpoint(bounds.x[0], bounds.x[1]),
                bounds.x[1],
            ] {
                for y in [
                    bounds.y[0],
                    f64::midpoint(bounds.y[0], bounds.y[1]),
                    bounds.y[1],
                ] {
                    let distance =
                        point_distance(&metric, center, Point::new_raw_xy(x, y)).unwrap();
                    assert!(distance <= upper, "{distance} > {upper}");
                }
            }
        }
        let expected = (width * 1e308) * (std::f64::consts::PI / 360.0) * 2.0_f64.sqrt();
        let upper = cases[0]
            .0
            .spherical_distance_upper(&metric, cases[0].1)
            .unwrap()
            .unwrap();
        assert!((upper / expected - 1.0).abs() < 1e-12);
    }

    #[test]
    fn source_cells_retain_closed_contour_contacts() {
        for extent in [2.0, f64::from_bits(4096)] {
            for reverse in [false, true] {
                let mut cycle = [[0.0, 0.0], [extent, 0.0], [0.0, extent]]
                    .map(|point| point.map(ExactRational::from_f64))
                    .to_vec();
                if reverse {
                    cycle.reverse();
                }
                let area = NativeArea::from_cycles([cycle]).unwrap().unwrap();
                // Each center is outside; a closed cell still touches the
                // source along an edge, at a corner, or on a zero-width cell.
                for (contact, x, y) in [
                    ("edge", [extent * 0.25, extent * 0.5], [-extent * 0.5, 0.0]),
                    ("corner", [extent * 0.5, extent], [extent * 0.5, extent]),
                    ("zero-width", [extent * 0.5, extent * 0.5], [
                        extent * 0.5,
                        extent * 0.75,
                    ]),
                ] {
                    assert!(
                        area.may_intersect(NativeAreaBounds { x, y }, false)
                            .unwrap(),
                        "{contact}, extent={extent}, reverse={reverse}"
                    );
                }
            }
        }
    }
}
