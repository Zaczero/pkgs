//! Bounds and one-sided support checks for spherical envelope boundaries.
//!
//! Shape bounds consume canonical selected support and its admitted rays.
//! Rectangle construction supplies boundary orientation and source latitude
//! to the one-sided checks; neither path infers selection from rounded rings.

use std::cmp::Ordering;

use crate::error::Result;
use crate::geographic::{
    CanonicalLongitude, CircularInterval, GeodeticPole, GeographicFrame, Latitude,
    union_circular_intervals,
};
use crate::geometry::graph::ArealLayout;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::space::ReinterpretationAdmission;
use crate::geometry::topology::SelectedSphericalComplex;
use crate::geometry::{Bounds, ExactDyadic, ExactRational, GeometryErrorKind, Point, Shape};

/// Bounds of the occupied spherical support in the source frame's native units.
///
/// Longitude can cross the frame seam, represented by `minx > maxx`. Empty
/// support returns `None`; Full and a selected areal interior containing a
/// pole include the whole longitude period. Invalid geographic coordinates
/// and undefined antipodal edges are rejected before support construction.
pub(crate) fn spherical_shape_bounds(
    shape: &Shape,
    frame: GeographicFrame,
) -> Result<Option<Bounds>> {
    let mut support = SphericalBounds::new(frame);
    support.include(shape)?;
    Ok(support.finish())
}

/// Occupied longitude contributions and latitude extrema of independently
/// admitted spherical shapes. Delay choosing a circular hull until all rows
/// have contributed; neither intermediate hulls nor cross-row noding are needed.
pub(crate) struct SphericalBounds {
    frame: GeographicFrame,
    intervals: Vec<CircularInterval>,
    latitude: Option<(f64, f64)>,
    full_longitude: bool,
}

impl SphericalBounds {
    pub(crate) const fn new(frame: GeographicFrame) -> Self {
        Self {
            frame,
            intervals: Vec::new(),
            latitude: None,
            full_longitude: false,
        }
    }

    /// Include one complete shape. Even a saturated result still admits the
    /// later shape, so an undefined arc cannot be hidden by earlier Full support.
    pub(crate) fn include(&mut self, shape: &Shape) -> Result<()> {
        self.include_with_poles(shape).map(|_| ())
    }

    /// Include this shape and report its physical pole membership (north,
    /// south). An arc's outward-rounded bound can equal a pole it misses.
    pub(crate) fn include_with_poles(&mut self, shape: &Shape) -> Result<[bool; 2]> {
        if shape.is_empty() {
            return Ok([false; 2]);
        }
        ReinterpretationAdmission::Spherical(self.frame).row(shape.into())?;
        if let Shape::Point(point) = shape {
            let y = Latitude::from_admitted(self.frame, point.y).get();
            self.include_latitude(y, y);
            self.include_longitude(point.x)?;
            return Ok([GeodeticPole::North, GeodeticPole::South]
                .map(|pole| y.to_bits() == self.frame.native_latitude_pole(pole).to_bits()));
        }
        let complex = SelectedSphericalComplex::build(shape, self.frame)?;
        self.include_selected(&complex)
    }

    fn include_latitude(&mut self, min: f64, max: f64) {
        self.latitude = Some(
            self.latitude
                .map_or((min, max), |old| (old.0.min(min), old.1.max(max))),
        );
    }

    fn include_longitude(&mut self, x: f64) -> Result<CanonicalLongitude> {
        let longitude = self
            .frame
            .longitude()
            .canonicalize(x)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        self.include_interval(CircularInterval::point(longitude));
        Ok(longitude)
    }

    fn include_interval(&mut self, interval: CircularInterval) {
        if !self.full_longitude {
            self.intervals.push(interval);
        }
    }

    fn include_full_longitude(&mut self) {
        self.full_longitude = true;
        self.intervals.clear();
    }

    /// A meridian missing the boundary is either entirely selected between
    /// the poles or entirely outside. Only when both poles are on the boundary
    /// can such meridians be selected without a pole in the interior. In that
    /// case one pole's incident sectors suffice to complete the projection.
    fn include_north_sectors(&mut self, rays: &mut [(CanonicalLongitude, bool)]) {
        // The selected face is on each dart's left: at physical north a
        // departure opens a sector eastward. Pair in angular order, not by
        // boundary walk (a touching component can have several cycles).
        rays.sort_unstable_by(|a, b| a.0.get().total_cmp(&b.0.get()));
        for (&(start, departing), &(end, _)) in rays.iter().zip(rays.iter().cycle().skip(1)) {
            if departing == self.frame.orientation().longitude_east() {
                self.include_interval(CircularInterval::from_endpoints(start, end));
            }
        }
    }

    #[expect(
        clippy::float_cmp,
        reason = "admitted native pole coordinates have exact frame identity"
    )]
    fn include_selected(&mut self, complex: &SelectedSphericalComplex) -> Result<[bool; 2]> {
        let frame = self.frame;
        let layout = complex.selected_layout();
        let axis = frame.longitude();
        let north = frame.native_latitude_pole(GeodeticPole::North);
        let south = frame.native_latitude_pole(GeodeticPole::South);
        let boundaries = match &layout.areal {
            ArealLayout::Full => {
                self.include_latitude(south.min(north), south.max(north));
                self.include_full_longitude();
                return Ok([true; 2]);
            },
            ArealLayout::Boundaries(walks) => &walks[..],
            ArealLayout::Empty => &[],
        };

        let [north_covered, south_covered] = complex.covered_poles()?;
        let mut north_rays = Vec::new();
        let mut north_on_boundary = false;
        let mut south_on_boundary = false;
        let mut north_on_residual = false;
        let mut south_on_residual = false;
        for (covered, pole) in [(north_covered, north), (south_covered, south)] {
            if covered {
                self.include_latitude(pole, pole);
            }
        }

        let darts = boundaries
            .iter()
            .flat_map(|(_, walk)| walk.darts().iter().map(|&dart| (dart, true)))
            .chain(
                layout
                    .lines
                    .iter()
                    .flat_map(|walk| walk.darts().iter().map(|&dart| (dart, false))),
            );
        for (dart, areal_boundary) in darts {
            let [start, end] = complex.span(dart).nodes().map(|node| {
                let ([x, y], _) = complex.node(node);
                Point::new_raw_xy(x, Latitude::from_admitted(frame, y).get())
            });
            let arc =
                spherical_arc_latitude_bounds(frame, start, end, |point| complex.site_ray(point))?;
            self.include_latitude(arc.min_y, arc.max_y);
            if arc.reaches_pole {
                if areal_boundary {
                    north_on_boundary |= arc.min_y == north || arc.max_y == north;
                    south_on_boundary |= arc.min_y == south || arc.max_y == south;
                } else {
                    north_on_residual |= arc.min_y == north || arc.max_y == north;
                    south_on_residual |= arc.min_y == south || arc.max_y == south;
                }
                // A pole has no longitude of its own. A pole-reaching great-circle
                // arc occupies the meridian(s) of its non-pole endpoints.
                let at_north = arc.min_y == north || arc.max_y == north;
                for (endpoint, departing) in [(start, false), (end, true)] {
                    if endpoint.y != north && endpoint.y != south {
                        let longitude = self.include_longitude(endpoint.x)?;
                        // A span through the pole contributes both incidences.
                        if areal_boundary && at_north && south_covered {
                            north_rays.push((longitude, departing));
                        }
                    }
                }
            } else {
                let connection = axis
                    .chart_connection(start.x, end.x)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                self.include_interval(CircularInterval::from_chart_connection(connection));
            }
        }
        for &node in &layout.points {
            let ([x, y], _) = complex.node(node);
            let y = Latitude::from_admitted(frame, y).get();
            north_on_residual |= y == north;
            south_on_residual |= y == south;
            self.include_latitude(y, y);
            self.include_longitude(x)?;
        }
        let full_longitude = !boundaries.is_empty()
            && ((north_covered && !north_on_boundary && !north_on_residual)
                || (south_covered && !south_on_boundary && !south_on_residual));
        if full_longitude {
            self.include_full_longitude();
        } else if north_on_boundary && south_on_boundary {
            self.include_north_sectors(&mut north_rays);
        }
        Ok([north_covered, south_covered])
    }

    /// Reduce exactly once, after collecting the occupied intervals.
    pub(crate) fn finish(self) -> Option<Bounds> {
        let (min_y, max_y) = self.latitude?;
        let axis = self.frame.longitude();
        let longitude = if self.full_longitude {
            CircularInterval::Full
        } else {
            union_circular_intervals(axis, &self.intervals)
        };
        let (min_x, max_x) = match longitude {
            CircularInterval::Empty => return None,
            CircularInterval::Full => (-axis.half_period(), axis.half_period()),
            arc @ CircularInterval::Arc { .. } => arc
                .west_east()
                .expect("an arc retains its canonical endpoints"),
        };
        Some(Bounds::new_raw(min_x, min_y, max_x, max_y))
    }
}

fn product(left: f64, right: f64) -> Result<ExactDyadic> {
    ExactDyadic::from_f64(left).try_product(&ExactDyadic::from_f64(right))
}

fn square(value: &ExactDyadic) -> Result<ExactDyadic> {
    value.try_product(value)
}

fn squared_horizontal(ray: [f64; 3]) -> Result<ExactDyadic> {
    product(ray[0], ray[0])?.try_add(product(ray[1], ray[1])?)
}

fn directed_normal(start: [f64; 3], end: [f64; 3]) -> Result<[ExactDyadic; 3]> {
    Ok([
        product(start[1], end[2])?.try_subtract(product(start[2], end[1])?)?,
        product(start[2], end[0])?.try_subtract(product(start[0], end[2])?)?,
        product(start[0], end[1])?.try_subtract(product(start[1], end[0])?)?,
    ])
}

fn normal_is_zero(normal: &[ExactDyadic; 3]) -> bool {
    normal
        .iter()
        .all(|component| matches!(component.sign(), ExactSign::Zero))
}

fn latitude_derivative(normal: &[ExactDyadic; 3], ray: [f64; 3]) -> Result<ExactDyadic> {
    let east = normal[0].try_product(&ExactDyadic::from_f64(ray[1]))?;
    let west = normal[1].try_product(&ExactDyadic::from_f64(ray[0]))?;
    east.try_subtract(west)
}

fn extremum_within_latitude(normal: &[ExactDyadic; 3], reference: [f64; 3]) -> Result<bool> {
    let normal_horizontal = square(&normal[0])?.try_add(square(&normal[1])?)?;
    let lhs = normal_horizontal.try_product(&squared_horizontal(reference)?)?;
    let rhs = square(&normal[2])?.try_product(&product(reference[2], reference[2])?)?;
    Ok(!matches!(
        lhs.try_subtract(rhs)?.sign(),
        ExactSign::Positive
    ))
}

/// Native-axis latitude bounds for one represented spherical minor arc.
pub(crate) struct SphericalArcLatitudeBounds {
    /// Lowest native latitude coordinate reached by the arc.
    pub(crate) min_y: f64,
    /// Highest native latitude coordinate reached by the arc.
    pub(crate) max_y: f64,
    /// Whether its represented support reaches either geographic pole.
    pub(crate) reaches_pole: bool,
}

/// Bound the complete represented minor arc, including interior latitude extrema.
///
/// `ray` must be the spherical topology owner's publication codec. The caller
/// admits the original source edge and conditions near-antipodal fragments
/// before invoking this represented-arc operation. A zero normal is a
/// collapsed represented fragment and contributes its endpoint coordinates.
#[expect(
    clippy::float_cmp,
    reason = "represented pole coordinates carry exact native-frame identity"
)]
pub(crate) fn spherical_arc_latitude_bounds(
    frame: GeographicFrame,
    start: Point,
    end: Point,
    ray: impl Fn(Point) -> Result<[f64; 3]>,
) -> Result<SphericalArcLatitudeBounds> {
    let start = start.with_xy_raw(start.x, Latitude::from_admitted(frame, start.y).get());
    let end = end.with_xy_raw(end.x, Latitude::from_admitted(frame, end.y).get());
    let a = ray(start)?;
    let b = ray(end)?;
    let normal = directed_normal(a, b)?;
    let mut min_y = start.y.min(end.y);
    let mut max_y = start.y.max(end.y);
    let north = frame.native_latitude_pole(GeodeticPole::North);
    let south = frame.native_latitude_pole(GeodeticPole::South);
    let mut reaches_pole = start.y == north || start.y == south || end.y == north || end.y == south;
    if !normal_is_zero(&normal) {
        let start_derivative = latitude_derivative(&normal, a)?.sign();
        let end_derivative = latitude_derivative(&normal, b)?.sign();
        for northward in [true, false] {
            let interior = if northward {
                matches!(start_derivative, ExactSign::Positive)
                    && matches!(end_derivative, ExactSign::Negative)
            } else {
                matches!(start_derivative, ExactSign::Negative)
                    && matches!(end_derivative, ExactSign::Positive)
            };
            if !interior {
                continue;
            }
            let latitude = outward_extremum_latitude(frame, start.x, &normal, northward, &ray)?;
            min_y = min_y.min(latitude);
            max_y = max_y.max(latitude);
            reaches_pole |= normal[2].is_zero();
        }
    }
    Ok(SphericalArcLatitudeBounds {
        min_y,
        max_y,
        reaches_pole,
    })
}

/// Propose a great-circle extremum and move its represented latitude outward
/// until the exact support predicate accepts it.
#[expect(
    clippy::float_cmp,
    reason = "an exact half-pi proposal selects the native pole representation"
)]
fn outward_extremum_latitude(
    frame: GeographicFrame,
    longitude: f64,
    normal: &[ExactDyadic; 3],
    northward: bool,
    ray: &impl Fn(Point) -> Result<[f64; 3]>,
) -> Result<f64> {
    let scale = normal
        .iter()
        .map(|component| component.clone().abs())
        .max_by(ExactDyadic::cmp)
        .expect("a nonzero normal has components");
    let scale = ExactRational::from_dyadic(scale);
    let normalize = |value: &ExactDyadic| {
        ExactRational::from_dyadic(value.clone())
            .try_quotient(&scale)?
            .round()
    };
    let nx = normalize(&normal[0])?;
    let ny = normalize(&normal[1])?;
    let nz = normalize(&normal[2])?;
    let latitude = nx.hypot(ny).atan2(nz.abs());
    let signed = if northward { latitude } else { -latitude };
    let pole = if northward {
        GeodeticPole::North
    } else {
        GeodeticPole::South
    };
    let native_pole = frame.native_latitude_pole(pole);
    let mut native = if latitude == std::f64::consts::FRAC_PI_2 {
        native_pole
    } else {
        frame
            .point_from_geodesic(Point::new_raw_xy(0.0, signed.to_degrees()))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?
            .y
            .clamp(-frame.pole().abs(), frame.pole().abs())
    };
    let toward_greater_native = northward == (frame.latitude_orientation_sign() > 0.0);
    let pole_key = ordered_float_key(native_pole);
    let mut step = 1_u64;
    loop {
        let reference = ray(Point::new_raw_xy(longitude, native))?;
        if extremum_within_latitude(normal, reference)? {
            return Ok(native);
        }
        let current = ordered_float_key(native);
        let next = if toward_greater_native {
            current.saturating_add(step).min(pole_key)
        } else {
            current.saturating_sub(step).max(pole_key)
        };
        if next == current {
            return Err(GeometryErrorKind::message(
                "spherical latitude extremum cannot be represented in the target frame",
            ));
        }
        native = ordered_float_from_key(next);
        step = step.saturating_mul(2);
    }
}

/// Which side of a latitude/longitude rectangle the parallel bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ParallelSide {
    South,
    North,
}

/// One complete outward spherical approximation of a coordinate parallel.
pub(crate) struct SphericalParallel {
    /// Output points in physical eastward order, including both endpoints.
    pub(crate) points: Vec<Point>,
    /// Practical positional deviation target observed for this candidate,
    /// in metres; support is checked separately on the represented rays.
    pub(crate) deviation: f64,
}

/// Construct one outward parallel side using the topology owner's ray codec.
///
/// `endpoints` are in the source frame, at one latitude and in physical
/// eastward order. `width` is their selected eastward span in radians, in
/// `(0, 2π]`. The caller classifies point and line degeneracies first, and
/// owns the rest of the rectangle, source-point retention and the output
/// budget; `maximum_points` is the capacity it can devote to this side.
/// `None` means no complete side fits that capacity.
///
/// `tolerance` is a nonnegative metre target, and `radius_bound` bounds
/// physical displacement per normal-sphere radian. A target of zero refines
/// while improvement and representable budget remain. The returned side is
/// always checked for one-sided support; the target is best effort.
#[expect(
    clippy::float_cmp,
    reason = "exact pole and representable-progress identities control side construction"
)]
pub(crate) fn spherical_parallel(
    frame: GeographicFrame,
    endpoints: [Point; 2],
    width: f64,
    side: ParallelSide,
    tolerance: f64,
    radius_bound: f64,
    maximum_points: usize,
    ray: impl Fn(Point) -> Result<[f64; 3]>,
) -> Result<Option<SphericalParallel>> {
    debug_assert!(width > 0.0 && width <= std::f64::consts::TAU);
    debug_assert!(tolerance.is_finite() && tolerance >= 0.0);
    debug_assert!(radius_bound.is_finite() && radius_bound > 0.0);
    let [start, end] = endpoints;
    let start_geo = frame
        .to_geodesic_point(start)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    let source_latitude = start_geo.y.to_radians();
    let start_longitude = start_geo.x.to_radians();
    let physical_pole = match side {
        ParallelSide::South => GeodeticPole::South,
        ParallelSide::North => GeodeticPole::North,
    };
    let native_pole = frame.native_latitude_pole(physical_pole);
    if start.y == native_pole {
        return Ok((maximum_points >= 1).then(|| SphericalParallel {
            points: vec![start.to_xy()],
            deviation: 0.0,
        }));
    }

    // Within one turn, the initial one to three edges must each be shorter than a half turn.
    let mut segments = ((width / std::f64::consts::PI).floor() as usize).wrapping_add(1);
    let mut best: Option<SphericalParallel> = None;
    loop {
        let Some(count) = segments.checked_add(1) else {
            return Ok(best);
        };
        if count > maximum_points {
            return Ok(best);
        }
        let half_step = width / (2.0 * segments as f64);
        let cosine = half_step.cos();
        let margin = tolerance / radius_bound / 8.0;
        let directed = match side {
            ParallelSide::South => (source_latitude - margin).max(-std::f64::consts::FRAC_PI_2),
            ParallelSide::North => (source_latitude + margin).min(std::f64::consts::FRAC_PI_2),
        };
        let proposal = match side {
            ParallelSide::South if directed > 0.0 => (directed.tan() * cosine).atan(),
            ParallelSide::North if directed < 0.0 => (directed.tan() * cosine).atan(),
            ParallelSide::South | ParallelSide::North => directed,
        };
        let proposal_point = frame
            .point_from_geodesic(Point::new_raw_xy(start_geo.x, proposal.to_degrees()))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let mut native_latitude = if proposal == std::f64::consts::FRAC_PI_2 {
            frame.native_latitude_pole(GeodeticPole::North)
        } else if proposal == -std::f64::consts::FRAC_PI_2 {
            frame.native_latitude_pole(GeodeticPole::South)
        } else {
            proposal_point
                .y
                .clamp(-frame.pole().abs(), frame.pole().abs())
        };
        let toward_greater_native = match side {
            ParallelSide::South => frame.latitude_orientation_sign() < 0.0,
            ParallelSide::North => frame.latitude_orientation_sign() > 0.0,
        };
        let mut step = 1_u64;

        let candidate = loop {
            if native_latitude == native_pole {
                let point = start.with_xy_raw(start.x, native_pole);
                let pole_latitude = match side {
                    ParallelSide::South => -std::f64::consts::FRAC_PI_2,
                    ParallelSide::North => std::f64::consts::FRAC_PI_2,
                };
                let deviation = radius_bound * (source_latitude - pole_latitude).abs();
                break SphericalParallel {
                    points: vec![point],
                    deviation,
                };
            }
            let mut points = Vec::with_capacity(count);
            for index in 0..=segments {
                let longitude = start_longitude + width * (index as f64 / segments as f64);
                let point = frame
                    .point_from_geodesic(Point::new_raw_xy(
                        longitude.to_degrees(),
                        proposal.to_degrees(),
                    ))
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                let longitude = if index == 0 {
                    start.x
                } else if index == segments {
                    end.x
                } else {
                    point.x
                };
                points.push(Point::new_raw_xy(longitude, native_latitude));
            }
            let mut supported = true;
            for (index, pair) in points.array_windows::<2>().enumerate() {
                let longitude = start_longitude + width * ((index as f64 + 0.5) / segments as f64);
                let reference = frame
                    .point_from_geodesic(Point::new_raw_xy(longitude.to_degrees(), start_geo.y))
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                let reference = reference.with_xy_raw(reference.x, start.y);
                let reference = ray(reference)?;
                let first = ray(pair[0])?;
                let second = ray(pair[1])?;
                let endpoint_support = match side {
                    ParallelSide::South => {
                        !spherical_ray_latitude_cmp(first, reference)?.is_gt()
                            && !spherical_ray_latitude_cmp(second, reference)?.is_gt()
                    },
                    ParallelSide::North => {
                        !spherical_ray_latitude_cmp(first, reference)?.is_lt()
                            && !spherical_ray_latitude_cmp(second, reference)?.is_lt()
                    },
                };
                let directed_support = match side {
                    ParallelSide::South => {
                        spherical_arc_has_left_reference(first, second, reference)?
                    },
                    ParallelSide::North => {
                        spherical_arc_has_left_reference(second, first, reference)?
                    },
                };
                let tangent_support = match side {
                    ParallelSide::South if source_latitude > 0.0 => {
                        spherical_arc_extremum_within_latitude(first, second, reference)?
                    },
                    ParallelSide::North if source_latitude < 0.0 => {
                        spherical_arc_extremum_within_latitude(first, second, reference)?
                    },
                    ParallelSide::South | ParallelSide::North => true,
                };
                if !endpoint_support || !directed_support || !tangent_support {
                    supported = false;
                    break;
                }
            }
            if supported {
                let latitude = frame
                    .to_geodesic_latitude(native_latitude)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?
                    .to_radians();
                let far = match side {
                    ParallelSide::South if latitude < 0.0 => (latitude.tan() / cosine).atan(),
                    ParallelSide::North if latitude > 0.0 => (latitude.tan() / cosine).atan(),
                    ParallelSide::South | ParallelSide::North => latitude,
                };
                let deviation = radius_bound
                    * (source_latitude - latitude)
                        .abs()
                        .max((source_latitude - far).abs());
                break SphericalParallel { points, deviation };
            }
            let current_key = ordered_float_key(native_latitude);
            let pole_key = ordered_float_key(native_pole);
            let next_key = if toward_greater_native {
                current_key.saturating_add(step).min(pole_key)
            } else {
                current_key.saturating_sub(step).max(pole_key)
            };
            if next_key == current_key {
                return Ok(best);
            }
            native_latitude = ordered_float_from_key(next_key);
            // A rejected represented tangent can be many ULPs inward after
            // angular-unit conversion. Exponential outward steps guarantee
            // progress to the pole without a fixed retry limit.
            step = step.saturating_mul(2);
        };
        if best
            .as_ref()
            .is_some_and(|previous| candidate.deviation >= previous.deviation)
        {
            return Ok(best);
        }
        let target_met = candidate.deviation <= tolerance;
        best = Some(candidate);
        if target_met {
            return Ok(best);
        }
        let Some(next) = segments.checked_mul(2) else {
            return Ok(best);
        };
        segments = next;
    }
}

/// Monotone key over finite binary64 values, including both signed zeroes.
const fn ordered_float_key(value: f64) -> u64 {
    let bits = value.to_bits();
    if bits >> 63 == 0 {
        bits ^ (1_u64 << 63)
    } else {
        !bits
    }
}

const fn ordered_float_from_key(key: u64) -> f64 {
    let bits = if key >> 63 == 0 {
        !key
    } else {
        key ^ (1_u64 << 63)
    };
    f64::from_bits(bits)
}

/// Compare the latitudes of two finite, nonzero represented rays.
///
/// Ray lengths do not affect the result when the rescaled components remain
/// exactly proportional. The caller supplies rays from the same admitted
/// spherical publication codec used for the output and reference coordinate.
pub(crate) fn spherical_ray_latitude_cmp(ray: [f64; 3], reference: [f64; 3]) -> Result<Ordering> {
    spherical_homogeneous_latitude_cmp(
        &ray.map(ExactDyadic::from_f64),
        &reference.map(ExactDyadic::from_f64),
    )
}

/// Compare latitudes without narrowing the homogeneous direction components.
///
/// Both directions are nonzero and belong to the same admitted normal frame.
/// Positive rescaling preserves their order, including poles and zero latitude.
pub(crate) fn spherical_homogeneous_latitude_cmp(
    ray: &[ExactDyadic; 3],
    reference: &[ExactDyadic; 3],
) -> Result<Ordering> {
    let zero = ExactDyadic::zero();
    let ray_sign = ray[2].cmp(&zero);
    let reference_sign = reference[2].cmp(&zero);
    if ray_sign != reference_sign {
        return Ok(ray_sign.cmp(&reference_sign));
    }
    if ray_sign.is_eq() {
        return Ok(Ordering::Equal);
    }
    let horizontal = |ray: &[ExactDyadic; 3]| {
        ray[0]
            .try_product(&ray[0])?
            .try_add(ray[1].try_product(&ray[1])?)
    };
    let left = ray[2]
        .try_product(&ray[2])?
        .try_product(&horizontal(reference)?)?;
    let right = reference[2]
        .try_product(&reference[2])?
        .try_product(&horizontal(ray)?)?;
    let order = left.cmp(&right);
    Ok(if ray_sign.is_lt() {
        order.reverse()
    } else {
        order
    })
}

/// Whether the supporting great circle's absolute latitude extremum does not
/// exceed the represented reference latitude.
///
/// Endpoints must define a nondegenerate minor arc. This is only the
/// latitude-extremum predicate: the caller separately establishes the desired
/// hemisphere and directed side before treating an arc as outward support.
pub(crate) fn spherical_arc_extremum_within_latitude(
    start: [f64; 3],
    end: [f64; 3],
    reference: [f64; 3],
) -> Result<bool> {
    let normal = directed_normal(start, end)?;
    if normal_is_zero(&normal) {
        return Ok(false);
    }
    extremum_within_latitude(&normal, reference)
}

/// Whether a represented reference ray lies on the closed left side of an
/// admitted directed minor arc's supporting great circle.
pub(crate) fn spherical_arc_has_left_reference(
    start: [f64; 3],
    end: [f64; 3],
    reference: [f64; 3],
) -> Result<bool> {
    let normal = directed_normal(start, end)?;
    if normal_is_zero(&normal) {
        return Ok(false);
    }
    let [nx, ny, nz] = normal;
    let x = nx.try_product(&ExactDyadic::from_f64(reference[0]))?;
    let y = ny.try_product(&ExactDyadic::from_f64(reference[1]))?;
    let z = nz.try_product(&ExactDyadic::from_f64(reference[2]))?;
    Ok(!matches!(
        x.try_add(y)?.try_add(z)?.sign(),
        ExactSign::Negative
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    fn test_ray(frame: GeographicFrame, point: Point) -> Result<[f64; 3]> {
        let point = frame
            .to_geodesic_point(point)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let (sin_lon, cos_lon) = point.x.to_radians().sin_cos();
        let (sin_lat, cos_lat) = point.y.to_radians().sin_cos();
        Ok([cos_lat * cos_lon, cos_lat * sin_lon, sin_lat])
    }

    #[test]
    fn ray_latitude_order_respects_hemisphere_and_positive_scaling() {
        assert_eq!(
            spherical_ray_latitude_cmp([8.0, 0.0, 4.0], [1.0, 0.0, 1.0]).unwrap(),
            Ordering::Less
        );
        assert_eq!(
            spherical_ray_latitude_cmp([8.0, 0.0, -4.0], [1.0, 0.0, -1.0]).unwrap(),
            Ordering::Greater
        );
        assert_eq!(
            spherical_ray_latitude_cmp([4.0, 0.0, 4.0], [1.0, 0.0, 1.0]).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            spherical_ray_latitude_cmp([1.0, 0.0, -0.0], [1.0, 0.0, 0.0]).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn homogeneous_latitude_order_keeps_sub_binary64_separation() {
        let one = ExactDyadic::from_f64(1.0);
        let epsilon = ExactDyadic::from_f64(f64::EPSILON);
        let below_ulp = epsilon.try_product(&epsilon).unwrap();
        let reference = [one.clone(), ExactDyadic::zero(), one.clone()];
        for (height, expected) in [
            (
                one.clone().try_add(below_ulp.clone()).unwrap(),
                Ordering::Greater,
            ),
            (one.try_subtract(below_ulp).unwrap(), Ordering::Less),
        ] {
            assert_eq!(
                ExactRational::from_dyadic(height.clone()).round().unwrap(),
                1.0,
                "narrowing the direction first erases the required side",
            );
            let direction = [ExactDyadic::from_f64(1.0), ExactDyadic::zero(), height];
            assert_eq!(
                spherical_homogeneous_latitude_cmp(&direction, &reference).unwrap(),
                expected,
            );
        }
    }

    #[test]
    fn latitude_support_rejects_an_inward_great_circle() {
        let reference = [1.0, 0.0, 1.0];
        let outward = [[1.0, -1.0, 0.5], [1.0, 1.0, 0.5]];
        let inward = [[1.0, -1.0, 1.5], [1.0, 1.0, 1.5]];
        assert!(spherical_arc_extremum_within_latitude(outward[0], outward[1], reference).unwrap());
        assert!(!spherical_arc_extremum_within_latitude(inward[0], inward[1], reference).unwrap());
        assert!(spherical_arc_extremum_within_latitude(outward[1], outward[0], reference).unwrap());
        assert!(
            !spherical_arc_extremum_within_latitude(outward[0], outward[0], reference).unwrap()
        );
        assert!(spherical_arc_has_left_reference(outward[0], outward[1], reference).unwrap());
        assert!(!spherical_arc_has_left_reference(outward[1], outward[0], reference).unwrap());
    }

    #[test]
    fn latitude_support_rejects_a_rounded_inward_tangent() {
        // Represented rays from the one-sided envelope rounding witness: an
        // ordinary binary64 evaluation of the support polynomial rounds to zero.
        let reference = [
            0.750_471_895_489_031_3,
            0.565_521_136_334_080_4,
            0.342_020_143_325_668_7,
        ];
        let start = [
            0.946_632_877_737_531_2,
            0.116_231_902_229_255_74,
            0.300_626_578_483_222_3,
        ];
        let end = [
            0.372_656_658_808_041,
            0.877_924_071_292_898_5,
            0.300_626_578_483_222_3,
        ];
        assert!(!spherical_arc_extremum_within_latitude(start, end, reference).unwrap());
        let outward_start = [start[0], start[1], 0.300_626_578_483_222_2];
        let outward_end = [end[0], end[1], 0.300_626_578_483_222_2];
        assert!(
            spherical_arc_extremum_within_latitude(outward_start, outward_end, reference).unwrap()
        );
    }

    #[test]
    fn minor_arc_bounds_include_the_interior_latitude_extremum() {
        let frame = GeographicFrame::crs84();
        let start = Point::new_raw_xy(-45.0, 30.0);
        let end = Point::new_raw_xy(45.0, 30.0);
        let bounds =
            spherical_arc_latitude_bounds(frame, start, end, |point| test_ray(frame, point))
                .unwrap();
        let expected = (2.0_f64 / 3.0).sqrt().atan().to_degrees();
        assert_eq!(bounds.min_y, 30.0);
        assert!(
            spherical_arc_extremum_within_latitude(
                test_ray(frame, start).unwrap(),
                test_ray(frame, end).unwrap(),
                test_ray(frame, Point::new_raw_xy(start.x, bounds.max_y)).unwrap(),
            )
            .unwrap()
        );
        assert!((bounds.max_y - expected).abs() < 1.0e-10);
        assert!(!bounds.reaches_pole);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn selected_shape_bounds_include_arc_extrema_and_full_surface() {
        let frame = GeographicFrame::crs84();
        let empty = crate::io::parse_wkt("POINT EMPTY").unwrap();
        assert!(spherical_shape_bounds(&empty, frame).unwrap().is_none());

        let line = crate::io::parse_wkt("LINESTRING(-45 30,45 30)").unwrap();
        let bounds = spherical_shape_bounds(&line, frame).unwrap().unwrap();
        let expected = (2.0_f64 / 3.0).sqrt().atan().to_degrees();
        assert_eq!(bounds.minx(), -45.0);
        assert_eq!(bounds.maxx(), 45.0);
        assert_eq!(bounds.miny(), 30.0);
        assert!(bounds.maxy() >= expected.next_down());
        assert!(bounds.maxy() - expected < 1.0e-10);

        // This arc's latitude extremum lies at a cube-face boundary, so
        // selected support must retain it through native conditioning.
        let latitude = (1.0_f64 / 2.0_f64.sqrt()).atan().to_degrees();
        let crossing = crate::geometry::Shape::LineString(
            crate::geometry::LineSeq::segment(
                Point::new_raw_xy(-45.0, latitude),
                Point::new_raw_xy(45.0, latitude),
            )
            .unwrap(),
        );
        let bounds = spherical_shape_bounds(&crossing, frame).unwrap().unwrap();
        let expected = (latitude.to_radians().tan() / 45.0_f64.to_radians().cos())
            .atan()
            .to_degrees();
        assert!(bounds.maxy() >= expected.next_down());

        let seam = crate::io::parse_wkt("LINESTRING(170 0,-170 0)").unwrap();
        let bounds = spherical_shape_bounds(&seam, frame).unwrap().unwrap();
        assert_eq!((bounds.minx(), bounds.maxx()), (170.0, -170.0));

        let pole = Shape::Point(Point::new_raw_xy(45.0, 90.0));
        let bounds = spherical_shape_bounds(&pole, frame).unwrap().unwrap();
        assert_eq!(
            (bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()),
            (45.0, 90.0, 45.0, 90.0)
        );
        let pole_neighbor = Shape::Point(Point::new_raw_xy(45.0, 90.0_f64.next_up()));
        let bounds = spherical_shape_bounds(&pole_neighbor, frame)
            .unwrap()
            .unwrap();
        assert_eq!(
            (bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()),
            (45.0, 90.0, 45.0, 90.0)
        );

        let meridian = crate::io::parse_wkt("LINESTRING(0 80,45 90)").unwrap();
        let bounds = spherical_shape_bounds(&meridian, frame).unwrap().unwrap();
        assert_eq!(
            (bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()),
            (0.0, 80.0, 0.0, 90.0)
        );

        let over_pole = crate::io::parse_wkt("LINESTRING(0 80,180 80)").unwrap();
        let bounds = spherical_shape_bounds(&over_pole, frame).unwrap().unwrap();
        assert_eq!(bounds.maxy(), 90.0);
        assert_ne!((bounds.minx(), bounds.maxx()), (-180.0, 180.0));

        let wedge_ring = crate::geometry::Ring::closed(
            [(-30.0, 80.0), (30.0, 80.0), (0.0, 90.0)]
                .into_iter()
                .map(|(x, y)| Point::new_raw_xy(x, y))
                .collect(),
        )
        .unwrap();
        let wedge = Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(wedge_ring, SurfaceSide::Left),
            Vec::new(),
        ));
        let bounds = spherical_shape_bounds(&wedge, frame).unwrap().unwrap();
        assert_eq!(
            (bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()),
            (-30.0, 80.0, 30.0, 90.0)
        );

        let equatorial_ring = crate::geometry::Ring::closed(
            [(-10.0, -10.0), (10.0, -10.0), (0.0, 10.0)]
                .into_iter()
                .map(|(x, y)| Point::new_raw_xy(x, y))
                .collect(),
        )
        .unwrap();
        let equatorial = Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(equatorial_ring, SurfaceSide::Left),
            Vec::new(),
        ));
        let mixed = Shape::geometry_collection(vec![
            equatorial,
            Shape::Point(Point::new_raw_xy(40.0, 90.0)),
        ])
        .unwrap();
        let bounds = spherical_shape_bounds(&mixed, frame).unwrap().unwrap();
        assert_eq!(
            (bounds.minx(), bounds.maxx(), bounds.maxy()),
            (-10.0, 40.0, 90.0)
        );

        let ring = crate::geometry::Ring::closed(
            [(-135.0, 80.0), (-45.0, 80.0), (45.0, 80.0), (135.0, 80.0)]
                .into_iter()
                .map(|(x, y)| Point::new_raw_xy(x, y))
                .collect(),
        )
        .unwrap();
        let cap = crate::geometry::Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(ring.clone(), SurfaceSide::Left),
            Vec::new(),
        ));
        let bounds = spherical_shape_bounds(&cap, frame).unwrap().unwrap();
        assert_eq!(
            (bounds.minx(), bounds.maxx(), bounds.maxy()),
            (-180.0, 180.0, 90.0)
        );
        assert!(bounds.miny() >= 80.0);

        let complement = crate::geometry::Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Right),
            Vec::new(),
        ));
        let bounds = spherical_shape_bounds(&complement, frame).unwrap().unwrap();
        assert_eq!(
            (bounds.minx(), bounds.maxx(), bounds.miny()),
            (-180.0, 180.0, -90.0)
        );
        assert!(bounds.maxy() < 90.0);

        let full = crate::geometry::Shape::Polygon(crate::geometry::Polygon::full());
        let bounds = spherical_shape_bounds(&full, frame).unwrap().unwrap();
        assert_eq!(
            (bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()),
            (-180.0, -90.0, 180.0, 90.0)
        );

        let antipodal = crate::io::parse_wkt("LINESTRING(0 0,180 0)").unwrap();
        spherical_shape_bounds(&antipodal, frame).unwrap_err();
        let invalid_latitude = crate::io::parse_wkt("POINT(0 100)").unwrap();
        spherical_shape_bounds(&invalid_latitude, frame).unwrap_err();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn selected_shape_bounds_use_physical_poles_in_reversed_axes() {
        let unit = crate::geographic::AngularFactor::try_new("grad", std::f64::consts::PI / 200.0)
            .unwrap();
        let frame = GeographicFrame::try_new_with_orientation(
            unit,
            unit,
            0.25,
            crate::geographic::GeographicAxisOrientation::from_axis_directions(false, false),
        )
        .unwrap();
        let ring = crate::geometry::Ring::closed(
            [150.0, 50.0, -50.0, -150.0]
                .into_iter()
                .map(|x| Point::new_raw_xy(x, -800.0 / 9.0))
                .collect(),
        )
        .unwrap();
        let cap = Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Left),
            Vec::new(),
        ));
        let bounds = spherical_shape_bounds(&cap, frame).unwrap().unwrap();
        let half_period = frame.longitude().half_period();
        assert_eq!(
            (bounds.minx(), bounds.maxx(), bounds.miny()),
            (
                -half_period,
                half_period,
                frame.native_latitude_pole(GeodeticPole::North),
            )
        );
        assert!(bounds.maxy() < 0.0);
    }

    #[test]
    fn minor_arc_bounds_follow_reversed_native_axes() {
        let unit = crate::geographic::AngularFactor::try_new("grad", std::f64::consts::PI / 200.0)
            .unwrap();
        let frame = GeographicFrame::try_new_with_orientation(
            unit,
            unit,
            0.25,
            crate::geographic::GeographicAxisOrientation::from_axis_directions(false, false),
        )
        .unwrap();
        let start = frame
            .point_from_geodesic(Point::new_raw_xy(-45.0, 30.0))
            .unwrap();
        let end = frame
            .point_from_geodesic(Point::new_raw_xy(45.0, 30.0))
            .unwrap();
        let bounds =
            spherical_arc_latitude_bounds(frame, start, end, |point| test_ray(frame, point))
                .unwrap();
        let physical_north = frame.to_geodesic_latitude(bounds.min_y).unwrap();
        let expected = (2.0_f64 / 3.0).sqrt().atan().to_degrees();
        assert!(
            spherical_arc_extremum_within_latitude(
                test_ray(frame, start).unwrap(),
                test_ray(frame, end).unwrap(),
                test_ray(frame, Point::new_raw_xy(start.x, bounds.min_y)).unwrap(),
            )
            .unwrap()
        );
        assert!((physical_north - expected).abs() < 1.0e-10);
        assert!(!bounds.reaches_pole);
    }

    #[test]
    fn northern_lower_parallel_is_outward_and_meets_a_practical_target() {
        let frame = GeographicFrame::crs84();
        let endpoints = [
            Point::new_raw_xy(-20.0, 20.0),
            Point::new_raw_xy(20.0, 20.0),
        ];
        let tolerance = 1_000.0;
        let side = spherical_parallel(
            frame,
            endpoints,
            40.0_f64.to_radians(),
            ParallelSide::South,
            tolerance,
            6_500_000.0,
            10_000,
            |point| test_ray(frame, point),
        )
        .unwrap()
        .unwrap();
        assert!(side.points.len() > 2);
        assert!(side.deviation <= tolerance);
        assert_eq!(side.points.first().unwrap().x, endpoints[0].x);
        assert_eq!(side.points.last().unwrap().x, endpoints[1].x);
        for pair in side.points.array_windows::<2>() {
            let middle = f64::midpoint(pair[0].x, pair[1].x);
            let reference = test_ray(frame, Point::new_raw_xy(middle, 20.0)).unwrap();
            let start = test_ray(frame, pair[0]).unwrap();
            let end = test_ray(frame, pair[1]).unwrap();
            assert!(spherical_arc_has_left_reference(start, end, reference).unwrap());
            assert!(spherical_arc_extremum_within_latitude(start, end, reference).unwrap());
        }
    }

    #[test]
    fn equatorial_minor_arc_needs_no_positional_refinement() {
        let frame = GeographicFrame::crs84();
        let endpoints = [Point::new_raw_xy(-60.0, 0.0), Point::new_raw_xy(60.0, 0.0)];
        let side = spherical_parallel(
            frame,
            endpoints,
            120.0_f64.to_radians(),
            ParallelSide::South,
            0.0,
            6_500_000.0,
            10,
            |point| test_ray(frame, point),
        )
        .unwrap()
        .unwrap();
        assert_eq!(side.points, endpoints);
        assert_eq!(side.deviation, 0.0);
    }
}
