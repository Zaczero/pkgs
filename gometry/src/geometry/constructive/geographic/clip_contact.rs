//! Local ellipsoidal normal/clip contacts in the corner's admitted Exp chart.
//!
//! The original normal image supplies its signed phase differential. The
//! inverse of the same unit-surface radial Jacobi map differentiates its carried
//! clipping coordinate; radius continuation selects the Euclidean local branch.

use super::super::metric_disk::{DiskRadius, GeographicTravel};
use super::clip::ClipLine;
use super::contact::{ContinuationSource, advance, midpoint, normal_sample};
use super::source::same_position;
use crate::error::Result;
use crate::geometry::{
    ExactDyadic, ExactRational, GeodesicMetric as _, GeometryErrorKind, Point,
    mapped_coordinate_floor,
};

/// One actual original-normal foot and its signed carried-line coordinate.
pub(super) struct ClipContact {
    /// Positive original-carrier phase, in radians from the selected endpoint.
    pub(super) trim: DiskRadius,
    /// Signed carried-line displacement in selected-semimajor-axis units.
    pub(super) along: ExactDyadic,
    /// Actual normal image in native XY, shared with the carried join.
    pub(super) point: Point,
}

/// One original incident carrier and the actual corner-local clipping equation.
pub(super) struct NormalClip<'source, 'travel, 'metric, Source> {
    pub(super) source: &'source Source,
    pub(super) travel: &'travel GeographicTravel<'metric>,
    pub(super) center: Point,
    pub(super) line: ClipLine,
    /// Trim backwards from the original end, rather than forwards from its start.
    pub(super) from_end: bool,
    /// Physical original-forward side: +1 left, -1 right.
    pub(super) side: f64,
    /// Dimensionless clipping height as a multiple of the requested radius.
    pub(super) limit: f64,
}

/// A scalar clipping residual and its endpoint-relative original-phase derivative.
struct Equation {
    point: Point,
    value: ExactRational,
    derivative: ExactRational,
    along: ExactRational,
    speed: ExactRational,
}

impl<Source: ContinuationSource> NormalClip<'_, '_, '_, Source> {
    fn equation(&self, phase: DiskRadius, radius: DiskRadius) -> Result<Option<Equation>> {
        let Some(normal) = normal_sample(
            self.source,
            self.travel,
            self.from_end,
            self.side,
            phase,
            radius,
        )?
        else {
            return Ok(None);
        };
        let (distance, start, end) = self.travel.inverse_unit(self.center, normal.point)?;
        let Some(domain) = crate::crs::normal_radius_lower_bound(&self.travel.metric().geodesic)
        else {
            return Ok(None);
        };
        if distance == 0.0 || distance >= domain {
            return Ok(None);
        }
        let (east, north) = crate::crs::sincos_degrees(start, 0.0);
        let radial = [east, north];
        let left = [-north, east];
        let radial_coordinates = self.line.coordinates(radial)?;
        let transverse_coordinates = self.line.coordinates(left)?;
        let jacobi = self.travel.normal_sample(
            self.center,
            DiskRadius::from_parts(distance, 0)?,
            [north, -east],
            1.0,
        )?;
        if jacobi.reduced_length.is_zero() {
            return Ok(None);
        }
        let (east, north) = crate::crs::sincos_degrees(end, 0.0);
        let dot = |direction: [f64; 2]| -> Result<ExactRational> {
            Ok(ExactRational::from_dyadic(ExactDyadic::try_add_refs(
                &ExactDyadic::from_f64(normal.tangent[0])
                    .try_product(&ExactDyadic::from_f64(direction[0]))?,
                &ExactDyadic::from_f64(normal.tangent[1])
                    .try_product(&ExactDyadic::from_f64(direction[1]))?,
            )?))
        };
        let distance = ExactRational::from_f64(distance);
        // dr is the final radial velocity; d(alpha) is transverse velocity/m12.
        // Differentiate the initial tangent vector r*u(alpha), before rounding.
        let radial_rate = dot([east, north])?.try_product(&radial_coordinates[0])?;
        let transverse_rate = dot([-north, east])?
            .try_product(&transverse_coordinates[0])?
            .try_product(&distance)?
            .try_quotient(&ExactRational::from_dyadic(jacobi.reduced_length))?;
        let derivative = radial_rate
            .try_add(&transverse_rate)?
            .try_product(&normal.rate)?
            .try_product(&ExactRational::from_f64(if self.from_end {
                -1.0
            } else {
                1.0
            }))?;
        let height = ExactRational::from_dyadic(radius.product(self.limit)?.temporary_dyadic());
        Ok(Some(Equation {
            point: normal.point,
            value: distance
                .try_product(&radial_coordinates[0])?
                .try_subtract(&height)?,
            derivative,
            along: distance.try_product(&radial_coordinates[1])?,
            speed: normal.speed,
        }))
    }

    fn correct(
        &self,
        radius: DiskRadius,
        mut phase: DiskRadius,
        tolerance: f64,
    ) -> Result<Option<ClipContact>> {
        let quarter = DiskRadius::from_parts(std::f64::consts::FRAC_PI_2, 0)?;
        if phase.compare(quarter).is_gt() {
            return Ok(None);
        }
        let Some(mut equation) = self.equation(phase, radius)? else {
            return Ok(None);
        };
        loop {
            if !equation.derivative.try_cmp(&ExactRational::zero())?.is_lt() {
                return Ok(None);
            }
            let correction = equation
                .value
                .try_product(&ExactRational::from_f64(-1.0))?
                .try_quotient(&equation.derivative)?;
            let reach = DiskRadius::from_rational_magnitude(
                &equation
                    .speed
                    .try_product(&ExactRational::from_dyadic(phase.temporary_dyadic()))?,
            )?;
            let reach = if reach.compare(radius).is_gt() {
                reach
            } else {
                radius
            };
            let mut working = reach.product(128.0 * f64::EPSILON)?;
            let floor = mapped_coordinate_floor([self.center, equation.point], |a, b| {
                self.travel.metric().segment_length(a, b)
            });
            if floor.is_finite() && floor > 0.0 {
                let native = DiskRadius::from_parts(floor, 0)?.product(8.0)?;
                if native.compare(working).is_gt() {
                    working = native;
                }
            }
            let target = DiskRadius::from_parts(tolerance, 0)?;
            let target = if target.compare(working).is_gt() {
                target
            } else {
                working
            };
            let residual = DiskRadius::from_rational_magnitude(&equation.value)?;
            if residual.compare(working).is_le()
                && DiskRadius::from_rational_magnitude(&correction)?
                    .compare(phase.product(64.0 * f64::EPSILON)?)
                    .is_le()
            {
                let mut along =
                    DiskRadius::from_rational_magnitude(&equation.along)?.temporary_dyadic();
                if equation.along.try_cmp(&ExactRational::zero())?.is_lt() {
                    along = along.neg();
                }
                let carried = self.line.sample(
                    self.travel,
                    self.center,
                    radius.product(self.limit)?,
                    &along,
                )?;
                let (gap, ..) = self.travel.inverse_unit(equation.point, carried)?;
                if gap == 0.0 && !same_position(self.travel.metric().frame, equation.point, carried)
                {
                    return Ok(None);
                }
                if DiskRadius::from_parts(gap, 0)?.compare(target).is_le() {
                    return Ok(Some(ClipContact {
                        trim: phase,
                        along,
                        point: equation.point,
                    }));
                }
                return Ok(None);
            }
            let mut fraction = 1.0;
            loop {
                if let Some(trial) = advance(phase, &correction, fraction)? {
                    if trial == phase {
                        return Ok(None);
                    }
                    if let Some(proposed) = self.equation(trial, radius)? {
                        let error = DiskRadius::from_rational_magnitude(&proposed.value)?;
                        if error.compare(residual).is_lt()
                            && error
                                .compare(residual.product(1.0 - fraction * 0.25)?)
                                .is_le()
                        {
                            phase = trial;
                            equation = proposed;
                            break;
                        }
                    }
                }
                let next = fraction * 0.5;
                if next == 0.0 {
                    return Ok(None);
                }
                fraction = next;
            }
        }
    }

    /// Follow the first local normal/clip contact from its Euclidean germ.
    pub(super) fn contact(&self, radius: DiskRadius, tolerance: f64) -> Result<ClipContact> {
        let Some(original) =
            self.source
                .source_sample(self.travel.metric(), self.from_end, &ExactDyadic::zero())?
        else {
            return Err(unresolved());
        };
        let neighborhood = DiskRadius::from_parts(1.0 / 16.0, 0)?;
        let travel_limit = DiskRadius::from_parts(
            crate::crs::normal_radius_lower_bound(&self.travel.metric().geodesic)
                .ok_or_else(unresolved)?,
            0,
        )?
        .product(1.0 / 16.0)?;
        let mut current = radius;
        let euclidean_trim_factor = self.line.euclidean_trim_factor(self.limit)?;
        loop {
            let phase = DiskRadius::from_rational_magnitude(
                &ExactRational::from_dyadic(
                    current
                        .product_radius(euclidean_trim_factor)?
                        .temporary_dyadic(),
                )
                .try_quotient(&original.speed_per_axis)?,
            )?;
            let curvature = original
                .curvature_times_axis
                .try_product(&ExactRational::from_dyadic(current.temporary_dyadic()))?;
            if current.compare(travel_limit).is_lt()
                && phase.compare(neighborhood).is_lt()
                && DiskRadius::from_rational_magnitude(&curvature)?
                    .compare(neighborhood)
                    .is_lt()
            {
                let Some(mut root) = self.correct(current, phase, tolerance)? else {
                    return Err(unresolved());
                };
                while current.compare(radius).is_lt() {
                    let doubled = current.product(2.0)?;
                    let mut next = if doubled.compare(radius).is_gt() {
                        radius
                    } else {
                        doubled
                    };
                    loop {
                        let predicted = root.trim.product(next.ratio(current))?;
                        if let Some(corrected) = self.correct(next, predicted, tolerance)? {
                            let change = corrected
                                .trim
                                .temporary_dyadic()
                                .try_subtract(predicted.temporary_dyadic())?
                                .abs();
                            if change.cmp(&root.trim.temporary_dyadic()).is_le() {
                                root = corrected;
                                current = next;
                                break;
                            }
                        }
                        let middle = midpoint(current, next)?;
                        if middle == current || middle == next {
                            return Err(unresolved());
                        }
                        next = middle;
                    }
                }
                return Ok(root);
            }
            let next = current.product(0.5)?;
            if next == current {
                return Err(unresolved());
            }
            current = next;
        }
    }
}

fn unresolved() -> crate::error::Error {
    GeometryErrorKind::message(
        "offset_curve: local normal miter contact is unresolved at working precision",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::NormalDistanceCurve;
    use crate::geometry::space::GeometryModel;

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn literal_carried_height_derivative_uses_its_curved_source() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.02, None).unwrap();
        let points = [Point::new_raw_xy(-30.0, 20.0), Point::new_raw_xy(0.0, 30.0)];
        let source = crate::crs::LiteralContinuationCurve::new(
            crate::geographic::PlanarGeographicPath::from_admitted(frame, &points),
        )
        .unwrap()
        .unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Planar, "offset_curve");
        let before = source
            .source_sample(&metric, true, &ExactDyadic::zero())
            .unwrap()
            .unwrap()
            .tangent;
        let (sine, cosine) = 60.0_f64.to_radians().sin_cos();
        let after = [
            before[0] * cosine - before[1] * sine,
            before[0] * sine + before[1] * cosine,
        ];
        let family = NormalClip {
            source: &source,
            travel: &travel,
            center: points[1],
            line: ClipLine::new(before, after).unwrap(),
            from_end: true,
            side: -1.0,
            limit: 0.1,
        };
        let radius = DiskRadius::from_parts(0.1, 0).unwrap();
        let phase = 0.08;
        let step = 2.0_f64.powi(-20);
        let values = [phase - step, phase, phase + step].map(|phase| {
            family
                .equation(DiskRadius::from_parts(phase, 0).unwrap(), radius)
                .unwrap()
                .unwrap()
        });
        let measured =
            (values[2].value.round().unwrap() - values[0].value.round().unwrap()) / (2.0 * step);
        let actual = values[1].derivative.round().unwrap();
        assert!(actual < 0.0);
        assert!((actual - measured).abs() < actual.abs() * 1e-7);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn carried_height_derivative_matches_actual_normal_image_differences() {
        let model = crate::crs::metric_model(Some("+proj=longlat +a=1 +rf=50 +type=crs")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model)
            .unwrap()
            .unit_surface();
        let source = NormalDistanceCurve::new(metric.frame, [
            Point::new_raw_xy(-30.0, 20.0),
            Point::new_raw_xy(0.0, 0.0),
        ])
        .unwrap()
        .unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Spherical, "offset_curve");
        let before = source
            .sample_continuation(&metric, true, &ExactDyadic::zero())
            .unwrap()
            .tangent;
        let (sine, cosine) = 60.0_f64.to_radians().sin_cos();
        let after = [
            before[0] * cosine - before[1] * sine,
            before[0] * sine + before[1] * cosine,
        ];
        let family = NormalClip {
            source: &source,
            travel: &travel,
            center: Point::new_raw_xy(0.0, 0.0),
            line: ClipLine::new(before, after).unwrap(),
            from_end: true,
            side: -1.0,
            limit: 0.1,
        };
        let radius = DiskRadius::from_parts(0.1, 0).unwrap();
        let phase = 0.08;
        let step = 2.0_f64.powi(-20);
        let first = family
            .equation(DiskRadius::from_parts(phase - step, 0).unwrap(), radius)
            .unwrap()
            .unwrap()
            .value
            .round()
            .unwrap();
        let last = family
            .equation(DiskRadius::from_parts(phase + step, 0).unwrap(), radius)
            .unwrap()
            .unwrap()
            .value
            .round()
            .unwrap();
        let measured = (last - first) / (2.0 * step);
        let actual = family
            .equation(DiskRadius::from_parts(phase, 0).unwrap(), radius)
            .unwrap()
            .unwrap()
            .derivative
            .round()
            .unwrap();
        assert!(actual < 0.0);
        assert!((actual - measured).abs() < actual.abs() * 1e-7);
    }
}
