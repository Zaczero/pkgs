//! Chart-edge length, original-source arclength fractions and station inversion.
//!
//! Fractions cancel metric and angular scales when their rounding would lose
//! source intervals. Physical distance and station results retain metre units.

use geographiclib_rs::Geodesic;

use super::super::path_integral::RELATIVE_LENGTH_ERROR;
#[cfg(test)]
use super::super::path_integral::update_test_progress;
use super::{ChartEdge, GeometryErrorKind, Result};
use crate::work::{Unmetered, Work};

/// An original chart parameter paired with its measured distance from the start.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ChartStation {
    /// Affine source-coordinate fraction in `[0, 1]`.
    parameter: f64,
    /// Metres from the original start on the selected measuring surface.
    arclength: f64,
}

impl ChartStation {
    pub(crate) const fn parameter(self) -> f64 {
        self.parameter
    }

    pub(crate) fn fraction_at(self, parameter: f64, total_length: f64) -> Option<f64> {
        (parameter.to_bits() == self.parameter.to_bits() && total_length > 0.0)
            .then(|| (self.arclength / total_length).clamp(0.0, 1.0))
    }
}

/// Measure an admitted affine geographic path with the radius factored out.
///
/// Both angular rates and the edge-local velocity scale stay wide; the shared
/// quadrature sees only dimensionless normalized velocity components.
pub(in crate::crs::geodesic) fn wide_unit_arclength(
    latitude: super::super::affine_latitude::AffineLatitude,
    rates: [crate::geometry::ExactDyadic; 2],
    longitude_hint: f64,
    axis_ratio: f64,
) -> Result<crate::geometry::ExactDyadic> {
    use std::cell::RefCell;

    use crate::geometry::ExactDyadic;

    let [longitude_rate, latitude_rate] = rates.map(ExactDyadic::abs);
    if longitude_rate.is_zero() && latitude_rate.is_zero() {
        return Ok(ExactDyadic::zero());
    }
    let axis_squared =
        ExactDyadic::from_f64(axis_ratio).try_product(&ExactDyadic::from_f64(axis_ratio))?;
    let denominator = |parameter| {
        let (sin_latitude, cos_latitude) = latitude.sincos::<false>(parameter);
        cos_latitude.hypot(axis_ratio * sin_latitude)
    };
    let minimum = if axis_ratio > 1.0
        && latitude.start().min(latitude.end()) <= 0.0
        && latitude.start().max(latitude.end()) >= 0.0
    {
        1.0
    } else {
        denominator(0.0).min(denominator(1.0))
    };
    let inverse_bound = ExactDyadic::from_f64(
        minimum
            .next_down()
            .max(axis_ratio.min(1.0))
            .recip()
            .next_up(),
    );
    let east_bound = longitude_rate.try_product(&inverse_bound)?;
    let north_bound = latitude_rate
        .try_product(&axis_squared)?
        .try_product(&inverse_bound)?
        .try_product(&inverse_bound)?
        .try_product(&inverse_bound)?;
    let scale = if east_bound.cmp_magnitude(&north_bound).is_ge() {
        east_bound
    } else {
        north_bound
    };
    let failure = RefCell::new(None);
    let speed = |parameter| {
        let (sin_latitude, cos_latitude) = latitude.sincos::<false>(parameter);
        let inverse = ExactDyadic::from_f64(
            cos_latitude
                .hypot(axis_ratio * sin_latitude)
                .max(axis_ratio.min(1.0))
                .recip(),
        );
        let value = (|| -> Result<f64> {
            let east = longitude_rate
                .try_product(&ExactDyadic::from_f64(cos_latitude.abs()))?
                .try_product(&inverse)?;
            let north = latitude_rate
                .try_product(&axis_squared)?
                .try_product(&inverse)?
                .try_product(&inverse)?
                .try_product(&inverse)?;
            Ok(crate::geometry::round_ratio(&east, &scale)?
                .hypot(crate::geometry::round_ratio(&north, &scale)?))
        })();
        match value {
            Ok(value) => value,
            Err(error) => {
                *failure.borrow_mut() = Some(error);
                0.0
            },
        }
    };
    let mut work = Unmetered;
    let integral = if latitude.admits_gl4(longitude_hint, latitude.radians_rate(), axis_ratio) {
        super::super::path_integral::gauss4::<true>(0.0, 1.0, speed, &mut work)
    } else {
        super::super::path_integral::integrate(0.0, 1.0, speed, &mut work)
    };
    if let Some(error) = failure.into_inner() {
        return Err(error);
    }
    scale.try_product(&ExactDyadic::from_f64(integral?))
}

impl ChartEdge {
    /// Length on a unit-radius ellipsoid, retaining angular scale in a wide
    /// carrier for comparison before any physical radius is applied.
    pub(crate) fn unit_length_wide(
        &self,
        geodesic: &Geodesic,
    ) -> Result<crate::geometry::ExactDyadic> {
        let mut work = Unmetered;
        wide_unit_arclength(
            self.latitude,
            self.exact_angular_rates(&mut work)?,
            self.longitude_delta,
            1.0 - geodesic.f,
        )
    }

    /// Invert an arclength fraction without requiring a representable length.
    #[expect(
        clippy::float_cmp,
        reason = "the original endpoint parameters must remain exact"
    )]
    pub(crate) fn parameter_at_fraction(&self, fraction: f64, geodesic: &Geodesic) -> Result<f64> {
        if fraction == 0.0 || fraction == 1.0 || self.has_constant_speed(geodesic) {
            return Ok(fraction);
        }
        super::super::bisect_arclength_fraction(fraction, |middle| {
            self.arclength_fraction(middle, None, geodesic)
        })
    }

    fn normalized_angular_rates(
        &self,
        work: &mut impl Work,
    ) -> Result<Option<(crate::geometry::ExactDyadic, [f64; 2])>> {
        let [longitude, latitude] = self.exact_angular_rates(work)?;
        super::derivatives::normalize_angular_rates(longitude, latitude, work)
    }

    pub(super) fn exact_angular_rates(
        &self,
        work: &mut impl Work,
    ) -> Result<[crate::geometry::ExactDyadic; 2]> {
        use crate::geometry::ExactDyadic;

        let [start, end] = *self.longitude.endpoints();
        let axis = self.frame.longitude();
        let longitude_rate = ExactDyadic::from_f64(end.get())
            .try_subtract_with_work(ExactDyadic::from_f64(start.get()), work)?
            .try_add_with_work(
                ExactDyadic::from_f64(axis.period()).try_product_with_work(
                    &ExactDyadic::from_i64(self.longitude.periods()),
                    work,
                )?,
                work,
            )?
            .try_product_with_work(&ExactDyadic::from_f64(axis.radians_per_unit()), work)?;
        let latitude_rate = ExactDyadic::from_f64(self.latitude.end())
            .try_subtract_with_work(ExactDyadic::from_f64(self.latitude.start()), work)?
            .try_product_with_work(&ExactDyadic::from_f64(self.latitude.signed_unit()), work)?;
        Ok([longitude_rate, latitude_rate])
    }

    pub(crate) fn length(&self, geodesic: &Geodesic) -> Result<f64> {
        self.length_with_work(geodesic, &mut Unmetered)
    }

    pub(crate) fn length_with_work(
        &self,
        geodesic: &Geodesic,
        work: &mut impl Work,
    ) -> Result<f64> {
        if self.latitude.delta() == 0.0 {
            work.charge_into_error(1)?;
            return self.finite_length(self.parallel_length(geodesic));
        }

        if let Some(meridian) = self.meridian {
            work.charge_into_error(1)?;
            return self.finite_length(super::inverse_distance(
                geodesic,
                meridian.longitude,
                meridian.start_latitude,
                meridian.longitude,
                meridian.end_latitude,
            ));
        }

        self.integrate_full_with_work(geodesic, work)
    }

    /// Shared source-edge arclength fraction for both carried ordinates.
    pub(crate) fn arclength_fraction(
        &self,
        parameter: f64,
        total_length: Option<f64>,
        geodesic: &Geodesic,
    ) -> Result<f64> {
        self.arclength_fraction_with_work::<false>(
            parameter,
            total_length,
            geodesic,
            &mut Unmetered,
        )
    }

    /// Normalized length from the chosen original endpoint. An end-relative
    /// request evaluates the latitude profile from that end, without rounding
    /// `1 - parameter` or constructing a reversed geographic edge.
    pub(crate) fn arclength_fraction_with_work<const FROM_END: bool>(
        &self,
        parameter: f64,
        total_length: Option<f64>,
        geodesic: &Geodesic,
        work: &mut impl Work,
    ) -> Result<f64> {
        if parameter <= 0.0 {
            return Ok(0.0);
        }
        if parameter >= 1.0 {
            return Ok(1.0);
        }
        if self.has_constant_speed(geodesic) {
            return Ok(parameter);
        }
        #[cfg(test)]
        update_test_progress(|progress| {
            progress.fraction_measurements = progress.fraction_measurements.wrapping_add(1);
        });
        if !self.is_meridian()
            && self
                .longitude_delta
                .abs()
                .max(self.latitude.radians_rate().abs())
                >= f64::MIN_POSITIVE
        {
            let total = total_length.map_or_else(|| self.length_with_work(geodesic, work), Ok)?;
            if total >= f64::MIN_POSITIVE {
                let partial =
                    self.integrate_interval::<false, FROM_END>(0.0, parameter, geodesic, work)?;
                if partial >= f64::MIN_POSITIVE {
                    return Ok((partial / total).clamp(0.0, 1.0));
                }
            }
        }
        // Normalize before source-angle or metre underflow can erase the
        // interval. Meridians also use the original latitude profile rather
        // than inherit inverse-distance rounding at their endpoints.
        Ok(
            (parameter * self.arclength_ratio::<FROM_END>(parameter, geodesic, work)?)
                .clamp(0.0, 1.0),
        )
    }

    /// Mean section speed divided by the whole edge's mean speed.
    ///
    /// The caller has established a nonconstant path. Surface radius and
    /// angular-rate magnitude cancel before numerical integration, so the ratio
    /// remains available when physical lengths underflow. `parameter` is in
    /// `[0, 1]`; zero evaluates the limiting speed at the chosen endpoint.
    pub(crate) fn arclength_ratio<const FROM_END: bool>(
        &self,
        parameter: f64,
        geodesic: &Geodesic,
        work: &mut impl Work,
    ) -> Result<f64> {
        Ok(self
            .arclength_ratio_impl::<FROM_END>(parameter, geodesic, false, work)?
            .value)
    }

    /// Evaluate the same ratio with an adaptive quadrature discrepancy.
    pub(crate) fn arclength_ratio_estimate<const FROM_END: bool>(
        &self,
        parameter: f64,
        geodesic: &Geodesic,
        work: &mut impl Work,
    ) -> Result<crate::geometry::MetricEstimate> {
        self.arclength_ratio_impl::<FROM_END>(parameter, geodesic, true, work)
    }

    fn arclength_ratio_impl<const FROM_END: bool>(
        &self,
        parameter: f64,
        geodesic: &Geodesic,
        estimate: bool,
        work: &mut impl Work,
    ) -> Result<crate::geometry::MetricEstimate> {
        use super::derivatives::chart_velocity;

        debug_assert!(!self.is_degenerate());
        debug_assert!((0.0..=1.0).contains(&parameter));
        if self.has_constant_speed(geodesic) {
            return Ok(crate::geometry::MetricEstimate {
                value: 1.0,
                absolute_error: 0.0,
            });
        }
        let (_, [longitude_rate, latitude_rate]) = self
            .normalized_angular_rates(work)?
            .expect("an admitted nonconstant source retains an angular rate");
        let speed = |parameter, from_end| {
            let (sin_latitude, cos_latitude) = if from_end {
                self.latitude.sincos::<true>(parameter)
            } else {
                self.latitude.sincos::<false>(parameter)
            };
            let (east, north) = chart_velocity(
                1.0,
                1.0 - geodesic.f,
                sin_latitude,
                cos_latitude,
                longitude_rate,
                latitude_rate,
            );
            east.hypot(north)
        };
        let short = self.latitude.admits_gl4(
            self.longitude_delta,
            self.latitude.radians_rate(),
            1.0 - geodesic.f,
        );
        if estimate {
            let mean = super::super::path_integral::integrate_with_estimate(
                0.0,
                1.0,
                |unit| speed(unit, false),
                work,
            )?;
            let section = super::super::path_integral::integrate_with_estimate(
                0.0,
                1.0,
                |unit| speed(unit * parameter, FROM_END),
                work,
            )?;
            return Ok(super::super::path_integral::ratio_estimate(section, mean));
        }
        let mean = if short {
            super::super::path_integral::gauss4::<true>(0.0, 1.0, |unit| speed(unit, false), work)?
        } else {
            super::super::path_integral::integrate(0.0, 1.0, |unit| speed(unit, false), work)?
        };
        let section = if parameter <= 0.0 {
            speed(0.0, FROM_END)
        } else if short {
            super::super::path_integral::gauss4::<true>(
                0.0,
                1.0,
                |unit| speed(unit * parameter, FROM_END),
                work,
            )?
        } else {
            super::super::path_integral::integrate(
                0.0,
                1.0,
                |unit| speed(unit * parameter, FROM_END),
                work,
            )?
        };
        Ok(crate::geometry::MetricEstimate {
            value: section / mean,
            absolute_error: 0.0,
        })
    }

    pub(crate) fn is_parallel(&self) -> bool {
        self.latitude.delta() == 0.0
    }

    /// Whether this nonconstant curve follows one physical meridian.
    pub(crate) const fn is_meridian(&self) -> bool {
        self.meridian.is_some()
    }

    // A sphere has constant meridian speed; parallels have constant speed on every spheroid.
    fn has_constant_speed(&self, geodesic: &Geodesic) -> bool {
        self.is_parallel() || (self.is_meridian() && geodesic.f == 0.0)
    }

    fn parallel_length(&self, geodesic: &Geodesic) -> f64 {
        let colatitude = self.latitude.pole() - self.latitude.start().abs();
        let theta = colatitude * self.latitude.signed_unit().abs();
        let cos_latitude = theta.sin();
        let physical_latitude = self.latitude.start() * self.frame.latitude_orientation_sign();
        let sin_latitude = theta.cos().copysign(physical_latitude);
        super::derivatives::chart_velocity(
            geodesic.a,
            1.0 - geodesic.f,
            sin_latitude,
            cos_latitude,
            self.longitude_delta,
            0.0,
        )
        .0
        .abs()
    }

    /// Ellipsoidal arclength from the stored start to parameter `t`.
    pub(crate) fn arclength(&self, t: f64, geodesic: &Geodesic) -> Result<f64> {
        self.arclength_with_work(t, None, geodesic, &mut Unmetered)
    }

    pub(crate) fn arclength_with_work(
        &self,
        t: f64,
        total_length: Option<f64>,
        geodesic: &Geodesic,
        work: &mut impl Work,
    ) -> Result<f64> {
        debug_assert!((0.0..=1.0).contains(&t));
        if t <= 0.0 {
            return Ok(0.0);
        }
        if t >= 1.0 {
            return total_length.map_or_else(|| self.length_with_work(geodesic, work), Ok);
        }
        if self.latitude.delta() == 0.0 {
            let total = total_length.map_or_else(|| self.length_with_work(geodesic, work), Ok)?;
            return self.finite_length(total * t);
        }
        if let Some(meridian) = self.meridian {
            work.charge_into_error(1)?;
            let position = self.geodetic_position(t)?;
            return self.finite_length(super::inverse_distance(
                geodesic,
                meridian.longitude,
                meridian.start_latitude,
                meridian.longitude,
                position.y,
            ));
        }
        self.integrate_with_work(0.0, t, geodesic, work)
    }

    /// Station and its measured ellipsoidal arclength at the selected parameter.
    pub(crate) fn locate_t(
        &self,
        distance: f64,
        length: f64,
        geodesic: &Geodesic,
    ) -> Result<ChartStation> {
        if distance <= 0.0 || length == 0.0 {
            return Ok(ChartStation {
                parameter: 0.0,
                arclength: 0.0,
            });
        }
        if distance >= length {
            return Ok(ChartStation {
                parameter: 1.0,
                arclength: length,
            });
        }
        if self.latitude.delta() == 0.0 {
            let parameter = distance / length;
            return Ok(ChartStation {
                parameter,
                arclength: self.finite_length(length * parameter)?,
            });
        }

        let dphi = self.latitude.radians_rate();
        let axis_ratio = 1.0 - geodesic.f;
        let mut lower = 0.0;
        let mut upper = 1.0;
        let mut parameter = distance / length;
        let mut best = None;
        let tolerance = RELATIVE_LENGTH_ERROR * length;

        for _ in 0..64 {
            let arclength = self.arclength(parameter, geodesic)?;
            #[cfg(test)]
            update_test_progress(|progress| {
                progress.station_measurements = progress.station_measurements.wrapping_add(1);
            });
            let station = ChartStation {
                parameter,
                arclength,
            };
            let residual = arclength - distance;
            let error = residual.abs();
            if best.is_none_or(|(_, previous_error)| error < previous_error) {
                best = Some((station, error));
            }
            if error <= tolerance {
                return Ok(station);
            }
            if residual > 0.0 {
                upper = parameter;
            } else {
                lower = parameter;
            }

            let speed = if self.latitude.delta().is_finite() {
                self.speed::<false, false>(parameter, geodesic.a, axis_ratio, dphi)
            } else {
                self.speed::<true, false>(parameter, geodesic.a, axis_ratio, dphi)
            };
            let newton = parameter - residual / speed;
            let midpoint = f64::midpoint(lower, upper);
            parameter = if newton > lower && newton < upper {
                newton
            } else {
                midpoint
            };
            #[expect(
                clippy::float_cmp,
                reason = "an iterate equal to a bracket endpoint cannot advance past adjacent binary64 values"
            )]
            if parameter == lower || parameter == upper {
                break;
            }
        }

        Ok(best
            .expect("station inversion measures its first iterate")
            .0)
    }

    pub(in crate::crs::geodesic) fn integrate(
        &self,
        start: f64,
        end: f64,
        geodesic: &Geodesic,
    ) -> Result<f64> {
        self.integrate_with_work(start, end, geodesic, &mut Unmetered)
    }

    pub(crate) fn integrate_with_work(
        &self,
        start: f64,
        end: f64,
        geodesic: &Geodesic,
        work: &mut impl Work,
    ) -> Result<f64> {
        self.integrate_interval::<false, false>(start, end, geodesic, work)
    }

    fn integrate_full_with_work(&self, geodesic: &Geodesic, work: &mut impl Work) -> Result<f64> {
        self.integrate_interval::<true, false>(0.0, 1.0, geodesic, work)
    }

    fn integrate_interval<const FULL: bool, const FROM_END: bool>(
        &self,
        start: f64,
        end: f64,
        geodesic: &Geodesic,
        work: &mut impl Work,
    ) -> Result<f64> {
        if self.latitude.delta().is_finite() {
            self.integrate_interval_range::<FULL, false, FROM_END>(start, end, geodesic, work)
        } else {
            self.integrate_interval_range::<FULL, true, FROM_END>(start, end, geodesic, work)
        }
    }

    #[expect(
        clippy::float_cmp,
        reason = "only an exactly zero-width partial interval has zero arclength"
    )]
    fn integrate_interval_range<const FULL: bool, const WIDE: bool, const FROM_END: bool>(
        &self,
        start: f64,
        end: f64,
        geodesic: &Geodesic,
        work: &mut impl Work,
    ) -> Result<f64> {
        if !FULL && start == end {
            return Ok(0.0);
        }
        let axis_ratio = 1.0 - geodesic.f;
        let dphi = self.latitude.radians_rate();
        if self
            .latitude
            .admits_gl4(self.longitude_delta, dphi, axis_ratio)
        {
            let value = super::super::path_integral::gauss4::<FULL>(
                start,
                end,
                |parameter| self.speed::<WIDE, FROM_END>(parameter, geodesic.a, axis_ratio, dphi),
                work,
            )?;
            return self.finite_length(value);
        }

        let value = super::super::path_integral::integrate(
            start,
            end,
            |parameter| self.speed::<WIDE, FROM_END>(parameter, geodesic.a, axis_ratio, dphi),
            work,
        )?;
        self.finite_length(value)
    }

    fn finite_length(&self, length: f64) -> Result<f64> {
        if length.is_finite() && length >= 0.0 {
            Ok(length)
        } else {
            Err(GeometryErrorKind::message(
                "chart-edge length is not representable in binary64 metres",
            ))
        }
    }

    fn speed<const WIDE: bool, const FROM_END: bool>(
        &self,
        t: f64,
        semi_major: f64,
        axis_ratio: f64,
        dphi: f64,
    ) -> f64 {
        let (sin_latitude, cos_latitude) = self.latitude.sincos_range::<WIDE, FROM_END>(t);
        let (east, north) = super::derivatives::chart_velocity(
            semi_major,
            axis_ratio,
            sin_latitude,
            cos_latitude,
            self.longitude_delta,
            dphi,
        );
        east.hypot(north)
    }
}

#[cfg(test)]
mod station_tests {
    use super::ChartStation;

    #[test]
    fn station_fraction_uses_the_retained_measure_only_at_its_parameter() {
        let station = ChartStation {
            parameter: 0.25,
            arclength: 3.0,
        };
        assert_eq!(station.fraction_at(0.25, 8.0), Some(0.375));
        assert_eq!(station.fraction_at(0.25_f64.next_up(), 8.0), None);
        assert_eq!(station.fraction_at(0.25_f64.next_down(), 8.0), None);
        assert_eq!(station.fraction_at(0.25, 0.0), None);
    }
}
