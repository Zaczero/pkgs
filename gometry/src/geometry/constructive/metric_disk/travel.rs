//! Selected-surface travel for constructive samples, preserving native scale.
//!
//! Ordinary travel uses the selected ellipsoid's direct geodesic. When its
//! quadratic correction is below publication resolution, the source-conditioned
//! differential is evaluated in native angular coordinates before narrowing.
//! Boundary realization still
//! owns the side and chord checks on the published target model.

use geographiclib_rs::{DirectGeodesic as _, InverseGeodesic as _};

use super::radius::DiskRadius;
use super::tangent::NativeTangent;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geographic::GeodeticPole;
use crate::geometry::space::GeometryModel;
use crate::geometry::{ExactDyadic, ExactRational, Point};

/// Operation-local direct-geodesic preparation on the selected unit surface.
pub(in crate::geometry::constructive) struct GeographicTravel<'metric> {
    metric: &'metric GeodesicMetric,
    unit: geographiclib_rs::Geodesic,
    model: GeometryModel,
    operation: &'static str,
}

/// Actual normal travel and its unit-axis transverse Jacobi data.
///
/// Reduced length is in selected-semimajor-axis units, not physical metres.
/// The tangent is the transported original FORWARD tangent in the published
/// native point's longitude/pole gauge.
pub(in crate::geometry::constructive) struct NormalTravelSample {
    /// Actual output XY in the construction's native frame and model.
    pub(in crate::geometry::constructive) point: Point,
    /// Unit physical east/north of the transported original forward tangent.
    pub(in crate::geometry::constructive) tangent: [f64; 2],
    pub(in crate::geometry::constructive) reduced_length: ExactDyadic,
    /// Dimensionless normal-geodesic scale M12.
    pub(in crate::geometry::constructive) scale: f64,
}

impl<'metric> GeographicTravel<'metric> {
    /// Prepare the selected flattening once for all samples in a construction.
    pub(in crate::geometry::constructive) fn new(
        metric: &'metric GeodesicMetric,
        model: GeometryModel,
        operation: &'static str,
    ) -> Self {
        Self {
            metric,
            unit: geographiclib_rs::Geodesic::new(1.0, metric.geodesic.f),
            model,
            operation,
        }
    }

    /// Selected metric authority in the same normalized surface units as travel.
    pub(in crate::geometry::constructive) const fn metric(&self) -> &'metric GeodesicMetric {
        self.metric
    }

    /// Unit-axis separation and endpoint forward azimuths between constructed points.
    ///
    /// This is geometry-only local contact work, not an inverse source parameter
    /// or any field/endpoint qualification.
    pub(in crate::geometry::constructive) fn inverse_unit(
        &self,
        first: Point,
        last: Point,
    ) -> Result<(f64, f64, f64)> {
        let first = self
            .metric
            .frame
            .to_geodesic_point(first)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
        let last = self
            .metric
            .frame
            .to_geodesic_point(last)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
        let (distance, start, end, _): (f64, f64, f64, f64) =
            self.unit.inverse(first.y, first.x, last.y, last.x);
        if !distance.is_finite() || !start.is_finite() || !end.is_finite() {
            return Err(crate::geometry::GeometryErrorKind::message(
                "offset_curve: local constructed-point separation is unresolved at working precision",
            ));
        }
        Ok((distance, start, end))
    }

    /// Evaluate the same normal image as vector travel and retain its Jacobi factors.
    ///
    /// `side` is +1 for physical left, -1 for right. Source speed and signed
    /// source curvature remain with the original provider; callers combine them
    /// with this UNIT-axis reduced length before narrowing their derivative.
    /// The caller admits the local normal-travel domain before evaluation.
    pub(in crate::geometry::constructive) fn normal_sample(
        &self,
        center: Point,
        radius: DiskRadius,
        tangent: [f64; 2],
        side: f64,
    ) -> Result<NormalTravelSample> {
        let length = tangent[0].hypot(tangent[1]);
        debug_assert!(length.is_finite() && length > 0.0 && matches!(side, -1.0 | 1.0));
        let tangent = tangent.map(|component| component / length);
        let normal = Point::new_raw_xy(-side * tangent[1], side * tangent[0]);
        let radius = radius.product(length)?;
        let center = self.canonical_center(center)?;
        if let Some((point, turn)) =
            NativeTangent::polar_local(self.metric, center, radius, normal)?
        {
            let (sin, cos) = turn.sin_cos();
            return Ok(NormalTravelSample {
                point: self.canonical_center(point)?,
                tangent: [
                    tangent[0] * cos + tangent[1] * sin,
                    tangent[1] * cos - tangent[0] * sin,
                ],
                reduced_length: radius.temporary_dyadic(),
                scale: 1.0,
            });
        }
        let angle = radius.scaled(1.0);
        if angle == 0.0 {
            return Ok(NormalTravelSample {
                point: self.at(center, radius, normal)?,
                tangent,
                reduced_length: radius.temporary_dyadic(),
                scale: 1.0,
            });
        }
        let source = self
            .metric
            .frame
            .to_geodesic_point(center)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
        let heading = normal.x.atan2(normal.y).to_degrees();
        let (latitude, longitude, mut final_heading, reduced_length, scale, _): (
            f64,
            f64,
            f64,
            f64,
            f64,
            f64,
        ) = self.unit.direct(source.y, source.x, heading, angle);
        if !reduced_length.is_finite() || !scale.is_finite() {
            return Err(crate::geometry::GeometryErrorKind::message(
                "offset_curve: normal direct differential is unresolved at working precision",
            ));
        }
        let point = if let Some(native) = NativeTangent::new(self.metric, center, radius)? {
            let point = native.at(center, radius, normal)?;
            self.canonical_center(point)?
        } else {
            self.publish_geodesic(center, Point::new_raw_xy(longitude, latitude))?
        };
        let published = self
            .metric
            .frame
            .to_geodesic_point(point)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
        if GeodeticPole::at_degrees(published.y).is_some() {
            final_heading += published.y.signum() * (published.x - longitude);
        }
        let tangent = crate::crs::sincos_degrees(final_heading + side * 90.0, 0.0).into();
        Ok(NormalTravelSample {
            point,
            tangent,
            reduced_length: if reduced_length == 0.0 && angle < f64::EPSILON.sqrt() {
                radius.temporary_dyadic()
            } else {
                ExactDyadic::from_f64(reduced_length)
            },
            scale,
        })
    }

    /// Incoming and outgoing native Chart gauges of a local circle at one pole.
    ///
    /// `direction` is its actual radial east/north vector in source units and
    /// `point` is the admitted native pole occurrence. The two returned ports
    /// follow increasing counterclockwise circle angle; they are one physical
    /// node and grant no original-source or field authority.
    pub(in crate::geometry::constructive) fn circle_pole_ports(
        &self,
        center: Point,
        radius: DiskRadius,
        direction: Point,
        point: Point,
    ) -> Result<[Point; 2]> {
        let sample = self.normal_sample(center, radius, [direction.y, -direction.x], 1.0)?;
        self.pole_ports_from_incoming(sample.point, sample.tangent, point)
    }

    /// Directed Chart gauges of a carried linear template at one sampled pole.
    ///
    /// The source vector and its exact derivative remain distinct: radial and
    /// transverse changes use the selected direct geodesic and its reduced
    /// length before the final tangent direction is narrowed.
    pub(in crate::geometry::constructive) fn segment_pole_ports(
        &self,
        center: Point,
        radius: DiskRadius,
        vector: Point,
        start: Point,
        end: Point,
        point: Point,
    ) -> Result<Option<[Point; 2]>> {
        let [delta_east, delta_north] = [
            ExactDyadic::from_f64(end.x).try_subtract(ExactDyadic::from_f64(start.x))?,
            ExactDyadic::from_f64(end.y).try_subtract(ExactDyadic::from_f64(start.y))?,
        ];
        let scale = vector.x.abs().max(vector.y.abs());
        let (sample_point, tangent) = if scale == 0.0 {
            let tangent = [
                ExactRational::from_dyadic(delta_east),
                ExactRational::from_dyadic(delta_north),
            ];
            (center, tangent)
        } else {
            let east = vector.x / scale;
            let north = vector.y / scale;
            let length = east.hypot(north);
            let radial = [east / length, north / length];
            let [radial_east, radial_north] = radial;
            let clockwise = [radial_north, -radial_east];
            let travel = radius.product(scale)?.product(length)?;
            let sample = self.normal_sample(center, travel, clockwise, 1.0)?;
            let dot = |[east, north]: [f64; 2]| -> Result<ExactRational> {
                Ok(ExactRational::from_dyadic(
                    delta_east
                        .try_product(&ExactDyadic::from_f64(east))?
                        .try_add(delta_north.try_product(&ExactDyadic::from_f64(north))?)?,
                ))
            };
            let radial_rate = dot(radial)?;
            let transverse_rate = dot(clockwise)?;
            let ratio = if travel.is_zero() {
                ExactRational::one()
            } else {
                ExactRational::new(sample.reduced_length, travel.temporary_dyadic())?
            };
            let transverse_rate = transverse_rate.try_product(&ratio)?;
            let [clockwise_east, clockwise_north] = sample.tangent;
            let component = |radial: f64, transverse: f64| -> Result<ExactRational> {
                radial_rate
                    .try_product(&ExactRational::from_f64(radial))?
                    .try_add(&transverse_rate.try_product(&ExactRational::from_f64(transverse))?)
            };
            (sample.point, [
                component(-clockwise_north, clockwise_east)?,
                component(clockwise_east, clockwise_north)?,
            ])
        };
        let [east, north] = tangent;
        let east_magnitude = DiskRadius::from_rational_magnitude(&east)?;
        let north_magnitude = DiskRadius::from_rational_magnitude(&north)?;
        let maximum = if east_magnitude.compare(north_magnitude).is_lt() {
            north_magnitude
        } else {
            east_magnitude
        };
        if maximum.is_zero() {
            return Ok(None);
        }
        let mut incoming = [0.0; 2];
        for (output, (component, magnitude)) in incoming
            .iter_mut()
            .zip([(east, east_magnitude), (north, north_magnitude)])
        {
            let negative = component.try_cmp(&ExactRational::zero())?.is_lt();
            let value = magnitude.ratio(maximum);
            *output = if negative { value } else { -value };
        }
        self.pole_ports_from_incoming(sample_point, incoming, point)
            .map(Some)
    }

    /// Map an incoming physical tangent to the two gauges of one pole node.
    fn pole_ports_from_incoming(
        &self,
        sample_point: Point,
        incoming: [f64; 2],
        point: Point,
    ) -> Result<[Point; 2]> {
        let frame = self.metric.frame;
        let hemisphere = point.y.signum() * frame.latitude_orientation_sign();
        let [east, north] = incoming;
        let radial = -hemisphere * north;
        let half = ExactRational::from_f64(frame.longitude().half_period());
        let turn = if east == 0.0 && radial.is_sign_positive() {
            ExactRational::zero()
        } else if east == 0.0 {
            half.try_product(&ExactRational::from_f64(
                east.signum() * frame.longitude_orientation_sign(),
            ))?
        } else if radial == 0.0 {
            half.try_product(&ExactRational::from_f64(
                0.5 * east.signum() * frame.longitude_orientation_sign(),
            ))?
        } else {
            ExactRational::from_f64(east.atan2(radial))
                .try_quotient(&ExactRational::from_f64(
                    frame.longitude().radians_per_unit(),
                ))?
                .try_product(&ExactRational::from_f64(frame.longitude_orientation_sign()))?
        };
        let sample_longitude = frame
            .longitude()
            .canonicalize(sample_point.x)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
            .get();
        let base = ExactRational::from_f64(sample_longitude).try_add(&turn)?;
        let negative_half = ExactRational::zero().try_subtract(&half)?;
        let period = ExactRational::from_f64(frame.longitude().period());
        let port = |longitude: &ExactRational| -> Result<Point> {
            let longitude = if longitude.try_cmp(&half)?.is_ge() {
                longitude.try_subtract(&period)?
            } else if longitude.try_cmp(&negative_half)?.is_lt() {
                longitude.try_add(&period)?
            } else {
                longitude.clone()
            };
            let longitude = frame
                .longitude()
                .canonicalize(longitude.round()?)
                .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
                .get();
            Ok(Point::new_raw_xy(longitude, point.y))
        };
        let first = port(&base)?;
        let opposite = base.try_add(&half)?;
        Ok([first, port(&opposite)?])
    }

    /// Selected-surface Exp of retained physical east/north unit-axis components.
    ///
    /// A tiny transverse component can remain publishable after native scaling,
    /// even when a heading rounded near 90 degrees would erase it. In that sparse
    /// regime, the unit-surface reduced length retains the transverse Jacobi
    /// displacement. The omitted quadratic correction is below working angular
    /// resolution in the caller's admitted local direct domain.
    pub(in crate::geometry::constructive) fn at_retained_components(
        &self,
        center: Point,
        components: [ExactDyadic; 2],
    ) -> Result<Point> {
        let [east_sign, north_sign] = components.each_ref().map(|value| {
            if value.cmp(&ExactDyadic::zero()).is_lt() {
                -1.0
            } else {
                1.0
            }
        });
        let [x, y] = components;
        let east = (DiskRadius::from_dyadic_magnitude(x)?, east_sign);
        let north = (DiskRadius::from_dyadic_magnitude(y)?, north_sign);
        let major_is_north = east.0.compare(north.0).is_lt();
        let [(major_radius, major_sign), (minor_radius, minor_sign)] = if major_is_north {
            [north, east]
        } else {
            [east, north]
        };
        if major_radius.is_zero() {
            return self.at(center, major_radius, Point::new_raw_xy(0.0, 0.0));
        }
        let ratio = minor_radius.ratio(major_radius);
        let orient = |minor| {
            if major_is_north {
                [minor, major_sign]
            } else {
                [major_sign, minor]
            }
        };
        let [east, north] = orient(minor_sign * ratio);
        if ratio > 8.0 * f64::EPSILON || minor_radius.is_zero() {
            return self.at_vector(center, major_radius, Point::new_raw_xy(east, north));
        }
        let [east, north] = orient(0.0);
        let sample = self.normal_sample(center, major_radius, [north, -east], 1.0)?;
        let negative = sample.reduced_length.cmp(&ExactDyadic::zero()).is_lt();
        let transverse = minor_radius
            .product_radius(DiskRadius::from_dyadic_magnitude(sample.reduced_length)?)?
            .quotient_radius(major_radius)?;
        let left = (if major_is_north {
            major_sign * minor_sign < 0.0
        } else {
            major_sign * minor_sign > 0.0
        }) ^ negative;
        let [x, y] = sample
            .tangent
            .map(|value| if left { -value } else { value });
        self.at(sample.point, transverse, Point::new_raw_xy(x, y))
    }

    /// Carry a tangent-plane vector whose coordinates are multiples of `radius`.
    ///
    /// Direction and length are separated before narrowing. A vector norm may
    /// overflow binary64, and the base radius may underflow it, while their
    /// product remains an ordinary representable travel distance.
    pub(in crate::geometry::constructive) fn at_vector(
        &self,
        center: Point,
        radius: DiskRadius,
        vector: Point,
    ) -> Result<Point> {
        let scale = vector.x.abs().max(vector.y.abs());
        if !scale.is_finite() {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                self.operation,
            ));
        }
        if scale == 0.0 {
            return self.at(center, DiskRadius::from_parts(0.0, 0)?, vector);
        }
        let east = vector.x / scale;
        let north = vector.y / scale;
        let length = east.hypot(north);
        self.at(
            center,
            radius.product(scale)?.product(length)?,
            Point::new_raw_xy(east / length, north / length),
        )
    }

    /// Resolve a local meridian motion toward its nearest native pole.
    ///
    /// A pole crossing saturates the requested latitude; an unpublishably
    /// small remaining gap publishes the pole. `None` leaves nonlocal motion
    /// with the ordinary selected-surface meridian owner. The physical
    /// distance and measuring axis retain their ratio for cell decisions.
    pub(in crate::geometry::constructive) fn polar_meridian_toward_pole(
        &self,
        center: Point,
        radius: DiskRadius,
        distance: f64,
        measuring_axis: f64,
        pole: f64,
    ) -> Result<Option<f64>> {
        if crate::geometry::same_topological_coordinate(center.y, 0.0)
            || center.y.is_sign_negative() != pole.is_sign_negative()
        {
            return Ok(None);
        }
        if let Some(latitude) = super::polar_meridian::toward_pole(
            self.metric.frame,
            center.y,
            self.metric.geodesic.f,
            distance,
            measuring_axis,
        )? {
            return Ok(Some(latitude));
        }
        let north = pole.signum() * self.metric.frame.latitude_orientation_sign();
        let Some((point, turn)) =
            NativeTangent::polar_local(self.metric, center, radius, Point::new_raw_xy(0.0, north))?
        else {
            return Ok(None);
        };
        if !crate::geometry::same_topological_coordinate(turn, 0.0)
            || crate::geometry::same_topological_coordinate(point.y, pole)
        {
            Ok(Some(pole))
        } else {
            Ok(Some(point.y))
        }
    }

    /// Travel by a retained normalized distance in a unit east/north direction.
    ///
    /// Planar output retains its source longitude sheet; intrinsic output uses
    /// canonical computed coordinates before narrowing a displacement. At an
    /// exact pole, latitude displacement can be unpublishably small; returning that
    /// plateau is positional sampling, not a disk-side or Full decision.
    pub(in crate::geometry::constructive) fn at(
        &self,
        center: Point,
        radius: DiskRadius,
        direction: Point,
    ) -> Result<Point> {
        let center = self.canonical_center(center)?;
        if radius.is_zero() {
            return Ok(center.to_xy());
        }
        let angle = radius.scaled(1.0);
        if let Some((point, _)) =
            NativeTangent::polar_local(self.metric, center, radius, direction)?
        {
            return self.canonical_center(point);
        }
        if let Some(tangent) = NativeTangent::new(self.metric, center, radius)? {
            let point = tangent.at(center, radius, direction)?;
            return if matches!(self.model, GeometryModel::Planar) {
                Ok(point)
            } else {
                self.metric
                    .frame
                    .canonical_computed_point(point)
                    .map_err(|_| {
                        crate::geometry::GeometryErrorKind::unrepresentable_output(self.operation)
                    })
            };
        }
        if angle == 0.0 {
            // An exact pole has no longitude differential. This is a sampling
            // plateau; side and positive-area realization remain separate.
            return Ok(center.to_xy());
        }
        let source = self
            .metric
            .frame
            .to_geodesic_point(center)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
        let azimuth = direction.x.atan2(direction.y).to_degrees();
        let (latitude, longitude): (f64, f64) =
            self.unit.direct(source.y, source.x, azimuth, angle);
        self.publish_geodesic(center, Point::new_raw_xy(longitude, latitude))
    }

    fn canonical_center(&self, center: Point) -> Result<Point> {
        if matches!(self.model, GeometryModel::Planar) {
            Ok(center)
        } else {
            self.metric
                .frame
                .canonical_computed_point(center)
                .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))
        }
    }

    fn publish_geodesic(&self, center: Point, point: Point) -> Result<Point> {
        let point = if matches!(self.model, GeometryModel::Planar) {
            self.metric
                .frame
                .point_from_geodesic_in_lifted_chart(point, center.x)
        } else {
            self.metric.frame.point_from_geodesic(point)
        };
        point
            .map_err(|_| crate::geometry::GeometryErrorKind::unrepresentable_output(self.operation))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{MetricModel, SelectedSphere, SphereRadius};
    use crate::geometry::GeodesicMetric as _;
    use crate::geometry::distance::point_distance_bounds;
    use crate::geometry::numerics::product::exact_power_of_two;

    #[test]
    fn native_pole_neighbor_keeps_a_subcell_meridian_travel() {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric = GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(0.0, frame.pole().next_down());
        let pole = Point::new_raw_xy(0.0, frame.pole());
        assert_eq!(
            frame.to_geodesic_point(center).unwrap().y,
            frame.to_geodesic_point(pole).unwrap().y,
            "degree-space direct travel merges these source sites"
        );
        let clearance = point_distance_bounds(&metric, center, pole).unwrap();
        assert!(clearance.lower > 0.0);
        let radius = DiskRadius::from_parts(clearance.lower * 0.25, 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Planar, "buffer");
        let sample = travel
            .at(center, radius, Point::new_raw_xy(0.0, 1.0))
            .unwrap();
        assert_eq!(sample.y, center.y);
    }

    #[rstest::rstest]
    #[case::north_sphere(0.0, 1.0)]
    #[case::south_sphere(0.0, -1.0)]
    #[case::north_oblate(1.0 / 298.257_223_563, 1.0)]
    #[case::south_oblate(1.0 / 298.257_223_563, -1.0)]
    fn subcell_meridian_preserves_native_center_on_selected_surface(
        #[case] flattening: f64,
        #[case] hemisphere: f64,
    ) {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric =
            GeodesicMetric::from_retained("native angle", frame, 1.0, flattening, None).unwrap();
        let center = Point::new_raw_xy(1.0, frame.pole().next_down() * hemisphere);
        let gap = frame.pole() - center.y.abs();
        let radius =
            DiskRadius::from_parts(gap * 0.11 * (1.0 - flattening).powi(2) * 0.1, 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        for north in [hemisphere, -hemisphere] {
            let sample = travel
                .at(center, radius, Point::new_raw_xy(0.0, north))
                .unwrap();
            assert_eq!(sample.x, center.x);
            assert_eq!(sample.y, center.y);
            let normal = travel
                .normal_sample(center, radius, [1.0, 0.0], north)
                .unwrap();
            assert_eq!(normal.point.x, center.x);
            assert_eq!(normal.point.y, center.y);
            assert_eq!(normal.tangent, [1.0, 0.0]);
        }
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    fn polar_local_travel_publishes_a_representable_step(#[case] flattening: f64) {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric =
            GeodesicMetric::from_retained("native angle", frame, 1.0, flattening, None).unwrap();
        let center = Point::new_raw_xy(1.0, frame.pole().next_down());
        let spacing = (frame.pole() - center.y) * 0.11 / (1.0 - flattening);
        let inside = DiskRadius::from_parts(spacing * 0.25, 0).unwrap();
        let crossing = DiskRadius::from_parts(spacing * 0.75, 0).unwrap();
        let north = Point::new_raw_xy(0.0, 1.0);
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        assert_eq!(travel.at(center, inside, north).unwrap().y, center.y);
        assert_eq!(travel.at(center, crossing, north).unwrap().y, frame.pole());
        assert_eq!(
            travel
                .at(center, crossing, Point::new_raw_xy(0.0, -1.0))
                .unwrap()
                .y,
            center.y.next_down()
        );
        assert!(
            NativeTangent::polar_local(
                &metric,
                Point::new_raw_xy(center.x, frame.pole()),
                inside,
                north,
            )
            .unwrap()
            .is_none()
        );
        let outside = DiskRadius::from_parts(8.0 * f64::EPSILON, 0).unwrap();
        assert!(
            NativeTangent::polar_local(&metric, center, outside, north)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn native_pole_neighbor_preserves_eastward_travel_gauge() {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric = GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(1.0, frame.pole().next_down());
        let pole = Point::new_raw_xy(center.x, frame.pole());
        assert_eq!(
            frame.to_geodesic_point(center).unwrap().y,
            frame.to_geodesic_point(pole).unwrap().y,
            "degree-space direct travel merges these source sites"
        );
        let gap = (frame.pole() - center.y) * 0.11;
        let radius = DiskRadius::from_parts(gap * 0.25, 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let sample = travel
            .at(center, radius, Point::new_raw_xy(1.0, 0.0))
            .unwrap();
        // In the polar limit, eastward travel has longitude displacement
        // atan(distance / colatitude). Its omitted curvature term is below
        // binary64 resolution at this native source gap.
        let expected = center.x + 0.25_f64.atan() / 0.11;
        assert!((sample.x - expected).abs() < 1e-10);
        assert_eq!(sample.y, center.y);
    }

    #[test]
    fn polar_gauge_retains_cancellation_before_direction_selection() {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric = GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None).unwrap();
        let latitude = frame.pole().next_down().next_down().next_down();
        let center = Point::new_raw_xy(1.0, latitude);
        let native_gap = frame.pole() - latitude;
        let distance = native_gap * 0.11;
        let radius = DiskRadius::from_parts(distance, 0).unwrap();
        let east = 1e-17;
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let sample = travel
            .at(center, radius, Point::new_raw_xy(east, 1.0))
            .unwrap();

        let remaining = ExactDyadic::from_f64(native_gap)
            .try_product(&ExactDyadic::from_f64(0.11))
            .unwrap()
            .try_subtract(ExactDyadic::from_f64(distance))
            .unwrap();
        let remaining = ExactRational::from_dyadic(remaining).round().unwrap();
        assert!(
            remaining < 0.0,
            "the rounded distance passes the native pole"
        );
        let turn = (distance * east).atan2(remaining);
        assert!((sample.x - (center.x + turn / 0.11)).abs() < 1e-10);
        assert_eq!(sample.y, frame.pole());
        let normal = travel
            .normal_sample(center, radius, [1.0, -east], 1.0)
            .unwrap();
        assert_eq!(normal.point.x, sample.x);
        assert_eq!(normal.point.y, sample.y);
        assert!((normal.tangent[0] - (turn.cos() - east * turn.sin())).abs() < 1e-10);
        assert!((normal.tangent[1] - (-turn.sin() - east * turn.cos())).abs() < 1e-10);
    }

    #[rstest::rstest]
    #[case::north_sphere(0.0, 1.0, 1.0)]
    #[case::south_sphere(0.0, -1.0, 1.0)]
    #[case::north_oblate(1.0 / 298.257_223_563, 1.0, -1.0)]
    #[case::south_oblate(1.0 / 298.257_223_563, -1.0, -1.0)]
    #[case::strongly_oblate(0.3, 1.0, 1.0)]
    fn subcell_polar_travel_retains_its_published_tangent_gauge(
        #[case] flattening: f64,
        #[case] hemisphere: f64,
        #[case] east: f64,
    ) {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric =
            GeodesicMetric::from_retained("native angle", frame, 1.0, flattening, None).unwrap();
        let center = Point::new_raw_xy(1.0, frame.pole().next_down() * hemisphere);
        let gap = (frame.pole() - center.y.abs()) * 0.11;
        let radius = DiskRadius::from_parts(gap * 0.25 / (1.0 - flattening), 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let result = travel
            .normal_sample(center, radius, [0.0, -east], 1.0)
            .unwrap();
        let turn = east * 0.25_f64.atan();
        assert!((result.point.x - (center.x + turn / 0.11)).abs() < 1e-10);
        assert_eq!(result.point.y, center.y);
        assert!((result.tangent[0] + east * (hemisphere * turn).sin()).abs() < 1e-12);
        assert!((result.tangent[1] + east * turn.cos()).abs() < 1e-12);
    }

    #[rstest::rstest]
    #[case::north_sphere(0.0, 1.0)]
    #[case::south_sphere(0.0, -1.0)]
    #[case::north_oblate(0.3, 1.0)]
    #[case::south_oblate(0.3, -1.0)]
    fn oblique_polar_travel_keeps_the_source_and_published_gauges(
        #[case] flattening: f64,
        #[case] hemisphere: f64,
    ) {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric =
            GeodesicMetric::from_retained("native angle", frame, 1.0, flattening, None).unwrap();
        let center = Point::new_raw_xy(1.0, frame.pole().next_down() * hemisphere);
        let gap = (frame.pole() - center.y.abs()) * 0.11;
        let radius = DiskRadius::from_parts(gap * 0.25 / (1.0 - flattening), 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let source_tangent = [0.8 * hemisphere, -0.6];
        let result = travel
            .normal_sample(center, radius, source_tangent, 1.0)
            .unwrap();
        let turn = 0.15_f64.atan2(0.8);
        let (sin, cos) = (hemisphere * turn).sin_cos();
        assert!((result.point.x - (center.x + turn / 0.11)).abs() < 1e-10);
        assert_eq!(result.point.y, center.y);
        assert!(
            (result.tangent[0] - (source_tangent[0] * cos + source_tangent[1] * sin)).abs() < 1e-12
        );
        assert!(
            (result.tangent[1] - (source_tangent[1] * cos - source_tangent[0] * sin)).abs() < 1e-12
        );
    }

    #[test]
    fn subnormal_polar_turn_survives_native_longitude_scaling() {
        let longitude = crate::geographic::AngularFactor::try_new("longitude", 1e-307).unwrap();
        let latitude = crate::geographic::AngularFactor::try_new("latitude", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(longitude, latitude, 0.0).unwrap();
        let metric = GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(0.0, frame.pole().next_down());
        let gap = (frame.pole() - center.y) * 0.11;
        let radius = DiskRadius::from_parts(gap, -1077).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let sample = travel
            .at(center, radius, Point::new_raw_xy(1.0, 0.0))
            .unwrap();
        // The physical longitude turn is 2^-1077 radians, below binary64,
        // but division by the longitude unit makes it representable.
        let expected = 2.0_f64.powi(-1000) * 1e307 * 2.0_f64.powi(-77);
        assert!((sample.x / expected - 1.0).abs() < 1e-12);
        assert_eq!(sample.y, center.y);
    }

    #[test]
    fn pole_ports_keep_a_native_gauge_below_degree_range() {
        let longitude = crate::geographic::AngularFactor::try_new("longitude", 1e-307).unwrap();
        let latitude = crate::geographic::AngularFactor::try_new("latitude", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(longitude, latitude, 0.0).unwrap();
        let metric = GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None).unwrap();
        let pole = Point::new_raw_xy(1e-17, frame.pole());
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let ports = travel
            .pole_ports_from_incoming(pole, [0.0, -1.0], pole)
            .unwrap();
        assert_eq!(ports[0].x, pole.x);
        assert_eq!(ports[0].y, pole.y);
        assert_eq!(ports[1].y, pole.y);
        assert_eq!(
            frame.quotient_vertex(ports[0].x, ports[0].y),
            frame.quotient_vertex(ports[1].x, ports[1].y)
        );
    }

    #[test]
    fn opposite_pole_port_retains_a_sub_ulp_seam_residual() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let pole = Point::new_raw_xy(0.0, 90.0);
        let (east, radial) = 0.7_f64.sin_cos();
        let heading = east.atan2(radial);
        let source = Point::new_raw_xy(180.0 - heading.to_degrees(), pole.y);
        let residual = ExactRational::from_f64(source.x)
            .try_add(
                &ExactRational::from_f64(heading)
                    .try_quotient(&ExactRational::from_f64(
                        frame.longitude().radians_per_unit(),
                    ))
                    .unwrap(),
            )
            .unwrap()
            .try_subtract(&ExactRational::from_f64(180.0))
            .unwrap()
            .round()
            .unwrap();
        assert_ne!(residual, 0.0);
        let ports = travel
            .pole_ports_from_incoming(source, [east, -radial], pole)
            .unwrap();
        assert_eq!(ports[0].x, -180.0);
        assert_eq!(ports[1].x, residual);

        let cardinal = travel
            .pole_ports_from_incoming(Point::new_raw_xy(90.0, pole.y), [1.0, 0.0], pole)
            .unwrap();
        assert_eq!(cardinal[0].x, -180.0);
        assert_eq!(cardinal[1].x, 0.0);
    }

    #[test]
    fn polar_travel_and_ports_follow_west_and_south_native_axes() {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let orientation =
            crate::geographic::GeographicAxisOrientation::from_axis_directions(false, false);
        let frame = crate::geographic::GeographicFrame::try_new_with_orientation(
            unit,
            unit,
            0.2,
            orientation,
        )
        .unwrap();
        let metric = GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(1.0, -frame.pole().next_down());
        let gap = (frame.pole() - center.y.abs()) * 0.11;
        let radius = DiskRadius::from_parts(gap * 0.25, 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let sample = travel
            .at(center, radius, Point::new_raw_xy(1.0, 0.0))
            .unwrap();
        assert!((sample.x - (center.x - 0.25_f64.atan() / 0.11)).abs() < 1e-10);
        assert_eq!(sample.y, center.y);
        let pole = Point::new_raw_xy(center.x, -frame.pole());
        let ports = travel
            .pole_ports_from_incoming(pole, [1.0, 0.0], pole)
            .unwrap();
        assert!((ports[0].x - (center.x - std::f64::consts::FRAC_PI_2 / 0.11)).abs() < 1e-10);
        assert_eq!(ports[0].y, pole.y);
        assert_eq!(ports[1].y, pole.y);
    }

    #[rstest::rstest]
    #[case::north_sphere(0.0, 1.0)]
    #[case::south_sphere(0.0, -1.0)]
    #[case::north_oblate(1.0 / 298.257_223_563, 1.0)]
    #[case::south_oblate(1.0 / 298.257_223_563, -1.0)]
    #[case::strongly_oblate(0.3, 1.0)]
    fn local_polar_circle_issues_both_native_pole_ports(
        #[case] flattening: f64,
        #[case] hemisphere: f64,
    ) {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric =
            GeodesicMetric::from_retained("native angle", frame, 1.0, flattening, None).unwrap();
        let center = Point::new_raw_xy(0.0, frame.pole().next_down() * hemisphere);
        let pole = Point::new_raw_xy(0.0, frame.pole() * hemisphere);
        let gap = (frame.pole() - center.y.abs()) * 0.11;
        let radius = DiskRadius::from_parts(gap / (1.0 - flattening), 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let ports = travel
            .circle_pole_ports(center, radius, Point::new_raw_xy(0.0, hemisphere), pole)
            .unwrap();
        let quarter = std::f64::consts::FRAC_PI_2 / 0.11;
        assert!(ports.iter().any(|port| (port.x - quarter).abs() < 1e-10));
        assert!(ports.iter().any(|port| (port.x + quarter).abs() < 1e-10));
        assert!(
            ports
                .iter()
                .all(|port| port.y.to_bits() == pole.y.to_bits())
        );
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn tangent_and_radial_segments_issue_their_actual_pole_ports(#[case] flattening: f64) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None).unwrap();
        let center = Point::new_raw_xy(10.0, 85.0);
        let pole = Point::new_raw_xy(10.0, 90.0);
        let radius = DiskRadius::from_parts(metric.segment_length(center, pole), 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let tangent = travel
            .segment_pole_ports(
                center,
                radius,
                Point::new_raw_xy(0.0, 1.0),
                Point::new_raw_xy(-1.0, 1.0),
                Point::new_raw_xy(1.0, 1.0),
                pole,
            )
            .unwrap()
            .unwrap();
        assert!((tangent[0].x + 80.0).abs() < 1e-8);
        assert!((tangent[1].x - 100.0).abs() < 1e-8);
        let radial = travel
            .segment_pole_ports(
                center,
                radius,
                Point::new_raw_xy(0.0, 1.0),
                Point::new_raw_xy(0.0, 0.5),
                Point::new_raw_xy(0.0, 1.5),
                pole,
            )
            .unwrap()
            .unwrap();
        assert!((radial[0].x - 10.0).abs() < 1e-8);
        assert!((radial[1].x + 170.0).abs() < 1e-8);
        let tiny = travel
            .segment_pole_ports(
                center,
                radius,
                Point::new_raw_xy(0.0, 1.0),
                Point::new_raw_xy(0.0, 1.0),
                Point::new_raw_xy(f64::from_bits(1), 1.0),
                pole,
            )
            .unwrap()
            .unwrap();
        assert!((tiny[0].x + 80.0).abs() < 1e-8);
        assert!((tiny[1].x - 100.0).abs() < 1e-8);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn retained_ellipsoidal_vector_keeps_a_subnormal_transverse_image() {
        let model = crate::crs::metric_model(Some("+proj=longlat +a=1 +rf=50 +type=crs")).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap().unit_surface();
        let travel = GeographicTravel::new(&metric, GeometryModel::Spherical, "offset_curve");
        let mut minor = ExactDyadic::one();
        minor.exponent = -1075;
        let major = 0.2_f64;
        let point = travel
            .at_retained_components(Point::new_raw_xy(0.0, 0.0), [
                ExactDyadic::from_f64(major),
                minor.clone(),
            ])
            .unwrap();
        // The equator has constant Gaussian curvature 1/b²: its transverse
        // reduced length is b*sin(s/b), and the equatorial meridian radius b².
        let axis = 0.98_f64;
        let factor =
            axis * (major / axis).sin() / major / (axis * axis) / (std::f64::consts::PI / 180.0);
        let expected = crate::geometry::ExactRational::from_dyadic(
            minor.try_product(&ExactDyadic::from_f64(factor)).unwrap(),
        )
        .round()
        .unwrap();
        assert!(point.y > 0.0);
        assert!((point.y - expected).abs() <= 4.0 * f64::from_bits(1));
        assert!((point.x - major.to_degrees()).abs() < 1e-12);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn normal_jacobi_data_stays_in_unit_axis_units_on_a_physical_sphere() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!()
        };
        *sphere = Some(SelectedSphere::Radius(
            SphereRadius::new(7_000_000.0).unwrap(),
        ));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Spherical, "offset_curve");
        let center = Point::new_raw_xy(17.0, 23.0);
        let angle = 0.2_f64;
        let sample = travel
            .normal_sample(
                center,
                DiskRadius::from_parts(angle, 0).unwrap(),
                [0.6, 0.8],
                1.0,
            )
            .unwrap();
        let reduced = crate::geometry::ExactRational::from_dyadic(sample.reduced_length)
            .round()
            .unwrap();
        assert!((reduced - angle.sin()).abs() < 8.0 * f64::EPSILON);
        assert!((sample.scale - angle.cos()).abs() < 8.0 * f64::EPSILON);
        assert!((sample.tangent[0].hypot(sample.tangent[1]) - 1.0).abs() < 4.0 * f64::EPSILON);
        let ordinary = travel
            .at_vector(
                center,
                DiskRadius::from_parts(angle, 0).unwrap(),
                Point::new_raw_xy(-0.8, 0.6),
            )
            .unwrap();
        assert!((sample.point.x - ordinary.x).abs() < 1e-12);
        assert!((sample.point.y - ordinary.y).abs() < 1e-12);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn tiny_meridian_travel_rounds_after_native_coordinate_cancellation() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!("the source CRS is geographic");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap().unit_surface();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "offset_curve");
        let scale = exact_power_of_two(-60);
        let radius = DiskRadius::from_parts(10.0_f64.to_radians(), -60).unwrap();
        let point = travel
            .at(
                Point::new_raw_xy(0.0, -10.0 * scale),
                radius,
                Point::new_raw_xy(0.0, 1.0),
            )
            .unwrap();
        // The standalone native displacement rounds to 10*scale, but the
        // finite ratio lies below it. Its FINAL residual near zero is resolved.
        assert!(point.y < 0.0);
        assert!(point.y / scale > -5e-16 && point.y / scale < -3e-16);
        assert_eq!(point.x, 0.0);
        let center = Point::new_raw_xy(0.0, -10.0 * scale);
        let tangent = NativeTangent::new(&metric, center, radius)
            .unwrap()
            .unwrap();
        let disk =
            super::super::affine_frame::AffineDiskFrame::tangent(center, radius, &tangent, 1.0)
                .unwrap();
        assert_eq!(disk.point(0.0, 1.0).unwrap(), point);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn carried_vector_keeps_a_finite_product_of_underflowed_radius_and_overflowed_norm() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!("the source CRS is geographic");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap().unit_surface();
        let travel = GeographicTravel::new(&metric, GeometryModel::Spherical, "buffer");
        let radius = DiskRadius::from_parts(0.5, -1200).unwrap();
        assert_eq!(radius.scaled(1.0), 0.0);
        assert!(f64::MAX.hypot(f64::MAX).is_infinite());
        let point = travel
            .at_vector(
                Point::new_raw_xy(0.0, 0.0),
                radius,
                Point::new_raw_xy(f64::MAX, f64::MAX),
            )
            .unwrap();
        let expected = (f64::MAX * exact_power_of_two(-1000) * exact_power_of_two(-201))
            * (180.0 / std::f64::consts::PI);
        assert!((point.x / expected - 1.0).abs() <= 16.0 * f64::EPSILON);
        assert!((point.y / expected - 1.0).abs() <= 16.0 * f64::EPSILON);
    }
}
