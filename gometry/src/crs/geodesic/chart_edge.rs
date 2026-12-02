//! Shared chart-edge geometry, measures, and arclength parametrization.
//!
//! Longitude direction comes from `PeriodicAxis::chart_step`; latitude stays in
//! native units until pole-referenced colatitude is formed. Endpoint aliases
//! alone do not encode a complete lap.

use super::affine_latitude::AffineLatitude;
use super::{GeodesicMetric, edge_distance, ellipsoid_metric, envelope, inverse_distance};

pub(super) mod arclength;
pub(super) mod authalic;
mod bounds;
pub(super) mod derivatives;
mod metric;
mod source_interval;
#[cfg(test)]
mod tests;

use derivatives::retained_longitude_radians;

use crate::error::Result;
use crate::geographic::retained_exact::edges::retained_source_parameter;
use crate::geographic::{
    CircularInterval, GeodeticPole, GeographicFrame, LongitudeWindows, RetainedChartDisplacement,
};
use crate::geometry::{
    ChartBox, ChartMetric, CoordinateAxes, GeometryErrorKind, HasM, HasZ, MOrdinate, NodeOrdinates,
    Point, RootMetricState, ZOrdinate, resolve_source_root,
};
use crate::work::{Unmetered, Work};

#[derive(Clone, Copy, Debug)]
pub(crate) struct ChartEdge {
    frame: GeographicFrame,
    meridian: Option<MeridianCoordinates>,
    longitude: RetainedChartDisplacement,
    latitude: AffineLatitude,
    longitude_delta_native: f64,
    longitude_delta: f64,
}

#[derive(Clone, Copy, Debug)]
struct MeridianCoordinates {
    longitude: f64,
    start_latitude: f64,
    end_latitude: f64,
}

#[derive(Clone, Copy)]
pub(super) struct ChartEdgeDerivatives {
    pub(super) speed: f64,
    #[cfg(test)]
    pub(super) acceleration: f64,
    pub(super) azimuth: f64,
}

impl ChartEdge {
    /// Earliest exact incidence on this original retained Chart branch. Do not
    /// use a selected section's rounded endpoint pair as an original edge.
    pub(crate) fn contact_parameter(
        &self,
        point: Point,
    ) -> Result<Option<crate::geometry::ExactRational>> {
        let latitude = crate::geographic::Latitude::from_admitted(self.frame, point.y).get();
        let start = self.latitude.start();
        let end = self.latitude.end();
        if latitude < start.min(end) || latitude > start.max(end) {
            return Ok(None);
        }
        retained_source_parameter(self.frame, self.longitude, [start, end], point)
    }

    pub(crate) const fn frame(self) -> GeographicFrame {
        self.frame
    }

    #[expect(
        clippy::float_cmp,
        reason = "exact chart deltas and the native chart-pole magnitude determine physical degeneracy"
    )]
    pub(crate) fn is_degenerate(&self) -> bool {
        self.latitude.delta() == 0.0
            && (self.longitude_delta_native == 0.0
                || self.latitude.start().abs() == self.latitude.pole())
    }

    /// Classify whether the clock owns an interior or endpoint witness.
    #[expect(
        clippy::same_name_method,
        reason = "the private distance trait forwards to this same native witness classification"
    )]
    pub(crate) fn witness_role(&self, parameter: f64) -> crate::geometry::WitnessRole {
        if !self.is_degenerate() && parameter > 0.0 && parameter < 1.0 {
            crate::geometry::WitnessRole::Interior
        } else {
            crate::geometry::WitnessRole::Point
        }
    }

    /// Build the metric carrier for an ordinary chart branch. Latitudes come
    /// from admitted geographic coordinates; longitude branch admission can fail.
    pub(crate) fn new(start: Point, end: Point, frame: GeographicFrame) -> Result<Self> {
        let axis = frame.longitude();
        let connection = axis
            .chart_connection(start.x, end.x)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        Ok(Self::from_retained_admitted(
            start,
            end,
            frame,
            connection.retained(),
        ))
    }

    /// Build a metric edge from an already selected source or producer branch.
    /// Unlike `new`, this does not classify the branch from rounded endpoints.
    pub(crate) fn from_retained(
        start: Point,
        end: Point,
        frame: GeographicFrame,
        longitude: RetainedChartDisplacement,
    ) -> Result<Self> {
        let axis = frame.longitude();
        let admitted_start = axis
            .canonicalize(start.x)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
        let admitted_end = axis
            .canonicalize(end.x)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
        if admitted_start != longitude.endpoints()[0] || admitted_end != longitude.endpoints()[1] {
            return Err(GeometryErrorKind::Invalid(
                "retained chart edge endpoints do not match its source records".into(),
            )
            .into());
        }
        Ok(Self::from_retained_admitted(start, end, frame, longitude))
    }

    fn from_retained_admitted(
        start: Point,
        end: Point,
        frame: GeographicFrame,
        longitude: RetainedChartDisplacement,
    ) -> Self {
        let axis = frame.longitude();
        let canonical_start = longitude.endpoints()[0];
        let canonical_end = longitude.endpoints()[1];
        let longitude_delta_native = longitude.delta_native(axis);
        let latitude = AffineLatitude::from_admitted(frame, start.y, end.y);
        let meridian = (longitude_delta_native == 0.0 && latitude.delta() != 0.0).then(|| {
            let (longitude, start_latitude) = frame
                .to_geodesic_xy(canonical_start.get(), latitude.start())
                .expect("chart-edge coordinates were admitted before measurement");
            let (_, end_latitude) = frame
                .to_geodesic_xy(canonical_end.get(), latitude.end())
                .expect("chart-edge coordinates were admitted before measurement");
            MeridianCoordinates {
                longitude,
                start_latitude,
                end_latitude,
            }
        });

        Self {
            frame,
            meridian,
            longitude,
            latitude,
            longitude_delta_native,
            longitude_delta: retained_longitude_radians(
                longitude,
                axis,
                frame.longitude_orientation_sign(),
                longitude_delta_native,
            ),
        }
    }

    pub(super) fn geodetic_position(self, parameter: f64) -> Result<Point> {
        let axis = self.frame.longitude();
        let longitude = self.retained_displacement();
        let site: crate::geographic::RetainedLongitudeSite =
            axis.native_site_at(&longitude, parameter)?;
        let native = *site.native();
        let latitude = crate::geometry::interpolate_subdivision_ordinate(
            self.latitude.start(),
            self.latitude.end(),
            parameter,
        );
        let (longitude, latitude) = self
            .frame
            .to_geodesic_xy(native.get(), latitude)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
        Ok(Point::new_raw_xy(longitude, latitude))
    }

    /// Directed native longitude interval, retaining its half-turn branch.
    pub(crate) const fn retained_displacement(self) -> RetainedChartDisplacement {
        self.longitude
    }

    /// Conservative longitude/latitude bounds in the geodesic frame, in degrees.
    pub(crate) fn geodesic_bounds(self) -> ChartBox {
        let [source_start, source_end] = *self.longitude.endpoints();
        let (start_longitude, start_latitude) = self
            .frame
            .to_geodesic_xy(source_start.get(), self.latitude.start())
            .expect("chart-edge endpoints were admitted");
        let (end_longitude, end_latitude) = self
            .frame
            .to_geodesic_xy(source_end.get(), self.latitude.end())
            .expect("chart-edge endpoints were admitted");
        let south = start_latitude.min(end_latitude).next_down().max(-90.0);
        let north = start_latitude.max(end_latitude).next_up().min(90.0);
        let axis = GeographicFrame::crs84().longitude();
        // `ChartEdge::new` stores the selected chart-step delta. A Circle step
        // spans one full period; shortest steps never exceed half a period.
        // Canonicalizing both endpoints would erase that distinction.
        let circle = self.longitude_delta_native.abs() > self.frame.longitude().half_period();
        let longitude_delta = self.longitude_delta.to_degrees();
        let interval = if GeodeticPole::at_degrees(start_latitude).is_some()
            || GeodeticPole::at_degrees(end_latitude).is_some()
            || circle
        {
            CircularInterval::Full
        } else {
            let (west, east) = if longitude_delta < 0.0 {
                (end_longitude, start_longitude)
            } else {
                (start_longitude, end_longitude)
            };
            CircularInterval::from_endpoints(
                axis.canonicalize(west)
                    .expect("chart-edge endpoint is an admitted longitude"),
                axis.canonicalize(east)
                    .expect("chart-edge endpoint is an admitted longitude"),
            )
        };
        let (west, east) = match interval.windows(axis) {
            Some(
                LongitudeWindows::One([west, east]) | LongitudeWindows::Two([west, _], [_, east]),
            ) => [west, east].into(),
            Some(LongitudeWindows::Full) | None => (-180.0, 180.0),
        };
        ChartBox {
            west,
            south,
            east,
            north,
        }
    }

    pub(super) fn witness<M: ChartMetric>(
        self,
        start: Point,
        end: Point,
        parameter: f64,
        total_length: Option<f64>,
        metric: &M,
    ) -> Result<Point> {
        self.witness_with_work(start, end, parameter, total_length, metric, &mut Unmetered)
    }

    #[expect(
        clippy::float_cmp,
        reason = "exact minimizer endpoint parameters preserve input coordinates and ordinates"
    )]
    fn witness_with_work<M: ChartMetric>(
        self,
        start: Point,
        end: Point,
        parameter: f64,
        total_length: Option<f64>,
        metric: &M,
        work: &mut impl Work,
    ) -> Result<Point> {
        if parameter == 0.0 {
            return Ok(start);
        }
        if parameter == 1.0 {
            return Ok(end);
        }
        let axes = CoordinateAxes::new(
            HasZ(start.z().is_some() && end.z().is_some()),
            HasM(start.m().is_some() && end.m().is_some()),
        );
        let ordinates = if axes.has_z() || axes.has_m() {
            let source = [start, end];
            let chart_parameter = crate::geometry::ExactRational::from_f64(parameter);
            let mut state = RootMetricState::from_admitted_edge(&self, total_length);
            let mut fraction = None;
            let metric_access = || Ok(metric);
            resolve_source_root(
                self.frame,
                &source,
                self.longitude,
                &chart_parameter,
                axes,
                Some(&metric_access),
                &mut state,
                &mut fraction,
                work,
            )?
        } else {
            NodeOrdinates::default()
        };
        let position = self.chart_position(parameter)?;
        let point = Point::new_axes(
            position.x,
            position.y,
            ZOrdinate(ordinates.z_value()),
            MOrdinate(ordinates.m_value()),
        )
        .expect("an admitted chart-edge witness is finite");
        Ok(self
            .frame
            .canonical_computed_point(point)
            .expect("an admitted chart-edge witness is finite"))
    }
}
