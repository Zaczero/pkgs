//! Physical arclength and station geometry of affine geographic paths.
//!
//! Longitude travel remains the full original endpoint difference. Scaling
//! before quadrature avoids turn enumeration and overflowing angular velocities;
//! retaining the scale afterward permits whole-operation occurrence reduction.
//! Tangents and signed curvature share the original station's conditioned rates,
//! latitude and selected spheroid before physical scale or coordinate narrowing.

use geographiclib_rs::Geodesic;

use super::affine_latitude::AffineLatitude;
use super::chart_edge::derivatives::{chart_velocity, normalize_angular_rates};
use crate::error::Result;
use crate::geographic::PlanarGeographicPath;
use crate::geographic::retained_exact::edges::retained_edge_displacement;
use crate::geometry::storage::packed_columns::PolygonColumns;
use crate::geometry::{ChartMetric, ExactDyadic, ExactRational, Point, Shape};
use crate::work::Unmetered;

/// Measure stored source travel, preserving shared-collection occurrence counts.
pub(crate) fn literal_shape_length(
    metric: &impl ChartMetric,
    shape: &Shape,
    frame: crate::geographic::GeographicFrame,
) -> Result<f64> {
    let mut total = ExactDyadic::zero();
    crate::geometry::for_each_weighted_leaf(shape, |leaf, weight| {
        let mut value = ExactDyadic::zero();
        let mut add = |coordinates: &crate::geometry::CoordSeq| -> Result<()> {
            value = ExactDyadic::try_add_refs(
                &value,
                &column_length(metric, coordinates.xs(), coordinates.ys(), frame)?,
            )?;
            Ok(())
        };
        match leaf {
            Shape::LineString(line) => add(line)?,
            Shape::MultiLineString(lines) => {
                for line in lines.iter() {
                    add(line)?;
                }
            },
            Shape::Polygon(polygon) => {
                for ring in polygon.rings() {
                    add(ring)?;
                }
            },
            Shape::MultiPolygon(polygons) => {
                for polygon in polygons.iter() {
                    for ring in polygon.rings() {
                        add(ring)?;
                    }
                }
            },
            Shape::Point(_) | Shape::MultiPoint(_) | Shape::Empty(..) => {},
            Shape::GeometryCollection(_) => unreachable!("occurrence traversal visits leaves"),
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        }
        total = ExactDyadic::try_add_refs(&total, &value.try_product(weight)?)?;
        Ok(())
    })?;
    ExactRational::from_dyadic(total).round()
}

/// Physical travel of one admitted borrowed coordinate row.
pub(crate) fn literal_line_length_columns(
    metric: &impl ChartMetric,
    xs: &[f64],
    ys: &[f64],
    frame: crate::geographic::GeographicFrame,
) -> Result<f64> {
    ExactRational::from_dyadic(column_length(metric, xs, ys, frame)?).round()
}

/// Physical travel of an admitted packed polygon's original ring windows.
pub(crate) fn literal_polygon_length_columns(
    metric: &impl ChartMetric,
    columns: &PolygonColumns<'_>,
    rings: std::ops::Range<usize>,
    frame: crate::geographic::GeographicFrame,
) -> Result<f64> {
    let offsets = columns
        .ring_offsets()
        .get(rings.start..=rings.end)
        .expect("admitted polygon ring range");
    let coords = columns.coords();
    let mut total = ExactDyadic::zero();
    for &[start, end] in offsets.array_windows::<2>() {
        let window = usize::try_from(start).expect("admitted nonnegative ring offset")
            ..usize::try_from(end).expect("admitted nonnegative ring offset");
        let xs = coords
            .xs()
            .get(window.clone())
            .expect("admitted ring window");
        let ys = coords.ys().get(window).expect("admitted ring window");
        total = total.try_add(column_length(metric, xs, ys, frame)?)?;
    }
    ExactRational::from_dyadic(total).round()
}

fn column_length(
    metric: &impl ChartMetric,
    xs: &[f64],
    ys: &[f64],
    frame: crate::geographic::GeographicFrame,
) -> Result<ExactDyadic> {
    super::measure::source_line_length_columns(xs, ys, |records| {
        metric.literal_path_length(PlanarGeographicPath::from_admitted(frame, records))
    })
}

/// One literal geographic edge and its reusable physical length.
pub(crate) struct LiteralPathStations<'a> {
    /// Borrowed measuring spheroid and its native-coordinate adapter.
    metric: super::EllipsoidMetric<'a>,
    /// Interpretation of the source longitude and latitude.
    frame: crate::geographic::GeographicFrame,
    /// Original coordinate-plane endpoints without carried attributes.
    source: [Point; 2],
    /// Unrounded complete-edge physical length used by every station.
    total: ExactDyadic,
}

impl<'a> LiteralPathStations<'a> {
    pub(crate) fn new(
        geodesic: &'a Geodesic,
        frame: crate::geographic::GeographicFrame,
        start: Point,
        end: Point,
    ) -> Result<Self> {
        let metric = super::EllipsoidMetric::for_geodesic_at_frame(geodesic, 0, frame);
        let source = [start.to_xy(), end.to_xy()];
        let total =
            metric.literal_path_length(PlanarGeographicPath::from_admitted(frame, &source))?;
        Ok(Self {
            metric,
            frame,
            source,
            total,
        })
    }

    /// Unrounded physical length of the complete original edge.
    pub(crate) const fn length(&self) -> &ExactDyadic {
        &self.total
    }

    /// Evaluate the original affine source edge at its `[0, 1]` parameter.
    pub(crate) fn point_at_parameter(&self, parameter: f64) -> Point {
        let [start, end] = self.source;
        Point::new_raw_xy(
            crate::geometry::interpolate_subdivision_ordinate(start.x, end.x, parameter),
            crate::geometry::interpolate_subdivision_ordinate(start.y, end.y, parameter),
        )
    }

    /// Invert a physical arclength fraction to the original affine parameter.
    #[expect(
        clippy::float_cmp,
        reason = "endpoint fractions preserve original source parameters"
    )]
    pub(crate) fn parameter_at_fraction(&self, fraction: f64) -> Result<f64> {
        let [start, end] = self.source;
        if fraction == 0.0
            || fraction == 1.0
            || self.total.is_zero()
            || start.y.to_bits() == end.y.to_bits()
            // Physical speed is even in latitude on the selected spheroid.
            // Opposite endpoint latitudes put the equator at half arclength.
            || (fraction == 0.5 && start.y == -end.y)
        {
            return Ok(fraction);
        }
        super::bisect_arclength_fraction(fraction, |middle| {
            let prefix = [start, self.point_at_parameter(middle)];
            let partial = self
                .metric
                .literal_path_length(PlanarGeographicPath::from_admitted(self.frame, &prefix))?;
            crate::geometry::round_ratio(&partial, &self.total)
        })
    }
}

/// Geometry-only local continuation of one actual literal or retained Chart edge.
///
/// With physical angular deltas `(delta_lambda, delta_phi)`, the original extent
/// is `L=max(abs(delta_lambda), abs(delta_phi))` radians. Increasing phase by
/// `theta` advances those coordinates by `theta*(delta_lambda,delta_phi)/L`.
/// Extent and normalized rates remain wide; sampling never narrows a
/// phase/original-extent fraction. No source-field or endpoint qualification is
/// supplied by this carrier.
pub(crate) struct LiteralContinuationCurve {
    /// Actual native endpoints, including their longitude/pole gauges, without Z/M.
    source: [Point; 2],
    /// Native units, orientation and periodic axis of this original carrier.
    frame: crate::geographic::GeographicFrame,
    /// Positive maximum absolute original angular longitude/latitude displacement.
    extent: ExactDyadic,
    /// Physical eastward/northward radians per unit original-forward phase.
    rates: [ExactRational; 2],
}

/// A local affine source sample before any field or normal-image publication.
///
/// Curvature and speed are numerical differential values at the intended source
/// station. Neither the published point nor the differential grants an interval
/// enclosure, focal/no-fold certificate or contact/strip admission.
pub(crate) struct LiteralContinuationSample {
    /// Authentic native XY, retaining the selected endpoint gauge at zero phase.
    pub(crate) point: Point,
    /// Original-forward physical unit east/north in the published longitude gauge.
    pub(crate) tangent: [f64; 2],
    /// Source speed per continuation phase divided by the selected semi-major axis.
    ///
    /// Retain this ratio through phase and Jacobi-map composition: near-pole
    /// speed can be nonzero below binary64 even after source normalization.
    pub(crate) speed_per_axis: ExactRational,
    /// Signed geodesic curvature times that axis, positive toward physical left.
    pub(crate) curvature_times_axis: ExactRational,
}

impl LiteralContinuationCurve {
    /// Prepare complete literal longitude travel from admitted original records.
    ///
    /// Physically constant paths, including longitude travel confined to a pole,
    /// return `None`. Original angular extent may underflow or overflow binary64.
    pub(crate) fn new(path: PlanarGeographicPath<'_>) -> Result<Option<Self>> {
        let [start, end] = path.source_records();
        Self::with_longitude(
            path,
            &ExactDyadic::from_f64(end.x).try_subtract(ExactDyadic::from_f64(start.x))?,
        )
    }

    /// Prepare the genuine retained Chart branch in its actual endpoint gauges.
    ///
    /// The existing Chart constructor checks that the branch belongs to this
    /// endpoint pair. Neither a translated tangent-only pair nor a rounded
    /// unwrapped endpoint supplies the continuation's positions.
    pub(crate) fn from_chart(
        path: PlanarGeographicPath<'_>,
        branch: crate::geographic::RetainedChartDisplacement,
    ) -> Result<Option<Self>> {
        let [start, end] = *path.source_records();
        super::ChartEdge::from_retained(start, end, path.frame(), branch)?;
        Self::with_longitude(
            path,
            &retained_edge_displacement(branch, path.frame().longitude())?,
        )
    }

    /// Normalize the admitted carrier before extent or physical-axis narrowing.
    fn with_longitude(
        path: PlanarGeographicPath<'_>,
        longitude_delta: &ExactDyadic,
    ) -> Result<Option<Self>> {
        let frame = path.frame();
        let [start, end] = path.source_records();
        let latitude = AffineLatitude::from_admitted(frame, start.y, end.y);
        let rates = [
            longitude_delta.try_product(&ExactDyadic::from_f64(
                frame.longitude().radians_per_unit() * frame.longitude_orientation_sign(),
            ))?,
            ExactDyadic::from_f64(latitude.end())
                .try_subtract(ExactDyadic::from_f64(latitude.start()))?
                .try_product(&ExactDyadic::from_f64(latitude.signed_unit()))?,
        ];
        if rates[1].is_zero() && latitude.start().abs().to_bits() == latitude.pole().to_bits() {
            return Ok(None);
        }
        let longitude_extent = rates[0].clone().abs();
        let latitude_extent = rates[1].clone().abs();
        let extent = if longitude_extent.cmp(&latitude_extent).is_ge() {
            longitude_extent
        } else {
            latitude_extent
        };
        if extent.is_zero() {
            return Ok(None);
        }
        let normalized = [
            ExactRational::new(rates[0].clone(), extent.clone())?,
            ExactRational::new(rates[1].clone(), extent.clone())?,
        ];
        Ok(Some(Self {
            source: [
                Point::new_raw_xy(start.x, latitude.start()),
                Point::new_raw_xy(end.x, latitude.end()),
            ],
            frame,
            extent,
            rates: normalized,
        }))
    }

    /// Complete original angular phase for partitioning the actual source interval.
    pub(crate) const fn phase_extent(&self) -> &ExactDyadic {
        &self.extent
    }

    /// Sample a signed original-forward phase from an actual original endpoint.
    ///
    /// `from_end` chooses the endpoint; the phase sign never reverses the original
    /// tangent or curvature. Negative at the start continues before it; positive
    /// at the end continues beyond it. The caller owns local contact/focal/strip
    /// admission. `None` declines phases outside `[-pi/2, pi/2]` or beyond the
    /// native closed pole domain; no global pole folding or branch search occurs.
    ///
    /// Angular rates, exact native position and phase-normalized speed precede
    /// narrowing. Returned XY is geometry-only, even at zero or an original
    /// endpoint: responsible-corner fields remain the caller's separate authority.
    pub(crate) fn sample_continuation(
        &self,
        metric: &super::GeodesicMetric,
        from_end: bool,
        phase: &ExactDyadic,
    ) -> Result<Option<LiteralContinuationSample>> {
        if phase
            .clone()
            .abs()
            .cmp(&ExactDyadic::from_f64(std::f64::consts::FRAC_PI_2))
            .is_gt()
        {
            return Ok(None);
        }
        let [start, end] = self.source;
        let anchor = if from_end { end } else { start };
        let phase = ExactRational::from_dyadic(phase.clone());
        let native_units = [
            self.frame.longitude().radians_per_unit() * self.frame.longitude_orientation_sign(),
            self.frame.latitude_radians_per_unit() * self.frame.latitude_orientation_sign(),
        ];
        let coordinates = [
            ExactRational::from_f64(anchor.x).try_add(
                &phase
                    .try_product(&self.rates[0])?
                    .try_quotient(&ExactRational::from_f64(native_units[0]))?,
            )?,
            ExactRational::from_f64(anchor.y).try_add(
                &phase
                    .try_product(&self.rates[1])?
                    .try_quotient(&ExactRational::from_f64(native_units[1]))?,
            )?,
        ];
        let pole = ExactRational::from_f64(self.frame.pole().abs());
        if coordinates[1].try_cmp(&pole)?.is_gt()
            || coordinates[1]
                .try_cmp(&ExactRational::zero().try_subtract(&pole)?)?
                .is_lt()
        {
            return Ok(None);
        }
        let latitude =
            AffineLatitude::from_admitted(self.frame, self.source[0].y, self.source[1].y);
        let velocity = LiteralPathVelocity::from_rates(
            self.rates.clone(),
            latitude.sincos_at_native(&coordinates[1])?,
            &metric.geodesic,
        )?;
        let (scale, components, length) = velocity
            .normalized()?
            .expect("a nonconstant admitted affine carrier retains its physical velocity");
        let denominator_squared = velocity.denominator_squared.round()?;
        let speed_per_axis = scale.try_product(&ExactRational::from_f64(
            length / (denominator_squared * denominator_squared.sqrt()),
        ))?;
        let (point, longitude_residual) = if phase.is_zero() {
            (anchor, ExactRational::zero())
        } else {
            publish_continuation(self.frame, &coordinates)?
        };
        let tangent = velocity.published_tangent(
            components.map(|value| value / length),
            &latitude,
            &coordinates[1],
            point,
            &longitude_residual,
        )?;
        Ok(Some(LiteralContinuationSample {
            point,
            tangent,
            speed_per_axis,
            curvature_times_axis: velocity.curvature(&scale, components, length)?,
        }))
    }
}

/// Publish exact affine coordinates and retain the actual longitude gauge change.
///
/// Longitude residual is the signed intended-minus-published physical angle.
fn publish_continuation(
    frame: crate::geographic::GeographicFrame,
    [longitude, latitude]: &[ExactRational; 2],
) -> Result<(Point, ExactRational)> {
    use crate::geographic::retained_exact::sites::{
        round_native_longitude_with_work, split_rational_native_site_with_work,
    };

    let axis = frame.longitude();
    let point = Point::new_raw_xy(
        round_native_longitude_with_work(axis, longitude, &mut Unmetered)?,
        latitude.round()?,
    );
    let difference = longitude.try_subtract(&ExactRational::from_f64(point.x))?;
    let (difference, _) = split_rational_native_site_with_work(
        &difference,
        axis.period(),
        axis.half_period(),
        &mut Unmetered,
    )?;
    let longitude_residual = difference
        .into_owned()
        .try_product(&ExactRational::from_f64(
            axis.radians_per_unit() * frame.longitude_orientation_sign(),
        ))?;
    Ok((point, longitude_residual))
}

/// Absolute magnitude without narrowing a numerical ratio's exponent.
fn rational_magnitude(value: &ExactRational) -> Result<ExactRational> {
    let (numerator, denominator) = value.components();
    ExactRational::new(numerator.clone().abs(), denominator.clone())
}

/// Keep original angular extents and the measured surface axis until reduction.
///
/// The returned carrier is an exact product of a numerical integral and source
/// scales, not an exact arclength. The measuring surface supplies no coordinate
/// interpretation: that belongs to `path.frame()`.
pub(super) fn measure(path: PlanarGeographicPath<'_>, geodesic: &Geodesic) -> Result<ExactDyadic> {
    let [_, end] = path.source_records();
    measure_with_latitude(path, geodesic, end.y)
}

/// Arclength fraction at an issued original literal station. Keep the source
/// rates and scale the integral by the original parameter, so rounding the
/// interpolated endpoint does not replace the written longitude sweep.
pub(crate) fn literal_station_fraction(
    path: PlanarGeographicPath<'_>,
    geodesic: &Geodesic,
    parameter: &crate::geometry::ExactRational,
) -> Result<crate::geometry::ExactRational> {
    let [start, end] = path.source_records();
    if parameter.is_zero() || parameter.is_one() || start.y.to_bits() == end.y.to_bits() {
        return Ok(parameter.clone());
    }
    let [_, latitude] = path.source_coordinates_at(parameter, &mut Unmetered)?;
    let partial = measure_with_latitude(path, geodesic, latitude.round()?)?;
    let total = measure(path, geodesic)?;
    if total.is_zero() {
        return Ok(parameter.clone());
    }
    ExactRational::from_dyadic(partial)
        .try_product(parameter)?
        .try_quotient(&ExactRational::from_dyadic(total))
}

fn measure_with_latitude(
    path: PlanarGeographicPath<'_>,
    geodesic: &Geodesic,
    end_latitude: f64,
) -> Result<ExactDyadic> {
    let frame = path.frame();
    let [start, end] = path.source_records();
    let source_latitude = AffineLatitude::from_admitted(frame, start.y, end.y);
    let latitude = AffineLatitude::from_admitted(frame, start.y, end_latitude);
    let rates = || -> Result<[ExactDyadic; 2]> {
        Ok([
            ExactDyadic::from_f64(end.x)
                .try_subtract(ExactDyadic::from_f64(start.x))?
                .abs()
                .try_product(&ExactDyadic::from_f64(frame.longitude().radians_per_unit()))?,
            ExactDyadic::from_f64(source_latitude.end())
                .try_subtract(ExactDyadic::from_f64(source_latitude.start()))?
                .abs()
                .try_product(&ExactDyadic::from_f64(source_latitude.signed_unit().abs()))?,
        ])
    };
    let [longitude_rate, latitude_rate] = rates()?;
    let axis_ratio = 1.0 - geodesic.f;
    let longitude_hint = (end.x - start.x) * frame.longitude().radians_per_unit();
    // Keep the established fast integral for well-conditioned ellipsoids.
    if !(0.5..=2.0).contains(&axis_ratio) {
        return super::chart_edge::arclength::wide_unit_arclength(
            latitude,
            [longitude_rate, latitude_rate],
            longitude_hint,
            axis_ratio,
        )?
        .try_product(&ExactDyadic::from_f64(geodesic.a));
    }
    let had_longitude = !longitude_rate.is_zero();
    let had_latitude = !latitude_rate.is_zero();
    let Some((scale, [normalized_longitude, normalized_latitude])) =
        normalize_angular_rates(longitude_rate, latitude_rate, &mut Unmetered)?
    else {
        return Ok(ExactDyadic::zero());
    };
    if (had_longitude && normalized_longitude == 0.0)
        || (had_latitude && normalized_latitude == 0.0)
    {
        return super::chart_edge::arclength::wide_unit_arclength(
            latitude,
            rates()?,
            longitude_hint,
            axis_ratio,
        )?
        .try_product(&ExactDyadic::from_f64(geodesic.a));
    }
    let speed = |parameter| {
        let (sin_latitude, cos_latitude) = latitude.sincos::<false>(parameter);
        let (east, north) = chart_velocity(
            1.0,
            axis_ratio,
            sin_latitude,
            cos_latitude,
            normalized_longitude,
            normalized_latitude,
        );
        east.hypot(north)
    };
    let integral = if latitude.delta() == 0.0 {
        speed(0.0)
    } else if latitude.admits_gl4(longitude_hint, latitude.radians_rate(), axis_ratio) {
        super::path_integral::gauss4::<true>(0.0, 1.0, speed, &mut Unmetered)?
    } else {
        super::path_integral::integrate(0.0, 1.0, speed, &mut Unmetered)?
    };
    if !integral.is_finite() || integral == 0.0 {
        return super::chart_edge::arclength::wide_unit_arclength(
            latitude,
            rates()?,
            longitude_hint,
            axis_ratio,
        )?
        .try_product(&ExactDyadic::from_f64(geodesic.a));
    }
    scale
        .try_product(&ExactDyadic::from_f64(integral))?
        .try_product(&ExactDyadic::from_f64(geodesic.a))
}

/// Unit physical tangent at an original fraction of a literal geographic edge.
///
/// Original coordinate differences, including longitude turns and reversed
/// native axes, determine direction. Metric weighting precedes binary64
/// normalization so tiny or very large source spans retain their ratio.
/// `parameter` is admitted in `[0, 1]`; no rounded prefix or endpoint refit is used.
pub(super) fn tangent_at(
    path: PlanarGeographicPath<'_>,
    parameter: &ExactRational,
    geodesic: &Geodesic,
) -> Result<Option<[f64; 2]>> {
    Ok(LiteralPathVelocity::at(path, parameter, geodesic)?
        .normalized()?
        .map(|(_, components, length)| components.map(|value| value / length)))
}

/// Preserve an axis-aligned EN velocity's exact norm (including its unit direction).
fn en_length(east: f64, north: f64) -> f64 {
    if east == 0.0 {
        north.abs()
    } else if north == 0.0 {
        east.abs()
    } else {
        east.hypot(north)
    }
}

/// Conditioned physical velocity with its common positive axis/radius removed.
///
/// This operation-local owner serves both tangent-only and curvature callers;
/// tangent-only work does not evaluate unused curvature or normalize source
/// angular rates before metric coefficients can recover their scale.
struct LiteralPathVelocity {
    /// Original physical eastward longitude rate, including all retained turns.
    longitude_rate: ExactRational,
    /// Sine of the original physical latitude, retained before radian underflow.
    sine: ExactRational,
    /// Nonnegative latitude cosine, retaining an original fractional pole gap.
    cosine: ExactRational,
    /// Squared selected minor/major ratio beta².
    axis_ratio_squared: ExactRational,
    /// Inverse-normal denominator D=cos²(phi)+beta²sin²(phi) at this station.
    denominator_squared: ExactRational,
    /// East/north velocity times D^(3/2), divided by the physical semi-major axis.
    components: [ExactRational; 2],
}

impl LiteralPathVelocity {
    /// Evaluate admitted original rates and latitude without a rounded prefix.
    fn at(
        path: PlanarGeographicPath<'_>,
        parameter: &ExactRational,
        geodesic: &Geodesic,
    ) -> Result<Self> {
        let frame = path.frame();
        let [start, end] = path.source_records();
        let latitude = AffineLatitude::from_admitted(frame, start.y, end.y);
        let longitude_rate = ExactDyadic::from_f64(end.x)
            .try_subtract(ExactDyadic::from_f64(start.x))?
            .try_product(&ExactDyadic::from_f64(
                frame.longitude().radians_per_unit() * frame.longitude_orientation_sign(),
            ))?;
        let latitude_rate = ExactDyadic::from_f64(latitude.end())
            .try_subtract(ExactDyadic::from_f64(latitude.start()))?
            .try_product(&ExactDyadic::from_f64(latitude.signed_unit()))?;
        Self::from_rates(
            [
                ExactRational::from_dyadic(longitude_rate),
                ExactRational::from_dyadic(latitude_rate),
            ],
            latitude.sincos_exact(parameter)?,
            geodesic,
        )
    }

    /// Weight already oriented angular rates at the same conditioned station.
    fn from_rates(
        [longitude_rate, latitude_rate]: [ExactRational; 2],
        [sine, cosine]: [ExactRational; 2],
        geodesic: &Geodesic,
    ) -> Result<Self> {
        let axis_ratio_squared = ExactRational::from_f64(1.0 - geodesic.f).try_square()?;
        let denominator_squared = cosine
            .try_square()?
            .try_add(&axis_ratio_squared.try_product(&sine.try_square()?)?)?;
        // N*cos(phi)*lambda' and M*phi' share a/D^(3/2). Cancel it
        // before either component narrows, including at an exact pole.
        let components = [
            longitude_rate
                .try_product(&cosine)?
                .try_product(&denominator_squared)?,
            latitude_rate.try_product(&axis_ratio_squared)?,
        ];
        Ok(Self {
            longitude_rate,
            sine,
            cosine,
            axis_ratio_squared,
            denominator_squared,
            components,
        })
    }

    /// Wide maximum component, normalized EN components and their scalar norm.
    ///
    /// Only a physically constant path has no scale. Nonconstant pole endpoints
    /// retain their northward component, even when longitude motion vanishes.
    fn normalized(&self) -> Result<Option<(ExactRational, [f64; 2], f64)>> {
        let [east, north] = &self.components;
        let east_magnitude = rational_magnitude(east)?;
        let north_magnitude = rational_magnitude(north)?;
        let scale = if east_magnitude.try_cmp(&north_magnitude)?.is_ge() {
            east_magnitude
        } else {
            north_magnitude
        };
        if scale.is_zero() {
            return Ok(None);
        }
        let east = east.try_quotient(&scale)?.round()?;
        let north = north.try_quotient(&scale)?.round()?;
        Ok(Some((scale, [east, north], en_length(east, north))))
    }

    /// Project the intended physical tangent into the actual published EN gauge.
    ///
    /// In particular, native rounding can change longitude while the point is
    /// at a pole. Project before normalizing rather than treating that longitude
    /// spelling as the intended carrier's gauge.
    fn published_tangent(
        &self,
        [east, north]: [f64; 2],
        latitude: &AffineLatitude,
        native_latitude: &ExactRational,
        point: Point,
        longitude_residual: &ExactRational,
    ) -> Result<[f64; 2]> {
        let published_latitude = ExactRational::from_f64(point.y);
        if longitude_residual.is_zero() && native_latitude.try_cmp(&published_latitude)?.is_eq() {
            return Ok([east, north]);
        }
        let [published_sine, published_cosine] = latitude.sincos_at_native(&published_latitude)?;
        let (sine_delta, cosine_delta) = longitude_residual.round()?.sin_cos();
        let sine = self.sine.round()?;
        let cosine = self.cosine.round()?;
        let published_sine = published_sine.round()?;
        let published_cosine = published_cosine.round()?;
        // Each basis is the physical geodetic EN frame; latitude publication
        // contributes its normal-plane projection, longitude contributes rotation.
        let projected_east = east * cosine_delta - north * sine * sine_delta;
        let projected_north = east * published_sine * sine_delta
            + north * (sine * published_sine * cosine_delta + cosine * published_cosine);
        let length = en_length(projected_east, projected_north);
        Ok([projected_east / length, projected_north / length])
    }

    /// Signed unit-axis curvature using this station's already normalized velocity.
    fn curvature(
        &self,
        scale: &ExactRational,
        [east, north]: [f64; 2],
        length: f64,
    ) -> Result<ExactRational> {
        // On the unit-axis spheroid, Q=cos(phi)/sqrt(D), M=beta²/D^(3/2).
        // EN tangential acceleration is
        // (-2*M*sin(phi)*phi'*lambda', M'*phi'²+Q*sin(phi)*lambda'²).
        // Its oriented determinant with velocity, divided by speed³, is curvature.
        // Cancel the common D^(-3/2) factor before normalization. lambda'/scale,
        // rather than east/cos(phi), retains the regular pole endpoint limit.
        let axis_squared = self.axis_ratio_squared.round()?;
        let denominator_squared = self.denominator_squared.round()?;
        let cosine_ratio = self
            .cosine
            .try_square()?
            .try_quotient(&self.axis_ratio_squared)?
            .round()?;
        let north_factor = 2.0 + 3.0 * (1.0 - axis_squared) * cosine_ratio;
        // The positive bracket and D^(3/2) stay finite for admitted sphere/oblate
        // surfaces. Only the original rate/scale and sine need a wide exponent.
        let factor = (east * east + north_factor * north * north)
            * denominator_squared
            * denominator_squared.sqrt()
            / (length * length * length);
        self.longitude_rate
            .try_quotient(scale)?
            .try_product(&self.sine)?
            .try_product(&ExactRational::from_f64(factor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;

    /// Unit-axis geocentric positions for independent finite-difference oracles.
    fn embedded_position(longitude: f64, latitude: f64, flattening: f64) -> [f64; 3] {
        let (sine, cosine) = latitude.sin_cos();
        let (sin_longitude, cos_longitude) = longitude.sin_cos();
        let beta_squared = (1.0 - flattening).powi(2);
        let radius = (1.0 - (1.0 - beta_squared) * sine * sine).sqrt().recip();
        [
            radius * cosine * cos_longitude,
            radius * cosine * sin_longitude,
            beta_squared * radius * sine,
        ]
    }

    #[test]
    fn continuation_uses_endpoint_phases_independent_of_original_extent_and_axis() {
        let frame = GeographicFrame::crs84();
        for extent in [f64::from_bits(1), 1e-322, 10.0] {
            let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(extent, 0.0)];
            let curve =
                LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &source))
                    .unwrap()
                    .unwrap();
            for axis in [f64::from_bits(1), 1.0, 1e308] {
                for flattening in [0.0, 0.5] {
                    let metric = crate::crs::GeodesicMetric::from_retained(
                        "OGC:CRS84",
                        frame,
                        axis,
                        flattening,
                        None,
                    )
                    .unwrap();
                    for from_end in [false, true] {
                        for phase in [-0.5_f64, 0.5] {
                            let sample = curve
                                .sample_continuation(
                                    &metric,
                                    from_end,
                                    &ExactDyadic::from_f64(phase),
                                )
                                .unwrap()
                                .unwrap();
                            let origin = if from_end { extent } else { 0.0 };
                            approx::assert_abs_diff_eq!(
                                sample.point.x,
                                origin + phase.to_degrees(),
                                epsilon = 1e-12
                            );
                            assert_eq!(sample.point.y, 0.0);
                            assert_eq!(sample.tangent, [1.0, 0.0]);
                            approx::assert_relative_eq!(
                                sample.speed_per_axis.round().unwrap(),
                                1.0,
                                max_relative = 1e-14
                            );
                            assert!(sample.curvature_times_axis.is_zero());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn continuation_retains_subnormal_phase_and_original_endpoint_publication() {
        let frame = GeographicFrame::crs84();
        let tiny = f64::from_bits(1);
        let source = [
            Point::new_raw_axes(
                0.0,
                0.0,
                crate::geometry::ZOrdinate(Some(7.0)),
                crate::geometry::MOrdinate(Some(11.0)),
            ),
            Point::new_raw_axes(
                tiny,
                0.0,
                crate::geometry::ZOrdinate(Some(13.0)),
                crate::geometry::MOrdinate(Some(19.0)),
            ),
        ];
        let curve =
            LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &source))
                .unwrap()
                .unwrap();
        let half = curve
            .phase_extent()
            .try_product(&ExactDyadic::from_f64(0.5))
            .unwrap();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1e308, 0.5, None)
                .unwrap();
        for from_end in [false, true] {
            let phase = if from_end {
                half.clone().neg()
            } else {
                half.clone()
            };
            let sample = curve
                .sample_continuation(&metric, from_end, &phase)
                .unwrap()
                .unwrap();
            assert_eq!(sample.point.x, 0.0);
            assert_eq!(sample.tangent, [1.0, 0.0]);
            assert!(
                sample
                    .speed_per_axis
                    .try_cmp(&ExactRational::zero())
                    .unwrap()
                    .is_gt()
            );
            let zero = curve
                .sample_continuation(&metric, from_end, &ExactDyadic::zero())
                .unwrap()
                .unwrap();
            assert_eq!(zero.point.x, if from_end { tiny } else { 0.0 });
            assert!(zero.point.z().is_none());
            assert!(zero.point.m().is_none());
            assert!(sample.point.z().is_none());
            assert!(sample.point.m().is_none());
            let complete_phase = if from_end {
                curve.phase_extent().clone().neg()
            } else {
                curve.phase_extent().clone()
            };
            let opposite = curve
                .sample_continuation(&metric, from_end, &complete_phase)
                .unwrap()
                .unwrap();
            assert_eq!(opposite.point.x, if from_end { 0.0 } else { tiny });
            assert!(opposite.point.z().is_none());
            assert!(opposite.point.m().is_none());
        }
    }

    #[test]
    fn continuation_speed_and_curvature_match_independent_phase_derivatives() {
        let unit = crate::geographic::AngularFactor::try_new("rad", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let source = [Point::new_raw_xy(0.2, 0.1), Point::new_raw_xy(1.9, 0.5)];
        let curve =
            LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &source))
                .unwrap()
                .unwrap();
        let step = 2.0_f64.powi(-12);
        for flattening in [0.0, 0.5] {
            let metric = crate::crs::GeodesicMetric::from_retained(
                "OGC:CRS84",
                frame,
                7.0,
                flattening,
                None,
            )
            .unwrap();
            for from_end in [false, true] {
                for phase in [-0.3, 0.3] {
                    let sample = curve
                        .sample_continuation(&metric, from_end, &ExactDyadic::from_f64(phase))
                        .unwrap()
                        .unwrap();
                    let anchor = if from_end { source[1] } else { source[0] };
                    // The original maximum angular rate is 1.7. Thus the
                    // continuation phase rates are lambda'=1, phi'=0.4/1.7,
                    // rather than the original-fraction rates (1.7,0.4).
                    let position = |phase: f64| {
                        embedded_position(
                            anchor.x + phase,
                            anchor.y + phase * (0.4 / 1.7),
                            flattening,
                        )
                    };
                    let before = position(phase - step);
                    let station = position(phase);
                    let after = position(phase + step);
                    let velocity: [f64; 3] =
                        std::array::from_fn(|axis| (after[axis] - before[axis]) / (2.0 * step));
                    let acceleration: [f64; 3] = std::array::from_fn(|axis| {
                        (after[axis] - 2.0 * station[axis] + before[axis]) / (step * step)
                    });
                    let cross = [
                        velocity[1] * acceleration[2] - velocity[2] * acceleration[1],
                        velocity[2] * acceleration[0] - velocity[0] * acceleration[2],
                        velocity[0] * acceleration[1] - velocity[1] * acceleration[0],
                    ];
                    let longitude = anchor.x + phase;
                    let latitude = anchor.y + phase * (0.4 / 1.7);
                    let normal = [
                        latitude.cos() * longitude.cos(),
                        latitude.cos() * longitude.sin(),
                        latitude.sin(),
                    ];
                    let speed = velocity[0].hypot(velocity[1]).hypot(velocity[2]);
                    let curvature = normal
                        .iter()
                        .zip(cross)
                        .map(|(component, cross)| component * cross)
                        .sum::<f64>()
                        / speed.powi(3);
                    // Centered differences at a regular order-one station:
                    // O(h²) truncation and O(epsilon/h²) acceleration rounding.
                    let tolerance = 64.0 * step * step + 256.0 * f64::EPSILON / (step * step);
                    approx::assert_abs_diff_eq!(
                        sample.speed_per_axis.round().unwrap(),
                        speed,
                        epsilon = tolerance
                    );
                    approx::assert_abs_diff_eq!(
                        sample.curvature_times_axis.round().unwrap(),
                        curvature,
                        epsilon = tolerance
                    );
                }
            }
        }
    }

    #[test]
    fn continuation_reversal_preserves_positions_and_reverses_forward_geometry() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(10.0, 20.0), Point::new_raw_xy(40.0, 35.0)];
        let reverse = [source[1], source[0]];
        let forward =
            LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &source))
                .unwrap()
                .unwrap();
        let reversed =
            LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &reverse))
                .unwrap()
                .unwrap();
        for flattening in [0.0, 0.5] {
            let metric = crate::crs::GeodesicMetric::from_retained(
                "OGC:CRS84",
                frame,
                1e308,
                flattening,
                None,
            )
            .unwrap();
            for from_end in [false, true] {
                for phase in [-0.75, 0.75] {
                    let phase = ExactDyadic::from_f64(phase);
                    let first = forward
                        .sample_continuation(&metric, from_end, &phase)
                        .unwrap()
                        .unwrap();
                    let last = reversed
                        .sample_continuation(&metric, !from_end, &phase.neg())
                        .unwrap()
                        .unwrap();
                    assert_eq!(first.point.x, last.point.x);
                    assert_eq!(first.point.y, last.point.y);
                    for (first, last) in first.tangent.into_iter().zip(last.tangent) {
                        approx::assert_relative_eq!(first, -last, max_relative = 1e-13);
                    }
                    approx::assert_relative_eq!(
                        first.speed_per_axis.round().unwrap(),
                        last.speed_per_axis.round().unwrap(),
                        max_relative = 1e-13
                    );
                    approx::assert_relative_eq!(
                        first.curvature_times_axis.round().unwrap(),
                        -last.curvature_times_axis.round().unwrap(),
                        max_relative = 1e-13
                    );
                }
            }
        }
    }

    #[test]
    fn continuation_chart_retains_actual_endpoint_gauges_and_selected_travel() {
        let frame = GeographicFrame::crs84();
        let source = [
            Point::new_raw_xy(170.0, 30.0),
            Point::new_raw_xy(-170.0, 30.0),
        ];
        let path = PlanarGeographicPath::from_admitted(frame, &source);
        let edge = super::super::ChartEdge::new(source[0], source[1], frame).unwrap();
        let literal = LiteralContinuationCurve::new(path).unwrap().unwrap();
        let chart = LiteralContinuationCurve::from_chart(path, edge.retained_displacement())
            .unwrap()
            .unwrap();
        assert!(literal.phase_extent().cmp(chart.phase_extent()).is_gt());
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        for (curve, direction) in [(&literal, -1.0), (&chart, 1.0)] {
            for from_end in [false, true] {
                let origin = if from_end { source[1] } else { source[0] };
                let zero = curve
                    .sample_continuation(&metric, from_end, &ExactDyadic::zero())
                    .unwrap()
                    .unwrap();
                assert_eq!(zero.point.x, origin.x);
                let sample = curve
                    .sample_continuation(&metric, from_end, &ExactDyadic::from_f64(0.1))
                    .unwrap()
                    .unwrap();
                let expected = frame
                    .longitude()
                    .canonicalize(origin.x + direction * 0.1_f64.to_degrees())
                    .unwrap()
                    .get();
                approx::assert_abs_diff_eq!(sample.point.x, expected, epsilon = 1e-12);
                approx::assert_relative_eq!(
                    sample.speed_per_axis.round().unwrap(),
                    30.0_f64.to_radians().cos(),
                    max_relative = 1e-13
                );
                approx::assert_relative_eq!(
                    sample.curvature_times_axis.round().unwrap(),
                    direction / 3.0_f64.sqrt(),
                    max_relative = 1e-13
                );
            }
        }
    }

    #[test]
    fn continuation_retains_overrange_original_extent_before_local_sampling() {
        let longitude_unit = 1e16;
        let frame = GeographicFrame::try_new(
            crate::geographic::AngularFactor::try_new("longitude", longitude_unit).unwrap(),
            crate::geographic::AngularFactor::try_new("latitude", std::f64::consts::PI / 180.0)
                .unwrap(),
            0.0,
        )
        .unwrap();
        let source = [
            Point::new_raw_xy(-1e308, 0.0),
            Point::new_raw_xy(1e308, 0.0),
        ];
        let curve =
            LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &source))
                .unwrap()
                .unwrap();
        assert!(
            curve
                .phase_extent()
                .cmp(&ExactDyadic::from_f64(f64::MAX))
                .is_gt()
        );
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1e308, 0.5, None)
                .unwrap();
        for from_end in [false, true] {
            let origin = if from_end { source[1] } else { source[0] };
            let sample = curve
                .sample_continuation(&metric, from_end, &ExactDyadic::from_f64(0.25))
                .unwrap()
                .unwrap();
            let axis = frame.longitude();
            let start = axis.canonicalize(origin.x).unwrap().get();
            let step = axis.chart_connection(start, sample.point.x).unwrap();
            approx::assert_relative_eq!(
                step.retained().delta_native(axis) * longitude_unit,
                0.25,
                max_relative = 1e-13
            );
            approx::assert_relative_eq!(
                sample.speed_per_axis.round().unwrap(),
                1.0,
                max_relative = 1e-13
            );
            assert_eq!(sample.tangent, [1.0, 0.0]);
        }
    }

    #[test]
    fn continuation_preserves_reversed_non_degree_poles_and_local_domain() {
        let unit = crate::geographic::AngularFactor::try_new("grad", std::f64::consts::PI / 200.0)
            .unwrap();
        let frame = GeographicFrame::try_new_with_orientation(
            unit,
            unit,
            0.0,
            crate::geographic::GeographicAxisOrientation::from_axis_directions(false, false),
        )
        .unwrap();
        let source = [
            Point::new_raw_xy(0.0, -90.0),
            Point::new_raw_xy(1.0, -100.0),
        ];
        let curve =
            LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &source))
                .unwrap()
                .unwrap();
        for flattening in [0.0, 0.5] {
            let metric = crate::crs::GeodesicMetric::from_retained(
                "OGC:CRS84",
                frame,
                1.0,
                flattening,
                None,
            )
            .unwrap();
            let pole = curve
                .sample_continuation(&metric, true, &ExactDyadic::zero())
                .unwrap()
                .unwrap();
            assert_eq!(pole.point.x, 1.0);
            assert_eq!(pole.point.y, -100.0);
            assert_eq!(pole.tangent, [0.0, 1.0]);
            approx::assert_relative_eq!(
                pole.speed_per_axis.round().unwrap(),
                1.0 / (1.0 - flattening),
                max_relative = 1e-13
            );
            approx::assert_relative_eq!(
                pole.curvature_times_axis.round().unwrap(),
                -0.2 * (1.0 - flattening),
                max_relative = 1e-13
            );
            for phase in [0.01, f64::from_bits(1)] {
                assert!(
                    curve
                        .sample_continuation(&metric, true, &ExactDyadic::from_f64(phase))
                        .unwrap()
                        .is_none()
                );
            }
            assert!(
                curve
                    .sample_continuation(&metric, false, &ExactDyadic::from_f64(-2.0))
                    .unwrap()
                    .is_none()
            );
            assert!(
                curve
                    .sample_continuation(&metric, true, &ExactDyadic::from_f64(-0.1))
                    .unwrap()
                    .is_some()
            );
        }
        for source in [[source[1]; 2], [source[1], Point::new_raw_xy(2.0, -100.0)]] {
            assert!(
                LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &source))
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn continuation_projects_a_rounded_pole_sample_into_its_actual_gauge() {
        let frame = GeographicFrame::crs84();
        let source = [
            Point::new_raw_xy(-1e308, 80.0),
            Point::new_raw_xy(1.0, 90.0),
        ];
        let curve =
            LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &source))
                .unwrap()
                .unwrap();
        for flattening in [0.0, 0.5] {
            let metric = crate::crs::GeodesicMetric::from_retained(
                "OGC:CRS84",
                frame,
                1e308,
                flattening,
                None,
            )
            .unwrap();
            let step = 1e-20;
            let sample = curve
                .sample_continuation(&metric, true, &ExactDyadic::from_f64(-step))
                .unwrap()
                .unwrap();
            assert_eq!(sample.point.x, 1.0);
            assert_eq!(sample.point.y, 90.0);
            // Below the pole the source's own EN tangent has E/N=step.
            // Its intended longitude is endpoint-step, while both XY coordinates
            // round to that endpoint. Projection into the published pole gauge
            // adds another step, giving E/N=2*step to relative O(step²).
            approx::assert_relative_eq!(
                sample.tangent[0],
                2.0 * step,
                epsilon = 0.0,
                max_relative = 1e-13
            );
            approx::assert_relative_eq!(sample.tangent[1], 1.0, max_relative = 1e-13);
        }
    }

    #[test]
    fn continuation_retains_nonzero_phase_speed_below_binary64_range() {
        let longitude_unit = 1e16;
        let frame = GeographicFrame::try_new(
            crate::geographic::AngularFactor::try_new("longitude", longitude_unit).unwrap(),
            crate::geographic::AngularFactor::try_new("latitude", std::f64::consts::PI / 180.0)
                .unwrap(),
            0.0,
        )
        .unwrap();
        let source = [
            Point::new_raw_xy(-1e308, frame.pole().next_down()),
            Point::new_raw_xy(1.0, frame.pole()),
        ];
        let curve =
            LiteralContinuationCurve::new(PlanarGeographicPath::from_admitted(frame, &source))
                .unwrap()
                .unwrap();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1e308, 0.0, None)
                .unwrap();
        let sample = curve
            .sample_continuation(&metric, true, &ExactDyadic::from_f64(-0.5))
            .unwrap()
            .unwrap();
        assert_eq!(sample.point.y, frame.pole());
        assert!(!sample.speed_per_axis.is_zero());
        assert_eq!(sample.speed_per_axis.round().unwrap(), 0.0);
        let latitude_rate = (source[1].y - source[0].y) * frame.latitude_radians_per_unit();
        // p*1e308 = latitude_rate/longitude_unit. At phase -.5 near the pole,
        // E/N=.5 and therefore speed/a = p*sqrt(1+.5²), before physical scaling.
        let expected = (latitude_rate / longitude_unit) * 1.25_f64.sqrt();
        approx::assert_relative_eq!(
            sample
                .speed_per_axis
                .try_product(&ExactRational::from_f64(1e308))
                .unwrap()
                .round()
                .unwrap(),
            expected,
            max_relative = 1e-13
        );
        approx::assert_relative_eq!(
            sample.tangent[0],
            0.5 / 1.25_f64.sqrt(),
            max_relative = 1e-13
        );
        approx::assert_relative_eq!(
            sample.tangent[1],
            1.0 / 1.25_f64.sqrt(),
            max_relative = 1e-13
        );
    }

    #[test]
    fn tangent_at_uses_the_original_parameter_and_ignores_surface_axis_scale() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 60.0)];
        let parameter = ExactRational::from_f64(0.5);
        let east = 30.0_f64.to_radians().cos();
        let length = east.hypot(60.0);
        for axis in [f64::from_bits(1), 1.0, 1e308] {
            let actual = tangent_at(
                PlanarGeographicPath::from_admitted(frame, &source),
                &parameter,
                &Geodesic::new(axis, 0.0),
            )
            .unwrap()
            .unwrap();
            approx::assert_relative_eq!(actual[0], east / length, max_relative = 1e-13);
            approx::assert_relative_eq!(actual[1], 60.0 / length, max_relative = 1e-13);
        }
    }

    #[test]
    fn tangent_at_retains_a_pole_gap_below_binary64_latitude_range() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 80.0), Point::new_raw_xy(1e308, 90.0)];
        let parameter = ExactRational::from_dyadic(
            ExactDyadic::one()
                .try_subtract(ExactDyadic::from_f64(f64::from_bits(1)))
                .unwrap(),
        );
        let [east, north] = tangent_at(
            PlanarGeographicPath::from_admitted(frame, &source),
            &parameter,
            &Geodesic::new(1.0, 0.0),
        )
        .unwrap()
        .unwrap();
        let expected_east = (f64::from_bits(1) * 1e308).to_radians();
        assert!(east > 0.0);
        approx::assert_relative_eq!(east, expected_east, epsilon = 0.0, max_relative = 1e-13);
        approx::assert_relative_eq!(north, 1.0, max_relative = 1e-13);
    }

    #[test]
    fn tangent_at_weights_the_metric_before_narrowing_rate_ratios() {
        let longitude_unit = 1e16;
        let frame = GeographicFrame::try_new(
            crate::geographic::AngularFactor::try_new("longitude", longitude_unit).unwrap(),
            crate::geographic::AngularFactor::try_new("latitude", std::f64::consts::PI / 180.0)
                .unwrap(),
            0.0,
        )
        .unwrap();
        let source = [
            Point::new_raw_xy(0.0, frame.pole().next_down()),
            Point::new_raw_xy(1e308, frame.pole()),
        ];
        let parameter = ExactRational::from_dyadic(
            ExactDyadic::one()
                .try_subtract(ExactDyadic::from_f64(f64::from_bits(1)))
                .unwrap(),
        );
        let [east, north] = tangent_at(
            PlanarGeographicPath::from_admitted(frame, &source),
            &parameter,
            &Geodesic::new(1.0, 1.0 - 2.0_f64.powi(-52)),
        )
        .unwrap()
        .unwrap();
        // Here cos(phi) = phi' * minsub to binary64 relative accuracy and
        // denominator² = (1-f)², so east/north = lambda' * minsub.
        let ratio = (1e308 * f64::from_bits(1)) * longitude_unit;
        let length = ratio.hypot(1.0);
        approx::assert_relative_eq!(east, ratio / length, max_relative = 1e-13);
        approx::assert_relative_eq!(north, 1.0 / length, max_relative = 1e-13);
        assert!(north > 0.1);
    }

    #[test]
    fn end_tangent_follows_literal_longitude_and_preserves_tiny_rate_ratios() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1.0, 0.0);
        let literal = [
            Point::new_raw_xy(170.0, 0.0),
            Point::new_raw_xy(-170.0, 0.0),
        ];
        let tangent = tangent_at(
            PlanarGeographicPath::from_admitted(frame, &literal),
            &ExactRational::one(),
            &sphere,
        )
        .unwrap()
        .unwrap();
        assert_eq!(tangent, [-1.0, 0.0]);

        let tiny = f64::from_bits(1);
        let diagonal = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(tiny, tiny)];
        let [east, north] = tangent_at(
            PlanarGeographicPath::from_admitted(frame, &diagonal),
            &ExactRational::one(),
            &sphere,
        )
        .unwrap()
        .unwrap();
        approx::assert_relative_eq!(east, std::f64::consts::FRAC_1_SQRT_2, max_relative = 1e-14);
        approx::assert_relative_eq!(north, std::f64::consts::FRAC_1_SQRT_2, max_relative = 1e-14);

        let pole = [Point::new_raw_xy(0.0, 90.0), Point::new_raw_xy(90.0, 90.0)];
        assert!(
            tangent_at(
                PlanarGeographicPath::from_admitted(frame, &pole),
                &ExactRational::one(),
                &sphere
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn end_tangent_respects_reversed_native_axes() {
        let unit = crate::geographic::AngularFactor::try_new("grad", std::f64::consts::PI / 200.0)
            .unwrap();
        let frame = GeographicFrame::try_new_with_orientation(
            unit,
            unit,
            0.0,
            crate::geographic::GeographicAxisOrientation::from_axis_directions(false, false),
        )
        .unwrap();
        let sphere = Geodesic::new(1.0, 0.0);
        let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 1.0)];
        let [east, north] = tangent_at(
            PlanarGeographicPath::from_admitted(frame, &source),
            &ExactRational::one(),
            &sphere,
        )
        .unwrap()
        .unwrap();
        assert!(east < 0.0);
        assert!(north < 0.0);
    }

    #[test]
    fn end_tangent_uses_the_selected_surface_flattening() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 50.0), Point::new_raw_xy(20.0, 60.0)];
        let path = PlanarGeographicPath::from_admitted(frame, &source);
        let [sphere_east, _] = tangent_at(path, &ExactRational::one(), &Geodesic::new(1.0, 0.0))
            .unwrap()
            .unwrap();
        let [ellipsoid_east, _] =
            tangent_at(path, &ExactRational::one(), &Geodesic::new(1.0, 0.01))
                .unwrap()
                .unwrap();
        assert!((sphere_east - ellipsoid_east).abs() > 1e-4);
    }
}
