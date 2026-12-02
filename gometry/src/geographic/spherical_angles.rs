//! Angular meaning shared by original spherical carriers and native ray publication.
//!
//! Conventional units have exact native quarter turns. Other units multiply the
//! stored coordinate by their held factor; a rounded native period is not an
//! angular identity. Admitted latitude poles remain exact in either convention.

use super::angular_eval::{direction_angle, reduced_sin_cos, small_radian_sin_cos};
use super::{AngularFactor, GeographicError, GeographicFrame, Latitude, SeamIdentity};
use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{ExactDyadic, ExactRational, GeometryErrorKind, Point, round_ratio};
use crate::work::{Unmetered, Work};

pub(crate) mod predicates;

/// Original physical angle `quarter_turns * (mathematical pi/2) + radians`.
///
/// Both components are exact source expressions. They are refinement inputs,
/// not a rounded angle or a trigonometric/displacement certificate.
#[derive(Clone)]
pub(crate) struct OriginalSphericalAngle {
    quarter_turns: ExactRational,
    radians: ExactRational,
}

impl OriginalSphericalAngle {
    /// Reduce an issued original angle without discarding its held-factor residual.
    ///
    /// `None` means the available pi bracket did not select a unique minor lift.
    pub(crate) fn reduced(&self) -> Result<Option<ReducedSphericalAngle>> {
        let context = SourceAngles::new()?;
        let Some(expression) = self.minor_lift(&context)? else {
            return Ok(None);
        };
        let radians = context.bounds(&expression)?;
        Ok(Some(ReducedSphericalAngle { radians }))
    }
    /// Exact correlated terms, in quarter turns and radians respectively.
    pub(crate) const fn components(&self) -> (&ExactRational, &ExactRational) {
        (&self.quarter_turns, &self.radians)
    }

    /// Reverse the physical axis without changing either angular unit.
    fn oriented(self, positive: bool) -> Self {
        if positive {
            self
        } else {
            Self {
                quarter_turns: self.quarter_turns.neg(),
                radians: self.radians.neg(),
            }
        }
    }

    /// Subtract before narrowing, retaining shared pole and frame cancellations.
    pub(crate) fn try_subtract(&self, other: &Self) -> Result<Self> {
        self.try_subtract_with_work(other, &mut Unmetered)
    }

    /// Account for exact arithmetic in both retained angular terms.
    pub(crate) fn try_subtract_with_work(
        &self,
        other: &Self,
        work: &mut impl Work,
    ) -> Result<Self> {
        Ok(Self {
            quarter_turns: self
                .quarter_turns
                .try_subtract_with_work(&other.quarter_turns, work)?,
            radians: self.radians.try_subtract_with_work(&other.radians, work)?,
        })
    }

    /// Add correlated source terms without narrowing their common frame.
    pub(crate) fn try_add(&self, other: &Self) -> Result<Self> {
        self.try_add_with_work(other, &mut Unmetered)
    }

    /// Account for exact arithmetic in both retained angular terms.
    pub(crate) fn try_add_with_work(&self, other: &Self, work: &mut impl Work) -> Result<Self> {
        Ok(Self {
            quarter_turns: self
                .quarter_turns
                .try_add_with_work(&other.quarter_turns, work)?,
            radians: self.radians.try_add_with_work(&other.radians, work)?,
        })
    }

    pub(crate) const fn from_radians(radians: ExactRational) -> Self {
        Self {
            quarter_turns: ExactRational::zero(),
            radians,
        }
    }

    /// A mathematical rational quarter-turn multiple, without radian rounding.
    pub(crate) const fn from_quarters(quarter_turns: ExactRational) -> Self {
        Self {
            quarter_turns,
            radians: ExactRational::zero(),
        }
    }

    pub(super) const fn is_zero(&self) -> bool {
        self.quarter_turns.is_zero() && self.radians.is_zero()
    }

    /// Exact rational inverse only when both retained angular terms agree.
    pub(super) fn rational_ratio(&self, denominator: &Self) -> Result<Option<ExactRational>> {
        let ratio = if !denominator.quarter_turns.is_zero() {
            self.quarter_turns
                .try_quotient(&denominator.quarter_turns)?
        } else if !denominator.radians.is_zero() {
            self.radians.try_quotient(&denominator.radians)?
        } else {
            return Ok(None);
        };
        Ok(denominator
            .try_scale(&ratio)?
            .try_subtract(self)?
            .is_zero()
            .then_some(ratio))
    }

    /// Scale both correlated terms, without assigning a source/field parameter.
    pub(crate) fn try_scale(&self, scale: &ExactRational) -> Result<Self> {
        self.try_scale_with_work(scale, &mut Unmetered)
    }

    pub(crate) fn try_scale_with_work(
        &self,
        scale: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Self> {
        Ok(Self {
            quarter_turns: self.quarter_turns.try_product_with_work(scale, work)?,
            radians: self.radians.try_product_with_work(scale, work)?,
        })
    }

    /// Copy both exact terms on the same account as the consuming operation.
    pub(crate) fn try_clone_with_work(&self, work: &mut impl Work) -> Result<Self> {
        Ok(Self {
            quarter_turns: self.quarter_turns.try_clone_with_work(work)?,
            radians: self.radians.try_clone_with_work(work)?,
        })
    }

    /// Numerical native inverse retaining exact conventional quarter offsets.
    pub(super) fn native_coordinate(&self, unit: AngularFactor) -> Result<ExactRational> {
        if let Some(period) = unit.recognized_period() {
            self.quarter_turns
                .try_product(&ExactRational::from_f64(period * 0.25))?
                .try_add(
                    &self.radians.try_quotient(&ExactRational::from_f64(
                        unit.effective_radians_per_unit(),
                    ))?,
                )
        } else {
            SourceAngles::new()?
                .evaluate(self)?
                .try_quotient(&ExactRational::from_f64(unit.radians_per_unit()))
        }
    }

    fn native(unit: AngularFactor, value: f64) -> Result<Self> {
        Self::native_exact(unit, &ExactRational::from_f64(value))
    }

    pub(super) fn native_exact(unit: AngularFactor, value: &ExactRational) -> Result<Self> {
        Self::native_exact_with_work(unit, value, &mut Unmetered)
    }

    pub(crate) fn native_exact_with_work(
        unit: AngularFactor,
        value: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Self> {
        if let Some(period) = unit.recognized_period() {
            Ok(Self {
                quarter_turns: value
                    .try_quotient_with_work(&ExactRational::from_f64(period * 0.25), work)?,
                radians: ExactRational::zero(),
            })
        } else {
            Ok(Self {
                quarter_turns: ExactRational::zero(),
                radians: value.try_product_with_work(
                    &ExactRational::from_f64(unit.radians_per_unit()),
                    work,
                )?,
            })
        }
    }

    /// Native-sign latitude before scalar publication; only exact native poles anchor.
    pub(crate) fn latitude_native(frame: GeographicFrame, value: &ExactRational) -> Result<Self> {
        Self::latitude_native_with_work(frame, value, &mut Unmetered)
    }

    fn latitude_native_with_work(
        frame: GeographicFrame,
        value: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Self> {
        for sign in [-1.0, 1.0] {
            if *value == ExactRational::from_f64(sign * frame.pole()) {
                return Ok(Self::from_quarters(ExactRational::from_f64(sign)));
            }
        }
        Self::native_exact_with_work(frame.latitude_unit(), value, work)
    }

    fn shift_quarters(&self, quarters: &ExactRational) -> Result<Self> {
        self.shift_quarters_with_work(quarters, &mut Unmetered)
    }

    fn shift_quarters_with_work(
        &self,
        quarters: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Self> {
        Ok(Self {
            quarter_turns: self.quarter_turns.try_add_with_work(quarters, work)?,
            radians: self.radians.try_clone_with_work(work)?,
        })
    }

    /// Select the same physical endpoint's minor longitude lift.
    pub(super) fn minor_lift(&self, context: &SourceAngles) -> Result<Option<Self>> {
        self.minor_lift_with_work(context, &mut Unmetered)
    }

    pub(super) fn minor_lift_with_work(
        &self,
        context: &SourceAngles,
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        if self.radians.is_zero() {
            let (numerator, denominator) = self.quarter_turns.components();
            let turns = numerator.nearest_integer_quotient_ties_to_zero_with_work(
                &denominator.try_product_with_work(&ExactDyadic::from_i64(4), work)?,
                work,
            )?;
            return self
                .shift_quarters_with_work(
                    &ExactRational::from_dyadic(
                        turns.try_product_with_work(&ExactDyadic::from_i64(-4), work)?,
                    ),
                    work,
                )
                .map(Some);
        }
        let exponent =
            rational_exponent(&self.quarter_turns)?.max(rational_exponent(&self.radians)?);
        if let Some(prepared) = context.prepare_with_work(exponent, work)? {
            return self.minor_lift_with_work(&prepared, work);
        }
        let approximate = context.evaluate_enclosed_with_work(self, work)?.0;
        let (numerator, denominator) = approximate.components();
        let full = context
            .quarter
            .try_product_with_work(&ExactDyadic::from_i64(4), work)?;
        let turns = numerator.nearest_integer_quotient_ties_to_zero_with_work(
            &denominator.try_product_with_work(&full, work)?,
            work,
        )?;
        let shift = ExactRational::from_dyadic(
            turns.try_product_with_work(&ExactDyadic::from_i64(-4), work)?,
        );
        let mut reduced = self.shift_quarters_with_work(&shift, work)?;
        // A true angle arbitrarily close to the cut can lie on the other side
        // of the numerical quarter. Repair that adjacent lift using source signs.
        if context.sign_with_work(
            &reduced.shift_quarters_with_work(&ExactRational::from_f64(2.0), work)?,
            work,
        )? == ExactSign::Negative
        {
            reduced = reduced.shift_quarters_with_work(&ExactRational::from_f64(4.0), work)?;
        } else if context.sign_with_work(
            &reduced.shift_quarters_with_work(&ExactRational::from_f64(-2.0), work)?,
            work,
        )? == ExactSign::Positive
        {
            reduced = reduced.shift_quarters_with_work(&ExactRational::from_f64(-4.0), work)?;
        }
        let lower = reduced.shift_quarters_with_work(&ExactRational::from_f64(2.0), work)?;
        let upper = reduced.shift_quarters_with_work(&ExactRational::from_f64(-2.0), work)?;
        match (
            context.sign_with_work(&lower, work)?,
            context.sign_with_work(&upper, work)?,
        ) {
            (ExactSign::Positive | ExactSign::Zero, ExactSign::Negative | ExactSign::Zero) => {
                Ok(Some(reduced))
            },
            _ => Ok(None),
        }
    }
}

/// A source-issued reduced angle and the enclosure of its mathematical value.
///
/// The enclosure is angular evaluation data, not source incidence, native XY
/// publication, an oriented-plane certificate or original field eligibility.
pub(crate) struct ReducedSphericalAngle {
    radians: [ExactRational; 2],
}

impl ReducedSphericalAngle {
    /// Enclosed reduced value in radians, including wide argument-reduction error.
    pub(crate) const fn bounds(&self) -> &[ExactRational; 2] {
        &self.radians
    }
}

/// Physical endpoint angles in one original frame, before trigonometry.
pub(crate) struct OriginalSphericalSite {
    longitude: OriginalSphericalAngle,
    latitude: OriginalSphericalAngle,
}

impl OriginalSphericalSite {
    /// Physical longitude including the original prime meridian and axis direction.
    pub(crate) const fn longitude(&self) -> &OriginalSphericalAngle {
        &self.longitude
    }
    /// Physical north-positive latitude, including exact admitted pole identity.
    pub(crate) const fn latitude(&self) -> &OriginalSphericalAngle {
        &self.latitude
    }

    /// Retain admitted native endpoint expressions before numerical evaluation.
    pub(super) fn from_admitted(frame: GeographicFrame, point: Point) -> Result<Self> {
        Self::from_admitted_with_work(frame, point, &mut Unmetered)
    }

    fn from_admitted_with_work(
        frame: GeographicFrame,
        point: Point,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::from_native_rational_with_work(
            frame,
            [
                &ExactRational::from_f64(point.x),
                &ExactRational::from_f64(Latitude::from_admitted(frame, point.y).get()),
            ],
            work,
        )
    }

    fn from_admitted_native(frame: GeographicFrame, point: &[ExactDyadic; 2]) -> Result<Self> {
        Self::from_admitted_native_with_work(frame, point, &mut Unmetered)
    }

    fn from_admitted_native_with_work(
        frame: GeographicFrame,
        point: &[ExactDyadic; 2],
        work: &mut impl Work,
    ) -> Result<Self> {
        let point = point
            .each_ref()
            .map(|p| p.try_clone_with_work(work).map(ExactRational::from_dyadic));
        let [x, y] = point;
        Self::from_native_rational_with_work(frame, [&x?, &y?], work)
    }

    // Affine walls are native rational coordinates, not rounded point records.
    fn from_native_rational_with_work(
        frame: GeographicFrame,
        point: [&ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<Self> {
        let orientation = frame.orientation();
        let mut longitude = OriginalSphericalAngle::native_exact_with_work(
            frame.longitude().unit(),
            point[0],
            work,
        )?
        .oriented(orientation.longitude_east());
        let meridian = frame.prime_meridian_radians();
        if meridian != 0.0 {
            longitude.radians = longitude
                .radians
                .try_add_with_work(&ExactRational::from_f64(meridian), work)?;
        }
        let latitude = OriginalSphericalAngle::latitude_native_with_work(frame, point[1], work)?
            .oriented(orientation.latitude_north());
        Ok(Self {
            longitude,
            latitude,
        })
    }
}

/// Correlated original endpoints on an admitted minor arc.
pub(crate) struct OriginalSphericalPair {
    endpoints: [OriginalSphericalSite; 2],
}

impl OriginalSphericalPair {
    /// Original physical endpoint angles; these carry no record/field authority.
    pub(crate) const fn endpoints(&self) -> &[OriginalSphericalSite; 2] {
        &self.endpoints
    }
}

/// Source-owned angular interpretation, without guessing through numerical uncertainty.
#[expect(
    clippy::large_enum_variant,
    reason = "callers immediately consume one admitted carrier; keeping the exact endpoint pair inline avoids boxing each successful source sample"
)]
pub(crate) enum OriginalSphericalCarrier {
    /// The admitted records name one direction, not a minor-arc parameter domain.
    /// Their actual vertex gauge and field authority remain with the source.
    Constant,
    /// The original pair selects one minor arc and a qualified longitude lift.
    Minor(OriginalSphericalPair),
    /// The available reduction bound cannot select a unique longitude lift.
    Unresolved,
}

impl GeographicFrame {
    /// Original admitted site identity before ray publication or construction.
    ///
    /// Only recognized native quarter turns identify periodic longitudes; a
    /// rounded radian period is not an identity. Poles discard longitude, while
    /// latitude retains the frame's admitted endpoint correction.
    pub(crate) fn original_spherical_site_key(self, point: Point) -> crate::geometry::PointKey {
        let latitude = Latitude::from_admitted(self, point.y);
        let longitude = if latitude.identity(self) == SeamIdentity::Pole {
            0.0
        } else if self.longitude().unit().recognized_period().is_some() {
            self.longitude().wrap_admitted(point.x).get()
        } else {
            point.x
        };
        crate::geometry::PointKey::new(Point::new_raw_xy(longitude, latitude.get()))
    }

    /// Exact spherical source identity, independent of the ordinary chart quotient.
    pub(crate) fn same_spherical_site(self, left: Point, right: Point) -> Result<bool> {
        let lat = |p: Point| Latitude::from_admitted(self, p.y);
        let (a, b) = (lat(left), lat(right));
        if a.get().to_bits() != b.get().to_bits() {
            return Ok(false);
        }
        if a.identity(self) == SeamIdentity::Pole {
            return Ok(true);
        }
        self.spherical_longitude_relation(left.x, right.x, false)
    }

    /// Test exact original longitudes for equality or a half-turn relation.
    pub(crate) fn spherical_longitude_relation(
        self,
        left: f64,
        right: f64,
        opposite: bool,
    ) -> Result<bool> {
        let angle = OriginalSphericalAngle::native_exact(
            self.longitude().unit(),
            &ExactRational::from_f64(right).try_subtract(&ExactRational::from_f64(left))?,
        )?;
        if !angle.radians.is_zero() {
            return Ok(false);
        }
        let value = angle
            .quarter_turns
            .try_subtract(&ExactRational::from_f64(if opposite { 2.0 } else { 0.0 }))?
            .try_quotient(&ExactRational::from_f64(4.0))?;
        Ok(value.is_integer())
    }
    /// Lend correlated original-frame angles for one admitted spherical source.
    ///
    /// Exact antipodes retain the ordinary source admission error. Numerical
    /// uncertainty is explicit, and no plane, field or publication is fabricated.
    pub(crate) fn original_spherical_carrier(
        self,
        records: [Point; 2],
    ) -> Result<OriginalSphericalCarrier> {
        self.original_spherical_carrier_native(&records.map(|point| {
            [
                ExactDyadic::from_f64(point.x),
                ExactDyadic::from_f64(Latitude::from_admitted(self, point.y).get()),
            ]
        }))
    }

    /// The same source interpretation before admitted native dyadics are narrowed.
    ///
    /// This has the exact-native NormalArc constructor's latitude precondition.
    pub(crate) fn original_spherical_carrier_native(
        self,
        records: &[[ExactDyadic; 2]; 2],
    ) -> Result<OriginalSphericalCarrier> {
        let arc = super::NormalArc::from_admitted_native(self, records)?;
        if arc.is_none() {
            return Ok(OriginalSphericalCarrier::Constant);
        }
        let endpoints = [
            OriginalSphericalSite::from_admitted_native(self, &records[0])?,
            OriginalSphericalSite::from_admitted_native(self, &records[1])?,
        ];
        let context = SourceAngles::new()?;
        let Some(_) = endpoints[1]
            .longitude
            .try_subtract(&endpoints[0].longitude)?
            .minor_lift(&context)?
        else {
            return Ok(OriginalSphericalCarrier::Unresolved);
        };
        Ok(OriginalSphericalCarrier::Minor(OriginalSphericalPair {
            endpoints,
        }))
    }

    /// Direction of a native record under the spherical angular convention.
    ///
    /// This leaves the record and its ordinary chart/geodesic spelling unchanged.
    /// Admission rejects nonfinite longitude and out-of-domain latitude.
    pub(crate) fn spherical_direction(self, point: Point) -> Result<[f64; 3]> {
        if self == Self::crs84() {
            return crs84_spherical_direction(point);
        }
        self.spherical_direction_general(point)
    }

    /// Batch conversion of native records to spherical unit rays.
    ///
    /// Specializes the common CRS84 degree frame outside the loop to eliminate
    /// repeated per-point frame checks and `proj_sys` period lookups.
    pub(crate) fn spherical_directions(
        self,
        points: &[Point],
        out: &mut Vec<gometry_spherical_sys::Ray>,
    ) -> Result<()> {
        out.clear();
        out.reserve(points.len());
        if self == Self::crs84() {
            for &point in points {
                out.push(gometry_spherical_sys::Ray {
                    coordinates: crs84_spherical_direction(point)?,
                });
            }
        } else {
            for &point in points {
                out.push(gometry_spherical_sys::Ray {
                    coordinates: self.spherical_direction_general(point)?,
                });
            }
        }
        Ok(())
    }

    fn spherical_direction_general(self, point: Point) -> Result<[f64; 3]> {
        if !point.x.is_finite() {
            return Err(GeometryErrorKind::message(
                GeographicError::NonFinite {
                    name: "longitude",
                    value: point.x,
                }
                .to_string(),
            ));
        }
        let latitude = Latitude::try_new(self, point.y)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        if latitude.identity(self) == SeamIdentity::Pole {
            return Ok([
                0.0,
                0.0,
                latitude.get().signum() * self.latitude_orientation_sign(),
            ]);
        }
        let [[slon, clon], [slat, clat]] = basis(self, point)?;
        Ok([clat * clon, clat * slon, slat])
    }

    /// Publish a numerical direction in native angular units without chart folding.
    ///
    /// The written coordinate is a working-precision publication, not an exact
    /// inverse. Re-admission determines its actual native ray.
    pub(crate) fn point_from_spherical_direction(self, [x, y, z]: [f64; 3]) -> Result<Point> {
        if ![x, y, z].into_iter().all(f64::is_finite) || (x == 0.0 && y == 0.0 && z == 0.0) {
            return Err(GeometryErrorKind::unrepresentable_output(
                "spherical direction",
            ));
        }
        // Rotate the direction rather than subtracting a possibly huge prime
        // meridian from a small principal angle.
        let [sp, cp] = meridian_sin_cos(self.prime_meridian_radians())?;
        let longitude =
            (y * cp - x * sp).atan2(x * cp + y * sp) * self.longitude_orientation_sign();
        let latitude = z.atan2(x.hypot(y)) * self.latitude_orientation_sign();
        let native = |unit: AngularFactor, angle: f64| {
            if unit.recognized_period().is_some() {
                unit.degrees_to_native(angle.to_degrees())
            } else {
                angle / unit.radians_per_unit()
            }
        };
        let longitude = native(self.longitude().unit(), longitude);
        let latitude = if x == 0.0 && y == 0.0 {
            self.pole() * latitude.signum()
        } else {
            native(self.latitude_unit(), latitude)
        };
        Ok(Point::new_raw_xy(longitude, latitude))
    }

    /// Whether native argument reduction alone supplies both axes' exact quarters.
    pub(super) fn spherical_axes_are_conventional(self) -> bool {
        self.longitude().unit().recognized_period().is_some()
            && self.latitude_unit().recognized_period().is_some()
    }
}

/// Prepared publication of Greenwich center coordinates into the query's frame.
///
/// Use the same meridian rotation as source-site admission instead of
/// reconstructing a different bearing from a huge raw prime-meridian value.
pub(crate) struct SphericalCenterFrame {
    frame: GeographicFrame,
    offset_degrees: f64,
}

impl SphericalCenterFrame {
    /// Common angular displacement of the re-admitted center from its written
    /// Greenwich coordinate. All lanes are bounded before conversion: native
    /// longitude is at most a half turn and latitude at most a quarter turn.
    /// The degree/radian scaling, two unit conversions, and native wrapping
    /// cost <128 epsilon per axis (including subnormal units or ordinates).
    /// Relative to the held rotation, each inverse angle costs <128 epsilon;
    /// the reduced site kernels, planar rotation and product contribute
    /// <1024 epsilon per ray component. Converting a norm displacement to
    /// unit chord and then angle costs <4 times that norm. This charge covers
    /// these terms, including the exact-axis/pole branches, without assuming
    /// any platform sine, cosine or inverse-trig error.
    pub(crate) const ANGULAR_ERROR: f64 = 8192.0 * f64::EPSILON;

    /// Prepare the constant rotation once for the prefix traversal.
    pub(crate) fn new(frame: GeographicFrame) -> Result<Self> {
        let [sine, cosine] = meridian_sin_cos(frame.prime_meridian_radians())?;
        let offset_degrees = direction_angle(sine, cosine).to_degrees();
        Ok(Self {
            frame,
            offset_degrees,
        })
    }

    /// Admit the actual point the shared site codec will compare to the source.
    /// Greenwich input is already a canonical numerical point from the grid.
    pub(crate) fn native_point(&self, greenwich: Point) -> Result<Point> {
        let frame = self.frame;
        let mut relative = greenwich.x - self.offset_degrees;
        if relative < -180.0 {
            relative += 360.0;
        } else if relative >= 180.0 {
            relative -= 360.0;
        }
        let x = frame
            .longitude()
            .unit()
            .degrees_to_native(relative * frame.longitude_orientation_sign());
        let north = greenwich.y * frame.latitude_orientation_sign();
        let y = if north.abs() >= 90.0 {
            frame.pole().copysign(north)
        } else {
            frame.latitude_unit().degrees_to_native(north)
        };
        frame
            .canonical_computed_point(Point::new_raw_xy(x, y))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))
    }
}

/// Physical east/north angular basis, retaining the native meridian at a pole.
pub(super) fn basis(frame: GeographicFrame, point: Point) -> Result<[[f64; 2]; 2]> {
    let [mut slon, clon] = native_sincos(frame.longitude().unit(), point.x)?;
    slon *= frame.longitude_orientation_sign();
    let [sp, cp] = meridian_sin_cos(frame.prime_meridian_radians())?;
    let longitude = [slon * cp + clon * sp, clon * cp - slon * sp];
    let latitude = Latitude::from_admitted(frame, point.y);
    let latitude = if latitude.identity(frame) == SeamIdentity::Pole {
        [
            latitude.get().signum() * frame.latitude_orientation_sign(),
            0.0,
        ]
    } else {
        let [sine, cosine] = native_sincos(frame.latitude_unit(), latitude.get())?;
        [sine * frame.latitude_orientation_sign(), cosine]
    };
    Ok([longitude, latitude])
}

/// Fast publication keeps native quarter reduction separate from held-factor radians.
fn native_sincos(unit: AngularFactor, value: f64) -> Result<[f64; 2]> {
    if let Some(period) = unit.recognized_period() {
        let quarter = period * 0.25;
        let value = value % period;
        let quadrant = (value / quarter).round_ties_even();
        let reduced = (value - quadrant * quarter) * unit.effective_radians_per_unit();
        return Ok(rotate(
            reduced_sin_cos(reduced),
            (quadrant as i32).rem_euclid(4),
        ));
    }
    let factor = unit.radians_per_unit();
    let radians = value * factor;
    if radians.abs() <= 8.0 {
        let residual = value.mul_add(factor, -radians);
        let [sine, cosine] = small_radian_sin_cos(radians);
        return Ok([sine + cosine * residual, cosine - sine * residual]);
    }
    // Exact held product and reduction bound the phase before scalar trig.
    rounded_sin_cos(&OriginalSphericalAngle::native(unit, value)?)
}

fn meridian_sin_cos(radians: f64) -> Result<[f64; 2]> {
    if radians.abs() <= 8.0 {
        return Ok(small_radian_sin_cos(radians));
    }
    rounded_sin_cos(&OriginalSphericalAngle::from_radians(
        ExactRational::from_f64(radians),
    ))
}

fn rounded_sin_cos(angle: &OriginalSphericalAngle) -> Result<[f64; 2]> {
    let [sine, cosine] = SourceAngles::new()?.sin_cos_original(angle)?;
    Ok([
        ExactRational::from_dyadic(sine).round()?,
        ExactRational::from_dyadic(cosine).round()?,
    ])
}

#[inline]
fn crs84_deg_sincos(deg: f64) -> [f64; 2] {
    const RAD_PER_DEG: f64 = std::f64::consts::TAU / 360.0;
    let value = if deg.abs() < 360.0 { deg } else { deg % 360.0 };
    if value.abs() <= 45.0 {
        return reduced_sin_cos(value * RAD_PER_DEG);
    }
    let quadrant = (value / 90.0).round_ties_even();
    let reduced = (value - quadrant * 90.0) * RAD_PER_DEG;
    rotate(reduced_sin_cos(reduced), (quadrant as i32).rem_euclid(4))
}

#[cold]
#[inline(never)]
fn crs84_spherical_direction_slow(point: Point) -> Result<[f64; 3]> {
    GeographicFrame::crs84().spherical_direction_general(point)
}

#[inline]
fn crs84_spherical_direction(point: Point) -> Result<[f64; 3]> {
    let lon = point.x;
    let lat = point.y;
    if !lon.is_finite() || !lat.is_finite() || lat.abs() > 90.0 {
        return crs84_spherical_direction_slow(point);
    }
    #[expect(
        clippy::float_cmp,
        reason = "exact ±90.0 degree poles match Latitude::identity(CRS84) == SeamIdentity::Pole"
    )]
    if lat.abs() == 90.0 {
        return Ok([0.0, 0.0, lat.signum()]);
    }
    let [slon, clon] = crs84_deg_sincos(lon);
    let [slat, clat] = crs84_deg_sincos(lat);
    Ok([clat * clon, clat * slon, slat])
}

fn rotate([sine, cosine]: [f64; 2], quadrant: i32) -> [f64; 2] {
    match quadrant {
        0 => [sine, cosine],
        1 => [cosine, -sine],
        2 => [-sine, -cosine],
        _ => [-cosine, sine],
    }
}

/// Operation-local angular preparation for source-conditioned sum/difference laws.
///
/// The retained rational is numerical angular data, not an incidence certificate.
/// A shared high-precision quarter keeps exact conventional identities and pole
/// corrections consistent before the final working-precision trigonometry.
pub(super) struct SourceAngles {
    quarter: ExactDyadic,
    /// Strict absolute quarter-turn approximation allowance.
    quarter_error: ExactDyadic,
    /// Requested fractional precision of this operation-local reduction.
    precision: i64,
}

impl SourceAngles {
    /// Prepare the common numerical quarter and its mathematical reduction bracket.
    pub(super) fn new() -> Result<Self> {
        let mut quarter = ExactDyadic::try_from_unsigned_limbs(PI_LIMBS.to_vec())?;
        quarter.exponent = quarter
            .exponent
            .wrapping_sub(PI_FRACTION_BITS.wrapping_add(1));
        let mut quarter_error = ExactDyadic::one();
        quarter_error.exponent = PI_FRACTION_BITS.wrapping_add(1).wrapping_neg();
        Ok(Self {
            quarter,
            quarter_error,
            precision: PI_FRACTION_BITS,
        })
    }

    /// Extend the operation-local quarter for magnitude or cancellation refinement.
    fn prepare(&self, exponent: i64) -> Result<Option<Self>> {
        self.prepare_with_work(exponent, &mut crate::work::Unmetered)
    }

    fn prepare_with_work(
        &self,
        exponent: i64,
        work: &mut impl crate::work::Work,
    ) -> Result<Option<Self>> {
        if exponent <= self.precision.wrapping_sub(256) {
            return Ok(None);
        }
        let precision = exponent
            .checked_add(256)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let working = precision
            .checked_add(64)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let limbs = usize::try_from(working)
            .map_err(|_| crate::error::ResourceError::SizeOverflow)?
            .div_ceil(64);
        work.charge_product_into_error(limbs, 1)?;
        let mut atan = |divisor: i64| -> Result<(ExactDyadic, usize)> {
            let mut scale = ExactDyadic::one();
            scale.exponent = working;
            let square = ExactDyadic::from_i64(divisor.wrapping_mul(divisor));
            let mut power = ExactDyadic::from_i64(divisor);
            let mut sum = ExactDyadic::zero();
            let mut count = 0_usize;
            loop {
                work.charge_product_into_error(limbs, 1)?;
                let odd = count
                    .checked_mul(2)
                    .and_then(|v| v.checked_add(1))
                    .and_then(|v| i64::try_from(v).ok())
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
                let term = scale.nearest_integer_quotient_ties_to_zero_with_work(
                    &power.try_product_with_work(&ExactDyadic::from_i64(odd), work)?,
                    work,
                )?;
                if term.is_zero() {
                    break;
                }
                sum = if count.is_multiple_of(2) {
                    sum.try_add_with_work(term, work)?
                } else {
                    sum.try_subtract_with_work(term, work)?
                };
                count = count.wrapping_add(1);
                power = power.try_product_with_work(&square, work)?;
            }
            Ok((sum, count))
        };
        // pi/2 = 8 atan(1/5) - 2 atan(1/239). Each rounded integer
        // summand differs by <=1/2 unit; the alternating tail after the first
        // zero term is <1/2 unit. The wider count bound below is strict.
        let (a, na) = atan(5)?;
        let (b, nb) = atan(239)?;
        let mut quarter = a
            .try_product_with_work(&ExactDyadic::from_i64(8), work)?
            .try_subtract_with_work(
                b.try_product_with_work(&ExactDyadic::from_i64(2), work)?,
                work,
            )?;
        quarter.exponent = quarter
            .exponent
            .checked_sub(working)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let error = na
            .checked_add(1)
            .and_then(|n| n.checked_mul(8))
            .and_then(|a| {
                nb.checked_add(1)
                    .and_then(|n| n.checked_mul(2))
                    .and_then(|b| a.checked_add(b))
            })
            .and_then(|n| i64::try_from(n).ok())
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let mut quarter_error = ExactDyadic::from_i64(error);
        quarter_error.exponent = quarter_error
            .exponent
            .checked_sub(working)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        Ok(Some(Self {
            quarter,
            quarter_error,
            precision,
        }))
    }

    /// Working-precision argument model; original symbolic terms remain separate.
    pub(super) fn evaluate(&self, angle: &OriginalSphericalAngle) -> Result<ExactRational> {
        Ok(self.evaluate_enclosed(angle)?.0)
    }

    /// Strict mathematical angle enclosure, retaining correlations before pi evaluation.
    pub(super) fn bounds(&self, angle: &OriginalSphericalAngle) -> Result<[ExactRational; 2]> {
        self.bounds_with_work(angle, &mut Unmetered)
    }

    fn bounds_with_work(
        &self,
        angle: &OriginalSphericalAngle,
        work: &mut impl Work,
    ) -> Result<[ExactRational; 2]> {
        let (center, radius) = self.evaluate_enclosed_with_work(angle, work)?;
        Ok([
            center.try_subtract_with_work(&radius, work)?,
            center.try_add_with_work(&radius, work)?,
        ])
    }

    /// Return a numerical center and strict absolute radius, refining only a
    /// cancellation that would otherwise erase a retained phase.
    ///
    /// The strict pi bracket must be narrower than the working two-term
    /// argument's relative resolution. A nonzero rational multiple of pi plus
    /// a rational cannot vanish, so doubling precision eventually separates it.
    fn evaluate_enclosed(
        &self,
        angle: &OriginalSphericalAngle,
    ) -> Result<(ExactRational, ExactRational)> {
        self.evaluate_enclosed_with_work(angle, &mut Unmetered)
    }

    fn evaluate_enclosed_with_work(
        &self,
        angle: &OriginalSphericalAngle,
        work: &mut impl Work,
    ) -> Result<(ExactRational, ExactRational)> {
        if angle.quarter_turns.is_zero() {
            return Ok((
                angle.radians.try_clone_with_work(work)?,
                ExactRational::zero(),
            ));
        }
        let exponent =
            rational_exponent(&angle.quarter_turns)?.max(rational_exponent(&angle.radians)?);
        if let Some(context) = self.prepare_with_work(exponent, work)? {
            return context.evaluate_enclosed_with_work(angle, work);
        }
        let center = angle
            .quarter_turns
            .try_product_with_work(
                &ExactRational::from_dyadic(self.quarter.try_clone_with_work(work)?),
                work,
            )?
            .try_add_with_work(&angle.radians, work)?;
        let (coefficient, denominator) = angle.quarter_turns.components();
        let radius = ExactRational::new_with_work(
            coefficient.try_clone_with_work(work)?.abs(),
            denominator.try_clone_with_work(work)?,
            work,
        )?
        .try_product_with_work(
            &ExactRational::from_dyadic(self.quarter_error.try_clone_with_work(work)?),
            work,
        )?;
        let (numerator, denominator) = center.components();
        let magnitude = ExactRational::new_with_work(
            numerator.try_clone_with_work(work)?.abs(),
            denominator.try_clone_with_work(work)?,
            work,
        )?;
        // Leave guard bits beyond the two-term (106-bit) working carrier.
        let mut relative_resolution = ExactDyadic::one();
        relative_resolution.exponent = -128;
        if radius
            .try_cmp_with_work(
                &magnitude.try_product_with_work(
                    &ExactRational::from_dyadic(relative_resolution),
                    work,
                )?,
                work,
            )?
            .is_gt()
        {
            let exponent = self
                .precision
                .checked_mul(2)
                .and_then(|precision| precision.checked_sub(256))
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            return self
                .prepare_with_work(exponent, work)?
                .expect("doubling quarter precision always requests refinement")
                .evaluate_enclosed_with_work(angle, work);
        }
        Ok((center, radius))
    }

    /// Source angle sign, refining pi only for opposite-signed source terms.
    pub(super) fn sign(&self, angle: &OriginalSphericalAngle) -> Result<ExactSign> {
        self.sign_with_work(angle, &mut Unmetered)
    }

    fn sign_with_work(
        &self,
        angle: &OriginalSphericalAngle,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        let quarters = angle.quarter_turns.sign();
        let radians = angle.radians.sign();
        if quarters == ExactSign::Zero {
            return Ok(radians);
        }
        if radians == ExactSign::Zero || quarters == radians {
            return Ok(quarters);
        }
        // Evaluation refines until its strict radius is smaller than its
        // nonzero center; only a structurally zero rational term can be zero.
        Ok(self.evaluate_enclosed_with_work(angle, work)?.0.sign())
    }

    /// Exact homogeneous norm identity over the same reduced angular argument.
    pub(super) fn homogeneous(&self, angle: &ExactRational) -> Result<[ExactDyadic; 3]> {
        self.homogeneous_original(&OriginalSphericalAngle::from_radians(angle.clone()))
    }

    /// Preserve exact quarter terms through homogeneous range reduction.
    pub(super) fn homogeneous_original(
        &self,
        angle: &OriginalSphericalAngle,
    ) -> Result<[ExactDyadic; 3]> {
        let (quadrant, residual) = self.reduce_original(angle)?;
        let [sine, cosine] = self.sin_cos(&residual.try_product(&ExactRational::from_f64(0.5))?)?;
        let ss = sine.try_product(&sine)?;
        let cc = cosine.try_product(&cosine)?;
        let norm = ss.clone().try_add(cc.clone())?;
        let [sine, cosine] = Self::restore(
            [
                sine.try_product(&cosine)?
                    .try_product(&ExactDyadic::from_f64(2.0))?,
                cc.try_subtract(ss)?,
            ],
            quadrant,
        );
        Ok([sine, cosine, norm])
    }

    fn reduce_original(&self, angle: &OriginalSphericalAngle) -> Result<(i32, ExactRational)> {
        let exponent =
            rational_exponent(&angle.quarter_turns)?.max(rational_exponent(&angle.radians)?);
        if let Some(context) = self.prepare(exponent)? {
            return context.reduce_original(angle);
        }
        let approximate = self.evaluate(angle)?;
        let (numerator, denominator) = approximate.components();
        let quadrants = numerator
            .nearest_integer_quotient_ties_to_zero(&denominator.try_product(&self.quarter)?)?;
        let residual = self.evaluate(
            &angle.shift_quarters(&ExactRational::from_dyadic(quadrants.clone().neg()))?,
        )?;
        let four = ExactDyadic::from_i64(4);
        let turns = quadrants.nearest_integer_quotient_ties_to_zero(&four)?;
        let quadrant =
            ExactRational::from_dyadic(quadrants.try_subtract(turns.try_product(&four)?)?)
                .round()? as i32;
        Ok((quadrant.rem_euclid(4), residual))
    }

    fn restore([sine, cosine]: [ExactDyadic; 2], quadrant: i32) -> [ExactDyadic; 2] {
        match quadrant {
            0 => [sine, cosine],
            1 => [cosine, sine.neg()],
            2 => [sine.neg(), cosine.neg()],
            _ => [cosine.neg(), sine],
        }
    }

    /// Numerical sine/cosine after common source-angle reduction.
    ///
    /// Small angles keep their exponent even below binary64 range. Projection
    /// additionally retains the rounded scalar argument's first-order residual.
    pub(super) fn sin_cos(&self, angle: &ExactRational) -> Result<[ExactDyadic; 2]> {
        self.sin_cos_original(&OriginalSphericalAngle::from_radians(angle.clone()))
    }

    /// Reduce correlated source quarters before narrowing the trigonometric phase.
    pub(super) fn sin_cos_original(
        &self,
        angle: &OriginalSphericalAngle,
    ) -> Result<[ExactDyadic; 2]> {
        let (quadrant, residual) = self.reduce_original(angle)?;
        let radians = compact(&residual)?;
        let pair = if radians
            .cmp_magnitude(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))
            .is_le()
        {
            [radians, ExactDyadic::one()]
        } else {
            let rounded = ExactRational::from_dyadic(radians.clone()).round()?;
            let [sine, cosine] = reduced_sin_cos(rounded);
            let sine = ExactDyadic::from_f64(sine);
            let cosine = ExactDyadic::from_f64(cosine);
            let residual = radians.try_subtract(ExactDyadic::from_f64(rounded))?;
            [
                sine.clone().try_add(cosine.try_product(&residual)?)?,
                cosine.try_subtract(sine.try_product(&residual)?)?,
            ]
        };
        Ok(Self::restore(pair, quadrant))
    }
}

/// Binary magnitude before scalar narrowing; zero does not request precision.
fn rational_exponent(value: &ExactRational) -> Result<i64> {
    if value.is_zero() {
        return Ok(i64::MIN);
    }
    let top = |value: &ExactDyadic| -> i128 {
        let (high, low) = value
            .limbs
            .as_slice()
            .split_last()
            .expect("a nonzero dyadic has a top word");
        // The i64 exponent and an addressable limb slice fit together in i128.
        i128::from(value.exponent)
            .wrapping_add((low.len() as i128).wrapping_mul(i128::from(u64::BITS)))
            .wrapping_add(i128::from(u64::BITS.wrapping_sub(high.leading_zeros())))
    };
    let (n, d) = value.components();
    i64::try_from(top(n).wrapping_sub(top(d)))
        .map_err(|_| crate::error::ResourceError::SizeOverflow.into())
}

/// Two-term dyadic quotient, scaled before rounding so tiny source angles survive.
pub(super) fn compact(value: &ExactRational) -> Result<ExactDyadic> {
    let (numerator, denominator) = value.components();
    if numerator.is_zero() {
        return Ok(ExactDyadic::zero());
    }
    let shift = rational_exponent(value)?
        .checked_neg()
        .ok_or(crate::error::ResourceError::SizeOverflow)?;
    let mut scaled = numerator.clone();
    scaled.exponent = scaled.exponent.wrapping_add(shift);
    let first = ExactDyadic::from_f64(round_ratio(&scaled, denominator)?);
    let remainder = scaled.try_subtract(first.try_product(denominator)?)?;
    let second = ExactDyadic::from_f64(round_ratio(&remainder, denominator)?);
    let mut result = first.try_add(second)?;
    result.exponent = result.exponent.wrapping_sub(shift);
    Ok(result)
}

// floor(pi * 2^2304), little-endian words. Machin's identity
// pi = 16 atan(1/5) - 4 atan(1/239), bounded alternating integer sums at
// 2496 fractional bits, gives the same floor from both bounds.
// A product of two finite binary64 inputs has magnitude below 2^2048;
// this reduction's absolute phase error is therefore below 2^-256 radians.
// Wider admitted native dyadics extend the same bound with operation-local
// bounded Machin sums; this table does not cap the exact-native entry point.
// The final scalar trig remains working precision, not a certified predicate.
const PI_FRACTION_BITS: i64 = 2304;
const PI_LIMBS: [u64; 37] = [
    0xAFD6_BA33_6C24_CF5C,
    0xCE5C_3E16_9B87_931E,
    0x2BA9_C55D_7418_31F6,
    0xB3EE_1411_636F_BC2A,
    0xA154_86AF_7C72_E993,
    0xB4CC_5C34_1141_E8CE,
    0x55CA_396A_2AAB_10B6,
    0x5748_9862_63E8_1440,
    0xE655_25F3_AA55_AB94,
    0x78AF_2FDA_5560_5C60,
    0xD715_77C1_BD31_4B27,
    0x6C9E_0E8B_B01E_8A3E,
    0x8E79_DCB0_603A_180E,
    0xCA41_7918_B8DB_38EF,
    0xC5D1_B023_2860_85F0,
    0x9C30_D539_2AF2_6013,
    0x7B54_A41D_C25A_59B5,
    0x718B_CD58_8215_4AEE,
    0x0D95_748F_728E_B658,
    0xA458_FEA3_F493_3D7E,
    0x6369_20D8_7157_4E69,
    0x0801_F2E2_858E_FC16,
    0x24A1_9947_B391_6CF7,
    0xBA7C_9045_F12C_7F99,
    0xB8E1_AFED_6A26_7E96,
    0x2FFD_72DB_D01A_DFB7,
    0xD131_0BA6_98DF_B5AC,
    0x9216_D5D9_8979_FB1B,
    0x3F84_D5B5_B547_0917,
    0xC0AC_29B7_C97C_50DD,
    0xBE54_66CF_34E9_0C6C,
    0x4528_21E6_38D0_1377,
    0x082E_FA98_EC4E_6C89,
    0xA409_3822_299F_31D0,
    0x1319_8A2E_0370_7344,
    0x243F_6A88_85A3_08D3,
    0x0000_0000_0000_0003,
];

impl crate::HeapSize for OriginalSphericalAngle {
    fn heap_bytes(&self) -> usize {
        self.quarter_turns
            .heap_bytes()
            .saturating_add(self.radians.heap_bytes())
    }
}

impl crate::HeapSize for OriginalSphericalSite {
    fn heap_bytes(&self) -> usize {
        self.longitude
            .heap_bytes()
            .saturating_add(self.latitude.heap_bytes())
    }
}

impl crate::HeapSize for SourceAngles {
    fn heap_bytes(&self) -> usize {
        self.quarter
            .heap_bytes()
            .saturating_add(self.quarter_error.heap_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn longitude_delta(pair: &OriginalSphericalPair) -> OriginalSphericalAngle {
        let [start, end] = pair.endpoints();
        end.longitude()
            .try_subtract(start.longitude())
            .unwrap()
            .minor_lift(&SourceAngles::new().unwrap())
            .unwrap()
            .unwrap()
    }

    fn latitude_delta(pair: &OriginalSphericalPair) -> OriginalSphericalAngle {
        let [start, end] = pair.endpoints();
        end.latitude().try_subtract(start.latitude()).unwrap()
    }

    #[rstest::rstest]
    #[case::positive_half(2.0, 2.0)]
    #[case::negative_half(-2.0, -2.0)]
    #[case::positive_lap(6.0, 2.0)]
    #[case::negative_lap(-6.0, -2.0)]
    #[case::fractional_lap(3.5, -0.5)]
    fn rational_quarters_keep_their_minor_lift_and_cut_spelling(
        #[case] quarters: f64,
        #[case] expected: f64,
    ) {
        let angle = OriginalSphericalAngle::from_quarters(ExactRational::from_f64(quarters));
        let reduced = angle
            .minor_lift(&SourceAngles::new().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(*reduced.components().0, ExactRational::from_f64(expected));
        assert!(reduced.components().1.is_zero());
    }

    #[test]
    fn source_sign_keeps_same_signed_terms_and_opposed_pi_residuals() {
        let context = SourceAngles::new().unwrap();
        for (quarters, radians, expected) in [
            (1.0, 1.0, ExactSign::Positive),
            (-1.0, -1.0, ExactSign::Negative),
            (0.0, 0.0, ExactSign::Zero),
            (2.0, -3.0, ExactSign::Positive),
            (-2.0, 3.0, ExactSign::Negative),
        ] {
            let angle = OriginalSphericalAngle {
                quarter_turns: ExactRational::from_f64(quarters),
                radians: ExactRational::from_f64(radians),
            };
            assert_eq!(context.sign(&angle).unwrap(), expected);
        }
    }

    #[test]
    fn exact_native_pole_neighbour_retains_a_phase_below_the_initial_pi_bracket() {
        let context = SourceAngles::new().unwrap();
        let fine = context.prepare(8192).unwrap().unwrap();
        let mut gap = ExactDyadic::one();
        gap.exponent = -3000;
        assert!(fine.quarter_error.cmp_magnitude(&gap).is_lt());
        let unit = AngularFactor::try_new("custom", 0.11).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        // Put the native dyadic on a much finer grid than the chosen gap.
        // The fine pi bracket and native rounding are both far below that gap;
        // the assertion concerns retained phase, not correctness of pi's digits.
        let target = ExactRational::from_dyadic(fine.quarter.try_subtract(gap.clone()).unwrap())
            .try_quotient(&ExactRational::from_f64(0.11))
            .unwrap();
        let (numerator, denominator) = target.components();
        let mut scaled = numerator.clone();
        scaled.exponent = scaled.exponent.wrapping_add(3500);
        let mut latitude = scaled
            .nearest_integer_quotient_ties_to_zero(denominator)
            .unwrap();
        latitude.exponent = latitude.exponent.wrapping_sub(3500);
        assert!(
            latitude
                .cmp_magnitude(&ExactDyadic::from_f64(frame.pole()))
                .is_lt()
        );
        let records = [[ExactDyadic::zero(), latitude], [
            ExactDyadic::zero(),
            ExactDyadic::from_f64(frame.pole()),
        ]];
        let arc = super::super::normal_arc::NormalArc::from_admitted_native(frame, &records)
            .unwrap()
            .unwrap();
        let ratio = ExactRational::from_dyadic(arc.angle().clone())
            .try_quotient(&ExactRational::from_dyadic(gap))
            .unwrap()
            .round()
            .unwrap();
        assert!((ratio - 1.0).abs() <= 64.0 * f64::EPSILON);
    }

    #[test]
    fn issued_minor_lift_and_trig_refine_a_deep_radian_cut_neighbour() {
        let context = SourceAngles::new().unwrap();
        let fine = context.prepare(8192).unwrap().unwrap();
        let mut gap = ExactDyadic::one();
        gap.exponent = -3000;
        let angle = OriginalSphericalAngle::from_radians(ExactRational::from_dyadic(
            fine.quarter
                .try_product(&ExactDyadic::from_i64(2))
                .unwrap()
                .try_subtract(gap.clone())
                .unwrap(),
        ));
        let expression = angle.minor_lift(&context).unwrap().unwrap();
        assert!(
            expression.components().0.is_zero(),
            "pi minus the retained gap needs no full turn"
        );
        let [sine, cosine] = context.sin_cos_original(&expression).unwrap();
        let ratio = ExactRational::from_dyadic(sine)
            .try_quotient(&ExactRational::from_dyadic(gap))
            .unwrap()
            .round()
            .unwrap();
        assert!((ratio - 1.0).abs() <= 64.0 * f64::EPSILON);
        assert_eq!(cosine, ExactDyadic::from_i64(-1));
    }

    #[test]
    fn issued_native_gauge_reduces_huge_held_angles_before_the_consumer() {
        let unit = AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 1.0e300).unwrap();
        let OriginalSphericalCarrier::Minor(pair) = frame
            .original_spherical_carrier([
                Point::new_raw_xy(1.0e300, 0.0),
                Point::new_raw_xy(1.0e300, 0.1),
            ])
            .unwrap()
        else {
            panic!("one original huge-argument meridian")
        };
        let native = pair.endpoints()[0]
            .longitude()
            .try_subtract(&OriginalSphericalAngle::from_radians(
                ExactRational::from_f64(frame.prime_meridian_radians()),
            ))
            .unwrap();
        let loan = native.reduced().unwrap().unwrap();
        let [low, high] = loan.bounds();
        assert!(high.try_subtract(low).unwrap().round().unwrap() < 1.0e-60);
        let context = SourceAngles::new().unwrap();
        let [sine, cosine] = context.sin_cos(&low.try_midpoint(high).unwrap()).unwrap();
        let expected = <[f64; 2]>::from(1.0e300_f64.sin_cos());
        for (actual, expected) in [sine, cosine].into_iter().zip(expected) {
            assert!(
                (ExactRational::from_dyadic(actual).round().unwrap() - expected).abs()
                    <= 32.0 * f64::EPSILON
            );
        }
        assert!(
            native
                .minor_lift(&context)
                .unwrap()
                .unwrap()
                .components()
                .0
                .try_cmp(&ExactRational::zero())
                .unwrap()
                .is_ne()
        );
    }

    #[rstest::rstest]
    #[case::finite_product_large_residual(1.0e50, 1.0e50)]
    #[case::overflowing_product(1.0e308, 1.0e308)]
    fn arbitrary_finite_units_publish_unit_directions(#[case] factor: f64, #[case] longitude: f64) {
        let unit = AngularFactor::try_new("large", factor).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let ray = frame
            .spherical_direction(Point::new_raw_xy(longitude, 0.0))
            .unwrap();
        assert!(ray.into_iter().all(f64::is_finite));
        assert!((ray[0].hypot(ray[1]) - 1.0).abs() <= 16.0 * f64::EPSILON);
        let context = SourceAngles::new().unwrap();
        let angle = OriginalSphericalAngle::native(unit, longitude).unwrap();
        let [sine, cosine] = context.sin_cos(&context.evaluate(&angle).unwrap()).unwrap();
        for (actual, expected) in [ray[1], ray[0]].into_iter().zip([sine, cosine]) {
            let expected = ExactRational::from_dyadic(expected).round().unwrap();
            assert!((actual - expected).abs() <= 16.0 * f64::EPSILON);
        }
    }

    #[test]
    fn original_radian_pair_issues_a_correlated_minor_seam_difference() {
        let unit = AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let OriginalSphericalCarrier::Minor(pair) = frame
            .original_spherical_carrier([
                Point::new_raw_xy(-std::f64::consts::PI, 0.0),
                Point::new_raw_xy(std::f64::consts::PI, 0.0),
            ])
            .unwrap()
        else {
            panic!("the original radian sides are distinct")
        };
        let longitude = longitude_delta(&pair);
        let (quarters, radians) = longitude.components();
        assert_eq!(*quarters, ExactRational::from_f64(-4.0));
        assert_eq!(*radians, ExactRational::from_f64(std::f64::consts::TAU));
        assert!(latitude_delta(&pair).components().0.is_zero());
        assert!(latitude_delta(&pair).components().1.is_zero());
        // The large source terms remain correlated until the consumer refines
        // pi; neither endpoint is narrowed to a rounded angular ray here.
        let context = SourceAngles::new().unwrap();
        assert_eq!(
            context.evaluate(&longitude_delta(&pair)).unwrap().sign(),
            ExactSign::Negative
        );
    }

    #[test]
    fn conventional_pair_keeps_native_quarters_and_constant_aliases() {
        let frame = GeographicFrame::crs84();
        let OriginalSphericalCarrier::Minor(pair) = frame
            .original_spherical_carrier([Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 0.0)])
            .unwrap()
        else {
            panic!("a native quarter is a minor original arc")
        };
        assert_eq!(*longitude_delta(&pair).components().0, ExactRational::one());
        assert!(longitude_delta(&pair).components().1.is_zero());
        let OriginalSphericalCarrier::Constant = frame
            .original_spherical_carrier([
                Point::new_raw_xy(-180.0, 0.0),
                Point::new_raw_xy(180.0, 0.0),
            ])
            .unwrap()
        else {
            panic!("degree seam spellings name one original direction")
        };
        let origin =
            OriginalSphericalSite::from_admitted(frame, Point::new_raw_xy(-180.0, 0.0)).unwrap();
        assert_eq!(
            *origin.longitude().components().0,
            ExactRational::from_f64(-2.0)
        );
    }

    #[test]
    fn original_site_orients_exact_terms_before_rotating_the_meridian() {
        use crate::geographic::GeographicAxisOrientation;

        let degree = GeographicFrame::crs84().latitude_unit();
        let frame = GeographicFrame::try_new_with_orientation(
            degree,
            degree,
            0.125,
            GeographicAxisOrientation::from_axis_directions(false, false),
        )
        .unwrap();
        let site =
            OriginalSphericalSite::from_admitted(frame, Point::new_raw_xy(7.0, 13.0)).unwrap();
        let quarter = |degrees| {
            ExactRational::from_f64(degrees)
                .try_quotient(&ExactRational::from_f64(90.0))
                .unwrap()
        };
        assert_eq!(
            site.longitude().components(),
            (&quarter(-7.0), &ExactRational::from_f64(0.125))
        );
        assert_eq!(
            site.latitude().components(),
            (&quarter(-13.0), &ExactRational::zero())
        );
    }

    #[test]
    fn pair_angles_keep_exact_pole_correction_and_cancel_a_common_prime_before_rounding() {
        let unit = AngularFactor::try_new("custom", 0.11).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 1.0e300).unwrap();
        let OriginalSphericalCarrier::Minor(pair) = frame
            .original_spherical_carrier([
                Point::new_raw_xy(0.0, frame.pole()),
                Point::new_raw_xy(1.0e-18, frame.pole().next_down()),
            ])
            .unwrap()
        else {
            panic!("the original pole neighbour remains distinct")
        };
        let [origin, end] = pair.endpoints();
        assert_eq!(*origin.latitude().components().0, ExactRational::one());
        assert!(origin.latitude().components().1.is_zero());
        assert!(end.latitude().components().0.is_zero());
        assert_eq!(
            *latitude_delta(&pair).components().0,
            ExactRational::from_f64(-1.0)
        );
        assert!(longitude_delta(&pair).components().0.is_zero());
        let expected = ExactRational::from_f64(1.0e-18)
            .try_product(&ExactRational::from_f64(0.11))
            .unwrap();
        assert_eq!(*longitude_delta(&pair).components().1, expected);
        assert_eq!(
            *origin.longitude().components().1,
            ExactRational::from_f64(1.0e300)
        );
    }

    #[test]
    fn west_south_frame_lends_the_same_physical_original_vertex_gauge() {
        let radians = AngularFactor::try_new("radian", 1.0).unwrap();
        let grads = AngularFactor::try_new("grad", std::f64::consts::PI / 200.0).unwrap();
        let east = GeographicFrame::try_new(radians, grads, 13.25).unwrap();
        let west = GeographicFrame::try_new_with_orientation(
            radians,
            grads,
            13.25,
            super::super::GeographicAxisOrientation::from_axis_directions(false, false),
        )
        .unwrap();
        let records = [
            Point::new_raw_xy(0.3, 30.0),
            Point::new_raw_xy(0.3_f64.next_up(), 31.0),
        ];
        let OriginalSphericalCarrier::Minor(a) = east.original_spherical_carrier(records).unwrap()
        else {
            panic!("ordinary mixed-unit source")
        };
        let OriginalSphericalCarrier::Minor(b) = west
            .original_spherical_carrier(records.map(|p| Point::new_raw_xy(-p.x, -p.y)))
            .unwrap()
        else {
            panic!("reoriented mixed-unit source")
        };
        for (a, b) in a.endpoints().iter().zip(b.endpoints()) {
            assert_eq!(a.longitude().components(), b.longitude().components());
            assert_eq!(a.latitude().components(), b.latitude().components());
        }
        assert_eq!(
            longitude_delta(&a).components(),
            longitude_delta(&b).components()
        );
        assert_eq!(
            latitude_delta(&a).components(),
            latitude_delta(&b).components()
        );
        let OriginalSphericalCarrier::Minor(next) = east
            .original_spherical_carrier([
                records[0],
                Point::new_raw_xy(records[1].x.next_up(), records[1].y),
            ])
            .unwrap()
        else {
            panic!("the second original incident direction is distinct")
        };
        let separation = longitude_delta(&next)
            .try_subtract(&longitude_delta(&a))
            .unwrap();
        assert!(separation.components().0.is_zero());
        assert_eq!(
            *separation.components().1,
            ExactRational::from_f64(0.3_f64.next_up())
                .try_subtract(&ExactRational::from_f64(0.3))
                .unwrap()
        );
    }
}
