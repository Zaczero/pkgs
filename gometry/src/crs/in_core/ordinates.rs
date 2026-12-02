//! Owned scalar geometry evaluation from qualified fixed Mercator executors.
//!
//! Retained station clocks own the selected constructor's pure math and framing.
//! They do not retain a request, select an operation or certify source incidence.

use std::sync::Arc;

use proj_sys::scalar_wrapper_kind as wrapper;

use super::params::{Projected, apply_false_origin};
use super::webmerc::{self, WebMerc};
use super::{InCoreStep, InCoreTransform, ProjSetup};
use crate::crs::ProjDirection;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::GeometryErrorKind;

/// Immutable latitude/northing evaluation of an actually selected fixed map.
///
/// Latitude is Greenwich geodetic degrees and Y uses the captured projected
/// frame's units and false origin. Both numerical directions remain available
/// after the issuing request ends; [`Self::direction`] identifies that request's
/// direction. These are rounded scalar geometry evaluations, not inverse
/// incidence, whole-source domain, common-bank or independent-field evidence.
#[derive(Clone, Debug)]
pub(crate) struct FixedMercatorOrdinates {
    profile: Profile,
    direction: ProjDirection,
}

/// Preserve each actual numerical body instead of reconstructing one from another.
#[derive(Clone, Debug)]
enum Profile {
    /// The actual raw local executor, including its signed-zero arithmetic.
    Raw,
    /// The actual local kernel and its admitted projected frame.
    Framed(Projected<WebMerc>),
    /// One captured native constructor and immutable scalar framing data.
    Native(Arc<NativeMercatorOrdinates>),
}

/// One required actual constructor between its two ordered scalar frame rules.
#[derive(Debug)]
struct NativeMercatorOrdinates {
    /// Geographic endpoint axes in this request, converted to/from geodetic degrees.
    geographic: GeographicFrame,
    /// Actual scalar rules before the constructor in the request direction.
    before: Box<[MercatorScalarStep]>,
    /// Required paired native body, including its own plane framing arithmetic.
    math: NativeMercatorMath,
    /// Actual scalar rules after the constructor in the request direction.
    after: Box<[MercatorScalarStep]>,
}

/// Immutable callback-qualified Mercator body and its actual native frame.
///
/// This is scalar numerical data, with no native object, context or invocation.
#[derive(Clone, Copy)]
pub(in crate::crs) struct NativeMercatorMath(proj_sys::GometryProjMercator);

impl std::fmt::Debug for NativeMercatorMath {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NativeMercatorMath")
            .field("eccentricity", &self.0.eccentricity)
            .field("scale", &self.0.scale)
            .field("ellipsoidal", &self.0.ellipsoidal)
            .finish_non_exhaustive()
    }
}

impl NativeMercatorMath {
    /// Admit only fully initialized finite data from the matching callback owner.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjMercator) -> Option<Self> {
        let positive = [
            raw.scale,
            raw.semi_major,
            raw.inverse_semi_major,
            raw.to_metre,
            raw.from_metre,
        ];
        (positive
            .into_iter()
            .all(|value| value.is_finite() && value > 0.0)
            && raw.false_y.is_finite()
            && (0.0..1.0).contains(&raw.eccentricity)
            && matches!(raw.ellipsoidal, 0 | 1)
            && matches!(raw.skip_forward_finalize, 0 | 1)
            && matches!(raw.skip_inverse_prepare, 0 | 1))
        .then_some(Self(raw))
    }

    /// Actual normalized callback multiplier, before native plane framing.
    pub(in crate::crs) const fn scale(self) -> f64 {
        self.0.scale
    }

    /// Actual callback eccentricity; a spherical callback retains zero.
    pub(in crate::crs) const fn eccentricity(self) -> f64 {
        self.0.eccentricity
    }

    /// Forward maps native radians to framed Y; inverse maps that Y to radians.
    fn ordinate(self, value: f64, forward: bool) -> Result<f64> {
        let mut out = 0.0;
        // SAFETY: the profile owns scalar data only, and out is exclusively
        // writable throughout the synchronous pure mathematical call.
        let status = unsafe {
            proj_sys::gometry_proj_mercator_ordinate(
                self.0,
                if forward { 1 } else { -1 },
                value,
                &raw mut out,
            )
        };
        if status == 0 {
            finite(out)
        } else if u32::try_from(status).ok()
            == Some(proj_sys::PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN)
        {
            Err(GeometryErrorKind::projection_domain(
                "ordinate is outside the captured Mercator scalar domain",
            ))
        } else {
            Err(GeometryErrorKind::projection(format!(
                "captured Mercator inverse scalar failed with native error {status}"
            )))
        }
    }
}

/// One copied ordinary or canonical-quantum native unit rule.
#[derive(Clone, Copy)]
pub(in crate::crs) struct MercatorScalarUnit(proj_sys::GometryProjScalarUnit);

impl std::fmt::Debug for MercatorScalarUnit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MercatorScalarUnit")
            .field("factor", &self.0.factor)
            .field("mode", &self.0.mode)
            .finish_non_exhaustive()
    }
}

impl MercatorScalarUnit {
    /// Copy an actual unit rule without retaining its time-name pointers.
    pub(in crate::crs) fn capture(
        factor: f64,
        quantum_in: f64,
        quantum_out: f64,
        mode: i32,
    ) -> Option<Self> {
        let quanta = [quantum_in, quantum_out]
            .into_iter()
            .all(|value| value.is_finite() && value > 0.0);
        let provided = match mode {
            0 => factor.is_finite() && factor != 0.0,
            1 | 2 => factor.is_finite() && factor > 0.0 && quanta,
            // The normalized native algorithm does not use the rounded factor.
            3 => quanta,
            _ => false,
        };
        provided.then_some(Self(proj_sys::GometryProjScalarUnit {
            factor,
            quantum_in,
            quantum_out,
            mode,
        }))
    }
}

/// One provided native wrapper, retaining its arithmetic order and domain guard.
#[derive(Clone, Copy)]
pub(in crate::crs) struct MercatorScalarWrapper(proj_sys::GometryProjScalarWrapper);

impl std::fmt::Debug for MercatorScalarWrapper {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MercatorScalarWrapper")
            .field("kind", &self.0.kind)
            .field("first_scale", &self.0.first_scale)
            .field("offset", &self.0.offset)
            .field("last_scale", &self.0.last_scale)
            .finish()
    }
}

impl MercatorScalarWrapper {
    /// Copy the native switch's provided kind and the actual selected axis data.
    pub(in crate::crs) fn capture(
        kind: i32,
        frame: &proj_sys::GometryProjStageFrame,
        lane: usize,
    ) -> Option<Self> {
        let offset = match lane {
            0 => frame.false_x,
            1 => frame.false_y,
            _ => return None,
        };
        let [first_scale, offset, last_scale] = match kind {
            wrapper::IDENTITY | wrapper::FORWARD_GUARD | wrapper::INVERSE_GUARD => [1.0, 0.0, 1.0],
            wrapper::FINALIZE_PROJECTED => [1.0, offset, frame.from_metre],
            wrapper::FINALIZE_CLASSIC => [frame.semi_major, offset, frame.from_metre],
            wrapper::PREPARE_PROJECTED => [frame.to_metre, offset, 1.0],
            wrapper::PREPARE_CLASSIC => [frame.to_metre, offset, frame.inverse_semi_major],
            _ => return None,
        };
        (offset.is_finite()
            && [first_scale, last_scale]
                .into_iter()
                .all(|value| value.is_finite() && value > 0.0))
        .then_some(Self(proj_sys::GometryProjScalarWrapper {
            kind,
            first_scale,
            offset,
            last_scale,
        }))
    }

    fn evaluate(self, value: f64) -> Result<f64> {
        let mut out = 0.0;
        // SAFETY: capture admits the native kind and its used coefficients;
        // out is exclusively writable through this synchronous pure call.
        let status = unsafe { proj_sys::gometry_proj_scalar_wrapper(self.0, value, &raw mut out) };
        if status == 0 {
            Ok(out)
        } else if self.0.kind == wrapper::FORWARD_GUARD
            && u32::try_from(status).ok() == Some(proj_sys::PROJ_ERR_COORD_TRANSFM_INVALID_COORD)
        {
            Err(GeometryErrorKind::NonFiniteCoordinate.into())
        } else if u32::try_from(status).ok()
            == Some(proj_sys::PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN)
        {
            Err(GeometryErrorKind::projection_domain(
                "ordinate is outside the captured native wrapper domain",
            ))
        } else {
            Err(GeometryErrorKind::projection(format!(
                "captured native scalar wrapper failed with error {status}"
            )))
        }
    }
}

/// One actual scalar framing rule, without projection dispatch or native owners.
#[derive(Clone, Copy, Debug)]
pub(in crate::crs) enum MercatorScalarStep {
    /// One actual unit conversion, with its direction in the captured request.
    Unit {
        /// Pure coefficients of the matching native unit algorithm.
        unit: MercatorScalarUnit,
        /// True for the native forward rule; opposite evaluation uses its inverse.
        forward: bool,
    },
    /// Actual axis multiplication by positive or negative one.
    Sign(i32),
    /// Actual phase rules on this side of a kernel; they need not be inverses.
    Wrapper {
        requested: MercatorScalarWrapper,
        opposite: MercatorScalarWrapper,
    },
}

impl MercatorScalarStep {
    /// Omit a pair only when neither actual traversal performs scalar work.
    pub(in crate::crs) const fn wrapper(
        requested: MercatorScalarWrapper,
        opposite: MercatorScalarWrapper,
    ) -> Option<Self> {
        if requested.0.kind == wrapper::IDENTITY && opposite.0.kind == wrapper::IDENTITY {
            None
        } else {
            Some(Self::Wrapper {
                requested,
                opposite,
            })
        }
    }

    fn evaluate(self, value: f64, reverse: bool) -> Result<f64> {
        match self {
            Self::Unit { unit, forward } => Ok(proj_sys::gometry_proj_scalar_unit(
                unit.0,
                if forward ^ reverse { 1 } else { -1 },
                value,
            )),
            Self::Sign(sign) => Ok(f64::from(sign) * value),
            Self::Wrapper {
                requested,
                opposite,
            } => {
                let rule = if reverse { opposite } else { requested };
                rule.evaluate(value)
            },
        }
    }
}

impl InCoreTransform {
    /// Copy only an existing one-step, data-free Mercator operation.
    ///
    /// Compositions, including a projected geographic middle, deliberately do
    /// not inherit this separable ordinate law.
    pub(in crate::crs) fn fixed_mercator_ordinates(&self) -> Option<FixedMercatorOrdinates> {
        let (profile, direction) = match self {
            Self::RawWebMercatorForward => (Profile::Raw, ProjDirection::Forward),
            Self::RawWebMercatorInverse => (Profile::Raw, ProjDirection::Inverse),
            Self::One(InCoreStep::Forward(ProjSetup::WebMercator(projected))) => {
                (Profile::Framed(*projected), ProjDirection::Forward)
            },
            Self::One(InCoreStep::Inverse(ProjSetup::WebMercator(projected))) => {
                (Profile::Framed(*projected), ProjDirection::Inverse)
            },
            Self::One(_) | Self::Two { .. } => return None,
        };
        Some(FixedMercatorOrdinates { profile, direction })
    }
}

impl FixedMercatorOrdinates {
    /// Own one qualified captured constructor's complete scalar framing.
    ///
    /// Rules surround the required constructor in actual request order.
    /// `direction` identifies its body direction; native phase rules and
    /// auxiliary completeness qualify both traversals without a native owner.
    pub(in crate::crs) fn from_native(
        geographic: GeographicFrame,
        before: Vec<MercatorScalarStep>,
        math: NativeMercatorMath,
        after: Vec<MercatorScalarStep>,
        direction: ProjDirection,
    ) -> Self {
        Self {
            profile: Profile::Native(Arc::new(NativeMercatorOrdinates {
                geographic,
                before: before.into(),
                math,
                after: after.into(),
            })),
            direction,
        }
    }

    /// Direction of the actual request from which these coefficients were copied.
    pub(crate) const fn direction(&self) -> ProjDirection {
        self.direction
    }

    /// Whether increasing geodetic latitude increases the captured projected Y.
    ///
    /// This follows actual scalar unit/sign rules, not a sampled derivative.
    /// It supplies no two-dimensional bank or original-source correspondence.
    pub(crate) fn latitude_increases_y(&self) -> bool {
        let Profile::Native(profile) = &self.profile else {
            return true;
        };
        let mut sign = profile.geographic.latitude_orientation_sign();
        for step in profile.before.iter().chain(profile.after.iter()) {
            sign *= match step {
                MercatorScalarStep::Unit { unit, .. } => {
                    if unit.0.mode == 3 {
                        1.0
                    } else {
                        unit.0.factor.signum()
                    }
                },
                MercatorScalarStep::Sign(sign) => f64::from(*sign),
                MercatorScalarStep::Wrapper { .. } => 1.0,
            };
        }
        sign > 0.0
    }

    /// Evaluate finite latitude in degrees in the captured projected Y frame.
    ///
    /// The actual Mercator body rejects represented poles and out-of-domain
    /// latitudes. Nonfinite input or final framed overflow is an error. No
    /// longitude, height, time or other source-field meaning is inferred.
    pub(crate) fn latitude_to_y(&self, latitude: f64) -> Result<f64> {
        let y = match &self.profile {
            Profile::Raw => {
                webmerc::forward_latitude_degrees(webmerc::WGS84_WEB_MERCATOR.setup, latitude)?
            },
            Profile::Framed(projected) => {
                super::validate_geographic_coordinate(projected.frame.lon_0_deg, latitude)?;
                let y = webmerc::forward_latitude_degrees(projected.setup, latitude)?;
                apply_false_origin(y, projected.frame.y_0) * projected.frame.axis_scale.inverse()
            },
            Profile::Native(profile) => {
                let (_, native) = profile
                    .geographic
                    .xy_from_geodesic_unwrapped(0.0, latitude)
                    .map_err(|error| GeometryErrorKind::projection_domain(error.to_string()))?;
                self.native_ordinate(profile, native, true)?
            },
        };
        finite(y)
    }

    /// Evaluate finite projected Y as latitude in degrees using the same profile.
    ///
    /// Native inverse saturation at a represented pole is preserved. That
    /// finite numerical value does not establish a regular geometry bank or
    /// promise that forwarding it can recover an extreme input Y.
    pub(crate) fn y_to_latitude(&self, y: f64) -> Result<f64> {
        finite(y)?;
        let latitude = match &self.profile {
            Profile::Raw => webmerc::inverse_y_degrees(webmerc::WGS84_WEB_MERCATOR.setup, y),
            Profile::Framed(projected) => webmerc::inverse_y_degrees(
                projected.setup,
                projected.frame.axis_scale.unframe(y, projected.frame.y_0),
            ),
            Profile::Native(profile) => {
                let native = self.native_ordinate(profile, y, false)?;
                profile
                    .geographic
                    .to_geodesic_latitude(native)
                    .map_err(|error| GeometryErrorKind::projection_domain(error.to_string()))?
            },
        };
        finite(latitude)
    }

    fn native_ordinate(
        &self,
        profile: &NativeMercatorOrdinates,
        mut value: f64,
        to_projected: bool,
    ) -> Result<f64> {
        let reverse = to_projected != (self.direction == ProjDirection::Forward);
        if reverse {
            for step in profile.after.iter().rev() {
                value = step.evaluate(value, true)?;
            }
            value = profile.math.ordinate(value, to_projected)?;
            for step in profile.before.iter().rev() {
                value = step.evaluate(value, true)?;
            }
        } else {
            for step in &profile.before {
                value = step.evaluate(value, false)?;
            }
            value = profile.math.ordinate(value, to_projected)?;
            for step in &profile.after {
                value = step.evaluate(value, false)?;
            }
        }
        finite(value)
    }
}

fn finite(value: f64) -> Result<f64> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(GeometryErrorKind::NonFiniteCoordinate.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::in_core::params::ProjectionFrame;
    use crate::crs::in_core::transform_in_core_xy_batch;
    use crate::numeric::AxisScale;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native scalar wrapper arithmetic")]
    fn native_wrappers_distinguish_projected_and_classic_arithmetic() {
        for (kind, last_scale, expected) in [
            (wrapper::FINALIZE_PROJECTED, 0.5, 3.5),
            (wrapper::FINALIZE_CLASSIC, 0.5, 5.5),
            (wrapper::PREPARE_PROJECTED, 0.25, 5.0),
            (wrapper::PREPARE_CLASSIC, 0.25, 1.25),
        ] {
            let rule = MercatorScalarWrapper(proj_sys::GometryProjScalarWrapper {
                kind,
                first_scale: 2.0,
                offset: 3.0,
                last_scale,
            });
            assert_eq!(rule.evaluate(4.0).unwrap(), expected, "native kind {kind}");
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native scalar wrapper arithmetic")]
    fn native_wrapper_phases_keep_zero_arithmetic_and_directional_guards() {
        let rule = |kind| {
            MercatorScalarWrapper(proj_sys::GometryProjScalarWrapper {
                kind,
                first_scale: 1.0,
                offset: 0.0,
                last_scale: 1.0,
            })
        };
        let step =
            MercatorScalarStep::wrapper(rule(wrapper::FINALIZE_PROJECTED), rule(wrapper::IDENTITY))
                .unwrap();
        assert_eq!(
            step.evaluate(-0.0, false).unwrap().to_bits(),
            0.0_f64.to_bits()
        );
        assert_eq!(
            step.evaluate(-0.0, true).unwrap().to_bits(),
            (-0.0_f64).to_bits()
        );
        assert!(
            MercatorScalarStep::wrapper(rule(wrapper::IDENTITY), rule(wrapper::IDENTITY)).is_none()
        );
        assert!(matches!(
            rule(wrapper::FORWARD_GUARD)
                .evaluate(f64::INFINITY)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::NonFiniteCoordinate)
        ));
        assert_eq!(
            rule(wrapper::FORWARD_GUARD)
                .evaluate(f64::NEG_INFINITY)
                .unwrap(),
            f64::NEG_INFINITY
        );
        for kind in [
            wrapper::INVERSE_GUARD,
            wrapper::PREPARE_PROJECTED,
            wrapper::PREPARE_CLASSIC,
        ] {
            assert!(matches!(
                rule(kind).evaluate(f64::INFINITY).unwrap_err().kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
            ));
            assert_eq!(
                rule(kind).evaluate(f64::NEG_INFINITY).unwrap(),
                f64::NEG_INFINITY,
                "native negative overflow remains available to inverse saturation"
            );
        }
    }

    #[test]
    fn owned_framed_ordinates_share_actual_units_false_origin_and_inverse_order() {
        let projected = Projected {
            frame: ProjectionFrame {
                lon_0_deg: 17.0,
                x_0: 43.0,
                y_0: -271.0,
                axis_scale: AxisScale::from_unit_to_metre(1000.0).unwrap(),
            },
            setup: webmerc::WGS84_WEB_MERCATOR.setup,
        };
        let forward = InCoreTransform::One(InCoreStep::Forward(ProjSetup::WebMercator(projected)));
        let inverse = InCoreTransform::One(InCoreStep::Inverse(ProjSetup::WebMercator(projected)));
        let forward_law = forward.fixed_mercator_ordinates().unwrap();
        let inverse_law = inverse.fixed_mercator_ordinates().unwrap();
        let mut x = [20.0, -40.0, 170.0];
        let mut y = [-0.0, 31.0, -76.0];
        let latitudes = y;
        transform_in_core_xy_batch(&forward, &mut x, &mut y).unwrap();
        // R·ln(tan(π/4 + phi/2)) with false northing -271 m, then km.
        // Compare both executors to the same analytic values, not the bits
        // of two independent transcendental evaluations. Use the family's
        // evaluation envelope in the corresponding units.
        let reference = [-0.271, 3_632.478_143_384_427, -13_377.290_784_465_118];
        for ((latitude, batch), expected) in latitudes.into_iter().zip(y).zip(reference) {
            let scalar = forward_law.latitude_to_y(latitude).unwrap();
            if latitude == 0.0 {
                assert_eq!(scalar.to_bits(), batch.to_bits());
            }
            let radius_km = 6378.137;
            let margin =
                super::super::bounds::conformal::evaluation_margin((expected + 0.271) / radius_km)
                    * radius_km;
            assert!((scalar - expected).abs() <= margin && (batch - expected).abs() <= margin);
        }
        let projected_y = y;
        transform_in_core_xy_batch(&inverse, &mut x, &mut y).unwrap();
        let margin =
            super::super::bounds::conformal::evaluation_margin(std::f64::consts::FRAC_PI_2)
                .to_degrees();
        for ((projected_y, batch), latitude) in projected_y.into_iter().zip(y).zip(latitudes) {
            let scalar = inverse_law.y_to_latitude(projected_y).unwrap();
            assert!((scalar - latitude).abs() <= margin && (batch - latitude).abs() <= margin);
        }
        assert_eq!(forward_law.latitude_to_y(0.0).unwrap(), -0.271);
    }

    #[test]
    fn framed_mercator_inverse_keeps_finite_pole_saturation_after_scale_overflow() {
        let projected = Projected {
            frame: ProjectionFrame {
                lon_0_deg: 17.0,
                x_0: 43.0,
                y_0: -271.0,
                axis_scale: AxisScale::from_unit_to_metre(1000.0).unwrap(),
            },
            setup: webmerc::WGS84_WEB_MERCATOR.setup,
        };
        let inverse = InCoreTransform::One(InCoreStep::Inverse(ProjSetup::WebMercator(projected)));
        let law = inverse.fixed_mercator_ordinates().unwrap();
        let mut x = [0.043, 0.043];
        let mut y = [f64::MAX, -f64::MAX];
        transform_in_core_xy_batch(&inverse, &mut x, &mut y).unwrap();
        assert_eq!(y, [90.0, -90.0]);
        assert_eq!(law.y_to_latitude(f64::MAX).unwrap(), 90.0);
        assert_eq!(law.y_to_latitude(-f64::MAX).unwrap(), -90.0);
        for nonfinite in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(matches!(
                law.y_to_latitude(nonfinite).unwrap_err().kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::NonFiniteCoordinate)
            ));
        }
    }
}
