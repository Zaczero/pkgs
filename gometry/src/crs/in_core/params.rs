//! Param-complete framed projection admission — kernels declare every EPSG
//! operation parameter they consume; offsets live in [`ProjectionFrame`].

use crate::crs::in_core::adjlon;
use crate::crs::in_core::kernel::{DEG_TO_RAD, ProjectionKernel, RAD_TO_DEG};
use crate::crs::{CrsCoordinateOperationInfo, DEGREE_TO_RADIAN, OperationParameterInfo};
use crate::error::Result;
use crate::numeric::AxisScale;

pub(super) const EPS10: f64 = 1.0e-10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::crs) struct EpsgParam {
    pub code: &'static str,
}

pub(super) const fn epsg(code: &'static str) -> EpsgParam {
    EpsgParam { code }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::crs) enum ParamUnit {
    Degrees,
    Metre,
    Unity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::crs) enum Requirement {
    Required,
    Optional,
}

impl Requirement {
    pub(in crate::crs) const fn is_required(self) -> bool {
        matches!(self, Self::Required)
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::crs) enum ParamAction<P: Copy + 'static> {
    Field(fn(&mut P, f64) -> bool),
    Assume { expected: f64, tol: f64 },
}

#[derive(Clone, Copy, Debug)]
pub(in crate::crs) struct ParamSpec<P: Copy + 'static> {
    pub id: EpsgParam,
    pub unit: ParamUnit,
    pub action: ParamAction<P>,
    pub required: Requirement,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::crs) struct FrameSpec {
    pub lon_0: EpsgParam,
    pub x_0: EpsgParam,
    pub y_0: EpsgParam,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::crs) struct MethodSpec {
    pub code: &'static str,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::crs) struct OperationSpec<P: Copy + 'static> {
    pub method: MethodSpec,
    pub frame: FrameSpec,
    pub defaults: P,
    pub params: &'static [ParamSpec<P>],
    pub finalize: fn(P) -> Option<P>,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::crs) struct ProjectionFrame {
    /// Configured geographic origin, retained without a radians round trip.
    pub lon_0_deg: f64,
    pub x_0: f64,
    pub y_0: f64,
    pub axis_scale: AxisScale,
}

impl ProjectionFrame {
    pub(super) const ZERO: Self = Self {
        lon_0_deg: 0.0,
        x_0: 0.0,
        y_0: 0.0,
        axis_scale: AxisScale::IDENTITY,
    };

    /// Subtract degree coordinates before converting their difference to radians.
    ///
    /// Periodic kernels first use the shared angular alias reduction. Literal
    /// kernels retain the supplied travel, including multiple full turns.
    /// This retains small offsets and exact half-turns around a nonzero origin.
    /// Opposing extreme finite degrees can overflow their difference even though
    /// the corresponding radian difference is finite.
    pub(super) fn relative_longitude_radians(&self, longitude: f64, periodic: bool) -> f64 {
        if periodic {
            let axis = crate::geographic::GeographicFrame::crs84().longitude();
            return axis
                .shortest_alias_step(self.lon_0_deg, longitude)
                .expect("framed projection inputs and origin are finite")
                .delta(axis)
                * DEG_TO_RAD;
        }
        let degrees = longitude - self.lon_0_deg;
        if degrees.is_finite() {
            degrees * DEG_TO_RAD
        } else {
            longitude * DEG_TO_RAD - self.lon_0_deg * DEG_TO_RAD
        }
    }

    /// Periodic origin phase for geographic inverse output.
    ///
    /// Reducing before conversion also prevents a huge configured origin from
    /// erasing the inverse kernel's small relative longitude. Signed half-turns
    /// keep the existing positive/negative seam representative.
    pub(super) fn longitude_origin_radians(&self) -> f64 {
        let axis = crate::geographic::GeographicFrame::crs84().longitude();
        axis.shortest_alias_step(0.0, self.lon_0_deg)
            .expect("an admitted projection origin is finite")
            .delta(axis)
            * DEG_TO_RAD
    }
}

pub(super) const fn apply_false_origin(value: f64, false_origin: f64) -> f64 {
    if value == 0.0 && false_origin == 0.0 {
        value
    } else {
        value + false_origin
    }
}

pub(super) const fn set_finite(target: &mut f64, value: f64) -> bool {
    if value.is_finite() {
        *target = value;
        true
    } else {
        false
    }
}

pub(super) const fn set_positive_finite(target: &mut f64, value: f64) -> bool {
    if value.is_finite() && value > 0.0 {
        *target = value;
        true
    } else {
        false
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::crs) struct Projected<K: ProjectionKernel> {
    pub frame: ProjectionFrame,
    pub setup: K::Setup,
}

impl<K: ProjectionKernel> Projected<K> {
    pub(super) const fn with_axis_scale(mut self, axis_scale: AxisScale) -> Self {
        self.frame.axis_scale = axis_scale;
        self
    }

    pub(super) fn forward_xy(&self, lon_deg: f64, lat_deg: f64) -> Result<(f64, f64)> {
        super::validate_geographic_coordinate(lon_deg, lat_deg)?;
        let lam_rel = self
            .frame
            .relative_longitude_radians(lon_deg, K::PERIODIC_LONGITUDE);
        let (x, y) = K::forward_unframed(&self.setup, lam_rel, lat_deg * DEG_TO_RAD)?;
        Ok((
            apply_false_origin(x, self.frame.x_0) * self.frame.axis_scale.inverse(),
            apply_false_origin(y, self.frame.y_0) * self.frame.axis_scale.inverse(),
        ))
    }

    pub(super) fn inverse_xy(&self, x: f64, y: f64) -> Result<(f64, f64)> {
        let (lam_rel, lat_rad) = K::inverse_unframed(
            &self.setup,
            self.frame.axis_scale.unframe(x, self.frame.x_0),
            self.frame.axis_scale.unframe(y, self.frame.y_0),
        )?;
        let lon_deg = adjlon(self.frame.longitude_origin_radians() + lam_rel) * RAD_TO_DEG;
        let lat_deg = lat_rad * RAD_TO_DEG;
        Ok((lon_deg, lat_deg))
    }
}

pub(super) const fn param_field<P: Copy + 'static>(
    id: EpsgParam,
    unit: ParamUnit,
    setter: fn(&mut P, f64) -> bool,
    required: Requirement,
) -> ParamSpec<P> {
    ParamSpec {
        id,
        unit,
        action: ParamAction::Field(setter),
        required,
    }
}

pub(super) const fn param_assume_degrees<P: Copy + 'static>(
    id: EpsgParam,
    expected: f64,
    tol: f64,
    required: Requirement,
) -> ParamSpec<P> {
    ParamSpec {
        id,
        unit: ParamUnit::Degrees,
        action: ParamAction::Assume { expected, tol },
        required,
    }
}

pub(super) const fn param_assume_unity<P: Copy + 'static>(
    id: EpsgParam,
    expected: f64,
    tol: f64,
    required: Requirement,
) -> ParamSpec<P> {
    ParamSpec {
        id,
        unit: ParamUnit::Unity,
        action: ParamAction::Assume { expected, tol },
        required,
    }
}

pub(super) fn admit_projection<K: ProjectionKernel>(
    operation: &CrsCoordinateOperationInfo,
    ellipsoid: super::kernel::Ellipsoid,
) -> Option<Projected<K>> {
    let method = operation.method.as_ref()?;
    let method_code = method.code.as_deref()?;
    let spec = K::SPECS.iter().find(|s| s.method.code == method_code)?;
    admit_projection_spec::<K>(operation, ellipsoid, spec)
}

fn admit_projection_spec<K: ProjectionKernel>(
    operation: &CrsCoordinateOperationInfo,
    ellipsoid: super::kernel::Ellipsoid,
    spec: &OperationSpec<K::MethodParams>,
) -> Option<Projected<K>> {
    let mut values: Vec<(&str, f64)> = Vec::new();
    for param in &operation.parameters {
        let authority = param.authority.as_deref()?;
        let code = param.code.as_deref()?;
        if authority.is_empty() || code.is_empty() {
            return None;
        }
        if values.iter().any(|(c, _)| *c == code) {
            return None;
        }
        let declared_unit = lookup_declared_unit(spec, code)?;
        let reported_unit = classify_param_unit(param)?;
        if declared_unit != reported_unit {
            return None;
        }
        let value = parse_param_value(param, declared_unit)?;
        values.push((code, value));
    }

    let mut frame = ProjectionFrame::ZERO;
    let mut params = spec.defaults;

    for param_spec in spec.params {
        let present = values.iter().find(|(c, _)| *c == param_spec.id.code);
        match param_spec.action {
            ParamAction::Field(setter) => {
                if let Some((_, value)) = present {
                    if !setter(&mut params, *value) {
                        return None;
                    }
                } else if param_spec.required.is_required() {
                    return None;
                }
            },
            ParamAction::Assume { expected, tol } => {
                if let Some((_, value)) = present {
                    if (value - expected).abs() > tol {
                        return None;
                    }
                } else if param_spec.required.is_required() {
                    return None;
                }
            },
        }
    }

    let frame_lon = values
        .iter()
        .find(|(c, _)| *c == spec.frame.lon_0.code)
        .map(|(_, v)| *v);
    let frame_x = values
        .iter()
        .find(|(c, _)| *c == spec.frame.x_0.code)
        .map(|(_, v)| *v);
    let frame_y = values
        .iter()
        .find(|(c, _)| *c == spec.frame.y_0.code)
        .map(|(_, v)| *v);

    frame.lon_0_deg = frame_lon?;
    frame.x_0 = frame_x?;
    frame.y_0 = frame_y?;

    let params = (spec.finalize)(params)?;
    let setup = K::setup(ellipsoid, params).ok()?;
    Some(Projected { frame, setup })
}

fn lookup_declared_unit<P: Copy + 'static>(
    spec: &OperationSpec<P>,
    code: &str,
) -> Option<ParamUnit> {
    if spec.frame.lon_0.code == code {
        return Some(ParamUnit::Degrees);
    }
    if spec.frame.x_0.code == code || spec.frame.y_0.code == code {
        return Some(ParamUnit::Metre);
    }
    spec.params
        .iter()
        .find(|p| p.id.code == code)
        .map(|p| p.unit)
}

fn classify_param_unit(param: &OperationParameterInfo) -> Option<ParamUnit> {
    if param.unit_conversion_factor.is_finite()
        && (param.unit_conversion_factor - DEGREE_TO_RADIAN).abs() <= 1e-12
    {
        return Some(ParamUnit::Degrees);
    }
    if param.unit_conversion_factor.is_finite()
        && param.unit_conversion_factor > 0.0
        && (matches!(param.unit_category.as_deref(), Some("length" | "linear"))
            || param.unit_code.as_deref() == Some("9001"))
    {
        return Some(ParamUnit::Metre);
    }
    if param.unit_conversion_factor.is_finite()
        && (param.unit_conversion_factor - 1.0).abs() <= 1e-9
    {
        if matches!(
            param.unit_category.as_deref(),
            Some("length" | "linear" | "scale" | "unity" | "unitless")
        ) || param.unit_code.as_deref() == Some("9001")
            || param.unit_code.as_deref() == Some("9201")
        {
            return Some(
                if matches!(param.unit_category.as_deref(), Some("length" | "linear"))
                    || param.unit_code.as_deref() == Some("9001")
                {
                    ParamUnit::Metre
                } else {
                    ParamUnit::Unity
                },
            );
        }
        return Some(ParamUnit::Metre);
    }
    None
}

pub(in crate::crs) fn parse_param_value(
    param: &OperationParameterInfo,
    unit: ParamUnit,
) -> Option<f64> {
    if !param.value.is_finite() {
        return None;
    }
    let value = match unit {
        ParamUnit::Degrees
            if param.unit_conversion_factor.to_bits() == DEGREE_TO_RADIAN.to_bits() =>
        {
            // Already-degree parameters retain their configured center instead
            // of acquiring a radians round-trip error before kernel admission.
            param.value
        },
        ParamUnit::Degrees => param.value * param.unit_conversion_factor / DEGREE_TO_RADIAN,
        ParamUnit::Metre | ParamUnit::Unity => param.value * param.unit_conversion_factor,
    };
    value.is_finite().then_some(value)
}

#[cfg(test)]
mod tests {
    use super::super::kernel::Ellipsoid;
    use super::super::tmerc::Tmerc;
    use super::*;
    use crate::crs::MethodInfo;

    #[derive(Clone, Copy)]
    struct IdentityKernel;

    impl ProjectionKernel for IdentityKernel {
        const PERIODIC_LONGITUDE: bool = false;
        type Setup = ();
        type MethodParams = ();

        const SPECS: &'static [OperationSpec<Self::MethodParams>] = &[];

        fn setup(_ellipsoid: Ellipsoid, _params: Self::MethodParams) -> Result<Self::Setup> {
            Ok(())
        }

        fn forward_unframed(
            _setup: &Self::Setup,
            longitude: f64,
            latitude: f64,
        ) -> Result<(f64, f64)> {
            Ok((longitude, latitude))
        }

        fn inverse_unframed(_setup: &Self::Setup, x: f64, y: f64) -> Result<(f64, f64)> {
            Ok((x, y))
        }
    }

    fn degree(authority: &str, code: &str, value: f64) -> OperationParameterInfo {
        param(authority, code, value, DEGREE_TO_RADIAN, None, None)
    }

    fn grs80() -> Ellipsoid {
        Ellipsoid::from_a_f(6_378_137.0, 1.0 / 298.257_222_101)
    }

    fn metre(authority: &str, code: &str, value: f64) -> OperationParameterInfo {
        param(authority, code, value, 1.0, Some("9001"), Some("linear"))
    }

    fn param(
        authority: &str,
        code: &str,
        value: f64,
        unit_conversion_factor: f64,
        unit_code: Option<&str>,
        unit_category: Option<&str>,
    ) -> OperationParameterInfo {
        OperationParameterInfo {
            name: None,
            authority: Some(authority.to_owned()),
            code: Some(code.to_owned()),
            value,
            value_string: None,
            unit_conversion_factor,
            unit_name: None,
            unit_authority: None,
            unit_code: unit_code.map(str::to_owned),
            unit_category: unit_category.map(str::to_owned),
        }
    }

    fn tmerc_operation(parameters: Vec<OperationParameterInfo>) -> CrsCoordinateOperationInfo {
        CrsCoordinateOperationInfo {
            name: None,
            definition: None,
            description: None,
            accuracy: None,
            has_inverse: false,
            has_ballpark_transformation: false,
            requires_coordinate_epoch: false,
            instantiable: true,
            method: Some(MethodInfo {
                name: None,
                authority: Some("EPSG".to_owned()),
                code: Some("9807".to_owned()),
            }),
            parameters,
            grids: Vec::new(),
            steps: Vec::new(),
            area_of_use: None,
        }
    }

    fn unity(authority: &str, code: &str, value: f64) -> OperationParameterInfo {
        param(authority, code, value, 1.0, Some("9201"), Some("scale"))
    }

    #[test]
    fn non_metre_zero_origin_frame_preserves_signed_zero() {
        let scale = AxisScale::from_unit_to_metre(0.304_800_609_601_219_24).unwrap();
        let projected = Projected::<IdentityKernel> {
            frame: ProjectionFrame::ZERO,
            setup: (),
        }
        .with_axis_scale(scale);
        let (x, y) = projected.forward_xy(-0.0, -0.0).unwrap();
        assert_eq!(x.to_bits(), (-0.0_f64).to_bits());
        assert_eq!(y.to_bits(), (-0.0_f64).to_bits());
    }

    #[test]
    fn framed_longitude_keeps_an_exact_half_turn_and_extreme_finite_range() {
        let mut projected = Projected::<IdentityKernel> {
            frame: ProjectionFrame {
                lon_0_deg: 10.0,
                ..ProjectionFrame::ZERO
            },
            setup: (),
        };
        assert_eq!(
            projected.forward_xy(-170.0, 0.0).unwrap().0,
            -std::f64::consts::PI,
        );
        projected.frame.lon_0_deg = -f64::MAX;
        assert!(projected.forward_xy(f64::MAX, 0.0).unwrap().0.is_finite());
    }

    #[test]
    fn degree_parameters_keep_their_declared_projection_centers() {
        for value in [10.0, 52.0, 89.999_999_999, -0.0] {
            let parameter = degree("EPSG", "8801", value);
            assert_eq!(
                parse_param_value(&parameter, ParamUnit::Degrees)
                    .unwrap()
                    .to_bits(),
                value.to_bits(),
            );
        }
    }

    #[test]
    fn inverse_frame_keeps_relative_longitude_at_a_huge_periodic_origin() {
        let projected = Projected::<IdentityKernel> {
            frame: ProjectionFrame {
                lon_0_deg: 1.0e308,
                ..ProjectionFrame::ZERO
            },
            setup: (),
        };
        // The native degree remainder is296: adding20 degrees gives316=-44.
        let (longitude, latitude) = projected.inverse_xy(20.0_f64.to_radians(), 0.0).unwrap();
        assert!((longitude + 44.0).abs() < 1.0e-12);
        assert_eq!(latitude, 0.0);
    }

    #[test]
    fn set_finite_preserves_bits_and_rejects_nonfinite_without_mutation() {
        for value in [0.0, -0.0, 1.25, -2.5] {
            let mut target = 7.25;
            assert!(set_finite(&mut target, value));
            assert_eq!(target.to_bits(), value.to_bits());
        }
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut target: f64 = 7.25;
            let initial = target.to_bits();
            assert!(!set_finite(&mut target, value));
            assert_eq!(target.to_bits(), initial);
        }
    }

    #[test]
    fn set_positive_finite_preserves_bits_and_rejects_nonpositive_without_mutation() {
        for value in [f64::from_bits(1), 1.25, f64::MAX] {
            let mut target = 7.25;
            assert!(set_positive_finite(&mut target, value));
            assert_eq!(target.to_bits(), value.to_bits());
        }
        for value in [0.0, -0.0, -1.25, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut target: f64 = 7.25;
            let initial = target.to_bits();
            assert!(!set_positive_finite(&mut target, value));
            assert_eq!(target.to_bits(), initial);
        }
    }

    #[test]
    fn tmerc_admission_accepts_complete_operation_and_matches_forward() {
        let operation = tmerc_operation(vec![
            degree("EPSG", "8801", 42.5),
            degree("EPSG", "8802", -72.5),
            unity("EPSG", "8805", 0.999_964_286),
            metre("EPSG", "8806", 500_000.0),
            metre("EPSG", "8807", 0.0),
        ]);
        let projected = admit_projection::<Tmerc>(&operation, grs80())
            .expect("complete Transverse Mercator operation must admit");
        let (x, y) = projected.forward_xy(-72.5, 43.0).unwrap();
        assert!((x - 500_000.0).abs() < 1e-3, "x={x}");
        assert!((y - 55_541.950_175_844_83).abs() < 1e-3, "y={y}");
    }

    #[test]
    fn tmerc_admission_rejects_duplicate_parameter_code() {
        let operation = tmerc_operation(vec![
            degree("EPSG", "8801", 42.5),
            degree("EPSG", "8802", -72.5),
            degree("ESRI", "8802", -71.5),
            unity("EPSG", "8805", 0.999_964_286),
            metre("EPSG", "8806", 500_000.0),
            metre("EPSG", "8807", 0.0),
        ]);
        assert!(
            admit_projection::<Tmerc>(&operation, grs80()).is_none(),
            "duplicate parameter code must refuse admission"
        );
    }

    #[test]
    fn tmerc_admission_rejects_empty_authority() {
        let operation = tmerc_operation(vec![
            degree("EPSG", "8801", 42.5),
            degree("", "8802", -72.5),
            unity("EPSG", "8805", 0.999_964_286),
            metre("EPSG", "8806", 500_000.0),
            metre("EPSG", "8807", 0.0),
        ]);
        assert!(
            admit_projection::<Tmerc>(&operation, grs80()).is_none(),
            "empty parameter authority must refuse admission"
        );
    }

    #[test]
    fn tmerc_admission_rejects_missing_frame_parameter() {
        let operation = tmerc_operation(vec![
            degree("EPSG", "8801", 42.5),
            degree("EPSG", "8802", -72.5),
            unity("EPSG", "8805", 0.999_964_286),
            metre("EPSG", "8806", 500_000.0),
        ]);
        assert!(
            admit_projection::<Tmerc>(&operation, grs80()).is_none(),
            "missing false northing must refuse admission"
        );
    }

    #[test]
    fn tmerc_admission_rejects_unit_mismatch() {
        let operation = tmerc_operation(vec![
            metre("EPSG", "8801", 42.5),
            degree("EPSG", "8802", -72.5),
            unity("EPSG", "8805", 0.999_964_286),
            metre("EPSG", "8806", 500_000.0),
            metre("EPSG", "8807", 0.0),
        ]);
        assert!(
            admit_projection::<Tmerc>(&operation, grs80()).is_none(),
            "degree parameter reported as metre must refuse admission"
        );
    }

    #[test]
    fn tmerc_admission_rejects_unknown_parameter_code() {
        let operation = tmerc_operation(vec![
            degree("EPSG", "8801", 42.5),
            degree("EPSG", "8802", -72.5),
            unity("EPSG", "8805", 0.999_964_286),
            metre("EPSG", "8806", 500_000.0),
            metre("EPSG", "8807", 0.0),
            degree("EPSG", "8811", 44.0),
        ]);
        assert!(
            admit_projection::<Tmerc>(&operation, grs80()).is_none(),
            "undeclared parameter code must refuse admission"
        );
    }
}
