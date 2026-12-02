//! Correlated current-normal cone queries through one existing held map loan.
//!
//! The source owns directed-limit admission and complete enclosure. Native
//! finite visibility and containment in the stronger closed geometric bank are
//! reported separately; neither answer alone issues whole-source orientation.

use super::{CoordinateDomainRelation, CoordinateMapDomain, DomainKind, contains};
use crate::crs::in_core::bounds::latitude;
use crate::crs::space_transform::stages::linear::source_box_input;
use crate::crs::space_transform::stages::path::AngularDomainProfile;
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, ExactRational};

const BINARY64_EXPONENT_MASK: u64 = 0x7FF0_0000_0000_0000;

/// Borrowed authentic rays at the current source primitive's directed limits.
///
/// The issuer must supply a closed positive-minor cone and an enclosure of
/// its actual source-native coordinates. These rays are not original angular
/// or field fractions and must not be reconstructed from published target XY.
/// Completeness and association with the current source remain source duties.
pub(crate) struct CoordinateNormalArc {
    enclosure: Bounds,
    components: [[Interval; 3]; 2],
    evaluation_error: f64,
}

impl CoordinateNormalArc {
    /// Borrow one admitted source primitive without copying or resampling it.
    #[cfg(test)]
    fn from_positive_minor(enclosure: Bounds, rays: &[[f64; 3]; 2]) -> Self {
        Self {
            enclosure,
            components: rays.map(|ray| ray.map(Interval::exact)),
            evaluation_error: 0.0,
        }
    }

    /// Bound the whole positive cone of both original endpoint recipes.
    pub(crate) const fn from_component_bounds(
        enclosure: Bounds,
        components: [[Interval; 3]; 2],
    ) -> Self {
        Self {
            enclosure,
            components,
            evaluation_error: crate::geographic::ORIGINAL_CARRIER_EVALUATION_ANGLE,
        }
    }
}

/// Native-domain facts for one current primitive, independently of its bank.
///
/// No per-arc answer certifies all current geometry, independently positioned
/// fields, a common plane bank or two-dimensional orientation.
/// Answers remain provisional under the issuing loan's held-selection regime;
/// ordinary final request guards still precede publication.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CoordinateNormalArcRelation {
    pub(crate) native_domain: CoordinateDomainRelation,
}

impl CoordinateNormalArcRelation {
    const fn unresolved() -> Self {
        Self {
            native_domain: CoordinateDomainRelation::Unresolved,
        }
    }
}

impl CoordinateMapDomain<'_, '_> {
    /// Relate a complete current normal cone through the SAME captured prefix.
    ///
    /// A successful native-domain answer includes the actual EPS10 allowance
    /// and working preparation arithmetic. It grants neither closed-hemisphere
    /// containment nor a curve/areal geometric bank.
    /// The caller still discharges every loan requirement on complete selected
    /// support and proves each independent field's actual input positioning.
    pub(crate) fn relation_normal_arc(
        &self,
        arc: &CoordinateNormalArc,
    ) -> Result<CoordinateNormalArcRelation> {
        self.check()?;
        if !self
            .covers
            .iter()
            .any(|cover| contains(*cover, arc.enclosure))
            || !arc
                .components
                .iter()
                .flatten()
                .all(|range| range.abs_upper().is_finite())
        {
            return Ok(CoordinateNormalArcRelation::unresolved());
        }
        let DomainKind::Angular { program, key, .. } = &self.kind else {
            return Ok(CoordinateNormalArcRelation::unresolved());
        };
        let Some(path) =
            program.directional_path_with_normals(source_box_input(arc.enclosure), None)?
        else {
            self.check()?;
            return Ok(CoordinateNormalArcRelation::unresolved());
        };
        let Some(domain) = path.angular_domain().filter(|domain| domain.key == *key) else {
            self.check()?;
            return Ok(CoordinateNormalArcRelation::unresolved());
        };
        let (AngularDomainProfile::Orthographic(profile), Some(basis)) =
            (domain.profile, domain.normal_basis)
        else {
            self.check()?;
            return Ok(CoordinateNormalArcRelation::unresolved());
        };
        let center = profile.normal_center();
        let Some(allowance) = profile.normal_allowance() else {
            self.check()?;
            return Ok(CoordinateNormalArcRelation::unresolved());
        };
        let form = basis.view_form(center)?;
        let magnitude = arc
            .components
            .iter()
            .flatten()
            .map(|value| value.abs_upper())
            .fold(0.0, f64::max);
        // One common exact power-of-two scale preserves the native carrier
        // fraction as well as its cone, unlike normalizing endpoints separately.
        let exponent = magnitude.to_bits() & BINARY64_EXPONENT_MASK;
        let scale = if exponent == 0 {
            f64::MIN_POSITIVE
        } else {
            f64::from_bits(exponent)
        };
        let components = arc
            .components
            .map(|ray| ray.map(|range| range.div(Interval::exact(scale))));
        let dots = [
            bounded_dot(&form, &components[0])?,
            bounded_dot(&form, &components[1])?,
        ];
        let rows = basis.rows();
        let prepare = |ray: &[Interval; 3]| -> Result<_> {
            Ok([
                bounded_dot(&rows[0], ray)?,
                bounded_dot(&rows[1], ray)?,
                bounded_dot(&rows[2], ray)?,
            ])
        };
        let prepared = [prepare(&components[0])?, prepare(&components[1])?];
        let Some((norm_lower, norm_upper)) = cone_norm_bounds(&prepared) else {
            self.check()?;
            return Ok(CoordinateNormalArcRelation::unresolved());
        };
        let [first, last] = dots;
        let dot = Interval::from_bounds(
            first.lower().min(last.lower()),
            first.upper().max(last.upper()),
        );
        let normalized = dot.div(Interval::from_bounds(norm_lower, norm_upper));
        // Positive interpolation is conditioned by the primitive's minimum
        // normal length. Preserve underflow in the absolute working error too;
        // a fixed unit-normal margin would be unsound for tiny homogeneous rays
        // or a nearly cancelling cone.
        let error = Interval::exact(basis.roundoff())
            .mul(Interval::exact(magnitude))
            .div(Interval::exact(scale))
            .div(Interval::exact(norm_lower))
            .upper()
            * (center[0].abs() + center[1].abs())
            + 8.0 * latitude::ROUNDING
            + arc.evaluation_error;
        let native = normalized
            .add(Interval::from_bounds(-error, error))
            .add(allowance);
        let native_domain = if native.lower() >= 0.0 {
            CoordinateDomainRelation::Allowed
        } else if native.upper() < 0.0 {
            CoordinateDomainRelation::Excluded
        } else {
            CoordinateDomainRelation::Unresolved
        };
        self.check()?;
        Ok(CoordinateNormalArcRelation { native_domain })
    }
}

#[cfg(test)]
fn exact_dot(coefficients: &[ExactRational; 3], ray: &[f64; 3]) -> Result<ExactRational> {
    let mut dot = ExactRational::zero();
    for (coefficient, coordinate) in coefficients.iter().zip(ray) {
        dot = dot.try_add(&coefficient.try_product(&ExactRational::from_f64(*coordinate))?)?;
    }
    Ok(dot)
}

fn enclosure(value: &ExactRational) -> Result<Interval> {
    let (lower, upper) = value.outward_bounds()?;
    Ok(Interval::from_bounds(lower, upper))
}

fn bounded_dot(form: &[ExactRational; 3], ray: &[Interval; 3]) -> Result<Interval> {
    let mut dot = Interval::exact(0.0);
    for (coefficient, component) in form.iter().zip(ray) {
        dot = dot.add(enclosure(coefficient)?.mul(*component));
    }
    Ok(dot)
}

/// A supporting direction bounds every positive blend away from zero. The
/// direction is merely a proposal; its endpoint dot products are checked on
/// the exact prepared rays, so no rounded normal replaces the primitive.
fn cone_norm_bounds(rays: &[[Interval; 3]; 2]) -> Option<(f64, f64)> {
    let mut rounded = [[0.0_f64; 3]; 2];
    let mut upper = 0.0_f64;
    for (ray, values) in rays.iter().zip(&mut rounded) {
        let mut squared = Interval::exact(0.0);
        for (&range, value) in ray.iter().zip(values) {
            *value = range.lower().midpoint(range.upper());
            squared = squared.add(range.mul(range));
        }
        upper = upper.max(squared.sqrt().upper());
    }
    let scale = rounded.map(|ray| ray.into_iter().map(f64::abs).fold(0.0, f64::max));
    if !scale
        .into_iter()
        .all(|value| value.is_finite() && value > 0.0)
    {
        return None;
    }
    let [[ax, ay, az], [bx, by, bz]] = rounded;
    let [a_scale, b_scale] = scale;
    let support = [
        ax / a_scale + bx / b_scale,
        ay / a_scale + by / b_scale,
        az / a_scale + bz / b_scale,
    ];
    let mut support_squared = Interval::exact(0.0);
    for value in support {
        let value = Interval::exact(value);
        support_squared = support_squared.add(value.mul(value));
    }
    let support_norm = support_squared.sqrt().upper();
    if !support_norm.is_finite() || support_norm <= 0.0 {
        return None;
    }
    let mut lower = f64::INFINITY;
    for ray in rays {
        let mut dot = Interval::exact(0.0);
        for (&coordinate, coefficient) in ray.iter().zip(support) {
            dot = dot.add(coordinate.mul(Interval::exact(coefficient)));
        }
        lower = lower.min(dot.lower());
    }
    let lower = Interval::exact(lower)
        .div(Interval::exact(support_norm))
        .lower();
    (lower > 0.0 && upper.is_finite() && upper >= lower).then_some((lower, upper))
}

#[cfg(test)]
mod tests;
