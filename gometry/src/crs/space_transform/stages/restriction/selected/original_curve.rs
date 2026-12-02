//! Original angular-carrier rank through one held normal projection.
//!
//! Source-owned original expressions define the carrier plane. This loan
//! establishes its curve-only injection, independently of current-use domain,
//! two-dimensional orientation, areal support and original field positioning.

use super::{CoordinateCredit, CoordinateMapDomain, DomainKind};
use crate::crs::in_core::bounds::sin_cos_bounds;
use crate::crs::space_transform::stages::linear::source_box_input;
use crate::crs::space_transform::stages::path::AngularDomainProfile;
use crate::error::Result;
use crate::geographic::spherical_angles::{
    OriginalSphericalAngle, OriginalSphericalPair, OriginalSphericalSite,
};
use crate::geometry::ExactRational;
use crate::geometry::interval::Interval;

impl CoordinateMapDomain<'_, '_> {
    /// Check a curve-only bank for this original angular carrier on the SAME loan.
    ///
    /// A nonzero enclosed determinant of the actual two-row normal projection
    /// on the original carrier plane proves injection, including an ellipsoidal
    /// orthographic map's positive homogeneous quadratic normalization.
    /// Native prefix/suffix, occurrence, invocation and complete-use framing come from this
    /// SAME loan. Actual domain is separately admitted on every current use.
    /// Independent field loans do not issue this geometric bank.
    /// `false` leaves rank/capability unresolved; it is not source exclusion.
    /// The source owner identifies these original physical angles with the
    /// carrier in this loan's input frame; a retained root from another mapping
    /// does not by itself establish that current-locus correspondence.
    ///
    /// The caller retains complete current-source correspondence. This check
    /// grants no native domain, surface orientation or field admission.
    pub(crate) fn has_original_spherical_curve_bank(
        &self,
        carrier: &OriginalSphericalPair,
    ) -> Result<bool> {
        self.check()?;
        if matches!(self.credit, CoordinateCredit::Field) {
            return Ok(false);
        }
        let DomainKind::Angular { program, key, .. } = &self.kind else {
            return Ok(false);
        };
        let mut original = [[Interval::exact(0.0); 3]; 2];
        for (site, normal) in carrier.endpoints().iter().zip(&mut original) {
            let Some(direction) = original_direction(site)? else {
                self.check()?;
                return Ok(false);
            };
            *normal = direction;
        }
        for &bounds in &self.covers {
            let Some(path) =
                program.directional_path_with_normals(source_box_input(bounds), None)?
            else {
                self.check()?;
                return Ok(false);
            };
            let Some(domain) = path.angular_domain().filter(|domain| domain.key == *key) else {
                self.check()?;
                return Ok(false);
            };
            let (AngularDomainProfile::Orthographic(profile), Some(basis)) =
                (domain.profile, domain.normal_basis)
            else {
                self.check()?;
                return Ok(false);
            };
            let [x, y] = profile.original_curve_rows()?;
            let x = basis.linear_form(x)?;
            let y = basis.linear_form(y)?;
            let [a, b] = original;
            let [ax, ay, bx, by] = [
                form_range(&x, a)?,
                form_range(&y, a)?,
                form_range(&x, b)?,
                form_range(&y, b)?,
            ];
            let determinant = ax.mul(by).sub(bx.mul(ay));
            if determinant.contains_zero()
                || !determinant.lower().is_finite()
                || !determinant.upper().is_finite()
            {
                self.check()?;
                return Ok(false);
            }
        }
        self.check()?;
        Ok(true)
    }
}

fn original_direction(site: &OriginalSphericalSite) -> Result<Option<[Interval; 3]>> {
    let (Some(longitude), Some(latitude)) = (
        angle_range(site.longitude())?,
        angle_range(site.latitude())?,
    ) else {
        return Ok(None);
    };
    let (Some([sl, cl]), Some([sp, cp])) = (sin_cos_bounds(longitude), sin_cos_bounds(latitude))
    else {
        return Ok(None);
    };
    Ok(Some([cp.mul(cl), cp.mul(sl), sp]))
}

/// Refine the original quarter/radian expression at its source owner before
/// narrowing its enclosure. A numerical conditioning direction is not used.
fn angle_range(angle: &OriginalSphericalAngle) -> Result<Option<Interval>> {
    let Some(reduced) = angle.reduced()? else {
        return Ok(None);
    };
    let [lower, upper] = reduced.bounds();
    let (lower, _) = lower.outward_bounds()?;
    let (_, upper) = upper.outward_bounds()?;
    Ok(Some(Interval::from_bounds(lower, upper)))
}

fn form_range(form: &[ExactRational; 3], normal: [Interval; 3]) -> Result<Interval> {
    let mut range = Interval::exact(0.0);
    for (coefficient, value) in form.iter().zip(normal) {
        let (lower, upper) = coefficient.outward_bounds()?;
        range = range.add(Interval::from_bounds(lower, upper).mul(value));
    }
    Ok(range)
}
