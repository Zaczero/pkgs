//! Fundamental source period of a held, east/north Mercator inverse.

use super::super::affine::HorizontalAxis;
use super::super::linear;
use super::{Bounds, Result};
use crate::geometry::ExactRational;
mod forward;

/// The prepared abscissa is `a*x+b` and the callback divides by k0.
/// Subtract exact pullbacks before rounding so even a large false origin
/// cancels. Positive X and positive determinant imply positive Y here.
pub(super) fn quarter_turn(
    phase: &linear::AffinePhase,
    scale: f64,
    source: Bounds,
) -> Result<Option<f64>> {
    let Some(x) = phase.relation.source_axis_pullback(HorizontalAxis::X) else {
        return Ok(None);
    };
    if x.source_axis() != HorizontalAxis::X {
        return Ok(None);
    }
    let (Some(zero), Some(one)) = (x.cut(0.0)?, x.cut(1.0)?) else {
        return Ok(None);
    };
    let step = one
        .try_subtract(&zero)?
        .try_product(&ExactRational::from_f64(scale))?
        .try_product(&ExactRational::from_f64(std::f64::consts::FRAC_PI_2))?;
    if !step.try_cmp(&ExactRational::zero())?.is_gt()
        || step
            .try_cmp(&ExactRational::from_f64(f64::MAX * 0.25))?
            .is_gt()
    {
        return Ok(None);
    }
    let step = step.round()?;
    bounded_quarter(step, source)
}

/// The width must fit a full period even when the subtraction rounds to it.
pub(super) fn bounded_quarter(step: f64, source: Bounds) -> Result<Option<f64>> {
    let period = step * 4.0;
    // Compare to the represented period without rounding away a sub-ULP
    // excess in the subtraction. Never cut off a later source occurrence.
    let width = ExactRational::from_f64(source.maxx())
        .try_subtract(&ExactRational::from_f64(source.minx()))?;
    Ok((step > 0.0 && !width.try_cmp(&ExactRational::from_f64(period))?.is_gt()).then_some(step))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::space::{GeometryModel, Space};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native projection callbacks")]
    fn pacific_mercator_period_is_independent_of_the_central_meridian() {
        let source = Space::planar(Frame::Crs("EPSG:3832".into()));
        let target = Space::new(Frame::Crs("EPSG:4326".into()), GeometryModel::Chart).unwrap();
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                let half = 6_378_137.0 * std::f64::consts::PI;
                let step = |west, east, north| {
                    held.inverse_surface(Bounds::new_raw(west, -1e6, east, north))
                        .map(|surface| {
                            surface.and_then(|law| {
                                let crate::crs::InverseDomain::Mercator { quarter } = law.domain
                                else {
                                    return None;
                                };
                                Some(quarter)
                            })
                        })
                };
                assert_eq!(
                    step(-half, half, 1e6)?.unwrap().to_bits(),
                    (half * 0.5).to_bits()
                );
                // The excess disappears when subtracting the endpoints in f64.
                assert!(step(-1e-10, 2.0 * half, 1e6)?.is_none());
                assert!(step(-half, half, 1e10)?.is_none());
                Ok(())
            })
            .unwrap();
    }
}
