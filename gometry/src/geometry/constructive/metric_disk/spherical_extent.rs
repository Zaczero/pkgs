//! Analytic spherical disk selection, independent of boundary tessellation.

use super::{DiskPolicy, DiskRadius};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::interval::{PI_LOWER, PI_UPPER};
use crate::geometry::space::GeometryModel;
use crate::geometry::{ExactDyadic, ExactRational, GeodesicMetric as _, GeometryErrorKind, Point};

/// A small cap or its selected complement; neither is inferred from ring area.
pub(in crate::geometry::constructive) enum SphericalDiskExtent {
    /// The finite retained radius covers the complete selected sphere.
    Full,
    /// A cap no larger than a hemisphere, around the original center.
    Cap { center: Point, radius: DiskRadius },
    /// The disk excludes a small cap around the antipodal center.
    Complement { center: Point, radius: DiskRadius },
}

/// Whether the original distance is proven to cover the selected sphere.
pub(crate) fn physical_sphere_covers(distance: f64, axis: f64) -> Result<bool> {
    let approximate = distance / axis;
    if approximate < PI_LOWER || approximate > PI_UPPER {
        return Ok(approximate > PI_UPPER);
    }
    let (_, upper) = antipodal_gap(&physical_ratio(distance, axis)?)?;
    Ok(upper.try_cmp(&ExactRational::zero())?.is_le())
}

fn physical_ratio(distance: f64, axis: f64) -> Result<ExactRational> {
    ExactRational::new(ExactDyadic::from_f64(distance), ExactDyadic::from_f64(axis))
}

/// Bracket π minus the original angular radius without subtracting rounded angles.
fn antipodal_gap(angle: &ExactRational) -> Result<(ExactRational, ExactRational)> {
    // π = PI_LOWER + TAIL + CORRECTION, with the last term bracketed by
    // its binary64 neighbors. Subtraction first preserves the small residual.
    const TAIL: f64 = 1.224_646_799_147_353_2e-16;
    const CORRECTION: f64 = -2.994_769_809_718_339_7e-33;
    let phase = ExactRational::from_f64(PI_LOWER)
        .try_subtract(angle)?
        .try_add(&ExactRational::from_f64(TAIL))?;
    Ok((
        phase.try_add(&ExactRational::from_f64(CORRECTION.next_down()))?,
        phase.try_add(&ExactRational::from_f64(CORRECTION.next_up()))?,
    ))
}

impl SphericalDiskExtent {
    /// Select the occupied side before sampling the retained disk boundary.
    /// A physical distance, when available, owns the antipodal transition.
    pub(in crate::geometry::constructive) fn new(
        center: Point,
        radius: DiskRadius,
        frame: GeographicFrame,
        model: GeometryModel,
        policy: DiskPolicy,
        physical: Option<(f64, f64)>,
    ) -> Result<Self> {
        if radius.is_zero() {
            return Ok(Self::Cap { center, radius });
        }
        if matches!(model, GeometryModel::Planar) {
            let to_pole = DiskRadius::from_parts(frame.pole() - center.y.abs(), 0)?
                .product(frame.latitude_radians_per_unit())?;
            if !radius.compare(to_pole).is_lt() {
                return Err(GeometryErrorKind::message(
                    "physical disk reaches a pole outside its Planar longitude sheet; use to_space() to select geographic geometry",
                ));
            }
        }
        if !radius
            .compare(DiskRadius::from_parts(std::f64::consts::FRAC_PI_2, 0)?)
            .is_gt()
        {
            return Ok(Self::Cap { center, radius });
        }
        let approximate = radius.scaled(1.0);
        if approximate > PI_UPPER {
            return Ok(Self::Full);
        }
        let angle = match physical {
            Some((distance, axis)) => physical_ratio(distance, axis)?,
            None => ExactRational::from_dyadic(radius.temporary_dyadic()),
        };
        let (lower, upper) = antipodal_gap(&angle)?;
        let zero = ExactRational::zero();
        if upper.try_cmp(&zero)?.is_le() {
            return Ok(Self::Full);
        }
        if !lower.try_cmp(&zero)?.is_gt() {
            return Err(GeometryErrorKind::message(
                "spherical disk radius could not be separated from the antipodal threshold",
            ));
        }
        // The occupied region is the complement: conservatism is reversed.
        let bound = match policy {
            DiskPolicy::Inscribed => upper,
            DiskPolicy::Enclosing => lower,
        };
        let exclusion = DiskRadius::from_rational_magnitude(&bound)?;
        let rounded = ExactRational::from_dyadic(exclusion.temporary_dyadic());
        let (significand, exponent) = exclusion.parts();
        let significand = match policy {
            DiskPolicy::Inscribed if rounded.try_cmp(&bound)?.is_lt() => significand.next_up(),
            DiskPolicy::Enclosing if rounded.try_cmp(&bound)?.is_gt() => significand.next_down(),
            DiskPolicy::Inscribed | DiskPolicy::Enclosing => significand,
        };
        Ok(Self::Complement {
            center: antipodal_site(center, frame)?,
            radius: DiskRadius::from_parts(significand, exponent)?,
        })
    }
}

/// Native antipodal site used by spherical cap selection and excluded-side proofs.
pub(in crate::geometry::constructive) fn antipodal_site(
    center: Point,
    frame: GeographicFrame,
) -> Result<Point> {
    let source = frame
        .to_geodesic_point(center)
        .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
    frame
        .point_from_geodesic(Point::new_raw_xy(source.x + 180.0, -source.y))
        .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))
}

/// Sufficient Full decision for two equal-radius selected-sphere disks.
///
/// `separation_lower` is the point owner's lower distance in unit-sphere
/// radians. The upper half-gap keeps unresolved near-Full exclusions intact.
pub(in crate::geometry::constructive) fn spherical_pair_covers_surface(
    radius: DiskRadius,
    separation_lower: f64,
) -> Result<bool> {
    let sufficient = (PI_UPPER - separation_lower * 0.5).next_up();
    Ok(!radius
        .compare(DiskRadius::from_parts(sufficient, 0)?)
        .is_lt())
}

/// Try genuine center pairs before realizing an equal-radius spherical union.
///
/// `unit` measures on the selected unit sphere and `radius` is in radians.
/// Two linear sweeps nominate useful pairs without enumerating all pairs. Only
/// their actual lower separation proves Full; failure leaves the union owed.
pub(in crate::geometry::constructive) fn spherical_disks_cover_surface(
    radius: DiskRadius,
    unit: &crate::crs::GeodesicMetric,
    centers: &(impl Iterator<Item = Point> + Clone),
) -> Result<bool> {
    if radius
        .compare(DiskRadius::from_parts(PI_UPPER * 0.5, 0)?)
        .is_lt()
    {
        return Ok(false);
    }
    let Some(mut anchor) = (*centers).clone().next() else {
        return Ok(false);
    };
    for _ in 0..2 {
        let mut farthest = anchor;
        let mut greatest = 0.0_f64;
        for point in (*centers).clone() {
            let lower = unit.point_distance_lower_bound(anchor, point)?;
            if spherical_pair_covers_surface(radius, lower)? {
                return Ok(true);
            }
            if lower > greatest {
                greatest = lower;
                farthest = point;
            }
        }
        anchor = farthest;
    }
    Ok(false)
}
