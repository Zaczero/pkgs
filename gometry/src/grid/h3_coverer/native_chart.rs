//! Enclose selected native CRS84 Chart curves for H3 contact refinement.
//!
//! The native query has already selected support and fixed each longitude bank.
//! This adapter encloses that represented affine branch; it neither assigns
//! original source identities nor rebuilds polygon membership.

use std::cmp::Ordering;

use super::GridDegreePoint;
use super::exact_expansion::{ExactExpansion, ExactFailure, ExactRatio, ExactResult, exact};
use crate::geometry::NativeChartCurve;
use crate::grid::spherical_arc::contact::degree_bound_to_radians;
use crate::grid::spherical_arc::{
    AffineEndpointIdentity, AffineParentMap, AffineSourceArc, AffineStructure, AxisLatitude,
    AxisMeridian, Bound, PhysicalEndpointKey, SourceEndpointRole,
};

/// Retain the encoded branch and enclose its actual midpoint without shortening
/// its rounded endpoints or manufacturing original-source identities.
pub(in crate::grid) fn native_chart_curve_arc(
    curve: &NativeChartCurve,
) -> crate::error::Result<(AffineSourceArc, GridDegreePoint)> {
    let build = || -> ExactResult<(AffineSourceArc, GridDegreePoint)> {
        let [a, b] = curve.points;
        let [a_turn, b_turn] = curve.turns;
        let start = ExactPlanarPoint::from_native(a, a_turn)?;
        let end = ExactPlanarPoint::from_native(b, b_turn)?;
        let identities = [&start, &end].map(|point| {
            endpoint_identity(
                &ExactRatio::from_expansion(&point.longitude)?,
                &ExactRatio::from_expansion(&point.latitude)?,
            )
        });
        let [first, last] = identities;
        let poles = [a, b].map(|point| {
            if point.y.to_bits() == 90.0_f64.to_bits() {
                Some(PhysicalEndpointKey::NorthPole)
            } else if point.y.to_bits() == (-90.0_f64).to_bits() {
                Some(PhysicalEndpointKey::SouthPole)
            } else {
                None
            }
        });
        let arc = exact(AffineSourceArc::from_parent_map(
            &affine_parent_map(&start, &end)?,
            exact(Bound::new(0.0, 1.0))?,
            [
                SourceEndpointRole::ParentStart,
                SourceEndpointRole::ParentEnd,
            ],
            poles,
            [first?, last?],
        ))?;
        let two = ExactExpansion::from_i64(2)?;
        let midpoint = GridDegreePoint {
            longitude: ExactRatio::from_parts(start.longitude.add(&end.longitude)?, two.clone())?
                .certified_bound()?,
            latitude: ExactRatio::from_parts(start.latitude.add(&end.latitude)?, two)?
                .certified_bound()?,
        };
        Ok((arc, midpoint))
    };
    build().map_err(|_| {
        crate::geometry::GeometryErrorKind::message(
            "encoded Chart edge could not be enclosed for H3 refinement",
        )
    })
}

/// Exact degree coordinates of one selected Chart endpoint on its retained sheet.
struct ExactPlanarPoint {
    longitude: ExactExpansion,
    latitude: ExactExpansion,
}

impl ExactPlanarPoint {
    fn from_native(point: crate::geometry::Point, turns: u8) -> ExactResult<Self> {
        let longitude = ExactExpansion::from_f64(point.x)?
            .add(&ExactExpansion::exact_degree_turns(i64::from(turns))?)?;
        Ok(Self {
            longitude,
            latitude: ExactExpansion::from_f64(point.y)?,
        })
    }
}

fn degree_expansion_bound(value: &ExactExpansion) -> ExactResult<Bound> {
    ExactRatio::from_expansion(value)?.certified_bound()
}

fn affine_structure(
    longitude: &ExactExpansion,
    longitude_delta: &ExactExpansion,
    latitude: &ExactExpansion,
    latitude_delta: &ExactExpansion,
) -> ExactResult<AffineStructure> {
    if longitude_delta.ordering() == Ordering::Equal && latitude_delta.ordering() == Ordering::Equal
    {
        return Ok(AffineStructure::Point);
    }
    if longitude_delta.ordering() == Ordering::Equal {
        return Ok(AffineStructure::ConstantLongitude {
            axis: structural_axis(longitude)?,
        });
    }
    if latitude.ordering() == Ordering::Equal && latitude_delta.ordering() == Ordering::Equal {
        return Ok(AffineStructure::Equator);
    }
    Ok(AffineStructure::General)
}

fn structural_axis(longitude: &ExactExpansion) -> ExactResult<Option<AxisMeridian>> {
    let proposal = exact(longitude.checked_estimate())?;
    for (axis, base) in [
        (AxisMeridian::Prime, 0_i64),
        (AxisMeridian::EastQuarter, 90_i64),
        (AxisMeridian::Antimeridian, 180_i64),
        (AxisMeridian::WestQuarter, -90_i64),
    ] {
        let turns = ((proposal - base as f64) / super::FULL_TURN_DEGREES).round();
        if !turns.is_finite() || turns < i64::MIN as f64 || turns > i64::MAX as f64 {
            return Err(ExactFailure::Arithmetic);
        }
        let candidate = ExactExpansion::from_i64(base)?
            .add(&ExactExpansion::exact_degree_turns(turns as i64)?)?;
        if longitude.sub(&candidate)?.ordering() == Ordering::Equal {
            return Ok(Some(axis));
        }
    }
    Ok(None)
}

/// Whether an exact endpoint lies on one of the four cardinal meridians.
enum StructuralAxisRatio {
    /// No cardinal longitude was established.
    None,
    /// The exact coordinate equals this meridian on an integer-turn sheet.
    Axis(AxisMeridian),
}

fn structural_axis_ratio(longitude: &ExactRatio) -> ExactResult<StructuralAxisRatio> {
    let bound = longitude.certified_bound()?;
    let proposal = f64::midpoint(bound.lo, bound.hi);
    for (axis, base) in [
        (AxisMeridian::Prime, 0_i64),
        (AxisMeridian::EastQuarter, 90_i64),
        (AxisMeridian::Antimeridian, 180_i64),
        (AxisMeridian::WestQuarter, -90_i64),
    ] {
        let turns = ((proposal - base as f64) / super::FULL_TURN_DEGREES).round();
        if !turns.is_finite() || turns < i64::MIN as f64 || turns > i64::MAX as f64 {
            return Err(ExactFailure::Arithmetic);
        }
        let candidate = ExactExpansion::from_i64(base)?
            .add(&ExactExpansion::exact_degree_turns(turns as i64)?)?;
        if longitude.ordering(&ExactRatio::from_expansion(&candidate)?)? == Ordering::Equal {
            return Ok(StructuralAxisRatio::Axis(axis));
        }
    }
    Ok(StructuralAxisRatio::None)
}

fn endpoint_identity(
    longitude: &ExactRatio,
    latitude: &ExactRatio,
) -> ExactResult<AffineEndpointIdentity> {
    let equator = ExactRatio::from_i64(0, 1)?;
    Ok(AffineEndpointIdentity {
        longitude: match structural_axis_ratio(longitude)? {
            StructuralAxisRatio::None => None,
            StructuralAxisRatio::Axis(axis) => Some(axis),
        },
        latitude: (latitude.ordering(&equator)? == Ordering::Equal)
            .then_some(AxisLatitude::Equator),
    })
}

fn affine_parent_map(
    start: &ExactPlanarPoint,
    end: &ExactPlanarPoint,
) -> ExactResult<AffineParentMap> {
    let longitude_delta = end.longitude.sub(&start.longitude)?;
    let latitude_delta = end.latitude.sub(&start.latitude)?;
    Ok(AffineParentMap {
        lambda0: degree_expansion_bound(&start.longitude)
            .and_then(|bound| exact(degree_bound_to_radians(bound)))?,
        phi0: degree_expansion_bound(&start.latitude)
            .and_then(|bound| exact(degree_bound_to_radians(bound)))?,
        dlambda: degree_expansion_bound(&longitude_delta)
            .and_then(|bound| exact(degree_bound_to_radians(bound)))?,
        dphi: degree_expansion_bound(&latitude_delta)
            .and_then(|bound| exact(degree_bound_to_radians(bound)))?,
        structure: affine_structure(
            &start.longitude,
            &longitude_delta,
            &start.latitude,
            &latitude_delta,
        )?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::NativeChartSource;

    #[test]
    fn encoded_half_turns_keep_the_authentic_source_direction() {
        for (wkt, positive) in [
            ("LINESTRING(0 0,180 0)", true),
            ("LINESTRING(0 0,-180 0)", false),
        ] {
            let shape = crate::io::parse_wkt(wkt).unwrap();
            let source = NativeChartSource::build(&shape, GeographicFrame::crs84()).unwrap();
            let query = source.query().unwrap();
            assert!(!query.curves().is_empty());
            for curve in query.curves() {
                let (_, midpoint) = native_chart_curve_arc(curve).unwrap();
                let longitude = f64::midpoint(midpoint.longitude.lo, midpoint.longitude.hi);
                assert_eq!(longitude.to_radians().sin().is_sign_positive(), positive);
            }
        }
    }
}
