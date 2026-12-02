//! Attempt-local source-positioning uncertainty in the image's objective units.
//!
//! Native coordinate working floors and source positioning are independent.
//! These facts bound possible finite positions; they do not admit domain,
//! continuity, selected sides, original fields or an embedding.

use crate::crs::SpaceCoordinateRequest;
use crate::error::Result;
use crate::geometry::{Bounds, ExactRational, Point, TopologyDomain};

/// Complete source-positioning assessment accumulated by one mapped image.
///
/// Ordinary sites require no additional per-node storage. A fresh source image
/// starts at Native; resumption retains its assessment, while optional rollback
/// restores the incumbent's assessment. Domain/grid duties have separate owners.
/// Bounds are squared distances in this image's positional units.
#[derive(Clone, Default)]
pub(super) enum PositioningQuality {
    /// No one-sided source-positioning uncertainty was introduced.
    #[default]
    Native,
    /// Greatest complete squared positioning radius observed in this image.
    Enclosed(ExactRational),
    /// At least one one-sided position lacks a complete image enclosure.
    Unknown,
}

impl PositioningQuality {
    /// Include another observation without turning unavailable evidence into zero.
    pub(super) fn include(&mut self, other: Self) -> Result<()> {
        match other {
            Self::Native => {},
            Self::Unknown => *self = Self::Unknown,
            Self::Enclosed(squared_radius) => match self {
                Self::Native => *self = Self::Enclosed(squared_radius),
                Self::Enclosed(current) => {
                    if squared_radius.try_cmp(current)?.is_gt() {
                        *current = squared_radius;
                    }
                },
                Self::Unknown => {},
            },
        }
        Ok(())
    }

    /// Whether source positioning cannot establish the positional goal.
    ///
    /// The shared chord estimator reserves half the tolerance for its residual.
    /// Reserve a quarter for each of a probe and its chord endpoints, rather
    /// than treating a complete source-positioning bound as native roundoff.
    #[cfg(test)]
    pub(super) fn position_limited(&self, tolerance: f64) -> Result<bool> {
        match self {
            Self::Native => Ok(false),
            Self::Enclosed(squared_radius) => {
                let reserve = ExactRational::from_f64(tolerance)
                    .try_product(&ExactRational::from_f64(0.25))?;
                Ok(squared_radius
                    .try_cmp(&reserve.try_product(&reserve)?)?
                    .is_gt())
            },
            Self::Unknown => Ok(true),
        }
    }
}

/// Greatest squared distance from a point to any corner of an axis-aligned box.
///
/// Exact displacement arithmetic precedes any scalar error conversion. Reversing
/// an axis, such as the tile Y reflection, does not change this result.
pub(super) fn box_error_squared(
    point: &[ExactRational; 2],
    first: &[ExactRational; 2],
    last: &[ExactRational; 2],
) -> Result<ExactRational> {
    let mut squared = ExactRational::zero();
    for ((point, first), last) in point.iter().zip(first).zip(last) {
        let first = first.try_subtract(point)?;
        let last = last.try_subtract(point)?;
        let first = first.try_product(&first)?;
        let last = last.try_product(&last)?;
        let largest = if first.try_cmp(&last)?.is_gt() {
            first
        } else {
            last
        };
        squared = squared.try_add(&largest)?;
    }
    Ok(squared)
}

/// Enclose Cartesian native-output positioning on the actual held operation.
///
/// Prefer exact fixed ancestry, then the existing finite-success native range
/// owner. Its required seed is the authentic sampler, never a synthetic corner.
/// Native-output ranges cannot be substituted for conditioned rational tile
/// ranges, and neither route supplies domain, continuity or kernel accuracy.
pub(super) fn cartesian_error_squared(
    coordinates: &SpaceCoordinateRequest<'_>,
    observed: Point,
    lower: &[ExactRational; 2],
    upper: &[ExactRational; 2],
    to_metre: f64,
    seed: impl FnOnce() -> Result<Point>,
) -> Result<Option<ExactRational>> {
    if !matches!(coordinates.target_domain(), TopologyDomain::Cartesian) {
        return Ok(None);
    }
    let image = if coordinates.is_coordinate_identity() {
        if !matches!(coordinates.source_domain(), TopologyDomain::Cartesian) {
            return Ok(None);
        }
        Some((lower.clone(), upper.clone()))
    } else {
        let bounds = Bounds::new_raw(
            lower[0].outward_bounds()?.0,
            lower[1].outward_bounds()?.0,
            upper[0].outward_bounds()?.1,
            upper[1].outward_bounds()?.1,
        );
        let exact = match coordinates.fixed_affine_coordinates(bounds)? {
            Some(affine) => affine.image_xy_box_exact(lower, upper)?,
            None => None,
        };
        match exact {
            Some(image) => Some(image),
            None => coordinates
                .coordinate_box_image(bounds, seed()?)?
                .map(|image| {
                    (
                        image
                            .image
                            .map(|axis| ExactRational::from_f64(axis.lower())),
                        image
                            .image
                            .map(|axis| ExactRational::from_f64(axis.upper())),
                    )
                }),
        }
    };
    let Some((lower, upper)) = image else {
        return Ok(None);
    };
    let point = [
        ExactRational::from_f64(observed.x),
        ExactRational::from_f64(observed.y),
    ];
    let scale = ExactRational::from_f64(to_metre);
    box_error_squared(&point, &lower, &upper)?
        .try_product(&scale.try_product(&scale)?)
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn box_radius_covers_the_farthest_mixed_corner_and_axis_reflection() {
        let point = [ExactRational::zero(), ExactRational::zero()];
        let first = [ExactRational::from_f64(-3.0), ExactRational::from_f64(-1.0)];
        let last = [ExactRational::one(), ExactRational::from_f64(4.0)];
        assert_eq!(
            box_error_squared(&point, &first, &last).unwrap(),
            ExactRational::from_f64(25.0),
        );
        let reflected_first = [ExactRational::from_f64(-3.0), ExactRational::one()];
        let reflected_last = [ExactRational::one(), ExactRational::from_f64(-4.0)];
        assert_eq!(
            box_error_squared(&point, &reflected_first, &reflected_last).unwrap(),
            ExactRational::from_f64(25.0),
        );
    }

    #[test]
    fn unknown_positioning_survives_later_native_and_exact_observations() {
        let mut quality = PositioningQuality::Native;
        quality
            .include(PositioningQuality::Enclosed(ExactRational::from_f64(25.0)))
            .unwrap();
        assert!(!quality.position_limited(100.0).unwrap());
        assert!(quality.position_limited(1.0).unwrap());
        quality.include(PositioningQuality::Unknown).unwrap();
        quality.include(PositioningQuality::Native).unwrap();
        quality
            .include(PositioningQuality::Enclosed(ExactRational::zero()))
            .unwrap();
        assert!(quality.position_limited(1e100).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn nonidentity_world_bounds_keep_applicable_geographic_source_enclosures() {
        use crate::crs::frame::{Frame, crs_arc_static};
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};
        use crate::geometry::space::{GeometryModel, Space};

        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|coordinates| {
                assert!(!coordinates.is_coordinate_identity());
                assert!(matches!(
                    coordinates.source_domain(),
                    TopologyDomain::Chart(_),
                ));
                let seed = Point::new_raw_xy(0.0, 0.0);
                let observed = coordinates.map_sample_xy(seed)?;
                let lower = [ExactRational::zero(), ExactRational::zero()];
                let upper = [ExactRational::one(), ExactRational::one()];
                let bound =
                    cartesian_error_squared(coordinates, observed, &lower, &upper, 1.0, || {
                        Ok(seed)
                    })?
                    .expect("the actual nonidentity range admits this canonical source sheet");
                for (x, y) in [(1.0, 0.0), (0.0, 1.0), (1.0, 1.0), (0.25, 0.75)] {
                    let point = coordinates.map_sample_xy(Point::new_raw_xy(x, y))?;
                    let delta = [
                        ExactRational::from_f64(point.x)
                            .try_subtract(&ExactRational::from_f64(observed.x))?,
                        ExactRational::from_f64(point.y)
                            .try_subtract(&ExactRational::from_f64(observed.y))?,
                    ];
                    let squared = delta[0]
                        .try_product(&delta[0])?
                        .try_add(&delta[1].try_product(&delta[1])?)?;
                    assert!(bound.try_cmp(&squared)?.is_ge());
                }
                assert!(bound.try_cmp(&ExactRational::zero())?.is_gt());
                Ok(())
            })
            .unwrap();
    }
}
