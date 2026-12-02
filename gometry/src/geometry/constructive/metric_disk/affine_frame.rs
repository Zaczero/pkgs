//! Native affine disk coordinates and their temporary metric checks.
//!
//! Plane disks use their native Euclidean coordinates. The admitted geographic
//! differential limit uses the same renderer with scale-preserving semiaxes;
//! all retained-value and output checks remain in one metric frame.

use super::quality::{DiskAccuracy, DiskPolicy};
use super::radius::DiskRadius;
use super::tangent::NativeTangent;
use crate::error::Result;
use crate::geometry::{ExactDyadic, ExactRational, GeometryErrorKind, Point, round_sqrt_ratio};

/// Numerical allowance for the admitted geographic differential and its coefficients.
const TANGENT_RELATIVE_ALLOWANCE: f64 = 128.0 * f64::EPSILON;

/// Coordinate and distance interpretation of one pending polygonal realization.
pub(super) struct AffineDiskFrame {
    pub(super) center: Point,
    radius: DiskRadius,
    /// Metres per retained radius unit.
    public_scale: f64,
    /// Working distances per retained radius unit; one for the native plane.
    working_scale: f64,
    /// Only the geographic tangent has anisotropic native axes.
    tangent: Option<TangentAxes>,
}

/// Native-to-working scale and footprint in the same admitted coordinate axes.
struct TangentAxes {
    /// Native semiaxes, before coordinate rounding.
    axes: [ExactRational; 2],
    /// Positive working distances per native coordinate unit.
    coefficients: [ExactDyadic; 2],
}

impl AffineDiskFrame {
    pub(super) const fn planar(center: Point, radius: DiskRadius, public_scale: f64) -> Self {
        Self {
            center,
            radius,
            public_scale,
            working_scale: 1.0,
            tangent: None,
        }
    }

    /// Prepare an already admitted geographic tangent limit once per disk.
    pub(super) fn tangent(
        center: Point,
        radius: DiskRadius,
        tangent: &NativeTangent,
        public_scale: f64,
    ) -> Result<Self> {
        // Prefer the actual metre scale. A larger working axis rescues display
        // underflow without changing the retained radius or public units.
        let working_scale = if radius.scaled(public_scale) == 0.0 {
            f64::MAX
        } else {
            public_scale
        };
        let scale = ExactDyadic::from_f64(working_scale);
        let axes = tangent.semiaxes(radius)?;
        let coefficients = [
            tangent.longitude.try_product(&scale)?,
            tangent.latitude.try_product(&scale)?,
        ];
        Ok(Self {
            center,
            radius,
            public_scale,
            working_scale,
            tangent: Some(TangentAxes { axes, coefficients }),
        })
    }

    pub(super) const fn is_zero(&self) -> bool {
        self.radius.is_zero()
    }

    /// The retained numerical radius expressed in this frame's checking units.
    pub(super) fn radius(&self) -> Result<ExactDyadic> {
        let radius = self.radius.temporary_dyadic();
        if self.tangent.is_some() {
            radius.try_product(&ExactDyadic::from_f64(self.working_scale))
        } else {
            Ok(radius)
        }
    }

    pub(super) fn side_radius(&self, policy: DiskPolicy) -> Result<ExactDyadic> {
        let radius = self.radius()?;
        if self.tangent.is_some() {
            radius.try_product(&ExactDyadic::from_f64(match policy {
                DiskPolicy::Inscribed => 1.0 - TANGENT_RELATIVE_ALLOWANCE,
                DiskPolicy::Enclosing => 1.0 + TANGENT_RELATIVE_ALLOWANCE,
            }))
        } else {
            Ok(radius)
        }
    }

    /// Require finite native coordinate supports for the complete disk footprint.
    pub(super) fn admit_footprint(&self) -> Result<()> {
        let axes = self
            .tangent
            .as_ref()
            .map_or([None; 2], |tangent| tangent.axes.each_ref().map(Some));
        for (axis, coordinate) in axes.into_iter().zip([self.center.x, self.center.y]) {
            let room = ExactDyadic::from_f64(f64::MAX)
                .try_subtract(ExactDyadic::from_f64(coordinate.abs()))?;
            let order = match axis {
                None => self.radius.temporary_dyadic().cmp(&room),
                Some(axis) => axis.try_cmp(&ExactRational::from_dyadic(room))?,
            };
            if order.is_gt() {
                return Err(GeometryErrorKind::unrepresentable_output("metric disk"));
            }
        }
        Ok(())
    }

    /// Map a unit-circle or tangent-intersection vector to native XY.
    ///
    /// The source coordinate participates before rounding: cancellation may
    /// expose a representable residual below the displacement's standalone ULP.
    pub(super) fn point(&self, x: f64, y: f64) -> Result<Point> {
        let [x, y] = match &self.tangent {
            None => [
                ExactRational::from_dyadic(
                    self.radius
                        .temporary_dyadic()
                        .try_product(&ExactDyadic::from_f64(x))?
                        .try_add(ExactDyadic::from_f64(self.center.x))?,
                )
                .round()?,
                ExactRational::from_dyadic(
                    self.radius
                        .temporary_dyadic()
                        .try_product(&ExactDyadic::from_f64(y))?
                        .try_add(ExactDyadic::from_f64(self.center.y))?,
                )
                .round()?,
            ],
            Some(TangentAxes { axes, .. }) => [
                axes[0]
                    .try_product(&ExactRational::from_f64(x))?
                    .try_add(&ExactRational::from_f64(self.center.x))?
                    .round()?,
                axes[1]
                    .try_product(&ExactRational::from_f64(y))?
                    .try_add(&ExactRational::from_f64(self.center.y))?
                    .round()?,
            ],
        };
        Ok(Point::new_raw_xy(x, y))
    }

    /// Exact differences of stored output coordinates in the checking metric.
    pub(super) fn relative(&self, origin: Point, point: Point) -> Result<[ExactDyadic; 2]> {
        let relative = [
            ExactDyadic::from_f64(point.x).try_subtract(ExactDyadic::from_f64(origin.x))?,
            ExactDyadic::from_f64(point.y).try_subtract(ExactDyadic::from_f64(origin.y))?,
        ];
        match &self.tangent {
            None => Ok(relative),
            Some(TangentAxes { coefficients, .. }) => Ok([
                relative[0].try_product(&coefficients[0])?,
                relative[1].try_product(&coefficients[1])?,
            ]),
        }
    }

    pub(super) fn distance(&self, left: Point, right: Point) -> f64 {
        if self.tangent.is_none() {
            return (left.x - right.x).hypot(left.y - right.y);
        }
        let compute = || -> Result<f64> {
            let [x, y] = self.relative(left, right)?;
            let squared = x.try_product(&x)?.try_add(y.try_product(&y)?)?;
            round_sqrt_ratio(&squared, &ExactDyadic::one())
        };
        compute().expect("finite affine disk coefficients have bounded exact arithmetic")
    }

    pub(super) fn target(&self, accuracy: DiskAccuracy) -> Result<f64> {
        accuracy.working_tolerance(
            self.radius,
            self.radius,
            self.public_scale,
            self.working_scale,
        )
    }

    /// Positional allowance when optional interval refinement reached its limit.
    pub(super) fn chord_error(&self, relative: f64) -> Result<f64> {
        Ok(self.radius.product(relative)?.scaled(self.working_scale))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn planar_disk_mapping_retains_product_bits_exposed_by_coordinate_cancellation() {
        let epsilon = f64::EPSILON;
        let frame = AffineDiskFrame::planar(
            Point::new_raw_xy(-1.0, 1.0),
            DiskRadius::from_parts(1.0 + epsilon, 0).unwrap(),
            1.0,
        );
        // (1+epsilon)(1-epsilon)-1 = -epsilon². Rounding the
        // displacement first instead produces zero on both native axes.
        let point = frame.point(1.0 - epsilon, epsilon - 1.0).unwrap();
        assert_eq!(point.x, -epsilon * epsilon);
        assert_eq!(point.y, epsilon * epsilon);
    }
}
