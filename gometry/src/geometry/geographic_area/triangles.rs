//! Locally conditioned area of a literal longitude/latitude ring. The sum
//! uses oriented triangles, not a mesh: their internal diagonals cancel
//! algebraically, even for concave boundaries and non-monotone chains.

use super::{GeographicAreaDensity, GeographicFrame, Ring, two_sum};
use crate::geometry::Coordinates as _;
use crate::geometry::numerics::product_sum::ExactSum;

/// Return the signed integral and the sum of absolute contributions,
/// both before the ellipsoid scale. The caller checks their conditioning.
pub(super) fn signed_integral(
    ring: &Ring,
    frame: GeographicFrame,
    density: &GeographicAreaDensity,
) -> Option<(f64, f64)> {
    // Walk both ways from the southernmost vertex, advancing the lower
    // chain first. This pairs nearby points on long, narrow tracks; it need
    // not avoid cancellation, so the caller still conditions the sum.
    let n = ring.coord_count().checked_sub(1)?;
    let (start, _) = ring
        .coords()
        .ys()
        .iter()
        .take(n)
        .enumerate()
        .min_by(|a, b| a.1.total_cmp(b.1))?;
    let mut chain = (start..n).chain(0..start).map(|i| ring.nth_coord(i));
    let mut left = chain.next()?;
    let mut right = chain.next_back()?;
    let mut hi = 0.0;
    let mut lo = 0.0;
    let mut variation = 0.0;
    for _ in 2..n {
        let (a, c) = (left, right);
        let b = if chain.clone().next()?.y <= chain.clone().next_back()?.y {
            left = chain.next()?;
            left
        } else {
            right = chain.next_back()?;
            right
        };

        // Split at the middle latitude. Width is linear on each side and
        // its signed peak is the exact determinant divided by the height.
        // Integration by parts leaves the difference of the mean potentials
        // on the upper and lower intervals. Subtract the same middle value
        // inside each potential, reflecting toward the nearer pole.
        let mut latitudes = [a.y, b.y, c.y];
        latitudes.sort_unstable_by(f64::total_cmp);
        let [south, mid, north] = latitudes;
        let mut det = ExactSum::zero();
        det.add_cross(a.x, a.y, b.x, b.y);
        det.add_cross(b.x, b.y, c.x, c.y);
        det.add_cross(c.x, c.y, a.x, a.y);
        let twice_area = det.round_to_binary64();
        if twice_area == 0.0 && det.ordering().is_eq() {
            continue;
        }
        let height = north - south;
        if !twice_area.is_normal() || !height.is_normal() {
            return None;
        }
        let width = twice_area / height;
        let unit = frame.latitude_radians_per_unit();
        let reference = (frame.pole() - mid.abs()) * unit;
        let mean = |h: f64| {
            if h == 0.0 {
                0.0
            } else {
                density.chart_affine_potential(reference, h, h)
            }
        };
        let below = 0.5 * (mid - south) * unit;
        let above = 0.5 * (north - mid) * unit;
        let (near, far) = if mid < 0.0 {
            (below, above)
        } else {
            (above, below)
        };
        let potential = mean(-near) - mean(far);
        let term = width * frame.longitude().radians_per_unit() * potential;
        if !width.is_normal() || !term.is_normal() || potential <= 0.0 {
            return None;
        }
        let (sum, residual) = two_sum(hi, term);
        hi = sum;
        lo += residual;
        variation += term.abs();
    }
    Some((hi + lo, variation))
}
