//! Physical polygon area from original-coordinate longitude/latitude moments.
//!
//! Planar rings integrate their literal coordinate domain, including repeated
//! physical sheets. Native Chart rings retain their admitted longitude lifts.

use crate::error::Result;
use crate::geographic::{ChartStep, GeodeticPole, GeographicFrame, GeographicRing, RingSummary};
use crate::geometry::numerics::product::{two_product, two_sum};
use crate::geometry::tessellation::exact::{ExactDyadic, outward_ratio_bounds, round_ratio};
use crate::geometry::{
    ChartMetric, Coordinates as _, ExactFactorialArea, GeometryErrorKind, Polygon, Ring,
    canonicalize_zero,
};
use crate::scratch_pool::{RetainScratch, ScratchPool, flat_vec_retained_bytes};

mod bounds;
mod density;
mod deviation;
mod exact;
mod fast;
mod normal_ring;
mod triangles;

use self::bounds::{
    Bounded, BoundedSum, PositiveBound, accept_work_budget, area_scale_bound, ceil_log2,
    exact_difference_product, operation_count, positive_exact_bound, positive_sum, scale_area_fast,
    scaled_x, scaled_y, upper_add, upper_div_u64, upper_mul,
};
use self::density::{
    AreaCoefficient, INITIAL_TAYLOR_ORDER, LATITUDE_SCALE, MIN_SUBNORMAL, TaylorTail,
};
pub(crate) use self::density::{GeographicAreaDensity, MAX_AUTHALIC_HARMONICS};
pub(crate) use self::deviation::GeographicDeviationArea;
use self::exact::accumulate_exact;
use self::fast::{FastAreaChart, accumulate_fast};
pub(crate) use self::normal_ring::{
    normal_multipolygon_area, normal_polygon_area, normal_ring_signed_area,
    normal_sphere_multipolygon_area, normal_sphere_polygon_area, normal_surface_area,
};

/// Round a wide physical area once, preserving the infinity result on overflow.
/// Exact-arithmetic resource failures propagate.
pub(crate) fn round_geographic_area(area: &ExactDyadic) -> Result<f64> {
    match round_ratio(area, &ExactDyadic::one()) {
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::ExactCoordinateOutOfRange)
            ) =>
        {
            Ok(if area.negative {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            })
        },
        result => result,
    }
}

#[derive(Default)]
struct GeographicAreaScratch {
    coefficients: Vec<AreaCoefficient>,
    exact_coefficients: Vec<ExactDyadic>,
    ring_moments: Vec<BoundedSum>,
    polygon_moments: Vec<BoundedSum>,
    exact_ring_moments: Vec<ExactDyadic>,
    exact_polygon_moments: Vec<ExactDyadic>,
}

impl RetainScratch for GeographicAreaScratch {
    fn clear_for_reuse(&mut self) {
        self.coefficients.clear();
        self.exact_coefficients.clear();
        self.ring_moments.clear();
        self.polygon_moments.clear();
        self.exact_ring_moments.clear();
        self.exact_polygon_moments.clear();
    }

    fn retained_bytes(&self) -> usize {
        flat_vec_retained_bytes(&self.coefficients)
            .saturating_add(flat_vec_retained_bytes(&self.exact_coefficients))
            .saturating_add(flat_vec_retained_bytes(&self.ring_moments))
            .saturating_add(flat_vec_retained_bytes(&self.polygon_moments))
            .saturating_add(flat_vec_retained_bytes(&self.exact_ring_moments))
            .saturating_add(flat_vec_retained_bytes(&self.exact_polygon_moments))
    }
}

thread_local! {
    static GEOGRAPHIC_AREA_SCRATCH: ScratchPool<GeographicAreaScratch> =
        const { ScratchPool::new(GeographicAreaScratch {
            coefficients: Vec::new(),
            exact_coefficients: Vec::new(),
            ring_moments: Vec::new(),
            polygon_moments: Vec::new(),
            exact_ring_moments: Vec::new(),
            exact_polygon_moments: Vec::new(),
        }) };
}

/// Edge interpretation used by the physical longitude/latitude reducer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GeographicAreaCurve {
    /// Literal planar source edges, including repeated longitude turns.
    Planar,
    /// Periodic chart edges.
    Chart,
}

/// Whether integration composes stored polygon sides or only its boundary trace.
#[derive(Clone, Copy, Eq, PartialEq)]
enum AreaSelection {
    /// Published polygon measurement retains its admitted selected interior.
    Stored,
    /// A temporary deviation trace has no input-polygon side to compose.
    Deviation,
}

/// Signed physical-area contribution of an oriented normal-sphere minor arc.
///
/// `start` and `end` are admitted finite unit rays defining a non-antipodal
/// arc. `density` is constructed at the north pole with colatitude zero.
/// The arc must avoid the pole opposite `regular_pole`, where that gauge is
/// singular. The caller owns ring or face selection, surface offsets and
/// accumulation; this integral neither chooses nor clamps an area.
pub(crate) fn normal_arc_boundary_integral(
    density: &GeographicAreaDensity,
    start: [f64; 3],
    end: [f64; 3],
    regular_pole: GeodeticPole,
    work: &mut impl crate::work::Work,
) -> Result<f64> {
    let north = matches!(regular_pole, GeodeticPole::North);
    normal_arc_integral(
        start,
        end,
        |z| density.normal_boundary_potential(z, north),
        work,
    )
}

/// Signed area correction from the authalic sphere to the measuring ellipsoid.
///
/// The density is constructed at zero colatitude at the north pole. Endpoints
/// are admitted finite unit rays defining a non-antipodal minor arc. Unlike
/// either individual polar gauge, the correction is regular at both poles.
// An exactly zero longitude numerator has no correction contribution.
pub(crate) fn normal_arc_authalic_correction(
    density: &GeographicAreaDensity,
    start: [f64; 3],
    end: [f64; 3],
    work: &mut impl crate::work::Work,
) -> Result<f64> {
    if !density.has_normal_authalic_correction() {
        return Ok(0.0);
    }
    let [ax, ay, az] = start;
    let [bx, by, bz] = end;
    if ax * by - ay * bx == 0.0 {
        return Ok(0.0);
    }
    if (az < 0.0 && bz > 0.0) || (az > 0.0 && bz < 0.0) {
        // The correction potential is odd in latitude. Splitting at the
        // equator avoids asking relative-error refinement to resolve a small
        // residual of two much larger opposite-sign contributions.
        let t = -az / (bz - az);
        let x = ax + t * (bx - ax);
        let y = ay + t * (by - ay);
        let norm = x.hypot(y);
        let middle = [x / norm, y / norm, 0.0];
        let left = normal_arc_integral(
            start,
            middle,
            |z| density.normal_authalic_correction_potential(z),
            work,
        )?;
        let right = normal_arc_integral(
            middle,
            end,
            |z| density.normal_authalic_correction_potential(z),
            work,
        )?;
        Ok(left + right)
    } else {
        normal_arc_integral(
            start,
            end,
            |z| density.normal_authalic_correction_potential(z),
            work,
        )
    }
}

// Zero longitude numerator contributes exactly zero to this gauge.
fn normal_arc_integral(
    start: [f64; 3],
    end: [f64; 3],
    potential: impl Fn(f64) -> f64,
    work: &mut impl crate::work::Work,
) -> Result<f64> {
    let [ax, ay, az] = start;
    let [bx, by, bz] = end;
    let [dx, dy, dz] = [bx - ax, by - ay, bz - az];
    let longitude_numerator = ax * dy - ay * dx;
    if longitude_numerator == 0.0 {
        return Ok(0.0);
    }
    crate::crs::integrate_source_parameter(
        0.0,
        1.0,
        |t| {
            let x = ax + t * dx;
            let y = ay + t * dy;
            let z = az + t * dz;
            let norm_squared = x * x + y * y + z * z;
            let z = (z / norm_squared.sqrt()).clamp(-1.0, 1.0);
            potential(z) * longitude_numerator / norm_squared
        },
        work,
    )
}

/// Reduce longitude/latitude ring moments in square metres.
///
/// Planar boundaries retain literal longitudes and source-sheet multiplicity;
/// native Chart boundaries retain their selected lifts. The caller supplies
/// the source curve from the value's Space, not its stored ring metadata.
/// Full uses the complete surface area in Chart and is invalid in Planar.
/// Coordinates are already admitted.
pub(crate) fn polygon_area(
    metric: &impl ChartMetric,
    polygon: &Polygon,
    frame: GeographicFrame,
    curve: GeographicAreaCurve,
) -> Result<f64> {
    polygon_area_with_selection(metric, polygon, frame, curve, AreaSelection::Stored)
}

/// `1 - sin(u)/u` contributes at leading order next to a pole. Avoid
/// subtracting nearly equal numbers there. Through 1/4 radian the first
/// omitted term is at most u^14 / 15! (< 3e-21). The sine is needed only
/// outside that interval.
fn harmonic_sinc_loss(u: f64, sine: impl FnOnce() -> f64) -> f64 {
    if u.abs() > 0.25 {
        return 1.0 - sine() / u;
    }
    let z = u * u;
    z * (1.0 / 6.0
        + z * (-1.0 / 120.0
            + z * (1.0 / 5_040.0
                + z * (-1.0 / 362_880.0 + z * (1.0 / 39_916_800.0 - z / 6_227_020_800.0)))))
}

/// Latitude limits of a complete zone. The cut drawing may subdivide each
/// horizontal run differently from the Chart parallels. Integrate their
/// common width once, without first rounding two caps or many edge areas.
#[expect(
    clippy::float_cmp,
    reason = "only exact native parallels and seam banks certify a complete zone"
)]
fn full_zone_latitudes(
    polygon: &Polygon,
    frame: GeographicFrame,
    curve: GeographicAreaCurve,
) -> Option<[f64; 2]> {
    use crate::geometry::types::SurfaceSide;

    let axis = frame.longitude();
    let shell = polygon.shell()?;
    match (curve, polygon.holes().len()) {
        (GeographicAreaCurve::Planar, 0) => {
            // Exactly one vertical on each bank. On each remaining run
            // the signed longitude differences telescope, even on retrace.
            let coords = shell.coords();
            let limit = axis.half_period();
            let mut west = None;
            let mut east = None;
            for (&[x, end], &[a, b]) in coords
                .xs()
                .array_windows::<2>()
                .zip(coords.ys().array_windows::<2>())
            {
                if x.abs() > limit {
                    return None;
                }
                if a != b {
                    if x != end || x.abs() != limit {
                        return None;
                    }
                    let bank = if x < 0.0 { &mut west } else { &mut east };
                    if bank.replace(a).is_some() {
                        return None;
                    }
                }
            }
            let (a, b) = (west?, east?);
            Some([a.min(b), a.max(b)])
        },
        (GeographicAreaCurve::Chart, 1) => {
            // A monotone single lap is simple. The retained interior is
            // the polygon side on both boundaries, including the hole.
            let hole = polygon.holes().next()?;
            let a = shell.nth_coord(0).y;
            let b = hole.nth_coord(0).y;
            for (index, ring, y, north) in [(0, shell, a, a < b), (1, hole, b, b < a)] {
                let coords = ring.coords();
                if y.abs() >= frame.pole() || coords.ys().iter().any(|&v| v != y) {
                    return None;
                }
                let left = matches!(polygon.ring_interior(index)?, SurfaceSide::Left);
                let eastward = left == north;
                let mut turn = 0_i64;
                for &[x, end] in coords.xs().array_windows::<2>() {
                    let edge = axis.chart_connection(x, end).ok()?;
                    let dx = edge.step.delta(axis);
                    if dx == 0.0 || (dx > 0.0) != eastward {
                        return None;
                    }
                    turn = turn.wrapping_add(i64::from(edge.source_lift));
                }
                if turn.unsigned_abs() != 1 {
                    return None;
                }
            }
            (a != b).then_some([a.min(b), a.max(b)])
        },
        _ => None,
    }
}

/// Direct closed-form authalic odd-harmonic integration along ordinary chart or
/// planar geographic rings, avoiding Taylor-moment error-interval loops and
/// `ExactDyadic` construction for well-conditioned rings. Returns `Ok(None)`
/// to fall back to the bounded Taylor and exact moment paths.
fn try_fast_harmonic_area(
    metric: &impl ChartMetric,
    polygon: &Polygon,
    frame: GeographicFrame,
    curve: GeographicAreaCurve,
    selection: AreaSelection,
) -> Result<Option<f64>> {
    if polygon.shell().is_none()
        || frame.longitude_orientation_sign() <= 0.0
        || frame.latitude_orientation_sign() <= 0.0
    {
        return Ok(None);
    }
    let density = metric.chart_area_density(0.0, GeodeticPole::North);
    let count = density.count;
    if count == 0 || count > MAX_AUTHALIC_HARMONICS {
        return Ok(None);
    }
    let area_factor = 0.5 * density.semi_major * density.semi_major;
    if !area_factor.is_normal() {
        return Ok(None);
    }
    // Recover sine-series coefficients for q(phi) = sum_k c[k] * sin((2k+1) * phi).
    let mut coeffs = [0.0_f64; MAX_AUTHALIC_HARMONICS];
    for k in 0..count {
        #[expect(
            clippy::indexing_slicing,
            reason = "k < count <= MAX_AUTHALIC_HARMONICS"
        )]
        let raw = density.harmonics[k].coefficient;
        #[expect(
            clippy::indexing_slicing,
            reason = "k < count <= MAX_AUTHALIC_HARMONICS"
        )]
        {
            coeffs[k] = if k % 2 == 0 { raw } else { -raw };
        }
    }

    let axis = frame.longitude();
    let lon_unit = axis.radians_per_unit();
    let lat_unit = frame.latitude_radians_per_unit();
    let half_period = axis.half_period();
    let period = axis.period();
    if !lon_unit.is_normal() || !lat_unit.is_normal() {
        return Ok(None);
    }
    let chart_hemisphere =
        if curve == GeographicAreaCurve::Chart && selection == AreaSelection::Stored {
            let half = 0.5 * metric.chart_surface_area() / area_factor;
            if !half.is_normal() {
                return Ok(None);
            }
            Some(half)
        } else {
            None
        };

    let mut poly_hi = 0.0_f64;
    let mut poly_lo = 0.0_f64;
    let mut poly_abs = 0.0_f64;
    let pole = frame.pole();

    if selection == AreaSelection::Stored
        && let Some([south, north]) = full_zone_latitudes(polygon, frame, curve)
    {
        // Reflect toward the nearer pole so both the reference colatitude
        // and the band height are differences of native coordinates.
        let reference = (pole - north.max(-south)) * lat_unit;
        let height = (north - south) * lat_unit;
        let zone = -(period * lon_unit) * density.chart_affine_potential(reference, height, 0.0);
        let area = zone * area_factor;
        return Ok((zone > 1e-20 && area.is_normal()).then_some(area));
    }

    for (ring_index, ring) in polygon.rings().enumerate() {
        let coords = ring.coords();
        let n = coords.len();
        if n < 4 {
            return Ok(None);
        }
        let xs = coords.xs();
        let ys = coords.ys();
        #[expect(clippy::indexing_slicing, reason = "n >= 4")]
        let y_ref = ys[0];
        let phi_ref = y_ref * lat_unit;
        let polar_reference = y_ref.abs() > 0.5 * pole;
        let ref_pole = pole.copysign(y_ref);
        let twice_ref_offset = 2.0 * (ref_pole - y_ref);
        if !phi_ref.is_finite() {
            return Ok(None);
        }

        let mut ring_hi = 0.0_f64;
        let mut ring_lo = 0.0_f64;
        let mut ring_abs = 0.0_f64;
        let mut chart_turn = 0_i64;
        let mut literal_edges = true;
        let mut ring_min_x = f64::INFINITY;
        let mut ring_max_x = f64::NEG_INFINITY;

        for (&[x0, x1], &[y0, y1]) in xs.array_windows::<2>().zip(ys.array_windows::<2>()) {
            ring_min_x = ring_min_x.min(x0).min(x1);
            ring_max_x = ring_max_x.max(x0).max(x1);
            let dlon = if curve == GeographicAreaCurve::Chart {
                if x0.abs() > half_period || x1.abs() > half_period {
                    return Ok(None);
                }
                let dx = x1 - x0;
                let abs_dx = dx.abs();
                if abs_dx < half_period {
                    dx * lon_unit
                } else if dx > half_period {
                    literal_edges = false;
                    chart_turn = chart_turn.wrapping_sub(1);
                    ((x1 - half_period) - (x0 + half_period)) * lon_unit
                } else if dx < -half_period {
                    literal_edges = false;
                    chart_turn = chart_turn.wrapping_add(1);
                    ((x1 + half_period) - (x0 - half_period)) * lon_unit
                } else {
                    // Exact half-turn edge or non-finite coordinate.
                    return Ok(None);
                }
            } else {
                (x1 - x0) * lon_unit
            };
            if dlon == 0.0 {
                continue;
            }
            if !dlon.is_finite() {
                return Ok(None);
            }
            // Subtract `y_ref` and `y0` before scaling to radians so sub-meter
            // cells retain full 53-bit precision without midpoint cancellation.
            let d0 = y0 - y_ref;
            let d1 = y1 - y_ref;
            let beta = 0.25 * (d0 + d1) * lat_unit;
            let h = 0.5 * (y1 - y0) * lat_unit;
            // alpha averages the reference and edge midpoint. Only a
            // reference in the outer half of a hemisphere can bring it
            // close to a pole. There, form its signed distance from that
            // native pole from three same-sign differences. In particular
            // cos(alpha) stays accurate even one native ulp from the pole.
            let (sa1, ca1) = if polar_reference {
                let offset = 0.25 * (twice_ref_offset + ((ref_pole - y0) + (ref_pole - y1)));
                let (s, c) = (offset * lat_unit).sin_cos();
                if y_ref > 0.0 { (c, s) } else { (-c, -s) }
            } else {
                (phi_ref + beta).sin_cos()
            };
            let (sb1, cb1) = beta.sin_cos();
            let sm1 = sa1.mul_add(cb1, ca1 * sb1);

            let c2a = 2.0_f64.mul_add(ca1 * ca1, -1.0);
            let c2b = 2.0_f64.mul_add(-(sb1 * sb1), 1.0);
            let c2m = 2.0_f64.mul_add(-(sm1 * sm1), 1.0);

            let small_h = h.abs() * (2.0 * count as f64 - 1.0) <= 0.25;
            let (mut sh_prev, mut sh_curr, c2h) = if small_h {
                (0.0, 0.0, 0.0)
            } else {
                let (sh1, _) = h.sin_cos();
                let c2h = 2.0_f64.mul_add(-(sh1 * sh1), 1.0);
                (sh1, sh1 * (3.0 - 4.0 * sh1 * sh1), c2h)
            };

            let mut ca_prev = ca1;
            let mut ca_curr = ca1 * (4.0 * ca1 * ca1 - 3.0);
            let mut sb_prev = sb1;
            let mut sb_curr = sb1 * (3.0 - 4.0 * sb1 * sb1);
            let mut sm_prev = sm1;
            let mut sm_curr = sm1 * (3.0 - 4.0 * sm1 * sm1);

            let mut q_mean = 0.0_f64;
            for (k, &coeff) in coeffs.iter().take(count).enumerate() {
                let (ca, sb, sm, sinc_loss) = if k == 0 {
                    let sl = harmonic_sinc_loss(h, || sh_prev);
                    (ca_prev, sb_prev, sm_prev, sl)
                } else {
                    let (ca, sb, sm, sh) = if k == 1 {
                        (ca_curr, sb_curr, sm_curr, sh_curr)
                    } else {
                        let ca_n = (2.0 * c2a).mul_add(ca_curr, -ca_prev);
                        let sb_n = (2.0 * c2b).mul_add(sb_curr, -sb_prev);
                        let sm_n = (2.0 * c2m).mul_add(sm_curr, -sm_prev);
                        ca_prev = ca_curr;
                        ca_curr = ca_n;
                        sb_prev = sb_curr;
                        sb_curr = sb_n;
                        sm_prev = sm_curr;
                        sm_curr = sm_n;
                        let sh_n = if small_h {
                            0.0
                        } else {
                            let v = (2.0 * c2h).mul_add(sh_curr, -sh_prev);
                            sh_prev = sh_curr;
                            sh_curr = v;
                            v
                        };
                        (ca_n, sb_n, sm_n, sh_n)
                    };
                    let order = (k.wrapping_mul(2).wrapping_add(1)) as f64;
                    let sl = harmonic_sinc_loss(order * h, || sh);
                    (ca, sb, sm, sl)
                };
                q_mean += coeff * ((2.0 * ca).mul_add(sb, -(sm * sinc_loss)));
            }
            let edge = -dlon * q_mean;
            let (s, e) = two_sum(ring_hi, edge);
            ring_hi = s;
            ring_lo += e;
            // Count the operands, not only their difference. An edge can
            // itself cancel when its latitudes straddle the reference or
            // its midpoint shift offsets the sinc loss.
            let variation = (d0.abs() + d1.abs()) * lat_unit * ca1 + h * h;
            ring_abs += edge.abs().max(dlon.abs() * variation);
        }

        // Literal seam banks one period apart delimit one whole drawing;
        // their separation is not a periodic chart edge.
        if curve == GeographicAreaCurve::Planar && ring_max_x - ring_min_x > period {
            return Ok(None);
        }
        if chart_turn != 0 {
            if chart_turn.unsigned_abs() != 1 {
                return Ok(None);
            }
            let summary = ring_summary(ring, frame);
            let Some(bounded) = summary.bounded_pole() else {
                return Ok(None);
            };
            // Only the horizontal edge of the closed lift contributes.
            // Its longitude runs *against* the turn; the affine potential
            // gives q(ref) - q(pole) in the north gauge, odd in latitude.
            let closure = frame.chart_pole_latitude(bounded);
            let colatitude = (closure - y_ref).abs() * lat_unit;
            let loss = -density.chart_affine_potential(0.0, colatitude, 0.0);
            let edge = (chart_turn as f64) * (period * lon_unit) * loss * closure.signum();
            let (s, e) = two_sum(ring_hi, edge);
            ring_hi = s;
            ring_lo += e;
            ring_abs += edge.abs();
        }
        let mut ring_signed = ring_hi + ring_lo;
        // A narrow strip can traverse an entire hemisphere. Each long side
        // then integrates a large area, even in a translated gauge. Pair the
        // sides locally before escalating to shared exact moments. A
        // Chart lift crossing either seam bank is not a literal drawing,
        // even if its net turn is zero.
        if literal_edges
            && ring_signed.abs() <= 1e-3 * ring_abs
            && let Some(local) = triangles::signed_integral(ring, frame, &density)
        {
            (ring_signed, ring_abs) = local;
        }
        // Limit cancellation to three decimal orders of magnitude. This
        // conditioning check is not an interval certificate; small or
        // uncertain sums need the shared Taylor moments.
        if !ring_signed.is_finite()
            || !ring_abs.is_finite()
            || ring_signed.abs() <= 1e-20
            || ring_signed.abs() <= 1e-3 * ring_abs
        {
            return Ok(None);
        }
        let mut ring_mag = ring_signed.abs();
        if let Some(half) = chart_hemisphere {
            if chart_ring_complement(polygon, ring, ring_index, frame, ring_signed > 0.0)? {
                let surface = normal_surface_area(metric, &mut crate::work::Unmetered)?;
                let offset = round_geographic_area(&surface)? / area_factor;
                ring_mag = offset - ring_mag;
                ring_abs += offset;
                if !ring_mag.is_finite() || ring_mag <= 1e-3 * ring_abs {
                    return Ok(None);
                }
            }
            // Smaller-side admission ranks the selected area against half
            // the surface. Scale its tie guard by the operands, including
            // any surface offset, not just the surviving difference.
            if (ring_mag - half).abs() <= 1e-12 * half.max(ring_abs) {
                return Ok(None);
            }
        }
        let signed_ring = if ring_index == 0 { ring_mag } else { -ring_mag };
        let (s, e) = two_sum(poly_hi, signed_ring);
        poly_hi = s;
        poly_lo += e;
        poly_abs += ring_abs;
    }

    let poly_signed = poly_hi + poly_lo;
    if !poly_signed.is_finite()
        || !poly_abs.is_finite()
        || poly_signed.abs() <= 1e-20
        || poly_signed.abs() <= 1e-3 * poly_abs
    {
        return Ok(None);
    }
    let (prod_hi, prod_lo) = two_product(poly_hi, area_factor);
    let area = canonicalize_zero(prod_hi + (prod_lo + poly_lo * area_factor));
    if area.is_finite() {
        Ok(Some(area))
    } else {
        Ok(None)
    }
}

fn polygon_area_with_selection(
    metric: &impl ChartMetric,
    polygon: &Polygon,
    frame: GeographicFrame,
    curve: GeographicAreaCurve,
    selection: AreaSelection,
) -> Result<f64> {
    use crate::geometry::numerics::product::exact_power_of_two;
    if let Some(area) = try_fast_harmonic_area(metric, polygon, frame, curve, selection)? {
        return Ok(area);
    }
    let Some(shell) = polygon.shell() else {
        return match curve {
            GeographicAreaCurve::Planar => {
                Err(GeometryErrorKind::FullRequiresGeographicSpace.into())
            },
            GeographicAreaCurve::Chart => {
                let area = normal_surface_area(metric, &mut crate::work::Unmetered)?;
                round_geographic_area(&area)
            },
        };
    };
    // Shell and holes share one basis so signed source moments can cancel
    // before ring magnitudes or the final ellipsoid scale are rounded.
    let first = shell.nth_coord(0);
    let axis = frame.longitude();
    let x_origin = if curve == GeographicAreaCurve::Chart {
        axis.chart_connection(first.x, shell.nth_coord(1).x)
            .expect("area geometry longitude was admitted")
            .start
            .get()
    } else {
        first.x
    };
    let y_origin = first.y;
    // Admitted rings are closed with at least four coordinates, and their
    // edge total is bounded by the coordinates held in memory.
    let edges = polygon
        .rings()
        .map(|ring| ring.coord_count().wrapping_sub(1))
        .fold(0_usize, usize::wrapping_add);
    let exponent_bits = ceil_log2(edges.wrapping_add(2));
    let x_exponent = 0_i32.wrapping_sub_unsigned(exponent_bits.wrapping_add(3));
    // Longitude enters each moment linearly. Literal source spans may exceed
    // this fast scale; exact contraction retains them without a turn-count bound.
    let longitude_scale = exact_power_of_two(x_exponent);
    let longitude_coordinate_scale =
        Bounded::exact(axis.radians_per_unit() * frame.longitude_orientation_sign())
            .mul(Bounded::exact(longitude_scale));
    let latitude_coordinate_scale =
        Bounded::exact(frame.latitude_radians_per_unit() * frame.latitude_orientation_sign())
            .mul(Bounded::exact(LATITUDE_SCALE));
    let reference_pole = if first.y * frame.latitude_orientation_sign() >= 0.0 {
        GeodeticPole::North
    } else {
        GeodeticPole::South
    };
    let pole_direction = match reference_pole {
        GeodeticPole::North => 1.0,
        GeodeticPole::South => -1.0,
    };
    let reference_colatitude = exact_difference_product(
        frame.native_latitude_pole(reference_pole),
        y_origin,
        frame.latitude_radians_per_unit() * frame.latitude_orientation_sign() * pole_direction,
    )?;
    let density = metric.chart_area_density(reference_colatitude.value, reference_pole);
    let exact_scale = density.area_scale(x_exponent)?;
    let scale_bound = area_scale_bound(&density, x_exponent)?;
    let mut scratch = ScratchPool::checkout(&GEOGRAPHIC_AREA_SCRATCH);
    let mut order = INITIAL_TAYLOR_ORDER;
    let mut exact_mode = false;
    let mut tail = None;
    let mut ceiling = None;
    loop {
        let mut predicted_order = None;
        if !exact_mode {
            density.fill_coefficients(order, &mut scratch.coefficients)?;
            let fast = {
                let GeographicAreaScratch {
                    coefficients,
                    ring_moments,
                    polygon_moments,
                    ..
                } = &mut *scratch;
                resize_moments(ring_moments, coefficients.len());
                resize_moments(polygon_moments, coefficients.len());
                accumulate_fast(
                    polygon,
                    curve,
                    selection,
                    FastAreaChart {
                        frame,
                        origin: [x_origin, y_origin],
                        scale: [longitude_coordinate_scale, latitude_coordinate_scale],
                    },
                    coefficients,
                    ring_moments,
                    polygon_moments,
                )?
            };
            let fast_valid = [
                fast.integral.value,
                fast.integral.error,
                fast.source_error,
                fast.dot_error,
                fast.contraction_budget,
                fast.variation,
                fast.maximum_latitude,
                fast.coefficient_error,
            ]
            .into_iter()
            .all(f64::is_finite)
                && fast.integral.error >= 0.0
                && fast.source_error >= 0.0
                && fast.dot_error >= 0.0
                && fast.contraction_budget >= 0.0
                && fast.variation >= 0.0
                && fast.maximum_latitude >= 0.0
                && fast.coefficient_error >= 0.0;
            if fast_valid {
                if tail.is_none() {
                    let variation = PositiveBound::from_f64(fast.variation)
                        .ok_or(crate::error::ResourceError::SizeOverflow)?;
                    let maximum_latitude = PositiveBound::from_f64(fast.maximum_latitude)
                        .ok_or(crate::error::ResourceError::SizeOverflow)?;
                    let state = TaylorTail::new(&density, variation, maximum_latitude)?;
                    ceiling = Some(state.sufficient_order(scale_bound, INITIAL_TAYLOR_ORDER)?);
                    tail = Some(state);
                }
                let taylor_error = tail
                    .as_mut()
                    .expect("the finite fast source established its tail state")
                    .bound_at(scratch.coefficients.len())?;
                let norm = PositiveBound::from_f64(fast.contraction_budget)
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
                if let Some((area, scale_error)) =
                    scale_area_fast(fast.integral.value, &density, x_exponent)
                    && !fast.sign_uncertain
                    && !fast.needs_surface_offset
                {
                    let arithmetic_error =
                        positive_sum([fast.source_error, fast.dot_error, fast.coefficient_error])?;
                    let total_error = arithmetic_error
                        .add_upper(scale_error)
                        .and_then(|value| value.add_upper(taylor_error))
                        .ok_or(crate::error::ResourceError::SizeOverflow)?;
                    if accept_work_budget(total_error, norm, &exact_scale, order)? {
                        return Ok(area);
                    }
                    if !accept_work_budget(arithmetic_error, norm, &exact_scale, order)? {
                        exact_mode = true;
                    } else if order == INITIAL_TAYLOR_ORDER {
                        let fixed_error = arithmetic_error
                            .add_upper(scale_error)
                            .ok_or(crate::error::ResourceError::SizeOverflow)?;
                        let first_trial = order
                            .checked_add(1)
                            .ok_or(crate::error::ResourceError::SizeOverflow)?;
                        let last_trial = order
                            .checked_mul(2)
                            .ok_or(crate::error::ResourceError::SizeOverflow)?
                            .min(ceiling.expect("the fast source established its ceiling"));
                        for trial in first_trial..=last_trial {
                            let omitted_degree = trial
                                .checked_add(1)
                                .ok_or(crate::error::ResourceError::SizeOverflow)?;
                            let trial_tail = tail
                                .as_mut()
                                .expect("the finite fast source established its tail state")
                                .bound_at(omitted_degree)?;
                            let trial_error = fixed_error
                                .add_upper(trial_tail)
                                .ok_or(crate::error::ResourceError::SizeOverflow)?;
                            if accept_work_budget(trial_error, norm, &exact_scale, trial)? {
                                predicted_order = Some(trial);
                                break;
                            }
                        }
                    }
                } else {
                    exact_mode = true;
                }
            } else {
                exact_mode = true;
            }
        }

        if exact_mode {
            if order == INITIAL_TAYLOR_ORDER && reversed_source_zero(polygon, frame, curve) {
                return Ok(0.0);
            }
            density.fill_exact_derivatives(order, &mut scratch.exact_coefficients)?;
            let (area, source_bounds, surface_offset) = {
                let GeographicAreaScratch {
                    exact_coefficients,
                    exact_ring_moments,
                    exact_polygon_moments,
                    ..
                } = &mut *scratch;
                resize_exact(exact_ring_moments, exact_coefficients.len());
                resize_exact(exact_polygon_moments, exact_coefficients.len());
                accumulate_exact(
                    polygon,
                    frame,
                    curve,
                    selection,
                    x_origin,
                    y_origin,
                    longitude_scale,
                    exact_coefficients,
                    exact_ring_moments,
                    exact_polygon_moments,
                )?
            };
            if tail.is_none() {
                let variation = positive_exact_bound(&source_bounds.variation)?;
                let maximum_latitude = positive_exact_bound(&source_bounds.maximum_latitude)?;
                let state = TaylorTail::new(&density, variation, maximum_latitude)?;
                ceiling = Some(state.sufficient_order(scale_bound, INITIAL_TAYLOR_ORDER)?);
                tail = Some(state);
            }
            let taylor_error = tail
                .as_mut()
                .expect("the exact source established its tail state")
                .bound_at(scratch.exact_coefficients.len())?;
            let norm = ExactFactorialArea::absolute_contraction(
                &scratch.exact_coefficients,
                &scratch.exact_polygon_moments,
            )?;
            let operation_count = operation_count(order)?;
            let gamma_accept = norm
                .compare_dyadic_gamma(&taylor_error.to_exact()?, operation_count)?
                .is_le();
            let physical_error = exact_scale.try_product(&taylor_error.to_exact()?)?;
            let lattice = ExactDyadic::try_from_u128(false, 1, -1075)?;
            if gamma_accept || physical_error.cmp(&lattice).is_le() {
                let rounded = if surface_offset == 0 {
                    area.scaled_round(&exact_scale)?
                } else {
                    let offset = normal_surface_area(metric, &mut crate::work::Unmetered)?
                        .try_product(&ExactDyadic::from_i64(surface_offset))?;
                    area.scaled_round_with_offset(&exact_scale, &offset)?
                };
                return Ok(canonicalize_zero(rounded));
            }
            if order >= ceiling.expect("the exact source established its ceiling") {
                return Err(GeometryErrorKind::message(
                    "geographic area exact Taylor refinement exceeded its derived ceiling",
                ));
            }
        }

        let limit = ceiling.ok_or_else(|| {
            GeometryErrorKind::message("geographic area refinement has no finite progress bound")
        })?;
        if order >= limit {
            exact_mode = true;
            continue;
        }
        let doubled = order
            .checked_mul(2)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let next_order = order
            .checked_add(1)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        order = predicted_order
            .unwrap_or(doubled)
            .max(next_order)
            .min(limit);
    }
}

fn reversed_source_zero(
    polygon: &Polygon,
    frame: GeographicFrame,
    curve: GeographicAreaCurve,
) -> bool {
    polygon.rings().all(|ring| {
        let count = ring.coord_count();
        if count < 2 {
            return false;
        }
        for index in 0..count / 2 {
            let left = ring.nth_coord(index);
            let right = ring.nth_coord(count.wrapping_sub(1).wrapping_sub(index));
            #[expect(
                clippy::float_cmp,
                reason = "reversal authentication compares stored coordinates exactly; signed zero remains equal"
            )]
            let source_vertices_differ = left.x != right.x || left.y != right.y;
            if source_vertices_differ {
                return false;
            }
        }
        if curve == GeographicAreaCurve::Planar {
            return true;
        }
        let axis = frame.longitude();
        for index in 0..count.wrapping_sub(1).div_ceil(2) {
            let a = ring.nth_coord(index);
            let b = ring.nth_coord(index.wrapping_add(1));
            let c = ring.nth_coord(count.wrapping_sub(2).wrapping_sub(index));
            let d = ring.nth_coord(count.wrapping_sub(1).wrapping_sub(index));
            let Ok(forward) = axis.chart_connection(a.x, b.x) else {
                return false;
            };
            let Ok(reverse) = axis.chart_connection(c.x, d.x) else {
                return false;
            };
            if forward.start != reverse.end
                || forward.end != reverse.start
                || i64::from(forward.source_lift)
                    != i64::from(reverse.source_lift).wrapping_neg()
                || matches!(
                    forward.step,
                    ChartStep::Shortest(crate::geographic::EdgeDirection::HalfTurn(_))
                )
            {
                return false;
            }
        }
        true
    })
}

fn ring_summary(ring: &Ring, frame: GeographicFrame) -> RingSummary {
    RingSummary::try_new(frame, &GeographicRing::from_ring(ring))
        .expect("geographic area input was admitted before measurement")
}

/// Native latitude used to close a full-turn source lift for integration.
///
/// Preserve the established bounded-pole gauge for existing source rings.
/// An equator-crossing lift has no bounded pole, so physical north provides
/// a consistent gauge for its selected-side calculation.
fn area_closure_latitude(summary: RingSummary, frame: GeographicFrame) -> f64 {
    summary.bounded_pole().map_or_else(
        || frame.native_latitude_pole(GeodeticPole::North),
        |pole| frame.chart_pole_latitude(pole),
    )
}

/// Whether the retained side opposes the signed closed lift.
fn chart_ring_opposes_lift(polygon: &Polygon, ring_index: usize, positive: bool) -> Result<bool> {
    use crate::geometry::types::SurfaceSide;
    let interior = polygon.ring_interior(ring_index).ok_or_else(|| {
        GeometryErrorKind::message("geographic source polygons require admitted interior sides")
    })?;
    let side = if ring_index == 0 {
        interior
    } else {
        interior.reversed()
    };
    Ok(matches!(side, SurfaceSide::Left) != positive)
}

/// Whether a valid ring selects the complement of its closed lift.
///
/// Invalid stored rings retain the ordinary arithmetic magnitude. Validity is
/// only needed when that magnitude differs from the directed selected side.
fn chart_ring_complement(
    polygon: &Polygon,
    ring: &Ring,
    ring_index: usize,
    frame: GeographicFrame,
    positive: bool,
) -> Result<bool> {
    use crate::geometry::types::SurfaceRing;
    if !chart_ring_opposes_lift(polygon, ring_index, positive)? {
        return Ok(false);
    }
    let interior = polygon
        .ring_interior(ring_index)
        .expect("side checked above");
    let side = if ring_index == 0 {
        interior
    } else {
        interior.reversed()
    };
    let shape = crate::geometry::Shape::Polygon(Polygon::surface(
        SurfaceRing::new(ring.clone(), side),
        Vec::new(),
    ));
    Ok(crate::geometry::validate_shape_in_frame(
        &shape,
        crate::geometry::TopologyDomain::Chart(frame),
    )?
    .is_none())
}

fn resize_moments(values: &mut Vec<BoundedSum>, count: usize) {
    values.clear();
    values.resize_with(count, BoundedSum::default);
}

fn resize_exact(values: &mut Vec<ExactDyadic>, count: usize) {
    values.clear();
    values.resize_with(count, ExactDyadic::zero);
}

#[cfg(test)]
mod tests;
