//! Physical length and differential geometry of normal arcs on the selected spheroid.
//!
//! The source curve is already interpreted in normal directions. Inverse
//! normal-map velocity supplies physical length; it never substitutes an
//! ellipsoidal shortest geodesic between source endpoints.

use geographiclib_rs::Geodesic;

use super::edge_distance::SphericalPointAngles;
use crate::error::Result;
use crate::geographic::{GeographicFrame, NormalArc, NormalArcContinuation};
use crate::geometry::storage::packed_columns::PolygonColumns;
use crate::geometry::{ChartMetric, ExactDyadic, ExactRational, Point, Shape};
use crate::work::Unmetered;

/// Physical tangent on an admitted normal-sphere arc.
///
/// The inverse normal map scales the arc's east and north tangent components
/// by the prime-vertical and meridional radii. The original angular extent is
/// retained until physical scaling, so a tiny source angle need not first
/// round to a nonzero standalone binary64 value.
pub(super) fn normal_arc_differential(
    arc: &NormalArc,
    geodesic: &Geodesic,
    parameter: f64,
) -> Result<crate::geometry::SourceCurveDifferential> {
    debug_assert!((0.0..=1.0).contains(&parameter));
    let (normal, tangent) = arc.differential_at_parameter(parameter)?;
    scaled_normal_velocity(
        arc,
        geodesic,
        normal_direction_unit_velocity(normal, tangent, geodesic.f, normal[1].atan2(normal[0])),
    )
}

/// Physical tangent expressed in an evaluated sample's east/north frame.
///
/// `longitude` is radians east of Greenwich, including the frame's prime
/// meridian. At a pole its spelling sets the azimuth reference without changing
/// physical direction or speed.
pub(super) fn normal_arc_differential_in_frame(
    arc: &NormalArc,
    geodesic: &Geodesic,
    parameter: f64,
    longitude: f64,
) -> Result<crate::geometry::SourceCurveDifferential> {
    let (normal, tangent) = arc.differential_at_parameter(parameter)?;
    scaled_normal_velocity(
        arc,
        geodesic,
        normal_direction_unit_velocity(normal, tangent, geodesic.f, longitude),
    )
}

/// Scale unit-semi-major velocity only after multiplying by the original extent.
fn scaled_normal_velocity(
    arc: &NormalArc,
    geodesic: &Geodesic,
    (unit_speed, azimuth): (f64, f64),
) -> Result<crate::geometry::SourceCurveDifferential> {
    let speed = crate::geometry::round_nonnegative_distance(
        arc.angle()
            .try_product(&ExactDyadic::from_f64(geodesic.a))?
            .try_product(&ExactDyadic::from_f64(unit_speed))?,
    )?;
    Ok(crate::geometry::SourceCurveDifferential { speed, azimuth })
}

/// Physical speed and azimuth for a unit angular tangent to the normal sphere.
pub(super) fn normal_direction_velocity(
    normal: [f64; 3],
    tangent: [f64; 3],
    geodesic: &Geodesic,
) -> (f64, f64) {
    let longitude = normal[1].atan2(normal[0]);
    let (unit_speed, azimuth) =
        normal_direction_unit_velocity(normal, tangent, geodesic.f, longitude);
    (geodesic.a * unit_speed, azimuth)
}

/// Unit-semi-major velocity in an explicitly chosen east/north longitude frame.
///
/// Factoring the semi-major axis out of both principal radii keeps a finite
/// short-arc speed available even when a physical per-radian radius overflows.
pub(super) fn normal_direction_unit_velocity(
    [x, y, z]: [f64; 3],
    [tx, ty, tz]: [f64; 3],
    flattening: f64,
    longitude: f64,
) -> (f64, f64) {
    let horizontal = x.hypot(y);
    let (sin_lon, cos_lon) = longitude.sin_cos();
    let east_component = -tx * sin_lon + ty * cos_lon;
    let north_component = -z * (tx * cos_lon + ty * sin_lon) + horizontal * tz;
    let ratio = 1.0 - flattening;
    let denominator = horizontal.hypot(ratio * z).max(ratio.min(1.0));
    let prime_vertical = 1.0 / denominator;
    let meridional = (ratio / denominator) * (ratio / denominator) / denominator;
    let east = prime_vertical * east_component;
    let north = meridional * north_component;
    (east.hypot(north), east.atan2(north))
}

/// Unit-semi-major speed, azimuth and signed geodesic curvature times that axis.
///
/// The original great-circle angular phase has unit speed on the normal sphere.
/// For q=1-f, n its unit normal and p its forward-oriented unit carrier pole,
/// inverse normal mapping gives r/a=diag(1,1,q²)n/sqrt(H). With
/// H=n_x²+n_y²+q²n_z², F=q²+(1-q²)p_z² and
/// G=q⁴+(1-q²)p_z²(H+q²), its signed curvature is
/// a*k=(1-q²)n_z*p_z*F*(H/G)^(3/2). The sign uses outward normal cross forward
/// tangent as physical left. No original extent or physical axis enters.
///
/// Retained vertical components come from the same conditioned station and
/// carrier before narrowing; their product may survive only after flattening
/// scales it. Azimuth uses the actual published longitude, including pole gauge.
pub(super) fn normal_continuation_unit_kinematics(
    continuation: &NormalArcContinuation,
    flattening: f64,
    longitude: f64,
) -> Result<(f64, f64, ExactRational)> {
    let NormalArcContinuation {
        normal,
        tangent,
        normal_z,
        plane_z,
        ..
    } = continuation;
    let (speed, azimuth) = normal_direction_unit_velocity(*normal, *tangent, flattening, longitude);
    if flattening.abs().to_bits() == 0 || normal_z.is_zero() || plane_z.is_zero() {
        return Ok((speed, azimuth, ExactRational::zero()));
    }
    let [x, y, z] = *normal;
    let ratio = 1.0 - flattening;
    let ratio_squared = ratio * ratio;
    let eccentricity_squared = flattening * (2.0 - flattening);
    let scaled_z = ratio * z;
    let denominator_squared = (x * x + y * y + scaled_z * scaled_z).max(ratio_squared);
    let carrier_z = plane_z.round()?;
    let eccentric_pole_squared = eccentricity_squared * carrier_z * carrier_z;
    let plane_determinant = ratio_squared + eccentric_pole_squared;
    let speed_numerator = ratio_squared * ratio_squared
        + eccentric_pole_squared * (denominator_squared + ratio_squared);
    let quotient = denominator_squared / speed_numerator;
    let factor = quotient * quotient.sqrt();
    let curvature = normal_z
        .try_product(plane_z)?
        .try_product(&ExactRational::from_f64(eccentricity_squared))?
        .try_product(&ExactRational::from_f64(plane_determinant))?
        .try_product(&ExactRational::from_f64(factor))?;
    Ok((speed, azimuth, curvature))
}

/// Measure spherical linework with its original logical occurrence weights.
pub(crate) fn normal_shape_length(
    metric: &impl ChartMetric,
    shape: &Shape,
    frame: GeographicFrame,
) -> Result<f64> {
    if let Shape::LineString(line) = shape
        && let Some(radius) = metric.normal_sphere_radius()
    {
        return spherical_column_length_f64(radius.get(), line.xs(), line.ys(), frame);
    }
    let mut total = ExactDyadic::zero();
    crate::geometry::for_each_weighted_leaf(shape, |leaf, weight| {
        let mut value = ExactDyadic::zero();
        let mut add = |coordinates: &crate::geometry::CoordSeq| -> Result<()> {
            value = ExactDyadic::try_add_refs(
                &value,
                &column_length(metric, coordinates.xs(), coordinates.ys(), frame)?,
            )?;
            Ok(())
        };
        match leaf {
            Shape::LineString(line) => add(line)?,
            Shape::MultiLineString(lines) => {
                for line in lines.iter() {
                    add(line)?;
                }
            },
            Shape::Polygon(polygon) => {
                for ring in polygon.rings() {
                    add(ring)?;
                }
            },
            Shape::MultiPolygon(polygons) => {
                for polygon in polygons.iter() {
                    for ring in polygon.rings() {
                        add(ring)?;
                    }
                }
            },
            Shape::Point(_) | Shape::MultiPoint(_) | Shape::Empty(..) => {},
            Shape::GeometryCollection(_) => unreachable!("occurrence traversal visits leaves"),
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        }
        total = ExactDyadic::try_add_refs(&total, &value.try_product(weight)?)?;
        Ok(())
    })?;
    ExactRational::from_dyadic(total).round()
}

/// Physical length of an admitted borrowed spherical line row on an explicit sphere radius.
pub(crate) fn normal_sphere_line_length_columns(
    radius: f64,
    xs: &[f64],
    ys: &[f64],
    frame: GeographicFrame,
) -> Result<f64> {
    spherical_column_length_f64(radius, xs, ys, frame)
}

/// Physical length of an admitted borrowed spherical line row.
pub(crate) fn normal_line_length_columns(
    metric: &impl ChartMetric,
    xs: &[f64],
    ys: &[f64],
    frame: GeographicFrame,
) -> Result<f64> {
    if let Some(radius) = metric.normal_sphere_radius() {
        return spherical_column_length_f64(radius.get(), xs, ys, frame);
    }
    ExactRational::from_dyadic(column_length(metric, xs, ys, frame)?).round()
}

/// Physical length of an admitted packed polygon's spherical boundary rings.
pub(crate) fn normal_polygon_length_columns(
    metric: &impl ChartMetric,
    columns: &PolygonColumns<'_>,
    rings: std::ops::Range<usize>,
    frame: GeographicFrame,
) -> Result<f64> {
    let offsets = columns
        .ring_offsets()
        .get(rings.start..=rings.end)
        .expect("admitted polygon ring range");
    let coords = columns.coords();
    if let Some(radius) = metric.normal_sphere_radius() {
        let mut acc = SphericalAngleAccum::default();
        for &[start, end] in offsets.array_windows::<2>() {
            let window = usize::try_from(start).expect("admitted nonnegative ring offset")
                ..usize::try_from(end).expect("admitted nonnegative ring offset");
            let xs = coords
                .xs()
                .get(window.clone())
                .expect("admitted ring window");
            let ys = coords.ys().get(window).expect("admitted ring window");
            accumulate_spherical_column(xs, ys, frame, &mut acc)?;
        }
        return acc.finish_f64(radius.get());
    }
    let mut total = ExactDyadic::zero();
    for &[start, end] in offsets.array_windows::<2>() {
        let window = usize::try_from(start).expect("admitted nonnegative ring offset")
            ..usize::try_from(end).expect("admitted nonnegative ring offset");
        let xs = coords
            .xs()
            .get(window.clone())
            .expect("admitted ring window");
        let ys = coords.ys().get(window).expect("admitted ring window");
        total = total.try_add(column_length(metric, xs, ys, frame)?)?;
    }
    ExactRational::from_dyadic(total).round()
}

/// Compensated 106-bit double-double accumulator for positive ordinary spherical
/// angles (`1e-8 <= max(|dlat|, |dlon|) <= 0.08`), paired with an exact wide
/// spill accumulator for tiny, wide, polar, or near-antipodal edges.
struct SphericalAngleAccum {
    hi: f64,
    lo: f64,
    wide: ExactDyadic,
}

impl Default for SphericalAngleAccum {
    fn default() -> Self {
        Self {
            hi: 0.0,
            lo: 0.0,
            wide: ExactDyadic::zero(),
        }
    }
}

impl SphericalAngleAccum {
    #[inline]
    fn add_ordinary(&mut self, angle: f64) {
        use crate::geometry::numerics::product::two_sum;
        let (s, e) = two_sum(self.hi, angle);
        self.hi = s;
        self.lo += e;
    }

    fn into_dyadic(self, radius: f64) -> Result<ExactDyadic> {
        let mut total = self.wide;
        if self.hi != 0.0 {
            total = total.try_add(ExactDyadic::from_f64(self.hi))?;
        }
        if self.lo != 0.0 {
            total = total.try_add(ExactDyadic::from_f64(self.lo))?;
        }
        total.try_product(&ExactDyadic::from_f64(radius))
    }

    fn finish_f64(self, radius: f64) -> Result<f64> {
        use crate::geometry::numerics::product::two_product;
        if self.wide.is_zero() {
            if self.hi == 0.0 && self.lo == 0.0 {
                return Ok(0.0);
            }
            let (p_hi, p_lo) = two_product(self.hi, radius);
            let result = p_hi + (p_lo + self.lo * radius);
            if result.is_normal() {
                return Ok(result);
            }
        }
        ExactRational::from_dyadic(self.into_dyadic(radius)?).round()
    }
}

fn spherical_column_length_f64(
    radius: f64,
    xs: &[f64],
    ys: &[f64],
    frame: GeographicFrame,
) -> Result<f64> {
    let mut acc = SphericalAngleAccum::default();
    accumulate_spherical_column(xs, ys, frame, &mut acc)?;
    acc.finish_f64(radius)
}

#[inline]
fn accumulate_scalar_edge(
    angles: &SphericalPointAngles,
    frame: GeographicFrame,
    xs: [f64; 2],
    ys: [f64; 2],
    acc: &mut SphericalAngleAccum,
) -> Result<()> {
    if let Some((angle, scale)) = angles.measure(xs, ys) {
        if scale.to_bits() == 1.0_f64.to_bits() && angle.is_normal() && angle >= 1e-8 {
            acc.add_ordinary(angle);
        } else if angle != 0.0 {
            acc.wide = std::mem::replace(&mut acc.wide, ExactDyadic::zero()).try_add(
                ExactDyadic::from_f64(angle).try_product(&ExactDyadic::from_f64(scale))?,
            )?;
        }
    } else {
        let [x, nx] = xs;
        let [y, ny] = ys;
        let endpoints = [Point::new_raw_xy(x, y), Point::new_raw_xy(nx, ny)];
        if let Some(arc) = NormalArc::from_admitted(frame, &endpoints)? {
            acc.wide = std::mem::replace(&mut acc.wide, ExactDyadic::zero())
                .try_add(arc.angle().clone())?;
        }
    }
    Ok(())
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn accumulate_spherical_avx2(
    xs: &[f64],
    ys: &[f64],
    angles: &SphericalPointAngles,
    frame: GeographicFrame,
    acc: &mut SphericalAngleAccum,
) -> Result<usize> {
    use std::arch::x86_64::{
        _CMP_GE_OQ, _CMP_GT_OQ, _CMP_LE_OQ, _CMP_LT_OQ, _mm256_add_pd, _mm256_and_pd,
        _mm256_andnot_pd, _mm256_blendv_pd, _mm256_cmp_pd, _mm256_fmadd_pd, _mm256_fnmadd_pd,
        _mm256_loadu_pd, _mm256_max_pd, _mm256_movemask_pd, _mm256_mul_pd, _mm256_set1_pd,
        _mm256_setzero_pd, _mm256_sqrt_pd, _mm256_storeu_pd, _mm256_sub_pd,
    };

    let edge_count = xs.len().saturating_sub(1);
    let vec_edges = edge_count & !3_usize;
    if vec_edges == 0 {
        return Ok(0);
    }

    let half_period = _mm256_set1_pd(angles.half_period());
    let ordinary_lat = _mm256_set1_pd(angles.ordinary_latitude());
    let lon_unit = _mm256_set1_pd(angles.lon_unit());
    let lat_unit = _mm256_set1_pd(angles.lat_unit());
    let sign_mask = _mm256_set1_pd(-0.0);
    let min_d_limit = _mm256_set1_pd(1e-8);
    let max_d_limit = _mm256_set1_pd(0.08);
    let half = _mm256_set1_pd(0.5);
    let one = _mm256_set1_pd(1.0);
    let two = _mm256_set1_pd(2.0);
    let frac_pi_4 = _mm256_set1_pd(std::f64::consts::FRAC_PI_4);
    let frac_pi_2 = _mm256_set1_pd(std::f64::consts::FRAC_PI_2);

    // sin(x)/x coefficients for |x| <= 0.04
    let s1 = _mm256_set1_pd(-1.0 / 6.0);
    let s2 = _mm256_set1_pd(1.0 / 120.0);
    let s3 = _mm256_set1_pd(-1.0 / 5_040.0);

    // cos(u) for |u| <= pi/4 (even powers through u^16)
    let c1 = _mm256_set1_pd(-1.0 / 2.0);
    let c2 = _mm256_set1_pd(1.0 / 24.0);
    let c3 = _mm256_set1_pd(-1.0 / 720.0);
    let c4 = _mm256_set1_pd(1.0 / 40_320.0);
    let c5 = _mm256_set1_pd(-1.0 / 3_628_800.0);
    let c6 = _mm256_set1_pd(1.0 / 479_001_600.0);
    let c7 = _mm256_set1_pd(-1.0 / 87_178_291_200.0);
    let c8 = _mm256_set1_pd(1.0 / 20_922_789_888_000.0);

    // sin(v)/v for |v| <= pi/4 (even powers through v^14)
    let p4 = _mm256_set1_pd(1.0 / 362_880.0);
    let p5 = _mm256_set1_pd(-1.0 / 39_916_800.0);
    let p6 = _mm256_set1_pd(1.0 / 6_227_020_800.0);
    let p7 = _mm256_set1_pd(-1.0 / 1_307_674_368_000.0);

    // 2*asin(sqrt(h))/(2*sqrt(h)) correction series for h <= 0.0032
    let a1 = _mm256_set1_pd(1.0 / 6.0);
    let a2 = _mm256_set1_pd(3.0 / 40.0);
    let a3 = _mm256_set1_pd(5.0 / 112.0);
    let a4 = _mm256_set1_pd(35.0 / 1152.0);
    let a5 = _mm256_set1_pd(63.0 / 2816.0);

    let mut sum_hi = _mm256_setzero_pd();
    let mut sum_lo = _mm256_setzero_pd();

    let x_ptr = xs.as_ptr();
    let y_ptr = ys.as_ptr();

    let mut i = 0_usize;
    while i < vec_edges {
        // SAFETY: `i + 4 <= edge_count = xs.len() - 1`, so indices `i..=i+4`
        // are within `xs` and `ys`.
        let (x0, x1, y0, y1) = unsafe {
            (
                _mm256_loadu_pd(x_ptr.add(i)),
                _mm256_loadu_pd(x_ptr.add(i.wrapping_add(1))),
                _mm256_loadu_pd(y_ptr.add(i)),
                _mm256_loadu_pd(y_ptr.add(i.wrapping_add(1))),
            )
        };

        let dx = _mm256_sub_pd(x1, x0);
        let dy = _mm256_sub_pd(y1, y0);
        let abs_dx = _mm256_andnot_pd(sign_mask, dx);
        let abs_y0 = _mm256_andnot_pd(sign_mask, y0);
        let abs_y1 = _mm256_andnot_pd(sign_mask, y1);
        let max_y = _mm256_max_pd(abs_y0, abs_y1);

        let dlat = _mm256_mul_pd(dy, lat_unit);
        let dlon = _mm256_mul_pd(dx, lon_unit);
        let abs_dlat = _mm256_andnot_pd(sign_mask, dlat);
        let abs_dlon = _mm256_andnot_pd(sign_mask, dlon);
        let max_d = _mm256_max_pd(abs_dlat, abs_dlon);

        // Ordered comparisons reject NaN and Inf automatically.
        let ok_lat = _mm256_cmp_pd::<_CMP_LT_OQ>(max_y, ordinary_lat);
        let ok_dx = _mm256_cmp_pd::<_CMP_LE_OQ>(abs_dx, half_period);
        let ok_min = _mm256_cmp_pd::<_CMP_GE_OQ>(max_d, min_d_limit);
        let ok_max = _mm256_cmp_pd::<_CMP_LE_OQ>(max_d, max_d_limit);
        let ok = _mm256_and_pd(_mm256_and_pd(ok_lat, ok_dx), _mm256_and_pd(ok_min, ok_max));

        if _mm256_movemask_pd(ok) != 0xF {
            for k in 0..4_usize {
                let idx = i.wrapping_add(k);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "idx + 1 <= vec_edges < xs.len() == ys.len()"
                )]
                accumulate_scalar_edge(
                    angles,
                    frame,
                    [xs[idx], xs[idx.wrapping_add(1)]],
                    [ys[idx], ys[idx.wrapping_add(1)]],
                    acc,
                )?;
            }
            i = i.wrapping_add(4);
            continue;
        }

        // sin(dlat / 2) and sin(dlon / 2)
        let ha = _mm256_mul_pd(half, dlat);
        let ha2 = _mm256_mul_pd(ha, ha);
        let a_poly = _mm256_fmadd_pd(
            ha2,
            _mm256_fmadd_pd(ha2, _mm256_fmadd_pd(ha2, s3, s2), s1),
            one,
        );
        let a = _mm256_mul_pd(ha, a_poly);

        let hb = _mm256_mul_pd(half, dlon);
        let hb2 = _mm256_mul_pd(hb, hb);
        let b_poly = _mm256_fmadd_pd(
            hb2,
            _mm256_fmadd_pd(hb2, _mm256_fmadd_pd(hb2, s3, s2), s1),
            one,
        );
        let b = _mm256_mul_pd(hb, b_poly);

        // cos(mid_lat) across full [-pi/2, pi/2] via pi/4 range split.
        let mid_lat = _mm256_mul_pd(_mm256_fmadd_pd(half, dy, y0), lat_unit);
        let abs_mid = _mm256_andnot_pd(sign_mask, mid_lat);
        let high_lat = _mm256_cmp_pd::<_CMP_GT_OQ>(abs_mid, frac_pi_4);
        let high_mask = _mm256_movemask_pd(high_lat);

        let cos_mid = if high_mask == 0 {
            let u2 = _mm256_mul_pd(abs_mid, abs_mid);
            let u4 = _mm256_mul_pd(u2, u2);
            let u8 = _mm256_mul_pd(u4, u4);
            let t0 = _mm256_fmadd_pd(u2, c1, one);
            let t1 = _mm256_fmadd_pd(u2, c3, c2);
            let t2 = _mm256_fmadd_pd(u2, c5, c4);
            let t3 = _mm256_fmadd_pd(u2, c7, c6);
            let hi_part = _mm256_fmadd_pd(u4, _mm256_fmadd_pd(u4, c8, t3), t2);
            _mm256_fmadd_pd(u8, hi_part, _mm256_fmadd_pd(u4, t1, t0))
        } else if high_mask == 0xF {
            let v = _mm256_sub_pd(frac_pi_2, abs_mid);
            let v2 = _mm256_mul_pd(v, v);
            let v4 = _mm256_mul_pd(v2, v2);
            let v8 = _mm256_mul_pd(v4, v4);
            let t0 = _mm256_fmadd_pd(v2, s1, one);
            let t1 = _mm256_fmadd_pd(v2, s3, s2);
            let t2 = _mm256_fmadd_pd(v2, p5, p4);
            let t3 = _mm256_fmadd_pd(v2, p7, p6);
            let poly =
                _mm256_fmadd_pd(v8, _mm256_fmadd_pd(v4, t3, t2), _mm256_fmadd_pd(v4, t1, t0));
            _mm256_mul_pd(v, poly)
        } else {
            let u2 = _mm256_mul_pd(abs_mid, abs_mid);
            let u4 = _mm256_mul_pd(u2, u2);
            let u8 = _mm256_mul_pd(u4, u4);
            let ct0 = _mm256_fmadd_pd(u2, c1, one);
            let ct1 = _mm256_fmadd_pd(u2, c3, c2);
            let ct2 = _mm256_fmadd_pd(u2, c5, c4);
            let ct3 = _mm256_fmadd_pd(u2, c7, c6);
            let cos_val = _mm256_fmadd_pd(
                u8,
                _mm256_fmadd_pd(u4, _mm256_fmadd_pd(u4, c8, ct3), ct2),
                _mm256_fmadd_pd(u4, ct1, ct0),
            );
            let v = _mm256_sub_pd(frac_pi_2, abs_mid);
            let v2 = _mm256_mul_pd(v, v);
            let v4 = _mm256_mul_pd(v2, v2);
            let v8 = _mm256_mul_pd(v4, v4);
            let st0 = _mm256_fmadd_pd(v2, s1, one);
            let st1 = _mm256_fmadd_pd(v2, s3, s2);
            let st2 = _mm256_fmadd_pd(v2, p5, p4);
            let st3 = _mm256_fmadd_pd(v2, p7, p6);
            let sin_val = _mm256_mul_pd(
                v,
                _mm256_fmadd_pd(
                    v8,
                    _mm256_fmadd_pd(v4, st3, st2),
                    _mm256_fmadd_pd(v4, st1, st0),
                ),
            );
            _mm256_blendv_pd(cos_val, sin_val, high_lat)
        };

        let c = _mm256_mul_pd(cos_mid, b);
        let one_minus_b2 = _mm256_fnmadd_pd(b, b, one);
        let h = _mm256_fmadd_pd(_mm256_mul_pd(a, a), one_minus_b2, _mm256_mul_pd(c, c));
        let corr = _mm256_fmadd_pd(
            h,
            _mm256_fmadd_pd(
                h,
                _mm256_fmadd_pd(h, _mm256_fmadd_pd(h, _mm256_fmadd_pd(h, a5, a4), a3), a2),
                a1,
            ),
            one,
        );
        let angle = _mm256_mul_pd(_mm256_mul_pd(two, _mm256_sqrt_pd(h)), corr);

        // Branchless Knuth TwoSum across all 4 lanes.
        let s = _mm256_add_pd(sum_hi, angle);
        let v = _mm256_sub_pd(s, sum_hi);
        let err = _mm256_add_pd(
            _mm256_sub_pd(sum_hi, _mm256_sub_pd(s, v)),
            _mm256_sub_pd(angle, v),
        );
        sum_hi = s;
        sum_lo = _mm256_add_pd(sum_lo, err);

        i = i.wrapping_add(4);
    }

    let mut hi_lanes = [0.0_f64; 4];
    let mut lo_lanes = [0.0_f64; 4];
    // SAFETY: local 4-element arrays have valid storage for 4 `f64`s.
    unsafe {
        _mm256_storeu_pd(hi_lanes.as_mut_ptr(), sum_hi);
        _mm256_storeu_pd(lo_lanes.as_mut_ptr(), sum_lo);
    }
    for (hi, lo) in hi_lanes.into_iter().zip(lo_lanes) {
        acc.add_ordinary(hi);
        acc.lo += lo;
    }
    Ok(vec_edges)
}

fn accumulate_spherical_column(
    xs: &[f64],
    ys: &[f64],
    frame: GeographicFrame,
    acc: &mut SphericalAngleAccum,
) -> Result<()> {
    let angles = SphericalPointAngles::new(frame);
    debug_assert_eq!(xs.len(), ys.len());
    #[cfg(target_arch = "x86_64")]
    let start = if xs.len() >= 5
        && std::arch::is_x86_feature_detected!("avx2")
        && std::arch::is_x86_feature_detected!("fma")
    {
        // SAFETY: AVX2 and FMA support was checked at runtime above.
        unsafe { accumulate_spherical_avx2(xs, ys, &angles, frame, acc)? }
    } else {
        0_usize
    };
    #[cfg(not(target_arch = "x86_64"))]
    let start = 0_usize;
    if let (Some(tail_xs), Some(tail_ys)) = (xs.get(start..), ys.get(start..)) {
        for (&xs_pair, &ys_pair) in tail_xs
            .array_windows::<2>()
            .zip(tail_ys.array_windows::<2>())
        {
            accumulate_scalar_edge(&angles, frame, xs_pair, ys_pair, acc)?;
        }
    }
    Ok(())
}

fn column_length(
    metric: &impl ChartMetric,
    xs: &[f64],
    ys: &[f64],
    frame: GeographicFrame,
) -> Result<ExactDyadic> {
    if let Some(radius) = metric.normal_sphere_radius() {
        let mut acc = SphericalAngleAccum::default();
        accumulate_spherical_column(xs, ys, frame, &mut acc)?;
        return acc.into_dyadic(radius.get());
    }
    super::measure::source_line_length_columns(xs, ys, |records| {
        NormalArc::from_admitted(frame, records)?.map_or_else(
            || Ok(ExactDyadic::zero()),
            |arc| metric.normal_arc_length(&arc),
        )
    })
}

/// Invert physical arclength to the original normal-arc angular parameter.
///
/// `fraction` is in `[0, 1]`; the returned parameter has the same endpoints
/// and is independent of coordinate publication. Attribute evaluation can
/// use it with the source CRS's own surface.
#[expect(
    clippy::float_cmp,
    reason = "endpoint fractions preserve original source parameters"
)]
pub(crate) fn normal_arc_parameter_at_fraction(
    arc: &NormalArc,
    geodesic: &Geodesic,
    frame: GeographicFrame,
    fraction: f64,
) -> Result<f64> {
    if fraction == 0.0 || fraction == 1.0 || geodesic.f.to_bits() == 0.0_f64.to_bits() {
        return Ok(fraction);
    }
    let metric = super::EllipsoidMetric::for_geodesic_at_frame(geodesic, 0, frame);
    super::bisect_arclength_fraction(fraction, |middle| {
        Ok(middle * metric.normal_arc_arclength_ratio(arc, middle, false)?)
    })
}

/// Scale the numerical integral only after measuring the intrinsic source arc.
pub(super) fn measure(arc: &NormalArc, geodesic: &Geodesic) -> Result<ExactDyadic> {
    let integral = mean_speed(arc, geodesic, 1.0, false)?;
    arc.angle()
        .try_product(&ExactDyadic::from_f64(integral))?
        .try_product(&ExactDyadic::from_f64(geodesic.a))
}

/// Normalized partial length with its small endpoint-relative parameter factored out.
#[cfg(test)]
pub(super) fn fraction_ratio(
    arc: &NormalArc,
    geodesic: &Geodesic,
    parameter: f64,
    from_end: bool,
) -> Result<f64> {
    fraction_ratio_with_work(arc, geodesic, parameter, from_end, &mut Unmetered)
}

/// Preserve the existing center quadrature and meter it at the sample owner.
pub(super) fn fraction_ratio_with_work(
    arc: &NormalArc,
    geodesic: &Geodesic,
    parameter: f64,
    from_end: bool,
    work: &mut impl crate::work::Work,
) -> Result<f64> {
    debug_assert!((0.0..=1.0).contains(&parameter));
    let section = mean_speed_impl(arc, geodesic, parameter, from_end, false, work)?;
    let whole = mean_speed_impl(arc, geodesic, 1.0, false, false, work)?;
    Ok(section.value / whole.value)
}

/// Estimate a section-to-whole mean-speed ratio and its practical error.
// An exactly spherical surface has constant unit angular speed.
pub(super) fn fraction_ratio_estimate(
    arc: &NormalArc,
    geodesic: &Geodesic,
    parameter: f64,
    from_end: bool,
    work: &mut impl crate::work::Work,
) -> Result<crate::geometry::MetricEstimate> {
    if geodesic.f == 0.0 {
        return Ok(crate::geometry::MetricEstimate {
            value: 1.0,
            absolute_error: 0.0,
        });
    }
    let section = mean_speed_impl(arc, geodesic, parameter, from_end, true, work)?;
    let whole = mean_speed_impl(arc, geodesic, 1.0, false, true, work)?;
    Ok(super::path_integral::ratio_estimate(section, whole))
}

/// Integrate on a unit interval so a tiny section retains its mean speed.
fn mean_speed(arc: &NormalArc, geodesic: &Geodesic, parameter: f64, from_end: bool) -> Result<f64> {
    Ok(mean_speed_impl(arc, geodesic, parameter, from_end, false, &mut Unmetered)?.value)
}

// An exactly spherical surface has constant unit angular speed.
fn mean_speed_impl(
    arc: &NormalArc,
    geodesic: &Geodesic,
    parameter: f64,
    from_end: bool,
    estimate: bool,
    work: &mut impl crate::work::Work,
) -> Result<super::path_integral::IntegralEstimate> {
    work.charge_into_error(1)?;
    if geodesic.f == 0.0 {
        return Ok(super::path_integral::IntegralEstimate {
            value: 1.0,
            error: 0.0,
        });
    }
    let angle =
        ExactRational::from_dyadic(arc.angle().try_clone_with_work(work)?).round_with_work(work)?;
    let span = parameter * angle;
    // A complete integral has no preferred traversal direction. On a prolate
    // surface its sharpest speed variation occurs near the equator; anchor at
    // the nearer endpoint so that this small normal component is not recovered
    // by subtracting endpoint-scale terms during quadrature.
    let from_end = if parameter.to_bits() == 1.0_f64.to_bits() && geodesic.f < 0.0 {
        work.charge_into_error(2)?;
        let start = arc.endpoint_normal(false);
        let end = arc.endpoint_normal(true);
        end[2].abs() < start[2].abs()
    } else {
        from_end
    };
    let signed_span = if from_end { -span } else { span };
    work.charge_into_error(1)?;
    let (endpoint, endpoint_tangent) = arc.endpoint_differential(from_end, angle);
    let speed = |unit: f64| {
        let (normal @ [x, y, _], tangent) =
            NormalArc::rotate_differential(endpoint, endpoint_tangent, unit * signed_span);
        normal_direction_unit_velocity(normal, tangent, geodesic.f, y.atan2(x)).0
    };
    let axis_ratio = 1.0 - geodesic.f;
    let eccentric_scale = axis_ratio.max(axis_ratio.recip());
    if estimate {
        super::path_integral::integrate_with_estimate(0.0, 1.0, speed, work)
    } else {
        let value = if span * eccentric_scale <= super::affine_latitude::ONE_DEGREE {
            super::path_integral::gauss4::<true>(0.0, 1.0, speed, work)?
        } else {
            super::path_integral::integrate(0.0, 1.0, speed, work)?
        };
        Ok(super::path_integral::IntegralEstimate { value, error: 0.0 })
    }
}
