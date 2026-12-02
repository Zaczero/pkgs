use geographiclib_rs::Geodesic;

use crate::crs::RuntimeState;
use crate::crs::geodesic::{
    EllipsoidMetric, GeodesicCalculation, Result, finite, with_geodesic_at,
};
use crate::geographic::GeographicFrame;
use crate::geometry::{Coordinates, GeodesicMetric as _, Point, Shape};

/// Measure admitted points on the selected geodesic's measuring surface.
fn admitted_point_distance(
    metric: &EllipsoidMetric<'_>,
    radius: Option<crate::crs::SphereRadius>,
    frame: GeographicFrame,
    left: Point,
    right: Point,
) -> Result<f64> {
    if let Some(radius) = radius {
        return crate::geometry::round_nonnegative_distance(
            crate::crs::spherical_point_distance_wide(frame, radius, left, right)?,
        );
    }
    finite(
        metric.segment_length(left, right),
        GeodesicCalculation::Distance,
    )
}

// Zero selects coordinate identity rather than a rounded distance.
fn admitted_point_dwithin(
    metric: &EllipsoidMetric<'_>,
    radius: Option<crate::crs::SphereRadius>,
    frame: GeographicFrame,
    left: Point,
    right: Point,
    distance: f64,
) -> Result<bool> {
    if distance == 0.0 {
        return Ok(frame.quotient_vertex(left.x, left.y) == frame.quotient_vertex(right.x, right.y));
    }
    Ok(admitted_point_distance(metric, radius, frame, left, right)? <= distance)
}

/// Element-wise geodesic distances between packed lon/lat columns (array ×
/// array point pairs). Domain validation runs over both columns; the caller
/// must resolve the geodesic once and pass it in (no per-pair CRS/cache work).
pub(crate) fn geodesic_point_pair_distances(
    geodesic: &Geodesic,
    left_xs: &[f64],
    left_ys: &[f64],
    right_xs: &[f64],
    right_ys: &[f64],
    frame: GeographicFrame,
) -> Result<Vec<f64>> {
    crate::crs::ensure_geographic_columns_in_frame(frame, left_xs, left_ys)?;
    crate::crs::ensure_geographic_columns_in_frame(frame, right_xs, right_ys)?;
    let output_len = left_xs
        .len()
        .min(left_ys.len())
        .min(right_xs.len())
        .min(right_ys.len());
    if output_len != 0 {
        super::metric_model::ensure_measuring_geodesic(geodesic)?;
    }
    let radius = crate::crs::SphereRadius::from_geodesic(geodesic);
    let mut values = Vec::with_capacity(output_len);
    if let Some(radius) = radius {
        let angles = super::edge_distance::SphericalPointAngles::new(frame);
        let r = radius.get();
        for ((&lx, &ly), (&rx, &ry)) in std::iter::zip(
            std::iter::zip(left_xs, left_ys),
            std::iter::zip(right_xs, right_ys),
        ) {
            if let Some((angle, scale)) = angles.measure([lx, rx], [ly, ry])
                && scale.to_bits() == 1.0_f64.to_bits()
            {
                let d = angle * r;
                if d.is_normal() || angle == 0.0 {
                    values.push(d);
                    continue;
                }
            }
            values.push(crate::geometry::round_nonnegative_distance(
                crate::crs::spherical_point_distance_wide(
                    frame,
                    radius,
                    Point::new_raw_xy(lx, ly),
                    Point::new_raw_xy(rx, ry),
                )?,
            )?);
        }
    } else if frame == GeographicFrame::crs84() {
        for ((&lx, &ly), (&rx, &ry)) in std::iter::zip(
            std::iter::zip(left_xs, left_ys),
            std::iter::zip(right_xs, right_ys),
        ) {
            let value = finite(
                super::ellipsoid_metric::inverse_distance(geodesic, lx, ly, rx, ry),
                GeodesicCalculation::Distance,
            )?;
            values.push(value);
        }
    } else {
        let metric = EllipsoidMetric::for_geodesic_at_frame(geodesic, 0, frame);
        for ((&lx, &ly), (&rx, &ry)) in std::iter::zip(
            std::iter::zip(left_xs, left_ys),
            std::iter::zip(right_xs, right_ys),
        ) {
            let value = finite(
                metric.segment_length(Point::new_raw_xy(lx, ly), Point::new_raw_xy(rx, ry)),
                GeodesicCalculation::Distance,
            )?;
            values.push(value);
        }
    }
    Ok(values)
}

/// Direct distance for one geographic point pair. This is the point arm of
/// the prepared-pair path without constructing transient prepared plans.
pub(crate) fn geodesic_point_pair_distance(
    geodesic: &Geodesic,
    left: Point,
    right: Point,
    frame: GeographicFrame,
    runtime_generation: u64,
) -> Result<f64> {
    crate::crs::ensure_geographic_lonlat_in_frame(frame, left.x, left.y)?;
    crate::crs::ensure_geographic_lonlat_in_frame(frame, right.x, right.y)?;
    super::metric_model::ensure_measuring_geodesic(geodesic)?;
    let metric = EllipsoidMetric::for_geodesic_at_frame(geodesic, runtime_generation, frame);
    admitted_point_distance(
        &metric,
        crate::crs::SphereRadius::from_geodesic(geodesic),
        frame,
        left,
        right,
    )
}

/// Element-wise geodesic `dwithin` over packed lon/lat columns (array × array
/// point pairs). Compares each pair's geodesic distance against `distance`
/// (meters); domain validation matches [`geodesic_point_pair_distances`].
pub(crate) fn geodesic_point_pair_dwithin(
    geodesic: &Geodesic,
    left_xs: &[f64],
    left_ys: &[f64],
    right_xs: &[f64],
    right_ys: &[f64],
    distance: f64,
    frame: GeographicFrame,
) -> Result<Vec<bool>> {
    crate::crs::ensure_geographic_columns_in_frame(frame, left_xs, left_ys)?;
    crate::crs::ensure_geographic_columns_in_frame(frame, right_xs, right_ys)?;
    let output_len = left_xs
        .len()
        .min(left_ys.len())
        .min(right_xs.len())
        .min(right_ys.len());
    if output_len != 0 {
        super::metric_model::ensure_measuring_geodesic(geodesic)?;
    }
    if distance.is_infinite() && distance.is_sign_positive() {
        return Ok(vec![true; output_len]);
    }
    let metric = EllipsoidMetric::for_geodesic_at_frame(geodesic, 0, frame);
    let radius = crate::crs::SphereRadius::from_geodesic(geodesic);
    let mut values = Vec::with_capacity(output_len);
    for ((&lx, &ly), (&rx, &ry)) in std::iter::zip(
        std::iter::zip(left_xs, left_ys),
        std::iter::zip(right_xs, right_ys),
    ) {
        let left = Point::new_raw_xy(lx, ly);
        let right = Point::new_raw_xy(rx, ry);
        values.push(admitted_point_dwithin(
            &metric, radius, frame, left, right, distance,
        )?);
    }
    Ok(values)
}

/// Direct `dwithin` for one geographic point pair, matching the prepared
/// point-pair comparison at the threshold.
pub(crate) fn geodesic_point_pair_dwithin_one(
    geodesic: &Geodesic,
    left: Point,
    right: Point,
    distance: f64,
    frame: GeographicFrame,
    runtime_generation: u64,
) -> Result<bool> {
    crate::crs::ensure_geographic_lonlat_in_frame(frame, left.x, left.y)?;
    crate::crs::ensure_geographic_lonlat_in_frame(frame, right.x, right.y)?;
    super::metric_model::ensure_measuring_geodesic(geodesic)?;
    let metric = EllipsoidMetric::for_geodesic_at_frame(geodesic, runtime_generation, frame);
    if distance.is_infinite() && distance.is_sign_positive() {
        return Ok(true);
    }
    admitted_point_dwithin(
        &metric,
        crate::crs::SphereRadius::from_geodesic(geodesic),
        frame,
        left,
        right,
        distance,
    )
}

/// Admit and classify point columns against one geographic target.
pub(crate) fn geodesic_points_dwithin(
    crs: &str,
    xs: &[f64],
    ys: &[f64],
    target: Point,
    distance: f64,
    frame: GeographicFrame,
    state: &RuntimeState,
) -> Result<Vec<bool>> {
    crate::crs::ensure_geographic_lonlat_in_frame(frame, target.x, target.y)?;
    crate::crs::ensure_geographic_columns_in_frame(frame, xs, ys)?;
    let output_len = xs.len().min(ys.len());
    with_geodesic_at(crs, state, |geodesic| {
        if output_len != 0 {
            super::metric_model::ensure_measuring_geodesic(geodesic)?;
        }
        if distance.is_infinite() && distance.is_sign_positive() {
            return Ok(vec![true; output_len]);
        }
        let metric = EllipsoidMetric::for_geodesic_at_frame(geodesic, state.generation, frame);
        let radius = crate::crs::SphereRadius::from_geodesic(geodesic);
        let mut values = Vec::with_capacity(output_len);
        for (&x, &y) in std::iter::zip(xs, ys) {
            values.push(admitted_point_dwithin(
                &metric,
                radius,
                frame,
                Point::new_raw_xy(x, y),
                target,
                distance,
            )?);
        }
        Ok(values)
    })
}

pub(crate) fn geodesic_point_distances(
    crs: &str,
    xs: &[f64],
    ys: &[f64],
    target: Point,
    frame: GeographicFrame,
    state: &RuntimeState,
) -> Result<Vec<f64>> {
    crate::crs::ensure_geographic_lonlat_in_frame(frame, target.x, target.y)?;
    crate::crs::ensure_geographic_columns_in_frame(frame, xs, ys)?;
    let output_len = xs.len().min(ys.len());
    with_geodesic_at(crs, state, |geodesic| {
        if output_len != 0 {
            super::metric_model::ensure_measuring_geodesic(geodesic)?;
        }
        let radius = crate::crs::SphereRadius::from_geodesic(geodesic);
        let mut values = Vec::with_capacity(output_len);
        if let Some(radius) = radius {
            let angles = super::edge_distance::SphericalPointAngles::new(frame);
            let r = radius.get();
            for (&x, &y) in std::iter::zip(xs, ys) {
                if let Some((angle, scale)) = angles.measure([x, target.x], [y, target.y])
                    && scale.to_bits() == 1.0_f64.to_bits()
                {
                    let d = angle * r;
                    if d.is_normal() || angle == 0.0 {
                        values.push(d);
                        continue;
                    }
                }
                values.push(crate::geometry::round_nonnegative_distance(
                    crate::crs::spherical_point_distance_wide(
                        frame,
                        radius,
                        Point::new_raw_xy(x, y),
                        target,
                    )?,
                )?);
            }
        } else if frame == GeographicFrame::crs84() {
            for (&x, &y) in std::iter::zip(xs, ys) {
                let value = finite(
                    super::ellipsoid_metric::inverse_distance(geodesic, x, y, target.x, target.y),
                    GeodesicCalculation::Distance,
                )?;
                values.push(value);
            }
        } else {
            let metric = EllipsoidMetric::for_geodesic_at_frame(geodesic, state.generation, frame);
            for (&x, &y) in std::iter::zip(xs, ys) {
                let value = finite(
                    metric.segment_length(Point::new_raw_xy(x, y), target),
                    GeodesicCalculation::Distance,
                )?;
                values.push(value);
            }
        }
        Ok(values)
    })
}

/// Discrete Fréchet distance on an admitted selected measuring surface.
///
/// The source shapes own their curve model and densification. Point-pair
/// distances in the coupling use the selected surface, with sphere scaling
/// retained wide until each distance is rounded.
pub(crate) fn selected_geodesic_frechet_with_scratch(
    metric: &crate::crs::GeodesicMetric,
    a: &Shape,
    b: &Shape,
    scratch: &mut crate::geometry::FrechetDpScratch,
) -> Result<f64> {
    crate::crs::ensure_geographic_domain_in_frame(metric.frame, a)?;
    crate::crs::ensure_geographic_domain_in_frame(metric.frame, b)?;
    let left = a.single_linework()?;
    let right = b.single_linework()?;
    metric.ensure_measuring_surface()?;
    if crate::geometry::same_xy_coordinates(left, right) {
        return Ok(0.0);
    }
    let adapter = EllipsoidMetric::for_geodesic_at_frame(
        &metric.geodesic,
        metric.state.generation,
        metric.frame,
    );
    let radius = metric.spherical_radius();
    let allowance = adapter
        .geodesic_numerical_policy()
        .evaluation_allowance(2.0);
    let distance = |a, b| admitted_point_distance(&adapter, radius, metric.frame, a, b);
    if left.coord_count() <= right.coord_count() {
        frechet_dp_with_distance(left, right, scratch, allowance, distance)
    } else {
        frechet_dp_with_distance(right, left, scratch, allowance, distance)
    }
}

/// Greedy diagonal-walk upper bound on the discrete Fréchet bottleneck.
///
/// The walk is linear in the two input sizes and tight when the curves are
/// close, where bounding the DP band saves the most work.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "the DP calls this only for nonempty admitted rows and each index advances only while below its row length"
)]
fn frechet_greedy_with<S: Coordinates + ?Sized, L: Coordinates + ?Sized, E>(
    short: &S,
    long: &L,
    mut distance: impl FnMut(Point, Point) -> std::result::Result<f64, E>,
) -> std::result::Result<f64, E> {
    let (width, length) = (short.coord_count(), long.coord_count());
    let (mut i, mut j) = (0_usize, 0_usize);
    let mut bottleneck = distance(long.nth_coord(0), short.nth_coord(0))?;
    while i + 1 < length || j + 1 < width {
        let (down, right) = (i + 1 < length, j + 1 < width);
        (i, j) = if down && right {
            let (diag, dn, dr) = (
                distance(long.nth_coord(i + 1), short.nth_coord(j + 1))?,
                distance(long.nth_coord(i + 1), short.nth_coord(j))?,
                distance(long.nth_coord(i), short.nth_coord(j + 1))?,
            );
            if diag <= dn && diag <= dr {
                (i + 1, j + 1)
            } else if dn <= dr {
                (i + 1, j)
            } else {
                (i, j + 1)
            }
        } else if down {
            (i + 1, j)
        } else {
            (i, j + 1)
        };
        bottleneck = bottleneck.max(distance(long.nth_coord(i), short.nth_coord(j))?);
    }
    Ok(bottleneck)
}

/// The discrete-Fréchet coupling DP with `short` as the rolling-row dimension,
/// over geodesic edge distances (no squaring — the geodesic metric is already
/// the distance). Mirrors [`frechet_dp_columns`] in the geometry layer: band
/// pruning around [`frechet_greedy_with`], within the backend's
/// evaluation allowance of the full table.
#[cfg(test)]
pub(crate) fn geodesic_frechet_dp<S: Coordinates + ?Sized, L: Coordinates + ?Sized>(
    metric: &EllipsoidMetric<'_>,
    short: &S,
    long: &L,
) -> f64 {
    let mut scratch = crate::geometry::FrechetDpScratch::default();
    geodesic_frechet_dp_with_scratch(metric, short, long, &mut scratch)
}

#[cfg(test)]
pub(crate) fn geodesic_frechet_dp_with_scratch<S: Coordinates + ?Sized, L: Coordinates + ?Sized>(
    metric: &EllipsoidMetric<'_>,
    short: &S,
    long: &L,
    scratch: &mut crate::geometry::FrechetDpScratch,
) -> f64 {
    let allowance = metric.geodesic_numerical_policy().evaluation_allowance(2.0);
    match frechet_dp_with_distance(short, long, scratch, allowance, |a, b| {
        Ok::<_, std::convert::Infallible>(metric.segment_length(a, b))
    }) {
        Ok(value) => value,
        Err(never) => match never {},
    }
}

#[expect(
    clippy::indexing_slicing,
    reason = "rolling rows are sized to width and each cell access is bounded by the live Fréchet predecessor band"
)]
#[expect(
    clippy::arithmetic_side_effects,
    reason = "width is nonzero after the early return and recurrence indices remain within the admitted rows"
)]
fn frechet_dp_with_distance<S: Coordinates + ?Sized, L: Coordinates + ?Sized, E>(
    short: &S,
    long: &L,
    scratch: &mut crate::geometry::FrechetDpScratch,
    allowance: f64,
    mut distance: impl FnMut(Point, Point) -> std::result::Result<f64, E>,
) -> std::result::Result<f64, E> {
    const INF: f64 = f64::INFINITY;
    let width = short.coord_count();
    if width == 0 || long.coord_count() == 0 {
        return Ok(INF);
    }
    // Greedy and DP evaluate the same pairs independently. Transcendental
    // roundoff must not prune the coupling that supplied the upper bound.
    let ub = (frechet_greedy_with(short, long, &mut distance)? + allowance).next_up();
    let (previous, current) = scratch.geodesic_buffers(width);
    previous[..width].fill(INF);
    current[..width].fill(INF);

    let first_long = long.nth_coord(0);
    let mut running = 0.0_f64;
    let (mut prev_lo, mut prev_hi) = (0_usize, 0_usize);
    for (index, short_point) in short.iter_coords().enumerate() {
        running = running.max(distance(first_long, short_point)?);
        if running <= ub {
            previous[index] = running;
            prev_hi = index;
        } else {
            break;
        }
    }

    for long_point in long.iter_coords().skip(1) {
        let lo = prev_lo;
        let (mut cur_lo, mut cur_hi) = (usize::MAX, 0_usize);
        let mut left = INF;
        for index in lo..width {
            let prev_j = if index <= prev_hi {
                previous[index]
            } else {
                INF
            };
            let prev_j1 = if index > lo && index - 1 <= prev_hi {
                previous[index - 1]
            } else {
                INF
            };
            let reach = prev_j.min(prev_j1).min(left);
            let value = if reach.is_finite() {
                distance(long_point, short.nth_coord(index))?.max(reach)
            } else {
                INF
            };
            if value <= ub {
                current[index] = value;
                if cur_lo == usize::MAX {
                    cur_lo = index;
                }
                cur_hi = index;
                left = value;
            } else {
                current[index] = INF;
                left = INF;
                if index > prev_hi {
                    break;
                }
            }
        }
        debug_assert_ne!(
            cur_lo,
            usize::MAX,
            "the optimal coupling keeps each row live"
        );
        std::mem::swap(previous, current);
        (prev_lo, prev_hi) = (cur_lo, cur_hi);
    }
    debug_assert_eq!(
        prev_hi,
        width - 1,
        "the coupling reaches its final endpoint"
    );
    Ok(previous[width - 1])
}
