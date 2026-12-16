//! Signed physical integration of original normal-sphere ring occurrences.
//!
//! The unit-sphere geodesic provider measures the same minor normal arcs. Its
//! edge contributions and directed longitude transits retain source winding;
//! the ellipsoid correction is integrated on those original arcs. Region-side
//! selection and whole-surface background belong to the caller.

use std::collections::VecDeque;
use std::sync::OnceLock;

use geographiclib_rs::{Geodesic, InverseGeodesic as _};

use super::{GeographicAreaDensity, normal_arc_authalic_correction, round_geographic_area};
use crate::error::{ResourceError, Result};
use crate::geographic::{
    GeodeticPole, GeographicFrame, NormalArc, stereographic_source_coordinates,
};
use crate::geometry::numerics::product::{ExactSign, two_sum};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    ChartMetric, Coordinates, ExactDyadic, ExactRational, GeometryErrorKind, Polygon, Ring, Shape,
};
use crate::work::{Unmetered, Work};

fn unit_sphere_geodesic() -> &'static Geodesic {
    static UNIT_SPHERE: OnceLock<Geodesic> = OnceLock::new();
    UNIT_SPHERE.get_or_init(|| Geodesic::new(1.0, 0.0))
}

/// Stack-allocated exact Shewchuk floating-point expansion that spills to
/// `ExactDyadic` only on non-finite overflow or capacity exhaustion, preserving
/// bit-exact dyadic summation with zero heap allocations on ordinary rings.
struct ExactFloatSum {
    terms: [f64; 16],
    len: usize,
    wide: ExactDyadic,
}

impl ExactFloatSum {
    const fn zero() -> Self {
        Self {
            terms: [0.0; 16],
            len: 0,
            wide: ExactDyadic::zero(),
        }
    }

    fn add_f64(&mut self, value: f64, work: &mut impl Work) -> Result<()> {
        if value == 0.0 {
            return Ok(());
        }
        if !value.is_finite() {
            return Err(GeometryErrorKind::unrepresentable_output(
                "spherical ring area",
            ));
        }
        let mut q = value;
        let mut next = [0.0_f64; 16];
        let mut out_len = 0_usize;
        for &term in self.terms.iter().take(self.len) {
            let (sum, err) = two_sum(q, term);
            if !sum.is_finite() {
                return self.spill_and_add(value, work);
            }
            if err != 0.0 {
                if out_len < next.len() {
                    #[expect(clippy::indexing_slicing, reason = "out_len < next.len()")]
                    {
                        next[out_len] = err;
                    }
                    out_len = out_len.wrapping_add(1);
                } else {
                    return self.spill_and_add(value, work);
                }
            }
            q = sum;
        }
        if q != 0.0 {
            if out_len < next.len() {
                #[expect(clippy::indexing_slicing, reason = "out_len < next.len()")]
                {
                    next[out_len] = q;
                }
                out_len = out_len.wrapping_add(1);
            } else {
                return self.spill_and_add(value, work);
            }
        }
        if out_len >= 8 {
            if let Some(compressed_len) = compress_expansion(&mut next, out_len) {
                out_len = compressed_len;
            } else {
                return self.spill_and_add(value, work);
            }
        }
        self.terms = next;
        self.len = out_len;
        Ok(())
    }

    fn spill_and_add(&mut self, value: f64, work: &mut impl Work) -> Result<()> {
        self.flush_to_wide(work)?;
        self.wide =
            ExactDyadic::try_add_refs_with_work(&self.wide, &ExactDyadic::from_f64(value), work)?;
        Ok(())
    }

    fn flush_to_wide(&mut self, work: &mut impl Work) -> Result<()> {
        for &term in self.terms.iter().take(self.len) {
            if term != 0.0 {
                self.wide = ExactDyadic::try_add_refs_with_work(
                    &self.wide,
                    &ExactDyadic::from_f64(term),
                    work,
                )?;
            }
        }
        self.len = 0;
        Ok(())
    }

    fn into_exact_dyadic(mut self, work: &mut impl Work) -> Result<ExactDyadic> {
        self.flush_to_wide(work)?;
        Ok(self.wide)
    }
}

/// Exact two-pass Shewchuk compression preserving the real sum of `terms[..len]`.
/// Returns `None` if an intermediate sum overflows `f64`, leaving the caller to
/// spill to `ExactDyadic` from its unmodified state.
#[expect(
    clippy::indexing_slicing,
    reason = "indices stay within 0..len <= terms.len() by construction"
)]
fn compress_expansion(terms: &mut [f64; 16], len: usize) -> Option<usize> {
    if len <= 1 {
        return Some(len);
    }
    let last = len.wrapping_sub(1);
    let mut q = terms[last];
    let mut bottom = last;
    for i in (0..last).rev() {
        let (sum, err) = two_sum(q, terms[i]);
        if !sum.is_finite() {
            return None;
        }
        if err == 0.0 {
            q = sum;
        } else {
            terms[bottom] = sum;
            bottom = bottom.wrapping_sub(1);
            q = err;
        }
    }
    terms[bottom] = q;
    let mut top = 0_usize;
    for i in bottom.wrapping_add(1)..len {
        let (sum, err) = two_sum(terms[i], q);
        if !sum.is_finite() {
            return None;
        }
        if err != 0.0 {
            terms[top] = err;
            top = top.wrapping_add(1);
        }
        q = sum;
    }
    if q != 0.0 {
        terms[top] = q;
        top = top.wrapping_add(1);
    }
    Some(top)
}

/// Original-ring boundary integral and directed longitude winding.
///
/// The signed integral is gauge-dependent and is not a selected region area:
/// the caller must apply the ring's retained side and topological whole-surface
/// background. It can exceed the surface area for repeated traversals.
pub(crate) struct NormalRingIntegral {
    /// Signed physical area before the ring's selected-side composition.
    pub(crate) signed: ExactDyadic,
    /// Directed longitude transits used by the source integral.
    #[cfg(test)]
    transits: i64,
    /// Unit-sphere source integral before the physical surface scale.
    unit_signed: ExactDyadic,
    /// The authalic radius squared, retained without binary64 range loss.
    authalic_radius_squared: ExactDyadic,
}

impl NormalRingIntegral {
    /// Complete measuring-surface area on this receipt's authalic scale.
    pub(crate) fn surface_area(&self, work: &mut impl Work) -> Result<ExactDyadic> {
        ExactDyadic::from_f64(std::f64::consts::TAU)
            .try_product_with_work(&ExactDyadic::from_f64(2.0), work)?
            .try_product_with_work(&self.authalic_radius_squared, work)
    }

    /// Apply an integral whole-surface gauge after orienting the boundary.
    fn selected(
        self,
        side: SurfaceSide,
        background: f64,
        work: &mut impl Work,
    ) -> Result<ExactDyadic> {
        let surface = self.surface_area(work)?;
        let oriented = match side {
            SurfaceSide::Left => self.signed,
            SurfaceSide::Right => self.signed.neg(),
        };
        let offset = surface.try_product_with_work(&ExactDyadic::from_f64(background), work)?;
        oriented.try_add_with_work(offset, work)
    }
}

/// Area of the complete measuring surface, retaining range until publication.
/// Returns an error when the supplied work budget is exhausted.
pub(crate) fn normal_surface_area(
    metric: &impl ChartMetric,
    work: &mut impl Work,
) -> Result<ExactDyadic> {
    normal_surface_area_with_density(&metric.chart_area_density(0.0, GeodeticPole::North), work)
}

fn normal_surface_area_with_density(
    density: &GeographicAreaDensity,
    work: &mut impl Work,
) -> Result<ExactDyadic> {
    let squared = density.normal_authalic_radius_squared(work)?;
    ExactDyadic::from_f64(std::f64::consts::TAU)
        .try_product_with_work(&ExactDyadic::from_f64(2.0), work)?
        .try_product_with_work(&squared, work)
}

/// Unclamped source-arc turning estimate after exact immediate retraces cancel.
///
/// This estimates turning, not the absolute source winding or a selected-side
/// area. A non-exact or ambiguous cusp remains subject to the caller's gauge
/// decision rather than being assigned a topological meaning here.
fn normal_ring_turning(
    ring: &impl Coordinates,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<f64> {
    let mut vertices = VecDeque::with_capacity(ring.coord_count());
    for point in ring.iter_coords() {
        work.charge_into_error(1)?;
        let key = frame.quotient_vertex(point.x, point.y);
        if vertices.back().is_some_and(|(last, _)| *last == key) {
            continue;
        }
        if vertices
            .len()
            .checked_sub(2)
            .and_then(|index| vertices.get(index))
            .is_some_and(|(previous, _)| *previous == key)
        {
            let _ = vertices.pop_back();
        } else {
            vertices.push_back((key, point));
        }
    }
    if vertices.len() > 1
        && vertices.front().map(|(key, _)| key) == vertices.back().map(|(key, _)| key)
    {
        let _ = vertices.pop_back();
    }
    while vertices.len() >= 3 {
        if vertices.back().map(|(key, _)| key) == vertices.get(1).map(|(key, _)| key) {
            let _ = vertices.pop_front();
            let _ = vertices.pop_back();
        } else if vertices
            .get(vertices.len().wrapping_sub(2))
            .map(|(key, _)| key)
            == vertices.front().map(|(key, _)| key)
        {
            let _ = vertices.pop_back();
            let _ = vertices.pop_front();
        } else {
            break;
        }
    }
    if vertices.len() < 3 {
        return Ok(0.0);
    }

    // Only neighboring tangents contribute a vertex turn. Keep the first
    // departure for closure and the preceding arrival for the next vertex.
    let mut sum = 0.0;
    let mut compensation = 0.0;
    let mut turn = |normal: [f64; 3], incoming: [f64; 3], outgoing: [f64; 3]| {
        let [ix, iy, iz] = incoming;
        let [ox, oy, oz] = outgoing;
        let cross = [iy * oz - iz * oy, iz * ox - ix * oz, ix * oy - iy * ox];
        let sine = normal.iter().zip(cross).map(|(a, b)| a * b).sum::<f64>();
        let cosine = incoming
            .iter()
            .zip(outgoing.iter())
            .map(|(a, b)| a * b)
            .sum::<f64>();
        let corrected = sine.atan2(cosine) - compensation;
        let next = sum + corrected;
        compensation = (next - sum) - corrected;
        sum = next;
    };
    let mut first = None;
    let mut previous = None;
    for ((_, start), (_, end)) in vertices
        .iter()
        .zip(vertices.iter().cycle().skip(1))
        .take(vertices.len())
    {
        work.charge_into_error(1)?;
        let Some(arc) = NormalArc::from_admitted(frame, &[*start, *end])? else {
            continue;
        };
        let angle = ExactRational::from_dyadic(arc.angle().clone()).round_with_work(work)?;
        let (_, start_tangent) = arc.endpoint_differential(false, angle);
        let (end_normal, end_tangent) = arc.endpoint_differential(true, angle);
        if let Some((normal, incoming)) = previous {
            work.charge_into_error(1)?;
            turn(normal, incoming, start_tangent);
        } else {
            first = Some(start_tangent);
        }
        previous = Some((end_normal, end_tangent));
    }
    if let (Some((normal, incoming)), Some(outgoing)) = (previous, first) {
        work.charge_into_error(1)?;
        turn(normal, incoming, outgoing);
    }
    Ok(sum)
}

/// Local solid angle when ordinary binary64 edge areas lose their scale.
///
/// A source-vertex stereographic fan retains each triangle's small numerator
/// and denominator as dyadics. For this local regime, `atan(x) = x` to
/// substantially better than binary64 relative precision. This is a
/// numerical area evaluation, not an incidence or ring-validity predicate.
fn small_normal_ring_integral(
    ring: &impl Coordinates,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<Option<ExactDyadic>> {
    let Some(anchor) = ring.first_coord() else {
        return Ok(None);
    };
    let limit = ExactDyadic::from_f64(f64::EPSILON);
    let mut total = ExactDyadic::zero();
    let mut previous: Option<[ExactDyadic; 3]> = None;
    for point in ring.iter_coords().skip(1) {
        work.charge_into_error(1)?;
        match NormalArc::from_admitted(frame, &[anchor, point]) {
            Ok(Some(arc)) if arc.angle().cmp_magnitude(&limit).is_gt() => return Ok(None),
            Ok(Some(_) | None) => {},
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
                ) =>
            {
                return Ok(None);
            },
            Err(error) => return Err(error),
        }
        let current = stereographic_source_coordinates(frame, anchor, point)?;
        if let Some(prior) = previous.as_ref() {
            let [ax, ay, aw] = prior;
            let [bx, by, bw] = &current;
            let weights = aw.try_product_with_work(bw, work)?;
            let cross = ax
                .try_product_with_work(by, work)?
                .try_subtract_with_work(ay.try_product_with_work(bx, work)?, work)?;
            let numerator = weights.try_product_with_work(&cross, work)?;
            if !numerator.is_zero() {
                let a_norm = ax
                    .try_product_with_work(ax, work)?
                    .try_add_with_work(ay.try_product_with_work(ay, work)?, work)?;
                let b_norm = bx
                    .try_product_with_work(bx, work)?
                    .try_add_with_work(by.try_product_with_work(by, work)?, work)?;
                let dot = ax
                    .try_product_with_work(bx, work)?
                    .try_add_with_work(ay.try_product_with_work(by, work)?, work)?;
                let denominator = a_norm
                    .try_product_with_work(&b_norm, work)?
                    .try_add_with_work(weights.try_product_with_work(&dot, work)?, work)?;
                let term = scaled_small_ratio(&numerator, &denominator, work)?;
                total = total.try_add_with_work(term, work)?;
            }
        }
        previous = Some(current);
    }
    Ok(Some(total))
}

/// Twice a small dyadic ratio, retaining its exponent beyond binary64 range.
fn scaled_small_ratio(
    numerator: &ExactDyadic,
    denominator: &ExactDyadic,
    work: &mut impl Work,
) -> Result<ExactDyadic> {
    debug_assert_eq!(denominator.sign(), ExactSign::Positive);
    let words = denominator.limbs.as_slice();
    let top_word = *words.last().expect("positive denominator is nonzero");
    let whole_words =
        i64::try_from(words.len().wrapping_sub(1)).map_err(|_| ResourceError::SizeOverflow)?;
    let top_bit = i64::from(63_u32.wrapping_sub(top_word.leading_zeros()));
    let exponent = denominator
        .exponent
        .checked_add(
            whole_words
                .checked_mul(64)
                .and_then(|bits| bits.checked_add(top_bit))
                .ok_or(ResourceError::SizeOverflow)?,
        )
        .ok_or(ResourceError::SizeOverflow)?;
    let scale = ExactDyadic::try_from_u128(false, 1, exponent)?;
    let normalized = crate::geometry::round_ratio_with_work(denominator, &scale, work)?;
    let inverse_scale = ExactDyadic::try_from_u128(
        false,
        1,
        exponent.checked_neg().ok_or(ResourceError::SizeOverflow)?,
    )?;
    numerator
        .try_product_with_work(&inverse_scale, work)?
        .try_product_with_work(&ExactDyadic::from_f64(2.0 / normalized), work)
}

/// Measure one spherical polygon's original rings without unioning members.
///
/// Valid rings retain their selected side, including large complements.
/// Invalid rings without an established interior use the magnitude of their
/// original algebraic integral. Holes subtract their excluded side.
pub(crate) fn normal_polygon_area<W: Work>(
    metric: &impl ChartMetric,
    polygon: &Polygon,
    frame: GeographicFrame,
    work: &mut W,
) -> Result<ExactDyadic> {
    normal_polygon_area_with_density(
        &metric.chart_area_density(0.0, GeodeticPole::North),
        polygon,
        frame,
        work,
    )
}

/// Measure a spherical polygon directly on a sphere of explicit `radius`.
pub(crate) fn normal_sphere_polygon_area(
    radius: f64,
    polygon: &Polygon,
    frame: GeographicFrame,
) -> Result<f64> {
    let density = GeographicAreaDensity::sphere(radius);
    let area = normal_polygon_area_with_density(&density, polygon, frame, &mut Unmetered)?;
    round_geographic_area(&area)
}

/// Measure a spherical multipolygon directly on a sphere of explicit `radius`.
pub(crate) fn normal_sphere_multipolygon_area(
    radius: f64,
    polygons: &[Polygon],
    frame: GeographicFrame,
) -> Result<f64> {
    let density = GeographicAreaDensity::sphere(radius);
    let area = normal_multipolygon_area_with_density(&density, polygons, frame, &mut Unmetered)?;
    round_geographic_area(&area)
}

fn normal_polygon_area_with_density<W: Work>(
    density: &GeographicAreaDensity,
    polygon: &Polygon,
    frame: GeographicFrame,
    work: &mut W,
) -> Result<ExactDyadic> {
    if polygon.is_full() {
        return normal_surface_area_with_density(density, work);
    }
    let mut total = ExactDyadic::zero();
    for (index, ring) in polygon.rings().enumerate() {
        let interior = polygon.ring_interior(index).ok_or_else(|| {
            GeometryErrorKind::message("geographic source polygons require admitted interior sides")
        })?;
        let is_hole = index != 0;
        let side = if is_hole {
            interior.reversed()
        } else {
            interior
        };
        let area = normal_ring_area_with_density(density, ring, frame, side, work)?;
        total = if is_hole {
            total.try_subtract_with_work(area, work)?
        } else {
            total.try_add_with_work(area, work)?
        };
    }
    Ok(total)
}

/// Sum each stored spherical polygon member without occupied-support union.
///
/// Collections use the separate selected-support union owner instead.
pub(crate) fn normal_multipolygon_area<W: Work>(
    metric: &impl ChartMetric,
    polygons: &[Polygon],
    frame: GeographicFrame,
    work: &mut W,
) -> Result<ExactDyadic> {
    normal_multipolygon_area_with_density(
        &metric.chart_area_density(0.0, GeodeticPole::North),
        polygons,
        frame,
        work,
    )
}

fn normal_multipolygon_area_with_density<W: Work>(
    density: &GeographicAreaDensity,
    polygons: &[Polygon],
    frame: GeographicFrame,
    work: &mut W,
) -> Result<ExactDyadic> {
    let mut total = ExactDyadic::zero();
    for polygon in polygons {
        let area = normal_polygon_area_with_density(density, polygon, frame, work)?;
        total = total.try_add_with_work(area, work)?;
    }
    Ok(total)
}

/// Resolve one original ring's selected physical area.
///
/// Turning determines the whole-surface gauge for a valid simple ring. The
/// existing spherical validity owner is consulted only when that selected
/// result differs from invalid-ring arithmetic magnitude; its faces never
/// contribute to the measurement.
#[expect(
    clippy::float_cmp,
    reason = "the rounded turning index is an integral multiple of one"
)]
fn normal_ring_area_with_density(
    density: &GeographicAreaDensity,
    ring: &Ring,
    frame: GeographicFrame,
    side: SurfaceSide,
    work: &mut impl Work,
) -> Result<ExactDyadic> {
    let mut headings = Some(RingHeadings::default());
    let receipt = integrate_ring_with_density(density, ring, frame, work, |edge| {
        if let Some(state) = &mut headings
            && !edge.is_some_and(|headings| state.push(headings))
        {
            headings = None;
        }
    })?;
    let magnitude = receipt.signed.clone().abs();
    if magnitude.is_zero() {
        return Ok(magnitude);
    }
    let unit = ExactRational::from_dyadic(receipt.unit_signed.clone()).round_with_work(work)?;
    let turning = match headings.and_then(RingHeadings::finish) {
        Some(turn) => turn,
        None => normal_ring_turning(ring, frame, work)?,
    };
    let index = ((unit + turning) / std::f64::consts::TAU).round();
    if index.rem_euclid(2.0) != 1.0 {
        return Ok(magnitude);
    }
    let background = match side {
        SurfaceSide::Left => (1.0 - index) * 0.5,
        SurfaceSide::Right => f64::midpoint(1.0, index),
    };
    let sign_matches_side = matches!(
        (side, receipt.signed.sign()),
        (SurfaceSide::Left, ExactSign::Positive) | (SurfaceSide::Right, ExactSign::Negative)
    );
    if background == 0.0 && sign_matches_side {
        return Ok(magnitude);
    }
    let candidate = receipt.selected(side, background, work)?;
    if candidate == magnitude {
        return Ok(magnitude);
    }
    let ring_shape = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(ring.clone(), side),
        Vec::new(),
    ));
    if crate::geometry::spherical_validity(&ring_shape, frame)?.is_some() {
        Ok(magnitude)
    } else {
        Ok(candidate)
    }
}

/// The east/north tangent of an admitted directed arc at each endpoint.
/// Positive rescaling does not change a heading; no normalization is needed.
type SectionHeadings = [[f64; 2]; 2];

/// Forward geodesic headings already evaluated for ordinary spherical sections.
/// A turn near a reversal has two possible signs: leave its winding to the
/// original-source path, which also removes exact immediate retraces.
#[derive(Default)]
struct RingHeadings {
    first: Option<[f64; 2]>,
    arrival: [f64; 2],
    radians: f64,
}

impl RingHeadings {
    fn push(&mut self, [departure, arrival]: SectionHeadings) -> bool {
        if self.first.is_some() {
            if !self.turn(departure) {
                return false;
            }
        } else {
            self.first = Some(departure);
        }
        self.arrival = arrival;
        true
    }

    fn turn(&mut self, [east, north]: [f64; 2]) -> bool {
        let [previous_east, previous_north] = self.arrival;
        let sine = previous_east * north - previous_north * east;
        let cosine = previous_east * east + previous_north * north;
        // A signed turn near a reversal is not robust enough to select a gauge.
        if cosine < 0.0 && sine.abs() <= -cosine * 1e-4_f64.to_radians() {
            return false;
        }
        self.radians += sine.atan2(cosine);
        true
    }

    fn finish(mut self) -> Option<f64> {
        let first = self.first?;
        self.turn(first).then_some(self.radians)
    }
}

const POLAR_LATITUDE_DEGREES: f64 = 89.0;

/// Area in the equatorial gauge and forward tangents for an ordinary local arc.
/// The endpoints are already admitted degrees, east and north positive. Poles,
/// seam lifts and longer arcs keep the source-conditioned integration path.
fn ordinary_spherical_section(
    [lon0, lat0]: [f64; 2],
    [lon1, lat1]: [f64; 2],
) -> Option<(f64, Option<SectionHeadings>)> {
    let lon_delta = lon1 - lon0;
    let lat_delta = lat1 - lat0;
    if lon0.abs().max(lon1.abs()) >= 180.0
        || lat0.abs().max(lat1.abs()) >= POLAR_LATITUDE_DEGREES
        || lon_delta.abs().max(lat_delta.abs()) >= 45.0
    {
        return None;
    }
    let (sin_lon, cos_lon) = (0.5 * lon_delta).to_radians().sin_cos();
    let (sin_lat, cos_lat) = (0.5 * lat_delta).to_radians().sin_cos();
    let (sin_mid, cos_mid) = f64::midpoint(lat0, lat1).to_radians().sin_cos();
    // Karney's half-angle formula for the excess simplifies on a sphere to
    // tan(Δlon/2) sin(midlat) / cos(Δlat/2). Use the latitude midpoint to
    // retain cancellation when the endpoints straddle the equator.
    let area = 2.0 * (sin_lon * sin_mid).atan2(cos_lon * cos_lat);
    let sin_lon_delta = 2.0 * sin_lon * cos_lon;
    let sin_lat_delta = 2.0 * sin_lat * cos_lat;
    let one_minus_cos_lon = 2.0 * sin_lon * sin_lon;
    let sin0 = sin_mid * cos_lat - cos_mid * sin_lat;
    let sin1 = sin_mid * cos_lat + cos_mid * sin_lat;
    let cos0 = cos_mid * cos_lat + sin_mid * sin_lat;
    let cos1 = cos_mid * cos_lat - sin_mid * sin_lat;
    // Written with half-angle differences, even short courses do not obtain
    // their north component by subtracting two large endpoint products.
    let start = [
        cos1 * sin_lon_delta,
        sin_lat_delta + sin0 * cos1 * one_minus_cos_lon,
    ];
    let end = [
        cos0 * sin_lon_delta,
        sin_lat_delta - sin1 * cos0 * one_minus_cos_lon,
    ];
    let [east, north] = start;
    // The tangent norm is sin(arc). Bounding it below by its largest
    // component is sufficient for the heading separation check.
    let headings = (east.abs().max(north.abs()) > 1e-5_f64.to_radians()).then_some([start, end]);
    Some((area, headings))
}

/// Integrate every original occurrence of a normal-sphere ring.
///
/// Inputs are already admitted in `frame`, including the minor-arc rule.
/// `metric` supplies the measuring surface; it does not reinterpret the source
/// curve. Numerical integration is practical binary64, not a certificate.
pub(crate) fn normal_ring_signed_area(
    metric: &impl ChartMetric,
    ring: &impl Coordinates,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<NormalRingIntegral> {
    integrate_ring_with_density(
        &metric.chart_area_density(0.0, GeodeticPole::North),
        ring,
        frame,
        work,
        |_| {},
    )
}

/// Use a single fan origin for a whole polar ring. Outside the ordinary section range the
/// half-angle tangent product is at most tan²(0.5°), so the solid-angle
/// denominator stays well away from zero even across opposite meridians.
fn polar_fan_sign(
    ring: &impl Coordinates,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<Option<f64>> {
    let Some(first) = ring.first_coord() else {
        return Ok(None);
    };
    let sign = first.y.signum();
    let limit = frame.pole() * (POLAR_LATITUDE_DEGREES / 90.0);
    for point in ring.iter_coords() {
        if point.y * sign < limit {
            return Ok(None);
        }
        work.charge_into_error(1)?;
    }
    Ok(Some(sign * frame.latitude_orientation_sign()))
}

/// Signed excess of (pole, start, end). Compute colatitudes before
/// conversion to radians: subtracting the two meridian gauges from the
/// equator-based edge area instead can erase a metre-scale triangle.
fn polar_excess(sign: f64, lat0: f64, lat1: f64, delta: f64) -> f64 {
    let half_tan = |lat: f64| ((90.0 - lat.abs()) * 0.5).to_radians().tan();
    let product = half_tan(lat0) * half_tan(lat1);
    let (sin, cos) = if delta.abs() > 90.0 {
        let (sin, cos) = (180.0 - delta.abs()).to_radians().sin_cos();
        (sin.copysign(delta), -cos)
    } else {
        delta.to_radians().sin_cos()
    };
    2.0 * sign * (product * sin).atan2(1.0 + product * cos)
}

/// Observe endpoint headings only for well-separated, unsplit physical edges.
fn integrate_ring_with_density(
    density: &GeographicAreaDensity,
    ring: &impl Coordinates,
    frame: GeographicFrame,
    work: &mut impl Work,
    mut observe: impl FnMut(Option<SectionHeadings>),
) -> Result<NormalRingIntegral> {
    let radius_squared = density.normal_authalic_radius_squared(work)?;
    let mut spherical = ExactFloatSum::zero();
    let mut correction = ExactFloatSum::zero();
    let mut transits = 0_i64;
    let unit_sphere = !density.has_normal_authalic_correction();
    let fan = polar_fan_sign(ring, frame, work)?;
    let ordinary_degrees = fan.is_none() && unit_sphere && frame == GeographicFrame::crs84();
    let longitude_unit = frame.longitude().radians_per_unit();
    let latitude_unit = frame.latitude_radians_per_unit();
    for source in ring.segment_pairs() {
        work.charge_into_error(1)?;
        let [start, end] = source;
        if ordinary_degrees
            && let Some((area, headings)) =
                ordinary_spherical_section([start.x, start.y], [end.x, end.y])
        {
            spherical.add_f64(-area, work)?;
            // Strict interior longitudes and this span cannot cross the seam.
            observe(headings);
            continue;
        }
        let (lon0, lat0) = frame
            .to_geodesic_xy(start.x, start.y)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let (lon1, lat1) = frame
            .to_geodesic_xy(end.x, end.y)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        if let Some(sign) = fan {
            observe(None);
            let axis = GeographicFrame::crs84().longitude();
            let connection = axis
                .chart_connection(lon0, lon1)
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
            transits = transits
                .checked_add(i64::from(connection.seam_transit()))
                .ok_or(ResourceError::SizeOverflow)?;
            let delta = connection.retained().delta_native(axis);
            spherical.add_f64(polar_excess(sign, lat0, lat1, delta), work)?;
            if !unit_sphere
                && !frame.spherical_longitude_relation(start.x, end.x, true)?
                && let Some(arc) = NormalArc::from_admitted(frame, &source)?
            {
                let value = normal_arc_authalic_correction(
                    density,
                    arc.endpoint_normal(false),
                    arc.endpoint_normal(true),
                    work,
                )?;
                correction.add_f64(value, work)?;
            }
            continue;
        }
        let sphere = unit_sphere_geodesic();
        // A meridian followed by a parallel bounds the minor arc from above.
        // Two legs below 45 degrees cannot reach the 120-degree split, nor
        // can these longitudes require the opposite-meridian pole gauge.
        // On a sphere the ordinary section needs only its source endpoints.
        if unit_sphere
            && (end.x - start.x).abs() * longitude_unit < std::f64::consts::FRAC_PI_4
            && (end.y - start.y).abs() * latitude_unit < std::f64::consts::FRAC_PI_4
        {
            observe(add_spherical_section(
                sphere,
                (lon0, lat0),
                (lon1, lat1),
                &mut spherical,
                &mut transits,
                work,
            )?);
            continue;
        }
        observe(None);
        if let Some(arc) = NormalArc::from_admitted(frame, &source)? {
            let start = arc.endpoint_normal(false);
            let end = arc.endpoint_normal(true);
            let polar_meridian = if lat0.abs() < 90.0
                && lat1.abs() < 90.0
                && frame.spherical_longitude_relation(source[0].x, source[1].x, true)?
            {
                let sum = ExactDyadic::from_f64(
                    crate::geographic::Latitude::from_admitted(frame, source[0].y).get(),
                )
                .try_add_with_work(
                    ExactDyadic::from_f64(
                        crate::geographic::Latitude::from_admitted(frame, source[1].y).get(),
                    ),
                    work,
                )?;
                match sum.sign() {
                    ExactSign::Zero => None,
                    ExactSign::Positive => Some(frame.latitude_orientation_sign() > 0.0),
                    ExactSign::Negative => Some(frame.latitude_orientation_sign() < 0.0),
                }
            } else {
                None
            };
            if let Some(north) = polar_meridian {
                // The same physical pole has two endpoint longitude gauges.
                // Keep their gauge transition between the two meridian arcs;
                // a rounded differential midpoint cannot choose it.
                let latitude = if north { 90.0 } else { -90.0 };
                let pole = [0.0, 0.0, if north { 1.0 } else { -1.0 }];
                for (a, b) in [
                    ((lon0, lat0), (lon0, latitude)),
                    ((lon0, latitude), (lon1, latitude)),
                    ((lon1, latitude), (lon1, lat1)),
                ] {
                    let _ =
                        add_spherical_section(sphere, a, b, &mut spherical, &mut transits, work)?;
                }
                if density.has_normal_authalic_correction() {
                    for (start, end) in [(start, pole), (pole, end)] {
                        let value = normal_arc_authalic_correction(density, start, end, work)?;
                        correction.add_f64(value, work)?;
                    }
                }
                continue;
            }
            let dot = start.iter().zip(end).map(|(a, b)| a * b).sum::<f64>();
            if dot < -0.5 {
                let midpoint = arc.differential(0.0).0;
                let [x, y, z] = midpoint;
                let middle = (y.atan2(x).to_degrees(), z.atan2(x.hypot(y)).to_degrees());
                work.charge_into_error(1)?;
                for (a, b) in [((lon0, lat0), middle), (middle, (lon1, lat1))] {
                    let _ =
                        add_spherical_section(sphere, a, b, &mut spherical, &mut transits, work)?;
                }
                if density.has_normal_authalic_correction() {
                    for (start, end) in [(start, midpoint), (midpoint, end)] {
                        let value = normal_arc_authalic_correction(density, start, end, work)?;
                        correction.add_f64(value, work)?;
                    }
                }
            } else {
                let _ = add_spherical_section(
                    sphere,
                    (lon0, lat0),
                    (lon1, lat1),
                    &mut spherical,
                    &mut transits,
                    work,
                )?;
                if density.has_normal_authalic_correction() {
                    let value = normal_arc_authalic_correction(density, start, end, work)?;
                    correction.add_f64(value, work)?;
                }
            }
        } else {
            // Coincident pole spellings can carry a nonzero spherical gauge
            // transition even though the physical source arc has zero length.
            // Dropping it makes area depend on the pole's longitude spelling.
            let _ = add_spherical_section(
                sphere,
                (lon0, lat0),
                (lon1, lat1),
                &mut spherical,
                &mut transits,
                work,
            )?;
        }
    }

    // The usual north-based integral adds one hemisphere per transit. A
    // polar fan already includes its pole's signed hemisphere: north needs
    // no offset and south needs a whole surface. Retain the offset exactly
    // so selected-side composition can remove it even for a tiny south cap.
    let transit_scale = (1.0 - fan.unwrap_or(0.0)) * std::f64::consts::TAU;
    let transit_area = ExactDyadic::from_i64(transits)
        .try_product_with_work(&ExactDyadic::from_f64(transit_scale), work)?;
    let spherical = spherical.into_exact_dyadic(work)?;
    let correction = correction.into_exact_dyadic(work)?;
    let mut unit_signed = spherical.try_add_with_work(transit_area, work)?;
    let rounded_unit = ExactRational::from_dyadic(unit_signed.clone()).round_with_work(work)?;
    let local = if rounded_unit.is_normal() {
        None
    } else {
        small_normal_ring_integral(ring, frame, work)?
    };
    let signed = if let Some(local) = local {
        unit_signed = local;
        let anchor = ring
            .first_coord()
            .expect("an admitted nonempty ring has an anchor");
        let (_, latitude) = frame
            .to_geodesic_xy(anchor.x, anchor.y)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let local_scale = density.normal_local_area_scale(latitude.to_radians().sin(), work)?;
        unit_signed.try_product_with_work(&local_scale, work)?
    } else {
        unit_signed
            .try_product_with_work(&radius_squared, work)?
            .try_add_with_work(correction, work)?
    };
    Ok(NormalRingIntegral {
        signed,
        #[cfg(test)]
        transits,
        unit_signed,
        authalic_radius_squared: radius_squared,
    })
}

/// Add one source-conditioned spherical subarc and its signed seam transit.
fn add_spherical_section(
    sphere: &Geodesic,
    (lon0, lat0): (f64, f64),
    (lon1, lat1): (f64, f64),
    spherical: &mut ExactFloatSum,
    transits: &mut i64,
    work: &mut impl Work,
) -> Result<Option<SectionHeadings>> {
    let axis = GeographicFrame::crs84().longitude();
    let polar_start = GeodeticPole::at_degrees(lat0).is_some();
    let (edge_area, transit, headings) = if polar_start || GeodeticPole::at_degrees(lat1).is_some()
    {
        // The physical meridian contributes zero in its own longitude gauge.
        // Any longitude change occurs at the pole, including when only one
        // endpoint is polar. Use the same directed lift for this gauge term
        // and the seam transit, rather than the inverse's half-turn tie.
        let latitude = if polar_start { lat0 } else { lat1 };
        let connection = axis
            .chart_connection(lon0, lon1)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        (
            latitude.signum() * connection.retained().delta_native(axis).to_radians(),
            connection.seam_transit(),
            None,
        )
    } else {
        let (_, start, end, _, _, _, edge_area, arc): (f64, f64, f64, f64, f64, f64, f64, f64) =
            sphere.inverse(lat0, lon0, lat1, lon1);
        let transit = axis
            .chart_transit(lon0, lon1)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        (
            edge_area,
            transit,
            (arc > 1e-5 && lat0.abs().max(lat1.abs()) < POLAR_LATITUDE_DEGREES)
                .then(|| [start, end].map(|azimuth| azimuth.to_radians().sin_cos().into())),
        )
    };
    spherical.add_f64(-edge_area, work)?;
    *transits = transits
        .checked_add(i64::from(transit))
        .ok_or(ResourceError::SizeOverflow)?;
    Ok(headings)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::EllipsoidMetric;
    use crate::geometry::Point;

    fn normal_ring_area(
        metric: &impl ChartMetric,
        ring: &Ring,
        frame: GeographicFrame,
        side: SurfaceSide,
        work: &mut impl Work,
    ) -> Result<ExactDyadic> {
        normal_ring_area_with_density(
            &metric.chart_area_density(0.0, GeodeticPole::North),
            ring,
            frame,
            side,
            work,
        )
    }

    fn ring(points: &[(f64, f64)]) -> Ring {
        Ring::closed(
            points
                .iter()
                .map(|&(x, y)| Point::new_raw_xy(x, y))
                .collect(),
        )
        .unwrap()
    }

    fn signed(metric: &impl ChartMetric, points: &[(f64, f64)]) -> (f64, i64) {
        let result = normal_ring_signed_area(
            metric,
            &ring(points),
            GeographicFrame::crs84(),
            &mut Unmetered,
        )
        .unwrap();
        (
            ExactRational::from_dyadic(result.signed).round().unwrap(),
            result.transits,
        )
    }

    #[test]
    fn pole_gauge_uses_the_transit_connection_in_both_directions() {
        let sphere = Geodesic::new(1.0, 0.0);
        for (latitude, from, to, edge_area, expected_transit) in [
            (90.0, -90.0, 90.0, std::f64::consts::PI, 0),
            (90.0, 90.0, -90.0, -std::f64::consts::PI, 0),
            (-90.0, -90.0, 90.0, -std::f64::consts::PI, 0),
            (-90.0, 90.0, -90.0, std::f64::consts::PI, 0),
            (90.0, 90.0, 270.0, std::f64::consts::PI, 1),
            (90.0, 170.0, -170.0, 20.0_f64.to_radians(), 1),
            (-90.0, 170.0, -170.0, (-20.0_f64).to_radians(), 1),
            (90.0, 0.0, 360.0, 0.0, 0),
        ] {
            let mut spherical = ExactFloatSum::zero();
            let mut transits = 0;
            let _ = add_spherical_section(
                &sphere,
                (from, latitude),
                (to, latitude),
                &mut spherical,
                &mut transits,
                &mut Unmetered,
            )
            .unwrap();
            let actual =
                ExactRational::from_dyadic(spherical.into_exact_dyadic(&mut Unmetered).unwrap())
                    .round()
                    .unwrap();
            approx::assert_abs_diff_eq!(actual, -edge_area, epsilon = 1e-14);
            assert_eq!(transits, expected_transit);
        }
    }

    #[test]
    fn octant_area_is_independent_of_the_poles_written_meridian() {
        let sphere = Geodesic::new(1.0, 0.0);
        let frame = GeographicFrame::crs84();
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        for pole in [-90.0, 90.0] {
            for longitude in [-180.0, -90.0, 0.0, 90.0, 360.0] {
                let points = [(-180.0, 0.0), (-90.0, 0.0), (longitude, pole)];
                let unit = signed(&metric, &points).0;
                let surface = 2.0 * std::f64::consts::TAU;
                let area = unit.abs().rem_euclid(surface);
                approx::assert_abs_diff_eq!(
                    area.min(surface - area),
                    std::f64::consts::FRAC_PI_2,
                    epsilon = 1e-14
                );
            }
        }
    }

    #[test]
    fn original_normal_ring_integral_retains_repeated_traversal() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1.0, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let cap = [(-135.0, 80.0), (-45.0, 80.0), (45.0, 80.0), (135.0, 80.0)];
        let (once, turn) = signed(&metric, &cap);
        approx::assert_relative_eq!(once, 0.061_232_934_148_969_24, max_relative = 1e-13);
        assert_eq!(turn, 1);
        let twice = [cap, cap].concat();
        let (twice_area, twice_turn) = signed(&metric, &twice);
        approx::assert_relative_eq!(twice_area, 2.0 * once, max_relative = 1e-13);
        assert_eq!(twice_turn, 2);
        let reverse = cap.into_iter().rev().collect::<Vec<_>>();
        let (reverse_area, reverse_turn) = signed(&metric, &reverse);
        approx::assert_relative_eq!(reverse_area, -once, max_relative = 1e-13);
        assert_eq!(reverse_turn, -1);
    }

    #[test]
    fn ordinary_spherical_sections_match_reference_excess_and_forward_headings() {
        let sphere = Geodesic::new(1.0, 0.0);
        // References use the stored binary64 degrees, not their printed decimals.
        // In the equatorial gauge, close each minor arc with the two footpoints
        // on the equator. Triangulate (foot0, foot1, end, start), using the
        // oriented solid angle 2 atan2(det(a,b,c), 1 + a·b + b·c + c·a).
        // Forward azimuths (degrees clockwise from north) project (start × end) × p
        // onto local east/north at each endpoint p. Values rounded from 76 digits.
        let samples: [(_, f64, [f64; 2]); 6] = [
            (
                [[-47.0, -28.0], [-46.0, -27.5]],
                -0.008_126_745_354_667_777,
                [60.767_950_711_916_97, 60.302_322_501_916_954],
            ),
            (
                [[-10.0, -20.0], [18.0, 20.000_001]],
                4.630_870_232_534_978e-9,
                [36.091_536_057_787_636, 36.091_536_323_116_955],
            ),
            ([[-123.0, 86.0], [-93.0, 87.0]], 0.522_685_066_716_855, [
                46.947_366_792_486_26,
                76.895_015_129_875_92,
            ]),
            (
                [[1.0, 42.0], [1.000_000_001, 42.000_1]],
                1.167_854_449_185_817e-11,
                [0.000_425_789_986_745_415, 0.000_425_790_655_876_725_2],
            ),
            ([[0.0, 25.0], [0.0, 20.0]], 0.0, [180.0, 180.0]),
            ([[-12.0, 0.0], [22.0, 0.0]], 0.0, [90.0, 90.0]),
        ];
        for ([a, b], excess, [initial, terminal]) in samples {
            for ([[x0, y0], [x1, y1]], sign, azimuths) in [
                ([a, b], 1.0, [initial, terminal]),
                ([b, a], -1.0, [terminal, initial]),
            ] {
                let (_, start, end, _, _, _, geodesic_area, _): (
                    f64,
                    f64,
                    f64,
                    f64,
                    f64,
                    f64,
                    f64,
                    f64,
                ) = sphere.inverse(y0, x0, y1, x1);
                let (area, headings) = ordinary_spherical_section([x0, y0], [x1, y1]).unwrap();
                // The local formula resolves the latitude midpoint before evaluating
                // the excess. GeographicLib combines endpoint latitudes instead:
                // its roundoff near the equator scales with the opposing terms,
                // not just their small residual. Both zero-area controls stay exact.
                let roundoff = 32.0 * f64::EPSILON;
                let edge_scale = (x1 - x0).to_radians().abs() * y0.abs().max(y1.abs()).to_radians();
                approx::assert_abs_diff_eq!(area, sign * excess, epsilon = roundoff * excess.abs());
                approx::assert_abs_diff_eq!(
                    geodesic_area,
                    sign * excess,
                    epsilon = roundoff * edge_scale
                );
                for (([east, north], azimuth), reference) in headings
                    .unwrap()
                    .into_iter()
                    .zip([start, end])
                    .zip(azimuths)
                {
                    let norm = east.hypot(north);
                    let (ref_e, ref_n) = reference.to_radians().sin_cos();
                    let (geod_e, geod_n) = azimuth.to_radians().sin_cos();
                    // Unit-vector components, not degrees or unnormalized tangents.
                    // Reversal negates and exchanges both forward tangents.
                    for (e, n) in [(east / norm, north / norm), (geod_e, geod_n)] {
                        approx::assert_abs_diff_eq!(e, sign * ref_e, epsilon = 3e-13);
                        approx::assert_abs_diff_eq!(n, sign * ref_n, epsilon = 3e-13);
                    }
                }
            }
        }
        assert!(ordinary_spherical_section([177.0, 6.0], [-177.0, 8.0]).is_none());
        assert!(ordinary_spherical_section([20.0, 90.0], [25.0, 86.0]).is_none());
        assert!(ordinary_spherical_section([20.0, 6.0], [65.0, 8.0]).is_none());
    }

    #[test]
    fn ordinary_section_headings_recover_source_turning_in_both_directions() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1.0, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let mut points = [(5.0, -30.0), (9.0, -25.0), (8.0, -33.0), (4.0, -34.0)];
        for _ in 0..2 {
            let source = ring(&points);
            let mut headings = RingHeadings::default();
            integrate_ring_with_density(
                &metric.chart_area_density(0.0, GeodeticPole::North),
                &source,
                frame,
                &mut Unmetered,
                |edge| {
                    assert!(headings.push(edge.unwrap()));
                },
            )
            .unwrap();
            let original = normal_ring_turning(&source, frame, &mut Unmetered).unwrap();
            approx::assert_abs_diff_eq!(headings.finish().unwrap(), original, epsilon = 1e-12);
            points.reverse();
        }
    }

    #[test]
    fn source_turning_retains_repetitions_and_cancels_immediate_retraces() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1.0, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let cap = [(-135.0, 80.0), (-45.0, 80.0), (45.0, 80.0), (135.0, 80.0)];
        let turn = |points: &[(f64, f64)]| {
            normal_ring_turning(&ring(points), frame, &mut Unmetered).unwrap()
        };
        let area = signed(&metric, &cap).0;
        let original = turn(&cap);
        approx::assert_abs_diff_eq!(original + area, std::f64::consts::TAU, epsilon = 1e-12);
        let repeated = turn(&[cap, cap].concat());
        approx::assert_abs_diff_eq!(repeated, 2.0 * original, epsilon = 1e-12);
        let [a, b, c, d] = cap;
        let spurred = [a, b, c, b, c, d];
        approx::assert_abs_diff_eq!(turn(&spurred), original, epsilon = 1e-12);
        let reverse = cap.into_iter().rev().collect::<Vec<_>>();
        approx::assert_abs_diff_eq!(turn(&reverse), -original, epsilon = 1e-12);
    }

    #[test]
    fn source_turning_is_rotation_invariant_for_polar_controls() {
        let frame = GeographicFrame::crs84();
        let turn = |points: &[(f64, f64)]| {
            normal_ring_turning(&ring(points), frame, &mut Unmetered).unwrap()
        };
        let first = [(-90.0, -30.0), (90.0, -30.0), (0.0, 0.0)];
        let rotated = [(90.0, -30.0), (270.0, -30.0), (180.0, 0.0)];
        approx::assert_abs_diff_eq!(turn(&first), turn(&rotated), epsilon = 1e-12);
    }

    #[test]
    fn opposite_lobes_can_have_zero_turning_index_and_nonzero_integral() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1.0, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let points = [
            (0.0, 0.0),
            (10.0, 0.0),
            (0.0, 10.0),
            (0.0, 0.0),
            (0.0, -5.0),
            (-5.0, 0.0),
        ];
        let integral = signed(&metric, &points).0;
        let turning = normal_ring_turning(&ring(&points), frame, &mut Unmetered).unwrap();
        assert!(integral > 0.01);
        approx::assert_abs_diff_eq!(integral + turning, 0.0, epsilon = 1e-12);

        let triangle = |degrees: f64| 2.0 * (degrees.to_radians() * 0.5).tan().powi(2).atan();
        let expected = triangle(10.0) - triangle(5.0);
        for side in [SurfaceSide::Left, SurfaceSide::Right] {
            let area =
                normal_ring_area(&metric, &ring(&points), frame, side, &mut Unmetered).unwrap();
            approx::assert_relative_eq!(
                ExactRational::from_dyadic(area).round().unwrap(),
                expected,
                max_relative = 1e-12
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn ring_area_preserves_valid_sides_and_invalid_occurrences() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1.0, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let cap = [(-135.0, 80.0), (-45.0, 80.0), (45.0, 80.0), (135.0, 80.0)];
        let [a, b, c, d] = cap;
        let surface = 4.0 * std::f64::consts::PI;
        for (points, side, expected) in [
            (cap.to_vec(), SurfaceSide::Left, 0.061_232_934_148_969_24),
            (
                cap.to_vec(),
                SurfaceSide::Right,
                surface - 0.061_232_934_148_969_24,
            ),
            (
                vec![a, b, c, b, c, d],
                SurfaceSide::Right,
                0.061_232_934_148_969_24,
            ),
            (
                [cap, cap].concat(),
                SurfaceSide::Right,
                2.0 * 0.061_232_934_148_969_24,
            ),
            (
                [cap, cap].concat(),
                SurfaceSide::Left,
                2.0 * 0.061_232_934_148_969_24,
            ),
        ] {
            let selected =
                normal_ring_area(&metric, &ring(&points), frame, side, &mut Unmetered).unwrap();
            let selected = ExactRational::from_dyadic(selected).round().unwrap();
            approx::assert_relative_eq!(selected, expected, max_relative = 1e-13);
        }

        // Rotating a ring that passes through the south pole can change the
        // raw gauge integral by a full surface; the selected area stays put.
        for points in [vec![(-90.0, -30.0), (90.0, -30.0), (0.0, 0.0)], vec![
            (90.0, -30.0),
            (270.0, -30.0),
            (180.0, 0.0),
        ]] {
            let selected = normal_ring_area(
                &metric,
                &ring(&points),
                frame,
                SurfaceSide::Left,
                &mut Unmetered,
            )
            .unwrap();
            let selected = ExactRational::from_dyadic(selected).round().unwrap();
            approx::assert_relative_eq!(
                selected,
                2.0 * std::f64::consts::PI / 3.0,
                max_relative = 1e-13
            );
            let reversed = points.into_iter().rev().collect::<Vec<_>>();
            let selected = normal_ring_area(
                &metric,
                &ring(&reversed),
                frame,
                SurfaceSide::Right,
                &mut Unmetered,
            )
            .unwrap();
            approx::assert_relative_eq!(
                ExactRational::from_dyadic(selected).round().unwrap(),
                2.0 * std::f64::consts::PI / 3.0,
                max_relative = 1e-13
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn normal_ring_integral_handles_polar_half_turn_and_ellipsoid_correction() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1.0, 0.0);
        let spherical_metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let (polar, _) = signed(&spherical_metric, &[
            (0.0, 30.0),
            (180.0, 30.0),
            (90.0, 0.0),
        ]);
        approx::assert_relative_eq!(
            polar,
            -2.0 * std::f64::consts::PI / 3.0,
            max_relative = 1e-13
        );
        let (reversed, _) = signed(&spherical_metric, &[
            (90.0, 0.0),
            (180.0, 30.0),
            (0.0, 30.0),
        ]);
        approx::assert_relative_eq!(
            reversed,
            2.0 * std::f64::consts::PI / 3.0,
            max_relative = 1e-13
        );
        let selected = normal_ring_area(
            &spherical_metric,
            &ring(&[(0.0, 30.0), (180.0, 30.0), (90.0, 0.0)]),
            frame,
            SurfaceSide::Right,
            &mut Unmetered,
        )
        .unwrap();
        approx::assert_relative_eq!(
            ExactRational::from_dyadic(selected).round().unwrap(),
            2.0 * std::f64::consts::PI / 3.0,
            max_relative = 1e-13
        );
        // Opposite-longitude endpoints on different latitude sides can still
        // take the shorter meridian through the north pole.
        let (mixed_hemispheres, _) = signed(&spherical_metric, &[
            (0.0, 60.0),
            (180.0, -30.0),
            (90.0, 0.0),
        ]);
        approx::assert_relative_eq!(
            mixed_hemispheres,
            -5.0 * std::f64::consts::PI / 6.0,
            max_relative = 1e-13
        );
        let (pole_aliases, _) = signed(&spherical_metric, &[
            (0.0, 0.0),
            (90.0, 0.0),
            (90.0, 90.0),
            (0.0, 90.0),
        ]);
        approx::assert_relative_eq!(
            pole_aliases,
            std::f64::consts::FRAC_PI_2,
            max_relative = 1e-13
        );

        let geodesic = Geodesic::wgs84();
        let ellipsoid_metric = EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let (area, _) = signed(&ellipsoid_metric, &[(0.0, 0.0), (80.0, 20.0), (30.0, 70.0)]);
        // Independent 60-digit spheroid-density integral on original normal
        // arcs, combined with the closed-form spherical triangle excess.
        approx::assert_relative_eq!(area, 31_446_540_451_093.508, max_relative = 2e-13);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn ellipsoidal_polar_area_preserves_rotation_and_reversal() {
        let frame = GeographicFrame::crs84();
        let geodesic = Geodesic::wgs84();
        let metric = EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let first = [(-90.0, -30.0), (90.0, -30.0), (0.0, 0.0)];
        let rotated = [(90.0, -30.0), (270.0, -30.0), (180.0, 0.0)];
        let selected = |points: &[(f64, f64)], side| {
            let area =
                normal_ring_area(&metric, &ring(points), frame, side, &mut Unmetered).unwrap();
            ExactRational::from_dyadic(area).round().unwrap()
        };
        let expected = selected(&first, SurfaceSide::Left);
        assert!(expected > 0.0);
        approx::assert_relative_eq!(
            selected(&rotated, SurfaceSide::Left),
            expected,
            max_relative = 2e-13
        );
        let reversed = rotated.into_iter().rev().collect::<Vec<_>>();
        approx::assert_relative_eq!(
            selected(&reversed, SurfaceSide::Right),
            expected,
            max_relative = 2e-13
        );
    }

    #[test]
    fn near_antipodal_ring_uses_the_source_conditioned_minor_arc() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1.0, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let (area, _) = signed(&metric, &[
            (0.0, 0.0),
            (179.999_999_999, 0.000_000_001),
            (90.0, 40.0),
        ]);
        // Independent 80-digit spherical solid-angle determinant evaluated
        // from the represented binary64 source coordinates.
        approx::assert_relative_eq!(area, -0.174_543_500_653_866_8, max_relative = 1e-12);
    }

    #[test]
    fn selected_complement_uses_the_same_surface_scale_as_the_receipt() {
        let radius_squared = 0.125;
        let surface = ExactDyadic::from_f64(std::f64::consts::TAU)
            .try_product(&ExactDyadic::from_f64(2.0))
            .unwrap()
            .try_product(&ExactDyadic::from_f64(radius_squared))
            .unwrap();
        let small = 1e-20;
        let receipt = NormalRingIntegral {
            signed: surface.try_subtract(ExactDyadic::from_f64(small)).unwrap(),
            transits: 0,
            unit_signed: ExactDyadic::from_f64(std::f64::consts::TAU)
                .try_product(&ExactDyadic::from_f64(2.0))
                .unwrap()
                .try_subtract(ExactDyadic::from_f64(small * 8.0))
                .unwrap(),
            authalic_radius_squared: ExactDyadic::from_f64(radius_squared),
        };
        let complement = receipt
            .selected(SurfaceSide::Right, 1.0, &mut Unmetered)
            .unwrap();
        assert_eq!(
            ExactRational::from_dyadic(complement).round().unwrap(),
            small
        );
    }

    #[test]
    fn full_sphere_area_retains_a_representable_subnormal_result() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1e-162, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let area = normal_polygon_area(&metric, &Polygon::full(), frame, &mut Unmetered).unwrap();
        assert_eq!(
            ExactRational::from_dyadic(area).round().unwrap(),
            f64::from_bits(3)
        );
    }

    #[test]
    fn tiny_normal_triangle_is_scaled_before_its_unit_area_underflows() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1e160, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let polygon = Polygon::surface(
            SurfaceRing::new(
                ring(&[(0.0, 0.0), (1e-160, 0.0), (0.0, 1e-160)]),
                SurfaceSide::Left,
            ),
            Vec::new(),
        );
        let area = normal_polygon_area(&metric, &polygon, frame, &mut Unmetered).unwrap();
        let expected = (std::f64::consts::PI / 180.0).powi(2) * 0.5;
        approx::assert_relative_eq!(
            ExactRational::from_dyadic(area).round().unwrap(),
            expected,
            max_relative = 1e-12
        );
        let reversed = Polygon::surface(
            SurfaceRing::new(
                ring(&[(0.0, 1e-160), (1e-160, 0.0), (0.0, 0.0)]),
                SurfaceSide::Right,
            ),
            Vec::new(),
        );
        let area = normal_polygon_area(&metric, &reversed, frame, &mut Unmetered).unwrap();
        approx::assert_relative_eq!(
            ExactRational::from_dyadic(area).round().unwrap(),
            expected,
            max_relative = 1e-12
        );
        let repeated = Polygon::surface(
            SurfaceRing::new(
                ring(&[
                    (0.0, 0.0),
                    (1e-160, 0.0),
                    (0.0, 1e-160),
                    (0.0, 0.0),
                    (1e-160, 0.0),
                    (0.0, 1e-160),
                ]),
                SurfaceSide::Left,
            ),
            Vec::new(),
        );
        let area = normal_polygon_area(&metric, &repeated, frame, &mut Unmetered).unwrap();
        approx::assert_relative_eq!(
            ExactRational::from_dyadic(area).round().unwrap(),
            2.0 * expected,
            max_relative = 1e-12
        );
        let retrace = Polygon::surface(
            SurfaceRing::new(
                ring(&[(0.0, 0.0), (1e-160, 0.0), (2e-160, 0.0)]),
                SurfaceSide::Left,
            ),
            Vec::new(),
        );
        assert!(
            normal_polygon_area(&metric, &retrace, frame, &mut Unmetered)
                .unwrap()
                .is_zero()
        );

        let ellipsoid = Geodesic::wgs84();
        let ellipsoid_metric = EllipsoidMetric::for_geodesic_at_frame(&ellipsoid, 0, frame);
        let actual =
            normal_polygon_area(&ellipsoid_metric, &polygon, frame, &mut Unmetered).unwrap();
        let expected = (ellipsoid.a * 1e-160_f64.to_radians()).powi(2)
            * (1.0 - ellipsoid.f * (2.0 - ellipsoid.f))
            * 0.5;
        approx::assert_relative_eq!(
            ExactRational::from_dyadic(actual).round().unwrap(),
            expected,
            epsilon = 0.0,
            max_relative = 1e-10
        );
    }

    #[test]
    fn polygon_scoring_keeps_ring_and_member_contributions() {
        let frame = GeographicFrame::crs84();
        let sphere = Geodesic::new(1.0, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let octant = ring(&[(0.0, 0.0), (90.0, 0.0), (0.0, 90.0)]);
        let polygon = Polygon::surface(
            SurfaceRing::new(octant.clone(), SurfaceSide::Left),
            Vec::new(),
        );
        let measure = |polygon: &Polygon| {
            normal_polygon_area(&metric, polygon, frame, &mut Unmetered).unwrap()
        };
        let twice =
            normal_multipolygon_area(&metric, &[polygon.clone(), polygon], frame, &mut Unmetered)
                .unwrap();
        approx::assert_relative_eq!(
            ExactRational::from_dyadic(twice).round().unwrap(),
            std::f64::consts::PI,
            max_relative = 1e-13
        );

        // A coincident source hole cancels its shell as stored. A union of
        // occupied support would not establish this ring-by-ring contract.
        let cancelled =
            Polygon::surface(SurfaceRing::new(octant.clone(), SurfaceSide::Left), vec![
                SurfaceRing::new(octant, SurfaceSide::Right),
            ]);
        assert!(measure(&cancelled).is_zero());
        let full = normal_polygon_area(&metric, &Polygon::full(), frame, &mut Unmetered).unwrap();
        approx::assert_relative_eq!(
            ExactRational::from_dyadic(full).round().unwrap(),
            4.0 * std::f64::consts::PI,
            max_relative = 1e-13
        );
    }

    #[test]
    fn exact_float_sum_matches_exact_dyadic_under_cancellation() {
        let values = [
            1e16_f64,
            1.0,
            std::f64::consts::PI,
            1e-16,
            -1e16,
            -1.0,
            1e-300,
            -std::f64::consts::PI,
            1e-150,
            5e-324,
            1.234_567_890_123_456_7,
            -1.234_567_890_123_456_7,
            1e-80,
            -1e-150,
            std::f64::consts::E,
            -std::f64::consts::E,
            3e-20,
        ];
        let mut fast = ExactFloatSum::zero();
        let mut exact = ExactDyadic::zero();
        for &v in &values {
            fast.add_f64(v, &mut Unmetered).unwrap();
            exact = ExactDyadic::try_add_refs_with_work(
                &exact,
                &ExactDyadic::from_f64(v),
                &mut Unmetered,
            )
            .unwrap();
        }
        let fast_exact = fast.into_exact_dyadic(&mut Unmetered).unwrap();
        assert_eq!(fast_exact, exact);
    }

    #[test]
    fn exact_float_sum_recovers_overflowing_virtual_addend_and_spills() {
        let small = -1.5 * (f64::MAX - f64::MAX.next_down());
        let mut sum = ExactFloatSum::zero();
        for term in [f64::MAX, small, f64::MAX, -f64::MAX, -f64::MAX] {
            sum.add_f64(term, &mut Unmetered).unwrap();
        }
        assert_eq!(
            sum.into_exact_dyadic(&mut Unmetered).unwrap(),
            ExactDyadic::from_f64(small)
        );
        assert!(
            ExactFloatSum::zero()
                .add_f64(f64::INFINITY, &mut Unmetered)
                .is_err()
        );
    }

    #[test]
    fn sphere_density_matches_ellipsoid_metric_sphere() {
        let frame = GeographicFrame::crs84();
        let radius = 6_371_007.180_918_475;
        let sphere = Geodesic::new(radius, 0.0);
        let metric = EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let poly = Polygon::surface(
            SurfaceRing::new(
                ring(&[
                    (-47.0, -28.0),
                    (-40.0, -22.0),
                    (-48.0, -10.0),
                    (-60.0, -15.0),
                ]),
                SurfaceSide::Left,
            ),
            Vec::new(),
        );
        let via_metric = round_geographic_area(
            &normal_polygon_area(&metric, &poly, frame, &mut Unmetered).unwrap(),
        )
        .unwrap();
        let via_direct = normal_sphere_polygon_area(radius, &poly, frame).unwrap();
        // The CCW shell selects the small left-hand interior. With the AC
        // diagonal, the two oriented triangle solid angles sum to
        // 0.05147294748459997475 sr. Multiply by the stored radius squared.
        // The four equatorial-gauge edge terms partly cancel: their absolute
        // areas sum to 8.932e12 m². Budget their evaluation error at that
        // scale, not at a full sphere or by requiring identical libm results.
        let expected = 2_089_273_169_351.19;
        let edge_roundoff = 32.0 * f64::EPSILON * 8.932e12;
        for measured in [via_metric, via_direct] {
            approx::assert_abs_diff_eq!(measured, expected, epsilon = edge_roundoff);
        }
    }
}
