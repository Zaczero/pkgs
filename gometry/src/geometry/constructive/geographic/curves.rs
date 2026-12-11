//! Shared mapped primitives and source-directed refinement for geographic footprints.
//!
//! Each curve is sampled once per proposal. Rings refer to that same image in
//! either direction, so a strip and its cap cannot independently tessellate
//! their common cross section.

use std::collections::BTreeMap;
use std::ops::Range;

use super::super::metric_disk::{DiskPoleRelations, DiskRadius, GeographicTravel};
use super::clip::{ClipContact, ClipLine};
use super::contact::{ContinuationSource as _, ContinuedCurve, SourceSample};
use super::source::{Edge, principal_radius_lower};
use super::style::LocalCurve;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::distance::point_distance_bounds;
use crate::geometry::interval::{Interval, PI_UPPER};
use crate::geometry::util::topology_coordinate_bits;
use crate::geometry::{
    ExactDyadic, ExactRational, GeodesicMetric as _, GeometryErrorKind, MappedCurveSample, Point,
    ProposalCapacity, TopologyDomain, approximate_mapped_interval_xy,
};

/// Curve identity issued by one footprint program.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct CurveId(usize);

/// A directed occurrence of a program curve in a closed footprint.
#[derive(Clone, Copy)]
pub(super) struct CurveUse {
    curve: CurveId,
    interval: [f64; 2],
    reversed: bool,
}

impl CurveUse {
    /// The original sampler position at the named end of the traversal.
    const fn position(self, end: CurveEnd) -> CurvePosition {
        let end = match (end, self.reversed) {
            (CurveEnd::Start, false) | (CurveEnd::End, true) => CurveEnd::Start,
            (CurveEnd::End, false) | (CurveEnd::Start, true) => CurveEnd::End,
        };
        CurvePosition {
            curve: self.curve,
            parameter: end.pick(self.interval),
        }
    }

    pub(super) const fn reversed(self) -> Self {
        Self {
            reversed: !self.reversed,
            ..self
        }
    }
}

/// Physical side of an oriented original source.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum NormalSide {
    Left,
    Right,
}

impl NormalSide {
    const fn read<T>(self, [left, right]: &[T; 2]) -> &T {
        match self {
            Self::Left => left,
            Self::Right => right,
        }
    }

    const fn write<T>(self, [left, right]: &mut [T; 2]) -> &mut T {
        match self {
            Self::Left => left,
            Self::Right => right,
        }
    }

    const fn sign(self) -> f64 {
        match self {
            Self::Left => 1.0,
            Self::Right => -1.0,
        }
    }
}

/// An exact endpoint of a normalized curve parameter, not a nearby sample.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CurveEnd {
    Start,
    End,
}

impl CurveEnd {
    const fn at(parameter: f64) -> Option<Self> {
        const ONE: u64 = 1.0_f64.to_bits();
        match topology_coordinate_bits(parameter) {
            0 => Some(Self::Start),
            ONE => Some(Self::End),
            _ => None,
        }
    }

    const fn pick<T: Copy>(self, [start, end]: [T; 2]) -> T {
        match self {
            Self::Start => start,
            Self::End => end,
        }
    }
}

/// An existing program sample that fixes a later local boundary's incidence.
#[derive(Clone, Copy)]
struct CurvePosition {
    curve: CurveId,
    parameter: f64,
}

#[derive(Clone, Copy)]
enum Geometry {
    Original {
        edge: usize,
    },
    Normal {
        edge: usize,
        side: NormalSide,
        range: Option<usize>,
    },
    /// Logical original normal whose shared physical pieces have been prepared.
    NormalComposite {
        edge: usize,
        side: NormalSide,
        range: usize,
        expansion: usize,
    },
    NormalPiece {
        piece: usize,
    },
    Local {
        center: Point,
        curve: LocalCurve,
        anchors: [Option<CurvePosition>; 2],
        corner: Option<CornerPrimitive>,
    },
    /// The one-preimage carried half-plane boundary within the spherical Exp ball.
    Clip {
        clip: usize,
    },
    /// Comparison-only cap arc closing a local line outside incident support.
    ClipArc {
        clip: usize,
    },
    ClipComposite {
        parts: [usize; 2],
        requested: CurveId,
    },
    ClipPiece {
        piece: usize,
    },
}

/// Complete geometric authority for one carried comparison boundary.
struct CarriedClip {
    center: Point,
    line: ClipLine,
    offset: DiskRadius,
    domain: ClipDomain,
}

/// A complete spherical comparison boundary or an admitted finite Raw image.
enum ClipDomain {
    Spherical {
        extent: f64,
        antipode: Point,
    },
    Requested {
        phases: [ExactDyadic; 2],
    },
    /// A carried disk cap strictly outside its complete incident support.
    Local {
        /// Positive bound of the retained along-line coordinate.
        extent: DiskRadius,
        /// Circle radius in the same represented carrier coordinates.
        radius: DiskRadius,
        /// Counterclockwise physical closure sweep, in radians.
        sweep: f64,
        /// Whole incident support's radius about the corner, in unit-axis units.
        support: DiskRadius,
        /// Comparison-only arc issued by this same program.
        closure: CurveId,
    },
}

impl ClipDomain {
    fn phases(&self) -> [ExactDyadic; 2] {
        match self {
            Self::Spherical { extent, .. } => {
                let extent = ExactDyadic::from_f64(*extent);
                [extent.clone().neg(), extent]
            },
            Self::Requested { phases } => phases.clone(),
            Self::Local { extent, .. } => {
                let extent = extent.temporary_dyadic();
                [extent.clone().neg(), extent]
            },
        }
    }
}

impl CarriedClip {
    /// Physical travel ball of a finite requested line or complete local mask.
    fn local_travel_bound(&self) -> Result<Option<DiskRadius>> {
        let radius = match &self.domain {
            ClipDomain::Spherical { .. } => return Ok(None),
            ClipDomain::Local { radius, .. } => *radius,
            ClipDomain::Requested { phases } => {
                let ends = [
                    super::clip::norm(
                        self.offset,
                        DiskRadius::from_dyadic_magnitude(phases[0].clone())?,
                    )?,
                    super::clip::norm(
                        self.offset,
                        DiskRadius::from_dyadic_magnitude(phases[1].clone())?,
                    )?,
                ];
                if ends[0].compare(ends[1]).is_gt() {
                    ends[0]
                } else {
                    ends[1]
                }
            },
        };
        radius
            .product(self.line.physical_scale())?
            .product(1.0 + 16.0 * f64::EPSILON)
            .map(Some)
    }

    fn sample(&self, travel: &GeographicTravel<'_>, phase: &ExactDyadic) -> Result<Point> {
        let magnitude = phase.clone().abs();
        // The comparison domain ends at pi. A rounded norm at that endpoint
        // retains its known antipodal closure, never a folded continuation.
        if let ClipDomain::Spherical { extent, antipode } = &self.domain
            && (magnitude.cmp(&ExactDyadic::from_f64(*extent)).is_eq()
                || self
                    .offset
                    .scaled(1.0)
                    .hypot(DiskRadius::from_dyadic_magnitude(magnitude)?.scaled(1.0))
                    >= std::f64::consts::PI)
        {
            return Ok(*antipode);
        }
        self.line.sample(travel, self.center, self.offset, phase)
    }

    fn closure_tolerance(&self) -> Result<f64> {
        let ClipDomain::Local {
            radius, support, ..
        } = self.domain
        else {
            unreachable!("only a local comparison owns an exterior tolerance");
        };
        let physical = radius.product(self.line.physical_scale() * (1.0 - 16.0 * f64::EPSILON))?;
        let clearance = DiskRadius::from_dyadic_magnitude(
            physical
                .temporary_dyadic()
                .try_subtract(support.temporary_dyadic())?,
        )?;
        Ok(clearance.scaled(1.0) * 0.125)
    }

    fn sample_arc(&self, travel: &GeographicTravel<'_>, parameter: f64) -> Result<Point> {
        let ClipDomain::Local {
            radius,
            extent,
            sweep,
            ..
        } = &self.domain
        else {
            unreachable!("only a local comparison owns a cap closure");
        };
        if let Some(endpoint) = CurveEnd::at(parameter) {
            let extent = extent.temporary_dyadic();
            let along = match endpoint {
                CurveEnd::Start => extent,
                CurveEnd::End => extent.neg(),
            };
            return self.line.sample(travel, self.center, self.offset, &along);
        }
        let (sine, cosine) =
            crate::crs::sincos_degrees(((0.5 - parameter) * *sweep).to_degrees(), 0.0);
        let mut along = radius.product(sine.abs())?.temporary_dyadic();
        if sine < 0.0 {
            along = along.neg();
        }
        self.line.sample(
            travel,
            self.center,
            radius.product(cosine.max(0.0))?,
            &along,
        )
    }
}

/// Assembly-only comparison handle and its optional requested local subcurve.
struct PlannedClip {
    curve: CurveId,
    requested: Option<RequestedClip>,
}

/// One requested clip's actual normal contacts and real corner correspondence.
struct RequestedClip {
    phases: [ExactDyadic; 2],
    junctions: [NormalJunctionId; 2],
    corner: Corner,
}

/// One locally parameterized image shared by requested and comparison walks.
struct ClipPiece {
    clip: usize,
    phases: [ExactDyadic; 2],
    junctions: [Option<NormalJunctionId>; 2],
    corner: Option<Corner>,
}

/// Start or end of the original, forward-oriented normal curve.
#[derive(Clone, Copy)]
enum NormalEndpoint {
    Start,
    End,
}

/// Original endpoint or actual corner contact, with inseparable correspondence.
#[derive(Clone, Copy)]
enum NormalEnd {
    Original,
    Joined {
        trim: DiskRadius,
        junction: NormalJunctionId,
    },
}

impl NormalEnd {
    fn trim(self) -> ExactDyadic {
        match self {
            Self::Original => ExactDyadic::zero(),
            Self::Joined { trim, .. } => trim.temporary_dyadic(),
        }
    }

    const fn joined(self) -> Option<NormalJunctionId> {
        match self {
            Self::Original => None,
            Self::Joined { junction, .. } => Some(junction),
        }
    }
}

/// Geometric continuity identity, never an original field root.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct NormalJunctionId(usize);

#[derive(Clone, Copy)]
enum JunctionPosition {
    Point(Point),
    Merged(NormalJunctionId),
}

/// One actual join's geometry and its own real corner correspondence.
struct NormalJunction {
    position: JunctionPosition,
    corner: Corner,
}

/// Local end constructions on one original normal carrier.
struct NormalRange {
    ends: [NormalEnd; 2],
}

/// A trim range inseparably bound to its issuing continuation phase and geometry.
struct PreparedNormalRange<'source> {
    source: ContinuedCurve<'source>,
    range: NormalRange,
}

impl PreparedNormalRange<'_> {
    /// Sample an absolute source phase through its nearest actual endpoint.
    ///
    /// Keep the selected endpoint/relative phase with the numerical sample so
    /// Literal publication can recover its sheet without a geometric inverse.
    fn source_sample(
        &self,
        metric: &crate::crs::GeodesicMetric,
        phase: ExactDyadic,
    ) -> Result<Option<(SourceSample, bool, ExactDyadic)>> {
        let from_end_phase = phase.try_subtract_ref(self.source.phase_extent())?;
        let from_end = phase
            .clone()
            .abs()
            .cmp(&from_end_phase.clone().abs())
            .is_gt();
        let phase = if from_end { from_end_phase } else { phase };
        Ok(self
            .source
            .source_sample(metric, from_end, &phase)?
            .map(|sample| (sample, from_end, phase)))
    }
}

/// A retained phase interval with its own local sampler parameter.
struct NormalPiece {
    parent: CurveId,
    phases: [ExactDyadic; 2],
}

impl NormalPiece {
    fn phase(&self, parameter: f64) -> Result<ExactDyadic> {
        interpolate_phase(&self.phases[0], &self.phases[1], parameter)
    }
}

struct NormalExpansion {
    original: Range<usize>,
    requested: Range<usize>,
    requested_reverse: bool,
}

impl NormalRange {
    fn bounds(&self, extent: &ExactDyadic) -> Result<[ExactDyadic; 2]> {
        let start = self.ends[0].trim();
        let end = extent.try_subtract_ref(&self.ends[1].trim())?;
        Ok([start, end])
    }

    fn collapsed_contact(&self, extent: &ExactDyadic) -> Result<Option<NormalJunctionId>> {
        let [start, end] = self.bounds(extent)?;
        Ok(start.cmp(&end).is_eq().then(|| {
            self.ends
                .iter()
                .find_map(|end| end.joined())
                .expect("a locally trimmed range has an actual join")
        }))
    }
}

fn interpolate_phase(
    start: &ExactDyadic,
    end: &ExactDyadic,
    parameter: f64,
) -> Result<ExactDyadic> {
    let delta = end.try_subtract_ref(start)?;
    ExactDyadic::try_add_refs(
        start,
        &delta.try_product(&ExactDyadic::from_f64(parameter))?,
    )
}

/// Bound longitude travel of an admitted pole-free selected-surface ball.
///
/// The global principal-radius lower bound gives |dphi/ds|<=1/r_min and
/// Q>=r_min*cos(phi). Keep the remaining pole angle positive, then use
/// sin(delta)>=2*delta/pi. The caller combines this ball with its actual source
/// longitude interval before choosing a short native Chart chord.
pub(super) fn chart_departure_below(
    metric: &crate::crs::GeodesicMetric,
    point: Point,
    radius: DiskRadius,
    limit: f64,
) -> Result<bool> {
    let Some(normal) = crate::crs::normal_radius_lower_bound(&metric.geodesic) else {
        return Ok(false);
    };
    let minimum = Interval::exact(normal)
        .mul(Interval::exact(2.0))
        .div(Interval::exact(PI_UPPER))
        .lower();
    if minimum <= 0.0 {
        return Ok(false);
    }
    let latitude = metric
        .frame
        .to_geodesic_point(point)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?
        .y
        .abs();
    let pole = Interval::exact(std::f64::consts::FRAC_PI_2.next_down()).sub(
        Interval::exact(latitude.next_up())
            .mul(Interval::exact(PI_UPPER))
            .div(Interval::exact(180.0)),
    );
    let travel = Interval::exact(radius.scaled(1.0).next_up()).div(Interval::exact(minimum));
    let remaining = pole.sub(travel).lower();
    if remaining <= 0.0 {
        return Ok(false);
    }
    if metric.geodesic.f >= 0.0 && limit >= std::f64::consts::FRAC_PI_2 {
        // For an oblate geodesic, ds/dσ >= b >= the principal-radius
        // lower bound. Reduced latitude has |β|<=|φ|, so the retained
        // travel stays inside the auxiliary sphere's pole-free ball.
        // There |Δω|<π/2; the oblate longitude correction reduces |Δλ|.
        return Ok(true);
    }
    Ok(travel
        .mul(Interval::exact(PI_UPPER))
        .div(Interval::exact(2.0).mul(Interval::exact(remaining)))
        .upper()
        < limit)
}

/// Whether a local circular sector's complete radius strictly encloses a pole.
///
/// The margin includes the point-distance backend floor and native latitude
/// publication resolution. A tangent or indistinguishable pole is left to the
/// directed-pole-port owner rather than inferred from rounded coordinates.
fn chart_circle_encloses_pole(
    metric: &crate::crs::GeodesicMetric,
    center: Point,
    curve: LocalCurve,
    radius: DiskRadius,
) -> Result<bool> {
    let LocalCurve::Arc { start, end, sweep } = curve else {
        return Ok(false);
    };
    if sweep.abs() > std::f64::consts::PI {
        return Ok(false);
    }
    // Interior rotation and its finite trigonometric evaluation can narrow
    // a unit direction slightly beyond either endpoint's stored norm.
    let scale =
        (start.x.hypot(start.y).min(end.x.hypot(end.y)) * (1.0 - 32.0 * f64::EPSILON)).next_down();
    if scale <= 0.0 {
        return Ok(false);
    }
    let radius = radius.product(scale)?;
    let (significand, exponent) = radius.parts();
    let radius = if radius.is_zero() {
        radius
    } else {
        DiskRadius::from_parts(significand.next_down(), exponent)?
    };
    Ok(DiskPoleRelations::new(center, radius, metric)?
        .values()
        .into_iter()
        .flatten()
        .any(|(_, value)| value == 1))
}

/// Retain actual source stations on the meridian, including radial pole passages.
fn chart_local_meridian_stations(
    travel: &GeographicTravel<'_>,
    center: Point,
    curve: LocalCurve,
    radius: DiskRadius,
) -> Result<Vec<f64>> {
    let mut stations = curve.chart_meridian_stations();
    let LocalCurve::Segment { start, end } = curve else {
        return Ok(stations);
    };
    if !crate::geometry::same_topological_coordinate(start.x, 0.0)
        || !crate::geometry::same_topological_coordinate(end.x, 0.0)
        || crate::geometry::same_topological_coordinate(start.y, end.y)
        || radius.is_zero()
    {
        return Ok(stations);
    }
    let metric = travel.metric();
    let denominator = ExactRational::from_dyadic(
        ExactDyadic::from_f64(end.y).try_subtract(ExactDyadic::from_f64(start.y))?,
    );
    for native_latitude in [-metric.frame.pole(), metric.frame.pole()] {
        let pole = Point::new_raw_xy(center.x, native_latitude);
        let geodetic = metric
            .frame
            .to_geodesic_point(pole)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let distance = point_distance_bounds(metric, center, pole)?.estimate;
        if !distance.is_finite() {
            continue;
        }
        let mut target = ExactRational::from_f64(distance)
            .try_quotient(&ExactRational::from_dyadic(radius.temporary_dyadic()))?;
        if geodetic.y < 0.0 {
            target = ExactRational::zero().try_subtract(&target)?;
        }
        let parameter = target
            .try_subtract(&ExactRational::from_f64(start.y))?
            .try_quotient(&denominator)?;
        if parameter.try_cmp(&ExactRational::zero())?.is_le()
            || parameter.try_cmp(&ExactRational::one())?.is_ge()
        {
            continue;
        }
        let rounded = parameter.round()?;
        for candidate in [rounded.next_down(), rounded, rounded.next_up()] {
            if !(candidate > 0.0 && candidate < 1.0) {
                continue;
            }
            let point = travel.at_vector(center, radius, curve.vector(candidate))?;
            if crate::geometry::same_topological_coordinate(point.y, native_latitude) {
                stations.push(candidate);
            }
        }
    }
    stations.sort_unstable_by(f64::total_cmp);
    stations.dedup_by(|left, right| left.to_bits() == right.to_bits());
    Ok(stations)
}

/// A physically crossed pole and its nearest representable source station.
///
/// The selected metric's distance allowance must lie strictly between the
/// retained endpoint travels. The emitted pole then belongs to the continuous
/// meridian segment even when no binary64 parameter publishes it directly.
fn chart_radial_pole_crossing(
    travel: &GeographicTravel<'_>,
    center: Point,
    curve: LocalCurve,
    radius: DiskRadius,
) -> Result<Option<(f64, Point)>> {
    let LocalCurve::Segment { start, end } = curve else {
        return Ok(None);
    };
    if !crate::geometry::same_topological_coordinate(start.x, 0.0)
        || !crate::geometry::same_topological_coordinate(end.x, 0.0)
        || crate::geometry::same_topological_coordinate(start.y, end.y)
        || radius.is_zero()
    {
        return Ok(None);
    }
    let metric = travel.metric();
    let scale = radius.temporary_dyadic();
    let source = [start.y, end.y].map(|value| scale.try_product(&ExactDyadic::from_f64(value)));
    let [first, last] = source;
    let first = first?;
    let last = last?;
    let ascending = first.cmp(&last).is_lt();
    let denominator = ExactRational::from_dyadic(
        ExactDyadic::from_f64(end.y).try_subtract(ExactDyadic::from_f64(start.y))?,
    );
    for native_latitude in [-metric.frame.pole(), metric.frame.pole()] {
        let pole = Point::new_raw_xy(center.x, native_latitude);
        let geodetic = metric
            .frame
            .to_geodesic_point(pole)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let bounds = point_distance_bounds(metric, center, pole)?;
        if !bounds.estimate.is_finite() || !bounds.upper.is_finite() {
            continue;
        }
        let distance = bounds.estimate;
        let lower = bounds.lower;
        let upper = bounds.upper;
        let (lower, upper, signed) = if geodetic.y < 0.0 {
            (-upper, -lower, -distance)
        } else {
            (lower, upper, distance)
        };
        let lower = ExactDyadic::from_f64(lower);
        let upper = ExactDyadic::from_f64(upper);
        let crosses = if ascending {
            first.cmp(&lower).is_lt() && last.cmp(&upper).is_gt()
        } else {
            last.cmp(&lower).is_lt() && first.cmp(&upper).is_gt()
        };
        if !crosses {
            continue;
        }
        let target = ExactRational::from_f64(signed)
            .try_quotient(&ExactRational::from_dyadic(scale.clone()))?;
        let parameter = target
            .try_subtract(&ExactRational::from_f64(start.y))?
            .try_quotient(&denominator)?
            .round()?;
        if parameter > 0.0 && parameter < 1.0 {
            return Ok(Some((parameter, pole)));
        }
    }
    Ok(None)
}

/// Whether an actual meridian station of a carried local curve publishes at a pole.
fn chart_local_samples_pole(
    travel: &GeographicTravel<'_>,
    center: Point,
    curve: LocalCurve,
    radius: DiskRadius,
) -> Result<bool> {
    if matches!(curve, LocalCurve::Arc { sweep, .. } if sweep.abs() > std::f64::consts::PI) {
        return Ok(false);
    }
    let metric = travel.metric();
    for parameter in std::iter::once(0.0)
        .chain(chart_local_meridian_stations(
            travel, center, curve, radius,
        )?)
        .chain(std::iter::once(1.0))
    {
        let point = travel.at_vector(center, radius, curve.vector(parameter))?;
        if crate::geometry::same_topological_coordinate(point.y.abs(), metric.frame.pole()) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Prove that an east-signed local segment cannot publish a geographic pole.
///
/// Clairaut's conserved azimuth bounds auxiliary `cos(latitude)` below by the
/// source value times the least east fraction. Reduced/geodetic latitude on an
/// oblate surface converts that separation back to the native pole gap.
fn chart_segment_east_clearance(
    metric: &crate::crs::GeodesicMetric,
    center: Point,
    curve: LocalCurve,
) -> Result<bool> {
    let LocalCurve::Segment { start, end } = curve else {
        return Ok(false);
    };
    if metric.geodesic.f < 0.0
        || crate::geometry::same_topological_coordinate(start.x, 0.0)
        || crate::geometry::same_topological_coordinate(end.x, 0.0)
        || start.x.is_sign_positive() != end.x.is_sign_positive()
    {
        return Ok(false);
    }
    let latitude = metric
        .frame
        .to_geodesic_point(center)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?
        .y
        .abs();
    // Non-degree frames convert native latitude through two rounded
    // operations before this angular bound is formed.
    let gap = Interval::exact(std::f64::consts::FRAC_PI_2.next_down()).sub(
        Interval::exact(latitude.next_up().next_up().next_up())
            .mul(Interval::exact(PI_UPPER))
            .div(Interval::exact(180.0)),
    );
    if gap.lower() <= 0.0 {
        return Ok(false);
    }
    let mut largest = DiskRadius::from_parts(0.0, 0)?;
    for point in [start, end] {
        let scale = point.x.abs().max(point.y.abs());
        let norm = DiskRadius::from_parts(scale, 0)?
            .product((point.x / scale).hypot(point.y / scale).next_up())?;
        let (significand, exponent) = norm.parts();
        let norm = DiskRadius::from_parts(significand.next_up(), exponent)?;
        if norm.compare(largest).is_gt() {
            largest = norm;
        }
    }
    let east = DiskRadius::from_parts(start.x.abs().min(end.x.abs()), 0)?
        .ratio(largest)
        .next_down()
        .max(0.0);
    let auxiliary = gap
        .mul(Interval::exact(2.0))
        .div(Interval::exact(PI_UPPER))
        .mul(Interval::exact(east))
        .mul(Interval::exact((1.0 - metric.geodesic.f).next_down()))
        .lower();
    let Some(normal) = crate::crs::normal_radius_lower_bound(&metric.geodesic) else {
        return Ok(false);
    };
    let principal = principal_radius_lower(normal)?;
    let backend = DiskRadius::from_parts(metric.geodesic_numerical_policy().backend_floor(), 0)?
        .ratio(principal)
        .next_up();
    let pole = metric.frame.pole();
    let native = Interval::exact(pole - pole.next_down())
        .mul(Interval::exact(
            metric.frame.latitude_radians_per_unit().next_up(),
        ))
        .mul(Interval::exact(8.0))
        .upper();
    Ok(auxiliary > (backend + native).next_up())
}

/// Admit one complete local Chart curve within the selected oblate normal ball.
///
/// A pole-free ball has a short native departure. A curve whose vectors point
/// away from the center's nearby pole has positive auxiliary horizontal
/// component throughout. In an oblate normal ball, short segments and sectors
/// retain a longitude half-plane between successive meridian headings, even
/// when the image passes beyond a pole. The program retains those headings and
/// the two directed gauges of an actual pole passage before sampling.
pub(super) fn chart_local_curve_admitted(
    travel: &GeographicTravel<'_>,
    center: Point,
    curve: LocalCurve,
    radius: DiskRadius,
) -> Result<bool> {
    let metric = travel.metric();
    let reach = curve.maximum_travel(radius)?;
    let Some(limit) = crate::crs::normal_radius_lower_bound(&metric.geodesic) else {
        return Ok(false);
    };
    if !reach.compare(DiskRadius::from_parts(limit, 0)?).is_lt() {
        return Ok(false);
    }
    let short_heading = match curve {
        LocalCurve::Segment { .. } => true,
        LocalCurve::Arc { sweep, .. } => sweep.abs() <= std::f64::consts::PI,
    };
    if metric.geodesic.f >= 0.0 && short_heading {
        return Ok(true);
    }
    let mut pole_free = true;
    for pole in [-metric.frame.pole(), metric.frame.pole()] {
        let lower = point_distance_bounds(metric, center, Point::new_raw_xy(center.x, pole))?.lower;
        pole_free &= reach.compare(DiskRadius::from_parts(lower, 0)?).is_lt();
    }
    if pole_free
        && (metric.spherical_radius().is_some()
            || chart_departure_below(metric, center, reach, std::f64::consts::FRAC_PI_2)?)
    {
        return Ok(true);
    }
    let latitude = metric
        .frame
        .to_geodesic_point(center)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?
        .y;
    Ok(curve.points_away_from_pole(latitude.signum())
        || chart_circle_encloses_pole(metric, center, curve, radius)?
        || chart_segment_east_clearance(metric, center, curve)?
        || chart_radial_pole_crossing(travel, center, curve, radius)?.is_some()
        || chart_local_samples_pole(travel, center, curve, radius)?)
}

struct PlannedCurve {
    geometry: Geometry,
    knots: Vec<f64>,
}

/// Original incident edges and source traversal of a requested outside join.
#[derive(Clone, Copy)]
pub(super) struct Corner {
    pub(super) sources: [usize; 2],
    pub(super) side: NormalSide,
    /// A left-side outside join reverses the footprint's outer boundary.
    pub(super) reversed: bool,
}

impl Corner {
    const fn key(self) -> (usize, usize, bool) {
        (
            self.sources[0],
            self.sources[1],
            matches!(self.side, NormalSide::Right),
        )
    }
}

#[derive(Clone, Copy)]
struct CornerPrimitive {
    corner: Corner,
    piece: usize,
}

impl PlannedCurve {
    fn split_location(&self, parameters: [f64; 2]) -> Option<(usize, f64)> {
        let [first, last] = parameters;
        let middle = first.midpoint(last);
        if !(middle > first.min(last) && middle < first.max(last)) {
            return None;
        }
        match self
            .knots
            .binary_search_by(|value| value.total_cmp(&middle))
        {
            Ok(_) => None,
            Err(index) => Some((index, middle)),
        }
    }

    fn split_encoding(&mut self, parameters: [f64; 2]) -> bool {
        let Some((index, middle)) = self.split_location(parameters) else {
            return false;
        };
        self.knots.insert(index, middle);
        true
    }

    fn refine_geometry(
        &mut self,
        parameters: [f64; 2],
        budget: &mut crate::geometry::ExpansionBudget,
    ) -> Result<bool> {
        let Some((index, middle)) = self.split_location(parameters) else {
            return Ok(false);
        };
        // Unmoved original carriers need only input/encoding conditioning.
        // Constructed normal, style and clip curves retain parameter-driven
        // refinement on the operation's original account.
        if !matches!(self.geometry, Geometry::Original { .. }) {
            budget.add(1)?;
        }
        self.knots.insert(index, middle);
        Ok(true)
    }
}

/// Primitive assembly before shared normal images have been partitioned.
pub(super) struct Planning {
    requested_normals: Vec<[Option<CurveId>; 2]>,
    corner_curves: BTreeMap<(usize, usize, bool, usize), CurveId>,
    clips: BTreeMap<(usize, usize, bool), PlannedClip>,
}

/// Shared images whose geometry is fixed while representation may be refined.
pub(super) struct Prepared;

/// Primitive support required by the publishing operation.
#[derive(Clone, Copy)]
pub(super) enum ProgramUse {
    Raw,
    Footprint,
}

/// Additional polar Chart representations admitted by the composing scene.
#[derive(Clone, Copy)]
pub(super) enum PolarChartAdmission {
    /// Only the existing meridian continuation is available.
    Meridian,
    /// Every source has the retained quadrant guarantee.
    Quadrant,
    /// Requested joins retain an admitted local Chart branch.
    QuadrantLocalJoins,
    /// Independent strips may mix quadrant sources and individually pole-free sources.
    MixedStrips,
    /// A mixed round footprint also retains actual admitted requested joins.
    MixedLocalJoins,
}

/// Original primitives and their operation-owned mapped representation.
pub(super) struct CurveProgram<'source, 'metric, Stage = Prepared> {
    sources: &'source [Edge<'source>],
    travel: GeographicTravel<'metric>,
    radius: DiskRadius,
    /// Pre-focus phase for an admitted Raw normal walk and round joins.
    focus: Option<super::super::metric_disk::SphericalFocus>,
    domain: TopologyDomain,
    curves: Vec<PlannedCurve>,
    /// Admitted local physical pole crossings keyed by curve and source station.
    pole_crossings: BTreeMap<(usize, u64), Point>,
    normal_ranges: Vec<PreparedNormalRange<'source>>,
    normal_junctions: Vec<NormalJunction>,
    normal_pieces: Vec<NormalPiece>,
    normal_expansions: Vec<NormalExpansion>,
    clips: Vec<CarriedClip>,
    clip_pieces: Vec<ClipPiece>,
    stage: Stage,
}

impl<'source, 'metric> CurveProgram<'source, 'metric, Planning> {
    pub(super) const fn new(
        sources: &'source [Edge<'source>],
        travel: GeographicTravel<'metric>,
        radius: DiskRadius,
        domain: TopologyDomain,
    ) -> Self {
        Self {
            sources,
            travel,
            radius,
            focus: None,
            domain,
            curves: Vec::new(),
            pole_crossings: BTreeMap::new(),
            normal_ranges: Vec::new(),
            normal_junctions: Vec::new(),
            normal_pieces: Vec::new(),
            normal_expansions: Vec::new(),
            clips: Vec::new(),
            clip_pieces: Vec::new(),
            stage: Planning {
                requested_normals: Vec::new(),
                corner_curves: BTreeMap::new(),
                clips: BTreeMap::new(),
            },
        }
    }
}

impl<'source, 'metric, Stage> CurveProgram<'source, 'metric, Stage> {
    /// Retained measuring-surface distance shared by every primitive.
    pub(super) const fn radius(&self) -> DiskRadius {
        self.radius
    }

    /// Original carrier borrowed by an issued curve's source index.
    #[expect(
        clippy::indexing_slicing,
        reason = "the issuing source roster owns original edge IDs"
    )]
    pub(super) const fn source(&self, edge: usize) -> &'source Edge<'source> {
        &self.sources[edge]
    }

    /// A primitive issued by this program. Preparation appends but never renumbers it.
    #[expect(
        clippy::indexing_slicing,
        reason = "the CurveId was issued by this program"
    )]
    fn curve_at(&self, id: CurveId) -> &PlannedCurve {
        &self.curves[id.0]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "prepared and planning uses retain the issuing program's curve ID"
    )]
    fn curve_at_mut(&mut self, id: CurveId) -> &mut PlannedCurve {
        &mut self.curves[id.0]
    }

    /// One original source's retained normal-interval provider.
    #[expect(
        clippy::indexing_slicing,
        reason = "normal primitives name their retained continuation row"
    )]
    fn normal_range_at(&self, index: usize) -> &PreparedNormalRange<'source> {
        &self.normal_ranges[index]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "normal trims update the continuation row of their own primitive"
    )]
    fn normal_range_at_mut(&mut self, index: usize) -> &mut PreparedNormalRange<'source> {
        &mut self.normal_ranges[index]
    }

    /// Original corner receipt and its current geometric alias.
    #[expect(
        clippy::indexing_slicing,
        reason = "junction recipes and earlier merge representatives use this bank's IDs"
    )]
    fn junction_at(&self, id: NormalJunctionId) -> &NormalJunction {
        &self.normal_junctions[id.0]
    }

    /// A locally issued clipping line and its retained comparison domain.
    #[expect(
        clippy::indexing_slicing,
        reason = "clip primitives and their subpieces use this program's bank"
    )]
    fn clip_at(&self, index: usize) -> &CarriedClip {
        &self.clips[index]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "planning updates the clip domain issued to this primitive"
    )]
    fn clip_at_mut(&mut self, index: usize) -> &mut CarriedClip {
        &mut self.clips[index]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "normal piece IDs are assigned when the program appends the corresponding primitive"
    )]
    fn normal_piece_at(&self, index: usize) -> &NormalPiece {
        &self.normal_pieces[index]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "clip piece IDs are assigned when the program appends the corresponding primitive"
    )]
    fn clip_piece_at(&self, index: usize) -> &ClipPiece {
        &self.clip_pieces[index]
    }

    /// Selected unit-surface authority borrowed independently of program mutation.
    pub(super) const fn metric(&self) -> &'metric crate::crs::GeodesicMetric {
        self.travel.metric()
    }

    /// The same operation-owned selected-surface travel used by this program.
    pub(super) const fn travel(&self) -> &GeographicTravel<'metric> {
        &self.travel
    }
}

impl CurveProgram<'_, '_, Planning> {
    /// Retain the selected-sphere first-focus phase for original normals.
    pub(super) fn set_spherical_focus(&mut self, focus: super::super::metric_disk::SphericalFocus) {
        self.focus = Some(focus);
    }

    /// Retain directed longitude branches of admitted polar local curves.
    ///
    /// Between successive north/south headings, Clairaut's relation fixes the
    /// sign of eastward departure. In the admitted sub-quarter-turn auxiliary
    /// travel domain, longitude remains in that signed open half-period; the
    /// oblate longitude correction reduces its magnitude. Bisection brackets
    /// each heading change; a purely meridional segment also retains a
    /// physical pole whose selected distance lies strictly between endpoint
    /// travels, even if no binary64 station publishes that point directly.
    pub(super) fn condition_polar_chart_curves(&mut self) -> Result<()> {
        if !matches!(self.domain, TopologyDomain::Chart(_)) {
            return Ok(());
        }
        let metric = self.travel.metric();
        let radius = self.radius;
        for (index, planned) in self.curves.iter_mut().enumerate() {
            let Geometry::Local { center, curve, .. } = planned.geometry else {
                continue;
            };
            if chart_departure_below(
                metric,
                center,
                curve.maximum_travel(radius)?.product(2.0)?,
                std::f64::consts::FRAC_PI_2,
            )? {
                continue;
            }
            let crossing = chart_radial_pole_crossing(&self.travel, center, curve, radius)?;
            if (metric.geodesic.f >= 0.0
                && chart_local_curve_admitted(&self.travel, center, curve, radius)?)
                || chart_circle_encloses_pole(metric, center, curve, radius)?
                || crossing.is_some()
                || chart_local_samples_pole(&self.travel, center, curve, radius)?
            {
                if crossing.is_some() {
                    planned.knots.extend(curve.chart_meridian_stations());
                } else {
                    planned.knots.extend(chart_local_meridian_stations(
                        &self.travel,
                        center,
                        curve,
                        radius,
                    )?);
                }
                if let Some((parameter, pole)) = crossing {
                    planned.knots.push(parameter);
                    let sampled = self
                        .travel
                        .at_vector(center, radius, curve.vector(parameter))?;
                    if !crate::geometry::same_topological_coordinate(sampled.y, pole.y) {
                        self.pole_crossings
                            .insert((index, parameter.to_bits()), pole);
                    }
                }
                planned.knots.sort_unstable_by(f64::total_cmp);
                planned
                    .knots
                    .dedup_by(|left, right| left.to_bits() == right.to_bits());
            }
        }
        Ok(())
    }

    /// Admit complete requested affine normal intervals and carried travel balls.
    ///
    /// Affine latitude is monotone even across a supported endpoint continuation.
    /// Endpoint pole clearance bounds the entire interval; the shared latitude
    /// curvature majorant excludes focal normal travel across that same interval.
    /// Native Chart meridians on a selected sphere retain a quarter-period normal
    /// branch at every latitude: Δλ=atan2(±sin(r),cos(r)*cos(φ)), r<π/2.
    /// Their aligned carried end templates retain their own midpoint partitions,
    /// so a coordinate pole inside the footprint does not end this local domain.
    /// At a polar corner, the carried heading itself supplies native longitude.
    /// Oblate meridian normals obey the same bound inside the existing local
    /// principal-radius limit: Karney (2013), Eqs.7–8, gives ds/dσ>=b and
    /// |λ12|<=|ω12|<=π/2 for east/west departure and σ12<π/2.
    ///
    /// Footprint quadrant modes require carried segments to be normal cross
    /// sections or separately admitted pole-free square ends; round ends and
    /// vertices are supplied by the native disk owner. Mixed strips may be
    /// one- or two-sided. Requested joins may use quadrant admission when their
    /// complete local curves either point away from the nearby pole or retain
    /// the conditioned source branch of a strictly pole-enclosing circle. No
    /// finite source normal may have been extended in this branch.
    pub(super) fn admits_affine_raw(&self, polar: PolarChartAdmission) -> Result<bool> {
        let metric = self.metric();
        let clears_poles = |point: Point, radius: DiskRadius| -> Result<bool> {
            for pole in [-metric.frame.pole(), metric.frame.pole()] {
                let lower =
                    point_distance_bounds(metric, point, Point::new_raw_xy(point.x, pole))?.lower;
                if !radius.compare(DiskRadius::from_parts(lower, 0)?).is_lt() {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        let mut pole_free = true;
        // Every mixed strip or requested walk has its own normal source.
        let mut source_pole_free = matches!(
            polar,
            PolarChartAdmission::MixedStrips | PolarChartAdmission::MixedLocalJoins
        )
        .then(|| vec![true; self.sources.len()]);
        for curve in &self.curves {
            match curve.geometry {
                Geometry::Normal { edge, range, .. } => {
                    let source = self.source(edge);
                    let points = if let Some(range) = range {
                        let prepared = self.normal_range_at(range);
                        let bounds = prepared.range.bounds(prepared.source.phase_extent())?;
                        let [first, last] = bounds;
                        let (Some(first), Some(last)) = (
                            prepared.source_sample(metric, first)?,
                            prepared.source_sample(metric, last)?,
                        ) else {
                            return Ok(false);
                        };
                        [first.0.point, last.0.point]
                    } else {
                        [source.sample_xy(0.0)?, source.sample_xy(1.0)?]
                    };
                    let Some(limit) = source
                        .literal_normal_limit_at_latitudes(metric, points.map(|point| point.y))?
                    else {
                        return Ok(false);
                    };
                    if !self.radius.compare(limit).is_lt() {
                        return Ok(false);
                    }
                    let short_chart = matches!(self.domain, TopologyDomain::Chart(_))
                        && (!source.chart_branch_needs_station()
                            || source.chart_at_most_half_turn()?);
                    for point in points {
                        let clears = clears_poles(point, self.radius)?;
                        // If |φ|+r<π/2 on a sphere, the local horizontal
                        // geodesic component is at least cos(|φ|+r)>0.
                        // Longitude departure is therefore strictly <π/2.
                        let sphere_branch =
                            clears && short_chart && metric.spherical_radius().is_some();
                        if !clears
                            || (matches!(self.domain, TopologyDomain::Chart(_))
                                && !sphere_branch
                                && !chart_departure_below(
                                    metric,
                                    point,
                                    self.radius,
                                    if short_chart {
                                        // Every normal of one affine carrier
                                        // has the same eastward sign: its
                                        // northward source rate has one sign.
                                        // Thus their departures lie in one
                                        // half-interval, rather than opposite
                                        // sides of the source longitude.
                                        std::f64::consts::FRAC_PI_2
                                    } else {
                                        std::f64::consts::FRAC_PI_8
                                    },
                                )?)
                        {
                            pole_free = false;
                            if let Some(source_pole_free) = &mut source_pole_free {
                                *source_pole_free
                                    .get_mut(edge)
                                    .expect("a normal refers to its own source") = false;
                            }
                        }
                    }
                },
                Geometry::Original { .. }
                | Geometry::NormalComposite { .. }
                | Geometry::NormalPiece { .. }
                | Geometry::Local { .. }
                | Geometry::Clip { .. }
                | Geometry::ClipArc { .. }
                | Geometry::ClipPiece { .. }
                | Geometry::ClipComposite { .. } => {},
            }
        }
        for bound in self.local_travel_bounds() {
            let (center, radius) = bound?;
            let clears = clears_poles(center, radius)?;
            // A pole-free spherical ball has |Δλ|<π/2. Local
            // template samples share one center, so any two have a unique
            // short Chart connection even when their departures differ in sign.
            let sphere_branch = clears && metric.spherical_radius().is_some();
            if !clears
                || (matches!(self.domain, TopologyDomain::Chart(_))
                    && !sphere_branch
                    && !chart_departure_below(metric, center, radius, std::f64::consts::FRAC_PI_2)?)
            {
                pole_free = false;
            }
        }
        if pole_free {
            return Ok(true);
        }
        if !matches!(self.domain, TopologyDomain::Chart(_)) || metric.geodesic.f < 0.0 {
            return Ok(false);
        }
        for (index, source) in self.sources.iter().enumerate() {
            if !(source.affine_meridian()?
                || (matches!(
                    polar,
                    PolarChartAdmission::Quadrant
                        | PolarChartAdmission::QuadrantLocalJoins
                        | PolarChartAdmission::MixedStrips
                        | PolarChartAdmission::MixedLocalJoins
                ) && source.chart_normal_quadrant(metric, self.radius)?))
                && source_pole_free
                    .as_ref()
                    .is_none_or(|free| free.get(index) != Some(&true))
            {
                return Ok(false);
            }
        }
        let limit = if metric.spherical_radius().is_some() {
            std::f64::consts::FRAC_PI_2
        } else if let Some(limit) = crate::crs::normal_radius_lower_bound(&metric.geodesic) {
            // The shared bound is π/2 times a principal-radius lower bound.
            // On an oblate surface that radius is <= b, so local travel
            // advances less than π/2 auxiliary-sphere radians.
            limit
        } else {
            return Ok(false);
        };
        let limit = DiskRadius::from_parts(limit, 0)?;
        if !self.radius.compare(limit).is_lt() {
            return Ok(false);
        }
        if matches!(
            polar,
            PolarChartAdmission::QuadrantLocalJoins | PolarChartAdmission::MixedLocalJoins
        ) {
            for planned in &self.curves {
                match planned.geometry {
                    Geometry::Normal { range: Some(_), .. }
                    | Geometry::NormalComposite { .. }
                    | Geometry::NormalPiece { .. }
                    | Geometry::Clip { .. }
                    | Geometry::ClipArc { .. }
                    | Geometry::ClipPiece { .. }
                    | Geometry::ClipComposite { .. } => return Ok(false),
                    Geometry::Local {
                        center,
                        curve,
                        anchors,
                        corner,
                    } => {
                        let anchor_source = |anchor: Option<CurvePosition>| {
                            self.curves.get(anchor?.curve.0).and_then(|curve| {
                                match curve.geometry {
                                    Geometry::Normal {
                                        edge,
                                        side,
                                        range: None,
                                    } => Some((edge, Some(side))),
                                    Geometry::Original { edge } => Some((edge, None)),
                                    Geometry::Normal { .. }
                                    | Geometry::NormalComposite { .. }
                                    | Geometry::NormalPiece { .. }
                                    | Geometry::Local { .. }
                                    | Geometry::Clip { .. }
                                    | Geometry::ClipArc { .. }
                                    | Geometry::ClipComposite { .. }
                                    | Geometry::ClipPiece { .. } => None,
                                }
                            })
                        };
                        let cross_section = corner.is_none()
                            && matches!(curve, LocalCurve::Segment { .. })
                            && matches!(
                                (anchor_source(anchors[0]), anchor_source(anchors[1])),
                                (Some((left, side)), Some((right, other)))
                                    if left == right && side != other
                            )
                            && anchors[0].zip(anchors[1]).is_some_and(|(left, right)| {
                                left.parameter.to_bits() == right.parameter.to_bits()
                                    && (left.parameter.to_bits() == 0.0_f64.to_bits()
                                        || left.parameter.to_bits() == 1.0_f64.to_bits())
                            });
                        if cross_section {
                            continue;
                        }
                        if !chart_local_curve_admitted(&self.travel, center, curve, self.radius)? {
                            return Ok(false);
                        }
                    },
                    Geometry::Normal { range: None, .. } | Geometry::Original { .. } => {},
                }
            }
        }
        for bound in self.local_travel_bounds() {
            if !bound?.1.compare(limit).is_lt() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Complete travel-ball bounds of carried local segments, sectors and cuts.
    ///
    /// These bound each curve's actual template, including long clipped miters;
    /// Original normal curves retain their separate interval domain owner.
    pub(super) fn local_travel_bounds(
        &self,
    ) -> impl Iterator<Item = Result<(Point, DiskRadius)>> + '_ {
        self.curves
            .iter()
            .filter_map(|planned| match planned.geometry {
                Geometry::Local { center, curve, .. } => Some(
                    curve
                        .maximum_travel(self.radius)
                        .map(|travel| (center, travel)),
                ),
                Geometry::Clip { clip } => {
                    let clip = self.clip_at(clip);
                    clip.local_travel_bound()
                        .transpose()
                        .map(|bound| bound.map(|radius| (clip.center, radius)))
                },
                Geometry::Original { .. }
                | Geometry::Normal { .. }
                | Geometry::NormalComposite { .. }
                | Geometry::NormalPiece { .. }
                | Geometry::ClipArc { .. }
                | Geometry::ClipPiece { .. }
                | Geometry::ClipComposite { .. } => None,
            })
    }

    pub(super) fn original(&mut self, edge: usize) -> CurveUse {
        self.push(Geometry::Original { edge }, vec![0.0, 1.0])
    }

    pub(super) fn normal(&mut self, edge: usize, side: NormalSide) -> CurveUse {
        if let Some(Some(curve)) = self
            .stage
            .requested_normals
            .get(edge)
            .map(|sides| *side.read(sides))
        {
            return CurveUse {
                curve,
                interval: [0.0, 1.0],
                reversed: false,
            };
        }
        // A midpoint splits a wide original half-turn into source chords no
        // wider than pi/2. Chart admission bounds departure on both sides so
        // each actual mapped branch remains strictly below pi.
        let use_ = self.push(
            Geometry::Normal {
                edge,
                side,
                range: None,
            },
            if self.source(edge).chart_branch_needs_station() {
                vec![0.0, 0.5, 1.0]
            } else {
                vec![0.0, 1.0]
            },
        );
        if let Some(sides) = self.stage.requested_normals.get_mut(edge) {
            *side.write(sides) = Some(use_.curve);
        }
        use_
    }

    /// Borrow the footprint's actual normal primitive for a requested walk.
    ///
    /// The operation-local directory is created only for requested walks. Native
    /// areal and ordinary buffer preparation need no parallel handle inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "existing normal primitives enroll one slot per original source in the directory"
    )]
    pub(super) fn requested_normal(&mut self, edge: usize, side: NormalSide) -> CurveUse {
        if self.stage.requested_normals.is_empty() {
            self.stage
                .requested_normals
                .resize(self.sources.len(), [None; 2]);
            for (index, curve) in self.curves.iter().enumerate() {
                if let Geometry::Normal { edge, side, .. } = curve.geometry {
                    *side.write(&mut self.stage.requested_normals[edge]) = Some(CurveId(index));
                }
            }
        }
        self.normal(edge, side)
    }

    /// Trim both forward normals into the same actual inside contact.
    pub(super) fn join_inside_normals(
        &mut self,
        [incoming, outgoing]: [CurveUse; 2],
        contact: &super::contact::InsideContact,
        corner: Corner,
    ) -> Result<()> {
        let [entry_trim, exit_trim] = contact.trims;
        let junction = self.normal_junction(contact.point, corner);
        self.trim_normal(incoming, NormalEndpoint::End, entry_trim, junction)?;
        self.trim_normal(outgoing, NormalEndpoint::Start, exit_trim, junction)
    }

    /// Trim or locally continue one normal end to an actual shared contact.
    fn trim_normal(
        &mut self,
        normal: CurveUse,
        endpoint: NormalEndpoint,
        trim: DiskRadius,
        junction: NormalJunctionId,
    ) -> Result<()> {
        let Geometry::Normal { edge, range, .. } = self.curve_at(normal.curve).geometry else {
            unreachable!("normal trims belong to original normal primitives");
        };
        let index = if let Some(index) = range {
            index
        } else {
            let index = self.normal_ranges.len();
            let source = ContinuedCurve::for_source(self.source(edge))?.ok_or_else(|| {
                GeometryErrorKind::message("an original normal needs a local continuation provider")
            })?;
            self.normal_ranges.push(PreparedNormalRange {
                source,
                range: NormalRange {
                    ends: [NormalEnd::Original; 2],
                },
            });
            let Geometry::Normal { range, .. } = &mut self.curve_at_mut(normal.curve).geometry
            else {
                unreachable!("the same normal primitive remains in planning");
            };
            *range = Some(index);
            index
        };
        let range = self.normal_range_at_mut(index);
        let [start, end] = &mut range.range.ends;
        let slot = match endpoint {
            NormalEndpoint::Start => start,
            NormalEndpoint::End => end,
        };
        *slot = NormalEnd::Joined { trim, junction };
        if range
            .range
            .collapsed_contact(range.source.phase_extent())?
            .is_some()
            && let [Some(first), Some(last)] = range.range.ends.map(NormalEnd::joined)
        {
            let first = self.junction_root(first);
            let last = self.junction_root(last);
            if first != last {
                let (keep, merge) = if first.0 < last.0 {
                    (first, last)
                } else {
                    (last, first)
                };
                // A zero remaining source interval has one geometric image.
                // Keep both original corner recipes; only their positions merge.
                self.merge_junction_position(merge, keep);
            }
        }
        Ok(())
    }

    /// Issue one geometry site shared by actual incident requested primitives.
    fn normal_junction(&mut self, point: Point, corner: Corner) -> NormalJunctionId {
        let id = NormalJunctionId(self.normal_junctions.len());
        self.normal_junctions.push(NormalJunction {
            position: JunctionPosition::Point(point),
            corner,
        });
        id
    }
}

impl<Stage> CurveProgram<'_, '_, Stage> {
    /// Keep the corner receipt but direct its geometry to the earlier root.
    #[expect(
        clippy::indexing_slicing,
        reason = "the merged junction was issued by this program"
    )]
    fn merge_junction_position(&mut self, merge: NormalJunctionId, keep: NormalJunctionId) {
        debug_assert!(keep.0 < merge.0);
        self.normal_junctions[merge.0].position = JunctionPosition::Merged(keep);
    }

    fn junction_root(&self, mut junction: NormalJunctionId) -> NormalJunctionId {
        // Merge targets have smaller IDs, so position aliases cannot form cycles.
        while let JunctionPosition::Merged(parent) = self.junction_at(junction).position {
            junction = parent;
        }
        junction
    }

    fn junction_point(&self, junction: NormalJunctionId) -> Point {
        let JunctionPosition::Point(point) =
            self.junction_at(self.junction_root(junction)).position
        else {
            unreachable!("a junction root owns its geometric site");
        };
        point
    }

    /// Actual incoming normal image at its local contact's source foot.
    pub(super) fn inside_contact_point(
        &self,
        incoming: usize,
        trim: DiskRadius,
        side: NormalSide,
    ) -> Result<Point> {
        self.normal_contact_point(incoming, true, trim, side)
    }

    /// Couple actual original normals on the selected ellipsoid in unit-axis geometry.
    pub(super) fn ellipsoidal_inside_contact(
        &self,
        sources: [usize; 2],
        side: NormalSide,
        tangents: [[f64; 2]; 2],
        tolerance: f64,
    ) -> Result<super::contact::InsideContact> {
        let providers = [
            ContinuedCurve::for_source(self.source(sources[0]))?.ok_or_else(|| {
                GeometryErrorKind::message("an inside normal needs its issuing continuation")
            })?,
            ContinuedCurve::for_source(self.source(sources[1]))?.ok_or_else(|| {
                GeometryErrorKind::message("an inside normal needs its issuing continuation")
            })?,
        ];
        let mut contact = super::contact::inside(
            [&providers[0], &providers[1]],
            &self.travel,
            self.radius,
            side.sign(),
            tangents,
            tolerance,
        )?;
        let phase = contact.trims[0].temporary_dyadic().neg();
        let source = providers[0]
            .source_sample(self.metric(), true, &phase)?
            .expect("an accepted contact retains its admitted source station");
        contact.point = self.source(sources[0]).publish_continued_normal(
            source.point,
            contact.point,
            true,
            &phase,
            providers[0].phase_extent(),
        )?;
        Ok(contact)
    }

    fn normal_contact_point(
        &self,
        edge: usize,
        from_end: bool,
        trim: DiskRadius,
        side: NormalSide,
    ) -> Result<Point> {
        let angle = trim.temporary_dyadic();
        let provider = ContinuedCurve::for_source(self.source(edge))?.ok_or_else(|| {
            GeometryErrorKind::message("a normal contact needs its issuing continuation")
        })?;
        let phase = if from_end { angle.neg() } else { angle };
        let sample = provider
            .source_sample(self.metric(), from_end, &phase)?
            .ok_or_else(|| {
                GeometryErrorKind::message("a normal contact leaves its admitted continuation")
            })?;
        let point = self.normal_point(sample.point, sample.tangent, side)?;
        self.source(edge).publish_continued_normal(
            sample.point,
            point,
            from_end,
            &phase,
            provider.phase_extent(),
        )
    }

    fn normal_point(
        &self,
        point: Point,
        [east, north]: [f64; 2],
        side: NormalSide,
    ) -> Result<Point> {
        self.travel.at_vector(
            point,
            self.radius,
            Point::new_raw_xy(-north * side.sign(), east * side.sign()),
        )
    }
}

impl<'source, 'metric> CurveProgram<'source, 'metric, Planning> {
    /// Cross section with shared incidence at both actual normal-side images.
    pub(super) fn cross_section(
        &mut self,
        center: Point,
        curve: LocalCurve,
        sides: [CurveUse; 2],
        from_end: bool,
    ) -> CurveUse {
        let parameter = if from_end { 1.0 } else { 0.0 };
        self.local_with_anchors(
            center,
            curve,
            sides.map(|side| {
                Some(CurvePosition {
                    curve: side.curve,
                    parameter,
                })
            }),
            None,
        )
    }

    /// Boundary of `normal·Log_center(point) > offset` on the measuring sphere.
    ///
    /// The carried line stays inside the radius-π Exp ball; its two limiting
    /// endpoints are the same known antipode. The comparison occurrence has no
    /// folded continuation and supplies neither original fields nor output credit.
    /// Incident minor-arc normal strips cannot reach that antipode. Intersecting
    /// them with the mask therefore clips their actual curves inside the unique
    /// spherical Log domain, not the carriers of a planar template.
    pub(super) fn clip(
        &mut self,
        center: Point,
        line: ClipLine,
        offset: DiskRadius,
        corner: Corner,
    ) -> Result<CurveUse> {
        let key = corner.key();
        if let Some(clip) = self.stage.clips.get(&key) {
            return Ok(CurveUse {
                curve: clip.curve,
                interval: [0.0, 1.0],
                reversed: false,
            });
        }
        let frame = self.travel.metric().frame;
        let center = frame
            .canonical_computed_point(center)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
        let source = frame
            .to_geodesic_point(center)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
        let antipode = frame
            .point_from_geodesic(Point::new_raw_xy(source.x + 180.0, -source.y))
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
        let value = offset.scaled(1.0);
        let pi = std::f64::consts::PI;
        debug_assert!(self.travel.metric().spherical_radius().is_some());
        debug_assert!(!offset.is_zero() && value < std::f64::consts::FRAC_PI_2);
        let extent = ((pi - value) * (pi + value)).sqrt();
        let clip = self.clips.len();
        self.clips.push(CarriedClip {
            center,
            line,
            offset,
            domain: ClipDomain::Spherical { extent, antipode },
        });
        let use_ = self.push(Geometry::Clip { clip }, vec![0.0, 0.25, 0.5, 0.75, 1.0]);
        self.stage.clips.insert(key, PlannedClip {
            curve: use_.curve,
            requested: None,
        });
        Ok(use_)
    }

    /// Close a carried cut outside its incident support in the admitted local chart.
    ///
    /// The spherical line already closes at its known antipode. An ellipsoidal
    /// line instead uses a cap arc strictly outside both whole source strips and
    /// the consumed corner. It cannot substitute an ellipsoidal period or cut locus.
    pub(super) fn clip_boundary(
        &mut self,
        center: Point,
        line: ClipLine,
        offset: DiskRadius,
        corner: Corner,
        support_sources: &[usize],
    ) -> Result<Option<Vec<CurveUse>>> {
        if self.metric().spherical_radius().is_some()
            && matches!(self.domain, TopologyDomain::Spherical(_))
        {
            return self
                .clip(center, line, offset, corner)
                .map(|line| Some(vec![line]));
        }
        let existing = self.stage.clips.get(&corner.key()).map(|planned| {
            (
                planned.curve,
                planned
                    .requested
                    .as_ref()
                    .map(|request| request.phases.clone()),
            )
        });
        if let Some((curve, _)) = &existing {
            let Geometry::Clip { clip } = self.curve_at(*curve).geometry else {
                unreachable!("planning keeps the issuing clip primitive");
            };
            if let ClipDomain::Local { closure, .. } = self.clip_at(clip).domain {
                return Ok(Some(vec![
                    CurveUse {
                        curve: *curve,
                        interval: [0.0, 1.0],
                        reversed: false,
                    },
                    CurveUse {
                        curve: closure,
                        interval: [0.0, 1.0],
                        reversed: false,
                    },
                ]));
            }
        }
        let closure = CurveId(
            self.curves
                .len()
                .wrapping_add(usize::from(existing.is_none())),
        );
        let Some(support) = self.clip_support_bound(center, support_sources)? else {
            return Ok(None);
        };
        let Some(domain) = self.local_clip_domain(
            line,
            offset,
            support,
            existing.as_ref().and_then(|(_, phases)| phases.as_ref()),
            closure,
        )?
        else {
            return Ok(None);
        };
        let (curve, clip) = if let Some((curve, _)) = existing {
            let Geometry::Clip { clip } = self.curve_at(curve).geometry else {
                unreachable!("planning keeps the issuing clip primitive");
            };
            self.clip_at_mut(clip).domain = domain;
            (curve, clip)
        } else {
            let clip = self.clips.len();
            self.clips.push(CarriedClip {
                center,
                line,
                offset,
                domain,
            });
            let curve = self
                .push(Geometry::Clip { clip }, vec![0.0, 0.25, 0.5, 0.75, 1.0])
                .curve;
            self.stage.clips.insert(corner.key(), PlannedClip {
                curve,
                requested: None,
            });
            (curve, clip)
        };
        let arc = self.push(Geometry::ClipArc { clip }, vec![0.0, 0.5, 1.0]);
        debug_assert_eq!(
            arc.curve, closure,
            "the local comparison issues its own cap arc"
        );
        Ok(Some(vec![
            CurveUse {
                curve,
                interval: [0.0, 1.0],
                reversed: false,
            },
            arc,
        ]))
    }

    /// Bound complete original-carrier scopes, not just adjacent native sections.
    fn clip_support_bound(&self, center: Point, sources: &[usize]) -> Result<Option<DiskRadius>> {
        let metric = self.metric();
        let floor = metric.geodesic_numerical_policy().backend_floor();
        let mut support = DiskRadius::from_parts(0.0, 0)?;
        for &source in sources {
            let Some((point, cover)) = self.source(source).normal_cover(metric)? else {
                return Ok(None);
            };
            if !cover.is_finite() {
                return Ok(None);
            }
            let (distance, ..) = self.travel.inverse_unit(center, point)?;
            let upper = ExactDyadic::try_add_refs(
                &ExactDyadic::from_f64(distance),
                &ExactDyadic::from_f64(cover),
            )?
            .try_add(ExactDyadic::from_f64(4.0 * floor))?
            .try_add(
                self.radius
                    .product(1.0 + 8.0 * f64::EPSILON)?
                    .temporary_dyadic(),
            )?;
            let upper =
                DiskRadius::from_dyadic_magnitude(upper)?.product(1.0 + 16.0 * f64::EPSILON)?;
            if upper.compare(support).is_gt() {
                support = upper;
            }
        }
        Ok(Some(support))
    }

    fn local_clip_domain(
        &self,
        line: ClipLine,
        offset: DiskRadius,
        support: DiskRadius,
        requested: Option<&[ExactDyadic; 2]>,
        closure: CurveId,
    ) -> Result<Option<ClipDomain>> {
        let metric = self.metric();
        let Some(limit) = crate::crs::normal_radius_lower_bound(&metric.geodesic) else {
            return Ok(None);
        };
        let floor = metric.geodesic_numerical_policy().backend_floor();
        let maximum = (limit - 4.0 * floor).next_down();
        if maximum <= 0.0 {
            return Ok(None);
        }
        let maximum = DiskRadius::from_parts(maximum, 0)?;
        let scale = line.physical_scale();
        let scale_lower = scale * (1.0 - 16.0 * f64::EPSILON);
        let scale_upper = scale * (1.0 + 16.0 * f64::EPSILON);
        let mut minimum = support;
        if let Some(phases) = requested {
            for phase in phases {
                let length =
                    super::clip::norm(offset, DiskRadius::from_dyadic_magnitude(phase.clone())?)?
                        .product(scale_upper)?;
                if length.compare(minimum).is_gt() {
                    minimum = length;
                }
            }
        }
        if !minimum.compare(maximum).is_lt() {
            return Ok(None);
        }
        let middle = super::contact::midpoint(minimum, maximum)?;
        let doubled = minimum.product(2.0)?;
        let radius = if doubled.compare(middle).is_lt() {
            doubled
        } else {
            middle
        };
        let radius = radius.quotient(scale_upper)?;
        let physical_lower = radius.product(scale_lower)?;
        let physical_upper = radius.product(scale_upper)?;
        if !physical_lower.compare(minimum).is_gt()
            || !physical_upper.compare(maximum).is_lt()
            || !offset.compare(radius).is_lt()
        {
            return Ok(None);
        }
        let ratio = offset.ratio(radius);
        let extent = radius.product(((1.0 - ratio) * (1.0 + ratio)).sqrt())?;
        if requested.is_some_and(|phases| {
            phases
                .iter()
                .any(|phase| phase.clone().abs().cmp(&extent.temporary_dyadic()).is_gt())
        }) {
            return Ok(None);
        }
        Ok(Some(ClipDomain::Local {
            extent,
            radius,
            sweep: 2.0 * ratio.acos(),
            support,
            closure,
        }))
    }

    /// Trim both actual incident normals and retain their carried flat joining line.
    pub(super) fn consuming_join(
        &mut self,
        center: Point,
        line: ClipLine,
        corner: Corner,
        normals: [CurveUse; 2],
        limit: f64,
        tolerance: f64,
    ) -> Result<CurveUse> {
        if self.metric().spherical_radius().is_none()
            || corner
                .sources
                .iter()
                .any(|&source| self.source(source).normal_curve().is_none())
        {
            return self.local_consuming_join(center, line, corner, normals, limit, tolerance);
        }
        let use_ = self.clip(center, line, self.radius.product(limit)?, corner)?;
        let key = corner.key();
        if self
            .stage
            .clips
            .get(&key)
            .expect("the same clip was issued")
            .requested
            .is_none()
        {
            let ClipContact { trim, along } = line.contact(self.radius, limit)?;
            let [incoming, outgoing] = corner.sources;
            let first = self.normal_contact_point(incoming, true, trim, corner.side)?;
            let last = self.normal_contact_point(outgoing, false, trim, corner.side)?;
            let first = self.normal_junction(first, corner);
            let last = self.normal_junction(last, corner);
            self.trim_normal(normals[0], NormalEndpoint::End, trim, first)?;
            self.trim_normal(normals[1], NormalEndpoint::Start, trim, last)?;
            self.stage
                .clips
                .get_mut(&key)
                .expect("the same clip was issued")
                .requested = Some(RequestedClip {
                phases: [along.temporary_dyadic().neg(), along.temporary_dyadic()],
                junctions: if corner.reversed {
                    [first, last]
                } else {
                    [last, first]
                },
                corner,
            });
        }
        Ok(if corner.reversed {
            use_
        } else {
            use_.reversed()
        })
    }

    /// Keep actual finite contacts without assuming great-circle source geometry.
    fn local_consuming_join(
        &mut self,
        center: Point,
        line: ClipLine,
        corner: Corner,
        normals: [CurveUse; 2],
        limit: f64,
        tolerance: f64,
    ) -> Result<CurveUse> {
        let key = corner.key();
        let existing = self
            .stage
            .clips
            .get(&key)
            .map(|planned| (planned.curve, planned.requested.is_some()));
        let use_ = if let Some((curve, true)) = existing {
            CurveUse {
                curve,
                interval: [0.0, 1.0],
                reversed: false,
            }
        } else {
            let bind_contact = |edge| {
                let source = self.source(edge);
                let continuation = ContinuedCurve::for_source(source)?.ok_or_else(|| {
                    GeometryErrorKind::message("a miter needs its issuing continuation")
                })?;
                Ok::<_, crate::error::Error>((source, continuation))
            };
            let [first_edge, last_edge] = corner.sources;
            let first_contact = bind_contact(first_edge)?;
            let last_contact = bind_contact(last_edge)?;
            let first = super::clip_contact::NormalClip {
                source: &first_contact.1,
                travel: &self.travel,
                center,
                line,
                from_end: true,
                side: corner.side.sign(),
                limit,
            }
            .contact(self.radius, tolerance)?;
            let last = super::clip_contact::NormalClip {
                source: &last_contact.1,
                travel: &self.travel,
                center,
                line,
                from_end: false,
                side: corner.side.sign(),
                limit,
            }
            .contact(self.radius, tolerance)?;
            let phases = if corner.reversed {
                [first.along, last.along]
            } else {
                [last.along, first.along]
            };
            if phases[0].cmp(&phases[1]).is_gt() {
                return Err(GeometryErrorKind::message(
                    "offset_curve: normal miter contacts leave the admitted local branch",
                ));
            }
            if phases[0] == phases[1]
                && !super::source::same_position(self.metric().frame, first.point, last.point)
            {
                return Err(GeometryErrorKind::message(
                    "offset_curve: normal miter contact order is unresolved at working precision",
                ));
            }
            let publish = |(source, continuation): &(&Edge<'_>, ContinuedCurve<'_>),
                           from_end: bool,
                           trim: DiskRadius,
                           point| {
                let phase = trim.temporary_dyadic();
                let phase = if from_end { phase.neg() } else { phase };
                let sample = continuation
                    .source_sample(self.metric(), from_end, &phase)?
                    .expect("a retained miter contact has an admitted source station");
                source.publish_continued_normal(
                    sample.point,
                    point,
                    from_end,
                    &phase,
                    continuation.phase_extent(),
                )
            };
            let first_point = publish(&first_contact, true, first.trim, first.point)?;
            let last_point = publish(&last_contact, false, last.trim, last.point)?;
            drop((first_contact, last_contact));
            let [first_normal, last_normal] = normals;
            let first_junction = self.normal_junction(first_point, corner);
            let last_junction = self.normal_junction(last_point, corner);
            self.trim_normal(
                first_normal,
                NormalEndpoint::End,
                first.trim,
                first_junction,
            )?;
            self.trim_normal(last_normal, NormalEndpoint::Start, last.trim, last_junction)?;
            let offset = self.radius.product(limit)?;
            let use_ = if let Some((curve, false)) = existing {
                let Geometry::Clip { clip } = self.curve_at(curve).geometry else {
                    unreachable!("an issued comparison remains a clip while planning");
                };
                match self.clip_at(clip).domain {
                    ClipDomain::Local {
                        closure, support, ..
                    } => {
                        let Some(domain) =
                            self.local_clip_domain(line, offset, support, Some(&phases), closure)?
                        else {
                            return Err(GeometryErrorKind::message(
                                "offset_curve: whole miter comparison is unresolved in the local carried-style domain",
                            ));
                        };
                        self.clip_at_mut(clip).domain = domain;
                    },
                    ClipDomain::Spherical { extent, .. } => {
                        if phases.iter().any(|phase| {
                            phase
                                .clone()
                                .abs()
                                .cmp(&ExactDyadic::from_f64(extent))
                                .is_gt()
                        }) {
                            return Err(GeometryErrorKind::message(
                                "offset_curve: normal miter contact leaves the carried comparison domain",
                            ));
                        }
                    },
                    ClipDomain::Requested { .. } => {
                        unreachable!("an issued comparison owns a complete boundary");
                    },
                }
                CurveUse {
                    curve,
                    interval: [0.0, 1.0],
                    reversed: false,
                }
            } else {
                let clip = self.clips.len();
                self.clips.push(CarriedClip {
                    center,
                    line,
                    offset,
                    domain: ClipDomain::Requested {
                        phases: phases.clone(),
                    },
                });
                let use_ = self.push(Geometry::Clip { clip }, vec![0.0, 0.5, 1.0]);
                self.stage.clips.insert(key, PlannedClip {
                    curve: use_.curve,
                    requested: None,
                });
                use_
            };
            self.stage
                .clips
                .get_mut(&key)
                .expect("the same clip was issued")
                .requested = Some(RequestedClip {
                phases,
                junctions: if corner.reversed {
                    [first_junction, last_junction]
                } else {
                    [last_junction, first_junction]
                },
                corner,
            });
            use_
        };
        Ok(if corner.reversed {
            use_
        } else {
            use_.reversed()
        })
    }

    fn local_with_anchors(
        &mut self,
        center: Point,
        curve: LocalCurve,
        anchors: [Option<CurvePosition>; 2],
        corner: Option<CornerPrimitive>,
    ) -> CurveUse {
        let key = corner.map(|primitive| {
            let (incoming, outgoing, right) = primitive.corner.key();
            (incoming, outgoing, right, primitive.piece)
        });
        if let Some(curve) = key
            .and_then(|key| self.stage.corner_curves.get(&key))
            .copied()
        {
            return CurveUse {
                curve,
                interval: [0.0, 1.0],
                reversed: false,
            };
        }
        let mut knots = vec![0.0];
        knots.extend(curve.base_intervals().iter().map(|interval| interval[1]));
        let use_ = self.push(
            Geometry::Local {
                center,
                curve,
                anchors,
                corner,
            },
            knots,
        );
        if let Some(key) = key {
            self.stage.corner_curves.insert(key, use_.curve);
        }
        use_
    }

    /// Carry a local boundary with its two actual incident curve endpoint images.
    ///
    /// Different pole gauges can round equivalent endpoint travel differently.
    /// Retain the existing cross-section images at incidence; interior samples
    /// continue to evaluate the original local style in the chosen corner gauge.
    pub(super) fn local_boundary(
        &mut self,
        center: Point,
        curves: Vec<LocalCurve>,
        entry: CurveUse,
        exit: CurveUse,
        corner: Option<Corner>,
    ) -> Vec<CurveUse> {
        let start = entry.position(CurveEnd::End);
        let end = exit.position(CurveEnd::Start);
        let count = curves.len();
        curves
            .into_iter()
            .enumerate()
            .map(|(index, curve)| {
                self.local_with_anchors(
                    center,
                    curve,
                    [
                        (index == 0).then_some(start),
                        (index.wrapping_add(1) == count).then_some(end),
                    ],
                    corner.map(|corner| CornerPrimitive {
                        corner,
                        piece: if corner.reversed {
                            count.wrapping_sub(index).wrapping_sub(1)
                        } else {
                            index
                        },
                    }),
                )
            })
            .collect()
    }

    fn push(&mut self, geometry: Geometry, knots: Vec<f64>) -> CurveUse {
        let curve = CurveId(self.curves.len());
        self.curves.push(PlannedCurve { geometry, knots });
        CurveUse {
            curve,
            interval: [0.0, 1.0],
            reversed: false,
        }
    }

    /// Share both halves of one cross section, in its current traversal order.
    pub(super) fn split_use(&mut self, use_: CurveUse) -> [CurveUse; 2] {
        let [lower, upper] = use_.interval;
        let middle = lower.midpoint(upper);
        self.curve_at_mut(use_.curve).split_encoding([lower, upper]);
        let mut parts = [
            CurveUse {
                interval: [lower, middle],
                ..use_
            },
            CurveUse {
                interval: [middle, upper],
                ..use_
            },
        ];
        if use_.reversed {
            parts.reverse();
        }
        parts
    }

    /// Seal primitive geometry before proposals and native refinement.
    pub(super) fn finish(mut self, use_: ProgramUse) -> Result<CurveProgram<'source, 'metric>> {
        self.prepare_normal_pieces(use_)?;
        self.prepare_clip_pieces(use_)?;
        let Self {
            sources,
            travel,
            radius,
            focus,
            domain,
            curves,
            pole_crossings,
            normal_ranges,
            normal_junctions,
            normal_pieces,
            normal_expansions,
            clips,
            clip_pieces,
            ..
        } = self;
        Ok(CurveProgram {
            sources,
            travel,
            radius,
            focus,
            domain,
            curves,
            pole_crossings,
            normal_ranges,
            normal_junctions,
            normal_pieces,
            normal_expansions,
            clips,
            clip_pieces,
            stage: Prepared,
        })
    }

    fn prepare_normal_pieces(&mut self, use_: ProgramUse) -> Result<()> {
        let count = self.curves.len();
        for index in 0..count {
            let Geometry::Normal {
                edge,
                side,
                range: Some(range),
                ..
            } = self.curve_at(CurveId(index)).geometry
            else {
                continue;
            };
            let prepared = self.normal_range_at(range);
            let extent = prepared.source.phase_extent();
            let requested = prepared.range.bounds(extent)?;
            let mut phases = vec![
                ExactDyadic::zero(),
                extent.clone(),
                requested[0].clone(),
                requested[1].clone(),
            ];
            phases.sort_unstable_by(ExactDyadic::cmp);
            phases.dedup_by(|first, last| first.cmp(last).is_eq());
            let position = |phase: &ExactDyadic| {
                phases
                    .binary_search_by(|candidate| candidate.cmp(phase))
                    .expect("each normal partition endpoint was retained")
            };
            let original_start = position(&ExactDyadic::zero());
            let original_end = position(extent);
            let requested_start = position(&requested[0]);
            let requested_end = position(&requested[1]);
            let start = self.curves.len();
            let mut original_range = None;
            let mut requested_range = None;
            for (interval, pair) in phases.array_windows::<2>().enumerate() {
                let original = original_start <= interval && interval < original_end;
                let requested = requested_start.min(requested_end) <= interval
                    && interval < requested_start.max(requested_end);
                if matches!(use_, ProgramUse::Raw) && !requested {
                    continue;
                }
                let curve = self.curves.len();
                let piece = self.normal_pieces.len();
                self.normal_pieces.push(NormalPiece {
                    parent: CurveId(index),
                    phases: [pair[0].clone(), pair[1].clone()],
                });
                // Retain the same branch observation after trim partitioning;
                // local continuation pieces already span at most pi/2.
                let knots = if matches!(self.domain, TopologyDomain::Chart(_))
                    && self.source(edge).chart_branch_needs_station()
                    && pair[1]
                        .try_subtract_ref(&pair[0])?
                        .abs()
                        .cmp(&ExactDyadic::from_f64(std::f64::consts::FRAC_PI_2))
                        .is_gt()
                {
                    vec![0.0, 0.5, 1.0]
                } else {
                    vec![0.0, 1.0]
                };
                self.push(Geometry::NormalPiece { piece }, knots);
                for (included, range) in [
                    (original, &mut original_range),
                    (requested, &mut requested_range),
                ] {
                    if included {
                        range.get_or_insert(curve..curve).end = self.curves.len();
                    }
                }
            }
            let requested_reverse = requested_start > requested_end;
            let requested_range = if requested_start == requested_end {
                let point = self.curves.len();
                let piece = self.normal_pieces.len();
                self.normal_pieces.push(NormalPiece {
                    parent: CurveId(index),
                    phases: [requested[0].clone(), requested[0].clone()],
                });
                self.push(Geometry::NormalPiece { piece }, vec![0.0, 1.0]);
                point..self.curves.len()
            } else {
                requested_range.expect("the requested interval has physical pieces")
            };
            let expansion = self.normal_expansions.len();
            self.normal_expansions.push(NormalExpansion {
                original: original_range.unwrap_or(start..start),
                requested: requested_range,
                requested_reverse,
            });
            let parent = self.curve_at_mut(CurveId(index));
            parent.geometry = Geometry::NormalComposite {
                edge,
                side,
                range,
                expansion,
            };
            parent.knots.clear();
        }
        Ok(())
    }

    fn prepare_clip_pieces(&mut self, use_: ProgramUse) -> Result<()> {
        for planned in std::mem::take(&mut self.stage.clips).into_values() {
            let Some(requested) = planned.requested else {
                continue;
            };
            let index = planned.curve.0;
            let Geometry::Clip { clip } = self.curve_at(CurveId(index)).geometry else {
                unreachable!("the issuing comparison primitive remains unchanged during assembly");
            };
            if matches!(use_, ProgramUse::Footprint)
                && matches!(self.clip_at(clip).domain, ClipDomain::Requested { .. })
            {
                return Err(GeometryErrorKind::message(
                    "offset_curve: finite requested miter image has no whole-footprint comparison",
                ));
            }
            let [lower, upper] = self.clip_at(clip).domain.phases();
            let phases = [
                lower,
                requested.phases[0].clone(),
                requested.phases[1].clone(),
                upper,
            ];
            let begin = self.curves.len();
            let mut middle = None;
            for (part, pair) in phases.array_windows::<2>().enumerate() {
                if matches!(use_, ProgramUse::Raw) && part != 1 {
                    continue;
                }
                let piece = self.clip_pieces.len();
                self.clip_pieces.push(ClipPiece {
                    clip,
                    phases: [pair[0].clone(), pair[1].clone()],
                    junctions: match part {
                        0 => [None, Some(requested.junctions[0])],
                        1 => requested.junctions.map(Some),
                        2 => [Some(requested.junctions[1]), None],
                        _ => {
                            unreachable!("two local contacts partition the clipping line in three")
                        },
                    },
                    corner: (part == 1).then_some(requested.corner),
                });
                let use_ = self.push(Geometry::ClipPiece { piece }, vec![0.0, 0.5, 1.0]);
                if part == 1 {
                    middle = Some(use_.curve);
                }
            }
            let end = self.curves.len();
            let parent = self.curve_at_mut(CurveId(index));
            parent.geometry = Geometry::ClipComposite {
                parts: [begin, end],
                requested: middle.expect("the local joining segment is always prepared"),
            };
            parent.knots.clear();
        }
        Ok(())
    }
}

impl CurveProgram<'_, '_> {
    /// Input anchors and already charged refinement sites, before optional sampling.
    pub(super) fn minimum_sites(&self) -> usize {
        self.curves.iter().fold(0_usize, |count, curve| {
            count.saturating_add(curve.knots.len())
        })
    }

    /// Source correspondence of requested normals and explicitly retained joins.
    ///
    /// Cap, cross-section, reversal-arc and comparison-mask curves never acquire
    /// offset provenance merely because they bound the same occupied footprint.
    pub(super) fn offset_interval(&self, span: CurveSpan) -> Result<Option<OffsetInterval<'_>>> {
        Ok(match self.curve_at(span.curve).geometry {
            Geometry::Normal { edge, .. } => {
                let original = self.source(edge);
                original
                    .normal_arc()
                    .map(|arc| OffsetInterval::Normal(NormalInterval { source: edge, arc }))
                    .or_else(|| {
                        original.is_affine().then(|| {
                            OffsetInterval::Affine(AffineInterval {
                                source: edge,
                                parameters: span.parameters.map(ExactRational::from_f64),
                            })
                        })
                    })
            },
            Geometry::Local {
                corner: Some(CornerPrimitive { corner, .. }),
                ..
            } => Some(OffsetInterval::Corner(CornerInterval {
                sources: corner.sources,
            })),
            Geometry::ClipPiece { piece } => self.clip_piece_at(piece).corner.map(|corner| {
                OffsetInterval::Corner(CornerInterval {
                    sources: corner.sources,
                })
            }),
            Geometry::NormalPiece { piece } => {
                let piece = self.normal_piece_at(piece);
                let Geometry::NormalComposite { edge, range, .. } =
                    self.curve_at(piece.parent).geometry
                else {
                    unreachable!("normal pieces have a prepared original source");
                };
                let prepared = self.normal_range_at(range);
                let extent = prepared.source.phase_extent();
                let ends = &prepared.range.ends;
                let junction = if piece.phases[0].cmp(&ExactDyadic::zero()).is_lt() {
                    ends[1].joined()
                } else if piece.phases[1].cmp(extent).is_gt() {
                    ends[0].joined()
                } else {
                    None
                };
                if let Some(junction) = junction {
                    let corner = self.junction_at(junction).corner;
                    Some(OffsetInterval::Corner(CornerInterval {
                        sources: corner.sources,
                    }))
                } else if let Some(arc) = self.source(edge).normal_arc() {
                    Some(OffsetInterval::Normal(NormalInterval { source: edge, arc }))
                } else {
                    Some(OffsetInterval::Affine(AffineInterval {
                        source: edge,
                        parameters: [
                            ExactRational::new(piece.phase(span.parameters[0])?, extent.clone())?,
                            ExactRational::new(piece.phase(span.parameters[1])?, extent.clone())?,
                        ],
                    }))
                }
            },
            Geometry::Original { .. }
            | Geometry::NormalComposite { .. }
            | Geometry::Local { corner: None, .. }
            | Geometry::ClipArc { .. }
            | Geometry::Clip { .. }
            | Geometry::ClipComposite { .. } => None,
        })
    }

    /// Interpret a known forward station, including local continuation ownership.
    ///
    /// Geometry outside the original finite carrier has no original parameter.
    /// Its responsible corner retains correspondence; an interior carrier station
    /// keeps its original fraction before narrowing.
    pub(super) fn offset_station(&self, station: CurveStation) -> Result<Option<OffsetStation>> {
        let geometry = self.curve_at(station.curve).geometry;
        let Geometry::NormalPiece { piece } = geometry else {
            return Ok(match geometry {
                Geometry::Normal { edge, .. } => Some(OffsetStation::Normal {
                    source: edge,
                    parameter: ExactRational::from_f64(station.parameter),
                }),
                Geometry::Local {
                    corner: Some(CornerPrimitive { corner, .. }),
                    ..
                } => Some(OffsetStation::Corner(corner)),
                Geometry::ClipPiece { piece } => {
                    self.clip_piece_at(piece).corner.map(OffsetStation::Corner)
                },
                Geometry::Original { .. }
                | Geometry::NormalComposite { .. }
                | Geometry::Local { corner: None, .. }
                | Geometry::ClipArc { .. }
                | Geometry::Clip { .. }
                | Geometry::ClipComposite { .. } => None,
                Geometry::NormalPiece { .. } => unreachable!("the piece arm was selected"),
            });
        };
        let piece = self.normal_piece_at(piece);
        let Geometry::NormalComposite {
            edge, range: index, ..
        } = self.curve_at(piece.parent).geometry
        else {
            unreachable!("a normal piece borrows its prepared source");
        };
        let range = self.normal_range_at(index);
        let extent = range.source.phase_extent();
        let phase = piece.phase(station.parameter)?;
        let bounds = range.range.bounds(extent)?;
        let [start, end] = range.range.ends;
        let endpoint = if bounds[0].cmp(&bounds[1]).is_eq() {
            Some(if station.parameter.to_bits() == 1.0_f64.to_bits() {
                end
            } else {
                start
            })
        } else if phase.cmp(&bounds[0]).is_eq() {
            Some(start)
        } else if phase.cmp(&bounds[1]).is_eq() {
            Some(end)
        } else {
            None
        };
        let junction = endpoint.and_then(NormalEnd::joined).or_else(|| {
            if phase.cmp(&ExactDyadic::zero()).is_lt() {
                Some(
                    end.joined()
                        .expect("the end corner continues before the source"),
                )
            } else if phase.cmp(extent).is_gt() {
                Some(
                    start
                        .joined()
                        .expect("the start corner continues past the source"),
                )
            } else {
                None
            }
        });
        if let Some(junction) = junction {
            let corner = self.junction_at(junction).corner;
            return Ok(Some(OffsetStation::Corner(corner)));
        }
        let parameter = ExactRational::new(phase, extent.clone())?;
        Ok(Some(OffsetStation::Normal {
            source: edge,
            parameter,
        }))
    }

    fn normal_piece_point(&self, parent: CurveId, phase: ExactDyadic) -> Result<Point> {
        let Geometry::NormalComposite {
            edge, side, range, ..
        } = self.curve_at(parent).geometry
        else {
            unreachable!("normal phases belong to a prepared original source");
        };
        let source = self.source(edge);
        let range = self.normal_range_at(range);
        let extent = range.source.phase_extent();
        let bounds = range.range.bounds(extent)?;
        for (position, end) in bounds.iter().zip(range.range.ends) {
            if position.cmp(&phase).is_eq()
                && let Some(junction) = end.joined()
            {
                return Ok(self.junction_point(junction));
            }
        }
        if !phase.cmp(&ExactDyadic::zero()).is_lt() && !phase.cmp(extent).is_gt() {
            let parameter = ExactRational::new(phase.clone(), extent.clone())?;
            if let Some(point) = source.affine_sample_at(&parameter)? {
                let tangent = source
                    .tangent_at(self.metric(), &parameter, point)?
                    .expect("an original affine normal has a physical tangent");
                return self.normal_point(point, tangent, side);
            }
        }
        let endpoint = if phase.is_zero() {
            Some(0.0)
        } else if phase.cmp(extent).is_eq() {
            Some(1.0)
        } else {
            None
        };
        if let Some(parameter) = endpoint {
            let point = source.sample_xy(parameter)?;
            let tangent = source
                .tangent_at(self.metric(), &ExactRational::from_f64(parameter), point)?
                .expect("an original normal has a physical unit tangent");
            return self.normal_point(point, tangent, side);
        }
        let (sample, from_end, angle) =
            range.source_sample(self.metric(), phase)?.ok_or_else(|| {
                GeometryErrorKind::message(
                    "a retained normal piece leaves its local continuation domain",
                )
            })?;
        let point = self.normal_point(sample.point, sample.tangent, side)?;
        source.publish_continued_normal(sample.point, point, from_end, &angle, extent)
    }

    fn sample(&self, curve: CurveId, parameter: f64) -> Result<Point> {
        if let Some(&pole) = self.pole_crossings.get(&(curve.0, parameter.to_bits())) {
            // The retained meridian crosses this physical pole between the
            // endpoint travel bounds; the key locates that event for ordering,
            // not an original-edge or field-eligibility receipt.
            return Ok(pole);
        }
        match self.curve_at(curve).geometry {
            Geometry::Original { edge } => {
                let center = self
                    .sources
                    .get(edge)
                    .expect("a source ID belongs to the original row")
                    .sample_xy(parameter)?;
                self.travel.at(
                    center,
                    DiskRadius::from_parts(0.0, 0)?,
                    Point::new_raw_xy(0.0, 0.0),
                )
            },
            Geometry::Normal { edge, side, .. } => {
                let source = self
                    .sources
                    .get(edge)
                    .expect("a source ID belongs to the original row");
                let center = source.sample_xy(parameter)?;
                let [east, north] = source
                    .tangent_at(
                        self.travel.metric(),
                        &ExactRational::from_f64(parameter),
                        center,
                    )?
                    .expect("a nonconstant admitted source has a physical tangent");
                if let Some(focus) = &self.focus {
                    return super::normal::focused_normal(
                        focus,
                        source,
                        self.travel.metric().frame,
                        center,
                        [east, north],
                        parameter,
                        side.sign(),
                    );
                }
                self.travel.at_vector(
                    center,
                    self.radius,
                    Point::new_raw_xy(-side.sign() * north, side.sign() * east),
                )
            },
            Geometry::NormalComposite { range, .. } => {
                let phase = self
                    .normal_range_at(range)
                    .source
                    .phase_extent()
                    .try_product(&ExactDyadic::from_f64(parameter))?;
                self.normal_piece_point(curve, phase)
            },
            Geometry::NormalPiece { piece } => {
                let piece = self.normal_piece_at(piece);
                self.normal_piece_point(piece.parent, piece.phase(parameter)?)
            },
            Geometry::Local {
                center,
                curve,
                anchors,
                ..
            } => {
                if let Some(anchor) =
                    CurveEnd::at(parameter).and_then(|endpoint| endpoint.pick(anchors))
                {
                    return self.sample(anchor.curve, anchor.parameter);
                }
                if let (Some(focus), LocalCurve::Arc { .. }) = (&self.focus, curve) {
                    let vector = curve.vector(parameter);
                    let length = vector.x.hypot(vector.y);
                    return focus.at(
                        self.travel.metric().frame,
                        center,
                        [vector.x / length, vector.y / length],
                        None,
                    );
                }
                self.travel
                    .at_vector(center, self.radius, curve.vector(parameter))
            },
            Geometry::Clip { clip } => {
                let clip = self.clip_at(clip);
                let [lower, upper] = clip.domain.phases();
                let along = interpolate_phase(&lower, &upper, parameter)?;
                clip.sample(&self.travel, &along)
            },
            Geometry::ClipArc { clip } => self.clip_at(clip).sample_arc(&self.travel, parameter),
            Geometry::ClipPiece { piece } => {
                let piece = self.clip_piece_at(piece);
                if let Some(junction) =
                    CurveEnd::at(parameter).and_then(|endpoint| endpoint.pick(piece.junctions))
                {
                    return Ok(self.junction_point(junction));
                }
                let clip = self.clip_at(piece.clip);
                let phase = interpolate_phase(&piece.phases[0], &piece.phases[1], parameter)?;
                clip.sample(&self.travel, &phase)
            },
            Geometry::ClipComposite { .. } => {
                unreachable!("comparison clips expand into shared physical pieces")
            },
        }
    }

    /// Issue traversal-directed gauges at an actual sampled local-curve pole.
    fn chart_local_pole_gauges(
        &self,
        geometry: Geometry,
        parameter: f64,
        point: Point,
    ) -> Result<Option<[Point; 2]>> {
        let (TopologyDomain::Chart(frame), Geometry::Local { center, curve, .. }) =
            (self.domain, geometry)
        else {
            return Ok(None);
        };
        if !crate::geometry::same_topological_coordinate(point.y.abs(), frame.pole()) {
            return Ok(None);
        }
        match curve {
            LocalCurve::Arc { sweep, .. } => {
                if crate::geometry::same_topological_coordinate(sweep, 0.0) {
                    return Ok(None);
                }
                let mut ports = self.travel.circle_pole_ports(
                    center,
                    self.radius,
                    curve.vector(parameter),
                    point,
                )?;
                if sweep < 0.0 {
                    ports.swap(0, 1);
                }
                Ok(Some(ports))
            },
            LocalCurve::Segment { start, end } => self.travel.segment_pole_ports(
                center,
                self.radius,
                curve.vector(parameter),
                start,
                end,
                point,
            ),
        }
    }

    /// Retain the two actual one-sided gauges of a sampled local-curve pole.
    fn chart_local_ports(
        &self,
        geometry: Geometry,
        samples: Vec<MappedCurveSample>,
    ) -> Result<Vec<MappedCurveSample>> {
        let (TopologyDomain::Chart(frame), Geometry::Local { curve, .. }) = (self.domain, geometry)
        else {
            return Ok(samples);
        };
        if matches!(curve, LocalCurve::Arc { sweep, .. } if crate::geometry::same_topological_coordinate(sweep, 0.0))
            || matches!(curve, LocalCurve::Segment { start, end }
                if crate::geometry::same_topological_coordinate(start.x, end.x)
                    && crate::geometry::same_topological_coordinate(start.y, end.y))
        {
            return Ok(samples);
        }
        if !samples.iter().any(|sample| {
            crate::geometry::same_topological_coordinate(sample.point.y.abs(), frame.pole())
        }) {
            return Ok(samples);
        }
        let mut encoded = Vec::with_capacity(samples.len().saturating_add(1));
        let mut index = 0;
        while let Some(first) = samples.get(index).copied() {
            if !crate::geometry::same_topological_coordinate(first.point.y.abs(), frame.pole()) {
                encoded.push(first);
                index = index.wrapping_add(1);
                continue;
            }
            let begin = index;
            let key = frame.quotient_vertex(first.point.x, first.point.y);
            index = index.wrapping_add(1);
            while samples
                .get(index)
                .is_some_and(|sample| frame.quotient_vertex(sample.point.x, sample.point.y) == key)
            {
                index = index.wrapping_add(1);
            }
            let last = *samples
                .get(index.wrapping_sub(1))
                .expect("a pole group contains its first sample");
            if begin == 0 && index == samples.len() {
                encoded.push(first);
                continue;
            }
            let ports = |sample: MappedCurveSample| {
                self.chart_local_pole_gauges(geometry, sample.parameter, sample.point)
                    .and_then(|ports| {
                        ports.ok_or_else(|| {
                            GeometryErrorKind::message(
                                "local pole tangent is unresolved at working precision",
                            )
                        })
                    })
            };
            if begin != 0 {
                let [incoming, _] = ports(first)?;
                encoded.push(MappedCurveSample {
                    point: incoming,
                    ..first
                });
            }
            if index != samples.len() {
                let [_, outgoing] = ports(last)?;
                encoded.push(MappedCurveSample {
                    point: outgoing,
                    ..last
                });
            }
        }
        Ok(encoded)
    }

    /// Propose complete curve images inside the original row's borrowed capacity.
    pub(super) fn propose(
        &self,
        tolerance: f64,
        capacity: ProposalCapacity<'_>,
    ) -> Result<Proposal<'_>> {
        let mut later = self.minimum_sites();
        capacity.check_additional(later)?;
        let mut occupied = 0_usize;
        let mut curves = Vec::with_capacity(self.curves.len());
        for (id, curve) in self.curves.iter().enumerate() {
            later = later.saturating_sub(curve.knots.len());
            if matches!(
                curve.geometry,
                Geometry::NormalComposite { .. } | Geometry::ClipComposite { .. }
            ) {
                curves.push(Vec::new());
                continue;
            }
            let available = capacity.reserve(occupied.saturating_add(later))?;
            let tolerance = if let Geometry::ClipArc { clip } = curve.geometry {
                // This arc is strictly outside all three incident primitives.
                // Its source-clearance bound, not output tolerance, controls
                // the proof-only observation.
                self.clip_at(clip).closure_tolerance()?
            } else {
                tolerance
            };
            let mut samples = Vec::new();
            let polar_curve = matches!(self.domain, TopologyDomain::Chart(_))
                && matches!(curve.geometry, Geometry::Local { .. });
            for (interval, &[lower, upper]) in curve.knots.array_windows::<2>().enumerate() {
                let mandatory = samples
                    .len()
                    .saturating_add(curve.knots.len().wrapping_sub(1).saturating_sub(interval))
                    .saturating_add(usize::from(samples.is_empty()));
                let approximation = approximate_mapped_interval_xy(
                    [lower, upper],
                    self.domain,
                    tolerance,
                    available.remaining().saturating_sub(mandatory),
                    |parameter| {
                        let point = self.sample(CurveId(id), parameter)?;
                        if !polar_curve {
                            return Ok(point);
                        }
                        let Some([incoming, outgoing]) =
                            self.chart_local_pole_gauges(curve.geometry, parameter, point)?
                        else {
                            return Ok(point);
                        };
                        Ok(if parameter.to_bits() == lower.to_bits() {
                            outgoing
                        } else if parameter.to_bits() == upper.to_bits() {
                            incoming
                        } else {
                            point
                        })
                    },
                    |first, last| self.travel.metric().segment_length(first, last),
                )?;
                samples.extend(
                    approximation
                        .samples
                        .into_iter()
                        .skip(usize::from(!samples.is_empty())),
                );
            }
            available.check_additional(samples.len())?;
            occupied = occupied.saturating_add(samples.len());
            curves.push(self.chart_local_ports(curve.geometry, samples)?);
        }
        Ok(Proposal {
            curves,
            observations: occupied,
            geometry: &self.curves,
            normal_expansions: &self.normal_expansions,
        })
    }

    /// Add an actual source-parameter midpoint requested by native construction.
    ///
    /// Feedback never supplies a replacement XY. Failure to split is a parameter
    /// plateau, not evidence that an areal footprint is Empty or Full.
    pub(super) fn split_encoding(&mut self, span: CurveSpan) -> bool {
        self.curve_at_mut(span.curve)
            .split_encoding(span.parameters)
    }

    /// Charge a new geometry-refinement sample to the original row before storing it.
    pub(super) fn refine_geometry(
        &mut self,
        span: CurveSpan,
        budget: &mut crate::geometry::ExpansionBudget,
    ) -> Result<bool> {
        self.curve_at_mut(span.curve)
            .refine_geometry(span.parameters, budget)
    }
}

/// Original program interval attached to one directed native input proxy.
#[derive(Clone, Copy)]
pub(super) struct CurveSpan {
    curve: CurveId,
    parameters: [f64; 2],
}

impl CurveSpan {
    /// Known endpoint receipt; native callers establish that this endpoint is present.
    #[expect(
        clippy::indexing_slicing,
        reason = "native endpoints enumerate this directed proxy's two issued stations"
    )]
    pub(super) const fn endpoint_station(self, endpoint: usize) -> CurveStation {
        CurveStation {
            curve: self.curve,
            parameter: self.parameters[endpoint],
        }
    }
}

/// A forward station issued by one program proposal, not a projected inverse.
#[derive(Clone, Copy)]
pub(super) struct CurveStation {
    curve: CurveId,
    parameter: f64,
}

/// One directed proxy interval on an unchanged spherical source's normal image.
pub(super) struct NormalInterval<'source> {
    pub(super) source: usize,
    arc: &'source crate::geographic::NormalArc,
}

/// Original affine parameter window behind one actual normal-image proxy.
///
/// This window constrains a numerical field inverse; its proxy interpolation
/// parameter is not itself original correspondence or endpoint eligibility.
pub(super) struct AffineInterval {
    pub(super) source: usize,
    pub(super) parameters: [ExactRational; 2],
}

/// Original corner provenance and source-directed interval on its carried image.
pub(super) struct CornerInterval {
    pub(super) sources: [usize; 2],
}

/// Requested offset provenance, distinct from footprint-only curve membership.
pub(super) enum OffsetInterval<'source> {
    Normal(NormalInterval<'source>),
    Affine(AffineInterval),
    Corner(CornerInterval),
}

/// Original correspondence of a known forward construction station.
pub(super) enum OffsetStation {
    Normal {
        source: usize,
        parameter: ExactRational,
    },
    Corner(Corner),
}

impl NormalInterval<'_> {
    /// Estimate source correspondence without promoting a numerical endpoint.
    ///
    /// `source` and `frame` are the original pair and frame which constructed
    /// this interval's arc. Keep the native direction and inverse parameter
    /// unnarrowed until the original field owner consumes the request.
    pub(super) fn project_unqualified(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        ray: [f64; 3],
    ) -> Result<ExactRational> {
        self.arc
            .project_direction_unqualified(frame, source, &ray.map(ExactDyadic::from_f64), [
                0.0, 1.0,
            ])
    }
}

/// One complete pending image per original program curve.
pub(super) struct Proposal<'program> {
    curves: Vec<Vec<MappedCurveSample>>,
    /// Physical sampler observations, excluding temporary native pole ports.
    observations: usize,
    geometry: &'program [PlannedCurve],
    normal_expansions: &'program [NormalExpansion],
}

/// Original footprint or requested walk through shared normal and clip images.
#[derive(Clone, Copy)]
pub(super) enum CurveView {
    Original,
    Requested,
}

struct ExpandedUses {
    curves: Range<usize>,
    interval: [f64; 2],
    reversed: bool,
}

impl Iterator for ExpandedUses {
    type Item = CurveUse;

    fn next(&mut self) -> Option<Self::Item> {
        let curve = if self.reversed {
            self.curves.next_back()?
        } else {
            self.curves.next()?
        };
        Some(CurveUse {
            curve: CurveId(curve),
            interval: self.interval,
            reversed: self.reversed,
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.curves.size_hint()
    }
}

impl ExactSizeIterator for ExpandedUses {}

/// Closed native contours, with an unchanged original interval per input proxy.
pub(super) struct InputContours {
    pub(super) arcs: Vec<([Point; 2], CurveSpan)>,
    pub(super) rings: Vec<Range<usize>>,
}

impl Proposal<'_> {
    /// Every planned curve is imaged in the same program order.
    #[expect(
        clippy::indexing_slicing,
        reason = "walks use CurveIds from the program that produced this proposal"
    )]
    fn samples(&self, curve: CurveId) -> &[MappedCurveSample] {
        &self.curves[curve.0]
    }

    /// Resolve the one expansion attached to this proposal's planned curve.
    #[expect(
        clippy::indexing_slicing,
        reason = "curve and expansion ordinals belong to the unchanged program snapshot"
    )]
    fn expanded_uses(&self, use_: CurveUse, view: CurveView) -> ExpandedUses {
        let geometry = self.geometry[use_.curve.0].geometry;
        let (curves, reversed) = if let Geometry::NormalComposite { expansion, .. } = geometry {
            let expansion = &self.normal_expansions[expansion];
            match view {
                CurveView::Original => (expansion.original.clone(), use_.reversed),
                CurveView::Requested => (
                    expansion.requested.clone(),
                    use_.reversed ^ expansion.requested_reverse,
                ),
            }
        } else if let Geometry::ClipComposite {
            parts: [first, end],
            requested,
        } = geometry
        {
            match view {
                CurveView::Original => (first..end, use_.reversed),
                CurveView::Requested => (requested.0..requested.0.wrapping_add(1), use_.reversed),
            }
        } else {
            (use_.curve.0..use_.curve.0.wrapping_add(1), use_.reversed)
        };
        ExpandedUses {
            curves,
            interval: use_.interval,
            reversed,
        }
    }

    pub(super) const fn observed_sites(&self) -> usize {
        self.observations
    }

    /// Ordered forward images with their source receipts, without contact noding.
    ///
    /// The point interval names an actual sampler station. Adjacent primitive
    /// endpoints remain separate receipts until the publication owner coalesces
    /// their construction-resolution images and original contributors.
    pub(super) fn sampled_walks<'walks>(
        &self,
        walks: impl ExactSizeIterator<Item = &'walks [CurveUse]>,
    ) -> Vec<Vec<(Point, CurveStation)>> {
        let mut result = Vec::with_capacity(walks.len());
        for walk in walks {
            let count = walk
                .iter()
                .flat_map(|&use_| self.expanded_uses(use_, CurveView::Requested))
                .fold(0_usize, |count, use_| {
                    count.saturating_add(self.samples(use_.curve).len())
                });
            let mut points = Vec::with_capacity(count);
            for use_ in walk
                .iter()
                .flat_map(|&use_| self.expanded_uses(use_, CurveView::Requested))
            {
                let samples = self.samples(use_.curve);
                let mut append = |sample: &MappedCurveSample| {
                    if sample.parameter >= use_.interval[0] && sample.parameter <= use_.interval[1]
                    {
                        points.push((sample.point, CurveStation {
                            curve: use_.curve,
                            parameter: sample.parameter,
                        }));
                    }
                };
                if use_.reversed {
                    for sample in samples.iter().rev() {
                        append(sample);
                    }
                } else {
                    for sample in samples {
                        append(sample);
                    }
                }
            }
            result.push(points);
        }
        result
    }

    /// Reuse each sampled image across all of its directed ring occurrences.
    pub(super) fn contours<'rings>(
        &self,
        rings: impl ExactSizeIterator<Item = &'rings [CurveUse]>,
        view: CurveView,
    ) -> InputContours {
        let mut arcs = Vec::new();
        let mut ranges = Vec::with_capacity(rings.len());
        for ring in rings {
            let start = arcs.len();
            for use_ in ring.iter().flat_map(|&use_| self.expanded_uses(use_, view)) {
                let samples = self.samples(use_.curve);
                let mut append = |pair: &[MappedCurveSample; 2]| {
                    let [mut first, mut last] = *pair;
                    if use_.reversed {
                        std::mem::swap(&mut first, &mut last);
                    }
                    arcs.push(([first.point, last.point], CurveSpan {
                        curve: use_.curve,
                        parameters: [first.parameter, last.parameter],
                    }));
                };
                let included = |pair: &&[MappedCurveSample; 2]| {
                    pair[0].parameter >= use_.interval[0] && pair[1].parameter <= use_.interval[1]
                };
                if use_.reversed {
                    for pair in samples.array_windows::<2>().filter(included).rev() {
                        append(pair);
                    }
                } else {
                    for pair in samples.array_windows::<2>().filter(included) {
                        append(pair);
                    }
                }
            }
            ranges.push(start..arcs.len());
        }
        InputContours {
            arcs,
            rings: ranges,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::space::GeometryModel;
    use crate::geometry::{ExpansionBudget, GENERATED_ITEM_LIMIT};

    #[test]
    fn only_literal_curve_endpoint_clocks_select_endpoint_receipts() {
        assert_eq!(CurveEnd::at(-0.0), Some(CurveEnd::Start));
        assert_eq!(CurveEnd::at(0.0), Some(CurveEnd::Start));
        assert_eq!(CurveEnd::at(1.0), Some(CurveEnd::End));
        for clock in [
            0.0_f64.next_up(),
            1.0_f64.next_down(),
            1.0_f64.next_up(),
            f64::NAN,
        ] {
            assert_eq!(CurveEnd::at(clock), None);
        }
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn local_circle_distinguishes_enclosing_tangent_and_pole_free(#[case] flattening: f64) {
        let frame = GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None)
                .unwrap();
        let center = Point::new_raw_xy(0.0, 85.0);
        let pole = Point::new_raw_xy(0.0, 90.0);
        let sector = LocalCurve::Arc {
            start: Point::new_raw_xy(1.0, 0.0),
            end: Point::new_raw_xy(-1.0, 0.0),
            sweep: std::f64::consts::PI,
        };
        let tangent = metric.segment_length(center, pole);
        assert!(
            chart_circle_encloses_pole(
                &metric,
                center,
                sector,
                DiskRadius::from_parts(0.1, 0).unwrap(),
            )
            .unwrap()
        );
        for radius in [0.05, tangent] {
            assert!(
                !chart_circle_encloses_pole(
                    &metric,
                    center,
                    sector,
                    DiskRadius::from_parts(radius, 0).unwrap(),
                )
                .unwrap()
            );
        }
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn east_signed_local_segment_retains_polar_clearance(#[case] flattening: f64) {
        let metric = crate::crs::GeodesicMetric::from_retained(
            "OGC:CRS84",
            GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let center = Point::new_raw_xy(0.0, 85.0);
        let side = LocalCurve::Segment {
            start: Point::new_raw_xy(1.0, 0.0),
            end: Point::new_raw_xy(1.0, 1.0),
        };
        let crossing = LocalCurve::Segment {
            start: Point::new_raw_xy(-1.0, 1.0),
            end: Point::new_raw_xy(1.0, 1.0),
        };
        let tiny = LocalCurve::Segment {
            start: Point::new_raw_xy(f64::from_bits(1), 0.0),
            end: Point::new_raw_xy(f64::from_bits(1), 1.0),
        };
        assert!(chart_segment_east_clearance(&metric, center, side).unwrap());
        assert!(!chart_segment_east_clearance(&metric, center, crossing).unwrap());
        assert!(!chart_segment_east_clearance(&metric, center, tiny).unwrap());
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn actual_tangent_sector_issues_both_native_pole_ports(#[case] flattening: f64) {
        let frame = GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None)
                .unwrap();
        let center = Point::new_raw_xy(10.0, 85.0);
        let pole = Point::new_raw_xy(10.0, 90.0);
        let radius = DiskRadius::from_parts(metric.segment_length(center, pole), 0).unwrap();
        let sector = LocalCurve::Arc {
            start: Point::new_raw_xy(1.0, 0.0),
            end: Point::new_raw_xy(-1.0, 0.0),
            sweep: std::f64::consts::PI,
        };
        let sources = [];
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "offset_curve");
        let mut program =
            CurveProgram::<Planning>::new(&sources, travel, radius, TopologyDomain::Chart(frame));
        let sector_use = program.local_with_anchors(center, sector, [None, None], None);
        program.condition_polar_chart_curves().unwrap();
        assert!(chart_local_curve_admitted(program.travel(), center, sector, radius).unwrap());
        let program = program.finish(ProgramUse::Raw).unwrap();
        let budget = ExpansionBudget::new("offset_curve", "tolerance");
        let proposal = program
            .propose(0.001, budget.proposal_capacity(program.minimum_sites()))
            .unwrap();
        let walk = [sector_use];
        let paths = proposal.sampled_walks(std::iter::once(walk.as_slice()));
        let pole_longitudes = paths[0]
            .iter()
            .filter(|(point, _)| matches!(point.y, 90.0))
            .map(|(point, _)| point.x)
            .collect::<Vec<_>>();
        assert!(pole_longitudes.iter().any(|&x| (x - 100.0).abs() < 1e-8));
        assert!(pole_longitudes.iter().any(|&x| (x + 80.0).abs() < 1e-8));
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn actual_tangent_segment_issues_both_native_pole_ports(#[case] flattening: f64) {
        let frame = GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None)
                .unwrap();
        let center = Point::new_raw_xy(10.0, 85.0);
        let pole = Point::new_raw_xy(10.0, 90.0);
        let radius = DiskRadius::from_parts(metric.segment_length(center, pole), 0).unwrap();
        let segment = LocalCurve::Segment {
            start: Point::new_raw_xy(-1.0, 1.0),
            end: Point::new_raw_xy(1.0, 1.0),
        };
        let sources = [];
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "offset_curve");
        let mut program =
            CurveProgram::<Planning>::new(&sources, travel, radius, TopologyDomain::Chart(frame));
        let segment_use = program.local_with_anchors(center, segment, [None, None], None);
        program.condition_polar_chart_curves().unwrap();
        assert!(chart_local_curve_admitted(program.travel(), center, segment, radius).unwrap());
        let program = program.finish(ProgramUse::Raw).unwrap();
        let budget = ExpansionBudget::new("offset_curve", "tolerance");
        let proposal = program
            .propose(0.001, budget.proposal_capacity(program.minimum_sites()))
            .unwrap();
        let walk = [segment_use];
        let paths = proposal.sampled_walks(std::iter::once(walk.as_slice()));
        let pole_longitudes = paths[0]
            .iter()
            .filter(|(point, _)| matches!(point.y, 90.0))
            .map(|(point, _)| point.x)
            .collect::<Vec<_>>();
        assert!(pole_longitudes.iter().any(|&x| (x + 80.0).abs() < 1e-8));
        assert!(pole_longitudes.iter().any(|&x| (x - 100.0).abs() < 1e-8));
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn local_segment_beyond_a_pole_retains_its_meridian_heading(#[case] flattening: f64) {
        let frame = GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None)
                .unwrap();
        let center = Point::new_raw_xy(10.0, 85.0);
        let pole = Point::new_raw_xy(10.0, 90.0);
        let radius = DiskRadius::from_parts(metric.segment_length(center, pole), 0)
            .unwrap()
            .product(1.25)
            .unwrap();
        let segment = LocalCurve::Segment {
            start: Point::new_raw_xy(-1.0, 1.0),
            end: Point::new_raw_xy(1.0, 1.0),
        };
        let sources = [];
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let mut program =
            CurveProgram::<Planning>::new(&sources, travel, radius, TopologyDomain::Chart(frame));
        let segment_use = program.local_with_anchors(center, segment, [None, None], None);
        program.condition_polar_chart_curves().unwrap();
        assert!(chart_local_curve_admitted(program.travel(), center, segment, radius).unwrap());
        let program = program.finish(ProgramUse::Raw).unwrap();
        let budget = ExpansionBudget::new("buffer", "tolerance");
        let proposal = program
            .propose(0.001, budget.proposal_capacity(program.minimum_sites()))
            .unwrap();
        let walk = [segment_use];
        let paths = proposal.sampled_walks(std::iter::once(walk.as_slice()));
        assert!(paths[0].iter().all(|(point, _)| point.y < 90.0));
        assert!(
            paths[0]
                .iter()
                .any(|(point, _)| (point.x + 170.0).abs() < 1e-8)
        );
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn radial_local_segment_retains_its_actual_pole_passage(#[case] flattening: f64) {
        let frame = GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None)
                .unwrap();
        let center = Point::new_raw_xy(10.0, 85.0);
        let pole = Point::new_raw_xy(10.0, 90.0);
        let radius = DiskRadius::from_parts(metric.segment_length(center, pole), 0).unwrap();
        let segment = LocalCurve::Segment {
            start: Point::new_raw_xy(0.0, 0.5),
            end: Point::new_raw_xy(0.0, 1.5),
        };
        let sources = [];
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "offset_curve");
        let mut program =
            CurveProgram::<Planning>::new(&sources, travel, radius, TopologyDomain::Chart(frame));
        let use_ = program.local_with_anchors(center, segment, [None, None], None);
        program.condition_polar_chart_curves().unwrap();
        assert!(chart_local_curve_admitted(program.travel(), center, segment, radius).unwrap());
        let program = program.finish(ProgramUse::Raw).unwrap();
        let budget = ExpansionBudget::new("offset_curve", "tolerance");
        let proposal = program
            .propose(0.001, budget.proposal_capacity(program.minimum_sites()))
            .unwrap();
        let walk = [use_];
        let paths = proposal.sampled_walks(std::iter::once(walk.as_slice()));
        let pole_longitudes = paths[0]
            .iter()
            .filter(|(point, _)| matches!(point.y, 90.0))
            .map(|(point, _)| point.x)
            .collect::<Vec<_>>();
        assert!(pole_longitudes.iter().any(|&x| (x - 10.0).abs() < 1e-8));
        assert!(pole_longitudes.iter().any(|&x| (x + 170.0).abs() < 1e-8));
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn radial_crossing_retains_a_pole_between_published_source_stations() {
        let frame = GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(10.0, 6.0);
        let radius = DiskRadius::from_parts(1.0, 0).unwrap();
        let segment = LocalCurve::Segment {
            start: Point::new_raw_xy(0.0, -1.5),
            end: Point::new_raw_xy(0.0, 1.5),
        };
        let sources = [];
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "offset_curve");
        let crossing = chart_radial_pole_crossing(&travel, center, segment, radius)
            .unwrap()
            .expect("the selected meridian crosses the north pole strictly");
        let mut program =
            CurveProgram::<Planning>::new(&sources, travel, radius, TopologyDomain::Chart(frame));
        let use_ = program.local_with_anchors(center, segment, [None, None], None);
        let sampled = program
            .travel()
            .at_vector(center, radius, segment.vector(crossing.0))
            .unwrap();
        assert!(
            !crate::geometry::same_topological_coordinate(sampled.y, crossing.1.y),
            "this case must cross between published source stations"
        );
        program.condition_polar_chart_curves().unwrap();
        let program = program.finish(ProgramUse::Raw).unwrap();
        let budget = ExpansionBudget::new("offset_curve", "tolerance");
        let proposal = program
            .propose(0.01, budget.proposal_capacity(program.minimum_sites()))
            .unwrap();
        let walk = [use_];
        let paths = proposal.sampled_walks(std::iter::once(walk.as_slice()));
        let pole_longitudes = paths[0]
            .iter()
            .filter(|(point, _)| matches!(point.y, 90.0))
            .map(|(point, _)| point.x)
            .collect::<Vec<_>>();
        assert!(pole_longitudes.iter().any(|&x| (x - 10.0).abs() < 1e-8));
        assert!(pole_longitudes.iter().any(|&x| (x + 170.0).abs() < 1e-8));
    }

    #[test]
    fn radial_crossing_uses_the_native_distance_to_a_nearby_pole() {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let center = Point::new_raw_xy(0.0, frame.pole().next_down());
        let pole = Point::new_raw_xy(0.0, frame.pole());
        let metric =
            crate::crs::GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None)
                .unwrap();
        let bounds = point_distance_bounds(&metric, center, pole).unwrap();
        assert!(bounds.lower > 0.0);
        let radius = DiskRadius::from_parts(bounds.estimate * 2.0, 0).unwrap();
        let segment = LocalCurve::Segment {
            start: Point::new_raw_xy(0.0, 0.0),
            end: Point::new_raw_xy(0.0, 1.0),
        };
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "offset_curve");
        let (parameter, crossing) = chart_radial_pole_crossing(&travel, center, segment, radius)
            .unwrap()
            .expect("the positive native pole distance lies inside the segment");
        assert!((parameter - 0.5).abs() < 1e-10);
        assert_eq!(crossing.y, pole.y);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn literal_consuming_miter_keeps_actual_contacts_on_its_sheet() {
        let frame = GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(200.0, 0.0);
        let sources = [
            Edge::new(
                [Point::new_raw_xy(190.0, 0.0), center],
                TopologyDomain::Cartesian,
                frame,
            )
            .unwrap(),
            Edge::new(
                [center, Point::new_raw_xy(200.0, 10.0)],
                TopologyDomain::Cartesian,
                frame,
            )
            .unwrap(),
        ];
        let travel = GeographicTravel::new(&metric, GeometryModel::Planar, "offset_curve");
        let radius = DiskRadius::from_parts(0.1, 0).unwrap();
        let mut program =
            CurveProgram::<Planning>::new(&sources, travel, radius, TopologyDomain::Cartesian);
        let normals = [
            program.normal(0, NormalSide::Right),
            program.normal(1, NormalSide::Right),
        ];
        let line = ClipLine::new([1.0, 0.0], [0.0, 1.0]).unwrap();
        let join = program
            .consuming_join(
                center,
                line,
                Corner {
                    sources: [0, 1],
                    side: NormalSide::Right,
                    reversed: false,
                },
                normals,
                0.1,
                0.0,
            )
            .unwrap();
        let program = program.finish(ProgramUse::Raw).unwrap();
        let budget = ExpansionBudget::new("offset_curve", "tolerance");
        let proposal = program
            .propose(1e-4, budget.proposal_capacity(program.minimum_sites()))
            .unwrap();
        let join_walk = [join];
        let walks = proposal.sampled_walks(std::iter::once(join_walk.as_slice()));
        for (point, _) in &walks[0] {
            assert!(point.x > 180.0);
            let (distance, bearing, _) = program.travel.inverse_unit(center, *point).unwrap();
            let tangent = crate::crs::sincos_degrees(bearing, 0.0).into();
            let [height, _] = line.coordinates(tangent).unwrap();
            assert!((height.round().unwrap() * distance - 0.01).abs() < 1e-11);
        }
        let before = proposal.sampled_walks(std::iter::once(&normals[..1]));
        let after = proposal.sampled_walks(std::iter::once(&normals[1..]));
        let incoming = proposal.contours(std::iter::once(&normals[..1]), CurveView::Requested);
        let Some(OffsetInterval::Affine(window)) =
            program.offset_interval(incoming.arcs[0].1).unwrap()
        else {
            panic!("an original affine piece retains its actual source window");
        };
        assert!(window.parameters[0].is_zero());
        assert!(
            window.parameters[1]
                .try_cmp(&ExactRational::one())
                .unwrap()
                .is_lt()
        );
        let endpoints = [walks[0][0].0, walks[0].last().unwrap().0];
        assert!(endpoints.iter().any(|&point| {
            super::super::source::same_position(frame, point, before[0].last().unwrap().0)
        }));
        assert!(
            endpoints
                .iter()
                .any(|&point| super::super::source::same_position(frame, point, after[0][0].0))
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn literal_continued_walk_keeps_its_sheet_and_responsible_corner() {
        let frame = GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(200.0, 0.0);
        let sources = [
            Edge::new(
                [Point::new_raw_xy(199.9, 0.0), center],
                TopologyDomain::Cartesian,
                frame,
            )
            .unwrap(),
            Edge::new(
                [center, Point::new_raw_xy(200.0, 0.1)],
                TopologyDomain::Cartesian,
                frame,
            )
            .unwrap(),
        ];
        let travel = GeographicTravel::new(&metric, GeometryModel::Planar, "offset_curve");
        let radius = DiskRadius::from_parts(0.1, 0).unwrap();
        let mut program =
            CurveProgram::<Planning>::new(&sources, travel, radius, TopologyDomain::Cartesian);
        let incoming = program.normal(0, NormalSide::Left);
        let outgoing = program.normal(1, NormalSide::Left);
        let contact = program
            .ellipsoidal_inside_contact([0, 1], NormalSide::Left, [[1.0, 0.0], [0.0, 1.0]], 0.0)
            .unwrap();
        let expected = 200.0 - 0.1_f64.tan().asin().to_degrees();
        assert!((contact.point.x - expected).abs() < 1e-11);
        let corner = Corner {
            sources: [0, 1],
            side: NormalSide::Left,
            reversed: false,
        };
        program
            .join_inside_normals([incoming, outgoing], &contact, corner)
            .unwrap();
        let mut program = program.finish(ProgramUse::Raw).unwrap();
        let walk = [incoming, outgoing];
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        let proposal = program
            .propose(1e-3, budget.proposal_capacity(program.minimum_sites()))
            .unwrap();
        let contours = proposal.contours(std::iter::once(walk.as_slice()), CurveView::Requested);
        let span = contours
            .arcs
            .into_iter()
            .find(|(points, _)| points[0].x > expected + 1.0 && points[1].x < 199.8)
            .expect("the reversed incoming excursion retains its actual source interval")
            .1;
        let Some(OffsetInterval::Corner(recipe)) = program.offset_interval(span).unwrap() else {
            panic!("visibility cuts of a continuation keep its responsible corner");
        };
        assert_eq!(recipe.sources, corner.sources);
        drop(proposal);
        assert!(program.refine_geometry(span, &mut budget).unwrap());
        let proposal = program
            .propose(1e-3, budget.proposal_capacity(program.minimum_sites()))
            .unwrap();
        let walks = proposal.sampled_walks(std::iter::once(walk.as_slice()));
        assert!(walks[0].iter().all(|(point, _)| point.x > 180.0));
        let (_, station) = walks[0]
            .iter()
            .find(|(point, _)| point.x > expected + 0.1 && point.x < 199.8)
            .expect("source refinement adds a genuine continuation interior");
        let Some(OffsetStation::Corner(actual)) = program.offset_station(*station).unwrap() else {
            panic!("outside-original stations belong to the responsible join corner");
        };
        assert_eq!(actual.sources, corner.sources);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn local_ellipsoidal_clip_closure_stays_outside_incident_strips() {
        let model = crate::crs::metric_model(Some("+proj=longlat +a=1 +rf=50 +type=crs")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model)
            .unwrap()
            .unit_surface();
        let domain = TopologyDomain::Spherical(metric.frame);
        let center = Point::new_raw_xy(0.0, 0.0);
        let sources = [
            Edge::new([Point::new_raw_xy(-0.3, 0.0), center], domain, metric.frame).unwrap(),
            Edge::new([center, Point::new_raw_xy(0.0, 0.3)], domain, metric.frame).unwrap(),
        ];
        let travel = GeographicTravel::new(&metric, GeometryModel::Spherical, "buffer");
        let radius = DiskRadius::from_parts(0.01, 0).unwrap();
        let mut program = CurveProgram::<Planning>::new(&sources, travel, radius, domain);
        let boundary = program
            .clip_boundary(
                center,
                ClipLine::new([1.0, 0.0], [0.0, 1.0]).unwrap(),
                radius.product(0.1).unwrap(),
                Corner {
                    sources: [0, 1],
                    side: NormalSide::Right,
                    reversed: false,
                },
                &[0, 1],
            )
            .unwrap()
            .unwrap();
        let program = program.finish(ProgramUse::Footprint).unwrap();
        assert_eq!(
            program.sample(boundary[0].curve, 1.0).unwrap(),
            program.sample(boundary[1].curve, 0.0).unwrap()
        );
        assert_eq!(
            program.sample(boundary[0].curve, 0.0).unwrap(),
            program.sample(boundary[1].curve, 1.0).unwrap()
        );
        let mut radial = Vec::new();
        for parameter in [0.0, 0.25, 0.5, 0.75, 1.0] {
            let point = program.sample(boundary[1].curve, parameter).unwrap();
            radial.push(program.travel.inverse_unit(center, point).unwrap().0);
        }
        // Each original .3-degree carrier is shorter than .006 unit-axis
        // distance; its .01 strip lies inside .016 of the corner.
        assert!(radial.iter().all(|&distance| distance > 0.02));
        assert!(
            radial
                .iter()
                .all(|&distance| (distance - radial[0]).abs() < 1e-12)
        );
    }

    #[test]
    fn local_normal_ranges_preserve_reverse_and_collapsed_images() {
        let range = |trim| NormalRange {
            ends: [
                NormalEnd::Joined {
                    trim: DiskRadius::from_parts(trim, 0).unwrap(),
                    junction: NormalJunctionId(0),
                },
                NormalEnd::Joined {
                    trim: DiskRadius::from_parts(trim, 0).unwrap(),
                    junction: NormalJunctionId(1),
                },
            ],
        };
        let extent = ExactDyadic::one();
        let reversed = range(0.75);
        let reversed_piece = NormalPiece {
            parent: CurveId(0),
            phases: reversed.bounds(&extent).unwrap(),
        };
        assert!(reversed.collapsed_contact(&extent).unwrap().is_none());
        for (parameter, expected) in [(0.0, 0.75), (0.5, 0.5), (1.0, 0.25)] {
            assert_eq!(
                reversed_piece.phase(parameter).unwrap(),
                ExactDyadic::from_f64(expected),
            );
        }
        let collapsed = range(0.5);
        let collapsed_piece = NormalPiece {
            parent: CurveId(0),
            phases: collapsed.bounds(&extent).unwrap(),
        };
        assert_eq!(
            collapsed.collapsed_contact(&extent).unwrap(),
            Some(NormalJunctionId(0)),
        );
        assert_eq!(
            collapsed_piece.phase(0.75).unwrap(),
            ExactDyadic::from_f64(0.5),
        );

        // Ordinary local excursions around a sub-binary64 original edge still
        // retain its actual midpoint, rather than cancelling it into an endpoint.
        let mut tiny = ExactDyadic::one();
        tiny.exponent = -2100;
        let mut midpoint = tiny.clone();
        midpoint.exponent = midpoint.exponent.wrapping_sub(1);
        let piece = NormalPiece {
            parent: CurveId(0),
            phases: range(0.25).bounds(&tiny).unwrap(),
        };
        assert_eq!(piece.phase(0.5).unwrap(), midpoint);
    }

    #[test]
    fn original_carrier_conditioning_does_not_spend_generated_publication_credit() {
        let mut curve = PlannedCurve {
            geometry: Geometry::Original { edge: 0 },
            knots: vec![0.0, 1.0],
        };
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        budget.add(GENERATED_ITEM_LIMIT).unwrap();
        assert!(curve.refine_geometry([0.0, 1.0], &mut budget).unwrap());
        assert!(curve.refine_geometry([0.0, 0.5], &mut budget).unwrap());
        assert_eq!(curve.knots, vec![0.0, 0.25, 0.5, 1.0]);
        assert_eq!(budget.used(), GENERATED_ITEM_LIMIT);
    }

    #[test]
    fn geometry_refinement_charges_once_before_mutation_and_keeps_publication_room() {
        let mut curve = PlannedCurve {
            geometry: Geometry::Local {
                center: Point::new_raw_xy(0.0, 0.0),
                curve: LocalCurve::Segment {
                    start: Point::new_raw_xy(0.0, -1.0),
                    end: Point::new_raw_xy(0.0, 1.0),
                },
                anchors: [None; 2],
                corner: None,
            },
            knots: vec![0.0, 0.5, 1.0],
        };
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        budget.add(GENERATED_ITEM_LIMIT.wrapping_sub(5)).unwrap();
        let before = budget.used();
        budget
            .with_reserved(4, |work| {
                assert!(curve.refine_geometry([0.0, 0.5], work)?);
                assert!(!curve.refine_geometry([0.0, 0.5], work)?);
                curve.refine_geometry([0.5, 1.0], work).unwrap_err();
                Ok(())
            })
            .unwrap();
        assert_eq!(curve.knots, vec![0.0, 0.25, 0.5, 1.0]);
        assert_eq!(budget.used().wrapping_sub(before), 1);
        assert_eq!(budget.remaining(), 4);
    }
}
