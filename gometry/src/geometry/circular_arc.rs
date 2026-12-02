//! Circular arcs through three stored points, the sections of an ISO SQL/MM `CircularString`:
//! center, signed sweep, arc length, extents, signed segment area and equal-angle subdivision.
//!
//! Arcs are defined in raw coordinate space; callers decide whether that space is planar.
//! Direction and collinearity come from the exact orientation predicate on the stored
//! coordinates, so a nearly straight arc never flips direction through rounding. The metric
//! values are closed-form binary64 evaluations, not certified results.

use std::f64::consts::{FRAC_PI_2, TAU};

use crate::error::Result;
use crate::geometry::numerics::product::exact_power_of_two;
use crate::geometry::numerics::product_sum::ExactSum;
use crate::geometry::segments::stored_orientation_sum;
use crate::geometry::{
    Bounds, CoordSeq, CoordSeqBuilder, Coordinates, ExpansionBudget, ExtendedParts, ExtendedShape,
    GeometryErrorKind, GeometryKind, LineSeq, MultiLineString, MultiMember, MultiPolygon, Point,
    Polygon, Ring, Shape,
};

/// One arc section `(p0, p1, p2)`: the circle through the three points, traversed from `p0`
/// through `p1` to `p2`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Arc {
    /// Collinear or coincident control points: the straight path `p0 → p1 → p2`, as
    /// PostGIS treats a degenerate arc.
    Linear,
    /// A proper arc. `sweep` is signed: positive counterclockwise, at most a full turn.
    /// `mid_fraction` is the fraction of the sweep at which the arc passes `p1`.
    Circular {
        midpoint: (f64, f64),
        outward: (f64, f64),
        radius: f64,
        sweep: f64,
        chord: Option<ArcChord>,
        mid_fraction: f64,
    },
}

/// An open arc's chord and the sine and cosine of its unsigned half-sweep.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct ArcChord {
    half_length: f64,
    sin: f64,
    cos: f64,
}

impl ArcChord {
    fn sagitta(self) -> f64 {
        self.half_length * (self.sin / (1.0 + self.cos))
    }
}

/// How finely `linearize` replaces each arc with chords.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Linearization {
    /// Chords per quarter circle, as in PostGIS `ST_CurveToLine` (default 32).
    QuadrantSegments(u32),
    /// Largest distance between an arc and its chord, in coordinate units.
    MaxDeviation(f64),
}

impl Linearization {
    /// PostGIS `ST_CurveToLine`'s default: 32 chords per quarter circle.
    pub(crate) const DEFAULT: Self = Self::QuadrantSegments(32);

    /// The caller-facing parameter that controls the generated vertex count.
    pub(crate) const fn parameter(self) -> &'static str {
        match self {
            Self::QuadrantSegments(_) => "quadrant_segments",
            Self::MaxDeviation(_) => "max_deviation",
        }
    }
}

impl Arc {
    pub(crate) fn new(p0: (f64, f64), p1: (f64, f64), p2: (f64, f64)) -> Self {
        if p0 == p1 || p1 == p2 {
            return Self::Linear;
        }
        if p0 == p2 {
            // ISO SQL/MM: a closed three-point arc is the full circle with diameter p0–p1.
            let (dx, dy) = difference(p1, p0);
            let (radius, outward) = chord_basis(p1, p0, (dx, dy));
            return Self::Circular {
                midpoint: midpoint(p0, p1),
                outward,
                radius,
                sweep: TAU,
                chord: None,
                mid_fraction: 0.5,
            };
        }
        let [a, b, q] = [difference(p1, p0), difference(p2, p1), difference(p2, p0)];
        let max = a.0.abs().max(a.1.abs()).max(b.0.abs()).max(b.1.abs());
        let shift = normalization_shift(max);
        let [a, b] = if shift == 0 {
            [a, b]
        } else {
            let scale = exact_power_of_two(shift);
            [
                scaled_difference(p1, p0, a, scale),
                scaled_difference(p2, p1, b, scale),
            ]
        };
        // The turning angle between the two successive chords is half the signed
        // sweep. It stays well-conditioned when the circumcenter is far away.
        let Some(det) = arc_determinant(p0, p1, p2, a, b, shift) else {
            return Self::Linear;
        };
        let dot = a.0.mul_add(b.0, a.1 * b.1);
        let magnitude = det.abs().hypot(dot);
        let (sin, cos) = if magnitude > 0.0 {
            (det.abs() / magnitude, (dot / magnitude).clamp(-1.0, 1.0))
        } else {
            (0.0, 1.0)
        };
        let half = det.abs().atan2(dot);
        let (half_length, (x, y)) = chord_basis(p2, p0, q);
        let direction = 1.0_f64.copysign(det);
        let radius = half_length / sin;
        let scale = exact_power_of_two(shift);
        let q = scaled_difference(p2, p0, q, scale);
        // Likewise, the turn to p1 is twice the angle subtended by p0–p1 at p2.
        let mid_dot = q.0.mul_add(b.0, q.1 * b.1);
        let mid_fraction = if half > 0.0 {
            (det.abs().atan2(mid_dot) / half).clamp(0.0, 1.0)
        } else {
            // The arc is too shallow to represent its angle, but the control
            // point's along-chord position still matters for Z and M.
            (a.0.mul_add(x, a.1 * y) / q.0.mul_add(x, q.1 * y)).clamp(0.0, 1.0)
        };
        Self::Circular {
            midpoint: midpoint(p0, p2),
            outward: (direction * y, -direction * x),
            radius,
            sweep: (2.0 * half).copysign(det),
            chord: Some(ArcChord {
                half_length,
                sin,
                cos,
            }),
            mid_fraction,
        }
    }

    /// Path length from `p0` to `p2`.
    pub(crate) fn length(self, p0: (f64, f64), p1: (f64, f64), p2: (f64, f64)) -> f64 {
        match self {
            Self::Linear => (p1.0 - p0.0).hypot(p1.1 - p0.1) + (p2.0 - p1.0).hypot(p2.1 - p1.1),
            Self::Circular {
                radius,
                sweep,
                chord,
                ..
            } => arc_length(radius, sweep.abs(), chord),
        }
    }

    /// Widen `bounds` (`[minx, miny, maxx, maxy]`) to the arc: its control points and every
    /// axis-aligned extreme the sweep passes.
    pub(crate) fn extend_bounds(
        self,
        p0: (f64, f64),
        p1: (f64, f64),
        p2: (f64, f64),
        bounds: &mut [f64; 4],
    ) {
        for (x, y) in [p0, p1, p2] {
            include(bounds, x, y);
        }
        let Self::Circular {
            midpoint,
            outward,
            radius,
            chord,
            ..
        } = self
        else {
            return;
        };
        let [minx, miny, maxx, maxy] = bounds;
        *minx = minx.min(axis_extreme(
            midpoint.0, outward.0, outward.1, -1.0, radius, chord,
        ));
        *miny = miny.min(axis_extreme(
            midpoint.1, outward.1, outward.0, -1.0, radius, chord,
        ));
        *maxx = maxx.max(axis_extreme(
            midpoint.0, outward.0, outward.1, 1.0, radius, chord,
        ));
        *maxy = maxy.max(axis_extreme(
            midpoint.1, outward.1, outward.0, 1.0, radius, chord,
        ));
    }

    /// Signed area between the arc and its chord `p2 → p0`, positive for a counterclockwise
    /// arc. Added to the shoelace sum over chords, it gives a curved ring's enclosed area.
    pub(crate) fn segment_area(self) -> f64 {
        match self {
            Self::Linear => 0.0,
            Self::Circular {
                radius,
                sweep,
                chord,
                ..
            } => {
                let theta = sweep.abs();
                let area = if theta <= 1.0 {
                    // Area = length² · (θ − sin θ) / (2 θ²). Keep θ attached
                    // to the first length so a large radius is never squared.
                    let length = arc_length(radius, theta, chord);
                    (length * theta) * (length * (0.5 * normalized_excess(theta)))
                } else {
                    (radius * 0.5) * (radius * (theta - theta.sin()))
                };
                area.copysign(sweep)
            },
        }
    }

    /// Circular segment and arc centroids both lie on the perpendicular chord
    /// bisector. Use a height from the chord, not center plus nearly one radius.
    fn centroid_offset(
        self,
        p0: (f64, f64),
        p2: (f64, f64),
        origin: (f64, f64),
        segment: bool,
    ) -> (f64, f64) {
        let Self::Circular {
            midpoint: center,
            outward,
            radius,
            sweep,
            chord,
            ..
        } = self
        else {
            unreachable!("circular centroid needs a noncollinear arc");
        };
        let Some(c) = chord else {
            return difference(center, origin);
        };
        let theta = sweep.abs();
        let height = if theta <= 1.0 {
            let half = theta * 0.5;
            let quarter = half * 0.5;
            let n_half = normalized_excess(half);
            let quarter_sinc = 1.0 - quarter * quarter * normalized_excess(quarter);
            // Divide by 1−cos(half) using half²/(1−cos(half)) = 2/sinc(quarter)².
            let ratio = 2.0 / (quarter_sinc * quarter_sinc);
            let fraction = if segment {
                // Segment centroid radius is sinc(half)³/(6N(theta)), where
                // N(x) = (x−sin x)/x³. Factor half² out of its difference from
                // 1 before subtracting cos(half). The limit is 2/5 of the sagitta.
                let sinc = 1.0 - half * half * n_half;
                let tail = excess_tail(theta * theta);
                let denom = 1.0 - (theta * theta / 20.0) * tail;
                1.0 + ratio * (0.2 * tail - n_half * sinc.mul_add(sinc + 1.0, 1.0)) / denom
            } else {
                1.0 - ratio * n_half
            };
            c.sagitta() * fraction
        } else {
            let from_center = if segment {
                let excess = theta - theta.sin();
                (4.0 / 3.0) * (c.sin * c.sin * c.sin) / excess
            } else {
                c.sin / (theta * 0.5)
            };
            radius * (from_center - c.cos)
        };
        let local = midpoint(difference(p0, origin), difference(p2, origin));
        (
            outward.0.mul_add(height, local.0),
            outward.1.mul_add(height, local.1),
        )
    }

    /// Number of equal-angle chords for this arc: at least one per quarter turn.
    pub(crate) fn chord_count(self, policy: Linearization) -> usize {
        let Self::Circular {
            radius,
            sweep,
            chord,
            ..
        } = self
        else {
            return 2;
        };
        let turn = sweep.abs();
        let step = match policy {
            Linearization::QuadrantSegments(segments) => FRAC_PI_2 / f64::from(segments.max(1)),
            Linearization::MaxDeviation(deviation) => {
                let ratio = (deviation / radius) * 0.5;
                if let Some(c) = chord.filter(|_| turn <= 1.0) {
                    let sagitta = c.sagitta();
                    if sagitta <= deviation {
                        return 2;
                    }
                    // Chord sagitta is proportional to sin²(quarter turn).
                    // Use the entire arc's sagitta as the reference rather
                    // than dividing by a possibly unrepresentable radius.
                    let quarter = turn * 0.25;
                    let s = (deviation.sqrt() / sagitta.sqrt()) * quarter.sin();
                    let count = if s > 0.0 {
                        quarter / s.asin()
                    } else {
                        sagitta.sqrt() / deviation.sqrt()
                    };
                    return rounded_chord_count(count);
                }
                if ratio >= 0.5 {
                    FRAC_PI_2
                } else {
                    (4.0 * ratio.sqrt().asin()).min(FRAC_PI_2)
                }
            },
        };
        rounded_chord_count(turn / step)
    }

    /// Emit the interior points of the arc's chord path, excluding both stored endpoints,
    /// as `(x, y, fraction)`. `fraction` locates the point along the sweep, or along the
    /// straight path for [`Arc::Linear`], for interpolating Z and M.
    pub(crate) fn interior_points(
        self,
        p1: (f64, f64),
        chords: usize,
        emit: &mut impl FnMut(f64, f64, f64),
    ) {
        match self {
            Self::Linear => emit(p1.0, p1.1, 0.5),
            Self::Circular {
                midpoint,
                outward,
                radius,
                sweep,
                chord,
                ..
            } => {
                let direction = 1.0_f64.copysign(sweep);
                let tangent = (-direction * outward.1, direction * outward.0);
                let theta = sweep.abs();
                let shallow = chord.filter(|_| theta <= 1.0).map(|c| {
                    let (sin, cos) = (theta * 0.25).sin_cos();
                    (c.half_length, c.sagitta(), sin, cos)
                });
                for step in 1..chords {
                    let fraction = step as f64 / chords as f64;
                    let t = 2.0 * fraction - 1.0;
                    let angle = (theta * 0.5) * t;
                    let (along, height) = if let Some((half_length, h, sin, cos)) = shallow {
                        let (along_fraction, height_ratio) = if theta <= 1e-8 {
                            (t, t)
                        } else {
                            let (s, c) = (angle * 0.5).sin_cos();
                            let ratio = s / sin;
                            (ratio * (c / cos), ratio)
                        };
                        (
                            half_length * along_fraction,
                            h * (1.0 - height_ratio * height_ratio),
                        )
                    } else {
                        let (sin, cos) = angle.sin_cos();
                        (radius * sin, radius * (cos - chord.map_or(0.0, |c| c.cos)))
                    };
                    emit(
                        tangent
                            .0
                            .mul_add(along, outward.0.mul_add(height, midpoint.0)),
                        tangent
                            .1
                            .mul_add(along, outward.1.mul_add(height, midpoint.1)),
                        fraction,
                    );
                }
            },
        }
    }

    /// Fraction of the sweep (or straight path) at which the arc passes `p1`.
    pub(crate) const fn mid_fraction(self) -> f64 {
        match self {
            Self::Linear => 0.5,
            Self::Circular { mid_fraction, .. } => mid_fraction,
        }
    }
}

const fn difference(a: (f64, f64), b: (f64, f64)) -> (f64, f64) {
    (a.0 - b.0, a.1 - b.1)
}

const fn midpoint(a: (f64, f64), b: (f64, f64)) -> (f64, f64) {
    (a.0.midpoint(b.0), a.1.midpoint(b.1))
}

#[expect(
    clippy::arithmetic_side_effects,
    reason = "the nonnegative binary64 magnitude has an 11-bit exponent field; the returned shift is in -1023..=1022"
)]
fn normalization_shift(max: f64) -> i32 {
    let exponent = ((max.to_bits() >> 52) as i32 - 1023).max(-1022);
    if (-450..=450).contains(&exponent) {
        0
    } else {
        -exponent.min(1023)
    }
}

fn scaled_difference(a: (f64, f64), b: (f64, f64), d: (f64, f64), scale: f64) -> (f64, f64) {
    let component = |a: f64, b: f64, d: f64| {
        if d.is_finite() {
            d * scale
        } else {
            a * scale - b * scale
        }
    };
    (component(a.0, b.0, d.0), component(a.1, b.1, d.1))
}

/// Half the chord length and its unit direction, normalizing only when the
/// ordinary norm would overflow or round to subnormal precision.
fn chord_basis(a: (f64, f64), b: (f64, f64), d: (f64, f64)) -> (f64, (f64, f64)) {
    let length = d.0.hypot(d.1);
    if length.is_normal() {
        return (length * 0.5, (d.0 / length, d.1 / length));
    }
    let scale = exact_power_of_two(normalization_shift(d.0.abs().max(d.1.abs())));
    let (x, y) = scaled_difference(a, b, d, scale);
    let norm = x.hypot(y);
    ((norm * 0.5) / scale, (x / norm, y / norm))
}

/// A well-conditioned determinant needs only two products. Refine cancellation
/// against the original points, not already-rounded differences; the metric
/// needs the magnitude as well as a certified direction.
#[expect(
    clippy::float_cmp,
    reason = "coordinate identity certifies axis-aligned collinearity; nearby but unequal ordinates must not collapse"
)]
#[expect(
    clippy::arithmetic_side_effects,
    reason = "doubling the normalization shift in -1023..=1022 fits i32"
)]
fn arc_determinant(
    p0: (f64, f64),
    p1: (f64, f64),
    p2: (f64, f64),
    a: (f64, f64),
    b: (f64, f64),
    shift: i32,
) -> Option<f64> {
    if (p0.0 == p1.0 && p1.0 == p2.0) || (p0.1 == p1.1 && p1.1 == p2.1) {
        return None;
    }
    let left = a.0 * b.1;
    let right = a.1 * b.0;
    let det = left - right;
    // At most a few 1e-12 relative error from the fast subtraction, and
    // comfortably inside the certified orientation filter's sign bound.
    if det.abs() > (left.abs() + right.abs()) * 1e-4 + f64::MIN_POSITIVE {
        return Some(det);
    }
    let exact = stored_orientation_sum(p0.0, p0.1, p1.0, p1.1, p2.0, p2.1);
    let det = exact.round_scaled_to_binary64(2 * shift);
    if det == 0.0 && exact.ordering().is_eq() {
        return None;
    }
    // Signed underflow still describes a proper arc and preserves its direction.
    Some(det)
}

fn arc_length(radius: f64, theta: f64, chord: Option<ArcChord>) -> f64 {
    match chord {
        Some(c) if theta <= 1e-8 => 2.0 * c.half_length,
        Some(c) if c.cos >= 0.0 => c.half_length * (theta / c.sin),
        _ => radius * theta,
    }
}

fn axis_extreme(
    midpoint: f64,
    parallel: f64,
    normal: f64,
    sign: f64,
    radius: f64,
    chord: Option<ArcChord>,
) -> f64 {
    let Some(c) = chord else {
        return radius.mul_add(sign, midpoint);
    };
    let alignment = sign * parallel;
    let perpendicular = normal.abs();
    let included = if c.cos >= 0.0 {
        alignment >= 0.0 && perpendicular <= c.sin
    } else {
        alignment >= 0.0 || perpendicular >= c.sin
    };
    if !included {
        return f64::NAN; // Do not widen the stored control points on this side.
    }
    if c.cos >= 0.0 {
        // R(1−|parallel|), without subtracting from 1 or multiplying an
        // effectively infinite radius by a tiny angular correction.
        let offset = if perpendicular == 0.0 {
            0.0
        } else {
            c.half_length * (perpendicular / c.sin) * (perpendicular / (1.0 + alignment))
        };
        sign.mul_add(offset, parallel.mul_add(c.sagitta(), midpoint))
    } else {
        radius.mul_add(sign - parallel * c.cos, midpoint)
    }
}

fn rounded_chord_count(count: f64) -> usize {
    // Shave rounding from an exact multiple, so a half turn at 32 per quadrant is 64.
    let chords = (count * (1.0 - 8.0 * f64::EPSILON)).ceil();
    // A proper arc needs an interior vertex: a single chord can collapse a
    // closed parcel against its straight return edge. Infinity saturates on cast,
    // so an impossibly fine tolerance reaches the pre-allocation budget.
    (chords as usize).max(2)
}

const fn include(bounds: &mut [f64; 4], x: f64, y: f64) {
    bounds[0] = bounds[0].min(x);
    bounds[1] = bounds[1].min(y);
    bounds[2] = bounds[2].max(x);
    bounds[3] = bounds[3].max(y);
}

/// The arc sections of a circular string: consecutive `(p0, p1, p2)` control-point triples
/// sharing endpoints. Admission guarantees an odd count of at least three points.
pub(crate) fn arcs(coords: &CoordSeq) -> impl Iterator<Item = [(f64, f64); 3]> + '_ {
    coords
        .xs()
        .windows(3)
        .step_by(2)
        .zip(coords.ys().windows(3).step_by(2))
        .map(|(x, y)| {
            let ([x0, x1, x2], [y0, y1, y2]) = (
                <[f64; 3]>::try_from(x).expect("windows(3) yields three ordinates"),
                <[f64; 3]>::try_from(y).expect("windows(3) yields three ordinates"),
            );
            [(x0, y0), (x1, y1), (x2, y2)]
        })
}

/// Planar length of a circular string's arcs.
pub(crate) fn circular_string_length(coords: &CoordSeq) -> f64 {
    arcs(coords)
        .map(|[p0, p1, p2]| Arc::new(p0, p1, p2).length(p0, p1, p2))
        .sum()
}

/// XY extent of a circular string, including every arc's bulge past its control points.
pub(crate) fn circular_string_bounds(coords: &CoordSeq) -> Option<Bounds> {
    let mut extent = [
        f64::INFINITY,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::NEG_INFINITY,
    ];
    let mut any = false;
    for [p0, p1, p2] in arcs(coords) {
        Arc::new(p0, p1, p2).extend_bounds(p0, p1, p2, &mut extent);
        any = true;
    }
    let [minx, miny, maxx, maxy] = extent;
    any.then(|| Bounds::new_raw(minx, miny, maxx, maxy))
}

/// Planar length of a straight coordinate path.
pub(crate) fn path_length(coords: &CoordSeq) -> f64 {
    coords
        .xs()
        .windows(2)
        .zip(coords.ys().windows(2))
        .map(|(x, y)| match (x, y) {
            (&[x0, x1], &[y0, y1]) => (x1 - x0).hypot(y1 - y0),
            _ => 0.0,
        })
        .sum()
}

/// Doubled signed ring area. Chords use original-coordinate products; each arc
/// contributes its binary64 segment estimate. Neither the chord polygon nor
/// a finite ring magnitude is rounded before subtracting holes.
struct RingArea {
    twice_area: ExactSum,
    nonfinite: f64,
}

impl RingArea {
    const fn zero() -> Self {
        Self {
            twice_area: ExactSum::zero(),
            nonfinite: 0.0,
        }
    }

    fn edge(&mut self, a: (f64, f64), b: (f64, f64)) {
        self.twice_area.add_cross(a.0, a.1, b.0, b.1);
    }

    fn path(&mut self, coords: &CoordSeq) {
        for (x, y) in coords.xs().windows(2).zip(coords.ys().windows(2)) {
            if let (&[x0, x1], &[y0, y1]) = (x, y) {
                self.edge((x0, y0), (x1, y1));
            }
        }
    }

    fn arcs(&mut self, coords: &CoordSeq) {
        for [p0, p1, p2] in arcs(coords) {
            let arc = Arc::new(p0, p1, p2);
            if matches!(arc, Arc::Linear) {
                self.edge(p0, p1);
                self.edge(p1, p2);
            } else {
                self.edge(p0, p2);
                let segment = arc.segment_area();
                if segment.is_finite() {
                    self.twice_area.add_product(2.0, segment);
                } else {
                    self.nonfinite += segment;
                }
            }
        }
    }

    fn signed(&self) -> f64 {
        if self.nonfinite.is_finite() {
            self.twice_area.round_to_area()
        } else {
            self.nonfinite
        }
    }
}

/// A borrowed, homogeneous curve section. Compound curves contain only these
/// leaves; measurement and linearization therefore need neither recursive shape
/// dispatch nor a temporary vector of sections.
#[derive(Clone, Copy)]
enum CurveSection<'a> {
    Straight(&'a CoordSeq),
    Circular(&'a CoordSeq),
}

fn curve_sections(curve: &Shape) -> impl Iterator<Item = CurveSection<'_>> {
    let parts = if let Shape::Extended(ext) = curve
        && let ExtendedShape::CompoundCurve(sections) = ext.as_ref()
    {
        sections.as_slice()
    } else {
        std::slice::from_ref(curve)
    };
    parts.iter().filter_map(|part| match part {
        Shape::LineString(line) => Some(CurveSection::Straight(line.as_coords())),
        Shape::Extended(ext) if let ExtendedShape::CircularString(coords) = ext.as_ref() => {
            Some(CurveSection::Circular(coords))
        },
        Shape::Empty(..) => None,
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::Polygon(_)
        | Shape::MultiLineString(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Extended(_) => unreachable!("admitted curve section"),
    })
}

/// XY-closed straight sections of an admitted CurvePolygon ring, with no
/// discretization. The occupied-area partition ignores Z/M station jumps.
pub(in crate::geometry) fn straight_ring_columns(ring: &Shape) -> Result<CoordSeq> {
    if let Shape::LineString(line) = ring {
        return Ok(line.as_coords().clone());
    }
    linear_curve(
        ring,
        Linearization::DEFAULT,
        &mut ExpansionBudget::new("area", "ring coordinates"),
        false,
    )
}

/// Conservative support enclosure, not the estimated extrema reported by `bounds`.
/// A valid parcel is inside its shell; every circular section stays in its disk.
/// The L1 distance from the enclosed center to a stored site bounds the radius.
pub(in crate::geometry) fn surface_support_bounds(shape: &Shape) -> Result<Bounds> {
    use crate::geometry::XY;
    use crate::geometry::tessellation::exact::{Interval, circumcenter};
    let Shape::Extended(extended) = shape else {
        unreachable!("retained curved parcel")
    };
    let ExtendedShape::CurvePolygon(rings) = extended.as_ref() else {
        unreachable!("retained curved parcel")
    };
    let shell = rings
        .as_slice()
        .first()
        .expect("nonempty CurvePolygon has a shell");
    let mut bounds = None::<Bounds>;
    for section in curve_sections(shell) {
        let coords = match section {
            CurveSection::Straight(coords) | CurveSection::Circular(coords) => coords,
        };
        let Some(mut section_bounds) = Bounds::from_coords(coords) else {
            continue;
        };
        if matches!(section, CurveSection::Circular(_)) {
            for [a, b, c] in arcs(coords) {
                if a == b || b == c {
                    continue;
                }
                let [x, y] = if a == c {
                    [f64::midpoint(a.0, b.0), f64::midpoint(a.1, b.1)].map(|m| Interval {
                        lo: m.next_down(),
                        hi: m.next_up(),
                    })
                } else {
                    if stored_orientation_sum(a.0, a.1, b.0, b.1, c.0, c.1)
                        .ordering()
                        .is_eq()
                    {
                        continue;
                    }
                    circumcenter(XY::new(a.0, a.1), XY::new(b.0, b.1), XY::new(c.0, c.1))?.bounds()
                };
                let axis_distance = |center: Interval, site| {
                    let delta = center.sub(Interval::exact(site));
                    delta.lo.abs().max(delta.hi.abs())
                };
                let radius = (axis_distance(x, a.0) + axis_distance(y, a.1)).next_up();
                let extent = |center: Interval| {
                    center.add(Interval {
                        lo: -radius,
                        hi: radius,
                    })
                };
                let [x, y] = [x, y].map(extent);
                section_bounds.include_bounds(Bounds::new_raw(x.lo, y.lo, x.hi, y.hi));
            }
        }
        bounds
            .get_or_insert(section_bounds)
            .include_bounds(section_bounds);
    }
    Ok(bounds.expect("admitted nonempty shell has coordinates"))
}

/// Compose the stored shell and hole magnitudes before publishing area.
pub(crate) fn curve_polygon_area(rings: &[Shape]) -> f64 {
    let mut total = RingArea::zero();
    for (index, shape) in rings.iter().enumerate() {
        let ring = curve_ring_area(shape);
        let hole = index != 0;
        if ring.nonfinite.is_finite() {
            let negate = ring.twice_area.ordering().is_lt() ^ hole;
            total.twice_area.merge_signed(&ring.twice_area, negate);
        } else if hole {
            total.nonfinite -= ring.nonfinite.abs();
        } else {
            total.nonfinite += ring.nonfinite.abs();
        }
    }
    total.signed()
}

fn curve_ring_area(ring: &Shape) -> RingArea {
    let mut area = RingArea::zero();
    for section in curve_sections(ring) {
        match section {
            CurveSection::Straight(coords) => area.path(coords),
            CurveSection::Circular(coords) => area.arcs(coords),
        }
    }
    area
}

/// Whether a closed `CircularString` or `CompoundCurve` runs counterclockwise: the answer
/// its linearization gives. Open curves and every other kind are not rings.
pub(crate) fn closed_curve_is_ccw(curve: &Shape) -> bool {
    let Shape::Extended(extended) = curve else {
        return false;
    };
    matches!(
        extended.as_ref(),
        ExtendedShape::CircularString(_) | ExtendedShape::CompoundCurve(_)
    ) && curve_is_closed(curve)
        && {
            let area = curve_ring_area(curve);
            if area.nonfinite.is_finite() {
                area.twice_area.ordering().is_gt()
            } else {
                area.nonfinite > 0.0
            }
        }
}

/// First moments about a fixed origin. The weight is a length for curves, a signed area for
/// surfaces, or a count for points.
#[derive(Clone, Copy, Default)]
struct Moments {
    weight: f64,
    x: f64,
    y: f64,
}

impl Moments {
    fn add(&mut self, weight: f64, (x, y): (f64, f64)) {
        self.weight += weight;
        self.x = weight.mul_add(x, self.x);
        self.y = weight.mul_add(y, self.y);
    }

    const fn add_signed(&mut self, other: Self, sign: f64) {
        self.weight = sign.mul_add(other.weight, self.weight);
        self.x = sign.mul_add(other.x, self.x);
        self.y = sign.mul_add(other.y, self.y);
    }

    fn centroid(self, (ox, oy): (f64, f64)) -> Option<(f64, f64)> {
        (self.weight.is_normal()).then_some((ox + self.x / self.weight, oy + self.y / self.weight))
    }
}

/// Planar centroid of a curve or surface from closed-form binary64 moments: area-weighted
/// over surfaces, length-weighted over curves, and the mean of the stored points when both
/// vanish, the dimension cascade simple features follow. Polyhedral and TIN patches count
/// their XY projection.
pub(crate) fn centroid(shape: &Shape) -> Result<Shape> {
    let Some(bounds) = shape.bounds() else {
        return Ok(Shape::empty_point());
    };
    let origin = (bounds.minx(), bounds.miny());
    let mut area = Moments::default();
    surface_moments(shape, origin, &mut area);
    let centroid = area.centroid(origin).or_else(|| {
        let mut length = Moments::default();
        curve_moments(shape, origin, &mut length);
        length.centroid(origin)
    });
    let (x, y) = centroid
        .or_else(|| {
            let mut points = Moments::default();
            point_moments(shape, origin, &mut points);
            points.centroid(origin)
        })
        .unwrap_or(origin);
    Ok(Shape::Point(Point::new(x, y)?))
}

/// Signed area moments of every surface in `shape`: each exterior counts positive and each
/// hole negative, whatever their stored orientation.
fn surface_moments(shape: &Shape, origin: (f64, f64), total: &mut Moments) {
    let mut add_rings = |rings: &mut dyn Iterator<Item = Moments>| {
        for (index, ring) in rings.enumerate() {
            let exterior = index == 0;
            let sign = if (ring.weight >= 0.0) == exterior {
                1.0
            } else {
                -1.0
            };
            total.add_signed(ring, sign);
        }
    };
    match shape {
        Shape::Polygon(polygon) => {
            add_rings(&mut polygon.rings().map(|ring| path_ring_moments(ring, origin)));
        },
        Shape::MultiPolygon(polygons) => {
            for polygon in polygons.iter() {
                add_rings(&mut polygon.rings().map(|ring| path_ring_moments(ring, origin)));
            }
        },
        Shape::Extended(extended) => match extended.as_ref() {
            ExtendedShape::CurvePolygon(rings) => add_rings(
                &mut rings
                    .as_slice()
                    .iter()
                    .map(|ring| curve_ring_moments(ring, origin)),
            ),
            ExtendedShape::Triangle(coords) => {
                add_rings(&mut std::iter::once(path_ring_moments(coords, origin)));
            },
            ExtendedShape::MultiSurface(members)
            | ExtendedShape::PolyhedralSurface(members)
            | ExtendedShape::Tin(members) => {
                for member in members.as_slice() {
                    surface_moments(member, origin, total);
                }
            },
            ExtendedShape::CircularString(_)
            | ExtendedShape::CompoundCurve(_)
            | ExtendedShape::MultiCurve(_) => {},
        },
        Shape::GeometryCollection(collection) => {
            for member in collection {
                surface_moments(member, origin, total);
            }
        },
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Empty(..) => {},
    }
}

/// Signed area moments of a straight closed ring.
fn path_ring_moments<C: Coordinates + ?Sized>(ring: &C, origin: (f64, f64)) -> Moments {
    let mut moments = RingMoments::new(origin);
    moments.path(ring);
    moments.finish()
}

/// Signed area moments of a closed `LineString`, `CircularString` or `CompoundCurve` ring.
fn curve_ring_moments(ring: &Shape, origin: (f64, f64)) -> Moments {
    let mut moments = RingMoments::new(origin);
    for section in curve_sections(ring) {
        match section {
            CurveSection::Straight(coords) => moments.path(coords),
            CurveSection::Circular(coords) => moments.arcs(coords),
        }
    }
    moments.finish()
}

/// Shoelace moments of a ring's chords plus the circular segment between each arc and its
/// chord, relative to `origin`.
struct RingMoments {
    origin: (f64, f64),
    twice_area: f64,
    sixfold_x: f64,
    sixfold_y: f64,
    segments: Moments,
}

impl RingMoments {
    const fn new(origin: (f64, f64)) -> Self {
        Self {
            origin,
            twice_area: 0.0,
            sixfold_x: 0.0,
            sixfold_y: 0.0,
            segments: Moments {
                weight: 0.0,
                x: 0.0,
                y: 0.0,
            },
        }
    }

    fn edge(&mut self, a: (f64, f64), b: (f64, f64)) {
        let (ax, ay) = (a.0 - self.origin.0, a.1 - self.origin.1);
        let (bx, by) = (b.0 - self.origin.0, b.1 - self.origin.1);
        let cross = ax.mul_add(by, -(bx * ay));
        self.twice_area += cross;
        self.sixfold_x = (ax + bx).mul_add(cross, self.sixfold_x);
        self.sixfold_y = (ay + by).mul_add(cross, self.sixfold_y);
    }

    fn path<C: Coordinates + ?Sized>(&mut self, points: &C) {
        let mut previous = None;
        for point in points.iter_coords() {
            if let Some(start) = previous {
                self.edge(start, (point.x, point.y));
            }
            previous = Some((point.x, point.y));
        }
    }

    fn arcs(&mut self, coords: &CoordSeq) {
        for [p0, p1, p2] in arcs(coords) {
            let arc = Arc::new(p0, p1, p2);
            if matches!(arc, Arc::Circular { .. }) {
                self.edge(p0, p2);
                let area = arc.segment_area();
                if area != 0.0 {
                    self.segments
                        .add(area, arc.centroid_offset(p0, p2, self.origin, true));
                }
            } else {
                self.edge(p0, p1);
                self.edge(p1, p2);
            }
        }
    }

    fn finish(self) -> Moments {
        let mut moments = Moments {
            weight: self.twice_area / 2.0,
            x: self.sixfold_x / 6.0,
            y: self.sixfold_y / 6.0,
        };
        moments.add_signed(self.segments, 1.0);
        moments
    }
}

/// Accumulate a straight boundary without an indirect callback per vertex.
fn path_moments(points: &CoordSeq, origin: (f64, f64), total: &mut Moments) {
    for (x, y) in points.xs().windows(2).zip(points.ys().windows(2)) {
        if let (&[x0, x1], &[y0, y1]) = (x, y) {
            total.add(
                (x1 - x0).hypot(y1 - y0),
                (x0.midpoint(x1) - origin.0, y0.midpoint(y1) - origin.1),
            );
        }
    }
}

/// Length moments of every curve and surface boundary in `shape`.
fn curve_moments(shape: &Shape, origin: (f64, f64), total: &mut Moments) {
    let polygon_boundary = |polygon: &Polygon, total: &mut Moments| {
        for ring in polygon.rings() {
            path_moments(ring.coords(), origin, total);
        }
    };
    match shape {
        Shape::LineString(line) => path_moments(line.as_coords(), origin, total),
        Shape::MultiLineString(lines) => {
            for line in lines.iter() {
                path_moments(line.as_coords(), origin, total);
            }
        },
        Shape::Polygon(polygon) => polygon_boundary(polygon, total),
        Shape::MultiPolygon(polygons) => {
            for polygon in polygons.iter() {
                polygon_boundary(polygon, total);
            }
        },
        Shape::GeometryCollection(collection) => {
            for member in collection {
                curve_moments(member, origin, total);
            }
        },
        Shape::Extended(extended) => match extended.as_ref() {
            ExtendedShape::CircularString(coords) => {
                for [p0, p1, p2] in arcs(coords) {
                    match Arc::new(p0, p1, p2) {
                        Arc::Linear => {
                            for (a, b) in [(p0, p1), (p1, p2)] {
                                total.add(
                                    (b.0 - a.0).hypot(b.1 - a.1),
                                    (a.0.midpoint(b.0) - origin.0, a.1.midpoint(b.1) - origin.1),
                                );
                            }
                        },
                        arc @ Arc::Circular { .. } => {
                            total.add(
                                arc.length(p0, p1, p2),
                                arc.centroid_offset(p0, p2, origin, false),
                            );
                        },
                    }
                }
            },
            ExtendedShape::Triangle(coords) => path_moments(coords, origin, total),
            ExtendedShape::CompoundCurve(members)
            | ExtendedShape::CurvePolygon(members)
            | ExtendedShape::MultiCurve(members)
            | ExtendedShape::MultiSurface(members)
            | ExtendedShape::PolyhedralSurface(members)
            | ExtendedShape::Tin(members) => {
                for member in members.as_slice() {
                    curve_moments(member, origin, total);
                }
            },
        },
        Shape::Point(_) | Shape::MultiPoint(_) | Shape::Empty(..) => {},
    }
}

/// Count moments of every stored point in `shape`.
fn point_moments(shape: &Shape, origin: (f64, f64), total: &mut Moments) {
    match shape {
        Shape::Point(point) => total.add(1.0, (point.x - origin.0, point.y - origin.1)),
        Shape::MultiPoint(points) => {
            for point in points {
                total.add(1.0, (point.x - origin.0, point.y - origin.1));
            }
        },
        Shape::LineString(line) => add_points(line.as_coords(), origin, total),
        Shape::MultiLineString(lines) => {
            for line in lines.iter() {
                add_points(line.as_coords(), origin, total);
            }
        },
        Shape::Polygon(polygon) => {
            for ring in polygon.rings() {
                add_points(ring, origin, total);
            }
        },
        Shape::MultiPolygon(polygons) => {
            for polygon in polygons.iter() {
                for ring in polygon.rings() {
                    add_points(ring, origin, total);
                }
            }
        },
        Shape::GeometryCollection(collection) => {
            for member in collection {
                point_moments(member, origin, total);
            }
        },
        Shape::Extended(extended) => match extended.parts() {
            ExtendedParts::Coords(coords) => add_points(coords, origin, total),
            ExtendedParts::Members(members) => {
                for member in members {
                    point_moments(member, origin, total);
                }
            },
        },
        Shape::Empty(..) => {},
    }
}

fn add_points<C: Coordinates + ?Sized>(points: &C, origin: (f64, f64), total: &mut Moments) {
    for point in points.iter_coords() {
        total.add(1.0, (point.x - origin.0, point.y - origin.1));
    }
}

/// Whether a curve's first and last stored XY coincide: a `LineString`, `CircularString`,
/// or `CompoundCurve` section chain.
pub(crate) fn curve_is_closed(curve: &Shape) -> bool {
    curve_ends(curve).is_some_and(|(first, last)| first == last)
}

/// Whether a `CompoundCurve`'s first section starts where its last section ends.
pub(crate) fn sections_are_closed(sections: &[Shape]) -> bool {
    sections_ends(sections).is_some_and(|(first, last)| first == last)
}

/// First and last stored XY of a curve.
fn curve_ends(curve: &Shape) -> Option<((f64, f64), (f64, f64))> {
    match curve {
        Shape::LineString(line) => coords_ends(line.as_coords()),
        Shape::Extended(extended) => match extended.parts() {
            ExtendedParts::Coords(coords) => coords_ends(coords),
            ExtendedParts::Members(sections) => sections_ends(sections),
        },
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..) => None,
    }
}

/// Whether each `CompoundCurve` section starts at the stored XY where the previous one ends.
pub(crate) fn sections_are_contiguous(sections: &[Shape]) -> bool {
    sections.windows(2).all(|pair| match pair {
        [previous, next] => curve_ends(previous)
            .zip(curve_ends(next))
            .is_some_and(|(previous, next)| previous.1 == next.0),
        _ => true,
    })
}

fn sections_ends(sections: &[Shape]) -> Option<((f64, f64), (f64, f64))> {
    Some((
        curve_ends(sections.first()?)?.0,
        curve_ends(sections.last()?)?.1,
    ))
}

fn coords_ends(coords: &CoordSeq) -> Option<((f64, f64), (f64, f64))> {
    let (first, last) = (coords.first()?, coords.last()?);
    Some(((first.x, first.y), (last.x, last.y)))
}

/// Replace every curve and surface in `shape` with its simple-feature equivalent.
///
/// Arcs become equal-angle chords through both stored endpoints, and Z and M interpolate
/// along the sweep through the middle control point. `CompoundCurve` becomes a
/// `LineString`, `CurvePolygon` and `Triangle` a `Polygon`, `MultiCurve` a
/// `MultiLineString`, and `MultiSurface`, `PolyhedralSurface` and `TIN` a `MultiPolygon`;
/// the straight surface kinds convert without loss. Simple features return unchanged.
/// Every generated vertex is charged to `budget`.
pub(crate) fn linearize(
    shape: &Shape,
    policy: Linearization,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    match shape {
        Shape::Extended(extended) => linearize_extended(shape, extended, policy, budget),
        Shape::Empty(kind, axes) => Ok(Shape::typed_empty(linear_kind(*kind), *axes)),
        Shape::GeometryCollection(collection) if shape.extended_kind().is_some() => {
            Shape::geometry_collection(
                collection
                    .iter()
                    .map(|member| linearize(member, policy, budget))
                    .collect::<Result<Vec<_>>>()?,
            )
        },
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_) => Ok(shape.clone()),
    }
}

/// The simple-feature kind a curve or surface kind linearizes to.
const fn linear_kind(kind: GeometryKind) -> GeometryKind {
    match kind {
        GeometryKind::CircularString | GeometryKind::CompoundCurve => GeometryKind::LineString,
        GeometryKind::CurvePolygon | GeometryKind::Triangle => GeometryKind::Polygon,
        GeometryKind::MultiCurve => GeometryKind::MultiLineString,
        GeometryKind::MultiSurface | GeometryKind::PolyhedralSurface | GeometryKind::Tin => {
            GeometryKind::MultiPolygon
        },
        GeometryKind::Point
        | GeometryKind::MultiPoint
        | GeometryKind::LineString
        | GeometryKind::MultiLineString
        | GeometryKind::Polygon
        | GeometryKind::MultiPolygon
        | GeometryKind::GeometryCollection => kind,
    }
}

fn linearize_extended(
    shape: &Shape,
    extended: &ExtendedShape,
    policy: Linearization,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let axes = extended.axes();
    match extended {
        ExtendedShape::CircularString(_) | ExtendedShape::CompoundCurve(_) => {
            let coords = linear_curve(shape, policy, budget, false)?;
            if coords.is_empty() {
                Ok(Shape::typed_empty(GeometryKind::LineString, axes))
            } else {
                Ok(Shape::LineString(LineSeq::try_new(coords)?))
            }
        },
        ExtendedShape::Triangle(coords) => Ok(Shape::Polygon(Polygon::new(
            Ring::try_from_closed(coords.clone())?,
            Vec::new(),
        ))),
        ExtendedShape::CurvePolygon(rings) => Ok(Shape::Polygon(curve_polygon(
            rings.as_slice(),
            policy,
            budget,
        )?)),
        ExtendedShape::MultiCurve(members) => {
            let lines = members
                .as_slice()
                .iter()
                .map(|member| {
                    Ok(match linearize(member, policy, budget)? {
                        Shape::LineString(line) => MultiMember::Value(line),
                        Shape::Empty(..) => MultiMember::Empty,
                        Shape::Point(_)
                        | Shape::MultiPoint(_)
                        | Shape::MultiLineString(_)
                        | Shape::Polygon(_)
                        | Shape::MultiPolygon(_)
                        | Shape::GeometryCollection(_)
                        | Shape::Extended(_) => {
                            unreachable!("MultiCurve members linearize to line strings")
                        },
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Shape::MultiLineString(MultiLineString::try_new(
                axes, lines,
            )?))
        },
        ExtendedShape::MultiSurface(members)
        | ExtendedShape::PolyhedralSurface(members)
        | ExtendedShape::Tin(members) => {
            let polygons = members
                .as_slice()
                .iter()
                .map(|member| {
                    Ok(match linearize(member, policy, budget)? {
                        Shape::Polygon(polygon) => MultiMember::Value(polygon),
                        Shape::Empty(..) => MultiMember::Empty,
                        Shape::Point(_)
                        | Shape::MultiPoint(_)
                        | Shape::LineString(_)
                        | Shape::MultiLineString(_)
                        | Shape::MultiPolygon(_)
                        | Shape::GeometryCollection(_)
                        | Shape::Extended(_) => {
                            unreachable!("surface members linearize to polygons")
                        },
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Shape::MultiPolygon(MultiPolygon::try_new(axes, polygons)?))
        },
    }
}

fn curve_polygon(
    rings: &[Shape],
    policy: Linearization,
    budget: &mut ExpansionBudget,
) -> Result<Polygon> {
    let mut rings = rings
        .iter()
        .map(|ring| Ring::try_from_closed(linear_curve(ring, policy, budget, true)?));
    let shell = rings
        .next()
        .ok_or_else(|| GeometryErrorKind::message("CurvePolygon has no exterior ring"))??;
    Ok(Polygon::new(shell, rings.collect::<Result<Vec<_>>>()?))
}

/// Publish columns directly. A shared XY with a different elevation or measure is
/// two stations, not a duplicate. Keep both; straight sections copy whole columns.
/// A SQL/MM ring can close only in XY. Keep its final station, then close the
/// simple-feature ring in every active ordinate before sealing the columns.
fn linear_curve(
    curve: &Shape,
    policy: Linearization,
    budget: &mut ExpansionBudget,
    close_ring: bool,
) -> Result<CoordSeq> {
    let mut out = CoordSeqBuilder::with_capacity(curve.axes(), 0);
    let mut first = None;
    let mut previous = None;
    for section in curve_sections(curve) {
        let coords = match section {
            CurveSection::Straight(c) | CurveSection::Circular(c) => c,
        };
        let start = coords.first();
        if close_ring && first.is_none() {
            first = start;
        }
        let skip = previous
            .zip(start)
            .is_some_and(|(a, b)| crate::geometry::same_active_position(a, b));
        match section {
            CurveSection::Straight(coords) => {
                budget.add_input_baseline(coords.len())?;
                out.extend_window(coords, usize::from(skip)..coords.len());
            },
            CurveSection::Circular(coords) => push_arcs(coords, skip, policy, budget, &mut out)?,
        }
        previous = coords.last();
    }
    // Both section emitters preserve their stored endpoints, except for
    // a duplicate start at an interior seam.
    if let Some((first, last)) = first.zip(previous)
        && !crate::geometry::same_active_position(first, last)
    {
        out.push(first);
    }
    out.finish()
}

fn push_arcs(
    coords: &CoordSeq,
    skip_first: bool,
    policy: Linearization,
    budget: &mut ExpansionBudget,
    out: &mut CoordSeqBuilder,
) -> Result<()> {
    for start in (0..coords.len().saturating_sub(2)).step_by(2) {
        // The range stops two points before the end, so both successors exist.
        let (p0, p1, p2) = (
            coords.point_at(start),
            coords.point_at(start.wrapping_add(1)),
            coords.point_at(start.wrapping_add(2)),
        );
        let arc = Arc::new((p0.x, p0.y), (p1.x, p1.y), (p2.x, p2.y));
        let chords = arc.chord_count(policy);
        // The stored endpoints are input; only the interior chord vertices are generated.
        budget.add_input_baseline(2)?;
        budget.add(chords.saturating_sub(1))?;
        let include_first = start == 0 && !skip_first;
        out.reserve(chords.saturating_add(usize::from(include_first)));
        if include_first {
            out.push(p0);
        }
        let mid = arc.mid_fraction();
        arc.interior_points((p1.x, p1.y), chords, &mut |x, y, fraction| {
            let (from, to, t) = if fraction <= mid {
                (p0, p1, if mid > 0.0 { fraction / mid } else { 1.0 })
            } else {
                (p1, p2, (fraction - mid) / (1.0 - mid))
            };
            out.push_xyzm(
                x,
                y,
                crate::geometry::interpolate_optional_ordinate(from.z(), to.z(), t),
                crate::geometry::interpolate_optional_ordinate(from.m(), to.m(), t),
            );
        });
        out.push(p2);
    }
    Ok(())
}

/// `(θ − sin θ)/θ³` for `|θ| ≤ 1`, including the limiting value 1/6 at zero.
fn normalized_excess(theta: f64) -> f64 {
    let theta2 = theta * theta;
    (1.0 - theta2 / 20.0 * excess_tail(theta2)) / 6.0
}

/// Tail after the leading term of the Maclaurin series for `θ − sin θ`,
/// divided by `−θ⁵/5!`. The series is truncated after `θ¹⁹/19!`.
fn excess_tail(theta2: f64) -> f64 {
    let mut tail = 1.0;
    for denominator in [342.0, 272.0, 210.0, 156.0, 110.0, 72.0, 42.0] {
        tail = 1.0 - theta2 / denominator * tail;
    }
    tail
}
