//! Tangent-plane cap and join boundaries before selected-surface direct travel.
//!
//! Vectors use offset widths in physical east/north axes. The source's retained
//! one-sided tangents fix their orientation; target-model chords do not.

use super::super::metric_disk::DiskRadius;
use super::clip::ClipLine;
use crate::error::Result;
use crate::geometry::{
    BufferCapStyle, BufferJoinStyle, Point, interpolate_f64, same_topological_coordinate,
};

/// One local boundary curve in offset-width coordinates.
#[derive(Clone, Copy)]
pub(super) enum LocalCurve {
    /// A carried straight segment, not a shortest connector on the surface.
    Segment { start: Point, end: Point },
    /// A unit round sector with retained endpoint vectors.
    Arc {
        start: Point,
        end: Point,
        sweep: f64,
    },
}

impl LocalCurve {
    /// Greatest direct-travel length on this segment or constant-radius sector.
    pub(super) fn maximum_travel(self, radius: DiskRadius) -> Result<DiskRadius> {
        let ends = match self {
            Self::Segment { start, end } | Self::Arc { start, end, .. } => [start, end],
        };
        let mut maximum = DiskRadius::from_parts(0.0, 0)?;
        for point in ends {
            let scale = point.x.abs().max(point.y.abs());
            if scale > 0.0 {
                let length = radius
                    .product(scale)?
                    .product((point.x / scale).hypot(point.y / scale))?;
                if maximum.compare(length).is_lt() {
                    maximum = length;
                }
            }
        }
        Ok(maximum)
    }

    /// Evaluate the local vector before its length is scaled for direct travel.
    pub(super) fn vector(self, parameter: f64) -> Point {
        let (start, end) = match self {
            Self::Segment { start, end } | Self::Arc { start, end, .. } => (start, end),
        };
        if parameter.to_bits() == 0.0_f64.to_bits() {
            return start;
        }
        if parameter.to_bits() == 1.0_f64.to_bits() {
            return end;
        }
        match self {
            Self::Segment { .. } => Point::new_raw_xy(
                interpolate_f64(start.x, end.x, parameter),
                interpolate_f64(start.y, end.y, parameter),
            ),
            Self::Arc { sweep, .. } => {
                let (sine, cosine) =
                    crate::crs::sincos_degrees(sweep.to_degrees() * parameter, 0.0);
                Point::new_raw_xy(
                    start.x * cosine - start.y * sine,
                    start.x * sine + start.y * cosine,
                )
            },
        }
    }

    /// Whether the complete local segment or short arc points away from a pole.
    ///
    /// The sign is that of the center's geodetic latitude. An arc no longer
    /// than a half turn whose endpoints lie in one closed half plane cannot
    /// enter and leave the other; antipodal boundary endpoints use its midpoint.
    pub(super) fn points_away_from_pole(self, latitude_sign: f64) -> bool {
        if same_topological_coordinate(latitude_sign, 0.0) {
            return false;
        }
        let (start, end) = match self {
            Self::Segment { start, end } | Self::Arc { start, end, .. } => (start, end),
        };
        let start = start.y * latitude_sign;
        let end = end.y * latitude_sign;
        if start > 0.0 || end > 0.0 {
            return false;
        }
        match self {
            Self::Segment { .. } => true,
            Self::Arc { sweep, .. } => {
                sweep.abs() <= std::f64::consts::PI
                    && (!(same_topological_coordinate(start, 0.0)
                        && same_topological_coordinate(end, 0.0))
                        || self.vector(0.5).y * latitude_sign <= 0.0)
            },
        }
    }

    /// Interior stations where a local curve crosses a north/south heading.
    ///
    /// Between these stations the initial east component has one sign, so a
    /// local polar Chart image retains one directed longitude half-plane.
    pub(super) fn chart_meridian_stations(self) -> Vec<f64> {
        let (start, end) = match self {
            Self::Arc { start, end, sweep } => {
                if sweep.abs() > std::f64::consts::PI {
                    return Vec::new();
                }
                (start, end)
            },
            Self::Segment { start, end } => (start, end),
        };
        if same_topological_coordinate(start.x, 0.0)
            || same_topological_coordinate(end.x, 0.0)
            || start.x.is_sign_positive() == end.x.is_sign_positive()
        {
            return Vec::new();
        }
        let [mut lower, mut upper] = [0.0_f64, 1.0_f64];
        loop {
            let middle = lower.midpoint(upper);
            if middle <= lower || middle >= upper {
                break;
            }
            let east = self.vector(middle).x;
            if same_topological_coordinate(east, 0.0) {
                return vec![middle];
            }
            if east.is_sign_positive() == start.x.is_sign_positive() {
                lower = middle;
            } else {
                upper = middle;
            }
        }
        let mut stations = Vec::with_capacity(2);
        if lower > 0.0 {
            stations.push(lower);
        }
        if upper < 1.0 {
            stations.push(upper);
        }
        stations
    }

    /// Retain half-circle area and the original source on a normal diameter.
    pub(super) fn base_intervals(self) -> &'static [[f64; 2]] {
        let middle = match self {
            Self::Arc { sweep, .. } => {
                same_topological_coordinate(sweep.abs(), std::f64::consts::PI)
            },
            Self::Segment { start, end } => {
                start.x.abs().max(start.y.abs()) > 0.0
                    && same_topological_coordinate(start.x, -end.x)
                    && same_topological_coordinate(start.y, -end.y)
            },
        };
        if middle {
            &[[0.0, 0.5], [0.5, 1.0]]
        } else {
            &[[0.0, 1.0]]
        }
    }
}

/// Counterclockwise outer cap from the outward tangent's right to left normal.
///
/// `outward` is a unit physical east/north tangent pointing away from the source
/// endpoint. The caller closes this patch with the same normal cross section
/// used by its source strip, in reverse. Flat caps add no outside patch.
pub(super) fn cap_boundary(outward: [f64; 2], style: BufferCapStyle) -> Option<Vec<LocalCurve>> {
    let [east, north] = outward;
    let right = Point::new_raw_xy(north, -east);
    let left = Point::new_raw_xy(-north, east);
    match style {
        BufferCapStyle::Flat => None,
        BufferCapStyle::Round => Some(vec![LocalCurve::Arc {
            start: right,
            end: left,
            sweep: std::f64::consts::PI,
        }]),
        BufferCapStyle::Square => {
            let outer_right = Point::new_raw_xy(right.x + east, right.y + north);
            let outer_left = Point::new_raw_xy(left.x + east, left.y + north);
            Some(vec![
                LocalCurve::Segment {
                    start: right,
                    end: outer_right,
                },
                LocalCurve::Segment {
                    start: outer_right,
                    end: outer_left,
                },
                LocalCurve::Segment {
                    start: outer_left,
                    end: left,
                },
            ])
        },
    }
}

/// Outside join in counterclockwise order between right-hand source normals.
///
/// The composing owner supplies a left turn (or reversal), reversing the source
/// at a right turn. An inward miter clip consumes its incident source strips and
/// its corner triangle before union; an independent positive patch is insufficient.
pub(super) enum JoinBoundary {
    /// Its complete local image contributes directly to the occupied union.
    Positive(Vec<LocalCurve>),
    /// `normal·v <= miter_limit` retains the local corner and incident strips.
    Consumed {
        boundary: Vec<LocalCurve>,
        line: ClipLine,
    },
}

/// Prepare a positive outside footprint and any required incident-strip cut.
pub(super) fn join_boundary(
    incoming: [f64; 2],
    outgoing: [f64; 2],
    style: BufferJoinStyle,
    miter_limit: f64,
) -> Result<JoinBoundary> {
    let first = Point::new_raw_xy(incoming[1], -incoming[0]);
    let last = Point::new_raw_xy(outgoing[1], -outgoing[0]);
    let segment = |start, end| LocalCurve::Segment { start, end };
    Ok(JoinBoundary::Positive(match style {
        BufferJoinStyle::Round => {
            let sweep = 2.0
                * (last.x - first.x)
                    .hypot(last.y - first.y)
                    .atan2((last.x + first.x).hypot(last.y + first.y));
            vec![LocalCurve::Arc {
                start: first,
                end: last,
                sweep,
            }]
        },
        BufferJoinStyle::Bevel => vec![segment(first, last)],
        BufferJoinStyle::Miter => {
            let sum = Point::new_raw_xy(first.x + last.x, first.y + last.y);
            let scale = sum.x.abs().max(sum.y.abs());
            if scale == 0.0 {
                return Ok(JoinBoundary::Positive(vec![segment(first, last)]));
            }
            let length = (sum.x / scale).hypot(sum.y / scale);
            let bisector = [sum.x / scale / length, sum.y / scale / length];
            let dot = |point: Point| bisector[0] * point.x + bisector[1] * point.y;
            // These are cosines between admitted unit directions. Keep rounded
            // dot products in their geometric domain at collinearity/reversal.
            let first_projection = dot(first).clamp(0.0, 1.0);
            let last_projection = dot(last).clamp(0.0, 1.0);
            let half_cosine = first_projection.min(last_projection);
            if half_cosine > 0.0 && miter_limit * half_cosine >= 1.0 {
                let tip = Point::new_raw_xy(bisector[0] / half_cosine, bisector[1] / half_cosine);
                vec![segment(first, tip), segment(tip, last)]
            } else {
                let line = ClipLine::new(incoming, outgoing)?;
                if line.consumes(miter_limit) {
                    return Ok(JoinBoundary::Consumed {
                        boundary: vec![segment(first, last)],
                        line,
                    });
                }
                // Intersect the finite clipping plane directly. An unclipped
                // spike can overflow near reversal while its flat cut is small.
                let advance = (miter_limit - first_projection)
                    / (bisector[0] * incoming[0] + bisector[1] * incoming[1]);
                let departure = (miter_limit - last_projection)
                    / (bisector[0] * outgoing[0] + bisector[1] * outgoing[1]);
                let entry = Point::new_raw_xy(
                    first.x + advance * incoming[0],
                    first.y + advance * incoming[1],
                );
                let exit = Point::new_raw_xy(
                    last.x + departure * outgoing[0],
                    last.y + departure * outgoing[1],
                );
                vec![
                    segment(first, entry),
                    segment(entry, exit),
                    segment(exit, last),
                ]
            }
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn half_round_caps_keep_the_outward_midpoint_and_original_normals() {
        for (outward, expected) in [
            ([1.0, 0.0], [(0.0, -1.0), (1.0, 0.0), (0.0, 1.0)]),
            ([-1.0, 0.0], [(0.0, 1.0), (-1.0, 0.0), (0.0, -1.0)]),
        ] {
            let curves = cap_boundary(outward, BufferCapStyle::Round).unwrap();
            assert_eq!(curves.len(), 1);
            for (parameter, expected) in [0.0, 0.5, 1.0].into_iter().zip(expected) {
                let point = curves[0].vector(parameter);
                assert_eq!((point.x, point.y), expected);
            }
            assert_eq!(curves[0].base_intervals(), &[[0.0, 0.5], [0.5, 1.0]]);
        }
    }

    #[test]
    fn local_half_circle_distinguishes_the_pole_facing_side() {
        let south = LocalCurve::Arc {
            start: Point::new_raw_xy(-1.0, 0.0),
            end: Point::new_raw_xy(1.0, 0.0),
            sweep: std::f64::consts::PI,
        };
        let north = LocalCurve::Arc {
            start: Point::new_raw_xy(1.0, 0.0),
            end: Point::new_raw_xy(-1.0, 0.0),
            sweep: std::f64::consts::PI,
        };
        assert!(south.points_away_from_pole(1.0));
        assert!(!north.points_away_from_pole(1.0));
        assert!(north.points_away_from_pole(-1.0));
        assert!(!south.points_away_from_pole(-1.0));
    }

    #[test]
    fn polar_round_sector_retains_the_source_meridian_crossing() {
        let north = LocalCurve::Arc {
            start: Point::new_raw_xy(1.0, 0.0),
            end: Point::new_raw_xy(-1.0, 0.0),
            sweep: std::f64::consts::PI,
        };
        let stations = north.chart_meridian_stations();
        assert_eq!(stations, [0.5]);
        assert!(same_topological_coordinate(
            north.vector(stations[0]).x,
            0.0
        ));
        let tilted = LocalCurve::Arc {
            start: Point::new_raw_xy(1.0, 0.0),
            end: Point::new_raw_xy(
                -std::f64::consts::FRAC_1_SQRT_2,
                std::f64::consts::FRAC_1_SQRT_2,
            ),
            sweep: 3.0 * std::f64::consts::FRAC_PI_4,
        };
        let stations = tilted.chart_meridian_stations();
        assert!(!stations.is_empty());
        assert!(
            stations
                .iter()
                .all(|parameter| (parameter - 2.0 / 3.0).abs() < 1e-14)
        );
        assert!(tilted.vector(0.6).x > 0.0);
        assert!(tilted.vector(0.8).x < 0.0);
        let segment = LocalCurve::Segment {
            start: Point::new_raw_xy(-1.0, 1.0),
            end: Point::new_raw_xy(1.0, 1.0),
        };
        assert_eq!(segment.chart_meridian_stations(), [0.5]);
    }

    #[test]
    fn square_cap_keeps_its_carried_rectangle_and_flat_caps_add_no_patch() {
        let curves = cap_boundary([1.0, 0.0], BufferCapStyle::Square).unwrap();
        let expected = [[(0.0, -1.0), (1.0, -1.0)], [(1.0, -1.0), (1.0, 1.0)], [
            (1.0, 1.0),
            (0.0, 1.0),
        ]];
        for (curve, endpoints) in curves.into_iter().zip(expected) {
            for (parameter, expected) in [0.0, 1.0].into_iter().zip(endpoints) {
                let point = curve.vector(parameter);
                assert_eq!((point.x, point.y), expected);
            }
        }
        assert!(cap_boundary([1.0, 0.0], BufferCapStyle::Flat).is_none());
    }

    #[test]
    fn miter_plans_distinguish_outside_extension_from_incident_consumption() {
        let JoinBoundary::Positive(curves) =
            join_boundary([1.0, 0.0], [0.0, 1.0], BufferJoinStyle::Miter, 1.0).unwrap()
        else {
            panic!("the unit limit only clips an outside extension")
        };
        assert_eq!(curves.len(), 3);
        let entry = curves[0].vector(1.0);
        let exit = curves[2].vector(0.0);
        assert_eq!(entry.y, -1.0);
        assert_eq!(exit.x, 1.0);
        let bound = 8.0 * f64::EPSILON;
        assert!((entry.x - (std::f64::consts::SQRT_2 - 1.0)).abs() < bound);
        assert!((exit.y - (1.0 - std::f64::consts::SQRT_2)).abs() < bound);
        let JoinBoundary::Consumed { boundary, line } =
            join_boundary([1.0, 0.0], [0.0, 1.0], BufferJoinStyle::Miter, 0.1).unwrap()
        else {
            panic!("the small limit consumes both incident strips")
        };
        assert_eq!(boundary.len(), 1);
        assert!(line.consumes(0.1));
        assert_eq!(
            (boundary[0].vector(0.0).x, boundary[0].vector(0.0).y),
            (0.0, -1.0)
        );
        assert_eq!(
            (boundary[0].vector(1.0).x, boundary[0].vector(1.0).y),
            (1.0, 0.0)
        );
    }

    #[test]
    fn finite_miter_clip_does_not_require_a_representable_unclipped_spike() {
        let JoinBoundary::Positive(curves) = join_boundary(
            [1.0, 0.0],
            [-1.0, f64::from_bits(1)],
            BufferJoinStyle::Miter,
            5.0,
        )
        .unwrap() else {
            panic!("a near-reversal clip extends the two incident strips")
        };
        let entry = curves[0].vector(1.0);
        let exit = curves[2].vector(0.0);
        assert_eq!((entry.x, entry.y), (5.0, -1.0));
        assert_eq!((exit.x, exit.y), (5.0, 1.0));
    }
}
