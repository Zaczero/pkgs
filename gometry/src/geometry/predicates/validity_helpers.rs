//! Planar validity helpers and source-continuum minimum-clearance selection.

#[cfg(test)]
use ahash::HashMapExt as _;

#[cfg(test)]
use crate::geometry::HashMap;
#[cfg(test)]
use crate::geometry::PointKey;
use crate::geometry::predicates::{LineworkChains, indexed_segments_are_simple, validate_line};
use crate::geometry::{
    ClearanceFacetBvh, ClearancePointQuery, Component, CoordSeq, Coordinates, FacetBvh, Ordering,
    Point, PointSetIndex, Polygon, PreparedLinework, SEGMENT_INDEX_MIN_PAIRS, Segment, Shape,
    ShapeCountQuery, SquaredDistanceKey, XY, point_distance, point_distance_squared,
    point_in_ccw_triangle, point_pair_distance_key, point_segment_distance,
    point_segment_exact_distance_key, ring_winding, same_point,
};

/// Iteratively remove segments with a degree-1 endpoint (dangles) from the
/// reference linework used by the validity tests.
#[cfg(test)]
pub(crate) fn prune_dangles(segments: &mut Vec<Segment>) {
    if segments.is_empty() {
        return;
    }

    let count = segments.len();
    let map_capacity = count.saturating_mul(2);
    let mut degree: HashMap<PointKey, usize> = HashMap::with_capacity(map_capacity);
    let mut adjacency: HashMap<PointKey, Vec<usize>> = HashMap::with_capacity(map_capacity);
    for (index, segment) in segments.iter().enumerate() {
        let start = PointKey::new(segment.start);
        let end = PointKey::new(segment.end);
        let start_degree = degree.entry(start).or_insert(0);
        *start_degree = start_degree.saturating_add(1);
        let end_degree = degree.entry(end).or_insert(0);
        *end_degree = end_degree.saturating_add(1);
        adjacency.entry(start).or_default().push(index);
        adjacency.entry(end).or_default().push(index);
    }

    let mut removed = vec![false; count];
    let mut worklist: Vec<PointKey> = degree
        .iter()
        .filter_map(|(key, &value)| (value == 1).then_some(*key))
        .collect();
    worklist.sort_unstable();

    while let Some(vertex) = worklist.pop() {
        if degree.get(&vertex).copied().unwrap_or(0) != 1 {
            continue;
        }
        let Some(incident) = adjacency.get(&vertex) else {
            continue;
        };
        for &index in incident {
            if removed[index] {
                continue;
            }
            removed[index] = true;
            let segment = &segments[index];
            for endpoint in [PointKey::new(segment.start), PointKey::new(segment.end)] {
                if let Some(value) = degree.get_mut(&endpoint) {
                    *value = value
                        .checked_sub(1)
                        .expect("each live segment contributes to endpoint degree");
                    if *value == 1 {
                        worklist.push(endpoint);
                    }
                }
            }
        }
    }

    let mut index = 0;
    segments.retain(|_| {
        let keep = !removed[index];
        index = index.wrapping_add(1);
        keep
    });
}

/// A point strictly inside a simple counter-clockwise closed ring.
///
/// Takes the lowest-then-leftmost vertex (necessarily convex), and probes the
/// centroid of its corner triangle; when other boundary vertices intrude into
/// that triangle, the midpoint towards the intruder closest to the corner is
/// interior instead (the classical interior-point construction).
#[expect(
    clippy::indexing_slicing,
    reason = "the admitted face is a closed ring and the selected corner and cyclic neighbors come from its open slice"
)]
pub(in crate::geometry) fn face_interior_point(face: &[XY]) -> XY {
    let (_, open) = face
        .split_last()
        .expect("closed face has a final coordinate");
    let corner = open
        .iter()
        .enumerate()
        .min_by(|(_, left), (_, right)| {
            (left.y, left.x)
                .partial_cmp(&(right.y, right.x))
                .unwrap_or(Ordering::Equal)
        })
        .map_or(0, |(index, _)| index);
    let vertex = open[corner];
    let previous_index = if corner == 0 {
        open.len().wrapping_sub(1)
    } else {
        corner.wrapping_sub(1)
    };
    let next_index = if corner.wrapping_add(1) == open.len() {
        0
    } else {
        corner.wrapping_add(1)
    };
    let previous = open[previous_index];
    let next = open[next_index];

    let intruder = open
        .iter()
        .copied()
        .filter(|point| {
            !same_point(*point, previous)
                && !same_point(*point, vertex)
                && !same_point(*point, next)
                && point_in_ccw_triangle(*point, previous, vertex, next)
        })
        .min_by(|left, right| {
            point_distance_squared(*left, vertex)
                .partial_cmp(&point_distance_squared(*right, vertex))
                .unwrap_or(Ordering::Equal)
        });
    // Midpoints of finite coordinates are finite (`f64::midpoint` cannot
    // overflow), so construction cannot fail. The no-intruder probe is the
    // midpoint of the corner and the opposite edge's midpoint — strictly
    // inside the corner triangle, like the classical centroid.
    let (x, y) = intruder.map_or_else(
        || {
            (
                f64::midpoint(f64::midpoint(previous.x, next.x), vertex.x),
                f64::midpoint(f64::midpoint(previous.y, next.y), vertex.y),
            )
        },
        |intruder| {
            (
                f64::midpoint(vertex.x, intruder.x),
                f64::midpoint(vertex.y, intruder.y),
            )
        },
    );
    XY::new(x, y)
}

/// Governing source geometry for the Cartesian nonareal clearance distance.
///
/// This retains no rounded projection or field-emission plan. The independent
/// feature-clearance owner supplies public witness lines and their ordinates.
#[derive(Clone, Debug)]
pub(crate) enum MinimumClearanceWitness {
    /// Two distinct original vertices determine the distance.
    PointPair([Point; 2]),
    /// An original vertex and segment determine the distance before emission.
    PointSegment { point: Point, segment: Segment },
}

impl MinimumClearanceWitness {
    pub(crate) fn planar_distance_scaled(&self, scale: f64) -> crate::error::Result<f64> {
        match *self {
            Self::PointPair([left, right]) => {
                let distance = point_distance(left, right);
                if (distance.is_infinite() && scale < 1.0)
                    || (distance.is_finite() && !distance.is_normal() && scale > 1.0)
                {
                    point_pair_distance_key(left.xy(), right.xy()).scaled_distance(scale)
                } else {
                    Ok(distance * scale)
                }
            },
            Self::PointSegment { point, segment } => {
                let distance = point_segment_distance(point, segment)?;
                if (distance.is_infinite() && scale < 1.0)
                    || (distance.is_finite() && !distance.is_normal() && scale > 1.0)
                {
                    point_segment_exact_distance_key(point.xy(), segment).scaled_distance(scale)
                } else {
                    Ok(distance * scale)
                }
            },
        }
    }
}

#[derive(Clone, Copy)]
struct MinimumClearanceCandidate {
    source: ClearanceSource,
    distance_key: SquaredDistanceKey,
}

#[derive(Clone, Copy)]
enum ClearanceSource {
    PointPair { first: usize, second: usize },
    PointSegment { point: usize, segment: usize },
}

pub(crate) fn minimum_clearance_witness(
    shape: &Shape,
) -> crate::error::Result<Option<MinimumClearanceWitness>> {
    let points = shape.points_vec()?;
    if points.len() < 2 {
        return Ok(None);
    }
    let segments = indexed_segments(shape)?;
    let keep = |point: Point, _: usize, segment: Segment| {
        !same_point(point, segment.start) && !same_point(point, segment.end)
    };
    let Some(candidate) = minimum_clearance_candidates(shape, &points, &segments, &keep)? else {
        return Ok(None);
    };
    Ok(Some(finish_clearance_candidate(
        &candidate, &points, &segments,
    )))
}

fn minimum_clearance_candidates(
    shape: &Shape,
    points: &[Point],
    segments: &[Segment],
    keep: &impl Fn(Point, usize, Segment) -> bool,
) -> crate::error::Result<Option<MinimumClearanceCandidate>> {
    let witness = if points
        .len()
        .saturating_mul(points.len().max(segments.len()))
        >= SEGMENT_INDEX_MIN_PAIRS
    {
        minimum_clearance_witness_indexed(shape, points, segments, keep)?
    } else {
        minimum_clearance_witness_brute(points, segments, keep)?
    };
    Ok(witness)
}

/// Indexed nearest-query path (large multipoints / dense linework).
fn minimum_clearance_witness_indexed(
    shape: &Shape,
    points: &[Point],
    segments: &[Segment],
    keep: &impl Fn(Point, usize, Segment) -> bool,
) -> crate::error::Result<Option<MinimumClearanceCandidate>> {
    let mut best: Option<MinimumClearanceCandidate> = None;
    {
        let vertex_index = PointSetIndex::build_clearance_with_ordinals(points);
        let mut vertex_query: ClearancePointQuery<'_> = vertex_index.clearance_query();
        for (point_index, point) in points.iter().enumerate() {
            let incumbent = best.as_ref().map(|candidate| &candidate.distance_key);
            if let Some((other, distance_key)) =
                vertex_query.nearest_clearance_neighbor(*point, incumbent)?
            {
                let (first, second) = if point_index < other {
                    (point_index, other)
                } else {
                    (other, point_index)
                };
                consider_clearance_candidate(&mut best, &MinimumClearanceCandidate {
                    source: ClearanceSource::PointPair { first, second },
                    distance_key,
                })?;
            }
        }
    }
    if segments.is_empty() {
        return Ok(best);
    }
    let linework = PreparedLinework::build_all(shape)?;
    let bvh: Option<ClearanceFacetBvh> = FacetBvh::build_for_clearance(&linework)?;
    if bvh.is_none() {
        return Err(crate::error::ResourceError::SizeOverflow.into());
    }
    let mut stack = Vec::new();
    for (point_index, point) in points.iter().enumerate() {
        let incumbent = best.as_ref().map(|candidate| &candidate.distance_key);
        if let Some(bvh) = &bvh
            && let Some((segment, distance_key)) = bvh
                .nearest_clearance_segment_with_stack_and_ordinal(
                    &linework, *point, keep, incumbent, &mut stack,
                )?
        {
            consider_clearance_candidate(&mut best, &MinimumClearanceCandidate {
                source: ClearanceSource::PointSegment {
                    point: point_index,
                    segment,
                },
                distance_key,
            })?;
        }
    }
    Ok(best)
}

/// Exhaustive source-key path for small multipoints / sparse linework.
fn minimum_clearance_witness_brute(
    points: &[Point],
    segments: &[Segment],
    keep: &impl Fn(Point, usize, Segment) -> bool,
) -> crate::error::Result<Option<MinimumClearanceCandidate>> {
    let mut best = None;
    for (left_index, left) in points.iter().enumerate() {
        let later_points = points
            .get(left_index.wrapping_add(1)..)
            .expect("an enumerated point precedes the end of its source slice");
        for (offset, right) in later_points.iter().enumerate() {
            if same_point(*left, *right) {
                continue;
            }
            let right_index = left_index.wrapping_add(1).wrapping_add(offset);
            consider_clearance_candidate(&mut best, &MinimumClearanceCandidate {
                source: ClearanceSource::PointPair {
                    first: left_index,
                    second: right_index,
                },
                distance_key: point_pair_distance_key(left.xy(), right.xy()),
            })?;
        }
    }
    for (point_index, point) in points.iter().enumerate() {
        for (segment_index, segment) in segments.iter().enumerate() {
            if !keep(*point, segment_index, *segment) {
                continue;
            }
            let distance_key = point_segment_exact_distance_key(point.xy(), *segment);
            consider_clearance_candidate(&mut best, &MinimumClearanceCandidate {
                source: ClearanceSource::PointSegment {
                    point: point_index,
                    segment: segment_index,
                },
                distance_key,
            })?;
        }
    }
    Ok(best)
}

fn consider_clearance_candidate(
    best: &mut Option<MinimumClearanceCandidate>,
    candidate: &MinimumClearanceCandidate,
) -> crate::error::Result<()> {
    let replace = match best.as_ref() {
        None => true,
        Some(best) => candidate
            .distance_key
            .cmp_distance(&best.distance_key)?
            .is_lt(),
    };
    if replace {
        *best = Some(*candidate);
    }
    Ok(())
}

fn finish_clearance_candidate(
    candidate: &MinimumClearanceCandidate,
    points: &[Point],
    segments: &[Segment],
) -> MinimumClearanceWitness {
    let point = |index| {
        *points
            .get(index)
            .expect("clearance point ordinal belongs to the source points")
    };
    match candidate.source {
        ClearanceSource::PointPair { first, second } => {
            MinimumClearanceWitness::PointPair([point(first), point(second)])
        },
        ClearanceSource::PointSegment {
            point: vertex,
            segment,
        } => {
            let segment = *segments
                .get(segment)
                .expect("clearance segment ordinal belongs to the indexed source segments");
            MinimumClearanceWitness::PointSegment {
                point: point(vertex),
                segment,
            }
        },
    }
}

fn indexed_segments(shape: &Shape) -> crate::error::Result<Vec<Segment>> {
    fn append_segments<C: Coordinates + ?Sized>(coords: &C, out: &mut Vec<Segment>) {
        for index in 0..coords.coord_count().saturating_sub(1) {
            let start = coords.nth_coord(index);
            let end = coords.nth_coord(index.wrapping_add(1));
            out.push(Segment {
                start: start.xy(),
                end: end.xy(),
            });
        }
    }

    let segment_count = ShapeCountQuery::default().segments(shape)?;
    let mut out = Vec::with_capacity(segment_count);
    shape.for_each_component(&mut |component| match component {
        Component::Point(_) => {},
        Component::LineString(line) => append_segments(line, &mut out),
        Component::Polygon(polygon) => {
            for ring in polygon.rings() {
                append_segments(ring, &mut out);
            }
        },
    });
    Ok(out)
}

pub(crate) fn line_is_closed<C: Coordinates + ?Sized>(points: &C) -> bool {
    line_is_closed_in_domain(points, crate::geometry::TopologyDomain::Cartesian)
}

pub(crate) fn line_is_closed_in_domain<C: Coordinates + ?Sized>(
    points: &C,
    domain: crate::geometry::TopologyDomain,
) -> bool {
    let len = points.coord_count();
    len >= 2
        && crate::geometry::VertexKey::new(points.nth_coord(0), domain)
            == crate::geometry::VertexKey::new(points.nth_coord(len.wrapping_sub(1)), domain)
}

/// `LineString` CCW test (the `Shape::is_ccw` line arm): a closed ring
/// (≥4 vertices, coincident endpoints) with positive signed area. Column-native
/// so the packed-`Lines` array path runs it per window with no per-row `Shape`.
pub(crate) fn line_is_ccw<C: Coordinates + ?Sized>(points: &C) -> bool {
    points.coord_count() >= 4
        && points
            .first_coord()
            .zip(points.last_coord())
            .is_some_and(|(first, last)| same_point(first, last))
        && ring_winding(points).is_ccw()
}

/// Column-native validity for one `LineString` window (matches
/// `validate_line`).
pub(crate) fn line_is_valid(coords: &CoordSeq) -> bool {
    validate_line(coords, "line string").is_none()
}

/// Column-native validity for one packed `Polygon` row (matches
/// `Polygon::validate`).
pub(crate) fn polygon_is_valid(polygon: &Polygon) -> crate::error::Result<bool> {
    Ok(polygon.validate("polygon", "$")?.is_none())
}

pub(crate) fn line_is_simple(points: &CoordSeq) -> crate::error::Result<bool> {
    // Strictly monotone ordinates are an O(n) simplicity certificate:
    // non-adjacent segments occupy disjoint open extents along the axis,
    // and adjacent segments cannot fold back into a collinear overlap —
    // no self-contact is possible. Smooth sampled tracks (the common
    // simple case) certify here without staging the candidate engine;
    // non-monotone input fails within a few comparisons.
    if strictly_monotone(points.xs()) || strictly_monotone(points.ys()) {
        return Ok(true);
    }
    let mut chains = LineworkChains::default();
    let _ = chains.push_line(points)?;
    indexed_segments_are_simple(&chains)
}

/// Strictly increasing or strictly decreasing (`NaN` fails both — the
/// caller's general path owns malformed input).
pub(crate) fn strictly_monotone(values: &[f64]) -> bool {
    values.is_sorted_by(|left, right| left < right)
        || values.is_sorted_by(|left, right| left > right)
}

pub(crate) fn multiline_is_simple<L: AsRef<CoordSeq>>(lines: &[L]) -> crate::error::Result<bool> {
    let mut chains = LineworkChains::default();
    for line in lines {
        let _ = chains.push_line(line.as_ref())?;
    }
    indexed_segments_are_simple(&chains)
}

#[cfg(test)]
mod prune_dangles_tests {
    use super::*;

    fn prune_dangles_reference(segments: &mut Vec<Segment>) {
        loop {
            let mut degree: HashMap<PointKey, usize> =
                HashMap::with_capacity(segments.len().saturating_mul(2));
            for segment in segments.iter() {
                let start_degree = degree.entry(PointKey::new(segment.start)).or_insert(0);
                *start_degree = start_degree.saturating_add(1);
                let end_degree = degree.entry(PointKey::new(segment.end)).or_insert(0);
                *end_degree = end_degree.saturating_add(1);
            }
            let before = segments.len();
            segments.retain(|segment| {
                degree[&PointKey::new(segment.start)] > 1 && degree[&PointKey::new(segment.end)] > 1
            });
            if segments.len() == before {
                return;
            }
        }
    }

    fn segment_key(segment: Segment) -> (u64, u64, u64, u64) {
        let start = PointKey::new(segment.start);
        let end = PointKey::new(segment.end);
        (start.x, start.y, end.x, end.y)
    }

    fn assert_same_pruned_set(input: Vec<Segment>) {
        let mut fast = input.clone();
        let mut reference = input;
        prune_dangles(&mut fast);
        prune_dangles_reference(&mut reference);
        let mut fast_keys: Vec<_> = fast.into_iter().map(segment_key).collect();
        let mut reference_keys: Vec<_> = reference.into_iter().map(segment_key).collect();
        fast_keys.sort_unstable();
        reference_keys.sort_unstable();
        assert_eq!(fast_keys, reference_keys);
    }

    #[test]
    fn prune_dangles_matches_iterative_rebuild() {
        let a = XY::new(0.0, 0.0);
        let b = XY::new(1.0, 0.0);
        let c = XY::new(2.0, 0.0);
        let d = XY::new(3.0, 0.0);
        let e = XY::new(4.0, 0.0);
        let f = XY::new(5.0, 0.0);
        let spur = vec![
            Segment { start: a, end: b },
            Segment { start: b, end: c },
            Segment { start: c, end: d },
            Segment { start: d, end: e },
            Segment { start: e, end: f },
            Segment {
                start: f,
                end: XY::new(6.0, 0.0),
            },
        ];
        assert_same_pruned_set(spur);

        let hub = vec![
            Segment { start: a, end: b },
            Segment { start: b, end: c },
            Segment { start: c, end: d },
            Segment {
                start: b,
                end: XY::new(1.0, 1.0),
            },
            Segment {
                start: b,
                end: XY::new(1.0, -1.0),
            },
            Segment {
                start: c,
                end: XY::new(2.0, 1.0),
            },
        ];
        assert_same_pruned_set(hub);

        let ring = vec![
            Segment { start: a, end: b },
            Segment { start: b, end: c },
            Segment { start: c, end: d },
            Segment { start: d, end: a },
            Segment {
                start: b,
                end: XY::new(1.0, 2.0),
            },
        ];
        assert_same_pruned_set(ring);
    }
}

#[cfg(test)]
mod clearance_index_tests {
    use pyo3::prelude::{Bound, PyModule, Python};
    use pyo3::types::{PyAnyMethods as _, PyList, PyListMethods as _};

    use super::*;
    use crate::geometry::LineSeq;

    fn line(points: &[Point]) -> Shape {
        Shape::LineString(
            LineSeq::try_new(CoordSeq::try_from_points(points).unwrap())
                .expect("test line is valid"),
        )
    }

    fn indexed_line() -> Shape {
        let points: Vec<Point> = (0_u8..64)
            .map(|index| Point::new_raw_xy(f64::from(index), 0.0))
            .collect();
        line(&points)
    }

    fn assert_indexed_matches_exact_exhaustive(shape: &Shape) -> MinimumClearanceCandidate {
        let points = shape.points_vec().unwrap();
        let segments = indexed_segments(shape).unwrap();
        let keep = |point: Point, _: usize, segment: Segment| {
            !same_point(point, segment.start) && !same_point(point, segment.end)
        };
        let estimated_pairs = points
            .len()
            .saturating_mul(points.len().max(segments.len()));
        assert!(estimated_pairs >= SEGMENT_INDEX_MIN_PAIRS);
        let indexed = minimum_clearance_witness_indexed(shape, &points, &segments, &keep)
            .unwrap()
            .expect("finite indexed clearance");
        let exhaustive = minimum_clearance_witness_brute(&points, &segments, &keep)
            .unwrap()
            .expect("finite exhaustive clearance");
        match (indexed.source, exhaustive.source) {
            (
                ClearanceSource::PointPair {
                    first: indexed_first,
                    second: indexed_second,
                },
                ClearanceSource::PointPair {
                    first: exhaustive_first,
                    second: exhaustive_second,
                },
            ) => assert_eq!(
                (indexed_first, indexed_second),
                (exhaustive_first, exhaustive_second),
            ),
            (
                ClearanceSource::PointSegment {
                    point: indexed_point,
                    segment: indexed_segment,
                },
                ClearanceSource::PointSegment {
                    point: exhaustive_point,
                    segment: exhaustive_segment,
                },
            ) => assert_eq!(
                (indexed_point, indexed_segment),
                (exhaustive_point, exhaustive_segment),
            ),
            _ => panic!("indexed and exhaustive clearance chose different source kinds"),
        }
        assert!(
            indexed
                .distance_key
                .cmp_distance(&exhaustive.distance_key)
                .unwrap()
                .is_eq()
        );
        let indexed_source = finish_clearance_candidate(&indexed, &points, &segments);
        let exhaustive_source = finish_clearance_candidate(&exhaustive, &points, &segments);
        assert_eq!(
            indexed_source.planar_distance_scaled(1.0).unwrap(),
            exhaustive_source.planar_distance_scaled(1.0).unwrap(),
        );
        indexed
    }

    #[test]
    fn indexed_clearance_matches_exact_exhaustive_oracle() {
        let shape = indexed_line();
        let candidate = assert_indexed_matches_exact_exhaustive(&shape);
        assert!(matches!(candidate.source, ClearanceSource::PointPair {
            first: 0,
            second: 1
        }));
    }

    #[test]
    fn indexed_clearance_returns_none_when_all_xy_candidates_are_aliases() {
        let points = vec![Point::new_raw_xy(-0.0, 0.0); 64];
        let shape = line(&points);
        let segments = indexed_segments(&shape).unwrap();
        let keep = |point: Point, _: usize, segment: Segment| {
            !same_point(point, segment.start) && !same_point(point, segment.end)
        };

        assert!(
            minimum_clearance_witness_indexed(&shape, &points, &segments, &keep)
                .unwrap()
                .is_none()
        );
    }

    fn assert_scaled_clearance_point_pair(spacing: f64) {
        let points: Vec<_> = (0..64_u16)
            .map(|index| Point::new_raw_xy(f64::from(index) * spacing, 0.0))
            .collect();
        let shape = line(&points);
        crate::geometry::CLEARANCE_POINT_NODES.with(|work| work.set(0));
        crate::geometry::CLEARANCE_POINT_LEAVES.with(|work| work.set(0));
        let candidate = assert_indexed_matches_exact_exhaustive(&shape);
        assert!(matches!(candidate.source, ClearanceSource::PointPair {
            first: 0,
            second: 1
        }));
        let nodes = crate::geometry::CLEARANCE_POINT_NODES.with(std::cell::Cell::get);
        let leaves = crate::geometry::CLEARANCE_POINT_LEAVES.with(std::cell::Cell::get);
        assert!(
            nodes > 0 && leaves > 0,
            "point query did not visit the source tree"
        );
    }

    #[test]
    fn indexed_tiny_clearance_keeps_exact_point_pairs() {
        use crate::geometry::numerics::product::exact_power_of_two;
        assert_scaled_clearance_point_pair(exact_power_of_two(-700));
    }

    #[test]
    fn indexed_huge_clearance_keeps_exact_point_pairs() {
        use crate::geometry::numerics::product::exact_power_of_two;
        assert_scaled_clearance_point_pair(exact_power_of_two(600));
    }

    #[test]
    fn indexed_near_tie_keeps_exactly_closer_segment_over_rounded_point_pair() {
        use crate::geometry::numerics::product::exact_power_of_two;
        let mut parts = vec![
            Shape::Point(Point::new_raw_xy(0.0, 0.0)),
            Shape::Point(Point::new_raw_xy(1.0, exact_power_of_two(-28))),
            line(&[
                Point::new_raw_xy(-10.0, -1.0),
                Point::new_raw_xy(10.0, -1.0),
            ]),
        ];
        parts.extend(
            (0..64).map(|index| {
                Shape::Point(Point::new_raw_xy(100.0 + 10.0 * f64::from(index), 100.0))
            }),
        );
        let shape = Shape::geometry_collection(parts).unwrap();

        let candidate = assert_indexed_matches_exact_exhaustive(&shape);

        assert!(matches!(candidate.source, ClearanceSource::PointSegment {
            point: 0,
            segment: 0
        }));
    }

    #[test]
    fn indexed_oblique_strip_bound_preserves_exact_exhaustive_winner() {
        let mut parts = vec![
            Shape::Point(Point::new_raw_xy(0.625, 0.625)),
            line(&[Point::new_raw_xy(-1.0, 1.0), Point::new_raw_xy(1.0, -1.0)]),
            Shape::Point(Point::new_raw_xy(100.0, 100.0)),
            Shape::Point(Point::new_raw_xy(101.0, 100.0)),
        ];
        parts.extend((0..60).map(|index| {
            Shape::Point(Point::new_raw_xy(1000.0 + 10.0 * f64::from(index), 1000.0))
        }));
        let shape = Shape::geometry_collection(parts).unwrap();
        let candidate = assert_indexed_matches_exact_exhaustive(&shape);
        let point_pair = point_pair_distance_key(XY::new(100.0, 100.0), XY::new(101.0, 100.0));

        assert!(matches!(candidate.source, ClearanceSource::PointSegment {
            point: 0,
            segment: 0
        }));
        assert!(
            candidate
                .distance_key
                .cmp_distance(&point_pair)
                .unwrap()
                .is_lt()
        );
    }

    #[test]
    fn indexed_interior_contact_keeps_zero_clearance() {
        let mut parts = vec![
            Shape::Point(Point::new_raw_xy(0.0, 0.0)),
            line(&[Point::new_raw_xy(-10.0, 0.0), Point::new_raw_xy(10.0, 0.0)]),
            line(&[Point::new_raw_xy(-1.0, 1.0), Point::new_raw_xy(1.0, 1.0)]),
        ];
        parts.extend(
            (0..64).map(|index| {
                Shape::Point(Point::new_raw_xy(100.0 + 10.0 * f64::from(index), 100.0))
            }),
        );
        let shape = Shape::geometry_collection(parts).unwrap();

        let candidate = assert_indexed_matches_exact_exhaustive(&shape);

        assert!(matches!(candidate.source, ClearanceSource::PointSegment {
            point: 0,
            segment: 0
        }));
        assert!(candidate.distance_key.is_exact_zero().unwrap());
    }

    fn public_clearance_module(py: Python<'_>) -> Bound<'_, PyModule> {
        let module = PyModule::new(py, "gometry._lib").unwrap();
        crate::lib(&module).unwrap();
        module
    }

    fn public_line_wkb(
        py: Python<'_>,
        module: &Bound<'_, PyModule>,
        coordinates: [(f64, f64); 2],
    ) -> Vec<u8> {
        let coordinates = PyList::new(py, coordinates).unwrap();
        module
            .getattr("LineString")
            .unwrap()
            .call1((&coordinates,))
            .unwrap()
            .call_method0("to_wkb")
            .unwrap()
            .extract()
            .unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn compiled_public_tiny_clearance_uses_exact_source_selection() {
        use crate::geometry::numerics::product::exact_power_of_two;
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let module = public_clearance_module(py);
            let spacing = exact_power_of_two(-700);
            let coordinates =
                PyList::new(py, [(0.0, 0.0), (5.0 * spacing, 0.0), (spacing, 0.0)]).unwrap();
            let shape = module
                .getattr("MultiPoint")
                .unwrap()
                .call1((&coordinates,))
                .unwrap();

            assert_eq!(
                shape
                    .call_method0("minimum_clearance")
                    .unwrap()
                    .extract::<f64>()
                    .unwrap(),
                spacing,
            );
            let witness = shape
                .call_method0("minimum_clearance_line")
                .unwrap()
                .call_method0("to_wkb")
                .unwrap()
                .extract::<Vec<u8>>()
                .unwrap();
            assert_eq!(
                witness,
                public_line_wkb(py, &module, [(0.0, 0.0), (spacing, 0.0)]),
            );
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn compiled_public_huge_clearance_uses_exact_source_selection() {
        use crate::geometry::numerics::product::exact_power_of_two;
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let module = public_clearance_module(py);
            let spacing = exact_power_of_two(600);
            let coordinates =
                PyList::new(py, [(0.0, 0.0), (5.0 * spacing, 0.0), (spacing, 0.0)]).unwrap();
            let shape = module
                .getattr("MultiPoint")
                .unwrap()
                .call1((&coordinates,))
                .unwrap();

            assert_eq!(
                shape
                    .call_method0("minimum_clearance")
                    .unwrap()
                    .extract::<f64>()
                    .unwrap(),
                spacing,
            );
            let witness = shape
                .call_method0("minimum_clearance_line")
                .unwrap()
                .call_method0("to_wkb")
                .unwrap()
                .extract::<Vec<u8>>()
                .unwrap();
            assert_eq!(
                witness,
                public_line_wkb(py, &module, [(0.0, 0.0), (spacing, 0.0)]),
            );
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn compiled_public_near_tie_uses_exact_source_selection() {
        use crate::geometry::numerics::product::exact_power_of_two;
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let module = public_clearance_module(py);
            let points = PyList::new(py, [(0.0, 0.0), (1.0, exact_power_of_two(-28))]).unwrap();
            let multipoint = module
                .getattr("MultiPoint")
                .unwrap()
                .call1((&points,))
                .unwrap();
            let line_coordinates = PyList::new(py, [(-10.0, -1.0), (10.0, -1.0)]).unwrap();
            let line = module
                .getattr("LineString")
                .unwrap()
                .call1((&line_coordinates,))
                .unwrap();
            let parts = PyList::empty(py);
            parts.append(multipoint).unwrap();
            parts.append(line).unwrap();
            for index in 0..64 {
                parts
                    .append(
                        module
                            .getattr("Point")
                            .unwrap()
                            .call1((100.0 + 10.0 * f64::from(index), 100.0))
                            .unwrap(),
                    )
                    .unwrap();
            }
            let shape = module
                .getattr("GeometryCollection")
                .unwrap()
                .call1((&parts,))
                .unwrap();

            assert_eq!(
                shape
                    .call_method0("minimum_clearance")
                    .unwrap()
                    .extract::<f64>()
                    .unwrap(),
                1.0,
            );
            let witness = shape
                .call_method0("minimum_clearance_line")
                .unwrap()
                .call_method0("to_wkb")
                .unwrap()
                .extract::<Vec<u8>>()
                .unwrap();
            assert_eq!(
                witness,
                public_line_wkb(py, &module, [(0.0, 0.0), (0.0, -1.0)]),
            );
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn compiled_public_positive_clearance_skips_zero_segment_incidence() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let module = public_clearance_module(py);
            let parts = PyList::empty(py);
            parts
                .append(module.getattr("Point").unwrap().call1((0.0, 0.0)).unwrap())
                .unwrap();
            // Only an original endpoint exempts the coincident edge; an
            // interior site on an edge would have zero clearance.
            for coordinates in [[(0.0, 0.0), (0.0, -10.0)], [(-1.0, 1.0), (1.0, 1.0)]] {
                let coordinates = PyList::new(py, coordinates).unwrap();
                parts
                    .append(
                        module
                            .getattr("LineString")
                            .unwrap()
                            .call1((&coordinates,))
                            .unwrap(),
                    )
                    .unwrap();
            }
            for index in 0..64 {
                parts
                    .append(
                        module
                            .getattr("Point")
                            .unwrap()
                            .call1((100.0 + 10.0 * f64::from(index), 100.0))
                            .unwrap(),
                    )
                    .unwrap();
            }
            let shape = module
                .getattr("GeometryCollection")
                .unwrap()
                .call1((&parts,))
                .unwrap();

            assert_eq!(
                shape
                    .call_method0("minimum_clearance")
                    .unwrap()
                    .extract::<f64>()
                    .unwrap(),
                1.0,
            );
            let witness = shape
                .call_method0("minimum_clearance_line")
                .unwrap()
                .call_method0("to_wkb")
                .unwrap()
                .extract::<Vec<u8>>()
                .unwrap();
            assert_eq!(
                witness,
                public_line_wkb(py, &module, [(0.0, 0.0), (0.0, 1.0)]),
            );
        });
    }
}
