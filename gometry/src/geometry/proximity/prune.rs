//! Last-retained candidate scan with disjoint complete-original-span admission.

use super::shape::{EditedSequence, SequenceRole, map_shape};
use super::{
    ChartEdge, GeometryErrorKind, NormalDistanceCurve, Point, ResolvedMetric, Result, Segment,
    TopologyDomain, near, same_point, same_position,
};
use crate::crs::NormalDistanceSection;
use crate::geographic::ChartSpanGuard;
use crate::geometry::clearance::normal_section::sections_deviation;
use crate::geometry::constructive::normal_simplification_shortcut;
use crate::geometry::distance::original_affine_window_within;
use crate::geometry::{CoordSeq, ExpansionBudget, Shape, point_segment_exact_distance_key};

/// The output support of a complete original window.
#[derive(Clone, Copy)]
enum RetainedSupport {
    Point(Point),
    Edge([Point; 2]),
}

impl RetainedSupport {
    const fn points(&self) -> &[Point] {
        match self {
            Self::Point(point) => std::slice::from_ref(point),
            Self::Edge(points) => points,
        }
    }
}

fn qualified_window(
    points: &CoordSeq,
    range: std::ops::RangeInclusive<usize>,
    target: RetainedSupport,
    metric: &ResolvedMetric,
    domain: TopologyDomain,
    tolerance: f64,
) -> Result<bool> {
    let first = *range.start();
    let last = *range.end();
    if last <= first {
        return Ok(true);
    }
    let [start, end] = match target {
        RetainedSupport::Point(point) => [point; 2],
        RetainedSupport::Edge(ends) => ends,
    };
    if let TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) = domain {
        if matches!(domain, TopologyDomain::Chart(_))
            && matches!(target, RetainedSupport::Edge(_))
            && ChartSpanGuard::new(points.xs(), frame.longitude()).rejects_span(first, last)
        {
            return Ok(false);
        }
        // A pole's distinct longitude records carry incoming/outgoing branches.
        for index in first..last {
            let a = points.point_at(index);
            let b = points.point_at(index.wrapping_add(1));
            if same_position(domain, a, b)
                && !same_point(a, b)
                && (crate::geometry::same_topological_coordinate(a.y.abs(), frame.pole().abs())
                    || crate::geometry::same_topological_coordinate(b.y.abs(), frame.pole().abs()))
            {
                return Ok(false);
            }
        }
    }
    if tolerance.abs().to_bits() == 0 {
        // Exact cleanup removes constant prefixes, not merely endpoint-equal
        // nonconstant laps. The last source edge must read as the retained edge.
        let final_edge = if matches!(target, RetainedSupport::Edge(_)) {
            last.wrapping_sub(1)
        } else {
            last
        };
        for index in first..final_edge {
            if !same_position(
                domain,
                points.point_at(index),
                points.point_at(index.wrapping_add(1)),
            ) {
                return Ok(false);
            }
        }
        if let TopologyDomain::Chart(frame) = domain
            && matches!(target, RetainedSupport::Edge(_))
        {
            let edge = ChartEdge::new(
                points.point_at(last.wrapping_sub(1)),
                points.point_at(last),
                frame,
            )?;
            return edge.source_interval_reads_correctly(0.0, 1.0, start, end);
        }
        return Ok(true);
    }
    if let ResolvedMetric::Planar { to_metre } = metric {
        let segment = Segment {
            start: start.xy(),
            end: end.xy(),
        };
        for index in range {
            if !point_segment_exact_distance_key(points.point_at(index).xy(), segment)
                .within_scaled_distance(tolerance, to_metre.get())?
            {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    let ResolvedMetric::Geodesic(metric) = metric else {
        unreachable!()
    };
    let mut work = ExpansionBudget::new("remove_repeated_points", "tolerance");
    let original = range
        .map(|index| points.point_at(index))
        .collect::<Vec<_>>();
    match domain {
        TopologyDomain::Cartesian | TopologyDomain::Chart(_) => original_affine_window_within(
            metric,
            &original,
            target.points(),
            matches!(domain, TopologyDomain::Chart(_)),
            tolerance,
            &mut work,
        ),
        TopologyDomain::Spherical(frame) => {
            let curves = original
                .array_windows::<2>()
                .map(|pair| NormalDistanceCurve::new(frame, *pair))
                .collect::<Result<Vec<_>>>()?;
            let unit = geographiclib_rs::Geodesic::new(1.0, metric.geodesic.f);
            let sections = curves
                .iter()
                .filter_map(Option::as_ref)
                .map(|curve| NormalDistanceSection::original(curve, &unit))
                .collect::<Result<Vec<_>>>()?;
            let target_curve = match target {
                RetainedSupport::Edge(points) => normal_simplification_shortcut(frame, points)?,
                RetainedSupport::Point(_) => None,
            };
            if matches!(target, RetainedSupport::Edge(_))
                && target_curve.is_none()
                && !same_position(domain, start, end)
            {
                return Ok(false);
            }
            if let Some(curve) = target_curve {
                let shortcut = NormalDistanceSection::original(&curve, &unit)?;
                return Ok(sections_deviation(
                    metric,
                    sections.iter(),
                    &shortcut,
                    tolerance,
                    &mut work,
                )?
                .bounds
                .upper
                    <= tolerance);
            }
            for section in &sections {
                let (center, radius) = section.physical_patch_cover(metric, [0.0, 1.0])?;
                if (crate::geometry::GeodesicMetric::segment_length(metric, center, start) + radius)
                    .next_up()
                    > tolerance
                {
                    return Ok(false);
                }
            }
            Ok(true)
        },
    }
}

pub(super) fn prune_sequence(
    points: &CoordSeq,
    role: SequenceRole,
    tolerance: f64,
    metric: &ResolvedMetric,
    domain: TopologyDomain,
) -> Result<Option<EditedSequence>> {
    let count = points.len();
    if matches!(role, SequenceRole::Points)
        && ![
            Some(points.xs()),
            Some(points.ys()),
            points.zs(),
            points.ms(),
        ]
        .into_iter()
        .flatten()
        .all(crate::geometry::column_all_finite)
    {
        return Err(GeometryErrorKind::NonFiniteCoordinate.into());
    }
    if count == 0 {
        return Ok(Some(points.clone().into()));
    }
    let ring = matches!(role, SequenceRole::Ring);
    let end = if ring { count.wrapping_sub(1) } else { count };
    let mut keep = Vec::with_capacity(count);
    keep.push(0);
    for index in 1..end {
        let previous = *keep.last().expect("the first source record is retained");
        let a = points.point_at(previous);
        let b = points.point_at(index);
        let near = if tolerance.abs().to_bits() == 0 {
            same_position(domain, a, b)
        } else {
            near(metric, a, b, tolerance)?
        };
        if !near {
            keep.push(index);
        }
    }
    if ring {
        while keep.len() > 1
            && near(
                metric,
                points.point_at(*keep.last().expect("nonempty retained cycle")),
                points.point_at(count.wrapping_sub(1)),
                tolerance,
            )?
        {
            keep.pop();
        }
        keep.push(count.wrapping_sub(1));
    }
    if !matches!(role, SequenceRole::Points) {
        let mut admitted = Vec::with_capacity(count);
        for pair in keep.array_windows::<2>() {
            admitted.push(pair[0]);
            if pair[1].wrapping_sub(pair[0]) > 1
                && !qualified_window(
                    points,
                    pair[0]..=pair[1],
                    RetainedSupport::Edge([points.point_at(pair[0]), points.point_at(pair[1])]),
                    metric,
                    domain,
                    tolerance,
                )?
            {
                admitted.extend(pair[0].wrapping_add(1)..pair[1]);
            }
        }
        let last = *keep.last().expect("source start retained");
        admitted.push(last);
        if last.wrapping_add(1) < count
            && !qualified_window(
                points,
                last..=count.wrapping_sub(1),
                RetainedSupport::Point(points.point_at(last)),
                metric,
                domain,
                tolerance,
            )?
        {
            admitted.extend(last.wrapping_add(1)..count);
        }
        keep = admitted;
        if !ring && count >= 2 && keep.len() == 1 {
            keep.push(count.wrapping_sub(1));
        }
    }
    if ring && keep.len() < crate::geometry::Ring::MIN_VERTICES_CLOSED {
        return Ok(None);
    }
    if keep.len() == count {
        return Ok(Some(points.clone().into()));
    }
    let coordinates = points.select(keep.iter().copied())?;
    Ok(Some(EditedSequence {
        coordinates,
        point_indices: matches!(role, SequenceRole::Points).then_some(keep),
    }))
}

impl Shape {
    /// Remove nearby candidates only after complete original-path qualification.
    pub(crate) fn remove_repeated_points_proximity(
        &self,
        tolerance: f64,
        metric: &ResolvedMetric,
        domain: TopologyDomain,
    ) -> Result<Self> {
        let tolerance = crate::NonNegative::try_new("tolerance", tolerance)?.get();
        if let ResolvedMetric::Geodesic(metric) = metric {
            crate::crs::ensure_geographic_domain_in_frame(metric.frame, self)?;
        }
        map_shape(
            self,
            &|points, role| prune_sequence(points, role, tolerance, metric, domain),
            &Ok,
        )
    }
}
