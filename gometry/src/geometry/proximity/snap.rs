//! Vertex snapping and original-parameter insertions under the selected metric.
//!
//! Candidate exclusions use physical query bounds rather than raw longitude
//! boxes. Target XY never supplies source fields or changes curve interpretation.

use super::prune::prune_sequence;
use super::shape::{EditedSequence, SequenceRole, map_shape};
use super::{
    GeodesicMetric, GeometryErrorKind, OriginalEdge, Point, PointEdgeScratch, ResolvedMetric,
    Result, Segment, SourceArcContext, TopologyDomain, distance, near, same_position,
};
use crate::geometry::distance::original_point_envelope;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::{CoordSeq, Coordinates as _, Shape};

/// Physical envelopes and their immutable index share one reference ordering.
struct PhysicalReferences {
    envelopes: Vec<crate::geometry::ChartBox>,
    index: crate::geometry::ChartEdgeBvh,
}

struct Reference<'a> {
    points: Vec<Point>,
    physical: Option<PhysicalReferences>,
    metric: &'a ResolvedMetric,
    domain: TopologyDomain,
    tolerance: f64,
}

/// A local sortable encoding of the model owner's identity, not a longitude
/// ordering. Reference XY breaks distance ties separately from this lookup.
fn identity_key(domain: TopologyDomain, point: Point) -> (u8, u64, u64) {
    use crate::geographic::{ChartPole, QuotientVertex};
    match domain {
        TopologyDomain::Cartesian => {
            let bits = |value: f64| if value == 0.0 { 0 } else { value.to_bits() };
            (0, bits(point.x), bits(point.y))
        },
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => {
            match frame.quotient_vertex(point.x, point.y) {
                QuotientVertex::Ordinary(x, y) => (0, x, y),
                QuotientVertex::Seam(y) => (1, 0, y),
                QuotientVertex::ChartPole(ChartPole::North) => (2, 0, 0),
                QuotientVertex::ChartPole(ChartPole::South) => (3, 0, 0),
            }
        },
    }
}

impl Reference<'_> {
    /// Nominate physical candidates. The visitor may tighten a minimum query;
    /// range queries leave the original complete-curve radius unchanged.
    #[expect(
        clippy::indexing_slicing,
        reason = "physical envelopes are built in this reference's point order, which is also the BVH ordinal namespace"
    )]
    fn visit_candidates(
        &self,
        center: Point,
        best: &mut f64,
        mut visit: impl FnMut(Point, &mut f64) -> Result<()>,
    ) -> Result<()> {
        if let Some(physical) = &self.physical
            && let ResolvedMetric::Geodesic(metric) = self.metric
        {
            let limit = Some(*best);
            physical.index.visit_point_candidates(
                |index| physical.envelopes[index],
                center,
                metric,
                best,
                limit,
                &mut Vec::new(),
                |index, _, best| {
                    visit(self.points[index], best)?;
                    Ok(None::<()>)
                },
            )?;
        } else {
            for &point in &self.points {
                visit(point, best)?;
            }
        }
        Ok(())
    }

    fn moved(&self, source: Point) -> Result<Point> {
        // Model-position incidence wins before a physical-distance tie, even
        // when another sheet sorts first by reference X/Y.
        if self
            .points
            .binary_search_by_key(&identity_key(self.domain, source), |&point| {
                identity_key(self.domain, point)
            })
            .is_ok()
        {
            return Ok(source);
        }
        if self.tolerance.abs().to_bits() == 0 {
            return Ok(source);
        }
        if let ResolvedMetric::Planar { to_metre } = self.metric {
            let mut best: Option<(crate::geometry::SquaredDistanceKey, Point)> = None;
            for &point in &self.points {
                let key = crate::geometry::point_segment_exact_distance_key(source.xy(), Segment {
                    start: point.xy(),
                    end: point.xy(),
                });
                if !key.within_scaled_distance(self.tolerance, to_metre.get())? {
                    continue;
                }
                if let Some((previous, previous_point)) = &best {
                    let order = key.cmp(previous)?;
                    if order.is_gt()
                        || order.is_eq()
                            && !point
                                .x
                                .total_cmp(&previous_point.x)
                                .then_with(|| point.y.total_cmp(&previous_point.y))
                                .is_lt()
                    {
                        continue;
                    }
                }
                best = Some((key, point));
            }
            return best.map_or(Ok(source), |(_, point)| self.represent(source, point));
        }
        let mut best = None;
        let mut limit = self.tolerance;
        self.visit_candidates(source, &mut limit, |point, limit| {
            if let ResolvedMetric::Geodesic(metric) = self.metric
                && crate::geometry::GeodesicMetric::point_distance_lower_bound(
                    metric, source, point,
                )? > *limit
            {
                return Ok(());
            }
            let d = distance(self.metric, source, point)?;
            if d <= self.tolerance
                && best.is_none_or(|(previous, previous_point): (f64, Point)| {
                    d < previous
                        || (d.total_cmp(&previous).is_eq()
                            && point
                                .x
                                .total_cmp(&previous_point.x)
                                .then_with(|| point.y.total_cmp(&previous_point.y))
                                .is_lt())
                })
            {
                *limit = d;
                best = Some((d, point));
            }
            Ok(())
        })?;
        best.map_or(Ok(source), |(_, point)| self.represent(source, point))
    }

    /// Keep the source-side spelling of a geographic alias. The frame's native
    /// alias owner chooses the nearby sheet; a pole retains its departure bank.
    fn represent(&self, source: Point, target: Point) -> Result<Point> {
        let xy = match self.domain {
            TopologyDomain::Cartesian => target,
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => {
                if same_position(self.domain, source, target) {
                    return Ok(source);
                }
                let at_pole = crate::geometry::same_topological_coordinate(
                    target.y.abs(),
                    frame.pole().abs(),
                );
                let longitude = if at_pole {
                    source.x
                } else {
                    frame
                        .longitude()
                        .nearest_longitude_alias(source.x, target.x)
                        .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?
                };
                let alias = Point::new_raw_xy(longitude, target.y);
                if same_position(self.domain, alias, target) {
                    alias
                } else {
                    // A far source sheet can have no binary64 spelling of this
                    // target. Never let rounding the requested alias change the
                    // snapped model position.
                    target
                }
            },
        };
        Ok(source.with_xy_raw(xy.x, xy.y))
    }

    fn sequence(
        &self,
        source: &CoordSeq,
        role: SequenceRole,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
    ) -> Result<Option<EditedSequence>> {
        if source.is_empty() {
            return Ok(Some(source.clone().into()));
        }
        let mut output = Vec::with_capacity(source.len());
        output.push(self.moved(source.point_at(0))?);
        let mut scratch = PointEdgeScratch::new();
        for pair in source.segment_pairs() {
            if !matches!(role, SequenceRole::Points) {
                let edge = OriginalEdge::new(pair, self.domain)?;
                let mut insertions = Vec::new();
                let (center, mut radius) = match self.metric {
                    ResolvedMetric::Geodesic(metric) => {
                        let (center, radius) = edge.physical_cover(metric)?;
                        (center, (radius + self.tolerance).next_up())
                    },
                    ResolvedMetric::Planar { .. } => (pair[0], f64::INFINITY),
                };
                self.visit_candidates(center, &mut radius, |point, _| {
                    let position = if self.tolerance.abs().to_bits() == 0 {
                        let Some(position) = edge.position(point)? else {
                            return Ok(());
                        };
                        position
                    } else {
                        if near(self.metric, pair[0], point, self.tolerance)?
                            || near(self.metric, pair[1], point, self.tolerance)?
                        {
                            return Ok(());
                        }
                        let (bounds, position) = edge.nearest(point, self.metric, &mut scratch)?;
                        let within = match self.metric {
                            ResolvedMetric::Planar { to_metre } => {
                                crate::geometry::point_segment_exact_distance_key(
                                    point.xy(),
                                    Segment {
                                        start: pair[0].xy(),
                                        end: pair[1].xy(),
                                    },
                                )
                                .within_scaled_distance(self.tolerance, to_metre.get())?
                            },
                            ResolvedMetric::Geodesic(_) => bounds.estimate <= self.tolerance,
                        };
                        if !within {
                            return Ok(());
                        }
                        position
                    };
                    if edge.is_start(&position) || edge.is_end(&position) {
                        return Ok(());
                    }
                    insertions.push((position, point));
                    Ok(())
                })?;
                try_sort_by(&mut insertions, |a, b| {
                    Ok(edge
                        .compare_positions(&a.0, &b.0)?
                        .then_with(|| a.1.x.total_cmp(&b.1.x))
                        .then_with(|| a.1.y.total_cmp(&b.1.y)))
                })?;
                insertions.dedup_by(|a, b| a.1.xy() == b.1.xy());
                for (position, target) in insertions {
                    let point = edge.point(&position, context)?;
                    output.push(self.represent(point, target)?);
                }
            }
            output.push(self.moved(pair[1])?);
        }
        if matches!(role, SequenceRole::Ring) && output.len() > 1 {
            let first = *output
                .first()
                .expect("a nonempty snapped ring has a first site");
            let last = output.last_mut().expect("nonempty snapped ring");
            *last = last.with_xy_raw(first.x, first.y);
        }
        let coordinates = CoordSeq::try_from_points(&output)?;
        if matches!(role, SequenceRole::Points) {
            // Snap is point-wise on MultiPoint, not duplicate cleanup. Distinct
            // original members keep their own fields even when targets coincide.
            return Ok(Some(coordinates.into()));
        }
        prune_sequence(&coordinates, role, 0.0, self.metric, self.domain)
    }
}

impl Shape {
    /// Snap using one operation-local reference inventory and original sources.
    pub(crate) fn snap_proximity(
        &self,
        reference: &Self,
        tolerance: f64,
        metric: &ResolvedMetric,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
    ) -> Result<Self> {
        let tolerance = crate::NonNegative::try_new("tolerance", tolerance)?.get();
        if matches!(context.domain(), TopologyDomain::Cartesian)
            && let ResolvedMetric::Planar { to_metre } = metric
            && to_metre.get().to_bits() == 1.0_f64.to_bits()
        {
            // Identity units can use the indexed coordinate kernel unchanged.
            // Other scales compare exact squared keys below: rounding a divided
            // tolerance would change the inclusive metric threshold.
            return self.snap(reference, tolerance);
        }
        if let ResolvedMetric::Geodesic(metric) = metric {
            crate::crs::ensure_geographic_domain_in_frame(metric.frame, self)?;
            crate::crs::ensure_geographic_domain_in_frame(metric.frame, reference)?;
        }
        let mut points = Vec::new();
        let std::ops::ControlFlow::Continue(()): std::ops::ControlFlow<std::convert::Infallible> =
            reference.try_for_each_distinct_xy_point(|point| {
                points.push(point.to_xy());
                std::ops::ControlFlow::Continue(())
            })?;
        let domain = context.domain();
        points.sort_unstable_by(|a, b| {
            identity_key(domain, *a)
                .cmp(&identity_key(domain, *b))
                .then_with(|| a.x.total_cmp(&b.x))
                .then_with(|| a.y.total_cmp(&b.y))
        });
        if points.is_empty() {
            return Ok(self.clone());
        }
        let physical = if let ResolvedMetric::Geodesic(metric) = metric {
            let envelopes = points
                .iter()
                .map(|&point| original_point_envelope(point, metric.frame))
                .collect::<Result<Vec<_>>>()?;
            crate::geometry::ChartEdgeBvh::from_boxes(&envelopes)
                .map(|index| PhysicalReferences { envelopes, index })
        } else {
            None
        };
        let reference = Reference {
            points,
            physical,
            metric,
            domain,
            tolerance,
        };
        map_shape(
            self,
            &|points, role| reference.sequence(points, role, context),
            &|point| reference.moved(point),
        )
    }
}
