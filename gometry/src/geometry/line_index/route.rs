use super::{
    ChartLineIndex, ChartMetric, ChartParts, GeodesicMetric, GeometryErrorKind,
    InterpolationProvenance, LineIndex, LineSegments, MeasureRange, Ordering, Point,
    PointEdgeScratch, Result, SegmentMetric, Shape, normalize_line_distance, point_chart_locate,
    push_distinct_active_position,
};
use crate::geometry::distance::original_literal_nearest;
use crate::geometry::{
    ExactRational, NormalRoutePosition, NormalRouteWitness, linear, ordinates,
    point_normal_route_witness,
};

/// Select the literal geographic witness on the original coordinate clock.
pub(crate) fn literal_route_witness(
    segments: impl Iterator<Item = [Point; 2]>,
    probe: Point,
    metric: &crate::crs::GeodesicMetric,
    include_collapsed: bool,
) -> Result<Option<(usize, [Point; 2], ExactRational)>> {
    let mut scratch = PointEdgeScratch::default();
    let mut best: Option<(f64, bool, usize, [Point; 2], ExactRational)> = None;
    for (i, [start, end]) in segments.enumerate() {
        let same_latitude = start.y.to_bits() == end.y.to_bits();
        let collapsed = same_latitude
            && (start.x.to_bits() == end.x.to_bits()
                || start.y.abs().to_bits() == metric.frame.pole().abs().to_bits());
        if collapsed && !include_collapsed {
            continue;
        }
        let (distance, witness) =
            original_literal_nearest(metric, [start, end], probe, &mut scratch)?;
        let Some((parameter, _)) = witness else {
            return Err(GeometryErrorKind::unrepresentable_output(
                "literal route witness",
            ));
        };
        let interior = !collapsed && !parameter.is_zero() && !parameter.is_one();
        let replace = best.as_ref().is_none_or(|(old, old_interior, ..)| {
            distance
                .estimate
                .total_cmp(old)
                .then_with(|| old_interior.cmp(&interior))
                .is_lt()
        });
        if replace {
            best = Some((distance.estimate, interior, i, [start, end], parameter));
        }
    }
    Ok(best.map(|(_, _, ordinal, endpoints, parameter)| (ordinal, endpoints, parameter)))
}

impl LineIndex {
    /// Locate on the literal geographic route in the selected physical arclength.
    pub(crate) fn locate_literal(
        &self,
        probe: Point,
        metric: &crate::crs::GeodesicMetric,
        normalized: bool,
    ) -> Result<f64> {
        if probe.x.is_nan() {
            return Ok(f64::NAN);
        }
        if self.wide.is_none() && self.total == 0.0 {
            return Ok(0.0);
        }
        let Some((ordinal, endpoints, parameter)) = literal_route_witness(
            self.segments
                .iter()
                .map(|segment| [segment.start, segment.end]),
            probe,
            metric,
            false,
        )?
        else {
            return Ok(0.0);
        };
        let path = crate::geographic::PlanarGeographicPath::from_admitted(metric.frame, &endpoints);
        let fraction = crate::crs::literal_station_fraction(path, &metric.geodesic, &parameter)?;
        if let Some(wide) = &self.wide {
            return wide.locate_fraction(ordinal, &fraction, normalized, 1.0);
        }
        let start = *self.prefix.get(ordinal).expect("selected station prefix");
        let end = *self
            .prefix
            .get(ordinal.wrapping_add(1))
            .expect("selected station trailing prefix");
        let station = start + (end - start) * fraction.round()?;
        Ok(if normalized {
            station / self.total
        } else {
            station
        })
    }

    fn spherical_candidate<M>(
        &self,
        probe: Point,
        frame: crate::geographic::GeographicFrame,
        metric: &M,
        include_collapsed: bool,
    ) -> Result<Option<NormalRouteWitness>>
    where
        M: GeodesicMetric + ChartMetric<PointEdgeScratch = PointEdgeScratch>,
    {
        point_normal_route_witness(
            probe,
            self.segments
                .iter()
                .map(|segment| [segment.start, segment.end]),
            frame,
            metric,
            include_collapsed,
        )
    }

    /// Locate a point on the original normal-sphere route while measuring
    /// station distance on the selected ellipsoid.
    pub(crate) fn locate_spherical_point<M>(
        &self,
        probe: Point,
        normalized: bool,
        frame: crate::geographic::GeographicFrame,
        metric: &M,
    ) -> Result<f64>
    where
        M: GeodesicMetric + ChartMetric<PointEdgeScratch = PointEdgeScratch>,
    {
        if probe.x.is_nan() {
            return Ok(f64::NAN);
        }
        if self.wide.is_none() && self.total == 0.0 {
            return Ok(0.0);
        }
        let Some(best) = self.spherical_candidate(probe, frame, metric, false)? else {
            return Ok(0.0);
        };
        let ordinal = best.ordinal;
        let NormalRoutePosition::Arc { parameter, arc, .. } = best.position else {
            unreachable!("distance location skips degenerate segments");
        };
        let from_end = parameter > 0.5;
        let relative = if from_end { 1.0 - parameter } else { parameter };
        let ratio = metric.normal_arc_arclength_ratio(&arc, relative, from_end)?;
        // The exact carrier avoids losing an already-rounded station fraction
        // when the prefix is wide. It does not certify the optimizer's source
        // parameter or establish agreement with another source's M value.
        let fraction = crate::geometry::ExactRational::from_f64(relative)
            .try_product(&crate::geometry::ExactRational::from_f64(ratio))?;
        let fraction = if from_end {
            crate::geometry::ExactRational::one().try_subtract(&fraction)?
        } else {
            fraction
        };
        if let Some(wide) = &self.wide {
            return wide.locate_fraction(ordinal, &fraction, normalized, 1.0);
        }
        let start = *self
            .prefix
            .get(ordinal)
            .expect("nearest ordinal has a station prefix");
        let end = *self
            .prefix
            .get(ordinal.wrapping_add(1))
            .expect("nearest ordinal has a trailing station prefix");
        let station = start + (end - start) * fraction.round()?;
        Ok(if normalized {
            station / self.total
        } else {
            station
        })
    }

    /// Locate the source measure at the nearest normal-sphere route position.
    pub(crate) fn locate_spherical_measure<M>(
        &self,
        probe: Point,
        frame: crate::geographic::GeographicFrame,
        metric: &M,
        source_metric: &M,
    ) -> Result<f64>
    where
        M: GeodesicMetric + ChartMetric<PointEdgeScratch = PointEdgeScratch>,
    {
        if probe.x.is_nan() {
            return Ok(f64::NAN);
        }
        let Some(best) = self.spherical_candidate(probe, frame, metric, true)? else {
            return Ok(self.first.m().expect("measured route has M"));
        };
        let parameter = match best.position {
            NormalRoutePosition::Arc { parameter, .. } => parameter,
            NormalRoutePosition::Point(point) => {
                return Ok(point.m().expect("measured route has M"));
            },
        };
        // This carries the optimizer's rounded parameter through ordinate
        // evaluation; it does not certify the projected source position.
        let parameter = crate::geometry::ExactRational::from_f64(parameter);
        let original = self
            .segments
            .get(best.ordinal)
            .expect("the witness names an original route segment");
        let endpoints = [original.start, original.end];
        let request = crate::geometry::ordinates::SourceArcRequest::evaluated(
            &endpoints,
            crate::geometry::CoordinateAxes::XYM,
            &parameter,
            || Ok(ordinates::SourceArcCurve::Spherical { frame }),
        )?;
        let mut root = ordinates::RootMetricState::default();
        let mut fraction = None;
        let mut work = crate::work::Unmetered;
        let ordinates = ordinates::source_arc_ordinates(
            &request,
            || Ok(source_metric),
            &mut root,
            &mut fraction,
            &mut work,
        )?;
        Ok(ordinates.m_value().expect("measured route has M"))
    }
}

impl ChartLineIndex {
    pub(crate) fn locate_chart_point<M>(
        &self,
        probe: Point,
        normalized: bool,
        metric: &M,
    ) -> Result<f64>
    where
        M: GeodesicMetric + ChartMetric<PointEdgeScratch = PointEdgeScratch>,
    {
        if probe.x.is_nan() {
            return Ok(f64::NAN);
        }
        if self.total == 0.0 {
            return Ok(0.0);
        }
        let Some((ordinal, parameter)) =
            point_chart_locate(probe, &self.segments, metric, |part| {
                !part.edge.is_degenerate()
            })?
        else {
            return Ok(0.0);
        };
        let part = self
            .segments
            .edges
            .get(ordinal)
            .expect("nearest ordinal belongs to the route");
        let prefix = *self
            .prefix
            .get(ordinal)
            .expect("nearest ordinal has a station prefix");
        let station = prefix + metric.chart_edge_length_to(&part.edge, parameter)?;
        Ok(if normalized {
            station / self.total
        } else {
            station
        })
    }

    pub(crate) const fn parts(&self) -> &std::sync::Arc<ChartParts> {
        &self.segments
    }
}

impl<S: LineSegments> LineIndex<S> {
    /// The segment containing `target` (a clamped `[0, total]` measure) and
    /// the local offset into it. An exact boundary resolves to the segment it
    /// ends, matching the old `target <= length` walk.
    fn segment_at(&self, target: f64) -> Option<(usize, f64)> {
        if self.segments.len() == 0 {
            return None;
        }
        let index = self
            .prefix
            .partition_point(|&boundary| boundary < target)
            .saturating_sub(1)
            .min(self.segments.len().wrapping_sub(1));
        #[expect(
            clippy::indexing_slicing,
            reason = "the nonempty segment slice and one-entry-longer prefix are built together"
        )]
        Some((index, target - self.prefix[index]))
    }

    /// The point at `distance` along the linework (the engine behind
    /// `line_interpolate_point`). Caller has validated finiteness.
    pub(crate) fn interpolate(
        &self,
        distance: f64,
        normalized: bool,
        metric: &impl SegmentMetric,
    ) -> Result<Point> {
        if self.total == 0.0 {
            return Ok(self.first);
        }
        let target = normalize_line_distance(distance, self.total, normalized);
        let Some((index, local)) = self.segment_at(target) else {
            return Ok(self.last);
        };
        let segment = self.segments.segment(index);
        #[expect(
            clippy::indexing_slicing,
            reason = "segment_at returns an index with a following prefix entry"
        )]
        let length = self.prefix[index.wrapping_add(1)] - self.prefix[index];
        if local == 0.0 {
            return Ok(segment.start);
        }
        #[expect(clippy::float_cmp, reason = "exact prefix boundary identity")]
        if local == length {
            return Ok(segment.end);
        }
        self.segments.interpolate(
            index,
            metric,
            length,
            local / length,
            InterpolationProvenance::Independent,
        )
    }

    pub(crate) fn interpolate_route_position(
        &self,
        distance: f64,
        normalized: bool,
        metric: &impl SegmentMetric,
    ) -> Result<Point> {
        if self.has_zero_segments {
            self.interpolate_with_zero_length_segments(distance, normalized, metric)
        } else {
            self.interpolate(distance, normalized, metric)
        }
    }

    pub(crate) fn interpolate_with_zero_length_segments(
        &self,
        distance: f64,
        normalized: bool,
        metric: &impl SegmentMetric,
    ) -> Result<Point> {
        if self.total == 0.0 {
            return Ok(self.interpolate_zero_total(distance, normalized));
        }
        let target = normalize_line_distance(distance, self.total, normalized);
        if target.total_cmp(&self.total) == Ordering::Equal {
            return Ok(self.last);
        }
        let Some((index, local)) = self.segment_at(target) else {
            return Ok(self.last);
        };
        let segment = self.segments.segment(index);
        #[expect(
            clippy::indexing_slicing,
            reason = "segment_at returns an index with a following prefix entry"
        )]
        let length = self.prefix[index.wrapping_add(1)] - self.prefix[index];
        if local == 0.0 {
            return Ok(segment.start);
        }
        #[expect(clippy::float_cmp, reason = "exact prefix boundary identity")]
        if local == length {
            return Ok(segment.end);
        }
        self.segments.interpolate(
            index,
            metric,
            length,
            local / length,
            InterpolationProvenance::Independent,
        )
    }

    fn interpolate_zero_total(&self, distance: f64, normalized: bool) -> Point {
        if normalized && distance >= 1.0 {
            self.last
        } else {
            self.first
        }
    }

    /// The sub-line between two distances (the engine behind
    /// `line_substring`). Caller has validated finiteness. Effective
    /// distances (after fraction/negative-offset resolution) must be
    /// ordered — a swapped pair is the classic argument typo, so it errors
    /// rather than silently reversing; `reverse()` is the deliberate move.
    pub(crate) fn substring(
        &self,
        range: MeasureRange,
        normalized: bool,
        metric: &impl SegmentMetric,
    ) -> Result<Shape> {
        if self.total == 0.0 && normalized && range.start() > range.end() {
            return Err(GeometryErrorKind::SubstringOrder(range.start(), range.end()).into());
        }
        let zero_length_normalized_span = self.total == 0.0
            && normalized
            && range.start().clamp(0.0, 1.0) < range.end().clamp(0.0, 1.0);
        if self.total == 0.0 && !zero_length_normalized_span {
            let endpoint = if normalized && range.start().clamp(0.0, 1.0) >= 1.0 {
                self.last
            } else {
                self.first
            };
            return Ok(Shape::Point(endpoint));
        }
        let (start_distance, end_distance) = (range.start(), range.end());
        let start = normalize_line_distance(start_distance, self.total, normalized);
        let end = normalize_line_distance(end_distance, self.total, normalized);
        if start > end {
            return Err(GeometryErrorKind::SubstringOrder(start_distance, end_distance).into());
        }
        if start.total_cmp(&end) == Ordering::Equal && !zero_length_normalized_span {
            return Ok(Shape::Point(
                self.interpolate_route_position(start, false, metric)?,
            ));
        }

        let mut result = Vec::new();
        let mut pieces = Vec::new();
        let first_point = self.interpolate_route_position(start, false, metric)?;
        let last_point = self.interpolate_route_position(end, false, metric)?;
        let first_index = self.segment_at(start).map_or(0, |(index, _)| index);
        let last_index = if zero_length_normalized_span
            || (self.has_zero_segments && end.total_cmp(&self.total).is_eq())
        {
            self.segments.len().saturating_sub(1)
        } else {
            self.segment_at(end).map_or(0, |(index, _)| index)
        };
        let mut breaks = self
            .component_ends
            .iter()
            .copied()
            .skip_while(|&boundary| boundary <= first_index)
            .peekable();
        for (index, (segment, prefix_pair)) in self
            .segments
            .iter()
            .zip(self.prefix.array_windows::<2>())
            .enumerate()
            .skip(first_index)
            .take(last_index.saturating_sub(first_index).saturating_add(1))
        {
            if breaks.peek().is_some_and(|&boundary| boundary == index) {
                linear::push_line_piece(&mut result, &mut pieces)?;
                breaks.next();
            }
            let [segment_start, segment_end] = *prefix_pair;
            if segment_end < start {
                continue;
            }
            if segment_start > end {
                break;
            }
            let from = start.max(segment_start);
            let to = end.min(segment_end);
            if from > to {
                continue;
            }
            let length = segment_end - segment_start;
            if length == 0.0 {
                if zero_length_normalized_span || (start < segment_start && segment_start < end) {
                    push_distinct_active_position(&mut result, segment.start);
                    push_distinct_active_position(&mut result, segment.end);
                }
                if !zero_length_normalized_span && index == first_index {
                    push_distinct_active_position(&mut result, first_point);
                }
                if !zero_length_normalized_span && index == last_index {
                    push_distinct_active_position(&mut result, last_point);
                }
                continue;
            }
            if from < to {
                self.segments.append_embedded_interval(
                    index,
                    metric,
                    length,
                    (from - segment_start) / length,
                    (to - segment_start) / length,
                    &mut result,
                )?;
            } else {
                if index == first_index {
                    push_distinct_active_position(&mut result, first_point);
                }
                if index == last_index {
                    push_distinct_active_position(&mut result, last_point);
                }
            }
        }

        linear::push_line_piece(&mut result, &mut pieces)?;
        if pieces.is_empty() {
            return Ok(Shape::Point(
                self.interpolate_route_position(start, false, metric)?,
            ));
        }
        linear::assemble_line_pieces(pieces, self.first.axes())
    }
}
