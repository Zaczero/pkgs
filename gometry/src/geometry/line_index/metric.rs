use super::{
    ChartEdge, ChartEdgePart, ChartMetric, Point, Result, Segment, lerp_point, point_distance,
    point_segment_distance_and_projection, push_distinct_active_position,
};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum InterpolationProvenance {
    Independent,
    Embedded,
}

/// Per-segment measurement for the linear-referencing engine.
pub(crate) trait SegmentMetric {
    /// Length of the segment `start`–`end` in this metric.
    fn admitted_length(&self, start: Point, end: Point) -> Result<f64>;
    /// The point at an arclength fraction, with spelling selected by its
    /// output context.
    fn interpolate(
        &self,
        start: Point,
        end: Point,
        length: f64,
        fraction: f64,
        provenance: InterpolationProvenance,
    ) -> Result<Point>;
    /// Place an explicit M fraction on the source edge.
    fn interpolate_measure(
        &self,
        start: Point,
        end: Point,
        fraction: f64,
        provenance: InterpolationProvenance,
    ) -> Result<Point> {
        let length = self.admitted_length(start, end)?;
        self.interpolate(start, end, length, fraction, provenance)
    }
    fn interpolate_prepared(
        &self,
        part: &ChartEdgePart,
        length: f64,
        fraction: f64,
        provenance: InterpolationProvenance,
    ) -> Result<Point> {
        self.interpolate(part.start, part.end, length, fraction, provenance)
    }

    #[expect(
        clippy::float_cmp,
        reason = "substring boundaries at exact prefix endpoints preserve authentic source points"
    )]
    fn append_embedded_interval(
        &self,
        start: Point,
        end: Point,
        length: f64,
        from_fraction: f64,
        to_fraction: f64,
        output: &mut Vec<Point>,
    ) -> Result<()> {
        let from = if from_fraction == 0.0 {
            start
        } else if from_fraction == 1.0 {
            end
        } else {
            self.interpolate(
                start,
                end,
                length,
                from_fraction,
                InterpolationProvenance::Embedded,
            )?
        };
        let to = if to_fraction == 0.0 {
            start
        } else if to_fraction == 1.0 {
            end
        } else {
            self.interpolate(
                start,
                end,
                length,
                to_fraction,
                InterpolationProvenance::Embedded,
            )?
        };
        push_distinct_active_position(output, from);
        push_distinct_active_position(output, to);
        Ok(())
    }

    fn append_embedded_prepared_interval(
        &self,
        part: &ChartEdgePart,
        length: f64,
        from_fraction: f64,
        to_fraction: f64,
        output: &mut Vec<Point>,
    ) -> Result<()> {
        self.append_embedded_interval(
            part.start,
            part.end,
            length,
            from_fraction,
            to_fraction,
            output,
        )
    }
}

/// A source metric that retains edge-length scale before binary64 rounding.
pub(crate) trait RetainedSegmentMetric: SegmentMetric {
    /// Preserve the evaluated physical length's scale through prefix reduction.
    /// This carrier does not certify the numerical integral.
    fn admitted_exact_length(
        &self,
        start: Point,
        end: Point,
    ) -> Result<crate::geometry::ExactDyadic>;
}

/// Planar (coordinate-unit) metric.
pub(crate) struct PlanarMetric;

/// Spherical source arcs measured on the selected geographic spheroid.
pub(crate) struct SphericalSegmentMetric<'a> {
    /// Physical measuring spheroid used to place source stations.
    pub(crate) metric: &'a crate::crs::GeodesicMetric,
    /// Source-coordinate interpretation, independent of the measuring surface.
    pub(crate) frame: crate::geographic::GeographicFrame,
}

/// Literal geographic source edges measured on the selected spheroid.
pub(crate) struct LiteralSegmentMetric<'a> {
    /// Physical measuring spheroid used to place source stations.
    pub(crate) metric: &'a crate::crs::GeodesicMetric,
    /// Native geographic axes used by the literal source coordinates.
    pub(crate) frame: crate::geographic::GeographicFrame,
}

impl SegmentMetric for LiteralSegmentMetric<'_> {
    fn admitted_length(&self, start: Point, end: Point) -> Result<f64> {
        crate::geometry::round_nonnegative_distance(self.admitted_exact_length(start, end)?)
    }

    fn interpolate_measure(
        &self,
        start: Point,
        end: Point,
        fraction: f64,
        _provenance: InterpolationProvenance,
    ) -> Result<Point> {
        // Planar source attributes are affine in the source coordinate
        // parameter, independently of the physical measuring surface.
        Ok(lerp_point(start, end, fraction))
    }

    #[expect(
        clippy::float_cmp,
        reason = "source endpoint fractions preserve their original records"
    )]
    fn interpolate(
        &self,
        start: Point,
        end: Point,
        _length: f64,
        fraction: f64,
        _provenance: InterpolationProvenance,
    ) -> Result<Point> {
        if fraction == 0.0 {
            return Ok(start);
        }
        if fraction == 1.0 {
            return Ok(end);
        }
        let stations =
            crate::crs::LiteralPathStations::new(&self.metric.geodesic, self.frame, start, end)?;
        let parameter = stations.parameter_at_fraction(fraction)?;
        let position = stations.point_at_parameter(parameter);
        Ok(lerp_point(start, end, parameter).with_xy_raw(position.x, position.y))
    }
}

impl RetainedSegmentMetric for LiteralSegmentMetric<'_> {
    fn admitted_exact_length(
        &self,
        start: Point,
        end: Point,
    ) -> Result<crate::geometry::ExactDyadic> {
        let source = [start, end];
        let path = crate::geographic::PlanarGeographicPath::from_admitted(self.frame, &source);
        self.metric.literal_path_length(path)
    }
}

impl SegmentMetric for SphericalSegmentMetric<'_> {
    fn admitted_length(&self, start: Point, end: Point) -> Result<f64> {
        crate::geometry::round_nonnegative_distance(self.admitted_exact_length(start, end)?)
    }

    #[expect(
        clippy::float_cmp,
        reason = "source endpoint fractions preserve their original records"
    )]
    fn interpolate_measure(
        &self,
        start: Point,
        end: Point,
        fraction: f64,
        _provenance: InterpolationProvenance,
    ) -> Result<Point> {
        if fraction == 0.0 {
            return Ok(start);
        }
        if fraction == 1.0 {
            return Ok(end);
        }
        let source = self.metric.source_ordinate_metric()?;
        let source = source.as_ref().unwrap_or(self.metric);
        let position = match crate::geographic::NormalArc::from_admitted(self.frame, &[start, end])?
        {
            Some(arc) => {
                let parameter = crate::crs::normal_arc_parameter_at_fraction(
                    &arc,
                    &source.geodesic,
                    self.frame,
                    fraction,
                )?;
                arc.point_at_parameter(self.frame, [start, end], parameter)?
            },
            None => self
                .frame
                .canonical_computed_point(start.to_xy())
                .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?,
        };
        Ok(lerp_point(start, end, fraction).with_xy_raw(position.x, position.y))
    }

    #[expect(
        clippy::float_cmp,
        reason = "source endpoint fractions preserve their original records"
    )]
    fn interpolate(
        &self,
        start: Point,
        end: Point,
        _length: f64,
        fraction: f64,
        _provenance: InterpolationProvenance,
    ) -> Result<Point> {
        if fraction == 0.0 {
            return Ok(start);
        }
        if fraction == 1.0 {
            return Ok(end);
        }
        let (position, source_fraction) =
            match crate::geographic::NormalArc::from_admitted(self.frame, &[start, end])? {
                Some(arc) => {
                    let parameter = crate::crs::normal_arc_parameter_at_fraction(
                        &arc,
                        &self.metric.geodesic,
                        self.frame,
                        fraction,
                    )?;
                    let carries_ordinates = (start.z().is_some() && end.z().is_some())
                        || (start.m().is_some() && end.m().is_some());
                    let source_fraction = if self.metric.sphere.is_none() || !carries_ordinates {
                        fraction
                    } else {
                        let source = self
                            .metric
                            .source_ordinate_metric()?
                            .expect("a selected sphere differs from the source metric");
                        let from_end = parameter > 0.5;
                        let relative = if from_end { 1.0 - parameter } else { parameter };
                        let ratio = source.normal_arc_arclength_ratio(&arc, relative, from_end)?;
                        if from_end {
                            1.0 - relative * ratio
                        } else {
                            relative * ratio
                        }
                    };
                    (
                        arc.point_at_parameter(self.frame, [start, end], parameter)?,
                        source_fraction,
                    )
                },
                None => (
                    self.frame
                        .canonical_computed_point(start.to_xy())
                        .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?,
                    fraction,
                ),
            };
        Ok(lerp_point(start, end, source_fraction).with_xy_raw(position.x, position.y))
    }
}

impl RetainedSegmentMetric for SphericalSegmentMetric<'_> {
    fn admitted_exact_length(
        &self,
        start: Point,
        end: Point,
    ) -> Result<crate::geometry::ExactDyadic> {
        let Some(arc) = crate::geographic::NormalArc::from_admitted(self.frame, &[start, end])?
        else {
            return Ok(crate::geometry::ExactDyadic::zero());
        };
        self.metric.normal_arc_length(&arc)
    }
}

impl SegmentMetric for PlanarMetric {
    fn admitted_length(&self, start: Point, end: Point) -> Result<f64> {
        // The guarded sqrt form: a libm `hypot` per segment is the dominant
        // cost of the cold prefix build (38% of `line_interpolate_point` in
        // profile), and lengths are measurement arithmetic.
        Ok(point_distance(start, end))
    }

    fn interpolate(
        &self,
        start: Point,
        end: Point,
        _length: f64,
        fraction: f64,
        _provenance: InterpolationProvenance,
    ) -> Result<Point> {
        Ok(lerp_point(start, end, fraction))
    }
}

impl PlanarMetric {
    pub(crate) fn locate_with_measure(
        &self,
        probe: Point,
        start: Point,
        end: Point,
        _length: f64,
        _best: f64,
        _scratch: &mut (),
    ) -> Result<Option<(f64, f64)>> {
        let (distance, projection) = point_segment_distance_and_projection(probe.xy(), Segment {
            start: start.into(),
            end: end.into(),
        })?;
        // Keep the certified projection ratio until measure interpolation;
        // converting a subnormal ratio to along-distance and back loses it.
        Ok(Some((
            distance,
            projection.interpolate_point(start, end)?.m().unwrap_or(0.0),
        )))
    }
}

impl<M: ChartMetric> SegmentMetric for M {
    fn admitted_length(&self, start: Point, end: Point) -> Result<f64> {
        let edge = self.chart_edge(start, end)?;
        self.chart_edge_length(&edge)
    }

    fn interpolate(
        &self,
        start: Point,
        end: Point,
        length: f64,
        fraction: f64,
        provenance: InterpolationProvenance,
    ) -> Result<Point> {
        let edge = self.chart_edge(start, end)?;
        interpolate_chart_edge(self, start, end, &edge, length, fraction, provenance)
    }

    fn interpolate_prepared(
        &self,
        part: &ChartEdgePart,
        length: f64,
        fraction: f64,
        provenance: InterpolationProvenance,
    ) -> Result<Point> {
        interpolate_chart_edge(
            self, part.start, part.end, &part.edge, length, fraction, provenance,
        )
    }

    fn append_embedded_interval(
        &self,
        start: Point,
        end: Point,
        length: f64,
        from_fraction: f64,
        to_fraction: f64,
        output: &mut Vec<Point>,
    ) -> Result<()> {
        let edge = self.chart_edge(start, end)?;
        append_chart_embedded_interval(
            self,
            start,
            end,
            &edge,
            length,
            from_fraction,
            to_fraction,
            output,
        )
    }

    fn append_embedded_prepared_interval(
        &self,
        part: &ChartEdgePart,
        length: f64,
        from_fraction: f64,
        to_fraction: f64,
        output: &mut Vec<Point>,
    ) -> Result<()> {
        append_chart_embedded_interval(
            self,
            part.start,
            part.end,
            &part.edge,
            length,
            from_fraction,
            to_fraction,
            output,
        )
    }
}

#[expect(
    clippy::float_cmp,
    reason = "substring endpoints at exact source parameters preserve authentic vertices"
)]
fn append_chart_embedded_interval<M: ChartMetric>(
    metric: &M,
    start: Point,
    end: Point,
    edge: &ChartEdge,
    length: f64,
    from_fraction: f64,
    to_fraction: f64,
    output: &mut Vec<Point>,
) -> Result<()> {
    let parameter_at = |fraction: f64| {
        if fraction == 0.0 {
            Ok(0.0)
        } else if fraction == 1.0 {
            Ok(1.0)
        } else {
            metric.chart_edge_locate_t(edge, length * fraction, length)
        }
    };

    let from = parameter_at(from_fraction)?;
    let to = parameter_at(to_fraction)?;
    edge.publish_source_interval(
        start,
        end,
        from,
        to,
        |parameter| metric.chart_edge_witness(start, end, edge, parameter, Some(length)),
        |_, point, _| {
            push_distinct_active_position(output, point);
            Ok(())
        },
        "line_substring",
    )?;
    Ok(())
}

// Zero physical length retains an explicitly selected measure fraction.
fn interpolate_chart_edge(
    metric: &impl ChartMetric,
    start: Point,
    end: Point,
    edge: &ChartEdge,
    length: f64,
    fraction: f64,
    provenance: InterpolationProvenance,
) -> Result<Point> {
    // An M station can select an interior record even when the source edge has
    // zero physical length. Preserve that measure fraction rather than
    // converting it to a zero distance and losing its Z/M position.
    let (parameter, point) = if length == 0.0 {
        let point =
            metric.chart_edge_witness(start.to_xy(), end.to_xy(), edge, fraction, Some(length))?;
        (
            fraction,
            lerp_point(start, end, fraction).with_xy_raw(point.x, point.y),
        )
    } else {
        let parameter = metric.chart_edge_locate_t(edge, length * fraction, length)?;
        let point = metric.chart_edge_witness(start, end, edge, parameter, Some(length))?;
        (parameter, point)
    };
    if provenance == InterpolationProvenance::Independent {
        return Ok(point);
    }
    edge.source_sheet_point(start, end, parameter, point)
}
