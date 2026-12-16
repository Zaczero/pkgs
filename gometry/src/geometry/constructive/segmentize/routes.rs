use super::chart::Chart;
use super::output::{OutputColumns, SegmentSourceEllipsoid, push_interpolated};
use super::plan::{Route, segmentize_steps};
use super::{
    CoordSeq, ExpansionBudget, GENERATED_ITEM_LIMIT, GeographicFrame, GeometryErrorKind, Point,
    Result, Segment, SegmentPlacement, Target, XY, axis_pow2_scale,
    interpolate_subdivision_ordinate, point_distance, same_point, scaled_residual, subdivide,
};
use crate::geometry::segments::projection::segment_projection;
use crate::geometry::{
    ChartMetric as _, Coordinates as _, ExactRational, ordinates, point_distance_scaled,
    point_interpolation_ratio, points_dwithin_scaled,
};

/// Plan the ideal planar piece count without allowing an overflowing endpoint
/// difference to masquerade as an already-complete segment. The common path
/// keeps the established distance arithmetic; only a non-finite distance uses
/// a common power-of-two frame, so the endpoint residual and the limit are
/// compared in the same scaled units without forming an overflowing length.
#[cfg(test)]
pub(super) fn planar_segmentize_steps(segment: Segment, max_segment_length: f64) -> usize {
    if !max_segment_length.is_finite() || max_segment_length <= 0.0 {
        return 1;
    }
    let length = point_distance(segment.start, segment.end);
    planar_segmentize_steps_from_length(segment, length, max_segment_length)
}

fn planar_segmentize_steps_from_length(
    segment: Segment,
    length: f64,
    max_segment_length: f64,
) -> usize {
    if !max_segment_length.is_finite() || max_segment_length <= 0.0 {
        return 1;
    }
    if length.is_finite() {
        return segmentize_steps(length, max_segment_length);
    }

    let maximum = segment
        .start
        .x
        .abs()
        .max(segment.start.y.abs())
        .max(segment.end.x.abs())
        .max(segment.end.y.abs());
    let scale = axis_pow2_scale(maximum);
    let dx = scaled_residual(segment.end.x, segment.start.x, scale);
    let dy = scaled_residual(segment.end.y, segment.start.y, scale);
    let scaled_limit = max_segment_length * scale;
    let ratio = if scaled_limit > 0.0 {
        dx.hypot(dy) / scaled_limit
    } else {
        f64::INFINITY
    };
    let pieces = ratio.ceil();
    // A huge quotient must not wrap to a small step count, which would admit
    // output beyond the shared 16M generated-work budget.
    if !pieces.is_finite() || pieces > (GENERATED_ITEM_LIMIT + 1) as f64 {
        // The sink charges inserted vertices (`pieces - 1`), so its sentinel
        // must remain one past that limit rather than merely one past pieces.
        GENERATED_ITEM_LIMIT + 2
    } else {
        pieces.max(1.0) as usize
    }
}

#[derive(Clone, Copy)]
pub(super) struct DirectedLength {
    bearing: f64,
    length: f64,
    longitude_delta_native: f64,
}

pub(super) struct Planar;

pub(super) const fn point_from_xy(point: XY) -> Point {
    Point::new_raw_xy(point.x, point.y)
}

/// Geodesic and rhumb paths are defined by their endpoints, so an explicit
/// full-turn chart edge spans no longitude here; only the chart route reads it
/// as a circle.
fn lifted_longitude_delta(frame: GeographicFrame, segment: Segment) -> f64 {
    let axis = frame.longitude();
    axis.shortest_alias_step(segment.start.x, segment.end.x)
        .expect("geographic subdivision received admitted coordinates")
        .delta(axis)
}

impl Route for Planar {
    type Solution = ();

    fn solve(&self, segment: Segment, target: Target) -> Result<(f64, Self::Solution)> {
        let length = match target {
            Target::MaxLength(max_length) if max_length.is_finite() && max_length > 0.0 => {
                point_distance(segment.start, segment.end)
            },
            Target::MaxLength(_) | Target::Fraction(_) => 0.0,
        };
        Ok((length, ()))
    }

    fn splittable(&self, segment: Segment, _length: f64) -> bool {
        !same_point(segment.start, segment.end)
    }

    fn pieces(&self, segment: Segment, length: f64, max_length: f64) -> Result<usize> {
        Ok(planar_segmentize_steps_from_length(
            segment, length, max_length,
        ))
    }

    fn interior(
        &mut self,
        segment: Segment,
        (): Self::Solution,
        pieces: usize,
        source: &CoordSeq,
        source_segment: usize,
        output: &mut OutputColumns,
        _budget: &ExpansionBudget,
        _planned_generated: usize,
        _refined_generated: &mut usize,
    ) -> Result<()> {
        push_interpolated(&mut output.xs, segment.start.x, segment.end.x, pieces);
        push_interpolated(&mut output.ys, segment.start.y, segment.end.y, pieces);
        output.push_ordinates(source, source_segment, pieces);
        Ok(())
    }

    fn measure(&self, segment: Segment) -> Result<f64> {
        Ok(point_distance(segment.start, segment.end))
    }
}

pub(super) struct PlanarScaled(pub(super) f64);

impl Route for PlanarScaled {
    type Solution = ();

    fn solve(&self, segment: Segment, _target: Target) -> Result<(f64, Self::Solution)> {
        Ok((self.measure(segment)?, ()))
    }

    fn splittable(&self, segment: Segment, _length: f64) -> bool {
        !same_point(segment.start, segment.end)
    }

    fn pieces(&self, segment: Segment, _length: f64, max_length: f64) -> Result<usize> {
        if self.within_limit(segment, 0.0, max_length)? {
            return Ok(1);
        }
        let ratio = point_interpolation_ratio(segment.start, segment.end, max_length, self.0)?;
        let pieces = (1.0 / ratio).ceil();
        if !pieces.is_finite() || pieces > (GENERATED_ITEM_LIMIT + 1) as f64 {
            Ok(GENERATED_ITEM_LIMIT + 2)
        } else {
            Ok((pieces as usize).max(2))
        }
    }

    fn within_limit(&self, segment: Segment, _length: f64, max_length: f64) -> Result<bool> {
        points_dwithin_scaled(segment.start, segment.end, max_length, self.0)
    }

    fn interior(
        &mut self,
        segment: Segment,
        (): Self::Solution,
        pieces: usize,
        source: &CoordSeq,
        source_segment: usize,
        output: &mut OutputColumns,
        budget: &ExpansionBudget,
        planned_generated: usize,
        refined_generated: &mut usize,
    ) -> Result<()> {
        Planar.interior(
            segment,
            (),
            pieces,
            source,
            source_segment,
            output,
            budget,
            planned_generated,
            refined_generated,
        )
    }

    fn measure(&self, segment: Segment) -> Result<f64> {
        point_distance_scaled(segment.start, segment.end, self.0)
    }
}

pub(super) struct GeodesicRoute<'a> {
    pub(super) geodesic: &'a geographiclib_rs::Geodesic,
    pub(super) frame: GeographicFrame,
    pub(super) source: RouteSource<'a>,
}

/// Original edge model and source ellipsoid used to resolve route-sample attributes.
#[derive(Clone, Copy)]
pub(super) struct RouteSource<'a> {
    pub(super) domain: crate::geometry::TopologyDomain,
    pub(super) measuring: &'a geographiclib_rs::Geodesic,
    pub(super) original: Option<&'a SegmentSourceEllipsoid>,
}

/// One admitted original edge, reused to project all samples from that edge.
enum RouteSourceCurve {
    /// Coordinate-plane edge.
    Cartesian(Segment),
    /// Retained straight edge in a geographic chart.
    Chart(GeographicFrame, crate::crs::ChartEdge),
    /// Retained normal-sphere arc, absent for a collapsed edge.
    Spherical(GeographicFrame, Option<crate::crs::NormalDistanceCurve>),
}

impl RouteSource<'_> {
    fn append_ordinates(
        self,
        source: &CoordSeq,
        source_segment: usize,
        output: &mut OutputColumns,
        first: usize,
    ) -> Result<()> {
        let axes = source.axes();
        if (!axes.has_z() && !axes.has_m()) || first == output.xs.len() {
            return Ok(());
        }
        let records = [
            source.nth_coord(source_segment),
            source.nth_coord(source_segment.wrapping_add(1)),
        ];
        let xs = output
            .xs
            .get(first..)
            .expect("route output starts in its X column");
        let ys = output
            .ys
            .get(first..)
            .expect("route output starts in its Y column");
        let mut scratch = crate::crs::PointEdgeScratch::new();
        let mut root = ordinates::RootMetricState::default();
        let mut work = crate::work::Unmetered;
        let curve = match self.domain {
            crate::geometry::TopologyDomain::Cartesian => RouteSourceCurve::Cartesian(Segment {
                start: records[0].xy(),
                end: records[1].xy(),
            }),
            crate::geometry::TopologyDomain::Chart(frame) => RouteSourceCurve::Chart(
                frame,
                crate::crs::ChartEdge::new(records[0], records[1], frame)?,
            ),
            crate::geometry::TopologyDomain::Spherical(frame) => RouteSourceCurve::Spherical(
                frame,
                crate::crs::NormalDistanceCurve::new(frame, records)?,
            ),
        };
        let geodesic = self
            .original
            .map(SegmentSourceEllipsoid::get)
            .transpose()?
            .unwrap_or(self.measuring);
        for (&x, &y) in xs.iter().zip(ys) {
            let point = Point::new_raw_xy(x, y);
            let ordinates = match &curve {
                RouteSourceCurve::Cartesian(segment) => {
                    let projection = segment_projection(point.xy(), *segment)?;
                    let projected = projection.interpolate_point(records[0], records[1])?;
                    (projected.z(), projected.m())
                },
                RouteSourceCurve::Chart(frame, _) | RouteSourceCurve::Spherical(frame, _) => {
                    let frame = *frame;
                    let metric =
                        crate::crs::EllipsoidMetric::for_geodesic_at_frame(geodesic, 0, frame);
                    let query = crate::geometry::PointEdgeQuery::Locate {
                        cutoff: f64::INFINITY,
                    };
                    let parameter = |answer| match answer {
                        crate::geometry::PointEdgeQueryResult::Minimum(minimum) => {
                            Ok(minimum.field_clock())
                        },
                        crate::geometry::PointEdgeQueryResult::Excluded
                        | crate::geometry::PointEdgeQueryResult::Within { .. }
                        | crate::geometry::PointEdgeQueryResult::Contact
                        | crate::geometry::PointEdgeQueryResult::OutsideZero { .. }
                        | crate::geometry::PointEdgeQueryResult::Outside { .. }
                        | crate::geometry::PointEdgeQueryResult::Unresolved { .. } => {
                            Err(GeometryErrorKind::message("source edge projection failed"))
                        },
                    };
                    let (parameter, source_curve) = match &curve {
                        RouteSourceCurve::Chart(_, edge) => {
                            let answer =
                                metric.point_edge_query(point, edge, 0.0, query, &mut scratch)?;
                            (parameter(answer)?, ordinates::SourceArcCurve::Chart {
                                frame,
                                longitude: edge.retained_displacement(),
                            })
                        },
                        RouteSourceCurve::Spherical(_, arc) => {
                            let source_parameter = if let Some(curve) = arc {
                                parameter(metric.point_normal_arc_query(
                                    point,
                                    curve,
                                    query,
                                    &mut scratch,
                                )?)?
                            } else {
                                ExactRational::zero()
                            };
                            (source_parameter, ordinates::SourceArcCurve::Spherical {
                                frame,
                            })
                        },
                        RouteSourceCurve::Cartesian(_) => unreachable!(),
                    };
                    let request = crate::geometry::ordinates::SourceArcRequest::evaluated(
                        &records,
                        axes,
                        &parameter,
                        || Ok(source_curve),
                    )?;
                    let mut fraction = None;
                    let values = ordinates::source_arc_ordinates(
                        &request,
                        || Ok(&metric),
                        &mut root,
                        &mut fraction,
                        &mut work,
                    )?;
                    (values.z.value(), values.m.value())
                },
            };
            if let Some(zs) = &mut output.zs {
                zs.push(ordinates.0.expect("source and output both carry Z"));
            }
            if let Some(ms) = &mut output.ms {
                ms.push(ordinates.1.expect("source and output both carry M"));
            }
        }
        Ok(())
    }
}

/// Subdivide the admitted normal-sphere arc without replacing it by a geodesic.
pub(super) struct Spherical<'a> {
    pub(super) geodesic: &'a geographiclib_rs::Geodesic,
    pub(super) frame: GeographicFrame,
    pub(super) source_geodesic: Option<&'a SegmentSourceEllipsoid>,
}

/// Literal longitude/latitude travel retains its complete source longitude span.
pub(super) struct Literal<'a> {
    pub(super) geodesic: &'a geographiclib_rs::Geodesic,
    pub(super) frame: GeographicFrame,
}

impl Route for Literal<'_> {
    type Solution = ();

    fn solve(&self, segment: Segment, _target: Target) -> Result<(f64, ())> {
        Ok((self.measure(segment)?, ()))
    }

    fn measure(&self, segment: Segment) -> Result<f64> {
        let source = [point_from_xy(segment.start), point_from_xy(segment.end)];
        let metric =
            crate::crs::EllipsoidMetric::for_geodesic_at_frame(self.geodesic, 0, self.frame);
        let path = crate::geographic::PlanarGeographicPath::from_admitted(self.frame, &source);
        ExactRational::from_dyadic(metric.literal_path_length(path)?).round()
    }

    fn pieces(&self, _segment: Segment, length: f64, max_length: f64) -> Result<usize> {
        if length.is_infinite() && max_length.is_finite() && max_length > 0.0 {
            return Ok(GENERATED_ITEM_LIMIT + 2);
        }
        Ok(segmentize_steps(length, max_length))
    }

    fn interior(
        &mut self,
        segment: Segment,
        (): (),
        pieces: usize,
        source: &CoordSeq,
        source_segment: usize,
        output: &mut OutputColumns,
        _budget: &ExpansionBudget,
        _planned_generated: usize,
        _refined_generated: &mut usize,
    ) -> Result<()> {
        let stations = crate::crs::LiteralPathStations::new(
            self.geodesic,
            self.frame,
            point_from_xy(segment.start),
            point_from_xy(segment.end),
        )?;
        let start = source.nth_coord(source_segment);
        let end = source.nth_coord(source_segment.wrapping_add(1));
        for step in 1..pieces {
            let fraction = step as f64 / pieces as f64;
            let parameter = stations.parameter_at_fraction(fraction)?;
            let point = stations.point_at_parameter(parameter);
            output.xs.push(point.x);
            output.ys.push(point.y);
            if output.zs.is_some() || output.ms.is_some() {
                let attributes = crate::geometry::lerp_point(start, end, parameter);
                if let Some(zs) = &mut output.zs {
                    zs.push(attributes.z().expect("source and output both carry Z"));
                }
                if let Some(ms) = &mut output.ms {
                    ms.push(attributes.m().expect("source and output both carry M"));
                }
            }
        }
        Ok(())
    }
}

impl Route for Spherical<'_> {
    type Solution = ();

    fn solve(&self, segment: Segment, _target: Target) -> Result<(f64, ())> {
        Ok((self.measure(segment)?, ()))
    }

    fn measure(&self, segment: Segment) -> Result<f64> {
        let source = [point_from_xy(segment.start), point_from_xy(segment.end)];
        let Some(arc) = crate::geographic::NormalArc::from_admitted(self.frame, &source)? else {
            return Ok(0.0);
        };
        let metric =
            crate::crs::EllipsoidMetric::for_geodesic_at_frame(self.geodesic, 0, self.frame);
        ExactRational::from_dyadic(metric.normal_arc_length(&arc)?).round()
    }

    fn interior(
        &mut self,
        segment: Segment,
        (): (),
        pieces: usize,
        source: &CoordSeq,
        source_segment: usize,
        output: &mut OutputColumns,
        _budget: &ExpansionBudget,
        _planned_generated: usize,
        _refined_generated: &mut usize,
    ) -> Result<()> {
        let records = [point_from_xy(segment.start), point_from_xy(segment.end)];
        let Some(arc) = crate::geographic::NormalArc::from_admitted(self.frame, &records)? else {
            return Ok(());
        };
        let source_metric = self
            .source_geodesic
            .filter(|_| source.axes().has_z() || source.axes().has_m())
            .map(SegmentSourceEllipsoid::get)
            .transpose()?
            .map(|geodesic| {
                crate::crs::EllipsoidMetric::for_geodesic_at_frame(geodesic, 0, self.frame)
            });
        let source_records = [
            source.nth_coord(source_segment),
            source.nth_coord(source_segment.wrapping_add(1)),
        ];
        let mut root = ordinates::RootMetricState::default();
        let mut work = crate::work::Unmetered;
        for step in 1..pieces {
            let fraction = step as f64 / pieces as f64;
            let parameter = crate::crs::normal_arc_parameter_at_fraction(
                &arc,
                self.geodesic,
                self.frame,
                fraction,
            )?;
            let point = arc.point_at_parameter(self.frame, records, parameter)?;
            if let Some(metric) = &source_metric {
                let parameter = ExactRational::from_f64(parameter);
                let request = crate::geometry::ordinates::SourceArcRequest::evaluated(
                    &source_records,
                    source.axes(),
                    &parameter,
                    || Ok(ordinates::SourceArcCurve::Spherical { frame: self.frame }),
                )?;
                let mut fraction = None;
                let ordinates = ordinates::source_arc_ordinates(
                    &request,
                    || Ok(metric),
                    &mut root,
                    &mut fraction,
                    &mut work,
                )?;
                output.push_point(Point::new_axes(
                    point.x,
                    point.y,
                    crate::geometry::ZOrdinate(ordinates.z.value()),
                    crate::geometry::MOrdinate(ordinates.m.value()),
                )?)?;
            } else {
                output.xs.push(point.x);
                output.ys.push(point.y);
            }
        }
        if source_metric.is_none() {
            output.push_ordinates(source, source_segment, pieces);
        }
        Ok(())
    }
}

pub(super) struct Rhumb<'a> {
    pub(super) metric: &'a crate::crs::GeodesicMetric,
    pub(super) source: RouteSource<'a>,
}

impl Route for GeodesicRoute<'_> {
    type Solution = DirectedLength;

    fn solve(&self, segment: Segment, _target: Target) -> Result<(f64, Self::Solution)> {
        let start = self
            .frame
            .to_geodesic_point(point_from_xy(segment.start))
            .expect("geographic subdivision received admitted coordinates");
        let end = self
            .frame
            .to_geodesic_point(point_from_xy(segment.end))
            .expect("geographic subdivision received admitted coordinates");
        let longitude_delta_native = lifted_longitude_delta(self.frame, segment);
        let route = crate::crs::checked_geodesic_route(self.geodesic, start, end)?;
        Ok((route.length, DirectedLength {
            bearing: route.azimuth,
            length: route.length,
            longitude_delta_native,
        }))
    }

    fn interior(
        &mut self,
        segment: Segment,
        solution: Self::Solution,
        pieces: usize,
        source: &CoordSeq,
        source_segment: usize,
        output: &mut OutputColumns,
        _budget: &ExpansionBudget,
        _planned_generated: usize,
        _refined_generated: &mut usize,
    ) -> Result<()> {
        let start = self
            .frame
            .to_geodesic_point(point_from_xy(segment.start))
            .expect("geographic subdivision received admitted coordinates");
        let end = self
            .frame
            .to_geodesic_point(point_from_xy(segment.end))
            .expect("geographic subdivision received admitted coordinates");
        let first = output.xs.len();
        emit_geodesic_plan(
            self.geodesic,
            self.frame,
            segment,
            start,
            end,
            solution,
            pieces,
            &mut output.xs,
            &mut output.ys,
        )?;
        self.source
            .append_ordinates(source, source_segment, output, first)
    }

    fn measure(&self, segment: Segment) -> Result<f64> {
        let start = self
            .frame
            .to_geodesic_point(point_from_xy(segment.start))
            .expect("geographic verification received admitted coordinates");
        let end = self
            .frame
            .to_geodesic_point(point_from_xy(segment.end))
            .expect("geographic verification received admitted coordinates");
        Ok(crate::crs::checked_geodesic_route(self.geodesic, start, end)?.length)
    }
}

impl Route for Rhumb<'_> {
    type Solution = DirectedLength;

    fn solve(&self, segment: Segment, _target: Target) -> Result<(f64, Self::Solution)> {
        let start = self
            .metric
            .frame
            .to_geodesic_point(point_from_xy(segment.start))
            .expect("rhumb subdivision received admitted coordinates");
        let end = self
            .metric
            .frame
            .to_geodesic_point(point_from_xy(segment.end))
            .expect("rhumb subdivision received admitted coordinates");
        let length =
            crate::crs::distance_rhumb_metric(self.metric, start.x, start.y, end.x, end.y)?;
        let bearing =
            crate::crs::rhumb_bearing_metric(self.metric, start.x, start.y, end.x, end.y)?;
        Ok((length, DirectedLength {
            bearing,
            length,
            longitude_delta_native: lifted_longitude_delta(self.metric.frame, segment),
        }))
    }

    fn interior(
        &mut self,
        segment: Segment,
        solution: Self::Solution,
        pieces: usize,
        source: &CoordSeq,
        source_segment: usize,
        output: &mut OutputColumns,
        _budget: &ExpansionBudget,
        _planned_generated: usize,
        _refined_generated: &mut usize,
    ) -> Result<()> {
        let start = self
            .metric
            .frame
            .to_geodesic_point(point_from_xy(segment.start))
            .expect("rhumb subdivision received admitted coordinates");
        let end = self
            .metric
            .frame
            .to_geodesic_point(point_from_xy(segment.end))
            .expect("rhumb subdivision received admitted coordinates");
        let departure = crate::crs::rhumb_departure_longitude(start.x, start.y, end.x, end.y);
        let lifted_end = segment.start.x + solution.longitude_delta_native;
        let first = output.xs.len();
        for step in 1..pieces {
            let fraction = step as f64 / pieces as f64;
            let Some((longitude, latitude)) = crate::crs::rhumb_destination_metric(
                self.metric,
                departure,
                start.y,
                solution.bearing,
                solution.length * fraction,
            )?
            else {
                return Err(GeometryErrorKind::message(
                    "rhumb subdivision calculation crosses a pole",
                ));
            };
            let lifted_reference =
                interpolate_subdivision_ordinate(segment.start.x, lifted_end, fraction);
            let point = self
                .metric
                .frame
                .point_from_geodesic_in_lifted_chart(
                    Point::new_raw_xy(longitude, latitude),
                    lifted_reference,
                )
                .expect("rhumb subdivision produced a finite coordinate");
            if !(point.x.is_finite() && point.y.is_finite()) {
                return Err(GeometryErrorKind::message(
                    "rhumb subdivision calculation produced a non-finite coordinate",
                ));
            }
            output.xs.push(point.x);
            output.ys.push(point.y);
        }
        self.source
            .append_ordinates(source, source_segment, output, first)
    }

    fn measure(&self, segment: Segment) -> Result<f64> {
        let start = self
            .metric
            .frame
            .to_geodesic_point(point_from_xy(segment.start))
            .expect("rhumb verification received admitted coordinates");
        let end = self
            .metric
            .frame
            .to_geodesic_point(point_from_xy(segment.end))
            .expect("rhumb verification received admitted coordinates");
        crate::crs::distance_rhumb_metric(self.metric, start.x, start.y, end.x, end.y)
    }
}

pub(super) fn subdivide_placed(
    points: &CoordSeq,
    placement: &SegmentPlacement<'_>,
    target: Target,
    budget: &mut ExpansionBudget,
) -> Result<CoordSeq> {
    match placement {
        SegmentPlacement::Planar => {
            let mut route = Planar;
            subdivide(&mut route, points, target, budget)
        },
        SegmentPlacement::PlanarScaled(scale) => {
            let mut route = PlanarScaled(*scale);
            subdivide(&mut route, points, target, budget)
        },
        SegmentPlacement::Chart(geodesic, frame, source_geodesic) => {
            let mut route = Chart {
                geodesic,
                frame: *frame,
                source_geodesic: *source_geodesic,
            };
            subdivide(&mut route, points, target, budget)
        },
        SegmentPlacement::Literal(geodesic, frame) => {
            let mut route = Literal {
                geodesic,
                frame: *frame,
            };
            subdivide(&mut route, points, target, budget)
        },
        SegmentPlacement::Spherical(geodesic, frame, source_geodesic) => {
            let mut route = Spherical {
                geodesic,
                frame: *frame,
                source_geodesic: *source_geodesic,
            };
            subdivide(&mut route, points, target, budget)
        },
        SegmentPlacement::Geodesic(geodesic, frame, domain, source_geodesic) => {
            let mut route = GeodesicRoute {
                geodesic,
                frame: *frame,
                source: RouteSource {
                    domain: *domain,
                    measuring: geodesic,
                    original: *source_geodesic,
                },
            };
            subdivide(&mut route, points, target, budget)
        },
        SegmentPlacement::Rhumb(metric, domain, source_geodesic) => {
            let mut route = Rhumb {
                metric,
                source: RouteSource {
                    domain: *domain,
                    measuring: &metric.geodesic,
                    original: *source_geodesic,
                },
            };
            subdivide(&mut route, points, target, budget)
        },
    }
}

fn emit_geodesic_plan(
    geodesic: &geographiclib_rs::Geodesic,
    frame: GeographicFrame,
    segment: Segment,
    start: Point,
    end: Point,
    solution: DirectedLength,
    pieces: usize,
    xs: &mut Vec<f64>,
    ys: &mut Vec<f64>,
) -> Result<()> {
    let line = (start.x, start.y, solution.bearing, solution.length);
    let equatorial = start.y == 0.0 && end.y == 0.0 && (end.x - start.x).abs() < 180.0;
    let lifted_end = segment.start.x + solution.longitude_delta_native;
    for step in 1..pieces {
        let fraction = step as f64 / pieces as f64;
        let (mut longitude, mut latitude) = if equatorial {
            (
                interpolate_subdivision_ordinate(start.x, end.x, fraction),
                0.0,
            )
        } else {
            let info = crate::crs::geodesic_interpolate_on_line(geodesic, line, fraction)?;
            (info.longitude, info.latitude)
        };
        let lifted_reference =
            interpolate_subdivision_ordinate(segment.start.x, lifted_end, fraction);
        let point = frame
            .point_from_geodesic_in_lifted_chart(
                Point::new_raw_xy(longitude, latitude),
                lifted_reference,
            )
            .expect("geographic subdivision produced a finite coordinate");
        (longitude, latitude) = (point.x, point.y);
        if !(longitude.is_finite() && latitude.is_finite()) {
            return Err(GeometryErrorKind::message(
                "geodesic subdivision calculation produced a non-finite coordinate",
            ));
        }
        xs.push(longitude);
        ys.push(latitude);
    }
    Ok(())
}
