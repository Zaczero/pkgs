//! Model-owned proximity edits over immutable original edges.
//!
//! A selected metric measures candidates; exact source positions, retained edge
//! branches and source-field requests continue to use the value's own Space.
//! Snap, cut positioning and repeated-point pruning share these operations.

use crate::crs::{
    ChartEdge, GeodesicMetric, NormalDistanceCurve, PointEdgeScratch, ResolvedMetric,
};
use crate::error::Result;
use crate::geographic::retained_exact::edges::{
    retained_source_coordinates, retained_source_parameter, retained_source_parameter_exact,
};
use crate::geometry::constructive::{normal_source_contains_ray, normal_source_ray_order};
use crate::geometry::distance::{original_affine_cover, original_literal_nearest};
use crate::geometry::ordinates::{
    RequestRowInput, RootCatalog, RootId, RootRequest, RootSourceData, SourceParameterUncertainty,
    resolve_request_rows,
};
use crate::geometry::segments::projection::segment_projection;
use crate::geometry::topology::spherical_site;
use crate::geometry::{
    ChartMetric as _, ExactRational, GeodesicMetric as _, GeometryErrorKind, MOrdinate,
    NearestDistanceBounds, Point, PointEdgeQuery, PointEdgeQueryResult, Segment, SourceArcContext,
    TopologyDomain, ZOrdinate, point_distance, point_on_segment, same_point,
};
use crate::work::Unmetered;

mod prune;
mod shape;
mod snap;
mod split;
#[cfg(test)]
mod tests;
/// A location on one original edge. Numerical minimizers never acquire exact
/// source-record provenance merely because their parameter rounds to zero or one.
#[derive(Clone)]
pub(crate) struct SourcePosition {
    /// Normalized original affine or angular parameter, retaining exact ratios.
    pub(crate) parameter: ExactRational,
    /// The parameter is an exact construction rather than a numerical inverse.
    pub(crate) exact: bool,
    /// Authenticated model incidence, separate from its unqualified angular
    /// inverse. Never populated by a numerical nearest-point estimate.
    incidence: Option<Point>,
}

impl SourcePosition {
    const fn endpoint(end: bool) -> Self {
        Self {
            parameter: if end {
                ExactRational::one()
            } else {
                ExactRational::zero()
            },
            exact: true,
            incidence: None,
        }
    }

    /// Rebase an endpoint assembly location onto the following original edge.
    /// A numerical inverse remains unqualified even if its parameter rounds
    /// to one; assembly must not turn it into a known source-record request.
    const fn following_start(&self) -> Self {
        Self {
            parameter: ExactRational::zero(),
            exact: self.exact,
            incidence: self.incidence,
        }
    }
}

/// Original edge interpretation; preparation does not node or select membership.
enum Curve {
    /// Literal coordinate-plane edge, including geographic longitude sheets.
    Planar,
    /// Periodic affine longitude/latitude edge with its directed native lift.
    Chart(ChartEdge),
    /// Original minor normal arc; `None` is a constant path.
    Spherical(Option<NormalDistanceCurve>),
}

/// One immutable source edge and its prepared model curve.
pub(crate) struct OriginalEdge {
    source: [Point; 2],
    domain: TopologyDomain,
    curve: Curve,
}

/// Equality in the represented model, independently of physical distance.
pub(crate) fn same_position(domain: TopologyDomain, a: Point, b: Point) -> bool {
    match domain {
        TopologyDomain::Cartesian => same_point(a, b),
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => {
            frame.quotient_vertex(a.x, a.y) == frame.quotient_vertex(b.x, b.y)
        },
    }
}

/// Candidate distance in resolved output units. Periodic aliases are physical
/// zero even for literal Planar inputs, without making them one model position.
pub(crate) fn distance(metric: &ResolvedMetric, a: Point, b: Point) -> Result<f64> {
    match metric {
        ResolvedMetric::Planar { to_metre } => Ok(point_distance(a, b) * to_metre.get()),
        ResolvedMetric::Geodesic(metric) => {
            if same_position(TopologyDomain::Chart(metric.frame), a, b) {
                return Ok(0.0);
            }
            let distance = metric.segment_length(a, b);
            if distance.is_nan() {
                return Err(crate::crs::CrsError::invalid(
                    "proximity distance is not representable",
                ));
            }
            Ok(distance)
        },
    }
}

/// Threshold comparison preserves the coordinate metric's exact squared key.
pub(crate) fn near(metric: &ResolvedMetric, a: Point, b: Point, limit: f64) -> Result<bool> {
    match metric {
        ResolvedMetric::Planar { to_metre } => {
            crate::geometry::point_segment_exact_distance_key(a.xy(), Segment {
                start: b.xy(),
                end: b.xy(),
            })
            .within_scaled_distance(limit, to_metre.get())
        },
        ResolvedMetric::Geodesic(_) => Ok(distance(metric, a, b)? <= limit),
    }
}

impl OriginalEdge {
    /// Physical cover of the complete original curve, used only to nominate
    /// reference candidates. It neither locates a cut nor selects a witness.
    fn physical_cover(&self, metric: &GeodesicMetric) -> Result<(Point, f64)> {
        match &self.curve {
            Curve::Planar | Curve::Chart(_) => {
                original_affine_cover(metric, self.source, matches!(self.curve, Curve::Chart(_)))
            },
            Curve::Spherical(Some(curve)) => {
                let unit = geographiclib_rs::Geodesic::new(1.0, metric.geodesic.f);
                crate::crs::NormalDistanceSection::original(curve, &unit)?
                    .physical_patch_cover(metric, [0.0, 1.0])
            },
            Curve::Spherical(None) => Ok((self.source[0], 0.0)),
        }
    }

    /// An authenticated site takes precedence over its rounded inverse.
    /// Without one, this classifies the numerical assembly location only;
    /// source-field qualification remains independently owned by `exact`.
    fn is_start(&self, position: &SourcePosition) -> bool {
        position.incidence.map_or_else(
            || position.parameter.is_zero(),
            |point| same_position(self.domain, self.source[0], point),
        )
    }

    fn is_end(&self, position: &SourcePosition) -> bool {
        position.incidence.map_or_else(
            || position.parameter.is_one(),
            |point| same_position(self.domain, self.source[1], point),
        )
    }

    /// Compare original cut positions without turning an unqualified normal
    /// inverse into exact identity or ordering evidence.
    fn compare_positions(
        &self,
        first: &SourcePosition,
        second: &SourcePosition,
    ) -> Result<std::cmp::Ordering> {
        match &self.curve {
            Curve::Planar | Curve::Chart(_) => first.parameter.try_cmp(&second.parameter),
            Curve::Spherical(None) => Ok(std::cmp::Ordering::Equal),
            Curve::Spherical(Some(_)) => {
                let TopologyDomain::Spherical(frame) = self.domain else {
                    unreachable!()
                };
                let a = self.xy(first)?;
                let b = self.xy(second)?;
                let endpoints = [
                    spherical_site(frame, self.source[0])?.ray,
                    spherical_site(frame, self.source[1])?.ray,
                ];
                let order = normal_source_ray_order(endpoints, [
                    spherical_site(frame, a)?.ray,
                    spherical_site(frame, b)?.ray,
                ])?;
                if order.is_eq()
                    && !(same_position(self.domain, a, b)
                        && (first.parameter == second.parameter
                            || first.incidence.is_some() && second.incidence.is_some()))
                {
                    return Err(GeometryErrorKind::unrepresentable_output(
                        "proximity source positions",
                    ));
                }
                Ok(order)
            },
        }
    }

    /// Prepare admitted original endpoints under their stored curve model.
    pub(crate) fn new(source: [Point; 2], domain: TopologyDomain) -> Result<Self> {
        let curve = match domain {
            TopologyDomain::Cartesian => Curve::Planar,
            TopologyDomain::Chart(frame) => {
                Curve::Chart(ChartEdge::new(source[0], source[1], frame)?)
            },
            TopologyDomain::Spherical(frame) => {
                Curve::Spherical(NormalDistanceCurve::new(frame, source)?)
            },
        };
        Ok(Self {
            source,
            domain,
            curve,
        })
    }

    /// Find an exact incidence on this original edge, preferring source records.
    /// A constant path has one stationary visit, at its entry.
    pub(crate) fn position(&self, point: Point) -> Result<Option<SourcePosition>> {
        if same_position(self.domain, self.source[0], point) {
            return Ok(Some(SourcePosition::endpoint(false)));
        }
        if same_position(self.domain, self.source[1], point) {
            return Ok(Some(SourcePosition::endpoint(true)));
        }
        let parameter = match &self.curve {
            Curve::Planar => {
                let segment = Segment {
                    start: self.source[0].xy(),
                    end: self.source[1].xy(),
                };
                if !point_on_segment(point.xy(), segment.start, segment.end) {
                    return Ok(None);
                }
                segment_projection(point.xy(), segment)?.exact_fraction()?
            },
            Curve::Chart(edge) => {
                let TopologyDomain::Chart(frame) = self.domain else {
                    unreachable!()
                };
                let Some(parameter) = retained_source_parameter(
                    frame,
                    edge.retained_displacement(),
                    [self.source[0].y, self.source[1].y],
                    point,
                )?
                else {
                    return Ok(None);
                };
                parameter
            },
            Curve::Spherical(Some(curve)) => {
                let TopologyDomain::Spherical(frame) = self.domain else {
                    unreachable!()
                };
                let rays = self
                    .source
                    .map(|point| spherical_site(frame, point).map(|site| site.ray));
                let [a, b] = rays;
                let p = spherical_site(frame, point)?.ray;
                if !normal_source_contains_ray(p, [a?, b?])? {
                    return Ok(None);
                }
                return Ok(Some(SourcePosition {
                    parameter: curve.arc().project_native_unqualified(
                        frame,
                        self.source,
                        point,
                        [0.0, 1.0],
                    )?,
                    exact: false,
                    incidence: Some(point.to_xy()),
                }));
            },
            Curve::Spherical(None) => return Ok(None),
        };
        Ok(Some(SourcePosition {
            parameter,
            exact: true,
            incidence: None,
        }))
    }

    /// Every other visit is tested at the original selected position, without
    /// rounding a planar or Chart construction through a published XY witness.
    pub(crate) fn affine_visit(
        &self,
        chosen: &Self,
        position: &SourcePosition,
    ) -> Result<Option<SourcePosition>> {
        match (&self.curve, &chosen.curve) {
            (Curve::Planar, Curve::Planar) => {
                let point = chosen.exact_coordinates(&position.parameter)?;
                let start = self.source[0];
                let end = self.source[1];
                let (start, end, coordinate) =
                    if crate::geometry::same_topological_coordinate(start.x, end.x) {
                        (start.y, end.y, &point[1])
                    } else {
                        (start.x, end.x, &point[0])
                    };
                let start = ExactRational::from_f64(start);
                let delta = ExactRational::from_f64(end).try_subtract(&start)?;
                let t = if delta.is_zero() {
                    ExactRational::zero()
                } else {
                    coordinate.try_subtract(&start)?.try_quotient(&delta)?
                };
                if t.try_cmp(&ExactRational::zero())?.is_lt()
                    || t.try_cmp(&ExactRational::one())?.is_gt()
                {
                    return Ok(None);
                }
                let own = self.exact_coordinates(&t)?;
                Ok(
                    (own[0].try_cmp(&point[0])?.is_eq() && own[1].try_cmp(&point[1])?.is_eq())
                        .then_some(SourcePosition {
                            parameter: t,
                            exact: position.exact,
                            incidence: None,
                        }),
                )
            },
            (Curve::Chart(edge), Curve::Chart(_)) => {
                let TopologyDomain::Chart(frame) = self.domain else {
                    unreachable!()
                };
                Ok(retained_source_parameter_exact(
                    frame,
                    edge.retained_displacement(),
                    [self.source[0].y, self.source[1].y],
                    &chosen.exact_coordinates(&position.parameter)?,
                )?
                .map(|parameter| SourcePosition {
                    parameter,
                    exact: position.exact,
                    incidence: None,
                }))
            },
            _ => unreachable!("affine visits use one Cartesian or Chart source model"),
        }
    }

    fn exact_coordinates(&self, parameter: &ExactRational) -> Result<[ExactRational; 2]> {
        match &self.curve {
            Curve::Chart(edge) => {
                let TopologyDomain::Chart(frame) = self.domain else {
                    unreachable!()
                };
                retained_source_coordinates(
                    frame,
                    edge.retained_displacement(),
                    [self.source[0].y, self.source[1].y],
                    parameter,
                )
            },
            Curve::Planar => {
                let at = |a, b| {
                    let a = ExactRational::from_f64(a);
                    a.try_add(
                        &ExactRational::from_f64(b)
                            .try_subtract(&a)?
                            .try_product(parameter)?,
                    )
                };
                Ok([
                    at(self.source[0].x, self.source[1].x)?,
                    at(self.source[0].y, self.source[1].y)?,
                ])
            },
            Curve::Spherical(_) => unreachable!("normal positions use angular source parameters"),
        }
    }

    fn xy(&self, position: &SourcePosition) -> Result<Point> {
        if let Some(point) = position.incidence {
            return Ok(point);
        }
        let t = position.parameter.round()?.clamp(0.0, 1.0);
        match &self.curve {
            Curve::Planar => {
                let [x, y] = self.exact_coordinates(&position.parameter)?;
                Ok(Point::new_raw_xy(x.round()?, y.round()?))
            },
            Curve::Chart(edge) => {
                edge.source_sheet_point(self.source[0], self.source[1], t, edge.chart_position(t)?)
            },
            Curve::Spherical(Some(curve)) => curve.point_at_parameter(t),
            Curve::Spherical(None) => Ok(self.source[0].to_xy()),
        }
    }

    /// Append an original interval, retaining its Chart bank on serialization.
    /// Extra source samples are owned by the existing retained-interval publisher.
    fn append_interval(
        &self,
        from: &SourcePosition,
        to: &SourcePosition,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        output: &mut Vec<Point>,
    ) -> Result<()> {
        let start = self.point(from, context)?;
        if output.is_empty() {
            output.push(start);
        }
        let Curve::Chart(edge) = &self.curve else {
            output.push(self.point(to, context)?);
            return Ok(());
        };
        let low = from.parameter.round()?.clamp(0.0, 1.0);
        let high = to.parameter.round()?.clamp(0.0, 1.0);
        let mut first = true;
        edge.publish_source_interval(
            self.source[0],
            self.source[1],
            low,
            high,
            |t| edge.chart_position(t),
            |t, xy, _| {
                if first {
                    first = false;
                    return Ok(());
                }
                let position = if t.to_bits() == high.to_bits() {
                    to.clone()
                } else {
                    SourcePosition {
                        parameter: ExactRational::from_f64(t),
                        exact: false,
                        incidence: None,
                    }
                };
                let point = self.point(&position, context)?;
                output.push(point.with_xy_raw(xy.x, xy.y));
                Ok(())
            },
            "split",
        )
    }

    /// Position one cutter by the shared physical minimizer, retaining the
    /// original parameter rather than projecting an emitted witness again.
    pub(crate) fn nearest(
        &self,
        point: Point,
        metric: &ResolvedMetric,
        scratch: &mut PointEdgeScratch,
    ) -> Result<(NearestDistanceBounds, SourcePosition)> {
        if let Some(position) = self.position(point)? {
            return Ok((NearestDistanceBounds::ZERO, position));
        }
        match metric {
            ResolvedMetric::Planar { to_metre } => {
                let segment = Segment {
                    start: self.source[0].xy(),
                    end: self.source[1].xy(),
                };
                let projection = segment_projection(point.xy(), segment)?;
                let parameter = projection.exact_fraction()?;
                let projected = projection.interpolate_point(self.source[0], self.source[1])?;
                let distance = point_distance(point, projected) * to_metre.get();
                Ok((
                    NearestDistanceBounds {
                        estimate: distance,
                        lower: distance,
                        upper: distance,
                    },
                    SourcePosition {
                        parameter,
                        exact: true,
                        incidence: None,
                    },
                ))
            },
            ResolvedMetric::Geodesic(metric) => {
                if matches!(self.curve, Curve::Planar) {
                    let (bounds, parameter) =
                        original_literal_nearest(metric, self.source, point, scratch)?;
                    let (parameter, exact) = parameter.ok_or_else(|| {
                        GeometryErrorKind::unrepresentable_output("proximity positioning")
                    })?;
                    return Ok((bounds, SourcePosition {
                        parameter,
                        exact,
                        incidence: None,
                    }));
                }
                let result = match &self.curve {
                    Curve::Chart(edge) => metric.point_chart_query_with_accuracy::<true>(
                        point,
                        edge,
                        f64::INFINITY,
                        None,
                        scratch,
                    )?,
                    Curve::Spherical(Some(curve)) => metric.point_normal_arc_query(
                        point,
                        curve,
                        PointEdgeQuery::Locate {
                            cutoff: f64::INFINITY,
                        },
                        scratch,
                    )?,
                    Curve::Spherical(None) => {
                        let d = metric.segment_length(point, self.source[0]);
                        return Ok((
                            NearestDistanceBounds {
                                estimate: d,
                                lower: d,
                                upper: d,
                            },
                            SourcePosition::endpoint(false),
                        ));
                    },
                    Curve::Planar => unreachable!(),
                };
                let PointEdgeQueryResult::Minimum(minimum) = result else {
                    return Err(GeometryErrorKind::unrepresentable_output(
                        "proximity positioning",
                    ));
                };
                Ok((
                    NearestDistanceBounds {
                        estimate: minimum.distance,
                        lower: minimum.lower_bound,
                        upper: minimum.distance,
                    },
                    match minimum.origin {
                        crate::geometry::PointEdgeSampleOrigin::Start => {
                            SourcePosition::endpoint(false)
                        },
                        crate::geometry::PointEdgeSampleOrigin::End => {
                            SourcePosition::endpoint(true)
                        },
                        crate::geometry::PointEdgeSampleOrigin::Interior => SourcePosition {
                            parameter: ExactRational::from_f64(minimum.parameter),
                            exact: false,
                            incidence: None,
                        },
                    },
                ))
            },
        }
    }

    /// Emit the position with fields from this original edge, under the original
    /// source-field metric. Reference ordinates never participate.
    pub(crate) fn point(
        &self,
        position: &SourcePosition,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
    ) -> Result<Point> {
        let parameter = &position.parameter;
        if position.exact && parameter.is_zero() {
            return Ok(self.source[0]);
        }
        if position.exact && parameter.is_one() {
            return Ok(self.source[1]);
        }
        let xy = self.xy(position)?;
        if !self.source[0].axes().has_z() && !self.source[0].axes().has_m() {
            return Ok(xy.to_xy());
        }
        let root = RootId::from_index(0);
        let request = if position.exact {
            RootRequest::new_with_work(root, parameter.clone(), &mut Unmetered)?
        } else {
            RootRequest::projected_with_work(
                root,
                parameter.clone(),
                SourceParameterUncertainty::Unqualified,
                &mut Unmetered,
            )?
        };
        let ordinates = resolve_request_rows(
            &[RequestRowInput {
                axes: self.source[0].axes(),
                requests: vec![request],
            }],
            self,
            context.metric_access(),
            &mut Unmetered,
        )?
        .pop()
        .expect("one original-edge field request has one result");
        Ok(Point::new_raw_axes(
            xy.x,
            xy.y,
            ZOrdinate(ordinates.z.value()),
            MOrdinate(ordinates.m.value()),
        ))
    }
}

impl RootCatalog for OriginalEdge {
    fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
        if root.index() != 0 {
            return None;
        }
        Some(match &self.curve {
            Curve::Planar => RootSourceData::PlanarEdge(self.source),
            Curve::Chart(edge) => {
                let TopologyDomain::Chart(frame) = &self.domain else {
                    unreachable!()
                };
                RootSourceData::ChartEdge {
                    frame,
                    points: self.source,
                    longitude: Some(edge.retained_displacement()),
                }
            },
            Curve::Spherical(_) => {
                let TopologyDomain::Spherical(frame) = &self.domain else {
                    unreachable!()
                };
                RootSourceData::SphericalEdge {
                    frame,
                    points: self.source,
                }
            },
        })
    }
}
