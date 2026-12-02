//! Original source-curve samples for model-aware coordinate construction.
//!
//! XY sampling follows the source model and retains its original parameter.
//! Z/M are evaluated separately, only for samples selected for publication,
//! on the source CRS ellipsoid rather than on a target chord or metric override.

use crate::error::Result;
use crate::geographic::{GeographicFrame, NormalArc};
use crate::geometry::ordinates::{
    RootMetricState, RootSourceData, SourceArcRequest, source_arc_ordinates,
    source_ordinate_values_at_fraction,
};
use crate::geometry::segments::interpolation;
use crate::geometry::{
    ChartMetric, ExactRational, MOrdinate, Point, SourceArcContext, SourceArcMetricAccess,
    TopologyDomain, ZOrdinate, interpolate_f64,
};
use crate::work::Unmetered;

mod approximation;
mod coordinate_bounds;
pub(in crate::geometry) use coordinate_bounds::{
    convex_coordinate_range, finite_box, parameter_interval,
};
mod poles;
pub(crate) use approximation::{
    MappedCurveSample, MappedIntervalProbe, MappedSourceInterval, approximate_mapped_interval_xy,
    mapped_coordinate_floor, try_approximate_mapped_interval, try_approximate_mapped_interval_xy,
};

/// A directed original edge and the state shared by its attribute evaluations.
pub(crate) struct SourceCurve<'access, 'metric, M: ChartMetric> {
    source: [Point; 2],
    curve: SourceCurveGeometry,
    metric_access: Option<&'access SourceArcMetricAccess<'access, 'metric, M>>,
    metric_state: RootMetricState,
}

enum SourceCurveGeometry {
    Point,
    Planar,
    Chart(crate::crs::ChartEdge),
    Spherical {
        frame: GeographicFrame,
        arc: Option<NormalArc>,
    },
}

impl<'access, 'metric, M: ChartMetric + 'metric> SourceCurve<'access, 'metric, M> {
    /// Bind admitted source records to their curve interpretation and source
    /// metric authority. The context and metric must remain valid for this
    /// original edge while its cached arclength state is reused.
    pub(crate) fn new(
        source: [Point; 2],
        context: SourceArcContext<'access, 'metric, M>,
    ) -> Result<Self> {
        match context.domain() {
            TopologyDomain::Cartesian => {
                Self::from_root(RootSourceData::PlanarEdge(source), context.metric_access())
            },
            TopologyDomain::Chart(frame) => Self::from_root(
                RootSourceData::ChartEdge {
                    frame: &frame,
                    points: source,
                    longitude: None,
                },
                context.metric_access(),
            ),
            TopologyDomain::Spherical(frame) => Self::from_root(
                RootSourceData::SphericalEdge {
                    frame: &frame,
                    points: source,
                },
                context.metric_access(),
            ),
        }
    }

    /// Borrow the retained Chart owner when Chart is this curve's actual model.
    ///
    /// Intrinsic metric queries reuse its admitted branch and parameters rather
    /// than constructing a different curve from sampled endpoints.
    pub(crate) const fn chart_edge(&self) -> Option<&crate::crs::ChartEdge> {
        match &self.curve {
            SourceCurveGeometry::Chart(edge) => Some(edge),
            SourceCurveGeometry::Point
            | SourceCurveGeometry::Planar
            | SourceCurveGeometry::Spherical { .. } => None,
        }
    }

    /// Bind an original catalog root without resetting its retained chart branch.
    ///
    /// Frames and endpoint records are copied into this operation-local sampler;
    /// only the optional metric authority is borrowed. Point roots retain their
    /// literal field values and remain distinct from zero-length original edges.
    pub(crate) fn from_root(
        root: RootSourceData<'_>,
        metric_access: Option<&'access SourceArcMetricAccess<'access, 'metric, M>>,
    ) -> Result<Self> {
        let (source, curve) = match root {
            RootSourceData::Point(point) => ([point; 2], SourceCurveGeometry::Point),
            RootSourceData::PlanarEdge(points) => (points, SourceCurveGeometry::Planar),
            RootSourceData::ChartEdge {
                frame,
                points,
                longitude,
            } => {
                let edge = match longitude {
                    Some(longitude) => crate::crs::ChartEdge::from_retained(
                        points[0], points[1], *frame, longitude,
                    )?,
                    None => crate::crs::ChartEdge::new(points[0], points[1], *frame)?,
                };
                (points, SourceCurveGeometry::Chart(edge))
            },
            RootSourceData::SphericalEdge { frame, points } => {
                (points, SourceCurveGeometry::Spherical {
                    frame: *frame,
                    arc: NormalArc::from_admitted(*frame, &points)?,
                })
            },
        };
        Ok(Self {
            source,
            curve,
            metric_access,
            metric_state: RootMetricState::default(),
        })
    }

    /// Evaluate XY at a chosen original parameter in `[0, 1]`.
    ///
    /// The returned point contains XY only. Endpoints retain their literal
    /// source coordinate spelling; an interior Chart sample stays on the
    /// retained source sheet. This chosen parameter is not a projected
    /// parameter or a claim about the accuracy of a nearest-point search.
    #[expect(
        clippy::float_cmp,
        reason = "zero and one identify the original endpoint records"
    )]
    pub(crate) fn sample_xy(&self, parameter: f64) -> Result<Point> {
        debug_assert!((0.0..=1.0).contains(&parameter));
        if parameter == 0.0 {
            return Ok(self.source[0].to_xy());
        }
        if parameter == 1.0 {
            return Ok(self.source[1].to_xy());
        }
        let point = match &self.curve {
            SourceCurveGeometry::Point | SourceCurveGeometry::Spherical { arc: None, .. } => {
                self.source[0]
            },
            SourceCurveGeometry::Planar => Point::new_raw_xy(
                interpolate_f64(self.source[0].x, self.source[1].x, parameter),
                interpolate_f64(self.source[0].y, self.source[1].y, parameter),
            ),
            SourceCurveGeometry::Chart(edge) => {
                let point = edge.chart_position(parameter)?;
                edge.source_sheet_point(self.source[0], self.source[1], parameter, point)?
            },
            SourceCurveGeometry::Spherical {
                frame,
                arc: Some(arc),
            } => arc.point_at_parameter(*frame, self.source, parameter)?,
        };
        Ok(point.to_xy())
    }

    /// Straight unaliased Chart endpoints in the authored source sheet.
    /// Seam, pole, half-turn and nonliteral endpoint spellings keep their
    /// ordinary sampler instead of borrowing a rectangular affine clock.
    pub(crate) fn ordinary_chart_ends(&self) -> Result<Option<[[ExactRational; 2]; 2]>> {
        let SourceCurveGeometry::Chart(edge) = &self.curve else {
            return Ok(None);
        };
        let [a, b] = self.source;
        let bounds = crate::geometry::Bounds::new_raw(
            a.x.min(b.x),
            a.y.min(b.y),
            a.x.max(b.x),
            a.y.max(b.y),
        );
        if !edge.frame().bounds_certify_ordinary_support(bounds) {
            return Ok(None);
        }
        let ends = self
            .source
            .map(|point| [point.x, point.y].map(ExactRational::from_f64));
        for (point, fraction) in ends.iter().zip([0, 1]) {
            let native =
                edge.exact_chart_position(&crate::geometry::ExactDyadic::from_i64(fraction))?;
            if native.map(ExactRational::from_dyadic) != *point {
                return Ok(None);
            }
        }
        Ok(Some(ends))
    }

    /// Preserve available native lineage at an original parameter in `[0,1]`.
    ///
    /// Planar, ordinary Chart and spherical coordinate-circle coordinates stay rational
    /// until their coordinate executor needs a scalar record. Point roots remain
    /// constant. Other angular roots retain their native sampler/parameter floor;
    /// returning rationals does not certify those observed curve evaluations.
    pub(crate) fn sample_exact_xy(&self, parameter: &ExactRational) -> Result<[ExactRational; 2]> {
        if let SourceCurveGeometry::Spherical { frame, .. } = &self.curve
            && (super::same_topological_coordinate(self.source[0].x, self.source[1].x)
                || (self.source[0].y == 0.0 && self.source[1].y == 0.0))
            && let Some(station) = NormalArc::axis_sample(*frame, self.source, parameter)?
            && let Some(coordinates) = station.native_ordinary_coordinates()?
        {
            return Ok(coordinates);
        }
        if let Some(ends) = self.ordinary_chart_ends()? {
            return interpolation::interpolate_rational_segment(&ends, parameter);
        }
        match &self.curve {
            SourceCurveGeometry::Planar => interpolation::interpolate_rational_segment(
                &self.source.map(|point| {
                    [
                        ExactRational::from_f64(point.x),
                        ExactRational::from_f64(point.y),
                    ]
                }),
                parameter,
            ),
            SourceCurveGeometry::Point
            | SourceCurveGeometry::Chart(_)
            | SourceCurveGeometry::Spherical { .. } => {
                let point = self.sample_xy(parameter.round()?)?;
                Ok([
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ])
            },
        }
    }

    /// Evaluate source Z/M at a chosen original parameter.
    ///
    /// Original endpoints retain literal values. Planar interiors use the
    /// affine coordinate fraction; Chart and Spherical interiors use the
    /// source ellipsoid's arclength. The metric callback is invoked only when
    /// geographic interior ordinates require it. This returns only one
    /// source's values; shared or collapsed output sites must retain their
    /// original root requests and resolve all contributors at publication.
    #[expect(
        clippy::float_cmp,
        reason = "zero and one identify the original endpoint records"
    )]
    pub(crate) fn sample_ordinates(&mut self, parameter: f64) -> Result<(ZOrdinate, MOrdinate)> {
        debug_assert!((0.0..=1.0).contains(&parameter));
        let [start, end] = self.source;
        if matches!(&self.curve, SourceCurveGeometry::Point) {
            return Ok((ZOrdinate(start.z()), MOrdinate(start.m())));
        }
        if parameter == 0.0 {
            return Ok((ZOrdinate(start.z()), MOrdinate(start.m())));
        }
        if parameter == 1.0 {
            return Ok((ZOrdinate(end.z()), MOrdinate(end.m())));
        }
        let axes = start.axes().union(end.axes());
        if matches!(&self.curve, SourceCurveGeometry::Planar) {
            return Ok(source_ordinate_values_at_fraction(
                start, end, axes, parameter,
            ));
        }
        let parameter = ExactRational::from_f64(parameter);
        let request = match &self.curve {
            SourceCurveGeometry::Point | SourceCurveGeometry::Planar => {
                unreachable!("handled above")
            },
            SourceCurveGeometry::Chart(edge) => {
                SourceArcRequest::new(edge.frame(), &self.source, axes, &parameter, || {
                    Ok(edge.retained_displacement())
                })?
            },
            SourceCurveGeometry::Spherical { frame, .. } => {
                SourceArcRequest::spherical(*frame, &self.source, axes, &parameter)?
            },
        };
        let metric_access = self.metric_access;
        let ordinates = source_arc_ordinates(
            &request,
            || {
                metric_access.map_or_else(
                    || {
                        Err(crate::crs::CrsError::invalid(
                            "geographic source-ordinate carry requires a CRS metric authority; no source CRS was supplied",
                        ))
                    },
                    |access| access(),
                )
            },
            &mut self.metric_state,
            &mut None,
            &mut Unmetered,
        )?;
        Ok((
            ZOrdinate(ordinates.z_value()),
            MOrdinate(ordinates.m_value()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use geographiclib_rs::{Geodesic, InverseGeodesic as _};

    use super::*;
    use crate::crs::EllipsoidMetric;

    #[test]
    fn catalog_point_root_retains_literals_without_becoming_a_collapsed_edge() {
        let point = Point::new_raw_axes(3.0, 4.0, ZOrdinate(Some(7.0)), MOrdinate(Some(-0.0)));
        let mut root = SourceCurve::<crate::crs::GeodesicMetric>::from_root(
            RootSourceData::Point(point),
            None,
        )
        .unwrap();
        assert_eq!(root.sample_xy(0.5).unwrap(), point.to_xy());
        let (z, m) = root.sample_ordinates(0.5).unwrap();
        assert_eq!(z.0, Some(7.0));
        assert_eq!(m.0.unwrap().to_bits(), (-0.0_f64).to_bits());
        let mut edge = SourceCurve::new(
            [
                Point::new_raw_axes(3.0, 4.0, ZOrdinate(Some(0.0)), MOrdinate(Some(10.0))),
                Point::new_raw_axes(3.0, 4.0, ZOrdinate(Some(100.0)), MOrdinate(Some(100.0))),
            ],
            SourceArcContext::cartesian(),
        )
        .unwrap();
        let (z, m) = edge.sample_ordinates(0.5).unwrap();
        assert_eq!(z.0, Some(50.0));
        assert_eq!(m.0, Some(55.0));
    }

    #[test]
    fn catalog_root_keeps_the_admitted_longitude_turn() {
        let frame = GeographicFrame::crs84();
        let retained = crate::crs::ChartEdge::new(
            Point::new_raw_xy(170.0, 20.0),
            Point::new_raw_xy(350.0, 20.0),
            frame,
        )
        .unwrap()
        .retained_displacement();
        let curve = SourceCurve::<crate::crs::GeodesicMetric>::from_root(
            RootSourceData::ChartEdge {
                frame: &frame,
                points: [
                    Point::new_raw_xy(170.0, 20.0),
                    Point::new_raw_xy(-10.0, 20.0),
                ],
                longitude: Some(retained),
            },
            None,
        )
        .unwrap();
        assert_eq!(curve.sample_xy(0.5).unwrap().x, 260.0);
    }

    #[test]
    fn planar_exact_parameter_reaches_the_source_record_before_scalar_narrowing() {
        let origin = 1e15;
        let source = [
            Point::new_raw_xy(origin, -2e15),
            Point::new_raw_xy(origin + 1.0, 1e15),
        ];
        let curve =
            SourceCurve::<crate::crs::GeodesicMetric>::new(source, SourceArcContext::cartesian())
                .unwrap();
        let parameter = ExactRational::from_f64(2.0)
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let [x, y] = curve.sample_exact_xy(&parameter).unwrap();
        assert_eq!(
            x,
            ExactRational::from_f64(origin).try_add(&parameter).unwrap(),
        );
        assert!(y.is_zero());
        assert_ne!(
            curve.sample_xy(parameter.round().unwrap()).unwrap().y,
            0.0,
            "rounding the parameter first moves the actual native Z-input site",
        );
    }

    #[test]
    fn planar_and_chart_samples_keep_their_original_longitude_paths() {
        let source = [
            Point::new_raw_axes(170.0, 0.0, ZOrdinate(None), MOrdinate(Some(0.0))),
            Point::new_raw_axes(-170.0, 0.0, ZOrdinate(None), MOrdinate(Some(100.0))),
        ];
        let mut planar = SourceCurve::new(source, SourceArcContext::cartesian()).unwrap();
        assert_eq!(planar.sample_xy(0.5).unwrap().x, 0.0);
        assert_eq!(planar.sample_ordinates(0.5).unwrap().1.0, Some(50.0));

        let frame = GeographicFrame::crs84();
        let geodesic = Geodesic::wgs84();
        let metric = EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let access = || Ok(&metric);
        let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
        let mut chart = SourceCurve::new(source, context).unwrap();
        assert_eq!(chart.sample_xy(0.5).unwrap().x.abs(), 180.0);
        assert_eq!(chart.sample_ordinates(0.5).unwrap().1.0, Some(50.0));
    }

    #[test]
    fn spherical_sample_attributes_follow_original_ellipsoid_arclength() {
        let source = [
            Point::new_raw_axes(0.0, 0.0, ZOrdinate(None), MOrdinate(Some(-0.0))),
            Point::new_raw_axes(0.0, 90.0, ZOrdinate(None), MOrdinate(Some(100.0))),
        ];
        let frame = GeographicFrame::crs84();
        let geodesic = Geodesic::wgs84();
        let metric = EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let access = || Ok(&metric);
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
        let mut curve = SourceCurve::new(source, context).unwrap();
        let point = curve.sample_xy(0.5).unwrap();
        approx::assert_abs_diff_eq!(point.y, 45.0, epsilon = 1.0e-12);
        let partial: f64 = geodesic.inverse(0.0, 0.0, 45.0, 0.0);
        let whole: f64 = geodesic.inverse(0.0, 0.0, 90.0, 0.0);
        let measure = curve.sample_ordinates(0.5).unwrap().1.0.unwrap();
        approx::assert_abs_diff_eq!(measure, 100.0 * partial / whole, epsilon = 1.0e-10);
        assert!((measure - 50.0).abs() > 0.01);
        assert_eq!(
            curve.sample_ordinates(0.0).unwrap().1.0.unwrap().to_bits(),
            (-0.0_f64).to_bits()
        );
    }

    #[test]
    fn geographic_xy_and_literal_endpoints_do_not_resolve_a_metric() {
        let source = [
            Point::new_raw_axes(0.0, 0.0, ZOrdinate(None), MOrdinate(Some(-0.0))),
            Point::new_raw_axes(0.0, 90.0, ZOrdinate(None), MOrdinate(Some(100.0))),
        ];
        let frame = GeographicFrame::crs84();
        let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
            TopologyDomain::Spherical(frame),
            None,
        );
        let mut curve = SourceCurve::new(source, context).unwrap();
        approx::assert_abs_diff_eq!(curve.sample_xy(0.5).unwrap().y, 45.0, epsilon = 1.0e-12);
        assert_eq!(
            curve.sample_ordinates(0.0).unwrap().1.0.unwrap().to_bits(),
            (-0.0_f64).to_bits()
        );
        let error = curve.sample_ordinates(0.5).unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Crs(crate::crs::CrsError::Message(message))
                if message.contains("source-ordinate carry requires a CRS metric authority")
        ));
    }
}
