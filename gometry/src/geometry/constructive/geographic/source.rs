//! Geographic source carriers, native restrictions and one-sided metric tangents.
//!
//! Literal paths retain their authored longitude branch, Chart edges retain the
//! admitted quotient connection, and normal arcs retain their original angles.
//! Sampling never refits a curve through an emitted prefix or divides by speed.

use super::super::metric_disk::DiskRadius;
use crate::crs::{
    ChartEdge, GeodesicMetric, LiteralContinuationCurve, NormalDistanceCurve,
    NormalDistanceSection, PointEdgeScratch, point_normal_section_query,
};
use crate::error::Result;
use crate::geographic::retained_exact::edges;
use crate::geographic::{GeographicFrame, NormalArc, PlanarGeographicPath};
use crate::geometry::clearance::ClearanceSampleBounds;
use crate::geometry::interval::PI_UPPER;
use crate::geometry::{
    ChartMetric as _, ExactDyadic, ExactRational, GeodesicMetric as _, GeometryErrorKind, Point,
    PointEdgeQuery, PointEdgeQueryResult, TopologyDomain, distance, same_point,
    same_topological_coordinate,
};
use crate::work::Unmetered;

/// Recover a directed retained principal-radius bound from a normal-ball bound.
pub(super) fn principal_radius_lower(normal_ball: f64) -> Result<DiskRadius> {
    let principal =
        DiskRadius::from_parts(normal_ball, 0)?.product((2.0 / PI_UPPER).next_down())?;
    let (significand, exponent) = principal.parts();
    DiskRadius::from_parts(significand.next_down(), exponent)
}

/// Reject a proven passage beyond a parallel's common normal focal point.
pub(super) fn reject_focal_parallel(
    radius: DiskRadius,
    bounds: ClearanceSampleBounds,
) -> Result<()> {
    if bounds.upper.is_finite()
        && radius
            .compare(DiskRadius::from_parts(bounds.upper, 0)?)
            .is_gt()
    {
        return Err(focal_continuation_error());
    }
    Ok(())
}

/// Report an excluded passage beyond a source normal family's focal point.
pub(super) fn focal_continuation_error() -> crate::error::Error {
    GeometryErrorKind::message(
        "offset_curve: continuation through a global focal family is not supported",
    )
}

/// Report an unresolved selected spherical phase near the normal focus.
pub(super) fn focal_phase_unresolved_error() -> crate::error::Error {
    GeometryErrorKind::message(
        "offset_curve: spherical focal phase is unresolved at working precision",
    )
}

/// Physical coincidence of admitted native-frame vertices, including pole gauges.
pub(super) fn same_position(frame: GeographicFrame, first: Point, last: Point) -> bool {
    same_topological_coordinate(first.y, last.y)
        && (same_topological_coordinate(first.y.abs(), frame.pole())
            || same_topological_coordinate(
                frame
                    .longitude()
                    .canonicalize(first.x)
                    .expect("admitted finite longitude")
                    .get(),
                frame
                    .longitude()
                    .canonicalize(last.x)
                    .expect("admitted finite longitude")
                    .get(),
            ))
}

/// A full longitude period has no faithful single Planar publication branch.
pub(super) fn admit_planar_longitude_span(
    endpoints: [f64; 2],
    frame: GeographicFrame,
) -> Result<()> {
    let span = ExactDyadic::from_f64(endpoints[1])
        .try_subtract(ExactDyadic::from_f64(endpoints[0]))?
        .abs();
    if !span
        .cmp(&ExactDyadic::from_f64(frame.longitude().period()))
        .is_lt()
    {
        return Err(GeometryErrorKind::message(
            "physical construction spans a full longitude period outside its Planar branch; use to_space() to select geographic geometry",
        ));
    }
    Ok(())
}

/// One admitted geometric carrier or borrowed native restriction.
///
/// Original record eligibility and fields remain with the issuing scene.
pub(super) struct Edge<'native> {
    source: [Point; 2],
    frame: GeographicFrame,
    geometry: Geometry<'native>,
}

/// Physical source interpretation, independent of the surface measuring travel.
enum Geometry<'native> {
    /// Physically constant, even when native pole/longitude aliases differ.
    Point,
    /// Straight original coordinates, including their authored longitude sheet.
    Literal,
    /// One admitted quotient connection with its retained longitude displacement.
    Chart(ChartEdge),
    /// The conditioned original arc plus its rounded angular extent in radians.
    Normal {
        curve: NormalDistanceCurve,
        extent: f64,
    },
    /// Actual selected native geometry, separate from original field metadata.
    Native {
        section: &'native NormalDistanceSection<'native>,
        endpoints: [Point; 2],
        poles: [Point; 2],
    },
}

impl<'native> Edge<'native> {
    /// Bound an affine parallel's distance to its selected normal-side pole.
    ///
    /// Every normal to one physical parallel is a meridian on the selected
    /// surface. They meet at the same pole, so continuing beyond it is a
    /// global focal-family continuation rather than a coordinate-gauge change.
    /// Equality and unresolved distance bounds remain with the collapse owner.
    pub(super) fn parallel_pole_bounds(
        &self,
        metric: &GeodesicMetric,
        sign: f64,
    ) -> Result<Option<(Point, ClearanceSampleBounds)>> {
        if !matches!(&self.geometry, Geometry::Literal | Geometry::Chart(_))
            || !same_topological_coordinate(self.source[0].y, self.source[1].y)
        {
            return Ok(None);
        }
        let [east, _] = self
            .tangent_at(metric, &ExactRational::zero(), self.source[0])?
            .expect("a nonconstant affine parallel has a tangent");
        let pole = Point::new_raw_xy(
            self.source[0].x,
            self.frame
                .pole()
                .copysign(east * sign * self.frame.latitude_orientation_sign()),
        );
        let bounds = distance::point_distance_bounds(metric, self.source[0], pole)?;
        Ok(Some((pole, bounds)))
    }

    /// Retain the actual encoded geometry and period branch of a native Q span.
    ///
    /// The issuing drawing supplies canonical native endpoints and their exact
    /// period lifts. They define this normalized geometric supply, not original
    /// field records or a shortest connection reconstructed from endpoint XY.
    pub(super) fn native_chart(
        curve: crate::geometry::NativeChartCurve,
        frame: GeographicFrame,
    ) -> Result<Self> {
        let longitude = crate::geographic::RetainedChartDisplacement::from_native_endpoints(
            curve.points.map(|point| {
                frame
                    .longitude()
                    .canonicalize(point.x)
                    .expect("an encoded native Q longitude is admitted")
            }),
            i64::from(curve.turns[1]).wrapping_sub(i64::from(curve.turns[0])),
        );
        let edge = ChartEdge::from_retained(curve.points[0], curve.points[1], frame, longitude)?;
        Ok(Self {
            source: curve.points.map(Point::to_xy),
            frame,
            geometry: if edge.is_degenerate() {
                Geometry::Point
            } else {
                Geometry::Chart(edge)
            },
        })
    }

    /// Lend an admitted native span while its actual original provider lives.
    ///
    /// Endpoints belong to the same directed native span as `section`.
    /// Literal endpoint gauges remain with those native sites. Pole proposals
    /// are comparison witnesses; the shared section query qualifies clearance.
    pub(super) fn native(
        section: &'native NormalDistanceSection<'native>,
        frame: GeographicFrame,
        endpoints: [Point; 2],
    ) -> Result<Self> {
        let normal = section.basis_normal();
        let mut poles = [Point::new_raw_xy(0.0, 0.0); 2];
        for (point, sign) in poles.iter_mut().zip([1.0, -1.0]) {
            let [x, y, z] = normal.map(|component| sign * component);
            *point = frame
                .point_from_geodesic(Point::new_raw_xy(
                    y.atan2(x).to_degrees(),
                    z.atan2(x.hypot(y)).to_degrees(),
                ))
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        }
        Ok(Self {
            source: *section.original_curve().source(),
            frame,
            geometry: Geometry::Native {
                section,
                endpoints: endpoints.map(Point::to_xy),
                poles,
            },
        })
    }

    /// Prepare a carrier after the operation admits its complete original source.
    ///
    /// Cartesian native selected spans also use this constructor: their actual
    /// geometry is the literal endpoint segment. Those XY endpoints do not grant
    /// original record identity or attribute interpolation authority.
    pub(super) fn new(
        source: [Point; 2],
        domain: TopologyDomain,
        planar_frame: GeographicFrame,
    ) -> Result<Self> {
        let frame = match domain {
            TopologyDomain::Cartesian => planar_frame,
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        };
        let geometry = match domain {
            TopologyDomain::Cartesian => {
                if same_point(source[0], source[1])
                    || (same_topological_coordinate(source[0].y, source[1].y)
                        && same_topological_coordinate(source[0].y.abs(), frame.pole()))
                {
                    Geometry::Point
                } else {
                    Geometry::Literal
                }
            },
            TopologyDomain::Chart(frame) => {
                let edge = ChartEdge::new(source[0], source[1], frame)?;
                if edge.is_degenerate() {
                    Geometry::Point
                } else {
                    Geometry::Chart(edge)
                }
            },
            TopologyDomain::Spherical(frame) => {
                if let Some(curve) = NormalDistanceCurve::new(frame, source)? {
                    let extent = ExactRational::from_dyadic(curve.arc().angle().clone()).round()?;
                    Geometry::Normal { curve, extent }
                } else {
                    Geometry::Point
                }
            },
        };
        Ok(Self {
            source,
            frame,
            geometry,
        })
    }

    /// Whether the complete original edge is physically constant.
    pub(super) const fn is_point(&self) -> bool {
        matches!(&self.geometry, Geometry::Point)
    }

    /// Whether original fractions address an affine Literal or retained Chart path.
    pub(super) const fn is_affine(&self) -> bool {
        matches!(&self.geometry, Geometry::Literal | Geometry::Chart(_))
    }

    /// Original normal-arc authority, absent for constant/literal/Chart or native sections.
    pub(super) fn normal_arc(&self) -> Option<&NormalArc> {
        self.normal_curve().map(NormalDistanceCurve::arc)
    }

    /// Borrow the original provider for geometry-only local continuation.
    pub(super) const fn normal_curve(&self) -> Option<&NormalDistanceCurve> {
        match &self.geometry {
            Geometry::Normal { curve, .. } => Some(curve),
            Geometry::Point | Geometry::Literal | Geometry::Chart(_) | Geometry::Native { .. } => {
                None
            },
        }
    }

    /// Retained Chart provider of this source carrier, including its issued branch.
    pub(super) const fn chart_curve(&self) -> Option<ChartEdge> {
        match &self.geometry {
            Geometry::Chart(edge) => Some(*edge),
            Geometry::Point
            | Geometry::Literal
            | Geometry::Normal { .. }
            | Geometry::Native { .. } => None,
        }
    }

    /// Whether this nonconstant affine carrier follows one physical meridian.
    pub(super) fn affine_meridian(&self) -> Result<bool> {
        match &self.geometry {
            Geometry::Literal => Ok(same_topological_coordinate(
                self.source[0].x,
                self.source[1].x,
            )),
            Geometry::Chart(_) => {
                Ok(self.affine_delta()?.expect("a Chart carrier is affine")[0].is_zero())
            },
            Geometry::Point | Geometry::Normal { .. } | Geometry::Native { .. } => Ok(false),
        }
    }

    /// Whether this quotient support is a point or a minor great-circle arc on a sphere.
    ///
    /// A nonconstant affine Chart path follows a great circle only along a
    /// meridian or the equator. The genuine retained displacement, including its
    /// turns, establishes the equatorial arc's minor branch.
    pub(super) fn chart_minor_spherical_support(&self) -> Result<bool> {
        if self.is_point() {
            return Ok(true);
        }
        if !matches!(&self.geometry, Geometry::Chart(_)) {
            return Ok(false);
        }
        let [longitude, _] = self
            .affine_delta()?
            .expect("an actual Chart carrier is affine");
        if longitude.is_zero() {
            return Ok(true);
        }
        if !self
            .source
            .iter()
            .all(|point| same_topological_coordinate(point.y, 0.0))
        {
            return Ok(false);
        }
        let half = self.frame.longitude().half_period();
        Ok(!longitude.try_cmp(&ExactRational::from_f64(-half))?.is_lt()
            && !longitude.try_cmp(&ExactRational::from_f64(half))?.is_gt())
    }

    /// Whether adjacent native affine supplies continue the same directed line.
    ///
    /// The caller establishes shared physical incidence. Retained Chart rates
    /// preserve seam direction; canonical endpoint subtraction would invent a
    /// reversal at a bank. This establishes geometry, not original record scope.
    pub(super) fn continues_affine(&self, next: &Self) -> Result<bool> {
        let (Some(first), Some(second)) = (self.affine_delta()?, next.affine_delta()?) else {
            return Ok(false);
        };
        let [ax, ay] = &first;
        let [bx, by] = &second;
        if !ax
            .try_product(by)?
            .try_subtract(&ay.try_product(bx)?)?
            .is_zero()
        {
            return Ok(false);
        }
        let (a, b) = if ax.is_zero() { (ay, by) } else { (ax, bx) };
        Ok(!a.is_zero()
            && a.try_cmp(&ExactRational::zero())? == b.try_cmp(&ExactRational::zero())?)
    }

    /// Exact native displacement of this actual affine carrier.
    fn affine_delta(&self) -> Result<Option<[ExactRational; 2]>> {
        let [start, end] = match &self.geometry {
            Geometry::Literal => self.source.map(|point| {
                [
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ]
            }),
            Geometry::Chart(edge) => {
                let branch = edge.retained_displacement();
                let end = edges::retained_source_coordinates(
                    self.frame,
                    branch,
                    self.source.map(|point| point.y),
                    &ExactRational::one(),
                )?;
                let start = [
                    ExactRational::from_f64(branch.endpoints()[0].get()),
                    ExactRational::from_f64(self.source[0].y),
                ];
                [start, end]
            },
            Geometry::Point | Geometry::Normal { .. } | Geometry::Native { .. } => return Ok(None),
        };
        Ok(Some([
            end[0].try_subtract(&start[0])?,
            end[1].try_subtract(&start[1])?,
        ]))
    }

    /// Prepare geometry-only continuation of an actual Literal or retained Chart path.
    ///
    /// The selected branch and original endpoint gauges remain authoritative.
    /// This supplies no extrapolated field fraction or final literal-sheet output.
    pub(super) fn literal_continuation(&self) -> Result<Option<LiteralContinuationCurve>> {
        let path = PlanarGeographicPath::from_admitted(self.frame, &self.source);
        match &self.geometry {
            Geometry::Literal => LiteralContinuationCurve::new(path),
            Geometry::Chart(edge) => {
                LiteralContinuationCurve::from_chart(path, edge.retained_displacement())
            },
            Geometry::Point | Geometry::Normal { .. } | Geometry::Native { .. } => Ok(None),
        }
    }

    /// A wide original Chart connection needs an actual intermediate branch image.
    ///
    /// This is a topology observation, not a positional-tolerance edge count.
    pub(super) fn chart_branch_needs_station(&self) -> bool {
        match &self.geometry {
            Geometry::Chart(edge) => {
                edge.retained_displacement()
                    .delta_native(self.frame.longitude())
                    .abs()
                    > self.frame.longitude().period() * 0.25
            },
            Geometry::Point
            | Geometry::Literal
            | Geometry::Normal { .. }
            | Geometry::Native { .. } => false,
        }
    }

    /// Whether the actual original Chart branch is the ambiguous half-turn.
    pub(super) fn chart_half_turn(&self) -> Result<bool> {
        let Geometry::Chart(_) = &self.geometry else {
            return Ok(false);
        };
        let [longitude, _] = self.affine_delta()?.expect("a Chart carrier is affine");
        let half = self.frame.longitude().half_period();
        Ok(longitude.try_cmp(&ExactRational::from_f64(half))?.is_eq()
            || longitude.try_cmp(&ExactRational::from_f64(-half))?.is_eq())
    }

    /// Whether midpoint partitioning bounds every original Chart span to a quarter turn.
    pub(super) fn chart_at_most_half_turn(&self) -> Result<bool> {
        let Geometry::Chart(_) = &self.geometry else {
            return Ok(false);
        };
        let [longitude, _] = self.affine_delta()?.expect("a Chart carrier is affine");
        let half = self.frame.longitude().half_period();
        Ok(!longitude.try_cmp(&ExactRational::from_f64(-half))?.is_lt()
            && !longitude.try_cmp(&ExactRational::from_f64(half))?.is_gt())
    }

    /// An oblate affine normal stays within one longitude quadrant locally.
    ///
    /// Source latitude remains strictly off the poles in one hemisphere, the
    /// retained Chart branch spans at most a half turn, and the complete
    /// symmetric normal range has travel below π/4 in principal-radius units.
    /// On the auxiliary sphere, `speed>=M|φ′|` and `Q/cos(β)=a`; therefore
    /// `|n|/cos(β)<=a|λ′/φ′|/M`. Since `ds/dσ>=b>=r_min`, the retained
    /// conservative rate/travel product establishes the positive horizontal
    /// direct-geodesic component without sampling source stations.
    pub(super) fn chart_normal_quadrant(
        &self,
        metric: &GeodesicMetric,
        radius: DiskRadius,
    ) -> Result<bool> {
        if !matches!(&self.geometry, Geometry::Chart(_)) || metric.geodesic.f < 0.0 {
            return Ok(false);
        }
        let Some(normal_ball) = crate::crs::normal_radius_lower_bound(&metric.geodesic) else {
            return Ok(false);
        };
        let principal = principal_radius_lower(normal_ball)?;
        let travel = radius.quotient_radius(principal)?;
        if !travel
            .compare(DiskRadius::from_parts(std::f64::consts::FRAC_PI_4, 0)?)
            .is_lt()
            || self
                .source
                .iter()
                .any(|point| point.y.abs() >= self.frame.pole())
            || !((self.source[0].y >= 0.0 && self.source[1].y >= 0.0)
                || (self.source[0].y <= 0.0 && self.source[1].y <= 0.0))
        {
            return Ok(false);
        }
        let [longitude, latitude] = self.affine_delta()?.expect("a Chart carrier is affine");
        let half = self.frame.longitude().half_period();
        if longitude.try_cmp(&ExactRational::from_f64(-half))?.is_lt()
            || longitude.try_cmp(&ExactRational::from_f64(half))?.is_gt()
        {
            return Ok(false);
        }
        if latitude.is_zero() {
            return Ok(false);
        }
        let longitude = longitude.try_product(&ExactRational::from_f64(
            self.frame.longitude().radians_per_unit(),
        ))?;
        let latitude = latitude.try_product(&ExactRational::from_f64(
            self.frame.latitude_radians_per_unit(),
        ))?;
        let rate = DiskRadius::from_rational_magnitude(&longitude.try_quotient(&latitude)?)?;
        let axis = DiskRadius::from_parts(metric.geodesic.a, 0)?.quotient_radius(principal)?;
        Ok(travel
            .product_radius(axis)?
            .product_radius(rate)?
            .product(4.0)?
            .compare(DiskRadius::from_parts(1.0, 0)?)
            .is_lt())
    }

    /// Publish a continued normal image on this Literal carrier's actual sheet.
    ///
    /// The provider's canonical XY is valid physical geometry, not a replacement
    /// for the original Literal longitude. Retain the original affine phase and
    /// periodic normal displacement until the final native coordinate rounds.
    pub(super) fn publish_continued_normal(
        &self,
        source_point: Point,
        normal_point: Point,
        from_end: bool,
        phase: &ExactDyadic,
        extent: &ExactDyadic,
    ) -> Result<Point> {
        if !matches!(&self.geometry, Geometry::Literal) {
            return Ok(normal_point);
        }
        let parameter =
            ExactRational::new(phase.clone(), extent.clone())?.try_add(&if from_end {
                ExactRational::one()
            } else {
                ExactRational::zero()
            })?;
        let longitude = ExactRational::from_f64(self.source[0].x).try_add(
            &ExactRational::from_dyadic(
                ExactDyadic::from_f64(self.source[1].x)
                    .try_subtract(ExactDyadic::from_f64(self.source[0].x))?,
            )
            .try_product(&parameter)?,
        )?;
        let displacement = self
            .frame
            .longitude()
            .chart_connection(source_point.x, normal_point.x)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?
            .retained();
        let [destination, _] = edges::retained_source_coordinates(
            self.frame,
            displacement,
            [source_point.y, normal_point.y],
            &ExactRational::one(),
        )?;
        let displacement = destination
            .try_subtract(&ExactRational::from_f64(displacement.endpoints()[0].get()))?;
        Ok(Point::new_raw_xy(
            longitude.try_add(&displacement)?.round()?,
            normal_point.y,
        ))
    }

    /// Evaluate carrier XY without resolving fields or changing parameter meaning.
    ///
    /// Original curves retain their original parameter; native restrictions use
    /// their own local angular parameter, not an original field inverse.
    pub(super) fn sample_xy(&self, parameter: f64) -> Result<Point> {
        let endpoints = match &self.geometry {
            Geometry::Native { endpoints, .. } => endpoints,
            Geometry::Point | Geometry::Literal | Geometry::Chart(_) | Geometry::Normal { .. } => {
                &self.source
            },
        };
        if parameter.to_bits() == 0.0_f64.to_bits() {
            return Ok(endpoints[0].to_xy());
        }
        if parameter.to_bits() == 1.0_f64.to_bits() {
            return Ok(endpoints[1].to_xy());
        }
        match &self.geometry {
            Geometry::Point => Ok(self.source[0].to_xy()),
            Geometry::Literal => PlanarGeographicPath::from_admitted(self.frame, &self.source)
                .source_position_at(&ExactRational::from_f64(parameter), &mut Unmetered),
            Geometry::Chart(edge) => edge.chart_position(parameter),
            Geometry::Normal { curve, .. } => curve.point_at_parameter(parameter),
            Geometry::Native { section, .. } => section.source_point(parameter),
        }
    }

    /// Numerical original normal-sphere direction before native publication.
    ///
    /// This is a metric sample, not a source-incidence or field certificate.
    pub(super) fn normal_direction_at(&self, parameter: f64) -> Option<[f64; 3]> {
        let Geometry::Normal { curve, extent } = &self.geometry else {
            return None;
        };
        let arc = curve.arc();
        Some(arc.differential((parameter - 0.5) * *extent).0)
    }

    /// Evaluate an original affine fraction without endpoint-relative continuation.
    ///
    /// The caller retains a fraction in [0,1]. Complete original paths can exceed
    /// a local continuation window; no fraction is narrowed before native XY.
    pub(super) fn affine_sample_at(&self, parameter: &ExactRational) -> Result<Option<Point>> {
        match &self.geometry {
            Geometry::Literal => PlanarGeographicPath::from_admitted(self.frame, &self.source)
                .source_position_at(parameter, &mut Unmetered)
                .map(Some),
            Geometry::Chart(edge) => {
                if parameter.is_zero() {
                    return Ok(Some(self.source[0].to_xy()));
                }
                if parameter.try_cmp(&ExactRational::one())?.is_eq() {
                    return Ok(Some(self.source[1].to_xy()));
                }
                let [longitude, latitude] = edges::retained_source_coordinates(
                    self.frame,
                    edge.retained_displacement(),
                    self.source.map(|point| point.y),
                    parameter,
                )?;
                let sample = edges::retained_exact_site_sample(self.frame.longitude(), &longitude)?;
                Ok(Some(Point::new_raw_xy(
                    sample.longitude.get(),
                    latitude.round()?,
                )))
            },
            Geometry::Point | Geometry::Normal { .. } | Geometry::Native { .. } => Ok(None),
        }
    }

    /// Unit physical east/north tangent on the selected measuring surface.
    ///
    /// `None` means a physically constant original edge. The Chart path uses
    /// the complete retained branch, translated in longitude to avoid fabricating
    /// an unrepresentable unwrapped endpoint. This preserves the same latitude
    /// and branch rate; longitude translation does not change an axial metric.
    /// `point` is the corresponding native position; its longitude selects the
    /// requested east/north gauge when that position is a pole.
    pub(super) fn tangent_at(
        &self,
        metric: &GeodesicMetric,
        parameter: &ExactRational,
        point: Point,
    ) -> Result<Option<[f64; 2]>> {
        match &self.geometry {
            Geometry::Point => Ok(None),
            Geometry::Native { section, .. } => {
                let tangent = section.tangent_at(metric, parameter.round()?, point)?;
                let tangent = self
                    .meridian_tangent(point, tangent)?
                    .map_or(tangent, |stable| {
                        if stable[0] * tangent[0] + stable[1] * tangent[1] < 0.0 {
                            stable.map(|component| -component)
                        } else {
                            stable
                        }
                    });
                Ok(Some(tangent))
            },
            Geometry::Literal => self.affine_tangent_in_gauge(
                parameter,
                point,
                metric.literal_path_tangent_at(
                    PlanarGeographicPath::from_admitted(self.frame, &self.source),
                    parameter,
                )?,
            ),
            Geometry::Chart(edge) => {
                let branch = [
                    Point::new_raw_xy(0.0, self.source[0].y),
                    Point::new_raw_xy(
                        edge.retained_displacement()
                            .delta_native(self.frame.longitude()),
                        self.source[1].y,
                    ),
                ];
                self.affine_tangent_in_gauge(
                    parameter,
                    point,
                    metric.literal_path_tangent_at(
                        PlanarGeographicPath::from_admitted(self.frame, &branch),
                        parameter,
                    )?,
                )
            },
            Geometry::Normal { curve, extent } => {
                let arc = curve.arc();
                let parameter = parameter.round()?;
                let tangent = if metric.spherical_radius().is_some()
                    || same_topological_coordinate(point.y.abs(), self.frame.pole())
                {
                    // At a pole both principal radii agree. Project the original
                    // 3D tangent in this actual sample's coordinate gauge.
                    normal_tangent(arc, *extent, self.frame, point, parameter)?
                } else {
                    let differential = metric.normal_arc_differential(arc, parameter)?;
                    crate::crs::sincos_degrees(differential.azimuth.to_degrees(), 0.0).into()
                };
                Ok(Some(
                    self.meridian_tangent(point, tangent)?.unwrap_or(tangent),
                ))
            },
        }
    }

    /// Express an affine tangent in the caller's gauge at the same physical pole.
    fn affine_tangent_in_gauge(
        &self,
        parameter: &ExactRational,
        point: Point,
        tangent: Option<[f64; 2]>,
    ) -> Result<Option<[f64; 2]>> {
        let Some([east, north]) = tangent else {
            return Ok(None);
        };
        if !same_topological_coordinate(point.y.abs(), self.frame.pole()) {
            return Ok(tangent);
        }
        let origin = self
            .affine_sample_at(parameter)?
            .expect("an affine tangent retains its exact original parameter");
        let origin = self
            .frame
            .to_geodesic_point(origin)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let target = self
            .frame
            .to_geodesic_point(point)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let (sine, cosine) = crate::crs::sincos_degrees(target.x - origin.x, 0.0);
        let sign = target.y.signum();
        Ok(Some([
            east * cosine + sign * north * sine,
            north * cosine - sign * east * sine,
        ]))
    }

    /// Sufficient two-sided, whole-source normal radius for an angular straight path.
    ///
    /// This bounds the complete Literal/Chart latitude interval, not curvature at
    /// a few stations. It does not establish global injectivity or pole clearance.
    /// The returned radius has the selected metric's physical length units.
    pub(super) fn literal_normal_limit(
        &self,
        metric: &GeodesicMetric,
    ) -> Result<Option<DiskRadius>> {
        self.literal_normal_limit_at_latitudes(metric, self.source.map(|point| point.y))
    }

    /// Bound an actual original or locally continued affine latitude interval.
    ///
    /// Angular-straight latitude is monotone, so the issuing planner supplies its
    /// two actual endpoint latitudes. This grants no source or field identity.
    pub(super) fn literal_normal_limit_at_latitudes(
        &self,
        metric: &GeodesicMetric,
        latitudes: [f64; 2],
    ) -> Result<Option<DiskRadius>> {
        if !matches!(&self.geometry, Geometry::Literal | Geometry::Chart(_)) {
            return Ok(None);
        }
        let Some(normal_radius) = crate::crs::normal_radius_lower_bound(&metric.geodesic) else {
            return Ok(None);
        };
        if self.affine_meridian()? {
            // A meridian has zero geodesic curvature on every selected surface
            // of revolution. Jacobi comparison keeps its normal field positive
            // for r < π/2 times the global principal-radius lower bound,
            // including its regular polar endpoints.
            return DiskRadius::from_parts(normal_radius, 0).map(Some);
        }
        let principal = principal_radius_lower(normal_radius)?;
        let mut latitude = 0.0_f64;
        for value in latitudes {
            latitude = latitude.max(
                self.frame
                    .to_geodesic_point(Point::new_raw_xy(0.0, value))
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?
                    .y
                    .abs(),
            );
        }
        let flattening = metric.geodesic.f;
        let ratio = 1.0 - flattening;
        let eccentricity = DiskRadius::from_parts(flattening.abs(), 0)?
            .product(2.0 + flattening.abs())?
            .quotient(ratio)?
            .quotient(ratio)?
            .product(3.0)?;
        let mut curvature = if latitude < 90.0 {
            let (sine, cosine) = crate::crs::sincos_degrees(latitude, 0.0);
            let parallel = DiskRadius::from_parts(sine.abs() / cosine, 0)?.product(4.0)?;
            let angular = if eccentricity.compare(parallel).is_gt() {
                eccentricity
            } else {
                parallel
            };
            Some(
                angular
                    .product(ratio.max(1.0))?
                    .quotient(metric.geodesic.a)?,
            )
        } else {
            None
        };
        // For unit tangent (E,N), M=a*c/D^(3/2), Q=a*cos(phi)/sqrt(D),
        // angular straight paths have
        // kg = E*(N²*M'/M² + (1+N²)*sin(phi)/Q).
        // Here c=(1-f)² and D=1-(1-c)*sin²(phi). Thus |a*kg| is at most
        // sqrt(max(1,c))*max(3*|1-c|/c, 4*|tan(phi)|).
        // The f*(2+|f|) numerator also bounds prolate eccentricity without
        // overflowing its square. Only retained scales multiply below.
        if metric.geodesic.f >= 0.0
            && match curvature {
                Some(bound) => bound
                    .product_radius(principal)?
                    .compare(DiskRadius::from_parts(1.0, 0)?)
                    .is_gt(),
                None => true,
            }
        {
            let [longitude, latitude] = self.affine_delta()?.expect("an affine carrier has rates");
            if !latitude.is_zero() {
                // On a surface of revolution E=Q*λ'/speed, |N|<=1 and
                // speed>=M*|φ'|. The second curvature term is therefore at
                // most 2*|λ'/φ'|/M, including a polar endpoint. The existing
                // eccentricity term bounds the first. Twice their maximum
                // bounds their sum while retaining both numerical scales.
                let longitude = longitude.try_product(&ExactRational::from_f64(
                    self.frame.longitude().radians_per_unit(),
                ))?;
                let latitude = latitude.try_product(&ExactRational::from_f64(
                    self.frame.latitude_radians_per_unit(),
                ))?;
                let rate =
                    DiskRadius::from_rational_magnitude(&longitude.try_quotient(&latitude)?)?;
                let east = rate.product(4.0)?.quotient_radius(principal)?;
                let meridional = eccentricity
                    .product(2.0)?
                    .product(ratio.max(1.0))?
                    .quotient(metric.geodesic.a)?;
                let bound = if east.compare(meridional).is_gt() {
                    east
                } else {
                    meridional
                };
                if curvature.is_none_or(|existing| bound.compare(existing).is_lt()) {
                    curvature = Some(bound);
                }
            }
        }
        let Some(curvature) = curvature else {
            return Ok(None);
        };
        if curvature.is_zero() {
            return DiskRadius::from_parts(normal_radius, 0).map(Some);
        }
        // With principal-radius lower bound R, Jacobi comparison gives
        // J(r) >= cos(r/R) - k*R*sin(r/R) until its first zero. Its positive
        // interval ends at R*atan(1/(k*R)); requiring a fixed fraction of that
        // interval needlessly excludes ordinary polar oblique normals.
        let one = DiskRadius::from_parts(1.0, 0)?;
        let scaled_curvature = curvature.product_radius(principal)?;
        let limit = if scaled_curvature.compare(one).is_lt() {
            // k*R < 1 keeps this subtraction at least π/4.
            principal.product(std::f64::consts::FRAC_PI_2 - scaled_curvature.scaled(1.0).atan())?
        } else {
            let inverse = one.quotient_radius(scaled_curvature)?.scaled(1.0);
            // atan(x)/x tends to one. Keep 1/k in retained scale when the
            // angle underflows; below sqrt(eps), its relative correction is
            // smaller than the final directed working-precision margin.
            let correction = if inverse <= f64::EPSILON.sqrt() {
                1.0
            } else {
                inverse.atan() / inverse
            };
            one.quotient_radius(curvature)?.product(correction)?
        };
        limit.product(1.0 - 64.0 * f64::EPSILON).map(Some)
    }

    /// Keep exact meridian continuation from becoming a numerical corner.
    ///
    /// Projecting independent 3D arc bases can leave different tiny east
    /// components. Low miter limits amplify that false turn into strip
    /// consumption. Recognize the meridian from original endpoints instead;
    /// at a pole use one undirected meridian spelling in the actual point gauge.
    fn meridian_tangent(&self, point: Point, approximate: [f64; 2]) -> Result<Option<[f64; 2]>> {
        let pole = |point: Point| same_topological_coordinate(point.y.abs(), self.frame.pole());
        let at_start = pole(self.source[0]);
        let at_end = pole(self.source[1]);
        let longitude = self.frame.longitude();
        let first = longitude
            .canonicalize(self.source[0].x)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
            .get();
        let last = longitude
            .canonicalize(self.source[1].x)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
            .get();
        if !at_start && !at_end && !same_topological_coordinate(first, last) {
            let half = longitude.half_period();
            if !same_topological_coordinate((last - first).abs(), half)
                || ExactDyadic::from_f64(last)
                    .try_subtract(ExactDyadic::from_f64(first))?
                    .abs()
                    .cmp(&ExactDyadic::from_f64(half))
                    .is_ne()
            {
                return Ok(None);
            }
        }
        if !pole(point) {
            return Ok(Some([
                0.0,
                if approximate[1].is_sign_negative() {
                    -1.0
                } else {
                    1.0
                },
            ]));
        }
        let mut meridian = if at_start { last } else { first };
        let mut direction = if at_start { 1.0 } else { -1.0 };
        let half = longitude.half_period();
        if meridian * 2.0 < -half {
            meridian += half;
            direction = -direction;
        } else if meridian * 2.0 >= half {
            meridian -= half;
            direction = -direction;
        }
        let gauge = longitude
            .canonicalize(point.x)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
            .get();
        let angle =
            longitude.to_degrees(gauge - meridian) * self.frame.longitude_orientation_sign();
        let (sine, cosine) = crate::crs::sincos_degrees(angle, 0.0);
        let pole_sign = point.y.signum() * self.frame.latitude_orientation_sign();
        Ok(Some([-direction * sine, -direction * pole_sign * cosine]))
    }

    /// Spherical-carrier pole witnesses measured against the actual selected surface.
    ///
    /// The shared original-section query qualifies their clearance; a rounded
    /// cross product alone is not strict exclusion evidence near a focal limit.
    /// Only separation beyond `clearance` is needed, not an attained minimum.
    pub(super) fn normal_exclusions(
        &self,
        metric: &GeodesicMetric,
        clearance: f64,
    ) -> Result<Option<[(Point, f64); 2]>> {
        let equivalent = self.meridian_equivalent()?;
        if equivalent.is_none()
            && let Geometry::Chart(chart) = &self.geometry
            && self.affine_meridian()?
        {
            // The original Chart window retains the meridian even when both
            // endpoints are antipodal poles.
            let longitude = self
                .frame
                .to_geodesic_point(self.source[0])
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?
                .x;
            let window = [ExactRational::zero(), ExactRational::one()];
            let mut scratch = PointEdgeScratch::default();
            let mut witnesses = [(Point::new_raw_xy(0.0, 0.0), 0.0); 2];
            for (witness, shift) in witnesses.iter_mut().zip([90.0, -90.0]) {
                let point = self
                    .frame
                    .point_from_geodesic(Point::new_raw_xy(longitude + shift, 0.0))
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                let (bounds, _) = distance::original_chart_nearest_between(
                    metric,
                    *chart,
                    &window,
                    point,
                    &mut scratch,
                )?;
                *witness = (point, bounds.lower);
            }
            return Ok(Some(witnesses));
        }
        let original;
        let (section, poles) = match &self.geometry {
            Geometry::Native { section, poles, .. } => (*section, *poles),
            Geometry::Normal { curve, .. } => {
                original = NormalDistanceSection::original(curve, &metric.geodesic)?;
                (&original, self.curve_poles(curve)?)
            },
            Geometry::Literal | Geometry::Chart(_) => {
                let Some(curve) = &equivalent else {
                    return Ok(None);
                };
                original = NormalDistanceSection::original(curve, &metric.geodesic)?;
                (&original, self.curve_poles(curve)?)
            },
            Geometry::Point => return Ok(None),
        };
        let mut scratch = PointEdgeScratch::default();
        let mut witnesses = [(Point::new_raw_xy(0.0, 0.0), 0.0); 2];
        for (witness, point) in witnesses.iter_mut().zip(poles) {
            // A minimum-search cutoff may return Excluded without a bound.
            // Threshold separation retains the lower bound this admission needs.
            let lower = match point_normal_section_query(
                &metric.geodesic,
                point,
                section,
                PointEdgeQuery::Dwithin { limit: clearance },
                metric.geodesic_numerical_policy(),
                &mut scratch,
            )? {
                PointEdgeQueryResult::Minimum(minimum) => minimum.lower_bound,
                PointEdgeQueryResult::Outside { lower_bound, .. }
                | PointEdgeQueryResult::Unresolved { lower_bound, .. } => lower_bound,
                PointEdgeQueryResult::Contact
                | PointEdgeQueryResult::OutsideZero { .. }
                | PointEdgeQueryResult::Excluded
                | PointEdgeQueryResult::Within { .. } => 0.0,
            };
            *witness = (point, lower);
        }
        Ok(Some(witnesses))
    }

    /// Same meridian locus for a nonpolar constant-longitude literal/Chart edge.
    ///
    /// This provider is used only by geometric bounds. Actual sampling and fields
    /// retain the original model, parameterization and literal longitude sheet.
    fn meridian_equivalent(&self) -> Result<Option<NormalDistanceCurve>> {
        if self.affine_meridian()?
            && self
                .source
                .iter()
                .all(|point| point.y.abs() < self.frame.pole())
        {
            NormalDistanceCurve::new(self.frame, self.source)
        } else {
            Ok(None)
        }
    }

    /// Pole proposals of an admitted spherical geometric carrier.
    fn curve_poles(&self, curve: &NormalDistanceCurve) -> Result<[Point; 2]> {
        let (midpoint, tangent) = curve.arc().differential(0.0);
        let normal = [
            midpoint[1] * tangent[2] - midpoint[2] * tangent[1],
            midpoint[2] * tangent[0] - midpoint[0] * tangent[2],
            midpoint[0] * tangent[1] - midpoint[1] * tangent[0],
        ];
        let mut poles = [Point::new_raw_xy(0.0, 0.0); 2];
        for (point, sign) in poles.iter_mut().zip([1.0, -1.0]) {
            let [x, y, z] = normal.map(|coordinate| sign * coordinate);
            *point = self
                .frame
                .point_from_geodesic(Point::new_raw_xy(
                    y.atan2(x).to_degrees(),
                    z.atan2(x.hypot(y)).to_degrees(),
                ))
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        }
        Ok(poles)
    }

    /// Cover the whole actual issuing carrier in the selected physical units.
    pub(super) fn normal_cover(&self, metric: &GeodesicMetric) -> Result<Option<(Point, f64)>> {
        let cover = match &self.geometry {
            Geometry::Native { section, .. } => section.physical_patch_cover(metric, [0.0, 1.0])?,
            Geometry::Normal { curve, .. } => {
                NormalDistanceSection::original(curve, &metric.geodesic)?
                    .physical_patch_cover(metric, [0.0, 1.0])?
            },
            Geometry::Literal | Geometry::Chart(_) => distance::original_affine_cover(
                metric,
                self.source,
                matches!(&self.geometry, Geometry::Chart(_)),
            )?,
            Geometry::Point => return Ok(None),
        };
        Ok(Some(cover))
    }
}

/// Unit sphere tangent in the actual sample's longitude gauge.
fn normal_tangent(
    arc: &NormalArc,
    extent: f64,
    frame: GeographicFrame,
    point: Point,
    parameter: f64,
) -> Result<[f64; 2]> {
    let (_, [tx, ty, tz]) = arc.differential((parameter - 0.5) * extent);
    let point = frame
        .to_geodesic_point(point)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    let (sine_longitude, cosine_longitude) = crate::crs::sincos_degrees(point.x, 0.0);
    let (sine_latitude, cosine_latitude) = crate::crs::sincos_degrees(point.y, 0.0);
    let east = -tx * sine_longitude + ty * cosine_longitude;
    let north =
        -sine_latitude * (tx * cosine_longitude + ty * sine_longitude) + cosine_latitude * tz;
    let length = east.hypot(north);
    if !(length > 0.0 && length.is_finite()) {
        return Err(GeometryErrorKind::unrepresentable_output("source tangent"));
    }
    Ok([east / length, north / length])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{MetricModel, SelectedSphere, SphereRadius};

    #[rstest::rstest]
    #[case::north_sphere(0.0, 85.0, 1.0)]
    #[case::south_sphere(0.0, -85.0, -1.0)]
    #[case::north_oblate(1.0 / 298.257_223_563, 85.0, 1.0)]
    #[case::south_oblate(1.0 / 298.257_223_563, -85.0, -1.0)]
    fn affine_parallel_focal_admission_preserves_the_local_side(
        #[case] flattening: f64,
        #[case] latitude: f64,
        #[case] sign: f64,
    ) {
        let frame = GeographicFrame::crs84();
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None).unwrap();
        for domain in [TopologyDomain::Cartesian, TopologyDomain::Chart(frame)] {
            let edge = Edge::new(
                [
                    Point::new_raw_xy(0.0, latitude),
                    Point::new_raw_xy(10.0, latitude),
                ],
                domain,
                frame,
            )
            .unwrap();
            let (_, bounds) = edge.parallel_pole_bounds(&metric, sign).unwrap().unwrap();
            reject_focal_parallel(DiskRadius::from_parts(0.04, 0).unwrap(), bounds).unwrap();
            assert!(
                reject_focal_parallel(DiskRadius::from_parts(0.1, 0).unwrap(), bounds).is_err()
            );
        }
    }

    #[test]
    fn original_affine_stations_keep_their_model_and_full_original_interval() {
        let frame = GeographicFrame::crs84();
        let literal = Edge::new(
            [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(300.0, 0.0)],
            TopologyDomain::Cartesian,
            frame,
        )
        .unwrap();
        let chart = Edge::new(
            [Point::new_raw_xy(90.0, 0.0), Point::new_raw_xy(270.0, 0.0)],
            TopologyDomain::Chart(frame),
            frame,
        )
        .unwrap();
        let middle = ExactRational::from_f64(0.5);
        let a = literal.affine_sample_at(&middle).unwrap().unwrap();
        let b = chart.affine_sample_at(&middle).unwrap().unwrap();
        assert_eq!([a.x, a.y], [150.0, 0.0]);
        assert_eq!([b.x.abs(), b.y], [180.0, 0.0]);
    }

    #[test]
    fn chart_minor_spherical_support_distinguishes_curved_affine_paths() {
        let frame = GeographicFrame::crs84();
        for (points, minor) in [
            ([[0.0, -80.0], [0.0, 80.0]], true),
            ([[90.0, 0.0], [270.0, 0.0]], true),
            ([[0.0, 90.0], [30.0, 90.0]], true),
            ([[0.0, 30.0], [60.0, 30.0]], false),
            ([[0.0, 0.0], [60.0, 30.0]], false),
        ] {
            let points = points.map(|[x, y]| Point::new_raw_xy(x, y));
            let edge = Edge::new(points, TopologyDomain::Chart(frame), frame).unwrap();
            assert_eq!(
                edge.chart_minor_spherical_support().unwrap(),
                minor,
                "{points:?}"
            );
        }
    }

    #[test]
    fn quarter_turn_partition_admission_respects_the_native_full_turn() {
        let frame = GeographicFrame::crs84();
        let half = Edge::new(
            [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(180.0, 1.0)],
            TopologyDomain::Chart(frame),
            frame,
        )
        .unwrap();
        assert!(half.chart_at_most_half_turn().unwrap());
        let full = Edge::native_chart(
            crate::geometry::NativeChartCurve {
                points: [Point::new_raw_xy(0.0, 0.0); 2],
                turns: [0, 1],
                areal: false,
                dart: 0,
            },
            frame,
        )
        .unwrap();
        assert!(!full.chart_at_most_half_turn().unwrap());
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn chart_normal_quadrant_uses_the_complete_rate_and_hemisphere(#[case] flattening: f64) {
        let frame = GeographicFrame::crs84();
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None).unwrap();
        let radius = DiskRadius::from_parts(0.1, 0).unwrap();
        for (points, admitted) in [
            ([[0.0, 80.0], [1.0, 85.0]], true),
            ([[0.0, 80.0], [30.0, 85.0]], false),
            ([[0.0, -1.0], [1.0, 1.0]], false),
            ([[0.0, 80.0], [1.0, 80.0]], false),
            ([[0.0, 80.0], [1.0, 90.0]], false),
        ] {
            let points = points.map(|[x, y]| Point::new_raw_xy(x, y));
            let edge = Edge::new(points, TopologyDomain::Chart(frame), frame).unwrap();
            assert_eq!(
                edge.chart_normal_quadrant(&metric, radius).unwrap(),
                admitted
            );
        }
        let full = Edge::native_chart(
            crate::geometry::NativeChartCurve {
                points: [Point::new_raw_xy(0.0, 80.0), Point::new_raw_xy(0.0, 81.0)],
                turns: [0, 1],
                areal: false,
                dart: 0,
            },
            frame,
        )
        .unwrap();
        assert!(
            !full
                .chart_normal_quadrant(&metric, DiskRadius::from_parts(0.000_01, 0).unwrap(),)
                .unwrap()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn near_meridian_curvature_bound_retains_the_actual_affine_rate() {
        let oblate =
            GeodesicMetric::from_model(&crate::crs::metric_model(Some("OGC:CRS84")).unwrap())
                .unwrap();
        for metric in [metric(), oblate] {
            let frame = metric.frame;
            let edge =
                |first, last| Edge::new([first, last], TopologyDomain::Cartesian, frame).unwrap();
            let requested = DiskRadius::from_parts(metric.geodesic.a, 0)
                .unwrap()
                .product(0.1)
                .unwrap();
            let near_meridian = edge(Point::new_raw_xy(0.0, 70.0), Point::new_raw_xy(1.0, 80.0));
            let limit = near_meridian
                .literal_normal_limit(&metric)
                .unwrap()
                .unwrap();
            assert!(limit.compare(requested).is_gt());
            let parallel = edge(Point::new_raw_xy(0.0, 80.0), Point::new_raw_xy(1.0, 80.0));
            let limit = parallel.literal_normal_limit(&metric).unwrap().unwrap();
            assert!(limit.compare(requested).is_lt());
            let oblique = edge(Point::new_raw_xy(0.0, 70.0), Point::new_raw_xy(100.0, 80.0));
            let limit = oblique.literal_normal_limit(&metric).unwrap().unwrap();
            assert!(limit.compare(requested).is_lt());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn polar_oblique_normals_retain_their_local_comparison_domain() {
        let frame = GeographicFrame::crs84();
        for flattening in [0.0, 1.0 / 298.257_223_563] {
            let metric =
                GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None).unwrap();
            for domain in [TopologyDomain::Cartesian, TopologyDomain::Chart(frame)] {
                for hemisphere in [-1.0, 1.0] {
                    let source = Edge::new(
                        [
                            Point::new_raw_xy(-35.0, hemisphere * 75.0),
                            Point::new_raw_xy(0.0, hemisphere * 89.0),
                        ],
                        domain,
                        frame,
                    )
                    .unwrap();
                    let limit = source.literal_normal_limit(&metric).unwrap().unwrap();
                    assert!(
                        limit
                            .compare(DiskRadius::from_parts(0.05, 0).unwrap())
                            .is_gt(),
                        "domain={domain:?}, flattening={flattening}, hemisphere={hemisphere}"
                    );
                }
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn ordinary_meridian_exclusions_retain_threshold_separation_bounds() {
        for flattening in [0.0, 1.0 / 298.257_223_563] {
            let frame = GeographicFrame::crs84();
            let metric =
                GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None).unwrap();
            for domain in [TopologyDomain::Cartesian, TopologyDomain::Chart(frame)] {
                let points = [
                    Point::new_raw_xy(190.0, -10.0),
                    Point::new_raw_xy(190.0, 10.0),
                ];
                let source = Edge::new(points, domain, frame).unwrap();
                let poles = source.normal_exclusions(&metric, 0.1).unwrap().unwrap();
                for (point, lower) in poles {
                    assert!(lower > 0.1, "domain={domain:?}, flattening={flattening}");
                    assert!(lower <= metric.segment_length(points[0], point));
                }
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn polar_chart_meridian_exclusions_use_the_actual_original_window() {
        let metric = metric();
        let source = Edge::new(
            [Point::new_raw_xy(0.0, -90.0), Point::new_raw_xy(0.0, 90.0)],
            TopologyDomain::Chart(metric.frame),
            metric.frame,
        )
        .unwrap();
        assert!(source.affine_meridian().unwrap());
        assert!(
            source
                .literal_normal_limit(&metric)
                .unwrap()
                .unwrap()
                .compare(DiskRadius::from_parts(1.5, 0).unwrap())
                .is_gt()
        );
        assert!(
            source
                .literal_normal_limit(&metric)
                .unwrap()
                .unwrap()
                .compare(DiskRadius::from_parts(1.6, 0).unwrap())
                .is_lt()
        );
        let poles = source
            .normal_exclusions(&metric, 0.1)
            .unwrap()
            .expect("the admitted Chart meridian retains its polar branch");
        for (point, lower) in poles {
            assert_eq!(point.y, 0.0);
            assert!(lower > 0.1 && lower <= std::f64::consts::FRAC_PI_2);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn meridian_uses_the_selected_surface_normal_ball_without_rescaling() {
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", GeographicFrame::crs84(), 1.0, 0.3, None)
                .unwrap();
        let source = Edge::new(
            [Point::new_raw_xy(10.0, 60.0), Point::new_raw_xy(10.0, 80.0)],
            TopologyDomain::Chart(metric.frame),
            metric.frame,
        )
        .unwrap();
        let source_limit = source.literal_normal_limit(&metric).unwrap().unwrap();
        let normal_ball = crate::crs::normal_radius_lower_bound(&metric.geodesic).unwrap();
        assert_eq!(
            source_limit.compare(DiskRadius::from_parts(normal_ball, 0).unwrap()),
            std::cmp::Ordering::Equal,
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn affine_corner_tangents_honor_the_requested_physical_pole_gauge() {
        let metric = metric();
        let frame = metric.frame;
        for sign in [-1.0, 1.0] {
            for domain in [
                TopologyDomain::Cartesian,
                TopologyDomain::Chart(frame),
                TopologyDomain::Spherical(frame),
            ] {
                let source = Edge::new(
                    [
                        Point::new_raw_xy(0.0, sign * 80.0),
                        Point::new_raw_xy(0.0, sign * 90.0),
                    ],
                    domain,
                    frame,
                )
                .unwrap();
                let tangent = source
                    .tangent_at(
                        &metric,
                        &ExactRational::one(),
                        Point::new_raw_xy(90.0, sign * 90.0),
                    )
                    .unwrap()
                    .unwrap();
                // At either pole, arrival along Greenwich is the -X direction.
                // In the 90° longitude gauge that is physical east.
                assert_eq!(tangent, [1.0, 0.0], "domain={domain:?}, pole={sign}");
            }
        }
    }

    fn metric() -> GeodesicMetric {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!("the source CRS is geographic");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        GeodesicMetric::from_model(&model).unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn whole_parallel_normal_limit_precedes_its_actual_polar_focus() {
        let metric = metric();
        let frame = metric.frame;
        for latitude in [-80.0, 80.0] {
            let source = Edge::new(
                [
                    Point::new_raw_xy(190.0, latitude),
                    Point::new_raw_xy(220.0, latitude),
                ],
                TopologyDomain::Cartesian,
                frame,
            )
            .unwrap();
            let limit = source.literal_normal_limit(&metric).unwrap().unwrap();
            // A unit-sphere parallel's poleward normals first focus at the pole,
            // at exactly its colatitude. A surface-only radius misses this focus.
            let focus = 10.0_f64.to_radians();
            assert!(limit.scaled(1.0) > 0.0);
            assert!(limit.scaled(1.0) < focus);
        }
    }

    #[test]
    fn chart_geometric_continuation_uses_retained_rates_across_a_bank() {
        let frame = GeographicFrame::crs84();
        let edge = |start, end| {
            Edge::new(
                [Point::new_raw_xy(start, 80.0), Point::new_raw_xy(end, 80.0)],
                TopologyDomain::Chart(frame),
                frame,
            )
            .unwrap()
        };
        let first = edge(120.0, 240.0);
        let second = edge(240.0, 360.0);
        assert!(first.continues_affine(&second).unwrap());
        assert!(!second.continues_affine(&edge(360.0, 240.0)).unwrap());
        let corner = Edge::new(
            [
                Point::new_raw_xy(240.0, 80.0),
                Point::new_raw_xy(240.0, 70.0),
            ],
            TopologyDomain::Chart(frame),
            frame,
        )
        .unwrap();
        assert!(!first.continues_affine(&corner).unwrap());
    }

    #[test]
    fn chart_positions_preserve_the_retained_branch_without_a_large_source_lift() {
        let frame = GeographicFrame::crs84();
        let edge = Edge::new(
            [
                Point::new_raw_xy(1.0e20, 40.0),
                Point::new_raw_xy(20.0, 40.0),
            ],
            TopologyDomain::Chart(frame),
            frame,
        )
        .unwrap();
        let middle = edge.sample_xy(0.5).unwrap();
        assert_eq!((middle.x, middle.y), (-30.0, 40.0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn original_branch_controls_positions_and_tangents_together() {
        let frame = GeographicFrame::crs84();
        let metric = metric();
        let source = [
            Point::new_raw_xy(170.0, 0.0),
            Point::new_raw_xy(-170.0, 0.0),
        ];
        for (domain, east) in [
            (TopologyDomain::Cartesian, -1.0),
            (TopologyDomain::Chart(frame), 1.0),
            (TopologyDomain::Spherical(frame), 1.0),
        ] {
            let edge = Edge::new(source, domain, frame).unwrap();
            let point = edge.sample_xy(0.5).unwrap();
            assert!(!edge.is_point());
            let tangent = edge
                .tangent_at(&metric, &ExactRational::from_f64(0.5), point)
                .unwrap()
                .unwrap();
            assert_eq!(tangent, [east, 0.0]);
            if matches!(domain, TopologyDomain::Cartesian) {
                assert_eq!(point.x, 0.0, "the literal source travels west through zero");
            } else {
                assert_eq!(point.x.abs(), 180.0, "the quotient source crosses the seam");
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn literal_lap_is_not_a_constant_quotient_edge() {
        let frame = GeographicFrame::crs84();
        let metric = metric();
        let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(360.0, 0.0)];
        let literal = Edge::new(source, TopologyDomain::Cartesian, frame).unwrap();
        assert!(!literal.is_point());
        let middle = literal.sample_xy(0.5).unwrap();
        assert_eq!(middle.x, 180.0);
        assert_eq!(
            literal
                .tangent_at(&metric, &ExactRational::from_f64(0.5), middle)
                .unwrap(),
            Some([1.0, 0.0])
        );
        for domain in [
            TopologyDomain::Chart(frame),
            TopologyDomain::Spherical(frame),
        ] {
            let edge = Edge::new(source, domain, frame).unwrap();
            assert!(
                edge.is_point(),
                "aliases alone do not encode a quotient lap"
            );
            assert_eq!(
                edge.tangent_at(
                    &metric,
                    &ExactRational::from_f64(0.5),
                    edge.sample_xy(0.5).unwrap()
                )
                .unwrap(),
                None
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn literal_tangent_retains_a_pole_gap_below_binary64_parameter_resolution() {
        let frame = GeographicFrame::crs84();
        let metric = metric();
        let source = [
            Point::new_raw_xy(0.0, -90.0),
            Point::new_raw_xy(1.0e308, 90.0),
        ];
        let edge = Edge::new(source, TopologyDomain::Cartesian, frame).unwrap();
        let mut tail = ExactDyadic::one();
        tail.exponent = -1100;
        let parameter = ExactRational::one()
            .try_subtract(&ExactRational::from_dyadic(tail))
            .unwrap();
        assert_eq!(parameter.round().unwrap(), 1.0);
        let tangent = edge
            .tangent_at(&metric, &parameter, source[1])
            .unwrap()
            .unwrap();
        assert!(
            tangent[0] > 0.0,
            "the original pre-pole east component survives"
        );
        assert!(tangent[1] > 0.0);
        let at_pole = edge
            .tangent_at(&metric, &ExactRational::one(), source[1])
            .unwrap()
            .unwrap();
        assert_eq!(at_pole, [0.0, 1.0]);
    }
}
