//! Retained numerical disks independent of their geometry realization.
//!
//! The selected metric is owned by the shared operation context. Each value
//! stores its numerical center and radius once. Geometry realization derives
//! one-sided construction support from those numerical values.

use crate::error::Result;
use crate::geometry::constructive::metric_disk::{
    DiskAccuracy, DiskPolicy, DiskRadius, realize_metric_disk,
};
use crate::geometry::space::ReinterpretationAdmission;
use crate::geometry::{
    CircleSolution, ExactRational, GeometryErrorKind, Point, Shape, TopologyDomain,
};

/// A solved numerical circle, or the distinct empty value.
pub(crate) enum SolvedCircle {
    /// Empty support, with an empty center and NaN radius at the public boundary.
    Empty,
    /// Numerical center and finite radius in the metric's normalized units.
    Disk {
        /// Published center in the retained source Space.
        center: Point,
        /// Finite radius in native planar or selected semi-major-axis units.
        radius: DiskRadius,
        /// One-sided policy used when realizing the numerical disk.
        policy: DiskPolicy,
    },
    /// Boundary-free selected support with no finite limiting radius.
    Unbounded {
        /// Deterministic admitted center on the full surface.
        center: Point,
    },
}

/// Numeric disk payload; it does not contain a transient search projection.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum SolvedCircleStateV1 {
    /// Empty selected support.
    Empty,
    /// A finite numerical disk.
    Disk {
        /// Bit-preserving published center.
        center: crate::geometry::PointStateV1,
        /// Canonical normalized finite radius.
        radius: DiskRadius,
        /// Retained one-sided realization policy.
        policy: DiskPolicy,
    },
    /// A boundary-free support with unbounded inscribed radius.
    Unbounded {
        /// Bit-preserving deterministic center.
        center: crate::geometry::PointStateV1,
    },
}

impl From<&SolvedCircle> for SolvedCircleStateV1 {
    fn from(value: &SolvedCircle) -> Self {
        match value {
            SolvedCircle::Empty => Self::Empty,
            SolvedCircle::Disk {
                center,
                radius,
                policy,
            } => Self::Disk {
                center: (*center).into(),
                radius: *radius,
                policy: *policy,
            },
            SolvedCircle::Unbounded { center } => Self::Unbounded {
                center: (*center).into(),
            },
        }
    }
}

impl SolvedCircleStateV1 {
    /// Restore the retained disk directly without repeating optimization.
    pub(crate) fn restore(self) -> SolvedCircle {
        match self {
            Self::Empty => SolvedCircle::Empty,
            Self::Disk {
                center,
                radius,
                policy,
            } => SolvedCircle::Disk {
                center: center.into_point(),
                radius,
                policy,
            },
            Self::Unbounded { center } => SolvedCircle::Unbounded {
                center: center.into_point(),
            },
        }
    }
}

impl SolvedCircle {
    /// Whether this retained value has empty selected support.
    pub(crate) const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    /// Solve one source under its operation-resolved measuring metric.
    pub(crate) fn solve(
        metric: &crate::crs::ResolvedMetric,
        shape: &Shape,
        domain: TopologyDomain,
        tolerance: Option<f64>,
        policy: DiskPolicy,
    ) -> Result<Self> {
        if tolerance.is_some_and(|value| !value.is_finite() || value < 0.0) {
            return Err(GeometryErrorKind::message(
                "circle tolerance must be finite and non-negative",
            ));
        }
        match metric {
            crate::crs::ResolvedMetric::Planar { to_metre } => {
                if !matches!(domain, TopologyDomain::Cartesian) {
                    return Err(GeometryErrorKind::message(
                        "Cartesian circle construction requires a planar Space",
                    ));
                }
                let (disk, selected_radius) = match policy {
                    DiskPolicy::Enclosing
                        if !shape.point_set_only()
                            && !matches!(
                                shape,
                                Shape::LineString(_) | Shape::MultiLineString(_)
                            ) =>
                    {
                        CircleSolution::bounding_selected(shape)?
                    },
                    DiskPolicy::Enclosing => {
                        let disk = CircleSolution::bounding(shape)?;
                        if matches!(disk, CircleSolution::SourcePoint(_))
                            && !matches!(shape, Shape::Point(_))
                            && (shape.axes().has_z() || shape.axes().has_m())
                        {
                            // A common output site resolves all original
                            // records, including both ends of a constant edge.
                            CircleSolution::bounding_selected(shape)?
                        } else {
                            (disk, None)
                        }
                    },
                    DiskPolicy::Inscribed => (
                        CircleSolution::inscribed(shape, tolerance, to_metre.get())?,
                        None,
                    ),
                };
                let center = match disk.center()? {
                    Shape::Point(point) => point,
                    Shape::Empty(crate::geometry::GeometryKind::Point, _) => {
                        return Ok(Self::Empty);
                    },
                    Shape::MultiPoint(_)
                    | Shape::LineString(_)
                    | Shape::MultiLineString(_)
                    | Shape::Polygon(_)
                    | Shape::MultiPolygon(_)
                    | Shape::GeometryCollection(_)
                    | Shape::Empty(..) => unreachable!("circle centers are points"),
                    crate::geometry::Shape::Extended(extended) => {
                        return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                            "this operation",
                            extended.kind(),
                        ));
                    },
                };
                let radius = match policy {
                    DiskPolicy::Enclosing => match selected_radius {
                        Some(squared) => radius_from_squared(&squared, DiskPolicy::Enclosing)?,
                        None => enclosing_radius(shape, center)?,
                    },
                    DiskPolicy::Inscribed => inscribed_radius(&disk)?,
                };
                Ok(Self::Disk {
                    center,
                    radius,
                    policy,
                })
            },
            crate::crs::ResolvedMetric::Geodesic(metric) => {
                match domain {
                    TopologyDomain::Spherical(frame) => {
                        ReinterpretationAdmission::Spherical(frame).row(shape.into())?;
                    },
                    TopologyDomain::Cartesian | TopologyDomain::Chart(_) => {
                        crate::crs::ensure_geographic_domain_in_frame(metric.frame, shape)?;
                    },
                }
                match policy {
                    DiskPolicy::Enclosing => {
                        let Some((center, radius, axis)) =
                            crate::geometry::physical_bounding_circle(
                                metric, domain, shape, tolerance,
                            )?
                        else {
                            return Ok(Self::Empty);
                        };
                        Ok(Self::Disk {
                            center,
                            radius: match crate::geometry::spherical_enclosing_angle(
                                metric, domain, shape, center,
                            )? {
                                Some(angle) => radius_from_squared(&angle.try_square()?, policy)?,
                                None => DiskRadius::from_ratio(radius, axis, policy)?,
                            },
                            policy,
                        })
                    },
                    DiskPolicy::Inscribed => {
                        let solution = crate::geometry::physical_inscribed_circle(
                            metric, domain, shape, tolerance,
                        )?;
                        match solution {
                            None => Ok(Self::Empty),
                            Some(solution) => Ok(match solution {
                                crate::geometry::PhysicalInscribedCircle::Finite {
                                    center,
                                    radius,
                                    axis,
                                } => Self::Disk {
                                    center,
                                    radius: DiskRadius::from_ratio(radius, axis, policy)?,
                                    policy,
                                },
                                crate::geometry::PhysicalInscribedCircle::Unbounded { center } => {
                                    Self::Unbounded { center }
                                },
                            }),
                        }
                    },
                }
            },
        }
    }

    /// Retained numerical center, absent only for an empty value.
    pub(crate) const fn center(&self) -> Option<Point> {
        match self {
            Self::Empty => None,
            Self::Disk { center, .. } | Self::Unbounded { center } => Some(*center),
        }
    }

    /// Retained radius in selected units, or NaN for an empty value.
    pub(crate) fn radius(&self, metric: &crate::crs::ResolvedMetric) -> f64 {
        match self {
            Self::Empty => f64::NAN,
            Self::Disk { radius, .. } => match metric {
                crate::crs::ResolvedMetric::Planar { to_metre } => radius.scaled(to_metre.get()),
                crate::crs::ResolvedMetric::Geodesic(metric) => radius.scaled(metric.geodesic.a),
            },
            Self::Unbounded { .. } => f64::INFINITY,
        }
    }

    /// Compare retained numerical disks independently of realization policy.
    pub(crate) fn same_disk(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Empty, Self::Empty) => true,
            (
                Self::Disk {
                    center: left,
                    radius: left_radius,
                    ..
                },
                Self::Disk {
                    center: right,
                    radius: right_radius,
                    ..
                },
            ) => {
                let (left_significand, left_exponent) = left_radius.parts();
                let (right_significand, right_exponent) = right_radius.parts();
                left == right
                    && left_significand.to_bits() == right_significand.to_bits()
                    && left_exponent == right_exponent
            },
            (Self::Unbounded { center: left }, Self::Unbounded { center: right }) => left == right,
            (Self::Empty | Self::Unbounded { .. }, Self::Disk { .. })
            | (Self::Disk { .. }, Self::Empty | Self::Unbounded { .. })
            | (Self::Empty, Self::Unbounded { .. })
            | (Self::Unbounded { .. }, Self::Empty) => false,
        }
    }

    /// Realize the retained value with an admitted target, without re-solving.
    pub(crate) fn geometry(
        &self,
        context: &super::CircleContext,
        accuracy: DiskAccuracy,
    ) -> Result<Shape> {
        let mut budget = crate::geometry::ExpansionBudget::new("circle.to_geometry", "tolerance");
        match self {
            Self::Empty => Ok(Shape::empty_polygon()),
            Self::Unbounded { .. } => Ok(Shape::Polygon(crate::geometry::Polygon::full())),
            Self::Disk {
                center,
                radius,
                policy,
            } => realize_metric_disk(
                *center,
                *radius,
                &context.metric,
                &context.space,
                accuracy,
                *policy,
                &mut budget,
            ),
        }
    }
}

/// Retain a downward-rounded planar clearance without overflowing its native
/// coordinate-unit representation.
fn inscribed_radius(disk: &CircleSolution) -> Result<DiskRadius> {
    match disk {
        CircleSolution::Inscribed { squared_radius, .. } => {
            radius_from_squared(squared_radius, DiskPolicy::Inscribed)
        },
        CircleSolution::Zero(_) | CircleSolution::SourcePoint(_) => DiskRadius::from_parts(0.0, 0),
        CircleSolution::Empty | CircleSolution::Bounding(_) => {
            unreachable!("an inscribed solve returns an inscribed disk")
        },
    }
}

/// Outward radius around the published center over every stored planar vertex.
fn enclosing_radius(shape: &Shape, center: Point) -> Result<DiskRadius> {
    use std::ops::ControlFlow;

    let x = ExactRational::from_f64(center.x);
    let y = ExactRational::from_f64(center.y);
    let mut maximum = ExactRational::zero();
    let traversal = shape.try_for_each_first_xy_point_run(|point| {
        let update = || -> Result<ExactRational> {
            let dx = ExactRational::from_f64(point.x).try_subtract(&x)?;
            let dy = ExactRational::from_f64(point.y).try_subtract(&y)?;
            dx.try_square()?.try_add(&dy.try_square()?)
        };
        match update().and_then(|squared| {
            if squared.try_cmp(&maximum)?.is_gt() {
                maximum = squared;
            }
            Ok(())
        }) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    });
    if let ControlFlow::Break(error) = traversal {
        return Err(error);
    }
    radius_from_squared(&maximum, DiskPolicy::Enclosing)
}

/// Round an exact squared radius in a normalized frame, then retain its scale.
fn radius_from_squared(squared: &ExactRational, policy: DiskPolicy) -> Result<DiskRadius> {
    if squared.is_zero() {
        return DiskRadius::from_parts(0.0, 0);
    }
    let top_bit = |value: &crate::geometry::ExactDyadic| {
        let limbs = value.limbs.as_slice();
        let last = limbs.last().expect("a nonzero dyadic has a high limb");
        i128::from(value.exponent)
            .wrapping_add(
                i128::try_from(limbs.len())
                    .expect("an allocated limb count fits i128")
                    .wrapping_sub(1)
                    .wrapping_mul(64),
            )
            .wrapping_add(i128::from(63_u32.wrapping_sub(last.leading_zeros())))
    };
    let (numerator, denominator) = squared.components();
    // These values arise from finite binary64 coordinates and fixed-degree
    // source/intersection arithmetic, so their exponent range fits i32.
    let exponent = i32::try_from(
        top_bit(numerator)
            .wrapping_sub(top_bit(denominator))
            .div_euclid(2),
    )
    .expect("a radius derived from finite coordinate inputs has an i32 exponent");
    let mut scaled_numerator = numerator.clone();
    scaled_numerator.exponent = scaled_numerator
        .exponent
        .wrapping_sub(i64::from(exponent).wrapping_mul(2));
    let scaled = ExactRational::new(scaled_numerator, denominator.clone())?;
    let radius = scaled.round_sqrt()?;
    let relation = ExactRational::from_f64(radius)
        .try_square()?
        .try_cmp(&scaled)?;
    let directed = match policy {
        DiskPolicy::Enclosing if relation.is_lt() => radius.next_up(),
        DiskPolicy::Inscribed if relation.is_gt() => radius.next_down(),
        DiskPolicy::Enclosing | DiskPolicy::Inscribed => radius,
    };
    DiskRadius::from_parts(directed, exponent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::geometry::{CoordSeq, GeodesicMetric as _, LineSeq, XY, space};

    fn native_context() -> super::super::CircleContext {
        let metric = crate::crs::ResolvedMetric::retained_planar(1.0);
        let space = space::Space::new_planar(None, None).unwrap();
        super::super::CircleContext::from_resolved(&space, &metric, None).unwrap()
    }

    #[test]
    fn representable_subnormal_inscribed_disk_remains_areal() {
        let context = native_context();
        let disk = SolvedCircle::Disk {
            center: Point::new_raw_xy(0.0, 0.0),
            radius: DiskRadius::from_parts(1e-319, 0).unwrap(),
            policy: DiskPolicy::Inscribed,
        };
        assert!(matches!(
            disk.geometry(&context, DiskAccuracy::Circle).unwrap(),
            Shape::Polygon(_)
        ));
    }

    #[test]
    fn positive_radius_below_coordinate_range_does_not_realize_as_a_zero_disk() {
        let context = native_context();
        let center = Point::new_raw_xy(0.0, 0.0);
        let disk = SolvedCircle::Disk {
            center,
            radius: DiskRadius::from_parts(f64::from_bits(1), -2).unwrap(),
            policy: DiskPolicy::Inscribed,
        };
        let zero = SolvedCircle::Disk {
            center,
            radius: DiskRadius::from_parts(0.0, 0).unwrap(),
            policy: DiskPolicy::Inscribed,
        };
        assert_eq!(disk.radius(&context.metric), 0.0);
        assert!(!disk.same_disk(&zero));
        let error = disk.geometry(&context, DiskAccuracy::Circle).unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::UnrepresentableOutput { .. })
        ));
        assert_eq!(
            zero.geometry(&context, DiskAccuracy::Circle).unwrap(),
            Shape::Point(center)
        );
    }

    #[rstest::rstest]
    #[case::points("MULTIPOINT ZM((0 0 10 5),(0 0 20 6))")]
    #[case::constant_edge("LINESTRING ZM(0 0 10 5,0 0 20 6)")]
    fn planar_zero_circle_resolves_all_original_records(#[case] wkt: &str) {
        let context = native_context();
        let source = crate::io::parse_wkt(wkt).unwrap();
        let disk = SolvedCircle::solve(
            &context.metric,
            &source,
            TopologyDomain::Cartesian,
            None,
            DiskPolicy::Enclosing,
        )
        .unwrap();
        let center = disk.center().unwrap();
        assert_eq!(center.z(), Some(15.0));
        assert_eq!(center.m(), None);
        assert_eq!(disk.radius(&context.metric), 0.0);
        assert_eq!(
            disk.geometry(&context, DiskAccuracy::Circle).unwrap(),
            Shape::Point(center)
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn minimum_bounding_circle_of_one_point_keeps_the_source_record() {
        let source = Shape::Point(
            Point::new_axes(
                370.125,
                -0.0,
                crate::geometry::ZOrdinate(Some(7.25)),
                crate::geometry::MOrdinate(Some(13.5)),
            )
            .unwrap(),
        );
        let model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let metric = crate::crs::ResolvedMetric::from_model(&model).unwrap();
        let circle = SolvedCircle::solve(
            &metric,
            &source,
            TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
            None,
            DiskPolicy::Enclosing,
        )
        .unwrap();
        assert_eq!(circle.radius(&metric), 0.0);
        assert_eq!(circle.center().map(Shape::Point), Some(source));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn bounding_circle_measures_points_and_meridian_on_the_selected_ellipsoid() {
        let coordinates = CoordSeq::try_from_xy(&[XY::new(0.0, 0.0), XY::new(0.0, 1.0)]).unwrap();
        let point_set = Shape::MultiPoint(
            crate::geometry::MultiPoint::from_coordseq(coordinates.clone()).unwrap(),
        );
        let line = Shape::LineString(LineSeq::try_new(coordinates).unwrap());
        let state = crate::crs::runtime_state_snapshot().unwrap();
        let model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let metric = crate::crs::ResolvedMetric::from_model(&model).unwrap();
        let point_radius = SolvedCircle::solve(
            &metric,
            &point_set,
            TopologyDomain::Cartesian,
            None,
            DiskPolicy::Enclosing,
        )
        .unwrap()
        .radius(&metric);
        let edge_radius = SolvedCircle::solve(
            &metric,
            &line,
            TopologyDomain::Cartesian,
            None,
            DiskPolicy::Enclosing,
        )
        .unwrap()
        .radius(&metric);
        let expected_point_radius =
            crate::crs::with_ellipsoid_metric_at("EPSG:4326", &[&point_set], &state, |metric| {
                Ok(
                    metric.segment_length(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.0, 1.0))
                        / 2.0,
                )
            })
            .unwrap();
        let tolerance = expected_point_radius * 0.002;
        assert!((point_radius - expected_point_radius).abs() <= tolerance);
        assert!((edge_radius - expected_point_radius).abs() <= tolerance);
    }

    #[test]
    fn normalized_radius_preserves_underflow_until_metric_scaling() {
        let radius = DiskRadius::from_parts(1.0, -1075).unwrap();
        assert_eq!(radius.scaled(1.0), 0.0);
        assert_eq!(radius.scaled(2.0), f64::from_bits(1));
        let larger = DiskRadius::from_parts(0.5, -1074).unwrap();
        assert_eq!(radius.parts(), larger.parts());
    }

    #[test]
    fn physical_result_retains_its_normalized_radius_below_binary64_range() {
        let retained = DiskRadius::from_ratio(1e-300, 1e308, DiskPolicy::Enclosing).unwrap();
        assert_eq!(retained.scaled(1.0), 0.0);
        assert!((retained.scaled(1e308) / 1e-300 - 1.0).abs() < 1e-14);
    }

    #[test]
    fn normalized_division_preserves_the_requested_one_sided_bound() {
        let value = crate::geometry::ExactDyadic::from_f64(0.1);
        let axis = crate::geometry::ExactDyadic::from_f64(3.0);
        for policy in [DiskPolicy::Enclosing, DiskPolicy::Inscribed] {
            let radius = DiskRadius::from_ratio(0.1, 3.0, policy).unwrap();
            let (significand, exponent) = radius.parts();
            let mut represented = crate::geometry::ExactDyadic::from_f64(significand);
            represented.exponent = represented.exponent.wrapping_add(i64::from(exponent));
            let relation = represented.try_product(&axis).unwrap().cmp(&value);
            match policy {
                DiskPolicy::Enclosing => assert!(!relation.is_lt()),
                DiskPolicy::Inscribed => assert!(!relation.is_gt()),
            }
        }
    }

    #[test]
    fn planar_squared_radius_retains_values_below_binary64() {
        let exact = ExactRational::from_f64(f64::from_bits(1))
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let squared = exact.try_square().unwrap();
        for policy in [DiskPolicy::Enclosing, DiskPolicy::Inscribed] {
            let radius = radius_from_squared(&squared, policy).unwrap();
            assert!(!radius.is_zero());
            let (significand, exponent) = radius.parts();
            let mut dyadic = crate::geometry::ExactDyadic::from_f64(significand);
            dyadic.exponent = dyadic.exponent.wrapping_add(i64::from(exponent));
            let comparison = ExactRational::from_dyadic(dyadic).try_cmp(&exact).unwrap();
            match policy {
                DiskPolicy::Enclosing => assert!(!comparison.is_lt()),
                DiskPolicy::Inscribed => assert!(!comparison.is_gt()),
            }
        }
    }

    #[test]
    fn native_inscribed_radius_can_exceed_binary64_before_unit_conversion() {
        let twice = ExactRational::from_f64(1e308)
            .try_product(&ExactRational::from_f64(2.0))
            .unwrap();
        let disk = CircleSolution::Inscribed {
            center: Point::new_raw_xy(0.0, 0.0),
            squared_radius: twice.try_square().unwrap(),
        };
        let retained = inscribed_radius(&disk).unwrap();
        let metres = retained.scaled(0.3);
        assert!(metres.is_finite());
        assert!((metres / 6e307 - 1.0).abs() < 1e-14);
    }

    #[test]
    fn numerical_planar_enclosing_disk_covers_source_vertices() {
        let shape = crate::io::parse_wkt("MULTIPOINT ((0 0), (3 0), (1 3))").unwrap();
        let metric =
            crate::crs::ResolvedMetric::from_model(&crate::crs::MetricModel::COORDINATE).unwrap();
        let solved = SolvedCircle::solve(
            &metric,
            &shape,
            TopologyDomain::Cartesian,
            None,
            DiskPolicy::Enclosing,
        )
        .unwrap();
        let center = solved.center().unwrap();
        let radius_squared = ExactRational::from_f64(solved.radius(&metric))
            .try_square()
            .unwrap();
        shape
            .try_for_each_point(|point| {
                let dx = ExactRational::from_f64(point.x)
                    .try_subtract(&ExactRational::from_f64(center.x))?;
                let dy = ExactRational::from_f64(point.y)
                    .try_subtract(&ExactRational::from_f64(center.y))?;
                let squared = dx.try_square()?.try_add(&dy.try_square()?)?;
                assert!(!squared.try_cmp(&radius_squared)?.is_gt());
                Ok::<_, crate::error::Error>(())
            })
            .unwrap();
    }

    #[test]
    fn enclosing_realization_covers_the_numerical_disk_between_source_vertices() {
        use crate::geometry::{Coordinates as _, ExactDyadic};

        let context = native_context();
        let source = crate::io::parse_wkt("MULTIPOINT((-1 0),(1 0))").unwrap();
        let disk = SolvedCircle::solve(
            &context.metric,
            &source,
            TopologyDomain::Cartesian,
            None,
            DiskPolicy::Enclosing,
        )
        .unwrap();
        let center = Point::new_raw_xy(0.0, 0.0);
        assert_eq!(disk.center(), Some(center));
        assert_eq!(disk.radius(&context.metric), 1.0);
        let geometry = disk.geometry(&context, DiskAccuracy::Circle).unwrap();
        assert!(geometry.covers_point(center));
        let Shape::Polygon(polygon) = geometry else {
            panic!("the positive numerical disk has a polygonal realization");
        };
        for ring in polygon.rings() {
            let mut points = ring.coords().iter_coords();
            let mut first = points.next().unwrap();
            for last in points {
                let [ax, ay, bx, by] =
                    [first.x, first.y, last.x, last.y].map(ExactDyadic::from_f64);
                let cross = ax
                    .try_product(&by)
                    .unwrap()
                    .try_subtract(ay.try_product(&bx).unwrap())
                    .unwrap();
                let dx = bx.try_subtract(ax).unwrap();
                let dy = by.try_subtract(ay).unwrap();
                let norm = dx
                    .try_product(&dx)
                    .unwrap()
                    .try_add(dy.try_product(&dy).unwrap())
                    .unwrap();
                // Every realized boundary edge stays outside the unit disk.
                assert!(!cross.try_product(&cross).unwrap().cmp(&norm).is_lt());
                first = last;
            }
        }
    }

    #[test]
    fn finite_planar_radius_survives_display_overflow_and_restoration() {
        let metric = crate::crs::ResolvedMetric::retained_planar(2.0);
        let center = Point::new_raw_xy(0.0, 0.0);
        let finite = SolvedCircle::Disk {
            center,
            radius: DiskRadius::from_parts(1e308, 0).unwrap(),
            policy: DiskPolicy::Inscribed,
        };
        let unbounded = SolvedCircle::Unbounded { center };
        assert!(finite.radius(&metric).is_infinite());
        assert!(!finite.same_disk(&unbounded));
        let unbounded_payload = serde_json::to_vec(&SolvedCircleStateV1::from(&unbounded)).unwrap();
        let unbounded_state: SolvedCircleStateV1 =
            serde_json::from_slice(&unbounded_payload).unwrap();
        assert!(unbounded.same_disk(&unbounded_state.restore()));
        let payload = serde_json::to_vec(&SolvedCircleStateV1::from(&finite)).unwrap();
        let restored: SolvedCircleStateV1 = serde_json::from_slice(&payload).unwrap();
        let restored = restored.restore();
        assert!(finite.same_disk(&restored));
        let space = space::Space::new_planar(None, None).unwrap();
        let context = super::super::CircleContext::from_resolved(
            &space,
            &metric,
            Some(crate::DistanceUnit::Meters),
        )
        .unwrap();
        assert!(matches!(
            restored
                .geometry(&context, DiskAccuracy::new(None, true).unwrap())
                .unwrap(),
            Shape::Polygon(_)
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn retained_sphere_context_restores_resolved_radius_and_frame() {
        let space = space::Space::new(
            Frame::new(Some(crate::Crs::new("OGC:CRS84")), None).unwrap(),
            space::GeometryModel::Spherical,
        )
        .unwrap();
        let selection =
            crate::crs::MetricSelection::Sphere(Some(crate::crs::SphereRadius::new(7.0).unwrap()));
        let model = crate::broadcast::resolve_selected_metric_at(
            &space,
            selection,
            None,
            crate::dispatch::MetricOp::MinimumBoundingCircle,
            None,
        )
        .unwrap();
        let metric = crate::crs::ResolvedMetric::from_model(&model).unwrap();
        let context = super::super::CircleContext::from_resolved(&space, &metric, None).unwrap();
        let payload =
            serde_json::to_vec(&super::super::CircleContextStateV1::from(&context)).unwrap();
        let state: super::super::CircleContextStateV1 = serde_json::from_slice(&payload).unwrap();
        let restored = state.restore(space).unwrap();
        assert!(context.same_interpretation(&restored));
        let (
            crate::crs::ResolvedMetric::Geodesic(original),
            crate::crs::ResolvedMetric::Geodesic(restored),
        ) = (&context.metric, &restored.metric)
        else {
            panic!("the retained sphere is a geographic surface");
        };
        assert_eq!(original.geodesic.a.to_bits(), restored.geodesic.a.to_bits());
        assert_eq!(original.geodesic.f.to_bits(), restored.geodesic.f.to_bits());
        assert_eq!(original.frame, restored.frame);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn retained_circle_context_equality_includes_the_resolved_surface() {
        let space = space::Space::new(
            Frame::new(Some(crate::Crs::new("OGC:CRS84")), None).unwrap(),
            space::GeometryModel::Spherical,
        )
        .unwrap();
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = |major| {
            crate::crs::ResolvedMetric::Geodesic(
                crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, major, 0.01, None)
                    .unwrap(),
            )
        };
        let first = super::super::CircleContext::from_resolved(&space, &metric(7.0), None).unwrap();
        let second =
            super::super::CircleContext::from_resolved(&space, &metric(8.0), None).unwrap();
        assert!(!first.same_interpretation(&second));
    }
}
