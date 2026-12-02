//! Positional refinement of one continuous mapped original-source interval.
//!
//! The caller owns coordinate-map and cut/domain admission. This owner samples
//! only XY, retains the original source parameter and reuses inherited samples.
//! Attributes and construction incidence are resolved after interval selection.

use super::{SourceCurve, SourceCurveGeometry};
use crate::error::{ErrorKind, Result};
use crate::geometry::segments::projection::segment_projection;
use crate::geometry::{
    ChartMetric, GeometryErrorKind, Point, Segment, SourceArcContext, TopologyDomain,
};

/// One image sample with its parameter on the owning continuous sampler.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MappedCurveSample<P = Point> {
    /// Sampler parameter in `[0, 1]`; original curves retain their unsplit fraction.
    pub(crate) parameter: f64,
    /// Target XY before final incidence and selected-region publication.
    pub(crate) point: P,
}

/// Ordered positional approximation of an admitted continuous source interval.
///
/// A work plateau retains a complete interval and its best available samples.
/// It does not prove a coordinate-domain failure, establish coherent topology,
/// or authorize a vertex-only replacement for whole-shape conversion.
pub(crate) struct MappedSourceInterval<P = Point> {
    /// Increasing sampler parameters, including both admitted interval ends.
    pub(crate) samples: Vec<MappedCurveSample<P>>,
    /// Whether positional refinement stopped at its numerical or work plateau.
    /// The construction owner still owes valid complete output.
    pub(crate) plateau: bool,
}

struct PendingInterval<P> {
    start: MappedCurveSample<P>,
    middle: MappedCurveSample<P>,
    end: MappedCurveSample<P>,
}

/// Five ordered samples used to assess one continuous mapped interval.
///
/// The owning coordinate representation supplies its projection, ordering and
/// numerical floor. These loans end before the interval is split or published.
pub(crate) struct MappedIntervalProbe<'sample, P> {
    /// Start and end in original sampler traversal order.
    pub(crate) ends: [&'sample P; 2],
    /// Quarter, midpoint and three-quarter samples in that same order.
    pub(crate) interior: [&'sample P; 3],
}

// This bounds estimator work per admitted original interval, not input size or
// generated geometry for the complete operation. Plateau output remains complete.
#[expect(
    clippy::decimal_literal_representation,
    reason = "this is an estimator work count, not an encoded bit pattern"
)]
const SAMPLE_WORK_LIMIT: usize = 65_536;

impl<'metric, M: ChartMetric + 'metric> SourceCurve<'_, 'metric, M> {
    /// Numerical clamped projection onto this curve's represented XY model.
    ///
    /// This is not a source-parameter accuracy certificate. Generated normal
    /// inversions must retain Unqualified request provenance; explicitly chosen
    /// original sample parameters do not need this inverse operation.
    pub(crate) fn projection_parameter(&self, point: Point) -> Result<f64> {
        Ok(self.project_image_sample(point)?.0)
    }

    /// Approximate the XY image of an already admitted continuous interval.
    ///
    /// `interval` is an increasing subinterval of the original `[0, 1]` source
    /// parameter. Known representation cuts and source turns must be partitioned
    /// before this call. `distance` measures target point separation in the same
    /// natural distance units as `tolerance`: CRS-ellipsoid metres for geographic
    /// targets, native coordinate units otherwise.
    ///
    /// Quarter, midpoint and three-quarter samples probe the target edge image.
    /// Clamped projection with monotone sample order avoids refining nonlinear
    /// progress along the same image while retaining sampled reversals and
    /// inflections. Projection follows the target's literal plane, retained
    /// chart or normal-sphere arc; the supplied metric measures the residual.
    /// This is an adaptive estimator, not a certified whole-interval maximum.
    /// Original source parameters survive every split; Z/M never enters the
    /// refinement criterion or contributes additional samples.
    #[cfg(test)]
    pub(crate) fn approximate_mapped_xy(
        &self,
        interval: [f64; 2],
        target: TopologyDomain,
        tolerance: f64,
        mut map: impl FnMut(Point) -> Result<Point>,
        distance: impl Fn(Point, Point) -> f64,
    ) -> Result<MappedSourceInterval> {
        use crate::geometry::generated_budget::GENERATED_ITEM_LIMIT;

        approximate_mapped_interval_xy(
            interval,
            target,
            tolerance,
            GENERATED_ITEM_LIMIT,
            |parameter| map(self.sample_xy(parameter)?),
            distance,
        )
    }

    /// Numerical target-edge correspondence for the positional estimator.
    ///
    /// This proposes a clamped parameter on the represented edge, not a source
    /// provenance certificate or an ellipsoidal nearest-point result.
    fn project_image_sample(&self, point: Point) -> Result<(f64, Point)> {
        let fraction = match &self.curve {
            SourceCurveGeometry::Point | SourceCurveGeometry::Spherical { arc: None, .. } => 0.0,
            SourceCurveGeometry::Planar => {
                let [start, end] = self.source;
                let projection = segment_projection(point, Segment {
                    start: start.into(),
                    end: end.into(),
                })?;
                return Ok((
                    projection.fraction(),
                    projection.interpolate_point(start, end)?,
                ));
            },
            SourceCurveGeometry::Chart(edge) => edge.projection_parameter(point)?,
            SourceCurveGeometry::Spherical {
                frame,
                arc: Some(arc),
            } => {
                let normal = frame.spherical_direction(point)?;
                let (midpoint, tangent) = arc.differential(0.0);
                let dot = |basis: [f64; 3]| {
                    normal[0] * basis[0] + normal[1] * basis[1] + normal[2] * basis[2]
                };
                let angle =
                    crate::geometry::ExactRational::from_dyadic(arc.angle().clone()).round()?;
                if angle > 0.0 {
                    (0.5 + dot(tangent).atan2(dot(midpoint)) / angle).clamp(0.0, 1.0)
                } else {
                    // The conditioned extent can lie below binary64 range.
                    // Its midpoint is the available positional comparison;
                    // original endpoint identity remains with publication.
                    0.5
                }
            },
        };
        Ok((fraction, self.sample_xy(fraction)?))
    }
}

/// Approximate the XY image of an already admitted continuous interval.
///
/// `interval` is an increasing subinterval of the sampler's `[0, 1]`
/// parameter. Original curves use their original source parameter; native
/// computational arcs may use a different continuous parameter. Known
/// representation cuts and source turns must be partitioned before this
/// call. `distance` measures target point separation in the same
/// natural distance units as `tolerance`: CRS-ellipsoid metres for geographic
/// targets, native coordinate units otherwise.
///
/// Quarter, midpoint and three-quarter samples probe the target edge image.
/// Clamped projection with monotone sample order avoids refining nonlinear
/// progress along the same image while retaining sampled reversals and
/// inflections. Projection follows the target's literal plane, retained
/// chart or normal-sphere arc; the supplied metric measures the residual.
/// This is an adaptive estimator, not a certified whole-interval maximum.
/// Chosen sampler parameters survive every split; Z/M never enters the
/// refinement criterion or contributes additional samples.
///
/// `interior_limit` bounds optional publication beyond the two admitted
/// endpoints. Reaching it retains a complete interval and reports a plateau;
/// the caller charges the actual published records after coalescing sites.
pub(crate) fn approximate_mapped_interval_xy(
    interval: [f64; 2],
    target: TopologyDomain,
    tolerance: f64,
    interior_limit: usize,
    sample_xy: impl FnMut(f64) -> Result<Point>,
    distance: impl Fn(Point, Point) -> f64,
) -> Result<MappedSourceInterval> {
    try_approximate_mapped_interval_xy(
        interval,
        target,
        tolerance,
        interior_limit,
        sample_xy,
        distance,
    )
}

/// Adaptive interval subdivision independent of coordinate representation.
///
/// The caller admits domain/cuts and supplies an assessment in its own units.
/// The assessment must account for its representation's observable resolution;
/// neither this loop nor successful sample agreement is a continuum certificate.
/// Native and rational tile samples share ordering, work bounds, inherited
/// evaluations and complete plateau output through this owner.
pub(crate) fn try_approximate_mapped_interval<P: Clone, E: From<crate::error::Error>>(
    interval: [f64; 2],
    tolerance: f64,
    interior_limit: usize,
    mut sample_position: impl FnMut(f64) -> std::result::Result<P, E>,
    mut acceptable: impl FnMut(MappedIntervalProbe<'_, P>) -> std::result::Result<bool, E>,
) -> std::result::Result<MappedSourceInterval<P>, E> {
    if !tolerance.is_finite() || tolerance < 0.0 {
        return Err(
            crate::error::Error::from(GeometryErrorKind::NonNegativeFinite("tolerance", tolerance))
                .into(),
        );
    }
    let [lower, upper] = interval;
    debug_assert!(0.0 <= lower && lower < upper && upper <= 1.0);
    let mut sample = |parameter| -> std::result::Result<MappedCurveSample<P>, E> {
        Ok(MappedCurveSample {
            parameter,
            point: sample_position(parameter)?,
        })
    };
    let start = sample(lower)?;
    let middle = sample(lower.midpoint(upper))?;
    let end = sample(upper)?;
    let mut evaluations = 3_usize;
    let mut samples = vec![start.clone()];
    let mut pending = vec![PendingInterval { start, middle, end }];
    let mut plateau = false;
    // A split commits its shared midpoint to the eventual ordered output even
    // while its two children are pending. Reserve it now, not during emission.
    let mut interiors = 0_usize;
    while let Some(interval) = pending.pop() {
        let PendingInterval { start, middle, end } = interval;
        let before = start.parameter.midpoint(middle.parameter);
        let after = middle.parameter.midpoint(end.parameter);
        if before <= start.parameter
            || after >= end.parameter
            || evaluations > SAMPLE_WORK_LIMIT.saturating_sub(2)
        {
            // There is no finer useful binary64 parameter. Retain the
            // existing midpoint rather than discarding completed work.
            if interiors < interior_limit
                && middle.parameter > start.parameter
                && middle.parameter < end.parameter
            {
                samples.push(middle);
                interiors = interiors.wrapping_add(1);
            }
            samples.push(end);
            plateau = true;
            continue;
        }
        let quarter = sample(before)?;
        let three_quarter = sample(after)?;
        evaluations = evaluations.wrapping_add(2);
        if acceptable(MappedIntervalProbe {
            ends: [&start.point, &end.point],
            interior: [&quarter.point, &middle.point, &three_quarter.point],
        })? {
            samples.push(end);
        } else if interiors == interior_limit {
            samples.push(end);
            plateau = true;
        } else {
            interiors = interiors.wrapping_add(1);
            pending.push(PendingInterval {
                start: middle.clone(),
                middle: three_quarter,
                end,
            });
            pending.push(PendingInterval {
                start,
                middle: quarter,
                end: middle,
            });
        }
    }
    Ok(MappedSourceInterval { samples, plateau })
}

/// Native publication-resolution allowance in the supplied distance units.
///
/// Inward neighbours remain finite at stored extrema. This eightfold allowance
/// is a working-coordinate floor, not a certified source/kernel error bound.
/// Interval sampling and final stored-coordinate checks share this floor.
pub(crate) fn mapped_coordinate_floor(
    points: impl IntoIterator<Item = Point>,
    distance: impl Fn(Point, Point) -> f64,
) -> f64 {
    points
        .into_iter()
        .map(|point| {
            let x = if point.x >= 0.0 {
                point.x.next_down()
            } else {
                point.x.next_up()
            };
            let y = if point.y >= 0.0 {
                point.y.next_down()
            } else {
                point.y.next_up()
            };
            distance(point, Point::new_raw_xy(x, y))
        })
        .fold(0.0_f64, f64::max)
        * 8.0
}

/// Estimate a native-coordinate image while preserving sampler-owned feedback.
///
/// Source-linked samplers can report a changed native path independently of an
/// ordinary coordinate failure; either outcome leaves this attempt uncommitted.
pub(crate) fn try_approximate_mapped_interval_xy<E: From<crate::error::Error>>(
    interval: [f64; 2],
    target: TopologyDomain,
    tolerance: f64,
    interior_limit: usize,
    mut sample_xy: impl FnMut(f64) -> std::result::Result<Point, E>,
    distance: impl Fn(Point, Point) -> f64,
) -> std::result::Result<MappedSourceInterval, E> {
    try_approximate_mapped_interval(
        interval,
        tolerance,
        interior_limit,
        |parameter| Ok(sample_xy(parameter)?.to_xy()),
        |probe| {
            let [start, end] = probe.ends;
            let curve = SourceCurve::<crate::crs::GeodesicMetric>::new(
                [*start, *end],
                SourceArcContext::new(target, None),
            );
            let mut estimate = 0.0_f64;
            match curve {
                Ok(curve) => {
                    let mut previous_fraction = 0.0;
                    for actual in probe.interior {
                        let (fraction, expected) = curve.project_image_sample(*actual)?;
                        if fraction < previous_fraction {
                            estimate = f64::INFINITY;
                        }
                        previous_fraction = fraction;
                        estimate = estimate.max(distance(*actual, expected));
                    }
                },
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
                    ) =>
                {
                    // Undefined endpoint interpolation does not reject the
                    // source image; the estimator splits this interval.
                    estimate = f64::INFINITY;
                },
                Err(error) => return Err(error.into()),
            }
            let floor = mapped_coordinate_floor([*start, *probe.interior[1], *end], &distance);
            Ok(estimate <= (tolerance * 0.5).max(floor))
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geographic::GeographicFrame;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::{GeodesicMetric as _, MOrdinate, ZOrdinate};

    fn planar_distance(a: Point, b: Point) -> f64 {
        (b.x - a.x).hypot(b.y - a.y)
    }

    #[rstest::rstest]
    #[case::no_optional_records(0)]
    #[case::one_optional_record(1)]
    #[case::three_optional_records(3)]
    fn optional_publication_limit_retains_the_complete_original_interval(
        #[case] interior_limit: usize,
    ) {
        let image = approximate_mapped_interval_xy(
            [0.25, 0.75],
            TopologyDomain::Cartesian,
            0.0,
            interior_limit,
            |parameter| Ok(Point::new_raw_xy(parameter, parameter * parameter)),
            planar_distance,
        )
        .unwrap();
        assert!(image.plateau);
        assert_eq!(image.samples.len(), interior_limit.wrapping_add(2));
        assert_eq!(image.samples.first().unwrap().parameter, 0.25);
        assert_eq!(image.samples.last().unwrap().parameter, 0.75);
        for pair in image.samples.array_windows::<2>() {
            assert!(pair[0].parameter < pair[1].parameter);
        }
        for sample in image.samples {
            assert_eq!(sample.point.x, sample.parameter);
            assert_eq!(sample.point.y, sample.parameter * sample.parameter);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn mapped_chart_inflection_refines_beyond_the_exact_midpoint_chord() {
        let frame = GeographicFrame::crs84();
        let source_space = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let map = SpaceCoordinateTransform::new(&source_space, target, TransformOptions::default())
            .unwrap();
        let curve = SourceCurve::<crate::crs::GeodesicMetric>::new(
            [
                Point::new_raw_xy(-45.0, -80.0),
                Point::new_raw_xy(45.0, 80.0),
            ],
            SourceArcContext::new(TopologyDomain::Chart(frame), None),
        )
        .unwrap();
        let approximation = curve
            .approximate_mapped_xy(
                [0.0, 1.0],
                TopologyDomain::Cartesian,
                1_000.0,
                |point| map.map_sample_xy(point),
                planar_distance,
            )
            .unwrap();
        assert!(!approximation.plateau);
        assert!(approximation.samples.len() > 2);
        let mercator_y = |latitude: f64| {
            6_378_137.0
                * (std::f64::consts::FRAC_PI_4 + latitude.to_radians() * 0.5)
                    .tan()
                    .ln()
        };
        for pair in approximation.samples.array_windows::<2>() {
            let [start, end] = *pair;
            for step in 1..16 {
                let fraction = f64::from(step) / 16.0;
                let parameter = start.parameter + fraction * (end.parameter - start.parameter);
                let expected = Point::new_raw_xy(
                    (-45.0 + 90.0 * parameter).to_radians() * 6_378_137.0,
                    mercator_y(-80.0 + 160.0 * parameter),
                );
                let dx = end.point.x - start.point.x;
                let dy = end.point.y - start.point.y;
                let along = ((expected.x - start.point.x) * dx + (expected.y - start.point.y) * dy)
                    / (dx * dx + dy * dy);
                let closest = Point::new_raw_xy(
                    start.point.x + along.clamp(0.0, 1.0) * dx,
                    start.point.y + along.clamp(0.0, 1.0) * dy,
                );
                assert!(planar_distance(expected, closest) <= 1_000.0);
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn mapped_spherical_identity_uses_target_spherical_edges_without_growth() {
        let frame = GeographicFrame::crs84();
        let space = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let map = SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
            .unwrap();
        let curve = SourceCurve::<crate::crs::GeodesicMetric>::new(
            [
                Point::new_raw_xy(-45.0, 80.0),
                Point::new_raw_xy(45.0, 80.0),
            ],
            SourceArcContext::new(TopologyDomain::Spherical(frame), None),
        )
        .unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(
            &crate::crs::metric_model(space.crs_str()).unwrap(),
        )
        .unwrap();
        let approximation = curve
            .approximate_mapped_xy(
                [0.0, 1.0],
                TopologyDomain::Spherical(frame),
                0.1,
                |point| map.map_sample_xy(point),
                |a, b| metric.segment_length(a, b),
            )
            .unwrap();
        assert!(!approximation.plateau);
        assert_eq!(approximation.samples.len(), 2);
        let chart = curve
            .approximate_mapped_xy(
                [0.0, 1.0],
                TopologyDomain::Chart(frame),
                100.0,
                |point| map.map_sample_xy(point),
                |a, b| metric.segment_length(a, b),
            )
            .unwrap();
        assert!(chart.samples.len() > 2);
        assert!(chart.samples.iter().any(|sample| sample.point.y > 82.0));
    }

    #[rstest::rstest]
    #[case::planar(GeometryModel::Planar)]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn mapped_meridian_does_not_refine_a_change_of_parameter(#[case] target_model: GeometryModel) {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let target = Space::new(Frame::Crs(crs_arc_static("OGC:CRS84")), target_model).unwrap();
        let target_domain = match target_model {
            GeometryModel::Planar => TopologyDomain::Cartesian,
            GeometryModel::Chart => TopologyDomain::Chart(GeographicFrame::crs84()),
            GeometryModel::Spherical => TopologyDomain::Spherical(GeographicFrame::crs84()),
        };
        let map =
            SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                .unwrap();
        let northing = 6_378_137.0
            * (std::f64::consts::FRAC_PI_4 + 80.0_f64.to_radians() * 0.5)
                .tan()
                .ln();
        let curve = SourceCurve::new(
            [
                Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(0.0))),
                Point::new_raw_axes(
                    0.0,
                    northing,
                    ZOrdinate(Some(110.0)),
                    MOrdinate(Some(100.0)),
                ),
            ],
            SourceArcContext::cartesian(),
        )
        .unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(
            &crate::crs::metric_model(target.crs_str()).unwrap(),
        )
        .unwrap();
        let approximation = curve
            .approximate_mapped_xy(
                [0.0, 1.0],
                target_domain,
                0.0,
                |point| map.map_sample_xy(point),
                |a, b| metric.segment_length(a, b),
            )
            .unwrap();
        assert!(!approximation.plateau);
        assert_eq!(approximation.samples.len(), 2);
        assert!(approximation.samples[0].point.y.abs() < 1.0e-10);
        assert!((approximation.samples[1].point.y - 80.0).abs() < 1.0e-10);
    }

    #[test]
    fn mapped_planar_samples_keep_backtracking_on_the_target_chord() {
        let curve = SourceCurve::new(
            [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 0.0)],
            SourceArcContext::cartesian(),
        )
        .unwrap();
        let approximation = curve
            .approximate_mapped_xy(
                [0.0, 1.0],
                TopologyDomain::Cartesian,
                0.001,
                |point| {
                    let x = point.x + 0.4 * (std::f64::consts::TAU * point.x).sin();
                    Ok(Point::new_raw_xy(x, 0.0))
                },
                planar_distance,
            )
            .unwrap();
        assert!(approximation.samples.len() > 2);
        assert!(
            approximation
                .samples
                .array_windows::<2>()
                .any(|[start, end]| start.point.x > end.point.x),
            "positional chord agreement does not erase a sampled reversal"
        );
    }

    #[test]
    fn inherited_samples_keep_original_interval_parameters_without_attribute_work() {
        use std::collections::BTreeSet;

        let mut curve = SourceCurve::new(
            [
                Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(0.0))),
                Point::new_raw_axes(1.0, 0.0, ZOrdinate(Some(110.0)), MOrdinate(Some(100.0))),
            ],
            SourceArcContext::cartesian(),
        )
        .unwrap();
        let mut sampled = BTreeSet::new();
        let approximation = curve
            .approximate_mapped_xy(
                [0.25, 0.75],
                TopologyDomain::Cartesian,
                0.001,
                |point| {
                    assert!(
                        sampled.insert(point.x.to_bits()),
                        "inherited samples are reused"
                    );
                    assert_eq!(point.z(), None);
                    assert_eq!(point.m(), None);
                    Ok(Point::new_raw_xy(point.x.powi(3), point.x.powi(2)))
                },
                planar_distance,
            )
            .unwrap();
        assert!(!approximation.plateau);
        assert!(approximation.samples.len() > 2);
        assert_eq!(approximation.samples.first().unwrap().parameter, 0.25);
        assert_eq!(approximation.samples.last().unwrap().parameter, 0.75);
        for sample in approximation.samples {
            assert!((sample.point.x - sample.parameter.powi(3)).abs() < 1.0e-15);
            let (z, m) = curve.sample_ordinates(sample.parameter).unwrap();
            assert!((z.0.unwrap() - (10.0 + 100.0 * sample.parameter)).abs() < 1.0e-12);
            assert!((m.0.unwrap() - 100.0 * sample.parameter).abs() < 1.0e-12);
        }
    }
}
