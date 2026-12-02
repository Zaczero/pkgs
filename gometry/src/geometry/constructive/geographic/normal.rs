//! Original two-record normal images with whole-row admission and publication holds.
//!
//! Raw members remain independent continuous walks. The original row directory
//! owns shared members and EMPTY reconstruction; Clean enters this owner only
//! when the complete requested side of the sole original path is visible.

use std::collections::BTreeMap;

use super::super::metric_disk::{
    DiskAccuracy, DiskRadius, GeographicTravel, SphericalFocus, SphericalFocusPhase,
};
use super::super::offset::row;
use super::source::{
    Edge, admit_planar_longitude_span, focal_continuation_error, focal_phase_unresolved_error,
    reject_focal_parallel,
};
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::interval::{HALF_PI_LOWER, HALF_PI_UPPER, Interval, PI_UPPER};
use crate::geometry::ordinates::{SourceValue, resolve_original_values};
use crate::geometry::space::{GeometryModel, ReinterpretationAdmission};
use crate::geometry::{
    CoordSeq, CoordinateAxes, Coordinates as _, ExactDyadic, ExactRational, ExpansionBudget,
    GeodesicMetric as _, GeometryErrorKind, GeometryKind, LineSeq, MOrdinate, MappedCurveSample,
    OffsetMode, Point, Shape, SharedShapeOwners, SourceArcContext, SourceCurve, TopologyDomain,
    ZOrdinate, approximate_mapped_interval_xy, same_point, same_topological_coordinate,
};

/// Construct complete original two-record normal images in their local domain.
///
/// Raw supports multiple original members on the same row account. A sole
/// selected-sphere normal arc below quarter circumference, or a parallel before
/// its normal reaches a pole, also has a completely visible Clean side.
/// Other Clean cases remain with whole-owner visibility.
pub(crate) fn normal_edge_offset(
    original: &Shape,
    metric: &GeodesicMetric,
    distance: f64,
    tolerance: Option<f64>,
    mode: OffsetMode,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    let mut paths = Vec::new();
    row::collect_paths(
        original,
        &mut paths,
        &mut SharedShapeOwners::for_collections(),
    )?;
    if paths.iter().any(|path| path.len() != 2)
        || (paths.len() > 1 && matches!(mode, OffsetMode::Clean))
    {
        return Ok(None);
    }
    let domain = context.domain();
    let frame = match domain {
        TopologyDomain::Cartesian => metric.frame,
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
    };
    let model = match domain {
        TopologyDomain::Cartesian => {
            crate::crs::ensure_geographic_domain_in_frame(frame, original)?;
            GeometryModel::Planar
        },
        TopologyDomain::Chart(frame) => {
            ReinterpretationAdmission::Chart(frame).row(original.into())?;
            GeometryModel::Chart
        },
        TopologyDomain::Spherical(frame) => {
            ReinterpretationAdmission::Spherical(frame).row(original.into())?;
            GeometryModel::Spherical
        },
    };
    if paths.is_empty() {
        return Ok(Some(original.clone()));
    }
    let working = metric.unit_surface();
    let radius = DiskRadius::from_parts(distance.abs(), 0)?.quotient(metric.geodesic.a)?;
    let focus = if matches!(domain, TopologyDomain::Spherical(_))
        && working.spherical_radius().is_some()
        && !radius
            .compare(DiskRadius::from_parts(
                HALF_PI_LOWER - 64.0 * f64::EPSILON,
                0,
            )?)
            .is_lt()
        && !radius
            .compare(DiskRadius::from_parts(HALF_PI_UPPER, 0)?)
            .is_gt()
    {
        SphericalFocus::classify(distance, metric.geodesic.a)?
    } else {
        None
    };
    let image = NormalImage {
        working: &working,
        travel: GeographicTravel::new(&working, model, budget.operation()),
        frame,
        domain,
        model,
        radius,
        sign: distance.signum(),
        focus,
        target: DiskAccuracy::new(tolerance, false)?.native_tolerance(
            radius,
            radius,
            metric.geodesic.a,
        )?,
    };
    // Admit every original path before any member publishes fields or spends
    // optional capacity. A later unsupported member cannot strand a prefix.
    let mut edges = Vec::with_capacity(paths.len());
    for path in &paths {
        let source = [path.nth_coord(0), path.nth_coord(1)];
        let edge = Edge::new(source, domain, frame)?;
        if !edge.is_point() && !image.admits(source, &edge, mode, distance)? {
            return Ok(None);
        }
        edges.push(edge);
    }
    if let ([edge], [path]) = (edges.as_slice(), paths.as_slice()) {
        let path = *path;
        let result = if edge.is_point() {
            Shape::typed_empty(GeometryKind::LineString, path.axes())
        } else {
            let samples = image.sample(edge, budget.remaining().saturating_sub(2))?;
            image.publish(path, &samples, context, budget)?
        };
        return row::rebuild(original, &mut std::iter::once(result), &mut BTreeMap::new())
            .map(Some);
    }
    // A coarse complete image establishes each member's actual publication
    // minimum. Equal endpoint images occupy one slot, not a hypothetical two.
    // These observations are input-proportional; they grant no generated credit.
    let mut minimum = 0_usize;
    let mut proposals = Vec::with_capacity(edges.len());
    for edge in &edges {
        let samples = if edge.is_point() {
            Vec::new()
        } else {
            image.sample(edge, 0)?
        };
        let count = image.groups(&samples).count();
        minimum = minimum.saturating_add(count);
        proposals.push((samples, count));
    }
    budget.check_additional(minimum)?;
    let mut results = Vec::with_capacity(paths.len());
    for ((path, edge), (coarse, count)) in paths.into_iter().zip(edges).zip(proposals) {
        minimum = minimum.wrapping_sub(count);
        if edge.is_point() {
            results.push(Shape::typed_empty(GeometryKind::LineString, path.axes()));
            continue;
        }
        let result = budget.with_reserved(minimum, |work| {
            // Both interval ends remain in a refined proposal even when the
            // coarse image groups them. Reserve their observations without
            // turning them into a two-coordinate publication requirement.
            let optional = work.remaining().saturating_sub(2);
            let samples = if optional == 0 {
                coarse
            } else {
                image.sample(&edge, optional)?
            };
            image.publish(path, &samples, context, work)
        })?;
        results.push(result);
    }
    row::rebuild(original, &mut results.into_iter(), &mut BTreeMap::new()).map(Some)
}

/// One row's selected-surface sampler and final original-record publication.
struct NormalImage<'metric> {
    working: &'metric GeodesicMetric,
    travel: GeographicTravel<'metric>,
    frame: GeographicFrame,
    domain: TopologyDomain,
    model: GeometryModel,
    radius: DiskRadius,
    sign: f64,
    focus: Option<SphericalFocusPhase>,
    target: f64,
}

impl NormalImage<'_> {
    fn admits(
        &self,
        source: [Point; 2],
        edge: &Edge<'_>,
        mode: OffsetMode,
        distance: f64,
    ) -> Result<bool> {
        let normal = matches!(self.domain, TopologyDomain::Spherical(_));
        let parallel = !normal && same_topological_coordinate(source[0].y, source[1].y);
        if matches!(mode, OffsetMode::Clean)
            && !parallel
            && (!normal || self.working.spherical_radius().is_none())
        {
            return Ok(false);
        }
        if matches!(self.model, GeometryModel::Chart) && !parallel && !edge.affine_meridian()? {
            // Oblique Chart sources additionally need the composing owner's
            // retained output-branch partition.
            return Ok(false);
        }
        if matches!(self.model, GeometryModel::Planar) {
            admit_planar_longitude_span([source[0].x, source[1].x], self.frame)?;
            if !parallel {
                let span = ExactDyadic::from_f64(source[1].x)
                    .try_subtract(ExactDyadic::from_f64(source[0].x))?
                    .abs();
                if span
                    .cmp(&ExactDyadic::from_f64(self.frame.longitude().half_period()))
                    .is_gt()
                    && !self.wide_planar_branch(source, &span)?
                {
                    return Ok(false);
                }
            }
        }
        let parallel_pole = edge.parallel_pole_bounds(self.working, distance.signum())?;
        if matches!(mode, OffsetMode::Raw)
            && let Some((_, bounds)) = parallel_pole
        {
            reject_focal_parallel(self.radius, bounds)?;
        }
        match &self.focus {
            Some(SphericalFocusPhase::Before(_)) => return Ok(true),
            Some(SphericalFocusPhase::Beyond) if matches!(mode, OffsetMode::Raw) => {
                return Err(focal_continuation_error());
            },
            Some(SphericalFocusPhase::Unresolved) => {
                return Err(focal_phase_unresolved_error());
            },
            Some(SphericalFocusPhase::Beyond) | None => {},
        }
        let limit = if self.working.spherical_radius().is_some() {
            std::f64::consts::FRAC_PI_2
        } else if let Some(limit) = crate::crs::normal_radius_lower_bound(&self.working.geodesic) {
            limit
        } else {
            return Ok(false);
        };
        if !self
            .radius
            .compare(DiskRadius::from_parts(limit, 0)?)
            .is_lt()
        {
            return Ok(false);
        }
        if let Some((pole, bounds)) = parallel_pole {
            let lower = bounds.lower;
            if !self
                .radius
                .compare(DiskRadius::from_parts(lower, 0)?)
                .is_lt()
            {
                // A parallel's signed normals are meridians on the same
                // rotationally symmetric measuring surface. Their latitude is
                // independent of source longitude, so an actual pole image
                // classifies the WHOLE interval at native construction
                // resolution. No positional tolerance or sampled zero
                // differential establishes this collapse.
                return Ok(matches!(mode, OffsetMode::Raw)
                    && same_topological_coordinate(self.point_at(edge, 0.0)?.y, pole.y));
            }
        }
        Ok(true)
    }

    /// Admit a wider literal sheet through a complete spherical travel envelope.
    ///
    /// A nonparallel straight source has one sign of meridional velocity, hence
    /// its chosen normal has one sign of longitude travel. Its whole image has
    /// width at most original width plus the greatest longitude displacement.
    /// On the unit sphere, a path staying δ radians from either pole satisfies
    /// `|dλ/ds| <= 1/sin(δ) <= π/(2δ)`. Bound δ for every source parameter
    /// before publication; sampled extrema do not supply this admission.
    fn wide_planar_branch(&self, source: [Point; 2], span: &ExactDyadic) -> Result<bool> {
        if self.working.spherical_radius().is_none() {
            return Ok(false);
        }
        let latitude = source[0].y.abs().max(source[1].y.abs());
        let gap = Interval::exact(self.frame.pole())
            .sub(Interval::exact(latitude))
            .mul(Interval::exact(self.frame.latitude_radians_per_unit()));
        let radius = self.radius.scaled(1.0).next_up();
        let remaining = gap
            .sub(Interval::exact(radius))
            .lower()
            .min(std::f64::consts::FRAC_PI_2);
        if remaining <= 0.0 {
            return Ok(false);
        }
        let displacement = Interval::exact(radius)
            .mul(Interval::exact(PI_UPPER))
            .div(Interval::exact(2.0).mul(Interval::exact(remaining)))
            .div(Interval::exact(self.frame.longitude().radians_per_unit()))
            .upper();
        if !displacement.is_finite() {
            return Ok(false);
        }
        Ok(span
            .clone()
            .try_add(ExactDyadic::from_f64(displacement))?
            .cmp(&ExactDyadic::from_f64(self.frame.longitude().period()))
            .is_lt())
    }

    fn sample(&self, edge: &Edge<'_>, optional: usize) -> Result<Vec<MappedCurveSample>> {
        let source_half_turn = matches!(self.domain, TopologyDomain::Chart(_))
            && edge.chart_branch_needs_station()
            && edge.chart_half_turn()?;
        let endpoints = if source_half_turn {
            Some([self.point_at(edge, 0.0)?, self.point_at(edge, 1.0)?])
        } else {
            None
        };
        let half_turn = if let Some([first, last]) = endpoints {
            let first_key = self.frame.quotient_vertex(first.x, first.y);
            let last_key = self.frame.quotient_vertex(last.x, last.y);
            if first_key == last_key {
                // Direct Chart admission only issues half-turn parallels:
                // oblique carriers use the requested-walk owner. A parallel's
                // normals share latitude, so pole coincidence is whole-image
                // collapse, not merely equal endpoints of a loop.
                false
            } else {
                let source = edge
                    .chart_curve()
                    .expect("a Chart half-turn retains its branch");
                let axis = self.frame.longitude();
                let output = axis
                    .chart_connection(first.x, last.x)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                output.retained().delta_native(axis).is_sign_negative()
                    != source
                        .retained_displacement()
                        .delta_native(axis)
                        .is_sign_negative()
            }
        } else {
            false
        };
        let mut remaining = optional.saturating_sub(usize::from(half_turn));
        let intervals: &[[f64; 2]] = if half_turn {
            &[[0.0, 0.5], [0.5, 1.0]]
        } else {
            &[[0.0, 1.0]]
        };
        let mut samples = Vec::new();
        for &interval in intervals {
            let part = approximate_mapped_interval_xy(
                interval,
                self.domain,
                self.target,
                remaining,
                |parameter| match endpoints {
                    Some([first, _]) if parameter.to_bits() == 0.0_f64.to_bits() => Ok(first),
                    Some([_, last]) if parameter.to_bits() == 1.0_f64.to_bits() => Ok(last),
                    _ => self.point_at(edge, parameter),
                },
                |first, last| self.working.segment_length(first, last),
            )?;
            remaining = remaining.saturating_sub(part.samples.len().saturating_sub(2));
            samples.extend(
                part.samples
                    .into_iter()
                    .skip(usize::from(!samples.is_empty())),
            );
        }
        Ok(samples)
    }

    /// Evaluate one actual normal in the provider's original parameter namespace.
    fn point_at(&self, edge: &Edge<'_>, parameter: f64) -> Result<Point> {
        let center = edge.sample_xy(parameter)?;
        let [east, north] = edge
            .tangent_at(self.working, &ExactRational::from_f64(parameter), center)?
            .expect("a nonconstant source has a physical tangent");
        if let Some(SphericalFocusPhase::Before(focus)) = &self.focus {
            return focused_normal(
                focus,
                edge,
                self.frame,
                center,
                [east, north],
                parameter,
                self.sign,
            );
        }
        let point = self.travel.at_vector(
            center,
            self.radius,
            Point::new_raw_xy(-self.sign * north, self.sign * east),
        )?;
        if self.working.spherical_radius().is_some()
            && same_topological_coordinate(north, 0.0)
            && same_topological_coordinate(east.abs(), 1.0)
            && point.y.abs() >= self.frame.pole().next_down()
        {
            // Direct-geodesic rounding can leave the preceding native cell at
            // a pole. Re-evaluate this meridian's final coordinate, rather than
            // deciding whole-image collapse from a positional tolerance.
            let pole = self
                .frame
                .pole()
                .copysign(self.sign * east * self.frame.latitude_orientation_sign());
            if let Some(latitude) = self.travel.polar_meridian_toward_pole(
                center,
                self.radius,
                self.radius.scaled(1.0),
                1.0,
                pole,
            )? {
                return Ok(Point::new_raw_xy(point.x, latitude));
            }
        }
        Ok(point)
    }

    /// Only construction-resolution coincidence groups records, never tolerance.
    fn groups<'samples>(
        &self,
        samples: &'samples [MappedCurveSample],
    ) -> impl Iterator<Item = &'samples [MappedCurveSample]> {
        samples.chunk_by(|first, last| {
            if matches!(self.model, GeometryModel::Planar) {
                same_point(first.point, last.point)
                    || (same_topological_coordinate(first.point.y, last.point.y)
                        && same_topological_coordinate(first.point.y.abs(), self.frame.pole()))
            } else {
                self.frame.quotient_vertex(first.point.x, first.point.y)
                    == self.frame.quotient_vertex(last.point.x, last.point.y)
            }
        })
    }

    fn publish(
        &self,
        path: &CoordSeq,
        samples: &[MappedCurveSample],
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        budget: &mut ExpansionBudget,
    ) -> Result<Shape> {
        let count = self.groups(samples).count();
        // Complete actual coordinate admission precedes field evaluation.
        budget.add(count)?;
        let axes = path.axes();
        let source = [path.nth_coord(0), path.nth_coord(1)];
        let mut fields = (axes != CoordinateAxes::XY)
            .then(|| SourceCurve::new(source, *context))
            .transpose()?;
        let mut points = Vec::with_capacity(count);
        for group in self.groups(samples) {
            let first = group.first().expect("a sample group has an endpoint");
            let last = group.last().expect("a sample group has an endpoint");
            let mut point = first.point;
            if let Some(fields) = &mut fields {
                let start = first.parameter.to_bits() == 0.0_f64.to_bits();
                let end = last.parameter.to_bits() == 1.0_f64.to_bits();
                let (z, m) = if start && end {
                    let mut values = source
                        .into_iter()
                        .enumerate()
                        .map(|(record, point)| SourceValue::vertex(0, record, point))
                        .collect();
                    resolve_original_values(&mut values, axes, |_| None)?
                } else {
                    fields.sample_ordinates(if start {
                        0.0
                    } else if end {
                        1.0
                    } else {
                        first.parameter
                    })?
                };
                point = Point::new_raw_axes(point.x, point.y, z, m);
            }
            points.push(point);
        }
        if matches!(self.model, GeometryModel::Planar) {
            let first = points.first().expect("a normal image is nonempty");
            let mut extent = [first.x, first.x];
            for point in &points {
                extent[0] = extent[0].min(point.x);
                extent[1] = extent[1].max(point.x);
            }
            admit_planar_longitude_span(extent, self.frame)?;
        }
        let keep_z = axes.has_z() && points.iter().all(|point| point.z().is_some());
        let keep_m = axes.has_m() && points.iter().all(|point| point.m().is_some());
        if axes != CoordinateAxes::XY {
            for point in &mut points {
                *point = Point::new_raw_axes(
                    point.x,
                    point.y,
                    ZOrdinate(if keep_z { point.z() } else { None }),
                    MOrdinate(if keep_m { point.m() } else { None }),
                );
            }
        }
        Ok(match points.as_slice() {
            [] => Shape::typed_empty(GeometryKind::LineString, axes),
            [point] => Shape::Point(*point),
            _ => Shape::LineString(LineSeq::try_new(CoordSeq::try_from_points(&points)?)?),
        })
    }
}

/// Evaluate one selected-sphere normal using its retained near-focus phase.
pub(super) fn focused_normal(
    focus: &SphericalFocus,
    edge: &Edge<'_>,
    frame: GeographicFrame,
    center: Point,
    tangent: [f64; 2],
    parameter: f64,
    side: f64,
) -> Result<Point> {
    let [east, north] = tangent;
    let length = east.hypot(north);
    let direction = if same_topological_coordinate(center.y.abs(), frame.pole())
        && parameter > 0.0
        && parameter < 1.0
    {
        edge.normal_direction_at(parameter)
    } else {
        None
    };
    focus.at(
        frame,
        center,
        [-side * north / length, side * east / length],
        direction,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{MetricModel, SelectedSphere, SphereRadius};
    use crate::geometry::GENERATED_ITEM_LIMIT;

    #[rstest::rstest]
    #[case::left(1.0)]
    #[case::right(-1.0)]
    fn spherical_quarter_turn_retains_distinct_original_normal_endpoints(#[case] sign: f64) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 -10,0 10)").unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let result = normal_edge_offset(
            &source,
            &metric,
            std::f64::consts::FRAC_PI_2 * sign,
            None,
            OffsetMode::Raw,
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the stored distance remains before the spherical focus");
        let Shape::LineString(line) = result else {
            panic!("representably distinct endpoints remain a line");
        };
        let first = line.nth_coord(0);
        let last = line.nth_coord(line.len().wrapping_sub(1));
        assert!(first.y < 0.0 && last.y > 0.0);
    }

    #[test]
    fn spherical_focus_retains_the_original_distance_axis_ratio() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let axis = 2.0 / std::f64::consts::PI;
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, axis, 0.0, None).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 -10,0 10)").unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let result = normal_edge_offset(
            &source,
            &metric,
            1.0,
            None,
            OffsetMode::Raw,
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the retained distance/axis ratio remains before the focus");
        let Shape::LineString(line) = result else {
            panic!("the selected normal image has distinct endpoints");
        };
        let baseline =
            (10.0_f64.to_radians().sin() * std::f64::consts::FRAC_PI_2.cos()).to_degrees();
        let latitude = line.nth_coord(line.len().wrapping_sub(1)).y;
        assert!(latitude > 1.3 * baseline && latitude < 2.0 * baseline);
    }

    #[test]
    fn spherical_focus_accepts_a_proven_pre_focus_ratio_above_lower_pi() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let axis = 7.342_158_190_962_089;
        let distance = 11.533_035_117_110_312;
        let ratio =
            ExactRational::new(ExactDyadic::from_f64(distance), ExactDyadic::from_f64(axis))
                .unwrap();
        assert!(
            ratio
                .try_cmp(&ExactRational::from_f64(HALF_PI_LOWER,))
                .unwrap()
                .is_gt()
        );
        assert_eq!(ratio.round().unwrap().to_bits(), HALF_PI_LOWER.to_bits());
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, axis, 0.0, None).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 -10,0 10)").unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let result = normal_edge_offset(
            &source,
            &metric,
            distance,
            None,
            OffsetMode::Raw,
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the stored ratio is still below the mathematical focus");
        let Shape::LineString(line) = result else {
            panic!("the selected normal image has distinct endpoints");
        };
        let baseline =
            (10.0_f64.to_radians().sin() * std::f64::consts::FRAC_PI_2.cos()).to_degrees();
        let latitude = line.nth_coord(line.len().wrapping_sub(1)).y;
        assert!(latitude > 0.7 * baseline && latitude < 0.95 * baseline);
    }

    #[test]
    fn spherical_focus_rejects_a_proven_post_focus_ratio_rounded_down() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let axis = 2.319_436_200_988_531_6;
        let distance = 3.643_361_864_747_895;
        let ratio =
            ExactRational::new(ExactDyadic::from_f64(distance), ExactDyadic::from_f64(axis))
                .unwrap();
        assert!(
            ratio
                .try_cmp(&ExactRational::from_f64(HALF_PI_LOWER,))
                .unwrap()
                .is_gt()
        );
        assert_eq!(ratio.round().unwrap().to_bits(), HALF_PI_LOWER.to_bits());
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, axis, 0.0, None).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 -10,0 10)").unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let result = normal_edge_offset(
            &source,
            &metric,
            distance,
            None,
            OffsetMode::Raw,
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        );
        let error = result.expect_err("the retained ratio is beyond the spherical focus");
        assert!(error.to_string().contains("global focal family"));
    }

    #[test]
    fn spherical_focus_retains_a_sub_ulp_pi_tail_residual() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let axis = 3_905_598_339_368_982.0;
        let distance = 6_134_899_525_417_045.0;
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, axis, 0.0, None).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 -10,0 10)").unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let result = normal_edge_offset(
            &source,
            &metric,
            distance,
            None,
            OffsetMode::Raw,
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the retained ratio is before the mathematical focus");
        let Shape::LineString(line) = result else {
            panic!("the selected normal image has distinct endpoints");
        };
        let first = line.nth_coord(0);
        let last = line.nth_coord(line.len().wrapping_sub(1));
        // sin(10°) times the retained phase gives about 2.42e-31 degrees.
        assert!(first.y < -1e-32 && first.y > -1e-30);
        assert!(last.y > 1e-32 && last.y < 1e-30);
    }

    #[rstest::rstest]
    #[case::left(1.0, -80.0, 80.0, 5e-15, 7e-15)]
    #[case::right(-1.0, -80.0, 80.0, 0.5e-15, 1.5e-15)]
    #[case::seam(1.0, 100.0, -100.0, 5e-15, 7e-15)]
    fn spherical_focus_uses_an_original_station_that_publishes_at_a_pole(
        #[case] sign: f64,
        #[case] start_longitude: f64,
        #[case] end_longitude: f64,
        #[case] lower: f64,
        #[case] upper: f64,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let latitude = frame.pole().next_down();
        let domain = TopologyDomain::Spherical(frame);
        let edge = Edge::new(
            [
                Point::new_raw_xy(start_longitude, latitude),
                Point::new_raw_xy(end_longitude, latitude),
            ],
            domain,
            frame,
        )
        .unwrap();
        assert_eq!(edge.sample_xy(0.5).unwrap().y, frame.pole());
        let working = metric.unit_surface();
        let distance = std::f64::consts::FRAC_PI_2;
        let radius = DiskRadius::from_parts(distance, 0).unwrap();
        let image = NormalImage {
            working: &working,
            travel: GeographicTravel::new(&working, GeometryModel::Spherical, "offset_curve"),
            frame,
            domain,
            model: GeometryModel::Spherical,
            radius,
            sign,
            focus: SphericalFocus::classify(distance, metric.geodesic.a).unwrap(),
            target: 0.0,
        };
        let point = image.point_at(&edge, 0.5).unwrap();
        // The original gap combines with the focus phase to give about
        // 5.98e-15 or 1.04e-15 degrees; the rounded pole gives 3.51e-15.
        assert!(point.y > lower && point.y < upper, "{}", point.y);
    }

    #[test]
    fn spherical_focus_retains_polar_stations_on_reversed_native_axes() {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let orientation =
            crate::geographic::GeographicAxisOrientation::from_axis_directions(false, false);
        let frame =
            GeographicFrame::try_new_with_orientation(unit, unit, 0.2, orientation).unwrap();
        let metric = GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None).unwrap();
        let latitude = -frame.pole().next_down();
        let longitude = 80.0_f64.to_radians() / 0.11;
        let domain = TopologyDomain::Spherical(frame);
        let edge = Edge::new(
            [
                Point::new_raw_xy(longitude, latitude),
                Point::new_raw_xy(-longitude, latitude),
            ],
            domain,
            frame,
        )
        .unwrap();
        assert_eq!(edge.sample_xy(0.5).unwrap().y, -frame.pole());
        let working = metric.unit_surface();
        let distance = std::f64::consts::FRAC_PI_2;
        let image = NormalImage {
            working: &working,
            travel: GeographicTravel::new(&working, GeometryModel::Spherical, "offset_curve"),
            frame,
            domain,
            model: GeometryModel::Spherical,
            radius: DiskRadius::from_parts(distance, 0).unwrap(),
            sign: 1.0,
            focus: SphericalFocus::classify(distance, metric.geodesic.a).unwrap(),
            target: 0.0,
        };
        let point = image.point_at(&edge, 0.5).unwrap();
        // Physical north is negative native latitude on this frame.
        assert!(point.y < -7e-16 && point.y > -1e-15, "{}", point.y);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn local_parallel_pole_image_admits_one_slot_and_original_endpoint_records() {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            0.0,
            None,
        )
        .unwrap();
        let source = crate::io::parse_wkt("LINESTRING ZM(10 45 2 7,190 45 6 7)").unwrap();
        let context = SourceArcContext::new(TopologyDomain::Chart(metric.frame), None);
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget.add(GENERATED_ITEM_LIMIT.wrapping_sub(1)).unwrap();
        let result = normal_edge_offset(
            &source,
            &metric,
            std::f64::consts::FRAC_PI_4,
            None,
            OffsetMode::Raw,
            &context,
            &mut budget,
        )
        .unwrap()
        .expect("a native pole image is an admitted local collapse");
        let Shape::Point(point) = result else {
            panic!("the complete parallel image occupies one physical pole");
        };
        assert_eq!(budget.remaining(), 0);
        assert_eq!(point.y, 90.0);
        assert_eq!(point.z(), Some(4.0));
        assert_eq!(point.m(), Some(7.0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn resolved_parallel_branches_admit_complete_two_coordinate_images() {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            0.0,
            None,
        )
        .unwrap();
        let context = SourceArcContext::new(TopologyDomain::Chart(metric.frame), None);
        for input in ["LINESTRING(10 0,160 0)", "LINESTRING(0 0,-180 0)"] {
            let source = crate::io::parse_wkt(input).unwrap();
            let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
            budget.add(GENERATED_ITEM_LIMIT.wrapping_sub(2)).unwrap();
            let result = normal_edge_offset(
                &source,
                &metric,
                0.1,
                Some(f64::MAX),
                OffsetMode::Raw,
                &context,
                &mut budget,
            )
            .unwrap()
            .expect("the emitted endpoints retain the actual Chart branch");
            let Shape::LineString(line) = result else {
                panic!("the complete parallel image is a line");
            };
            assert_eq!(line.len(), 2, "{input}");
            assert_eq!(budget.remaining(), 0, "{input}");
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn raw_member_refinement_preserves_later_original_publication() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!("the original CRS is geographic");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(metric.frame), None);
        let source = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING EMPTY,LINESTRING(-40 20,40 20),GEOMETRYCOLLECTION(LINESTRING(120 -20,120 20)))",
        )
        .unwrap();
        let mut paths = Vec::new();
        row::collect_paths(
            &source,
            &mut paths,
            &mut SharedShapeOwners::for_collections(),
        )
        .unwrap();
        let first = Shape::LineString(LineSeq::try_new(paths[0].clone()).unwrap());
        let unrestricted = normal_edge_offset(
            &first,
            &metric,
            0.1,
            None,
            OffsetMode::Raw,
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .unwrap();
        let Shape::LineString(unrestricted) = unrestricted else {
            panic!("the first original image is nonconstant");
        };
        assert!(
            unrestricted.len() > 2,
            "the first member can spend optional capacity"
        );
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget.add(GENERATED_ITEM_LIMIT.wrapping_sub(4)).unwrap();
        let output = normal_edge_offset(
            &source,
            &metric,
            0.1,
            None,
            OffsetMode::Raw,
            &context,
            &mut budget,
        )
        .unwrap()
        .unwrap();
        assert_eq!(budget.remaining(), 0);
        let Shape::GeometryCollection(members) = &output else {
            panic!("the original row retains its member tree");
        };
        let [first, _, Shape::GeometryCollection(_), ..] = members.as_slice() else {
            panic!("the nested collection retains its third member slot");
        };
        assert!(first.is_empty());
        let mut paths = Vec::new();
        row::collect_paths(
            &output,
            &mut paths,
            &mut SharedShapeOwners::for_collections(),
        )
        .unwrap();
        assert_eq!(paths.len(), 2);
        assert!(paths.iter().all(|path| path.len() == 2));
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn later_oblique_chart_member_leaves_the_original_account_unspent() {
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let context = SourceArcContext::new(TopologyDomain::Chart(metric.frame), None);
        let source = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING(-40 20,40 20),LINESTRING(80 -20,90 20))",
        )
        .unwrap();
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget.add(7).unwrap();
        assert!(
            normal_edge_offset(
                &source,
                &metric,
                10_000.0,
                None,
                OffsetMode::Raw,
                &context,
                &mut budget,
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(budget.used(), 7);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn collapsed_raw_members_reserve_only_their_actual_sites_and_original_records() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!("the original CRS is geographic");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let context = SourceArcContext::new(TopologyDomain::Cartesian, None);
        let source = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION ZM(LINESTRING ZM(0 0 2 10,1e-320 1e-320 6 10),LINESTRING ZM(2e-320 2e-320 10 20,3e-320 3e-320 18 30))",
        )
        .unwrap();
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget.add(GENERATED_ITEM_LIMIT.wrapping_sub(2)).unwrap();
        let result = normal_edge_offset(
            &source,
            &metric,
            0.1,
            None,
            OffsetMode::Raw,
            &context,
            &mut budget,
        )
        .unwrap()
        .unwrap();
        assert_eq!(budget.remaining(), 0);
        let Shape::GeometryCollection(parts) = result else {
            panic!("the original collection retains both member slots");
        };
        let [Shape::Point(first), Shape::Point(last), ..] = parts.as_slice() else {
            panic!("the first two normal images are unresolved at their displaced native scale");
        };
        assert_eq!(first.z(), Some(4.0));
        assert_eq!(first.m(), Some(10.0));
        assert_eq!(last.z(), Some(14.0));
        assert_eq!(last.m(), None);
    }
}
