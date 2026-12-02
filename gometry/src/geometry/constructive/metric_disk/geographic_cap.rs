//! Model-native geographic cap proposals over an admitted construction domain.
//!
//! The retained radius stays authoritative while candidate travel and sampling
//! improve a complete polygon. Intrinsic edge checks share the clearance
//! frontier and operation budget; only the eventual publisher charges vertices.

use super::intrinsic::IntrinsicBoundary;
use super::poles::DiskPoleRelations;
use super::quality::{DiskAccuracy, DiskPolicy, circle_samples, finer_target, unit_direction};
use super::radius::DiskRadius;
use super::travel::GeographicTravel;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geographic::{GeographicRing, RingSummary};
use crate::geometry::space::GeometryModel;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeq, ExactDyadic, ExpansionBudget, GeodesicMetric as _, GeometryErrorKind, Point, Polygon,
    ProposalCapacity, Ring, TopologyDomain, mapped_coordinate_floor,
};

/// Cardinal observations keep a proper spherical cap's proxy chords regional.
pub(in crate::geometry::constructive) const CAP_OBSERVATION_SITES: usize = 4;

/// Whether this proposal owes its own published ring or only comparison sites.
#[derive(Clone, Copy)]
pub(in crate::geometry::constructive) enum CapProposalPurpose {
    Publication,
    /// The composing row withholds optional observations already used elsewhere.
    Comparison {
        held: usize,
    },
}

impl CapProposalPurpose {
    fn capacity(self, budget: &ExpansionBudget) -> Result<ProposalCapacity<'_>> {
        match self {
            Self::Publication => Ok(budget.proposal_capacity(0)),
            Self::Comparison { held } => {
                // Cardinal sites condition one input disk's complete boundary;
                // closure is stored only in this temporary proposal.
                budget
                    .proposal_capacity(CAP_OBSERVATION_SITES)
                    .with_temporary_capacity(1)
                    .reserve(held.min(budget.remaining()))
            },
        }
    }

    const fn publication(self, count: usize) -> usize {
        match self {
            Self::Publication => count,
            Self::Comparison { .. } => 0,
        }
    }
}

struct Candidate {
    proposal: CapProposal,
    error: f64,
}

/// One qualified cap and the sampled physical sites used to observe it.
///
/// Comparison drawings retain `pole_values()` in this boundary's own channel;
/// a sole publisher can consume the complete polygon.
pub(in crate::geometry::constructive) struct CapProposal {
    /// Selected native polygon, including any directed pole-port occurrences.
    polygon: Polygon,
    /// Nonclosing sampled physical sites; temporary pole bridges are excluded.
    pub(in crate::geometry::constructive) observations: usize,
    /// Original geometric cap values, before a consumer selects its complement.
    poles: [Option<(Point, i64)>; 2],
}

impl CapProposal {
    /// The qualified closed boundary, including any directed Chart pole ports.
    pub(in crate::geometry::constructive) const fn boundary(&self) -> &CoordSeq {
        self.polygon
            .shell()
            .expect("a qualified cap has a finite shell")
            .coords()
    }

    /// Strict source-pole values for this cap's own comparison channel.
    pub(in crate::geometry::constructive) fn pole_values(
        &self,
    ) -> impl Iterator<Item = (Point, i64)> + '_ {
        self.poles.iter().copied().flatten()
    }

    /// Transfer the complete qualified cap to its sole publisher.
    pub(super) fn into_polygon(self) -> Polygon {
        self.polygon
    }
}

/// Consecutive sampled occurrences of one physical site on the circle.
struct SiteGroup {
    first: f64,
    last: f64,
    point: Point,
}

/// Collapse consecutive physical sites while retaining their directed entry and exit.
fn site_groups(samples: Vec<(f64, Point)>, same: impl Fn(Point, Point) -> bool) -> Vec<SiteGroup> {
    let mut groups: Vec<SiteGroup> = Vec::with_capacity(samples.len());
    for (parameter, point) in samples {
        if let Some(last) = groups.last_mut()
            && same(last.point, point)
        {
            last.last = parameter;
        } else {
            groups.push(SiteGroup {
                first: parameter,
                last: parameter,
                point,
            });
        }
    }
    if groups.len() > 1
        && groups
            .last()
            .zip(groups.first())
            .is_some_and(|(last, first)| same(last.point, first.point))
    {
        let last = groups.pop().expect("a repeated closing group exists");
        groups
            .first_mut()
            .expect("the leading group survives closing merge")
            .first = last.first;
    }
    groups
}

/// Issue the incoming and outgoing Chart gauges of a sampled pole.
///
/// The same selected direct geodesic supplies its transported tangent. The
/// two opposite circle-tangent directions are two ports of one physical node,
/// not a new geometric segment or an original field occurrence.
fn pole_ports(
    travel: &GeographicTravel<'_>,
    center: Point,
    radius: DiskRadius,
    parameter: f64,
    point: Point,
) -> Result<[Point; 2]> {
    travel.circle_pole_ports(center, radius, unit_direction(parameter), point)
}

/// Realize the sampled cycle, retaining both directed gauges at each Chart pole.
fn circle_sites(
    groups: Vec<SiteGroup>,
    pole_bridges: usize,
    travel: &GeographicTravel<'_>,
    center: Point,
    radius: DiskRadius,
    model: GeometryModel,
) -> Result<Vec<Point>> {
    let frame = travel.metric().frame;
    let mut points =
        Vec::with_capacity(groups.len().saturating_add(pole_bridges).saturating_add(1));
    for group in groups {
        if matches!(model, GeometryModel::Chart)
            && crate::geometry::same_topological_coordinate(group.point.y.abs(), frame.pole())
        {
            let first = pole_ports(travel, center, radius, group.first, group.point)?;
            let last = if group.first.to_bits() == group.last.to_bits() {
                first
            } else {
                pole_ports(travel, center, radius, group.last, group.point)?
            };
            points.extend([first[0], last[1]]);
        } else {
            points.push(group.point);
        }
    }
    let first = *points
        .first()
        .expect("an admitted cap samples a nonempty cycle");
    points.push(first);
    Ok(points)
}

/// Propose a positive cap after complete source/generated-domain admission.
///
/// `reference_radius` sets the buffer automatic target; Circle quality uses the
/// represented boundary scale. The cap is at most a hemisphere on a sphere, or
/// lies in the shared qualified local ellipsoidal domain. Publication is left
/// to the owner that chooses cap versus complement.
pub(in crate::geometry::constructive) fn propose(
    center: Point,
    radius: DiskRadius,
    reference_radius: DiskRadius,
    maximum_travel: DiskRadius,
    metric: &GeodesicMetric,
    model: GeometryModel,
    accuracy: DiskAccuracy,
    policy: DiskPolicy,
    purpose: CapProposalPurpose,
    budget: &ExpansionBudget,
) -> Result<CapProposal> {
    debug_assert!(!radius.is_zero());
    debug_assert!(radius.compare(maximum_travel).is_lt());
    let working = metric.unit_surface();
    let travel = GeographicTravel::new(&working, model, budget.operation());
    let domain = match model {
        GeometryModel::Planar => TopologyDomain::Cartesian,
        GeometryModel::Chart => TopologyDomain::Chart(metric.frame),
        GeometryModel::Spherical => TopologyDomain::Spherical(metric.frame),
    };
    let boundary_scale = if metric.spherical_radius().is_some() {
        let angle = radius.scaled(1.0);
        if angle == 0.0 {
            radius
        } else {
            DiskRadius::from_parts(angle.sin().abs(), 0)?
        }
    } else {
        radius
    };
    let requested =
        accuracy.working_tolerance(reference_radius, boundary_scale, metric.geodesic.a, 1.0)?;
    let exact_radius = radius.temporary_dyadic();
    let poles = if matches!(model, GeometryModel::Planar) {
        DiskPoleRelations::default()
    } else {
        DiskPoleRelations::new(center, radius, &working)?
    };
    let mut candidate_radius = radius;
    let mut target = requested;
    let mut previous_samples = None;
    let mut best: Option<Candidate> = None;
    loop {
        let backend_floor = if working.spherical_radius().is_some() {
            64.0 * f64::EPSILON * candidate_radius.scaled(1.0)
        } else {
            working.geodesic_numerical_policy().backend_floor()
        };
        let same = |left: Point, right: Point| {
            if matches!(model, GeometryModel::Planar) {
                left.xy() == right.xy()
            } else {
                metric.frame.quotient_vertex(left.x, left.y)
                    == metric.frame.quotient_vertex(right.x, right.y)
            }
        };
        // A pole has two published ports. If they do not fit, reserve those
        // actual occurrences and resample before rejecting an affordable ring.
        let mut held_ports = 0;
        let (plateau, groups, pole_bridges) = loop {
            let sampling_capacity = purpose.capacity(budget)?.reserve(held_ports)?;
            if poles.has_interior() || candidate_radius.scaled(1.0) >= std::f64::consts::FRAC_PI_2 {
                // Selected meridional poles and large caps retain cardinal
                // observations; a three-site fallback can change their side.
                if sampling_capacity.remaining() < CAP_OBSERVATION_SITES.wrapping_add(1)
                    && let Some(best) = best
                {
                    return Ok(best.proposal);
                }
                sampling_capacity.check_additional(CAP_OBSERVATION_SITES.wrapping_add(1))?;
            }
            let samples = circle_samples(
                domain,
                target.max(backend_floor),
                |parameter| travel.at(center, candidate_radius, unit_direction(parameter)),
                |left, right| working.segment_length(left, right),
                sampling_capacity,
            )?;
            let groups = site_groups(samples.points, same);
            let pole_bridges = if matches!(model, GeometryModel::Chart) {
                groups
                    .iter()
                    .filter(|group| {
                        crate::geometry::same_topological_coordinate(
                            group.point.y.abs(),
                            metric.frame.pole(),
                        )
                    })
                    .count()
            } else {
                0
            };
            let required = groups.len().saturating_add(pole_bridges).saturating_add(1);
            let capacity = purpose.capacity(budget)?;
            if groups.len() < 3
                || matches!(purpose, CapProposalPurpose::Comparison { .. })
                || required <= capacity.remaining()
            {
                break (samples.plateau, groups, pole_bridges);
            }
            let next = held_ports.max(pole_bridges);
            if next == held_ports || capacity.remaining().saturating_sub(next) < 4 {
                if let Some(best) = best {
                    return Ok(best.proposal);
                }
                capacity.check_additional(required)?;
                unreachable!("the required ring exceeds publication capacity");
            }
            held_ports = next;
        };
        if groups.len() < 3 {
            if matches!(policy, DiskPolicy::Inscribed) {
                return Err(unrepresentable());
            }
            let next = candidate_radius.product(2.0)?;
            if !next.compare(maximum_travel).is_lt() {
                return Err(unrepresentable());
            }
            if !poles.accepts_radius(next) {
                let Some(next_target) = finer_target(target, radius.scaled(1.0)) else {
                    return best.map_or_else(|| Err(unrepresentable()), |best| Ok(best.proposal));
                };
                target = next_target;
                candidate_radius = radius;
                continue;
            }
            candidate_radius = next;
            continue;
        }
        let observations = groups.len();
        let points = circle_sites(
            groups,
            pole_bridges,
            &travel,
            center,
            candidate_radius,
            model,
        )?;
        let capacity = purpose.capacity(budget)?;
        let capacity = if matches!(purpose, CapProposalPurpose::Comparison { .. }) {
            capacity.with_temporary_capacity(pole_bridges)
        } else {
            capacity
        };
        capacity.check_additional(points.len())?;
        admit_native_boundary(&points, metric, model)?;
        let coordinate_floor = mapped_coordinate_floor(points.iter().copied(), |left, right| {
            working.segment_length(left, right)
        });
        let floor = coordinate_floor.max(backend_floor);
        let boundary = IntrinsicBoundary::new(&points, domain, &working)?;
        let range = boundary.distance_range(
            center,
            Some(target.max(floor) * 0.25),
            floor,
            purpose.publication(points.len()),
            budget,
        );
        let (minimum, maximum) = match range {
            Ok(range) => range,
            Err(error) if best.is_some() && generated_limit(&error) => {
                return Ok(best
                    .expect("a complete side-correct proposal exists")
                    .proposal);
            },
            Err(error) => return Err(error),
        };
        let side = match policy {
            DiskPolicy::Inscribed => {
                maximum.upper.is_finite()
                    && ExactDyadic::from_f64(maximum.upper)
                        .cmp(&exact_radius)
                        .is_le()
            },
            DiskPolicy::Enclosing => {
                minimum.lower.is_finite()
                    && ExactDyadic::from_f64(minimum.lower)
                        .cmp(&exact_radius)
                        .is_ge()
            },
        };
        if side {
            let goal = radius.scaled(1.0);
            let error = (maximum.upper - goal).max(goal - minimum.lower).max(0.0);
            let finished = error <= requested.max(floor)
                || plateau
                || target == 0.0
                || previous_samples == Some(points.len());
            let ring = Ring::try_from_closed(CoordSeq::try_from_points(&points)?)?;
            if matches!(model, GeometryModel::Chart)
                && let Some(turn) = poles.chart_turn(metric.frame)
                && !RingSummary::try_new(metric.frame, &GeographicRing::from_ring(&ring))
                    .is_ok_and(|summary| summary.chart_turn == turn)
            {
                if let Some(next_target) = finer_target(target, radius.scaled(1.0)) {
                    target = next_target;
                    candidate_radius = radius;
                    continue;
                }
                return best.map_or_else(|| Err(unrepresentable()), |best| Ok(best.proposal));
            }
            previous_samples = Some(points.len());
            let polygon = if matches!(model, GeometryModel::Planar) {
                Polygon::new(ring, Vec::new())
            } else {
                // The direct travel headings advance counterclockwise in physical
                // east/north. SurfaceRing takes a physical side; Q admission
                // converts that side to the orientation of the stored axes.
                Polygon::surface(SurfaceRing::new(ring, SurfaceSide::Left), Vec::new())
            };
            let candidate = Candidate {
                proposal: CapProposal {
                    polygon,
                    observations,
                    poles: poles.values(),
                },
                error,
            };
            if best
                .as_ref()
                .is_none_or(|previous| candidate.error < previous.error)
            {
                best = Some(candidate);
            }
            if finished {
                return Ok(best
                    .expect("one complete side-correct proposal was built")
                    .proposal);
            }
            target = finer_target(target, radius.scaled(1.0)).unwrap_or(0.0);
            continue;
        }
        let bound = match policy {
            DiskPolicy::Inscribed => maximum.upper,
            DiskPolicy::Enclosing => minimum.lower,
        };
        if !bound.is_finite() {
            if let Some(best) = best {
                return Ok(best.proposal);
            }
            return Err(GeometryErrorKind::message(
                "metric disk boundary could not be qualified on the selected measuring surface",
            ));
        }
        let factor = if bound == 0.0 {
            match policy {
                DiskPolicy::Inscribed => 0.5,
                DiskPolicy::Enclosing => 2.0,
            }
        } else {
            let ratio = radius.ratio(DiskRadius::from_parts(bound, 0)?);
            match policy {
                DiskPolicy::Inscribed => ratio.min(1.0 - 128.0 * f64::EPSILON),
                DiskPolicy::Enclosing => ratio.max(1.0 + 128.0 * f64::EPSILON),
            }
        };
        let next = candidate_radius.product(factor)?;
        if next.is_zero() || next.compare(candidate_radius).is_eq() {
            if let Some(best) = best {
                return Ok(best.proposal);
            }
            return Err(unrepresentable());
        }
        if !poles.accepts_radius(next) {
            if let Some(next_target) = finer_target(target, radius.scaled(1.0)) {
                target = next_target;
                candidate_radius = radius;
                continue;
            }
            return best.map_or_else(|| Err(unrepresentable()), |best| Ok(best.proposal));
        }
        if !next.compare(maximum_travel).is_lt() {
            if let Some(best) = best {
                return Ok(best.proposal);
            }
            if target == 0.0 || plateau || previous_samples == Some(points.len()) {
                return Err(unrepresentable());
            }
            previous_samples = Some(points.len());
            target = finer_target(target, radius.scaled(1.0)).unwrap_or(0.0);
            candidate_radius = radius;
            continue;
        }
        candidate_radius = next;
    }
}

fn admit_native_boundary(
    points: &[Point],
    metric: &GeodesicMetric,
    model: GeometryModel,
) -> Result<()> {
    let pole = metric.frame.pole();
    if points
        .iter()
        .any(|point| !point.x.is_finite() || !point.y.is_finite() || point.y.abs() > pole)
    {
        return Err(unrepresentable());
    }
    if matches!(model, GeometryModel::Planar) && points.iter().any(|point| point.y.abs() >= pole) {
        return Err(GeometryErrorKind::message(
            "physical disk leaves its Planar geographic branch; use to_space() to select geographic geometry",
        ));
    }
    Ok(())
}

fn generated_limit(error: &crate::error::Error) -> bool {
    matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeneratedOutputTooLarge { .. })
    )
}

fn unrepresentable() -> crate::error::Error {
    GeometryErrorKind::unrepresentable_output("metric disk")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::topology::NativeChartSource;

    #[rstest::rstest]
    #[case::north_sphere(0.0, 85.0, 10.0, DiskPolicy::Inscribed, true)]
    #[case::south_sphere(0.0, -85.0, 10.0, DiskPolicy::Inscribed, true)]
    #[case::north_oblate(1.0 / 298.257_223_563, 85.0, 10.0, DiskPolicy::Inscribed, true)]
    #[case::south_oblate(1.0 / 298.257_223_563, -85.0, 10.0, DiskPolicy::Inscribed, true)]
    #[case::enclosing_sphere(0.0, 85.0, 10.0, DiskPolicy::Enclosing, true)]
    #[case::enclosing_oblate(1.0 / 298.257_223_563, 85.0, 10.0, DiskPolicy::Enclosing, true)]
    #[case::outside_sphere(0.0, 85.0, 2.0, DiskPolicy::Enclosing, false)]
    #[case::outside_oblate(1.0 / 298.257_223_563, 85.0, 2.0, DiskPolicy::Enclosing, false)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn coarse_complete_cap_preserves_source_poles_and_its_prescribed_side(
        #[case] flattening: f64,
        #[case] latitude: f64,
        #[case] degrees: f64,
        #[case] policy: DiskPolicy,
        #[case] includes_near_pole: bool,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None).unwrap();
        let center = Point::new_raw_xy(0.0, latitude);
        let distance = degrees.to_radians();
        let radius = DiskRadius::from_parts(distance, 0).unwrap();
        let budget = ExpansionBudget::new("buffer", "tolerance");
        let proposal = propose(
            center,
            radius,
            radius,
            DiskRadius::from_parts(1.0, 0).unwrap(),
            &metric,
            GeometryModel::Chart,
            DiskAccuracy::Absolute(1e300),
            policy,
            CapProposalPurpose::Comparison { held: 0 },
            &budget,
        )
        .unwrap();
        for (point, value) in proposal.pole_values() {
            assert_eq!(
                value == 1,
                includes_near_pole && point.y.is_sign_positive() == latitude.is_sign_positive()
            );
        }
        // Query actual points on the emitted Chart edges, not endpoint-geodesic
        // replacements. This catches ignoring the genuine initial overshoot.
        let points = proposal.boundary().points().collect::<Vec<_>>();
        for &[start, end] in points.array_windows::<2>() {
            let edge = crate::crs::ChartEdge::new(start, end, frame).unwrap();
            for parameter in [0.0, 0.5, 1.0] {
                let point = edge.chart_position(parameter).unwrap();
                let measured = metric.segment_length(center, point);
                let allowance = metric.geodesic_numerical_policy().backend_floor() * 8.0;
                match policy {
                    DiskPolicy::Inscribed => assert!(measured <= distance + allowance),
                    DiskPolicy::Enclosing => assert!(measured >= distance - allowance),
                }
            }
        }
        let shape = crate::geometry::Shape::Polygon(proposal.into_polygon());
        let native = NativeChartSource::build(&shape, frame).unwrap();
        let query = native.query().unwrap();
        assert_eq!(
            query
                .covers(Point::new_raw_xy(0.0, 90.0_f64.copysign(latitude)))
                .unwrap(),
            includes_near_pole
        );
        assert!(
            !query
                .covers(Point::new_raw_xy(0.0, -(90.0_f64.copysign(latitude))))
                .unwrap()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn published_chart_cap_keeps_poles_with_a_westward_longitude_axis() {
        use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
        let unit = AngularFactor::try_new("degree", std::f64::consts::PI / 180.0).unwrap();
        let frame = GeographicFrame::try_new_with_orientation(
            unit,
            unit,
            0.0,
            GeographicAxisOrientation::from_axis_directions(false, true),
        )
        .unwrap();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let radius = DiskRadius::from_parts(10.0_f64.to_radians(), 0).unwrap();
        let proposal = propose(
            Point::new_raw_xy(0.0, 85.0),
            radius,
            radius,
            DiskRadius::from_parts(1.0, 0).unwrap(),
            &metric,
            GeometryModel::Chart,
            DiskAccuracy::Absolute(1e300),
            DiskPolicy::Inscribed,
            CapProposalPurpose::Publication,
            &ExpansionBudget::new("Circle.realize", "tolerance"),
        )
        .unwrap();
        let shape = crate::geometry::Shape::Polygon(proposal.into_polygon());
        let native = NativeChartSource::build(&shape, frame).unwrap();
        assert!(
            native
                .query()
                .unwrap()
                .covers(Point::new_raw_xy(0.0, 90.0))
                .unwrap()
        );
    }

    #[rstest::rstest]
    #[case::north_sphere(0.0, 85.0, 90.0, 0.25, 100.0, -80.0)]
    #[case::south_sphere(0.0, -85.0, -90.0, 0.75, -80.0, 100.0)]
    #[case::north_oblate(1.0 / 298.257_223_563, 85.0, 90.0, 0.25, 100.0, -80.0)]
    #[case::south_oblate(1.0 / 298.257_223_563, -85.0, -90.0, 0.75, -80.0, 100.0)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn pole_ports_follow_both_actual_circle_tangent_directions(
        #[case] flattening: f64,
        #[case] latitude: f64,
        #[case] pole_latitude: f64,
        #[case] parameter: f64,
        #[case] incoming: f64,
        #[case] outgoing: f64,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None).unwrap();
        let center = Point::new_raw_xy(10.0, latitude);
        let pole = Point::new_raw_xy(10.0, pole_latitude);
        let radius = DiskRadius::from_parts(metric.segment_length(center, pole), 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let ports = pole_ports(&travel, center, radius, parameter, pole).unwrap();
        assert_eq!(ports[0].y, pole_latitude);
        assert_eq!(ports[1].y, pole_latitude);
        assert!((ports[0].x - incoming).abs() < 1e-8);
        assert!((ports[1].x - outgoing).abs() < 1e-8);
        assert_eq!(
            frame.quotient_vertex(ports[0].x, ports[0].y),
            frame.quotient_vertex(ports[1].x, ports[1].y),
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn sampled_pole_cycle_preserves_its_two_native_boundary_ports() {
        use crate::geometry::Shape;
        use crate::geometry::topology::NativeChartSource;

        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(10.0, 85.0);
        let pole = Point::new_raw_xy(10.0, 90.0);
        let radius = DiskRadius::from_parts(metric.segment_length(center, pole), 0).unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        let samples = [0.0, 0.25, 0.5, 0.75, 1.0]
            .into_iter()
            .map(|parameter| {
                let point = if matches!(parameter, 0.25) {
                    pole
                } else {
                    travel
                        .at(center, radius, unit_direction(parameter))
                        .unwrap()
                };
                (parameter, point)
            })
            .collect();
        let groups = site_groups(samples, |a, b| {
            frame.quotient_vertex(a.x, a.y) == frame.quotient_vertex(b.x, b.y)
        });
        let points =
            circle_sites(groups, 1, &travel, center, radius, GeometryModel::Chart).unwrap();
        IntrinsicBoundary::new(&points, TopologyDomain::Chart(frame), &metric).unwrap();
        let ring = Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap();
        let shape = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Left),
            Vec::new(),
        ));
        let source = NativeChartSource::build(&shape, frame).unwrap();
        let query = source.query().unwrap();
        let pole_longitudes = query
            .curves()
            .iter()
            .flat_map(|curve| curve.points)
            .filter(|point| matches!(point.y, 90.0))
            .map(|point| point.x)
            .collect::<Vec<_>>();
        assert!(pole_longitudes.iter().any(|&x| (x - 100.0).abs() < 1e-8));
        assert!(pole_longitudes.iter().any(|&x| (x + 80.0).abs() < 1e-8));
    }

    #[rstest::rstest]
    #[case::publication(false)]
    #[case::comparison(true)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn near_tangent_cap_respects_its_proposal_account_and_selected_side(#[case] comparison: bool) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(10.0, 85.0);
        let pole = Point::new_raw_xy(10.0, 90.0);
        let radius = DiskRadius::from_parts(metric.segment_length(center, pole), 0).unwrap();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        let available = if comparison {
            0
        } else {
            CAP_OBSERVATION_SITES + 2
        };
        budget
            .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(available))
            .unwrap();
        let purpose = if comparison {
            CapProposalPurpose::Comparison { held: 0 }
        } else {
            CapProposalPurpose::Publication
        };
        let proposal = propose(
            center,
            radius,
            radius,
            DiskRadius::from_parts(1.0, 0).unwrap(),
            &metric,
            GeometryModel::Chart,
            DiskAccuracy::Absolute(0.01),
            DiskPolicy::Inscribed,
            purpose,
            &budget,
        )
        .unwrap();
        assert_eq!(budget.remaining(), available);
        let cap = proposal.polygon;
        let shell = cap.shell().expect("a proper cap has a shell").coords();
        let pole_ports = shell.iter().filter(|point| matches!(point.y, 90.0)).count();
        // The closure is not a physical observation. If the inscribed
        // approximation reaches the pole, its two ports are one site. A
        // conservative inward correction can miss exact tangency.
        assert!(matches!(pole_ports, 0 | 2));
        assert_eq!(
            proposal
                .observations
                .checked_add(1)
                .and_then(|count| count.checked_add(pole_ports / 2)),
            Some(shell.len())
        );
        if comparison {
            assert!(proposal.observations <= CAP_OBSERVATION_SITES);
        } else {
            assert!(shell.len() <= available);
        }
        let nearest = shell
            .iter()
            .map(|point| metric.segment_length(pole, point))
            .reduce(f64::min)
            .unwrap();
        assert!(nearest < 0.01);
        let native =
            NativeChartSource::build(&crate::geometry::Shape::Polygon(cap), frame).unwrap();
        let query = native.query().unwrap();
        let native_pole_longitudes = query
            .curves()
            .iter()
            .flat_map(|curve| curve.points)
            .filter(|point| matches!(point.y, 90.0))
            .map(|point| point.x)
            .collect::<Vec<_>>();
        assert!(query.covers(center).unwrap());
        assert!(!query.covers(Point::new_raw_xy(0.0, 0.0)).unwrap());
        assert_eq!(query.covers(pole).unwrap(), pole_ports != 0);
        if pole_ports != 0 {
            assert!(
                native_pole_longitudes
                    .iter()
                    .any(|&x| (x - 100.0).abs() < 1e-8)
            );
            assert!(
                native_pole_longitudes
                    .iter()
                    .any(|&x| (x + 80.0).abs() < 1e-8)
            );
        }
    }
}
