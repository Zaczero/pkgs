//! Largest empty cap over one retained spherical selected-support query.
//!
//! The caller owns the selected graph and prepared nearest search. The world
//! cover supplies candidate centers without constructing a complement geometry.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use geographiclib_rs::{DirectGeodesic as _, InverseGeodesic as _};

use super::normal_cell::NormalCell;
use super::world::{SurfaceRegion, WorldSurface};
use super::{
    ClearanceAccuracy, ClearanceBounds, ClearanceGoal, ClearanceObjective, ClearanceSample,
    search_clearance,
};
use crate::error::Result;
use crate::geometry::graph::ArealLayout;
use crate::geometry::interval::PI_UPPER;
use crate::geometry::{
    ExpansionBudget, GeodesicMetric as _, NearestDistanceBounds, Point, SelectedNormalSearch,
    same_topological_coordinate,
};

/// An independent whole-surface bound and a numerical proposal to evaluate.
struct EquatorialCover {
    upper: f64,
    seed: Point,
    /// Positioning and backend allowance in the independent upper bound.
    uncertainty: f64,
}

/// Qualify a zero-request floor only for a seed closing this precise bound.
fn zero_seed_floor(
    cover: &EquatorialCover,
    attained: NearestDistanceBounds,
    policy: crate::geometry::GeodesicNumericalPolicy,
) -> Option<f64> {
    let backend = (policy.minimum_gap() + 2.0 * policy.evaluation_allowance(2.0)).next_up();
    if !(cover.uncertainty <= 2.0 * backend && attained.lower.is_finite()) {
        return None;
    }
    let practical = (backend + 2.0 * cover.uncertainty).next_up();
    (cover.upper - attained.lower <= practical).then_some(practical)
}

/// Both minor sections must follow the same branch with corresponding ends.
fn matching_equatorial_sections(native: [[f64; 3]; 2], source: [[f64; 3]; 2]) -> bool {
    let cross = |rays: [[f64; 3]; 2]| {
        let left = rays[0][0] * rays[1][1];
        let right = rays[0][1] * rays[1][0];
        let value = left - right;
        (value.abs() > 8.0 * f64::EPSILON * (left.abs() + right.abs())).then_some(value)
    };
    let (Some(native_cross), Some(source_cross)) = (cross(native), cross(source)) else {
        return false;
    };
    native_cross.is_sign_positive() == source_cross.is_sign_positive()
        && source.iter().zip(native.iter()).all(|(source, native)| {
            let left = source[0] * native[0];
            let right = source[1] * native[1];
            left + right > 8.0 * f64::EPSILON * (left.abs() + right.abs())
        })
}

/// Bound clearance using an occupied equator and both occupied poles.
///
/// Only a consistently oriented closed selected boundary qualifies. Every
/// native span must also have a selected original equatorial distance section;
/// endpoint displacement and numerical sampling are included in the bound.
/// No noded endpoint is treated as an original source record.
fn equatorial_cover(search: &mut SelectedNormalSearch<'_>) -> Result<Option<EquatorialCover>> {
    let metric = search.metric();
    if metric.frame != crate::geographic::GeographicFrame::crs84()
        || !(0.0..=0.02).contains(&metric.geodesic.f)
    {
        return Ok(None);
    }
    let support = search.support();
    let ArealLayout::Boundaries(walks) = &support.layout().areal else {
        return Ok(None);
    };
    let mut cycle = None;
    for (_, walk) in walks {
        let mut orientation = 0_i8;
        let mut spans = BTreeSet::new();
        let mut valid = true;
        for &dart in walk.darts() {
            let [first, last] = support.dart_nodes(dart).map(|node| support.node(node).1);
            if first[2] != 0.0 || last[2] != 0.0 {
                valid = false;
                break;
            }
            let left = first[0] * last[1];
            let right = first[1] * last[0];
            let cross = left - right;
            // Decline uncertain orientation instead of turning a rounding
            // accident into a proof of a complete circle.
            if cross.abs() <= 8.0 * f64::EPSILON * (left.abs() + right.abs()) {
                valid = false;
                break;
            }
            let sign = if cross > 0.0 { 1 } else { -1 };
            if orientation != 0 && orientation != sign {
                valid = false;
                break;
            }
            orientation = sign;
            spans.insert((dart / 2) as usize);
        }
        if valid && orientation != 0 {
            cycle = Some(spans);
            break;
        }
    }
    let Some(cycle) = cycle else {
        return Ok(None);
    };
    let points = search.point_sites()?;
    let mut poles = [false; 2];
    for (present, latitude) in poles.iter_mut().zip([90.0, -90.0]) {
        *present = points
            .iter()
            .any(|(point, original)| *original && same_topological_coordinate(point.y, latitude));
        if !*present {
            let cell = NormalCell::enclosing_cap([0.0, 0.0, latitude.signum()], 0.01)
                .expect("a pole has a local normal cell");
            *present = search.covers_cell(cell)?;
        }
    }
    if !poles.into_iter().all(|covered| covered) {
        return Ok(None);
    }

    let mut cover = BTreeMap::<usize, f64>::new();
    for section in search.source_sections_where(|span| cycle.contains(&span)) {
        let Ok(section) = section else {
            // An optional certificate cannot replace the ordinary search's
            // handling of an unrepresentable contributor.
            return Ok(None);
        };
        let source = section.section.original_curve().source();
        if source.iter().any(|point| point.y != 0.0) {
            continue;
        }
        let Some(endpoints) = section.section.source_endpoints() else {
            continue;
        };
        let nodes = endpoints.map(|endpoint| match endpoint {
            crate::crs::NormalSectionEndpoint::Known { node, .. }
            | crate::crs::NormalSectionEndpoint::Projected { node, .. } => node,
        });
        let native = nodes.map(|node| {
            let ([x, y], ray) = search.support().node(node);
            (Point::new_raw_xy(x, y), ray)
        });
        let first = section.section.source_point(0.0)?;
        let last = section.section.source_point(1.0)?;
        if first.y != 0.0 || last.y != 0.0 {
            continue;
        }
        let rays = [
            search.support().site_ray(first)?,
            search.support().site_ray(last)?,
        ];
        if !matching_equatorial_sections(native.map(|(_, ray)| ray), rays) {
            continue;
        }
        let first_displacement = metric.segment_length(first, native[0].0);
        let last_displacement = metric.segment_length(last, native[1].0);
        if !first_displacement.is_finite() || !last_displacement.is_finite() {
            continue;
        }
        let displacement = first_displacement.max(last_displacement);
        let allowance = (displacement
            + section.section.metric_position_allowance(&metric.geodesic)
            + section
                .section
                .sample_displacement_bound(&metric.geodesic)?
            + metric.geodesic_numerical_policy().evaluation_allowance(4.0))
        .next_up();
        if allowance.is_finite() {
            cover
                .entry(section.span)
                .and_modify(|current| *current = current.min(allowance))
                .or_insert(allowance);
        }
    }
    let Some(displacement) = cycle
        .iter()
        .map(|span| cover.get(span).copied())
        .collect::<Option<Vec<_>>>()
        .map(|values| values.into_iter().fold(0.0_f64, f64::max))
    else {
        return Ok(None);
    };
    let quarter: f64 = metric.geodesic.inverse(0.0, 0.0, 90.0, 0.0);
    if !(quarter.is_finite() && quarter > 0.0) {
        return Ok(None);
    }
    let (latitude, longitude): (f64, f64) = metric.geodesic.direct(0.0, 0.0, 0.0, quarter * 0.5);
    let seed = Point::new_raw_xy(longitude, latitude);
    let seed = if search.covers_point(seed)? {
        let opposite = Point::new_raw_xy(longitude, -latitude);
        if search.covers_point(opposite)? {
            return Ok(None);
        }
        opposite
    } else {
        seed
    };
    // For each hemisphere the equator and its pole are connected by a
    // meridian through the query point. The smaller of the two distances is
    // at most half that complete meridian; positioning error covers the
    // selected original sections, while the seed is evaluated separately.
    let uncertainty =
        (displacement + metric.geodesic_numerical_policy().evaluation_allowance(4.0)).next_up();
    let upper = (quarter * 0.5 + uncertainty).next_up();
    Ok(Some(EquatorialCover {
        upper,
        seed,
        uncertainty,
    }))
}

/// An exterior center attained by the selected-support clearance search.
///
/// The same selected query has established that the center is outside the source.
/// Native controls additionally retain the attained and whole-surface bounds.
pub(crate) struct SphericalEmptyCap {
    /// Center in the selected support's native geographic frame.
    pub(crate) center: Point,
    /// Distance from this center to the complete selected support, in metres.
    #[cfg(test)]
    pub(crate) clearance: NearestDistanceBounds,
    /// Bounds on the maximum clearance over all surface centers, in metres.
    #[cfg(test)]
    pub(crate) optimum: ClearanceBounds,
}

/// Outcome of searching the complement of one selected spherical support.
pub(crate) enum SphericalEmptyCapSearch {
    /// The selected source contains no points.
    Empty,
    /// The selected source covers the complete surface.
    Full,
    /// An exterior center was attained.
    Found(SphericalEmptyCap),
    /// Refinement stopped before an exterior center could be attained.
    Unresolved,
}

struct Exterior<'borrow, 'search, 'source> {
    search: &'borrow RefCell<&'search mut SelectedNormalSearch<'source>>,
}

impl SurfaceRegion for Exterior<'_, '_, '_> {
    fn may_intersect(&self, cell: NormalCell) -> Result<bool> {
        Ok(!self.search.borrow_mut().covers_cell(cell)?)
    }

    fn contains(&self, point: Point) -> Result<bool> {
        Ok(!self.search.borrow_mut().covers_point(point)?)
    }
}

struct SelectedDistance<'borrow, 'search, 'source> {
    search: &'borrow RefCell<&'search mut SelectedNormalSearch<'source>>,
    seed_error: Option<f64>,
    /// A completed query remains bound to its actual native-frame coordinate.
    seed_bounds: Option<(Point, NearestDistanceBounds)>,
}

impl ClearanceObjective for SelectedDistance<'_, '_, '_> {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        absolute_error: Option<f64>,
        _work: &mut crate::geometry::ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        if let Some((_, bounds)) = self.seed_bounds.take_if(|(seed, _)| *seed == point) {
            self.seed_error = None;
            return Ok(bounds.into());
        }
        let mut search = self.search.borrow_mut();
        // The one-shot seed allowance belongs to this evaluation, even when
        // its caller supplies a stronger request.
        let seed_error = self.seed_error.take();
        let bounds = if let Some(error) = absolute_error.or(seed_error) {
            search.search_bounds(point, error)?
        } else if search.covers_point(point)? {
            NearestDistanceBounds::ZERO
        } else {
            // Before a positive radius supplies the relative target, establish
            // bounds at the first probe. An estimate-only incumbent can win a
            // deterministic tie forever while its unknown interval prevents
            // the outer search from recognizing an already-localized optimum.
            search.search_bounds(point, 0.0)?
        };
        Ok(bounds.into())
    }
}

/// Find a deterministic largest-empty-cap candidate on the selected surface.
///
/// The search lends the same selected support and measuring metric used by the
/// caller; no new topology or source catalog is built. `absolute_error` is a
/// finite nonnegative metre target; `None` uses the ordinary numerical policy
/// and `Some(0)` requests the highest practical refinement. An attained center
/// need not establish the exact optimum. Empty, Full and an unresolved search
/// are distinct outcomes; only `Found` supplies an admitted exterior center.
pub(crate) fn spherical_empty_cap(
    search: &mut SelectedNormalSearch<'_>,
    absolute_error: Option<f64>,
) -> Result<SphericalEmptyCapSearch> {
    let layout = search.support().layout();
    if matches!(layout.areal, ArealLayout::Full) {
        return Ok(SphericalEmptyCapSearch::Full);
    }
    if matches!(layout.areal, ArealLayout::Empty)
        && layout.lines.is_empty()
        && layout.points.is_empty()
    {
        return Ok(SphericalEmptyCapSearch::Empty);
    }
    debug_assert!(absolute_error.is_none_or(|error| error.is_finite() && error >= 0.0));
    let cover = equatorial_cover(search)?;
    let layout = search.support().layout();
    let metric = search.metric();
    let mut upper = metric.normal_displacement_upper(PI_UPPER);
    if let Some(cover) = &cover {
        upper = upper.min(cover.upper);
    }
    if metric.spherical_radius().is_some()
        && matches!(layout.areal, ArealLayout::Empty)
        && layout.lines.is_empty()
        && let [first, second] = layout.points.as_slice()
    {
        let [first_xy, second_xy] = [*first, *second].map(|node| search.support().node(node).0);
        let pair = [
            Point::new_raw_xy(first_xy[0], first_xy[1]),
            Point::new_raw_xy(second_xy[0], second_xy[1]),
        ];
        match crate::geographic::NormalArc::from_admitted(metric.frame, &pair) {
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::AntipodalSphericalEdge
                    )
                ) =>
            {
                // Distances from antipodal sites sum to πR, so their
                // minimum never exceeds half that value.
                upper = upper.min(metric.normal_displacement_upper(PI_UPPER * 0.5));
            },
            Err(error) => return Err(error),
            Ok(_) => {},
        }
    }
    let policy = metric.geodesic_numerical_policy();
    // The inner point-curve minimizer retains its own practical gap, and the
    // nearest bounds include backend allowances on both sides. Source
    // positioning remains in each returned interval, not a global shortcut.
    let mut floor = if metric.spherical_radius().is_some() {
        // A whole-sphere scale must not set the accuracy of a small cap.
        0.0
    } else {
        (policy.minimum_gap() + 2.0 * policy.evaluation_allowance(2.0)).next_up()
    };
    let mut seed_bounds = None;
    if absolute_error == Some(0.0)
        && let Some(cover) = &cover
    {
        // This floor belongs to this complete bound and this actual seed, not
        // to the surface alone. If extra selected support makes the seed
        // suboptimal, the ordinary refinement retains its original target.
        let backend = (policy.minimum_gap() + 2.0 * policy.evaluation_allowance(2.0)).next_up();
        if cover.uncertainty <= 2.0 * backend {
            let attained = search.search_bounds(cover.seed, 0.0)?;
            if let Some(practical) = zero_seed_floor(cover, attained, policy) {
                floor = floor.max(practical);
            }
            seed_bounds = Some((cover.seed, attained));
        }
    }
    let search = RefCell::new(search);
    let exterior = Exterior { search: &search };
    let mut source = WorldSurface {
        metric,
        region: Some(&exterior),
        seed: cover.map(|cover| cover.seed),
    };
    let accuracy = ClearanceAccuracy::circle(absolute_error, floor);
    let mut target = SelectedDistance {
        search: &search,
        seed_error: source.seed.map(|_| accuracy.target(upper) * 0.25),
        seed_bounds,
    };
    let mut budget = ExpansionBudget::new("concave_hull", "tolerance");
    let result = search_clearance(
        &mut source,
        &mut target,
        accuracy,
        ClearanceBounds { lower: 0.0, upper },
        ClearanceGoal::Maximum,
        &mut budget,
    )?;
    let Some(attained) = result.attained else {
        return Ok(SphericalEmptyCapSearch::Unresolved);
    };
    Ok(SphericalEmptyCapSearch::Found(SphericalEmptyCap {
        center: attained.source.point,
        #[cfg(test)]
        clearance: attained.sample.bounds.into(),
        #[cfg(test)]
        optimum: result.bounds,
    }))
}

#[cfg(test)]
mod tests {
    use super::super::counters;
    use super::*;
    use crate::crs::{GeodesicMetric, MetricModel, SelectedSphere, SphereRadius};
    use crate::geographic::GeographicFrame;
    use crate::geometry::Shape;
    use crate::geometry::clearance::AUTOMATIC_CIRCLE_RELATIVE_ERROR;
    use crate::geometry::topology::SelectedSphericalComplex;

    fn hemisphere_with_pole_shifted(latitude: f64, shift: f64) -> Shape {
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{CoordSeq, Polygon, Ring};

        let ring = Ring::try_from_closed(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(shift - 120.0, 0.0),
                Point::new_raw_xy(shift, 0.0),
                Point::new_raw_xy(shift + 100.0, latitude),
                Point::new_raw_xy(shift - 120.0, 0.0),
            ])
            .unwrap(),
        )
        .unwrap();
        Shape::geometry_collection(vec![
            Shape::Polygon(Polygon::surface(
                SurfaceRing::new(ring, SurfaceSide::Right),
                Vec::new(),
            )),
            Shape::Point(Point::new_raw_xy(0.0, 90.0)),
        ])
        .unwrap()
    }

    fn hemisphere_with_pole(latitude: f64) -> Shape {
        hemisphere_with_pole_shifted(latitude, 0.0)
    }

    #[test]
    fn circle_accuracy_preserves_automatic_absolute_and_practical_zero() {
        let floor = 0.01;
        assert_eq!(ClearanceAccuracy::circle(None, floor).target(100.0), 0.2);
        assert_eq!(
            ClearanceAccuracy::circle(Some(0.5), floor).target(100.0),
            0.5
        );
        assert_eq!(
            ClearanceAccuracy::circle(Some(0.0), floor).target(100.0),
            floor
        );
    }

    #[test]
    fn zero_seed_floor_requires_a_closed_precise_bound() {
        let policy = crate::geometry::GeodesicNumericalPolicy::new(6_378_137.0);
        let cover = EquatorialCover {
            upper: 5_000_000.0,
            seed: Point::new_raw_xy(0.0, 45.0),
            uncertainty: policy.backend_floor(),
        };
        let sample = |lower| NearestDistanceBounds {
            estimate: lower,
            lower,
            upper: lower,
        };
        assert!(zero_seed_floor(&cover, sample(cover.upper), policy).is_some());
        assert!(zero_seed_floor(&cover, sample(1.0), policy).is_none());
        let loose = EquatorialCover {
            uncertainty: 1.0,
            ..cover
        };
        assert!(zero_seed_floor(&loose, sample(loose.upper), policy).is_none());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn equatorial_support_bounds_and_attains_the_ellipsoidal_maximum() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let source = hemisphere_with_pole(0.0);
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let cover = equatorial_cover(&mut search)
            .unwrap()
            .expect("complete equator");
        let quarter: f64 = metric.geodesic.inverse(0.0, 0.0, 90.0, 0.0);
        assert!(cover.upper >= quarter * 0.5);
        assert!(!search.covers_point(cover.seed).unwrap());
        let attained = search.search_bounds(cover.seed, 0.01).unwrap();
        assert!(attained.lower <= quarter * 0.5 && quarter * 0.5 <= cover.upper);
        assert!(cover.upper - attained.lower < 0.1);

        counters::reset();
        counters::set_source_evaluation_limit(32);
        let SphericalEmptyCapSearch::Found(cap) =
            spherical_empty_cap(&mut search, Some(0.01)).unwrap()
        else {
            panic!("the occupied hemisphere and pole leave an empty cap");
        };
        let evaluations = counters::source_evaluations();
        counters::reset();
        assert!(evaluations > 0 && evaluations <= 32);
        assert!(cap.optimum.upper - cap.clearance.lower < 0.1);
        assert!(!search.covers_point(cap.center).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn equatorial_certificate_accepts_periodic_original_coordinates() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let source = hemisphere_with_pole_shifted(0.0, 360.0 * 100_000_000.0);
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let cover = equatorial_cover(&mut search)
            .unwrap()
            .expect("periodic equator");
        let bounds = search.search_bounds(cover.seed, 0.01).unwrap();
        assert!(cover.upper - bounds.lower < 0.1);
    }

    #[rstest::rstest]
    #[case::ellipsoid(false)]
    #[case::sphere(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn zero_tolerance_reaches_practical_nested_accuracy(#[case] spherical: bool) {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        if spherical {
            let MetricModel::Geodesic { sphere, .. } = &mut model else {
                panic!("CRS84 supplies a geographic metric");
            };
            *sphere = Some(SelectedSphere::Radius(
                SphereRadius::new(6_378_137.0).unwrap(),
            ));
        }
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let source = hemisphere_with_pole(0.0);
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        counters::reset();
        counters::set_source_evaluation_limit(256);
        let SphericalEmptyCapSearch::Found(cap) =
            spherical_empty_cap(&mut search, Some(0.0)).unwrap()
        else {
            panic!("the occupied hemisphere and pole leave an empty cap");
        };
        let evaluations = counters::source_evaluations();
        counters::reset();
        assert!(evaluations > 0 && evaluations <= 256);
        let quarter: f64 = metric.geodesic.inverse(0.0, 0.0, 90.0, 0.0);
        let expected = if spherical {
            std::f64::consts::FRAC_PI_4 * 6_378_137.0
        } else {
            quarter * 0.5
        };
        assert!(cap.clearance.lower <= expected);
        assert!(expected <= cap.optimum.upper);
        assert!(cap.optimum.upper - cap.clearance.lower < 0.01);
        assert!(!search.covers_point(cap.center).unwrap());
    }

    #[test]
    fn equatorial_section_certificate_rejects_opposite_or_uncertain_branch() {
        let native = [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]];
        assert!(matching_equatorial_sections(native, native));
        assert!(!matching_equatorial_sections(native, [
            native[1], native[0]
        ]));
        assert!(!matching_equatorial_sections(native, [[1.0, 0.0, 0.0]; 2]));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn incomplete_equator_does_not_supply_a_whole_surface_bound() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        for latitude in [1.0, 1e-12] {
            let source = hemisphere_with_pole(latitude);
            let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
            let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
            assert!(equatorial_cover(&mut search).unwrap().is_none());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn occupied_proposal_is_not_published_as_an_empty_cap() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let quarter: f64 = metric.geodesic.inverse(0.0, 0.0, 90.0, 0.0);
        let (latitude, longitude): (f64, f64) =
            metric.geodesic.direct(0.0, 0.0, 0.0, quarter * 0.5);
        let source = Shape::geometry_collection(vec![
            hemisphere_with_pole(0.0),
            Shape::Point(Point::new_raw_xy(longitude, latitude)),
        ])
        .unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        assert!(equatorial_cover(&mut search).unwrap().is_none());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn empty_cap_uses_the_borrowed_selected_support() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let source = Shape::Point(Point::new_raw_xy(0.0, 0.0));
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let SphericalEmptyCapSearch::Found(cap) =
            spherical_empty_cap(&mut search, Some(0.1)).unwrap()
        else {
            panic!("a point has an exterior empty cap");
        };

        assert!(cap.clearance.lower > 3.0);
        assert!(cap.optimum.upper >= cap.clearance.lower);
        assert!(!search.covers_point(cap.center).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn antipodal_sites_have_a_hemispherical_empty_cap() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let source = crate::io::parse_wkt("MULTIPOINT ((0 0), (180 0))").unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        counters::reset();
        counters::set_source_evaluation_limit(32);
        let SphericalEmptyCapSearch::Found(cap) =
            spherical_empty_cap(&mut search, Some(1e-6)).unwrap()
        else {
            panic!("antipodal sites have an exterior empty cap");
        };
        let evaluations = counters::source_evaluations();
        counters::reset();
        let expected = std::f64::consts::FRAC_PI_2;

        assert!(evaluations > 0 && evaluations <= 32);
        assert!((cap.clearance.estimate - expected).abs() <= 1e-6);
        assert!(cap.optimum.lower <= expected && expected <= cap.optimum.upper);
        assert!(!search.covers_point(cap.center).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn near_antipodal_sites_do_not_use_the_antipodal_upper_bound() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let source = crate::io::parse_wkt("MULTIPOINT ((0 0), (170 0))").unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let SphericalEmptyCapSearch::Found(cap) =
            spherical_empty_cap(&mut search, Some(0.02)).unwrap()
        else {
            panic!("the sites have an exterior empty cap");
        };
        let expected = 95.0_f64.to_radians();

        assert!(cap.optimum.upper >= expected);
        assert!(cap.clearance.estimate > std::f64::consts::FRAC_PI_2);
        assert!(!search.covers_point(cap.center).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn automatic_global_cap_keeps_radius_scaled_quality_without_equatorial_bound() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let source = crate::io::parse_wkt("MULTIPOINT ((0 0), (180 0), (0 90))").unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        assert!(equatorial_cover(&mut search).unwrap().is_none());
        let SphericalEmptyCapSearch::Found(cap) = spherical_empty_cap(&mut search, None).unwrap()
        else {
            panic!("three sites leave an exterior empty cap");
        };
        let optimum = std::f64::consts::FRAC_PI_2;
        assert!(cap.clearance.lower >= optimum * (1.0 - AUTOMATIC_CIRCLE_RELATIVE_ERROR));
        assert!(!search.covers_point(cap.center).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn empty_and_full_sources_have_distinct_analytic_outcomes() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let empty = Shape::empty_polygon();
        let full = Shape::Polygon(crate::geometry::Polygon::full());
        let empty_complex = SelectedSphericalComplex::build(&empty, frame).unwrap();
        let full_complex = SelectedSphericalComplex::build(&full, frame).unwrap();
        let mut empty_search =
            SelectedNormalSearch::new(empty_complex.support_view(), &metric).unwrap();
        let mut full_search =
            SelectedNormalSearch::new(full_complex.support_view(), &metric).unwrap();

        assert!(matches!(
            spherical_empty_cap(&mut empty_search, None).unwrap(),
            SphericalEmptyCapSearch::Empty
        ));
        assert!(matches!(
            spherical_empty_cap(&mut full_search, None).unwrap(),
            SphericalEmptyCapSearch::Full
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn near_full_source_prunes_covered_world_cells_and_finds_the_hole() {
        use crate::geometry::clearance::ClearanceSource;
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{CoordSeq, Polygon, Ring};

        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let points = [
            Point::new_raw_xy(10.0, 10.0),
            Point::new_raw_xy(12.0, 10.0),
            Point::new_raw_xy(12.0, 12.0),
            Point::new_raw_xy(10.0, 12.0),
            Point::new_raw_xy(10.0, 10.0),
        ];
        let ring = Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap();
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Right),
            Vec::new(),
        ));
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        {
            let search = RefCell::new(&mut search);
            let exterior = Exterior { search: &search };
            let roots = NormalCell::roots();
            for cell in roots {
                let [x, y, z] = cell.center();
                let center = frame
                    .point_from_geodesic(Point::new_raw_xy(
                        y.atan2(x).to_degrees(),
                        z.atan2((x * x + y * y).sqrt()).to_degrees(),
                    ))
                    .unwrap();
                assert!(!exterior.contains(center).unwrap());
            }
            let mut world = WorldSurface {
                metric: &metric,
                region: Some(&exterior),
                seed: None,
            };
            assert!(roots.into_iter().any(|cell| {
                <WorldSurface<'_, '_> as ClearanceSource<SelectedDistance<'_, '_, '_>>>::probe(
                    &mut world, &cell,
                )
                .unwrap()
                .is_none()
            }));
        }
        let SphericalEmptyCapSearch::Found(cap) =
            spherical_empty_cap(&mut search, Some(0.001)).unwrap()
        else {
            panic!("the open hole admits an exterior center");
        };
        assert!(!search.covers_point(cap.center).unwrap());
        assert!(cap.clearance.estimate > 0.005);
        assert!(cap.optimum.upper >= cap.clearance.lower);
    }
}
