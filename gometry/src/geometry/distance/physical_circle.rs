//! Physical circle objectives over each source Space's selected support.
//!
//! Each source model owns its selected support and original curves. The shared
//! clearance frontier searches physical centers and boundary or farthest-source
//! objectives without replacing those curves with projected geometry.

use std::cell::RefCell;

use super::normal_parts::{SelectedNormalSearch, selected_coverage_upper};
use super::physical_point::CirclePointTarget;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::clearance::normal_cell::NormalCell;
use crate::geometry::clearance::world::{SurfaceRegion, WorldSurface};
use crate::geometry::clearance::{
    AUTOMATIC_CIRCLE_RELATIVE_ERROR, ClearanceAccuracy, ClearanceBounds, ClearanceGoal,
    ClearanceObjective, ClearanceProbe, ClearanceSample, ClearanceSampleBounds, ClearanceSource,
    ClearanceWitness, search_clearance,
};
use crate::geometry::graph::ArealLayout;
use crate::geometry::interval::PI_UPPER;
use crate::geometry::topology::SelectedSphericalComplex;
use crate::geometry::{
    Coordinates as _, ExpansionBudget, GeodesicMetric as _, GeometryErrorKind, Point, Shape,
    TopologyDomain,
};

/// One source-pair center proposal and its independent accuracy obligations.
pub(super) struct CircleSeed {
    /// Published native-frame proposal, not a restriction on the center domain.
    pub(super) center: Point,
    /// Triangle-inequality lower bound on every complete-source covering radius.
    pub(super) lower: f64,
    /// Spherical evaluator and publication displacement from the ideal midpoint.
    ///
    /// Ellipsoidal midpoint candidates are remeasured by the complete objective
    /// and do not add a spherical publication floor.
    pub(super) publication_error: f64,
}

impl CircleSeed {
    /// Compose midpoint publication with the point kernel's local uncertainty.
    ///
    /// Where publication dominates automatic accuracy, the radius is at most
    /// publication_error / automatic_fraction. Else the requested relative gap
    /// already dominates the inverse allowance. No whole-sphere floor is added.
    pub(super) fn accuracy_floor(&self, metric: &GeodesicMetric) -> f64 {
        let scale = self
            .lower
            .max(self.publication_error / AUTOMATIC_CIRCLE_RELATIVE_ERROR);
        (self.publication_error
            + metric
                .point_distance_policy(scale)
                .evaluation_allowance(4.0))
        .next_up()
    }
}

/// The global normal cover plus a native-coordinate proposal cover.
///
/// The global cells remain authoritative for the complete center domain. The
/// source-bounds rectangle is an additional patch on the same frontier, so
/// representable native centers are not lost solely to normal-vector rounding.
pub(super) struct CircleCenterSurface<'source, 'query> {
    pub(super) world: WorldSurface<'source, 'query>,
    pub(super) native: Option<super::physical_hausdorff::native_area::NativeAreaBounds>,
    pub(super) domain: TopologyDomain,
}

/// One complete global center cell or an additional native-coordinate proposal.
pub(super) enum CircleCenterPatch {
    /// A normal-sphere cell from the global center cover.
    World(NormalCell),
    /// A source-bounds rectangle with native-coordinate refinement.
    Native(super::physical_hausdorff::native_area::NativeAreaBounds),
}

impl<T: ClearanceObjective> ClearanceSource<T> for CircleCenterSurface<'_, '_> {
    type Patch = CircleCenterPatch;
    type Witness = ();

    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        let roots = NormalCell::roots();
        let mut patches =
            Vec::with_capacity(roots.len().wrapping_add(usize::from(self.native.is_some())));
        patches.extend(roots.into_iter().map(CircleCenterPatch::World));
        if let Some(native) = self.native {
            patches.push(CircleCenterPatch::Native(native));
        }
        Ok(patches)
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<Self::Witness>) -> Result<()>>(
        &mut self,
        visit: Visitor,
    ) -> Result<()> {
        <WorldSurface<'_, '_> as ClearanceSource<T>>::visit_witnesses(&mut self.world, visit)
    }

    fn probe(&mut self, patch: &Self::Patch) -> Result<Option<ClearanceProbe<Self::Witness>>> {
        match patch {
            CircleCenterPatch::World(cell) => {
                <WorldSurface<'_, '_> as ClearanceSource<T>>::probe(&mut self.world, cell)
            },
            CircleCenterPatch::Native(bounds) => {
                let center = bounds.center();
                if let TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) = self.domain
                {
                    let canonical = frame
                        .canonical_computed_point(center)
                        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                    if !crate::geometry::same_topological_coordinate(center.x, canonical.x)
                        || !crate::geometry::same_topological_coordinate(center.y, canonical.y)
                    {
                        // The global cover remains complete. Do not use a
                        // native proposal whose published center moved away
                        // from the point used to construct its cover.
                        return Ok(None);
                    }
                }
                let selected = self
                    .world
                    .region
                    .map_or(Ok(true), |region| region.contains(center))?;
                Ok(Some(ClearanceProbe {
                    center,
                    selected: selected.then_some(()),
                    witness_error: 0.0,
                    radius: bounds.physical_radius(self.world.metric)?,
                }))
            },
        }
    }

    fn split(&self, patch: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
        match patch {
            CircleCenterPatch::World(cell) => Ok(cell
                .split()
                .map(|children| children.map(CircleCenterPatch::World))),
            CircleCenterPatch::Native(bounds) => Ok(bounds
                .split(self.world.metric.frame)?
                .map(|children| children.map(CircleCenterPatch::Native))),
        }
    }
}

/// Convert a physical tolerance to the units of a scaled search surface.
pub(super) fn search_tolerance(value: Option<f64>, selected: f64, working: f64) -> Option<f64> {
    let value = value?;
    if value == 0.0 {
        return Some(0.0);
    }
    let value_factor = crate::geometry::axis_pow2_scale(value);
    let selected_factor = crate::geometry::axis_pow2_scale(selected);
    let working_factor = crate::geometry::axis_pow2_scale(working);
    let significand =
        (value * value_factor) * (working * working_factor) / (selected * selected_factor);
    let exponent = crate::geometry::power_of_two_exponent(selected_factor)
        .wrapping_sub(crate::geometry::power_of_two_exponent(value_factor))
        .wrapping_sub(crate::geometry::power_of_two_exponent(working_factor));
    Some(crate::geometry::scale_by_power_of_two(significand, exponent).min(f64::MAX))
}

/// Compare finite nonnegative work radii after undoing their surface axes.
pub(super) fn compare_work_radii(
    left: f64,
    left_axis: f64,
    right: f64,
    right_axis: f64,
) -> Result<std::cmp::Ordering> {
    let left = crate::geometry::ExactDyadic::from_f64(left)
        .try_product(&crate::geometry::ExactDyadic::from_f64(right_axis))?;
    let right = crate::geometry::ExactDyadic::from_f64(right)
        .try_product(&crate::geometry::ExactDyadic::from_f64(left_axis))?;
    Ok(left.cmp(&right))
}

/// Choose an initial scale that keeps a tiny native source's bounding cover
/// normal before the shared clearance frontier evaluates it.
pub(super) fn initial_search_axis(
    unit_metric: &GeodesicMetric,
    native: Option<super::physical_hausdorff::native_area::NativeAreaBounds>,
) -> Result<f64> {
    let Some(bounds) = native else {
        return Ok(1.0);
    };
    let cover = bounds.physical_radius(unit_metric)?;
    if cover > 0.0 && !cover.is_normal() {
        Ok(crate::geometry::scale_by_power_of_two(1.0, 500))
    } else {
        Ok(1.0)
    }
}

/// Inscribed center and its finite clearance, or a boundary-free support.
pub(crate) enum PhysicalInscribedCircle {
    /// A selected center and finite clearance measured on the given axis.
    Finite {
        center: Point,
        radius: f64,
        axis: f64,
    },
    /// A selected center in a boundary-free full surface.
    Unbounded { center: Point },
}

/// Coincidence of original sites for a source whose full support is point/line.
#[derive(Clone, Copy)]
pub(super) enum OriginalSiteCoincidence {
    /// A polygonal component prevents a conclusion from original sites alone.
    Ineligible,
    /// At least two original sites are physically distinct.
    Distinct,
    /// Every original site is the same physical position.
    Coincident(Point),
}

/// Whether every nonempty component contributes its original point/line support.
fn original_point_line_support(shape: &Shape) -> bool {
    shape
        .try_for_each_first_component(&mut |component| match component {
            crate::geometry::Component::Polygon(polygon)
                if polygon.is_full() || polygon.rings().any(|ring| !ring.coords().is_empty()) =>
            {
                Err(())
            },
            crate::geometry::Component::Point(_)
            | crate::geometry::Component::LineString(_)
            | crate::geometry::Component::Polygon(_) => Ok(()),
        })
        .is_ok()
}

/// Re-evaluate a spherical enclosing radius before normalized-angle narrowing.
///
/// Point sets are complete as stored sites. For normal-sphere point/line
/// support, an enclosing cap smaller than a hemisphere also contains every
/// minor arc between its endpoints. Qualified short Literal and Chart curves
/// add their complete displacement from those arcs. The center is already
/// solved; no optimization is repeated and the returned temporary angle is
/// not retained beside the disk.
pub(crate) fn spherical_enclosing_angle(
    metric: &GeodesicMetric,
    domain: TopologyDomain,
    shape: &Shape,
    center: Point,
) -> Result<Option<crate::geometry::ExactRational>> {
    use std::ops::ControlFlow;

    use crate::geometry::{ExactDyadic, ExactRational};

    if metric.spherical_radius().is_none() {
        return Ok(None);
    }
    let points = shape.point_set_only();
    if !points && !original_point_line_support(shape) {
        return Ok(None);
    }
    let mut curve_error = ExactRational::zero();
    if !points && !matches!(domain, TopologyDomain::Spherical(_)) {
        let traversal =
            shape.for_each_first_segment_chain(crate::geometry::RunIdentity::XY, |chain| {
                let mut points = chain.iter_coords();
                let Some(mut first) = points.next() else {
                    return ControlFlow::Continue(());
                };
                for last in points {
                    let error = match literal_edge_enclosure(metric.frame, [first, last]) {
                        Ok(Some(error)) => error,
                        Ok(None) => return ControlFlow::Break(Ok(None)),
                        Err(error) => return ControlFlow::Break(Err(error)),
                    };
                    match error.try_cmp(&curve_error) {
                        Ok(std::cmp::Ordering::Greater) => curve_error = error,
                        Ok(_) => {},
                        Err(error) => return ControlFlow::Break(Err(error)),
                    }
                    first = last;
                }
                ControlFlow::Continue(())
            });
        if let ControlFlow::Break(result) = traversal {
            return result;
        }
    }
    let unit = crate::crs::SphereRadius::new(1.0).expect("unit radius is positive");
    let mut maximum = ExactDyadic::zero();
    let traversal = shape.try_for_each_first_xy_point_run(|point| {
        match crate::crs::spherical_point_distance_wide(metric.frame, unit, center, point) {
            Ok(distance) => {
                if distance.cmp(&maximum).is_gt() {
                    maximum = distance;
                }
                ControlFlow::Continue(())
            },
            Err(error) => ControlFlow::Break(error),
        }
    });
    if let ControlFlow::Break(error) = traversal {
        return Err(error);
    }
    let enclosing = ExactRational::from_dyadic(maximum)
        .try_product(&ExactRational::from_f64(
            1.0 + crate::geometry::GeodesicNumericalPolicy::SPHERICAL_LOCAL_RELATIVE,
        ))?
        .try_add(&curve_error)?;
    if !points
        && !enclosing
            .try_cmp(&ExactRational::from_f64(std::f64::consts::FRAC_PI_2))?
            .is_lt()
    {
        return Ok(None);
    }
    Ok(Some(enclosing))
}

/// Bound a literal short edge's displacement from its normal-sphere minor arc.
///
/// The source-local normal sampler is affine in native coordinates before
/// publication. Its endpoint correction and its whole-interval evaluator
/// remainder each cost at most that sampler's angular L1 allowance. Exact
/// equatorial/meridional paths need neither correction. Longer or unqualified
/// chart branches leave radius evaluation to the complete physical frontier.
fn literal_edge_enclosure(
    frame: crate::geographic::GeographicFrame,
    [first, last]: [Point; 2],
) -> Result<Option<crate::geometry::ExactRational>> {
    use crate::geometry::{ExactDyadic, ExactRational};

    let first_latitude = crate::geographic::Latitude::from_admitted(frame, first.y);
    let last_latitude = crate::geographic::Latitude::from_admitted(frame, last.y);
    if first_latitude.identity(frame) == crate::geographic::SeamIdentity::Pole
        && last_latitude.get().to_bits() == first_latitude.get().to_bits()
    {
        return Ok(Some(ExactRational::zero()));
    }
    let longitude = ExactDyadic::from_f64(last.x)
        .try_subtract(ExactDyadic::from_f64(first.x))?
        .abs();
    if longitude
        .cmp(&ExactDyadic::from_f64(frame.longitude().half_period()))
        .is_gt()
    {
        return Ok(None);
    }
    if longitude.is_zero()
        || first_latitude.get().to_bits() == 0.0_f64.to_bits()
            && last_latitude.get().to_bits() == 0.0_f64.to_bits()
    {
        return Ok(Some(ExactRational::zero()));
    }
    let arc = match crate::geographic::NormalArc::from_admitted(frame, &[first, last]) {
        Ok(Some(arc)) => arc,
        Ok(None) => return Ok(Some(ExactRational::zero())),
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
            ) =>
        {
            return Ok(None);
        },
        Err(error) => return Err(error),
    };
    arc.local_sample(frame, [first, last], &ExactDyadic::one())?
        .map(|sample| {
            sample
                .approximation_angle
                .try_product(&ExactRational::from_f64(2.0))
        })
        .transpose()
}

/// Classify original-site coincidence without treating a collapsed ray as proof.
///
/// Distinct literal coordinate positions at that site cannot share a
/// zero-radius planar realization. A noncoincident Planar point set containing
/// a pole forces every enclosing disk to contain that pole.
pub(super) fn coincident_original_sites(
    metric: &GeodesicMetric,
    domain: TopologyDomain,
    shape: &Shape,
) -> Result<OriginalSiteCoincidence> {
    let eligible = if matches!(domain, TopologyDomain::Spherical(_)) {
        original_point_line_support(shape)
    } else {
        shape.point_set_only()
    };
    if !eligible {
        return Ok(OriginalSiteCoincidence::Ineligible);
    }
    let mut first = None;
    let mut distinct = false;
    let planar = matches!(domain, TopologyDomain::Cartesian);
    let mut pole_longitudes = [None, None];
    let distinct_planar_positions = || {
        GeometryErrorKind::message(
            "the solved physical circle cannot represent distinct planar positions at one physical site; \
             use to_space() to convert to a geographic Space",
        )
    };
    let traversal = shape.try_for_each_first_point_run(|point| {
        if planar {
            let latitude = crate::geographic::Latitude::from_admitted(metric.frame, point.y).get();
            if crate::geometry::same_topological_coordinate(
                latitude.abs(),
                metric.frame.pole().abs(),
            ) {
                let [north, south] = &mut pole_longitudes;
                let pole = if latitude.is_sign_negative() {
                    south
                } else {
                    north
                };
                if pole.is_some_and(|longitude| {
                    !crate::geometry::same_topological_coordinate(longitude, point.x)
                }) {
                    return std::ops::ControlFlow::Break(Err(distinct_planar_positions()));
                }
                *pole = Some(point.x);
            }
        }
        if distinct {
            return std::ops::ControlFlow::Continue(());
        }
        let Some(original) = first else {
            first = Some(point);
            return std::ops::ControlFlow::Continue(());
        };
        match metric.frame.same_physical_site(original, point) {
            Ok(true)
                if planar
                    && (!crate::geometry::same_topological_coordinate(original.x, point.x)
                        || !crate::geometry::same_topological_coordinate(original.y, point.y)) =>
            {
                std::ops::ControlFlow::Break(Err(distinct_planar_positions()))
            },
            Ok(true) => std::ops::ControlFlow::Continue(()),
            Ok(false) if planar => {
                // Later sites can still reveal a pole or conflicting pole positions.
                distinct = true;
                std::ops::ControlFlow::Continue(())
            },
            Ok(false) => std::ops::ControlFlow::Break(Ok(OriginalSiteCoincidence::Distinct)),
            Err(error) => std::ops::ControlFlow::Break(Err(error)),
        }
    });
    if let std::ops::ControlFlow::Break(outcome) = traversal {
        return outcome;
    }
    if planar && distinct && pole_longitudes.iter().any(Option::is_some) {
        return Err(GeometryErrorKind::message(
            "the solved physical circle contains a pole in Planar Space; \
             use to_space() to convert to a geographic Space",
        ));
    }
    Ok(if distinct {
        OriginalSiteCoincidence::Distinct
    } else if let Some(point) = first {
        OriginalSiteCoincidence::Coincident(point)
    } else {
        OriginalSiteCoincidence::Ineligible
    })
}

/// Seed a world search and its diameter lower bound from original occupied sites.
///
/// The seed is only a candidate center; the complete selected support remains
/// the objective. A pair's half-distance is a lower bound for every covering
/// radius by the triangle inequality, even when the rounded midpoint is not
/// optimal or additional sites, curves or faces govern the result.
pub(super) fn original_point_line_seed(
    metric: &GeodesicMetric,
    shape: &Shape,
) -> Result<Option<CircleSeed>> {
    if !original_point_line_support(shape) {
        return Ok(None);
    }
    let std::ops::ControlFlow::Break(original) =
        shape.try_for_each_first_point_run(std::ops::ControlFlow::Break)
    else {
        return Ok(None);
    };
    // A closed chain or repeated endpoint must not erase the useful seed.
    // Two angular farthest-site sweeps keep an initial interior point from
    // weakening the useful pair. Angular separation only chooses sites; the
    // selected physical metric supplies the final diameter bound.
    let farthest = |start| -> Result<Option<Point>> {
        let mut farthest = None;
        let radius = crate::crs::SphereRadius::new(1.0).expect("unit radius is positive");
        let traversal = shape.try_for_each_first_point_run(|point| {
            match crate::crs::spherical_point_distance_wide(metric.frame, radius, start, point) {
                Ok(distance) => {
                    if !distance.is_zero()
                        && farthest.as_ref().is_none_or(
                            |(_, previous): &(Point, crate::geometry::ExactDyadic)| {
                                distance.cmp(previous).is_gt()
                            },
                        )
                    {
                        farthest = Some((point, distance));
                    }
                    std::ops::ControlFlow::Continue(())
                },
                Err(error) => std::ops::ControlFlow::Break(error),
            }
        });
        if let std::ops::ControlFlow::Break(error) = traversal {
            return Err(error);
        }
        Ok(farthest.map(|(point, _)| point))
    };
    let Some(first) = farthest(original)? else {
        return Ok(None);
    };
    let last = farthest(first)?.expect("the original site is distinct from the first sweep");
    point_pair_seed(metric, first, last).map(Some)
}

/// Bound the enclosing objective using two actual selected support sites.
pub(super) fn point_pair_seed(
    metric: &GeodesicMetric,
    first: Point,
    last: Point,
) -> Result<CircleSeed> {
    let Some(radius) = metric.spherical_radius() else {
        let distance = super::physical_point::point_distance_bounds(metric, first, last)?;
        let [first, last] = [first, last].map(|point| {
            metric
                .frame
                .to_geodesic_point(point)
                .map_err(|error| GeometryErrorKind::message(error.to_string()))
        });
        let (first, last) = (first?, last?);
        let (longitude, latitude, _) = crate::crs::geodesic_point_between(
            &metric.geodesic,
            first.x,
            first.y,
            last.x,
            last.y,
            0.5,
            true,
        )?;
        let center = metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(longitude, latitude))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        return Ok(CircleSeed {
            center,
            lower: (distance.lower * 0.5).next_down().max(0.0),
            publication_error: 0.0,
        });
    };
    let unit_radius = crate::crs::SphereRadius::new(1.0).expect("unit radius is positive");
    let unit_span =
        crate::crs::spherical_point_distance_wide(metric.frame, unit_radius, first, last)?;
    if unit_span.is_zero() {
        return Ok(CircleSeed {
            center: first.to_xy(),
            lower: 0.0,
            publication_error: 0.0,
        });
    }
    let arc = match crate::geographic::NormalArc::from_admitted(metric.frame, &[first, last]) {
        Ok(arc) => arc,
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
            ) =>
        {
            None
        },
        Err(error) => return Err(error),
    };
    let (center, publication_error) = if let Some(arc) = arc {
        let sample = arc.midpoint_sample(metric.frame, [first, last])?;
        (
            sample.point,
            metric.exact_normal_displacement_upper(&sample.error_angle()?)?,
        )
    } else {
        // Antipodal point sets admit many optimal centers. The unit primitive
        // selects one deterministically without overflowing a work-axis length.
        let first_geo = metric
            .frame
            .to_geodesic_point(first)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let last_geo = metric
            .frame
            .to_geodesic_point(last)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let (longitude, latitude, _) = crate::crs::geodesic_point_between(
            &geographiclib_rs::Geodesic::new(1.0, 0.0),
            first_geo.x,
            first_geo.y,
            last_geo.x,
            last_geo.y,
            0.5,
            true,
        )?;
        let geographic = Point::new_raw_xy(longitude, latitude);
        let native = metric
            .frame
            .point_from_geodesic(geographic)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        (
            native,
            metric.spherical_roundtrip_allowance(geographic, native)?,
        )
    };
    let half_distance =
        crate::crs::spherical_point_distance_wide(metric.frame, radius, first, last)?
            .try_product(&crate::geometry::ExactDyadic::from_f64(0.5))?;
    let estimate = crate::geometry::round_nonnegative_distance(half_distance)?;
    let lower = if estimate.is_infinite() {
        f64::MAX
    } else {
        (estimate - 64.0 * f64::EPSILON * estimate)
            .next_down()
            .max(0.0)
    };
    Ok(CircleSeed {
        center,
        lower,
        publication_error,
    })
}

/// Maximize physical boundary clearance using the source Space's selected support.
pub(crate) fn inscribed_circle(
    metric: &GeodesicMetric,
    domain: TopologyDomain,
    shape: &Shape,
    tolerance: Option<f64>,
) -> Result<Option<PhysicalInscribedCircle>> {
    match domain {
        TopologyDomain::Spherical(_) => spherical_inscribed_circle(metric, shape, tolerance),
        TopologyDomain::Cartesian | TopologyDomain::Chart(_) => {
            super::physical_hausdorff::inscribed_circle(metric, domain, shape, tolerance)
        },
    }
}

/// Minimize covering radius in the source Space.
///
/// The returned radius is measured on a geometrically equivalent surface with
/// the returned semi-major axis. Keeping that scale with the result lets the
/// caller retain its numerical radius before converting to the selected units.
pub(crate) fn bounding_circle(
    metric: &GeodesicMetric,
    domain: TopologyDomain,
    shape: &Shape,
    tolerance: Option<f64>,
) -> Result<Option<(Point, f64, f64)>> {
    match domain {
        TopologyDomain::Spherical(_) => {
            super::physical_hausdorff::normal_bounding_circle(metric, shape, tolerance)
        },
        TopologyDomain::Cartesian | TopologyDomain::Chart(_) => {
            super::physical_hausdorff::linear_bounding_circle(metric, domain, shape, tolerance)
        },
    }
}

struct CircleSupport<'source> {
    search: RefCell<SelectedNormalSearch<'source>>,
}

impl SurfaceRegion for CircleSupport<'_> {
    fn may_intersect(&self, cell: NormalCell) -> Result<bool> {
        self.search.borrow_mut().may_intersect_cell(cell)
    }

    fn contains(&self, point: Point) -> Result<bool> {
        self.search.borrow_mut().covers_point(point)
    }
}

struct CircleTarget<'a, 'source> {
    support: &'a CircleSupport<'source>,
}

/// The farthest distance to a nonempty fixed source, evaluated by the shared frontier.
pub(super) struct FarthestSupport<'source, S> {
    pub(super) source: &'source mut S,
    pub(super) target: CirclePointTarget<'source>,
}

impl<'source, S: ClearanceSource<CirclePointTarget<'source>>> ClearanceObjective
    for FarthestSupport<'source, S>
{
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        absolute_error: Option<f64>,
        work: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        self.target.point = point;
        let floor = if self.target.metric.spherical_radius().is_some() {
            0.0
        } else {
            self.target
                .metric
                .geodesic_numerical_policy()
                .backend_floor()
        };
        let upper = self.target.metric.normal_displacement_upper(PI_UPPER);
        let result = search_clearance(
            self.source,
            &mut self.target,
            ClearanceAccuracy::new(absolute_error, floor),
            ClearanceBounds { lower: 0.0, upper },
            ClearanceGoal::Maximum,
            work,
        )?;
        Ok(ClearanceSample {
            bounds: ClearanceSampleBounds {
                // The enclosing objective publishes this probe's upper
                // bound, so that same value selects the retained center.
                estimate: result.bounds.upper,
                lower: result.bounds.lower,
                upper: result.bounds.upper,
            },
            witness: (),
        })
    }
}

impl ClearanceObjective for CircleTarget<'_, '_> {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        absolute_error: Option<f64>,
        _: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        let mut search = self.support.search.borrow_mut();
        let bounds = search.boundary_search_bounds_where(point, absolute_error, &|_| true)?;
        let mut sample: ClearanceSample<()> = bounds.into();
        // Inscribed circles publish a conservative lower bound. Select the
        // center on that same value rather than another sample's estimate.
        sample.bounds.estimate = sample.bounds.lower;
        Ok(sample)
    }
}

/// Search a spherical source's physical inscribed circle.
///
/// The returned radius is in metres and conservative at the retained center.
/// `None` denotes empty selected support.
fn spherical_inscribed_circle(
    metric: &GeodesicMetric,
    shape: &Shape,
    tolerance: Option<f64>,
) -> Result<Option<PhysicalInscribedCircle>> {
    shape
        .polygonal()
        .ok_or(GeometryErrorKind::PolygonRequired)?;
    let unit = std::cell::OnceCell::new();
    let medium = std::cell::OnceCell::new();
    let maximum = std::cell::OnceCell::new();
    let complex = SelectedSphericalComplex::build(shape, metric.frame)?;
    let selected = complex.support_view();
    let layout = selected.layout();
    let center = || {
        metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(0.0, 0.0))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))
    };
    if matches!(layout.areal, ArealLayout::Full) {
        return Ok(Some(PhysicalInscribedCircle::Unbounded {
            center: center()?,
        }));
    }
    if matches!(layout.areal, ArealLayout::Empty)
        && layout.lines.is_empty()
        && layout.points.is_empty()
    {
        return Ok(None);
    }
    if matches!(layout.areal, ArealLayout::Empty) {
        // A lower-dimensional selected polygon has no positive-radius disk.
        // Use an occupied site, rather than querying an empty areal boundary.
        let node = layout.points.first().copied().or_else(|| {
            layout
                .lines
                .first()
                .and_then(|walk| walk.darts().first())
                .map(|&dart| {
                    let [first, _] = complex.span(dart).nodes();
                    first
                })
        });
        let node = node.expect("nonempty support has an occupied node");
        let point = metric.with_original_source_context(
            TopologyDomain::Spherical(metric.frame),
            |context| {
                let mut sites = complex.resolve_sites(&[node], shape.axes(), context)?;
                Ok::<_, crate::error::Error>(
                    sites.pop().expect("one requested node produces one site"),
                )
            },
        )?;
        return Ok(Some(PhysicalInscribedCircle::Finite {
            center: point,
            radius: 0.0,
            axis: metric.geodesic.a,
        }));
    }
    let mut search = SelectedNormalSearch::new(selected, metric)?;
    let seed = search
        .visit_boundary_points(|point| Ok(std::ops::ControlFlow::Break(point)))?
        .break_value();
    let support = CircleSupport {
        search: RefCell::new(search),
    };
    let mut work = ExpansionBudget::new("circle", "tolerance");
    let native = shape
        .bounds()
        .map(super::physical_hausdorff::native_area::NativeAreaBounds::from_bounds);
    let unit_metric = if metric.geodesic.a.to_bits() == 1.0_f64.to_bits() {
        metric
    } else {
        unit.get_or_init(|| metric.scaled_surface(1.0))
    };
    let order = if initial_search_axis(unit_metric, native)?.to_bits() == 1.0_f64.to_bits() {
        [0, 1, 2, 3]
    } else {
        [2, 0, 1, 3]
    };
    let mut retained = None;
    for index in order {
        let axis = match index {
            0 => metric.geodesic.a,
            1 => 1.0,
            2 => crate::geometry::scale_by_power_of_two(1.0, 500),
            _ => f64::MAX,
        };
        if index != 0 && axis.to_bits() == metric.geodesic.a.to_bits() {
            continue;
        }
        let working = match index {
            0 => metric,
            1 => unit.get_or_init(|| metric.scaled_surface(1.0)),
            2 => medium.get_or_init(|| metric.scaled_surface(axis)),
            _ => maximum.get_or_init(|| metric.scaled_surface(f64::MAX)),
        };
        let coverage_upper = {
            let mut search = support.search.borrow_mut();
            search.rebind_scale(working);
            selected_coverage_upper(&mut search, &complex, working)?
        };
        let mut source = CircleCenterSurface {
            world: WorldSurface {
                metric: working,
                region: Some(&support as &dyn SurfaceRegion),
                seed,
            },
            native,
            domain: TopologyDomain::Spherical(working.frame),
        };
        let mut target = CircleTarget { support: &support };
        let floor = if working.spherical_radius().is_some() {
            0.0
        } else {
            working.geodesic_numerical_policy().backend_floor()
        };
        let work_tolerance = search_tolerance(tolerance, metric.geodesic.a, working.geodesic.a);
        let accuracy = ClearanceAccuracy::circle(work_tolerance, floor);
        let maximum_distance = working.normal_displacement_upper(PI_UPPER);
        let result = search_clearance(
            &mut source,
            &mut target,
            accuracy,
            ClearanceBounds {
                lower: 0.0,
                upper: maximum_distance.next_up().min(coverage_upper),
            },
            ClearanceGoal::Maximum,
            &mut work,
        )?;
        let Some(attained) = result.attained else {
            if retained.is_some() {
                break;
            }
            return Err(GeometryErrorKind::message(
                "circle search found no selected center",
            ));
        };
        let radius = attained.sample.bounds.lower;
        if !radius.is_finite() || radius == 0.0 {
            continue;
        }
        let replace = if let Some((_, previous, previous_axis)) = retained {
            compare_work_radii(radius, working.geodesic.a, previous, previous_axis)?.is_gt()
        } else {
            true
        };
        if replace {
            retained = Some((attained.source.point, radius, working.geodesic.a));
        }
        let upper = result.bounds.upper.max(attained.sample.bounds.upper);
        let requested = work_tolerance.unwrap_or(AUTOMATIC_CIRCLE_RELATIVE_ERROR * radius);
        if radius.is_normal() && (upper - radius).max(0.0) <= requested {
            break;
        }
    }
    let Some((center, radius, axis)) = retained else {
        return Err(GeometryErrorKind::message(
            "maximum_inscribed_circle could not resolve positive selected-area clearance",
        ));
    };
    Ok(Some(PhysicalInscribedCircle::Finite {
        center,
        radius,
        axis,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::clearance::counters;
    use crate::geometry::space::GeometryModel;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn farthest_objective_uses_the_callers_refinement_account() {
        struct Source;
        impl ClearanceSource<CirclePointTarget<'_>> for Source {
            type Patch = [f64; 2];
            type Witness = ();

            fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
                Ok(vec![[0.0, 1.0]])
            }

            fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
                &mut self,
                mut visit: Visitor,
            ) -> Result<()> {
                visit(ClearanceWitness {
                    point: Point::new_raw_xy(0.0, 0.0),
                    locator: (),
                })
            }

            fn probe(&mut self, patch: &Self::Patch) -> Result<Option<ClearanceProbe<()>>> {
                Ok(Some(ClearanceProbe {
                    center: Point::new_raw_xy(f64::midpoint(patch[0], patch[1]), 0.0),
                    selected: Some(()),
                    witness_error: 0.0,
                    radius: patch[1] - patch[0],
                }))
            }

            fn split(&self, patch: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
                let midpoint = f64::midpoint(patch[0], patch[1]);
                Ok(Some([[patch[0], midpoint], [midpoint, patch[1]]]))
            }
        }

        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let mut source = Source;
        let mut work = ExpansionBudget::new("minimum_bounding_circle", "tolerance");
        work.add(crate::geometry::GENERATED_ITEM_LIMIT).unwrap();
        let mut objective = FarthestSupport {
            source: &mut source,
            target: CirclePointTarget {
                metric: &metric,
                point: Point::new_raw_xy(0.0, 0.0),
            },
        };
        let sample = objective
            .evaluate(Point::new_raw_xy(0.0, 0.0), Some(0.0), &mut work)
            .unwrap();
        assert_eq!(work.remaining(), 0);
        assert!(sample.bounds.upper > 0.5);
        assert!(sample.bounds.lower < 0.02);
    }

    #[test]
    fn work_tolerance_scales_before_a_subnormal_ratio_is_lost() {
        let tolerance = search_tolerance(Some(1e-300), 1e300, 1e300).unwrap();
        assert!((tolerance / 1e-300 - 1.0).abs() < 1e-14);
    }

    #[test]
    fn work_radius_comparison_does_not_narrow_normalized_values() {
        let smallest = f64::from_bits(1);
        let ordering = compare_work_radii(1e-16, 1e308, smallest, 1.0).unwrap();
        assert!(ordering.is_lt());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn tiny_spherical_seed_keeps_the_original_frame_midpoint() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1e308).unwrap(),
        ));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let expected = (1e-322 * 1e308) * (std::f64::consts::PI / 360.0);
        for source in [
            "MULTIPOINT ((0 0), (1e-322 0))",
            "MULTIPOINT ((5e-323 0), (0 0), (1e-322 0), (5e-323 0))",
            "LINESTRING (0 0, 1e-322 0, 0 0)",
        ] {
            let points = crate::io::parse_wkt(source).unwrap();
            let seed = original_point_line_seed(&metric, &points)
                .unwrap()
                .expect("two physical sites supply a seed");
            assert!(seed.center.x > 0.0 && seed.center.x < 1e-322, "{source}");
            assert!(seed.lower > 0.0 && seed.lower <= expected * (1.0 + 1e-14));
            assert!(seed.lower >= expected * (1.0 - 1e-12), "{source}");
            assert_eq!(seed.publication_error, 0.0);
        }
    }

    #[rstest::rstest]
    #[case::planar(GeometryModel::Planar)]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn ellipsoidal_meridian_circle_uses_its_selected_pair_bound(#[case] model: GeometryModel) {
        let metric_model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = GeodesicMetric::from_model(&metric_model).unwrap();
        let line = crate::io::parse_wkt("LINESTRING (0 0,0 1)").unwrap();
        let domain = match model {
            GeometryModel::Planar => TopologyDomain::Cartesian,
            GeometryModel::Chart => TopologyDomain::Chart(metric.frame),
            GeometryModel::Spherical => TopologyDomain::Spherical(metric.frame),
        };
        // This short meridian is itself a shortest geodesic, so its enclosing
        // radius is half its endpoint distance, independently of the circle search.
        let expected =
            metric.segment_length(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.0, 1.0)) / 2.0;
        counters::reset();
        counters::set_source_evaluation_limit(4096);
        let result = bounding_circle(&metric, domain, &line, Some(0.01));
        let evaluations = counters::source_evaluations();
        counters::reset();
        let (center, radius, axis) = result.unwrap().unwrap();
        let radius = radius * metric.geodesic.a / axis;
        assert!((radius - expected).abs() <= 0.01);
        assert!(evaluations > 0 && evaluations <= 4096);
        for latitude in [0.0, 0.5, 1.0] {
            assert!(
                metric.segment_length(center, Point::new_raw_xy(0.0, latitude)) <= radius + 1e-7
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn spherical_singleton_retains_zero_enclosing_radius() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let point = Shape::Point(Point::new_raw_xy(30.0, 20.0));
        let (center, radius, axis) = bounding_circle(
            &metric,
            TopologyDomain::Spherical(metric.frame),
            &point,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!((center.x, center.y), (30.0, 20.0));
        assert_eq!(radius, 0.0);
        assert_eq!(axis, 1.0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn literal_and_chart_regions_use_boundary_clearance_for_inscribed_circle() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let polygon = crate::io::parse_wkt("POLYGON ((-1 -1, 1 -1, 1 1, -1 1, -1 -1))").unwrap();
        let expected = std::f64::consts::PI / 180.0;
        let tolerance = 0.001;
        for domain in [TopologyDomain::Cartesian, TopologyDomain::Chart(frame)] {
            let PhysicalInscribedCircle::Finite { center, radius, .. } =
                inscribed_circle(&metric, domain, &polygon, Some(tolerance))
                    .unwrap()
                    .unwrap()
            else {
                panic!("a bounded polygon has finite clearance");
            };
            assert!(center.x.abs() <= 1.0 && center.y.abs() <= 1.0);
            assert!(radius <= expected);
            assert!(radius >= expected - tolerance);
        }
    }
}
