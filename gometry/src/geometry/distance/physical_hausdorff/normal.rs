//! Original normal-curve and filled-spherical source adapters.
//!
//! Both directions borrow the same two selected source complexes and prepared
//! nearest indexes. Cube cells cover area interiors; original selected sections
//! and isolated sites provide the remaining source support.

use std::collections::BTreeSet;

use gometry_spherical_sys::{Ray, SelectedQuery};

use super::{full_to_points, same_source_records};
use crate::crs::{GeodesicMetric, NormalDistanceSection};
use crate::error::Result;
use crate::geographic::{ChartPole, GeographicFrame, Latitude};
use crate::geometry::clearance::normal_cell::NormalCell;
use crate::geometry::clearance::normal_section::section_probe;
use crate::geometry::clearance::{
    ClearanceAccuracy, ClearanceBounds, ClearanceGoal, ClearanceObjective, ClearanceProbe,
    ClearanceSample, ClearanceSource, ClearanceWitness, search_clearance,
};
use crate::geometry::distance::CirclePointTarget;
use crate::geometry::distance::normal_parts::{
    SelectedNormalSearch, SelectedNormalSourceParts, selected_coverage_upper,
};
use crate::geometry::graph::{ArealLayout, SelectedLayout};
use crate::geometry::interval::{Interval, PI_UPPER};
use crate::geometry::topology::{SelectedSphericalComplex, SelectedSphericalSupport};
use crate::geometry::{
    ExpansionBudget, GeodesicMetric as _, GeometryErrorKind, NearestDistanceBounds, Point, Shape,
    TopologyDomain,
};

/// A complete continuous source cover over one borrowed normal-search owner.
struct NormalSource<'source, 'search, 'query> {
    complex: &'source SelectedSphericalComplex,
    metric: &'source GeodesicMetric,
    sections: Vec<NormalDistanceSection<'search>>,
    points: Vec<(Point, bool)>,
    area: &'query mut Option<SelectedQuery<'source>>,
}

enum NormalSourcePatch {
    Section { section: usize, interval: [f64; 2] },
    Point(usize),
    Area(NormalCell),
}

/// Optional target-specific closures for original normal patches.
trait NormalPatchObjective: ClearanceObjective {
    fn source_patch_upper(
        &mut self,
        _: &NormalSource<'_, '_, '_>,
        _: &NormalSourcePatch,
    ) -> Result<Option<f64>> {
        Ok(None)
    }
}

impl NormalPatchObjective for CirclePointTarget<'_> {}

impl<'source, 'search, 'query> NormalSource<'source, 'search, 'query> {
    /// Section named by a patch issued from this source.
    #[expect(
        clippy::indexing_slicing,
        reason = "section patches name the same immutable source section roster"
    )]
    fn section(&self, section: usize) -> &NormalDistanceSection<'search> {
        &self.sections[section]
    }

    fn new(
        complex: &'source SelectedSphericalComplex,
        metric: &'source GeodesicMetric,
        search: &'search SelectedNormalSearch<'source>,
        target: &SelectedNormalSearch<'_>,
        mut points: Vec<(Point, bool)>,
        area: &'query mut Option<SelectedQuery<'source>>,
    ) -> Result<Self> {
        // The same complete minor arc contributes zero in this direction,
        // regardless of traversal or attributes. Match the original records
        // only after both candidate owners establish whole-arc eligibility.
        let key = |ends: [Point; 2]| {
            let mut xy = ends.map(|point| [point.x.to_bits(), point.y.to_bits()]);
            xy.sort_unstable();
            xy
        };
        let target_arcs = target.whole_arc_keys()?.map(key).collect::<BTreeSet<_>>();
        let mut sections = Vec::new();
        let mut covered_seed = None;
        for entry in search.source_sections_with_whole_arcs() {
            let (section, whole) = entry?;
            if let Some(ends) = whole
                && target_arcs.contains(&key(ends))
            {
                covered_seed.get_or_insert(ends[0]);
            } else {
                sections.push(section);
            }
        }
        // When every section was discharged, keep an attained source witness.
        if sections.is_empty()
            && points.is_empty()
            && let Some(point) = covered_seed
        {
            points.push((point, true));
        }
        Ok(Self {
            complex,
            metric,
            sections,
            points,
            area,
        })
    }

    const fn from_sections(
        complex: &'source SelectedSphericalComplex,
        metric: &'source GeodesicMetric,
        sections: Vec<NormalDistanceSection<'search>>,
        points: Vec<(Point, bool)>,
        area: &'query mut Option<SelectedQuery<'source>>,
    ) -> Self {
        Self {
            complex,
            metric,
            sections,
            points,
            area,
        }
    }
}

impl<T: NormalPatchObjective> ClearanceSource<T> for NormalSource<'_, '_, '_> {
    type Patch = NormalSourcePatch;
    type Witness = ();

    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        let mut patches = Vec::with_capacity(
            self.sections
                .len()
                .saturating_add(self.points.len())
                .saturating_add(if self.area.is_some() { 6 } else { 0 }),
        );
        patches.extend(
            (0..self.sections.len()).map(|section| NormalSourcePatch::Section {
                section,
                interval: [0.0, 1.0],
            }),
        );
        patches.extend((0..self.points.len()).map(NormalSourcePatch::Point));
        if self.area.is_some() {
            patches.extend(NormalCell::roots().map(NormalSourcePatch::Area));
        }
        Ok(patches)
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
        &mut self,
        mut visit: Visitor,
    ) -> Result<()> {
        let mut visit = |point| visit(ClearanceWitness { point, locator: () });
        for section in &self.sections {
            for (known, parameter) in section.known_endpoints().into_iter().zip([0.0, 1.0]) {
                if known {
                    visit(section.source_point(parameter)?)?;
                }
            }
        }
        for &(point, original) in &self.points {
            if original {
                visit(point)?;
            }
        }
        Ok(())
    }

    fn probe(&mut self, patch: &Self::Patch) -> Result<Option<ClearanceProbe<()>>> {
        let floor = self.metric.geodesic_numerical_policy().backend_floor();
        Ok(Some(match *patch {
            NormalSourcePatch::Section { section, interval } => {
                section_probe(self.metric, self.section(section), interval)?
            },
            NormalSourcePatch::Point(index) => {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "point patches are issued by this unchanged source point roster"
                )]
                let (point, original) = self.points[index];
                let position_error = if original {
                    0.0
                } else {
                    self.metric
                        .geodesic_numerical_policy()
                        .evaluation_allowance(64.0)
                };
                ClearanceProbe {
                    center: point,
                    selected: Some(()),
                    witness_error: position_error,
                    radius: position_error,
                }
            },
            NormalSourcePatch::Area(cell) => {
                let query = self
                    .area
                    .as_mut()
                    .expect("area patches belong to an occupied area source");
                if !cell.may_intersect(query)? {
                    return Ok(None);
                }
                let [x, y, z] = cell.center();
                let center = self
                    .metric
                    .frame
                    .point_from_geodesic(Point::new_raw_xy(
                        y.atan2(x).to_degrees(),
                        z.atan2((x * x + y * y).sqrt()).to_degrees(),
                    ))
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                let ray = Ray {
                    coordinates: self.complex.site_ray(center)?,
                };
                // SAFETY: the admitted native point codec returned a finite
                // near-unit direction. The query borrows this same complex.
                let selected = unsafe { query.covers_point(ray) }
                    .map_err(GeometryErrorKind::native_message)?;
                ClearanceProbe {
                    center,
                    selected: selected.then_some(()),
                    witness_error: 0.0,
                    radius: self.metric.normal_displacement_upper(cell.angular_radius()) + floor,
                }
            },
        }))
    }

    fn split(&self, patch: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
        Ok(match *patch {
            NormalSourcePatch::Section {
                section,
                interval: [low, high],
            } => {
                let middle = f64::midpoint(low, high);
                (middle > low && middle < high).then_some([
                    NormalSourcePatch::Section {
                        section,
                        interval: [low, middle],
                    },
                    NormalSourcePatch::Section {
                        section,
                        interval: [middle, high],
                    },
                ])
            },
            NormalSourcePatch::Point(_) => None,
            NormalSourcePatch::Area(cell) => cell
                .split()
                .map(|children| children.map(NormalSourcePatch::Area)),
        })
    }

    fn additional_upper(
        &self,
        patch: &Self::Patch,
        target: &mut T,
        _absolute_error: Option<f64>,
    ) -> Result<Option<f64>> {
        target.source_patch_upper(self, patch)
    }
}

struct NormalTarget<'source, 'search, 'query> {
    search: &'search mut SelectedNormalSearch<'source>,
    area: &'query mut Option<SelectedQuery<'source>>,
    poles: [Option<Point>; 2],
    metric: &'source GeodesicMetric,
}

impl ClearanceObjective for NormalTarget<'_, '_, '_> {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        absolute_error: Option<f64>,
        _work: &mut crate::geometry::ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        let bounds = if let Some(error) = absolute_error {
            self.search.search_bounds(point, error)?
        } else {
            let (estimate, _) = self.search.search(point, None)?;
            NearestDistanceBounds::unknown(estimate.unwrap_or(f64::INFINITY))
        };
        Ok(bounds.into())
    }
}

impl NormalTarget<'_, '_, '_> {
    fn normal_cell_upper(&mut self, cell: NormalCell) -> Result<Option<f64>> {
        if let Some(area) = self.area.as_mut()
            && cell.covered(area)?
        {
            return Ok(Some(0.0));
        }
        Ok(None)
    }

    fn normal_cap_upper(&mut self, center: [f64; 3], angular_radius: f64) -> Result<Option<f64>> {
        if let Some(cell) = NormalCell::enclosing_cap(center, angular_radius) {
            return self.normal_cell_upper(cell);
        }
        Ok(None)
    }

    /// Bound a source interval by the best already-enrolled target pole.
    fn normal_section_upper(
        &self,
        section: &NormalDistanceSection<'_>,
        interval: [f64; 2],
    ) -> Result<Option<f64>> {
        let mut upper = f64::INFINITY;
        for pole in self.poles.into_iter().flatten() {
            if let Some((_, bound)) =
                section.pole_distance_bounds(&self.metric.geodesic, interval, pole)?
            {
                upper = upper.min(bound);
            }
        }
        Ok(upper.is_finite().then_some(upper))
    }
}

impl NormalPatchObjective for NormalTarget<'_, '_, '_> {
    fn source_patch_upper(
        &mut self,
        source: &NormalSource<'_, '_, '_>,
        patch: &NormalSourcePatch,
    ) -> Result<Option<f64>> {
        match *patch {
            NormalSourcePatch::Area(cell) => self.normal_cell_upper(cell),
            NormalSourcePatch::Section {
                section,
                interval: [low, high],
            } => {
                let section = source.section(section);
                let middle = f64::midpoint(low, high);
                let sample = section.physical_patch_sample(source.metric, [low, high])?;
                let center = source.complex.site_ray(sample.center)?;
                let mut angle = (section.angular_extent().next_up()
                    * (middle - low).max(high - middle).next_up())
                .next_up();
                let axis_ratio = 1.0 - source.metric.geodesic.f;
                let minimum_radius = source.metric.geodesic.a * axis_ratio * axis_ratio;
                let allowance = sample.sample_error;
                if !(allowance.is_finite() && minimum_radius > 0.0) {
                    return Ok(None);
                }
                angle = (angle + (allowance / minimum_radius).next_up()).next_up();
                if let Some(upper) = self.normal_cap_upper(center, angle)? {
                    return Ok(Some(upper));
                }
                self.normal_section_upper(section, [low, high])
            },
            NormalSourcePatch::Point(_) => Ok(None),
        }
    }
}

/// Minimize the farthest selected-source distance on the measuring surface.
pub(in crate::geometry::distance) fn bounding_circle(
    metric: &GeodesicMetric,
    shape: &Shape,
    tolerance: Option<f64>,
) -> Result<Option<(Point, f64, f64)>> {
    use crate::geometry::clearance::AUTOMATIC_CIRCLE_RELATIVE_ERROR;
    use crate::geometry::clearance::world::WorldSurface;
    use crate::geometry::distance::physical_circle::{
        CircleCenterSurface, FarthestSupport, compare_work_radii, initial_search_axis,
        original_point_line_seed, search_tolerance,
    };

    let selected_metric = metric;
    let working = metric.scaled_surface(1.0);
    let medium = std::cell::OnceCell::new();
    let maximum = std::cell::OnceCell::new();
    let metric = &working;
    let complex = SelectedSphericalComplex::build(shape, metric.frame)?;
    let support = complex.support_view();
    let layout = support.layout();
    if matches!(layout.areal, ArealLayout::Empty)
        && layout.lines.is_empty()
        && layout.points.is_empty()
    {
        return Ok(None);
    }
    if matches!(layout.areal, ArealLayout::Full) {
        let center = metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(0.0, 0.0))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let radius = super::full_to_point(metric)?.next_up();
        return Ok(Some((center, radius, metric.geodesic.a)));
    }
    let coincidence = super::super::physical_circle::coincident_original_sites(
        metric,
        TopologyDomain::Spherical(metric.frame),
        shape,
    )?;
    if let super::super::physical_circle::OriginalSiteCoincidence::Coincident(point) = coincidence {
        let center = if shape.axes().has_z() || shape.axes().has_m() {
            let node = *layout
                .points
                .first()
                .expect("a coincident point set has a selected source site");
            let resolved = selected_metric.with_original_source_context(
                TopologyDomain::Spherical(selected_metric.frame),
                |context| {
                    let mut sites = complex.resolve_sites(&[node], shape.axes(), context)?;
                    Ok::<_, crate::error::Error>(
                        sites.pop().expect("one requested node produces one site"),
                    )
                },
            )?;
            resolved.with_xy_raw(point.x, point.y)
        } else {
            point.to_xy()
        };
        return Ok(Some((center, 0.0, metric.geodesic.a)));
    }
    let isolated_site = matches!(layout.areal, ArealLayout::Empty)
        && layout.lines.is_empty()
        && matches!(
            coincidence,
            super::super::physical_circle::OriginalSiteCoincidence::Ineligible
        )
        && layout.points.len() == 1;
    let mut nonconstant_original = false;
    if isolated_site {
        for original in support.collapsed_sources() {
            let source = original.binding().root().index();
            let (_, path) = support
                .sources()
                .original_edge_path(source)
                .expect("original edge");
            if crate::geographic::NormalArc::from_admitted(metric.frame, &path.edge_points(source))?
                .is_some()
            {
                nonconstant_original = true;
                break;
            }
        }
    }
    if isolated_site
        && !nonconstant_original
        && let [node] = layout.points.as_slice()
    {
        let point = selected_metric.with_original_source_context(
            TopologyDomain::Spherical(selected_metric.frame),
            |context| {
                let mut sites = complex.resolve_sites(&[*node], shape.axes(), context)?;
                Ok::<_, crate::error::Error>(
                    sites.pop().expect("one requested node produces one site"),
                )
            },
        )?;
        return Ok(Some((point, 0.0, metric.geodesic.a)));
    }
    let has_area = !matches!(layout.areal, ArealLayout::Empty);
    let search = SelectedNormalSearch::new(support, metric)?;
    let SelectedNormalSourceParts {
        sections: owner,
        query,
        points,
    } = search.into_source_parts()?;
    let sections = owner.sections().collect::<Result<Vec<_>>>()?;
    let seed = if let Some(&(point, _)) = points.first() {
        Some(point.to_xy())
    } else if let Some(section) = sections.first() {
        Some(section.source_point(0.0)?.to_xy())
    } else {
        None
    };
    let mut area = has_area.then_some(query);
    let mut source = NormalSource::from_sections(&complex, metric, sections, points, &mut area);
    let mut work = ExpansionBudget::new("minimum_bounding_circle", "tolerance");
    let native = shape
        .bounds()
        .map(super::native_area::NativeAreaBounds::from_bounds);
    let large_axis = crate::geometry::scale_by_power_of_two(1.0, 500);
    let axes = if initial_search_axis(&working, native)?.to_bits() == 1.0_f64.to_bits() {
        [1.0, large_axis, f64::MAX]
    } else {
        [large_axis, 1.0, f64::MAX]
    };
    let mut retained = None;
    for axis in axes {
        let metric = if axis.to_bits() == 1.0_f64.to_bits() {
            &working
        } else if axis.to_bits() == large_axis.to_bits() {
            medium.get_or_init(|| selected_metric.scaled_surface(large_axis))
        } else {
            maximum.get_or_init(|| selected_metric.scaled_surface(f64::MAX))
        };
        source.metric = metric;
        let (seed, lower, seed_floor) = original_point_line_seed(metric, shape)?
            .map_or((seed, 0.0, 0.0), |seed| {
                (Some(seed.center), seed.lower, seed.accuracy_floor(metric))
            });
        let initial = if let Some(seed) = seed {
            seed
        } else {
            metric
                .frame
                .point_from_geodesic(Point::new_raw_xy(0.0, 0.0))
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?
        };
        let mut objective = FarthestSupport {
            source: &mut source,
            target: CirclePointTarget {
                metric,
                point: initial,
            },
        };
        let floor = if metric.spherical_radius().is_some() {
            seed_floor
        } else {
            metric.geodesic_numerical_policy().backend_floor()
        };
        let work_tolerance =
            search_tolerance(tolerance, selected_metric.geodesic.a, metric.geodesic.a);
        let accuracy = ClearanceAccuracy::circle(work_tolerance, floor);
        let result = search_clearance(
            &mut CircleCenterSurface {
                world: WorldSurface {
                    metric,
                    region: None,
                    seed,
                },
                native,
                domain: TopologyDomain::Spherical(metric.frame),
            },
            &mut objective,
            accuracy,
            ClearanceBounds {
                lower,
                upper: metric.normal_displacement_upper(PI_UPPER),
            },
            ClearanceGoal::Minimum,
            &mut work,
        )?;
        let Some(attained) = result.attained else {
            if retained.is_some() {
                break;
            }
            return Err(GeometryErrorKind::message(
                "circle search found no surface center",
            ));
        };
        let radius = attained.sample.bounds.upper;
        if !radius.is_finite() || radius == 0.0 {
            continue;
        }
        let replace = if let Some((_, previous, previous_axis)) = retained {
            compare_work_radii(radius, metric.geodesic.a, previous, previous_axis)?.is_lt()
        } else {
            true
        };
        if replace {
            retained = Some((attained.source.point, radius, metric.geodesic.a));
        }
        let lower = result.bounds.lower.min(attained.sample.bounds.lower);
        let requested = work_tolerance
            .unwrap_or(AUTOMATIC_CIRCLE_RELATIVE_ERROR * radius)
            .max(floor);
        if radius.is_normal() && (radius - lower).max(0.0) <= requested {
            break;
        }
    }
    if retained.is_none() {
        return Err(GeometryErrorKind::message(
            "minimum_bounding_circle could not resolve the selected support radius",
        ));
    }
    Ok(retained)
}

/// Continuous symmetric Hausdorff over the selected normal-sphere source model.
pub(in crate::geometry) fn hausdorff(
    metric: &GeodesicMetric,
    frame: GeographicFrame,
    left: &Shape,
    right: &Shape,
    max_error: Option<f64>,
) -> Result<f64> {
    let identical = same_source_records(left, right);
    let left = SelectedSphericalComplex::build(left, frame)?;
    let left_layout = left.selected_layout();
    if matches!(left_layout.areal, ArealLayout::Empty)
        && left_layout.lines.is_empty()
        && left_layout.points.is_empty()
    {
        return Ok(f64::INFINITY);
    }
    if identical {
        return Ok(0.0);
    }
    let right = SelectedSphericalComplex::build(right, frame)?;
    let right_layout = right.selected_layout();
    let empty = |layout: &SelectedLayout| {
        matches!(layout.areal, ArealLayout::Empty)
            && layout.lines.is_empty()
            && layout.points.is_empty()
    };
    if empty(&left_layout) || empty(&right_layout) {
        return Ok(f64::INFINITY);
    }
    // The symmetric result is order-independent. Measuring an areal source
    // first supplies a useful incumbent before testing a boundary against it.
    let (left, left_layout, right, right_layout) =
        if matches!(left_layout.areal, ArealLayout::Empty)
            && !matches!(right_layout.areal, ArealLayout::Empty)
        {
            (right, right_layout, left, left_layout)
        } else {
            (left, left_layout, right, right_layout)
        };
    let mut left_search = SelectedNormalSearch::new(left.support_view(), metric)?;
    let mut right_search = SelectedNormalSearch::new(right.support_view(), metric)?;
    let mut left_area = area_query(left_search.support())?;
    let mut right_area = area_query(right_search.support())?;
    let left_sites = left_search.point_sites()?;
    let right_sites = right_search.point_sites()?;
    let poles = |points: &[(Point, bool)]| {
        let (mut north, mut south) = (None, None);
        for &(point, original) in points {
            if !original {
                continue;
            }
            match Latitude::from_admitted(frame, point.y).chart_pole(frame) {
                Some(ChartPole::North) => north = Some(point),
                Some(ChartPole::South) => south = Some(point),
                None => {},
            }
        }
        [north, south]
    };
    let left_poles = poles(&left_sites);
    let right_poles = poles(&right_sites);
    let accuracy = ClearanceAccuracy::new(
        max_error,
        if metric.spherical_radius().is_some() {
            // Each point query and source cover owns its local numerical and
            // publication allowance; a whole-sphere floor would hide tiny support.
            0.0
        } else {
            metric
                .geodesic_numerical_policy()
                .evaluation_allowance(64.0)
        },
    );
    let mut work = ExpansionBudget::new("hausdorff_distance", "max_error");
    let left_full = matches!(left_layout.areal, ArealLayout::Full);
    let right_full = matches!(right_layout.areal, ArealLayout::Full);
    let forward_direct = if left_full
        && matches!(right_layout.areal, ArealLayout::Empty)
        && right_layout.lines.is_empty()
        && right_sites.iter().all(|(_, original)| *original)
    {
        let points = right_sites
            .iter()
            .map(|&(point, _)| point)
            .collect::<Vec<_>>();
        full_to_points(metric, &points)?
    } else {
        None
    };
    let reverse_direct = if right_full
        && matches!(left_layout.areal, ArealLayout::Empty)
        && left_layout.lines.is_empty()
        && left_sites.iter().all(|(_, original)| *original)
    {
        let points = left_sites
            .iter()
            .map(|&(point, _)| point)
            .collect::<Vec<_>>();
        full_to_points(metric, &points)?
    } else {
        None
    };
    let mut left_upper = selected_coverage_upper(&mut right_search, &right, metric)?;
    let mut right_upper = selected_coverage_upper(&mut left_search, &left, metric)?;
    if metric.spherical_radius().is_some() {
        if matches!(right_layout.areal, ArealLayout::Empty)
            && right_layout.lines.is_empty()
            && let [(point, true)] = right_sites.as_slice()
        {
            left_upper = left_upper.min(antipodal_upper(&mut left_search, *point, metric)?);
        }
        if matches!(left_layout.areal, ArealLayout::Empty)
            && left_layout.lines.is_empty()
            && let [(point, true)] = left_sites.as_slice()
        {
            right_upper = right_upper.min(antipodal_upper(&mut right_search, *point, metric)?);
        }
    }
    let (forward, forward_lower) = if right_full {
        (0.0, 0.0)
    } else if let Some(value) = forward_direct {
        // The direct estimate has no retained lower bound.
        (value, 0.0)
    } else {
        let mut source = NormalSource::new(
            &left,
            metric,
            &left_search,
            &right_search,
            left_sites,
            &mut left_area,
        )?;
        let result = search_clearance(
            &mut source,
            &mut NormalTarget {
                search: &mut right_search,
                area: &mut right_area,
                poles: right_poles,
                metric,
            },
            accuracy,
            ClearanceBounds {
                lower: 0.0,
                upper: left_upper,
            },
            ClearanceGoal::Maximum,
            &mut work,
        )?;
        let estimate = result.estimate().ok_or_else(|| {
            GeometryErrorKind::message(
                "hausdorff_distance could not resolve a selected source sample",
            )
        })?;
        (estimate, result.bounds.lower)
    };
    let reverse = if left_full {
        0.0
    } else if let Some(value) = reverse_direct {
        value
    } else {
        let mut source = NormalSource::new(
            &right,
            metric,
            &right_search,
            &left_search,
            right_sites,
            &mut right_area,
        )?;
        let result = search_clearance(
            &mut source,
            &mut NormalTarget {
                search: &mut left_search,
                area: &mut left_area,
                poles: left_poles,
                metric,
            },
            accuracy,
            ClearanceBounds {
                lower: 0.0,
                upper: right_upper,
            },
            ClearanceGoal::MaximumWithIncumbent(forward_lower),
            &mut work,
        )?;
        match result.estimate() {
            Some(value) => value,
            None if result.bounds.upper <= forward_lower + accuracy.target(forward) => 0.0,
            None => {
                return Err(GeometryErrorKind::message(
                    "hausdorff_distance could not resolve a selected source sample",
                ));
            },
        }
    };
    Ok(forward.max(reverse))
}

fn area_query<'a>(support: &SelectedSphericalSupport<'a>) -> Result<Option<SelectedQuery<'a>>> {
    match &support.layout().areal {
        ArealLayout::Empty => Ok(None),
        ArealLayout::Full | ArealLayout::Boundaries(_) => support.selected_area_query().map(Some),
    }
}

/// A spherical singleton supplies a whole-source upper bound through its
/// antipode. Keep the minimum's lower bracket before subtraction; the reported
/// value still comes from original source probes, avoiding cancellation of a
/// small Hausdorff value against the surface diameter.
fn antipodal_upper(
    source: &mut SelectedNormalSearch<'_>,
    target: Point,
    metric: &GeodesicMetric,
) -> Result<f64> {
    let diameter = Interval::exact(PI_UPPER).mul(Interval::exact(metric.geodesic.a));
    if !diameter.upper().is_finite() {
        return Ok(f64::INFINITY);
    }
    let (longitude, latitude) = metric
        .frame
        .to_geodesic_xy(target.x, target.y)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    let antipode = metric
        .frame
        .point_from_geodesic(Point::new_raw_xy(longitude + 180.0, -latitude))
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    let allowance = metric.geodesic_numerical_policy().evaluation_allowance(8.0);
    let bounds = source.search_bounds(antipode, allowance)?;
    Ok(diameter.sub(Interval::exact(bounds.lower)).upper().max(0.0))
}
