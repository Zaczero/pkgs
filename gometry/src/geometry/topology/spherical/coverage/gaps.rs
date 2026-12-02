//! Whole uncovered open-face components and selected-surface clearance.
//!
//! Face adjacency crosses transparent cube seams, never a point-only contact.
//! One labelled sweep lends every component from the existing cells. A single
//! occupied-union nearest index is reused; no emitted gap is reconstructed.

use gometry_spherical_sys::{Ray, SelectedQuery};

use super::SphericalCoverage;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::clearance::normal_cell::NormalCell;
use crate::geometry::clearance::{
    ClearanceAccuracy, ClearanceBounds, ClearanceGoal, ClearanceObjective, ClearanceProbe,
    ClearanceSample, ClearanceSource, ClearanceWitness, search_clearance,
};
use crate::geometry::{
    ExpansionBudget, GeodesicMetric as _, GeometryErrorKind, Point, SelectedNormalSearch,
    SelectedSphericalSupport, coverage,
};

impl SphericalCoverage {
    /// Add only complete components, using neighbors from the covered assignment.
    pub(super) fn fill_gaps(
        &self,
        owners: &mut [Option<usize>],
        width: f64,
        metric: &GeodesicMetric,
        lengths: &[f64],
    ) -> Result<()> {
        let dual = self.cells.world.face_dual();
        let coverage::GapComponents {
            labels,
            faces: components,
        } = coverage::uncovered_components(&self.rows, &dual);
        let views = self.partition_supports(&labels, components.len())?;
        let mut target = GapTarget(SelectedNormalSearch::new(self.union_support(), metric)?);
        let mut accepted = Vec::new();
        let mut border = vec![0.0; self.row_axes.len()];
        let mut touched = Vec::new();
        #[expect(
            clippy::indexing_slicing,
            reason = "the settled dual's span IDs index this same drawing's length column"
        )]
        let length = |span: usize| lengths[span];
        for (faces, view) in components.into_iter().zip(views) {
            // Compute all recipients before adding any gap. Losing original
            // rows are absent here even if their old boundary touched the gap.
            for &face in &faces {
                for arc in dual.arcs_from(face) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the dual issues neighbors of this admitted owner's face column"
                    )]
                    let neighbor = owners[arc.to as usize];
                    if let Some(row) = neighbor {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "assigned owners name original rows in the allocated score census"
                        )]
                        let score = &mut border[row];
                        if *score == 0.0 {
                            touched.push(row);
                        }
                        *score += length(arc.span);
                    }
                }
            }
            let recipient = touched
                .iter()
                .filter_map(|&row| {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "only recorded score slots enter the candidate set"
                    )]
                    let score = border[row];
                    (score > 0.0).then_some((row, score))
                })
                .max_by(|(a, a_score), (b, b_score)| {
                    a_score.total_cmp(b_score).then_with(|| b.cmp(a))
                })
                .map(|(row, _)| row);
            let fill = if recipient.is_some() {
                let mut source = GapSource::new(view, metric)?;
                component_is_small(&mut source, &mut target, width)?
            } else {
                false
            };
            for &row in &touched {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "recorded candidates name slots in the same border score census"
                )]
                let score = &mut border[row];
                *score = 0.0;
            }
            touched.clear();
            if fill {
                accepted.push((faces, recipient.expect("an eligible gap has a neighbor")));
            }
        }
        for (faces, recipient) in accepted {
            for face in faces {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "each accepted gap holds components of the same admitted face column"
                )]
                let owner = &mut owners[face];
                *owner = Some(recipient);
            }
        }
        Ok(())
    }
}

struct GapTarget<'a>(SelectedNormalSearch<'a>);

impl ClearanceObjective for GapTarget<'_> {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        error: Option<f64>,
        _work: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        let bounds = if let Some(error) = error {
            self.0.search_bounds(point, error)?
        } else {
            let (estimate, _) = self.0.search(point, None)?;
            crate::geometry::NearestDistanceBounds::unknown(estimate.unwrap_or(f64::INFINITY))
        };
        Ok(bounds.into())
    }
}

struct GapSource<'a> {
    view: SelectedSphericalSupport<'a>,
    query: SelectedQuery<'a>,
    metric: &'a GeodesicMetric,
    /// Complete-component cover; never a nearest-witness estimate.
    upper: f64,
}

impl<'a> GapSource<'a> {
    fn new(view: SelectedSphericalSupport<'a>, metric: &'a GeodesicMetric) -> Result<Self> {
        let mut query = view.selected_area_query()?;
        let upper = enclosing_band_upper(&view, &mut query, metric)?;
        Ok(Self {
            view,
            query,
            metric,
            upper,
        })
    }
}

impl ClearanceSource<GapTarget<'_>> for GapSource<'_> {
    type Patch = NormalCell;
    type Witness = ();

    fn initial_patches(&self) -> Result<Vec<NormalCell>> {
        Ok(NormalCell::roots().to_vec())
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
        &mut self,
        mut visit: Visitor,
    ) -> Result<()> {
        for span in self.view.spans() {
            for node in span.nodes() {
                let ([x, y], _) = self.view.node(node);
                visit(ClearanceWitness {
                    point: Point::new_raw_xy(x, y),
                    locator: (),
                })?;
            }
        }
        Ok(())
    }

    fn probe(&mut self, cell: &NormalCell) -> Result<Option<ClearanceProbe<()>>> {
        if !cell.may_intersect(&mut self.query)? {
            return Ok(None);
        }
        let [x, y, z] = cell.center();
        let center = self
            .view
            .frame()
            .point_from_geodesic(Point::new_raw_xy(
                y.atan2(x).to_degrees(),
                z.atan2(x.hypot(y)).to_degrees(),
            ))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let ray = Ray {
            coordinates: self.view.site_ray(center)?,
        };
        // SAFETY: this same-owner codec admits the finite near-unit probe.
        let selected =
            unsafe { self.query.covers_point(ray) }.map_err(GeometryErrorKind::native_message)?;
        Ok(Some(ClearanceProbe {
            center,
            selected: selected.then_some(()),
            witness_error: 0.0,
            radius: self.metric.normal_displacement_upper(cell.angular_radius())
                + self
                    .metric
                    .geodesic_numerical_policy()
                    .evaluation_allowance(8.0),
        }))
    }

    fn split(&self, cell: &NormalCell) -> Result<Option<[NormalCell; 2]>> {
        Ok(cell.split())
    }
}

fn component_is_small(
    source: &mut GapSource<'_>,
    target: &mut GapTarget<'_>,
    width: f64,
) -> Result<bool> {
    let limit = width * 0.5;
    if source.upper <= limit {
        return Ok(true);
    }
    let floor = source
        .metric
        .geodesic_numerical_policy()
        .evaluation_allowance(32.0);
    let error = floor.max(limit * f64::EPSILON.sqrt());
    let upper = source.upper;
    let result = search_clearance(
        source,
        target,
        ClearanceAccuracy::new(Some(error), floor),
        ClearanceBounds { lower: 0.0, upper },
        ClearanceGoal::Above(limit),
        &mut ExpansionBudget::new("coverage_clean", "gap_width"),
    )?;
    if result.bounds.upper <= limit {
        return Ok(true);
    }
    if result.bounds.lower > limit {
        return Ok(false);
    }
    // A straddling interval leaves the component untouched. Numerical
    // indistinguishability is not a new geometric threshold or an equality.
    Ok(false)
}

/// Enclose the complete component in a normal-space latitude band.
///
/// Once both poles are outside, extrema occur on its complete native boundary.
/// Any source point can leave this band in at most half its angular width;
/// that path must meet this gap's boundary, hence the complete occupied target.
/// This closes long thin/flat components without tiling their aspect ratio.
/// Oblate surfaces use only their principal-radius bound, not an antipodal law.
fn enclosing_band_upper(
    view: &SelectedSphericalSupport<'_>,
    query: &mut SelectedQuery<'_>,
    metric: &GeodesicMetric,
) -> Result<f64> {
    let mut edges = Vec::new();
    let mut longest = 0.0;
    let mut reference = [0.0, 0.0, 1.0];
    for span in view.spans() {
        let [a, b] = span.nodes().map(|node| normalized(view.node(node).1));
        let cross = cross(a, b);
        let sine = norm(cross);
        let angle = sine.atan2(dot(a, b));
        if angle > longest && sine > f64::EPSILON.sqrt() {
            longest = angle;
            reference = cross.map(|value| value / sine);
        }
        edges.push((a, b, sine, angle));
    }
    if edges.is_empty() {
        return Ok(metric.normal_displacement_upper(std::f64::consts::PI));
    }
    let mut mean = [0.0; 3];
    for &(a, b, sine, angle) in &edges {
        if sine <= f64::EPSILON.sqrt() {
            continue;
        }
        let normal = cross(a, b).map(|value| value / sine);
        let alignment = dot(normal, reference);
        if alignment.abs() > 0.75 {
            for (sum, component) in mean.iter_mut().zip(normal) {
                *sum += component * angle.copysign(alignment);
            }
        }
    }
    let normal = if norm(mean) > 0.0 {
        normalized(mean)
    } else {
        reference
    };
    let mut best = f64::INFINITY;
    for (normal, meridian) in [(normal, false), ([0.0, 0.0, 1.0], true)] {
        let mut low: f64 = 1.0;
        let mut high: f64 = -1.0;
        for &(a, b, sine, angle) in &edges {
            let first = dot(normal, a);
            let last = dot(normal, b);
            if sine <= f64::EPSILON.sqrt() {
                low = low.min(first.min(last) - angle - 64.0 * f64::EPSILON);
                high = high.max(first.max(last) + angle + 64.0 * f64::EPSILON);
                continue;
            }
            let tangent = cross(cross(a, b).map(|value| value / sine), a);
            let second = dot(normal, tangent);
            let phase = second.atan2(first);
            let amplitude = first.hypot(second);
            let allowance = 512.0 * f64::EPSILON / sine;
            let mut minimum = first.min(last);
            let mut maximum = first.max(last);
            for candidate in [
                phase,
                phase + std::f64::consts::PI,
                phase - std::f64::consts::PI,
            ] {
                if (0.0..=angle).contains(&candidate) {
                    let value = first * candidate.cos() + second * candidate.sin();
                    if value >= 0.0 {
                        maximum = maximum.max(amplitude);
                    } else {
                        minimum = minimum.min(-amplitude);
                    }
                }
            }
            low = low.min(minimum - allowance);
            high = high.max(maximum + allowance);
        }
        let mut includes_pole = false;
        for (sign, endpoint) in [(1.0, &mut high), (-1.0, &mut low)] {
            let ray = Ray {
                coordinates: normal.map(|value| value * sign),
            };
            // SAFETY: normalization above supplies a finite unit direction.
            if unsafe { query.covers_point(ray) }.map_err(GeometryErrorKind::native_message)? {
                *endpoint = sign;
                includes_pole = true;
            }
        }
        let width = high.clamp(-1.0, 1.0).asin() - low.clamp(-1.0, 1.0).asin();
        let angle = if includes_pole { width } else { width * 0.5 };
        let upper = if meridian {
            // Rotational symmetry makes the complete north/south meridian span
            // independent of longitude on every admitted oblate surface. This is
            // a path upper bound, not a spherical antipodal distance identity.
            let points = [low, high].map(|value| {
                metric
                    .frame
                    .point_from_geodesic(Point::new_raw_xy(
                        0.0,
                        value.clamp(-1.0, 1.0).asin().to_degrees(),
                    ))
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))
            });
            let [low, high] = points;
            let length = metric.segment_length(low?, high?);
            if length.is_finite() {
                if includes_pole { length } else { length * 0.5 }
            } else {
                metric.normal_displacement_upper(angle.next_up())
            }
        } else {
            metric.normal_displacement_upper(angle.next_up())
        };
        best = best.min(upper);
    }
    Ok(best + metric.geodesic_numerical_policy().evaluation_allowance(8.0))
}

fn dot(a: [f64; 3], b: [f64; 3]) -> f64 {
    a.into_iter().zip(b).map(|(a, b)| a * b).sum()
}
fn norm(a: [f64; 3]) -> f64 {
    dot(a, a).sqrt()
}
fn normalized(a: [f64; 3]) -> [f64; 3] {
    let length = norm(a);
    a.map(|value| value / length)
}
fn cross([a, b, c]: [f64; 3], [d, e, f]: [f64; 3]) -> [f64; 3] {
    [b * f - c * e, c * d - a * f, a * e - b * d]
}
