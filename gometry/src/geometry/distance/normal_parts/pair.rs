//! Continuous distance between two already-selected normal-sphere supports.
//!
//! Each search retains its own canonical membership query and original source
//! scope. Closed contact precedes either the spherical endpoint sweep or the
//! shared minimum-clearance frontier over original oblate boundary sections.

use rstar::PointDistance as _;

use super::{DwithinOutcome, NormalTargetWitness, Point, Result, SelectedNormalSearch};
use crate::geometry::clearance::{
    ClearanceAccuracy, ClearanceBounds, ClearanceGoal, ClearanceObjective, ClearanceProbe,
    ClearanceSample, ClearanceSource, ClearanceWitness, search_clearance,
};
use crate::geometry::graph::ArealLayout;
use crate::geometry::sources::SourcePathKind;
#[cfg(test)]
use crate::geometry::topology::SelectedSphericalComplex;
use crate::geometry::{
    ExactRational, GeodesicMetric as _, NearestDistanceBounds, SelectedSphericalSupport,
};

mod local_contact;

/// Genuine original probe sites, before their directions are encoded.
///
/// A node may represent several distinct physical inputs. `new` covers complete
/// point support; `boundary_controls` supplies endpoint probes for the disjoint
/// spherical minor-arc minimum theorem.
struct OriginalPointSet {
    sites: Vec<(Point, u32)>,
}

impl OriginalPointSet {
    fn new(search: &mut SelectedNormalSearch<'_>) -> Result<Option<Self>> {
        let layout = search.support.layout();
        if !matches!(layout.areal, ArealLayout::Empty) || !layout.lines.is_empty() {
            return Ok(None);
        }
        search.prepare()?;
        search.resolve_points(search.metric.frame)?;
        let prepared = search
            .prepared
            .get()
            .expect("selected candidates are prepared");
        if prepared.candidates.size() != 0 || !prepared.missing_spans.is_empty() {
            return Ok(None);
        }
        let points = prepared
            .points
            .as_ref()
            .expect("selected points are resolved");
        if points.iter().any(|point| !point.original) {
            return Ok(None);
        }
        Ok(Some(Self {
            sites: points
                .iter()
                .map(|point| (point.point, point.node))
                .collect(),
        }))
    }

    /// Retain genuine endpoint controls, declining numerical or native endpoints.
    fn boundary_controls(search: &mut SelectedNormalSearch<'_>) -> Result<Option<Self>> {
        if !matches!(search.support.layout().areal, ArealLayout::Empty) {
            return Ok(None);
        }
        search.prepare()?;
        search.resolve_points(search.metric.frame)?;
        let prepared = search
            .prepared
            .get()
            .expect("selected candidates are prepared");
        if !prepared.missing_spans.is_empty() {
            return Ok(None);
        }
        let points = prepared
            .points
            .as_ref()
            .expect("selected points are resolved");
        if points.iter().any(|point| !point.original) {
            return Ok(None);
        }
        let mut sites = Vec::with_capacity(
            prepared
                .candidates
                .size()
                .wrapping_mul(2)
                .wrapping_add(points.size()),
        );
        for candidate in &prepared.candidates {
            let section = crate::crs::NormalDistanceSection::new(
                &candidate.curve,
                candidate.endpoints,
                candidate.eligibility,
                &prepared.unit_geodesic,
            )?;
            for origin in [
                crate::geometry::PointEdgeSampleOrigin::Start,
                crate::geometry::PointEdgeSampleOrigin::End,
            ] {
                let Some((node, point)) = section.original_control(origin) else {
                    return Ok(None);
                };
                sites.push((point, node));
            }
        }
        sites.extend(points.iter().map(|point| (point.point, point.node)));
        Ok(Some(Self { sites }))
    }

    /// Sweep actual input sites, without accepting encoded-node contact.
    fn distance(&self, target: &mut SelectedNormalSearch<'_>) -> Result<f64> {
        self.sites
            .iter()
            .try_fold(f64::INFINITY, |best, &(point, _)| {
                Ok(best.min(target.search(point, None)?.0.unwrap_or(f64::INFINITY)))
            })
    }

    /// Retain each point query's contact proof at an exact-zero threshold.
    fn dwithin(&self, target: &mut SelectedNormalSearch<'_>, limit: f64) -> Result<DwithinOutcome> {
        if self.sites.is_empty() || selected_support_is_empty(target) {
            return Ok(DwithinOutcome::Outside);
        }
        if limit.is_infinite() && limit.is_sign_positive() {
            return Ok(DwithinOutcome::Within);
        }
        let mut outcome = DwithinOutcome::Outside;
        for &(point, _) in &self.sites {
            outcome = outcome.combine(target.search(point, Some(limit))?.1);
            if outcome == DwithinOutcome::Within {
                break;
            }
        }
        Ok(outcome)
    }

    /// Resolve the actual closest original records, retaining sub-display ties.
    fn nearest<'source>(
        &self,
        support: &SelectedSphericalSupport<'_>,
        target: &mut SelectedNormalSearch<'source>,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_>,
    ) -> Result<Option<(Point, Point, f64)>> {
        if self.sites.is_empty() || selected_support_is_empty(target) {
            return Ok(None);
        }
        let mut best: Option<(
            Point,
            u32,
            NormalTargetWitness<'source>,
            f64,
            Option<crate::geometry::ExactDyadic>,
        )> = None;
        for &(point, node) in &self.sites {
            let sample = target.search_witness(point, None)?;
            let witness = sample.witness.ok_or_else(|| {
                crate::geometry::GeometryErrorKind::unrepresentable_output("nearest_points")
            })?;
            let wide = witness.spherical_distance(target.metric, point)?;
            let replace = best.as_ref().is_none_or(|(_, _, _, estimate, previous)| {
                match sample.bounds.estimate.total_cmp(estimate) {
                    std::cmp::Ordering::Less => true,
                    std::cmp::Ordering::Equal => match (&wide, previous) {
                        (Some(wide), Some(previous)) => wide.cmp(previous).is_lt(),
                        _ => false,
                    },
                    std::cmp::Ordering::Greater => false,
                }
            });
            if replace {
                best = Some((point, node, witness, sample.bounds.estimate, wide));
            }
        }
        let (point, node, witness, estimate, _) =
            best.expect("a nonempty point set supplies a witness");
        let first = support.resolve_original_site(node, point, axes, context)?;
        let second = target.resolve_target_witness(witness, first, axes, context)?;
        Ok(Some((first, second, estimate)))
    }
}

/// Complete original line and point union, independent of projected split nodes.
///
/// This operation-local view is admitted only when every nonconstant original
/// edge has a selected candidate. Candidate envelopes still index the complete
/// original arcs; their selected restrictions do not qualify their endpoints.
struct OriginalLinearUnion {
    controls: Vec<Point>,
    points: Vec<Point>,
}

impl OriginalLinearUnion {
    fn new(search: &mut SelectedNormalSearch<'_>) -> Result<Option<Self>> {
        if !matches!(search.support.layout().areal, ArealLayout::Empty)
            || !search.support.sources().polygons.is_empty()
        {
            return Ok(None);
        }
        let Some(original_points) = search.support.original_sites() else {
            return Ok(None);
        };
        search.prepare()?;
        search.resolve_points(search.metric.frame)?;
        let prepared = search
            .prepared
            .get()
            .expect("selected candidates are prepared");
        if !prepared.missing_spans.is_empty() {
            return Ok(None);
        }
        let mut roots = crate::collections::try_hash_set_with_capacity(prepared.candidates.size())?;
        roots.extend(prepared.candidates.iter().map(|candidate| candidate.source));
        let mut controls = original_points
            .into_iter()
            .map(|(_, point)| point)
            .collect::<Vec<_>>();
        let mut points = Vec::new();
        for path in &search.support.sources().paths {
            if !matches!(path.kind, SourcePathKind::Line { .. }) {
                return Ok(None);
            }
            for source in path.edges.clone() {
                let endpoints = path.edge_points(source);
                controls.extend(endpoints);
                if !roots.contains(&source) {
                    if crate::geographic::NormalArc::from_admitted(search.metric.frame, &endpoints)?
                        .is_some()
                    {
                        return Ok(None);
                    }
                    points.push(endpoints[0]);
                }
            }
        }
        Ok(Some(Self { controls, points }))
    }

    /// Sweep genuine controls against complete original arcs. The spherical
    /// minor-arc minimum theorem applies only after disjointness is established.
    #[expect(
        clippy::float_cmp,
        reason = "exact scalar ties use the retained wide distance"
    )]
    fn minimum(
        &self,
        other: &Self,
        target: &SelectedNormalSearch<'_>,
        witness: bool,
    ) -> Result<Option<OriginalUnionMinimum>> {
        let frame = target.metric.frame;
        let radius = target
            .metric
            .spherical_radius()
            .expect("spherical measuring surface");
        let prepared = target
            .prepared
            .get()
            .expect("selected candidates are prepared");
        let mut best: Option<OriginalUnionMinimum> = None;
        for &probe in &self.controls {
            let ray = target.support.site_ray(probe)?;
            for candidate in prepared.candidates.nearest_neighbor_iter(ray) {
                if best.as_ref().is_some_and(|best| {
                    super::normal_chord_cutoff(
                        target.metric,
                        target.metric.geodesic_numerical_policy(),
                        best.distance,
                    )
                    .is_some_and(|bound| candidate.distance_2(&ray).sqrt() > bound)
                }) {
                    break;
                }
                let source = *candidate.curve.source();
                let distance =
                    crate::crs::spherical_point_arc_distance(frame, radius, probe, source)?;
                if best.as_ref().is_some_and(|best| {
                    distance > best.distance || !witness && distance == best.distance
                }) {
                    continue;
                }
                let mut target_point = None;
                let mut interior = false;
                if witness {
                    if let Some(projection) = candidate
                        .curve
                        .arc()
                        .spherical_projection(frame, source, probe)?
                    {
                        interior = true;
                        target_point = projection
                            .publish_in_interval(frame, source, [
                                ExactRational::zero(),
                                ExactRational::one(),
                            ])?
                            .map(|foot| foot.sample.point);
                    } else {
                        let first = crate::crs::spherical_point_distance_wide(
                            frame, radius, probe, source[0],
                        )?;
                        let last = crate::crs::spherical_point_distance_wide(
                            frame, radius, probe, source[1],
                        )?;
                        target_point = Some(if first.cmp(&last).is_le() {
                            source[0]
                        } else {
                            source[1]
                        });
                    }
                }
                if witness
                    && let Some(previous) = &mut best
                    && distance == previous.distance
                    && (interior || previous.interior)
                {
                    // Published XY cannot rank a projected foot at a rounded tie.
                    previous.ambiguous = true;
                    continue;
                }
                let replace = match (&best, target_point) {
                    (Some(previous), Some(point)) if distance == previous.distance => {
                        if let (Some(first), Some(second)) = (previous.source, previous.target) {
                            let next = crate::crs::spherical_point_distance_wide(
                                frame, radius, probe, point,
                            )?;
                            let current = crate::crs::spherical_point_distance_wide(
                                frame, radius, first, second,
                            )?;
                            next.cmp(&current).is_lt()
                        } else {
                            false
                        }
                    },
                    _ => true,
                };
                if replace {
                    best = Some(OriginalUnionMinimum {
                        source: Some(probe),
                        target: target_point,
                        distance,
                        interior,
                        ambiguous: false,
                    });
                }
            }
            for candidate in prepared
                .points
                .as_ref()
                .expect("original points are resolved")
                .nearest_neighbor_iter(ray)
            {
                if best.as_ref().is_some_and(|best| {
                    super::normal_chord_cutoff(
                        target.metric,
                        target.metric.geodesic_numerical_policy(),
                        best.distance,
                    )
                    .is_some_and(|bound| candidate.distance_2(&ray).sqrt() > bound)
                }) {
                    break;
                }
                if candidate.original {
                    OriginalUnionMinimum::include_point(
                        &mut best,
                        frame,
                        radius,
                        probe,
                        candidate.point,
                        witness,
                    )?;
                }
            }
            for &point in &other.points {
                OriginalUnionMinimum::include_point(
                    &mut best, frame, radius, probe, point, witness,
                )?;
            }
        }
        Ok(best)
    }
}

/// An actual original control and its attained closest point on the other union.
struct OriginalUnionMinimum {
    source: Option<Point>,
    target: Option<Point>,
    distance: f64,
    interior: bool,
    /// A rounded tie involving an interior projection needs the scoped search.
    ambiguous: bool,
}

impl OriginalUnionMinimum {
    #[expect(
        clippy::float_cmp,
        reason = "exact scalar ties use the retained wide distance"
    )]
    fn include_point(
        best: &mut Option<Self>,
        frame: crate::geographic::GeographicFrame,
        radius: crate::crs::SphereRadius,
        probe: Point,
        point: Point,
        witness: bool,
    ) -> Result<()> {
        let wide = crate::crs::spherical_point_distance_wide(frame, radius, probe, point)?;
        let distance = crate::geometry::round_nonnegative_distance(wide.clone())?;
        if witness
            && let Some(previous) = best.as_mut()
            && distance == previous.distance
            && previous.interior
        {
            previous.ambiguous = true;
            return Ok(());
        }
        let replace = match best.as_ref() {
            None => true,
            Some(previous) if distance < previous.distance => true,
            Some(previous) if witness && distance == previous.distance => {
                if let (Some(first), Some(second)) = (previous.source, previous.target) {
                    wide.cmp(&crate::crs::spherical_point_distance_wide(
                        frame, radius, first, second,
                    )?)
                    .is_lt()
                } else {
                    false
                }
            },
            _ => false,
        };
        if replace {
            *best = Some(Self {
                source: Some(probe),
                target: witness.then_some(point),
                distance,
                interior: false,
                ambiguous: false,
            });
        }
        Ok(())
    }
}

#[expect(
    clippy::float_cmp,
    reason = "exact scalar ties use the retained wide distance"
)]
fn original_union_minimum(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
    witness: bool,
) -> Result<Option<OriginalUnionMinimum>> {
    let Some(left_union) = OriginalLinearUnion::new(left)? else {
        return Ok(None);
    };
    let Some(right_union) = OriginalLinearUnion::new(right)? else {
        return Ok(None);
    };
    let forward = left_union.minimum(&right_union, right, witness)?;
    let reverse = right_union
        .minimum(&left_union, left, witness)?
        .map(|minimum| OriginalUnionMinimum {
            source: minimum.target,
            target: minimum.source,
            distance: minimum.distance,
            interior: minimum.interior,
            ambiguous: minimum.ambiguous,
        });
    Ok(match (forward, reverse) {
        (Some(mut a), Some(b)) => {
            if witness && b.distance == a.distance && (a.interior || b.interior) {
                a.ambiguous = true;
                return Ok(Some(a));
            }
            let replace = if witness && b.distance == a.distance {
                match (a.source, a.target, b.source, b.target) {
                    (Some(a0), Some(a1), Some(b0), Some(b1)) => {
                        let radius = left
                            .metric
                            .spherical_radius()
                            .expect("spherical measuring surface");
                        let first = crate::crs::spherical_point_distance_wide(
                            left.metric.frame,
                            radius,
                            a0,
                            a1,
                        )?;
                        let second = crate::crs::spherical_point_distance_wide(
                            left.metric.frame,
                            radius,
                            b0,
                            b1,
                        )?;
                        second.cmp(&first).is_lt()
                    },
                    _ => false,
                }
            } else {
                b.distance < a.distance
            };
            Some(if replace { b } else { a })
        },
        (a, b) => a.or(b),
    })
}

/// Nonareal support whose complete geometry has known original positions.
///
/// Admission checks every selected carrier and genuine point once. The borrowed
/// preparation keeps that source authority through hemisphere and local-cover
/// scans; actual Native positioning never borrows Known recipient metadata.
struct OriginalSupport<'search, 'source> {
    /// Frame of the admitted original geometry.
    frame: crate::geographic::GeographicFrame,
    /// Existing selected candidates; no parallel source catalog is constructed.
    prepared: &'search super::PreparedSelectedNormal<'source>,
    /// Complete support's ranges across the three coordinate hemispheres.
    hemispheres: [[std::cmp::Ordering; 2]; 3],
}

impl<'search, 'source> OriginalSupport<'search, 'source> {
    /// Admit original positioning and bound complete support by hemispheres.
    ///
    /// A closed hemisphere is geodesically convex. Whole original endpoints
    /// conservatively cover selected source restrictions, including those with
    /// projected endpoints; an unrepresentable restriction still declines.
    fn new(search: &'search mut SelectedNormalSearch<'source>) -> Result<Option<Self>> {
        if !matches!(search.support.layout().areal, ArealLayout::Empty) {
            return Ok(None);
        }
        search.prepare()?;
        search.resolve_points(search.metric.frame)?;
        let prepared = search
            .prepared
            .get()
            .expect("selected candidates are prepared");
        if !prepared.missing_spans.is_empty() {
            return Ok(None);
        }
        let mut bounds: Option<[[std::cmp::Ordering; 2]; 3]> = None;
        let mut include = |point| -> Result<()> {
            let sides = search.metric.frame.normal_hemisphere_sides(point)?;
            if let Some(bounds) = &mut bounds {
                for (range, side) in bounds.iter_mut().zip(sides) {
                    range[0] = range[0].min(side);
                    range[1] = range[1].max(side);
                }
            } else {
                bounds = Some(sides.map(|side| [side; 2]));
            }
            Ok(())
        };
        for candidate in &prepared.candidates {
            match crate::crs::NormalDistanceSection::new(
                &candidate.curve,
                candidate.endpoints,
                candidate.eligibility,
                &prepared.unit_geodesic,
            ) {
                Ok(_) => {},
                Err(error)
                    if matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. }
                        )
                    ) =>
                {
                    return Ok(None);
                },
                Err(error) => return Err(error),
            }
            // This selected restriction lies on the original curve even if
            // its projected endpoint inverses are unqualified. The whole
            // source is a conservative cover, not a parameter receipt.
            for point in candidate.curve.source() {
                include(*point)?;
            }
        }
        for point in prepared
            .points
            .as_ref()
            .expect("selected points are resolved")
        {
            if !point.original {
                return Ok(None);
            }
            include(point.point)?;
        }
        Ok(bounds.map(|hemispheres| Self {
            frame: search.metric.frame,
            prepared,
            hemispheres,
        }))
    }

    /// One representative source chord, or a genuine isolated point.
    fn seed(&self) -> [Point; 2] {
        if let Some(candidate) = self.prepared.candidates.iter().next() {
            return *candidate.curve.source();
        }
        let point = self
            .prepared
            .points
            .as_ref()
            .expect("original points are resolved")
            .iter()
            .next()
            .expect("admitted hemisphere bounds contain support")
            .point;
        [point; 2]
    }

    /// Require a predicate on every complete curve and genuine point cover.
    ///
    /// An unsupported cover or rejected predicate declines the whole proof.
    fn all_local_covers(
        &self,
        chart: &crate::geographic::NormalLocalChart,
        mut accept: impl FnMut(crate::geographic::NormalLocalCover) -> Result<bool>,
    ) -> Result<bool> {
        for candidate in &self.prepared.candidates {
            let Some(cover) = chart.cover(candidate.curve.arc(), *candidate.curve.source())? else {
                return Ok(false);
            };
            if !accept(cover)? {
                return Ok(false);
            }
        }
        for point in self
            .prepared
            .points
            .as_ref()
            .expect("original points are resolved")
        {
            let Some(cover) = chart.point_cover(point.point)? else {
                return Ok(false);
            };
            if !accept(cover)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Aggregate complete local covers in one scan of the existing nominations.
    fn local_bounds(
        &self,
        chart: &crate::geographic::NormalLocalChart,
        directions: &[[ExactRational; 2]; 4],
    ) -> Result<Option<[[ExactRational; 2]; 4]>> {
        let mut bounds: Option<[[ExactRational; 2]; 4]> = None;
        let complete = self.all_local_covers(chart, |cover| {
            let ranges = cover.ranges(directions)?;
            if let Some(bounds) = &mut bounds {
                for (bound, range) in bounds.iter_mut().zip(ranges) {
                    let [lower, upper] = range;
                    if lower.try_cmp(&bound[0])?.is_lt() {
                        bound[0] = lower;
                    }
                    if upper.try_cmp(&bound[1])?.is_gt() {
                        bound[1] = upper;
                    }
                }
            } else {
                bounds = Some(ranges);
            }
            Ok(true)
        })?;
        Ok(if complete { bounds } else { None })
    }

    /// Refute contact when every component misses the other support's cover.
    ///
    /// Components may use different separating directions. Their union need
    /// not have one separating plane, as with a line inside an open U-shaped line.
    fn separated_from(
        &self,
        chart: &crate::geographic::NormalLocalChart,
        directions: &[[ExactRational; 2]; 4],
        bounds: &[[ExactRational; 2]; 4],
    ) -> Result<bool> {
        self.all_local_covers(chart, |cover| cover.separated_from(directions, bounds))
    }
}

/// Refute original contact across a hemisphere or a complete local-cover gap.
///
/// The fixed family of local functionals scans unions in O(n + m) source visits,
/// including genuine point sites. Overlapping bounds remain unresolved. This
/// only proves noncontact and supplies no positive scalar distance lower bound.
fn original_supports_separated(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
) -> Result<bool> {
    let Some(left) = OriginalSupport::new(left)? else {
        return Ok(false);
    };
    let Some(right) = OriginalSupport::new(right)? else {
        return Ok(false);
    };
    if left
        .hemispheres
        .into_iter()
        .zip(right.hemispheres)
        .any(|(left, right)| left[1] < right[0] || right[1] < left[0])
    {
        return Ok(true);
    }
    let sources = [left.seed(), right.seed()];
    let Some(chart) = crate::geographic::NormalLocalChart::new(left.frame, sources[0][0])? else {
        return Ok(false);
    };
    let Some(directions) = chart.directions(sources)? else {
        return Ok(false);
    };
    let Some(right_bounds) = right.local_bounds(&chart, &directions)? else {
        return Ok(false);
    };
    if left.separated_from(&chart, &directions, &right_bounds)? {
        return Ok(true);
    }
    let Some(left_bounds) = left.local_bounds(&chart, &directions)? else {
        return Ok(false);
    };
    right.separated_from(&chart, &directions, &left_bounds)
}

/// One complete geometric curve with its actual selected field scope.
///
/// Identical original occurrences share this geometric probe; the selected
/// scope still resolves all their separate field records and occurrence weights.
#[derive(Clone, Copy)]
struct OriginalSingleSource<'source> {
    /// Original native coordinate records, independent of carrier publication.
    points: [Point; 2],
    /// Original catalog root used by the selected candidate.
    source: usize,
    /// Actual selected carrier or original-only interval.
    scope: super::SelectedNormalGeometry<'source>,
}

impl<'source> OriginalSingleSource<'source> {
    /// Preserve this source's field scope for an independently constructed point.
    fn witness(self, foot: crate::geographic::NormalArcPoint) -> NormalTargetWitness<'source> {
        NormalTargetWitness::OriginalProjection {
            scope: self.scope,
            source: self.source,
            foot: foot.into_foot(),
        }
    }
}

/// An original contact proof, before publishing either operand's fields.
#[expect(
    clippy::large_enum_variant,
    reason = "retain unpublished original geometry inline instead of allocating each contact"
)]
enum OriginalContactProposal<'left, 'right> {
    /// A genuine original site belonging to both supports.
    Control(Point),
    /// Coordinate-defined contact using the existing global witness path.
    Coordinate,
    /// A complete-strip crossing whose inverses have not been published.
    Crossing {
        /// Actual selected source scope for the left inverse payload.
        left: OriginalSingleSource<'left>,
        /// Actual selected source scope for the right inverse payload.
        right: OriginalSingleSource<'right>,
        /// Geometry and complete covers establishing the crossing.
        crossing: crate::geographic::NormalArcCrossing,
    },
}

impl<'left, 'right> OriginalContactProposal<'left, 'right> {
    /// Decide a complete source pair without publishing inverse parameters.
    fn between(
        frame: crate::geographic::GeographicFrame,
        left: &OriginalSingleSource<'left>,
        right: &OriginalSingleSource<'right>,
    ) -> Result<OriginalContactDecision<'left, 'right>> {
        if let Some(point) =
            crate::geographic::NormalArc::control_contact(frame, left.points, right.points)?
        {
            return Ok(OriginalContactDecision::Contact(Self::Control(point)));
        }
        let coordinate =
            crate::geographic::NormalArc::coordinate_contact(frame, left.points, right.points)?;
        if coordinate == Some(false) {
            return Ok(OriginalContactDecision::Disjoint);
        }
        Ok(
            match crate::geographic::NormalArc::prepare_local_contact(
                frame,
                left.points,
                right.points,
            )? {
                crate::geographic::NormalLocalContact::Crossing(crossing) => {
                    OriginalContactDecision::Contact(Self::Crossing {
                        left: *left,
                        right: *right,
                        crossing,
                    })
                },
                crate::geographic::NormalLocalContact::Separated
                | crate::geographic::NormalLocalContact::Unresolved
                    if coordinate == Some(true) =>
                {
                    OriginalContactDecision::Contact(Self::Coordinate)
                },
                crate::geographic::NormalLocalContact::Separated => {
                    OriginalContactDecision::Disjoint
                },
                crate::geographic::NormalLocalContact::Unresolved => {
                    OriginalContactDecision::Unresolved
                },
            },
        )
    }

    /// Resolve only the winning original contact into numerical target witnesses.
    fn witnesses(
        self,
        left_search: &mut SelectedNormalSearch<'left>,
        right_search: &mut SelectedNormalSearch<'right>,
    ) -> Result<
        Option<(
            Point,
            NormalTargetWitness<'left>,
            NormalTargetWitness<'right>,
        )>,
    > {
        match self {
            Self::Control(point) => {
                let left = left_search
                    .search_witness(point, None)?
                    .witness
                    .ok_or_else(|| {
                        crate::geometry::GeometryErrorKind::unrepresentable_output("nearest_points")
                    })?;
                let right = right_search
                    .search_witness(point, None)?
                    .witness
                    .ok_or_else(|| {
                        crate::geometry::GeometryErrorKind::unrepresentable_output("nearest_points")
                    })?;
                Ok(Some((point, left, right)))
            },
            Self::Coordinate => Ok(None),
            Self::Crossing {
                left,
                right,
                crossing,
            } => Ok(crossing.publish()?.map(|[first, second]| {
                (
                    first.sample.point,
                    left.witness(first),
                    right.witness(second),
                )
            })),
        }
    }
}

/// Three original-source outcomes; unresolved geometry is never disjointness.
#[expect(
    clippy::large_enum_variant,
    reason = "retain one unpublished contact without a new allocation"
)]
enum OriginalContactDecision<'left, 'right> {
    /// The complete geometry covered by this decision has no contact.
    Disjoint,
    /// An admitted source pair establishes contact.
    Contact(OriginalContactProposal<'left, 'right>),
    /// Some selected geometry or a surviving pair remains unsupported.
    Unresolved,
}

/// Native nomination work is retained so a fallback never repeats that query.
enum NativeContactNomination {
    /// Original proof did not require a native cluster.
    Deferred,
    /// Completed native contact query, including ordinary absence.
    Ready(Option<gometry_spherical_sys::SelectedContact>),
}

impl NativeContactNomination {
    /// Consume the nomination, querying only when no earlier phase needed it.
    fn resolve(
        self,
        left: &mut SelectedNormalSearch<'_>,
        right: &mut SelectedNormalSearch<'_>,
    ) -> Result<Option<gometry_spherical_sys::SelectedContact>> {
        match self {
            Self::Deferred => left.contact(right),
            Self::Ready(contact) => Ok(contact),
        }
    }
}

/// One query's original proof and independently retained native nomination.
struct OriginalContactAssessment<'left, 'right> {
    /// Original geometry authority, independent of rounded native contact.
    original: OriginalContactDecision<'left, 'right>,
    /// Existing global fallback and optional chart-cluster nomination.
    native: NativeContactNomination,
}

/// One whole original curve, including duplicate or reversed original occurrences.
fn original_single_source<'source>(
    search: &mut SelectedNormalSearch<'source>,
) -> Result<Option<OriginalSingleSource<'source>>> {
    if !matches!(search.support.layout().areal, ArealLayout::Empty) {
        return Ok(None);
    }
    search.prepare()?;
    search.resolve_points(search.metric.frame)?;
    let prepared = search
        .prepared
        .get()
        .expect("selected candidates are prepared");
    if !prepared.missing_spans.is_empty() {
        return Ok(None);
    }
    let mut candidates = prepared.candidates.iter();
    let Some(mut candidate) = candidates.next() else {
        return Ok(None);
    };
    let Some(source) = candidate
        .curve
        .whole_selected_source(candidate.endpoints, candidate.eligibility)
    else {
        return Ok(None);
    };
    let frame = search.metric.frame;
    for other in candidates {
        let Some(other_source) = other
            .curve
            .whole_selected_source(other.endpoints, other.eligibility)
        else {
            return Ok(None);
        };
        let same_curve = frame.same_spherical_site(source[0], other_source[0])?
            && frame.same_spherical_site(source[1], other_source[1])?
            || frame.same_spherical_site(source[0], other_source[1])?
                && frame.same_spherical_site(source[1], other_source[0])?;
        if !same_curve {
            return Ok(None);
        }
        if other.source < candidate.source {
            candidate = other;
        }
    }
    let source = *candidate.curve.source();
    for point in prepared
        .points
        .as_ref()
        .expect("selected points are resolved")
    {
        if !point.original
            || !search
                .metric
                .frame
                .same_spherical_site(point.point, source[0])?
                && !search
                    .metric
                    .frame
                    .same_spherical_site(point.point, source[1])?
        {
            return Ok(None);
        }
    }
    Ok(Some(OriginalSingleSource {
        points: source,
        source: candidate.source,
        scope: candidate.geometry,
    }))
}

/// Original-coordinate contact where complete selected geometry admits a proof.
fn original_pair_contact<'left, 'right>(
    left: &mut SelectedNormalSearch<'left>,
    right: &mut SelectedNormalSearch<'right>,
) -> Result<OriginalContactAssessment<'left, 'right>> {
    if let (Some(left_source), Some(right_source)) = (
        original_single_source(left)?,
        original_single_source(right)?,
    ) {
        return Ok(OriginalContactAssessment {
            original: OriginalContactProposal::between(
                left.metric.frame,
                &left_source,
                &right_source,
            )?,
            native: NativeContactNomination::Deferred,
        });
    }
    if original_supports_separated(left, right)? {
        return Ok(OriginalContactAssessment {
            original: OriginalContactDecision::Disjoint,
            native: NativeContactNomination::Deferred,
        });
    }
    if left.prepare()?.candidates.size() == 0 || right.prepare()?.candidates.size() == 0 {
        return Ok(OriginalContactAssessment {
            original: OriginalContactDecision::Unresolved,
            native: NativeContactNomination::Deferred,
        });
    }
    let native = left.contact(right)?;
    let original = if let Some(contact) = &native {
        let [x, y, z] = contact.point.coordinates;
        // This is a chart nomination only. Original geometry establishes
        // contact, and no witness or field parameter comes from this point.
        let origin = left
            .metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(
                y.atan2(x).to_degrees(),
                z.atan2(x.hypot(y)).to_degrees(),
            ))
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        local_contact::search(left, right, origin)?
    } else {
        OriginalContactDecision::Unresolved
    };
    Ok(OriginalContactAssessment {
        original,
        native: NativeContactNomination::Ready(native),
    })
}

/// Prefer an original proof to encoded contact, retaining native queries otherwise.
fn pair_intersects(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
) -> Result<bool> {
    let OriginalContactAssessment { original, native } = original_pair_contact(left, right)?;
    match original {
        OriginalContactDecision::Contact(_) => Ok(true),
        OriginalContactDecision::Disjoint => Ok(false),
        OriginalContactDecision::Unresolved => match native {
            NativeContactNomination::Deferred => left.intersects(right),
            NativeContactNomination::Ready(contact) => Ok(contact.is_some()),
        },
    }
}

/// Minimum distance between selected supports on a spherical measuring surface.
///
/// For disjoint minor great-circle arcs a minimum has an endpoint on at least
/// one arc. Filled containment and contact are settled before endpoint sweeps.
pub(crate) fn selected_sphere_distance(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
) -> Result<f64> {
    debug_assert!(left.metric.spherical_radius().is_some());
    debug_assert_eq!(
        left.metric.spherical_radius(),
        right.metric.spherical_radius()
    );
    if let Some(points) = OriginalPointSet::new(left)? {
        return points.distance(right);
    }
    if let Some(points) = OriginalPointSet::new(right)? {
        return points.distance(left);
    }
    if pair_intersects(left, right)? {
        return Ok(0.0);
    }
    if !left.boundary_endpoints_are_original()? || !right.boundary_endpoints_are_original()? {
        if let Some(minimum) = original_union_minimum(left, right, false)? {
            return Ok(minimum.distance);
        }
        return selected_boundary_distance(left, right);
    }
    let mut best = f64::INFINITY;
    left.try_for_each_boundary_point(|point| {
        if let Some(distance) = right.search(point, None)?.0 {
            best = best.min(distance);
        }
        Ok(())
    })?;
    right.try_for_each_boundary_point(|point| {
        if let Some(distance) = left.search(point, None)?.0 {
            best = best.min(distance);
        }
        Ok(())
    })?;
    Ok(best)
}

/// Classify spherical selected-support proximity at a nonnegative threshold.
pub(crate) fn selected_sphere_dwithin(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
    limit: f64,
) -> Result<DwithinOutcome> {
    debug_assert!(left.metric.spherical_radius().is_some());
    debug_assert_eq!(
        left.metric.spherical_radius(),
        right.metric.spherical_radius()
    );
    if limit.is_infinite() && limit.is_sign_positive() {
        return selected_boundary_dwithin(left, right, limit);
    }
    if let Some(points) = OriginalPointSet::new(left)? {
        return points.dwithin(right, limit);
    }
    if let Some(points) = OriginalPointSet::new(right)? {
        return points.dwithin(left, limit);
    }
    if pair_intersects(left, right)? {
        return Ok(DwithinOutcome::Within);
    }
    if limit.abs().to_bits() == 0 {
        return Ok(DwithinOutcome::Outside);
    }
    if !left.boundary_endpoints_are_original()? || !right.boundary_endpoints_are_original()? {
        if let Some(minimum) = original_union_minimum(left, right, false)? {
            if limit.is_infinite() && limit.is_sign_positive() {
                return Ok(DwithinOutcome::Within);
            }
            let allowance = left
                .metric
                .point_distance_policy(minimum.distance)
                .evaluation_allowance(2.0);
            let bounds =
                super::nearest_estimate_bounds(minimum.distance, minimum.distance, allowance, true);
            return Ok(if bounds.upper <= limit {
                DwithinOutcome::Within
            } else if bounds.lower > limit {
                DwithinOutcome::Outside
            } else {
                DwithinOutcome::Unresolved
            });
        }
        return selected_boundary_dwithin(left, right, limit);
    }
    let mut outcome = DwithinOutcome::Outside;
    let mut visit = |target: &mut SelectedNormalSearch<'_>, point| {
        outcome = outcome.combine(target.search(point, Some(limit))?.1);
        Ok(if outcome == DwithinOutcome::Within {
            std::ops::ControlFlow::Break(DwithinOutcome::Within)
        } else {
            std::ops::ControlFlow::Continue(())
        })
    };
    if let std::ops::ControlFlow::Break(within) =
        left.visit_boundary_points(|point| visit(right, point))?
    {
        return Ok(within);
    }
    match right.visit_boundary_points(|point| visit(left, point))? {
        std::ops::ControlFlow::Break(within) => Ok(within),
        std::ops::ControlFlow::Continue(()) => Ok(outcome),
    }
}

/// Target view borrowing the already-built selected support index.
struct NormalMinimumTarget<'search, 'source, const WITNESS: bool> {
    search: &'search mut SelectedNormalSearch<'source>,
    singleton_pole: Option<Point>,
    /// Whole-target lower bound from any point on the original equator.
    equator_lower: Option<f64>,
}

/// Bound distance from the equator to a complete nonareal selected target.
///
/// Every equatorial point is the same distance from either pole. Triangle
/// inequality therefore bounds its distance to each target point by that pole
/// distance minus the point's distance to the pole. Section extrema cover the
/// original curves, including selected-endpoint positioning uncertainty.
fn equator_target_lower(search: &mut SelectedNormalSearch<'_>) -> Result<Option<f64>> {
    if !matches!(search.support.layout().areal, ArealLayout::Empty) {
        return Ok(None);
    }
    let metric = search.metric;
    let frame = metric.frame;
    let point = |latitude| {
        frame
            .point_from_geodesic(Point::new_raw_xy(0.0, latitude))
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))
    };
    let equator = point(0.0)?;
    let poles = [point(90.0)?, point(-90.0)?];
    let allowance = metric.geodesic_numerical_policy().evaluation_allowance(4.0);
    if !allowance.is_finite() {
        return Ok(None);
    }
    let mut farthest = [0.0_f64; 2];
    let mut found = false;
    for section in search.source_sections() {
        let section = match section {
            Ok(section) => section,
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. }
                    )
                ) =>
            {
                return Ok(None);
            },
            Err(error) => return Err(error),
        };
        for (pole, farthest) in poles.into_iter().zip(&mut farthest) {
            let Some((_, upper)) =
                section.pole_distance_bounds(&metric.geodesic, [0.0, 1.0], pole)?
            else {
                return Ok(None);
            };
            *farthest = farthest.max(upper);
        }
        found = true;
    }
    for (target, original) in search.point_sites()? {
        if !original {
            return Ok(None);
        }
        for (pole, farthest) in poles.into_iter().zip(&mut farthest) {
            let distance = metric.segment_length(pole, target);
            if !distance.is_finite() {
                return Ok(None);
            }
            *farthest = farthest.max((distance + allowance).next_up());
        }
        found = true;
    }
    if !found {
        return Ok(None);
    }
    let mut lower = 0.0_f64;
    for (pole, maximum) in poles.into_iter().zip(farthest) {
        let distance = metric.segment_length(pole, equator);
        if !distance.is_finite() {
            return Ok(None);
        }
        let pole_to_equator = (distance - allowance).next_down().max(0.0);
        lower = lower.max((pole_to_equator - maximum).next_down().max(0.0));
    }
    Ok(Some(lower))
}

impl<'search, 'source, const WITNESS: bool> NormalMinimumTarget<'search, 'source, WITNESS> {
    /// Retain the complete target and identify the singleton-pole flat case.
    fn new(
        search: &'search mut SelectedNormalSearch<'source>,
        equator_needed: bool,
    ) -> Result<Self> {
        let layout = search.support.layout();
        let singleton = matches!(&layout.areal, ArealLayout::Empty)
            && layout.lines.is_empty()
            && layout.points.len() == 1;
        let singleton_pole = if singleton {
            search.prepare()?;
            search.resolve_points(search.metric.frame)?;
            let mut points = search
                .prepared
                .get()
                .expect("selected candidates are prepared")
                .points
                .as_ref()
                .expect("selected points are resolved")
                .iter();
            match (points.next(), points.next()) {
                (Some(point), None) if point.original => {
                    let latitude = crate::geographic::Latitude::from_admitted(
                        search.metric.frame,
                        point.point.y,
                    )
                    .get();
                    (search.metric.frame.is_pole_latitude(latitude)).then_some(point.point)
                },
                _ => None,
            }
        } else {
            None
        };
        let equator_lower = if equator_needed {
            equator_target_lower(search)?
        } else {
            None
        };
        Ok(Self {
            search,
            singleton_pole,
            equator_lower,
        })
    }
}

impl<'source, const WITNESS: bool> ClearanceObjective
    for NormalMinimumTarget<'_, 'source, WITNESS>
{
    type Witness = Option<NormalTargetWitness<'source>>;

    fn evaluate(
        &mut self,
        point: Point,
        absolute_error: Option<f64>,
        _work: &mut crate::geometry::ExpansionBudget,
    ) -> Result<ClearanceSample<Self::Witness>> {
        if WITNESS {
            return self.search.search_witness(point, absolute_error);
        }
        let bounds = if let Some(error) = absolute_error {
            self.search.search_bounds(point, error)?
        } else {
            self.search
                .search(point, None)?
                .0
                .map_or(NearestDistanceBounds::EMPTY, NearestDistanceBounds::unknown)
        };
        Ok(ClearanceSample {
            bounds: bounds.into(),
            witness: None,
        })
    }
}

/// Input-sized boundary cover borrowing original sections and the same query.
struct NormalBoundaryCover<'borrow, 'source> {
    sections: Vec<(usize, [f64; 2], crate::crs::NormalDistanceSection<'borrow>)>,
    points: Vec<(Point, bool, u32)>,
    unrepresentable: bool,
    metric: &'source crate::crs::GeodesicMetric,
    support: &'borrow SelectedSphericalSupport<'source>,
    query: &'borrow mut gometry_spherical_sys::SelectedQuery<'source>,
}

/// A source-section interval or selected isolated point.
#[derive(Clone, Copy)]
enum BoundaryPatch {
    Section {
        section: usize,
        interval: [f64; 2],
    },
    Point(usize),
    /// Selected source work without a usable numerical section.
    Unknown,
}

/// Original source scope and local parameter of an attained boundary point.
#[derive(Clone, Copy)]
enum BoundaryWitness {
    Section {
        section: usize,
        parameter: f64,
        /// Actual sampled control or numerical interior, before parameter rounding.
        origin: crate::geometry::PointEdgeSampleOrigin,
    },
    /// Numerical inverse on an original section, never a retained node.
    ProjectedSection {
        section: usize,
        parameter: f64,
    },
    /// Original site identity, distinct from other sites at its encoded node.
    OriginalPoint {
        node: u32,
        point: Point,
    },
    Point {
        node: u32,
        point: Point,
    },
}

impl<'borrow, 'source> NormalBoundaryCover<'borrow, 'source> {
    fn new(search: &'borrow mut SelectedNormalSearch<'source>) -> Result<Self> {
        search.prepare()?;
        search.resolve_points(search.metric.frame)?;
        let prepared = search
            .prepared
            .get()
            .expect("selected candidates are prepared");
        let mut unrepresentable = !prepared.missing_spans.is_empty();
        let points = prepared
            .points
            .as_ref()
            .expect("selected points are resolved")
            .iter()
            .map(|point| (point.point, point.original, point.node))
            .collect();
        let mut sections = Vec::new();
        for candidate in &prepared.candidates {
            match crate::crs::NormalDistanceSection::new(
                &candidate.curve,
                candidate.endpoints,
                candidate.eligibility,
                &prepared.unit_geodesic,
            ) {
                Ok(section) => sections.push((candidate.source, candidate.eligibility, section)),
                Err(error)
                    if matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. }
                        )
                    ) =>
                {
                    unrepresentable = true;
                },
                Err(error) => return Err(error),
            }
        }
        Ok(Self {
            sections,
            points,
            unrepresentable,
            metric: search.metric,
            support: &search.support,
            query: &mut search.query,
        })
    }

    fn covers_point(&mut self, point: Point) -> Result<bool> {
        let ray = self.support.site_ray(point)?;
        // SAFETY: this support's codec admits the finite unit direction.
        unsafe {
            self.query
                .covers_point(gometry_spherical_sys::Ray { coordinates: ray })
        }
        .map_err(crate::geometry::GeometryErrorKind::native_message)
    }

    /// Resolve one retained source witness across its actual contributors.
    fn resolve_witness(
        &self,
        witness: BoundaryWitness,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_>,
        position: Option<Point>,
    ) -> Result<Point> {
        let (point, node, section) = match witness {
            BoundaryWitness::OriginalPoint { node, point } => {
                let resolved = self
                    .support
                    .resolve_original_site(node, point, axes, context)?;
                return Ok(
                    position.map_or(resolved, |point| resolved.with_xy_raw(point.x, point.y))
                );
            },
            BoundaryWitness::Point { node, point } => (point, Some(node), None),
            BoundaryWitness::Section {
                section,
                parameter,
                origin,
            } => {
                let (source, eligibility, selected) = self
                    .sections
                    .get(section)
                    .expect("witness section belongs to this cover");
                if let Some((node, control)) = selected.original_control(origin) {
                    let resolved = self
                        .support
                        .resolve_original_site(node, control, axes, context)?;
                    let point = position.unwrap_or(control);
                    return Ok(resolved.with_xy_raw(point.x, point.y));
                }
                let point = selected.source_point(parameter)?;
                let nodes = selected
                    .source_endpoints()
                    .expect("selected cover sections retain endpoint metadata")
                    .map(crate::crs::NormalSectionEndpoint::node);
                if nodes[0] == nodes[1]
                    && let Some(original) =
                        self.support
                            .collapsed_sources()
                            .into_iter()
                            .find(|original| {
                                original.node() == nodes[0]
                                    && original.binding().root().index() == *source
                                    && original.binding().interval().is_some_and(|interval| {
                                        interval.map(f64::to_bits) == eligibility.map(f64::to_bits)
                                    })
                            })
                {
                    return self.support.resolve_collapsed_sample(
                        &original,
                        &crate::geometry::ExactRational::from_dyadic(
                            selected
                                .original_parameter(parameter)?
                                .expect("original intervals retain their source restriction"),
                        ),
                        position.unwrap_or(point),
                        if position.is_some() {
                            crate::geometry::PointEdgeSampleOrigin::Interior
                        } else {
                            origin
                        },
                        axes,
                        context,
                    );
                }
                let node = match selected
                    .source_position(origin)
                    .expect("selected cover sections retain endpoint metadata")
                {
                    crate::crs::NormalSourcePosition::RetainedNode(node)
                    | crate::crs::NormalSourcePosition::ProjectedNode(node) => Some(node),
                    crate::crs::NormalSourcePosition::ProjectedInterior => None,
                };
                (point, node, Some(selected))
            },
            BoundaryWitness::ProjectedSection { section, parameter } => {
                let (_, _, selected) = self
                    .sections
                    .get(section)
                    .expect("witness section belongs to this cover");
                (selected.source_point(parameter)?, None, Some(selected))
            },
        };
        let point = position.unwrap_or(point);
        if !axes.has_z() && !axes.has_m() {
            return Ok(point.to_xy());
        }
        if let Some(node) = node {
            let resolved = self.support.resolve_sites(&[node], axes, None, context)?;
            return Ok(resolved
                .into_iter()
                .next()
                .expect("one selected node yields one point")
                .with_xy_raw(point.x, point.y));
        }

        let selected = section.expect("an interior witness belongs to a section");
        let nodes = selected
            .source_endpoints()
            .expect("selected cover sections retain endpoint metadata")
            .map(crate::crs::NormalSectionEndpoint::node);
        let [first_node, last_node] = nodes;
        let reverse = [last_node, first_node];
        let span = self
            .support
            .spans()
            .find(|span| span.nodes() == nodes || span.nodes() == reverse)
            .expect("a selected native section retains its actual source span");
        self.support.resolve_span_fields(span, point, axes, context)
    }

    /// Resolve a native edge contact in its original source scope.
    fn resolve_contact_edge(
        &self,
        nodes: [u32; 2],
        point: Point,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_>,
    ) -> Result<Point> {
        let [first, last] = nodes;
        let reverse = [last, first];
        let (index, (_, _, section)) = self
            .sections
            .iter()
            .enumerate()
            .find(|(_, (_, _, section))| {
                let candidate = section
                    .source_endpoints()
                    .expect("selected cover sections retain endpoint metadata")
                    .map(crate::crs::NormalSectionEndpoint::node);
                candidate == nodes || candidate == reverse
            })
            .ok_or_else(|| {
                crate::geometry::GeometryErrorKind::message(
                    "selected contact edge has no original source section",
                )
            })?;
        let ray = self.support.site_ray(point)?;
        let parameter = section.local_parameter_unqualified(ray);
        self.resolve_witness(
            BoundaryWitness::ProjectedSection {
                section: index,
                parameter,
            },
            axes,
            context,
            Some(point),
        )
    }
}

impl<const WITNESS: bool> ClearanceSource<NormalMinimumTarget<'_, '_, WITNESS>>
    for NormalBoundaryCover<'_, '_>
{
    type Patch = BoundaryPatch;
    type Witness = BoundaryWitness;

    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        let mut patches = Vec::with_capacity(
            self.sections
                .len()
                .saturating_add(self.points.len())
                .saturating_add(usize::from(self.unrepresentable)),
        );
        patches.extend(
            (0..self.sections.len()).map(|section| BoundaryPatch::Section {
                section,
                interval: [0.0, 1.0],
            }),
        );
        patches.extend((0..self.points.len()).map(BoundaryPatch::Point));
        if self.unrepresentable {
            patches.push(BoundaryPatch::Unknown);
        }
        Ok(patches)
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<Self::Witness>) -> Result<()>>(
        &mut self,
        mut visit: Visitor,
    ) -> Result<()> {
        // Original point records need no section inverse. Seed them before
        // curve controls so their attained distances inform later queries.
        for &(point, original, node) in &self.points {
            if original {
                visit(ClearanceWitness {
                    point,
                    locator: BoundaryWitness::OriginalPoint { node, point },
                })?;
            }
        }
        for (section, (_, _, curve)) in self.sections.iter().enumerate() {
            for ((known, parameter), origin) in
                curve.known_endpoints().into_iter().zip([0.0, 1.0]).zip([
                    crate::geometry::PointEdgeSampleOrigin::Start,
                    crate::geometry::PointEdgeSampleOrigin::End,
                ])
            {
                if known {
                    visit(ClearanceWitness {
                        point: curve.source_point(parameter)?,
                        locator: BoundaryWitness::Section {
                            section,
                            parameter,
                            origin,
                        },
                    })?;
                }
            }
        }
        Ok(())
    }

    fn probe(&mut self, patch: &Self::Patch) -> Result<Option<ClearanceProbe<Self::Witness>>> {
        Ok(Some(match *patch {
            BoundaryPatch::Section {
                section,
                interval: [low, high],
            } => {
                let (_, _, curve) = self
                    .sections
                    .get(section)
                    .expect("section patches belong to this cover");
                let parameter = f64::midpoint(low, high);
                let sample = curve.physical_patch_sample(self.metric, [low, high])?;
                let interior = curve.interior_is_selected(&self.metric.geodesic, parameter);
                let selected = interior || self.covers_point(sample.center)?;
                ClearanceProbe {
                    center: sample.center,
                    selected: selected.then_some(BoundaryWitness::Section {
                        section,
                        parameter,
                        origin: sample.origin,
                    }),
                    witness_error: if interior { sample.sample_error } else { 0.0 },
                    radius: sample.radius,
                }
            },
            BoundaryPatch::Point(index) => {
                let (point, original, node) = *self
                    .points
                    .get(index)
                    .expect("point patches belong to this cover");
                let selected = original || self.covers_point(point)?;
                ClearanceProbe {
                    center: point,
                    selected: selected.then_some(if original {
                        BoundaryWitness::OriginalPoint { node, point }
                    } else {
                        BoundaryWitness::Point { node, point }
                    }),
                    witness_error: 0.0,
                    // An unqualified projected node has no finite source
                    // position allowance at this boundary.
                    radius: if original { 0.0 } else { f64::INFINITY },
                }
            },
            BoundaryPatch::Unknown => ClearanceProbe {
                center: self
                    .support
                    .frame()
                    .point_from_geodesic(Point::new_raw_xy(0.0, 0.0))
                    .map_err(|error| {
                        crate::geometry::GeometryErrorKind::message(error.to_string())
                    })?,
                selected: None,
                witness_error: 0.0,
                radius: f64::INFINITY,
            },
        }))
    }

    fn split(&self, patch: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
        let BoundaryPatch::Section {
            section,
            interval: [low, high],
        } = *patch
        else {
            return Ok(None);
        };
        let middle = f64::midpoint(low, high);
        Ok((middle > low && middle < high).then_some([
            BoundaryPatch::Section {
                section,
                interval: [low, middle],
            },
            BoundaryPatch::Section {
                section,
                interval: [middle, high],
            },
        ]))
    }

    fn additional_lower(
        &self,
        patch: &Self::Patch,
        target: &mut NormalMinimumTarget<'_, '_, WITNESS>,
        _absolute_error: Option<f64>,
    ) -> Result<Option<f64>> {
        let BoundaryPatch::Section { section, interval } = *patch else {
            return Ok(None);
        };
        let (_, _, section) = self
            .sections
            .get(section)
            .expect("section patches belong to this cover");
        let equator = section
            .is_original_equator()
            .then_some(target.equator_lower)
            .flatten();
        let pole = match target.singleton_pole {
            Some(pole) => section
                .pole_distance_bounds(&self.metric.geodesic, interval, pole)?
                .map(|(lower, _)| lower),
            None => None,
        };
        Ok(match (equator, pole) {
            (Some(first), Some(second)) => Some(first.max(second)),
            (first, second) => first.or(second),
        })
    }
}

/// Numerical minimum information retained after its source cover is dropped.
struct NormalMinimumSummary {
    estimate: Option<f64>,
    lower: f64,
    upper: f64,
}

/// Prefer the equatorial source when only the right operand supplies one.
///
/// This changes search orientation only: both selected supports and their
/// original witness scopes remain unchanged.
fn reverse_for_equatorial_source(
    left: &SelectedNormalSearch<'_>,
    right: &SelectedNormalSearch<'_>,
) -> Result<bool> {
    if !matches!(left.support.layout().areal, ArealLayout::Empty)
        || !matches!(right.support.layout().areal, ArealLayout::Empty)
    {
        return Ok(false);
    }
    let has_equator = |search: &SelectedNormalSearch<'_>| -> Result<bool> {
        for section in search.source_sections() {
            match section {
                Ok(section) if section.is_original_equator() => return Ok(true),
                Ok(_) => {},
                Err(error)
                    if matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. }
                        )
                    ) =>
                {
                    return Ok(false);
                },
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    };
    Ok(!has_equator(left)? && has_equator(right)?)
}

/// Minimize distance over the boundary of two already-disjoint supports.
fn selected_oblate_minimum(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
    operation: &'static str,
    goal: ClearanceGoal,
) -> Result<NormalMinimumSummary> {
    if left.metric.spherical_radius().is_none() && reverse_for_equatorial_source(left, right)? {
        return selected_oblate_minimum_ordered(right, left, operation, goal);
    }
    selected_oblate_minimum_ordered(left, right, operation, goal)
}

fn selected_oblate_minimum_ordered(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
    operation: &'static str,
    goal: ClearanceGoal,
) -> Result<NormalMinimumSummary> {
    let floor = left
        .metric
        .geodesic_numerical_policy()
        .evaluation_allowance(64.0);
    let mut source = NormalBoundaryCover::new(left)?;
    let equator_needed = source.metric.spherical_radius().is_none()
        && source
            .sections
            .iter()
            .any(|(_, _, section)| section.is_original_equator());
    let mut target = NormalMinimumTarget::<false>::new(right, equator_needed)?;
    let mut work = crate::geometry::ExpansionBudget::new(operation, "refinement");
    let result = search_clearance(
        &mut source,
        &mut target,
        ClearanceAccuracy::new(None, floor),
        ClearanceBounds::UNKNOWN,
        goal,
        &mut work,
    )?;
    Ok(NormalMinimumSummary {
        estimate: result.estimate(),
        lower: result.bounds.lower,
        upper: result.bounds.upper,
    })
}

const fn selected_support_is_empty(search: &SelectedNormalSearch<'_>) -> bool {
    let layout = search.support.layout();
    matches!(&layout.areal, ArealLayout::Empty)
        && layout.lines.is_empty()
        && layout.points.is_empty()
}

/// Resolve a contact without preparing source curves unless an edge needs them.
fn selected_contact_position(
    search: &mut SelectedNormalSearch<'_>,
    feature: gometry_spherical_sys::SelectedContactFeature,
    point: Point,
    axes: crate::geometry::CoordinateAxes,
    context: &crate::geometry::SourceArcContext<'_, '_>,
) -> Result<Point> {
    match feature {
        gometry_spherical_sys::SelectedContactFeature::Interior => Ok(point.to_xy()),
        gometry_spherical_sys::SelectedContactFeature::Node(node) => {
            let ([x, y], _) = search.support.node(node);
            let resolved = search.support.resolve_sites(&[node], axes, None, context)?;
            Ok(resolved
                .into_iter()
                .next()
                .expect("one selected node yields one point")
                .with_xy_raw(x, y))
        },
        gometry_spherical_sys::SelectedContactFeature::Edge(nodes) => {
            if !axes.has_z() && !axes.has_m() {
                return Ok(point.to_xy());
            }
            NormalBoundaryCover::new(search)?.resolve_contact_edge(nodes, point, axes, context)
        },
    }
}

/// Distance between retained selected supports on an oblate surface.
pub(crate) fn selected_oblate_distance(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
) -> Result<f64> {
    if let Some(points) = OriginalPointSet::new(left)? {
        return points.distance(right);
    }
    if let Some(points) = OriginalPointSet::new(right)? {
        return points.distance(left);
    }
    if pair_intersects(left, right)? {
        return Ok(0.0);
    }
    selected_boundary_distance(left, right)
}

/// Evaluate the continuous minimum after point and contact dispatch.
fn selected_boundary_distance(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
) -> Result<f64> {
    if selected_support_is_empty(left) || selected_support_is_empty(right) {
        return Ok(f64::INFINITY);
    }
    let minimum = selected_oblate_minimum(left, right, "distance", ClearanceGoal::Minimum)?;
    minimum
        .estimate
        .ok_or_else(|| crate::geometry::GeometryErrorKind::unrepresentable_output("distance"))
}

/// Classify an oblate threshold without promoting an estimate into proof.
pub(crate) fn selected_oblate_dwithin(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
    limit: f64,
) -> Result<DwithinOutcome> {
    // At infinity only the selected layouts matter; contact preparation can
    // be both expensive and inconclusive even for two nonempty supports.
    if limit.is_infinite() && limit.is_sign_positive() {
        return selected_boundary_dwithin(left, right, limit);
    }
    if let Some(points) = OriginalPointSet::new(left)? {
        return points.dwithin(right, limit);
    }
    if let Some(points) = OriginalPointSet::new(right)? {
        return points.dwithin(left, limit);
    }
    if pair_intersects(left, right)? {
        return Ok(DwithinOutcome::Within);
    }
    selected_boundary_dwithin(left, right, limit)
}

/// Classify the continuous minimum without repeating contact preparation.
fn selected_boundary_dwithin(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
    limit: f64,
) -> Result<DwithinOutcome> {
    if selected_support_is_empty(left) || selected_support_is_empty(right) {
        return Ok(DwithinOutcome::Outside);
    }
    if limit.is_infinite() && limit.is_sign_positive() {
        return Ok(DwithinOutcome::Within);
    }
    if limit.abs().to_bits() == 0 {
        return Ok(DwithinOutcome::Outside);
    }
    let minimum = selected_oblate_minimum(left, right, "dwithin", ClearanceGoal::Within(limit))?;
    if minimum.upper <= limit {
        Ok(DwithinOutcome::Within)
    } else if minimum.lower > limit {
        Ok(DwithinOutcome::Outside)
    } else {
        Ok(DwithinOutcome::Unresolved)
    }
}

/// Resolve closest source witnesses using the retained support pair.
pub(crate) fn selected_normal_nearest(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
    axes: crate::geometry::CoordinateAxes,
    context: &crate::geometry::SourceArcContext<'_, '_>,
) -> Result<Option<(Point, Point)>> {
    if let Some(points) = OriginalPointSet::new(left)? {
        return points
            .nearest(&left.support, right, axes, context)
            .map(|pair| pair.map(|(left, right, _)| (left, right)));
    }
    if let Some(points) = OriginalPointSet::new(right)? {
        return points
            .nearest(&right.support, left, axes, context)
            .map(|pair| pair.map(|(right, left, _)| (left, right)));
    }
    let OriginalContactAssessment { original, native } = original_pair_contact(left, right)?;
    let original_disjoint = matches!(&original, OriginalContactDecision::Disjoint);
    if let OriginalContactDecision::Contact(proposal) = original
        && let Some((first, left_witness, right_witness)) = proposal.witnesses(left, right)?
    {
        return Ok(Some((
            left.resolve_target_witness(left_witness, first, axes, context)?,
            right.resolve_target_witness(right_witness, first, axes, context)?,
        )));
    }
    if !original_disjoint && let Some(contact) = native.resolve(left, right)? {
        let [x, y, z] = contact.point.coordinates;
        let point = left
            .metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(
                y.atan2(x).to_degrees(),
                z.atan2(x.hypot(y)).to_degrees(),
            ))
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        return Ok(Some((
            selected_contact_position(left, contact.left, point, axes, context)?,
            selected_contact_position(right, contact.right, point, axes, context)?,
        )));
    }
    if selected_support_is_empty(left) || selected_support_is_empty(right) {
        return Ok(None);
    }
    if original_disjoint
        && left.metric.spherical_radius().is_some()
        && (!left.boundary_endpoints_are_original()? || !right.boundary_endpoints_are_original()?)
        && let Some(minimum) = original_union_minimum(left, right, true)?
        && let (Some(first), Some(second)) = (minimum.source, minimum.target)
        && !minimum.ambiguous
        && (!minimum.interior || !axes.has_z() && !axes.has_m())
    {
        return Ok(Some((
            left.support.resolve_original_point(first, axes, context)?,
            right
                .support
                .resolve_original_point(second, axes, context)?,
        )));
    }
    if original_disjoint
        && let Some(radius) = left.metric.spherical_radius()
        && let (Some(left_points), Some(right_points)) = (
            OriginalPointSet::boundary_controls(left)?,
            OriginalPointSet::boundary_controls(right)?,
        )
    {
        let forward = left_points.nearest(&left.support, right, axes, context)?;
        let reverse = right_points
            .nearest(&right.support, left, axes, context)?
            .map(|(right, left, estimate)| (left, right, estimate));
        let nearest = match (forward, reverse) {
            (Some(forward), Some(reverse)) => {
                let replace = match reverse.2.total_cmp(&forward.2) {
                    std::cmp::Ordering::Less => true,
                    std::cmp::Ordering::Equal => {
                        let frame = left.metric.frame;
                        let first = crate::crs::spherical_point_distance_wide(
                            frame, radius, forward.0, forward.1,
                        )?;
                        let second = crate::crs::spherical_point_distance_wide(
                            frame, radius, reverse.0, reverse.1,
                        )?;
                        second.cmp(&first).is_lt()
                    },
                    std::cmp::Ordering::Greater => false,
                };
                Some(if replace { reverse } else { forward })
            },
            (pair, None) | (None, pair) => pair,
        };
        return Ok(nearest.map(|(left, right, _)| (left, right)));
    }
    if left.metric.spherical_radius().is_none() && reverse_for_equatorial_source(left, right)? {
        return selected_normal_nearest_ordered(right, left, axes, context)
            .map(|pair| pair.map(|(right, left)| (left, right)));
    }
    selected_normal_nearest_ordered(left, right, axes, context)
}

fn selected_normal_nearest_ordered(
    left: &mut SelectedNormalSearch<'_>,
    right: &mut SelectedNormalSearch<'_>,
    axes: crate::geometry::CoordinateAxes,
    context: &crate::geometry::SourceArcContext<'_, '_>,
) -> Result<Option<(Point, Point)>> {
    let floor = left
        .metric
        .geodesic_numerical_policy()
        .evaluation_allowance(64.0);
    let source = &mut NormalBoundaryCover::new(left)?;
    let equator_needed = source.metric.spherical_radius().is_none()
        && source
            .sections
            .iter()
            .any(|(_, _, section)| section.is_original_equator());
    let mut work = crate::geometry::ExpansionBudget::new("nearest_points", "refinement");
    let result = {
        let mut target = NormalMinimumTarget::<true>::new(right, equator_needed)?;
        search_clearance(
            source,
            &mut target,
            ClearanceAccuracy::new(None, floor),
            ClearanceBounds::UNKNOWN,
            ClearanceGoal::Minimum,
            &mut work,
        )?
    };
    let attained = result.attained.ok_or_else(|| {
        crate::geometry::GeometryErrorKind::unrepresentable_output("nearest_points")
    })?;
    let first = source.resolve_witness(attained.source.locator, axes, context, None)?;
    let target_witness = attained.sample.witness.ok_or_else(|| {
        crate::geometry::GeometryErrorKind::unrepresentable_output("nearest_points")
    })?;
    let second = right.resolve_target_witness(target_witness, first, axes, context)?;
    Ok(Some((first, second)))
}

impl SelectedNormalSearch<'_> {
    /// Publish a selected target through its existing contributor resolver.
    /// A numerical inverse retains unqualified source-parameter uncertainty.
    pub(in crate::geometry) fn resolve_target_witness(
        &mut self,
        witness: NormalTargetWitness,
        probe: Point,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_>,
    ) -> Result<Point> {
        let target_cover = NormalBoundaryCover::new(self)?;
        Ok(match witness {
            NormalTargetWitness::Covered => probe.to_xy(),
            NormalTargetWitness::OriginalSite { point } => target_cover
                .support
                .resolve_original_point(point, axes, context)?,
            NormalTargetWitness::OriginalProjection {
                scope,
                source,
                foot,
            } => match scope {
                super::SelectedNormalGeometry::NativeSpan(span) => target_cover
                    .support
                    .resolve_span_projection(span, source, &foot, axes, context)?,
                super::SelectedNormalGeometry::OriginalInterval(selected) => {
                    target_cover.support.resolve_collapsed_sample(
                        &selected,
                        &foot.parameter,
                        foot.point,
                        crate::geometry::PointEdgeSampleOrigin::Interior,
                        axes,
                        context,
                    )?
                },
            },
            NormalTargetWitness::OriginalPoint { node, point } => target_cover.resolve_witness(
                BoundaryWitness::OriginalPoint { node, point },
                axes,
                context,
                None,
            )?,
            NormalTargetWitness::Point { node, point } => target_cover.resolve_witness(
                BoundaryWitness::Point { node, point },
                axes,
                context,
                None,
            )?,
            NormalTargetWitness::OriginalInterval {
                selected,
                parameter,
                point,
                origin,
            } => target_cover.support.resolve_collapsed_sample(
                &selected,
                &crate::geometry::ExactRational::from_dyadic(parameter),
                point,
                origin,
                axes,
                context,
            )?,
            NormalTargetWitness::Section { location, .. } => target_cover
                .support
                .resolve_source_location(&location, axes, context)?,
        })
    }
}

#[cfg(test)]
mod original_cover_tests {
    use super::*;
    use crate::geometry::clearance::counters;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn equator_lower_covers_curved_target_and_declines_a_crossing_gap() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let curved = crate::io::parse_wkt("LINESTRING (-16 5, -14 5)").unwrap();
        let complex = SelectedSphericalComplex::build(&curved, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let lower = equator_target_lower(&mut search).unwrap().unwrap();
        let endpoint =
            metric.segment_length(Point::new_raw_xy(-14.0, 0.0), Point::new_raw_xy(-14.0, 5.0));
        // The original great-circle arc bows north, so an endpoint has the
        // smallest latitude and attains the meridional separation.
        assert!(lower <= endpoint);
        assert!(endpoint - lower < 0.01);

        let crossing = crate::io::parse_wkt("LINESTRING (0 -5, 0 5)").unwrap();
        let complex = SelectedSphericalComplex::build(&crossing, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        assert_eq!(equator_target_lower(&mut search).unwrap(), Some(0.0));

        let mixed =
            crate::io::parse_wkt("MULTILINESTRING ((-16 5, -14 5), (50 -10, 51 -10))").unwrap();
        let complex = SelectedSphericalComplex::build(&mixed, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        assert_eq!(equator_target_lower(&mut search).unwrap(), Some(0.0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn oblate_disjoint_line_minimum_qualifies_the_first_best_seed() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let model =
            crate::crs::metric_model(Some("+proj=longlat +a=6378137 +rf=50 +type=crs")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let first = crate::io::parse_wkt("LINESTRING (-10 0, 10 0)").unwrap();
        let second = crate::io::parse_wkt("LINESTRING (20 0, 30 0)").unwrap();
        let expected = 6_378_137.0 * 10.0_f64.to_radians();
        for (left, right) in [(&first, &second), (&second, &first)] {
            let left_complex = SelectedSphericalComplex::build(left, frame).unwrap();
            let right_complex = SelectedSphericalComplex::build(right, frame).unwrap();
            let mut left = SelectedNormalSearch::new(left_complex.support_view(), &metric).unwrap();
            let mut right =
                SelectedNormalSearch::new(right_complex.support_view(), &metric).unwrap();
            counters::reset();
            counters::set_source_evaluation_limit(64);
            let result = selected_oblate_distance(&mut left, &mut right);
            let samples = counters::source_evaluations();
            counters::reset();
            let distance = result.unwrap();
            assert!((distance - expected).abs() <= expected * 1e-7);
            assert!(samples <= 64);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn noded_crossing_has_useful_physical_distance_bounds() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(7.0).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let lines = crate::io::parse_wkt("MULTILINESTRING ((-10 0, 10 0), (0 -10, 0 10))").unwrap();
        let complex = SelectedSphericalComplex::build(&lines, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let bounds = search
            .search_bounds(Point::new_raw_xy(5.0, 5.0), 1e-6)
            .unwrap();
        let angle = 5.0_f64.to_radians();
        let expected = 7.0 * (angle.cos() * angle.sin()).asin();
        assert!(bounds.lower > 0.0 && bounds.upper.is_finite());
        assert!(bounds.lower <= expected && expected <= bounds.upper);
        assert!(bounds.upper - bounds.lower <= 1.001e-6);
        assert!(
            search
                .prepared
                .get()
                .unwrap()
                .candidates
                .iter()
                .any(
                    |candidate| candidate.endpoints.iter().any(|endpoint| matches!(
                        endpoint,
                        crate::crs::NormalSectionEndpoint::Projected { .. }
                    ))
                )
        );
        // The actual noding producer supplies projected endpoints. The cover
        // retains their original source curves without qualifying an inverse.
        assert!(OriginalSupport::new(&mut search).unwrap().is_some());
        for (wkt, separated, outcome) in [
            ("LINESTRING (150 20, 155 20)", true, DwithinOutcome::Outside),
            ("LINESTRING (0 0, 0 5)", false, DwithinOutcome::Within),
        ] {
            let other = crate::io::parse_wkt(wkt).unwrap();
            let other_complex = SelectedSphericalComplex::build(&other, frame).unwrap();
            let mut other =
                SelectedNormalSearch::new(other_complex.support_view(), &metric).unwrap();
            assert_eq!(
                original_supports_separated(&mut search, &mut other).unwrap(),
                separated
            );
            assert_eq!(
                selected_sphere_dwithin(&mut search, &mut other, 0.0).unwrap(),
                outcome
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn disjoint_original_curves_keep_complete_support_covers() {
        let spacing = f64::from_bits(1);
        let line = |first: f64, last: f64| {
            let first = spacing * first;
            let last = spacing * last;
            format!("LINESTRING({first:e} {first:e},{last:e} {last:e})")
        };
        let left = crate::io::parse_wkt(&format!(
            "GEOMETRYCOLLECTION({},{},LINESTRING(40 35,80 50))",
            line(-16.0, -8.0),
            line(16.0, 24.0),
        ))
        .unwrap();
        let right = crate::io::parse_wkt(&format!(
            "GEOMETRYCOLLECTION({},{})",
            line(-24.0, -22.0),
            line(0.0, 8.0),
        ))
        .unwrap();
        let frame = crate::geographic::GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let left_complex = SelectedSphericalComplex::build(&left, frame).unwrap();
        let right_complex = SelectedSphericalComplex::build(&right, frame).unwrap();
        let mut left = SelectedNormalSearch::new(left_complex.support_view(), &metric).unwrap();
        let mut right = SelectedNormalSearch::new(right_complex.support_view(), &metric).unwrap();
        assert!(OriginalSupport::new(&mut left).unwrap().is_some());
        assert!(OriginalSupport::new(&mut right).unwrap().is_some());
        assert_eq!(
            selected_sphere_dwithin(&mut left, &mut right, 0.0).unwrap(),
            DwithinOutcome::Outside,
        );
        let mut overlapping =
            SelectedNormalSearch::new(left_complex.support_view(), &metric).unwrap();
        assert!(!original_supports_separated(&mut left, &mut overlapping).unwrap());
        assert_eq!(
            selected_sphere_dwithin(&mut left, &mut overlapping, 0.0).unwrap(),
            DwithinOutcome::Within,
        );
    }
}
