//! Borrowed source intervals and whole-interval finite-image queries.
//!
//! The current proposal issues the canonical mapped-chord namespace and retains
//! each sampler's parameter meaning. Source owners supply complete coordinate
//! covers; the same held operation supplies finite-success image bounds.

use super::sampling::SourceSiteSampler as _;
use super::source_location::SourceSampleParameter;
use super::{
    GeodesicMetric, PreparedRegion, RegionImage, RegionPlan, RegionPosition, RegionProposal,
    RegionReference, RegionSource, SpaceCoordinateRequest, SpanImage, SpanSample, SpanSampling,
    mapped_spans,
};
use crate::crs::CoordinateBoxImage;
use crate::error::Result;
use crate::geometry::graph::try_forward_dart;
use crate::geometry::interval::Interval;
use crate::geometry::ordinates::RootCatalog as _;
use crate::geometry::source_curve::parameter_interval;
use crate::geometry::{Bounds, ExactRational, Point, SourceCurve, TopologyDomain, source_curve};

/// Outward floating enclosure of source XY, with bounds paired by axis.
pub(super) struct OutwardXYBounds([[f64; 2]; 2]);

impl OutwardXYBounds {
    /// Start without a source witness; an empty enclosure cannot publish.
    pub(super) const fn empty() -> Self {
        Self([[f64::INFINITY, f64::NEG_INFINITY]; 2])
    }

    /// Seed both bounds directly from the native site, retaining its values.
    pub(super) const fn from_site(point: Point) -> Self {
        Self([[point.x, point.x], [point.y, point.y]])
    }

    /// Add one actual native site, independently of its exact sampler image.
    pub(super) fn include_site(&mut self, point: Point) {
        for ([lower, upper], value) in self.0.iter_mut().zip([point.x, point.y]) {
            *lower = lower.min(value);
            *upper = upper.max(value);
        }
    }

    /// Enclose a rational position, visiting longitude/X before latitude/Y.
    pub(super) fn include_exact(&mut self, point: &[ExactRational; 2]) -> Result<()> {
        for ([lower, upper], coordinate) in self.0.iter_mut().zip(point) {
            let (lo, hi) = coordinate.outward_bounds()?;
            *lower = lower.min(lo);
            *upper = upper.max(hi);
        }
        Ok(())
    }

    /// Publish only a finite complete cover; callers retain unknown otherwise.
    pub(super) fn finish(self) -> Option<Bounds> {
        let [[minx, maxx], [miny, maxy]] = self.0;
        [minx, miny, maxx, maxy]
            .into_iter()
            .all(f64::is_finite)
            .then(|| Bounds::new_raw(minx, miny, maxx, maxy))
    }
}

/// Producer-issued interval borrowing the current proposal's source view.
///
/// Chord order is the same order used by mapped admission and refinement.
/// Directed limits are exact values of the retained sampler parameters;
/// Original RootIds and native/guard fractions are never interchangeable.
pub(in crate::geometry::space_conversion) struct SourceIntervalQuery<
    'proposal,
    P: RegionPosition = Point,
    Stage = RegionProposal,
> {
    proposal: &'proposal PreparedRegion<Stage, P>,
    chord: usize,
    span: usize,
    sampling: SpanSampling,
    directed: [SourceSampleParameter; 2],
}

impl<P: RegionPosition, Stage> Clone for SourceIntervalQuery<'_, P, Stage> {
    fn clone(&self) -> Self {
        Self {
            proposal: self.proposal,
            chord: self.chord,
            span: self.span,
            sampling: self.sampling,
            directed: self.directed.clone(),
        }
    }
}

/// A whole-interval enclosure borrowing both source proposal and actual request.
///
/// The initial coordinate-box provider is Cartesian-only. Domain, continuity,
/// order, regular-side transport and common assignment remain independent facts.
/// In particular, overlapping enclosures do not prove that source intervals meet.
pub(in crate::geometry::space_conversion) struct ScopedIntervalImage<
    'proposal,
    'map,
    P: RegionPosition = Point,
    Stage = RegionProposal,
> {
    /// Keep the originating proposal borrowed while this immutable bound is used,
    /// without retaining another copy of its sampler interval.
    source: std::marker::PhantomData<&'proposal PreparedRegion<Stage, P>>,
    coordinates: CoordinateBoxImage<'map>,
}

/// Borrow the selected plan without selecting another source or representation.
macro_rules! query_plan {
    ($query:expr, $plan:ident => $body:expr) => {
        match $query.proposal {
            PreparedRegion::Sites(_) => unreachable!("point-only proposals issue no intervals"),
            PreparedRegion::Planar($plan) => $body,
            PreparedRegion::PlanarView($plan) => $body,
            PreparedRegion::PlanarWindow($plan) => $body,
            PreparedRegion::ChartWindow($plan) => $body,
            PreparedRegion::SphericalWindow($plan) => $body,
            PreparedRegion::PlanarQuotient($plan) => $body,
            PreparedRegion::Chart($plan) => $body,
            PreparedRegion::ChartCut($plan) => $body,
            PreparedRegion::Spherical($plan) => $body,
            PreparedRegion::SphericalAtlas($plan) => $body,
        }
    };
}

impl<Stage, P: RegionPosition> PreparedRegion<Stage, P> {
    /// Lend source queries in the canonical current mapped-chord namespace.
    ///
    /// Point-only proposals issue no fake interval. The loans prevent consuming
    /// or replacing this proposal while image evidence is still in use.
    pub(in crate::geometry::space_conversion) fn source_interval_queries(
        &self,
    ) -> impl Iterator<Item = Result<SourceIntervalQuery<'_, P, Stage>>> {
        let mut chord_base = 0_usize;
        drawing(self)
            .into_iter()
            .flat_map(|(image, reference)| mapped_spans(image.span_images(), reference.roles()))
            .flat_map(move |(span, _, image)| {
                let base = chord_base;
                chord_base = chord_base.wrapping_add(image.samples.len().wrapping_sub(1));
                SpanQueries::new(self, span, image, base)
            })
    }
}

/// Merge retained logical cuts with sampled chords in one source-order pass.
///
/// Several named source intervals can belong to the same mapped chord. A cut
/// that emitted no vertex still narrows its next image query; it never becomes
/// a new chord ID or an original-root ID.
struct SpanQueries<'proposal, P: RegionPosition, Stage> {
    proposal: &'proposal PreparedRegion<Stage, P>,
    span: usize,
    sampling: SpanSampling,
    /// Remaining sampled right endpoints; a logical cut does not advance this tail.
    right_samples: &'proposal [SpanSample],
    events: &'proposal [ExactRational],
    forward: Result<bool>,
    left: SourceSampleParameter,
    chord: usize,
}

impl<'proposal, P: RegionPosition, Stage> SpanQueries<'proposal, P, Stage> {
    fn new(
        proposal: &'proposal PreparedRegion<Stage, P>,
        span: usize,
        image: &'proposal SpanImage,
        chord: usize,
    ) -> Self {
        let (first, right_samples) = image
            .samples
            .split_first()
            .expect("materialized source start");
        let last = right_samples.last().unwrap_or(first).parameter.parameter();
        let first = first.parameter.clone();
        Self {
            proposal,
            span,
            sampling: image.sampling,
            right_samples,
            events: &image.events,
            forward: first
                .parameter()
                .try_cmp(last)
                .map(std::cmp::Ordering::is_lt),
            left: first,
            chord,
        }
    }
}

impl<'proposal, P: RegionPosition, Stage> Iterator for SpanQueries<'proposal, P, Stage> {
    type Item = Result<SourceIntervalQuery<'proposal, P, Stage>>;

    fn next(&mut self) -> Option<Self::Item> {
        let (right, remaining) = self.right_samples.split_first()?;
        let result = self.next_interval(&right.parameter, remaining);
        if result.is_err() {
            self.right_samples = &[];
        }
        Some(result)
    }
}

impl<'proposal, P: RegionPosition, Stage> SpanQueries<'proposal, P, Stage> {
    /// A failed interval terminates this span without hiding its actual error.
    fn next_interval(
        &mut self,
        right: &SourceSampleParameter,
        remaining: &'proposal [SpanSample],
    ) -> Result<SourceIntervalQuery<'proposal, P, Stage>> {
        let forward = match &self.forward {
            Ok(forward) => *forward,
            Err(_) => {
                return match std::mem::replace(&mut self.forward, Ok(true)) {
                    Err(error) => Err(error),
                    Ok(_) => unreachable!(),
                };
            },
        };
        let mut end = right.clone();
        while let Some((event, rest)) = if forward {
            self.events.split_first()
        } else {
            self.events.split_last()
        } {
            let past = if forward {
                event.try_cmp(self.left.parameter())?.is_le()
            } else {
                event.try_cmp(self.left.parameter())?.is_ge()
            };
            if past {
                self.events = rest;
                continue;
            }
            let inside = if forward {
                event.try_cmp(right.parameter())?.is_lt()
            } else {
                event.try_cmp(right.parameter())?.is_gt()
            };
            if inside {
                end = SourceSampleParameter::numerical(event.clone());
                self.events = rest;
            }
            break;
        }
        let output = SourceIntervalQuery {
            proposal: self.proposal,
            chord: self.chord,
            span: self.span,
            sampling: self.sampling,
            directed: [self.left.clone(), end.clone()],
        };
        self.left = end;
        if &self.left == right {
            self.right_samples = remaining;
            self.chord = self.chord.wrapping_add(1);
        }
        Ok(output)
    }
}

impl<'proposal, P: RegionPosition, Stage> SourceIntervalQuery<'proposal, P, Stage> {
    /// Current mapped chord, never an original-root or native-span ID.
    ///
    /// Logical cuts can issue several source queries for this same chord.
    pub(in crate::geometry::space_conversion) const fn mapped_chord(&self) -> usize {
        self.chord
    }

    /// Directed limits in this borrowed query's declared source sampler.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion) fn directed_parameters(&self) -> [ExactRational; 2] {
        query_parameters(self)
    }

    /// Descend within this source interval while preserving genuine outer events.
    pub(in crate::geometry::space_conversion) fn restrict(
        &self,
        directed: [ExactRational; 2],
    ) -> Result<Self> {
        let outer = query_parameters(self);
        let [outer_first, outer_last] = &outer;
        let order = outer_first.try_cmp(outer_last)?;
        let (lower, upper) = if order.is_gt() {
            (outer_last, outer_first)
        } else {
            (outer_first, outer_last)
        };
        let [first, last] = &directed;
        let direction = first.try_cmp(last)?;
        if first.try_cmp(lower)?.is_lt()
            || first.try_cmp(upper)?.is_gt()
            || last.try_cmp(lower)?.is_lt()
            || last.try_cmp(upper)?.is_gt()
            || !direction.is_eq() && direction != order
        {
            return Err(crate::geometry::GeometryErrorKind::message(
                "a source subinterval must stay inside its issued directed interval",
            ));
        }
        let parameter = |value: ExactRational| -> Result<SourceSampleParameter> {
            for (event, limit) in self.directed.iter().zip(&outer) {
                if value.try_cmp(limit)?.is_eq() {
                    return Ok(event.clone());
                }
            }
            Ok(SourceSampleParameter::numerical(value))
        };
        let [first, last] = directed;
        Ok(Self {
            proposal: self.proposal,
            chord: self.chord,
            span: self.span,
            sampling: self.sampling,
            directed: [parameter(first)?, parameter(last)?],
        })
    }

    /// Split source evidence without adding a target vertex or mapped chord.
    pub(in crate::geometry::space_conversion) fn split_at(
        &self,
        parameter: &ExactRational,
    ) -> Result<[Self; 2]> {
        let [first, last] = query_parameters(self);
        Ok([
            self.restrict([first, parameter.clone()])?,
            self.restrict([parameter.clone(), last])?,
        ])
    }

    /// Descend through the same native sampler at its interval midpoint.
    pub(in crate::geometry::space_conversion) fn bisect(&self) -> Result<[Self; 2]> {
        let [first, last] = query_parameters(self);
        self.split_at(
            &first
                .try_add(&last)?
                .try_product(&ExactRational::from_f64(0.5))?,
        )
    }

    /// Complete source-coordinate cover, independent of target representation.
    ///
    /// This borrows the SAME original/native/guard interval owner and includes
    /// genuine event recipes and directed one-sided uncertainty. It performs no
    /// target execution and does not infer a coordinate box from angular ends.
    pub(in crate::geometry::space_conversion) fn source_coordinate_cover(
        &self,
    ) -> Result<Option<Bounds>> {
        query_plan!(self, plan => interval_source_cover(plan, self).map(|cover| cover.map(|(bounds, _)| bounds)))
    }

    /// Enclose every finite successful image of the entire named source interval.
    ///
    /// A source owner may provide a coarser complete native-carrier cover.
    /// Unavailable source covers, target banks/directions or fixed-operation
    /// ranges return None. The caller retains this same named query for descent;
    /// no cloned query or source obligation is transferred into the result.
    /// No sampled stations become a whole-interval proof.
    /// Encountered native execution/grid/domain failures propagate unchanged.
    pub(in crate::geometry::space_conversion) fn coordinate_image<'map>(
        &self,
        coordinates: &'map SpaceCoordinateRequest<'_>,
    ) -> Result<Option<ScopedIntervalImage<'proposal, 'map, P, Stage>>> {
        if !P::NATIVE_WORLD_BOUNDS
            || !drawing(self.proposal)
                .expect("an issued source interval has its image")
                .0
                .native_world_frame
            || !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
        {
            return Ok(None);
        }
        let image = query_plan!(self, plan => interval_image(plan, self, coordinates))?;
        Ok(image.map(|image| ScopedIntervalImage {
            source: std::marker::PhantomData,
            coordinates: image,
        }))
    }
}

impl<'map, P: RegionPosition, Stage> ScopedIntervalImage<'_, 'map, P, Stage> {
    /// Declared Cartesian output enclosure and its independent optional facts.
    pub(in crate::geometry::space_conversion) const fn coordinate_box(
        &self,
    ) -> &CoordinateBoxImage<'map> {
        &self.coordinates
    }
}

/// Shared image/reference payloads retain their owner despite differing sources.
const fn drawing<Stage, P: RegionPosition>(
    proposal: &PreparedRegion<Stage, P>,
) -> Option<(&RegionImage<P>, &RegionReference)> {
    macro_rules! drawing {
        ($plan:expr) => {
            Some((&$plan.assignment.image, &$plan.assignment.reference))
        };
    }
    match proposal {
        PreparedRegion::Sites(_) => None,
        PreparedRegion::Planar(plan) => drawing!(plan),
        PreparedRegion::PlanarView(plan) => drawing!(plan),
        PreparedRegion::PlanarWindow(plan) => drawing!(plan),
        PreparedRegion::ChartWindow(plan) => drawing!(plan),
        PreparedRegion::SphericalWindow(plan) => drawing!(plan),
        PreparedRegion::PlanarQuotient(plan) => drawing!(plan),
        PreparedRegion::Chart(plan) => drawing!(plan),
        PreparedRegion::ChartCut(plan) => drawing!(plan),
        PreparedRegion::Spherical(plan) => drawing!(plan),
        PreparedRegion::SphericalAtlas(plan) => drawing!(plan),
    }
}

/// Borrow exact placement only; endpoint evaluation retains its own recipe.
fn query_parameter(limit: &SourceSampleParameter) -> ExactRational {
    limit.parameter().clone()
}

fn query_parameters<P: RegionPosition, Stage>(
    query: &SourceIntervalQuery<'_, P, Stage>,
) -> [ExactRational; 2] {
    query.directed.each_ref().map(query_parameter)
}

fn query_endpoint<C: RegionSource, P: RegionPosition, Stage>(
    plan: &RegionPlan<C, Stage, P>,
    query: &SourceIntervalQuery<'_, P, Stage>,
    limit: &SourceSampleParameter,
) -> Result<[ExactRational; 2]> {
    plan.assignment
        .complex
        .parameter_sampler(query.span, query.sampling, limit)
        .sample_exact_xy()
}

/// Exact source lineage and the ordinary record spelling of this same end.
fn query_endpoint_record<C: RegionSource, P: RegionPosition, Stage>(
    plan: &RegionPlan<C, Stage, P>,
    query: &SourceIntervalQuery<'_, P, Stage>,
    limit: &SourceSampleParameter,
) -> Result<([ExactRational; 2], Point)> {
    let exact = query_endpoint(plan, query, limit)?;
    let native = plan
        .assignment
        .complex
        .parameter_sampler(query.span, query.sampling, limit)
        .sample_xy()?;
    Ok((exact, native))
}

fn interval_source_cover<C: RegionSource, P: RegionPosition, Stage>(
    plan: &RegionPlan<C, Stage, P>,
    query: &SourceIntervalQuery<'_, P, Stage>,
) -> Result<Option<(Bounds, Point)>> {
    let dart = try_forward_dart(query.span)?;
    let Some(mut cover) = plan.assignment.complex.source_interval_coordinate_cover(
        dart,
        query.sampling,
        query.directed.each_ref(),
    )?
    else {
        return Ok(None);
    };
    let ends = [
        query_endpoint_record(plan, query, &query.directed[0])?,
        query_endpoint_record(plan, query, &query.directed[1])?,
    ];
    for (exact, native) in &ends {
        let Some(endpoint) = source_curve::finite_box([
            endpoint_range(native.x, &exact[0])?,
            endpoint_range(native.y, &exact[1])?,
        ]) else {
            return Ok(None);
        };
        cover = Bounds::new_raw(
            cover.minx().min(endpoint.minx()),
            cover.miny().min(endpoint.miny()),
            cover.maxx().max(endpoint.maxx()),
            cover.maxy().max(endpoint.maxy()),
        );
    }
    Ok(Some((cover, ends[0].1)))
}

fn interval_image<'map, C: RegionSource, P: RegionPosition, Stage>(
    plan: &RegionPlan<C, Stage, P>,
    query: &SourceIntervalQuery<'_, P, Stage>,
    coordinates: &'map SpaceCoordinateRequest<'_>,
) -> Result<Option<CoordinateBoxImage<'map>>> {
    match interval_source_cover(plan, query)? {
        Some((cover, seed)) => coordinates.coordinate_box_image(cover, seed),
        None => Ok(None),
    }
}

/// Interval-local source positions for the admitted straight carrier owners.
///
/// Endpoint boxes include both actual working sites and retained exact sites.
/// This covers ordinary native observations and the Cartesian exact-source
/// conditioning hook without changing either sampler or its field provenance.
pub(super) fn straight_interval_cover(
    source: &impl RegionSource,
    dart: u32,
    sampling: SpanSampling,
    parameters: [&ExactRational; 2],
    longitude: Option<crate::geographic::PeriodicAxis>,
) -> Result<Option<Bounds>> {
    let carrier = StraightCarrier::new(source, dart)?;
    let fallback = || source.native_span_coordinate_cover(dart);
    let mut output: Option<[Interval; 2]> = None;
    let mut include = |fraction: Interval| {
        let [x, y] = carrier.position(fraction);
        output = Some(output.map_or([x, y], |[prior_x, prior_y]| {
            [hull(prior_x, x), hull(prior_y, y)]
        }));
    };
    match sampling {
        SpanSampling::Original(root) => {
            let original = source
                .source_catalog()
                .source_root(root)
                .expect("the current sampler retains its original root");
            let curve = SourceCurve::<GeodesicMetric>::from_root(original, None)?;
            let Some(boxes) = curve.coordinate_bounds(parameters)? else {
                return fallback();
            };
            for bounds in boxes {
                let mut point = [
                    Interval::from_bounds(bounds.minx(), bounds.maxx()),
                    Interval::from_bounds(bounds.miny(), bounds.maxy()),
                ];
                if let Some(axis) = longitude {
                    if bounds.maxx() - bounds.minx() >= axis.half_period() {
                        return fallback();
                    }
                    let reference = carrier.longitude_reference;
                    let alias = |value| {
                        axis.nearest_longitude_alias(reference, value)
                            .map_err(|error| {
                                crate::geometry::GeometryErrorKind::message(error.to_string())
                            })
                    };
                    let first = alias(bounds.minx())?;
                    let last = alias(bounds.maxx())?;
                    if first > last {
                        return fallback();
                    }
                    point[0] = Interval::from_bounds(first, last);
                }
                include(projected_fraction_range(carrier.ends, point));
            }
        },
        SpanSampling::Native | SpanSampling::Guard => {
            include(parameter_interval(parameters)?);
        },
    }
    Ok(output.and_then(source_curve::finite_box))
}

/// Enclose an exact-affine sampler and its retained literal endpoint witnesses.
///
/// This applies only to owners whose native stations use rational interpolation
/// followed by rounding. Their exact interval hull already bounds every station;
/// adding the generic floating-interpolation allowance can cross a literal
/// source-sheet boundary which the sampler itself never crosses.
pub(super) fn exact_straight_interval_cover(
    source: &impl RegionSource,
    dart: u32,
    parameters: [&ExactRational; 2],
) -> Result<Option<Bounds>> {
    let nodes = source.dart_nodes(dart);
    let mut cover = OutwardXYBounds::empty();
    for parameter in parameters {
        cover.include_exact(&source.sample_native_fraction(dart, parameter)?)?;
        // A certified endpoint assignment may differ from nearest rounding.
        // Retain that actual source witness when this interval uses the endpoint.
        let endpoint = if parameter.is_zero() {
            Some(nodes[0])
        } else if parameter.is_one() {
            Some(nodes[1])
        } else {
            None
        };
        if let Some(node) = endpoint {
            cover.include_site(source.source_site(node)?);
        }
    }
    Ok(cover.finish())
}

/// Native/exact endpoint agreement and affine source interpolation, prepared once.
struct StraightCarrier {
    ends: [[Interval; 2]; 2],
    constant: [bool; 2],
    longitude_reference: f64,
}

impl StraightCarrier {
    #[expect(
        clippy::float_cmp,
        reason = "constant native source axes bypass interpolation"
    )]
    fn new(source: &impl RegionSource, dart: u32) -> Result<Self> {
        let nodes = source.dart_nodes(dart);
        let [a, b] = [source.source_site(nodes[0])?, source.source_site(nodes[1])?];
        let exact = [
            source.source_exact_site(nodes[0])?,
            source.source_exact_site(nodes[1])?,
        ];
        Ok(Self {
            ends: [
                [
                    endpoint_range(a.x, &exact[0][0])?,
                    endpoint_range(a.y, &exact[0][1])?,
                ],
                [
                    endpoint_range(b.x, &exact[1][0])?,
                    endpoint_range(b.y, &exact[1][1])?,
                ],
            ],
            constant: [
                a.x == b.x && exact[0][0] == exact[1][0],
                a.y == b.y && exact[0][1] == exact[1][1],
            ],
            longitude_reference: a.x.midpoint(b.x),
        })
    }

    fn position(&self, fraction: Interval) -> [Interval; 2] {
        let [[ax, ay], [bx, by]] = self.ends;
        let [constant_x, constant_y] = self.constant;
        let position = |constant: bool, [start, end]: [Interval; 2]| {
            if constant {
                start
            } else {
                source_curve::convex_coordinate_range([start, end], fraction)
            }
        };
        [
            position(constant_x, [ax, bx]),
            position(constant_y, [ay, by]),
        ]
    }
}

/// Cover projection of COMPLETE native-source positions onto a straight view.
///
/// This is the same carrier owner used above. The supplied box already belongs
/// to the parent's native sampler frame, including any source-sheet lift.
pub(super) fn projected_straight_cover(
    source: &impl RegionSource,
    dart: u32,
    positions: Bounds,
) -> Result<Option<Bounds>> {
    let carrier = StraightCarrier::new(source, dart)?;
    let fraction = projected_fraction_range(carrier.ends, [
        Interval::from_bounds(positions.minx(), positions.maxx()),
        Interval::from_bounds(positions.miny(), positions.maxy()),
    ]);
    Ok(source_curve::finite_box(carrier.position(fraction)))
}

fn endpoint_range(native: f64, exact: &ExactRational) -> Result<Interval> {
    let rounded = exact.round()?;
    let ordering = ExactRational::from_f64(rounded).try_cmp(exact)?;
    let lower = if ordering.is_gt() {
        rounded.next_down()
    } else {
        rounded
    };
    let upper = if ordering.is_lt() {
        rounded.next_up()
    } else {
        rounded
    };
    Ok(Interval::from_bounds(lower.min(native), upper.max(native)))
}

/// Enclose both the floating filter ratio and the exact projection fallback.
fn projected_fraction_range(
    [[ax, ay], [bx, by]]: [[Interval; 2]; 2],
    [x, y]: [Interval; 2],
) -> Interval {
    let (dx, dy) = (bx.sub(ax), by.sub(ay));
    let square = |value: Interval| {
        let squared = value.mul(value);
        Interval::from_bounds(
            if value.contains_zero() {
                0.0
            } else {
                squared.lower().max(0.0)
            },
            squared.upper(),
        )
    };
    let denominator = square(dx).add(square(dy));
    if denominator.lower() <= 0.0 {
        return Interval::from_bounds(0.0, 1.0);
    }
    let numerator = x.sub(ax).mul(dx).add(y.sub(ay).mul(dy));
    let fraction = numerator.div(denominator);
    Interval::from_bounds(
        fraction.lower().clamp(0.0, 1.0),
        fraction.upper().clamp(0.0, 1.0),
    )
}

const fn hull(a: Interval, b: Interval) -> Interval {
    Interval::from_bounds(a.lower().min(b.lower()), a.upper().max(b.upper()))
}

/// Cover the complete straight carrier and its working interpolation.
///
/// The source construction's exact sites lie within two outward steps of its
/// admitted native coordinates. The convex interpolation likewise stays in
/// this expanded endpoint range; no geographic-arc endpoint inference is made.
/// At finite extrema, check the actual exact endpoint hull before limiting
/// working-coordinate padding to the finite native range. An exact endpoint
/// beyond that range remains unavailable rather than being silently clamped.
pub(super) fn cartesian_carrier_cover(
    source: &impl RegionSource,
    dart: u32,
) -> Result<Option<Bounds>> {
    let nodes = source.span_nodes((dart / 2) as usize);
    let [a, b] = nodes.map(|node| source.source_site(node));
    let [a, b] = [a?, b?];
    if ![a.x, a.y, b.x, b.y].into_iter().all(f64::is_finite) {
        return Ok(None);
    }
    let mut limits = [
        a.x.min(b.x).next_down().next_down(),
        a.y.min(b.y).next_down().next_down(),
        a.x.max(b.x).next_up().next_up(),
        a.y.max(b.y).next_up().next_up(),
    ];
    if !limits.into_iter().all(f64::is_finite) {
        for node in nodes {
            for coordinate in source.source_exact_site(node)? {
                let (lower, upper) = coordinate.outward_bounds()?;
                if !lower.is_finite() || !upper.is_finite() {
                    return Ok(None);
                }
            }
        }
        // Exact straight interpolation stays in the now-checked finite hull.
        // Finite working samples cannot cross the native representable extrema;
        // their two-step rounding allowance still applies on every other side.
        for limit in &mut limits {
            *limit = limit.clamp(-f64::MAX, f64::MAX);
        }
    }
    Ok(Some(Bounds::new_raw(
        limits[0], limits[1], limits[2], limits[3],
    )))
}

#[cfg(test)]
mod tests {
    use super::super::{FieldDemand, MappedRegion, RegionAssignment, RegionGeometry};
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::Frame;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::space::Space;
    use crate::geometry::space_conversion::SpaceShapeTransform;
    use crate::geometry::{ExpansionBudget, SourceArcContext};

    #[rstest::rstest]
    #[case::positive(f64::MAX)]
    #[case::negative(-f64::MAX)]
    fn cartesian_carrier_cover_preserves_finite_extrema(#[case] x: f64) {
        let shape = crate::io::parse_wkt(&format!("LINESTRING({x} 0,{x} 1)")).unwrap();
        let original = crate::geometry::OriginalSource::build_rows(
            crate::geometry::TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "finite source carrier"),
        )
        .unwrap();
        let crate::geometry::OriginalSource::Planar(source) = original else {
            unreachable!()
        };
        assert_eq!(source.span_count(), 1);
        let cover = source
            .native_span_coordinate_cover(0)
            .unwrap()
            .expect("finite exact source endpoints retain a finite carrier cover");
        assert!(cover.minx().is_finite() && cover.maxx().is_finite());
        assert!(cover.minx() <= x && x <= cover.maxx());
        for parameter in [0.0, 0.5, 1.0] {
            let point = source.sample_native(0, parameter).unwrap();
            assert!(cover.minx() <= point.x && point.x <= cover.maxx());
            assert!(cover.miny() <= point.y && point.y <= cover.maxy());
        }
    }

    #[test]
    fn cartesian_carrier_cover_does_not_clamp_a_virtual_guard() {
        let shape = crate::io::parse_wkt(&format!("LINESTRING({0} 0,{0} 1)", f64::MAX)).unwrap();
        let original = crate::geometry::OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "virtual source guard"),
        )
        .unwrap();
        let crate::geometry::OriginalSource::Planar(source) = original else {
            unreachable!()
        };
        let maximum = ExactRational::from_f64(f64::MAX);
        let virtual_edge = maximum
            .try_add(
                &maximum
                    .try_subtract(&ExactRational::from_f64(f64::MAX.next_down()))
                    .unwrap()
                    .try_product(&ExactRational::from_f64(0.25))
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(virtual_edge.round().unwrap(), f64::MAX);
        let selection = source.row_selection(0).unwrap();
        let window = super::super::window::WindowSource::build_exact_window(
            source,
            [
                ExactRational::from_f64(f64::MAX.next_down()),
                ExactRational::from_f64(-1.0),
                virtual_edge,
                ExactRational::from_f64(2.0),
            ],
            &selection,
        )
        .unwrap();
        let mut virtual_guards = 0;
        for span in 0..window.span_count() {
            let mut outside = false;
            for node in window.span_nodes(span) {
                outside |= window.source_exact_site(node).unwrap()[0]
                    .try_cmp(&maximum)
                    .unwrap()
                    .is_gt();
            }
            if outside {
                virtual_guards += 1;
                assert!(
                    window
                        .native_span_coordinate_cover((span as u32).wrapping_mul(2))
                        .unwrap()
                        .is_none(),
                    "a finite native witness cannot certify its out-of-range exact guard"
                );
            }
        }
        assert!(virtual_guards > 0);
    }

    #[test]
    fn interval_image_retains_the_original_sampler_and_current_drawing() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("LINESTRING(0 0,2 0)").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let original = retained.original().unwrap().clone();
        let context = SourceArcContext::cartesian();
        let mut work = ExpansionBudget::new("to_space", "generated records");
        transform
            .coordinates
            .with_request(|held| {
                let proposal = super::super::prepare_region(
                    input.axes(),
                    original,
                    held,
                    &context,
                    transform.precision()?,
                    &super::super::super::RequestedImage::Whole,
                    FieldDemand::NodeAttributes,
                    &mut work,
                )?;
                let mut queries = proposal.source_interval_queries();
                let query = queries
                    .next()
                    .expect("the selected source line owns one interval")?;
                assert!(queries.next().is_none());
                assert_eq!(query.mapped_chord(), 0);
                assert!(!matches!(query.sampling, SpanSampling::Guard));
                let middle = query.directed[0].between(&query.directed[1], 0.5)?;
                assert_eq!(
                    query_plan!(&query, plan => query_endpoint(plan, &query, &middle))?,
                    [ExactRational::one(), ExactRational::zero()],
                    "the issued sampler retains the original line's interior, independently of its clock kind",
                );
                let parameters = query_parameters(&query);
                assert_ne!(parameters[0], parameters[1]);
                assert!(
                    parameters
                        .iter()
                        .all(|value| value.is_zero() || value.is_one())
                );
                let Some(image) = query.coordinate_image(held)? else {
                    panic!("the Cartesian source owner covers its complete straight carrier");
                };
                let bounds = image.coordinate_box();
                assert!(bounds.image[0].lower() <= 0.0 && bounds.image[0].upper() >= 2.0);
                assert!(bounds.image[1].contains_zero());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn native_world_boxes_do_not_bound_conditioned_point_storage() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("LINESTRING(10 0,20 0)").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let original = retained.original().unwrap().clone();
        let context = SourceArcContext::cartesian();
        let mut work = ExpansionBudget::new("to_space", "frame control");
        let precision = super::super::super::ConversionPrecision::Tile(Box::new(
            crate::geometry::TileGrid::custom([10.0, -1.0, 20.0, 1.0], 256).unwrap(),
        ));
        transform
            .coordinates
            .with_request(|held| {
                let proposal = super::super::prepare_region(
                    input.axes(),
                    original,
                    held,
                    &context,
                    &precision,
                    &super::super::super::RequestedImage::Whole,
                    FieldDemand::NodeAttributes,
                    &mut work,
                )?;
                let image = drawing(&proposal).unwrap().0;
                assert!(
                    image.points().iter().any(|point| point.x < 10.0)
                        && image.points().iter().any(|point| point.x > 20.0),
                    "native Point storage here contains conditioned tile coordinates",
                );
                let query = proposal.source_interval_queries().next().unwrap()?;
                assert!(query.source_coordinate_cover()?.is_some());
                assert!(query.coordinate_image(held)?.is_none());
                let limits = query.directed_parameters();
                let [first, second] = query.bisect()?;
                assert_eq!(first.directed_parameters()[0], limits[0]);
                assert_eq!(second.directed_parameters()[1], limits[1]);
                assert_eq!(first.mapped_chord(), query.mapped_chord());
                assert_eq!(second.mapped_chord(), query.mapped_chord());
                assert!(first.coordinate_image(held)?.is_none());
                assert!(
                    second.coordinate_image(held)?.is_none(),
                    "unavailable bounds leave the same named source children, not disjointness"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn logical_cuts_narrow_source_images_without_creating_mapped_chords() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("LINESTRING(0 0,4 0)").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let original = retained.original().unwrap().clone();
        let context = SourceArcContext::cartesian();
        let mut work = ExpansionBudget::new("to_space", "generated records");
        transform
            .coordinates
            .with_request(|held| {
                let proposal = super::super::prepare_region(
                    input.axes(),
                    original,
                    held,
                    &context,
                    transform.precision()?,
                    &super::super::super::RequestedImage::Whole,
                    FieldDemand::NodeAttributes,
                    &mut work,
                )?;
                let PreparedRegion::Planar(plan) = proposal else {
                    panic!("the Cartesian source retains its own native mapper");
                };
                let mut mapped = MappedRegion::resume(
                    plan.assignment.image,
                    &plan.assignment.complex,
                    plan.assignment.paths.as_ref(),
                    Some(&plan.assignment.recipients),
                    RegionGeometry::operation(held, None),
                    &context,
                    transform.precision()?,
                    &mut work,
                );
                let progress =
                    mapped.add_primitive_events(0, [0.25, 0.5].map(ExactRational::from_f64))?;
                assert!(progress.advanced());
                assert!(!progress.geometry_changed());
                let image = mapped.suspend();
                let proposal = PreparedRegion::Planar(RegionPlan {
                    assignment: RegionAssignment {
                        image,
                        ..plan.assignment
                    },
                    phase: plan.phase,
                });
                let queries = proposal
                    .source_interval_queries()
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(
                    queries.len(),
                    3,
                    "retained cuts partition the current source interval"
                );
                assert!(queries.iter().all(|query| query.mapped_chord() == 0));
                let query = queries
                    .into_iter()
                    .find(|query| {
                        let limits = query_parameters(query);
                        limits.contains(&ExactRational::from_f64(0.25))
                            && limits.contains(&ExactRational::from_f64(0.5))
                    })
                    .expect("the named quarter-to-half original-source interval");
                let Some(image) = query.coordinate_image(held)? else {
                    panic!("the same source sampler supplies its interval-local cover");
                };
                let x = image.coordinate_box().image[0];
                assert!(x.lower() <= 1.0 && x.upper() >= 2.0);
                assert!(
                    x.lower() > 0.5 && x.upper() < 2.5,
                    "the child interval must not retain the original whole-carrier box"
                );
                Ok(())
            })
            .unwrap();
    }
    /// Read the genuine current endpoint recipes for a borrowed interval control.
    fn endpoint_samples<P: RegionPosition, Stage>(
        query: &SourceIntervalQuery<'_, P, Stage>,
    ) -> Result<[[ExactRational; 2]; 2]> {
        query_plan!(query, plan => Ok([
            query_endpoint(plan, query, &query.directed[0])?,
            query_endpoint(plan, query, &query.directed[1])?,
        ]))
    }

    #[test]
    fn source_subdivision_preserves_exact_window_events_without_target_vertices() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("LINESTRING(0 0,3 1)").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let original = retained.original().unwrap().clone();
        let context = SourceArcContext::cartesian();
        let mut work = ExpansionBudget::new("to_space", "source restriction control");
        transform
            .coordinates
            .with_request(|held| {
                let proposal = super::super::prepare_windows(
                    original,
                    &[Bounds::new_raw(1.0, -1.0, 2.0, 2.0)],
                    input.axes(),
                    held,
                    &context,
                    transform.precision()?,
                    &super::super::super::RequestedImage::Whole,
                    FieldDemand::NodeAttributes,
                    &mut work,
                )?;
                let query = proposal.source_interval_queries().next().unwrap()?;
                let third = ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?;
                let two_thirds = third.try_product(&ExactRational::from_f64(2.0))?;
                let limits = query.directed_parameters();
                assert!(limits.contains(&third) && limits.contains(&two_thirds));
                for (parameter, point) in limits.iter().zip(endpoint_samples(&query)?) {
                    assert_eq!(
                        point,
                        [
                            parameter.try_product(&ExactRational::from_f64(3.0))?,
                            parameter.clone(),
                        ],
                        "a native window event retains x=1,y=1/3 before source narrowing",
                    );
                }
                let forward = limits[0].try_cmp(&limits[1])?.is_lt();
                let [first, second] = query.bisect()?;
                assert_eq!(first.mapped_chord(), query.mapped_chord());
                assert_eq!(second.mapped_chord(), query.mapped_chord());
                let half = ExactRational::from_f64(0.5);
                assert_eq!(first.directed_parameters()[1], half);
                assert_eq!(second.directed_parameters()[0], half);
                assert_eq!(endpoint_samples(&first)?[1], [
                    ExactRational::from_f64(1.5),
                    half
                ],);
                assert_eq!(endpoint_samples(&second)?[0], endpoint_samples(&first)?[1]);
                let Some(image) = first.coordinate_image(held)? else {
                    panic!("the same straight source owner tightens a borrowed subinterval");
                };
                let x = image.coordinate_box().image[0];
                if forward {
                    assert!(x.lower() <= 1.0 && x.upper() >= 1.5 && x.upper() < 1.75);
                } else {
                    assert!(x.lower() <= 1.5 && x.upper() >= 2.0 && x.lower() > 1.25);
                }
                let numerical = third.try_add(&ExactRational::from_f64(2_f64.powi(-70)))?;
                assert_eq!(numerical.round()?, third.round()?);
                let subquery = if forward {
                    query.restrict([numerical.clone(), two_thirds])?
                } else {
                    query.restrict([two_thirds, numerical.clone()])?
                };
                let numerical_end = usize::from(!forward);
                assert_eq!(
                    endpoint_samples(&subquery)?[numerical_end][1],
                    numerical,
                    "a new rational limit is not converted to the event whose RN label it shares",
                );
                assert_ne!(numerical, third);
                assert_eq!(
                    proposal
                        .source_interval_queries()
                        .collect::<Result<Vec<_>>>()?
                        .len(),
                    1
                );
                Ok(())
            })
            .unwrap();
    }
}
