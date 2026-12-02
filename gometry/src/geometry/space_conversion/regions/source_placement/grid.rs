//! Source-owned straight input laws and their current per-use grid loans.
//!
//! Angular branch readback is not raw-sheet affinity. Native owners declare their
//! actual evaluator; this owner retains its affine interior, checks literal
//! exceptions and current-sheet lifts, and keeps endpoint positioning separate.

use std::borrow::Cow;

use super::*;
use crate::geographic::retained_exact::edges::retained_edge_displacement;
use crate::geometry::graph::try_forward_dart;
use crate::geometry::ordinates::RootSourceData;
use crate::geometry::segments::projection::project_rational_line;
use crate::geometry::space_conversion::regions::sampling::{
    GeometryCarrierKey, GeometryUseIdentity, SourcePositionBounds, SourcePositioning,
    SourcePositioningEnclosure, source_position_bounds,
};

/// Source-only action for one authentic carrier on the requested recipe interval.
#[expect(
    clippy::large_enum_variant,
    reason = "the interval visitor immediately consumes the straight input and its two authentic endpoint observations; no heap staging is needed"
)]
pub(in crate::geometry::space_conversion) enum SourceGridInterval {
    /// Complete straight input law; endpoint observations retain their own status.
    Straight(SourceGridSegment),
    /// A genuine source-issued intervening station, not an exact grid inverse.
    Split(SourceSampleParameter),
    /// Required sheet, evaluator or complete positioning is not established.
    Unresolved,
}

/// Complete affine source-model input between the named recipes.
///
/// Scalar evaluation floors and genuine Event inputs remain with `endpoints`.
/// Literal exceptions must lie on this segment; no connector to an unrelated
/// source sheet is invented. Fractions nominate source stations through the
/// existing interval owner, never exact grid intersections or field parameters.
pub(in crate::geometry::space_conversion) struct SourceGridSegment {
    points: [[ExactRational; 2]; 2],
    endpoints: [GridEndpoint; 2],
}

impl SourceGridSegment {
    /// Directed source-sheet segment for native grid-stencil nomination.
    pub(in crate::geometry::space_conversion::regions) const fn points(
        &self,
    ) -> &[[ExactRational; 2]; 2] {
        &self.points
    }

    /// The same authentic endpoint inputs and positioning, not new executions.
    pub(in crate::geometry::space_conversion::regions) const fn endpoints(
        &self,
    ) -> &[GridEndpoint; 2] {
        &self.endpoints
    }
}

/// Positioning provenance retained while the original sampler is borrowed.
#[derive(Clone, Copy)]
enum PositionKind {
    Native,
    OneSided,
}

/// Operation-local copy of a genuine endpoint observation and its source bounds.
///
/// This lends the already supplied input, not an immutable evaluator recipe or
/// permission to execute the coordinate operation again.
pub(in crate::geometry::space_conversion::regions) struct GridEndpoint {
    identity: GeometryUseIdentity,
    point: [ExactRational; 2],
    bounds: Option<SourcePositionBounds>,
    kind: PositionKind,
}

impl GridEndpoint {
    /// Capture one authentic leaf without replacing missing positioning by zero.
    pub(in crate::geometry::space_conversion::regions) fn observe(
        sampler: &dyn SourceSiteSampler,
    ) -> Result<Self> {
        Ok(Self {
            identity: sampler.geometry_use_identity(),
            point: sampler.sample_exact_xy()?,
            bounds: source_position_bounds(sampler)?,
            kind: match sampler.positioning() {
                SourcePositioning::Native => PositionKind::Native,
                SourcePositioning::OneSided(_) => PositionKind::OneSided,
            },
        })
    }

    /// The existing current-span traversal key of this actual endpoint input.
    pub(in crate::geometry::space_conversion::regions) const fn carrier(
        &self,
    ) -> Option<GeometryCarrierKey> {
        self.identity.carrier_key()
    }
}

impl SourceSiteSampler for GridEndpoint {
    fn sample_xy(&self) -> Result<Point> {
        Ok(Point::new_raw_xy(
            self.point[0].round()?,
            self.point[1].round()?,
        ))
    }
    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        Ok(self.point.clone())
    }
    fn geometry_use_identity(&self) -> GeometryUseIdentity {
        self.identity
    }
    fn positioning(&self) -> SourcePositioning<'_> {
        match self.kind {
            PositionKind::Native => SourcePositioning::Native,
            PositionKind::OneSided => SourcePositioning::OneSided(self),
        }
    }
}

impl SourcePositioningEnclosure for GridEndpoint {
    fn source_bounds(&self) -> Result<Option<SourcePositionBounds>> {
        Ok(self.bounds.clone())
    }
}

/// A native owner's actual evaluator, not an inference from endpoint coordinates.
#[derive(Clone)]
pub(in crate::geometry::space_conversion) enum SourceGridCurve {
    /// Literal coordinate interpolation owned by a straight restriction.
    Literal([[ExactRational; 2]; 2]),
    /// Retained Chart evaluation with its independently stored literal endpoints.
    Chart {
        /// Literal source XY spellings, including full-root endpoint aliases.
        source: [Point; 2],
        /// Admitted angular branch; it does not alone establish raw-sheet affinity.
        edge: crate::crs::ChartEdge,
    },
}

/// The same per-input rule used by the bank's canonical parameter sampler.
#[expect(
    clippy::large_enum_variant,
    reason = "classification is local and consumes both approach endpoints without extra allocation"
)]
pub(in crate::geometry::space_conversion::regions) enum InputLaw<'curve> {
    Ordinary,
    /// Native alignment reads the representative's original, then this sheet.
    Aligned(&'curve SourceGridCurve),
    /// An approach interpolates its own endpoints, or projects aligned geometry.
    Approach {
        /// The actual guard inputs, independently of logical window coordinates.
        points: [[ExactRational; 2]; 2],
        /// Geometry read from the selected original before guard projection.
        aligned: Option<&'curve SourceGridCurve>,
    },
}

impl SourceGridCurve {
    /// Declare the native Chart evaluator with its admitted retained branch.
    pub(in crate::geometry::space_conversion::regions) fn chart(
        source: [Point; 2],
        frame: crate::geographic::GeographicFrame,
        longitude: Option<crate::geographic::RetainedChartDisplacement>,
    ) -> Result<Self> {
        let source = source.map(Point::to_xy);
        let edge = if let Some(longitude) = longitude {
            crate::crs::ChartEdge::from_retained(source[0], source[1], frame, longitude)?
        } else {
            crate::crs::ChartEdge::new(source[0], source[1], frame)?
        };
        Ok(Self::Chart { source, edge })
    }

    fn from_root(root: RootSourceData<'_>) -> Result<Option<Self>> {
        Ok(match root {
            RootSourceData::Point(point) => {
                let point = [point.x, point.y].map(ExactRational::from_f64);
                Some(Self::Literal([point.clone(), point]))
            },
            RootSourceData::PlanarEdge(points) => {
                Some(Self::Literal(points.map(|point| {
                    [point.x, point.y].map(ExactRational::from_f64)
                })))
            },
            RootSourceData::ChartEdge {
                points,
                frame,
                longitude,
            } => Some(Self::chart(points, *frame, longitude)?),
            RootSourceData::SphericalEdge { .. } => None,
        })
    }

    /// The affine interior BEFORE current-use nearest-sheet readback.
    #[expect(
        clippy::float_cmp,
        reason = "constant native longitude preserves its authentic source spelling"
    )]
    fn affine(&self) -> Result<[[ExactRational; 2]; 2]> {
        match self {
            Self::Literal(points) => Ok(points.clone()),
            Self::Chart { source, edge } => {
                let retained = edge.retained_displacement();
                if source[0].x == source[1].x && retained.periods() == 0 {
                    return Ok(source.map(|point| {
                        [
                            ExactRational::from_f64(point.x),
                            ExactRational::from_f64(
                                crate::geographic::Latitude::from_admitted(edge.frame(), point.y)
                                    .get(),
                            ),
                        ]
                    }));
                }
                let axis = edge.frame().longitude();
                let canonical = ExactRational::from_f64(retained.endpoints()[0].get());
                let offset = ExactRational::from_f64(source[0].x).try_subtract(&canonical)?;
                let period = ExactRational::from_f64(axis.period());
                let quotient = offset.try_quotient(&period)?;
                let (n, d) = quotient.components();
                let turns = n.nearest_integer_quotient_ties_to_zero(d)?;
                let start =
                    canonical.try_add(&period.try_product(&ExactRational::from_dyadic(turns))?)?;
                let delta = ExactRational::from_dyadic(retained_edge_displacement(retained, axis)?);
                Ok([
                    [
                        start.clone(),
                        ExactRational::from_f64(
                            crate::geographic::Latitude::from_admitted(edge.frame(), source[0].y)
                                .get(),
                        ),
                    ],
                    [
                        start.try_add(&delta)?,
                        ExactRational::from_f64(
                            crate::geographic::Latitude::from_admitted(edge.frame(), source[1].y)
                                .get(),
                        ),
                    ],
                ])
            },
        }
    }
}

/// Native owners lend one scalar evaluator; unknown/multi-use defaults stay open.
pub(in crate::geometry::space_conversion::regions) fn visit_native<C: RegionSource + ?Sized>(
    source: &C,
    span: usize,
    sampling: SpanSampling,
    limits: [&SourceSampleParameter; 2],
    visit: &mut dyn FnMut(Option<GeometryCarrierKey>, SourceGridInterval) -> ControlFlow<()>,
) -> Result<ControlFlow<()>> {
    let dart = try_forward_dart(span)?;
    let observations = observe(source, dart, sampling, limits)?;
    if observations[0].len() != 1 || observations[1].len() != 1 {
        if observations.iter().all(Vec::is_empty) {
            return Ok(visit(None, SourceGridInterval::Unresolved));
        }
        for endpoint in observations.iter().flatten() {
            if visit(endpoint.carrier(), SourceGridInterval::Unresolved).is_break() {
                return Ok(ControlFlow::Break(()));
            }
        }
        return Ok(ControlFlow::Continue(()));
    }
    let [first, last] = observations.map(|mut endpoints| {
        endpoints
            .pop()
            .expect("the native endpoint count was checked")
    });
    if first.carrier() != last.carrier() {
        if visit(first.carrier(), SourceGridInterval::Unresolved).is_break() {
            return Ok(ControlFlow::Break(()));
        }
        return Ok(visit(last.carrier(), SourceGridInterval::Unresolved));
    }
    let key = first.carrier();
    let Some(parameters) = sampler_parameters(source, dart, sampling, limits)? else {
        return Ok(visit(key, SourceGridInterval::Unresolved));
    };
    let result = classify(
        source,
        (dart, sampling, limits),
        [first, last],
        &parameters,
        InputLaw::Ordinary,
        &mut |fraction| station(source, dart, sampling, limits, fraction),
    )?;
    Ok(visit(key, result))
}

/// Observe only source samplers; coordinate execution remains with the caller.
pub(in crate::geometry::space_conversion::regions) fn observe<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    limits: [&SourceSampleParameter; 2],
) -> Result<[Vec<GridEndpoint>; 2]> {
    let mut result = [Vec::new(), Vec::new()];
    for (endpoints, parameter) in result.iter_mut().zip(limits) {
        let reversed = if dart & 1 == 0 {
            None
        } else {
            Some(reverse_parameter(parameter, sampling)?)
        };
        let sampler = source.parameter_sampler(
            (dart / 2) as usize,
            sampling,
            reversed.as_ref().unwrap_or(parameter),
        );
        super::super::sampling::try_for_each_geometry_use(&sampler, |leaf| {
            endpoints.push(GridEndpoint::observe(leaf)?);
            Ok(())
        })?;
    }
    Ok(result)
}

/// Classify the declared sampler law without promoting endpoint/field evidence.
pub(in crate::geometry::space_conversion::regions) fn sampler_parameters<
    C: RegionSource + ?Sized,
>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    limits: [&SourceSampleParameter; 2],
) -> Result<Option<[ExactRational; 2]>> {
    let mut parameters = [limits[0].parameter().clone(), limits[1].parameter().clone()];
    if let SpanSampling::Original(root) = sampling {
        let mut belongs = false;
        for (candidate, range) in source.source_ranges(dart)? {
            if candidate != root {
                continue;
            }
            let lower = minimum(&[&range[0], &range[1]])?;
            let upper = maximum(&[&range[0], &range[1]])?;
            belongs |= parameters
                .iter()
                .try_fold(true, |inside, parameter| -> Result<bool> {
                    Ok(inside
                        && parameter.try_cmp(&lower)?.is_ge()
                        && parameter.try_cmp(&upper)?.is_le())
                })?;
        }
        if !belongs {
            return Ok(None);
        }
    }
    for value in &parameters {
        if value.try_cmp(&ExactRational::zero())?.is_lt()
            || value.try_cmp(&ExactRational::one())?.is_gt()
        {
            return Ok(None);
        }
    }
    if matches!(
        source.source_parameter_resolution(dart, sampling),
        SourceParameterResolution::NativeScalar
    ) {
        for parameter in &mut parameters {
            *parameter = ExactRational::from_f64(parameter.round()?);
        }
    }
    Ok(Some(parameters))
}

/// Apply an actual evaluator law to source-issued sampler coordinates.
///
/// `parameters` are working scalar inputs, not a new exact original inverse.
pub(in crate::geometry::space_conversion::regions) fn classify<C: RegionSource + ?Sized>(
    source: &C,
    request: (u32, SpanSampling, [&SourceSampleParameter; 2]),
    endpoints: [GridEndpoint; 2],
    parameters: &[ExactRational; 2],
    law: InputLaw<'_>,
    split: &mut dyn FnMut(&ExactRational) -> Result<SourceInterior>,
) -> Result<SourceGridInterval> {
    let (dart, sampling, limits) = request;
    if endpoints.iter().any(|endpoint| endpoint.bounds.is_none()) {
        return Ok(SourceGridInterval::Unresolved);
    }
    let root_curve = || -> Result<Option<SourceGridCurve>> {
        let SpanSampling::Original(root) = sampling else {
            return Ok(None);
        };
        source
            .source_catalog()
            .source_root(root)
            .map(SourceGridCurve::from_root)
            .transpose()
            .map(Option::flatten)
    };
    let (curve, lift, projection) = match law {
        InputLaw::Aligned(curve) => (Cow::Borrowed(curve), true, None),
        InputLaw::Approach {
            points,
            aligned: Some(curve),
        } => (Cow::Borrowed(curve), true, Some(points)),
        InputLaw::Approach {
            points,
            aligned: None,
        } => match sampling {
            SpanSampling::Native | SpanSampling::Guard => {
                (Cow::Owned(SourceGridCurve::Literal(points)), false, None)
            },
            SpanSampling::Original(_) => {
                let Some(curve) = root_curve()? else {
                    return Ok(SourceGridInterval::Unresolved);
                };
                (Cow::Owned(curve), true, Some(points))
            },
        },
        InputLaw::Ordinary => match sampling {
            SpanSampling::Original(_) => {
                let Some(curve) = root_curve()? else {
                    return Ok(SourceGridInterval::Unresolved);
                };
                (Cow::Owned(curve), true, None)
            },
            SpanSampling::Native | SpanSampling::Guard => {
                let Some(curve) = source.native_grid_curve(dart)? else {
                    return Ok(SourceGridInterval::Unresolved);
                };
                (Cow::Owned(curve), false, None)
            },
        },
    };
    let affine = curve.affine()?;
    let points = parameters
        .each_ref()
        .map(|parameter| interpolate_rational_segment(&affine, parameter));
    let [first, last] = points;
    let mut points = [first?, last?];
    let longitude_matters = projection
        .as_ref()
        .is_none_or(|points| points[0][0] != points[1][0]);
    if lift
        && longitude_matters
        && let TopologyDomain::Chart(frame) = source.source_catalog().domain
    {
        let source_origin;
        let origin = if let Some([origin, _]) = &projection {
            origin
        } else {
            let node = source.span_endpoint((dart / 2) as usize, dart & 1 != 0);
            source_origin = source.source_exact_site(node)?;
            &source_origin
        };
        let [anchor, _] = origin;
        match align_sheet(frame, anchor, &mut points)? {
            SheetInterval::Straight => {},
            SheetInterval::Split(fraction) => {
                return Ok(match split(&fraction)? {
                    SourceInterior::Station(station) => SourceGridInterval::Split(station),
                    SourceInterior::AtWorkingResolution | SourceInterior::Unresolved => {
                        SourceGridInterval::Unresolved
                    },
                });
            },
            SheetInterval::Unresolved => return Ok(SourceGridInterval::Unresolved),
        }
    }
    if let Some(projection) = &projection {
        if let Some(fraction) = projection_transition(projection, &points)? {
            return Ok(match split(&fraction)? {
                SourceInterior::Station(station) => SourceGridInterval::Split(station),
                SourceInterior::AtWorkingResolution | SourceInterior::Unresolved => {
                    SourceGridInterval::Unresolved
                },
            });
        }
        let [first, last] = points.map(|point| project(projection, &point));
        points = [first?, last?];
    }
    // A genuine endpoint can have its own spelling or one-sided input. It must
    // not introduce a connector outside this declared straight input segment.
    for ((endpoint, parameter), value) in endpoints.iter().zip(limits).zip(parameters) {
        if parameter.event().is_none() {
            // This is the admitted evaluator's own scalar floor or a source-
            // placed original. Its retained positioning remains mandatory.
            continue;
        }
        let numerical = SourceSampleParameter::Parameter(value.clone());
        let reversed = if dart & 1 == 0 {
            None
        } else {
            Some(reverse_parameter(&numerical, sampling)?)
        };
        let expected = source
            .parameter_sampler(
                (dart / 2) as usize,
                sampling,
                reversed.as_ref().unwrap_or(&numerical),
            )
            .sample_exact_xy()?;
        if endpoint.point != expected && !contains(&points, &endpoint.point)? {
            return Ok(SourceGridInterval::Unresolved);
        }
    }
    if let SourceGridCurve::Chart {
        source: literals, ..
    } = curve.as_ref()
    {
        for (parameter, point) in [ExactRational::zero(), ExactRational::one()]
            .into_iter()
            .zip(literals)
        {
            let lower = minimum(&[&parameters[0], &parameters[1]])?;
            let upper = maximum(&[&parameters[0], &parameters[1]])?;
            if parameter.try_cmp(&lower)?.is_lt() || parameter.try_cmp(&upper)?.is_gt() {
                continue;
            }
            let mut literal = [point.x, point.y].map(ExactRational::from_f64);
            if lift
                && longitude_matters
                && let TopologyDomain::Chart(frame) = source.source_catalog().domain
            {
                let origin = if let Some(projection) = &projection {
                    projection[0].clone()
                } else {
                    let node = source.span_endpoint((dart / 2) as usize, dart & 1 != 0);
                    source.source_exact_site(node)?
                };
                literal =
                    super::super::source_view::original_point_near_anchor(frame, &origin, literal)?;
            }
            if let Some(projection) = &projection {
                literal = project(projection, &literal)?;
            }
            if !contains(&points, &literal)? {
                return Ok(SourceGridInterval::Unresolved);
            }
        }
    }
    Ok(SourceGridInterval::Straight(SourceGridSegment {
        points,
        endpoints,
    }))
}

/// First strict interior clamp transition of this actual affine input law.
///
/// The unbounded projection coordinate is affine. Staying in one of its three
/// closed clamp regions is therefore affine too; crossing either boundary is
/// piecewise affine even though the whole image remains inside the same segment.
fn projection_transition(
    segment: &[[ExactRational; 2]; 2],
    points: &[[ExactRational; 2]; 2],
) -> Result<Option<ExactRational>> {
    let [first, last] = points
        .each_ref()
        .map(|point| project_rational_line(segment, point));
    let [first, last] = [first?, last?];
    let delta = last.try_subtract(&first)?;
    if delta.is_zero() {
        return Ok(None);
    }
    let mut result = None;
    for boundary in [ExactRational::zero(), ExactRational::one()] {
        let fraction = boundary.try_subtract(&first)?.try_quotient(&delta)?;
        if fraction.try_cmp(&ExactRational::zero())?.is_gt()
            && fraction.try_cmp(&ExactRational::one())?.is_lt()
        {
            let earlier = match &result {
                Some(current) => fraction.try_cmp(current)?.is_lt(),
                None => true,
            };
            if earlier {
                result = Some(fraction);
            }
        }
    }
    Ok(result)
}

/// Whether one existing nearest-sheet rule is affine on this entire segment.
enum SheetInterval {
    Straight,
    Split(ExactRational),
    Unresolved,
}

/// Update only the authored longitudes when both endpoints use one affine lift.
/// A split, an unresolved lift or an arithmetic error leaves both records intact.
fn align_sheet(
    frame: crate::geographic::GeographicFrame,
    anchor: &ExactRational,
    points: &mut [[ExactRational; 2]; 2],
) -> Result<SheetInterval> {
    use super::super::source_view::original_longitude_near_anchor;

    let [[first_x, _], [last_x, _]] = points;
    let first = original_longitude_near_anchor(frame, anchor, first_x)?;
    let last = original_longitude_near_anchor(frame, anchor, last_x)?;
    let first_shift = first.try_subtract(first_x)?;
    let last_shift = last.try_subtract(last_x)?;
    if first_shift == last_shift {
        *first_x = first;
        *last_x = last;
        return Ok(SheetInterval::Straight);
    }
    let middle = anchor.try_subtract(&first_shift)?;
    let positive = last_x.try_cmp(first_x)?.is_gt();
    let half = ExactRational::from_f64(frame.longitude().half_period());
    let boundary = if positive {
        middle.try_add(&half)?
    } else {
        middle.try_subtract(&half)?
    };
    let fraction = boundary
        .try_subtract(first_x)?
        .try_quotient(&last_x.try_subtract(first_x)?)?;
    Ok(
        if fraction.try_cmp(&ExactRational::zero())?.is_gt()
            && fraction.try_cmp(&ExactRational::one())?.is_lt()
        {
            SheetInterval::Split(fraction)
        } else {
            // A closed endpoint has a different sheet from its one-sided limit;
            // repeatedly bisecting cannot turn that into one affine input law.
            SheetInterval::Unresolved
        },
    )
}

/// The actual approach evaluator's projection, never original/field placement.
fn project(
    points: &[[ExactRational; 2]; 2],
    point: &[ExactRational; 2],
) -> Result<[ExactRational; 2]> {
    let fraction = project_rational_segment(points, point)?;
    interpolate_rational_segment(points, &fraction)
}

/// Exact membership in the source-issued affine segment, not an original inverse.
fn contains(points: &[[ExactRational; 2]; 2], point: &[ExactRational; 2]) -> Result<bool> {
    let [[ax, ay], [bx, by]] = points;
    let [x, y] = point;
    let dx = bx.try_subtract(ax)?;
    let dy = by.try_subtract(ay)?;
    let offset_x = x.try_subtract(ax)?;
    let offset_y = y.try_subtract(ay)?;
    if !dx
        .try_product(&offset_y)?
        .try_subtract(&dy.try_product(&offset_x)?)?
        .is_zero()
    {
        return Ok(false);
    }
    for (position, ends) in [(x, [ax, bx]), (y, [ay, by])] {
        if position.try_cmp(&minimum(&ends)?)?.is_lt()
            || position.try_cmp(&maximum(&ends)?)?.is_gt()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::geometry::ExpansionBudget;
    use crate::geometry::graph::selected_layout;
    use crate::geometry::ordinates::RootId;
    use crate::geometry::space_conversion::regions::source_view::SourceView;
    use crate::geometry::topology::SelectedChartComplex;

    fn chart(wkt: &str) -> SourceView<Arc<SelectedChartComplex>> {
        let OriginalSource::Chart(source) = OriginalSource::build_rows(
            TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
            &[crate::io::parse_wkt(wkt).unwrap()],
            &mut ExpansionBudget::for_input("grid source sheets", "original records"),
        )
        .unwrap() else {
            unreachable!()
        };
        SourceView::Native(source)
    }

    fn root_span(source: &impl RegionSource, range: [f64; 2]) -> usize {
        let requested = range.map(ExactRational::from_f64);
        (0..source.span_count())
            .find(|&span| {
                source
                    .source_ranges((span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(root, interval)| {
                        *root == RootId::from_index(0)
                            && requested.iter().all(|parameter| {
                                let lower = minimum(&[&interval[0], &interval[1]]).unwrap();
                                let upper = maximum(&[&interval[0], &interval[1]]).unwrap();
                                parameter.try_cmp(&lower).unwrap().is_ge()
                                    && parameter.try_cmp(&upper).unwrap().is_le()
                            })
                    })
            })
            .expect("the actual Chart carrier retains this original interval")
    }

    #[test]
    fn root_intervals_lend_the_current_seam_sheet_in_both_orders() {
        let source = chart("LINESTRING(170 0,-170 10)");
        let root = RootId::from_index(0);
        let span = root_span(&source, [0.6, 0.9]);
        let anchor = source
            .source_exact_site(source.span_endpoint(span, false))
            .unwrap()[0]
            .round()
            .unwrap();
        for reversed in [false, true] {
            let mut values = [0.6, 0.9];
            let mut expected = [[182.0, 6.0], [188.0, 9.0]];
            if reversed {
                values.reverse();
                expected.reverse();
            }
            let limits = values
                .map(|value| SourceSampleParameter::Parameter(ExactRational::from_f64(value)));
            let mut visits = 0;
            assert!(
                source
                    .visit_grid_input_intervals(
                        span,
                        SpanSampling::Original(root),
                        [&limits[0], &limits[1]],
                        &mut |key, result| {
                            assert!(
                                key.is_none(),
                                "the ordinary observation context remains singleton"
                            );
                            let SourceGridInterval::Straight(segment) = result else {
                                panic!(
                                    "this proper retained seam restriction has one raw input sheet"
                                )
                            };
                            for ((point, endpoint), expected) in segment
                                .points()
                                .iter()
                                .zip(segment.endpoints())
                                .zip(expected)
                            {
                                let point = point.each_ref().map(|value| value.round().unwrap());
                                assert_eq!(point[1], expected[1]);
                                assert!([-360.0, 0.0, 360.0].iter().any(|shift| {
                                    crate::geometry::same_topological_coordinate(
                                        point[0],
                                        expected[0] + shift,
                                    )
                                }));
                                assert!(
                                    (point[0] - anchor).abs() <= 180.0,
                                    "the current native anchor chooses the actual input sheet"
                                );
                                assert_eq!(
                                    endpoint
                                        .sample_exact_xy()
                                        .unwrap()
                                        .each_ref()
                                        .map(|value| value.round().unwrap()),
                                    point
                                );
                            }
                            for endpoint in segment.endpoints() {
                                assert!(matches!(
                                    endpoint.positioning(),
                                    SourcePositioning::Native
                                ));
                                assert!(source_position_bounds(endpoint).unwrap().is_some());
                            }
                            visits += 1;
                            ControlFlow::Continue(())
                        },
                    )
                    .unwrap()
                    .is_continue()
            );
            assert_eq!(visits, 1);
        }
    }

    #[test]
    fn stored_full_period_alias_does_not_invent_a_turn() {
        let source = chart("LINESTRING ZM(0 0 11 100,360 0 31 200)");
        let root = RootId::from_index(0);
        let layout = selected_layout(&source, &source.geometry_selection().unwrap());
        assert!(layout.lines.is_empty());
        assert_eq!(layout.points.len(), 1);
        let Some(RootSourceData::ChartEdge { points, .. }) =
            source.source_catalog().source_root(root)
        else {
            panic!("the stored aliases retain their original edge records");
        };
        assert_eq!([points[0].x, points[1].x], [0.0, 360.0]);
        assert_eq!([points[0].z(), points[1].z()], [Some(11.0), Some(31.0)]);
        assert_eq!([points[0].m(), points[1].m()], [Some(100.0), Some(200.0)]);
        for span in 0..source.span_count() {
            assert!(
                source
                    .source_ranges((span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .all(|(candidate, _)| *candidate != root),
                "a stored endpoint alias has no nonzero original carrier interval"
            );
        }
    }

    #[test]
    fn stored_intermediate_records_retain_a_complete_equatorial_turn() {
        let source = chart("LINESTRING(0 0,120 0,240 0,360 0)");
        assert_eq!(source.source_catalog().edge_count(), 3);
        let SourceView::Native(native) = source else {
            unreachable!()
        };
        let query = native.area_query().unwrap();
        for longitude in [0.0, 60.0, 120.0, 180.0, -120.0, -60.0] {
            assert!(
                query.covers(Point::new_raw_xy(longitude, 0.0)).unwrap(),
                "the declared segments cover the equator at longitude {longitude}"
            );
        }
        assert!(!query.covers(Point::new_raw_xy(60.0, 10.0)).unwrap());
    }

    #[test]
    fn normalized_angular_stations_lend_the_declared_straight_input() {
        let source = chart("LINESTRING(0 0,30 0)");
        let root = RootId::from_index(0);
        let (span, range) = (0..source.span_count())
            .find_map(|span| {
                source
                    .source_ranges((span as u32).wrapping_mul(2))
                    .unwrap()
                    .into_iter()
                    .find(|(candidate, range)| *candidate == root && range[0] != range[1])
                    .map(|(_, range)| (span, range))
            })
            .expect("an actual nonzero native carrier retains the original root");
        let dart = (span as u32).wrapping_mul(2);
        let ends = [
            SourceSampleParameter::Event {
                end: false,
                parameter: ExactRational::zero(),
            },
            SourceSampleParameter::Event {
                end: true,
                parameter: ExactRational::one(),
            },
        ];
        let third = range[1]
            .try_subtract(&range[0])
            .unwrap()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let parameters = [
            range[0].try_add(&third).unwrap(),
            range[1].try_subtract(&third).unwrap(),
        ];
        let placed = parameters.each_ref().map(|parameter| {
            let recipe = SourceSampleParameter::Parameter(parameter.clone());
            let anchor = source
                .angular_source_station(dart, SpanSampling::Original(root), &recipe)
                .unwrap()
                .unwrap();
            let SourceInterior::Station(station) = source
                .locate_angular_source_station(
                    dart,
                    SpanSampling::Native,
                    [&ends[0], &ends[1]],
                    &anchor,
                )
                .unwrap()
            else {
                panic!("the same admitted axis source locates its ordinary interior")
            };
            station
        });
        let mut visits = 0;
        assert!(
            source
                .visit_grid_input_intervals(
                    span,
                    SpanSampling::Native,
                    [&placed[0], &placed[1]],
                    &mut |_, result| {
                        let SourceGridInterval::Straight(segment) = result else {
                            panic!("source-issued working placement keeps this straight raw axis")
                        };
                        for (point, parameter) in segment.points().iter().zip(&parameters) {
                            approx::assert_abs_diff_eq!(
                                point[0].round().unwrap(),
                                30.0 * parameter.round().unwrap(),
                                epsilon = 1e-12
                            );
                            assert!(point[1].is_zero());
                        }
                        assert!(segment.endpoints().iter().all(|endpoint| matches!(
                            endpoint.positioning(),
                            SourcePositioning::Native
                        )
                            && source_position_bounds(endpoint).unwrap().is_some()));
                        visits += 1;
                        ControlFlow::Continue(())
                    },
                )
                .unwrap()
                .is_continue()
        );
        assert_eq!(visits, 1);
    }

    #[test]
    fn source_sheet_affinity_is_distinct_from_angular_half_turn_readback() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let points = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(180.0, 0.0)];
        let curve = SourceGridCurve::chart(points, frame, None).unwrap();
        let SourceGridCurve::Chart { edge, .. } = &curve else {
            unreachable!()
        };
        assert!(
            !edge
                .source_interval_reads_correctly(0.0, 1.0, points[0], points[1])
                .unwrap()
        );
        let mut raw = curve.affine().unwrap();
        assert!(
            matches!(
                align_sheet(frame, &ExactRational::from_f64(90.0), &mut raw).unwrap(),
                SheetInterval::Straight
            ),
            "the raw half-turn input is nevertheless a straight segment"
        );
        assert_eq!(raw[0], [0.0, 0.0].map(ExactRational::from_f64));
        assert_eq!(raw[1], [180.0, 0.0].map(ExactRational::from_f64));
    }

    #[test]
    fn actual_nearest_sheet_folds_request_interior_splits_not_endpoint_bisection() {
        let frame = crate::geographic::GeographicFrame::crs84();
        for (range, origin) in [
            ([0.0, 360.0], 0.0),
            ([360.0, 0.0], 0.0),
            ([360.0, 720.0], 360.0),
        ] {
            let mut points = range.map(|longitude| [longitude, 0.0].map(ExactRational::from_f64));
            let original = points.clone();
            let SheetInterval::Split(fraction) =
                align_sheet(frame, &ExactRational::from_f64(origin), &mut points).unwrap()
            else {
                panic!("the actual source readback folds inside this affine interval")
            };
            assert_eq!(fraction, ExactRational::from_f64(0.5));
            assert_eq!(points, original);
        }
        let mut points =
            [[180.0, 0.0], [190.0, 0.0]].map(|point| point.map(ExactRational::from_f64));
        let original = points.clone();
        assert!(
            matches!(
                align_sheet(frame, &ExactRational::zero(), &mut points).unwrap(),
                SheetInterval::Unresolved
            ),
            "a closed endpoint on the other bank cannot be fixed by endless bisection"
        );
        assert_eq!(points, original);
        let mut seam = [[179.0, 0.0], [181.0, 0.0]].map(|point| point.map(ExactRational::from_f64));
        assert!(
            matches!(
                align_sheet(frame, &ExactRational::from_f64(170.0), &mut seam).unwrap(),
                SheetInterval::Straight
            ),
            "crossing the canonical seam is not necessarily a raw current-sheet fold"
        );
    }

    #[test]
    fn common_sheet_shift_preserves_differing_latitudes_and_endpoint_order() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let origin = ExactRational::zero();
        for (endpoints, expected) in [
            ([[361.0, -7.0], [363.0, 11.0]], [[1.0, -7.0], [3.0, 11.0]]),
            ([[363.0, 11.0], [361.0, -7.0]], [[3.0, 11.0], [1.0, -7.0]]),
        ] {
            let mut actual = endpoints.map(|point| point.map(ExactRational::from_f64));
            assert!(
                matches!(
                    align_sheet(frame, &origin, &mut actual).unwrap(),
                    SheetInterval::Straight
                ),
                "both endpoints have the same native-period shift"
            );
            assert_eq!(
                actual,
                expected.map(|point| point.map(ExactRational::from_f64))
            );
        }
    }

    #[test]
    fn literal_endpoint_aliases_and_constant_large_sheets_keep_their_own_rules() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let curve = SourceGridCurve::chart(
            [
                Point::new_raw_xy(170.0, 0.0),
                Point::new_raw_xy(-170.0, 10.0),
            ],
            frame,
            None,
        )
        .unwrap();
        let affine = curve.affine().unwrap();
        assert_eq!(affine[1], [190.0, 10.0].map(ExactRational::from_f64));
        assert!(!contains(&affine, &[-170.0, 10.0].map(ExactRational::from_f64)).unwrap());
        let constant = SourceGridCurve::chart(
            [Point::new_raw_xy(1e16, 10.0), Point::new_raw_xy(1e16, 20.0)],
            frame,
            None,
        )
        .unwrap()
        .affine()
        .unwrap();
        assert!(
            constant
                .iter()
                .all(|point| point[0] == ExactRational::from_f64(1e16))
        );
    }
}
